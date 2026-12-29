//! Lightweight DataNode directory scanner and volume health checker.
//!
//! Models Hadoop 3.5.0 DirectoryScanner (DirectoryScanner.java):
//! - Reconciles on-disk finalized block files against the in-memory ReplicaSet.
//! - Checks storage volume health (root exists, readable directory, statvfs succeeds).
//! - Records scan statistics and volume health into DnMetrics for /jmx and /prom.
//! - Never deletes block files or metadata files automatically.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Read;
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tracing::{info, warn};

use crate::metrics::DnMetrics;
use crate::replica::{self, ReplicaSet};

/// DFSConfigKeys.DFS_DATANODE_DIRECTORYSCAN_INTERVAL_DEFAULT (6 hours).
pub const DEFAULT_SCAN_INTERVAL_SECS: i64 = 21_600;

/// DFSConfigKeys.DFS_DATANODE_SCAN_PERIOD_HOURS_DEFAULT (504 hours = 21 days).
pub const DEFAULT_BLOCK_SCAN_PERIOD_HOURS: i64 = 504;

/// DFSConfigKeys.DFS_BLOCK_SCANNER_VOLUME_BYTES_PER_SECOND_DEFAULT (1 MiB/s).
pub const DEFAULT_BLOCK_SCAN_BYTES_PER_SECOND: u64 = 1_048_576;

/// Hadoop 3.5.0 `VolumeScanner` throttling and period settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockScannerConfig {
    /// `dfs.block.scanner.volume.bytes.per.second`. `0` disables block scanning.
    pub bytes_per_second: u64,
    /// `dfs.datanode.scan.period.hours`. Zero disables block scanning.
    pub scan_period: Duration,
}

impl Default for BlockScannerConfig {
    fn default() -> Self {
        Self {
            bytes_per_second: DEFAULT_BLOCK_SCAN_BYTES_PER_SECOND,
            scan_period: Duration::from_secs(DEFAULT_BLOCK_SCAN_PERIOD_HOURS as u64 * 3600),
        }
    }
}

/// Parse Hadoop 3.5.0 block scanner throttling settings from config extras.
#[must_use]
pub fn block_scanner_config_from_extra(extra: &BTreeMap<String, String>) -> BlockScannerConfig {
    let bytes_per_second = extra
        .get("dfs.block.scanner.volume.bytes.per.second")
        .and_then(|v| v.trim().parse::<i64>().ok())
        .map(|v| if v <= 0 { 0 } else { v as u64 })
        .unwrap_or(DEFAULT_BLOCK_SCAN_BYTES_PER_SECOND);
    let hours = extra
        .get("dfs.datanode.scan.period.hours")
        .and_then(|v| v.trim().parse::<i64>().ok())
        .unwrap_or(DEFAULT_BLOCK_SCAN_PERIOD_HOURS);
    let scan_period = if hours <= 0 {
        Duration::ZERO
    } else {
        Duration::from_secs((hours as u64).saturating_mul(3600))
    };
    BlockScannerConfig {
        bytes_per_second,
        scan_period,
    }
}

/// Per-volume state tracking when each block was last checksum-verified.
#[derive(Debug)]
pub struct BlockScannerState {
    config: BlockScannerConfig,
    last_verified: BTreeMap<u64, Instant>,
}

impl BlockScannerState {
    #[must_use]
    pub fn new(config: BlockScannerConfig) -> Self {
        Self {
            config,
            last_verified: BTreeMap::new(),
        }
    }
}

struct ThrottledReader<R> {
    inner: R,
    bytes_per_second: u64,
    started: Instant,
    bytes_read: u64,
}

impl<R> ThrottledReader<R> {
    fn new(inner: R, bytes_per_second: u64) -> Self {
        Self {
            inner,
            bytes_per_second,
            started: Instant::now(),
            bytes_read: 0,
        }
    }
}

impl<R: Read> Read for ThrottledReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let cap = buf.len().min(65_536);
        let n = self.inner.read(&mut buf[..cap])?;
        if n > 0 && self.bytes_per_second > 0 && self.bytes_per_second < u64::MAX {
            self.bytes_read = self.bytes_read.saturating_add(n as u64);
            let target_secs = self.bytes_read as f64 / self.bytes_per_second as f64;
            let target = Duration::from_secs_f64(target_secs);
            let elapsed = self.started.elapsed();
            if target > elapsed {
                std::thread::sleep(target - elapsed);
            }
        }
        Ok(n)
    }
}

/// Result of one directory scan + volume health check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanReport {
    pub last_scan_ms: u64,
    pub duration_ms: u64,
    pub blocks_on_disk: u64,
    pub blocks_in_memory: u64,
    pub missing_meta_files: u64,
    pub missing_block_files: u64,
    pub missing_memory_blocks: u64,
    pub missing_disk_blocks: u64,
    pub mismatch_blocks: u64,
    pub volume_healthy: bool,
    pub volume_error: Option<String>,
}

/// Parse dfs.datanode.directoryscan.interval in seconds.
/// Returns None when <= 0 (periodic scanning disabled, matching Hadoop 3.5.0).
#[must_use]
pub fn scan_interval_from_extra(extra: &BTreeMap<String, String>) -> Option<Duration> {
    let secs = extra
        .get("dfs.datanode.directoryscan.interval")
        .and_then(|v| v.trim().parse::<i64>().ok())
        .unwrap_or(DEFAULT_SCAN_INTERVAL_SECS);
    if secs <= 0 {
        None
    } else {
        Some(Duration::from_secs(secs as u64))
    }
}

/// Check whether the DataNode storage root is mounted, readable, and stat-able.
pub fn check_volume_health(root: &Path) -> Result<(), String> {
    let meta = fs::metadata(root)
        .map_err(|err| format!("volume {} unreachable: {err}", root.display()))?;
    if !meta.is_dir() {
        return Err(format!("volume {} is not a directory", root.display()));
    }
    fs::read_dir(root).map_err(|err| format!("volume {} unreadable: {err}", root.display()))?;
    rustix::fs::statvfs(root)
        .map_err(|err| format!("volume {} statvfs failed: {err}", root.display()))?;
    Ok(())
}

/// Run one on-demand directory scan and volume health check, updating metrics.
///
/// This function is strictly read-only on disk and never removes block files.
pub fn scan_once(replicas: &ReplicaSet, metrics: &DnMetrics) -> ScanReport {
    let started = Instant::now();
    let root = replicas.storage().root();
    let (volume_healthy, volume_error) = match check_volume_health(&root) {
        Ok(()) => (true, None),
        Err(err) => (false, Some(err)),
    };

    let mem_blocks: BTreeMap<u64, (u64, u64)> = replicas
        .finalized()
        .into_iter()
        .map(|b| (b.block_id, (b.len, b.generation)))
        .collect();

    let mut disk_blocks: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    let mut missing_meta_files = 0u64;
    let mut missing_block_files = 0u64;

    if volume_healthy {
        if let Some(java_reps) = replicas.storage().java_replicas() {
            for rep in java_reps {
                let data_ok = rep.data.is_file();
                let meta_ok = rep.meta.is_file();
                if data_ok && !meta_ok {
                    missing_meta_files += 1;
                } else if !data_ok && meta_ok {
                    missing_block_files += 1;
                }
                if data_ok {
                    let len = fs::metadata(&rep.data).map(|m| m.len()).unwrap_or(0);
                    disk_blocks.insert(rep.block_id, (len, rep.generation));
                }
            }
        } else {
            // Native layout: <root>/blocks/<id> and <root>/blocks/<id>.chk
            let blocks_dir = root.join("blocks");
            if let Ok(entries) = fs::read_dir(&blocks_dir) {
                let mut data_ids: BTreeMap<u64, u64> = BTreeMap::new();
                let mut meta_ids: BTreeMap<u64, u64> = BTreeMap::new();
                for entry in entries.flatten() {
                    let name = entry.file_name();
                    let Some(name_str) = name.to_str() else {
                        continue;
                    };
                    if let Some(stem) = name_str.strip_suffix(".chk") {
                        if let Ok(id) = stem.parse::<u64>() {
                            let gs = replica::read_sidecar(&entry.path())
                                .map(|s| s.generation)
                                .unwrap_or(0);
                            meta_ids.insert(id, gs);
                        }
                    } else if let Ok(id) = name_str.parse::<u64>() {
                        let len = entry.metadata().map(|m| m.len()).unwrap_or(0);
                        data_ids.insert(id, len);
                    }
                }
                for (&id, &len) in &data_ids {
                    if let Some(&gs) = meta_ids.get(&id) {
                        disk_blocks.insert(id, (len, gs));
                    } else {
                        missing_meta_files += 1;
                        disk_blocks.insert(id, (len, 0));
                    }
                }
                for &id in meta_ids.keys() {
                    if !data_ids.contains_key(&id) {
                        missing_block_files += 1;
                    }
                }
            }
        }
    }

    let mut missing_memory_blocks = 0u64;
    let mut mismatch_blocks = 0u64;
    let mut bad_to_report: Vec<(u64, u64, u64)> = Vec::new();
    for (&id, &(disk_len, disk_gs)) in &disk_blocks {
        match mem_blocks.get(&id) {
            None => missing_memory_blocks += 1,
            Some(&(mem_len, mem_gs)) => {
                if disk_len != mem_len || (disk_gs != 0 && mem_gs != 0 && disk_gs != mem_gs) {
                    mismatch_blocks += 1;
                    bad_to_report.push((id, mem_gs, mem_len));
                }
            }
        }
    }

    let mut missing_disk_blocks = 0u64;
    for (&id, &(mem_len, mem_gs)) in &mem_blocks {
        if !disk_blocks.contains_key(&id) {
            missing_disk_blocks += 1;
            bad_to_report.push((id, mem_gs, mem_len));
        }
    }
    for (id, gs, len) in bad_to_report {
        replicas.note_bad_block("", id, gs, len);
    }
    if !volume_healthy {
        if let Some(err) = volume_error.as_deref() {
            replicas.note_error_report(1, err);
        }
    }

    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_millis()).ok())
        .unwrap_or(0);
    let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);

    let report = ScanReport {
        last_scan_ms: now_ms,
        duration_ms,
        blocks_on_disk: disk_blocks.len() as u64,
        blocks_in_memory: mem_blocks.len() as u64,
        missing_meta_files,
        missing_block_files,
        missing_memory_blocks,
        missing_disk_blocks,
        mismatch_blocks,
        volume_healthy,
        volume_error,
    };

    metrics.record_directory_scan(&report);
    if !report.volume_healthy {
        warn!(
            error = report.volume_error.as_deref().unwrap_or("unknown"),
            "datanode volume health check failed"
        );
    } else if report.missing_meta_files > 0
        || report.missing_block_files > 0
        || report.missing_disk_blocks > 0
        || report.mismatch_blocks > 0
    {
        warn!(
            blocks_on_disk = report.blocks_on_disk,
            missing_meta = report.missing_meta_files,
            missing_block = report.missing_block_files,
            missing_disk = report.missing_disk_blocks,
            mismatches = report.mismatch_blocks,
            "directory scan found block discrepancies (no files deleted)"
        );
    } else {
        info!(
            blocks_on_disk = report.blocks_on_disk,
            duration_ms = report.duration_ms,
            "directory scan completed cleanly"
        );
    }
    report
}

/// Verify on-disk block data checksums against stored checksum metadata
/// (Hadoop `VolumeScanner` / block scanner), enforcing `bytes_per_second`
/// read throttling and `scan_period` deduplication so low-RAM boards are not
/// overloaded. Strictly read-only: never deletes block files.
pub fn verify_block_checksums_throttled(
    replicas: &ReplicaSet,
    state: &mut BlockScannerState,
) -> Vec<u64> {
    if state.config.bytes_per_second == 0 || state.config.scan_period.is_zero() {
        return Vec::new();
    }
    let mut corrupt = Vec::new();
    let finalized = replicas.finalized();
    let live_ids: BTreeSet<u64> = finalized.iter().map(|b| b.block_id).collect();
    state.last_verified.retain(|id, _| live_ids.contains(id));

    for block in finalized {
        let now = Instant::now();
        if let Some(prev) = state.last_verified.get(&block.block_id) {
            if now.saturating_duration_since(*prev) < state.config.scan_period {
                continue;
            }
        }
        let (located, sidecar) = if let Some((loc, sc)) =
            replica::locate_native_sidecar_for_read(&replicas.storage().root(), block.block_id)
        {
            (loc, sc)
        } else if let Some(loc) = replicas.locate(block.block_id) {
            let Some(sc) = replica::read_sidecar(&loc.meta) else {
                corrupt.push(block.block_id);
                replicas.note_bad_block(
                    &loc.block_pool_id,
                    block.block_id,
                    block.generation,
                    block.len,
                );
                state.last_verified.insert(block.block_id, Instant::now());
                continue;
            };
            (loc, sc)
        } else {
            continue;
        };
        if sidecar.kind == crate::checksum::ChecksumKind::Null {
            state.last_verified.insert(block.block_id, Instant::now());
            continue;
        }
        let Ok(file) = replica::open_read_nofollow(&located.data) else {
            corrupt.push(block.block_id);
            replicas.note_bad_block(
                &located.block_pool_id,
                block.block_id,
                sidecar.generation,
                block.len,
            );
            state.last_verified.insert(block.block_id, Instant::now());
            continue;
        };
        let reader = ThrottledReader::new(file, state.config.bytes_per_second);
        match crate::checksum::checksum_reader(reader, sidecar.kind, sidecar.bpc) {
            Ok(computed) if computed == sidecar.crcs => {}
            _ => {
                warn!(
                    block_id = block.block_id,
                    generation = sidecar.generation,
                    "block scanner checksum verification failed; queueing reportBadBlocks"
                );
                corrupt.push(block.block_id);
                replicas.note_bad_block(
                    &located.block_pool_id,
                    block.block_id,
                    sidecar.generation,
                    block.len,
                );
            }
        }
        state.last_verified.insert(block.block_id, Instant::now());
    }
    corrupt
}

/// Unthrottled one-shot checksum verification (for tests).
#[cfg(test)]
pub fn verify_block_checksums_once(replicas: &ReplicaSet) -> Vec<u64> {
    let mut state = BlockScannerState::new(BlockScannerConfig {
        bytes_per_second: u64::MAX,
        scan_period: Duration::from_secs(1),
    });
    verify_block_checksums_throttled(replicas, &mut state)
}

/// Periodic background directory + throttled block checksum scanner loop.
pub fn scanner_loop(
    replicas: ReplicaSet,
    metrics: DnMetrics,
    interval: Duration,
    block_scanner_config: BlockScannerConfig,
) {
    let mut state = BlockScannerState::new(block_scanner_config);
    loop {
        let _ = scan_once(&replicas, &metrics);
        let _ = verify_block_checksums_throttled(&replicas, &mut state);
        std::thread::sleep(interval);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replica::{write_sidecar, Sidecar};
    use crate::storage::BlockStorage;

    #[test]
    fn scan_once_reconciles_native_blocks_and_never_deletes_files() {
        let root = std::env::temp_dir().join(format!(
            "hdfs-dn-scanner-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&root);
        let storage = BlockStorage::open(root.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let blocks_dir = storage.root().join("blocks");
        fs::create_dir_all(&blocks_dir).unwrap();

        // 1. Healthy block (data + meta)
        let b1 = blocks_dir.join("1001");
        let m1 = blocks_dir.join("1001.chk");
        fs::write(&b1, b"hello world").unwrap();
        write_sidecar(
            &m1,
            &Sidecar {
                generation: 1001,
                kind: crate::checksum::ChecksumKind::Crc32c,
                bpc: 512,
                len: 11,
                crcs: vec![0, 0, 0, 0],
                block_pool_id: String::new(),
            },
        )
        .unwrap();

        // 2. Block data missing meta file
        let b2 = blocks_dir.join("1002");
        fs::write(&b2, b"orphan data").unwrap();

        // 3. Orphan meta file missing data file
        let m3 = blocks_dir.join("1003.chk");
        write_sidecar(
            &m3,
            &Sidecar {
                generation: 1003,
                kind: crate::checksum::ChecksumKind::Crc32c,
                bpc: 512,
                len: 11,
                crcs: vec![0, 0, 0, 0],
                block_pool_id: String::new(),
            },
        )
        .unwrap();

        let replicas = ReplicaSet::new(storage);
        let metrics = DnMetrics::new();
        let report = scan_once(&replicas, &metrics);

        assert!(report.volume_healthy);
        assert_eq!(report.blocks_on_disk, 2);
        assert_eq!(report.missing_meta_files, 1);
        assert_eq!(report.missing_block_files, 1);
        // Critical invariant: scanner NEVER deletes any block or meta file
        assert!(b1.is_file());
        assert!(m1.is_file());
        assert!(b2.is_file());
        assert!(m3.is_file());

        // Verify /jmx and /prom expose the scan stats
        let jmx = metrics.jmx("dn1", 9866, "DS-1", None);
        assert!(jmx.contains("DirectoryScanner"), "jmx={jmx}");
        assert!(jmx.contains("\"ScansCompleted\":1"), "jmx={jmx}");
        assert!(jmx.contains("\"MissingMetaFiles\":1"), "jmx={jmx}");
        assert!(jmx.contains("\"MissingBlockFiles\":1"), "jmx={jmx}");
        assert!(jmx.contains("\"VolumeHealthy\":true"), "jmx={jmx}");

        let prom = metrics.prometheus("dn1", 9866);
        assert!(
            prom.contains("directory_scanner_scans_completed"),
            "prom={prom}"
        );
        assert!(
            prom.contains("directory_scanner_volume_healthy"),
            "prom={prom}"
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn scan_once_reports_unhealthy_volume_and_increments_volume_failures() {
        let missing =
            std::env::temp_dir().join(format!("hdfs-dn-scanner-missing-{}", std::process::id()));
        let _ = fs::remove_dir_all(&missing);
        let storage = BlockStorage::open(missing.to_string_lossy().to_string(), "CRC32C");
        let replicas = ReplicaSet::new(storage);
        // Simulate volume becoming unavailable after startup
        let _ = fs::remove_dir_all(&missing);
        let metrics = DnMetrics::new();

        let report = scan_once(&replicas, &metrics);
        assert!(!report.volume_healthy);
        assert!(report.volume_error.is_some());
        let jmx = metrics.jmx("dn1", 9866, "DS-1", None);
        assert!(jmx.contains("\"VolumeFailures\":1"), "jmx={jmx}");
        assert!(jmx.contains("\"VolumeHealthy\":false"), "jmx={jmx}");
    }

    #[test]
    fn scan_interval_from_extra_matches_hadoop_defaults() {
        let mut extra = BTreeMap::new();
        assert_eq!(
            scan_interval_from_extra(&extra),
            Some(Duration::from_secs(21_600))
        );
        extra.insert("dfs.datanode.directoryscan.interval".into(), "300".into());
        assert_eq!(
            scan_interval_from_extra(&extra),
            Some(Duration::from_secs(300))
        );
        extra.insert("dfs.datanode.directoryscan.interval".into(), "-1".into());
        assert_eq!(scan_interval_from_extra(&extra), None);
    }

    #[test]
    fn verify_block_checksums_detects_bitrot_and_queues_report_bad_blocks() {
        let root = std::env::temp_dir().join(format!(
            "hdfs-dn-bitrot-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&root);
        let storage = BlockStorage::open(root.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let blocks_dir = storage.root().join("blocks");
        fs::create_dir_all(&blocks_dir).unwrap();

        let data = b"good payload for crc32c verification";
        let crcs = crate::checksum::checksum_reader(
            std::io::Cursor::new(data),
            crate::checksum::ChecksumKind::Crc32c,
            512,
        )
        .unwrap();
        let b_path = blocks_dir.join("2001");
        let m_path = blocks_dir.join("2001.chk");
        fs::write(&b_path, data).unwrap();
        write_sidecar(
            &m_path,
            &Sidecar {
                generation: 42,
                kind: crate::checksum::ChecksumKind::Crc32c,
                bpc: 512,
                len: data.len() as u64,
                crcs,
                block_pool_id: "BP-TEST".into(),
            },
        )
        .unwrap();

        let replicas = ReplicaSet::new(storage);
        let _rx = replicas.register_actor("nn-1");
        // Initially clean:
        assert!(verify_block_checksums_once(&replicas).is_empty());
        assert!(replicas.take_bad_blocks("nn-1").is_empty());

        // Flip a byte on disk (bit-rot):
        let mut flipped = data.to_vec();
        flipped[0] ^= 0xff;
        fs::write(&b_path, &flipped).unwrap();

        let corrupt = verify_block_checksums_once(&replicas);
        assert_eq!(corrupt, vec![2001]);
        let queued = replicas.take_bad_blocks("nn-1");
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].block_id, 2001);
        assert_eq!(queued[0].generation_stamp, 42);

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn block_scanner_config_matches_hadoop_defaults_and_respects_period_and_disable() {
        let mut extra = BTreeMap::new();
        let def = block_scanner_config_from_extra(&extra);
        assert_eq!(def.bytes_per_second, 1_048_576);
        assert_eq!(def.scan_period, Duration::from_secs(504 * 3600));

        extra.insert(
            "dfs.block.scanner.volume.bytes.per.second".into(),
            "0".into(),
        );
        assert_eq!(block_scanner_config_from_extra(&extra).bytes_per_second, 0);

        extra.insert(
            "dfs.block.scanner.volume.bytes.per.second".into(),
            "2097152".into(),
        );
        extra.insert("dfs.datanode.scan.period.hours".into(), "0".into());
        let zero_period = block_scanner_config_from_extra(&extra);
        assert_eq!(zero_period.bytes_per_second, 2_097_152);
        assert_eq!(zero_period.scan_period, Duration::ZERO);

        // Disabled scanner skips checksum verification completely.
        let dir = std::env::temp_dir().join(format!(
            "hdfs-dn-throttle-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let blocks_dir = storage.root().join("blocks");
        fs::create_dir_all(&blocks_dir).unwrap();
        let payload = b"healthy-data";
        let crcs = crate::checksum::checksum_reader(
            std::io::Cursor::new(payload),
            crate::checksum::ChecksumKind::Crc32c,
            512,
        )
        .unwrap();
        fs::write(blocks_dir.join("3001"), payload).unwrap();
        write_sidecar(
            &blocks_dir.join("3001.chk"),
            &Sidecar {
                generation: 7,
                kind: crate::checksum::ChecksumKind::Crc32c,
                bpc: 512,
                len: payload.len() as u64,
                crcs,
                block_pool_id: "BP-TEST".into(),
            },
        )
        .unwrap();
        let replicas = ReplicaSet::new(storage);
        // Populate finalized replica cache, then introduce bit-rot on disk.
        assert_eq!(replicas.finalized().len(), 1);
        fs::write(blocks_dir.join("3001"), b"corrupt-data").unwrap();

        let mut disabled = BlockScannerState::new(BlockScannerConfig {
            bytes_per_second: 0,
            scan_period: Duration::from_secs(3600),
        });
        assert!(verify_block_checksums_throttled(&replicas, &mut disabled).is_empty());

        // Enabled scanner checks once, then skips within scan_period.
        let mut state = BlockScannerState::new(BlockScannerConfig {
            bytes_per_second: 1_048_576,
            scan_period: Duration::from_secs(504 * 3600),
        });
        assert_eq!(
            verify_block_checksums_throttled(&replicas, &mut state),
            vec![3001]
        );
        assert!(
            verify_block_checksums_throttled(&replicas, &mut state).is_empty(),
            "block already verified within 504h scan period must be skipped"
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
