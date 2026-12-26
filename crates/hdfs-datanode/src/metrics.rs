//! DataNode metrics in the shape Hadoop exposes on its HTTP port.
//!
//! A json-exporter job that reads Hadoop `/jmx` lowercases DataNodeActivity
//! attributes (`BlocksRemoved` becomes `hadoop_datanode_blocksremoved`).
//! Those attributes live on
//! `Hadoop:service=DataNode,name=DataNodeActivity-<host>-<xferPort>`.
//! With hostname `nodea.example` and port 9866 the bean is
//! `DataNodeActivity-nodea.example-9866`.
//!
//! Per-NameNode block-report counters use Hadoop's suffix
//! `BlockReportsFor` + `{nameservice}-{nnid}` (`BlockReportsForns1-nn1NumOps`).
//! They are on the same bean.
//!
//! `JvmMetrics.MemHeapUsedM` here is resident set in megabytes, and
//! `java.lang:type=OperatingSystem` `ProcessCpuTime` is CPU nanoseconds.
//! This process does not write a node_exporter textfile.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use crate::messages::StorageStats;
use crate::status::InfoView;

pub const MAX_XCEIVERS: u32 = 32;

/// Counters and gauges the HTTP pages render.
///
/// `AtomicU64` is not used: `armv7-unknown-linux-gnueabihf` has no 64-bit
/// atomics. One mutex covers the set.
#[derive(Debug, Clone)]
pub struct DnMetrics {
    inner: Arc<Mutex<Snapshot>>,
    xceivers: Arc<AtomicU32>,
}

#[derive(Debug, Clone, Default)]
struct Snapshot {
    bytes_written: u64,
    bytes_read: u64,
    blocks_written: u64,
    blocks_read: u64,
    blocks_removed: u64,
    volume_failures: u64,
    failed_storage_locations: Vec<String>,
    last_volume_failure_date: u64,
    estimated_capacity_lost_total: u64,
    last_known_capacity: u64,
    ram_disk_blocks_evicted_without_read: u64,
    block_reports: u64,
    block_report_total_us: u64,
    incremental_block_reports: u64,
    incremental_block_report_total_us: u64,
    per_nn: Vec<NnReport>,
    capacity: u64,
    dfs_used: u64,
    remaining: u64,
    num_blocks: u64,
    mem_heap_used_m: u64,
    mem_heap_committed_m: u64,
    mem_heap_max_m: u64,
    threads_runnable: u64,
    cpu_nanos: u64,
    xmits_in_progress: u32,
    scanner_scans_completed: u64,
    scanner_last_scan_ms: u64,
    scanner_last_duration_ms: u64,
    scanner_blocks_on_disk: u64,
    scanner_blocks_in_memory: u64,
    scanner_missing_meta_files: u64,
    scanner_missing_block_files: u64,
    scanner_missing_memory_blocks: u64,
    scanner_missing_disk_blocks: u64,
    scanner_mismatch_blocks: u64,
    scanner_volume_healthy: bool,
}

#[derive(Debug, Clone)]
struct NnReport {
    suffix: String,
    block_reports: u64,
    block_report_total_us: u64,
    incremental: u64,
    incremental_total_us: u64,
}

impl Default for DnMetrics {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Snapshot {
                scanner_volume_healthy: true,
                ..Snapshot::default()
            })),
            xceivers: Arc::new(AtomicU32::new(0)),
        }
    }
}

impl DnMetrics {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_bytes_written(&self, n: u64) {
        let mut snap = self.lock();
        snap.bytes_written = snap.bytes_written.saturating_add(n);
        snap.blocks_written = snap.blocks_written.saturating_add(1);
        snap.dfs_used = snap.dfs_used.saturating_add(n);
        snap.num_blocks = snap.num_blocks.saturating_add(1);
    }

    pub fn add_bytes_read(&self, n: u64) {
        let mut snap = self.lock();
        snap.bytes_read = snap.bytes_read.saturating_add(n);
        snap.blocks_read = snap.blocks_read.saturating_add(1);
    }

    pub fn add_blocks_removed(&self, n: u64) {
        let mut snap = self.lock();
        snap.blocks_removed = snap.blocks_removed.saturating_add(n);
    }

    /// Record the outcome of one directory scan + volume health check.
    pub fn record_directory_scan(&self, report: &crate::scanner::ScanReport) {
        let mut snap = self.lock();
        snap.scanner_scans_completed = snap.scanner_scans_completed.saturating_add(1);
        snap.scanner_last_scan_ms = report.last_scan_ms;
        snap.scanner_last_duration_ms = report.duration_ms;
        snap.scanner_blocks_on_disk = report.blocks_on_disk;
        snap.scanner_blocks_in_memory = report.blocks_in_memory;
        snap.scanner_missing_meta_files = report.missing_meta_files;
        snap.scanner_missing_block_files = report.missing_block_files;
        snap.scanner_missing_memory_blocks = report.missing_memory_blocks;
        snap.scanner_missing_disk_blocks = report.missing_disk_blocks;
        snap.scanner_mismatch_blocks = report.mismatch_blocks;
        snap.scanner_volume_healthy = report.volume_healthy;
        if !report.volume_healthy && snap.volume_failures == 0 {
            snap.volume_failures = 1;
        } else if report.volume_healthy {
            snap.volume_failures = 0;
        }
    }

    /// `None` when 32 transfers are already in progress.
    pub fn try_enter_xceiver(&self) -> Option<XceiverGuard> {
        let prev = self.xceivers.fetch_add(1, Ordering::Relaxed);
        if prev >= MAX_XCEIVERS {
            self.xceivers.fetch_sub(1, Ordering::Relaxed);
            None
        } else {
            Some(XceiverGuard {
                left: Arc::clone(&self.xceivers),
            })
        }
    }

    #[must_use]
    pub fn xceiver_count(&self) -> u32 {
        self.xceivers.load(Ordering::Relaxed).min(MAX_XCEIVERS)
    }

    #[must_use]
    pub fn storage_view(&self) -> StorageStats {
        let snap = self.lock();
        StorageStats {
            capacity: snap.capacity,
            dfs_used: snap.dfs_used,
            remaining: snap.remaining,
            block_pool_used: snap.dfs_used,
            blocks: snap.num_blocks,
            xmits_in_progress: snap.xmits_in_progress,
            xceiver_count: 0,
            failed_volumes: u32::try_from(snap.volume_failures).unwrap_or(u32::MAX),
            failed_storage_locations: snap.failed_storage_locations.clone(),
            last_volume_failure_date: snap.last_volume_failure_date,
            estimated_capacity_lost_total: snap.estimated_capacity_lost_total,
        }
    }

    #[must_use]
    pub fn xmits_in_progress(&self) -> u32 {
        self.lock().xmits_in_progress
    }

    pub fn add_xmits_in_progress(&self, delta: i32) {
        let mut snap = self.lock();
        if delta >= 0 {
            snap.xmits_in_progress = snap.xmits_in_progress.saturating_add(delta as u32);
        } else {
            snap.xmits_in_progress = snap.xmits_in_progress.saturating_sub(delta.unsigned_abs());
        }
    }

    pub fn set_volume_failures(&self, n: u64) {
        self.lock().volume_failures = n;
    }

    /// Record one failed storage volume and its estimated capacity lost (bytes).
    /// Repeated checks for the same location are idempotent.
    pub fn record_volume_failure(&self, location: &str, capacity_lost_bytes: u64, at_ms: u64) {
        let mut snap = self.lock();
        if !snap
            .failed_storage_locations
            .iter()
            .any(|existing| existing == location)
        {
            snap.failed_storage_locations.push(location.to_string());
            snap.volume_failures = snap.volume_failures.saturating_add(1);
            snap.estimated_capacity_lost_total = snap
                .estimated_capacity_lost_total
                .saturating_add(capacity_lost_bytes);
        }
        snap.last_volume_failure_date = at_ms;
    }

    /// Check whether a data volume root is accessible; if not, record a volume failure
    /// using the last known volume capacity.
    pub fn check_volume_health(&self, root: &std::path::Path) -> bool {
        let healthy = root.is_dir() && std::fs::read_dir(root).is_ok();
        if !healthy {
            let last_cap = self.lock().last_known_capacity;
            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
                .unwrap_or(0);
            self.record_volume_failure(&root.display().to_string(), last_cap, now_ms);
        }
        healthy
    }

    pub fn set_dataset(&self, capacity: u64, dfs_used: u64, remaining: u64, num_blocks: u64) {
        let mut snap = self.lock();
        snap.capacity = capacity;
        if capacity > 0 {
            snap.last_known_capacity = capacity;
        }
        snap.dfs_used = dfs_used;
        snap.remaining = remaining;
        snap.num_blocks = num_blocks;
    }

    pub fn set_process(&self, sample: &ProcessSample) {
        let mut snap = self.lock();
        let used_m = sample.rss_bytes / (1024 * 1024);
        snap.mem_heap_used_m = used_m;
        snap.mem_heap_committed_m = used_m;
        snap.mem_heap_max_m = sample.mem_total_bytes / (1024 * 1024);
        snap.threads_runnable = sample.threads;
        snap.cpu_nanos = sample.cpu_nanos;
    }

    /// One full block report, plus the `For{nameservice}-{nnid}` counter.
    pub fn incr_block_report(&self, rpc_suffix: &str) {
        self.record_block_report(rpc_suffix, std::time::Duration::ZERO);
    }

    /// Record one full block report and its elapsed latency.
    pub fn record_block_report(&self, rpc_suffix: &str, elapsed: std::time::Duration) {
        let us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        let mut snap = self.lock();
        snap.block_reports = snap.block_reports.saturating_add(1);
        snap.block_report_total_us = snap.block_report_total_us.saturating_add(us);
        if !rpc_suffix.is_empty() {
            let row = touch(&mut snap.per_nn, rpc_suffix);
            row.block_reports = row.block_reports.saturating_add(1);
            row.block_report_total_us = row.block_report_total_us.saturating_add(us);
        }
    }

    pub fn incr_incremental_block_report(&self, rpc_suffix: &str) {
        self.record_incremental_block_report(rpc_suffix, std::time::Duration::ZERO);
    }

    /// Record one incremental block report and its elapsed latency.
    pub fn record_incremental_block_report(&self, rpc_suffix: &str, elapsed: std::time::Duration) {
        let us = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX);
        let mut snap = self.lock();
        snap.incremental_block_reports = snap.incremental_block_reports.saturating_add(1);
        snap.incremental_block_report_total_us =
            snap.incremental_block_report_total_us.saturating_add(us);
        if !rpc_suffix.is_empty() {
            let row = touch(&mut snap.per_nn, rpc_suffix);
            row.incremental = row.incremental.saturating_add(1);
            row.incremental_total_us = row.incremental_total_us.saturating_add(us);
        }
    }

    /// Prometheus text, Hadoop 3.5 `PrometheusMetricsSink` names.
    #[must_use]
    pub fn prometheus(&self, hostname: &str, xfer_port: u32) -> String {
        self.prometheus_with_info(hostname, xfer_port, None)
    }

    /// Prometheus text, including numeric `DataNodeInfo` series.
    #[must_use]
    pub fn prometheus_with_info(
        &self,
        hostname: &str,
        xfer_port: u32,
        info: Option<&InfoView>,
    ) -> String {
        let snap = self.lock();
        let activity = format!("DataNodeActivity-{hostname}-{xfer_port}");
        let mut out = String::new();
        prom_counter(
            &mut out,
            "DataNodeActivity",
            "BytesWritten",
            &activity,
            hostname,
            snap.bytes_written,
        );
        prom_counter(
            &mut out,
            "DataNodeActivity",
            "BytesRead",
            &activity,
            hostname,
            snap.bytes_read,
        );
        prom_counter(
            &mut out,
            "DataNodeActivity",
            "BlocksWritten",
            &activity,
            hostname,
            snap.blocks_written,
        );
        prom_counter(
            &mut out,
            "DataNodeActivity",
            "BlocksRead",
            &activity,
            hostname,
            snap.blocks_read,
        );
        prom_counter(
            &mut out,
            "DataNodeActivity",
            "BlocksRemoved",
            &activity,
            hostname,
            snap.blocks_removed,
        );
        prom_gauge(
            &mut out,
            "DataNodeActivity",
            "VolumeFailures",
            &activity,
            hostname,
            snap.volume_failures,
        );
        prom_gauge(
            &mut out,
            "FSDatasetState",
            "Capacity",
            "FSDatasetState",
            hostname,
            snap.capacity,
        );
        prom_gauge(
            &mut out,
            "FSDatasetState",
            "DfsUsed",
            "FSDatasetState",
            hostname,
            snap.dfs_used,
        );
        prom_gauge(
            &mut out,
            "FSDatasetState",
            "Remaining",
            "FSDatasetState",
            hostname,
            snap.remaining,
        );
        prom_gauge(
            &mut out,
            "FSDatasetState",
            "NumBlocks",
            "FSDatasetState",
            hostname,
            snap.num_blocks,
        );
        prom_gauge(
            &mut out,
            "FSDatasetState",
            "NumFailedVolumes",
            "FSDatasetState",
            hostname,
            snap.volume_failures,
        );
        prom_gauge(
            &mut out,
            "FSDatasetState",
            "EstimatedCapacityLostTotal",
            "FSDatasetState",
            hostname,
            snap.estimated_capacity_lost_total,
        );
        prom_gauge(
            &mut out,
            "DataNodeActivity",
            "VolumeFailuresTotal",
            "DataNodeActivity",
            hostname,
            snap.volume_failures,
        );
        prom_gauge(
            &mut out,
            "DataNodeActivity",
            "BlockReportsNumOps",
            "DataNodeActivity",
            hostname,
            snap.block_reports,
        );
        prom_gauge_f64(
            &mut out,
            "DataNodeActivity",
            "BlockReportsAvgTime",
            "DataNodeActivity",
            hostname,
            avg_ms(snap.block_report_total_us, snap.block_reports),
        );
        prom_gauge(
            &mut out,
            "DataNodeActivity",
            "IncrementalBlockReportsNumOps",
            "DataNodeActivity",
            hostname,
            snap.incremental_block_reports,
        );
        prom_gauge_f64(
            &mut out,
            "DataNodeActivity",
            "IncrementalBlockReportsAvgTime",
            "DataNodeActivity",
            hostname,
            avg_ms(
                snap.incremental_block_report_total_us,
                snap.incremental_block_reports,
            ),
        );
        prom_gauge(
            &mut out,
            "JvmMetrics",
            "MemHeapUsedM",
            "JvmMetrics",
            hostname,
            snap.mem_heap_used_m,
        );
        prom_gauge(&mut out, "JvmMetrics", "GcCount", "JvmMetrics", hostname, 0);
        prom_gauge(
            &mut out,
            "JvmMetrics",
            "ThreadsRunnable",
            "JvmMetrics",
            hostname,
            snap.threads_runnable,
        );
        prom_counter(
            &mut out,
            "DirectoryScanner",
            "ScansCompleted",
            "DirectoryScanner",
            hostname,
            snap.scanner_scans_completed,
        );
        prom_gauge(
            &mut out,
            "DirectoryScanner",
            "LastScanMs",
            "DirectoryScanner",
            hostname,
            snap.scanner_last_scan_ms,
        );
        prom_gauge(
            &mut out,
            "DirectoryScanner",
            "LastScanDurationMs",
            "DirectoryScanner",
            hostname,
            snap.scanner_last_duration_ms,
        );
        prom_gauge(
            &mut out,
            "DirectoryScanner",
            "BlocksOnDisk",
            "DirectoryScanner",
            hostname,
            snap.scanner_blocks_on_disk,
        );
        prom_gauge(
            &mut out,
            "DirectoryScanner",
            "MissingMetaFiles",
            "DirectoryScanner",
            hostname,
            snap.scanner_missing_meta_files,
        );
        prom_gauge(
            &mut out,
            "DirectoryScanner",
            "MissingBlockFiles",
            "DirectoryScanner",
            hostname,
            snap.scanner_missing_block_files,
        );
        prom_gauge(
            &mut out,
            "DirectoryScanner",
            "MissingMemoryBlocks",
            "DirectoryScanner",
            hostname,
            snap.scanner_missing_memory_blocks,
        );
        prom_gauge(
            &mut out,
            "DirectoryScanner",
            "MissingDiskBlocks",
            "DirectoryScanner",
            hostname,
            snap.scanner_missing_disk_blocks,
        );
        prom_gauge(
            &mut out,
            "DirectoryScanner",
            "MismatchBlocks",
            "DirectoryScanner",
            hostname,
            snap.scanner_mismatch_blocks,
        );
        prom_gauge(
            &mut out,
            "DirectoryScanner",
            "VolumeHealthy",
            "DirectoryScanner",
            hostname,
            u64::from(snap.scanner_volume_healthy),
        );
        if let Some(info) = info {
            prom_gauge(
                &mut out,
                "DataNodeInfo",
                "XceiverCount",
                "DataNodeInfo",
                hostname,
                u64::from(info.xceiver_count),
            );
            prom_gauge(
                &mut out,
                "DataNodeInfo",
                "ActiveTransferThreadCount",
                "DataNodeInfo",
                hostname,
                u64::from(info.active_transfer_threads),
            );
            prom_gauge(
                &mut out,
                "DataNodeInfo",
                "XmitsInProgress",
                "DataNodeInfo",
                hostname,
                u64::from(info.xmits_in_progress),
            );
            prom_gauge(
                &mut out,
                "DataNodeInfo",
                "DNStartedTimeInMillis",
                "DataNodeInfo",
                hostname,
                info.started_ms,
            );
            prom_gauge(
                &mut out,
                "DataNodeInfo",
                "SecurityEnabled",
                "DataNodeInfo",
                hostname,
                0,
            );
        }
        out
    }

    /// Hadoop `/jmx` document. `qry` is the optional `?qry=` ObjectName filter.
    #[must_use]
    pub fn jmx(
        &self,
        hostname: &str,
        xfer_port: u32,
        datanode_uuid: &str,
        qry: Option<&str>,
    ) -> String {
        self.jmx_with_info(hostname, xfer_port, datanode_uuid, qry, None)
    }

    /// Hadoop `/jmx` document, optionally including `DataNodeInfo`.
    #[must_use]
    pub fn jmx_with_info(
        &self,
        hostname: &str,
        xfer_port: u32,
        datanode_uuid: &str,
        qry: Option<&str>,
        info: Option<&InfoView>,
    ) -> String {
        let snap = self.lock();
        let activity = format!("DataNodeActivity-{hostname}-{xfer_port}");
        let dataset = format!("FSDatasetState-{datanode_uuid}");
        let mut per_nn = String::new();
        for row in &snap.per_nn {
            let suffix = json_escape(&row.suffix);
            per_nn.push_str(&format!(
                ",\"BlockReportsFor{suffix}NumOps\":{br},\"BlockReportsFor{suffix}AvgTime\":{br_avg:.3},\"IncrementalBlockReportsFor{suffix}NumOps\":{inc},\"IncrementalBlockReportsFor{suffix}AvgTime\":{inc_avg:.3}",
                br = row.block_reports,
                br_avg = avg_ms(row.block_report_total_us, row.block_reports),
                inc = row.incremental,
                inc_avg = avg_ms(row.incremental_total_us, row.incremental),
            ));
        }
        let beans = [
            format!(
                concat!(
                    "{{\"name\":\"Hadoop:service=DataNode,name={activity}\",",
                    "\"modelerType\":\"org.apache.hadoop.hdfs.server.datanode.metrics.DataNodeMetrics\",",
                    "\"tag.Hostname\":\"{hostname}\",",
                    "\"BytesWritten\":{bytes_written},\"BytesRead\":{bytes_read},",
                    "\"BlocksWritten\":{blocks_written},\"BlocksRead\":{blocks_read},",
                    "\"BlocksRemoved\":{blocks_removed},\"VolumeFailures\":{volume_failures},\"VolumeFailuresTotal\":{volume_failures},",
                    "\"RamDiskBlocksEvictedWithoutRead\":{ram},",
                    "\"BlockReportsNumOps\":{br},\"BlockReportsAvgTime\":{br_avg:.3},",
                    "\"IncrementalBlockReportsNumOps\":{ibr},\"IncrementalBlockReportsAvgTime\":{ibr_avg:.3}",
                    "{per_nn}}}"
                ),
                activity = json_escape(&activity),
                hostname = json_escape(hostname),
                bytes_written = snap.bytes_written,
                bytes_read = snap.bytes_read,
                blocks_written = snap.blocks_written,
                blocks_read = snap.blocks_read,
                blocks_removed = snap.blocks_removed,
                volume_failures = snap.volume_failures,
                ram = snap.ram_disk_blocks_evicted_without_read,
                br = snap.block_reports,
                br_avg = avg_ms(snap.block_report_total_us, snap.block_reports),
                ibr = snap.incremental_block_reports,
                ibr_avg = avg_ms(snap.incremental_block_report_total_us, snap.incremental_block_reports),
                per_nn = per_nn,
            ),
            format!(
                concat!(
                    "{{\"name\":\"Hadoop:service=DataNode,name={dataset}\",",
                    "\"modelerType\":\"org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetImpl\",",
                    "\"tag.Hostname\":\"{hostname}\",",
                    "\"Capacity\":{capacity},\"DfsUsed\":{dfs_used},\"Remaining\":{remaining},",
                    "\"NumBlocks\":{num_blocks},\"NumFailedVolumes\":{volume_failures},\"EstimatedCapacityLostTotal\":{est_cap_lost}}}"
                ),
                dataset = json_escape(&dataset),
                hostname = json_escape(hostname),
                capacity = snap.capacity,
                dfs_used = snap.dfs_used,
                remaining = snap.remaining,
                num_blocks = snap.num_blocks,
                volume_failures = snap.volume_failures,
                est_cap_lost = snap.estimated_capacity_lost_total,
            ),
            format!(
                concat!(
                    "{{\"name\":\"Hadoop:service=DataNode,name=JvmMetrics\",",
                    "\"modelerType\":\"org.apache.hadoop.metrics2.source.JvmMetrics\",",
                    "\"tag.ProcessName\":\"DataNode\",",
                    "\"MemHeapUsedM\":{used},\"MemHeapCommittedM\":{committed},\"MemHeapMaxM\":{max},",
                    "\"GcCount\":0,\"GcTimeMillis\":0,\"ThreadsRunnable\":{threads}}}"
                ),
                used = snap.mem_heap_used_m,
                committed = snap.mem_heap_committed_m,
                max = snap.mem_heap_max_m,
                threads = snap.threads_runnable,
            ),
            format!(
                concat!(
                    "{{\"name\":\"Hadoop:service=DataNode,name=DirectoryScanner\",",
                    "\"modelerType\":\"org.apache.hadoop.hdfs.server.datanode.DirectoryScanner\",",
                    "\"tag.Hostname\":\"{hostname}\",",
                    "\"ScansCompleted\":{scans},",
                    "\"LastScanMs\":{last_ms},",
                    "\"LastScanDurationMs\":{dur_ms},",
                    "\"BlocksOnDisk\":{on_disk},",
                    "\"BlocksInMemory\":{in_mem},",
                    "\"MissingMetaFiles\":{miss_meta},",
                    "\"MissingBlockFiles\":{miss_blk},",
                    "\"MissingMemoryBlocks\":{miss_mem},",
                    "\"MissingDiskBlocks\":{miss_disk},",
                    "\"MismatchBlocks\":{mismatch},",
                    "\"VolumeHealthy\":{healthy}}}"
                ),
                hostname = json_escape(hostname),
                scans = snap.scanner_scans_completed,
                last_ms = snap.scanner_last_scan_ms,
                dur_ms = snap.scanner_last_duration_ms,
                on_disk = snap.scanner_blocks_on_disk,
                in_mem = snap.scanner_blocks_in_memory,
                miss_meta = snap.scanner_missing_meta_files,
                miss_blk = snap.scanner_missing_block_files,
                miss_mem = snap.scanner_missing_memory_blocks,
                miss_disk = snap.scanner_missing_disk_blocks,
                mismatch = snap.scanner_mismatch_blocks,
                healthy = snap.scanner_volume_healthy,
            ),
            format!(
                "{{\"name\":\"java.lang:type=OperatingSystem\",\"ProcessCpuTime\":{}}}",
                snap.cpu_nanos
            ),
        ];
        let mut beans: Vec<String> = beans.into_iter().collect();
        if let Some(info) = info {
            beans.insert(0, datanode_info_bean(info));
        }
        let kept: Vec<&str> = beans
            .iter()
            .map(String::as_str)
            .filter(|bean| qry.is_none_or(|query| bean_matches(bean, query)))
            .collect();
        format!("{{\"beans\":[{}]}}", kept.join(","))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Snapshot> {
        self.inner.lock().unwrap_or_else(|err| err.into_inner())
    }
}

/// `PrometheusMetricsSink.prometheusName` for one record and one metric.
#[must_use]
pub fn prometheus_name(record: &str, metric: &str) -> String {
    let base = format!("{}{}", capitalize(record), capitalize(metric));
    let mut parts: Vec<String> = Vec::new();
    let mut current = String::new();
    let chars: Vec<char> = base.chars().collect();
    for (index, ch) in chars.iter().copied().enumerate() {
        if index > 0 && camel_split(&chars, index) && !current.is_empty() {
            parts.push(std::mem::take(&mut current));
        }
        current.push(ch);
    }
    if !current.is_empty() {
        parts.push(current);
    }
    let mut joined = parts.join("_").to_ascii_lowercase();
    let mut cleaned = String::with_capacity(joined.len());
    let mut prev_underscore = false;
    for ch in joined.drain(..) {
        if ch.is_ascii_alphanumeric() {
            cleaned.push(ch);
            prev_underscore = false;
        } else if !prev_underscore {
            cleaned.push('_');
            prev_underscore = true;
        }
    }
    cleaned.trim_matches('_').to_string()
}

fn capitalize(value: &str) -> String {
    let mut chars = value.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
        None => String::new(),
    }
}

fn camel_split(chars: &[char], index: usize) -> bool {
    let cur = chars[index];
    if !cur.is_ascii_uppercase() {
        return false;
    }
    let prev = chars[index - 1];
    let prev_is_boundary = prev == '_' || prev.is_ascii_uppercase();
    let next_lower = chars
        .get(index + 1)
        .is_some_and(|next| next.is_ascii_lowercase());
    !prev_is_boundary || next_lower
}

fn prom_counter(
    out: &mut String,
    record: &str,
    metric: &str,
    name: &str,
    hostname: &str,
    value: u64,
) {
    prom_line(out, record, metric, "counter", name, hostname, value);
}

fn prom_gauge(
    out: &mut String,
    record: &str,
    metric: &str,
    name: &str,
    hostname: &str,
    value: u64,
) {
    prom_line(out, record, metric, "gauge", name, hostname, value);
}

fn prom_line(
    out: &mut String,
    record: &str,
    metric: &str,
    kind: &str,
    name: &str,
    hostname: &str,
    value: u64,
) {
    let key = prometheus_name(record, metric);
    out.push_str("# HELP ");
    out.push_str(&key);
    out.push(' ');
    out.push_str(record);
    out.push(' ');
    out.push_str(metric);
    out.push('\n');
    out.push_str("# TYPE ");
    out.push_str(&key);
    out.push(' ');
    out.push_str(kind);
    out.push('\n');
    out.push_str(&key);
    out.push_str("{name=\"");
    out.push_str(name);
    out.push_str("\",hostname=\"");
    out.push_str(hostname);
    out.push_str("\"} ");
    out.push_str(&value.to_string());
    out.push('\n');
}

fn avg_ms(total_us: u64, ops: u64) -> f64 {
    if ops == 0 {
        0.0
    } else {
        (total_us as f64) / (ops as f64) / 1000.0
    }
}

fn prom_gauge_f64(
    out: &mut String,
    bean: &str,
    field: &str,
    name: &str,
    hostname: &str,
    value: f64,
) {
    let metric = prometheus_name(bean, field);
    out.push_str("# HELP ");
    out.push_str(&metric);
    out.push(' ');
    out.push_str(bean);
    out.push(' ');
    out.push_str(field);
    out.push_str(" (ms)\n");
    out.push_str("# TYPE ");
    out.push_str(&metric);
    out.push_str(" gauge\n");
    out.push_str(&metric);
    out.push_str("{name=\"");
    out.push_str(name);
    out.push_str("\",hostname=\"");
    out.push_str(hostname);
    out.push_str("\"} ");
    out.push_str(&format!("{value:.3}"));
    out.push('\n');
}

fn json_escape(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

pub struct XceiverGuard {
    left: Arc<AtomicU32>,
}

impl Drop for XceiverGuard {
    fn drop(&mut self) {
        self.left.fetch_sub(1, Ordering::Relaxed);
    }
}

fn touch<'a>(rows: &'a mut Vec<NnReport>, suffix: &str) -> &'a mut NnReport {
    if let Some(index) = rows.iter().position(|row| row.suffix == suffix) {
        return &mut rows[index];
    }
    rows.push(NnReport {
        suffix: suffix.to_string(),
        block_reports: 0,
        block_report_total_us: 0,
        incremental: 0,
        incremental_total_us: 0,
    });
    rows.last_mut().expect("just pushed")
}

fn bean_matches(bean: &str, qry: &str) -> bool {
    let name = bean
        .split("\"name\":\"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .unwrap_or("");
    object_name_matches(name, qry)
}

/// Hadoop ObjectName query: `*` is a run of any characters.
fn object_name_matches(name: &str, qry: &str) -> bool {
    let parts: Vec<&str> = qry.split('*').collect();
    let mut rest = name;
    if !rest.starts_with(parts[0]) {
        return false;
    }
    rest = &rest[parts[0].len()..];
    for (index, part) in parts.iter().enumerate().skip(1) {
        if part.is_empty() {
            if index + 1 == parts.len() {
                return true;
            }
            continue;
        }
        let Some(found) = rest.find(part) else {
            return false;
        };
        rest = &rest[found + part.len()..];
    }
    rest.is_empty() || qry.ends_with('*')
}

/// Process counters a later runtime-metrics change could read from `/jmx`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ProcessSample {
    pub rss_bytes: u64,
    pub threads: u64,
    /// `utime+stime` converted with a 100 Hz tick, in nanoseconds.
    pub cpu_nanos: u64,
    pub mem_total_bytes: u64,
}

/// Resident set, CPU time, and machine RAM from `/proc`. Zeros off Linux.
#[must_use]
pub fn process_sample() -> ProcessSample {
    let mut sample = ProcessSample::default();
    if let Ok(text) = std::fs::read_to_string("/proc/self/status") {
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                sample.rss_bytes = rest
                    .split_whitespace()
                    .next()
                    .and_then(|n| n.parse::<u64>().ok())
                    .unwrap_or(0)
                    .saturating_mul(1024);
            } else if let Some(rest) = line.strip_prefix("Threads:") {
                sample.threads = rest.trim().parse().unwrap_or(0);
            }
        }
    }
    if let Ok(text) = std::fs::read_to_string("/proc/meminfo") {
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                let kb = rest
                    .split_whitespace()
                    .next()
                    .and_then(|n| n.parse::<u64>().ok())
                    .unwrap_or(0);
                sample.mem_total_bytes = kb.saturating_mul(1024);
            }
        }
    }
    if let Ok(stat) = std::fs::read_to_string("/proc/self/stat") {
        if let Some((_, after)) = stat.rsplit_once(')') {
            let mut fields = after.split_whitespace();
            let utime = fields.nth(11).and_then(|n| n.parse::<u64>().ok());
            let stime = fields.next().and_then(|n| n.parse::<u64>().ok());
            if let (Some(utime), Some(stime)) = (utime, stime) {
                // Linux CLK_TCK is 100 on the armv7 boards and on x86_64.
                sample.cpu_nanos = utime.saturating_add(stime).saturating_mul(10_000_000);
            }
        }
    }
    sample
}

fn datanode_info_bean(info: &InfoView) -> String {
    format!(
        concat!(
            "{{\"name\":\"Hadoop:service=DataNode,name=DataNodeInfo\",",
            "\"modelerType\":\"org.apache.hadoop.hdfs.server.datanode.DataNode\",",
            "\"Version\":\"3.5.0, rhdfs-rs\",",
            "\"SoftwareVersion\":\"3.5.0\",",
            "\"RpcPort\":\"{rpc}\",",
            "\"HttpPort\":\"{http}\",",
            "\"DataPort\":\"{data}\",",
            "\"NamenodeAddresses\":\"{nn}\",",
            "\"DatanodeHostname\":\"{host}\",",
            "\"BPServiceActorInfo\":\"{actors}\",",
            "\"VolumeInfo\":\"{volumes}\",",
            "\"ClusterId\":\"{cluster}\",",
            "\"XceiverCount\":{xceivers},",
            "\"ActiveTransferThreadCount\":{threads},",
            "\"XmitsInProgress\":{xmits},",
            "\"DatanodeNetworkCounts\":[],",
            "\"DiskBalancerStatus\":\"\",",
            "\"SendPacketDownstreamAvgInfo\":null,",
            "\"SlowDisks\":null,",
            "\"SecurityEnabled\":false,",
            "\"DNStartedTimeInMillis\":{started}}}"
        ),
        rpc = info.ipc_port,
        http = info.http_port,
        data = info.data_port,
        nn = json_escape(&info.namenode_addresses),
        host = json_escape(&info.hostname),
        actors = json_escape(&info.bp_service_actor_info),
        volumes = json_escape(&info.volume_info),
        cluster = json_escape(&info.cluster_id),
        xceivers = info.xceiver_count,
        threads = info.active_transfer_threads,
        xmits = info.xmits_in_progress,
        started = info.started_ms,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prometheus_names_match_hadoop_3_5_sink() {
        assert_eq!(
            prometheus_name("DataNodeActivity", "BytesWritten"),
            "data_node_activity_bytes_written"
        );
        assert_eq!(
            prometheus_name("FSDatasetState", "Capacity"),
            "fs_dataset_state_capacity"
        );
        assert_eq!(
            prometheus_name("FSDatasetState", "DfsUsed"),
            "fs_dataset_state_dfs_used"
        );
        assert_eq!(
            prometheus_name("JvmMetrics", "MemHeapUsedM"),
            "jvm_metrics_mem_heap_used_m"
        );
        assert_eq!(
            prometheus_name("DataNodeActivity-nodea-9866", "BytesRead"),
            "data_node_activity_nodea_9866_bytes_read"
        );
        assert_eq!(
            prometheus_name("DataNodeInfo", "XceiverCount"),
            "data_node_info_xceiver_count"
        );
        assert_eq!(
            prometheus_name("DataNodeInfo", "DNStartedTimeInMillis"),
            "data_node_info_dn_started_time_in_millis"
        );
    }

    #[test]
    fn jmx_and_prom_include_the_three_beans() {
        let metrics = DnMetrics::new();
        metrics.add_bytes_written(40);
        metrics.set_dataset(1000, 40, 500, 1);
        metrics.set_process(&ProcessSample {
            rss_bytes: 3 * 1024 * 1024,
            threads: 4,
            cpu_nanos: 2_000_000_000,
            mem_total_bytes: 483 * 1024 * 1024,
        });
        metrics.incr_block_report("ns1-nn1");
        metrics.incr_incremental_block_report("ns1-nn2");
        let prom = metrics.prometheus("nodea.example", 9866);
        assert!(prom.contains("data_node_activity_bytes_written"));
        assert!(prom.contains("fs_dataset_state_capacity"));
        assert!(prom.contains("jvm_metrics_mem_heap_used_m"));
        assert!(prom.contains("} 40\n") || prom.contains(" 40\n"));
        let jmx = metrics.jmx("nodea.example", 9866, "dn-1", None);
        assert!(jmx.contains("name=DataNodeActivity-nodea.example-9866"));
        assert!(jmx.contains("\"RamDiskBlocksEvictedWithoutRead\":0"));
        assert!(jmx.contains("\"BlocksRemoved\":0"));
        assert!(jmx.contains("\"VolumeFailures\":0"));
        assert!(jmx.contains("\"BlockReportsNumOps\":1"));
        assert!(jmx.contains("\"IncrementalBlockReportsNumOps\":1"));
        assert!(jmx.contains("\"BlockReportsForns1-nn1NumOps\":1"));
        assert!(jmx.contains("\"IncrementalBlockReportsForns1-nn2NumOps\":1"));
        assert!(jmx.contains("name=FSDatasetState-dn-1"));
        assert!(jmx.contains("name=JvmMetrics"));
        assert!(jmx.contains("\"MemHeapUsedM\":3"));
        assert!(jmx.contains("\"MemHeapCommittedM\":3"));
        assert!(jmx.contains("\"GcCount\":0"));
        assert!(jmx.contains("\"ProcessCpuTime\":2000000000"));
        let filtered = metrics.jmx(
            "nodea.example",
            9866,
            "dn-1",
            Some("Hadoop:service=DataNode,name=DataNodeActivity*"),
        );
        assert!(filtered.contains("BlocksRemoved"));
        assert!(!filtered.contains("FSDatasetState"));
        assert!(!filtered.contains("ProcessCpuTime"));
    }

    #[test]
    fn jmx_and_prom_include_datanode_info() {
        let metrics = DnMetrics::new();
        let info = InfoView {
            hostname: "nodea.example".into(),
            data_port: 9866,
            http_port: 9864,
            ipc_port: 9867,
            cluster_id: "CID-1".into(),
            started_ms: 1_700_000_000_000,
            namenode_addresses: "{\"nn1\":\"BP-1\"}".into(),
            bp_service_actor_info: "[{\"NamenodeAddress\":\"nn1:8020\"}]".into(),
            volume_info: "{\"/data\":{\"usedSpace\":40}}".into(),
            xceiver_count: 2,
            active_transfer_threads: 2,
            xmits_in_progress: 1,
        };
        let jmx = metrics.jmx_with_info("nodea.example", 9866, "dn-1", None, Some(&info));
        assert!(jmx.contains("Hadoop:service=DataNode,name=DataNodeInfo"));
        for field in [
            "Version",
            "SoftwareVersion",
            "RpcPort",
            "HttpPort",
            "DataPort",
            "NamenodeAddresses",
            "DatanodeHostname",
            "BPServiceActorInfo",
            "VolumeInfo",
            "ClusterId",
            "XceiverCount",
            "ActiveTransferThreadCount",
            "XmitsInProgress",
            "DatanodeNetworkCounts",
            "DiskBalancerStatus",
            "SendPacketDownstreamAvgInfo",
            "SlowDisks",
            "SecurityEnabled",
            "DNStartedTimeInMillis",
        ] {
            assert!(jmx.contains(&format!("\"{field}\"")), "missing {field}");
        }
        assert!(jmx.contains("\"DataPort\":\"9866\""));
        assert!(jmx.contains("\"ClusterId\":\"CID-1\""));
        assert!(jmx.contains("\"XceiverCount\":2"));
        let filtered = metrics.jmx_with_info(
            "nodea.example",
            9866,
            "dn-1",
            Some("Hadoop:service=DataNode,name=DataNodeInfo"),
            Some(&info),
        );
        assert!(filtered.contains("DataNodeInfo"));
        assert!(!filtered.contains("FSDatasetState"));
        let prom = metrics.prometheus_with_info("nodea.example", 9866, Some(&info));
        assert!(prom.contains("data_node_info_xceiver_count"));
        assert!(prom.contains("data_node_info_active_transfer_thread_count"));
        assert!(prom.contains("data_node_info_xmits_in_progress"));
        assert!(prom.contains("data_node_info_dn_started_time_in_millis"));
        assert!(prom.contains("} 2\n"));
    }

    #[test]
    fn datanode_metrics_tracks_volume_failures_and_block_report_latency() {
        let m = DnMetrics::new();
        m.set_dataset(2_000_000_000, 100_000, 1_999_900_000, 5);
        let missing_dir = std::env::temp_dir().join("hdfs-dn-nonexistent-vol-check-test");
        let _ = std::fs::remove_dir_all(&missing_dir);
        assert!(!m.check_volume_health(&missing_dir));

        m.record_block_report("ns1-nn1", std::time::Duration::from_millis(24));
        m.record_incremental_block_report("ns1-nn1", std::time::Duration::from_millis(6));

        let stats = m.storage_view();
        assert_eq!(stats.failed_volumes, 1);
        assert_eq!(stats.estimated_capacity_lost_total, 2_000_000_000);
        assert_eq!(stats.failed_storage_locations.len(), 1);

        let jmx = m.jmx("nodea.example", 9866, "dn-1", None);
        assert!(jmx.contains("\"VolumeFailures\":1"));
        assert!(jmx.contains("\"VolumeFailuresTotal\":1"));
        assert!(jmx.contains("\"NumFailedVolumes\":1"));
        assert!(jmx.contains("\"EstimatedCapacityLostTotal\":2000000000"));
        assert!(jmx.contains("\"BlockReportsNumOps\":1"));
        assert!(jmx.contains("\"BlockReportsAvgTime\":24.000"));
        assert!(jmx.contains("\"IncrementalBlockReportsAvgTime\":6.000"));

        let prom = m.prometheus("nodea.example", 9866);
        assert!(prom.contains("fs_dataset_state_num_failed_volumes"));
        assert!(prom.contains("fs_dataset_state_estimated_capacity_lost_total"));
        assert!(prom.contains("data_node_activity_block_reports_avg_time"));
    }
}
