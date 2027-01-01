//! Finalized replicas and the per-NameNode incremental-report queue.
//!
//! A block is reported as finalized after it is renamed from `rbw/` into
//! `blocks/`. Replicas already in `rbw/` stay on disk across a restart.
//! The report, visible length, and recovery all use the same checked record:
//! the highest valid generation, then the longest prefix whose checksums
//! match the bytes still in the data file. A native replica is advertised
//! only when its sidecar names a block pool. Startup does not delete block
//! bytes. The only startup rename is an interrupted native finalize, moving
//! a regular `rbw/<id>.chk` next to `blocks/<id>` when that checksum matches
//! and `blocks/<id>.chk` is absent. Each actor keeps its own queue until
//! `blockReceivedAndDeleted` succeeds.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, RwLock};

use std::os::unix::fs::MetadataExt;

use hdfs_proto::HdfsError;
use rustix::fs::{open, openat, Mode, OFlags};

use crate::bandwidth::BalancerBandwidth;
use crate::checksum::{self, ChecksumKind, ChunkChecksum};
use crate::java_layout::{
    self, MetaHeader, ReplicaState, StoredReplica, META_HEADER_LEN, META_VERSION,
};
use crate::messages::{BlockChange, BlockEvent, ReportedBlock};
use crate::storage::BlockStorage;

/// A native sidecar larger than this is not read. 8 MiB covers a 512 MiB
/// block at the default 512-byte chunk, and it stays far under the 483 MiB
/// boards this process runs on.
const MAX_NATIVE_SIDECAR: u64 = 8 * 1024 * 1024;

#[derive(Default)]
struct IbrSync {
    /// Per-actor (is_active, last_flushed_published_seq).
    actors: BTreeMap<String, (bool, u64)>,
}

#[derive(Clone)]
pub struct ReplicaSet {
    storage: BlockStorage,
    inner: Arc<Mutex<Queues>>,
    ibr_wait: Arc<(Mutex<IbrSync>, Condvar)>,
    /// Test gate: while true, the invalidate worker waits before applying a batch.
    #[cfg(test)]
    invalidate_gate: Arc<(Mutex<bool>, Condvar)>,
    short_circuit: crate::short_circuit::ShortCircuitRegistry,
    bandwidth: BalancerBandwidth,
    security: Arc<RwLock<crate::block_tokens::DataSecurity>>,
    #[cfg(test)]
    probe: Arc<ActorProbe>,
}

/// Per-volume counters for wake, heartbeat, and adoption regression tests.
#[cfg(test)]
pub(crate) struct ActorProbe {
    pub adoption_scans: std::sync::atomic::AtomicU64,
    pub heartbeats: std::sync::atomic::AtomicU64,
    pub adoption_checks: std::sync::atomic::AtomicU64,
    pub ibr_flushes: std::sync::atomic::AtomicU64,
}

#[cfg(test)]
impl ActorProbe {
    fn new() -> Self {
        Self {
            adoption_scans: std::sync::atomic::AtomicU64::new(0),
            heartbeats: std::sync::atomic::AtomicU64::new(0),
            adoption_checks: std::sync::atomic::AtomicU64::new(0),
            ibr_flushes: std::sync::atomic::AtomicU64::new(0),
        }
    }
}

/// How long heartbeat and metrics usage reports reuse the last dataset scan.
const DATASET_REPORT_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(30);

/// One dataset scan. The byte count, write counter, and start time always
/// travel together.
#[derive(Clone, Copy, Debug)]
struct DatasetSnapshot {
    at: std::time::Instant,
    dfs: crate::disk_space::DfsSnapshot,
    blocks: u64,
}

/// Values for one periodic usage report.
#[derive(Clone, Copy, Debug)]
pub(crate) struct DatasetReport {
    pub(crate) dfs: crate::disk_space::DfsSnapshot,
    pub(crate) blocks: u64,
}

fn dataset_scan_error(err: &io::Error, complete: &mut bool) {
    if err.kind() != io::ErrorKind::NotFound {
        *complete = false;
    }
}

struct Queues {
    by_actor: BTreeMap<String, Vec<BlockEvent>>,
    published_seq: u64,
    wake: Vec<Sender<()>>,
    /// Checksum scan plus the storage epoch it was built from.
    native_cache: Option<(u64, Vec<StoredReplica>)>,
    /// Dataset snapshot and the epoch it was built from.
    dataset_cache: Option<(u64, DatasetSnapshot)>,
    /// Last complete dataset scan. Kept when the exact cache is dropped so
    /// usage reports can reuse a recent scan.
    dataset_last: Option<DatasetSnapshot>,
    /// Serializes dataset scans so concurrent reporters share one scan.
    dataset_scan: Arc<Mutex<()>>,
    dataset_scan_sequence: u64,
    dataset_published_sequence: u64,
    /// Startup-existing pairs that still need native-to-Java adoption.
    /// Fresh writes that already carry a pool id are not added here.
    adoption_pending: BTreeSet<u64>,
    /// Block ids adopted into the latest block report, and the report count
    /// after which a NameNode invalidate may delete them.
    fresh_adopted: BTreeMap<u64, u32>,
    reports_sent: u32,
    /// Invalidates deferred while the replica was still in the fresh window.
    /// Block id to the generation stamp of the invalidate that deferred it
    /// (`None` when the caller gave no stamp).
    deferred_invalidates: BTreeMap<u64, Option<u64>>,
    /// One adoption worker for this volume, shared across actor reconnects.
    adopting: bool,
    /// RBW replicas that were already on disk when this process started. Hadoop
    /// loads those as RWR (BlockPoolSlice restart path), not RBW.
    restart_rbw: BTreeSet<u64>,
    /// Replicas currently in `ReplicaState.RUR` (`ReplicaUnderRecovery`).
    rur: BTreeMap<u64, RurEntry>,
    /// In-flight native RBW replicas whose checksums are still staged in memory.
    /// Each block has its own lock so a packet update does not take the map mutex.
    live_rbw: BTreeMap<u64, Arc<RwLock<LiveRbw>>>,
    /// Corrupt blocks queued per NameNode actor for `DatanodeProtocol.reportBadBlocks`.
    bad_blocks_by_actor: BTreeMap<String, Vec<BadBlockReport>>,
    /// Error reports queued per NameNode actor for `DatanodeProtocol.errorReport`.
    error_reports_by_actor: BTreeMap<String, Vec<(u32, String)>>,
    /// Pending `triggerBlockReport` requests per NameNode actor: `Some(incremental)`.
    triggered_reports: BTreeMap<String, Option<bool>>,
    /// Block pools deleted via `deleteBlockPool`.
    deleted_pools: BTreeSet<String>,
    /// DataNode dynamic reconfiguration status.
    reconfig: DnReconfigStatus,
    /// Shutdown requested via `shutdownDatanode`.
    shutdown: Option<bool>,
    /// Monotonic counter incremented by `evictWriters`.
    evict_writers_count: u64,
    /// Monotonic counter incremented by `refreshNamenodes`.
    refresh_namenodes_count: u64,
    /// Process start time for `getDatanodeInfo` uptime.
    started_at: std::time::Instant,
}

/// One property change recorded by `startReconfiguration`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DnReconfigChange {
    pub name: String,
    pub old_value: String,
    pub new_value: Option<String>,
    pub error_message: Option<String>,
}

/// Reconfiguration status returned by `getReconfigurationStatus`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DnReconfigStatus {
    pub start_time_ms: i64,
    pub end_time_ms: Option<i64>,
    pub changes: Vec<DnReconfigChange>,
}

/// Hadoop 3.5.0 DataNode reconfigurable properties supported by hdfs-rs.
pub const DN_RECONFIGURABLE_PROPERTIES: &[&str] = &[
    "dfs.datanode.balance.bandwidthPerSec",
    "dfs.datanode.balance.max.concurrent.moves",
    "dfs.datanode.directoryscan.interval",
];

/// One corrupt block queued by the block scanner or read path for `reportBadBlocks`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BadBlockReport {
    pub pool_id: String,
    pub block_id: u64,
    pub generation_stamp: u64,
    pub num_bytes: u64,
}

/// In-memory `ReplicaUnderRecovery` state matching Hadoop's `ReplicaUnderRecovery.java`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct RurEntry {
    recovery_id: u64,
    original_state: i32,
}

/// Result of `FsDatasetImpl.initReplicaRecovery`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InitRecoveryInfo {
    pub state: i32,
    pub generation: u64,
    pub length: u64,
}

/// Error from `ReplicaSet::init_replica_recovery` / `update_replica_under_recovery`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecoveryError {
    NotFound,
    RecoveryInProgress(String),
    Io(String),
}

/// Native RBW replica published while packets are still arriving.
#[derive(Clone, Debug)]
pub struct LiveRbw {
    pub replica: StoredReplica,
    pub sidecar: Sidecar,
    reset_epoch: u64,
    synced_completed_len: usize,
    pipeline: Option<Arc<crate::data_xceiver::PipelineView>>,
    /// Checksums were streamed to disk; readers load them from the sidecar.
    streamed: bool,
    streamed_base: usize,
}

impl ReplicaSet {
    #[must_use]
    pub fn new(storage: BlockStorage) -> Self {
        if !storage.is_java() {
            let root = storage.root();
            // A symlink is left in place and is not followed.
            let _ = ensure_real_directory(&root.join("blocks"));
            let _ = ensure_real_directory(&root.join("rbw"));
        }
        let pending = scan_adoption_ids(&storage.root());
        let restart_rbw = startup_rbw_ids(&storage);
        Self {
            storage,
            short_circuit: crate::short_circuit::ShortCircuitRegistry::disabled(),
            inner: Arc::new(Mutex::new(Queues {
                by_actor: BTreeMap::new(),
                published_seq: 0,
                wake: Vec::new(),
                native_cache: None,
                dataset_cache: None,
                dataset_last: None,
                dataset_scan_sequence: 0,
                dataset_published_sequence: 0,
                dataset_scan: Arc::new(Mutex::new(())),
                adoption_pending: pending,
                fresh_adopted: BTreeMap::new(),
                reports_sent: 0,
                deferred_invalidates: BTreeMap::new(),
                adopting: false,
                live_rbw: BTreeMap::new(),
                restart_rbw,
                rur: BTreeMap::new(),
                bad_blocks_by_actor: BTreeMap::new(),
                error_reports_by_actor: BTreeMap::new(),
                triggered_reports: BTreeMap::new(),
                deleted_pools: BTreeSet::new(),
                reconfig: DnReconfigStatus::default(),
                shutdown: None,
                evict_writers_count: 0,
                refresh_namenodes_count: 0,
                started_at: std::time::Instant::now(),
            })),
            ibr_wait: Arc::new((Mutex::new(IbrSync::default()), Condvar::new())),
            #[cfg(test)]
            invalidate_gate: Arc::new((Mutex::new(false), Condvar::new())),
            bandwidth: BalancerBandwidth::default(),
            security: Arc::new(RwLock::new(crate::block_tokens::DataSecurity::default())),
            #[cfg(test)]
            probe: {
                let probe = Arc::new(ActorProbe::new());
                probe
                    .adoption_scans
                    .store(1, std::sync::atomic::Ordering::Relaxed);
                probe
            },
        }
    }

    #[cfg(test)]
    pub(crate) fn adoption_scans(&self) -> u64 {
        self.probe
            .adoption_scans
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn note_heartbeat(&self) {
        self.probe
            .heartbeats
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn heartbeats(&self) -> u64 {
        self.probe
            .heartbeats
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn note_adoption_check(&self) {
        self.probe
            .adoption_checks
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn adoption_checks(&self) -> u64 {
        self.probe
            .adoption_checks
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(crate) fn note_ibr_flush(&self) {
        self.probe
            .ibr_flushes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn ibr_flushes(&self) -> u64 {
        self.probe
            .ibr_flushes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    #[must_use]
    pub fn storage(&self) -> &BlockStorage {
        &self.storage
    }

    /// Shared-memory registry used by short-circuit reads.
    #[must_use]
    pub fn short_circuit(&self) -> &crate::short_circuit::ShortCircuitRegistry {
        &self.short_circuit
    }

    /// Enable or replace the short-circuit registry for this volume.
    pub fn set_short_circuit(&mut self, registry: crate::short_circuit::ShortCircuitRegistry) {
        self.short_circuit = registry;
    }

    /// DataTransfer encryption and token policy for this DataNode.
    #[must_use]
    pub fn transfer_security(&self) -> hdfs_pqe::TransferSecurity {
        self.security
            .read()
            .unwrap_or_else(|err| err.into_inner())
            .transfer
            .clone()
    }

    pub fn set_transfer_security(&self, security: hdfs_pqe::TransferSecurity) {
        let mut guard = self.security.write().unwrap_or_else(|err| err.into_inner());
        guard.tokens_enabled = guard.tokens_enabled || security.tokens_enabled;
        guard.transfer = security;
    }

    pub fn install_block_keys(
        &self,
        keys: &hdfs_proto::vendor::hadoop::hdfs::ExportedBlockKeysProto,
    ) {
        self.security
            .write()
            .unwrap_or_else(|err| err.into_inner())
            .install_keys(keys);
    }

    #[must_use]
    pub fn issue_block_token(
        &self,
        pool_id: &str,
        block_id: u64,
        mode: hdfs_pqe::AccessMode,
    ) -> Option<hdfs_proto::vendor::hadoop::common::TokenProto> {
        self.security
            .read()
            .unwrap_or_else(|err| err.into_inner())
            .issue_token(pool_id, block_id, mode)
    }

    /// True when this DataNode must verify block access tokens.
    #[must_use]
    pub fn tokens_enabled(&self) -> bool {
        let guard = self.security.read().unwrap_or_else(|err| err.into_inner());
        guard.tokens_enabled || guard.transfer.tokens_enabled
    }

    pub fn check_block_token(
        &self,
        token: Option<&hdfs_proto::vendor::hadoop::common::TokenProto>,
        pool_id: &str,
        block_id: u64,
        mode: hdfs_pqe::AccessMode,
    ) -> Result<(), String> {
        self.security
            .read()
            .unwrap_or_else(|err| err.into_inner())
            .check_token(token, pool_id, block_id, mode)
    }

    /// Active `dfs.datanode.balance.bandwidthPerSec` for this DataNode.
    #[must_use]
    pub fn balancer_bandwidth(&self) -> u64 {
        self.bandwidth.get()
    }

    /// Apply a NameNode `BalancerBandwidthCommand` or the startup config.
    pub fn set_balancer_bandwidth(&self, bytes_per_sec: u64) {
        self.bandwidth.set(bytes_per_sec);
    }

    /// Load the configured balancer bandwidth at process start.
    pub fn configure_balancer_bandwidth(&self, extra: &std::collections::BTreeMap<String, String>) {
        let configured = BalancerBandwidth::from_extra(extra);
        self.bandwidth.set(configured.get());
    }

    /// Token-bucket delay for one balancer transfer chunk.
    pub fn throttle_balance(&self, bytes: u64) {
        self.bandwidth.throttle(bytes);
    }

    /// Locate a replica, preferring an in-flight native RBW overlay.
    #[must_use]
    pub fn locate(&self, block_id: u64) -> Option<StoredReplica> {
        if let Some(live) = self.live_handle(block_id) {
            let (mut replica, pipeline) = {
                let guard = read_live(&live);
                (guard.replica.clone(), guard.pipeline.clone())
            };
            if let Some(pipeline) = pipeline {
                match pipeline.prepare_read() {
                    Ok(len) => replica.length = len,
                    Err(err) => {
                        tracing::warn!("failed to flush live replica {block_id}: {err}");
                        return None;
                    }
                }
            }
            return Some(replica);
        }
        self.storage.locate(block_id)
    }

    /// Original replica state for initReplicaRecovery, as Hadoop reports it:
    /// FINALIZED (0), RBW (1), or RWR (2) for an RBW replica left by a restart.
    #[must_use]
    pub fn recovery_original_state(&self, replica: &StoredReplica) -> i32 {
        if replica.state == ReplicaState::Finalized {
            return 0;
        }
        if self.live_handle(replica.block_id).is_none()
            && self.lock().restart_rbw.contains(&replica.block_id)
        {
            2
        } else {
            1
        }
    }

    /// `FsDatasetImpl.initReplicaRecoveryImpl` (`FsDatasetImpl.java:3066`).
    /// Transitions the replica into `RUR` with `recovery_id`, rejecting stale
    /// generation stamps and lower/equal concurrent recovery ids.
    pub fn init_replica_recovery(
        &self,
        block_id: u64,
        pool_id: &str,
        block_generation: u64,
        recovery_id: u64,
    ) -> Result<InitRecoveryInfo, RecoveryError> {
        let Some(replica) = self.locate_for_recovery(block_id) else {
            return Err(RecoveryError::NotFound);
        };
        if replica.block_pool_id.is_empty()
            || (!pool_id.is_empty() && replica.block_pool_id != pool_id)
        {
            return Err(RecoveryError::NotFound);
        }
        if replica.generation < block_generation {
            return Err(RecoveryError::Io(format!(
                "replica.getGenerationStamp() < block.getGenerationStamp(), block={block_id}@{block_generation}, replica={}@{}",
                replica.block_id, replica.generation
            )));
        }
        if replica.generation >= recovery_id {
            return Err(RecoveryError::Io(format!(
                "replica {} generation {} is not older than recovery id {}",
                replica.block_id, replica.generation, recovery_id
            )));
        }
        let is_live = self.live_handle(block_id).is_some();
        let mut queues = self.lock();
        if let Some(entry) = queues.rur.get_mut(&block_id) {
            if entry.recovery_id >= recovery_id {
                return Err(RecoveryError::RecoveryInProgress(format!(
                    "rur.getRecoveryID() >= recoveryId = {recovery_id}, block={block_id}, current={}",
                    entry.recovery_id
                )));
            }
            entry.recovery_id = recovery_id;
            return Ok(InitRecoveryInfo {
                state: entry.original_state,
                generation: replica.generation,
                length: replica.length,
            });
        }
        let original_state = if replica.state == ReplicaState::Finalized {
            0
        } else if !is_live && queues.restart_rbw.contains(&block_id) {
            2
        } else {
            1
        };
        queues.rur.insert(
            block_id,
            RurEntry {
                recovery_id,
                original_state,
            },
        );
        Ok(InitRecoveryInfo {
            state: original_state,
            generation: replica.generation,
            length: replica.length,
        })
    }

    /// `FsDatasetImpl.updateReplicaUnderRecovery` (`FsDatasetImpl.java:3142`).
    /// Verifies the replica is in `RUR` with matching `recovery_id` and on-disk
    /// length, applies recovery or truncate, and clears `RUR` on success.
    #[allow(clippy::too_many_arguments)]
    pub fn update_replica_under_recovery(
        &self,
        block_id: u64,
        pool_id: &str,
        old_length: Option<u64>,
        recovery_id: u64,
        new_block_id: Option<u64>,
        new_length: u64,
        allow_truncate_finalized: bool,
    ) -> Result<StoredReplica, RecoveryError> {
        let Some(replica) = self.locate_for_recovery(block_id) else {
            return Err(RecoveryError::NotFound);
        };
        if replica.block_pool_id.is_empty()
            || (!pool_id.is_empty() && replica.block_pool_id != pool_id)
        {
            return Err(RecoveryError::NotFound);
        }
        {
            let queues = self.lock();
            let Some(entry) = queues.rur.get(&block_id) else {
                return Err(RecoveryError::Io(format!(
                    "replica {block_id} is not in RUR state"
                )));
            };
            if entry.recovery_id != recovery_id {
                return Err(RecoveryError::Io(format!(
                    "rur.getRecoveryID() ({}) != recoveryId ({recovery_id}) for block {block_id}",
                    entry.recovery_id
                )));
            }
        }
        if let Some(expected_len) = old_length {
            if replica.length != expected_len {
                return Err(RecoveryError::Io(format!(
                    "replica.getBytesOnDisk() ({}) != block.getNumBytes() ({expected_len}) for block {block_id}",
                    replica.length
                )));
            }
        }
        let pipeline = self
            .live_handle(block_id)
            .and_then(|live| read_live(&live).pipeline.clone());
        let was_active = pipeline.as_ref().is_some_and(|view| view.disable());
        let recovered = self.storage.recover_or_truncate(
            block_id,
            recovery_id,
            new_length,
            new_block_id,
            allow_truncate_finalized,
        );
        if recovered.is_err() {
            if let Some(view) = pipeline.as_ref() {
                view.restore(was_active);
            }
        }
        let updated = recovered.map_err(|err| RecoveryError::Io(err.to_string()))?;
        {
            let mut queues = self.lock();
            queues.rur.remove(&block_id);
            queues.live_rbw.remove(&block_id);
            queues.restart_rbw.remove(&block_id);
        }
        Ok(updated)
    }

    /// Locate a replica for recovery, preferring RBW over a stale finalized
    /// copy on Java layouts after a COW append crash.
    #[must_use]
    pub fn locate_for_recovery(&self, block_id: u64) -> Option<StoredReplica> {
        if let Some(live) = self.live_handle(block_id) {
            let (mut replica, pipeline) = {
                let guard = read_live(&live);
                (guard.replica.clone(), guard.pipeline.clone())
            };
            if let Some(pipeline) = pipeline {
                match pipeline.prepare_read() {
                    Ok(len) => replica.length = len,
                    Err(err) => {
                        tracing::warn!("failed to flush live replica {block_id}: {err}");
                        return None;
                    }
                }
            }
            return Some(replica);
        }
        self.storage.locate_for_recovery(block_id)
    }

    /// Sidecar for a live native RBW replica, if this process is receiving it.
    #[must_use]
    pub fn live_sidecar(&self, block_id: u64) -> Option<(StoredReplica, Sidecar)> {
        self.live_sidecar_inner(block_id, None)
    }

    #[cfg(test)]
    pub(crate) fn live_checksums_streamed(&self, block_id: u64) -> bool {
        self.live_handle(block_id).is_some_and(|live| {
            let guard = read_live(&live);
            guard.streamed
        })
    }

    /// Live sidecar for a ranged read. Streamed Java checksums are read only
    /// for the requested range.
    pub(crate) fn live_sidecar_for_read(
        &self,
        block_id: u64,
        offset: u64,
        len: u64,
    ) -> Option<(StoredReplica, Sidecar)> {
        self.live_sidecar_inner(block_id, Some((offset, len)))
    }

    fn live_sidecar_inner(
        &self,
        block_id: u64,
        range: Option<(u64, u64)>,
    ) -> Option<(StoredReplica, Sidecar)> {
        let live = self.live_handle(block_id)?;
        let (mut replica, mut sidecar, pipeline) = {
            let guard = read_live(&live);
            if guard.streamed && guard.pipeline.is_none() {
                return streamed_live_sidecar(&guard, range);
            }
            let mut sidecar = guard.sidecar.clone();
            if guard.streamed {
                sidecar.crcs.clear();
            }
            (guard.replica.clone(), sidecar, guard.pipeline.clone())
        };
        if let Some(pipeline) = pipeline {
            match pipeline.read_snapshot(&replica.meta, &mut sidecar, range) {
                Ok(len) => replica.length = len,
                Err(err) => {
                    tracing::warn!("failed to read live replica {block_id}: {err}");
                    return None;
                }
            }
        }
        Some((replica, sidecar))
    }

    fn live_handle(&self, block_id: u64) -> Option<Arc<RwLock<LiveRbw>>> {
        self.lock().live_rbw.get(&block_id).cloned()
    }

    /// Register an in-flight native RBW replica. Paths are stored once here
    /// so per-packet updates do not allocate them again.
    pub fn register_live_rbw(&self, update: LiveRbwUpdate<'_>) -> Arc<RwLock<LiveRbw>> {
        let LiveRbwUpdate {
            block_id,
            generation,
            len,
            pool,
            data,
            meta,
            kind,
            bpc,
            sums,
        } = update;
        let live = Arc::new(RwLock::new(LiveRbw {
            replica: StoredReplica {
                block_id,
                generation,
                length: len,
                state: ReplicaState::Rbw,
                block_pool_id: pool.to_string(),
                data,
                meta,
            },
            sidecar: Sidecar {
                generation,
                kind,
                bpc,
                len,
                crcs: Vec::new(),
                crc_base: 0,
                block_pool_id: pool.to_string(),
            },
            reset_epoch: u64::MAX,
            synced_completed_len: 0,
            pipeline: None,
            streamed: false,
            streamed_base: 0,
        }));
        publish_live_rbw(&live, generation, len, sums);
        let mut queues = self.lock();
        queues.restart_rbw.remove(&block_id);
        queues.live_rbw.insert(block_id, Arc::clone(&live));
        live
    }

    /// Publish staged native RBW checksums so readers and transfers can see
    /// acked bytes before the `.chk` file is flushed.
    pub fn note_live_rbw(&self, update: LiveRbwUpdate<'_>) {
        if let Some(live) = self.live_handle(update.block_id) {
            publish_live_rbw(&live, update.generation, update.len, update.sums);
            return;
        }
        let _ = self.register_live_rbw(update);
    }

    pub fn clear_live_rbw(&self, block_id: u64) {
        self.lock().live_rbw.remove(&block_id);
    }

    pub fn register_actor(&self, actor: &str) -> Receiver<()> {
        let (tx, rx) = mpsc::channel();
        let mut queues = self.lock();
        queues.by_actor.entry(actor.to_string()).or_default();
        queues
            .bad_blocks_by_actor
            .entry(actor.to_string())
            .or_default();
        queues
            .error_reports_by_actor
            .entry(actor.to_string())
            .or_default();
        queues.wake.push(tx);
        rx
    }

    /// Queue a corrupt block for every registered NameNode actor to send via `reportBadBlocks`.
    pub fn note_bad_block(
        &self,
        pool_id: &str,
        block_id: u64,
        generation_stamp: u64,
        num_bytes: u64,
    ) {
        let report = BadBlockReport {
            pool_id: pool_id.to_string(),
            block_id,
            generation_stamp,
            num_bytes,
        };
        let mut queues = self.lock();
        for list in queues.bad_blocks_by_actor.values_mut() {
            if !list.iter().any(|item| item.block_id == block_id) {
                list.push(report.clone());
            }
        }
        for tx in &queues.wake {
            let _ = tx.send(());
        }
    }

    /// Drain queued bad-block reports for one NameNode actor.
    #[must_use]
    pub fn take_bad_blocks(&self, actor: &str) -> Vec<BadBlockReport> {
        let mut queues = self.lock();
        queues
            .bad_blocks_by_actor
            .get_mut(actor)
            .map(std::mem::take)
            .unwrap_or_default()
    }

    /// Queue a DataNode `errorReport` for every registered NameNode actor.
    pub fn note_error_report(&self, error_code: u32, message: impl Into<String>) {
        let msg = message.into();
        let mut queues = self.lock();
        for list in queues.error_reports_by_actor.values_mut() {
            list.push((error_code, msg.clone()));
        }
        for tx in &queues.wake {
            let _ = tx.send(());
        }
    }

    /// Drain queued `errorReport` items for one NameNode actor.
    #[must_use]
    pub fn take_error_reports(&self, actor: &str) -> Vec<(u32, String)> {
        let mut queues = self.lock();
        queues
            .error_reports_by_actor
            .get_mut(actor)
            .map(std::mem::take)
            .unwrap_or_default()
    }

    /// Uptime in seconds since this `ReplicaSet` started, for `getDatanodeInfo`.
    #[must_use]
    pub fn uptime_secs(&self) -> u64 {
        self.lock().started_at.elapsed().as_secs()
    }

    /// `ClientDatanodeProtocol.triggerBlockReport`.
    pub fn trigger_block_report(&self, incremental: bool, nn_address: Option<&str>) {
        let mut queues = self.lock();
        let targets: Vec<String> = queues
            .by_actor
            .keys()
            .filter(|addr| nn_address.is_none_or(|want| want.is_empty() || addr.as_str() == want))
            .cloned()
            .collect();
        for addr in targets {
            queues.triggered_reports.insert(addr, Some(incremental));
        }
        for tx in &queues.wake {
            let _ = tx.send(());
        }
    }

    /// Consume a pending `triggerBlockReport` for one actor (`Some(incremental)`).
    #[must_use]
    pub fn take_triggered_report(&self, actor: &str) -> Option<bool> {
        let mut queues = self.lock();
        queues
            .triggered_reports
            .get_mut(actor)
            .and_then(Option::take)
    }

    /// `ClientDatanodeProtocol.shutdownDatanode`.
    pub fn request_shutdown(&self, for_upgrade: bool) {
        let mut queues = self.lock();
        queues.shutdown = Some(for_upgrade);
        for tx in &queues.wake {
            let _ = tx.send(());
        }
    }

    /// `Some(for_upgrade)` once `shutdownDatanode` has been called.
    #[must_use]
    pub fn shutdown_requested(&self) -> Option<bool> {
        self.lock().shutdown
    }

    /// `ClientDatanodeProtocol.evictWriters`: drop in-flight live RBW writer state.
    pub fn evict_writers(&self) -> u64 {
        let mut queues = self.lock();
        queues.live_rbw.clear();
        queues.evict_writers_count += 1;
        queues.evict_writers_count
    }

    /// `ClientDatanodeProtocol.refreshNamenodes`: wake all NameNode actors to refresh.
    pub fn refresh_namenodes(&self) -> u64 {
        let mut queues = self.lock();
        queues.refresh_namenodes_count += 1;
        for tx in &queues.wake {
            let _ = tx.send(());
        }
        queues.refresh_namenodes_count
    }

    /// `ClientDatanodeProtocol.deleteBlockPool`. Refuses non-empty pools when `force` is false.
    pub fn delete_block_pool(&self, pool_id: &str, force: bool) -> Result<(), String> {
        if pool_id.is_empty() {
            return Err("block pool id must not be empty".into());
        }
        if !force {
            let has_blocks = self.finalized().iter().any(|b| {
                self.locate(b.block_id)
                    .is_some_and(|loc| loc.block_pool_id == pool_id)
            });
            if has_blocks {
                return Err(format!(
                    "Block pool {pool_id} is not empty; pass force=true to delete"
                ));
            }
        }
        let mut queues = self.lock();
        queues.deleted_pools.insert(pool_id.to_string());
        queues.native_cache = None;
        queues.dataset_cache = None;
        Ok(())
    }

    /// `ClientDatanodeProtocol.startReconfiguration`.
    pub fn start_reconfiguration(&self) {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let mut queues = self.lock();
        queues.reconfig = DnReconfigStatus {
            start_time_ms: now_ms,
            end_time_ms: Some(now_ms),
            changes: Vec::new(),
        };
    }

    /// `ClientDatanodeProtocol.getReconfigurationStatus`.
    #[must_use]
    pub fn reconfiguration_status(&self) -> DnReconfigStatus {
        self.lock().reconfig.clone()
    }

    pub fn finalized(&self) -> Vec<ReportedBlock> {
        self.report(false)
    }

    /// Finalized replicas plus `rbw` replicas still on disk. Startup loads
    /// both and does not delete `rbw`.
    pub fn block_report(&self) -> Vec<ReportedBlock> {
        // A report has to see replicas written since the last scan.
        self.clear_native_cache();
        self.report(true)
    }

    /// Block report sent to a NameNode. A native replica is included only
    /// when Java can open the same bytes through a `blk_` hard link.
    pub fn namenode_block_report(&self) -> Vec<ReportedBlock> {
        let root = self.storage.root();
        self.block_report()
            .into_iter()
            .filter(|block| self.storage.is_java() || java_replica_visible(&root, block))
            .collect()
    }

    /// Block count for a heartbeat. Does not read block bytes, even when the
    /// checksum cache is stale. Cached until `storage.epoch()` changes.
    pub fn heartbeat_block_count(&self) -> u64 {
        self.dataset_stats().blocks
    }

    fn report(&self, include_rbw: bool) -> Vec<ReportedBlock> {
        if let Some(replicas) = self.storage.java_replicas() {
            let finalized_ids: BTreeSet<u64> = replicas
                .iter()
                .filter(|replica| replica.state == ReplicaState::Finalized)
                .map(|replica| replica.block_id)
                .collect();
            return replicas
                .into_iter()
                .filter(|replica| match replica.state {
                    ReplicaState::Finalized => true,
                    ReplicaState::Rbw => include_rbw && !finalized_ids.contains(&replica.block_id),
                })
                .map(|replica| ReportedBlock {
                    block_id: replica.block_id,
                    len: replica.length,
                    generation: replica.generation,
                    state: replica.state as u64,
                    block_pool_id: replica.block_pool_id,
                })
                .collect();
        }
        self.native_records()
            .into_iter()
            .filter(|replica| include_rbw || replica.state == ReplicaState::Finalized)
            // A sidecar with no pool is not advertised until `adopt_native_pool`
            // records the NameNode or VERSION pool. The check stays.
            .filter(|replica| !replica.block_pool_id.is_empty())
            .map(|replica| ReportedBlock {
                block_id: replica.block_id,
                len: replica.length,
                generation: replica.generation,
                state: replica.state as u64,
                block_pool_id: replica.block_pool_id,
            })
            .collect()
    }

    /// Bytes actually allocated, not the sparse logical size.
    /// Cached until `storage.epoch()` changes.
    #[must_use]
    pub fn allocated_bytes(&self) -> u64 {
        self.dataset_stats().dfs.bytes()
    }

    /// Exact allocated bytes and the write counter belonging to that scan.
    pub(crate) fn exact_dfs_snapshot(&self) -> crate::disk_space::DfsSnapshot {
        self.dataset_stats().dfs
    }

    fn dataset_stats(&self) -> DatasetSnapshot {
        let epoch = self.storage.epoch();
        {
            let queues = self.lock();
            if let Some((cached_epoch, snapshot)) = queues.dataset_cache {
                if cached_epoch == epoch {
                    return snapshot;
                }
            }
        }
        self.scan_dataset()
    }

    fn scan_dataset(&self) -> DatasetSnapshot {
        let space = self.storage.disk_space();
        let at = std::time::Instant::now();
        let deletions_before = space.deletion_state();
        let (epoch, sequence, mark) = {
            let mut queues = self.lock();
            queues.dataset_scan_sequence += 1;
            (
                self.storage.epoch(),
                queues.dataset_scan_sequence,
                space.progress_mark(),
            )
        };
        let mut complete = fs::read_dir(self.storage.root_path()).is_ok();
        let bytes = self.scan_allocated_bytes(&mut complete);
        let blocks = self.scan_block_count();
        complete &= fs::read_dir(self.storage.root_path()).is_ok();
        let snapshot = DatasetSnapshot {
            at,
            dfs: crate::disk_space::DfsSnapshot::new(bytes, mark)
                .with_deletions(deletions_before, space.deletion_state()),
            blocks,
        };
        self.publish_dataset_scan(epoch, sequence, snapshot, complete);
        snapshot
    }

    fn publish_dataset_scan(
        &self,
        epoch: u64,
        sequence: u64,
        snapshot: DatasetSnapshot,
        complete: bool,
    ) {
        let mut queues = self.lock();
        // An older scan finishing late must not replace a newer scan.
        if sequence <= queues.dataset_published_sequence {
            return;
        }
        queues.dataset_published_sequence = sequence;
        if !complete {
            queues.dataset_last = None;
            queues.dataset_cache = None;
            return;
        }
        queues.dataset_last = Some(snapshot);
        if self.storage.epoch() == epoch {
            queues.dataset_cache = Some((epoch, snapshot));
        }
    }

    /// Allocated bytes and block count for periodic usage reports (heartbeats,
    /// metrics, the info page).
    ///
    /// Scanning the volume stats every block file, which costs about a second
    /// with a few hundred thousand blocks. While blocks are written and deleted
    /// the storage epoch changes constantly and invalidations drop the cache, so
    /// an exact answer rescanned the whole volume on every heartbeat of every
    /// NameNode actor. These reports reuse the last scan for up to
    /// [`DATASET_REPORT_MAX_AGE`], as Hadoop reports cached volume usage.
    #[must_use]
    pub fn dataset_stats_for_report(&self) -> (u64, u64) {
        let report = self.report_dfs_snapshot();
        let bytes = self.storage.disk_space().dfs_bytes_for_report(report.dfs);
        (bytes, report.blocks)
    }

    pub(crate) fn report_dfs_snapshot(&self) -> DatasetReport {
        // A missing volume must not keep reporting the previous scan.
        let root_present = self.storage.root_path().is_dir();
        let recent = |queues: &Queues| {
            queues
                .dataset_last
                .filter(|snapshot| root_present && snapshot.at.elapsed() < DATASET_REPORT_MAX_AGE)
        };
        let found = recent(&self.lock());
        let snapshot = if let Some(snapshot) = found {
            snapshot
        } else {
            let scan_lock = self.lock().dataset_scan.clone();
            let _scanning = scan_lock.lock().unwrap_or_else(|err| err.into_inner());
            // Another reporter may have scanned while this one waited.
            let found = recent(&self.lock());
            if let Some(snapshot) = found {
                snapshot
            } else {
                let epoch = self.storage.epoch();
                let cached = {
                    let queues = self.lock();
                    queues
                        .dataset_cache
                        .filter(|(cached_epoch, _)| *cached_epoch == epoch)
                        .map(|(_, snapshot)| snapshot)
                };
                match cached {
                    Some(snapshot) if root_present => snapshot,
                    _ => self.scan_dataset(),
                }
            }
        };
        DatasetReport {
            dfs: snapshot.dfs.for_periodic_report(),
            blocks: snapshot.blocks,
        }
    }

    /// Refresh the cached periodic dataset snapshot in the background so
    /// heartbeat actors reuse a fresh scan without stalling IBR delivery.
    pub(crate) fn refresh_report_dfs_snapshot(&self) {
        if !self.storage.root_path().is_dir() {
            return;
        }
        let scan_lock = self.lock().dataset_scan.clone();
        let _scanning = scan_lock.lock().unwrap_or_else(|err| err.into_inner());
        let _ = self.scan_dataset();
    }

    fn scan_allocated_bytes(&self, complete: &mut bool) -> u64 {
        if let Some(files) = self.storage.java_data_files() {
            let mut total = 0u64;
            for path in files {
                match fs::metadata(path) {
                    Ok(meta) => {
                        total = total.saturating_add(meta.blocks().saturating_mul(512));
                    }
                    Err(err) => dataset_scan_error(&err, complete),
                }
            }
            return total;
        }
        let mut total = 0u64;
        for sub in ["blocks", "rbw"] {
            let dir = self.storage.root().join(sub);
            let entries = match fs::read_dir(dir) {
                Ok(entries) => entries,
                Err(err) => {
                    dataset_scan_error(&err, complete);
                    continue;
                }
            };
            for entry in entries {
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(err) => {
                        dataset_scan_error(&err, complete);
                        continue;
                    }
                };
                if entry.path().extension().and_then(|ext| ext.to_str()) == Some("chk") {
                    continue;
                }
                match entry.metadata() {
                    Ok(meta) => {
                        total = total.saturating_add(meta.blocks().saturating_mul(512));
                    }
                    Err(err) => dataset_scan_error(&err, complete),
                }
            }
        }
        total
    }

    fn scan_block_count(&self) -> u64 {
        if self.storage.is_java() {
            return u64::try_from(self.finalized().len()).unwrap_or(u64::MAX);
        }
        let mut count = 0u64;
        let blocks = self.storage.root().join("blocks");
        if let Ok(entries) = fs::read_dir(blocks) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let Some(name) = name.to_str() else {
                    continue;
                };
                if name.ends_with(".chk") {
                    continue;
                }
                if name.parse::<u64>().ok().filter(|id| *id != 0).is_some()
                    && is_regular(&entry.path())
                {
                    count = count.saturating_add(1);
                }
            }
        }
        count
    }

    /// Record the volume's own block pool on native sidecars that have none.
    ///
    /// The handshake has to equal the single pool id already on the volume.
    /// A second pool id, or any mismatch, adopts nothing. Each untagged
    /// replica is stamped only when the NameNode lookup knows the block and
    /// its generation and length match the bytes on disk. The local sidecar
    /// CRC is not the NameNode's checksum. When another live replica exists,
    /// its bytes are read with the data-transfer client and must match. When
    /// none exists, the local checksum is used and that is logged. A failure
    /// stays hidden. A replica that passes is hard-linked into `blk_` and
    /// reported even when another replica failed. The numeric file is not
    /// deleted, moved, or rewritten.
    pub fn adopt_native_pool<L: NameNodeBlocks>(
        &self,
        adoption: &NativeAdoption,
        lookup: &mut L,
    ) -> usize {
        if self.storage.is_java() {
            return 0;
        }
        let root = self.storage.root();
        let Some(pool) = established_pool(&root, &adoption.handshake_pool) else {
            return 0;
        };
        let pairs = native_pairs(&root);
        if pairs.is_empty() {
            return 0;
        }
        let mut adopted = 0usize;
        let mut volume_ready = false;
        for pair in &pairs {
            if self.adopt_pair(&root, &pool, adoption, pair, lookup, &mut volume_ready) {
                adopted += 1;
            }
        }
        if adopted > 0 {
            self.storage.bump_epoch();
            self.clear_native_cache();
        }
        self.prune_adoption_pending();
        adopted
    }

    /// Block ids whose sidecars have no pool.
    pub fn untagged_ids(&self) -> BTreeSet<u64> {
        native_pairs(&self.storage.root())
            .into_iter()
            .filter(|pair| {
                read_sidecar(&pair.meta).is_some_and(|side| side.block_pool_id.is_empty())
            })
            .map(|pair| pair.block_id)
            .collect()
    }

    /// Startup-existing pairs that still need adoption.
    ///
    /// Freshly written native blocks that already carry a pool id are not
    /// included. The set is filled once at [`ReplicaSet::new`] and then
    /// updated as pairs are adopted or deleted, so a heartbeat does not
    /// open every `.chk` sidecar.
    pub fn adoption_ids(&self) -> BTreeSet<u64> {
        self.lock().adoption_pending.clone()
    }

    /// Start one adoption worker. A later heartbeat can start another after this ends.
    pub fn try_begin_adoption(&self) -> bool {
        let mut queues = self.lock();
        if queues.adopting {
            return false;
        }
        queues.adopting = true;
        true
    }

    pub fn end_adoption(&self) {
        self.lock().adopting = false;
    }

    pub fn needs_adoption(&self) -> bool {
        !self.lock().adoption_pending.is_empty()
    }

    fn prune_adoption_pending(&self) {
        let root = self.storage.root();
        let ids: Vec<u64> = self.lock().adoption_pending.iter().copied().collect();
        for id in ids {
            if !id_needs_adoption(&root, id) {
                self.forget_adoption(id);
            }
        }
    }

    fn forget_adoption(&self, block_id: u64) {
        self.lock().adoption_pending.remove(&block_id);
    }

    /// Adopt the native pair whose generation and length match the NameNode.
    /// A Java `VERSION` from a partial pass does not hide the remaining pairs.
    pub fn adopt_one<L: NameNodeBlocks>(
        &self,
        adoption: &NativeAdoption,
        block_id: u64,
        lookup: &mut L,
    ) -> bool {
        let root = self.storage.root();
        let Some(pool) = established_pool(&root, &adoption.handshake_pool) else {
            return false;
        };
        let Some(nn) = lookup.lookup_block(block_id) else {
            return false;
        };
        let Some(pair) = choose_pair(&root, block_id, nn.generation, nn.length) else {
            return false;
        };
        let mut volume_ready = false;
        let adopted = self.adopt_pair(&root, &pool, adoption, &pair, lookup, &mut volume_ready);
        if adopted {
            self.forget_adoption(block_id);
        }
        adopted
    }

    /// Data path of the pair that matches the NameNode generation and length.
    pub fn adoption_data(&self, block_id: u64, generation: u64, len: u64) -> Option<PathBuf> {
        choose_pair(&self.storage.root(), block_id, generation, len).map(|pair| pair.data)
    }

    /// Delete replicas whose deferred invalidate is no longer inside the
    /// fresh-adoption window.
    #[cfg(test)]
    pub(crate) fn set_invalidate_gate(&self, closed: bool) {
        let (lock, cvar) = &*self.invalidate_gate;
        *lock.lock().unwrap_or_else(|err| err.into_inner()) = closed;
        cvar.notify_all();
    }

    #[cfg(test)]
    pub(crate) fn wait_invalidate_gate(&self) {
        let (lock, cvar) = &*self.invalidate_gate;
        let mut closed = lock.lock().unwrap_or_else(|err| err.into_inner());
        while *closed {
            closed = cvar.wait(closed).unwrap_or_else(|err| err.into_inner());
        }
    }

    pub fn flush_deferred_invalidates(&self) {
        let ready: Vec<(u64, Option<u64>)> = {
            let queues = self.lock();
            queues
                .deferred_invalidates
                .iter()
                .map(|(id, generation)| (*id, *generation))
                .filter(|(id, _)| {
                    !queues
                        .fresh_adopted
                        .get(id)
                        .is_some_and(|until| queues.reports_sent < *until)
                })
                .collect()
        };
        for (id, generation) in ready {
            // Slot checks run again here, including the pool-free stamp check.
            // Each slot is compared on its own stamp there.
            self.invalidate_in_pool("", id, generation);
        }
    }

    /// A full block report has been sent. Invalidates of replicas adopted
    /// into the previous report stay deferred until this one.
    pub fn note_block_report_sent(&self) {
        let mut queues = self.lock();
        queues.reports_sent = queues.reports_sent.saturating_add(1);
        let sent = queues.reports_sent;
        queues.fresh_adopted.retain(|_, until| *until > sent);
    }

    /// Log, and do not delete, when the id was adopted into the block report
    /// that was just sent. Other ids are left for [`Self::invalidate`].
    pub fn log_fresh_invalidate(&self, block_id: u64) {
        let _ = self.fresh_invalidate(block_id);
    }

    pub fn publish(&self, event: BlockEvent) -> u64 {
        let mut queues = self.lock();
        queues.published_seq = queues.published_seq.wrapping_add(1);
        let seq = queues.published_seq;
        for pending in queues.by_actor.values_mut() {
            pending.push(event.clone());
        }
        queues.wake.retain(|tx| tx.send(()).is_ok());
        seq
    }

    pub fn take(&self, actor: &str) -> Vec<BlockEvent> {
        self.take_with_seq(actor).0
    }

    pub fn take_with_seq(&self, actor: &str) -> (Vec<BlockEvent>, u64) {
        let mut queues = self.lock();
        let seq = queues.published_seq;
        let events = queues
            .by_actor
            .get_mut(actor)
            .map(std::mem::take)
            .unwrap_or_default();
        (events, seq)
    }

    pub fn note_actor_role(&self, actor: &str, active: bool) {
        let (lock, cvar) = &*self.ibr_wait;
        let mut state = lock.lock().unwrap_or_else(|err| err.into_inner());
        let entry = state.actors.entry(actor.to_string()).or_insert((false, 0));
        entry.0 = active;
        cvar.notify_all();
    }

    pub fn note_ibr_flushed(&self, actor: &str, seq: u64) {
        let (lock, cvar) = &*self.ibr_wait;
        let mut state = lock.lock().unwrap_or_else(|err| err.into_inner());
        let entry = state.actors.entry(actor.to_string()).or_insert((false, 0));
        if seq > entry.1 {
            entry.1 = seq;
        }
        cvar.notify_all();
    }

    /// Wait up to timeout for an active NameNode actor to flush IBRs through seq.
    /// Returns immediately when no actor is currently known to be active.
    pub fn wait_active_ibr_flushed(&self, seq: u64, timeout: std::time::Duration) -> bool {
        let (lock, cvar) = &*self.ibr_wait;
        let deadline = std::time::Instant::now() + timeout;
        let mut state = lock.lock().unwrap_or_else(|err| err.into_inner());
        loop {
            let mut any_active = false;
            for &(active, flushed) in state.actors.values() {
                if active {
                    any_active = true;
                    if flushed >= seq {
                        return true;
                    }
                }
            }
            if !any_active {
                return true;
            }
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let (next, result) = cvar
                .wait_timeout(state, remaining)
                .unwrap_or_else(|err| err.into_inner());
            state = next;
            if result.timed_out() {
                let any_active = state.actors.values().any(|&(active, _)| active);
                let flushed = state
                    .actors
                    .values()
                    .any(|&(active, flushed)| active && flushed >= seq);
                return !any_active || flushed;
            }
        }
    }

    pub fn requeue(&self, actor: &str, events: Vec<BlockEvent>) {
        if events.is_empty() {
            return;
        }
        let mut queues = self.lock();
        let pending = queues.by_actor.entry(actor.to_string()).or_default();
        let mut merged = events;
        merged.append(pending);
        *pending = merged;
    }

    /// Sidecar paths of the replica actually stored for this id.
    ///
    /// On a Java-layout volume `sidecar_file`/`rbw_sidecar` follow
    /// `pending_generation`, which a refused write, append, or transfer of an
    /// adopted block sets before the protection check rejects it. After that
    /// they name a `.meta` that does not exist, so the stamp and pool checks
    /// would see no sidecar and the delete would leave the real `.meta`.
    /// Prefer the indexed replica's own meta file.
    fn stored_sidecars(&self, block_id: u64) -> (std::path::PathBuf, std::path::PathBuf) {
        let side = self.storage.sidecar_file(block_id).unwrap_or_default();
        let rbw_side = self.storage.rbw_sidecar(block_id).unwrap_or_default();
        let (finalized, rbw) = self.storage.indexed_metas(block_id);
        if finalized.is_some() || rbw.is_some() {
            return (finalized.unwrap_or(side), rbw.unwrap_or(rbw_side));
        }
        let Some(indexed) = self.storage.current_meta(block_id) else {
            return (side, rbw_side);
        };
        if indexed.parent().is_some_and(|dir| dir.ends_with("rbw")) {
            (side, indexed)
        } else {
            (indexed, rbw_side)
        }
    }

    /// Slots stored for this id: finalized, then RBW. Each carries the data
    /// file, the indexed meta, and the stamp and pool read from that meta.
    fn stored_slots(&self, block_id: u64) -> Vec<StoredSlot> {
        let (fin_meta, rbw_meta) = self.stored_sidecars(block_id);
        let fin_data = self.storage.block_file(block_id).unwrap_or_default();
        let rbw_data = self.storage.rbw_file(block_id).unwrap_or_default();
        let mut pairs = [
            (ReplicaState::Finalized, fin_data, fin_meta),
            (ReplicaState::Rbw, rbw_data.clone(), rbw_meta),
        ];
        // Native crash splits pair data and checksum across directories, the
        // same way `load_native` does: append reopen leaves rbw/<id> with
        // blocks/<id>.chk, and split finalize leaves blocks/<id> with
        // rbw/<id>.chk. Treat each split as the one replica it is.
        if !self.storage.is_java_layout() {
            let root = self.storage.root();
            let blocks_data = root.join("blocks").join(block_id.to_string());
            let blocks_meta = root.join("blocks").join(format!("{block_id}.chk"));
            let rbw_data = root.join("rbw").join(block_id.to_string());
            let rbw_meta_path = root.join("rbw").join(format!("{block_id}.chk"));
            if !blocks_data.exists()
                && rbw_data.exists()
                && blocks_meta.exists()
                && !rbw_meta_path.exists()
            {
                pairs = [
                    (ReplicaState::Rbw, rbw_data, blocks_meta),
                    (ReplicaState::Rbw, PathBuf::new(), PathBuf::new()),
                ];
            } else if !rbw_data.exists()
                && blocks_data.exists()
                && rbw_meta_path.exists()
                && !blocks_meta.exists()
            {
                pairs = [
                    (ReplicaState::Finalized, blocks_data, rbw_meta_path),
                    (ReplicaState::Rbw, PathBuf::new(), PathBuf::new()),
                ];
            }
        }
        let mut slots = Vec::new();
        for (state, data, meta) in pairs {
            if state == ReplicaState::Rbw
                && data == self.storage.block_file(block_id).unwrap_or_default()
                && !data.as_os_str().is_empty()
            {
                continue;
            }
            if data.as_os_str().is_empty() && meta.as_os_str().is_empty() {
                continue;
            }
            if !data.exists() && !meta.exists() {
                continue;
            }
            let side = read_sidecar(&meta);
            // A Java `.meta` carries its stamp in the file name, so the stamp
            // is known even when the meta header cannot be read.
            let generation = side.as_ref().map(|s| s.generation).or_else(|| {
                meta.file_name()
                    .and_then(|name| name.to_str())
                    .and_then(crate::java_layout::generation_from_meta_name)
            });
            let pool = side
                .as_ref()
                .map(|s| s.block_pool_id.clone())
                .filter(|pool| !pool.is_empty())
                .or_else(|| java_pool_from_path(&meta));
            slots.push(StoredSlot {
                state,
                data,
                meta,
                generation,
                pool,
                len: side.as_ref().map(|s| s.len).unwrap_or(0),
            });
        }
        slots
    }

    /// Invalidate a block in `pool_id`, but only the replica generation the
    /// NameNode named. `None` deletes whatever generation is stored.
    ///
    /// Each stored slot (finalized, RBW) is checked on its own stamp and
    /// pool. A slot is deleted only when its stamp equals the named stamp
    /// (or no stamp was named) and its pool matches. A copy with a different
    /// stamp, such as a newer RBW copy left beside an older finalized copy
    /// by a crash during a copy-on-write append, stays on disk and stays in
    /// the index. A slot whose stamp cannot be read is kept when the
    /// NameNode named a stamp.
    pub fn invalidate_in_pool(
        &self,
        pool_id: &str,
        block_id: u64,
        generation: Option<u64>,
    ) -> bool {
        let slots = self.stored_slots(block_id);
        if slots.is_empty() {
            return self.invalidate_missing(pool_id, block_id, generation);
        }
        let mut doomed = Vec::new();
        for slot in slots.iter() {
            if !pool_id.is_empty() {
                match slot.pool.as_deref() {
                    Some(stored) if stored != pool_id => {
                        tracing::warn!(
                            block_id,
                            requested_pool = %pool_id,
                            stored_pool = %stored,
                            "refusing cross-pool block invalidation"
                        );
                        continue;
                    }
                    None if self.storage.is_java_layout() => {
                        tracing::warn!(block_id, "skipping invalidate: stored pool unknown");
                        continue;
                    }
                    _ => {}
                }
            }
            if let Some(wanted) = generation {
                match slot.generation {
                    Some(stored) if stored == wanted => {}
                    Some(stored) => {
                        tracing::warn!(
                            block_id,
                            requested_generation = wanted,
                            stored_generation = stored,
                            "skipping invalidate: generation stamp does not match"
                        );
                        continue;
                    }
                    None => {
                        tracing::warn!(
                            block_id,
                            requested_generation = wanted,
                            "skipping invalidate: stored generation stamp unknown"
                        );
                        continue;
                    }
                }
            }
            doomed.push(slot.clone());
        }
        if doomed.is_empty() {
            self.lock().deferred_invalidates.remove(&block_id);
            return false;
        }
        if self.fresh_invalidate(block_id) {
            self.lock()
                .deferred_invalidates
                .insert(block_id, generation);
            return false;
        }
        self.lock().deferred_invalidates.remove(&block_id);
        // A block file adopted from a Java-layout volume at startup is
        // protected against being rewritten, but a NameNode invalidation is
        // authoritative, as on a Java DataNode (`FsDatasetImpl.invalidate`).
        // Refusing it left excess replicas on disk forever (fsck
        // over-replicated blocks never cleared after DataNode restarts).
        let mut deletion = self.storage.disk_space().begin_deletion(block_id);
        let mut removed_any = false;
        let mut removed_all = true;
        for slot in &doomed {
            deletion.remove(&slot.data);
            let _ = fs::remove_file(&slot.meta);
            for extra in self.storage.other_metas(block_id, &slot.meta) {
                let _ = fs::remove_file(extra);
            }
            if slot.data.exists() || slot.meta.exists() {
                removed_all = false;
                tracing::warn!(
                    block_id,
                    "invalidate could not remove the replica files; keeping it indexed"
                );
                continue;
            }
            removed_any = true;
            self.storage.forget_slot(block_id, slot.state);
        }
        drop(deletion);
        if !removed_any {
            return false;
        }
        self.storage.bump_epoch();
        self.clear_native_cache();
        let remaining = self.stored_slots(block_id);
        if remaining.is_empty() && removed_all {
            self.storage.disk_space().release_block(block_id);
            self.forget_adoption(block_id);
            // Release only after the files are gone, so rewrite protection stays
            // in place while the adopted bytes are still on disk; `forget` needs
            // the id unprotected to drop it from the index.
            self.storage.release_protection(block_id);
            self.storage.forget(block_id);
        }
        // Report the deletion only when no copy of the id remains. If a slot
        // with another stamp is still stored, this DataNode still holds the
        // block, and a Deleted report would make the NameNode drop it until
        // the next full block report.
        if remaining.is_empty() {
            let first = &doomed[0];
            self.publish(BlockEvent {
                block_id,
                generation: first.generation.unwrap_or(0),
                num_bytes: first.len,
                change: BlockChange::Deleted,
                block_pool_id: first.pool.clone().unwrap_or_default(),
            });
        }
        true
    }

    /// The block is not stored. Keep the previous behavior for an
    /// invalidation of a block this node does not have.
    fn invalidate_missing(&self, pool_id: &str, block_id: u64, generation: Option<u64>) -> bool {
        let existed = self.invalidate_with_generation(block_id, generation);
        if !existed
            && !pool_id.is_empty()
            && !self.fresh_invalidate(block_id)
            && !self.storage.is_protected(block_id)
        {
            self.publish(BlockEvent {
                block_id,
                generation: 0,
                num_bytes: 0,
                change: BlockChange::Deleted,
                block_pool_id: pool_id.to_string(),
            });
        }
        existed
    }

    pub fn invalidate(&self, block_id: u64) -> bool {
        self.invalidate_in_pool("", block_id, None)
    }

    fn invalidate_with_generation(&self, block_id: u64, generation: Option<u64>) -> bool {
        if self.fresh_invalidate(block_id) {
            self.lock()
                .deferred_invalidates
                .insert(block_id, generation);
            return false;
        }
        self.lock().deferred_invalidates.remove(&block_id);
        // A block file adopted from a Java-layout volume at startup is
        // protected against being rewritten, but a NameNode invalidation is
        // authoritative, as on a Java DataNode (`FsDatasetImpl.invalidate`).
        // Refusing it left excess replicas on disk forever (fsck
        // over-replicated blocks never cleared after DataNode restarts).
        let data = self.storage.block_file(block_id).unwrap_or_default();
        let (side, rbw_side) = self.stored_sidecars(block_id);
        let rbw = self.storage.rbw_file(block_id).unwrap_or_default();
        let meta = read_sidecar(&side).or_else(|| read_sidecar(&rbw_side));
        let existed = data.exists() || side.exists() || rbw.exists() || rbw_side.exists();
        let mut deletion = self.storage.disk_space().begin_deletion(block_id);
        deletion.remove(&data);
        let _ = fs::remove_file(&side);
        if rbw != data {
            deletion.remove(&rbw);
        }
        let _ = fs::remove_file(&rbw_side);
        self.storage.bump_epoch();
        if existed {
            self.storage.disk_space().release_block(block_id);
        }
        self.clear_native_cache();
        self.forget_adoption(block_id);
        // Release only after the files are gone, so rewrite protection stays
        // in place while the adopted bytes are still on disk; `forget` needs
        // the id unprotected to drop it from the index.
        self.storage.release_protection(block_id);
        self.storage.forget(block_id);
        drop(deletion);
        if existed {
            self.publish(BlockEvent {
                block_id,
                generation: meta.as_ref().map(|item| item.generation).unwrap_or(0),
                num_bytes: meta.as_ref().map(|item| item.len).unwrap_or(0),
                change: BlockChange::Deleted,
                block_pool_id: meta
                    .as_ref()
                    .map(|item| item.block_pool_id.clone())
                    .unwrap_or_default(),
            });
        }
        existed
    }

    fn native_records(&self) -> Vec<StoredReplica> {
        let epoch = self.storage.epoch();
        if let Some((cached_epoch, cached)) = &self.lock().native_cache {
            if *cached_epoch == epoch {
                return cached.clone();
            }
        }
        let loaded = list_native(&self.storage.root());
        self.lock().native_cache = Some((epoch, loaded.clone()));
        loaded
    }

    fn clear_native_cache(&self) {
        let mut queues = self.lock();
        queues.native_cache = None;
        queues.dataset_cache = None;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Queues> {
        self.inner.lock().unwrap_or_else(|err| err.into_inner())
    }

    fn remember_fresh(&self, block_id: u64) {
        let mut queues = self.lock();
        let until = queues.reports_sent.saturating_add(2);
        queues.fresh_adopted.insert(block_id, until);
    }

    fn fresh_invalidate(&self, block_id: u64) -> bool {
        let fresh = {
            let queues = self.lock();
            queues
                .fresh_adopted
                .get(&block_id)
                .is_some_and(|until| queues.reports_sent < *until)
        };
        if fresh {
            tracing::warn!(
                block_id,
                "deferring NameNode invalidate of a replica adopted in the first block report"
            );
        }
        fresh
    }

    fn adopt_pair<L: NameNodeBlocks>(
        &self,
        root: &Path,
        pool: &str,
        adoption: &NativeAdoption,
        pair: &NativePair,
        lookup: &mut L,
        volume_ready: &mut bool,
    ) -> bool {
        // NameNode lookup stays outside the disk lock. A finalize of another
        // replica must not wait on this RPC, and this lock is never held
        // across a NameNode or peer network call.
        let Some(nn) = lookup.lookup_block(pair.block_id) else {
            leave_hidden(pair.block_id, "NameNode does not know this block");
            return false;
        };
        // Held across the re-read, the checks, and the pool-line replace so
        // a finalize cannot swap in a newer untagged sidecar underneath.
        let _guard = self.storage.lock_disk();
        let Some(side) = read_sidecar(&pair.meta) else {
            leave_hidden(pair.block_id, "sidecar could not be read");
            return false;
        };
        if side.generation != nn.generation {
            tracing::warn!(
                block_id = pair.block_id,
                disk = side.generation,
                namenode = nn.generation,
                reason = "generation stamp does not match the NameNode",
                "leaving native replica hidden"
            );
            return false;
        }
        let Some(file_len) = regular_len(&pair.data) else {
            leave_hidden(pair.block_id, "data length could not be read");
            return false;
        };
        if file_len != nn.length || side.len != nn.length {
            tracing::warn!(
                block_id = pair.block_id,
                disk = file_len,
                sidecar = side.len,
                namenode = nn.length,
                reason = "length does not match the NameNode",
                "leaving native replica hidden"
            );
            return false;
        }
        match &nn.peer {
            PeerReplica::Matches { data_ino, meta_ino } => {
                let data_now = fs::symlink_metadata(&pair.data).ok().map(|meta| meta.ino());
                let meta_now = fs::symlink_metadata(&pair.meta).ok().map(|meta| meta.ino());
                if data_now != Some(*data_ino) || meta_now != Some(*meta_ino) {
                    leave_hidden(pair.block_id, "replica changed during peer compare");
                    return false;
                }
            }
            PeerReplica::Differs => {
                leave_hidden(pair.block_id, "bytes do not match the other live replica");
                return false;
            }
            PeerReplica::Bytes(remote) => {
                let Some(local) = read_prefix(&pair.data, side.len) else {
                    leave_hidden(pair.block_id, "data could not be read");
                    return false;
                };
                if local.as_slice() != remote.as_slice() {
                    leave_hidden(pair.block_id, "bytes do not match the other live replica");
                    return false;
                }
            }
            PeerReplica::Unreadable => {
                leave_hidden(pair.block_id, "another replica could not be read");
                return false;
            }
            PeerReplica::None => {
                tracing::warn!(
                    block_id = pair.block_id,
                    "checksum was local-only; no other live replica"
                );
            }
        }
        if matching_prefix(&pair.data, &side, side.len) != Some(side.len) {
            leave_hidden(pair.block_id, "data does not match its checksums");
            return false;
        }
        let visible_before = java_replica_visible(
            root,
            &ReportedBlock {
                block_id: pair.block_id,
                len: side.len,
                generation: side.generation,
                state: if pair.rbw {
                    ReplicaState::Rbw as u64
                } else {
                    ReplicaState::Finalized as u64
                },
                block_pool_id: if side.block_pool_id.is_empty() {
                    pool.to_string()
                } else {
                    side.block_pool_id.clone()
                },
            },
        );
        if !*volume_ready {
            if !ensure_java_volume(root, pool, adoption) {
                tracing::warn!(
                    block_id = pair.block_id,
                    pool,
                    "Java VERSION was not written; the numeric replica stays in place"
                );
            }
            *volume_ready = true;
        }
        if !import_java_visible(root, pool, pair) {
            leave_hidden(pair.block_id, "Java blk_ link was not created");
            return false;
        }
        if side.block_pool_id.is_empty() {
            if !stamp_untagged_locked(&pair.meta, pool) {
                leave_hidden(pair.block_id, "pool line was not written");
                return false;
            }
            drop(_guard);
            self.note_adopted(pair, pool, side.generation, side.len);
            return true;
        }
        if !visible_before {
            drop(_guard);
            self.note_adopted(pair, pool, side.generation, side.len);
            return true;
        }
        false
    }

    fn note_adopted(&self, pair: &NativePair, pool: &str, generation: u64, len: u64) {
        self.storage.bump_epoch();
        self.clear_native_cache();
        self.forget_adoption(pair.block_id);
        if let Some((data, meta)) = java_replica_paths(&self.storage.root(), pool, pair, generation)
        {
            self.storage.index_java_replica(StoredReplica {
                block_id: pair.block_id,
                generation,
                length: len,
                state: if pair.rbw {
                    ReplicaState::Rbw
                } else {
                    ReplicaState::Finalized
                },
                block_pool_id: pool.to_string(),
                data,
                meta,
            });
        }
        self.remember_fresh(pair.block_id);
        self.publish(BlockEvent {
            block_id: pair.block_id,
            generation,
            num_bytes: len,
            change: if pair.rbw {
                BlockChange::Receiving
            } else {
                BlockChange::Received
            },
            block_pool_id: pool.to_string(),
        });
    }
}

/// Clears the in-flight adoption flag when the worker returns or panics.
pub struct AdoptionDone<'a>(pub &'a ReplicaSet);

impl Drop for AdoptionDone<'_> {
    fn drop(&mut self) {
        self.0.end_adoption();
    }
}

fn leave_hidden(block_id: u64, reason: &str) {
    tracing::warn!(block_id, reason, "leaving native replica hidden");
}

/// Namespace fields from `versionRequest`, used only to confirm the volume pool.
pub struct NativeAdoption {
    pub handshake_pool: String,
    pub cluster_id: String,
    pub namespace_id: u32,
    pub ctime: u64,
}

/// Generation and length the NameNode has for one block id.
///
/// `peer` is another live replica's bytes, read by the data-transfer client.
/// It is not a checksum from this DataNode's sidecar.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NnBlock {
    pub generation: u64,
    pub length: u64,
    pub peer: PeerReplica,
}

/// How an untagged replica compares with another copy, without keeping that copy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PeerReplica {
    /// The NameNode listed no other DataNode for this block.
    None,
    /// A streamed compare matched these inodes. The bytes were not kept.
    Matches { data_ino: u64, meta_ino: u64 },
    /// A streamed compare found different bytes.
    Differs,
    /// A test double that already holds the other replica's bytes.
    Bytes(Vec<u8>),
    /// Another DataNode was listed and every read failed.
    Unreadable,
}

/// NameNode block lookup. This is not the DataNode's own sidecar.
pub trait NameNodeBlocks {
    fn lookup_block(&mut self, block_id: u64) -> Option<NnBlock>;
}

impl NameNodeBlocks for BTreeMap<u64, NnBlock> {
    fn lookup_block(&mut self, block_id: u64) -> Option<NnBlock> {
        self.get(&block_id).cloned()
    }
}

#[derive(Clone, Debug)]
pub struct Sidecar {
    pub generation: u64,
    pub kind: ChecksumKind,
    pub bpc: u32,
    pub len: u64,
    pub crcs: Vec<u8>,
    /// Byte offset in the replica checksum trailer that `crcs[0]` holds.
    /// Zero when `crcs` is the whole trailer.
    pub crc_base: usize,
    /// Empty when the file was written before a pool was recorded.
    pub block_pool_id: String,
}

/// In-flight native RBW checksums published before the `.chk` file is flushed.
pub struct LiveRbwUpdate<'a> {
    pub block_id: u64,
    pub generation: u64,
    pub len: u64,
    pub pool: &'a str,
    pub data: PathBuf,
    pub meta: PathBuf,
    pub kind: ChecksumKind,
    pub bpc: u32,
    pub sums: &'a ChunkChecksum,
}

fn read_live(live: &RwLock<LiveRbw>) -> std::sync::RwLockReadGuard<'_, LiveRbw> {
    live.read().unwrap_or_else(|err| err.into_inner())
}

fn write_live(live: &RwLock<LiveRbw>) -> std::sync::RwLockWriteGuard<'_, LiveRbw> {
    live.write().unwrap_or_else(|err| err.into_inner())
}

pub(crate) fn attach_pipeline_view(
    live: &RwLock<LiveRbw>,
    view: Arc<crate::data_xceiver::PipelineView>,
) {
    write_live(live).pipeline = Some(view);
}

/// Reserve checksum space on a live RBW sidecar so a 128 MiB write does
/// not reallocate the published CRC vector on every packet.
pub fn reserve_live_rbw(live: &RwLock<LiveRbw>, crc_bytes: usize) {
    let mut guard = write_live(live);
    let target = crc_bytes.min(crate::checksum::MAX_WRITE_CHECKSUM_MEMORY);
    let additional = target.saturating_sub(guard.sidecar.crcs.len());
    guard.sidecar.crcs.reserve(additional);
}

/// Append checksums that arrived since the last publish. A changed
/// [`ChunkChecksum::reset_epoch`] replaces the sidecar instead of slicing.
pub fn publish_live_rbw(live: &RwLock<LiveRbw>, generation: u64, len: u64, sums: &ChunkChecksum) {
    let mut guard = write_live(live);
    guard.replica.generation = generation;
    guard.replica.length = len;
    guard.sidecar.generation = generation;
    guard.sidecar.len = len;
    sync_sidecar_checksums(&mut guard, sums);
}

/// Assemble streamed checksums up to the completed-chunk boundary full.
/// Bytes before memory_base are on disk; the rest come from memory.
/// Returns the absolute checksum offset of the first returned byte.
pub(crate) fn streamed_checksums(
    meta: &Path,
    range: Option<(u64, u64)>,
    bpc: u32,
    end: usize,
    memory_base: usize,
    memory: &[u8],
) -> io::Result<(usize, Vec<u8>)> {
    let missing = || io::Error::new(io::ErrorKind::InvalidData, "live checksums are missing");
    let chunk = u64::from(bpc.max(1));
    let (mut start, mut stop) = (0usize, end);
    if let Some((offset, len)) = range {
        if meta.extension().and_then(|e| e.to_str()) == Some("meta") {
            let first = offset / chunk;
            let last = offset.saturating_add(len).div_ceil(chunk);
            start = usize::try_from(first.saturating_mul(4))
                .unwrap_or(usize::MAX)
                .min(end);
            // Include one following checksum, as read_sidecar_for_read does.
            stop = if len == 0 {
                start
            } else {
                usize::try_from(last.saturating_add(1).saturating_mul(4))
                    .unwrap_or(usize::MAX)
                    .min(end)
            };
        }
    }
    let mut out = Vec::with_capacity(stop.saturating_sub(start));
    let disk_end = stop.min(memory_base);
    if start < disk_end {
        let need = disk_end - start;
        if meta.extension().and_then(|e| e.to_str()) == Some("meta") {
            let info = fs::symlink_metadata(meta)?;
            if !info.file_type().is_file() {
                return Err(missing());
            }
            let (_, _, bytes) =
                java_layout::read_meta_crc_range(meta, start, need).map_err(|_| missing())?;
            out.extend_from_slice(&bytes);
        } else {
            let disk = read_sidecar(meta).ok_or_else(missing)?;
            out.extend_from_slice(disk.crcs.get(start..disk_end).ok_or_else(missing)?);
        }
        if out.len() != need {
            return Err(missing());
        }
    }
    let mem_start = start.max(memory_base);
    if mem_start < stop {
        out.extend_from_slice(
            memory
                .get(mem_start - memory_base..stop - memory_base)
                .ok_or_else(missing)?,
        );
    }
    Ok((start, out))
}

fn streamed_live_sidecar(
    live: &LiveRbw,
    range: Option<(u64, u64)>,
) -> Option<(StoredReplica, Sidecar)> {
    let mut side = live.sidecar.clone();
    side.crc_base = 0;
    side.crcs.clear();
    if side.kind != ChecksumKind::Null {
        let bpc = u64::from(side.bpc.max(1));
        let end = usize::try_from(side.len.div_ceil(bpc).saturating_mul(4)).ok()?;
        let (base, crcs) = streamed_checksums(
            &live.replica.meta,
            range,
            side.bpc,
            end,
            live.streamed_base,
            &live.sidecar.crcs,
        )
        .ok()?;
        side.crc_base = base;
        side.crcs = crcs;
    }
    if side.block_pool_id.is_empty() {
        side.block_pool_id = live.replica.block_pool_id.clone();
    }
    Some((live.replica.clone(), side))
}

fn sync_sidecar_checksums(live: &mut LiveRbw, sums: &ChunkChecksum) {
    if sums.base() > 0 {
        // Keep the published window only: earlier checksums are on disk.
        let completed = sums.completed();
        let reset = !live.streamed
            || live.streamed_base != sums.base()
            || live.reset_epoch != sums.reset_epoch()
            || completed.len() < live.synced_completed_len;
        if reset {
            live.sidecar.crcs.clear();
            live.sidecar.crcs.extend_from_slice(completed);
        } else {
            live.sidecar.crcs.truncate(live.synced_completed_len);
            live.sidecar
                .crcs
                .extend_from_slice(&completed[live.synced_completed_len..]);
        }
        if let Some(partial) = sums.partial_checksum() {
            live.sidecar.crcs.extend_from_slice(&partial);
        }
        live.streamed = true;
        live.streamed_base = sums.base();
        live.synced_completed_len = completed.len();
        live.reset_epoch = sums.reset_epoch();
        return;
    }
    let completed = sums.completed();
    let partial = sums.partial_checksum();
    let epoch = sums.reset_epoch();
    if live.sidecar.crcs.len() > live.synced_completed_len {
        live.sidecar.crcs.truncate(live.synced_completed_len);
    }
    let append = epoch == live.reset_epoch
        && completed.len() >= live.synced_completed_len
        && live.sidecar.crcs.len() == live.synced_completed_len;
    if append {
        live.sidecar
            .crcs
            .extend_from_slice(&completed[live.synced_completed_len..]);
    } else {
        live.sidecar.crcs.clear();
        live.sidecar.crcs.extend_from_slice(completed);
    }
    if let Some(partial) = partial {
        live.sidecar.crcs.extend_from_slice(&partial);
    }
    live.synced_completed_len = completed.len();
    live.reset_epoch = epoch;
}

pub fn write_sidecar(path: &Path, meta: &Sidecar) -> std::io::Result<()> {
    if path.extension().and_then(|ext| ext.to_str()) == Some("meta") {
        return write_meta_sidecar(path, meta);
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let text = format!(
        "gen={}\nchecksum={}\nbpc={}\nlen={}\npool={}\ncrcs={}\n",
        meta.generation,
        checksum_name(meta.kind),
        meta.bpc,
        meta.len,
        meta.block_pool_id,
        hex_encode(&meta.crcs),
    );
    replace_exclusive(path, text.as_bytes())
}

/// Setup for [`RbwMeta::open`].
pub struct RbwMetaOpen<'a> {
    pub path: &'a Path,
    pub generation: u64,
    pub kind: ChecksumKind,
    pub bpc: u32,
    pub pool: &'a str,
    pub existing: &'a ChunkChecksum,
    pub len: u64,
    pub create: bool,
    pub keep_existing_meta: bool,
}

/// Open RBW checksum file that appends only the checksums a packet adds.
///
/// Hadoop `BlockReceiver` keeps the `.meta` stream open and writes the
/// 7-byte header once. A short tail checksum is overwritten when that chunk
/// grows or completes. Native `.chk` files keep the same text layout, with a
/// fixed-width `len=` field so the length can be updated without rewriting
/// the checksum trailer.
pub struct RbwMeta {
    file: File,
    path: PathBuf,
    java: bool,
    crc_bytes: usize,
    partial_on_disk: bool,
    len_offset: u64,
    crc_offset: u64,
    /// Native `.chk` checksums stay in memory until [`Self::flush`].
    pending_len: u64,
    pending_crcs: Vec<u8>,
    pending_partial: bool,
    dirty: bool,
    hex_buf: Vec<u8>,
    staged_epoch: u64,
    staged_completed_len: usize,
    /// Absolute checksum bytes discarded from the in-memory window.
    base: usize,
    streamed_live: Option<Arc<RwLock<LiveRbw>>>,
}

impl RbwMeta {
    /// Create or reopen the RBW sidecar for `block_id`.
    ///
    /// `existing` is the checksum state already on disk. Create writes a new
    /// header. Append and recovery keep the prefix that still matches.
    pub fn open(spec: RbwMetaOpen<'_>) -> io::Result<Self> {
        if let Some(parent) = spec.path.parent() {
            ensure_real_directory(parent)?;
        }
        let java = spec.path.extension().and_then(|ext| ext.to_str()) == Some("meta");
        let mut file = if spec.create || !spec.path.exists() {
            open_write_nofollow(spec.path, true, true)?
        } else {
            open_rw_nofollow(spec.path)?
        };
        let mut meta = if java {
            Self::open_java(&mut file, spec.path, spec.kind, spec.bpc, spec.create)?
        } else {
            Self::open_native(
                &mut file,
                spec.path,
                spec.generation,
                spec.kind,
                spec.bpc,
                spec.pool,
                spec.create,
            )?
        };
        meta.file = file;
        if java && !spec.create && spec.keep_existing_meta {
            meta.adopt_existing_java_checksums(spec.existing, spec.len)?;
        } else {
            meta.rewrite_checksums(spec.existing, spec.len)?;
        }
        Ok(meta)
    }

    fn open_java(
        file: &mut File,
        path: &Path,
        kind: ChecksumKind,
        bpc: u32,
        create: bool,
    ) -> io::Result<Self> {
        if create || file.metadata()?.len() < META_HEADER_LEN as u64 {
            file.set_len(0)?;
            file.seek(SeekFrom::Start(0))?;
            let header = java_layout::encode_meta(&MetaHeader {
                version: META_VERSION,
                kind,
                bytes_per_checksum: bpc,
                crcs: Vec::new(),
            })
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
            file.write_all(&header)?;
        } else {
            let mut header = [0u8; META_HEADER_LEN];
            file.seek(SeekFrom::Start(0))?;
            file.read_exact(&mut header)?;
            let stored_kind = match header[2] {
                0 => ChecksumKind::Null,
                1 => ChecksumKind::Crc32,
                2 => ChecksumKind::Crc32c,
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "meta checksum type",
                    ))
                }
            };
            let stored_bpc = u32::from_be_bytes([header[3], header[4], header[5], header[6]]);
            if stored_kind != kind || stored_bpc != bpc {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "meta checksum does not match the write request",
                ));
            }
        }
        Ok(Self {
            file: file.try_clone()?,
            path: path.to_path_buf(),
            java: true,
            crc_bytes: 0,
            partial_on_disk: false,
            len_offset: 0,
            crc_offset: META_HEADER_LEN as u64,
            pending_len: 0,
            pending_crcs: Vec::new(),
            pending_partial: false,
            dirty: false,
            hex_buf: Vec::new(),
            staged_epoch: u64::MAX,
            staged_completed_len: 0,
            base: 0,
            streamed_live: None,
        })
    }

    fn open_native(
        file: &mut File,
        path: &Path,
        generation: u64,
        kind: ChecksumKind,
        bpc: u32,
        pool: &str,
        create: bool,
    ) -> io::Result<Self> {
        let header = format!(
            "gen={generation}\nchecksum={}\nbpc={bpc}\nlen=",
            checksum_name(kind)
        );
        let body_prefix = format!("\npool={pool}\ncrcs=");
        if create || file.metadata()?.len() == 0 {
            file.set_len(0)?;
            file.seek(SeekFrom::Start(0))?;
            file.write_all(header.as_bytes())?;
            let len_offset = header.len() as u64;
            file.write_all(b"00000000000000000000")?;
            file.write_all(body_prefix.as_bytes())?;
            let crc_offset = file.stream_position()?;
            return Ok(Self {
                file: file.try_clone()?,
                path: path.to_path_buf(),
                java: false,
                crc_bytes: 0,
                partial_on_disk: false,
                len_offset,
                crc_offset,
                pending_len: 0,
                pending_crcs: Vec::new(),
                pending_partial: false,
                dirty: false,
                hex_buf: Vec::new(),
                staged_epoch: u64::MAX,
                staged_completed_len: 0,
                base: 0,
                streamed_live: None,
            });
        }
        // Rebuild a padded sidecar once so later packets only append hex.
        let Some(side) = read_sidecar(path) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "rbw sidecar could not be read",
            ));
        };
        if side.generation != generation || side.kind != kind || side.bpc != bpc {
            file.set_len(0)?;
            file.seek(SeekFrom::Start(0))?;
            file.write_all(header.as_bytes())?;
            let len_offset = header.len() as u64;
            file.write_all(b"00000000000000000000")?;
            file.write_all(body_prefix.as_bytes())?;
            let crc_offset = file.stream_position()?;
            return Ok(Self {
                file: file.try_clone()?,
                path: path.to_path_buf(),
                java: false,
                crc_bytes: 0,
                partial_on_disk: false,
                len_offset,
                crc_offset,
                pending_len: 0,
                pending_crcs: Vec::new(),
                pending_partial: false,
                dirty: false,
                hex_buf: Vec::new(),
                staged_epoch: u64::MAX,
                staged_completed_len: 0,
                base: 0,
                streamed_live: None,
            });
        }
        file.set_len(0)?;
        file.seek(SeekFrom::Start(0))?;
        file.write_all(header.as_bytes())?;
        let len_offset = header.len() as u64;
        file.write_all(format!("{:020}", side.len).as_bytes())?;
        file.write_all(format!("\npool={}\ncrcs=", side.block_pool_id).as_bytes())?;
        let crc_offset = file.stream_position()?;
        file.write_all(hex_encode(&side.crcs).as_bytes())?;
        file.write_all(b"\n")?;
        Ok(Self {
            file: file.try_clone()?,
            path: path.to_path_buf(),
            java: false,
            crc_bytes: side.crcs.len(),
            partial_on_disk: false,
            len_offset,
            crc_offset,
            pending_len: side.len,
            pending_crcs: side.crcs,
            pending_partial: false,
            dirty: false,
            hex_buf: Vec::new(),
            staged_epoch: u64::MAX,
            staged_completed_len: 0,
            base: 0,
            streamed_live: None,
        })
    }

    /// Reuse an already-valid Java `.meta` file on disk without rewriting
    /// the completed-chunk CRCs. Only updates/truncates the tail if needed.
    fn adopt_existing_java_checksums(&mut self, sums: &ChunkChecksum, len: u64) -> io::Result<()> {
        let completed = sums.completed();
        let partial = sums.partial_checksum();
        let expected_crc_bytes = completed.len() + usize::from(partial.is_some()) * 4;
        let expected_len = META_HEADER_LEN as u64 + expected_crc_bytes as u64;
        let file_len = self.file.metadata()?.len();
        if file_len != expected_len {
            self.rewrite_checksums(sums, len)?;
            self.file.sync_data()?;
            return Ok(());
        }
        self.crc_bytes = expected_crc_bytes;
        self.partial_on_disk = partial.is_some();
        self.stage_checksums(sums, len);
        self.dirty = false;
        Ok(())
    }

    /// Replace the checksum trailer with `sums` truncated to `len`.
    pub fn rewrite_checksums(&mut self, sums: &ChunkChecksum, len: u64) -> io::Result<()> {
        self.base = sums.base();
        self.crc_bytes = 0;
        self.partial_on_disk = false;
        self.dirty = false;
        self.pending_crcs.clear();
        self.pending_partial = false;
        self.staged_epoch = u64::MAX;
        self.staged_completed_len = 0;
        if self.java {
            self.file.set_len(META_HEADER_LEN as u64)?;
            self.file.seek(SeekFrom::Start(META_HEADER_LEN as u64))?;
        } else {
            self.write_native_len(len)?;
            let end = self.file.seek(SeekFrom::End(0))?;
            // Drop the previous hex trailer and the trailing newline.
            self.file.set_len(self.crc_offset)?;
            self.file.seek(SeekFrom::Start(self.crc_offset))?;
            let _ = end;
        }
        self.write_checksums(sums, len)?;
        self.pending_len = len;
        self.dirty = false;
        Ok(())
    }

    /// Stage checksums for bytes written since the previous packet.
    ///
    /// Checksums stay in memory until [`Self::flush`]. Completed chunk CRCs
    /// are copied from [`ChunkChecksum::completed`] without cloning the whole
    /// growing checksum vector on every packet.
    pub fn append_checksums(&mut self, sums: &ChunkChecksum, len: u64) -> io::Result<()> {
        self.stage_checksums(sums, len);
        self.dirty = true;
        Ok(())
    }

    pub(crate) fn is_dirty(&self) -> bool {
        self.dirty
    }

    /// Bytes of checksums staged since the last flush.
    #[must_use]
    pub fn pending_checksum_bytes(&self) -> usize {
        self.pending_crcs.len().saturating_sub(self.crc_bytes)
    }

    /// Reserve staging space for a block's checksum trailer.
    pub fn reserve_checksums(&mut self, crc_bytes: usize) {
        let target = crc_bytes.min(crate::checksum::MAX_WRITE_CHECKSUM_MEMORY);
        self.pending_crcs
            .reserve(target.saturating_sub(self.pending_crcs.len()));
        if !self.java {
            let hex_target = target.saturating_mul(2).min(256 * 1024);
            self.hex_buf
                .reserve(hex_target.saturating_sub(self.hex_buf.len()));
        }
    }

    /// Drop completed checksums from memory after flushing them to disk.
    /// Later writes append at absolute offsets in the same sidecar.
    pub(crate) fn stream_completed(
        &mut self,
        sums: &mut ChunkChecksum,
        len: u64,
        live: Option<&Arc<RwLock<LiveRbw>>>,
    ) -> io::Result<()> {
        self.append_checksums(sums, len)?;
        self.flush()?;
        let discarded = sums.completed().len();
        if discarded == 0 {
            return Ok(());
        }
        if self.pending_crcs.len() < discarded || self.crc_bytes < discarded {
            return Err(io::Error::other(
                "checksum window does not match staged metadata",
            ));
        }
        self.pending_crcs.drain(..discarded);
        self.crc_bytes -= discarded;
        self.staged_completed_len = self.staged_completed_len.saturating_sub(discarded);
        self.base = self.base.saturating_add(discarded);
        sums.discard_completed();
        if self.pending_crcs.capacity() > crate::checksum::MAX_WRITE_CHECKSUM_MEMORY * 2 + 4 {
            self.pending_crcs
                .shrink_to(crate::checksum::MAX_WRITE_CHECKSUM_MEMORY);
        }
        if let Some(live) = live {
            self.streamed_live = Some(Arc::clone(live));
        }
        Ok(())
    }

    /// Write staged checksums. Call before acknowledging `hsync`, the last
    /// packet, or when the staged trailer reaches the flush threshold.
    pub fn flush(&mut self) -> io::Result<()> {
        if !self.dirty {
            return Ok(());
        }
        // Keep streamed live reads consistent with the metadata on disk.
        let live = self.streamed_live.clone();
        let _guard = live.as_ref().map(|live| write_live(live));
        let sums_len = self.pending_len;
        let crcs = std::mem::take(&mut self.pending_crcs);
        let partial = self.pending_partial;
        let result = if self.java {
            let completed_len = if partial {
                crcs.len().saturating_sub(4)
            } else {
                crcs.len()
            };
            let completed = &crcs[..completed_len.min(crcs.len())];
            let partial_bytes = if partial {
                crcs.get(completed_len..).and_then(|tail| {
                    (tail.len() == 4).then_some([tail[0], tail[1], tail[2], tail[3]])
                })
            } else {
                None
            };
            self.write_staged(sums_len, completed, partial_bytes, &crcs)
        } else {
            self.write_staged_native(sums_len, &crcs, partial)
        };
        self.pending_crcs = crcs;
        result?;
        self.dirty = false;
        Ok(())
    }

    pub fn sync(&mut self) -> io::Result<()> {
        self.flush()?;
        self.file.sync_data()
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn write_native_len(&mut self, len: u64) -> io::Result<()> {
        self.file.seek(SeekFrom::Start(self.len_offset))?;
        self.file.write_all(format!("{len:020}").as_bytes())
    }

    fn write_checksums(&mut self, sums: &ChunkChecksum, len: u64) -> io::Result<()> {
        let completed = sums.completed();
        let partial = sums.partial_checksum();
        self.stage_checksums(sums, len);
        let snapshot = self.pending_crcs.clone();
        self.write_staged(len, completed, partial, &snapshot)
    }

    fn stage_checksums(&mut self, sums: &ChunkChecksum, len: u64) {
        let completed = sums.completed();
        let partial = sums.partial_checksum();
        let epoch = sums.reset_epoch();
        if self.pending_partial {
            self.pending_crcs
                .truncate(self.pending_crcs.len().saturating_sub(4));
            self.pending_partial = false;
        }
        let append = epoch == self.staged_epoch
            && completed.len() >= self.staged_completed_len
            && self.pending_crcs.len() == self.staged_completed_len;
        if append {
            self.pending_crcs
                .extend_from_slice(&completed[self.staged_completed_len..]);
        } else {
            self.pending_crcs.clear();
            self.pending_crcs.extend_from_slice(completed);
        }
        if let Some(partial) = partial {
            self.pending_crcs.extend_from_slice(&partial);
        }
        self.pending_len = len;
        self.pending_partial = partial.is_some();
        self.staged_epoch = epoch;
        self.staged_completed_len = completed.len();
    }

    #[cfg(test)]
    pub(crate) fn pending_crcs(&self) -> &[u8] {
        &self.pending_crcs
    }

    fn write_staged_native(&mut self, len: u64, crcs: &[u8], partial: bool) -> io::Result<()> {
        let completed_len = if partial {
            crcs.len().saturating_sub(4)
        } else {
            crcs.len()
        };
        let completed = &crcs[..completed_len.min(crcs.len())];
        let partial_bytes = if partial {
            crcs.get(completed_len..)
                .and_then(|tail| (tail.len() == 4).then_some([tail[0], tail[1], tail[2], tail[3]]))
        } else {
            None
        };
        self.write_staged(len, completed, partial_bytes, crcs)
    }

    fn write_staged(
        &mut self,
        len: u64,
        completed: &[u8],
        partial: Option<[u8; 4]>,
        snapshot: &[u8],
    ) -> io::Result<()> {
        let base = self.base as u64;
        let stable = if self.partial_on_disk {
            self.crc_bytes.saturating_sub(4)
        } else {
            self.crc_bytes
        };
        if stable > completed.len() {
            self.crc_bytes = 0;
            self.partial_on_disk = false;
            if self.java {
                self.file.set_len(META_HEADER_LEN as u64 + base)?;
                self.file
                    .seek(SeekFrom::Start(META_HEADER_LEN as u64 + base))?;
                self.file.write_all(snapshot)?;
            } else {
                self.write_native_len(len)?;
                self.file.set_len(self.crc_offset + base * 2)?;
                self.file
                    .seek(SeekFrom::Start(self.crc_offset + base * 2))?;
                self.encode_hex(snapshot);
                self.file.write_all(&self.hex_buf)?;
                self.file.write_all(b"\n")?;
            }
            self.crc_bytes = snapshot.len();
            self.partial_on_disk = partial.is_some();
            return Ok(());
        }
        let mut chunk = Vec::with_capacity(completed.len().saturating_sub(stable) + 4);
        chunk.extend_from_slice(&completed[stable..]);
        if let Some(partial) = partial {
            chunk.extend_from_slice(&partial);
        }
        if self.java {
            let offset = META_HEADER_LEN as u64 + base + stable as u64;
            self.file.seek(SeekFrom::Start(offset))?;
            if !chunk.is_empty() {
                self.file.write_all(&chunk)?;
            }
            let new_len = META_HEADER_LEN as u64
                + base
                + completed.len() as u64
                + u64::from(partial.is_some()) * 4;
            let current = self.file.metadata()?.len();
            if new_len < current {
                self.file.set_len(new_len)?;
            }
        } else {
            self.write_native_len(len)?;
            let hex_at = self.crc_offset + (base + stable as u64).saturating_mul(2);
            self.file.seek(SeekFrom::Start(hex_at))?;
            if !chunk.is_empty() {
                self.encode_hex(&chunk);
                self.file.write_all(&self.hex_buf)?;
            }
            self.file.write_all(b"\n")?;
            let hex_len = (self.base + completed.len() + usize::from(partial.is_some()) * 4) * 2;
            let end = self.crc_offset + hex_len as u64 + 1;
            let current = self.file.seek(SeekFrom::End(0))?;
            if end < current {
                self.file.set_len(end)?;
            }
        }
        self.crc_bytes = completed.len() + usize::from(partial.is_some()) * 4;
        self.partial_on_disk = partial.is_some();
        Ok(())
    }

    fn encode_hex(&mut self, bytes: &[u8]) {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        self.hex_buf.clear();
        self.hex_buf.reserve(bytes.len().saturating_mul(2));
        for byte in bytes {
            self.hex_buf.push(HEX[(byte >> 4) as usize]);
            self.hex_buf.push(HEX[(byte & 0xf) as usize]);
        }
    }
}

impl Drop for RbwMeta {
    fn drop(&mut self) {
        let _ = self.flush();
    }
}

pub fn read_sidecar(path: &Path) -> Option<Sidecar> {
    if path.extension().and_then(|ext| ext.to_str()) == Some("meta") {
        return read_meta_sidecar(path);
    }
    let info = fs::symlink_metadata(path).ok()?;
    if !info.file_type().is_file() || info.len() > MAX_NATIVE_SIDECAR {
        return None;
    }
    let file = open_read_nofollow(path).ok()?;
    let mut reader = io::BufReader::new(file);
    let mut consumed = 0u64;
    let mut generation = None;
    let mut kind = ChecksumKind::Crc32c;
    let mut bpc = 512u32;
    let mut len = None;
    let mut block_pool_id = String::new();
    let mut saw_crcs = false;
    let mut crcs = Vec::new();
    loop {
        let field = read_field(&mut reader, &mut consumed).ok()?;
        let Some(field) = field else {
            break;
        };
        match field {
            Field::Crcs => {
                let data_len = len?;
                let expected = checksum_octets(kind, bpc, data_len)?;
                let hex_len = expected.saturating_mul(2);
                if info.len().saturating_sub(consumed)
                    > u64::try_from(hex_len).unwrap_or(u64::MAX) + 2
                {
                    return None;
                }
                let mut hex = vec![0u8; hex_len];
                if hex_len > 0 {
                    reader.read_exact(&mut hex).ok()?;
                }
                let mut newline = [0u8; 1];
                let n = reader.read(&mut newline).ok()?;
                if n == 1 && newline[0] == b'\r' {
                    let _ = reader.read(&mut newline).ok()?;
                } else if n == 1 && newline[0] != b'\n' {
                    return None;
                }
                let text = std::str::from_utf8(&hex).ok()?;
                crcs = hex_decode(text);
                if crcs.len() != expected {
                    return None;
                }
                saw_crcs = true;
                break;
            }
            Field::Line(line) => {
                if let Some(rest) = line.strip_prefix("gen=") {
                    generation = Some(rest.trim().parse().ok()?);
                } else if let Some(rest) = line.strip_prefix("checksum=") {
                    kind = match rest.trim() {
                        "CRC32" => ChecksumKind::Crc32,
                        "NULL" => ChecksumKind::Null,
                        _ => ChecksumKind::Crc32c,
                    };
                } else if let Some(rest) = line.strip_prefix("bpc=") {
                    bpc = rest.trim().parse().unwrap_or(512).max(1);
                } else if let Some(rest) = line.strip_prefix("len=") {
                    len = Some(rest.trim().parse().ok()?);
                } else if let Some(rest) = line.strip_prefix("pool=") {
                    block_pool_id = rest.trim().to_string();
                }
            }
        }
    }
    if !saw_crcs {
        let data_len = len?;
        if checksum_octets(kind, bpc, data_len)? != 0 {
            return None;
        }
    }
    Some(Sidecar {
        generation: generation?,
        kind,
        bpc,
        len: len?,
        crcs,
        block_pool_id,
        crc_base: 0,
    })
}

fn write_meta_sidecar(path: &Path, meta: &Sidecar) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let bytes = java_layout::encode_meta(&MetaHeader {
        version: META_VERSION,
        kind: meta.kind,
        bytes_per_checksum: meta.bpc,
        crcs: meta.crcs.clone(),
    })
    .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string()))?;
    let tmp = path.with_extension("meta.tmp");
    {
        let mut file = fs::File::create(&tmp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
    }
    fs::rename(tmp, path)
}

fn read_meta_sidecar(path: &Path) -> Option<Sidecar> {
    let info = fs::symlink_metadata(path).ok()?;
    if !info.file_type().is_file() || info.len() > MAX_NATIVE_SIDECAR {
        return None;
    }
    let header = java_layout::read_meta(path).ok()?;
    let generation = path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(java_layout::generation_from_meta_name)?;
    let data = data_path_for_meta(path, generation)?;
    let len = fs::symlink_metadata(data)
        .ok()
        .filter(|meta| meta.file_type().is_file())
        .map(|meta| meta.len())
        .unwrap_or(0);
    Some(Sidecar {
        generation,
        kind: header.kind,
        bpc: header.bytes_per_checksum,
        len,
        crcs: header.crcs,
        crc_base: 0,
        block_pool_id: pool_from_path(path),
    })
}

/// Load a finalized sidecar for one read range.
///
/// Java `.meta` files keep only the checksum bytes that cover
/// `[offset, offset + len)`. Native `.chk` sidecars stay fully decoded.
pub fn read_sidecar_for_read(path: &Path, offset: u64, len: u64) -> Option<Sidecar> {
    if path.extension().and_then(|ext| ext.to_str()) != Some("meta") {
        return read_sidecar(path);
    }
    let info = fs::symlink_metadata(path).ok()?;
    if !info.file_type().is_file() || info.len() > MAX_NATIVE_SIDECAR {
        return None;
    }
    let generation = path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(java_layout::generation_from_meta_name)?;
    let data = data_path_for_meta(path, generation)?;
    let data_len = fs::symlink_metadata(&data)
        .ok()
        .filter(|meta| meta.file_type().is_file())
        .map(|meta| meta.len())
        .unwrap_or(0);
    let (kind, bpc, _) = java_layout::read_meta_crc_range(path, 0, 0).ok()?;
    let chunk = u64::from(bpc.max(1));
    let chunk_offset = offset - (offset % chunk);
    let end = offset.saturating_add(len);
    let send_len = end.saturating_sub(chunk_offset);
    let width = kind.width();
    let crc_base = if width == 0 {
        0
    } else {
        usize::try_from((chunk_offset / chunk).saturating_mul(width as u64)).unwrap_or(usize::MAX)
    };
    let chunks = if send_len == 0 || width == 0 {
        0
    } else {
        send_len.div_ceil(chunk)
    };
    let need = usize::try_from(chunks.saturating_mul(width as u64)).unwrap_or(usize::MAX);
    // The packet writers use the end of this checksum slice to recognize the
    // replica's final partial chunk. Include one following checksum, if any,
    // so a read ending inside an earlier chunk still recomputes that tail's CRC.
    let lookahead = if need > 0 { width } else { 0 };
    let (kind, bpc, crcs) =
        java_layout::read_meta_crc_range(path, crc_base, need.saturating_add(lookahead)).ok()?;
    Some(Sidecar {
        generation,
        kind,
        bpc,
        len: data_len,
        crcs,
        crc_base,
        block_pool_id: pool_from_path(path),
    })
}

fn data_path_for_meta(path: &Path, generation: u64) -> Option<PathBuf> {
    let name = path.file_name()?.to_str()?;
    let marker = format!("_{generation}.meta");
    let block = name.strip_suffix(&marker)?;
    Some(path.parent()?.join(block))
}

fn checksum_name(kind: ChecksumKind) -> &'static str {
    match kind {
        ChecksumKind::Crc32 => "CRC32",
        ChecksumKind::Crc32c => "CRC32C",
        ChecksumKind::Null => "NULL",
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0xf) as usize] as char);
    }
    out
}

fn hex_decode(text: &str) -> Vec<u8> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    let mut index = 0;
    while index + 1 < bytes.len() {
        let hi = hex_val(bytes[index]);
        let lo = hex_val(bytes[index + 1]);
        if let (Some(hi), Some(lo)) = (hi, lo) {
            out.push((hi << 4) | lo);
        }
        index += 2;
    }
    out
}

fn hex_val(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn checksum_octets(kind: ChecksumKind, bpc: u32, data_len: u64) -> Option<usize> {
    if kind == ChecksumKind::Null || data_len == 0 {
        return Some(0);
    }
    if bpc == 0 {
        return None;
    }
    let chunks = data_len.div_ceil(u64::from(bpc));
    let bytes = chunks.checked_mul(kind.width() as u64)?;
    if bytes > MAX_NATIVE_SIDECAR {
        return None;
    }
    usize::try_from(bytes).ok()
}

enum Field {
    Line(String),
    Crcs,
}

/// Header lines are capped at 256 bytes. A `crcs=` field stops at that
/// prefix so the caller can read only the checksum octets `len` accounts for.
fn read_field(reader: &mut impl Read, consumed: &mut u64) -> io::Result<Option<Field>> {
    let mut out = Vec::new();
    loop {
        let mut byte = [0u8; 1];
        let n = reader.read(&mut byte)?;
        if n == 0 {
            if out.is_empty() {
                return Ok(None);
            }
            break;
        }
        *consumed = consumed.saturating_add(1);
        if byte[0] == b'\n' {
            break;
        }
        if byte[0] == b'\r' {
            continue;
        }
        out.push(byte[0]);
        if out == b"crcs=" {
            return Ok(Some(Field::Crcs));
        }
        if out.len() > 256 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "sidecar line is too long",
            ));
        }
    }
    Ok(Some(Field::Line(
        String::from_utf8_lossy(&out).into_owned(),
    )))
}

fn java_pool_from_path(path: &Path) -> Option<String> {
    let pool = pool_from_path(path);
    (!pool.is_empty()).then_some(pool)
}

#[derive(Clone, Debug)]
struct StoredSlot {
    state: ReplicaState,
    data: PathBuf,
    meta: PathBuf,
    generation: Option<u64>,
    pool: Option<String>,
    len: u64,
}

fn pool_from_path(path: &Path) -> String {
    path.components()
        .filter_map(|component| component.as_os_str().to_str())
        .find(|name| name.starts_with("BP-"))
        .unwrap_or("")
        .to_string()
}

pub fn open_read_nofollow(path: &Path) -> io::Result<File> {
    open_nofollow(path, OFlags::RDONLY, false)
}

pub fn open_write_nofollow(path: &Path, create: bool, truncate: bool) -> io::Result<File> {
    let mut flags = OFlags::RDWR;
    if create {
        flags |= OFlags::CREATE;
    }
    if truncate {
        flags |= OFlags::TRUNC;
    }
    open_nofollow(path, flags, create)
}

/// Open an existing replica file for read-write without truncating it.
pub fn open_rw_nofollow(path: &Path) -> io::Result<File> {
    open_nofollow(path, OFlags::RDWR, false)
}

fn open_nofollow(path: &Path, flags: OFlags, create: bool) -> io::Result<File> {
    let parent = path.parent().filter(|dir| !dir.as_os_str().is_empty());
    let Some(parent) = parent else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "replica path has no directory",
        ));
    };
    let Some(name) = path.file_name() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "replica path has no file name",
        ));
    };
    let dir = open(
        parent,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW,
        Mode::empty(),
    )
    .map_err(io::Error::from)?;
    let mode = if create {
        Mode::from_raw_mode(0o644)
    } else {
        Mode::empty()
    };
    let file = openat(&dir, name, flags | OFlags::NOFOLLOW, mode).map_err(io::Error::from)?;
    Ok(File::from(file))
}

pub fn ensure_real_directory(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_dir() => Ok(()),
        Ok(_) => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "refusing to follow a non-directory",
        )),
        Err(err) if err.kind() == io::ErrorKind::NotFound => fs::create_dir_all(path),
        Err(err) => Err(err),
    }
}

fn is_regular(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .map(|meta| meta.file_type().is_file())
        .unwrap_or(false)
}

fn regular_len(path: &Path) -> Option<u64> {
    let meta = fs::symlink_metadata(path).ok()?;
    meta.file_type().is_file().then_some(meta.len())
}

/// Checked native replicas. One record per block id: the highest generation
/// whose checksums match, then the longest such prefix. Files are not deleted.
pub fn list_native(root: &Path) -> Vec<StoredReplica> {
    let mut ids = BTreeSet::new();
    collect_ids(&root.join("blocks"), &mut ids);
    collect_ids(&root.join("rbw"), &mut ids);
    ids.into_iter()
        .filter_map(|id| load_native(root, id))
        .collect()
}

pub fn locate_native(root: &Path, block_id: u64) -> Option<StoredReplica> {
    load_native(root, block_id)
}

#[allow(dead_code)]
pub fn recover_native(
    root: &Path,
    block_id: u64,
    new_generation: u64,
    new_length: u64,
) -> Result<StoredReplica, HdfsError> {
    recover_or_truncate_native(root, block_id, new_generation, new_length, None, false)
}

pub fn recover_or_truncate_native(
    root: &Path,
    block_id: u64,
    new_generation: u64,
    new_length: u64,
    new_block_id: Option<u64>,
    allow_truncate_finalized: bool,
) -> Result<StoredReplica, HdfsError> {
    let Some(record) = load_native(root, block_id).or_else(|| {
        let data = root.join("blocks").join(block_id.to_string());
        let meta = root.join("blocks").join(format!("{block_id}.chk"));
        if !is_regular(&data) || !is_regular(&meta) {
            return None;
        }
        let side = read_sidecar(&meta)?;
        let on_disk = fs::metadata(&data).ok()?.len();
        if on_disk < side.len {
            Some(StoredReplica {
                block_id,
                generation: side.generation,
                length: on_disk,
                state: ReplicaState::Finalized,
                block_pool_id: side.block_pool_id,
                data,
                meta,
            })
        } else {
            None
        }
    }) else {
        return Err(HdfsError::Protocol(format!(
            "replica {block_id} is not on this datanode"
        )));
    };
    if record.block_pool_id.is_empty() {
        return Err(HdfsError::Protocol(format!(
            "replica {block_id} has no block pool and is not recoverable"
        )));
    }
    if let Some(target_id) = new_block_id.filter(|&id| id != 0 && id != block_id) {
        return copy_on_truncate_native(root, &record, target_id, new_generation, new_length);
    }
    if new_generation < record.generation {
        return Err(HdfsError::Protocol(format!(
            "recovery stamp {new_generation} is older than {}",
            record.generation
        )));
    }
    if new_length > record.length {
        return Err(HdfsError::Protocol(format!(
            "recovery length {new_length} is past the {} bytes on disk",
            record.length
        )));
    }
    if record.state == ReplicaState::Finalized
        && new_length != record.length
        && !allow_truncate_finalized
    {
        return Err(HdfsError::Protocol(format!(
            "refusing to rewrite finalized block {block_id}"
        )));
    }
    let on_disk_len = fs::metadata(&record.data)
        .map(|meta| meta.len())
        .unwrap_or(record.length);
    if new_length < record.length || new_length < on_disk_len {
        shrink_replica(&record, new_length, new_generation)?;
    } else if new_generation != record.generation {
        restamp_replica(&record, new_generation)?;
    }
    if record.state == ReplicaState::Rbw {
        promote_native(root, block_id, &record.meta)?;
    }
    load_native(root, block_id)
        .ok_or_else(|| HdfsError::Protocol(format!("recovered replica {block_id} is missing")))
}

fn copy_on_truncate_native(
    root: &Path,
    record: &StoredReplica,
    new_block_id: u64,
    new_generation: u64,
    new_length: u64,
) -> Result<StoredReplica, HdfsError> {
    if new_generation < record.generation {
        return Err(HdfsError::Protocol(format!(
            "copy-on-truncate stamp {new_generation} is older than source {}",
            record.generation
        )));
    }
    if let Some(existing) = load_native(root, new_block_id) {
        if existing.generation > new_generation {
            return Err(HdfsError::Protocol(format!(
                "copy-on-truncate stamp {new_generation} is older than existing {}",
                existing.generation
            )));
        }
        if existing.state == ReplicaState::Finalized
            && existing.generation == new_generation
            && existing.length == new_length
        {
            return Ok(existing);
        }
    }
    if new_length > record.length {
        return Err(HdfsError::Protocol(format!(
            "copy-on-truncate length {new_length} is past the {} bytes on disk",
            record.length
        )));
    }
    let side = read_sidecar(&record.meta).ok_or_else(|| {
        HdfsError::Protocol(format!("replica {} meta is missing", record.block_id))
    })?;
    let mut reservation = crate::disk_space::reserve_copy(new_block_id, new_length, root, true)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let blocks_dir = root.join("blocks");
    ensure_real_directory(&blocks_dir).map_err(|err| {
        HdfsError::Protocol(format!("cannot create {}: {err}", blocks_dir.display()))
    })?;
    let dst_data = blocks_dir.join(new_block_id.to_string());
    let tmp_data = blocks_dir.join(format!("{new_block_id}.cot.tmp"));
    let dst_meta = blocks_dir.join(format!("{new_block_id}.chk"));
    {
        let mut reader = open_read_nofollow(&record.data)
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", record.data.display())))?
            .take(new_length);
        let mut out = open_write_nofollow(&tmp_data, true, true)
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", tmp_data.display())))?;
        let copied = io::copy(&mut reader, &mut out)
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", tmp_data.display())))?;
        if copied != new_length {
            let _ = fs::remove_file(&tmp_data);
            return Err(HdfsError::Protocol(format!(
                "short copy from {}: expected {new_length} bytes, got {copied}",
                record.data.display()
            )));
        }
        out.sync_all()
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", tmp_data.display())))?;
    }
    native_crash_point("native_cot_after_tmp_write")?;
    fs::rename(&tmp_data, &dst_data).map_err(|err| {
        let _ = fs::remove_file(&tmp_data);
        HdfsError::Protocol(format!("{}: {err}", dst_data.display()))
    })?;
    reservation.copied(&dst_data, new_length);
    native_crash_point("native_cot_after_data_rename")?;
    let reread = open_read_nofollow(&dst_data)
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", dst_data.display())))?;
    let crcs = checksum::checksum_reader(reread, side.kind, side.bpc)
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", dst_data.display())))?;
    write_sidecar(
        &dst_meta,
        &Sidecar {
            generation: new_generation,
            kind: side.kind,
            bpc: side.bpc,
            len: new_length,
            crcs,
            block_pool_id: side.block_pool_id,
            crc_base: 0,
        },
    )
    .map_err(|err| HdfsError::Protocol(format!("{}: {err}", dst_meta.display())))?;
    native_crash_point("native_cot_after_sidecar")?;
    load_native(root, new_block_id).ok_or_else(|| {
        HdfsError::Protocol(format!(
            "copy-on-truncate replica {new_block_id} is missing"
        ))
    })
}

fn collect_ids(dir: &Path, ids: &mut BTreeSet<u64>) {
    if !is_real_dir(dir) {
        return;
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        let stem = name.strip_suffix(".chk").unwrap_or(&name);
        if let Ok(id) = stem.parse::<u64>() {
            if id != 0 {
                ids.insert(id);
            }
        }
    }
}

struct NativePair {
    block_id: u64,
    data: PathBuf,
    meta: PathBuf,
    rbw: bool,
}

/// `Ok(None)` when the volume does not name a pool. `Err` when the evidence
/// is unreadable, multiple, or disagrees with the handshake.
fn established_pool(root: &Path, handshake_pool: &str) -> Option<String> {
    let on_disk = match volume_pools(root) {
        Ok(pools) => pools,
        Err(()) => {
            tracing::warn!("not adopting native replicas; block pool evidence is unreadable");
            return None;
        }
    };
    let pool = match on_disk.as_slice() {
        [one] => one.clone(),
        [] => {
            tracing::warn!("not adopting native replicas; the volume does not name a block pool");
            return None;
        }
        _ => {
            tracing::warn!(
                "not adopting native replicas; the volume names more than one block pool"
            );
            return None;
        }
    };
    // nodea has no VERSION and one sidecar already set to its pool.
    // Untagged sidecars are adopted only when the handshake is that pool.
    // Any other handshake leaves them unchanged.
    if handshake_pool.is_empty() || handshake_pool != pool {
        tracing::warn!(
            handshake = %handshake_pool,
            volume = %pool,
            "not adopting native replicas; NameNode pool differs from the volume"
        );
        return None;
    }
    Some(pool)
}

fn volume_pools(root: &Path) -> Result<Vec<String>, ()> {
    let mut pools = version_pools(root)?;
    pools.extend(sidecar_pools(root)?);
    pools.sort();
    pools.dedup();
    Ok(pools)
}

fn version_pools(root: &Path) -> Result<Vec<String>, ()> {
    let current = root.join("current");
    match fs::symlink_metadata(&current) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(_) => return Err(()),
        Ok(meta) if !meta.file_type().is_dir() => return Err(()),
        Ok(_) => {}
    }
    let entries = fs::read_dir(&current).map_err(|_| ())?;
    let mut pools = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|_| ())?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if !name.starts_with("BP-") || !entry.file_type().map(|kind| kind.is_dir()).unwrap_or(false)
        {
            continue;
        }
        let path = entry.path().join("current").join("VERSION");
        match fs::symlink_metadata(&path) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(_) => return Err(()),
            Ok(meta) if !meta.file_type().is_file() || meta.len() > 65_536 => return Err(()),
            Ok(_) => {}
        }
        let Some(id) = property_value(&path, "blockpoolID") else {
            return Err(());
        };
        if !id.is_empty() {
            pools.push(id);
        }
    }
    Ok(pools)
}

fn sidecar_pools(root: &Path) -> Result<Vec<String>, ()> {
    let mut pools = Vec::new();
    for pair in native_pairs(root) {
        let Some(side) = read_sidecar(&pair.meta) else {
            continue;
        };
        if !side.block_pool_id.is_empty() {
            pools.push(side.block_pool_id);
        }
    }
    Ok(pools)
}

fn property_value(path: &Path, key: &str) -> Option<String> {
    let file = open_read_nofollow(path).ok()?;
    let mut buf = Vec::new();
    file.take(65_536).read_to_end(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf);
    let prefix = format!("{key}=");
    for line in text.lines() {
        let line = line.trim();
        if let Some(rest) = line.strip_prefix(&prefix) {
            return Some(rest.trim().to_string());
        }
    }
    None
}

/// Block ids of RBW replicas present when the DataNode starts.
fn startup_rbw_ids(storage: &BlockStorage) -> BTreeSet<u64> {
    let mut ids = BTreeSet::new();
    if let Some(replicas) = storage.java_replicas() {
        ids.extend(
            replicas
                .into_iter()
                .filter(|replica| replica.state == ReplicaState::Rbw)
                .map(|replica| replica.block_id),
        );
    }
    let dir = storage.root().join("rbw");
    if let Ok(entries) = fs::read_dir(&dir) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let stem = name.strip_suffix(".chk").unwrap_or(name);
            if let Ok(id) = stem.parse::<u64>() {
                ids.insert(id);
            }
        }
    }
    ids
}

fn scan_adoption_ids(root: &Path) -> BTreeSet<u64> {
    native_pairs(root)
        .into_iter()
        .filter(|pair| pair_needs_adoption(root, pair))
        .map(|pair| pair.block_id)
        .collect()
}

fn id_needs_adoption(root: &Path, block_id: u64) -> bool {
    for (sub, rbw) in [("blocks", false), ("rbw", true)] {
        let dir = root.join(sub);
        let data = dir.join(block_id.to_string());
        let meta = dir.join(format!("{block_id}.chk"));
        if !is_regular(&data) || !is_regular(&meta) {
            continue;
        }
        let pair = NativePair {
            block_id,
            data,
            meta,
            rbw,
        };
        if pair_needs_adoption(root, &pair) {
            return true;
        }
    }
    false
}

fn pair_needs_adoption(root: &Path, pair: &NativePair) -> bool {
    let Some(side) = read_sidecar(&pair.meta) else {
        return false;
    };
    if side.block_pool_id.is_empty() {
        return true;
    }
    !java_replica_visible(
        root,
        &ReportedBlock {
            block_id: pair.block_id,
            len: side.len,
            generation: side.generation,
            state: if pair.rbw {
                ReplicaState::Rbw as u64
            } else {
                ReplicaState::Finalized as u64
            },
            block_pool_id: side.block_pool_id,
        },
    )
}

fn choose_pair(root: &Path, block_id: u64, generation: u64, len: u64) -> Option<NativePair> {
    let mut matched = native_pairs(root)
        .into_iter()
        .filter(|pair| pair.block_id == block_id)
        .filter(|pair| {
            read_sidecar(&pair.meta)
                .is_some_and(|side| side.generation == generation && side.len == len)
                && pair_needs_adoption(root, pair)
        })
        .collect::<Vec<_>>();
    matched.sort_by_key(|pair| pair.rbw);
    matched.pop()
}

fn native_pairs(root: &Path) -> Vec<NativePair> {
    let mut pairs = Vec::new();
    for (sub, rbw) in [("blocks", false), ("rbw", true)] {
        let dir = root.join(sub);
        if !is_real_dir(&dir) {
            continue;
        }
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !is_regular(&path) {
                continue;
            }
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            let Some(stem) = name.strip_suffix(".chk") else {
                continue;
            };
            let Ok(block_id) = stem.parse::<u64>() else {
                continue;
            };
            if block_id == 0 {
                continue;
            }
            let data = dir.join(stem);
            if !is_regular(&data) {
                continue;
            }
            pairs.push(NativePair {
                block_id,
                data,
                meta: path,
                rbw,
            });
        }
    }
    pairs
}

fn java_replica_paths(
    root: &Path,
    pool: &str,
    pair: &NativePair,
    generation: u64,
) -> Option<(PathBuf, PathBuf)> {
    let (outer, inner) = java_layout::subdir_indexes(pair.block_id, -57).ok()?;
    let dir = if pair.rbw {
        root.join("current").join(pool).join("current").join("rbw")
    } else {
        root.join("current")
            .join(pool)
            .join("current")
            .join("finalized")
            .join(format!("subdir{outer}"))
            .join(format!("subdir{inner}"))
    };
    let blk = dir.join(format!("blk_{}", pair.block_id as i64));
    let meta = dir.join(format!("blk_{}_{generation}.meta", pair.block_id as i64));
    Some((blk, meta))
}

fn import_java_visible(root: &Path, pool: &str, pair: &NativePair) -> bool {
    let Some(side) = read_sidecar(&pair.meta) else {
        return false;
    };
    let Some((blk, meta)) = java_replica_paths(root, pool, pair, side.generation) else {
        return false;
    };
    let Some(dir) = blk.parent() else {
        return false;
    };
    if ensure_real_directory(dir).is_err() {
        return false;
    }
    if !same_or_link(&pair.data, &blk) && !java_copy_matches(&pair.data, &blk, &side) {
        return false;
    }
    if is_regular(&meta) {
        return java_layout::verify_block(&blk, &meta).is_ok()
            || java_layout::verify_block(&pair.data, &meta).is_ok();
    }
    if fs::symlink_metadata(&meta).is_ok() {
        return false;
    }
    let Ok(bytes) = java_layout::encode_meta(&java_layout::MetaHeader {
        version: java_layout::META_VERSION,
        kind: side.kind,
        bytes_per_checksum: side.bpc,
        crcs: side.crcs,
    }) else {
        return false;
    };
    replace_exclusive(&meta, &bytes).is_ok()
}

fn java_replica_visible(root: &Path, block: &ReportedBlock) -> bool {
    if block.block_pool_id.is_empty() {
        return false;
    }
    let numeric = [root.join("blocks"), root.join("rbw")]
        .into_iter()
        .map(|dir| dir.join(block.block_id.to_string()))
        .find(|path| is_regular(path));
    let Some(numeric) = numeric else {
        return false;
    };
    let Ok((outer, inner)) = java_layout::subdir_indexes(block.block_id, -57) else {
        return false;
    };
    let name = format!("blk_{}", block.block_id as i64);
    let meta_name = format!("{name}_{}.meta", block.generation);
    let dirs = [
        root.join("current")
            .join(&block.block_pool_id)
            .join("current")
            .join("finalized")
            .join(format!("subdir{outer}"))
            .join(format!("subdir{inner}")),
        root.join("current")
            .join(&block.block_pool_id)
            .join("current")
            .join("rbw"),
    ];
    dirs.iter().any(|dir| {
        let linked = dir.join(&name);
        let meta = dir.join(&meta_name);
        is_regular(&linked)
            && is_regular(&meta)
            && (same_inode(&numeric, &linked) || regular_len(&linked) == regular_len(&numeric))
    })
}

fn same_inode(left: &Path, right: &Path) -> bool {
    let Ok(left) = fs::symlink_metadata(left) else {
        return false;
    };
    let Ok(right) = fs::symlink_metadata(right) else {
        return false;
    };
    left.file_type().is_file() && right.file_type().is_file() && left.ino() == right.ino()
}

fn same_or_link(source: &Path, dest: &Path) -> bool {
    if let Ok(dest_meta) = fs::symlink_metadata(dest) {
        if !dest_meta.file_type().is_file() {
            return false;
        }
        let Ok(source_meta) = fs::symlink_metadata(source) else {
            return false;
        };
        return source_meta.ino() == dest_meta.ino();
    }
    fs::hard_link(source, dest).is_ok()
}

/// A `blk_` file that is not the native inode is still readable when its
/// bytes and length match the native replica. Adoption used to fail forever
/// in that case and leave the replica hidden after restart.
fn java_copy_matches(source: &Path, dest: &Path, side: &Sidecar) -> bool {
    if !is_regular(dest) {
        return false;
    }
    let Some(dest_len) = regular_len(dest) else {
        return false;
    };
    if dest_len != side.len {
        return false;
    }
    matching_prefix(dest, side, side.len) == Some(side.len)
        && matching_prefix(source, side, side.len) == Some(side.len)
}

fn ensure_java_volume(root: &Path, pool: &str, adoption: &NativeAdoption) -> bool {
    if adoption.cluster_id.is_empty() || pool.is_empty() {
        return false;
    }
    let Some((uuid, storage_id)) = read_dnid(root) else {
        tracing::warn!("not writing Java VERSION; dnid is missing");
        return false;
    };
    let storage_version = root.join("current").join("VERSION");
    if !is_regular(&storage_version) {
        let text = format!(
            "storageType=DATA_NODE\nclusterID={}\ncTime={}\nlayoutVersion=-57\nstorageID={storage_id}\ndatanodeUuid={uuid}\n",
            adoption.cluster_id, adoption.ctime
        );
        if replace_exclusive(&storage_version, text.as_bytes()).is_err() {
            return false;
        }
    }
    let pool_version = root
        .join("current")
        .join(pool)
        .join("current")
        .join("VERSION");
    if !is_regular(&pool_version) {
        let text = format!(
            "namespaceID={}\ncTime={}\nlayoutVersion=-57\nblockpoolID={pool}\n",
            adoption.namespace_id, adoption.ctime
        );
        if replace_exclusive(&pool_version, text.as_bytes()).is_err() {
            return false;
        }
    }
    true
}

fn read_dnid(root: &Path) -> Option<(String, String)> {
    let path = root.join("dnid");
    let info = fs::symlink_metadata(&path).ok()?;
    if !info.file_type().is_file() || info.len() > 4096 {
        return None;
    }
    let text = fs::read_to_string(&path).ok()?;
    let mut lines = text.lines();
    let dn = lines.next().unwrap_or("").trim();
    let storage = lines.next().unwrap_or("").trim();
    if dn.is_empty() || storage.is_empty() {
        None
    } else {
        Some((dn.to_string(), storage.to_string()))
    }
}

fn stamp_untagged_locked(path: &Path, pool: &str) -> bool {
    let Some(mut side) = read_sidecar(path) else {
        return false;
    };
    if !side.block_pool_id.is_empty() {
        return false;
    }
    let block_id = path
        .file_stem()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    tracing::warn!(
        block_id,
        pool,
        path = %path.display(),
        "native sidecar has no block pool; adopting it"
    );
    side.block_pool_id = pool.to_string();
    // `write_sidecar` replaces the file through a temp file, fsync, and rename.
    if write_sidecar(path, &side).is_err() {
        tracing::warn!(path = %path.display(), "could not record the adopted block pool");
        return false;
    }
    true
}

fn replace_exclusive(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = path.parent().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "sidecar path has no directory")
    })?;
    let name = path.file_name().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "sidecar path has no file name")
    })?;
    ensure_real_directory(parent)?;
    let dir = open(
        parent,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW,
        Mode::empty(),
    )
    .map_err(io::Error::from)?;
    let tmp_name = format!(
        ".{}.{}.{}.tmp",
        name.to_string_lossy(),
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or(0)
    );
    let file = openat(
        &dir,
        tmp_name.as_str(),
        OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW,
        Mode::from_raw_mode(0o644),
    )
    .map_err(io::Error::from)?;
    let mut file = File::from(file);
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    if let Err(err) = rustix::fs::renameat(&dir, tmp_name.as_str(), &dir, name) {
        let _ = rustix::fs::unlinkat(&dir, tmp_name.as_str(), rustix::fs::AtFlags::empty());
        return Err(io::Error::from(err));
    }
    Ok(())
}

fn is_real_dir(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .map(|meta| meta.file_type().is_dir())
        .unwrap_or(false)
}

fn load_native(root: &Path, block_id: u64) -> Option<StoredReplica> {
    load_native_sidecar(root, block_id).map(|(replica, _)| replica)
}

/// Same lookup as [`locate_native`], and the sidecar decoded for that replica.
#[cfg_attr(not(test), allow(dead_code))]
pub fn locate_native_sidecar(root: &Path, block_id: u64) -> Option<(StoredReplica, Sidecar)> {
    load_native_sidecar(root, block_id)
}

/// Read-path lookup: decode the `.chk` sidecar and require the data file to
/// cover `side.len` with the checksum count that length implies.
///
/// Client `OP_READ_BLOCK` uses this so a 128 MiB replica is not re-hashed
/// before byte 0 is sent. Startup scan, RBW recovery, and integrity repair
/// still go through [`matching_prefix`].
pub fn locate_native_sidecar_for_read(
    root: &Path,
    block_id: u64,
) -> Option<(StoredReplica, Sidecar)> {
    load_native_sidecar_with(root, block_id, false)
}

fn load_native_sidecar(root: &Path, block_id: u64) -> Option<(StoredReplica, Sidecar)> {
    load_native_sidecar_with(root, block_id, true)
}

fn load_native_sidecar_with(
    root: &Path,
    block_id: u64,
    verify_bytes: bool,
) -> Option<(StoredReplica, Sidecar)> {
    finish_split_finalize(root, block_id);
    let mut found = Vec::new();
    consider_pair(
        root,
        block_id,
        &root.join("blocks").join(block_id.to_string()),
        &root.join("blocks").join(format!("{block_id}.chk")),
        ReplicaState::Finalized,
        verify_bytes,
        &mut found,
    );
    consider_pair(
        root,
        block_id,
        &root.join("rbw").join(block_id.to_string()),
        &root.join("rbw").join(format!("{block_id}.chk")),
        ReplicaState::Rbw,
        verify_bytes,
        &mut found,
    );
    // Append finalize renames the data first. The new checksum can still be
    // in rbw while the previous checksum is still in blocks.
    let blocks_data = root.join("blocks").join(block_id.to_string());
    let blocks_meta = root.join("blocks").join(format!("{block_id}.chk"));
    let rbw_data = root.join("rbw").join(block_id.to_string());
    let rbw_meta = root.join("rbw").join(format!("{block_id}.chk"));
    if !is_regular(&rbw_data) && is_regular(&rbw_meta) {
        consider_pair(
            root,
            block_id,
            &blocks_data,
            &rbw_meta,
            ReplicaState::Finalized,
            verify_bytes,
            &mut found,
        );
    }
    // Append reopen renames the finalized data into rbw/ while leaving
    // blocks/<id>.chk intact until finalize. If the DataNode crashes before
    // rbw/<id>.chk is written or flushed, recover the RBW data with blocks/<id>.chk.
    if !is_regular(&blocks_data) && is_regular(&rbw_data) && is_regular(&blocks_meta) {
        consider_pair(
            root,
            block_id,
            &rbw_data,
            &blocks_meta,
            ReplicaState::Rbw,
            verify_bytes,
            &mut found,
        );
    }
    found.into_iter().max_by_key(|(replica, _)| {
        (
            replica.generation,
            replica.length,
            matches!(replica.state, ReplicaState::Finalized),
        )
    })
}

fn consider_pair(
    _root: &Path,
    block_id: u64,
    data: &Path,
    meta: &Path,
    state: ReplicaState,
    verify_bytes: bool,
    found: &mut Vec<(StoredReplica, Sidecar)>,
) {
    if !is_regular(data) || !is_regular(meta) {
        return;
    }
    let Some(mut side) = read_sidecar(meta) else {
        return;
    };
    let Some(file_len) = regular_len(data) else {
        return;
    };
    let verified = if verify_bytes {
        let claimed = file_len.min(side.len);
        if file_len < side.len {
            // The data file is shorter than the sidecar describes: an in-place
            // truncate crashed after set_len and before the sidecar rewrite
            // (older builds wrote the sidecar last). The bytes on disk are the
            // truncated prefix, so rebuild the sidecar from them, including the
            // partial final chunk, instead of cutting back to the last chunk
            // whose stale full-chunk CRC still matches.
            let Ok(file) = open_read_nofollow(data) else {
                return;
            };
            let Ok(crcs) = checksum::checksum_reader(file, side.kind, side.bpc) else {
                return;
            };
            side.len = file_len;
            side.crcs = crcs;
            if write_sidecar(meta, &side).is_err() {
                return;
            }
            file_len
        } else {
            let Some(verified) = matching_prefix(data, &side, claimed) else {
                return;
            };
            if verified < side.len {
                let Some(octets) = checksum_octets(side.kind, side.bpc, verified) else {
                    return;
                };
                side.len = verified;
                side.crcs.truncate(octets);
                if write_sidecar(meta, &side).is_err() {
                    return;
                }
            }
            verified
        }
    } else {
        if file_len < side.len {
            return;
        }
        let Some(expected) = checksum_octets(side.kind, side.bpc, side.len) else {
            return;
        };
        if side.crcs.len() != expected {
            return;
        }
        side.len
    };
    found.push((
        StoredReplica {
            block_id,
            generation: side.generation,
            length: verified,
            state,
            block_pool_id: side.block_pool_id.clone(),
            data: data.to_path_buf(),
            meta: meta.to_path_buf(),
        },
        side,
    ));
}

fn read_prefix(path: &Path, len: u64) -> Option<Vec<u8>> {
    let n = usize::try_from(len).ok()?;
    let file = open_read_nofollow(path).ok()?;
    let mut buf = vec![0u8; n];
    if n > 0 {
        file.take(len).read_exact(&mut buf).ok()?;
    }
    Some(buf)
}

fn matching_prefix(path: &Path, side: &Sidecar, limit: u64) -> Option<u64> {
    if side.kind == ChecksumKind::Null {
        return side.crcs.is_empty().then_some(limit.min(side.len));
    }
    if limit == 0 {
        return Some(0);
    }
    let bpc = usize::try_from(side.bpc.max(1)).unwrap_or(usize::MAX);
    let file = open_read_nofollow(path).ok()?;
    let mut limited = file.take(limit);
    let mut buf = vec![0u8; bpc];
    let mut matched = 0u64;
    let mut crc_at = 0usize;
    loop {
        let n = read_up_to(&mut limited, &mut buf).ok()?;
        if n == 0 {
            break;
        }
        let got = checksum::checksum_bytes(side.kind, side.bpc, &buf[..n]);
        let end = crc_at.saturating_add(got.len());
        if side.crcs.get(crc_at..end) != Some(got.as_slice()) {
            break;
        }
        matched = matched.saturating_add(u64::try_from(n).unwrap_or(0));
        crc_at = end;
        if n < buf.len() {
            break;
        }
    }
    (matched > 0).then_some(matched)
}

fn read_up_to(reader: &mut impl Read, buf: &mut [u8]) -> io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(filled)
}

/// Data already renamed into `blocks/` and the checksum still in `rbw/`.
///
/// An append replaces `blocks/<id>` before `blocks/<id>.chk`. The previous
/// checksum is still there, and the generation that matches the new bytes is
/// `rbw/<id>.chk`. That checksum is moved only when it fully matches the
/// data and is newer than the checksum it would replace.
fn finish_split_finalize(root: &Path, block_id: u64) {
    let rbw_meta = root.join("rbw").join(format!("{block_id}.chk"));
    // The common finalized replica has no `rbw/<id>.chk`. Skip the rest of
    // the split-finalize stats when that file is absent.
    if !is_regular(&rbw_meta) {
        return;
    }
    let rbw_data = root.join("rbw").join(block_id.to_string());
    if is_regular(&rbw_data) {
        return;
    }
    let data = root.join("blocks").join(block_id.to_string());
    let final_meta = root.join("blocks").join(format!("{block_id}.chk"));
    if !is_regular(&data) {
        return;
    }
    let Some(side) = read_sidecar(&rbw_meta) else {
        return;
    };
    let Some(file_len) = regular_len(&data) else {
        return;
    };
    if file_len < side.len || matching_prefix(&data, &side, side.len) != Some(side.len) {
        return;
    }
    if is_regular(&final_meta) {
        if let Some(old) = read_sidecar(&final_meta) {
            if old.generation >= side.generation {
                return;
            }
        }
    }
    let _ = fs::rename(&rbw_meta, &final_meta);
}

fn native_hard_link_count(path: &Path) -> u64 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        fs::metadata(path).map(|m| m.nlink()).unwrap_or(1)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        1
    }
}

fn shrink_replica(
    record: &StoredReplica,
    new_length: u64,
    new_generation: u64,
) -> Result<(), HdfsError> {
    let side = read_sidecar(&record.meta).ok_or_else(|| {
        HdfsError::Protocol(format!("replica {} meta is missing", record.block_id))
    })?;
    let mut reservation = if native_hard_link_count(&record.data) > 1 {
        let root = record
            .data
            .parent()
            .and_then(Path::parent)
            .unwrap_or(Path::new("."));
        Some(
            crate::disk_space::reserve_copy(record.block_id, new_length, root, true)
                .map_err(|err| HdfsError::Protocol(err.to_string()))?,
        )
    } else {
        None
    };
    let prefix = open_read_nofollow(&record.data)
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", record.data.display())))?
        .take(new_length);
    let crcs = checksum::checksum_reader(prefix, side.kind, side.bpc)
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", record.data.display())))?;
    write_sidecar(
        &record.meta,
        &Sidecar {
            generation: new_generation,
            kind: side.kind,
            bpc: side.bpc,
            len: new_length,
            crcs,
            crc_base: 0,
            block_pool_id: side.block_pool_id,
        },
    )
    .map_err(|err| HdfsError::Protocol(format!("{}: {err}", record.meta.display())))?;
    native_crash_point("native_inplace_after_sidecar")?;
    if native_hard_link_count(&record.data) > 1 {
        let tmp = record.data.with_extension("trunc.tmp");
        {
            let mut reader = open_read_nofollow(&record.data)
                .map_err(|err| HdfsError::Protocol(format!("{}: {err}", record.data.display())))?
                .take(new_length);
            let mut out = open_write_nofollow(&tmp, true, true)
                .map_err(|err| HdfsError::Protocol(format!("{}: {err}", tmp.display())))?;
            let copied = io::copy(&mut reader, &mut out)
                .map_err(|err| HdfsError::Protocol(format!("{}: {err}", tmp.display())))?;
            if copied != new_length {
                let _ = fs::remove_file(&tmp);
                return Err(HdfsError::Protocol(format!(
                    "short copy from {}: expected {new_length} bytes, got {copied}",
                    record.data.display()
                )));
            }
            out.sync_all()
                .map_err(|err| HdfsError::Protocol(format!("{}: {err}", tmp.display())))?;
        }
        native_crash_point("native_inplace_hardlink_after_tmp_write")?;
        fs::rename(&tmp, &record.data).map_err(|err| {
            let _ = fs::remove_file(&tmp);
            HdfsError::Protocol(format!("{}: {err}", record.data.display()))
        })?;
        if let Some(reservation) = reservation.as_mut() {
            reservation.copied(&record.data, new_length);
        }
        native_crash_point("native_inplace_hardlink_after_rename")?;
    } else {
        let file = open_write_nofollow(&record.data, false, false)
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", record.data.display())))?;
        file.set_len(new_length)
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", record.data.display())))?;
        file.sync_all()
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", record.data.display())))?;
        native_crash_point("native_inplace_after_set_len")?;
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    static NATIVE_CRASH_POINT: std::cell::RefCell<Option<&'static str>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn native_crash_point(name: &'static str) -> Result<(), HdfsError> {
    let hit = NATIVE_CRASH_POINT.with(|slot| {
        if *slot.borrow() == Some(name) {
            *slot.borrow_mut() = None;
            true
        } else {
            false
        }
    });
    if hit {
        return Err(HdfsError::Protocol(format!("injected crash at {name}")));
    }
    Ok(())
}

#[cfg(not(test))]
#[inline]
fn native_crash_point(_name: &'static str) -> Result<(), HdfsError> {
    Ok(())
}

fn restamp_replica(record: &StoredReplica, new_generation: u64) -> Result<(), HdfsError> {
    let mut side = read_sidecar(&record.meta).ok_or_else(|| {
        HdfsError::Protocol(format!("replica {} meta is missing", record.block_id))
    })?;
    let octets = checksum_octets(side.kind, side.bpc, record.length).ok_or_else(|| {
        HdfsError::Protocol(format!(
            "replica {} checksums do not match its length",
            record.block_id
        ))
    })?;
    if side.len != record.length || side.crcs.len() != octets {
        let reread = open_read_nofollow(&record.data)
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", record.data.display())))?;
        side.crcs = checksum::checksum_reader(reread, side.kind, side.bpc)
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", record.data.display())))?;
    }
    side.generation = new_generation;
    side.len = record.length;
    write_sidecar(&record.meta, &side)
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", record.meta.display())))?;
    Ok(())
}

fn promote_native(root: &Path, block_id: u64, record_meta: &Path) -> Result<(), HdfsError> {
    ensure_real_directory(&root.join("blocks")).map_err(|err| {
        HdfsError::Protocol(format!(
            "cannot create {}: {err}",
            root.join("blocks").display()
        ))
    })?;
    let data_src = root.join("rbw").join(block_id.to_string());
    let meta_src = root.join("rbw").join(format!("{block_id}.chk"));
    let data_dst = root.join("blocks").join(block_id.to_string());
    let meta_dst = root.join("blocks").join(format!("{block_id}.chk"));
    if is_regular(&data_src) {
        fs::rename(&data_src, &data_dst).map_err(|err| {
            HdfsError::Protocol(format!(
                "cannot move {} to {}: {err}",
                data_src.display(),
                data_dst.display()
            ))
        })?;
    }
    if record_meta == meta_dst {
        // Split-reopen recovery already updated blocks/<id>.chk in place; drop
        // any stale/truncated rbw/<id>.chk rather than overwriting it.
        if is_regular(&meta_src) {
            let _ = fs::remove_file(&meta_src);
        }
    } else if is_regular(&meta_src) {
        if let Err(err) = fs::rename(&meta_src, &meta_dst) {
            if is_regular(&data_dst) && !is_regular(&data_src) {
                let _ = fs::rename(&data_dst, &data_src);
            }
            return Err(HdfsError::Protocol(format!(
                "cannot move {} to {}: {err}",
                meta_src.display(),
                meta_dst.display()
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn wait_active_ibr_flushed_unblocks_on_flush_or_demotion() {
        let dir = std::env::temp_dir().join(format!("hdfs-dn-ibr-wait-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let replicas = ReplicaSet::new(crate::storage::BlockStorage::open(
            dir.to_str().unwrap(),
            "crc32c",
        ));
        let _rx = replicas.register_actor("nn1:8020");
        let seq1 = replicas.publish(super::BlockEvent {
            block_id: 1,
            generation: 1001,
            num_bytes: 16,
            change: super::BlockChange::Received,
            block_pool_id: "BP-1".into(),
        });
        assert!(replicas.wait_active_ibr_flushed(seq1, std::time::Duration::from_millis(50)));

        replicas.note_actor_role("nn1:8020", true);
        let seq2 = replicas.publish(super::BlockEvent {
            block_id: 2,
            generation: 1002,
            num_bytes: 16,
            change: super::BlockChange::Received,
            block_pool_id: "BP-1".into(),
        });
        let bg = replicas.clone();
        let handle = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(10));
            let (_ev, taken_seq) = bg.take_with_seq("nn1:8020");
            bg.note_ibr_flushed("nn1:8020", taken_seq);
        });
        assert!(replicas.wait_active_ibr_flushed(seq2, std::time::Duration::from_millis(500)));
        handle.join().unwrap();

        let seq3 = replicas.publish(super::BlockEvent {
            block_id: 3,
            generation: 1003,
            num_bytes: 16,
            change: super::BlockChange::Received,
            block_pool_id: "BP-1".into(),
        });
        let bg2 = replicas.clone();
        let handle2 = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(10));
            bg2.note_actor_role("nn1:8020", false);
        });
        assert!(replicas.wait_active_ibr_flushed(seq3, std::time::Duration::from_millis(500)));
        handle2.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&dir);
    }

    mod usage_tests {
        include!("replica_usage_tests.rs");
    }
    use std::collections::BTreeMap;
    use std::net::TcpListener;
    use std::os::unix::fs::MetadataExt;
    use std::thread;

    use super::{
        locate_native_sidecar, locate_native_sidecar_for_read, publish_live_rbw, read_sidecar,
        write_sidecar, LiveRbwUpdate, RbwMeta, RbwMetaOpen, ReplicaSet, Sidecar,
    };
    use crate::checksum::{checksum_bytes, ChecksumKind, ChunkChecksum};
    use crate::data_xceiver::remote_matches_reader;
    use crate::data_xceiver::{client_write_block, handle_connection, TransferNode};
    use crate::java_layout::ReplicaState;
    use crate::messages::Registration;
    use crate::metrics::DnMetrics;
    use crate::nn_blocks::{adopt_known, peers_elsewhere, BlockSight, SelfDataNode};
    use crate::storage::BlockStorage;

    /// Same startup `runtime::serve` uses: prepare the data directory, then
    /// build the replica set that the block report is taken from.
    fn start_datanode(dir: &std::path::Path) -> ReplicaSet {
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        ReplicaSet::new(storage)
    }

    fn nn_lookup(entries: &[(u64, u64, u64)]) -> BTreeMap<u64, super::NnBlock> {
        entries
            .iter()
            .map(|(id, generation, length)| {
                (
                    *id,
                    super::NnBlock {
                        generation: *generation,
                        length: *length,
                        peer: super::PeerReplica::None,
                    },
                )
            })
            .collect()
    }

    fn volume_adoption(pool: &str) -> super::NativeAdoption {
        super::NativeAdoption {
            handshake_pool: pool.into(),
            cluster_id: "CID-example".into(),
            namespace_id: 1,
            ctime: 9,
        }
    }

    fn write_untagged(dir: &std::path::Path, folder: &str, id: u64, generation: u64, bytes: &[u8]) {
        write_native(dir, folder, id, generation, bytes, "");
        let meta = dir.join(folder).join(format!("{id}.chk"));
        let text = std::fs::read_to_string(&meta).unwrap();
        std::fs::write(
            &meta,
            text.lines()
                .filter(|line| !line.starts_with("pool="))
                .collect::<Vec<_>>()
                .join("\n")
                + "\n",
        )
        .unwrap();
    }

    fn write_native(
        dir: &std::path::Path,
        folder: &str,
        id: u64,
        generation: u64,
        bytes: &[u8],
        pool: &str,
    ) {
        let data = dir.join(folder).join(id.to_string());
        fs_create(&data, bytes);
        write_sidecar(
            &dir.join(folder).join(format!("{id}.chk")),
            &Sidecar {
                generation,
                kind: ChecksumKind::Crc32c,
                bpc: 512,
                len: bytes.len() as u64,
                crcs: checksum_bytes(ChecksumKind::Crc32c, 512, bytes),
                crc_base: 0,
                block_pool_id: pool.to_string(),
            },
        )
        .unwrap();
    }

    fn fs_create(path: &std::path::Path, bytes: &[u8]) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(path, bytes).unwrap();
    }

    fn file_bytes(root: &std::path::Path) -> BTreeMap<String, Vec<u8>> {
        let mut out = BTreeMap::new();
        walk(root, root, &mut out);
        out
    }

    fn walk(root: &std::path::Path, dir: &std::path::Path, out: &mut BTreeMap<String, Vec<u8>>) {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(root, &path, out);
                continue;
            }
            let rel = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .to_string();
            out.insert(rel, std::fs::read(&path).unwrap());
        }
    }

    #[test]
    fn rbw_replicas_survive_datanode_restart() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-rbw-restart-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let replicas = [
            (11u64, 1001u64, &b"rbw-alpha"[..]),
            (12, 1002, &b"rbw-bravo-bytes"[..]),
            (13, 1003, &b"rbw-charlie"[..]),
        ];
        for (id, generation, bytes) in replicas {
            write_native(&dir, "rbw", id, generation, bytes, "BP-native");
        }
        write_native(&dir, "blocks", 21, 2001, b"finalized-keep", "BP-native");
        write_native(&dir, "rbw", 31, 3001, b"unscoped", "");
        fs_create(&dir.join("rbw").join("not-a-block"), b"leave-this");
        let before = file_bytes(&dir);

        let first = start_datanode(&dir);
        assert_reported(&first, &replicas);
        assert_eq!(file_bytes(&dir), before);
        drop(first);

        let second = start_datanode(&dir);
        assert_reported(&second, &replicas);
        assert_eq!(file_bytes(&dir), before);
        drop(second);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn assert_reported(replicas: &ReplicaSet, rbw: &[(u64, u64, &[u8])]) {
        let report = replicas.block_report();
        assert_eq!(report.len(), rbw.len() + 1);
        for (id, generation, bytes) in rbw {
            let found = report.iter().find(|block| block.block_id == *id).unwrap();
            assert_eq!(found.len, bytes.len() as u64);
            assert_eq!(found.generation, *generation);
            assert_eq!(found.state, ReplicaState::Rbw as u64);
            let data = replicas.storage().rbw_file(*id).unwrap();
            assert_eq!(std::fs::read(&data).unwrap(), *bytes);
            assert!(replicas.storage().rbw_sidecar(*id).unwrap().is_file());
        }
        let finalized = report.iter().find(|block| block.block_id == 21).unwrap();
        assert_eq!(finalized.len, b"finalized-keep".len() as u64);
        assert_eq!(finalized.generation, 2001);
        assert_eq!(finalized.state, ReplicaState::Finalized as u64);
        assert_eq!(
            std::fs::read(replicas.storage().block_file(21).unwrap()).unwrap(),
            b"finalized-keep"
        );
        assert!(report.iter().all(|block| block.block_id != 31));
        assert_eq!(
            std::fs::read(replicas.storage().rbw_file(31).unwrap()).unwrap(),
            b"unscoped"
        );
        let located = replicas.storage().locate(11).unwrap();
        assert_eq!(located.generation, 1001);
        assert_eq!(located.block_pool_id, "BP-native");
    }

    #[test]
    fn newer_rbw_is_reported_ahead_of_an_older_finalized_copy() {
        let dir = scratch("newer-rbw");
        write_native(&dir, "blocks", 7, 100, b"old-final", "BP-native");
        write_native(&dir, "rbw", 7, 101, b"new-append", "BP-native");
        let before_final = std::fs::read(dir.join("blocks").join("7")).unwrap();
        let before_rbw = std::fs::read(dir.join("rbw").join("7")).unwrap();
        let started = start_datanode(&dir);
        let report = started.block_report();
        let found = report.iter().find(|block| block.block_id == 7).unwrap();
        assert_eq!(found.generation, 101);
        assert_eq!(found.len, b"new-append".len() as u64);
        assert_eq!(found.state, ReplicaState::Rbw as u64);
        assert_eq!(report.iter().filter(|block| block.block_id == 7).count(), 1);
        let located = started.storage().locate(7).unwrap();
        assert_eq!(located.generation, 101);
        assert_eq!(std::fs::read(&located.data).unwrap(), b"new-append");
        assert_eq!(
            std::fs::read(dir.join("blocks").join("7")).unwrap(),
            before_final
        );
        assert_eq!(
            std::fs::read(dir.join("rbw").join("7")).unwrap(),
            before_rbw
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_shortened_data_file_is_not_advertised_past_its_bytes() {
        let dir = scratch("short-file");
        let bytes = vec![0x5au8; 8192];
        write_native(&dir, "rbw", 8, 50, &bytes, "BP-native");
        let data = dir.join("rbw").join("8");
        let file = std::fs::OpenOptions::new().write(true).open(&data).unwrap();
        file.set_len(4096).unwrap();
        let started = start_datanode(&dir);
        let found = started
            .block_report()
            .into_iter()
            .find(|block| block.block_id == 8)
            .unwrap();
        assert_eq!(found.len, 4096);
        assert_eq!(found.generation, 50);
        let located = started.storage().locate(8).unwrap();
        assert_eq!(located.length, 4096);
        assert_eq!(std::fs::metadata(&data).unwrap().len(), 4096);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_interrupted_finalize_is_still_reported() {
        let dir = scratch("split-finalize");
        let bytes = b"complete-block";
        std::fs::create_dir_all(dir.join("blocks")).unwrap();
        std::fs::create_dir_all(dir.join("rbw")).unwrap();
        std::fs::write(dir.join("blocks").join("42"), bytes).unwrap();
        write_sidecar(
            &dir.join("rbw").join("42.chk"),
            &Sidecar {
                generation: 77,
                kind: ChecksumKind::Crc32c,
                bpc: 512,
                len: bytes.len() as u64,
                crcs: checksum_bytes(ChecksumKind::Crc32c, 512, bytes),
                crc_base: 0,
                block_pool_id: "BP-native".into(),
            },
        )
        .unwrap();
        let started = start_datanode(&dir);
        let found = started
            .block_report()
            .into_iter()
            .find(|block| block.block_id == 42)
            .unwrap();
        assert_eq!(found.generation, 77);
        assert_eq!(found.len, bytes.len() as u64);
        assert_eq!(std::fs::read(dir.join("blocks").join("42")).unwrap(), bytes);
        let located = started.storage().locate(42).unwrap();
        assert_eq!(located.generation, 77);
        assert!(located.meta.ends_with("42.chk"));
        assert_eq!(std::fs::read(&located.data).unwrap(), bytes);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_interrupted_append_finalize_keeps_the_newer_generation() {
        let dir = scratch("append-split");
        let old = b"old-finalized";
        let newer = b"generation-101-appended";
        write_native(&dir, "blocks", 42, 100, old, "BP-native");
        std::fs::write(dir.join("blocks").join("42"), newer).unwrap();
        write_sidecar(
            &dir.join("rbw").join("42.chk"),
            &Sidecar {
                generation: 101,
                kind: ChecksumKind::Crc32c,
                bpc: 512,
                len: newer.len() as u64,
                crcs: checksum_bytes(ChecksumKind::Crc32c, 512, newer),
                crc_base: 0,
                block_pool_id: "BP-native".into(),
            },
        )
        .unwrap();
        let started = start_datanode(&dir);
        let found = started
            .block_report()
            .into_iter()
            .find(|block| block.block_id == 42)
            .unwrap();
        assert_eq!(found.generation, 101);
        assert_eq!(found.len, newer.len() as u64);
        assert_eq!(std::fs::read(dir.join("blocks").join("42")).unwrap(), newer);
        let located = started.storage().locate(42).unwrap();
        assert_eq!(located.generation, 101);
        assert_eq!(located.length, newer.len() as u64);
        assert_eq!(super::read_sidecar(&located.meta).unwrap().generation, 101);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_numeric_rbw_symlink_is_not_opened() {
        let dir = scratch("symlink");
        let target = dir.join("java-block");
        std::fs::write(&target, b"java-bytes-must-stay").unwrap();
        std::fs::create_dir_all(dir.join("rbw")).unwrap();
        std::os::unix::fs::symlink(&target, dir.join("rbw").join("4")).unwrap();
        let started = start_datanode(&dir);
        assert!(started
            .block_report()
            .iter()
            .all(|block| block.block_id != 4));
        let opened = super::open_write_nofollow(&dir.join("rbw").join("4"), true, true);
        assert!(opened.is_err());
        assert_eq!(std::fs::read(&target).unwrap(), b"java-bytes-must-stay");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_oversized_sidecar_is_not_loaded() {
        let dir = scratch("huge-sidecar");
        std::fs::create_dir_all(dir.join("rbw")).unwrap();
        std::fs::write(dir.join("rbw").join("9"), b"tiny").unwrap();
        let meta = dir.join("rbw").join("9.chk");
        std::fs::write(
            &meta,
            b"gen=1\nchecksum=CRC32C\nbpc=512\nlen=4\npool=BP-native\ncrcs=\n",
        )
        .unwrap();
        let file = std::fs::OpenOptions::new().write(true).open(&meta).unwrap();
        file.set_len(super::MAX_NATIVE_SIDECAR + 1).unwrap();
        let started = start_datanode(&dir);
        assert!(started
            .block_report()
            .iter()
            .all(|block| block.block_id != 9));
        assert!(super::read_sidecar(&meta).is_none());
        assert_eq!(std::fs::read(dir.join("rbw").join("9")).unwrap(), b"tiny");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn recovery_reports_the_same_positive_stamp_it_serves() {
        let dir = scratch("recover");
        let bytes = b"kept-bytes";
        write_native(&dir, "rbw", 15, 1001, bytes, "BP-native");
        let started = start_datanode(&dir);
        let reported = started
            .block_report()
            .into_iter()
            .find(|block| block.block_id == 15)
            .unwrap();
        assert_eq!(reported.generation, 1001);
        assert_eq!(reported.len, bytes.len() as u64);
        let located = started.storage().locate(15).unwrap();
        assert_eq!(located.generation, reported.generation);
        assert_eq!(located.length, reported.len);
        let recovered = started
            .storage()
            .recover_open_replica(15, 1005, bytes.len() as u64)
            .unwrap();
        assert_eq!(recovered.generation, 1005);
        assert_eq!(recovered.length, bytes.len() as u64);
        assert_eq!(recovered.state, ReplicaState::Finalized);
        assert_eq!(std::fs::read(&recovered.data).unwrap(), bytes);
        let again = started.storage().locate(15).unwrap();
        assert_eq!(again.generation, 1005);
        assert_eq!(again.length, bytes.len() as u64);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_sidecar_with_no_pool_line_is_adopted_and_reported() {
        let dir = scratch("no-pool-line");
        let bytes = b"metrics-jsonl";
        let data = dir.join("blocks").join("1073742032");
        fs_create(&data, bytes);
        let meta = dir.join("blocks").join("1073742032.chk");
        write_sidecar(
            &meta,
            &Sidecar {
                generation: 1796284080,
                kind: ChecksumKind::Crc32c,
                bpc: 512,
                len: bytes.len() as u64,
                crcs: checksum_bytes(ChecksumKind::Crc32c, 512, bytes),
                crc_base: 0,
                block_pool_id: String::new(),
            },
        )
        .unwrap();
        let with_pool_line = std::fs::read_to_string(&meta).unwrap();
        let without_pool_line = with_pool_line
            .lines()
            .filter(|line| !line.starts_with("pool="))
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        assert!(!without_pool_line.contains("pool="));
        std::fs::write(&meta, &without_pool_line).unwrap();
        let orphan = dir.join("rbw").join("1073742510");
        fs_create(&orphan, b"no-sidecar");
        let data_before = std::fs::read(&data).unwrap();
        let pool = "BP-100-192.0.2.10-1000";
        std::fs::write(dir.join("dnid"), "dn-nodea\nds-nodea\n").unwrap();
        write_native(&dir, "blocks", 99, 1, b"known-pool", pool);

        let started = start_datanode(&dir);
        assert!(started
            .block_report()
            .iter()
            .all(|block| block.block_id != 1_073_742_032));
        let adoption = super::NativeAdoption {
            handshake_pool: pool.into(),
            cluster_id: "CID-example".into(),
            namespace_id: 1,
            ctime: 9,
        };
        let wrong = super::NativeAdoption {
            handshake_pool: "BP-other".into(),
            cluster_id: "CID-example".into(),
            namespace_id: 1,
            ctime: 9,
        };
        let untagged_before = std::fs::read(&meta).unwrap();
        let known_before = std::fs::read(dir.join("blocks").join("99.chk")).unwrap();
        let mut known = nn_lookup(&[(1_073_742_032, 1_796_284_080, bytes.len() as u64)]);
        assert_eq!(started.adopt_native_pool(&wrong, &mut known), 0);
        assert_eq!(std::fs::read(&meta).unwrap(), untagged_before);
        assert_eq!(
            std::fs::read(dir.join("blocks").join("99.chk")).unwrap(),
            known_before
        );
        assert!(!std::fs::read_to_string(&meta).unwrap().contains("pool="));
        assert_eq!(started.adopt_native_pool(&adoption, &mut known), 1);
        let adopted = super::read_sidecar(&meta).unwrap();
        assert_eq!(adopted.block_pool_id, pool);
        assert_eq!(adopted.generation, 1_796_284_080);
        assert_eq!(adopted.len, bytes.len() as u64);
        assert_eq!(std::fs::read(&data).unwrap(), data_before);
        assert_eq!(data, started.storage().block_file(1_073_742_032).unwrap());
        let (outer, inner) = crate::java_layout::subdir_indexes(1_073_742_032, -57).unwrap();
        let linked = dir
            .join("current")
            .join(pool)
            .join("current")
            .join("finalized")
            .join(format!("subdir{outer}"))
            .join(format!("subdir{inner}"))
            .join("blk_1073742032");
        assert!(linked.is_file());
        assert_eq!(
            std::fs::metadata(&data).unwrap().ino(),
            std::fs::metadata(&linked).unwrap().ino()
        );
        assert!(dir
            .join("current")
            .join(pool)
            .join("current")
            .join("VERSION")
            .is_file());
        let found = started
            .block_report()
            .into_iter()
            .find(|block| block.block_id == 1_073_742_032)
            .unwrap();
        assert_eq!(found.block_pool_id, pool);
        assert_eq!(found.generation, 1_796_284_080);
        assert_eq!(found.len, bytes.len() as u64);
        assert!(started
            .namenode_block_report()
            .iter()
            .any(|block| block.block_id == 1_073_742_032));
        assert_eq!(std::fs::read(&orphan).unwrap(), b"no-sidecar");
        assert!(!dir.join("rbw").join("1073742510.chk").exists());
        assert_eq!(started.adopt_native_pool(&adoption, &mut known), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_failed_java_link_is_not_reported_and_the_numeric_file_stays() {
        let dir = scratch("link-fails");
        let bytes = b"keep-numeric";
        write_native(&dir, "blocks", 42, 8, bytes, "BP-native");
        let data = dir.join("blocks").join("42");
        let (outer, inner) = crate::java_layout::subdir_indexes(42, -57).unwrap();
        let blk = dir
            .join("current")
            .join("BP-native")
            .join("current")
            .join("finalized")
            .join(format!("subdir{outer}"))
            .join(format!("subdir{inner}"))
            .join("blk_42");
        std::fs::create_dir_all(blk.parent().unwrap()).unwrap();
        std::fs::write(&blk, b"not-the-replica").unwrap();
        let started = start_datanode(&dir);
        let adoption = super::NativeAdoption {
            handshake_pool: "BP-native".into(),
            cluster_id: "CID".into(),
            namespace_id: 1,
            ctime: 1,
        };
        let mut known = nn_lookup(&[(42, 8, bytes.len() as u64)]);
        assert_eq!(started.adopt_native_pool(&adoption, &mut known), 0);
        assert_eq!(std::fs::read(&data).unwrap(), bytes);
        assert_eq!(data, started.storage().block_file(42).unwrap());
        assert!(started
            .namenode_block_report()
            .iter()
            .all(|block| block.block_id != 42));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_handshake_pool_alone_does_not_tag_untagged_sidecars() {
        let dir = scratch("handshake-only");
        write_native(&dir, "blocks", 7, 3, b"untagged", "");
        let meta = dir.join("blocks").join("7.chk");
        let text = std::fs::read_to_string(&meta).unwrap();
        std::fs::write(
            &meta,
            text.lines()
                .filter(|line| !line.starts_with("pool="))
                .collect::<Vec<_>>()
                .join("\n")
                + "\n",
        )
        .unwrap();
        let started = start_datanode(&dir);
        let adoption = super::NativeAdoption {
            handshake_pool: "BP-b".into(),
            cluster_id: "CID".into(),
            namespace_id: 1,
            ctime: 1,
        };
        let mut known = nn_lookup(&[(7, 3, b"untagged".len() as u64)]);
        assert_eq!(started.adopt_native_pool(&adoption, &mut known), 0);
        assert!(!std::fs::read_to_string(&meta).unwrap().contains("pool="));
        assert!(started
            .block_report()
            .iter()
            .all(|block| block.block_id != 7));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_second_pool_id_adopts_nothing() {
        let dir = scratch("two-pools");
        let pool = "BP-100-192.0.2.10-1000";
        write_native(&dir, "blocks", 1, 1, b"pool-a", pool);
        write_native(&dir, "blocks", 2, 1, b"pool-b", "BP-other");
        write_untagged(&dir, "blocks", 3, 5, b"untagged");
        let before = file_bytes(&dir);
        let started = start_datanode(&dir);
        let mut known = nn_lookup(&[(3, 5, b"untagged".len() as u64)]);
        assert_eq!(
            started.adopt_native_pool(&volume_adoption(pool), &mut known),
            0
        );
        assert_eq!(file_bytes(&dir), before);
        assert!(started
            .namenode_block_report()
            .iter()
            .all(|block| block.block_id != 3));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_handshake_mismatch_adopts_nothing() {
        let dir = scratch("pool-mismatch");
        let pool = "BP-100-192.0.2.10-1000";
        write_native(&dir, "blocks", 1, 1, b"known", pool);
        write_untagged(&dir, "blocks", 3, 5, b"untagged");
        let before = file_bytes(&dir);
        let started = start_datanode(&dir);
        let mut known = nn_lookup(&[
            (1, 1, b"known".len() as u64),
            (3, 5, b"untagged".len() as u64),
        ]);
        assert_eq!(
            started.adopt_native_pool(&volume_adoption("BP-other"), &mut known),
            0
        );
        assert_eq!(
            started.adopt_native_pool(&volume_adoption(""), &mut known),
            0
        );
        assert_eq!(file_bytes(&dir), before);
        assert!(started
            .namenode_block_report()
            .iter()
            .all(|block| block.block_id != 3));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_unknown_namenode_block_stays_hidden() {
        let dir = scratch("nn-unknown");
        let pool = "BP-100-192.0.2.10-1000";
        write_native(&dir, "blocks", 1, 1, b"known", pool);
        write_untagged(&dir, "blocks", 3, 5, b"untagged");
        std::fs::write(dir.join("dnid"), "dn-nodea\nds-nodea\n").unwrap();
        let untagged = std::fs::read(dir.join("blocks").join("3.chk")).unwrap();
        let data = std::fs::read(dir.join("blocks").join("3")).unwrap();
        let started = start_datanode(&dir);
        let mut known = nn_lookup(&[]);
        assert_eq!(
            started.adopt_native_pool(&volume_adoption(pool), &mut known),
            0
        );
        assert_eq!(
            std::fs::read(dir.join("blocks").join("3.chk")).unwrap(),
            untagged
        );
        assert_eq!(std::fs::read(dir.join("blocks").join("3")).unwrap(), data);
        assert!(started
            .namenode_block_report()
            .iter()
            .all(|block| block.block_id != 3));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_generation_mismatch_stays_hidden() {
        let dir = scratch("gen-mismatch");
        let pool = "BP-100-192.0.2.10-1000";
        let bytes = b"metrics";
        write_native(&dir, "blocks", 1, 1, b"known", pool);
        write_untagged(&dir, "blocks", 3, 5, bytes);
        let untagged = std::fs::read(dir.join("blocks").join("3.chk")).unwrap();
        let started = start_datanode(&dir);
        let mut known = nn_lookup(&[(3, 9, bytes.len() as u64)]);
        assert_eq!(
            started.adopt_native_pool(&volume_adoption(pool), &mut known),
            0
        );
        assert_eq!(
            std::fs::read(dir.join("blocks").join("3.chk")).unwrap(),
            untagged
        );
        assert_eq!(std::fs::read(dir.join("blocks").join("3")).unwrap(), bytes);
        assert!(started
            .namenode_block_report()
            .iter()
            .all(|block| block.block_id != 3));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_length_mismatch_stays_hidden() {
        let dir = scratch("len-mismatch");
        let pool = "BP-100-192.0.2.10-1000";
        let bytes = b"metrics";
        write_native(&dir, "blocks", 1, 1, b"known", pool);
        write_untagged(&dir, "blocks", 3, 5, bytes);
        let untagged = std::fs::read(dir.join("blocks").join("3.chk")).unwrap();
        let started = start_datanode(&dir);
        let mut known = nn_lookup(&[(3, 5, bytes.len() as u64 + 4)]);
        assert_eq!(
            started.adopt_native_pool(&volume_adoption(pool), &mut known),
            0
        );
        assert_eq!(
            std::fs::read(dir.join("blocks").join("3.chk")).unwrap(),
            untagged
        );
        assert_eq!(std::fs::read(dir.join("blocks").join("3")).unwrap(), bytes);
        assert!(started
            .namenode_block_report()
            .iter()
            .all(|block| block.block_id != 3));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_checksum_mismatch_stays_hidden_and_a_proven_replica_is_adopted() {
        let dir = scratch("checksum-mismatch");
        let pool = "BP-100-192.0.2.10-1000";
        write_native(&dir, "blocks", 1, 1, b"known", pool);
        let bad = b"metrics";
        write_untagged(&dir, "blocks", 3, 5, bad);
        let flipped = b"metriXs";
        std::fs::write(dir.join("blocks").join("3"), flipped).unwrap();
        let good = b"proven-replica";
        write_untagged(&dir, "blocks", 4, 8, good);
        std::fs::write(dir.join("dnid"), "dn-nodea\nds-nodea\n").unwrap();
        let bad_meta = std::fs::read(dir.join("blocks").join("3.chk")).unwrap();
        let started = start_datanode(&dir);
        let mut known = nn_lookup(&[(3, 5, bad.len() as u64), (4, 8, good.len() as u64)]);
        assert_eq!(
            started.adopt_native_pool(&volume_adoption(pool), &mut known),
            1
        );
        assert_eq!(
            std::fs::read(dir.join("blocks").join("3")).unwrap(),
            flipped
        );
        assert_eq!(
            std::fs::read(dir.join("blocks").join("3.chk")).unwrap(),
            bad_meta
        );
        assert!(!std::fs::read_to_string(dir.join("blocks").join("3.chk"))
            .unwrap()
            .contains(&format!("pool={pool}")));
        let adopted = super::read_sidecar(&dir.join("blocks").join("4.chk")).unwrap();
        assert_eq!(adopted.block_pool_id, pool);
        assert_eq!(std::fs::read(dir.join("blocks").join("4")).unwrap(), good);
        assert!(started
            .namenode_block_report()
            .iter()
            .any(|block| block.block_id == 4));
        assert!(started
            .namenode_block_report()
            .iter()
            .all(|block| block.block_id != 3));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_invalidate_of_a_freshly_adopted_replica_waits_for_the_next_report() {
        let dir = scratch("defer-invalidate");
        let pool = "BP-100-192.0.2.10-1000";
        let bytes = b"adopted-bytes";
        write_native(&dir, "blocks", 1, 1, b"known", pool);
        write_untagged(&dir, "blocks", 3, 5, bytes);
        std::fs::write(dir.join("dnid"), "dn-nodea\nds-nodea\n").unwrap();
        let started = start_datanode(&dir);
        let mut known = nn_lookup(&[(3, 5, bytes.len() as u64)]);
        assert_eq!(
            started.adopt_native_pool(&volume_adoption(pool), &mut known),
            1
        );
        started.note_block_report_sent();
        assert!(!started.invalidate(3));
        assert_eq!(std::fs::read(dir.join("blocks").join("3")).unwrap(), bytes);
        started.log_fresh_invalidate(3);
        assert_eq!(std::fs::read(dir.join("blocks").join("3")).unwrap(), bytes);
        started.note_block_report_sent();
        assert!(started.invalidate(3));
        assert!(!dir.join("blocks").join("3").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_copied_dnid_does_not_hide_the_live_replica() {
        let pool = "BP-100-192.0.2.10-1000";
        let mut remote = serve_block(1_073_742_825, 1001, pool, b"BBBB");
        remote.uuid = "copied-from-43".into();
        let me = SelfDataNode {
            ip: "192.0.2.42".into(),
            xfer_port: 9866,
            uuid: "copied-from-43".into(),
        };
        let peers = peers_elsewhere(&me, &[remote]);
        assert_eq!(peers.len(), 1);

        let dir = scratch("copied-dnid");
        write_native(&dir, "blocks", 1_073_742_826, 1, b"tagged", pool);
        let data = dir.join("blocks").join("1073741825");
        fs_create(&data, b"AAAA");
        let crcs = checksum_bytes(ChecksumKind::Crc32, 512, b"AAAA");
        let meta = dir.join("blocks").join("1073741825.chk");
        write_sidecar(
            &meta,
            &Sidecar {
                generation: 1001,
                kind: ChecksumKind::Crc32,
                bpc: 512,
                len: 4,
                crcs,
                crc_base: 0,
                block_pool_id: String::new(),
            },
        )
        .unwrap();
        let text = std::fs::read_to_string(&meta).unwrap();
        std::fs::write(
            &meta,
            text.lines()
                .filter(|line| !line.starts_with("pool="))
                .collect::<Vec<_>>()
                .join("\n")
                + "\n",
        )
        .unwrap();
        let sidecar_before = std::fs::read(&meta).unwrap();
        let mut local = std::fs::File::open(&data).unwrap();
        assert!(
            !remote_matches_reader(&mut local, pool, 1_073_742_825, 1001, 4, &peers[0]).unwrap()
        );
        let started = start_datanode(&dir);
        let mut known = BTreeMap::new();
        known.insert(
            1_073_742_825,
            super::NnBlock {
                generation: 1001,
                length: 4,
                peer: super::PeerReplica::Differs,
            },
        );
        assert_eq!(
            started.adopt_native_pool(&volume_adoption(pool), &mut known),
            0
        );
        assert_eq!(std::fs::read(&data).unwrap(), b"AAAA");
        assert_eq!(std::fs::read(&meta).unwrap(), sidecar_before);
        assert!(started
            .namenode_block_report()
            .iter()
            .all(|block| block.block_id != 1_073_742_825));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn low_memory_stops_the_pass_without_stopping_the_datanode() {
        let dir = scratch("low-mem");
        let pool = "BP-100-192.0.2.10-1000";
        write_native(&dir, "blocks", 1, 1, b"known", pool);
        write_untagged(&dir, "blocks", 3, 5, b"one");
        write_untagged(&dir, "blocks", 4, 5, b"two");
        std::fs::write(dir.join("dnid"), "dn-nodea\nds-nodea\n").unwrap();
        let started = start_datanode(&dir);
        let mut sights = BTreeMap::new();
        for id in [3u64, 4] {
            sights.insert(
                id,
                BlockSight {
                    pool: pool.into(),
                    generation: 5,
                    length: 3,
                    peers: Vec::new(),
                },
            );
        }
        let mut checks = 0u32;
        let adopted = adopt_known(&started, &volume_adoption(pool), &sights, || {
            checks += 1;
            if checks > 2 {
                Some(50 * 1024 * 1024)
            } else {
                Some(200 * 1024 * 1024)
            }
        });
        assert_eq!(adopted, 1);
        assert!(std::fs::read_to_string(dir.join("blocks").join("3.chk"))
            .unwrap()
            .contains(&format!("pool={pool}")));
        assert!(!std::fs::read_to_string(dir.join("blocks").join("4.chk"))
            .unwrap()
            .contains("pool="));
        assert_eq!(std::fs::read(dir.join("blocks").join("4")).unwrap(), b"two");
        assert!(started
            .block_report()
            .iter()
            .any(|block| block.block_id == 1));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_tagged_replica_without_a_java_link_is_adopted() {
        let dir = scratch("tagged-no-link");
        let pool = "BP-100-192.0.2.10-1000";
        write_native(&dir, "blocks", 1, 1, b"known", pool);
        write_native(&dir, "blocks", 8, 4, b"linked-later", pool);
        std::fs::write(dir.join("dnid"), "dn-nodea\nds-nodea\n").unwrap();
        let started = start_datanode(&dir);
        assert!(started
            .namenode_block_report()
            .iter()
            .all(|block| block.block_id != 8));
        assert!(started.adoption_ids().contains(&8));
        let mut sights = BTreeMap::new();
        sights.insert(
            8,
            BlockSight {
                pool: pool.into(),
                generation: 4,
                length: b"linked-later".len() as u64,
                peers: Vec::new(),
            },
        );
        assert_eq!(
            adopt_known(&started, &volume_adoption(pool), &sights, || {
                Some(200 * 1024 * 1024)
            }),
            1
        );
        assert!(started
            .namenode_block_report()
            .iter()
            .any(|block| block.block_id == 8));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn adoption_bumps_the_cache_so_a_reconnect_still_reports_it() {
        let dir = scratch("epoch-bump");
        let pool = "BP-100-192.0.2.10-1000";
        write_native(&dir, "blocks", 1, 1, b"known", pool);
        write_untagged(&dir, "blocks", 6, 3, b"fresh");
        std::fs::write(dir.join("dnid"), "dn-nodea\nds-nodea\n").unwrap();
        let started = start_datanode(&dir);
        let _ = started.block_report();
        let mut known = nn_lookup(&[(6, 3, 5)]);
        assert!(started.adopt_one(&volume_adoption(pool), 6, &mut known));
        assert!(started
            .block_report()
            .iter()
            .any(|block| block.block_id == 6 && block.block_pool_id == pool));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_adopted_rbw_replica_is_published_as_receiving() {
        let dir = scratch("rbw-receiving");
        let pool = "BP-100-192.0.2.10-1000";
        write_native(&dir, "blocks", 1, 1, b"known", pool);
        write_untagged(&dir, "rbw", 12, 9, b"open");
        std::fs::write(dir.join("dnid"), "dn-nodea\nds-nodea\n").unwrap();
        let started = start_datanode(&dir);
        let _rx = started.register_actor("nn");
        let mut known = nn_lookup(&[(12, 9, 4)]);
        assert!(started.adopt_one(&volume_adoption(pool), 12, &mut known));
        let events = started.take("nn");
        assert!(events.iter().any(|event| {
            event.block_id == 12 && event.change == crate::messages::BlockChange::Receiving
        }));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_newer_untagged_rbw_is_chosen_over_an_older_finalized_pair() {
        let dir = scratch("newer-rbw");
        let pool = "BP-100-192.0.2.10-1000";
        write_native(&dir, "blocks", 1, 1, b"known", pool);
        write_native(&dir, "blocks", 15, 2, b"old", pool);
        write_untagged(&dir, "rbw", 15, 20, b"newer");
        std::fs::write(dir.join("dnid"), "dn-nodea\nds-nodea\n").unwrap();
        let started = start_datanode(&dir);
        let mut known = nn_lookup(&[(15, 20, 5)]);
        assert!(started.adopt_one(&volume_adoption(pool), 15, &mut known));
        let rbw = super::read_sidecar(&dir.join("rbw").join("15.chk")).unwrap();
        assert_eq!(rbw.block_pool_id, pool);
        assert_eq!(rbw.generation, 20);
        let old = super::read_sidecar(&dir.join("blocks").join("15.chk")).unwrap();
        assert_eq!(old.generation, 2);
        assert_eq!(std::fs::read(dir.join("rbw").join("15")).unwrap(), b"newer");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_peer_match_is_discarded_when_the_file_changes() {
        let dir = scratch("inode-changed");
        let pool = "BP-100-192.0.2.10-1000";
        write_native(&dir, "blocks", 1, 1, b"known", pool);
        write_untagged(&dir, "blocks", 16, 4, b"AAAA");
        std::fs::write(dir.join("dnid"), "dn-nodea\nds-nodea\n").unwrap();
        let started = start_datanode(&dir);
        let before = std::fs::read(dir.join("blocks").join("16.chk")).unwrap();
        let mut known = BTreeMap::new();
        known.insert(
            16,
            super::NnBlock {
                generation: 4,
                length: 4,
                peer: super::PeerReplica::Matches {
                    data_ino: 1,
                    meta_ino: 1,
                },
            },
        );
        assert!(!started.adopt_one(&volume_adoption(pool), 16, &mut known));
        assert_eq!(
            std::fs::read(dir.join("blocks").join("16.chk")).unwrap(),
            before
        );
        assert_eq!(
            std::fs::read(dir.join("blocks").join("16")).unwrap(),
            b"AAAA"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_partial_version_still_adopts_the_remaining_native_replica() {
        let dir = scratch("partial-version");
        let pool = "BP-100-192.0.2.10-1000";
        write_native(&dir, "blocks", 1, 1, b"known", pool);
        write_untagged(&dir, "blocks", 3, 5, b"one");
        write_untagged(&dir, "blocks", 4, 5, b"two");
        std::fs::write(dir.join("dnid"), "dn-nodea\nds-nodea\n").unwrap();
        let first = start_datanode(&dir);
        let mut first_sights = BTreeMap::new();
        first_sights.insert(
            3,
            BlockSight {
                pool: pool.into(),
                generation: 5,
                length: 3,
                peers: Vec::new(),
            },
        );
        assert_eq!(
            adopt_known(&first, &volume_adoption(pool), &first_sights, || {
                Some(200 * 1024 * 1024)
            }),
            1
        );
        drop(first);
        let restarted = start_datanode(&dir);
        assert!(restarted.storage().is_java());
        let mut second = BTreeMap::new();
        second.insert(
            4,
            BlockSight {
                pool: pool.into(),
                generation: 5,
                length: 3,
                peers: Vec::new(),
            },
        );
        assert_eq!(
            adopt_known(&restarted, &volume_adoption(pool), &second, || {
                Some(200 * 1024 * 1024)
            }),
            1
        );
        assert!(
            super::read_sidecar(&dir.join("blocks").join("4.chk"))
                .unwrap()
                .block_pool_id
                == pool
        );
        let located = restarted
            .storage()
            .locate(4)
            .expect("restarted datanode serves block 4");
        assert_eq!(std::fs::read(&located.data).unwrap(), b"two");
        assert!(restarted
            .block_report()
            .iter()
            .any(|block| block.block_id == 4 && block.len == 3));
        assert_eq!(std::fs::read(dir.join("blocks").join("4")).unwrap(), b"two");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_second_adoption_worker_waits_until_the_first_finishes() {
        let dir = scratch("one-worker");
        write_native(&dir, "blocks", 1, 1, b"known", "BP-100-192.0.2.10-1000");
        let started = start_datanode(&dir);
        assert!(started.try_begin_adoption());
        assert!(!started.try_begin_adoption());
        started.end_adoption();
        assert!(started.try_begin_adoption());
        started.end_adoption();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn aaaa_is_not_adopted_when_the_other_replica_is_bbbb() {
        let pool = "BP-100-192.0.2.10-1000";
        let remote = serve_block(1_073_742_825, 1001, pool, b"BBBB");

        let dir = scratch("aaaa-bbbb");
        write_native(&dir, "blocks", 1_073_742_826, 1, b"tagged", pool);
        let data = dir.join("blocks").join("1073741825");
        fs_create(&data, b"AAAA");
        let crcs = checksum_bytes(ChecksumKind::Crc32, 512, b"AAAA");
        assert_eq!(crcs.as_slice(), 0x9b0d_08f1u32.to_be_bytes());
        let meta = dir.join("blocks").join("1073741825.chk");
        write_sidecar(
            &meta,
            &Sidecar {
                generation: 1001,
                kind: ChecksumKind::Crc32,
                bpc: 512,
                len: 4,
                crcs,
                crc_base: 0,
                block_pool_id: String::new(),
            },
        )
        .unwrap();
        let text = std::fs::read_to_string(&meta).unwrap();
        std::fs::write(
            &meta,
            text.lines()
                .filter(|line| !line.starts_with("pool="))
                .collect::<Vec<_>>()
                .join("\n")
                + "\n",
        )
        .unwrap();
        let sidecar_before = std::fs::read(&meta).unwrap();
        let mut local = std::fs::File::open(&data).unwrap();
        assert!(!remote_matches_reader(&mut local, pool, 1_073_742_825, 1001, 4, &remote).unwrap());
        let started = start_datanode(&dir);
        let mut known = BTreeMap::new();
        known.insert(
            1_073_742_825,
            super::NnBlock {
                generation: 1001,
                length: 4,
                peer: super::PeerReplica::Differs,
            },
        );
        assert_eq!(
            started.adopt_native_pool(&volume_adoption(pool), &mut known),
            0
        );
        assert_eq!(std::fs::read(&data).unwrap(), b"AAAA");
        assert_eq!(std::fs::read(&meta).unwrap(), sidecar_before);
        assert!(!std::fs::read_to_string(&meta).unwrap().contains("pool="));
        assert!(started
            .namenode_block_report()
            .iter()
            .all(|block| block.block_id != 1_073_742_825));
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn serve_block(block_id: u64, generation: u64, pool: &str, bytes: &[u8]) -> TransferNode {
        let dir = scratch(&format!("peer-{block_id}"));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let dir_bg = dir.clone();
        let pool_bg = pool.to_string();
        thread::spawn(move || {
            let storage = BlockStorage::open(dir_bg.to_string_lossy().to_string(), "CRC32")
                .prepare()
                .unwrap();
            storage
                .format_java(
                    "other-dn",
                    "DS-00000000-0000-4000-8000-000000000001",
                    "CID-test",
                    1,
                    &pool_bg,
                    0,
                )
                .unwrap();
            let replicas = ReplicaSet::new(storage);
            let metrics = DnMetrics::new();
            let ident = Registration {
                ip_addr: "127.0.0.1".into(),
                hostname: "localhost".into(),
                uuid: "other-dn".into(),
                xfer_port: u32::from(port),
                info_port: 0,
                ipc_port: 0,
                layout_version: 0,
                namespace_id: 0,
                cluster_id: String::new(),
                ctime: 0,
                block_pool_id: pool_bg,
                storage_uuid: "other-ds".into(),
                storage_type: 1,
            };
            for _ in 0..2 {
                let (sock, _) = listener.accept().unwrap();
                let replicas = replicas.clone();
                let metrics = metrics.clone();
                let ident = ident.clone();
                thread::spawn(move || {
                    handle_connection(sock, &replicas, &metrics, &ident, 128 * 1024 * 1024);
                });
            }
        });
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "localhost".into(),
            uuid: "other-dn".into(),
            xfer_port: u32::from(port),
            info_port: 0,
            ipc_port: 0,
        };
        client_write_block(
            "hdfs-rs",
            pool,
            block_id,
            generation,
            512,
            std::slice::from_ref(&node),
            bytes,
        )
        .unwrap();
        node
    }

    #[test]
    fn replacing_a_sidecar_does_not_follow_chk_tmp() {
        let dir = scratch("chk-tmp");
        let target = dir.join("java-meta");
        std::fs::write(&target, b"java-meta-bytes").unwrap();
        std::fs::create_dir_all(dir.join("blocks")).unwrap();
        std::os::unix::fs::symlink(&target, dir.join("blocks").join("1.chk.tmp")).unwrap();
        let meta = dir.join("blocks").join("1.chk");
        write_sidecar(
            &meta,
            &Sidecar {
                generation: 4,
                kind: ChecksumKind::Crc32c,
                bpc: 512,
                len: 1,
                crcs: checksum_bytes(ChecksumKind::Crc32c, 512, b"z"),
                crc_base: 0,
                block_pool_id: "BP-a".into(),
            },
        )
        .unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), b"java-meta-bytes");
        assert!(meta.is_file());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_fresh_tagged_native_block_does_not_need_adoption() {
        let dir = scratch("fresh-tagged");
        let started = start_datanode(&dir);
        assert!(!started.needs_adoption());
        let scans = started.adoption_scans();
        write_native(&dir, "blocks", 42, 7, b"fresh-bytes", "BP-native");
        started.storage().bump_epoch();
        assert!(
            !started.needs_adoption(),
            "a freshly written tagged replica must not start legacy adoption"
        );
        assert!(!started.adoption_ids().contains(&42));
        assert_eq!(
            started.adoption_scans(),
            scans,
            "needs_adoption must not open sidecars after startup"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn dataset_stats_follow_finalize_without_a_full_rescan_on_every_heartbeat() {
        let dir = scratch("dataset-cache");
        write_native(&dir, "blocks", 1, 1, b"one", "BP-native");
        let started = start_datanode(&dir);
        assert_eq!(started.heartbeat_block_count(), 1);
        let used = started.allocated_bytes();
        assert!(used > 0);
        assert_eq!(started.heartbeat_block_count(), 1);
        assert_eq!(started.allocated_bytes(), used);
        write_native(&dir, "blocks", 2, 1, b"two-bytes", "BP-native");
        started.storage().bump_epoch();
        assert_eq!(started.heartbeat_block_count(), 2);
        assert!(started.allocated_bytes() >= used);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn usage_reports_reuse_a_recent_dataset_scan_while_exact_stats_follow_changes() {
        let dir = scratch("dataset-report-cache");
        write_native(&dir, "blocks", 1, 1, b"one", "BP-native");
        let started = start_datanode(&dir);
        let (used, blocks) = started.dataset_stats_for_report();
        assert_eq!(blocks, 1);
        write_native(&dir, "blocks", 2, 1, b"two-bytes", "BP-native");
        started.storage().bump_epoch();
        started.clear_native_cache();
        assert_eq!(
            started.dataset_stats_for_report(),
            (used, blocks),
            "a usage report within the reuse window must not rescan the volume"
        );
        assert_eq!(started.heartbeat_block_count(), 2);
        assert!(started.allocated_bytes() >= used);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn scratch(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-rbw-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn native_checksums_stay_buffered_until_flush() {
        let dir = scratch("chk-buffer");
        let path = dir.join("rbw").join("9.chk");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut sums = ChunkChecksum::new(ChecksumKind::Crc32c, 512);
        let first = vec![1u8; 512];
        sums.push(&first);
        let mut meta = RbwMeta::open(RbwMetaOpen {
            path: &path,
            generation: 7,
            kind: ChecksumKind::Crc32c,
            bpc: 512,
            pool: "BP",
            existing: &ChunkChecksum::new(ChecksumKind::Crc32c, 512),
            len: 0,
            create: true,
            keep_existing_meta: false,
        })
        .unwrap();
        meta.append_checksums(&sums, 512).unwrap();
        assert_eq!(meta.pending_checksum_bytes(), 4);
        let before = std::fs::read_to_string(&path).unwrap();
        assert!(
            before.contains("len=00000000000000000000"),
            "buffered sidecar wrote the length before flush: {before}"
        );
        assert!(
            !before.contains(&super::hex_encode(&sums.snapshot())),
            "buffered sidecar wrote checksums before flush: {before}"
        );
        meta.flush().unwrap();
        let after = read_sidecar(&path).unwrap();
        assert_eq!(after.len, 512);
        assert_eq!(after.crcs, sums.snapshot());
        let second = vec![2u8; 100];
        sums.push(&second);
        meta.append_checksums(&sums, 612).unwrap();
        meta.flush().unwrap();
        let grown = read_sidecar(&path).unwrap();
        assert_eq!(grown.len, 612);
        assert_eq!(grown.crcs, sums.snapshot());
        meta.sync().unwrap();
        drop(meta);
        let restarted = read_sidecar(&path).unwrap();
        assert_eq!(restarted.crcs, sums.snapshot());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn finish_split_finalize_is_skipped_when_no_rbw_checksum_exists() {
        let dir = scratch("no-rbw-chk");
        write_native(&dir, "blocks", 4, 11, b"final-bytes", "BP-native");
        let started = start_datanode(&dir);
        let located = started.storage().locate(4).unwrap();
        assert_eq!(located.generation, 11);
        assert_eq!(located.length, b"final-bytes".len() as u64);
        let pair = locate_native_sidecar(&dir, 4).unwrap();
        assert_eq!(
            pair.1.crcs,
            checksum_bytes(ChecksumKind::Crc32c, 512, b"final-bytes")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_lookup_does_not_open_or_rehash_the_block_file() {
        let dir = scratch("read-lookup");
        write_native(&dir, "blocks", 8, 3, b"readable-bytes", "BP-native");
        let data = dir.join("blocks").join("8");
        let mut corrupted = std::fs::read(&data).unwrap();
        corrupted[0] ^= 0xff;
        std::fs::write(&data, &corrupted).unwrap();
        assert_eq!(corrupted.len(), b"readable-bytes".len());
        let pair = locate_native_sidecar_for_read(&dir, 8)
            .expect("read lookup uses sidecar metadata and file length only");
        assert_eq!(pair.0.length, b"readable-bytes".len() as u64);
        assert_eq!(
            pair.1.crcs,
            checksum_bytes(ChecksumKind::Crc32c, 512, b"readable-bytes")
        );
        let scanned = locate_native_sidecar(&dir, 8);
        assert!(
            scanned
                .as_ref()
                .is_none_or(|(replica, _)| replica.length < b"readable-bytes".len() as u64),
            "startup scan still opens the data file to verify checksums"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn append_checksums_extends_only_the_new_crc_bytes() {
        let dir = scratch("chk-incremental");
        let path = dir.join("rbw").join("11.chk");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut sums = ChunkChecksum::new(ChecksumKind::Crc32c, 512);
        let mut meta = RbwMeta::open(RbwMetaOpen {
            path: &path,
            generation: 3,
            kind: ChecksumKind::Crc32c,
            bpc: 512,
            pool: "BP",
            existing: &ChunkChecksum::new(ChecksumKind::Crc32c, 512),
            len: 0,
            create: true,
            keep_existing_meta: false,
        })
        .unwrap();
        sums.push(&[7u8; 512]);
        meta.append_checksums(&sums, 512).unwrap();
        assert_eq!(meta.pending_checksum_bytes(), 4);
        sums.push(&[8u8; 512]);
        meta.append_checksums(&sums, 1024).unwrap();
        assert_eq!(meta.pending_checksum_bytes(), 8);
        sums.push(&[9u8; 100]);
        meta.append_checksums(&sums, 1124).unwrap();
        assert_eq!(meta.pending_checksum_bytes(), 12);
        meta.flush().unwrap();
        let side = read_sidecar(&path).unwrap();
        assert_eq!(side.len, 1124);
        let mut expect = checksum_bytes(ChecksumKind::Crc32c, 512, &[7u8; 512]);
        expect.extend_from_slice(&checksum_bytes(ChecksumKind::Crc32c, 512, &[8u8; 512]));
        expect.extend_from_slice(&checksum_bytes(ChecksumKind::Crc32c, 512, &[9u8; 100]));
        assert_eq!(side.crcs, expect);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn stage_checksums_appends_from_the_staged_offset() {
        let dir = scratch("chk-stage-offset");
        let path = dir.join("rbw").join("12.chk");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut sums = ChunkChecksum::new(ChecksumKind::Crc32c, 512);
        let mut meta = RbwMeta::open(RbwMetaOpen {
            path: &path,
            generation: 3,
            kind: ChecksumKind::Crc32c,
            bpc: 512,
            pool: "BP",
            existing: &ChunkChecksum::new(ChecksumKind::Crc32c, 512),
            len: 0,
            create: true,
            keep_existing_meta: false,
        })
        .unwrap();
        sums.push(&[1u8; 512]);
        meta.append_checksums(&sums, 512).unwrap();
        let first = meta.pending_crcs().to_vec();
        sums.push(&[2u8; 100]);
        meta.append_checksums(&sums, 612).unwrap();
        assert!(meta.pending_crcs().starts_with(&first));
        assert_eq!(meta.pending_crcs().len(), 8);
        sums.push(&[3u8; 412]);
        meta.append_checksums(&sums, 1024).unwrap();
        assert_eq!(meta.pending_crcs().len(), 8);
        assert_eq!(
            meta.pending_crcs(),
            checksum_bytes(ChecksumKind::Crc32c, 512, &[1u8; 512])
                .into_iter()
                .chain(checksum_bytes(ChecksumKind::Crc32c, 512, &{
                    let mut tail = vec![2u8; 100];
                    tail.extend_from_slice(&[3u8; 412]);
                    tail
                }))
                .collect::<Vec<_>>()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn stage_checksums_replaces_after_reset_epoch() {
        let dir = scratch("chk-stage-reset");
        let path = dir.join("rbw").join("13.chk");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut sums = ChunkChecksum::new(ChecksumKind::Crc32c, 512);
        let mut meta = RbwMeta::open(RbwMetaOpen {
            path: &path,
            generation: 3,
            kind: ChecksumKind::Crc32c,
            bpc: 512,
            pool: "BP",
            existing: &ChunkChecksum::new(ChecksumKind::Crc32c, 512),
            len: 0,
            create: true,
            keep_existing_meta: false,
        })
        .unwrap();
        sums.push(&[1u8; 1024]);
        meta.append_checksums(&sums, 1024).unwrap();
        assert_eq!(meta.pending_crcs().len(), 8);
        sums.truncate_completed(4);
        sums.push(&[9u8; 512]);
        meta.append_checksums(&sums, 1024).unwrap();
        let mut expect = checksum_bytes(ChecksumKind::Crc32c, 512, &[1u8; 512]);
        expect.extend_from_slice(&checksum_bytes(ChecksumKind::Crc32c, 512, &[9u8; 512]));
        assert_eq!(meta.pending_crcs(), expect);
        sums.reset();
        sums.push(&[4u8; 512]);
        meta.append_checksums(&sums, 512).unwrap();
        assert_eq!(
            meta.pending_crcs(),
            checksum_bytes(ChecksumKind::Crc32c, 512, &[4u8; 512])
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn live_rbw_updates_append_without_rescanning_prior_crcs() {
        let dir = scratch("live-rbw-append");
        let storage =
            crate::storage::BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C");
        let replicas = ReplicaSet::new(storage);
        let mut sums = ChunkChecksum::new(ChecksumKind::Crc32c, 512);
        let live = replicas.register_live_rbw(LiveRbwUpdate {
            block_id: 21,
            generation: 7,
            len: 0,
            pool: "BP",
            data: dir.join("rbw").join("21"),
            meta: dir.join("rbw").join("21.chk"),
            kind: ChecksumKind::Crc32c,
            bpc: 512,
            sums: &sums,
        });
        sums.push(&[1u8; 512]);
        publish_live_rbw(&live, 7, 512, &sums);
        sums.push(&[2u8; 100]);
        publish_live_rbw(&live, 7, 612, &sums);
        {
            let guard = live.read().unwrap();
            assert_eq!(guard.replica.length, 612);
            assert_eq!(guard.sidecar.crcs.len(), 8);
            assert_eq!(
                &guard.sidecar.crcs[..4],
                checksum_bytes(ChecksumKind::Crc32c, 512, &[1u8; 512])
            );
        }
        sums.truncate_completed(4);
        sums.push(&[8u8; 512]);
        publish_live_rbw(&live, 7, 1024, &sums);
        {
            let guard = live.read().unwrap();
            let mut expect = checksum_bytes(ChecksumKind::Crc32c, 512, &[1u8; 512]);
            expect.extend_from_slice(&checksum_bytes(ChecksumKind::Crc32c, 512, &[8u8; 512]));
            assert_eq!(guard.sidecar.crcs, expect);
        }
        let located = replicas.live_sidecar(21).unwrap();
        assert_eq!(located.0.length, 1024);
        replicas.clear_live_rbw(21);
        assert!(replicas.live_sidecar(21).is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn native_split_reopen_crash_recovers_replica() {
        use std::fs;
        let dir = std::env::temp_dir().join(format!("hdfs-rs-split-reopen-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("blocks")).unwrap();
        fs::create_dir_all(dir.join("rbw")).unwrap();
        let data = b"hello-split-reopen-crash";
        let crcs = crate::checksum::checksum_bytes(ChecksumKind::Crc32c, 512, data);
        // Simulate crash after rename(blocks/77 -> rbw/77) before rbw/77.chk exists.
        fs::write(dir.join("rbw").join("77"), data).unwrap();
        write_sidecar(
            &dir.join("blocks").join("77.chk"),
            &Sidecar {
                generation: 1001,
                kind: ChecksumKind::Crc32c,
                bpc: 512,
                len: data.len() as u64,
                crc_base: 0,
                block_pool_id: "BP-1".into(),
                crcs,
            },
        )
        .unwrap();

        let (found, side) =
            locate_native_sidecar(&dir, 77).expect("split-reopen replica must recover");
        assert_eq!(found.state, ReplicaState::Rbw);
        assert_eq!(found.generation, 1001);
        assert_eq!(found.length, data.len() as u64);
        assert_eq!(side.block_pool_id, "BP-1");

        // Also recover when rbw/77.chk exists but was truncated to 0 bytes mid-write.
        fs::write(dir.join("rbw").join("77.chk"), b"").unwrap();
        let (found2, _) =
            locate_native_sidecar_for_read(&dir, 77).expect("zero-byte rbw.chk must fall back");
        assert_eq!(found2.state, ReplicaState::Rbw);
        assert_eq!(found2.generation, 1001);

        // Lease/block recovery with a 0-byte rbw/77.chk must promote rbw/77
        // without overwriting blocks/77.chk with the 0-byte file.
        let recovered = super::recover_native(&dir, 77, 1002, data.len() as u64)
            .expect("recover_native must preserve blocks/77.chk when rbw/77.chk is 0 bytes");
        assert_eq!(recovered.state, ReplicaState::Finalized);
        assert_eq!(recovered.generation, 1002);
        assert_eq!(recovered.length, data.len() as u64);
        assert!(!dir.join("rbw").join("77.chk").exists());
        assert_eq!(fs::read(dir.join("blocks").join("77")).unwrap(), data);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn native_midblock_truncate_inplace_hardlink_and_copy_on_truncate() {
        let dir = scratch("native-midblock-truncate");
        let pool = "BP-100-192.0.2.10-1000";
        let payload: Vec<u8> = (0..1800u32).map(|i| (i % 199) as u8).collect();
        write_native(&dir, "blocks", 501, 1001, &payload, pool);

        // Normal lease recovery refuses shrinking finalized block
        assert!(super::recover_native(&dir, 501, 1002, 700).is_err());

        // Truncate recovery shrinks finalized block & updates checksums (breaking hard links)
        let link = dir.join("link-501");
        std::fs::hard_link(dir.join("blocks").join("501"), &link).unwrap();
        let trunc = super::recover_or_truncate_native(&dir, 501, 1002, 700, None, true).unwrap();
        assert_eq!(trunc.generation, 1002);
        assert_eq!(trunc.length, 700);
        assert_eq!(std::fs::read(&trunc.data).unwrap(), &payload[..700]);
        assert_eq!(std::fs::read(&link).unwrap(), payload);

        // Copy-on-truncate creates new finalized block 502 leaving 501 untouched
        let cot = super::recover_or_truncate_native(&dir, 501, 1003, 300, Some(502), true).unwrap();
        assert_eq!(cot.block_id, 502);
        assert_eq!(cot.generation, 1003);
        assert_eq!(cot.length, 300);
        assert_eq!(std::fs::read(&cot.data).unwrap(), &payload[..300]);
        assert_eq!(super::load_native(&dir, 501).unwrap().length, 700);
        assert_eq!(super::load_native(&dir, 502).unwrap().length, 300);

        let _ = std::fs::remove_dir_all(&dir);
    }
    #[test]
    fn native_inplace_truncate_crash_after_set_len_recomputes_partial_chunk_crc() {
        let dir = scratch("native-trunc-crash");
        let blocks = dir.join("blocks");
        std::fs::create_dir_all(&blocks).unwrap();
        let payload: Vec<u8> = (0..1500u32).map(|i| (i % 199) as u8).collect();
        let data_path = blocks.join("7701");
        let meta_path = blocks.join("7701.chk");
        std::fs::write(&data_path, &payload).unwrap();
        let orig_crcs =
            crate::checksum::checksum_reader(payload.as_slice(), ChecksumKind::Crc32c, 512)
                .unwrap();
        write_sidecar(
            &meta_path,
            &Sidecar {
                generation: 1001,
                kind: ChecksumKind::Crc32c,
                bpc: 512,
                len: 1500,
                crcs: orig_crcs,
                block_pool_id: "BP-native".into(),
                crc_base: 0,
            },
        )
        .unwrap();

        // Simulate crash after set_len(400) before write_sidecar: data is 400 B, .chk still has 1500 B CRCs.
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(&data_path)
            .unwrap();
        f.set_len(400).unwrap();
        f.sync_all().unwrap();
        drop(f);

        // Retry truncate recovery at gen 1003.
        let recovered =
            super::recover_or_truncate_native(&dir, 7701, 1003, 400, None, true).unwrap();
        assert_eq!(recovered.length, 400);
        assert_eq!(recovered.generation, 1003);
        let new_side = read_sidecar(&recovered.meta).unwrap();
        let expected_crcs =
            crate::checksum::checksum_reader(&payload[..400], new_side.kind, new_side.bpc).unwrap();
        assert_eq!(new_side.len, 400);
        assert_eq!(
            new_side.crcs, expected_crcs,
            "partial-chunk CRC must match truncated 400B data"
        );

        // Stale copy-on-truncate genstamp must be rejected.
        assert!(
            super::recover_or_truncate_native(&dir, 7701, 1002, 200, Some(7702), true).is_err()
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn native_truncate_crash_after_set_len_past_first_chunk_keeps_partial_tail() {
        // Old crash window: data truncated to 600 (bpc 512), sidecar still 1500.
        // Loading the replica (as startup or recovery does) must not cut the
        // sidecar back to 512 and lose bytes 512..600.
        let dir = scratch("native-trunc-crash-600");
        let blocks = dir.join("blocks");
        std::fs::create_dir_all(&blocks).unwrap();
        let payload: Vec<u8> = (0..1500u32).map(|i| (i % 199) as u8).collect();
        let data_path = blocks.join("7703");
        let meta_path = blocks.join("7703.chk");
        std::fs::write(&data_path, &payload).unwrap();
        let orig_crcs =
            crate::checksum::checksum_reader(payload.as_slice(), ChecksumKind::Crc32c, 512)
                .unwrap();
        write_sidecar(
            &meta_path,
            &Sidecar {
                generation: 1001,
                kind: ChecksumKind::Crc32c,
                bpc: 512,
                len: 1500,
                crcs: orig_crcs,
                block_pool_id: "BP-native".into(),
                crc_base: 0,
            },
        )
        .unwrap();
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(&data_path)
            .unwrap();
        f.set_len(600).unwrap();
        f.sync_all().unwrap();
        drop(f);

        let loaded = super::load_native(&dir, 7703).expect("truncated replica still loads");
        assert_eq!(loaded.length, 600);
        let recovered =
            super::recover_or_truncate_native(&dir, 7703, 1003, 600, None, true).unwrap();
        assert_eq!(recovered.length, 600);
        assert_eq!(recovered.generation, 1003);
        let side = read_sidecar(&recovered.meta).unwrap();
        let expected =
            crate::checksum::checksum_reader(&payload[..600], ChecksumKind::Crc32c, 512).unwrap();
        assert_eq!(side.len, 600);
        assert_eq!(side.crcs, expected);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn native_truncate_crash_after_sidecar_before_set_len_keeps_new_length() {
        // New crash window: sidecar already describes 600 bytes at gen 1003,
        // data file still 1500 bytes.
        let dir = scratch("native-trunc-crash-new");
        let blocks = dir.join("blocks");
        std::fs::create_dir_all(&blocks).unwrap();
        let payload: Vec<u8> = (0..1500u32).map(|i| (i % 199) as u8).collect();
        let data_path = blocks.join("7704");
        let meta_path = blocks.join("7704.chk");
        std::fs::write(&data_path, &payload).unwrap();
        let crcs =
            crate::checksum::checksum_reader(&payload[..600], ChecksumKind::Crc32c, 512).unwrap();
        write_sidecar(
            &meta_path,
            &Sidecar {
                generation: 1003,
                kind: ChecksumKind::Crc32c,
                bpc: 512,
                len: 600,
                crcs: crcs.clone(),
                block_pool_id: "BP-native".into(),
                crc_base: 0,
            },
        )
        .unwrap();
        let loaded = super::load_native(&dir, 7704).unwrap();
        assert_eq!(loaded.length, 600);
        let recovered =
            super::recover_or_truncate_native(&dir, 7704, 1003, 600, None, true).unwrap();
        assert_eq!((recovered.length, recovered.generation), (600, 1003));
        let side = read_sidecar(&recovered.meta).unwrap();
        assert_eq!(side.len, 600);
        assert_eq!(side.crcs, crcs);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn native_truncate_crash_matrix_all_durable_steps() {
        #[derive(Clone, Copy, Debug)]
        enum Mode {
            InPlace,
            InPlaceHardLinked,
            CopyOnTruncate,
        }
        struct Case {
            mode: Mode,
            fail_point: &'static str,
        }
        let cases = [
            Case {
                mode: Mode::InPlace,
                fail_point: "native_inplace_after_sidecar",
            },
            Case {
                mode: Mode::InPlace,
                fail_point: "native_inplace_after_set_len",
            },
            Case {
                mode: Mode::InPlaceHardLinked,
                fail_point: "native_inplace_after_sidecar",
            },
            Case {
                mode: Mode::InPlaceHardLinked,
                fail_point: "native_inplace_hardlink_after_tmp_write",
            },
            Case {
                mode: Mode::InPlaceHardLinked,
                fail_point: "native_inplace_hardlink_after_rename",
            },
            Case {
                mode: Mode::CopyOnTruncate,
                fail_point: "native_cot_after_tmp_write",
            },
            Case {
                mode: Mode::CopyOnTruncate,
                fail_point: "native_cot_after_data_rename",
            },
            Case {
                mode: Mode::CopyOnTruncate,
                fail_point: "native_cot_after_sidecar",
            },
        ];

        let payload: Vec<u8> = (0..4096u32).map(|i| ((i * 29 + 13) % 251) as u8).collect();
        let target_len: u64 = 1337;

        for (idx, case) in cases.iter().enumerate() {
            let dir = scratch(&format!("native-crash-matrix-{idx}"));
            let blocks = dir.join("blocks");
            std::fs::create_dir_all(&blocks).unwrap();
            let block_id = 9500 + (idx as u64) * 10;
            let new_block_id = match case.mode {
                Mode::CopyOnTruncate => Some(block_id + 1),
                _ => None,
            };
            let data_path = blocks.join(block_id.to_string());
            let meta_path = blocks.join(format!("{block_id}.chk"));
            std::fs::write(&data_path, &payload).unwrap();
            let orig_crcs =
                crate::checksum::checksum_reader(payload.as_slice(), ChecksumKind::Crc32c, 512)
                    .unwrap();
            write_sidecar(
                &meta_path,
                &Sidecar {
                    generation: 1001,
                    kind: ChecksumKind::Crc32c,
                    bpc: 512,
                    len: payload.len() as u64,
                    crcs: orig_crcs.clone(),
                    block_pool_id: "BP-cm".into(),
                    crc_base: 0,
                },
            )
            .unwrap();
            let hardlink_copy = dir.join("snap_hardlink");
            if matches!(case.mode, Mode::InPlaceHardLinked) {
                std::fs::hard_link(&data_path, &hardlink_copy).unwrap();
            }

            super::NATIVE_CRASH_POINT.with(|slot| *slot.borrow_mut() = Some(case.fail_point));
            let first = super::recover_or_truncate_native(
                &dir,
                block_id,
                1002,
                target_len,
                new_block_id,
                true,
            );
            super::NATIVE_CRASH_POINT.with(|slot| *slot.borrow_mut() = None);
            assert!(
                first.is_err(),
                "case {idx} ({:?} / {}) should have hit injected crash",
                case.mode,
                case.fail_point
            );

            // Simulate DataNode restart (fresh disk load) and retry with higher genstamp.
            let recovered = super::recover_or_truncate_native(
                &dir,
                block_id,
                1003,
                target_len,
                new_block_id,
                true,
            )
            .unwrap_or_else(|e| {
                panic!(
                    "case {idx} ({:?} / {}) retry after restart failed: {e}",
                    case.mode, case.fail_point
                )
            });
            let expected_id = new_block_id.unwrap_or(block_id);
            assert_eq!(recovered.block_id, expected_id);
            assert_eq!(recovered.length, target_len);
            assert_eq!(recovered.generation, 1003);
            let got_bytes = std::fs::read(&recovered.data).unwrap();
            assert_eq!(got_bytes.as_slice(), &payload[..target_len as usize]);
            let side = read_sidecar(&recovered.meta).unwrap();
            assert_eq!(side.len, target_len);
            assert_eq!(side.generation, 1003);
            let expected_crcs = crate::checksum::checksum_reader(
                &payload[..target_len as usize],
                ChecksumKind::Crc32c,
                512,
            )
            .unwrap();
            assert_eq!(side.crcs, expected_crcs);

            match case.mode {
                Mode::InPlaceHardLinked => {
                    assert_eq!(std::fs::read(&hardlink_copy).unwrap(), payload);
                }
                Mode::CopyOnTruncate => {
                    let src_after = super::load_native(&dir, block_id).unwrap();
                    assert_eq!(src_after.length, payload.len() as u64);
                    assert_eq!(src_after.generation, 1001);
                    assert_eq!(std::fs::read(&src_after.data).unwrap(), payload);
                }
                Mode::InPlace => {}
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn rur_state_preemption_and_validation_match_hadoop() {
        let dir = scratch("rur-preemption");
        let blocks = dir.join("blocks");
        std::fs::create_dir_all(&blocks).unwrap();
        let payload = vec![0xABu8; 1024];
        std::fs::write(blocks.join("7801"), &payload).unwrap();
        let crcs = crate::checksum::checksum_reader(payload.as_slice(), ChecksumKind::Crc32c, 512)
            .unwrap();
        write_sidecar(
            &blocks.join("7801.chk"),
            &Sidecar {
                generation: 1005,
                kind: ChecksumKind::Crc32c,
                bpc: 512,
                len: 1024,
                crcs,
                block_pool_id: "BP-rur".into(),
                crc_base: 0,
            },
        )
        .unwrap();
        use super::RecoveryError;
        let set = ReplicaSet::new(BlockStorage::open(dir.to_string_lossy().as_ref(), "CRC32C"));

        // Missing block or wrong pool -> NotFound.
        assert_eq!(
            set.init_replica_recovery(9999, "BP-rur", 1000, 1010),
            Err(RecoveryError::NotFound)
        );
        assert_eq!(
            set.init_replica_recovery(7801, "BP-other", 1000, 1010),
            Err(RecoveryError::NotFound)
        );
        // replica.gen (1005) < block.gen (1006) -> Io error.
        assert!(matches!(
            set.init_replica_recovery(7801, "BP-rur", 1006, 1010),
            Err(RecoveryError::Io(_))
        ));
        // replica.gen (1005) >= recovery_id (1005) -> Io error.
        assert!(matches!(
            set.init_replica_recovery(7801, "BP-rur", 1005, 1005),
            Err(RecoveryError::Io(_))
        ));
        // update before init (not in RUR) -> Io error.
        assert!(matches!(
            set.update_replica_under_recovery(7801, "BP-rur", Some(1024), 1010, None, 600, true),
            Err(RecoveryError::Io(_))
        ));

        // First init enters RUR with recovery_id=1010.
        let info = set
            .init_replica_recovery(7801, "BP-rur", 1005, 1010)
            .unwrap();
        assert_eq!((info.state, info.generation, info.length), (0, 1005, 1024));

        // Equal or lower recovery_id -> RecoveryInProgress.
        assert!(matches!(
            set.init_replica_recovery(7801, "BP-rur", 1005, 1010),
            Err(RecoveryError::RecoveryInProgress(_))
        ));
        assert!(matches!(
            set.init_replica_recovery(7801, "BP-rur", 1005, 1008),
            Err(RecoveryError::RecoveryInProgress(_))
        ));

        // Higher recovery_id (1012) preempts RUR.
        let info2 = set
            .init_replica_recovery(7801, "BP-rur", 1005, 1012)
            .unwrap();
        assert_eq!(info2.state, 0);

        // Preempted recovery_id (1010) is rejected by update.
        assert!(matches!(
            set.update_replica_under_recovery(7801, "BP-rur", Some(1024), 1010, None, 600, true),
            Err(RecoveryError::Io(_))
        ));
        // Wrong old_length is rejected by update.
        assert!(matches!(
            set.update_replica_under_recovery(7801, "BP-rur", Some(999), 1012, None, 600, true),
            Err(RecoveryError::Io(_))
        ));

        // Winning recovery_id (1012) succeeds and clears RUR.
        let updated = set
            .update_replica_under_recovery(7801, "BP-rur", Some(1024), 1012, None, 600, true)
            .unwrap();
        assert_eq!((updated.length, updated.generation), (600, 1012));
        // After commit, replica is no longer RUR.
        assert!(matches!(
            set.update_replica_under_recovery(7801, "BP-rur", Some(600), 1012, None, 500, true),
            Err(RecoveryError::Io(_))
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn invalidate_in_pool_reports_deleted_for_absent_block() {
        let dir = scratch("inv_absent");
        let storage = BlockStorage::open(dir.to_str().unwrap(), "CRC32C")
            .prepare()
            .unwrap();
        let set = ReplicaSet::new(storage);
        let _wake = set.register_actor("nn1:8020");
        assert!(!set.invalidate_in_pool("BP-test-pool", 999_001, None));
        let events = set.take("nn1:8020");
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].block_id, 999_001);
        assert_eq!(events[0].change, crate::BlockChange::Deleted);
        assert_eq!(events[0].block_pool_id, "BP-test-pool");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
