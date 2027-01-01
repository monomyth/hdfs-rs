//! NameNode block map and the DataNode protocol that fills it.
//!
//! Replica targets are the file's replication, which edits store from
//! `dfs.replication`. This module does not change that setting. Safe mode
//! follows `BlockManagerSafeMode` at Hadoop 3.5.0: the threshold is a
//! `float`, startup does not re-enter after it has left, and a positive
//! extension holds safe mode after the block count is met.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::ops::Bound;
use std::time::{SystemTime, UNIX_EPOCH};

use hdfs_proto::{BlockId, HdfsError};

/// `DatanodeProtocol.NOTIFY`.
pub const ERROR_NOTIFY: u32 = 0;
/// `DatanodeProtocol.DISK_ERROR`. The node still has a volume.
pub const ERROR_DISK: u32 = 1;
/// `DatanodeProtocol.INVALID_BLOCK`.
pub const ERROR_INVALID_BLOCK: u32 = 2;
/// `DatanodeProtocol.FATAL_DISK_ERROR`. No volume left. Replicas are removed.
pub const ERROR_FATAL_DISK: u32 = 3;

/// `DNA_TRANSFER`.
#[cfg(test)]
const ACTION_TRANSFER: u32 = 1;
/// `DNA_INVALIDATE`.
#[cfg(test)]
const ACTION_INVALIDATE: u32 = 2;
/// `DNA_REGISTER`.
#[cfg(test)]
const ACTION_REGISTER: u32 = 4;

/// Default `dfs.namenode.replication.max-streams`.
const MAX_STREAMS: usize = 2;
/// Default `dfs.block.invalidate.limit`.
const INVALIDATE_LIMIT: usize = 1000;
/// Default `dfs.namenode.safemode.threshold-pct` (`0.999f`).
const DEFAULT_THRESHOLD: f32 = 0.999;
/// Default `dfs.namenode.replication.min`.
const DEFAULT_MIN_REPLICAS: u32 = 1;
/// Default `dfs.namenode.safemode.min.datanodes`.
const DEFAULT_MIN_DATANODES: u32 = 0;
/// Default `dfs.namenode.safemode.extension`, in milliseconds.
const DEFAULT_EXTENSION_MS: u64 = 30_000;
/// Default `dfs.namenode.reconstruction.pending.timeout-sec`, in milliseconds.
const DEFAULT_PENDING_MS: u64 = 300_000;
/// Default `dfs.namenode.heartbeat.recheck-interval`, in milliseconds.
const DEFAULT_RECHECK_MS: u64 = 300_000;
/// Default `dfs.heartbeat.interval`, in seconds.
const DEFAULT_HEARTBEAT_SEC: u64 = 3;
/// Interval between background safety-net full rescans of the block map.
const DEFAULT_RESCAN_INTERVAL_MS: u64 = 60_000;
/// Maximum blocks checked per safety-net rescan slice (keeps lock hold < 0.5 ms).
const DEFAULT_RESCAN_SLICE_SIZE: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockChange {
    Receiving,
    Received,
    Deleted,
}

/// A block queued for `DNA_INVALIDATE` on a DataNode, carrying the
/// metadata known when it was queued (matching Hadoop `InvalidateBlocks`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidatedBlock {
    pub id: u64,
    pub bytes: u64,
    pub stamp: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DatanodeCommand {
    Transfer {
        block: u64,
        target: String,
    },
    Invalidate {
        block: u64,
        bytes: u64,
        stamp: u64,
    },
    EcReconstruction {
        group_id: u64,
        stamp: u64,
        bytes: u64,
        policy: hdfs_ec::EcPolicy,
        sources: Vec<(String, u8)>,
        targets: Vec<String>,
    },
    Register,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatanodeError {
    pub uuid: String,
    pub code: u32,
    pub message: String,
}

/// One replica in a block report: id, length, generation stamp.
pub type ReportedBlock = (u64, u64, u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Unset,
    Pending,
    Extension(u64),
    Off,
}

#[derive(Debug)]
struct Replica {
    storage: String,
    bytes: u64,
    stamp: u64,
    corrupt: bool,
    block_index: Option<u8>,
}

#[derive(Debug)]
struct Pending {
    target: String,
    at: u64,
}

#[derive(Debug)]
struct Tracked {
    replication: u32,
    bytes: u64,
    stamp: u64,
    /// False while the file is under construction. Reconstruction waits
    /// until the block is complete (`BlockManager.scheduleReconstruction`).
    complete: bool,
    ec_policy: Option<hdfs_ec::EcPolicy>,
    replicas: BTreeMap<String, Replica>,
    excess: BTreeSet<String>,
    pending: Vec<Pending>,
}

/// Replica counts for one block, matching Hadoop `NumberReplicas` plus the
/// stored corrupt copies `LocatedBlock.corrupt` uses.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReplicaCensus {
    pub live: usize,
    pub corrupt: usize,
    pub stored: usize,
    pub decommissioned: usize,
    pub decommissioning: usize,
    pub entering_maintenance: usize,
    pub in_maintenance: usize,
}

impl ReplicaCensus {
    /// Replicas `NamenodeFsck` counts toward the file's replication.
    #[must_use]
    pub const fn total(self) -> usize {
        self.live
            + self.decommissioned
            + self.decommissioning
            + self.entering_maintenance
            + self.in_maintenance
    }
}

/// `DatanodeInfo.AdminStates` values this NameNode uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdminState {
    Normal,
    DecommissionInProgress,
    Decommissioned,
    EnteringMaintenance,
    InMaintenance,
}

impl AdminState {
    #[must_use]
    pub const fn proto(self) -> i32 {
        match self {
            Self::Normal => 0,
            Self::DecommissionInProgress => 1,
            Self::Decommissioned => 2,
            Self::EnteringMaintenance => 3,
            Self::InMaintenance => 4,
        }
    }

    #[must_use]
    pub const fn jmx_label(self) -> &'static str {
        match self {
            Self::Normal => "In Service",
            Self::DecommissionInProgress => "Decommission In Progress",
            Self::Decommissioned => "Decommissioned",
            Self::EnteringMaintenance => "Entering Maintenance",
            Self::InMaintenance => "In Maintenance",
        }
    }
}

/// DataNode admin state counts for `FSNamesystemState` JMX.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AdminNodeCounts {
    pub decom_live: u64,
    pub decom_dead: u64,
    pub decommissioning: u64,
    pub entering_maintenance: u64,
    pub in_maintenance_live: u64,
    pub in_maintenance_dead: u64,
    pub in_service_live: u64,
}

/// Live block health counters exposed by `FSNamesystem` / `FSNamesystemState`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlockHealth {
    pub missing_blocks: u64,
    pub missing_repl_one_blocks: u64,
    pub corrupt_blocks: u64,
    pub under_replicated_blocks: u64,
    pub pending_replication_blocks: u64,
    pub scheduled_replication_blocks: u64,
    pub pending_deletion_blocks: u64,
}

/// Per-DataNode volume failure state reported via `HeartbeatRequestProto`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VolumeFailureReport {
    pub failed_volumes: u32,
    pub last_volume_failure_date: u64,
    pub estimated_capacity_lost_total: u64,
    pub failed_storage_locations: Vec<String>,
}

#[derive(Debug)]
struct Node {
    alive: bool,
    rack: String,
    last: u64,
    admin: AdminState,
    /// Unix epoch ms when maintenance mode expires (`u64::MAX` = never).
    maintenance_expire_ms: Option<u64>,
    /// Storages that have completed at least one block report.
    /// `updateRegInfo` does not clear this. Java keeps
    /// `hasReceivedBlockReport` (`DatanodeStorageInfo.java` `receivedBlockReport`).
    reported: BTreeSet<String>,
    /// Storages whose `blockReportCount` was set back to 0. The next report
    /// is applied during safe mode and is still a diff, not a first report.
    open_reports: BTreeSet<String>,
    transfers: VecDeque<DatanodeCommand>,
    invalidates: VecDeque<InvalidatedBlock>,
    invalidates_set: HashSet<(u64, u64)>,
    /// Storage ids this DataNode has reported.
    known: BTreeSet<String>,
    /// `DatanodeStorageInfo.blockContentsStale` after failover.
    contents_stale: BTreeSet<String>,
    /// `heartbeatedSinceFailover`. A block report clears stale only after one.
    heartbeated: BTreeSet<String>,
    volume_failures: VolumeFailureReport,
}

/// Block map, replica queues, and the DataNode protocol handlers.
#[derive(Debug)]
pub struct BlockManager {
    /// `dfs.replication` as loaded. Never written back.
    default_replication: u32,
    threshold: f32,
    min_replicas: u32,
    min_datanodes: u32,
    /// `dfs.namenode.maintenance.replication.min` (Hadoop default: 1).
    min_maintenance_replication: u32,
    extension_ms: u64,
    pending_ms: u64,
    recheck_ms: u64,
    heartbeat_sec: u64,
    /// `dfs.block.invalidate.limit` (Hadoop `BlockManager.blockInvalidateLimit`).
    invalidate_limit: usize,
    now_ms: u64,
    /// Optional fixed wall clock (Unix epoch ms) for deterministic tests.
    wall_clock_ms: Option<u64>,
    mode: Mode,
    queues_ready: bool,
    blocks: BTreeMap<u64, Tracked>,
    /// Blocks whose replication state may need `schedule_one`.
    dirty_blocks: BTreeSet<u64>,
    /// Blocks that currently have non-empty `pending` transfers.
    pending_blocks: BTreeSet<u64>,
    /// Set on global topology/mode transitions so the next `schedule` scans once.
    pub(crate) all_dirty: bool,
    /// Minimum interval between safety-net full rescans, in milliseconds.
    rescan_interval_ms: u64,
    /// Maximum number of blocks examined in one safety-net rescan slice.
    rescan_slice_size: usize,
    /// Next block id to visit during an in-progress safety-net rescan (`None` when idle).
    rescan_cursor: Option<u64>,
    /// `now_ms` when the previous safety-net rescan completed.
    last_rescan_done_ms: u64,
    nodes: BTreeMap<String, Node>,
    pub(crate) placement: crate::placement::Placement,
    errors: Vec<DatanodeError>,
}

/// The name `lib` already exports.
pub type BlockMap = BlockManager;

impl BlockManager {
    #[must_use]
    pub fn new(default_replication: u32) -> Self {
        Self {
            default_replication,
            threshold: DEFAULT_THRESHOLD,
            min_replicas: DEFAULT_MIN_REPLICAS,
            min_datanodes: DEFAULT_MIN_DATANODES,
            min_maintenance_replication: 1,
            extension_ms: DEFAULT_EXTENSION_MS,
            pending_ms: DEFAULT_PENDING_MS,
            recheck_ms: DEFAULT_RECHECK_MS,
            heartbeat_sec: DEFAULT_HEARTBEAT_SEC,
            invalidate_limit: INVALIDATE_LIMIT,
            now_ms: 0,
            wall_clock_ms: None,
            mode: Mode::Unset,
            queues_ready: false,
            blocks: BTreeMap::new(),
            dirty_blocks: BTreeSet::new(),
            pending_blocks: BTreeSet::new(),
            all_dirty: false,
            rescan_interval_ms: DEFAULT_RESCAN_INTERVAL_MS,
            rescan_slice_size: DEFAULT_RESCAN_SLICE_SIZE,
            rescan_cursor: None,
            last_rescan_done_ms: 0,
            nodes: BTreeMap::new(),
            placement: crate::placement::Placement::default(),
            errors: Vec::new(),
        }
    }

    /// Safe-mode threshold and the minimum live replicas that make a block safe.
    #[must_use]
    pub fn with_safemode(mut self, threshold: f32, min_replicas: u32) -> Self {
        self.threshold = threshold;
        self.min_replicas = min_replicas;
        self
    }

    /// `dfs.namenode.safemode.extension`. Zero leaves as soon as the count is met.
    #[must_use]
    pub fn with_extension_ms(mut self, extension_ms: u64) -> Self {
        self.extension_ms = extension_ms;
        self
    }

    /// `dfs.namenode.safemode.min.datanodes`. Zero disables the minimum live
    /// DataNode check (`BlockManagerSafeMode.java` 138-140, 594-601).
    #[must_use]
    pub fn with_min_datanodes(mut self, min_datanodes: u32) -> Self {
        self.min_datanodes = min_datanodes;
        self
    }

    /// Update `dfs.namenode.safemode.min.datanodes` in place and re-evaluate safe mode.
    pub fn set_min_datanodes(&mut self, min_datanodes: u32) {
        self.min_datanodes = min_datanodes;
        if self.mode == Mode::Unset || self.mode == Mode::Pending {
            self.tick();
        }
    }

    #[must_use]
    pub fn min_datanodes(&self) -> u32 {
        self.min_datanodes
    }

    /// Pending-transfer timeout. The default is 300 seconds.
    #[must_use]
    pub fn with_pending_timeout_ms(mut self, pending_ms: u64) -> Self {
        self.pending_ms = pending_ms;
        self
    }

    /// Heartbeat recheck and `dfs.heartbeat.interval`.
    /// Expire is `2 * recheck + 10s * interval`, the same formula as
    /// `DatanodeManager`.
    #[must_use]
    pub fn with_heartbeat(mut self, recheck_ms: u64, heartbeat_sec: u64) -> Self {
        self.recheck_ms = recheck_ms;
        self.heartbeat_sec = heartbeat_sec;
        self
    }

    /// `dfs.namenode.maintenance.replication.min`.
    #[must_use]
    pub fn with_min_maintenance_replication(mut self, min_repl: u32) -> Self {
        self.min_maintenance_replication = min_repl;
        self
    }

    /// Update `dfs.namenode.maintenance.replication.min` in place.
    pub fn set_min_maintenance_replication(&mut self, min_repl: u32) {
        self.min_maintenance_replication = min_repl;
        self.all_dirty = true;
    }

    /// Configure the low-frequency bounded-slice safety-net rescan.
    pub fn set_rescan_config(&mut self, interval_ms: u64, slice_size: usize) {
        self.rescan_interval_ms = interval_ms;
        self.rescan_slice_size = slice_size;
    }

    #[must_use]
    pub fn min_maintenance_replication(&self) -> u32 {
        self.min_maintenance_replication
    }

    /// Fix the wall clock (Unix epoch ms) for deterministic maintenance expiry tests.
    pub fn set_wall_clock_ms(&mut self, wall_ms: Option<u64>) {
        self.wall_clock_ms = wall_ms;
    }

    fn wall_now_ms(&self) -> u64 {
        self.wall_clock_ms.unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0)
        })
    }

    /// Move the manual clock. The side-by-side sleeps the same amounts in Java.
    pub fn advance_ms(&mut self, ms: u64) {
        self.now_ms = self.now_ms.saturating_add(ms);
        if let Some(wall) = &mut self.wall_clock_ms {
            *wall = wall.saturating_add(ms);
        }
        self.tick();
    }

    #[must_use]
    pub fn default_replication(&self) -> u32 {
        self.default_replication
    }

    /// Install the configured `dfs.replication` after the process loads config.
    pub fn set_default_replication(&mut self, default_replication: u32) {
        self.default_replication = default_replication;
        self.all_dirty = true;
    }

    /// `(long)(total * threshold)` with Java's `float` multiply.
    #[must_use]
    pub fn blocks_needed(total: u64, threshold: f32) -> u64 {
        (total as f32 * threshold) as u64
    }

    pub const fn note() -> &'static str {
        "block map tracks replicas from the datanode protocol"
    }

    /// A block the namespace already owns. `replication` is the file's factor.
    /// Zero uses `dfs.replication`. Length and stamp of 0 accept any report.
    pub fn expect(&mut self, block: u64, replication: u32) {
        self.expect_meta(block, replication, 0, 0);
    }

    /// Same as [`expect`](Self::expect), with the length and generation stamp
    /// a live replica must match.
    pub fn expect_meta(&mut self, block: u64, replication: u32, bytes: u64, stamp: u64) {
        let replication = if replication == 0 {
            self.default_replication
        } else {
            replication
        };
        let inserted = !self.blocks.contains_key(&block);
        self.blocks.entry(block).or_insert(Tracked {
            replication,
            bytes,
            stamp,
            complete: true,
            ec_policy: None,
            replicas: BTreeMap::new(),
            excess: BTreeSet::new(),
            pending: Vec::new(),
        });
        if inserted {
            self.dirty_blocks.insert(block);
        }
    }

    /// A block that is still under construction. The redundancy monitor
    /// does not reconstruct it until [`Self::mark_complete`].
    pub fn expect_under_construction(&mut self, block: u64, replication: u32) {
        self.expect_meta(block, replication, 0, 0);
        if let Some(tracked) = self.blocks.get_mut(&block) {
            tracked.complete = false;
        }
    }

    /// Reopen an existing block for append so the redundancy monitor does not
    /// schedule transfers or mark new-generation replicas corrupt before the
    /// client commits the appended block.
    pub fn mark_under_construction(&mut self, block: u64, replication: u32) {
        if let Some(tracked) = self.blocks.get_mut(&block) {
            tracked.complete = false;
            if replication != 0 {
                tracked.replication = replication;
            }
            tracked.pending.clear();
            tracked.excess.clear();
        } else {
            self.expect_under_construction(block, replication);
        }
    }

    /// The file closed. Reconstruction may start if a replica is missing.
    pub fn mark_complete(&mut self, block: u64, bytes: u64, stamp: u64) {
        let exists = if let Some(tracked) = self.blocks.get_mut(&block) {
            tracked.complete = true;
            if bytes != 0 {
                tracked.bytes = bytes;
            }
            if stamp != 0 {
                tracked.stamp = stamp;
            }
            self.dirty_blocks.insert(block);
            true
        } else {
            false
        };
        if exists {
            self.recheck_complete_replicas(block);
        }
    }

    /// Hadoop 3.5.0 `BlockManager.addExpectedReplicasToPending`: when a block
    /// completes before every pipeline DataNode has reported `Received`, record
    /// the remaining pipeline targets as pending so `schedule` does not queue a
    /// duplicate `DNA_TRANSFER` before their incremental reports arrive.
    pub fn add_expected_pending(&mut self, block: u64, expected: &[String]) {
        let now = self.now_ms;
        let Some(tracked) = self.blocks.get_mut(&block) else {
            return;
        };
        let mut added = false;
        for target in expected {
            if tracked.replicas.contains_key(target)
                || tracked.pending.iter().any(|item| item.target == *target)
            {
                continue;
            }
            if !self.nodes.get(target).is_some_and(|node| node.alive) {
                continue;
            }
            tracked.pending.push(Pending {
                target: target.clone(),
                at: now,
            });
            added = true;
        }
        if added {
            self.pending_blocks.insert(block);
        }
    }

    /// Record the namespace's replication, length, stamp, and completion.
    /// Replicas already reported stay in place.
    pub fn remember_block(
        &mut self,
        block: u64,
        replication: u32,
        bytes: u64,
        stamp: u64,
        complete: bool,
    ) {
        let replication = if replication == 0 {
            self.default_replication
        } else {
            replication
        };
        match self.blocks.get_mut(&block) {
            Some(tracked) => {
                tracked.replication = replication;
                tracked.bytes = bytes;
                tracked.stamp = stamp;
                tracked.complete = complete;
                if !complete {
                    tracked.pending.clear();
                    tracked.excess.clear();
                }
            }
            None => {
                self.blocks.insert(
                    block,
                    Tracked {
                        replication,
                        bytes,
                        stamp,
                        complete,
                        ec_policy: None,
                        replicas: BTreeMap::new(),
                        excess: BTreeSet::new(),
                        pending: Vec::new(),
                    },
                );
            }
        }
        self.dirty_blocks.insert(block);
        if complete {
            self.recheck_complete_replicas(block);
        }
    }

    /// Record a striped block group's EC policy, logical length, stamp, and completion.
    pub fn remember_striped_block(
        &mut self,
        group_id: u64,
        policy: hdfs_ec::EcPolicy,
        bytes: u64,
        stamp: u64,
        complete: bool,
    ) {
        let total = policy.num_all_units();
        match self.blocks.get_mut(&group_id) {
            Some(tracked) => {
                tracked.replication = total;
                tracked.bytes = bytes;
                tracked.stamp = stamp;
                tracked.complete = complete;
                tracked.ec_policy = Some(policy);
                if !complete {
                    tracked.pending.clear();
                    tracked.excess.clear();
                }
            }
            None => {
                self.blocks.insert(
                    group_id,
                    Tracked {
                        replication: total,
                        bytes,
                        stamp,
                        complete,
                        ec_policy: Some(policy),
                        replicas: BTreeMap::new(),
                        excess: BTreeSet::new(),
                        pending: Vec::new(),
                    },
                );
            }
        }
        self.dirty_blocks.insert(group_id);
        if complete {
            self.recheck_complete_replicas(group_id);
        }
    }

    /// Return all live non-corrupt (datanode_uuid, internal_block_index) pairs for a striped block group.
    #[must_use]
    pub fn striped_holders(&self, group_id: u64) -> Vec<(String, u8)> {
        let Some(tracked) = self.blocks.get(&group_id) else {
            return Vec::new();
        };
        let mut out: Vec<(String, u8)> = tracked
            .replicas
            .iter()
            .filter_map(|(uuid, rep)| {
                if rep.corrupt {
                    return None;
                }
                let idx = rep.block_index?;
                let alive = self.nodes.get(uuid).is_some_and(|n| n.alive);
                if alive {
                    Some((uuid.clone(), idx))
                } else {
                    None
                }
            })
            .collect();
        out.sort_by_key(|(_, idx)| *idx);
        out
    }

    /// Number of reported internal replicas of a striped group, corrupt or not.
    #[must_use]
    pub fn striped_replica_count(&self, group_id: u64) -> usize {
        self.blocks
            .get(&group_id)
            .map(|tracked| tracked.replicas.len())
            .unwrap_or(0)
    }

    /// Return the EC policy for a tracked striped block group, if any.
    #[must_use]
    pub fn striped_ec_policy(&self, group_id: u64) -> Option<hdfs_ec::EcPolicy> {
        self.blocks.get(&group_id).and_then(|t| t.ec_policy.clone())
    }

    /// Once a block is complete, flag any stored replica whose reported length
    /// or generation stamp disagrees with the committed block so stale or
    /// corrupt replicas reported while under construction are not hidden.
    fn recheck_complete_replicas(&mut self, block: u64) {
        let mut any_corrupt = false;
        if let Some(tracked) = self.blocks.get_mut(&block) {
            if !tracked.complete || tracked.bytes == 0 {
                return;
            }
            let expected_stamp = tracked.stamp;
            let policy = tracked.ec_policy.clone();
            let group_bytes = tracked.bytes;
            for (uuid, replica) in &mut tracked.replicas {
                let expected_bytes = match (&policy, replica.block_index) {
                    (Some(pol), Some(idx)) => hdfs_ec::internal_block_length(
                        group_bytes,
                        pol.cell_size,
                        pol.num_data_units,
                        u32::from(idx),
                    ),
                    _ => group_bytes,
                };
                if replica.bytes != expected_bytes || replica.stamp != expected_stamp {
                    replica.corrupt = true;
                    tracked.excess.remove(uuid);
                    any_corrupt = true;
                }
            }
        }
        if any_corrupt {
            self.drop_satisfied_corrupt_for(block);
        }
    }

    /// Drop blocks the namespace no longer owns and invalidate their replicas.
    pub fn retain_blocks(&mut self, keep: &BTreeSet<u64>) {
        let gone: Vec<u64> = self
            .blocks
            .keys()
            .copied()
            .filter(|id| !keep.contains(id))
            .collect();
        self.forget_blocks(&gone);
    }

    /// Drop the named blocks and queue replica invalidations.
    pub fn forget_blocks(&mut self, ids: &[u64]) {
        // Before startup leaves safe mode, removing blocks can change whether
        // the threshold is met. Track the counts in one pass and update them as
        // blocks are removed, evaluating each block before it is removed.
        let dynamic = matches!(self.mode, Mode::Pending | Mode::Unset);
        let mut total = self.blocks.len() as u64;
        let mut safe = if dynamic {
            self.blocks
                .values()
                .filter(|block| block.live_count() >= self.min_replicas as usize)
                .count() as u64
        } else {
            0
        };
        let datanodes_ok = !dynamic
            || self.min_datanodes == 0
            || self.nodes.values().filter(|node| node.alive).count() >= self.min_datanodes as usize;
        let fixed_safemode = matches!(self.mode, Mode::Extension(_));
        for &id in ids {
            let in_safemode = if dynamic {
                safe < Self::blocks_needed(total, self.threshold) || !datanodes_ok
            } else {
                fixed_safemode
            };
            if let Some(tracked) = self.blocks.remove(&id) {
                self.placement.forget(id);
                if dynamic {
                    total -= 1;
                    if tracked.live_count() >= self.min_replicas as usize {
                        safe -= 1;
                    }
                }
                if !in_safemode {
                    for (uuid, replica) in &tracked.replicas {
                        let inv_id = match replica.block_index {
                            Some(idx) => hdfs_ec::internal_block_id(id, idx),
                            None => id,
                        };
                        let bytes = if tracked.ec_policy.is_some() {
                            replica.bytes
                        } else if tracked.bytes != 0 {
                            tracked.bytes
                        } else {
                            replica.bytes
                        };
                        let stamp = if tracked.stamp != 0 {
                            tracked.stamp
                        } else {
                            replica.stamp
                        };
                        self.enqueue_invalidate(
                            uuid,
                            InvalidatedBlock {
                                id: inv_id,
                                bytes,
                                stamp,
                            },
                        );
                    }
                }
            }
            self.dirty_blocks.remove(&id);
            self.pending_blocks.remove(&id);
        }
    }

    #[must_use]
    pub fn block_replication(&self, block: u64) -> Option<u32> {
        self.blocks.get(&block).map(|tracked| tracked.replication)
    }

    #[must_use]
    pub fn block_complete(&self, block: u64) -> Option<bool> {
        self.blocks.get(&block).map(|tracked| tracked.complete)
    }

    /// `BlockManager.setReplication` updates the expected replica count.
    pub fn set_block_replication(&mut self, block: u64, replication: u32) {
        if let Some(tracked) = self.blocks.get_mut(&block) {
            tracked.replication = replication;
            self.dirty_blocks.insert(block);
        }
    }

    /// Length and generation stamp recorded for a block.
    #[must_use]
    pub fn block_meta(&self, block: u64) -> (u64, u64) {
        self.blocks
            .get(&block)
            .map(|tracked| (tracked.bytes, tracked.stamp))
            .unwrap_or((0, 0))
    }

    pub fn set_now_ms(&mut self, now_ms: u64) {
        self.now_ms = now_ms;
        self.tick();
    }

    pub fn set_heartbeat(&mut self, recheck_ms: u64, heartbeat_sec: u64) {
        self.recheck_ms = recheck_ms;
        self.heartbeat_sec = heartbeat_sec;
    }

    /// `dfs.block.invalidate.limit` (Hadoop `BlockManager`:
    /// `Math.max(20 * heartbeatIntervalSec, configuredLimit)`).
    pub fn set_invalidate_limit(&mut self, configured: usize) {
        let floor = usize::try_from(self.heartbeat_sec.saturating_mul(20)).unwrap_or(usize::MAX);
        self.invalidate_limit = configured.max(floor).max(1);
    }

    pub fn set_pending_timeout_ms(&mut self, pending_ms: u64) {
        self.pending_ms = pending_ms;
    }

    /// `registerDatanode`. A dead node is registered again and can report.
    /// `updateRegInfo` zeros `blockReportCount` (`DatanodeDescriptor.java`
    /// 1007) and leaves the stored replicas in place (`DatanodeManager.java`
    /// 1234). The next report diffs those replicas off.
    pub fn register_datanode(&mut self, uuid: &str) {
        if let Some(node) = self.nodes.get_mut(uuid) {
            if !node.alive {
                self.all_dirty = true;
            }
            node.alive = true;
            node.last = self.now_ms;
            node.open_reports.clone_from(&node.reported);
            if self.min_datanodes > 0 {
                self.tick();
            }
            return;
        }
        self.all_dirty = true;
        self.nodes.insert(
            uuid.to_string(),
            Node {
                alive: true,
                rack: crate::topology::DEFAULT_RACK.to_string(),
                last: self.now_ms,
                admin: AdminState::Normal,
                maintenance_expire_ms: None,
                reported: BTreeSet::new(),
                open_reports: BTreeSet::new(),
                transfers: VecDeque::new(),
                invalidates: VecDeque::new(),
                invalidates_set: HashSet::new(),
                known: BTreeSet::new(),
                contents_stale: BTreeSet::new(),
                heartbeated: BTreeSet::new(),
                volume_failures: VolumeFailureReport::default(),
            },
        );
        if self.min_datanodes > 0 {
            self.tick();
        }
    }

    /// Storage id reported by this DataNode, if a heartbeat has named one.
    #[must_use]
    pub fn storage_id(&self, uuid: &str) -> Option<String> {
        self.nodes
            .get(uuid)
            .and_then(|node| node.known.iter().next().cloned())
    }

    /// Remember storages from a heartbeat or registration.
    pub fn remember_storages(&mut self, uuid: &str, storages: &[String]) {
        self.register_datanode(uuid);
        let Some(node) = self.nodes.get_mut(uuid) else {
            return;
        };
        for storage in storages {
            node.known.insert(storage.clone());
        }
    }

    /// `DatanodeManager.markAllDatanodesStaleAndSetKeyUpdateIfNeed`.
    /// Every known storage is stale until it heartbeats and reports again.
    pub fn mark_all_storages_stale(&mut self) {
        for node in self.nodes.values_mut() {
            node.heartbeated.clear();
            node.contents_stale.clone_from(&node.known);
        }
    }

    /// `DatanodeStorageInfo.receivedHeartbeat`.
    pub fn note_failover_heartbeat(&mut self, uuid: &str) {
        let Some(node) = self.nodes.get_mut(uuid) else {
            return;
        };
        node.heartbeated.clone_from(&node.known);
    }

    /// `DatanodeStorageInfo.receivedBlockReport`. Stale clears only after a
    /// heartbeat since the failover.
    pub fn note_failover_block_report(&mut self, uuid: &str, storage: &str) {
        let Some(node) = self.nodes.get_mut(uuid) else {
            return;
        };
        node.known.insert(storage.to_string());
        if node.heartbeated.contains(storage) {
            node.contents_stale.remove(storage);
        }
    }

    #[must_use]
    pub fn stale_storage_count(&self) -> usize {
        // `HeartbeatManager.heartbeatCheck` walks the live heartbeat set.
        // A node removed by `removeDeadDatanode` is not counted, even if
        // its storages were still marked stale.
        self.nodes
            .values()
            .filter(|node| node.alive && !self.is_datanode_dead(node))
            .map(|node| node.contents_stale.len())
            .sum()
    }

    /// `DatanodeManager.clearPendingQueues` and `BlockManager.clearQueues`.
    /// Excess replicas are part of the cleared queues.
    pub fn clear_command_queues(&mut self) {
        for node in self.nodes.values_mut() {
            node.transfers.clear();
            node.clear_invalidates();
        }
        for block in self.blocks.values_mut() {
            block.pending.clear();
            block.excess.clear();
        }
        self.pending_blocks.clear();
        self.all_dirty = true;
    }

    /// `FSNamesystem.stopActiveServices` drops the replication queues.
    pub fn stand_down(&mut self) {
        self.clear_command_queues();
        self.queues_ready = false;
    }

    /// `BlockManager.initializeReplQueues`.
    pub fn initialize_repl_queues(&mut self) {
        self.queues_ready = true;
        self.all_dirty = true;
        self.schedule();
    }

    /// `sendHeartbeat`. An unknown or dead node is told to register.
    /// Safe mode returns no replication or invalidate commands and does not
    /// drain queues that were already built.
    pub fn send_heartbeat(&mut self, uuid: &str) -> Result<Vec<DatanodeCommand>, HdfsError> {
        self.tick();
        let safemode = self.in_safemode();
        let Some(node) = self.nodes.get_mut(uuid) else {
            return Ok(vec![DatanodeCommand::Register]);
        };
        if !node.alive {
            return Ok(vec![DatanodeCommand::Register]);
        }
        node.last = self.now_ms;
        if safemode {
            return Ok(Vec::new());
        }
        let mut commands = Vec::new();
        for _ in 0..MAX_STREAMS {
            if let Some(command) = node.transfers.pop_front() {
                commands.push(command);
            }
        }
        let limit = self.invalidate_limit.max(1);
        for _ in 0..limit {
            if let Some(inv) = node.invalidates.pop_front() {
                node.invalidates_set.remove(&(inv.id, inv.stamp));
                commands.push(DatanodeCommand::Invalidate {
                    block: inv.id,
                    bytes: inv.bytes,
                    stamp: inv.stamp,
                });
                if node.invalidates.is_empty() {
                    node.clear_invalidates();
                }
            }
        }
        Ok(commands)
    }

    /// `blockReport`. The first report from a storage drops blocks the
    /// namespace does not own and does not remove anything. A later report
    /// diffs: replicas the report omits are removed (`BlockManager.java`
    /// 2952 and 3196, `DatanodeStorageInfo.receivedBlockReport`). While safe
    /// mode is on, that later report is discarded only when
    /// `blockReportCount` is already above 0. Re-register zeros the count,
    /// so the next report is applied and still diffs.
    #[must_use]
    pub fn stamp_conflicts(&self, block: u64, bytes: u64, stamp: u64) -> bool {
        self.blocks.get(&block).is_some_and(|tracked| {
            tracked.bytes != 0 && (tracked.bytes != bytes || tracked.stamp != stamp)
        })
    }

    pub fn block_report(
        &mut self,
        uuid: &str,
        storage: &str,
        blocks: &[ReportedBlock],
    ) -> Result<(), HdfsError> {
        self.tick();
        self.require_alive(uuid)?;
        let (first, open) = self
            .nodes
            .get(uuid)
            .map(|node| {
                (
                    !node.reported.contains(storage),
                    node.open_reports.contains(storage),
                )
            })
            .unwrap_or((true, false));
        if !first && !open && self.in_safemode() {
            return Ok(());
        }
        if let Some(node) = self.nodes.get_mut(uuid) {
            node.reported.insert(storage.to_string());
            node.open_reports.remove(storage);
        }
        if first {
            for &(id, bytes, stamp) in blocks {
                self.add_replica(uuid, storage, id, bytes, stamp, false);
            }
        } else {
            let reported: BTreeSet<u64> = blocks.iter().map(|item| item.0).collect();
            let known: Vec<u64> = self.blocks.keys().copied().collect();
            for id in known {
                let Some(block) = self.blocks.get_mut(&id) else {
                    continue;
                };
                let reported_id = block
                    .replicas
                    .get(uuid)
                    .filter(|replica| replica.storage == storage)
                    .map(|replica| match replica.block_index {
                        Some(idx) => hdfs_ec::internal_block_id(id, idx),
                        None => id,
                    });
                if let Some(expected_id) = reported_id {
                    if !reported.contains(&expected_id) {
                        block.replicas.remove(uuid);
                        block.excess.remove(uuid);
                        self.dirty_blocks.insert(id);
                    }
                }
            }
            for &(id, bytes, stamp) in blocks {
                self.add_replica(uuid, storage, id, bytes, stamp, true);
            }
        }
        for &(id, _, _) in blocks {
            self.drop_satisfied_corrupt_for(id);
        }
        self.tick();
        Ok(())
    }

    /// `blockReceivedAndDeleted`.
    pub fn block_received_and_deleted(
        &mut self,
        uuid: &str,
        storage: &str,
        block: u64,
        bytes: u64,
        stamp: u64,
        change: BlockChange,
    ) -> Result<(), HdfsError> {
        self.tick();
        self.require_alive(uuid)?;
        match change {
            BlockChange::Receiving => Ok(()),
            BlockChange::Received => {
                let lookup_id = if hdfs_ec::is_striped_block_id(block) {
                    hdfs_ec::block_group_id(block)
                } else {
                    block
                };
                self.placement.release(lookup_id, uuid);
                self.clear_pending(uuid, lookup_id, stamp);
                self.add_replica(uuid, storage, block, bytes, stamp, true);
                self.drop_satisfied_corrupt_for(lookup_id);
                Ok(())
            }
            BlockChange::Deleted => {
                let lookup_id = if hdfs_ec::is_striped_block_id(block) {
                    hdfs_ec::block_group_id(block)
                } else {
                    block
                };
                if let Some(tracked) = self.blocks.get_mut(&lookup_id) {
                    tracked.replicas.remove(uuid);
                    tracked.excess.remove(uuid);
                    self.dirty_blocks.insert(lookup_id);
                }
                Ok(())
            }
        }
    }

    /// `errorReport`. `FATAL_DISK_ERROR` removes the node's replicas so the
    /// block can be reconstructed.
    pub fn error_report(&mut self, uuid: &str, code: u32, message: &str) {
        self.errors.push(DatanodeError {
            uuid: uuid.to_string(),
            code,
            message: message.to_string(),
        });
        match code {
            ERROR_NOTIFY | ERROR_DISK | ERROR_INVALID_BLOCK => {}
            ERROR_FATAL_DISK => self.kill_node(uuid),
            _ => {}
        }
    }

    /// Drop pending transfers whose timeout has passed. Does not choose new
    /// sources. `schedule` does both.
    pub fn reap_pending(&mut self) {
        self.tick();
        self.expire_pending();
    }

    /// Drop pending transfers that have waited out the timeout, then queue
    /// under- and over-replicated work. Safe mode does not hand commands to
    /// datanodes; the under count is still recorded once queues are live.
    pub fn schedule(&mut self) {
        self.tick();
        self.expire_pending();
        if self.in_safemode() {
            return;
        }
        if self.all_dirty {
            self.all_dirty = false;
            self.dirty_blocks.clear();
            self.rescan_cursor = None;
            self.last_rescan_done_ms = self.now_ms;
            let ids: Vec<u64> = self.blocks.keys().copied().collect();
            for id in ids {
                self.schedule_one(id);
            }
            return;
        }
        let dirty = std::mem::take(&mut self.dirty_blocks);
        for &id in &dirty {
            self.schedule_one(id);
        }
        self.rescan_slice(&dirty);
    }

    /// Low-frequency bounded-slice safety net: sweeps the full block map in
    /// small slices (`rescan_slice_size`) every `rescan_interval_ms` so any
    /// block whose dirty mark was missed is still repaired without holding the
    /// NameNode write lock for a full scan.
    fn rescan_slice(&mut self, already_scheduled: &BTreeSet<u64>) {
        if self.rescan_slice_size == 0 || self.blocks.is_empty() {
            self.rescan_cursor = None;
            return;
        }
        if self.rescan_cursor.is_none() {
            if self.now_ms.saturating_sub(self.last_rescan_done_ms) < self.rescan_interval_ms {
                return;
            }
            self.rescan_cursor = self.blocks.keys().next().copied();
        }
        let Some(start) = self.rescan_cursor else {
            return;
        };
        let slice: Vec<u64> = self
            .blocks
            .range(start..)
            .take(self.rescan_slice_size)
            .map(|(&id, _)| id)
            .collect();
        let next = slice.last().and_then(|&last| {
            self.blocks
                .range((Bound::Excluded(last), Bound::Unbounded))
                .next()
                .map(|(&id, _)| id)
        });
        if let Some(next_id) = next {
            self.rescan_cursor = Some(next_id);
        } else {
            self.rescan_cursor = None;
            self.last_rescan_done_ms = self.now_ms;
        }
        for id in slice {
            if !already_scheduled.contains(&id) {
                self.schedule_one(id);
            }
        }
    }

    #[must_use]
    pub fn has_expired_datanode_at(&self, now_ms: u64) -> bool {
        let expire = self.expire_ms();
        if expire == 0 {
            return false;
        }
        self.nodes
            .values()
            .any(|node| node.alive && now_ms.saturating_sub(node.last) >= expire)
    }

    /// Remove nodes that missed the heartbeat expire interval, and their replicas.
    /// `HeartbeatManager.heartbeatCheck` skips startup safe mode.
    pub fn expire_dead(&mut self) {
        self.tick();
        let expire = self.expire_ms();
        let now = self.now_ms;
        let dead: Vec<String> = self
            .nodes
            .iter()
            .filter(|(_, node)| node.alive && now.saturating_sub(node.last) >= expire)
            .map(|(uuid, _)| uuid.clone())
            .collect();
        for uuid in dead {
            tracing::info!(datanode = %uuid, "datanode dead");
            self.kill_node(&uuid);
        }
    }

    /// `DatanodeDescriptor.startDecommission`. A dead node is decommissioned
    /// immediately (`HeartbeatManager.startDecommission`).
    pub fn start_decommission(&mut self, uuid: &str) {
        let Some(node) = self.nodes.get_mut(uuid) else {
            return;
        };
        if matches!(
            node.admin,
            AdminState::DecommissionInProgress | AdminState::Decommissioned
        ) {
            return;
        }
        node.maintenance_expire_ms = None;
        if !node.alive {
            node.admin = AdminState::Decommissioned;
            tracing::info!(datanode = %uuid, "datanode decommissioned");
            return;
        }
        node.admin = AdminState::DecommissionInProgress;
        self.all_dirty = true;
        tracing::info!(datanode = %uuid, "datanode decommission in progress");
    }

    /// `DatanodeDescriptor.stopDecommission`. The node returns to NORMAL.
    pub fn stop_decommission(&mut self, uuid: &str) {
        let Some(node) = self.nodes.get_mut(uuid) else {
            return;
        };
        if !matches!(
            node.admin,
            AdminState::DecommissionInProgress | AdminState::Decommissioned
        ) {
            return;
        }
        node.admin = AdminState::Normal;
        self.all_dirty = true;
        tracing::info!(datanode = %uuid, "datanode recommissioned");
    }

    /// `DatanodeAdminManager.startMaintenance`. Updates expiry even when
    /// already in maintenance. A dead node enters `IN_MAINTENANCE` immediately.
    pub fn start_maintenance(&mut self, uuid: &str, expire_ms: u64) {
        let Some(node) = self.nodes.get_mut(uuid) else {
            return;
        };
        node.maintenance_expire_ms = Some(expire_ms);
        if matches!(
            node.admin,
            AdminState::EnteringMaintenance | AdminState::InMaintenance
        ) {
            return;
        }
        if !node.alive {
            node.admin = AdminState::InMaintenance;
            self.all_dirty = true;
            tracing::info!(datanode = %uuid, expire_ms, "datanode in maintenance");
            return;
        }
        node.admin = AdminState::EnteringMaintenance;
        self.all_dirty = true;
        tracing::info!(datanode = %uuid, expire_ms, "datanode entering maintenance");
    }

    /// `DatanodeAdminManager.stopMaintenance`. Returns the node to NORMAL.
    /// If the node died while in maintenance, its preserved replicas are now
    /// removed so normal reconstruction can replace them.
    pub fn stop_maintenance(&mut self, uuid: &str) {
        let drop_dead_replicas = {
            let Some(node) = self.nodes.get_mut(uuid) else {
                return;
            };
            if !matches!(
                node.admin,
                AdminState::EnteringMaintenance | AdminState::InMaintenance
            ) {
                return;
            }
            node.admin = AdminState::Normal;
            node.maintenance_expire_ms = None;
            !node.alive
        };
        if drop_dead_replicas {
            self.remove_node_replicas(uuid);
        }
        self.all_dirty = true;
        tracing::info!(datanode = %uuid, "datanode maintenance stopped");
    }

    /// Return `maintenanceExpireTimeInMS` if configured for this node.
    #[must_use]
    pub fn maintenance_expire_ms(&self, uuid: &str) -> Option<u64> {
        self.nodes.get(uuid).and_then(|n| n.maintenance_expire_ms)
    }

    /// Expire maintenance nodes whose `maintenanceExpireTimeInMS` has passed,
    /// and transition `ENTERING_MAINTENANCE` nodes to `IN_MAINTENANCE` once
    /// every block they hold has at least `min_maintenance_replication` live
    /// in-service replicas.
    pub fn finish_maintenance(&mut self) {
        let now = self.wall_now_ms();
        let expired: Vec<String> = self
            .nodes
            .iter()
            .filter(|(_, node)| {
                matches!(
                    node.admin,
                    AdminState::EnteringMaintenance | AdminState::InMaintenance
                ) && node.maintenance_expire_ms.is_some_and(|exp| exp <= now)
            })
            .map(|(uuid, _)| uuid.clone())
            .collect();
        for uuid in expired {
            tracing::info!(datanode = %uuid, "datanode maintenance expired");
            self.stop_maintenance(&uuid);
        }

        let entering: Vec<String> = self
            .nodes
            .iter()
            .filter(|(_, node)| node.admin == AdminState::EnteringMaintenance)
            .map(|(uuid, _)| uuid.clone())
            .collect();
        for uuid in entering {
            if self.maintenance_ready(&uuid) {
                if let Some(node) = self.nodes.get_mut(&uuid) {
                    node.admin = AdminState::InMaintenance;
                }
                self.all_dirty = true;
                tracing::info!(datanode = %uuid, "datanode in maintenance");
            }
        }
    }

    /// DataNode admin state counts for `FSNamesystemState` JMX.
    #[must_use]
    pub fn admin_node_counts(&self) -> AdminNodeCounts {
        let mut counts = AdminNodeCounts::default();
        for node in self.nodes.values() {
            match (node.admin, node.alive) {
                (AdminState::Normal, true) => counts.in_service_live += 1,
                (AdminState::DecommissionInProgress, _) => counts.decommissioning += 1,
                (AdminState::Decommissioned, true) => counts.decom_live += 1,
                (AdminState::Decommissioned, false) => counts.decom_dead += 1,
                (AdminState::EnteringMaintenance, _) => counts.entering_maintenance += 1,
                (AdminState::InMaintenance, true) => counts.in_maintenance_live += 1,
                (AdminState::InMaintenance, false) => counts.in_maintenance_dead += 1,
                (AdminState::Normal, false) => {}
            }
        }
        counts
    }

    #[must_use]
    pub fn admin_state(&self, uuid: &str) -> AdminState {
        self.nodes
            .get(uuid)
            .map(|node| node.admin)
            .unwrap_or(AdminState::Normal)
    }

    /// Mark decommissioning nodes DECOMMISSIONED once every block they hold
    /// has enough live replicas on nodes that are still in service.
    pub fn finish_decommission(&mut self) {
        let pending: Vec<String> = self
            .nodes
            .iter()
            .filter(|(_, node)| node.admin == AdminState::DecommissionInProgress)
            .map(|(uuid, _)| uuid.clone())
            .collect();
        for uuid in pending {
            if self.decommission_ready(&uuid) {
                if let Some(node) = self.nodes.get_mut(&uuid) {
                    node.admin = AdminState::Decommissioned;
                }
                tracing::info!(datanode = %uuid, "datanode decommissioned");
            }
        }
    }

    /// Live nodes that may receive a new replica or a client write.
    #[must_use]
    pub fn in_service_nodes(&self) -> Vec<String> {
        self.nodes
            .iter()
            .filter(|(_, node)| node.alive && node.admin == AdminState::Normal)
            .map(|(uuid, _)| uuid.clone())
            .collect()
    }

    #[must_use]
    pub fn in_safemode(&self) -> bool {
        match self.mode {
            Mode::Off => false,
            // Stay until `tick` moves to `Off`. Java's monitor will not
            // leave while the block threshold is missed
            // (`BlockManagerSafeMode.java` `canLeave`, 697-708).
            Mode::Extension(_) => true,
            Mode::Pending | Mode::Unset => !self.thresholds_met(),
        }
    }

    /// Blocks still short of the file's replication after pending transfers.
    /// Zero until safe mode has initialized the queues.
    #[must_use]
    pub fn under_replicated(&self) -> usize {
        if !self.queues_ready {
            return 0;
        }
        let ids: Vec<u64> = self.blocks.keys().copied().collect();
        ids.into_iter()
            .filter(|id| {
                let block = &self.blocks[id];
                self.is_under_replicated(block)
            })
            .count()
    }

    /// Live block health counters matching Hadoop `FSNamesystem` / `FSNamesystemState`.
    #[must_use]
    pub fn block_health(&self) -> BlockHealth {
        let scheduled_replication_blocks: u64 =
            self.nodes.values().map(|n| n.transfers.len() as u64).sum();
        let mut health = BlockHealth {
            pending_deletion_blocks: self.pending_deletion_blocks(),
            scheduled_replication_blocks,
            ..BlockHealth::default()
        };
        for (&id, tracked) in &self.blocks {
            let census = self.replica_census(id);
            if census.corrupt > 0 {
                health.corrupt_blocks += 1;
            }
            if !tracked.pending.is_empty() {
                health.pending_replication_blocks += 1;
            }
            if tracked.complete {
                if census.total() == 0 {
                    health.missing_blocks += 1;
                    if tracked.replication == 1 {
                        health.missing_repl_one_blocks += 1;
                    }
                }
                if self.is_under_replicated(tracked) {
                    health.under_replicated_blocks += 1;
                }
            }
        }
        health
    }

    /// Record the latest failed-volume summary reported by one DataNode.
    pub fn note_volume_failures(&mut self, uuid: &str, report: VolumeFailureReport) {
        if let Some(node) = self.nodes.get_mut(uuid) {
            node.volume_failures = report;
        }
    }

    /// Latest failed-volume summary for one DataNode.
    #[must_use]
    pub fn node_volume_failures(&self, uuid: &str) -> VolumeFailureReport {
        self.nodes
            .get(uuid)
            .map(|node| node.volume_failures.clone())
            .unwrap_or_default()
    }

    /// Cluster-wide `(VolumeFailuresTotal, EstimatedCapacityLostTotal)` across all nodes.
    #[must_use]
    pub fn volume_failures_total(&self) -> (u64, u64) {
        let mut failures = 0u64;
        let mut capacity_lost = 0u64;
        for node in self.nodes.values() {
            failures = failures.saturating_add(u64::from(node.volume_failures.failed_volumes));
            capacity_lost =
                capacity_lost.saturating_add(node.volume_failures.estimated_capacity_lost_total);
        }
        (failures, capacity_lost)
    }

    /// Blocks queued for invalidation, matching `getPendingDeletionBlocksCount`.
    #[must_use]
    pub fn pending_deletion_blocks(&self) -> u64 {
        self.nodes
            .values()
            .map(|node| node.invalidates.len() as u64)
            .sum()
    }

    /// Blocks with at least one excess replica.
    #[must_use]
    pub fn excess_blocks(&self) -> usize {
        self.blocks
            .values()
            .filter(|block| !block.excess.is_empty())
            .count()
    }

    /// Live replicas. Excess and corrupt replicas are stored but are not live.
    #[must_use]
    pub fn live_replicas(&self, block: u64) -> usize {
        self.blocks
            .get(&block)
            .map(|tracked| self.service_replicas(tracked))
            .unwrap_or(0)
    }

    /// Replica counts `NamenodeFsck` and `LocatedBlock.corrupt` read.
    ///
    /// `live` is alive, in service, and not corrupt, including excess copies.
    /// `corrupt` is every stored replica whose length or stamp disagrees.
    /// Hadoop marks a replicated `LocatedBlock` corrupt only when every stored
    /// replica is corrupt.
    #[must_use]
    pub fn replica_census(&self, block: u64) -> ReplicaCensus {
        let Some(tracked) = self.blocks.get(&block) else {
            return ReplicaCensus::default();
        };
        let mut census = ReplicaCensus {
            stored: tracked.replicas.len(),
            ..ReplicaCensus::default()
        };
        for (uuid, replica) in &tracked.replicas {
            if replica.corrupt {
                census.corrupt += 1;
                continue;
            }
            let Some(node) = self.nodes.get(uuid) else {
                continue;
            };
            if !node.alive {
                if node.admin == AdminState::InMaintenance {
                    census.in_maintenance += 1;
                }
                continue;
            }
            match node.admin {
                AdminState::Normal => census.live += 1,
                AdminState::DecommissionInProgress => census.decommissioning += 1,
                AdminState::Decommissioned => census.decommissioned += 1,
                AdminState::EnteringMaintenance => census.entering_maintenance += 1,
                AdminState::InMaintenance => census.in_maintenance += 1,
            }
        }
        census
    }

    /// `BlockManager.createLocatedBlock`: corrupt when every stored replica is
    /// corrupt. An empty replica set is missing, not corrupt.
    #[must_use]
    pub fn block_corrupt(&self, block: u64) -> bool {
        let census = self.replica_census(block);
        census.stored > 0 && census.corrupt == census.stored
    }

    /// Locations a client may read. Corrupt replicas are omitted unless the
    /// whole block is corrupt, matching Hadoop 3.5.0 `createLocatedBlock`.
    #[must_use]
    pub fn readable_holders(&self, block: u64) -> Vec<String> {
        let Some(tracked) = self.blocks.get(&block) else {
            return Vec::new();
        };
        let all_corrupt = self.block_corrupt(block);
        let mut non_excess = Vec::new();
        let mut excess = Vec::new();
        for (uuid, replica) in &tracked.replicas {
            if (all_corrupt || !replica.corrupt)
                && self
                    .nodes
                    .get(uuid)
                    .is_none_or(|n| n.alive && n.admin != AdminState::InMaintenance)
            {
                if tracked.excess.contains(uuid) {
                    excess.push(uuid.clone());
                } else {
                    non_excess.push(uuid.clone());
                }
            }
        }
        if !non_excess.is_empty() {
            non_excess
        } else {
            excess
        }
    }

    /// Replicas stored on one DataNode.
    #[must_use]
    pub fn node_blocks(&self, uuid: &str) -> u64 {
        self.blocks
            .values()
            .filter(|tracked| tracked.replicas.contains_key(uuid))
            .count() as u64
    }

    /// Block ids stored on one DataNode, in id order.
    #[must_use]
    pub fn blocks_on_node(&self, uuid: &str) -> Vec<u64> {
        self.blocks
            .iter()
            .filter(|(_, tracked)| tracked.replicas.contains_key(uuid))
            .map(|(id, _)| *id)
            .collect()
    }

    /// Every node that still holds the block, excess and corrupt included.
    #[must_use]
    pub fn is_alive(&self, uuid: &str) -> bool {
        self.nodes.get(uuid).is_some_and(|n| n.alive)
    }

    pub fn holders(&self, block: u64) -> Vec<String> {
        self.blocks
            .get(&block)
            .map(|tracked| tracked.replicas.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// True when this DataNode's stored copy disagrees in length or stamp.
    #[must_use]
    pub fn replica_corrupt(&self, block: u64, uuid: &str) -> bool {
        self.blocks
            .get(&block)
            .and_then(|tracked| tracked.replicas.get(uuid))
            .is_some_and(|replica| replica.corrupt)
    }

    /// True when this replica is marked excess for the block.
    #[must_use]
    pub fn replica_excess(&self, block: u64, uuid: &str) -> bool {
        self.blocks
            .get(&block)
            .is_some_and(|tracked| tracked.excess.contains(uuid))
    }

    #[must_use]
    /// Uuids of registered nodes that are still alive, in order.
    pub fn live_nodes(&self) -> Vec<String> {
        self.nodes
            .iter()
            .filter(|(_, node)| node.alive)
            .map(|(uuid, _)| uuid.clone())
            .collect()
    }

    /// `DatanodeManager.getNumLiveDataNodes`: last heartbeat inside the
    /// expire interval. Does not wait for `alive` to be cleared.
    #[must_use]
    pub fn live_heartbeat_count(&self) -> usize {
        self.nodes
            .values()
            .filter(|node| !self.is_datanode_dead(node))
            .count()
    }

    /// `DatanodeManager.isDatanodeDead`.
    #[must_use]
    pub fn datanode_dead(&self, uuid: &str) -> bool {
        self.nodes
            .get(uuid)
            .is_none_or(|node| self.is_datanode_dead(node))
    }

    pub fn node_alive(&self, uuid: &str) -> Option<bool> {
        self.nodes.get(uuid).map(|node| node.alive)
    }

    /// `DatanodeDescriptor.getLastUpdateMonotonic`.
    #[must_use]
    pub fn node_last(&self, uuid: &str) -> u64 {
        self.nodes.get(uuid).map(|node| node.last).unwrap_or(0)
    }

    /// Failover `blockContentsStale` on every known storage. A node with no
    /// storage is not stale.
    #[must_use]
    pub fn node_stale(&self, uuid: &str) -> bool {
        self.nodes.get(uuid).is_some_and(|node| {
            !node.known.is_empty()
                && node
                    .known
                    .iter()
                    .all(|storage| node.contents_stale.contains(storage))
        })
    }

    pub fn note_heartbeat_at(&mut self, uuid: &str, at: u64) {
        let Some(node) = self.nodes.get_mut(uuid) else {
            return;
        };
        if node.alive {
            node.last = at;
        }
    }

    /// Pending reconstruction targets for one block.
    #[must_use]
    pub fn pending_count(&self, block: u64) -> usize {
        self.blocks
            .get(&block)
            .map(|tracked| tracked.pending.len())
            .unwrap_or(0)
    }

    #[must_use]
    pub fn errors(&self) -> &[DatanodeError] {
        &self.errors
    }

    pub fn locations(&self, block: BlockId) -> Result<(), HdfsError> {
        if self.blocks.contains_key(&block.get()) {
            Ok(())
        } else {
            Err(HdfsError::Protocol(format!(
                "block {} is not in the block map",
                block.get()
            )))
        }
    }

    fn expire_ms(&self) -> u64 {
        self.recheck_ms.saturating_mul(2) + 10 * 1000 * self.heartbeat_sec
    }

    /// Hadoop `isDatanodeDead`: last heartbeat older than the expire interval.
    fn is_datanode_dead(&self, node: &Node) -> bool {
        self.now_ms.saturating_sub(node.last) >= self.expire_ms()
    }

    fn thresholds_met(&self) -> bool {
        let total = self.blocks.len() as u64;
        let needed = Self::blocks_needed(total, self.threshold);
        let safe = self
            .blocks
            .values()
            .filter(|block| block.live_count() >= self.min_replicas as usize)
            .count() as u64;
        if safe < needed {
            return false;
        }
        // `BlockManagerSafeMode.areThresholdsMet` (594-601): only evaluate
        // live DataNode count when `datanodeThreshold > 0` and block threshold
        // is already met.
        if self.min_datanodes > 0 {
            let live = self.nodes.values().filter(|node| node.alive).count();
            if live < self.min_datanodes as usize {
                return false;
            }
        }
        true
    }

    fn tick(&mut self) {
        if self.mode == Mode::Unset {
            self.mode = if self.thresholds_met() {
                Mode::Off
            } else {
                Mode::Pending
            };
            if self.mode == Mode::Off {
                self.queues_ready = true;
                self.all_dirty = true;
            }
        }
        if self.mode == Mode::Pending && self.thresholds_met() {
            let total = self.blocks.len() as u64;
            if total > 0 && self.extension_ms > 0 {
                self.mode = Mode::Extension(self.now_ms.saturating_add(self.extension_ms));
            } else {
                self.mode = Mode::Off;
                self.all_dirty = true;
            }
            self.queues_ready = true;
        }
        if let Mode::Extension(until) = self.mode {
            if self.now_ms >= until && self.thresholds_met() {
                self.mode = Mode::Off;
                self.all_dirty = true;
            }
        }
    }

    fn add_replica(
        &mut self,
        uuid: &str,
        storage: &str,
        id: u64,
        bytes: u64,
        stamp: u64,
        invalidate_unknown: bool,
    ) {
        let (lookup_id, block_index) = if hdfs_ec::is_striped_block_id(id) {
            (hdfs_ec::block_group_id(id), Some(hdfs_ec::block_index(id)))
        } else {
            (id, None)
        };
        let Some(block) = self.blocks.get_mut(&lookup_id) else {
            if invalidate_unknown && !self.in_safemode() {
                self.queue_invalidate(uuid, InvalidatedBlock { id, bytes, stamp });
            }
            return;
        };
        let already_corrupt = block
            .replicas
            .get(uuid)
            .is_some_and(|prev| prev.corrupt && prev.bytes == bytes && prev.stamp == stamp);
        let expected_bytes = match (&block.ec_policy, block_index) {
            (Some(pol), Some(idx)) => hdfs_ec::internal_block_length(
                block.bytes,
                pol.cell_size,
                pol.num_data_units,
                u32::from(idx),
            ),
            _ => block.bytes,
        };
        let corrupt = already_corrupt
            || (block.complete
                && block.bytes != 0
                && (expected_bytes != bytes || block.stamp != stamp));
        block.replicas.insert(
            uuid.to_string(),
            Replica {
                storage: storage.to_string(),
                bytes,
                stamp,
                corrupt,
                block_index,
            },
        );
        self.dirty_blocks.insert(lookup_id);
    }

    /// `BlockManager.findAndMarkBlockAsCorrupt`: mark a specific replica on
    /// `uuid` corrupt (e.g. from `reportBadBlocks`), invalidate it once enough
    /// good copies exist, or schedule re-replication immediately.
    ///
    /// Matches Hadoop 3.5.0: reports carrying a stale generation stamp
    /// (`reported_stamp != block.stamp`) are ignored rather than marking a newer
    /// good replica corrupt.
    pub fn mark_replica_corrupt(
        &mut self,
        id: u64,
        uuid: &str,
        reported_stamp: Option<u64>,
    ) -> bool {
        self.tick();
        let marked = if let Some(block) = self.blocks.get_mut(&id) {
            if let Some(gs) = reported_stamp {
                if gs != 0 && block.stamp != 0 && gs != block.stamp {
                    return false;
                }
            }
            if let Some(replica) = block.replicas.get_mut(uuid) {
                replica.corrupt = true;
                block.excess.remove(uuid);
                true
            } else {
                false
            }
        } else {
            false
        };
        if !marked {
            return false;
        }
        self.dirty_blocks.insert(id);
        self.drop_satisfied_corrupt_for(id);
        if !self.in_safemode() {
            self.schedule_one(id);
        }
        true
    }

    fn drop_satisfied_corrupt_for(&mut self, id: u64) {
        let corrupt_replicas: Vec<(String, u64, u64, Option<u8>)> = {
            let Some(block) = self.blocks.get(&id) else {
                return;
            };
            // Hadoop BlockManager: never invalidate a corrupt replica unless at
            // least one good live replica exists and target replication is met.
            let live = self.service_replicas(block);
            if live == 0 || live < block.replication as usize {
                return;
            }
            block
                .replicas
                .iter()
                .filter(|(_, replica)| replica.corrupt)
                .map(|(uuid, replica)| {
                    (
                        uuid.clone(),
                        replica.bytes,
                        replica.stamp,
                        replica.block_index,
                    )
                })
                .collect()
        };
        if corrupt_replicas.is_empty() {
            return;
        }
        if let Some(block) = self.blocks.get_mut(&id) {
            for (uuid, _, _, _) in &corrupt_replicas {
                block.replicas.remove(uuid);
                block.excess.remove(uuid);
            }
        }
        let targets: Vec<(String, u64, u64, u64)> = corrupt_replicas
            .into_iter()
            .map(|(uuid, bytes, stamp, block_index)| {
                let inv_id = match block_index {
                    Some(idx) => hdfs_ec::internal_block_id(id, idx),
                    None => id,
                };
                (uuid, inv_id, bytes, stamp)
            })
            .collect();
        for (uuid, inv_id, bytes, stamp) in targets {
            self.queue_invalidate(
                &uuid,
                InvalidatedBlock {
                    id: inv_id,
                    bytes,
                    stamp,
                },
            );
        }
        self.dirty_blocks.insert(id);
    }

    /// `DatanodeManager.setDatanodeDead` for a disallowed heartbeat.
    pub fn mark_dead(&mut self, uuid: &str) {
        self.kill_node(uuid);
    }

    fn remove_node_replicas(&mut self, uuid: &str) {
        let ids: Vec<u64> = self.blocks.keys().copied().collect();
        for id in ids {
            if let Some(block) = self.blocks.get_mut(&id) {
                let removed_replica = block.replicas.remove(uuid).is_some();
                let removed_excess = block.excess.remove(uuid);
                if removed_replica || removed_excess {
                    self.dirty_blocks.insert(id);
                }
            }
        }
    }

    fn kill_node(&mut self, uuid: &str) {
        // Hadoop `HeartbeatManager.removeDeadDatanode`: an `IN_MAINTENANCE`
        // node keeps its replicas while down so blocks are not re-replicated.
        let keep_replicas = self
            .nodes
            .get(uuid)
            .is_some_and(|node| node.admin == AdminState::InMaintenance);
        if !keep_replicas {
            self.remove_node_replicas(uuid);
        }
        if let Some(node) = self.nodes.get_mut(uuid) {
            node.alive = false;
            node.transfers.clear();
            node.clear_invalidates();
        }
        self.all_dirty = true;
    }

    /// `pendingReconstruction.decrement` when the target reports the block
    /// with the generation stamp the namespace has.
    fn clear_pending(&mut self, uuid: &str, block: u64, stamp: u64) {
        let Some(tracked) = self.blocks.get_mut(&block) else {
            return;
        };
        if tracked.stamp != 0 && tracked.stamp != stamp {
            return;
        }
        tracked.pending.retain(|pending| pending.target != uuid);
        if tracked.pending.is_empty() {
            self.pending_blocks.remove(&block);
        }
        let block_id = block;
        for node in self.nodes.values_mut() {
            node.transfers.retain(|command| match command {
                DatanodeCommand::Transfer { block, target } => {
                    !(*block == block_id && target == uuid)
                }
                DatanodeCommand::Invalidate { .. }
                | DatanodeCommand::Register
                | DatanodeCommand::EcReconstruction { .. } => true,
            });
        }
    }

    fn expire_pending(&mut self) {
        if self.pending_blocks.is_empty() {
            return;
        }
        let now = self.now_ms;
        let timeout = self.pending_ms;
        let mut finished = Vec::new();
        for &id in &self.pending_blocks {
            if let Some(block) = self.blocks.get_mut(&id) {
                let before = block.pending.len();
                block
                    .pending
                    .retain(|pending| now.saturating_sub(pending.at) < timeout);
                if block.pending.len() != before {
                    self.dirty_blocks.insert(id);
                }
                if block.pending.is_empty() {
                    finished.push(id);
                }
            } else {
                finished.push(id);
            }
        }
        for id in finished {
            self.pending_blocks.remove(&id);
        }
    }

    fn schedule_one(&mut self, id: u64) {
        let Some(block) = self.blocks.get(&id) else {
            return;
        };
        if !block.complete {
            return;
        }
        if let Some(policy) = block.ec_policy.clone() {
            self.schedule_one_striped(id, &policy);
            return;
        }
        let replication = block.replication;
        let (bytes, stamp) = (block.bytes, block.stamp);
        if self.is_under_replicated(block) {
            if let Some(target) = self.transfer_target(id) {
                if let Some(source) = self.transfer_source(id) {
                    self.enqueue_transfer(&source, id, &target);
                }
            }
        }
        while self.live_replicas(id) > replication as usize {
            let Some(victim) = self.excess_victim(id) else {
                break;
            };
            if let Some(block) = self.blocks.get_mut(&id) {
                block.excess.insert(victim.clone());
            }
            self.queue_invalidate(&victim, InvalidatedBlock { id, bytes, stamp });
        }
        if let Some(block) = self.blocks.get(&id) {
            let still_under = self.is_under_replicated(block);
            let still_over = self.live_replicas(id) > block.replication as usize;
            if still_under || still_over {
                self.dirty_blocks.insert(id);
            }
        }
    }

    fn schedule_one_striped(&mut self, group_id: u64, policy: &hdfs_ec::EcPolicy) {
        let Some(block) = self.blocks.get(&group_id) else {
            return;
        };
        if !block.pending.is_empty() {
            return;
        }
        let real_data =
            hdfs_ec::real_data_block_num(block.bytes, policy.cell_size, policy.num_data_units);
        if real_data == 0 {
            return;
        }
        let real_total = real_data + policy.num_parity_units;
        let mut live_by_idx: BTreeMap<u8, String> = BTreeMap::new();
        let mut used_nodes: BTreeSet<String> = BTreeSet::new();
        for (uuid, rep) in &block.replicas {
            if rep.corrupt {
                continue;
            }
            let alive = self
                .nodes
                .get(uuid)
                .is_some_and(|n| n.alive && n.admin == AdminState::Normal);
            if !alive {
                continue;
            }
            used_nodes.insert(uuid.clone());
            if let Some(idx) = rep.block_index {
                live_by_idx.entry(idx).or_insert_with(|| uuid.clone());
            }
        }
        let live_count = live_by_idx.len() as u32;
        // Need at least real_data live internal blocks to decode, and < real_total to need reconstruction
        if live_count < real_data || live_count >= real_total {
            return;
        }
        let missing = (real_total - live_count) as usize;
        let mut targets: Vec<String> = self
            .nodes
            .iter()
            .filter(|(uuid, n)| {
                n.alive && n.admin == AdminState::Normal && !used_nodes.contains(*uuid)
            })
            .map(|(uuid, n)| (n.transfers.len(), uuid.clone()))
            .collect::<Vec<_>>()
            .into_iter()
            .map(|(_, u)| u)
            .take(missing)
            .collect();
        if targets.is_empty() {
            return;
        }
        let sources: Vec<(String, u8)> = live_by_idx.into_iter().map(|(idx, u)| (u, idx)).collect();
        let coordinator = sources[0].0.clone();
        let (bytes, stamp) = (block.bytes, block.stamp);
        let now = self.now_ms;
        if let Some(block_mut) = self.blocks.get_mut(&group_id) {
            for t in &targets {
                block_mut.pending.push(Pending {
                    target: t.clone(),
                    at: now,
                });
            }
        }
        self.pending_blocks.insert(group_id);
        if let Some(node) = self.nodes.get_mut(&coordinator) {
            node.transfers.push_back(DatanodeCommand::EcReconstruction {
                group_id,
                stamp,
                bytes,
                policy: policy.clone(),
                sources,
                targets: std::mem::take(&mut targets),
            });
        }
    }

    pub(crate) fn recheck_placement(&mut self) {
        self.all_dirty = true;
    }

    fn transfer_source(&self, id: u64) -> Option<String> {
        let block = self.blocks.get(&id)?;
        block
            .replicas
            .iter()
            .filter_map(|(uuid, replica)| {
                if replica.corrupt || block.excess.contains(uuid) {
                    return None;
                }
                let node = self.nodes.get(uuid)?;
                if node.alive && node.admin != AdminState::InMaintenance {
                    Some((node.transfers.len(), uuid))
                } else {
                    None
                }
            })
            .min_by_key(|(queued, _)| *queued)
            .map(|(_, uuid)| uuid.clone())
    }

    pub(crate) fn transfer_target(&self, id: u64) -> Option<String> {
        let block = self.blocks.get(&id)?;
        let pending: BTreeSet<&str> = block
            .pending
            .iter()
            .map(|item| item.target.as_str())
            .collect();
        self.nodes
            .iter()
            .find(|(uuid, node)| {
                node.alive
                    && node.admin == AdminState::Normal
                    && !block.replicas.contains_key(*uuid)
                    && !pending.contains(uuid.as_str())
                    && self.placement.fits(uuid, block.bytes)
            })
            .map(|(uuid, _)| uuid.clone())
    }

    /// Hadoop 3.5.0 `BlockPlacementPolicyDefault.chooseReplicasToDelete`:
    /// when the replicas span exactly two racks, prefer a replica on a rack
    /// holding more than one copy; then a node with a stale heartbeat, then
    /// the node with the least remaining space. The delete hint is not
    /// applied: excess is chosen later in `schedule`, after the hint from
    /// `blockReceivedAndDeleted` is gone.
    fn excess_victim(&self, id: u64) -> Option<String> {
        let block = self.blocks.get(&id)?;
        let eligible: Vec<(&String, &str, &str)> = block
            .replicas
            .iter()
            .filter_map(|(uuid, replica)| {
                let node = self.nodes.get(uuid)?;
                if !replica.corrupt
                    && !block.excess.contains(uuid)
                    && node.alive
                    && node.admin == AdminState::Normal
                {
                    Some((uuid, replica.storage.as_str(), node.rack.as_str()))
                } else {
                    None
                }
            })
            .collect();
        if eligible.is_empty() {
            return None;
        }
        let mut rack_counts: BTreeMap<&str, usize> = BTreeMap::new();
        for &(_, _, rack) in &eligible {
            *rack_counts.entry(rack).or_insert(0) += 1;
        }
        // Hadoop `pickupReplicaSet`: prefer replicas on a rack that holds more
        // than one copy only when the replicas span exactly two racks.
        let prefer_multi_rack =
            rack_counts.len() == 2 && rack_counts.values().any(|&count| count > 1);
        let candidates: Vec<(&String, &str)> = eligible
            .iter()
            .filter(|&&(_, _, rack)| !prefer_multi_rack || rack_counts[rack] > 1)
            .map(|&(uuid, storage, _)| (uuid, storage))
            .collect();
        // Hadoop `chooseReplicaToDelete`: a node whose last heartbeat is older
        // than heartbeatInterval * tolerateHeartbeatMultiplier (default 4)
        // goes first, oldest first; otherwise the replica's storage with the
        // least remaining space (`storage.getRemaining()`).
        let tolerate_ms = self.heartbeat_sec.saturating_mul(1000).saturating_mul(4);
        let stale = candidates
            .iter()
            .copied()
            .filter(|(uuid, _)| {
                self.nodes
                    .get(*uuid)
                    .is_some_and(|node| self.now_ms.saturating_sub(node.last) > tolerate_ms)
            })
            .min_by_key(|(uuid, _)| {
                (
                    self.nodes.get(*uuid).map_or(0, |node| node.last),
                    uuid.as_str(),
                )
            })
            .map(|(uuid, _)| uuid);
        stale
            .or_else(|| {
                candidates
                    .into_iter()
                    .min_by_key(|(uuid, storage)| {
                        (
                            self.placement.storage_remaining_bytes(uuid, storage),
                            uuid.as_str(),
                        )
                    })
                    .map(|(uuid, _)| uuid)
            })
            .cloned()
    }

    /// Replicas that count toward the file's replication: alive, in service,
    /// not corrupt, and not already chosen as excess.
    fn service_replicas(&self, block: &Tracked) -> usize {
        block
            .replicas
            .iter()
            .filter(|(uuid, replica)| {
                !replica.corrupt
                    && !block.excess.contains(*uuid)
                    && self
                        .nodes
                        .get(*uuid)
                        .is_some_and(|node| node.alive && node.admin == AdminState::Normal)
            })
            .count()
    }

    /// Non-corrupt replicas on `ENTERING_MAINTENANCE` (alive) or
    /// `IN_MAINTENANCE` (alive or dead) nodes.
    fn maintenance_replicas(&self, block: &Tracked) -> usize {
        block
            .replicas
            .iter()
            .filter(|(uuid, replica)| {
                !replica.corrupt
                    && self.nodes.get(*uuid).is_some_and(|node| {
                        node.admin == AdminState::InMaintenance
                            || (node.admin == AdminState::EnteringMaintenance && node.alive)
                    })
            })
            .count()
    }

    fn min_maintenance_target(&self, block: &Tracked) -> usize {
        block.replication.min(self.min_maintenance_replication) as usize
    }

    /// True when the block needs reconstruction, respecting maintenance mode:
    /// - Always needs at least `min(replication, min_maintenance_replication)` live in-service copies.
    /// - Otherwise, `live + maintenance + pending >= replication` is sufficient (no re-replication).
    fn is_under_replicated(&self, block: &Tracked) -> bool {
        let live = self.service_replicas(block);
        let pending = block.pending.len();
        if live + pending < self.min_maintenance_target(block) {
            return true;
        }
        let maint = self.maintenance_replicas(block);
        live + maint + pending < block.replication as usize
    }

    fn maintenance_ready(&self, uuid: &str) -> bool {
        let Some(node) = self.nodes.get(uuid) else {
            return false;
        };
        if !node.check_reported() {
            return false;
        }
        for block in self.blocks.values() {
            if !block.complete || !block.replicas.contains_key(uuid) {
                continue;
            }
            if self.service_replicas(block) < self.min_maintenance_target(block) {
                return false;
            }
        }
        true
    }

    fn decommission_ready(&self, uuid: &str) -> bool {
        let Some(node) = self.nodes.get(uuid) else {
            return false;
        };
        if !node.check_reported() {
            return false;
        }
        for (id, block) in &self.blocks {
            if !block.replicas.contains_key(uuid) {
                continue;
            }
            if self.service_replicas(block) < block.replication as usize {
                let _ = id;
                return false;
            }
        }
        true
    }

    fn enqueue_transfer(&mut self, source: &str, block: u64, target: &str) {
        let now = self.now_ms;
        let Some(node) = self.nodes.get_mut(source) else {
            return;
        };
        if node.transfers.len() >= MAX_STREAMS {
            return;
        }
        if node.transfers.iter().any(|command| match command {
            DatanodeCommand::Transfer { block: queued, .. } => *queued == block,
            DatanodeCommand::Invalidate { .. }
            | DatanodeCommand::Register
            | DatanodeCommand::EcReconstruction { .. } => false,
        }) {
            return;
        }
        tracing::info!(block_id = block, source, target, "DNA_TRANSFER queued");
        self.placement.schedule(block, target);
        node.transfers.push_back(DatanodeCommand::Transfer {
            block,
            target: target.to_string(),
        });
        if let Some(tracked) = self.blocks.get_mut(&block) {
            tracked.pending.push(Pending {
                target: target.to_string(),
                at: now,
            });
            self.pending_blocks.insert(block);
        }
    }

    fn queue_invalidate(&mut self, uuid: &str, block: InvalidatedBlock) {
        if self.in_safemode() {
            return;
        }
        self.enqueue_invalidate(uuid, block);
    }

    /// Queue an invalidation after the caller has checked safe mode.
    fn enqueue_invalidate(&mut self, uuid: &str, block: InvalidatedBlock) {
        let Some(node) = self.nodes.get_mut(uuid) else {
            return;
        };
        if !node.invalidates_set.insert((block.id, block.stamp)) {
            return;
        }
        tracing::debug!(
            block_id = block.id,
            stamp = block.stamp,
            datanode = %uuid,
            "DNA_INVALIDATE queued"
        );
        node.invalidates.push_back(block);
    }

    fn require_alive(&self, uuid: &str) -> Result<(), HdfsError> {
        match self.nodes.get(uuid) {
            Some(node) if node.alive => Ok(()),
            Some(_) => Err(HdfsError::Protocol(format!("{uuid} is not alive"))),
            None => Err(HdfsError::Protocol(format!("{uuid} is not registered"))),
        }
    }

    pub(crate) fn set_node_rack(&mut self, uuid: &str, rack: &str) {
        if let Some(node) = self.nodes.get_mut(uuid) {
            node.rack = rack.to_string();
        }
    }
}

impl Node {
    /// Empty the invalidation queue. Return large allocations to the allocator
    /// so a burst of deletions does not permanently occupy memory on small
    /// NameNodes; keep small queues to avoid reallocating every heartbeat.
    fn clear_invalidates(&mut self) {
        self.invalidates.clear();
        self.invalidates_set.clear();
        if self.invalidates.capacity() > INVALIDATE_LIMIT {
            self.invalidates = VecDeque::new();
        }
        if self.invalidates_set.capacity() > INVALIDATE_LIMIT {
            self.invalidates_set = HashSet::new();
        }
    }

    fn check_reported(&self) -> bool {
        !self.reported.is_empty()
    }
}

impl Tracked {
    fn live_count(&self) -> usize {
        self.replicas
            .iter()
            .filter(|(uuid, replica)| !replica.corrupt && !self.excess.contains(*uuid))
            .count()
    }
}

/// The same calls `DnState` makes against a local NameNode, as text lines.
#[cfg(test)]
fn datanode_protocol_trace() -> String {
    let mut lines = Vec::new();
    opening(&mut lines);
    lifecycle(&mut lines);
    gaps(&mut lines);
    lines.join("\n") + "\n"
}

#[cfg(test)]
fn gaps(lines: &mut Vec<String>) {
    const AGAIN: u64 = 1_073_741_840;
    let mut again = BlockManager::new(3)
        .with_safemode(1.0, 1)
        .with_extension_ms(5_000);
    again.expect_meta(AGAIN, 1, 12, 4000);
    again.register_datanode("dn-a");
    again
        .block_report("dn-a", "stor-a", &[(AGAIN, 12, 4000)])
        .unwrap();
    again.error_report("dn-a", ERROR_FATAL_DISK, "gap-fatal");
    again.register_datanode("dn-a");
    again
        .block_report("dn-a", "stor-a", &[(AGAIN, 12, 4000)])
        .unwrap();
    dump(&again, "gap-reregister", &[AGAIN], &["dn-a"], lines);

    const COPY: u64 = 1_073_741_841;
    let mut copy = BlockManager::new(3)
        .with_safemode(1.0, 1)
        .with_extension_ms(0);
    copy.expect_meta(COPY, 3, 16, 5000);
    copy.register_datanode("dn-a");
    copy.register_datanode("dn-b");
    copy.block_report("dn-a", "stor-a", &[(COPY, 16, 5000)])
        .unwrap();
    copy.schedule();
    commands(&mut copy, "gap-armed", &["dn-a"], lines);
    copy.block_received_and_deleted("dn-b", "stor-b", COPY, 16, 5000, BlockChange::Received)
        .unwrap();
    copy.register_datanode("dn-c");
    copy.schedule();
    dump(
        &copy,
        "gap-received",
        &[COPY],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    // The source of the third copy is either holder. One transfer is enough.
    let queued = ["dn-a", "dn-b"].iter().any(|uuid| {
        copy.send_heartbeat(uuid).unwrap().iter().any(
            |command| matches!(command, DatanodeCommand::Transfer { block, .. } if *block == COPY),
        )
    });
    if queued {
        lines.push(format!("STATE gap-received cmd SOURCE 1 {COPY} TARGET"));
    } else {
        lines.push("STATE gap-received cmd none".into());
    }

    // Re-register keeps the old replicas. The next report diffs them.
    const KEEP: u64 = 1_073_741_842;
    const DROP: u64 = 1_073_741_843;
    let mut omit = BlockManager::new(3)
        .with_safemode(1.0, 1)
        .with_extension_ms(5_000);
    omit.expect_meta(KEEP, 1, 9, 6000);
    omit.expect_meta(DROP, 1, 9, 6001);
    omit.register_datanode("dn-a");
    omit.block_report("dn-a", "stor-a", &[(KEEP, 9, 6000), (DROP, 9, 6001)])
        .unwrap();
    omit.register_datanode("dn-a");
    omit.block_report("dn-a", "stor-a", &[(KEEP, 9, 6000)])
        .unwrap();
    dump(&omit, "gap-omit", &[KEEP, DROP], &["dn-a"], lines);

    // Threshold 0 leaves safe mode immediately so schedule can run while one
    // block still has no replica. A second schedule must not add a pending
    // target. A block with no source is not scheduled. blockReceived clears
    // the one pending target, and a repeat does not change that.
    let mut pending = BlockManager::new(3)
        .with_safemode(0.0, 1)
        .with_extension_ms(0);
    pending.expect_meta(7, 2, 4, 3);
    pending.expect(8, 3);
    pending.expect_meta(9, 3, 1, 1);
    pending.register_datanode("dn-a");
    pending.register_datanode("dn-b");
    pending.register_datanode("dn-c");
    pending
        .block_report("dn-a", "stor-a", &[(9, 1, 1)])
        .unwrap();
    pending.schedule();
    let before = pending.pending_count(9);
    pending.schedule();
    lines.push(format!(
        "STATE same-dn second={}",
        pending.pending_count(9).saturating_sub(before)
    ));
    lines.push(format!(
        "STATE no-source pending={}",
        pending.pending_count(8)
    ));
    pending
        .block_received_and_deleted("dn-a", "stor-a", 7, 4, 3, BlockChange::Received)
        .unwrap();
    pending.schedule();
    pending
        .block_received_and_deleted("dn-b", "stor-b", 7, 4, 3, BlockChange::Received)
        .unwrap();
    pending
        .block_received_and_deleted("dn-b", "stor-b", 7, 4, 3, BlockChange::Received)
        .unwrap();
    lines.push(format!(
        "STATE received-cleared pending={}",
        pending.pending_count(7)
    ));
}

#[cfg(test)]
fn opening(lines: &mut Vec<String>) {
    const A: u64 = 1_073_741_825;
    const B: u64 = 1_073_741_826;
    const STRAY: u64 = 1_073_741_999;
    let mut blocks = BlockManager::new(3)
        .with_safemode(1.0, 1)
        .with_extension_ms(0);
    blocks.expect(A, 2);
    blocks.expect(B, 2);
    dump(
        &blocks,
        "startup",
        &[A, B],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks.register_datanode("dn-a");
    blocks.register_datanode("dn-b");
    blocks.register_datanode("dn-c");
    dump(
        &blocks,
        "registered",
        &[A, B],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks
        .block_report("dn-a", "stor-a", &[(A, 10, 1001), (B, 4, 1002)])
        .unwrap();
    blocks.schedule();
    dump(
        &blocks,
        "one-replica",
        &[A, B],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    commands(&mut blocks, "one-replica", &["dn-a"], lines);
    blocks
        .block_report("dn-b", "stor-b", &[(A, 10, 1001), (B, 4, 1002)])
        .unwrap();
    blocks.schedule();
    dump(
        &blocks,
        "replicated",
        &[A, B],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    commands(&mut blocks, "replicated", &["dn-a", "dn-b"], lines);
    blocks
        .block_report("dn-c", "stor-c", &[(A, 10, 1001)])
        .unwrap();
    blocks.schedule();
    dump(&blocks, "over", &[A, B], &["dn-a", "dn-b", "dn-c"], lines);
    commands(&mut blocks, "over", &["dn-a", "dn-b", "dn-c"], lines);
    blocks
        .block_received_and_deleted("dn-c", "stor-c", A, 10, 1001, BlockChange::Deleted)
        .unwrap();
    blocks.schedule();
    dump(
        &blocks,
        "deleted",
        &[A, B],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    commands(&mut blocks, "deleted", &["dn-c"], lines);
    blocks
        .block_report(
            "dn-a",
            "stor-a",
            &[(A, 10, 1001), (B, 4, 1002), (STRAY, 1, 1001)],
        )
        .unwrap();
    blocks.schedule();
    dump(&blocks, "stray", &[A, B], &["dn-a", "dn-b", "dn-c"], lines);
    commands(&mut blocks, "stray", &["dn-a"], lines);
    blocks.error_report("dn-a", ERROR_NOTIFY, "notify-a");
    blocks.error_report("dn-b", ERROR_DISK, "disk-b");
    blocks.error_report("dn-c", ERROR_FATAL_DISK, "fatal-c");
    dump(&blocks, "errors", &[A, B], &["dn-a", "dn-b", "dn-c"], lines);
}

#[cfg(test)]
fn lifecycle(lines: &mut Vec<String>) {
    const C: u64 = 1_073_741_830;
    const D: u64 = 1_073_741_831;
    const STRAY: u64 = 1_073_741_990;
    let mut blocks = BlockManager::new(3)
        .with_safemode(1.0, 1)
        .with_extension_ms(200)
        .with_pending_timeout_ms(1000)
        .with_heartbeat(200, 0);
    blocks.expect_meta(C, 1, 10, 1001);
    blocks.expect_meta(D, 2, 8, 2000);
    lines.push(format!(
        "STATE float-threshold total=17001 needed={}",
        BlockManager::blocks_needed(17001, 0.999)
    ));
    commands(&mut blocks, "unregistered", &["dn-z"], lines);
    blocks.register_datanode("dn-a");
    blocks.register_datanode("dn-b");
    blocks.register_datanode("dn-c");
    dump(
        &blocks,
        "life-registered",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks
        .block_report(
            "dn-a",
            "stor-a",
            &[(C, 10, 1001), (D, 8, 2000), (STRAY, 1, 1)],
        )
        .unwrap();
    blocks.schedule();
    dump(
        &blocks,
        "life-extension",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    commands(&mut blocks, "life-extension", &["dn-a"], lines);
    blocks
        .block_report("dn-a", "stor-a", &[(C, 10, 1001)])
        .unwrap();
    dump(
        &blocks,
        "life-discarded",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    commands(&mut blocks, "life-discarded", &["dn-a"], lines);
    blocks.advance_ms(800);
    blocks.schedule();
    dump(
        &blocks,
        "life-left",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks
        .block_report(
            "dn-a",
            "stor-a",
            &[(C, 10, 1001), (D, 8, 2000), (STRAY, 1, 1)],
        )
        .unwrap();
    blocks.schedule();
    dump(
        &blocks,
        "life-invalidate",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    commands(&mut blocks, "life-invalidate", &["dn-a"], lines);
    blocks.schedule();
    commands(&mut blocks, "life-pending", &["dn-a"], lines);
    blocks.advance_ms(1500);
    blocks.schedule();
    commands(&mut blocks, "life-retry", &["dn-a"], lines);
    blocks
        .block_report("dn-c", "stor-c", &[(D, 1, 2000)])
        .unwrap();
    dump(
        &blocks,
        "life-mismatch",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks
        .block_report("dn-b", "stor-b", &[(D, 8, 2000)])
        .unwrap();
    dump(
        &blocks,
        "life-held",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks.error_report("dn-b", ERROR_FATAL_DISK, "fatal-b");
    blocks.schedule();
    dump(
        &blocks,
        "life-fatal",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    commands(&mut blocks, "life-fatal", &["dn-a"], lines);
    blocks.register_datanode("dn-b");
    dump(
        &blocks,
        "life-revive",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks
        .block_report("dn-b", "stor-b", &[(D, 8, 2000)])
        .unwrap();
    dump(
        &blocks,
        "life-reregister",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks
        .block_received_and_deleted("dn-a", "stor-a", C, 10, 1001, BlockChange::Deleted)
        .unwrap();
    blocks.schedule();
    dump(
        &blocks,
        "life-stays-off",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks.register_datanode("dn-x");
    blocks
        .block_report("dn-x", "stor-x", &[(C, 10, 1001)])
        .unwrap();
    blocks.advance_ms(600);
    let _ = blocks.send_heartbeat("dn-a");
    let _ = blocks.send_heartbeat("dn-b");
    let _ = blocks.send_heartbeat("dn-c");
    blocks.expire_dead();
    dump(
        &blocks,
        "life-expire",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    let alive = match blocks.node_alive("dn-x") {
        None => "absent",
        Some(true) => "true",
        Some(false) => "false",
    };
    lines.push(format!("STATE life-expire node dn-x alive={alive}"));
}

/// Twenty fixed seeds. The steps are the same ones `DnState.randomWalk` runs.
#[cfg(test)]
fn random_trace() -> String {
    let mut lines = Vec::new();
    let mut steps = 0u32;
    let mut coverage = BTreeMap::new();
    for seed in 1u32..=20 {
        steps += play_seed(seed, &mut lines, &mut coverage);
    }
    for (name, count) in &coverage {
        lines.push(format!("coverage {name}={count}"));
    }
    lines.push(format!("random steps={steps}"));
    lines.join("\n") + "\n"
}

#[cfg(test)]
fn cover(coverage: &mut BTreeMap<&'static str, u32>, name: &'static str) {
    *coverage.entry(name).or_insert(0) += 1;
}

#[cfg(test)]
fn lcg(state: &mut u32) -> u32 {
    *state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
    *state
}

#[cfg(test)]
fn play_seed(
    seed: u32,
    lines: &mut Vec<String>,
    coverage: &mut BTreeMap<&'static str, u32>,
) -> u32 {
    // Heartbeat recheck stays at the default so the Java monitor does not
    // expire a node during the loop. Pending timeout stays short.
    let mut blocks = BlockManager::new(3)
        .with_safemode(1.0, 1)
        .with_extension_ms(200)
        .with_pending_timeout_ms(1000)
        .with_heartbeat(300_000, 0);
    for i in 0..30u64 {
        blocks.expect_meta(1_073_742_000 + i, ((i % 3) + 1) as u32, 100 + i, 7000 + i);
    }
    let mut rng = seed;
    let subset = (lcg(&mut rng) % 10) + 1;
    let partial = (lcg(&mut rng) % 29) + 1;
    let mut n = 0u32;
    let mut step = |blocks: &mut BlockManager, lines: &mut Vec<String>| {
        dump_rand(blocks, seed, n, lines);
        n += 1;
    };
    for i in 0..4 {
        lines.push(format!("EVENT register dn-{i}"));
        cover(coverage, "register");
        blocks.register_datanode(&format!("dn-{i}"));
        step(&mut blocks, lines);
    }
    // Before the extension window: no block is safe yet.
    lines.push("EVENT advance-before 100".into());
    cover(coverage, "advance-before");
    blocks.advance_ms(100);
    step(&mut blocks, lines);
    lines.push("EVENT report dn-0 all".into());
    cover(coverage, "report");
    let all = reports(0, 30, false);
    blocks.block_report("dn-0", "stor-0", &all).unwrap();
    step(&mut blocks, lines);
    lines.push(format!("EVENT report dn-0 subset {subset}"));
    cover(coverage, "report");
    let sub = reports(0, subset, false);
    blocks.block_report("dn-0", "stor-0", &sub).unwrap();
    step(&mut blocks, lines);
    // Inside the extension window, before it elapses.
    lines.push("EVENT advance-inside 50".into());
    cover(coverage, "advance-inside");
    blocks.advance_ms(50);
    step(&mut blocks, lines);
    lines.push("EVENT fatal dn-0".into());
    cover(coverage, "fatal");
    blocks.error_report("dn-0", ERROR_FATAL_DISK, "rand-fatal");
    step(&mut blocks, lines);
    lines.push("EVENT disk dn-1".into());
    cover(coverage, "disk");
    blocks.error_report("dn-1", ERROR_DISK, "rand-disk");
    step(&mut blocks, lines);
    lines.push("EVENT reregister dn-0".into());
    cover(coverage, "reregister");
    blocks.register_datanode("dn-0");
    step(&mut blocks, lines);
    lines.push(format!("EVENT report dn-0 partial {partial}"));
    cover(coverage, "report");
    let part = reports(0, partial, false);
    blocks.block_report("dn-0", "stor-0", &part).unwrap();
    step(&mut blocks, lines);
    // Past the extension. The threshold is missed, so safe mode stays.
    lines.push("EVENT advance-past 400".into());
    cover(coverage, "advance-past");
    blocks.advance_ms(400);
    step(&mut blocks, lines);
    lines.push("EVENT reregister dn-0".into());
    cover(coverage, "reregister");
    blocks.register_datanode("dn-0");
    lines.push("EVENT report dn-0 restore".into());
    cover(coverage, "report");
    let restore = reports(0, 30, false);
    blocks.block_report("dn-0", "stor-0", &restore).unwrap();
    lines.push("EVENT advance-leave 800".into());
    cover(coverage, "advance-leave");
    blocks.advance_ms(800);
    step(&mut blocks, lines);
    for _ in 0..200 {
        random_event(&mut blocks, &mut rng, lines, coverage);
        step(&mut blocks, lines);
    }
    lines.push("EVENT advance-expire 600".into());
    blocks.advance_ms(600);
    let _ = blocks.send_heartbeat("dn-0");
    let _ = blocks.send_heartbeat("dn-1");
    let _ = blocks.send_heartbeat("dn-2");
    blocks.expire_dead();
    step(&mut blocks, lines);
    lines.push("EVENT advance-pending 1200".into());
    blocks.advance_ms(1200);
    // Reap timed-out transfers without choosing new sources. Source choice
    // is random on Java, and a new schedule would mark excess differently.
    blocks.reap_pending();
    step(&mut blocks, lines);
    lines.push(format!(
        "EVENT seed {seed} subset {subset} partial {partial}"
    ));
    n
}

#[cfg(test)]
fn random_event(
    blocks: &mut BlockManager,
    rng: &mut u32,
    lines: &mut Vec<String>,
    coverage: &mut BTreeMap<&'static str, u32>,
) {
    let node = lcg(rng) % 4;
    let kind = lcg(rng) % 8;
    let uuid = format!("dn-{node}");
    let storage = format!("stor-{node}");
    let alive = blocks.node_alive(&uuid) == Some(true);
    let needs_alive = matches!(kind, 1 | 2 | 3 | 7);
    if needs_alive && !alive {
        lines.push(format!("EVENT reregister {uuid}"));
        cover(coverage, "reregister");
        blocks.register_datanode(&uuid);
        return;
    }
    match kind {
        0 => {
            lines.push(format!("EVENT hb {uuid}"));
            cover(coverage, "heartbeat");
            let _ = blocks.send_heartbeat(&uuid);
        }
        1 => {
            let start = lcg(rng) % 30;
            let count = ((lcg(rng) % 10) + 1).min(30 - start);
            lines.push(format!("EVENT report {uuid} {start}+{count}"));
            cover(coverage, "report");
            let window = reports(u64::from(start), count, false);
            blocks.block_report(&uuid, &storage, &window).unwrap();
        }
        2 => {
            let index = lcg(rng) % 30;
            lines.push(format!("EVENT received {uuid} {index}"));
            cover(coverage, "received");
            blocks
                .block_received_and_deleted(
                    &uuid,
                    &storage,
                    1_073_742_000 + u64::from(index),
                    100 + u64::from(index),
                    7000 + u64::from(index),
                    BlockChange::Received,
                )
                .unwrap();
        }
        3 => {
            let index = lcg(rng) % 30;
            cover(coverage, "deleted");
            lines.push(format!("EVENT deleted {uuid} {index}"));
            blocks
                .block_received_and_deleted(
                    &uuid,
                    &storage,
                    1_073_742_000 + u64::from(index),
                    100 + u64::from(index),
                    7000 + u64::from(index),
                    BlockChange::Deleted,
                )
                .unwrap();
        }
        4 => {
            lines.push(format!("EVENT fatal {uuid}"));
            cover(coverage, "fatal");
            blocks.error_report(&uuid, ERROR_FATAL_DISK, "rand-fatal");
        }
        5 => {
            lines.push(format!("EVENT reregister {uuid}"));
            cover(coverage, "reregister");
            blocks.register_datanode(&uuid);
        }
        6 => {
            lines.push(format!("EVENT disk {uuid}"));
            cover(coverage, "disk");
            blocks.error_report(&uuid, ERROR_DISK, "rand-disk");
        }
        7 => {
            let index = lcg(rng) % 30;
            lines.push(format!("EVENT bad {uuid} {index}"));
            cover(coverage, "bad");
            let bad = reports(u64::from(index), 1, true);
            blocks.block_report(&uuid, &storage, &bad).unwrap();
        }
        _ => {}
    }
}

#[cfg(test)]
fn reports(from: u64, count: u32, bad_length: bool) -> Vec<ReportedBlock> {
    (0..count)
        .map(|offset| {
            let id = from + u64::from(offset);
            let bytes = if bad_length { 1 } else { 100 + id };
            (1_073_742_000 + id, bytes, 7000 + id)
        })
        .collect()
}

#[cfg(test)]
fn dump_rand(blocks: &BlockManager, seed: u32, step: u32, lines: &mut Vec<String>) {
    let tag = format!("s{seed} n{step}");
    lines.push(format!("STATE {tag} safemode={}", blocks.in_safemode()));
    for i in 0..30u64 {
        let id = 1_073_742_000 + i;
        lines.push(format!(
            "STATE {tag} block {id} replicas={} dns={}",
            blocks.live_replicas(id),
            blocks.holders(id).join(",")
        ));
    }
    for i in 0..4 {
        let uuid = format!("dn-{i}");
        let alive = match blocks.node_alive(&uuid) {
            None => "absent".to_string(),
            Some(value) => value.to_string(),
        };
        lines.push(format!("STATE {tag} node {uuid} alive={alive}"));
    }
}

/// Placement among equally good nodes is random in
/// `BlockPlacementPolicyDefault`. A transfer target of `dn-b` or `dn-c` is
/// a node that does not already store the block.
#[cfg(test)]
fn normalize_targets(text: &str) -> String {
    let mut lines = Vec::new();
    for line in text.lines() {
        let mut parts: Vec<&str> = line.split(' ').collect();
        if parts.len() == 7
            && parts[0] == "STATE"
            && parts[2] == "cmd"
            && parts[4] == "1"
            && (parts[6] == "dn-b" || parts[6] == "dn-c")
        {
            parts[6] = "TARGET";
            lines.push(parts.join(" "));
        } else {
            lines.push(line.to_string());
        }
    }
    lines.join("\n") + "\n"
}

#[cfg(test)]
fn dump(blocks: &BlockManager, step: &str, ids: &[u64], nodes: &[&str], lines: &mut Vec<String>) {
    lines.push(format!(
        "STATE {step} safemode={} under={} excess={}",
        blocks.in_safemode(),
        blocks.under_replicated(),
        blocks.excess_blocks()
    ));
    for id in ids {
        lines.push(format!(
            "STATE {step} block {id} replicas={} dns={}",
            blocks.live_replicas(*id),
            blocks.holders(*id).join(",")
        ));
    }
    for uuid in nodes {
        let alive = match blocks.node_alive(uuid) {
            None => "absent".to_string(),
            Some(value) => value.to_string(),
        };
        lines.push(format!("STATE {step} node {uuid} alive={alive}"));
    }
}

#[cfg(test)]
fn commands(blocks: &mut BlockManager, step: &str, nodes: &[&str], lines: &mut Vec<String>) {
    for uuid in nodes {
        let mut any = false;
        for _ in 0..4 {
            let queued = blocks.send_heartbeat(uuid).unwrap_or_default();
            if queued.is_empty() {
                break;
            }
            any = true;
            let mut registered = false;
            for command in queued {
                if matches!(command, DatanodeCommand::Register) {
                    registered = true;
                }
                lines.push(match command {
                    DatanodeCommand::Transfer { block, target } => {
                        format!("STATE {step} cmd {uuid} {ACTION_TRANSFER} {block} {target}")
                    }
                    DatanodeCommand::Invalidate { block, .. } => {
                        format!("STATE {step} cmd {uuid} {ACTION_INVALIDATE} {block} ")
                    }
                    DatanodeCommand::Register => {
                        format!("STATE {step} cmd {uuid} {ACTION_REGISTER} register")
                    }
                    DatanodeCommand::EcReconstruction { group_id, .. } => {
                        format!("STATE {step} cmd {uuid} ec_reconstruct {group_id}")
                    }
                });
            }
            if registered {
                break;
            }
        }
        if !any {
            lines.push(format!("STATE {step} cmd {uuid} none"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_mark_does_not_invent_a_storage() {
        let mut blocks = BlockManager::new(1);
        blocks.register_datanode("dn-a");
        blocks.mark_all_storages_stale();
        assert_eq!(blocks.stale_storage_count(), 0);
        blocks.remember_storages("dn-a", &["DS-1".into()]);
        blocks.mark_all_storages_stale();
        assert_eq!(blocks.stale_storage_count(), 1);
    }

    #[test]
    fn stand_down_clears_excess_and_stops_the_queues() {
        let mut blocks = BlockManager::new(1).with_safemode(0.0, 1);
        blocks.register_datanode("dn-a");
        blocks.register_datanode("dn-b");
        blocks.expect_meta(1, 1, 10, 1000);
        blocks.block_report("dn-a", "s1", &[(1, 10, 1000)]).unwrap();
        blocks.block_report("dn-b", "s1", &[(1, 10, 1000)]).unwrap();
        blocks.initialize_repl_queues();
        assert!(blocks.excess_blocks() >= 1);
        blocks.stand_down();
        assert_eq!(blocks.excess_blocks(), 0);
        assert_eq!(blocks.under_replicated(), 0);
    }

    // Upstream tests at PIN dbcc7cd797100e6b32cd84f85b53a5193a5f9af0 that
    // this port does not replay:
    // TestHeartbeatHandling.testHeartbeatBlockRecovery: block recovery is
    // not a command this port returns.
    // TestHeartbeatHandling.testHeartbeatStopWatch: the scan abort is not
    // a protocol result.
    // TestBlockManagerSafeMode.testCheckSafeMode4: whitebox forces
    // EXTENSION while the extension field is 0.
    // testCheckSafeMode6 and testCheckSafeMode7: HA inTransitionToActive.
    // testCheckSafeMode9 and testCheckSafeMode10: log the recheck interval.
    // Striped safe-block counts, bytes-in-future, future generation stamps,
    // and safe-mode tip strings are not implemented.
    // testDatanodeThreshod*: dfs.namenode.safemode.min.datanodes is unread;
    // the default 0 matches Java.
    // TestDatanodeRegistration: DNS lookups, IPC port, storage id, software
    // version, upgrade, and forceRegistration are not tracked.
    // TestPendingReconstruction.testPendingAndInvalidate deletes the file
    // (TestPendingReconstruction.java 479). Pending is removed in
    // BlockManager.removeBlock (BlockManager.java 4966-4975), reached from
    // removeBlocksAndUpdateSafemodeTotal (BlockManager.java 2814),
    // FSEditLogLoader.java 826, FSDirRenameOp.java 364, and FSNamesystem.java
    // 3860, 4109, and 4163. None of those are register, heartbeat, block
    // report, blockReceivedAndDeleted, or errorReport.
    // testReplicationCounter's three metric counters are NameNodeActivity.
    // The reachable outcomes are in the same-dn, no-source, and
    // received-cleared lines: a second schedule adds no pending target
    // (testPendingReConstructionBlocksForSameDN), a block with no source is
    // not scheduled (BlockManager.java 2261-2264), and blockReceived clears
    // that target (BlockManager.java 4566-4567).

    #[test]
    fn datanode_protocol_matches_java() {
        let trace = normalize_targets(&datanode_protocol_trace());
        let fixture = normalize_targets(include_str!("../harness/dn-state.txt"));
        assert_same_lines(&trace, &fixture);
        if let Ok(path) = std::env::var("HDFS_DN_JAVA") {
            let java = std::fs::read_to_string(&path).unwrap();
            assert_same_lines(&trace, &normalize_targets(&java));
        }
    }

    #[test]
    fn random_sequence_matches_java() {
        let trace = random_trace();
        let steps: u32 = trace
            .lines()
            .find_map(|line| line.strip_prefix("random steps="))
            .and_then(|value| value.parse().ok())
            .unwrap();
        assert!(steps >= 4_320, "random steps {steps}");
        if let Ok(path) = std::env::var("HDFS_DN_RANDOM") {
            let java = std::fs::read_to_string(&path).unwrap();
            assert_same_lines(&trace, &java);
        }
    }

    fn assert_same_lines(left: &str, right: &str) {
        let left_lines: Vec<&str> = left.lines().collect();
        let right_lines: Vec<&str> = right.lines().collect();
        let width = left_lines.len().max(right_lines.len());
        for index in 0..width {
            let one = left_lines.get(index).copied().unwrap_or("<missing>");
            let two = right_lines.get(index).copied().unwrap_or("<missing>");
            assert_eq!(one, two, "line {index}");
        }
    }

    #[test]
    fn reopened_append_block_does_not_trigger_corrupt_or_transfer() {
        let mut blocks = BlockManager::new(3)
            .with_safemode(1.0, 1)
            .with_extension_ms(0);
        blocks.expect_meta(9, 3, 1000, 1001);
        for dn in ["dn-a", "dn-b", "dn-c", "dn-d"] {
            blocks.register_datanode(dn);
        }
        for dn in ["dn-a", "dn-b", "dn-c"] {
            blocks.block_report(dn, "stor", &[(9, 1000, 1001)]).unwrap();
        }
        blocks.schedule();

        // Reopen block 9 for append.
        blocks.mark_under_construction(9, 3);
        // DataNodes report Received with the appended length and new gen_stamp
        // before addBlock/complete commits them.
        for dn in ["dn-a", "dn-b", "dn-c"] {
            blocks
                .block_received_and_deleted(dn, "stor", 9, 5000, 1002, BlockChange::Received)
                .unwrap();
            blocks.schedule();
        }
        for dn in ["dn-a", "dn-b", "dn-c", "dn-d"] {
            let cmds = blocks.send_heartbeat(dn).unwrap();
            assert!(
                !cmds
                    .iter()
                    .any(|c| matches!(c, DatanodeCommand::Transfer { .. })),
                "reopened append block must not schedule DNA_TRANSFER on {dn}: {cmds:?}"
            );
        }
        blocks.mark_complete(9, 5000, 1002);
        blocks.schedule();
        let health = blocks.block_health();
        assert_eq!(health.corrupt_blocks, 0);
        assert_eq!(health.under_replicated_blocks, 0);
        for dn in ["dn-a", "dn-b", "dn-c", "dn-d"] {
            let cmds = blocks.send_heartbeat(dn).unwrap();
            assert!(
                !cmds
                    .iter()
                    .any(|c| matches!(c, DatanodeCommand::Transfer { .. })),
                "completed appended block must not schedule DNA_TRANSFER on {dn}: {cmds:?}"
            );
        }
    }

    #[test]
    fn mark_complete_flags_stale_and_corrupt_append_replicas() {
        let mut blocks = BlockManager::new(3)
            .with_safemode(1.0, 1)
            .with_extension_ms(0);
        blocks.expect_meta(9, 3, 1000, 1001);
        for dn in ["dn-a", "dn-b", "dn-c", "dn-d"] {
            blocks.register_datanode(dn);
        }
        for dn in ["dn-a", "dn-b", "dn-c"] {
            blocks.block_report(dn, "stor", &[(9, 1000, 1001)]).unwrap();
        }
        blocks.schedule();

        // Reopen block 9 for append: dn-a and dn-b finish the append, dn-c
        // never receives the append (stays at old length/gen), and dn-d
        // reports a truncated/corrupt copy while UC.
        blocks.mark_under_construction(9, 3);
        for dn in ["dn-a", "dn-b"] {
            blocks
                .block_received_and_deleted(dn, "stor", 9, 5000, 1002, BlockChange::Received)
                .unwrap();
        }
        blocks
            .block_received_and_deleted("dn-d", "stor", 9, 2500, 1002, BlockChange::Received)
            .unwrap();

        blocks.mark_complete(9, 5000, 1002);
        let census = blocks.replica_census(9);
        assert_eq!(
            census.live, 2,
            "only dn-a and dn-b match the committed block"
        );
        assert_eq!(
            census.corrupt, 2,
            "stale dn-c and truncated dn-d must be flagged corrupt"
        );
        let readable = blocks.readable_holders(9);
        assert_eq!(readable, vec!["dn-a".to_string(), "dn-b".to_string()]);
        blocks.schedule();
        let health = blocks.block_health();
        assert_eq!(health.under_replicated_blocks, 1);
    }

    #[test]
    fn received_clears_the_pending_transfer() {
        // TestPendingReconstruction.testBlockReceived: a received copy
        // decrements the pending count, and a repeat does not.
        let mut blocks = BlockManager::new(3)
            .with_safemode(1.0, 1)
            .with_extension_ms(0);
        blocks.expect_meta(9, 3, 4, 8);
        blocks.register_datanode("dn-a");
        blocks.register_datanode("dn-b");
        blocks.block_report("dn-a", "stor", &[(9, 4, 8)]).unwrap();
        blocks.schedule();
        let cmds = blocks.send_heartbeat("dn-a").unwrap();
        assert!(matches!(
            cmds.first(),
            Some(DatanodeCommand::Transfer { block: 9, target }) if target == "dn-b"
        ));
        blocks
            .block_received_and_deleted("dn-b", "stor", 9, 4, 8, BlockChange::Received)
            .unwrap();
        blocks.register_datanode("dn-c");
        blocks.schedule();
        let next = blocks.send_heartbeat("dn-a").unwrap();
        assert!(
            matches!(
                next.first(),
                Some(DatanodeCommand::Transfer { block: 9, target }) if target == "dn-c"
            ),
            "the third replica must be queued without waiting out the timeout"
        );
        blocks
            .block_received_and_deleted("dn-b", "stor", 9, 4, 8, BlockChange::Received)
            .unwrap();
        blocks.schedule();
        assert!(blocks.send_heartbeat("dn-a").unwrap().is_empty());
    }

    #[test]
    fn reregister_report_applies_during_safe_mode() {
        // DatanodeDescriptor.updateRegInfo zeros the block-report count.
        let mut blocks = BlockManager::new(3)
            .with_safemode(1.0, 1)
            .with_extension_ms(5_000);
        blocks.expect_meta(4, 1, 2, 9);
        blocks.register_datanode("dn-a");
        blocks.block_report("dn-a", "stor", &[(4, 2, 9)]).unwrap();
        assert!(blocks.in_safemode());
        blocks.error_report("dn-a", ERROR_FATAL_DISK, "down");
        assert_eq!(blocks.live_replicas(4), 0);
        blocks.register_datanode("dn-a");
        blocks.block_report("dn-a", "stor", &[(4, 2, 9)]).unwrap();
        assert!(blocks.in_safemode());
        assert_eq!(blocks.live_replicas(4), 1);
    }

    #[test]
    fn reregister_partial_report_drops_omitted_replicas() {
        // updateRegInfo zeros the count and keeps the replicas. The next
        // report is a diff, including during safe mode.
        let mut blocks = BlockManager::new(3)
            .with_safemode(1.0, 1)
            .with_extension_ms(5_000);
        blocks.expect_meta(1, 1, 9, 6000);
        blocks.expect_meta(2, 1, 9, 6001);
        blocks.register_datanode("dn-a");
        blocks
            .block_report("dn-a", "stor", &[(1, 9, 6000), (2, 9, 6001)])
            .unwrap();
        assert_eq!(blocks.live_replicas(2), 1);
        blocks.register_datanode("dn-a");
        blocks
            .block_report("dn-a", "stor", &[(1, 9, 6000)])
            .unwrap();
        assert!(blocks.in_safemode());
        assert_eq!(blocks.live_replicas(1), 1);
        assert_eq!(blocks.holders(2), Vec::<String>::new());
    }

    #[test]
    fn extension_stays_when_the_threshold_drops() {
        // canLeave: time has passed and the block threshold no longer holds.
        let mut blocks = BlockManager::new(3)
            .with_safemode(1.0, 1)
            .with_extension_ms(200);
        blocks.expect_meta(1, 1, 9, 6000);
        blocks.expect_meta(2, 1, 9, 6001);
        blocks.register_datanode("dn-a");
        blocks
            .block_report("dn-a", "stor", &[(1, 9, 6000), (2, 9, 6001)])
            .unwrap();
        assert!(blocks.in_safemode());
        blocks.register_datanode("dn-a");
        blocks
            .block_report("dn-a", "stor", &[(1, 9, 6000)])
            .unwrap();
        blocks.advance_ms(800);
        assert!(blocks.in_safemode());
        blocks.register_datanode("dn-a");
        blocks
            .block_report("dn-a", "stor", &[(1, 9, 6000), (2, 9, 6001)])
            .unwrap();
        assert!(!blocks.in_safemode());
    }

    #[test]
    fn replication_setting_is_only_read() {
        let blocks = BlockManager::new(3);
        assert_eq!(blocks.default_replication(), 3);
        assert!(!blocks.in_safemode());
    }

    #[test]
    fn one_block_at_the_default_threshold_is_already_met() {
        // (long)(1 * 0.999f) == 0, so the block threshold is already met.
        let mut blocks = BlockManager::new(3);
        blocks.expect(1, 3);
        assert!(!blocks.in_safemode());
        assert_eq!(BlockManager::blocks_needed(17001, 0.999), 16984);
    }

    #[test]
    fn safe_mode_does_not_return_after_the_threshold() {
        let mut blocks = BlockManager::new(3)
            .with_safemode(1.0, 1)
            .with_extension_ms(0);
        blocks.expect(7, 1);
        assert!(blocks.in_safemode());
        blocks.register_datanode("dn-a");
        blocks
            .block_received_and_deleted("dn-a", "stor", 7, 1, 1, BlockChange::Received)
            .unwrap();
        assert_eq!(blocks.live_replicas(7), 1);
        assert!(!blocks.in_safemode());
        blocks
            .block_received_and_deleted("dn-a", "stor", 7, 1, 1, BlockChange::Deleted)
            .unwrap();
        assert_eq!(blocks.live_replicas(7), 0);
        assert!(!blocks.in_safemode());
        assert_eq!(blocks.under_replicated(), 1);
    }

    #[test]
    fn heartbeat_returns_at_most_two_transfers() {
        let mut blocks = BlockManager::new(3)
            .with_safemode(1.0, 1)
            .with_extension_ms(0);
        for id in 1..=3 {
            blocks.expect(id, 2);
        }
        blocks.register_datanode("dn-a");
        blocks.register_datanode("dn-b");
        blocks
            .block_report("dn-a", "stor", &[(1, 1, 1), (2, 1, 1), (3, 1, 1)])
            .unwrap();
        assert!(!blocks.in_safemode());
        blocks.schedule();
        let first = blocks.send_heartbeat("dn-a").unwrap();
        assert_eq!(first.len(), 2);
        assert!(matches!(first[0], DatanodeCommand::Transfer { .. }));
        blocks.schedule();
        let second = blocks.send_heartbeat("dn-a").unwrap();
        assert_eq!(second.len(), 1);
        // The same heartbeat also returns invalidates, up to the invalidate
        // limit, after the transfer cap. TestHeartbeatHandling queues both.
        // Incremental received keeps the replicas the earlier report stored.
        blocks.expect(5, 2);
        blocks
            .block_received_and_deleted("dn-a", "stor", 5, 1, 1, BlockChange::Received)
            .unwrap();
        blocks.expect(4, 1);
        blocks
            .block_received_and_deleted("dn-a", "stor", 4, 1, 1, BlockChange::Received)
            .unwrap();
        blocks
            .block_received_and_deleted("dn-b", "stor", 4, 1, 1, BlockChange::Received)
            .unwrap();
        blocks.schedule();
        let mixed = blocks.send_heartbeat("dn-a").unwrap();
        let transfers = mixed
            .iter()
            .filter(|command| matches!(command, DatanodeCommand::Transfer { .. }))
            .count();
        assert!(transfers <= 2);
        assert!(transfers >= 1);
        assert!(mixed
            .iter()
            .any(|command| matches!(command, DatanodeCommand::Invalidate { block: 4, .. })));
    }

    #[test]
    fn fatal_disk_removes_replicas_and_register_revives_the_node() {
        let mut blocks = BlockManager::new(3)
            .with_safemode(1.0, 1)
            .with_extension_ms(0);
        blocks.expect_meta(9, 2, 4, 3);
        blocks.register_datanode("dn-a");
        blocks.register_datanode("dn-b");
        blocks.block_report("dn-a", "stor-a", &[(9, 4, 3)]).unwrap();
        blocks.block_report("dn-b", "stor-b", &[(9, 4, 3)]).unwrap();
        assert_eq!(blocks.live_replicas(9), 2);
        blocks.error_report("dn-b", ERROR_FATAL_DISK, "gone");
        assert_eq!(blocks.node_alive("dn-b"), Some(false));
        assert_eq!(blocks.live_replicas(9), 1);
        assert_eq!(blocks.holders(9), vec!["dn-a".to_string()]);
        let again = blocks.send_heartbeat("dn-b").unwrap();
        assert_eq!(again, vec![DatanodeCommand::Register]);
        blocks.register_datanode("dn-b");
        assert_eq!(blocks.node_alive("dn-b"), Some(true));
        blocks.block_report("dn-b", "stor-b", &[(9, 4, 3)]).unwrap();
        assert_eq!(blocks.live_replicas(9), 2);
    }

    #[test]
    fn safemode_min_datanodes_blocks_leave_until_enough_live_nodes_register() {
        let mut blocks = BlockManager::new(1)
            .with_safemode(0.0, 1)
            .with_min_datanodes(2)
            .with_extension_ms(0);
        // Zero blocks (block threshold met), 0 live datanodes -> still in safe mode
        assert!(blocks.in_safemode());
        blocks.register_datanode("dn-1");
        assert!(blocks.in_safemode());
        blocks.register_datanode("dn-2");
        assert!(!blocks.in_safemode());
    }

    #[test]
    fn safemode_min_datanodes_checked_alongside_block_threshold_and_extension() {
        let mut blocks = BlockManager::new(1)
            .with_safemode(1.0, 1)
            .with_min_datanodes(2)
            .with_extension_ms(500);
        blocks.expect_meta(100, 1, 16, 1000);
        blocks.register_datanode("dn-1");
        blocks
            .block_report("dn-1", "stor-1", &[(100, 16, 1000)])
            .unwrap();
        // Block threshold is met (1/1), but only 1 live datanode < 2
        assert!(blocks.in_safemode());
        blocks.advance_ms(10_000);
        assert!(blocks.in_safemode());

        // Second datanode registers -> enters extension period
        blocks.register_datanode("dn-2");
        assert!(blocks.in_safemode());
        blocks.advance_ms(500);
        assert!(!blocks.in_safemode());
    }

    #[test]
    fn block_health_and_volume_failures_report_live_nonzero_counts() {
        let mut blocks = BlockManager::new(3).with_safemode(0.0, 0);
        blocks.register_datanode("dn1");
        blocks.register_datanode("dn2");
        blocks.register_datanode("dn3");
        blocks.initialize_repl_queues();

        // Block 100: missing with replication=1
        blocks.expect_meta(100, 1, 1024, 1001);
        // Block 101: missing with replication=3
        blocks.expect_meta(101, 3, 1024, 1002);
        // Block 102: corrupt replica on dn1 (wrong length)
        blocks.expect_meta(102, 2, 1024, 1003);
        // Block 103: healthy on dn1 only -> under-replicated, then scheduled -> pending_replication
        blocks.expect_meta(103, 2, 1024, 1004);
        blocks
            .block_report(
                "dn1",
                "s1",
                &[(102, 999, 1003), (103, 1024, 1004), (999, 10, 1005)],
            )
            .unwrap();
        // Report unknown block 999 on a second report so dn1 gets an invalidation queued
        blocks
            .block_report(
                "dn1",
                "s1",
                &[(102, 999, 1003), (103, 1024, 1004), (999, 10, 1005)],
            )
            .unwrap();
        blocks.schedule();

        let health = blocks.block_health();
        assert_eq!(health.missing_blocks, 3); // 100, 101, 102 (only corrupt replica)
        assert_eq!(health.missing_repl_one_blocks, 1); // 100
        assert_eq!(health.corrupt_blocks, 1); // 102
        assert!(health.under_replicated_blocks >= 3);
        assert_eq!(health.pending_replication_blocks, 1); // 103 scheduled to dn2/dn3
        assert!(health.pending_deletion_blocks >= 1); // 999 queued for invalidation

        blocks.note_volume_failures(
            "dn1",
            VolumeFailureReport {
                failed_volumes: 1,
                last_volume_failure_date: 1_700_000_000_000,
                estimated_capacity_lost_total: 500_000_000,
                failed_storage_locations: vec!["/data/dfs/dn".into()],
            },
        );
        assert_eq!(blocks.volume_failures_total(), (1, 500_000_000));
    }

    #[test]
    fn safety_net_rescan_repairs_unmarked_under_replicated_block_in_bounded_slices() {
        let mut blocks = BlockManager::new(2).with_safemode(0.0, 0);
        blocks.set_rescan_config(60_000, 3);
        blocks.register_datanode("dn1");
        blocks.register_datanode("dn2");
        blocks.register_datanode("dn3");
        blocks.initialize_repl_queues();

        // Blocks 1..=9 are healthy (2 replicas on dn1 and dn2); block 10 is on dn1 only.
        for id in 1..=10 {
            blocks.expect_meta(id, 2, 1024, 1000 + id);
        }
        let all_ten: Vec<ReportedBlock> = (1..=10).map(|id| (id, 1024, 1000 + id)).collect();
        let first_nine: Vec<ReportedBlock> = (1..=9).map(|id| (id, 1024, 1000 + id)).collect();
        blocks.block_report("dn1", "s1", &all_ten).unwrap();
        blocks.block_report("dn2", "s2", &first_nine).unwrap();

        // Deliberately clear dirty tracking to simulate a missed mutation path.
        blocks.dirty_blocks.clear();
        blocks.all_dirty = false;

        // Before the rescan interval elapses, schedule() does not touch unmarked block 10.
        blocks.advance_ms(30_000);
        blocks.schedule();
        assert!(blocks.send_heartbeat("dn1").unwrap().is_empty());

        // Once the rescan interval elapses, each schedule() checks at most 3 blocks.
        blocks.advance_ms(30_000);
        blocks.schedule(); // slice 1: blocks 1, 2, 3
        assert!(blocks.send_heartbeat("dn1").unwrap().is_empty());
        assert_eq!(blocks.rescan_cursor, Some(4));

        blocks.schedule(); // slice 2: blocks 4, 5, 6
        assert!(blocks.send_heartbeat("dn1").unwrap().is_empty());
        assert_eq!(blocks.rescan_cursor, Some(7));

        blocks.schedule(); // slice 3: blocks 7, 8, 9
        assert!(blocks.send_heartbeat("dn1").unwrap().is_empty());
        assert_eq!(blocks.rescan_cursor, Some(10));

        blocks.schedule(); // slice 4: block 10 -> repaired!
        assert_eq!(blocks.rescan_cursor, None);
        let cmds = blocks.send_heartbeat("dn1").unwrap();
        assert_eq!(cmds.len(), 1);
        assert!(matches!(
            &cmds[0],
            DatanodeCommand::Transfer { block: 10, target } if target == "dn2" || target == "dn3"
        ));
    }

    #[test]
    fn forget_blocks_dedups_and_drains_invalidate_queues_in_order() {
        let mut blocks = BlockManager::new(3).with_safemode(0.0, 0);
        for dn in ["dn1", "dn2", "dn3"] {
            blocks.register_datanode(dn);
        }
        blocks.initialize_repl_queues();

        let count = 2_000u64;
        let reported: Vec<ReportedBlock> = (1..=count).map(|id| (id, 1024, 1000 + id)).collect();
        for id in 1..=count {
            blocks.expect_meta(id, 3, 1024, 1000 + id);
        }
        for dn in ["dn1", "dn2", "dn3"] {
            blocks.block_report(dn, "s1", &reported).unwrap();
        }

        // Duplicate block IDs in the input and a second queue_invalidate must not enqueue duplicates.
        let mut ids: Vec<u64> = (1..=count).collect();
        ids.push(1);
        ids.push(count);
        blocks.forget_blocks(&ids);
        blocks.queue_invalidate(
            "dn1",
            InvalidatedBlock {
                id: 1,
                bytes: 1024,
                stamp: 1001,
            },
        );

        assert_eq!(blocks.pending_deletion_blocks(), count * 3);

        // Drain dn1 via heartbeats: FIFO order, exact count, and re-queueing works after drain.
        let mut drained = Vec::new();
        loop {
            let cmds = blocks.send_heartbeat("dn1").unwrap();
            if cmds.is_empty() {
                break;
            }
            for cmd in cmds {
                if let DatanodeCommand::Invalidate { block, stamp, .. } = cmd {
                    assert_eq!(stamp, 1000 + block);
                    drained.push(block);
                }
            }
        }
        let expected: Vec<u64> = (1..=count).collect();
        assert_eq!(drained, expected);
        assert!(blocks.nodes["dn1"].invalidates_set.is_empty());

        // After draining, block 1 can be queued again.
        blocks.queue_invalidate(
            "dn1",
            InvalidatedBlock {
                id: 1,
                bytes: 1024,
                stamp: 1001,
            },
        );
        assert_eq!(blocks.nodes["dn1"].invalidates.len(), 1);
        assert!(blocks.nodes["dn1"].invalidates_set.contains(&(1, 1001)));

        // clear_command_queues and mark_dead clear both deque and dedup set.
        blocks.clear_command_queues();
        assert!(blocks.nodes["dn1"].invalidates_set.is_empty());
        assert!(blocks.nodes["dn2"].invalidates_set.is_empty());

        blocks.queue_invalidate(
            "dn3",
            InvalidatedBlock {
                id: 42,
                bytes: 1024,
                stamp: 1042,
            },
        );
        assert!(blocks.nodes["dn3"].invalidates_set.contains(&(42, 1042)));
        blocks.mark_dead("dn3");
        assert!(blocks.nodes["dn3"].invalidates_set.is_empty());
    }

    #[test]
    fn forget_blocks_evaluates_safemode_before_removing_each_block() {
        // Start outside safe mode: 1 of 3 blocks is safe, threshold 0.5.
        let mut blocks = BlockManager::new(1).with_safemode(0.5, 1);
        blocks.register_datanode("dn1");
        blocks.expect_meta(1, 1, 1024, 1001);
        blocks.expect_meta(2, 1, 1024, 1002);
        blocks.expect_meta(3, 1, 1024, 1003);
        blocks.add_replica("dn1", "s1", 1, 1024, 1001, false);
        blocks.mode = Mode::Pending;
        assert!(!blocks.in_safemode());
        blocks.forget_blocks(&[1, 2]);
        assert_eq!(
            blocks.nodes["dn1"].invalidates,
            VecDeque::from([InvalidatedBlock {
                id: 1,
                bytes: 1024,
                stamp: 1001
            }])
        );

        // Start in safe mode, then leave it after removing an unsafe block.
        let mut blocks = BlockManager::new(1).with_safemode(1.0, 1);
        blocks.register_datanode("dn1");
        blocks.expect_meta(1, 1, 1024, 1001);
        blocks.expect_meta(2, 1, 1024, 1002);
        blocks.expect_meta(3, 1, 1024, 1003);
        blocks.add_replica("dn1", "s1", 2, 1024, 1002, false);
        blocks.add_replica("dn1", "s1", 3, 1024, 1003, false);
        blocks.mode = Mode::Pending;
        assert!(blocks.in_safemode());
        blocks.forget_blocks(&[2, 1, 3]);
        // Removing safe block 2 in safe mode does not invalidate it.
        assert_eq!(
            blocks.nodes["dn1"].invalidates,
            VecDeque::from([InvalidatedBlock {
                id: 3,
                bytes: 1024,
                stamp: 1003
            }])
        );
        assert_eq!(
            blocks.nodes["dn1"].invalidates_set,
            HashSet::from([(3, 1003)])
        );
    }

    #[test]
    fn invalidation_dedup_survives_datanode_restart_and_releases_memory() {
        let mut blocks = BlockManager::new(1).with_safemode(0.0, 0);
        blocks.register_datanode("dn1");
        blocks.initialize_repl_queues();
        let check = |blocks: &BlockManager| {
            let node = &blocks.nodes["dn1"];
            let queued: HashSet<(u64, u64)> = node
                .invalidates
                .iter()
                .map(|inv| (inv.id, inv.stamp))
                .collect();
            assert_eq!(queued.len(), node.invalidates.len());
            assert_eq!(queued, node.invalidates_set);
        };

        for id in 0..5_000 {
            let inv = InvalidatedBlock {
                id,
                bytes: 1024,
                stamp: 1000 + id,
            };
            blocks.queue_invalidate("dn1", inv);
            blocks.queue_invalidate("dn1", inv);
        }
        check(&blocks);
        assert_eq!(blocks.nodes["dn1"].invalidates.len(), 5_000);

        // Re-registering a live node keeps its pending invalidations.
        blocks.register_datanode("dn1");
        check(&blocks);
        assert_eq!(blocks.nodes["dn1"].invalidates.len(), 5_000);
        blocks.send_heartbeat("dn1").unwrap();
        check(&blocks);
        assert_eq!(blocks.nodes["dn1"].invalidates.len(), 4_000);

        blocks.mark_dead("dn1");
        check(&blocks);
        assert!(blocks.nodes["dn1"].invalidates.is_empty());
        assert_eq!(blocks.nodes["dn1"].invalidates_set.capacity(), 0);

        blocks.register_datanode("dn1");
        blocks.initialize_repl_queues();
        for id in 0..2_000 {
            blocks.queue_invalidate(
                "dn1",
                InvalidatedBlock {
                    id,
                    bytes: 1024,
                    stamp: 1000 + id,
                },
            );
        }
        check(&blocks);
        let mut delivered = 0;
        while !blocks.nodes["dn1"].invalidates.is_empty() {
            delivered += blocks
                .send_heartbeat("dn1")
                .unwrap()
                .into_iter()
                .filter(|cmd| matches!(cmd, DatanodeCommand::Invalidate { .. }))
                .count();
            check(&blocks);
        }
        assert_eq!(delivered, 2_000);
        assert_eq!(blocks.nodes["dn1"].invalidates_set.capacity(), 0);

        for id in 0..2_000 {
            blocks.queue_invalidate(
                "dn1",
                InvalidatedBlock {
                    id,
                    bytes: 1024,
                    stamp: 1000 + id,
                },
            );
        }
        blocks.clear_command_queues();
        check(&blocks);
        assert_eq!(blocks.nodes["dn1"].invalidates_set.capacity(), 0);
        blocks.queue_invalidate(
            "dn1",
            InvalidatedBlock {
                id: 0,
                bytes: 0,
                stamp: 1001,
            },
        );
        assert!(blocks.nodes["dn1"].invalidates_set.contains(&(0, 1001)));
    }

    #[test]
    fn readable_holders_excludes_excess_replicas() {
        let mut blocks = BlockMap::new(1);
        for uuid in ["dn1", "dn2", "dn3", "dn4"] {
            blocks.register_datanode(uuid);
            blocks.send_heartbeat(uuid).unwrap();
        }
        blocks.initialize_repl_queues();
        blocks.remember_block(42, 3, 1024, 1001, true);
        for uuid in ["dn1", "dn2", "dn3", "dn4"] {
            blocks
                .block_received_and_deleted(
                    uuid,
                    &format!("stor-{uuid}"),
                    42,
                    1024,
                    1001,
                    BlockChange::Received,
                )
                .unwrap();
        }
        blocks.schedule();
        assert!(blocks.replica_excess(42, "dn1"));
        let readable = blocks.readable_holders(42);
        assert!(
            !readable.iter().any(|u| u == "dn1"),
            "excess replica dn1 must be excluded from readable_holders: {readable:?}"
        );
        assert_eq!(readable.len(), 3);
    }

    #[test]
    fn add_expected_pending_suppresses_spurious_transfer_until_timeout() {
        let mut blocks = BlockMap::new(1);
        blocks.set_pending_timeout_ms(5_000);
        for uuid in ["dn1", "dn2", "dn3", "dn4"] {
            blocks.register_datanode(uuid);
            blocks.send_heartbeat(uuid).unwrap();
        }
        blocks.initialize_repl_queues();
        blocks.remember_block(77, 3, 1024, 1001, false);
        blocks
            .block_received_and_deleted("dn1", "stor-dn1", 77, 1024, 1001, BlockChange::Received)
            .unwrap();
        blocks.mark_complete(77, 1024, 1001);
        blocks.add_expected_pending(77, &["dn1".into(), "dn2".into(), "dn3".into()]);
        blocks.schedule();
        let cmds = blocks.send_heartbeat("dn1").unwrap();
        assert!(
            !cmds
                .iter()
                .any(|c| matches!(c, DatanodeCommand::Transfer { .. })),
            "expected pipeline targets in pending must suppress immediate DNA_TRANSFER: {cmds:?}"
        );

        // dn2 reports on time; dn3 never reports, so after pending timeout transfer schedules.
        blocks
            .block_received_and_deleted("dn2", "stor-dn2", 77, 1024, 1001, BlockChange::Received)
            .unwrap();
        blocks.advance_ms(6_000);
        blocks.schedule();
        let cmds = blocks.send_heartbeat("dn1").unwrap();
        assert!(
            cmds.iter()
                .any(|c| matches!(c, DatanodeCommand::Transfer { block: 77, .. })),
            "after pending timeout, missing replica must schedule DNA_TRANSFER: {cmds:?}"
        );
    }

    #[test]
    fn excess_victim_with_three_racks_picks_least_remaining_space() {
        let mut blocks = BlockMap::new(1);
        for (uuid, rack, remaining) in [
            ("dn1", "/r1", 1_000),
            ("dn2", "/r2", 5_000),
            ("dn3", "/r2", 2_000),
            ("dn4", "/r3", 500),
        ] {
            blocks.register_datanode(uuid);
            blocks.set_node_rack(uuid, rack);
            blocks.placement.set_storages(uuid, vec![remaining]);
            blocks.send_heartbeat(uuid).unwrap();
        }
        blocks.initialize_repl_queues();
        blocks.remember_block(99, 3, 1024, 1001, true);
        for uuid in ["dn1", "dn2", "dn3", "dn4"] {
            blocks
                .block_received_and_deleted(
                    uuid,
                    &format!("stor-{uuid}"),
                    99,
                    1024,
                    1001,
                    BlockChange::Received,
                )
                .unwrap();
        }
        blocks.schedule();
        // Three racks: Hadoop `pickupReplicaSet` picks from all replicas, so
        // dn4 with the least remaining space (500) is the excess replica.
        assert!(blocks.replica_excess(99, "dn4"));
        assert!(!blocks.replica_excess(99, "dn1"));
        assert!(!blocks.replica_excess(99, "dn2"));
        assert!(!blocks.replica_excess(99, "dn3"));
    }

    fn excess_setup(nodes: &[(&str, &str, u64)], replication: u32, id: u64) -> BlockMap {
        let mut blocks = BlockMap::new(1);
        for (uuid, rack, remaining) in nodes {
            blocks.register_datanode(uuid);
            blocks.set_node_rack(uuid, rack);
            blocks.placement.set_storages(uuid, vec![*remaining]);
            blocks.send_heartbeat(uuid).unwrap();
        }
        blocks.initialize_repl_queues();
        blocks.remember_block(id, replication, 1024, 1001, true);
        for (uuid, _, _) in nodes {
            blocks
                .block_received_and_deleted(
                    uuid,
                    &format!("stor-{uuid}"),
                    id,
                    1024,
                    1001,
                    BlockChange::Received,
                )
                .unwrap();
        }
        blocks
    }

    #[test]
    fn excess_victim_with_two_racks_prefers_multi_replica_rack() {
        // Two racks: /r1 has dn1 (1000), /r2 has dn2 (5000) and dn3 (2000).
        // Hadoop restricts to /r2 and picks dn3, although dn1 has less space.
        let mut blocks = excess_setup(
            &[
                ("dn1", "/r1", 1_000),
                ("dn2", "/r2", 5_000),
                ("dn3", "/r2", 2_000),
            ],
            2,
            98,
        );
        blocks.schedule();
        assert!(blocks.replica_excess(98, "dn3"));
        assert!(!blocks.replica_excess(98, "dn1"));
        assert!(!blocks.replica_excess(98, "dn2"));
    }

    #[test]
    fn excess_victim_prefers_stale_heartbeat_over_least_space() {
        let mut blocks = excess_setup(
            &[
                ("dn1", "/r1", 9_000),
                ("dn2", "/r1", 5_000),
                ("dn3", "/r1", 100),
            ],
            2,
            97,
        );
        // dn1 stops heartbeating for longer than 3 s * 4; the others keep up.
        blocks.advance_ms(20_000);
        blocks.send_heartbeat("dn2").unwrap();
        blocks.send_heartbeat("dn3").unwrap();
        blocks.schedule();
        assert!(blocks.replica_excess(97, "dn1"));
        assert!(!blocks.replica_excess(97, "dn3"));
    }

    #[test]
    fn excess_victim_compares_replica_own_storage_remaining() {
        // dn1 has two storages: stor-dn1-full (100 B) and stor-dn1-big (10_000 B), total 10_100 B.
        // dn2 has one storage: stor-dn2 (5_000 B).
        // dn3 has one storage: stor-dn3 (8_000 B).
        // The replica on dn1 sits on stor-dn1-full (100 B). Comparing node totals
        // would pick dn2 (5_000 < 10_100), but Hadoop compares the replica's own
        // storage (100 < 5_000) and picks dn1.
        let mut blocks = BlockMap::new(1);
        for (uuid, remaining) in [
            ("dn1", vec![100, 10_000]),
            ("dn2", vec![5_000]),
            ("dn3", vec![8_000]),
        ] {
            blocks.register_datanode(uuid);
            blocks.set_node_rack(uuid, "/r1");
            blocks.placement.set_storages(uuid, remaining);
            blocks.send_heartbeat(uuid).unwrap();
        }
        blocks
            .placement
            .set_storage_remaining("dn1", "stor-dn1-full", 100);
        blocks
            .placement
            .set_storage_remaining("dn1", "stor-dn1-big", 10_000);
        blocks
            .placement
            .set_storage_remaining("dn2", "stor-dn2", 5_000);
        blocks
            .placement
            .set_storage_remaining("dn3", "stor-dn3", 8_000);
        blocks.initialize_repl_queues();
        blocks.remember_block(96, 2, 1024, 1001, true);
        blocks
            .block_received_and_deleted(
                "dn1",
                "stor-dn1-full",
                96,
                1024,
                1001,
                BlockChange::Received,
            )
            .unwrap();
        blocks
            .block_received_and_deleted("dn2", "stor-dn2", 96, 1024, 1001, BlockChange::Received)
            .unwrap();
        blocks
            .block_received_and_deleted("dn3", "stor-dn3", 96, 1024, 1001, BlockChange::Received)
            .unwrap();
        blocks.schedule();
        assert!(blocks.replica_excess(96, "dn1"));
        assert!(!blocks.replica_excess(96, "dn2"));
        assert!(!blocks.replica_excess(96, "dn3"));
    }

    #[test]
    fn queued_invalidates_keep_queue_time_stamp_for_stray_corrupt_excess_and_deleted() {
        let mut blocks = BlockManager::new(2).with_safemode(0.0, 0);
        for dn in ["dn1", "dn2", "dn3"] {
            blocks.register_datanode(dn);
            blocks.send_heartbeat(dn).unwrap();
        }
        blocks.initialize_repl_queues();
        // First report establishes reported storage on dn1.
        blocks.block_report("dn1", "s1", &[]).unwrap();

        // 1. Stray block 500 at stamp 1001 reported on a later report; before
        // dn1 heartbeats, block 500 gets allocated at stamp 1500. The queued
        // invalidate must still carry stamp 1001, NOT 1500.
        blocks
            .block_report("dn1", "s1", &[(500, 128, 1001)])
            .unwrap();
        blocks.remember_block(500, 2, 256, 1500, false);
        let cmds = blocks.send_heartbeat("dn1").unwrap();
        assert!(cmds.contains(&DatanodeCommand::Invalidate {
            block: 500,
            bytes: 128,
            stamp: 1001,
        }));

        // 2. Corrupt replica on dn1 at stale stamp 1001 while valid replicas on
        // dn2 and dn3 have stamp 1005. Corrupt invalidate must carry 1001.
        blocks.remember_block(600, 2, 512, 1005, true);
        blocks
            .block_received_and_deleted("dn1", "s1", 600, 512, 1001, BlockChange::Received)
            .unwrap();
        blocks
            .block_received_and_deleted("dn2", "s2", 600, 512, 1005, BlockChange::Received)
            .unwrap();
        blocks
            .block_received_and_deleted("dn3", "s3", 600, 512, 1005, BlockChange::Received)
            .unwrap();
        let cmds = blocks.send_heartbeat("dn1").unwrap();
        assert!(cmds.contains(&DatanodeCommand::Invalidate {
            block: 600,
            bytes: 512,
            stamp: 1001,
        }));

        // 3. Excess replica on replication drop carries stored stamp 1005.
        blocks.remember_block(600, 1, 512, 1005, true);
        blocks.schedule();
        let excess_cmds: Vec<_> = ["dn2", "dn3"]
            .into_iter()
            .flat_map(|dn| blocks.send_heartbeat(dn).unwrap())
            .filter(|cmd| matches!(cmd, DatanodeCommand::Invalidate { block: 600, .. }))
            .collect();
        assert_eq!(
            excess_cmds,
            vec![DatanodeCommand::Invalidate {
                block: 600,
                bytes: 512,
                stamp: 1005,
            }]
        );

        // 4. Deleted block carries stored stamp 1005 even after removal from blocks map.
        blocks.forget_blocks(&[600]);
        let del_cmds: Vec<_> = ["dn2", "dn3"]
            .into_iter()
            .flat_map(|dn| blocks.send_heartbeat(dn).unwrap())
            .filter(|cmd| matches!(cmd, DatanodeCommand::Invalidate { block: 600, .. }))
            .collect();
        assert!(!del_cmds.is_empty());
        for cmd in del_cmds {
            assert_eq!(
                cmd,
                DatanodeCommand::Invalidate {
                    block: 600,
                    bytes: 512,
                    stamp: 1005,
                }
            );
        }
    }

    #[test]
    fn transfer_source_load_balances_across_datanodes() {
        let mut blocks = BlockMap::new(1);
        for uuid in ["dn1", "dn2", "dn3", "dn4"] {
            blocks.register_datanode(uuid);
            blocks.send_heartbeat(uuid).unwrap();
        }
        blocks.initialize_repl_queues();
        // Two blocks each replicated on dn1, dn2, dn3 (replication=3).
        for bid in [101u64, 102u64] {
            blocks.remember_block(bid, 3, 1024, 1001, false);
            for uuid in ["dn1", "dn2", "dn3"] {
                blocks
                    .block_received_and_deleted(
                        uuid,
                        &format!("stor-{uuid}"),
                        bid,
                        1024,
                        1001,
                        BlockChange::Received,
                    )
                    .unwrap();
            }
            blocks.mark_complete(bid, 1024, 1001);
        }
        // Kill dn3 so both blocks must replicate to dn4 from {dn1, dn2}.
        blocks.mark_dead("dn3");
        blocks.schedule();
        let dn1_cmds = blocks.send_heartbeat("dn1").unwrap();
        let dn2_cmds = blocks.send_heartbeat("dn2").unwrap();
        let dn1_xfers = dn1_cmds
            .iter()
            .filter(|c| matches!(c, DatanodeCommand::Transfer { .. }))
            .count();
        let dn2_xfers = dn2_cmds
            .iter()
            .filter(|c| matches!(c, DatanodeCommand::Transfer { .. }))
            .count();
        assert_eq!(dn1_xfers, 1, "expected 1 transfer on dn1, got {dn1_cmds:?}");
        assert_eq!(dn2_xfers, 1, "expected 1 transfer on dn2, got {dn2_cmds:?}");
    }

    #[test]
    fn has_expired_datanode_at_detects_silent_node() {
        let mut blocks = BlockMap::new(1).with_heartbeat(5_000, 1);
        blocks.register_datanode("dn1");
        blocks.send_heartbeat("dn1").unwrap();
        assert!(!blocks.has_expired_datanode_at(19_999));
        assert!(blocks.has_expired_datanode_at(20_000));
    }
}
