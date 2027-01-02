//! Client protocol operations on the in-memory namespace.
//!
//! This is not a socket server. `dfs.replication` is read as the server
//! default and is never written. ACL, xattr, snapshot, and
//! erasure-coding edits stay refused. The side-by-side test is what calls
//! these operations until RPC serving is wired.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};

use hdfs_proto::HdfsError;

use crate::blockmap::BlockManager;
use crate::lease::LeaseManager;
use crate::namespace::{BlockMeta, Kind, Namespace, NewFile};
use crate::quota::{self, QuotaCounts};

/// `HdfsServerConstants.NAMENODE_LEASE_HOLDER`. The hard-limit monitor
/// reassigns the open file to this holder before block recovery.
pub const NAMENODE_LEASE_HOLDER: &str = "HDFS_NameNode";

/// One `DNA_RECOVERBLOCK` / `BlockRecoveryCommand` for the primary datanode.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockRecovery {
    pub block_id: u64,
    pub bytes: u64,
    pub old_stamp: u64,
    pub new_stamp: u64,
    /// Live expected replicas. The primary is one of these.
    pub locations: Vec<String>,
    /// Present for mid-block truncate recovery (in-place or copy-on-truncate).
    pub(crate) truncate_block: Option<BlockMeta>,
}

/// Result of `ClientState::truncate`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TruncateOutcome {
    /// `true` when truncate completed immediately (block boundary / 0);
    /// `false` when DataNode block recovery was scheduled.
    pub ready: bool,
    pub mtime: u64,
    /// Recovery block written to `OP_TRUNCATE` for mid-block truncate.
    pub truncate_block: Option<BlockMeta>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TruncateAction {
    /// File is already at `new_length` (return `true`, no edit).
    AlreadyAtLength,
    /// File is already being truncated to the exact same `new_length` (return `false`, no edit).
    AlreadyInProgress,
    /// Truncate applied (log `OP_TRUNCATE` and return `outcome.ready`).
    Apply(TruncateOutcome),
}

#[derive(Clone, Debug)]
struct TruncateTarget {
    path: String,
    new_block_id: u64,
    new_length: u64,
    old_block: BlockMeta,
}

struct RecoveryAttempt {
    id: u64,
    timeout_at: u64,
    tried: BTreeSet<String>,
    truncate_target: Option<TruncateTarget>,
}

/// Edits `internalReleaseLease` and `commitBlockSynchronization` sync.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LeaseEdit {
    GenStamp(u64),
    Reassign {
        holder: String,
        path: String,
        new_holder: String,
    },
    UpdateBlocks {
        path: String,
        blocks: Vec<BlockMeta>,
    },
    Close {
        path: String,
        replication: u32,
        blocks: Vec<BlockMeta>,
        owner: String,
        group: String,
        mode: u16,
        block_size: u64,
    },
}

struct LeaseRelease {
    closed: bool,
    edits: Vec<LeaseEdit>,
}

const DEFAULT_BLOCK: u64 = 134_217_728;
const DEFAULT_CHECKSUM: u32 = 512;
const DEFAULT_REPLICATION: u32 = 3;
const DEFAULT_CHECKSUM_TYPE: &str = "CRC32C";
const OWNER: &str = "hdfs";

thread_local! {
    static CREATE_OWNER: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

/// Owner stamped on inodes created while an RPC or WebHDFS request is handled.
#[allow(dead_code)]
pub(crate) fn set_create_owner(owner: Option<String>) {
    CREATE_OWNER.with(|slot| *slot.borrow_mut() = owner);
}

pub(crate) fn create_owner() -> String {
    CREATE_OWNER
        .with(|slot| slot.borrow().clone())
        .unwrap_or_else(|| OWNER.to_string())
}

/// RAII guard that binds the creating caller's username for the duration of a
/// single RPC or WebHDFS request, restoring the prior value on drop (including
/// on error or panic so thread-local state cannot leak across requests).
pub(crate) struct CreateOwnerGuard {
    prev_owner: Option<String>,
}

impl CreateOwnerGuard {
    pub(crate) fn for_caller(caller: Option<&str>) -> Self {
        let next_owner = caller.filter(|u| !u.is_empty()).map(str::to_string);
        let prev_owner =
            CREATE_OWNER.with(|slot| std::mem::replace(&mut *slot.borrow_mut(), next_owner));
        Self { prev_owner }
    }
}

impl Drop for CreateOwnerGuard {
    fn drop(&mut self) {
        CREATE_OWNER.with(|slot| *slot.borrow_mut() = self.prev_owner.take());
    }
}

/// Values `getServerDefaults` returns and `create` uses when the client
/// passes 0 for replication or block size.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerDefaults {
    pub replication: u32,
    pub block_size: u64,
    pub bytes_per_checksum: u32,
    pub checksum_type: String,
}

impl Default for ServerDefaults {
    fn default() -> Self {
        Self {
            replication: DEFAULT_REPLICATION,
            block_size: DEFAULT_BLOCK,
            bytes_per_checksum: DEFAULT_CHECKSUM,
            checksum_type: DEFAULT_CHECKSUM_TYPE.to_string(),
        }
    }
}

/// One WebHDFS `FileStatus` for the read-only browser.
#[derive(Clone, Debug)]
pub struct UiStatus {
    pub path_suffix: String,
    pub kind: &'static str,
    pub length: u64,
    pub replication: u32,
    pub block_size: u64,
    pub mode: u16,
    pub owner: String,
    pub group: String,
    pub mtime: u64,
    pub atime: u64,
    pub file_id: u64,
    pub children: u64,
    pub storage_policy: u8,
    pub symlink: Option<String>,
    pub has_acl: bool,
    pub is_encrypted: bool,
}

fn join_path(parent: &str, name: &str) -> String {
    if parent == "/" {
        format!("/{name}")
    } else {
        format!("{parent}/{name}")
    }
}

/// Last block location returned by `append`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AppendBlock {
    pub block: BlockMeta,
    pub offset: u64,
    pub holders: Vec<String>,
}

/// Counts `FSDirStatAndListingOp.getContentSummary` returns for `getContentSummary`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContentSummary {
    pub length: u64,
    pub file_count: u64,
    pub directory_count: u64,
    pub quota: i64,
    pub space_consumed: u64,
    pub space_quota: i64,
}

/// Counts `FSDirStatAndListingOp.getQuotaUsage` returns for `getQuotaUsage`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuotaUsage {
    pub file_and_directory_count: u64,
    pub quota: i64,
    pub space_consumed: u64,
    pub space_quota: i64,
}

/// Counts `NameNode.getStats` returns for `getFsStats`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FsStats {
    pub capacity: u64,
    pub used: u64,
    pub remaining: u64,
    pub under_replicated: u64,
    pub corrupt_blocks: u64,
    pub missing_blocks: u64,
    pub missing_repl_one_blocks: u64,
    pub blocks_in_future: u64,
    pub pending_deletion_blocks: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileInfo {
    pub path: String,
    pub kind: &'static str,
    pub len: u64,
    pub replication: u32,
    pub block_size: u64,
    pub mode: u16,
    pub owner: String,
    pub group: String,
    pub under_construction: bool,
    pub lease: String,
    pub blocks: Vec<u64>,
}

pub(crate) struct ReaderBlockLocations {
    pub blocks: Vec<(crate::namespace::BlockMeta, Vec<String>)>,
    pub file_length: Option<u64>,
    pub under_construction: bool,
    pub in_snapshot: bool,
    pub ec_policy_id: u8,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Located {
    pub id: u64,
    pub offset: u64,
    pub len: u64,
    pub stamp: u64,
    pub dns: Vec<String>,
}

pub struct ClientNamesystem {
    namespace: Namespace,
    leases: LeaseManager,
    blocks: BlockManager,
    now: u64,
    default_replication: u32,
    default_block_size: u64,
    bytes_per_checksum: u32,
    checksum_type: String,
    manual_safe: bool,
    pipeline: BTreeMap<u64, Vec<String>>,
    capacity: u64,
    used: u64,
    remaining: u64,
    storage: BTreeMap<String, (u64, u64, u64)>,
    /// Per-datanode reported (storage_uuid, StorageType) list from heartbeats/blockReports.
    storage_types: BTreeMap<String, Vec<(String, crate::storage_policy::StorageType)>>,
    /// Highest generation stamp reserved while standby. Applied on promotion.
    impending_genstamp: u64,
    /// `PendingRecoveryBlocks`. A new attempt waits until the previous timeout.
    recovery: BTreeMap<u64, RecoveryAttempt>,
    /// Heartbeat interval times 30, `BlockManager.getBlockRecoveryTimeout`.
    recovery_timeout_ms: u64,
    /// `DatanodeDescriptor.recoverBlocks`, keyed by the primary datanode.
    recover_queue: BTreeMap<String, Vec<BlockRecovery>>,
    /// Round-robin start into `in_service_nodes` so `choose_targets` does
    /// not pin every replica set on the lexicographically first UUID.
    target_cursor: usize,
    /// Resolved rack and address for each registered DataNode.
    places: BTreeMap<String, crate::topology::NodePlace>,
}

impl ClientNamesystem {
    #[must_use]
    pub fn new(default_replication: u32) -> Self {
        Self::with_leases(default_replication, 60_000, 3_600_000)
    }

    #[must_use]
    pub fn with_leases(default_replication: u32, soft_ms: u64, hard_ms: u64) -> Self {
        Self {
            namespace: Namespace::new(),
            leases: LeaseManager::with_limits(soft_ms, hard_ms),
            // The client harness sets the safe-mode threshold to 0, matching
            // `ClientRandom`. A block that has not been reported must not
            // refuse the next create or complete.
            blocks: BlockManager::new(default_replication).with_safemode(0.0, 1),
            now: 0,
            default_replication,
            default_block_size: DEFAULT_BLOCK,
            bytes_per_checksum: DEFAULT_CHECKSUM,
            checksum_type: DEFAULT_CHECKSUM_TYPE.to_string(),
            manual_safe: false,
            pipeline: BTreeMap::new(),
            capacity: 0,
            used: 0,
            remaining: 0,
            storage: BTreeMap::new(),
            storage_types: BTreeMap::new(),
            impending_genstamp: 0,
            recovery: BTreeMap::new(),
            recovery_timeout_ms: 3_000 * 30,
            recover_queue: BTreeMap::new(),
            target_cursor: 0,
            places: BTreeMap::new(),
        }
    }

    /// Record a DataNode's address and resolved rack path.
    pub fn note_place(&mut self, uuid: &str, ip: &str, host: &str, rack: &str) {
        let rack = crate::topology::normalize_rack(rack);
        self.blocks.set_node_rack(uuid, &rack);
        self.places.insert(
            uuid.to_string(),
            crate::topology::NodePlace {
                uuid: uuid.to_string(),
                ip: ip.to_string(),
                host: host.to_string(),
                rack,
            },
        );
    }

    /// Sort replica holders by network distance to `reader`.
    pub fn sort_holders_for_reader(
        &self,
        holders: &mut [String],
        reader: Option<&str>,
        block_id: u64,
    ) {
        let reader_rack = reader.map(|name| self.rack_for_reader(name));
        self.sort_holders_for_reader_on_rack(holders, reader, reader_rack.as_deref(), block_id);
    }

    /// Sort replica holders using a resolved reader rack.
    pub fn sort_holders_for_reader_on_rack(
        &self,
        holders: &mut [String],
        reader: Option<&str>,
        reader_rack: Option<&str>,
        block_id: u64,
    ) {
        let reader_rack = reader_rack.unwrap_or(crate::topology::DEFAULT_RACK);
        crate::topology::sort_holders_by_distance(
            holders,
            &self.places,
            reader,
            reader_rack,
            block_id,
        );
    }

    fn rack_for_reader(&self, reader: &str) -> String {
        if let Some(place) = self
            .places
            .values()
            .find(|place| place.ip == reader || place.host == reader || place.uuid == reader)
        {
            return place.rack.clone();
        }
        crate::topology::DEFAULT_RACK.to_string()
    }

    fn live_places(&self) -> Vec<crate::topology::NodePlace> {
        self.blocks
            .in_service_nodes()
            .into_iter()
            .map(|uuid| {
                self.places
                    .get(&uuid)
                    .cloned()
                    .unwrap_or(crate::topology::NodePlace {
                        uuid: uuid.clone(),
                        ip: uuid.clone(),
                        host: uuid.clone(),
                        rack: crate::topology::DEFAULT_RACK.to_string(),
                    })
            })
            .collect()
    }

    fn file_writer(&self, path: &str) -> Option<String> {
        let id = self.namespace.file_id_of(path).ok()?;
        self.namespace
            .node(id)
            .ok()
            .and_then(|node| node.client_machine.clone())
    }

    /// `BlockManager.setBlockRecoveryTimeout`. Tests use a short interval.
    pub fn set_recovery_timeout_ms(&mut self, timeout_ms: u64) {
        self.recovery_timeout_ms = timeout_ms;
    }

    /// `dfs.namenode.safemode.min.datanodes`.
    pub fn set_safemode_min_datanodes(&mut self, min_datanodes: u32) {
        self.blocks.set_min_datanodes(min_datanodes);
    }

    #[must_use]
    pub fn in_service_nodes(&self) -> Vec<String> {
        self.blocks.in_service_nodes()
    }

    /// `sendHeartbeat` updates `lastUpdateMonotonic` used to pick a primary.
    pub fn datanode_heartbeat(&mut self, uuid: &str) {
        self.blocks.set_now_ms(self.now);
        self.blocks.note_heartbeat_at(uuid, self.now);
    }

    /// `DatanodeManager.handleHeartbeat` marks a disallowed node dead.
    pub fn mark_datanode_dead(&mut self, uuid: &str) {
        self.blocks.set_now_ms(self.now);
        self.blocks.mark_dead(uuid);
    }

    #[must_use]
    pub fn now_ms(&self) -> u64 {
        self.now
    }

    pub fn set_now(&mut self, now: u64) {
        self.now = now;
    }

    /// `LeaseManager.setLeasePeriod`. Grants and the monitor share `now`.
    pub fn set_hard_limit_ms(&mut self, hard_ms: u64) {
        self.leases.set_hard_limit_ms(hard_ms);
    }

    pub fn advance_ms(&mut self, ms: u64) {
        self.now = self.now.saturating_add(ms);
        self.blocks.advance_ms(ms);
    }

    pub fn register_datanode(&mut self, uuid: &str, capacity: u64, used: u64, remaining: u64) {
        self.blocks.set_now_ms(self.now);
        self.blocks.register_datanode(uuid);
        self.capacity = self.capacity.saturating_add(capacity);
        self.used = self.used.saturating_add(used);
        self.remaining = self.remaining.saturating_add(remaining);
    }

    /// Replace the namespace loaded from an fsimage and the edits after it.
    pub fn install_namespace(&mut self, mut namespace: crate::namespace::Namespace) {
        namespace.rebuild_uc_index();
        self.namespace = namespace;
        self.seed_blocks_from_namespace();
    }

    /// Fill the block map from the namespace. A DataNode report does not
    /// create blocks (`BlockManager.processFirstBlockReport`).
    pub fn seed_blocks_from_namespace(&mut self) {
        let mut keep = BTreeSet::new();
        for node in self.namespace.nodes.values() {
            if node.kind != Kind::File {
                continue;
            }
            let open = node
                .client_name
                .as_ref()
                .is_some_and(|client| !client.is_empty());
            let last = node.blocks.len().saturating_sub(1);
            let striped_policy = if node.ec_policy_id > 0 {
                crate::erasure_coding::get_by_id(&self.namespace, node.ec_policy_id)
                    .and_then(|p| crate::erasure_coding::proto_to_policy(&p))
            } else {
                None
            };
            for (index, block) in node.blocks.iter().enumerate() {
                let complete = !(open && index == last);
                if let Some(pol) = &striped_policy {
                    self.blocks.remember_striped_block(
                        block.id,
                        pol.clone(),
                        block.num_bytes,
                        block.gen_stamp,
                        complete,
                    );
                } else {
                    self.blocks.remember_block(
                        block.id,
                        node.replication,
                        block.num_bytes,
                        block.gen_stamp,
                        complete,
                    );
                }
                keep.insert(block.id);
            }
        }
        if self.namespace.has_snapshots() {
            // Blocks only a snapshot still names: prefer the current metadata
            // kept by a deleted snapshot file or recorded in the image.
            let mut current: BTreeMap<u64, crate::namespace::BlockMeta> =
                self.namespace.image_block_meta.clone();
            for node in self.namespace.snapshot_deleted.values() {
                if node.kind == Kind::File {
                    for block in &node.blocks {
                        current.insert(block.id, block.clone());
                    }
                }
            }
            for entry in self.namespace.pending_truncates.values() {
                current.insert(entry.old_block.id, entry.old_block.clone());
            }
            for node in self.namespace.nodes.values() {
                for snap in &node.snapshots {
                    for sn in snap.tree.values() {
                        if sn.kind != Kind::File {
                            continue;
                        }
                        let snap_policy = if sn.ec_policy_id > 0 {
                            crate::erasure_coding::get_by_id(&self.namespace, sn.ec_policy_id)
                                .and_then(|p| crate::erasure_coding::proto_to_policy(&p))
                        } else {
                            None
                        };
                        for snap_block in &sn.blocks {
                            let block = current.get(&snap_block.id).unwrap_or(snap_block);
                            if keep.insert(block.id) {
                                if let Some(pol) = &snap_policy {
                                    self.blocks.remember_striped_block(
                                        block.id,
                                        pol.clone(),
                                        block.num_bytes,
                                        block.gen_stamp,
                                        true,
                                    );
                                    continue;
                                }
                                self.blocks.remember_block(
                                    block.id,
                                    sn.replication,
                                    block.num_bytes,
                                    block.gen_stamp,
                                    true,
                                );
                            }
                        }
                    }
                }
            }
        }
        self.blocks.retain_blocks(&keep);
        self.sync_pending_truncates();
    }

    /// Keep in-memory `recovery` truncate targets aligned with
    /// `Namespace::pending_truncates` across standby replay and failover.
    fn sync_pending_truncates(&mut self) {
        let mut live_old_ids = BTreeSet::new();
        let pending: Vec<(u64, crate::namespace::PendingTruncate)> = self
            .namespace
            .pending_truncates
            .iter()
            .map(|(&id, entry)| (id, entry.clone()))
            .collect();
        for (inode_id, entry) in pending {
            let Ok(path) = self.namespace.full_path(inode_id) else {
                continue;
            };
            let old_id = entry.old_block.id;
            live_old_ids.insert(old_id);
            let target = TruncateTarget {
                path,
                new_block_id: entry.truncate_block.id,
                new_length: entry.truncate_block.num_bytes,
                old_block: entry.old_block.clone(),
            };
            match self.recovery.get_mut(&old_id) {
                Some(attempt) => {
                    if attempt.id < entry.truncate_block.gen_stamp {
                        attempt.id = entry.truncate_block.gen_stamp;
                        attempt.timeout_at = 0;
                    }
                    attempt.truncate_target = Some(target);
                }
                None => {
                    self.recovery.insert(
                        old_id,
                        RecoveryAttempt {
                            id: entry.truncate_block.gen_stamp,
                            timeout_at: 0,
                            tried: BTreeSet::new(),
                            truncate_target: Some(target),
                        },
                    );
                }
            }
        }
        self.recovery.retain(|block_id, attempt| {
            attempt.truncate_target.is_none() || live_old_ids.contains(block_id)
        });
    }

    /// Heartbeat storage for one DataNode. Totals are the sum across live nodes.
    pub fn note_storage(&mut self, uuid: &str, capacity: u64, used: u64, remaining: u64) {
        let fit_before = self.blocks.placement.fits(uuid, self.default_block_size);
        self.blocks.placement.note(uuid, vec![remaining], self.now);
        if !fit_before && self.blocks.placement.fits(uuid, self.default_block_size) {
            self.blocks.recheck_placement();
        }
        self.storage
            .insert(uuid.to_string(), (capacity, used, remaining));
        self.capacity = 0;
        self.used = 0;
        self.remaining = 0;
        for (cap, used_one, rem) in self.storage.values() {
            self.capacity = self.capacity.saturating_add(*cap);
            self.used = self.used.saturating_add(*used_one);
            self.remaining = self.remaining.saturating_add(*rem);
        }
    }

    fn record_pipeline_space(&mut self, block: u64, targets: &[String]) {
        if self.blocks.block_complete(block) == Some(true) {
            return;
        }
        let previous = self.pipeline.get(&block).cloned().unwrap_or_default();
        let received = self.blocks.holders(block);
        self.blocks
            .placement
            .update(block, &previous, targets, &received);
    }

    pub(crate) fn set_placement_storages(
        &mut self,
        uuid: &str,
        remaining: Vec<u64>,
        by_storage: BTreeMap<String, u64>,
    ) {
        let fit_before = self.blocks.placement.fits(uuid, self.default_block_size);
        self.blocks
            .placement
            .set_storage_reports(uuid, remaining, by_storage);
        if !fit_before && self.blocks.placement.fits(uuid, self.default_block_size) {
            self.blocks.recheck_placement();
        }
    }

    pub(crate) fn set_min_blocks_for_write(&mut self, min: u64) {
        self.blocks.placement.min_blocks = min;
        self.blocks.recheck_placement();
    }

    pub(crate) fn set_datanode_storage_types(
        &mut self,
        uuid: &str,
        storages: Vec<(String, crate::storage_policy::StorageType)>,
    ) {
        if !storages.is_empty() {
            self.storage_types.insert(uuid.to_string(), storages);
        }
    }

    pub(crate) fn storage_type_of(&self, uuid: &str) -> crate::storage_policy::StorageType {
        self.storage_types
            .get(uuid)
            .and_then(|list| list.first())
            .map(|(_, st)| *st)
            .unwrap_or(crate::storage_policy::StorageType::Disk)
    }

    fn datanode_has_storage_type(
        &self,
        uuid: &str,
        want: crate::storage_policy::StorageType,
    ) -> bool {
        match self.storage_types.get(uuid) {
            Some(list) if !list.is_empty() => list.iter().any(|(_, st)| *st == want),
            _ => want == crate::storage_policy::StorageType::Disk,
        }
    }

    pub(crate) fn has_placement_space(&self, uuid: &str, block_size: u64) -> bool {
        self.blocks.placement.fits(uuid, block_size)
    }

    pub fn block_deleted(
        &mut self,
        uuid: &str,
        storage: &str,
        block: u64,
        len: u64,
        stamp: u64,
    ) -> Result<(), HdfsError> {
        self.blocks.block_received_and_deleted(
            uuid,
            storage,
            block,
            len,
            stamp,
            crate::blockmap::BlockChange::Deleted,
        )
    }

    pub fn block_report(
        &mut self,
        uuid: &str,
        storage: &str,
        blocks: &[(u64, u64, u64)],
    ) -> Result<(), HdfsError> {
        self.blocks.block_report(uuid, storage, blocks)
    }

    #[must_use]
    pub fn striped_holders(&self, group_id: u64) -> Vec<(String, u8)> {
        self.blocks.striped_holders(group_id)
    }

    pub fn effective_ec_policy_for_path(
        &self,
        path: &str,
    ) -> Result<Option<hdfs_proto::vendor::hadoop::hdfs::ErasureCodingPolicyProto>, HdfsError> {
        self.namespace.effective_ec_policy_for_path(path)
    }

    pub fn is_datanode_alive(&self, uuid: &str) -> bool {
        self.blocks.is_alive(uuid)
    }

    pub fn holders(&self, block: u64) -> Vec<String> {
        self.blocks.holders(block)
    }

    /// A reported replica whose length or stamp disagrees with the block the
    /// namespace already stored. Standby queues that report.
    #[must_use]
    pub fn stamp_conflicts(&self, block: u64, bytes: u64, stamp: u64) -> bool {
        self.blocks.stamp_conflicts(block, bytes, stamp)
    }

    #[must_use]
    pub fn generation_stamp(&self) -> u64 {
        self.namespace.genstamp_v2
    }

    #[must_use]
    pub fn last_block_id(&self) -> u64 {
        self.namespace.last_block_id
    }

    pub(crate) fn snapshottable_dir_paths(&self) -> Vec<String> {
        self.namespace
            .snapshottable_dirs()
            .into_iter()
            .map(|(path, _)| path)
            .collect()
    }

    pub fn path_exists(&self, path: &str) -> Result<bool, HdfsError> {
        Ok(self.namespace.lookup(path)?.is_some())
    }

    pub fn file_blocks(&self, path: &str) -> Result<Vec<BlockMeta>, HdfsError> {
        let id = self.namespace.file_id_of(path)?;
        Ok(self.namespace.node(id)?.blocks.clone())
    }

    pub fn inode_id(&self, path: &str) -> Result<u64, HdfsError> {
        self.namespace
            .lookup(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))
    }

    #[must_use]
    pub fn file_count(&self) -> u64 {
        self.namespace.file_count()
    }

    #[must_use]
    pub fn block_count(&self) -> u64 {
        self.namespace.block_count()
    }

    #[must_use]
    pub fn server_defaults(&self) -> (u32, u64, u32) {
        (
            self.default_replication,
            self.default_block_size,
            self.bytes_per_checksum,
        )
    }

    #[must_use]
    pub fn configured_defaults(&self) -> ServerDefaults {
        ServerDefaults {
            replication: self.default_replication,
            block_size: self.default_block_size,
            bytes_per_checksum: self.bytes_per_checksum,
            checksum_type: self.checksum_type.clone(),
        }
    }

    /// Install `dfs.replication`, `dfs.blocksize`, `dfs.bytes-per-checksum`,
    /// and `dfs.checksum.type` from the loaded configuration.
    pub fn set_server_defaults(&mut self, defaults: ServerDefaults) {
        self.default_replication = defaults.replication;
        self.default_block_size = defaults.block_size;
        self.bytes_per_checksum = defaults.bytes_per_checksum;
        self.checksum_type = defaults.checksum_type;
        self.blocks.set_default_replication(defaults.replication);
    }

    #[must_use]
    pub fn default_replication(&self) -> u32 {
        self.default_replication
    }

    #[must_use]
    pub fn default_block_size(&self) -> u64 {
        self.default_block_size
    }

    #[must_use]
    pub fn in_safemode(&self) -> bool {
        self.manual_safe || self.blocks.in_safemode()
    }

    pub fn set_safe_mode(&mut self, action: &str) -> Result<bool, HdfsError> {
        match action {
            "enter" => self.manual_safe = true,
            "leave" => self.manual_safe = false,
            "get" => {}
            _ => {
                return Err(HdfsError::InvalidArgument(action.to_string()));
            }
        }
        Ok(self.in_safemode())
    }

    #[must_use]
    pub fn lease_paths(&self, holder: &str) -> Vec<String> {
        self.leases.paths(holder)
    }

    #[must_use]
    pub fn lease_last(&self, holder: &str) -> Option<u64> {
        self.leases.last(holder)
    }

    #[must_use]
    pub fn stats(&self) -> (u64, u64, u64) {
        (self.capacity, self.used, self.remaining)
    }

    #[must_use]
    pub fn datanode_report(&self) -> Vec<String> {
        self.blocks.live_nodes()
    }

    #[must_use]
    pub fn node_storage(&self, uuid: &str) -> (u64, u64, u64) {
        self.storage.get(uuid).copied().unwrap_or((0, 0, 0))
    }

    #[must_use]
    pub fn node_alive(&self, uuid: &str) -> bool {
        self.blocks.node_alive(uuid).unwrap_or(false)
    }

    #[must_use]
    pub fn node_blocks(&self, uuid: &str) -> u64 {
        self.blocks.node_blocks(uuid)
    }

    #[must_use]
    pub fn blocks_on_node(&self, uuid: &str) -> Vec<u64> {
        self.blocks.blocks_on_node(uuid)
    }

    #[must_use]
    pub fn block_health(&self) -> crate::blockmap::BlockHealth {
        self.blocks.block_health()
    }

    pub fn note_volume_failures(
        &mut self,
        uuid: &str,
        report: crate::blockmap::VolumeFailureReport,
    ) {
        self.blocks.note_volume_failures(uuid, report);
    }

    #[must_use]
    pub fn node_volume_failures(&self, uuid: &str) -> crate::blockmap::VolumeFailureReport {
        self.blocks.node_volume_failures(uuid)
    }

    #[must_use]
    pub fn volume_failures_total(&self) -> (u64, u64) {
        self.blocks.volume_failures_total()
    }

    #[must_use]
    pub fn node_last(&self, uuid: &str) -> u64 {
        self.blocks.node_last(uuid)
    }

    #[must_use]
    pub fn inode_count(&self) -> u64 {
        self.namespace.inode_count()
    }

    pub fn ui_status(&self, path: &str) -> Result<Option<UiStatus>, HdfsError> {
        let Some(id) = self.namespace.lookup(path)? else {
            return Ok(None);
        };
        Ok(Some(self.ui_status_id(id, path)?))
    }

    pub fn ui_listing(&self, path: &str) -> Result<Vec<UiStatus>, HdfsError> {
        let names = self.namespace.list_names(path)?;
        let mut out = Vec::with_capacity(names.len());
        for name in names {
            let child = join_path(path, &name);
            if let Some(status) = self.ui_status(&child)? {
                out.push(status);
            }
        }
        Ok(out)
    }

    fn ui_status_id(&self, id: u64, path: &str) -> Result<UiStatus, HdfsError> {
        let node = self.namespace.node(id)?;
        let kind = match node.kind {
            Kind::Directory => "DIRECTORY",
            Kind::File => "FILE",
            Kind::Symlink => "SYMLINK",
        };
        let suffix = path.rsplit('/').next().unwrap_or("").to_string();
        let children = if node.kind == Kind::Directory {
            node.child_ids.len() as u64
        } else {
            0
        };
        Ok(UiStatus {
            path_suffix: if path == "/" { String::new() } else { suffix },
            kind,
            length: node.blocks.iter().map(|block| block.num_bytes).sum(),
            replication: node.replication,
            block_size: node.block_size,
            mode: node.mode,
            owner: node.user.clone(),
            group: node.group.clone(),
            mtime: node.mtime,
            atime: node.atime,
            file_id: node.id,
            children,
            storage_policy: if node.kind == Kind::Symlink {
                0
            } else {
                self.namespace
                    .storage_policy_id(node.id)
                    .unwrap_or(node.storage_policy as u8)
            },
            symlink: if node.kind == Kind::Symlink {
                Some(node.target.clone())
            } else {
                None
            },
            has_acl: !node.acls.is_empty(),
            is_encrypted: self.namespace.file_encryption_info(node.id).is_some(),
        })
    }

    pub fn ui_listing_batch(
        &self,
        path: &str,
        start_after: &[u8],
        limit: usize,
    ) -> Result<(Vec<UiStatus>, usize), HdfsError> {
        let Some(status) = self.ui_status(path)? else {
            return Err(HdfsError::NotFound(format!("File {path} does not exist.")));
        };
        if status.kind != "DIRECTORY" {
            let mut single = status;
            single.path_suffix.clear();
            return Ok((vec![single], 0));
        }
        let names = self.namespace.list_names(path)?;
        let start_str = std::str::from_utf8(start_after).unwrap_or("");
        let filtered: Vec<String> = if start_str.is_empty() {
            names
        } else {
            names
                .into_iter()
                .filter(|n| n.as_str() > start_str)
                .collect()
        };
        let total = filtered.len();
        let take = total.min(limit.max(1));
        let remaining = total.saturating_sub(take);
        let mut out = Vec::with_capacity(take);
        for name in filtered.into_iter().take(take) {
            let child = join_path(path, &name);
            if let Some(st) = self.ui_status(&child)? {
                out.push(st);
            }
        }
        Ok((out, remaining))
    }

    pub fn create_symlink(
        &mut self,
        target: &str,
        link: &str,
        mode: u16,
        create_parent: bool,
    ) -> Result<(u64, u64), HdfsError> {
        self.write_allowed(link)?;
        if create_parent {
            if let Some((parent, _)) = link.rsplit_once('/') {
                if !parent.is_empty() && self.namespace.lookup(parent)?.is_none() {
                    self.mkdirs(parent, 0o755)?;
                }
            }
        }
        let parent_id = self
            .namespace
            .parent_path_id(link)
            .map_err(|err| match err {
                HdfsError::NotFound(_) => HdfsError::Remote {
                    class: "java.io.FileNotFoundException".into(),
                    message: format!("Parent directory doesn't exist: {link}"),
                },
                other => other,
            })?;
        self.namespace
            .verify_quota(parent_id, QuotaCounts { ns: 1, ss: 0 }, None)?;
        let id = self.namespace.alloc_inode();
        let now = self.now;
        self.namespace.symlink(crate::namespace::Symlink {
            inode_id: id,
            path: link.to_string(),
            target: target.to_string(),
            mtime: now,
            atime: now,
            user: create_owner(),
            group: self.resolve_create_group(link),
            mode,
        })?;
        Ok((id, now))
    }

    pub fn get_link_target(&self, path: &str) -> Result<String, HdfsError> {
        let Some(id) = self.namespace.lookup(path)? else {
            return Err(HdfsError::NotFound(format!("File does not exist: {path}")));
        };
        let node = self.namespace.node(id)?;
        if node.kind != Kind::Symlink {
            return Err(HdfsError::Remote {
                class: "java.io.IOException".into(),
                message: format!("Path {path} is not a symbolic link"),
            });
        }
        Ok(node.target.clone())
    }

    /// Port of `FSDirAttrOp.getStoragePolicy`: resolves inherited policy and
    /// maps `0` (unspecified) to the suite's default policy (`HOT` = 7).
    pub fn storage_policy_of(&self, path: &str) -> Result<u8, HdfsError> {
        let Some(id) = self.namespace.lookup(path)? else {
            return Err(HdfsError::NotFound(format!(
                "File/Directory does not exist: {path}"
            )));
        };
        let raw = self.namespace.storage_policy_id(id)?;
        Ok(crate::storage_policy::policy_by_id(raw).id)
    }

    pub fn set_storage_policy(&mut self, path: &str, policy_id: u8) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.namespace.set_storage_policy_checked(path, policy_id)
    }

    pub fn mkdirs(&mut self, path: &str, mode: u16) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        if self.namespace.lookup(path)?.is_none() {
            let parent = self.namespace.parent_path_id(path)?;
            self.namespace
                .verify_quota(parent, QuotaCounts { ns: 1, ss: 0 }, None)?;
        }
        let id = self.namespace.alloc_inode();
        let group = self.resolve_create_group(path);
        self.namespace
            .mkdir(id, path, self.now, &create_owner(), &group, mode)
    }

    /// Hadoop FSDirMkdirOp / FSDirWriteFileOp: a newly created inode inherits
    /// its parent directory's group (walking up to root if intermediate
    /// directories do not yet exist).
    fn resolve_create_group(&self, path: &str) -> String {
        let mut cursor = path;
        while let Some((parent, _)) = cursor.rsplit_once('/') {
            let dir = if parent.is_empty() { "/" } else { parent };
            if let Ok(Some(pid)) = self.namespace.lookup(dir) {
                if let Ok(node) = self.namespace.node(pid) {
                    return node.group.clone();
                }
            }
            if dir == "/" {
                break;
            }
            cursor = parent;
        }
        self.namespace
            .lookup("/")
            .ok()
            .flatten()
            .and_then(|id| self.namespace.node(id).ok())
            .map(|node| node.group.clone())
            .unwrap_or_default()
    }

    pub fn create(
        &mut self,
        path: &str,
        client: &str,
        machine: &str,
        replication: u32,
        mode: u16,
    ) -> Result<(), HdfsError> {
        self.open_file(path, client, machine, replication, mode, false)
    }

    /// `startFile`. `overwrite` replaces a file the way `CreateFlag.OVERWRITE`
    /// does, including a file another client still has open. Without it, an
    /// open file is `AlreadyBeingCreatedException` until the soft limit, and
    /// a closed file is `FileAlreadyExistsException`.
    pub fn open_file(
        &mut self,
        path: &str,
        client: &str,
        machine: &str,
        replication: u32,
        mode: u16,
        overwrite: bool,
    ) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        let replication = if replication == 0 {
            self.default_replication
        } else {
            replication
        };
        let overwritten = if overwrite {
            self.namespace.collect_block_ids(path)?
        } else {
            Vec::new()
        };
        if self.namespace.lookup(path)?.is_none() {
            let parent = self.namespace.parent_path_id(path)?;
            self.namespace
                .verify_quota(parent, QuotaCounts { ns: 1, ss: 0 }, None)?;
        }
        if let Some(info) = self.get_file_info(path)? {
            if info.kind == "dir" {
                return Err(HdfsError::AlreadyExists(path.to_string()));
            }
            if !overwrite {
                if info.under_construction {
                    let holder = info.lease.clone();
                    // Same holder, or the soft limit has not passed:
                    // `recoverLeaseInternal` (`FSNamesystem.java` 2950-3008).
                    if holder == client || !self.leases.soft_expired(path, self.now) {
                        return Err(HdfsError::Protocol(format!(
                            "{path} lease is held by {holder}"
                        )));
                    }
                    if info.blocks.is_empty() {
                        // Empty file: `internalReleaseLease` closes it, then
                        // `startFile` still throws `FileAlreadyExistsException`
                        // (`FSDirWriteFileOp.java` 388-392).
                        self.close_uc(path)?;
                        return Err(HdfsError::AlreadyExists(path.to_string()));
                    }
                    return Err(HdfsError::Protocol(format!(
                        "{path} lease recovery is in progress"
                    )));
                }
                return Err(HdfsError::AlreadyExists(path.to_string()));
            }
            self.leases.release(path);
        }
        let inherited_copy_policy = self
            .namespace
            .parent_path_id(path)
            .ok()
            .and_then(|pid| self.namespace.storage_policy_id(pid).ok())
            .and_then(crate::storage_policy::exact_policy_by_id)
            .filter(|p| p.copy_on_create_file)
            .map(|p| u32::from(p.id))
            .unwrap_or(0);
        let parent_path = path
            .rsplit_once('/')
            .map(|(p, _)| if p.is_empty() { "/" } else { p })
            .unwrap_or("/");
        let inherited_ec_policy_id = self
            .namespace
            .effective_ec_policy_for_path(parent_path)
            .ok()
            .flatten()
            .map(|p| p.id as u8)
            .unwrap_or(0);
        let eff_replication = if inherited_ec_policy_id > 0 {
            0
        } else {
            replication
        };
        let id = self.namespace.alloc_inode();
        self.namespace.add_file(NewFile {
            inode_id: id,
            path: path.to_string(),
            replication: eff_replication,
            mtime: self.now,
            atime: self.now,
            block_size: self.default_block_size,
            blocks: Vec::new(),
            user: create_owner(),
            group: self.resolve_create_group(path),
            mode,
            client_name: client.to_string(),
            client_machine: machine.to_string(),
            overwrite,
            storage_policy: inherited_copy_policy,
            ec_policy_id: inherited_ec_policy_id,
            under_construction: true,
        })?;
        let unreferenced = self.namespace.filter_unreferenced_blocks(&overwritten);
        self.forget_blocks(&unreferenced);
        self.leases.grant(client, path, self.now)
    }

    pub fn add_block(
        &mut self,
        path: &str,
        client: &str,
        previous: Option<&BlockMeta>,
        excluded: &[String],
    ) -> Result<(BlockMeta, Vec<String>), HdfsError> {
        self.write_allowed(path)?;
        self.require_holder(path, client)?;
        let replication = self.file_replication(path)?;
        let writer = self.file_writer(path);
        let id = self.namespace.file_id_of(path)?;
        let ec_policy_id = self.namespace.node(id)?.ec_policy_id;
        let block_size = self.namespace.node(id)?.block_size;
        let policy_id = self.namespace.storage_policy_id(id)?;
        if ec_policy_id > 0 {
            let ec_proto = crate::erasure_coding::get_by_id(&self.namespace, ec_policy_id)
                .ok_or_else(|| {
                    crate::erasure_coding::io_error(format!(
                        "Unknown erasure coding policy id {ec_policy_id}"
                    ))
                })?;
            let ec_policy = crate::erasure_coding::proto_to_policy(&ec_proto)
                .ok_or_else(|| crate::erasure_coding::io_error("Invalid EC policy schema"))?;
            let total_units = ec_policy.num_all_units();
            let min_units = ec_policy.num_data_units;
            let targets = self
                .choose_targets_for_policy(
                    total_units,
                    writer.as_deref(),
                    excluded,
                    block_size,
                    policy_id,
                    true,
                )
                .map_err(|err| self.placement_error(path, excluded, err))?;
            if (targets.len() as u32) < min_units {
                return Err(HdfsError::Remote {
                    class: "java.io.IOException".into(),
                    message: format!(
                        "File {path} could only be written to {} of the {min_units} minReplication nodes for EC policy {}.",
                        targets.len(),
                        ec_policy.name
                    ),
                });
            }
            let penultimate = self.commit_previous(path, previous)?;
            let group_id = self.namespace.next_striped_block_group_id();
            let gen_stamp = self.namespace.next_stamp();
            let block = BlockMeta {
                id: group_id,
                num_bytes: 0,
                gen_stamp,
            };
            self.namespace
                .add_block(path, penultimate.clone(), block.clone())?;
            if let Some(prev) = penultimate {
                self.blocks.remember_striped_block(
                    prev.id,
                    ec_policy.clone(),
                    prev.num_bytes,
                    prev.gen_stamp,
                    true,
                );
            }
            self.blocks.expect_under_construction(block.id, total_units);
            self.blocks.remember_striped_block(
                block.id,
                ec_policy,
                block.num_bytes,
                block.gen_stamp,
                false,
            );
            self.blocks.add_expected_pending(block.id, &targets);
            return Ok((block, targets));
        }
        let targets = self
            .choose_targets_for_policy(
                replication,
                writer.as_deref(),
                excluded,
                block_size,
                policy_id,
                true,
            )
            .map_err(|err| self.placement_error(path, excluded, err))?;
        // `FSDirWriteFileOp.storeAllocatedBlock` commits the previous last
        // block from the client's `previous` (`FSDirWriteFileOp.java` 252).
        let penultimate = self.commit_previous(path, previous)?;
        self.verify_add_block_quota(path, penultimate.as_ref(), replication)?;
        let block = self.namespace.alloc_block();
        self.namespace
            .add_block(path, penultimate.clone(), block.clone())?;
        if let Some(previous) = penultimate {
            self.blocks.remember_block(
                previous.id,
                replication,
                previous.num_bytes,
                previous.gen_stamp,
                true,
            );
        }
        self.blocks.expect_under_construction(block.id, replication);
        self.blocks.remember_block(
            block.id,
            replication,
            block.num_bytes,
            block.gen_stamp,
            false,
        );
        for target in &targets {
            self.blocks.placement.schedule(block.id, target);
        }
        self.pipeline.insert(block.id, targets.clone());
        Ok((block, targets))
    }

    fn commit_previous(
        &self,
        path: &str,
        previous: Option<&BlockMeta>,
    ) -> Result<Option<BlockMeta>, HdfsError> {
        let Some(previous) = previous else {
            return Ok(None);
        };
        let id = self.namespace.file_id_of(path)?;
        let last = self
            .namespace
            .node(id)?
            .blocks
            .last()
            .cloned()
            .ok_or_else(|| {
                HdfsError::Protocol(format!(
                    "Cannot allocate block in {path}: passed 'previous' block {} does not match actual last block in file",
                    previous.id
                ))
            })?;
        if last.id != previous.id {
            return Err(HdfsError::Protocol(format!(
                "Cannot allocate block in {path}: passed 'previous' block {} does not match actual last block in file {}",
                previous.id, last.id
            )));
        }
        let gen_stamp = if previous.gen_stamp == 0 {
            last.gen_stamp
        } else {
            previous.gen_stamp
        };
        Ok(Some(BlockMeta {
            id: previous.id,
            num_bytes: previous.num_bytes,
            gen_stamp,
        }))
    }

    /// `false` is a too-early complete: the last block is not minimally
    /// replicated (`FSDirWriteFileOp.completeFileInternal` 732-740). The
    /// committed length is kept and the file stays open.
    pub fn complete(
        &mut self,
        path: &str,
        client: &str,
        len: Option<u64>,
    ) -> Result<bool, HdfsError> {
        self.write_allowed(path)?;
        self.require_holder(path, client)?;
        let id = self.namespace.file_id_of(path)?;
        let blocks = self.namespace.node(id)?.blocks.clone();
        if blocks.is_empty() {
            self.close_uc_by_id(id, path)?;
            return Ok(true);
        }
        if blocks.len() >= 2 {
            let previous = &blocks[blocks.len() - 2];
            if self.blocks.holders(previous.id).is_empty() {
                return Ok(false);
            }
        }
        let last_blk = blocks.last().expect("last block");
        let last_id = last_blk.id;
        let ec_policy_id = self.namespace.node(id)?.ec_policy_id;
        let replicated = if ec_policy_id != 0 {
            let final_len = len.unwrap_or(last_blk.num_bytes);
            let min_needed = crate::erasure_coding::get_by_id(&self.namespace, ec_policy_id)
                .and_then(|p| crate::erasure_coding::proto_to_policy(&p))
                .map(|pol| {
                    hdfs_ec::real_data_block_num(final_len, pol.cell_size, pol.num_data_units)
                        as usize
                })
                .unwrap_or(1)
                .max(1);
            self.blocks
                .striped_holders(last_id)
                .iter()
                .map(|(_, idx)| *idx)
                .collect::<std::collections::BTreeSet<u8>>()
                .len()
                >= min_needed
        } else {
            !self.blocks.holders(last_id).is_empty()
        };
        // Hadoop `commitOrCompleteLastBlock` is a no-op when `last` is null
        // (`BlockManager.java` 1209-1210). Keep an already-committed length.
        if let Some(len) = len {
            let old_len = blocks.last().map(|block| block.num_bytes).unwrap_or(0);
            if len > old_len {
                let replication = self.namespace.node(id)?.replication;
                let delta = len
                    .saturating_sub(old_len)
                    .saturating_mul(u64::from(replication));
                let parent = self
                    .namespace
                    .parent_id(id)?
                    .ok_or_else(|| HdfsError::Protocol(format!("{path} has no parent")))?;
                self.namespace.verify_quota(
                    parent,
                    QuotaCounts {
                        ns: 0,
                        ss: i64::try_from(delta).unwrap_or(i64::MAX),
                    },
                    None,
                )?;
            }
            let node = self.namespace.node_mut_of(id)?;
            if let Some(block) = node.blocks.last_mut() {
                block.num_bytes = len;
            }
            if let Some(block) = self.namespace.node(id)?.blocks.last().cloned() {
                if ec_policy_id != 0 {
                    if let Some(pol) =
                        crate::erasure_coding::get_by_id(&self.namespace, ec_policy_id)
                            .and_then(|p| crate::erasure_coding::proto_to_policy(&p))
                    {
                        self.blocks.remember_striped_block(
                            block.id,
                            pol,
                            block.num_bytes,
                            block.gen_stamp,
                            false,
                        );
                    }
                } else {
                    let replication = self.namespace.node(id)?.replication;
                    self.blocks.remember_block(
                        block.id,
                        replication,
                        block.num_bytes,
                        block.gen_stamp,
                        false,
                    );
                }
            }
        }
        if !replicated {
            return Ok(false);
        }
        self.close_uc_by_id(id, path)?;
        Ok(true)
    }

    pub fn renew_lease(&mut self, client: &str) -> Result<(), HdfsError> {
        self.leases.renew(client, self.now)
    }

    /// Live capacity and replica counts for `getFsStats`.
    #[must_use]
    pub fn fs_stats(&self) -> FsStats {
        let mut under_replicated = 0u64;
        let mut corrupt_blocks = 0u64;
        let mut missing_blocks = 0u64;
        let mut missing_repl_one_blocks = 0u64;
        for node in self.namespace.nodes.values() {
            if node.kind != Kind::File {
                continue;
            }
            let open = node
                .client_name
                .as_ref()
                .is_some_and(|client| !client.is_empty());
            let last = node.blocks.len().saturating_sub(1);
            for (index, block) in node.blocks.iter().enumerate() {
                if open && index == last {
                    continue;
                }
                if self.blocks.block_complete(block.id) == Some(false) {
                    continue;
                }
                let census = self.blocks.replica_census(block.id);
                if self.blocks.block_corrupt(block.id) {
                    corrupt_blocks = corrupt_blocks.saturating_add(1);
                    continue;
                }
                if census.stored == 0 {
                    missing_blocks = missing_blocks.saturating_add(1);
                    if node.replication == 1 {
                        missing_repl_one_blocks = missing_repl_one_blocks.saturating_add(1);
                    }
                    continue;
                }
                if (census.live as u32) < node.replication {
                    under_replicated = under_replicated.saturating_add(1);
                }
            }
        }
        FsStats {
            capacity: self.capacity,
            used: self.used,
            remaining: self.remaining,
            under_replicated,
            corrupt_blocks,
            missing_blocks,
            missing_repl_one_blocks,
            blocks_in_future: 0,
            pending_deletion_blocks: self.blocks.pending_deletion_blocks(),
        }
    }

    /// Hadoop 3.5.0 `FSNamesystem.fsync`. The file stays under construction.
    /// `last_block_length > 0` updates the last block (`updateLengthOfLastBlock`).
    /// `file_id` 0 is `INodeId.GRANDFATHER_INODE_ID` and skips the inode check.
    pub fn fsync(
        &mut self,
        path: &str,
        client: &str,
        last_block_length: i64,
        file_id: u64,
    ) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        let id = self.check_open_lease(path, client, file_id)?;
        if last_block_length > 0 {
            let len = last_block_length as u64;
            {
                let node = self.namespace.node_mut_of(id)?;
                let Some(last) = node.blocks.last_mut() else {
                    return Err(HdfsError::Protocol(format!(
                        "{path} has no block under construction"
                    )));
                };
                last.num_bytes = len;
            }
            let node = self.namespace.node(id)?;
            if let Some(block) = node.blocks.last().cloned() {
                let ec_policy_id = node.ec_policy_id;
                if ec_policy_id != 0 {
                    if let Some(pol) =
                        crate::erasure_coding::get_by_id(&self.namespace, ec_policy_id)
                            .and_then(|p| crate::erasure_coding::proto_to_policy(&p))
                    {
                        self.blocks.remember_striped_block(
                            block.id,
                            pol,
                            block.num_bytes,
                            block.gen_stamp,
                            false,
                        );
                    }
                } else {
                    self.blocks.remember_block(
                        block.id,
                        node.replication,
                        block.num_bytes,
                        block.gen_stamp,
                        false,
                    );
                }
            }
        }
        Ok(())
    }

    /// Hadoop 3.5.0 `FSNamesystem.checkLease`.
    fn check_open_lease(&self, path: &str, client: &str, file_id: u64) -> Result<u64, HdfsError> {
        let Some(id) = self.namespace.lookup(path)? else {
            return Err(HdfsError::NotFound(format!(
                "File does not exist: {path} (inode {file_id}) holder {client}"
            )));
        };
        if file_id != 0 && file_id != id {
            return Err(HdfsError::Protocol(format!(
                "{path} inode {id} does not match fileId {file_id}"
            )));
        }
        let node = self.namespace.node(id)?;
        if node.kind != Kind::File {
            return Err(HdfsError::Protocol(format!(
                "INode is not a regular file: {path} (inode {file_id})"
            )));
        }
        if node.client_name.is_none() {
            return Err(HdfsError::Protocol(format!(
                "File is not open for writing: {path} (inode {file_id})"
            )));
        }
        let owner = node.client_name.clone().unwrap_or_default();
        if owner != client {
            return Err(HdfsError::Protocol(format!(
                "Client (={client}) is not the lease owner (={owner}): {path} (inode {file_id})"
            )));
        }
        self.require_holder(path, client)?;
        Ok(id)
    }

    /// `FSNamesystem.bumpBlockGenerationStamp`. The stored last-block stamp
    /// stays until `updatePipeline`. The returned block carries the new stamp.
    pub fn update_block_for_pipeline(
        &mut self,
        path: &str,
        client: &str,
    ) -> Result<BlockMeta, HdfsError> {
        self.write_allowed(path)?;
        self.require_holder(path, client)?;
        let id = self.namespace.file_id_of(path)?;
        let stamp = self.namespace.next_stamp();
        let node = self.namespace.node(id)?;
        let last = node.blocks.last().ok_or_else(|| {
            HdfsError::Protocol(format!("{path} has no block for a pipeline update"))
        })?;
        let mut located = last.clone();
        located.gen_stamp = stamp;
        Ok(located)
    }

    /// `NameNodeRpcServer.updateBlockForPipeline` looks the file up by block id.
    pub fn bump_block_generation_stamp(
        &mut self,
        block_id: u64,
        client: &str,
    ) -> Result<(String, BlockMeta, Vec<String>), HdfsError> {
        let path = self.require_uc_block(block_id, client)?;
        let block = self.update_block_for_pipeline(&path, client)?;
        let targets = self.pipeline_targets(block_id);
        Ok((path, block, targets))
    }

    pub fn update_pipeline(
        &mut self,
        path: &str,
        client: &str,
        stamp: u64,
        targets: &[String],
    ) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.require_holder(path, client)?;
        let id = self.namespace.file_id_of(path)?;
        let node = self.namespace.node_mut_of(id)?;
        let last = node.blocks.last_mut().ok_or_else(|| {
            HdfsError::Protocol(format!("{path} has no block for a pipeline update"))
        })?;
        last.gen_stamp = stamp;
        let block_id = last.id;
        self.record_pipeline_space(block_id, targets);
        self.pipeline.insert(block_id, targets.to_vec());
        Ok(())
    }

    /// `FSNamesystem.updatePipeline`. `new_stamp` must be ahead of the stored
    /// last block, and `new_bytes` must not shrink it.
    pub fn update_pipeline_for_block(
        &mut self,
        client: &str,
        old_id: u64,
        new_id: u64,
        new_stamp: u64,
        new_bytes: u64,
        targets: &[String],
    ) -> Result<(String, Vec<BlockMeta>), HdfsError> {
        if old_id != new_id {
            return Err(HdfsError::Protocol(format!(
                "block {new_id} and block {old_id} have different block identifiers"
            )));
        }
        let path = self.require_uc_block(old_id, client)?;
        let id = self.namespace.file_id_of(&path)?;
        let last = self
            .namespace
            .node(id)?
            .blocks
            .last()
            .cloned()
            .ok_or_else(|| {
                HdfsError::Protocol(format!("{path} has no block for a pipeline update"))
            })?;
        if new_stamp <= last.gen_stamp {
            return Err(HdfsError::Protocol(format!(
                "Update block {old_id} but the new generation stamp {new_stamp} is not larger than {}",
                last.gen_stamp
            )));
        }
        if new_bytes < last.num_bytes {
            return Err(HdfsError::Protocol(format!(
                "Update block {old_id} (size={}) to a smaller size {new_bytes}",
                last.num_bytes
            )));
        }
        {
            let node = self.namespace.node_mut_of(id)?;
            let stored = node.blocks.last_mut().expect("last block");
            stored.gen_stamp = new_stamp;
            stored.num_bytes = new_bytes;
        }
        self.record_pipeline_space(old_id, targets);
        self.pipeline.insert(old_id, targets.to_vec());
        Ok((path.clone(), self.namespace.node(id)?.blocks.clone()))
    }

    /// `FSNamesystem.getAdditionalDatanode`. The reply lists `existings` plus
    /// the newly chosen live nodes, matching `returnChosenNodes`.
    pub fn get_additional_datanode(
        &self,
        path: &str,
        client: &str,
        block_id: u64,
        existings: &[String],
        excludes: &[String],
        num_additional: u32,
    ) -> Result<(BlockMeta, Vec<String>), HdfsError> {
        self.write_allowed(path)?;
        self.require_holder(path, client)?;
        let id = self.namespace.file_id_of(path)?;
        let node = self.namespace.node(id)?;
        if node.client_name.as_deref() != Some(client) {
            return Err(HdfsError::Protocol(format!(
                "{path} is not under construction for {client}"
            )));
        }
        let last = node
            .blocks
            .iter()
            .find(|block| block.id == block_id)
            .ok_or_else(|| HdfsError::Protocol(format!("{path} has no block {block_id}")))?;
        let mut blocked = existings.to_vec();
        blocked.extend(excludes.iter().cloned());
        let mut chosen = existings.to_vec();
        let mut live = self.live_places();
        live.retain(|place| self.blocks.placement.fits(&place.uuid, node.block_size));
        let writer = self.file_writer(path);
        let writer_rack = writer.as_deref().map(|name| self.rack_for_reader(name));
        let needed = existings.len().saturating_add(num_additional as usize);
        let policy_id = self.namespace.storage_policy_id(id)?;
        let policy = crate::storage_policy::policy_by_id(policy_id);
        let mut chosen_types: Vec<crate::storage_policy::StorageType> = existings
            .iter()
            .map(|uuid| self.storage_type_of(uuid))
            .collect();
        let mut unavailables: Vec<crate::storage_policy::StorageType> = Vec::new();
        while chosen.len() < needed {
            let desired = policy.choose_storage_types_with_fallback(
                needed,
                &chosen_types,
                &unavailables,
                true,
            );
            let Some(&want) = desired.first() else {
                break;
            };
            let candidates: Vec<_> = live
                .iter()
                .filter(|place| self.datanode_has_storage_type(&place.uuid, want))
                .cloned()
                .collect();
            let picked = crate::topology::choose_targets(
                &candidates,
                writer.as_deref(),
                writer_rack.as_deref(),
                1,
                self.target_cursor.wrapping_add(chosen.len()),
                &blocked,
            );
            if let Some(uuid) = picked.into_iter().next() {
                blocked.push(uuid.clone());
                chosen.push(uuid);
                chosen_types.push(want);
            } else if !unavailables.contains(&want) {
                unavailables.push(want);
            } else {
                break;
            }
        }
        if chosen.len() < needed {
            for node in live {
                if chosen.len() >= needed {
                    break;
                }
                if blocked.iter().any(|known| known == &node.uuid) {
                    continue;
                }
                if chosen.iter().any(|known| known == &node.uuid) {
                    continue;
                }
                chosen.push(node.uuid);
            }
        }
        Ok((last.clone(), chosen))
    }

    #[must_use]
    pub fn pipeline_targets(&self, block_id: u64) -> Vec<String> {
        let stored = self.blocks.holders(block_id);
        if stored.is_empty() {
            self.pipeline.get(&block_id).cloned().unwrap_or_default()
        } else {
            stored
        }
    }

    fn require_uc_block(&self, block_id: u64, client: &str) -> Result<String, HdfsError> {
        let Some(path) = self.path_of_block(block_id)? else {
            return Err(HdfsError::Protocol(format!(
                "block {block_id} does not exist."
            )));
        };
        self.write_allowed(&path)?;
        let id = self.namespace.file_id_of(&path)?;
        let node = self.namespace.node(id)?;
        if node.client_name.is_none() {
            return Err(HdfsError::Protocol(format!(
                "The file block {block_id} belonged to is not under construction."
            )));
        }
        let Some(last) = node.blocks.last() else {
            return Err(HdfsError::Protocol(format!(
                "{path} has no block for a pipeline update"
            )));
        };
        if last.id != block_id {
            return Err(HdfsError::Protocol(format!(
                "block {block_id} is not the last block of {path}"
            )));
        }
        match self.leases.holder(&path) {
            Some(holder) if holder == client => Ok(path),
            Some(_) | None => Err(HdfsError::Protocol(format!(
                "Lease mismatch: block {block_id} is accessed by a non lease holder {client}"
            ))),
        }
    }

    pub fn abandon_block(&mut self, path: &str, client: &str, block: u64) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.require_holder(path, client)?;
        let id = self.namespace.file_id_of(path)?;
        let node = self.namespace.node_mut_of(id)?;
        let Some(pos) = node.blocks.iter().position(|item| item.id == block) else {
            return Err(HdfsError::NotFound(block.to_string()));
        };
        node.blocks.remove(pos);
        // Hadoop 3.5.0 FSDirWriteFileOp.unprotectedRemoveBlock removes the
        // abandoned block from the block map (FSDirWriteFileOp.java 79-89),
        // which calls BlocksMap.removeBlock (BlockManager.java 5255-5261).
        self.namespace.unindex_uc_block(block);
        self.pipeline.remove(&block);
        self.forget_blocks(&[block]);
        Ok(())
    }

    pub fn delete(&mut self, path: &str) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        let gone = self.namespace.delete_returning_blocks(path, self.now)?;
        self.leases.release(path);
        let unreferenced = self.namespace.filter_unreferenced_blocks(&gone);
        self.forget_blocks(&unreferenced);
        Ok(())
    }

    pub fn rename(&mut self, src: &str, dst: &str, overwrite: bool) -> Result<(), HdfsError> {
        self.write_allowed(src)?;
        self.write_allowed(dst)?;
        let overwritten = if overwrite {
            self.namespace.collect_block_ids(dst)?
        } else {
            Vec::new()
        };
        let holder = self.leases.holder(src).map(str::to_string);
        self.verify_rename_quota(src, dst, overwrite)?;
        self.namespace.rename(src, dst, self.now, overwrite)?;
        let unreferenced = self.namespace.filter_unreferenced_blocks(&overwritten);
        self.forget_blocks(&unreferenced);
        if let Some(holder) = holder {
            self.leases.release(src);
            self.leases.grant(&holder, dst, self.now)?;
        }
        Ok(())
    }

    pub fn set_permission(&mut self, path: &str, mode: u16) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.namespace.set_permission(path, mode)
    }

    pub fn set_owner(&mut self, path: &str, user: &str, group: &str) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.namespace.set_owner(path, Some(user), Some(group))
    }

    pub fn set_times(&mut self, path: &str, mtime: i64, atime: i64) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.namespace.set_times(path, mtime, atime)
    }

    pub(crate) fn set_acl(
        &mut self,
        path: &str,
        mode: u16,
        feature: Vec<crate::namespace::AclRecord>,
    ) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.namespace.set_acl(path, mode, feature)
    }

    pub(crate) fn set_node_acls(
        &mut self,
        path: &str,
        acls: Vec<crate::namespace::AclRecord>,
    ) -> Result<(), HdfsError> {
        self.namespace.set_node_acls(path, acls)
    }

    pub(crate) fn set_xattr(
        &mut self,
        path: &str,
        xattr: &crate::namespace::XAttrRecord,
        flag: u32,
        max_per_inode: usize,
        max_size: usize,
    ) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.namespace
            .set_xattr(path, xattr, flag, max_per_inode, max_size, false)
    }

    pub(crate) fn remove_xattr(
        &mut self,
        path: &str,
        namespace: u8,
        name: &str,
    ) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.namespace.remove_xattr(path, namespace, name, false)
    }

    pub(crate) fn node_by_path(&self, path: &str) -> Result<&crate::namespace::Node, HdfsError> {
        let id = self
            .namespace
            .lookup(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        self.namespace.node(id)
    }
    pub(crate) fn set_node_xattr_internal(
        &mut self,
        path: &str,
        xattr: crate::namespace::XAttrRecord,
    ) -> Result<(), HdfsError> {
        self.namespace.set_node_xattr_internal(path, xattr)
    }

    pub(crate) fn create_encryption_zone(
        &mut self,
        path: &str,
        suite: i32,
        version: i32,
        key_name: &str,
    ) -> Result<crate::namespace::XAttrRecord, HdfsError> {
        self.write_allowed(path)?;
        self.namespace
            .create_encryption_zone(path, suite, version, key_name)
    }

    pub(crate) fn list_encryption_zones(
        &self,
        prev_id: i64,
        max_responses: usize,
    ) -> (
        Vec<hdfs_proto::vendor::hadoop::hdfs::EncryptionZoneProto>,
        bool,
    ) {
        self.namespace.list_encryption_zones(prev_id, max_responses)
    }

    pub(crate) fn get_ez_for_path(
        &self,
        path: &str,
    ) -> Result<Option<hdfs_proto::vendor::hadoop::hdfs::EncryptionZoneProto>, HdfsError> {
        let Some(ez) = self.namespace.get_encryption_zone_for_path(path)? else {
            return Ok(None);
        };
        let Some(ez_path) = self.namespace.full_path_of(ez.inode_id) else {
            return Ok(None);
        };
        Ok(Some(ez.to_proto(ez_path)))
    }

    pub(crate) fn file_encryption_info_for_path(
        &self,
        path: &str,
    ) -> Result<Option<hdfs_proto::vendor::hadoop::hdfs::FileEncryptionInfoProto>, HdfsError> {
        let (clean, is_raw) = crate::encryption::strip_reserved_raw(path);
        if is_raw {
            return Ok(None);
        }
        let Some(id) = self.namespace.lookup(clean)? else {
            return Ok(None);
        };
        Ok(self.namespace.file_encryption_info(id))
    }

    #[must_use]
    pub(crate) fn encryption_zone_paths(&self) -> Vec<String> {
        self.namespace.encryption_zone_paths()
    }

    pub fn file_block_size(&self, path: &str) -> Result<u64, HdfsError> {
        let id = self.namespace.file_id_of(path)?;
        Ok(self.namespace.node(id)?.block_size)
    }

    pub fn set_block_size(&mut self, path: &str, block_size: u64) -> Result<(), HdfsError> {
        let size = if block_size == 0 {
            self.default_block_size
        } else {
            block_size
        };
        let id = self.namespace.file_id_of(path)?;
        self.namespace.node_mut_of(id)?.block_size = size;
        Ok(())
    }

    pub fn directory_not_empty(&self, path: &str) -> Result<bool, HdfsError> {
        self.namespace.directory_not_empty(path)
    }

    pub(crate) fn namespace(&self) -> &crate::namespace::Namespace {
        &self.namespace
    }

    pub(crate) fn namespace_mut(&mut self) -> &mut crate::namespace::Namespace {
        &mut self.namespace
    }

    pub fn list_names(&self, path: &str) -> Result<Vec<String>, HdfsError> {
        self.namespace.list_names(path)
    }

    pub fn get_file_info(&self, path: &str) -> Result<Option<FileInfo>, HdfsError> {
        if let Some(resolved) = crate::snapshot::resolve_snapshot_path(&self.namespace, path)? {
            return match resolved {
                crate::snapshot::ResolvedSnapshot::DotSnapshotDir { root_node, .. } => {
                    Ok(Some(FileInfo {
                        path: path.to_string(),
                        kind: "dir",
                        len: 0,
                        replication: 0,
                        block_size: 0,
                        mode: root_node.mode,
                        owner: root_node.user,
                        group: root_node.group,
                        under_construction: false,
                        lease: String::new(),
                        blocks: Vec::new(),
                    }))
                }
                crate::snapshot::ResolvedSnapshot::Node(snap) => Ok(Some(FileInfo {
                    path: path.to_string(),
                    kind: if snap.kind == Kind::Directory {
                        "dir"
                    } else {
                        "file"
                    },
                    len: snap.file_len(),
                    replication: snap.replication,
                    block_size: snap.block_size,
                    mode: snap.mode,
                    owner: snap.user,
                    group: snap.group,
                    under_construction: false,
                    lease: String::new(),
                    blocks: snap.blocks.iter().map(|b| b.id).collect(),
                })),
            };
        }
        let Some(id) = self.namespace.lookup(path)? else {
            return Ok(None);
        };
        Ok(Some(self.describe(id)?))
    }

    /// Snapshot-only content summary (length, files, dirs, space) for a subtree.
    #[must_use]
    pub fn snapshot_content_summary_subtree(&self, id: u64) -> (u64, u64, u64, u64) {
        let Ok(node) = self.namespace.node(id) else {
            return (0, 0, 0, 0);
        };
        let mut length = 0u64;
        let mut files = 0u64;
        let mut dirs = 0u64;
        let mut space = 0u64;
        for snap in &node.snapshots {
            for (rel, entry) in &snap.tree {
                if rel.is_empty() {
                    dirs = dirs.saturating_add(1);
                    continue;
                }
                if entry.kind == Kind::Directory {
                    dirs = dirs.saturating_add(1);
                } else {
                    let flen = entry.file_len();
                    length = length.saturating_add(flen);
                    files = files.saturating_add(1);
                    space = space.saturating_add(flen.saturating_mul(u64::from(entry.replication)));
                }
            }
        }
        if node.kind == Kind::Directory {
            for &child in &node.child_ids {
                let (cl, cf, cd, cs) = self.snapshot_content_summary_subtree(child);
                length = length.saturating_add(cl);
                files = files.saturating_add(cf);
                dirs = dirs.saturating_add(cd);
                space = space.saturating_add(cs);
            }
        }
        (length, files, dirs, space)
    }

    pub(crate) fn allow_snapshot(&mut self, root: &str) -> Result<(), HdfsError> {
        self.write_allowed(root)?;
        self.namespace.allow_snapshot(root)
    }

    pub(crate) fn disallow_snapshot(&mut self, root: &str) -> Result<(), HdfsError> {
        self.write_allowed(root)?;
        self.namespace.disallow_snapshot(root)
    }

    pub(crate) fn create_snapshot(
        &mut self,
        root: &str,
        name: &str,
        mtime: u64,
    ) -> Result<String, HdfsError> {
        self.write_allowed(root)?;
        self.namespace.create_snapshot(root, name, mtime)
    }

    pub(crate) fn delete_snapshot(&mut self, root: &str, name: &str) -> Result<(), HdfsError> {
        self.write_allowed(root)?;
        let snap_blocks = self.namespace.collect_snapshot_block_ids(root, name)?;
        self.namespace.delete_snapshot(root, name)?;
        if !snap_blocks.is_empty() {
            let unreferenced = self
                .namespace
                .filter_blocks_not_in_live_or_snapshots(&snap_blocks);
            self.forget_blocks(&unreferenced);
        }
        Ok(())
    }

    pub(crate) fn rename_snapshot(
        &mut self,
        root: &str,
        old_name: &str,
        new_name: &str,
    ) -> Result<(), HdfsError> {
        self.write_allowed(root)?;
        self.namespace.rename_snapshot(root, old_name, new_name)
    }

    pub fn get_listing(&self, path: &str) -> Result<Vec<String>, HdfsError> {
        self.namespace.list_names(path)
    }

    /// Directory listing that resolves `path` once and reads each child inode
    /// directly. `limit == 0` returns every remaining name after `start_after`.
    pub fn list_statuses(
        &self,
        path: &str,
        start_after: &[u8],
        limit: usize,
    ) -> Result<Vec<FileInfo>, HdfsError> {
        let children = self.namespace.list_children(path)?;
        let mut out = Vec::new();
        for (id, name) in children {
            if !start_after.is_empty() && name.as_bytes() <= start_after {
                continue;
            }
            out.push(self.describe_listed(id, name)?);
            if limit > 0 && out.len() >= limit {
                break;
            }
        }
        Ok(out)
    }

    pub fn get_block_locations(&self, path: &str) -> Result<Vec<Located>, HdfsError> {
        let id = self.namespace.file_id_of(path)?;
        let node = self.namespace.node(id)?;
        let mut offset = 0u64;
        let mut out = Vec::new();
        for block in &node.blocks {
            let stored = self.blocks.readable_holders(block.id);
            let dns = if stored.is_empty() {
                self.pipeline.get(&block.id).cloned().unwrap_or_default()
            } else {
                stored
            };
            out.push(Located {
                id: block.id,
                offset,
                len: block.num_bytes,
                stamp: block.gen_stamp,
                dns,
            });
            offset = offset.saturating_add(block.num_bytes);
        }
        Ok(out)
    }

    /// `recoverLease` is forced (`FSNamesystem.java` 2910-2911). It calls
    /// `internalReleaseLease` for this path. `true` means the file is closed.
    pub fn recover_lease(
        &mut self,
        path: &str,
        holder: &str,
    ) -> Result<(bool, Vec<LeaseEdit>), HdfsError> {
        self.write_allowed(path)?;
        let release = self.internal_release_lease(path, Some(holder))?;
        Ok((release.closed, release.edits))
    }

    /// `LeaseManager.checkLeases` (`LeaseManager.java` 575). The hard limit
    /// releases every expired file, including ones that still have a block.
    pub fn check_hard_leases(&mut self) -> Result<Vec<LeaseEdit>, HdfsError> {
        let expired = self.leases.hard_expired(self.now);
        let mut edits = Vec::new();
        for (_holder, path) in expired {
            match self.internal_release_lease(&path, Some(NAMENODE_LEASE_HOLDER)) {
                Ok(release) => edits.extend(release.edits),
                Err(err) => {
                    tracing::warn!(%path, %err, "hard-limit lease release failed");
                }
            }
        }
        Ok(edits)
    }

    /// Commands waiting for this datanode's next heartbeat.
    pub fn take_block_recoveries(&mut self, uuid: &str) -> Vec<BlockRecovery> {
        self.recover_queue.remove(uuid).unwrap_or_default()
    }

    /// `FSNamesystem.commitBlockSynchronization` (`FSNamesystem.java` 4025).
    #[allow(clippy::too_many_arguments)]
    pub fn commit_block_synchronization(
        &mut self,
        block_id: u64,
        new_stamp: u64,
        new_length: u64,
        close_file: bool,
        delete_block: bool,
        new_targets: &[String],
        new_storages: &[String],
    ) -> Result<Vec<LeaseEdit>, HdfsError> {
        self.write_allowed(&format!("block {block_id}"))?;
        let truncate_target = self
            .recovery
            .get(&block_id)
            .and_then(|attempt| attempt.truncate_target.clone());
        let path = if let Some(target) = &truncate_target {
            target.path.clone()
        } else {
            match self.path_of_block(block_id)? {
                Some(found) => found,
                None => {
                    if delete_block {
                        return Ok(Vec::new());
                    }
                    return Err(HdfsError::Protocol(format!("block {block_id} not found")));
                }
            }
        };
        let id = self.namespace.file_id_of(&path)?;
        // Contiguous block synchronization must not rewrite a striped group:
        // the recovered length would be one internal block's length.
        if hdfs_ec::is_striped_block_id(block_id) || self.namespace.node(id)?.ec_policy_id > 0 {
            return Ok(Vec::new());
        }
        let under = self.namespace.node(id)?.client_name.is_some();
        if !under {
            return Ok(Vec::new());
        }
        let expected = self
            .recovery
            .get(&block_id)
            .map(|attempt| attempt.id)
            .unwrap_or(0);
        if expected != new_stamp {
            return Err(HdfsError::Protocol(format!(
                "recovery id {new_stamp} does not match current recovery id {expected} for block {block_id}"
            )));
        }
        if let Some(target) = &truncate_target {
            if !delete_block && new_length != target.new_length {
                return Err(HdfsError::Protocol(format!(
                    "truncate recovery length {new_length} does not match target {} for block {block_id}",
                    target.new_length
                )));
            }
        }
        let live_block_id = truncate_target
            .as_ref()
            .map(|target| target.new_block_id)
            .unwrap_or(block_id);
        if delete_block {
            self.remove_block(&path, live_block_id)?;
        } else {
            let found = {
                let node = self.namespace.node_mut_of(id)?;
                if let Some(block) = node
                    .blocks
                    .iter_mut()
                    .find(|block| block.id == live_block_id)
                {
                    block.gen_stamp = new_stamp;
                    block.num_bytes = new_length;
                    true
                } else {
                    false
                }
            };
            if !found {
                return Err(HdfsError::Protocol(format!(
                    "{path} has no block {live_block_id} to synchronize"
                )));
            }
            let replication = self.namespace.node(id)?.replication;
            self.blocks
                .remember_block(live_block_id, replication, new_length, new_stamp, false);
        }
        for (index, uuid) in new_targets.iter().enumerate() {
            let storage = new_storages.get(index).map(String::as_str).unwrap_or("");
            if !storage.is_empty() {
                self.blocks.remember_storages(uuid, &[storage.to_string()]);
            }
            if !delete_block && self.blocks.node_alive(uuid) == Some(true) {
                let _ = self.blocks.block_received_and_deleted(
                    uuid,
                    storage,
                    live_block_id,
                    new_length,
                    new_stamp,
                    crate::blockmap::BlockChange::Received,
                );
            }
        }
        if !new_targets.is_empty() && !delete_block {
            self.pipeline.insert(live_block_id, new_targets.to_vec());
        }
        self.namespace.clear_pending_truncate(id);
        self.recovery.remove(&block_id);
        self.dequeue_block(block_id);
        tracing::info!(
            block_id,
            new_length,
            close_file,
            delete_block,
            "commitBlockSynchronization applied"
        );
        let mut edits = Vec::new();
        // `persistBlocks` logs OP_UPDATE_BLOCKS while the file is still open,
        // including after `removeLastBlock` (`FSNamesystem.java` 4105-4111).
        let blocks = self.namespace.node(id)?.blocks.clone();
        edits.push(LeaseEdit::UpdateBlocks {
            path: path.clone(),
            blocks,
        });
        if close_file {
            edits.push(self.close_edit(&path)?);
            self.close_uc(&path)?;
            if live_block_id != block_id {
                let unreferenced = self.namespace.filter_unreferenced_blocks(&[block_id]);
                self.forget_blocks(&unreferenced);
            }
        }
        Ok(edits)
    }

    #[must_use]
    pub fn txid(&self) -> u64 {
        self.namespace.txid
    }

    pub fn set_txid(&mut self, txid: u64) {
        if txid > self.namespace.txid {
            self.namespace.txid = txid;
        }
    }

    pub fn catch_up_local(
        &mut self,
        journals: &[std::path::PathBuf],
        tip: u64,
    ) -> Result<u64, HdfsError> {
        let txid = crate::standby::catch_up_local(&mut self.namespace, journals, tip)?;
        // Local catch-up applies edits onto the namespace only. One rebuild
        // after that bulk pass keeps the block map aligned.
        self.seed_blocks_from_namespace();
        Ok(txid)
    }

    pub fn stand_down(&mut self) {
        self.blocks.stand_down();
        self.recover_queue.clear();
    }

    pub fn mark_storages_stale(&mut self) {
        self.blocks.mark_all_storages_stale();
    }

    pub fn note_impending_stamp(&mut self, stamp: u64) {
        if stamp > self.impending_genstamp {
            self.impending_genstamp = stamp;
        }
    }

    /// `BlockIdManager.applyImpendingGenerationStamp`.
    pub fn apply_impending_generation_stamp(&mut self) {
        if self.impending_genstamp > self.namespace.genstamp_v2 {
            self.namespace.genstamp_v2 = self.impending_genstamp;
        }
    }

    /// Apply a finalized segment. Frames at or behind the namespace txid are
    /// skipped, so a later promotion can read the same segment again.
    pub fn replay_segment(&mut self, bytes: &[u8]) -> Result<u64, HdfsError> {
        if bytes.is_empty() {
            return Ok(self.namespace.txid);
        }
        let frames = hdfs_journalnode::read_frames(bytes)?;
        for frame in &frames {
            if frame.txid <= self.namespace.txid {
                continue;
            }
            self.apply_replayed_edit(frame.code, &frame.body)?;
            self.namespace.txid = frame.txid;
        }
        Ok(self.namespace.txid)
    }

    /// Open files learned from the edit log become leases, then
    /// `LeaseManager.renewAllLeases` stamps them with the current clock.
    pub fn renew_open_leases(&mut self) {
        for (path, client) in self.namespace.open_files() {
            let _ = self.leases.grant(&client, &path, self.now);
        }
        self.leases.renew_all(self.now);
    }

    pub fn remember_storages(&mut self, uuid: &str, storages: &[String]) {
        self.blocks.remember_storages(uuid, storages);
    }

    pub fn note_failover_heartbeat(&mut self, uuid: &str) {
        self.blocks.note_failover_heartbeat(uuid);
    }

    pub fn note_failover_block_report(&mut self, uuid: &str, storage: &str) {
        self.blocks.note_failover_block_report(uuid, storage);
    }

    #[must_use]
    pub fn stale_storage_count(&self) -> usize {
        self.blocks.stale_storage_count()
    }

    pub fn clear_command_queues(&mut self) {
        self.blocks.clear_command_queues();
    }

    pub fn initialize_repl_queues(&mut self) {
        self.blocks.initialize_repl_queues();
    }

    #[must_use]
    pub fn block_safemode(&self) -> bool {
        self.blocks.in_safemode()
    }

    /// `LeaseManager.checkLeases` after the hard limit (`LeaseManager.java`
    /// 575). An empty file is closed. A file that still has a block is left
    /// for block recovery, which this port does not run.
    pub fn release_hard_leases(&mut self) {
        let expired = self.leases.hard_expired(self.now);
        for (_holder, path) in expired {
            let Ok(id) = self.namespace.file_id_of(&path) else {
                continue;
            };
            let empty = self
                .namespace
                .node(id)
                .map(|node| node.blocks.is_empty())
                .unwrap_or(false);
            if empty {
                let _ = self.close_uc(&path);
            }
        }
    }

    /// `FSNamesystem.internalReleaseLease` (`FSNamesystem.java` 3744).
    fn internal_release_lease(
        &mut self,
        path: &str,
        recovery_holder: Option<&str>,
    ) -> Result<LeaseRelease, HdfsError> {
        let Some(info) = self.get_file_info(path)? else {
            return Err(HdfsError::NotFound(path.to_string()));
        };
        if !info.under_construction {
            return Ok(LeaseRelease {
                closed: true,
                edits: Vec::new(),
            });
        }
        let id = self.namespace.file_id_of(path)?;
        let blocks = self.namespace.node(id)?.blocks.clone();
        if blocks.is_empty() {
            let edit = self.close_edit(path)?;
            self.close_uc(path)?;
            return Ok(LeaseRelease {
                closed: true,
                edits: vec![edit],
            });
        }
        let last = blocks.last().expect("last block").clone();
        let striped =
            hdfs_ec::is_striped_block_id(last.id) || self.namespace.node(id)?.ec_policy_id > 0;
        if striped {
            // A striped group has no contiguous pipeline. Never delete a group
            // that still has reported internal replicas, and never run the
            // contiguous DNA_RECOVERBLOCK path, which would commit the
            // index-0 length as the group length. Leave the file open.
            let reported = self.blocks.striped_replica_count(last.id);
            if reported == 0 && last.num_bytes == 0 {
                self.remove_block(path, last.id)?;
                let edit = self.close_edit(path)?;
                self.close_uc(path)?;
                return Ok(LeaseRelease {
                    closed: true,
                    edits: vec![edit],
                });
            }
            return Ok(LeaseRelease {
                closed: false,
                edits: Vec::new(),
            });
        }
        let locations = self.pipeline.get(&last.id).cloned().unwrap_or_default();
        if locations.is_empty() && last.num_bytes == 0 {
            self.remove_block(path, last.id)?;
            let edit = self.close_edit(path)?;
            self.close_uc(path)?;
            return Ok(LeaseRelease {
                closed: true,
                edits: vec![edit],
            });
        }
        let mut edits = Vec::new();
        // Check if this UC file has a pending mid-block truncate recovery
        // (for copy-on-truncate, the recovery key is old_block.id while
        // `last.id` on the live inode is `target.new_block_id`).
        let truncate_key = self
            .recovery
            .iter()
            .find(|(_, attempt)| {
                attempt
                    .truncate_target
                    .as_ref()
                    .is_some_and(|t| t.new_block_id == last.id || t.old_block.id == last.id)
            })
            .map(|(k, _)| *k);
        let recovery_key = truncate_key.unwrap_or(last.id);
        let recovery_block = truncate_key
            .and_then(|k| self.recovery.get(&k))
            .and_then(|a| a.truncate_target.as_ref())
            .map(|t| t.old_block.clone())
            .unwrap_or_else(|| last.clone());
        let locations = if locations.is_empty() {
            self.blocks.holders(recovery_block.id)
        } else {
            locations
        };
        if self.recovery_attempt_allowed(recovery_key) {
            let new_stamp = self.namespace.next_stamp();
            edits.push(LeaseEdit::GenStamp(new_stamp));
            let truncate_block = self
                .recovery
                .get(&recovery_key)
                .and_then(|a| a.truncate_target.as_ref())
                .map(|t| BlockMeta {
                    id: t.new_block_id,
                    num_bytes: t.new_length,
                    gen_stamp: new_stamp,
                });
            let command_locations = self.recovery_locations(&locations);
            let primary = self.rotate_primary(recovery_key, &locations);
            if let Some(primary) = &primary {
                self.dequeue_block(recovery_key);
                self.recover_queue
                    .entry(primary.clone())
                    .or_default()
                    .push(BlockRecovery {
                        block_id: recovery_block.id,
                        bytes: recovery_block.num_bytes,
                        old_stamp: recovery_block.gen_stamp,
                        new_stamp,
                        locations: command_locations.clone(),
                        truncate_block,
                    });
                tracing::info!(
                    block_id = recovery_block.id,
                    %primary,
                    locations = command_locations.len(),
                    "DNA_RECOVERBLOCK queued"
                );
            }
            let timeout_at = self.now.saturating_add(self.recovery_timeout_ms);
            if let Some(attempt) = self.recovery.get_mut(&recovery_key) {
                attempt.id = new_stamp;
                attempt.timeout_at = timeout_at;
            }
            if truncate_key.is_some() {
                self.namespace.update_pending_truncate_stamp(id, new_stamp);
                if last.id != recovery_block.id {
                    let replication = self.namespace.node(id)?.replication;
                    if let Some(block) = self
                        .namespace
                        .node_mut_of(id)?
                        .blocks
                        .iter_mut()
                        .find(|b| b.id == last.id)
                    {
                        block.gen_stamp = new_stamp;
                    }
                    self.blocks.remember_block(
                        last.id,
                        replication,
                        last.num_bytes,
                        new_stamp,
                        false,
                    );
                }
            }
        }
        if let Some(holder) = recovery_holder {
            let current = info.lease.clone();
            if current != holder {
                self.leases.release(path);
                self.leases.grant(holder, path, self.now)?;
                self.namespace.set_client_name(id, holder)?;
            }
            edits.push(LeaseEdit::Reassign {
                holder: current,
                path: path.to_string(),
                new_holder: holder.to_string(),
            });
        }
        Ok(LeaseRelease {
            closed: false,
            edits,
        })
    }

    fn recovery_attempt_allowed(&self, block_id: u64) -> bool {
        match self.recovery.get(&block_id) {
            None => true,
            Some(attempt) => self.now > attempt.timeout_at,
        }
    }

    /// `DatanodeManager.getBlockRecoveryCommand`: non-stale live replicas, or
    /// every live replica when that set is one or empty.
    fn recovery_locations(&self, expected: &[String]) -> Vec<String> {
        let alive = |uuid: &String| self.blocks.node_alive(uuid) == Some(true);
        let fresh: Vec<String> = expected
            .iter()
            .filter(|uuid| alive(uuid) && !self.blocks.node_stale(uuid))
            .cloned()
            .collect();
        if fresh.len() > 1 {
            fresh
        } else {
            expected
                .iter()
                .filter(|uuid| alive(uuid))
                .cloned()
                .collect()
        }
    }

    /// `initializeBlockRecovery`: the most recently heartbeated live replica
    /// that has not been primary yet. After every live replica has been
    /// tried, the tried set is cleared and selection starts again.
    fn rotate_primary(&mut self, block_id: u64, expected: &[String]) -> Option<String> {
        let mut tried = self
            .recovery
            .get(&block_id)
            .map(|attempt| attempt.tried.clone())
            .unwrap_or_default();
        let live: Vec<String> = expected
            .iter()
            .filter(|uuid| self.blocks.node_alive(uuid) == Some(true))
            .cloned()
            .collect();
        let mut untried: Vec<String> = live
            .iter()
            .filter(|uuid| !tried.contains(*uuid))
            .cloned()
            .collect();
        if untried.is_empty() {
            tried.clear();
            untried.clone_from(&live);
        }
        let primary = untried
            .into_iter()
            .max_by_key(|uuid| self.blocks.node_last(uuid));
        if let Some(primary) = &primary {
            tried.insert(primary.clone());
        }
        if let Some(attempt) = self.recovery.get_mut(&block_id) {
            attempt.tried = tried;
        } else {
            self.recovery.insert(
                block_id,
                RecoveryAttempt {
                    id: 0,
                    timeout_at: 0,
                    tried,
                    truncate_target: None,
                },
            );
        }
        primary
    }

    fn dequeue_block(&mut self, block_id: u64) {
        for queue in self.recover_queue.values_mut() {
            queue.retain(|item| item.block_id != block_id);
        }
        self.recover_queue.retain(|_, queue| !queue.is_empty());
    }

    fn path_of_block(&self, block_id: u64) -> Result<Option<String>, HdfsError> {
        let Some(id) = self.namespace.uc_block_inode(block_id) else {
            return Ok(None);
        };
        let path = self.namespace.full_path(id)?;
        Ok(Some(path))
    }

    fn remove_block(&mut self, path: &str, block_id: u64) -> Result<(), HdfsError> {
        let id = self.namespace.file_id_of(path)?;
        let node = self.namespace.node_mut_of(id)?;
        node.blocks.retain(|block| block.id != block_id);
        self.namespace.unindex_uc_block(block_id);
        self.pipeline.remove(&block_id);
        self.recovery.remove(&block_id);
        self.dequeue_block(block_id);
        self.forget_blocks(&[block_id]);
        Ok(())
    }

    fn close_edit(&self, path: &str) -> Result<LeaseEdit, HdfsError> {
        let id = self.namespace.file_id_of(path)?;
        let node = self.namespace.node(id)?;
        Ok(LeaseEdit::Close {
            path: path.to_string(),
            replication: node.replication,
            blocks: node.blocks.clone(),
            owner: node.user.clone(),
            group: node.group.clone(),
            mode: node.mode,
            block_size: node.block_size,
        })
    }

    fn forget_blocks(&mut self, ids: &[u64]) {
        for id in ids {
            self.pipeline.remove(id);
        }
        self.blocks.forget_blocks(ids);
    }

    fn close_uc(&mut self, path: &str) -> Result<(), HdfsError> {
        let id = self.namespace.file_id_of(path)?;
        self.close_uc_by_id(id, path)
    }

    fn close_uc_by_id(&mut self, id: u64, path: &str) -> Result<(), HdfsError> {
        self.leases.release(path);
        let blocks = self.namespace.node(id)?.blocks.clone();
        let last_id = blocks.last().map(|block| block.id);
        for block in &blocks {
            self.blocks
                .mark_complete(block.id, block.num_bytes, block.gen_stamp);
        }
        if let Some(last_id) = last_id {
            if let Some(expected) = self.pipeline.get(&last_id) {
                self.blocks.add_expected_pending(last_id, expected);
            }
        }
        for block in &blocks {
            self.pipeline.remove(&block.id);
        }
        self.namespace.clear_pending_truncate(id);
        self.namespace.mark_file_closed(id)?;
        Ok(())
    }

    /// `FSNamesystem.setReplication`. Updates the file and each block, then
    /// lets the redundancy monitor reconstruct or invalidate.
    pub fn set_replication(&mut self, path: &str, replication: u32) -> Result<bool, HdfsError> {
        self.write_allowed(path)?;
        if replication == 0 {
            return Err(HdfsError::Protocol(format!(
                "{path} replication must be positive"
            )));
        }
        let Some(info) = self.get_file_info(path)? else {
            return Ok(false);
        };
        if info.kind != "file" {
            return Ok(false);
        }
        let set_repl_id = self.namespace.file_id_of(path)?;
        if self.namespace.node(set_repl_id)?.ec_policy_id > 0 {
            // Hadoop FSDirAttrOp.setReplication: striped files are left unchanged.
            return Ok(false);
        }
        if replication > info.replication {
            let id = self.namespace.file_id_of(path)?;
            let length: u64 = self
                .namespace
                .node(id)?
                .blocks
                .iter()
                .map(|block| block.num_bytes)
                .sum();
            let extra = length.saturating_mul(u64::from(replication - info.replication));
            let parent = self
                .namespace
                .parent_id(id)?
                .ok_or_else(|| HdfsError::Protocol(format!("{path} has no parent")))?;
            self.namespace.verify_quota(
                parent,
                QuotaCounts {
                    ns: 0,
                    ss: i64::try_from(extra).unwrap_or(i64::MAX),
                },
                None,
            )?;
        }
        self.namespace.set_replication(path, replication)?;
        let id = self.namespace.file_id_of(path)?;
        let blocks = self.namespace.node(id)?.blocks.clone();
        for block in &blocks {
            self.blocks.set_block_replication(block.id, replication);
        }
        if !self.in_safemode() {
            self.blocks.schedule();
        }
        Ok(true)
    }

    #[must_use]
    pub fn content_summary_subtree(&self, id: u64) -> (u64, u64, u64, u64) {
        let Ok(node) = self.namespace.node(id) else {
            return (0, 0, 0, 0);
        };
        if node.kind == Kind::Directory {
            let mut length = 0u64;
            let mut files = 0u64;
            let mut dirs = 1u64;
            let mut space = 0u64;
            for &child in &node.child_ids {
                let (cl, cf, cd, cs) = self.content_summary_subtree(child);
                length = length.saturating_add(cl);
                files = files.saturating_add(cf);
                dirs = dirs.saturating_add(cd);
                space = space.saturating_add(cs);
            }
            (length, files, dirs, space)
        } else {
            let len: u64 = node.blocks.iter().map(|b| b.num_bytes).sum();
            let space = len.saturating_mul(u64::from(node.replication));
            (len, 1, 0, space)
        }
    }

    pub fn content_summary(&self, path: &str) -> Result<ContentSummary, HdfsError> {
        let id = self
            .namespace
            .lookup(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        let node = self.namespace.node(id)?;
        let (length, file_count, directory_count, space_consumed) =
            self.content_summary_subtree(id);
        Ok(ContentSummary {
            length,
            file_count,
            directory_count,
            quota: node.ns_quota,
            space_consumed,
            space_quota: node.ds_quota,
        })
    }

    /// `FSNamesystem.listCorruptFileBlocks`. Returns up to 100 corrupt/missing
    /// file paths under `path` starting after `cookie` (integer skip count).
    pub fn list_corrupt_file_blocks(
        &self,
        path: &str,
        cookie: Option<&str>,
    ) -> Result<(Vec<String>, String), HdfsError> {
        const MAX_CORRUPT_RETURN: usize = 100;
        let mut skip = cookie
            .and_then(|c| c.parse::<i64>().ok())
            .map(|v| v.max(0) as usize)
            .unwrap_or(0);
        let prefix = if path == "/" {
            "/".to_string()
        } else {
            path.trim_end_matches('/').to_string()
        };
        let mut corrupt_paths = Vec::new();
        for (&id, node) in &self.namespace.nodes {
            if node.kind != Kind::File {
                continue;
            }
            let open = node
                .client_name
                .as_ref()
                .is_some_and(|client| !client.is_empty());
            let last = node.blocks.len().saturating_sub(1);
            for (index, block) in node.blocks.iter().enumerate() {
                if open && index == last {
                    continue;
                }
                if self.blocks.block_complete(block.id) == Some(false) {
                    continue;
                }
                let census = self.blocks.replica_census(block.id);
                if self.blocks.block_corrupt(block.id) || census.stored == 0 {
                    if let Ok(full) = self.namespace.full_path(id) {
                        corrupt_paths.push(full);
                    }
                }
            }
        }
        if corrupt_paths.is_empty() {
            return Ok((Vec::new(), skip.to_string()));
        }
        let mut out = Vec::new();
        for src in corrupt_paths.into_iter().skip(skip) {
            skip += 1;
            let matches = prefix == "/"
                || src == prefix
                || src
                    .strip_prefix(&prefix)
                    .is_some_and(|rest| rest.starts_with('/'));
            if matches {
                out.push(src);
                if out.len() >= MAX_CORRUPT_RETURN {
                    break;
                }
            }
        }
        Ok((out, skip.to_string()))
    }

    pub fn set_owner_optional(
        &mut self,
        path: &str,
        user: Option<&str>,
        group: Option<&str>,
    ) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.namespace.set_owner(path, user, group)
    }

    /// `FSDirAppendOp.appendFile`. Reopens a closed file for append.
    pub(crate) fn append(
        &mut self,
        path: &str,
        client: &str,
        machine: &str,
        new_block: bool,
    ) -> Result<(Option<AppendBlock>, FileInfo), HdfsError> {
        self.write_allowed(path)?;
        let id = self
            .namespace
            .lookup(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        let node = self.namespace.node(id)?;
        if node.kind == Kind::Directory {
            return Err(HdfsError::Remote {
                class: "org.apache.hadoop.fs.FileAlreadyExistsException".into(),
                message: format!(
                    "Cannot append to directory {path}; already exists as a directory."
                ),
            });
        }
        if node
            .client_name
            .as_deref()
            .is_some_and(|holder| !holder.is_empty())
        {
            return Err(HdfsError::Remote {
                class: "org.apache.hadoop.hdfs.protocol.AlreadyBeingCreatedException".into(),
                message: format!(
                    "Failed to APPEND_FILE {path} for {client} on {machine} because lease is already held"
                ),
            });
        }
        if node.ec_policy_id > 0 && new_block {
            return Err(HdfsError::Remote {
                class: "java.lang.UnsupportedOperationException".into(),
                message: "Append with NEW_BLOCK on an erasure coded file is not supported.".into(),
            });
        }
        if node.ec_policy_id > 0 && !new_block {
            return Err(HdfsError::Remote {
                class: "java.lang.UnsupportedOperationException".into(),
                message: "Append on EC file without new block is not supported. Use NEW_BLOCK create flag while appending file.".into(),
            });
        }
        let block_size = node.block_size;
        let blocks = node.blocks.clone();
        // Hadoop 3.5.0 BlockManager.convertLastBlockToUnderConstruction reopens
        // a partial last block even when a snapshot still names it.
        if new_block
            || blocks
                .last()
                .is_some_and(|last| last.num_bytes >= block_size)
        {
            let replication = node.replication;
            let reserved = block_size.saturating_mul(u64::from(replication));
            let parent = self
                .namespace
                .parent_id(id)?
                .ok_or_else(|| HdfsError::Protocol(format!("{path} has no parent")))?;
            self.namespace.verify_quota(
                parent,
                QuotaCounts {
                    ns: 0,
                    ss: i64::try_from(reserved).unwrap_or(i64::MAX),
                },
                None,
            )?;
        }
        self.namespace.append(path, client, machine)?;
        self.leases.grant(client, path, self.now)?;
        let located = if let Some(last) = blocks.last().cloned() {
            let offset: u64 = blocks[..blocks.len() - 1].iter().map(|b| b.num_bytes).sum();
            if new_block {
                Some(AppendBlock {
                    block: last,
                    offset,
                    holders: Vec::new(),
                })
            } else if last.num_bytes < block_size {
                let replication = self.file_replication(path)?;
                self.blocks.mark_under_construction(last.id, replication);
                let mut holders: Vec<String> = self
                    .blocks
                    .holders(last.id)
                    .into_iter()
                    .filter(|uuid| !self.blocks.replica_excess(last.id, uuid))
                    .collect();
                if holders.is_empty() {
                    holders = self.blocks.holders(last.id);
                }
                if !holders.is_empty() {
                    self.pipeline.insert(last.id, holders.clone());
                }
                Some(AppendBlock {
                    block: last,
                    offset,
                    holders,
                })
            } else {
                None
            }
        } else {
            None
        };
        let info = self
            .get_file_info(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        Ok((located, info))
    }

    /// `FSDirTruncateOp.truncate`. Supports truncating to current length
    /// (no-op returning `Ok(None)`), truncating on a block boundary
    /// (returning `Ok(Some(TruncateOutcome { ready: true, .. }))`), and
    /// mid-block truncate (in-place or copy-on-truncate when referenced by a
    /// snapshot, returning `ready: false` and queuing `DNA_RECOVERBLOCK`).
    pub(crate) fn truncate(
        &mut self,
        path: &str,
        new_length: u64,
        client: &str,
        machine: &str,
    ) -> Result<TruncateAction, HdfsError> {
        if (new_length as i64) < 0 {
            return Err(HdfsError::Remote {
                class: "org.apache.hadoop.HadoopIllegalArgumentException".into(),
                message: format!(
                    "Cannot truncate to a negative file size: {}.",
                    new_length as i64
                ),
            });
        }
        self.write_allowed(path)?;
        let id = match self.namespace.lookup(path)? {
            Some(id) => id,
            None => {
                return Err(HdfsError::Remote {
                    class: "java.io.FileNotFoundException".into(),
                    message: format!("File does not exist: {path}"),
                });
            }
        };
        let node = self.namespace.node(id)?;
        if node.kind != crate::namespace::Kind::File {
            return Err(HdfsError::Remote {
                class: "java.io.FileNotFoundException".into(),
                message: format!("Path is not a file: {path}"),
            });
        }
        if node.ec_policy_id > 0 {
            return Err(HdfsError::Remote {
                class: "java.lang.UnsupportedOperationException".into(),
                message: format!("Cannot truncate file with striped block {path}"),
            });
        }
        let block_size = node.block_size;
        let replication = node.replication;
        let blocks = node.blocks.clone();
        if let Some(pending) = self.namespace.pending_truncates.get(&id) {
            let prefix_len: u64 = blocks
                .iter()
                .take(blocks.len().saturating_sub(1))
                .map(|b| b.num_bytes)
                .sum();
            let truncate_len = prefix_len.saturating_add(pending.truncate_block.num_bytes);
            if new_length == truncate_len {
                return Ok(TruncateAction::AlreadyInProgress);
            }
            return Err(HdfsError::Remote {
                class: "org.apache.hadoop.hdfs.protocol.AlreadyBeingCreatedException".into(),
                message: format!(
                    "Failed to TRUNCATE_FILE {path} for {client} on {machine} because {path} is being truncated."
                ),
            });
        }
        if node
            .client_name
            .as_deref()
            .is_some_and(|holder| !holder.is_empty())
        {
            return Err(HdfsError::Remote {
                class: "org.apache.hadoop.hdfs.protocol.AlreadyBeingCreatedException".into(),
                message: format!(
                    "Failed to TRUNCATE_FILE {path} for {client} on {machine} because lease is already held"
                ),
            });
        }
        let old_length: u64 = blocks.iter().map(|b| b.num_bytes).sum();
        if new_length == old_length {
            return Ok(TruncateAction::AlreadyAtLength);
        }
        if new_length > old_length {
            return Err(HdfsError::Remote {
                class: "org.apache.hadoop.HadoopIllegalArgumentException".into(),
                message: format!(
                    "Cannot truncate to a larger file size. Current size: {old_length}, truncate size: {new_length}."
                ),
            });
        }
        let mut seen = 0u64;
        let mut kept = 0usize;
        let mut partial: Option<BlockMeta> = None;
        for block in &blocks {
            if seen == new_length {
                break;
            }
            let next = seen.saturating_add(block.num_bytes);
            if next <= new_length {
                seen = next;
                kept += 1;
            } else {
                partial = Some(block.clone());
                break;
            }
        }
        let mtime = self.now;
        if let Some(old_block) = partial {
            let target_len = new_length - seen;
            let copy_on_truncate = self.namespace.is_block_in_snapshot(old_block.id);
            if copy_on_truncate {
                let parent = self
                    .namespace
                    .parent_id(id)?
                    .ok_or_else(|| HdfsError::Protocol(format!("{path} has no parent")))?;
                let delta = block_size.saturating_mul(u64::from(replication));
                self.namespace.verify_quota(
                    parent,
                    QuotaCounts {
                        ns: 0,
                        ss: i64::try_from(delta).unwrap_or(i64::MAX),
                    },
                    None,
                )?;
            }
            let new_stamp = self.namespace.next_stamp();
            let new_block_id = if copy_on_truncate {
                self.namespace.next_block_id()
            } else {
                old_block.id
            };
            let truncate_block = BlockMeta {
                id: new_block_id,
                num_bytes: target_len,
                gen_stamp: new_stamp,
            };
            let locations = self.blocks.holders(old_block.id);
            let dropped: Vec<u64> = blocks[kept + 1..].iter().map(|b| b.id).collect();
            self.namespace.truncate(
                path,
                new_length,
                mtime,
                client,
                machine,
                Some(truncate_block.clone()),
            )?;
            self.leases.grant(client, path, self.now)?;
            let unreferenced = self.namespace.filter_unreferenced_blocks(&dropped);
            self.forget_blocks(&unreferenced);
            if copy_on_truncate {
                self.blocks
                    .expect_under_construction(new_block_id, replication);
                self.blocks
                    .remember_block(new_block_id, replication, target_len, new_stamp, false);
            } else {
                self.blocks
                    .mark_under_construction(old_block.id, replication);
            }
            if !locations.is_empty() {
                self.pipeline.insert(old_block.id, locations.clone());
                if copy_on_truncate {
                    self.pipeline.insert(new_block_id, locations.clone());
                }
            }
            let command_locations = self.recovery_locations(&locations);
            let primary = self.rotate_primary(old_block.id, &locations);
            let timeout_at = if primary.is_some() {
                self.now.saturating_add(self.recovery_timeout_ms)
            } else {
                0
            };
            if let Some(attempt) = self.recovery.get_mut(&old_block.id) {
                attempt.id = new_stamp;
                attempt.timeout_at = timeout_at;
                attempt.truncate_target = Some(TruncateTarget {
                    path: path.to_string(),
                    new_block_id,
                    new_length: target_len,
                    old_block: old_block.clone(),
                });
            }
            if let Some(primary) = &primary {
                self.dequeue_block(old_block.id);
                self.recover_queue
                    .entry(primary.clone())
                    .or_default()
                    .push(BlockRecovery {
                        block_id: old_block.id,
                        bytes: old_block.num_bytes,
                        old_stamp: old_block.gen_stamp,
                        new_stamp,
                        locations: command_locations.clone(),
                        truncate_block: Some(truncate_block.clone()),
                    });
                tracing::info!(
                    block_id = old_block.id,
                    new_block_id,
                    target_len,
                    copy_on_truncate,
                    %primary,
                    locations = command_locations.len(),
                    "DNA_RECOVERBLOCK queued for truncate"
                );
            }
            return Ok(TruncateAction::Apply(TruncateOutcome {
                ready: false,
                mtime,
                truncate_block: Some(truncate_block),
            }));
        }
        let dropped: Vec<u64> = blocks[kept..].iter().map(|b| b.id).collect();
        self.namespace
            .truncate(path, new_length, mtime, client, machine, None)?;
        let unreferenced = self.namespace.filter_unreferenced_blocks(&dropped);
        self.forget_blocks(&unreferenced);
        Ok(TruncateAction::Apply(TruncateOutcome {
            ready: true,
            mtime,
            truncate_block: None,
        }))
    }

    /// `FSDirConcatOp.concat`. Appends all blocks of `sources` onto `target`
    /// and deletes `sources`, enforcing Hadoop 3.5.0 preconditions.
    pub fn concat(&mut self, target: &str, sources: &[String]) -> Result<u64, HdfsError> {
        self.write_allowed(target)?;
        if target.is_empty() {
            return Err(HdfsError::InvalidArgument(
                "Target file name is empty".into(),
            ));
        }
        if sources.is_empty() {
            return Err(HdfsError::InvalidArgument("No sources given".into()));
        }
        let target_id = self.namespace.file_id_of(target)?;
        if self.namespace.is_inode_in_snapshot(target_id) {
            return Err(crate::snapshot::snapshot_exception(format!(
                "Concat: the target file {target} is in snapshot"
            )));
        }
        let (target_parent, target_block_size, target_repl) = {
            let tnode = self.namespace.node(target_id)?;
            if tnode
                .client_name
                .as_deref()
                .is_some_and(|holder| !holder.is_empty())
            {
                return Err(HdfsError::InvalidArgument(format!(
                    "concat: target file {target} is under construction"
                )));
            }
            (tnode.parent, tnode.block_size, tnode.replication)
        };
        let mut seen_ids = std::collections::BTreeSet::new();
        let mut moved_blocks = Vec::new();
        for src in sources {
            self.write_allowed(src)?;
            let sid = self.namespace.file_id_of(src)?;
            if self.namespace.is_inode_in_snapshot(sid) {
                return Err(crate::snapshot::snapshot_exception(format!(
                    "Concat: the source file {src} is in snapshot"
                )));
            }
            if sid == target_id {
                return Err(HdfsError::InvalidArgument(format!(
                    "concat: the src file {src} is the same with the target file {target}"
                )));
            }
            if !seen_ids.insert(sid) {
                return Err(HdfsError::InvalidArgument(
                    "concat: at least two of the source files are the same".into(),
                ));
            }
            let snode = self.namespace.node(sid)?;
            if snode.parent != target_parent {
                return Err(HdfsError::InvalidArgument(format!(
                    "Source file {src} is not in the same directory with the target {target}"
                )));
            }
            if snode
                .client_name
                .as_deref()
                .is_some_and(|holder| !holder.is_empty())
                || snode.blocks.is_empty()
            {
                return Err(HdfsError::InvalidArgument(format!(
                    "concat: source file {src} is invalid or empty or underConstruction"
                )));
            }
            if snode.block_size > target_block_size {
                return Err(HdfsError::InvalidArgument(format!(
                    "concat: source file {src} has preferred block size {} which is greater than the target file's preferred block size {target_block_size}",
                    snode.block_size
                )));
            }
            let target_ec = self.namespace.node(target_id)?.ec_policy_id;
            if snode.ec_policy_id != target_ec {
                return Err(HdfsError::InvalidArgument(format!(
                    "Source file {src} and target file {target} have different erasure coding policy"
                )));
            }
            if snode.replication != target_repl {
                moved_blocks.extend(snode.blocks.iter().map(|b| b.id));
            }
        }
        let mut extra_ss = 0i64;
        for src in sources {
            let sid = self.namespace.file_id_of(src)?;
            let snode = self.namespace.node(sid)?;
            if snode.replication < target_repl {
                let length: u64 = snode.blocks.iter().map(|block| block.num_bytes).sum();
                let extra = length.saturating_mul(u64::from(target_repl - snode.replication));
                extra_ss = extra_ss.saturating_add(i64::try_from(extra).unwrap_or(i64::MAX));
            }
        }
        if extra_ss > 0 {
            let parent = target_parent
                .ok_or_else(|| HdfsError::Protocol(format!("{target} has no parent")))?;
            self.namespace.verify_quota(
                parent,
                QuotaCounts {
                    ns: 0,
                    ss: extra_ss,
                },
                None,
            )?;
        }
        let mtime = self.now;
        self.namespace.concat(target, sources, mtime)?;
        for block_id in moved_blocks {
            self.blocks.set_block_replication(block_id, target_repl);
        }
        if !self.in_safemode() {
            self.blocks.schedule();
        }
        Ok(mtime)
    }

    #[must_use]
    pub fn is_node_alive(&self, uuid: &str) -> bool {
        self.blocks.live_nodes().iter().any(|live| live == uuid)
    }

    #[must_use]
    pub fn storage_id(&self, uuid: &str) -> Option<String> {
        self.blocks.storage_id(uuid)
    }

    #[must_use]
    pub fn block_replication(&self, block: u64) -> Option<u32> {
        self.blocks.block_replication(block)
    }

    #[must_use]
    pub fn block_complete(&self, block: u64) -> Option<bool> {
        self.blocks.block_complete(block)
    }

    /// `DatanodeManager.refreshNodes`. `exclude` is the re-read exclude list.
    /// A listed node starts decommission. A node that is no longer listed
    /// returns to NORMAL.
    pub fn refresh_nodes_for(&mut self, uuids: &[String], exclude: &[String]) {
        self.refresh_nodes_with_maintenance(uuids, exclude, &[]);
    }

    /// `DatanodeManager.refreshNodes` with optional maintenance targets
    /// `(uuid, maintenance_expire_ms)` from a combined JSON hosts file.
    pub fn refresh_nodes_with_maintenance(
        &mut self,
        uuids: &[String],
        exclude: &[String],
        maintenance: &[(String, u64)],
    ) {
        for uuid in uuids {
            let excluded = exclude
                .iter()
                .any(|item| item == uuid || item.split(':').next() == Some(uuid.as_str()));
            let maint_exp = maintenance
                .iter()
                .find(|(id, _)| id == uuid)
                .map(|(_, exp)| *exp);
            if excluded {
                self.blocks.start_decommission(uuid);
            } else if let Some(exp) = maint_exp {
                self.blocks.start_maintenance(uuid, exp);
            } else {
                self.blocks.stop_decommission(uuid);
                self.blocks.stop_maintenance(uuid);
            }
        }
        self.blocks.finish_maintenance();
        if !self.in_safemode() {
            self.blocks.schedule();
        }
        self.blocks.finish_decommission();
        self.blocks.finish_maintenance();
    }

    /// `FSNamesystem.reportBadBlocks`: mark reported replicas corrupt and
    /// schedule re-replication or invalidation. Stale generation stamps are ignored.
    pub fn report_bad_blocks(&mut self, reports: &[(u64, Option<u64>, Vec<String>)]) {
        self.blocks.set_now_ms(self.now);
        for (block_id, gen_stamp, uuids) in reports {
            for uuid in uuids {
                self.blocks
                    .mark_replica_corrupt(*block_id, uuid, *gen_stamp);
            }
        }
    }

    /// `FSNamesystem.errorReport`: record a DataNode error report and drop
    /// replicas on `FATAL_DISK_ERROR`.
    pub fn error_report(&mut self, uuid: &str, code: u32, message: &str) {
        self.blocks.set_now_ms(self.now);
        self.blocks.error_report(uuid, code, message);
    }

    pub fn set_min_maintenance_replication(&mut self, min_repl: u32) {
        self.blocks.set_min_maintenance_replication(min_repl);
    }

    pub fn set_wall_clock_ms(&mut self, wall_ms: Option<u64>) {
        self.blocks.set_wall_clock_ms(wall_ms);
    }

    /// `FSNamesystem.listOpenFiles`: return up to 1,000 open files with
    /// `inode_id > prev_id`, optionally filtered by path prefix and/or
    /// `BLOCKING_DECOMMISSION`.
    #[must_use]
    pub fn list_open_files(
        &self,
        prev_id: i64,
        blocking_decommission: bool,
        path_prefix: Option<&str>,
    ) -> (Vec<(i64, String, String, String)>, bool) {
        const BATCH_SIZE: usize = 1000;
        let prefix = path_prefix
            .map(str::trim)
            .filter(|p| !p.is_empty() && *p != "/");
        let mut entries: Vec<(i64, String, String, String)> = Vec::new();
        for (path, holder) in self.leases.all_leases() {
            if let Some(pref) = prefix {
                let norm = pref.trim_end_matches('/');
                if path != norm && !path.starts_with(&format!("{norm}/")) {
                    continue;
                }
            }
            let Ok(id) = self.namespace.file_id_of(&path) else {
                continue;
            };
            let inode_id = id as i64;
            if inode_id <= prev_id {
                continue;
            }
            let Ok(node) = self.namespace.node(id) else {
                continue;
            };
            if blocking_decommission {
                let blocks_decomm = node.blocks.iter().any(|b| {
                    self.blocks.holders(b.id).into_iter().any(|uuid| {
                        let st = self.blocks.admin_state(&uuid);
                        st == crate::blockmap::AdminState::DecommissionInProgress
                            || st == crate::blockmap::AdminState::EnteringMaintenance
                    })
                });
                if !blocks_decomm {
                    continue;
                }
            }
            let client_name = node
                .client_name
                .clone()
                .filter(|s| !s.is_empty())
                .unwrap_or(holder);
            let client_machine = node.client_machine.clone().unwrap_or_default();
            entries.push((inode_id, path, client_name, client_machine));
        }
        entries.sort_by_key(|(id, _, _, _)| *id);
        let has_more = entries.len() > BATCH_SIZE;
        if has_more {
            entries.truncate(BATCH_SIZE);
        }
        (entries, has_more)
    }

    /// Format a Hadoop 3.5.0 `FSNamesystem.metaSave` report.
    #[must_use]
    pub fn meta_save_report(&self) -> String {
        let health = self.blocks.block_health();
        let admin = self.blocks.admin_node_counts();
        let leases = self.leases.all_leases();
        let mut out = String::new();
        out.push_str(&format!(
            "{} files and directories, {} blocks = {} total\n",
            self.namespace.inode_count(),
            self.namespace.block_count(),
            self.namespace.inode_count() + self.namespace.block_count()
        ));
        out.push_str(&format!(
            "Live Datanodes: {} (In Service: {}, Decommissioning: {}, Decommissioned: {}, Entering Maintenance: {}, In Maintenance: {})\n",
            admin.in_service_live + admin.decom_live + admin.in_maintenance_live,
            admin.in_service_live,
            admin.decommissioning,
            admin.decom_live,
            admin.entering_maintenance,
            admin.in_maintenance_live
        ));
        out.push_str(&format!(
            "Dead Datanodes (Decommissioned: {}, In Maintenance: {})\n",
            admin.decom_dead, admin.in_maintenance_dead
        ));
        out.push_str(&format!(
            "Metasave: Blocks waiting for reconstruction: {}\n",
            health.under_replicated_blocks
        ));
        out.push_str(&format!(
            "Metasave: Blocks currently being reconstructed: {}\n",
            health.pending_replication_blocks
        ));
        out.push_str(&format!(
            "Metasave: Blocks waiting deletion: {}\n",
            health.pending_deletion_blocks
        ));
        out.push_str(&format!(
            "Metasave: Corrupt blocks: {}\n",
            health.corrupt_blocks
        ));
        out.push_str(&format!(
            "Metasave: Missing blocks: {}\n",
            health.missing_blocks
        ));
        out.push_str(&format!("Metasave: Open files: {}\n", leases.len()));
        for (path, holder) in leases {
            out.push_str(&format!("  {path} (holder={holder})\n"));
        }
        out
    }

    #[must_use]
    pub fn admin_node_counts(&self) -> crate::blockmap::AdminNodeCounts {
        self.blocks.admin_node_counts()
    }

    /// Redundancy monitor tick. Runs only while the caller has already
    /// decided the NameNode is active and out of safe mode.
    pub fn redundancy_tick(&mut self) {
        self.blocks.set_now_ms(self.now);
        if self.in_safemode() {
            return;
        }
        self.blocks.expire_dead();
        self.blocks.finish_maintenance();
        self.blocks.schedule();
        self.blocks.finish_decommission();
        self.blocks.finish_maintenance();
    }

    /// `HeartbeatManager.heartbeatCheck`. Hadoop starts this in
    /// `startCommonServices`, so a standby expires silent DataNodes too.
    /// Startup safe mode skips the removal, matching `heartbeatCheck`.
    pub fn heartbeat_tick(&mut self) {
        self.blocks.set_now_ms(self.now);
        if self.blocks.in_safemode() {
            return;
        }
        self.blocks.expire_dead();
    }

    #[must_use]
    pub fn has_expired_datanode_at(&self, now_ms: u64) -> bool {
        !self.blocks.in_safemode() && self.blocks.has_expired_datanode_at(now_ms)
    }

    /// Live DataNode count at `now`, matching `getNumLiveDataNodes`.
    #[must_use]
    pub fn live_datanode_count(&mut self) -> usize {
        self.blocks.set_now_ms(self.now);
        self.blocks.live_heartbeat_count()
    }

    /// Read-only live DataNode count using the last clock tick (for `/jmx`).
    #[must_use]
    pub fn live_datanode_count_read(&self) -> usize {
        self.blocks.live_heartbeat_count()
    }

    pub fn set_heartbeat_timing(&mut self, recheck_ms: u64, heartbeat_sec: u64) {
        self.blocks.set_heartbeat(recheck_ms, heartbeat_sec);
    }

    pub fn set_invalidate_limit(&mut self, limit: usize) {
        self.blocks.set_invalidate_limit(limit);
    }

    pub fn set_pending_timeout_ms(&mut self, pending_ms: u64) {
        self.blocks.set_pending_timeout_ms(pending_ms);
    }

    pub fn admin_state(&self, uuid: &str) -> crate::blockmap::AdminState {
        self.blocks.admin_state(uuid)
    }

    pub fn block_locations(
        &self,
        path: &str,
    ) -> Result<Vec<(crate::namespace::BlockMeta, Vec<String>)>, HdfsError> {
        if let Some(resolved) = crate::snapshot::resolve_snapshot_path(&self.namespace, path)? {
            return match resolved {
                crate::snapshot::ResolvedSnapshot::Node(snap)
                    if snap.kind == crate::namespace::Kind::File =>
                {
                    let current_blocks = self
                        .namespace
                        .nodes
                        .get(&snap.id)
                        .or_else(|| self.namespace.snapshot_deleted.get(&snap.id))
                        .map(|n| n.blocks.as_slice());
                    Ok(snap
                        .blocks
                        .iter()
                        .map(|block| {
                            let resolved_block = current_blocks
                                .and_then(|cb| cb.iter().find(|b| b.id == block.id))
                                .cloned()
                                .or_else(|| self.namespace.image_block_meta.get(&block.id).cloned())
                                .unwrap_or_else(|| block.clone());
                            (resolved_block, self.blocks.readable_holders(block.id))
                        })
                        .collect())
                }
                _ => Err(HdfsError::InvalidArgument(format!("not a file: {path}"))),
            };
        }
        let id = self.namespace.file_id_of(path)?;
        let node = self.namespace.node(id)?;
        Ok(node
            .blocks
            .iter()
            .map(|block| (block.clone(), self.blocks.readable_holders(block.id)))
            .collect())
    }

    /// Hadoop 3.5.0 BlockManager.createLocatedBlock: an incomplete block is
    /// read from its expected pipeline locations. After a restart or on a
    /// standby, DataNode reports supply those locations.
    pub(crate) fn reader_holders(&self, block: u64) -> Vec<String> {
        if self.blocks.block_complete(block) == Some(false) {
            if let Some(expected) = self.pipeline.get(&block) {
                if !expected.is_empty() {
                    return expected.clone();
                }
            }
        }
        self.blocks.readable_holders(block)
    }

    /// Locations and construction state for a file that a client wants to read.
    pub(crate) fn reader_block_locations(
        &self,
        path: &str,
    ) -> Result<ReaderBlockLocations, HdfsError> {
        if let Some(resolved) = crate::snapshot::resolve_snapshot_path(&self.namespace, path)? {
            return match resolved {
                crate::snapshot::ResolvedSnapshot::Node(snap)
                    if snap.kind == crate::namespace::Kind::File =>
                {
                    // Hadoop shares BlockInfo between live/deleted INodeFile and
                    // snapshot FileDiff: when a partial last block is appended in
                    // place, LocatedBlocks reports the snapshot's file_length
                    // while each shared block carries its current gen_stamp and
                    // num_bytes.
                    let snap_len: u64 = snap.blocks.iter().map(|b| b.num_bytes).sum();
                    let current_blocks = self
                        .namespace
                        .nodes
                        .get(&snap.id)
                        .or_else(|| self.namespace.snapshot_deleted.get(&snap.id))
                        .map(|n| n.blocks.as_slice());
                    Ok(ReaderBlockLocations {
                        blocks: snap
                            .blocks
                            .iter()
                            .map(|block| {
                                let resolved_block = current_blocks
                                    .and_then(|cb| cb.iter().find(|b| b.id == block.id))
                                    .cloned()
                                    .or_else(|| {
                                        self.namespace.image_block_meta.get(&block.id).cloned()
                                    })
                                    .unwrap_or_else(|| block.clone());
                                (resolved_block, self.reader_holders(block.id))
                            })
                            .collect(),
                        file_length: Some(snap_len),
                        under_construction: false,
                        in_snapshot: true,
                        ec_policy_id: snap.ec_policy_id,
                    })
                }
                _ => Err(HdfsError::InvalidArgument(format!("not a file: {path}"))),
            };
        }
        let id = self.namespace.file_id_of(path)?;
        let node = self.namespace.node(id)?;
        Ok(ReaderBlockLocations {
            blocks: node
                .blocks
                .iter()
                .map(|block| (block.clone(), self.reader_holders(block.id)))
                .collect(),
            file_length: None,
            under_construction: node.client_name.is_some(),
            in_snapshot: false,
            ec_policy_id: node.ec_policy_id,
        })
    }

    #[must_use]
    pub fn replica_census(&self, block: u64) -> crate::blockmap::ReplicaCensus {
        self.blocks.replica_census(block)
    }

    #[must_use]
    pub fn replica_corrupt(&self, block: u64, uuid: &str) -> bool {
        self.blocks.replica_corrupt(block, uuid)
    }

    #[must_use]
    pub fn replica_excess(&self, block: u64, uuid: &str) -> bool {
        self.blocks.replica_excess(block, uuid)
    }

    #[must_use]
    pub fn block_corrupt(&self, block: u64) -> bool {
        self.blocks.block_corrupt(block)
    }

    #[must_use]
    pub fn block_complete_flag(&self, block: u64) -> bool {
        self.blocks.block_complete(block).unwrap_or(true)
    }

    /// Transfer and invalidate commands for one heartbeat. Empty on standby
    /// and in safe mode.
    pub fn take_datanode_commands(&mut self, uuid: &str) -> Vec<crate::blockmap::DatanodeCommand> {
        self.blocks.set_now_ms(self.now);
        self.blocks.send_heartbeat(uuid).unwrap_or_default()
    }

    pub fn block_meta(&self, block: u64) -> (u64, u64) {
        self.blocks.block_meta(block)
    }

    pub fn block_received(
        &mut self,
        uuid: &str,
        storage: &str,
        block: u64,
        len: u64,
        stamp: u64,
    ) -> Result<(), HdfsError> {
        let result = self.blocks.block_received_and_deleted(
            uuid,
            storage,
            block,
            len,
            stamp,
            crate::blockmap::BlockChange::Received,
        );
        if result.is_ok() && self.blocks.block_complete(block) == Some(false) {
            let locations = self.pipeline.entry(block).or_default();
            if !locations.iter().any(|known| known == uuid) {
                locations.push(uuid.to_string());
            }
        }
        result
    }

    fn describe(&self, id: u64) -> Result<FileInfo, HdfsError> {
        let path = self.namespace.full_path(id)?;
        self.describe_listed(id, path)
    }

    fn describe_listed(&self, id: u64, path: String) -> Result<FileInfo, HdfsError> {
        let node = self.namespace.node(id)?;
        let kind = match node.kind {
            Kind::Directory => "dir",
            Kind::File => "file",
            Kind::Symlink => "symlink",
        };
        let len = node.blocks.iter().map(|block| block.num_bytes).sum();
        Ok(FileInfo {
            path,
            kind,
            len,
            replication: node.replication,
            block_size: node.block_size,
            mode: node.mode,
            owner: node.user.clone(),
            group: node.group.clone(),
            under_construction: node.client_name.is_some(),
            lease: node.client_name.clone().unwrap_or_default(),
            blocks: node.blocks.iter().map(|block| block.id).collect(),
        })
    }

    fn remember_file_blocks(&mut self, path: &str) -> Result<(), HdfsError> {
        let Some(id) = self.namespace.lookup(path)? else {
            return Ok(());
        };
        let node = self.namespace.node(id)?;
        if node.kind != Kind::File {
            return Ok(());
        }
        let open = node
            .client_name
            .as_ref()
            .is_some_and(|client| !client.is_empty());
        let last = node.blocks.len().saturating_sub(1);
        let replication = node.replication;
        let striped_policy = if node.ec_policy_id > 0 {
            crate::erasure_coding::get_by_id(&self.namespace, node.ec_policy_id)
                .and_then(|p| crate::erasure_coding::proto_to_policy(&p))
        } else {
            None
        };
        let blocks = node.blocks.clone();
        for (index, block) in blocks.iter().enumerate() {
            let complete = !(open && index == last);
            if let Some(pol) = &striped_policy {
                self.blocks.remember_striped_block(
                    block.id,
                    pol.clone(),
                    block.num_bytes,
                    block.gen_stamp,
                    complete,
                );
                continue;
            }
            self.blocks.remember_block(
                block.id,
                replication,
                block.num_bytes,
                block.gen_stamp,
                complete,
            );
        }
        Ok(())
    }

    fn apply_replayed_edit(&mut self, code: u8, body: &[u8]) -> Result<(), HdfsError> {
        let touched = crate::edits::affected_paths(code, body)?;
        let mut before = Vec::new();
        for path in &touched {
            before.extend(self.namespace.collect_block_ids(path)?);
        }
        crate::edits::apply(&mut self.namespace, code, body)?;
        let mut keep = BTreeSet::new();
        for path in &touched {
            if self.namespace.lookup(path)?.is_some() {
                self.remember_file_blocks(path)?;
                keep.extend(self.namespace.collect_block_ids(path)?);
            }
        }
        let gone: Vec<u64> = before.into_iter().filter(|id| !keep.contains(id)).collect();
        let unreferenced = self.namespace.filter_unreferenced_blocks(&gone);
        self.forget_blocks(&unreferenced);
        self.sync_pending_truncates();
        Ok(())
    }

    fn verify_add_block_quota(
        &self,
        path: &str,
        previous: Option<&BlockMeta>,
        replication: u32,
    ) -> Result<(), HdfsError> {
        let id = self.namespace.file_id_of(path)?;
        let node = self.namespace.node(id)?;
        let block_size = node.block_size;
        let committed = previous.map(|block| block.num_bytes).unwrap_or(0);
        let last = node.blocks.last().map(|block| block.num_bytes).unwrap_or(0);
        let grown = committed.saturating_sub(last);
        // Hadoop reserves `preferredBlockSize * replication` for the new block
        // (`FSDirWriteFileOp.allocateNewBlock`).
        let reserved = block_size.saturating_add(grown);
        let delta = reserved.saturating_mul(u64::from(replication));
        let parent = self
            .namespace
            .parent_id(id)?
            .ok_or_else(|| HdfsError::Protocol(format!("{path} has no parent")))?;
        self.namespace.verify_quota(
            parent,
            QuotaCounts {
                ns: 0,
                ss: i64::try_from(delta).unwrap_or(i64::MAX),
            },
            None,
        )
    }

    fn verify_rename_quota(&self, src: &str, dst: &str, overwrite: bool) -> Result<(), HdfsError> {
        let src_id = self
            .namespace
            .lookup(src)?
            .ok_or_else(|| HdfsError::NotFound(src.to_string()))?;
        let dest_parent = if let Some(dest) = self.namespace.lookup(dst)? {
            self.namespace
                .parent_id(dest)?
                .ok_or_else(|| HdfsError::Protocol(format!("{dst} has no parent")))?
        } else {
            self.namespace.parent_path_id(dst)?
        };
        let common = self.namespace.common_ancestor(src_id, dest_parent)?;
        if !self
            .namespace
            .ancestor_has_finite_quota(dest_parent, Some(common))?
        {
            return Ok(());
        }
        let src_counts = self.namespace.quota_counts(src_id)?;
        let dest_counts = if overwrite {
            match self.namespace.lookup(dst)? {
                Some(dest) => self.namespace.quota_counts(dest)?,
                None => QuotaCounts::default(),
            }
        } else {
            QuotaCounts::default()
        };
        let delta = src_counts.saturating_sub(dest_counts);
        self.namespace
            .verify_quota(dest_parent, delta, Some(common))
    }

    /// Hadoop 3.5.0 `FSNamesystem.setQuota`. Returns the merged quotas to log,
    /// or `None` when nothing changed.
    pub fn set_quota(
        &mut self,
        path: &str,
        ns_quota: i64,
        ss_quota: i64,
        storage_type: Option<u32>,
    ) -> Result<Option<(i64, i64)>, HdfsError> {
        self.write_allowed(path)?;
        if !quota::valid_quota_value(ns_quota) || !quota::valid_quota_value(ss_quota) {
            return Err(quota::illegal_quota(ns_quota, ss_quota));
        }
        if let Some(kind) = storage_type {
            if ns_quota != quota::QUOTA_DONT_SET {
                return Err(HdfsError::Remote {
                    class: "org.apache.hadoop.ipc.RemoteException".into(),
                    message: format!(
                        "Failed to set quota by storage type because nsQuota value is illegal {ns_quota}"
                    ),
                });
            }
            let id = self
                .namespace
                .directory_id_of(path)
                .map_err(|err| match err {
                    HdfsError::NotADirectory(_) => HdfsError::Remote {
                        class: "org.apache.hadoop.fs.PathIsNotDirectoryException".into(),
                        message: format!("Path is not a directory: {path}"),
                    },
                    HdfsError::NotFound(_) => HdfsError::Remote {
                        class: "java.io.FileNotFoundException".into(),
                        message: format!("File does not exist: {path}"),
                    },
                    other => other,
                })?;
            let old = self
                .namespace
                .node(id)?
                .type_quotas
                .iter()
                .find(|(kind_id, _)| *kind_id == kind)
                .map(|(_, quota)| *quota)
                .unwrap_or(quota::QUOTA_RESET);
            let next = if ss_quota == quota::QUOTA_DONT_SET {
                old
            } else {
                ss_quota
            };
            if next == old {
                return Ok(None);
            }
            self.namespace.set_quota_by_storage_type(path, kind, next)?;
            return Ok(Some((quota::QUOTA_DONT_SET, next)));
        }
        let id = self
            .namespace
            .directory_id_of(path)
            .map_err(|err| match err {
                HdfsError::NotADirectory(_) => HdfsError::Remote {
                    class: "org.apache.hadoop.fs.PathIsNotDirectoryException".into(),
                    message: format!("Path is not a directory: {path}"),
                },
                HdfsError::NotFound(_) => HdfsError::Remote {
                    class: "java.io.FileNotFoundException".into(),
                    message: format!("File does not exist: {path}"),
                },
                other => other,
            })?;
        let node = self.namespace.node(id)?;
        let mut ns = ns_quota;
        let mut ss = ss_quota;
        if path == "/" && ns == quota::QUOTA_RESET {
            ns = quota::QUOTA_DONT_SET;
        } else if ns == quota::QUOTA_DONT_SET {
            ns = node.ns_quota;
        }
        if ss == quota::QUOTA_DONT_SET {
            ss = node.ds_quota;
        }
        if ns == node.ns_quota && ss == node.ds_quota {
            return Ok(None);
        }
        self.namespace.set_quota(path, ns, ss)?;
        Ok(Some((ns, ss)))
    }

    /// Hadoop 3.5.0 `FSDirStatAndListingOp.getQuotaUsage`.
    pub fn get_quota_usage(&self, path: &str) -> Result<QuotaUsage, HdfsError> {
        let id = self
            .namespace
            .lookup(path)?
            .ok_or_else(|| HdfsError::Remote {
                class: "java.io.FileNotFoundException".into(),
                message: format!("File/Directory does not exist: {path}"),
            })?;
        if self.namespace.quota_is_set(id)? {
            let counts = self.namespace.quota_counts(id)?;
            let node = self.namespace.node(id)?;
            return Ok(QuotaUsage {
                file_and_directory_count: counts.ns.max(0) as u64,
                quota: node.ns_quota,
                space_consumed: counts.ss.max(0) as u64,
                space_quota: node.ds_quota,
            });
        }
        let summary = self.content_summary(path)?;
        Ok(QuotaUsage {
            file_and_directory_count: summary.file_count.saturating_add(summary.directory_count),
            quota: summary.quota,
            space_consumed: summary.space_consumed,
            space_quota: summary.space_quota,
        })
    }

    fn write_allowed(&self, path: &str) -> Result<(), HdfsError> {
        if self.in_safemode() {
            return Err(HdfsError::Protocol(format!(
                "safe mode: refusing to change {path}"
            )));
        }
        if crate::snapshot::parse_snapshot_path(path).is_some() {
            return Err(crate::snapshot::snapshot_access_control_exception(format!(
                "Modification on a read-only snapshot is disallowed: {path}"
            )));
        }
        Ok(())
    }

    fn require_holder(&self, path: &str, client: &str) -> Result<(), HdfsError> {
        match self.leases.holder(path) {
            Some(holder) if holder == client => Ok(()),
            Some(holder) => Err(HdfsError::Protocol(format!(
                "{path} lease is held by {holder}"
            ))),
            None => Err(HdfsError::Protocol(format!("{path} has no lease"))),
        }
    }

    fn file_replication(&self, path: &str) -> Result<u32, HdfsError> {
        let id = self.namespace.file_id_of(path)?;
        Ok(self.namespace.node(id)?.replication)
    }

    fn placement_error(&mut self, path: &str, excluded: &[String], err: HdfsError) -> HdfsError {
        match err {
            HdfsError::Protocol(message) if message == "no live datanode for addBlock" => {
                let running = self.live_datanode_count();
                let excluded = excluded.len();
                HdfsError::Remote {
                    class: "java.io.IOException".into(),
                    message: format!(
                        "File {path} could only be written to 0 of the 1 minReplication nodes. There are {running} datanode(s) running and {excluded} node(s) are excluded in this operation."
                    ),
                }
            }
            other => other,
        }
    }

    fn choose_targets_sized(
        &mut self,
        replication: u32,
        writer: Option<&str>,
        excluded: &[String],
        block_size: u64,
    ) -> Result<Vec<String>, HdfsError> {
        let mut live = self.live_places();
        live.retain(|node| self.blocks.placement.fits(&node.uuid, block_size));
        if live.is_empty() {
            return Err(HdfsError::Protocol("no live datanode for addBlock".into()));
        }
        let writer_rack = writer.map(|name| self.rack_for_reader(name));
        let chosen = crate::topology::choose_targets(
            &live,
            writer,
            writer_rack.as_deref(),
            replication as usize,
            self.target_cursor,
            excluded,
        );
        self.target_cursor = self.target_cursor.wrapping_add(1);
        if chosen.is_empty() {
            return Err(HdfsError::Protocol("no live datanode for addBlock".into()));
        }
        Ok(chosen)
    }

    /// Storage-type-aware block placement matching Hadoop 3.5.0
    /// `BlockPlacementPolicyDefault.chooseTarget` + `BlockStoragePolicy.chooseStorageTypes`.
    fn choose_targets_for_policy(
        &mut self,
        replication: u32,
        writer: Option<&str>,
        excluded: &[String],
        block_size: u64,
        policy_id: u8,
        is_new_block: bool,
    ) -> Result<Vec<String>, HdfsError> {
        let policy = crate::storage_policy::policy_by_id(policy_id);
        let mut live = self.live_places();
        live.retain(|node| self.blocks.placement.fits(&node.uuid, block_size));
        if live.is_empty() {
            return Err(HdfsError::Protocol("no live datanode for addBlock".into()));
        }
        let rep = replication as usize;
        let writer_rack = writer.map(|name| self.rack_for_reader(name));

        let initial_types = policy.choose_storage_types(rep);
        if let Some(&first_type) = initial_types.first() {
            if initial_types.len() == rep
                && initial_types.iter().all(|t| *t == first_type)
                && live
                    .iter()
                    .all(|n| self.datanode_has_storage_type(&n.uuid, first_type))
            {
                let chosen = crate::topology::choose_targets(
                    &live,
                    writer,
                    writer_rack.as_deref(),
                    rep,
                    self.target_cursor,
                    excluded,
                );
                self.target_cursor = self.target_cursor.wrapping_add(1);
                if chosen.is_empty() {
                    return Err(HdfsError::Protocol("no live datanode for addBlock".into()));
                }
                return Ok(chosen);
            }
        }

        let mut chosen_nodes: Vec<String> = Vec::with_capacity(rep);
        let mut chosen_types: Vec<crate::storage_policy::StorageType> = Vec::with_capacity(rep);
        let mut unavailables: Vec<crate::storage_policy::StorageType> = Vec::new();
        let mut excluded_all: Vec<String> = excluded.to_vec();

        while chosen_nodes.len() < rep {
            let desired = policy.choose_storage_types_with_fallback(
                rep,
                &chosen_types,
                &unavailables,
                is_new_block,
            );
            let Some(&want) = desired.first() else {
                break;
            };
            let candidates: Vec<_> = live
                .iter()
                .filter(|node| self.datanode_has_storage_type(&node.uuid, want))
                .cloned()
                .collect();
            let picked = crate::topology::choose_targets(
                &candidates,
                if chosen_nodes.is_empty() {
                    writer
                } else {
                    None
                },
                if chosen_nodes.is_empty() {
                    writer_rack.as_deref()
                } else {
                    None
                },
                1,
                self.target_cursor.wrapping_add(chosen_nodes.len()),
                &excluded_all,
            );
            if let Some(uuid) = picked.into_iter().next() {
                excluded_all.push(uuid.clone());
                chosen_nodes.push(uuid);
                chosen_types.push(want);
            } else if !unavailables.contains(&want) {
                unavailables.push(want);
            } else {
                break;
            }
        }

        self.target_cursor = self.target_cursor.wrapping_add(1);
        if chosen_nodes.is_empty() {
            return Err(HdfsError::Protocol(format!(
                "File could only be written to 0 of the {rep} minReplication nodes (storagePolicy={})",
                policy.name
            )));
        }
        Ok(chosen_nodes)
    }
}

#[cfg(test)]
fn client_protocol_trace() -> String {
    let mut ns = ClientNamesystem::with_leases(3, 500, 1_000);
    let mut lines = Vec::new();
    let (repl, block, checksum) = ns.server_defaults();
    lines.push(format!(
        "STATE defaults repl={repl} block={block} checksum={checksum}"
    ));
    ns.register_datanode("dn-a", 1_000_000_000, 10, 999_999_990);
    lines.push(format!("STATE dns {}", ns.datanode_report().join(",")));
    let (cap, used, rem) = ns.stats();
    lines.push(format!("STATE stats cap={cap} used={used} rem={rem}"));
    lines.push(format!("STATE fsstats cap={cap} used={used} rem={rem}"));
    let mode = ns.set_safe_mode("get").unwrap();
    lines.push(format!("STATE safemode {mode}"));
    let mode = ns.set_safe_mode("enter").unwrap();
    lines.push(format!("STATE safemode-enter {mode}"));
    let mode = ns.set_safe_mode("leave").unwrap();
    lines.push(format!("STATE safemode-leave {mode}"));
    ns.mkdirs("/data", 0o755).unwrap();
    push_info(&ns, "/data", &mut lines);
    lines.push(format!(
        "STATE list / {}",
        ns.get_listing("/").unwrap().join(",")
    ));
    ns.create("/data/a", "client", "chip", 1, 0o644).unwrap();
    let (block, targets) = ns.add_block("/data/a", "client", None, &[]).unwrap();
    lines.push(format!(
        "STATE add /data/a id={} stamp={} targets={}",
        block.id,
        block.gen_stamp,
        targets.join(",")
    ));
    push_locs(&ns, "/data/a", &mut lines);
    ns.renew_lease("client").unwrap();
    lines.push(format!(
        "STATE renew client {}",
        ns.lease_paths("client").join(",")
    ));
    ns.fsync("/data/a", "client", 4, 0).unwrap();
    let updated = ns.update_block_for_pipeline("/data/a", "client").unwrap();
    lines.push(format!(
        "STATE pipeline /data/a id={} stamp={}",
        updated.id, updated.gen_stamp
    ));
    ns.update_pipeline("/data/a", "client", updated.gen_stamp, &targets)
        .unwrap();
    ns.block_received("dn-a", "stor-a", updated.id, 5, updated.gen_stamp)
        .unwrap();
    ns.complete("/data/a", "client", Some(5)).unwrap();
    push_info(&ns, "/data/a", &mut lines);
    ns.set_permission("/data/a", 0o777).unwrap();
    ns.set_owner("/data/a", "alice", "staff").unwrap();
    ns.set_times("/data/a", 10, 11).unwrap();
    push_info(&ns, "/data/a", &mut lines);
    ns.create("/data/b", "client", "chip", 1, 0o644).unwrap();
    let (abandoned, _) = ns.add_block("/data/b", "client", None, &[]).unwrap();
    ns.abandon_block("/data/b", "client", abandoned.id).unwrap();
    push_info(&ns, "/data/b", &mut lines);
    ns.rename("/data/b", "/data/c", false).unwrap();
    push_info(&ns, "/data/c", &mut lines);
    ns.create("/data/keep", "client", "chip", 1, 0o644).unwrap();
    ns.complete("/data/keep", "client", Some(0)).unwrap();
    ns.rename("/data/c", "/data/keep", true).unwrap();
    push_info(&ns, "/data/keep", &mut lines);
    ns.delete("/data/keep").unwrap();
    lines.push(match ns.get_file_info("/data/keep").unwrap() {
        None => "STATE info /data/keep missing".into(),
        Some(_) => "STATE info /data/keep present".into(),
    });
    ns.create("/data/e", "client", "chip", 1, 0o644).unwrap();
    let _ = ns.add_block("/data/e", "client", None, &[]).unwrap();
    ns.advance_ms(600);
    ns.recover_lease("/data/e", "other").unwrap();
    push_info(&ns, "/data/e", &mut lines);
    lines.join("\n") + "\n"
}

#[cfg(test)]
fn push_info(ns: &ClientNamesystem, path: &str, lines: &mut Vec<String>) {
    match ns.get_file_info(path).unwrap() {
        None => lines.push(format!("STATE info {path} missing")),
        Some(info) => lines.push(format!(
            "STATE info {path} kind={} len={} repl={} mode={} owner={} group={} uc={} lease={} blocks={}",
            info.kind,
            info.len,
            info.replication,
            info.mode,
            info.owner,
            info.group,
            info.under_construction,
            info.lease,
            info.blocks
                .iter()
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(",")
        )),
    }
}

#[cfg(test)]
fn push_locs(ns: &ClientNamesystem, path: &str, lines: &mut Vec<String>) {
    for loc in ns.get_block_locations(path).unwrap() {
        lines.push(format!(
            "STATE locs {path} id={} off={} len={} stamp={} dns={}",
            loc.id,
            loc.offset,
            loc.len,
            loc.stamp,
            loc.dns.join(",")
        ));
    }
}

#[cfg(test)]
fn client_random_trace() -> String {
    let mut walk = RandomWalk::new();
    for seed in 1u32..=20 {
        walk.play(seed);
    }
    let mut names: Vec<&str> = walk.coverage.keys().map(String::as_str).collect();
    names.sort_unstable();
    for name in names {
        let count = walk.coverage[name];
        walk.lines.push(format!("client coverage {name}={count}"));
    }
    walk.lines.push(format!("client steps={}", walk.step));
    walk.lines.join("\n") + "\n"
}

#[cfg(test)]
struct RandomWalk {
    ns: ClientNamesystem,
    lines: Vec<String>,
    seen: std::collections::BTreeSet<String>,
    coverage: std::collections::BTreeMap<String, u32>,
    step: u32,
    seed: u32,
}

#[cfg(test)]
impl RandomWalk {
    fn new() -> Self {
        let mut ns = ClientNamesystem::with_leases(3, 4_000, 30_000);
        ns.register_datanode("dn-a", 200_000_000_000, 10, 200_000_000_000);
        Self {
            ns,
            lines: Vec::new(),
            seen: std::collections::BTreeSet::new(),
            coverage: std::collections::BTreeMap::new(),
            step: 0,
            seed: 0,
        }
    }

    fn play(&mut self, seed: u32) {
        self.seed = seed;
        let base = format!("/s{seed}");
        let closed = format!("{base}/closed");
        let held = format!("{base}/held");
        let m1 = format!("{base}/m1");
        let m2 = format!("{base}/m2");
        let other = format!("{base}/other");
        let ren = format!("{base}/ren");
        let ren2 = format!("{base}/ren2");
        let del = format!("{base}/del");
        let rec = format!("{base}/rec");
        let soft = format!("{base}/soft");
        let dead = format!("{base}/dead");
        let mut rng = seed;

        self.mkdir(&base);
        self.open(&closed, "c0", false, "create", &[]);
        self.finish(&closed, "c0", "complete");
        self.open(&closed, "c0", false, "create-exists", &[]);
        self.open(&closed, "c0", true, "create-overwrite", &[]);
        self.finish(&closed, "c0", "complete");
        self.open(&held, "c0", false, "create", &[]);
        self.allocate(&held, "c0", "addblock");
        self.drop_block(&held, "c0", "abandon");
        self.allocate(&held, "c0", "addblock");
        self.finish(&held, "c0", "complete-early");
        self.receive(&held);
        self.finish(&held, "c0", "complete");
        self.open(&m1, "c0", false, "multi-file", &[]);
        self.open(&m2, "c0", false, "multi-file", &[]);
        self.open(&other, "c1", false, "multi-client", &[]);
        self.renew("c0");
        self.open(&ren, "c0", false, "create", &[]);
        self.move_path(&ren, &ren2);
        self.open(&ren, "c0", false, "create", &[]);
        self.open(&del, "c0", false, "create", &[]);
        self.remove(&del);
        self.open(&rec, "c0", false, "create", &[]);
        self.allocate(&rec, "c0", "addblock");
        self.recover(&rec, "c1");
        self.open(&soft, "c0", false, "create", &[]);
        self.open(
            &soft,
            "c1",
            false,
            "second-writer",
            &["soft-before", "hard-before"],
        );
        self.advance(1_000, "soft-inside", &[]);
        self.advance(4_000, "soft-past", &["hard-inside"]);
        self.open(&soft, "c1", false, "second-writer", &[]);
        self.renew("c0");
        self.renew("c1");
        self.open(&dead, "dead", false, "create", &[]);
        self.advance(20_000, "advance", &[]);
        self.renew("c0");
        self.renew("c1");
        self.advance(15_000, "hard-past", &[]);
        self.expire();
        for i in 0..8 {
            let roll = lcg(&mut rng) % 3;
            if roll == 0 {
                let path = format!("{base}/x{i}");
                self.open(&path, "c0", false, "rand-create", &[]);
                self.finish(&path, "c0", "complete");
            } else if roll == 1 {
                self.open(&closed, "c0", true, "rand-overwrite", &[]);
                self.finish(&closed, "c0", "complete");
            } else {
                self.renew("c0");
            }
        }
    }

    fn mkdir(&mut self, path: &str) {
        self.ns.mkdirs(path, 0o755).unwrap();
        self.seen.insert(path.to_string());
        self.record("mkdir", path, "ok", &[]);
    }

    fn open(&mut self, path: &str, client: &str, overwrite: bool, kind: &str, extra: &[&str]) {
        let code = match self.ns.open_file(path, client, "chip", 1, 0o644, overwrite) {
            Ok(()) => "ok".to_string(),
            Err(err) => outcome(&err),
        };
        self.seen.insert(path.to_string());
        self.record(kind, &format!("{path} {client}"), &code, extra);
    }

    fn allocate(&mut self, path: &str, client: &str, kind: &str) {
        let code = match self.ns.add_block(path, client, None, &[]) {
            Ok(_) => "ok".to_string(),
            Err(err) => outcome(&err),
        };
        self.record(kind, path, &code, &[]);
    }

    fn drop_block(&mut self, path: &str, client: &str, kind: &str) {
        let id = self
            .ns
            .get_block_locations(path)
            .unwrap()
            .last()
            .expect("block")
            .id;
        let code = match self.ns.abandon_block(path, client, id) {
            Ok(()) => "ok".to_string(),
            Err(err) => outcome(&err),
        };
        self.record(kind, path, &code, &[]);
    }

    fn finish(&mut self, path: &str, client: &str, kind: &str) {
        let has_block = self
            .ns
            .get_block_locations(path)
            .map(|locs| !locs.is_empty())
            .unwrap_or(false);
        let len = if has_block { 5 } else { 0 };
        let code = match self.ns.complete(path, client, Some(len)) {
            Ok(true) => "ok".to_string(),
            Ok(false) => "early".to_string(),
            Err(err) => outcome(&err),
        };
        self.record(kind, path, &code, &[]);
    }

    fn receive(&mut self, path: &str) {
        let loc = self
            .ns
            .get_block_locations(path)
            .unwrap()
            .last()
            .expect("block")
            .clone();
        let code = match self
            .ns
            .block_received("dn-a", "stor-a", loc.id, 5, loc.stamp)
        {
            Ok(()) => "ok".to_string(),
            Err(err) => outcome(&err),
        };
        self.record("received", path, &code, &[]);
    }

    fn renew(&mut self, client: &str) {
        let code = match self.ns.renew_lease(client) {
            Ok(()) => "ok".to_string(),
            Err(err) => outcome(&err),
        };
        self.record("renew", client, &code, &[]);
    }

    fn move_path(&mut self, src: &str, dst: &str) {
        let code = match self.ns.rename(src, dst, false) {
            Ok(()) => "ok".to_string(),
            Err(err) => outcome(&err),
        };
        self.seen.insert(dst.to_string());
        self.record("rename-open", &format!("{src} {dst}"), &code, &[]);
    }

    fn remove(&mut self, path: &str) {
        let code = match self.ns.delete(path) {
            Ok(()) => "ok".to_string(),
            Err(err) => outcome(&err),
        };
        self.record("delete-open", path, &code, &[]);
    }

    fn recover(&mut self, path: &str, client: &str) {
        let code = match self.ns.recover_lease(path, client) {
            Ok((true, _)) => "closed".to_string(),
            Ok((false, _)) => "open".to_string(),
            Err(err) => outcome(&err),
        };
        self.record("recover", &format!("{path} {client}"), &code, &[]);
    }

    fn advance(&mut self, ms: u64, kind: &str, extra: &[&str]) {
        self.ns.advance_ms(ms);
        self.record(kind, &ms.to_string(), "ok", extra);
    }

    fn expire(&mut self) {
        self.ns.release_hard_leases();
        self.record("client-death", "dead", "ok", &[]);
    }

    fn record(&mut self, kind: &str, detail: &str, code: &str, extra: &[&str]) {
        self.step += 1;
        *self.coverage.entry(kind.to_string()).or_insert(0) += 1;
        for name in extra {
            *self.coverage.entry((*name).to_string()).or_insert(0) += 1;
        }
        self.lines.push(format!(
            "EVENT {} {} {} {}",
            self.seed, self.step, kind, detail
        ));
        self.lines.push(format!(
            "RESULT {} {} {} {}",
            self.seed, self.step, kind, code
        ));
        for path in self.seen.iter().cloned().collect::<Vec<_>>() {
            self.lines.push(self.snap(&path));
        }
    }

    fn snap(&self, path: &str) -> String {
        let prefix = format!("STATE {} {} {path}", self.seed, self.step);
        match self.ns.get_file_info(path).unwrap() {
            None => format!("{prefix} missing"),
            Some(info) if info.kind == "dir" => format!("{prefix} dir"),
            Some(info) => {
                let locs = self.ns.get_block_locations(path).unwrap();
                let len: u64 = locs.iter().map(|block| block.len).sum();
                let blocks = locs
                    .iter()
                    .map(|block| format!("{}:{}", block.id, block.len))
                    .collect::<Vec<_>>()
                    .join(",");
                format!(
                    "{prefix} uc={} lease={} len={len} blocks={blocks}",
                    info.under_construction, info.lease
                )
            }
        }
    }
}

#[cfg(test)]
fn outcome(err: &HdfsError) -> String {
    match err {
        HdfsError::AlreadyExists(_) => "exists".to_string(),
        HdfsError::Protocol(message) if message.contains("lease is held") => "held".to_string(),
        HdfsError::Protocol(message) if message.contains("recovery is in progress") => {
            "progress".to_string()
        }
        other => format!("err:{other}"),
    }
}

#[cfg(test)]
fn lcg(state: &mut u32) -> u32 {
    *state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
    *state
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_protocol_matches_java() {
        let trace = client_protocol_trace();
        let fixture = include_str!("../harness/client-state.txt");
        assert_eq!(trace, fixture);
        if let Ok(path) = std::env::var("HDFS_CLIENT_JAVA") {
            let java = std::fs::read_to_string(&path).unwrap();
            assert_eq!(trace, java, "java client state in {path}");
        }
    }

    #[test]
    fn replication_default_is_only_read() {
        let ns = ClientNamesystem::new(3);
        assert_eq!(ns.server_defaults().0, 3);
    }

    #[test]
    fn choose_targets_spreads_replication_three_across_four_datanodes() {
        let mut ns = ClientNamesystem::new(3);
        let nodes = ["dn-a", "dn-b", "dn-c", "dn-d"];
        for uuid in nodes {
            ns.register_datanode(uuid, 1_000_000_000, 0, 1_000_000_000);
        }
        ns.mkdirs("/spread", 0o755).unwrap();
        let mut seen = BTreeSet::new();
        for index in 0..8 {
            let path = format!("/spread/f{index}");
            ns.create(&path, "client", "127.0.0.1", 3, 0o644).unwrap();
            let (_block, targets) = ns.add_block(&path, "client", None, &[]).unwrap();
            assert_eq!(targets.len(), 3, "{path} targets {targets:?}");
            let unique: BTreeSet<_> = targets.iter().cloned().collect();
            assert_eq!(unique.len(), 3, "{path} reused a datanode: {targets:?}");
            seen.extend(targets);
        }
        for uuid in nodes {
            assert!(
                seen.contains(uuid),
                "datanode {uuid} received no replica: {seen:?}"
            );
        }
    }

    #[test]
    fn add_block_honors_excluded_nodes() {
        let nodes = ["dn0", "dn1", "dn2", "dn3"];
        for (index, excluded_uuid) in nodes.iter().enumerate() {
            let mut ns = ClientNamesystem::new(3);
            for uuid in nodes {
                ns.register_datanode(uuid, 1_000_000_000, 0, 1_000_000_000);
            }
            ns.mkdirs("/exclude", 0o755).unwrap();
            for cursor in 0..12 {
                let path = format!("/exclude/f{index}-{cursor}");
                ns.create(&path, "client", "127.0.0.1", 3, 0o644).unwrap();
                let (_block, targets) = ns
                    .add_block(&path, "client", None, &[(*excluded_uuid).to_string()])
                    .unwrap();
                assert_eq!(targets.len(), 3, "{path} targets {targets:?}");
                assert!(
                    !targets.iter().any(|uuid| uuid == excluded_uuid),
                    "cursor {cursor} returned excluded {excluded_uuid}: {targets:?}"
                );
            }
        }

        let mut ns = ClientNamesystem::new(3);
        for uuid in nodes {
            ns.register_datanode(uuid, 1_000_000_000, 0, 1_000_000_000);
        }
        ns.mkdirs("/remain", 0o755).unwrap();
        ns.create("/remain/f", "client", "127.0.0.1", 3, 0o644)
            .unwrap();
        let (_block, targets) = ns
            .add_block("/remain/f", "client", None, &["dn0".into(), "dn1".into()])
            .unwrap();
        assert_eq!(targets.len(), 2, "{targets:?}");
        assert!(!targets.iter().any(|uuid| uuid == "dn0" || uuid == "dn1"));
    }

    #[test]
    fn rename_quota_skips_dont_set_and_enforces_finite_child_quota() {
        let mut ns = ClientNamesystem::new(1);
        ns.register_datanode("dn-a", 1_000_000_000, 0, 1_000_000_000);
        ns.set_quota("/", quota::QUOTA_DONT_SET, -1, None).unwrap();
        ns.mkdirs("/src", 0o755).unwrap();
        ns.mkdirs("/dst", 0o755).unwrap();
        ns.create("/src/f", "client", "127.0.0.1", 1, 0o644)
            .unwrap();
        ns.complete("/src/f", "client", Some(0)).unwrap();
        crate::namespace::reset_quota_counts_calls();
        ns.rename("/src/f", "/dst/f", false).unwrap();
        assert_eq!(
            crate::namespace::quota_counts_calls(),
            0,
            "rename under QUOTA_DONT_SET must not walk quota_counts"
        );

        ns.set_quota("/dst", 1, -1, None).unwrap();
        ns.create("/src/g", "client", "127.0.0.1", 1, 0o644)
            .unwrap();
        ns.complete("/src/g", "client", Some(0)).unwrap();
        let err = ns.rename("/src/g", "/dst/g", false).unwrap_err();
        match err {
            HdfsError::Remote { class, message } => {
                assert!(class.ends_with("NSQuotaExceededException"), "{class}");
                assert!(message.contains("/dst"), "{message}");
            }
            other => panic!("{other}"),
        }
    }

    #[test]
    fn pipeline_recovery_bumps_stamp_and_replays_update_blocks() {
        let mut ns = ClientNamesystem::with_leases(3, 500, 1_000);
        for uuid in ["dn-a", "dn-b", "dn-c", "dn-d"] {
            ns.register_datanode(uuid, 1_000_000_000, 10, 999_999_990);
        }
        ns.mkdirs("/pipe", 0o755).unwrap();
        ns.create("/pipe/f", "writer", "127.0.0.1", 3, 0o644)
            .unwrap();
        let (block, targets) = ns.add_block("/pipe/f", "writer", None, &[]).unwrap();
        assert_eq!(targets.len(), 3);
        let stored = ns.file_blocks("/pipe/f").unwrap()[0].gen_stamp;
        let (_path, bumped, locs) = ns.bump_block_generation_stamp(block.id, "writer").unwrap();
        assert!(bumped.gen_stamp > stored);
        assert_eq!(locs, targets);
        assert_eq!(ns.file_blocks("/pipe/f").unwrap()[0].gen_stamp, stored);
        let (_path, updated) = ns
            .update_pipeline_for_block(
                "writer",
                block.id,
                block.id,
                bumped.gen_stamp,
                12,
                &["dn-b".into(), "dn-c".into(), "dn-d".into()],
            )
            .unwrap();
        assert_eq!(updated[0].gen_stamp, bumped.gen_stamp);
        assert_eq!(updated[0].num_bytes, 12);
        assert_eq!(
            ns.get_block_locations("/pipe/f").unwrap()[0].dns,
            vec!["dn-b", "dn-c", "dn-d"]
        );
        let (extra, chosen) = ns
            .get_additional_datanode(
                "/pipe/f",
                "writer",
                block.id,
                &["dn-b".into(), "dn-c".into()],
                &["dn-a".into()],
                1,
            )
            .unwrap();
        assert_eq!(extra.id, block.id);
        assert_eq!(chosen, vec!["dn-b", "dn-c", "dn-d"]);
        assert_eq!(
            ns.file_blocks("/pipe/f").unwrap()[0].gen_stamp,
            bumped.gen_stamp
        );
        let stale = ns
            .update_pipeline_for_block("writer", block.id, block.id, stored, 12, &targets)
            .expect_err("stamp must advance");
        assert!(stale.to_string().contains("generation stamp"), "{stale}");
        let other = ns
            .bump_block_generation_stamp(block.id, "other")
            .expect_err("lease holder");
        assert!(other.to_string().contains("Lease mismatch"), "{other}");
    }

    /// `Lease.expiredSoftLimit` is strict (`LeaseManager.java` 472).
    #[test]
    fn soft_limit_is_strictly_after_the_period() {
        let mut ns = ClientNamesystem::with_leases(3, 1_000, 3_000);
        ns.mkdirs("/d", 0o755).unwrap();
        ns.create("/d/a", "c", "m", 1, 0o644).unwrap();
        ns.advance_ms(1_000);
        let held = ns
            .open_file("/d/a", "o", "m", 1, 0o644, false)
            .expect_err("the soft limit has not passed");
        assert!(held.to_string().contains("held"), "{held}");
        ns.advance_ms(1);
        let exists = ns
            .open_file("/d/a", "o", "m", 1, 0o644, false)
            .expect_err("the empty file is closed, then create fails");
        assert!(matches!(exists, HdfsError::AlreadyExists(_)), "{exists}");
    }

    // Upstream lease tests at PIN dbcc7cd797100e6b32cd84f85b53a5193a5f9af0
    // that this walk does not replay:
    // TestLease.testLeaseAbort (TestLease.java 76): the DFSClient renewer
    // and a stubbed renewLease RPC, not the NameNode lease table.
    // TestLease.testFactory (TestLease.java 349): client UGI factory.
    // TestLease.testLeaseAfterRename parent renames (TestLease.java 196-252):
    // Java leases are inode ids, so an ancestor rename follows. This walk
    // renames the open file itself.
    // TestLeaseManager.testRemoveLeases (TestLeaseManager.java 63): the
    // inode-id set, which this port keys by path.
    // TestLeaseManager.testInternalLeaseHolder (TestLeaseManager.java 108):
    // the holder string embeds Time.formatTime.
    // TestLeaseManager.testLeaseRestorationOnRestart (TestLeaseManager.java
    // 148): leases loaded back from an fsimage. This port does not.
    // TestLeaseManager.testInodeWithLeases (TestLeaseManager.java 193),
    // testInodeWithLeasesAtScale (236), and testInodeWithLeasesForAncestorDir
    // (316): listOpenFiles on a mock directory.
    // TestLeaseRecovery.testBlockSynchronization (TestLeaseRecovery.java 109),
    // testBlockRecoveryWithLessMetafile (186), and
    // testBlockRecoveryRetryAfterFailedRecovery (250): DataNode block
    // metadata. No DataNode process is started.
    // TestLeaseRecovery.testLeaseRecoveryAndAppend (293) and
    // testLeaseRecoveryAndAppendWithViewDFS (302): append and ViewDFS.
    // TestLeaseRecovery.testLeaseRecoveryEmptyCommittedLastBlock (354) and
    // testLeaseManagerRecoversEmptyCommittedLastBlock (414): a committed
    // zero-byte last block with no datanode registration. Block commit
    // state is not modeled; client death closes an empty file instead.
    // TestLeaseRecovery.testAbortedRecovery (445): a fake RBW report.
    // TestLeaseRecovery.testLeaseManagerRecoversCommittedLastBlockWithContent
    // (514): three datanodes and commitBlockSynchronization.
    //
    // Ported by the walk and count_path_matches_the_lease_manager_test:
    // TestLease.testLease, the file rename in testLeaseAfterRename,
    // testLeaseAfterRenameAndRecreate, TestLeaseManager.testCheckLease, and
    // TestLeaseManager.testCountPath.
    #[test]
    fn client_random_matches_java() {
        let trace = client_random_trace();
        let steps: u32 = trace
            .lines()
            .find_map(|line| line.strip_prefix("client steps="))
            .and_then(|value| value.parse().ok())
            .unwrap();
        assert!(steps >= 1_027, "client steps {steps}");
        for name in [
            "abandon",
            "addblock",
            "client-death",
            "complete",
            "complete-early",
            "create",
            "create-exists",
            "create-overwrite",
            "delete-open",
            "hard-before",
            "hard-inside",
            "hard-past",
            "multi-client",
            "multi-file",
            "received",
            "recover",
            "rename-open",
            "renew",
            "second-writer",
            "soft-before",
            "soft-inside",
            "soft-past",
        ] {
            let count = trace
                .lines()
                .find_map(|line| line.strip_prefix(&format!("client coverage {name}=")))
                .and_then(|value| value.parse::<u32>().ok())
                .unwrap_or(0);
            assert!(count >= 20, "client coverage {name} {count}");
        }
        if let Ok(path) = std::env::var("HDFS_CLIENT_RANDOM") {
            let java = std::fs::read_to_string(&path).unwrap();
            let left: Vec<&str> = trace.lines().collect();
            let right: Vec<&str> = java.lines().collect();
            let width = left.len().max(right.len());
            for index in 0..width {
                let one = left.get(index).copied().unwrap_or("<missing>");
                let two = right.get(index).copied().unwrap_or("<missing>");
                assert_eq!(one, two, "line {index}");
            }
        }
    }

    #[test]
    fn standby_op_append_replay_marks_reopened_block_under_construction() {
        let mut active = ClientNamesystem::new(3);
        for dn in ["dn-a", "dn-b", "dn-c"] {
            active.blocks.register_datanode(dn);
        }
        active.create("/f", "c1", "m1", 3, 0o644).unwrap();
        let (blk, _) = active.add_block("/f", "c1", None, &[]).unwrap();
        for dn in ["dn-a", "dn-b", "dn-c"] {
            active
                .block_received(dn, "s", blk.id, 1000, blk.gen_stamp)
                .unwrap();
        }
        assert!(active.complete("/f", "c1", Some(1000)).unwrap());

        // Clone namespace state into standby and seed its BlockManager as a closed file.
        let mut standby = ClientNamesystem::new(3);
        standby.namespace = active.namespace.clone();
        standby.seed_blocks_from_namespace();
        for dn in ["dn-a", "dn-b", "dn-c"] {
            standby.blocks.register_datanode(dn);
            standby
                .block_report(dn, "s", &[(blk.id, 1000, blk.gen_stamp)])
                .unwrap();
        }
        assert_eq!(standby.blocks.block_complete(blk.id), Some(true));

        // Encode OP_APPEND (code 47) and replay through apply_replayed_edit.
        let mut body = Vec::new();
        for s in ["/f", "c2", "m2"] {
            let b = s.as_bytes();
            body.extend_from_slice(&(b.len() as u16).to_be_bytes());
            body.extend_from_slice(b);
        }
        body.push(0); // new_block = false
        body.extend_from_slice(&0u16.to_be_bytes()); // client_id len (absent)
        body.extend_from_slice(&(-2i32).to_be_bytes()); // call_id
        standby.apply_replayed_edit(47, &body).unwrap();

        assert_eq!(
            standby.blocks.block_complete(blk.id),
            Some(false),
            "standby replaying OP_APPEND must mark the reopened last block under construction"
        );
    }
    #[test]
    fn truncate_marks_blocks_under_construction_and_standby_preserves_snapshot_and_failover() {
        // 1. In-place mid-block truncate + failover mid-recovery (both direct commit and lease retry)
        let mut active = ClientNamesystem::new(2);
        active.register_datanode("dn-1", 1_000_000_000, 0, 1_000_000_000);
        active.register_datanode("dn-2", 1_000_000_000, 0, 1_000_000_000);
        active.create("/f", "c1", "m1", 2, 0o644).unwrap();
        let (blk, _) = active.add_block("/f", "c1", None, &[]).unwrap();
        for dn in ["dn-1", "dn-2"] {
            active
                .blocks
                .block_received_and_deleted(
                    dn,
                    "DS",
                    blk.id,
                    1000,
                    blk.gen_stamp,
                    crate::blockmap::BlockChange::Received,
                )
                .unwrap();
        }
        active.complete("/f", "c1", Some(1000)).unwrap();

        let TruncateAction::Apply(out) = active.truncate("/f", 400, "c2", "m2").unwrap() else {
            panic!("expected Apply");
        };
        assert!(!out.ready);
        let tb = out.truncate_block.clone().unwrap();
        assert_eq!(tb.id, blk.id);
        assert_eq!(tb.num_bytes, 400);
        // Block must be marked under construction so peer IBRs before commit aren't flagged corrupt.
        active
            .blocks
            .block_received_and_deleted(
                "dn-2",
                "DS",
                blk.id,
                400,
                tb.gen_stamp,
                crate::blockmap::BlockChange::Received,
            )
            .unwrap();
        assert!(active.blocks.holders(blk.id).contains(&"dn-2".to_string()));

        // Simulate failover mid-recovery: clone namespace into a fresh standby, seed blocks.
        let mut promoted = ClientNamesystem::new(2);
        promoted.register_datanode("dn-1", 1_000_000_000, 0, 1_000_000_000);
        promoted.register_datanode("dn-2", 1_000_000_000, 0, 1_000_000_000);
        promoted.install_namespace(active.namespace.clone());
        for dn in ["dn-1", "dn-2"] {
            promoted
                .blocks
                .block_received_and_deleted(
                    dn,
                    "DS",
                    blk.id,
                    1000,
                    blk.gen_stamp,
                    crate::blockmap::BlockChange::Received,
                )
                .unwrap();
        }
        // Primary DN died -> advance past recovery timeout and trigger internal_release_lease.
        promoted.advance_ms(promoted.recovery_timeout_ms + 1);
        promoted.internal_release_lease("/f", Some("c2")).unwrap();
        let mut recs = Vec::new();
        for dn in ["dn-1", "dn-2"] {
            recs.extend(promoted.take_block_recoveries(dn));
        }
        assert_eq!(recs.len(), 1);
        let retried = &recs[0];
        let retried_tb = retried
            .truncate_block
            .as_ref()
            .expect("truncate_block preserved across failover");
        assert_eq!(retried_tb.id, blk.id);
        assert_eq!(retried_tb.num_bytes, 400);
        assert_eq!(retried_tb.gen_stamp, retried.new_stamp);
        // Reject mismatched length commit
        assert!(promoted
            .commit_block_synchronization(
                blk.id,
                retried.new_stamp,
                1000,
                true,
                false,
                &["dn-1".into(), "dn-2".into()],
                &["DS".into(), "DS".into()],
            )
            .is_err());
        // Commit with exact target length succeeds
        promoted
            .commit_block_synchronization(
                blk.id,
                retried.new_stamp,
                400,
                true,
                false,
                &["dn-1".into(), "dn-2".into()],
                &["DS".into(), "DS".into()],
            )
            .unwrap();
        assert_eq!(promoted.get_file_info("/f").unwrap().unwrap().len, 400);
        assert!(
            !promoted
                .get_file_info("/f")
                .unwrap()
                .unwrap()
                .under_construction
        );

        // 2. Copy-on-truncate with snapshot: standby replay must keep snapshot's old_block
        //    and failover must allow direct commitBlockSynchronization on old_block.id.
        let mut snap_active = ClientNamesystem::new(1);
        snap_active.register_datanode("dn-1", 1_000_000_000, 0, 1_000_000_000);
        snap_active.mkdirs("/sd", 0o755).unwrap();
        snap_active.allow_snapshot("/sd").unwrap();
        snap_active.create("/sd/f", "c1", "m1", 1, 0o644).unwrap();
        let (sblk, _) = snap_active.add_block("/sd/f", "c1", None, &[]).unwrap();
        snap_active
            .blocks
            .block_received_and_deleted(
                "dn-1",
                "DS",
                sblk.id,
                1000,
                sblk.gen_stamp,
                crate::blockmap::BlockChange::Received,
            )
            .unwrap();
        snap_active.complete("/sd/f", "c1", Some(1000)).unwrap();
        snap_active.create_snapshot("/sd", "s1", 1).unwrap();

        let mut standby = ClientNamesystem::new(1);
        standby.register_datanode("dn-1", 1_000_000_000, 0, 1_000_000_000);
        standby.install_namespace(snap_active.namespace.clone());
        standby
            .blocks
            .block_received_and_deleted(
                "dn-1",
                "DS",
                sblk.id,
                1000,
                sblk.gen_stamp,
                crate::blockmap::BlockChange::Received,
            )
            .unwrap();

        let TruncateAction::Apply(cot_out) =
            snap_active.truncate("/sd/f", 300, "c2", "m2").unwrap()
        else {
            panic!("expected Apply");
        };
        let cot_tb = cot_out.truncate_block.unwrap();
        assert_ne!(cot_tb.id, sblk.id);

        // Encode OP_TRUNCATE (code 46) and replay on standby via apply_replayed_edit.
        let mut body = Vec::new();
        let put_utf8 = |buf: &mut Vec<u8>, s: &str| {
            buf.extend_from_slice(&(s.len() as u16).to_be_bytes());
            buf.extend_from_slice(s.as_bytes());
        };
        let put_vint = |buf: &mut Vec<u8>, v: i64| {
            if (-112..=127).contains(&v) {
                buf.push(v as i8 as u8);
            } else {
                let mut len = -112i8;
                let mut val = v;
                if val < 0 {
                    val ^= -1;
                    len = -120;
                }
                let mut tmp = val;
                while tmp != 0 {
                    tmp >>= 8;
                    len -= 1;
                }
                buf.push(len as u8);
                let bytes = if len < -120 {
                    -(len + 120)
                } else {
                    -(len + 112)
                } as usize;
                for idx in (0..bytes).rev() {
                    buf.push(((val >> (idx * 8)) & 0xff) as u8);
                }
            }
        };
        put_utf8(&mut body, "/sd/f");
        put_utf8(&mut body, "c2");
        put_utf8(&mut body, "m2");
        body.extend_from_slice(&300u64.to_be_bytes());
        body.extend_from_slice(&cot_out.mtime.to_be_bytes());
        put_vint(&mut body, 1);
        body.extend_from_slice(&cot_tb.id.to_be_bytes());
        put_vint(&mut body, cot_tb.num_bytes as i64);
        put_vint(&mut body, cot_tb.gen_stamp as i64);

        standby.apply_replayed_edit(46, &body).unwrap();
        // Standby MUST still track snapshot's old block sblk.id in BlockManager!
        assert!(
            standby
                .blocks
                .holders(sblk.id)
                .contains(&"dn-1".to_string()),
            "standby forgot snapshot-referenced old block after copy-on-truncate replay"
        );
        // After failover, primary DN calling commitBlockSynchronization(old_block.id, ...) succeeds!
        standby
            .commit_block_synchronization(
                sblk.id,
                cot_tb.gen_stamp,
                300,
                true,
                false,
                &["dn-1".into()],
                &["DS".into()],
            )
            .unwrap();
        assert_eq!(standby.get_file_info("/sd/f").unwrap().unwrap().len, 300);
        assert!(
            !standby
                .get_file_info("/sd/f")
                .unwrap()
                .unwrap()
                .under_construction
        );
    }

    #[test]
    fn pending_truncate_is_not_in_fsimage_like_java_truncate_block() {
        let mut active = ClientNamesystem::new(2);
        active.register_datanode("dn-1", 1_000_000_000, 0, 1_000_000_000);
        active.create("/f", "c1", "m1", 2, 0o644).unwrap();
        let (blk, _) = active.add_block("/f", "c1", None, &[]).unwrap();
        active
            .blocks
            .block_received_and_deleted(
                "dn-1",
                "DS",
                blk.id,
                1000,
                blk.gen_stamp,
                crate::blockmap::BlockChange::Received,
            )
            .unwrap();
        active.complete("/f", "c1", Some(1000)).unwrap();
        let TruncateAction::Apply(out) = active.truncate("/f", 400, "c2", "m2").unwrap() else {
            panic!("expected Apply");
        };
        assert!(!out.ready);
        assert_eq!(active.namespace.pending_truncates.len(), 1);
        let img =
            std::env::temp_dir().join(format!("hdfs-rs-pending-trunc-{}.img", std::process::id()));
        {
            let mut f = std::fs::File::create(&img).unwrap();
            crate::fsimage::write_image(&active.namespace, &mut f).unwrap();
        }
        let loaded = crate::fsimage::read_image(&img).unwrap();
        let _ = std::fs::remove_file(&img);
        // Hadoop 3.5.0 stores only clientName/clientMachine in
        // FileUnderConstructionFeature; the truncate block lives on the
        // block's UnderConstructionFeature, which the fsimage does not save.
        // So a checkpoint taken mid-truncate loses the target in Java too.
        assert!(loaded.pending_truncates.is_empty());
        let id = loaded.lookup("/f").unwrap().unwrap();
        let node = loaded.node(id).unwrap();
        assert_eq!(node.blocks[0].num_bytes, 1000);
        assert_eq!(node.client_name.as_deref(), Some("c2"));
    }

    #[test]
    fn truncate_parity_negative_idempotent_quota_and_retry_stamp() {
        let mut active = ClientNamesystem::new(1);
        active.register_datanode("dn1", 100_000, 0, 100_000);
        active.mkdirs("/q", 0o755).unwrap();
        active.allow_snapshot("/q").unwrap();
        active.create("/q/f", "c1", "m1", 1, 0o644).unwrap();
        let (b, _) = active.add_block("/q/f", "c1", None, &[]).unwrap();
        active
            .blocks
            .block_received_and_deleted(
                "dn1",
                "DS-1",
                b.id,
                1000,
                b.gen_stamp,
                crate::blockmap::BlockChange::Received,
            )
            .unwrap();
        active.complete("/q/f", "c1", Some(1000)).unwrap();
        let fid = active.namespace.file_id_of("/q/f").unwrap();
        let block_size = active.namespace.node(fid).unwrap().block_size;

        // 1. Negative newLength -> HadoopIllegalArgumentException before file check.
        let neg = active.truncate("/q/f", (-1i64) as u64, "c2", "m2");
        assert!(matches!(
            neg,
            Err(HdfsError::Remote { ref class, ref message })
                if class.contains("HadoopIllegalArgumentException")
                    && message.contains("Cannot truncate to a negative file size: -1.")
        ));

        // 2. Copy-on-truncate enforces space quota.
        active.create_snapshot("/q", "s1", 100).unwrap();
        active
            .set_quota("/q", -1, (1000 + block_size / 2) as i64, None)
            .unwrap();
        let qerr = active.truncate("/q/f", 400, "c2", "m2");
        assert!(matches!(
            qerr,
            Err(HdfsError::Remote { ref class, .. }) if class.contains("DSQuotaExceededException")
        ));
        active
            .set_quota("/q", -1, (block_size * 4) as i64, None)
            .unwrap();
        let TruncateAction::Apply(out) = active.truncate("/q/f", 400, "c2", "m2").unwrap() else {
            panic!("expected Apply");
        };
        assert!(!out.ready);
        let tb = out.truncate_block.unwrap();
        assert_ne!(tb.id, b.id);

        // 3. Idempotent retry with same newLength returns AlreadyInProgress;
        //    different newLength throws AlreadyBeingCreatedException.
        assert_eq!(
            active.truncate("/q/f", 400, "c3", "m3").unwrap(),
            TruncateAction::AlreadyInProgress
        );
        let diff = active.truncate("/q/f", 300, "c3", "m3");
        assert!(matches!(
            diff,
            Err(HdfsError::Remote { ref class, .. }) if class.contains("AlreadyBeingCreatedException")
        ));

        // 4. internalReleaseLease retry bumps pending_truncates and copy-on-truncate lastBlock stamp.
        active.advance_ms(active.recovery_timeout_ms + 1);
        let (closed, _) = active.recover_lease("/q/f", "c3").unwrap();
        assert!(!closed);
        let new_stamp = active.namespace.pending_truncates[&fid]
            .truncate_block
            .gen_stamp;
        assert!(new_stamp > tb.gen_stamp);
        assert_eq!(
            active.namespace.node(fid).unwrap().blocks[0].gen_stamp,
            new_stamp
        );

        // 5. Delete snapshot mid-recovery, then commit -> old_block is forgotten from BlockMap.
        active.delete_snapshot("/q", "s1").unwrap();
        active
            .commit_block_synchronization(
                b.id,
                new_stamp,
                400,
                true,
                false,
                &["dn1".to_string()],
                &["DS-1".to_string()],
            )
            .unwrap();
        assert!(active.blocks.holders(b.id).is_empty());
        assert_eq!(active.blocks.holders(tb.id), vec!["dn1".to_string()]);
    }
}

#[cfg(test)]
mod placement_tests {
    use super::*;
    use crate::placement::ROLL_MS;

    const B: u64 = 1024;

    fn system() -> ClientNamesystem {
        let mut ns = ClientNamesystem::new(1);
        for uuid in ["dn-a", "dn-b", "dn-c"] {
            ns.register_datanode(uuid, 100 * B, 0, 100 * B);
            ns.note_storage(uuid, 100 * B, 0, 100 * B);
        }
        ns
    }

    fn file(ns: &mut ClientNamesystem, path: &str, replication: u32) {
        ns.create(path, "client", "127.0.0.1", replication, 0o644)
            .unwrap();
        ns.set_block_size(path, B).unwrap();
    }

    #[test]
    fn add_block_excludes_datanodes_without_room_for_the_file_block() {
        let mut ns = system();
        ns.note_storage("dn-a", 100 * B, 99 * B, B - 1);
        ns.set_placement_storages("dn-b", vec![B - 1, B - 1], BTreeMap::new());
        file(&mut ns, "/f", 3);
        let (_, targets) = ns.add_block("/f", "client", None, &[]).unwrap();
        assert_eq!(targets, vec!["dn-c"]);

        ns.note_storage("dn-c", 100 * B, 100 * B, 0);
        file(&mut ns, "/full", 1);
        let err = ns.add_block("/full", "client", None, &[]).unwrap_err();
        assert!(
            matches!(&err, HdfsError::Remote { class, .. } if class == "java.io.IOException"),
            "{err}"
        );
        assert!(
            err.to_string().contains("could only be written to 0"),
            "{err}"
        );

        // A larger individual storage requirement follows the configuration.
        ns.note_storage("dn-a", 100 * B, 0, 2 * B - 1);
        ns.set_min_blocks_for_write(2);
        assert!(!ns.has_placement_space("dn-a", B));
        ns.note_storage("dn-a", 100 * B, 0, 2 * B);
        assert!(ns.has_placement_space("dn-a", B));
    }

    #[test]
    fn free_space_increase_rescans_only_when_a_node_can_hold_a_block_again() {
        let mut ns = system();
        let block = ns.default_block_size();
        ns.note_storage("dn-a", 100 * block, 100 * block, 0);
        ns.blocks.all_dirty = false;
        ns.note_storage("dn-a", 100 * block, 100 * block - 1, 1);
        assert!(!ns.blocks.all_dirty, "small increase below one block");
        ns.note_storage("dn-a", 100 * block, 0, block);
        assert!(ns.blocks.all_dirty, "node can hold a block again");
        ns.blocks.all_dirty = false;
        ns.note_storage("dn-a", 100 * block, 0, 2 * block);
        assert!(!ns.blocks.all_dirty, "already eligible node gained space");
    }

    #[test]
    fn scheduled_blocks_are_released_on_receive_abandon_and_heartbeat_rolls() {
        let mut ns = system();
        ns.note_storage("dn-a", 100 * B, 0, 2 * B);
        ns.note_storage("dn-b", 100 * B, 100 * B, 0);
        ns.note_storage("dn-c", 100 * B, 100 * B, 0);
        for path in ["/one", "/two", "/three", "/four"] {
            file(&mut ns, path, 1);
        }
        let (one, _) = ns.add_block("/one", "client", None, &[]).unwrap();
        let (two, _) = ns.add_block("/two", "client", None, &[]).unwrap();
        assert_eq!(ns.blocks.placement.count("dn-a"), 2);
        assert!(ns.add_block("/three", "client", None, &[]).is_err());

        ns.block_received("dn-a", "s", one.id, B, one.gen_stamp)
            .unwrap();
        assert_eq!(ns.blocks.placement.count("dn-a"), 1);
        ns.abandon_block("/two", "client", two.id).unwrap();
        assert_eq!(ns.blocks.placement.count("dn-a"), 0);

        ns.add_block("/three", "client", None, &[]).unwrap();
        ns.add_block("/four", "client", None, &[]).unwrap();
        ns.advance_ms(ROLL_MS + 1);
        ns.note_storage("dn-a", 100 * B, 0, 2 * B);
        // The first roll retains the previous window as an approximation.
        assert_eq!(ns.blocks.placement.count("dn-a"), 2);
        ns.advance_ms(ROLL_MS + 1);
        ns.note_storage("dn-a", 100 * B, 0, 2 * B);
        assert_eq!(ns.blocks.placement.count("dn-a"), 0);
    }

    #[test]
    fn additional_pipeline_nodes_and_replication_skip_full_datanodes() {
        let mut ns = system();
        file(&mut ns, "/f", 1);
        let (block, targets) = ns.add_block("/f", "client", None, &[]).unwrap();
        let first = targets[0].clone();
        let others: Vec<String> = ["dn-a", "dn-b", "dn-c"]
            .iter()
            .filter(|u| **u != first)
            .map(|u| u.to_string())
            .collect();
        ns.note_storage(&others[0], 100 * B, 100 * B, 0);

        let (_, expanded) = ns
            .get_additional_datanode("/f", "client", block.id, &targets, &[], 2)
            .unwrap();
        assert_eq!(expanded, vec![first.clone(), others[1].clone()]);

        ns.block_received(&first, "s", block.id, B, block.gen_stamp)
            .unwrap();
        assert!(ns.complete("/f", "client", Some(B)).unwrap());
        assert_eq!(ns.blocks.transfer_target(block.id), Some(others[1].clone()));
        ns.note_storage(&others[1], 100 * B, 100 * B, 0);
        assert_eq!(ns.blocks.transfer_target(block.id), None);
    }

    #[test]
    fn uc_block_index_tracks_live_ops() {
        let mut ns = ClientNamesystem::new(1);
        ns.register_datanode("dn1", 10_000_000, 0, 10_000_000);
        ns.create("/live", "c1", "127.0.0.1", 1024, 1).unwrap();
        let (blk, _) = ns.add_block("/live", "c1", None, &[]).unwrap();
        assert_eq!(ns.path_of_block(blk.id).unwrap().as_deref(), Some("/live"));

        // updateBlockForPipeline and updatePipeline use path_of_block.
        let (path, upd, _) = ns.bump_block_generation_stamp(blk.id, "c1").unwrap();
        assert_eq!(path, "/live");
        ns.update_pipeline(&path, "c1", upd.gen_stamp, &["dn1".to_string()])
            .unwrap();
        ns.block_received("dn1", "DS-1", blk.id, 100, upd.gen_stamp)
            .unwrap();
        assert!(ns.complete("/live", "c1", Some(100)).unwrap());
        assert_eq!(ns.path_of_block(blk.id).unwrap(), None);

        // Re-opening via append re-indexes existing blocks.
        let _ = ns.append("/live", "c2", "127.0.0.1", false).unwrap();
        assert_eq!(ns.path_of_block(blk.id).unwrap().as_deref(), Some("/live"));
        ns.delete("/live").unwrap();
        assert_eq!(ns.path_of_block(blk.id).unwrap(), None);
    }

    #[test]
    fn abandon_block_removes_only_the_abandoned_block_from_uc_index() {
        let mut ns = ClientNamesystem::new(1);
        ns.register_datanode("dn1", 10_000_000, 0, 10_000_000);
        ns.create("/ab", "c1", "127.0.0.1", 1024, 1).unwrap();
        ns.create("/other", "c2", "127.0.0.1", 1024, 1).unwrap();
        let (first, _) = ns.add_block("/ab", "c1", None, &[]).unwrap();
        let (other, _) = ns.add_block("/other", "c2", None, &[]).unwrap();
        let (second, _) = ns.add_block("/ab", "c1", Some(&first), &[]).unwrap();
        assert_eq!(ns.path_of_block(second.id).unwrap().as_deref(), Some("/ab"));

        // A failed abandon must leave the index unchanged.
        assert!(ns.abandon_block("/ab", "c2", second.id).is_err());
        assert_eq!(ns.path_of_block(second.id).unwrap().as_deref(), Some("/ab"));

        ns.abandon_block("/ab", "c1", second.id).unwrap();
        assert_eq!(ns.path_of_block(second.id).unwrap(), None);
        assert_eq!(ns.path_of_block(first.id).unwrap().as_deref(), Some("/ab"));
        assert_eq!(ns.namespace.uc_blocks.len(), 2);
        let err = ns.require_uc_block(second.id, "c1").unwrap_err();
        assert!(
            err.to_string()
                .contains(&format!("block {} does not exist.", second.id)),
            "{err}"
        );

        // A replacement block remains indexed, and abandoning it removes it.
        let (third, _) = ns.add_block("/ab", "c1", Some(&first), &[]).unwrap();
        assert_eq!(ns.path_of_block(third.id).unwrap().as_deref(), Some("/ab"));
        ns.abandon_block("/ab", "c1", third.id).unwrap();
        ns.abandon_block("/ab", "c1", first.id).unwrap();
        assert_eq!(ns.path_of_block(third.id).unwrap(), None);
        assert_eq!(ns.path_of_block(first.id).unwrap(), None);
        assert!(ns.node_by_path("/ab").unwrap().blocks.is_empty());
        assert_eq!(ns.namespace.uc_blocks.len(), 1);
        assert_eq!(
            ns.path_of_block(other.id).unwrap().as_deref(),
            Some("/other")
        );
    }

    #[test]
    fn uc_block_index_tracks_standby_edit_replay_and_fsimage_load() {
        let mut ns = crate::namespace::Namespace::fresh(1);
        let blk1 = crate::namespace::BlockMeta {
            id: 1_073_741_825,
            num_bytes: 0,
            gen_stamp: 1001,
        };
        let blk2 = crate::namespace::BlockMeta {
            id: 1_073_741_826,
            num_bytes: 512,
            gen_stamp: 1002,
        };
        // Replay OP_ADD (under construction) + OP_ADD_BLOCK.
        ns.add_file(crate::namespace::NewFile {
            inode_id: 16_386,
            path: "/replayed".into(),
            replication: 1,
            block_size: 1024,
            mtime: 1,
            atime: 1,
            user: "hdfs".into(),
            group: "supergroup".into(),
            mode: 0o644,
            blocks: vec![],
            client_name: "c1".into(),
            client_machine: "127.0.0.1".into(),
            overwrite: false,
            storage_policy: 0,
            ec_policy_id: 0,
            under_construction: true,
        })
        .unwrap();
        ns.add_block("/replayed", None, blk1.clone()).unwrap();
        assert_eq!(ns.uc_block_inode(blk1.id), Some(16_386));
        assert_eq!(ns.open_files().len(), 1);

        // Round-trip through fsimage while open under construction.
        let img = std::env::temp_dir().join(format!("hdfs-uc-idx-{}.img", std::process::id()));
        {
            let mut f = std::fs::File::create(&img).unwrap();
            crate::fsimage::write_image(&ns, &mut f).unwrap();
        }
        let mut loaded = crate::fsimage::read_image(&img).unwrap();
        let _ = std::fs::remove_file(&img);
        assert_eq!(loaded.uc_block_inode(blk1.id), Some(16_386));
        assert_eq!(loaded.open_files().len(), 1);

        // Replay OP_CLOSE -> unindexed; OP_APPEND -> re-indexed; OP_UPDATE_BLOCKS -> updated.
        loaded
            .close_file(crate::namespace::NewFile {
                inode_id: 16_386,
                path: "/replayed".into(),
                replication: 1,
                block_size: 1024,
                mtime: 2,
                atime: 2,
                user: "hdfs".into(),
                group: "supergroup".into(),
                mode: 0o644,
                blocks: vec![blk1.clone()],
                client_name: String::new(),
                client_machine: String::new(),
                overwrite: false,
                storage_policy: 0,
                ec_policy_id: 0,
                under_construction: false,
            })
            .unwrap();
        assert_eq!(loaded.uc_block_inode(blk1.id), None);
        assert!(loaded.open_files().is_empty());

        loaded.append("/replayed", "c2", "127.0.0.1").unwrap();
        assert_eq!(loaded.uc_block_inode(blk1.id), Some(16_386));
        loaded
            .update_blocks("/replayed", vec![blk1.clone(), blk2.clone()])
            .unwrap();
        assert_eq!(loaded.uc_block_inode(blk2.id), Some(16_386));

        loaded.delete("/replayed", 3).unwrap();
        assert_eq!(loaded.uc_block_inode(blk1.id), None);
        assert_eq!(loaded.uc_block_inode(blk2.id), None);
        assert!(loaded.open_files().is_empty());
    }

    #[test]
    fn pipeline_map_pruned_on_close_post_close_ibr_and_delete() {
        let mut ns = ClientNamesystem::new(2);
        ns.register_datanode("dn-1", 10_000, 0, 10_000);
        ns.register_datanode("dn-2", 10_000, 0, 10_000);
        ns.create("/p1", "c1", "127.0.0.1", 1024, 2).unwrap();
        let (b1, _) = ns.add_block("/p1", "c1", None, &[]).unwrap();
        assert!(ns.pipeline.contains_key(&b1.id));
        ns.block_received("dn-1", "DS-1", b1.id, 100, b1.gen_stamp)
            .unwrap();
        ns.block_received("dn-2", "DS-2", b1.id, 100, b1.gen_stamp)
            .unwrap();
        assert!(ns.complete("/p1", "c1", Some(b1.id)).unwrap());
        assert!(
            !ns.pipeline.contains_key(&b1.id),
            "pipeline must be pruned on close"
        );
        // Late/post-close IBR must NOT re-insert completed block into pipeline.
        ns.block_received("dn-1", "DS-1", b1.id, 100, b1.gen_stamp)
            .unwrap();
        assert!(
            !ns.pipeline.contains_key(&b1.id),
            "post-close IBR must not leak into pipeline"
        );

        // Unclosed file deleted directly must also prune pipeline.
        ns.create("/p2", "c1", "127.0.0.1", 1024, 2).unwrap();
        let (b2, _) = ns.add_block("/p2", "c1", None, &[]).unwrap();
        assert!(ns.pipeline.contains_key(&b2.id));
        ns.delete("/p2").unwrap();
        assert!(
            !ns.pipeline.contains_key(&b2.id),
            "pipeline must be pruned on delete"
        );
    }
}

#[cfg(test)]
mod close_uc_pending_tests {
    use super::*;

    #[test]
    fn close_uc_adds_expected_pending_only_for_the_last_block() {
        let mut ns = ClientNamesystem::new(3);
        for uuid in ["dn-a", "dn-b", "dn-c", "dn-d"] {
            ns.register_datanode(uuid, 1_000_000_000, 0, 1_000_000_000);
        }
        ns.mkdirs("/cu", 0o755).unwrap();
        ns.create("/cu/f", "client", "127.0.0.1", 3, 0o644).unwrap();
        let (first, first_targets) = ns.add_block("/cu/f", "client", None, &[]).unwrap();
        assert_eq!(first_targets.len(), 3);
        let (second, second_targets) = ns.add_block("/cu/f", "client", Some(&first), &[]).unwrap();
        assert_eq!(second_targets.len(), 3);
        assert_ne!(first.id, second.id);
        // No replica has reported either block, so any expected target added
        // at close shows up as pending.
        assert_eq!(ns.blocks.pending_count(first.id), 0);
        assert_eq!(ns.blocks.pending_count(second.id), 0);
        ns.close_uc("/cu/f").unwrap();
        assert_eq!(
            ns.blocks.pending_count(first.id),
            0,
            "earlier blocks must not get expected pending targets"
        );
        assert_eq!(
            ns.blocks.pending_count(second.id),
            3,
            "the last block gets its pipeline targets as expected pending"
        );
    }
}
