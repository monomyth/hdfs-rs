//! In-memory namespace rebuilt from an fsimage and later edits.
//!
//! Block lengths and ids stay `u64`. Deleting an inode drops it from this
//! tree only. This process does not delete block files and does not ask a
//! DataNode to change replication.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use hdfs_proto::vendor::hadoop::hdfs::ErasureCodingPolicyProto;
use hdfs_proto::HdfsError;

use crate::quota::{self, QuotaCounts};

#[cfg(test)]
thread_local! {
    static QUOTA_COUNTS_CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn reset_quota_counts_calls() {
    QUOTA_COUNTS_CALLS.with(|calls| calls.set(0));
}

#[cfg(test)]
pub(crate) fn quota_counts_calls() -> u64 {
    QUOTA_COUNTS_CALLS.with(std::cell::Cell::get)
}

/// `INodeId.ROOT_INODE_ID` on the Hadoop 3.5.0 tag.
pub const ROOT_INODE_ID: u64 = 16_385;

/// `SequentialBlockIdGenerator.LAST_RESERVED_BLOCK_ID`.
pub const LAST_RESERVED_BLOCK_ID: u64 = 1024 * 1024 * 1024;

/// `Long.MIN_VALUE`, the initial striped block id from `BlockIdManager.clear`.
pub const INITIAL_STRIPED_BLOCK_ID: u64 = 1 << 63;

/// `GenerationStamp.LAST_RESERVED_STAMP`.
pub const LAST_RESERVED_STAMP: u64 = 1000;

/// `Snapshot.CURRENT_STATE_ID` (`Integer.MAX_VALUE - 1`).
pub const SNAPSHOT_CURRENT_STATE_ID: u32 = i32::MAX as u32 - 1;

const MAX_COMPONENT: usize = 255;
const MAX_PATH: usize = 8 * 1024;
const MAX_DEPTH: usize = 1_024;
const USER_SHIFT: u32 = 40;
const GROUP_SHIFT: u32 = 16;
const SERIAL_BITS: u32 = 24;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BlockMeta {
    pub id: u64,
    pub num_bytes: u64,
    pub gen_stamp: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    File,
    Directory,
    Symlink,
}

#[derive(Clone, Debug)]
pub(crate) struct Node {
    pub id: u64,
    pub parent: Option<u64>,
    pub name: String,
    pub kind: Kind,
    pub user: String,
    pub group: String,
    pub mode: u16,
    pub mtime: u64,
    pub atime: u64,
    pub replication: u32,
    pub block_size: u64,
    pub blocks: Vec<BlockMeta>,
    pub client_name: Option<String>,
    pub client_machine: Option<String>,
    pub storage_policy: u32,
    pub ec_policy_id: u8,
    pub ns_quota: i64,
    pub ds_quota: i64,
    pub target: String,
    pub child_ids: BTreeSet<u64>,
    /// Access and default ACL entries from `OP_SET_ACL`. Empty means no ACL feature.
    pub acls: Vec<AclRecord>,
    /// XAttrs other than the directory storage-policy xattr, which stays on `storage_policy`.
    pub xattrs: Vec<XAttrRecord>,
    pub snapshottable: bool,
    /// Snapshots of this directory, oldest first. The image writes them newest first.
    pub snapshots: Vec<TakenSnapshot>,
    /// Storage-type quotas from `OP_SET_QUOTA_BY_STORAGETYPE`: type ordinal, quota.
    pub type_quotas: Vec<(u32, i64)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PendingTruncate {
    pub old_block: BlockMeta,
    pub truncate_block: BlockMeta,
}

#[derive(Clone, Debug)]
pub struct Namespace {
    pub(crate) namespace_id: i32,
    pub(crate) txid: u64,
    pub(crate) genstamp_v1: u64,
    pub(crate) genstamp_v2: u64,
    pub(crate) genstamp_v1_limit: u64,
    pub(crate) last_block_id: u64,
    pub(crate) last_striped_block_id: u64,
    pub(crate) last_inode_id: u64,
    pub(crate) snapshot_counter: u32,
    pub(crate) rolling_upgrade_start: Option<u64>,
    pub(crate) rolling_upgrade_finalize: Option<u64>,
    pub(crate) cache_directives: BTreeMap<i64, CacheDirective>,
    pub(crate) cache_pools: BTreeMap<String, CachePool>,
    /// `CacheManager.nextDirectiveId`. Starts at 1.
    pub(crate) next_directive_id: u64,
    /// Mid-block truncates awaiting `commitBlockSynchronization` / `OP_CLOSE`,
    /// keyed by inode id so standby replay and failover preserve recovery state.
    pub(crate) pending_truncates: BTreeMap<u64, PendingTruncate>,
    pub(crate) encryption_zones: BTreeMap<u64, crate::encryption::EncryptionZoneEntry>,
    /// The loaded image already had a `CACHE_MANAGER` section, even an empty one.
    pub(crate) cache_image_present: bool,
    /// Erasure-coding policies, including ones added or removed by edits.
    pub(crate) erasure_policies: Vec<ErasureCodingPolicyProto>,
    /// Hadoop `enableDefaultPolicy` turns RS-6-3-1024k on in memory at image
    /// load without changing what the next checkpoint persists. True from
    /// fsimage load until an enable/disable of RS-6-3-1024k (RPC or edit replay).
    pub(crate) ec_default_overlay: bool,
    pub(crate) nodes: BTreeMap<u64, Node>,
    pub(crate) children: HashMap<u64, BTreeMap<String, u64>>,
    /// Inode IDs of currently open (under-construction) files.
    pub(crate) open_inodes: BTreeSet<u64>,
    /// block_id -> inode_id for blocks belonging to open (under-construction) files.
    pub(crate) uc_blocks: HashMap<u64, u64>,
    /// `DelegationTokenSecretManager.currentId`.
    pub(crate) delegation_key_id: u32,
    /// Next delegation sequence number (`delegationTokenSequenceNumber`).
    pub(crate) delegation_sequence: u32,
    pub(crate) delegation_keys: Vec<DelegKey>,
    pub(crate) delegation_tokens: Vec<DelegToken>,
    /// `STRING_TABLE` entries in file order, including serials no inode uses.
    /// Java's `SerialNumberManager` never drops a string. Empty means this
    /// namespace was not loaded from an image, so the writer assigns ids.
    pub(crate) string_table: Vec<(u32, String)>,
    /// `SNAPSHOT_DIFF` headers in file order: inode id, diff type, count.
    /// A count of 0 is a directory that has the snapshot feature and no diffs.
    pub(crate) snapshot_diff_headers: Vec<(u64, i32, u32)>,
    pub(crate) snapshot_diff_loaded: bool,
    /// Live `INodeReference.DstReference` entries: inode_id -> dstSnapshotId.
    /// Populated when a snapshotted inode is renamed or loaded from `INODE_REFERENCE`.
    pub(crate) dst_references: BTreeMap<u64, u32>,
    /// Last live state of inodes deleted while a snapshot still named them.
    /// Hadoop keeps these inodes in the snapshot diff's deleted list, and
    /// cache stats read that inode's current blocks and children.
    pub(crate) snapshot_deleted: BTreeMap<u64, Node>,
    /// Current (post-append) metadata of blocks that only snapshots still
    /// name, as stored in the loaded image: deleted snapshot files keep their
    /// grown blocks, and a copy-on-truncate FileDiff stores the snapshot's
    /// blocks with their shared BlockInfo length and generation stamp.
    /// Hadoop shares BlockInfo, so the block map uses these after a restart.
    pub(crate) image_block_meta: BTreeMap<u64, BlockMeta>,
}

/// One ACL entry. Ordinals match `AclEntryType`, `AclEntryScope`, and `FsAction`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AclRecord {
    pub scope: u8,
    pub kind: u8,
    pub perm: u8,
    pub name: String,
}

/// One xattr other than the directory storage-policy marker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct XAttrRecord {
    pub namespace: u8,
    pub name: String,
    pub value: Vec<u8>,
}

/// One cache directive. Absent fields are the ones the edit left unset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CacheDirective {
    pub id: i64,
    pub path: Option<String>,
    pub replication: Option<u16>,
    pub pool: Option<String>,
    pub expiration: Option<i64>,
}

/// `CachePoolInfo.RELATIVE_EXPIRY_NEVER`, `Expiration.MAX_RELATIVE_EXPIRY_MS`.
pub(crate) const RELATIVE_EXPIRY_NEVER: i64 = 2_305_843_009_213_693_951;

/// One cache pool. Absent fields are the ones the edit left unset.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CachePool {
    pub name: String,
    pub owner: Option<String>,
    pub group: Option<String>,
    pub mode: Option<u16>,
    pub limit: Option<i64>,
    pub max_relative_expiry_ms: Option<i64>,
    pub default_replication: Option<u16>,
}

/// A snapshot as `Snapshot(id, name, dir)` records it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TakenSnapshot {
    pub id: u32,
    pub name: String,
    pub mtime: u64,
    pub mode: u16,
    pub user: String,
    pub group: String,
    pub ns_quota: i64,
    pub ds_quota: i64,
    pub children: u32,
    pub storage_policy: u32,
    pub acls: Vec<AclRecord>,
    pub xattrs: Vec<XAttrRecord>,
    /// Frozen subtree captured at snapshot creation time (relative path -> SnapshotNode).
    pub tree: BTreeMap<String, crate::snapshot::SnapshotNode>,
}

/// `DelegationKey.write`, then stored in `SecretManagerSection.DelegationKey`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DelegKey {
    pub id: u32,
    pub expiry: u64,
    pub key: Vec<u8>,
}

/// `PersistToken` built from a delegation-token edit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DelegToken {
    pub owner: String,
    pub renewer: String,
    pub real_user: String,
    pub issue_date: u64,
    pub max_date: u64,
    pub sequence: u32,
    pub master_key_id: u32,
    pub expiry: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct Symlink {
    pub inode_id: u64,
    pub path: String,
    pub target: String,
    pub mtime: u64,
    pub atime: u64,
    pub user: String,
    pub group: String,
    pub mode: u16,
}

#[derive(Clone, Debug)]
pub(crate) struct NewFile {
    pub inode_id: u64,
    pub path: String,
    pub replication: u32,
    pub mtime: u64,
    pub atime: u64,
    pub block_size: u64,
    pub blocks: Vec<BlockMeta>,
    pub user: String,
    pub group: String,
    pub mode: u16,
    pub client_name: String,
    pub client_machine: String,
    pub overwrite: bool,
    pub storage_policy: u32,
    pub ec_policy_id: u8,
    pub under_construction: bool,
}

impl Namespace {
    #[must_use]
    pub fn new() -> Self {
        Self::fresh(0)
    }

    pub const fn note() -> &'static str {
        "standby namespace; it does not serve client RPC"
    }

    /// Open files and the client that holds each one.
    pub(crate) fn open_files(&self) -> Vec<(String, String)> {
        let mut out = Vec::with_capacity(self.open_inodes.len());
        for &id in &self.open_inodes {
            let Some(node) = self.nodes.get(&id) else {
                continue;
            };
            if node.kind != Kind::File {
                continue;
            }
            let Some(client) = node.client_name.clone() else {
                continue;
            };
            if client.is_empty() {
                continue;
            }
            if let Ok(path) = self.full_path(node.id) {
                out.push((path, client));
            }
        }
        out
    }

    /// O(1) lookup of the under-construction file inode that owns `block_id`.
    #[must_use]
    pub(crate) fn uc_block_inode(&self, block_id: u64) -> Option<u64> {
        self.uc_blocks.get(&block_id).copied()
    }

    /// Rebuild `open_inodes` and `uc_blocks` from `nodes` (e.g. after fsimage load).
    pub(crate) fn rebuild_uc_index(&mut self) {
        self.open_inodes.clear();
        self.uc_blocks.clear();
        for (&id, node) in &self.nodes {
            if node.kind == Kind::File
                && node
                    .client_name
                    .as_deref()
                    .is_some_and(|client| !client.is_empty())
            {
                self.open_inodes.insert(id);
                for block in &node.blocks {
                    self.uc_blocks.insert(block.id, id);
                }
            }
        }
    }

    pub(crate) fn index_uc_file(&mut self, id: u64) {
        let Some(node) = self.nodes.get(&id) else {
            return;
        };
        if node.kind == Kind::File
            && node
                .client_name
                .as_deref()
                .is_some_and(|client| !client.is_empty())
        {
            self.open_inodes.insert(id);
            let block_ids: Vec<u64> = node.blocks.iter().map(|b| b.id).collect();
            for bid in block_ids {
                self.uc_blocks.insert(bid, id);
            }
        } else {
            self.unindex_uc_file(id);
        }
    }

    pub(crate) fn unindex_uc_file(&mut self, id: u64) {
        if self.open_inodes.remove(&id) {
            if let Some(node) = self.nodes.get(&id) {
                for block in &node.blocks {
                    if self.uc_blocks.get(&block.id) == Some(&id) {
                        self.uc_blocks.remove(&block.id);
                    }
                }
            } else {
                self.uc_blocks.retain(|_, &mut owner| owner != id);
            }
        }
    }

    pub(crate) fn unindex_uc_block(&mut self, block_id: u64) {
        self.uc_blocks.remove(&block_id);
    }

    pub(crate) fn mark_file_closed(&mut self, id: u64) -> Result<(), HdfsError> {
        self.unindex_uc_file(id);
        let node = self.node_mut(id)?;
        node.client_name = None;
        node.client_machine = None;
        Ok(())
    }

    pub(crate) fn set_client_name(&mut self, id: u64, holder: &str) -> Result<(), HdfsError> {
        self.node_mut(id)?.client_name = Some(holder.to_string());
        self.index_uc_file(id);
        Ok(())
    }

    /// Inodes in memory, including the root. Java's `getFilesTotal` starts at 1.
    #[must_use]
    pub fn inode_count(&self) -> u64 {
        self.nodes.len() as u64
    }

    pub(crate) fn fresh(namespace_id: i32) -> Self {
        let mut nodes = BTreeMap::new();
        nodes.insert(ROOT_INODE_ID, root_node());
        Self {
            namespace_id,
            txid: 0,
            genstamp_v1: LAST_RESERVED_STAMP,
            genstamp_v2: LAST_RESERVED_STAMP,
            genstamp_v1_limit: 0,
            last_block_id: LAST_RESERVED_BLOCK_ID,
            last_striped_block_id: INITIAL_STRIPED_BLOCK_ID,
            last_inode_id: ROOT_INODE_ID,
            snapshot_counter: 0,
            rolling_upgrade_start: None,
            rolling_upgrade_finalize: None,
            cache_directives: BTreeMap::new(),
            cache_pools: BTreeMap::new(),
            next_directive_id: 1,
            pending_truncates: BTreeMap::new(),
            encryption_zones: BTreeMap::new(),
            cache_image_present: false,
            erasure_policies: Vec::new(),
            ec_default_overlay: false,
            nodes,
            children: HashMap::new(),
            open_inodes: BTreeSet::new(),
            uc_blocks: HashMap::new(),
            delegation_key_id: 0,
            delegation_sequence: 0,
            delegation_keys: Vec::new(),
            delegation_tokens: Vec::new(),
            string_table: Vec::new(),
            snapshot_diff_headers: Vec::new(),
            snapshot_diff_loaded: false,
            dst_references: BTreeMap::new(),
            snapshot_deleted: BTreeMap::new(),
            image_block_meta: BTreeMap::new(),
        }
    }

    pub(crate) fn mkdir(
        &mut self,
        inode_id: u64,
        path: &str,
        timestamp: u64,
        user: &str,
        group: &str,
        mode: u16,
    ) -> Result<(), HdfsError> {
        if path == "/" {
            let root = self.node_mut(ROOT_INODE_ID)?;
            root.mtime = timestamp;
            root.user = user.to_string();
            root.group = group.to_string();
            root.mode = mode;
            return Ok(());
        }
        if let Some(existing) = self.find(path)? {
            let node = self.node(existing)?;
            if node.kind != Kind::Directory || node.id != inode_id {
                return Err(HdfsError::AlreadyExists(path.to_string()));
            }
            let node = self.node_mut(existing)?;
            node.mtime = timestamp;
            node.user = user.to_string();
            node.group = group.to_string();
            node.mode = mode;
            return Ok(());
        }
        let (parent, name) = self.parent_of(path)?;
        self.touch(parent, timestamp)?;
        self.note_inode(inode_id)?;
        self.insert(
            parent,
            Node {
                id: inode_id,
                parent: Some(parent),
                name,
                kind: Kind::Directory,
                user: user.to_string(),
                group: group.to_string(),
                mode,
                mtime: timestamp,
                atime: 0,
                replication: 0,
                block_size: 0,
                blocks: Vec::new(),
                client_name: None,
                client_machine: None,
                storage_policy: 0,
                ec_policy_id: 0,
                ns_quota: -1,
                ds_quota: -1,
                target: String::new(),
                child_ids: BTreeSet::new(),
                acls: Vec::new(),
                xattrs: Vec::new(),
                snapshottable: false,
                snapshots: Vec::new(),
                type_quotas: Vec::new(),
            },
        )
    }

    pub(crate) fn add_file(&mut self, file: NewFile) -> Result<(), HdfsError> {
        self.require_owner(&file.user, &file.group)?;
        if file.replication == 0 && file.ec_policy_id == 0 {
            return Err(HdfsError::Protocol(format!(
                "{} has replication 0",
                file.path
            )));
        }
        if file.block_size == 0 {
            return Err(HdfsError::Protocol(format!(
                "{} has a zero block size",
                file.path
            )));
        }
        self.note_blocks(&file.blocks)?;
        if let Some(existing) = self.find(&file.path)? {
            if !file.overwrite {
                return Err(HdfsError::AlreadyExists(file.path));
            }
            if self.node(existing)?.kind == Kind::Directory {
                return Err(HdfsError::AlreadyExists(file.path));
            }
            self.unlink(existing)?;
        }
        let (parent, name) = self.parent_of(&file.path)?;
        self.touch(parent, file.mtime)?;
        self.note_inode(file.inode_id)?;
        let client = if file.under_construction {
            (Some(file.client_name), Some(file.client_machine))
        } else {
            (None, None)
        };
        self.insert(
            parent,
            Node {
                id: file.inode_id,
                parent: Some(parent),
                name,
                kind: Kind::File,
                user: file.user,
                group: file.group,
                mode: file.mode,
                mtime: file.mtime,
                atime: file.atime,
                replication: file.replication,
                block_size: file.block_size,
                blocks: file.blocks,
                client_name: client.0,
                client_machine: client.1,
                storage_policy: file.storage_policy,
                ec_policy_id: file.ec_policy_id,
                ns_quota: -1,
                ds_quota: -1,
                target: String::new(),
                child_ids: BTreeSet::new(),
                acls: Vec::new(),
                xattrs: Vec::new(),
                snapshottable: false,
                snapshots: Vec::new(),
                type_quotas: Vec::new(),
            },
        )
    }

    pub(crate) fn close_file(&mut self, file: NewFile) -> Result<(), HdfsError> {
        self.note_blocks(&file.blocks)?;
        let id = self.file_id(&file.path)?;
        if id != file.inode_id && file.inode_id != 0 {
            return Err(HdfsError::Protocol(format!(
                "{} closes inode {id} as {}",
                file.path, file.inode_id
            )));
        }
        self.unindex_uc_file(id);
        let node = self.node_mut(id)?;
        node.replication = file.replication;
        node.block_size = file.block_size;
        node.mtime = file.mtime;
        node.atime = file.atime;
        node.blocks = file.blocks;
        node.user = file.user;
        node.group = file.group;
        node.mode = file.mode;
        node.client_name = None;
        node.client_machine = None;
        self.forget_pending_truncate(id);
        // CloseOp does not carry a storage policy. FSEditLogLoader leaves the
        // policy from create or setStoragePolicy.
        Ok(())
    }

    pub(crate) fn append(
        &mut self,
        path: &str,
        client: &str,
        machine: &str,
    ) -> Result<(), HdfsError> {
        let id = self.file_id(path)?;
        let node = self.node_mut(id)?;
        node.client_name = Some(client.to_string());
        node.client_machine = Some(machine.to_string());
        self.index_uc_file(id);
        Ok(())
    }

    pub(crate) fn add_block(
        &mut self,
        path: &str,
        penultimate: Option<BlockMeta>,
        last: BlockMeta,
    ) -> Result<(), HdfsError> {
        if let Some(block) = &penultimate {
            self.note_block(block)?;
        }
        self.note_block(&last)?;
        let id = self.file_id(path)?;
        let node = self.node_mut(id)?;
        if let Some(previous) = penultimate {
            match node.blocks.last_mut() {
                Some(existing) if existing.id == previous.id => *existing = previous,
                _ => {
                    return Err(HdfsError::Protocol(format!(
                        "{path} addBlock penultimate block does not match the file"
                    )));
                }
            }
        }
        let last_id = last.id;
        if node.blocks.last().is_some_and(|block| block.id == last.id) {
            let existing = node.blocks.last_mut().expect("last block");
            *existing = last;
        } else {
            node.blocks.push(last);
        }
        if self.open_inodes.contains(&id) {
            self.uc_blocks.insert(last_id, id);
        }
        Ok(())
    }

    pub(crate) fn update_blocks(
        &mut self,
        path: &str,
        blocks: Vec<BlockMeta>,
    ) -> Result<(), HdfsError> {
        self.note_blocks(&blocks)?;
        let id = self.file_id(path)?;
        let was_open = self.open_inodes.contains(&id);
        if was_open {
            self.unindex_uc_file(id);
        }
        self.node_mut(id)?.blocks = blocks;
        if was_open {
            self.index_uc_file(id);
        }
        Ok(())
    }

    /// Record a replication edit. This does not copy or delete a replica.
    pub(crate) fn set_replication(
        &mut self,
        path: &str,
        replication: u32,
    ) -> Result<(), HdfsError> {
        if replication == 0 {
            return Err(HdfsError::Protocol(format!("{path} replication edit is 0")));
        }
        let id = self.file_id(path)?;
        self.node_mut(id)?.replication = replication;
        Ok(())
    }

    pub(crate) fn directory_not_empty(&self, path: &str) -> Result<bool, HdfsError> {
        let Some(id) = self.find(path)? else {
            return Ok(false);
        };
        let node = self.node(id)?;
        Ok(node.kind == Kind::Directory && !node.child_ids.is_empty())
    }

    pub(crate) fn delete(&mut self, path: &str, timestamp: u64) -> Result<(), HdfsError> {
        self.delete_returning_blocks(path, timestamp).map(|_| ())
    }

    pub(crate) fn delete_returning_blocks(
        &mut self,
        path: &str,
        timestamp: u64,
    ) -> Result<Vec<u64>, HdfsError> {
        if path == "/" {
            return Err(HdfsError::Protocol("refusing to delete /".into()));
        }
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        self.check_not_snapshottable_subtree(id, path)?;
        let parent = self.node(id)?.parent;
        let gone = self.unlink(id)?;
        if let Some(parent) = parent {
            self.touch(parent, timestamp)?;
        }
        Ok(gone)
    }

    /// Port of Hadoop 3.5.0 `FSDirRenameOp.unprotectedRenameTo` and `RenameOperation`.
    pub(crate) fn rename(
        &mut self,
        src: &str,
        dst: &str,
        timestamp: u64,
        overwrite: bool,
    ) -> Result<(), HdfsError> {
        if crate::snapshot::parse_snapshot_path(src).is_some() {
            return Err(crate::snapshot::snapshot_access_control_exception(format!(
                "Modification on a read-only snapshot is disallowed: {src}"
            )));
        }
        if crate::snapshot::parse_snapshot_path(dst).is_some() {
            return Err(crate::snapshot::snapshot_access_control_exception(format!(
                "Modification on a read-only snapshot is disallowed: {dst}"
            )));
        }
        if src == "/" || dst == "/" {
            return Err(HdfsError::Protocol("refusing to rename /".into()));
        }
        let id = self
            .find(src)?
            .ok_or_else(|| HdfsError::NotFound(src.to_string()))?;
        // FSDirRenameOp.validateRenameSource -> FSDirSnapshotOp.checkSnapshot
        let src_snapshottable_dirs = self.validate_rename_source(id)?;
        let (parent, name) = self.parent_of(dst)?;
        // FSDirRenameOp.validateNestSnapshot
        self.validate_nest_snapshot(src, parent, &src_snapshottable_dirs)?;
        // FSDirRenameOp -> EncryptionZoneManager.checkMoveValidity
        self.check_move_validity(src, dst)?;
        if let Some(dest) = self.find(dst)? {
            if !overwrite {
                return Err(HdfsError::AlreadyExists(dst.to_string()));
            }
            if dest == id {
                return Err(HdfsError::Protocol(format!("rename {src} onto itself")));
            }
            // Overwriting a directory with snapshots is forbidden; snapshottable dirs
            // without snapshots are allowed and dropped on unlink (FSDirRenameOp.java:416,477).
            self.check_no_snapshots_in_subtree(dest)?;
            self.unlink(dest)?;
        }
        let src_parent = self.node(id)?.parent;
        // FSDirRenameOp.RenameOperation: wrap in WithCount/WithName/DstReference when
        // src is in the latest snapshot of its snapshottable root or already a reference.
        let is_src_in_latest_snap = src_parent
            .and_then(|sp| self.latest_snapshot_of(sp))
            .is_some_and(|(_, snap)| snap.tree.values().any(|sn| sn.id == id));
        let needs_ref = is_src_in_latest_snap || self.dst_references.contains_key(&id);
        self.detach(id)?;
        let node = self.node_mut(id)?;
        node.parent = Some(parent);
        node.name = name;
        self.attach(parent, id)?;
        if needs_ref {
            let dst_snap_id = self
                .latest_snapshot_of(parent)
                .map(|(sid, _)| sid)
                .unwrap_or(SNAPSHOT_CURRENT_STATE_ID);
            self.dst_references.insert(id, dst_snap_id);
        }
        if let Some(src_parent) = src_parent {
            self.touch(src_parent, timestamp)?;
        }
        self.touch(parent, timestamp)
    }

    fn touch(&mut self, id: u64, mtime: u64) -> Result<(), HdfsError> {
        self.node_mut(id)?.mtime = mtime;
        Ok(())
    }

    pub(crate) fn set_permission(&mut self, path: &str, mode: u16) -> Result<(), HdfsError> {
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        self.node_mut(id)?.mode = mode;
        Ok(())
    }

    pub(crate) fn set_node_acls(
        &mut self,
        path: &str,
        acls: Vec<AclRecord>,
    ) -> Result<(), HdfsError> {
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        self.node_mut(id)?.acls = acls;
        Ok(())
    }

    pub(crate) fn set_acl(
        &mut self,
        path: &str,
        mode: u16,
        acls: Vec<AclRecord>,
    ) -> Result<(), HdfsError> {
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        let node = self.node_mut(id)?;
        node.mode = mode;
        node.acls = acls;
        Ok(())
    }

    pub(crate) fn apply_acl_edit(
        &mut self,
        path: &str,
        entries: &[AclRecord],
    ) -> Result<(), HdfsError> {
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        let node = self.node(id)?;
        let is_dir = node.kind == Kind::Directory;
        let (new_mode, feature) = crate::acl::apply_full_acl_edit(node.mode, entries, is_dir)?;
        let node = self.node_mut(id)?;
        node.mode = new_mode;
        node.acls = feature;
        Ok(())
    }

    pub(crate) fn set_xattr(
        &mut self,
        path: &str,
        xattr: &XAttrRecord,
        flag: u32,
        max_per_inode: usize,
        max_size: usize,
        allow_system: bool,
    ) -> Result<(), HdfsError> {
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        let node = self.node_mut(id)?;
        crate::xattr::apply_set_xattr(
            &mut node.xattrs,
            xattr,
            flag,
            max_per_inode,
            max_size,
            allow_system,
        )?;
        self.sync_encryption_zone_from_xattr(id, xattr)?;
        Ok(())
    }

    pub(crate) fn remove_xattr(
        &mut self,
        path: &str,
        namespace: u8,
        name: &str,
        allow_system: bool,
    ) -> Result<(), HdfsError> {
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        let node = self.node_mut(id)?;
        crate::xattr::apply_remove_xattr(&mut node.xattrs, namespace, name, allow_system)?;
        if namespace == crate::xattr::NS_RAW
            && name == crate::encryption::CRYPTO_XATTR_ENCRYPTION_ZONE_NAME
        {
            self.encryption_zones.remove(&id);
        }
        Ok(())
    }

    pub(crate) fn apply_set_xattrs_edit(
        &mut self,
        path: &str,
        xattrs: &[XAttrRecord],
    ) -> Result<(), HdfsError> {
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        let node = self.node_mut(id)?;
        for xattr in xattrs {
            if let Some(existing) = node
                .xattrs
                .iter_mut()
                .find(|e| e.namespace == xattr.namespace && e.name == xattr.name)
            {
                existing.value = xattr.value.clone();
            } else {
                node.xattrs.push(xattr.clone());
            }
        }
        // Sync encryption zone map on edit replay
        for xattr in xattrs {
            self.sync_encryption_zone_from_xattr(id, xattr)?;
        }
        Ok(())
    }

    pub(crate) fn children_of(&self, id: u64) -> Option<&BTreeMap<String, u64>> {
        self.children.get(&id)
    }

    #[must_use]
    pub(crate) fn is_block_in_snapshot(&self, block_id: u64) -> bool {
        if !self.has_snapshots() {
            return false;
        }
        self.nodes.values().any(|node| {
            node.snapshots.iter().any(|snap| {
                snap.tree
                    .values()
                    .any(|sn| sn.blocks.iter().any(|b| b.id == block_id))
            })
        })
    }

    #[must_use]
    pub(crate) fn is_inode_in_snapshot(&self, inode_id: u64) -> bool {
        if !self.has_snapshots() {
            return false;
        }
        self.nodes.values().any(|node| {
            node.snapshots
                .iter()
                .any(|snap| snap.tree.values().any(|sn| sn.id == inode_id))
        })
    }

    /// Port of Hadoop 3.5.0 `FSDirSnapshotOp.checkSnapshot`:
    /// rejects if `root_id` or any descendant has snapshots, and returns
    /// snapshottable directories in the subtree that have no snapshots yet.
    fn validate_rename_source(&self, root_id: u64) -> Result<Vec<u64>, HdfsError> {
        let mut snapshottable_no_snaps = Vec::new();
        let mut stack = vec![root_id];
        while let Some(id) = stack.pop() {
            if let Some(node) = self.nodes.get(&id) {
                if !node.snapshots.is_empty() {
                    let full_path = self.path_of(id).unwrap_or_else(|_| node.name.clone());
                    return Err(crate::snapshot::snapshot_exception(format!(
                        "The directory {full_path} cannot be deleted since {full_path} is snapshottable and already has snapshots"
                    )));
                }
                if node.snapshottable {
                    snapshottable_no_snaps.push(id);
                }
                if node.kind == Kind::Directory {
                    stack.extend(node.child_ids.iter().copied());
                }
            }
        }
        Ok(snapshottable_no_snaps)
    }

    /// Reject if `root_id` or any descendant has snapshots (used for rename overwrite dst).
    fn check_no_snapshots_in_subtree(&self, root_id: u64) -> Result<(), HdfsError> {
        let _ = self.validate_rename_source(root_id)?;
        Ok(())
    }

    /// Port of Hadoop 3.5.0 `FSDirRenameOp.validateNestSnapshot` and
    /// `SnapshotManager.isDescendantOfSnapshotRoot`.
    fn validate_nest_snapshot(
        &self,
        src_path: &str,
        dst_parent: u64,
        src_snapshottable_dirs: &[u64],
    ) -> Result<(), HdfsError> {
        if src_snapshottable_dirs.is_empty() {
            return Ok(());
        }
        // In Hadoop 3.5.0, root (`/`) carries a DirectorySnapshottableFeature by default
        // (`root.isSnapshottable() == true`), so `isDescendantOfSnapshotRoot(root)` is true
        // when `dst_parent == ROOT_INODE_ID`, while non-root dirs check `node.snapshottable`
        // up to (but not including) root unless root was explicitly allowed.
        let mut is_descendant = dst_parent == ROOT_INODE_ID;
        if !is_descendant {
            let mut cur = Some(dst_parent);
            while let Some(cid) = cur {
                if let Some(node) = self.nodes.get(&cid) {
                    if node.snapshottable {
                        is_descendant = true;
                        break;
                    }
                    cur = node.parent;
                } else {
                    break;
                }
            }
        }
        if is_descendant {
            let dst_parent_path = self.path_of(dst_parent).unwrap_or_else(|_| "/".to_string());
            return Err(crate::snapshot::snapshot_exception(format!(
                "Unable to rename because {src_path} has snapshottable descendant directories and {dst_parent_path} is a descent of a snapshottable directory, and HDFS does not support nested snapshottable directory."
            )));
        }
        Ok(())
    }

    /// Return the latest snapshot `(snapshot_id, &TakenSnapshot)` of the nearest
    /// snapshottable ancestor (including `dir_id` itself), if it has any snapshots.
    pub(crate) fn latest_snapshot_of(&self, dir_id: u64) -> Option<(u32, &TakenSnapshot)> {
        let mut cur = Some(dir_id);
        while let Some(cid) = cur {
            let node = self.nodes.get(&cid)?;
            if let Some(last) = node.snapshots.last() {
                return Some((last.id, last));
            }
            cur = node.parent;
        }
        None
    }

    #[must_use]
    pub(crate) fn has_snapshots(&self) -> bool {
        self.snapshot_counter > 0 && self.nodes.values().any(|n| !n.snapshots.is_empty())
    }

    pub(crate) fn check_not_snapshottable_subtree(
        &self,
        root_id: u64,
        path: &str,
    ) -> Result<(), HdfsError> {
        let mut stack = vec![root_id];
        while let Some(id) = stack.pop() {
            if let Some(node) = self.nodes.get(&id) {
                // Hadoop 3.5.0 FSDirSnapshotOp.checkSnapshot refuses the
                // delete only when a snapshottable directory has snapshots.
                // A snapshottable directory with no snapshots is deleted.
                if !node.snapshots.is_empty() {
                    return Err(crate::snapshot::snapshot_exception(format!(
                        "The directory {path} cannot be deleted since {} is snapshottable and already has snapshots",
                        self.path_of(id).unwrap_or_else(|_| path.to_string())
                    )));
                }
                if node.kind == Kind::Directory {
                    stack.extend(node.child_ids.iter().copied());
                }
            }
        }
        Ok(())
    }

    /// Return the subset of `block_ids` (already dropped from the live tree)
    /// that are not referenced by any snapshot. Fast path: O(1) when no snapshots exist.
    #[must_use]
    pub(crate) fn filter_unreferenced_blocks(&self, block_ids: &[u64]) -> Vec<u64> {
        if block_ids.is_empty() || !self.has_snapshots() {
            return block_ids.to_vec();
        }
        self.filter_blocks_not_in_live_or_snapshots(block_ids)
    }

    /// Return the subset of `block_ids` (e.g. from a deleted snapshot) that are
    /// no longer referenced by any live inode or any remaining snapshot.
    #[must_use]
    pub(crate) fn filter_blocks_not_in_live_or_snapshots(&self, block_ids: &[u64]) -> Vec<u64> {
        if block_ids.is_empty() {
            return Vec::new();
        }
        let mut referenced = std::collections::HashSet::new();
        for node in self.nodes.values() {
            for b in &node.blocks {
                referenced.insert(b.id);
            }
            for snap in &node.snapshots {
                for sn in snap.tree.values() {
                    for b in &sn.blocks {
                        referenced.insert(b.id);
                    }
                }
            }
        }
        for (id, node) in &self.snapshot_deleted {
            let named = self.nodes.values().any(|live| {
                live.snapshots
                    .iter()
                    .any(|snap| snap.tree.values().any(|sn| sn.id == *id))
            });
            if !named {
                continue;
            }
            for b in &node.blocks {
                referenced.insert(b.id);
            }
        }
        block_ids
            .iter()
            .copied()
            .filter(|id| !referenced.contains(id))
            .collect()
    }

    /// Collect all block IDs referenced by one snapshot before it is deleted.
    pub(crate) fn collect_snapshot_block_ids(
        &self,
        root: &str,
        name: &str,
    ) -> Result<Vec<u64>, HdfsError> {
        let id = self
            .find(root)?
            .ok_or_else(|| HdfsError::NotFound(root.to_string()))?;
        let node = self.node(id)?;
        let Some(snap) = node.snapshots.iter().find(|s| s.name == name) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for sn in snap.tree.values() {
            for b in &sn.blocks {
                out.push(b.id);
            }
            if let Some(deleted) = self.snapshot_deleted.get(&sn.id) {
                for b in &deleted.blocks {
                    out.push(b.id);
                }
            }
        }
        Ok(out)
    }

    pub(crate) fn snapshottable_dirs(&self) -> Vec<(String, &Node)> {
        let mut out = Vec::new();
        for (&id, node) in &self.nodes {
            if node.snapshottable {
                if let Ok(path) = self.path_of(id) {
                    out.push((path, node));
                }
            }
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    fn path_of(&self, id: u64) -> Result<String, HdfsError> {
        if id == ROOT_INODE_ID {
            return Ok("/".to_string());
        }
        let mut parts = Vec::new();
        let mut cur = id;
        let mut guard = 0usize;
        while cur != ROOT_INODE_ID {
            guard += 1;
            if guard > MAX_DEPTH {
                return Err(HdfsError::Protocol("namespace parent cycle".into()));
            }
            let node = self.node(cur)?;
            parts.push(node.name.clone());
            cur = node
                .parent
                .ok_or_else(|| HdfsError::Protocol(format!("inode {cur} has no parent")))?;
        }
        parts.reverse();
        Ok(format!("/{}", parts.join("/")))
    }

    pub(crate) fn allow_snapshot(&mut self, root: &str) -> Result<(), HdfsError> {
        let id = self
            .find(root)?
            .ok_or_else(|| HdfsError::NotFound(root.to_string()))?;
        let node = self.node_mut(id)?;
        if node.kind != Kind::Directory {
            return Err(crate::snapshot::snapshot_exception(format!(
                "Directory does not exist: {root}"
            )));
        }
        node.snapshottable = true;
        Ok(())
    }

    pub(crate) fn disallow_snapshot(&mut self, root: &str) -> Result<(), HdfsError> {
        let id = self
            .find(root)?
            .ok_or_else(|| HdfsError::NotFound(root.to_string()))?;
        let node = self.node_mut(id)?;
        if node.kind != Kind::Directory {
            return Err(crate::snapshot::snapshot_exception(format!(
                "Directory does not exist: {root}"
            )));
        }
        if !node.snapshots.is_empty() {
            return Err(crate::snapshot::snapshot_exception(format!(
                "The directory {root} cannot be deleted since {root} is snapshottable and already has snapshots"
            )));
        }
        node.snapshottable = false;
        Ok(())
    }

    pub(crate) fn create_snapshot(
        &mut self,
        root: &str,
        name: &str,
        mtime: u64,
    ) -> Result<String, HdfsError> {
        if name.is_empty()
            || name.contains('/')
            || name == "."
            || name == ".."
            || name == ".snapshot"
        {
            return Err(crate::snapshot::snapshot_exception(format!(
                "Invalid snapshot name: {name}"
            )));
        }
        let id = self
            .find(root)?
            .ok_or_else(|| HdfsError::NotFound(root.to_string()))?;
        let node = self.node(id)?;
        if node.kind != Kind::Directory || !node.snapshottable {
            return Err(crate::snapshot::snapshot_exception(format!(
                "Directory is not a snapshottable directory: {root}"
            )));
        }
        if node.snapshots.iter().any(|s| s.name == name) {
            return Err(crate::snapshot::snapshot_exception(format!(
                "Snapshot {name} already exists under {root}"
            )));
        }
        let tree = crate::snapshot::capture_subtree(self, id)?;
        let snap_id = self.snapshot_counter;
        self.snapshot_counter = self.snapshot_counter.saturating_add(1);
        let children = u32::try_from(
            self.children
                .get(&id)
                .map_or(0, std::collections::BTreeMap::len),
        )
        .unwrap_or(u32::MAX);
        let node = self.node_mut(id)?;
        node.snapshots.push(TakenSnapshot {
            id: snap_id,
            name: name.to_string(),
            mtime,
            mode: node.mode,
            user: node.user.clone(),
            group: node.group.clone(),
            ns_quota: node.ns_quota,
            ds_quota: node.ds_quota,
            children,
            storage_policy: node.storage_policy,
            acls: node.acls.clone(),
            xattrs: node.xattrs.clone(),
            tree,
        });
        let snap_path = if root == "/" {
            format!("/.snapshot/{name}")
        } else {
            format!("{root}/.snapshot/{name}")
        };
        Ok(snap_path)
    }

    pub(crate) fn delete_snapshot(&mut self, root: &str, name: &str) -> Result<(), HdfsError> {
        let id = self
            .find(root)?
            .ok_or_else(|| HdfsError::NotFound(root.to_string()))?;
        let node = self.node_mut(id)?;
        if !node.snapshottable {
            return Err(crate::snapshot::snapshot_exception(format!(
                "Directory is not a snapshottable directory: {root}"
            )));
        }
        let Some(pos) = node.snapshots.iter().position(|s| s.name == name) else {
            return Err(crate::snapshot::snapshot_exception(format!(
                "Cannot delete snapshot {name} from path {root}: the snapshot does not exist."
            )));
        };
        node.snapshots.remove(pos);
        if !self.dst_references.is_empty() {
            let stale: Vec<u64> = self
                .dst_references
                .keys()
                .copied()
                .filter(|&ref_id| !self.is_inode_in_snapshot(ref_id))
                .collect();
            for ref_id in stale {
                self.dst_references.remove(&ref_id);
            }
        }
        if !self.snapshot_deleted.is_empty() {
            let named: std::collections::HashSet<u64> = self
                .nodes
                .values()
                .flat_map(|n| n.snapshots.iter())
                .flat_map(|snap| snap.tree.values().map(|sn| sn.id))
                .collect();
            let mut keep_ids = named.clone();
            let mut queue: Vec<u64> = named.iter().copied().collect();
            while let Some(cur) = queue.pop() {
                if let Some(del) = self.snapshot_deleted.get(&cur) {
                    for &cid in &del.child_ids {
                        if keep_ids.insert(cid) {
                            queue.push(cid);
                        }
                    }
                }
            }
            self.snapshot_deleted.retain(|id, _| keep_ids.contains(id));
            let file_ids: Vec<u64> = self
                .snapshot_deleted
                .iter()
                .filter(|(_, n)| n.kind == Kind::File)
                .map(|(&id, _)| id)
                .collect();
            for fid in file_ids {
                if let Some(mut saved) = self.snapshot_deleted.remove(&fid) {
                    self.truncate_deleted_snapshot_file(&mut saved);
                    self.snapshot_deleted.insert(fid, saved);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn rename_snapshot(
        &mut self,
        root: &str,
        old_name: &str,
        new_name: &str,
    ) -> Result<(), HdfsError> {
        if new_name.is_empty()
            || new_name.contains('/')
            || new_name == "."
            || new_name == ".."
            || new_name == ".snapshot"
        {
            return Err(crate::snapshot::snapshot_exception(format!(
                "Invalid snapshot name: {new_name}"
            )));
        }
        let id = self
            .find(root)?
            .ok_or_else(|| HdfsError::NotFound(root.to_string()))?;
        let node = self.node_mut(id)?;
        if !node.snapshottable {
            return Err(crate::snapshot::snapshot_exception(format!(
                "Directory is not a snapshottable directory: {root}"
            )));
        }
        if node.snapshots.iter().any(|s| s.name == new_name) {
            return Err(crate::snapshot::snapshot_exception(format!(
                "The snapshot {new_name} already exists for directory {root}"
            )));
        }
        let Some(snap) = node.snapshots.iter_mut().find(|s| s.name == old_name) else {
            return Err(crate::snapshot::snapshot_exception(format!(
                "The snapshot {old_name} does not exist for directory {root}"
            )));
        };
        snap.name = new_name.to_string();
        Ok(())
    }

    pub(crate) fn apply_remove_xattrs_edit(
        &mut self,
        path: &str,
        xattrs: &[XAttrRecord],
    ) -> Result<(), HdfsError> {
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        let node = self.node_mut(id)?;
        for xattr in xattrs {
            node.xattrs
                .retain(|e| !(e.namespace == xattr.namespace && e.name == xattr.name));
        }
        Ok(())
    }

    pub(crate) fn set_owner(
        &mut self,
        path: &str,
        user: Option<&str>,
        group: Option<&str>,
    ) -> Result<(), HdfsError> {
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        let node = self.node_mut(id)?;
        if let Some(user) = user {
            node.user = user.to_string();
        }
        if let Some(group) = group {
            node.group = group.to_string();
        }
        Ok(())
    }

    pub(crate) fn set_times(
        &mut self,
        path: &str,
        mtime: i64,
        atime: i64,
    ) -> Result<(), HdfsError> {
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        let node = self.node_mut(id)?;
        if mtime >= 0 {
            node.mtime = mtime as u64;
        } else if mtime != -1 {
            return Err(HdfsError::Protocol(format!("{path} mtime is {mtime}")));
        }
        if atime >= 0 {
            node.atime = atime as u64;
        } else if atime != -1 {
            return Err(HdfsError::Protocol(format!("{path} atime is {atime}")));
        }
        Ok(())
    }

    pub(crate) fn set_genstamp_v1(&mut self, stamp: u64) {
        self.genstamp_v1 = self.genstamp_v1.max(stamp);
    }

    pub(crate) fn set_genstamp_v2(&mut self, stamp: u64) {
        self.genstamp_v2 = self.genstamp_v2.max(stamp);
    }

    pub(crate) fn alloc_inode(&mut self) -> u64 {
        self.last_inode_id += 1;
        self.last_inode_id
    }

    /// Next contiguous block id and generation stamp. Does not change
    /// `dfs.replication`.
    pub(crate) fn alloc_block(&mut self) -> BlockMeta {
        self.last_block_id += 1;
        self.genstamp_v2 += 1;
        BlockMeta {
            id: self.last_block_id,
            num_bytes: 0,
            gen_stamp: self.genstamp_v2,
        }
    }

    pub(crate) fn clear_pending_truncate(&mut self, id: u64) {
        self.forget_pending_truncate(id);
    }

    pub(crate) fn update_pending_truncate_stamp(&mut self, id: u64, new_stamp: u64) {
        if let Some(entry) = self.pending_truncates.get_mut(&id) {
            entry.truncate_block.gen_stamp = new_stamp;
        }
    }

    pub(crate) fn next_block_id(&mut self) -> u64 {
        self.last_block_id += 1;
        self.last_block_id
    }

    pub(crate) fn next_stamp(&mut self) -> u64 {
        self.genstamp_v2 += 1;
        self.genstamp_v2
    }

    pub(crate) fn list_names(&self, path: &str) -> Result<Vec<String>, HdfsError> {
        Ok(self
            .list_children(path)?
            .into_iter()
            .map(|(_, name)| name)
            .collect())
    }

    /// Sorted `(local name -> child inode id)` map for a directory, or
    /// `None` when the directory has no children.
    pub(crate) fn list_dir_entries(
        &self,
        path: &str,
    ) -> Result<Option<&BTreeMap<String, u64>>, HdfsError> {
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        let node = self.node(id)?;
        if node.kind != Kind::Directory {
            return Err(HdfsError::NotADirectory(path.to_string()));
        }
        Ok(self.children.get(&id))
    }

    /// Directory children as `(inode, local name)`, sorted by name.
    pub(crate) fn list_children(&self, path: &str) -> Result<Vec<(u64, String)>, HdfsError> {
        let Some(entries) = self.list_dir_entries(path)? else {
            return Ok(Vec::new());
        };
        let mut children = Vec::with_capacity(entries.len());
        for (name, &child) in entries {
            children.push((child, name.clone()));
        }
        Ok(children)
    }

    /// Block ids owned by `path` and, for a directory, every descendant.
    pub(crate) fn collect_block_ids(&self, path: &str) -> Result<Vec<u64>, HdfsError> {
        let Some(id) = self.find(path)? else {
            return Ok(Vec::new());
        };
        let mut ids = Vec::new();
        let mut stack = vec![id];
        let mut guard = 0usize;
        let limit = self.nodes.len().saturating_add(1);
        while let Some(current) = stack.pop() {
            guard += 1;
            if guard > limit {
                return Err(HdfsError::Protocol("inode tree has a cycle".into()));
            }
            let node = self.node(current)?;
            ids.extend(node.blocks.iter().map(|block| block.id));
            stack.extend(node.child_ids.iter().copied());
        }
        Ok(ids)
    }

    pub(crate) fn lookup(&self, path: &str) -> Result<Option<u64>, HdfsError> {
        self.find(path)
    }

    pub(crate) fn file_count(&self) -> u64 {
        self.nodes
            .values()
            .filter(|node| node.kind == Kind::File)
            .count() as u64
    }

    pub(crate) fn block_count(&self) -> u64 {
        self.nodes
            .values()
            .map(|node| node.blocks.len() as u64)
            .sum()
    }

    pub(crate) fn file_id_of(&self, path: &str) -> Result<u64, HdfsError> {
        self.file_id(path)
    }

    pub(crate) fn node_mut_of(&mut self, id: u64) -> Result<&mut Node, HdfsError> {
        self.node_mut(id)
    }

    pub(crate) fn allocate_block_id(&mut self, id: u64) -> Result<(), HdfsError> {
        if id >= INITIAL_STRIPED_BLOCK_ID {
            let group_id = hdfs_ec::block_group_id(id);
            self.last_striped_block_id = self.last_striped_block_id.max(group_id);
        } else {
            self.last_block_id = self.last_block_id.max(id);
        }
        Ok(())
    }

    pub(crate) fn next_striped_block_group_id(&mut self) -> u64 {
        let next = self
            .last_striped_block_id
            .wrapping_add(hdfs_ec::MAX_BLOCKS_IN_GROUP)
            & !hdfs_ec::BLOCK_GROUP_INDEX_MASK;
        self.last_striped_block_id = next;
        next
    }

    pub(crate) fn effective_ec_policy_for_path(
        &self,
        path: &str,
    ) -> Result<Option<ErasureCodingPolicyProto>, HdfsError> {
        let Some(id) = self.lookup(path)? else {
            return Err(HdfsError::Remote {
                class: "java.io.FileNotFoundException".into(),
                message: format!("File does not exist: {path}"),
            });
        };
        let node = self.node(id)?;
        if node.kind == Kind::File {
            if node.ec_policy_id == 0 {
                return Ok(None);
            }
            return Ok(crate::erasure_coding::get_by_id(self, node.ec_policy_id));
        }
        if node.kind == Kind::Symlink {
            return Ok(None);
        }
        // Walk from directory up to root looking for system.hdfs.erasurecoding.policy xattr
        let mut cur = Some(id);
        while let Some(nid) = cur {
            let n = self.node(nid)?;
            if let Some(x) = n
                .xattrs
                .iter()
                .find(|x| crate::erasure_coding::is_ec_xattr(x))
            {
                if let Some(name) = crate::erasure_coding::decode_policy_xattr(&x.value) {
                    if name.eq_ignore_ascii_case(hdfs_ec::REPLICATION_POLICY_NAME) {
                        return Ok(None);
                    }
                    return Ok(crate::erasure_coding::get_by_name(self, &name));
                }
            }
            cur = n.parent;
        }
        Ok(None)
    }

    pub(crate) fn apply_add_ec_policy(
        &mut self,
        policy: ErasureCodingPolicyProto,
    ) -> Result<ErasureCodingPolicyProto, HdfsError> {
        crate::erasure_coding::ensure_initialized(self);
        let validated = crate::erasure_coding::validate_new_policy(self, &policy)
            .map_err(crate::erasure_coding::io_error)?;
        self.erasure_policies.push(validated.clone());
        Ok(validated)
    }

    pub(crate) fn apply_enable_ec_policy(&mut self, name: &str) -> Result<bool, HdfsError> {
        crate::erasure_coding::ensure_initialized(self);
        if name == "RS-6-3-1024k" {
            self.ec_default_overlay = false;
        }
        if name.eq_ignore_ascii_case(hdfs_ec::REPLICATION_POLICY_NAME) {
            return Ok(false);
        }
        let Some(p) = self
            .erasure_policies
            .iter_mut()
            .find(|p| p.name.as_deref() == Some(name))
        else {
            return Err(crate::erasure_coding::invalid_policy_error(format!(
                "The policy name {name} does not exist"
            )));
        };
        let state_enabled =
            hdfs_proto::vendor::hadoop::hdfs::ErasureCodingPolicyState::Enabled as i32;
        let state_removed =
            hdfs_proto::vendor::hadoop::hdfs::ErasureCodingPolicyState::Removed as i32;
        if p.state == Some(state_removed) {
            return Err(crate::erasure_coding::io_error(format!(
                "The policy {name} is removed and cannot be enabled"
            )));
        }
        let changed = p.state != Some(state_enabled);
        p.state = Some(state_enabled);
        Ok(changed)
    }

    pub(crate) fn apply_disable_ec_policy(&mut self, name: &str) -> Result<bool, HdfsError> {
        crate::erasure_coding::ensure_initialized(self);
        if name == "RS-6-3-1024k" {
            self.ec_default_overlay = false;
        }
        if name.eq_ignore_ascii_case(hdfs_ec::REPLICATION_POLICY_NAME) {
            return Err(crate::erasure_coding::io_error(
                "REPLICATION policy cannot be disabled",
            ));
        }
        let Some(p) = self
            .erasure_policies
            .iter_mut()
            .find(|p| p.name.as_deref() == Some(name))
        else {
            return Err(crate::erasure_coding::invalid_policy_error(format!(
                "The policy name {name} does not exist"
            )));
        };
        let state_disabled =
            hdfs_proto::vendor::hadoop::hdfs::ErasureCodingPolicyState::Disabled as i32;
        let state_removed =
            hdfs_proto::vendor::hadoop::hdfs::ErasureCodingPolicyState::Removed as i32;
        if p.state == Some(state_removed) {
            return Err(crate::erasure_coding::io_error(format!(
                "The policy {name} is removed and cannot be disabled"
            )));
        }
        let changed = p.state != Some(state_disabled);
        p.state = Some(state_disabled);
        Ok(changed)
    }

    pub(crate) fn apply_remove_ec_policy(&mut self, name: &str) -> Result<(), HdfsError> {
        crate::erasure_coding::ensure_initialized(self);
        let Some(p) = self
            .erasure_policies
            .iter_mut()
            .find(|p| p.name.as_deref() == Some(name))
        else {
            return Err(crate::erasure_coding::io_error(format!(
                "The policy name {name} does not exist"
            )));
        };
        if p.id < u32::from(hdfs_ec::USER_DEFINED_POLICY_START_ID) {
            return Err(crate::erasure_coding::io_error(format!(
                "System erasure coding policy {name} cannot be removed"
            )));
        }
        let state_removed =
            hdfs_proto::vendor::hadoop::hdfs::ErasureCodingPolicyState::Removed as i32;
        p.state = Some(state_removed);
        Ok(())
    }

    pub(crate) fn set_quota(
        &mut self,
        path: &str,
        ns_quota: i64,
        ds_quota: i64,
    ) -> Result<(), HdfsError> {
        let id = self.directory_id(path)?;
        let node = self.node_mut(id)?;
        node.ns_quota = ns_quota;
        node.ds_quota = ds_quota;
        Ok(())
    }

    /// Namespace names and replicated bytes under `id`, including a directory itself.
    pub(crate) fn quota_counts(&self, id: u64) -> Result<QuotaCounts, HdfsError> {
        #[cfg(test)]
        QUOTA_COUNTS_CALLS.with(|calls| calls.set(calls.get().saturating_add(1)));
        let node = self.node(id)?;
        match node.kind {
            Kind::Directory => {
                let mut counts = QuotaCounts { ns: 1, ss: 0 };
                for &child in &node.child_ids {
                    counts = counts.saturating_add(self.quota_counts(child)?);
                }
                Ok(counts)
            }
            Kind::File => {
                let length: u64 = node.blocks.iter().map(|block| block.num_bytes).sum();
                let ss = length.saturating_mul(u64::from(node.replication));
                Ok(QuotaCounts {
                    ns: 1,
                    ss: i64::try_from(ss).unwrap_or(i64::MAX),
                })
            }
            Kind::Symlink => Ok(QuotaCounts { ns: 1, ss: 0 }),
        }
    }

    /// True when Hadoop would keep a `DirectoryWithQuotaFeature` on this inode.
    pub(crate) fn quota_is_set(&self, id: u64) -> Result<bool, HdfsError> {
        let node = self.node(id)?;
        Ok(node.kind == Kind::Directory
            && (quota::is_finite(node.ns_quota)
                || quota::is_finite(node.ds_quota)
                || node
                    .type_quotas
                    .iter()
                    .any(|(_, quota)| quota::is_finite(*quota))))
    }

    /// True when `dir_id` or an ancestor before `stop_at` has a finite quota.
    pub(crate) fn ancestor_has_finite_quota(
        &self,
        dir_id: u64,
        stop_at: Option<u64>,
    ) -> Result<bool, HdfsError> {
        let mut current = Some(dir_id);
        let mut guard = 0usize;
        while let Some(id) = current {
            guard += 1;
            if guard > MAX_DEPTH {
                return Err(HdfsError::Protocol(
                    "quota walk is deeper than the namespace limit".into(),
                ));
            }
            if stop_at == Some(id) {
                return Ok(false);
            }
            let node = self.node(id)?;
            if node.kind == Kind::Directory
                && (quota::is_finite(node.ns_quota) || quota::is_finite(node.ds_quota))
            {
                return Ok(true);
            }
            current = node.parent;
        }
        Ok(false)
    }

    /// Walk `dir_id` and its ancestors, stopping before `stop_at`.
    pub(crate) fn verify_quota(
        &self,
        dir_id: u64,
        delta: QuotaCounts,
        stop_at: Option<u64>,
    ) -> Result<(), HdfsError> {
        if delta.ns <= 0 && delta.ss <= 0 {
            return Ok(());
        }
        let mut current = Some(dir_id);
        let mut guard = 0usize;
        while let Some(id) = current {
            guard += 1;
            if guard > MAX_DEPTH {
                return Err(HdfsError::Protocol(
                    "quota walk is deeper than the namespace limit".into(),
                ));
            }
            if stop_at == Some(id) {
                return Ok(());
            }
            let node = self.node(id)?;
            let check_ns = delta.ns > 0 && quota::is_finite(node.ns_quota);
            let check_ds = delta.ss > 0 && quota::is_finite(node.ds_quota);
            if node.kind == Kind::Directory && (check_ns || check_ds) {
                let usage = self.quota_counts(id)?;
                let path = self.full_path(id)?;
                if quota::is_violated(node.ns_quota, usage.ns, delta.ns) {
                    return Err(quota::ns_exceeded(
                        &path,
                        node.ns_quota,
                        usage.ns.saturating_add(delta.ns),
                    ));
                }
                if quota::is_violated(node.ds_quota, usage.ss, delta.ss) {
                    return Err(quota::ds_exceeded(
                        &path,
                        node.ds_quota,
                        usage.ss.saturating_add(delta.ss),
                    ));
                }
            }
            current = node.parent;
        }
        Ok(())
    }

    pub(crate) fn parent_id(&self, id: u64) -> Result<Option<u64>, HdfsError> {
        Ok(self.node(id)?.parent)
    }

    pub(crate) fn common_ancestor(&self, left: u64, right: u64) -> Result<u64, HdfsError> {
        let mut seen = std::collections::BTreeSet::new();
        let mut current = Some(left);
        let mut guard = 0usize;
        while let Some(id) = current {
            guard += 1;
            if guard > MAX_DEPTH {
                return Err(HdfsError::Protocol(
                    "ancestor walk is deeper than the namespace limit".into(),
                ));
            }
            seen.insert(id);
            current = self.node(id)?.parent;
        }
        current = Some(right);
        guard = 0;
        while let Some(id) = current {
            guard += 1;
            if guard > MAX_DEPTH {
                return Err(HdfsError::Protocol(
                    "ancestor walk is deeper than the namespace limit".into(),
                ));
            }
            if seen.contains(&id) {
                return Ok(id);
            }
            current = self.node(id)?.parent;
        }
        Ok(ROOT_INODE_ID)
    }

    pub(crate) fn directory_id_of(&self, path: &str) -> Result<u64, HdfsError> {
        self.directory_id(path)
    }

    pub(crate) fn parent_path_id(&self, path: &str) -> Result<u64, HdfsError> {
        let (parent, _) = self.parent_of(path)?;
        Ok(parent)
    }

    pub(crate) fn set_ns_quota(&mut self, path: &str, ns_quota: i64) -> Result<(), HdfsError> {
        let id = self.directory_id(path)?;
        self.node_mut(id)?.ns_quota = ns_quota;
        Ok(())
    }

    pub(crate) fn clear_ns_quota(&mut self, path: &str) -> Result<(), HdfsError> {
        self.set_ns_quota(path, -1)
    }

    pub(crate) fn symlink(&mut self, link: Symlink) -> Result<(), HdfsError> {
        self.require_owner(&link.user, &link.group)?;
        if self.find(&link.path)?.is_some() {
            return Err(HdfsError::AlreadyExists(link.path));
        }
        let (parent, name) = self.parent_of(&link.path)?;
        self.touch(parent, link.mtime)?;
        self.note_inode(link.inode_id)?;
        self.insert(
            parent,
            Node {
                id: link.inode_id,
                parent: Some(parent),
                name,
                kind: Kind::Symlink,
                user: link.user,
                group: link.group,
                mode: link.mode,
                mtime: link.mtime,
                atime: link.atime,
                replication: 0,
                block_size: 0,
                blocks: Vec::new(),
                client_name: None,
                client_machine: None,
                storage_policy: 0,
                ec_policy_id: 0,
                ns_quota: -1,
                ds_quota: -1,
                target: link.target,
                child_ids: BTreeSet::new(),
                acls: Vec::new(),
                xattrs: Vec::new(),
                snapshottable: false,
                snapshots: Vec::new(),
                type_quotas: Vec::new(),
            },
        )
    }

    pub(crate) fn concat(
        &mut self,
        target: &str,
        sources: &[String],
        timestamp: u64,
    ) -> Result<(), HdfsError> {
        let target_id = self.file_id(target)?;
        let mut extra = Vec::new();
        let mut source_ids = Vec::new();
        for source in sources {
            let id = self.file_id(source)?;
            if id == target_id {
                return Err(HdfsError::Protocol(format!("concat {source} onto itself")));
            }
            extra.extend(self.node(id)?.blocks.clone());
            source_ids.push(id);
        }
        self.note_blocks(&extra)?;
        let parent = self.node(target_id)?.parent;
        self.node_mut(target_id)?.blocks.extend(extra);
        for id in source_ids {
            self.unlink(id)?;
        }
        // FSDirConcatOp.unprotectedConcat sets both clocks to the edit timestamp.
        self.node_mut(target_id)?.mtime = timestamp;
        if let Some(parent) = parent {
            self.touch(parent, timestamp)?;
        }
        Ok(())
    }

    /// Replay `OP_TRUNCATE` the way `FSDirTruncateOp` does.
    ///
    /// A cut on a block boundary drops whole blocks and leaves the file
    /// closed. A cut through a block keeps that block's id, generation stamp,
    /// and length, and opens a lease. Java leaves the old length on the inode
    /// and puts the new length only on the recovery block, which is not the
    /// block stored in the fsimage. Installing the shorter length here would
    /// restore a smaller file than Java does before recovery finishes. A new
    /// block id is copy-on-truncate and is refused so the checkpoint is not
    /// published.
    /// Drop a pending truncate, remembering the snapshot-held old block's
    /// current length and generation stamp (Hadoop's shared BlockInfo).
    pub(crate) fn forget_pending_truncate(&mut self, id: u64) {
        if let Some(entry) = self.pending_truncates.remove(&id) {
            if entry.old_block.id != entry.truncate_block.id {
                self.image_block_meta
                    .insert(entry.old_block.id, entry.old_block);
            }
        }
    }

    pub(crate) fn truncate(
        &mut self,
        path: &str,
        new_length: u64,
        mtime: u64,
        client: &str,
        machine: &str,
        recovery: Option<BlockMeta>,
    ) -> Result<(), HdfsError> {
        let id = self.file_id(path)?;
        let blocks = self.node(id)?.blocks.clone();
        let mut kept = Vec::new();
        let mut seen = 0u64;
        let mut partial: Option<BlockMeta> = None;
        for block in blocks {
            if seen == new_length {
                break;
            }
            let next = seen
                .checked_add(block.num_bytes)
                .ok_or_else(|| HdfsError::Protocol(format!("{path} length overflows")))?;
            if next <= new_length {
                seen = next;
                kept.push(block);
            } else {
                partial = Some(block);
                break;
            }
        }
        if seen < new_length && partial.is_none() {
            return Err(HdfsError::Protocol(format!(
                "{path} is shorter than truncate length {new_length}"
            )));
        }
        let node = self.node_mut(id)?;
        node.mtime = mtime;
        if partial.is_none() {
            if recovery.is_some() {
                return Err(HdfsError::Protocol(format!(
                    "{path} truncate is on a block boundary but names a recovery block"
                )));
            }
            node.blocks = kept;
            node.client_name = None;
            node.client_machine = None;
            self.forget_pending_truncate(id);
            self.unindex_uc_file(id);
            return Ok(());
        }
        let Some(recovery) = recovery else {
            return Err(HdfsError::Protocol(format!(
                "{path} truncate needs recovery and has no descriptor"
            )));
        };
        let old = partial.expect("partial block");
        self.genstamp_v2 = self.genstamp_v2.max(recovery.gen_stamp);
        if recovery.id != old.id {
            // Copy-on-truncate (snapshot preserves `old`): live inode moves
            // to the newly allocated recovery block id.
            self.last_block_id = self.last_block_id.max(recovery.id);
            kept.push(recovery.clone());
        } else {
            // `recovery.num_bytes` is the length Java stores on the recovery
            // block, not on this inode block.
            kept.push(old.clone());
        }
        self.pending_truncates.insert(
            id,
            PendingTruncate {
                old_block: old,
                truncate_block: recovery,
            },
        );
        self.unindex_uc_file(id);
        let node = self.node_mut(id)?;
        node.blocks = kept;
        node.client_name = Some(client.to_string());
        node.client_machine = Some(machine.to_string());
        self.index_uc_file(id);
        Ok(())
    }

    pub(crate) fn reassign_lease(
        &mut self,
        path: &str,
        lease_holder: &str,
        new_holder: &str,
    ) -> Result<(), HdfsError> {
        let id = self.file_id(path)?;
        let current = self.node(id)?.client_name.clone();
        let Some(current) = current else {
            return Err(HdfsError::Protocol(format!(
                "{path} reassign lease needs a file under construction"
            )));
        };
        if current != lease_holder {
            return Err(HdfsError::Protocol(format!(
                "{path} lease is held by {current}"
            )));
        }
        self.node_mut(id)?.client_name = Some(new_holder.to_string());
        self.index_uc_file(id);
        Ok(())
    }

    pub(crate) fn set_quota_by_storage_type(
        &mut self,
        path: &str,
        storage_type: u32,
        ds_quota: i64,
    ) -> Result<(), HdfsError> {
        let id = self.directory_id(path)?;
        let quotas = &mut self.node_mut(id)?.type_quotas;
        if let Some(slot) = quotas.iter_mut().find(|(kind, _)| *kind == storage_type) {
            slot.1 = ds_quota;
        } else {
            quotas.push((storage_type, ds_quota));
        }
        Ok(())
    }

    pub(crate) fn start_rolling_upgrade(&mut self, time: u64) {
        self.rolling_upgrade_start = Some(time);
    }

    pub(crate) fn finalize_rolling_upgrade(&mut self, time: u64) {
        if self.rolling_upgrade_start.is_some() {
            self.rolling_upgrade_start = None;
        }
        self.rolling_upgrade_finalize = Some(time);
    }

    pub(crate) fn add_cache_pool(&mut self, pool: CachePool) -> Result<(), HdfsError> {
        if self.cache_pools.contains_key(&pool.name) {
            return Err(HdfsError::AlreadyExists(pool.name));
        }
        let mut pool = pool;
        // CachePool substitutes this when the edit omits the expiry.
        // CachePoolInfo.DEFAULT_MAX_RELATIVE_EXPIRY / Expiration.MAX_RELATIVE_EXPIRY_MS.
        if pool.max_relative_expiry_ms.is_none() {
            pool.max_relative_expiry_ms = Some(RELATIVE_EXPIRY_NEVER);
        }
        self.cache_pools.insert(pool.name.clone(), pool);
        Ok(())
    }

    pub(crate) fn modify_cache_pool(&mut self, pool: CachePool) -> Result<(), HdfsError> {
        let current = self
            .cache_pools
            .get_mut(&pool.name)
            .ok_or_else(|| HdfsError::NotFound(pool.name.clone()))?;
        if let Some(owner) = pool.owner {
            current.owner = Some(owner);
        }
        if let Some(group) = pool.group {
            current.group = Some(group);
        }
        if let Some(mode) = pool.mode {
            current.mode = Some(mode);
        }
        if let Some(limit) = pool.limit {
            current.limit = Some(limit);
        }
        if let Some(expiry) = pool.max_relative_expiry_ms {
            current.max_relative_expiry_ms = Some(expiry);
        }
        if let Some(replication) = pool.default_replication {
            current.default_replication = Some(replication);
        }
        Ok(())
    }

    pub(crate) fn remove_cache_pool(&mut self, name: &str) -> Result<(), HdfsError> {
        self.cache_pools
            .remove(name)
            .ok_or_else(|| HdfsError::NotFound(name.to_string()))?;
        // CacheManager.removeCachePool drops every directive in the pool.
        // The edit log records only this one op.
        self.cache_directives
            .retain(|_, directive| directive.pool.as_deref() != Some(name));
        Ok(())
    }

    pub(crate) fn add_cache_directive(
        &mut self,
        directive: CacheDirective,
    ) -> Result<(), HdfsError> {
        if self.cache_directives.contains_key(&directive.id) {
            return Err(HdfsError::AlreadyExists(directive.id.to_string()));
        }
        if directive.id >= 0 {
            let next = u64::try_from(directive.id)
                .unwrap_or(u64::MAX)
                .saturating_add(1);
            if self.next_directive_id < next {
                self.next_directive_id = next;
            }
        }
        self.cache_directives.insert(directive.id, directive);
        Ok(())
    }

    pub(crate) fn modify_cache_directive(
        &mut self,
        directive: CacheDirective,
    ) -> Result<(), HdfsError> {
        let current = self
            .cache_directives
            .get_mut(&directive.id)
            .ok_or_else(|| HdfsError::NotFound(directive.id.to_string()))?;
        if let Some(path) = directive.path {
            current.path = Some(path);
        }
        if let Some(replication) = directive.replication {
            current.replication = Some(replication);
        }
        if let Some(pool) = directive.pool {
            current.pool = Some(pool);
        }
        if let Some(expiration) = directive.expiration {
            current.expiration = Some(expiration);
        }
        Ok(())
    }

    pub(crate) fn remove_cache_directive(&mut self, id: i64) -> Result<(), HdfsError> {
        self.cache_directives
            .remove(&id)
            .ok_or_else(|| HdfsError::NotFound(id.to_string()))?;
        Ok(())
    }

    /// Exact port of `INode.getStoragePolicyID()`: returns the node's local
    /// storage policy ID if specified (non-zero), otherwise walks up the parent
    /// chain until a non-zero policy is found, or returns `0` (unspecified).
    pub(crate) fn storage_policy_id(&self, id: u64) -> Result<u8, HdfsError> {
        let mut current = id;
        for _ in 0..MAX_DEPTH {
            let node = self.node(current)?;
            if node.storage_policy != 0 {
                return Ok(node.storage_policy as u8);
            }
            match node.parent {
                Some(parent) if parent != current => current = parent,
                _ => return Ok(0),
            }
        }
        Ok(0)
    }

    pub(crate) fn set_storage_policy(&mut self, path: &str, policy: u32) -> Result<(), HdfsError> {
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        if self.node(id)?.kind == Kind::Symlink {
            return Err(HdfsError::NotAFile(path.to_string()));
        }
        self.node_mut(id)?.storage_policy = policy;
        Ok(())
    }

    /// Exact port of `FSDirAttrOp.unprotectedSetStoragePolicy`.
    pub(crate) fn set_storage_policy_checked(
        &mut self,
        path: &str,
        policy_id: u8,
    ) -> Result<(), HdfsError> {
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(format!("File/Directory does not exist: {path}")))?;
        let node = self.node(id)?;
        match node.kind {
            Kind::File => {
                if policy_id != crate::storage_policy::POLICY_ID_UNSPECIFIED {
                    if let Some(new_policy) = crate::storage_policy::exact_policy_by_id(policy_id) {
                        if new_policy.copy_on_create_file {
                            return Err(HdfsError::Remote {
                                class: "org.apache.hadoop.HadoopIllegalArgumentException".into(),
                                message: format!(
                                    "Policy {} cannot be set after file creation.",
                                    new_policy.java_to_string()
                                ),
                            });
                        }
                    }
                }
                let local_id = node.storage_policy as u8;
                if local_id != crate::storage_policy::POLICY_ID_UNSPECIFIED {
                    if let Some(cur_policy) = crate::storage_policy::exact_policy_by_id(local_id) {
                        if cur_policy.copy_on_create_file {
                            return Err(HdfsError::Remote {
                                class: "org.apache.hadoop.HadoopIllegalArgumentException".into(),
                                message: format!(
                                    "Existing policy {} cannot be changed after file creation.",
                                    cur_policy.name
                                ),
                            });
                        }
                    }
                }
                self.node_mut(id)?.storage_policy = u32::from(policy_id);
                Ok(())
            }
            Kind::Directory => {
                self.node_mut(id)?.storage_policy = u32::from(policy_id);
                Ok(())
            }
            Kind::Symlink => Err(HdfsError::NotFound(format!(
                "{path} is not a file or directory"
            ))),
        }
    }

    pub(crate) fn full_path(&self, id: u64) -> Result<String, HdfsError> {
        let mut names = Vec::new();
        let mut current = id;
        for _ in 0..MAX_DEPTH {
            if current == ROOT_INODE_ID {
                names.reverse();
                return Ok(format!("/{}", names.join("/")));
            }
            let node = self.node(current)?;
            names.push(node.name.clone());
            current = node
                .parent
                .ok_or_else(|| HdfsError::Protocol(format!("inode {id} is not under /")))?;
        }
        Err(HdfsError::Protocol(format!(
            "inode {id} path is deeper than {MAX_DEPTH}"
        )))
    }

    pub(crate) fn adopt(&mut self, parent: u64, name: String, child: u64) -> Option<u64> {
        self.children.entry(parent).or_default().insert(name, child)
    }

    pub(crate) fn node(&self, id: u64) -> Result<&Node, HdfsError> {
        self.nodes
            .get(&id)
            .ok_or_else(|| HdfsError::NotFound(format!("inode {id}")))
    }

    fn node_mut(&mut self, id: u64) -> Result<&mut Node, HdfsError> {
        self.nodes
            .get_mut(&id)
            .ok_or_else(|| HdfsError::NotFound(format!("inode {id}")))
    }

    fn find(&self, path: &str) -> Result<Option<u64>, HdfsError> {
        validate_path(path)?;
        let mut id = ROOT_INODE_ID;
        for part in path.split('/').skip(1) {
            if part.is_empty() {
                continue;
            }
            let Some(dir) = self.children.get(&id) else {
                return Ok(None);
            };
            match dir.get(part) {
                Some(&child) => id = child,
                None => return Ok(None),
            }
        }
        Ok(Some(id))
    }

    fn file_id(&self, path: &str) -> Result<u64, HdfsError> {
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        if self.node(id)?.kind != Kind::File {
            return Err(HdfsError::NotAFile(path.to_string()));
        }
        Ok(id)
    }

    fn directory_id(&self, path: &str) -> Result<u64, HdfsError> {
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        if self.node(id)?.kind != Kind::Directory {
            return Err(HdfsError::NotADirectory(path.to_string()));
        }
        Ok(id)
    }

    fn parent_of(&self, path: &str) -> Result<(u64, String), HdfsError> {
        let mut parts = components(path)?;
        let Some(name) = parts.pop() else {
            return Err(HdfsError::InvalidPath(path.to_string()));
        };
        let mut id = ROOT_INODE_ID;
        for part in parts {
            id = *self
                .children
                .get(&id)
                .and_then(|dir| dir.get(part.as_str()))
                .ok_or_else(|| HdfsError::NotFound(format!("parent of {path}")))?;
            if self.node(id)?.kind != Kind::Directory {
                return Err(HdfsError::NotADirectory(path.to_string()));
            }
        }
        Ok((id, name))
    }

    fn insert(&mut self, parent: u64, node: Node) -> Result<(), HdfsError> {
        let id = node.id;
        if self.nodes.contains_key(&id) {
            return Err(HdfsError::AlreadyExists(format!("inode {id}")));
        }
        self.nodes.insert(id, node);
        if let Err(err) = self.attach(parent, id) {
            self.nodes.remove(&id);
            return Err(err);
        }
        self.index_uc_file(id);
        Ok(())
    }

    fn attach(&mut self, parent: u64, id: u64) -> Result<(), HdfsError> {
        let name = self.node(id)?.name.clone();
        if self
            .children
            .get(&parent)
            .is_some_and(|dir| dir.contains_key(&name))
        {
            return Err(HdfsError::AlreadyExists(name));
        }
        self.children.entry(parent).or_default().insert(name, id);
        self.node_mut(parent)?.child_ids.insert(id);
        Ok(())
    }

    fn detach(&mut self, id: u64) -> Result<(), HdfsError> {
        let node = self.node(id)?;
        let Some(parent) = node.parent else {
            return Err(HdfsError::Protocol("cannot detach /".into()));
        };
        let name = node.name.clone();
        if let Some(dir) = self.children.get_mut(&parent) {
            dir.remove(&name);
            if dir.is_empty() {
                self.children.remove(&parent);
            }
        }
        self.node_mut(parent)?.child_ids.remove(&id);
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Encryption Zone management (ported from EncryptionZoneManager.java)
    // -----------------------------------------------------------------------

    fn sync_encryption_zone_from_xattr(
        &mut self,
        inode_id: u64,
        xattr: &XAttrRecord,
    ) -> Result<(), HdfsError> {
        if xattr.namespace == crate::xattr::NS_RAW
            && xattr.name == crate::encryption::CRYPTO_XATTR_ENCRYPTION_ZONE_NAME
        {
            let (suite, version, key_name) = crate::encryption::decode_zone_xattr(&xattr.value)?;
            self.encryption_zones.insert(
                inode_id,
                crate::encryption::EncryptionZoneEntry {
                    inode_id,
                    suite,
                    version,
                    key_name,
                },
            );
        }
        Ok(())
    }

    pub(crate) fn rebuild_encryption_zones(&mut self) {
        self.encryption_zones.clear();
        let mut found = Vec::new();
        for (&id, node) in &self.nodes {
            if node.kind != Kind::Directory {
                continue;
            }
            for x in &node.xattrs {
                if x.namespace == crate::xattr::NS_RAW
                    && x.name == crate::encryption::CRYPTO_XATTR_ENCRYPTION_ZONE_NAME
                {
                    if let Ok((suite, version, key_name)) =
                        crate::encryption::decode_zone_xattr(&x.value)
                    {
                        found.push((
                            id,
                            crate::encryption::EncryptionZoneEntry {
                                inode_id: id,
                                suite,
                                version,
                                key_name,
                            },
                        ));
                    }
                }
            }
        }
        for (id, entry) in found {
            self.encryption_zones.insert(id, entry);
        }
    }

    /// Reconstruct absolute path of `inode_id` by walking `parent` pointers.
    #[must_use]
    pub(crate) fn full_path_of(&self, inode_id: u64) -> Option<String> {
        if inode_id == ROOT_INODE_ID {
            return Some("/".to_string());
        }
        let mut parts = Vec::new();
        let mut cur = inode_id;
        let mut guard = 0usize;
        while cur != ROOT_INODE_ID {
            guard += 1;
            if guard > MAX_DEPTH {
                return None;
            }
            let node = self.nodes.get(&cur)?;
            parts.push(node.name.as_str());
            cur = node.parent?;
        }
        parts.reverse();
        Some(format!("/{}", parts.join("/")))
    }

    /// Walk ancestors from `inode_id` up to `/` to find the nearest encryption zone.
    #[must_use]
    pub(crate) fn encryption_zone_for_inode(
        &self,
        inode_id: u64,
    ) -> Option<crate::encryption::EncryptionZoneEntry> {
        if self.encryption_zones.is_empty() {
            return None;
        }
        let mut cur = Some(inode_id);
        let mut guard = 0usize;
        while let Some(id) = cur {
            guard += 1;
            if guard > MAX_DEPTH {
                break;
            }
            let node = self.nodes.get(&id)?;
            if node.kind == Kind::Directory {
                if let Some(ez) = self.encryption_zones.get(&id) {
                    return Some(ez.clone());
                }
            }
            cur = node.parent;
        }
        None
    }

    /// `EncryptionZoneManager.getEncryptionZoneForPath`: resolves existing prefixes of `path`
    /// (so it also works for a not-yet-created file path under an existing parent).
    pub(crate) fn get_encryption_zone_for_path(
        &self,
        path: &str,
    ) -> Result<Option<crate::encryption::EncryptionZoneEntry>, HdfsError> {
        if self.encryption_zones.is_empty() {
            return Ok(None);
        }
        let (clean, _is_raw) = crate::encryption::strip_reserved_raw(path);
        // Walk from root along components, tracking deepest existing inode.
        let norm = clean.trim_end_matches('/');
        if norm.is_empty() || norm == "/" {
            return Ok(self.encryption_zones.get(&ROOT_INODE_ID).cloned());
        }
        let mut cur = ROOT_INODE_ID;
        let mut deepest_ez = self.encryption_zones.get(&ROOT_INODE_ID).cloned();
        for comp in norm.trim_start_matches('/').split('/') {
            if comp.is_empty() {
                continue;
            }
            let Some(next) = self.children.get(&cur).and_then(|m| m.get(comp)).copied() else {
                break;
            };
            cur = next;
            if let Some(node) = self.nodes.get(&cur) {
                if node.kind == Kind::Directory {
                    if let Some(ez) = self.encryption_zones.get(&cur) {
                        deepest_ez = Some(ez.clone());
                    }
                }
            }
        }
        Ok(deepest_ez)
    }

    /// `EncryptionZoneManager.getParentEncryptionZoneForPath`.
    pub(crate) fn get_parent_encryption_zone_for_path(
        &self,
        path: &str,
    ) -> Result<Option<crate::encryption::EncryptionZoneEntry>, HdfsError> {
        if self.encryption_zones.is_empty() {
            return Ok(None);
        }
        let (clean, _) = crate::encryption::strip_reserved_raw(path);
        let trimmed = clean.trim_end_matches('/');
        if trimmed.is_empty() || trimmed == "/" {
            return Ok(None);
        }
        let parent = match trimmed.rsplit_once('/') {
            Some(("", _)) => "/",
            Some((p, _)) => p,
            None => return Ok(None),
        };
        self.get_encryption_zone_for_path(parent)
    }

    /// Port of `EncryptionZoneManager.checkMoveValidity(srcIIP, dstIIP)`.
    pub(crate) fn check_move_validity(&self, src: &str, dst: &str) -> Result<(), HdfsError> {
        if self.encryption_zones.is_empty() {
            return Ok(());
        }
        let src_parent_ez = self.get_parent_encryption_zone_for_path(src)?;
        let dst_parent_ez = self.get_parent_encryption_zone_for_path(dst)?;
        match (src_parent_ez, dst_parent_ez) {
            (Some(_), None) => Err(crate::encryption::io_error(format!(
                "{src} can't be moved from an encryption zone."
            ))),
            (None, Some(_)) => Err(crate::encryption::io_error(format!(
                "{src} can't be moved into an encryption zone."
            ))),
            (Some(s), Some(d)) if s != d => {
                let src_ez_path = self
                    .full_path_of(s.inode_id)
                    .unwrap_or_else(|| format!("#{}", s.inode_id));
                let dst_ez_path = self
                    .full_path_of(d.inode_id)
                    .unwrap_or_else(|| format!("#{}", d.inode_id));
                Err(crate::encryption::io_error(format!(
                    "{src} can't be moved from encryption zone {src_ez_path} to encryption zone {dst_ez_path}."
                )))
            }
            _ => Ok(()),
        }
    }

    /// Port of `EncryptionZoneManager.createEncryptionZone`.
    pub(crate) fn create_encryption_zone(
        &mut self,
        path: &str,
        suite: i32,
        version: i32,
        key_name: &str,
    ) -> Result<XAttrRecord, HdfsError> {
        let id = self.find(path)?.ok_or_else(|| HdfsError::Remote {
            class: "java.io.FileNotFoundException".into(),
            message: format!("cannot find {path}"),
        })?;
        let node = self.node(id)?;
        if node.kind != Kind::Directory {
            return Err(crate::encryption::io_error(
                "Attempt to create an encryption zone for a file.",
            ));
        }
        if self.encryption_zones.contains_key(&id) {
            return Err(crate::encryption::io_error(format!(
                "Directory {path} is already an encryption zone."
            )));
        }
        if !node.child_ids.is_empty() {
            return Err(crate::encryption::io_error(
                "Attempt to create an encryption zone for a non-empty directory.",
            ));
        }
        let xattr = crate::encryption::encode_zone_xattr(suite, version, key_name);
        self.set_xattr(
            path,
            &xattr,
            crate::xattr::FLAG_CREATE,
            0,
            crate::xattr::HARD_MAX_XATTR_SIZE,
            true,
        )?;
        Ok(xattr)
    }

    /// Port of `EncryptionZoneManager.listEncryptionZones(prevId)`.
    pub(crate) fn list_encryption_zones(
        &self,
        prev_id: i64,
        max_responses: usize,
    ) -> (
        Vec<hdfs_proto::vendor::hadoop::hdfs::EncryptionZoneProto>,
        bool,
    ) {
        if self.encryption_zones.is_empty() {
            return (Vec::new(), false);
        }
        let mut tail: Vec<&crate::encryption::EncryptionZoneEntry> = if prev_id < 0 {
            self.encryption_zones.values().collect()
        } else {
            self.encryption_zones
                .range((
                    std::ops::Bound::Excluded(prev_id as u64),
                    std::ops::Bound::Unbounded,
                ))
                .map(|(_, v)| v)
                .collect()
        };
        let total_tail = tail.len();
        let limit = max_responses.min(total_tail);
        let mut zones = Vec::with_capacity(limit);
        for ezi in tail.drain(..) {
            if zones.len() >= limit {
                break;
            }
            let Some(path_name) = self.full_path_of(ezi.inode_id) else {
                continue;
            };
            // pathResolvesToId check matching Java
            if self.find(&path_name).ok().flatten() != Some(ezi.inode_id) {
                continue;
            }
            zones.push(ezi.to_proto(path_name));
        }
        let has_more = limit < total_tail;
        (zones, has_more)
    }

    /// Build `FileEncryptionInfoProto` for `inode_id` if it has `raw.hdfs.crypto.file.encryption.info`.
    pub(crate) fn file_encryption_info(
        &self,
        inode_id: u64,
    ) -> Option<hdfs_proto::vendor::hadoop::hdfs::FileEncryptionInfoProto> {
        let node = self.nodes.get(&inode_id)?;
        let file_xattr = node.xattrs.iter().find(|x| {
            x.namespace == crate::xattr::NS_RAW
                && x.name == crate::encryption::CRYPTO_XATTR_FILE_ENCRYPTION_INFO_NAME
        })?;
        let ez = self.encryption_zone_for_inode(inode_id)?;
        let per_file = crate::encryption::decode_file_xattr(&file_xattr.value).ok()?;
        Some(hdfs_proto::vendor::hadoop::hdfs::FileEncryptionInfoProto {
            suite: ez.suite,
            crypto_protocol_version: ez.version,
            key: per_file.key,
            iv: per_file.iv,
            key_name: ez.key_name,
            ez_key_version_name: per_file.ez_key_version_name,
        })
    }

    /// All encryption zone root paths currently in the namespace (for trash emptier / WebHDFS).
    #[must_use]
    pub(crate) fn encryption_zone_paths(&self) -> Vec<String> {
        let mut out = Vec::new();
        for &id in self.encryption_zones.keys() {
            if let Some(p) = self.full_path_of(id) {
                if self.find(&p).ok().flatten() == Some(id) {
                    out.push(p);
                }
            }
        }
        out
    }

    /// Set internal xattr on an inode (used during `create` for `PerFileEncryptionInfoProto`).
    pub(crate) fn set_node_xattr_internal(
        &mut self,
        path: &str,
        xattr: XAttrRecord,
    ) -> Result<(), HdfsError> {
        let id = self
            .find(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        let node = self.node_mut(id)?;
        if let Some(existing) = node
            .xattrs
            .iter_mut()
            .find(|e| e.namespace == xattr.namespace && e.name == xattr.name)
        {
            existing.value = xattr.value;
        } else {
            node.xattrs.push(xattr);
        }
        Ok(())
    }

    /// Hadoop `FileWithSnapshotFeature.collectBlocksAndClear`: when the current
    /// file is deleted, its blocks are cut back to the snapshot prefix. If the
    /// snapshot diff did not store blocks, the cut is by the snapshot file size
    /// (`collectBlocksBeyondMax`). A block that was grown in place stays, so a
    /// partial snapshot block that an append filled is kept at its grown length.
    fn truncate_deleted_snapshot_file(&self, saved: &mut Node) {
        let mut latest: Option<&crate::snapshot::SnapshotNode> = None;
        let mut latest_id = 0u32;
        for node in self.nodes.values() {
            for snap in &node.snapshots {
                if snap.id < latest_id {
                    continue;
                }
                if let Some(sn) = snap.tree.values().find(|sn| sn.id == saved.id) {
                    latest = Some(sn);
                    latest_id = snap.id;
                }
            }
        }
        let Some(sn) = latest else {
            return;
        };
        // Hadoop FileWithSnapshotFeature.collectBlocksAndClear:
        // - When snapshotBlocks is recorded (after copy-on-truncate),
        //   INodeFile.collectBlocksBeyondSnapshot keeps only the common block
        //   prefix (same block IDs) and drops diverged copy-on-truncate blocks.
        // - Otherwise INodeFile.collectBlocksBeyondMax keeps the prefix up to
        //   the snapshot file size, preserving a partial snapshot block grown
        //   in place by append while dropping blocks appended after it.
        // Both reduce to keeping the leading prefix of saved.blocks whose
        // block IDs match sn.blocks.
        let mut n = 0usize;
        while n < saved.blocks.len() && n < sn.blocks.len() && saved.blocks[n].id == sn.blocks[n].id
        {
            n += 1;
        }
        if n < saved.blocks.len() {
            saved.blocks.truncate(n);
        }
    }

    fn unlink(&mut self, id: u64) -> Result<Vec<u64>, HdfsError> {
        if id == ROOT_INODE_ID {
            return Err(HdfsError::Protocol("refusing to delete /".into()));
        }
        self.detach(id)?;
        let keep_deleted = self.has_snapshots() && {
            let mut subtree = std::collections::HashSet::new();
            let mut walk = vec![id];
            while let Some(cur) = walk.pop() {
                if subtree.insert(cur) {
                    if let Ok(n) = self.node(cur) {
                        walk.extend(n.child_ids.iter().copied());
                    }
                }
            }
            self.nodes.values().any(|n| {
                n.snapshots
                    .iter()
                    .any(|snap| snap.tree.values().any(|sn| subtree.contains(&sn.id)))
            })
        };
        let mut gone = Vec::new();
        let mut stack = vec![id];
        let mut guard = 0usize;
        let limit = self.nodes.len().saturating_add(1);
        while let Some(current) = stack.pop() {
            guard += 1;
            if guard > limit {
                return Err(HdfsError::Protocol("inode tree has a cycle".into()));
            }
            self.dst_references.remove(&current);
            let Some(node) = self.nodes.remove(&current) else {
                continue;
            };
            // Keep every inode removed by this delete when the deleted subtree is
            // named by a snapshot, including children created after the snapshot:
            // Hadoop keeps them under the deleted directory in the snapshot diff.
            if self.has_snapshots() && keep_deleted {
                let mut saved = node.clone();
                if saved.kind == Kind::File {
                    self.truncate_deleted_snapshot_file(&mut saved);
                }
                self.snapshot_deleted.insert(current, saved);
            }
            if self.open_inodes.remove(&current) {
                for block in &node.blocks {
                    if self.uc_blocks.get(&block.id) == Some(&current) {
                        self.uc_blocks.remove(&block.id);
                    }
                }
            }
            gone.extend(node.blocks.iter().map(|b| b.id));
            self.children.remove(&current);
            self.forget_pending_truncate(current);
            self.encryption_zones.remove(&current);
            stack.extend(node.child_ids);
        }
        Ok(gone)
    }

    fn note_inode(&mut self, id: u64) -> Result<(), HdfsError> {
        if id == 0 || id > i64::MAX as u64 {
            return Err(HdfsError::Protocol(format!(
                "inode id {id} is outside Java's positive long range"
            )));
        }
        self.last_inode_id = self.last_inode_id.max(id);
        Ok(())
    }

    fn note_blocks(&mut self, blocks: &[BlockMeta]) -> Result<(), HdfsError> {
        for block in blocks {
            self.note_block(block)?;
        }
        Ok(())
    }

    fn note_block(&mut self, block: &BlockMeta) -> Result<(), HdfsError> {
        if block.id == 0 {
            return Err(HdfsError::Protocol("block id 0 is invalid".into()));
        }
        // `OP_ALLOCATE_BLOCK_ID` is what moves the allocator. A block that
        // appears in an add or a close does not.
        self.genstamp_v2 = self.genstamp_v2.max(block.gen_stamp);
        Ok(())
    }

    fn require_owner(&self, user: &str, group: &str) -> Result<(), HdfsError> {
        if user.is_empty() || group.is_empty() {
            Err(HdfsError::Protocol(
                "file owner and group must be set".into(),
            ))
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod quota_tests {
    use super::*;
    use crate::quota::{self, QuotaCounts};

    fn dir(ns: &mut Namespace, path: &str) {
        let id = ns.alloc_inode();
        ns.mkdir(id, path, 1, "hdfs", "supergroup", 0o755).unwrap();
    }

    #[test]
    fn empty_directory_counts_itself_and_quota_one_stays_empty() {
        let mut ns = Namespace::new();
        dir(&mut ns, "/q");
        let id = ns.lookup("/q").unwrap().unwrap();
        assert_eq!(ns.quota_counts(id).unwrap(), QuotaCounts { ns: 1, ss: 0 });
        ns.set_quota("/q", 1, -1).unwrap();
        let parent = ns.lookup("/q").unwrap().unwrap();
        let err = ns
            .verify_quota(parent, QuotaCounts { ns: 1, ss: 0 }, None)
            .unwrap_err();
        match err {
            HdfsError::Remote { class, message } => {
                assert!(class.ends_with("NSQuotaExceededException"), "{class}");
                assert!(message.contains("quota=1"), "{message}");
            }
            other => panic!("{other}"),
        }
        let _ = quota::QUOTA_RESET;
    }

    #[test]
    fn dont_set_root_quota_is_not_enforced_and_finite_child_quotas_are() {
        let mut ns = Namespace::new();
        ns.set_quota("/", quota::QUOTA_DONT_SET, -1).unwrap();
        dir(&mut ns, "/child");
        reset_quota_counts_calls();
        ns.verify_quota(ROOT_INODE_ID, QuotaCounts { ns: 1, ss: 16 }, None)
            .unwrap();
        assert_eq!(
            quota_counts_calls(),
            0,
            "QUOTA_DONT_SET must not walk quota_counts"
        );
        assert!(!ns.quota_is_set(ROOT_INODE_ID).unwrap());

        ns.set_quota("/child", 1, -1).unwrap();
        let child = ns.lookup("/child").unwrap().unwrap();
        reset_quota_counts_calls();
        let ns_err = ns
            .verify_quota(child, QuotaCounts { ns: 1, ss: 0 }, None)
            .unwrap_err();
        match ns_err {
            HdfsError::Remote { class, message } => {
                assert!(class.ends_with("NSQuotaExceededException"), "{class}");
                assert!(message.contains("/child"), "{message}");
            }
            other => panic!("{other}"),
        }
        assert!(quota_counts_calls() > 0);

        ns.set_quota("/child", quota::QUOTA_DONT_SET, 8).unwrap();
        reset_quota_counts_calls();
        let ds_err = ns
            .verify_quota(child, QuotaCounts { ns: 0, ss: 16 }, None)
            .unwrap_err();
        match ds_err {
            HdfsError::Remote { class, message } => {
                assert!(class.ends_with("DSQuotaExceededException"), "{class}");
                assert!(message.contains("/child"), "{message}");
            }
            other => panic!("{other}"),
        }
        assert!(quota_counts_calls() > 0);
    }
}

impl Default for Namespace {
    fn default() -> Self {
        Self::new()
    }
}

fn root_node() -> Node {
    Node {
        id: ROOT_INODE_ID,
        parent: None,
        name: String::new(),
        kind: Kind::Directory,
        user: "hdfs".to_string(),
        group: "supergroup".to_string(),
        mode: 0o755,
        mtime: 0,
        atime: 0,
        replication: 0,
        block_size: 0,
        blocks: Vec::new(),
        client_name: None,
        client_machine: None,
        storage_policy: 0,
        ec_policy_id: 0,
        ns_quota: -1,
        ds_quota: -1,
        target: String::new(),
        child_ids: BTreeSet::new(),
        acls: Vec::new(),
        xattrs: Vec::new(),
        snapshottable: false,
        snapshots: Vec::new(),
        type_quotas: Vec::new(),
    }
}

fn validate_path(path: &str) -> Result<(), HdfsError> {
    if path.len() > MAX_PATH || !path.starts_with('/') {
        return Err(HdfsError::InvalidPath(path.to_string()));
    }
    if path.ends_with('/') && path != "/" {
        return Err(HdfsError::InvalidPath(path.to_string()));
    }
    for part in path.split('/').skip(1) {
        if part.is_empty() {
            continue;
        }
        if part == "." || part == ".." || part.len() > MAX_COMPONENT {
            return Err(HdfsError::InvalidPath(path.to_string()));
        }
    }
    Ok(())
}

fn components(path: &str) -> Result<Vec<String>, HdfsError> {
    if path.len() > MAX_PATH || !path.starts_with('/') {
        return Err(HdfsError::InvalidPath(path.to_string()));
    }
    if path.ends_with('/') && path != "/" {
        return Err(HdfsError::InvalidPath(path.to_string()));
    }
    let mut parts = Vec::new();
    for part in path.split('/').skip(1) {
        if part.is_empty() {
            continue;
        }
        if part == "." || part == ".." || part.len() > MAX_COMPONENT {
            return Err(HdfsError::InvalidPath(path.to_string()));
        }
        parts.push(part.to_string());
    }
    Ok(parts)
}

pub(crate) fn pack_permission(user: u32, group: u32, mode: u16) -> Result<u64, HdfsError> {
    if user == 0 || user >= (1 << SERIAL_BITS) || group >= (1 << SERIAL_BITS) {
        return Err(HdfsError::Protocol(
            "permission string id does not fit the 24-bit field".into(),
        ));
    }
    Ok((u64::from(user) << USER_SHIFT) | (u64::from(group) << GROUP_SHIFT) | u64::from(mode))
}

pub(crate) fn unpack_permission(value: u64) -> (u32, u32, u16) {
    let mode = value as u16;
    let group = ((value >> GROUP_SHIFT) & ((1 << SERIAL_BITS) - 1)) as u32;
    let user = ((value >> USER_SHIFT) & ((1 << SERIAL_BITS) - 1)) as u32;
    (user, group, mode)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(id: u64, path: &str, blocks: Vec<BlockMeta>) -> NewFile {
        NewFile {
            inode_id: id,
            path: path.to_string(),
            replication: 1,
            mtime: 1,
            atime: 1,
            block_size: 128,
            blocks,
            user: "hdfs".to_string(),
            group: "supergroup".to_string(),
            mode: 0o644,
            client_name: String::new(),
            client_machine: String::new(),
            overwrite: false,
            storage_policy: 0,
            ec_policy_id: 0,
            under_construction: false,
        }
    }

    #[test]
    fn deleting_a_directory_of_several_files_is_not_a_cycle() {
        let mut namespace = Namespace::fresh(1);
        namespace
            .mkdir(16_386, "/d", 1, "hdfs", "supergroup", 0o755)
            .unwrap();
        for (id, name) in [(16_387, "/d/a"), (16_388, "/d/b"), (16_389, "/d/c")] {
            namespace.add_file(file(id, name, Vec::new())).unwrap();
        }
        namespace.delete("/d", 1).unwrap();
        assert_eq!(namespace.nodes.len(), 1);
    }

    #[test]
    fn boundary_truncate_stays_closed_and_mid_block_keeps_the_old_stamp() {
        let mut namespace = Namespace::fresh(1);
        namespace
            .mkdir(16_386, "/d", 1, "hdfs", "supergroup", 0o755)
            .unwrap();
        let blocks = vec![
            BlockMeta {
                id: 10,
                num_bytes: 100,
                gen_stamp: 1001,
            },
            BlockMeta {
                id: 11,
                num_bytes: 100,
                gen_stamp: 1002,
            },
        ];
        namespace.add_file(file(16_387, "/d/f", blocks)).unwrap();
        namespace
            .truncate("/d/f", 100, 5, "client", "host", None)
            .unwrap();
        let closed = namespace
            .nodes
            .values()
            .find(|node| node.name == "f")
            .unwrap();
        assert!(closed.client_name.is_none());
        assert_eq!(closed.blocks.len(), 1);
        assert_eq!(closed.blocks[0].gen_stamp, 1001);

        let mut again = Namespace::fresh(1);
        again
            .mkdir(16_386, "/d", 1, "hdfs", "supergroup", 0o755)
            .unwrap();
        again
            .add_file(file(
                16_387,
                "/d/f",
                vec![
                    BlockMeta {
                        id: 10,
                        num_bytes: 100,
                        gen_stamp: 1001,
                    },
                    BlockMeta {
                        id: 11,
                        num_bytes: 100,
                        gen_stamp: 1002,
                    },
                ],
            ))
            .unwrap();
        again
            .truncate(
                "/d/f",
                150,
                6,
                "client",
                "host",
                Some(BlockMeta {
                    id: 11,
                    num_bytes: 50,
                    gen_stamp: 1003,
                }),
            )
            .unwrap();
        let open = again.nodes.values().find(|node| node.name == "f").unwrap();
        assert_eq!(open.client_name.as_deref(), Some("client"));
        assert_eq!(open.blocks[1].id, 11);
        assert_eq!(open.blocks[1].num_bytes, 100);
        assert_eq!(open.blocks[1].gen_stamp, 1002);
        assert_eq!(again.genstamp_v2, 1003);
    }
}

#[cfg(test)]
mod se138_snapshottable_delete_tests {
    use super::*;

    #[test]
    fn snapshottable_directory_without_snapshots_can_be_deleted() {
        let mut ns = Namespace::new();
        ns.mkdir(10, "/snapdir", 1, "hdfs", "supergroup", 0o755)
            .unwrap();
        ns.allow_snapshot("/snapdir").unwrap();
        ns.delete_returning_blocks("/snapdir", 2).unwrap();
        assert!(ns.find("/snapdir").unwrap().is_none());
    }

    #[test]
    fn snapshottable_directory_with_snapshots_is_not_deleted() {
        let mut ns = Namespace::new();
        ns.mkdir(10, "/snapdir", 1, "hdfs", "supergroup", 0o755)
            .unwrap();
        ns.allow_snapshot("/snapdir").unwrap();
        ns.create_snapshot("/snapdir", "s1", 1).unwrap();
        let err = ns.delete_returning_blocks("/snapdir", 2).unwrap_err();
        assert!(err.to_string().contains("already has snapshots"), "{err}");
        assert!(ns.find("/snapdir").unwrap().is_some());
    }

    #[test]
    fn parent_of_snapshottable_child_without_snapshots_can_be_deleted() {
        let mut ns = Namespace::new();
        ns.mkdir(10, "/parent", 1, "hdfs", "supergroup", 0o755)
            .unwrap();
        ns.mkdir(11, "/parent/child", 1, "hdfs", "supergroup", 0o755)
            .unwrap();
        ns.allow_snapshot("/parent/child").unwrap();
        ns.delete_returning_blocks("/parent", 2).unwrap();
        assert!(ns.find("/parent").unwrap().is_none());
    }
}
