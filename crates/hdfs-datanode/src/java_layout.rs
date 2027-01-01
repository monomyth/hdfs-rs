//! Java DataNode volume, adopted in place.
//!
//! A directory with `current/VERSION` is the Java DataNode's storage. This
//! process reads that file and every `current/BP-*/current/VERSION`, then
//! serves the `blk_<id>` and `blk_<id>_<generation>.meta` files already under
//! `finalized/subdir*/subdir*` and `rbw/`. Block files found at startup are
//! not moved or rewritten, and are deleted only when the NameNode
//! invalidates them. File names use Java's signed block id,
//! so a positive id is unchanged and an erasure-coding id keeps its minus sign.
//!
//! New blocks are written in that same layout: `BlockMetadataHeader` version
//! 1 (a big-endian short), the checksum type as one byte (`NULL` 0, `CRC32`
//! 1, `CRC32C` 2), a big-endian `bytesPerChecksum`, then one big-endian
//! checksum per chunk. Finalized files go to the block-id directory Hadoop
//! 3.5 uses (`(id >> 16) & 0x1f` / `(id >> 8) & 0x1f` when the block-pool
//! layout version is -57 or newer). A newer generation keeps its stamp in
//! the meta filename (`blk_<id>_<new stamp>.meta`); the previous meta file
//! this process wrote is removed so Java does not see two. Lease recovery
//! may move an RBW replica this process wrote into `finalized` under the
//! recovery stamp. A finalized block found at startup is not rewritten.
//! `previous/` is left untouched, so this is not Hadoop's upgrade `-rollback`.
//!
//! Opening the volume takes an `fcntl` `F_SETLK` exclusive lock on
//! `in_use.lock`, the same lock Java's `FileChannel.tryLock` uses, and holds
//! it until the volume is dropped. A graceful Java shutdown writes
//! `BP-*/current/replicas`. Java trusts that cache for about five minutes and
//! otherwise waits for the six-hour directory scan, so it would miss blocks
//! written here. Startup and shutdown delete that cache file (and
//! `replicas.tmp`). Block files are not deleted. The next Java start scans
//! the directory.
//!
//! A directory without `current/VERSION` stays on the phase-1 `blocks/` and
//! `.chk` layout.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use hdfs_proto::HdfsError;

use rustix::fs::{fcntl_lock, FlockOperation};

use crate::checksum::{checksum_bytes, checksum_reader, stored_checksums_match, ChecksumKind};
use crate::transfer::DEFAULT_BYTES_PER_CHECKSUM;

/// `BlockMetadataHeader.VERSION` in Hadoop 3.5.
pub const META_VERSION: i16 = 1;

/// On-disk checksum type ids from `DataChecksum.Type`.
const TYPE_NULL: u8 = 0;
const TYPE_CRC32: u8 = 1;
const TYPE_CRC32C: u8 = 2;

/// Header is a short version, one type byte, and a 4-byte chunk size.
pub const META_HEADER_LEN: usize = 7;

/// Layout that places a block by id in a 32 by 32 `subdir` tree.
/// Matches Hadoop 3.5.0 `DataNodeLayoutVersion.Feature.BLOCKID_BASED_LAYOUT_32_by_32`.
const LAYOUT_32_BY_32: i32 = -57;
pub const CURRENT_LAYOUT_VERSION: i32 = LAYOUT_32_BY_32;
/// Layout that places a block by id in a 64 by 64 tree.
const LAYOUT_BLOCK_ID: i32 = -56;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicaState {
    Finalized = 0,
    Rbw = 1,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JavaBlockPool {
    pub block_pool_id: String,
    pub layout_version: i32,
    pub namespace_id: Option<i32>,
    pub c_time: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JavaIdentity {
    pub datanode_uuid: String,
    pub storage_id: String,
    pub cluster_id: String,
    pub layout_version: i32,
    pub block_pools: Vec<JavaBlockPool>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredReplica {
    pub block_id: u64,
    pub generation: u64,
    pub length: u64,
    pub state: ReplicaState,
    pub block_pool_id: String,
    pub data: PathBuf,
    pub meta: PathBuf,
}

#[derive(Clone, Debug)]
pub struct JavaVolume {
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    inner: Mutex<Inner>,
    /// Held for the life of the volume. Closing it releases the `fcntl` lock.
    _lock: File,
}

impl Drop for Shared {
    fn drop(&mut self) {
        let pools = self
            .inner
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .pools
            .clone();
        for pool in pools {
            remove_replica_cache(&pool.current);
        }
    }
}

#[derive(Clone, Debug)]
struct Pool {
    block_pool_id: String,
    layout_version: i32,
    namespace_id: Option<i32>,
    c_time: Option<i64>,
    current: PathBuf,
}

#[derive(Clone, Debug, Default)]
struct BlockSlot {
    finalized: Option<StoredReplica>,
    rbw: Option<StoredReplica>,
}

impl BlockSlot {
    fn preferred(&self) -> Option<&StoredReplica> {
        self.finalized.as_ref().or(self.rbw.as_ref())
    }

    /// Prefer an RBW replica during recovery when both exist (e.g. after a
    /// crash during a copy-on-write append of a snapshot hard-linked block).
    fn for_recovery(&self) -> Option<&StoredReplica> {
        match (&self.rbw, &self.finalized) {
            (Some(rbw), Some(fin)) if rbw.generation >= fin.generation => Some(rbw),
            (Some(rbw), None) => Some(rbw),
            (_, Some(fin)) => Some(fin),
            (None, None) => None,
        }
    }

    fn by_state(&self, state: ReplicaState) -> Option<&StoredReplica> {
        match state {
            ReplicaState::Finalized => self.finalized.as_ref(),
            ReplicaState::Rbw => self.rbw.as_ref(),
        }
    }

    fn set(&mut self, replica: StoredReplica) {
        match replica.state {
            ReplicaState::Finalized => self.finalized = Some(replica),
            ReplicaState::Rbw => self.rbw = Some(replica),
        }
    }
}

#[derive(Debug)]
struct Inner {
    root: PathBuf,
    formatted: bool,
    datanode_uuid: String,
    storage_id: String,
    cluster_id: String,
    layout_version: i32,
    pools: Vec<Pool>,
    replicas: HashMap<u64, BlockSlot>,
    protected_ids: BTreeSet<u64>,
    pending_generation: BTreeMap<u64, u64>,
}

impl JavaVolume {
    pub fn open(root: &Path) -> Result<Self, HdfsError> {
        let lock_file = lock_storage(root)?;
        let version_path = root.join("current").join("VERSION");
        let fields = load_properties(&version_path)?;
        let storage_type = require(&fields, "storageType", &version_path)?;
        if storage_type != "DATA_NODE" {
            return Err(HdfsError::Protocol(format!(
                "{} storageType is {storage_type}",
                version_path.display()
            )));
        }
        let layout_version = require_i32(&fields, "layoutVersion", &version_path)?;
        let storage_id = require(&fields, "storageID", &version_path)?.to_string();
        let cluster_id = require(&fields, "clusterID", &version_path)?.to_string();
        let datanode_uuid = require(&fields, "datanodeUuid", &version_path)?.to_string();
        let pools = read_block_pools(root)?;
        if pools.is_empty() {
            return Err(HdfsError::Protocol(format!(
                "{} has no block pool under current/BP-*",
                root.display()
            )));
        }
        let mut scanned = Vec::new();
        let mut protected_ids = BTreeSet::new();
        for pool in &pools {
            scan_pool(pool, &mut scanned, &mut protected_ids)?;
            remove_replica_cache(&pool.current);
        }
        let mut replicas: HashMap<u64, BlockSlot> = HashMap::with_capacity(scanned.len());
        for replica in scanned {
            replicas.entry(replica.block_id).or_default().set(replica);
        }
        Ok(Self {
            shared: Arc::new(Shared {
                inner: Mutex::new(Inner {
                    root: root.to_path_buf(),
                    formatted: true,
                    datanode_uuid,
                    storage_id,
                    cluster_id,
                    layout_version,
                    pools,
                    replicas,
                    protected_ids,
                    pending_generation: BTreeMap::new(),
                }),
                _lock: lock_file,
            }),
        })
    }

    /// Lock a fresh data directory for the Hadoop 3.5.0 layout.
    ///
    /// `current/VERSION` and `current/<bpid>/current/VERSION` are written once
    /// the NameNode `versionRequest` handshake supplies `clusterID`,
    /// `namespaceID`, `blockpoolID`, and `cTime` via
    /// [`Self::format_for_namespace`].
    pub fn open_unformatted(root: &Path) -> Result<Self, HdfsError> {
        let lock_file = lock_storage(root)?;
        Ok(Self {
            shared: Arc::new(Shared {
                inner: Mutex::new(Inner {
                    root: root.to_path_buf(),
                    formatted: false,
                    datanode_uuid: String::new(),
                    storage_id: String::new(),
                    cluster_id: String::new(),
                    layout_version: CURRENT_LAYOUT_VERSION,
                    pools: Vec::new(),
                    replicas: HashMap::new(),
                    protected_ids: BTreeSet::new(),
                    pending_generation: BTreeMap::new(),
                }),
                _lock: lock_file,
            }),
        })
    }

    pub fn is_formatted(&self) -> bool {
        self.lock().formatted
    }

    /// Format a fresh Java volume (or validate an already-formatted one) using
    /// the NameNode handshake fields, matching Hadoop 3.5.0 `DataStorage.format`
    /// and `BlockPoolSliceStorage.format`.
    pub fn format_for_namespace(
        &self,
        datanode_uuid: &str,
        storage_id: &str,
        cluster_id: &str,
        namespace_id: i32,
        block_pool_id: &str,
        c_time: i64,
    ) -> Result<(), HdfsError> {
        if datanode_uuid.is_empty() || storage_id.is_empty() {
            return Err(HdfsError::Protocol(
                "cannot format Java DataNode storage without datanodeUuid and storageID".into(),
            ));
        }
        if cluster_id.is_empty() || block_pool_id.is_empty() {
            return Err(HdfsError::Protocol(
                "cannot format Java DataNode storage without clusterID and blockpoolID".into(),
            ));
        }
        let mut inner = self.lock();
        if inner.formatted {
            if inner.cluster_id != cluster_id {
                return Err(HdfsError::Protocol(format!(
                    "formatted clusterID {} does not match NameNode clusterID {cluster_id}",
                    inner.cluster_id
                )));
            }
            if inner
                .pools
                .iter()
                .any(|pool| pool.block_pool_id == block_pool_id)
            {
                return Ok(());
            }
            return Err(HdfsError::Protocol(format!(
                "formatted block pools do not include NameNode block pool {block_pool_id}"
            )));
        }

        let current_dir = inner.root.join("current");
        let bp_dir = current_dir.join(block_pool_id);
        let bp_current = bp_dir.join("current");
        let finalized_dir = bp_current.join("finalized");
        let rbw_dir = bp_current.join("rbw");
        let tmp_dir = bp_dir.join("tmp");
        for dir in [
            &current_dir,
            &bp_current,
            &finalized_dir,
            &rbw_dir,
            &tmp_dir,
        ] {
            fs::create_dir_all(dir).map_err(|err| {
                HdfsError::Protocol(format!("cannot create {}: {err}", dir.display()))
            })?;
        }

        // Hadoop 3.5.0 DataStorage.format sets cTime=0 in current/VERSION,
        // while BlockPoolSliceStorage.format sets cTime=nsInfo.getCTime().
        let storage_version = format!(
            "storageID={storage_id}\nclusterID={cluster_id}\ncTime=0\ndatanodeUuid={datanode_uuid}\nstorageType=DATA_NODE\nlayoutVersion={CURRENT_LAYOUT_VERSION}\n"
        );
        write_version_atomic(&current_dir.join("VERSION"), storage_version.as_bytes())?;

        let pool_version = format!(
            "namespaceID={namespace_id}\ncTime={c_time}\nblockpoolID={block_pool_id}\nlayoutVersion={CURRENT_LAYOUT_VERSION}\n"
        );
        write_version_atomic(&bp_current.join("VERSION"), pool_version.as_bytes())?;

        inner.datanode_uuid = datanode_uuid.to_string();
        inner.storage_id = storage_id.to_string();
        inner.cluster_id = cluster_id.to_string();
        inner.layout_version = CURRENT_LAYOUT_VERSION;
        inner.pools.push(Pool {
            block_pool_id: block_pool_id.to_string(),
            layout_version: CURRENT_LAYOUT_VERSION,
            namespace_id: Some(namespace_id),
            c_time: Some(c_time),
            current: bp_current,
        });
        inner.formatted = true;
        Ok(())
    }

    pub fn identity(&self) -> Option<JavaIdentity> {
        let inner = self.lock();
        if !inner.formatted {
            return None;
        }
        Some(JavaIdentity {
            datanode_uuid: inner.datanode_uuid.clone(),
            storage_id: inner.storage_id.clone(),
            cluster_id: inner.cluster_id.clone(),
            layout_version: inner.layout_version,
            block_pools: inner
                .pools
                .iter()
                .map(|pool| JavaBlockPool {
                    block_pool_id: pool.block_pool_id.clone(),
                    layout_version: pool.layout_version,
                    namespace_id: pool.namespace_id,
                    c_time: pool.c_time,
                })
                .collect(),
        })
    }

    pub fn replicas(&self) -> Vec<StoredReplica> {
        let inner = self.lock();
        let mut out = Vec::with_capacity(inner.replicas.len());
        for slot in inner.replicas.values() {
            if let Some(fin) = &slot.finalized {
                out.push(fin.clone());
            }
            if let Some(rbw) = &slot.rbw {
                out.push(rbw.clone());
            }
        }
        out
    }

    /// Record a block file that is already on disk. Does not rewrite its bytes.
    pub fn index_linked(&self, replica: StoredReplica) {
        let mut inner = self.lock();
        inner.protected_ids.insert(replica.block_id);
        inner
            .replicas
            .entry(replica.block_id)
            .or_default()
            .set(replica);
    }

    pub fn is_protected(&self, block_id: u64) -> bool {
        self.lock().protected_ids.contains(&block_id)
    }

    /// Drop startup protection for a block the NameNode asked to invalidate,
    /// so the delete also drops it from the index that block reports read.
    /// Protection against rewriting an adopted file is unaffected for every
    /// block that is not being deleted.
    pub fn release_protection(&self, block_id: u64) {
        self.lock().protected_ids.remove(&block_id);
    }

    pub fn note_generation(&self, block_id: u64, generation: u64) {
        self.lock().pending_generation.insert(block_id, generation);
    }

    /// Index an RBW replica this process created. Startup-adopted files stay
    /// protected; a block this process is writing is visible to `locate`.
    pub fn note_rbw(
        &self,
        block_id: u64,
        generation: u64,
        length: u64,
        pool: &str,
        data: PathBuf,
        meta: PathBuf,
    ) {
        let pool = self
            .pool_for(block_id)
            .map(|found| found.block_pool_id)
            .unwrap_or_else(|_| pool.to_string());
        let replica = StoredReplica {
            block_id,
            generation,
            length,
            state: ReplicaState::Rbw,
            block_pool_id: pool,
            data,
            meta,
        };
        let mut inner = self.lock();
        inner.replicas.entry(block_id).or_default().set(replica);
    }

    /// Record that a finalized replica was moved into `rbw/` for append,
    /// clearing the old finalized slot so `locate` serves the RBW path.
    pub fn promote_finalized_to_rbw(
        &self,
        block_id: u64,
        generation: u64,
        length: u64,
        pool: &str,
        data: PathBuf,
        meta: PathBuf,
    ) {
        let pool = self
            .pool_for(block_id)
            .map(|found| found.block_pool_id)
            .unwrap_or_else(|_| pool.to_string());
        let replica = StoredReplica {
            block_id,
            generation,
            length,
            state: ReplicaState::Rbw,
            block_pool_id: pool,
            data,
            meta,
        };
        let mut inner = self.lock();
        let slot = inner.replicas.entry(block_id).or_default();
        slot.finalized = None;
        slot.rbw = Some(replica);
    }

    /// Point an in-memory RBW replica at the meta file just written.
    pub fn retarget_rbw(&self, block_id: u64, meta: PathBuf, generation: u64, length: u64) {
        let mut inner = self.lock();
        if let Some(slot) = inner
            .replicas
            .get_mut(&block_id)
            .and_then(|slot| slot.rbw.as_mut())
        {
            slot.meta = meta;
            slot.generation = generation;
            slot.length = length;
        }
    }

    /// Move an RBW replica to `finalized` at `new_generation`.
    ///
    /// The data bytes stay as they are when `new_length` is the file length.
    /// A shorter recovery truncates this RBW file and rewrites its checksums.
    /// A finalized replica found at startup is not modified unless
    /// `allow_truncate_finalized` is set (mid-block truncate recovery).
    #[allow(dead_code)]
    pub fn recover_rbw(
        &self,
        block_id: u64,
        new_generation: u64,
        new_length: u64,
    ) -> Result<StoredReplica, HdfsError> {
        self.recover_or_truncate(block_id, new_generation, new_length, None, false)
    }

    /// Recover or truncate a replica. When `new_block_id` differs from
    /// `block_id`, performs copy-on-truncate (leaving `block_id` untouched
    /// for snapshots and creating a finalized replica under `new_block_id`).
    pub fn recover_or_truncate(
        &self,
        block_id: u64,
        new_generation: u64,
        new_length: u64,
        new_block_id: Option<u64>,
        allow_truncate_finalized: bool,
    ) -> Result<StoredReplica, HdfsError> {
        let replica = self.locate_for_recovery(block_id).ok_or_else(|| {
            HdfsError::Protocol(format!("replica {block_id} is not on this datanode"))
        })?;
        if let Some(target_id) = new_block_id.filter(|&id| id != 0 && id != block_id) {
            return self.copy_on_truncate(&replica, target_id, new_generation, new_length);
        }
        if replica.state == ReplicaState::Finalized {
            if replica.length == new_length && replica.generation == new_generation {
                return Ok(replica);
            }
            if !allow_truncate_finalized && self.is_protected(block_id) {
                return Err(HdfsError::Protocol(format!(
                    "refusing to rewrite finalized block {block_id}"
                )));
            }
            if new_generation < replica.generation {
                return Err(HdfsError::Protocol(format!(
                    "recovery stamp {new_generation} is older than {}",
                    replica.generation
                )));
            }
            let on_disk_len = fs::metadata(&replica.data)
                .map(|meta| meta.len())
                .unwrap_or(replica.length);
            if new_length > on_disk_len {
                return Err(HdfsError::Protocol(format!(
                    "recovery length {new_length} is past the {on_disk_len} bytes on disk"
                )));
            }
            if new_length < on_disk_len {
                // Match Hadoop's ReplicaInfo.breakHardLinksIfNeeded(): never
                // truncate a hard-linked file in place.
                if hard_link_count(&replica.data) > 1 {
                    // The indexed path already contains the replacement copy.
                    drop(copy_prefix_atomic(
                        &replica.data,
                        &replica.data,
                        new_length,
                    )?);
                } else {
                    let file =
                        OpenOptions::new()
                            .write(true)
                            .open(&replica.data)
                            .map_err(|err| {
                                HdfsError::Protocol(format!("{}: {err}", replica.data.display()))
                            })?;
                    file.set_len(new_length).map_err(|err| {
                        HdfsError::Protocol(format!("{}: {err}", replica.data.display()))
                    })?;
                    file.sync_all().map_err(|err| {
                        HdfsError::Protocol(format!("{}: {err}", replica.data.display()))
                    })?;
                    java_crash_point("java_inplace_after_set_len")?;
                }
            }
            self.note_generation(block_id, new_generation);
            let meta_dst = self.finalized_meta(block_id)?;
            if new_length < on_disk_len || verify_block(&replica.data, &replica.meta).is_err() {
                rewrite_meta_checksums_to(&replica.meta, &replica.data, &meta_dst)?;
            } else if replica.meta != meta_dst {
                fs::rename(&replica.meta, &meta_dst).map_err(|err| {
                    HdfsError::Protocol(format!(
                        "cannot move {} to {}: {err}",
                        replica.meta.display(),
                        meta_dst.display()
                    ))
                })?;
            }
            if replica.meta != meta_dst {
                remove_stale_meta(&replica.meta, &meta_dst);
                java_crash_point("java_inplace_after_remove_stale_meta")?;
            }
            if let Some(dir) = meta_dst.parent() {
                delete_other_metas(dir, block_id, &meta_dst);
            }
            {
                let mut inner = self.lock();
                inner.protected_ids.remove(&block_id);
            }
            self.note_finalized(block_id)?;
            return self.locate(block_id).ok_or_else(|| {
                HdfsError::Protocol(format!("recovered replica {block_id} is missing"))
            });
        }
        if new_generation < replica.generation {
            return Err(HdfsError::Protocol(format!(
                "recovery stamp {new_generation} is older than {}",
                replica.generation
            )));
        }
        let on_disk_len = fs::metadata(&replica.data)
            .map(|meta| meta.len())
            .unwrap_or(replica.length);
        if new_length > on_disk_len {
            return Err(HdfsError::Protocol(format!(
                "recovery length {new_length} is past the {on_disk_len} bytes on disk"
            )));
        }
        if new_length < on_disk_len {
            let file = OpenOptions::new()
                .write(true)
                .open(&replica.data)
                .map_err(|err| HdfsError::Protocol(format!("{}: {err}", replica.data.display())))?;
            file.set_len(new_length)
                .map_err(|err| HdfsError::Protocol(format!("{}: {err}", replica.data.display())))?;
            file.sync_all()
                .map_err(|err| HdfsError::Protocol(format!("{}: {err}", replica.data.display())))?;
        }
        // Always refresh checksums on recovery because a stalled live writer
        // may still have staged CRCs in memory not yet flushed to `.meta`.
        rewrite_meta_checksums(&replica.meta, &replica.data)?;
        self.note_generation(block_id, new_generation);
        let data_dst = self.finalized_data(block_id)?;
        let meta_dst = self.finalized_meta(block_id)?;
        // A crash during a copy-on-write append leaves the older hard-linked
        // finalized copy alongside the newer RBW copy. Replacing it atomically
        // via rename preserves the snapshot hard link while promoting the
        // recovered RBW replica.
        let cow_replace = self
            .lock()
            .replicas
            .get(&block_id)
            .and_then(|slot| slot.finalized.as_ref())
            .is_some_and(|fin| replica.generation >= fin.generation);
        if !cow_replace && (data_dst.exists() || (meta_dst.exists() && meta_dst != replica.meta)) {
            return Err(HdfsError::Protocol(format!(
                "refusing to rewrite {}",
                data_dst.display()
            )));
        }
        if let Some(parent) = data_dst.parent() {
            fs::create_dir_all(parent).map_err(|err| {
                HdfsError::Protocol(format!("cannot create {}: {err}", parent.display()))
            })?;
        }
        if replica.data != data_dst {
            fs::rename(&replica.data, &data_dst).map_err(|err| {
                HdfsError::Protocol(format!(
                    "cannot move {} to {}: {err}",
                    replica.data.display(),
                    data_dst.display()
                ))
            })?;
        }
        if replica.meta != meta_dst {
            if let Err(err) = fs::rename(&replica.meta, &meta_dst) {
                if !cow_replace {
                    let _ = fs::rename(&data_dst, &replica.data);
                }
                return Err(HdfsError::Protocol(format!(
                    "cannot move {} to {}: {err}",
                    replica.meta.display(),
                    meta_dst.display()
                )));
            }
        }
        if let Some(rbw_dir) = replica.meta.parent() {
            if rbw_dir != meta_dst.parent().unwrap_or(rbw_dir) {
                delete_other_metas(rbw_dir, block_id, &meta_dst);
            }
        }
        if let Some(dir) = meta_dst.parent() {
            delete_other_metas(dir, block_id, &meta_dst);
        }
        {
            let mut inner = self.lock();
            inner.protected_ids.remove(&block_id);
        }
        self.note_finalized(block_id)?;
        self.locate(block_id)
            .ok_or_else(|| HdfsError::Protocol(format!("recovered replica {block_id} is missing")))
    }

    fn copy_on_truncate(
        &self,
        source: &StoredReplica,
        new_block_id: u64,
        new_generation: u64,
        new_length: u64,
    ) -> Result<StoredReplica, HdfsError> {
        if new_generation < source.generation {
            return Err(HdfsError::Protocol(format!(
                "copy-on-truncate stamp {new_generation} is older than source {}",
                source.generation
            )));
        }
        if let Some(existing) = self.locate(new_block_id) {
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
        let on_disk_len = fs::metadata(&source.data)
            .map(|meta| meta.len())
            .unwrap_or(source.length);
        if new_length > on_disk_len {
            return Err(HdfsError::Protocol(format!(
                "copy-on-truncate length {new_length} is past the {on_disk_len} bytes on disk"
            )));
        }
        let pool = self.pool_for(source.block_id)?;
        let (outer, inner_sub) = subdir_indexes(new_block_id, pool.layout_version)?;
        let dir = pool
            .current
            .join("finalized")
            .join(format!("subdir{outer}"))
            .join(format!("subdir{inner_sub}"));
        fs::create_dir_all(&dir).map_err(|err| {
            HdfsError::Protocol(format!("cannot create {}: {err}", dir.display()))
        })?;
        let data_dst = dir.join(format!("blk_{}", new_block_id as i64));
        let meta_dst = dir.join(format!("blk_{}_{new_generation}.meta", new_block_id as i64));
        let _copy = copy_prefix_atomic(&source.data, &data_dst, new_length)?;
        if let Err(err) = rewrite_meta_checksums_to(&source.meta, &data_dst, &meta_dst) {
            let _ = fs::remove_file(&data_dst);
            return Err(err);
        }
        delete_other_metas(&dir, new_block_id, &meta_dst);
        let replica = StoredReplica {
            block_id: new_block_id,
            generation: new_generation,
            length: new_length,
            state: ReplicaState::Finalized,
            block_pool_id: pool.block_pool_id,
            data: data_dst,
            meta: meta_dst,
        };
        {
            let mut inner = self.lock();
            inner.protected_ids.remove(&new_block_id);
            inner
                .replicas
                .entry(new_block_id)
                .or_default()
                .set(replica.clone());
        }
        Ok(replica)
    }

    pub fn locate(&self, block_id: u64) -> Option<StoredReplica> {
        self.lock()
            .replicas
            .get(&block_id)
            .and_then(BlockSlot::preferred)
            .cloned()
    }

    pub fn locate_for_recovery(&self, block_id: u64) -> Option<StoredReplica> {
        self.lock()
            .replicas
            .get(&block_id)
            .and_then(BlockSlot::for_recovery)
            .cloned()
    }

    pub fn data_files(&self) -> Vec<PathBuf> {
        let inner = self.lock();
        let mut out = Vec::with_capacity(inner.replicas.len());
        for slot in inner.replicas.values() {
            if let Some(fin) = &slot.finalized {
                out.push(fin.data.clone());
            }
            if let Some(rbw) = &slot.rbw {
                out.push(rbw.data.clone());
            }
        }
        out
    }

    pub fn rbw_data(&self, block_id: u64) -> Result<PathBuf, HdfsError> {
        if let Some(existing) = self.locate_state(block_id, ReplicaState::Rbw) {
            return Ok(existing);
        }
        Ok(self
            .pool_for(block_id)?
            .current
            .join("rbw")
            .join(block_name(block_id)))
    }

    pub fn rbw_meta(&self, block_id: u64) -> Result<PathBuf, HdfsError> {
        let generation = self.pending(block_id);
        if let Some(existing) = self.locate_meta(block_id, ReplicaState::Rbw) {
            if generation == 0 || meta_generation(&existing) == Some(generation) {
                return Ok(existing);
            }
        }
        Ok(self
            .pool_for(block_id)?
            .current
            .join("rbw")
            .join(meta_name(block_id, generation)))
    }

    pub fn finalized_data(&self, block_id: u64) -> Result<PathBuf, HdfsError> {
        if let Some(existing) = self.locate_state(block_id, ReplicaState::Finalized) {
            return Ok(existing);
        }
        Ok(self.finalized_dir(block_id)?.join(block_name(block_id)))
    }

    pub fn finalized_meta(&self, block_id: u64) -> Result<PathBuf, HdfsError> {
        let generation = self.pending(block_id);
        if let Some(existing) = self.locate_meta(block_id, ReplicaState::Finalized) {
            if generation == 0 || meta_generation(&existing) == Some(generation) {
                return Ok(existing);
            }
        }
        Ok(self
            .finalized_dir(block_id)?
            .join(meta_name(block_id, generation)))
    }

    /// Meta files indexed for this block in the finalized and RBW slots.
    pub fn indexed_metas(&self, block_id: u64) -> (Option<PathBuf>, Option<PathBuf>) {
        (
            self.locate_meta(block_id, ReplicaState::Finalized),
            self.locate_meta(block_id, ReplicaState::Rbw),
        )
    }

    /// Meta file currently stored for this block, ignoring a generation that
    /// is about to be written.
    pub fn current_meta(&self, block_id: u64) -> Option<PathBuf> {
        self.locate(block_id).map(|replica| replica.meta)
    }

    /// Write one new finalized block. Existing files are not opened for write.
    pub fn write_new_block(
        &self,
        block_id: u64,
        generation: u64,
        data: &[u8],
        kind: ChecksumKind,
    ) -> Result<(), HdfsError> {
        if block_id == 0 {
            return Err(HdfsError::id("block id must be non-zero"));
        }
        if self.is_protected(block_id) {
            return Err(HdfsError::Protocol(format!(
                "refusing to rewrite adopted block {block_id}"
            )));
        }
        self.note_generation(block_id, generation);
        let pool = self.pool_for(block_id)?;
        let data_path = self.finalized_data(block_id)?;
        let meta_path = self.finalized_meta(block_id)?;
        if data_path.exists() || meta_path.exists() {
            return Err(HdfsError::Protocol(format!(
                "refusing to rewrite {}",
                data_path.display()
            )));
        }
        let crcs = checksum_bytes(kind, DEFAULT_BYTES_PER_CHECKSUM, data);
        let meta = encode_meta(&MetaHeader {
            version: META_VERSION,
            kind,
            bytes_per_checksum: DEFAULT_BYTES_PER_CHECKSUM,
            crcs,
        })?;
        create_new(&data_path, data)?;
        if let Err(err) = create_new(&meta_path, &meta) {
            let _ = fs::remove_file(&data_path);
            return Err(err);
        }
        self.lock()
            .replicas
            .entry(block_id)
            .or_default()
            .set(StoredReplica {
                block_id,
                generation,
                length: u64::try_from(data.len()).unwrap_or(u64::MAX),
                state: ReplicaState::Finalized,
                block_pool_id: pool.block_pool_id,
                data: data_path,
                meta: meta_path,
            });
        Ok(())
    }

    pub fn note_finalized(&self, block_id: u64) -> Result<(), HdfsError> {
        let data = self.finalized_data(block_id)?;
        let meta = self.finalized_meta(block_id)?;
        let generation = self.pending(block_id);
        let length = fs::metadata(&data)
            .map(|meta| meta.len())
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", data.display())))?;
        let pool = self.pool_for(block_id)?;
        let replica = StoredReplica {
            block_id,
            generation,
            length,
            state: ReplicaState::Finalized,
            block_pool_id: pool.block_pool_id,
            data,
            meta: meta.clone(),
        };
        let stale = {
            let mut inner = self.lock();
            if inner.protected_ids.contains(&block_id) {
                return Ok(());
            }
            let mut stale = Vec::new();
            let slot = inner.replicas.entry(block_id).or_default();
            if let Some(old_rbw) = slot.rbw.take() {
                if old_rbw.meta != meta {
                    stale.push(old_rbw.meta);
                }
            }
            if let Some(old_fin) = slot.finalized.replace(replica) {
                if old_fin.meta != meta {
                    stale.push(old_fin.meta);
                }
            }
            stale
        };
        for path in stale {
            remove_stale_meta(&path, &meta);
        }
        Ok(())
    }

    /// Drop one slot of a block from the index and leave the other slot.
    /// Used when invalidation removes only the replica whose stamp the
    /// NameNode named and a copy with a different stamp stays on disk.
    pub fn forget_slot(&self, block_id: u64, state: ReplicaState) {
        let mut inner = self.lock();
        if let Some(slot) = inner.replicas.get_mut(&block_id) {
            match state {
                ReplicaState::Finalized => slot.finalized = None,
                ReplicaState::Rbw => slot.rbw = None,
            }
            if slot.finalized.is_none() && slot.rbw.is_none() {
                inner.replicas.remove(&block_id);
            }
        }
    }

    /// Other `blk_<id>_*.meta` files in the same directory as `meta`, which
    /// startup did not index (it keeps the highest generation per slot).
    pub fn other_metas(&self, block_id: u64, meta: &Path) -> Vec<PathBuf> {
        let Some(dir) = meta.parent() else {
            return Vec::new();
        };
        let prefix = format!("blk_{}_", block_id as i64);
        let Ok(entries) = fs::read_dir(dir) else {
            return Vec::new();
        };
        entries
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| path != meta)
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with(&prefix) && name.ends_with(".meta"))
            })
            .collect()
    }

    pub fn forget(&self, block_id: u64) {
        let mut inner = self.lock();
        if inner.protected_ids.contains(&block_id) {
            return;
        }
        inner.replicas.remove(&block_id);
        inner.pending_generation.remove(&block_id);
    }

    fn pending(&self, block_id: u64) -> u64 {
        self.lock()
            .pending_generation
            .get(&block_id)
            .copied()
            .unwrap_or(0)
    }

    fn locate_state(&self, block_id: u64, state: ReplicaState) -> Option<PathBuf> {
        self.lock()
            .replicas
            .get(&block_id)
            .and_then(|slot| slot.by_state(state))
            .map(|replica| replica.data.clone())
    }

    fn locate_meta(&self, block_id: u64, state: ReplicaState) -> Option<PathBuf> {
        self.lock()
            .replicas
            .get(&block_id)
            .and_then(|slot| slot.by_state(state))
            .map(|replica| replica.meta.clone())
    }

    fn finalized_dir(&self, block_id: u64) -> Result<PathBuf, HdfsError> {
        let pool = self.pool_for(block_id)?;
        let (outer, inner) = subdir_indexes(block_id, pool.layout_version)?;
        Ok(pool
            .current
            .join("finalized")
            .join(format!("subdir{outer}"))
            .join(format!("subdir{inner}")))
    }

    fn pool_for(&self, block_id: u64) -> Result<Pool, HdfsError> {
        let inner = self.lock();
        if let Some(replica) = inner.replicas.get(&block_id).and_then(BlockSlot::preferred) {
            return inner
                .pools
                .iter()
                .find(|pool| pool.block_pool_id == replica.block_pool_id)
                .cloned()
                .ok_or_else(|| {
                    HdfsError::Protocol(format!(
                        "block {block_id} is in unknown pool {}",
                        replica.block_pool_id
                    ))
                });
        }
        if inner.pools.len() == 1 {
            return Ok(inner.pools[0].clone());
        }
        Err(HdfsError::Protocol(format!(
            "block {block_id} has no adopted pool, and this volume has {} block pools",
            inner.pools.len()
        )))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.shared
            .inner
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }
}

fn meta_generation(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    generation_from_meta_name(name)
}

fn delete_other_metas(dir: &Path, block_id: u64, keep: &Path) {
    let prefix = format!("blk_{}_", block_id as i64);
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path == keep {
            continue;
        }
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if name.starts_with(&prefix) && name.ends_with(".meta") {
            let _ = fs::remove_file(path);
        }
    }
}

fn hard_link_count(path: &Path) -> u64 {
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

fn copy_prefix_atomic(
    src: &Path,
    dst: &Path,
    len: u64,
) -> Result<crate::disk_space::CopyReservation, HdfsError> {
    let id = dst
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_prefix("blk_"))
        .and_then(|id| id.parse::<i64>().ok())
        .map_or(0, |id| id as u64);
    let mut reservation =
        crate::disk_space::reserve_copy(id, len, dst.parent().unwrap_or(Path::new(".")), false)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let mut reader = File::open(src)
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", src.display())))?
        .take(len);
    let tmp = dst.with_extension("cot.tmp");
    {
        let mut out = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", tmp.display())))?;
        let copied = std::io::copy(&mut reader, &mut out)
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", tmp.display())))?;
        if copied != len {
            let _ = fs::remove_file(&tmp);
            return Err(HdfsError::Protocol(format!(
                "short copy from {}: expected {len} bytes, got {copied}",
                src.display()
            )));
        }
        out.sync_all()
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", tmp.display())))?;
    }
    java_crash_point("java_copy_prefix_after_tmp_write")?;
    fs::rename(&tmp, dst).map_err(|err| {
        let _ = fs::remove_file(&tmp);
        HdfsError::Protocol(format!("{}: {err}", dst.display()))
    })?;
    reservation.copied(dst, len);
    java_crash_point("java_copy_prefix_after_rename")?;
    Ok(reservation)
}

fn rewrite_meta_checksums(meta: &Path, data: &Path) -> Result<(), HdfsError> {
    rewrite_meta_checksums_to(meta, data, meta)
}

fn rewrite_meta_checksums_to(
    src_meta: &Path,
    data: &Path,
    dst_meta: &Path,
) -> Result<(), HdfsError> {
    let header = read_meta(src_meta)?;
    let file = File::open(data)
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", data.display())))?;
    let crcs = checksum_reader(file, header.kind, header.bytes_per_checksum)
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", data.display())))?;
    let bytes = encode_meta(&MetaHeader {
        version: header.version,
        kind: header.kind,
        bytes_per_checksum: header.bytes_per_checksum,
        crcs,
    })?;
    let tmp = dst_meta.with_extension("tmp");
    {
        let mut out = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", tmp.display())))?;
        out.write_all(&bytes)
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", tmp.display())))?;
        out.sync_all()
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", tmp.display())))?;
    }
    java_crash_point("java_meta_after_tmp_write")?;
    fs::rename(&tmp, dst_meta)
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", dst_meta.display())))?;
    java_crash_point("java_meta_after_rename")?;
    Ok(())
}

#[cfg(test)]
thread_local! {
    static JAVA_CRASH_POINT: std::cell::RefCell<Option<&'static str>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn java_crash_point(name: &'static str) -> Result<(), HdfsError> {
    let hit = JAVA_CRASH_POINT.with(|slot| {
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
fn java_crash_point(_name: &'static str) -> Result<(), HdfsError> {
    Ok(())
}

fn remove_stale_meta(path: &Path, keep: &Path) {
    if path == keep || path.extension().and_then(|ext| ext.to_str()) != Some("meta") {
        return;
    }
    let _ = fs::remove_file(path);
}

/// Java's replica cache. Missing or expired, the DataNode scans the block
/// directories instead of trusting the file for the next five minutes.
fn remove_replica_cache(current: &Path) {
    for name in ["replicas", "replicas.tmp"] {
        let path = current.join(name);
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.is_file() || meta.file_type().is_symlink() {
            let _ = fs::remove_file(&path);
        }
    }
}

/// Generate a random RFC 4122 v4 UUID string (lowercase `8-4-4-4-12`).
pub fn generate_uuid_v4() -> String {
    let mut bytes = [0u8; 16];
    if let Ok(mut file) = File::open("/dev/urandom") {
        let _ = file.read_exact(&mut bytes);
    } else {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        bytes = nanos.to_le_bytes();
    }
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0], bytes[1], bytes[2], bytes[3],
        bytes[4], bytes[5],
        bytes[6], bytes[7],
        bytes[8], bytes[9],
        bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15]
    )
}

/// Generate a Hadoop 3.5.0 compatible DataNode storage ID (`DS-<uuid>`).
/// Matches `DatanodeStorage.generateUuid()` and passes `DatanodeStorage.isValidStorageId()`.
pub fn generate_storage_id() -> String {
    format!("DS-{}", generate_uuid_v4())
}

fn write_version_atomic(path: &Path, bytes: &[u8]) -> Result<(), HdfsError> {
    let parent = path.parent().ok_or_else(|| {
        HdfsError::Protocol(format!("{} has no parent directory", path.display()))
    })?;
    fs::create_dir_all(parent)
        .map_err(|err| HdfsError::Protocol(format!("cannot create {}: {err}", parent.display())))?;
    let tmp = parent.join(format!(".VERSION.{}.tmp", std::process::id()));
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp)
        .map_err(|err| HdfsError::Protocol(format!("cannot create {}: {err}", tmp.display())))?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(|err| {
            let _ = fs::remove_file(&tmp);
            HdfsError::Protocol(format!("cannot write {}: {err}", tmp.display()))
        })?;
    drop(file);
    fs::rename(&tmp, path).map_err(|err| {
        let _ = fs::remove_file(&tmp);
        HdfsError::Protocol(format!(
            "cannot rename {} to {}: {err}",
            tmp.display(),
            path.display()
        ))
    })
}

fn lock_storage(root: &Path) -> Result<File, HdfsError> {
    let path = root.join("in_use.lock");
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .map_err(|err| HdfsError::Protocol(format!("cannot open {}: {err}", path.display())))?;
    match fcntl_lock(&file, FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => Ok(file),
        Err(err) => {
            let io_err = std::io::Error::from(err);
            if io_err.kind() == std::io::ErrorKind::WouldBlock
                || io_err.kind() == std::io::ErrorKind::PermissionDenied
            {
                Err(HdfsError::Protocol(format!(
                    "{} is locked by another DataNode",
                    path.display()
                )))
            } else {
                Err(HdfsError::Protocol(format!(
                    "cannot lock {}: {io_err}",
                    path.display()
                )))
            }
        }
    }
}

pub(crate) struct MetaHeader {
    pub version: i16,
    pub kind: ChecksumKind,
    pub bytes_per_checksum: u32,
    pub crcs: Vec<u8>,
}

pub fn encode_meta(header: &MetaHeader) -> Result<Vec<u8>, HdfsError> {
    if header.version != META_VERSION {
        return Err(HdfsError::Protocol(format!(
            "meta header version {} is not {META_VERSION}",
            header.version
        )));
    }
    if header.kind != ChecksumKind::Null && header.bytes_per_checksum == 0 {
        return Err(HdfsError::Protocol(
            "bytesPerChecksum must be non-zero".into(),
        ));
    }
    let width = header.kind.width();
    if width != 0 && !header.crcs.len().is_multiple_of(width) {
        return Err(HdfsError::Protocol(
            "checksum bytes are not a whole number of chunks".into(),
        ));
    }
    let mut out = Vec::with_capacity(META_HEADER_LEN + header.crcs.len());
    out.extend_from_slice(&header.version.to_be_bytes());
    out.push(type_id(header.kind));
    out.extend_from_slice(&header.bytes_per_checksum.to_be_bytes());
    out.extend_from_slice(&header.crcs);
    Ok(out)
}

pub fn read_meta(path: &Path) -> Result<MetaHeader, HdfsError> {
    let bytes =
        fs::read(path).map_err(|err| HdfsError::Protocol(format!("{}: {err}", path.display())))?;
    if bytes.len() < META_HEADER_LEN {
        return Err(HdfsError::Protocol(format!(
            "{} is shorter than a block meta header",
            path.display()
        )));
    }
    let version = i16::from_be_bytes([bytes[0], bytes[1]]);
    if version != META_VERSION {
        return Err(HdfsError::Protocol(format!(
            "{} meta version {version} is not {META_VERSION}",
            path.display()
        )));
    }
    let kind = kind_from_id(bytes[2])
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", path.display())))?;
    let bytes_per_checksum = u32::from_be_bytes([bytes[3], bytes[4], bytes[5], bytes[6]]);
    if kind != ChecksumKind::Null && bytes_per_checksum == 0 {
        return Err(HdfsError::Protocol(format!(
            "{} has bytesPerChecksum 0",
            path.display()
        )));
    }
    let crcs = bytes[META_HEADER_LEN..].to_vec();
    let width = kind.width();
    if width != 0 && !crcs.len().is_multiple_of(width) {
        return Err(HdfsError::Protocol(format!(
            "{} checksum trailer is not a whole number of chunks",
            path.display()
        )));
    }
    Ok(MetaHeader {
        version,
        kind,
        bytes_per_checksum,
        crcs,
    })
}

/// Read the `.meta` header and only the checksum bytes covering
/// `[crc_byte_off, crc_byte_off + crc_nbytes)`.
///
/// A ranged `OP_READ_BLOCK` needs that slice. Loading the whole trailer
/// allocates one checksum per chunk of the replica on every small read.
pub fn read_meta_crc_range(
    path: &Path,
    crc_byte_off: usize,
    crc_nbytes: usize,
) -> Result<(ChecksumKind, u32, Vec<u8>), HdfsError> {
    let mut file = File::open(path)
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", path.display())))?;
    let mut header = [0u8; META_HEADER_LEN];
    file.read_exact(&mut header)
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", path.display())))?;
    let version = i16::from_be_bytes([header[0], header[1]]);
    if version != META_VERSION {
        return Err(HdfsError::Protocol(format!(
            "{} meta version {version} is not {META_VERSION}",
            path.display()
        )));
    }
    let kind = kind_from_id(header[2])
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", path.display())))?;
    let bytes_per_checksum = u32::from_be_bytes([header[3], header[4], header[5], header[6]]);
    if kind != ChecksumKind::Null && bytes_per_checksum == 0 {
        return Err(HdfsError::Protocol(format!(
            "{} has bytesPerChecksum 0",
            path.display()
        )));
    }
    let meta_len = file
        .metadata()
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", path.display())))?
        .len();
    let trailer = meta_len.saturating_sub(META_HEADER_LEN as u64);
    let width = kind.width();
    if width != 0 && trailer % width as u64 != 0 {
        return Err(HdfsError::Protocol(format!(
            "{} checksum trailer is not a whole number of chunks",
            path.display()
        )));
    }
    if kind == ChecksumKind::Null || crc_nbytes == 0 {
        return Ok((kind, bytes_per_checksum, Vec::new()));
    }
    let start = META_HEADER_LEN as u64 + crc_byte_off as u64;
    let available = meta_len.saturating_sub(start);
    let take = (crc_nbytes as u64).min(available) as usize;
    let mut crcs = vec![0u8; take];
    if take > 0 {
        file.read_exact_at(&mut crcs, start)
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", path.display())))?;
    }
    Ok((kind, bytes_per_checksum, crcs))
}

/// Check the block bytes against the checksums stored in its `.meta` file.
pub fn verify_block(data: &Path, meta: &Path) -> Result<(), HdfsError> {
    let header = read_meta(meta)?;
    let file = File::open(data)
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", data.display())))?;
    if stored_checksums_match(file, header.kind, header.bytes_per_checksum, &header.crcs) {
        Ok(())
    } else {
        Err(HdfsError::Protocol(format!(
            "{} does not match {}",
            data.display(),
            meta.display()
        )))
    }
}

pub fn generation_from_meta_name(name: &str) -> Option<u64> {
    parse_meta_name(name).map(|(_, generation)| generation)
}

pub fn subdir_indexes(block_id: u64, layout_version: i32) -> Result<(u64, u64), HdfsError> {
    let mask = if layout_version <= LAYOUT_32_BY_32 {
        0x1f
    } else if layout_version == LAYOUT_BLOCK_ID {
        0x3f
    } else {
        return Err(HdfsError::Protocol(format!(
            "layout version {layout_version} has no block-id subdir rule"
        )));
    };
    Ok((((block_id >> 16) & mask), (block_id >> 8) & mask))
}

fn type_id(kind: ChecksumKind) -> u8 {
    match kind {
        ChecksumKind::Null => TYPE_NULL,
        ChecksumKind::Crc32 => TYPE_CRC32,
        ChecksumKind::Crc32c => TYPE_CRC32C,
    }
}

fn kind_from_id(id: u8) -> Result<ChecksumKind, HdfsError> {
    match id {
        TYPE_NULL => Ok(ChecksumKind::Null),
        TYPE_CRC32 => Ok(ChecksumKind::Crc32),
        TYPE_CRC32C => Ok(ChecksumKind::Crc32c),
        other => Err(HdfsError::Protocol(format!(
            "unsupported checksum type id {other}"
        ))),
    }
}

fn block_name(block_id: u64) -> String {
    format!("blk_{}", block_id as i64)
}

fn meta_name(block_id: u64, generation: u64) -> String {
    format!("blk_{}_{generation}.meta", block_id as i64)
}

fn create_new(path: &Path, bytes: &[u8]) -> Result<(), HdfsError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|err| {
            HdfsError::Protocol(format!("cannot create {}: {err}", parent.display()))
        })?;
    }
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|err| {
            if err.kind() == std::io::ErrorKind::AlreadyExists {
                HdfsError::Protocol(format!("refusing to rewrite {}", path.display()))
            } else {
                HdfsError::Protocol(format!("cannot create {}: {err}", path.display()))
            }
        })?;
    file.write_all(bytes)
        .map_err(|err| HdfsError::Protocol(format!("cannot write {}: {err}", path.display())))?;
    file.sync_all()
        .map_err(|err| HdfsError::Protocol(format!("cannot sync {}: {err}", path.display())))?;
    Ok(())
}

fn read_block_pools(root: &Path) -> Result<Vec<Pool>, HdfsError> {
    let current = root.join("current");
    let entries = fs::read_dir(&current)
        .map_err(|err| HdfsError::Protocol(format!("cannot read {}: {err}", current.display())))?;
    let mut pools = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|err| {
            HdfsError::Protocol(format!("cannot read {}: {err}", current.display()))
        })?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if !name.starts_with("BP-") {
            continue;
        }
        let file_type = entry.file_type().map_err(|err| {
            HdfsError::Protocol(format!("cannot stat {}: {err}", entry.path().display()))
        })?;
        if !file_type.is_dir() {
            continue;
        }
        let version_path = entry.path().join("current").join("VERSION");
        if !version_path.is_file() {
            continue;
        }
        let fields = load_properties(&version_path)?;
        let block_pool_id = require(&fields, "blockpoolID", &version_path)?.to_string();
        let layout_version = require_i32(&fields, "layoutVersion", &version_path)?;
        pools.push(Pool {
            block_pool_id,
            layout_version,
            namespace_id: optional_i32(&fields, "namespaceID"),
            c_time: optional_i64(&fields, "cTime"),
            current: entry.path().join("current"),
        });
    }
    pools.sort_by(|left, right| left.block_pool_id.cmp(&right.block_pool_id));
    Ok(pools)
}

fn scan_pool(
    pool: &Pool,
    replicas: &mut Vec<StoredReplica>,
    protected_ids: &mut BTreeSet<u64>,
) -> Result<(), HdfsError> {
    let mut finalized = Vec::new();
    collect_files(&pool.current.join("finalized"), true, &mut finalized)?;
    let mut rbw = Vec::new();
    collect_files(&pool.current.join("rbw"), false, &mut rbw)?;
    let (fin_orphan_data, mut fin_orphan_metas) = push_pairs(
        pool,
        ReplicaState::Finalized,
        &finalized,
        replicas,
        protected_ids,
    );
    let (rbw_orphan_data, mut rbw_orphan_metas) =
        push_pairs(pool, ReplicaState::Rbw, &rbw, replicas, protected_ids);

    // Reconcile a crash between renaming block data and .meta during append
    // reopen (data moved to rbw/, .meta still in finalized/) or finalize
    // (data moved to finalized/, .meta still in rbw/).
    for (block_id, data) in rbw_orphan_data {
        let Some(choices) = fin_orphan_metas.get_mut(&block_id) else {
            continue;
        };
        choices.sort_by_key(|(generation, _)| *generation);
        let Some((generation, old_meta)) = choices.last() else {
            continue;
        };
        let meta = match (data.parent(), old_meta.file_name()) {
            (Some(dir), Some(name)) => {
                let target = dir.join(name);
                if fs::rename(old_meta, &target).is_ok() {
                    target
                } else {
                    old_meta.clone()
                }
            }
            _ => old_meta.clone(),
        };
        let length = fs::metadata(&data).map(|m| m.len()).unwrap_or(0);
        replicas.push(StoredReplica {
            block_id,
            generation: *generation,
            length,
            state: ReplicaState::Rbw,
            block_pool_id: pool.block_pool_id.clone(),
            data,
            meta,
        });
    }
    for (block_id, data) in fin_orphan_data {
        let Some(mut choices) = rbw_orphan_metas.remove(&block_id) else {
            continue;
        };
        choices.sort_by_key(|(generation, _)| *generation);
        let Some((generation, old_meta)) = choices.last() else {
            continue;
        };
        let meta = match (data.parent(), old_meta.file_name()) {
            (Some(dir), Some(name)) => {
                let target = dir.join(name);
                if fs::rename(old_meta, &target).is_ok() {
                    target
                } else {
                    old_meta.clone()
                }
            }
            _ => old_meta.clone(),
        };
        let length = fs::metadata(&data).map(|m| m.len()).unwrap_or(0);
        replicas.push(StoredReplica {
            block_id,
            generation: *generation,
            length,
            state: ReplicaState::Finalized,
            block_pool_id: pool.block_pool_id.clone(),
            data,
            meta,
        });
    }
    // Reconcile a split-finalize crash after copy-on-write (or unmoved old
    // .meta) where finalized/ still has the previous generation's .meta while
    // rbw/ holds the newer .meta matching the finalized data file.
    for (block_id, mut choices) in rbw_orphan_metas {
        choices.sort_by_key(|(generation, _)| *generation);
        let Some((rbw_gen, rbw_meta)) = choices.last() else {
            continue;
        };
        let Some(fin) = replicas.iter_mut().find(|r| {
            r.block_id == block_id
                && r.state == ReplicaState::Finalized
                && r.block_pool_id == pool.block_pool_id
        }) else {
            continue;
        };
        if *rbw_gen <= fin.generation || verify_block(&fin.data, rbw_meta).is_err() {
            continue;
        }
        let meta = match (fin.data.parent(), rbw_meta.file_name()) {
            (Some(dir), Some(name)) => {
                let target = dir.join(name);
                if fs::rename(rbw_meta, &target).is_ok() {
                    remove_stale_meta(&fin.meta, &target);
                    target
                } else {
                    rbw_meta.clone()
                }
            }
            _ => rbw_meta.clone(),
        };
        fin.generation = *rbw_gen;
        fin.meta = meta;
    }
    Ok(())
}

struct FoundFile {
    name: String,
    path: PathBuf,
}

fn collect_files(dir: &Path, recurse: bool, out: &mut Vec<FoundFile>) -> Result<(), HdfsError> {
    if !dir.exists() {
        return Ok(());
    }
    let entries = fs::read_dir(dir)
        .map_err(|err| HdfsError::Protocol(format!("cannot read {}: {err}", dir.display())))?;
    for entry in entries {
        let entry = entry
            .map_err(|err| HdfsError::Protocol(format!("cannot read {}: {err}", dir.display())))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let path = entry.path();
        let file_type = entry
            .file_type()
            .map_err(|err| HdfsError::Protocol(format!("cannot stat {}: {err}", path.display())))?;
        if file_type.is_dir() {
            if recurse && name.starts_with("subdir") {
                collect_files(&path, true, out)?;
            }
            continue;
        }
        if file_type.is_file() || file_type.is_symlink() {
            out.push(FoundFile {
                name: name.to_string(),
                path,
            });
        }
    }
    Ok(())
}

type OrphanData = BTreeMap<u64, PathBuf>;
type OrphanMetas = BTreeMap<u64, Vec<(u64, PathBuf)>>;

fn push_pairs(
    pool: &Pool,
    state: ReplicaState,
    files: &[FoundFile],
    replicas: &mut Vec<StoredReplica>,
    protected_ids: &mut BTreeSet<u64>,
) -> (OrphanData, OrphanMetas) {
    let mut data_files: BTreeMap<u64, PathBuf> = BTreeMap::new();
    let mut metas: BTreeMap<u64, Vec<(u64, PathBuf)>> = BTreeMap::new();
    for file in files {
        if let Some(block_id) = parse_block_name(&file.name) {
            protected_ids.insert(block_id);
            data_files
                .entry(block_id)
                .or_insert_with(|| file.path.clone());
        } else if let Some((block_id, generation)) = parse_meta_name(&file.name) {
            protected_ids.insert(block_id);
            metas
                .entry(block_id)
                .or_default()
                .push((generation, file.path.clone()));
        }
    }
    let mut orphan_data = BTreeMap::new();
    for (block_id, data) in data_files {
        let Some(mut choices) = metas.remove(&block_id) else {
            orphan_data.insert(block_id, data);
            continue;
        };
        choices.sort_by_key(|(generation, _)| *generation);
        let Some((generation, meta)) = choices.last() else {
            orphan_data.insert(block_id, data);
            continue;
        };
        let length = fs::metadata(&data).map(|meta| meta.len()).unwrap_or(0);
        replicas.push(StoredReplica {
            block_id,
            generation: *generation,
            length,
            state,
            block_pool_id: pool.block_pool_id.clone(),
            data,
            meta: meta.clone(),
        });
    }
    (orphan_data, metas)
}

fn parse_block_id(text: &str) -> Option<u64> {
    let id = text.parse::<i64>().ok()?;
    (id != 0).then_some(id as u64)
}

fn parse_block_name(name: &str) -> Option<u64> {
    parse_block_id(name.strip_prefix("blk_")?)
}

fn parse_meta_name(name: &str) -> Option<(u64, u64)> {
    let rest = name.strip_prefix("blk_")?.strip_suffix(".meta")?;
    let (id, generation) = rest.rsplit_once('_')?;
    if generation.is_empty() || !generation.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    Some((parse_block_id(id)?, generation.parse().ok()?))
}

fn load_properties(path: &Path) -> Result<BTreeMap<String, String>, HdfsError> {
    let bytes = fs::read(path)
        .map_err(|err| HdfsError::Protocol(format!("cannot read {}: {err}", path.display())))?;
    let text = String::from_utf8(bytes).unwrap_or_else(|err| {
        err.into_bytes()
            .iter()
            .map(|byte| char::from(*byte))
            .collect()
    });
    Ok(parse_properties(&text))
}

fn parse_properties(text: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for line in logical_lines(text) {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with('!') {
            continue;
        }
        if let Some((key, value)) = split_property(trimmed) {
            map.insert(key, value);
        }
    }
    map
}

fn logical_lines(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut continuing = false;
    for raw in text.split('\n') {
        let raw = raw.trim_end_matches('\r');
        let piece = if continuing {
            raw.trim_start_matches([' ', '\t'])
        } else {
            raw
        };
        let (body, continues) = split_continuation(piece);
        current.push_str(body);
        if continues {
            continuing = true;
            continue;
        }
        out.push(std::mem::take(&mut current));
        continuing = false;
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

fn split_continuation(line: &str) -> (&str, bool) {
    let mut count = 0usize;
    for byte in line.bytes().rev() {
        if byte != b'\\' {
            break;
        }
        count += 1;
    }
    if count % 2 == 1 {
        (&line[..line.len() - 1], true)
    } else {
        (line, false)
    }
}

fn split_property(line: &str) -> Option<(String, String)> {
    let mut index = 0;
    let mut escaped = false;
    for ch in line.chars() {
        let width = ch.len_utf8();
        if escaped {
            escaped = false;
            index += width;
            continue;
        }
        if ch == '\\' {
            escaped = true;
            index += width;
            continue;
        }
        if ch == '=' || ch == ':' || ch == ' ' || ch == '\t' || ch == '\u{c}' {
            let key = unescape(&line[..index]);
            if key.is_empty() {
                return None;
            }
            let mut rest = &line[index + width..];
            if ch == ' ' || ch == '\t' || ch == '\u{c}' {
                rest = rest.trim_start_matches([' ', '\t', '\u{c}']);
                if rest.starts_with(['=', ':']) {
                    rest = &rest[1..];
                }
            }
            rest = rest.trim_start_matches([' ', '\t', '\u{c}']);
            return Some((key, unescape(rest)));
        }
        index += width;
    }
    let key = unescape(line);
    if key.is_empty() {
        None
    } else {
        Some((key, String::new()))
    }
}

fn unescape(raw: &str) -> String {
    let mut out = String::new();
    let mut chars = raw.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                let code = u32::from_str_radix(&hex, 16).unwrap_or(0);
                out.push(char::from_u32(code).unwrap_or('\u{fffd}'));
            }
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('t') => out.push('\t'),
            Some('f') => out.push('\u{c}'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    out
}

fn require<'a>(
    fields: &'a BTreeMap<String, String>,
    key: &str,
    path: &Path,
) -> Result<&'a str, HdfsError> {
    match fields.get(key).map(String::as_str) {
        Some(value) if !value.is_empty() => Ok(value),
        _ => Err(HdfsError::Protocol(format!(
            "{} is missing {key}",
            path.display()
        ))),
    }
}

fn require_i32(
    fields: &BTreeMap<String, String>,
    key: &str,
    path: &Path,
) -> Result<i32, HdfsError> {
    let raw = require(fields, key, path)?;
    raw.parse()
        .map_err(|_| HdfsError::Protocol(format!("{} {key} is not an integer", path.display())))
}

fn optional_i32(fields: &BTreeMap<String, String>, key: &str) -> Option<i32> {
    fields.get(key)?.parse().ok()
}

fn optional_i64(fields: &BTreeMap<String, String>, key: &str) -> Option<i64> {
    fields.get(key)?.parse().ok()
}

/// Fields and block bytes used by the layout tests.
#[cfg(test)]
pub(crate) struct SampleVolume {
    pub root: PathBuf,
    pub uuid: String,
    pub storage_id: String,
    pub cluster_id: String,
    pub pool_id: String,
    pub existing_id: u64,
    pub existing_generation: u64,
    pub existing_data: PathBuf,
    pub existing_meta: PathBuf,
    pub existing_bytes: Vec<u8>,
    pub rbw_id: u64,
    pub rbw_generation: u64,
}

#[cfg(test)]
pub(crate) fn write_sample_volume(root: &Path) -> SampleVolume {
    let uuid = "11111111-1111-4111-8111-111111111111".to_string();
    let storage_id = "DS-example".to_string();
    let cluster_id = "CID-example".to_string();
    let pool_id = "BP-200-192.0.2.20-2000".to_string();
    let existing_id = 76_288u64;
    let existing_generation = 1_239u64;
    let rbw_id = 42u64;
    let rbw_generation = 1_001u64;
    let existing_bytes = b"123456789".to_vec();
    fs::create_dir_all(root.join("current")).unwrap();
    fs::write(
        root.join("current").join("VERSION"),
        format!(
            "# sample Java storage\n\
             storageType=DATA_NODE\n\
             clusterID={cluster_id}\n\
             cTime=0\n\
             layoutVersion=-57\n\
             storageID={storage_id}\n\
             datanodeUuid={uuid}\n"
        ),
    )
    .unwrap();
    let current = root.join("current").join(&pool_id).join("current");
    fs::create_dir_all(&current).unwrap();
    fs::write(
        current.join("VERSION"),
        format!(
            "# block pool\n\
             namespaceID=200\n\
             cTime=0\n\
             layoutVersion=-58\n\
             blockpoolID={pool_id}\n"
        ),
    )
    .unwrap();
    let (outer, inner) = subdir_indexes(existing_id, -58).unwrap();
    let finalized = current
        .join("finalized")
        .join(format!("subdir{outer}"))
        .join(format!("subdir{inner}"));
    fs::create_dir_all(&finalized).unwrap();
    let existing_data = finalized.join(block_name(existing_id));
    let existing_meta = finalized.join(meta_name(existing_id, existing_generation));
    fs::write(&existing_data, &existing_bytes).unwrap();
    let crcs = checksum_bytes(ChecksumKind::Crc32c, 512, &existing_bytes);
    let meta = encode_meta(&MetaHeader {
        version: META_VERSION,
        kind: ChecksumKind::Crc32c,
        bytes_per_checksum: 512,
        crcs,
    })
    .unwrap();
    fs::write(&existing_meta, meta).unwrap();
    let rbw = current.join("rbw");
    fs::create_dir_all(&rbw).unwrap();
    let rbw_bytes = b"rbw-replica";
    fs::write(rbw.join(block_name(rbw_id)), rbw_bytes).unwrap();
    let rbw_crcs = checksum_bytes(ChecksumKind::Crc32c, 512, rbw_bytes);
    fs::write(
        rbw.join(meta_name(rbw_id, rbw_generation)),
        encode_meta(&MetaHeader {
            version: META_VERSION,
            kind: ChecksumKind::Crc32c,
            bytes_per_checksum: 512,
            crcs: rbw_crcs,
        })
        .unwrap(),
    )
    .unwrap();
    let previous = root
        .join("current")
        .join(&pool_id)
        .join("previous")
        .join("finalized")
        .join("subdir0")
        .join("subdir0");
    fs::create_dir_all(&previous).unwrap();
    fs::write(previous.join("blk_99"), b"old-rollback-snapshot").unwrap();
    fs::write(previous.join("blk_99_1.meta"), b"not-a-live-block").unwrap();
    SampleVolume {
        root: root.to_path_buf(),
        uuid,
        storage_id,
        cluster_id,
        pool_id,
        existing_id,
        existing_generation,
        existing_data,
        existing_meta,
        existing_bytes,
        rbw_id,
        rbw_generation,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-java-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn meta_crc_range_reads_only_the_requested_slice() {
        let dir = scratch("meta-range");
        let path = dir.join("blk_1_1.meta");
        let crcs: Vec<u8> = (0..32).collect();
        let encoded = encode_meta(&MetaHeader {
            version: META_VERSION,
            kind: ChecksumKind::Crc32c,
            bytes_per_checksum: 512,
            crcs: crcs.clone(),
        })
        .unwrap();
        fs::write(&path, encoded).unwrap();
        let (kind, bpc, slice) = read_meta_crc_range(&path, 8, 8).unwrap();
        assert_eq!(kind, ChecksumKind::Crc32c);
        assert_eq!(bpc, 512);
        assert_eq!(slice, crcs[8..16]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn properties_keep_continuations_and_unicode_escapes() {
        let parsed = parse_properties(
            "# comment\n\
             !also\n\
             \n\
             clusterID=CID\\u002dtest\n\
             datanodeUuid=aaaa\\\n\
             \tbbbb\n",
        );
        assert_eq!(
            parsed.get("clusterID").map(String::as_str),
            Some("CID-test")
        );
        assert_eq!(
            parsed.get("datanodeUuid").map(String::as_str),
            Some("aaaabbbb")
        );
    }

    #[test]
    fn meta_header_matches_the_crc32c_vector() {
        let crcs = checksum_bytes(ChecksumKind::Crc32c, 512, b"123456789");
        assert_eq!(crcs, 0xE306_9283u32.to_be_bytes());
        let encoded = encode_meta(&MetaHeader {
            version: META_VERSION,
            kind: ChecksumKind::Crc32c,
            bytes_per_checksum: 512,
            crcs,
        })
        .unwrap();
        assert_eq!(
            encoded,
            [
                0x00, 0x01, // version 1
                0x02, // CRC32C
                0x00, 0x00, 0x02, 0x00, // 512
                0xE3, 0x06, 0x92, 0x83,
            ]
        );
        let dir = scratch("meta");
        let data = dir.join("blk_1");
        let meta = dir.join("blk_1_1001.meta");
        fs::write(&data, b"123456789").unwrap();
        fs::write(&meta, &encoded).unwrap();
        verify_block(&data, &meta).unwrap();
        let mut flipped = fs::read(&data).unwrap();
        flipped[0] ^= 0xff;
        fs::write(&data, &flipped).unwrap();
        assert!(verify_block(&data, &meta).is_err());
        assert_eq!(fs::read(&meta).unwrap(), encoded);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn reader_reports_adopted_blocks_and_new_writes_stay_in_java_layout() {
        let dir = scratch("adopt");
        let sample = write_sample_volume(&dir);
        let volume = JavaVolume::open(&sample.root).unwrap();
        let identity = volume.identity().expect("formatted Java volume identity");
        assert_eq!(identity.datanode_uuid, sample.uuid);
        assert_eq!(identity.storage_id, sample.storage_id);
        assert_eq!(identity.cluster_id, sample.cluster_id);
        assert_eq!(identity.layout_version, -57);
        assert_eq!(identity.block_pools.len(), 1);
        assert_eq!(identity.block_pools[0].block_pool_id, sample.pool_id);
        assert_eq!(identity.block_pools[0].layout_version, -58);
        assert_eq!(identity.block_pools[0].namespace_id, Some(200));

        let listed = volume.replicas();
        assert!(listed.iter().all(|replica| replica.block_id != 99));
        let finalized = listed
            .iter()
            .find(|replica| replica.block_id == sample.existing_id)
            .unwrap();
        assert_eq!(finalized.state, ReplicaState::Finalized);
        assert_eq!(finalized.generation, sample.existing_generation);
        assert_eq!(finalized.length, sample.existing_bytes.len() as u64);
        assert_eq!(finalized.data, sample.existing_data);
        verify_block(&finalized.data, &finalized.meta).unwrap();
        let rbw = listed
            .iter()
            .find(|replica| replica.block_id == sample.rbw_id)
            .unwrap();
        assert_eq!(rbw.state, ReplicaState::Rbw);
        assert_eq!(rbw.generation, sample.rbw_generation);
        assert!(rbw.data.ends_with("rbw/blk_42"));
        verify_block(&rbw.data, &rbw.meta).unwrap();

        let before_data = fs::read(&sample.existing_data).unwrap();
        let before_meta = fs::read(&sample.existing_meta).unwrap();
        assert!(volume
            .write_new_block(sample.existing_id, 2_000, b"nope", ChecksumKind::Crc32c)
            .is_err());
        assert_eq!(fs::read(&sample.existing_data).unwrap(), before_data);
        assert_eq!(fs::read(&sample.existing_meta).unwrap(), before_meta);

        let new_id = 76_289u64;
        let new_bytes = b"written-by-rust";
        volume
            .write_new_block(new_id, 1_500, new_bytes, ChecksumKind::Crc32c)
            .unwrap();
        let (outer, inner) = subdir_indexes(new_id, -58).unwrap();
        let new_data = sample
            .root
            .join("current")
            .join(&sample.pool_id)
            .join("current")
            .join("finalized")
            .join(format!("subdir{outer}"))
            .join(format!("subdir{inner}"))
            .join(format!("blk_{new_id}"));
        let new_meta = new_data.with_file_name(format!("blk_{new_id}_1500.meta"));
        assert_eq!(fs::read(&new_data).unwrap(), new_bytes);
        verify_block(&new_data, &new_meta).unwrap();
        assert_eq!(fs::read(&sample.existing_data).unwrap(), before_data);
        assert_eq!(fs::read(&sample.existing_meta).unwrap(), before_meta);
        assert!(volume.is_protected(sample.existing_id));
        assert!(!volume.is_protected(new_id));
        drop(volume);

        let storage =
            crate::storage::BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
                .prepare()
                .unwrap();
        let replicas = crate::replica::ReplicaSet::new(storage);
        assert!(sample.existing_data.is_file());
        assert!(replicas
            .storage()
            .root()
            .join("current")
            .join(&sample.pool_id)
            .join("current")
            .join("rbw")
            .join("blk_42")
            .is_file());
        let report = replicas.block_report();
        let finalized = report
            .iter()
            .find(|block| block.block_id == sample.existing_id)
            .unwrap();
        assert_eq!(finalized.state, 0);
        assert_eq!(finalized.block_pool_id, sample.pool_id);
        let rbw = report
            .iter()
            .find(|block| block.block_id == sample.rbw_id)
            .unwrap();
        assert_eq!(rbw.state, 1);
        // Startup protection blocks rewrites, not a NameNode invalidation.
        assert!(replicas.storage().is_protected(sample.existing_id));
        assert!(replicas.invalidate(sample.existing_id));
        assert!(!sample.existing_data.exists());
        assert!(!sample.existing_meta.exists());
        assert!(replicas
            .block_report()
            .iter()
            .all(|block| block.block_id != sample.existing_id));
        let fresh = 76_290u64;
        replicas
            .storage()
            .write_new_block(fresh, 1_501, b"also-new")
            .unwrap();
        assert!(replicas.invalidate(fresh));
        assert!(replicas.storage().locate(fresh).is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn adopted_invalidate_checks_stamp_and_pool_after_a_refused_write() {
        let dir = scratch("adopted-invalidate-stamp");
        let sample = write_sample_volume(&dir);
        let storage =
            crate::storage::BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
                .prepare()
                .unwrap();
        let replicas = crate::replica::ReplicaSet::new(storage);
        let id = sample.existing_id;
        let stamp = sample.existing_generation;
        assert!(replicas.storage().is_protected(id));
        // A refused write of an adopted block records a pending generation.
        replicas.storage().note_generation(id, stamp + 50);

        // Wrong stamp: keep the replica, its meta, and its report entry.
        assert!(!replicas.invalidate_in_pool(&sample.pool_id, id, Some(1)));
        assert!(sample.existing_data.is_file());
        assert!(sample.existing_meta.is_file());
        assert!(replicas.storage().is_protected(id));
        assert!(replicas
            .block_report()
            .iter()
            .any(|block| block.block_id == id));

        // Wrong pool: keep the replica.
        assert!(!replicas.invalidate_in_pool("BP-other-pool", id, Some(stamp)));
        assert!(sample.existing_data.is_file());
        assert!(sample.existing_meta.is_file());

        // Matching stamp and pool: delete data and the real meta, drop the report entry.
        assert!(replicas.invalidate_in_pool(&sample.pool_id, id, Some(stamp)));
        assert!(!sample.existing_data.exists());
        assert!(!sample.existing_meta.exists());
        assert!(replicas
            .block_report()
            .iter()
            .all(|block| block.block_id != id));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn adopted_invalidate_removes_a_coexisting_rbw_meta_after_a_refused_write() {
        let dir = scratch("adopted-invalidate-coexist");
        let sample = write_sample_volume(&dir);
        let id = sample.existing_id;
        let stamp = sample.existing_generation;
        let rbw_dir = sample
            .root
            .join("current")
            .join(&sample.pool_id)
            .join("current")
            .join("rbw");
        let rbw_data = rbw_dir.join(block_name(id));
        let rbw_meta = rbw_dir.join(meta_name(id, stamp + 1));
        fs::copy(&sample.existing_data, &rbw_data).unwrap();
        fs::copy(&sample.existing_meta, &rbw_meta).unwrap();
        let storage =
            crate::storage::BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
                .prepare()
                .unwrap();
        let replicas = crate::replica::ReplicaSet::new(storage);
        replicas.storage().note_generation(id, stamp + 50);

        assert!(!replicas.invalidate_in_pool(&sample.pool_id, id, Some(1)));
        assert!(sample.existing_data.is_file());
        assert!(rbw_meta.is_file());

        // The RBW copy carries stamp + 1, which the NameNode did not name.
        // Only the finalized copy with the named stamp is removed.
        assert!(replicas.invalidate_in_pool(&sample.pool_id, id, Some(stamp)));
        assert!(!sample.existing_data.exists());
        assert!(!sample.existing_meta.exists());
        assert!(rbw_data.is_file());
        assert!(rbw_meta.is_file());
        assert!(replicas
            .block_report()
            .iter()
            .any(|block| block.block_id == id));

        // Naming the RBW stamp removes the RBW copy.
        assert!(replicas.invalidate_in_pool(&sample.pool_id, id, Some(stamp + 1)));
        assert!(!rbw_data.exists());
        assert!(!rbw_meta.exists());
        drop(replicas);

        // A restart must not adopt a leftover meta and refuse the block id.
        let storage =
            crate::storage::BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
                .prepare()
                .unwrap();
        assert!(!storage.is_protected(id));
        let _ = fs::remove_dir_all(&dir);
    }

    /// Native crash splits pair data and checksum across directories:
    /// append reopen leaves `rbw/<id>` with `blocks/<id>.chk`, split finalize
    /// leaves `blocks/<id>` with `rbw/<id>.chk`. A matching invalidation must
    /// delete both files of that one replica; a stale stamp or wrong pool
    /// must leave both.
    #[test]
    fn native_crash_split_invalidate_deletes_both_halves_of_the_replica() {
        let pool = "BP-200-192.0.2.20-2000";
        let id = 4_242u64;
        let stamp = 77u64;
        for append_reopen in [true, false] {
            for (request_pool, request_stamp, should_delete) in [
                (pool, stamp, true),
                (pool, stamp + 1, false),
                ("BP-other-pool", stamp, false),
            ] {
                let dir = scratch(&format!(
                    "native-crash-split-{append_reopen}-{request_stamp}-{should_delete}"
                ));
                let storage =
                    crate::storage::BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
                        .prepare_native()
                        .unwrap();
                let blocks = storage.root().join("blocks");
                let rbw = storage.root().join("rbw");
                fs::create_dir_all(&blocks).unwrap();
                fs::create_dir_all(&rbw).unwrap();
                let side = crate::replica::Sidecar {
                    generation: stamp,
                    kind: ChecksumKind::Crc32c,
                    bpc: 512,
                    len: 9,
                    crcs: checksum_bytes(ChecksumKind::Crc32c, 512, b"123456789"),
                    crc_base: 0,
                    block_pool_id: pool.to_string(),
                };
                let (mut data, mut meta) = if append_reopen {
                    (rbw.join(id.to_string()), blocks.join(format!("{id}.chk")))
                } else {
                    (blocks.join(id.to_string()), rbw.join(format!("{id}.chk")))
                };
                fs::write(&data, b"123456789").unwrap();
                crate::replica::write_sidecar(&meta, &side).unwrap();
                let replicas = crate::replica::ReplicaSet::new(storage);
                assert!(
                    replicas.locate(id).is_some(),
                    "split replica must be locatable before invalidation"
                );
                // Lookup finishes a split finalize, moving the checksum into blocks/.
                if !meta.exists() && blocks.join(format!("{id}.chk")).exists() {
                    meta = blocks.join(format!("{id}.chk"));
                }
                if !data.exists() && blocks.join(id.to_string()).exists() {
                    data = blocks.join(id.to_string());
                }
                replicas.invalidate_in_pool(request_pool, id, Some(request_stamp));
                if should_delete {
                    assert!(!data.exists(), "data left, append_reopen={append_reopen}");
                    assert!(
                        !meta.exists(),
                        "checksum left, append_reopen={append_reopen}"
                    );
                } else {
                    assert!(
                        data.is_file(),
                        "data deleted, append_reopen={append_reopen}"
                    );
                    assert!(
                        meta.is_file(),
                        "checksum deleted, append_reopen={append_reopen}"
                    );
                    assert!(replicas.locate(id).is_some());
                }
                drop(replicas);
                let _ = fs::remove_dir_all(&dir);
            }
        }
    }

    #[test]
    fn partial_invalidate_does_not_report_the_block_deleted_while_a_slot_remains() {
        let dir = scratch("partial-invalidate-ibr");
        let sample = write_sample_volume(&dir);
        let id = sample.existing_id;
        let stamp = sample.existing_generation;
        let rbw_dir = sample
            .root
            .join("current")
            .join(&sample.pool_id)
            .join("current")
            .join("rbw");
        let rbw_data = rbw_dir.join(block_name(id));
        let rbw_meta = rbw_dir.join(meta_name(id, stamp + 1));
        fs::copy(&sample.existing_data, &rbw_data).unwrap();
        fs::copy(&sample.existing_meta, &rbw_meta).unwrap();
        let storage =
            crate::storage::BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
                .prepare()
                .unwrap();
        let replicas = crate::replica::ReplicaSet::new(storage);
        let _wake = replicas.register_actor("test");
        let deleted = |replicas: &crate::replica::ReplicaSet| {
            replicas
                .take("test")
                .iter()
                .filter(|event| event.block_id == id && event.change == crate::BlockChange::Deleted)
                .count()
        };

        // Only the finalized copy (stamp) is removed; the RBW copy (stamp + 1) stays.
        assert!(replicas.invalidate_in_pool(&sample.pool_id, id, Some(stamp)));
        assert!(!sample.existing_data.exists());
        assert!(rbw_data.is_file());
        assert_eq!(
            deleted(&replicas),
            0,
            "a surviving slot must not be reported deleted"
        );

        // Removing the last slot reports the deletion once.
        assert!(replicas.invalidate_in_pool(&sample.pool_id, id, Some(stamp + 1)));
        assert!(!rbw_data.exists());
        assert_eq!(deleted(&replicas), 1);
        drop(replicas);
        let _ = fs::remove_dir_all(&dir);
    }

    /// Every combination of stored slot (finalized, RBW, both), pending
    /// generation (unset, set by a refused write), layout (Java, native),
    /// stamp (matching, stale) and pool (matching, wrong). Invalidation must
    /// delete exactly the stored replica files when stamp and pool match,
    /// and nothing otherwise.
    #[test]
    fn invalidate_matrix_over_slots_pending_generation_layout_stamp_and_pool() {
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Slots {
            Finalized,
            Rbw,
            Both,
        }
        // Stamp the invalidation names.
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Ask {
            Finalized,
            Rbw,
            Neither,
        }
        let mut failures = Vec::new();
        let mut cases = 0;
        for layout_java in [true, false] {
            for slots in [Slots::Finalized, Slots::Rbw, Slots::Both] {
                // RBW stamp offset from the finalized stamp; only meaningful for Both.
                for rbw_delta in [0u64, 1] {
                    if slots != Slots::Both && rbw_delta != 0 {
                        continue;
                    }
                    for pending in [false, true] {
                        for extra_meta in [false, true] {
                            if extra_meta && !layout_java {
                                continue;
                            }
                            for ask in [Ask::Finalized, Ask::Rbw, Ask::Neither] {
                                if ask == Ask::Rbw && (slots != Slots::Both || rbw_delta == 0) {
                                    continue;
                                }
                                for wrong_pool in [false, true] {
                                    cases += 1;
                                    let label = format!(
                                        "layout={} slots={slots:?} rbw_delta={rbw_delta} pending={pending} extra_meta={extra_meta} ask={ask:?} wrong_pool={wrong_pool}",
                                        if layout_java { "java" } else { "native" }
                                    );
                                    let dir = scratch(&format!("invalidate-matrix-{cases}"));
                                    let id = 76_288u64;
                                    let stamp = 1_239u64;
                                    let rbw_stamp = stamp + rbw_delta;
                                    let pool = "BP-200-192.0.2.20-2000".to_string();
                                    // (data, meta, stamp, is_rbw)
                                    let mut files: Vec<(PathBuf, PathBuf, u64, bool)> = Vec::new();
                                    let mut extra: Option<PathBuf> = None;
                                    let storage = if layout_java {
                                        let sample = write_sample_volume(&dir);
                                        let current = sample
                                            .root
                                            .join("current")
                                            .join(&sample.pool_id)
                                            .join("current");
                                        let rbw_dir = current.join("rbw");
                                        fs::remove_file(rbw_dir.join(block_name(sample.rbw_id)))
                                            .unwrap();
                                        fs::remove_file(
                                            rbw_dir.join(meta_name(
                                                sample.rbw_id,
                                                sample.rbw_generation,
                                            )),
                                        )
                                        .unwrap();
                                        let fin = (
                                            sample.existing_data.clone(),
                                            sample.existing_meta.clone(),
                                        );
                                        let rbw = (
                                            rbw_dir.join(block_name(id)),
                                            rbw_dir.join(meta_name(id, rbw_stamp)),
                                        );
                                        match slots {
                                            Slots::Finalized => {
                                                files.push((fin.0, fin.1, stamp, false));
                                            }
                                            Slots::Rbw => {
                                                fs::rename(&fin.0, &rbw.0).unwrap();
                                                fs::rename(&fin.1, &rbw.1).unwrap();
                                                files.push((rbw.0, rbw.1, stamp, true));
                                            }
                                            Slots::Both => {
                                                fs::copy(&fin.0, &rbw.0).unwrap();
                                                fs::copy(&fin.1, &rbw.1).unwrap();
                                                files.push((fin.0, fin.1, stamp, false));
                                                files.push((rbw.0, rbw.1, rbw_stamp, true));
                                            }
                                        }
                                        if extra_meta {
                                            // A lower-generation meta in the same directory,
                                            // which startup does not index.
                                            let anchor = &files[0];
                                            let path = anchor
                                                .1
                                                .parent()
                                                .unwrap()
                                                .join(meta_name(id, stamp - 5));
                                            fs::copy(&anchor.1, &path).unwrap();
                                            extra = Some(path);
                                        }
                                        crate::storage::BlockStorage::open(
                                            dir.to_string_lossy().to_string(),
                                            "CRC32C",
                                        )
                                        .prepare()
                                        .unwrap()
                                    } else {
                                        let storage = crate::storage::BlockStorage::open(
                                            dir.to_string_lossy().to_string(),
                                            "CRC32C",
                                        )
                                        .prepare_native()
                                        .unwrap();
                                        let blocks = storage.root().join("blocks");
                                        let rbw = storage.root().join("rbw");
                                        fs::create_dir_all(&blocks).unwrap();
                                        fs::create_dir_all(&rbw).unwrap();
                                        let side = |generation: u64| crate::replica::Sidecar {
                                            generation,
                                            kind: ChecksumKind::Crc32c,
                                            bpc: 512,
                                            len: 9,
                                            crcs: checksum_bytes(
                                                ChecksumKind::Crc32c,
                                                512,
                                                b"123456789",
                                            ),
                                            crc_base: 0,
                                            block_pool_id: pool.clone(),
                                        };
                                        let fin = (
                                            blocks.join(id.to_string()),
                                            blocks.join(format!("{id}.chk")),
                                        );
                                        let rb = (
                                            rbw.join(id.to_string()),
                                            rbw.join(format!("{id}.chk")),
                                        );
                                        let put = |pair: &(PathBuf, PathBuf), generation: u64| {
                                            fs::write(&pair.0, b"123456789").unwrap();
                                            crate::replica::write_sidecar(
                                                &pair.1,
                                                &side(generation),
                                            )
                                            .unwrap();
                                        };
                                        match slots {
                                            Slots::Finalized => {
                                                put(&fin, stamp);
                                                files.push((fin.0, fin.1, stamp, false));
                                            }
                                            Slots::Rbw => {
                                                put(&rb, stamp);
                                                files.push((rb.0, rb.1, stamp, true));
                                            }
                                            Slots::Both => {
                                                put(&fin, stamp);
                                                put(&rb, rbw_stamp);
                                                files.push((fin.0, fin.1, stamp, false));
                                                files.push((rb.0, rb.1, rbw_stamp, true));
                                            }
                                        }
                                        storage
                                    };
                                    let replicas = crate::replica::ReplicaSet::new(storage);
                                    if pending {
                                        replicas.storage().note_generation(id, stamp + 50);
                                    }
                                    let before_report = replicas
                                        .block_report()
                                        .iter()
                                        .any(|block| block.block_id == id);
                                    let request_pool = if wrong_pool {
                                        "BP-other-pool"
                                    } else {
                                        pool.as_str()
                                    };
                                    let request_stamp = match ask {
                                        Ask::Finalized => stamp,
                                        Ask::Rbw => rbw_stamp,
                                        Ask::Neither => stamp + 7,
                                    };
                                    replicas.invalidate_in_pool(
                                        request_pool,
                                        id,
                                        Some(request_stamp),
                                    );
                                    // Expected: a slot is deleted exactly when the pool
                                    // matches and the named stamp equals that slot's stamp.
                                    let mut expect_left = Vec::new();
                                    let mut deleted_slots = Vec::new();
                                    for (data, meta, slot_stamp, is_rbw) in &files {
                                        let deleted = !wrong_pool && *slot_stamp == request_stamp;
                                        if deleted {
                                            deleted_slots.push(*is_rbw);
                                        } else {
                                            expect_left.push(data.clone());
                                            expect_left.push(meta.clone());
                                        }
                                    }
                                    let mut left = Vec::new();
                                    for (data, meta, _, _) in &files {
                                        for p in [data, meta] {
                                            if p.exists() {
                                                left.push(p.clone());
                                            }
                                        }
                                    }
                                    let survivors = files.len() - deleted_slots.len();
                                    let after_report = replicas
                                        .block_report()
                                        .iter()
                                        .any(|block| block.block_id == id);
                                    // An unindexed extra meta goes only with the slot in
                                    // its own directory.
                                    let extra_should_stay = extra.as_ref().map(|_| {
                                        let extra_is_rbw = files[0].3;
                                        !deleted_slots.contains(&extra_is_rbw)
                                    });
                                    let extra_stays = extra.as_ref().map(|p| p.exists());
                                    drop(replicas);
                                    // Restart: the id is protected again only if some
                                    // file of it is still on disk.
                                    let reopened = if layout_java {
                                        crate::storage::BlockStorage::open(
                                            dir.to_string_lossy().to_string(),
                                            "CRC32C",
                                        )
                                        .prepare()
                                        .unwrap()
                                    } else {
                                        crate::storage::BlockStorage::open(
                                            dir.to_string_lossy().to_string(),
                                            "CRC32C",
                                        )
                                        .prepare_native()
                                        .unwrap()
                                    };
                                    let protected_after_restart =
                                        layout_java && reopened.is_protected(id);
                                    let any_left = !left.is_empty() || extra_stays == Some(true);
                                    let ok = before_report
                                        && left == expect_left
                                        && after_report == (survivors > 0)
                                        && extra_stays == extra_should_stay
                                        && (!layout_java || protected_after_restart == any_left);
                                    if !ok {
                                        failures.push(format!(
                                            "{label}: before_report={before_report} left={:?} expected={:?} after_report={after_report} survivors={survivors} extra_stays={extra_stays:?} extra_should_stay={extra_should_stay:?} protected_after_restart={protected_after_restart}",
                                            left.iter().map(|p| p.display().to_string()).collect::<Vec<_>>(),
                                            expect_left.iter().map(|p| p.display().to_string()).collect::<Vec<_>>(),
                                        ));
                                    }
                                    drop(reopened);
                                    let _ = fs::remove_dir_all(&dir);
                                }
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(cases, 108);
        assert!(
            failures.is_empty(),
            "{} of {cases} cases wrong:\n{}",
            failures.len(),
            failures.join("\n")
        );
    }

    #[test]
    fn replica_cache_is_removed_without_touching_block_files() {
        let dir = scratch("replicas");
        let sample = write_sample_volume(&dir);
        let current = sample
            .root
            .join("current")
            .join(&sample.pool_id)
            .join("current");
        let cache = current.join("replicas");
        let tmp = current.join("replicas.tmp");
        fs::write(&cache, b"stale java replica cache").unwrap();
        fs::write(&tmp, b"partial").unwrap();
        let before = fs::read(&sample.existing_data).unwrap();
        let volume = JavaVolume::open(&sample.root).unwrap();
        assert!(!cache.exists());
        assert!(!tmp.exists());
        assert_eq!(fs::read(&sample.existing_data).unwrap(), before);
        assert!(sample.existing_meta.is_file());
        fs::write(&cache, b"recreated while rust is up").unwrap();
        drop(volume);
        assert!(!cache.exists());
        assert_eq!(fs::read(&sample.existing_data).unwrap(), before);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn in_use_lock_excludes_another_process() {
        if std::env::var_os("HDFS_RS_LOCK_PROBE").is_some() {
            let root = std::env::var("HDFS_RS_LOCK_DIR").unwrap();
            let opened = JavaVolume::open(Path::new(&root));
            let expect_locked =
                std::env::var("HDFS_RS_LOCK_EXPECT").ok().as_deref() == Some("locked");
            let matched = if expect_locked {
                opened.is_err()
            } else {
                opened.is_ok()
            };
            std::process::exit(if matched { 0 } else { 2 });
        }
        let dir = scratch("lock");
        let sample = write_sample_volume(&dir);
        let volume = JavaVolume::open(&sample.root).unwrap();
        let locked = probe_lock(&sample.root, "locked");
        assert!(locked.success(), "a second process opened a locked volume");
        assert!(sample.existing_data.is_file());
        drop(volume);
        let free = probe_lock(&sample.root, "free");
        assert!(free.success(), "the volume stayed locked after shutdown");
        let _ = fs::remove_dir_all(&dir);
    }

    fn probe_lock(root: &Path, expect: &str) -> std::process::ExitStatus {
        std::process::Command::new(std::env::current_exe().unwrap())
            .arg("java_layout::tests::in_use_lock_excludes_another_process")
            .arg("--exact")
            .env("HDFS_RS_LOCK_PROBE", "1")
            .env("HDFS_RS_LOCK_EXPECT", expect)
            .env("HDFS_RS_LOCK_DIR", root)
            .status()
            .unwrap()
    }

    #[test]
    fn erasure_coding_ids_use_javas_signed_file_name() {
        let dir = scratch("ec-id");
        let sample = write_sample_volume(&dir);
        let before = fs::read(&sample.existing_data).unwrap();
        let before_meta = fs::read(&sample.existing_meta).unwrap();
        let id = (-9_223_372_036_854_775_792i64) as u64;
        assert_eq!(block_name(id), "blk_-9223372036854775792");
        assert_ne!(block_name(id), "blk_9223372036854775824");
        assert_eq!(parse_block_name("blk_-9223372036854775792"), Some(id));
        assert_eq!(
            parse_meta_name("blk_-9223372036854775792_1004.meta"),
            Some((id, 1004))
        );
        assert_eq!(parse_block_name("blk_76288"), Some(76_288));
        let volume = JavaVolume::open(&sample.root).unwrap();
        volume
            .write_new_block(id, 1004, b"ec-block", ChecksumKind::Crc32c)
            .unwrap();
        let (outer, inner) = subdir_indexes(id, -58).unwrap();
        let data = sample
            .root
            .join("current")
            .join(&sample.pool_id)
            .join("current")
            .join("finalized")
            .join(format!("subdir{outer}"))
            .join(format!("subdir{inner}"))
            .join("blk_-9223372036854775792");
        assert!(data.is_file());
        assert!(!data.with_file_name("blk_9223372036854775824").exists());
        drop(volume);
        let again = JavaVolume::open(&sample.root).unwrap();
        let found = again
            .replicas()
            .into_iter()
            .find(|replica| replica.block_id == id)
            .unwrap();
        assert_eq!(found.generation, 1004);
        assert_eq!(fs::read(&found.data).unwrap(), b"ec-block");
        assert_eq!(fs::read(&sample.existing_data).unwrap(), before);
        assert_eq!(fs::read(&sample.existing_meta).unwrap(), before_meta);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn subdir_mask_follows_the_layout_version() {
        assert_eq!(subdir_indexes(76_288, -57).unwrap(), (1, 10));
        assert_eq!(subdir_indexes(76_288, -58).unwrap(), (1, 10));
        assert_eq!(subdir_indexes(76_288, -56).unwrap(), (1, 42));
        assert!(subdir_indexes(76_288, -55).is_err());
    }

    #[test]
    fn scan_pool_recovers_split_reopen_and_finalize_crashes() {
        let dir = scratch("split-reopen-finalize");
        let sample = write_sample_volume(&dir);
        let volume = JavaVolume::open(&sample.root).unwrap();
        volume
            .write_new_block(2001, 1001, b"reopen-crash-data", ChecksumKind::Crc32c)
            .unwrap();
        volume
            .write_new_block(2002, 1002, b"finalize-crash-data", ChecksumKind::Crc32c)
            .unwrap();
        let r1 = volume.locate(2001).unwrap();
        let r2 = volume.locate(2002).unwrap();
        let rbw_dir = sample
            .root
            .join("current")
            .join(&sample.pool_id)
            .join("current")
            .join("rbw");
        fs::create_dir_all(&rbw_dir).unwrap();
        drop(volume);

        // Crash 1 (split-reopen): block 2001 data moved to rbw/, .meta still in finalized/.
        fs::rename(&r1.data, rbw_dir.join(r1.data.file_name().unwrap())).unwrap();
        // Crash 2 (split-finalize): block 2002 data in finalized/, .meta still in rbw/.
        fs::rename(&r2.meta, rbw_dir.join(r2.meta.file_name().unwrap())).unwrap();

        let reopened = JavaVolume::open(&sample.root).unwrap();
        let got1 = reopened
            .locate(2001)
            .expect("split-reopen block 2001 must not be lost on restart");
        assert_eq!(got1.state, ReplicaState::Rbw);
        assert_eq!(got1.generation, 1001);
        assert_eq!(fs::read(&got1.data).unwrap(), b"reopen-crash-data");

        let got2 = reopened
            .locate(2002)
            .expect("split-finalize block 2002 must not be lost on restart");
        assert_eq!(got2.state, ReplicaState::Finalized);
        assert_eq!(got2.generation, 1002);
        assert_eq!(fs::read(&got2.data).unwrap(), b"finalize-crash-data");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn scan_pool_recovers_cow_split_finalize_with_stale_finalized_meta() {
        let dir = scratch("cow-split-finalize");
        let sample = write_sample_volume(&dir);
        let volume = JavaVolume::open(&sample.root).unwrap();
        volume
            .write_new_block(2003, 1001, b"initial-bytes", ChecksumKind::Crc32c)
            .unwrap();
        let r3 = volume.locate(2003).unwrap();
        let rbw_dir = sample
            .root
            .join("current")
            .join(&sample.pool_id)
            .join("current")
            .join("rbw");
        fs::create_dir_all(&rbw_dir).unwrap();
        drop(volume);

        // Simulate COW append finalize crash: finalized/blk_2003 has the new
        // appended bytes, finalized/blk_2003_1001.meta is still there, and
        // rbw/blk_2003_1002.meta holds the matching new CRCs.
        let appended = b"initial-bytes-plus-appended";
        fs::write(&r3.data, appended).unwrap();
        let new_meta = encode_meta(&MetaHeader {
            version: 1,
            kind: ChecksumKind::Crc32c,
            bytes_per_checksum: 512,
            crcs: crate::checksum::checksum_bytes(ChecksumKind::Crc32c, 512, appended),
        })
        .unwrap();
        let rbw_meta = rbw_dir.join("blk_2003_1002.meta");
        fs::write(&rbw_meta, &new_meta).unwrap();

        let reopened = JavaVolume::open(&sample.root).unwrap();
        let got = reopened
            .locate(2003)
            .expect("COW split-finalize block must recover");
        assert_eq!(got.state, ReplicaState::Finalized);
        assert_eq!(got.generation, 1002);
        assert_eq!(got.length, appended.len() as u64);
        verify_block(&got.data, &got.meta).expect("recovered meta must verify finalized bytes");
        assert!(!r3.meta.exists(), "stale finalized meta should be removed");
        assert!(!rbw_meta.exists(), "rbw meta should be moved to finalized/");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cow_append_crash_recovery_prefers_rbw_over_stale_finalized_longer_and_equal() {
        let dir = scratch("cow-append-crash-rec");
        let sample = write_sample_volume(&dir);
        let volume = JavaVolume::open(&sample.root).unwrap();
        // Case 1: recovery length is longer than old finalized copy
        volume
            .write_new_block(3001, 1001, b"old-ten-by", ChecksumKind::Crc32c)
            .unwrap();
        let fin1 = volume.locate(3001).unwrap();
        let snap1 = dir.join("snap-3001");
        fs::hard_link(&fin1.data, &snap1).unwrap();
        let rbw_dir = sample
            .root
            .join("current")
            .join(&sample.pool_id)
            .join("current")
            .join("rbw");
        fs::create_dir_all(&rbw_dir).unwrap();
        let rbw1_data = rbw_dir.join("blk_3001");
        let rbw1_meta = rbw_dir.join("blk_3001_1002.meta");
        fs::write(&rbw1_data, b"old-ten-by+appended!").unwrap();
        let crcs1 = checksum_bytes(
            ChecksumKind::Crc32c,
            DEFAULT_BYTES_PER_CHECKSUM,
            b"old-ten-by+appended!",
        );
        fs::write(
            &rbw1_meta,
            encode_meta(&MetaHeader {
                version: META_VERSION,
                kind: ChecksumKind::Crc32c,
                bytes_per_checksum: DEFAULT_BYTES_PER_CHECKSUM,
                crcs: crcs1,
            })
            .unwrap(),
        )
        .unwrap();

        // Case 2: recovery length equals old finalized copy, but RBW has newer gen + updated bytes
        volume
            .write_new_block(3002, 1001, b"stale-copy", ChecksumKind::Crc32c)
            .unwrap();
        let fin2 = volume.locate(3002).unwrap();
        let snap2 = dir.join("snap-3002");
        fs::hard_link(&fin2.data, &snap2).unwrap();
        let rbw2_data = rbw_dir.join("blk_3002");
        let rbw2_meta = rbw_dir.join("blk_3002_1002.meta");
        fs::write(&rbw2_data, b"fresh-copy").unwrap();
        let crcs2 = checksum_bytes(
            ChecksumKind::Crc32c,
            DEFAULT_BYTES_PER_CHECKSUM,
            b"fresh-copy",
        );
        fs::write(
            &rbw2_meta,
            encode_meta(&MetaHeader {
                version: META_VERSION,
                kind: ChecksumKind::Crc32c,
                bytes_per_checksum: DEFAULT_BYTES_PER_CHECKSUM,
                crcs: crcs2,
            })
            .unwrap(),
        )
        .unwrap();
        drop(volume);

        // Simulate restart -> scan_pool sees both finalized and rbw
        let reopened = JavaVolume::open(&sample.root).unwrap();
        assert_eq!(
            reopened.locate_for_recovery(3001).unwrap().state,
            ReplicaState::Rbw
        );
        assert_eq!(
            reopened.locate_for_recovery(3002).unwrap().state,
            ReplicaState::Rbw
        );

        let rec1 = reopened.recover_rbw(3001, 1003, 20).unwrap();
        assert_eq!(rec1.state, ReplicaState::Finalized);
        assert_eq!(rec1.generation, 1003);
        assert_eq!(rec1.length, 20);
        assert_eq!(fs::read(&rec1.data).unwrap(), b"old-ten-by+appended!");
        verify_block(&rec1.data, &rec1.meta).unwrap();
        // Snapshot hard link must remain completely untouched
        assert_eq!(fs::read(&snap1).unwrap(), b"old-ten-by");

        let rec2 = reopened.recover_rbw(3002, 1003, 10).unwrap();
        assert_eq!(rec2.state, ReplicaState::Finalized);
        assert_eq!(rec2.generation, 1003);
        assert_eq!(fs::read(&rec2.data).unwrap(), b"fresh-copy");
        verify_block(&rec2.data, &rec2.meta).unwrap();
        assert_eq!(fs::read(&snap2).unwrap(), b"stale-copy");

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn midblock_truncate_inplace_hardlink_break_and_copy_on_truncate() {
        let dir = scratch("midblock-truncate");
        let sample = write_sample_volume(&dir);
        let volume = JavaVolume::open(&sample.root).unwrap();

        // 1. In-place mid-block truncate across chunk boundary (2000 B -> 777 B -> 512 B -> 100 B)
        let payload: Vec<u8> = (0..2000u32).map(|i| (i % 251) as u8).collect();
        volume
            .write_new_block(4001, 1001, &payload, ChecksumKind::Crc32c)
            .unwrap();
        for (gen, len) in [(1002u64, 777u64), (1003, 512), (1004, 100)] {
            let updated = volume
                .recover_or_truncate(4001, gen, len, None, true)
                .unwrap();
            assert_eq!(updated.state, ReplicaState::Finalized);
            assert_eq!(updated.generation, gen);
            assert_eq!(updated.length, len);
            assert_eq!(fs::read(&updated.data).unwrap(), &payload[..len as usize]);
            verify_block(&updated.data, &updated.meta).unwrap();
        }

        // 2. Hard-linked finalized block breaks hard links on in-place truncate
        volume
            .write_new_block(4002, 1001, &payload, ChecksumKind::Crc32c)
            .unwrap();
        let orig2 = volume.locate(4002).unwrap();
        let link2 = dir.join("link-4002");
        fs::hard_link(&orig2.data, &link2).unwrap();
        let trunc2 = volume
            .recover_or_truncate(4002, 1002, 333, None, true)
            .unwrap();
        assert_eq!(fs::read(&trunc2.data).unwrap(), &payload[..333]);
        verify_block(&trunc2.data, &trunc2.meta).unwrap();
        assert_eq!(fs::read(&link2).unwrap(), payload);

        // 3. Copy-on-truncate leaves old block untouched and creates valid new block
        volume
            .write_new_block(4003, 1001, &payload, ChecksumKind::Crc32c)
            .unwrap();
        let cot = volume
            .recover_or_truncate(4003, 1005, 600, Some(4004), true)
            .unwrap();
        assert_eq!(cot.block_id, 4004);
        assert_eq!(cot.generation, 1005);
        assert_eq!(cot.length, 600);
        assert_eq!(fs::read(&cot.data).unwrap(), &payload[..600]);
        verify_block(&cot.data, &cot.meta).unwrap();
        // Idempotent retry succeeds
        let cot_retry = volume
            .recover_or_truncate(4003, 1005, 600, Some(4004), true)
            .unwrap();
        assert_eq!(cot_retry.block_id, 4004);
        // Old block is completely untouched
        let old3 = volume.locate(4003).unwrap();
        assert_eq!(old3.generation, 1001);
        assert_eq!(old3.length, 2000);
        assert_eq!(fs::read(&old3.data).unwrap(), payload);
        verify_block(&old3.data, &old3.meta).unwrap();
        drop(volume);

        // Restart verification
        let reopened = JavaVolume::open(&sample.root).unwrap();
        assert_eq!(reopened.locate(4001).unwrap().length, 100);
        assert_eq!(reopened.locate(4002).unwrap().length, 333);
        assert_eq!(reopened.locate(4003).unwrap().length, 2000);
        assert_eq!(reopened.locate(4004).unwrap().length, 600);
        let _ = fs::remove_dir_all(&dir);
    }
    #[test]
    fn inplace_truncate_crash_after_set_len_rewrites_stale_meta_on_retry() {
        let dir =
            std::env::temp_dir().join(format!("hdfs-rs-jl-trunc-crash-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let _sample = write_sample_volume(&dir);
        let vol = JavaVolume::open(&dir).unwrap();
        let payload: Vec<u8> = (0..1500u32).map(|i| (i % 211) as u8).collect();
        vol.write_new_block(8801, 1001, &payload, ChecksumKind::Crc32c)
            .unwrap();
        let orig = vol.locate(8801).unwrap();
        // Simulate crash right after set_len(400) and before rewrite_meta_checksums_to:
        // data is 400 bytes, while .meta still holds 1500-byte CRCs at gen 1001.
        let f = OpenOptions::new().write(true).open(&orig.data).unwrap();
        f.set_len(400).unwrap();
        f.sync_all().unwrap();
        drop(f);

        // Reopen volume (simulating DataNode restart) and retry truncate recovery at gen 1003.
        let vol2 = JavaVolume::open(&dir).unwrap();
        let recovered = vol2
            .recover_or_truncate(8801, 1003, 400, None, true)
            .unwrap();
        assert_eq!(recovered.length, 400);
        assert_eq!(recovered.generation, 1003);
        verify_block(&recovered.data, &recovered.meta).expect("rewritten meta must verify");

        // Stale copy-on-truncate genstamp (< source.generation) must be rejected.
        assert!(vol2
            .recover_or_truncate(8801, 1002, 200, Some(8802), true)
            .is_err());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn java_truncate_crash_matrix_all_durable_steps() {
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
            // In-place (unlinked): set_len, meta tmp write, meta rename, remove stale meta
            Case {
                mode: Mode::InPlace,
                fail_point: "java_inplace_after_set_len",
            },
            Case {
                mode: Mode::InPlace,
                fail_point: "java_meta_after_tmp_write",
            },
            Case {
                mode: Mode::InPlace,
                fail_point: "java_meta_after_rename",
            },
            Case {
                mode: Mode::InPlace,
                fail_point: "java_inplace_after_remove_stale_meta",
            },
            // In-place (hard-linked): copy prefix tmp write, copy prefix rename, meta tmp/rename, remove stale meta
            Case {
                mode: Mode::InPlaceHardLinked,
                fail_point: "java_copy_prefix_after_tmp_write",
            },
            Case {
                mode: Mode::InPlaceHardLinked,
                fail_point: "java_copy_prefix_after_rename",
            },
            Case {
                mode: Mode::InPlaceHardLinked,
                fail_point: "java_meta_after_tmp_write",
            },
            Case {
                mode: Mode::InPlaceHardLinked,
                fail_point: "java_meta_after_rename",
            },
            Case {
                mode: Mode::InPlaceHardLinked,
                fail_point: "java_inplace_after_remove_stale_meta",
            },
            // Copy-on-truncate: data tmp write, data rename, meta tmp write, meta rename
            Case {
                mode: Mode::CopyOnTruncate,
                fail_point: "java_copy_prefix_after_tmp_write",
            },
            Case {
                mode: Mode::CopyOnTruncate,
                fail_point: "java_copy_prefix_after_rename",
            },
            Case {
                mode: Mode::CopyOnTruncate,
                fail_point: "java_meta_after_tmp_write",
            },
            Case {
                mode: Mode::CopyOnTruncate,
                fail_point: "java_meta_after_rename",
            },
        ];

        let payload: Vec<u8> = (0..4096u32).map(|i| ((i * 31 + 7) % 251) as u8).collect();
        let target_len: u64 = 1337; // past two 512-byte checksum chunks + partial tail

        for (idx, case) in cases.iter().enumerate() {
            let dir = std::env::temp_dir().join(format!(
                "hdfs-rs-java-crash-matrix-{}-{idx}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&dir);
            let _sample = write_sample_volume(&dir);
            let vol = JavaVolume::open(&dir).unwrap();
            let block_id = 9100 + (idx as u64) * 10;
            let new_block_id = match case.mode {
                Mode::CopyOnTruncate => Some(block_id + 1),
                _ => None,
            };
            vol.write_new_block(block_id, 1001, &payload, ChecksumKind::Crc32c)
                .unwrap();
            let orig = vol.locate(block_id).unwrap();
            let hardlink_copy = dir.join("snap_hardlink");
            if matches!(case.mode, Mode::InPlaceHardLinked) {
                fs::hard_link(&orig.data, &hardlink_copy).unwrap();
            }

            // Arm fail-point and run first attempt (must fail with injected crash).
            JAVA_CRASH_POINT.with(|slot| *slot.borrow_mut() = Some(case.fail_point));
            let first = vol.recover_or_truncate(block_id, 1002, target_len, new_block_id, true);
            JAVA_CRASH_POINT.with(|slot| *slot.borrow_mut() = None);
            assert!(
                first.is_err(),
                "case {idx} ({:?} / {}) should have hit injected crash",
                case.mode,
                case.fail_point
            );

            // Simulate DataNode restart by reopening the volume from disk, then retry with higher genstamp.
            let vol_restarted = JavaVolume::open(&dir).unwrap();
            let recovered = vol_restarted
                .recover_or_truncate(block_id, 1003, target_len, new_block_id, true)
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
            verify_block(&recovered.data, &recovered.meta).unwrap_or_else(|e| {
                panic!(
                    "case {idx} ({:?} / {}) checksum verification failed: {e}",
                    case.mode, case.fail_point
                )
            });
            let got_bytes = fs::read(&recovered.data).unwrap();
            assert_eq!(got_bytes.as_slice(), &payload[..target_len as usize]);

            // Verify snapshot preservation for hard-linked in-place and copy-on-truncate.
            match case.mode {
                Mode::InPlaceHardLinked => {
                    assert_eq!(fs::read(&hardlink_copy).unwrap(), payload);
                }
                Mode::CopyOnTruncate => {
                    let src_after = vol_restarted.locate(block_id).unwrap();
                    assert_eq!(src_after.length, payload.len() as u64);
                    assert_eq!(src_after.generation, 1001);
                    verify_block(&src_after.data, &src_after.meta).unwrap();
                    assert_eq!(fs::read(&src_after.data).unwrap(), payload);
                }
                Mode::InPlace => {}
            }
            let _ = fs::remove_dir_all(&dir);
        }
    }
}
