//! Local block storage.
//!
//! Fresh directories and directories with `current/VERSION` use the Hadoop 3.5.0
//! Java DataNode layout (`java_layout`). Existing legacy native directories
//! (containing `dnid`, `blocks/`, or `rbw/` without `current/VERSION`) stay on
//! the legacy native layout so existing data is never migrated or lost. The Java
//! directory `/var/lib/hadoop-hdfs/data` is still refused unless it already
//! has that VERSION file, including paths that only look different until
//! they are canonicalized.

use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use hdfs_proto::vendor::hadoop::hdfs::StorageTypeProto;
use hdfs_proto::HdfsError;

use crate::checksum::ChecksumKind;
use crate::java_layout::{JavaIdentity, JavaVolume, StoredReplica};

pub const JAVA_DATA_DIR: &str = "/var/lib/hadoop-hdfs/data";

#[derive(Clone, Debug)]
enum Layout {
    Native,
    Java(JavaVolume),
}

#[derive(Clone, Debug)]
pub struct BlockStorage {
    data_dir: String,
    checksum: String,
    root: PathBuf,
    storage_type: StorageTypeProto,
    layout: Layout,
    disk: Arc<Mutex<()>>,
    epoch: Arc<AtomicU64>,
    disk_space: crate::disk_space::DiskSpace,
}

impl BlockStorage {
    #[must_use]
    pub fn open(data_dir: impl Into<String>, checksum: impl Into<String>) -> Self {
        let data_dir = data_dir.into();
        let root = lexical_data_path(&data_dir);
        let storage_type = parse_storage_type(&data_dir);
        Self {
            data_dir,
            checksum: checksum.into(),
            root,
            storage_type,
            layout: Layout::Native,
            disk: Arc::new(Mutex::new(())),
            epoch: Arc::new(AtomicU64::new(0)),
            disk_space: crate::disk_space::DiskSpace::default(),
        }
    }

    /// Create the directory, resolve symlinks, and select the on-disk layout:
    /// - `current/VERSION` exists: open existing Hadoop 3.5.0 Java volume.
    /// - Legacy native markers (`dnid`, `blocks/`, or `rbw/`) exist: stay on
    ///   legacy native layout without migrating live data.
    /// - Fresh / empty directory: default to the Hadoop 3.5.0 Java layout
    ///   (formatted once the NameNode handshake supplies namespace info).
    ///
    /// A Java data directory (`/var/lib/hadoop-hdfs/data`) without
    /// `current/VERSION` is still refused and is not created.
    pub fn prepare(&self) -> Result<Self, HdfsError> {
        let root = prepare_data_root(&self.data_dir)?;
        let layout = if root.join("current").join("VERSION").is_file() {
            Layout::Java(JavaVolume::open(&root)?)
        } else if is_existing_native_dir(&root) {
            Layout::Native
        } else {
            Layout::Java(JavaVolume::open_unformatted(&root)?)
        };
        Ok(Self {
            data_dir: root.display().to_string(),
            checksum: self.checksum.clone(),
            root,
            storage_type: self.storage_type,
            layout,
            disk: self.disk.clone(),
            epoch: self.epoch.clone(),
            disk_space: self.disk_space.clone(),
        })
    }

    /// Explicitly prepare a directory using the legacy native layout.
    /// Used by tests that exercise legacy native-layout compatibility.
    #[cfg(test)]
    pub fn prepare_native(&self) -> Result<Self, HdfsError> {
        let root = prepare_data_root(&self.data_dir)?;
        Ok(Self {
            data_dir: root.display().to_string(),
            checksum: self.checksum.clone(),
            root,
            storage_type: self.storage_type,
            layout: Layout::Native,
            disk: self.disk.clone(),
            epoch: self.epoch.clone(),
            disk_space: self.disk_space.clone(),
        })
    }

    /// Format a fresh Java volume (or validate an already-formatted one) using
    /// the NameNode handshake fields. No-op on legacy native volumes.
    pub fn format_java(
        &self,
        datanode_uuid: &str,
        storage_id: &str,
        cluster_id: &str,
        namespace_id: i32,
        block_pool_id: &str,
        c_time: i64,
    ) -> Result<(), HdfsError> {
        if let Layout::Java(volume) = &self.layout {
            volume.format_for_namespace(
                datanode_uuid,
                storage_id,
                cluster_id,
                namespace_id,
                block_pool_id,
                c_time,
            )?;
            self.bump_epoch();
        }
        Ok(())
    }

    #[must_use]
    pub fn is_java_formatted(&self) -> bool {
        match &self.layout {
            Layout::Java(volume) => volume.is_formatted(),
            Layout::Native => false,
        }
    }

    #[must_use]
    pub(crate) fn disk_space(&self) -> &crate::disk_space::DiskSpace {
        &self.disk_space
    }

    pub(crate) fn root_path(&self) -> &Path {
        &self.root
    }

    pub fn lock_disk(&self) -> std::sync::MutexGuard<'_, ()> {
        self.disk.lock().unwrap_or_else(|err| err.into_inner())
    }

    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Relaxed)
    }

    pub fn bump_epoch(&self) {
        self.epoch.fetch_add(1, Ordering::Relaxed);
    }

    #[must_use]
    pub fn data_dir(&self) -> &str {
        &self.data_dir
    }

    #[must_use]
    pub fn checksum_type(&self) -> &str {
        &self.checksum
    }

    pub const fn note() -> &'static str {
        "Hadoop 3.5.0 current/BP-* layout by default (legacy blocks/ kept for existing native directories)"
    }

    #[must_use]
    pub fn is_java(&self) -> bool {
        matches!(self.layout, Layout::Java(_))
    }

    #[must_use]
    pub fn java_identity(&self) -> Option<JavaIdentity> {
        match &self.layout {
            Layout::Java(volume) => volume.identity(),
            Layout::Native => None,
        }
    }

    #[must_use]
    pub fn is_protected(&self, block_id: u64) -> bool {
        match &self.layout {
            Layout::Java(volume) => volume.is_protected(block_id),
            Layout::Native => false,
        }
    }

    /// See [`crate::java_layout::JavaVolume::release_protection`].
    pub fn release_protection(&self, block_id: u64) {
        if let Layout::Java(volume) = &self.layout {
            volume.release_protection(block_id);
        }
    }

    #[must_use]
    pub fn current_meta(&self, block_id: u64) -> Option<PathBuf> {
        match &self.layout {
            Layout::Java(volume) => volume.current_meta(block_id),
            Layout::Native => {
                crate::replica::locate_native(&self.root, block_id).map(|replica| replica.meta)
            }
        }
    }

    /// Indexed finalized and RBW meta files on a Java-layout volume.
    #[must_use]
    pub fn indexed_metas(&self, block_id: u64) -> (Option<PathBuf>, Option<PathBuf>) {
        match &self.layout {
            Layout::Java(volume) => volume.indexed_metas(block_id),
            Layout::Native => (None, None),
        }
    }

    pub fn note_generation(&self, block_id: u64, generation: u64) {
        if let Layout::Java(volume) = &self.layout {
            volume.note_generation(block_id, generation);
        }
    }

    pub fn retarget_rbw(&self, block_id: u64, meta: PathBuf, generation: u64, length: u64) {
        if let Layout::Java(volume) = &self.layout {
            volume.retarget_rbw(block_id, meta, generation, length);
        }
    }

    /// Record an RBW replica this process is receiving so `locate` can serve it
    /// before finalize, including after a Java-layout restart that has not yet
    /// scanned a native leftover.
    pub fn note_rbw(
        &self,
        block_id: u64,
        generation: u64,
        length: u64,
        pool: &str,
        data: PathBuf,
        meta: PathBuf,
    ) {
        if let Layout::Java(volume) = &self.layout {
            volume.note_rbw(block_id, generation, length, pool, data, meta);
        }
    }

    pub fn promote_finalized_to_rbw(
        &self,
        block_id: u64,
        generation: u64,
        length: u64,
        pool: &str,
        data: PathBuf,
        meta: PathBuf,
    ) {
        if let Layout::Java(volume) = &self.layout {
            volume.promote_finalized_to_rbw(block_id, generation, length, pool, data, meta);
        }
    }

    /// Finalize an RBW replica at `new_generation` without rewriting a finalized
    /// block that was already on disk.
    pub fn recover_open_replica(
        &self,
        block_id: u64,
        new_generation: u64,
        new_length: u64,
    ) -> Result<StoredReplica, HdfsError> {
        self.recover_or_truncate(block_id, new_generation, new_length, None, false)
    }

    pub fn recover_or_truncate(
        &self,
        block_id: u64,
        new_generation: u64,
        new_length: u64,
        new_block_id: Option<u64>,
        allow_truncate_finalized: bool,
    ) -> Result<StoredReplica, HdfsError> {
        crate::disk_space::with_copy_context(self, || match &self.layout {
            Layout::Java(volume) => {
                let updated = volume.recover_or_truncate(
                    block_id,
                    new_generation,
                    new_length,
                    new_block_id,
                    allow_truncate_finalized,
                );
                self.bump_epoch();
                updated
            }
            Layout::Native => {
                let _guard = self.lock_disk();
                let updated = crate::replica::recover_or_truncate_native(
                    &self.root,
                    block_id,
                    new_generation,
                    new_length,
                    new_block_id,
                    allow_truncate_finalized,
                );
                self.bump_epoch();
                updated
            }
        })
    }

    /// Fresh allocated data bytes, used by infrequent copy-on-truncate.
    /// The scan records a new baseline for subsequent reservations.
    pub(crate) fn scan_data_allocated_bytes(&self) -> crate::disk_space::DfsSnapshot {
        use std::os::unix::fs::MetadataExt;
        let mark = self.disk_space.progress_mark();
        let allocated = |path: &Path| {
            fs::metadata(path)
                .map(|meta| meta.blocks().saturating_mul(512))
                .unwrap_or(0)
        };
        let bytes = if let Some(files) = self.java_data_files() {
            files
                .iter()
                .fold(0u64, |sum, path| sum.saturating_add(allocated(path)))
        } else {
            let mut total = 0u64;
            for sub in ["blocks", "rbw"] {
                if let Ok(entries) = fs::read_dir(self.root.join(sub)) {
                    for entry in entries.flatten() {
                        let path = entry.path();
                        if path.extension().and_then(|e| e.to_str()) != Some("chk") {
                            total = total.saturating_add(allocated(&path));
                        }
                    }
                }
            }
            total
        };
        crate::disk_space::DfsSnapshot::new(bytes, mark)
    }

    pub fn note_finalized(&self, block_id: u64) -> Result<(), HdfsError> {
        match &self.layout {
            Layout::Java(volume) => volume.note_finalized(block_id),
            Layout::Native => Ok(()),
        }
    }

    pub fn index_java_replica(&self, replica: StoredReplica) {
        if let Layout::Java(volume) = &self.layout {
            volume.index_linked(replica);
        }
    }

    pub fn forget(&self, block_id: u64) {
        if let Layout::Java(volume) = &self.layout {
            volume.forget(block_id);
        }
    }

    pub fn forget_slot(&self, block_id: u64, state: crate::java_layout::ReplicaState) {
        if let Layout::Java(volume) = &self.layout {
            volume.forget_slot(block_id, state);
        }
    }

    pub fn other_metas(&self, block_id: u64, meta: &Path) -> Vec<PathBuf> {
        match &self.layout {
            Layout::Java(volume) => volume.other_metas(block_id, meta),
            Layout::Native => Vec::new(),
        }
    }

    pub fn is_java_layout(&self) -> bool {
        matches!(self.layout, Layout::Java(_))
    }

    #[must_use]
    pub fn locate(&self, block_id: u64) -> Option<StoredReplica> {
        match &self.layout {
            Layout::Java(volume) => volume
                .locate(block_id)
                .or_else(|| native_locate(self, block_id)),
            Layout::Native => native_locate(self, block_id),
        }
    }

    #[must_use]
    pub fn locate_for_recovery(&self, block_id: u64) -> Option<StoredReplica> {
        match &self.layout {
            Layout::Java(volume) => volume
                .locate_for_recovery(block_id)
                .or_else(|| native_locate(self, block_id)),
            Layout::Native => native_locate(self, block_id),
        }
    }

    #[must_use]
    pub fn java_replicas(&self) -> Option<Vec<StoredReplica>> {
        match &self.layout {
            Layout::Java(volume) => Some(volume.replicas()),
            Layout::Native => None,
        }
    }

    #[must_use]
    pub fn java_data_files(&self) -> Option<Vec<PathBuf>> {
        match &self.layout {
            Layout::Java(volume) => Some(volume.data_files()),
            Layout::Native => None,
        }
    }

    pub fn write_new_block(
        &self,
        block_id: u64,
        generation: u64,
        data: &[u8],
    ) -> Result<(), HdfsError> {
        let Layout::Java(volume) = &self.layout else {
            return Err(HdfsError::Protocol(
                "write_new_block is for an adopted Java volume".into(),
            ));
        };
        let kind = ChecksumKind::parse(&self.checksum)?;
        volume.write_new_block(block_id, generation, data, kind)
    }

    pub fn ensure_not_java_dir(&self) -> Result<(), HdfsError> {
        if conflicts_with_java(&self.root) {
            return Err(java_dir_error());
        }
        Ok(())
    }

    #[must_use]
    pub fn root(&self) -> PathBuf {
        self.root.clone()
    }

    pub fn block_file(&self, block_id: u64) -> Result<PathBuf, HdfsError> {
        match &self.layout {
            Layout::Java(volume) => volume.finalized_data(block_id),
            Layout::Native => Ok(self.root.join("blocks").join(block_id.to_string())),
        }
    }

    pub fn rbw_file(&self, block_id: u64) -> Result<PathBuf, HdfsError> {
        match &self.layout {
            Layout::Java(volume) => volume.rbw_data(block_id),
            Layout::Native => Ok(self.root.join("rbw").join(block_id.to_string())),
        }
    }

    pub fn sidecar_file(&self, block_id: u64) -> Result<PathBuf, HdfsError> {
        match &self.layout {
            Layout::Java(volume) => volume.finalized_meta(block_id),
            Layout::Native => Ok(self.root.join("blocks").join(format!("{block_id}.chk"))),
        }
    }

    pub fn rbw_sidecar(&self, block_id: u64) -> Result<PathBuf, HdfsError> {
        match &self.layout {
            Layout::Java(volume) => volume.rbw_meta(block_id),
            Layout::Native => Ok(self.root.join("rbw").join(format!("{block_id}.chk"))),
        }
    }
}

fn is_existing_native_dir(root: &Path) -> bool {
    root.join("dnid").exists() || root.join("blocks").is_dir() || root.join("rbw").is_dir()
}

fn native_locate(storage: &BlockStorage, block_id: u64) -> Option<StoredReplica> {
    crate::replica::locate_native(&storage.root, block_id)
}

pub fn prepare_data_root(raw: &str) -> Result<PathBuf, HdfsError> {
    let entries = storage_entries(raw);
    if entries.is_empty() {
        return Err(HdfsError::Protocol("dfs.datanode.data.dir is empty".into()));
    }
    for entry in &entries {
        let lexical = lexical_data_path(entry);
        if conflicts_with_java(&lexical) && !lexical.join("current").join("VERSION").is_file() {
            return Err(java_dir_error());
        }
    }
    let path = lexical_data_path(&entries[0]);
    fs::create_dir_all(&path)
        .map_err(|err| HdfsError::Protocol(format!("cannot create {}: {err}", path.display())))?;
    let canon = fs::canonicalize(&path)
        .map_err(|err| HdfsError::Protocol(format!("cannot resolve {}: {err}", path.display())))?;
    if conflicts_with_java(&canon) && !canon.join("current").join("VERSION").is_file() {
        return Err(java_dir_error());
    }
    Ok(canon)
}

fn java_dir_error() -> HdfsError {
    HdfsError::Protocol(
        "refusing dfs.datanode.data.dir that is or contains /var/lib/hadoop-hdfs/data".into(),
    )
}

fn conflicts_with_java(path: &Path) -> bool {
    let java = lexical_data_path(JAVA_DATA_DIR);
    path == java || path.starts_with(&java) || java.starts_with(path)
}

pub(crate) fn configured_data_dir(raw: &str) -> String {
    let entries = storage_entries(raw);
    entries
        .first()
        .map(|entry| lexical_data_path(entry).display().to_string())
        .unwrap_or_default()
}

fn storage_entries(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(clean_entry)
        .filter(|entry| !entry.is_empty())
        .collect()
}

/// Parse the Hadoop `StorageLocation` storage-type prefix (`[DISK]`, `[SSD]`,
/// `[ARCHIVE]`, `[RAM_DISK]`, `[PROVIDED]`, `[NVDIMM]`, case-insensitive)
/// from the first `dfs.datanode.data.dir` entry. Defaults to `DISK`.
#[must_use]
pub fn parse_storage_type(raw: &str) -> StorageTypeProto {
    let first = raw
        .split(',')
        .map(|s| {
            s.trim()
                .trim_matches(|ch: char| ch.is_whitespace() || ch == '\u{feff}')
        })
        .find(|s| !s.is_empty())
        .unwrap_or("");
    split_storage_type_prefix(first).0
}

fn split_storage_type_prefix(trimmed: &str) -> (StorageTypeProto, &str) {
    if let Some(rest) = trimmed.strip_prefix('[') {
        if let Some((tag, after)) = rest.split_once(']') {
            let st = match tag.trim().to_ascii_uppercase().as_str() {
                "DISK" => Some(StorageTypeProto::Disk),
                "SSD" => Some(StorageTypeProto::Ssd),
                "ARCHIVE" => Some(StorageTypeProto::Archive),
                "RAM_DISK" => Some(StorageTypeProto::RamDisk),
                "PROVIDED" => Some(StorageTypeProto::Provided),
                "NVDIMM" => Some(StorageTypeProto::Nvdimm),
                _ => None,
            };
            if let Some(st) = st {
                return (st, after.trim());
            }
        }
    }
    (StorageTypeProto::Disk, trimmed)
}

fn clean_entry(entry: &str) -> String {
    let trimmed = entry
        .trim()
        .trim_matches(|ch: char| ch.is_whitespace() || ch == '\u{feff}');
    split_storage_type_prefix(trimmed).1.to_string()
}

fn lexical_data_path(raw: &str) -> PathBuf {
    let cleaned = clean_entry(raw);
    let without_scheme = cleaned.strip_prefix("file:").unwrap_or(&cleaned);
    let path = Path::new(without_scheme);
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    if out.as_os_str().is_empty() {
        PathBuf::from("/")
    } else {
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guard_rejects_the_java_directory_and_lookalikes() {
        for raw in [
            "/var/lib/hadoop-hdfs/data",
            " /var/lib/hadoop-hdfs/data",
            "/var/lib/hadoop-hdfs/data\n",
            "file:///var/lib/hadoop-hdfs/data",
            "[DISK]file:///var/lib/hadoop-hdfs/data",
            "/var/lib/hadoop-hdfs/data/current",
            "/var/lib/hadoop-hdfs/data/./current",
            "//var/lib/hadoop-hdfs/data",
            "/var/lib/hadoop-hdfs/hdfs-rs/../../hadoop-hdfs/data",
        ] {
            assert!(conflicts_with_java(&lexical_data_path(raw)), "{raw}");
        }
        assert!(!conflicts_with_java(&lexical_data_path(
            "/var/lib/hadoop-hdfs/hdfs-rs"
        )));
    }

    #[test]
    fn parse_storage_type_handles_all_prefixes_and_default() {
        assert_eq!(parse_storage_type("/data/dn"), StorageTypeProto::Disk);
        assert_eq!(parse_storage_type("[DISK]/data/dn"), StorageTypeProto::Disk);
        assert_eq!(
            parse_storage_type("[ARCHIVE]file:///data/dn"),
            StorageTypeProto::Archive
        );
        assert_eq!(
            parse_storage_type("[archive]/data/dn"),
            StorageTypeProto::Archive
        );
        assert_eq!(parse_storage_type("[SSD]/data/dn"), StorageTypeProto::Ssd);
        assert_eq!(
            parse_storage_type("[RAM_DISK]/data/dn"),
            StorageTypeProto::RamDisk
        );
        assert_eq!(
            parse_storage_type("[PROVIDED]/data/dn"),
            StorageTypeProto::Provided
        );
        assert_eq!(
            parse_storage_type("[NVDIMM]/data/dn"),
            StorageTypeProto::Nvdimm
        );
        assert_eq!(
            lexical_data_path("[ARCHIVE]file:///data/dn"),
            PathBuf::from("/data/dn")
        );
        assert_eq!(
            lexical_data_path("[NVDIMM]/data/dn"),
            PathBuf::from("/data/dn")
        );
    }

    #[test]
    fn guard_rejects_a_symlink_onto_the_java_directory() {
        let scratch = std::env::temp_dir().join(format!("hdfs-rs-guard-{}", std::process::id()));
        let _ = fs::remove_dir_all(&scratch);
        fs::create_dir_all(scratch.join("real")).unwrap();
        std::os::unix::fs::symlink(scratch.join("real"), scratch.join("link")).unwrap();
        let linked = fs::canonicalize(scratch.join("link")).unwrap();
        let storage = BlockStorage::open(linked.display().to_string(), "CRC32C");
        assert!(storage.prepare().is_ok());
        // A link whose target is the Java dir is refused when that dir exists.
        // When it does not, the lexical form of the link path itself is not
        // the Java dir; canonicalize is what catches a link that points there.
        if Path::new(JAVA_DATA_DIR).exists() {
            std::os::unix::fs::symlink(JAVA_DATA_DIR, scratch.join("java-link")).unwrap();
            let via = BlockStorage::open(scratch.join("java-link").display().to_string(), "CRC32C");
            let prepared = via.prepare();
            if Path::new(JAVA_DATA_DIR)
                .join("current")
                .join("VERSION")
                .is_file()
            {
                assert!(prepared.unwrap().java_identity().is_some());
            } else {
                assert!(prepared.is_err());
            }
        }
        let _ = fs::remove_dir_all(&scratch);
    }

    #[test]
    fn empty_dir_defaults_to_java_layout_and_formats_on_handshake() {
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-rs-default-java-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&scratch);
        let storage = BlockStorage::open(scratch.display().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        assert!(storage.is_java());
        assert!(!storage.is_java_formatted());
        assert!(storage.java_identity().is_none());

        let sid = crate::java_layout::generate_storage_id();
        assert!(sid.starts_with("DS-"));
        assert_eq!(sid.len(), 39);
        let uuid = crate::java_layout::generate_uuid_v4();
        assert_eq!(uuid.len(), 36);

        storage
            .format_java(
                &uuid,
                &sid,
                "CID-fresh",
                42,
                "BP-12345-127.0.0.1-1000",
                987654321,
            )
            .unwrap();
        assert!(storage.is_java_formatted());
        let id = storage.java_identity().unwrap();
        assert_eq!(id.datanode_uuid, uuid);
        assert_eq!(id.storage_id, sid);
        assert_eq!(id.cluster_id, "CID-fresh");
        assert_eq!(id.layout_version, -57);
        assert_eq!(id.block_pools.len(), 1);
        assert_eq!(id.block_pools[0].block_pool_id, "BP-12345-127.0.0.1-1000");
        assert_eq!(id.block_pools[0].namespace_id, Some(42));
        assert_eq!(id.block_pools[0].c_time, Some(987654321));

        // Verify Hadoop 3.5.0 directory structure on disk
        assert!(scratch.join("current/VERSION").is_file());
        assert!(scratch
            .join("current/BP-12345-127.0.0.1-1000/current/VERSION")
            .is_file());
        assert!(scratch
            .join("current/BP-12345-127.0.0.1-1000/current/finalized")
            .is_dir());
        assert!(scratch
            .join("current/BP-12345-127.0.0.1-1000/current/rbw")
            .is_dir());
        assert!(scratch.join("current/BP-12345-127.0.0.1-1000/tmp").is_dir());
        assert!(!scratch.join("dnid").exists());
        assert!(!scratch.join("blocks").exists());

        // Verify cTime=0 in DataStorage current/VERSION (Hadoop DataStorage.format)
        let top_ver = fs::read_to_string(scratch.join("current/VERSION")).unwrap();
        assert!(top_ver.contains("cTime=0\n"), "top_ver={top_ver}");
        assert!(top_ver.contains("storageType=DATA_NODE\n"));
        assert!(top_ver.contains("layoutVersion=-57\n"));

        // Write a block, drop storage (releasing in_use.lock), and reopen to verify restart stability
        storage
            .write_new_block(1073741825, 1001, b"hello hadoop 3.5.0")
            .unwrap();
        drop(storage);

        let reopened = BlockStorage::open(scratch.display().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        assert!(reopened.is_java());
        assert!(reopened.is_java_formatted());
        let id2 = reopened.java_identity().unwrap();
        assert_eq!(id2.datanode_uuid, uuid);
        assert_eq!(id2.storage_id, sid);
        assert_eq!(id2.cluster_id, "CID-fresh");
        assert!(reopened.locate(1073741825).is_some());

        drop(reopened);
        let _ = fs::remove_dir_all(&scratch);
    }

    #[test]
    fn existing_native_dir_stays_native_without_migration() {
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-rs-legacy-native-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&scratch);
        fs::create_dir_all(scratch.join("blocks")).unwrap();
        fs::write(scratch.join("dnid"), "old-dn-uuid\nds-old-dn-uuid\n").unwrap();
        fs::write(scratch.join("blocks/42"), b"legacy-data").unwrap();

        let storage = BlockStorage::open(scratch.display().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        assert!(!storage.is_java());
        assert!(storage.java_identity().is_none());
        assert!(!scratch.join("current/VERSION").exists());
        assert_eq!(fs::read(scratch.join("blocks/42")).unwrap(), b"legacy-data");

        let _ = fs::remove_dir_all(&scratch);
    }
}
