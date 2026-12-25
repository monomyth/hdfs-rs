//! Local block storage.
//!
//! A directory with `current/VERSION` is adopted in place (`java_layout`).
//! Anything else keeps the phase-1 `blocks/` and `.chk` files. The Java
//! directory `/var/lib/hadoop-hdfs/data` is still refused unless it already
//! has that VERSION file, including paths that only look different until
//! they are canonicalized.

use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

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
    layout: Layout,
    disk: Arc<Mutex<()>>,
    epoch: Arc<AtomicU64>,
}

impl BlockStorage {
    #[must_use]
    pub fn open(data_dir: impl Into<String>, checksum: impl Into<String>) -> Self {
        let data_dir = data_dir.into();
        let root = lexical_data_path(&data_dir);
        Self {
            data_dir,
            checksum: checksum.into(),
            root,
            layout: Layout::Native,
            disk: Arc::new(Mutex::new(())),
            epoch: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Create the directory, resolve symlinks, and adopt `current/VERSION`
    /// when it is already there. A Java data directory without that file is
    /// refused and is not created.
    pub fn prepare(&self) -> Result<Self, HdfsError> {
        let root = prepare_data_root(&self.data_dir)?;
        let layout = if root.join("current").join("VERSION").is_file() {
            Layout::Java(JavaVolume::open(&root)?)
        } else {
            Layout::Native
        };
        Ok(Self {
            data_dir: root.display().to_string(),
            checksum: self.checksum.clone(),
            root,
            layout,
            disk: self.disk.clone(),
            epoch: self.epoch.clone(),
        })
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
        "phase-1 blocks/ layout, or an adopted Java current/BP-* volume"
    }

    #[must_use]
    pub fn is_java(&self) -> bool {
        matches!(self.layout, Layout::Java(_))
    }

    #[must_use]
    pub fn java_identity(&self) -> Option<JavaIdentity> {
        match &self.layout {
            Layout::Java(volume) => Some(volume.identity()),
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

    #[must_use]
    pub fn current_meta(&self, block_id: u64) -> Option<PathBuf> {
        match &self.layout {
            Layout::Java(volume) => volume.current_meta(block_id),
            Layout::Native => {
                crate::replica::locate_native(&self.root, block_id).map(|replica| replica.meta)
            }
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

    /// Finalize an RBW replica at `new_generation` without rewriting a finalized
    /// block that was already on disk.
    pub fn recover_open_replica(
        &self,
        block_id: u64,
        new_generation: u64,
        new_length: u64,
    ) -> Result<StoredReplica, HdfsError> {
        match &self.layout {
            Layout::Java(volume) => volume.recover_rbw(block_id, new_generation, new_length),
            Layout::Native => {
                let _guard = self.lock_disk();
                let updated = crate::replica::recover_native(
                    &self.root,
                    block_id,
                    new_generation,
                    new_length,
                );
                self.bump_epoch();
                updated
            }
        }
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

fn storage_entries(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(clean_entry)
        .filter(|entry| !entry.is_empty())
        .collect()
}

fn clean_entry(entry: &str) -> String {
    let trimmed = entry
        .trim()
        .trim_matches(|ch: char| ch.is_whitespace() || ch == '\u{feff}');
    let without_type = trimmed
        .strip_prefix("[DISK]")
        .or_else(|| trimmed.strip_prefix("[SSD]"))
        .or_else(|| trimmed.strip_prefix("[ARCHIVE]"))
        .or_else(|| trimmed.strip_prefix("[RAM_DISK]"))
        .unwrap_or(trimmed)
        .trim();
    without_type.to_string()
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
}
