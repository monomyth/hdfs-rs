//! Local block storage.
//!
//! Phase 1 does not use Java's `blk_*` / `current/BP-*` layout. The Java
//! directory `/var/lib/hadoop-hdfs/data` is refused, including paths that only
//! look different until they are canonicalized.

use std::fs;
use std::path::{Component, Path, PathBuf};

use hdfs_proto::HdfsError;

pub const JAVA_DATA_DIR: &str = "/var/lib/hadoop-hdfs/data";

#[derive(Clone, Debug)]
pub struct BlockStorage {
    data_dir: String,
    checksum: String,
    root: PathBuf,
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
        }
    }

    /// Create the directory, resolve symlinks, and refuse the Java data dir.
    pub fn prepare(&self) -> Result<Self, HdfsError> {
        let root = prepare_data_root(&self.data_dir)?;
        Ok(Self {
            data_dir: root.display().to_string(),
            checksum: self.checksum.clone(),
            root,
        })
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
        "phase 1 files under blocks/; Java blk_* layout is not created"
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

    #[must_use]
    pub fn block_file(&self, block_id: u64) -> PathBuf {
        self.root.join("blocks").join(block_id.to_string())
    }

    #[must_use]
    pub fn rbw_file(&self, block_id: u64) -> PathBuf {
        self.root.join("rbw").join(block_id.to_string())
    }

    #[must_use]
    pub fn sidecar_file(&self, block_id: u64) -> PathBuf {
        self.root.join("blocks").join(format!("{block_id}.chk"))
    }

    #[must_use]
    pub fn rbw_sidecar(&self, block_id: u64) -> PathBuf {
        self.root.join("rbw").join(format!("{block_id}.chk"))
    }
}

pub fn prepare_data_root(raw: &str) -> Result<PathBuf, HdfsError> {
    let entries = storage_entries(raw);
    if entries.is_empty() {
        return Err(HdfsError::Protocol("dfs.datanode.data.dir is empty".into()));
    }
    for entry in &entries {
        if conflicts_with_java(&lexical_data_path(entry)) {
            return Err(java_dir_error());
        }
    }
    let path = lexical_data_path(&entries[0]);
    fs::create_dir_all(&path)
        .map_err(|err| HdfsError::Protocol(format!("cannot create {}: {err}", path.display())))?;
    let canon = fs::canonicalize(&path)
        .map_err(|err| HdfsError::Protocol(format!("cannot resolve {}: {err}", path.display())))?;
    if conflicts_with_java(&canon) {
        return Err(java_dir_error());
    }
    if canon.join("current").join("VERSION").is_file() || canon.join("in_use.lock").exists() {
        return Err(HdfsError::Protocol(format!(
            "{} looks like a Java DataNode storage directory",
            canon.display()
        )));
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
            assert!(via.prepare().is_err());
        }
        let _ = fs::remove_dir_all(&scratch);
    }
}
