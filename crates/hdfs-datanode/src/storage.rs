//! Local block storage.
//!
//! Phase 1 starts with an empty data directory and lets the Java cluster
//! re-replicate. Matching Java's `current/BP-*/finalized/subdir*` layout is
//! later. Block lengths and offsets are `u64`. Do not buffer a whole block;
//! the boards this runs on may have little RAM.

use std::path::PathBuf;

#[derive(Clone, Debug)]
pub struct BlockStorage {
    data_dir: String,
    checksum: String,
}

impl BlockStorage {
    #[must_use]
    pub fn open(data_dir: impl Into<String>, checksum: impl Into<String>) -> Self {
        Self {
            data_dir: data_dir.into(),
            checksum: checksum.into(),
        }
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

    /// Refuse the Java DataNode directory so a bad config cannot write there.
    pub fn ensure_not_java_dir(&self) -> Result<(), hdfs_proto::HdfsError> {
        let text = self.data_dir.trim_end_matches('/');
        let text = text.strip_prefix("file:").unwrap_or(text);
        let text = text.trim_start_matches('/');
        let text = text.trim_end_matches('/');
        if text == "var/lib/hadoop-hdfs/data" {
            return Err(hdfs_proto::HdfsError::Protocol(
                "refusing dfs.datanode.data.dir /var/lib/hadoop-hdfs/data; use a new directory"
                    .into(),
            ));
        }
        Ok(())
    }

    #[must_use]
    pub fn root(&self) -> PathBuf {
        let raw = self.data_dir.trim();
        let rest = raw.strip_prefix("file:").unwrap_or(raw);
        PathBuf::from(rest)
    }

    #[must_use]
    pub fn block_file(&self, block_id: u64) -> PathBuf {
        self.root().join("blocks").join(block_id.to_string())
    }

    #[must_use]
    pub fn sidecar_file(&self, block_id: u64) -> PathBuf {
        self.root().join("blocks").join(format!("{block_id}.chk"))
    }
}
