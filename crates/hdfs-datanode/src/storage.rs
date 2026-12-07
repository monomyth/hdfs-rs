//! Local block storage.
//!
//! Phase 1 starts with an empty data directory and lets the Java cluster
//! re-replicate. Matching Java's `current/BP-*/finalized/subdir*` layout is
//! later. Block lengths and offsets are `u64`. Do not buffer a whole block;
//! the boards this runs on may have little RAM.

#[derive(Debug)]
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
        "empty data dir; Java block layout is not created yet"
    }
}
