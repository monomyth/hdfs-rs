//! File to block to DataNode locations. Not implemented.

use hdfs_proto::{BlockId, HdfsError};

#[derive(Debug, Default)]
pub struct BlockMap;

impl BlockMap {
    #[must_use]
    pub fn new() -> Self {
        Self
    }

    pub const fn note() -> &'static str {
        "block map is not implemented"
    }

    pub fn locations(&self, block: BlockId) -> Result<(), HdfsError> {
        let _ = block;
        Err(HdfsError::Unimplemented("namenode block map"))
    }
}
