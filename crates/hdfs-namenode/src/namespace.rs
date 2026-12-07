//! Directory tree. Not implemented.
//!
//! TODO: inodes, paths, and the block list for each file. This waits until
//! the DataNode can join a Java NameNode. See `docs/ROADMAP.md`.

use hdfs_proto::HdfsError;

#[derive(Debug, Default)]
pub struct Namespace;

impl Namespace {
    #[must_use]
    pub fn new() -> Self {
        Self
    }

    pub const fn note() -> &'static str {
        "namespace tree is not implemented"
    }

    pub fn mkdir(&mut self, path: &str) -> Result<(), HdfsError> {
        let _ = path;
        Err(HdfsError::Unimplemented("namenode namespace"))
    }
}
