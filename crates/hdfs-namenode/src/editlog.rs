//! Edit log and fsimage checkpoints. Not implemented.
//!
//! TODO: `fsimage_%019d`, `edits_%019d-%019d`, and `edits_inprogress_%019d`
//! once a NameNode exists. Byte compatibility with Hadoop is a later phase.

use hdfs_proto::HdfsError;

#[derive(Debug)]
pub struct EditLog {
    dir: String,
}

impl EditLog {
    #[must_use]
    pub fn open(dir: impl Into<String>) -> Self {
        Self { dir: dir.into() }
    }

    #[must_use]
    pub fn dir(&self) -> &str {
        &self.dir
    }

    pub const fn note() -> &'static str {
        "edit log is not implemented"
    }

    pub fn append(&mut self) -> Result<(), HdfsError> {
        Err(HdfsError::Unimplemented("edit log"))
    }
}
