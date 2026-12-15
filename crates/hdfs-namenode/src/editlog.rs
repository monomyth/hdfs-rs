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

    /// Java calls `recoverUnclosedStreams` while becoming active, and that
    /// takes a new journal epoch. The controller has to still hold the
    /// election lock. A Java NameNode has no such check; the hard fence has
    /// to have killed that process instead.
    pub fn recover_unclosed_streams(&mut self, holds_lock: bool) -> Result<(), HdfsError> {
        if !holds_lock {
            return Err(HdfsError::Id(
                "refusing to promote: the controller no longer holds the election lock".into(),
            ));
        }
        Err(HdfsError::Unimplemented("recoverUnclosedStreams"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recover_unclosed_streams_refuses_without_the_lock() {
        let mut log = EditLog::open("/tmp/unused");
        let err = log.recover_unclosed_streams(false).unwrap_err();
        assert!(err.to_string().contains("refusing to promote"), "{err}");
    }
}
