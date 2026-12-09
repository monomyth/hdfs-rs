#![forbid(unsafe_code)]

//! JournalNode.
//!
//! A [`Journal`] owns one on-disk epoch and one edit segment. A [`Quorum`]
//! acknowledges a write only after a majority of those journals have stored
//! it. Three journals need two. One journal can be down. The segment bytes
//! are the Hadoop 3.5.0 edit log (`layoutVersion` -67), so a Java process can
//! read them on rollback.
//!
//! `run` does not listen and does not create or write the configured edits
//! directory.

mod epoch;
mod journal;
mod quorum;
mod segment;
mod storage;
mod tail;

use hdfs_config::HdfsSettings;
use hdfs_proto::HdfsError;
use tracing::info;

pub use epoch::Epoch;
pub use journal::{Journal, JournalState};
pub use quorum::Quorum;
pub use segment::{
    encode_edit, encode_marker, SegmentMarker, LAYOUT_VERSION, OP_END_LOG_SEGMENT,
    OP_START_LOG_SEGMENT,
};
pub use storage::JournalFormat;
pub use tail::{inspect_journal, EditCursor, EditFrame, FrameMeta, JournalTail};

/// Log the configured address and return.
///
/// This does not open a socket and does not write `dfs.journalnode.edits.dir`.
pub fn run(settings: &HdfsSettings) -> Result<(), HdfsError> {
    info!(
        dir = %settings.dfs_journalnode_edits_dir,
        addr = %settings.dfs_journalnode_rpc_address,
        "journalnode initialized; it does not listen or write the edits directory"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use hdfs_config::{load, JsonSource, LoadOptions};

    use super::*;

    #[test]
    fn run_does_not_create_the_edits_directory() {
        let dir = std::env::temp_dir().join(format!("hdfs-jn-run-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let json = JsonSource {
            source: "test".into(),
            text: format!("{{\"dfs.journalnode.edits.dir\":\"{}\"}}", dir.display()),
        };
        let loaded = load(&[], Some(&json), &LoadOptions::for_user("ada")).unwrap();
        run(&loaded.settings).unwrap();
        assert!(!dir.exists(), "run wrote {}", dir.display());
    }
}
