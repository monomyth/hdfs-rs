#![forbid(unsafe_code)]

//! JournalNode. Stub. Quorum journal work is after the DataNode.

mod epoch;
mod quorum;
mod segment;

use hdfs_config::HdfsSettings;
use hdfs_proto::HdfsError;
use tracing::info;

pub use epoch::Epoch;
pub use quorum::Quorum;
pub use segment::EditSegment;

pub fn run(settings: &HdfsSettings) -> Result<(), HdfsError> {
    let segment = EditSegment::open(1);
    let quorum = Quorum::new();
    info!(
        dir = %settings.dfs_journalnode_edits_dir,
        addr = %settings.dfs_journalnode_rpc_address,
        start_txid = segment.start_txid(),
        epoch = quorum.epoch().get(),
        "journalnode stub initialized; it does not accept writes"
    );
    Ok(())
}
