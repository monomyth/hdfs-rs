#![deny(unsafe_code)]

//! JournalNode.
//!
//! A [`Journal`] owns one on-disk epoch and one edit segment. A [`Quorum`]
//! acknowledges a write only after a majority of those journals have stored
//! it. Three journals need two. One journal can be down. The segment bytes
//! are the Hadoop 3.5.0 edit log (`layoutVersion` -67), so a Java process can
//! read them on rollback.
//!
//! [`run`] binds `dfs.journalnode.rpc-address` and serves Hadoop
//! `QJournalProtocol` until the process is stopped. It also serves
//! `GET /getJournal` on `dfs.journalnode.http-address` so a Java NameNode can
//! read those segments.

mod dirfd;
mod epoch;
mod http;
mod journal;
pub mod metrics;
mod quorum;
mod recover;
mod rpc;
mod segment;
mod service;
mod storage;
mod syncer;
mod tail;

use std::collections::BTreeMap;

use hdfs_config::HdfsSettings;
use hdfs_proto::HdfsError;

pub use epoch::Epoch;
pub use journal::{Journal, JournalState};
pub use quorum::Quorum;
pub use recover::{choose_recovery, ChosenSegment, RecoveryOffer};
pub use segment::{
    encode_edit, encode_marker, read_frames, EditRecord, SegmentMarker, LAYOUT_VERSION,
    OP_END_LOG_SEGMENT, OP_START_LOG_SEGMENT,
};

/// How many edit ops `records` contains. `journal` sends this as `numTxns`.
pub fn count_edits(records: &[u8]) -> Result<usize, HdfsError> {
    Ok(segment::parse_ops(records)?.len())
}
pub use storage::JournalFormat;
pub use tail::{inspect_journal, EditCursor, EditFrame, FrameMeta, JournalTail};

/// Bind the journal RPC address and serve `QJournalProtocol`.
///
/// Returns only when a listener cannot be created. The accept loop does not
/// return, so a successful start is not a process exit.
// java: JournalNode.start
// java: JournalNode.run
// java: JournalNode.main
pub fn run(settings: &HdfsSettings) -> Result<(), HdfsError> {
    journal::install_registry();
    run_with(settings, &BTreeMap::new())
}

/// [`run`], plus Hadoop keys this process does not model on [`HdfsSettings`].
///
/// `dfs.journalnode.edits.dir.<nameservice>` and `dfs.journalnode.rpc-bind-host`
/// live in that map.
pub fn run_with(
    settings: &HdfsSettings,
    extra: &BTreeMap<String, String>,
) -> Result<(), HdfsError> {
    if let Some(raw) = extra.get("dfs.journalnode.recovery.max-bytes") {
        if let Ok(limit) = raw.trim().parse::<u64>() {
            http::set_max_recovery_segment_bytes(limit);
        }
    }
    service::run(settings, extra)
}

/// Bind one JournalNode on `127.0.0.1` and return `(rpc, http)`.
///
/// The listeners use port 0. This is the stand-in a NameNode writer test uses
/// instead of a cluster JournalNode. The accept loops run until the process
/// exits.
pub fn serve_loopback(
    edits_dir: &std::path::Path,
) -> Result<(std::net::SocketAddr, std::net::SocketAddr), HdfsError> {
    service::serve_loopback(edits_dir)
}

/// [`serve_loopback`] with `fromURL` advertising `advertised_host` instead of
/// the loopback address the socket is bound to.
pub fn serve_loopback_advertised(
    edits_dir: &std::path::Path,
    advertised_host: &str,
) -> Result<(std::net::SocketAddr, std::net::SocketAddr), HdfsError> {
    service::serve_loopback_advertised(edits_dir, advertised_host)
}

/// [`serve_loopback`] with explicit RPC security. SIMPLE tests keep using
/// [`serve_loopback`].
pub fn serve_loopback_with_security(
    edits_dir: &std::path::Path,
    security: hdfs_pqe::RpcSecurity,
) -> Result<(std::net::SocketAddr, std::net::SocketAddr), HdfsError> {
    service::serve_loopback_with_security(edits_dir, security)
}
