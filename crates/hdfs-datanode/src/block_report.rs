//! Full block reports and incremental block reports.
//!
//! TODO(phase 1): `blockReport` at registration and
//! `blockReceivedAndDeleted` when a block is received or deleted.
//! An empty data directory reports zero blocks so the NameNode re-replicates.

#[derive(Debug, Default)]
pub struct BlockReports;

impl BlockReports {
    #[must_use]
    pub fn new() -> Self {
        Self
    }

    pub const fn note() -> &'static str {
        "block reports are not sent yet"
    }
}
