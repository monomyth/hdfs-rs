//! Full block reports and incremental block reports.
//!
//! `ReplicaSet::block_report` lists finalized replicas and any `rbw` replicas
//! still on disk. An empty directory lists none. Received and deleted blocks
//! wait here until the next actor round.

use crate::messages::BlockEvent;

#[derive(Debug, Default)]
pub struct BlockReports {
    pending: Vec<BlockEvent>,
}

impl BlockReports {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, event: BlockEvent) {
        self.pending.push(event);
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub fn drain(&mut self) -> Vec<BlockEvent> {
        std::mem::take(&mut self.pending)
    }

    pub const fn note() -> &'static str {
        "full report is empty; incremental reports wait until the next heartbeat round"
    }
}
