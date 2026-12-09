//! Full block reports and incremental block reports.
//!
//! A phase-1 directory starts empty, so the full report lists no blocks.
//! An adopted Java volume reports the finalized and `rbw` replicas it found.
//! Received and deleted blocks wait here until the next actor round.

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
