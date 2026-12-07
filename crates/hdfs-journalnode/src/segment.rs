//! Edit log segments. Not implemented.
//!
//! TODO: `edits_inprogress_%019d` and finalized `edits_%019d-%019d`.

#[derive(Debug)]
pub struct EditSegment {
    start_txid: u64,
    finalized: bool,
}

impl EditSegment {
    #[must_use]
    pub fn open(start_txid: u64) -> Self {
        Self {
            start_txid,
            finalized: false,
        }
    }

    #[must_use]
    pub fn start_txid(&self) -> u64 {
        self.start_txid
    }

    #[must_use]
    pub fn is_finalized(&self) -> bool {
        self.finalized
    }

    pub fn finalize(&mut self) {
        self.finalized = true;
    }
}
