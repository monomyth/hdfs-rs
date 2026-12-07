//! `DataTransferProtocol`: client reads and the write pipeline.
//!
//! TODO(phase 1): packet stream, checksums (`dfs.checksum.type`), and
//! offsets as `u64`. Stream packets; do not hold a block in memory.

#[derive(Debug)]
pub struct BlockTransfer {
    listen: String,
}

impl BlockTransfer {
    #[must_use]
    pub fn new(listen: impl Into<String>) -> Self {
        Self {
            listen: listen.into(),
        }
    }

    #[must_use]
    pub fn listen(&self) -> &str {
        &self.listen
    }

    pub const fn note() -> &'static str {
        "DataTransferProtocol listener is not bound"
    }
}
