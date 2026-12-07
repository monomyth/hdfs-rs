//! Quorum writes. Not implemented.
//!
//! TODO: promise an epoch, then acknowledge a write only after a majority
//! has it. `committed-txid` is the on-disk name Hadoop uses.

use hdfs_proto::HdfsError;

use crate::epoch::Epoch;

#[derive(Debug)]
pub struct Quorum {
    epoch: Epoch,
}

impl Default for Quorum {
    fn default() -> Self {
        Self::new()
    }
}

impl Quorum {
    #[must_use]
    pub fn new() -> Self {
        Self {
            epoch: Epoch::new(0),
        }
    }

    #[must_use]
    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    pub fn promise(&mut self, epoch: Epoch) -> Result<Epoch, HdfsError> {
        if epoch.fences(self.epoch) {
            self.epoch = epoch;
            Ok(epoch)
        } else {
            Err(HdfsError::StaleEpoch {
                offered: epoch.get(),
                current: self.epoch.get(),
            })
        }
    }

    pub fn append(&mut self, records: &[u8]) -> Result<(), HdfsError> {
        let _ = records;
        Err(HdfsError::Unimplemented("quorum journal write"))
    }
}
