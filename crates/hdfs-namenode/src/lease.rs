//! File leases. Not implemented.
//!
//! HDFS traditionally uses a 60s soft limit and a 1h hard limit. Those values
//! are not wired to configuration yet.

use hdfs_proto::HdfsError;

#[derive(Debug)]
pub struct LeaseManager {
    soft_limit_ms: u64,
    hard_limit_ms: u64,
}

impl Default for LeaseManager {
    fn default() -> Self {
        Self::new()
    }
}

impl LeaseManager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            soft_limit_ms: 60_000,
            hard_limit_ms: 3_600_000,
        }
    }

    #[must_use]
    pub fn hard_limit_ms(&self) -> u64 {
        self.hard_limit_ms
    }

    #[must_use]
    pub fn soft_limit_ms(&self) -> u64 {
        self.soft_limit_ms
    }

    pub fn recover(&mut self, path: &str) -> Result<(), HdfsError> {
        let _ = path;
        Err(HdfsError::Unimplemented("lease recovery"))
    }
}
