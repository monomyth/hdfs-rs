//! DataNode heartbeats and block reports, once we are a NameNode.

use hdfs_proto::HdfsError;

#[derive(Debug)]
pub struct DatanodeRegistry {
    heartbeat_interval_sec: u64,
}

impl DatanodeRegistry {
    #[must_use]
    pub fn new(heartbeat_interval_sec: u64) -> Self {
        Self {
            heartbeat_interval_sec,
        }
    }

    #[must_use]
    pub fn heartbeat_interval_sec(&self) -> u64 {
        self.heartbeat_interval_sec
    }

    pub const fn note() -> &'static str {
        "datanode registry is not implemented"
    }

    pub fn heartbeat(&mut self) -> Result<(), HdfsError> {
        Err(HdfsError::Unimplemented("namenode heartbeat handler"))
    }
}
