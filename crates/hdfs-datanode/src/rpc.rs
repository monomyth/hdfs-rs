//! `DatanodeProtocol` over Hadoop RPC (protobuf), toward a Java NameNode.
//!
//! TODO(phase 1): vendored protos for the cluster's Hadoop version, then
//! registerDatanode, sendHeartbeat, blockReport, and blockReceivedAndDeleted.
//! Authentication is SIMPLE first.

#[derive(Debug)]
pub struct NamenodeClient {
    default_fs: String,
    rpc_address: String,
}

impl NamenodeClient {
    #[must_use]
    pub fn new(default_fs: impl Into<String>, rpc_address: impl Into<String>) -> Self {
        Self {
            default_fs: default_fs.into(),
            rpc_address: rpc_address.into(),
        }
    }

    #[must_use]
    pub fn namenode(&self) -> String {
        if self.rpc_address.is_empty() {
            self.default_fs.clone()
        } else {
            self.rpc_address.clone()
        }
    }

    pub const fn note() -> &'static str {
        "DatanodeProtocol client is not connected"
    }
}
