use serde::{Deserialize, Serialize};

/// Namespace node kinds. These are the same three HDFS inode kinds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum INodeKind {
    File,
    Directory,
    Symlink,
}

/// Enough file metadata for `list` and the client protocol.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileStatus {
    pub path: String,
    pub kind: INodeKind,
    pub length: u64,
    pub replication: u32,
    pub block_size: u64,
}
