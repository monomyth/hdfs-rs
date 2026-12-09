use std::fmt;

/// Errors shared by the client, the servers, and the native protocol.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HdfsError {
    #[error("not implemented: {0}")]
    Unimplemented(&'static str),
    #[error("invalid path: {0}")]
    InvalidPath(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("already exists: {0}")]
    AlreadyExists(String),
    #[error("not a directory: {0}")]
    NotADirectory(String),
    #[error("not a file: {0}")]
    NotAFile(String),
    #[error("directory not empty: {0}")]
    DirectoryNotEmpty(String),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("{0}")]
    Id(String),
    #[error("stale epoch {offered}; current is {current}")]
    StaleEpoch { offered: u64, current: u64 },
    #[error("protocol: {0}")]
    Protocol(String),
    #[error("{class}: {message}")]
    Remote { class: String, message: String },
}

impl HdfsError {
    pub fn id(message: impl fmt::Display) -> Self {
        Self::Id(message.to_string())
    }
}
