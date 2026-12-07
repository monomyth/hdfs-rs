#![forbid(unsafe_code)]

//! Filesystem client. Operations return [`HdfsError::Unimplemented`] until a
//! NameNode exists. Phase 1 does not need this client: Java clients talk to
//! the hdfs-rs DataNode directly.

use hdfs_config::HdfsSettings;
use hdfs_proto::{FileStatus, HdfsError, INodeKind};

#[derive(Debug)]
pub struct Client {
    default_fs: String,
}

impl Client {
    #[must_use]
    pub fn new(settings: &HdfsSettings) -> Self {
        Self {
            default_fs: settings.fs_default_fs.clone(),
        }
    }

    #[must_use]
    pub fn default_fs(&self) -> &str {
        &self.default_fs
    }

    pub fn list_status(&self, path: &str) -> Result<Vec<FileStatus>, HdfsError> {
        let _ = (self.default_fs.as_str(), path);
        Err(HdfsError::Unimplemented("list"))
    }

    pub fn mkdir(&self, path: &str, create_parent: bool) -> Result<(), HdfsError> {
        let _ = (self.default_fs.as_str(), path, create_parent);
        Err(HdfsError::Unimplemented("mkdir"))
    }

    pub fn delete(&self, path: &str, recursive: bool) -> Result<(), HdfsError> {
        let _ = (self.default_fs.as_str(), path, recursive);
        Err(HdfsError::Unimplemented("delete"))
    }

    pub fn put(&self, local: &str, remote: &str) -> Result<(), HdfsError> {
        let _ = (self.default_fs.as_str(), local, remote);
        Err(HdfsError::Unimplemented("put"))
    }

    pub fn get(&self, remote: &str, local: &str) -> Result<(), HdfsError> {
        let _ = (self.default_fs.as_str(), remote, local);
        Err(HdfsError::Unimplemented("get"))
    }

    pub fn cat(&self, path: &str) -> Result<Vec<u8>, HdfsError> {
        let _ = (self.default_fs.as_str(), path);
        Err(HdfsError::Unimplemented("cat"))
    }
}

#[must_use]
pub fn format_status_line(status: &FileStatus) -> String {
    match status.kind {
        INodeKind::Directory => format!("DIR\t{}", status.path),
        INodeKind::File => format!(
            "FILE\t{} bytes\trep={}\tblock={}\t{}",
            status.length, status.replication, status.block_size, status.path
        ),
        INodeKind::Symlink => format!("LINK\t{}", status.path),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listing_line_covers_every_inode_kind() {
        let dir = FileStatus {
            path: "/a".into(),
            kind: INodeKind::Directory,
            length: 0,
            replication: 0,
            block_size: 0,
        };
        assert_eq!(format_status_line(&dir), "DIR\t/a");
        let file = FileStatus {
            path: "/a/f".into(),
            kind: INodeKind::File,
            length: 0,
            replication: 1,
            block_size: 134_217_728,
        };
        assert_eq!(
            format_status_line(&file),
            "FILE\t0 bytes\trep=1\tblock=134217728\t/a/f"
        );
        let link = FileStatus {
            path: "/a/l".into(),
            kind: INodeKind::Symlink,
            length: 0,
            replication: 0,
            block_size: 0,
        };
        assert_eq!(format_status_line(&link), "LINK\t/a/l");
    }
}
