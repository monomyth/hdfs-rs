//! ZooKeeper operations the elector needs. The memory double and the live
//! session both have to keep one ephemeral lock and one persistent breadcrumb.

use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ZkErr {
    NodeExists,
    NoNode,
    BadVersion,
    SessionExpired,
    Other(String),
}

impl fmt::Display for ZkErr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NodeExists => write!(f, "znode exists"),
            Self::NoNode => write!(f, "znode does not exist"),
            Self::BadVersion => write!(f, "znode version mismatch"),
            Self::SessionExpired => write!(f, "ZooKeeper session expired"),
            Self::Other(text) => write!(f, "{text}"),
        }
    }
}

pub trait Coordination {
    fn session_id(&self) -> i64;
    fn session_alive(&self) -> bool;
    /// Bumped by the session-loss watcher. Readable with no await.
    fn session_generation(&self) -> u32;
    fn ensure_session(&mut self) -> Result<i64, ZkErr>;
    fn create_ephemeral_lock(&mut self, data: &[u8]) -> Result<(), ZkErr>;
    fn lock_owner(&self) -> Result<Option<i64>, ZkErr>;
    /// Bytes stored in `ActiveStandbyElectorLock`. Java `getActiveData` reads this znode.
    fn lock_data(&self) -> Result<Option<Vec<u8>>, ZkErr>;
    fn parent_exists(&self) -> Result<bool, ZkErr>;
    fn read_breadcrumb(&self) -> Result<Option<(i32, Vec<u8>)>, ZkErr>;
    fn create_breadcrumb(&mut self, data: &[u8]) -> Result<(), ZkErr>;
    fn set_breadcrumb(&mut self, data: &[u8], version: i32) -> Result<(), ZkErr>;
    fn delete_breadcrumb(&mut self, version: i32) -> Result<(), ZkErr>;
    fn close_session(&mut self);
}
