#![forbid(unsafe_code)]

//! ZooKeeper failover controller for one Hadoop 3.5.0 NameNode.
//!
//! The process joins the same election Java's `DFSZKFailoverController` uses.
//! ZooKeeper holds one ephemeral `ActiveStandbyElectorLock`. The persistent
//! `ActiveBreadCrumb` is an `ActiveNodeInfo` record from Hadoop 3.5.0
//! `HAZKInfo.proto`. A contender fences the recorded NameNode and writes its
//! own breadcrumb before it asks the local NameNode to become active. If the
//! fence fails, or the lock is no longer ours, it does not become active.
//!
//! This crate does not format ZooKeeper and it does not fail over by itself
//! when the binary is not running.

mod active_info;
mod config;
mod coordination;
mod elector;
mod epoch;
mod fence;
mod runtime;
mod service;
mod zk;

#[cfg(test)]
mod exclusive;
#[cfg(test)]
mod memory;
#[cfg(test)]
mod sequence;

pub use active_info::{breadcrumb_path, lock_path, working_dir, ActiveNodeInfo};
pub use config::ZkfcConfig;
pub use elector::{
    promotion_allowed, read_promotion_token, write_promotion_token, Elector, ElectorError,
    PromotionToken, Role,
};
pub use fence::{parse_fencing_methods, FenceError, FenceMethod, HadoopFencer};
pub use runtime::serve;

use std::collections::BTreeMap;

use hdfs_config::LoadedConfig;

/// Read HA settings and run the election until the process exits.
pub fn run(loaded: &LoadedConfig, namenode_id: Option<&str>) -> Result<(), ZkfcError> {
    let config = ZkfcConfig::parse(
        &loaded.extra,
        namenode_id,
        &hdfs_config::current_user_name(),
    )?;
    serve(&config)
}

#[derive(Debug, thiserror::Error)]
pub enum ZkfcError {
    #[error("{0}")]
    Message(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl ZkfcError {
    fn msg(text: impl Into<String>) -> Self {
        Self::Message(text.into())
    }
}

pub(crate) fn extra<'a>(
    map: &'a BTreeMap<String, String>,
    key: &str,
    nameservice: &str,
    namenode_id: &str,
) -> Option<&'a str> {
    let nn = format!("{key}.{nameservice}.{namenode_id}");
    if let Some(value) = map.get(&nn) {
        return Some(value);
    }
    let ns = format!("{key}.{nameservice}");
    if let Some(value) = map.get(&ns) {
        return Some(value);
    }
    map.get(key).map(String::as_str)
}
