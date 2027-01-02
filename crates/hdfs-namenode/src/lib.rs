#![forbid(unsafe_code)]

//! NameNode process. Loading config does not serve client RPC.
//! `standby::checkpoint` writes one fsimage and does not become active.
//! [`transition_to_active`] recovers the edit log and becomes the writer when
//! the failover controller still holds the lock. The process does not install,
//! restart, or fail a cluster over.
//! ACL, xattr, snapshot, and erasure-coding policy edits fail that checkpoint.
//! PQE delegation-token edits are applied. Java classical tokens are rejected.

mod acl;
mod active;
mod block_tokens;
mod blockmap;
mod cache;
mod client;
mod duration;
mod editcommit;
mod editlog;
mod edits;
pub(crate) mod encryption;
pub(crate) mod erasure_coding;
mod follow;
mod fsck;
mod fsimage;
mod ha;
mod hajmx;
mod hosts;
#[cfg(test)]
mod hosts_gate;
mod http;
pub(crate) mod kms_tls;
mod lease;
mod liveness;
pub(crate) mod lockstats;
mod longnn;
mod md5;
pub mod metrics;
mod namespace;
mod nnrpc;
pub mod offline;
#[cfg(test)]
mod pipeline_recovery_gate;
mod placement;
mod process;
mod qtail;
mod quota;
mod qwriter;
#[cfg(test)]
mod recovery_gate;
mod registry;
#[cfg(test)]
mod replication_gate;
mod roll;
mod security;
pub mod snapshot;
mod standby;
mod statecheck;
pub(crate) mod storage_policy;
mod token;
mod topology;
pub(crate) mod trash;
mod webhdfs;
mod wire;
mod xattr;

use hdfs_config::HdfsSettings;
use hdfs_proto::HdfsError;
use tracing::info;

pub use active::{
    abort_quorum_write, applied_txid, reachable_applied_txid, recover_unclosed_streams,
    transition_to_active, ActiveWriter, FailoverController, Recovery,
};
pub use block_tokens::{
    block_token, data_encryption_key, disabled_exported_keys, encrypt_enabled, exported_keys,
    install_policy, tokens_enabled, TokenPolicy,
};
pub use blockmap::BlockMap;
pub use editlog::EditLog;
pub use encryption::set_config_dirs as set_encryption_config_dirs;
pub use follow::{config_from_extra, follow_qjournal, FollowConfig};
pub use fsimage::read_image;
pub use ha::{
    ha_roll_targets, ha_upload_targets, request_daemon_shutdown, serve_ha, serve_ha_qjournal,
    serve_ha_qjournal_with_supergroup, serve_ha_tail_only, serve_ha_with_supergroup,
    serve_ha_without_resources, set_ha_tail, set_http_address, set_rpc_security,
    set_supergroup_reloader, unix_groups, FailoverLease, HaTailSettings,
};
pub use http::set_http_meta;
pub use lease::LeaseManager;
pub use liveness::liveness_walk;
pub use namespace::Namespace;
pub use offline::{
    load_fsimage, oev_stats, oev_xml, oiv_delimited, oiv_file_distribution, oiv_xml,
    FileDistributionOptions,
};
pub use process::{
    install_served, peek_served, prepare_served, process_walk, set_served_exclude_file,
    set_served_hard_limit_ms, set_served_hosts_provider, set_served_include_file,
    set_served_invalidate_limit, set_served_min_blocks_for_write,
    set_served_min_maintenance_replication, set_served_replication_timing, set_served_settings,
    set_served_topology, NameNodeProcess,
};
pub use qwriter::{transition_to_active_qjournal, QJournal, RemoteActiveWriter};
pub use registry::DatanodeRegistry;
pub use security::{permissions_enabled, set_permissions_enabled, set_promotion_token_path};
pub use standby::{
    checkpoint, checkpoint_qjournal, checkpoint_with, format_name_dirs, image_transfer_timeout,
    load_namespace_for_serve, local_name_dir, local_name_dirs, write_fresh_name_dir, Checkpoint,
    CheckpointOptions, FormatOptions, FormatReport, ServedIdentity,
};
pub use storage_policy::configure as configure_storage_policy;
pub use trash::configure as configure_trash;

/// Load-time check only. Does not open a socket.
pub fn run(settings: &HdfsSettings) -> Result<(), HdfsError> {
    let namespace = Namespace::new();
    let block_map = BlockMap::new(settings.dfs_replication);
    let edit_log = EditLog::open(&settings.dfs_namenode_name_dir);
    let leases = LeaseManager::new();
    let registry = DatanodeRegistry::new(settings.dfs_heartbeat_interval_sec);
    let rpc = if settings.dfs_namenode_rpc_address.is_empty() {
        "0.0.0.0:8020"
    } else {
        settings.dfs_namenode_rpc_address.as_str()
    };
    info!(
        rpc,
        name_dir = edit_log.dir(),
        namespace = Namespace::note(),
        blocks = BlockMap::note(),
        edits = EditLog::note(),
        leases = leases.hard_limit_ms(),
        heartbeat_sec = registry.heartbeat_interval_sec(),
        "namenode stub initialized; it does not serve RPC"
    );
    let _ = (namespace, block_map);
    Ok(())
}
