#![forbid(unsafe_code)]

//! DataNode. Speaks Hadoop 3.5.0 `DatanodeProtocol` and `DataTransferProtocol`.
//!
//! `run` loads the actor plan and returns. It does not open a socket. The
//! cluster is HA: one `BPServiceActor` per NameNode, once those addresses are
//! in the config. Packet bodies are streamed one packet at a time.

mod auth;
mod bandwidth;
mod block_report;
mod block_tokens;
mod checksum;
mod commands;
mod data_xceiver;
mod disk_space;
mod domain;
#[cfg(unix)]
mod domain_watcher;
mod ec_reconstruct;
mod endpoints;
mod heartbeat;
mod http;
mod ipc;
mod java_layout;
mod messages;
mod metrics;
mod nn_blocks;
mod replica;
mod rpc;
mod runtime;
mod scanner;
mod short_circuit;
mod status;
mod storage;
mod transfer;
mod webhdfs;

use hdfs_config::LoadedConfig;
use hdfs_proto::HdfsError;
use tracing::info;

pub use auth::AuthMode;
pub use bandwidth::{BalancerBandwidth, DEFAULT_BALANCE_BANDWIDTH};
pub use block_report::BlockReports;
pub use block_tokens::{check_token, install_exported_keys, tokens_required};
pub use checksum::{checksum_bytes, ChecksumKind};
pub use commands::{CommandEffect, CommandHandler, EcReconstructJob, RecoveryRequest, TransferJob};
pub use data_xceiver::client_file_block_checksum;
pub use data_xceiver::{
    client_append_block, client_block_checksum, client_copy_block, client_read_block,
    client_replace_block, client_transfer_block, client_write_block, set_transfer_token,
    TransferNode, REPLICA_CHECKSUM_REFRESHES, REPLICA_CHECKSUM_REUSES,
};
#[cfg(unix)]
pub use domain::{recv_fds, send_fds, serve_domain_connection};
pub use domain::{
    DATA_TRANSFER_VERSION as DOMAIN_TRANSFER_VERSION, OP_RELEASE_SHORT_CIRCUIT_FDS,
    OP_REQUEST_SHORT_CIRCUIT_FDS, OP_REQUEST_SHORT_CIRCUIT_SHM,
};
pub use endpoints::{namenode_endpoints, registration_from_settings, NamenodeEndpoint};
pub use hdfs_pqe::{current_rpc_security, install_rpc_security, RpcSecurity};
pub use heartbeat::{ActorBeat, BpOfferService, BpServiceActor};
pub use ipc::client_replica_visible_length;
pub use messages::{BlockChange, BlockEvent, HaRole, Registration, StorageStats};
pub use metrics::DnMetrics;
pub use replica::ReplicaSet;
pub use rpc::{ClientStateId, NamenodeRpc, RpcClient, CLIENT_ID_LEN, RPC_VERSION};
pub use scanner::{check_volume_health, scan_once, ScanReport};
pub use short_circuit::{
    mark_slot_valid, ShmId, ShortCircuitConfig, ShortCircuitRegistry, SlotId,
    CURRENT_BLOCK_FORMAT_VERSION,
};
pub use storage::BlockStorage;
pub use transfer::{
    Packet, PacketReader, PacketWriter, DEFAULT_BYTES_PER_CHECKSUM, DEFAULT_PACKET_DATA,
};

/// Register with every configured NameNode and serve the data port.
///
/// Returns immediately when the config has no NameNode address.
pub fn serve(loaded: &LoadedConfig) -> Result<(), HdfsError> {
    runtime::serve(loaded)
}

/// Log the plan and return. Used by tests that must not open sockets.
pub fn run(loaded: &LoadedConfig) -> Result<(), HdfsError> {
    let settings = &loaded.settings;
    let storage = BlockStorage::open(&settings.dfs_datanode_data_dir, &settings.dfs_checksum_type);
    let endpoints = namenode_endpoints(settings, &loaded.extra);
    let reports = BlockReports::new();
    let commands = CommandHandler::new();
    let checksum = ChecksumKind::parse(&settings.dfs_checksum_type)?;
    let namenodes = endpoints
        .iter()
        .map(|endpoint| endpoint.rpc_address.as_str())
        .collect::<Vec<_>>()
        .join(",");
    info!(
        data_dir = storage.data_dir(),
        checksum = storage.checksum_type(),
        checksum_kind = ?checksum,
        storage = BlockStorage::note(),
        actors = endpoints.len(),
        namenodes = %namenodes,
        heartbeat_sec = settings.dfs_heartbeat_interval_sec,
        reports = BlockReports::note(),
        commands = CommandHandler::note(),
        transfer = %settings.dfs_datanode_address,
        auth = AuthMode::Simple.as_str(),
        proto = hdfs_proto::hadoop::HADOOP_PROTO_VERSION,
        "datanode initialized; BPServiceActors are not connected"
    );
    let _ = (reports, commands, endpoints);
    Ok(())
}

#[cfg(test)]
mod tests {
    use hdfs_config::{load, LoadOptions};

    use super::*;

    #[test]
    fn stub_run_accepts_hadoop_defaults() {
        let loaded = load(&[], None, &LoadOptions::for_user("ada")).unwrap();
        run(&loaded).unwrap();
        assert_eq!(loaded.settings.dfs_datanode_address, "0.0.0.0:9866");
        assert_eq!(loaded.settings.dfs_blocksize, 134_217_728u64);
    }
}
