#![forbid(unsafe_code)]

//! DataNode. The first component to implement.
//!
//! It has to speak Hadoop `DatanodeProtocol` and `DataTransferProtocol` so it
//! can replace one Java DataNode. Nothing here connects yet.

mod auth;
mod block_report;
mod commands;
mod heartbeat;
mod rpc;
mod storage;
mod transfer;

use hdfs_config::HdfsSettings;
use hdfs_proto::HdfsError;
use tracing::info;

pub use auth::AuthMode;
pub use storage::BlockStorage;

/// Construct subsystems from config and return. Does not register or bind.
pub fn run(settings: &HdfsSettings) -> Result<(), HdfsError> {
    let storage = BlockStorage::open(&settings.dfs_datanode_data_dir, &settings.dfs_checksum_type);
    let rpc = rpc::NamenodeClient::new(&settings.fs_default_fs, &settings.dfs_namenode_rpc_address);
    let heartbeat = heartbeat::Heartbeat::new(settings.dfs_heartbeat_interval_sec);
    let reports = block_report::BlockReports::new();
    let commands = commands::CommandHandler::new();
    let transfer = transfer::BlockTransfer::new(&settings.dfs_datanode_address);
    info!(
        data_dir = storage.data_dir(),
        checksum = storage.checksum_type(),
        storage = BlockStorage::note(),
        namenode = %rpc.namenode(),
        rpc = rpc::NamenodeClient::note(),
        heartbeat_sec = heartbeat.interval_sec(),
        heartbeats = heartbeat::Heartbeat::note(),
        reports = block_report::BlockReports::note(),
        commands = commands::CommandHandler::note(),
        transfer = transfer.listen(),
        data_transfer = transfer::BlockTransfer::note(),
        auth = AuthMode::Simple.as_str(),
        "datanode stub initialized; Hadoop RPC is not connected"
    );
    let _ = (reports, commands);
    Ok(())
}

#[cfg(test)]
mod tests {
    use hdfs_config::{load, LoadOptions};

    use super::*;

    #[test]
    fn stub_run_accepts_hadoop_defaults() {
        let loaded = load(&[], None, &LoadOptions::for_user("ada")).unwrap();
        run(&loaded.settings).unwrap();
        assert_eq!(loaded.settings.dfs_datanode_address, "0.0.0.0:9866");
        assert_eq!(loaded.settings.dfs_blocksize, 134_217_728u64);
    }
}
