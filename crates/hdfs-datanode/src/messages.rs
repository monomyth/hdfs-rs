//! `DatanodeProtocol` request and response bodies for Hadoop 3.5.0.
//!
//! Field numbers come from the vendored protos. Block tokens are off
//! (`hadoop.security.authentication` is SIMPLE and there is no
//! `dfs.encrypt.data.transfer` / `dfs.data.transfer.protection`).

use hdfs_proto::vendor::hadoop::hdfs::datanode::{
    received_deleted_block_info_proto, BlockReceivedAndDeletedRequestProto,
    BlockReceivedAndDeletedResponseProto, BlockReportContextProto, BlockReportRequestProto,
    BlockReportResponseProto, HeartbeatRequestProto, HeartbeatResponseProto,
    RegisterDatanodeRequestProto, RegisterDatanodeResponseProto, StorageBlockReportProto,
    StorageReceivedDeletedBlocksProto,
};
use hdfs_proto::vendor::hadoop::hdfs::{
    nnha_status_heartbeat_proto, BlockKeyProto, BlockProto, DatanodeIdProto, DatanodeStorageProto,
    ExportedBlockKeysProto, NamespaceInfoProto, NnhaStatusHeartbeatProto, StorageInfoProto,
    StorageReportProto, VersionRequestProto,
};
use hdfs_proto::HdfsError;
use prost::Message;

/// Protocol name on `DatanodeProtocolPB`'s `@ProtocolInfo` in Hadoop 3.5.0.
pub const DATANODE_PROTOCOL: &str = "org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol";
pub const DATANODE_PROTOCOL_VERSION: u64 = 1;
pub const SOFTWARE_VERSION: &str = "3.5.0";

/// Identity and namespace fields the actor sends on every call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Registration {
    pub ip_addr: String,
    pub hostname: String,
    pub uuid: String,
    pub xfer_port: u32,
    pub info_port: u32,
    pub ipc_port: u32,
    pub layout_version: u32,
    pub namespace_id: u32,
    pub cluster_id: String,
    pub ctime: u64,
    pub block_pool_id: String,
    pub storage_uuid: String,
}

/// Byte counts on a heartbeat. All of them are `u64`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageStats {
    pub capacity: u64,
    pub dfs_used: u64,
    pub remaining: u64,
    pub block_pool_used: u64,
    pub blocks: u64,
    pub xmits_in_progress: u32,
    pub xceiver_count: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockChange {
    Receiving,
    Received,
    Deleted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockEvent {
    pub block_id: u64,
    pub generation: u64,
    pub num_bytes: u64,
    pub change: BlockChange,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HaRole {
    Active,
    Standby,
    Observer,
    Unknown,
}

pub fn version_request() -> Vec<u8> {
    VersionRequestProto {}.encode_to_vec()
}

pub fn apply_namespace(reg: &mut Registration, info: &NamespaceInfoProto) {
    reg.block_pool_id.clone_from(&info.block_pool_id);
    reg.layout_version = info.storage_info.layout_version;
    reg.namespace_id = info.storage_info.namespce_id;
    reg.cluster_id.clone_from(&info.storage_info.cluster_id);
    reg.ctime = info.storage_info.c_time;
}

pub fn apply_register_response(reg: &mut Registration, response: &RegisterDatanodeResponseProto) {
    let id = &response.registration.datanode_id;
    if !id.datanode_uuid.is_empty() {
        reg.uuid.clone_from(&id.datanode_uuid);
    }
    let storage = &response.registration.storage_info;
    reg.layout_version = storage.layout_version;
    reg.namespace_id = storage.namespce_id;
    if !storage.cluster_id.is_empty() {
        reg.cluster_id.clone_from(&storage.cluster_id);
    }
    reg.ctime = storage.c_time;
}

pub fn encode_register(reg: &Registration) -> Vec<u8> {
    RegisterDatanodeRequestProto {
        registration: registration_proto(reg),
    }
    .encode_to_vec()
}

pub fn encode_heartbeat(reg: &Registration, stats: &StorageStats) -> Vec<u8> {
    HeartbeatRequestProto {
        registration: registration_proto(reg),
        reports: vec![storage_report(reg, stats)],
        xmits_in_progress: Some(stats.xmits_in_progress),
        xceiver_count: Some(stats.xceiver_count),
        failed_volumes: Some(0),
        cache_capacity: Some(0),
        cache_used: Some(0),
        volume_failure_summary: None,
        request_full_block_report_lease: Some(false),
        slow_peers: Vec::new(),
        slow_disks: Vec::new(),
    }
    .encode_to_vec()
}

/// One finalized replica in a full block report: id, length, generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReportedBlock {
    pub block_id: u64,
    pub len: u64,
    pub generation: u64,
}

pub fn encode_block_report(
    reg: &Registration,
    report_id: i64,
    blocks: &[ReportedBlock],
) -> Result<Vec<u8>, HdfsError> {
    if reg.block_pool_id.is_empty() {
        return Err(HdfsError::Protocol(
            "block report needs a block pool id from versionRequest".into(),
        ));
    }
    let mut packed = Vec::with_capacity(blocks.len().saturating_mul(3));
    for block in blocks {
        packed.push(block.block_id);
        packed.push(block.len);
        packed.push(block.generation);
    }
    // Hadoop 3.5 treats a present `numberOfBlocks` as a buffer report
    // (`blocksBuffers`) and throws if `blocks` is also set. Leave the field
    // unset so the NameNode decodes this packed list. An empty list with the
    // field set to 0 is accepted, which is why a startup report of no blocks
    // succeeded and a report after restart did not.
    Ok(BlockReportRequestProto {
        registration: registration_proto(reg),
        block_pool_id: reg.block_pool_id.clone(),
        reports: vec![StorageBlockReportProto {
            storage: volume(reg),
            blocks: packed,
            number_of_blocks: None,
            blocks_buffers: Vec::new(),
        }],
        context: Some(BlockReportContextProto {
            total_rpcs: 1,
            cur_rpc: 0,
            id: report_id,
            lease_id: None,
        }),
    }
    .encode_to_vec())
}

pub fn encode_incremental(reg: &Registration, events: &[BlockEvent]) -> Result<Vec<u8>, HdfsError> {
    if reg.block_pool_id.is_empty() {
        return Err(HdfsError::Protocol(
            "incremental block report needs a block pool id".into(),
        ));
    }
    let blocks = events
        .iter()
        .map(|event| {
            if event.block_id == 0 {
                return Err(HdfsError::id("block id must be non-zero"));
            }
            Ok(
                hdfs_proto::vendor::hadoop::hdfs::datanode::ReceivedDeletedBlockInfoProto {
                    block: BlockProto {
                        block_id: event.block_id,
                        gen_stamp: event.generation,
                        num_bytes: Some(event.num_bytes),
                    },
                    status: match event.change {
                        BlockChange::Receiving => {
                            received_deleted_block_info_proto::BlockStatus::Receiving as i32
                        }
                        BlockChange::Received => {
                            received_deleted_block_info_proto::BlockStatus::Received as i32
                        }
                        BlockChange::Deleted => {
                            received_deleted_block_info_proto::BlockStatus::Deleted as i32
                        }
                    },
                    delete_hint: None,
                },
            )
        })
        .collect::<Result<Vec<_>, HdfsError>>()?;
    Ok(BlockReceivedAndDeletedRequestProto {
        registration: registration_proto(reg),
        block_pool_id: reg.block_pool_id.clone(),
        blocks: vec![received_storage(reg, blocks)],
    }
    .encode_to_vec())
}

pub fn decode_version(bytes: &[u8]) -> Result<NamespaceInfoProto, HdfsError> {
    let response = hdfs_proto::vendor::hadoop::hdfs::VersionResponseProto::decode(bytes)
        .map_err(|err| HdfsError::Protocol(format!("versionRequest response: {err}")))?;
    Ok(response.info)
}

pub fn decode_register(bytes: &[u8]) -> Result<RegisterDatanodeResponseProto, HdfsError> {
    RegisterDatanodeResponseProto::decode(bytes)
        .map_err(|err| HdfsError::Protocol(format!("registerDatanode response: {err}")))
}

pub fn decode_heartbeat(bytes: &[u8]) -> Result<HeartbeatResponseProto, HdfsError> {
    HeartbeatResponseProto::decode(bytes)
        .map_err(|err| HdfsError::Protocol(format!("sendHeartbeat response: {err}")))
}

pub fn decode_block_report(bytes: &[u8]) -> Result<BlockReportResponseProto, HdfsError> {
    BlockReportResponseProto::decode(bytes)
        .map_err(|err| HdfsError::Protocol(format!("blockReport response: {err}")))
}

pub fn decode_incremental_ack(bytes: &[u8]) -> Result<(), HdfsError> {
    BlockReceivedAndDeletedResponseProto::decode(bytes)
        .map(|_| ())
        .map_err(|err| HdfsError::Protocol(format!("blockReceivedAndDeleted response: {err}")))
}

pub fn ha_role(status: &NnhaStatusHeartbeatProto) -> (HaRole, u64) {
    let role = match nnha_status_heartbeat_proto::State::try_from(status.state) {
        Ok(nnha_status_heartbeat_proto::State::Active) => HaRole::Active,
        Ok(nnha_status_heartbeat_proto::State::Standby) => HaRole::Standby,
        Ok(nnha_status_heartbeat_proto::State::Observer) => HaRole::Observer,
        Err(_) => HaRole::Unknown,
    };
    (role, status.txid)
}

fn registration_proto(
    reg: &Registration,
) -> hdfs_proto::vendor::hadoop::hdfs::datanode::DatanodeRegistrationProto {
    hdfs_proto::vendor::hadoop::hdfs::datanode::DatanodeRegistrationProto {
        datanode_id: DatanodeIdProto {
            ip_addr: reg.ip_addr.clone(),
            host_name: reg.hostname.clone(),
            datanode_uuid: reg.uuid.clone(),
            xfer_port: reg.xfer_port,
            info_port: reg.info_port,
            ipc_port: reg.ipc_port,
            info_secure_port: None,
        },
        storage_info: StorageInfoProto {
            layout_version: reg.layout_version,
            namespce_id: reg.namespace_id,
            cluster_id: reg.cluster_id.clone(),
            c_time: reg.ctime,
        },
        keys: ExportedBlockKeysProto {
            is_block_token_enabled: false,
            key_update_interval: 0,
            token_life_time: 0,
            current_key: BlockKeyProto {
                key_id: 0,
                expiry_date: 0,
                key_bytes: None,
            },
            all_keys: Vec::new(),
        },
        software_version: SOFTWARE_VERSION.to_string(),
    }
}

#[allow(deprecated)]
fn storage_report(reg: &Registration, stats: &StorageStats) -> StorageReportProto {
    StorageReportProto {
        storage_uuid: reg.storage_uuid.clone(),
        failed: Some(false),
        capacity: Some(stats.capacity),
        dfs_used: Some(stats.dfs_used),
        remaining: Some(stats.remaining),
        block_pool_used: Some(stats.block_pool_used),
        storage: Some(volume(reg)),
        non_dfs_used: None,
        mount: None,
    }
}

fn volume(reg: &Registration) -> DatanodeStorageProto {
    DatanodeStorageProto {
        storage_uuid: reg.storage_uuid.clone(),
        state: None,
        storage_type: None,
    }
}

#[allow(deprecated)]
fn received_storage(
    reg: &Registration,
    blocks: Vec<hdfs_proto::vendor::hadoop::hdfs::datanode::ReceivedDeletedBlockInfoProto>,
) -> StorageReceivedDeletedBlocksProto {
    StorageReceivedDeletedBlocksProto {
        storage_uuid: reg.storage_uuid.clone(),
        blocks,
        storage: Some(volume(reg)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registration() -> Registration {
        Registration {
            ip_addr: "192.168.1.50".into(),
            hostname: "chip010.local".into(),
            uuid: "dn".into(),
            xfer_port: 9866,
            info_port: 9864,
            ipc_port: 9867,
            layout_version: 0,
            namespace_id: 1,
            cluster_id: "CID".into(),
            ctime: 1,
            block_pool_id: "BP-1".into(),
            storage_uuid: "DS-1".into(),
        }
    }

    #[test]
    fn block_report_sends_the_list_without_number_of_blocks() {
        let reg = registration();
        let blocks = [ReportedBlock {
            block_id: 7,
            len: 4096,
            generation: 1001,
        }];
        for reported in [blocks.as_slice(), &[][..]] {
            let bytes = encode_block_report(&reg, 1, reported).unwrap();
            let decoded = BlockReportRequestProto::decode(bytes.as_slice()).unwrap();
            let report = &decoded.reports[0];
            assert!(report.number_of_blocks.is_none());
            assert!(report.blocks_buffers.is_empty());
            assert_eq!(report.blocks.len(), reported.len() * 3);
        }
        let bytes = encode_block_report(&reg, 1, &blocks).unwrap();
        let decoded = BlockReportRequestProto::decode(bytes.as_slice()).unwrap();
        assert_eq!(decoded.reports[0].blocks, vec![7, 4096, 1001]);
    }
}
