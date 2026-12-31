//! `DatanodeProtocol` request and response bodies for Hadoop 3.5.0.
//!
//! Field numbers come from the vendored protos. Block tokens are off
//! (`hadoop.security.authentication` is SIMPLE and there is no
//! `dfs.encrypt.data.transfer` / `dfs.data.transfer.protection`).

use hdfs_proto::vendor::hadoop::hdfs::datanode::{
    received_deleted_block_info_proto, BlockReceivedAndDeletedRequestProto,
    BlockReceivedAndDeletedResponseProto, BlockReportContextProto, BlockReportRequestProto,
    BlockReportResponseProto, CommitBlockSynchronizationRequestProto,
    CommitBlockSynchronizationResponseProto, HeartbeatRequestProto, HeartbeatResponseProto,
    RegisterDatanodeRequestProto, RegisterDatanodeResponseProto, StorageBlockReportProto,
    StorageReceivedDeletedBlocksProto,
};
use hdfs_proto::vendor::hadoop::hdfs::{
    nnha_status_heartbeat_proto, BlockKeyProto, BlockProto, DatanodeIdProto, DatanodeStorageProto,
    ExportedBlockKeysProto, ExtendedBlockProto, NamespaceInfoProto, NnhaStatusHeartbeatProto,
    StorageInfoProto, StorageReportProto, VersionRequestProto,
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
    /// StorageTypeProto value (default Disk = 1).
    pub storage_type: i32,
}

/// Byte counts and volume failure state on a heartbeat.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StorageStats {
    pub capacity: u64,
    pub dfs_used: u64,
    pub remaining: u64,
    pub block_pool_used: u64,
    pub blocks: u64,
    pub xmits_in_progress: u32,
    pub xceiver_count: u32,
    pub failed_volumes: u32,
    pub failed_storage_locations: Vec<String>,
    pub last_volume_failure_date: u64,
    pub estimated_capacity_lost_total: u64,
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
    /// Only the nameservice that owns this pool is told about the block.
    pub block_pool_id: String,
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
    crate::block_tokens::install_exported_keys_for_pool(
        &reg.block_pool_id,
        &response.registration.keys,
    );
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
        failed_volumes: Some(stats.failed_volumes),
        cache_capacity: Some(0),
        cache_used: Some(0),
        volume_failure_summary: if stats.failed_volumes > 0
            || !stats.failed_storage_locations.is_empty()
        {
            Some(
                hdfs_proto::vendor::hadoop::hdfs::datanode::VolumeFailureSummaryProto {
                    failed_storage_locations: stats.failed_storage_locations.clone(),
                    last_volume_failure_date: stats.last_volume_failure_date,
                    estimated_capacity_lost_total: stats.estimated_capacity_lost_total,
                },
            )
        } else {
            None
        },
        request_full_block_report_lease: Some(false),
        slow_peers: Vec::new(),
        slow_disks: Vec::new(),
    }
    .encode_to_vec()
}

/// One finalized replica in a full block report: id, length, generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReportedBlock {
    pub block_id: u64,
    pub len: u64,
    pub generation: u64,
    /// `ReplicaState` on the wire. `FINALIZED` is 0 and `RBW` is 1.
    pub state: u64,
    /// Empty for the phase-1 layout. An adopted volume sets the block pool.
    pub block_pool_id: String,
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
    // Hadoop 3.5 DataNodes send `BlockListAsLongs.Builder`: `numberOfBlocks`
    // plus `blocksBuffers` of protobuf varints, and they leave `blocks` empty.
    // Setting both is what `DatanodeProtocolServerSideTranslatorPB` rejects.
    // Each replica is zigzag(blockId), raw varint length, raw varint
    // generation stamp, raw varint replica state (`FINALIZED` is 0). An empty
    // report is a zero count and no buffers, which skips the longs decoder.
    let mut buffer = Vec::new();
    for block in blocks {
        append_block_report_replica(
            &mut buffer,
            block.block_id,
            block.len,
            block.generation,
            block.state,
        );
    }
    let count = u64::try_from(blocks.len()).unwrap_or(u64::MAX);
    Ok(BlockReportRequestProto {
        registration: registration_proto(reg),
        block_pool_id: reg.block_pool_id.clone(),
        reports: vec![StorageBlockReportProto {
            storage: volume(reg),
            blocks: Vec::new(),
            number_of_blocks: Some(count),
            blocks_buffers: if buffer.is_empty() {
                Vec::new()
            } else {
                vec![buffer]
            },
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

pub fn encode_commit_block_synchronization(
    reg: &Registration,
    pool_id: &str,
    block_id: u64,
    generation: u64,
    new_generation: u64,
    new_length: u64,
) -> Vec<u8> {
    encode_commit_block_synchronization_targets(
        pool_id,
        block_id,
        generation,
        new_generation,
        new_length,
        &[DatanodeIdProto {
            ip_addr: reg.ip_addr.clone(),
            host_name: reg.hostname.clone(),
            datanode_uuid: reg.uuid.clone(),
            xfer_port: reg.xfer_port,
            info_port: reg.info_port,
            ipc_port: reg.ipc_port,
            info_secure_port: None,
        }],
        std::slice::from_ref(&reg.storage_uuid),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn encode_commit_block_synchronization_targets(
    pool_id: &str,
    block_id: u64,
    generation: u64,
    new_generation: u64,
    new_length: u64,
    targets: &[DatanodeIdProto],
    storages: &[String],
) -> Vec<u8> {
    CommitBlockSynchronizationRequestProto {
        block: ExtendedBlockProto {
            pool_id: pool_id.to_string(),
            block_id,
            generation_stamp: generation,
            num_bytes: Some(new_length),
        },
        new_gen_stamp: new_generation,
        new_length,
        close_file: true,
        delete_block: false,
        new_taragets: targets.to_vec(),
        new_target_storages: storages.to_vec(),
    }
    .encode_to_vec()
}

pub fn encode_commit_block_synchronization_delete(
    pool_id: &str,
    block_id: u64,
    generation: u64,
    new_generation: u64,
) -> Vec<u8> {
    CommitBlockSynchronizationRequestProto {
        block: ExtendedBlockProto {
            pool_id: pool_id.to_string(),
            block_id,
            generation_stamp: generation,
            num_bytes: Some(0),
        },
        new_gen_stamp: new_generation,
        new_length: 0,
        close_file: true,
        delete_block: true,
        new_taragets: Vec::new(),
        new_target_storages: Vec::new(),
    }
    .encode_to_vec()
}

pub fn decode_commit_ack(bytes: &[u8]) -> Result<(), HdfsError> {
    CommitBlockSynchronizationResponseProto::decode(bytes)
        .map(|_| ())
        .map_err(|err| HdfsError::Protocol(format!("commitBlockSynchronization response: {err}")))
}

pub fn decode_incremental_ack(bytes: &[u8]) -> Result<(), HdfsError> {
    BlockReceivedAndDeletedResponseProto::decode(bytes)
        .map(|_| ())
        .map_err(|err| HdfsError::Protocol(format!("blockReceivedAndDeleted response: {err}")))
}

pub fn encode_report_bad_blocks(
    reg: &Registration,
    bad_blocks: &[crate::replica::BadBlockReport],
) -> Vec<u8> {
    use hdfs_proto::vendor::hadoop::common::TokenProto;
    use hdfs_proto::vendor::hadoop::hdfs::datanode::ReportBadBlocksRequestProto;
    use hdfs_proto::vendor::hadoop::hdfs::{
        DatanodeInfoProto, ExtendedBlockProto, LocatedBlockProto, StorageTypeProto,
    };

    let dn_info = DatanodeInfoProto {
        id: DatanodeIdProto {
            ip_addr: reg.ip_addr.clone(),
            host_name: reg.hostname.clone(),
            datanode_uuid: reg.uuid.clone(),
            xfer_port: reg.xfer_port,
            info_port: reg.info_port,
            ipc_port: reg.ipc_port,
            info_secure_port: None,
        },
        capacity: None,
        dfs_used: None,
        remaining: None,
        block_pool_used: None,
        last_update: None,
        xceiver_count: None,
        location: None,
        non_dfs_used: None,
        admin_state: None,
        cache_capacity: None,
        cache_used: None,
        last_update_monotonic: None,
        upgrade_domain: None,
        last_block_report_time: None,
        last_block_report_monotonic: None,
        num_blocks: None,
        software_version: None,
    };
    let blocks = bad_blocks
        .iter()
        .map(|item| {
            let pool_id = if item.pool_id.is_empty() {
                reg.block_pool_id.clone()
            } else {
                item.pool_id.clone()
            };
            LocatedBlockProto {
                b: ExtendedBlockProto {
                    pool_id,
                    block_id: item.block_id,
                    generation_stamp: item.generation_stamp,
                    num_bytes: Some(item.num_bytes),
                },
                offset: 0,
                locs: vec![dn_info.clone()],
                corrupt: true,
                block_token: TokenProto {
                    identifier: Vec::new(),
                    password: Vec::new(),
                    kind: String::new(),
                    service: String::new(),
                },
                is_cached: Vec::new(),
                storage_types: vec![StorageTypeProto::Disk as i32],
                storage_i_ds: vec![reg.storage_uuid.clone()],
                block_indices: None,
                block_tokens: Vec::new(),
            }
        })
        .collect();
    ReportBadBlocksRequestProto { blocks }.encode_to_vec()
}

pub fn decode_report_bad_blocks_ack(bytes: &[u8]) -> Result<(), HdfsError> {
    hdfs_proto::vendor::hadoop::hdfs::datanode::ReportBadBlocksResponseProto::decode(bytes)
        .map(|_| ())
        .map_err(|err| HdfsError::Protocol(format!("reportBadBlocks response: {err}")))
}

pub fn encode_error_report(reg: &Registration, error_code: u32, msg: &str) -> Vec<u8> {
    hdfs_proto::vendor::hadoop::hdfs::datanode::ErrorReportRequestProto {
        registartion: registration_proto(reg),
        error_code,
        msg: msg.to_string(),
    }
    .encode_to_vec()
}

pub fn decode_error_report_ack(bytes: &[u8]) -> Result<(), HdfsError> {
    hdfs_proto::vendor::hadoop::hdfs::datanode::ErrorReportResponseProto::decode(bytes)
        .map(|_| ())
        .map_err(|err| HdfsError::Protocol(format!("errorReport response: {err}")))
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

/// One replica in a `blocksBuffers` blob, matching `BlockListAsLongs.Builder.add`.
fn append_block_report_replica(
    out: &mut Vec<u8>,
    block_id: u64,
    len: u64,
    generation: u64,
    state: u64,
) {
    write_varint(out, zigzag_i64(block_id as i64));
    write_varint(out, len);
    write_varint(out, generation);
    write_varint(out, state);
}

fn zigzag_i64(n: i64) -> u64 {
    ((n << 1) ^ (n >> 63)) as u64
}

fn write_varint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

fn volume(reg: &Registration) -> DatanodeStorageProto {
    let st = if reg.storage_type == 0 {
        hdfs_proto::vendor::hadoop::hdfs::StorageTypeProto::Disk as i32
    } else {
        reg.storage_type
    };
    DatanodeStorageProto {
        storage_uuid: reg.storage_uuid.clone(),
        state: None,
        storage_type: Some(st),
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
            ip_addr: "192.0.2.50".into(),
            hostname: "nodea.example".into(),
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
            storage_type: 1,
        }
    }

    #[test]
    fn block_report_matches_block_list_as_longs_buffers() {
        let reg = registration();
        let empty = decode_report(&encode_block_report(&reg, 1, &[]).unwrap());
        assert!(empty.blocks.is_empty());
        assert_eq!(empty.number_of_blocks, Some(0));
        assert!(empty.blocks_buffers.is_empty());

        let blocks = [ReportedBlock {
            block_id: 7,
            len: 4096,
            generation: 1001,
            state: 0,
            block_pool_id: String::new(),
        }];
        let report = decode_report(&encode_block_report(&reg, 1, &blocks).unwrap());
        assert!(report.blocks.is_empty());
        assert_eq!(report.number_of_blocks, Some(1));
        // Builder.add: zigzag(7)=14, varint(4096)=80 20, varint(1001)=e9 07, FINALIZED=0.
        assert_eq!(
            report.blocks_buffers,
            vec![vec![0x0e, 0x80, 0x20, 0xe9, 0x07, 0x00]]
        );
        let decoded = decode_hadoop_buffers(1, &report.blocks_buffers[0]);
        assert_eq!(
            legacy_longs(&decoded),
            vec![1, 0, 7, 4096, 1001, -1, -1, -1]
        );
    }

    #[test]
    fn buffer_decoder_keeps_finalized_then_uc_with_the_delimiter() {
        let mut buffer = Vec::new();
        append_block_report_replica(&mut buffer, 7, 4096, 1001, 0);
        append_block_report_replica(&mut buffer, 9, 10, 3, 1);
        let decoded = decode_hadoop_buffers(2, &buffer);
        assert_eq!(
            legacy_longs(&decoded),
            vec![1, 1, 7, 4096, 1001, -1, -1, -1, 9, 10, 3, 1]
        );
    }

    fn decode_report(bytes: &[u8]) -> StorageBlockReportProto {
        let decoded = BlockReportRequestProto::decode(bytes).unwrap();
        decoded.reports.into_iter().next().unwrap()
    }

    struct DecodedReplica {
        id: i64,
        len: u64,
        generation: u64,
        state: u64,
    }

    /// `BlockListAsLongs.BufferDecoder`: zigzag block id, 48-bit length, generation, 4-bit state.
    fn decode_hadoop_buffers(num_blocks: usize, buf: &[u8]) -> Vec<DecodedReplica> {
        const NUM_BYTES_MASK: u64 = u64::MAX >> 16;
        const STATE_MASK: u64 = 0xf;
        let mut index = 0usize;
        let mut out = Vec::with_capacity(num_blocks);
        for _ in 0..num_blocks {
            let id = zigzag_decode(read_varint(buf, &mut index));
            let len = read_varint(buf, &mut index) & NUM_BYTES_MASK;
            let generation = read_varint(buf, &mut index);
            let state = read_varint(buf, &mut index) & STATE_MASK;
            out.push(DecodedReplica {
                id,
                len,
                generation,
                state,
            });
        }
        assert_eq!(index, buf.len());
        out
    }

    /// `BufferDecoder.getBlockListAsLongs`: counts, finalized triples, three -1s, then UC quads.
    fn legacy_longs(replicas: &[DecodedReplica]) -> Vec<i64> {
        let finalized = replicas.iter().filter(|replica| replica.state == 0).count();
        let uc = replicas.len() - finalized;
        let mut longs = vec![0i64; 2 + 3 * (finalized + 1) + 4 * uc];
        longs[0] = i64::try_from(finalized).unwrap();
        longs[1] = i64::try_from(uc).unwrap();
        let mut idx = 2usize;
        let mut uc_idx = idx + 3 * finalized;
        longs[uc_idx] = -1;
        longs[uc_idx + 1] = -1;
        longs[uc_idx + 2] = -1;
        uc_idx += 3;
        for replica in replicas {
            if replica.state == 0 {
                longs[idx] = replica.id;
                longs[idx + 1] = i64::try_from(replica.len).unwrap();
                longs[idx + 2] = i64::try_from(replica.generation).unwrap();
                idx += 3;
            } else {
                longs[uc_idx] = replica.id;
                longs[uc_idx + 1] = i64::try_from(replica.len).unwrap();
                longs[uc_idx + 2] = i64::try_from(replica.generation).unwrap();
                longs[uc_idx + 3] = i64::try_from(replica.state).unwrap();
                uc_idx += 4;
            }
        }
        longs
    }

    fn read_varint(data: &[u8], index: &mut usize) -> u64 {
        let mut value = 0u64;
        let mut shift = 0;
        for _ in 0..10 {
            let byte = data[*index];
            *index += 1;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return value;
            }
            shift += 7;
        }
        panic!("varint");
    }

    fn zigzag_decode(n: u64) -> i64 {
        ((n >> 1) as i64) ^ -((n & 1) as i64)
    }
}
