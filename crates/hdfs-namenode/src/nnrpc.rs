//! ClientProtocol and DatanodeProtocol on the NameNode RPC port.
//!
//! Writes run only while the process is active. A standby write is
//! `org.apache.hadoop.ipc.StandbyException`. ClientProtocol reads run on
//! Active and Observer; Standby throws the same exception so a client can
//! fail over (`StandbyState.checkOperation`).

use hdfs_proto::vendor::hadoop::common::HaServiceStateProto;
use hdfs_proto::vendor::hadoop::hdfs::datanode::{
    block_command_proto, datanode_command_proto, received_deleted_block_info_proto,
    BlockCommandProto, BlockEcReconstructionCommandProto, BlockReceivedAndDeletedRequestProto,
    BlockReceivedAndDeletedResponseProto, BlockRecoveryCommandProto, BlockReportRequestProto,
    BlockReportResponseProto, CommitBlockSynchronizationRequestProto,
    CommitBlockSynchronizationResponseProto, DatanodeCommandProto, HeartbeatRequestProto,
    HeartbeatResponseProto, RegisterDatanodeRequestProto, RegisterDatanodeResponseProto,
};
use hdfs_proto::vendor::hadoop::hdfs::{
    datanode_info_proto, hdfs_file_status_proto, AddBlockRequestProto, AddBlockResponseProto,
    AddCacheDirectiveRequestProto, AddCacheDirectiveResponseProto, AddCachePoolRequestProto,
    AddCachePoolResponseProto, AddErasureCodingPoliciesRequestProto,
    AddErasureCodingPoliciesResponseProto, AllowSnapshotRequestProto, AllowSnapshotResponseProto,
    AppendRequestProto, AppendResponseProto, BlockEcReconstructionInfoProto, BlockProto,
    BlockStoragePolicyProto, CacheDirectiveEntryProto, CacheDirectiveStatsProto,
    CachePoolEntryProto, CachePoolInfoProto, CachePoolStatsProto, CheckAccessRequestProto,
    CheckAccessResponseProto, ChecksumTypeProto, CompleteRequestProto, CompleteResponseProto,
    ConcatRequestProto, ConcatResponseProto, ContentSummaryProto, CorruptFileBlocksProto,
    CreateEncryptionZoneRequestProto, CreateEncryptionZoneResponseProto, CreateFlagProto,
    CreateRequestProto, CreateResponseProto, CreateSnapshotRequestProto,
    CreateSnapshotResponseProto, CreateSymlinkRequestProto, CreateSymlinkResponseProto,
    CryptoProtocolVersionProto, DatanodeIdProto, DatanodeInfoProto, DatanodeInfosProto,
    DatanodeReportTypeProto, DeleteSnapshotRequestProto, DeleteSnapshotResponseProto,
    DisableErasureCodingPolicyRequestProto, DisableErasureCodingPolicyResponseProto,
    DisallowSnapshotRequestProto, DisallowSnapshotResponseProto,
    EnableErasureCodingPolicyRequestProto, EnableErasureCodingPolicyResponseProto,
    ExtendedBlockProto, FsPermissionProto, FsServerDefaultsProto, FsyncRequestProto,
    FsyncResponseProto, GetAclStatusRequestProto, GetAclStatusResponseProto,
    GetAdditionalDatanodeRequestProto, GetAdditionalDatanodeResponseProto,
    GetBlockLocationsRequestProto, GetBlockLocationsResponseProto, GetContentSummaryRequestProto,
    GetContentSummaryResponseProto, GetEcTopologyResultForPoliciesRequestProto,
    GetEcTopologyResultForPoliciesResponseProto, GetErasureCodingCodecsRequestProto,
    GetErasureCodingCodecsResponseProto, GetErasureCodingPoliciesRequestProto,
    GetErasureCodingPoliciesResponseProto, GetErasureCodingPolicyRequestProto,
    GetErasureCodingPolicyResponseProto, GetEzForPathRequestProto, GetEzForPathResponseProto,
    GetFileInfoRequestProto, GetFileLinkInfoRequestProto, GetFsStatsResponseProto,
    GetFsStatusRequestProto, GetLinkTargetRequestProto, GetLinkTargetResponseProto,
    GetQuotaUsageRequestProto, GetQuotaUsageResponseProto, GetServerDefaultsRequestProto,
    GetServerDefaultsResponseProto, GetSnapshotDiffReportListingRequestProto,
    GetSnapshotDiffReportListingResponseProto, GetSnapshotDiffReportRequestProto,
    GetSnapshotDiffReportResponseProto, GetSnapshotListingRequestProto,
    GetSnapshotListingResponseProto, GetSnapshottableDirListingRequestProto,
    GetSnapshottableDirListingResponseProto, GetStoragePoliciesRequestProto,
    GetStoragePoliciesResponseProto, GetStoragePolicyRequestProto, GetStoragePolicyResponseProto,
    GetXAttrsRequestProto, GetXAttrsResponseProto, HaServiceStateRequestProto,
    HaServiceStateResponseProto, HdfsFileStatusProto, IsFileClosedRequestProto,
    IsFileClosedResponseProto, ListCacheDirectivesRequestProto, ListCacheDirectivesResponseProto,
    ListCachePoolsRequestProto, ListCachePoolsResponseProto, ListCorruptFileBlocksRequestProto,
    ListCorruptFileBlocksResponseProto, ListEncryptionZonesRequestProto,
    ListEncryptionZonesResponseProto, ListReencryptionStatusRequestProto,
    ListReencryptionStatusResponseProto, ListXAttrsRequestProto, ListXAttrsResponseProto,
    LocatedBlockProto, LocatedBlocksProto, MkdirsRequestProto, MkdirsResponseProto,
    ModifyAclEntriesRequestProto, ModifyAclEntriesResponseProto, ModifyCacheDirectiveRequestProto,
    ModifyCacheDirectiveResponseProto, ModifyCachePoolRequestProto, ModifyCachePoolResponseProto,
    NnhaStatusHeartbeatProto, QuotaUsageProto, RecoverLeaseRequestProto, RecoverLeaseResponseProto,
    RecoveringBlockProto, ReencryptEncryptionZoneRequestProto, RefreshNodesRequestProto,
    RefreshNodesResponseProto, RemoveAclEntriesRequestProto, RemoveAclEntriesResponseProto,
    RemoveAclRequestProto, RemoveAclResponseProto, RemoveCacheDirectiveRequestProto,
    RemoveCacheDirectiveResponseProto, RemoveCachePoolRequestProto, RemoveCachePoolResponseProto,
    RemoveDefaultAclRequestProto, RemoveDefaultAclResponseProto,
    RemoveErasureCodingPolicyRequestProto, RemoveErasureCodingPolicyResponseProto,
    RemoveXAttrRequestProto, RemoveXAttrResponseProto, RenameSnapshotRequestProto,
    RenameSnapshotResponseProto, RenewLeaseRequestProto, RenewLeaseResponseProto,
    SatisfyStoragePolicyRequestProto, SatisfyStoragePolicyResponseProto, SetAclRequestProto,
    SetAclResponseProto, SetErasureCodingPolicyRequestProto, SetErasureCodingPolicyResponseProto,
    SetOwnerRequestProto, SetOwnerResponseProto, SetPermissionRequestProto,
    SetPermissionResponseProto, SetQuotaRequestProto, SetQuotaResponseProto,
    SetReplicationRequestProto, SetReplicationResponseProto, SetStoragePolicyRequestProto,
    SetStoragePolicyResponseProto, SetTimesRequestProto, SetTimesResponseProto,
    SetXAttrRequestProto, SetXAttrResponseProto, StorageTypeQuotaInfoProto,
    StorageTypeQuotaInfosProto, TruncateRequestProto, TruncateResponseProto,
    UnsetErasureCodingPolicyRequestProto, UnsetErasureCodingPolicyResponseProto,
    UnsetStoragePolicyRequestProto, UnsetStoragePolicyResponseProto,
    UpdateBlockForPipelineRequestProto, UpdateBlockForPipelineResponseProto,
    UpdatePipelineRequestProto, UpdatePipelineResponseProto,
};
use std::net::IpAddr;

use hdfs_proto::HdfsError;
use prost::Message;

use crate::process::{NameNodeProcess, PendingEdit, ProcessRole};

/// Methods that are not HAServiceProtocol. These do not require the superuser.
#[must_use]
pub fn is_namesystem_method(method: &str) -> bool {
    matches!(
        method,
        "getServerDefaults"
            | "getFileInfo"
            | "getFileLinkInfo"
            | "getStoragePolicies"
            | "getStoragePolicy"
            | "getErasureCodingPolicies"
            | "getErasureCodingCodecs"
            | "getErasureCodingPolicy"
            | "getECTopologyResultForPolicies"
            | "setErasureCodingPolicy"
            | "unsetErasureCodingPolicy"
            | "enableErasureCodingPolicy"
            | "disableErasureCodingPolicy"
            | "addErasureCodingPolicies"
            | "removeErasureCodingPolicy"
            | "listEncryptionZones"
            | "getEZForPath"
            | "listReencryptionStatus"
            | "isFileClosed"
            | "getLinkTarget"
            | "createSymlink"
            | "getListing"
            | "getBlockLocations"
            | "getFsStats"
            | "getFsReplicatedBlockStats"
            | "getContentSummary"
            | "getQuotaUsage"
            | "listCorruptFileBlocks"
            | "listOpenFiles"
            | "metaSave"
            | "reportBadBlocks"
            | "errorReport"
            | "refreshNodes"
            | "startReconfiguration"
            | "getReconfigurationStatus"
            | "listReconfigurableProperties"
            | "refreshServiceAcl"
            | "refreshUserToGroupsMappings"
            | "refreshSuperUserGroupsConfiguration"
            | "refreshCallQueue"
            | "refresh"
            | "getDatanodeStorageReport"
            | "addCachePool"
            | "modifyCachePool"
            | "removeCachePool"
            | "addCacheDirective"
            | "modifyCacheDirective"
            | "removeCacheDirective"
            | "listCachePools"
            | "listCacheDirectives"
            | "setQuota"
            | "setReplication"
            | "setStoragePolicy"
            | "unsetStoragePolicy"
            | "satisfyStoragePolicy"
            | "createEncryptionZone"
            | "reencryptEncryptionZone"
            | "setPermission"
            | "setOwner"
            | "append"
            | "truncate"
            | "concat"
            | "mkdirs"
            | "rename"
            | "rename2"
            | "delete"
            | "abandonBlock"
            | "create"
            | "addBlock"
            | "getAdditionalDatanode"
            | "updateBlockForPipeline"
            | "updatePipeline"
            | "complete"
            | "renewLease"
            | "recoverLease"
            | "commitBlockSynchronization"
            | "registerDatanode"
            | "sendHeartbeat"
            | "blockReport"
            | "blockReceivedAndDeleted"
            | "versionRequest"
            | "getDatanodeReport"
            | "rollEditLog"
            | "rollEdits"
            | "setSafeMode"
            | "saveNamespace"
            | "fsync"
            | "getHAServiceState"
            | "getBlocks"
            | "getBlockKeys"
            | "getDataEncryptionKey"
            | "setBalancerBandwidth"
            | "isUpgradeFinalized"
            | "isRollingUpgrade"
            | "getDelegationToken"
            | "renewDelegationToken"
            | "cancelDelegationToken"
            | "setTimes"
            | "checkAccess"
            | "getAclStatus"
            | "modifyAclEntries"
            | "removeAclEntries"
            | "removeDefaultAcl"
            | "removeAcl"
            | "setAcl"
            | "setXAttr"
            | "getXAttrs"
            | "listXAttrs"
            | "removeXAttr"
            | "allowSnapshot"
            | "disallowSnapshot"
            | "createSnapshot"
            | "deleteSnapshot"
            | "renameSnapshot"
            | "getSnapshottableDirListing"
            | "getSnapshotListing"
            | "getSnapshotDiffReport"
            | "getSnapshotDiffReportListing"
            | "msync"
    )
}

/// Read-only ClientProtocol / DatanodeProtocol methods. These need only
/// `&NameNodeProcess`, so concurrent RPCs can share the namesystem read lock.
#[must_use]
pub fn is_readonly_method(method: &str) -> bool {
    matches!(
        method,
        "getServerDefaults"
            | "getFileInfo"
            | "getFileLinkInfo"
            | "getStoragePolicies"
            | "getStoragePolicy"
            | "getErasureCodingPolicies"
            | "getErasureCodingCodecs"
            | "getErasureCodingPolicy"
            | "getECTopologyResultForPolicies"
            | "listEncryptionZones"
            | "getEZForPath"
            | "listReencryptionStatus"
            | "isFileClosed"
            | "getLinkTarget"
            | "getListing"
            | "getBlockLocations"
            | "getFsStats"
            | "getFsReplicatedBlockStats"
            | "getContentSummary"
            | "getQuotaUsage"
            | "listCorruptFileBlocks"
            | "listOpenFiles"
            | "getReconfigurationStatus"
            | "listReconfigurableProperties"
            | "versionRequest"
            | "getDatanodeReport"
            | "getDatanodeStorageReport"
            | "getBlocks"
            | "getDataEncryptionKey"
            | "isUpgradeFinalized"
            | "isRollingUpgrade"
            | "getAclStatus"
            | "checkAccess"
            | "getXAttrs"
            | "listXAttrs"
            | "getSnapshottableDirListing"
            | "getSnapshotListing"
            | "getSnapshotDiffReport"
            | "getSnapshotDiffReportListing"
            | "listCachePools"
            | "listCacheDirectives"
            | "msync"
    )
}

/// ClientProtocol methods annotated `@ReadOnly(isCoordinated = true)` in
/// Hadoop 3.5.0 (`GlobalStateIdContext.java`). On an Observer with
/// `dfs.namenode.state.context.enabled = true`, these require a client
/// `stateId` and defer until the Observer's applied txid catches up.
#[must_use]
pub fn is_coordinated_read(method: &str) -> bool {
    matches!(
        method,
        "getServerDefaults"
            | "getFileInfo"
            | "getFileLinkInfo"
            | "getStoragePolicies"
            | "getStoragePolicy"
            | "getErasureCodingPolicies"
            | "getErasureCodingCodecs"
            | "getErasureCodingPolicy"
            | "getECTopologyResultForPolicies"
            | "listEncryptionZones"
            | "getEZForPath"
            | "listReencryptionStatus"
            | "isFileClosed"
            | "getLinkTarget"
            | "getListing"
            | "getBlockLocations"
            | "getContentSummary"
            | "listCorruptFileBlocks"
            | "listOpenFiles"
            | "getDataEncryptionKey"
            | "getAclStatus"
            | "checkAccess"
            | "getXAttrs"
            | "listXAttrs"
            | "getSnapshottableDirListing"
            | "getSnapshotListing"
            | "getSnapshotDiffReport"
            | "getSnapshotDiffReportListing"
            | "listCachePools"
            | "listCacheDirectives"
    )
}

/// Handle one read-only namesystem RPC.
pub fn dispatch_readonly(
    method: &str,
    body: &[u8],
    process: &NameNodeProcess,
    peer_ip: Option<&str>,
) -> Result<Vec<u8>, HdfsError> {
    dispatch_readonly_with_caller(method, body, process, peer_ip, None)
}

/// Handle one read-only namesystem RPC with an authenticated caller identity.
pub fn dispatch_readonly_with_caller(
    method: &str,
    body: &[u8],
    process: &NameNodeProcess,
    peer_ip: Option<&str>,
    caller: Option<&str>,
) -> Result<Vec<u8>, HdfsError> {
    dispatch_readonly_with_auth(method, body, process, peer_ip, caller, None)
}

/// Handle one read-only namesystem RPC with authenticated caller and optional PQE binding.
/// Dispatch non-edit write RPCs (`blockReceivedAndDeleted`, `sendHeartbeat`,
/// `renewLease`, `blockReport`) with protobuf decode/encode outside
/// `process.write()` and without holding `journal_coord` or `service.write()`.
pub fn dispatch_non_edit(
    method: &str,
    body: &[u8],
    process_lock: &std::sync::RwLock<NameNodeProcess>,
    peer_ip: Option<&str>,
) -> Result<Vec<u8>, HdfsError> {
    let op = crate::lockstats::LockOp::from_rpc_method(method);
    match method {
        "renewLease" => {
            let request = RenewLeaseRequestProto::decode(body).map_err(proto)?;
            // Hadoop 3.5.0 `NameNodeRpcServer.renewLease` (1182-1192).
            if !request.namespaces.is_empty() {
                return Err(HdfsError::Protocol(format!(
                    "namespaces({}) should be null or empty",
                    request.namespaces.join(", ")
                )));
            }
            {
                let t_wait = std::time::Instant::now();
                let mut process = process_lock.write().unwrap_or_else(|err| err.into_inner());
                let wait_us = t_wait.elapsed().as_micros() as u64;
                let t_hold = std::time::Instant::now();
                if crate::process::published_pending() {
                    process.absorb_published();
                }
                let res = process.renew_lease(&request.client_name);
                let hold_us = t_hold.elapsed().as_micros() as u64;
                drop(process);
                crate::lockstats::record(op, wait_us, hold_us);
                res?;
            }
            let mut out = Vec::new();
            RenewLeaseResponseProto {}.encode(&mut out).map_err(proto)?;
            Ok(out)
        }
        "blockReceivedAndDeleted" => {
            let request = BlockReceivedAndDeletedRequestProto::decode(body).map_err(proto)?;
            let uuid = request.registration.datanode_id.datanode_uuid.clone();
            {
                let t_wait = std::time::Instant::now();
                let mut process = process_lock.write().unwrap_or_else(|err| err.into_inner());
                let wait_us = t_wait.elapsed().as_micros() as u64;
                let t_hold = std::time::Instant::now();
                if crate::process::published_pending() {
                    process.absorb_published();
                }
                let mut res = Ok(());
                'outer: for storage in &request.blocks {
                    let storage_id = storage
                        .storage
                        .as_ref()
                        .map(|item| item.storage_uuid.as_str())
                        .unwrap_or_else(|| {
                            #[allow(deprecated)]
                            {
                                storage.storage_uuid.as_str()
                            }
                        });
                    for block in &storage.blocks {
                        let bytes = block.block.num_bytes.unwrap_or(0);
                        if block.status
                            == received_deleted_block_info_proto::BlockStatus::Received as i32
                        {
                            if let Err(err) = process.received(
                                &uuid,
                                storage_id,
                                block.block.block_id,
                                bytes,
                                block.block.gen_stamp,
                            ) {
                                res = Err(err);
                                break 'outer;
                            }
                        } else if block.status
                            == received_deleted_block_info_proto::BlockStatus::Deleted as i32
                        {
                            if let Err(err) = process.deleted(
                                &uuid,
                                storage_id,
                                block.block.block_id,
                                bytes,
                                block.block.gen_stamp,
                            ) {
                                res = Err(err);
                                break 'outer;
                            }
                        }
                    }
                }
                let hold_us = t_hold.elapsed().as_micros() as u64;
                drop(process);
                crate::lockstats::record(op, wait_us, hold_us);
                res?;
            }
            let mut out = Vec::new();
            BlockReceivedAndDeletedResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "blockReport" => {
            let br_started = std::time::Instant::now();
            let request = BlockReportRequestProto::decode(body).map_err(proto)?;
            let uuid = request.registration.datanode_id.datanode_uuid.clone();
            // Decode all storage block lists outside the namesystem write lock.
            let mut decoded = Vec::with_capacity(request.reports.len());
            let br_storage_types: Vec<(String, crate::storage_policy::StorageType)> = request
                .reports
                .iter()
                .filter(|r| !r.storage.storage_uuid.is_empty())
                .map(|r| {
                    let st = r
                        .storage
                        .storage_type
                        .map(crate::storage_policy::StorageType::from_proto_i32)
                        .unwrap_or(crate::storage_policy::StorageType::Disk);
                    (r.storage.storage_uuid.clone(), st)
                })
                .collect();
            for report in &request.reports {
                let storage = report.storage.storage_uuid.clone();
                let blocks = if !report.blocks_buffers.is_empty() {
                    decode_buffers(&report.blocks_buffers)?
                } else {
                    decode_legacy(&report.blocks)?
                };
                decoded.push((storage, blocks));
            }
            {
                let t_wait = std::time::Instant::now();
                let mut process = process_lock.write().unwrap_or_else(|err| err.into_inner());
                let wait_us = t_wait.elapsed().as_micros() as u64;
                let t_hold = std::time::Instant::now();
                if crate::process::published_pending() {
                    process.absorb_published();
                }
                let mut res = Ok(());
                process.set_datanode_storage_types(&uuid, br_storage_types);
                for (storage, blocks) in &decoded {
                    let storage_started = std::time::Instant::now();
                    if let Err(err) = process.full_report(&uuid, storage, blocks) {
                        res = Err(err);
                        break;
                    }
                    process.noted_block_report(&uuid, storage);
                    crate::metrics::nn_metrics()
                        .record_storage_block_report(storage_started.elapsed());
                }
                let hold_us = t_hold.elapsed().as_micros() as u64;
                drop(process);
                crate::lockstats::record(op, wait_us, hold_us);
                res?;
            }
            crate::metrics::nn_metrics().record_block_report(br_started.elapsed());
            let mut out = Vec::new();
            BlockReportResponseProto { cmd: None }
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "sendHeartbeat" => {
            let mut request = HeartbeatRequestProto::decode(body).map_err(proto)?;
            rewrite_unspecified_registration(&mut request.registration.datanode_id, peer_ip);
            let id = request.registration.datanode_id.clone();
            let uuid = id.datanode_uuid.clone();
            let mut capacity = 0u64;
            let mut used = 0u64;
            let mut remaining = 0u64;
            for report in &request.reports {
                capacity = capacity.saturating_add(report.capacity.unwrap_or(0));
                used = used.saturating_add(report.dfs_used.unwrap_or(0));
                remaining = remaining.saturating_add(report.remaining.unwrap_or(0));
            }
            let mut writable = Vec::new();
            let mut by_storage = std::collections::BTreeMap::new();
            for report in &request.reports {
                let rem = report.remaining.unwrap_or(0);
                let sid = report
                    .storage
                    .as_ref()
                    .filter(|storage| !storage.storage_uuid.is_empty())
                    .map(|storage| storage.storage_uuid.clone())
                    .unwrap_or_else(|| {
                        #[allow(deprecated)]
                        {
                            report.storage_uuid.clone()
                        }
                    });
                if !sid.is_empty() {
                    by_storage.insert(sid, rem);
                }
                if !report.failed.unwrap_or(false)
                    && report
                        .storage
                        .as_ref()
                        .is_none_or(|storage| storage.state.unwrap_or(0) == 0)
                {
                    writable.push(rem);
                }
            }
            let failed_volumes = request.failed_volumes.unwrap_or(0);
            let vol_report = match &request.volume_failure_summary {
                Some(summary) => crate::blockmap::VolumeFailureReport {
                    failed_volumes: failed_volumes.max(
                        u32::try_from(summary.failed_storage_locations.len()).unwrap_or(u32::MAX),
                    ),
                    last_volume_failure_date: summary.last_volume_failure_date,
                    estimated_capacity_lost_total: summary.estimated_capacity_lost_total,
                    failed_storage_locations: summary.failed_storage_locations.clone(),
                },
                None => crate::blockmap::VolumeFailureReport {
                    failed_volumes,
                    ..crate::blockmap::VolumeFailureReport::default()
                },
            };
            let reported_storage_types: Vec<(String, crate::storage_policy::StorageType)> = request
                .reports
                .iter()
                .filter_map(|report| {
                    let sid = report
                        .storage
                        .as_ref()
                        .filter(|s| !s.storage_uuid.is_empty())
                        .map(|s| s.storage_uuid.clone())
                        .unwrap_or_else(|| {
                            #[allow(deprecated)]
                            {
                                report.storage_uuid.clone()
                            }
                        });
                    if sid.is_empty() {
                        return None;
                    }
                    let st = report
                        .storage
                        .as_ref()
                        .and_then(|s| s.storage_type)
                        .map(crate::storage_policy::StorageType::from_proto_i32)
                        .unwrap_or(crate::storage_policy::StorageType::Disk);
                    Some((sid, st))
                })
                .collect();
            let storages: Vec<String> = request
                .reports
                .iter()
                .map(|report| {
                    if let Some(storage) = &report.storage {
                        if !storage.storage_uuid.is_empty() {
                            return storage.storage_uuid.clone();
                        }
                    }
                    #[allow(deprecated)]
                    {
                        report.storage_uuid.clone()
                    }
                })
                .filter(|storage| !storage.is_empty())
                .collect();
            let resp = {
                let t_wait = std::time::Instant::now();
                let mut process = process_lock.write().unwrap_or_else(|err| err.into_inner());
                let wait_us = t_wait.elapsed().as_micros() as u64;
                let t_hold = std::time::Instant::now();
                if crate::process::published_pending() {
                    process.absorb_published();
                }
                let built = (|| -> Result<HeartbeatResponseProto, HdfsError> {
                    if process.node(&uuid).is_none() {
                        process.register_addr_ports(
                            &uuid,
                            &id.ip_addr,
                            &id.host_name,
                            id.xfer_port,
                            id.info_port,
                            id.ipc_port,
                        )?;
                    }
                    process.try_heartbeat(&uuid, capacity, used, remaining)?;
                    process.set_placement_storages(&uuid, writable, by_storage);
                    process.note_volume_failures(&uuid, vol_report);
                    process.note_storages(&uuid, &storages);
                    process.set_datanode_storage_types(&uuid, reported_storage_types);
                    let recoveries = process.take_block_recoveries(&uuid);
                    let work = process.take_datanode_commands(&uuid);
                    let mut cmds = if recoveries.is_empty() {
                        Vec::new()
                    } else {
                        vec![DatanodeCommandProto {
                            cmd_type: datanode_command_proto::Type::BlockRecoveryCommand as i32,
                            balancer_cmd: None,
                            blk_cmd: None,
                            recovery_cmd: Some(BlockRecoveryCommandProto {
                                blocks: recoveries
                                    .iter()
                                    .map(|recovery| RecoveringBlockProto {
                                        new_gen_stamp: recovery.new_stamp,
                                        block: LocatedBlockProto {
                                            b: ExtendedBlockProto {
                                                pool_id: process.block_pool().to_string(),
                                                block_id: recovery.block_id,
                                                generation_stamp: recovery.old_stamp,
                                                num_bytes: Some(recovery.bytes),
                                            },
                                            offset: 0,
                                            locs: recovery
                                                .locations
                                                .iter()
                                                .map(|location| {
                                                    datanode(location, process.node(location))
                                                })
                                                .collect(),
                                            corrupt: false,
                                            block_token: crate::block_tokens::block_token(
                                                process.block_pool(),
                                                recovery.block_id,
                                                hdfs_pqe::AccessMode::ALL,
                                                "",
                                            ),
                                            is_cached: Vec::new(),
                                            storage_types: storage_types_for(
                                                &process,
                                                &recovery.locations,
                                            ),
                                            storage_i_ds: storage_ids(
                                                &process,
                                                &recovery.locations,
                                            ),
                                            block_indices: None,
                                            block_tokens: Vec::new(),
                                        },
                                        truncate_block: recovery.truncate_block.as_ref().map(
                                            |tb| BlockProto {
                                                block_id: tb.id,
                                                gen_stamp: tb.gen_stamp,
                                                num_bytes: Some(tb.num_bytes),
                                            },
                                        ),
                                        ec_policy: None,
                                        block_indices: None,
                                    })
                                    .collect(),
                            }),
                            finalize_cmd: None,
                            key_update_cmd: None,
                            register_cmd: None,
                            blk_id_cmd: None,
                            blk_ec_reconstruction_cmd: None,
                        }]
                    };
                    cmds.extend(block_commands(&process, &work));
                    if crate::block_tokens::tokens_enabled() {
                        cmds.push(DatanodeCommandProto {
                            cmd_type: datanode_command_proto::Type::KeyUpdateCommand as i32,
                            balancer_cmd: None,
                            blk_cmd: None,
                            recovery_cmd: None,
                            finalize_cmd: None,
                            key_update_cmd: Some(
                                hdfs_proto::vendor::hadoop::hdfs::datanode::KeyUpdateCommandProto {
                                    keys: crate::block_tokens::exported_keys(),
                                },
                            ),
                            register_cmd: None,
                            blk_id_cmd: None,
                            blk_ec_reconstruction_cmd: None,
                        });
                    }
                    if let Some(bandwidth) = process.take_balancer_bandwidth(&uuid) {
                        cmds.push(DatanodeCommandProto {
                            cmd_type: datanode_command_proto::Type::BalancerBandwidthCommand as i32,
                            balancer_cmd: Some(
                                hdfs_proto::vendor::hadoop::hdfs::datanode::BalancerBandwidthCommandProto {
                                    bandwidth,
                                },
                            ),
                            blk_cmd: None,
                            recovery_cmd: None,
                            finalize_cmd: None,
                            key_update_cmd: None,
                            register_cmd: None,
                            blk_id_cmd: None,
                            blk_ec_reconstruction_cmd: None,
                        });
                    }
                    let state = match process.role() {
                        ProcessRole::Active => 0,
                        ProcessRole::Standby => 1,
                        ProcessRole::Observer => 2,
                    };
                    Ok(HeartbeatResponseProto {
                        cmds,
                        ha_status: NnhaStatusHeartbeatProto {
                            state,
                            txid: process.last_txid(),
                        },
                        rolling_upgrade_status: None,
                        rolling_upgrade_status_v2: None,
                        full_block_report_lease_id: Some(0),
                        is_slownode: Some(false),
                    })
                })();
                let hold_us = t_hold.elapsed().as_micros() as u64;
                drop(process);
                crate::lockstats::record(op, wait_us, hold_us);
                built?
            };
            let mut out = Vec::new();
            resp.encode(&mut out).map_err(proto)?;
            Ok(out)
        }
        other => Err(HdfsError::Protocol(format!(
            "unexpected non-edit method: {other}"
        ))),
    }
}

pub fn dispatch_readonly_with_auth(
    method: &str,
    body: &[u8],
    process: &NameNodeProcess,
    peer_ip: Option<&str>,
    caller: Option<&str>,
    pqe_binding: Option<&hdfs_pqe::PeerBinding>,
) -> Result<Vec<u8>, HdfsError> {
    match method {
        "listCachePools" => {
            let request = ListCachePoolsRequestProto::decode(body).map_err(proto)?;
            let (entries, has_more) = process.list_cache_pools(&request.prev_pool_name, caller)?;
            let entries = entries
                .into_iter()
                .map(|entry| CachePoolEntryProto {
                    info: match entry.full {
                        Some(pool) => CachePoolInfoProto {
                            pool_name: Some(entry.name),
                            owner_name: pool.owner,
                            group_name: pool.group,
                            mode: pool.mode.map(|m| i32::from(m & 0o1777)),
                            limit: pool.limit,
                            max_relative_expiry: pool.max_relative_expiry_ms,
                            default_replication: pool.default_replication.map(u32::from),
                        },
                        None => CachePoolInfoProto {
                            pool_name: Some(entry.name),
                            ..Default::default()
                        },
                    },
                    stats: CachePoolStatsProto {
                        bytes_needed: entry.stats.bytes_needed,
                        bytes_cached: entry.stats.bytes_cached,
                        bytes_overlimit: entry.stats.bytes_overlimit,
                        files_needed: entry.stats.files_needed,
                        files_cached: entry.stats.files_cached,
                    },
                })
                .collect();
            let mut out = Vec::new();
            ListCachePoolsResponseProto { entries, has_more }
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "listCacheDirectives" => {
            let request = ListCacheDirectivesRequestProto::decode(body).map_err(proto)?;
            let filter = crate::cache::DirectiveRequest::from_proto(&request.filter);
            let (entries, has_more) =
                process.list_cache_directives(request.prev_id, &filter, caller)?;
            let elements = entries
                .into_iter()
                .map(|(directive, stats)| CacheDirectiveEntryProto {
                    info: crate::cache::directive_proto(&directive),
                    stats: CacheDirectiveStatsProto {
                        bytes_needed: stats.bytes_needed,
                        bytes_cached: stats.bytes_cached,
                        files_needed: stats.files_needed,
                        files_cached: stats.files_cached,
                        has_expired: stats.has_expired,
                    },
                })
                .collect();
            let mut out = Vec::new();
            ListCacheDirectivesResponseProto { elements, has_more }
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "getAclStatus" => {
            let request = GetAclStatusRequestProto::decode(body).map_err(proto)?;
            let result = process.get_acl_status(&request.src)?;
            let mut out = Vec::new();
            GetAclStatusResponseProto { result }
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "getXAttrs" => {
            let request = GetXAttrsRequestProto::decode(body).map_err(proto)?;
            let x_attrs = process.get_xattrs(&request.src, &request.x_attrs)?;
            let mut out = Vec::new();
            GetXAttrsResponseProto { x_attrs }
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "listXAttrs" => {
            let request = ListXAttrsRequestProto::decode(body).map_err(proto)?;
            let x_attrs = process.list_xattrs(&request.src)?;
            let mut out = Vec::new();
            ListXAttrsResponseProto { x_attrs }
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "getSnapshottableDirListing" => {
            let _ = GetSnapshottableDirListingRequestProto::decode(body).map_err(proto)?;
            let mut list = process.get_snapshottable_dir_listing()?;
            if crate::security::permissions_enabled()
                && !crate::security::is_caller_superuser(caller, pqe_binding, process.supergroup())
            {
                let user = pqe_binding
                    .map(|b| b.principal.as_str())
                    .or(caller)
                    .unwrap_or("");
                list.snapshottable_dir_listing
                    .retain(|entry| entry.dir_status.owner == user);
            }
            let mut out = Vec::new();
            GetSnapshottableDirListingResponseProto {
                snapshottable_dir_list: Some(list),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getSnapshotListing" => {
            let request = GetSnapshotListingRequestProto::decode(body).map_err(proto)?;
            let list = process.get_snapshot_listing(&request.snapshot_root)?;
            let mut out = Vec::new();
            GetSnapshotListingResponseProto {
                snapshot_list: Some(list),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getSnapshotDiffReport" => {
            let request = GetSnapshotDiffReportRequestProto::decode(body).map_err(proto)?;
            let diff_report = process.get_snapshot_diff_report(
                &request.snapshot_root,
                &request.from_snapshot,
                &request.to_snapshot,
            )?;
            let mut out = Vec::new();
            GetSnapshotDiffReportResponseProto { diff_report }
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "getSnapshotDiffReportListing" => {
            let request = GetSnapshotDiffReportListingRequestProto::decode(body).map_err(proto)?;
            let diff_report = process.get_snapshot_diff_report_listing(
                &request.snapshot_root,
                &request.from_snapshot,
                &request.to_snapshot,
                request.cursor.as_ref(),
            )?;
            let mut out = Vec::new();
            GetSnapshotDiffReportListingResponseProto { diff_report }
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "checkAccess" => {
            let request = CheckAccessRequestProto::decode(body).map_err(proto)?;
            let mode = crate::acl::fs_action_from_proto(request.mode)?;
            process.check_access(&request.path, mode, caller)?;
            let mut out = Vec::new();
            CheckAccessResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "msync" => {
            process.msync()?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::MsyncResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "getServerDefaults" => {
            process.require_readable("getServerDefaults")?;
            let _ = GetServerDefaultsRequestProto::decode(body);
            let defaults = process.configured_defaults();
            let mut out = Vec::new();
            GetServerDefaultsResponseProto {
                server_defaults: FsServerDefaultsProto {
                    block_size: defaults.block_size,
                    bytes_per_checksum: defaults.bytes_per_checksum,
                    write_packet_size: 64 * 1024,
                    replication: defaults.replication,
                    file_buffer_size: 4096,
                    encrypt_data_transfer: Some(crate::block_tokens::encrypt_enabled()),
                    trash_interval: Some(crate::trash::config().server_interval_minutes as u64),
                    checksum_type: Some(checksum_type_proto(&defaults.checksum_type)),
                    key_provider_uri: crate::encryption::config().key_provider_uri,
                    policy_id: Some(0),
                    snapshot_trash_root_enabled: Some(
                        crate::trash::config().snapshot_trash_root_enabled,
                    ),
                },
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getBlockLocations" => {
            process.require_readable("getBlockLocations")?;
            let request = GetBlockLocationsRequestProto::decode(body).map_err(proto)?;
            let (clean_src, is_raw) = crate::encryption::strip_reserved_raw(&request.src);
            let view = process.reader_block_locations(clean_src)?;
            let fei = if is_raw {
                None
            } else {
                process.file_encryption_info_for_path(clean_src)?
            };
            let ec_policy = if view.ec_policy_id > 0 {
                crate::erasure_coding::get_by_id(process.namespace(), view.ec_policy_id)
            } else {
                None
            };
            let is_striped = ec_policy.is_some();
            let blocks = view.blocks;
            let mut file_length: u64 = view
                .file_length
                .unwrap_or_else(|| blocks.iter().map(|(block, _)| block.num_bytes).sum());
            let is_last_block_complete = match blocks.last() {
                Some((block, _)) => view.in_snapshot || process.block_complete_flag(block.id),
                None => false,
            };
            if !view.in_snapshot && !is_last_block_complete {
                if let Some((block, _)) = blocks.last() {
                    file_length = file_length.saturating_sub(block.num_bytes);
                }
            }
            let mut next_offset = 0u64;
            let located = blocks
                .iter()
                .enumerate()
                .map(|(index, (block, holders))| {
                    let offset = next_offset;
                    next_offset = next_offset.saturating_add(block.num_bytes);
                    // Sort by network distance to the reader: local node,
                    // then same rack, then remote rack. Equal-distance
                    // holders rotate by block id so `locs[0]` is not pinned
                    // to UUID order, while the same block keeps the same
                    // first replica.
                    if is_striped {
                        let sh = process.striped_holders(block.id);
                        let uuids: Vec<String> = sh.iter().map(|(u, _)| u.clone()).collect();
                        let indices: Vec<u8> = sh.iter().map(|(_, i)| *i).collect();
                        let tokens: Vec<hdfs_proto::vendor::hadoop::common::TokenProto> = indices
                            .iter()
                            .map(|&idx| {
                                crate::block_tokens::block_token(
                                    process.block_pool(),
                                    hdfs_ec::internal_block_id(block.id, idx),
                                    hdfs_pqe::AccessMode::READ,
                                    "",
                                )
                            })
                            .collect();
                        LocatedBlockProto {
                            b: ExtendedBlockProto {
                                pool_id: process.block_pool().to_string(),
                                block_id: block.id,
                                generation_stamp: block.gen_stamp,
                                num_bytes: Some(block.num_bytes),
                            },
                            offset,
                            locs: uuids
                                .iter()
                                .map(|uuid| datanode(uuid, process.node(uuid)))
                                .collect(),
                            corrupt: (view.in_snapshot
                                || index + 1 != blocks.len()
                                || is_last_block_complete)
                                && process.block_corrupt(block.id),
                            block_token: crate::block_tokens::block_token(
                                process.block_pool(),
                                block.id,
                                hdfs_pqe::AccessMode::READ,
                                "",
                            ),
                            is_cached: Vec::new(),
                            storage_types: storage_types_for(process, &uuids),
                            storage_i_ds: storage_ids(process, &uuids),
                            block_indices: Some(indices),
                            block_tokens: tokens,
                        }
                    } else {
                        let mut holders = holders.clone();
                        process.sort_holders_for_reader(&mut holders, peer_ip, block.id);
                        LocatedBlockProto {
                            b: ExtendedBlockProto {
                                pool_id: process.block_pool().to_string(),
                                block_id: block.id,
                                generation_stamp: block.gen_stamp,
                                num_bytes: Some(block.num_bytes),
                            },
                            offset,
                            locs: holders
                                .iter()
                                .map(|uuid| datanode(uuid, process.node(uuid)))
                                .collect(),
                            corrupt: (view.in_snapshot
                                || index + 1 != blocks.len()
                                || is_last_block_complete)
                                && process.block_corrupt(block.id),
                            block_token: crate::block_tokens::block_token(
                                process.block_pool(),
                                block.id,
                                hdfs_pqe::AccessMode::READ,
                                "",
                            ),
                            is_cached: Vec::new(),
                            storage_types: storage_types_for(process, &holders),
                            storage_i_ds: storage_ids(process, &holders),
                            block_indices: None,
                            block_tokens: Vec::new(),
                        }
                    }
                })
                .collect::<Vec<_>>();
            // Hadoop 3.5.0 FSNamesystem.checkBlockLocationsWhenObserver: if the
            // observer has not yet received block reports for any block of this
            // file, tell ObserverReadProxyProvider to retry on Active.
            if process.role() == ProcessRole::Observer && located.iter().any(|b| b.locs.is_empty())
            {
                return Err(HdfsError::Remote {
                    class: "org.apache.hadoop.ipc.ObserverRetryOnActiveException".into(),
                    message: format!(
                        "Location of block(s) for {} are not available on Observer Node, retry on Active",
                        request.src
                    ),
                });
            }
            let mut out = Vec::new();
            GetBlockLocationsResponseProto {
                locations: Some(LocatedBlocksProto {
                    file_length,
                    last_block: located.last().cloned(),
                    blocks: located,
                    under_construction: view.under_construction,
                    is_last_block_complete,
                    file_encryption_info: fei,
                    ec_policy,
                }),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getListing" => {
            process.require_readable("getListing")?;
            let request = hdfs_proto::vendor::hadoop::hdfs::GetListingRequestProto::decode(body)
                .map_err(proto)?;
            encode_get_listing_response(
                process,
                peer_ip,
                &request.src,
                &request.start_after,
                request.need_location,
            )
        }
        "getFileInfo" => {
            process.require_readable("getFileInfo")?;
            let request = GetFileInfoRequestProto::decode(body).map_err(proto)?;
            encode_get_file_info_response(process.namespace(), &request.src)
        }
        "getFileLinkInfo" => {
            process.require_readable("getFileLinkInfo")?;
            let request = GetFileLinkInfoRequestProto::decode(body).map_err(proto)?;
            encode_get_file_info_response(process.namespace(), &request.src)
        }
        "listEncryptionZones" => {
            process.require_readable("listEncryptionZones")?;
            let request = ListEncryptionZonesRequestProto::decode(body).map_err(proto)?;
            let (zones, has_more) = process.list_encryption_zones(request.id)?;
            let mut out = Vec::new();
            ListEncryptionZonesResponseProto { zones, has_more }
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "getEZForPath" => {
            process.require_readable("getEZForPath")?;
            let request = GetEzForPathRequestProto::decode(body).map_err(proto)?;
            let (clean_src, _) = crate::encryption::strip_reserved_raw(&request.src);
            let zone = process.get_ez_for_path(clean_src)?;
            let mut out = Vec::new();
            GetEzForPathResponseProto { zone }
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "listReencryptionStatus" => {
            process.require_readable("listReencryptionStatus")?;
            let _ = ListReencryptionStatusRequestProto::decode(body).map_err(proto)?;
            let mut out = Vec::new();
            ListReencryptionStatusResponseProto {
                statuses: Vec::new(),
                has_more: false,
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getStoragePolicies" => {
            process.require_readable("getStoragePolicies")?;
            let _ = GetStoragePoliciesRequestProto::decode(body).map_err(proto)?;
            let mut out = Vec::new();
            GetStoragePoliciesResponseProto {
                policies: all_storage_policies_proto(),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getStoragePolicy" => {
            process.require_readable("getStoragePolicy")?;
            let request = GetStoragePolicyRequestProto::decode(body).map_err(proto)?;
            let policy_id = process
                .storage_policy_of(&request.path)
                .map_err(map_file_not_found)?;
            let mut out = Vec::new();
            GetStoragePolicyResponseProto {
                storage_policy: storage_policy_proto(policy_id),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getErasureCodingPolicies" => {
            process.require_readable("getErasureCodingPolicies")?;
            let _ = GetErasureCodingPoliciesRequestProto::decode(body).map_err(proto)?;
            let ec_policies = process.get_erasure_coding_policies()?;
            let mut out = Vec::new();
            GetErasureCodingPoliciesResponseProto { ec_policies }
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "getErasureCodingCodecs" => {
            process.require_readable("getErasureCodingCodecs")?;
            let _ = GetErasureCodingCodecsRequestProto::decode(body).map_err(proto)?;
            let codec = process.get_erasure_coding_codecs()?;
            let mut out = Vec::new();
            GetErasureCodingCodecsResponseProto { codec }
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "getErasureCodingPolicy" => {
            process.require_readable("getErasureCodingPolicy")?;
            let request = GetErasureCodingPolicyRequestProto::decode(body).map_err(proto)?;
            let ec_policy = process.get_erasure_coding_policy(&request.src)?;
            let mut out = Vec::new();
            GetErasureCodingPolicyResponseProto { ec_policy }
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "getECTopologyResultForPolicies" => {
            process.require_readable("getECTopologyResultForPolicies")?;
            let request =
                GetEcTopologyResultForPoliciesRequestProto::decode(body).map_err(proto)?;
            let response = process.get_ec_topology_result_for_policies(&request.policies)?;
            let mut out = Vec::new();
            GetEcTopologyResultForPoliciesResponseProto { response }
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "isFileClosed" => {
            let request = IsFileClosedRequestProto::decode(body).map_err(proto)?;
            let result = process.is_file_closed(&request.src)?;
            let mut out = Vec::new();
            IsFileClosedResponseProto { result }
                .encode(&mut out)
                .map_err(proto)?;
            Ok(out)
        }
        "getLinkTarget" => {
            process.require_readable("getLinkTarget")?;
            let request = GetLinkTargetRequestProto::decode(body).map_err(proto)?;
            let target = process
                .get_link_target(&request.path)
                .map_err(map_file_not_found)?;
            let mut out = Vec::new();
            GetLinkTargetResponseProto {
                target_path: Some(target),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getFsStats" => {
            process.require_readable("getFsStats")?;
            let _ = GetFsStatusRequestProto::decode(body);
            let stats = process.fs_stats();
            let mut out = Vec::new();
            GetFsStatsResponseProto {
                capacity: stats.capacity,
                used: stats.used,
                remaining: stats.remaining,
                under_replicated: stats.under_replicated,
                corrupt_blocks: stats.corrupt_blocks,
                missing_blocks: stats.missing_blocks,
                missing_repl_one_blocks: Some(stats.missing_repl_one_blocks),
                blocks_in_future: Some(stats.blocks_in_future),
                pending_deletion_blocks: Some(stats.pending_deletion_blocks),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getFsReplicatedBlockStats" => {
            process.require_readable("getFsReplicatedBlockStats")?;
            let _ = hdfs_proto::vendor::hadoop::hdfs::GetFsReplicatedBlockStatsRequestProto::decode(
                body,
            );
            let h = process.block_health();
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::GetFsReplicatedBlockStatsResponseProto {
                low_redundancy: h.under_replicated_blocks,
                corrupt_blocks: h.corrupt_blocks,
                missing_blocks: h.missing_blocks,
                missing_repl_one_blocks: h.missing_repl_one_blocks,
                blocks_in_future: 0,
                pending_deletion_blocks: h.pending_deletion_blocks,
                highest_prio_low_redundancy_blocks: Some(0),
                badly_distributed_blocks: Some(0),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "listOpenFiles" => {
            process.require_readable("listOpenFiles")?;
            let request = hdfs_proto::vendor::hadoop::hdfs::ListOpenFilesRequestProto::decode(body)
                .map_err(proto)?;
            let blocking_only = !request.types.is_empty()
                && !request.types.contains(
                    &(hdfs_proto::vendor::hadoop::hdfs::OpenFilesTypeProto::AllOpenFiles as i32),
                )
                && request.types.contains(
                    &(hdfs_proto::vendor::hadoop::hdfs::OpenFilesTypeProto::BlockingDecommission
                        as i32),
                );
            let (entries, has_more) =
                process.list_open_files(request.id, blocking_only, request.path.as_deref())?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::ListOpenFilesResponseProto {
                entries: entries
                    .into_iter()
                    .map(|(id, path, client_name, client_machine)| {
                        hdfs_proto::vendor::hadoop::hdfs::OpenFilesBatchResponseProto {
                            id,
                            path,
                            client_name,
                            client_machine,
                        }
                    })
                    .collect(),
                has_more,
                types: request.types,
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "versionRequest" => {
            let _ = hdfs_proto::vendor::hadoop::hdfs::VersionRequestProto::decode(body);
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::VersionResponseProto {
                info: hdfs_proto::vendor::hadoop::hdfs::NamespaceInfoProto {
                    build_version: "hdfs-rs".into(),
                    unused: 0,
                    block_pool_id: process.identity().block_pool.clone(),
                    storage_info: hdfs_proto::vendor::hadoop::hdfs::StorageInfoProto {
                        layout_version: process.identity().layout_version as u32,
                        namespce_id: process.identity().namespace_id as u32,
                        cluster_id: process.identity().cluster_id.clone(),
                        c_time: process.identity().ctime as u64,
                    },
                    software_version: "3.5.0".into(),
                    capabilities: Some(process.capabilities()),
                    state: Some(match process.role() {
                        ProcessRole::Active => 0,
                        ProcessRole::Standby => 1,
                        ProcessRole::Observer => 2,
                    }),
                },
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getContentSummary" => {
            process.require_readable("getContentSummary")?;
            let request = GetContentSummaryRequestProto::decode(body).map_err(proto)?;
            let summary = process.content_summary(&request.path)?;
            let (snap_len, snap_files, snap_dirs, snap_space) =
                process.snapshot_content_summary(&request.path);
            let type_quota_infos = build_type_quota_infos(&process.type_quotas_of(&request.path));
            let mut out = Vec::new();
            GetContentSummaryResponseProto {
                summary: ContentSummaryProto {
                    length: summary.length,
                    file_count: summary.file_count,
                    directory_count: summary.directory_count,
                    quota: summary.quota as u64,
                    space_consumed: summary.space_consumed,
                    space_quota: summary.space_quota as u64,
                    type_quota_infos,
                    snapshot_length: Some(snap_len),
                    snapshot_file_count: Some(snap_files),
                    snapshot_directory_count: Some(snap_dirs),
                    snapshot_space_consumed: Some(snap_space),
                    erasure_coding_policy: Some("Replicated".into()),
                },
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getQuotaUsage" => {
            process.require_readable("getQuotaUsage")?;
            let request = GetQuotaUsageRequestProto::decode(body).map_err(proto)?;
            let usage = process.get_quota_usage(&request.path)?;
            let type_quota_infos = build_type_quota_infos(&process.type_quotas_of(&request.path));
            let mut out = Vec::new();
            GetQuotaUsageResponseProto {
                usage: QuotaUsageProto {
                    file_and_directory_count: usage.file_and_directory_count,
                    quota: usage.quota as u64,
                    space_consumed: usage.space_consumed,
                    space_quota: usage.space_quota as u64,
                    type_quota_infos,
                },
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getReconfigurationStatus" => {
            let _ = hdfs_proto::vendor::hadoop::hdfs::GetReconfigurationStatusRequestProto::decode(
                body,
            );
            let (start_time, end_time, changes) = process.reconfiguration_status();
            Ok(
                hdfs_proto::vendor::hadoop::hdfs::GetReconfigurationStatusResponseProto {
                    start_time,
                    end_time,
                    changes: changes
                        .iter()
                        .map(|(name, old_value, new_value, error_message)| {
                            hdfs_proto::vendor::hadoop::hdfs::GetReconfigurationStatusConfigChangeProto {
                                name: name.clone(),
                                old_value: old_value.clone(),
                                new_value: new_value.clone(),
                                error_message: error_message.clone(),
                            }
                        })
                        .collect(),
                }
                .encode_to_vec(),
            )
        }
        "listReconfigurableProperties" => {
            let _ =
                hdfs_proto::vendor::hadoop::hdfs::ListReconfigurablePropertiesRequestProto::decode(
                    body,
                );
            Ok(
                hdfs_proto::vendor::hadoop::hdfs::ListReconfigurablePropertiesResponseProto {
                    name: NameNodeProcess::RECONFIGURABLE_PROPERTIES
                        .iter()
                        .map(|s| (*s).to_string())
                        .collect(),
                }
                .encode_to_vec(),
            )
        }
        "listCorruptFileBlocks" => {
            process.require_readable("listCorruptFileBlocks")?;
            let request = ListCorruptFileBlocksRequestProto::decode(body).map_err(proto)?;
            let (files, cookie) =
                process.list_corrupt_file_blocks(&request.path, request.cookie.as_deref())?;
            let mut out = Vec::new();
            ListCorruptFileBlocksResponseProto {
                corrupt: CorruptFileBlocksProto { files, cookie },
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getDataEncryptionKey" => {
            process.require_readable("getDataEncryptionKey")?;
            let _ =
                hdfs_proto::vendor::hadoop::hdfs::GetDataEncryptionKeyRequestProto::decode(body);
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::GetDataEncryptionKeyResponseProto {
                data_encryption_key: crate::block_tokens::data_encryption_key(
                    process.block_pool(),
                )?,
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getBlockKeys" => {
            process.require_readable("getBlockKeys")?;
            let _ =
                hdfs_proto::vendor::hadoop::hdfs::namenode::GetBlockKeysRequestProto::decode(body);
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::namenode::GetBlockKeysResponseProto {
                keys: Some(crate::block_tokens::exported_keys()),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getBlocks" => {
            process.require_readable("getBlocks")?;
            let request =
                hdfs_proto::vendor::hadoop::hdfs::namenode::GetBlocksRequestProto::decode(body)
                    .map_err(proto)?;
            let uuid = process
                .datanode_uuid_for(
                    &request.datanode.datanode_uuid,
                    &request.datanode.ip_addr,
                    request.datanode.xfer_port,
                )
                .unwrap_or_else(|| request.datanode.datanode_uuid.clone());
            let min_block_size = request.min_block_size.unwrap_or(10_485_760);
            let blocks = process.get_blocks(&uuid, request.size, min_block_size)?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::namenode::GetBlocksResponseProto {
                blocks: hdfs_proto::vendor::hadoop::hdfs::BlocksWithLocationsProto {
                    blocks: blocks
                        .into_iter()
                        .map(|located| {
                            let holders = located.holders;
                            hdfs_proto::vendor::hadoop::hdfs::BlockWithLocationsProto {
                                block: BlockProto {
                                    block_id: located.block_id,
                                    gen_stamp: located.generation,
                                    num_bytes: Some(located.bytes),
                                },
                                datanode_uuids: holders.clone(),
                                storage_uuids: holders
                                    .iter()
                                    .map(|holder| {
                                        process.storage_id(holder).unwrap_or_else(|| holder.clone())
                                    })
                                    .collect(),
                                storage_types: storage_types_for(process, &holders),
                                indices: None,
                                data_block_num: None,
                                cell_size: None,
                            }
                        })
                        .collect(),
                },
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "isUpgradeFinalized" => {
            let _ =
                hdfs_proto::vendor::hadoop::hdfs::namenode::IsUpgradeFinalizedRequestProto::decode(
                    body,
                );
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::namenode::IsUpgradeFinalizedResponseProto {
                is_upgrade_finalized: true,
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "isRollingUpgrade" => {
            let _ =
                hdfs_proto::vendor::hadoop::hdfs::namenode::IsRollingUpgradeRequestProto::decode(
                    body,
                );
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::namenode::IsRollingUpgradeResponseProto {
                is_rolling_upgrade: false,
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getDatanodeReport" => {
            process.require_readable("getDatanodeReport")?;
            let request =
                hdfs_proto::vendor::hadoop::hdfs::GetDatanodeReportRequestProto::decode(body)
                    .map_err(proto)?;
            let report_type = DatanodeReportTypeProto::try_from(request.r#type)
                .unwrap_or(DatanodeReportTypeProto::All);
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::GetDatanodeReportResponseProto {
                di: process
                    .datanode_report()
                    .into_iter()
                    .filter(|(uuid, _, _, _)| {
                        let alive = process.is_node_alive(uuid);
                        let admin = process.admin_state(uuid);
                        match report_type {
                            DatanodeReportTypeProto::All => true,
                            DatanodeReportTypeProto::Live => alive,
                            DatanodeReportTypeProto::Dead => !alive,
                            DatanodeReportTypeProto::Decommissioning => {
                                admin
                                    == datanode_info_proto::AdminState::DecommissionInprogress
                                        as i32
                                    || admin
                                        == datanode_info_proto::AdminState::Decommissioned as i32
                            }
                            DatanodeReportTypeProto::EnteringMaintenance => {
                                admin == datanode_info_proto::AdminState::EnteringMaintenance as i32
                            }
                            DatanodeReportTypeProto::InMaintenance => {
                                admin == datanode_info_proto::AdminState::InMaintenance as i32
                            }
                        }
                    })
                    .map(|(uuid, ip, host, xfer)| {
                        let mut info =
                            datanode_with(&uuid, &ip, &host, xfer, process.node_rack(&uuid));
                        let (capacity, used, remaining) = process.node_storage(&uuid);
                        info.capacity = Some(capacity);
                        info.dfs_used = Some(used);
                        info.remaining = Some(remaining);
                        info.admin_state = Some(process.admin_state(&uuid));
                        info.num_blocks = Some(process.node_blocks(&uuid) as u32);
                        info.upgrade_domain = process.node_upgrade_domain(&uuid);
                        info
                    })
                    .collect(),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        "getDatanodeStorageReport" => {
            process.require_readable("getDatanodeStorageReport")?;
            let request =
                hdfs_proto::vendor::hadoop::hdfs::GetDatanodeStorageReportRequestProto::decode(
                    body,
                )
                .map_err(proto)?;
            let report_type = DatanodeReportTypeProto::try_from(request.r#type)
                .unwrap_or(DatanodeReportTypeProto::All);
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::GetDatanodeStorageReportResponseProto {
                datanode_storage_reports: process
                    .datanode_report()
                    .into_iter()
                    .filter(|(uuid, _, _, _)| {
                        let alive = process.is_node_alive(uuid);
                        let admin = process.admin_state(uuid);
                        match report_type {
                            DatanodeReportTypeProto::All => true,
                            DatanodeReportTypeProto::Live => alive,
                            DatanodeReportTypeProto::Dead => !alive,
                            DatanodeReportTypeProto::Decommissioning => {
                                admin
                                    == datanode_info_proto::AdminState::DecommissionInprogress
                                        as i32
                                    || admin
                                        == datanode_info_proto::AdminState::Decommissioned as i32
                            }
                            DatanodeReportTypeProto::EnteringMaintenance => {
                                admin == datanode_info_proto::AdminState::EnteringMaintenance as i32
                            }
                            DatanodeReportTypeProto::InMaintenance => {
                                admin == datanode_info_proto::AdminState::InMaintenance as i32
                            }
                        }
                    })
                    .map(|(uuid, ip, host, xfer)| {
                        let mut info =
                            datanode_with(&uuid, &ip, &host, xfer, process.node_rack(&uuid));
                        let (capacity, used, remaining) = process.node_storage(&uuid);
                        info.capacity = Some(capacity);
                        info.dfs_used = Some(used);
                        info.remaining = Some(remaining);
                        info.admin_state = Some(process.admin_state(&uuid));
                        info.num_blocks = Some(process.node_blocks(&uuid) as u32);
                        info.upgrade_domain = process.node_upgrade_domain(&uuid);
                        let storage_uuid = format!("DS-{uuid}");
                        #[allow(deprecated)]
                        let report = hdfs_proto::vendor::hadoop::hdfs::StorageReportProto {
                            storage_uuid: storage_uuid.clone(),
                                    failed: Some(false),
                                    capacity: Some(capacity),
                                    dfs_used: Some(used),
                                    remaining: Some(remaining),
                                    block_pool_used: Some(used),
                                    storage: Some(
                                        hdfs_proto::vendor::hadoop::hdfs::DatanodeStorageProto {
                                            storage_uuid,
                                            state: Some(
                                                hdfs_proto::vendor::hadoop::hdfs::datanode_storage_proto::StorageState::Normal as i32,
                                            ),
                                            storage_type: Some(
                                                hdfs_proto::vendor::hadoop::hdfs::StorageTypeProto::Disk as i32,
                                            ),
                                        },
                                    ),
                                    non_dfs_used: Some(
                                        capacity.saturating_sub(used).saturating_sub(remaining),
                                    ),
                                    mount: None,
                        };
                        hdfs_proto::vendor::hadoop::hdfs::DatanodeStorageReportProto {
                            datanode_info: info,
                            storage_reports: vec![report],
                        }
                    })
                    .collect(),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok(out)
        }
        other => Err(HdfsError::Protocol(format!("no such method {other}"))),
    }
}

/// Handle one namesystem RPC.
///
/// `peer_ip` is the TCP peer of the incoming connection. Hadoop 3.5.0
/// `DatanodeManager.registerDatanode` uses `Server.getRemoteIp()`; an empty
/// or unspecified DataNode `ip_addr` is replaced with that peer IP.
pub fn dispatch(
    method: &str,
    body: &[u8],
    process: &mut NameNodeProcess,
    peer_ip: Option<&str>,
) -> Result<(Vec<u8>, Vec<PendingEdit>), HdfsError> {
    if is_readonly_method(method) {
        let bytes = dispatch_readonly(method, body, process, peer_ip)?;
        return Ok((bytes, Vec::new()));
    }
    match method {
        "addCachePool" => {
            let request = AddCachePoolRequestProto::decode(body).map_err(proto)?;
            let caller = crate::client::create_owner();
            let edits = process.add_cache_pool(
                &crate::cache::PoolRequest::from_proto(&request.info),
                Some(&caller),
            )?;
            let mut out = Vec::new();
            AddCachePoolResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "modifyCachePool" => {
            let request = ModifyCachePoolRequestProto::decode(body).map_err(proto)?;
            let caller = crate::client::create_owner();
            let edits = process.modify_cache_pool(
                &crate::cache::PoolRequest::from_proto(&request.info),
                Some(&caller),
            )?;
            let mut out = Vec::new();
            ModifyCachePoolResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "removeCachePool" => {
            let request = RemoveCachePoolRequestProto::decode(body).map_err(proto)?;
            let caller = crate::client::create_owner();
            let edits = process.remove_cache_pool(&request.pool_name, Some(&caller))?;
            let mut out = Vec::new();
            RemoveCachePoolResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "addCacheDirective" => {
            let request = AddCacheDirectiveRequestProto::decode(body).map_err(proto)?;
            let caller = crate::client::create_owner();
            let force = request.cache_flags.unwrap_or(0) & 0x01 != 0;
            let (id, edits) = process.add_cache_directive(
                &crate::cache::DirectiveRequest::from_proto(&request.info),
                force,
                Some(&caller),
            )?;
            let mut out = Vec::new();
            AddCacheDirectiveResponseProto { id }
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "modifyCacheDirective" => {
            let request = ModifyCacheDirectiveRequestProto::decode(body).map_err(proto)?;
            let caller = crate::client::create_owner();
            let force = request.cache_flags.unwrap_or(0) & 0x01 != 0;
            let edits = process.modify_cache_directive(
                &crate::cache::DirectiveRequest::from_proto(&request.info),
                force,
                Some(&caller),
            )?;
            let mut out = Vec::new();
            ModifyCacheDirectiveResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "removeCacheDirective" => {
            let request = RemoveCacheDirectiveRequestProto::decode(body).map_err(proto)?;
            let caller = crate::client::create_owner();
            let edits = process.remove_cache_directive(request.id, Some(&caller))?;
            let mut out = Vec::new();
            RemoveCacheDirectiveResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "setQuota" => {
            let request = SetQuotaRequestProto::decode(body).map_err(proto)?;
            let ns_quota = crate::quota::quota_from_wire(request.namespace_quota);
            let ss_quota = crate::quota::quota_from_wire(request.storagespace_quota);
            let storage_type = request
                .storage_type
                .map(crate::quota::storage_type_ordinal)
                .transpose()?;
            let edits = process.set_quota(&request.path, ns_quota, ss_quota, storage_type)?;
            let mut out = Vec::new();
            SetQuotaResponseProto {}.encode(&mut out).map_err(proto)?;
            Ok((out, edits))
        }
        "setReplication" => {
            let request = SetReplicationRequestProto::decode(body).map_err(proto)?;
            let (changed, edits) = process.set_replication(&request.src, request.replication)?;
            let mut out = Vec::new();
            SetReplicationResponseProto { result: changed }
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "setStoragePolicy" => {
            let request = SetStoragePolicyRequestProto::decode(body).map_err(proto)?;
            let edits = process
                .set_storage_policy(&request.src, &request.policy_name)
                .map_err(map_file_not_found)?;
            let mut out = Vec::new();
            SetStoragePolicyResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "unsetStoragePolicy" => {
            let request = UnsetStoragePolicyRequestProto::decode(body).map_err(proto)?;
            let edits = process
                .unset_storage_policy(&request.src)
                .map_err(map_file_not_found)?;
            let mut out = Vec::new();
            UnsetStoragePolicyResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "setErasureCodingPolicy" => {
            let request = SetErasureCodingPolicyRequestProto::decode(body).map_err(proto)?;
            let edits = process
                .set_erasure_coding_policy(&request.src, request.ec_policy_name.as_deref())?;
            let mut out = Vec::new();
            SetErasureCodingPolicyResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "unsetErasureCodingPolicy" => {
            let request = UnsetErasureCodingPolicyRequestProto::decode(body).map_err(proto)?;
            let edits = process.unset_erasure_coding_policy(&request.src)?;
            let mut out = Vec::new();
            UnsetErasureCodingPolicyResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "enableErasureCodingPolicy" => {
            let request = EnableErasureCodingPolicyRequestProto::decode(body).map_err(proto)?;
            let edits = process.enable_erasure_coding_policy(&request.ec_policy_name)?;
            let mut out = Vec::new();
            EnableErasureCodingPolicyResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "disableErasureCodingPolicy" => {
            let request = DisableErasureCodingPolicyRequestProto::decode(body).map_err(proto)?;
            let edits = process.disable_erasure_coding_policy(&request.ec_policy_name)?;
            let mut out = Vec::new();
            DisableErasureCodingPolicyResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "addErasureCodingPolicies" => {
            let request = AddErasureCodingPoliciesRequestProto::decode(body).map_err(proto)?;
            let (responses, edits) = process.add_erasure_coding_policies(&request.ec_policies)?;
            let mut out = Vec::new();
            AddErasureCodingPoliciesResponseProto { responses }
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "removeErasureCodingPolicy" => {
            let request = RemoveErasureCodingPolicyRequestProto::decode(body).map_err(proto)?;
            let edits = process.remove_erasure_coding_policy(&request.ec_policy_name)?;
            let mut out = Vec::new();
            RemoveErasureCodingPolicyResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "createEncryptionZone" => {
            let request = CreateEncryptionZoneRequestProto::decode(body).map_err(proto)?;
            let key_name = request.key_name.as_deref().unwrap_or("");
            let meta = crate::encryption::ensure_key_is_initialized(key_name, &request.src)?;
            let suite = crate::encryption::cipher_name_to_suite(&meta.cipher)?;
            let edits = process.create_encryption_zone(
                &request.src,
                suite,
                CryptoProtocolVersionProto::EncryptionZones as i32,
                key_name,
            )?;
            let mut out = Vec::new();
            CreateEncryptionZoneResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "reencryptEncryptionZone" => {
            let _ = ReencryptEncryptionZoneRequestProto::decode(body).map_err(proto)?;
            if crate::encryption::config().key_provider_uri.is_none() {
                return Err(crate::encryption::io_error(
                    "No key provider configured, re-encryption operation is rejected",
                ));
            }
            Err(HdfsError::Remote {
                class: "java.lang.UnsupportedOperationException".into(),
                message: "Re-encryption is not supported in hdfs-rs".into(),
            })
        }
        "satisfyStoragePolicy" => {
            let request = SatisfyStoragePolicyRequestProto::decode(body).map_err(proto)?;
            let edits = process
                .satisfy_storage_policy(&request.src)
                .map_err(map_file_not_found)?;
            let mut out = Vec::new();
            SatisfyStoragePolicyResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "setPermission" => {
            let request = SetPermissionRequestProto::decode(body).map_err(proto)?;
            let mode = request.permission.perm as u16;
            let edits = process.set_permission(&request.src, mode)?;
            let mut out = Vec::new();
            SetPermissionResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "setOwner" => {
            let request = SetOwnerRequestProto::decode(body).map_err(proto)?;
            let edits = process.set_owner(
                &request.src,
                request.username.as_deref(),
                request.groupname.as_deref(),
            )?;
            let mut out = Vec::new();
            SetOwnerResponseProto {}.encode(&mut out).map_err(proto)?;
            Ok((out, edits))
        }
        "setTimes" => {
            let request = SetTimesRequestProto::decode(body).map_err(proto)?;
            let edits =
                process.set_times(&request.src, request.mtime as i64, request.atime as i64)?;
            let mut out = Vec::new();
            SetTimesResponseProto {}.encode(&mut out).map_err(proto)?;
            Ok((out, edits))
        }
        "modifyAclEntries" => {
            let request = ModifyAclEntriesRequestProto::decode(body).map_err(proto)?;
            let edits = process.modify_acl_entries(&request.src, &request.acl_spec)?;
            let mut out = Vec::new();
            ModifyAclEntriesResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "removeAclEntries" => {
            let request = RemoveAclEntriesRequestProto::decode(body).map_err(proto)?;
            let edits = process.remove_acl_entries(&request.src, &request.acl_spec)?;
            let mut out = Vec::new();
            RemoveAclEntriesResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "removeDefaultAcl" => {
            let request = RemoveDefaultAclRequestProto::decode(body).map_err(proto)?;
            let edits = process.remove_default_acl(&request.src)?;
            let mut out = Vec::new();
            RemoveDefaultAclResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "removeAcl" => {
            let request = RemoveAclRequestProto::decode(body).map_err(proto)?;
            let edits = process.remove_acl(&request.src)?;
            let mut out = Vec::new();
            RemoveAclResponseProto {}.encode(&mut out).map_err(proto)?;
            Ok((out, edits))
        }
        "setAcl" => {
            let request = SetAclRequestProto::decode(body).map_err(proto)?;
            let edits = process.set_acl(&request.src, &request.acl_spec)?;
            let mut out = Vec::new();
            SetAclResponseProto {}.encode(&mut out).map_err(proto)?;
            Ok((out, edits))
        }
        "setXAttr" => {
            let request = SetXAttrRequestProto::decode(body).map_err(proto)?;
            let xattr = request
                .x_attr
                .as_ref()
                .ok_or_else(|| HdfsError::InvalidArgument("setXAttr missing xAttr".into()))?;
            let edits = process.set_xattr(&request.src, xattr, request.flag.unwrap_or(0))?;
            let mut out = Vec::new();
            SetXAttrResponseProto {}.encode(&mut out).map_err(proto)?;
            Ok((out, edits))
        }
        "removeXAttr" => {
            let request = RemoveXAttrRequestProto::decode(body).map_err(proto)?;
            let xattr = request
                .x_attr
                .as_ref()
                .ok_or_else(|| HdfsError::InvalidArgument("removeXAttr missing xAttr".into()))?;
            let edits = process.remove_xattr(&request.src, xattr)?;
            let mut out = Vec::new();
            RemoveXAttrResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "createSymlink" => {
            let request = CreateSymlinkRequestProto::decode(body).map_err(proto)?;
            let mode = request.dir_perm.perm as u16;
            let edits = process.create_symlink(
                &request.target,
                &request.link,
                mode,
                request.create_parent,
            )?;
            let mut out = Vec::new();
            CreateSymlinkResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "allowSnapshot" => {
            let request = AllowSnapshotRequestProto::decode(body).map_err(proto)?;
            let edits = process.allow_snapshot(&request.snapshot_root)?;
            let mut out = Vec::new();
            AllowSnapshotResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "disallowSnapshot" => {
            let request = DisallowSnapshotRequestProto::decode(body).map_err(proto)?;
            let edits = process.disallow_snapshot(&request.snapshot_root)?;
            let mut out = Vec::new();
            DisallowSnapshotResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "createSnapshot" => {
            let request = CreateSnapshotRequestProto::decode(body).map_err(proto)?;
            let (snapshot_path, edits) = process
                .create_snapshot(&request.snapshot_root, request.snapshot_name.as_deref())?;
            let mut out = Vec::new();
            CreateSnapshotResponseProto { snapshot_path }
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "deleteSnapshot" => {
            let request = DeleteSnapshotRequestProto::decode(body).map_err(proto)?;
            let edits = process.delete_snapshot(&request.snapshot_root, &request.snapshot_name)?;
            let mut out = Vec::new();
            DeleteSnapshotResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "renameSnapshot" => {
            let request = RenameSnapshotRequestProto::decode(body).map_err(proto)?;
            let edits = process.rename_snapshot(
                &request.snapshot_root,
                &request.snapshot_old_name,
                &request.snapshot_new_name,
            )?;
            let mut out = Vec::new();
            RenameSnapshotResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "append" => {
            let request = AppendRequestProto::decode(body).map_err(proto)?;
            let new_block = (request.flag.unwrap_or(0) & CreateFlagProto::NewBlock as u32) != 0;
            let machine = peer_ip.unwrap_or("127.0.0.1");
            let (located, info, edits) =
                process.append(&request.src, &request.client_name, machine, new_block)?;
            let block = located.map(|ab| located_block(process, &ab.block, &ab.holders, ab.offset));
            let mut stat = status(&info, false);
            if let Ok(Some(fei)) = process.file_encryption_info_for_path(&request.src) {
                stat.file_encryption_info = Some(fei);
                stat.flags = Some(stat.flags.unwrap_or(0) | 0x02);
            }
            let mut out = Vec::new();
            AppendResponseProto {
                block,
                stat: Some(stat),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok((out, edits))
        }
        "truncate" => {
            let request = TruncateRequestProto::decode(body).map_err(proto)?;
            let machine = peer_ip.unwrap_or("127.0.0.1");
            let (result, edits) = process.truncate(
                &request.src,
                request.new_length,
                &request.client_name,
                machine,
            )?;
            let mut out = Vec::new();
            TruncateResponseProto { result }
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "concat" => {
            let request = ConcatRequestProto::decode(body).map_err(proto)?;
            let edits = process.concat(&request.trg, &request.srcs)?;
            let mut out = Vec::new();
            ConcatResponseProto {}.encode(&mut out).map_err(proto)?;
            Ok((out, edits))
        }
        "reportBadBlocks" => {
            let request =
                hdfs_proto::vendor::hadoop::hdfs::ReportBadBlocksRequestProto::decode(body)
                    .map_err(proto)?;
            let mut reports = Vec::with_capacity(request.blocks.len());
            for lb in &request.blocks {
                let mut uuids = Vec::with_capacity(lb.locs.len());
                for loc in &lb.locs {
                    let id = &loc.id;
                    if let Some(uuid) =
                        process.datanode_uuid_for(&id.datanode_uuid, &id.ip_addr, id.xfer_port)
                    {
                        uuids.push(uuid);
                    } else if !id.datanode_uuid.is_empty() {
                        uuids.push(id.datanode_uuid.clone());
                    }
                }
                let gen_stamp = (lb.b.generation_stamp != 0).then_some(lb.b.generation_stamp);
                reports.push((lb.b.block_id, gen_stamp, uuids));
            }
            process.report_bad_blocks(&reports)?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::ReportBadBlocksResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "errorReport" => {
            let request =
                hdfs_proto::vendor::hadoop::hdfs::datanode::ErrorReportRequestProto::decode(body)
                    .map_err(proto)?;
            let id = &request.registartion.datanode_id;
            let uuid = process
                .datanode_uuid_for(&id.datanode_uuid, &id.ip_addr, id.xfer_port)
                .unwrap_or_else(|| id.datanode_uuid.clone());
            tracing::warn!(
                datanode = %uuid,
                error_code = request.error_code,
                msg = %request.msg,
                "datanode errorReport"
            );
            process.error_report(&uuid, request.error_code, &request.msg)?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::datanode::ErrorReportResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "startReconfiguration" => {
            let _ =
                hdfs_proto::vendor::hadoop::hdfs::StartReconfigurationRequestProto::decode(body);
            process.start_reconfiguration()?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::StartReconfigurationResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "refreshServiceAcl" => {
            let _ = hdfs_proto::vendor::hadoop::common::RefreshServiceAclRequestProto::decode(body);
            process.refresh_service_acl()?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::common::RefreshServiceAclResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "refreshUserToGroupsMappings" => {
            let _ =
                hdfs_proto::vendor::hadoop::common::RefreshUserToGroupsMappingsRequestProto::decode(
                    body,
                );
            process.refresh_user_to_groups_mappings()?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::common::RefreshUserToGroupsMappingsResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "refreshSuperUserGroupsConfiguration" => {
            let _ = hdfs_proto::vendor::hadoop::common::RefreshSuperUserGroupsConfigurationRequestProto::decode(body);
            process.refresh_super_user_groups_configuration()?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::common::RefreshSuperUserGroupsConfigurationResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "refreshCallQueue" => {
            let _ = hdfs_proto::vendor::hadoop::common::RefreshCallQueueRequestProto::decode(body);
            process.refresh_call_queue()?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::common::RefreshCallQueueResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "refresh" => {
            let request =
                hdfs_proto::vendor::hadoop::common::GenericRefreshRequestProto::decode(body)
                    .map_err(proto)?;
            let id = request.identifier.as_deref().unwrap_or("");
            let responses = process
                .generic_refresh(id, &request.args)
                .into_iter()
                .map(|(code, msg, sender)| {
                    hdfs_proto::vendor::hadoop::common::GenericRefreshResponseProto {
                        exit_status: Some(code),
                        user_message: Some(msg),
                        sender_name: Some(sender),
                    }
                })
                .collect();
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::common::GenericRefreshResponseCollectionProto { responses }
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "metaSave" => {
            let request = hdfs_proto::vendor::hadoop::hdfs::MetaSaveRequestProto::decode(body)
                .map_err(proto)?;
            let _ = process.meta_save(&request.filename)?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::MetaSaveResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "refreshNodes" => {
            let _ = RefreshNodesRequestProto::decode(body);
            let exclude = process.exclude_hosts()?;
            process.refresh_nodes(&exclude)?;
            let mut out = Vec::new();
            RefreshNodesResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "rename" => {
            let request = hdfs_proto::vendor::hadoop::hdfs::RenameRequestProto::decode(body)
                .map_err(proto)?;
            let edits = process.rename(&request.src, &request.dst, false, false)?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::RenameResponseProto { result: true }
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "rename2" => {
            let request = hdfs_proto::vendor::hadoop::hdfs::Rename2RequestProto::decode(body)
                .map_err(proto)?;
            let edits = process.rename_with_options(
                &request.src,
                &request.dst,
                request.overwrite_dest,
                true,
                request.move_to_trash.unwrap_or(false),
            )?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::Rename2ResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "delete" => {
            let request = hdfs_proto::vendor::hadoop::hdfs::DeleteRequestProto::decode(body)
                .map_err(proto)?;
            let (result, edits) = process.delete(&request.src, request.recursive)?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::DeleteResponseProto { result }
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "abandonBlock" => {
            let request = hdfs_proto::vendor::hadoop::hdfs::AbandonBlockRequestProto::decode(body)
                .map_err(proto)?;
            let (clean_src, _) = crate::encryption::strip_reserved_raw(&request.src);
            let edits = process.abandon_block(clean_src, &request.holder, request.b.block_id)?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::AbandonBlockResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "mkdirs" => {
            let request = MkdirsRequestProto::decode(body).map_err(proto)?;
            let mode = request.masked.perm as u16;
            let edits = process.mkdirs(&request.src, mode)?;
            let mut out = Vec::new();
            MkdirsResponseProto { result: true }
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "create" => {
            let request = CreateRequestProto::decode(body).map_err(proto)?;
            let mode = request.masked.perm as u16;
            let machine = peer_ip.unwrap_or("127.0.0.1");
            let overwrite = (request.create_flag & CreateFlagProto::Overwrite as u32) != 0;
            let (clean_src, is_raw) = crate::encryption::strip_reserved_raw(&request.src);
            let prepared_enc = if !is_raw {
                if let Some(ez) = process.get_ez_for_path(clean_src)? {
                    let chosen_version = crate::encryption::choose_protocol_version(
                        ez.crypto_protocol_version,
                        &request.crypto_protocol_version,
                    )?;
                    let edek = crate::encryption::generate_edek(&ez.key_name)?;
                    Some(crate::encryption::PreparedFileEncryption {
                        suite: ez.suite,
                        version: chosen_version,
                        key_name: ez.key_name,
                        edek,
                    })
                } else {
                    None
                }
            } else {
                None
            };
            // Enforce the DataNode WebHDFS pre-create check before overwriting,
            // including when the caller cannot read the parent to probe its policy.
            if request.client_name.starts_with("WebHDFS_DN_") {
                process.require_active("create")?;
                let trimmed = clean_src.trim_end_matches('/');
                let parent = trimmed
                    .rsplit_once('/')
                    .map(|(p, _)| p)
                    .filter(|p| !p.is_empty())
                    .unwrap_or("/");
                let mut coded = process
                    .ns
                    .effective_ec_policy_for_path(clean_src)
                    .is_ok_and(|p| p.is_some());
                let mut probe = parent;
                loop {
                    match process.ns.effective_ec_policy_for_path(probe) {
                        Ok(p) => {
                            coded |= p.is_some();
                            break;
                        }
                        Err(_) if probe == "/" => break,
                        Err(_) => {
                            probe = probe
                                .rsplit_once('/')
                                .map(|(p, _)| p)
                                .filter(|p| !p.is_empty())
                                .unwrap_or("/");
                        }
                    }
                }
                if coded {
                    return Err(HdfsError::Remote {
                        class: "java.lang.UnsupportedOperationException".into(),
                        message: format!(
                            "CREATE of erasure coded file {} is not supported by this DataNode",
                            request.src
                        ),
                    });
                }
            }
            let edits = process.create_with_options_and_encryption(
                clean_src,
                &request.client_name,
                request.replication,
                mode,
                request.create_parent,
                request.block_size,
                machine,
                overwrite,
                prepared_enc.as_ref(),
            )?;
            let info = process
                .get_file_info(clean_src)?
                .ok_or_else(|| HdfsError::NotFound(clean_src.to_string()))?;
            let mut fs_proto = status(&info, false);
            if let Some(ref enc) = prepared_enc {
                fs_proto.file_encryption_info = Some(enc.to_proto());
                fs_proto.flags = Some(fs_proto.flags.unwrap_or(0) | 0x02);
            }
            if let Ok(Some(ec_pol)) = process.get_erasure_coding_policy(clean_src) {
                fs_proto.ec_policy = Some(ec_pol);
                fs_proto.flags = Some(fs_proto.flags.unwrap_or(0) | 0x04);
            }
            let mut out = Vec::new();
            CreateResponseProto { fs: Some(fs_proto) }
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "addBlock" => {
            let request = AddBlockRequestProto::decode(body).map_err(proto)?;
            let previous = request
                .previous
                .as_ref()
                .map(|block| crate::namespace::BlockMeta {
                    id: block.block_id,
                    num_bytes: block.num_bytes.unwrap_or(0),
                    gen_stamp: block.generation_stamp,
                });
            let excluded = excluded_nodes(process, &request.exclude_nodes);
            let (clean_src, _) = crate::encryption::strip_reserved_raw(&request.src);
            let (block, targets, edits) = process.add_block(
                clean_src,
                &request.client_name,
                previous.as_ref(),
                &excluded,
            )?;
            let offset = process
                .file_blocks(clean_src)?
                .iter()
                .rev()
                .skip(1)
                .map(|item| item.num_bytes)
                .sum();
            let mut out = Vec::new();
            AddBlockResponseProto {
                block: LocatedBlockProto {
                    b: ExtendedBlockProto {
                        pool_id: process.block_pool().to_string(),
                        block_id: block.id,
                        generation_stamp: block.gen_stamp,
                        num_bytes: Some(block.num_bytes),
                    },
                    offset,
                    locs: targets
                        .iter()
                        .map(|uuid| datanode(uuid, process.node(uuid)))
                        .collect(),
                    corrupt: false,
                    block_token: crate::block_tokens::block_token(
                        process.block_pool(),
                        block.id,
                        hdfs_pqe::AccessMode::WRITE.union(hdfs_pqe::AccessMode::READ),
                        "",
                    ),
                    is_cached: Vec::new(),
                    storage_types: storage_types_for(process, &targets),
                    storage_i_ds: storage_ids(process, &targets),
                    block_indices: if hdfs_ec::is_striped_block_id(block.id) {
                        Some((0..targets.len() as u8).collect())
                    } else {
                        None
                    },
                    block_tokens: if hdfs_ec::is_striped_block_id(block.id) {
                        (0..targets.len() as u8)
                            .map(|idx| {
                                crate::block_tokens::block_token(
                                    process.block_pool(),
                                    hdfs_ec::internal_block_id(block.id, idx),
                                    hdfs_pqe::AccessMode::WRITE.union(hdfs_pqe::AccessMode::READ),
                                    "",
                                )
                            })
                            .collect()
                    } else {
                        Vec::new()
                    },
                },
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok((out, edits))
        }
        "getAdditionalDatanode" => {
            let request = GetAdditionalDatanodeRequestProto::decode(body).map_err(proto)?;
            let existings: Vec<String> = request
                .existings
                .iter()
                .map(|node| node.id.datanode_uuid.clone())
                .collect();
            let excludes: Vec<String> = request
                .excludes
                .iter()
                .map(|node| node.id.datanode_uuid.clone())
                .collect();
            let (clean_src, _) = crate::encryption::strip_reserved_raw(&request.src);
            let (block, targets) = process.get_additional_datanode(
                clean_src,
                &request.client_name,
                request.blk.block_id,
                &existings,
                &excludes,
                request.num_additional_nodes,
            )?;
            let mut out = Vec::new();
            GetAdditionalDatanodeResponseProto {
                block: located_block(process, &block, &targets, u64::MAX),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "updateBlockForPipeline" => {
            let request = UpdateBlockForPipelineRequestProto::decode(body).map_err(proto)?;
            let (block, targets, edits) = process
                .bump_block_generation_stamp(request.block.block_id, &request.client_name)?;
            let mut out = Vec::new();
            UpdateBlockForPipelineResponseProto {
                block: located_block(process, &block, &targets, 0),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok((out, edits))
        }
        "updatePipeline" => {
            let request = UpdatePipelineRequestProto::decode(body).map_err(proto)?;
            let targets: Vec<String> = request
                .new_nodes
                .iter()
                .map(|node| node.datanode_uuid.clone())
                .collect();
            let edits = process.update_pipeline(
                &request.client_name,
                request.old_block.block_id,
                request.new_block.block_id,
                request.new_block.generation_stamp,
                request.new_block.num_bytes.unwrap_or(0),
                &targets,
            )?;
            let mut out = Vec::new();
            UpdatePipelineResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "complete" => {
            let request = CompleteRequestProto::decode(body).map_err(proto)?;
            let len = request
                .last
                .as_ref()
                .map(|block| block.num_bytes.unwrap_or(0));
            let (clean_src, _) = crate::encryption::strip_reserved_raw(&request.src);
            let (closed, edits) = process.complete(clean_src, &request.client_name, len)?;
            let mut out = Vec::new();
            CompleteResponseProto { result: closed }
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "renewLease" => {
            let request = RenewLeaseRequestProto::decode(body).map_err(proto)?;
            // Hadoop 3.5.0 `NameNodeRpcServer.renewLease` (1182-1192).
            if !request.namespaces.is_empty() {
                return Err(HdfsError::Protocol(format!(
                    "namespaces({}) should be null or empty",
                    request.namespaces.join(", ")
                )));
            }
            process.renew_lease(&request.client_name)?;
            let mut out = Vec::new();
            RenewLeaseResponseProto {}.encode(&mut out).map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "recoverLease" => {
            let request = RecoverLeaseRequestProto::decode(body).map_err(proto)?;
            let (closed, edits) = process.recover_lease(&request.src, &request.client_name)?;
            let mut out = Vec::new();
            RecoverLeaseResponseProto { result: closed }
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "fsync" => {
            let request = FsyncRequestProto::decode(body).map_err(proto)?;
            // Hadoop 3.5.0 `FsyncRequestProto`: omitted `lastBlockLength` is -1
            // and omitted `fileId` is `GRANDFATHER_INODE_ID` (0).
            let last_block_length = request.last_block_length.unwrap_or(-1);
            let file_id = request.file_id.unwrap_or(0);
            let (clean_src, _) = crate::encryption::strip_reserved_raw(&request.src);
            let edits = process.fsync(clean_src, &request.client, last_block_length, file_id)?;
            let mut out = Vec::new();
            FsyncResponseProto {}.encode(&mut out).map_err(proto)?;
            Ok((out, edits))
        }
        "getHAServiceState" => {
            let _ = HaServiceStateRequestProto::decode(body);
            // Hadoop 3.5.0 `NameNodeRpcServer.getHAServiceState` returns
            // `nn.getServiceStatus().getState()`. Standby and observer answer
            // this ClientProtocol call; it is not a namesystem read.
            let state = match process.role() {
                ProcessRole::Active => HaServiceStateProto::Active,
                ProcessRole::Standby => HaServiceStateProto::Standby,
                ProcessRole::Observer => HaServiceStateProto::Observer,
            };
            let mut out = Vec::new();
            HaServiceStateResponseProto {
                state: state as i32,
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "commitBlockSynchronization" => {
            let request = CommitBlockSynchronizationRequestProto::decode(body).map_err(proto)?;
            let targets: Vec<String> = request
                .new_taragets
                .iter()
                .map(|id| id.datanode_uuid.clone())
                .collect();
            let edits = process.commit_block_synchronization(
                request.block.block_id,
                request.new_gen_stamp,
                request.new_length,
                request.close_file,
                request.delete_block,
                &targets,
                &request.new_target_storages,
            )?;
            let mut out = Vec::new();
            CommitBlockSynchronizationResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "registerDatanode" => {
            let mut request = RegisterDatanodeRequestProto::decode(body).map_err(proto)?;
            rewrite_unspecified_registration(&mut request.registration.datanode_id, peer_ip);
            let id = &request.registration.datanode_id;
            process.register_addr_ports(
                &id.datanode_uuid,
                &id.ip_addr,
                &id.host_name,
                id.xfer_port,
                id.info_port,
                id.ipc_port,
            )?;
            let mut registration = request.registration;
            registration.keys = crate::block_tokens::exported_keys();
            let mut out = Vec::new();
            RegisterDatanodeResponseProto { registration }
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "sendHeartbeat" => {
            let mut request = HeartbeatRequestProto::decode(body).map_err(proto)?;
            rewrite_unspecified_registration(&mut request.registration.datanode_id, peer_ip);
            let id = request.registration.datanode_id.clone();
            let uuid = id.datanode_uuid.clone();
            if process.node(&uuid).is_none() {
                process.register_addr_ports(
                    &uuid,
                    &id.ip_addr,
                    &id.host_name,
                    id.xfer_port,
                    id.info_port,
                    id.ipc_port,
                )?;
            }
            let mut capacity = 0u64;
            let mut used = 0u64;
            let mut remaining = 0u64;
            for report in &request.reports {
                capacity = capacity.saturating_add(report.capacity.unwrap_or(0));
                used = used.saturating_add(report.dfs_used.unwrap_or(0));
                remaining = remaining.saturating_add(report.remaining.unwrap_or(0));
            }
            process.try_heartbeat(&uuid, capacity, used, remaining)?;
            let mut writable = Vec::new();
            let mut by_storage = std::collections::BTreeMap::new();
            for report in &request.reports {
                let rem = report.remaining.unwrap_or(0);
                let sid = report
                    .storage
                    .as_ref()
                    .filter(|storage| !storage.storage_uuid.is_empty())
                    .map(|storage| storage.storage_uuid.clone())
                    .unwrap_or_else(|| {
                        #[allow(deprecated)]
                        {
                            report.storage_uuid.clone()
                        }
                    });
                if !sid.is_empty() {
                    by_storage.insert(sid, rem);
                }
                if !report.failed.unwrap_or(false)
                    && report
                        .storage
                        .as_ref()
                        .is_none_or(|storage| storage.state.unwrap_or(0) == 0)
                {
                    writable.push(rem);
                }
            }
            process.set_placement_storages(&uuid, writable, by_storage);
            let failed_volumes = request.failed_volumes.unwrap_or(0);
            let vol_report = match &request.volume_failure_summary {
                Some(summary) => crate::blockmap::VolumeFailureReport {
                    failed_volumes: failed_volumes.max(
                        u32::try_from(summary.failed_storage_locations.len()).unwrap_or(u32::MAX),
                    ),
                    last_volume_failure_date: summary.last_volume_failure_date,
                    estimated_capacity_lost_total: summary.estimated_capacity_lost_total,
                    failed_storage_locations: summary.failed_storage_locations.clone(),
                },
                None => crate::blockmap::VolumeFailureReport {
                    failed_volumes,
                    ..crate::blockmap::VolumeFailureReport::default()
                },
            };
            process.note_volume_failures(&uuid, vol_report);
            let storages: Vec<String> = request
                .reports
                .iter()
                .map(|report| {
                    if let Some(storage) = &report.storage {
                        if !storage.storage_uuid.is_empty() {
                            return storage.storage_uuid.clone();
                        }
                    }
                    #[allow(deprecated)]
                    {
                        report.storage_uuid.clone()
                    }
                })
                .filter(|storage| !storage.is_empty())
                .collect();
            process.note_storages(&uuid, &storages);
            let recoveries = process.take_block_recoveries(&uuid);
            let work = process.take_datanode_commands(&uuid);
            let mut cmds = if recoveries.is_empty() {
                Vec::new()
            } else {
                vec![DatanodeCommandProto {
                    cmd_type: datanode_command_proto::Type::BlockRecoveryCommand as i32,
                    balancer_cmd: None,
                    blk_cmd: None,
                    recovery_cmd: Some(BlockRecoveryCommandProto {
                        blocks: recoveries
                            .iter()
                            .map(|recovery| RecoveringBlockProto {
                                new_gen_stamp: recovery.new_stamp,
                                block: LocatedBlockProto {
                                    b: ExtendedBlockProto {
                                        pool_id: process.block_pool().to_string(),
                                        block_id: recovery.block_id,
                                        generation_stamp: recovery.old_stamp,
                                        num_bytes: Some(recovery.bytes),
                                    },
                                    offset: 0,
                                    locs: recovery
                                        .locations
                                        .iter()
                                        .map(|location| datanode(location, process.node(location)))
                                        .collect(),
                                    corrupt: false,
                                    block_token: crate::block_tokens::block_token(
                                        process.block_pool(),
                                        recovery.block_id,
                                        hdfs_pqe::AccessMode::ALL,
                                        "",
                                    ),
                                    is_cached: Vec::new(),
                                    storage_types: storage_types_for(process, &recovery.locations),
                                    storage_i_ds: storage_ids(process, &recovery.locations),
                                    block_indices: None,
                                    block_tokens: Vec::new(),
                                },
                                truncate_block: recovery.truncate_block.as_ref().map(|tb| {
                                    BlockProto {
                                        block_id: tb.id,
                                        gen_stamp: tb.gen_stamp,
                                        num_bytes: Some(tb.num_bytes),
                                    }
                                }),
                                ec_policy: None,
                                block_indices: None,
                            })
                            .collect(),
                    }),
                    finalize_cmd: None,
                    key_update_cmd: None,
                    register_cmd: None,
                    blk_id_cmd: None,
                    blk_ec_reconstruction_cmd: None,
                }]
            };
            cmds.extend(block_commands(process, &work));
            if crate::block_tokens::tokens_enabled() {
                cmds.push(DatanodeCommandProto {
                    cmd_type: datanode_command_proto::Type::KeyUpdateCommand as i32,
                    balancer_cmd: None,
                    blk_cmd: None,
                    recovery_cmd: None,
                    finalize_cmd: None,
                    key_update_cmd: Some(
                        hdfs_proto::vendor::hadoop::hdfs::datanode::KeyUpdateCommandProto {
                            keys: crate::block_tokens::exported_keys(),
                        },
                    ),
                    register_cmd: None,
                    blk_id_cmd: None,
                    blk_ec_reconstruction_cmd: None,
                });
            }
            if let Some(bandwidth) = process.take_balancer_bandwidth(&uuid) {
                cmds.push(DatanodeCommandProto {
                    cmd_type: datanode_command_proto::Type::BalancerBandwidthCommand as i32,
                    balancer_cmd: Some(
                        hdfs_proto::vendor::hadoop::hdfs::datanode::BalancerBandwidthCommandProto {
                            bandwidth,
                        },
                    ),
                    blk_cmd: None,
                    recovery_cmd: None,
                    finalize_cmd: None,
                    key_update_cmd: None,
                    register_cmd: None,
                    blk_id_cmd: None,
                    blk_ec_reconstruction_cmd: None,
                });
            }
            let state = match process.role() {
                ProcessRole::Active => 0,
                ProcessRole::Standby => 1,
                ProcessRole::Observer => 2,
            };
            let mut out = Vec::new();
            HeartbeatResponseProto {
                cmds,
                ha_status: NnhaStatusHeartbeatProto {
                    state,
                    txid: process.last_txid(),
                },
                rolling_upgrade_status: None,
                rolling_upgrade_status_v2: None,
                full_block_report_lease_id: Some(0),
                is_slownode: Some(false),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "blockReceivedAndDeleted" => {
            let request = BlockReceivedAndDeletedRequestProto::decode(body).map_err(proto)?;
            let uuid = request.registration.datanode_id.datanode_uuid.clone();
            for storage in &request.blocks {
                let storage_id = storage
                    .storage
                    .as_ref()
                    .map(|item| item.storage_uuid.clone())
                    .unwrap_or_else(|| {
                        #[allow(deprecated)]
                        {
                            storage.storage_uuid.clone()
                        }
                    });
                for block in &storage.blocks {
                    let bytes = block.block.num_bytes.unwrap_or(0);
                    if block.status
                        == received_deleted_block_info_proto::BlockStatus::Received as i32
                    {
                        process.received(
                            &uuid,
                            &storage_id,
                            block.block.block_id,
                            bytes,
                            block.block.gen_stamp,
                        )?;
                    } else if block.status
                        == received_deleted_block_info_proto::BlockStatus::Deleted as i32
                    {
                        process.deleted(
                            &uuid,
                            &storage_id,
                            block.block.block_id,
                            bytes,
                            block.block.gen_stamp,
                        )?;
                    }
                }
            }
            let mut out = Vec::new();
            BlockReceivedAndDeletedResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "blockReport" => {
            let br_started = std::time::Instant::now();
            let request = BlockReportRequestProto::decode(body).map_err(proto)?;
            let uuid = request.registration.datanode_id.datanode_uuid.clone();
            for report in &request.reports {
                let storage_started = std::time::Instant::now();
                let storage = report.storage.storage_uuid.clone();
                let blocks = if !report.blocks_buffers.is_empty() {
                    decode_buffers(&report.blocks_buffers)?
                } else {
                    decode_legacy(&report.blocks)?
                };
                process.full_report(&uuid, &storage, &blocks)?;
                process.noted_block_report(&uuid, &storage);
                crate::metrics::nn_metrics().record_storage_block_report(storage_started.elapsed());
            }
            crate::metrics::nn_metrics().record_block_report(br_started.elapsed());
            let mut out = Vec::new();
            BlockReportResponseProto { cmd: None }
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "setBalancerBandwidth" => {
            let request =
                hdfs_proto::vendor::hadoop::hdfs::SetBalancerBandwidthRequestProto::decode(body)
                    .map_err(proto)?;
            process.set_balancer_bandwidth(request.bandwidth)?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::SetBalancerBandwidthResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "setSafeMode" => {
            let request = hdfs_proto::vendor::hadoop::hdfs::SetSafeModeRequestProto::decode(body)
                .map_err(proto)?;
            let action = match request.action {
                1 | 4 => "leave",
                2 => "enter",
                3 => "get",
                other => {
                    return Err(HdfsError::Protocol(format!("safe mode action {other}")));
                }
            };
            let safe = process.set_safe_mode(action)?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::SetSafeModeResponseProto { result: safe }
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "saveNamespace" => {
            let request = hdfs_proto::vendor::hadoop::hdfs::SaveNamespaceRequestProto::decode(body)
                .map_err(proto)?;
            process.save_namespace_conditional(
                request.time_window.unwrap_or(0) as i64,
                request.tx_gap.unwrap_or(0) as i64,
            )?;
            let mut out = Vec::new();
            // Hadoop 3.5.0 NameNodeRpcServer.saveNamespace discards the
            // conditional-save result and returns true after any successful call.
            hdfs_proto::vendor::hadoop::hdfs::SaveNamespaceResponseProto { saved: Some(true) }
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        "rollEdits" | "rollEditLog" => {
            process.require_active("rollEdits")?;
            Ok((Vec::new(), Vec::new()))
        }
        "getDelegationToken" => {
            let request =
                hdfs_proto::vendor::hadoop::common::GetDelegationTokenRequestProto::decode(body)
                    .map_err(proto)?;
            let (token, edits) = process.get_delegation_token(&request.renewer)?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::common::GetDelegationTokenResponseProto {
                token: Some(token),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok((out, edits))
        }
        "renewDelegationToken" => {
            let request =
                hdfs_proto::vendor::hadoop::common::RenewDelegationTokenRequestProto::decode(body)
                    .map_err(proto)?;
            let (expiry, edits) = process.renew_delegation_token(&request.token)?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::common::RenewDelegationTokenResponseProto {
                new_expiry_time: expiry,
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok((out, edits))
        }
        "cancelDelegationToken" => {
            let request =
                hdfs_proto::vendor::hadoop::common::CancelDelegationTokenRequestProto::decode(body)
                    .map_err(proto)?;
            let edits = process.cancel_delegation_token(&request.token)?;
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::common::CancelDelegationTokenResponseProto {}
                .encode(&mut out)
                .map_err(proto)?;
            Ok((out, edits))
        }
        "getBlockKeys" => {
            process.require_readable("getBlockKeys")?;
            let _ =
                hdfs_proto::vendor::hadoop::hdfs::namenode::GetBlockKeysRequestProto::decode(body);
            let mut out = Vec::new();
            hdfs_proto::vendor::hadoop::hdfs::namenode::GetBlockKeysResponseProto {
                keys: Some(crate::block_tokens::exported_keys()),
            }
            .encode(&mut out)
            .map_err(proto)?;
            Ok((out, Vec::new()))
        }
        other => Err(HdfsError::Protocol(format!("no such method {other}"))),
    }
}

fn block_commands(
    process: &NameNodeProcess,
    work: &[crate::blockmap::DatanodeCommand],
) -> Vec<DatanodeCommandProto> {
    let mut transfers = Vec::new();
    let mut transfer_targets = Vec::new();
    let mut invalidates = Vec::new();
    let mut ec_reconstructions = Vec::new();
    for command in work {
        match command {
            crate::blockmap::DatanodeCommand::Transfer { block, target } => {
                let (bytes, stamp) = process.block_meta(*block);
                transfers.push(BlockProto {
                    block_id: *block,
                    gen_stamp: stamp,
                    num_bytes: Some(bytes),
                });
                transfer_targets.push(DatanodeInfosProto {
                    datanodes: vec![datanode(target, process.node(target))],
                });
            }
            crate::blockmap::DatanodeCommand::Invalidate {
                block,
                bytes,
                stamp,
            } => {
                invalidates.push(BlockProto {
                    block_id: *block,
                    gen_stamp: *stamp,
                    num_bytes: Some(*bytes),
                });
            }
            crate::blockmap::DatanodeCommand::EcReconstruction {
                group_id,
                stamp,
                bytes,
                policy,
                sources,
                targets,
            } => {
                let source_dns: Vec<DatanodeInfoProto> = sources
                    .iter()
                    .map(|(uuid, _)| datanode(uuid, process.node(uuid)))
                    .collect();
                let live_indices: Vec<u8> = sources.iter().map(|(_, idx)| *idx).collect();
                let target_dns: Vec<DatanodeInfoProto> = targets
                    .iter()
                    .map(|uuid| datanode(uuid, process.node(uuid)))
                    .collect();
                let target_storage_uuids = storage_ids(process, targets);
                let target_storage_types = storage_types_for(process, targets);
                ec_reconstructions.push(BlockEcReconstructionInfoProto {
                    block: ExtendedBlockProto {
                        pool_id: process.block_pool().to_string(),
                        block_id: *group_id,
                        generation_stamp: *stamp,
                        num_bytes: Some(*bytes),
                    },
                    source_dn_infos: DatanodeInfosProto {
                        datanodes: source_dns,
                    },
                    target_dn_infos: DatanodeInfosProto {
                        datanodes: target_dns,
                    },
                    target_storage_uuids: hdfs_proto::vendor::hadoop::hdfs::StorageUuidsProto {
                        storage_uuids: target_storage_uuids,
                    },
                    target_storage_types: hdfs_proto::vendor::hadoop::hdfs::StorageTypesProto {
                        storage_types: target_storage_types,
                    },
                    live_block_indices: live_indices,
                    ec_policy: crate::erasure_coding::policy_to_proto(policy),
                    exclude_reconstructed_indices: None,
                });
            }
            crate::blockmap::DatanodeCommand::Register => {}
        }
    }
    let mut cmds = Vec::new();
    if !transfers.is_empty() {
        cmds.push(block_command(
            process.block_pool(),
            block_command_proto::Action::Transfer,
            transfers,
            transfer_targets,
        ));
    }
    if !invalidates.is_empty() {
        cmds.push(block_command(
            process.block_pool(),
            block_command_proto::Action::Invalidate,
            invalidates,
            Vec::new(),
        ));
    }
    if !ec_reconstructions.is_empty() {
        cmds.push(DatanodeCommandProto {
            cmd_type: datanode_command_proto::Type::BlockEcReconstructionCommand as i32,
            balancer_cmd: None,
            blk_cmd: None,
            recovery_cmd: None,
            finalize_cmd: None,
            key_update_cmd: None,
            register_cmd: None,
            blk_id_cmd: None,
            blk_ec_reconstruction_cmd: Some(BlockEcReconstructionCommandProto {
                block_ec_reconstructioninfo: ec_reconstructions,
            }),
        });
    }
    cmds
}

fn block_command(
    pool: &str,
    action: block_command_proto::Action,
    blocks: Vec<BlockProto>,
    targets: Vec<DatanodeInfosProto>,
) -> DatanodeCommandProto {
    DatanodeCommandProto {
        cmd_type: datanode_command_proto::Type::BlockCommand as i32,
        balancer_cmd: None,
        blk_cmd: Some(BlockCommandProto {
            action: action as i32,
            block_pool_id: pool.to_string(),
            blocks,
            targets,
            target_storage_uuids: Vec::new(),
            target_storage_types: Vec::new(),
        }),
        recovery_cmd: None,
        finalize_cmd: None,
        key_update_cmd: None,
        register_cmd: None,
        blk_id_cmd: None,
        blk_ec_reconstruction_cmd: None,
    }
}

fn located_block(
    process: &NameNodeProcess,
    block: &crate::namespace::BlockMeta,
    holders: &[String],
    offset: u64,
) -> LocatedBlockProto {
    LocatedBlockProto {
        b: ExtendedBlockProto {
            pool_id: process.block_pool().to_string(),
            block_id: block.id,
            generation_stamp: block.gen_stamp,
            num_bytes: Some(block.num_bytes),
        },
        offset,
        locs: holders
            .iter()
            .map(|uuid| datanode(uuid, process.node(uuid)))
            .collect(),
        corrupt: process.block_corrupt(block.id),
        block_token: crate::block_tokens::block_token(
            process.block_pool(),
            block.id,
            hdfs_pqe::AccessMode::ALL,
            "",
        ),
        is_cached: Vec::new(),
        storage_types: storage_types_for(process, holders),
        storage_i_ds: storage_ids(process, holders),
        block_indices: None,
        block_tokens: Vec::new(),
    }
}

fn checksum_type_proto(name: &str) -> i32 {
    match name.trim().to_ascii_uppercase().as_str() {
        "CRC32" => ChecksumTypeProto::ChecksumCrc32 as i32,
        "NULL" => ChecksumTypeProto::ChecksumNull as i32,
        _ => ChecksumTypeProto::ChecksumCrc32c as i32,
    }
}

fn map_file_not_found(err: HdfsError) -> HdfsError {
    match err {
        HdfsError::NotFound(message) => HdfsError::Remote {
            class: "java.io.FileNotFoundException".into(),
            message,
        },
        other => other,
    }
}

fn build_type_quota_infos(type_quotas: &[(u32, i64)]) -> Option<StorageTypeQuotaInfosProto> {
    let entries: Vec<StorageTypeQuotaInfoProto> = type_quotas
        .iter()
        .filter_map(|&(ordinal, quota)| {
            let proto_type = crate::quota::storage_type_to_proto(ordinal)?;
            Some(StorageTypeQuotaInfoProto {
                r#type: Some(proto_type),
                quota: quota as u64,
                consumed: 0,
            })
        })
        .collect();
    if entries.is_empty() {
        None
    } else {
        Some(StorageTypeQuotaInfosProto {
            type_quota_info: entries,
        })
    }
}

fn storage_policy_proto(id: u8) -> BlockStoragePolicyProto {
    crate::storage_policy::policy_by_id(id).to_proto()
}

fn all_storage_policies_proto() -> Vec<BlockStoragePolicyProto> {
    crate::storage_policy::all_policies_proto()
}

fn build_located_blocks_for_node(
    process: &NameNodeProcess,
    node: &crate::namespace::Node,
    peer_ip: Option<&str>,
) -> LocatedBlocksProto {
    let under_construction = node
        .client_name
        .as_deref()
        .is_some_and(|holder| !holder.is_empty());
    let mut offset = 0u64;
    let mut located = Vec::with_capacity(node.blocks.len());
    for block in &node.blocks {
        let mut holders = if under_construction && !process.block_complete_flag(block.id) {
            process.reader_holders(block.id)
        } else {
            process.block_holders(block.id)
        };
        process.sort_holders_for_reader(&mut holders, peer_ip, block.id);
        located.push(LocatedBlockProto {
            b: ExtendedBlockProto {
                pool_id: process.block_pool().to_string(),
                block_id: block.id,
                generation_stamp: block.gen_stamp,
                num_bytes: Some(block.num_bytes),
            },
            offset,
            locs: holders
                .iter()
                .map(|uuid| datanode(uuid, process.node(uuid)))
                .collect(),
            corrupt: process.block_corrupt(block.id),
            // Hadoop 3.5.0 FSDirStatAndListingOp.createFileStatus builds listing
            // locations with needBlockToken=false, so listing entries carry no
            // block tokens (a lister may lack READ on the file itself).
            block_token: hdfs_proto::vendor::hadoop::common::TokenProto {
                identifier: Vec::new(),
                password: Vec::new(),
                kind: String::new(),
                service: String::new(),
            },
            is_cached: Vec::new(),
            storage_types: storage_types_for(process, &holders),
            storage_i_ds: storage_ids(process, &holders),
            block_indices: None,
            block_tokens: Vec::new(),
        });
        offset = offset.saturating_add(block.num_bytes);
    }
    let last_block = if under_construction {
        located.last().cloned()
    } else {
        None
    };
    LocatedBlocksProto {
        file_length: offset,
        blocks: located,
        under_construction,
        last_block,
        is_last_block_complete: !under_construction,
        file_encryption_info: process.namespace().file_encryption_info(node.id),
        ec_policy: if node.ec_policy_id > 0 {
            crate::erasure_coding::get_by_id(process.namespace(), node.ec_policy_id)
        } else {
            None
        },
    }
}

fn node_file_type(kind: crate::namespace::Kind) -> i32 {
    match kind {
        crate::namespace::Kind::Directory => hdfs_file_status_proto::FileType::IsDir as i32,
        crate::namespace::Kind::Symlink => hdfs_file_status_proto::FileType::IsSymlink as i32,
        crate::namespace::Kind::File => hdfs_file_status_proto::FileType::IsFile as i32,
    }
}

fn node_ec_policy_bytes(
    ns: &crate::namespace::Namespace,
    node: &crate::namespace::Node,
) -> Option<Vec<u8>> {
    if node.kind == crate::namespace::Kind::File {
        if node.ec_policy_id == 0 {
            return None;
        }
        return crate::erasure_coding::get_by_id(ns, node.ec_policy_id).map(|p| p.encode_to_vec());
    }
    if node.kind == crate::namespace::Kind::Directory {
        if let Some(x) = node
            .xattrs
            .iter()
            .find(|x| crate::erasure_coding::is_ec_xattr(x))
        {
            if let Some(name) = crate::erasure_coding::decode_policy_xattr(&x.value) {
                if !name.eq_ignore_ascii_case(hdfs_ec::REPLICATION_POLICY_NAME) {
                    return crate::erasure_coding::get_by_name(ns, &name)
                        .map(|p| p.encode_to_vec());
                }
            }
        }
    }
    None
}

fn encoded_len_node_status(
    node: &crate::namespace::Node,
    local_name: &[u8],
    locations_bytes: Option<&[u8]>,
    fei_bytes: Option<&[u8]>,
    storage_policy: u8,
    ec_bytes: Option<&[u8]>,
) -> (usize, u64) {
    use prost::encoding::encoded_len_varint;
    let file_type = node_file_type(node.kind);
    let len: u64 = node.blocks.iter().map(|block| block.num_bytes).sum();
    let perm_val = u64::from(node.mode);
    let perm_inner_len = 1 + encoded_len_varint(perm_val);
    let mut total = (1 + encoded_len_varint(file_type as u64))
        + (1 + encoded_len_varint(local_name.len() as u64) + local_name.len())
        + (1 + encoded_len_varint(len))
        + (1 + encoded_len_varint(perm_inner_len as u64) + perm_inner_len)
        + (1 + encoded_len_varint(node.user.len() as u64) + node.user.len())
        + (1 + encoded_len_varint(node.group.len() as u64) + node.group.len())
        + (1 + encoded_len_varint(node.mtime))
        + (1 + encoded_len_varint(node.atime));
    if node.kind == crate::namespace::Kind::Symlink {
        total += 1 + encoded_len_varint(node.target.len() as u64) + node.target.len();
    }
    if node.replication != 0 {
        total += 1 + encoded_len_varint(u64::from(node.replication));
    }
    if node.block_size != 0 {
        total += 1 + encoded_len_varint(node.block_size);
    }
    if let Some(loc) = locations_bytes {
        total += 1 + encoded_len_varint(loc.len() as u64) + loc.len();
    }
    if let Some(fei) = fei_bytes {
        total += prost::encoding::key_len(15) + encoded_len_varint(fei.len() as u64) + fei.len();
    }
    if storage_policy != 0 {
        total += prost::encoding::key_len(16) + encoded_len_varint(u64::from(storage_policy));
    }
    if let Some(ec) = ec_bytes {
        total += prost::encoding::key_len(17) + encoded_len_varint(ec.len() as u64) + ec.len();
    }
    let flags = node_status_flags(node, fei_bytes.is_some());
    if flags != 0 {
        total += prost::encoding::key_len(18) + encoded_len_varint(u64::from(flags));
    }
    (total, len)
}

#[allow(clippy::too_many_arguments)]
fn encode_node_status(
    node: &crate::namespace::Node,
    local_name: &[u8],
    len: u64,
    locations_bytes: Option<&[u8]>,
    fei_bytes: Option<&[u8]>,
    storage_policy: u8,
    ec_bytes: Option<&[u8]>,
    out: &mut Vec<u8>,
) {
    use prost::encoding::{encode_key, encode_varint, encoded_len_varint, WireType};
    let file_type = node_file_type(node.kind);
    // tag 1: file_type (required)
    encode_key(1, WireType::Varint, out);
    encode_varint(file_type as u64, out);
    // tag 2: path (required)
    encode_key(2, WireType::LengthDelimited, out);
    encode_varint(local_name.len() as u64, out);
    out.extend_from_slice(local_name);
    // tag 3: length (required)
    encode_key(3, WireType::Varint, out);
    encode_varint(len, out);
    // tag 4: permission (required, FsPermissionProto { perm })
    let perm_val = u64::from(node.mode);
    let perm_inner_len = 1 + encoded_len_varint(perm_val);
    encode_key(4, WireType::LengthDelimited, out);
    encode_varint(perm_inner_len as u64, out);
    encode_key(1, WireType::Varint, out);
    encode_varint(perm_val, out);
    // tag 5: owner (required)
    encode_key(5, WireType::LengthDelimited, out);
    encode_varint(node.user.len() as u64, out);
    out.extend_from_slice(node.user.as_bytes());
    // tag 6: group (required)
    encode_key(6, WireType::LengthDelimited, out);
    encode_varint(node.group.len() as u64, out);
    out.extend_from_slice(node.group.as_bytes());
    // tag 7: modification_time (required)
    encode_key(7, WireType::Varint, out);
    encode_varint(node.mtime, out);
    // tag 8: access_time (required)
    encode_key(8, WireType::Varint, out);
    encode_varint(node.atime, out);
    // tag 9: symlink (optional, present for symlinks)
    if node.kind == crate::namespace::Kind::Symlink {
        encode_key(9, WireType::LengthDelimited, out);
        encode_varint(node.target.len() as u64, out);
        out.extend_from_slice(node.target.as_bytes());
    }
    // tag 10: block_replication (optional, default 0)
    if node.replication != 0 {
        encode_key(10, WireType::Varint, out);
        encode_varint(u64::from(node.replication), out);
    }
    // tag 11: blocksize (optional, default 0)
    if node.block_size != 0 {
        encode_key(11, WireType::Varint, out);
        encode_varint(node.block_size, out);
    }
    // tag 12: locations (optional LocatedBlocksProto, present when needLocation=true for files)
    if let Some(loc) = locations_bytes {
        encode_key(12, WireType::LengthDelimited, out);
        encode_varint(loc.len() as u64, out);
        out.extend_from_slice(loc);
    }
    // tag 15: file_encryption_info (optional FileEncryptionInfoProto)
    if let Some(fei) = fei_bytes {
        encode_key(15, WireType::LengthDelimited, out);
        encode_varint(fei.len() as u64, out);
        out.extend_from_slice(fei);
    }
    // tag 16: storage_policy (optional, default 0)
    if storage_policy != 0 {
        encode_key(16, WireType::Varint, out);
        encode_varint(u64::from(storage_policy), out);
    }
    // tag 17: ecPolicy (optional ErasureCodingPolicyProto)
    if let Some(ec) = ec_bytes {
        encode_key(17, WireType::LengthDelimited, out);
        encode_varint(ec.len() as u64, out);
        out.extend_from_slice(ec);
    }
    // tag 18: flags (HAS_ACL = 0x01, HAS_CRYPT = 0x02, SNAPSHOT_ENABLED = 0x08)
    let flags = node_status_flags(node, fei_bytes.is_some());
    if flags != 0 {
        encode_key(18, WireType::Varint, out);
        encode_varint(u64::from(flags), out);
    }
    // tags 13 (file_id, default 0), 14 (children_num, default -1), and
    // 16 (storage_policy, default 0) are omitted when equal to their proto2
    // defaults, matching Hadoop's PBHelperClient wire format.
}

fn encode_get_file_info_response(
    ns: &crate::namespace::Namespace,
    src: &str,
) -> Result<Vec<u8>, HdfsError> {
    use prost::encoding::{encode_key, encode_varint, encoded_len_varint, WireType};
    let (clean_src, is_raw) = crate::encryption::strip_reserved_raw(src);
    if let Some(resolved) = crate::snapshot::resolve_snapshot_path(ns, clean_src)? {
        let temp_node = match resolved {
            crate::snapshot::ResolvedSnapshot::DotSnapshotDir { root_node, .. } => root_node,
            crate::snapshot::ResolvedSnapshot::Node(snap) => snap.to_temp_node(),
        };
        let sp = temp_node.storage_policy as u8;
        let ec_bytes = node_ec_policy_bytes(ns, &temp_node);
        let (status_len, file_len) =
            encoded_len_node_status(&temp_node, &[], None, None, sp, ec_bytes.as_deref());
        let total = 1 + encoded_len_varint(status_len as u64) + status_len;
        let mut out = Vec::with_capacity(total);
        encode_key(1, WireType::LengthDelimited, &mut out);
        encode_varint(status_len as u64, &mut out);
        encode_node_status(
            &temp_node,
            &[],
            file_len,
            None,
            None,
            sp,
            ec_bytes.as_deref(),
            &mut out,
        );
        return Ok(out);
    }
    let Some(id) = ns.lookup(clean_src)? else {
        return Ok(Vec::new());
    };
    let node = ns.node(id)?;
    let sp = if node.kind == crate::namespace::Kind::Symlink {
        0
    } else {
        ns.storage_policy_id(id).unwrap_or(0)
    };
    let fei_bytes = if is_raw {
        None
    } else {
        ns.file_encryption_info(id).map(|p| p.encode_to_vec())
    };
    let ec_bytes = node_ec_policy_bytes(ns, node);
    let (status_len, file_len) = encoded_len_node_status(
        node,
        &[],
        None,
        fei_bytes.as_deref(),
        sp,
        ec_bytes.as_deref(),
    );
    let total = 1 + encoded_len_varint(status_len as u64) + status_len;
    let mut out = Vec::with_capacity(total);
    encode_key(1, WireType::LengthDelimited, &mut out);
    encode_varint(status_len as u64, &mut out);
    encode_node_status(
        node,
        &[],
        file_len,
        None,
        fei_bytes.as_deref(),
        sp,
        ec_bytes.as_deref(),
        &mut out,
    );
    Ok(out)
}

fn encode_single_node_listing(
    process: &NameNodeProcess,
    peer_ip: Option<&str>,
    node: &crate::namespace::Node,
    need_location: bool,
) -> Vec<u8> {
    use prost::encoding::{encode_key, encode_varint, encoded_len_varint, WireType};
    let loc_bytes = (need_location && node.kind == crate::namespace::Kind::File)
        .then(|| build_located_blocks_for_node(process, node, peer_ip).encode_to_vec());
    let sp = process
        .namespace()
        .storage_policy_id(node.id)
        .unwrap_or(node.storage_policy as u8);
    let fei_bytes = process
        .namespace()
        .file_encryption_info(node.id)
        .map(|p| p.encode_to_vec());
    let ec_bytes = node_ec_policy_bytes(process.namespace(), node);
    let (status_len, file_len) = encoded_len_node_status(
        node,
        &[],
        loc_bytes.as_deref(),
        fei_bytes.as_deref(),
        sp,
        ec_bytes.as_deref(),
    );
    let dir_list_len = 1 + encoded_len_varint(status_len as u64) + status_len + 2;
    let total = 1 + encoded_len_varint(dir_list_len as u64) + dir_list_len;
    let mut out = Vec::with_capacity(total);
    encode_key(1, WireType::LengthDelimited, &mut out);
    encode_varint(dir_list_len as u64, &mut out);
    encode_key(1, WireType::LengthDelimited, &mut out);
    encode_varint(status_len as u64, &mut out);
    encode_node_status(
        node,
        &[],
        file_len,
        loc_bytes.as_deref(),
        fei_bytes.as_deref(),
        sp,
        ec_bytes.as_deref(),
        &mut out,
    );
    out.extend_from_slice(&[0x10, 0x00]);
    out
}

/// Hadoop 3.5.0 dfs.ls.limit default (DFS_LIST_LIMIT_DEFAULT).
const LS_LIMIT: usize = 1000;

/// Bounds one getListing batch the way Hadoop 3.5.0
/// FSDirStatAndListingOp.getListing does: at most dfs.ls.limit entries, and
/// when needLocation is set, stop once the emitted located blocks times the
/// replication factor reach dfs.ls.limit. Returns the entries to emit.
fn listing_batch_len<'a>(
    nodes: impl Iterator<Item = &'a crate::namespace::Node>,
    total: usize,
    need_location: bool,
) -> usize {
    let mut count = 0usize;
    let mut location_budget = LS_LIMIT as i64;
    for node in nodes {
        if count >= LS_LIMIT || location_budget <= 0 {
            break;
        }
        count += 1;
        if need_location && node.kind == crate::namespace::Kind::File {
            location_budget -= (node.blocks.len() as i64) * i64::from(node.replication);
        }
    }
    count.min(total)
}

fn encode_remaining_entries(remaining: usize, out: &mut Vec<u8>) {
    use prost::encoding::{encode_key, encode_varint, WireType};
    // DirectoryListingProto tag 2: remaining_entries
    encode_key(2, WireType::Varint, out);
    encode_varint(remaining as u64, out);
}

#[cfg(test)]
pub(crate) fn encode_get_listing_response_for_test(
    process: &NameNodeProcess,
    src: &str,
) -> Vec<u8> {
    encode_get_listing_response(process, None, src, &[], false).unwrap()
}

fn encode_get_listing_response(
    process: &NameNodeProcess,
    peer_ip: Option<&str>,
    src: &str,
    start_after: &[u8],
    need_location: bool,
) -> Result<Vec<u8>, HdfsError> {
    use prost::encoding::{encode_key, encode_varint, encoded_len_varint, WireType};
    use std::ops::Bound;

    let ns = process.namespace();

    if let Some(resolved) = crate::snapshot::resolve_snapshot_path(ns, src)? {
        let temp_items: Vec<(String, crate::namespace::Node)> = match resolved {
            crate::snapshot::ResolvedSnapshot::DotSnapshotDir {
                mut root_node,
                snapshots,
            } => {
                // The root carries every snapshot. Clear them once on this
                // temporary copy instead of copying all snapshots per entry.
                root_node.snapshots.clear();
                // Hadoop 3.5.0 lists .snapshot from snapshotsByNames, sorted by
                // name, and continues with startAfter by name order.
                let mut snapshots = snapshots;
                snapshots.sort_by(|a, b| a.name.as_bytes().cmp(b.name.as_bytes()));
                snapshots
                    .into_iter()
                    .map(|s| {
                        let mut n = root_node.clone();
                        n.name = s.name.clone();
                        n.mode = s.mode;
                        n.mtime = s.mtime;
                        n.user = s.user;
                        n.group = s.group;
                        (s.name, n)
                    })
                    .collect()
            }
            crate::snapshot::ResolvedSnapshot::Node(snap) => {
                if snap.kind != crate::namespace::Kind::Directory {
                    let temp = snap.to_temp_node();
                    return Ok(encode_single_node_listing(
                        process,
                        peer_ip,
                        &temp,
                        need_location,
                    ));
                }
                let mut rows = Vec::new();
                for child_name in &snap.children {
                    let child_path = format!("{}/{child_name}", src.trim_end_matches('/'));
                    if let Some(crate::snapshot::ResolvedSnapshot::Node(cn)) =
                        crate::snapshot::resolve_snapshot_path(ns, &child_path)?
                    {
                        rows.push((child_name.clone(), cn.to_temp_node()));
                    }
                }
                rows
            }
        };
        let mut encoded_items = Vec::new();
        let after: Vec<&(String, crate::namespace::Node)> = temp_items
            .iter()
            .filter(|(name, _)| start_after.is_empty() || name.as_bytes() > start_after)
            .collect();
        let batch = listing_batch_len(
            after.iter().map(|(_, node)| node),
            after.len(),
            need_location,
        );
        let remaining = after.len() - batch;
        // tag 2 key (1 byte) plus the remaining_entries varint, which is
        // longer than 1 byte once remaining_entries >= 128.
        let mut dir_list_len: usize = 1 + encoded_len_varint(remaining as u64);
        for (name, node) in after.into_iter().take(batch) {
            let loc_bytes = (need_location && node.kind == crate::namespace::Kind::File)
                .then(|| build_located_blocks_for_node(process, node, peer_ip).encode_to_vec());
            let sp = node.storage_policy as u8;
            let (slen, flen) = encoded_len_node_status(
                node,
                name.as_bytes(),
                loc_bytes.as_deref(),
                None,
                sp,
                node_ec_policy_bytes(ns, node).as_deref(),
            );
            dir_list_len += 1 + encoded_len_varint(slen as u64) + slen;
            encoded_items.push((name.as_bytes(), node, slen, flen, loc_bytes, sp));
        }
        let total = 1 + encoded_len_varint(dir_list_len as u64) + dir_list_len;
        let mut out = Vec::with_capacity(total);
        encode_key(1, WireType::LengthDelimited, &mut out);
        encode_varint(dir_list_len as u64, &mut out);
        for (name_bytes, node, slen, flen, loc_bytes, sp) in encoded_items {
            encode_key(1, WireType::LengthDelimited, &mut out);
            encode_varint(slen as u64, &mut out);
            encode_node_status(
                node,
                name_bytes,
                flen,
                loc_bytes.as_deref(),
                None,
                sp,
                node_ec_policy_bytes(ns, node).as_deref(),
                &mut out,
            );
        }
        encode_remaining_entries(remaining, &mut out);
        return Ok(out);
    }

    // Hadoop 3.5.0 FSDirStatAndListingOp.getListingInt returns null (dir_list = None)
    // when src does not exist, and a 1-entry listing with empty local name when src is
    // a file or symlink. DistributedFileSystem.listStatus converts null into
    // FileNotFoundException, which disallowSnapshot relies on when checking <root>/.Trash.
    let Some(id) = ns.lookup(src)? else {
        return Ok(Vec::new());
    };
    let target = ns.node(id)?;
    if target.kind != crate::namespace::Kind::Directory {
        return Ok(encode_single_node_listing(
            process,
            peer_ip,
            target,
            need_location,
        ));
    }

    let Some(entries) = ns.list_dir_entries(src)? else {
        // DirectoryListingProto { partial_listing: [], remaining_entries: 0 }
        // inner = [0x10, 0x00] (2 bytes), wrapped in tag 1 (0x0a, 0x02, 0x10, 0x00).
        return Ok(vec![0x0a, 0x02, 0x10, 0x00]);
    };

    struct ListingEntry<'a> {
        name: &'a [u8],
        node: &'a crate::namespace::Node,
        status_len: usize,
        file_len: u64,
        storage_policy: u8,
        loc_bytes: Option<Vec<u8>>,
        fei_bytes: Option<Vec<u8>>,
        ec_bytes: Option<Vec<u8>>,
    }
    let mut items: Vec<ListingEntry<'_>> = Vec::with_capacity(entries.len());

    let selected: Vec<(&[u8], u64)> = if start_after.is_empty() {
        entries
            .iter()
            .map(|(name, &id)| (name.as_bytes(), id))
            .collect()
    } else if let Ok(after_str) = std::str::from_utf8(start_after) {
        entries
            .range::<str, _>((Bound::Excluded(after_str), Bound::Unbounded))
            .map(|(name, &id)| (name.as_bytes(), id))
            .collect()
    } else {
        entries
            .iter()
            .filter(|(name, _)| name.as_bytes() > start_after)
            .map(|(name, &id)| (name.as_bytes(), id))
            .collect()
    };

    let mut selected_nodes = Vec::with_capacity(selected.len());
    for (name_bytes, id) in selected {
        selected_nodes.push((name_bytes, ns.node(id)?));
    }
    let batch = listing_batch_len(
        selected_nodes.iter().map(|(_, node)| *node),
        selected_nodes.len(),
        need_location,
    );
    let remaining = selected_nodes.len() - batch;
    // tag 2 key (1 byte) plus the remaining_entries varint, which is longer
    // than 1 byte once remaining_entries >= 128.
    let mut dir_list_len: usize = 1 + encoded_len_varint(remaining as u64);
    for (name_bytes, node) in selected_nodes.into_iter().take(batch) {
        let loc_bytes = (need_location && node.kind == crate::namespace::Kind::File)
            .then(|| build_located_blocks_for_node(process, node, peer_ip).encode_to_vec());
        let sp = process.namespace().storage_policy_id(node.id).unwrap_or(0);
        let fei_bytes = process
            .namespace()
            .file_encryption_info(node.id)
            .map(|p| p.encode_to_vec());
        let ec_bytes = node_ec_policy_bytes(ns, node);
        let (status_len, file_len) = encoded_len_node_status(
            node,
            name_bytes,
            loc_bytes.as_deref(),
            fei_bytes.as_deref(),
            sp,
            ec_bytes.as_deref(),
        );
        dir_list_len += 1 + encoded_len_varint(status_len as u64) + status_len;
        items.push(ListingEntry {
            name: name_bytes,
            node,
            status_len,
            file_len,
            storage_policy: sp,
            loc_bytes,
            fei_bytes,
            ec_bytes,
        });
    }

    let total = 1 + encoded_len_varint(dir_list_len as u64) + dir_list_len;
    let mut out = Vec::with_capacity(total);
    // GetListingResponseProto tag 1: dir_list
    encode_key(1, WireType::LengthDelimited, &mut out);
    encode_varint(dir_list_len as u64, &mut out);
    // DirectoryListingProto tag 1: repeated partial_listing
    for item in items {
        encode_key(1, WireType::LengthDelimited, &mut out);
        encode_varint(item.status_len as u64, &mut out);
        encode_node_status(
            item.node,
            item.name,
            item.file_len,
            item.loc_bytes.as_deref(),
            item.fei_bytes.as_deref(),
            item.storage_policy,
            item.ec_bytes.as_deref(),
            &mut out,
        );
    }
    encode_remaining_entries(remaining, &mut out);
    Ok(out)
}

fn node_status_flags(node: &crate::namespace::Node, has_crypt: bool) -> u32 {
    let mut flags = 0u32;
    if !node.acls.is_empty() {
        flags |= 0x01; // HdfsFileStatusProto.Flags.HAS_ACL
    }
    if has_crypt {
        flags |= 0x02; // HdfsFileStatusProto.Flags.HAS_CRYPT
    }
    if node.ec_policy_id > 0 || node.xattrs.iter().any(crate::erasure_coding::is_ec_xattr) {
        flags |= 0x04; // HdfsFileStatusProto.Flags.HAS_EC
    }
    if node.snapshottable {
        flags |= 0x08; // HdfsFileStatusProto.Flags.SNAPSHOT_ENABLED
    }
    flags
}

fn status(info: &crate::client::FileInfo, listing: bool) -> HdfsFileStatusProto {
    let file_type = if info.kind == "dir" {
        hdfs_file_status_proto::FileType::IsDir as i32
    } else {
        hdfs_file_status_proto::FileType::IsFile as i32
    };
    // Hadoop 3.5.0 `FSDirStatAndListingOp.createFileStatus`: only a directory
    // listing sets the local name. `getFileInfo` and `create` send empty bytes.
    let name = if listing {
        info.path
            .rsplit('/')
            .next()
            .unwrap_or("")
            .as_bytes()
            .to_vec()
    } else {
        Vec::new()
    };
    HdfsFileStatusProto {
        file_type,
        path: name,
        length: info.len,
        permission: FsPermissionProto {
            perm: u32::from(info.mode),
        },
        owner: info.owner.clone(),
        group: info.group.clone(),
        modification_time: 0,
        access_time: 0,
        symlink: None,
        block_replication: Some(info.replication),
        blocksize: Some(info.block_size),
        locations: None,
        file_id: Some(0),
        children_num: Some(-1),
        file_encryption_info: None,
        storage_policy: Some(0),
        ec_policy: None,
        flags: None,
        namespace: None,
    }
}

fn datanode_with(uuid: &str, ip: &str, host: &str, xfer: u32, rack: &str) -> DatanodeInfoProto {
    DatanodeInfoProto {
        id: DatanodeIdProto {
            ip_addr: ip.to_string(),
            host_name: host.to_string(),
            datanode_uuid: uuid.to_string(),
            xfer_port: xfer,
            info_port: 0,
            ipc_port: 0,
            info_secure_port: Some(0),
        },
        capacity: Some(0),
        dfs_used: Some(0),
        remaining: Some(0),
        block_pool_used: Some(0),
        last_update: Some(0),
        xceiver_count: Some(0),
        location: Some(rack.to_string()),
        non_dfs_used: Some(0),
        admin_state: Some(0),
        cache_capacity: Some(0),
        cache_used: Some(0),
        last_update_monotonic: Some(0),
        upgrade_domain: None,
        last_block_report_time: Some(0),
        last_block_report_monotonic: Some(0),
        num_blocks: Some(0),
        software_version: None,
    }
}

/// `StorageType.DISK`. Hadoop 3.5.0 `LocatedBlock` requires one storage id
/// and one storage type per location.
fn storage_types_for(process: &crate::process::NameNodeProcess, holders: &[String]) -> Vec<i32> {
    holders
        .iter()
        .map(|uuid| process.storage_type(uuid).as_proto() as i32)
        .collect()
}

/// Resolve `AddBlockRequestProto.exclude_nodes` to identifiers `choose_targets`
/// can match. Prefer `datanode_uuid` when it is present; otherwise match a
/// registered DataNode by `ip_addr` or `host_name`.
fn excluded_nodes(process: &NameNodeProcess, nodes: &[DatanodeInfoProto]) -> Vec<String> {
    let report = process.datanode_report();
    nodes
        .iter()
        .filter_map(|node| {
            let id = &node.id;
            if !id.datanode_uuid.is_empty() {
                return Some(id.datanode_uuid.clone());
            }
            report
                .iter()
                .find_map(|(uuid, ip, host, _)| {
                    let ip_match =
                        !id.ip_addr.is_empty() && (ip == &id.ip_addr || host == &id.ip_addr);
                    let host_match =
                        !id.host_name.is_empty() && (host == &id.host_name || ip == &id.host_name);
                    if ip_match || host_match {
                        Some(uuid.clone())
                    } else {
                        None
                    }
                })
                .or_else(|| {
                    if !id.ip_addr.is_empty() {
                        Some(id.ip_addr.clone())
                    } else if !id.host_name.is_empty() {
                        Some(id.host_name.clone())
                    } else {
                        None
                    }
                })
        })
        .collect()
}

fn storage_ids(process: &crate::process::NameNodeProcess, holders: &[String]) -> Vec<String> {
    holders
        .iter()
        .map(|uuid| process.storage_id(uuid).unwrap_or_else(|| uuid.clone()))
        .collect()
}

fn datanode(uuid: &str, addr: Option<&crate::process::NodeAddr>) -> DatanodeInfoProto {
    let (ip, host, xfer, info, ipc, rack) = match addr {
        Some(addr) => (
            addr.ip.clone(),
            addr.host.clone(),
            addr.xfer,
            addr.info,
            addr.ipc,
            addr.rack.clone(),
        ),
        None => (
            "0.0.0.0".into(),
            uuid.to_string(),
            0,
            0,
            0,
            crate::topology::DEFAULT_RACK.to_string(),
        ),
    };
    DatanodeInfoProto {
        id: DatanodeIdProto {
            ip_addr: ip,
            host_name: host,
            datanode_uuid: uuid.to_string(),
            xfer_port: xfer,
            info_port: info,
            ipc_port: ipc,
            info_secure_port: Some(0),
        },
        capacity: Some(0),
        dfs_used: Some(0),
        remaining: Some(0),
        block_pool_used: Some(0),
        last_update: Some(0),
        xceiver_count: Some(0),
        location: Some(rack),
        non_dfs_used: Some(0),
        admin_state: Some(0),
        cache_capacity: Some(0),
        cache_used: Some(0),
        last_update_monotonic: Some(0),
        upgrade_domain: None,
        last_block_report_time: Some(0),
        last_block_report_monotonic: Some(0),
        num_blocks: Some(0),
        software_version: None,
    }
}

fn proto(err: impl std::fmt::Display) -> HdfsError {
    HdfsError::Protocol(err.to_string())
}

fn rewrite_unspecified_registration(id: &mut DatanodeIdProto, peer_ip: Option<&str>) {
    let Some(peer) = peer_ip.filter(|ip| !ip.is_empty()) else {
        return;
    };
    let peer = canonical_peer_ip(peer);
    if is_unspecified_ip(&id.ip_addr) {
        id.ip_addr = peer.clone();
    }
    if is_unspecified_ip(&id.host_name) {
        id.host_name = peer;
    }
}

fn is_unspecified_ip(value: &str) -> bool {
    let host = value
        .strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(value);
    host.is_empty()
        || host
            .parse::<IpAddr>()
            .map(|ip| ip.is_unspecified())
            .unwrap_or(false)
}

fn canonical_peer_ip(peer: &str) -> String {
    match peer.parse::<IpAddr>() {
        Ok(IpAddr::V6(v6)) => v6
            .to_ipv4_mapped()
            .map(|v4| v4.to_string())
            .unwrap_or_else(|| v6.to_string()),
        Ok(ip) => ip.to_string(),
        Err(_) => peer.to_string(),
    }
}

/// `BlockListAsLongs` buffer form: zigzag block id, length, stamp, state.
fn decode_buffers(buffers: &[Vec<u8>]) -> Result<Vec<(u64, u64, u64)>, HdfsError> {
    let mut out = Vec::new();
    for buffer in buffers {
        let mut at = 0usize;
        while at < buffer.len() {
            let id = read_varint(buffer, &mut at)?;
            let id = ((id >> 1) as i64) ^ (-((id & 1) as i64));
            let bytes = read_varint(buffer, &mut at)?;
            let stamp = read_varint(buffer, &mut at)?;
            let _state = read_varint(buffer, &mut at)?;
            out.push((id as u64, bytes, stamp));
        }
    }
    Ok(out)
}

/// Legacy `BlockListAsLongs`: finalized count, UC count, finalized triples,
/// three -1s, then UC quadruples.
fn decode_legacy(values: &[u64]) -> Result<Vec<(u64, u64, u64)>, HdfsError> {
    if values.len() < 2 {
        return Ok(Vec::new());
    }
    let finalized = values[0] as usize;
    let mut at = 2usize;
    let mut out = Vec::new();
    for _ in 0..finalized {
        if at + 3 > values.len() {
            return Err(HdfsError::Protocol("block report is truncated".into()));
        }
        out.push((values[at], values[at + 1], values[at + 2]));
        at += 3;
    }
    if at + 3 <= values.len() && values[at] == u64::MAX {
        at += 3;
    }
    while at + 4 <= values.len() {
        out.push((values[at], values[at + 1], values[at + 2]));
        at += 4;
    }
    Ok(out)
}

fn read_varint(data: &[u8], at: &mut usize) -> Result<u64, HdfsError> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let Some(byte) = data.get(*at).copied() else {
            return Err(HdfsError::Protocol(
                "block report varint is truncated".into(),
            ));
        };
        *at += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(HdfsError::Protocol(
        "block report varint is too long".into(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::process::NameNodeProcess;
    use hdfs_config::HdfsSettings;
    use hdfs_proto::vendor::hadoop::hdfs::datanode::{
        DatanodeRegistrationProto, RegisterDatanodeRequestProto,
    };
    use hdfs_proto::vendor::hadoop::hdfs::GetFileInfoResponseProto;
    use hdfs_proto::vendor::hadoop::hdfs::StorageTypeProto;
    use hdfs_proto::vendor::hadoop::hdfs::{
        AbandonBlockRequestProto, BlockKeyProto, ChecksumTypeProto, DatanodeIdProto,
        ExportedBlockKeysProto, FsyncRequestProto, FsyncResponseProto,
        GetBlockLocationsRequestProto, GetBlockLocationsResponseProto,
        GetServerDefaultsRequestProto, GetServerDefaultsResponseProto, HaServiceStateRequestProto,
        HaServiceStateResponseProto, StorageInfoProto,
    };

    fn rpc(
        method: &str,
        body: &[u8],
        nn: &mut NameNodeProcess,
    ) -> Result<(Vec<u8>, Vec<PendingEdit>), HdfsError> {
        dispatch(method, body, nn, None)
    }

    fn defaults_of(nn: &mut NameNodeProcess) -> FsServerDefaultsProto {
        let (bytes, edits) = rpc(
            "getServerDefaults",
            &GetServerDefaultsRequestProto {}.encode_to_vec(),
            nn,
        )
        .unwrap();
        assert!(edits.is_empty());
        GetServerDefaultsResponseProto::decode(bytes.as_slice())
            .unwrap()
            .server_defaults
    }

    #[test]
    fn get_server_defaults_returns_hadoop_defaults() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.apply_settings(&HdfsSettings::default());
        let defaults = defaults_of(&mut nn);
        assert_eq!(defaults.replication, 3);
        assert_eq!(defaults.block_size, 134_217_728);
        assert_eq!(defaults.bytes_per_checksum, 512);
        assert_eq!(
            defaults.checksum_type,
            Some(ChecksumTypeProto::ChecksumCrc32c as i32)
        );
    }

    #[test]
    fn get_server_defaults_returns_overridden_config() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        let settings = HdfsSettings {
            dfs_replication: 2,
            dfs_blocksize: 64 * 1024 * 1024,
            dfs_bytes_per_checksum: 1024,
            dfs_checksum_type: "CRC32".into(),
            ..HdfsSettings::default()
        };
        nn.apply_settings(&settings);
        let defaults = defaults_of(&mut nn);
        assert_eq!(defaults.replication, 2);
        assert_eq!(defaults.block_size, 64 * 1024 * 1024);
        assert_eq!(defaults.bytes_per_checksum, 1024);
        assert_eq!(
            defaults.checksum_type,
            Some(ChecksumTypeProto::ChecksumCrc32 as i32)
        );

        let settings = HdfsSettings {
            dfs_checksum_type: "NULL".into(),
            ..HdfsSettings::default()
        };
        nn.apply_settings(&settings);
        let defaults = defaults_of(&mut nn);
        assert_eq!(
            defaults.checksum_type,
            Some(ChecksumTypeProto::ChecksumNull as i32)
        );
    }

    #[test]
    fn located_block_corrupt_follows_replica_state() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.register("dn-a");
        nn.heartbeat("dn-a", 1_000_000_000, 0, 1_000_000_000);
        nn.mkdirs("/data", 0o755).unwrap();
        nn.create("/data/f", "client", 1, 0o644, true, 134_217_728)
            .unwrap();
        let (block, _, _) = nn.add_block("/data/f", "client", None, &[]).unwrap();
        nn.received("dn-a", "s1", block.id, 10, block.gen_stamp)
            .unwrap();
        nn.complete("/data/f", "client", Some(10)).unwrap();

        let request = GetBlockLocationsRequestProto {
            src: "/data/f".into(),
            offset: 0,
            length: 10,
        };
        let (bytes, _) = rpc("getBlockLocations", &request.encode_to_vec(), &mut nn).unwrap();
        let located = GetBlockLocationsResponseProto::decode(bytes.as_slice())
            .unwrap()
            .locations
            .unwrap();
        assert!(!located.blocks[0].corrupt);

        nn.received("dn-a", "s1", block.id, 9, block.gen_stamp)
            .unwrap();
        let (bytes, _) = rpc("getBlockLocations", &request.encode_to_vec(), &mut nn).unwrap();
        let located = GetBlockLocationsResponseProto::decode(bytes.as_slice())
            .unwrap()
            .locations
            .unwrap();
        assert!(located.blocks[0].corrupt);
    }

    /// `readable_holders` walks a `BTreeMap`, so UUID order used to pin
    /// `locs[0]` to one or two DataNodes. Equal-distance holders rotate by
    /// block id: distinct blocks spread `locs[0]`, and repeated calls for
    /// the same block keep the same first replica.
    #[test]
    fn get_block_locations_spreads_first_replica_across_datanodes() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        for uuid in ["dn1", "dn2", "dn3", "dn4"] {
            nn.register_addr(uuid, "127.0.0.1", uuid, 9866);
            nn.heartbeat(uuid, 1_000_000_000, 0, 1_000_000_000);
        }
        nn.mkdirs("/spread", 0o755).unwrap();

        let mut ids = Vec::new();
        let mut firsts = std::collections::BTreeSet::new();
        for index in 0..8 {
            let path = format!("/spread/f{index}");
            nn.create(&path, "client", 4, 0o644, true, 1024).unwrap();
            let (block, targets, _) = nn.add_block(&path, "client", None, &[]).unwrap();
            assert_eq!(targets.len(), 4, "{targets:?}");
            for uuid in &targets {
                nn.received(uuid, "s1", block.id, 10, block.gen_stamp)
                    .unwrap();
            }
            nn.complete(&path, "client", Some(10)).unwrap();
            ids.push(block.id);

            let mut first_seen: Option<String> = None;
            for _ in 0..8 {
                let located = locations(&mut nn, &path);
                let located_block = &located.blocks[0];
                assert_eq!(located_block.locs.len(), 4);
                assert_eq!(located_block.storage_i_ds.len(), located_block.locs.len());
                let uuids: Vec<_> = located_block
                    .locs
                    .iter()
                    .map(|loc| loc.id.datanode_uuid.clone())
                    .collect();
                let mut sorted = uuids.clone();
                sorted.sort();
                assert_eq!(sorted, vec!["dn1", "dn2", "dn3", "dn4"]);
                let first = located_block.locs[0].id.datanode_uuid.clone();
                match &first_seen {
                    Some(expected) => assert_eq!(
                        &first, expected,
                        "block {} changed locs[0] between calls",
                        block.id
                    ),
                    None => first_seen = Some(first.clone()),
                }
                firsts.insert(first);
            }
        }
        for pair in ids.windows(2) {
            assert_eq!(pair[1], pair[0] + 1, "block ids {ids:?}");
        }
        assert_eq!(
            firsts,
            ["dn1", "dn2", "dn3", "dn4"]
                .into_iter()
                .map(str::to_string)
                .collect()
        );
    }

    fn active_with_dn() -> NameNodeProcess {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.register("dn-a");
        nn.heartbeat("dn-a", 1_000_000_000, 40, 999_999_960);
        nn
    }

    fn add_block_rpc(
        nn: &mut NameNodeProcess,
        src: &str,
        previous: Option<ExtendedBlockProto>,
    ) -> (LocatedBlockProto, Vec<PendingEdit>) {
        let (bytes, edits) = rpc(
            "addBlock",
            &AddBlockRequestProto {
                src: src.into(),
                client_name: "client".into(),
                previous,
                exclude_nodes: Vec::new(),
                file_id: None,
                favored_nodes: Vec::new(),
                flags: Vec::new(),
            }
            .encode_to_vec(),
            nn,
        )
        .unwrap();
        (
            AddBlockResponseProto::decode(bytes.as_slice())
                .unwrap()
                .block,
            edits,
        )
    }

    fn locations(nn: &mut NameNodeProcess, src: &str) -> LocatedBlocksProto {
        let (bytes, _) = rpc(
            "getBlockLocations",
            &GetBlockLocationsRequestProto {
                src: src.into(),
                offset: 0,
                length: i64::MAX as u64,
            }
            .encode_to_vec(),
            nn,
        )
        .unwrap();
        GetBlockLocationsResponseProto::decode(bytes.as_slice())
            .unwrap()
            .locations
            .unwrap()
    }

    fn assert_committed_blocks(located: &LocatedBlocksProto, lengths: &[u64]) {
        assert_eq!(located.blocks.len(), lengths.len());
        let mut offset = 0u64;
        for (block, length) in located.blocks.iter().zip(lengths) {
            assert_eq!(block.b.num_bytes, Some(*length));
            assert_eq!(block.offset, offset);
            offset = offset.saturating_add(*length);
        }
        assert_eq!(located.file_length, offset);
        assert_eq!(located.file_length, lengths.iter().sum::<u64>());
    }

    #[test]
    fn get_block_locations_exposes_blocks_of_open_files() {
        let mut nn = active_with_dn();
        nn.create("/open", "client", 1, 0o644, true, 1024).unwrap();
        let empty = locations(&mut nn, "/open");
        assert!(empty.blocks.is_empty());
        assert!(empty.under_construction);
        assert!(!empty.is_last_block_complete);
        assert!(empty.last_block.is_none());

        let (first, _) = add_block_rpc(&mut nn, "/open", None);
        let allocated = locations(&mut nn, "/open");
        assert_eq!(allocated.blocks.len(), 1);
        assert_eq!(allocated.blocks[0].locs.len(), 1);
        assert_eq!(allocated.blocks[0].locs[0].id.datanode_uuid, "dn-a");
        assert_eq!(
            allocated.last_block.as_ref().unwrap().b.block_id,
            first.b.block_id
        );

        nn.fsync("/open", "client", 700, 0).unwrap();
        let flushed = locations(&mut nn, "/open");
        assert!(flushed.under_construction);
        assert!(!flushed.is_last_block_complete);
        assert_eq!(flushed.file_length, 0);
        let last = flushed.last_block.unwrap();
        assert_eq!(last.b.num_bytes, Some(700));
        assert_eq!(last.offset, 0);
        assert_eq!(last.storage_i_ds.len(), 1);

        nn.received(
            "dn-a",
            "s1",
            first.b.block_id,
            1024,
            first.b.generation_stamp,
        )
        .unwrap();
        let mut previous = first.b.clone();
        previous.num_bytes = Some(1024);
        let (second, _) = add_block_rpc(&mut nn, "/open", Some(previous));
        nn.update_pipeline(
            "client",
            second.b.block_id,
            second.b.block_id,
            second.b.generation_stamp + 1,
            0,
            &["dn-a".to_string()],
        )
        .unwrap();
        let multi = locations(&mut nn, "/open");
        assert_eq!(multi.file_length, 1024);
        let last = multi.last_block.unwrap();
        assert_eq!(last.offset, 1024);
        assert_eq!(last.b.block_id, second.b.block_id);
        assert_eq!(last.b.generation_stamp, second.b.generation_stamp + 1);
        assert_eq!(last.locs[0].id.datanode_uuid, "dn-a");

        nn.received(
            "dn-a",
            "s1",
            second.b.block_id,
            20,
            second.b.generation_stamp + 1,
        )
        .unwrap();
        assert!(nn.complete("/open", "client", Some(20)).unwrap().0);
        let closed = locations(&mut nn, "/open");
        assert_committed_blocks(&closed, &[1024, 20]);
        assert!(!closed.under_construction);
        assert!(closed.is_last_block_complete);
        assert_eq!(closed.last_block.as_ref(), closed.blocks.last());

        nn.append("/open", "client", "client-machine", false)
            .unwrap();
        let appended = locations(&mut nn, "/open");
        assert!(appended.under_construction);
        assert!(!appended.is_last_block_complete);
        assert_eq!(appended.file_length, 1024);
        assert_eq!(
            appended.last_block.unwrap().locs[0].id.datanode_uuid,
            "dn-a"
        );
    }

    #[test]
    fn snapshot_of_open_file_keeps_its_length_and_pipeline_locations() {
        let mut nn = active_with_dn();
        nn.mkdirs("/data", 0o755).unwrap();
        nn.allow_snapshot("/data").unwrap();
        nn.create("/data/open", "client", 1, 0o644, true, 1024)
            .unwrap();
        add_block_rpc(&mut nn, "/data/open", None);
        nn.fsync("/data/open", "client", 700, 0).unwrap();
        nn.create_snapshot("/data", Some("s1")).unwrap();
        nn.fsync("/data/open", "client", 900, 0).unwrap();

        let saved = locations(&mut nn, "/data/.snapshot/s1/open");
        assert_eq!(saved.file_length, 700);
        assert!(!saved.under_construction);
        assert!(saved.is_last_block_complete);
        assert_eq!(saved.blocks.len(), 1);
        // Hadoop shares BlockInfo between live INodeFile and snapshot diff:
        // file_length stays at the snapshot length (700) while the shared
        // block reports its current num_bytes (900).
        assert_eq!(saved.blocks[0].b.num_bytes, Some(900));
        assert_eq!(saved.blocks[0].locs.len(), 1);
        assert_eq!(saved.blocks[0].locs[0].id.datanode_uuid, "dn-a");

        let live = locations(&mut nn, "/data/open");
        assert!(live.under_construction);
        assert_eq!(live.file_length, 0);
        assert_eq!(live.last_block.unwrap().b.num_bytes, Some(900));
    }

    fn journal(edits: &[PendingEdit], bytes: &mut Vec<u8>, txid: &mut u64) {
        for edit in edits {
            bytes.extend(hdfs_journalnode::encode_edit(edit.code, *txid, &edit.body).unwrap());
            *txid += 1;
        }
    }

    #[test]
    fn renew_lease_rpc_matches_hadoop() {
        let mut standby = NameNodeProcess::new();
        let refused = rpc(
            "renewLease",
            &RenewLeaseRequestProto {
                client_name: "client".into(),
                namespaces: Vec::new(),
            }
            .encode_to_vec(),
            &mut standby,
        )
        .expect_err("standby renewLease");
        assert!(
            matches!(&refused, HdfsError::Remote { class, .. } if class.ends_with("StandbyException")),
            "{refused}"
        );

        let mut nn = active_with_dn();
        nn.mkdirs("/lease", 0o755).unwrap();
        nn.create("/lease/f", "client", 1, 0o644, true, 1024)
            .unwrap();
        let before = nn.lease_last("client").expect("lease granted");
        let (bytes, edits) = rpc(
            "renewLease",
            &RenewLeaseRequestProto {
                client_name: "client".into(),
                namespaces: Vec::new(),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        assert!(edits.is_empty());
        RenewLeaseResponseProto::decode(bytes.as_slice()).unwrap();
        let after = nn.lease_last("client").expect("lease still held");
        assert!(after >= before);

        rpc(
            "renewLease",
            &RenewLeaseRequestProto {
                client_name: "nobody".into(),
                namespaces: Vec::new(),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .expect("unknown holder is a no-op");
        assert_eq!(nn.lease_last("nobody"), None);

        let namespaced = rpc(
            "renewLease",
            &RenewLeaseRequestProto {
                client_name: "client".into(),
                namespaces: vec!["ns1".into()],
            }
            .encode_to_vec(),
            &mut nn,
        )
        .expect_err("namespaces must be empty");
        assert!(
            namespaced
                .to_string()
                .contains("namespaces(ns1) should be null or empty"),
            "{namespaced}"
        );
        assert!(is_namesystem_method("renewLease"));
        assert!(is_namesystem_method("getFsStats"));
        assert!(is_namesystem_method("fsync"));
        assert!(is_namesystem_method("getHAServiceState"));
    }

    #[test]
    fn get_ha_service_state_answers_on_standby_and_active() {
        let mut standby = NameNodeProcess::new();
        let (bytes, edits) = rpc(
            "getHAServiceState",
            &HaServiceStateRequestProto {}.encode_to_vec(),
            &mut standby,
        )
        .unwrap();
        assert!(edits.is_empty());
        let state = HaServiceStateResponseProto::decode(bytes.as_slice()).unwrap();
        assert_eq!(state.state, HaServiceStateProto::Standby as i32);

        let mut nn = active_with_dn();
        let (bytes, edits) = rpc(
            "getHAServiceState",
            &HaServiceStateRequestProto {}.encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        assert!(edits.is_empty());
        let state = HaServiceStateResponseProto::decode(bytes.as_slice()).unwrap();
        assert_eq!(state.state, HaServiceStateProto::Active as i32);

        nn.become_observer();
        let (bytes, _) = rpc(
            "getHAServiceState",
            &HaServiceStateRequestProto {}.encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let state = HaServiceStateResponseProto::decode(bytes.as_slice()).unwrap();
        assert_eq!(state.state, HaServiceStateProto::Observer as i32);
    }

    #[test]
    fn fsync_rpc_persists_last_block_length_and_replays() {
        let mut standby = NameNodeProcess::new();
        let refused = rpc(
            "fsync",
            &FsyncRequestProto {
                src: "/fsync/f".into(),
                client: "client".into(),
                last_block_length: Some(4),
                file_id: Some(0),
            }
            .encode_to_vec(),
            &mut standby,
        )
        .expect_err("standby fsync");
        assert!(
            matches!(&refused, HdfsError::Remote { class, .. } if class.ends_with("StandbyException")),
            "{refused}"
        );

        let mut nn = active_with_dn();
        let mut edits = Vec::new();
        edits.extend(nn.mkdirs("/fsync", 0o755).unwrap());
        edits.extend(
            nn.create("/fsync/f", "client", 1, 0o644, true, 1024)
                .unwrap(),
        );
        let (block, add) = add_block_rpc(&mut nn, "/fsync/f", None);
        edits.extend(add);

        let (bytes, synced) = rpc(
            "fsync",
            &FsyncRequestProto {
                src: "/fsync/f".into(),
                client: "client".into(),
                last_block_length: Some(4),
                file_id: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        FsyncResponseProto::decode(bytes.as_slice()).unwrap();
        assert_eq!(synced.len(), 1);
        assert_eq!(synced[0].code, OP_UPDATE_BLOCKS);
        edits.extend(synced);
        let located = locations(&mut nn, "/fsync/f");
        assert_eq!(located.blocks[0].b.num_bytes, Some(4));
        // Hadoop excludes the length of the last block under construction.
        assert_eq!(located.file_length, 0);
        assert!(located.under_construction);
        let info = nn.get_file_info("/fsync/f").unwrap().unwrap();
        assert!(info.under_construction);

        let (bytes, skipped) = rpc(
            "fsync",
            &FsyncRequestProto {
                src: "/fsync/f".into(),
                client: "client".into(),
                last_block_length: Some(-1),
                file_id: Some(0),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        FsyncResponseProto::decode(bytes.as_slice()).unwrap();
        assert_eq!(skipped.len(), 1);
        edits.extend(skipped);
        assert_eq!(locations(&mut nn, "/fsync/f").file_length, 0);

        let wrong = rpc(
            "fsync",
            &FsyncRequestProto {
                src: "/fsync/f".into(),
                client: "other".into(),
                last_block_length: Some(8),
                file_id: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .expect_err("lease owner");
        assert!(wrong.to_string().contains("lease owner"), "{wrong}");

        let mismatch = rpc(
            "fsync",
            &FsyncRequestProto {
                src: "/fsync/f".into(),
                client: "client".into(),
                last_block_length: Some(8),
                file_id: Some(u64::MAX),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .expect_err("fileId");
        assert!(mismatch.to_string().contains("fileId"), "{mismatch}");

        nn.received("dn-a", "s1", block.b.block_id, 4, block.b.generation_stamp)
            .unwrap();
        nn.complete("/fsync/f", "client", Some(4)).unwrap();
        let closed = rpc(
            "fsync",
            &FsyncRequestProto {
                src: "/fsync/f".into(),
                client: "client".into(),
                last_block_length: Some(4),
                file_id: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .expect_err("closed file");
        assert!(
            closed.to_string().contains("not open for writing"),
            "{closed}"
        );

        let (segment, end_txid) = journal_segment(&edits);
        let replayed = replay_on_standby(segment, end_txid);
        let blocks = replayed.file_blocks("/fsync/f").unwrap();
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].num_bytes, 4);
    }

    #[test]
    fn add_block_commits_previous_lengths_across_replay() {
        let mut nn = active_with_dn();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(-67i32).to_be_bytes());
        bytes.extend_from_slice(&0i32.to_be_bytes());
        let mut txid = 1u64;
        bytes.extend(hdfs_journalnode::encode_marker(
            hdfs_journalnode::SegmentMarker::Start,
            txid,
        ));
        txid += 1;
        journal(&nn.mkdirs("/multi", 0o755).unwrap(), &mut bytes, &mut txid);
        journal(
            &nn.create("/multi/f", "client", 1, 0o644, true, 16).unwrap(),
            &mut bytes,
            &mut txid,
        );

        let (first, edits) = add_block_rpc(&mut nn, "/multi/f", None);
        journal(&edits, &mut bytes, &mut txid);
        nn.received("dn-a", "s1", first.b.block_id, 8, first.b.generation_stamp)
            .unwrap();

        let mut previous = first.b.clone();
        previous.num_bytes = Some(8);
        let (second, edits) = add_block_rpc(&mut nn, "/multi/f", Some(previous));
        journal(&edits, &mut bytes, &mut txid);
        assert_eq!(second.offset, 8);
        nn.received(
            "dn-a",
            "s1",
            second.b.block_id,
            16,
            second.b.generation_stamp,
        )
        .unwrap();

        let mut previous = second.b.clone();
        previous.num_bytes = Some(16);
        let (third, edits) = add_block_rpc(&mut nn, "/multi/f", Some(previous));
        journal(&edits, &mut bytes, &mut txid);
        assert_eq!(third.offset, 24);
        nn.received("dn-a", "s1", third.b.block_id, 24, third.b.generation_stamp)
            .unwrap();

        let open = locations(&mut nn, "/multi/f");
        assert_committed_blocks(&open, &[8, 16, 0]);

        let mut last = third.b.clone();
        last.num_bytes = Some(24);
        let (done, edits) = rpc(
            "complete",
            &CompleteRequestProto {
                src: "/multi/f".into(),
                client_name: "client".into(),
                last: Some(last),
                file_id: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        journal(&edits, &mut bytes, &mut txid);
        assert!(
            CompleteResponseProto::decode(done.as_slice())
                .unwrap()
                .result
        );

        let closed = locations(&mut nn, "/multi/f");
        assert_committed_blocks(&closed, &[8, 16, 24]);

        bytes.extend(hdfs_journalnode::encode_marker(
            hdfs_journalnode::SegmentMarker::End,
            txid,
        ));
        let mut replay = crate::client::ClientNamesystem::new(1);
        replay.replay_segment(&bytes).unwrap();
        let replayed = replay.get_block_locations("/multi/f").unwrap();
        assert_eq!(replayed.len(), 3);
        assert_eq!(replayed[0].len, 8);
        assert_eq!(replayed[0].offset, 0);
        assert_eq!(replayed[1].len, 16);
        assert_eq!(replayed[1].offset, 8);
        assert_eq!(replayed[2].len, 24);
        assert_eq!(replayed[2].offset, 24);
        let info = replay.get_file_info("/multi/f").unwrap().unwrap();
        assert_eq!(info.len, 48);
    }

    const OP_UPDATE_BLOCKS: u8 = 25;

    fn abandon_block_rpc(
        nn: &mut NameNodeProcess,
        src: &str,
        block: &ExtendedBlockProto,
    ) -> Vec<PendingEdit> {
        let (_, edits) = rpc(
            "abandonBlock",
            &AbandonBlockRequestProto {
                b: block.clone(),
                src: src.into(),
                holder: "client".into(),
                file_id: None,
            }
            .encode_to_vec(),
            nn,
        )
        .unwrap();
        edits
    }

    fn journal_segment(edits: &[PendingEdit]) -> (Vec<u8>, u64) {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(-67i32).to_be_bytes());
        bytes.extend_from_slice(&0i32.to_be_bytes());
        let mut txid = 1u64;
        bytes.extend(hdfs_journalnode::encode_marker(
            hdfs_journalnode::SegmentMarker::Start,
            txid,
        ));
        txid += 1;
        journal(edits, &mut bytes, &mut txid);
        bytes.extend(hdfs_journalnode::encode_marker(
            hdfs_journalnode::SegmentMarker::End,
            txid,
        ));
        (bytes, txid)
    }

    fn replay_on_standby(bytes: Vec<u8>, end_txid: u64) -> NameNodeProcess {
        let mut standby = NameNodeProcess::new();
        assert_eq!(standby.role(), ProcessRole::Standby);
        standby
            .apply_remote_tail(&crate::qtail::Tail {
                segments: vec![crate::qtail::SegmentBytes {
                    start: 1,
                    end: end_txid,
                    bytes,
                }],
                limit: end_txid,
            })
            .expect("standby replay");
        standby
    }

    fn assert_update_blocks(edits: &[PendingEdit]) {
        assert_eq!(edits.len(), 1, "abandonBlock edits {edits:?}");
        assert_eq!(edits[0].code, OP_UPDATE_BLOCKS);
    }

    fn block_ids(nn: &NameNodeProcess, path: &str) -> Vec<u64> {
        nn.file_blocks(path)
            .unwrap()
            .into_iter()
            .map(|block| block.id)
            .collect()
    }

    /// Hadoop 3.5.0 `persistBlocks` after abandoning the last of two blocks.
    /// The next `addBlock` names the earlier block as penultimate; Standby
    /// replay must accept that and keep `[b1, b3]`.
    #[test]
    fn abandon_block_logs_update_blocks_so_standby_replays_the_next_add() {
        let mut nn = active_with_dn();
        let mut edits = Vec::new();
        edits.extend(nn.mkdirs("/abandon", 0o755).unwrap());
        edits.extend(
            nn.create("/abandon/f", "client", 1, 0o644, true, 16)
                .unwrap(),
        );

        let (first, add) = add_block_rpc(&mut nn, "/abandon/f", None);
        edits.extend(add);
        let mut previous = first.b.clone();
        previous.num_bytes = Some(0);
        let (second, add) = add_block_rpc(&mut nn, "/abandon/f", Some(previous));
        edits.extend(add);

        let abandoned = abandon_block_rpc(&mut nn, "/abandon/f", &second.b);
        assert_update_blocks(&abandoned);
        edits.extend(abandoned);
        assert_eq!(block_ids(&nn, "/abandon/f"), vec![first.b.block_id]);

        let mut previous = first.b.clone();
        previous.num_bytes = Some(0);
        let (third, add) = add_block_rpc(&mut nn, "/abandon/f", Some(previous));
        edits.extend(add);
        assert_eq!(
            block_ids(&nn, "/abandon/f"),
            vec![first.b.block_id, third.b.block_id]
        );

        let (bytes, end_txid) = journal_segment(&edits);
        let standby = replay_on_standby(bytes, end_txid);
        assert_eq!(
            block_ids(&standby, "/abandon/f"),
            vec![first.b.block_id, third.b.block_id]
        );
    }

    /// Abandoning the only block leaves an empty list. The next `addBlock`
    /// has no penultimate block, and Standby replay must keep `[b2]`.
    #[test]
    fn abandon_single_block_logs_update_blocks_so_standby_replays_the_next_add() {
        let mut nn = active_with_dn();
        let mut edits = Vec::new();
        edits.extend(nn.mkdirs("/abandon1", 0o755).unwrap());
        edits.extend(
            nn.create("/abandon1/f", "client", 1, 0o644, true, 16)
                .unwrap(),
        );

        let (first, add) = add_block_rpc(&mut nn, "/abandon1/f", None);
        edits.extend(add);

        let abandoned = abandon_block_rpc(&mut nn, "/abandon1/f", &first.b);
        assert_update_blocks(&abandoned);
        edits.extend(abandoned);
        assert!(block_ids(&nn, "/abandon1/f").is_empty());

        let (second, add) = add_block_rpc(&mut nn, "/abandon1/f", None);
        edits.extend(add);
        assert_eq!(block_ids(&nn, "/abandon1/f"), vec![second.b.block_id]);

        let (bytes, end_txid) = journal_segment(&edits);
        let standby = replay_on_standby(bytes, end_txid);
        assert_eq!(block_ids(&standby, "/abandon1/f"), vec![second.b.block_id]);
    }

    #[test]
    fn complete_without_last_keeps_committed_length() {
        let mut nn = active_with_dn();
        nn.mkdirs("/keep", 0o755).unwrap();
        nn.create("/keep/f", "client", 1, 0o644, true, 1024)
            .unwrap();
        let (block, _) = add_block_rpc(&mut nn, "/keep/f", None);
        let (early, _) = rpc(
            "complete",
            &CompleteRequestProto {
                src: "/keep/f".into(),
                client_name: "client".into(),
                last: Some(ExtendedBlockProto {
                    pool_id: nn.block_pool().to_string(),
                    block_id: block.b.block_id,
                    generation_stamp: block.b.generation_stamp,
                    num_bytes: Some(10),
                }),
                file_id: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        assert!(
            !CompleteResponseProto::decode(early.as_slice())
                .unwrap()
                .result
        );
        let kept = locations(&mut nn, "/keep/f");
        assert_eq!(kept.blocks[0].b.num_bytes, Some(10));

        let (again, _) = rpc(
            "complete",
            &CompleteRequestProto {
                src: "/keep/f".into(),
                client_name: "client".into(),
                last: None,
                file_id: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        assert!(
            !CompleteResponseProto::decode(again.as_slice())
                .unwrap()
                .result
        );
        let still = locations(&mut nn, "/keep/f");
        assert_eq!(still.blocks[0].b.num_bytes, Some(10));
        assert_eq!(still.file_length, 0);
        assert!(still.under_construction);

        nn.received("dn-a", "s1", block.b.block_id, 10, block.b.generation_stamp)
            .unwrap();
        let (closed, _) = rpc(
            "complete",
            &CompleteRequestProto {
                src: "/keep/f".into(),
                client_name: "client".into(),
                last: None,
                file_id: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        assert!(
            CompleteResponseProto::decode(closed.as_slice())
                .unwrap()
                .result
        );
        let done = locations(&mut nn, "/keep/f");
        assert_committed_blocks(&done, &[10]);
    }

    #[test]
    fn get_file_info_path_is_empty_and_listing_keeps_local_name() {
        let mut nn = active_with_dn();
        nn.mkdirs("/data", 0o755).unwrap();
        nn.create("/data/f", "client", 1, 0o644, true, 1024)
            .unwrap();
        nn.complete("/data/f", "client", Some(0)).unwrap();

        let (bytes, _) = rpc(
            "getFileInfo",
            &GetFileInfoRequestProto {
                src: "/data/f".into(),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let info = GetFileInfoResponseProto::decode(bytes.as_slice())
            .unwrap()
            .fs
            .unwrap();
        assert!(info.path.is_empty(), "{:?}", info.path);

        let (bytes, _) = rpc(
            "getListing",
            &hdfs_proto::vendor::hadoop::hdfs::GetListingRequestProto {
                src: "/data".into(),
                start_after: Vec::new(),
                need_location: false,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let listing =
            hdfs_proto::vendor::hadoop::hdfs::GetListingResponseProto::decode(bytes.as_slice())
                .unwrap()
                .dir_list
                .unwrap();
        assert_eq!(listing.partial_listing.len(), 1);
        assert_eq!(listing.partial_listing[0].path, b"f");
    }

    #[test]
    fn get_fs_stats_reports_live_capacity() {
        let mut nn = active_with_dn();
        let (bytes, edits) = rpc(
            "getFsStats",
            &GetFsStatusRequestProto {}.encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        assert!(edits.is_empty());
        let stats = GetFsStatsResponseProto::decode(bytes.as_slice()).unwrap();
        assert_eq!(stats.capacity, 1_000_000_000);
        assert_eq!(stats.used, 40);
        assert_eq!(stats.remaining, 999_999_960);
        assert_eq!(stats.under_replicated, 0);
        assert_eq!(stats.corrupt_blocks, 0);
        assert_eq!(stats.missing_blocks, 0);
    }

    fn registration_request(uuid: &str, ip_addr: &str, host_name: &str) -> Vec<u8> {
        RegisterDatanodeRequestProto {
            registration: DatanodeRegistrationProto {
                datanode_id: DatanodeIdProto {
                    ip_addr: ip_addr.into(),
                    host_name: host_name.into(),
                    datanode_uuid: uuid.into(),
                    xfer_port: 9866,
                    info_port: 9864,
                    ipc_port: 9867,
                    info_secure_port: Some(0),
                },
                storage_info: StorageInfoProto {
                    layout_version: 0,
                    namespce_id: 0,
                    cluster_id: String::new(),
                    c_time: 0,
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
                software_version: "3.5.0".into(),
            },
        }
        .encode_to_vec()
    }

    #[test]
    fn register_datanode_replaces_unspecified_ip_with_rpc_peer() {
        let mut nn = NameNodeProcess::new();
        dispatch(
            "registerDatanode",
            &registration_request("dn-wild", "0.0.0.0", ""),
            &mut nn,
            Some("192.0.2.77"),
        )
        .unwrap();
        let node = nn.node("dn-wild").expect("registered datanode");
        assert_eq!(node.ip, "192.0.2.77");
        assert_eq!(node.host, "192.0.2.77");

        dispatch(
            "registerDatanode",
            &registration_request("dn-explicit", "10.0.0.8", "dn-a.example"),
            &mut nn,
            Some("192.0.2.77"),
        )
        .unwrap();
        let explicit = nn.node("dn-explicit").expect("explicit datanode");
        assert_eq!(explicit.ip, "10.0.0.8");
        assert_eq!(explicit.host, "dn-a.example");
    }

    fn assert_standby_read(nn: &mut NameNodeProcess, method: &str, body: &[u8]) {
        let refused = rpc(method, body, nn).expect_err(method);
        match refused {
            HdfsError::Remote { class, message } => {
                assert!(class.ends_with("StandbyException"), "{class}");
                assert!(
                    message.contains("Operation category READ is not supported in state standby"),
                    "{message}"
                );
                assert!(message.contains(method), "{message}");
            }
            other => panic!("{method}: {other}"),
        }
    }

    fn read_bodies() -> Vec<(&'static str, Vec<u8>)> {
        vec![
            (
                "getServerDefaults",
                GetServerDefaultsRequestProto {}.encode_to_vec(),
            ),
            (
                "getFileInfo",
                GetFileInfoRequestProto { src: "/".into() }.encode_to_vec(),
            ),
            (
                "getListing",
                hdfs_proto::vendor::hadoop::hdfs::GetListingRequestProto {
                    src: "/".into(),
                    start_after: Vec::new(),
                    need_location: false,
                }
                .encode_to_vec(),
            ),
            (
                "getBlockLocations",
                GetBlockLocationsRequestProto {
                    src: "/".into(),
                    offset: 0,
                    length: 1,
                }
                .encode_to_vec(),
            ),
            ("getFsStats", GetFsStatusRequestProto {}.encode_to_vec()),
            (
                "getContentSummary",
                GetContentSummaryRequestProto { path: "/".into() }.encode_to_vec(),
            ),
            (
                "getQuotaUsage",
                GetQuotaUsageRequestProto { path: "/".into() }.encode_to_vec(),
            ),
            (
                "listCorruptFileBlocks",
                ListCorruptFileBlocksRequestProto {
                    path: "/".into(),
                    cookie: None,
                }
                .encode_to_vec(),
            ),
            (
                "getDatanodeReport",
                hdfs_proto::vendor::hadoop::hdfs::GetDatanodeReportRequestProto { r#type: 1 }
                    .encode_to_vec(),
            ),
        ]
    }

    #[test]
    fn standby_rejects_client_protocol_reads_while_active_and_observer_serve_them() {
        let reads = read_bodies();
        let mut standby = NameNodeProcess::new();
        for (method, body) in &reads {
            assert_standby_read(&mut standby, method, body);
        }
        rpc(
            "versionRequest",
            &hdfs_proto::vendor::hadoop::hdfs::VersionRequestProto {}.encode_to_vec(),
            &mut standby,
        )
        .expect("DatanodeProtocol stays allowed on standby");
        rpc(
            "registerDatanode",
            &registration_request("dn-standby", "10.0.0.9", "dn-standby"),
            &mut standby,
        )
        .expect("registerDatanode stays allowed on standby");

        let mut active = NameNodeProcess::new();
        active.become_active_logged().unwrap();
        for (method, body) in &reads {
            match rpc(method, body, &mut active) {
                Ok(_) => {}
                Err(HdfsError::Remote { class, .. }) if class.ends_with("StandbyException") => {
                    panic!("active {method} threw StandbyException");
                }
                Err(_) => {}
            }
        }

        let mut observer = NameNodeProcess::new();
        observer.become_observer();
        for (method, body) in &reads {
            match rpc(method, body, &mut observer) {
                Ok(_) => {}
                Err(HdfsError::Remote { class, .. }) if class.ends_with("StandbyException") => {
                    panic!("observer {method} threw StandbyException");
                }
                Err(_) => {}
            }
        }
    }

    fn replay_pending_edits(edits: &[PendingEdit]) -> crate::namespace::Namespace {
        let mut ns = crate::namespace::Namespace::new();
        for (idx, edit) in edits.iter().enumerate() {
            let txid = (idx as u64) + 1;
            let _encoded = hdfs_journalnode::encode_edit(edit.code, txid, &edit.body).unwrap();
            crate::edits::apply(&mut ns, edit.code, &edit.body).unwrap();
        }
        ns
    }

    fn create_closed_file(
        nn: &mut NameNodeProcess,
        path: &str,
        client: &str,
        replication: u32,
        block_sizes: &[u64],
        dn_uuid: &str,
        all_edits: &mut Vec<PendingEdit>,
    ) {
        let (_, edits) = rpc(
            "create",
            &CreateRequestProto {
                src: path.into(),
                masked: FsPermissionProto { perm: 0o644 },
                client_name: client.into(),
                create_flag: 1,
                create_parent: true,
                replication,
                block_size: 1024 * 1024,
                crypto_protocol_version: Vec::new(),
                unmasked: None,
                ec_policy_name: None,
                storage_policy: None,
            }
            .encode_to_vec(),
            nn,
        )
        .unwrap();
        all_edits.extend(edits);

        let mut prev: Option<ExtendedBlockProto> = None;
        for &size in block_sizes {
            let (resp, edits) = rpc(
                "addBlock",
                &AddBlockRequestProto {
                    src: path.into(),
                    client_name: client.into(),
                    previous: prev.clone(),
                    exclude_nodes: Vec::new(),
                    file_id: None,
                    favored_nodes: Vec::new(),
                    flags: Vec::new(),
                }
                .encode_to_vec(),
                nn,
            )
            .unwrap();
            all_edits.extend(edits);
            let lb = AddBlockResponseProto::decode(resp.as_slice())
                .unwrap()
                .block;
            nn.received(dn_uuid, "DS-1", lb.b.block_id, size, lb.b.generation_stamp)
                .unwrap();
            let mut completed = lb.b;
            completed.num_bytes = Some(size);
            prev = Some(completed);
        }

        let (resp, edits) = rpc(
            "complete",
            &CompleteRequestProto {
                src: path.into(),
                client_name: client.into(),
                last: prev,
                file_id: None,
            }
            .encode_to_vec(),
            nn,
        )
        .unwrap();
        assert!(
            CompleteResponseProto::decode(resp.as_slice())
                .unwrap()
                .result
        );
        all_edits.extend(edits);
    }

    #[test]
    fn content_summary_corrupt_blocks_and_datanode_report_filtering() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        rpc(
            "registerDatanode",
            &registration_request("dn-1", "10.0.0.1", "dn1"),
            &mut nn,
        )
        .unwrap();
        nn.heartbeat("dn-1", 1_000_001_000, 1_000, 1_000_000_000);

        let mut all_edits = Vec::new();
        create_closed_file(
            &mut nn,
            "/dir/a.bin",
            "c1",
            1,
            &[100, 200],
            "dn-1",
            &mut all_edits,
        );
        create_closed_file(
            &mut nn,
            "/dir/b.bin",
            "c1",
            2,
            &[50],
            "dn-1",
            &mut all_edits,
        );

        // getContentSummary on /dir
        let (bytes, _) = rpc(
            "getContentSummary",
            &GetContentSummaryRequestProto {
                path: "/dir".into(),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let summary = GetContentSummaryResponseProto::decode(bytes.as_slice())
            .unwrap()
            .summary;
        assert_eq!(summary.length, 350);
        assert_eq!(summary.file_count, 2);
        assert_eq!(summary.directory_count, 1);
        assert_eq!(summary.space_consumed, 300 + 100);

        // listCorruptFileBlocks when healthy
        let (bytes, _) = rpc(
            "listCorruptFileBlocks",
            &ListCorruptFileBlocksRequestProto {
                path: "/".into(),
                cookie: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let corrupt = ListCorruptFileBlocksResponseProto::decode(bytes.as_slice())
            .unwrap()
            .corrupt;
        assert!(corrupt.files.is_empty());
        assert_eq!(corrupt.cookie, "0");

        // getDatanodeReport: Live has dn-1 with capacity, Dead is empty
        nn.heartbeat("dn-1", 10_000, 1_000, 9_000);
        let (live_bytes, _) = rpc(
            "getDatanodeReport",
            &hdfs_proto::vendor::hadoop::hdfs::GetDatanodeReportRequestProto {
                r#type: DatanodeReportTypeProto::Live as i32,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let live = hdfs_proto::vendor::hadoop::hdfs::GetDatanodeReportResponseProto::decode(
            live_bytes.as_slice(),
        )
        .unwrap()
        .di;
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].capacity, Some(10_000));
        assert_eq!(live[0].dfs_used, Some(1_000));
        assert_eq!(live[0].remaining, Some(9_000));

        let (dead_bytes, _) = rpc(
            "getDatanodeReport",
            &hdfs_proto::vendor::hadoop::hdfs::GetDatanodeReportRequestProto {
                r#type: DatanodeReportTypeProto::Dead as i32,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let dead = hdfs_proto::vendor::hadoop::hdfs::GetDatanodeReportResponseProto::decode(
            dead_bytes.as_slice(),
        )
        .unwrap()
        .di;
        assert!(dead.is_empty());
    }

    #[test]
    fn set_permission_and_set_owner_update_state_and_replay_edits() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        let mut all_edits = Vec::new();
        let (_, edits) = rpc(
            "mkdirs",
            &MkdirsRequestProto {
                src: "/perm-test".into(),
                masked: FsPermissionProto { perm: 0o755 },
                create_parent: true,
                unmasked: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        all_edits.extend(edits);

        let (_, edits) = rpc(
            "setPermission",
            &SetPermissionRequestProto {
                src: "/perm-test".into(),
                permission: FsPermissionProto { perm: 0o700 },
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        all_edits.extend(edits);

        let (_, edits) = rpc(
            "setOwner",
            &SetOwnerRequestProto {
                src: "/perm-test".into(),
                username: Some("alice".into()),
                groupname: Some("staff".into()),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        all_edits.extend(edits);

        let info = nn.get_file_info("/perm-test").unwrap().unwrap();
        assert_eq!(info.mode, 0o700);
        assert_eq!(info.owner, "alice");
        assert_eq!(info.group, "staff");

        let replayed = replay_pending_edits(&all_edits);
        let id = replayed.lookup("/perm-test").unwrap().unwrap();
        let node = replayed.node(id).unwrap();
        assert_eq!(node.mode, 0o700);
        assert_eq!(node.user, "alice");
        assert_eq!(node.group, "staff");
    }

    #[test]
    fn append_truncate_and_concat_update_state_and_replay_edits() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        rpc(
            "registerDatanode",
            &registration_request("dn-a", "10.0.0.2", "dna"),
            &mut nn,
        )
        .unwrap();
        nn.heartbeat("dn-a", 1_000_000_000, 0, 1_000_000_000);

        let mut all_edits = Vec::new();
        create_closed_file(&mut nn, "/work/t", "c1", 1, &[1024], "dn-a", &mut all_edits);
        create_closed_file(&mut nn, "/work/s1", "c1", 1, &[512], "dn-a", &mut all_edits);
        create_closed_file(&mut nn, "/work/s2", "c1", 1, &[256], "dn-a", &mut all_edits);

        // concat /work/s1, /work/s2 onto /work/t
        let (_, edits) = rpc(
            "concat",
            &ConcatRequestProto {
                trg: "/work/t".into(),
                srcs: vec!["/work/s1".into(), "/work/s2".into()],
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        all_edits.extend(edits);
        assert!(nn.get_file_info("/work/s1").unwrap().is_none());
        assert!(nn.get_file_info("/work/s2").unwrap().is_none());
        assert_eq!(
            nn.get_file_info("/work/t").unwrap().unwrap().len,
            1024 + 512 + 256
        );

        // mid-block truncate opens UC recovery, returns result=false, and completes on commitBlockSynchronization
        let (resp, edits) = rpc(
            "truncate",
            &TruncateRequestProto {
                src: "/work/t".into(),
                new_length: 1200,
                client_name: "c1".into(),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        assert!(
            !TruncateResponseProto::decode(resp.as_slice())
                .unwrap()
                .result
        );
        all_edits.extend(edits);
        // While recovery is pending, a second truncate is rejected with AlreadyBeingCreatedException
        let err = rpc(
            "truncate",
            &TruncateRequestProto {
                src: "/work/t".into(),
                new_length: 1024,
                client_name: "c2".into(),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap_err();
        assert!(
            matches!(err, HdfsError::Remote { ref class, .. } if class.ends_with("AlreadyBeingCreatedException")),
            "{err:?}"
        );
        let recoveries = nn.take_block_recoveries("dn-a");
        assert_eq!(recoveries.len(), 1);
        let rec = &recoveries[0];
        let tb = rec.truncate_block.as_ref().expect("truncate_block set");
        assert_eq!(tb.id, rec.block_id);
        assert_eq!(tb.num_bytes, 1200 - 1024);
        assert_eq!(tb.gen_stamp, rec.new_stamp);
        let sync_edits = nn
            .commit_block_synchronization(
                rec.block_id,
                rec.new_stamp,
                tb.num_bytes,
                true,
                false,
                &["dn-a".to_string()],
                &["DS-a".to_string()],
            )
            .unwrap();
        all_edits.extend(sync_edits);
        assert_eq!(nn.get_file_info("/work/t").unwrap().unwrap().len, 1200);

        // block-boundary truncate drops the last two blocks cleanly
        let (resp, edits) = rpc(
            "truncate",
            &TruncateRequestProto {
                src: "/work/t".into(),
                new_length: 1024,
                client_name: "c1".into(),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        assert!(
            TruncateResponseProto::decode(resp.as_slice())
                .unwrap()
                .result
        );
        all_edits.extend(edits);
        assert_eq!(nn.get_file_info("/work/t").unwrap().unwrap().len, 1024);

        // append reopens /work/t with NEW_BLOCK
        let (resp, edits) = rpc(
            "append",
            &AppendRequestProto {
                src: "/work/t".into(),
                client_name: "c2".into(),
                flag: Some(CreateFlagProto::Append as u32 | CreateFlagProto::NewBlock as u32),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let append_resp = AppendResponseProto::decode(resp.as_slice()).unwrap();
        assert!(append_resp.stat.is_some());
        assert!(append_resp.block.is_some());
        all_edits.extend(edits);
        assert!(
            nn.get_file_info("/work/t")
                .unwrap()
                .unwrap()
                .under_construction
        );

        // Replay all emitted edits into a fresh Namespace and verify parity
        let replayed = replay_pending_edits(&all_edits);
        assert!(replayed.lookup("/work/s1").unwrap().is_none());
        assert!(replayed.lookup("/work/s2").unwrap().is_none());
        let tid = replayed.lookup("/work/t").unwrap().unwrap();
        let tnode = replayed.node(tid).unwrap();
        assert_eq!(tnode.blocks.len(), 1);
        assert_eq!(tnode.blocks[0].num_bytes, 1024);
        assert_eq!(tnode.client_name.as_deref(), Some("c2"));
    }

    #[test]
    fn format_name_dirs_writes_loadable_hadoop_35_storage() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-rs-format-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let report = crate::standby::format_name_dirs(
            std::slice::from_ref(&dir),
            &crate::standby::FormatOptions {
                cluster_id: Some("CID-unit-test".into()),
                force: false,
                non_interactive: true,
            },
        )
        .unwrap();
        assert_eq!(report.cluster_id, "CID-unit-test");
        assert_eq!(report.layout_version, hdfs_journalnode::LAYOUT_VERSION);
        assert!(dir.join("current/VERSION").is_file());
        assert!(dir.join("current/seen_txid").is_file());
        assert!(dir.join("current/fsimage_0000000000000000000").is_file());
        assert!(dir
            .join("current/fsimage_0000000000000000000.md5")
            .is_file());

        // Refuses re-format without force
        let err = crate::standby::format_name_dirs(
            std::slice::from_ref(&dir),
            &crate::standby::FormatOptions {
                cluster_id: None,
                force: false,
                non_interactive: true,
            },
        )
        .unwrap_err();
        assert!(matches!(err, HdfsError::AlreadyExists(_)), "{err:?}");

        // Loads cleanly for serving
        let (_ns, _txid, identity) = crate::standby::load_namespace_for_serve(&dir, &[]).unwrap();
        assert_eq!(identity.cluster_id, "CID-unit-test");
        assert_eq!(identity.layout_version, hdfs_journalnode::LAYOUT_VERSION);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn direct_status_encoding_matches_prost_semantics_and_benchmarks() {
        let mut nn = NameNodeProcess::new();
        nn.become_active(0).unwrap();
        nn.mkdirs("/bench", 0o755).unwrap();
        for w in 0..16 {
            let dir = format!("/bench/w{w}");
            nn.mkdirs(&dir, 0o755).unwrap();
            for i in 0..250 {
                let path = format!("{dir}/seed{i}");
                nn.create(&path, "c", 1, 0o644, true, 1_048_576).unwrap();
                nn.complete(&path, "c", None).unwrap();
            }
        }
        // Verify getFileInfo parity
        let fi_req = GetFileInfoRequestProto {
            src: "/bench/w0/seed42".into(),
        }
        .encode_to_vec();
        let fi_bytes = dispatch_readonly("getFileInfo", &fi_req, &nn, None).unwrap();
        let fi_resp = GetFileInfoResponseProto::decode(fi_bytes.as_slice()).unwrap();
        let fs = fi_resp.fs.expect("file status");
        assert_eq!(
            fs.file_type,
            hdfs_file_status_proto::FileType::IsFile as i32
        );
        assert!(fs.path.is_empty());
        assert!(!fs.owner.is_empty());
        assert!(!fs.group.is_empty());
        assert_eq!(fs.permission.perm, 0o644);
        assert_eq!(fs.block_replication(), 1);
        assert_eq!(fs.blocksize(), 1_048_576);
        assert_eq!(fs.file_id(), 0);
        assert_eq!(fs.children_num(), -1);
        assert_eq!(fs.storage_policy(), 0);

        // Verify getListing parity + start_after pagination
        let li_req = hdfs_proto::vendor::hadoop::hdfs::GetListingRequestProto {
            src: "/bench/w0".into(),
            start_after: Vec::new(),
            need_location: false,
        }
        .encode_to_vec();
        let li_bytes = dispatch_readonly("getListing", &li_req, &nn, None).unwrap();
        let li_resp =
            hdfs_proto::vendor::hadoop::hdfs::GetListingResponseProto::decode(li_bytes.as_slice())
                .unwrap();
        let listing = li_resp.dir_list.expect("dir_list");
        assert_eq!(listing.partial_listing.len(), 250);
        assert_eq!(listing.remaining_entries, 0);
        assert_eq!(listing.partial_listing[0].path, b"seed0");
        assert_eq!(listing.partial_listing[1].path, b"seed1");

        let li_after_req = hdfs_proto::vendor::hadoop::hdfs::GetListingRequestProto {
            src: "/bench/w0".into(),
            start_after: b"seed98".to_vec(),
            need_location: false,
        }
        .encode_to_vec();
        let li_after_bytes = dispatch_readonly("getListing", &li_after_req, &nn, None).unwrap();
        let li_after_resp = hdfs_proto::vendor::hadoop::hdfs::GetListingResponseProto::decode(
            li_after_bytes.as_slice(),
        )
        .unwrap();
        let after_listing = li_after_resp.dir_list.expect("dir_list");
        assert_eq!(after_listing.partial_listing.len(), 1);
        assert_eq!(after_listing.partial_listing[0].path, b"seed99");

        // Micro-timing (printed with --nocapture)
        let t0 = std::time::Instant::now();
        for _ in 0..10_000 {
            let b = dispatch_readonly("getFileInfo", &fi_req, &nn, None).unwrap();
            std::hint::black_box(b);
        }
        let fi_ns = t0.elapsed().as_nanos() / 10_000;

        let t1 = std::time::Instant::now();
        for _ in 0..2_000 {
            let b = dispatch_readonly("getListing", &li_req, &nn, None).unwrap();
            std::hint::black_box(b);
        }
        let li_ns = t1.elapsed().as_nanos() / 2_000;
        eprintln!(
            "MICRO: getFileInfo={} ns ({} B) | getListing(250)={} ns ({} B)",
            fi_ns,
            fi_bytes.len(),
            li_ns,
            li_bytes.len()
        );
    }

    fn topology_scratch(name: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("hdfs-rs-nn-topology-{name}-{nanos}"));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn report_locations(nn: &mut NameNodeProcess) -> Vec<(String, String)> {
        let (bytes, _) = rpc(
            "getDatanodeReport",
            &hdfs_proto::vendor::hadoop::hdfs::GetDatanodeReportRequestProto {
                r#type: DatanodeReportTypeProto::Live as i32,
            }
            .encode_to_vec(),
            nn,
        )
        .unwrap();
        hdfs_proto::vendor::hadoop::hdfs::GetDatanodeReportResponseProto::decode(bytes.as_slice())
            .unwrap()
            .di
            .into_iter()
            .map(|info| (info.id.datanode_uuid, info.location.unwrap_or_default()))
            .collect()
    }

    #[test]
    fn table_mapping_assigns_racks_on_registration_and_report() {
        let dir = topology_scratch("table");
        let table = dir.join("topology.map");
        std::fs::write(&table, "10.0.0.1 /rack1\n10.0.0.2 /rack2\n").unwrap();
        let mut extra = std::collections::BTreeMap::new();
        extra.insert(
            "net.topology.node.switch.mapping.impl".into(),
            "org.apache.hadoop.net.TableMapping".into(),
        );
        extra.insert(
            "net.topology.table.file.name".into(),
            table.to_string_lossy().into_owned(),
        );
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.apply_topology(&extra);
        rpc(
            "registerDatanode",
            &registration_request("dn-1", "10.0.0.1", "dn1"),
            &mut nn,
        )
        .unwrap();
        rpc(
            "registerDatanode",
            &registration_request("dn-2", "10.0.0.2", "dn2"),
            &mut nn,
        )
        .unwrap();
        rpc(
            "registerDatanode",
            &registration_request("dn-3", "10.0.0.9", "dn3"),
            &mut nn,
        )
        .unwrap();
        nn.heartbeat("dn-1", 1_000, 0, 1_000);
        nn.heartbeat("dn-2", 1_000, 0, 1_000);
        nn.heartbeat("dn-3", 1_000, 0, 1_000);
        let mut locations = report_locations(&mut nn);
        locations.sort();
        assert_eq!(
            locations,
            vec![
                ("dn-1".into(), "/rack1".into()),
                ("dn-2".into(), "/rack2".into()),
                ("dn-3".into(), "/default-rack".into()),
            ]
        );
        assert_eq!(nn.rack_count(), 3);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn script_mapping_assigns_racks_and_unconfigured_falls_back() {
        let dir = topology_scratch("script");
        let script = dir.join("rack.sh");
        std::fs::write(
            &script,
            "#!/bin/sh\nfor host in \"$@\"; do\n  case \"$host\" in\n    10.0.1.1) echo /rack-a ;;\n    10.0.1.2) echo /rack-b ;;\n    *) echo /default-rack ;;\n  esac\ndone\n",
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&script).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&script, perms).unwrap();
        }
        let mut extra = std::collections::BTreeMap::new();
        extra.insert(
            "net.topology.script.file.name".into(),
            script.to_string_lossy().into_owned(),
        );
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.apply_topology(&extra);
        rpc(
            "registerDatanode",
            &registration_request("dn-a", "10.0.1.1", "dna"),
            &mut nn,
        )
        .unwrap();
        rpc(
            "registerDatanode",
            &registration_request("dn-b", "10.0.1.2", "dnb"),
            &mut nn,
        )
        .unwrap();
        nn.heartbeat("dn-a", 1_000, 0, 1_000);
        nn.heartbeat("dn-b", 1_000, 0, 1_000);
        let mut locations = report_locations(&mut nn);
        locations.sort();
        assert_eq!(
            locations,
            vec![
                ("dn-a".into(), "/rack-a".into()),
                ("dn-b".into(), "/rack-b".into()),
            ]
        );

        let mut fallback = NameNodeProcess::new();
        fallback.become_active_logged().unwrap();
        rpc(
            "registerDatanode",
            &registration_request("dn-z", "10.0.1.9", "dnz"),
            &mut fallback,
        )
        .unwrap();
        fallback.heartbeat("dn-z", 1_000, 0, 1_000);
        assert_eq!(
            report_locations(&mut fallback),
            vec![("dn-z".into(), "/default-rack".into())]
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn multi_rack_add_block_places_replicas_across_racks() {
        let dir = topology_scratch("place");
        let table = dir.join("topology.map");
        std::fs::write(
            &table,
            "10.0.2.1 /rack1\n10.0.2.2 /rack1\n10.0.2.3 /rack2\n10.0.2.4 /rack2\n",
        )
        .unwrap();
        let mut extra = std::collections::BTreeMap::new();
        extra.insert(
            "net.topology.table.file.name".into(),
            table.to_string_lossy().into_owned(),
        );
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.apply_topology(&extra);
        for (uuid, ip) in [
            ("dn-1", "10.0.2.1"),
            ("dn-2", "10.0.2.2"),
            ("dn-3", "10.0.2.3"),
            ("dn-4", "10.0.2.4"),
        ] {
            rpc(
                "registerDatanode",
                &registration_request(uuid, ip, uuid),
                &mut nn,
            )
            .unwrap();
            nn.heartbeat(uuid, 1_000_000, 0, 1_000_000);
        }
        nn.mkdirs("/racked", 0o755).unwrap();
        nn.create_with_machine("/racked/f", "client", 3, 0o644, true, 1024, "10.0.2.1")
            .unwrap();
        let (_block, chosen, _) = nn.add_block("/racked/f", "client", None, &[]).unwrap();
        assert_eq!(chosen.len(), 3, "{chosen:?}");
        assert_eq!(chosen[0], "dn-1", "writer DataNode holds the first replica");
        let racks: Vec<&str> = chosen.iter().map(|uuid| nn.node_rack(uuid)).collect();
        assert_ne!(racks[0], racks[1]);
        assert_eq!(racks[1], racks[2]);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn single_rack_add_block_falls_back_to_distinct_nodes() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        for uuid in ["dn-a", "dn-b", "dn-c"] {
            nn.register_addr(uuid, "127.0.0.1", uuid, 9866);
            nn.heartbeat(uuid, 1_000_000, 0, 1_000_000);
        }
        nn.mkdirs("/one", 0o755).unwrap();
        nn.create("/one/f", "client", 3, 0o644, true, 1024).unwrap();
        let (_block, targets, _) = nn.add_block("/one/f", "client", None, &[]).unwrap();
        assert_eq!(targets.len(), 3);
        let unique: std::collections::BTreeSet<_> = targets.iter().cloned().collect();
        assert_eq!(unique.len(), 3);
        for uuid in &targets {
            assert_eq!(nn.node_rack(uuid), "/default-rack");
        }
    }

    #[test]
    fn add_block_rpc_honors_exclude_nodes() {
        let nodes = ["dn0", "dn1", "dn2", "dn3"];
        for (index, excluded_uuid) in nodes.iter().enumerate() {
            let mut nn = NameNodeProcess::new();
            nn.become_active_logged().unwrap();
            for uuid in nodes {
                nn.register_addr(uuid, "127.0.0.1", uuid, 9866);
                nn.heartbeat(uuid, 1_000_000, 0, 1_000_000);
            }
            nn.mkdirs("/exclude", 0o755).unwrap();
            for cursor in 0..12 {
                let path = format!("/exclude/f{index}-{cursor}");
                nn.create(&path, "client", 3, 0o644, true, 1024).unwrap();
                let (bytes, _) = rpc(
                    "addBlock",
                    &AddBlockRequestProto {
                        src: path.clone(),
                        client_name: "client".into(),
                        previous: None,
                        exclude_nodes: vec![datanode_with(
                            excluded_uuid,
                            "127.0.0.1",
                            excluded_uuid,
                            9866,
                            "/default-rack",
                        )],
                        file_id: None,
                        favored_nodes: Vec::new(),
                        flags: Vec::new(),
                    }
                    .encode_to_vec(),
                    &mut nn,
                )
                .unwrap();
                let located = AddBlockResponseProto::decode(bytes.as_slice())
                    .unwrap()
                    .block;
                let targets: Vec<_> = located
                    .locs
                    .iter()
                    .map(|loc| loc.id.datanode_uuid.clone())
                    .collect();
                assert_eq!(targets.len(), 3, "{path} targets {targets:?}");
                assert!(
                    !targets.iter().any(|uuid| uuid == excluded_uuid),
                    "cursor {cursor} returned excluded {excluded_uuid}: {targets:?}"
                );
            }
        }

        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        for uuid in nodes {
            nn.register_addr(uuid, "127.0.0.1", uuid, 9866);
            nn.heartbeat(uuid, 1_000_000, 0, 1_000_000);
        }
        nn.mkdirs("/remain", 0o755).unwrap();
        nn.create("/remain/f", "client", 3, 0o644, true, 1024)
            .unwrap();
        let (bytes, _) = rpc(
            "addBlock",
            &AddBlockRequestProto {
                src: "/remain/f".into(),
                client_name: "client".into(),
                previous: None,
                exclude_nodes: vec![
                    datanode_with("dn0", "127.0.0.1", "dn0", 9866, "/default-rack"),
                    datanode_with("dn1", "127.0.0.1", "dn1", 9866, "/default-rack"),
                ],
                file_id: None,
                favored_nodes: Vec::new(),
                flags: Vec::new(),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let located = AddBlockResponseProto::decode(bytes.as_slice())
            .unwrap()
            .block;
        let targets: Vec<_> = located
            .locs
            .iter()
            .map(|loc| loc.id.datanode_uuid.clone())
            .collect();
        assert_eq!(targets.len(), 2, "{targets:?}");
        assert!(!targets.iter().any(|uuid| uuid == "dn0" || uuid == "dn1"));
    }

    #[test]
    fn get_block_locations_sorts_by_reader_distance() {
        let dir = topology_scratch("locality");
        let table = dir.join("topology.map");
        std::fs::write(
            &table,
            "10.0.3.1 /rack1\n10.0.3.2 /rack1\n10.0.3.3 /rack2\n",
        )
        .unwrap();
        let mut extra = std::collections::BTreeMap::new();
        extra.insert(
            "net.topology.table.file.name".into(),
            table.to_string_lossy().into_owned(),
        );
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.apply_topology(&extra);
        for (uuid, ip) in [
            ("dn-a", "10.0.3.1"),
            ("dn-b", "10.0.3.2"),
            ("dn-c", "10.0.3.3"),
        ] {
            rpc(
                "registerDatanode",
                &registration_request(uuid, ip, uuid),
                &mut nn,
            )
            .unwrap();
            nn.heartbeat(uuid, 1_000_000, 0, 1_000_000);
        }
        nn.mkdirs("/read", 0o755).unwrap();
        nn.create("/read/f", "client", 3, 0o644, true, 1024)
            .unwrap();
        let (block, targets, _) = nn.add_block("/read/f", "client", None, &[]).unwrap();
        for uuid in &targets {
            nn.received(uuid, "s1", block.id, 8, block.gen_stamp)
                .unwrap();
        }
        nn.complete("/read/f", "client", Some(8)).unwrap();
        let (bytes, _) = dispatch(
            "getBlockLocations",
            &GetBlockLocationsRequestProto {
                src: "/read/f".into(),
                offset: 0,
                length: i64::MAX as u64,
            }
            .encode_to_vec(),
            &mut nn,
            Some("10.0.3.1"),
        )
        .unwrap();
        let located = GetBlockLocationsResponseProto::decode(bytes.as_slice())
            .unwrap()
            .locations
            .unwrap();
        let order: Vec<String> = located.blocks[0]
            .locs
            .iter()
            .map(|loc| loc.id.datanode_uuid.clone())
            .collect();
        assert_eq!(order[0], "dn-a", "{order:?}");
        assert_eq!(nn.node_rack(&order[1]), "/rack1", "{order:?}");
        assert_eq!(nn.node_rack(&order[2]), "/rack2", "{order:?}");
        for loc in &located.blocks[0].locs {
            assert_eq!(
                loc.location.as_deref(),
                Some(nn.node_rack(&loc.id.datanode_uuid))
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    fn quota_rpc(
        nn: &mut NameNodeProcess,
        path: &str,
        ns_quota: u64,
        ss_quota: u64,
    ) -> Vec<PendingEdit> {
        let (_, edits) = rpc(
            "setQuota",
            &SetQuotaRequestProto {
                path: path.into(),
                namespace_quota: ns_quota,
                storagespace_quota: ss_quota,
                storage_type: None,
            }
            .encode_to_vec(),
            nn,
        )
        .unwrap();
        edits
    }

    fn usage_of(nn: &mut NameNodeProcess, path: &str) -> QuotaUsageProto {
        let (bytes, edits) = rpc(
            "getQuotaUsage",
            &GetQuotaUsageRequestProto { path: path.into() }.encode_to_vec(),
            nn,
        )
        .unwrap();
        assert!(edits.is_empty());
        GetQuotaUsageResponseProto::decode(bytes.as_slice())
            .unwrap()
            .usage
    }

    #[test]
    fn set_quota_and_get_quota_usage_round_trip_and_replay() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        let mkdir_edits = nn.mkdirs("/q", 0o755).unwrap();
        let edits = quota_rpc(&mut nn, "/q", 3, 1_000);
        assert_eq!(edits.len(), 1);
        assert_eq!(edits[0].code, 14);
        let usage = usage_of(&mut nn, "/q");
        assert_eq!(usage.quota, 3);
        assert_eq!(usage.space_quota, 1_000);
        assert_eq!(usage.file_and_directory_count, 1);

        let mut standby_ns = crate::namespace::Namespace::new();
        for edit in mkdir_edits.iter().chain(edits.iter()) {
            crate::edits::apply(&mut standby_ns, edit.code, &edit.body).unwrap();
        }
        let replayed_dir = standby_ns
            .node(standby_ns.lookup("/q").unwrap().unwrap())
            .unwrap();
        assert_eq!(replayed_dir.ns_quota, 3);
        assert_eq!(replayed_dir.ds_quota, 1_000);

        let cleared = quota_rpc(&mut nn, "/q", u64::MAX, i64::MAX as u64);
        assert_eq!(cleared.len(), 1);
        crate::edits::apply(&mut standby_ns, cleared[0].code, &cleared[0].body).unwrap();
        let cleared_dir = standby_ns
            .node(standby_ns.lookup("/q").unwrap().unwrap())
            .unwrap();
        assert_eq!(cleared_dir.ns_quota, -1);
        assert_eq!(cleared_dir.ds_quota, 1_000);
        let after = usage_of(&mut nn, "/q");
        assert_eq!(after.quota, u64::MAX);
        assert!(is_namesystem_method("setQuota"));
        assert!(is_readonly_method("getQuotaUsage"));
    }

    #[test]
    fn namespace_and_space_quotas_are_enforced_on_mutating_ops() {
        let mut nn = active_with_dn();
        nn.mkdirs("/quota", 0o755).unwrap();
        quota_rpc(&mut nn, "/quota", 2, i64::MAX as u64);
        nn.mkdirs("/quota/a", 0o755).unwrap();
        let ns_err = nn.mkdirs("/quota/b", 0o755).unwrap_err();
        match ns_err {
            HdfsError::Remote { class, message } => {
                assert!(class.ends_with("NSQuotaExceededException"), "{class}");
                assert!(message.contains("/quota"), "{message}");
            }
            other => panic!("{other}"),
        }
        nn.delete("/quota/a", true).unwrap();
        nn.create("/quota/f", "client", 1, 0o644, true, 16).unwrap();
        quota_rpc(&mut nn, "/quota", i64::MAX as u64, 8);
        let block_err = nn.add_block("/quota/f", "client", None, &[]).unwrap_err();
        match block_err {
            HdfsError::Remote { class, message } => {
                assert!(class.ends_with("DSQuotaExceededException"), "{class}");
                assert!(message.contains("/quota"), "{message}");
            }
            other => panic!("{other}"),
        }

        let mut nested = active_with_dn();
        nested.mkdirs("/outer/inner", 0o755).unwrap();
        quota_rpc(&mut nested, "/outer", 4, i64::MAX as u64);
        quota_rpc(&mut nested, "/outer/inner", 2, i64::MAX as u64);
        nested.mkdirs("/outer/inner/x", 0o755).unwrap();
        let nested_err = nested.mkdirs("/outer/inner/y", 0o755).unwrap_err();
        assert!(
            matches!(nested_err, HdfsError::Remote { ref class, .. } if class.ends_with("NSQuotaExceededException")),
            "{nested_err}"
        );
        nested.mkdirs("/outer/z", 0o755).unwrap();
        let outer_err = nested
            .create("/outer/w", "client", 1, 0o644, true, 16)
            .unwrap_err();
        assert!(
            matches!(outer_err, HdfsError::Remote { ref class, .. } if class.ends_with("NSQuotaExceededException")),
            "{outer_err}"
        );

        let mut moving = active_with_dn();
        moving.mkdirs("/src", 0o755).unwrap();
        moving.mkdirs("/dst", 0o755).unwrap();
        moving
            .create("/src/f", "client", 1, 0o644, true, 16)
            .unwrap();
        quota_rpc(&mut moving, "/dst", 1, i64::MAX as u64);
        let rename_err = moving.rename("/src/f", "/dst/f", false, true).unwrap_err();
        assert!(
            matches!(rename_err, HdfsError::Remote { ref class, .. } if class.ends_with("NSQuotaExceededException")),
            "{rename_err}"
        );
        moving.delete("/src/f", false).unwrap();
        assert!(usage_of(&mut moving, "/src").file_and_directory_count >= 1);

        let mut repl = active_with_dn();
        repl.mkdirs("/r", 0o755).unwrap();
        repl.create("/r/f", "client", 1, 0o644, true, 16).unwrap();
        let (block, _, _) = repl.add_block("/r/f", "client", None, &[]).unwrap();
        repl.received("dn-a", "s1", block.id, 8, block.gen_stamp)
            .unwrap();
        repl.complete("/r/f", "client", Some(8)).unwrap();
        quota_rpc(&mut repl, "/r", i64::MAX as u64, 16);
        let usage = usage_of(&mut repl, "/r");
        assert_eq!(usage.space_consumed, 8);
        let repl_err = repl.set_replication("/r/f", 3).unwrap_err();
        assert!(
            matches!(repl_err, HdfsError::Remote { ref class, .. } if class.ends_with("DSQuotaExceededException")),
            "{repl_err}"
        );
        repl.truncate("/r/f", 0, "client", "127.0.0.1").unwrap();
        assert_eq!(usage_of(&mut repl, "/r").space_consumed, 0);

        let mut appending = active_with_dn();
        appending.mkdirs("/a", 0o755).unwrap();
        appending
            .create("/a/f", "client", 1, 0o644, true, 16)
            .unwrap();
        let (block, _, _) = appending.add_block("/a/f", "client", None, &[]).unwrap();
        appending
            .received("dn-a", "s1", block.id, 16, block.gen_stamp)
            .unwrap();
        appending.complete("/a/f", "client", Some(16)).unwrap();
        quota_rpc(&mut appending, "/a", i64::MAX as u64, 16);
        let append_err = appending
            .append("/a/f", "client", "127.0.0.1", false)
            .unwrap_err();
        assert!(
            matches!(append_err, HdfsError::Remote { ref class, .. } if class.ends_with("DSQuotaExceededException")),
            "{append_err}"
        );
    }

    #[test]
    fn get_blocks_returns_locations_up_to_the_requested_size() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.register_addr("dn-a", "127.0.0.1", "dn-a", 9866);
        nn.heartbeat("dn-a", 1_000_000, 100, 999_900);
        nn.mkdirs("/data", 0o755).unwrap();
        nn.create("/data/f", "client", 1, 0o644, true, 1024)
            .unwrap();
        let (block, _, _) = nn.add_block("/data/f", "client", None, &[]).unwrap();
        nn.received("dn-a", "s1", block.id, 64, block.gen_stamp)
            .unwrap();
        nn.complete("/data/f", "client", Some(64)).unwrap();

        let bytes = dispatch_readonly(
            "getBlocks",
            &hdfs_proto::vendor::hadoop::hdfs::namenode::GetBlocksRequestProto {
                datanode: DatanodeIdProto {
                    ip_addr: "127.0.0.1".into(),
                    host_name: "dn-a".into(),
                    datanode_uuid: "dn-a".into(),
                    xfer_port: 9866,
                    info_port: 9864,
                    ipc_port: 9867,
                    info_secure_port: None,
                },
                size: 1024,
                min_block_size: Some(0),
                time_interval: Some(0),
                storage_type: None,
            }
            .encode_to_vec(),
            &nn,
            None,
        )
        .unwrap();
        let response = hdfs_proto::vendor::hadoop::hdfs::namenode::GetBlocksResponseProto::decode(
            bytes.as_slice(),
        )
        .unwrap();
        assert_eq!(response.blocks.blocks.len(), 1);
        assert_eq!(response.blocks.blocks[0].block.block_id, block.id);
        assert_eq!(
            response.blocks.blocks[0].datanode_uuids,
            vec!["dn-a".to_string()]
        );
        assert!(is_readonly_method("getBlocks"));
        assert!(!is_readonly_method("getBlockKeys"));
    }

    #[test]
    fn set_balancer_bandwidth_is_queued_on_the_next_heartbeat() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        rpc(
            "registerDatanode",
            &registration_request("dn-a", "127.0.0.1", "dn-a"),
            &mut nn,
        )
        .unwrap();
        rpc(
            "setBalancerBandwidth",
            &hdfs_proto::vendor::hadoop::hdfs::SetBalancerBandwidthRequestProto { bandwidth: 4096 }
                .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let heartbeat = hdfs_proto::vendor::hadoop::hdfs::datanode::HeartbeatRequestProto {
            registration: hdfs_proto::vendor::hadoop::hdfs::datanode::DatanodeRegistrationProto {
                datanode_id: DatanodeIdProto {
                    ip_addr: "127.0.0.1".into(),
                    host_name: "dn-a".into(),
                    datanode_uuid: "dn-a".into(),
                    xfer_port: 9866,
                    info_port: 9864,
                    ipc_port: 9867,
                    info_secure_port: Some(0),
                },
                storage_info: StorageInfoProto {
                    layout_version: 0,
                    namespce_id: 0,
                    cluster_id: String::new(),
                    c_time: 0,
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
                software_version: "3.5.0".into(),
            },
            reports: vec![hdfs_proto::vendor::hadoop::hdfs::StorageReportProto {
                #[allow(deprecated)]
                storage_uuid: "s1".into(),
                failed: Some(false),
                capacity: Some(1_000_000),
                dfs_used: Some(0),
                remaining: Some(1_000_000),
                block_pool_used: Some(0),
                storage: None,
                non_dfs_used: None,
                mount: None,
            }],
            xmits_in_progress: Some(0),
            xceiver_count: Some(0),
            failed_volumes: Some(0),
            cache_capacity: Some(0),
            cache_used: Some(0),
            volume_failure_summary: None,
            request_full_block_report_lease: Some(false),
            slow_peers: Vec::new(),
            slow_disks: Vec::new(),
        };
        let (bytes, _) = rpc("sendHeartbeat", &heartbeat.encode_to_vec(), &mut nn).unwrap();
        let response = hdfs_proto::vendor::hadoop::hdfs::datanode::HeartbeatResponseProto::decode(
            bytes.as_slice(),
        )
        .unwrap();
        let cmd = response
            .cmds
            .iter()
            .find(|cmd| {
                cmd.cmd_type
                    == hdfs_proto::vendor::hadoop::hdfs::datanode::datanode_command_proto::Type::BalancerBandwidthCommand
                        as i32
            })
            .expect("bandwidth command");
        assert_eq!(cmd.balancer_cmd.as_ref().unwrap().bandwidth, 4096);
        let (bytes, _) = rpc("sendHeartbeat", &heartbeat.encode_to_vec(), &mut nn).unwrap();
        let response = hdfs_proto::vendor::hadoop::hdfs::datanode::HeartbeatResponseProto::decode(
            bytes.as_slice(),
        )
        .unwrap();
        assert!(response.cmds.iter().all(|cmd| cmd.balancer_cmd.is_none()));
        assert!(is_namesystem_method("setBalancerBandwidth"));
    }

    #[test]
    fn get_block_keys_and_data_encryption_key_follow_pqe_policy() {
        let _policy = crate::block_tokens::lock_policy_tests();
        crate::block_tokens::install_policy(crate::block_tokens::TokenPolicy::default());
        let mut nn = active_with_dn();
        let (bytes, _) = rpc(
            "getBlockKeys",
            &hdfs_proto::vendor::hadoop::hdfs::namenode::GetBlockKeysRequestProto {}
                .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let keys = hdfs_proto::vendor::hadoop::hdfs::namenode::GetBlockKeysResponseProto::decode(
            bytes.as_slice(),
        )
        .unwrap()
        .keys
        .unwrap();
        assert!(!keys.is_block_token_enabled);

        let (bytes, _) = rpc(
            "getDataEncryptionKey",
            &hdfs_proto::vendor::hadoop::hdfs::GetDataEncryptionKeyRequestProto {}.encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let dek = hdfs_proto::vendor::hadoop::hdfs::GetDataEncryptionKeyResponseProto::decode(
            bytes.as_slice(),
        )
        .unwrap();
        assert!(dek.data_encryption_key.is_none());

        crate::block_tokens::install_policy(crate::block_tokens::TokenPolicy {
            tokens_enabled: true,
            encrypt: true,
            cipher: "AES-256-GCM".into(),
            key_update_interval_ms: 600_000,
            token_lifetime_ms: 600_000,
            identity: None,
        });
        let (bytes, _) = rpc(
            "getBlockKeys",
            &hdfs_proto::vendor::hadoop::hdfs::namenode::GetBlockKeysRequestProto {}
                .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let keys = hdfs_proto::vendor::hadoop::hdfs::namenode::GetBlockKeysResponseProto::decode(
            bytes.as_slice(),
        )
        .unwrap()
        .keys
        .unwrap();
        assert!(keys.is_block_token_enabled);
        assert!(keys.current_key.key_bytes.as_ref().unwrap().len() >= 64);

        let (bytes, _) = rpc(
            "getDataEncryptionKey",
            &hdfs_proto::vendor::hadoop::hdfs::GetDataEncryptionKeyRequestProto {}.encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let dek = hdfs_proto::vendor::hadoop::hdfs::GetDataEncryptionKeyResponseProto::decode(
            bytes.as_slice(),
        )
        .unwrap()
        .data_encryption_key
        .unwrap();
        assert_eq!(dek.encryption_algorithm.as_deref(), Some("AES-256-GCM"));
        assert_eq!(dek.encryption_key.len(), 32);

        let (reg, _) = rpc(
            "registerDatanode",
            &registration_request("dn-keys", "127.0.0.1", "localhost"),
            &mut nn,
        )
        .unwrap();
        let registered = RegisterDatanodeResponseProto::decode(reg.as_slice()).unwrap();
        assert!(registered.registration.keys.is_block_token_enabled);
        crate::block_tokens::install_policy(crate::block_tokens::TokenPolicy::default());
    }

    #[test]
    fn report_bad_blocks_rereplicates_invalidates_and_updates_corrupt_listing() {
        use crate::blockmap::DatanodeCommand;

        let mut process = NameNodeProcess::new();
        process.become_active_logged().unwrap();
        for (uuid, ip) in [
            ("dn-1", "10.0.0.1"),
            ("dn-2", "10.0.0.2"),
            ("dn-3", "10.0.0.3"),
        ] {
            process.register_addr(uuid, ip, uuid, 50010);
            process.heartbeat(uuid, 10_000, 0, 10_000);
        }
        let _ = process
            .create("/corrupt-test.bin", "hdfs", 2, 0o644, false, 1024)
            .unwrap();
        let (block, _, _) = process
            .add_block("/corrupt-test.bin", "hdfs", None, &[])
            .unwrap();
        let (bid, stamp) = (block.id, block.gen_stamp);
        for uuid in ["dn-1", "dn-2"] {
            process
                .full_report(uuid, &format!("stor-{uuid}"), &[(bid, 64, stamp)])
                .unwrap();
        }
        process
            .complete("/corrupt-test.bin", "hdfs", Some(64))
            .unwrap();
        assert_eq!(process.block_health().corrupt_blocks, 0);

        // Client/DataNode reports dn-1's replica as bad via reportBadBlocks RPC.
        let bad_req = hdfs_proto::vendor::hadoop::hdfs::ReportBadBlocksRequestProto {
            blocks: vec![LocatedBlockProto {
                b: ExtendedBlockProto {
                    pool_id: "BP-TEST".into(),
                    block_id: bid,
                    generation_stamp: stamp,
                    num_bytes: Some(64),
                },
                offset: 0,
                locs: vec![datanode_with(
                    "dn-1",
                    "10.0.0.1",
                    "dn-1",
                    50010,
                    "/default-rack",
                )],
                corrupt: true,
                block_token: hdfs_proto::vendor::hadoop::common::TokenProto {
                    identifier: Vec::new(),
                    password: Vec::new(),
                    kind: String::new(),
                    service: String::new(),
                },
                is_cached: Vec::new(),
                storage_types: Vec::new(),
                storage_i_ds: Vec::new(),
                block_indices: None,
                block_tokens: Vec::new(),
            }],
        }
        .encode_to_vec();
        let (resp, _) = dispatch("reportBadBlocks", &bad_req, &mut process, None).unwrap();
        let _ =
            hdfs_proto::vendor::hadoop::hdfs::ReportBadBlocksResponseProto::decode(resp.as_slice())
                .unwrap();

        assert!(process.replica_corrupt(bid, "dn-1"));
        assert!(!process.block_corrupt(bid), "dn-2 still has a good copy");
        assert_eq!(process.block_health().corrupt_blocks, 1);
        assert_eq!(process.block_health().pending_replication_blocks, 1);
        assert_eq!(process.block_health().scheduled_replication_blocks, 1);

        // dn-2 should have a Transfer command to copy the block to dn-3.
        let cmds_2 = process.take_datanode_commands("dn-2");
        assert!(
            cmds_2.iter().any(|c| matches!(c, DatanodeCommand::Transfer { block, target } if *block == bid && target == "dn-3")),
            "expected re-replication transfer to dn-3, got {cmds_2:?}"
        );

        // Once dn-3 reports the new copy, dn-1's corrupt replica is dropped and invalidated!
        process
            .full_report("dn-3", "stor-dn-3", &[(bid, 64, stamp)])
            .unwrap();
        assert!(!process.replica_corrupt(bid, "dn-1"));
        assert_eq!(process.block_health().corrupt_blocks, 0);
        let cmds_1 = process.take_datanode_commands("dn-1");
        assert!(
            cmds_1
                .iter()
                .any(|c| matches!(c, DatanodeCommand::Invalidate { block, .. } if *block == bid)),
            "expected DNA_INVALIDATE for corrupt replica on dn-1, got {cmds_1:?}"
        );

        // Now report BOTH dn-2 and dn-3 corrupt -> whole block is corrupt and appears in listCorruptFileBlocks & fsck.
        let bad_all = hdfs_proto::vendor::hadoop::hdfs::ReportBadBlocksRequestProto {
            blocks: vec![LocatedBlockProto {
                b: ExtendedBlockProto {
                    pool_id: "BP-TEST".into(),
                    block_id: bid,
                    generation_stamp: stamp,
                    num_bytes: Some(64),
                },
                offset: 0,
                locs: vec![
                    datanode_with("dn-2", "10.0.0.2", "dn-2", 50010, "/default-rack"),
                    datanode_with("dn-3", "10.0.0.3", "dn-3", 50010, "/default-rack"),
                ],
                corrupt: true,
                block_token: hdfs_proto::vendor::hadoop::common::TokenProto {
                    identifier: Vec::new(),
                    password: Vec::new(),
                    kind: String::new(),
                    service: String::new(),
                },
                is_cached: Vec::new(),
                storage_types: Vec::new(),
                storage_i_ds: Vec::new(),
                block_indices: None,
                block_tokens: Vec::new(),
            }],
        }
        .encode_to_vec();
        // Reporting a stale generation stamp must be ignored (not mark dn-2 corrupt).
        let stale_req = hdfs_proto::vendor::hadoop::hdfs::ReportBadBlocksRequestProto {
            blocks: vec![LocatedBlockProto {
                b: ExtendedBlockProto {
                    pool_id: process.block_pool().into(),
                    block_id: bid,
                    generation_stamp: stamp.saturating_sub(1).max(1),
                    num_bytes: Some(64),
                },
                offset: 0,
                locs: vec![datanode_with(
                    "dn-2",
                    "10.0.0.2",
                    "dn-2",
                    50010,
                    "/default-rack",
                )],
                corrupt: true,
                block_token: hdfs_proto::vendor::hadoop::common::TokenProto {
                    identifier: Vec::new(),
                    password: Vec::new(),
                    kind: String::new(),
                    service: String::new(),
                },
                is_cached: Vec::new(),
                storage_types: Vec::new(),
                storage_i_ds: Vec::new(),
                block_indices: None,
                block_tokens: Vec::new(),
            }],
        }
        .encode_to_vec();
        dispatch("reportBadBlocks", &stale_req, &mut process, None).unwrap();
        assert!(
            !process.replica_corrupt(bid, "dn-2"),
            "stale generation stamp must not mark replica corrupt"
        );

        dispatch("reportBadBlocks", &bad_all, &mut process, None).unwrap();
        assert!(process.block_corrupt(bid));
        // When all replicas are corrupt (0 good live replicas), Hadoop keeps them and queues NO invalidation.
        let inv_2 = process.take_datanode_commands("dn-2");
        let inv_3 = process.take_datanode_commands("dn-3");
        assert!(
            !inv_2
                .iter()
                .any(|c| matches!(c, DatanodeCommand::Invalidate { block, .. } if *block == bid)),
            "must not invalidate corrupt replica when no good copy exists: {inv_2:?}"
        );
        assert!(
            !inv_3
                .iter()
                .any(|c| matches!(c, DatanodeCommand::Invalidate { block, .. } if *block == bid)),
            "must not invalidate corrupt replica when no good copy exists: {inv_3:?}"
        );
        let (files, _) = process.list_corrupt_file_blocks("/", None).unwrap();
        assert_eq!(files, vec!["/corrupt-test.bin".to_string()]);
        let fsck_q = crate::fsck::FsckQuery::parse("path=/&listcorruptfileblocks=1");
        let (fsck_out, _) = crate::fsck::run(&mut process, &fsck_q);
        assert!(fsck_out.contains("/corrupt-test.bin"), "{fsck_out}");
    }

    #[test]
    fn error_report_rpc_handles_fatal_disk_error() {
        let mut process = NameNodeProcess::new();
        process.become_active_logged().unwrap();
        process.register_addr("dn-err", "10.0.0.9", "dn-err", 50010);
        process.heartbeat("dn-err", 10_000, 0, 10_000);
        assert!(process.node_alive("dn-err"));

        let req = hdfs_proto::vendor::hadoop::hdfs::datanode::ErrorReportRequestProto {
            registartion: hdfs_proto::vendor::hadoop::hdfs::datanode::DatanodeRegistrationProto {
                datanode_id: DatanodeIdProto {
                    ip_addr: "10.0.0.9".into(),
                    host_name: "dn-err".into(),
                    datanode_uuid: "dn-err".into(),
                    xfer_port: 50010,
                    info_port: 9864,
                    ipc_port: 9867,
                    info_secure_port: None,
                },
                storage_info: hdfs_proto::vendor::hadoop::hdfs::StorageInfoProto {
                    layout_version: 0,
                    namespce_id: 1,
                    cluster_id: "CID".into(),
                    c_time: 0,
                },
                keys: hdfs_proto::vendor::hadoop::hdfs::ExportedBlockKeysProto {
                    is_block_token_enabled: false,
                    key_update_interval: 0,
                    token_life_time: 0,
                    current_key: hdfs_proto::vendor::hadoop::hdfs::BlockKeyProto {
                        key_id: 0,
                        expiry_date: 0,
                        key_bytes: None,
                    },
                    all_keys: Vec::new(),
                },
                software_version: "3.5.0".into(),
            },
            error_code: 3, // FATAL_DISK_ERROR
            msg: "all volumes failed".into(),
        }
        .encode_to_vec();
        let (resp, _) = dispatch("errorReport", &req, &mut process, None).unwrap();
        let _ = hdfs_proto::vendor::hadoop::hdfs::datanode::ErrorReportResponseProto::decode(
            resp.as_slice(),
        )
        .unwrap();
        assert!(!process.node_alive("dn-err"));
    }

    #[test]
    fn namenode_reconfiguration_rpcs_work() {
        let mut nn = active_with_dn();
        let props_bytes = dispatch_readonly(
            "listReconfigurableProperties",
            &hdfs_proto::vendor::hadoop::hdfs::ListReconfigurablePropertiesRequestProto {}
                .encode_to_vec(),
            &nn,
            None,
        )
        .unwrap();
        let props =
            hdfs_proto::vendor::hadoop::hdfs::ListReconfigurablePropertiesResponseProto::decode(
                props_bytes.as_slice(),
            )
            .unwrap();
        assert!(props
            .name
            .iter()
            .any(|p| p == "dfs.namenode.heartbeat.recheck-interval"));

        rpc(
            "startReconfiguration",
            &hdfs_proto::vendor::hadoop::hdfs::StartReconfigurationRequestProto {}.encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let status_bytes = dispatch_readonly(
            "getReconfigurationStatus",
            &hdfs_proto::vendor::hadoop::hdfs::GetReconfigurationStatusRequestProto {}
                .encode_to_vec(),
            &nn,
            None,
        )
        .unwrap();
        let status =
            hdfs_proto::vendor::hadoop::hdfs::GetReconfigurationStatusResponseProto::decode(
                status_bytes.as_slice(),
            )
            .unwrap();
        assert!(status.start_time > 0);
        assert!(status.end_time.is_some());
    }

    #[test]
    fn namenode_runtime_refresh_rpcs_work_on_standby_and_active() {
        let mut nn = NameNodeProcess::new();
        // Runtime refresh RPCs work even while Standby (matching Hadoop 3.5.0):
        // refreshServiceAcl returns Hadoop's error when authorization is disabled,
        // refreshCallQueue returns UnsupportedOperationException, and the two
        // group/superuser refreshes clear the group cache and succeed.
        let acl_err = rpc(
            "refreshServiceAcl",
            &hdfs_proto::vendor::hadoop::common::RefreshServiceAclRequestProto {}.encode_to_vec(),
            &mut nn,
        )
        .unwrap_err();
        assert!(
            acl_err
                .to_string()
                .contains("Service Level Authorization not enabled"),
            "{acl_err}"
        );
        rpc(
            "refreshUserToGroupsMappings",
            &hdfs_proto::vendor::hadoop::common::RefreshUserToGroupsMappingsRequestProto {}
                .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        rpc(
            "refreshSuperUserGroupsConfiguration",
            &hdfs_proto::vendor::hadoop::common::RefreshSuperUserGroupsConfigurationRequestProto {}
                .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let cq_err = rpc(
            "refreshCallQueue",
            &hdfs_proto::vendor::hadoop::common::RefreshCallQueueRequestProto {}.encode_to_vec(),
            &mut nn,
        )
        .unwrap_err();
        assert!(
            cq_err
                .to_string()
                .contains("refreshCallQueue is not supported"),
            "{cq_err}"
        );

        // GenericRefreshProtocol: userToGroupsMappings succeeds with exit_status 0
        let (ok_bytes, _) = rpc(
            "refresh",
            &hdfs_proto::vendor::hadoop::common::GenericRefreshRequestProto {
                identifier: Some("userToGroupsMappings".into()),
                args: Vec::new(),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let ok_resp =
            hdfs_proto::vendor::hadoop::common::GenericRefreshResponseCollectionProto::decode(
                ok_bytes.as_slice(),
            )
            .unwrap();
        assert_eq!(ok_resp.responses.len(), 1);
        assert_eq!(ok_resp.responses[0].exit_status, Some(0));

        // GenericRefreshProtocol: unknown handler returns exit_status -1
        let (unk_bytes, _) = rpc(
            "refresh",
            &hdfs_proto::vendor::hadoop::common::GenericRefreshRequestProto {
                identifier: Some("noSuchHandler".into()),
                args: vec!["a".into()],
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let unk_resp =
            hdfs_proto::vendor::hadoop::common::GenericRefreshResponseCollectionProto::decode(
                unk_bytes.as_slice(),
            )
            .unwrap();
        assert_eq!(unk_resp.responses.len(), 1);
        assert_eq!(unk_resp.responses[0].exit_status, Some(-1));

        assert_eq!(nn.runtime_refresh_counts(), (1, 2, 1, 1, 2));
    }

    #[test]
    fn list_open_files_metasave_and_extended_stats_rpcs_work() {
        let mut nn = NameNodeProcess::new();
        let dir = std::env::temp_dir().join(format!("hdfs-metasave-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        nn.set_name_dir(dir.clone());
        nn.become_active_logged().unwrap();
        nn.register_addr("dn-1", "10.0.0.1", "dn-1", 50010);
        nn.heartbeat("dn-1", 1_000_000, 4096, 995_904);

        let _ = nn
            .create("/open/file.bin", "client-a", 0o644, 1, true, 134_217_728)
            .unwrap();

        let (resp_bytes, _) = rpc(
            "listOpenFiles",
            &hdfs_proto::vendor::hadoop::hdfs::ListOpenFilesRequestProto {
                id: 0,
                types: vec![
                    hdfs_proto::vendor::hadoop::hdfs::OpenFilesTypeProto::AllOpenFiles as i32,
                ],
                path: Some("/open".into()),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let open_resp = hdfs_proto::vendor::hadoop::hdfs::ListOpenFilesResponseProto::decode(
            resp_bytes.as_slice(),
        )
        .unwrap();
        assert!(!open_resp.has_more);
        assert_eq!(open_resp.entries.len(), 1);
        assert_eq!(open_resp.entries[0].path, "/open/file.bin");
        assert_eq!(open_resp.entries[0].client_name, "client-a");
        assert!(!open_resp.entries[0].client_name.is_empty());

        let (rb_bytes, _) = rpc(
            "getFsReplicatedBlockStats",
            &hdfs_proto::vendor::hadoop::hdfs::GetFsReplicatedBlockStatsRequestProto {}
                .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let rb = hdfs_proto::vendor::hadoop::hdfs::GetFsReplicatedBlockStatsResponseProto::decode(
            rb_bytes.as_slice(),
        )
        .unwrap();
        assert_eq!(rb.corrupt_blocks, 0);
        assert_eq!(rb.missing_blocks, 0);

        let (sr_bytes, _) = rpc(
            "getDatanodeStorageReport",
            &hdfs_proto::vendor::hadoop::hdfs::GetDatanodeStorageReportRequestProto {
                r#type: DatanodeReportTypeProto::Live as i32,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let sr = hdfs_proto::vendor::hadoop::hdfs::GetDatanodeStorageReportResponseProto::decode(
            sr_bytes.as_slice(),
        )
        .unwrap();
        assert_eq!(sr.datanode_storage_reports.len(), 1);
        assert_eq!(
            sr.datanode_storage_reports[0].storage_reports[0].capacity,
            Some(1_000_000)
        );

        assert!(rpc(
            "metaSave",
            &hdfs_proto::vendor::hadoop::hdfs::MetaSaveRequestProto {
                filename: "../escape.txt".into(),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .is_err());
        rpc(
            "metaSave",
            &hdfs_proto::vendor::hadoop::hdfs::MetaSaveRequestProto {
                filename: "nn-meta.txt".into(),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let saved = std::fs::read_to_string(dir.join("nn-meta.txt")).unwrap();
        assert!(saved.contains("Open files: 1"), "{saved}");
        assert!(saved.contains("/open/file.bin"), "{saved}");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn bench_findings_new_rpcs_and_get_listing_fixes() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.register_addr("dn-1", "10.0.0.1", "dn1.local", 9866);
        nn.heartbeat("dn-1", 10_000_000, 0, 10_000_000);
        nn.mkdirs("/dir", 0o755).unwrap();
        nn.mkdirs("/dir/sub", 0o755).unwrap();

        // Create a file, check isFileClosed=false before complete and true after complete.
        rpc(
            "create",
            &CreateRequestProto {
                src: "/dir/file.bin".into(),
                masked: FsPermissionProto { perm: 0o644 },
                client_name: "client-1".into(),
                create_flag: CreateFlagProto::Create as u32,
                create_parent: false,
                replication: 1,
                block_size: 1_048_576,
                crypto_protocol_version: Vec::new(),
                unmasked: None,
                ec_policy_name: None,
                storage_policy: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();

        let closed_before = IsFileClosedResponseProto::decode(
            dispatch_readonly(
                "isFileClosed",
                &IsFileClosedRequestProto {
                    src: "/dir/file.bin".into(),
                }
                .encode_to_vec(),
                &nn,
                None,
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap();
        assert!(!closed_before.result);

        let (add_bytes, _) = rpc(
            "addBlock",
            &AddBlockRequestProto {
                src: "/dir/file.bin".into(),
                client_name: "client-1".into(),
                previous: None,
                exclude_nodes: Vec::new(),
                file_id: None,
                favored_nodes: Vec::new(),
                flags: Vec::new(),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let added = AddBlockResponseProto::decode(add_bytes.as_slice())
            .unwrap()
            .block;
        let mut last = added.b.clone();
        last.num_bytes = Some(4096);
        nn.received("dn-1", "DS-1", last.block_id, 4096, last.generation_stamp)
            .unwrap();
        rpc(
            "complete",
            &CompleteRequestProto {
                src: "/dir/file.bin".into(),
                client_name: "client-1".into(),
                last: Some(last.clone()),
                file_id: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();

        let closed_after = IsFileClosedResponseProto::decode(
            dispatch_readonly(
                "isFileClosed",
                &IsFileClosedRequestProto {
                    src: "/dir/file.bin".into(),
                }
                .encode_to_vec(),
                &nn,
                None,
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap();
        assert!(closed_after.result);

        // Missing file -> FileNotFoundException
        let missing_err = dispatch_readonly(
            "isFileClosed",
            &IsFileClosedRequestProto {
                src: "/dir/nope".into(),
            }
            .encode_to_vec(),
            &nn,
            None,
        )
        .unwrap_err();
        assert!(
            matches!(missing_err, HdfsError::Remote { ref class, .. } if class == "java.io.FileNotFoundException"),
            "unexpected error: {missing_err:?}"
        );

        // createSymlink, getFileLinkInfo, getLinkTarget
        rpc(
            "createSymlink",
            &CreateSymlinkRequestProto {
                target: "/dir/file.bin".into(),
                link: "/dir/link.bin".into(),
                dir_perm: FsPermissionProto { perm: 0o777 },
                create_parent: false,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();

        let link_info = hdfs_proto::vendor::hadoop::hdfs::GetFileLinkInfoResponseProto::decode(
            dispatch_readonly(
                "getFileLinkInfo",
                &GetFileLinkInfoRequestProto {
                    src: "/dir/link.bin".into(),
                }
                .encode_to_vec(),
                &nn,
                None,
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap()
        .fs
        .expect("symlink status");
        assert_eq!(
            link_info.file_type,
            hdfs_file_status_proto::FileType::IsSymlink as i32
        );
        assert_eq!(
            link_info.symlink.as_deref(),
            Some(b"/dir/file.bin".as_slice())
        );

        let target_resp = GetLinkTargetResponseProto::decode(
            dispatch_readonly(
                "getLinkTarget",
                &GetLinkTargetRequestProto {
                    path: "/dir/link.bin".into(),
                }
                .encode_to_vec(),
                &nn,
                None,
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap();
        assert_eq!(target_resp.target_path.as_deref(), Some("/dir/file.bin"));

        // getStoragePolicies & getStoragePolicy
        let policies = GetStoragePoliciesResponseProto::decode(
            dispatch_readonly(
                "getStoragePolicies",
                &GetStoragePoliciesRequestProto {}.encode_to_vec(),
                &nn,
                None,
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap()
        .policies;
        assert_eq!(policies.len(), 8);
        assert!(policies.iter().any(|p| p.policy_id == 7 && p.name == "HOT"));

        let sp = GetStoragePolicyResponseProto::decode(
            dispatch_readonly(
                "getStoragePolicy",
                &GetStoragePolicyRequestProto {
                    path: "/dir/file.bin".into(),
                }
                .encode_to_vec(),
                &nn,
                None,
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap()
        .storage_policy;
        assert_eq!(sp.policy_id, 7);
        assert_eq!(sp.name, "HOT");

        // getListing on missing path returns dir_list: None (Hadoop 3.5.0 semantics for disallowSnapshot .Trash check)
        let missing_list = hdfs_proto::vendor::hadoop::hdfs::GetListingResponseProto::decode(
            dispatch_readonly(
                "getListing",
                &hdfs_proto::vendor::hadoop::hdfs::GetListingRequestProto {
                    src: "/dir/.Trash".into(),
                    start_after: Vec::new(),
                    need_location: false,
                }
                .encode_to_vec(),
                &nn,
                None,
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap();
        assert!(missing_list.dir_list.is_none());

        // getListing need_location=false omits locations; need_location=true attaches LocatedBlocksProto to files only.
        let list_no_loc = hdfs_proto::vendor::hadoop::hdfs::GetListingResponseProto::decode(
            dispatch_readonly(
                "getListing",
                &hdfs_proto::vendor::hadoop::hdfs::GetListingRequestProto {
                    src: "/dir".into(),
                    start_after: Vec::new(),
                    need_location: false,
                }
                .encode_to_vec(),
                &nn,
                None,
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap()
        .dir_list
        .unwrap();
        for entry in &list_no_loc.partial_listing {
            assert!(entry.locations.is_none());
        }

        let list_with_loc = hdfs_proto::vendor::hadoop::hdfs::GetListingResponseProto::decode(
            dispatch_readonly(
                "getListing",
                &hdfs_proto::vendor::hadoop::hdfs::GetListingRequestProto {
                    src: "/dir".into(),
                    start_after: Vec::new(),
                    need_location: true,
                }
                .encode_to_vec(),
                &nn,
                None,
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap()
        .dir_list
        .unwrap();
        let file_entry = list_with_loc
            .partial_listing
            .iter()
            .find(|e| e.path == b"file.bin")
            .expect("file.bin entry");
        let locs = file_entry.locations.as_ref().expect("file.bin locations");
        assert_eq!(locs.file_length, 4096);
        assert_eq!(locs.blocks.len(), 1);
        assert_eq!(locs.blocks[0].b.block_id, last.block_id);
        assert_eq!(locs.blocks[0].locs.len(), 1);
        assert_eq!(locs.blocks[0].locs[0].id.datanode_uuid, "dn-1");
        let sub_entry = list_with_loc
            .partial_listing
            .iter()
            .find(|e| e.path == b"sub")
            .expect("sub entry");
        assert!(sub_entry.locations.is_none());

        // getListing on a single regular file with need_location=true returns 1 entry with empty path and locations.
        let single_file_list = hdfs_proto::vendor::hadoop::hdfs::GetListingResponseProto::decode(
            dispatch_readonly(
                "getListing",
                &hdfs_proto::vendor::hadoop::hdfs::GetListingRequestProto {
                    src: "/dir/file.bin".into(),
                    start_after: Vec::new(),
                    need_location: true,
                }
                .encode_to_vec(),
                &nn,
                None,
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap()
        .dir_list
        .unwrap();
        assert_eq!(single_file_list.partial_listing.len(), 1);
        assert!(single_file_list.partial_listing[0].path.is_empty());
        assert!(single_file_list.partial_listing[0].locations.is_some());

        // getSnapshottableDirListing: superuser (SIMPLE & PQE Admin) sees all; owner sees own.
        nn.mkdirs("/snap_a", 0o755).unwrap();
        nn.set_owner("/snap_a", Some("alice"), Some("staff"))
            .unwrap();
        nn.allow_snapshot("/snap_a").unwrap();
        nn.mkdirs("/snap_b", 0o755).unwrap();
        nn.set_owner("/snap_b", Some("bob"), Some("staff")).unwrap();
        nn.allow_snapshot("/snap_b").unwrap();

        let owner_resp = GetSnapshottableDirListingResponseProto::decode(
            dispatch_readonly_with_auth(
                "getSnapshottableDirListing",
                &GetSnapshottableDirListingRequestProto {}.encode_to_vec(),
                &nn,
                None,
                Some("alice"),
                None,
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap()
        .snapshottable_dir_list
        .unwrap();
        assert_eq!(owner_resp.snapshottable_dir_listing.len(), 1);
        assert_eq!(
            owner_resp.snapshottable_dir_listing[0].dir_status.path,
            b"snap_a"
        );

        let su_user = crate::security::process_user();
        let su_resp = GetSnapshottableDirListingResponseProto::decode(
            dispatch_readonly_with_auth(
                "getSnapshottableDirListing",
                &GetSnapshottableDirListingRequestProto {}.encode_to_vec(),
                &nn,
                None,
                Some(&su_user),
                None,
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap()
        .snapshottable_dir_list
        .unwrap();
        assert_eq!(su_resp.snapshottable_dir_listing.len(), 2);

        let pqe_admin = hdfs_pqe::PeerBinding::new(
            "admin",
            hdfs_pqe::TrustDomain::Client,
            [hdfs_pqe::PeerRole::Admin],
        )
        .unwrap();
        let pqe_resp = GetSnapshottableDirListingResponseProto::decode(
            dispatch_readonly_with_auth(
                "getSnapshottableDirListing",
                &GetSnapshottableDirListingRequestProto {}.encode_to_vec(),
                &nn,
                None,
                None,
                Some(&pqe_admin),
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap()
        .snapshottable_dir_list
        .unwrap();
        assert_eq!(pqe_resp.snapshottable_dir_listing.len(), 2);
    }

    fn listing_of(
        nn: &NameNodeProcess,
        src: &str,
        start_after: &[u8],
        need_location: bool,
    ) -> hdfs_proto::vendor::hadoop::hdfs::GetListingResponseProto {
        hdfs_proto::vendor::hadoop::hdfs::GetListingResponseProto::decode(
            dispatch_readonly(
                "getListing",
                &hdfs_proto::vendor::hadoop::hdfs::GetListingRequestProto {
                    src: src.into(),
                    start_after: start_after.to_vec(),
                    need_location,
                }
                .encode_to_vec(),
                nn,
                None,
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap()
    }

    #[test]
    fn review_get_listing_is_bounded_to_ls_limit_batches() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.mkdirs("/big", 0o755).unwrap();
        for i in 0..1005 {
            nn.mkdirs(&format!("/big/d{i:04}"), 0o755).unwrap();
        }
        let first = listing_of(&nn, "/big", &[], false).dir_list.unwrap();
        assert_eq!(first.partial_listing.len(), 1000);
        assert_eq!(first.remaining_entries, 5);
        let last = first.partial_listing.last().unwrap().path.clone();
        let second = listing_of(&nn, "/big", &last, false).dir_list.unwrap();
        assert_eq!(second.partial_listing.len(), 5);
        assert_eq!(second.remaining_entries, 0);
    }

    #[test]
    fn review_get_listing_need_location_respects_location_budget_and_omits_tokens() {
        let _policy = crate::block_tokens::lock_policy_tests();
        let prev = crate::block_tokens::TokenPolicy {
            tokens_enabled: true,
            ..Default::default()
        };
        crate::block_tokens::install_policy(prev);
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.register_addr("dn-1", "10.0.0.1", "dn1.local", 9866);
        nn.heartbeat("dn-1", 10_000_000_000, 0, 10_000_000_000);
        nn.mkdirs("/lb", 0o755).unwrap();
        // Each file: replication 3, two blocks => 6 locations; budget 1000 => 167 files.
        for i in 0..200 {
            let path = format!("/lb/f{i:04}");
            rpc(
                "create",
                &CreateRequestProto {
                    src: path.clone(),
                    masked: FsPermissionProto { perm: 0o644 },
                    client_name: "client-1".into(),
                    create_flag: CreateFlagProto::Create as u32,
                    create_parent: false,
                    replication: 3,
                    block_size: 1024,
                    crypto_protocol_version: Vec::new(),
                    unmasked: None,
                    ec_policy_name: None,
                    storage_policy: None,
                }
                .encode_to_vec(),
                &mut nn,
            )
            .unwrap();
            let mut last = None;
            for _ in 0..2 {
                let (add_bytes, _) = rpc(
                    "addBlock",
                    &AddBlockRequestProto {
                        src: path.clone(),
                        client_name: "client-1".into(),
                        previous: last.clone(),
                        exclude_nodes: Vec::new(),
                        file_id: None,
                        favored_nodes: Vec::new(),
                        flags: Vec::new(),
                    }
                    .encode_to_vec(),
                    &mut nn,
                )
                .unwrap();
                let added = AddBlockResponseProto::decode(add_bytes.as_slice())
                    .unwrap()
                    .block;
                let mut b = added.b.clone();
                b.num_bytes = Some(1024);
                nn.received("dn-1", "DS-1", b.block_id, 1024, b.generation_stamp)
                    .unwrap();
                last = Some(b);
            }
            rpc(
                "complete",
                &CompleteRequestProto {
                    src: path.clone(),
                    client_name: "client-1".into(),
                    last,
                    file_id: None,
                }
                .encode_to_vec(),
                &mut nn,
            )
            .unwrap();
        }
        let plain = listing_of(&nn, "/lb", &[], false).dir_list.unwrap();
        assert_eq!(plain.partial_listing.len(), 200);
        assert_eq!(plain.remaining_entries, 0);
        let located = listing_of(&nn, "/lb", &[], true).dir_list.unwrap();
        assert_eq!(located.partial_listing.len(), 167);
        assert_eq!(located.remaining_entries, 33);
        let entry = &located.partial_listing[0];
        let locs = entry.locations.as_ref().expect("locations");
        assert_eq!(locs.blocks.len(), 2);
        for block in &locs.blocks {
            assert!(
                block.block_token.identifier.is_empty(),
                "listing must not carry block tokens"
            );
            assert!(block.block_token.password.is_empty());
        }
        // getBlockLocations still issues tokens when tokens are enabled.
        let gbl = GetBlockLocationsResponseProto::decode(
            dispatch_readonly(
                "getBlockLocations",
                &GetBlockLocationsRequestProto {
                    src: "/lb/f0000".into(),
                    offset: 0,
                    length: 2048,
                }
                .encode_to_vec(),
                &nn,
                None,
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap();
        assert!(!gbl.locations.unwrap().blocks[0]
            .block_token
            .identifier
            .is_empty());
        crate::block_tokens::install_policy(crate::block_tokens::TokenPolicy::default());
    }

    fn read_utf8(body: &[u8], at: &mut usize) -> String {
        let len = usize::from(u16::from_be_bytes([body[*at], body[*at + 1]]));
        *at += 2;
        let s = String::from_utf8(body[*at..*at + len].to_vec()).unwrap();
        *at += len;
        s
    }

    #[test]
    fn review_create_symlink_edit_log_keeps_caller_owner_and_parent_mkdirs() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.mkdirs("/np", 0o755).unwrap();
        let guard = crate::client::CreateOwnerGuard::for_caller(Some("alice"));
        let (_, edits) = rpc(
            "createSymlink",
            &CreateSymlinkRequestProto {
                target: "/x".into(),
                link: "/np/deep/link".into(),
                dir_perm: FsPermissionProto { perm: 0o755 },
                create_parent: true,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        drop(guard);
        let codes: Vec<u8> = edits.iter().map(|e| e.code).collect();
        assert_eq!(codes, vec![3, 17], "OP_MKDIR, OP_SYMLINK");
        let body = &edits[1].body;
        let mut at = 8;
        assert_eq!(read_utf8(body, &mut at), "/np/deep/link");
        assert_eq!(read_utf8(body, &mut at), "/x");
        at += 16;
        let n = usize::from(body[at]);
        at += 1;
        assert_eq!(&body[at..at + n], b"alice");
        at += n;
        let live = nn.namespace().lookup("/np/deep/link").unwrap().unwrap();
        let live = nn.namespace().node(live).unwrap();
        assert_eq!(live.user, "alice");
        assert_eq!(
            live.mode, 0o777,
            "Hadoop symlink mode is FsPermission.getDefault()"
        );
        let n = usize::from(body[at]);
        at += 1;
        assert_eq!(&body[at..at + n], live.group.as_bytes());
        at += n;
        let logged_mode = u16::from_be_bytes([body[at], body[at + 1]]);
        assert_eq!(logged_mode, 0o777);
        // Replay into a fresh namespace reproduces parents and owner.
        let mut base = NameNodeProcess::new();
        base.become_active_logged().unwrap();
        base.mkdirs("/np", 0o755).unwrap();
        let mut fresh = base.namespace().clone();
        for edit in &edits {
            crate::edits::apply(&mut fresh, edit.code, &edit.body).unwrap_or_else(|e| {
                panic!("replay code {} len {}: {e:?}", edit.code, edit.body.len())
            });
        }
        let id = fresh
            .lookup("/np/deep/link")
            .unwrap()
            .expect("replayed symlink");
        assert_eq!(fresh.node(id).unwrap().user, "alice");
    }

    fn collect_listing(nn: &NameNodeProcess, src: &str, need_location: bool) -> Vec<Vec<u8>> {
        let mut names = Vec::new();
        let mut start_after: Vec<u8> = Vec::new();
        loop {
            let bytes = dispatch_readonly(
                "getListing",
                &hdfs_proto::vendor::hadoop::hdfs::GetListingRequestProto {
                    src: src.into(),
                    start_after: start_after.clone(),
                    need_location,
                }
                .encode_to_vec(),
                nn,
                None,
            )
            .unwrap();
            let page =
                hdfs_proto::vendor::hadoop::hdfs::GetListingResponseProto::decode(bytes.as_slice())
                    .unwrap_or_else(|e| panic!("listing page for {src} did not decode: {e}"))
                    .dir_list
                    .unwrap();
            if let Some(last) = page.partial_listing.last() {
                start_after = last.path.clone();
            }
            names.extend(page.partial_listing.iter().map(|e| e.path.clone()));
            if page.remaining_entries == 0 {
                break;
            }
            assert!(!page.partial_listing.is_empty());
        }
        names
    }

    #[test]
    fn review2_get_listing_remaining_above_127_keeps_length_prefix_valid() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.mkdirs("/many", 0o755).unwrap();
        for i in 0..1200 {
            nn.mkdirs(&format!("/many/d{i:04}"), 0o755).unwrap();
        }
        let first = listing_of(&nn, "/many", &[], false).dir_list.unwrap();
        assert_eq!(first.partial_listing.len(), 1000);
        assert_eq!(first.remaining_entries, 200);
        let names = collect_listing(&nn, "/many", false);
        let expected: Vec<Vec<u8>> = (0..1200).map(|i| format!("d{i:04}").into_bytes()).collect();
        assert_eq!(names, expected, "no skipped or duplicated entries");
    }

    #[test]
    fn review2_dot_snapshot_listing_is_sorted_by_name_across_batches() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.mkdirs("/snaps", 0o755).unwrap();
        nn.allow_snapshot("/snaps").unwrap();
        // Creation order differs from name order.
        for i in (0..1100).rev() {
            nn.create_snapshot("/snaps", Some(&format!("s{i:04}")))
                .unwrap();
        }
        let names = collect_listing(&nn, "/snaps/.snapshot", false);
        let expected: Vec<Vec<u8>> = (0..1100).map(|i| format!("s{i:04}").into_bytes()).collect();
        assert_eq!(names.len(), 1100);
        assert_eq!(names, expected, "snapshot listing must follow name order");
    }

    #[test]
    fn review2_create_symlink_parents_inherit_existing_ancestor_mode() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.mkdirs("/perm", 0o755).unwrap();
        nn.set_permission("/perm", 0o770).unwrap();
        let (_, edits) = rpc(
            "createSymlink",
            &CreateSymlinkRequestProto {
                target: "/x".into(),
                link: "/perm/a/b/link".into(),
                dir_perm: FsPermissionProto { perm: 0o755 },
                create_parent: true,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let codes: Vec<u8> = edits.iter().map(|e| e.code).collect();
        assert_eq!(codes, vec![3, 3, 17], "OP_MKDIR, OP_MKDIR, OP_SYMLINK");
        for dir in ["/perm/a", "/perm/a/b"] {
            let node = nn
                .namespace()
                .node(nn.namespace().lookup(dir).unwrap().unwrap())
                .unwrap();
            assert_eq!(
                node.mode & 0o7777,
                0o770,
                "{dir}: Hadoop inherits the existing ancestor mode plus u+wx"
            );
        }
    }

    /// Writes a layout -67 edit segment holding the OP_MKDIR and OP_SYMLINK
    /// edits of createSymlink with missing parents, for decoding by Hadoop's
    /// FSEditLogOp reader (see the review notes).
    #[test]
    fn review2_write_symlink_edit_segment_for_java_reader() {
        let Ok(out) = std::env::var("SE118_EDIT_OUT") else {
            return;
        };
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.mkdirs("/np", 0o755).unwrap();
        let guard = crate::client::CreateOwnerGuard::for_caller(Some("alice"));
        let (_, edits) = rpc(
            "createSymlink",
            &CreateSymlinkRequestProto {
                target: "/x".into(),
                link: "/np/deep/deeper/link".into(),
                dir_perm: FsPermissionProto { perm: 0o750 },
                create_parent: true,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        drop(guard);
        let mut segment = Vec::new();
        segment.extend_from_slice(&(-67i32).to_be_bytes());
        segment.extend_from_slice(&0i32.to_be_bytes());
        for (i, edit) in edits.iter().enumerate() {
            segment.extend_from_slice(
                &hdfs_journalnode::encode_edit(edit.code, i as u64 + 1, &edit.body).unwrap(),
            );
        }
        segment.push(0xff);
        std::fs::write(out, segment).unwrap();
    }

    #[test]
    fn review3_diff_fixes_mkdir_times_type_quotas_and_error_classes() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();

        // 1. mkdirs records real wall-clock mtime, atime=0, and preserves both across OP_MKDIR replay.
        let mkdir_edits = nn.mkdirs("/r3/sub", 0o755).unwrap();
        let id = nn.namespace().lookup("/r3/sub").unwrap().unwrap();
        let node = nn.namespace().node(id).unwrap();
        assert!(
            node.mtime > 1_000_000_000_000,
            "live mtime should be unix epoch ms: {}",
            node.mtime
        );
        assert_eq!(node.atime, 0, "directory atime should be 0");
        let mut replay = crate::namespace::Namespace::new();
        for edit in &mkdir_edits {
            crate::edits::apply(&mut replay, edit.code, &edit.body).unwrap();
        }
        let rid = replay.lookup("/r3/sub").unwrap().unwrap();
        let replayed = replay.node(rid).unwrap();
        assert_eq!(
            replayed.mtime, node.mtime,
            "replayed OP_MKDIR mtime must match live"
        );
        assert_eq!(replayed.atime, 0, "replayed OP_MKDIR atime must be 0");

        // 2. setQuotaByStorageType returns type_quota_infos in getContentSummary & getQuotaUsage
        //    using Java StorageType ordinals (DISK=2, SSD=1).
        rpc(
            "setQuota",
            &SetQuotaRequestProto {
                path: "/r3".into(),
                namespace_quota: crate::quota::QUOTA_DONT_SET as u64,
                storagespace_quota: 1_048_576,
                storage_type: Some(StorageTypeProto::Ssd as i32),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        rpc(
            "setQuota",
            &SetQuotaRequestProto {
                path: "/r3".into(),
                namespace_quota: crate::quota::QUOTA_DONT_SET as u64,
                storagespace_quota: 2_097_152,
                storage_type: Some(StorageTypeProto::Disk as i32),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let (cs_bytes, _) = rpc(
            "getContentSummary",
            &GetContentSummaryRequestProto { path: "/r3".into() }.encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let cs = GetContentSummaryResponseProto::decode(cs_bytes.as_slice()).unwrap();
        let infos = cs
            .summary
            .type_quota_infos
            .expect("type_quota_infos present")
            .type_quota_info;
        assert!(infos
            .iter()
            .any(|e| e.r#type == Some(StorageTypeProto::Ssd as i32) && e.quota == 1_048_576));
        assert!(infos
            .iter()
            .any(|e| e.r#type == Some(StorageTypeProto::Disk as i32) && e.quota == 2_097_152));

        let (qu_bytes, _) = rpc(
            "getQuotaUsage",
            &GetQuotaUsageRequestProto { path: "/r3".into() }.encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        let qu = GetQuotaUsageResponseProto::decode(qu_bytes.as_slice()).unwrap();
        let qinfos = qu
            .usage
            .type_quota_infos
            .expect("quota usage type_quota_infos present")
            .type_quota_info;
        assert!(qinfos
            .iter()
            .any(|e| e.r#type == Some(StorageTypeProto::Ssd as i32) && e.quota == 1_048_576));

        // 3. getLinkTarget on a non-symlink returns Remote java.io.IOException.
        let err = rpc(
            "getLinkTarget",
            &GetLinkTargetRequestProto { path: "/r3".into() }.encode_to_vec(),
            &mut nn,
        )
        .unwrap_err();
        match err {
            HdfsError::Remote { class, .. } => assert_eq!(class, "java.io.IOException"),
            other => panic!("expected Remote IOException, got {other:?}"),
        }

        // 4. createSymlink with create_parent=false and missing parent returns FileNotFoundException.
        let err = rpc(
            "createSymlink",
            &CreateSymlinkRequestProto {
                target: "/x".into(),
                link: "/r3/no_such_parent/link".into(),
                dir_perm: FsPermissionProto { perm: 0o755 },
                create_parent: false,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap_err();
        match err {
            HdfsError::Remote { class, .. } => assert_eq!(class, "java.io.FileNotFoundException"),
            other => panic!("expected Remote FileNotFoundException, got {other:?}"),
        }
    }

    #[test]
    fn midblock_truncate_copy_on_truncate_with_snapshot_and_standby_replay() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        for (uuid, ip, host) in [
            ("dn-1", "10.0.0.1", "dn1"),
            ("dn-2", "10.0.0.2", "dn2"),
            ("dn-3", "10.0.0.3", "dn3"),
        ] {
            rpc(
                "registerDatanode",
                &registration_request(uuid, ip, host),
                &mut nn,
            )
            .unwrap();
            nn.heartbeat(uuid, 1_000_000_000, 0, 1_000_000_000);
        }
        let mut all_edits = Vec::new();
        let (_, e) = rpc(
            "mkdirs",
            &MkdirsRequestProto {
                src: "/snapdir".into(),
                masked: FsPermissionProto { perm: 0o755 },
                create_parent: true,
                unmasked: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        all_edits.extend(e);
        let (_, e) = rpc(
            "allowSnapshot",
            &AllowSnapshotRequestProto {
                snapshot_root: "/snapdir".into(),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        all_edits.extend(e);
        // Create /snapdir/f with 1 block of 1000 bytes on all 3 datanodes
        let (_, e) = rpc(
            "create",
            &CreateRequestProto {
                src: "/snapdir/f".into(),
                masked: FsPermissionProto { perm: 0o644 },
                client_name: "c1".into(),
                create_flag: 1,
                create_parent: true,
                replication: 3,
                block_size: 1024 * 1024,
                crypto_protocol_version: Vec::new(),
                unmasked: None,
                ec_policy_name: None,
                storage_policy: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        all_edits.extend(e);
        let (add_resp, e) = rpc(
            "addBlock",
            &AddBlockRequestProto {
                src: "/snapdir/f".into(),
                client_name: "c1".into(),
                previous: None,
                exclude_nodes: Vec::new(),
                file_id: None,
                favored_nodes: Vec::new(),
                flags: Vec::new(),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        all_edits.extend(e);
        let blk = AddBlockResponseProto::decode(add_resp.as_slice())
            .unwrap()
            .block
            .b;
        for (uuid, storage) in [("dn-1", "DS-1"), ("dn-2", "DS-2"), ("dn-3", "DS-3")] {
            nn.received(uuid, storage, blk.block_id, 1000, blk.generation_stamp)
                .unwrap();
        }
        let (_, e) = rpc(
            "complete",
            &CompleteRequestProto {
                src: "/snapdir/f".into(),
                client_name: "c1".into(),
                last: Some(ExtendedBlockProto {
                    pool_id: blk.pool_id.clone(),
                    block_id: blk.block_id,
                    generation_stamp: blk.generation_stamp,
                    num_bytes: Some(1000),
                }),
                file_id: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        all_edits.extend(e);
        // Take snapshot s1
        let (_, e) = rpc(
            "createSnapshot",
            &CreateSnapshotRequestProto {
                snapshot_root: "/snapdir".into(),
                snapshot_name: Some("s1".into()),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        all_edits.extend(e);

        // Mid-block truncate /snapdir/f to 400 bytes -> must trigger copy-on-truncate!
        let (tr_resp, e) = rpc(
            "truncate",
            &TruncateRequestProto {
                src: "/snapdir/f".into(),
                new_length: 400,
                client_name: "c2".into(),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .unwrap();
        assert!(
            !TruncateResponseProto::decode(tr_resp.as_slice())
                .unwrap()
                .result
        );
        all_edits.extend(e);

        // Find queued DNA_RECOVERBLOCK across the 3 datanodes
        let mut recoveries = Vec::new();
        for uuid in ["dn-1", "dn-2", "dn-3"] {
            recoveries.extend(nn.take_block_recoveries(uuid));
        }
        assert_eq!(recoveries.len(), 1);
        let rec = &recoveries[0];
        assert_eq!(rec.block_id, blk.block_id);
        assert_eq!(rec.locations.len(), 3);
        let tb = rec.truncate_block.as_ref().expect("truncate_block");
        assert_ne!(
            tb.id, blk.block_id,
            "copy-on-truncate must allocate a new block id"
        );
        assert_eq!(tb.num_bytes, 400);
        assert_eq!(tb.gen_stamp, rec.new_stamp);

        // Commit block synchronization across all 3 datanodes
        let sync_edits = nn
            .commit_block_synchronization(
                blk.block_id,
                rec.new_stamp,
                400,
                true,
                false,
                &["dn-1".into(), "dn-2".into(), "dn-3".into()],
                &["DS-1".into(), "DS-2".into(), "DS-3".into()],
            )
            .unwrap();
        all_edits.extend(sync_edits);

        // Live file is closed at 400 B with new block id; snapshot still has 1000 B with old block id
        assert_eq!(nn.get_file_info("/snapdir/f").unwrap().unwrap().len, 400);
        assert!(
            !nn.get_file_info("/snapdir/f")
                .unwrap()
                .unwrap()
                .under_construction
        );
        assert_eq!(
            nn.get_file_info("/snapdir/.snapshot/s1/f")
                .unwrap()
                .unwrap()
                .len,
            1000
        );

        // Replay all edits on a fresh standby Namespace and verify parity
        let mut standby = crate::namespace::Namespace::new();
        for edit in &all_edits {
            crate::edits::apply(&mut standby, edit.code, &edit.body).unwrap();
        }
        let live_id = standby.file_id_of("/snapdir/f").unwrap();
        let live = standby.node(live_id).unwrap();
        assert!(live.client_name.is_none());
        assert_eq!(live.blocks.len(), 1);
        assert_eq!(live.blocks[0].id, tb.id);
        assert_eq!(live.blocks[0].num_bytes, 400);
        assert_eq!(live.blocks[0].gen_stamp, rec.new_stamp);
    }
    #[test]
    fn observer_msync_write_exceptions_and_empty_block_locations_match_hadoop() {
        use hdfs_proto::vendor::hadoop::hdfs::MsyncRequestProto;

        let mut nn = NameNodeProcess::new();
        // Standby: msync and writes throw StandbyException.
        let standby_msync = rpc("msync", &MsyncRequestProto {}.encode_to_vec(), &mut nn)
            .expect_err("standby msync");
        assert!(
            matches!(&standby_msync, HdfsError::Remote { class, .. } if class == "org.apache.hadoop.ipc.StandbyException"),
            "{standby_msync}"
        );

        // Observer: msync and writes throw ObserverRetryOnActiveException.
        nn.become_observer();
        let obs_msync = rpc("msync", &MsyncRequestProto {}.encode_to_vec(), &mut nn)
            .expect_err("observer msync");
        assert!(
            matches!(&obs_msync, HdfsError::Remote { class, .. } if class == "org.apache.hadoop.ipc.ObserverRetryOnActiveException"),
            "{obs_msync}"
        );
        let obs_write = rpc(
            "mkdirs",
            &MkdirsRequestProto {
                src: "/obs-denied".into(),
                masked: FsPermissionProto { perm: 0o755 },
                create_parent: true,
                unmasked: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .expect_err("observer write");
        assert!(
            matches!(&obs_write, HdfsError::Remote { class, .. } if class == "org.apache.hadoop.ipc.ObserverRetryOnActiveException"),
            "{obs_write}"
        );

        // Active: msync succeeds and writes succeed.
        nn.become_active_logged().unwrap();
        let (bytes, edits) = rpc("msync", &MsyncRequestProto {}.encode_to_vec(), &mut nn).unwrap();
        assert!(bytes.is_empty());
        assert!(edits.is_empty());

        // Coordinated read classification matches Hadoop 3.5.0 @ReadOnly(isCoordinated).
        assert!(is_coordinated_read("getFileInfo"));
        assert!(is_coordinated_read("getBlockLocations"));
        assert!(is_coordinated_read("getListing"));
        assert!(!is_coordinated_read("getHAServiceState"));
        assert!(!is_coordinated_read("msync"));
        assert!(!is_coordinated_read("getQuotaUsage"));
        assert!(!is_coordinated_read("getDatanodeReport"));

        // Observer checkBlockLocationsWhenObserver: block with 0 locations throws ObserverRetryOnActiveException.
        let mut active_ed = active_with_dn();
        let mut ed = Vec::new();
        ed.extend(
            active_ed
                .create("/f", "client", 1, 0o644, true, 1024)
                .unwrap(),
        );
        let (b, add_ed) = add_block_rpc(&mut active_ed, "/f", None);
        ed.extend(add_ed);
        let (_, comp_ed) = active_ed
            .complete("/f", "client", Some(b.b.block_id))
            .unwrap();
        ed.extend(comp_ed);
        let mut obs_only = NameNodeProcess::new();
        obs_only.apply_test_edits(&ed);
        obs_only.become_observer();
        let err = rpc(
            "getBlockLocations",
            &GetBlockLocationsRequestProto {
                src: "/f".into(),
                offset: 0,
                length: 1024,
            }
            .encode_to_vec(),
            &mut obs_only,
        )
        .expect_err("observer block with 0 locations must throw ObserverRetryOnActiveException");
        assert!(
            matches!(&err, HdfsError::Remote { class, .. } if class == "org.apache.hadoop.ipc.ObserverRetryOnActiveException"),
            "{err}"
        );
    }

    #[test]
    fn raw_path_overwrite_create_can_add_block_and_complete() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        rpc(
            "registerDatanode",
            &registration_request("dn-1", "10.0.0.1", "dn1"),
            &mut nn,
        )
        .unwrap();
        nn.heartbeat("dn-1", 1_000_001_000, 1_000, 1_000_000_000);
        let mut edits = Vec::new();
        create_closed_file(&mut nn, "/raww/f", "c1", 1, &[100], "dn-1", &mut edits);
        let raw = "/.reserved/raw/raww/f";
        rpc(
            "create",
            &CreateRequestProto {
                src: raw.into(),
                masked: FsPermissionProto { perm: 0o644 },
                client_name: "c2".into(),
                create_flag: 1 | CreateFlagProto::Overwrite as u32,
                create_parent: true,
                replication: 1,
                block_size: 1024 * 1024,
                crypto_protocol_version: Vec::new(),
                unmasked: None,
                ec_policy_name: None,
                storage_policy: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .expect("overwrite create through /.reserved/raw");
        let (resp, _) = rpc(
            "addBlock",
            &AddBlockRequestProto {
                src: raw.into(),
                client_name: "c2".into(),
                previous: None,
                exclude_nodes: Vec::new(),
                file_id: None,
                favored_nodes: Vec::new(),
                flags: Vec::new(),
            }
            .encode_to_vec(),
            &mut nn,
        )
        .expect("addBlock through /.reserved/raw after overwrite create");
        let mut last = AddBlockResponseProto::decode(resp.as_slice())
            .unwrap()
            .block
            .b;
        nn.received("dn-1", "DS-1", last.block_id, 50, last.generation_stamp)
            .unwrap();
        last.num_bytes = Some(50);
        let (resp, _) = rpc(
            "complete",
            &CompleteRequestProto {
                src: raw.into(),
                client_name: "c2".into(),
                last: Some(last),
                file_id: None,
            }
            .encode_to_vec(),
            &mut nn,
        )
        .expect("complete through /.reserved/raw");
        assert!(
            CompleteResponseProto::decode(resp.as_slice())
                .unwrap()
                .result
        );
        assert_eq!(nn.get_file_info("/raww/f").unwrap().unwrap().len, 50);
    }
}
