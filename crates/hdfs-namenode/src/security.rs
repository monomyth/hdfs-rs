//! Centralized NameNode RPC authorization, inode permission enforcement,
//! PQE role/UUID binding, and single-use HA promotion proof verification.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};

use hdfs_pqe::{PeerBinding, PeerRole};
use hdfs_proto::vendor::hadoop::hdfs::datanode::{
    BlockReceivedAndDeletedRequestProto, BlockReportRequestProto, HeartbeatRequestProto,
    RegisterDatanodeRequestProto,
};
use hdfs_proto::vendor::hadoop::hdfs::{
    AbandonBlockRequestProto, AddBlockRequestProto, AppendRequestProto, CompleteRequestProto,
    ConcatRequestProto, CreateRequestProto, DeleteRequestProto, FsyncRequestProto,
    GetBlockLocationsRequestProto, GetContentSummaryRequestProto, GetFileInfoRequestProto,
    GetListingRequestProto, MkdirsRequestProto, RecoverLeaseRequestProto, Rename2RequestProto,
    RenameRequestProto, SafeModeActionProto, SetOwnerRequestProto, SetPermissionRequestProto,
    SetReplicationRequestProto, SetSafeModeRequestProto, TruncateRequestProto,
};
use hdfs_proto::HdfsError;
use prost::Message;

/// Maximum checkpoint image upload size (256 MiB).
/// Default checkpoint upload cap: 16 GiB. 0 means unlimited.
/// Configurable with `dfs.namenode.checkpoint.max-bytes`.
pub(crate) const DEFAULT_MAX_CHECKPOINT_BYTES: u64 = 16 * 1024 * 1024 * 1024;

static MAX_CHECKPOINT_BYTES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(DEFAULT_MAX_CHECKPOINT_BYTES);

pub fn set_max_checkpoint_bytes(limit: u64) {
    MAX_CHECKPOINT_BYTES.store(limit, std::sync::atomic::Ordering::Release);
}

pub(crate) fn max_checkpoint_bytes() -> u64 {
    MAX_CHECKPOINT_BYTES.load(std::sync::atomic::Ordering::Acquire)
}

static PERMISSIONS_ENABLED: AtomicBool = AtomicBool::new(true);
static WEB_USER: OnceLock<RwLock<String>> = OnceLock::new();

fn web_user_slot() -> &'static RwLock<String> {
    WEB_USER.get_or_init(|| RwLock::new("dr.who".to_string()))
}

/// Hadoop SIMPLE WebHDFS anonymous user.
/// JspHelper.getUGI uses hadoop.http.staticuser.user (default dr.who).
/// dfs.web.ugi is the deprecated alias and may be user,group.
#[must_use]
pub(crate) fn default_web_user() -> String {
    web_user_slot()
        .read()
        .unwrap_or_else(|err| err.into_inner())
        .clone()
}

pub fn set_default_web_user(user: &str) {
    let user = user.split(',').next().unwrap_or(user).trim();
    if user.is_empty() {
        return;
    }
    *web_user_slot()
        .write()
        .unwrap_or_else(|err| err.into_inner()) = user.to_string();
}

/// Whether POSIX inode permission checks are enforced (Hadoop default: `true`).
#[must_use]
pub fn permissions_enabled() -> bool {
    PERMISSIONS_ENABLED.load(Ordering::Acquire)
}

/// Configure `dfs.permissions.enabled`.
pub fn set_permissions_enabled(enabled: bool) {
    PERMISSIONS_ENABLED.store(enabled, Ordering::Release);
}

/// Deny-by-default classification of every NameNode RPC method.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MethodClass {
    AdminSuperuser,
    HaTransition,
    SafeMode,
    BlockKeys,
    Datanode,
    ClientRead,
    ClientWrite,
    Unknown,
}

#[must_use]
pub(crate) fn classify_method(method: &str) -> MethodClass {
    match method {
        "transitionToActive" | "transitionToStandby" | "transitionToObserver" => {
            MethodClass::HaTransition
        }
        "monitorHealth"
        | "getServiceStatus"
        | "saveNamespace"
        | "rollEditLog"
        | "rollEdits"
        | "refreshNodes"
        | "setQuota"
        | "getBlocks"
        | "setBalancerBandwidth"
        | "metaSave"
        | "startReconfiguration"
        | "refreshServiceAcl"
        | "refreshUserToGroupsMappings"
        | "refreshSuperUserGroupsConfiguration"
        | "refreshCallQueue"
        | "refresh"
        | "allowSnapshot"
        | "disallowSnapshot"
        | "createEncryptionZone"
        | "listEncryptionZones"
        | "reencryptEncryptionZone"
        | "listReencryptionStatus"
        | "enableErasureCodingPolicy"
        | "disableErasureCodingPolicy"
        | "addErasureCodingPolicies"
        | "removeErasureCodingPolicy" => MethodClass::AdminSuperuser,
        "setSafeMode" => MethodClass::SafeMode,
        "getBlockKeys" => MethodClass::BlockKeys,
        "versionRequest"
        | "registerDatanode"
        | "sendHeartbeat"
        | "blockReport"
        | "blockReceivedAndDeleted"
        | "commitBlockSynchronization"
        | "reportBadBlocks"
        | "errorReport" => MethodClass::Datanode,
        "getServerDefaults"
        | "getBlockLocations"
        | "getListing"
        | "getFileInfo"
        | "getFileLinkInfo"
        | "getStoragePolicies"
        | "getStoragePolicy"
        | "getErasureCodingPolicies"
        | "getErasureCodingCodecs"
        | "getErasureCodingPolicy"
        | "getECTopologyResultForPolicies"
        | "getEZForPath"
        | "isFileClosed"
        | "getLinkTarget"
        | "getFsStats"
        | "getContentSummary"
        | "getQuotaUsage"
        | "listCorruptFileBlocks"
        | "getDataEncryptionKey"
        | "isUpgradeFinalized"
        | "isRollingUpgrade"
        | "getDatanodeReport"
        | "getHAServiceState"
        | "msync"
        | "getDelegationToken"
        | "renewDelegationToken"
        | "cancelDelegationToken"
        | "getAclStatus"
        | "getXAttrs"
        | "listXAttrs"
        | "checkAccess"
        | "getFsReplicatedBlockStats"
        | "listOpenFiles"
        | "getReconfigurationStatus"
        | "listReconfigurableProperties"
        | "getDatanodeStorageReport"
        | "getSnapshottableDirListing"
        | "getSnapshotListing"
        | "getSnapshotDiffReport"
        | "getSnapshotDiffReportListing"
        | "listCachePools"
        | "listCacheDirectives" => MethodClass::ClientRead,
        "create"
        | "append"
        | "mkdirs"
        | "delete"
        | "rename"
        | "rename2"
        | "setPermission"
        | "setOwner"
        | "setReplication"
        | "setStoragePolicy"
        | "unsetStoragePolicy"
        | "setErasureCodingPolicy"
        | "unsetErasureCodingPolicy"
        | "satisfyStoragePolicy"
        | "truncate"
        | "concat"
        | "addBlock"
        | "getAdditionalDatanode"
        | "updateBlockForPipeline"
        | "updatePipeline"
        | "complete"
        | "abandonBlock"
        | "renewLease"
        | "recoverLease"
        | "fsync"
        | "setTimes"
        | "modifyAclEntries"
        | "removeAclEntries"
        | "removeDefaultAcl"
        | "removeAcl"
        | "setAcl"
        | "setXAttr"
        | "removeXAttr"
        | "createSymlink"
        | "addCachePool"
        | "modifyCachePool"
        | "removeCachePool"
        | "addCacheDirective"
        | "modifyCacheDirective"
        | "removeCacheDirective"
        | "createSnapshot"
        | "deleteSnapshot"
        | "renameSnapshot" => MethodClass::ClientWrite,
        _ => MethodClass::Unknown,
    }
}

/// Process user running this NameNode (matches Hadoop `UserGroupInformation`).
pub(crate) fn process_user() -> String {
    crate::ha::process_user()
}

const GROUP_CACHE_TTL: Duration = Duration::from_secs(30);

type GroupCacheMap = HashMap<String, (Instant, Vec<String>)>;

fn group_cache() -> &'static RwLock<GroupCacheMap> {
    static CACHE: OnceLock<RwLock<GroupCacheMap>> = OnceLock::new();
    CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

/// O(1) cached Unix group lookup for a username to avoid per-RPC subprocess overhead.
pub(crate) fn cached_unix_groups(user: &str) -> Vec<String> {
    if user.is_empty() {
        return Vec::new();
    }
    let now = Instant::now();
    if let Ok(guard) = group_cache().read() {
        if let Some((at, groups)) = guard.get(user) {
            if now.duration_since(*at) < GROUP_CACHE_TTL {
                return groups.clone();
            }
        }
    }
    let groups = crate::ha::lookup_unix_groups(user);
    if let Ok(mut guard) = group_cache().write() {
        if guard.len() > 256 {
            guard.clear();
        }
        guard.insert(user.to_string(), (now, groups.clone()));
    }
    groups
}

/// Clear the cached user-to-groups mapping (used by refreshUserToGroupsMappings
/// and refreshSuperUserGroupsConfiguration).
pub(crate) fn clear_group_cache() {
    if let Ok(mut guard) = group_cache().write() {
        guard.clear();
    }
}

/// True when the caller is a NameNode superuser.
///
/// Under PQE, superuser status comes exclusively from `PeerRole::Admin`.
/// Under SIMPLE, an absent or empty caller is NEVER mapped to `process_user()`.
#[must_use]
pub(crate) fn is_caller_superuser(
    caller: Option<&str>,
    pqe_binding: Option<&PeerBinding>,
    supergroup: &str,
) -> bool {
    if let Some(binding) = pqe_binding {
        return binding.is_admin();
    }
    let Some(user) = caller.filter(|u| !u.is_empty()) else {
        return false;
    };
    let owner = process_user();
    if user == owner {
        return true;
    }
    let groups = cached_unix_groups(user);
    groups.iter().any(|g| g == supergroup)
}

pub(crate) fn access_denied(message: impl Into<String>) -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.security.AccessControlException".into(),
        message: message.into(),
    }
}

/// Enforce method-level policy (admin superuser gate, deny-by-default unknown methods,
/// PQE role and DataNode UUID binding, and block-token key export restriction).
pub(crate) fn check_method_policy(
    method: &str,
    body: &[u8],
    caller: Option<&str>,
    pqe_binding: Option<&PeerBinding>,
    supergroup: &str,
    context_seen: bool,
) -> Result<(), HdfsError> {
    let class = classify_method(method);
    if class == MethodClass::Unknown {
        return Err(access_denied(format!(
            "method {method} is denied by NameNode RPC policy"
        )));
    }
    // Hadoop Server.processOneRpc rejects a normal RPC before the connection
    // context (Server.java: Connection context not established).
    // PQE binds identity at handshake, so it does not need that header.
    if !context_seen && pqe_binding.is_none() {
        return Err(access_denied(format!(
            "RPC connection context is required before calling {method}"
        )));
    }
    match class {
        MethodClass::AdminSuperuser => {
            if !is_caller_superuser(caller, pqe_binding, supergroup) {
                return Err(access_denied(format!(
                    "Access denied for user {}: superuser privilege is required for {method}",
                    caller.unwrap_or("<anonymous>")
                )));
            }
        }
        MethodClass::HaTransition => {
            if let Some(binding) = pqe_binding {
                if !(binding.is_admin() || binding.has_role(PeerRole::Zkfc)) {
                    return Err(access_denied(format!(
                        "PQE peer {} lacks admin or zkfc role for {method}",
                        binding.principal
                    )));
                }
            } else if !is_caller_superuser(caller, None, supergroup) {
                return Err(access_denied(format!(
                    "Access denied for user {}: superuser privilege is required for {method}",
                    caller.unwrap_or("<anonymous>")
                )));
            }
        }
        MethodClass::SafeMode => {
            let is_get = SetSafeModeRequestProto::decode(body)
                .ok()
                .is_some_and(|req| req.action == SafeModeActionProto::SafemodeGet as i32);
            if !is_get && !is_caller_superuser(caller, pqe_binding, supergroup) {
                return Err(access_denied(format!(
                    "Access denied for user {}: superuser privilege is required for setSafeMode",
                    caller.unwrap_or("<anonymous>")
                )));
            }
        }
        MethodClass::BlockKeys => {
            if let Some(binding) = pqe_binding {
                if !binding.has_role(PeerRole::DataNode) {
                    return Err(access_denied(format!(
                        "PQE peer {} lacks DataNode role required for getBlockKeys",
                        binding.principal
                    )));
                }
            } else if !is_caller_superuser(caller, None, supergroup) {
                return Err(access_denied(format!(
                    "Access denied for user {}: superuser privilege is required for getBlockKeys",
                    caller.unwrap_or("<anonymous>")
                )));
            }
        }
        MethodClass::Datanode => {
            if let Some(binding) = pqe_binding {
                if !binding.has_role(PeerRole::DataNode) {
                    return Err(access_denied(format!(
                        "PQE peer {} lacks DataNode role required for {method}",
                        binding.principal
                    )));
                }
                if let Some(uuid) = extract_datanode_uuid(method, body) {
                    if !binding.matches_node_id(&uuid) {
                        return Err(access_denied(format!(
                            "PQE peer {} is not bound to DataNode UUID {uuid}",
                            binding.principal
                        )));
                    }
                }
            }
        }
        MethodClass::ClientRead | MethodClass::ClientWrite => {}
        MethodClass::Unknown => unreachable!(),
    }
    Ok(())
}

fn extract_datanode_uuid(method: &str, body: &[u8]) -> Option<String> {
    let uuid = match method {
        "registerDatanode" => {
            RegisterDatanodeRequestProto::decode(body)
                .ok()?
                .registration
                .datanode_id
                .datanode_uuid
        }
        "sendHeartbeat" => {
            HeartbeatRequestProto::decode(body)
                .ok()?
                .registration
                .datanode_id
                .datanode_uuid
        }
        "blockReport" => {
            BlockReportRequestProto::decode(body)
                .ok()?
                .registration
                .datanode_id
                .datanode_uuid
        }
        "blockReceivedAndDeleted" => {
            BlockReceivedAndDeletedRequestProto::decode(body)
                .ok()?
                .registration
                .datanode_id
                .datanode_uuid
        }
        _ => return None,
    };
    if uuid.is_empty() {
        None
    } else {
        Some(uuid)
    }
}

/// Requested filesystem access mode for inode permission checking.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FsAccess {
    /// Ancestor traverse + read on target.
    Read,
    /// Ancestor traverse only (e.g. getFileInfo).
    Traverse,
    /// Ancestor traverse + write on parent directory (create, mkdirs, delete, rename).
    ParentWrite { check_sticky: bool },
    /// Ancestor traverse + write on target file (append, truncate, concat, addBlock, complete).
    FileWrite,
    /// Target owner or superuser (setPermission, setReplication).
    Owner,
    /// Superuser for owner change; owner + group member for group change (setOwner).
    SetOwner,
}

/// Enforce Hadoop POSIX inode permission checks for a ClientProtocol RPC.
pub(crate) fn check_client_rpc_permissions(
    nn: &crate::process::NameNodeProcess,
    method: &str,
    body: &[u8],
    caller: Option<&str>,
    pqe_binding: Option<&PeerBinding>,
    supergroup: &str,
) -> Result<(), HdfsError> {
    if !permissions_enabled() {
        return Ok(());
    }
    if is_caller_superuser(caller, pqe_binding, supergroup) {
        return Ok(());
    }
    let user = pqe_binding
        .map(|b| b.principal.as_str())
        .or(caller)
        .unwrap_or("");
    let groups = cached_unix_groups(user);
    match method {
        "getFileInfo" => {
            if let Ok(req) = GetFileInfoRequestProto::decode(body) {
                check_path_access(nn, &req.src, FsAccess::Traverse, user, &groups)?;
            }
        }
        "getFileLinkInfo" => {
            if let Ok(req) =
                hdfs_proto::vendor::hadoop::hdfs::GetFileLinkInfoRequestProto::decode(body)
            {
                check_path_access(nn, &req.src, FsAccess::Traverse, user, &groups)?;
            }
        }
        "isFileClosed" => {
            if let Ok(req) =
                hdfs_proto::vendor::hadoop::hdfs::IsFileClosedRequestProto::decode(body)
            {
                check_path_access(nn, &req.src, FsAccess::Traverse, user, &groups)?;
            }
        }
        "getLinkTarget" => {
            if let Ok(req) =
                hdfs_proto::vendor::hadoop::hdfs::GetLinkTargetRequestProto::decode(body)
            {
                check_path_access(nn, &req.path, FsAccess::Traverse, user, &groups)?;
            }
        }
        "getStoragePolicy" => {
            if let Ok(req) =
                hdfs_proto::vendor::hadoop::hdfs::GetStoragePolicyRequestProto::decode(body)
            {
                check_path_access(nn, &req.path, FsAccess::Read, user, &groups)?;
            }
        }
        "createSymlink" => {
            if let Ok(req) =
                hdfs_proto::vendor::hadoop::hdfs::CreateSymlinkRequestProto::decode(body)
            {
                check_path_access(
                    nn,
                    &req.link,
                    FsAccess::ParentWrite {
                        check_sticky: false,
                    },
                    user,
                    &groups,
                )?;
            }
        }
        "getListing" => {
            if let Ok(req) = GetListingRequestProto::decode(body) {
                check_path_access(nn, &req.src, FsAccess::Read, user, &groups)?;
            }
        }
        "getSnapshotListing" => {
            if let Ok(req) =
                hdfs_proto::vendor::hadoop::hdfs::GetSnapshotListingRequestProto::decode(body)
            {
                check_path_access(nn, &req.snapshot_root, FsAccess::Read, user, &groups)?;
            }
        }
        "getSnapshotDiffReport" | "getSnapshotDiffReportListing" => {
            if let Ok(req) =
                hdfs_proto::vendor::hadoop::hdfs::GetSnapshotDiffReportRequestProto::decode(body)
            {
                check_path_access(nn, &req.snapshot_root, FsAccess::Read, user, &groups)?;
            }
        }
        "getBlockLocations" => {
            if let Ok(req) = GetBlockLocationsRequestProto::decode(body) {
                check_path_access(nn, &req.src, FsAccess::Read, user, &groups)?;
            }
        }
        "getAclStatus" | "getXAttrs" | "listXAttrs" => {
            if let Ok(req) =
                hdfs_proto::vendor::hadoop::hdfs::GetAclStatusRequestProto::decode(body)
            {
                check_path_access(nn, &req.src, FsAccess::Read, user, &groups)?;
            } else if let Ok(req) =
                hdfs_proto::vendor::hadoop::hdfs::GetXAttrsRequestProto::decode(body)
            {
                check_path_access(nn, &req.src, FsAccess::Read, user, &groups)?;
            } else if let Ok(req) =
                hdfs_proto::vendor::hadoop::hdfs::ListXAttrsRequestProto::decode(body)
            {
                check_path_access(nn, &req.src, FsAccess::Read, user, &groups)?;
            }
        }
        "setStoragePolicy" => {
            if let Ok(req) =
                hdfs_proto::vendor::hadoop::hdfs::SetStoragePolicyRequestProto::decode(body)
            {
                if crate::storage_policy::is_superuser_only() {
                    return Err(access_denied(format!(
                        "Access denied for user {user}. Superuser privilege is required"
                    )));
                }
                check_path_access(nn, &req.src, FsAccess::FileWrite, user, &groups)?;
            }
        }
        "unsetStoragePolicy" => {
            if let Ok(req) =
                hdfs_proto::vendor::hadoop::hdfs::UnsetStoragePolicyRequestProto::decode(body)
            {
                if crate::storage_policy::is_superuser_only() {
                    return Err(access_denied(format!(
                        "Access denied for user {user}. Superuser privilege is required"
                    )));
                }
                check_path_access(nn, &req.src, FsAccess::FileWrite, user, &groups)?;
            }
        }
        "getErasureCodingPolicy" => {
            let req =
                hdfs_proto::vendor::hadoop::hdfs::GetErasureCodingPolicyRequestProto::decode(body)
                    .map_err(|_| access_denied("invalid getErasureCodingPolicy request"))?;
            // Reject immediately: the node may be promoted before dispatch.
            nn.require_readable(method)?;
            let (clean, _) = crate::encryption::strip_reserved_raw(&req.src);
            check_path_access(nn, clean, FsAccess::Read, user, &groups)?;
        }
        "setErasureCodingPolicy" => {
            let req =
                hdfs_proto::vendor::hadoop::hdfs::SetErasureCodingPolicyRequestProto::decode(body)
                    .map_err(|_| access_denied("invalid setErasureCodingPolicy request"))?;
            nn.require_active(method)?;
            let name = req.ec_policy_name.as_deref().unwrap_or("RS-6-3-1024k");
            // Hadoop FSDirErasureCodingOp resolves and validates the policy
            // before checking write access to the directory.
            crate::erasure_coding::get_enabled_by_name(nn.namespace(), name)?;
            check_path_access(nn, &req.src, FsAccess::FileWrite, user, &groups)?;
        }
        "unsetErasureCodingPolicy" => {
            let req =
                hdfs_proto::vendor::hadoop::hdfs::UnsetErasureCodingPolicyRequestProto::decode(
                    body,
                )
                .map_err(|_| access_denied("invalid unsetErasureCodingPolicy request"))?;
            nn.require_active(method)?;
            check_path_access(nn, &req.src, FsAccess::FileWrite, user, &groups)?;
        }
        "satisfyStoragePolicy" => {
            if let Ok(req) =
                hdfs_proto::vendor::hadoop::hdfs::SatisfyStoragePolicyRequestProto::decode(body)
            {
                check_path_access(nn, &req.src, FsAccess::FileWrite, user, &groups)?;
            }
        }
        "setTimes" | "setXAttr" | "removeXAttr" => {
            let src = hdfs_proto::vendor::hadoop::hdfs::SetTimesRequestProto::decode(body)
                .map(|req| req.src)
                .or_else(|_| {
                    hdfs_proto::vendor::hadoop::hdfs::SetXAttrRequestProto::decode(body)
                        .map(|req| req.src)
                })
                .or_else(|_| {
                    hdfs_proto::vendor::hadoop::hdfs::RemoveXAttrRequestProto::decode(body)
                        .map(|req| req.src)
                });
            if let Ok(src) = src {
                check_path_access(nn, &src, FsAccess::FileWrite, user, &groups)?;
            }
        }
        "createSnapshot" | "deleteSnapshot" | "renameSnapshot" => {
            if let Ok(req) =
                hdfs_proto::vendor::hadoop::hdfs::CreateSnapshotRequestProto::decode(body)
            {
                check_path_access(nn, &req.snapshot_root, FsAccess::Owner, user, &groups)?;
            }
        }
        "modifyAclEntries" | "removeAclEntries" | "removeDefaultAcl" | "removeAcl" | "setAcl" => {
            let src = hdfs_proto::vendor::hadoop::hdfs::SetAclRequestProto::decode(body)
                .map(|req| req.src)
                .or_else(|_| {
                    hdfs_proto::vendor::hadoop::hdfs::ModifyAclEntriesRequestProto::decode(body)
                        .map(|req| req.src)
                })
                .or_else(|_| {
                    hdfs_proto::vendor::hadoop::hdfs::RemoveAclEntriesRequestProto::decode(body)
                        .map(|req| req.src)
                })
                .or_else(|_| {
                    hdfs_proto::vendor::hadoop::hdfs::RemoveAclRequestProto::decode(body)
                        .map(|req| req.src)
                })
                .or_else(|_| {
                    hdfs_proto::vendor::hadoop::hdfs::RemoveDefaultAclRequestProto::decode(body)
                        .map(|req| req.src)
                });
            if let Ok(src) = src {
                check_path_access(nn, &src, FsAccess::Owner, user, &groups)?;
            }
        }
        "getContentSummary" => {
            if let Ok(req) = GetContentSummaryRequestProto::decode(body) {
                check_path_access(nn, &req.path, FsAccess::Read, user, &groups)?;
            }
        }
        "create" => {
            if let Ok(req) = CreateRequestProto::decode(body) {
                check_path_access(
                    nn,
                    &req.src,
                    FsAccess::ParentWrite {
                        check_sticky: false,
                    },
                    user,
                    &groups,
                )?;
            }
        }
        "mkdirs" => {
            if let Ok(req) = MkdirsRequestProto::decode(body) {
                check_path_access(
                    nn,
                    &req.src,
                    FsAccess::ParentWrite {
                        check_sticky: false,
                    },
                    user,
                    &groups,
                )?;
            }
        }
        "delete" => {
            if let Ok(req) = DeleteRequestProto::decode(body) {
                check_path_access(
                    nn,
                    &req.src,
                    FsAccess::ParentWrite { check_sticky: true },
                    user,
                    &groups,
                )?;
            }
        }
        "rename" => {
            if let Ok(req) = RenameRequestProto::decode(body) {
                check_path_access(
                    nn,
                    &req.src,
                    FsAccess::ParentWrite { check_sticky: true },
                    user,
                    &groups,
                )?;
                check_path_access(
                    nn,
                    &req.dst,
                    FsAccess::ParentWrite {
                        check_sticky: false,
                    },
                    user,
                    &groups,
                )?;
            }
        }
        "rename2" => {
            if let Ok(req) = Rename2RequestProto::decode(body) {
                check_path_access(
                    nn,
                    &req.src,
                    FsAccess::ParentWrite { check_sticky: true },
                    user,
                    &groups,
                )?;
                if req.move_to_trash.unwrap_or(false) {
                    check_delete_subtree(nn, &req.src, user, &groups)?;
                }
                check_path_access(
                    nn,
                    &req.dst,
                    FsAccess::ParentWrite {
                        check_sticky: false,
                    },
                    user,
                    &groups,
                )?;
            }
        }
        "append" => {
            if let Ok(req) = AppendRequestProto::decode(body) {
                check_path_access(nn, &req.src, FsAccess::FileWrite, user, &groups)?;
            }
        }
        "truncate" => {
            if let Ok(req) = TruncateRequestProto::decode(body) {
                check_path_access(nn, &req.src, FsAccess::FileWrite, user, &groups)?;
            }
        }
        "concat" => {
            if let Ok(req) = ConcatRequestProto::decode(body) {
                check_path_access(nn, &req.trg, FsAccess::FileWrite, user, &groups)?;
                for src in &req.srcs {
                    check_path_access(nn, src, FsAccess::Read, user, &groups)?;
                    check_path_access(
                        nn,
                        src,
                        FsAccess::ParentWrite { check_sticky: true },
                        user,
                        &groups,
                    )?;
                }
            }
        }
        "addBlock" => {
            if let Ok(req) = AddBlockRequestProto::decode(body) {
                check_path_access(nn, &req.src, FsAccess::FileWrite, user, &groups)?;
            }
        }
        "complete" => {
            if let Ok(req) = CompleteRequestProto::decode(body) {
                check_path_access(nn, &req.src, FsAccess::FileWrite, user, &groups)?;
            }
        }
        "abandonBlock" => {
            if let Ok(req) = AbandonBlockRequestProto::decode(body) {
                check_path_access(nn, &req.src, FsAccess::FileWrite, user, &groups)?;
            }
        }
        "recoverLease" => {
            if let Ok(req) = RecoverLeaseRequestProto::decode(body) {
                check_path_access(nn, &req.src, FsAccess::FileWrite, user, &groups)?;
            }
        }
        "fsync" => {
            if let Ok(req) = FsyncRequestProto::decode(body) {
                check_path_access(nn, &req.src, FsAccess::FileWrite, user, &groups)?;
            }
        }
        "setPermission" => {
            if let Ok(req) = SetPermissionRequestProto::decode(body) {
                check_path_access(nn, &req.src, FsAccess::Owner, user, &groups)?;
            }
        }
        "setReplication" => {
            if let Ok(req) = SetReplicationRequestProto::decode(body) {
                check_path_access(nn, &req.src, FsAccess::Owner, user, &groups)?;
            }
        }
        "setOwner" => {
            if let Ok(req) = SetOwnerRequestProto::decode(body) {
                if req.username.as_deref().is_some_and(|u| !u.is_empty()) {
                    return Err(access_denied(format!(
                        "Permission denied: user={user} is not a superuser; cannot change owner of {}",
                        req.src
                    )));
                }
                check_path_access(nn, &req.src, FsAccess::SetOwner, user, &groups)?;
                if let Some(new_group) = req.groupname.as_deref().filter(|g| !g.is_empty()) {
                    if !groups.iter().any(|g| g == new_group) {
                        return Err(access_denied(format!(
                            "Permission denied: user={user} does not belong to group {new_group}"
                        )));
                    }
                }
            }
        }
        "getQuotaUsage" => {
            if let Ok(req) =
                hdfs_proto::vendor::hadoop::hdfs::GetQuotaUsageRequestProto::decode(body)
            {
                check_path_mode(nn, &req.path, 0o5, user, &groups)?;
            }
        }
        "checkAccess" => {
            if let Ok(req) = hdfs_proto::vendor::hadoop::hdfs::CheckAccessRequestProto::decode(body)
            {
                let mode = crate::acl::fs_action_from_proto(req.mode).unwrap_or(0);
                check_path_mode(nn, &req.path, mode, user, &groups)?;
            }
        }
        "listCorruptFileBlocks" | "listOpenFiles"
            if !is_caller_superuser(caller, pqe_binding, supergroup) =>
        {
            return Err(access_denied(format!(
                "Access denied for user {}: superuser privilege is required for {method}",
                if user.is_empty() { "<anonymous>" } else { user }
            )));
        }
        _ => {}
    }
    Ok(())
}

/// Ancestor traverse plus `need` bits on the target, matching Hadoop checkPermission.
fn check_path_mode(
    nn: &crate::process::NameNodeProcess,
    path: &str,
    need: u8,
    user: &str,
    groups: &[String],
) -> Result<(), HdfsError> {
    check_path_access(nn, path, FsAccess::Traverse, user, groups)?;
    let clean = normalize_path(path);
    if let Ok(Some(st)) = nn.ui_status(&clean) {
        if need != 0 && !has_mode_bits(&st.owner, &st.group, st.mode, user, groups, u16::from(need))
        {
            return Err(access_denied(format!(
                "Permission denied: user={user}, access={}, inode=\"{clean}\":{}:{}:{}{}",
                access_name(u16::from(need)),
                st.owner,
                st.group,
                if st.kind == "DIRECTORY" { "d" } else { "-" },
                permission_symbol(st.mode),
            )));
        }
    }
    Ok(())
}

/// Check POSIX permissions on `path` for `user` and `groups`.
pub(crate) fn check_path_access(
    nn: &crate::process::NameNodeProcess,
    path: &str,
    access: FsAccess,
    user: &str,
    groups: &[String],
) -> Result<(), HdfsError> {
    let clean = normalize_path(path);
    // 1. Check traverse (0o1) on all existing strict ancestors.
    let ancestors = strict_ancestors(&clean);
    let mut deepest_existing_ancestor: Option<(String, crate::client::UiStatus)> = None;
    for anc in &ancestors {
        if let Ok(Some(st)) = nn.ui_status(anc) {
            if !has_mode_bits(&st.owner, &st.group, st.mode, user, groups, 0o1) {
                return Err(access_denied(format!(
                    "Permission denied: user={user}, access=EXECUTE, inode=\"{anc}\":{}:{}:{}{}",
                    st.owner,
                    st.group,
                    if st.kind == "DIRECTORY" { "d" } else { "-" },
                    permission_symbol(st.mode),
                )));
            }
            deepest_existing_ancestor = Some((anc.clone(), st));
        }
    }

    match access {
        FsAccess::Traverse => Ok(()),
        FsAccess::Read => {
            if let Ok(Some(st)) = nn.ui_status(&clean) {
                if !has_mode_bits(&st.owner, &st.group, st.mode, user, groups, 0o4) {
                    return Err(access_denied(format!(
                        "Permission denied: user={user}, access=READ, inode=\"{clean}\":{}:{}:{}{}",
                        st.owner,
                        st.group,
                        if st.kind == "DIRECTORY" { "d" } else { "-" },
                        permission_symbol(st.mode),
                    )));
                }
            }
            Ok(())
        }
        FsAccess::FileWrite => {
            if let Ok(Some(st)) = nn.ui_status(&clean) {
                if !has_mode_bits(&st.owner, &st.group, st.mode, user, groups, 0o2) {
                    return Err(access_denied(format!(
                        "Permission denied: user={user}, access=WRITE, inode=\"{clean}\":{}:{}:{}{}",
                st.owner, st.group, if st.kind == "DIRECTORY" { "d" } else { "-" }, permission_symbol(st.mode),
                    )));
                }
            }
            Ok(())
        }
        FsAccess::ParentWrite { check_sticky } => {
            if let Some((anc_path, parent)) = deepest_existing_ancestor {
                if !has_mode_bits(&parent.owner, &parent.group, parent.mode, user, groups, 0o2) {
                    return Err(access_denied(format!(
                        "Permission denied: user={user}, access=WRITE, inode=\"{anc_path}\":{}:{}:{}{}",
                parent.owner, parent.group, if parent.kind == "DIRECTORY" { "d" } else { "-" }, permission_symbol(parent.mode),
                    )));
                }
                if check_sticky && (parent.mode & 0o1000) != 0 && parent.owner != user {
                    if let Ok(Some(target)) = nn.ui_status(&clean) {
                        if target.owner != user {
                            return Err(access_denied(format!(
                                "Permission denied by sticky bit: user={user}, path='{clean}'"
                            )));
                        }
                    }
                }
            }
            Ok(())
        }
        FsAccess::Owner | FsAccess::SetOwner => {
            if let Ok(Some(st)) = nn.ui_status(&clean) {
                if st.owner != user {
                    return Err(access_denied(format!(
                        "Permission denied: user={user} is not the owner of '{clean}'"
                    )));
                }
            }
            Ok(())
        }
    }
}

/// Hadoop delete permission for rename-to-trash: ALL on the source directory
/// and every subdirectory that is non-empty or is the source itself, plus the
/// sticky-bit check on children of sticky directories.
fn check_delete_subtree(
    nn: &crate::process::NameNodeProcess,
    path: &str,
    user: &str,
    groups: &[String],
) -> Result<(), HdfsError> {
    let clean = normalize_path(path);
    let Some(root) = nn.ui_status(&clean).ok().flatten() else {
        return Ok(());
    };
    if root.kind != "DIRECTORY" {
        return Ok(());
    }
    let mut stack = vec![(clean.clone(), true)];
    while let Some((dir, is_root)) = stack.pop() {
        let children = nn.ui_listing(&dir).unwrap_or_default();
        if is_root || !children.is_empty() {
            if let Ok(Some(st)) = nn.ui_status(&dir) {
                if !has_mode_bits(&st.owner, &st.group, st.mode, user, groups, 0o7) {
                    return Err(access_denied(format!(
                        "Permission denied: user={user}, access=ALL, inode=\"{dir}\":{}:{}:{}{}",
                        st.owner,
                        st.group,
                        if st.kind == "DIRECTORY" { "d" } else { "-" },
                        permission_symbol(st.mode),
                    )));
                }
                if st.mode & 0o1000 != 0 && st.owner != user {
                    for child in &children {
                        if child.owner != user {
                            let child_path = join_child(&dir, &child.path_suffix);
                            return Err(access_denied(format!(
                                "Permission denied by sticky bit: user={user}, path=\"{child_path}\":{}:{}:{}{}, parent=\"{dir}\":{}:{}:d{}",
                                child.owner,
                                child.group,
                                if child.kind == "DIRECTORY" { "d" } else { "-" },
                                permission_symbol(child.mode),
                                st.owner,
                                st.group,
                                permission_symbol(st.mode),
                            )));
                        }
                    }
                }
            }
        }
        for child in children {
            if child.kind == "DIRECTORY" {
                stack.push((join_child(&dir, &child.path_suffix), false));
            }
        }
    }
    Ok(())
}

fn join_child(dir: &str, name: &str) -> String {
    if dir == "/" {
        format!("/{name}")
    } else {
        format!("{dir}/{name}")
    }
}

fn access_name(bits: u16) -> &'static str {
    match bits & 0o7 {
        0 => "NONE",
        1 => "EXECUTE",
        2 => "WRITE",
        3 => "WRITE_EXECUTE",
        4 => "READ",
        5 => "READ_EXECUTE",
        6 => "READ_WRITE",
        _ => "ALL",
    }
}

fn permission_symbol(mode: u16) -> String {
    let bit = |shift: u16, ch: char| if mode & (1 << shift) != 0 { ch } else { '-' };
    let mut s: Vec<char> = vec![
        bit(8, 'r'),
        bit(7, 'w'),
        bit(6, 'x'),
        bit(5, 'r'),
        bit(4, 'w'),
        bit(3, 'x'),
        bit(2, 'r'),
        bit(1, 'w'),
        bit(0, 'x'),
    ];
    if mode & 0o1000 != 0 {
        s[8] = if mode & 0o1 != 0 { 't' } else { 'T' };
    }
    s.into_iter().collect()
}

fn has_mode_bits(
    owner: &str,
    group: &str,
    mode: u16,
    user: &str,
    groups: &[String],
    needed: u16,
) -> bool {
    let shift = if !user.is_empty() && user == owner {
        6
    } else if !group.is_empty() && groups.iter().any(|g| g == group) {
        3
    } else {
        0
    };
    let granted = (mode >> shift) & 0o7;
    (granted & needed) == needed
}

fn normalize_path(path: &str) -> String {
    let trimmed = path.trim();
    if trimmed.is_empty() || trimmed == "/" {
        return "/".to_string();
    }
    let trimmed = trimmed.trim_end_matches('/');
    if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    }
}

fn strict_ancestors(clean: &str) -> Vec<String> {
    if clean == "/" {
        return Vec::new();
    }
    let mut out = vec!["/".to_string()];
    let mut cur = String::new();
    let parts: Vec<&str> = clean.trim_start_matches('/').split('/').collect();
    for part in &parts[..parts.len().saturating_sub(1)] {
        if part.is_empty() {
            continue;
        }
        cur.push('/');
        cur.push_str(part);
        out.push(cur.clone());
    }
    out
}

fn promotion_proof_path() -> Option<String> {
    if let Ok(path) = std::env::var("HDFS_NN_PROMOTION_TOKEN") {
        let path = path.trim().to_string();
        if !path.is_empty() {
            return Some(path);
        }
    }
    if let Some(path) = configured_promotion_path() {
        return Some(path);
    }
    default_promotion_proof_path()
}

fn configured_promotion_slot() -> &'static std::sync::Mutex<Option<String>> {
    static SLOT: OnceLock<std::sync::Mutex<Option<String>>> = OnceLock::new();
    SLOT.get_or_init(|| std::sync::Mutex::new(None))
}

/// Remember dfs.ha.zkfc.promotion-token so the NameNode reads the same file ZKFC writes.
pub fn set_promotion_token_path(path: Option<String>) {
    *configured_promotion_slot()
        .lock()
        .unwrap_or_else(|err| err.into_inner()) = path.filter(|value| !value.trim().is_empty());
}

fn configured_promotion_path() -> Option<String> {
    configured_promotion_slot()
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .clone()
}

/// Default ZKFC promotion file: private directory, name includes nameservice and id.
/// When those ids are not known here, use the newest promotion file in that directory.
fn default_promotion_proof_path() -> Option<String> {
    let owner = process_user();
    let owner = if owner.trim().is_empty() {
        "hdfs".to_string()
    } else {
        owner
    };
    let mut bases = Vec::new();
    if let Some(runtime) = std::env::var_os("XDG_RUNTIME_DIR").filter(|v| !v.is_empty()) {
        bases.push(PathBuf::from(runtime));
    }
    bases.push(std::env::temp_dir());
    let mut newest: Option<(std::time::SystemTime, PathBuf)> = None;
    for base in bases {
        let dir = base.join(format!("hdfs-zkfc-private-{owner}"));
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if !name.starts_with("hdfs-zkfc-") || !name.ends_with(".promotion") {
                continue;
            }
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if !meta.file_type().is_file() {
                continue;
            }
            let modified = meta.modified().unwrap_or(std::time::SystemTime::UNIX_EPOCH);
            if newest.as_ref().is_none_or(|(at, _)| modified >= *at) {
                newest = Some((modified, path));
            }
        }
    }
    newest.map(|(_, path)| path.to_string_lossy().into_owned())
}

fn consumed_promotions() -> &'static Mutex<HashSet<(u32, i64)>> {
    static USED: OnceLock<Mutex<HashSet<(u32, i64)>>> = OnceLock::new();
    USED.get_or_init(|| Mutex::new(HashSet::new()))
}

/// Under PQE, require a single-use ZooKeeper election promotion proof.
///
/// The proof file is the one ZKFC writes immediately before transitionToActive.
/// Its path is HDFS_NN_PROMOTION_TOKEN. An unset path denies promotion under PQE.
/// SIMPLE authentication does not use this proof.
pub(crate) fn verify_pqe_promotion_proof(
    pqe_binding: Option<&PeerBinding>,
) -> Result<(), HdfsError> {
    let Some(binding) = pqe_binding else {
        return Ok(());
    };
    if !(binding.has_role(PeerRole::Zkfc) || binding.is_admin()) {
        return Err(access_denied(format!(
            "PQE peer {} lacks zkfc/admin role for transitionToActive",
            binding.principal
        )));
    }
    let path =
        promotion_proof_path().ok_or_else(|| access_denied("missing ZooKeeper promotion proof"))?;
    let text = std::fs::read_to_string(&path).map_err(|err| {
        access_denied(format!(
            "missing ZooKeeper promotion proof at {path}: {err}"
        ))
    })?;
    let mut parts = text.split_whitespace();
    let generation: u32 = parts
        .next()
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| access_denied("malformed promotion proof generation"))?;
    let session_id: i64 = parts
        .next()
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| access_denied("malformed promotion proof session_id"))?;
    if session_id <= 0 {
        return Err(access_denied(
            "promotion proof has invalid ZooKeeper session_id",
        ));
    }
    let mut used = consumed_promotions()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if !used.insert((generation, session_id)) {
        return Err(access_denied(
            "ZooKeeper promotion proof has already been consumed (replay rejected)",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hdfs_pqe::TrustDomain;

    #[test]
    fn clear_group_cache_evicts_entries() {
        let user = process_user();
        let _ = cached_unix_groups(&user);
        assert!(group_cache().read().unwrap().contains_key(&user));
        clear_group_cache();
        assert!(group_cache().read().unwrap().is_empty());
    }

    #[test]
    fn absent_caller_never_maps_to_superuser() {
        assert!(!is_caller_superuser(None, None, "supergroup"));
        assert!(!is_caller_superuser(Some(""), None, "supergroup"));
    }

    #[test]
    fn admin_rpcs_are_gated_and_unknown_methods_denied() {
        for m in [
            "setSafeMode",
            "saveNamespace",
            "rollEditLog",
            "rollEdits",
            "refreshNodes",
            "setQuota",
            "getBlockKeys",
            "transitionToActive",
        ] {
            let body = if m == "setSafeMode" {
                SetSafeModeRequestProto {
                    action: SafeModeActionProto::SafemodeEnter as i32,
                    checked: None,
                }
                .encode_to_vec()
            } else {
                Vec::new()
            };
            assert!(
                check_method_policy(m, &body, Some("ordinary-user"), None, "supergroup", true)
                    .is_err(),
                "expected {m} to deny ordinary user"
            );
        }
        assert!(check_method_policy(
            "totallyUnknownRpc",
            &[],
            Some("hdfs"),
            None,
            "supergroup",
            true
        )
        .is_err());
    }

    #[test]
    fn pqe_role_and_uuid_binding_enforced() {
        let client = PeerBinding::new("alice", TrustDomain::Client, [PeerRole::Client]).unwrap();
        let dn = PeerBinding::new("dn1", TrustDomain::Daemon, [PeerRole::DataNode])
            .unwrap()
            .with_node_id("uuid-1");
        assert!(check_method_policy(
            "getBlockKeys",
            &[],
            Some("hdfs"),
            Some(&client),
            "supergroup",
            true
        )
        .is_err());
        assert!(check_method_policy(
            "getBlockKeys",
            &[],
            Some("alice"),
            Some(&dn),
            "supergroup",
            true
        )
        .is_ok());
        assert!(check_method_policy(
            "registerDatanode",
            &[],
            Some("hdfs"),
            Some(&client),
            "supergroup",
            true
        )
        .is_err());
        assert!(check_method_policy(
            "transitionToActive",
            &[],
            Some("hdfs"),
            Some(&client),
            "supergroup",
            true
        )
        .is_err());
    }

    #[test]
    fn bench_findings_rpc_policy_and_inode_permissions() {
        for method in [
            "getFileLinkInfo",
            "getStoragePolicies",
            "getStoragePolicy",
            "isFileClosed",
            "getLinkTarget",
        ] {
            assert_eq!(classify_method(method), MethodClass::ClientRead, "{method}");
            assert!(
                check_method_policy(method, &[], Some("alice"), None, "supergroup", true).is_ok(),
                "{method} should be allowed for authenticated client"
            );
            assert!(
                check_method_policy(method, &[], Some("alice"), None, "supergroup", false).is_err(),
                "{method} must still require connection context"
            );
        }
        assert_eq!(classify_method("createSymlink"), MethodClass::ClientWrite);
        assert!(check_method_policy(
            "createSymlink",
            &[],
            Some("alice"),
            None,
            "supergroup",
            true
        )
        .is_ok());

        let mut nn = crate::process::NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.mkdirs("/secret", 0o700).unwrap();
        nn.set_owner("/secret", Some("bob"), Some("bobgroup"))
            .unwrap();
        nn.create_with_options(
            "/secret/f",
            "c1",
            1,
            0o600,
            false,
            1_048_576,
            "127.0.0.1",
            false,
        )
        .unwrap();
        nn.set_owner("/secret/f", Some("bob"), Some("bobgroup"))
            .unwrap();
        nn.mkdirs("/open", 0o755).unwrap();
        nn.set_owner("/open", Some("bob"), Some("bobgroup"))
            .unwrap();
        nn.create_with_options(
            "/open/f",
            "c1",
            1,
            0o640,
            false,
            1_048_576,
            "127.0.0.1",
            false,
        )
        .unwrap();
        nn.set_owner("/open/f", Some("bob"), Some("bobgroup"))
            .unwrap();

        let fli_secret = hdfs_proto::vendor::hadoop::hdfs::GetFileLinkInfoRequestProto {
            src: "/secret/f".into(),
        }
        .encode_to_vec();
        assert!(check_client_rpc_permissions(
            &nn,
            "getFileLinkInfo",
            &fli_secret,
            Some("alice"),
            None,
            "supergroup"
        )
        .is_err());

        let fli_open = hdfs_proto::vendor::hadoop::hdfs::GetFileLinkInfoRequestProto {
            src: "/open/f".into(),
        }
        .encode_to_vec();
        assert!(check_client_rpc_permissions(
            &nn,
            "getFileLinkInfo",
            &fli_open,
            Some("alice"),
            None,
            "supergroup"
        )
        .is_ok());

        let closed_secret = hdfs_proto::vendor::hadoop::hdfs::IsFileClosedRequestProto {
            src: "/secret/f".into(),
        }
        .encode_to_vec();
        assert!(check_client_rpc_permissions(
            &nn,
            "isFileClosed",
            &closed_secret,
            Some("alice"),
            None,
            "supergroup"
        )
        .is_err());

        let link_secret = hdfs_proto::vendor::hadoop::hdfs::GetLinkTargetRequestProto {
            path: "/secret/f".into(),
        }
        .encode_to_vec();
        assert!(check_client_rpc_permissions(
            &nn,
            "getLinkTarget",
            &link_secret,
            Some("alice"),
            None,
            "supergroup"
        )
        .is_err());

        // getStoragePolicy requires Read on target; /open/f is 0o640 owned by bob so alice is denied.
        let sp_open_denied = hdfs_proto::vendor::hadoop::hdfs::GetStoragePolicyRequestProto {
            path: "/open/f".into(),
        }
        .encode_to_vec();
        assert!(check_client_rpc_permissions(
            &nn,
            "getStoragePolicy",
            &sp_open_denied,
            Some("alice"),
            None,
            "supergroup"
        )
        .is_err());
        assert!(check_client_rpc_permissions(
            &nn,
            "getStoragePolicy",
            &sp_open_denied,
            Some("bob"),
            None,
            "supergroup"
        )
        .is_ok());

        // createSymlink requires ParentWrite on link's parent (/open is 0o755 owned by bob -> alice denied, bob allowed).
        let sym_req = hdfs_proto::vendor::hadoop::hdfs::CreateSymlinkRequestProto {
            target: "/open/f".into(),
            link: "/open/link".into(),
            dir_perm: hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto { perm: 0o755 },
            create_parent: false,
        }
        .encode_to_vec();
        assert!(check_client_rpc_permissions(
            &nn,
            "createSymlink",
            &sym_req,
            Some("alice"),
            None,
            "supergroup"
        )
        .is_err());
        assert!(check_client_rpc_permissions(
            &nn,
            "createSymlink",
            &sym_req,
            Some("bob"),
            None,
            "supergroup"
        )
        .is_ok());
    }

    #[test]
    fn erasure_coding_permissions_cover_raw_paths_and_standby() {
        use hdfs_proto::vendor::hadoop::hdfs::{
            GetErasureCodingPolicyRequestProto, SetErasureCodingPolicyRequestProto,
            UnsetErasureCodingPolicyRequestProto,
        };
        let mut nn = crate::process::NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.mkdirs("/secret", 0o700).unwrap();
        nn.set_owner("/secret", Some("bob"), Some("bobgroup"))
            .unwrap();
        let call = |nn: &crate::process::NameNodeProcess, method: &str, body: &[u8], user: &str| {
            check_client_rpc_permissions(nn, method, body, Some(user), None, "supergroup")
        };
        for path in ["/secret", "/.reserved/raw/secret"] {
            let body = GetErasureCodingPolicyRequestProto { src: path.into() }.encode_to_vec();
            assert!(
                call(&nn, "getErasureCodingPolicy", &body, "alice").is_err(),
                "{path}"
            );
            assert!(
                call(&nn, "getErasureCodingPolicy", &body, "bob").is_ok(),
                "{path}"
            );
        }
        let set = SetErasureCodingPolicyRequestProto {
            src: "/secret".into(),
            ec_policy_name: Some("RS-6-3-1024k".into()),
        }
        .encode_to_vec();
        let unset = UnsetErasureCodingPolicyRequestProto {
            src: "/secret".into(),
        }
        .encode_to_vec();
        assert!(call(&nn, "setErasureCodingPolicy", &set, "alice").is_err());
        assert!(call(&nn, "unsetErasureCodingPolicy", &unset, "alice").is_err());
        assert!(call(&nn, "setErasureCodingPolicy", &set, "bob").is_ok());

        let standby = crate::process::NameNodeProcess::new();
        assert!(standby.require_active("test").is_err());
        let bad = SetErasureCodingPolicyRequestProto {
            src: "/secret".into(),
            ec_policy_name: Some("bogus".into()),
        }
        .encode_to_vec();
        let get = GetErasureCodingPolicyRequestProto {
            src: "/secret".into(),
        }
        .encode_to_vec();
        for (method, body) in [
            ("setErasureCodingPolicy", &bad),
            ("setErasureCodingPolicy", &set),
            ("unsetErasureCodingPolicy", &unset),
            ("getErasureCodingPolicy", &get),
        ] {
            match call(&standby, method, body, "alice") {
                Err(hdfs_proto::HdfsError::Remote { class, .. }) => {
                    assert_eq!(class, "org.apache.hadoop.ipc.StandbyException", "{method}");
                }
                other => panic!("standby must reject {method}: {other:?}"),
            }
        }

        for method in ["enableErasureCodingPolicy", "disableErasureCodingPolicy"] {
            assert!(
                check_method_policy(method, &[], Some("alice"), None, "supergroup", true).is_err(),
                "{method} must be superuser-only"
            );
        }
    }
}
