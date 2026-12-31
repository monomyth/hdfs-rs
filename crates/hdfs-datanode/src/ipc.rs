//! `ClientDatanodeProtocol` and `InterDatanodeProtocol` on this one port.
//! The connection header is `hrpc` version 9. Auth byte 0 is SIMPLE with no
//! SASL. Auth byte -33 is the SASL header a stock client sends when its
//! ticket holds a token. A simple-only server answers that negotiate with
//! SASL `SUCCESS`, and the client continues with ordinary RPC.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{OnceLock, RwLock};

static DN_PERMISSIONS_ENABLED: AtomicBool = AtomicBool::new(true);
static DN_SUPERGROUP: OnceLock<RwLock<String>> = OnceLock::new();

thread_local! {
    static DN_CONTEXT_SEEN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Install `dfs.permissions.enabled` and `dfs.permissions.superusergroup` for DataNode admin RPCs.
pub fn set_datanode_permission_policy(enabled: bool, supergroup: Option<&str>) {
    DN_PERMISSIONS_ENABLED.store(enabled, Ordering::Release);
    if let Some(group) = supergroup.map(str::trim).filter(|g| !g.is_empty()) {
        *DN_SUPERGROUP
            .get_or_init(|| RwLock::new("supergroup".to_string()))
            .write()
            .unwrap_or_else(|err| err.into_inner()) = group.to_string();
    }
}

fn dn_supergroup() -> String {
    DN_SUPERGROUP
        .get_or_init(|| RwLock::new("supergroup".to_string()))
        .read()
        .unwrap_or_else(|err| err.into_inner())
        .clone()
}

fn dn_user_groups(user: &str) -> Vec<String> {
    let Ok(output) = std::process::Command::new("id")
        .arg("-Gn")
        .arg(user)
        .output()
    else {
        return Vec::new();
    };
    String::from_utf8_lossy(&output.stdout)
        .split_whitespace()
        .map(str::to_string)
        .collect()
}

fn dn_admin_allowed(user: &str) -> bool {
    if !DN_PERMISSIONS_ENABLED.load(Ordering::Acquire) {
        return true;
    }
    if !DN_CONTEXT_SEEN.with(std::cell::Cell::get) {
        return false;
    }
    let user = if user.is_empty() {
        process_user()
    } else {
        user.to_string()
    };
    if user == process_user() {
        return true;
    }
    let group = dn_supergroup();
    dn_user_groups(&user).iter().any(|g| g == &group)
}

fn is_datanode_admin_method(method: &str) -> bool {
    matches!(
        method,
        "refreshNamenodes"
            | "deleteBlockPool"
            | "shutdownDatanode"
            | "evictWriters"
            | "triggerBlockReport"
            | "startReconfiguration"
            | "getReconfigurationStatus"
            | "listReconfigurableProperties"
            | "refreshServiceAcl"
            | "refreshUserToGroupsMappings"
            | "refreshSuperUserGroupsConfiguration"
            | "refreshCallQueue"
            | "refresh"
    )
}

// Hadoop RPC v9 server on `dfs.datanode.ipc.address`.
//
// A reader of an open file calls `getReplicaVisibleLength`. Lease recovery
// calls `initReplicaRecovery` and `updateReplicaUnderRecovery`. Local
// short-circuit clients call `getBlockLocalPathInfo`. Both use
use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;
use std::time::Duration;

use hdfs_proto::vendor::hadoop::common::{
    rpc_response_header_proto, rpc_sasl_proto, IpcConnectionContextProto, RequestHeaderProto,
    RpcRequestHeaderProto, RpcResponseHeaderProto, RpcSaslProto,
};
use hdfs_proto::vendor::hadoop::hdfs::{
    BlockProto, ExtendedBlockProto, GetBlockLocalPathInfoRequestProto,
    GetBlockLocalPathInfoResponseProto, RecoveringBlockProto, ReplicaStateProto,
};
use hdfs_proto::HdfsError;
use prost::Message;
use tracing::debug;

use crate::messages::Registration;
use crate::replica::ReplicaSet;
use crate::rpc::{
    read_frame, split_delimited, write_delimited_bytes, write_frame, CONNECTION_CONTEXT_CALL_ID,
    PING_CALL_ID, RPC_VERSION,
};
use crate::short_circuit::{locate_for_short_circuit, ShortCircuitConfig};

const REPLICA_NOT_FOUND: &str = "org.apache.hadoop.hdfs.server.datanode.ReplicaNotFoundException";
/// `AuthProtocol.NONE`.
const AUTH_NONE: u8 = 0;
/// `AuthProtocol.SASL`, Java byte -33.
const AUTH_SASL: u8 = -33i8 as u8;
/// `AuthProtocol.SASL.callId`. The SASL round trip uses this call id.
const SASL_CALL_ID: i32 = -33;

pub fn ipc_loop(
    listener: TcpListener,
    replicas: ReplicaSet,
    identity: Registration,
    config: ShortCircuitConfig,
) {
    ipc_loop_with_security(
        listener,
        replicas,
        identity,
        config,
        hdfs_pqe::current_rpc_security(),
    );
}

pub fn ipc_loop_with_security(
    listener: TcpListener,
    replicas: ReplicaSet,
    identity: Registration,
    config: ShortCircuitConfig,
    security: hdfs_pqe::RpcSecurity,
) {
    for conn in listener.incoming() {
        let Ok(stream) = conn else {
            continue;
        };
        let replicas = replicas.clone();
        let identity = identity.clone();
        let config = config.clone();
        let security = security.clone();
        let _ = thread::Builder::new()
            .name("ipc-call".into())
            .spawn(move || {
                if let Err(err) =
                    serve_connection_with_security(stream, &replicas, &identity, &config, &security)
                {
                    debug!(%err, "ipc connection closed");
                }
            });
    }
}

#[cfg_attr(not(test), allow(dead_code))]
pub fn serve_connection(
    stream: std::net::TcpStream,
    replicas: &ReplicaSet,
    identity: &Registration,
) -> Result<(), HdfsError> {
    serve_connection_with_config(stream, replicas, identity, &ShortCircuitConfig::default())
}

pub fn serve_connection_with_config(
    stream: std::net::TcpStream,
    replicas: &ReplicaSet,
    identity: &Registration,
    config: &ShortCircuitConfig,
) -> Result<(), HdfsError> {
    serve_connection_with_security(
        stream,
        replicas,
        identity,
        config,
        &hdfs_pqe::current_rpc_security(),
    )
}

pub fn serve_connection_with_security(
    mut stream: std::net::TcpStream,
    replicas: &ReplicaSet,
    identity: &Registration,
    config: &ShortCircuitConfig,
    security: &hdfs_pqe::RpcSecurity,
) -> Result<(), HdfsError> {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(60)));
    let mut preamble = [0u8; 7];
    stream
        .read_exact(&mut preamble)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if &preamble[0..4] != b"hrpc" || preamble[4] != RPC_VERSION {
        return Err(HdfsError::Protocol(
            "datanode ipc preamble is not hrpc version 9".into(),
        ));
    }
    if security.requires_pqe() {
        let (mut wrapped, binding) =
            hdfs_pqe::accept_server_stream_bound(stream, preamble[6], security)
                .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        let mut user = binding
            .as_ref()
            .map(|b| b.principal.clone())
            .unwrap_or_default();
        loop {
            let frame = match read_frame(&mut wrapped) {
                Ok(frame) => frame,
                Err(_) => return Ok(()),
            };
            handle_frame(
                &mut wrapped,
                &frame,
                replicas,
                identity,
                config,
                &mut user,
                binding.as_ref(),
            )?;
        }
    }
    if preamble[6] != AUTH_NONE && preamble[6] != AUTH_SASL {
        return Err(HdfsError::Protocol(format!(
            "datanode ipc auth protocol {} is not simple",
            preamble[6] as i8
        )));
    }
    DN_CONTEXT_SEEN.with(|seen| seen.set(false));
    let mut user = process_user();
    loop {
        let frame = match read_frame(&mut stream) {
            Ok(frame) => frame,
            Err(_) => return Ok(()),
        };
        handle_frame(
            &mut stream,
            &frame,
            replicas,
            identity,
            config,
            &mut user,
            None,
        )?;
    }
}

fn process_user() -> String {
    if let Ok(user) = std::env::var("HADOOP_USER_NAME") {
        if !user.is_empty() {
            return user;
        }
    }
    static OS_USER: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    OS_USER
        .get_or_init(|| {
            if let Ok(output) = std::process::Command::new("id").arg("-un").output() {
                if output.status.success() {
                    let name = String::from_utf8_lossy(&output.stdout).trim().to_string();
                    if !name.is_empty() {
                        return name;
                    }
                }
            }
            std::env::var("USER")
                .ok()
                .filter(|u| !u.is_empty())
                .or_else(|| std::env::var("LOGNAME").ok().filter(|u| !u.is_empty()))
                .unwrap_or_else(|| "hdfs".into())
        })
        .clone()
}

#[allow(clippy::too_many_arguments)]
fn handle_frame(
    stream: &mut impl Write,
    frame: &[u8],
    replicas: &ReplicaSet,
    identity: &Registration,
    config: &ShortCircuitConfig,
    user: &mut String,
    pqe_binding: Option<&hdfs_pqe::PeerBinding>,
) -> Result<(), HdfsError> {
    let (header_bytes, header_end) = split_delimited(frame)?;
    let header = RpcRequestHeaderProto::decode(header_bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(format!("RPC request header: {err}")))?;
    if header.call_id == SASL_CALL_ID {
        let sasl_buf = frame.get(header_end..).unwrap_or_default();
        return handle_sasl(stream, sasl_buf);
    }
    if header.call_id == PING_CALL_ID {
        write_success(stream, header.call_id, &[])?;
        return Ok(());
    }
    if header.call_id == CONNECTION_CONTEXT_CALL_ID {
        DN_CONTEXT_SEEN.with(|seen| seen.set(true));
        if pqe_binding.is_none() {
            if let Some(parsed) = connection_user(frame.get(header_end..).unwrap_or_default()) {
                *user = parsed;
            }
        }
        return Ok(());
    }
    if header.call_id < 0 {
        return Ok(());
    }
    let rest = frame.get(header_end..).unwrap_or_default();
    let (request_bytes, request_end) = split_delimited(rest)?;
    let request = RequestHeaderProto::decode(request_bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(format!("RPC request: {err}")))?;
    let body_buf = rest.get(request_end..).unwrap_or_default();
    let (body, _) = split_delimited(body_buf)?;
    if let Some(binding) = pqe_binding {
        let namenode_admin = matches!(
            request.method_name.as_str(),
            "refreshNamenodes"
                | "deleteBlockPool"
                | "shutdownDatanode"
                | "evictWriters"
                | "triggerBlockReport"
                | "startReconfiguration"
                | "refreshServiceAcl"
                | "refreshUserToGroupsMappings"
                | "refreshSuperUserGroupsConfiguration"
                | "refreshCallQueue"
                | "refresh"
        );
        if namenode_admin && !(binding.has_role(hdfs_pqe::PeerRole::NameNode) || binding.is_admin())
        {
            return write_failure(
                stream,
                header.call_id,
                IpcFailure::application(
                    "org.apache.hadoop.security.AccessControlException",
                    format!(
                        "PQE peer {} lacks NameNode or admin role required for {}",
                        binding.principal, request.method_name
                    ),
                ),
            );
        }
        if matches!(
            request.method_name.as_str(),
            "initReplicaRecovery" | "updateReplicaUnderRecovery"
        ) && !(binding.has_role(hdfs_pqe::PeerRole::DataNode)
            || binding.has_role(hdfs_pqe::PeerRole::NameNode))
        {
            return write_failure(
                stream,
                header.call_id,
                IpcFailure::application(
                    "org.apache.hadoop.security.AccessControlException",
                    format!(
                        "PQE peer {} lacks DataNode or NameNode role required for {}",
                        binding.principal, request.method_name
                    ),
                ),
            );
        }
    }
    if pqe_binding.is_none()
        && is_datanode_admin_method(&request.method_name)
        && !dn_admin_allowed(user)
    {
        return write_failure(
            stream,
            header.call_id,
            IpcFailure::application(
                "org.apache.hadoop.security.AccessControlException",
                format!(
                    "Access denied for user {user}: superuser privilege is required for {}",
                    request.method_name
                ),
            ),
        );
    }
    if request.method_name == "getReplicaVisibleLength" {
        match visible_length_for_peer(&body, replicas, pqe_binding) {
            Ok(bytes) => return write_success(stream, header.call_id, &bytes),
            Err(failure) => return write_failure(stream, header.call_id, failure),
        }
    }
    match dispatch(
        &request.method_name,
        &body,
        replicas,
        identity,
        config,
        user,
    ) {
        Ok(bytes) => write_success(stream, header.call_id, &bytes),
        Err(failure) => write_failure(stream, header.call_id, failure),
    }
}

fn connection_user(buf: &[u8]) -> Option<String> {
    let (bytes, _) = split_delimited(buf).ok()?;
    let context = IpcConnectionContextProto::decode(bytes.as_slice()).ok()?;
    context
        .user_info
        .and_then(|info| info.effective_user)
        .filter(|name| !name.is_empty())
}

/// Simple-only SASL. `NEGOTIATE` is answered with `SUCCESS`, which is how a
/// Hadoop server with only SIMPLE auth tells the client to stop negotiating.
fn handle_sasl(stream: &mut impl Write, buf: &[u8]) -> Result<(), HdfsError> {
    let (bytes, _) = split_delimited(buf)?;
    let message = match RpcSaslProto::decode(bytes.as_slice()) {
        Ok(message) => message,
        Err(err) => {
            return write_failure(
                stream,
                SASL_CALL_ID,
                IpcFailure::application("java.io.IOException", err.to_string()),
            );
        }
    };
    let state = rpc_sasl_proto::SaslState::try_from(message.state);
    match state {
        Ok(rpc_sasl_proto::SaslState::Negotiate) => {
            write_sasl(stream, rpc_sasl_proto::SaslState::Success)
        }
        Ok(rpc_sasl_proto::SaslState::Initiate) => {
            let method = message
                .auths
                .first()
                .map(|auth| auth.method.as_str())
                .unwrap_or("");
            if method == "SIMPLE" {
                Ok(())
            } else {
                write_failure(
                    stream,
                    SASL_CALL_ID,
                    IpcFailure::application(
                        "java.io.IOException",
                        format!("{method} authentication is not enabled"),
                    ),
                )
            }
        }
        Ok(rpc_sasl_proto::SaslState::Success)
        | Ok(rpc_sasl_proto::SaslState::Challenge)
        | Ok(rpc_sasl_proto::SaslState::Response)
        | Ok(rpc_sasl_proto::SaslState::Wrap)
        | Err(_) => write_failure(
            stream,
            SASL_CALL_ID,
            IpcFailure::application("java.io.IOException", "unsupported SASL state"),
        ),
    }
}

fn write_sasl(stream: &mut impl Write, state: rpc_sasl_proto::SaslState) -> Result<(), HdfsError> {
    let message = RpcSaslProto {
        version: None,
        state: state as i32,
        token: None,
        auths: Vec::new(),
    };
    write_rpc(
        stream,
        SASL_CALL_ID,
        rpc_response_header_proto::RpcStatusProto::Success as i32,
        None,
        None,
        None,
        &message.encode_to_vec(),
    )
}

fn dispatch(
    method: &str,
    body: &[u8],
    replicas: &ReplicaSet,
    identity: &Registration,
    config: &ShortCircuitConfig,
    user: &str,
) -> Result<Vec<u8>, IpcFailure> {
    match method {
        "getReplicaVisibleLength" => visible_length(body, replicas),
        "initReplicaRecovery" => init_recovery(body, replicas),
        "updateReplicaUnderRecovery" => update_recovery(body, replicas, identity),
        "getBlockLocalPathInfo" => block_local_path(body, replicas, config, user),
        "getBalancerBandwidth" => {
            let _ =
                hdfs_proto::vendor::hadoop::hdfs::GetBalancerBandwidthRequestProto::decode(body);
            Ok(
                hdfs_proto::vendor::hadoop::hdfs::GetBalancerBandwidthResponseProto {
                    bandwidth: replicas.balancer_bandwidth(),
                }
                .encode_to_vec(),
            )
        }
        "refreshNamenodes" => {
            let _ = hdfs_proto::vendor::hadoop::hdfs::RefreshNamenodesRequestProto::decode(body);
            replicas.refresh_namenodes();
            Ok(hdfs_proto::vendor::hadoop::hdfs::RefreshNamenodesResponseProto {}.encode_to_vec())
        }
        "deleteBlockPool" => {
            let req = hdfs_proto::vendor::hadoop::hdfs::DeleteBlockPoolRequestProto::decode(body)
                .map_err(|err| {
                IpcFailure::application("java.io.IOException", err.to_string())
            })?;
            if !identity.block_pool_id.is_empty() && req.block_pool == identity.block_pool_id {
                return Err(IpcFailure::application(
                    "java.io.IOException",
                    format!("Block pool {} is still active.", req.block_pool),
                ));
            }
            replicas
                .delete_block_pool(&req.block_pool, req.force)
                .map_err(|msg| IpcFailure::application("java.io.IOException", msg))?;
            Ok(hdfs_proto::vendor::hadoop::hdfs::DeleteBlockPoolResponseProto {}.encode_to_vec())
        }
        "shutdownDatanode" => {
            let req = hdfs_proto::vendor::hadoop::hdfs::ShutdownDatanodeRequestProto::decode(body)
                .map_err(|err| IpcFailure::application("java.io.IOException", err.to_string()))?;
            replicas.request_shutdown(req.for_upgrade);
            Ok(hdfs_proto::vendor::hadoop::hdfs::ShutdownDatanodeResponseProto {}.encode_to_vec())
        }
        "evictWriters" => {
            let _ = hdfs_proto::vendor::hadoop::hdfs::EvictWritersRequestProto::decode(body);
            replicas.evict_writers();
            Ok(hdfs_proto::vendor::hadoop::hdfs::EvictWritersResponseProto {}.encode_to_vec())
        }
        "getDatanodeInfo" => {
            let _ = hdfs_proto::vendor::hadoop::hdfs::GetDatanodeInfoRequestProto::decode(body);
            Ok(
                hdfs_proto::vendor::hadoop::hdfs::GetDatanodeInfoResponseProto {
                    local_info: hdfs_proto::vendor::hadoop::hdfs::DatanodeLocalInfoProto {
                        software_version: "3.5.0".into(),
                        config_version: "hdfs-rs".into(),
                        uptime: replicas.uptime_secs(),
                    },
                }
                .encode_to_vec(),
            )
        }
        "triggerBlockReport" => {
            let req =
                hdfs_proto::vendor::hadoop::hdfs::TriggerBlockReportRequestProto::decode(body)
                    .map_err(|err| {
                        IpcFailure::application("java.io.IOException", err.to_string())
                    })?;
            replicas.trigger_block_report(req.incremental, req.nn_address.as_deref());
            Ok(
                hdfs_proto::vendor::hadoop::hdfs::TriggerBlockReportResponseProto {}
                    .encode_to_vec(),
            )
        }
        "startReconfiguration" => {
            let _ =
                hdfs_proto::vendor::hadoop::hdfs::StartReconfigurationRequestProto::decode(body);
            replicas.start_reconfiguration();
            Ok(
                hdfs_proto::vendor::hadoop::hdfs::StartReconfigurationResponseProto {}
                    .encode_to_vec(),
            )
        }
        "getReconfigurationStatus" => {
            let _ = hdfs_proto::vendor::hadoop::hdfs::GetReconfigurationStatusRequestProto::decode(
                body,
            );
            let status = replicas.reconfiguration_status();
            Ok(
                hdfs_proto::vendor::hadoop::hdfs::GetReconfigurationStatusResponseProto {
                    start_time: status.start_time_ms,
                    end_time: status.end_time_ms,
                    changes: status
                        .changes
                        .into_iter()
                        .map(|c| {
                            hdfs_proto::vendor::hadoop::hdfs::GetReconfigurationStatusConfigChangeProto {
                                name: c.name,
                                old_value: c.old_value,
                                new_value: c.new_value,
                                error_message: c.error_message,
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
                    name: crate::replica::DN_RECONFIGURABLE_PROPERTIES
                        .iter()
                        .map(|s| (*s).to_string())
                        .collect(),
                }
                .encode_to_vec(),
            )
        }
        "refreshServiceAcl" => {
            let _ = hdfs_proto::vendor::hadoop::common::RefreshServiceAclRequestProto::decode(body);
            Ok(
                hdfs_proto::vendor::hadoop::common::RefreshServiceAclResponseProto {}
                    .encode_to_vec(),
            )
        }
        "refreshUserToGroupsMappings" => {
            let _ =
                hdfs_proto::vendor::hadoop::common::RefreshUserToGroupsMappingsRequestProto::decode(
                    body,
                );
            Ok(
                hdfs_proto::vendor::hadoop::common::RefreshUserToGroupsMappingsResponseProto {}
                    .encode_to_vec(),
            )
        }
        "refreshSuperUserGroupsConfiguration" => {
            let _ = hdfs_proto::vendor::hadoop::common::RefreshSuperUserGroupsConfigurationRequestProto::decode(body);
            Ok(
                hdfs_proto::vendor::hadoop::common::RefreshSuperUserGroupsConfigurationResponseProto {}
                    .encode_to_vec(),
            )
        }
        "refreshCallQueue" => {
            let _ = hdfs_proto::vendor::hadoop::common::RefreshCallQueueRequestProto::decode(body);
            Ok(
                hdfs_proto::vendor::hadoop::common::RefreshCallQueueResponseProto {}
                    .encode_to_vec(),
            )
        }
        "refresh" => {
            let req = hdfs_proto::vendor::hadoop::common::GenericRefreshRequestProto::decode(body)
                .map_err(|err| IpcFailure::application("java.io.IOException", err.to_string()))?;
            let id = req.identifier.as_deref().unwrap_or("");
            let (code, msg) = match id {
                "namenodes" => {
                    replicas.refresh_namenodes();
                    (0, "Refreshed NameNodes".to_string())
                }
                "callQueue" => (0, "Refreshed call queue".to_string()),
                other => (-1, format!("Identifier '{other}' is not registered")),
            };
            Ok(
                hdfs_proto::vendor::hadoop::common::GenericRefreshResponseCollectionProto {
                    responses: vec![
                        hdfs_proto::vendor::hadoop::common::GenericRefreshResponseProto {
                            exit_status: Some(code),
                            user_message: Some(msg),
                            sender_name: Some("DataNode".into()),
                        },
                    ],
                }
                .encode_to_vec(),
            )
        }
        _ => Err(IpcFailure::NoSuchMethod),
    }
}

fn block_local_path(
    body: &[u8],
    replicas: &ReplicaSet,
    config: &ShortCircuitConfig,
    user: &str,
) -> Result<Vec<u8>, IpcFailure> {
    if !config.allows_local_path(user) {
        return Err(IpcFailure::application(
            "org.apache.hadoop.security.AccessControlException",
            format!(
                "Can't continue with getBlockLocalPathInfo() authorization. The user {user} is not configured in dfs.block.local-path-access.user"
            ),
        ));
    }
    let request = GetBlockLocalPathInfoRequestProto::decode(body)
        .map_err(|err| IpcFailure::application("java.io.IOException", err.to_string()))?;
    if let Err(err) = crate::block_tokens::check_token(
        Some(&request.token),
        &request.block.pool_id,
        request.block.block_id,
        hdfs_pqe::AccessMode::READ,
    ) {
        return Err(IpcFailure::application(
            "org.apache.hadoop.security.AccessControlException",
            err,
        ));
    }
    let Some(replica) = locate_for_short_circuit(
        replicas,
        &request.block.pool_id,
        request.block.block_id,
        request.block.generation_stamp,
    ) else {
        return Err(IpcFailure::application(
            REPLICA_NOT_FOUND,
            format!("replica {} is not on this datanode", request.block.block_id),
        ));
    };
    let mut block = request.block;
    if replica.generation > block.generation_stamp {
        block.generation_stamp = replica.generation;
    }
    let local_path = replica
        .data
        .canonicalize()
        .unwrap_or(replica.data)
        .display()
        .to_string();
    let local_meta_path = replica
        .meta
        .canonicalize()
        .unwrap_or(replica.meta)
        .display()
        .to_string();
    Ok(GetBlockLocalPathInfoResponseProto {
        block,
        local_path,
        local_meta_path,
    }
    .encode_to_vec())
}

fn visible_length(body: &[u8], replicas: &ReplicaSet) -> Result<Vec<u8>, IpcFailure> {
    visible_length_for_peer(body, replicas, None)
}

/// Hadoop 3.5.0 DataNode.checkReadAccess: reading a replica's visible length
/// requires a READ block token when block tokens are enabled.
pub(crate) fn authorize_visible_length(
    replicas: &ReplicaSet,
    block: &ExtendedBlockProto,
    token: Option<&hdfs_proto::vendor::hadoop::common::TokenProto>,
    pqe: bool,
) -> Result<(), String> {
    let local = replicas.tokens_enabled();
    if !local && !crate::block_tokens::tokens_required() {
        return Ok(());
    }
    let Some(token) = token.filter(|t| !t.identifier.is_empty() || !t.password.is_empty()) else {
        if pqe {
            return Err("block access token is required for getReplicaVisibleLength".into());
        }
        // Stock Java clients send this token only through DIGEST-MD5 SASL,
        // which this DataNode does not support. Simple authentication does not
        // verify client identity, so allow a missing token there for compatibility.
        return Ok(());
    };
    if token.identifier.is_empty() || token.password.is_empty() {
        return Err("invalid block access token for getReplicaVisibleLength".into());
    }
    if local {
        return replicas.check_block_token(
            Some(token),
            &block.pool_id,
            block.block_id,
            hdfs_pqe::AccessMode::READ,
        );
    }
    crate::block_tokens::check_token(
        Some(token),
        &block.pool_id,
        block.block_id,
        hdfs_pqe::AccessMode::READ,
    )
}

fn visible_length_for_peer(
    body: &[u8],
    replicas: &ReplicaSet,
    pqe_binding: Option<&hdfs_pqe::PeerBinding>,
) -> Result<Vec<u8>, IpcFailure> {
    let request = GetReplicaVisibleLengthRequest::decode(body)
        .map_err(|err| IpcFailure::application("java.io.IOException", err.to_string()))?;
    let block = request.block.as_ref().ok_or_else(|| {
        IpcFailure::application(REPLICA_NOT_FOUND, "replica is not on this datanode")
    })?;
    let trusted_daemon = pqe_binding.is_some_and(|binding| {
        binding.has_role(hdfs_pqe::PeerRole::DataNode)
            || binding.has_role(hdfs_pqe::PeerRole::NameNode)
            || binding.is_admin()
    });
    if !trusted_daemon {
        authorize_visible_length(
            replicas,
            block,
            request.token.as_ref(),
            pqe_binding.is_some() || hdfs_pqe::current_rpc_security().requires_pqe(),
        )
        .map_err(|err| {
            IpcFailure::application("org.apache.hadoop.security.AccessControlException", err)
        })?;
    }
    let length = replica_length(replicas, block)?;
    Ok(GetReplicaVisibleLengthResponse {
        length: Some(length),
    }
    .encode_to_vec())
}

/// Ask DataNodes for the visible length of a block still being written.
/// Hadoop 3.5.0 DFSInputStream.readBlockLength tries each replica in order.
pub fn client_replica_visible_length(
    block: &ExtendedBlockProto,
    nodes: &[crate::data_xceiver::TransferNode],
    token: Option<&hdfs_proto::vendor::hadoop::common::TokenProto>,
) -> Result<u64, HdfsError> {
    use hdfs_proto::vendor::hadoop::hdfs::GetReplicaVisibleLengthResponseProto;
    use std::net::{TcpStream, ToSocketAddrs};

    if nodes.is_empty() {
        if block.num_bytes.unwrap_or(0) == 0 {
            return Ok(0);
        }
        return Err(HdfsError::Protocol(format!(
            "block {} under construction has no datanode",
            block.block_id
        )));
    }
    let body = GetReplicaVisibleLengthRequest {
        block: Some(block.clone()),
        token: token.cloned(),
    }
    .encode_to_vec();
    let mut missing = 0;
    let mut errors = Vec::new();
    for node in nodes {
        let host = if node.ip.is_empty() {
            &node.host
        } else {
            &node.ip
        };
        let result = (|| {
            let port = u16::try_from(node.ipc_port).map_err(|_| {
                HdfsError::Protocol(format!("invalid datanode IPC port {}", node.ipc_port))
            })?;
            let addrs = (host.as_str(), port)
                .to_socket_addrs()
                .map_err(|e| HdfsError::from_io(&e))?;
            let mut connected = None;
            let mut last = None;
            for addr in addrs {
                match TcpStream::connect_timeout(&addr, Duration::from_secs(5)) {
                    Ok(stream) => {
                        connected = Some(stream);
                        break;
                    }
                    Err(e) => last = Some(HdfsError::from_io(&e)),
                }
            }
            let stream = connected.ok_or_else(|| {
                last.unwrap_or_else(|| HdfsError::Protocol(format!("cannot connect to {host}")))
            })?;
            let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
            let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
            let _ = stream.set_nodelay(true);
            let mut rpc = crate::rpc::RpcClient::handshake(
                stream,
                &process_user(),
                [0x56; 16],
                "org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol",
                // The protobuf protocol version on the wire is 1.
                1,
            )?;
            let response = rpc.call("getReplicaVisibleLength", &body)?;
            let response = GetReplicaVisibleLengthResponseProto::decode(response.as_slice())
                .map_err(|e| HdfsError::Protocol(format!("getReplicaVisibleLength decode: {e}")))?;
            Ok(response.length)
        })();
        match result {
            Ok(length) => return Ok(length),
            Err(HdfsError::Remote { class, message }) if class == REPLICA_NOT_FOUND => {
                missing += 1;
                errors.push(message);
            }
            Err(e) => errors.push(e.to_string()),
        }
    }
    if missing == nodes.len() {
        // The writer may still be creating the pipeline.
        return Ok(0);
    }
    Err(HdfsError::Protocol(format!(
        "could not obtain visible length of block {}: {}",
        block.block_id,
        errors.join("; ")
    )))
}

const RECOVERY_IN_PROGRESS: &str = "org.apache.hadoop.hdfs.protocol.RecoveryInProgressException";

fn init_recovery(body: &[u8], replicas: &ReplicaSet) -> Result<Vec<u8>, IpcFailure> {
    let request = InitReplicaRecoveryRequest::decode(body)
        .map_err(|err| IpcFailure::application("java.io.IOException", err.to_string()))?;
    let Some(recovering) = request.block else {
        return Ok(InitReplicaRecoveryResponse {
            replica_found: Some(false),
            state: None,
            block: None,
        }
        .encode_to_vec());
    };
    let b = &recovering.block.b;
    match replicas.init_replica_recovery(
        b.block_id,
        &b.pool_id,
        b.generation_stamp,
        recovering.new_gen_stamp,
    ) {
        Ok(info) => Ok(InitReplicaRecoveryResponse {
            replica_found: Some(true),
            state: Some(info.state),
            block: Some(BlockProto {
                block_id: b.block_id,
                gen_stamp: info.generation,
                num_bytes: Some(info.length),
            }),
        }
        .encode_to_vec()),
        Err(crate::replica::RecoveryError::NotFound) => Ok(InitReplicaRecoveryResponse {
            replica_found: Some(false),
            state: None,
            block: None,
        }
        .encode_to_vec()),
        Err(crate::replica::RecoveryError::RecoveryInProgress(msg)) => {
            Err(IpcFailure::application(RECOVERY_IN_PROGRESS, msg))
        }
        Err(crate::replica::RecoveryError::Io(msg)) => {
            Err(IpcFailure::application("java.io.IOException", msg))
        }
    }
}

fn update_recovery(
    body: &[u8],
    replicas: &ReplicaSet,
    identity: &Registration,
) -> Result<Vec<u8>, IpcFailure> {
    let request = UpdateReplicaUnderRecoveryRequest::decode(body)
        .map_err(|err| IpcFailure::application("java.io.IOException", err.to_string()))?;
    let block = request.block.as_ref().ok_or_else(|| {
        IpcFailure::application(REPLICA_NOT_FOUND, "replica is not on this datanode")
    })?;
    let new_block_id = request.new_block_id.filter(|&id| id != 0);
    let recovery_id = request.recovery_id.unwrap_or(0);
    let new_length = request.new_length.unwrap_or(0);
    let updated = replicas
        .update_replica_under_recovery(
            block.block_id,
            &block.pool_id,
            block.num_bytes,
            recovery_id,
            new_block_id,
            new_length,
            true,
        )
        .map_err(|err| match err {
            crate::replica::RecoveryError::NotFound => IpcFailure::application(
                REPLICA_NOT_FOUND,
                format!("replica {} is not on this datanode", block.block_id),
            ),
            crate::replica::RecoveryError::RecoveryInProgress(msg) => {
                IpcFailure::application(RECOVERY_IN_PROGRESS, msg)
            }
            crate::replica::RecoveryError::Io(msg) => {
                IpcFailure::application("java.io.IOException", msg)
            }
        })?;
    replicas.publish(crate::BlockEvent {
        block_id: updated.block_id,
        generation: updated.generation,
        num_bytes: updated.length,
        change: crate::BlockChange::Received,
        block_pool_id: updated.block_pool_id.clone(),
    });
    Ok(UpdateReplicaUnderRecoveryResponse {
        storage_uuid: Some(identity.storage_uuid.clone()),
    }
    .encode_to_vec())
}

fn replica_length(replicas: &ReplicaSet, block: &ExtendedBlockProto) -> Result<u64, IpcFailure> {
    let Some(replica) = replicas.locate(block.block_id) else {
        return Err(IpcFailure::application(
            REPLICA_NOT_FOUND,
            format!("replica {} is not on this datanode", block.block_id),
        ));
    };
    if replica.block_pool_id.is_empty() || replica.block_pool_id != block.pool_id {
        return Err(IpcFailure::application(
            REPLICA_NOT_FOUND,
            format!("replica {} is not on this datanode", block.block_id),
        ));
    }
    if replica.generation < block.generation_stamp {
        return Err(IpcFailure::application(
            "java.io.IOException",
            "replica generation stamp is older than the request",
        ));
    }
    Ok(replica.length)
}

fn write_success(stream: &mut impl Write, call_id: i32, body: &[u8]) -> Result<(), HdfsError> {
    write_rpc(
        stream,
        call_id,
        rpc_response_header_proto::RpcStatusProto::Success as i32,
        None,
        None,
        None,
        body,
    )
}

fn write_failure(
    stream: &mut impl Write,
    call_id: i32,
    failure: IpcFailure,
) -> Result<(), HdfsError> {
    let (class, message, detail) = match failure {
        IpcFailure::NoSuchMethod => (
            None,
            Some("no such method".to_string()),
            Some(rpc_response_header_proto::RpcErrorCodeProto::ErrorNoSuchMethod as i32),
        ),
        IpcFailure::Application { class, message } => (
            Some(class),
            Some(message),
            Some(rpc_response_header_proto::RpcErrorCodeProto::ErrorApplication as i32),
        ),
    };
    write_rpc(
        stream,
        call_id,
        rpc_response_header_proto::RpcStatusProto::Error as i32,
        class,
        message,
        detail,
        &[],
    )
}

fn write_rpc(
    stream: &mut impl Write,
    call_id: i32,
    status: i32,
    class: Option<String>,
    message: Option<String>,
    detail: Option<i32>,
    body: &[u8],
) -> Result<(), HdfsError> {
    let mut payload = Vec::new();
    RpcResponseHeaderProto {
        call_id: call_id as u32,
        status,
        server_ipc_version_num: Some(u32::from(RPC_VERSION)),
        exception_class_name: class,
        error_msg: message,
        error_detail: detail,
        client_id: None,
        retry_count: None,
        state_id: None,
        router_federated_state: None,
    }
    .encode_length_delimited(&mut payload)
    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    write_delimited_bytes(&mut payload, body);
    write_frame(stream, &payload)?;
    stream
        .flush()
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(())
}

#[derive(Debug)]
enum IpcFailure {
    NoSuchMethod,
    Application { class: String, message: String },
}

impl IpcFailure {
    fn application(class: &str, message: impl Into<String>) -> Self {
        Self::Application {
            class: class.to_string(),
            message: message.into(),
        }
    }
}

#[derive(Clone, PartialEq, Message)]
struct GetReplicaVisibleLengthRequest {
    #[prost(message, optional, tag = "1")]
    block: Option<ExtendedBlockProto>,
    /// Optional extension carrying the block token over PQE or to a Rust
    /// DataNode. Hadoop ignores this unknown field.
    #[prost(message, optional, tag = "100")]
    token: Option<hdfs_proto::vendor::hadoop::common::TokenProto>,
}

#[derive(Clone, PartialEq, Message)]
struct GetReplicaVisibleLengthResponse {
    #[prost(uint64, optional, tag = "1")]
    length: Option<u64>,
}

#[derive(Clone, PartialEq, Message)]
struct InitReplicaRecoveryRequest {
    #[prost(message, optional, tag = "1")]
    block: Option<RecoveringBlockProto>,
}

#[derive(Clone, PartialEq, Message)]
struct InitReplicaRecoveryResponse {
    #[prost(bool, optional, tag = "1")]
    replica_found: Option<bool>,
    #[prost(int32, optional, tag = "2")]
    state: Option<i32>,
    #[prost(message, optional, tag = "3")]
    block: Option<BlockProto>,
}

#[derive(Clone, PartialEq, Message)]
struct UpdateReplicaUnderRecoveryRequest {
    #[prost(message, optional, tag = "1")]
    block: Option<ExtendedBlockProto>,
    #[prost(uint64, optional, tag = "2")]
    recovery_id: Option<u64>,
    #[prost(uint64, optional, tag = "3")]
    new_length: Option<u64>,
    #[prost(uint64, optional, tag = "4")]
    new_block_id: Option<u64>,
}

#[derive(Clone, PartialEq, Message)]
struct UpdateReplicaUnderRecoveryResponse {
    #[prost(string, optional, tag = "1")]
    storage_uuid: Option<String>,
}

/// Error from phase 1 (`initReplicaRecovery`) on a peer DataNode.
pub(crate) enum PeerInitError {
    RecoveryInProgress(String),
    Io(HdfsError),
}

/// Live `InterDatanodeProtocol` session after `initReplicaRecovery`.
pub(crate) struct PeerRecoverySession {
    rpc: crate::rpc::RpcClient<std::net::TcpStream>,
    pub target: crate::commands::RecoveryTarget,
    /// Original replica state reported by the peer: 0 FINALIZED, 1 RBW, 2 RWR.
    pub state: i32,
    /// Generation stamp reported by `initReplicaRecovery` (`rInfo`).
    pub generation: u64,
    /// Bytes on disk reported by `initReplicaRecovery` (`rInfo`).
    pub length: u64,
}

impl PeerRecoverySession {
    /// Complete phase 2 (`updateReplicaUnderRecovery`) at the agreed `new_length`.
    /// Sends `new ExtendedBlock(bpid, rInfo)` matching `BlockRecoveryWorker.java:86`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn update(
        mut self,
        pool_id: &str,
        block_id: u64,
        new_generation: u64,
        new_length: u64,
        truncate_block: Option<&crate::commands::TruncateBlockTarget>,
    ) -> Result<String, HdfsError> {
        let update_req = UpdateReplicaUnderRecoveryRequest {
            block: Some(ExtendedBlockProto {
                pool_id: pool_id.to_string(),
                block_id,
                generation_stamp: self.generation,
                num_bytes: Some(self.length),
            }),
            recovery_id: Some(new_generation),
            new_length: Some(new_length),
            new_block_id: truncate_block.map(|tb| tb.block_id),
        };
        let update_bytes = self
            .rpc
            .call("updateReplicaUnderRecovery", &update_req.encode_to_vec())?;
        let update_resp = UpdateReplicaUnderRecoveryResponse::decode(update_bytes.as_slice())
            .map_err(|err| {
                HdfsError::Protocol(format!("updateReplicaUnderRecovery decode: {err}"))
            })?;
        Ok(update_resp
            .storage_uuid
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| self.target.storage_id.clone()))
    }
}

/// Phase 1 of peer block recovery: connect with bounded timeout and run
/// `initReplicaRecovery` over `InterDatanodeProtocol`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn init_peer_replica_recovery(
    target: &crate::commands::RecoveryTarget,
    pool_id: &str,
    block_id: u64,
    old_generation: u64,
    old_bytes: u64,
    new_generation: u64,
    truncate_block: Option<&crate::commands::TruncateBlockTarget>,
) -> Result<Option<PeerRecoverySession>, PeerInitError> {
    use hdfs_proto::vendor::hadoop::common::TokenProto;
    use hdfs_proto::vendor::hadoop::hdfs::LocatedBlockProto;
    use std::net::{TcpStream, ToSocketAddrs};
    use std::time::Duration;

    let addr = format!("{}:{}", target.ip_addr, target.ipc_port);
    let socket = addr
        .to_socket_addrs()
        .map_err(|err| {
            PeerInitError::Io(HdfsError::Protocol(format!(
                "inter-dn resolve {addr}: {err}"
            )))
        })?
        .next()
        .ok_or_else(|| {
            PeerInitError::Io(HdfsError::Protocol(format!("inter-dn bad address {addr}")))
        })?;
    let stream = TcpStream::connect_timeout(&socket, Duration::from_secs(10)).map_err(|err| {
        PeerInitError::Io(HdfsError::Protocol(format!(
            "inter-dn connect {addr}: {err}"
        )))
    })?;
    // Hadoop's inter-DataNode proxy uses dfs.client.socket-timeout (60 s).
    // updateReplicaUnderRecovery rewrites checksums of up to a full block,
    // which can take well over 15 s on a slow CHIP board.
    let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(60)));
    let client_id = [0x44u8; 16];
    let mut rpc = crate::rpc::RpcClient::handshake(
        stream,
        "hdfs",
        client_id,
        "org.apache.hadoop.hdfs.server.protocol.InterDatanodeProtocol",
        1,
    )
    .map_err(PeerInitError::Io)?;
    let init_req = InitReplicaRecoveryRequest {
        block: Some(RecoveringBlockProto {
            new_gen_stamp: new_generation,
            block: LocatedBlockProto {
                b: ExtendedBlockProto {
                    pool_id: pool_id.to_string(),
                    block_id,
                    generation_stamp: old_generation,
                    num_bytes: Some(old_bytes),
                },
                offset: 0,
                locs: Vec::new(),
                corrupt: false,
                block_token: TokenProto {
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
            },
            truncate_block: truncate_block.map(|tb| BlockProto {
                block_id: tb.block_id,
                gen_stamp: tb.generation,
                num_bytes: Some(tb.num_bytes),
            }),
            ec_policy: None,
            block_indices: None,
        }),
    };
    let init_bytes = rpc
        .call("initReplicaRecovery", &init_req.encode_to_vec())
        .map_err(|err| match &err {
            HdfsError::Remote { class, message }
                if class.contains("RecoveryInProgressException") =>
            {
                PeerInitError::RecoveryInProgress(message.clone())
            }
            _ => PeerInitError::Io(err),
        })?;
    let init_resp = InitReplicaRecoveryResponse::decode(init_bytes.as_slice()).map_err(|err| {
        PeerInitError::Io(HdfsError::Protocol(format!(
            "initReplicaRecovery decode: {err}"
        )))
    })?;
    if !init_resp.replica_found.unwrap_or(false) {
        return Ok(None);
    }
    // Keep RWR distinct from RBW: BlockRecoveryWorker.syncBlock picks the
    // best state and only replicas in that state set the synced length.
    let state = init_resp.state.unwrap_or(ReplicaStateProto::Rbw as i32);
    let generation = init_resp
        .block
        .as_ref()
        .map(|b| b.gen_stamp)
        .unwrap_or(old_generation);
    let length = init_resp.block.and_then(|b| b.num_bytes).unwrap_or(0);
    Ok(Some(PeerRecoverySession {
        rpc,
        target: target.clone(),
        state,
        generation,
        length,
    }))
}

/// Coordinate `initReplicaRecovery` + `updateReplicaUnderRecovery` on a peer
/// DataNode over `InterDatanodeProtocol`.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn recover_peer_replica(
    target: &crate::commands::RecoveryTarget,
    pool_id: &str,
    block_id: u64,
    old_generation: u64,
    old_bytes: u64,
    new_generation: u64,
    new_length: u64,
    truncate_block: Option<&crate::commands::TruncateBlockTarget>,
) -> Result<String, HdfsError> {
    let session = init_peer_replica_recovery(
        target,
        pool_id,
        block_id,
        old_generation,
        old_bytes,
        new_generation,
        truncate_block,
    )
    .map_err(|err| match err {
        PeerInitError::RecoveryInProgress(msg) => HdfsError::Remote {
            class: RECOVERY_IN_PROGRESS.into(),
            message: msg,
        },
        PeerInitError::Io(e) => e,
    })?
    .ok_or_else(|| {
        HdfsError::Protocol(format!(
            "peer {} does not hold replica {block_id}",
            target.uuid
        ))
    })?;
    session.update(
        pool_id,
        block_id,
        new_generation,
        new_length,
        truncate_block,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::io::Write;
    use std::net::TcpStream;

    use hdfs_proto::vendor::hadoop::common::{rpc_request_header_proto, RpcKindProto, TokenProto};
    use hdfs_proto::vendor::hadoop::hdfs::LocatedBlockProto;

    use crate::java_layout::ReplicaState;
    use crate::messages::Registration;
    use crate::replica::ReplicaSet;
    use crate::rpc::RpcClient;
    use crate::storage::BlockStorage;

    fn registration(storage_uuid: &str, pool: &str) -> Registration {
        Registration {
            ip_addr: "127.0.0.1".into(),
            hostname: "localhost".into(),
            uuid: "dn".into(),
            xfer_port: 0,
            info_port: 0,
            ipc_port: 0,
            layout_version: 0,
            namespace_id: 0,
            cluster_id: String::new(),
            ctime: 0,
            block_pool_id: pool.into(),
            storage_uuid: storage_uuid.into(),
            storage_type: 1,
        }
    }

    #[test]
    fn client_queries_visible_length_and_tries_another_datanode() {
        let dir =
            std::env::temp_dir().join(format!("hdfs-rs-visible-client-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let ident = registration(&sample.storage_id, &sample.pool_id);
        let server = thread::spawn(move || {
            for _ in 0..3 {
                let (sock, _) = listener.accept().unwrap();
                let _ = serve_connection(sock, &replicas, &ident);
            }
        });
        let node = crate::data_xceiver::TransferNode {
            ip: "127.0.0.1".into(),
            host: "localhost".into(),
            uuid: "dn".into(),
            xfer_port: 0,
            info_port: 0,
            ipc_port: u32::from(port),
        };
        let mut block = ExtendedBlockProto {
            pool_id: sample.pool_id.clone(),
            block_id: 42,
            generation_stamp: 1001,
            num_bytes: Some(0),
        };
        let unavailable = {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let down = crate::data_xceiver::TransferNode {
            ip: "127.0.0.1".into(),
            host: "localhost".into(),
            uuid: "down".into(),
            xfer_port: 0,
            info_port: 0,
            ipc_port: u32::from(unavailable),
        };
        assert_eq!(
            client_replica_visible_length(&block, &[down, node], None).unwrap(),
            b"rbw-replica".len() as u64
        );

        let node = crate::data_xceiver::TransferNode {
            ip: "127.0.0.1".into(),
            host: "localhost".into(),
            uuid: "dn".into(),
            xfer_port: 0,
            info_port: 0,
            ipc_port: u32::from(port),
        };
        block.generation_stamp = 1002;
        assert!(client_replica_visible_length(&block, std::slice::from_ref(&node), None).is_err());

        block.block_id = 99999;
        block.generation_stamp = 1001;
        assert_eq!(
            client_replica_visible_length(&block, &[node], None).unwrap(),
            0
        );
        assert_eq!(client_replica_visible_length(&block, &[], None).unwrap(), 0);
        block.num_bytes = Some(5);
        assert!(client_replica_visible_length(&block, &[], None).is_err());

        server.join().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn ipc_returns_the_visible_length_and_recovers_one_rbw_meta() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-ipc-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let before = fs::read(&sample.existing_data).unwrap();
        let before_meta = fs::read(&sample.existing_meta).unwrap();
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let replicas_bg = replicas.clone();
        let ident = registration(&sample.storage_id, &sample.pool_id);
        let server = thread::spawn(move || {
            let (sock, _) = listener.accept().unwrap();
            serve_connection(sock, &replicas_bg, &ident).unwrap();
        });
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let mut rpc = RpcClient::handshake(
            &mut client,
            "hdfs",
            [0; 16],
            "org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol",
            1,
        )
        .unwrap();
        let length = GetReplicaVisibleLengthResponse::decode(
            rpc.call(
                "getReplicaVisibleLength",
                &GetReplicaVisibleLengthRequest {
                    block: Some(ExtendedBlockProto {
                        pool_id: sample.pool_id.clone(),
                        block_id: 42,
                        generation_stamp: 1001,
                        num_bytes: None,
                    }),
                    token: None,
                }
                .encode_to_vec(),
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap();
        assert_eq!(length.length, Some(b"rbw-replica".len() as u64));

        replicas.set_balancer_bandwidth(12345);
        let bandwidth =
            hdfs_proto::vendor::hadoop::hdfs::GetBalancerBandwidthResponseProto::decode(
                rpc.call(
                    "getBalancerBandwidth",
                    &hdfs_proto::vendor::hadoop::hdfs::GetBalancerBandwidthRequestProto {}
                        .encode_to_vec(),
                )
                .unwrap()
                .as_slice(),
            )
            .unwrap();
        assert_eq!(bandwidth.bandwidth, 12345);

        let init = InitReplicaRecoveryResponse::decode(
            rpc.call(
                "initReplicaRecovery",
                &InitReplicaRecoveryRequest {
                    block: Some(RecoveringBlockProto {
                        new_gen_stamp: 1005,
                        block: LocatedBlockProto {
                            b: ExtendedBlockProto {
                                pool_id: sample.pool_id.clone(),
                                block_id: 42,
                                generation_stamp: 1001,
                                num_bytes: Some(0),
                            },
                            offset: 0,
                            locs: Vec::new(),
                            corrupt: false,
                            block_token: TokenProto {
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
                        },
                        truncate_block: None,
                        ec_policy: None,
                        block_indices: None,
                    }),
                }
                .encode_to_vec(),
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap();
        assert_eq!(init.replica_found, Some(true));
        // Block 42 was in rbw/ before this ReplicaSet started, so Hadoop
        // reports it as RWR (BlockPoolSlice loads restart rbw replicas as RWR).
        assert_eq!(init.state, Some(ReplicaStateProto::Rwr as i32));
        let found = init.block.unwrap();
        assert_eq!(found.gen_stamp, 1001);
        assert_eq!(found.num_bytes, Some(b"rbw-replica".len() as u64));

        let updated = UpdateReplicaUnderRecoveryResponse::decode(
            rpc.call(
                "updateReplicaUnderRecovery",
                &UpdateReplicaUnderRecoveryRequest {
                    block: Some(ExtendedBlockProto {
                        pool_id: sample.pool_id.clone(),
                        block_id: 42,
                        generation_stamp: 1001,
                        num_bytes: None,
                    }),
                    recovery_id: Some(1005),
                    new_length: Some(b"rbw-replica".len() as u64),
                    new_block_id: None,
                }
                .encode_to_vec(),
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap();
        assert_eq!(
            updated.storage_uuid.as_deref(),
            Some(sample.storage_id.as_str())
        );
        drop(rpc);
        drop(client);
        server.join().unwrap();

        let replica = replicas.storage().locate(42).unwrap();
        assert_eq!(replica.state, ReplicaState::Finalized);
        assert_eq!(replica.generation, 1005);
        assert_eq!(fs::read(&replica.data).unwrap(), b"rbw-replica");
        assert!(replica.meta.ends_with("blk_42_1005.meta"));
        assert_eq!(meta_count(&sample.root, 42), 1);
        assert_eq!(fs::read(&sample.existing_data).unwrap(), before);
        assert_eq!(fs::read(&sample.existing_meta).unwrap(), before_meta);
        let _ = fs::remove_dir_all(&sample.root);
    }

    #[test]
    fn native_recovery_keeps_the_positive_stamp_and_the_bytes() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-ipc-native-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let bytes = b"kept-bytes";
        let pool = "BP-native";
        std::fs::create_dir_all(dir.join("rbw")).unwrap();
        std::fs::write(dir.join("rbw").join("15"), bytes).unwrap();
        crate::replica::write_sidecar(
            &dir.join("rbw").join("15.chk"),
            &crate::replica::Sidecar {
                generation: 1001,
                kind: crate::checksum::ChecksumKind::Crc32c,
                bpc: 512,
                len: bytes.len() as u64,
                crcs: crate::checksum::checksum_bytes(
                    crate::checksum::ChecksumKind::Crc32c,
                    512,
                    bytes,
                ),
                crc_base: 0,
                block_pool_id: pool.into(),
            },
        )
        .unwrap();
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let reported = replicas
            .block_report()
            .into_iter()
            .find(|block| block.block_id == 15)
            .unwrap();
        assert_eq!(reported.generation, 1001);
        assert_eq!(reported.len, bytes.len() as u64);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let replicas_bg = replicas.clone();
        let ident = registration("ds-native", pool);
        let server = thread::spawn(move || {
            let (sock, _) = listener.accept().unwrap();
            serve_connection(sock, &replicas_bg, &ident).unwrap();
        });
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let mut rpc = RpcClient::handshake(
            &mut client,
            "hdfs",
            [0; 16],
            "org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol",
            1,
        )
        .unwrap();
        let init = InitReplicaRecoveryResponse::decode(
            rpc.call(
                "initReplicaRecovery",
                &InitReplicaRecoveryRequest {
                    block: Some(RecoveringBlockProto {
                        new_gen_stamp: 1005,
                        block: LocatedBlockProto {
                            b: ExtendedBlockProto {
                                pool_id: pool.into(),
                                block_id: 15,
                                generation_stamp: 1001,
                                num_bytes: Some(0),
                            },
                            offset: 0,
                            locs: Vec::new(),
                            corrupt: false,
                            block_token: TokenProto {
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
                        },
                        truncate_block: None,
                        ec_policy: None,
                        block_indices: None,
                    }),
                }
                .encode_to_vec(),
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap();
        assert_eq!(init.replica_found, Some(true));
        let found = init.block.unwrap();
        assert_eq!(found.gen_stamp, 1001);
        assert_eq!(found.num_bytes, Some(bytes.len() as u64));
        let updated = UpdateReplicaUnderRecoveryResponse::decode(
            rpc.call(
                "updateReplicaUnderRecovery",
                &UpdateReplicaUnderRecoveryRequest {
                    block: Some(ExtendedBlockProto {
                        pool_id: pool.into(),
                        block_id: 15,
                        generation_stamp: 1001,
                        num_bytes: None,
                    }),
                    recovery_id: Some(1005),
                    new_length: Some(bytes.len() as u64),
                    new_block_id: None,
                }
                .encode_to_vec(),
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap();
        assert_eq!(updated.storage_uuid.as_deref(), Some("ds-native"));
        drop(rpc);
        drop(client);
        server.join().unwrap();
        let replica = replicas.storage().locate(15).unwrap();
        assert_eq!(replica.generation, 1005);
        assert_eq!(replica.length, bytes.len() as u64);
        assert_eq!(fs::read(&replica.data).unwrap(), bytes);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn sasl_negotiate_switches_to_simple_and_returns_the_length() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-ipc-sasl-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let before = fs::read(&sample.existing_data).unwrap();
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let replicas_bg = replicas.clone();
        let ident = registration(&sample.storage_id, &sample.pool_id);
        let server = thread::spawn(move || {
            let (sock, _) = listener.accept().unwrap();
            serve_connection(sock, &replicas_bg, &ident).unwrap();
        });
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client.write_all(b"hrpc").unwrap();
        client.write_all(&[RPC_VERSION, 0, AUTH_SASL]).unwrap();
        let mut negotiate = Vec::new();
        RpcRequestHeaderProto {
            rpc_kind: Some(RpcKindProto::RpcProtocolBuffer as i32),
            rpc_op: Some(rpc_request_header_proto::OperationProto::RpcFinalPacket as i32),
            call_id: SASL_CALL_ID,
            client_id: vec![0; 16],
            retry_count: Some(-1),
            trace_info: None,
            caller_context: None,
            state_id: None,
            router_federated_state: None,
            authorization_header: None,
        }
        .encode_length_delimited(&mut negotiate)
        .unwrap();
        RpcSaslProto {
            version: None,
            state: rpc_sasl_proto::SaslState::Negotiate as i32,
            token: None,
            auths: Vec::new(),
        }
        .encode_length_delimited(&mut negotiate)
        .unwrap();
        crate::rpc::write_frame(&mut client, &negotiate).unwrap();
        client.flush().unwrap();
        let reply = crate::rpc::read_frame(&mut client).unwrap();
        let (header_bytes, header_end) = crate::rpc::split_delimited(&reply).unwrap();
        let header = RpcResponseHeaderProto::decode(header_bytes.as_slice()).unwrap();
        assert_eq!(header.call_id as i32, SASL_CALL_ID);
        assert_eq!(
            header.status,
            rpc_response_header_proto::RpcStatusProto::Success as i32
        );
        let (sasl_bytes, sasl_end) = crate::rpc::split_delimited(&reply[header_end..]).unwrap();
        assert_eq!(header_end + sasl_end, reply.len());
        let sasl = RpcSaslProto::decode(sasl_bytes.as_slice()).unwrap();
        assert_eq!(sasl.state, rpc_sasl_proto::SaslState::Success as i32);

        let mut call = Vec::new();
        RpcRequestHeaderProto {
            rpc_kind: Some(RpcKindProto::RpcProtocolBuffer as i32),
            rpc_op: Some(rpc_request_header_proto::OperationProto::RpcFinalPacket as i32),
            call_id: 0,
            client_id: vec![0; 16],
            retry_count: Some(0),
            trace_info: None,
            caller_context: None,
            state_id: None,
            router_federated_state: None,
            authorization_header: None,
        }
        .encode_length_delimited(&mut call)
        .unwrap();
        RequestHeaderProto {
            method_name: "getReplicaVisibleLength".into(),
            declaring_class_protocol_name: "org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol"
                .into(),
            client_protocol_version: 1,
        }
        .encode_length_delimited(&mut call)
        .unwrap();
        let body = GetReplicaVisibleLengthRequest {
            block: Some(ExtendedBlockProto {
                pool_id: sample.pool_id.clone(),
                block_id: 42,
                generation_stamp: 1001,
                num_bytes: None,
            }),
            token: None,
        }
        .encode_to_vec();
        crate::rpc::write_delimited_bytes(&mut call, &body);
        crate::rpc::write_frame(&mut client, &call).unwrap();
        client.flush().unwrap();
        let response = crate::rpc::read_frame(&mut client).unwrap();
        let (response_header, response_header_end) =
            crate::rpc::split_delimited(&response).unwrap();
        let response_header = RpcResponseHeaderProto::decode(response_header.as_slice()).unwrap();
        assert_eq!(
            response_header.status,
            rpc_response_header_proto::RpcStatusProto::Success as i32
        );
        let (response_body, _) =
            crate::rpc::split_delimited(&response[response_header_end..]).unwrap();
        let length = GetReplicaVisibleLengthResponse::decode(response_body.as_slice()).unwrap();
        assert_eq!(length.length, Some(b"rbw-replica".len() as u64));
        drop(client);
        server.join().unwrap();
        assert_eq!(fs::read(&sample.existing_data).unwrap(), before);
        let _ = fs::remove_dir_all(&sample.root);
    }

    fn meta_count(root: &std::path::Path, block_id: u64) -> usize {
        let prefix = format!("blk_{block_id}_");
        let mut count = 0;
        let mut stack = vec![root.to_path_buf()];
        while let Some(dir) = stack.pop() {
            let Ok(entries) = fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                    continue;
                }
                let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                    continue;
                };
                if name.starts_with(&prefix) && name.ends_with(".meta") {
                    count += 1;
                }
            }
        }
        count
    }

    fn pqe_pair() -> (hdfs_pqe::RpcSecurity, hdfs_pqe::RpcSecurity) {
        let client = hdfs_pqe::PqeIdentityKeypair::generate();
        let server = hdfs_pqe::PqeIdentityKeypair::generate();
        let mut client_trust = hdfs_pqe::PqeTrustStore::new();
        client_trust.pin(server.public_key().clone());
        let mut server_trust = hdfs_pqe::PqeTrustStore::new();
        server_trust.pin(client.public_key().clone());
        (
            hdfs_pqe::RpcSecurity::pqe(client, client_trust, hdfs_pqe::PqeCipher::Aes256Gcm)
                .unwrap(),
            hdfs_pqe::RpcSecurity::pqe(server, server_trust, hdfs_pqe::PqeCipher::Aes256Gcm)
                .unwrap(),
        )
    }

    #[test]
    fn pqe_ipc_returns_the_visible_length() {
        let (client_sec, server_sec) = pqe_pair();
        let dir = std::env::temp_dir().join(format!("hdfs-rs-ipc-pqe-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let key = hdfs_pqe::BlockKey {
            key_id: 1,
            expiry_ms: u64::MAX,
            hmac_key: [9u8; 64],
            namenode_public: None,
        };
        replicas.install_block_keys(&hdfs_proto::vendor::hadoop::hdfs::ExportedBlockKeysProto {
            is_block_token_enabled: true,
            key_update_interval: 600_000,
            token_life_time: 600_000,
            current_key: hdfs_proto::vendor::hadoop::hdfs::BlockKeyProto {
                key_id: 1,
                expiry_date: u64::MAX,
                key_bytes: Some(key.to_bytes()),
            },
            all_keys: Vec::new(),
        });
        let read_token = replicas
            .issue_block_token(&sample.pool_id, 42, hdfs_pqe::AccessMode::READ)
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let replicas_bg = replicas.clone();
        let ident = registration(&sample.storage_id, &sample.pool_id);
        let server = thread::spawn(move || {
            let (sock, _) = listener.accept().unwrap();
            serve_connection_with_security(
                sock,
                &replicas_bg,
                &ident,
                &ShortCircuitConfig::default(),
                &server_sec,
            )
            .unwrap();
        });
        let client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let mut rpc = RpcClient::handshake_with_security(
            client,
            "hdfs",
            [0; 16],
            "org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol",
            1,
            &client_sec,
        )
        .unwrap();
        let denied = rpc.call(
            "getReplicaVisibleLength",
            &GetReplicaVisibleLengthRequest {
                block: Some(ExtendedBlockProto {
                    pool_id: sample.pool_id.clone(),
                    block_id: 42,
                    generation_stamp: 1001,
                    num_bytes: None,
                }),
                token: None,
            }
            .encode_to_vec(),
        );
        assert!(denied.is_err());
        let length = GetReplicaVisibleLengthResponse::decode(
            rpc.call(
                "getReplicaVisibleLength",
                &GetReplicaVisibleLengthRequest {
                    block: Some(ExtendedBlockProto {
                        pool_id: sample.pool_id.clone(),
                        block_id: 42,
                        generation_stamp: 1001,
                        num_bytes: None,
                    }),
                    token: Some(read_token),
                }
                .encode_to_vec(),
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap();
        assert_eq!(length.length, Some(b"rbw-replica".len() as u64));
        drop(rpc);
        server.join().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn simple_ipc_is_rejected_when_pqe_is_required() {
        let (_client_sec, server_sec) = pqe_pair();
        let dir = std::env::temp_dir().join(format!("hdfs-rs-ipc-pqe-deny-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let replicas_bg = replicas.clone();
        let ident = registration(&sample.storage_id, &sample.pool_id);
        let server = thread::spawn(move || {
            let (sock, _) = listener.accept().unwrap();
            let _ = serve_connection_with_security(
                sock,
                &replicas_bg,
                &ident,
                &ShortCircuitConfig::default(),
                &server_sec,
            );
        });
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let handshake = RpcClient::handshake(
            &mut client,
            "hdfs",
            [0; 16],
            "org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol",
            1,
        );
        assert!(
            handshake.is_err()
                || handshake
                    .unwrap()
                    .call("getReplicaVisibleLength", &[])
                    .is_err()
        );
        server.join().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn get_block_local_path_info_returns_exact_replica_paths() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-local-path-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let replicas_bg = replicas.clone();
        let ident = registration(&sample.storage_id, &sample.pool_id);
        let config = crate::short_circuit::ShortCircuitConfig {
            enabled: true,
            domain_socket_path: String::new(),
            local_path_users: vec!["hdfs".into()],
            legacy_block_reader: false,
        };
        let server = thread::spawn(move || {
            let (sock, _) = listener.accept().unwrap();
            serve_connection_with_config(sock, &replicas_bg, &ident, &config).unwrap();
        });
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let mut rpc = RpcClient::handshake(
            &mut client,
            "hdfs",
            [0; 16],
            "org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol",
            1,
        )
        .unwrap();
        let response = GetBlockLocalPathInfoResponseProto::decode(
            rpc.call(
                "getBlockLocalPathInfo",
                &GetBlockLocalPathInfoRequestProto {
                    block: ExtendedBlockProto {
                        pool_id: sample.pool_id.clone(),
                        block_id: sample.existing_id,
                        generation_stamp: sample.existing_generation,
                        num_bytes: Some(sample.existing_bytes.len() as u64),
                    },
                    token: TokenProto {
                        identifier: Vec::new(),
                        password: Vec::new(),
                        kind: String::new(),
                        service: String::new(),
                    },
                }
                .encode_to_vec(),
            )
            .unwrap()
            .as_slice(),
        )
        .unwrap();
        assert_eq!(
            std::fs::canonicalize(&response.local_path).unwrap(),
            std::fs::canonicalize(&sample.existing_data).unwrap()
        );
        assert_eq!(
            std::fs::canonicalize(&response.local_meta_path).unwrap(),
            std::fs::canonicalize(&sample.existing_meta).unwrap()
        );
        drop(rpc);
        drop(client);
        server.join().unwrap();
        let _ = fs::remove_dir_all(&sample.root);
    }

    #[test]
    fn get_block_local_path_info_refuses_when_short_circuit_is_off() {
        let dir =
            std::env::temp_dir().join(format!("hdfs-rs-local-path-off-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let replicas_bg = replicas.clone();
        let ident = registration(&sample.storage_id, &sample.pool_id);
        let server = thread::spawn(move || {
            let (sock, _) = listener.accept().unwrap();
            serve_connection(sock, &replicas_bg, &ident).unwrap();
        });
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let mut rpc = RpcClient::handshake(
            &mut client,
            "hdfs",
            [0; 16],
            "org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol",
            1,
        )
        .unwrap();
        let err = rpc
            .call(
                "getBlockLocalPathInfo",
                &GetBlockLocalPathInfoRequestProto {
                    block: ExtendedBlockProto {
                        pool_id: sample.pool_id.clone(),
                        block_id: sample.existing_id,
                        generation_stamp: sample.existing_generation,
                        num_bytes: None,
                    },
                    token: TokenProto {
                        identifier: Vec::new(),
                        password: Vec::new(),
                        kind: String::new(),
                        service: String::new(),
                    },
                }
                .encode_to_vec(),
            )
            .unwrap_err();
        assert!(err.to_string().contains("getBlockLocalPathInfo"), "{err}");
        drop(rpc);
        drop(client);
        server.join().unwrap();
        let _ = fs::remove_dir_all(&sample.root);
    }

    #[test]
    fn client_datanode_admin_and_reconfig_rpcs_work() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-dn-admin-rpc-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C");
        let replicas = ReplicaSet::new(storage);
        let _ = replicas.register_actor("127.0.0.1:8020");
        let identity = registration("DS-admin-1", "BP-admin-test");
        let sc = ShortCircuitConfig::from_extra(&std::collections::BTreeMap::new());

        // getDatanodeInfo
        let out = dispatch(
            "getDatanodeInfo",
            &hdfs_proto::vendor::hadoop::hdfs::GetDatanodeInfoRequestProto {}.encode_to_vec(),
            &replicas,
            &identity,
            &sc,
            "hdfs",
        )
        .unwrap();
        let info =
            hdfs_proto::vendor::hadoop::hdfs::GetDatanodeInfoResponseProto::decode(out.as_slice())
                .unwrap();
        assert_eq!(info.local_info.software_version, "3.5.0");

        // triggerBlockReport
        dispatch(
            "triggerBlockReport",
            &hdfs_proto::vendor::hadoop::hdfs::TriggerBlockReportRequestProto {
                incremental: true,
                nn_address: Some("127.0.0.1:8020".into()),
            }
            .encode_to_vec(),
            &replicas,
            &identity,
            &sc,
            "hdfs",
        )
        .unwrap();
        assert_eq!(replicas.take_triggered_report("127.0.0.1:8020"), Some(true));
        assert_eq!(replicas.take_triggered_report("127.0.0.1:8020"), None);

        // refreshNamenodes & evictWriters
        dispatch(
            "refreshNamenodes",
            &hdfs_proto::vendor::hadoop::hdfs::RefreshNamenodesRequestProto {}.encode_to_vec(),
            &replicas,
            &identity,
            &sc,
            "hdfs",
        )
        .unwrap();
        dispatch(
            "evictWriters",
            &hdfs_proto::vendor::hadoop::hdfs::EvictWritersRequestProto {}.encode_to_vec(),
            &replicas,
            &identity,
            &sc,
            "hdfs",
        )
        .unwrap();

        // listReconfigurableProperties, startReconfiguration, getReconfigurationStatus
        let props_out = dispatch(
            "listReconfigurableProperties",
            &hdfs_proto::vendor::hadoop::hdfs::ListReconfigurablePropertiesRequestProto {}
                .encode_to_vec(),
            &replicas,
            &identity,
            &sc,
            "hdfs",
        )
        .unwrap();
        let props =
            hdfs_proto::vendor::hadoop::hdfs::ListReconfigurablePropertiesResponseProto::decode(
                props_out.as_slice(),
            )
            .unwrap();
        assert!(props
            .name
            .iter()
            .any(|p| p == "dfs.datanode.balance.bandwidthPerSec"));

        dispatch(
            "startReconfiguration",
            &hdfs_proto::vendor::hadoop::hdfs::StartReconfigurationRequestProto {}.encode_to_vec(),
            &replicas,
            &identity,
            &sc,
            "hdfs",
        )
        .unwrap();
        let status_out = dispatch(
            "getReconfigurationStatus",
            &hdfs_proto::vendor::hadoop::hdfs::GetReconfigurationStatusRequestProto {}
                .encode_to_vec(),
            &replicas,
            &identity,
            &sc,
            "hdfs",
        )
        .unwrap();
        let status =
            hdfs_proto::vendor::hadoop::hdfs::GetReconfigurationStatusResponseProto::decode(
                status_out.as_slice(),
            )
            .unwrap();
        assert!(status.start_time > 0);
        assert!(status.end_time.is_some());

        // deleteBlockPool on the active block pool is refused even when force=true (Hadoop parity)
        for force in [false, true] {
            let err = dispatch(
                "deleteBlockPool",
                &hdfs_proto::vendor::hadoop::hdfs::DeleteBlockPoolRequestProto {
                    block_pool: identity.block_pool_id.clone(),
                    force,
                }
                .encode_to_vec(),
                &replicas,
                &identity,
                &sc,
                "hdfs",
            )
            .unwrap_err();
            assert!(
                format!("{err:?}").contains("still active"),
                "expected active pool refusal (force={force}), got {err:?}"
            );
        }

        // deleteBlockPool on an empty/absent pool succeeds cleanly
        dispatch(
            "deleteBlockPool",
            &hdfs_proto::vendor::hadoop::hdfs::DeleteBlockPoolRequestProto {
                block_pool: "BP-other".into(),
                force: false,
            }
            .encode_to_vec(),
            &replicas,
            &identity,
            &sc,
            "hdfs",
        )
        .unwrap();

        // shutdownDatanode sets shutdown flag
        assert_eq!(replicas.shutdown_requested(), None);
        dispatch(
            "shutdownDatanode",
            &hdfs_proto::vendor::hadoop::hdfs::ShutdownDatanodeRequestProto { for_upgrade: false }
                .encode_to_vec(),
            &replicas,
            &identity,
            &sc,
            "hdfs",
        )
        .unwrap();
        assert_eq!(replicas.shutdown_requested(), Some(false));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn ipc_update_recovery_supports_copy_on_truncate_and_finalized_truncate() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-ipc-cot-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let payload: Vec<u8> = (0..1500u32).map(|i| (i % 233) as u8).collect();
        storage.write_new_block(9001, 1001, &payload).unwrap();
        let replicas = ReplicaSet::new(storage);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let replicas_bg = replicas.clone();
        let ident = registration(&sample.storage_id, &sample.pool_id);
        let server = thread::spawn(move || {
            let (sock1, _) = listener.accept().unwrap();
            serve_connection(sock1, &replicas_bg, &ident).unwrap();
            let (sock2, _) = listener.accept().unwrap();
            serve_connection(sock2, &replicas_bg, &ident).unwrap();
        });

        let target = crate::commands::RecoveryTarget {
            ip_addr: "127.0.0.1".into(),
            hostname: "localhost".into(),
            uuid: "dn".into(),
            xfer_port: 0,
            info_port: 0,
            ipc_port: u32::from(port),
            storage_id: sample.storage_id.clone(),
        };
        // 1. Copy-on-truncate 9001 -> 9002 at 600 bytes
        let storage_uuid = recover_peer_replica(
            &target,
            &sample.pool_id,
            9001,
            1001,
            1500,
            1005,
            600,
            Some(&crate::commands::TruncateBlockTarget {
                block_id: 9002,
                generation: 1005,
                num_bytes: 600,
            }),
        )
        .unwrap();
        assert_eq!(storage_uuid, sample.storage_id);
        assert_eq!(replicas.locate(9001).unwrap().length, 1500);
        assert_eq!(replicas.locate(9002).unwrap().length, 600);
        assert_eq!(
            fs::read(&replicas.locate(9002).unwrap().data).unwrap(),
            &payload[..600]
        );

        // 2. In-place finalized truncate 9001 -> 400 bytes
        let storage_uuid = recover_peer_replica(
            &target,
            &sample.pool_id,
            9001,
            1001,
            1500,
            1006,
            400,
            Some(&crate::commands::TruncateBlockTarget {
                block_id: 9001,
                generation: 1006,
                num_bytes: 400,
            }),
        )
        .unwrap();
        assert_eq!(storage_uuid, sample.storage_id);
        assert_eq!(replicas.locate(9001).unwrap().length, 400);
        assert_eq!(
            fs::read(&replicas.locate(9001).unwrap().data).unwrap(),
            &payload[..400]
        );

        server.join().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }
    #[test]
    fn pqe_inter_datanode_recovery_allows_datanode_and_rejects_client() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-ipc-pqe-idn-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        storage.write_new_block(9101, 1005, &[7u8; 512]).unwrap();
        let replicas = ReplicaSet::new(storage);
        let ident = registration(&sample.storage_id, &sample.pool_id);
        let config = ShortCircuitConfig::default();

        let make_frame = |call_id: i32, method: &str, body: &[u8]| -> Vec<u8> {
            let mut out = Vec::new();
            let rh = RpcRequestHeaderProto {
                rpc_kind: Some(2),
                rpc_op: Some(0),
                call_id,
                client_id: vec![1u8; 16],
                retry_count: Some(-1),
                trace_info: None,
                caller_context: None,
                state_id: None,
                router_federated_state: None,
                authorization_header: None,
            };
            let req = RequestHeaderProto {
                method_name: method.into(),
                declaring_class_protocol_name:
                    "org.apache.hadoop.hdfs.server.protocol.InterDatanodeProtocol".into(),
                client_protocol_version: 1,
            };
            write_delimited_bytes(&mut out, &rh.encode_to_vec());
            write_delimited_bytes(&mut out, &req.encode_to_vec());
            write_delimited_bytes(&mut out, body);
            out
        };

        let init_req = InitReplicaRecoveryRequest {
            block: Some(RecoveringBlockProto {
                new_gen_stamp: 1006,
                block: hdfs_proto::vendor::hadoop::hdfs::LocatedBlockProto {
                    b: ExtendedBlockProto {
                        pool_id: sample.pool_id.clone(),
                        block_id: 9101,
                        generation_stamp: 1005,
                        num_bytes: Some(512),
                    },
                    offset: 0,
                    locs: Vec::new(),
                    corrupt: false,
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
                },
                truncate_block: None,
                ec_policy: None,
                block_indices: None,
            }),
        };
        let frame = make_frame(1, "initReplicaRecovery", &init_req.encode_to_vec());

        // Client PQE peer must be rejected with AccessControlException.
        let client_binding = hdfs_pqe::PeerBinding::new(
            "alice",
            hdfs_pqe::TrustDomain::Client,
            [hdfs_pqe::PeerRole::Client],
        )
        .unwrap();
        let mut resp_buf = Vec::new();
        let mut user = "alice".to_string();
        handle_frame(
            &mut resp_buf,
            &frame,
            &replicas,
            &ident,
            &config,
            &mut user,
            Some(&client_binding),
        )
        .unwrap();
        let mut cursor = std::io::Cursor::new(resp_buf);
        let raw = read_frame(&mut cursor).unwrap();
        let (hdr_bytes, _) = split_delimited(&raw).unwrap();
        let hdr = RpcResponseHeaderProto::decode(hdr_bytes.as_slice()).unwrap();
        assert_eq!(
            hdr.status,
            rpc_response_header_proto::RpcStatusProto::Error as i32
        );
        assert_eq!(
            hdr.exception_class_name.as_deref(),
            Some("org.apache.hadoop.security.AccessControlException")
        );

        // DataNode PQE peer must succeed.
        let dn_binding = hdfs_pqe::PeerBinding::new(
            "dn-peer",
            hdfs_pqe::TrustDomain::Daemon,
            [hdfs_pqe::PeerRole::DataNode],
        )
        .unwrap();
        let mut resp_buf = Vec::new();
        let mut user = "dn-peer".to_string();
        handle_frame(
            &mut resp_buf,
            &frame,
            &replicas,
            &ident,
            &config,
            &mut user,
            Some(&dn_binding),
        )
        .unwrap();
        let mut cursor = std::io::Cursor::new(resp_buf);
        let raw = read_frame(&mut cursor).unwrap();
        let (hdr_bytes, _) = split_delimited(&raw).unwrap();
        let hdr = RpcResponseHeaderProto::decode(hdr_bytes.as_slice()).unwrap();
        assert_eq!(
            hdr.status,
            rpc_response_header_proto::RpcStatusProto::Success as i32
        );

        // Stale recovery id (< replica.generation) must be rejected by initReplicaRecovery.
        let mut stale_req = init_req;
        stale_req.block.as_mut().unwrap().new_gen_stamp = 1004;
        let stale_frame = make_frame(2, "initReplicaRecovery", &stale_req.encode_to_vec());
        let mut resp_buf = Vec::new();
        handle_frame(
            &mut resp_buf,
            &stale_frame,
            &replicas,
            &ident,
            &config,
            &mut user,
            Some(&dn_binding),
        )
        .unwrap();
        let mut cursor = std::io::Cursor::new(resp_buf);
        let raw = read_frame(&mut cursor).unwrap();
        let (hdr_bytes, _) = split_delimited(&raw).unwrap();
        let hdr = RpcResponseHeaderProto::decode(hdr_bytes.as_slice()).unwrap();
        assert_eq!(
            hdr.status,
            rpc_response_header_proto::RpcStatusProto::Error as i32
        );

        let _ = fs::remove_dir_all(&dir);
    }
    #[test]
    fn visible_length_checks_block_tokens_for_each_authentication_mode() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-visible-auth-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let ident = registration(&sample.storage_id, &sample.pool_id);
        let block = ExtendedBlockProto {
            pool_id: sample.pool_id.clone(),
            block_id: 42,
            generation_stamp: 1001,
            num_bytes: None,
        };

        let call = |token: Option<TokenProto>,
                    binding: Option<&hdfs_pqe::PeerBinding>|
         -> RpcResponseHeaderProto {
            let body = GetReplicaVisibleLengthRequest {
                block: Some(block.clone()),
                token,
            }
            .encode_to_vec();
            let rh = RpcRequestHeaderProto {
                rpc_kind: Some(2),
                rpc_op: Some(0),
                call_id: 1,
                client_id: vec![1u8; 16],
                retry_count: Some(-1),
                trace_info: None,
                caller_context: None,
                state_id: None,
                router_federated_state: None,
                authorization_header: None,
            };
            let req = RequestHeaderProto {
                method_name: "getReplicaVisibleLength".into(),
                declaring_class_protocol_name:
                    "org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol".into(),
                client_protocol_version: 1,
            };
            let mut frame = Vec::new();
            write_delimited_bytes(&mut frame, &rh.encode_to_vec());
            write_delimited_bytes(&mut frame, &req.encode_to_vec());
            write_delimited_bytes(&mut frame, &body);
            let mut response = Vec::new();
            let mut user = "alice".to_string();
            handle_frame(
                &mut response,
                &frame,
                &replicas,
                &ident,
                &ShortCircuitConfig::default(),
                &mut user,
                binding,
            )
            .unwrap();
            // The response is length-prefixed by write_frame.
            let (header, _) = split_delimited(&response[4..]).unwrap();
            RpcResponseHeaderProto::decode(header.as_slice()).unwrap()
        };
        let success = rpc_response_header_proto::RpcStatusProto::Success as i32;

        // Default configuration: block tokens are disabled.
        assert_eq!(call(None, None).status, success);

        let key = hdfs_pqe::BlockKey {
            key_id: 1,
            expiry_ms: u64::MAX,
            hmac_key: [7u8; 64],
            namenode_public: None,
        };
        let exported = hdfs_proto::vendor::hadoop::hdfs::BlockKeyProto {
            key_id: 1,
            expiry_date: u64::MAX,
            key_bytes: Some(key.to_bytes()),
        };
        replicas.install_block_keys(&hdfs_proto::vendor::hadoop::hdfs::ExportedBlockKeysProto {
            is_block_token_enabled: true,
            key_update_interval: 600_000,
            token_life_time: 600_000,
            current_key: exported,
            all_keys: Vec::new(),
        });
        let read = replicas
            .issue_block_token(&sample.pool_id, 42, hdfs_pqe::AccessMode::READ)
            .unwrap();
        let write = replicas
            .issue_block_token(&sample.pool_id, 42, hdfs_pqe::AccessMode::WRITE)
            .unwrap();
        let other = replicas
            .issue_block_token(&sample.pool_id, 43, hdfs_pqe::AccessMode::READ)
            .unwrap();
        let mut forged = read.clone();
        forged.password[0] ^= 1;

        let client = hdfs_pqe::PeerBinding::new(
            "alice",
            hdfs_pqe::TrustDomain::Client,
            [hdfs_pqe::PeerRole::Client],
        )
        .unwrap();
        let datanode = hdfs_pqe::PeerBinding::new(
            "dn2",
            hdfs_pqe::TrustDomain::Daemon,
            [hdfs_pqe::PeerRole::DataNode],
        )
        .unwrap();

        let mut partial = read.clone();
        partial.password.clear();

        // Simple authentication with block tokens verifies any presented token.
        assert_eq!(call(None, None).status, success);
        assert_eq!(call(Some(TokenProto::default()), None).status, success);
        assert_eq!(call(Some(read.clone()), None).status, success);
        for denied in [
            write.clone(),
            other.clone(),
            forged.clone(),
            partial.clone(),
        ] {
            let response = call(Some(denied), None);
            assert_ne!(response.status, success);
            assert_eq!(
                response.exception_class_name.as_deref(),
                Some("org.apache.hadoop.security.AccessControlException")
            );
        }

        // PQE requires a valid READ token when block tokens are enabled.
        for denied in [
            None,
            Some(TokenProto::default()),
            Some(write),
            Some(other),
            Some(forged.clone()),
            Some(partial),
        ] {
            let response = call(denied, Some(&client));
            assert_ne!(response.status, success);
            assert_eq!(
                response.exception_class_name.as_deref(),
                Some("org.apache.hadoop.security.AccessControlException")
            );
        }
        assert_eq!(call(Some(read), Some(&client)).status, success);
        assert_eq!(call(None, Some(&datanode)).status, success);

        // With block tokens disabled, neither authentication mode checks them.
        replicas.install_block_keys(&hdfs_proto::vendor::hadoop::hdfs::ExportedBlockKeysProto {
            is_block_token_enabled: false,
            key_update_interval: 600_000,
            token_life_time: 600_000,
            current_key: hdfs_proto::vendor::hadoop::hdfs::BlockKeyProto::default(),
            all_keys: Vec::new(),
        });
        assert!(!replicas.tokens_enabled());
        for binding in [None, Some(&client)] {
            assert_eq!(call(None, binding).status, success);
            assert_eq!(call(Some(forged.clone()), binding).status, success);
        }
        let _ = fs::remove_dir_all(&dir);
    }
}
