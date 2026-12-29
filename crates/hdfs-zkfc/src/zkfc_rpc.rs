//! Hadoop 3.5.0 `ZKFCProtocol` (`org.apache.hadoop.ha.ZKFCProtocol`, version 1).
//!
//! `haadmin -failover` and the peer controller call `gracefulFailover` and
//! `cedeActive` on `dfs.ha.zkfc.port`. The protobuf messages are the ones in
//! `ZKFCProtocol.proto` on tag `rel/release-3.5.0`.

use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use hdfs_proto::vendor::hadoop::common::{
    rpc_response_header_proto, IpcConnectionContextProto, RequestHeaderProto,
    RpcRequestHeaderProto, RpcResponseHeaderProto,
};
use prost::Message;

use crate::service::dial_protocol;
use crate::ZkfcError;

pub const ZKFC_PROTOCOL: &str = "org.apache.hadoop.ha.ZKFCProtocol";
pub const ZKFC_PROTOCOL_VERSION: u64 = 1;

const RPC_VERSION: u8 = 9;
const PING_CALL_ID: i32 = -4;
const CONNECTION_CONTEXT_CALL_ID: i32 = -3;

/// One RPC the controller must run on its own thread.
pub enum ZkfcCall {
    CedeActive {
        millis: u32,
        reply: Sender<Result<(), String>>,
    },
    GracefulFailover {
        reply: Sender<Result<(), String>>,
    },
}

pub struct ZkfcRpc {
    rx: Receiver<ZkfcCall>,
}

/// Hadoop 3.5.0 `AccessControlList` for `dfs.cluster.administrators`.
#[derive(Clone, Debug)]
pub struct AdminAcl {
    all_allowed: bool,
    users: BTreeSet<String>,
    groups: BTreeSet<String>,
}

impl AdminAcl {
    /// Parse the same string `AccessControlList` accepts: users, then a space,
    /// then groups. `*` grants every caller.
    #[must_use]
    pub fn parse(acl: &str) -> Self {
        let mut parts = acl.splitn(2, ' ');
        let users = parts.next().unwrap_or("");
        let groups = parts.next().unwrap_or("");
        if users.trim() == "*" || groups.trim() == "*" {
            return Self {
                all_allowed: true,
                users: BTreeSet::new(),
                groups: BTreeSet::new(),
            };
        }
        Self {
            all_allowed: false,
            users: trimmed_names(users),
            groups: trimmed_names(groups),
        }
    }

    fn allows(&self, user: &str, groups: &[String]) -> bool {
        if self.all_allowed || self.users.contains(user) {
            return true;
        }
        groups.iter().any(|group| self.groups.contains(group))
    }
}

/// Hadoop 3.5.0 `DFSZKFailoverController.checkRpcAdminAccess`.
///
/// The caller is allowed when `dfs.cluster.administrators` lists that user or
/// one of the user's groups, or when the short name is the ZKFC login user.
pub fn check_rpc_admin_access(
    caller: Option<&str>,
    login_user: &str,
    acl: &AdminAcl,
) -> Result<(), String> {
    let Some(caller) = caller.filter(|user| !user.is_empty()) else {
        return Err(deny_message("", "unknown"));
    };
    let short = short_user(caller);
    let groups = unix_groups(short);
    if acl.allows(short, &groups) || short == short_user(login_user) {
        return Ok(());
    }
    Err(deny_message(caller, "unknown"))
}

fn deny_message(caller: &str, remote: &str) -> String {
    let who = if caller.is_empty() {
        "null".to_string()
    } else {
        format!("{caller} (auth:SIMPLE)")
    };
    format!(
        "Disallowed RPC access from {who} at {remote}. Not listed in dfs.cluster.administrators"
    )
}

fn short_user(user: &str) -> &str {
    let user = user.split('/').next().unwrap_or(user);
    user.split('@').next().unwrap_or(user)
}

fn trimmed_names(part: &str) -> BTreeSet<String> {
    part.split([',', '\n'])
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .collect()
}

/// `ShellBasedUnixGroupsMapping`: `id -gn` and `id -Gn`. A missing account
/// yields an empty set, and the login-user check can still allow the caller.
fn unix_groups(user: &str) -> Vec<String> {
    let quoted = format!("'{}'", user.replace('\'', "'\\''"));
    let script = format!("id -gn {quoted}; id -Gn {quoted}");
    let Ok(output) = std::process::Command::new("bash")
        .arg("-c")
        .arg(script)
        .output()
    else {
        return Vec::new();
    };
    let text = String::from_utf8_lossy(&output.stdout);
    if !output.status.success() && text.trim().is_empty() {
        return Vec::new();
    }
    let mut groups = Vec::new();
    for token in text.split_whitespace() {
        if !groups.iter().any(|group| group == token) {
            groups.push(token.to_string());
        }
    }
    groups
}

struct RpcAccess {
    acl: AdminAcl,
    login_user: String,
    security: hdfs_pqe::RpcSecurity,
}

impl ZkfcRpc {
    /// Bind `dfs.ha.zkfc.port` and serve until the process exits.
    #[cfg(test)]
    pub fn start(
        bind: &str,
        port: u16,
        acl: AdminAcl,
        login_user: String,
    ) -> Result<Self, ZkfcError> {
        Self::start_with_wake(bind, port, acl, login_user, None)
    }

    pub fn start_with_wake(
        bind: &str,
        port: u16,
        acl: AdminAcl,
        login_user: String,
        wake: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Result<Self, ZkfcError> {
        let listener = TcpListener::bind((bind, port))
            .map_err(|err| ZkfcError::msg(format!("zkfc rpc bind {bind}:{port}: {err}")))?;
        let bound = listener
            .local_addr()
            .map_err(|err| ZkfcError::msg(err.to_string()))?;
        tracing::info!(%bound, "ZKFC RPC listening");
        let (tx, rx) = mpsc::channel();
        let access = Arc::new(RpcAccess {
            acl,
            login_user,
            security: hdfs_pqe::current_rpc_security(),
        });
        thread::Builder::new()
            .name("zkfc-rpc".into())
            .spawn(move || accept_loop(listener, tx, access, wake))
            .map_err(|err| ZkfcError::msg(err.to_string()))?;
        Ok(Self { rx })
    }

    pub fn try_recv(&self) -> Option<ZkfcCall> {
        self.rx.try_recv().ok()
    }

    /// Wait up to `timeout` for the next RPC. Returns as soon as a call arrives
    /// so `cedeActive` is not delayed by the health-check interval.
    #[cfg(any(not(unix), test))]
    pub fn recv_timeout(&self, timeout: Duration) -> Option<ZkfcCall> {
        match self.rx.recv_timeout(timeout) {
            Ok(call) => Some(call),
            Err(mpsc::RecvTimeoutError::Timeout) => None,
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                thread::sleep(timeout);
                None
            }
        }
    }
}

const MAX_ZKFC_CONNECTIONS: usize = 64;
const MAX_ZKFC_PER_IP: usize = 16;
const PRE_AUTH_TIMEOUT: Duration = Duration::from_secs(5);
const POST_AUTH_TIMEOUT: Duration = Duration::from_secs(120);

struct ConnLimiter {
    state: Mutex<(usize, std::collections::HashMap<std::net::IpAddr, usize>)>,
}

impl ConnLimiter {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new((0, std::collections::HashMap::new())),
        })
    }

    fn try_acquire(self: &Arc<Self>, ip: std::net::IpAddr) -> Option<ConnPermit> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if guard.0 >= MAX_ZKFC_CONNECTIONS {
            return None;
        }
        let per_ip = guard.1.get(&ip).copied().unwrap_or(0);
        if per_ip >= MAX_ZKFC_PER_IP {
            return None;
        }
        guard.0 += 1;
        *guard.1.entry(ip).or_insert(0) += 1;
        Some(ConnPermit {
            limiter: Arc::clone(self),
            ip,
        })
    }
}

struct ConnPermit {
    limiter: Arc<ConnLimiter>,
    ip: std::net::IpAddr,
}

impl Drop for ConnPermit {
    fn drop(&mut self) {
        let mut guard = self.limiter.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.0 = guard.0.saturating_sub(1);
        if let Some(count) = guard.1.get_mut(&self.ip) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                guard.1.remove(&self.ip);
            }
        }
    }
}

fn accept_loop(
    listener: TcpListener,
    tx: Sender<ZkfcCall>,
    access: Arc<RpcAccess>,
    wake: Option<Arc<dyn Fn() + Send + Sync>>,
) {
    let tx = Arc::new(Mutex::new(tx));
    let limiter = ConnLimiter::new();
    for incoming in listener.incoming() {
        let Ok(stream) = incoming else {
            continue;
        };
        let ip = stream
            .peer_addr()
            .map(|a| a.ip())
            .unwrap_or_else(|_| std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED));
        let Some(permit) = limiter.try_acquire(ip) else {
            tracing::warn!(%ip, "zkfc rpc connection limit reached; dropping connection");
            drop(stream);
            continue;
        };
        let tx = Arc::clone(&tx);
        let access = Arc::clone(&access);
        let wake = wake.clone();
        if thread::Builder::new()
            .name("zkfc-rpc-conn".into())
            .spawn(move || {
                let _permit = permit;
                let _ = serve_connection(stream, &tx, &access, wake.as_deref());
            })
            .is_err()
        {
            // permit dropped automatically
        }
    }
}

fn serve_connection(
    mut stream: TcpStream,
    tx: &Mutex<Sender<ZkfcCall>>,
    access: &RpcAccess,
    wake: Option<&(dyn Fn() + Send + Sync)>,
) -> Result<(), ZkfcError> {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(PRE_AUTH_TIMEOUT));
    let remote = stream
        .peer_addr()
        .map(|addr| addr.to_string())
        .unwrap_or_else(|_| "unknown".into());
    let mut preamble = [0u8; 7];
    stream
        .read_exact(&mut preamble)
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
    if &preamble[0..4] != b"hrpc" || preamble[4] != RPC_VERSION {
        return Err(ZkfcError::msg("zkfc rpc preamble is not hrpc version 9"));
    }
    let mut caller = None;
    let mut context_seen = false;
    if access.security.requires_pqe() {
        let (mut wrapped, binding) =
            hdfs_pqe::accept_server_stream_bound(stream, preamble[6], &access.security)
                .map_err(|err| ZkfcError::msg(err.to_string()))?;
        if let hdfs_pqe::RpcIo::Pqe(ref pqe_stream) = wrapped {
            let _ = pqe_stream
                .get_ref()
                .set_read_timeout(Some(POST_AUTH_TIMEOUT));
        }
        loop {
            let frame = match read_frame(&mut wrapped) {
                Ok(frame) => frame,
                Err(_) => return Ok(()),
            };
            handle_frame(
                &mut wrapped,
                &frame,
                tx,
                access,
                &mut caller,
                &mut context_seen,
                binding.as_ref(),
                &remote,
                wake,
            )?;
        }
    }
    let _ = stream.set_read_timeout(Some(POST_AUTH_TIMEOUT));
    loop {
        let frame = match read_frame(&mut stream) {
            Ok(frame) => frame,
            Err(_) => return Ok(()),
        };
        handle_frame(
            &mut stream,
            &frame,
            tx,
            access,
            &mut caller,
            &mut context_seen,
            None,
            &remote,
            wake,
        )?;
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_frame(
    stream: &mut impl Write,
    frame: &[u8],
    tx: &Mutex<Sender<ZkfcCall>>,
    access: &RpcAccess,
    caller: &mut Option<String>,
    context_seen: &mut bool,
    pqe_binding: Option<&hdfs_pqe::PeerBinding>,
    remote: &str,
    wake: Option<&(dyn Fn() + Send + Sync)>,
) -> Result<(), ZkfcError> {
    let (header_bytes, header_end) = split_delimited(frame)?;
    let header = RpcRequestHeaderProto::decode(header_bytes)
        .map_err(|err| ZkfcError::msg(format!("RPC request header: {err}")))?;
    if header.call_id == PING_CALL_ID {
        return write_success(stream, header.call_id, &[]);
    }
    if header.call_id == CONNECTION_CONTEXT_CALL_ID {
        *context_seen = true;
        // Under PQE, caller identity comes strictly from the bound PQE key, never client effective_user.
        if pqe_binding.is_none() {
            if let Some(user) = connection_user(frame) {
                *caller = Some(user);
            }
        }
        return Ok(());
    }
    if header.call_id < 0 {
        return Ok(());
    }
    if !*context_seen {
        return write_failure(
            stream,
            header.call_id,
            Some("org.apache.hadoop.security.AccessControlException".into()),
            "RPC connection context is required before method calls",
        );
    }
    let rest = frame.get(header_end..).unwrap_or_default();
    let (request_bytes, request_end) = split_delimited(rest)?;
    let request = RequestHeaderProto::decode(request_bytes)
        .map_err(|err| ZkfcError::msg(format!("RPC request: {err}")))?;
    let body = take_delimited(rest.get(request_end..).unwrap_or_default()).unwrap_or_default();
    if matches!(
        request.method_name.as_str(),
        "cedeActive" | "gracefulFailover"
    ) {
        if let Some(binding) = pqe_binding {
            if !(binding.is_admin() || binding.has_role(hdfs_pqe::PeerRole::Zkfc)) {
                let message = format!(
                    "Disallowed ZKFC PQE RPC access from {} at {remote}: requires admin or zkfc role",
                    binding.principal
                );
                tracing::warn!(%message, "refused ZKFC PQE RPC");
                return write_failure(
                    stream,
                    header.call_id,
                    Some("org.apache.hadoop.security.AccessControlException".into()),
                    &message,
                );
            }
        } else if let Err(err) =
            check_rpc_admin_access(caller.as_deref(), &access.login_user, &access.acl)
        {
            let message = err.replace(" at unknown.", &format!(" at {remote}."));
            tracing::warn!(%message, "refused ZKFC RPC");
            return write_failure(
                stream,
                header.call_id,
                Some("org.apache.hadoop.security.AccessControlException".into()),
                &message,
            );
        }
    }
    match dispatch(&request.method_name, &body, tx, wake) {
        Ok(bytes) => write_success(stream, header.call_id, &bytes),
        Err(err) => write_failure(
            stream,
            header.call_id,
            Some("org.apache.hadoop.ha.ServiceFailedException".into()),
            &err,
        ),
    }
}

fn connection_user(frame: &[u8]) -> Option<String> {
    let (_header, header_end) = split_delimited(frame).ok()?;
    let rest = frame.get(header_end..)?;
    let (body, _) = split_delimited(rest).ok()?;
    let context = IpcConnectionContextProto::decode(body).ok()?;
    context.user_info.and_then(|info| info.effective_user)
}

fn dispatch(
    method: &str,
    body: &[u8],
    tx: &Mutex<Sender<ZkfcCall>>,
    wake: Option<&(dyn Fn() + Send + Sync)>,
) -> Result<Vec<u8>, String> {
    match method {
        "cedeActive" => {
            let millis = decode_cede_millis(body)?;
            let (reply, wait) = mpsc::channel();
            tx.lock()
                .unwrap_or_else(|err| err.into_inner())
                .send(ZkfcCall::CedeActive { millis, reply })
                .map_err(|_| "zkfc is stopping".to_string())?;
            if let Some(wake) = wake {
                wake();
            }
            wait.recv()
                .map_err(|_| "zkfc did not answer cedeActive".to_string())??;
            Ok(Vec::new())
        }
        "gracefulFailover" => {
            let (reply, wait) = mpsc::channel();
            tx.lock()
                .unwrap_or_else(|err| err.into_inner())
                .send(ZkfcCall::GracefulFailover { reply })
                .map_err(|_| "zkfc is stopping".to_string())?;
            if let Some(wake) = wake {
                wake();
            }
            wait.recv()
                .map_err(|_| "zkfc did not answer gracefulFailover".to_string())??;
            Ok(Vec::new())
        }
        other => Err(format!("unknown ZKFC method {other}")),
    }
}

pub fn cede_active(
    address: &str,
    user: &str,
    timeout: Duration,
    millis: u32,
) -> Result<(), ZkfcError> {
    let mut rpc = dial_protocol(address, user, timeout, ZKFC_PROTOCOL, ZKFC_PROTOCOL_VERSION)?;
    rpc.call("cedeActive", &encode_cede_millis(millis))
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
    Ok(())
}

pub fn encode_cede_millis(millis: u32) -> Vec<u8> {
    let mut out = Vec::new();
    write_varint_field(&mut out, 1, u64::from(millis));
    out
}

pub fn decode_cede_millis(bytes: &[u8]) -> Result<u32, String> {
    let mut rest = bytes;
    let mut millis = None;
    while !rest.is_empty() {
        let (key, next) = read_varint(rest).map_err(|err| err.to_string())?;
        rest = next;
        let field = key >> 3;
        let wire = key & 0x7;
        if field == 1 && wire == 0 {
            let (value, next) = read_varint(rest).map_err(|err| err.to_string())?;
            millis = Some(u32::try_from(value).unwrap_or(u32::MAX));
            rest = next;
        } else {
            return Err("cedeActive request is not CedeActiveRequestProto".into());
        }
    }
    millis.ok_or_else(|| "cedeActive request has no millisToCede".into())
}

fn write_varint_field(out: &mut Vec<u8>, field: u32, value: u64) {
    write_varint(out, u64::from(field << 3));
    write_varint(out, value);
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

fn read_varint(data: &[u8]) -> Result<(u64, &[u8]), ZkfcError> {
    let mut value = 0u64;
    for (index, byte) in data.iter().enumerate().take(10) {
        value |= u64::from(byte & 0x7f) << (index * 7);
        if byte & 0x80 == 0 {
            return Ok((value, &data[index + 1..]));
        }
    }
    Err(ZkfcError::msg("varint is truncated"))
}

fn write_success(stream: &mut impl Write, call_id: i32, body: &[u8]) -> Result<(), ZkfcError> {
    write_rpc(
        stream,
        call_id,
        rpc_response_header_proto::RpcStatusProto::Success as i32,
        None,
        None,
        body,
    )
}

fn write_failure(
    stream: &mut impl Write,
    call_id: i32,
    class_name: Option<String>,
    message: &str,
) -> Result<(), ZkfcError> {
    write_rpc(
        stream,
        call_id,
        rpc_response_header_proto::RpcStatusProto::Error as i32,
        class_name,
        Some(message.to_string()),
        &[],
    )
}

fn write_rpc(
    stream: &mut impl Write,
    call_id: i32,
    status: i32,
    class_name: Option<String>,
    error_msg: Option<String>,
    body: &[u8],
) -> Result<(), ZkfcError> {
    let mut payload = Vec::new();
    RpcResponseHeaderProto {
        call_id: u32::try_from(call_id).unwrap_or(0),
        status,
        server_ipc_version_num: Some(u32::from(RPC_VERSION)),
        exception_class_name: class_name,
        error_msg,
        error_detail: None,
        client_id: None,
        retry_count: None,
        state_id: None,
        router_federated_state: None,
    }
    .encode_length_delimited(&mut payload)
    .map_err(|err| ZkfcError::msg(err.to_string()))?;
    if status == rpc_response_header_proto::RpcStatusProto::Success as i32 {
        write_delimited(&mut payload, body);
    }
    write_frame(stream, &payload)
}

fn write_delimited(out: &mut Vec<u8>, bytes: &[u8]) {
    let mut value = bytes.len();
    loop {
        let mut byte = u8::try_from(value & 0x7f).unwrap_or(0x7f);
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
    out.extend_from_slice(bytes);
}

fn write_frame(stream: &mut impl Write, bytes: &[u8]) -> Result<(), ZkfcError> {
    let len = u32::try_from(bytes.len()).map_err(|_| ZkfcError::msg("rpc frame is too large"))?;
    stream
        .write_all(&len.to_be_bytes())
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
    stream
        .write_all(bytes)
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
    stream
        .flush()
        .map_err(|err| ZkfcError::msg(err.to_string()))
}

fn read_frame(stream: &mut impl Read) -> Result<Vec<u8>, ZkfcError> {
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
    let len = usize::try_from(u32::from_be_bytes(len_buf)).unwrap_or(usize::MAX);
    if len > 16 * 1024 * 1024 {
        return Err(ZkfcError::msg("rpc frame is too large"));
    }
    let mut buf = vec![0u8; len];
    stream
        .read_exact(&mut buf)
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
    Ok(buf)
}

fn split_delimited(data: &[u8]) -> Result<(&[u8], usize), ZkfcError> {
    let (len, header) = {
        let mut value = 0usize;
        let mut consumed = 0usize;
        for (index, byte) in data.iter().enumerate().take(10) {
            value |= usize::from(byte & 0x7f) << (index * 7);
            consumed = index + 1;
            if byte & 0x80 == 0 {
                break;
            }
        }
        (value, consumed)
    };
    let end = header
        .checked_add(len)
        .filter(|end| *end <= data.len())
        .ok_or_else(|| ZkfcError::msg("rpc message is truncated"))?;
    Ok((&data[header..end], end))
}

fn take_delimited(data: &[u8]) -> Result<Vec<u8>, ZkfcError> {
    if data.is_empty() {
        return Ok(Vec::new());
    }
    let (bytes, _) = split_delimited(data)?;
    Ok(bytes.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cede_active_request_roundtrips_millis() {
        let bytes = encode_cede_millis(5000);
        assert_eq!(decode_cede_millis(&bytes).unwrap(), 5000);
        let resign = encode_cede_millis(u32::MAX); // cedeActive(-1) arrives as unsigned
        assert_eq!(decode_cede_millis(&resign).unwrap(), u32::MAX);
    }

    #[test]
    fn a_non_admin_caller_is_refused_and_an_admin_caller_is_allowed() {
        let acl = AdminAcl::parse("alice");
        let port = free_port();
        let rpc = ZkfcRpc::start("127.0.0.1", port, acl.clone(), "hdfs".into()).unwrap();
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_flag = std::sync::Arc::clone(&stop);
        let responder = thread::spawn(move || {
            while !stop_flag.load(std::sync::atomic::Ordering::Relaxed) {
                match rpc.try_recv() {
                    Some(ZkfcCall::CedeActive { reply, .. })
                    | Some(ZkfcCall::GracefulFailover { reply }) => {
                        let _ = reply.send(Ok(()));
                    }
                    None => thread::sleep(Duration::from_millis(5)),
                }
            }
        });
        wait_port(port);

        let admin = call_as("alice", port, "gracefulFailover");
        let login = call_as("hdfs", port, "cedeActive");
        let denied = call_as("bob", port, "gracefulFailover");
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let _ = responder.join();

        assert!(admin.is_ok(), "admin caller refused: {admin:?}");
        assert!(login.is_ok(), "ZKFC login user refused: {login:?}");
        let err = denied.expect_err("non-admin caller was allowed");
        assert!(
            err.contains("AccessControlException"),
            "non-admin refusal was not AccessControlException: {err}"
        );
        assert!(
            err.contains("Not listed in dfs.cluster.administrators"),
            "{err}"
        );

        compare_with_java("alice", "hdfs", "alice", true);
        compare_with_java("alice", "hdfs", "hdfs", true);
        compare_with_java("alice", "hdfs", "bob", false);
        compare_with_java(" ", "hdfs", "hdfs", true);
        compare_with_java(" ", "hdfs", "bob", false);
        compare_with_java("*", "hdfs", "bob", true);
    }

    fn call_as(user: &str, port: u16, method: &str) -> Result<(), String> {
        let address = format!("127.0.0.1:{port}");
        let mut rpc = dial_protocol(
            &address,
            user,
            Duration::from_secs(2),
            ZKFC_PROTOCOL,
            ZKFC_PROTOCOL_VERSION,
        )
        .map_err(|err| err.to_string())?;
        let body = if method == "cedeActive" {
            encode_cede_millis(0)
        } else {
            Vec::new()
        };
        rpc.call(method, &body).map_err(|err| err.to_string())?;
        Ok(())
    }

    fn compare_with_java(acl: &str, login: &str, caller: &str, expect_allow: bool) {
        let rust_allow = check_rpc_admin_access(Some(caller), login, &AdminAcl::parse(acl)).is_ok();
        assert_eq!(
            rust_allow, expect_allow,
            "rust acl={acl:?} login={login} caller={caller}"
        );
        let Some(java_allow) = java_admin_decision(acl, login, caller) else {
            // The GitHub unit job has no Hadoop. The gate container does, and
            // there the Java decision is required.
            if hadoop_home().is_some() {
                panic!("Hadoop is present but the Java admin check did not run");
            }
            return;
        };
        assert_eq!(
            java_allow, expect_allow,
            "java acl={acl:?} login={login} caller={caller}"
        );
        assert_eq!(rust_allow, java_allow);
    }

    fn java_admin_decision(acl: &str, login: &str, caller: &str) -> Option<bool> {
        let hadoop = hadoop_home()?;
        let classes =
            std::env::temp_dir().join(format!("zkfc-admin-{}-{}", std::process::id(), caller));
        let _ = std::fs::create_dir_all(&classes);
        let source =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("harness/AdminAccess.java");
        let classpath = hadoop_classpath(&hadoop)?;
        let javac = std::process::Command::new("javac")
            .args(["--release", "17", "-cp", &classpath, "-d"])
            .arg(&classes)
            .arg(&source)
            .status()
            .ok()?;
        if !javac.success() {
            return None;
        }
        let output = std::process::Command::new("java")
            .arg("-cp")
            .arg(format!("{}:{classpath}", classes.display()))
            .arg("AdminAccess")
            .arg(acl)
            .arg(login)
            .arg(caller)
            .output()
            .ok()?;
        let _ = std::fs::remove_dir_all(&classes);
        if !output.status.success() {
            return None;
        }
        match String::from_utf8_lossy(&output.stdout).trim() {
            "allow" => Some(true),
            "deny" => Some(false),
            _ => None,
        }
    }

    fn hadoop_home() -> Option<std::path::PathBuf> {
        if let Ok(home) = std::env::var("HADOOP_HOME") {
            let path = std::path::PathBuf::from(home);
            if path.join("bin/hadoop").is_file() {
                return Some(path);
            }
        }
        let fallback = std::path::PathBuf::from("/tmp/hadoop-dist/hadoop-3.5.0");
        fallback.join("bin/hadoop").is_file().then_some(fallback)
    }

    fn hadoop_classpath(hadoop: &std::path::Path) -> Option<String> {
        let output = std::process::Command::new(hadoop.join("bin/hadoop"))
            .args(["classpath", "--glob"])
            .output()
            .ok()?;
        if !output.status.success() {
            return None;
        }
        let text = String::from_utf8(output.stdout).ok()?;
        let trimmed = text.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    }

    fn free_port() -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    }

    fn wait_port(port: u16) {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("zkfc rpc port {port} did not open");
    }
}
