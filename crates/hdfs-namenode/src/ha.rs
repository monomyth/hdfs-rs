//! HA service for the NameNode process.
//!
//! The process starts in standby. `transitionToActive` runs
//! [`crate::transition_to_active`] and reports active only after that call
//! has recovered the edit log, caught up to the checkpoint, and synced
//! `OP_START_LOG_SEGMENT`. `getServiceStatus` before that stays standby.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use hdfs_journalnode::JournalFormat;
use hdfs_proto::vendor::hadoop::common::{
    rpc_response_header_proto, GetServiceStatusRequestProto, GetServiceStatusResponseProto,
    HaServiceStateProto, IpcConnectionContextProto, MonitorHealthRequestProto,
    MonitorHealthResponseProto, RequestHeaderProto, RpcRequestHeaderProto, RpcResponseHeaderProto,
    TransitionToActiveRequestProto, TransitionToActiveResponseProto,
    TransitionToObserverRequestProto, TransitionToObserverResponseProto,
    TransitionToStandbyRequestProto, TransitionToStandbyResponseProto,
};
use hdfs_proto::HdfsError;
use prost::Message;

use crate::active::{prepare_transition, ActiveWriter, FailoverController, PreparedLocal};
use crate::lease::LeaseManager;
use crate::qwriter::{prepare_qjournal, PreparedRemote, RemoteActiveWriter};

fn readable_journals(journals: &[std::path::PathBuf], journal_id: &str) -> Vec<std::path::PathBuf> {
    journals
        .iter()
        .map(|dir| {
            if dir.join("current").join("VERSION").is_file() || dir.join("VERSION").is_file() {
                return dir.clone();
            }
            let nested = dir.join(journal_id);
            if nested.join("current").join("VERSION").is_file() {
                return nested;
            }
            dir.clone()
        })
        .collect()
}

enum Promotion<C: FailoverController> {
    Local(PreparedLocal<C>),
    Remote(PreparedRemote<C>),
}

impl<C: FailoverController> Promotion<C> {
    fn next_txid(&self) -> u64 {
        match self {
            Promotion::Local(prepared) => prepared.next_txid(),
            Promotion::Remote(prepared) => prepared.next_txid(),
        }
    }
}

const RPC_VERSION: u8 = 9;
const PING_CALL_ID: i32 = -4;
const CONNECTION_CONTEXT_CALL_ID: i32 = -3;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Standby,
    Active,
    Observer,
}

struct Service<C: FailoverController> {
    journals: Vec<std::path::PathBuf>,
    journal_id: String,
    format: JournalFormat,
    last_applied: u64,
    controller: C,
    /// `qjournal://` target. When set, `transitionToActive` fences over RPC
    /// and does not open these directories.
    qjournal: Option<String>,
    writer: Option<ActiveWriter<C>>,
    remote: Option<RemoteActiveWriter<C>>,
    role: Role,
    /// Standby in safemode is not ready to become active
    /// (`NameNode.java` 2065-2067). Manual safemode sets this true. A short
    /// volume while active does too (`FSNamesystem.java` 4590-4597).
    safemode: bool,
    /// `setSafeMode(ENTER)` rather than the resource monitor.
    manual_safemode: bool,
    /// `enterSafeMode(true)` from `NameNodeResourceMonitor`. Cleared on
    /// standby (`TestHASafeMode.testTransitionToStandbyWhenSafeModeWithResourcesLow`).
    safemode_from_resources: bool,
    /// `dfs.ha.nn.not-become-active-in-safemode`.
    refuse_active_in_safemode: bool,
    /// Local edits directories `NameNodeResourceChecker` stats.
    volumes: Vec<Volume>,
    /// Open-file leases renewed on the transition into active.
    leases: LeaseManager,
    /// `dfs.permissions.superusergroup` from the process config.
    supergroup: String,
    /// Read-only tail. `transitionToActive` is refused and never opens a writer.
    tail_only: bool,
    /// Client and DataNode protocol state.
    process: Arc<Mutex<crate::process::NameNodeProcess>>,
    /// HTTP address for `/jmx` and `/imagetransfer`. Empty means do not bind.
    http_addr: String,
}

/// One directory `NameNodeResourceChecker.CheckedVolume` stats.
#[derive(Clone)]
pub(crate) struct Volume {
    pub(crate) path: std::path::PathBuf,
    pub(crate) required: bool,
    /// `dfs.namenode.resource.du.reserved`. Available bytes below this are short.
    pub(crate) reserved: u64,
}

const DU_RESERVED_DEFAULT: u64 = 104_857_600;

#[allow(clippy::too_many_arguments)]
fn new_service<C: FailoverController>(
    journals: Vec<std::path::PathBuf>,
    journal_id: String,
    format: JournalFormat,
    last_applied: u64,
    controller: C,
    qjournal: Option<String>,
    reserved: u64,
    supergroup: &str,
) -> Service<C> {
    let volumes = if reserved == u64::MAX && journals.is_empty() {
        vec![Volume {
            path: std::env::temp_dir(),
            required: true,
            reserved,
        }]
    } else {
        journals
            .iter()
            .cloned()
            .map(|path| Volume {
                path,
                required: true,
                reserved,
            })
            .collect()
    };
    Service {
        journals,
        journal_id,
        format,
        last_applied,
        controller,
        qjournal,
        writer: None,
        remote: None,
        role: Role::Standby,
        safemode: false,
        manual_safemode: false,
        safemode_from_resources: false,
        refuse_active_in_safemode: false,
        volumes,
        leases: LeaseManager::new(),
        supergroup: supergroup.to_string(),
        tail_only: false,
        process: crate::process::take_served(),
        http_addr: HTTP_ADDR
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone(),
    }
}

impl<C: FailoverController> Service<C> {
    fn namesystem(&self) -> std::sync::MutexGuard<'_, crate::process::NameNodeProcess> {
        self.process.lock().unwrap_or_else(|err| err.into_inner())
    }
}

/// HA RPC for a process that only tails. `transitionToActive` is
/// `ServiceFailedException` and does not call the journal writer.
pub fn serve_ha_tail_only(
    listener: TcpListener,
    name_dir: std::path::PathBuf,
    supergroup: &str,
    stop: &AtomicBool,
) -> Result<(), HdfsError> {
    let mut service = new_service(
        Vec::new(),
        String::new(),
        JournalFormat::hadoop_3_5(0, "CID-tail"),
        0,
        FailoverLease::held(),
        None,
        DU_RESERVED_DEFAULT,
        supergroup,
    );
    service.tail_only = true;
    service.volumes = vec![Volume {
        path: name_dir,
        required: true,
        reserved: DU_RESERVED_DEFAULT,
    }];
    serve_loop(listener, service, stop)
}

const CANNOT_BECOME_ACTIVE: &str = "The NameNode cannot become active.";

/// Default `dfs.permissions.superusergroup`.
const SUPERGROUP: &str = "supergroup";

static HTTP_ADDR: Mutex<String> = Mutex::new(String::new());

/// Bind `/jmx` and `/imagetransfer` on this address for the next HA serve.
pub fn set_http_address(addr: &str) {
    *HTTP_ADDR.lock().unwrap_or_else(|err| err.into_inner()) = addr.to_string();
}

/// `FSPermissionChecker.java` 115. The short user equals the filesystem owner,
/// or `UserGroupInformation.getGroupsSet` contains the supergroup.
pub(crate) fn is_superuser(user: &str, groups: &[&str], owner: &str, supergroup: &str) -> bool {
    user == owner || groups.contains(&supergroup)
}

/// `UserGroupInformation` login when security is off (`UserGroupInformation.java` 204-215).
/// `HADOOP_USER_NAME`, otherwise the OS account.
pub(crate) fn process_user() -> String {
    if let Ok(user) = std::env::var("HADOOP_USER_NAME") {
        if !user.is_empty() {
            return user;
        }
    }
    let output = std::process::Command::new("id").arg("-un").output();
    if let Ok(output) = output {
        if output.status.success() {
            let name = String::from_utf8_lossy(&output.stdout).trim().to_string();
            if !name.is_empty() {
                return name;
            }
        }
    }
    std::env::var("USER").unwrap_or_else(|_| "nobody".into())
}

/// `Shell.getGroupsForUserCommand` then `ShellBasedUnixGroupsMapping.getUnixGroups`.
/// A missing account yields an empty set.
pub(crate) fn unix_groups(user: &str) -> Vec<String> {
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

/// Smallest passwd name other than the process user, and that user's primary group.
#[cfg(test)]
pub(crate) fn supergroup_member() -> (String, String) {
    let owner = process_user();
    let mut users = passwd_users();
    users.sort();
    for user in users {
        if user == owner {
            continue;
        }
        let groups = unix_groups(&user);
        if let Some(group) = groups.first() {
            return (user, group.clone());
        }
    }
    ("nobody".into(), "nogroup".into())
}

#[cfg(test)]
fn passwd_users() -> Vec<String> {
    let Ok(output) = std::process::Command::new("getent").arg("passwd").output() else {
        return Vec::new();
    };
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| line.split(':').next())
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .collect()
}

/// `ok` or `AccessControlException`. A missing caller is
/// `NameNode.getRemoteUser`: `Server.getRemoteUser()` null falls back to
/// `UserGroupInformation.getCurrentUser`, the process user.
pub(crate) fn superuser_code(caller: Option<&str>, supergroup: &str) -> &'static str {
    let user = match caller {
        Some(user) if !user.is_empty() => user.to_string(),
        _ => process_user(),
    };
    let groups = unix_groups(&user);
    let refs: Vec<&str> = groups.iter().map(String::as_str).collect();
    if is_superuser(&user, &refs, &process_user(), supergroup) {
        "ok"
    } else {
        "AccessControlException"
    }
}

fn connection_user(frame: &[u8]) -> Option<String> {
    let (_header, header_end) = split_delimited(frame).ok()?;
    let rest = frame.get(header_end..)?;
    let (body, _) = split_delimited(rest).ok()?;
    let context = IpcConnectionContextProto::decode(body).ok()?;
    context.user_info.and_then(|info| info.effective_user)
}

fn require_superuser(
    caller: Option<&str>,
    supergroup: &str,
    operation: &str,
) -> Result<(), HdfsError> {
    if superuser_code(caller, supergroup) == "ok" {
        return Ok(());
    }
    let user = match caller {
        Some(user) if !user.is_empty() => user.to_string(),
        _ => process_user(),
    };
    Err(HdfsError::Remote {
        class: "org.apache.hadoop.security.AccessControlException".into(),
        message: format!(
            "Access denied for user {user}. Superuser privilege is required for operation {operation}"
        ),
    })
}

/// Listen for Hadoop HA RPCs. `stop` ends the accept loop.
/// The supergroup is the default `dfs.permissions.superusergroup`.
pub fn serve_ha<C: FailoverController + Clone + 'static>(
    listener: TcpListener,
    journals: Vec<std::path::PathBuf>,
    journal_id: String,
    format: JournalFormat,
    last_applied: u64,
    controller: C,
    stop: &AtomicBool,
) -> Result<(), HdfsError> {
    serve_ha_with_supergroup(
        listener,
        journals,
        journal_id,
        format,
        last_applied,
        controller,
        stop,
        SUPERGROUP,
    )
}

/// [`serve_ha`] using `dfs.permissions.superusergroup` from the process config.
#[allow(clippy::too_many_arguments)]
pub fn serve_ha_with_supergroup<C: FailoverController + Clone + 'static>(
    listener: TcpListener,
    journals: Vec<std::path::PathBuf>,
    journal_id: String,
    format: JournalFormat,
    last_applied: u64,
    controller: C,
    stop: &AtomicBool,
    supergroup: &str,
) -> Result<(), HdfsError> {
    serve_loop(
        listener,
        new_service(
            journals,
            journal_id,
            format,
            last_applied,
            controller,
            None,
            DU_RESERVED_DEFAULT,
            supergroup,
        ),
        stop,
    )
}

/// [`serve_ha`] whose volume reserve is above the free space, so
/// `monitorHealth` throws `HealthCheckFailedException` (`NameNode.java` 2000-2003).
pub fn serve_ha_without_resources<C: FailoverController + Clone + 'static>(
    listener: TcpListener,
    journals: Vec<std::path::PathBuf>,
    journal_id: String,
    format: JournalFormat,
    last_applied: u64,
    controller: C,
    stop: &AtomicBool,
) -> Result<(), HdfsError> {
    serve_loop(
        listener,
        new_service(
            journals,
            journal_id,
            format,
            last_applied,
            controller,
            None,
            u64::MAX,
            SUPERGROUP,
        ),
        stop,
    )
}

/// [`serve_ha`] for a `qjournal://` URI. `transitionToActive` writes over RPC.
pub fn serve_ha_qjournal<C: FailoverController + Clone + 'static>(
    listener: TcpListener,
    uri: String,
    format: JournalFormat,
    last_applied: u64,
    controller: C,
    stop: &AtomicBool,
) -> Result<(), HdfsError> {
    serve_ha_qjournal_with_supergroup(
        listener,
        uri,
        format,
        last_applied,
        controller,
        stop,
        SUPERGROUP,
    )
}

/// [`serve_ha_qjournal`] using `dfs.permissions.superusergroup` from config.
pub fn serve_ha_qjournal_with_supergroup<C: FailoverController + Clone + 'static>(
    listener: TcpListener,
    uri: String,
    format: JournalFormat,
    last_applied: u64,
    controller: C,
    stop: &AtomicBool,
    supergroup: &str,
) -> Result<(), HdfsError> {
    serve_loop(
        listener,
        new_service(
            Vec::new(),
            String::new(),
            format,
            last_applied,
            controller,
            Some(uri),
            DU_RESERVED_DEFAULT,
            supergroup,
        ),
        stop,
    )
}

fn journal_lease_edits<C: FailoverController>(
    guard: &mut Service<C>,
    edits: &[crate::process::PendingEdit],
) -> Result<(), HdfsError> {
    for edit in edits {
        let txid = if let Some(writer) = guard.writer.as_mut() {
            writer.log_edit(edit.code, &edit.body)?
        } else if let Some(writer) = guard.remote.as_mut() {
            writer.log_edit(edit.code, &edit.body)?
        } else {
            return Err(HdfsError::Protocol(
                "active writer is not open for the lease monitor".into(),
            ));
        };
        guard.namesystem().note_applied(txid)?;
        guard.last_applied = txid;
    }
    Ok(())
}

fn serve_loop<C: FailoverController + Clone + 'static>(
    listener: TcpListener,
    service: Service<C>,
    stop: &AtomicBool,
) -> Result<(), HdfsError> {
    let http_addr = service.http_addr.clone();
    let service = Arc::new(Mutex::new(service));
    if !http_addr.is_empty() {
        let http_service = Arc::clone(&service);
        thread::spawn(move || serve_http(&http_addr, &http_service));
    }
    let lease_service = Arc::clone(&service);
    thread::spawn(move || loop {
        thread::sleep(Duration::from_secs(1));
        let mut guard = lease_service.lock().unwrap_or_else(|err| err.into_inner());
        if guard.namesystem().lease_monitor_running() {
            let edits = guard.namesystem().tick_leases();
            if let Err(err) = journal_lease_edits(&mut guard, &edits) {
                tracing::warn!(%err, "lease monitor did not sync the edit log");
            }
            guard.namesystem().redundancy_tick();
        }
    });
    listener
        .set_nonblocking(true)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    while !stop.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, _)) => {
                let service = Arc::clone(&service);
                thread::spawn(move || {
                    let _ = serve_connection(stream, &service);
                });
            }
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(20));
            }
            Err(err) => return Err(HdfsError::Protocol(err.to_string())),
        }
    }
    Ok(())
}

fn serve_connection<C: FailoverController + Clone>(
    mut stream: std::net::TcpStream,
    service: &Mutex<Service<C>>,
) -> Result<(), HdfsError> {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let mut preamble = [0u8; 7];
    stream
        .read_exact(&mut preamble)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if &preamble[0..4] != b"hrpc" || preamble[4] != RPC_VERSION {
        return Err(HdfsError::Protocol(
            "namenode ha preamble is not hrpc version 9".into(),
        ));
    }
    let mut caller = None;
    loop {
        let frame = match read_frame(&mut stream) {
            Ok(frame) => frame,
            Err(_) => return Ok(()),
        };
        handle_frame(&mut stream, &frame, service, &mut caller)?;
    }
}

fn handle_frame<C: FailoverController + Clone>(
    stream: &mut impl Write,
    frame: &[u8],
    service: &Mutex<Service<C>>,
    caller: &mut Option<String>,
) -> Result<(), HdfsError> {
    let (header_bytes, header_end) = split_delimited(frame)?;
    let header = RpcRequestHeaderProto::decode(header_bytes)
        .map_err(|err| HdfsError::Protocol(format!("RPC request header: {err}")))?;
    if header.call_id == PING_CALL_ID {
        return write_success(stream, header.call_id, &[]);
    }
    if header.call_id == CONNECTION_CONTEXT_CALL_ID {
        if let Some(user) = connection_user(frame) {
            *caller = Some(user);
        }
        return Ok(());
    }
    if header.call_id < 0 {
        return Ok(());
    }
    let rest = frame.get(header_end..).unwrap_or_default();
    let (request_bytes, request_end) = split_delimited(rest)?;
    let request = RequestHeaderProto::decode(request_bytes)
        .map_err(|err| HdfsError::Protocol(format!("RPC request: {err}")))?;
    let body =
        take_delimited(rest.get(request_end..).unwrap_or_default()).unwrap_or_else(|_| Vec::new());
    let supergroup = {
        let guard = service.lock().unwrap_or_else(|err| err.into_inner());
        guard.supergroup.clone()
    };
    if !crate::nnrpc::is_namesystem_method(&request.method_name) {
        if let Err(err) = require_superuser(caller.as_deref(), &supergroup, &request.method_name) {
            let (class, message) = match err {
                HdfsError::Remote { class, message } => (Some(class), message),
                other => (None, other.to_string()),
            };
            return write_failure(stream, header.call_id, class, &message);
        }
    }
    match dispatch(&request.method_name, &body, service) {
        Ok(bytes) => write_success(stream, header.call_id, &bytes),
        Err(err) => {
            let (class, message) = match err {
                HdfsError::Remote { class, message } => (Some(class), message),
                other => (None, other.to_string()),
            };
            write_failure(stream, header.call_id, class, &message)
        }
    }
}

fn dispatch<C: FailoverController + Clone>(
    method: &str,
    body: &[u8],
    service: &Mutex<Service<C>>,
) -> Result<Vec<u8>, HdfsError> {
    match method {
        "getServiceStatus" => {
            let _ = GetServiceStatusRequestProto::decode(body);
            let mut guard = service.lock().unwrap_or_else(|err| err.into_inner());
            note_resources(&mut guard);
            let (state, ready, reason) = service_status(&guard);
            let mut out = Vec::new();
            GetServiceStatusResponseProto {
                state: state as i32,
                ready_to_become_active: Some(ready),
                not_ready_reason: reason,
            }
            .encode(&mut out)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
            Ok(out)
        }
        "monitorHealth" => {
            let _ = MonitorHealthRequestProto::decode(body);
            let mut guard = service.lock().unwrap_or_else(|err| err.into_inner());
            note_resources(&mut guard);
            if !resources_available(&guard.volumes) {
                return Err(HdfsError::Remote {
                    class: "org.apache.hadoop.ha.HealthCheckFailedException".into(),
                    message: "The NameNode has no resources available".into(),
                });
            }
            if guard.safemode && guard.refuse_active_in_safemode {
                return Err(HdfsError::Remote {
                    class: "org.apache.hadoop.ha.HealthCheckFailedException".into(),
                    message: "The NameNode is configured to report UNHEALTHY to ZKFC in Safemode."
                        .into(),
                });
            }
            let mut out = Vec::new();
            MonitorHealthResponseProto {}
                .encode(&mut out)
                .map_err(|err| HdfsError::Protocol(err.to_string()))?;
            Ok(out)
        }
        "transitionToActive" => {
            let _ = TransitionToActiveRequestProto::decode(body);
            let mut guard = service.lock().unwrap_or_else(|err| err.into_inner());
            if guard.tail_only {
                return Err(HdfsError::Remote {
                    class: "org.apache.hadoop.ha.ServiceFailedException".into(),
                    message: CANNOT_BECOME_ACTIVE.into(),
                });
            }
            if guard.role == Role::Observer {
                return Err(HdfsError::Remote {
                    class: "org.apache.hadoop.ha.ServiceFailedException".into(),
                    message: "Cannot transition from 'observer' to 'active'".into(),
                });
            }
            if guard.safemode && guard.refuse_active_in_safemode {
                return Err(HdfsError::Remote {
                    class: "org.apache.hadoop.ha.ServiceFailedException".into(),
                    message: "NameNode still not leave safemode".into(),
                });
            }
            if guard.role == Role::Active {
                let mut out = Vec::new();
                TransitionToActiveResponseProto {}
                    .encode(&mut out)
                    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
                return Ok(out);
            }
            if guard.writer.is_some() || guard.remote.is_some() {
                return Err(HdfsError::Protocol(
                    "active writer is already open while the role is standby".into(),
                ));
            }
            // Fence and recover first. The segment stays closed until the
            // namespace has caught up and active services are initialized.
            let journals = readable_journals(&guard.journals, &guard.journal_id);
            let qjournal = guard.qjournal.clone();
            let safemode = guard.safemode;
            let prepared = if let Some(uri) = qjournal.clone() {
                Promotion::Remote(prepare_qjournal(
                    &uri,
                    &guard.format,
                    guard.last_applied,
                    &guard.controller,
                )?)
            } else {
                Promotion::Local(prepare_transition(
                    &guard.journals,
                    &guard.journal_id,
                    &guard.format,
                    guard.last_applied,
                    &guard.controller,
                )?)
            };
            let start = prepared.next_txid();
            let tip = start.saturating_sub(1);
            let caught = guard
                .namesystem()
                .catch_up_until(&journals, qjournal.as_deref(), tip)?;
            if caught != tip {
                return Err(HdfsError::Protocol(format!(
                    "catch-up txid {caught} is not the recovered tip {tip}"
                )));
            }
            let have = guard.namesystem().txid();
            if have.saturating_add(1) != start {
                return Err(HdfsError::Protocol(format!(
                    "namespace txid {have} is not one behind segment {start}"
                )));
            }
            guard.namesystem().prepare_active_services(safemode)?;
            let now = guard.namesystem().now_ms();
            guard.leases.renew_all(now);
            match prepared {
                Promotion::Local(prepared) => {
                    let writer = prepared.open()?;
                    guard.writer = Some(writer);
                }
                Promotion::Remote(prepared) => {
                    let writer = prepared.open()?;
                    guard.remote = Some(writer);
                }
            }
            guard.namesystem().accept_segment_start(start)?;
            guard.last_applied = start;
            guard.role = Role::Active;
            let mut out = Vec::new();
            TransitionToActiveResponseProto {}
                .encode(&mut out)
                .map_err(|err| HdfsError::Protocol(err.to_string()))?;
            Ok(out)
        }
        "transitionToStandby" => {
            let _ = TransitionToStandbyRequestProto::decode(body);
            let mut guard = service.lock().unwrap_or_else(|err| err.into_inner());
            if guard.role != Role::Standby {
                // The failover lock stays held. Java becomes active again
                // (`NameNode.java` 2010-2024, `TestHAStateTransitions.java` 219).
                if let Some(writer) = guard.writer.as_mut() {
                    let end = writer.finalize_open()?;
                    guard.last_applied = end;
                }
                if let Some(writer) = guard.remote.as_mut() {
                    let end = writer.finalize_open()?;
                    guard.last_applied = end;
                }
                guard.writer = None;
                guard.remote = None;
                guard.role = Role::Standby;
                guard.namesystem().become_standby();
                if guard.safemode_from_resources {
                    guard.safemode_from_resources = false;
                    if !guard.manual_safemode {
                        guard.safemode = false;
                    }
                }
            }
            let mut out = Vec::new();
            TransitionToStandbyResponseProto {}
                .encode(&mut out)
                .map_err(|err| HdfsError::Protocol(err.to_string()))?;
            Ok(out)
        }
        "transitionToObserver" => {
            let _ = TransitionToObserverRequestProto::decode(body);
            let mut guard = service.lock().unwrap_or_else(|err| err.into_inner());
            if guard.role == Role::Active {
                return Err(HdfsError::Remote {
                    class: "org.apache.hadoop.ha.ServiceFailedException".into(),
                    message: "Cannot transition from 'active' to 'observer'".into(),
                });
            }
            if guard.safemode && guard.refuse_active_in_safemode {
                return Err(HdfsError::Remote {
                    class: "org.apache.hadoop.ha.ServiceFailedException".into(),
                    message: "NameNode still not leave safemode".into(),
                });
            }
            if guard.role != Role::Observer {
                guard.role = Role::Observer;
            }
            let mut out = Vec::new();
            TransitionToObserverResponseProto {}
                .encode(&mut out)
                .map_err(|err| HdfsError::Protocol(err.to_string()))?;
            Ok(out)
        }
        "refreshNodes" => {
            let guard = service.lock().unwrap_or_else(|err| err.into_inner());
            let (bytes, _) = crate::nnrpc::dispatch("refreshNodes", body, &mut guard.namesystem())?;
            Ok(bytes)
        }
        other if crate::nnrpc::is_namesystem_method(other) => {
            let mut guard = service.lock().unwrap_or_else(|err| err.into_inner());
            guard.namesystem().absorb_published();
            let (bytes, edits) = crate::nnrpc::dispatch(other, body, &mut guard.namesystem())?;
            for edit in edits {
                let txid = if let Some(writer) = guard.writer.as_mut() {
                    writer.log_edit(edit.code, &edit.body)?
                } else if let Some(writer) = guard.remote.as_mut() {
                    writer.log_edit(edit.code, &edit.body)?
                } else {
                    return Err(HdfsError::Protocol("active writer is not open".into()));
                };
                guard.namesystem().note_applied(txid)?;
                guard.last_applied = txid;
            }
            if other == "rollEditLog" || other == "rollEdits" {
                let txid = if let Some(writer) = guard.writer.as_mut() {
                    writer.roll_segment()?
                } else if let Some(writer) = guard.remote.as_mut() {
                    writer.roll_segment()?
                } else {
                    return Err(HdfsError::Protocol("active writer is not open".into()));
                };
                if txid > 0 {
                    guard.namesystem().note_applied(txid - 1)?;
                }
                guard.namesystem().note_applied(txid)?;
                guard.last_applied = txid;
                let mut out = Vec::new();
                if other == "rollEdits" {
                    hdfs_proto::vendor::hadoop::hdfs::RollEditsResponseProto {
                        new_segment_tx_id: txid,
                    }
                    .encode(&mut out)
                    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
                    return Ok(out);
                }
                hdfs_proto::vendor::hadoop::hdfs::CheckpointSignatureProto {
                    block_pool_id: format!("BP-{}", guard.format.namespace_id),
                    most_recent_checkpoint_tx_id: 0,
                    cur_segment_tx_id: txid,
                    storage_info: hdfs_proto::vendor::hadoop::hdfs::StorageInfoProto {
                        layout_version: guard.format.layout_version as u32,
                        namespce_id: guard.format.namespace_id as u32,
                        cluster_id: guard.format.cluster_id.clone(),
                        c_time: guard.format.ctime as u64,
                    },
                }
                .encode(&mut out)
                .map_err(|err| HdfsError::Protocol(err.to_string()))?;
                return Ok(out);
            }
            Ok(bytes)
        }
        other => Err(HdfsError::Protocol(format!("no such method {other}"))),
    }
}

/// `NameNodeResourcePolicy.areResourcesAvailable`. An empty list is available
/// (`NameNodeResourcePolicy.java` 54-56). A required volume under its reserve
/// is not (`NameNodeResourceChecker.java` 81-91).
pub(crate) fn resources_available(volumes: &[Volume]) -> bool {
    if volumes.is_empty() {
        return true;
    }
    let mut required = 0u32;
    let mut redundant = 0u32;
    let mut redundant_down = 0u32;
    for volume in volumes {
        let ok = available_bytes(&volume.path) >= volume.reserved;
        if volume.required {
            required += 1;
            if !ok {
                return false;
            }
        } else {
            redundant += 1;
            if !ok {
                redundant_down += 1;
            }
        }
    }
    if redundant == 0 {
        return required > 0;
    }
    redundant.saturating_sub(redundant_down) >= 1
}

fn available_bytes(path: &std::path::Path) -> u64 {
    let Ok(stat) = rustix::fs::statvfs(path) else {
        return 0;
    };
    stat.f_bavail.saturating_mul(stat.f_frsize)
}

/// Cache the volume check. While active, a short volume enters safemode
/// (`FSNamesystem.java` 4589-4597) and a recovery leaves it (4598-4601).
fn note_resources<C: FailoverController>(guard: &mut Service<C>) {
    let ok = resources_available(&guard.volumes);
    if !ok && guard.role == Role::Active {
        guard.safemode_from_resources = true;
        guard.safemode = true;
    } else if ok && guard.safemode_from_resources {
        guard.safemode_from_resources = false;
        if !guard.manual_safemode {
            guard.safemode = false;
        }
    }
}

/// `NameNode.getServiceStatus` (`NameNode.java` 2064-2074).
fn service_status<C: FailoverController>(
    guard: &Service<C>,
) -> (HaServiceStateProto, bool, Option<String>) {
    if guard.tail_only && matches!(guard.role, Role::Standby | Role::Observer) {
        return (
            HaServiceStateProto::Standby,
            false,
            Some(CANNOT_BECOME_ACTIVE.into()),
        );
    }
    match guard.role {
        Role::Active => (HaServiceStateProto::Active, true, None),
        Role::Standby if guard.safemode => (
            HaServiceStateProto::Standby,
            false,
            Some("The NameNode is in safemode. ".into()),
        ),
        Role::Standby => (HaServiceStateProto::Standby, true, None),
        Role::Observer => (
            HaServiceStateProto::Observer,
            false,
            Some("State is observer".into()),
        ),
    }
}

fn write_success(stream: &mut impl Write, call_id: i32, body: &[u8]) -> Result<(), HdfsError> {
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
) -> Result<(), HdfsError> {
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
) -> Result<(), HdfsError> {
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
    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    // A success carries a delimited response. An error is the header alone.
    // `Client.receiveRpcResponse` rejects leftover bytes (`Client.java` 1270-1272).
    if status == rpc_response_header_proto::RpcStatusProto::Success as i32 {
        write_delimited(&mut payload, body);
    }
    write_frame(stream, &payload)?;
    stream
        .flush()
        .map_err(|err| HdfsError::Protocol(err.to_string()))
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

fn split_delimited(data: &[u8]) -> Result<(&[u8], usize), HdfsError> {
    let (len, header) = read_varint(data)?;
    let end = header
        .checked_add(len)
        .filter(|end| *end <= data.len())
        .ok_or_else(|| HdfsError::Protocol("rpc message is truncated".into()))?;
    Ok((&data[header..end], end))
}

fn take_delimited(data: &[u8]) -> Result<Vec<u8>, HdfsError> {
    let (bytes, _) = split_delimited(data)?;
    Ok(bytes.to_vec())
}

fn read_varint(data: &[u8]) -> Result<(usize, usize), HdfsError> {
    let mut value = 0usize;
    for (index, byte) in data.iter().enumerate().take(10) {
        let shift = index * 7;
        if shift >= usize::BITS as usize {
            return Err(HdfsError::Protocol("rpc varint overflows".into()));
        }
        value |= usize::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok((value, index + 1));
        }
    }
    Err(HdfsError::Protocol("rpc varint is truncated".into()))
}

fn write_frame(stream: &mut impl Write, bytes: &[u8]) -> Result<(), HdfsError> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| HdfsError::Protocol("rpc frame does not fit a 32-bit length".into()))?;
    stream
        .write_all(&len.to_be_bytes())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    stream
        .write_all(bytes)
        .map_err(|err| HdfsError::Protocol(err.to_string()))
}

fn read_frame(stream: &mut impl Read) -> Result<Vec<u8>, HdfsError> {
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let len = usize::try_from(u32::from_be_bytes(len_buf)).unwrap_or(usize::MAX);
    if len > 16 * 1024 * 1024 {
        return Err(HdfsError::Protocol("rpc frame is too large".into()));
    }
    let mut buf = vec![0u8; len];
    stream
        .read_exact(&mut buf)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(buf)
}

/// The process lock for a manual failover. It starts held. `release_lock`
/// (standby transition) makes the next confirm fail, so a revoked lock stops
/// recovery, the writer sync, and a later log.
#[derive(Clone)]
pub struct FailoverLease {
    held: Arc<AtomicBool>,
}

impl FailoverLease {
    #[must_use]
    pub fn held() -> Self {
        Self {
            held: Arc::new(AtomicBool::new(true)),
        }
    }
}

impl FailoverController for FailoverLease {
    fn confirm_lock(&self) -> Result<(), HdfsError> {
        if self.held.load(Ordering::SeqCst) {
            Ok(())
        } else {
            Err(HdfsError::Protocol("failover lock is not held".into()))
        }
    }

    fn release_lock(&self) {
        self.held.store(false, Ordering::SeqCst);
    }
}

fn serve_http<C: FailoverController>(addr: &str, service: &Mutex<Service<C>>) {
    let Ok(listener) = TcpListener::bind(addr) else {
        tracing::error!(%addr, "namenode http bind failed");
        return;
    };
    for incoming in listener.incoming() {
        let Ok(mut stream) = incoming else {
            continue;
        };
        let _ = handle_http(&mut stream, service);
    }
}

fn handle_http<C: FailoverController>(
    stream: &mut std::net::TcpStream,
    service: &Mutex<Service<C>>,
) -> Result<(), HdfsError> {
    let (head, rest) = read_http_head(stream)?;
    let line = head.lines().next().unwrap_or("");
    let path = line.split_whitespace().nth(1).unwrap_or("");
    if line.starts_with("PUT ") && path.starts_with("/imagetransfer") {
        let txid = query_u64(line, "txid=").unwrap_or(0);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or(0);
        let body = read_http_body(stream, &head, rest)?;
        let status = {
            let guard = service.lock().unwrap_or_else(|err| err.into_inner());
            let status = guard.namesystem().admit_upload(txid, now);
            status
        };
        if status != 200 {
            write_http(stream, status, b"")?;
            return Ok(());
        }
        let saved = persist_image(service, txid, &head, &body);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or(0);
        let guard = service.lock().unwrap_or_else(|err| err.into_inner());
        guard.namesystem().finish_upload(txid, now, saved.is_ok());
        match saved {
            Ok(()) => write_http(stream, 200, b"")?,
            Err(_) => write_http(stream, 500, b"")?,
        }
        return Ok(());
    }
    if line.starts_with("GET ") && path.starts_with("/jmx") {
        let guard = service.lock().unwrap_or_else(|err| err.into_inner());
        guard.namesystem().absorb_published();
        let (files, blocks, cap, used, rem, live) = guard.namesystem().stats();
        let stale = u64::try_from(guard.namesystem().stale_storages()).unwrap_or(u64::MAX);
        let payload = crate::hajmx::jmx_document(
            guard.namesystem().jmx_state(),
            files,
            blocks,
            cap,
            used,
            rem,
            live,
            stale,
        );
        drop(guard);
        let header = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            payload.len()
        );
        stream
            .write_all(header.as_bytes())
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        stream
            .write_all(payload.as_bytes())
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        return Ok(());
    }
    write_http(stream, 404, b"")
}

fn persist_image<C: FailoverController>(
    service: &Mutex<Service<C>>,
    txid: u64,
    head: &str,
    body: &[u8],
) -> Result<(), HdfsError> {
    let guard = service.lock().unwrap_or_else(|err| err.into_inner());
    let namesystem = guard.namesystem();
    let Some(dir) = namesystem.name_dir() else {
        return Err(HdfsError::Protocol("name directory is not set".into()));
    };
    let current = dir.to_path_buf().join("current");
    let name = format!("fsimage_{txid:019}");
    let image = current.join(&name);
    if image.is_file() {
        return Err(HdfsError::Protocol("checkpoint txid already exists".into()));
    }
    let tmp = current.join(format!("{name}.tmp"));
    std::fs::write(&tmp, body).map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let mut digest = crate::md5::Md5::new();
    digest.update(body);
    let hex = crate::md5::hex(&digest.finish());
    if let Some(advertised) = header_value(head, "X-MD5-Digest") {
        if !advertised.eq_ignore_ascii_case(&hex) {
            let _ = std::fs::remove_file(&tmp);
            return Err(HdfsError::Protocol("uploaded image md5 mismatch".into()));
        }
    }
    std::fs::rename(&tmp, &image).map_err(|err| HdfsError::Protocol(err.to_string()))?;
    std::fs::write(
        current.join(format!("{name}.md5")),
        format!("{hex} *{name}\n"),
    )
    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(())
}

fn read_http_head(stream: &mut std::net::TcpStream) -> Result<(String, Vec<u8>), HdfsError> {
    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    while !buf.windows(4).any(|window| window == b"\r\n\r\n") {
        stream
            .read_exact(&mut byte)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        buf.push(byte[0]);
        if buf.len() > 64 * 1024 {
            return Err(HdfsError::Protocol("http header is too large".into()));
        }
    }
    let split = buf
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap_or(buf.len());
    let head = String::from_utf8_lossy(&buf[..split]).into_owned();
    let rest = buf.get(split + 4..).unwrap_or(&[]).to_vec();
    Ok((head, rest))
}

fn read_http_body(
    stream: &mut std::net::TcpStream,
    head: &str,
    mut rest: Vec<u8>,
) -> Result<Vec<u8>, HdfsError> {
    if header_value(head, "Transfer-Encoding")
        .is_some_and(|value| value.eq_ignore_ascii_case("chunked"))
    {
        return read_chunked(stream, rest);
    }
    let len = header_value(head, "Content-Length")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    while rest.len() < len {
        let mut buf = vec![0u8; len - rest.len()];
        let n = stream
            .read(&mut buf)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        if n == 0 {
            break;
        }
        rest.extend_from_slice(&buf[..n]);
    }
    rest.truncate(len);
    Ok(rest)
}

fn read_chunked(stream: &mut std::net::TcpStream, mut rest: Vec<u8>) -> Result<Vec<u8>, HdfsError> {
    let mut body = Vec::new();
    loop {
        while !rest.windows(2).any(|window| window == b"\r\n") {
            let mut byte = [0u8; 1];
            stream
                .read_exact(&mut byte)
                .map_err(|err| HdfsError::Protocol(err.to_string()))?;
            rest.push(byte[0]);
        }
        let split = rest
            .windows(2)
            .position(|window| window == b"\r\n")
            .unwrap_or(0);
        let size_text = String::from_utf8_lossy(&rest[..split]);
        let size = usize::from_str_radix(size_text.trim(), 16)
            .map_err(|_| HdfsError::Protocol("chunk size is not hex".into()))?;
        rest.drain(..split + 2);
        if size == 0 {
            break;
        }
        while rest.len() < size + 2 {
            let mut buf = vec![0u8; size + 2 - rest.len()];
            let n = stream
                .read(&mut buf)
                .map_err(|err| HdfsError::Protocol(err.to_string()))?;
            if n == 0 {
                break;
            }
            rest.extend_from_slice(&buf[..n]);
        }
        if rest.len() < size {
            return Err(HdfsError::Protocol("chunked body is truncated".into()));
        }
        body.extend_from_slice(&rest[..size]);
        rest.drain(..size + 2);
    }
    Ok(body)
}

fn header_value<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines().skip(1).find_map(|line| {
        let (key, value) = line.split_once(':')?;
        if key.eq_ignore_ascii_case(name) {
            Some(value.trim())
        } else {
            None
        }
    })
}

fn write_http(stream: &mut std::net::TcpStream, status: u16, body: &[u8]) -> Result<(), HdfsError> {
    let header = format!(
        "HTTP/1.1 {status} \r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream
        .write_all(header.as_bytes())
        .and_then(|()| stream.write_all(body))
        .map_err(|err| HdfsError::Protocol(err.to_string()))
}

fn query_u64(line: &str, key: &str) -> Option<u64> {
    let rest = line.split(key).nth(1)?;
    let digits: String = rest.chars().take_while(|ch| ch.is_ascii_digit()).collect();
    digits.parse().ok()
}

#[cfg(test)]
#[derive(Clone)]
struct Boom;

#[cfg(test)]
impl FailoverController for Boom {
    fn confirm_lock(&self) -> Result<(), HdfsError> {
        panic!("tail-only standby called the failover controller");
    }
}

/// Used by the tail test. `transitionToActive` must not touch a writer.
#[cfg(test)]
pub(crate) fn tail_only_active_is_refused() {
    let service = Mutex::new({
        let mut service = new_service(
            Vec::new(),
            String::new(),
            JournalFormat::hadoop_3_5(0, "CID-tail"),
            0,
            Boom,
            None,
            DU_RESERVED_DEFAULT,
            SUPERGROUP,
        );
        service.tail_only = true;
        service
    });
    let status = GetServiceStatusResponseProto::decode(
        dispatch("getServiceStatus", &[], &service)
            .unwrap()
            .as_slice(),
    )
    .unwrap();
    assert_eq!(status.state, HaServiceStateProto::Standby as i32);
    assert_eq!(status.ready_to_become_active, Some(false));
    assert_eq!(
        status.not_ready_reason.as_deref(),
        Some(CANNOT_BECOME_ACTIVE)
    );
    let err = dispatch("transitionToActive", &[], &service).unwrap_err();
    let HdfsError::Remote { class, message } = err else {
        panic!("expected a remote failure, got {err}");
    };
    assert!(class.ends_with("ServiceFailedException"), "{class}");
    assert_eq!(message, CANNOT_BECOME_ACTIVE);
    dispatch("transitionToStandby", &[], &service).unwrap();
    dispatch("monitorHealth", &[], &service).unwrap();
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::sync::atomic::AtomicBool;
    use std::thread;
    use std::time::Duration;

    use hdfs_journalnode::{Epoch, JournalFormat, Quorum};
    use hdfs_proto::vendor::hadoop::common::{
        rpc_response_header_proto, GetServiceStatusResponseProto, HaRequestSource,
        HaServiceStateProto, HaStateChangeRequestInfoProto, RequestHeaderProto,
        RpcRequestHeaderProto, RpcResponseHeaderProto, TransitionToActiveRequestProto,
    };
    use prost::Message;

    use super::*;

    #[test]
    fn the_namenode_service_reports_active_only_after_transition() {
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-ha-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&scratch);
        std::fs::create_dir_all(&scratch).unwrap();
        let dirs: Vec<_> = (0..3)
            .map(|index| scratch.join(format!("jn{index}")))
            .collect();
        {
            let quorum =
                Quorum::open(&dirs, "ns1", &JournalFormat::hadoop_3_5(7, "CID-test")).unwrap();
            quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
            quorum.start_segment(Epoch::new(1), 1).unwrap();
            quorum
                .journal(
                    Epoch::new(1),
                    1,
                    1,
                    &hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::Start, 1),
                )
                .unwrap();
        }
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let stop = AtomicBool::new(false);
        let server = thread::spawn(move || {
            serve_ha(
                listener,
                dirs,
                "ns1".into(),
                JournalFormat::hadoop_3_5(7, "CID-test"),
                0,
                FailoverLease::held(),
                &stop,
            )
            .unwrap();
        });
        thread::sleep(Duration::from_millis(50));
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client.write_all(b"hrpc").unwrap();
        client.write_all(&[9, 0, 0]).unwrap();
        let standby = call(&mut client, 0, "getServiceStatus", &[]);
        assert_eq!(standby.state, HaServiceStateProto::Standby as i32);
        assert_eq!(standby.ready, Some(true));
        let _ = call(
            &mut client,
            1,
            "transitionToActive",
            &TransitionToActiveRequestProto {
                req_info: HaStateChangeRequestInfoProto {
                    req_source: HaRequestSource::RequestByUser as i32,
                },
            }
            .encode_to_vec(),
        );
        let active = call(&mut client, 2, "getServiceStatus", &[]);
        assert_eq!(active.state, HaServiceStateProto::Active as i32);
        assert_eq!(active.ready, Some(true), "active is ready to become active");
        let refused = rpc(&mut client, 3, "transitionToObserver", &[]);
        assert!(
            refused
                .exception_class_name
                .as_deref()
                .is_some_and(|name| name.ends_with("ServiceFailedException")),
            "{refused:?}"
        );
        let _ = call(&mut client, 4, "transitionToStandby", &[]);
        // The lock is still held, so active again succeeds
        // (`TestHAStateTransitions.testManualFailoverAndFailback` line 219).
        let _ = call(
            &mut client,
            9,
            "transitionToActive",
            &TransitionToActiveRequestProto {
                req_info: HaStateChangeRequestInfoProto {
                    req_source: HaRequestSource::RequestByUser as i32,
                },
            }
            .encode_to_vec(),
        );
        let again = call(&mut client, 10, "getServiceStatus", &[]);
        assert_eq!(again.state, HaServiceStateProto::Active as i32);
        assert_eq!(again.ready, Some(true));
        let _ = call(&mut client, 11, "transitionToStandby", &[]);
        let _ = call(&mut client, 5, "transitionToObserver", &[]);
        let observer = call(&mut client, 6, "getServiceStatus", &[]);
        assert_eq!(observer.state, HaServiceStateProto::Observer as i32);
        assert_eq!(observer.ready, Some(false));
        assert_eq!(observer.reason.as_deref(), Some("State is observer"));
        let blocked = rpc(&mut client, 7, "transitionToActive", &[]);
        assert!(
            blocked
                .exception_class_name
                .as_deref()
                .is_some_and(|name| name.ends_with("ServiceFailedException")),
            "{blocked:?}"
        );
        let _ = call(&mut client, 8, "monitorHealth", &[]);
        drop(client);
        // The server loop stops when the process ends; detach by leaking the stop flag
        // is unnecessary because the test can end the thread by dropping the listener
        // connection. Joining would block. Stop is moved into the thread.
        let _ = server.thread().id();
        let _ = std::fs::remove_dir_all(&scratch);
    }

    #[test]
    fn a_revoked_lease_rejects_the_next_confirm() {
        let lease = FailoverLease::held();
        lease.confirm_lock().unwrap();
        lease.release_lock();
        let err = lease.confirm_lock().unwrap_err();
        assert!(err.to_string().contains("failover lock"), "{err}");
    }

    #[test]
    fn a_non_superuser_is_rejected_and_the_supergroup_is_not() {
        let owner = process_user();
        assert!(is_superuser(&owner, &[], &owner, "supergroup"));
        assert!(is_superuser("alice", &["supergroup"], &owner, "supergroup"));
        assert!(!is_superuser("alice", &["users"], &owner, "supergroup"));
        let err = require_superuser(Some("alice"), SUPERGROUP, "monitorHealth").unwrap_err();
        assert!(err.to_string().contains("AccessControlException"), "{err}");
        assert!(err.to_string().contains("operation monitorHealth"), "{err}");
        require_superuser(None, SUPERGROUP, "monitorHealth").unwrap();
        require_superuser(Some(owner.as_str()), SUPERGROUP, "monitorHealth").unwrap();
    }

    /// The running service stores `dfs.permissions.superusergroup` from
    /// config. The default string is not what the check uses.
    #[test]
    fn the_service_reads_the_configured_supergroup() {
        let (member, group) = supergroup_member();
        let service = new_service(
            Vec::new(),
            "ns1".into(),
            JournalFormat::hadoop_3_5(0, "CID-group"),
            0,
            FailoverLease::held(),
            None,
            DU_RESERVED_DEFAULT,
            &group,
        );
        assert_eq!(service.supergroup, group);
        require_superuser(Some(&member), &service.supergroup, "monitorHealth").unwrap();
        let denied =
            require_superuser(Some("alice"), &service.supergroup, "monitorHealth").unwrap_err();
        assert!(
            denied.to_string().contains("AccessControlException"),
            "{denied}"
        );
        if group != SUPERGROUP {
            let defaulted =
                require_superuser(Some(&member), SUPERGROUP, "monitorHealth").unwrap_err();
            assert!(
                defaulted.to_string().contains("AccessControlException"),
                "{defaulted}"
            );
        }
    }

    #[test]
    fn a_safemode_standby_is_not_ready_and_a_short_volume_throws() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-ha-safe-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let service = std::sync::Mutex::new(new_service(
            vec![dir.clone()],
            "ns1".into(),
            JournalFormat::hadoop_3_5(0, "CID-health"),
            0,
            FailoverLease::held(),
            None,
            DU_RESERVED_DEFAULT,
            SUPERGROUP,
        ));
        {
            let mut guard = service.lock().unwrap_or_else(|err| err.into_inner());
            guard.manual_safemode = true;
            guard.safemode = true;
        }
        let status = GetServiceStatusResponseProto::decode(
            dispatch("getServiceStatus", &[], &service)
                .unwrap()
                .as_slice(),
        )
        .unwrap();
        assert_eq!(status.ready_to_become_active, Some(false));
        assert!(
            status
                .not_ready_reason
                .as_deref()
                .is_some_and(|reason| reason.starts_with("The NameNode is in safemode.")),
            "{status:?}"
        );
        {
            let mut guard = service.lock().unwrap_or_else(|err| err.into_inner());
            guard.manual_safemode = false;
            guard.safemode = false;
            guard.refuse_active_in_safemode = true;
            guard.manual_safemode = true;
            guard.safemode = true;
        }
        let refused = dispatch("transitionToActive", &[], &service).unwrap_err();
        assert!(
            refused.to_string().contains("still not leave safemode"),
            "{refused}"
        );
        let observer = dispatch("transitionToObserver", &[], &service).unwrap_err();
        assert!(
            observer.to_string().contains("still not leave safemode"),
            "{observer}"
        );
        {
            let mut guard = service.lock().unwrap_or_else(|err| err.into_inner());
            guard.manual_safemode = false;
            guard.safemode = false;
            guard.refuse_active_in_safemode = false;
            guard.volumes[0].reserved = u64::MAX;
        }
        let health = dispatch("monitorHealth", &[], &service).unwrap_err();
        assert!(
            health.to_string().contains("HealthCheckFailedException"),
            "{health}"
        );
        assert!(
            health
                .to_string()
                .contains("The NameNode has no resources available"),
            "{health}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn monitor_health_fails_without_resources() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let stop = AtomicBool::new(false);
        let _server = thread::spawn(move || {
            serve_ha_without_resources(
                listener,
                Vec::new(),
                "ns1".into(),
                JournalFormat::hadoop_3_5(0, "CID-health"),
                0,
                FailoverLease::held(),
                &stop,
            )
            .unwrap();
        });
        thread::sleep(Duration::from_millis(50));
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client.write_all(b"hrpc").unwrap();
        client.write_all(&[9, 0, 0]).unwrap();
        let health = rpc(&mut client, 1, "monitorHealth", &[]);
        assert!(
            health
                .exception_class_name
                .as_deref()
                .is_some_and(|name| name.ends_with("HealthCheckFailedException")),
            "{health:?}"
        );
        let unknown = rpc(&mut client, 2, "noSuchMethod", &[]);
        assert!(unknown.exception_class_name.is_none(), "{unknown:?}");
    }

    struct Status {
        state: i32,
        ready: Option<bool>,
        reason: Option<String>,
    }

    fn call(stream: &mut TcpStream, id: i32, method: &str, body: &[u8]) -> Status {
        let mut frame = Vec::new();
        RpcRequestHeaderProto {
            rpc_kind: None,
            rpc_op: None,
            call_id: id,
            client_id: vec![0; 16],
            retry_count: Some(0),
            trace_info: None,
            caller_context: None,
            state_id: None,
            router_federated_state: None,
            authorization_header: None,
        }
        .encode_length_delimited(&mut frame)
        .unwrap();
        RequestHeaderProto {
            method_name: method.into(),
            declaring_class_protocol_name: "org.apache.hadoop.ha.HAServiceProtocol".into(),
            client_protocol_version: 1,
        }
        .encode_length_delimited(&mut frame)
        .unwrap();
        write_delimited(&mut frame, body);
        let len = u32::try_from(frame.len()).unwrap();
        stream.write_all(&len.to_be_bytes()).unwrap();
        stream.write_all(&frame).unwrap();
        stream.flush().unwrap();
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).unwrap();
        let n = u32::from_be_bytes(len_buf) as usize;
        let mut reply = vec![0u8; n];
        stream.read_exact(&mut reply).unwrap();
        let header = RpcResponseHeaderProto::decode_length_delimited(reply.as_slice()).unwrap();
        assert_eq!(
            header.status,
            rpc_response_header_proto::RpcStatusProto::Success as i32,
            "{header:?}"
        );
        if method == "getServiceStatus" {
            let msg = GetServiceStatusResponseProto::decode(split_body(&reply).as_slice()).unwrap();
            Status {
                state: msg.state,
                ready: msg.ready_to_become_active,
                reason: msg.not_ready_reason,
            }
        } else {
            Status {
                state: 0,
                ready: None,
                reason: None,
            }
        }
    }

    fn rpc(stream: &mut TcpStream, id: i32, method: &str, body: &[u8]) -> RpcResponseHeaderProto {
        let mut frame = Vec::new();
        RpcRequestHeaderProto {
            rpc_kind: None,
            rpc_op: None,
            call_id: id,
            client_id: vec![0; 16],
            retry_count: Some(0),
            trace_info: None,
            caller_context: None,
            state_id: None,
            router_federated_state: None,
            authorization_header: None,
        }
        .encode_length_delimited(&mut frame)
        .unwrap();
        RequestHeaderProto {
            method_name: method.into(),
            declaring_class_protocol_name: "org.apache.hadoop.ha.HAServiceProtocol".into(),
            client_protocol_version: 1,
        }
        .encode_length_delimited(&mut frame)
        .unwrap();
        write_delimited(&mut frame, body);
        let len = u32::try_from(frame.len()).unwrap();
        stream.write_all(&len.to_be_bytes()).unwrap();
        stream.write_all(&frame).unwrap();
        stream.flush().unwrap();
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).unwrap();
        let n = u32::from_be_bytes(len_buf) as usize;
        let mut reply = vec![0u8; n];
        stream.read_exact(&mut reply).unwrap();
        RpcResponseHeaderProto::decode_length_delimited(reply.as_slice()).unwrap()
    }

    fn split_body(frame: &[u8]) -> Vec<u8> {
        let mut rest = frame;
        for _ in 0..1 {
            let (len, n) = varint(rest);
            rest = &rest[n + len..];
        }
        let (len, n) = varint(rest);
        rest[n..n + len].to_vec()
    }

    fn varint(data: &[u8]) -> (usize, usize) {
        let mut value = 0usize;
        for (index, byte) in data.iter().enumerate() {
            value |= usize::from(byte & 0x7f) << (index * 7);
            if byte & 0x80 == 0 {
                return (value, index + 1);
            }
        }
        (0, 0)
    }
}
