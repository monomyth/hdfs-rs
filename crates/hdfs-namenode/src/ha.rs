//! HA service for the NameNode process.
//!
//! The process starts in standby. While it is standby and
//! `dfs.namenode.shared.edits.dir` is `qjournal://`, a background tailer
//! reads the shared journals the way `EditLogTailer` does and applies those
//! edits to the namespace, and periodically saves checkpoints and uploads them
//! to peer NameNodes the way `StandbyCheckpointer` does. The tailer does not
//! write journals or fence. `transitionToActive` reports active only after the
//! namespace has every committed transaction, the journals are fenced and
//! recovered, and `OP_START_LOG_SEGMENT` is synced. `getServiceStatus`
//! before that stays standby.

use std::collections::{HashMap, VecDeque};
use std::io::{self, BufReader, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock, RwLockWriteGuard};
use std::thread;
use std::time::{Duration, Instant};

use hdfs_journalnode::JournalFormat;
use hdfs_proto::vendor::hadoop::common::{
    rpc_response_header_proto, GetServiceStatusRequestProto, GetServiceStatusResponseProto,
    HaServiceStateProto, IpcConnectionContextProto, MonitorHealthRequestProto,
    MonitorHealthResponseProto, RequestHeaderProto, RpcRequestHeaderProto, RpcResponseHeaderProto,
    TransitionToActiveRequestProto, TransitionToActiveResponseProto,
    TransitionToObserverRequestProto, TransitionToObserverResponseProto,
    TransitionToStandbyRequestProto, TransitionToStandbyResponseProto,
};
use hdfs_proto::vendor::hadoop::hdfs::{HaServiceStateRequestProto, HaServiceStateResponseProto};
use hdfs_proto::HdfsError;
use prost::Message;

use crate::active::{ActiveWriter, FailoverController, PreparedLocal};
use crate::lease::LeaseManager;
use crate::qwriter::{prepare_qjournal_tracking_fence, PreparedRemote, RemoteActiveWriter};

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

pub(crate) struct Service<C: FailoverController> {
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
    pub(crate) supergroup: String,
    /// Read-only tail. `transitionToActive` is refused and never opens a writer.
    tail_only: bool,
    /// Client and DataNode protocol state.
    process: Arc<RwLock<crate::process::NameNodeProcess>>,
    /// HTTP address for `/jmx` and `/imagetransfer`. Empty means do not bind.
    http_addr: String,
    /// `transitionToActive` is in progress. The tailer does not apply edits.
    /// Other HA role changes wait until this clears, matching Hadoop 3.5.0's
    /// `synchronized` `transitionTo*` methods (`NameNode.java` 2010-2051).
    promoting: bool,
    /// Same flag as `promoting`, readable without the service lock.
    promoting_now: Arc<AtomicBool>,
    /// Serializes journal drain, roll, and finalize so those RPCs can drop
    /// `service.write()` during network I/O without overlapping each other
    /// or a concurrent namesystem write. Health RPCs do not take this lock.
    journal_coord: Arc<Mutex<()>>,
    /// RPC authentication. SIMPLE unless the process loaded PQE credentials.
    pub(crate) rpc_security: hdfs_pqe::RpcSecurity,
    /// Set when the HA accept loop stops. The tailer exits on the next pass.
    halt: Arc<AtomicBool>,
    /// Set when promotion fails after the journals are fenced. The HA loop
    /// stops so the health monitor sees this node gone, matching Hadoop's
    /// `doImmediateShutdown` (`NameNode.java` 2192-2198).
    fatal: Arc<AtomicBool>,
    /// `dfs.namenode.state.context.enabled` (default false). Enables
    /// `GlobalStateIdContext` state ID headers and Observer deferral.
    state_context_enabled: bool,
    /// Notifies deferred Observer reads when `last_applied` advances or role changes.
    state_id_notify: Arc<(Mutex<u64>, Condvar)>,
}

impl<C: FailoverController> Service<C> {
    fn notify_state_id(&self, txid: u64) {
        let (lock, cvar) = &*self.state_id_notify;
        let mut cur = lock.lock().unwrap_or_else(|err| err.into_inner());
        if txid > *cur {
            *cur = txid;
        }
        cvar.notify_all();
    }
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
        process: {
            let proc = crate::process::take_served();
            let min_dn = ha_tail_settings().safemode_min_datanodes;
            {
                let mut guard = proc.write().unwrap_or_else(|err| err.into_inner());
                if min_dn > 0 {
                    guard.set_safemode_min_datanodes(min_dn);
                }
                let security = rpc_security();
                if security.requires_pqe() {
                    if let Some(identity) = security.identity.clone() {
                        guard.enable_pqe_tokens_shared(identity);
                    }
                }
            }
            proc
        },
        http_addr: HTTP_ADDR
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone(),
        promoting: false,
        promoting_now: Arc::new(AtomicBool::new(false)),
        journal_coord: Arc::new(Mutex::new(())),
        rpc_security: rpc_security(),
        halt: Arc::new(AtomicBool::new(false)),
        fatal: Arc::new(AtomicBool::new(false)),
        state_context_enabled: ha_tail_settings().state_context_enabled,
        state_id_notify: Arc::new((Mutex::new(last_applied), Condvar::new())),
    }
}

static RPC_SECURITY: Mutex<hdfs_pqe::RpcSecurity> = Mutex::new(hdfs_pqe::RpcSecurity {
    policy: hdfs_pqe::PqePolicy {
        authentication: hdfs_pqe::AuthMode::Simple,
        cipher: hdfs_pqe::PqeCipher::Aes256Gcm,
    },
    identity: None,
    trust: None,
});

/// Install NameNode RPC security for later `serve_ha*` calls.
pub fn set_rpc_security(security: hdfs_pqe::RpcSecurity) {
    *RPC_SECURITY.lock().unwrap_or_else(|err| err.into_inner()) = security;
}

fn rpc_security() -> hdfs_pqe::RpcSecurity {
    RPC_SECURITY
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .clone()
}

const SLOW_LOCK_HOLD: Duration = Duration::from_millis(2000);

thread_local! {
    static LOCK_OP: std::cell::Cell<&'static str> = const { std::cell::Cell::new("unknown") };
}

struct LockOpGuard {
    prev: &'static str,
}

impl Drop for LockOpGuard {
    fn drop(&mut self) {
        LOCK_OP.with(|cell| cell.set(self.prev));
    }
}

fn set_lock_op(op: &'static str) -> LockOpGuard {
    let prev = LOCK_OP.with(|cell| cell.replace(op));
    LockOpGuard { prev }
}

fn current_lock_op() -> &'static str {
    LOCK_OP.with(std::cell::Cell::get)
}

/// Write guard that logs a warning when the lock is held longer than 2 s.
pub(crate) struct TimedWriteGuard<'a, T> {
    inner: RwLockWriteGuard<'a, T>,
    started: Instant,
    lock: &'static str,
    op: &'static str,
}

impl<T> Drop for TimedWriteGuard<'_, T> {
    fn drop(&mut self) {
        let held = self.started.elapsed();
        if held >= SLOW_LOCK_HOLD {
            tracing::warn!(
                lock = self.lock,
                op = self.op,
                held_ms = u64::try_from(held.as_millis()).unwrap_or(u64::MAX),
                "lock held longer than 2000 ms"
            );
        }
    }
}

impl<T> Deref for TimedWriteGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.inner
    }
}

impl<T> DerefMut for TimedWriteGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.inner
    }
}

fn write_service<'a, C: FailoverController>(
    service: &'a RwLock<Service<C>>,
    op: &'static str,
) -> TimedWriteGuard<'a, Service<C>> {
    TimedWriteGuard {
        inner: service.write().unwrap_or_else(|err| err.into_inner()),
        started: Instant::now(),
        lock: "service",
        op,
    }
}

fn write_process(
    process: &RwLock<crate::process::NameNodeProcess>,
) -> TimedWriteGuard<'_, crate::process::NameNodeProcess> {
    TimedWriteGuard {
        inner: process.write().unwrap_or_else(|err| err.into_inner()),
        started: Instant::now(),
        lock: "namesystem",
        op: current_lock_op(),
    }
}

fn clone_journal_coord<C: FailoverController>(service: &RwLock<Service<C>>) -> Arc<Mutex<()>> {
    let guard = service.read().unwrap_or_else(|err| err.into_inner());
    Arc::clone(&guard.journal_coord)
}

impl<C: FailoverController> Service<C> {
    pub(crate) fn namesystem(&self) -> TimedWriteGuard<'_, crate::process::NameNodeProcess> {
        write_process(&self.process)
    }

    pub(crate) fn namesystem_read(
        &self,
    ) -> std::sync::RwLockReadGuard<'_, crate::process::NameNodeProcess> {
        self.process.read().unwrap_or_else(|err| err.into_inner())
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

/// Tail period, in-progress flag, journal timeouts, and active log-roll
/// settings for the next HA serve.
#[derive(Clone, Debug)]
pub struct HaTailSettings {
    pub period: Duration,
    pub in_progress: bool,
    /// `dfs.namenode.state.context.enabled` (default false).
    pub state_context_enabled: bool,
    pub select_timeout: Duration,
    pub http_open: Duration,
    pub http_read: Duration,
    /// `dfs.ha.log-roll.period` in milliseconds. Negative disables the roll.
    pub log_roll_period_ms: i64,
    pub roll_rpc_timeout: Duration,
    pub roll_timeout: Duration,
    pub roll_retries: u32,
    /// RPC addresses of the other NameNodes. Empty skips the roll.
    pub roll_targets: Vec<String>,
    /// `dfs.namenode.checkpoint.period` (default 3600s).
    pub checkpoint_period: Duration,
    /// `dfs.namenode.checkpoint.check.period` (default 60s).
    pub checkpoint_check: Duration,
    /// `dfs.namenode.checkpoint.txns` (default 1_000_000).
    pub checkpoint_txns: u64,
    /// HTTP URLs of peer NameNodes for `PUT /imagetransfer`.
    pub upload_targets: Vec<String>,
    /// `dfs.image.transfer.timeout` (default 60s).
    pub transfer_timeout: Duration,
    /// `dfs.namenode.safemode.min.datanodes` (default 0).
    pub safemode_min_datanodes: u32,
    /// `dfs.namenode.retention.purge` (default false).
    pub retention_purge: bool,
    /// `dfs.namenode.num.checkpoints.retained` (default 2).
    pub retention_checkpoints: u32,
    /// `dfs.namenode.num.extra.edits.retained` (default 1_000_000).
    pub extra_edits_retained: u64,
    /// `dfs.namenode.max.extra.edits.segments.retained` (default 10_000).
    pub max_extra_edits_segments: usize,
}

impl Default for HaTailSettings {
    fn default() -> Self {
        Self {
            period: Duration::from_secs(60),
            in_progress: false,
            state_context_enabled: false,
            select_timeout: Duration::from_millis(20_000),
            http_open: Duration::from_millis(60_000),
            http_read: Duration::from_millis(60_000),
            log_roll_period_ms: 120_000,
            roll_rpc_timeout: Duration::from_millis(20_000),
            roll_timeout: Duration::from_secs(60),
            roll_retries: 3,
            roll_targets: Vec::new(),
            checkpoint_period: Duration::from_secs(3600),
            checkpoint_check: Duration::from_secs(60),
            checkpoint_txns: 1_000_000,
            upload_targets: Vec::new(),
            transfer_timeout: Duration::from_secs(60),
            safemode_min_datanodes: 0,
            retention_purge: false,
            retention_checkpoints: 2,
            extra_edits_retained: 1_000_000,
            max_extra_edits_segments: 10_000,
        }
    }
}

static HA_TAIL: Mutex<HaTailSettings> = Mutex::new(HaTailSettings {
    period: Duration::from_secs(60),
    in_progress: false,
    state_context_enabled: false,
    select_timeout: Duration::from_millis(20_000),
    http_open: Duration::from_millis(60_000),
    http_read: Duration::from_millis(60_000),
    log_roll_period_ms: 120_000,
    roll_rpc_timeout: Duration::from_millis(20_000),
    roll_timeout: Duration::from_secs(60),
    roll_retries: 3,
    roll_targets: Vec::new(),
    checkpoint_period: Duration::from_secs(3600),
    checkpoint_check: Duration::from_secs(60),
    checkpoint_txns: 1_000_000,
    upload_targets: Vec::new(),
    transfer_timeout: Duration::from_secs(60),
    safemode_min_datanodes: 0,
    retention_purge: false,
    retention_checkpoints: 2,
    extra_edits_retained: 1_000_000,
    max_extra_edits_segments: 10_000,
});

/// Use these tail settings on the next `qjournal://` HA serve.
pub fn set_ha_tail(settings: HaTailSettings) {
    *HA_TAIL.lock().unwrap_or_else(|err| err.into_inner()) = settings;
}

type SupergroupReloader = Arc<dyn Fn() -> Result<Option<String>, HdfsError> + Send + Sync>;
static SERVED_SUPERGROUP_RELOADER: std::sync::OnceLock<Mutex<Option<SupergroupReloader>>> =
    std::sync::OnceLock::new();

/// Install a callback that reloads `dfs.permissions.superusergroup` from the
/// NameNode's configuration files when `refreshSuperUserGroupsConfiguration` is called.
pub fn set_supergroup_reloader(
    reloader: impl Fn() -> Result<Option<String>, HdfsError> + Send + Sync + 'static,
) {
    let slot = SERVED_SUPERGROUP_RELOADER.get_or_init(|| Mutex::new(None));
    *slot.lock().unwrap_or_else(|err| err.into_inner()) = Some(Arc::new(reloader));
}

fn reload_configured_supergroup() -> Result<Option<String>, HdfsError> {
    let Some(slot) = SERVED_SUPERGROUP_RELOADER.get() else {
        return Ok(None);
    };
    let reloader = slot.lock().unwrap_or_else(|err| err.into_inner()).clone();
    match reloader {
        Some(f) => f(),
        None => Ok(None),
    }
}

fn ha_tail_settings() -> HaTailSettings {
    HA_TAIL
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .clone()
}

/// Other NameNodes' RPC addresses for `rollEditLog`.
///
/// Hadoop 3.5.0 `HAUtil.getNameNodeId` uses `dfs.ha.namenode.id` when it is
/// set. Otherwise it matches this host against
/// `dfs.namenode.rpc-address.<nameservice>.<id>` (`DFSUtil.getSuffixIDs`,
/// `LOCAL_ADDRESS_MATCHER`). The live chip config omits the id, so the same
/// match is required here. `--standby --follow` keeps its own lookup.
#[must_use]
pub fn ha_roll_targets(extra: &std::collections::BTreeMap<String, String>) -> Vec<String> {
    let Some(ns) = nameservice_id(extra) else {
        return Vec::new();
    };
    let Some(mine) = local_namenode_id(extra, &ns) else {
        tracing::warn!(
            nameservice = %ns,
            "could not determine this NameNode id; the standby will not ask the active to roll"
        );
        return Vec::new();
    };
    let Some(nodes) = extra.get(&format!("dfs.ha.namenodes.{ns}")) else {
        return Vec::new();
    };
    nodes
        .split(',')
        .map(str::trim)
        .filter(|id| !id.is_empty() && *id != mine)
        .filter_map(|id| extra.get(&format!("dfs.namenode.rpc-address.{ns}.{id}")))
        .filter(|addr| !addr.is_empty())
        .cloned()
        .collect()
}

/// Other NameNodes' HTTP URLs for `StandbyCheckpointer` `PUT /imagetransfer`.
/// Uses the same `HAUtil.getNameNodeId` resolution as [`ha_roll_targets`].
#[must_use]
pub fn ha_upload_targets(extra: &std::collections::BTreeMap<String, String>) -> Vec<String> {
    let Some(ns) = nameservice_id(extra) else {
        return Vec::new();
    };
    let Some(mine) = local_namenode_id(extra, &ns) else {
        tracing::warn!(
            nameservice = %ns,
            "could not determine this NameNode id; standby checkpoints will stay local"
        );
        return Vec::new();
    };
    let Some(nodes) = extra.get(&format!("dfs.ha.namenodes.{ns}")) else {
        return Vec::new();
    };
    nodes
        .split(',')
        .map(str::trim)
        .filter(|id| !id.is_empty() && *id != mine)
        .filter_map(|id| extra.get(&format!("dfs.namenode.http-address.{ns}.{id}")))
        .filter(|addr| !addr.is_empty())
        .map(|addr| {
            if addr.starts_with("http://") || addr.starts_with("https://") {
                addr.clone()
            } else {
                format!("http://{addr}")
            }
        })
        .collect()
}

pub(crate) fn nameservice_id(extra: &std::collections::BTreeMap<String, String>) -> Option<String> {
    if let Some(id) = extra
        .get("dfs.nameservice.id")
        .filter(|value| !value.is_empty())
    {
        return Some(id.clone());
    }
    let listed = extra.get("dfs.nameservices")?;
    let ids: Vec<&str> = listed
        .split(',')
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .collect();
    if ids.len() == 1 {
        Some(ids[0].to_string())
    } else {
        None
    }
}

pub(crate) fn local_namenode_id(
    extra: &std::collections::BTreeMap<String, String>,
    ns: &str,
) -> Option<String> {
    if let Some(id) = extra
        .get("dfs.ha.namenode.id")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    {
        return Some(id.to_string());
    }
    let nodes = extra.get(&format!("dfs.ha.namenodes.{ns}"))?;
    let mut matched = None;
    for id in nodes.split(',').map(str::trim).filter(|id| !id.is_empty()) {
        let Some(addr) = extra.get(&format!("dfs.namenode.rpc-address.{ns}.{id}")) else {
            continue;
        };
        let host = addr.rsplit_once(':').map(|(host, _)| host).unwrap_or(addr);
        if host_is_local(host) {
            if matched.is_some() {
                return None;
            }
            matched = Some(id.to_string());
        }
    }
    matched
}

/// RPC address this NameNode should advertise. HA configs often omit the
/// unsuffixed `dfs.namenode.rpc-address` and only set the nameservice keys.
pub(crate) fn advertised_rpc_address(
    extra: &std::collections::BTreeMap<String, String>,
) -> Option<String> {
    if let Some(addr) = extra
        .get("dfs.namenode.rpc-address")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    {
        return Some(addr.to_string());
    }
    let ns = nameservice_id(extra)?;
    let id = local_namenode_id(extra, &ns)?;
    extra
        .get(&format!("dfs.namenode.rpc-address.{ns}.{id}"))
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn host_is_local(host: &str) -> bool {
    let host = host.trim().trim_matches(|ch| ch == '[' || ch == ']');
    if host.is_empty() {
        return false;
    }
    if host.eq_ignore_ascii_case("localhost")
        || host == "127.0.0.1"
        || host == "::1"
        || host == "0.0.0.0"
    {
        return true;
    }
    let mut names = local_host_names();
    if names.iter().any(|name| name.eq_ignore_ascii_case(host)) {
        return true;
    }
    let Ok(resolved) = std::net::ToSocketAddrs::to_socket_addrs(&(host, 0)) else {
        return false;
    };
    for addr in resolved {
        let ip = addr.ip().to_string();
        if names.iter().any(|name| name == &ip) {
            return true;
        }
        names.push(ip);
    }
    false
}

fn local_host_names() -> Vec<String> {
    let mut names = vec!["127.0.0.1".into(), "::1".into()];
    if let Ok(output) = std::process::Command::new("hostname").output() {
        let host = String::from_utf8_lossy(&output.stdout).trim().to_string();
        if !host.is_empty() {
            names.push(host);
        }
    }
    if let Ok(output) = std::process::Command::new("hostname").arg("-I").output() {
        for ip in String::from_utf8_lossy(&output.stdout).split_whitespace() {
            names.push(ip.to_string());
        }
    }
    names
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
                .unwrap_or_else(|| "nobody".into())
        })
        .clone()
}

/// `Shell.getGroupsForUserCommand` then `ShellBasedUnixGroupsMapping.getUnixGroups`.
/// A missing account yields an empty set.
pub fn unix_groups(user: &str) -> Vec<String> {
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

pub(crate) fn lookup_unix_groups(user: &str) -> Vec<String> {
    unix_groups(user)
}

/// In-process HA model. An absent caller is the process user, matching
/// Hadoop NameNode.getRemoteUser when there is no RPC call.
pub(crate) fn superuser_code(caller: Option<&str>, supergroup: &str) -> &'static str {
    let owned;
    let user = match caller.filter(|u| !u.is_empty()) {
        Some(user) => user,
        None => {
            owned = process_user();
            owned.as_str()
        }
    };
    let groups = crate::security::cached_unix_groups(user);
    let refs: Vec<&str> = groups.iter().map(String::as_str).collect();
    if is_superuser(user, &refs, &process_user(), supergroup) {
        "ok"
    } else {
        "AccessControlException"
    }
}

fn verify_presented_token(
    process: &RwLock<crate::process::NameNodeProcess>,
    presented_token: &Mutex<Option<hdfs_proto::vendor::hadoop::common::TokenProto>>,
) -> Result<(), HdfsError> {
    let token = presented_token
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .clone();
    let Some(token) = token else {
        return Ok(());
    };
    process
        .write()
        .unwrap_or_else(|err| err.into_inner())
        .verify_delegation_token(&token)
        .map(|_| ())
}

fn presented_token_is_set(
    presented_token: &Mutex<Option<hdfs_proto::vendor::hadoop::common::TokenProto>>,
) -> bool {
    presented_token
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .is_some()
}

fn bind_connection_caller(
    process: &RwLock<crate::process::NameNodeProcess>,
    presented_token: &Mutex<Option<hdfs_proto::vendor::hadoop::common::TokenProto>>,
    user: &str,
    real_user: Option<&str>,
) -> Result<String, HdfsError> {
    let Some(real_user) = real_user.filter(|value| !value.is_empty()) else {
        return Ok(user.to_string());
    };
    if let Some(token) = hdfs_pqe::parse_presented_token(real_user)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?
    {
        let ident = process
            .write()
            .unwrap_or_else(|err| err.into_inner())
            .verify_delegation_token(&token)?;
        *presented_token
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = Some(token);
        return Ok(ident.owner);
    }
    if real_user.starts_with(hdfs_pqe::TOKEN_PRESENT_PREFIX)
        || real_user.contains("HDFS_DELEGATION_TOKEN")
        || real_user.to_ascii_lowercase().contains("hmac-sha1")
    {
        return Err(HdfsError::Protocol(
            "presented delegation token is not a PQE ML-DSA-87 authenticator".into(),
        ));
    }
    Ok(user.to_string())
}

fn connection_identity(frame: &[u8]) -> Option<(String, Option<String>)> {
    let (_header, header_end) = split_delimited(frame).ok()?;
    let rest = frame.get(header_end..)?;
    let (body, _) = split_delimited(rest).ok()?;
    let context = IpcConnectionContextProto::decode(body).ok()?;
    let info = context.user_info?;
    let user = info.effective_user?;
    Some((user, info.real_user))
}

fn redact_register_keys(
    request: &[u8],
    response: Vec<u8>,
    caller: Option<&str>,
    supergroup: &str,
    pqe_verified: bool,
    process: &crate::process::NameNodeProcess,
) -> Result<Vec<u8>, HdfsError> {
    let req =
        hdfs_proto::vendor::hadoop::hdfs::datanode::RegisterDatanodeRequestProto::decode(request)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let id = &req.registration.datanode_id;
    let trusted = process.trusted_datanode_identity(
        &id.datanode_uuid,
        &id.host_name,
        &id.ip_addr,
        id.xfer_port,
    );
    if may_export_block_keys(caller, supergroup, pqe_verified, trusted) {
        return Ok(response);
    }
    let mut decoded =
        hdfs_proto::vendor::hadoop::hdfs::datanode::RegisterDatanodeResponseProto::decode(
            response.as_slice(),
        )
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    decoded.registration.keys = crate::block_tokens::disabled_exported_keys();
    let mut out = Vec::new();
    decoded
        .encode(&mut out)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(out)
}

fn redact_heartbeat_keys(
    request: &[u8],
    response: Vec<u8>,
    caller: Option<&str>,
    supergroup: &str,
    pqe_verified: bool,
    process: &crate::process::NameNodeProcess,
) -> Result<Vec<u8>, HdfsError> {
    let req = hdfs_proto::vendor::hadoop::hdfs::datanode::HeartbeatRequestProto::decode(request)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let id = &req.registration.datanode_id;
    let trusted = process.trusted_datanode_identity(
        &id.datanode_uuid,
        &id.host_name,
        &id.ip_addr,
        id.xfer_port,
    );
    if may_export_block_keys(caller, supergroup, pqe_verified, trusted) {
        return Ok(response);
    }
    let mut decoded = hdfs_proto::vendor::hadoop::hdfs::datanode::HeartbeatResponseProto::decode(
        response.as_slice(),
    )
    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    decoded.cmds.retain(|cmd| {
        cmd.cmd_type
            != hdfs_proto::vendor::hadoop::hdfs::datanode::datanode_command_proto::Type::KeyUpdateCommand
                as i32
    });
    let mut out = Vec::new();
    decoded
        .encode(&mut out)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(out)
}

#[allow(dead_code)]
fn require_pqe_peer(pqe_verified: bool, operation: &str) -> Result<(), HdfsError> {
    if !rpc_security().requires_pqe() || pqe_verified {
        return Ok(());
    }
    Err(HdfsError::Remote {
        class: "org.apache.hadoop.security.AccessControlException".into(),
        message: format!(
            "Access denied. Verified PQE peer identity is required for operation {operation}"
        ),
    })
}

fn may_export_block_keys(
    caller: Option<&str>,
    supergroup: &str,
    pqe_verified: bool,
    trusted_dn: bool,
) -> bool {
    may_export_block_keys_for(
        rpc_security().requires_pqe(),
        caller,
        supergroup,
        pqe_verified,
        trusted_dn,
    )
}

fn may_export_block_keys_for(
    requires_pqe: bool,
    caller: Option<&str>,
    supergroup: &str,
    pqe_verified: bool,
    trusted_dn: bool,
) -> bool {
    if requires_pqe {
        return pqe_verified;
    }
    superuser_code(caller, supergroup) == "ok" || trusted_dn
}

#[allow(dead_code)]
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

/// Tiny O(1) read-only RPCs that can run inline on the connection reader thread
/// without head-of-line blocking other calls on a multiplexed TCP connection.
/// Large multi-entry responses like `getContentSummary` run in `RpcPool` so concurrent
/// listings execute in parallel while the reader keeps draining frames.
fn is_inline_readonly_method(method: &str) -> bool {
    matches!(
        method,
        "getFileInfo" | "getListing" | "getServerDefaults" | "getFsStats" | "versionRequest"
    )
}

fn is_readonly_namesystem_method(method: &str) -> bool {
    crate::nnrpc::is_readonly_method(method)
}

enum SyncHandle<C: FailoverController> {
    Local(ActiveWriter<C>),
    Remote(RemoteActiveWriter<C>),
}

impl<C: FailoverController> SyncHandle<C> {
    fn log_sync(&self, txid: u64) -> Result<(), HdfsError> {
        match self {
            SyncHandle::Local(writer) => writer.log_sync(txid),
            SyncHandle::Remote(writer) => writer.log_sync(txid),
        }
    }

    fn drain(&self) -> Result<(), HdfsError> {
        match self {
            SyncHandle::Local(writer) => writer.drain(),
            SyncHandle::Remote(writer) => writer.drain(),
        }
    }

    fn roll_segment(&mut self) -> Result<u64, HdfsError> {
        match self {
            SyncHandle::Local(writer) => writer.roll_segment(),
            SyncHandle::Remote(writer) => writer.roll_segment(),
        }
    }

    fn finalize_open(&mut self) -> Result<u64, HdfsError> {
        match self {
            SyncHandle::Local(writer) => writer.finalize_open(),
            SyncHandle::Remote(writer) => writer.finalize_open(),
        }
    }

    fn start_next_segment(&mut self) -> Result<u64, HdfsError> {
        match self {
            SyncHandle::Local(writer) => writer.start_next_segment(),
            SyncHandle::Remote(writer) => writer.start_next_segment(),
        }
    }
}

fn clone_writer_opt<C: FailoverController>(guard: &Service<C>) -> Option<SyncHandle<C>> {
    if let Some(writer) = guard.writer.as_ref() {
        Some(SyncHandle::Local(ActiveWriter::clone(writer)))
    } else {
        guard
            .remote
            .as_ref()
            .map(|writer| SyncHandle::Remote(RemoteActiveWriter::clone(writer)))
    }
}

fn clone_writer<C: FailoverController>(guard: &Service<C>) -> Result<SyncHandle<C>, HdfsError> {
    if let Some(writer) = guard.writer.as_ref() {
        Ok(SyncHandle::Local(ActiveWriter::clone(writer)))
    } else if let Some(writer) = guard.remote.as_ref() {
        Ok(SyncHandle::Remote(RemoteActiveWriter::clone(writer)))
    } else {
        Err(HdfsError::Protocol("active writer is not open".into()))
    }
}

/// Execute a namesystem write mutation (used by WebHDFS write operations),
/// enforcing active state, safe mode, and durable edit-log commit.
pub(crate) fn run_write_op<C, T, F>(service: &RwLock<Service<C>>, op: F) -> Result<T, HdfsError>
where
    C: FailoverController,
    F: FnOnce(
        &mut crate::process::NameNodeProcess,
    ) -> Result<(T, Vec<crate::process::PendingEdit>), HdfsError>,
{
    let _op = set_lock_op("webhdfs_write");
    let coord = clone_journal_coord(service);
    let journal = coord.lock().unwrap_or_else(|err| err.into_inner());
    let (result, sync) = {
        let mut guard = write_service(service, "webhdfs_write");
        if guard.role != Role::Active {
            return Err(HdfsError::Protocol(
                "Operation category WRITE is not supported in state standby".into(),
            ));
        }
        if guard.safemode {
            return Err(HdfsError::Protocol(
                "Cannot perform write operation. Name node is in safe mode.".into(),
            ));
        }
        guard.namesystem().absorb_published();
        let (value, edits) = op(&mut guard.namesystem())?;
        // Match the RPC write path: a non-empty edit list must be appended.
        // `append_service_edits` returns `active writer is not open` when
        // neither the local nor the remote writer is present.
        let last = if edits.is_empty() {
            None
        } else {
            append_service_edits(&mut guard, &edits)?
        };
        let sync = match last {
            Some(txid) => Some((clone_writer(&guard)?, txid)),
            None => None,
        };
        (value, sync)
    };
    drop(journal);
    if let Some((writer, txid)) = sync {
        writer.log_sync(txid)?;
    }
    Ok(result)
}

fn append_service_edits<C: FailoverController>(
    guard: &mut Service<C>,
    edits: &[crate::process::PendingEdit],
) -> Result<Option<u64>, HdfsError> {
    if edits.is_empty() {
        return Ok(None);
    }
    let process = Arc::clone(&guard.process);
    let mut nn = write_process(&process);
    append_service_edits_with_nn(guard, &mut nn, edits)
}

fn append_service_edits_with_nn<C: FailoverController>(
    guard: &mut Service<C>,
    nn: &mut crate::process::NameNodeProcess,
    edits: &[crate::process::PendingEdit],
) -> Result<Option<u64>, HdfsError> {
    if edits.is_empty() {
        return Ok(None);
    }
    let first = nn.txid().saturating_add(1);
    let last = if let Some(writer) = guard.writer.as_ref() {
        writer.append_edits(edits)?
    } else if let Some(writer) = guard.remote.as_ref() {
        writer.append_edits(edits)?
    } else {
        return Err(HdfsError::Protocol("active writer is not open".into()));
    };
    for txid in first..=last {
        nn.note_applied(txid)?;
        guard.last_applied = txid;
    }
    Ok(Some(last))
}

fn journal_lease_edits<C: FailoverController>(
    guard: &mut Service<C>,
    nn: &mut crate::process::NameNodeProcess,
    edits: &[crate::process::PendingEdit],
) -> Result<Option<(u64, SyncHandle<C>)>, HdfsError> {
    let Some(last) = append_service_edits_with_nn(guard, nn, edits)? else {
        return Ok(None);
    };
    Ok(Some((last, clone_writer(guard)?)))
}

/// Promote a standby. Finalized catch-up runs before the fence so a failed
/// read does not leave the journals fenced with no active writer.
///
/// Hadoop 3.5.0 fences in ZKFC before `transitionToActive`
/// (`ActiveStandbyElector.java` 935-948). `NameNode.transitionToActive` is
/// `synchronized`, so a concurrent `transitionToStandby` waits and then
/// demotes the node that just became active (`NameNode.java` 2010-2033,
/// `HAState.java` 56-66). If `startActiveServices` fails, the NameNode
/// shuts down rather than staying standby on fenced journals
/// (`NameNode.java` 2192-2198). This process fences inside
/// `transitionToActive`. Once that fence has run, promotion finishes to
/// active. A waiting demotion then runs against the active node.
fn promote_to_active<C: FailoverController + Clone>(
    service: &RwLock<Service<C>>,
) -> Result<(), HdfsError> {
    let settings = ha_tail_settings();
    let (journals, journal_id, format, mut last_applied, controller, qjournal, safemode, process) = {
        let mut guard = write_service(service, "transitionToActive");
        guard.promoting = true;
        guard.promoting_now.store(true, Ordering::SeqCst);
        (
            readable_journals(&guard.journals, &guard.journal_id),
            guard.journal_id.clone(),
            guard.format.clone(),
            guard.last_applied,
            guard.controller.clone(),
            guard.qjournal.clone(),
            guard.safemode,
            Arc::clone(&guard.process),
        )
    };
    wait_for_promotion_test(&journals, qjournal.as_deref());
    #[cfg(test)]
    {
        let txid = process.read().unwrap_or_else(|err| err.into_inner()).txid();
        PROMOTE_START_TXID.store(txid, Ordering::SeqCst);
    }
    let fenced = AtomicBool::new(false);
    let catchup_started = Instant::now();
    let outcome = (|| {
        if let Some(uri) = qjournal.as_deref() {
            let caught = process
                .write()
                .unwrap_or_else(|err| err.into_inner())
                .catch_up_finalized(
                    uri,
                    settings.select_timeout,
                    settings.http_open,
                    settings.http_read,
                )?;
            last_applied = caught;
        }
        let catchup_ms = catchup_started.elapsed().as_millis();
        let fence_started = Instant::now();
        // `fenced` is set only after `newEpoch` reaches a majority. A failure
        // before that leaves the previous writer able to write, so this node
        // stays standby. Hadoop fences in ZKFC before `transitionToActive`;
        // a NameNode that never became active does not exit.
        let prepared = if let Some(uri) = qjournal.as_deref() {
            Promotion::Remote(prepare_qjournal_tracking_fence(
                uri,
                &format,
                last_applied,
                &controller,
                &fenced,
            )?)
        } else {
            let flag = Arc::new(AtomicBool::new(false));
            let prepared = crate::active::prepare_transition_tracking_fence(
                &journals,
                &journal_id,
                &format,
                last_applied,
                &controller,
                &flag,
            );
            if flag.load(Ordering::SeqCst) {
                fenced.store(true, Ordering::SeqCst);
            }
            Promotion::Local(prepared?)
        };
        wait_after_fence_test(&journals, qjournal.as_deref());
        fail_after_fence_test(&journals, qjournal.as_deref())?;
        let fence_ms = fence_started.elapsed().as_millis();
        let segment_started = Instant::now();
        let start = prepared.next_txid();
        let tip = start.saturating_sub(1);
        // Journal reads and the writer open stay off the service lock so
        // `monitorHealth` and `getServiceStatus` can answer. Role changes
        // still wait on `promoting`.
        let caught = process
            .write()
            .unwrap_or_else(|err| err.into_inner())
            .catch_up_until_with_limits(
                &journals,
                qjournal.as_deref(),
                tip,
                settings.select_timeout,
                settings.http_open,
                settings.http_read,
            )?;
        if caught != tip {
            return Err(HdfsError::Protocol(format!(
                "catch-up txid {caught} is not the recovered tip {tip}"
            )));
        }
        let have = process.read().unwrap_or_else(|err| err.into_inner()).txid();
        if have.saturating_add(1) != start {
            return Err(HdfsError::Protocol(format!(
                "namespace txid {have} is not one behind segment {start}"
            )));
        }
        process
            .write()
            .unwrap_or_else(|err| err.into_inner())
            .prepare_active_services(safemode)?;
        let (local_writer, remote_writer) = match prepared {
            Promotion::Local(prepared) => (Some(prepared.open()?), None),
            Promotion::Remote(prepared) => (None, Some(prepared.open()?)),
        };
        let mut guard = write_service(service, "transitionToActive");
        let now = guard.namesystem().now_ms();
        guard.leases.renew_all(now);
        guard.writer = local_writer;
        guard.remote = remote_writer;
        let accepted = guard.namesystem().accept_segment_start(start);
        if let Err(err) = accepted {
            let writer = clone_writer_opt(&guard);
            drop(guard);
            if let Some(mut writer) = writer {
                let _ = writer.finalize_open();
            }
            let mut guard = write_service(service, "transitionToActive");
            guard.writer = None;
            guard.remote = None;
            return Err(err);
        }
        guard.last_applied = start;
        guard.role = Role::Active;
        guard.notify_state_id(start);
        let segment_open_ms = segment_started.elapsed().as_millis();
        tracing::info!(
            catchup_ms,
            fence_ms,
            segment_open_ms,
            "promote_to_active phases"
        );
        Ok(())
    })();
    if outcome.is_err() {
        let writer = {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            if guard.role != Role::Active {
                clone_writer_opt(&guard)
            } else {
                None
            }
        };
        if let Some(mut writer) = writer {
            let _ = writer.finalize_open();
        }
    }
    let mut guard = write_service(service, "transitionToActive");
    if outcome.is_err() && guard.role != Role::Active {
        guard.writer = None;
        guard.remote = None;
        if fenced.load(Ordering::SeqCst) {
            guard.halt.store(true, Ordering::SeqCst);
            guard.fatal.store(true, Ordering::SeqCst);
        }
    }
    guard.promoting = false;
    guard.promoting_now.store(false, Ordering::SeqCst);
    outcome
}

/// Hadoop serializes `transitionToStandby` behind an in-flight
/// `transitionToActive`. Wait until that promotion finishes.
fn wait_while_promoting(promoting_now: &AtomicBool) {
    if !promoting_now.load(Ordering::SeqCst) {
        return;
    }
    while promoting_now.load(Ordering::SeqCst) {
        thread::sleep(Duration::from_millis(5));
    }
}

#[cfg(test)]
static PROMOTE_TEST: Mutex<()> = Mutex::new(());
#[cfg(test)]
static PROMOTE_TEST_DIR: Mutex<Option<std::path::PathBuf>> = Mutex::new(None);
#[cfg(test)]
static PROMOTE_PAUSE: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static PROMOTE_PAUSE_AFTER_FENCE: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static PROMOTE_FAIL_AFTER_FENCE: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static PROMOTE_WAITING: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static PROMOTE_WAITING_AFTER_FENCE: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static TAIL_HOLD: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static PROMOTE_START_TXID: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(u64::MAX);

#[cfg(test)]
fn is_promote_test_target(journals: &[std::path::PathBuf], qjournal: Option<&str>) -> bool {
    let guard = PROMOTE_TEST_DIR
        .lock()
        .unwrap_or_else(|err| err.into_inner());
    let Some(target) = guard.as_deref() else {
        return false;
    };
    if target.as_os_str() == "__qjournal__" {
        return qjournal.is_some();
    }
    journals.first().is_some_and(|p| p.starts_with(target))
}

fn wait_for_promotion_test(_journals: &[std::path::PathBuf], _qjournal: Option<&str>) {
    #[cfg(test)]
    if is_promote_test_target(_journals, _qjournal) {
        PROMOTE_WAITING.store(true, Ordering::SeqCst);
        while PROMOTE_PAUSE.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(10));
        }
        PROMOTE_WAITING.store(false, Ordering::SeqCst);
    }
}

fn wait_after_fence_test(_journals: &[std::path::PathBuf], _qjournal: Option<&str>) {
    #[cfg(test)]
    if is_promote_test_target(_journals, _qjournal) {
        PROMOTE_WAITING_AFTER_FENCE.store(true, Ordering::SeqCst);
        while PROMOTE_PAUSE_AFTER_FENCE.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(10));
        }
        PROMOTE_WAITING_AFTER_FENCE.store(false, Ordering::SeqCst);
    }
}

#[cfg(test)]
fn wait_until_promotion_paused(after_fence: bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let waiting = if after_fence {
            PROMOTE_WAITING_AFTER_FENCE.load(Ordering::SeqCst)
        } else {
            PROMOTE_WAITING.load(Ordering::SeqCst)
        };
        if waiting {
            return;
        }
        if std::time::Instant::now() > deadline {
            panic!("promotion did not reach the test pause");
        }
        thread::sleep(Duration::from_millis(10));
    }
}

fn fail_after_fence_test(
    _journals: &[std::path::PathBuf],
    _qjournal: Option<&str>,
) -> Result<(), HdfsError> {
    #[cfg(test)]
    if is_promote_test_target(_journals, _qjournal)
        && PROMOTE_FAIL_AFTER_FENCE.load(Ordering::SeqCst)
    {
        return Err(HdfsError::Protocol(
            "injected promotion failure after the fence".into(),
        ));
    }
    Ok(())
}

/// `EditLogTailer` while this process is standby or observer.
/// Journal access is read-only. When the open segment has left this node
/// behind, it asks the active NameNode to roll (`EditLogTailer.java` 405-447,
/// 507-515). That RPC is not a journal write.
fn tail_standby_journals<C: FailoverController + Clone + 'static>(
    service: Arc<RwLock<Service<C>>>,
    uri: String,
) {
    let settings = ha_tail_settings();
    let parsed = match crate::qtail::parse_quorum(&uri) {
        Ok(parsed) => parsed,
        Err(err) => {
            tracing::warn!(%err, "standby tail could not parse the journal URI");
            return;
        }
    };
    let mut io = crate::qtail::TcpQuorum::with_limits(
        &parsed,
        settings.select_timeout,
        settings.http_open,
        settings.http_read,
    );
    let period = if settings.period.is_zero() {
        Duration::from_millis(200)
    } else {
        settings.period
    };
    let halt = {
        let guard = service.read().unwrap_or_else(|err| err.into_inner());
        Arc::clone(&guard.halt)
    };
    let mut last_roll = std::time::Instant::now();
    let mut last_roll_txid: Option<u64> = None;
    let mut last_checkpoint = std::time::Instant::now();
    let mut last_check = std::time::Instant::now();
    while !halt.load(Ordering::SeqCst) {
        #[cfg(test)]
        while TAIL_HOLD.load(Ordering::SeqCst) && !halt.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(10));
        }
        let snapshot = {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            if guard.promoting || guard.role == Role::Active {
                None
            } else {
                let namesystem = guard.namesystem_read();
                Some((namesystem.txid(), namesystem.storage_info()))
            }
        };
        if snapshot.is_none() {
            last_checkpoint = std::time::Instant::now();
            last_check = std::time::Instant::now();
        }
        if let Some((applied, storage)) = snapshot {
            if !settings.roll_targets.is_empty()
                && crate::roll::should_trigger_roll(
                    settings.log_roll_period_ms,
                    u64::try_from(last_roll.elapsed().as_millis()).unwrap_or(u64::MAX),
                    last_roll_txid,
                    applied,
                )
            {
                match crate::roll::trigger_active_log_roll(
                    &settings.roll_targets,
                    settings.roll_rpc_timeout,
                    settings.roll_timeout,
                    settings.roll_retries,
                ) {
                    Ok(()) => {
                        last_roll = std::time::Instant::now();
                        last_roll_txid = Some(applied);
                    }
                    Err(err) => {
                        tracing::warn!(%err, "unable to trigger a roll of the active namenode");
                    }
                }
            }
            if halt.load(Ordering::SeqCst) {
                break;
            }
            let since = applied.saturating_add(1);
            match crate::qtail::select_input_streams(
                &parsed,
                since,
                &storage,
                settings.in_progress,
                &mut io,
            ) {
                Ok(tail) => {
                    let mut guard = write_service(&service, "standby_tail");
                    let current = guard.namesystem().txid();
                    if !guard.promoting && guard.role != Role::Active && current == applied {
                        let result = guard.namesystem().apply_remote_tail(&tail);
                        match result {
                            Ok(_) => {
                                let now = guard.namesystem().txid();
                                guard.last_applied = now;
                                guard.notify_state_id(now);
                            }
                            Err(err) => {
                                tracing::warn!(%err, "standby could not apply edits; will try again");
                            }
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!(%err, "standby journal read failed; will try again");
                }
            }
            if !halt.load(Ordering::SeqCst) && last_check.elapsed() >= settings.checkpoint_check {
                last_check = std::time::Instant::now();
                let saved = {
                    let guard = write_service(&service, "standby_checkpoint");
                    if guard.promoting || guard.role == Role::Active {
                        None
                    } else {
                        let mut namesystem = guard.namesystem();
                        let uncheckpointed = namesystem
                            .txid()
                            .saturating_sub(namesystem.checkpoint_txid());
                        let secs = last_checkpoint.elapsed().as_secs();
                        if uncheckpointed > 0
                            && crate::follow::need_checkpoint(
                                uncheckpointed,
                                secs,
                                settings.checkpoint_txns,
                                settings.checkpoint_period.as_secs(),
                            )
                        {
                            let current = namesystem.name_dir().map(|dir| dir.join("current"));
                            match namesystem.save_standby_checkpoint() {
                                Ok(Some((txid, image))) => current.map(|cur| (txid, cur, image)),
                                Ok(None) => None,
                                Err(err) => {
                                    tracing::warn!(%err, "standby checkpoint save failed");
                                    None
                                }
                            }
                        } else {
                            None
                        }
                    }
                };
                if let Some((txid, current, image)) = saved {
                    last_checkpoint = std::time::Instant::now();
                    tracing::info!(txid, image = %image.display(), "standby checkpoint saved");
                    let mut failures = 0usize;
                    for target in &settings.upload_targets {
                        match crate::standby::upload_image(
                            target,
                            &current,
                            &image,
                            txid,
                            settings.transfer_timeout,
                        ) {
                            Ok(crate::standby::UploadResult::Success) => {
                                tracing::info!(%target, txid, "uploaded checkpoint");
                            }
                            Ok(crate::standby::UploadResult::OldTransaction) => {
                                tracing::info!(%target, txid, "active already has this checkpoint");
                            }
                            Ok(crate::standby::UploadResult::NotActive) => {
                                tracing::info!(%target, txid, "peer is not active; checkpoint stays local");
                            }
                            Err(err) => {
                                tracing::warn!(%target, txid, %err, "checkpoint upload failed");
                                failures += 1;
                            }
                        }
                    }
                    if !settings.upload_targets.is_empty()
                        && failures > settings.upload_targets.len() / 2
                    {
                        tracing::warn!("checkpoint upload failed for a majority of peers");
                    }
                }
            }
        }
        sleep_until_halt(&halt, period);
    }
}

fn sleep_until_halt(halt: &AtomicBool, total: Duration) {
    let step = Duration::from_millis(50);
    let start = std::time::Instant::now();
    while start.elapsed() < total {
        if halt.load(Ordering::SeqCst) {
            return;
        }
        thread::sleep(step.min(total.saturating_sub(start.elapsed())));
    }
}

static DAEMON_STOP: AtomicBool = AtomicBool::new(false);

/// Request a graceful stop of the HA daemon. Only the binary uses this flag.
pub fn request_daemon_shutdown() {
    DAEMON_STOP.store(true, Ordering::SeqCst);
}

fn daemon_stopping() -> bool {
    DAEMON_STOP.load(Ordering::SeqCst)
}

fn wait_threads(handles: Vec<thread::JoinHandle<()>>, deadline: Instant) -> bool {
    let mut complete = true;
    for handle in handles {
        while !handle.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        if handle.is_finished() {
            let _ = handle.join();
        } else {
            complete = false;
        }
    }
    complete
}

fn close_daemon_journal<C: FailoverController>(
    service: &RwLock<Service<C>>,
) -> Result<(), HdfsError> {
    let promoting = {
        let guard = service.read().unwrap_or_else(|err| err.into_inner());
        Arc::clone(&guard.promoting_now)
    };
    wait_while_promoting(&promoting);
    let coord = clone_journal_coord(service);
    let _journal = coord.lock().unwrap_or_else(|err| err.into_inner());
    let writer = {
        let mut guard = write_service(service, "shutdown");
        let writer = if guard.role == Role::Active {
            clone_writer_opt(&guard)
        } else {
            None
        };
        // Prevent HTTP requests and background monitors from appending more
        // edits while the final segment is being closed.
        guard.writer = None;
        guard.remote = None;
        if guard.role == Role::Active {
            guard.role = Role::Standby;
            guard.namesystem().become_standby();
        }
        writer
    };
    let result = if let Some(mut writer) = writer {
        writer
            .drain()
            .and_then(|()| writer.finalize_open())
            .map(|end| {
                tracing::info!(
                    txid = end,
                    "namenode shutdown: edits synced and journal finalized"
                );
            })
    } else {
        tracing::info!("namenode shutdown: no active journal to close");
        Ok(())
    };
    let guard = service.read().unwrap_or_else(|err| err.into_inner());
    guard.controller.release_lock();
    result
}

fn serve_loop<C: FailoverController + Clone + 'static>(
    listener: TcpListener,
    service: Service<C>,
    stop: &AtomicBool,
) -> Result<(), HdfsError> {
    let http_addr = service.http_addr.clone();
    let service = Arc::new(RwLock::new(service));
    if !http_addr.is_empty() {
        let http_service = Arc::clone(&service);
        thread::spawn(move || serve_http(&http_addr, http_service));
    }
    let (fatal, halt, supergroup) = {
        let guard = service.read().unwrap_or_else(|err| err.into_inner());
        (
            Arc::clone(&guard.fatal),
            Arc::clone(&guard.halt),
            Arc::<str>::from(guard.supergroup.as_str()),
        )
    };
    let rpc_pool = RpcPool::<C>::start();
    let live = Arc::new(LiveRpcConnections::new());
    #[cfg(test)]
    if let Ok(port) = listener.local_addr().map(|addr| addr.port()) {
        register_live_rpc_for_test(port, &live);
    }
    let mut connections = Vec::new();
    let lease_service = Arc::clone(&service);
    let lease_fatal = Arc::clone(&fatal);
    let lease_halt = Arc::clone(&halt);
    thread::spawn(move || {
        let mut sub_tick: u8 = 0;
        let mut trash_state = crate::trash::EmptierState::default();
        loop {
            if lease_fatal.load(Ordering::SeqCst) || lease_halt.load(Ordering::SeqCst) {
                break;
            }
            thread::sleep(Duration::from_millis(200));
            if lease_fatal.load(Ordering::SeqCst) || lease_halt.load(Ordering::SeqCst) {
                break;
            }
            sub_tick = (sub_tick + 1) % 5;
            if sub_tick != 0 {
                let expired = {
                    let guard = lease_service.read().unwrap_or_else(|err| err.into_inner());
                    let process = Arc::clone(&guard.process);
                    drop(guard);
                    let has_expired = process
                        .read()
                        .unwrap_or_else(|err| err.into_inner())
                        .has_expired_datanode_now();
                    has_expired
                };
                let trash_cfg = crate::trash::config();
                if trash_cfg.server_interval_minutes != 0 || trash_cfg.snapshot_trash_root_enabled {
                    // Trash emptier boundaries are checked every 200 ms so a
                    // cycle runs close to its boundary, as the Java thread does.
                    let _op = set_lock_op("lease_monitor");
                    let coord = clone_journal_coord(&lease_service);
                    let journal = coord.lock().unwrap_or_else(|err| err.into_inner());
                    let pending = {
                        let mut guard = write_service(&lease_service, "lease_monitor");
                        let process = Arc::clone(&guard.process);
                        let mut nn = write_process(&process);
                        let edits = crate::trash::tick(&mut nn, &mut trash_state);
                        if edits.is_empty() {
                            None
                        } else {
                            match journal_lease_edits(&mut guard, &mut nn, &edits) {
                                Ok(pending) => pending,
                                Err(err) => {
                                    tracing::warn!(%err, "trash emptier did not sync the edit log");
                                    None
                                }
                            }
                        }
                    };
                    drop(journal);
                    if let Some((txid, writer)) = pending {
                        if let Err(err) = writer.log_sync(txid) {
                            tracing::warn!(%err, "trash emptier did not sync the edit log");
                        }
                    }
                }
                if expired {
                    let _op = set_lock_op("lease_monitor");
                    let guard = lease_service.read().unwrap_or_else(|err| err.into_inner());
                    let process = Arc::clone(&guard.process);
                    drop(guard);
                    let mut nn = write_process(&process);
                    if nn.lease_monitor_running() {
                        nn.redundancy_tick();
                    } else {
                        nn.heartbeat_tick();
                    }
                }
                continue;
            }
            let _op = set_lock_op("lease_monitor");
            let coord = clone_journal_coord(&lease_service);
            let journal = coord.lock().unwrap_or_else(|err| err.into_inner());
            let pending = {
                let mut guard = write_service(&lease_service, "lease_monitor");
                let process = Arc::clone(&guard.process);
                let t_wait = std::time::Instant::now();
                let mut nn = write_process(&process);
                let wait_us = t_wait.elapsed().as_micros() as u64;
                let t_hold = std::time::Instant::now();
                let pending = if nn.lease_monitor_running() {
                    let mut edits = nn.tick_leases();
                    edits.extend(crate::trash::tick(&mut nn, &mut trash_state));
                    let pending = match journal_lease_edits(&mut guard, &mut nn, &edits) {
                        Ok(pending) => pending,
                        Err(err) => {
                            tracing::warn!(%err, "lease monitor did not sync the edit log");
                            None
                        }
                    };
                    nn.redundancy_tick();
                    pending
                } else {
                    // Hadoop `HeartbeatManager` is started from `startCommonServices`.
                    nn.heartbeat_tick();
                    let _ = crate::trash::tick(&mut nn, &mut trash_state);
                    None
                };
                let hold_us = t_hold.elapsed().as_micros() as u64;
                drop(nn);
                crate::lockstats::record(crate::lockstats::LockOp::LeaseMonitor, wait_us, hold_us);
                pending
            };
            drop(journal);
            if let Some((txid, writer)) = pending {
                if let Err(err) = writer.log_sync(txid) {
                    tracing::warn!(%err, "lease monitor did not sync the edit log");
                }
            }
        }
    });
    let tail_uri = {
        let guard = service.read().unwrap_or_else(|err| err.into_inner());
        if guard.tail_only {
            None
        } else {
            guard.qjournal.clone()
        }
    };
    if let Some(uri) = tail_uri {
        let tail_service = Arc::clone(&service);
        thread::spawn(move || tail_standby_journals(tail_service, uri));
    }
    listener
        .set_nonblocking(true)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    while !stop.load(Ordering::SeqCst) && !fatal.load(Ordering::SeqCst) && !daemon_stopping() {
        match listener.accept() {
            Ok((stream, _)) => {
                let tracked = live.track(&stream);
                let service = Arc::clone(&service);
                let pool = Arc::clone(&rpc_pool);
                let halt = Arc::clone(&halt);
                let supergroup = Arc::clone(&supergroup);
                connections.push(thread::spawn(move || {
                    let _tracked = tracked;
                    let _ = serve_connection(stream, service, pool, halt, supergroup);
                }));
                connections.retain(|handle| !handle.is_finished());
            }
            Err(err) => match accept_error_action(&err) {
                AcceptErrorAction::WouldBlock => {
                    thread::sleep(Duration::from_millis(20));
                }
                AcceptErrorAction::Retry { backoff } => {
                    tracing::warn!(%err, "namenode rpc accept failed; continuing");
                    if backoff {
                        thread::sleep(Duration::from_millis(50));
                    }
                }
                AcceptErrorAction::Fatal => {
                    halt.store(true, Ordering::SeqCst);
                    live.shutdown_all();
                    join_rpc_connections(connections);
                    rpc_pool.shutdown();
                    return Err(HdfsError::Protocol(err.to_string()));
                }
            },
        }
    }
    halt.store(true, Ordering::SeqCst);
    if daemon_stopping() {
        drop(listener);
        live.shutdown_all();
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut complete = wait_threads(connections, deadline);
        complete &= rpc_pool.shutdown_until(deadline);
        if !complete {
            tracing::warn!("namenode shutdown: stopping wait for remaining RPC threads");
        }
        if fatal.load(Ordering::SeqCst) {
            return Err(HdfsError::Protocol(
                "promotion failed after the journals were fenced".into(),
            ));
        }
        return close_daemon_journal(&service);
    }
    live.shutdown_all();
    join_rpc_connections(connections);
    rpc_pool.shutdown();
    if fatal.load(Ordering::SeqCst) {
        return Err(HdfsError::Protocol(
            "promotion failed after the journals were fenced".into(),
        ));
    }
    Ok(())
}

/// Default `dfs.namenode.handler.count`. Hadoop 3.5.0 ships 10; this process
/// uses 32 so a multiplexed client connection can keep that many calls in
/// flight, matching the MetadataBench worker count with room to spare.
const RPC_HANDLERS: usize = 32;
/// Bounded call queue. Hadoop blocks the reader when the queue is full.
const RPC_CALL_QUEUE: usize = 128;
const RPC_IO_TIMEOUT: Duration = Duration::from_secs(30);

struct LiveRpcConnections {
    next_id: AtomicU64,
    streams: Mutex<HashMap<u64, TcpStream>>,
}

/// Drops the cloned accept socket when `serve_connection` returns, including
/// on panic, so finished RPC connections do not stay in `CLOSE_WAIT`.
struct LiveRpcGuard {
    live: Arc<LiveRpcConnections>,
    id: Option<u64>,
}

impl Drop for LiveRpcGuard {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            self.live.remove(id);
        }
    }
}

impl LiveRpcConnections {
    fn new() -> Self {
        Self {
            next_id: AtomicU64::new(1),
            streams: Mutex::new(HashMap::new()),
        }
    }

    fn track(self: &Arc<Self>, stream: &TcpStream) -> LiveRpcGuard {
        let id = stream.try_clone().ok().map(|clone| {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            self.streams
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .insert(id, clone);
            id
        });
        LiveRpcGuard {
            live: Arc::clone(self),
            id,
        }
    }

    fn remove(&self, id: u64) {
        self.streams
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .remove(&id);
    }

    fn shutdown_all(&self) {
        let streams =
            std::mem::take(&mut *self.streams.lock().unwrap_or_else(|err| err.into_inner()));
        for (_, stream) in streams {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    #[cfg(test)]
    fn active_count(&self) -> usize {
        self.streams
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .len()
    }
}

/// How the HA accept loop should treat a failed `accept`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AcceptErrorAction {
    WouldBlock,
    Retry { backoff: bool },
    Fatal,
}

/// Transient and resource errors must not stop the NameNode. `EMFILE` and
/// `ENFILE` back off so a full descriptor table can drain.
fn accept_error_action(err: &io::Error) -> AcceptErrorAction {
    if err.kind() == io::ErrorKind::WouldBlock {
        return AcceptErrorAction::WouldBlock;
    }
    if err.kind() == io::ErrorKind::Interrupted
        || err.kind() == io::ErrorKind::ConnectionAborted
        || err.kind() == io::ErrorKind::ConnectionReset
    {
        return AcceptErrorAction::Retry { backoff: false };
    }
    match err.raw_os_error() {
        Some(libc_emfile) if libc_emfile == 24 || libc_emfile == 23 => {
            AcceptErrorAction::Retry { backoff: true }
        }
        Some(4 | 103 | 104) => AcceptErrorAction::Retry { backoff: false },
        _ => AcceptErrorAction::Fatal,
    }
}

#[cfg(test)]
static TEST_LIVE_RPC: Mutex<Option<HashMap<u16, std::sync::Weak<LiveRpcConnections>>>> =
    Mutex::new(None);

#[cfg(test)]
fn register_live_rpc_for_test(port: u16, live: &Arc<LiveRpcConnections>) {
    let mut slot = TEST_LIVE_RPC.lock().unwrap_or_else(|err| err.into_inner());
    slot.get_or_insert_with(HashMap::new)
        .insert(port, Arc::downgrade(live));
}

#[cfg(test)]
fn live_rpc_count_for_test(port: u16) -> usize {
    TEST_LIVE_RPC
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .as_ref()
        .and_then(|map| map.get(&port))
        .and_then(std::sync::Weak::upgrade)
        .map(|live| live.active_count())
        .unwrap_or(0)
}

fn join_rpc_connections(connections: Vec<thread::JoinHandle<()>>) {
    for handle in connections {
        let _ = handle.join();
    }
}

struct ConnRpc {
    inflight: AtomicUsize,
    idle: Condvar,
    idle_lock: Mutex<()>,
    closing: AtomicBool,
    dead: AtomicBool,
}

impl ConnRpc {
    fn new() -> Self {
        Self {
            inflight: AtomicUsize::new(0),
            idle: Condvar::new(),
            idle_lock: Mutex::new(()),
            closing: AtomicBool::new(false),
            dead: AtomicBool::new(false),
        }
    }

    fn start_call(&self) {
        self.inflight.fetch_add(1, Ordering::AcqRel);
    }

    fn finish_call(&self) {
        if self.inflight.fetch_sub(1, Ordering::AcqRel) == 1 && self.closing.load(Ordering::Acquire)
        {
            let _guard = self.idle_lock.lock().unwrap_or_else(|err| err.into_inner());
            self.idle.notify_all();
        }
    }

    fn wait_idle(&self) {
        self.closing.store(true, Ordering::SeqCst);
        let mut guard = self.idle_lock.lock().unwrap_or_else(|err| err.into_inner());
        while self.inflight.load(Ordering::Acquire) != 0 {
            guard = self.idle.wait(guard).unwrap_or_else(|err| err.into_inner());
        }
    }

    fn mark_dead(&self, writer: &Mutex<NnWriter>) {
        self.dead.store(true, Ordering::SeqCst);
        if let Ok(stream) = writer.lock() {
            let _ = stream.shutdown();
        }
    }
}

struct RpcJob<C: FailoverController> {
    frame: Vec<u8>,
    call_id: i32,
    client_state_id: Option<i64>,
    header_end: usize,
    state_context_enabled: bool,
    state_id_notify: Arc<(Mutex<u64>, Condvar)>,
    halt: Arc<AtomicBool>,
    writer: Arc<Mutex<NnWriter>>,
    service: Arc<RwLock<Service<C>>>,
    process: Arc<RwLock<crate::process::NameNodeProcess>>,
    promoting_now: Arc<AtomicBool>,
    caller: Arc<Mutex<Option<String>>>,
    presented_token: Arc<Mutex<Option<hdfs_proto::vendor::hadoop::common::TokenProto>>>,
    peer_ip: Option<String>,
    pqe_verified: bool,
    pqe_binding: Option<Arc<hdfs_pqe::PeerBinding>>,
    context_seen: bool,
    supergroup: Arc<str>,
    conn: Arc<ConnRpc>,
    enqueued_at: Instant,
}

struct RpcPool<C: FailoverController> {
    jobs: Mutex<VecDeque<RpcJob<C>>>,
    not_empty: Condvar,
    not_full: Condvar,
    stop: AtomicBool,
    workers: Mutex<Vec<thread::JoinHandle<()>>>,
}

impl<C: FailoverController + Clone + 'static> RpcPool<C> {
    fn start() -> Arc<Self> {
        let pool = Arc::new(Self {
            jobs: Mutex::new(VecDeque::new()),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
            stop: AtomicBool::new(false),
            workers: Mutex::new(Vec::new()),
        });
        let mut workers = Vec::new();
        for index in 0..RPC_HANDLERS {
            let pool_worker = Arc::clone(&pool);
            let spawned = thread::Builder::new()
                .name(format!("nn-rpc-{index}"))
                .spawn(move || rpc_worker(pool_worker));
            if let Ok(handle) = spawned {
                workers.push(handle);
            } else {
                tracing::error!("namenode rpc handler did not start");
            }
        }
        *pool.workers.lock().unwrap_or_else(|err| err.into_inner()) = workers;
        pool
    }

    fn submit(&self, job: RpcJob<C>) {
        let mut jobs = self.jobs.lock().unwrap_or_else(|err| err.into_inner());
        while jobs.len() >= RPC_CALL_QUEUE && !self.stop.load(Ordering::SeqCst) {
            jobs = self
                .not_full
                .wait(jobs)
                .unwrap_or_else(|err| err.into_inner());
        }
        if self.stop.load(Ordering::SeqCst) {
            job.conn.finish_call();
            return;
        }
        jobs.push_back(job);
        drop(jobs);
        self.not_empty.notify_one();
    }

    fn shutdown(&self) {
        self.stop.store(true, Ordering::SeqCst);
        self.not_empty.notify_all();
        self.not_full.notify_all();
        let workers =
            std::mem::take(&mut *self.workers.lock().unwrap_or_else(|err| err.into_inner()));
        for worker in workers {
            let _ = worker.join();
        }
    }

    fn shutdown_until(&self, deadline: Instant) -> bool {
        self.stop.store(true, Ordering::SeqCst);
        self.not_empty.notify_all();
        self.not_full.notify_all();
        let workers =
            std::mem::take(&mut *self.workers.lock().unwrap_or_else(|err| err.into_inner()));
        wait_threads(workers, deadline)
    }
}

fn rpc_worker<C: FailoverController + Clone + 'static>(pool: Arc<RpcPool<C>>) {
    loop {
        let job = {
            let mut jobs = pool.jobs.lock().unwrap_or_else(|err| err.into_inner());
            while jobs.is_empty() && !pool.stop.load(Ordering::SeqCst) {
                jobs = pool
                    .not_empty
                    .wait(jobs)
                    .unwrap_or_else(|err| err.into_inner());
            }
            if jobs.is_empty() {
                pool.not_empty.notify_all();
                return;
            }
            let was_full = jobs.len() >= RPC_CALL_QUEUE;
            let job = jobs.pop_front();
            drop(jobs);
            if was_full {
                pool.not_full.notify_one();
            }
            job
        };
        let Some(job) = job else {
            continue;
        };
        if !job.conn.dead.load(Ordering::Acquire) {
            crate::metrics::nn_metrics().record_rpc_queue(job.enqueued_at.elapsed());
            if let Err(err) = handle_parsed_frame(
                &job.writer,
                &job.frame,
                job.call_id,
                job.client_state_id,
                job.header_end,
                job.state_context_enabled,
                &job.state_id_notify,
                &job.halt,
                &job.service,
                &job.process,
                &job.caller,
                &job.presented_token,
                job.peer_ip.as_deref(),
                job.supergroup.as_ref(),
                &job.promoting_now,
                job.pqe_verified,
                job.pqe_binding.as_deref(),
                job.context_seen,
            ) {
                tracing::debug!(%err, "namenode rpc handler closed a connection");
                job.conn.mark_dead(&job.writer);
            }
        }
        job.conn.finish_call();
    }
}

enum NnWriter {
    Plain(TcpStream),
    Pqe(hdfs_pqe::PqeWrite<TcpStream>),
}

impl NnWriter {
    fn shutdown(&self) -> std::io::Result<()> {
        match self {
            Self::Plain(stream) => stream.shutdown(Shutdown::Both),
            Self::Pqe(_) => Ok(()),
        }
    }
}

impl Write for NnWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.write(buf),
            Self::Pqe(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(stream) => stream.flush(),
            Self::Pqe(stream) => stream.flush(),
        }
    }
}

enum NnReader {
    Plain(BufReader<TcpStream>),
    Pqe(BufReader<hdfs_pqe::PqeRead<TcpStream>>),
}

impl Read for NnReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.read(buf),
            Self::Pqe(stream) => stream.read(buf),
        }
    }
}

fn serve_connection<C: FailoverController + Clone + 'static>(
    mut stream: TcpStream,
    service: Arc<RwLock<Service<C>>>,
    pool: Arc<RpcPool<C>>,
    halt: Arc<AtomicBool>,
    supergroup: Arc<str>,
) -> Result<(), HdfsError> {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(RPC_IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(RPC_IO_TIMEOUT));
    let peer_ip = stream.peer_addr().ok().map(|addr| addr.ip().to_string());
    let mut preamble = [0u8; 7];
    stream
        .read_exact(&mut preamble)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if &preamble[0..4] != b"hrpc" || preamble[4] != RPC_VERSION {
        return Err(HdfsError::Protocol(
            "namenode ha preamble is not hrpc version 9".into(),
        ));
    }
    let security = {
        let guard = service.read().unwrap_or_else(|err| err.into_inner());
        guard.rpc_security.clone()
    };
    let mut pqe_verified = false;
    let mut pqe_binding: Option<Arc<hdfs_pqe::PeerBinding>> = None;
    let (mut reader, writer) = if security.requires_pqe() {
        if preamble[6] != hdfs_pqe::AUTH_SASL {
            return Err(HdfsError::Protocol(
                "namenode rpc requires PQE SASL; SIMPLE and other mechanisms are rejected".into(),
            ));
        }
        let (wrapped, binding) = hdfs_pqe::server_handshake_bound(stream, &security)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        let (stream, channel) = wrapped.into_parts();
        pqe_verified = true;
        pqe_binding = Some(Arc::new(binding));
        let cloned = stream
            .try_clone()
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        let _ = cloned.set_nonblocking(false);
        let _ = stream.set_nonblocking(false);
        let (send, recv) = channel.split();
        (
            NnReader::Pqe(BufReader::new(hdfs_pqe::PqeRead::new(cloned, recv))),
            Arc::new(Mutex::new(NnWriter::Pqe(hdfs_pqe::PqeWrite::new(
                stream, send,
            )))),
        )
    } else {
        let cloned = stream
            .try_clone()
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        let _ = cloned.set_nonblocking(false);
        let _ = stream.set_nonblocking(false);
        (
            NnReader::Plain(BufReader::new(cloned)),
            Arc::new(Mutex::new(NnWriter::Plain(stream))),
        )
    };
    let initial_caller = pqe_binding.as_ref().map(|b| b.principal.clone());
    let caller = Arc::new(Mutex::new(initial_caller));
    let mut context_seen = pqe_binding.is_some();
    let presented_token = Arc::new(Mutex::new(None));
    let (promoting_now, process, state_context_enabled, state_id_notify) = {
        let guard = service.read().unwrap_or_else(|err| err.into_inner());
        (
            Arc::clone(&guard.promoting_now),
            Arc::clone(&guard.process),
            guard.state_context_enabled,
            Arc::clone(&guard.state_id_notify),
        )
    };
    let conn = Arc::new(ConnRpc::new());
    // Hadoop sends the connection context (`call_id == -3`) before any RPC.
    // Handle ping and that header on this reader so `user` is set before the
    // handler pool sees a normal call. Tests that skip the context still work:
    // the first non-negative call is dispatched without waiting for `-3`.
    let mut frame_buf = Vec::with_capacity(256);
    loop {
        if halt.load(Ordering::Acquire) || conn.dead.load(Ordering::Acquire) {
            break;
        }
        if read_frame_into(&mut reader, &mut frame_buf).is_err() {
            break;
        }
        let (call_id, client_state_id, header_end) = match frame_call_header(&frame_buf) {
            Ok(parsed) => parsed,
            Err(_) => break,
        };
        if call_id == PING_CALL_ID {
            let reply = match encode_success_frame(call_id, &[]) {
                Ok(reply) => reply,
                Err(_) => break,
            };
            let mut stream = writer.lock().unwrap_or_else(|err| err.into_inner());
            if stream.write_all(&reply).is_err() {
                break;
            }
            continue;
        }
        if call_id == CONNECTION_CONTEXT_CALL_ID {
            context_seen = true;
            if pqe_binding.is_none() {
                if let Some((user, real_user)) = connection_identity(&frame_buf) {
                    match bind_connection_caller(
                        &process,
                        &presented_token,
                        &user,
                        real_user.as_deref(),
                    ) {
                        Ok(bound) => {
                            *caller.lock().unwrap_or_else(|err| err.into_inner()) = Some(bound);
                        }
                        Err(_) => break,
                    }
                }
            }
            if pqe_binding.is_none()
                && caller
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .as_deref()
                    .is_none_or(|user| user.is_empty())
            {
                // SIMPLE context with no user: Hadoop leaves the connection user
                // unset, and NameNode.getRemoteUser falls back to the process user.
                *caller.lock().unwrap_or_else(|err| err.into_inner()) = Some(process_user());
            }
            continue;
        }
        if call_id < 0 {
            continue;
        }
        // Inline fast-path for read-only namesystem RPCs when no promotion,
        // published standby namespace, or active writer holds the lock. Running
        // inline avoids cross-thread RpcPool futex hops, writer lock contention
        // across workers on the same TCP connection, and frame_buf reallocation,
        // while falling back to RpcPool whenever try_read() would block.
        if !promoting_now.load(Ordering::Acquire) && !crate::process::published_pending() {
            let rest = frame_buf.get(header_end..).unwrap_or_default();
            if let Ok((request_bytes, request_end)) = split_delimited(rest) {
                if let Ok(request) = RequestHeaderProto::decode(request_bytes) {
                    if is_inline_readonly_method(&request.method_name)
                        && !presented_token_is_set(&presented_token)
                    {
                        if let Ok(proc_guard) = process.try_read() {
                            let needs_pool = state_context_enabled
                                && crate::nnrpc::is_coordinated_read(&request.method_name)
                                && proc_guard.role() == crate::process::ProcessRole::Observer
                                && client_state_id
                                    .is_none_or(|req_id| req_id > proc_guard.txid() as i64);
                            if !needs_pool {
                                let body =
                                    split_delimited(rest.get(request_end..).unwrap_or_default())
                                        .map(|(b, _)| b)
                                        .unwrap_or(&[]);
                                // Inline calls never wait in the RpcPool, so their
                                // queue time is zero. Still record processing time
                                // and errors so RPC metrics cover the fast path.
                                crate::metrics::nn_metrics().record_rpc_queue(Duration::ZERO);
                                let proc_started = Instant::now();
                                let caller_name =
                                    caller.lock().unwrap_or_else(|err| err.into_inner()).clone();
                                let reply_res = crate::security::check_method_policy(
                                    &request.method_name,
                                    body,
                                    caller_name.as_deref(),
                                    pqe_binding.as_deref(),
                                    &supergroup,
                                    context_seen,
                                )
                                .and_then(|()| {
                                    crate::security::check_client_rpc_permissions(
                                        &proc_guard,
                                        &request.method_name,
                                        body,
                                        caller_name.as_deref(),
                                        pqe_binding.as_deref(),
                                        &supergroup,
                                    )
                                })
                                .and_then(|()| {
                                    crate::nnrpc::dispatch_readonly_with_auth(
                                        &request.method_name,
                                        body,
                                        &proc_guard,
                                        peer_ip.as_deref(),
                                        caller_name.as_deref(),
                                        pqe_binding.as_deref(),
                                    )
                                });
                                let resp_state_id = if state_context_enabled {
                                    Some(proc_guard.txid() as i64)
                                } else {
                                    None
                                };
                                drop(proc_guard);
                                crate::metrics::nn_metrics()
                                    .record_rpc_processing(proc_started.elapsed());
                                let encoded = match reply_res {
                                    Ok(bytes) => encode_success_frame_with_state(
                                        call_id,
                                        &bytes,
                                        resp_state_id,
                                    ),
                                    Err(err) => {
                                        let (class, message) = match err {
                                            HdfsError::Remote { class, message } => {
                                                (Some(class), message)
                                            }
                                            other => (None, other.to_string()),
                                        };
                                        crate::metrics::nn_metrics().record_rpc_error(
                                            class.as_deref().unwrap_or("IOException"),
                                        );
                                        encode_failure_frame_with_state(
                                            call_id,
                                            class,
                                            &message,
                                            resp_state_id,
                                        )
                                    }
                                };
                                let Ok(reply) = encoded else {
                                    break;
                                };
                                let mut stream =
                                    writer.lock().unwrap_or_else(|err| err.into_inner());
                                if stream.write_all(&reply).is_err() {
                                    break;
                                }
                                continue;
                            }
                        }
                    }
                }
            }
        }
        let frame = std::mem::take(&mut frame_buf);
        conn.start_call();
        pool.submit(RpcJob {
            frame,
            call_id,
            client_state_id,
            header_end,
            state_context_enabled,
            state_id_notify: Arc::clone(&state_id_notify),
            halt: Arc::clone(&halt),
            writer: Arc::clone(&writer),
            service: Arc::clone(&service),
            process: Arc::clone(&process),
            promoting_now: Arc::clone(&promoting_now),
            caller: Arc::clone(&caller),
            presented_token: Arc::clone(&presented_token),
            peer_ip: peer_ip.clone(),
            pqe_verified,
            pqe_binding: pqe_binding.clone(),
            context_seen,
            supergroup: Arc::clone(&supergroup),
            conn: Arc::clone(&conn),
            enqueued_at: Instant::now(),
        });
    }
    conn.wait_idle();
    if let Ok(stream) = writer.lock() {
        let _ = stream.shutdown();
    }
    Ok(())
}

fn frame_call_header(frame: &[u8]) -> Result<(i32, Option<i64>, usize), HdfsError> {
    let (header_bytes, header_end) = split_delimited(frame)?;
    let header = RpcRequestHeaderProto::decode(header_bytes)
        .map_err(|err| HdfsError::Protocol(format!("RPC request header: {err}")))?;
    Ok((header.call_id, header.state_id, header_end))
}

/// Hadoop 3.5.0 `GlobalStateIdContext.receiveRequestState` + `Server$Handler`
/// deferral. On an Observer, coordinated reads must carry a `stateId`; if the
/// client is ahead of the Observer's applied txid, wait until the tailer catches
/// up or return `RetriableException` on excessive lag / timeout.
const STATE_ID_WAIT_TIMEOUT: Duration = Duration::from_secs(10);
/// `ESTIMATED_TRANSACTIONS_PER_SECOND (10_000) * 10s * ESTIMATED_SERVER_TIME_MULTIPLIER (0.8)`.
const MAX_OBSERVER_LAG_TXIDS: i64 = 80_000;

fn align_observer_request(
    process: &RwLock<crate::process::NameNodeProcess>,
    client_state_id: Option<i64>,
    state_id_notify: &(Mutex<u64>, Condvar),
    halt: &AtomicBool,
) -> Result<(), HdfsError> {
    let deadline = Instant::now() + STATE_ID_WAIT_TIMEOUT;
    loop {
        let (role, server_txid) = {
            let guard = process.read().unwrap_or_else(|err| err.into_inner());
            (guard.role(), guard.txid() as i64)
        };
        match role {
            crate::process::ProcessRole::Observer => {
                let Some(req_id) = client_state_id else {
                    return Err(HdfsError::Remote {
                        class: "org.apache.hadoop.ipc.StandbyException".into(),
                        message: "Observer Node received request without stateId. This mostly likely is because client is not configured with ObserverReadProxyProvider".into(),
                    });
                };
                if req_id <= server_txid {
                    return Ok(());
                }
                if req_id.saturating_sub(server_txid) > MAX_OBSERVER_LAG_TXIDS {
                    return Err(HdfsError::Remote {
                        class: "org.apache.hadoop.ipc.RetriableException".into(),
                        message: format!(
                            "Observer Node is too far behind: server state ID = {server_txid}, client state ID = {req_id}"
                        ),
                    });
                }
                let now = Instant::now();
                if halt.load(Ordering::Acquire) || now >= deadline {
                    return Err(HdfsError::Remote {
                        class: "org.apache.hadoop.ipc.RetriableException".into(),
                        message: format!(
                            "Observer Node is too far behind: server state ID = {server_txid}, client state ID = {req_id}"
                        ),
                    });
                }
                let wait_for = (deadline - now).min(Duration::from_millis(50));
                let (lock, cvar) = state_id_notify;
                let guard = lock.lock().unwrap_or_else(|err| err.into_inner());
                if (*guard as i64) < req_id {
                    let _ = cvar.wait_timeout(guard, wait_for);
                }
            }
            crate::process::ProcessRole::Active => {
                if let Some(req_id) = client_state_id {
                    if req_id > server_txid {
                        tracing::warn!(
                            client_state_id = req_id,
                            server_state_id = server_txid,
                            "client stateId is greater than active server stateId; resetting"
                        );
                    }
                }
                return Ok(());
            }
            crate::process::ProcessRole::Standby => return Ok(()),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_parsed_frame<C: FailoverController + Clone>(
    writer: &Mutex<NnWriter>,
    frame: &[u8],
    call_id: i32,
    client_state_id: Option<i64>,
    header_end: usize,
    state_context_enabled: bool,
    state_id_notify: &(Mutex<u64>, Condvar),
    halt: &AtomicBool,
    service: &RwLock<Service<C>>,
    process: &RwLock<crate::process::NameNodeProcess>,
    caller: &Mutex<Option<String>>,
    presented_token: &Mutex<Option<hdfs_proto::vendor::hadoop::common::TokenProto>>,
    peer_ip: Option<&str>,
    supergroup: &str,
    promoting_now: &AtomicBool,
    pqe_verified: bool,
    pqe_binding: Option<&hdfs_pqe::PeerBinding>,
    context_seen: bool,
) -> Result<(), HdfsError> {
    let rest = frame.get(header_end..).unwrap_or_default();
    let (request_bytes, request_end) = split_delimited(rest)?;
    let request = RequestHeaderProto::decode(request_bytes)
        .map_err(|err| HdfsError::Protocol(format!("RPC request: {err}")))?;
    let body = split_delimited(rest.get(request_end..).unwrap_or_default())
        .map(|(bytes, _)| bytes)
        .unwrap_or(&[]);
    let proc_started = Instant::now();
    if let Err(err) = verify_presented_token(process, presented_token) {
        crate::metrics::nn_metrics().record_rpc_processing(proc_started.elapsed());
        let (class, message) = match err {
            HdfsError::Remote { class, message } => (Some(class), message),
            other => (None, other.to_string()),
        };
        crate::metrics::nn_metrics().record_rpc_error(class.as_deref().unwrap_or("IOException"));
        let reply = encode_failure_frame(call_id, class, &message)?;
        let mut stream = writer.lock().unwrap_or_else(|err| err.into_inner());
        return stream
            .write_all(&reply)
            .map_err(|err| HdfsError::Protocol(err.to_string()));
    }
    {
        let caller_name = caller.lock().unwrap_or_else(|err| err.into_inner()).clone();
        let auth_res = crate::security::check_method_policy(
            &request.method_name,
            body,
            caller_name.as_deref(),
            pqe_binding,
            supergroup,
            context_seen,
        )
        .and_then(|()| {
            if request.method_name == "transitionToActive" {
                crate::security::verify_pqe_promotion_proof(pqe_binding)
            } else {
                Ok(())
            }
        })
        .and_then(|()| {
            if matches!(
                crate::security::classify_method(&request.method_name),
                crate::security::MethodClass::ClientRead
                    | crate::security::MethodClass::ClientWrite
            ) && crate::security::permissions_enabled()
                && !crate::security::is_caller_superuser(
                    caller_name.as_deref(),
                    pqe_binding,
                    supergroup,
                )
            {
                let proc_guard = process.read().unwrap_or_else(|err| err.into_inner());
                crate::security::check_client_rpc_permissions(
                    &proc_guard,
                    &request.method_name,
                    body,
                    caller_name.as_deref(),
                    pqe_binding,
                    supergroup,
                )
            } else {
                Ok(())
            }
        });
        if let Err(err) = auth_res {
            crate::metrics::nn_metrics().record_rpc_processing(proc_started.elapsed());
            let (class, message) = match err {
                HdfsError::Remote { class, message } => (Some(class), message),
                other => (None, other.to_string()),
            };
            crate::metrics::nn_metrics()
                .record_rpc_error(class.as_deref().unwrap_or("IOException"));
            let reply = encode_failure_frame(call_id, class, &message)?;
            let mut stream = writer.lock().unwrap_or_else(|err| err.into_inner());
            return stream
                .write_all(&reply)
                .map_err(|err| HdfsError::Protocol(err.to_string()));
        }
    }
    let _op = set_lock_op(match request.method_name.as_str() {
        "monitorHealth" => "monitorHealth",
        "getServiceStatus" => "getServiceStatus",
        "getHAServiceState" => "getHAServiceState",
        "transitionToActive" => "transitionToActive",
        "transitionToStandby" => "transitionToStandby",
        "transitionToObserver" => "transitionToObserver",
        "blockReport" => "blockReport",
        "rollEditLog" => "rollEditLog",
        "rollEdits" => "rollEdits",
        "saveNamespace" => "saveNamespace",
        _ => "rpc",
    });
    let align_res =
        if state_context_enabled && crate::nnrpc::is_coordinated_read(&request.method_name) {
            align_observer_request(process, client_state_id, state_id_notify, halt)
        } else {
            Ok(())
        };
    let result = if let Err(err) = align_res {
        Err(err)
    } else if is_readonly_namesystem_method(&request.method_name)
        && !promoting_now.load(Ordering::Acquire)
        && !crate::process::published_pending()
    {
        let caller_name = if matches!(
            request.method_name.as_str(),
            "checkAccess"
                | "getSnapshottableDirListing"
                | "listEncryptionZones"
                | "getEZForPath"
                | "listReencryptionStatus"
                | "listCachePools"
                | "listCacheDirectives"
        ) {
            caller.lock().unwrap_or_else(|err| err.into_inner()).clone()
        } else {
            None
        };
        let proc_guard = process.read().unwrap_or_else(|err| err.into_inner());
        if state_context_enabled
            && crate::nnrpc::is_coordinated_read(&request.method_name)
            && proc_guard.role() == crate::process::ProcessRole::Observer
            && client_state_id.is_none_or(|req_id| req_id > proc_guard.txid() as i64)
        {
            Err(HdfsError::Remote {
                class: "org.apache.hadoop.ipc.RetriableException".into(),
                message: format!(
                    "Observer Node is too far behind: server state ID = {}, client state ID = {:?}",
                    proc_guard.txid(),
                    client_state_id
                ),
            })
        } else {
            crate::nnrpc::dispatch_readonly_with_auth(
                &request.method_name,
                body,
                &proc_guard,
                peer_ip,
                caller_name.as_deref(),
                pqe_binding,
            )
        }
    } else {
        let caller_name = caller.lock().unwrap_or_else(|err| err.into_inner()).clone();
        dispatch(
            &request.method_name,
            body,
            service,
            peer_ip,
            promoting_now,
            caller_name.as_deref(),
            pqe_binding,
        )
    };
    let result = match result {
        Ok(bytes)
            if request.method_name == "registerDatanode"
                && crate::block_tokens::tokens_enabled() =>
        {
            let caller_name = caller.lock().unwrap_or_else(|err| err.into_inner()).clone();
            let proc_guard = process.read().unwrap_or_else(|err| err.into_inner());
            redact_register_keys(
                body,
                bytes,
                caller_name.as_deref(),
                supergroup,
                pqe_verified
                    && pqe_binding.is_some_and(|b| b.has_role(hdfs_pqe::PeerRole::DataNode)),
                &proc_guard,
            )
        }
        Ok(bytes)
            if request.method_name == "sendHeartbeat" && crate::block_tokens::tokens_enabled() =>
        {
            let caller_name = caller.lock().unwrap_or_else(|err| err.into_inner()).clone();
            let proc_guard = process.read().unwrap_or_else(|err| err.into_inner());
            redact_heartbeat_keys(
                body,
                bytes,
                caller_name.as_deref(),
                supergroup,
                pqe_verified,
                &proc_guard,
            )
        }
        other => other,
    };
    crate::metrics::nn_metrics().record_rpc_processing(proc_started.elapsed());
    let resp_state_id = if state_context_enabled {
        Some(process.read().unwrap_or_else(|err| err.into_inner()).txid() as i64)
    } else {
        None
    };
    let reply = match result {
        Ok(bytes) => encode_success_frame_with_state(call_id, &bytes, resp_state_id)?,
        Err(err) => {
            let (class, message) = match err {
                HdfsError::Remote { class, message } => (Some(class), message),
                other => (None, other.to_string()),
            };
            crate::metrics::nn_metrics()
                .record_rpc_error(class.as_deref().unwrap_or("IOException"));
            encode_failure_frame_with_state(call_id, class, &message, resp_state_id)?
        }
    };
    let mut stream = writer.lock().unwrap_or_else(|err| err.into_inner());
    stream
        .write_all(&reply)
        .map_err(|err| HdfsError::Protocol(err.to_string()))
}

fn dispatch<C: FailoverController + Clone>(
    method: &str,
    body: &[u8],
    service: &RwLock<Service<C>>,
    peer_ip: Option<&str>,
    promoting_now: &AtomicBool,
    caller: Option<&str>,
    pqe_binding: Option<&hdfs_pqe::PeerBinding>,
) -> Result<Vec<u8>, HdfsError> {
    let _op = set_lock_op(match method {
        "monitorHealth" => "monitorHealth",
        "getServiceStatus" => "getServiceStatus",
        "getHAServiceState" => "getHAServiceState",
        "transitionToActive" => "transitionToActive",
        "transitionToStandby" => "transitionToStandby",
        "transitionToObserver" => "transitionToObserver",
        "blockReport" => "blockReport",
        "rollEditLog" => "rollEditLog",
        "rollEdits" => "rollEdits",
        "saveNamespace" => "saveNamespace",
        _ => "rpc",
    });
    if daemon_stopping()
        && matches!(
            method,
            "transitionToActive" | "transitionToStandby" | "transitionToObserver"
        )
    {
        return Err(HdfsError::Protocol("namenode is shutting down".into()));
    }
    match method {
        "getServiceStatus" => {
            let _ = GetServiceStatusRequestProto::decode(body);
            // Hadoop 3.5.0 NameNode.getServiceStatus is synchronized on the
            // NameNode, as are transitionToActive and transitionToStandby
            // (NameNode.java 2010, 2027, 2054). A status call that arrives
            // during a promotion waits and then reports the finished role.
            // Answering standby while the promotion is still running lets the
            // ZKFC health monitor deliver that standby after becomeActive
            // has recorded active, incrementing serviceStateMismatchCount.
            let (state, ready, reason) = loop {
                wait_while_promoting(promoting_now);
                refresh_resource_safemode(service);
                let guard = service.read().unwrap_or_else(|err| err.into_inner());
                if guard.promoting {
                    drop(guard);
                    continue;
                }
                break service_status(&guard);
            };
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
        "getHAServiceState" => {
            // Hadoop 3.5.0 `NameNodeRpcServer.getHAServiceState` is
            // `nn.getServiceStatus().getState()`. This ClientProtocol call
            // does not wait for an in-flight promotion and does not require
            // the superuser. Protobuf `HAServiceStateProto` has INITIALIZING,
            // ACTIVE, STANDBY, and OBSERVER. Java `STOPPING` maps to
            // INITIALIZING on that wire (`ClientNamenodeProtocolServerSideTranslatorPB`).
            let _ = HaServiceStateRequestProto::decode(body);
            refresh_resource_safemode(service);
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let state = ha_service_state(&guard);
            let mut out = Vec::new();
            HaServiceStateResponseProto {
                state: state as i32,
            }
            .encode(&mut out)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
            Ok(out)
        }
        "monitorHealth" => {
            let _ = MonitorHealthRequestProto::decode(body);
            refresh_resource_safemode(service);
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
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
            // A second call waits for the in-flight promotion, then returns
            // success if that promotion made this node active. Hadoop's
            // methods are `synchronized`, and `transitionToActive` is a
            // no-op when the node is already active (`HAServiceProtocol`).
            loop {
                let mut guard = write_service(service, "transitionToActive");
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
                if guard.promoting {
                    drop(guard);
                    wait_while_promoting(promoting_now);
                    continue;
                }
                if guard.writer.is_some() || guard.remote.is_some() {
                    return Err(HdfsError::Protocol(
                        "active writer is already open while the role is standby".into(),
                    ));
                }
                // Mark the promotion before releasing the lock. From here
                // until promote_to_active clears the flag, getServiceStatus
                // waits and reports the finished role, as Hadoop's
                // synchronized getServiceStatus does for the whole
                // transitionToActive call.
                guard.promoting = true;
                guard.promoting_now.store(true, Ordering::SeqCst);
                // Catch up the finalized streams before fencing. Hadoop 3.5.0's
                // ZKFC fences before `transitionToActive`, and
                // `FSNamesystem.startActiveServices` then recovers unclosed
                // streams and runs `catchupDuringFailover` (`FSNamesystem.java`
                // 1417-1425, `EditLogTailer.java` 296-327). This process fences
                // inside `transitionToActive`. If that fence ran first and the
                // later catch-up failed, the old writer would already be fenced
                // and the cluster could have no active NameNode. Reading the
                // finalized log first leaves the old writer in place when
                // catch-up cannot finish. After the fence, recovery finalizes
                // the in-progress segment and a second catch-up applies it.
                // This call marked itself promoting above.
                drop(guard);
                promote_to_active(service)?;
                let mut out = Vec::new();
                TransitionToActiveResponseProto {}
                    .encode(&mut out)
                    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
                return Ok(out);
            }
        }
        "transitionToStandby" => {
            let _ = TransitionToStandbyRequestProto::decode(body);
            // Wait out an in-flight promotion. If that promotion fenced the
            // journals, it finishes to active first, and this call then
            // demotes that active node and finalizes its segment.
            loop {
                wait_while_promoting(promoting_now);
                let coord = clone_journal_coord(service);
                let _journal = coord.lock().unwrap_or_else(|err| err.into_inner());
                let (writer, demote) = {
                    let guard = write_service(service, "transitionToStandby");
                    if guard.promoting {
                        drop(guard);
                        drop(_journal);
                        continue;
                    }
                    if guard.role == Role::Standby {
                        (None, false)
                    } else {
                        (clone_writer_opt(&guard), true)
                    }
                };
                // Finalize the open segment off the service lock so
                // `monitorHealth`, `getServiceStatus`, and `/jmx` can answer
                // while the journals sync.
                let finalized = if let Some(mut writer) = writer {
                    Some(writer.finalize_open()?)
                } else {
                    None
                };
                if demote {
                    let mut guard = write_service(service, "transitionToStandby");
                    if let Some(end) = finalized {
                        guard.last_applied = end;
                    }
                    guard.writer = None;
                    guard.remote = None;
                    guard.role = Role::Standby;
                    guard.namesystem().become_standby();
                    let applied = guard.namesystem().txid();
                    guard.last_applied = applied;
                    guard.notify_state_id(applied);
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
                return Ok(out);
            }
        }
        "transitionToObserver" => {
            let _ = TransitionToObserverRequestProto::decode(body);
            // Same serialization as standby. After a promotion that reached
            // active, observer is refused: Hadoop forbids active to observer
            // (`NameNode.java` 2045-2049).
            loop {
                wait_while_promoting(promoting_now);
                let mut guard = write_service(service, "transitionToObserver");
                if guard.promoting {
                    drop(guard);
                    continue;
                }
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
                    guard.namesystem().become_observer();
                    let applied = guard.namesystem().txid();
                    guard.notify_state_id(applied);
                }
                let mut out = Vec::new();
                TransitionToObserverResponseProto {}
                    .encode(&mut out)
                    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
                return Ok(out);
            }
        }
        "refreshNodes" => {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let (bytes, _) =
                crate::nnrpc::dispatch("refreshNodes", body, &mut guard.namesystem(), peer_ip)?;
            Ok(bytes)
        }
        other if crate::nnrpc::is_namesystem_method(other) => {
            if is_readonly_namesystem_method(other) {
                loop {
                    wait_while_promoting(promoting_now);
                    let guard = service.read().unwrap_or_else(|err| err.into_inner());
                    if guard.promoting {
                        drop(guard);
                        continue;
                    }
                    if crate::process::published_pending() {
                        guard.namesystem().absorb_published();
                    }
                    let t_wait = std::time::Instant::now();
                    let nn = guard.namesystem_read();
                    let wait_us = t_wait.elapsed().as_micros() as u64;
                    let t_hold = std::time::Instant::now();
                    let res = crate::nnrpc::dispatch_readonly_with_auth(
                        other,
                        body,
                        &nn,
                        peer_ip,
                        caller,
                        pqe_binding,
                    );
                    let hold_us = t_hold.elapsed().as_micros() as u64;
                    drop(nn);
                    crate::lockstats::record(crate::lockstats::LockOp::Readonly, wait_us, hold_us);
                    return res;
                }
            }
            if matches!(
                other,
                "blockReceivedAndDeleted" | "sendHeartbeat" | "renewLease" | "blockReport"
            ) {
                loop {
                    wait_while_promoting(promoting_now);
                    let guard = service.read().unwrap_or_else(|err| err.into_inner());
                    if guard.promoting {
                        drop(guard);
                        continue;
                    }
                    return crate::nnrpc::dispatch_non_edit(other, body, &guard.process, peer_ip);
                }
            }
            let coord = clone_journal_coord(service);
            let journal = coord.lock().unwrap_or_else(|err| err.into_inner());
            let (bytes, sync) = loop {
                wait_while_promoting(promoting_now);
                if matches!(other, "saveNamespace" | "rollEditLog" | "rollEdits") {
                    let writer = {
                        let guard = write_service(service, other_lock_op(other));
                        if guard.promoting {
                            None
                        } else {
                            clone_writer_opt(&guard)
                        }
                    };
                    if service
                        .read()
                        .unwrap_or_else(|err| err.into_inner())
                        .promoting
                    {
                        continue;
                    }
                    // Drain journal I/O off the service lock. Health RPCs
                    // and `/jmx` take a read lock and must not wait here.
                    if let Some(writer) = writer {
                        writer.drain()?;
                    }
                }
                let mut guard = write_service(service, other_lock_op(other));
                if guard.promoting {
                    drop(guard);
                    continue;
                }
                if other == "saveNamespace" {
                    let process = Arc::clone(&guard.process);
                    let mut nn = write_process(&process);
                    if crate::process::published_pending() {
                        nn.absorb_published();
                    }
                    let mut writer = if guard.role == Role::Active {
                        clone_writer_opt(&guard)
                    } else {
                        None
                    };
                    if let Some(writer) = writer.as_mut() {
                        let request =
                            hdfs_proto::vendor::hadoop::hdfs::SaveNamespaceRequestProto::decode(
                                body,
                            )
                            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
                        let save = nn.prepare_save_namespace(
                            request.time_window.unwrap_or(0) as i64,
                            request.tx_gap.unwrap_or(0) as i64,
                        )?;
                        if save {
                            // Hadoop FSImage.saveNamespace: only the active
                            // node closes its segment, saves at that end txid,
                            // and starts the next segment. Return errors only
                            // after trying to reopen the journal.
                            let end = writer.finalize_open()?;
                            let mut saved = nn.note_applied(end);
                            if saved.is_ok() {
                                saved = nn.write_saved_namespace();
                            }
                            let started = writer.start_next_segment();
                            let start = started?;
                            nn.note_applied(start)?;
                            guard.last_applied = start;
                            saved?;
                        }
                        let out = hdfs_proto::vendor::hadoop::hdfs::SaveNamespaceResponseProto {
                            saved: Some(true),
                        }
                        .encode_to_vec();
                        return Ok(out);
                    }
                }
                let (bytes, last) = {
                    let process = Arc::clone(&guard.process);
                    let t_wait = std::time::Instant::now();
                    let mut nn = write_process(&process);
                    let wait_us = t_wait.elapsed().as_micros() as u64;
                    let t_hold = std::time::Instant::now();
                    let res = (|| -> Result<(Vec<u8>, Option<u64>), HdfsError> {
                        if crate::process::published_pending() {
                            nn.absorb_published();
                        }
                        nn.set_rpc_caller(caller.map(str::to_string), None);
                        let _owner_guard = crate::client::CreateOwnerGuard::for_caller(caller);
                        let (bytes, edits) = crate::nnrpc::dispatch(other, body, &mut nn, peer_ip)?;
                        if other == "refreshSuperUserGroupsConfiguration" {
                            if let Some(new_sg) = reload_configured_supergroup()? {
                                guard.supergroup = new_sg;
                            }
                        }
                        let last = append_service_edits_with_nn(&mut guard, &mut nn, &edits)?;
                        Ok((bytes, last))
                    })();
                    let hold_us = t_hold.elapsed().as_micros() as u64;
                    drop(nn);
                    crate::lockstats::record(
                        crate::lockstats::LockOp::from_rpc_method(other),
                        wait_us,
                        hold_us,
                    );
                    res?
                };
                if other == "rollEditLog" || other == "rollEdits" {
                    let mut writer = clone_writer(&guard)?;
                    drop(guard);
                    let txid = writer.roll_segment()?;
                    let mut guard = write_service(service, other_lock_op(other));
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
                    hdfs_proto::vendor::hadoop::hdfs::namenode::RollEditLogResponseProto {
                        signature: hdfs_proto::vendor::hadoop::hdfs::CheckpointSignatureProto {
                            block_pool_id: format!("BP-{}", guard.format.namespace_id),
                            most_recent_checkpoint_tx_id: guard.namesystem().checkpoint_txid(),
                            cur_segment_tx_id: txid,
                            storage_info: hdfs_proto::vendor::hadoop::hdfs::StorageInfoProto {
                                layout_version: guard.format.layout_version as u32,
                                namespce_id: guard.format.namespace_id as u32,
                                cluster_id: guard.format.cluster_id.clone(),
                                c_time: guard.format.ctime as u64,
                            },
                        },
                    }
                    .encode(&mut out)
                    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
                    return Ok(out);
                }
                let sync = match last {
                    Some(txid) => Some((txid, clone_writer(&guard)?)),
                    None => None,
                };
                break (bytes, sync);
            };
            drop(journal);
            if let Some((txid, writer)) = sync {
                writer.log_sync(txid)?;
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

fn other_lock_op(method: &str) -> &'static str {
    match method {
        "blockReport" => "blockReport",
        "rollEditLog" => "rollEditLog",
        "rollEdits" => "rollEdits",
        "saveNamespace" => "saveNamespace",
        _ => "rpc",
    }
}

/// Refresh volume safemode without holding `service.write()` on the common
/// path. Health RPCs call this, then answer from a read lock.
fn refresh_resource_safemode<C: FailoverController>(service: &RwLock<Service<C>>) {
    let needs_write = {
        let guard = service.read().unwrap_or_else(|err| err.into_inner());
        let ok = resources_available(&guard.volumes);
        (!ok && guard.role == Role::Active && !guard.safemode_from_resources)
            || (ok && guard.safemode_from_resources)
    };
    if needs_write {
        let mut guard = write_service(service, "note_resources");
        note_resources(&mut guard);
    }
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

/// ClientProtocol `getHAServiceState` (`NameNodeRpcServer.java` 1461-1464).
fn ha_service_state<C: FailoverController>(guard: &Service<C>) -> HaServiceStateProto {
    if guard.halt.load(Ordering::SeqCst) || guard.fatal.load(Ordering::SeqCst) {
        // Java reports STOPPING; Hadoop 3.5.0 protobuf encodes that as INITIALIZING.
        return HaServiceStateProto::Initializing;
    }
    service_status(guard).0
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

#[allow(dead_code)]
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

#[allow(dead_code)]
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

fn encode_success_frame(call_id: i32, body: &[u8]) -> Result<Vec<u8>, HdfsError> {
    encode_success_frame_with_state(call_id, body, None)
}

fn encode_success_frame_with_state(
    call_id: i32,
    body: &[u8],
    state_id: Option<i64>,
) -> Result<Vec<u8>, HdfsError> {
    encode_rpc_frame(
        call_id,
        rpc_response_header_proto::RpcStatusProto::Success as i32,
        None,
        None,
        body,
        state_id,
    )
}

fn encode_failure_frame(
    call_id: i32,
    class_name: Option<String>,
    message: &str,
) -> Result<Vec<u8>, HdfsError> {
    encode_failure_frame_with_state(call_id, class_name, message, None)
}

fn encode_failure_frame_with_state(
    call_id: i32,
    class_name: Option<String>,
    message: &str,
    state_id: Option<i64>,
) -> Result<Vec<u8>, HdfsError> {
    encode_rpc_frame(
        call_id,
        rpc_response_header_proto::RpcStatusProto::Error as i32,
        class_name,
        Some(message.to_string()),
        &[],
        state_id,
    )
}

fn encode_rpc_frame(
    call_id: i32,
    status: i32,
    class_name: Option<String>,
    error_msg: Option<String>,
    body: &[u8],
    state_id: Option<i64>,
) -> Result<Vec<u8>, HdfsError> {
    let header = RpcResponseHeaderProto {
        call_id: u32::try_from(call_id).unwrap_or(0),
        status,
        server_ipc_version_num: Some(u32::from(RPC_VERSION)),
        exception_class_name: class_name,
        error_msg,
        // Hadoop 3.5.0 Server.populateResponseParamsOnError sets ERROR_APPLICATION
        // on application errors; without it the Java client logs
        // "Detailed error code not set by server on rpc error".
        error_detail: (status == rpc_response_header_proto::RpcStatusProto::Error as i32).then_some(
            hdfs_proto::vendor::hadoop::common::rpc_response_header_proto::RpcErrorCodeProto::ErrorApplication
                as i32,
        ),
        client_id: None,
        retry_count: None,
        state_id,
        router_federated_state: None,
    };
    let is_success = status == rpc_response_header_proto::RpcStatusProto::Success as i32;
    let header_len = header.encoded_len();
    let body_extra = if is_success {
        prost::encoding::encoded_len_varint(body.len() as u64) + body.len()
    } else {
        0
    };
    let cap = 4 + prost::encoding::encoded_len_varint(header_len as u64) + header_len + body_extra;
    let mut frame = Vec::with_capacity(cap);
    frame.extend_from_slice(&[0u8; 4]);
    header
        .encode_length_delimited(&mut frame)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    // A success carries a delimited response. An error is the header alone.
    // `Client.receiveRpcResponse` rejects leftover bytes (`Client.java` 1270-1272).
    if is_success {
        write_delimited(&mut frame, body);
    }
    let payload_len = u32::try_from(frame.len() - 4)
        .map_err(|_| HdfsError::Protocol("rpc frame does not fit a 32-bit length".into()))?;
    frame[0..4].copy_from_slice(&payload_len.to_be_bytes());
    Ok(frame)
}

#[allow(dead_code)]
fn write_rpc(
    stream: &mut impl Write,
    call_id: i32,
    status: i32,
    class_name: Option<String>,
    error_msg: Option<String>,
    body: &[u8],
) -> Result<(), HdfsError> {
    let frame = encode_rpc_frame(call_id, status, class_name, error_msg, body, None)?;
    stream
        .write_all(&frame)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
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

#[allow(dead_code)]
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

#[allow(dead_code)]
fn write_frame(stream: &mut impl Write, bytes: &[u8]) -> Result<(), HdfsError> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| HdfsError::Protocol("rpc frame does not fit a 32-bit length".into()))?;
    let mut frame = Vec::with_capacity(4 + bytes.len());
    frame.extend_from_slice(&len.to_be_bytes());
    frame.extend_from_slice(bytes);
    stream
        .write_all(&frame)
        .map_err(|err| HdfsError::Protocol(err.to_string()))
}

fn read_frame_into(stream: &mut impl Read, buf: &mut Vec<u8>) -> Result<(), HdfsError> {
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let len = usize::try_from(u32::from_be_bytes(len_buf)).unwrap_or(usize::MAX);
    if len > 16 * 1024 * 1024 {
        return Err(HdfsError::Protocol("rpc frame is too large".into()));
    }
    buf.resize(len, 0);
    stream
        .read_exact(buf)
        .map_err(|err| HdfsError::Protocol(err.to_string()))
}

#[allow(dead_code)]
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

/// Idle browser/keep-alive sockets stay off the worker threads in the nonblocking
/// poll set. Worker count scales with CPUs (8..=32) so 512 MB CHIP boards stay
/// bounded (8 x 256 KiB = 2 MiB stack) while multi-core hosts handle bursts.
const HTTP_READ_TIMEOUT: Duration = Duration::from_secs(5);
const HTTP_HEADER_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(15);
const HTTP_HEADER_LIMIT: usize = 64 * 1024;
const HTTP_WORKER_STACK: usize = 256 * 1024;

fn nn_http_workers() -> usize {
    thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .clamp(4, 16)
}

fn nn_http_max_connections() -> usize {
    let cpus = thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    if cpus <= 2 {
        64
    } else {
        256
    }
}

struct PendingHttp {
    stream: TcpStream,
    buf: Vec<u8>,
    last_activity: Instant,
    header_started: Option<Instant>,
    keep_alive: bool,
}

struct HttpJob {
    stream: TcpStream,
    head: String,
    rest: Vec<u8>,
}

fn request_wants_keep_alive(head: &str) -> bool {
    let first_line = head.lines().next().unwrap_or("");
    let path = first_line.split_whitespace().nth(1).unwrap_or("");
    if first_line.starts_with("PUT ") && path.starts_with("/imagetransfer") {
        return false;
    }
    if header_value(head, "Transfer-Encoding").is_some() {
        return false;
    }
    let mut cl_count = 0usize;
    for line in head.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                cl_count += 1;
                if cl_count > 1 || v.trim().parse::<u64>().unwrap_or(1) > 0 {
                    return false;
                }
            }
        }
    }
    let is_http11 = first_line.contains("HTTP/1.1");
    if let Some(conn) = header_value(head, "Connection") {
        let lower = conn.to_ascii_lowercase();
        if lower.contains("close") {
            return false;
        }
        if lower.contains("keep-alive") {
            return true;
        }
    }
    is_http11
}

#[cfg(target_os = "linux")]
fn make_wake_fd() -> Option<std::fs::File> {
    use rustix::event::{eventfd, EventfdFlags};
    eventfd(0, EventfdFlags::NONBLOCK | EventfdFlags::CLOEXEC)
        .ok()
        .map(std::fs::File::from)
}

#[cfg(not(target_os = "linux"))]
fn make_wake_fd() -> Option<std::fs::File> {
    None
}

fn signal_wake(wake: Option<&std::fs::File>) {
    if let Some(mut f) = wake {
        let _ = f.write(&1u64.to_ne_bytes());
    }
}

fn drain_wake(wake: Option<&std::fs::File>) {
    if let Some(mut f) = wake {
        let mut buf = [0u8; 8];
        while f.read(&mut buf).is_ok() {}
    }
}

fn serve_http<C: FailoverController + 'static>(addr: &str, service: Arc<RwLock<Service<C>>>) {
    let Ok(listener) = TcpListener::bind(addr) else {
        tracing::error!(%addr, "namenode http bind failed");
        return;
    };
    if listener.set_nonblocking(true).is_err() {
        tracing::error!(%addr, "namenode http could not become nonblocking");
        return;
    }
    let pool = Arc::new(HttpPool {
        jobs: Mutex::new(VecDeque::new()),
        ready: Condvar::new(),
    });
    let returned: Arc<Mutex<Vec<PendingHttp>>> = Arc::new(Mutex::new(Vec::new()));
    let wake_fd = make_wake_fd().map(Arc::new);
    let in_flight = Arc::new(AtomicUsize::new(0));
    let workers = nn_http_workers();
    for index in 0..workers {
        let pool = Arc::clone(&pool);
        let service = Arc::clone(&service);
        let in_flight = Arc::clone(&in_flight);
        let returned = Arc::clone(&returned);
        let wake_fd = wake_fd.clone();
        let spawned = thread::Builder::new()
            .name(format!("nn-http-{index}"))
            .stack_size(HTTP_WORKER_STACK)
            .spawn(move || loop {
                let job = {
                    let mut jobs = pool.jobs.lock().unwrap_or_else(|err| err.into_inner());
                    while jobs.is_empty() {
                        jobs = pool.ready.wait(jobs).unwrap_or_else(|err| err.into_inner());
                    }
                    jobs.pop_front()
                };
                let Some(job) = job else {
                    continue;
                };
                let mut stream = job.stream;
                let _ = stream.set_nonblocking(false);
                let _ = stream.set_read_timeout(Some(HTTP_READ_TIMEOUT));
                let _ = stream.set_write_timeout(Some(HTTP_READ_TIMEOUT));
                let keep_alive = job.rest.is_empty() && request_wants_keep_alive(&job.head);
                crate::http::set_http_keep_alive(keep_alive);
                let res = handle_http_ready(&mut stream, &service, &job.head, job.rest);
                crate::http::set_http_keep_alive(false);
                if keep_alive && res.is_ok() && stream.set_nonblocking(true).is_ok() {
                    let mut ret = returned.lock().unwrap_or_else(|err| err.into_inner());
                    ret.push(PendingHttp {
                        stream,
                        buf: Vec::new(),
                        last_activity: Instant::now(),
                        header_started: None,
                        keep_alive: true,
                    });
                    drop(ret);
                    in_flight.fetch_sub(1, Ordering::SeqCst);
                    signal_wake(wake_fd.as_deref());
                } else {
                    in_flight.fetch_sub(1, Ordering::SeqCst);
                    signal_wake(wake_fd.as_deref());
                }
            });
        if spawned.is_err() {
            tracing::error!(%addr, "namenode http worker did not start");
            return;
        }
    }
    let max_connections = nn_http_max_connections();
    let mut pending: Vec<PendingHttp> = Vec::new();
    let mut ready: Vec<HttpJob> = Vec::new();
    loop {
        drain_wake(wake_fd.as_deref());
        let mut progressed = false;
        {
            let mut ret = returned.lock().unwrap_or_else(|err| err.into_inner());
            if !ret.is_empty() {
                pending.append(&mut ret);
                progressed = true;
            }
        }
        if pending.len() + ready.len() + in_flight.load(Ordering::SeqCst) >= max_connections
            && drop_idle_pending(&mut pending)
        {
            progressed = true;
        }
        while pending.len() + ready.len() + in_flight.load(Ordering::SeqCst) < max_connections {
            match listener.accept() {
                Ok((stream, _)) => {
                    let _ = stream.set_nodelay(true);
                    let _ = stream.set_nonblocking(true);
                    pending.push(PendingHttp {
                        stream,
                        buf: Vec::new(),
                        last_activity: Instant::now(),
                        header_started: None,
                        keep_alive: false,
                    });
                    progressed = true;
                }
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(_) => break,
            }
        }
        let mut still = Vec::new();
        for mut conn in pending.drain(..) {
            let timeout = if conn.keep_alive && conn.buf.is_empty() {
                HTTP_KEEP_ALIVE_TIMEOUT
            } else {
                HTTP_READ_TIMEOUT
            };
            let header_expired = conn
                .header_started
                .is_some_and(|t| t.elapsed() > HTTP_HEADER_TIMEOUT);
            if conn.last_activity.elapsed() > timeout || header_expired {
                progressed = true;
                continue;
            }
            match read_pending_http(&mut conn) {
                PendingRead::Closed => {
                    progressed = true;
                }
                PendingRead::Idle => still.push(conn),
                PendingRead::Progress => {
                    progressed = true;
                    let complete = conn.buf.windows(4).any(|window| window == b"\r\n\r\n");
                    if !complete {
                        if conn.buf.len() > HTTP_HEADER_LIMIT {
                            continue;
                        }
                        still.push(conn);
                        continue;
                    }
                    if let Some(job) = finish_http_headers(conn) {
                        ready.push(job);
                    }
                }
            }
        }
        pending = still;
        dispatch_ready(&pool, &mut ready, &in_flight);
        if !ready.is_empty() {
            progressed = true;
        }
        if !progressed {
            let can_accept =
                pending.len() + ready.len() + in_flight.load(Ordering::SeqCst) < max_connections;
            wait_http_events(&listener, wake_fd.as_deref(), &pending, can_accept);
        }
    }
}

fn wait_http_events(
    listener: &TcpListener,
    wake_fd: Option<&std::fs::File>,
    pending: &[PendingHttp],
    can_accept: bool,
) {
    #[cfg(unix)]
    {
        use rustix::event::{poll, PollFd, PollFlags, Timespec};
        let mut fds = Vec::with_capacity(pending.len() + 2);
        if can_accept {
            fds.push(PollFd::new(listener, PollFlags::IN));
        }
        if let Some(w) = wake_fd {
            fds.push(PollFd::new(w, PollFlags::IN));
        }
        for conn in pending {
            fds.push(PollFd::new(&conn.stream, PollFlags::IN));
        }
        let timeout = Timespec {
            tv_sec: 0,
            tv_nsec: 50_000_000,
        };
        let _ = poll(&mut fds, Some(&timeout));
    }
    #[cfg(not(unix))]
    {
        let _ = (listener, wake_fd, pending, can_accept);
        thread::sleep(Duration::from_millis(1));
    }
}

fn drop_idle_pending(pending: &mut Vec<PendingHttp>) -> bool {
    if let Some(index) = pending
        .iter()
        .position(|conn| conn.keep_alive && conn.buf.is_empty())
    {
        pending.remove(index);
        return true;
    }
    if let Some(index) = pending.iter().position(|conn| {
        conn.buf.is_empty() && conn.last_activity.elapsed() > Duration::from_secs(1)
    }) {
        pending.remove(index);
        return true;
    }
    false
}

enum PendingRead {
    Closed,
    Idle,
    Progress,
}

fn read_pending_http(conn: &mut PendingHttp) -> PendingRead {
    let mut progressed = false;
    let mut tmp = [0u8; 1024];
    loop {
        match conn.stream.read(&mut tmp) {
            Ok(0) => return PendingRead::Closed,
            Ok(n) => {
                if conn.header_started.is_none() {
                    conn.header_started = Some(Instant::now());
                }
                conn.buf.extend_from_slice(&tmp[..n]);
                conn.last_activity = Instant::now();
                progressed = true;
                if conn.buf.windows(4).any(|window| window == b"\r\n\r\n")
                    || conn.buf.len() > HTTP_HEADER_LIMIT
                {
                    return PendingRead::Progress;
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                return if progressed {
                    PendingRead::Progress
                } else {
                    PendingRead::Idle
                };
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            Err(_) => return PendingRead::Closed,
        }
    }
}

fn finish_http_headers(conn: PendingHttp) -> Option<HttpJob> {
    let split = conn
        .buf
        .windows(4)
        .position(|window| window == b"\r\n\r\n")?;
    let head = String::from_utf8_lossy(&conn.buf[..split]).into_owned();
    let rest = conn.buf.get(split + 4..).unwrap_or(&[]).to_vec();
    Some(HttpJob {
        stream: conn.stream,
        head,
        rest,
    })
}

struct HttpPool {
    jobs: Mutex<VecDeque<HttpJob>>,
    ready: Condvar,
}

fn dispatch_ready(pool: &HttpPool, ready: &mut Vec<HttpJob>, in_flight: &AtomicUsize) {
    if ready.is_empty() {
        return;
    }
    let mut jobs = pool.jobs.lock().unwrap_or_else(|err| err.into_inner());
    while !ready.is_empty() {
        if jobs.len() >= nn_http_max_connections() {
            break;
        }
        jobs.push_back(ready.remove(0));
        in_flight.fetch_add(1, Ordering::SeqCst);
        pool.ready.notify_one();
    }
}

fn handle_http_ready<C: FailoverController>(
    stream: &mut std::net::TcpStream,
    service: &RwLock<Service<C>>,
    head: &str,
    rest: Vec<u8>,
) -> Result<(), HdfsError> {
    let line = head.lines().next().unwrap_or("");
    let path = line.split_whitespace().nth(1).unwrap_or("");
    if line.starts_with("PUT ") && path.starts_with("/imagetransfer") {
        let sec = {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            guard.rpc_security.clone()
        };
        if sec.requires_pqe() {
            let Some(trust) = sec.trust.as_deref() else {
                write_http(stream, 403, b"PQE trust store is not configured")?;
                return Ok(());
            };
            let Some(auth_hdr) = header_value(head, hdfs_pqe::PQE_AUTH_HEADER) else {
                write_http(
                    stream,
                    401,
                    b"PQE authentication required for /imagetransfer",
                )?;
                return Ok(());
            };
            let digest_token = header_value(head, "X-MD5-Digest").unwrap_or("");
            let binding =
                match hdfs_pqe::verify_http_request(trust, auth_hdr, "PUT", path, digest_token) {
                    Ok(b) => b,
                    Err(_) => {
                        write_http(stream, 401, b"invalid PQE HTTP authentication")?;
                        return Ok(());
                    }
                };
            if !binding.has_role(hdfs_pqe::PeerRole::NameNode) {
                write_http(stream, 403, b"peer lacks NameNode checkpoint role")?;
                return Ok(());
            }
        }
        let txid = query_u64(line, "txid=").unwrap_or(0);
        if txid == 0 {
            write_http(stream, 400, b"missing or zero checkpoint txid")?;
            return Ok(());
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or(0);
        let body = match read_http_body(stream, head, rest) {
            Ok(body) => body,
            Err(err) if err.to_string().contains("exceeds maximum") => {
                write_http(stream, 413, b"checkpoint body exceeds maximum allowed size")?;
                return Ok(());
            }
            Err(err) => return Err(err),
        };
        let status = {
            let _op = set_lock_op("imagetransfer");
            let guard = write_service(service, "imagetransfer");
            let status = guard.namesystem().admit_upload(txid, now);
            status
        };
        if status != 200 {
            write_http(stream, status, b"")?;
            return Ok(());
        }
        let saved = persist_image(service, txid, head, &body);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or(0);
        let guard = write_service(service, "imagetransfer");
        guard.namesystem().finish_upload(txid, now, saved.is_ok());
        match saved {
            Ok(()) => write_http(stream, 200, b"")?,
            Err(_) => write_http(stream, 500, b"")?,
        }
        return Ok(());
    }
    if crate::http::handle_ui(stream, service, head, &rest)? {
        return Ok(());
    }
    write_http(stream, 404, b"")
}

fn persist_image<C: FailoverController>(
    service: &RwLock<Service<C>>,
    txid: u64,
    head: &str,
    body: &CheckpointBody,
) -> Result<(), HdfsError> {
    let current = {
        let guard = service.read().unwrap_or_else(|err| err.into_inner());
        let namesystem = guard.namesystem_read();
        let Some(dir) = namesystem.name_dir() else {
            return Err(HdfsError::Protocol("name directory is not set".into()));
        };
        dir.to_path_buf().join("current")
    };
    if body.len == 0 {
        return Err(HdfsError::Protocol(
            "uploaded checkpoint image is empty".into(),
        ));
    }
    let name = format!("fsimage_{txid:019}");
    let image = current.join(&name);
    if image.is_file() {
        return Err(HdfsError::Protocol("checkpoint txid already exists".into()));
    }
    let tmp = current.join(format!("{name}.tmp"));
    std::fs::rename(&body.path, &tmp)
        .or_else(|_| std::fs::copy(&body.path, &tmp).map(|_| ()))
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let _ = std::fs::remove_file(&body.path);
    let hex = body.md5.clone();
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
    let retention = ha_tail_settings();
    if retention.retention_purge {
        if let Err(err) = crate::standby::purge_images(&current, retention.retention_checkpoints) {
            tracing::warn!(%err, "active image retention failed");
        } else if let Some(min_image_txid) = crate::follow::oldest_retained_image_txid(&current) {
            let local_segs = crate::follow::list_finalized_local_edits(&current);
            let purge_from = crate::follow::compute_purge_logs_from(
                min_image_txid,
                &local_segs,
                retention.extra_edits_retained,
                retention.max_extra_edits_segments,
            );
            let _ = crate::follow::purge_local_edits(&current, purge_from);
            // Match Hadoop 3.5.0 `FSEditLog.purgeLogsOlderThan` (`FSEditLog.java` 1519-1542):
            // only purge shared QJM logs when this NameNode holds the active writer.
            let mut remote = {
                let guard = service.read().unwrap_or_else(|err| err.into_inner());
                guard.remote.clone()
            };
            if let Some(remote) = remote.as_mut() {
                if let Err(err) = remote.purge_logs_older_than(purge_from) {
                    tracing::warn!(%err, purge_from, "active QJM edit-log purge failed");
                }
            }
        }
    }
    Ok(())
}

struct CheckpointBody {
    path: std::path::PathBuf,
    md5: String,
    len: u64,
}

fn checkpoint_limit_exceeded(total: u64) -> bool {
    let limit = crate::security::max_checkpoint_bytes();
    limit > 0 && total > limit
}

fn read_http_body(
    stream: &mut std::net::TcpStream,
    head: &str,
    rest: Vec<u8>,
) -> Result<CheckpointBody, HdfsError> {
    let path = std::env::temp_dir().join(format!(
        "hdfs-checkpoint-{}-{}.tmp",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let mut file =
        std::fs::File::create(&path).map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let mut digest = crate::md5::Md5::new();
    let mut len = 0u64;
    let result = if header_value(head, "Transfer-Encoding")
        .is_some_and(|value| value.eq_ignore_ascii_case("chunked"))
    {
        read_chunked_to(stream, rest, &mut file, &mut digest, &mut len)
    } else {
        read_sized_to(stream, head, rest, &mut file, &mut digest, &mut len)
    };
    if let Err(err) = result {
        let _ = std::fs::remove_file(&path);
        return Err(err);
    }
    Ok(CheckpointBody {
        path,
        md5: crate::md5::hex(&digest.finish()),
        len,
    })
}

fn write_checkpoint_bytes(
    file: &mut std::fs::File,
    digest: &mut crate::md5::Md5,
    len: &mut u64,
    bytes: &[u8],
) -> Result<(), HdfsError> {
    use std::io::Write;
    let next = len.saturating_add(bytes.len() as u64);
    if checkpoint_limit_exceeded(next) {
        return Err(HdfsError::Protocol(format!(
            "checkpoint body exceeds maximum {}",
            crate::security::max_checkpoint_bytes()
        )));
    }
    file.write_all(bytes)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    digest.update(bytes);
    *len = next;
    Ok(())
}

fn read_sized_to(
    stream: &mut std::net::TcpStream,
    head: &str,
    mut rest: Vec<u8>,
    file: &mut std::fs::File,
    digest: &mut crate::md5::Md5,
    len: &mut u64,
) -> Result<(), HdfsError> {
    let want = header_value(head, "Content-Length")
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    if checkpoint_limit_exceeded(want) {
        return Err(HdfsError::Protocol(format!(
            "checkpoint Content-Length {want} exceeds maximum {}",
            crate::security::max_checkpoint_bytes()
        )));
    }
    let mut remaining = want;
    if !rest.is_empty() {
        let take = (rest.len() as u64).min(remaining) as usize;
        write_checkpoint_bytes(file, digest, len, &rest[..take])?;
        remaining -= take as u64;
        rest.clear();
    }
    let mut buf = [0u8; 64 * 1024];
    while remaining > 0 {
        let n = stream
            .read({
                let cap = remaining.min(buf.len() as u64) as usize;
                &mut buf[..cap]
            })
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        if n == 0 {
            break;
        }
        write_checkpoint_bytes(file, digest, len, &buf[..n])?;
        remaining -= n as u64;
    }
    Ok(())
}

fn read_chunked_to(
    stream: &mut std::net::TcpStream,
    mut rest: Vec<u8>,
    file: &mut std::fs::File,
    digest: &mut crate::md5::Md5,
    len: &mut u64,
) -> Result<(), HdfsError> {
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
            let want = (size + 2 - rest.len()).min(64 * 1024);
            let mut buf = vec![0u8; want];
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
        write_checkpoint_bytes(file, digest, len, &rest[..size])?;
        rest.drain(..size + 2);
    }
    Ok(())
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
    let conn = crate::http::http_connection_header();
    let header = format!(
        "HTTP/1.1 {status} \r\nContent-Length: {}\r\nConnection: {conn}\r\n\r\n",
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

#[cfg(test)]
fn promoting_flag<C: FailoverController>(service: &RwLock<Service<C>>) -> Arc<AtomicBool> {
    Arc::clone(
        &service
            .read()
            .unwrap_or_else(|err| err.into_inner())
            .promoting_now,
    )
}

/// Used by the tail test. `transitionToActive` must not touch a writer.
#[cfg(test)]
pub(crate) fn tail_only_active_is_refused() {
    let service = RwLock::new({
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
        dispatch(
            "getServiceStatus",
            &[],
            &service,
            None,
            &promoting_flag(&service),
            None,
            None,
        )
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
    let err = dispatch(
        "transitionToActive",
        &[],
        &service,
        None,
        &promoting_flag(&service),
        None,
        None,
    )
    .unwrap_err();
    let HdfsError::Remote { class, message } = err else {
        panic!("expected a remote failure, got {err}");
    };
    assert!(class.ends_with("ServiceFailedException"), "{class}");
    assert_eq!(message, CANNOT_BECOME_ACTIVE);
    dispatch(
        "transitionToStandby",
        &[],
        &service,
        None,
        &promoting_flag(&service),
        None,
        None,
    )
    .unwrap();
    dispatch(
        "monitorHealth",
        &[],
        &service,
        None,
        &promoting_flag(&service),
        None,
        None,
    )
    .unwrap();
}

#[cfg(test)]
pub(crate) fn test_active_service(
    dir: &std::path::Path,
) -> std::sync::RwLock<Service<FailoverLease>> {
    let format = JournalFormat::hadoop_3_5(1, "CID-webhdfs");
    let mut svc = new_service(
        vec![dir.to_path_buf()],
        "webhdfs-test".into(),
        format.clone(),
        0,
        FailoverLease::held(),
        None,
        0,
        SUPERGROUP,
    );
    let journal = dir.join("webhdfs-test");
    let current = journal.join("current");
    std::fs::create_dir_all(current.join("paxos")).unwrap();
    std::fs::write(
        current.join("VERSION"),
        "layoutVersion=-67\nstorageType=JOURNAL_NODE\nnamespaceID=1\nclusterID=CID-webhdfs\ncTime=0\n",
    )
    .unwrap();
    svc.journals = vec![journal.clone()];
    let writer = crate::active::transition_to_active(
        &[journal],
        "webhdfs-test",
        &format,
        0,
        &FailoverLease::held(),
    )
    .expect("test journal writer");
    svc.writer = Some(writer);
    svc.role = Role::Active;
    svc.namesystem().become_active(1).unwrap();
    std::sync::RwLock::new(svc)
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
        TransitionToStandbyRequestProto,
    };
    use hdfs_proto::vendor::hadoop::hdfs::{
        CreateRequestProto, FsyncRequestProto, HaServiceStateRequestProto,
        HaServiceStateResponseProto, MkdirsRequestProto, RollEditsRequestProto,
        RollEditsResponseProto,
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
        send_context(&mut client, &process_user());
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
    fn client_protocol_get_ha_service_state_and_roll_edits() {
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-ha-state-{}-{}",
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
        let _server = thread::spawn(move || {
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

        let standby = client_rpc(
            port,
            1,
            "getHAServiceState",
            &HaServiceStateRequestProto {}.encode_to_vec(),
        );
        assert!(standby.exception_class_name.is_none(), "{standby:?}");
        let state = HaServiceStateResponseProto::decode(
            LAST_CLIENT_BODY
                .with(|slot| slot.borrow().clone())
                .as_slice(),
        )
        .unwrap();
        assert_eq!(state.state, HaServiceStateProto::Standby as i32);

        let mut ha = ha_client(port);
        let _ = call(
            &mut ha,
            2,
            "transitionToActive",
            &TransitionToActiveRequestProto {
                req_info: HaStateChangeRequestInfoProto {
                    req_source: HaRequestSource::RequestByUser as i32,
                },
            }
            .encode_to_vec(),
        );
        let active = client_rpc(
            port,
            3,
            "getHAServiceState",
            &HaServiceStateRequestProto {}.encode_to_vec(),
        );
        assert!(active.exception_class_name.is_none(), "{active:?}");
        let state = HaServiceStateResponseProto::decode(
            LAST_CLIENT_BODY
                .with(|slot| slot.borrow().clone())
                .as_slice(),
        )
        .unwrap();
        assert_eq!(state.state, HaServiceStateProto::Active as i32);

        let rolled = client_rpc(
            port,
            4,
            "rollEdits",
            &RollEditsRequestProto {}.encode_to_vec(),
        );
        assert!(rolled.exception_class_name.is_none(), "{rolled:?}");
        let roll = RollEditsResponseProto::decode(
            LAST_CLIENT_BODY
                .with(|slot| slot.borrow().clone())
                .as_slice(),
        )
        .unwrap();
        assert!(roll.new_segment_tx_id > 0, "{roll:?}");

        let mkdir = client_rpc(
            port,
            5,
            "mkdirs",
            &MkdirsRequestProto {
                src: "/ha-fsync".into(),
                masked: hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto { perm: 0o755 },
                create_parent: true,
                unmasked: None,
            }
            .encode_to_vec(),
        );
        assert!(mkdir.exception_class_name.is_none(), "{mkdir:?}");
        let created = client_rpc(
            port,
            6,
            "create",
            &CreateRequestProto {
                src: "/ha-fsync/f".into(),
                masked: hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto { perm: 0o644 },
                client_name: "client".into(),
                create_flag: 1,
                create_parent: true,
                replication: 1,
                block_size: 1024,
                crypto_protocol_version: Vec::new(),
                unmasked: None,
                storage_policy: None,
                ec_policy_name: None,
            }
            .encode_to_vec(),
        );
        assert!(created.exception_class_name.is_none(), "{created:?}");
        let synced = client_rpc(
            port,
            7,
            "fsync",
            &FsyncRequestProto {
                src: "/ha-fsync/f".into(),
                client: "client".into(),
                last_block_length: Some(-1),
                file_id: Some(0),
            }
            .encode_to_vec(),
        );
        assert!(synced.exception_class_name.is_none(), "{synced:?}");

        let _ = call(&mut ha, 8, "transitionToStandby", &[]);
        let _ = call(&mut ha, 9, "transitionToObserver", &[]);
        let observer = client_rpc(
            port,
            10,
            "getHAServiceState",
            &HaServiceStateRequestProto {}.encode_to_vec(),
        );
        assert!(observer.exception_class_name.is_none(), "{observer:?}");
        let state = HaServiceStateResponseProto::decode(
            LAST_CLIENT_BODY
                .with(|slot| slot.borrow().clone())
                .as_slice(),
        )
        .unwrap();
        assert_eq!(state.state, HaServiceStateProto::Observer as i32);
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
        require_superuser(None, SUPERGROUP, "monitorHealth")
            .expect("in-process absent caller is the process user");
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
        let service = std::sync::RwLock::new(new_service(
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
            let mut guard = service.write().unwrap_or_else(|err| err.into_inner());
            guard.manual_safemode = true;
            guard.safemode = true;
        }
        let status = GetServiceStatusResponseProto::decode(
            dispatch(
                "getServiceStatus",
                &[],
                &service,
                None,
                &promoting_flag(&service),
                None,
                None,
            )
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
            let mut guard = service.write().unwrap_or_else(|err| err.into_inner());
            guard.manual_safemode = false;
            guard.safemode = false;
            guard.refuse_active_in_safemode = true;
            guard.manual_safemode = true;
            guard.safemode = true;
        }
        let refused = dispatch(
            "transitionToActive",
            &[],
            &service,
            None,
            &promoting_flag(&service),
            None,
            None,
        )
        .unwrap_err();
        assert!(
            refused.to_string().contains("still not leave safemode"),
            "{refused}"
        );
        let observer = dispatch(
            "transitionToObserver",
            &[],
            &service,
            None,
            &promoting_flag(&service),
            None,
            None,
        )
        .unwrap_err();
        assert!(
            observer.to_string().contains("still not leave safemode"),
            "{observer}"
        );
        {
            let mut guard = service.write().unwrap_or_else(|err| err.into_inner());
            guard.manual_safemode = false;
            guard.safemode = false;
            guard.refuse_active_in_safemode = false;
            guard.volumes[0].reserved = u64::MAX;
        }
        let health = dispatch(
            "monitorHealth",
            &[],
            &service,
            None,
            &promoting_flag(&service),
            None,
            None,
        )
        .unwrap_err();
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
        send_context(&mut client, &process_user());
        let health = rpc(&mut client, 1, "monitorHealth", &[]);
        assert!(
            health
                .exception_class_name
                .as_deref()
                .is_some_and(|name| name.ends_with("HealthCheckFailedException")),
            "{health:?}"
        );
        let unknown = rpc(&mut client, 2, "noSuchMethod", &[]);
        assert!(
            unknown
                .exception_class_name
                .as_deref()
                .is_some_and(|n| n.ends_with("AccessControlException")),
            "deny-by-default policy must reject unknown methods: {unknown:?}"
        );
    }

    struct Status {
        state: i32,
        ready: Option<bool>,
        reason: Option<String>,
    }

    fn send_context(stream: &mut TcpStream, user: &str) {
        let mut ctx = Vec::new();
        RpcRequestHeaderProto {
            rpc_kind: None,
            rpc_op: None,
            call_id: CONNECTION_CONTEXT_CALL_ID,
            client_id: vec![0; 16],
            retry_count: Some(-1),
            trace_info: None,
            caller_context: None,
            state_id: None,
            router_federated_state: None,
            authorization_header: None,
        }
        .encode_length_delimited(&mut ctx)
        .unwrap();
        IpcConnectionContextProto {
            user_info: Some(hdfs_proto::vendor::hadoop::common::UserInformationProto {
                effective_user: Some(user.to_string()),
                real_user: None,
            }),
            protocol: Some("org.apache.hadoop.ha.HAServiceProtocol".into()),
        }
        .encode_length_delimited(&mut ctx)
        .unwrap();
        stream.write_all(&(ctx.len() as u32).to_be_bytes()).unwrap();
        stream.write_all(&ctx).unwrap();
        stream.flush().unwrap();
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

    /// A serving standby that starts thousands of transactions behind catches
    /// up in the background, stays read-only, and after promotion matches the
    /// writer. After standing down it tails the next epoch as well.
    #[test]
    fn a_serving_standby_tails_thousands_of_edits_before_promotion() {
        const EDITS: u64 = 3000;
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-ha-tail-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&scratch);
        std::fs::create_dir_all(&scratch).unwrap();
        let name_dir = scratch.join("name");
        write_tail_name_dir(&name_dir);
        let format = JournalFormat::hadoop_3_5(7, "CID-tail-ha");
        let mut rpc_ports = Vec::new();
        let mut edit_dirs = Vec::new();
        for index in 0..3 {
            let edits = scratch.join(format!("jn{index}"));
            std::fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
            format_journal(rpc, &format);
            rpc_ports.push(rpc.port());
            edit_dirs.push(edits);
        }
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{}/ns1",
            rpc_ports[0], rpc_ports[1], rpc_ports[2]
        );
        crate::process::prepare_served(&name_dir, &[]).unwrap();
        remember_served();
        set_ha_tail(HaTailSettings {
            period: Duration::from_millis(200),
            in_progress: false,
            select_timeout: Duration::from_secs(5),
            http_open: Duration::from_secs(5),
            http_read: Duration::from_secs(5),
            log_roll_period_ms: -1,
            roll_rpc_timeout: Duration::from_secs(2),
            roll_timeout: Duration::from_secs(2),
            roll_retries: 1,
            roll_targets: Vec::new(),
            ..HaTailSettings::default()
        });
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let stop = AtomicBool::new(false);
        let serve_uri = uri.clone();
        let serve_format = format.clone();
        let _server = thread::spawn(move || {
            serve_ha_qjournal(
                listener,
                serve_uri,
                serve_format,
                0,
                FailoverLease::held(),
                &stop,
            )
            .unwrap();
        });
        thread::sleep(Duration::from_millis(50));

        let mut writer =
            crate::qwriter::transition_to_active_qjournal(&uri, &format, 0, &FailoverLease::held())
                .unwrap();
        for index in 0..EDITS {
            writer
                .log_edit(3, &mkdir_edit(16_386 + index, &format!("/d{index}")))
                .unwrap();
        }
        let finalized = writer.finalize_open().unwrap();
        drop(writer);
        let epoch_before = promised_epoch(&edit_dirs[0]);
        let images_before = image_names(&name_dir);

        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let last = format!("/d{}", EDITS - 1);
        loop {
            if path_exists(port, &last) {
                break;
            }
            if std::time::Instant::now() > deadline {
                panic!("standby did not apply {last} before promotion");
            }
            thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(promised_epoch(&edit_dirs[0]), epoch_before);
        // Default tailing reads finalized segments only
        // (`dfs.ha.tail-edits.in-progress` is false). An open segment stays
        // invisible until the writer finalizes it.
        let mut open =
            crate::qwriter::transition_to_active_qjournal(&uri, &format, 0, &FailoverLease::held())
                .unwrap();
        open.log_edit(3, &mkdir_edit(40_000, "/in-progress"))
            .unwrap();
        thread::sleep(Duration::from_millis(800));
        assert!(
            !path_exists(port, "/in-progress"),
            "standby applied an in-progress segment while in-progress tailing is off"
        );
        open.finalize_open().unwrap();
        drop(open);
        let epoch_after_writer = promised_epoch(&edit_dirs[0]);
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            if path_exists(port, "/in-progress") {
                break;
            }
            if std::time::Instant::now() > deadline {
                panic!("standby did not apply the finalized segment");
            }
            thread::sleep(Duration::from_millis(50));
        }
        let mut ha = ha_client(port);
        let standby = call(&mut ha, 1, "getServiceStatus", &[]);
        assert_eq!(standby.state, HaServiceStateProto::Standby as i32);
        assert_eq!(standby.ready, Some(true));
        assert_eq!(promised_epoch(&edit_dirs[0]), epoch_after_writer);
        assert_eq!(image_names(&name_dir), images_before);
        let rss = rss_kb();
        eprintln!("serving standby rss_kb={rss} after txid {finalized}");
        assert!(rss > 0 && rss < 128 * 1024, "standby rss {rss} kB");

        let refused = client_rpc(
            port,
            2,
            "mkdirs",
            &hdfs_proto::vendor::hadoop::hdfs::MkdirsRequestProto {
                src: "/standby-write".into(),
                masked: hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto { perm: 0o755 },
                create_parent: true,
                unmasked: None,
            }
            .encode_to_vec(),
        );
        assert!(
            refused
                .exception_class_name
                .as_deref()
                .is_some_and(|name| name.ends_with("StandbyException")),
            "{refused:?}"
        );

        let _ = call(
            &mut ha,
            3,
            "transitionToActive",
            &TransitionToActiveRequestProto {
                req_info: HaStateChangeRequestInfoProto {
                    req_source: HaRequestSource::RequestByUser as i32,
                },
            }
            .encode_to_vec(),
        );
        let active = call(&mut ha, 4, "getServiceStatus", &[]);
        assert_eq!(active.state, HaServiceStateProto::Active as i32);
        assert!(path_exists(port, &last));
        assert!(path_exists(port, "/d0"));
        let created = client_rpc(
            port,
            5,
            "mkdirs",
            &hdfs_proto::vendor::hadoop::hdfs::MkdirsRequestProto {
                src: "/after-promotion".into(),
                masked: hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto { perm: 0o755 },
                create_parent: true,
                unmasked: None,
            }
            .encode_to_vec(),
        );
        assert!(
            created.exception_class_name.is_none(),
            "active mkdirs failed: {created:?}"
        );
        let _ = call(&mut ha, 6, "transitionToStandby", &[]);
        let again = call(&mut ha, 7, "getServiceStatus", &[]);
        assert_eq!(again.state, HaServiceStateProto::Standby as i32);

        let mut next =
            crate::qwriter::transition_to_active_qjournal(&uri, &format, 0, &FailoverLease::held())
                .unwrap();
        next.log_edit(3, &mkdir_edit(50_000, "/after-epoch"))
            .unwrap();
        next.finalize_open().unwrap();
        drop(next);
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            if path_exists(port, "/after-epoch") {
                break;
            }
            if std::time::Instant::now() > deadline {
                panic!("standby did not tail the new epoch");
            }
            thread::sleep(Duration::from_millis(50));
        }
        let still = call(&mut ha, 8, "getServiceStatus", &[]);
        assert_eq!(still.state, HaServiceStateProto::Standby as i32);
        set_ha_tail(HaTailSettings::default());
        let _ = std::fs::remove_dir_all(&scratch);
    }

    /// The active leaves its segment open. The standby asks that active to
    /// roll, then applies the finalized edits. The test does not finalize.
    #[test]
    fn a_standby_rolls_the_active_and_catches_an_open_segment() {
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-ha-roll-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&scratch);
        std::fs::create_dir_all(&scratch).unwrap();
        let name_dir = scratch.join("name");
        write_tail_name_dir(&name_dir);
        let format = JournalFormat::hadoop_3_5(7, "CID-tail-ha");
        let mut rpc_ports = Vec::new();
        for index in 0..3 {
            let edits = scratch.join(format!("jn{index}"));
            std::fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
            format_journal(rpc, &format);
            rpc_ports.push(rpc.port());
        }
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{}/ns1",
            rpc_ports[0], rpc_ports[1], rpc_ports[2]
        );
        let writer = Arc::new(Mutex::new(Some(
            crate::qwriter::transition_to_active_qjournal(&uri, &format, 0, &FailoverLease::held())
                .unwrap(),
        )));
        {
            let mut guard = writer.lock().unwrap();
            let active = guard.as_mut().unwrap();
            for index in 0..40 {
                active
                    .log_edit(3, &mkdir_edit(16_386 + index, &format!("/open{index}")))
                    .unwrap();
            }
        }
        let rolled = Arc::new(AtomicBool::new(false));
        let roll_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let roll_port = roll_listener.local_addr().unwrap().port();
        let roll_writer = Arc::clone(&writer);
        let roll_flag = Arc::clone(&rolled);
        let roll_stop = Arc::new(AtomicBool::new(false));
        let roll_stop_thread = Arc::clone(&roll_stop);
        let _roll_server = thread::spawn(move || {
            roll_listener.set_nonblocking(true).unwrap();
            while !roll_stop_thread.load(Ordering::SeqCst) {
                match roll_listener.accept() {
                    Ok((stream, _)) => {
                        if serve_roll(stream, &roll_writer).is_ok() {
                            roll_flag.store(true, Ordering::SeqCst);
                        }
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(20));
                    }
                    Err(_) => break,
                }
            }
        });
        crate::process::prepare_served(&name_dir, &[]).unwrap();
        remember_served();
        set_ha_tail(HaTailSettings {
            period: Duration::from_millis(200),
            in_progress: false,
            select_timeout: Duration::from_secs(5),
            http_open: Duration::from_secs(5),
            http_read: Duration::from_secs(5),
            log_roll_period_ms: 0,
            roll_rpc_timeout: Duration::from_secs(2),
            roll_timeout: Duration::from_secs(5),
            roll_retries: 3,
            roll_targets: vec![format!("127.0.0.1:{roll_port}")],
            ..HaTailSettings::default()
        });
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let stop = AtomicBool::new(false);
        let serve_uri = uri.clone();
        let serve_format = format.clone();
        let _server = thread::spawn(move || {
            serve_ha_qjournal(
                listener,
                serve_uri,
                serve_format,
                0,
                FailoverLease::held(),
                &stop,
            )
            .unwrap();
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            if path_exists(port, "/open39") {
                break;
            }
            if std::time::Instant::now() > deadline {
                panic!("standby did not catch the open segment after asking for a roll");
            }
            thread::sleep(Duration::from_millis(50));
        }
        assert!(
            rolled.load(Ordering::SeqCst),
            "standby caught up without asking the active to roll"
        );
        let mut ha = ha_client(port);
        let standby = call(&mut ha, 1, "getServiceStatus", &[]);
        assert_eq!(standby.state, HaServiceStateProto::Standby as i32);
        roll_stop.store(true, Ordering::SeqCst);
        set_ha_tail(HaTailSettings::default());
        let _ = std::fs::remove_dir_all(&scratch);
    }

    fn serve_roll(
        mut stream: TcpStream,
        writer: &Mutex<Option<crate::qwriter::RemoteActiveWriter<FailoverLease>>>,
    ) -> Result<(), ()> {
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        let mut preamble = [0u8; 7];
        stream.read_exact(&mut preamble).map_err(|_| ())?;
        let _context = read_rpc_frame(&mut stream)?;
        let call = read_rpc_frame(&mut stream)?;
        let text = String::from_utf8_lossy(&call);
        if !text.contains("rollEditLog") {
            return Err(());
        }
        let mut guard = writer.lock().unwrap_or_else(|err| err.into_inner());
        let active = guard.as_mut().ok_or(())?;
        active.finalize_open().map_err(|_| ())?;
        let mut payload = Vec::new();
        RpcResponseHeaderProto {
            call_id: 0,
            status: rpc_response_header_proto::RpcStatusProto::Success as i32,
            server_ipc_version_num: Some(9),
            exception_class_name: None,
            error_msg: None,
            error_detail: None,
            client_id: None,
            retry_count: None,
            state_id: None,
            router_federated_state: None,
        }
        .encode_length_delimited(&mut payload)
        .map_err(|_| ())?;
        payload.push(0);
        let mut frame = (u32::try_from(payload.len()).unwrap())
            .to_be_bytes()
            .to_vec();
        frame.extend(payload);
        stream.write_all(&frame).map_err(|_| ())?;
        stream.flush().map_err(|_| ())?;
        Ok(())
    }

    fn read_rpc_frame(stream: &mut TcpStream) -> Result<Vec<u8>, ()> {
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).map_err(|_| ())?;
        let len = usize::try_from(u32::from_be_bytes(len_buf)).unwrap_or(0);
        let mut body = vec![0u8; len];
        stream.read_exact(&mut body).map_err(|_| ())?;
        Ok(body)
    }

    fn write_tail_name_dir(dir: &std::path::Path) {
        let current = dir.join("current");
        std::fs::create_dir_all(&current).unwrap();
        std::fs::write(
            current.join("VERSION"),
            "namespaceID=7\nclusterID=CID-tail-ha\ncTime=0\nlayoutVersion=-67\nblockpoolID=BP-7\nstorageType=NAME_NODE\n",
        )
        .unwrap();
        let image = current.join("fsimage_0000000000000000000");
        let mut file = std::fs::File::create(&image).unwrap();
        let namespace = crate::namespace::Namespace::fresh(7);
        crate::fsimage::write_image(&namespace, &mut file).unwrap();
        drop(file);
        let bytes = std::fs::read(&image).unwrap();
        let mut digest = crate::md5::Md5::new();
        digest.update(&bytes);
        let hex = crate::md5::hex(&digest.finish());
        std::fs::write(
            current.join("fsimage_0000000000000000000.md5"),
            format!("{hex} *fsimage_0000000000000000000\n"),
        )
        .unwrap();
    }

    fn mkdir_edit(inode: u64, path: &str) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&inode.to_be_bytes());
        let path_bytes = path.as_bytes();
        body.extend_from_slice(&(path_bytes.len() as u16).to_be_bytes());
        body.extend_from_slice(path_bytes);
        body.extend_from_slice(&0u64.to_be_bytes());
        body.extend_from_slice(&0u64.to_be_bytes());
        body.push(4);
        body.extend_from_slice(b"hdfs");
        body.push(10);
        body.extend_from_slice(b"supergroup");
        body.extend_from_slice(&0o755u16.to_be_bytes());
        body.extend_from_slice(&0u32.to_be_bytes());
        body.push(0);
        body
    }

    fn format_journal(rpc: std::net::SocketAddr, format: &JournalFormat) {
        let stream = std::net::TcpStream::connect(rpc).unwrap();
        let mut client = hdfs_datanode::RpcClient::handshake(
            stream,
            "hdfs",
            [9; 16],
            "org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol",
            1,
        )
        .unwrap();
        let request = hdfs_proto::vendor::hadoop::hdfs::qjournal::FormatRequestProto {
            jid: hdfs_proto::vendor::hadoop::hdfs::qjournal::JournalIdProto {
                identifier: "ns1".into(),
            },
            ns_info: hdfs_proto::vendor::hadoop::hdfs::NamespaceInfoProto {
                build_version: "3.5.0".into(),
                unused: 0,
                block_pool_id: format!("BP-{}", format.cluster_id),
                storage_info: hdfs_proto::vendor::hadoop::hdfs::StorageInfoProto {
                    layout_version: u32::from_ne_bytes(format.layout_version.to_ne_bytes()),
                    namespce_id: format.namespace_id as u32,
                    cluster_id: format.cluster_id.clone(),
                    c_time: format.ctime as u64,
                },
                software_version: "3.5.0".into(),
                capabilities: None,
                state: None,
            },
            name_service_id: None,
            force: None,
        };
        client.call("format", &request.encode_to_vec()).unwrap();
    }

    fn promised_epoch(edits: &std::path::Path) -> String {
        std::fs::read_to_string(
            edits
                .join("ns1")
                .join("current")
                .join("last-promised-epoch"),
        )
        .unwrap_or_default()
    }

    fn image_names(name_dir: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(name_dir.join("current"))
            .unwrap()
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with("fsimage_"))
            .collect();
        names.sort();
        names
    }

    fn rss_kb() -> u64 {
        let Ok(text) = std::fs::read_to_string("/proc/self/status") else {
            return 0;
        };
        for key in ["VmRSS:", "VmHWM:"] {
            if let Some(line) = text.lines().find(|line| line.starts_with(key)) {
                if let Some(value) = line.split_whitespace().nth(1) {
                    if let Ok(kb) = value.parse::<u64>() {
                        return kb;
                    }
                }
            }
        }
        0
    }

    fn ha_client(port: u16) -> TcpStream {
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client.write_all(b"hrpc").unwrap();
        client.write_all(&[9, 0, 0]).unwrap();
        send_context(&mut client, &process_user());
        client
    }

    fn remember_served() {
        TEST_SERVED.with(|slot| {
            *slot.borrow_mut() = crate::process::peek_served();
        });
    }

    /// Standby rejects `ClientProtocol` reads, so tail tests inspect the
    /// served namesystem instead of calling `getFileInfo` on the RPC port.
    fn path_exists(port: u16, path: &str) -> bool {
        let served = TEST_SERVED.with(|slot| slot.borrow().clone());
        if let Some(served) = served {
            return served
                .read()
                .unwrap_or_else(|err| err.into_inner())
                .path_exists(path)
                .unwrap_or(false);
        }
        let header = client_rpc(
            port,
            40,
            "getFileInfo",
            &hdfs_proto::vendor::hadoop::hdfs::GetFileInfoRequestProto { src: path.into() }
                .encode_to_vec(),
        );
        if header.exception_class_name.is_some() {
            return false;
        }
        let body = LAST_CLIENT_BODY.with(|slot| slot.borrow().clone());
        hdfs_proto::vendor::hadoop::hdfs::GetFileInfoResponseProto::decode(body.as_slice())
            .ok()
            .and_then(|parsed| parsed.fs)
            .is_some()
    }

    thread_local! {
        static LAST_CLIENT_BODY: std::cell::RefCell<Vec<u8>> =
            const { std::cell::RefCell::new(Vec::new()) };
        static TEST_SERVED: std::cell::RefCell<
            Option<std::sync::Arc<std::sync::RwLock<crate::process::NameNodeProcess>>>,
        > = const { std::cell::RefCell::new(None) };
    }

    fn client_rpc(port: u16, id: i32, method: &str, body: &[u8]) -> RpcResponseHeaderProto {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream.write_all(b"hrpc").unwrap();
        stream.write_all(&[9, 0, 0]).unwrap();
        send_context(&mut stream, &process_user());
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
            declaring_class_protocol_name: "org.apache.hadoop.hdfs.protocol.ClientProtocol".into(),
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
        LAST_CLIENT_BODY.with(|slot| *slot.borrow_mut() = split_body(&reply));
        header
    }

    #[test]
    fn upload_targets_follow_the_local_rpc_address_when_the_id_is_unset() {
        let mut extra = std::collections::BTreeMap::new();
        extra.insert("dfs.nameservices".into(), "chip-hdfs".into());
        extra.insert("dfs.ha.namenodes.chip-hdfs".into(), "nn1,nn2".into());
        extra.insert(
            "dfs.namenode.rpc-address.chip-hdfs.nn1".into(),
            "127.0.0.1:8020".into(),
        );
        extra.insert(
            "dfs.namenode.rpc-address.chip-hdfs.nn2".into(),
            "192.168.1.42:8020".into(),
        );
        extra.insert(
            "dfs.namenode.http-address.chip-hdfs.nn1".into(),
            "127.0.0.1:9870".into(),
        );
        extra.insert(
            "dfs.namenode.http-address.chip-hdfs.nn2".into(),
            "192.168.1.42:9870".into(),
        );
        assert_eq!(
            ha_upload_targets(&extra),
            vec!["http://192.168.1.42:9870".to_string()]
        );
        extra.insert("dfs.ha.namenode.id".into(), "nn2".into());
        assert_eq!(
            ha_upload_targets(&extra),
            vec!["http://127.0.0.1:9870".to_string()]
        );
    }

    #[test]
    fn standby_saves_checkpoint_and_uploads_to_active() {
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-ha-ckpt-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&scratch);
        std::fs::create_dir_all(&scratch).unwrap();
        let active_dir = scratch.join("active-name");
        let standby_dir = scratch.join("standby-name");
        write_tail_name_dir(&active_dir);
        write_tail_name_dir(&standby_dir);
        // Backdate the active's initial fsimage mtime past the 0.75 * 3600s
        // recent-checkpoint guard so ImageServlet accepts the upload.
        let active_base = active_dir
            .join("current")
            .join("fsimage_0000000000000000000");
        let old_time = std::time::SystemTime::now() - Duration::from_secs(4000);
        let base_file = std::fs::OpenOptions::new()
            .write(true)
            .open(&active_base)
            .unwrap();
        base_file.set_modified(old_time).unwrap();
        drop(base_file);

        let format = JournalFormat::hadoop_3_5(7, "CID-ckpt-ha");
        let mut rpc_ports = Vec::new();
        for index in 0..3 {
            let edits = scratch.join(format!("jn{index}"));
            std::fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
            format_journal(rpc, &format);
            rpc_ports.push(rpc.port());
        }
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{}/ns1",
            rpc_ports[0], rpc_ports[1], rpc_ports[2]
        );
        let mut writer =
            crate::qwriter::transition_to_active_qjournal(&uri, &format, 0, &FailoverLease::held())
                .unwrap();
        let txid = writer
            .log_edit(3, &mkdir_edit(16_386, "/ckpt-test"))
            .unwrap();
        drop(writer);

        // Start a mock active HTTP server serving PUT /imagetransfer backed by active_dir.
        crate::process::prepare_served(&active_dir, &[]).unwrap();
        let active_service = Arc::new(RwLock::new({
            let mut svc = new_service(
                Vec::new(),
                String::new(),
                format.clone(),
                0,
                FailoverLease::held(),
                None,
                DU_RESERVED_DEFAULT,
                SUPERGROUP,
            );
            svc.role = Role::Active;
            svc.namesystem().become_active(0).unwrap();
            svc
        }));
        let http_probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let active_http_port = http_probe.local_addr().unwrap().port();
        drop(http_probe);
        let active_http_addr = format!("127.0.0.1:{active_http_port}");
        let http_svc = Arc::clone(&active_service);
        let _http_thread = thread::spawn(move || serve_http(&active_http_addr, http_svc));
        thread::sleep(Duration::from_millis(50));

        // Start the standby HA NameNode with checkpointing + upload to active.
        crate::process::prepare_served(&standby_dir, &[]).unwrap();
        set_ha_tail(HaTailSettings {
            period: Duration::from_millis(100),
            in_progress: true,
            select_timeout: Duration::from_secs(5),
            http_open: Duration::from_secs(5),
            http_read: Duration::from_secs(5),
            log_roll_period_ms: -1,
            roll_rpc_timeout: Duration::from_secs(2),
            roll_timeout: Duration::from_secs(2),
            roll_retries: 1,
            roll_targets: Vec::new(),
            checkpoint_period: Duration::from_secs(0),
            checkpoint_check: Duration::from_millis(20),
            checkpoint_txns: 1,
            upload_targets: vec![format!("http://127.0.0.1:{active_http_port}")],
            transfer_timeout: Duration::from_secs(5),
            ..HaTailSettings::default()
        });
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_serve = Arc::clone(&stop);
        let serve_uri = uri.clone();
        let serve_format = format.clone();
        let _server = thread::spawn(move || {
            let _ = serve_ha_qjournal(
                listener,
                serve_uri,
                serve_format,
                0,
                FailoverLease::held(),
                &stop_serve,
            );
        });

        let expected_name = format!("fsimage_{txid:019}");
        let standby_img = standby_dir.join("current").join(&expected_name);
        let standby_md5 = standby_dir
            .join("current")
            .join(format!("{expected_name}.md5"));
        let active_img = active_dir.join("current").join(&expected_name);
        let active_md5 = active_dir
            .join("current")
            .join(format!("{expected_name}.md5"));

        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            if standby_img.is_file()
                && standby_md5.is_file()
                && active_img.is_file()
                && active_md5.is_file()
            {
                break;
            }
            if std::time::Instant::now() > deadline {
                panic!(
                    "expected standby and active checkpoints: standby={} active={}",
                    standby_img.is_file(),
                    active_img.is_file()
                );
            }
            thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(
            std::fs::read(&standby_img).unwrap(),
            std::fs::read(&active_img).unwrap()
        );
        stop.store(true, Ordering::SeqCst);
        set_ha_tail(HaTailSettings::default());
        let _ = std::fs::remove_dir_all(&scratch);
    }

    #[test]
    fn roll_targets_follow_the_local_rpc_address_when_the_id_is_unset() {
        let mut extra = std::collections::BTreeMap::new();
        extra.insert("dfs.nameservices".into(), "chip-hdfs".into());
        extra.insert("dfs.ha.namenodes.chip-hdfs".into(), "nn1,nn2".into());
        extra.insert(
            "dfs.namenode.rpc-address.chip-hdfs.nn1".into(),
            "127.0.0.1:8020".into(),
        );
        extra.insert(
            "dfs.namenode.rpc-address.chip-hdfs.nn2".into(),
            "192.168.1.42:8020".into(),
        );
        assert_eq!(
            ha_roll_targets(&extra),
            vec!["192.168.1.42:8020".to_string()]
        );
        extra.insert("dfs.ha.namenode.id".into(), "nn2".into());
        assert_eq!(ha_roll_targets(&extra), vec!["127.0.0.1:8020".to_string()]);
    }

    #[test]
    fn in_progress_tailing_reads_an_open_segment() {
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-ha-inprog-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&scratch);
        std::fs::create_dir_all(&scratch).unwrap();
        let name_dir = scratch.join("name");
        write_tail_name_dir(&name_dir);
        let format = JournalFormat::hadoop_3_5(7, "CID-tail-ha");
        let mut rpc_ports = Vec::new();
        for index in 0..3 {
            let edits = scratch.join(format!("jn{index}"));
            std::fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
            format_journal(rpc, &format);
            rpc_ports.push(rpc.port());
        }
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{}/ns1",
            rpc_ports[0], rpc_ports[1], rpc_ports[2]
        );
        let mut writer =
            crate::qwriter::transition_to_active_qjournal(&uri, &format, 0, &FailoverLease::held())
                .unwrap();
        writer
            .log_edit(3, &mkdir_edit(16_386, "/still-open"))
            .unwrap();
        crate::process::prepare_served(&name_dir, &[]).unwrap();
        remember_served();
        set_ha_tail(HaTailSettings {
            period: Duration::from_millis(200),
            in_progress: true,
            select_timeout: Duration::from_secs(5),
            http_open: Duration::from_secs(5),
            http_read: Duration::from_secs(5),
            log_roll_period_ms: -1,
            roll_rpc_timeout: Duration::from_secs(2),
            roll_timeout: Duration::from_secs(2),
            roll_retries: 1,
            roll_targets: Vec::new(),
            ..HaTailSettings::default()
        });
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let stop = AtomicBool::new(false);
        let serve_uri = uri.clone();
        let serve_format = format.clone();
        let _server = thread::spawn(move || {
            serve_ha_qjournal(
                listener,
                serve_uri,
                serve_format,
                0,
                FailoverLease::held(),
                &stop,
            )
            .unwrap();
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            if path_exists(port, "/still-open") {
                break;
            }
            if std::time::Instant::now() > deadline {
                panic!("standby did not read the open segment with in-progress tailing on");
            }
            thread::sleep(Duration::from_millis(50));
        }
        let mut ha = ha_client(port);
        let standby = call(&mut ha, 1, "getServiceStatus", &[]);
        assert_eq!(standby.state, HaServiceStateProto::Standby as i32);
        drop(writer);
        set_ha_tail(HaTailSettings::default());
        let _ = std::fs::remove_dir_all(&scratch);
    }

    fn active_request() -> Vec<u8> {
        TransitionToActiveRequestProto {
            req_info: HaStateChangeRequestInfoProto {
                req_source: HaRequestSource::RequestByUser as i32,
            },
        }
        .encode_to_vec()
    }

    fn boot_local_ha(tag: &str) -> (std::path::PathBuf, Vec<std::path::PathBuf>, u16) {
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-ha-{tag}-{}-{}",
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
        let serve_dirs = dirs.clone();
        thread::spawn(move || {
            let stop = AtomicBool::new(false);
            let _ = serve_ha(
                listener,
                serve_dirs,
                "ns1".into(),
                JournalFormat::hadoop_3_5(7, "CID-test"),
                0,
                FailoverLease::held(),
                &stop,
            );
        });
        thread::sleep(Duration::from_millis(50));
        (scratch, dirs, port)
    }

    fn spawn_ha_call(
        port: u16,
        id: i32,
        method: &'static str,
        body: Vec<u8>,
    ) -> thread::JoinHandle<RpcResponseHeaderProto> {
        thread::spawn(move || {
            let mut client = ha_client(port);
            rpc(&mut client, id, method, &body)
        })
    }

    fn assert_rpc_ok(header: &RpcResponseHeaderProto) {
        assert_eq!(
            header.status,
            rpc_response_header_proto::RpcStatusProto::Success as i32,
            "{header:?}"
        );
        assert!(header.exception_class_name.is_none(), "{header:?}");
    }

    struct PromoteTestGuard {
        _lock: std::sync::MutexGuard<'static, ()>,
    }

    impl Drop for PromoteTestGuard {
        fn drop(&mut self) {
            *PROMOTE_TEST_DIR
                .lock()
                .unwrap_or_else(|err| err.into_inner()) = None;
            PROMOTE_PAUSE.store(false, Ordering::SeqCst);
            PROMOTE_PAUSE_AFTER_FENCE.store(false, Ordering::SeqCst);
            PROMOTE_FAIL_AFTER_FENCE.store(false, Ordering::SeqCst);
            PROMOTE_WAITING.store(false, Ordering::SeqCst);
            PROMOTE_WAITING_AFTER_FENCE.store(false, Ordering::SeqCst);
        }
    }

    fn promote_test_guard(scratch: &std::path::Path) -> PromoteTestGuard {
        let lock = PROMOTE_TEST.lock().unwrap_or_else(|err| err.into_inner());
        *PROMOTE_TEST_DIR
            .lock()
            .unwrap_or_else(|err| err.into_inner()) = Some(scratch.to_path_buf());
        PROMOTE_PAUSE.store(false, Ordering::SeqCst);
        PROMOTE_PAUSE_AFTER_FENCE.store(false, Ordering::SeqCst);
        PROMOTE_FAIL_AFTER_FENCE.store(false, Ordering::SeqCst);
        PROMOTE_WAITING.store(false, Ordering::SeqCst);
        PROMOTE_WAITING_AFTER_FENCE.store(false, Ordering::SeqCst);
        PromoteTestGuard { _lock: lock }
    }

    /// Before the fence, role changes wait. Promotion then finishes to active,
    /// and the waiting standby call demotes that active node.
    #[test]
    fn ha_transitions_before_promotion_catch_up_wait_and_then_apply() {
        let (scratch, dirs, port) = boot_local_ha("before");
        let _guard = promote_test_guard(&scratch);
        PROMOTE_PAUSE.store(true, Ordering::SeqCst);
        let epoch_before = promised_epoch(&dirs[0]);
        let promote = spawn_ha_call(port, 1, "transitionToActive", active_request());
        wait_until_promotion_paused(false);
        // getServiceStatus waits out the paused promotion, as Hadoop's
        // synchronized NameNode.getServiceStatus does.
        let status_during = thread::spawn(move || {
            let mut client = ha_client(port);
            call(&mut client, 2, "getServiceStatus", &[])
        });
        thread::sleep(Duration::from_millis(50));
        assert!(
            !status_during.is_finished(),
            "getServiceStatus returned while promotion was paused"
        );
        let mut client = ha_client(port);
        let _ = call(&mut client, 3, "monitorHealth", &[]);
        assert_eq!(promised_epoch(&dirs[0]), epoch_before);
        let standby = spawn_ha_call(port, 4, "transitionToStandby", Vec::new());
        thread::sleep(Duration::from_millis(50));
        assert!(
            !standby.is_finished(),
            "transitionToStandby returned before promotion left the pause"
        );
        assert!(
            !promote.is_finished(),
            "transitionToActive returned before the pause was released"
        );
        PROMOTE_PAUSE.store(false, Ordering::SeqCst);
        assert_rpc_ok(&promote.join().unwrap());
        assert_rpc_ok(&standby.join().unwrap());
        let _ = status_during.join().unwrap();
        let status = call(&mut client, 5, "getServiceStatus", &[]);
        assert_eq!(status.state, HaServiceStateProto::Standby as i32);
        assert_ne!(promised_epoch(&dirs[0]), epoch_before);
        let again = spawn_ha_call(port, 6, "transitionToActive", active_request());
        assert_rpc_ok(&again.join().unwrap());
        let active = call(&mut client, 7, "getServiceStatus", &[]);
        assert_eq!(active.state, HaServiceStateProto::Active as i32);
        let _ = std::fs::remove_dir_all(&scratch);
    }

    #[test]
    fn a_second_transition_to_active_waits_for_the_promotion_in_progress() {
        let (scratch, _dirs, port) = boot_local_ha("second-active");
        let _guard = promote_test_guard(&scratch);
        PROMOTE_PAUSE.store(true, Ordering::SeqCst);
        let promote = spawn_ha_call(port, 1, "transitionToActive", active_request());
        wait_until_promotion_paused(false);
        let second = spawn_ha_call(port, 2, "transitionToActive", active_request());
        thread::sleep(Duration::from_millis(50));
        assert!(
            !second.is_finished(),
            "the second transitionToActive returned before the pause was released"
        );
        assert!(!promote.is_finished());
        PROMOTE_PAUSE.store(false, Ordering::SeqCst);
        assert_rpc_ok(&promote.join().unwrap());
        assert_rpc_ok(&second.join().unwrap());
        let mut client = ha_client(port);
        let active = call(&mut client, 3, "getServiceStatus", &[]);
        assert_eq!(active.state, HaServiceStateProto::Active as i32);
        let _ = std::fs::remove_dir_all(&scratch);
    }

    /// After the fence, a standby transition waits, promotion becomes active,
    /// and the demotion then finalizes that writer. A later promotion can write.
    #[test]
    fn a_standby_transition_after_the_fence_does_not_leave_the_cluster_writerless() {
        let (scratch, dirs, port) = boot_local_ha("after-fence");
        let _guard = promote_test_guard(&scratch);
        PROMOTE_PAUSE_AFTER_FENCE.store(true, Ordering::SeqCst);
        let epoch_before = promised_epoch(&dirs[0]);
        let promote = spawn_ha_call(port, 1, "transitionToActive", active_request());
        wait_until_promotion_paused(true);
        // getServiceStatus waits out the paused promotion, as Hadoop's
        // synchronized NameNode.getServiceStatus does.
        let status_during = thread::spawn(move || {
            let mut client = ha_client(port);
            call(&mut client, 2, "getServiceStatus", &[])
        });
        thread::sleep(Duration::from_millis(50));
        assert!(
            !status_during.is_finished(),
            "getServiceStatus returned while promotion was paused"
        );
        let mut client = ha_client(port);
        let _ = call(&mut client, 3, "monitorHealth", &[]);
        assert_ne!(promised_epoch(&dirs[0]), epoch_before);
        let standby = spawn_ha_call(port, 4, "transitionToStandby", Vec::new());
        thread::sleep(Duration::from_millis(50));
        assert!(
            !standby.is_finished(),
            "transitionToStandby returned while promotion was paused after the fence"
        );
        assert!(!promote.is_finished());
        PROMOTE_PAUSE_AFTER_FENCE.store(false, Ordering::SeqCst);
        assert_rpc_ok(&promote.join().unwrap());
        assert_rpc_ok(&standby.join().unwrap());
        let _ = status_during.join().unwrap();
        let status = call(&mut client, 5, "getServiceStatus", &[]);
        assert_eq!(status.state, HaServiceStateProto::Standby as i32);
        let again = spawn_ha_call(port, 6, "transitionToActive", active_request());
        assert_rpc_ok(&again.join().unwrap());
        let active = call(&mut client, 7, "getServiceStatus", &[]);
        assert_eq!(active.state, HaServiceStateProto::Active as i32);
        let _ = std::fs::remove_dir_all(&scratch);
    }

    /// Observer cannot follow a promotion that has already become active.
    #[test]
    fn an_observer_transition_during_promotion_waits_and_is_refused_once_active() {
        let (scratch, _dirs, port) = boot_local_ha("observer");
        let _guard = promote_test_guard(&scratch);
        PROMOTE_PAUSE.store(true, Ordering::SeqCst);
        let promote = spawn_ha_call(port, 1, "transitionToActive", active_request());
        wait_until_promotion_paused(false);
        let observer = spawn_ha_call(port, 2, "transitionToObserver", Vec::new());
        thread::sleep(Duration::from_millis(50));
        assert!(
            !observer.is_finished(),
            "transitionToObserver returned before the pause was released"
        );
        assert!(!promote.is_finished());
        PROMOTE_PAUSE.store(false, Ordering::SeqCst);
        assert_rpc_ok(&promote.join().unwrap());
        let refused = observer.join().unwrap();
        assert!(
            refused
                .exception_class_name
                .as_deref()
                .is_some_and(|name| name.ends_with("ServiceFailedException")),
            "{refused:?}"
        );
        let mut client = ha_client(port);
        let active = call(&mut client, 3, "getServiceStatus", &[]);
        assert_eq!(active.state, HaServiceStateProto::Active as i32);
        let _ = std::fs::remove_dir_all(&scratch);
    }

    /// Observer after the fence waits, then is refused because promotion
    /// finished to active.
    #[test]
    fn an_observer_transition_after_the_fence_waits_and_is_refused() {
        let (scratch, dirs, port) = boot_local_ha("observer-after-fence");
        let _guard = promote_test_guard(&scratch);
        PROMOTE_PAUSE_AFTER_FENCE.store(true, Ordering::SeqCst);
        let epoch_before = promised_epoch(&dirs[0]);
        let promote = spawn_ha_call(port, 1, "transitionToActive", active_request());
        wait_until_promotion_paused(true);
        assert_ne!(promised_epoch(&dirs[0]), epoch_before);
        let observer = spawn_ha_call(port, 2, "transitionToObserver", Vec::new());
        thread::sleep(Duration::from_millis(50));
        assert!(
            !observer.is_finished(),
            "transitionToObserver returned while promotion was paused after the fence"
        );
        assert!(!promote.is_finished());
        let status_during = thread::spawn(move || {
            let mut client = ha_client(port);
            call(&mut client, 3, "getServiceStatus", &[])
        });
        thread::sleep(Duration::from_millis(50));
        assert!(
            !status_during.is_finished(),
            "getServiceStatus returned while promotion was paused after the fence"
        );
        let mut client = ha_client(port);
        let _ = call(&mut client, 4, "monitorHealth", &[]);
        PROMOTE_PAUSE_AFTER_FENCE.store(false, Ordering::SeqCst);
        assert_rpc_ok(&promote.join().unwrap());
        let status = status_during.join().unwrap();
        assert_eq!(status.state, HaServiceStateProto::Active as i32);
        let refused = observer.join().unwrap();
        assert!(
            refused
                .exception_class_name
                .as_deref()
                .is_some_and(|name| name.ends_with("ServiceFailedException")),
            "{refused:?}"
        );
        let active = call(&mut client, 5, "getServiceStatus", &[]);
        assert_eq!(active.state, HaServiceStateProto::Active as i32);
        let _ = std::fs::remove_dir_all(&scratch);
    }

    /// A failure after the fence stops the HA service. The node does not stay
    /// up as a healthy standby on journals it has already fenced.
    #[test]
    fn a_promotion_failure_after_the_fence_stops_the_service() {
        let (scratch, dirs, port) = boot_local_ha("fail-fence");
        let _guard = promote_test_guard(&scratch);
        PROMOTE_FAIL_AFTER_FENCE.store(true, Ordering::SeqCst);
        let epoch_before = promised_epoch(&dirs[0]);
        let failed = spawn_ha_call(port, 1, "transitionToActive", active_request());
        let header = failed.join().unwrap();
        assert_eq!(
            header.status,
            rpc_response_header_proto::RpcStatusProto::Error as i32,
            "{header:?}"
        );
        assert_ne!(promised_epoch(&dirs[0]), epoch_before);
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            if TcpStream::connect(("127.0.0.1", port)).is_err() {
                break;
            }
            if std::time::Instant::now() > deadline {
                panic!("HA service stayed up after a promotion failure past the fence");
            }
            thread::sleep(Duration::from_millis(20));
        }
        let _ = std::fs::remove_dir_all(&scratch);
    }

    /// A fence that never lands leaves the node serving as standby.
    #[test]
    fn a_promotion_failure_before_the_fence_keeps_serving() {
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-ha-nofence-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&scratch);
        std::fs::create_dir_all(&scratch).unwrap();
        let name_dir = scratch.join("name");
        write_tail_name_dir(&name_dir);
        crate::process::prepare_served(&name_dir, &[]).unwrap();
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_port = closed.local_addr().unwrap().port();
        drop(closed);
        let uri = format!(
            "qjournal://127.0.0.1:{closed_port};127.0.0.1:{closed_port};127.0.0.1:{closed_port}/ns1"
        );
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            let stop = AtomicBool::new(false);
            let _ = serve_ha_qjournal(
                listener,
                uri,
                JournalFormat::hadoop_3_5(7, "CID-tail-ha"),
                0,
                FailoverLease::held(),
                &stop,
            );
        });
        thread::sleep(Duration::from_millis(80));
        let failed = spawn_ha_call(port, 1, "transitionToActive", active_request());
        let header = failed.join().unwrap();
        assert_eq!(
            header.status,
            rpc_response_header_proto::RpcStatusProto::Error as i32,
            "{header:?}"
        );
        let mut client = ha_client(port);
        let status = call(&mut client, 2, "getServiceStatus", &[]);
        assert_eq!(status.state, HaServiceStateProto::Standby as i32);
        let _ = std::fs::remove_dir_all(&scratch);
    }

    /// One of three journals accepts connections and never answers. Promotion
    /// still finishes inside the failover controller's health and transition
    /// timeouts.
    #[test]
    fn promotion_with_one_blackholed_journal_stays_inside_ha_timeouts() {
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-ha-blackhole-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&scratch);
        std::fs::create_dir_all(&scratch).unwrap();
        let name_dir = scratch.join("name");
        write_tail_name_dir(&name_dir);
        let format = JournalFormat::hadoop_3_5(7, "CID-tail-ha");
        let mut rpc_ports = Vec::new();
        for index in 0..2 {
            let edits = scratch.join(format!("jn{index}"));
            std::fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
            format_journal(rpc, &format);
            rpc_ports.push(rpc.port());
        }
        let blackhole = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let blackhole_port = blackhole.local_addr().unwrap().port();
        thread::spawn(move || {
            let mut held = Vec::new();
            for stream in blackhole.incoming().flatten() {
                held.push(stream);
            }
        });
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{blackhole_port}/ns1",
            rpc_ports[0], rpc_ports[1]
        );
        {
            let mut writer = crate::qwriter::QJournal::open(&uri, &format).unwrap();
            writer.fence().unwrap();
            writer.start_segment(1).unwrap();
            writer
                .journal(
                    1,
                    1,
                    &hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::Start, 1),
                )
                .unwrap();
            writer.finalize_segment(1, 1).unwrap();
        }
        crate::process::prepare_served(&name_dir, &[]).unwrap();
        set_ha_tail(HaTailSettings {
            period: Duration::from_millis(200),
            in_progress: false,
            select_timeout: Duration::from_secs(5),
            http_open: Duration::from_secs(5),
            http_read: Duration::from_secs(5),
            log_roll_period_ms: -1,
            roll_rpc_timeout: Duration::from_secs(2),
            roll_timeout: Duration::from_secs(2),
            roll_retries: 1,
            roll_targets: Vec::new(),
            ..HaTailSettings::default()
        });
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let serve_uri = uri.clone();
        let serve_format = format.clone();
        thread::spawn(move || {
            let stop = AtomicBool::new(false);
            serve_ha_qjournal(
                listener,
                serve_uri,
                serve_format,
                0,
                FailoverLease::held(),
                &stop,
            )
            .unwrap();
        });
        thread::sleep(Duration::from_millis(80));
        let started = std::time::Instant::now();
        let promote = spawn_ha_call(port, 1, "transitionToActive", active_request());
        let header = promote.join().unwrap();
        let elapsed = started.elapsed();
        record_promotion_duration("blackhole", elapsed);
        assert_rpc_ok(&header);
        assert!(
            elapsed < Duration::from_secs(45),
            "promotion with one blackholed journal took {elapsed:?}"
        );
        let mut client = ha_client(port);
        let active = call(&mut client, 2, "getServiceStatus", &[]);
        assert_eq!(active.state, HaServiceStateProto::Active as i32);
        set_ha_tail(HaTailSettings::default());
        let _ = std::fs::remove_dir_all(&scratch);
    }

    fn record_promotion_duration(label: &str, elapsed: Duration) {
        let path = std::env::temp_dir().join("hdfs-rs-promotion-durations.log");
        let line = format!("{label} {elapsed:?}\n");
        let _ = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .and_then(|mut file| std::io::Write::write_all(&mut file, line.as_bytes()));
        eprintln!("{label} {elapsed:?} stored in {}", path.display());
    }

    fn boot_qjournal_ha(tag: &str) -> (std::path::PathBuf, u16) {
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-ha-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&scratch);
        std::fs::create_dir_all(&scratch).unwrap();
        let name_dir = scratch.join("name");
        write_tail_name_dir(&name_dir);
        let format = JournalFormat::hadoop_3_5(7, "CID-tail-ha");
        let mut rpc_ports = Vec::new();
        for index in 0..3 {
            let edits = scratch.join(format!("jn{index}"));
            std::fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
            format_journal(rpc, &format);
            rpc_ports.push(rpc.port());
        }
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{}/ns1",
            rpc_ports[0], rpc_ports[1], rpc_ports[2]
        );
        {
            let mut writer = crate::qwriter::QJournal::open(&uri, &format).unwrap();
            writer.fence().unwrap();
            writer.start_segment(1).unwrap();
            writer
                .journal(
                    1,
                    1,
                    &hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::Start, 1),
                )
                .unwrap();
            writer.finalize_segment(1, 1).unwrap();
        }
        crate::process::prepare_served(&name_dir, &[]).unwrap();
        set_ha_tail(HaTailSettings {
            period: Duration::from_millis(200),
            in_progress: false,
            select_timeout: Duration::from_secs(5),
            http_open: Duration::from_secs(5),
            http_read: Duration::from_secs(5),
            log_roll_period_ms: -1,
            roll_rpc_timeout: Duration::from_secs(2),
            roll_timeout: Duration::from_secs(2),
            roll_retries: 1,
            roll_targets: Vec::new(),
            ..HaTailSettings::default()
        });
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            let stop = AtomicBool::new(false);
            serve_ha_qjournal(listener, uri, format, 0, FailoverLease::held(), &stop).unwrap();
        });
        thread::sleep(Duration::from_millis(80));
        (scratch, port)
    }

    #[test]
    fn a_qjournal_standby_transition_after_the_fence_waits_for_promotion() {
        let (scratch, port) = boot_qjournal_ha("qjournal-after-fence");
        let _guard = promote_test_guard(std::path::Path::new("__qjournal__"));
        PROMOTE_PAUSE_AFTER_FENCE.store(true, Ordering::SeqCst);
        let promote = spawn_ha_call(port, 1, "transitionToActive", active_request());
        wait_until_promotion_paused(true);
        let standby = spawn_ha_call(port, 2, "transitionToStandby", Vec::new());
        thread::sleep(Duration::from_millis(50));
        assert!(
            !standby.is_finished(),
            "qjournal transitionToStandby returned while promotion was paused after the fence"
        );
        assert!(!promote.is_finished());
        let mut client = ha_client(port);
        let _ = call(&mut client, 3, "monitorHealth", &[]);
        PROMOTE_PAUSE_AFTER_FENCE.store(false, Ordering::SeqCst);
        assert_rpc_ok(&promote.join().unwrap());
        assert_rpc_ok(&standby.join().unwrap());
        let status = call(&mut client, 4, "getServiceStatus", &[]);
        assert_eq!(status.state, HaServiceStateProto::Standby as i32);
        set_ha_tail(HaTailSettings::default());
        let _ = std::fs::remove_dir_all(&scratch);
    }

    /// Promotion after the standby has fallen thousands of transactions behind,
    /// with one of three journals not answering.
    #[test]
    fn promotion_thousands_behind_with_one_journal_down_is_bounded() {
        const EDITS: u64 = 2000;
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-ha-behind-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&scratch);
        std::fs::create_dir_all(&scratch).unwrap();
        let name_dir = scratch.join("name");
        write_tail_name_dir(&name_dir);
        let format = JournalFormat::hadoop_3_5(7, "CID-tail-ha");
        let mut rpc_ports = Vec::new();
        for index in 0..2 {
            let edits = scratch.join(format!("jn{index}"));
            std::fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
            format_journal(rpc, &format);
            rpc_ports.push(rpc.port());
        }
        let stopped = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let stopped_port = stopped.local_addr().unwrap().port();
        drop(stopped);
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{stopped_port}/ns1",
            rpc_ports[0], rpc_ports[1]
        );
        let mut writer =
            crate::qwriter::transition_to_active_qjournal(&uri, &format, 0, &FailoverLease::held())
                .unwrap();
        for index in 0..EDITS {
            writer
                .log_edit(3, &mkdir_edit(16_386 + index, &format!("/behind{index}")))
                .unwrap();
        }
        writer.finalize_open().unwrap();
        drop(writer);
        crate::process::prepare_served(&name_dir, &[]).unwrap();
        remember_served();
        set_ha_tail(HaTailSettings {
            period: Duration::from_millis(200),
            in_progress: false,
            select_timeout: Duration::from_secs(5),
            http_open: Duration::from_secs(5),
            http_read: Duration::from_secs(5),
            log_roll_period_ms: -1,
            roll_rpc_timeout: Duration::from_secs(2),
            roll_timeout: Duration::from_secs(2),
            roll_retries: 1,
            roll_targets: Vec::new(),
            ..HaTailSettings::default()
        });
        struct TailHold;
        impl Drop for TailHold {
            fn drop(&mut self) {
                TAIL_HOLD.store(false, Ordering::SeqCst);
            }
        }
        TAIL_HOLD.store(true, Ordering::SeqCst);
        let _tail_hold = TailHold;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let serve_uri = uri.clone();
        thread::spawn(move || {
            let stop = AtomicBool::new(false);
            serve_ha_qjournal(listener, serve_uri, format, 0, FailoverLease::held(), &stop)
                .unwrap();
        });
        let last = format!("/behind{}", EDITS - 1);
        thread::sleep(Duration::from_millis(80));
        assert!(
            !path_exists(port, &last),
            "standby had already applied {last} before promotion"
        );
        PROMOTE_START_TXID.store(u64::MAX, Ordering::SeqCst);
        let started = std::time::Instant::now();
        let promote = spawn_ha_call(port, 1, "transitionToActive", active_request());
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let behind = loop {
            let txid = PROMOTE_START_TXID.load(Ordering::SeqCst);
            if txid != u64::MAX {
                break txid;
            }
            if std::time::Instant::now() > deadline {
                panic!("promotion did not record its starting txid");
            }
            thread::sleep(Duration::from_millis(5));
        };
        assert!(
            behind < 100,
            "standby txid {behind} was not thousands behind when promotion began"
        );
        let header = promote.join().unwrap();
        let elapsed = started.elapsed();
        record_promotion_duration("thousands-behind-stopped-journal", elapsed);
        assert_rpc_ok(&header);
        // HealthMonitor uses ha.health.monitor.rpc.timeout, default 45s.
        // A promotion that blocks the node past that timeout fails the health check.
        assert!(
            elapsed < Duration::from_secs(45),
            "promotion thousands behind from txid {behind} took {elapsed:?}"
        );
        TAIL_HOLD.store(false, Ordering::SeqCst);
        let mut client = ha_client(port);
        let active = call(&mut client, 2, "getServiceStatus", &[]);
        assert_eq!(active.state, HaServiceStateProto::Active as i32);
        assert!(path_exists(port, &last), "promotion did not apply {last}");
        set_ha_tail(HaTailSettings::default());
        let _ = std::fs::remove_dir_all(&scratch);
    }

    /// `NamenodeProtocol.rollEditLog` must wrap `CheckpointSignatureProto` in
    /// `RollEditLogResponseProto` so a Java standby (`NamenodeProtocolTranslatorPB`)
    /// can decode the reply without throwing `InvalidProtocolBufferException`.
    #[test]
    fn roll_edit_log_wraps_checkpoint_signature_in_response_proto() {
        let (scratch, _dirs, port) = boot_local_ha("roll-edit-log-proto");
        let mut ha = ha_client(port);
        let active = rpc(&mut ha, 1, "transitionToActive", &active_request());
        assert_rpc_ok(&active);

        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let superuser = process_user();
        let mut nn = hdfs_datanode::RpcClient::handshake(
            stream,
            &superuser,
            [0; hdfs_datanode::CLIENT_ID_LEN],
            "org.apache.hadoop.hdfs.server.protocol.NamenodeProtocol",
            1,
        )
        .unwrap();
        let req =
            hdfs_proto::vendor::hadoop::hdfs::namenode::RollEditLogRequestProto {}.encode_to_vec();
        let body = nn.call("rollEditLog", &req).unwrap();
        let reply = hdfs_proto::vendor::hadoop::hdfs::namenode::RollEditLogResponseProto::decode(
            body.as_slice(),
        )
        .expect("Java standby decodes rollEditLog reply as RollEditLogResponseProto");
        assert_eq!(reply.signature.block_pool_id, "BP-7");
        assert_eq!(reply.signature.storage_info.cluster_id, "CID-test");
        assert_eq!(reply.signature.storage_info.namespce_id, 7);
        assert!(
            reply.signature.cur_segment_tx_id >= 2,
            "expected rolled segment txid >= 2, got {}",
            reply.signature.cur_segment_tx_id
        );
        let _ = std::fs::remove_dir_all(&scratch);
    }

    fn start_test_http() -> u16 {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = probe.local_addr().unwrap().port();
        drop(probe);
        let addr = format!("127.0.0.1:{port}");
        let service = Arc::new(RwLock::new(new_service(
            Vec::new(),
            String::new(),
            JournalFormat::hadoop_3_5(0, "CID-http"),
            0,
            FailoverLease::held(),
            None,
            DU_RESERVED_DEFAULT,
            SUPERGROUP,
        )));
        thread::spawn(move || serve_http(&addr, service));
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                return port;
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("namenode http did not listen on {port}");
    }

    fn http_get(port: u16, path: &str) -> String {
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        client
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .unwrap();
        let mut response = String::new();
        client
            .read_to_string(&mut response)
            .unwrap_or_else(|err| panic!("GET {path} did not finish: {err}"));
        response
    }

    #[test]
    fn idle_http_connection_does_not_delay_jmx() {
        let port = start_test_http();
        let _idle = TcpStream::connect(("127.0.0.1", port)).unwrap();
        thread::sleep(Duration::from_millis(50));
        let started = Instant::now();
        let response = http_get(port, "/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo");
        let elapsed = started.elapsed();
        assert!(
            response.contains("HTTP/1.1 200"),
            "jmx response was {response}"
        );
        assert!(response.contains("NameNodeInfo"), "jmx body was {response}");
        assert!(
            elapsed < Duration::from_secs(2),
            "idle connection delayed /jmx for {elapsed:?}"
        );
    }

    #[test]
    fn slow_http_headers_do_not_delay_jmx() {
        let port = start_test_http();
        let mut slow = TcpStream::connect(("127.0.0.1", port)).unwrap();
        slow.write_all(b"GET /jmx").unwrap();
        thread::sleep(Duration::from_millis(50));
        let started = Instant::now();
        let response = http_get(port, "/jmx?qry=Hadoop:service=NameNode,name=NameNodeStatus");
        let elapsed = started.elapsed();
        assert!(
            response.contains("HTTP/1.1 200"),
            "jmx response was {response}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "slow headers delayed /jmx for {elapsed:?}"
        );
        drop(slow);
    }

    fn delay_journal_proxy(target: std::net::SocketAddr, delay: Duration) -> u16 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            for incoming in listener.incoming().flatten() {
                thread::spawn(move || {
                    let Ok(mut upstream) = TcpStream::connect(target) else {
                        return;
                    };
                    let mut downstream = incoming;
                    let mut up = upstream.try_clone().unwrap();
                    let mut down = downstream.try_clone().unwrap();
                    thread::spawn(move || {
                        let mut buf = [0u8; 8192];
                        loop {
                            match down.read(&mut buf) {
                                Ok(0) | Err(_) => break,
                                Ok(n) => {
                                    thread::sleep(delay);
                                    if up.write_all(&buf[..n]).is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                    });
                    let mut buf = [0u8; 8192];
                    loop {
                        match upstream.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if downstream.write_all(&buf[..n]).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
        });
        port
    }

    fn boot_delayed_qjournal_ha(tag: &str, delay: Duration) -> (std::path::PathBuf, u16) {
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-ha-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&scratch);
        std::fs::create_dir_all(&scratch).unwrap();
        let name_dir = scratch.join("name");
        write_tail_name_dir(&name_dir);
        let format = JournalFormat::hadoop_3_5(7, "CID-tail-ha");
        let mut rpc_ports = Vec::new();
        for index in 0..3 {
            let edits = scratch.join(format!("jn{index}"));
            std::fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
            format_journal(rpc, &format);
            rpc_ports.push(delay_journal_proxy(rpc, delay));
        }
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{}/ns1",
            rpc_ports[0], rpc_ports[1], rpc_ports[2]
        );
        {
            let mut writer = crate::qwriter::QJournal::open(&uri, &format).unwrap();
            writer.fence().unwrap();
            writer.start_segment(1).unwrap();
            writer
                .journal(
                    1,
                    1,
                    &hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::Start, 1),
                )
                .unwrap();
            writer.finalize_segment(1, 1).unwrap();
        }
        crate::process::prepare_served(&name_dir, &[]).unwrap();
        set_ha_tail(HaTailSettings {
            period: Duration::from_millis(200),
            in_progress: false,
            select_timeout: Duration::from_secs(5),
            http_open: Duration::from_secs(5),
            http_read: Duration::from_secs(5),
            log_roll_period_ms: -1,
            roll_rpc_timeout: Duration::from_secs(2),
            roll_timeout: Duration::from_secs(2),
            roll_retries: 1,
            roll_targets: Vec::new(),
            ..HaTailSettings::default()
        });
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            let stop = AtomicBool::new(false);
            serve_ha_qjournal(listener, uri, format, 0, FailoverLease::held(), &stop).unwrap();
        });
        thread::sleep(Duration::from_millis(80));
        (scratch, port)
    }

    fn mkdir_body(path: &str) -> Vec<u8> {
        hdfs_proto::vendor::hadoop::hdfs::MkdirsRequestProto {
            src: path.into(),
            masked: hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto { perm: 0o755 },
            create_parent: true,
            unmasked: None,
        }
        .encode_to_vec()
    }

    /// `getFileInfo` / `getListing` finish while a delayed QJM sync is still
    /// in flight, because the namesystem lock is released before `logSync`.
    #[test]
    fn readonly_rpc_does_not_wait_for_an_inflight_qjm_sync() {
        let (scratch, port) =
            boot_delayed_qjournal_ha("read-during-sync", Duration::from_millis(80));
        let mut ha = ha_client(port);
        assert_rpc_ok(&rpc(&mut ha, 1, "transitionToActive", &active_request()));
        let mkdir = mkdir_body("/slow-dir");
        let writer = thread::spawn(move || client_rpc(port, 2, "mkdirs", &mkdir));
        thread::sleep(Duration::from_millis(30));
        let started = Instant::now();
        let info = client_rpc(
            port,
            3,
            "getFileInfo",
            &hdfs_proto::vendor::hadoop::hdfs::GetFileInfoRequestProto { src: "/".into() }
                .encode_to_vec(),
        );
        let listing = client_rpc(
            port,
            4,
            "getListing",
            &hdfs_proto::vendor::hadoop::hdfs::GetListingRequestProto {
                src: "/".into(),
                start_after: Vec::new(),
                need_location: false,
            }
            .encode_to_vec(),
        );
        let elapsed = started.elapsed();
        assert_rpc_ok(&info);
        assert_rpc_ok(&listing);
        assert!(
            elapsed < Duration::from_millis(200),
            "read-only RPCs waited {elapsed:?} behind a delayed journal sync"
        );
        assert_rpc_ok(&writer.join().unwrap());
        let _ = std::fs::remove_dir_all(&scratch);
    }

    /// Concurrent mkdirs share a journal flush, and a later roll / standby
    /// transition still finalizes a contiguous segment.
    #[test]
    fn concurrent_mkdirs_group_commit_and_roll_and_standby_stay_ordered() {
        let (scratch, port) = boot_qjournal_ha("group-commit-ha");
        let mut ha = ha_client(port);
        assert_rpc_ok(&rpc(&mut ha, 1, "transitionToActive", &active_request()));
        let mut joins = Vec::new();
        for index in 0..8 {
            let body = mkdir_body(&format!("/g{index}"));
            joins.push(thread::spawn(move || {
                client_rpc(port, 10 + index, "mkdirs", &body)
            }));
        }
        for join in joins {
            assert_rpc_ok(&join.join().unwrap());
        }
        for index in 0..8 {
            assert!(path_exists(port, &format!("/g{index}")));
        }
        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let superuser = process_user();
        let mut nn = hdfs_datanode::RpcClient::handshake(
            stream,
            &superuser,
            [0; hdfs_datanode::CLIENT_ID_LEN],
            "org.apache.hadoop.hdfs.server.protocol.NamenodeProtocol",
            1,
        )
        .unwrap();
        let req =
            hdfs_proto::vendor::hadoop::hdfs::namenode::RollEditLogRequestProto {}.encode_to_vec();
        let body = nn.call("rollEditLog", &req).unwrap();
        let reply = hdfs_proto::vendor::hadoop::hdfs::namenode::RollEditLogResponseProto::decode(
            body.as_slice(),
        )
        .unwrap();
        assert!(reply.signature.cur_segment_tx_id >= 2);
        let mut ha = ha_client(port);
        let standby = rpc(
            &mut ha,
            30,
            "transitionToStandby",
            &TransitionToStandbyRequestProto {
                req_info: HaStateChangeRequestInfoProto {
                    req_source: HaRequestSource::RequestByUser as i32,
                },
            }
            .encode_to_vec(),
        );
        assert_rpc_ok(&standby);
        let status = call(&mut ha_client(port), 31, "getServiceStatus", &[]);
        assert_eq!(status.state, HaServiceStateProto::Standby as i32);
        let _ = std::fs::remove_dir_all(&scratch);
    }

    fn write_client_frame(stream: &mut TcpStream, id: i32, method: &str, body: &[u8]) {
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
            declaring_class_protocol_name: "org.apache.hadoop.hdfs.protocol.ClientProtocol".into(),
            client_protocol_version: 1,
        }
        .encode_length_delimited(&mut frame)
        .unwrap();
        write_delimited(&mut frame, body);
        let len = u32::try_from(frame.len()).unwrap();
        stream.write_all(&len.to_be_bytes()).unwrap();
        stream.write_all(&frame).unwrap();
    }

    fn write_connection_context(stream: &mut TcpStream, user: &str) {
        let mut frame = Vec::new();
        RpcRequestHeaderProto {
            rpc_kind: None,
            rpc_op: None,
            call_id: -3,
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
        hdfs_proto::vendor::hadoop::common::IpcConnectionContextProto {
            user_info: Some(hdfs_proto::vendor::hadoop::common::UserInformationProto {
                effective_user: Some(user.into()),
                real_user: None,
            }),
            protocol: Some("org.apache.hadoop.hdfs.protocol.ClientProtocol".into()),
        }
        .encode_length_delimited(&mut frame)
        .unwrap();
        let len = u32::try_from(frame.len()).unwrap();
        stream.write_all(&len.to_be_bytes()).unwrap();
        stream.write_all(&frame).unwrap();
    }

    fn read_rpc_reply(stream: &mut TcpStream) -> (RpcResponseHeaderProto, Vec<u8>) {
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).unwrap();
        let n = u32::from_be_bytes(len_buf) as usize;
        let mut reply = vec![0u8; n];
        stream.read_exact(&mut reply).unwrap();
        let header = RpcResponseHeaderProto::decode_length_delimited(reply.as_slice()).unwrap();
        (header, split_body(&reply))
    }

    fn create_body(path: &str) -> Vec<u8> {
        hdfs_proto::vendor::hadoop::hdfs::CreateRequestProto {
            src: path.into(),
            masked: hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto { perm: 0o644 },
            client_name: "mux".into(),
            create_flag: 1,
            create_parent: true,
            replication: 1,
            block_size: 1024,
            crypto_protocol_version: Vec::new(),
            unmasked: None,
            ec_policy_name: None,
            storage_policy: None,
        }
        .encode_to_vec()
    }

    /// Sixteen creates and a `getFileInfo` share one TCP connection. The
    /// reader must dispatch them concurrently so `getFileInfo` is not stuck
    /// behind serialized `log_sync` calls, and group commit can batch.
    #[test]
    fn multiplexed_rpcs_on_one_connection_run_concurrently_and_group_commit() {
        let delay = Duration::from_millis(80);
        let (scratch, port) = boot_delayed_qjournal_ha("mux-rpc", delay);
        let mut ha = ha_client(port);
        assert_rpc_ok(&rpc(&mut ha, 1, "transitionToActive", &active_request()));

        let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(8)))
            .unwrap();
        stream.write_all(b"hrpc").unwrap();
        stream.write_all(&[9, 0, 0]).unwrap();
        send_context(&mut stream, &process_user());
        write_connection_context(&mut stream, "hdfs");

        let started = Instant::now();
        for index in 0..16 {
            write_client_frame(
                &mut stream,
                10 + index,
                "create",
                &create_body(&format!("/mux{index}")),
            );
        }
        write_client_frame(
            &mut stream,
            40,
            "getFileInfo",
            &hdfs_proto::vendor::hadoop::hdfs::GetFileInfoRequestProto { src: "/".into() }
                .encode_to_vec(),
        );
        stream.flush().unwrap();

        let mut seen = std::collections::BTreeMap::new();
        let mut info_at = None;
        for _ in 0..17 {
            let (header, _) = read_rpc_reply(&mut stream);
            assert_rpc_ok(&header);
            let call_id = i32::try_from(header.call_id).unwrap();
            seen.insert(call_id, started.elapsed());
            if call_id == 40 {
                info_at = Some(started.elapsed());
            }
        }
        let elapsed = started.elapsed();
        assert_eq!(seen.len(), 17, "{seen:?}");
        for index in 0..16 {
            assert!(seen.contains_key(&(10 + index)), "{seen:?}");
            assert!(path_exists(port, &format!("/mux{index}")));
        }
        let info_at = info_at.expect("getFileInfo reply");
        assert!(
            info_at < delay * 8,
            "getFileInfo waited {info_at:?} behind serialized creates on one connection"
        );
        assert!(
            elapsed < delay * 10,
            "16 multiplexed creates took {elapsed:?}; sequential log_sync would be about {:?}",
            delay * 16
        );
        let _ = std::fs::remove_dir_all(&scratch);
    }

    #[test]
    fn non_superuser_cannot_read_block_keys_or_extract_them_from_register() {
        let _policy = crate::block_tokens::lock_policy_tests();
        crate::block_tokens::install_policy(crate::block_tokens::TokenPolicy {
            tokens_enabled: true,
            encrypt: false,
            cipher: "AES-256-GCM".into(),
            key_update_interval_ms: 600_000,
            token_lifetime_ms: 600_000,
            identity: None,
        });
        let (scratch, _dirs, port) = boot_local_ha("block-key-auth");
        let mut ha = ha_client(port);
        assert_rpc_ok(&rpc(&mut ha, 1, "transitionToActive", &active_request()));

        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut alice = hdfs_datanode::RpcClient::handshake(
            stream,
            "alice",
            [4; hdfs_datanode::CLIENT_ID_LEN],
            "org.apache.hadoop.hdfs.server.protocol.NamenodeProtocol",
            1,
        )
        .unwrap();
        let denied = alice.call(
            "getBlockKeys",
            &hdfs_proto::vendor::hadoop::hdfs::namenode::GetBlockKeysRequestProto {}
                .encode_to_vec(),
        );
        assert!(denied.is_err(), "{denied:?}");
        let message = denied.unwrap_err().to_string();
        assert!(
            message.contains("AccessControlException") || message.contains("Superuser"),
            "{message}"
        );

        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut alice_dn = hdfs_datanode::RpcClient::handshake(
            stream,
            "alice",
            [5; hdfs_datanode::CLIENT_ID_LEN],
            "org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol",
            1,
        )
        .unwrap();
        let registered = alice_dn
            .call(
                "registerDatanode",
                &hdfs_proto::vendor::hadoop::hdfs::datanode::RegisterDatanodeRequestProto {
                    registration:
                        hdfs_proto::vendor::hadoop::hdfs::datanode::DatanodeRegistrationProto {
                            datanode_id: hdfs_proto::vendor::hadoop::hdfs::DatanodeIdProto {
                                ip_addr: "127.0.0.1".into(),
                                host_name: "alice-dn".into(),
                                datanode_uuid: "dn-alice".into(),
                                xfer_port: 9866,
                                info_port: 9864,
                                ipc_port: 9867,
                                info_secure_port: Some(0),
                            },
                            storage_info: hdfs_proto::vendor::hadoop::hdfs::StorageInfoProto {
                                layout_version: 0,
                                namespce_id: 0,
                                cluster_id: String::new(),
                                c_time: 0,
                            },
                            keys: crate::block_tokens::disabled_exported_keys(),
                            software_version: "3.5.0".into(),
                        },
                }
                .encode_to_vec(),
            )
            .unwrap();
        let response =
            hdfs_proto::vendor::hadoop::hdfs::datanode::RegisterDatanodeResponseProto::decode(
                registered.as_slice(),
            )
            .unwrap();
        assert!(!response.registration.keys.is_block_token_enabled);
        assert!(response
            .registration
            .keys
            .current_key
            .key_bytes
            .as_ref()
            .is_none_or(Vec::is_empty));
        crate::block_tokens::install_policy(crate::block_tokens::TokenPolicy::default());
        let _ = std::fs::remove_dir_all(&scratch);
    }

    fn heartbeat_request(uuid: &str) -> Vec<u8> {
        hdfs_proto::vendor::hadoop::hdfs::datanode::HeartbeatRequestProto {
            registration: hdfs_proto::vendor::hadoop::hdfs::datanode::DatanodeRegistrationProto {
                datanode_id: hdfs_proto::vendor::hadoop::hdfs::DatanodeIdProto {
                    ip_addr: "127.0.0.1".into(),
                    host_name: "localhost".into(),
                    datanode_uuid: uuid.into(),
                    xfer_port: 9866,
                    info_port: 9864,
                    ipc_port: 9867,
                    info_secure_port: Some(0),
                },
                storage_info: hdfs_proto::vendor::hadoop::hdfs::StorageInfoProto {
                    layout_version: 0,
                    namespce_id: 0,
                    cluster_id: String::new(),
                    c_time: 0,
                },
                keys: crate::block_tokens::disabled_exported_keys(),
                software_version: "3.5.0".into(),
            },
            reports: Vec::new(),
            xmits_in_progress: Some(0),
            xceiver_count: Some(0),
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

    fn heartbeat_has_secret_keys(
        response: &hdfs_proto::vendor::hadoop::hdfs::datanode::HeartbeatResponseProto,
    ) -> bool {
        response.cmds.iter().any(|cmd| {
            cmd.cmd_type
                == hdfs_proto::vendor::hadoop::hdfs::datanode::datanode_command_proto::Type::KeyUpdateCommand
                    as i32
                && cmd.key_update_cmd.as_ref().is_some_and(|update| {
                    update.keys.is_block_token_enabled
                        && update
                            .keys
                            .current_key
                            .key_bytes
                            .as_ref()
                            .is_some_and(|bytes| bytes.len() >= 64)
                })
        })
    }

    #[test]
    fn unauthorized_heartbeat_does_not_receive_secret_block_keys() {
        let _policy = crate::block_tokens::lock_policy_tests();
        crate::block_tokens::install_policy(crate::block_tokens::TokenPolicy {
            tokens_enabled: true,
            encrypt: false,
            cipher: "AES-256-GCM".into(),
            key_update_interval_ms: 600_000,
            token_lifetime_ms: 600_000,
            identity: None,
        });
        let (scratch, _dirs, port) = boot_local_ha("heartbeat-key-auth");
        let mut ha = ha_client(port);
        assert_rpc_ok(&rpc(&mut ha, 1, "transitionToActive", &active_request()));

        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut alice = hdfs_datanode::RpcClient::handshake(
            stream,
            "alice",
            [6; hdfs_datanode::CLIENT_ID_LEN],
            "org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol",
            1,
        )
        .unwrap();
        let denied = alice
            .call("sendHeartbeat", &heartbeat_request("dn-alice-hb"))
            .unwrap();
        let denied = hdfs_proto::vendor::hadoop::hdfs::datanode::HeartbeatResponseProto::decode(
            denied.as_slice(),
        )
        .unwrap();
        assert!(
            !heartbeat_has_secret_keys(&denied),
            "unauthorized heartbeat leaked block keys: {denied:?}"
        );
        assert!(
            denied.cmds.iter().all(|cmd| {
                cmd.cmd_type
                    != hdfs_proto::vendor::hadoop::hdfs::datanode::datanode_command_proto::Type::KeyUpdateCommand
                        as i32
            }),
            "unauthorized heartbeat still carried KeyUpdateCommand: {denied:?}"
        );

        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut admin = hdfs_datanode::RpcClient::handshake(
            stream,
            &process_user(),
            [7; hdfs_datanode::CLIENT_ID_LEN],
            "org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol",
            1,
        )
        .unwrap();
        let allowed = admin
            .call("sendHeartbeat", &heartbeat_request("dn-admin-hb"))
            .unwrap();
        let allowed = hdfs_proto::vendor::hadoop::hdfs::datanode::HeartbeatResponseProto::decode(
            allowed.as_slice(),
        )
        .unwrap();
        assert!(
            heartbeat_has_secret_keys(&allowed),
            "authorized heartbeat omitted block keys: {allowed:?}"
        );
        crate::block_tokens::install_policy(crate::block_tokens::TokenPolicy::default());
        let _ = std::fs::remove_dir_all(&scratch);
    }

    fn heartbeat_response_with_keys() -> Vec<u8> {
        hdfs_proto::vendor::hadoop::hdfs::datanode::HeartbeatResponseProto {
            cmds: vec![hdfs_proto::vendor::hadoop::hdfs::datanode::DatanodeCommandProto {
                cmd_type: hdfs_proto::vendor::hadoop::hdfs::datanode::datanode_command_proto::Type::KeyUpdateCommand
                    as i32,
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
            }],
            ha_status: hdfs_proto::vendor::hadoop::hdfs::NnhaStatusHeartbeatProto {
                state: 0,
                txid: 1,
            },
            rolling_upgrade_status: None,
            rolling_upgrade_status_v2: None,
            full_block_report_lease_id: Some(0),
            is_slownode: Some(false),
        }
        .encode_to_vec()
    }

    #[test]
    fn heartbeat_key_export_follows_register_datanode_authorization() {
        let _policy = crate::block_tokens::lock_policy_tests();
        crate::block_tokens::install_policy(crate::block_tokens::TokenPolicy {
            tokens_enabled: true,
            encrypt: false,
            cipher: "AES-256-GCM".into(),
            key_update_interval_ms: 600_000,
            token_lifetime_ms: 600_000,
            identity: None,
        });
        let request = heartbeat_request("dn-auth-matrix");
        let response = heartbeat_response_with_keys();
        let mut process = crate::process::NameNodeProcess::new();

        let denied = redact_heartbeat_keys(
            &request,
            response.clone(),
            Some("alice"),
            "supergroup",
            false,
            &process,
        )
        .unwrap();
        let denied = hdfs_proto::vendor::hadoop::hdfs::datanode::HeartbeatResponseProto::decode(
            denied.as_slice(),
        )
        .unwrap();
        assert!(!heartbeat_has_secret_keys(&denied));

        let allowed_super = redact_heartbeat_keys(
            &request,
            response.clone(),
            Some(&process_user()),
            "supergroup",
            false,
            &process,
        )
        .unwrap();
        let allowed_super =
            hdfs_proto::vendor::hadoop::hdfs::datanode::HeartbeatResponseProto::decode(
                allowed_super.as_slice(),
            )
            .unwrap();
        assert!(heartbeat_has_secret_keys(&allowed_super));

        let include = std::env::temp_dir().join(format!(
            "hdfs-hb-hosts-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::write(&include, "127.0.0.1\nlocalhost\n").unwrap();
        process.set_include_file(include.clone());
        let allowed_dn = redact_heartbeat_keys(
            &request,
            response.clone(),
            Some("alice"),
            "supergroup",
            false,
            &process,
        )
        .unwrap();
        let allowed_dn =
            hdfs_proto::vendor::hadoop::hdfs::datanode::HeartbeatResponseProto::decode(
                allowed_dn.as_slice(),
            )
            .unwrap();
        assert!(
            heartbeat_has_secret_keys(&allowed_dn),
            "allowlisted DataNode omitted block keys: {allowed_dn:?}"
        );

        assert!(may_export_block_keys_for(
            true,
            Some("alice"),
            "supergroup",
            true,
            false
        ));
        assert!(!may_export_block_keys_for(
            true,
            Some(&process_user()),
            "supergroup",
            false,
            true
        ));

        crate::block_tokens::install_policy(crate::block_tokens::TokenPolicy::default());
        let _ = std::fs::remove_file(&include);
    }

    fn proc_fd_count() -> usize {
        std::fs::read_dir("/proc/self/fd")
            .map(|entries| entries.count())
            .unwrap_or(0)
    }

    fn proc_close_wait_count(port: Option<u16>) -> usize {
        let mut inodes = std::collections::HashSet::new();
        let port_hex = port.map(|value| format!("{value:04X}"));
        for table in ["/proc/net/tcp", "/proc/net/tcp6"] {
            let Ok(text) = std::fs::read_to_string(table) else {
                continue;
            };
            for line in text.lines().skip(1) {
                let cols: Vec<&str> = line.split_whitespace().collect();
                if cols.len() > 9 && cols[3] == "08" {
                    if let Some(want) = port_hex.as_deref() {
                        let local_port = cols[1].rsplit(':').next().unwrap_or("");
                        if !local_port.eq_ignore_ascii_case(want) {
                            continue;
                        }
                    }
                    inodes.insert(cols[9].to_string());
                }
            }
        }
        let Ok(fds) = std::fs::read_dir("/proc/self/fd") else {
            return 0;
        };
        fds.flatten()
            .filter(|entry| {
                std::fs::read_link(entry.path())
                    .ok()
                    .and_then(|target| {
                        let text = target.to_string_lossy();
                        let inode = text.strip_prefix("socket:[")?.strip_suffix(']')?;
                        Some(inodes.contains(inode))
                    })
                    .unwrap_or(false)
            })
            .count()
    }

    fn http_get_stall(port: u16, path: &str) -> String {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        stream.write_all(req.as_bytes()).unwrap();
        let mut body = String::new();
        stream.read_to_string(&mut body).unwrap();
        body
    }

    #[test]
    fn rpc_accept_errors_that_are_transient_are_not_fatal() {
        assert_eq!(
            accept_error_action(&std::io::Error::from(std::io::ErrorKind::WouldBlock)),
            AcceptErrorAction::WouldBlock
        );
        assert_eq!(
            accept_error_action(&std::io::Error::from_raw_os_error(24)),
            AcceptErrorAction::Retry { backoff: true },
            "EMFILE"
        );
        assert_eq!(
            accept_error_action(&std::io::Error::from_raw_os_error(23)),
            AcceptErrorAction::Retry { backoff: true },
            "ENFILE"
        );
        assert_eq!(
            accept_error_action(&std::io::Error::from_raw_os_error(103)),
            AcceptErrorAction::Retry { backoff: false },
            "ECONNABORTED"
        );
        assert_eq!(
            accept_error_action(&std::io::Error::from_raw_os_error(4)),
            AcceptErrorAction::Retry { backoff: false },
            "EINTR"
        );
        assert_eq!(
            accept_error_action(&std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
            AcceptErrorAction::Retry { backoff: false }
        );
        assert_eq!(
            accept_error_action(&std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
            AcceptErrorAction::Fatal
        );
    }

    #[test]
    fn finished_hrpc_connections_release_cloned_fds() {
        let (scratch, _dirs, port) = boot_local_ha("fd-leak");
        thread::sleep(Duration::from_millis(50));
        let baseline_fds = proc_fd_count();
        let baseline_close_wait = proc_close_wait_count(Some(port));
        for id in 0..220 {
            let mut client = ha_client(port);
            let _ = call(&mut client, id, "getServiceStatus", &[]);
            drop(client);
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline && live_rpc_count_for_test(port) != 0 {
            thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(
            live_rpc_count_for_test(port),
            0,
            "LiveRpcConnections still tracks finished sockets"
        );
        // Other tests share this process, so the raw fd count can rise. A
        // leaked accept clone stays in CLOSE_WAIT, which is the live failure.
        let after_fds = proc_fd_count();
        let after_close_wait = proc_close_wait_count(Some(port));
        assert!(
            after_close_wait <= baseline_close_wait + 4,
            "CLOSE_WAIT leak: baseline {baseline_close_wait} after {after_close_wait}"
        );
        assert!(
            after_fds < baseline_fds + 180,
            "fd count grew like a CLOSE_WAIT leak: baseline {baseline_fds} after {after_fds}"
        );
        let _ = std::fs::remove_dir_all(&scratch);
    }

    #[test]
    fn health_and_jmx_answer_while_journal_drain_or_finalize_is_slow() {
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-ha-stall-{}-{}",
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
        let http_probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let http_port = http_probe.local_addr().unwrap().port();
        drop(http_probe);
        let previous_http = HTTP_ADDR
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone();
        set_http_address(&format!("127.0.0.1:{http_port}"));
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let serve_dirs = dirs.clone();
        thread::spawn(move || {
            let stop = AtomicBool::new(false);
            let _ = serve_ha(
                listener,
                serve_dirs,
                "ns1".into(),
                JournalFormat::hadoop_3_5(7, "CID-test"),
                0,
                FailoverLease::held(),
                &stop,
            );
        });
        let deadline = Instant::now() + Duration::from_secs(3);
        while Instant::now() < deadline {
            if TcpStream::connect(("127.0.0.1", port)).is_ok()
                && TcpStream::connect(("127.0.0.1", http_port)).is_ok()
            {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
        set_http_address(&previous_http);
        let mut client = ha_client(port);
        let _ = call(&mut client, 1, "transitionToActive", &active_request());
        crate::active::JOURNAL_IO_DELAY_MS.store(1200, Ordering::SeqCst);
        let roll = thread::spawn(move || {
            client_rpc(
                port,
                2,
                "rollEdits",
                &RollEditsRequestProto {}.encode_to_vec(),
            )
        });
        thread::sleep(Duration::from_millis(150));
        let started = Instant::now();
        let mut health = ha_client(port);
        let health_header = rpc(&mut health, 3, "monitorHealth", &[]);
        let health_ms = started.elapsed();
        assert!(
            health_header.exception_class_name.is_none(),
            "{health_header:?}"
        );
        assert!(
            health_ms < Duration::from_secs(1),
            "monitorHealth waited {health_ms:?} during drain"
        );
        let started = Instant::now();
        let status = call(&mut health, 4, "getServiceStatus", &[]);
        let status_ms = started.elapsed();
        assert_eq!(status.state, HaServiceStateProto::Active as i32);
        assert!(
            status_ms < Duration::from_secs(1),
            "getServiceStatus waited {status_ms:?} during drain"
        );
        let started = Instant::now();
        let jmx = http_get_stall(http_port, "/jmx");
        let jmx_ms = started.elapsed();
        assert!(jmx.contains("Hadoop:service=NameNode"), "{jmx}");
        assert!(
            jmx_ms < Duration::from_secs(1),
            "/jmx waited {jmx_ms:?} during drain"
        );
        let rolled = roll.join().unwrap();
        assert!(rolled.exception_class_name.is_none(), "{rolled:?}");

        let demote = spawn_ha_call(port, 5, "transitionToStandby", Vec::new());
        thread::sleep(Duration::from_millis(150));
        let started = Instant::now();
        let mut health = ha_client(port);
        let health_header = rpc(&mut health, 6, "monitorHealth", &[]);
        let health_ms = started.elapsed();
        assert!(
            health_header.exception_class_name.is_none(),
            "{health_header:?}"
        );
        assert!(
            health_ms < Duration::from_secs(1),
            "monitorHealth waited {health_ms:?} during finalize_open"
        );
        let started = Instant::now();
        let _ = call(&mut health, 7, "getServiceStatus", &[]);
        let status_ms = started.elapsed();
        assert!(
            status_ms < Duration::from_secs(1),
            "getServiceStatus waited {status_ms:?} during finalize_open"
        );
        let started = Instant::now();
        let jmx = http_get_stall(http_port, "/jmx");
        let jmx_ms = started.elapsed();
        assert!(jmx.contains("\"beans\""), "{jmx}");
        assert!(
            jmx_ms < Duration::from_secs(1),
            "/jmx waited {jmx_ms:?} during finalize_open"
        );
        let demoted = demote.join().unwrap();
        assert!(demoted.exception_class_name.is_none(), "{demoted:?}");
        crate::active::JOURNAL_IO_DELAY_MS.store(0, Ordering::SeqCst);
        let _ = std::fs::remove_dir_all(&scratch);
    }

    #[test]
    fn rpc_create_and_mkdirs_record_caller_owner_and_persist_in_edit_log() {
        let (scratch, dirs, port) = boot_local_ha("rpc-owner");
        let mut admin = ha_client(port);
        let _ = call(&mut admin, 1, "transitionToActive", &active_request());

        // Superuser creates /work owned by alice (mode 0755)
        let mk_work = hdfs_proto::vendor::hadoop::hdfs::MkdirsRequestProto {
            src: "/work".into(),
            masked: hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto { perm: 0o755 },
            create_parent: true,
            unmasked: None,
        };
        let _ = call(&mut admin, 2, "mkdirs", &mk_work.encode_to_vec());
        let chown = hdfs_proto::vendor::hadoop::hdfs::SetOwnerRequestProto {
            src: "/work".into(),
            username: Some("alice-non-superuser".into()),
            groupname: Some("team-group".into()),
        };
        let _ = call(&mut admin, 3, "setOwner", &chown.encode_to_vec());

        // Non-superuser connects as alice-non-superuser, creates a dir and a file
        let mut alice = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let _ = alice.set_read_timeout(Some(Duration::from_secs(5)));
        let mut hello = Vec::new();
        hello.extend_from_slice(b"hrpc");
        hello.push(9);
        hello.push(0);
        hello.push(0);
        let mut ctx_frame = Vec::new();
        RpcRequestHeaderProto {
            rpc_kind: Some(2),
            rpc_op: Some(0),
            call_id: -3,
            client_id: b"alice-client".to_vec(),
            retry_count: Some(-1),
            trace_info: None,
            caller_context: None,
            state_id: None,
            router_federated_state: None,
            authorization_header: None,
        }
        .encode_length_delimited(&mut ctx_frame)
        .unwrap();
        hdfs_proto::vendor::hadoop::common::IpcConnectionContextProto {
            user_info: Some(hdfs_proto::vendor::hadoop::common::UserInformationProto {
                effective_user: Some("alice-non-superuser".into()),
                real_user: None,
            }),
            protocol: Some("org.apache.hadoop.hdfs.protocol.ClientProtocol".into()),
        }
        .encode_length_delimited(&mut ctx_frame)
        .unwrap();
        hello.extend_from_slice(&(ctx_frame.len() as u32).to_be_bytes());
        hello.extend_from_slice(&ctx_frame);
        alice.write_all(&hello).unwrap();
        alice.flush().unwrap();

        let mk_sub = hdfs_proto::vendor::hadoop::hdfs::MkdirsRequestProto {
            src: "/work/sub".into(),
            masked: hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto { perm: 0o755 },
            create_parent: false,
            unmasked: None,
        };
        let _ = call(&mut alice, 1, "mkdirs", &mk_sub.encode_to_vec());

        let create_req = hdfs_proto::vendor::hadoop::hdfs::CreateRequestProto {
            src: "/work/sub/file.txt".into(),
            masked: hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto { perm: 0o644 },
            client_name: "DFSClient_alice".into(),
            create_flag: 1,
            create_parent: false,
            replication: 1,
            block_size: 134_217_728,
            crypto_protocol_version: Vec::new(),
            unmasked: None,
            ec_policy_name: None,
            storage_policy: None,
        };
        let _ = call(&mut alice, 2, "create", &create_req.encode_to_vec());

        let complete_req = hdfs_proto::vendor::hadoop::hdfs::CompleteRequestProto {
            src: "/work/sub/file.txt".into(),
            client_name: "DFSClient_alice".into(),
            last: None,
            file_id: None,
        };
        let _ = call(&mut alice, 3, "complete", &complete_req.encode_to_vec());

        // Non-superuser still has write access to overwrite the file it just created!
        let overwrite_req = hdfs_proto::vendor::hadoop::hdfs::CreateRequestProto {
            src: "/work/sub/file.txt".into(),
            masked: hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto { perm: 0o644 },
            client_name: "DFSClient_alice2".into(),
            create_flag: 3, // CREATE | OVERWRITE
            create_parent: false,
            replication: 1,
            block_size: 134_217_728,
            crypto_protocol_version: Vec::new(),
            unmasked: None,
            ec_policy_name: None,
            storage_policy: None,
        };
        let _ = call(&mut alice, 4, "create", &overwrite_req.encode_to_vec());
        let complete2 = hdfs_proto::vendor::hadoop::hdfs::CompleteRequestProto {
            src: "/work/sub/file.txt".into(),
            client_name: "DFSClient_alice2".into(),
            last: None,
            file_id: None,
        };
        let _ = call(&mut alice, 5, "complete", &complete2.encode_to_vec());

        // Finalize segment via rollEdits, then replay persisted journal edits into a fresh NameNodeProcess
        let _ = call(&mut admin, 4, "rollEdits", &[]);
        let mut replayed = crate::process::NameNodeProcess::new();
        let readable = readable_journals(&dirs, "ns1");
        let _ = replayed.catch_up_until(&readable, None, 1).unwrap();
        let sub_id = replayed
            .namespace()
            .lookup("/work/sub")
            .unwrap()
            .expect("/work/sub");
        let sub_node = replayed.namespace().node(sub_id).unwrap();
        assert_eq!(sub_node.user, "alice-non-superuser");
        assert_eq!(sub_node.group, "team-group");
        let file_id = replayed
            .namespace()
            .lookup("/work/sub/file.txt")
            .unwrap()
            .expect("/work/sub/file.txt");
        let file_node = replayed.namespace().node(file_id).unwrap();
        assert_eq!(file_node.user, "alice-non-superuser");
        assert_eq!(file_node.group, "team-group");
        let _ = std::fs::remove_dir_all(&scratch);
    }

    #[test]
    fn keep_alive_disabled_for_duplicate_content_length() {
        assert!(request_wants_keep_alive(
            "GET /webhdfs/v1/?op=LISTSTATUS HTTP/1.1\r\nHost: nn"
        ));
        assert!(!request_wants_keep_alive(
            "GET /webhdfs/v1/?op=LISTSTATUS HTTP/1.1\r\nContent-Length: 0\r\nContent-Length: 50"
        ));
        assert!(!request_wants_keep_alive(
            "PUT /webhdfs/v1/x?op=CREATE HTTP/1.1\r\nTransfer-Encoding: chunked"
        ));
    }

    /// Serializes tests that flip the process-wide published-standby flag.
    static PUBLISHED_PATH_TEST: Mutex<()> = Mutex::new(());

    #[test]
    fn review2_pqe_admin_sees_all_snapshottable_dirs_on_published_standby_path() {
        let _serial = PUBLISHED_PATH_TEST
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let dir = std::env::temp_dir().join(format!(
            "hdfs-nn-review2-standby-path-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let service = test_active_service(&dir);
        {
            let guard = service.read().unwrap();
            let mut nn = guard.namesystem();
            nn.mkdirs("/snap_a", 0o755).unwrap();
            nn.set_owner("/snap_a", Some("alice"), Some("staff"))
                .unwrap();
            nn.allow_snapshot("/snap_a").unwrap();
            nn.mkdirs("/snap_b", 0o755).unwrap();
            nn.set_owner("/snap_b", Some("bob"), Some("staff")).unwrap();
            nn.allow_snapshot("/snap_b").unwrap();
        }
        let body = hdfs_proto::vendor::hadoop::hdfs::GetSnapshottableDirListingRequestProto {}
            .encode_to_vec();
        let admin = hdfs_pqe::PeerBinding::new(
            "carol",
            hdfs_pqe::TrustDomain::Client,
            [hdfs_pqe::PeerRole::Admin],
        )
        .unwrap();
        let user = hdfs_pqe::PeerBinding::new(
            "alice",
            hdfs_pqe::TrustDomain::Client,
            [hdfs_pqe::PeerRole::Client],
        )
        .unwrap();
        let count = |binding: &hdfs_pqe::PeerBinding| {
            let bytes = dispatch(
                "getSnapshottableDirListing",
                &body,
                &service,
                None,
                &promoting_flag(&service),
                None,
                Some(binding),
            )
            .unwrap();
            hdfs_proto::vendor::hadoop::hdfs::GetSnapshottableDirListingResponseProto::decode(
                bytes.as_slice(),
            )
            .unwrap()
            .snapshottable_dir_list
            .unwrap()
            .snapshottable_dir_listing
            .len()
        };
        let was_pending = crate::process::published_pending();
        crate::process::set_published_pending_for_test(true);
        let admin_seen = count(&admin);
        let user_seen = count(&user);
        crate::process::set_published_pending_for_test(was_pending);
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(
            admin_seen, 2,
            "PQE Admin must see every snapshottable directory"
        );
        assert_eq!(
            user_seen, 1,
            "a non-admin PQE user sees only directories it owns"
        );
    }
    #[test]
    fn align_observer_request_enforces_state_id_defers_and_rejects_excessive_lag() {
        let proc = Arc::new(RwLock::new(crate::process::NameNodeProcess::new()));
        {
            let mut g = proc.write().unwrap();
            g.become_observer();
        }
        let notify = Arc::new((Mutex::new(0u64), Condvar::new()));
        let halt = Arc::new(AtomicBool::new(false));

        // 1. Missing stateId on Observer throws StandbyException.
        let missing = align_observer_request(&proc, None, &notify, &halt)
            .expect_err("missing stateId must fail on observer");
        assert!(
            matches!(&missing, HdfsError::Remote { class, .. } if class == "org.apache.hadoop.ipc.StandbyException"),
            "{missing}"
        );

        // 2. stateId <= server txid (0) succeeds immediately.
        align_observer_request(&proc, Some(0), &notify, &halt).unwrap();

        // 3. Excessive lag (> MAX_OBSERVER_LAG_TXIDS) throws RetriableException immediately.
        let far = align_observer_request(&proc, Some(MAX_OBSERVER_LAG_TXIDS + 100), &notify, &halt)
            .expect_err("excessive lag must fail with RetriableException");
        assert!(
            matches!(&far, HdfsError::Remote { class, .. } if class == "org.apache.hadoop.ipc.RetriableException"),
            "{far}"
        );

        // 4. Deferral: client asks for stateId = 5 while server txid = 0; background thread advances txid -> succeeds!
        let proc_bg = Arc::clone(&proc);
        let notify_bg = Arc::clone(&notify);
        let t = thread::spawn(move || {
            thread::sleep(Duration::from_millis(80));
            {
                let mut g = proc_bg.write().unwrap();
                g.advance_txid_for_test(5);
            }
            let (lock, cvar) = &*notify_bg;
            *lock.lock().unwrap() = 5;
            cvar.notify_all();
        });
        let started = Instant::now();
        align_observer_request(&proc, Some(5), &notify, &halt).unwrap();
        assert!(
            started.elapsed() >= Duration::from_millis(50),
            "should have waited for txid to advance"
        );
        t.join().unwrap();
    }
}
