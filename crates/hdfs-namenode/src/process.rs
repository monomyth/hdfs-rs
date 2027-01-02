//! NameNode process state for the client and DataNode protocols.
//!
//! The process starts in standby. A client write or read throws
//! `StandbyException`. A block report whose generation stamp is ahead of
//! the edits is queued (`BlockManager.shouldPostponeBlocksFromFuture`) and
//! drained when the edits catch up or the process becomes active. Active
//! writes are applied here and the caller journals the returned edit bodies.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Instant;

use hdfs_proto::HdfsError;

use crate::client::ClientNamesystem;
use crate::namespace::{BlockMeta, Namespace};

const OP_ADD: u8 = 0;
const OP_MKDIR: u8 = 3;
const OP_DELETE: u8 = 2;
const OP_SET_REPLICATION: u8 = 4;
const OP_SET_PERMISSIONS: u8 = 7;
const OP_SET_OWNER: u8 = 8;
const OP_TIMES: u8 = 13;
const OP_CREATE_SNAPSHOT: u8 = 26;
const OP_DELETE_SNAPSHOT: u8 = 27;
const OP_RENAME_SNAPSHOT: u8 = 28;
const OP_ALLOW_SNAPSHOT: u8 = 29;
const OP_DISALLOW_SNAPSHOT: u8 = 30;
const OP_SET_ACL: u8 = 40;
const OP_SET_XATTR: u8 = 43;
const OP_REMOVE_XATTR: u8 = 44;
const OP_RENAME_OLD: u8 = 1;
const OP_RENAME: u8 = 15;
const OP_CONCAT_DELETE: u8 = 16;
const OP_CLOSE: u8 = 9;
const OP_REASSIGN_LEASE: u8 = 22;
const OP_UPDATE_BLOCKS: u8 = 25;
const OP_SET_GENSTAMP_V2: u8 = 31;
const OP_ALLOCATE_BLOCK_ID: u8 = 32;
const OP_ADD_BLOCK: u8 = 33;
const OP_TRUNCATE: u8 = 46;
const OP_APPEND: u8 = 47;
const OP_SET_QUOTA: u8 = 14;
const OP_SYMLINK: u8 = 17;
const OP_SET_STORAGE_POLICY: u8 = 45;
const OP_SET_QUOTA_BY_STORAGETYPE: u8 = 48;
const OP_ADD_ERASURE_CODING_POLICY: u8 = 49;
const OP_ENABLE_ERASURE_CODING_POLICY: u8 = 50;
const OP_DISABLE_ERASURE_CODING_POLICY: u8 = 51;
const OP_REMOVE_ERASURE_CODING_POLICY: u8 = 52;

/// Hadoop 3.5.0 `RpcConstants.INVALID_CALL_ID`. `FSEditLogOp.hasRpcIds()` is
/// false when the call id is this value, so `FSEditLogLoader` does not put the
/// edit in the retry cache. A parsed empty client id is a new `byte[0]`, not
/// `RpcConstants.DUMMY_CLIENT_ID`, and `RetryCache.CacheEntry` rejects any
/// client id whose length is not 16.
const INVALID_CALL_ID: i32 = -2;

/// One edit the active writer must sync before the RPC returns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotDirJmx {
    pub path: String,
    pub snapshot_number: usize,
    pub snapshot_quota: u32,
    pub modification_time: u64,
    pub permission: String,
    pub owner: String,
    pub group: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotItemJmx {
    pub snapshot_id: u32,
    pub snapshot_directory: String,
    pub modification_time: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingEdit {
    pub code: u8,
    pub body: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcessRole {
    Standby,
    Active,
    Observer,
}

struct QueuedReport {
    uuid: String,
    storage: String,
    block: u64,
    bytes: u64,
    stamp: u64,
}

/// Client, DataNode, and journal state for one NameNode process.
pub struct NameNodeProcess {
    role: ProcessRole,
    pub(crate) ns: ClientNamesystem,
    pending: Vec<QueuedReport>,
    /// Next txid the in-process journal will assign. The RPC server uses
    /// the writer's txid instead and calls [`Self::note_txid`].
    next_txid: u64,
    segment_open: bool,
    lease_monitor: bool,
    last_txid: u64,
    block_pool: String,
    name_dir: Option<PathBuf>,
    nodes: BTreeMap<String, NodeAddr>,
    checkpoint_txid: u64,
    /// Wall time of the stored fsimage. Zero means there is no image.
    checkpoint_ms: u64,
    /// Wall clock when this process object was created.
    started_ms: u64,
    /// Wall clock of the last HA role change. Zero means none yet.
    last_ha_ms: u64,
    upload_txid: Option<u64>,
    identity: crate::standby::ServedIdentity,
    exclude_file: Option<PathBuf>,
    topology: crate::topology::TopologyResolver,
    include_file: Option<PathBuf>,
    /// `dfs.namenode.hosts.provider.classname`: forces JSON combined hosts parsing when set to `CombinedHostFileManager`.
    hosts_provider: Option<String>,
    includes: crate::hosts::LoadedHosts,
    /// `dfs.hosts` is set and the file could not be read. Fail closed.
    include_unreadable: bool,
    /// Dynamic reconfiguration status (`ReconfigurationProtocol`).
    reconfig_start_ms: i64,
    reconfig_end_ms: Option<i64>,
    reconfig_changes: Vec<(String, String, Option<String>, Option<String>)>,
    /// Runtime refresh counters (`RefreshAuthorizationPolicyProtocol`,
    /// `RefreshUserMappingsProtocol`, `RefreshCallQueueProtocol`,
    /// `GenericRefreshProtocol`).
    service_acl_refreshes: u64,
    user_to_groups_refreshes: u64,
    superuser_groups_refreshes: u64,
    call_queue_refreshes: u64,
    generic_refreshes: u64,
    disallowed: BTreeSet<String>,
    /// Pending `BalancerBandwidthCommand` values, keyed by DataNode uuid.
    /// Hadoop clears the stored value after the heartbeat command is issued.
    balancer_bandwidth: BTreeMap<String, u64>,
    /// PQE delegation-token identity, caller, and lifetimes.
    tokens: crate::token::TokenRuntime,
    /// `dfs.namenode.acls.enabled` (Hadoop 3.5.0 default: true).
    acls_enabled: bool,
    /// `dfs.namenode.posix.acl.inheritance.enabled` (Hadoop 3.5.0 default: true).
    posix_acl_inheritance: bool,
    /// Superuser name and `dfs.permissions.superusergroup`.
    superuser: String,
    supergroup: String,
    /// `dfs.namenode.xattrs.enabled` (Hadoop 3.5.0 default: true).
    xattrs_enabled: bool,
    /// `dfs.namenode.fs-limits.max-xattrs-per-inode` (Hadoop 3.5.0 default: 32).
    max_xattrs_per_inode: usize,
    /// `dfs.namenode.fs-limits.max-xattr-size` (Hadoop 3.5.0 default: 16384).
    max_xattr_size: usize,
}

/// `NamespaceInfo.Capability.STORAGE_BLOCK_REPORT_BUFFERS` is ordinal 1,
/// so its mask is `1 << 0`.
const STORAGE_BLOCK_REPORT_BUFFERS: u64 = 1;
/// `0.75 * dfs.namenode.checkpoint.period` (`ImageServlet.java` 109, 623).
const RECENT_CHECKPOINT_SECS: u64 = 2700;
const CHECKPOINT_TXNS: u64 = 1_000_000;

/// One block `getBlocks` returns for a DataNode, with every current holder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocatedBlocksOnNode {
    pub block_id: u64,
    pub bytes: u64,
    pub generation: u64,
    pub holders: Vec<String>,
}

/// Registered DataNode address returned by `addBlock`.
#[derive(Clone, Debug)]
pub struct NodeAddr {
    pub ip: String,
    pub host: String,
    pub xfer: u32,
    pub info: u32,
    pub ipc: u32,
    pub rack: String,
}

static SERVED: Mutex<Option<Arc<RwLock<NameNodeProcess>>>> = Mutex::new(None);

/// Install the process the HA server will serve.
pub fn install_served(process: NameNodeProcess) {
    *SERVED.lock().unwrap_or_else(|err| err.into_inner()) = Some(Arc::new(RwLock::new(process)));
}

/// Clone of the installed process, so a test can read it after the server starts.
pub fn peek_served() -> Option<Arc<RwLock<NameNodeProcess>>> {
    SERVED
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .as_ref()
        .cloned()
}

/// Take the installed process, if `main` loaded one. Otherwise a fresh one.
pub fn take_served() -> Arc<RwLock<NameNodeProcess>> {
    SERVED
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .take()
        .unwrap_or_else(|| Arc::new(RwLock::new(NameNodeProcess::new())))
}

/// Load the name directory and install it. A missing or corrupt image is an
/// error and leaves nothing installed.
pub fn prepare_served(name_dir: &Path, journals: &[PathBuf]) -> Result<(), HdfsError> {
    let process = NameNodeProcess::load(name_dir, journals)?;
    if process.block_pool() == "BP-0" || process.identity().namespace_id == 0 {
        return Err(HdfsError::Protocol(
            "refusing to serve a namespace that has no VERSION identity".into(),
        ));
    }
    install_served(process);
    Ok(())
}

/// Install Hadoop topology mapping on the served process.
pub fn set_served_topology(extra: &std::collections::BTreeMap<String, String>) {
    if let Err(err) = crate::storage_policy::configure(extra) {
        eprintln!("{err}");
        std::process::exit(1);
    }
    if let Err(err) = crate::trash::configure(extra) {
        eprintln!("{err}");
        std::process::exit(1);
    }
    if let Err(err) = crate::encryption::configure(extra) {
        eprintln!("{err}");
        std::process::exit(1);
    }
    let configured = extra
        .get("dfs.ha.zkfc.promotion-token")
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    crate::security::set_promotion_token_path(configured);
    if let Some(raw) = extra.get("dfs.namenode.checkpoint.max-bytes") {
        if let Ok(limit) = raw.trim().parse::<u64>() {
            crate::security::set_max_checkpoint_bytes(limit);
        }
    }
    let Some(process) = SERVED.lock().unwrap_or_else(|err| err.into_inner()).clone() else {
        return;
    };
    process
        .write()
        .unwrap_or_else(|err| err.into_inner())
        .apply_topology(extra);
}

/// Install loaded configuration on the served process.
pub fn set_served_settings(settings: &hdfs_config::HdfsSettings) {
    let Some(process) = SERVED.lock().unwrap_or_else(|err| err.into_inner()).clone() else {
        return;
    };
    process
        .write()
        .unwrap_or_else(|err| err.into_inner())
        .apply_settings(settings);
}

/// `dfs.namenode.lease-hard-limit-sec`, in milliseconds, on the served process.
/// `dfs.hosts.exclude` path. `refreshNodes` re-reads this file.
pub fn set_served_exclude_file(path: PathBuf) {
    let Some(process) = SERVED.lock().unwrap_or_else(|err| err.into_inner()).clone() else {
        return;
    };
    process
        .write()
        .unwrap_or_else(|err| err.into_inner())
        .set_exclude_file(path);
}

/// `dfs.hosts` include allowlist path. Loaded at startup and on `refreshNodes`.
pub fn set_served_include_file(path: PathBuf) {
    let Some(process) = SERVED.lock().unwrap_or_else(|err| err.into_inner()).clone() else {
        return;
    };
    process
        .write()
        .unwrap_or_else(|err| err.into_inner())
        .set_include_file(path);
}

/// `dfs.namenode.hosts.provider.classname` (e.g. `CombinedHostFileManager`).
pub fn set_served_hosts_provider(classname: String) {
    let Some(process) = SERVED.lock().unwrap_or_else(|err| err.into_inner()).clone() else {
        return;
    };
    process
        .write()
        .unwrap_or_else(|err| err.into_inner())
        .set_hosts_provider(classname);
}

/// dfs.namenode.block-placement.min-blocks-for.write.
pub fn set_served_min_blocks_for_write(min: u64) {
    let Some(process) = SERVED.lock().unwrap_or_else(|err| err.into_inner()).clone() else {
        return;
    };
    process
        .write()
        .unwrap_or_else(|err| err.into_inner())
        .set_min_blocks_for_write(min);
}

/// `dfs.namenode.maintenance.replication.min`.
pub fn set_served_min_maintenance_replication(min_repl: u32) {
    let Some(process) = SERVED.lock().unwrap_or_else(|err| err.into_inner()).clone() else {
        return;
    };
    process
        .write()
        .unwrap_or_else(|err| err.into_inner())
        .set_min_maintenance_replication(min_repl);
}

/// Heartbeat recheck, interval, and pending-reconstruction timeout.
pub fn set_served_replication_timing(recheck_ms: u64, heartbeat_sec: u64, pending_ms: u64) {
    let Some(process) = SERVED.lock().unwrap_or_else(|err| err.into_inner()).clone() else {
        return;
    };
    let mut guard = process.write().unwrap_or_else(|err| err.into_inner());
    guard.set_heartbeat_timing(recheck_ms, heartbeat_sec);
    if pending_ms > 0 {
        guard.set_pending_timeout_ms(pending_ms);
    }
}

/// `dfs.block.invalidate.limit`, floored at `20 * heartbeat_sec` as in Hadoop.
pub fn set_served_invalidate_limit(limit: usize) {
    let Some(process) = SERVED.lock().unwrap_or_else(|err| err.into_inner()).clone() else {
        return;
    };
    process
        .write()
        .unwrap_or_else(|err| err.into_inner())
        .set_invalidate_limit(limit);
}

/// `dfs.namenode.lease-hard-limit-sec`, in milliseconds, on the served process.
pub fn set_served_hard_limit_ms(hard_ms: u64) {
    let Some(process) = SERVED.lock().unwrap_or_else(|err| err.into_inner()).clone() else {
        return;
    };
    process
        .write()
        .unwrap_or_else(|err| err.into_inner())
        .set_hard_limit_ms(hard_ms);
}

static PUBLISHED: Mutex<Option<(Namespace, u64)>> = Mutex::new(None);
static PUBLISHED_PENDING: AtomicBool = AtomicBool::new(false);

/// Publish a namespace the standby just tailed. The served process absorbs it
/// before the next client or DataNode call.
pub fn publish_namespace(namespace: Namespace, txid: u64) {
    *PUBLISHED.lock().unwrap_or_else(|err| err.into_inner()) = Some((namespace, txid));
    PUBLISHED_PENDING.store(true, Ordering::Release);
}

/// Test hook: route read-only RPCs through the published-standby path.
#[cfg(test)]
pub(crate) fn set_published_pending_for_test(pending: bool) {
    PUBLISHED_PENDING.store(pending, Ordering::Release);
}

/// True when a standby tailer has published a namespace the served process
/// has not absorbed yet. Read-only RPCs take the namesystem write lock only
/// in that case.
#[must_use]
pub fn published_pending() -> bool {
    PUBLISHED_PENDING.load(Ordering::Acquire)
}

impl NameNodeProcess {
    #[must_use]
    pub fn new() -> Self {
        let mut process = Self {
            role: ProcessRole::Standby,
            // Threshold 0 matches the Java walk: the NameNode is not in
            // safe mode once the standby has resources.
            ns: ClientNamesystem::new(crate::client::ServerDefaults::default().replication),
            pending: Vec::new(),
            next_txid: 1,
            segment_open: false,
            lease_monitor: false,
            last_txid: 0,
            block_pool: "BP-0".into(),
            name_dir: None,
            nodes: BTreeMap::new(),
            checkpoint_txid: 0,
            // The in-memory walk models a NameNode that just formatted, so the
            // recent-checkpoint window starts now. A loaded name directory
            // replaces this with the fsimage mtime.
            checkpoint_ms: wall_ms(),
            started_ms: wall_ms(),
            last_ha_ms: 0,
            upload_txid: None,
            identity: crate::standby::ServedIdentity {
                namespace_id: 0,
                cluster_id: String::new(),
                ctime: 0,
                layout_version: -67,
                block_pool: "BP-0".into(),
            },
            exclude_file: None,
            topology: crate::topology::TopologyResolver::unconfigured(),
            include_file: None,
            hosts_provider: None,
            includes: crate::hosts::LoadedHosts::default(),
            include_unreadable: false,
            reconfig_start_ms: 0,
            reconfig_end_ms: None,
            reconfig_changes: Vec::new(),
            service_acl_refreshes: 0,
            user_to_groups_refreshes: 0,
            superuser_groups_refreshes: 0,
            call_queue_refreshes: 0,
            generic_refreshes: 0,
            disallowed: BTreeSet::new(),
            balancer_bandwidth: BTreeMap::new(),
            tokens: crate::token::TokenRuntime::default(),
            acls_enabled: true,
            posix_acl_inheritance: true,
            superuser: "hdfs".to_string(),
            supergroup: "supergroup".to_string(),
            xattrs_enabled: true,
            max_xattrs_per_inode: crate::xattr::DEFAULT_MAX_XATTRS_PER_INODE,
            max_xattr_size: crate::xattr::DEFAULT_MAX_XATTR_SIZE,
        };
        process.touch_clock();
        process
    }

    /// Load the newest fsimage and the committed edits after it.
    pub fn load(name_dir: &Path, journals: &[PathBuf]) -> Result<Self, HdfsError> {
        let (namespace, txid, identity) =
            crate::standby::load_namespace_for_serve(name_dir, journals)?;
        let mut process = Self::new();
        process.touch_clock();
        process.ns.install_namespace(namespace);
        process.last_txid = txid;
        process.checkpoint_txid = txid;
        process.block_pool = identity.block_pool.clone();
        process.identity = identity;
        process.name_dir = Some(name_dir.to_path_buf());
        if let Some((image_tx, mtime)) = image_checkpoint(name_dir) {
            process.checkpoint_txid = image_tx;
            process.checkpoint_ms = mtime;
        }
        process.tokens.service = process.block_pool.clone();
        Ok(process)
    }

    #[must_use]
    pub fn identity(&self) -> &crate::standby::ServedIdentity {
        &self.identity
    }

    /// Monotonic milliseconds, the same clock for grants and the monitor.
    /// The clock does not move backwards, so a test that advanced it stays
    /// ahead of the process start.
    pub fn touch_clock(&mut self) {
        let now = monotonic_ms();
        if now > self.ns.now_ms() {
            self.ns.set_now(now);
        }
    }

    pub fn set_hard_limit_ms(&mut self, hard_ms: u64) {
        self.ns.set_hard_limit_ms(hard_ms);
    }

    #[must_use]
    pub fn capabilities(&self) -> u64 {
        STORAGE_BLOCK_REPORT_BUFFERS
    }

    #[must_use]
    pub fn block_pool(&self) -> &str {
        &self.block_pool
    }

    pub fn set_name_dir(&mut self, name_dir: PathBuf) {
        self.name_dir = Some(name_dir);
    }

    #[must_use]
    pub fn datanode_report(&self) -> Vec<(String, String, String, u32)> {
        self.nodes
            .iter()
            .map(|(uuid, addr)| (uuid.clone(), addr.ip.clone(), addr.host.clone(), addr.xfer))
            .collect()
    }

    pub fn node(&self, uuid: &str) -> Option<&NodeAddr> {
        self.nodes.get(uuid)
    }

    /// True when this DataNode uuid is already registered or matches `dfs.hosts`.
    #[must_use]
    pub fn trusted_datanode_identity(&self, uuid: &str, host: &str, ip: &str, xfer: u32) -> bool {
        let _ = uuid;
        self.include_file.is_some() && self.addr_is_included(host, ip, xfer)
    }

    pub fn register_addr(&mut self, uuid: &str, ip: &str, host: &str, xfer: u32) {
        self.register_addr_info(uuid, ip, host, xfer, 9864)
            .expect("datanode included");
    }

    pub fn register_addr_info(
        &mut self,
        uuid: &str,
        ip: &str,
        host: &str,
        xfer: u32,
        info: u32,
    ) -> Result<(), HdfsError> {
        self.register_addr_ports(uuid, ip, host, xfer, info, 0)
    }

    pub fn register_addr_ports(
        &mut self,
        uuid: &str,
        ip: &str,
        host: &str,
        xfer: u32,
        info: u32,
        ipc: u32,
    ) -> Result<(), HdfsError> {
        self.require_included(uuid, host, ip, xfer)?;
        self.disallowed.remove(uuid);
        self.register(uuid);
        let rack = self.topology.resolve_node(ip, host);
        self.nodes.insert(
            uuid.to_string(),
            NodeAddr {
                ip: ip.to_string(),
                host: host.to_string(),
                xfer,
                info: if info == 0 { 9864 } else { info },
                ipc,
                rack: rack.clone(),
            },
        );
        self.ns.note_place(uuid, ip, host, &rack);
        Ok(())
    }

    /// Install Hadoop topology mapping from `net.topology.*` keys.
    pub(crate) fn supergroup(&self) -> &str {
        &self.supergroup
    }

    pub fn apply_topology(&mut self, extra: &std::collections::BTreeMap<String, String>) {
        if let Some(val) = extra.get("dfs.namenode.acls.enabled") {
            self.acls_enabled = val.trim().eq_ignore_ascii_case("true");
        }
        if let Some(val) = extra.get("dfs.namenode.posix.acl.inheritance.enabled") {
            self.posix_acl_inheritance = val.trim().eq_ignore_ascii_case("true");
        }
        if let Some(val) = extra
            .get("hadoop.http.staticuser.user")
            .or_else(|| extra.get("dfs.web.ugi"))
        {
            crate::security::set_default_web_user(val);
        }
        if let Some(val) = extra.get("dfs.permissions.superusergroup") {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                self.supergroup = trimmed.to_string();
            }
        }
        if let Some(val) = extra.get("dfs.namenode.xattrs.enabled") {
            self.xattrs_enabled = val.trim().eq_ignore_ascii_case("true");
        }
        if let Some(val) = extra.get("dfs.namenode.fs-limits.max-xattrs-per-inode") {
            if let Ok(n) = val.trim().parse::<usize>() {
                self.max_xattrs_per_inode = n;
            }
        }
        if let Some(val) = extra.get("dfs.namenode.fs-limits.max-xattr-size") {
            if let Ok(n) = val.trim().parse::<usize>() {
                self.max_xattr_size = n.min(crate::xattr::HARD_MAX_XATTR_SIZE);
            }
        }
        self.topology
            .configure(crate::topology::TopologyConfig::from_extra(extra));
        let registered: Vec<(String, String, String)> = self
            .nodes
            .iter()
            .map(|(uuid, addr)| (uuid.clone(), addr.ip.clone(), addr.host.clone()))
            .collect();
        for (uuid, ip, host) in registered {
            let rack = self.topology.resolve_node(&ip, &host);
            if let Some(addr) = self.nodes.get_mut(&uuid) {
                addr.rack = rack.clone();
            }
            self.ns.note_place(&uuid, &ip, &host, &rack);
        }
    }

    #[must_use]
    pub fn node_rack(&self, uuid: &str) -> &str {
        self.nodes
            .get(uuid)
            .map(|addr| addr.rack.as_str())
            .unwrap_or(crate::topology::DEFAULT_RACK)
    }

    #[must_use]
    pub fn rack_count(&self) -> usize {
        crate::topology::rack_count(self.nodes.values().map(|addr| addr.rack.as_str()))
    }

    /// Sort replica holders by network distance to `reader`.
    pub fn sort_holders_for_reader(
        &self,
        holders: &mut [String],
        reader: Option<&str>,
        block_id: u64,
    ) {
        let reader_rack = reader.map(|name| self.rack_for_reader(name));
        self.ns
            .sort_holders_for_reader_on_rack(holders, reader, reader_rack.as_deref(), block_id);
    }

    fn rack_for_reader(&self, reader: &str) -> String {
        if let Some(addr) = self
            .nodes
            .values()
            .find(|addr| addr.ip == reader || addr.host == reader)
        {
            return addr.rack.clone();
        }
        self.topology.resolve(reader)
    }

    /// Apply a namespace the standby tailer published.
    pub fn absorb_published(&mut self) {
        if !PUBLISHED_PENDING.load(Ordering::Acquire) {
            return;
        }
        let published = PUBLISHED
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone();
        if let Some((namespace, txid)) = published {
            if txid >= self.last_txid {
                self.ns.install_namespace(namespace);
                self.last_txid = txid;
            }
        }
    }

    #[must_use]
    pub fn role(&self) -> ProcessRole {
        self.role
    }

    #[must_use]
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    #[must_use]
    pub fn in_safemode(&self) -> bool {
        self.ns.in_safemode()
    }

    /// `dfs.namenode.safemode.min.datanodes`.
    pub fn set_safemode_min_datanodes(&mut self, min_datanodes: u32) {
        self.ns.set_safemode_min_datanodes(min_datanodes);
    }

    #[must_use]
    pub fn lease_monitor_running(&self) -> bool {
        self.lease_monitor
    }

    #[must_use]
    pub fn last_txid(&self) -> u64 {
        self.last_txid
    }

    #[must_use]
    pub fn jmx_state(&self) -> &'static str {
        match self.role {
            ProcessRole::Active => "active",
            ProcessRole::Standby => "standby",
            ProcessRole::Observer => "observer",
        }
    }

    pub fn stats(&mut self) -> (u64, u64, u64, u64, u64, u64) {
        self.touch_clock();
        let (cap, used, rem) = self.ns.stats();
        (
            self.ns.inode_count(),
            self.ns.block_count(),
            cap,
            used,
            rem,
            self.ns.live_datanode_count() as u64,
        )
    }

    /// Read-only stats snapshot for `/jmx` without taking a write lock.
    #[must_use]
    pub fn stats_read(&self) -> (u64, u64, u64, u64, u64, u64) {
        let (cap, used, rem) = self.ns.stats();
        (
            self.ns.inode_count(),
            self.ns.block_count(),
            cap,
            used,
            rem,
            self.ns.live_datanode_count_read() as u64,
        )
    }

    /// Admission result without taking the upload slot. Used by the walk.
    #[must_use]
    pub fn image_status(&self, txid: u64) -> u16 {
        let mut copy_role = self.role;
        let _ = &mut copy_role;
        if self.role != ProcessRole::Active && self.role != ProcessRole::Observer {
            return 417;
        }
        if self.upload_txid.is_some() {
            return 409;
        }
        if let Some(dir) = &self.name_dir {
            let image = dir.join("current").join(format!("fsimage_{txid:019}"));
            if image.is_file() {
                return 409;
            }
        }
        if self.recent_checkpoint(txid) {
            return 409;
        }
        200
    }

    /// `ImageServlet.doPut` admission. 409 is a duplicate txid, a concurrent
    /// upload, or the recent-checkpoint rule. A checkpoint txid at or below
    /// the last edit is normal.
    pub fn admit_upload(&mut self, txid: u64, now_ms: u64) -> u16 {
        if self.role != ProcessRole::Active && self.role != ProcessRole::Observer {
            return 417;
        }
        if self.upload_txid.is_some() {
            return 409;
        }
        if let Some(dir) = &self.name_dir {
            let image = dir.join("current").join(format!("fsimage_{txid:019}"));
            if image.is_file() {
                return 409;
            }
        }
        let _ = now_ms;
        if self.recent_checkpoint(txid) {
            return 409;
        }
        self.upload_txid = Some(txid);
        200
    }

    /// `ImageServlet.doPut` 637-640. The window is `0.75 * 3600s`. The clock
    /// is the stored fsimage's mtime (`FSImage.java` 983), not process start.
    fn recent_checkpoint(&self, txid: u64) -> bool {
        let (checkpoint_tx, checkpoint_ms) = if let Some(dir) = &self.name_dir {
            image_checkpoint(dir).unwrap_or((0, 0))
        } else {
            (self.checkpoint_txid, self.checkpoint_ms)
        };
        if checkpoint_ms == 0 {
            return false;
        }
        let time_delta = wall_ms().saturating_sub(checkpoint_ms) / 1000;
        time_delta < RECENT_CHECKPOINT_SECS && txid.saturating_sub(checkpoint_tx) < CHECKPOINT_TXNS
    }

    pub fn finish_upload(&mut self, txid: u64, now_ms: u64, ok: bool) {
        self.upload_txid = None;
        if ok && txid >= self.checkpoint_txid {
            self.checkpoint_txid = txid;
            self.checkpoint_ms = now_ms;
        }
    }

    #[must_use]
    pub fn checkpoint_txid(&self) -> u64 {
        self.checkpoint_txid
    }

    /// Write an fsimage for the standby's current namespace state atomically.
    /// Returns `Ok(None)` when active, when no name directory is configured, or
    /// when the current transaction is already checkpointed.
    pub fn save_standby_checkpoint(&mut self) -> Result<Option<(u64, PathBuf)>, HdfsError> {
        if self.role == ProcessRole::Active {
            return Ok(None);
        }
        let Some(dir) = self.name_dir.clone() else {
            return Ok(None);
        };
        let txid = self.ns.txid();
        if txid <= self.checkpoint_txid {
            return Ok(None);
        }
        let current = dir.join("current");
        let name = format!("fsimage_{txid:019}");
        let image = current.join(&name);
        if image.is_file() {
            self.checkpoint_txid = txid;
            return Ok(None);
        }
        let tmp = current.join(format!("{name}.tmp"));
        {
            let mut file = std::fs::File::create(&tmp)
                .map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))?;
            if let Err(err) = crate::fsimage::write_image(self.ns.namespace(), &mut file) {
                drop(file);
                let _ = std::fs::remove_file(&tmp);
                return Err(err);
            }
            file.sync_all()
                .map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))?;
        }
        let bytes = std::fs::read(&tmp)
            .map_err(|err| HdfsError::Protocol(format!("fsimage read: {err}")))?;
        std::fs::rename(&tmp, &image)
            .map_err(|err| HdfsError::Protocol(format!("fsimage rename: {err}")))?;
        let mut digest = crate::md5::Md5::new();
        digest.update(&bytes);
        let md5_tmp = current.join(format!("{name}.md5.tmp"));
        let md5_path = current.join(format!("{name}.md5"));
        {
            let mut file = std::fs::File::create(&md5_tmp)
                .map_err(|err| HdfsError::Protocol(format!("fsimage md5: {err}")))?;
            std::io::Write::write_all(
                &mut file,
                format!("{} *{name}\n", crate::md5::hex(&digest.finish())).as_bytes(),
            )
            .map_err(|err| HdfsError::Protocol(format!("fsimage md5: {err}")))?;
            file.sync_all()
                .map_err(|err| HdfsError::Protocol(format!("fsimage md5: {err}")))?;
        }
        std::fs::rename(&md5_tmp, &md5_path)
            .map_err(|err| HdfsError::Protocol(format!("fsimage md5 rename: {err}")))?;
        self.checkpoint_txid = txid;
        self.checkpoint_ms = wall_ms();
        Ok(Some((txid, image)))
    }

    /// Administrative save. Hadoop 3.5.0 FSNamesystem.saveNamespace uses
    /// OperationCategory.UNCHECKED, so active, standby and observer can save.
    pub fn save_namespace(&mut self) -> Result<(), HdfsError> {
        self.save_namespace_conditional(0, 0).map(|_| ())
    }

    pub(crate) fn require_save_safemode(&self) -> Result<(), HdfsError> {
        if self.in_safemode() {
            Ok(())
        } else {
            Err(HdfsError::Remote {
                class: "java.io.IOException".into(),
                message: "Safe mode should be turned ON in order to create namespace image.".into(),
            })
        }
    }

    /// FSImage.saveNamespace(timeWindow, txGap, source). Skip only when both
    /// the age and the transaction gap are within their limits.
    fn skip_conditional_save(&self, time_window: i64, tx_gap: i64) -> Result<bool, HdfsError> {
        if time_window <= 0 && tx_gap <= 0 {
            return Ok(false);
        }
        let Some(dir) = self.name_dir.as_ref() else {
            return Err(HdfsError::Protocol("name directory is not set".into()));
        };
        let latest = image_checkpoint(dir);
        let Some((checkpoint_txid, checkpoint_ms)) = latest else {
            return Err(HdfsError::Remote {
                class: "java.io.FileNotFoundException".into(),
                message: "No valid image files found".into(),
            });
        };
        let checkpoint_age = (wall_ms() as i64).wrapping_sub(checkpoint_ms as i64);
        Ok(checkpoint_age <= time_window.wrapping_mul(1000)
            && (checkpoint_txid as i64) >= (self.ns.txid() as i64).wrapping_sub(tx_gap))
    }

    /// Check preconditions before the active NameNode rolls its edit log.
    pub(crate) fn prepare_save_namespace(
        &self,
        time_window: i64,
        tx_gap: i64,
    ) -> Result<bool, HdfsError> {
        self.require_save_safemode()?;
        if self.name_dir.is_none() {
            return Err(HdfsError::Protocol("name directory is not set".into()));
        }
        Ok(!self.skip_conditional_save(time_window, tx_gap)?)
    }

    pub fn save_namespace_conditional(
        &mut self,
        time_window: i64,
        tx_gap: i64,
    ) -> Result<bool, HdfsError> {
        if !self.prepare_save_namespace(time_window, tx_gap)? {
            return Ok(false);
        }
        self.write_saved_namespace()?;
        Ok(true)
    }

    /// Write the image for the current applied transaction. The process lock
    /// serializes this with tailing and periodic standby checkpoints.
    pub(crate) fn write_saved_namespace(&mut self) -> Result<(), HdfsError> {
        let Some(dir) = self.name_dir.clone() else {
            return Err(HdfsError::Protocol("name directory is not set".into()));
        };
        let txid = self.ns.txid();
        if self.upload_txid == Some(txid) {
            return Err(HdfsError::Remote {
                class: "java.io.IOException".into(),
                message: format!("FS image is being downloaded from another NN at txid {txid}"),
            });
        }
        let current = dir.join("current");
        let name = format!("fsimage_{txid:019}");
        let image = current.join(&name);
        // Separate from the periodic checkpoint and upload temporary files.
        let tmp = current.join(format!("{name}.save.tmp"));
        let md5 = current.join(format!("{name}.md5"));
        let md5_tmp = current.join(format!("{name}.save.md5.tmp"));
        // A retry must not overwrite the only checksum that makes the
        // currently published image loadable. If the old image is corrupt,
        // this save can still replace it with the current namespace.
        if image.is_file() && md5_tmp.is_file() {
            let _ = crate::standby::recover_saved_namespace_checksum(&image);
        }
        let mut image_published = false;
        let mut checksum_published = false;
        let result = (|| {
            let io = |err: std::io::Error| HdfsError::Protocol(format!("fsimage: {err}"));
            let mut file = std::fs::File::create(&tmp).map_err(io)?;
            crate::fsimage::write_image(self.ns.namespace(), &mut file)?;
            file.sync_all().map_err(io)?;
            drop(file);
            let mut reader = std::fs::File::open(&tmp).map_err(io)?;
            let mut digest = crate::md5::Md5::new();
            let mut buf = [0u8; 16384];
            loop {
                let n = std::io::Read::read(&mut reader, &mut buf).map_err(io)?;
                if n == 0 {
                    break;
                }
                digest.update(&buf[..n]);
            }
            let mut digest_file = std::fs::File::create(&md5_tmp).map_err(io)?;
            std::io::Write::write_all(
                &mut digest_file,
                format!("{} *{name}\n", crate::md5::hex(&digest.finish())).as_bytes(),
            )
            .map_err(io)?;
            digest_file.sync_all().map_err(io)?;
            drop(digest_file);
            // Persist the temporary names before publishing, so the pending
            // checksum remains available to recover an interrupted save.
            std::fs::File::open(&current)
                .and_then(|dir| dir.sync_all())
                .map_err(io)?;
            // Publish the image before its checksum. If a crash happens
            // between the renames, the loader restores the pending checksum.
            std::fs::rename(&tmp, &image).map_err(io)?;
            image_published = true;
            std::fs::rename(&md5_tmp, &md5).map_err(io)?;
            checksum_published = true;
            std::fs::File::open(&current)
                .and_then(|dir| dir.sync_all())
                .map_err(io)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = std::fs::remove_file(&tmp);
            if !image_published || checksum_published {
                let _ = std::fs::remove_file(&md5_tmp);
            }
        }
        result?;
        self.checkpoint_txid = self.checkpoint_txid.max(txid);
        self.checkpoint_ms = wall_ms();
        Ok(())
    }

    pub fn set_safe_mode(&mut self, action: &str) -> Result<bool, HdfsError> {
        self.ns.set_safe_mode(action)
    }

    #[must_use]
    pub fn name_dir(&self) -> Option<&Path> {
        self.name_dir.as_deref()
    }

    pub fn note_txid(&mut self, txid: u64) {
        self.last_txid = self.last_txid.max(txid);
        self.next_txid = txid.saturating_add(1);
    }

    /// The active applied this edit in memory and synced it. The txid must be
    /// the next one. A gap would skip an edit that is not in the namespace.
    pub fn note_applied(&mut self, txid: u64) -> Result<(), HdfsError> {
        let have = self.ns.txid();
        if have.saturating_add(1) != txid {
            return Err(HdfsError::Protocol(format!(
                "applied txid {txid} is not one past namespace txid {have}"
            )));
        }
        self.ns.set_txid(txid);
        self.note_txid(txid);
        Ok(())
    }

    /// `StorageInfo.toColonSeparatedString` for journal HTTP fetches.
    #[must_use]
    pub fn storage_info(&self) -> String {
        format!(
            "{}:{}:{}:{}",
            self.identity.layout_version,
            self.identity.namespace_id,
            self.identity.ctime,
            self.identity.cluster_id
        )
    }

    #[must_use]
    pub fn txid(&self) -> u64 {
        self.ns.txid()
    }

    /// Apply one read-only tail onto the served namespace. Segment bytes are
    /// dropped after replay so the tailer does not keep a second copy.
    pub(crate) fn apply_remote_tail(
        &mut self,
        tail: &crate::qtail::Tail,
    ) -> Result<u64, HdfsError> {
        let before = self.ns.txid();
        if tail.limit <= before || tail.segments.is_empty() {
            self.drain_pending()?;
            return Ok(0);
        }
        for segment in &tail.segments {
            self.ns.replay_segment(&segment.bytes)?;
        }
        let have = self.ns.txid();
        if have < tail.limit {
            return Err(HdfsError::Protocol(format!(
                "tail reached txid {have}, segment limit is {}",
                tail.limit
            )));
        }
        self.note_txid(have);
        self.drain_pending()?;
        Ok(have.saturating_sub(before))
    }

    /// `EditLogTailer.catchupDuringFailover`. Finalized streams only, repeated
    /// until a pass adds nothing. Used before the journals are fenced.
    pub(crate) fn catch_up_finalized(
        &mut self,
        uri: &str,
        select_timeout: std::time::Duration,
        http_open: std::time::Duration,
        http_read: std::time::Duration,
    ) -> Result<u64, HdfsError> {
        let parsed = crate::qtail::parse_quorum(uri)?;
        let mut io =
            crate::qtail::TcpQuorum::with_limits(&parsed, select_timeout, http_open, http_read);
        loop {
            let applied = self.ns.txid();
            let since = applied.saturating_add(1);
            let tail = crate::qtail::select_input_streams(
                &parsed,
                since,
                &self.storage_info(),
                false,
                &mut io,
            )?;
            if tail.segments.is_empty() || tail.limit < since {
                break;
            }
            let loaded = self.apply_remote_tail(&tail)?;
            if loaded == 0 || self.ns.txid() <= applied {
                break;
            }
        }
        Ok(self.ns.txid())
    }

    /// `EditLogTailer.catchupDuringFailover`. Finalized edits through `tip`
    /// are applied before the new segment is opened.
    pub fn catch_up_until(
        &mut self,
        journals: &[std::path::PathBuf],
        qjournal: Option<&str>,
        tip: u64,
    ) -> Result<u64, HdfsError> {
        self.catch_up_until_with_limits(
            journals,
            qjournal,
            tip,
            std::time::Duration::from_secs(20),
            std::time::Duration::from_secs(60),
            std::time::Duration::from_secs(60),
        )
    }

    pub(crate) fn catch_up_until_with_limits(
        &mut self,
        journals: &[std::path::PathBuf],
        qjournal: Option<&str>,
        tip: u64,
        select_timeout: std::time::Duration,
        http_open: std::time::Duration,
        http_read: std::time::Duration,
    ) -> Result<u64, HdfsError> {
        if let Some(uri) = qjournal {
            let applied = self.ns.txid();
            let segments = crate::qtail::catch_up_with_limits(
                uri,
                &self.storage_info(),
                applied,
                tip,
                select_timeout,
                http_open,
                http_read,
            )?;
            for bytes in segments {
                self.ns.replay_segment(&bytes)?;
            }
            if self.ns.txid() < tip {
                return Err(HdfsError::Protocol(format!(
                    "catch-up reached txid {}, recovered tip is {tip}",
                    self.ns.txid()
                )));
            }
        } else {
            self.ns.catch_up_local(journals, tip)?;
        }
        Ok(self.ns.txid())
    }

    /// Stale storages, queues, generation stamp, and leases. The role stays
    /// standby until the new segment is open (`FSNamesystem.java` 1428-1469).
    pub fn prepare_active_services(&mut self, safemode: bool) -> Result<(), HdfsError> {
        self.ns.mark_storages_stale();
        self.ns.clear_command_queues();
        self.drain_pending()?;
        // Unmatched future reports never appeared in the edits. Java
        // invalidates them when the queued report is processed at promotion.
        self.pending.clear();
        self.ns.apply_impending_generation_stamp();
        if !safemode {
            self.ns.initialize_repl_queues();
        }
        self.touch_clock();
        self.ns.renew_open_leases();
        Ok(())
    }

    /// The new segment starts at `namespace.txid + 1`. A larger gap is an
    /// unapplied edit and is refused.
    pub fn accept_segment_start(&mut self, start: u64) -> Result<(), HdfsError> {
        let have = self.ns.txid();
        if have.saturating_add(1) != start {
            return Err(HdfsError::Protocol(format!(
                "namespace txid {have} is not one behind segment {start}"
            )));
        }
        self.ns.set_txid(start);
        self.note_txid(start);
        self.role = ProcessRole::Active;
        self.last_ha_ms = wall_ms();
        self.segment_open = true;
        self.lease_monitor = true;
        Ok(())
    }

    pub fn note_storages(&mut self, uuid: &str, storages: &[String]) {
        self.ns.remember_storages(uuid, storages);
        self.ns.note_failover_heartbeat(uuid);
    }

    pub fn noted_block_report(&mut self, uuid: &str, storage: &str) {
        self.ns.note_failover_block_report(uuid, storage);
    }

    pub fn stale_storages(&mut self) -> usize {
        self.touch_clock();
        self.ns.stale_storage_count()
    }

    /// Read-only stale storage count for `/jmx` without taking a write lock.
    #[must_use]
    pub fn stale_storages_read(&self) -> usize {
        self.ns.stale_storage_count()
    }

    /// Advance the namesystem clock. Tests use this instead of sleeping
    /// through the heartbeat expire interval.
    pub fn advance_ms(&mut self, ms: u64) {
        self.ns.advance_ms(ms);
    }

    /// Expire DataNodes whose heartbeats timed out. Runs on standby as well
    /// as active (`HeartbeatManager` is a common service).
    pub fn heartbeat_tick(&mut self) {
        self.touch_clock();
        self.ns.heartbeat_tick();
    }

    #[must_use]
    pub fn has_expired_datanode_now(&self) -> bool {
        self.ns.has_expired_datanode_at(wall_ms())
    }

    #[must_use]
    pub fn now_ms(&self) -> u64 {
        self.ns.now_ms()
    }

    /// Become active after the writer has synced `OP_START_LOG_SEGMENT`.
    pub fn become_active(&mut self, start_txid: u64) -> Result<(), HdfsError> {
        self.role = ProcessRole::Active;
        self.last_ha_ms = wall_ms();
        self.segment_open = true;
        self.lease_monitor = true;
        self.note_txid(start_txid);
        self.drain_pending()?;
        self.pending.clear();
        Ok(())
    }

    /// In-process active transition used by the walk. Logs the start marker.
    pub fn become_active_logged(&mut self) -> Result<(), HdfsError> {
        if !self.segment_open {
            let start = self.next_txid;
            self.note_txid(start);
            self.segment_open = true;
        }
        self.role = ProcessRole::Active;
        self.last_ha_ms = wall_ms();
        self.lease_monitor = true;
        self.drain_pending()?;
        self.pending.clear();
        Ok(())
    }

    pub fn become_standby(&mut self) {
        if self.segment_open {
            let end = self.next_txid;
            self.note_txid(end);
            self.segment_open = false;
        }
        self.role = ProcessRole::Standby;
        self.last_ha_ms = wall_ms();
        self.lease_monitor = false;
        self.ns.stand_down();
    }

    pub fn become_observer(&mut self) {
        self.role = ProcessRole::Observer;
        self.last_ha_ms = wall_ms();
        self.lease_monitor = false;
    }

    /// `rollEditLog`. Finalizes the open segment and returns the next
    /// segment's first txid.
    pub fn roll(&mut self) -> Result<u64, HdfsError> {
        self.require_active("rollEditLog")?;
        if self.segment_open {
            let end = self.next_txid;
            self.note_txid(end);
        }
        let start = self.next_txid;
        self.note_txid(start);
        self.segment_open = true;
        Ok(start)
    }

    pub fn register(&mut self, uuid: &str) {
        self.ns.register_datanode(uuid, 0, 0, 0);
    }

    pub fn heartbeat(&mut self, uuid: &str, capacity: u64, used: u64, remaining: u64) {
        self.try_heartbeat(uuid, capacity, used, remaining)
            .expect("datanode included");
    }

    /// `DatanodeManager.handleHeartbeat`. A disallowed or unincluded node is
    /// marked dead and rejected with `DisallowedDatanodeException`.
    pub fn try_heartbeat(
        &mut self,
        uuid: &str,
        capacity: u64,
        used: u64,
        remaining: u64,
    ) -> Result<(), HdfsError> {
        self.touch_clock();
        if self.disallowed.contains(uuid) || !self.node_is_included(uuid) {
            self.ns.mark_datanode_dead(uuid);
            let (host, ip) = self
                .nodes
                .get(uuid)
                .map(|addr| (addr.host.clone(), addr.ip.clone()))
                .unwrap_or_default();
            return Err(crate::hosts::disallowed_error(uuid, &host, &ip));
        }
        self.ns.register_datanode(uuid, 0, 0, 0);
        self.ns.datanode_heartbeat(uuid);
        self.ns.note_storage(uuid, capacity, used, remaining);
        Ok(())
    }

    /// Commands for this heartbeat. A standby or a NameNode in safe mode
    /// returns none, and `become_standby` has already cleared the queues.
    pub fn take_datanode_commands(&mut self, uuid: &str) -> Vec<crate::blockmap::DatanodeCommand> {
        if self.role != ProcessRole::Active || self.ns.in_safemode() {
            return Vec::new();
        }
        self.ns.take_datanode_commands(uuid)
    }

    pub fn redundancy_tick(&mut self) {
        if self.role != ProcessRole::Active {
            return;
        }
        self.touch_clock();
        self.ns.redundancy_tick();
    }

    pub fn set_replication(
        &mut self,
        path: &str,
        replication: u32,
    ) -> Result<(bool, Vec<PendingEdit>), HdfsError> {
        self.require_active("setReplication")?;
        let changed = self.ns.set_replication(path, replication)?;
        if !changed {
            return Ok((false, Vec::new()));
        }
        let mut body = Vec::new();
        put_utf8(&mut body, path);
        body.extend_from_slice(&(replication as u16).to_be_bytes());
        Ok((
            true,
            vec![PendingEdit {
                code: OP_SET_REPLICATION,
                body,
            }],
        ))
    }

    pub fn content_summary(&self, path: &str) -> Result<crate::client::ContentSummary, HdfsError> {
        self.require_readable("getContentSummary")?;
        self.ns.content_summary(path)
    }

    /// Read-only UI content summary, matching `ui_status` and `ui_listing`
    /// so the NameNode Web UI file browser works on standby NameNodes too.
    pub fn ui_content_summary(
        &self,
        path: &str,
    ) -> Result<crate::client::ContentSummary, HdfsError> {
        self.ns.content_summary(path)
    }

    pub fn get_quota_usage(&self, path: &str) -> Result<crate::client::QuotaUsage, HdfsError> {
        self.require_readable("getQuotaUsage")?;
        self.ns.get_quota_usage(path)
    }

    pub fn type_quotas_of(&self, path: &str) -> Vec<(u32, i64)> {
        self.ns
            .node_by_path(path)
            .map(|n| n.type_quotas.clone())
            .unwrap_or_default()
    }

    /// Hadoop 3.5.0 `FSNamesystem.setQuota`. Logs `OP_SET_QUOTA` with the
    /// merged namespace and diskspace quotas, or `OP_SET_QUOTA_BY_STORAGETYPE`.
    pub fn set_quota(
        &mut self,
        path: &str,
        ns_quota: i64,
        ss_quota: i64,
        storage_type: Option<u32>,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("setQuota")?;
        let Some((ns, ss)) = self.ns.set_quota(path, ns_quota, ss_quota, storage_type)? else {
            return Ok(Vec::new());
        };
        let mut body = Vec::new();
        put_utf8(&mut body, path);
        if let Some(kind) = storage_type {
            body.extend_from_slice(&kind.to_be_bytes());
            body.extend_from_slice(&(ss as u64).to_be_bytes());
            return Ok(vec![PendingEdit {
                code: OP_SET_QUOTA_BY_STORAGETYPE,
                body,
            }]);
        }
        body.extend_from_slice(&(ns as u64).to_be_bytes());
        body.extend_from_slice(&(ss as u64).to_be_bytes());
        Ok(vec![PendingEdit {
            code: OP_SET_QUOTA,
            body,
        }])
    }

    pub fn list_corrupt_file_blocks(
        &self,
        path: &str,
        cookie: Option<&str>,
    ) -> Result<(Vec<String>, String), HdfsError> {
        self.require_readable("listCorruptFileBlocks")?;
        self.ns.list_corrupt_file_blocks(path, cookie)
    }

    #[must_use]
    pub fn is_node_alive(&self, uuid: &str) -> bool {
        self.ns.is_node_alive(uuid)
    }

    pub fn set_permission(&mut self, path: &str, mode: u16) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("setPermission")?;
        self.ns.set_permission(path, mode)?;
        let mut body = Vec::new();
        put_utf8(&mut body, path);
        body.extend_from_slice(&mode.to_be_bytes());
        Ok(vec![PendingEdit {
            code: OP_SET_PERMISSIONS,
            body,
        }])
    }

    pub fn set_times(
        &mut self,
        path: &str,
        mtime: i64,
        atime: i64,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("setTimes")?;
        self.ns.set_times(path, mtime, atime)?;
        let mut body = Vec::new();
        put_utf8(&mut body, path);
        body.extend_from_slice(&(mtime as u64).to_be_bytes());
        body.extend_from_slice(&(atime as u64).to_be_bytes());
        Ok(vec![PendingEdit {
            code: OP_TIMES,
            body,
        }])
    }

    /// Check whether `caller` has `mode` (3-bit FsAction) access on `path`.
    /// Exposed for both ClientProtocol `checkAccess` and WebHDFS.
    pub fn check_access(
        &self,
        path: &str,
        mode: u8,
        caller: Option<&str>,
    ) -> Result<(), HdfsError> {
        self.require_readable("checkAccess")?;
        let node = self.ns.node_by_path(path)?;
        let Some(user) = caller.filter(|u| !u.is_empty()) else {
            return Ok(());
        };
        let groups = crate::security::cached_unix_groups(user);
        crate::acl::check_inode_access(
            node,
            path,
            user,
            &groups,
            mode,
            self.acls_enabled,
            &self.superuser,
            &self.supergroup,
        )
    }

    /// `dfs.namenode.acls.enabled` setting.
    #[must_use]
    pub fn acls_enabled(&self) -> bool {
        self.acls_enabled
    }

    pub fn set_acls_enabled(&mut self, enabled: bool) {
        self.acls_enabled = enabled;
    }

    fn require_acls_enabled(&self) -> Result<(), HdfsError> {
        if self.acls_enabled {
            Ok(())
        } else {
            Err(crate::acl::acl_exception(
                "The ACL operation has been rejected. Support for ACLs has been disabled by setting dfs.namenode.acls.enabled to false.",
            ))
        }
    }

    fn resolve_node_for_read(
        &self,
        path: &str,
    ) -> Result<std::borrow::Cow<'_, crate::namespace::Node>, HdfsError> {
        if let Some(resolved) = crate::snapshot::resolve_snapshot_path(self.ns.namespace(), path)? {
            let temp = match resolved {
                crate::snapshot::ResolvedSnapshot::DotSnapshotDir { root_node, .. } => root_node,
                crate::snapshot::ResolvedSnapshot::Node(snap) => snap.to_temp_node(),
            };
            return Ok(std::borrow::Cow::Owned(temp));
        }
        Ok(std::borrow::Cow::Borrowed(self.ns.node_by_path(path)?))
    }

    /// `ClientProtocol.getAclStatus` (also exposed for WebHDFS).
    pub fn get_acl_status(
        &self,
        path: &str,
    ) -> Result<hdfs_proto::vendor::hadoop::hdfs::AclStatusProto, HdfsError> {
        self.require_readable("getAclStatus")?;
        self.require_acls_enabled()?;
        let node = self.resolve_node_for_read(path)?;
        Ok(crate::acl::acl_status_proto(node.as_ref()))
    }

    /// `ClientProtocol.modifyAclEntries` (also exposed for WebHDFS).
    pub fn modify_acl_entries(
        &mut self,
        path: &str,
        spec: &[hdfs_proto::vendor::hadoop::hdfs::AclEntryProto],
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("modifyAclEntries")?;
        self.require_acls_enabled()?;
        let parsed: Vec<_> = spec
            .iter()
            .map(crate::acl::proto_to_record)
            .collect::<Result<_, _>>()?;
        let node = self.ns.node_by_path(path)?;
        let is_dir = node.kind == crate::namespace::Kind::Directory;
        let (new_mode, feature, full) =
            crate::acl::modify_acl_entries(node.mode, &node.acls, &parsed, is_dir)?;
        self.ns.set_acl(path, new_mode, feature)?;
        Ok(vec![PendingEdit {
            code: OP_SET_ACL,
            body: crate::acl::encode_set_acl_edit(path, &full),
        }])
    }

    /// `ClientProtocol.removeAclEntries` (also exposed for WebHDFS).
    pub fn remove_acl_entries(
        &mut self,
        path: &str,
        spec: &[hdfs_proto::vendor::hadoop::hdfs::AclEntryProto],
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("removeAclEntries")?;
        self.require_acls_enabled()?;
        let parsed: Vec<_> = spec
            .iter()
            .map(crate::acl::proto_to_record)
            .collect::<Result<_, _>>()?;
        let node = self.ns.node_by_path(path)?;
        let is_dir = node.kind == crate::namespace::Kind::Directory;
        let (new_mode, feature, full) =
            crate::acl::remove_acl_entries(node.mode, &node.acls, &parsed, is_dir)?;
        self.ns.set_acl(path, new_mode, feature)?;
        Ok(vec![PendingEdit {
            code: OP_SET_ACL,
            body: crate::acl::encode_set_acl_edit(path, &full),
        }])
    }

    /// `ClientProtocol.removeDefaultAcl` (also exposed for WebHDFS).
    pub fn remove_default_acl(&mut self, path: &str) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("removeDefaultAcl")?;
        self.require_acls_enabled()?;
        let node = self.ns.node_by_path(path)?;
        let is_dir = node.kind == crate::namespace::Kind::Directory;
        let (new_mode, feature, full) =
            crate::acl::remove_default_acl(node.mode, &node.acls, is_dir)?;
        self.ns.set_acl(path, new_mode, feature)?;
        Ok(vec![PendingEdit {
            code: OP_SET_ACL,
            body: crate::acl::encode_set_acl_edit(path, &full),
        }])
    }

    /// `ClientProtocol.removeAcl` (also exposed for WebHDFS).
    pub fn remove_acl(&mut self, path: &str) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("removeAcl")?;
        self.require_acls_enabled()?;
        let node = self.ns.node_by_path(path)?;
        let (new_mode, feature, full) = crate::acl::remove_acl(node.mode, &node.acls);
        self.ns.set_acl(path, new_mode, feature)?;
        Ok(vec![PendingEdit {
            code: OP_SET_ACL,
            body: crate::acl::encode_set_acl_edit(path, &full),
        }])
    }

    /// `ClientProtocol.setAcl` (also exposed for WebHDFS).
    pub fn set_acl(
        &mut self,
        path: &str,
        spec: &[hdfs_proto::vendor::hadoop::hdfs::AclEntryProto],
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("setAcl")?;
        self.require_acls_enabled()?;
        let parsed: Vec<_> = spec
            .iter()
            .map(crate::acl::proto_to_record)
            .collect::<Result<_, _>>()?;
        let node = self.ns.node_by_path(path)?;
        let is_dir = node.kind == crate::namespace::Kind::Directory;
        let (new_mode, feature, full) = crate::acl::set_acl(node.mode, &parsed, is_dir)?;
        self.ns.set_acl(path, new_mode, feature)?;
        Ok(vec![PendingEdit {
            code: OP_SET_ACL,
            body: crate::acl::encode_set_acl_edit(path, &full),
        }])
    }

    fn require_xattrs_enabled(&self) -> Result<(), HdfsError> {
        if self.xattrs_enabled {
            Ok(())
        } else {
            Err(crate::xattr::io_error(
                "The XAttr operation has been rejected. Support for XAttrs has been disabled by setting dfs.namenode.xattrs.enabled to false.",
            ))
        }
    }

    /// `ClientProtocol.setXAttr` (also exposed for WebHDFS).
    pub fn set_xattr(
        &mut self,
        path: &str,
        xattr: &hdfs_proto::vendor::hadoop::hdfs::XAttrProto,
        flag: u32,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("setXAttr")?;
        self.require_xattrs_enabled()?;
        let (clean, is_raw) = crate::encryption::strip_reserved_raw(path);
        let rec = crate::xattr::proto_to_record(xattr)?;
        if rec.namespace == crate::xattr::NS_RAW && !is_raw {
            return Err(crate::encryption::io_error(
                "Attempt to access raw.* XAttr without /.reserved/raw prefix.",
            ));
        }
        if crate::encryption::is_crypto_xattr(rec.namespace, &rec.name) {
            return Err(crate::encryption::io_error(format!(
                "Attempt to set internal crypto XAttr raw.{}.",
                rec.name
            )));
        }
        self.ns.set_xattr(
            clean,
            &rec,
            flag,
            self.max_xattrs_per_inode,
            self.max_xattr_size,
        )?;
        Ok(vec![PendingEdit {
            code: OP_SET_XATTR,
            body: crate::xattr::encode_xattr_edit(clean, &[rec]),
        }])
    }

    /// `ClientProtocol.getXAttrs` (also exposed for WebHDFS).
    pub fn get_xattrs(
        &self,
        path: &str,
        filter: &[hdfs_proto::vendor::hadoop::hdfs::XAttrProto],
    ) -> Result<Vec<hdfs_proto::vendor::hadoop::hdfs::XAttrProto>, HdfsError> {
        self.require_readable("getXAttrs")?;
        self.require_xattrs_enabled()?;
        let (clean, is_raw) = crate::encryption::strip_reserved_raw(path);
        let node = self.resolve_node_for_read(clean)?;
        if filter.is_empty() {
            return Ok(node
                .xattrs
                .iter()
                .filter(|x| {
                    x.namespace != crate::xattr::NS_SYSTEM
                        && (is_raw || x.namespace != crate::xattr::NS_RAW)
                })
                .map(|x| crate::xattr::record_to_proto(x, true))
                .collect());
        }
        let mut out = Vec::new();
        for req in filter {
            let ns = u8::try_from(req.namespace).unwrap_or(255);
            if ns == crate::xattr::NS_RAW && !is_raw {
                continue;
            }
            if let Some(found) = node
                .xattrs
                .iter()
                .find(|x| x.namespace == ns && x.name == req.name)
            {
                out.push(crate::xattr::record_to_proto(found, true));
            }
        }
        Ok(out)
    }

    /// `ClientProtocol.listXAttrs` (also exposed for WebHDFS).
    pub fn list_xattrs(
        &self,
        path: &str,
    ) -> Result<Vec<hdfs_proto::vendor::hadoop::hdfs::XAttrProto>, HdfsError> {
        self.require_readable("listXAttrs")?;
        self.require_xattrs_enabled()?;
        let (clean, is_raw) = crate::encryption::strip_reserved_raw(path);
        let node = self.resolve_node_for_read(clean)?;
        Ok(node
            .xattrs
            .iter()
            .filter(|x| {
                x.namespace != crate::xattr::NS_SYSTEM
                    && (is_raw || x.namespace != crate::xattr::NS_RAW)
            })
            .map(|x| crate::xattr::record_to_proto(x, false))
            .collect())
    }

    /// `ClientProtocol.removeXAttr` (also exposed for WebHDFS).
    pub fn remove_xattr(
        &mut self,
        path: &str,
        xattr: &hdfs_proto::vendor::hadoop::hdfs::XAttrProto,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("removeXAttr")?;
        self.require_xattrs_enabled()?;
        let (clean, is_raw) = crate::encryption::strip_reserved_raw(path);
        let rec = crate::xattr::proto_to_record(xattr)?;
        if rec.namespace == crate::xattr::NS_RAW && !is_raw {
            return Err(crate::encryption::io_error(
                "Attempt to access raw.* XAttr without /.reserved/raw prefix.",
            ));
        }
        if crate::encryption::is_crypto_xattr(rec.namespace, &rec.name) {
            return Err(crate::encryption::io_error(format!(
                "Attempt to remove internal crypto XAttr raw.{}.",
                rec.name
            )));
        }
        self.ns.remove_xattr(clean, rec.namespace, &rec.name)?;
        Ok(vec![PendingEdit {
            code: OP_REMOVE_XATTR,
            body: crate::xattr::encode_xattr_edit(clean, &[rec]),
        }])
    }

    /// `ClientProtocol.allowSnapshot` (also exposed for WebHDFS).
    pub fn allow_snapshot(&mut self, root: &str) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("allowSnapshot")?;
        self.ns.allow_snapshot(root)?;
        Ok(vec![PendingEdit {
            code: OP_ALLOW_SNAPSHOT,
            body: crate::snapshot::encode_allow_snapshot(root),
        }])
    }

    /// `ClientProtocol.disallowSnapshot` (also exposed for WebHDFS).
    pub fn disallow_snapshot(&mut self, root: &str) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("disallowSnapshot")?;
        self.ns.disallow_snapshot(root)?;
        Ok(vec![PendingEdit {
            code: OP_DISALLOW_SNAPSHOT,
            body: crate::snapshot::encode_disallow_snapshot(root),
        }])
    }

    /// `ClientProtocol.createSnapshot` (also exposed for WebHDFS).
    pub fn create_snapshot(
        &mut self,
        root: &str,
        name: Option<&str>,
    ) -> Result<(String, Vec<PendingEdit>), HdfsError> {
        self.require_active("createSnapshot")?;
        self.touch_clock();
        let mtime = self.now_ms();
        let snap_name = match name.filter(|s| !s.is_empty()) {
            Some(s) => s.to_string(),
            None => crate::snapshot::default_snapshot_name(mtime),
        };
        let snap_path = self.ns.create_snapshot(root, &snap_name, mtime)?;
        Ok((
            snap_path,
            vec![PendingEdit {
                code: OP_CREATE_SNAPSHOT,
                body: crate::snapshot::encode_create_snapshot(root, &snap_name, mtime),
            }],
        ))
    }

    /// `ClientProtocol.deleteSnapshot` (also exposed for WebHDFS).
    pub fn delete_snapshot(
        &mut self,
        root: &str,
        name: &str,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("deleteSnapshot")?;
        self.touch_clock();
        let mtime = self.now_ms();
        self.ns.delete_snapshot(root, name)?;
        Ok(vec![PendingEdit {
            code: OP_DELETE_SNAPSHOT,
            body: crate::snapshot::encode_delete_snapshot(root, name, mtime),
        }])
    }

    /// `ClientProtocol.renameSnapshot` (also exposed for WebHDFS).
    pub fn rename_snapshot(
        &mut self,
        root: &str,
        old_name: &str,
        new_name: &str,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("renameSnapshot")?;
        self.touch_clock();
        let mtime = self.now_ms();
        self.ns.rename_snapshot(root, old_name, new_name)?;
        Ok(vec![PendingEdit {
            code: OP_RENAME_SNAPSHOT,
            body: crate::snapshot::encode_rename_snapshot(root, old_name, new_name, mtime),
        }])
    }

    /// `ClientProtocol.getSnapshottableDirListing` (also exposed for WebHDFS).
    pub fn get_snapshottable_dir_listing(
        &self,
    ) -> Result<hdfs_proto::vendor::hadoop::hdfs::SnapshottableDirectoryListingProto, HdfsError>
    {
        self.require_readable("getSnapshottableDirListing")?;
        Ok(crate::snapshot::snapshottable_dir_listing(
            self.ns.namespace(),
        ))
    }

    /// `ClientProtocol.getSnapshotListing` (also exposed for WebHDFS).
    pub fn get_snapshot_listing(
        &self,
        root: &str,
    ) -> Result<hdfs_proto::vendor::hadoop::hdfs::SnapshotListingProto, HdfsError> {
        self.require_readable("getSnapshotListing")?;
        crate::snapshot::snapshot_listing(self.ns.namespace(), root)
    }

    /// `ClientProtocol.getSnapshotDiffReport` (also exposed for WebHDFS).
    pub fn get_snapshot_diff_report(
        &self,
        root: &str,
        from_snapshot: &str,
        to_snapshot: &str,
    ) -> Result<hdfs_proto::vendor::hadoop::hdfs::SnapshotDiffReportProto, HdfsError> {
        self.require_readable("getSnapshotDiffReport")?;
        crate::snapshot::diff_report(self.ns.namespace(), root, from_snapshot, to_snapshot)
    }

    /// `ClientProtocol.getSnapshotDiffReportListing` (also exposed for WebHDFS).
    pub fn get_snapshot_diff_report_listing(
        &self,
        root: &str,
        from_snapshot: &str,
        to_snapshot: &str,
        cursor: Option<&hdfs_proto::vendor::hadoop::hdfs::SnapshotDiffReportCursorProto>,
    ) -> Result<hdfs_proto::vendor::hadoop::hdfs::SnapshotDiffReportListingProto, HdfsError> {
        self.require_readable("getSnapshotDiffReportListing")?;
        crate::snapshot::diff_report_listing(
            self.ns.namespace(),
            root,
            from_snapshot,
            to_snapshot,
            cursor,
        )
    }

    /// Counts of (snapshottable directories, total snapshots) for JMX / web UI.
    #[must_use]
    pub fn snapshot_summary_counts(&self) -> (usize, usize) {
        let dirs = self.ns.namespace().snapshottable_dirs();
        let snaps: usize = dirs.iter().map(|(_, n)| n.snapshots.len()).sum();
        (dirs.len(), snaps)
    }

    /// Snapshot JMX arrays (SnapshottableDirectories, Snapshots) for web UI / JMX.
    #[must_use]
    pub fn snapshot_jmx_entries(&self) -> (Vec<SnapshotDirJmx>, Vec<SnapshotItemJmx>) {
        let dirs = self.ns.namespace().snapshottable_dirs();
        let mut dir_rows = Vec::with_capacity(dirs.len());
        let mut snap_rows = Vec::new();
        for (path, node) in dirs {
            dir_rows.push(SnapshotDirJmx {
                path: path.clone(),
                snapshot_number: node.snapshots.len(),
                snapshot_quota: crate::snapshot::SNAPSHOT_QUOTA_DEFAULT,
                modification_time: node.mtime,
                permission: format!("{:o}", node.mode & 0o7777),
                owner: node.user.clone(),
                group: node.group.clone(),
            });
            for snap in &node.snapshots {
                let snap_dir = if path == "/" {
                    format!("/.snapshot/{}", snap.name)
                } else {
                    format!("{path}/.snapshot/{}", snap.name)
                };
                snap_rows.push(SnapshotItemJmx {
                    snapshot_id: snap.id,
                    snapshot_directory: snap_dir,
                    modification_time: snap.mtime,
                });
            }
        }
        (dir_rows, snap_rows)
    }

    /// Snapshot-only content summary (length, files, dirs, space) for `path`.
    #[must_use]
    pub fn snapshot_content_summary(&self, path: &str) -> (u64, u64, u64, u64) {
        let Ok(Some(id)) = self.ns.namespace().lookup(path) else {
            return (0, 0, 0, 0);
        };
        self.ns.snapshot_content_summary_subtree(id)
    }

    pub fn set_owner(
        &mut self,
        path: &str,
        user: Option<&str>,
        group: Option<&str>,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("setOwner")?;
        let user = user.filter(|s| !s.is_empty());
        let group = group.filter(|s| !s.is_empty());
        self.ns.set_owner_optional(path, user, group)?;
        if user.is_none() && group.is_none() {
            return Ok(Vec::new());
        }
        let mut body = Vec::new();
        put_utf8(&mut body, path);
        put_utf8(&mut body, user.unwrap_or(""));
        put_utf8(&mut body, group.unwrap_or(""));
        Ok(vec![PendingEdit {
            code: OP_SET_OWNER,
            body,
        }])
    }

    pub(crate) fn append(
        &mut self,
        path: &str,
        client: &str,
        machine: &str,
        new_block: bool,
    ) -> Result<
        (
            Option<crate::client::AppendBlock>,
            crate::client::FileInfo,
            Vec<PendingEdit>,
        ),
        HdfsError,
    > {
        self.require_active("append")?;
        self.touch_clock();
        let (located, info) = self.ns.append(path, client, machine, new_block)?;
        let mut body = Vec::new();
        put_utf8(&mut body, path);
        put_utf8(&mut body, client);
        put_utf8(&mut body, machine);
        body.push(u8::from(new_block));
        put_absent_rpc_ids(&mut body);
        Ok((
            located,
            info,
            vec![PendingEdit {
                code: OP_APPEND,
                body,
            }],
        ))
    }

    pub fn truncate(
        &mut self,
        path: &str,
        new_length: u64,
        client: &str,
        machine: &str,
    ) -> Result<(bool, Vec<PendingEdit>), HdfsError> {
        self.require_active("truncate")?;
        self.touch_clock();
        let outcome = match self.ns.truncate(path, new_length, client, machine)? {
            crate::client::TruncateAction::AlreadyAtLength => return Ok((true, Vec::new())),
            crate::client::TruncateAction::AlreadyInProgress => return Ok((false, Vec::new())),
            crate::client::TruncateAction::Apply(outcome) => outcome,
        };
        let mut body = Vec::new();
        put_utf8(&mut body, path);
        put_utf8(&mut body, client);
        put_utf8(&mut body, machine);
        body.extend_from_slice(&new_length.to_be_bytes());
        body.extend_from_slice(&outcome.mtime.to_be_bytes());
        if let Some(tb) = &outcome.truncate_block {
            put_vint(&mut body, 1);
            body.extend_from_slice(&tb.id.to_be_bytes());
            put_vint(&mut body, tb.num_bytes as i64);
            put_vint(&mut body, tb.gen_stamp as i64);
        } else {
            // On a block boundary, TruncateOp writes 0 blocks in the compact block array.
            put_vint(&mut body, 0);
        }
        Ok((
            outcome.ready,
            vec![PendingEdit {
                code: OP_TRUNCATE,
                body,
            }],
        ))
    }

    pub fn concat(
        &mut self,
        target: &str,
        sources: &[String],
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("concat")?;
        self.touch_clock();
        let mtime = self.ns.concat(target, sources)?;
        let mut body = Vec::new();
        put_utf8(&mut body, target);
        body.extend_from_slice(&(sources.len() as u32).to_be_bytes());
        for src in sources {
            put_utf8(&mut body, src);
        }
        body.extend_from_slice(&mtime.to_be_bytes());
        put_absent_rpc_ids(&mut body);
        Ok(vec![PendingEdit {
            code: OP_CONCAT_DELETE,
            body,
        }])
    }

    pub fn set_exclude_file(&mut self, path: PathBuf) {
        self.exclude_file = Some(path);
    }

    pub fn set_include_file(&mut self, path: PathBuf) {
        self.include_file = Some(path);
        let _ = self.reload_includes();
    }

    pub fn set_hosts_provider(&mut self, classname: String) {
        self.hosts_provider = Some(classname);
        if self.include_file.is_some() {
            let _ = self.reload_includes();
        }
    }

    /// `ClientProtocol.reportBadBlocks` and `DatanodeProtocol.reportBadBlocks`.
    pub fn report_bad_blocks(
        &mut self,
        reports: &[(u64, Option<u64>, Vec<String>)],
    ) -> Result<(), HdfsError> {
        self.require_active("reportBadBlocks")?;
        self.touch_clock();
        self.ns.report_bad_blocks(reports);
        Ok(())
    }

    /// `DatanodeProtocol.errorReport`.
    pub fn error_report(&mut self, uuid: &str, code: u32, message: &str) -> Result<(), HdfsError> {
        self.require_active("errorReport")?;
        self.touch_clock();
        self.ns.error_report(uuid, code, message);
        Ok(())
    }

    /// Hadoop 3.5.0 NameNode reconfigurable properties supported by hdfs-rs.
    pub const RECONFIGURABLE_PROPERTIES: &'static [&'static str] = &[
        "dfs.heartbeat.interval",
        "dfs.namenode.heartbeat.recheck-interval",
        "dfs.namenode.reconstruction.pending.timeout-sec",
        "dfs.namenode.maintenance.replication.min",
        "dfs.namenode.safemode.min.datanodes",
    ];

    /// `ReconfigurationProtocol.startReconfiguration`.
    pub fn start_reconfiguration(&mut self) -> Result<(), HdfsError> {
        let now = wall_ms() as i64;
        self.reconfig_start_ms = now;
        self.reconfig_changes.clear();
        // Reload hosts file if configured as part of reconfiguration.
        if self.include_file.is_some() {
            if let Err(err) = self.reload_includes() {
                self.reconfig_changes.push((
                    "dfs.hosts".into(),
                    String::new(),
                    None,
                    Some(err.to_string()),
                ));
            }
        }
        self.reconfig_end_ms = Some(wall_ms() as i64);
        Ok(())
    }

    /// `ReconfigurationProtocol.getReconfigurationStatus`.
    #[must_use]
    #[allow(clippy::type_complexity)]
    pub fn reconfiguration_status(
        &self,
    ) -> (
        i64,
        Option<i64>,
        &[(String, String, Option<String>, Option<String>)],
    ) {
        (
            self.reconfig_start_ms,
            self.reconfig_end_ms,
            &self.reconfig_changes,
        )
    }

    /// `RefreshAuthorizationPolicyProtocol.refreshServiceAcl`.
    /// Matches Hadoop 3.5.0 NameNodeRpcServer.refreshServiceAcl when
    /// `hadoop.security.authorization` is disabled.
    pub fn refresh_service_acl(&mut self) -> Result<(), HdfsError> {
        self.service_acl_refreshes = self.service_acl_refreshes.saturating_add(1);
        Err(HdfsError::Remote {
            class: "java.io.IOException".into(),
            message: "Service Level Authorization not enabled!".into(),
        })
    }

    /// `RefreshUserMappingsProtocol.refreshUserToGroupsMappings`.
    /// Clears the NameNode's cached user-to-groups mapping so subsequent
    /// lookups re-resolve Unix groups from the host.
    pub fn refresh_user_to_groups_mappings(&mut self) -> Result<(), HdfsError> {
        self.user_to_groups_refreshes = self.user_to_groups_refreshes.saturating_add(1);
        crate::security::clear_group_cache();
        Ok(())
    }

    /// `RefreshUserMappingsProtocol.refreshSuperUserGroupsConfiguration`.
    /// Clears the group cache; when running under HA `Service`, `ha.rs` also
    /// reloads `dfs.permissions.superusergroup` from the configured site files.
    pub fn refresh_super_user_groups_configuration(&mut self) -> Result<(), HdfsError> {
        self.superuser_groups_refreshes = self.superuser_groups_refreshes.saturating_add(1);
        crate::security::clear_group_cache();
        Ok(())
    }

    /// `RefreshCallQueueProtocol.refreshCallQueue`.
    /// hdfs-rs does not implement a reloadable Hadoop FairCallQueue.
    pub fn refresh_call_queue(&mut self) -> Result<(), HdfsError> {
        self.call_queue_refreshes = self.call_queue_refreshes.saturating_add(1);
        Err(HdfsError::Remote {
            class: "java.lang.UnsupportedOperationException".into(),
            message: "refreshCallQueue is not supported: hdfs-rs does not implement a reloadable call queue".into(),
        })
    }

    /// `GenericRefreshProtocol.refresh`: dispatch by identifier to registered
    /// NameNode refresh handlers, matching Hadoop 3.5.0 `RefreshRegistry`.
    pub fn generic_refresh(
        &mut self,
        identifier: &str,
        _args: &[String],
    ) -> Vec<(i32, String, String)> {
        self.generic_refreshes = self.generic_refreshes.saturating_add(1);
        let sender = "NameNode".to_string();
        match identifier {
            "dfs.hosts" | "hosts" => {
                let inc = if self.include_file.is_some() {
                    self.reload_includes()
                } else {
                    Ok(())
                };
                match inc {
                    Ok(()) => vec![(0, "Reloaded hosts configuration".into(), sender)],
                    Err(err) => vec![(1, err.to_string(), sender)],
                }
            }
            "serviceAcl" => match self.refresh_service_acl() {
                Ok(()) => vec![(
                    0,
                    "Refreshed service-level authorization policy".into(),
                    sender,
                )],
                Err(err) => vec![(1, err.to_string(), sender)],
            },
            "userToGroupsMappings" => match self.refresh_user_to_groups_mappings() {
                Ok(()) => vec![(0, "Refreshed user-to-groups mappings".into(), sender)],
                Err(err) => vec![(1, err.to_string(), sender)],
            },
            "superUserGroupsConfiguration" => {
                match self.refresh_super_user_groups_configuration() {
                    Ok(()) => vec![(0, "Refreshed superuser groups configuration".into(), sender)],
                    Err(err) => vec![(1, err.to_string(), sender)],
                }
            }
            "callQueue" => match self.refresh_call_queue() {
                Ok(()) => vec![(0, "Refreshed call queue".into(), sender)],
                Err(err) => vec![(1, err.to_string(), sender)],
            },
            other => vec![(
                -1,
                format!("Identifier '{other}' is not registered"),
                sender,
            )],
        }
    }

    #[must_use]
    pub fn runtime_refresh_counts(&self) -> (u64, u64, u64, u64, u64) {
        (
            self.service_acl_refreshes,
            self.user_to_groups_refreshes,
            self.superuser_groups_refreshes,
            self.call_queue_refreshes,
            self.generic_refreshes,
        )
    }

    /// `ClientProtocol.listOpenFiles`.
    #[allow(clippy::type_complexity)]
    pub fn list_open_files(
        &self,
        prev_id: i64,
        blocking_decommission: bool,
        path_prefix: Option<&str>,
    ) -> Result<(Vec<(i64, String, String, String)>, bool), HdfsError> {
        self.require_readable("listOpenFiles")?;
        Ok(self
            .ns
            .list_open_files(prev_id, blocking_decommission, path_prefix))
    }

    /// `ClientProtocol.metaSave`: write a metadata diagnostic snapshot into
    /// `HADOOP_LOG_DIR` (or `name_dir` / temp dir fallback). Rejects path
    /// separators and `..` to prevent directory traversal.
    pub fn meta_save(&self, filename: &str) -> Result<PathBuf, HdfsError> {
        self.require_active("metaSave")?;
        let trimmed = filename.trim();
        if trimmed.is_empty()
            || trimmed.contains('/')
            || trimmed.contains('\\')
            || trimmed.contains("..")
        {
            return Err(HdfsError::Protocol(format!(
                "invalid metasave filename: {filename:?}"
            )));
        }
        let dir = std::env::var("HADOOP_LOG_DIR")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .map(PathBuf::from)
            .or_else(|| self.name_dir.clone())
            .unwrap_or_else(std::env::temp_dir);
        std::fs::create_dir_all(&dir).map_err(|err| HdfsError::Protocol(err.to_string()))?;
        let path = dir.join(trimmed);
        let report = self.ns.meta_save_report();
        std::fs::write(&path, report).map_err(|err| HdfsError::Protocol(err.to_string()))?;
        Ok(path)
    }

    pub(crate) fn set_placement_storages(
        &mut self,
        uuid: &str,
        remaining: Vec<u64>,
        by_storage: BTreeMap<String, u64>,
    ) {
        self.ns.set_placement_storages(uuid, remaining, by_storage);
    }

    pub(crate) fn default_webhdfs_block_size(&self) -> u64 {
        self.ns.default_block_size()
    }

    pub(crate) fn set_min_blocks_for_write(&mut self, min: u64) {
        self.ns.set_min_blocks_for_write(min);
    }

    pub fn set_min_maintenance_replication(&mut self, min_repl: u32) {
        self.ns.set_min_maintenance_replication(min_repl);
    }

    pub fn set_wall_clock_ms(&mut self, wall_ms: Option<u64>) {
        self.ns.set_wall_clock_ms(wall_ms);
    }

    #[must_use]
    pub fn admin_node_counts(&self) -> crate::blockmap::AdminNodeCounts {
        self.ns.admin_node_counts()
    }

    #[must_use]
    pub fn node_upgrade_domain(&self, uuid: &str) -> Option<String> {
        let addr = self.nodes.get(uuid)?;
        self.includes
            .upgrade_domain_for(&addr.host, &addr.ip, addr.xfer)
            .map(ToString::to_string)
    }

    /// Re-read `dfs.hosts.exclude` the way `HostsFileReader.readFileToSet`
    /// does: split on whitespace, and a `#` token starts a comment.
    pub fn exclude_hosts(&self) -> Result<Vec<String>, HdfsError> {
        let Some(path) = &self.exclude_file else {
            return Ok(Vec::new());
        };
        crate::hosts::read_hosts_file(path)
    }

    /// Re-read `dfs.hosts`. An unset path leaves the include set empty.
    pub fn reload_includes(&mut self) -> Result<(), HdfsError> {
        let Some(path) = &self.include_file else {
            self.includes = crate::hosts::LoadedHosts::default();
            self.include_unreadable = false;
            return Ok(());
        };
        let force_json = crate::hosts::is_combined_provider(self.hosts_provider.as_deref());
        match crate::hosts::load_hosts_file(path, force_json) {
            Ok(loaded) => {
                self.includes = loaded;
                self.include_unreadable = false;
                Ok(())
            }
            Err(err) => {
                self.includes = crate::hosts::LoadedHosts::default();
                self.include_unreadable = true;
                Err(err)
            }
        }
    }

    pub fn refresh_nodes(&mut self, exclude: &[String]) -> Result<(), HdfsError> {
        self.require_active("refreshNodes")?;
        self.reload_includes()?;
        let uuids: Vec<String> = self.nodes.keys().cloned().collect();
        let mut matched = Vec::new();
        let mut maintenance = Vec::new();
        let mut allowed = Vec::new();
        for uuid in &uuids {
            if !self.node_is_included(uuid) {
                self.disallowed.insert(uuid.clone());
                continue;
            }
            allowed.push(uuid.clone());
            let addr = self.nodes.get(uuid);
            let listed_exclude = exclude.iter().any(|item| {
                let host = item.split(':').next().unwrap_or(item);
                host == uuid || addr.is_some_and(|addr| host == addr.host || host == addr.ip)
            });
            let combined_admin = addr.and_then(|a| self.includes.admin_for(&a.host, &a.ip, a.xfer));
            if listed_exclude
                || matches!(
                    combined_admin,
                    Some((crate::hosts::ConfiguredAdminState::Decommissioned, _))
                )
            {
                matched.push(uuid.clone());
            } else if let Some((crate::hosts::ConfiguredAdminState::InMaintenance, exp)) =
                combined_admin
            {
                maintenance.push((uuid.clone(), exp));
            }
        }
        self.ns
            .refresh_nodes_with_maintenance(&allowed, &matched, &maintenance);
        Ok(())
    }

    fn require_included(
        &self,
        uuid: &str,
        host: &str,
        ip: &str,
        xfer: u32,
    ) -> Result<(), HdfsError> {
        if self.addr_is_included(host, ip, xfer) {
            return Ok(());
        }
        Err(crate::hosts::disallowed_error(uuid, host, ip))
    }

    fn node_is_included(&self, uuid: &str) -> bool {
        if let Some(addr) = self.nodes.get(uuid) {
            return self.addr_is_included(&addr.host, &addr.ip, addr.xfer);
        }
        if self.include_file.is_none() {
            return true;
        }
        if self.include_unreadable {
            return false;
        }
        self.includes.is_included(uuid, uuid, 0)
    }

    fn addr_is_included(&self, host: &str, ip: &str, xfer: u32) -> bool {
        if self.include_file.is_none() {
            return true;
        }
        if self.include_unreadable {
            return false;
        }
        self.includes.is_included(host, ip, xfer)
    }

    pub fn admin_state(&self, uuid: &str) -> i32 {
        self.ns.admin_state(uuid).proto()
    }

    pub(crate) fn reader_block_locations(
        &self,
        path: &str,
    ) -> Result<crate::client::ReaderBlockLocations, HdfsError> {
        self.ns.reader_block_locations(path)
    }

    #[must_use]
    pub(crate) fn reader_holders(&self, block: u64) -> Vec<String> {
        self.ns.reader_holders(block)
    }

    #[must_use]
    pub(crate) fn block_holders(&self, block: u64) -> Vec<String> {
        self.ns.holders(block)
    }

    pub fn is_file_closed(&self, src: &str) -> Result<bool, HdfsError> {
        self.require_readable("isFileClosed")?;
        if let Some(resolved) = crate::snapshot::resolve_snapshot_path(self.ns.namespace(), src)? {
            return match resolved {
                crate::snapshot::ResolvedSnapshot::Node(snap)
                    if snap.kind == crate::namespace::Kind::File =>
                {
                    Ok(true)
                }
                _ => Err(HdfsError::Remote {
                    class: "java.io.FileNotFoundException".into(),
                    message: format!("Path is not a file: {src}"),
                }),
            };
        }
        let Some(id) = self.ns.namespace().lookup(src)? else {
            return Err(HdfsError::Remote {
                class: "java.io.FileNotFoundException".into(),
                message: format!("File does not exist: {src}"),
            });
        };
        let node = self.ns.namespace().node(id)?;
        if node.kind != crate::namespace::Kind::File {
            return Err(HdfsError::Remote {
                class: "java.io.FileNotFoundException".into(),
                message: format!("Path is not a file: {src}"),
            });
        }
        Ok(!node
            .client_name
            .as_deref()
            .is_some_and(|holder| !holder.is_empty()))
    }

    #[must_use]
    pub fn block_corrupt(&self, block: u64) -> bool {
        self.ns.block_corrupt(block)
    }

    #[must_use]
    pub fn replica_census(&self, block: u64) -> crate::blockmap::ReplicaCensus {
        self.ns.replica_census(block)
    }

    #[must_use]
    pub fn replica_corrupt(&self, block: u64, uuid: &str) -> bool {
        self.ns.replica_corrupt(block, uuid)
    }

    #[must_use]
    pub fn replica_excess(&self, block: u64, uuid: &str) -> bool {
        self.ns.replica_excess(block, uuid)
    }

    /// Path of the file that currently owns `block`, if any.
    #[must_use]
    pub(crate) fn path_for_block(&self, block: u64) -> Option<String> {
        let ns = self.ns.namespace();
        for (id, node) in &ns.nodes {
            if node.blocks.iter().any(|meta| meta.id == block) {
                return ns.full_path(*id).ok();
            }
        }
        None
    }

    #[must_use]
    pub fn configured_defaults(&self) -> crate::client::ServerDefaults {
        self.ns.configured_defaults()
    }

    /// Install loaded `HdfsSettings` so `getServerDefaults`, `create`, and
    /// `/fsck` use `dfs.replication`, `dfs.blocksize`, and checksum settings.
    pub fn apply_settings(&mut self, settings: &hdfs_config::HdfsSettings) {
        self.ns.set_server_defaults(crate::client::ServerDefaults {
            replication: settings.dfs_replication,
            block_size: settings.dfs_blocksize,
            bytes_per_checksum: settings.dfs_bytes_per_checksum,
            checksum_type: settings.dfs_checksum_type.clone(),
        });
    }

    pub fn block_meta(&self, block: u64) -> (u64, u64) {
        self.ns.block_meta(block)
    }

    #[must_use]
    pub fn storage_id(&self, uuid: &str) -> Option<String> {
        self.ns.storage_id(uuid)
    }

    pub fn set_datanode_storage_types(
        &mut self,
        uuid: &str,
        storages: Vec<(String, crate::storage_policy::StorageType)>,
    ) {
        self.ns.set_datanode_storage_types(uuid, storages);
    }

    #[must_use]
    pub fn storage_type(&self, uuid: &str) -> crate::storage_policy::StorageType {
        self.ns.storage_type_of(uuid)
    }

    #[must_use]
    pub fn block_replication(&self, block: u64) -> Option<u32> {
        self.ns.block_replication(block)
    }

    #[must_use]
    pub fn block_complete(&self, block: u64) -> Option<bool> {
        self.ns.block_complete(block)
    }

    pub fn set_heartbeat_timing(&mut self, recheck_ms: u64, heartbeat_sec: u64) {
        self.ns.set_heartbeat_timing(recheck_ms, heartbeat_sec);
    }

    pub fn set_invalidate_limit(&mut self, limit: usize) {
        self.ns.set_invalidate_limit(limit);
    }

    pub fn set_pending_timeout_ms(&mut self, pending_ms: u64) {
        self.ns.set_pending_timeout_ms(pending_ms);
    }

    pub fn deleted(
        &mut self,
        uuid: &str,
        storage: &str,
        block: u64,
        bytes: u64,
        stamp: u64,
    ) -> Result<(), HdfsError> {
        self.pending.retain(|report| {
            !(report.uuid == uuid
                && report.block == block
                && (storage.is_empty() || report.storage == storage)
                && (stamp == 0 || report.stamp <= stamp))
        });
        self.ns.block_deleted(uuid, storage, block, bytes, stamp)
    }

    pub fn full_report(
        &mut self,
        uuid: &str,
        storage: &str,
        blocks: &[(u64, u64, u64)],
    ) -> Result<(), HdfsError> {
        if self.role == ProcessRole::Active {
            tracing::info!(
                datanode = uuid,
                storage,
                blocks = blocks.len(),
                "full block report"
            );
            return self.ns.block_report(uuid, storage, blocks);
        }
        let mut apply = Vec::new();
        for &(block, bytes, stamp) in blocks {
            let future = stamp > self.ns.generation_stamp();
            let inconsistent = self.ns.stamp_conflicts(block, bytes, stamp);
            if future || inconsistent {
                self.ns.note_impending_stamp(stamp);
                self.pending.push(QueuedReport {
                    uuid: uuid.to_string(),
                    storage: storage.to_string(),
                    block,
                    bytes,
                    stamp,
                });
            } else {
                apply.push((block, bytes, stamp));
            }
        }
        if !apply.is_empty() || blocks.is_empty() {
            self.ns.block_report(uuid, storage, &apply)?;
        }
        Ok(())
    }

    #[must_use]
    pub fn holders(&self, block: u64) -> Vec<String> {
        self.ns.holders(block)
    }

    #[must_use]
    pub fn blocks_on_node(&self, uuid: &str) -> Vec<u64> {
        self.ns.blocks_on_node(uuid)
    }

    /// Resolve a `NamenodeProtocol.getBlocks` DataNode id to a registered uuid.
    #[must_use]
    pub fn datanode_uuid_for(&self, uuid: &str, ip: &str, xfer: u32) -> Option<String> {
        if !uuid.is_empty() && (self.nodes.contains_key(uuid) || self.ns.node_alive(uuid)) {
            return Some(uuid.to_string());
        }
        self.nodes.iter().find_map(|(id, addr)| {
            if addr.xfer == xfer && (addr.ip == ip || addr.host == ip) {
                Some(id.clone())
            } else {
                None
            }
        })
    }

    /// Hadoop 3.5.0 `BlockManager.getBlocksWithLocations`.
    pub fn get_blocks(
        &self,
        uuid: &str,
        size: u64,
        min_block_size: u64,
    ) -> Result<Vec<LocatedBlocksOnNode>, HdfsError> {
        self.require_readable("getBlocks")?;
        if self.in_safemode() {
            return Err(HdfsError::Remote {
                class: "org.apache.hadoop.hdfs.server.namenode.SafeModeException".into(),
                message: "Cannot execute getBlocks".into(),
            });
        }
        if size == 0 {
            return Err(HdfsError::Remote {
                class: "java.lang.IllegalArgumentException".into(),
                message: "Unexpected not positive size: 0".into(),
            });
        }
        if self.node(uuid).is_none() && !self.ns.node_alive(uuid) {
            return Err(HdfsError::Remote {
                class: "org.apache.hadoop.HadoopIllegalArgumentException".into(),
                message: format!("Datanode {uuid} not found."),
            });
        }
        let mut total = 0u64;
        let mut out = Vec::new();
        for block in self.blocks_on_node(uuid) {
            if self.block_complete(block) != Some(true) {
                continue;
            }
            let (bytes, stamp) = self.block_meta(block);
            if bytes < min_block_size {
                continue;
            }
            let holders = self.holders(block);
            if holders.is_empty() {
                continue;
            }
            total = total.saturating_add(bytes);
            out.push(LocatedBlocksOnNode {
                block_id: block,
                bytes,
                generation: stamp,
                holders,
            });
            if total >= size {
                break;
            }
        }
        Ok(out)
    }

    /// Hadoop 3.5.0 `DatanodeManager.setBalancerBandwidth`.
    pub fn set_balancer_bandwidth(&mut self, bandwidth: i64) -> Result<(), HdfsError> {
        self.require_active("setBalancerBandwidth")?;
        const MAX_BANDWIDTH_PER_DATANODE: i64 = 1_099_511_627_776;
        if bandwidth > MAX_BANDWIDTH_PER_DATANODE {
            return Err(HdfsError::Remote {
                class: "java.lang.IllegalArgumentException".into(),
                message: format!(
                    "Bandwidth should not exceed maximum limit {MAX_BANDWIDTH_PER_DATANODE} bytes per second"
                ),
            });
        }
        if bandwidth < 0 {
            return Err(HdfsError::Remote {
                class: "java.lang.IllegalArgumentException".into(),
                message: "Bandwidth should be a non-negative integer".into(),
            });
        }
        let value = bandwidth as u64;
        let uuids: Vec<String> = self.nodes.keys().cloned().collect();
        for uuid in uuids {
            self.balancer_bandwidth.insert(uuid, value);
        }
        Ok(())
    }

    /// Take the pending balancer bandwidth for one DataNode heartbeat.
    pub fn take_balancer_bandwidth(&mut self, uuid: &str) -> Option<u64> {
        self.balancer_bandwidth
            .remove(uuid)
            .filter(|value| *value > 0)
    }

    pub fn tick_leases(&mut self) -> Vec<PendingEdit> {
        self.touch_clock();
        match self.ns.check_hard_leases() {
            Ok(edits) => edits.into_iter().map(lease_edit).collect(),
            Err(err) => {
                tracing::warn!(%err, "lease monitor could not release an expired lease");
                Vec::new()
            }
        }
    }

    /// Hadoop 3.5.0 `FSNamesystem.renewLease`. Unknown holders succeed.
    pub fn renew_lease(&mut self, client: &str) -> Result<(), HdfsError> {
        self.require_active("renewLease")?;
        self.touch_clock();
        self.ns.renew_lease(client)
    }

    /// Hadoop 3.5.0 `FSNamesystem.fsync`: persist the open file's block list
    /// (`FSDirWriteFileOp.persistBlocks` / `OP_UPDATE_BLOCKS`) and, when
    /// `last_block_length > 0`, record the client's last-block length.
    pub fn fsync(
        &mut self,
        path: &str,
        client: &str,
        last_block_length: i64,
        file_id: u64,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("fsync")?;
        self.touch_clock();
        self.ns.fsync(path, client, last_block_length, file_id)?;
        let blocks = self.ns.file_blocks(path)?;
        Ok(vec![PendingEdit {
            code: OP_UPDATE_BLOCKS,
            body: update_blocks_body(path, &blocks),
        }])
    }

    #[must_use]
    pub fn lease_last(&self, holder: &str) -> Option<u64> {
        self.ns.lease_last(holder)
    }

    #[must_use]
    pub fn fs_stats(&self) -> crate::client::FsStats {
        self.ns.fs_stats()
    }

    pub fn recover_lease(
        &mut self,
        path: &str,
        holder: &str,
    ) -> Result<(bool, Vec<PendingEdit>), HdfsError> {
        self.require_active("recoverLease")?;
        self.touch_clock();
        let (closed, edits) = self.ns.recover_lease(path, holder)?;
        Ok((closed, edits.into_iter().map(lease_edit).collect()))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn commit_block_synchronization(
        &mut self,
        block_id: u64,
        new_stamp: u64,
        new_length: u64,
        close_file: bool,
        delete_block: bool,
        new_targets: &[String],
        new_storages: &[String],
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("commitBlockSynchronization")?;
        let edits = self.ns.commit_block_synchronization(
            block_id,
            new_stamp,
            new_length,
            close_file,
            delete_block,
            new_targets,
            new_storages,
        )?;
        Ok(edits.into_iter().map(lease_edit).collect())
    }

    pub fn take_block_recoveries(&mut self, uuid: &str) -> Vec<crate::client::BlockRecovery> {
        if self.role != ProcessRole::Active {
            return Vec::new();
        }
        self.ns.take_block_recoveries(uuid)
    }

    /// Incremental received block. On standby, a future stamp is queued.
    pub fn received(
        &mut self,
        uuid: &str,
        storage: &str,
        block: u64,
        bytes: u64,
        stamp: u64,
    ) -> Result<(), HdfsError> {
        if self.role != ProcessRole::Active && stamp > self.ns.generation_stamp() {
            self.ns.note_impending_stamp(stamp);
            self.pending.push(QueuedReport {
                uuid: uuid.to_string(),
                storage: storage.to_string(),
                block,
                bytes,
                stamp,
            });
            return Ok(());
        }
        self.ns.block_received(uuid, storage, block, bytes, stamp)
    }

    pub fn rename(
        &mut self,
        src: &str,
        dst: &str,
        overwrite: bool,
        options: bool,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.rename_with_options(src, dst, overwrite, options, false)
    }

    pub fn rename_with_options(
        &mut self,
        src: &str,
        dst: &str,
        overwrite: bool,
        options: bool,
        move_to_trash: bool,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("rename")?;
        // Hadoop FSDirRenameOp throws FileAlreadyExistsException when the
        // destination exists and overwrite is not requested.
        self.ns
            .rename(src, dst, overwrite)
            .map_err(|err| match err {
                HdfsError::AlreadyExists(path) if !overwrite => HdfsError::Remote {
                    class: "org.apache.hadoop.fs.FileAlreadyExistsException".into(),
                    message: format!("{path} already exists"),
                },
                other => other,
            })?;
        let mut body = Vec::new();
        put_utf8(&mut body, src);
        put_utf8(&mut body, dst);
        body.extend_from_slice(&0u64.to_be_bytes());
        if options {
            body.extend_from_slice(
                &(u32::from(overwrite) + u32::from(move_to_trash)).to_be_bytes(),
            );
            if overwrite {
                body.push(1);
            }
            if move_to_trash {
                body.push(2);
            }
        }
        put_absent_rpc_ids(&mut body);
        Ok(vec![PendingEdit {
            code: if options { OP_RENAME } else { OP_RENAME_OLD },
            body,
        }])
    }

    pub fn delete(
        &mut self,
        path: &str,
        recursive: bool,
    ) -> Result<(bool, Vec<PendingEdit>), HdfsError> {
        self.require_active("delete")?;
        if crate::snapshot::parse_snapshot_path(path).is_some() {
            return Err(crate::snapshot::snapshot_exception(format!(
                "Modification on a read-only snapshot is disallowed: {path}"
            )));
        }
        if !self.ns.path_exists(path)? {
            return Ok((false, Vec::new()));
        }
        if !recursive && self.ns.directory_not_empty(path)? {
            return Err(HdfsError::Remote {
                class: "org.apache.hadoop.fs.PathIsNotEmptyDirectoryException".into(),
                message: format!("{path} is non empty"),
            });
        }
        self.ns.delete(path)?;
        let mut body = Vec::new();
        put_utf8(&mut body, path);
        body.extend_from_slice(&0u64.to_be_bytes());
        put_absent_rpc_ids(&mut body);
        Ok((
            true,
            vec![PendingEdit {
                code: OP_DELETE,
                body,
            }],
        ))
    }

    /// Hadoop 3.5.0 `FSDirWriteFileOp.abandonBlock` removes the block and
    /// `persistBlocks` logs `OP_UPDATE_BLOCKS` (`FSDirWriteFileOp.java` 118-140).
    pub fn abandon_block(
        &mut self,
        path: &str,
        client: &str,
        block: u64,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("abandonBlock")?;
        self.ns.abandon_block(path, client, block)?;
        let blocks = self.ns.file_blocks(path)?;
        Ok(vec![PendingEdit {
            code: OP_UPDATE_BLOCKS,
            body: update_blocks_body(path, &blocks),
        }])
    }

    pub(crate) fn snapshottable_dirs(&self) -> Vec<String> {
        self.ns.snapshottable_dir_paths()
    }

    pub fn path_exists(&self, path: &str) -> Result<bool, HdfsError> {
        self.ns.path_exists(path)
    }

    pub fn file_block_size(&self, path: &str) -> Result<u64, HdfsError> {
        self.ns.file_block_size(path)
    }

    pub(crate) fn file_blocks(&self, path: &str) -> Result<Vec<BlockMeta>, HdfsError> {
        self.ns.file_blocks(path)
    }

    #[must_use]
    pub fn block_complete_flag(&self, block: u64) -> bool {
        self.ns.block_complete_flag(block)
    }

    /// Hadoop 3.5.0 `NamenodeFsck` text for `path`.
    pub fn fsck_report(&mut self, path: &str) -> String {
        crate::fsck::report(self, path)
    }

    /// Hadoop 3.5.0 `NamenodeFsck` for `/fsck` query parameters.
    pub fn fsck_run(&mut self, query: &crate::fsck::FsckQuery) -> (String, Vec<PendingEdit>) {
        crate::fsck::run(self, query)
    }

    pub fn mkdirs(&mut self, path: &str, mode: u16) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("mkdirs")?;
        self.touch_clock();
        let mut edits = Vec::new();
        let mut built = String::new();
        for part in path.split('/').filter(|part| !part.is_empty()) {
            built.push('/');
            built.push_str(part);
            if self.ns.path_exists(&built)? {
                continue;
            }
            let parent_path = built
                .rsplit_once('/')
                .map(|(p, _)| if p.is_empty() { "/" } else { p })
                .unwrap_or("/");
            let (eff_mode, inherited_acls) = if self.acls_enabled {
                self.ns
                    .node_by_path(parent_path)
                    .ok()
                    .map(|p| {
                        crate::acl::inherit_default_acl(
                            &p.acls,
                            mode,
                            true,
                            self.posix_acl_inheritance,
                        )
                    })
                    .unwrap_or((mode, Vec::new()))
            } else {
                (mode, Vec::new())
            };
            self.ns.mkdirs(&built, eff_mode)?;
            if !inherited_acls.is_empty() {
                self.ns.set_node_acls(&built, inherited_acls.clone())?;
            }
            let id = self.ns.inode_id(&built)?;
            let created = self.ns.node_by_path(&built)?;
            edits.push(PendingEdit {
                code: OP_MKDIR,
                body: mkdir_body_with_acls(
                    id,
                    &built,
                    created.mtime,
                    created.atime,
                    &created.user,
                    &created.group,
                    eff_mode,
                    &inherited_acls,
                ),
            });
        }
        Ok(edits)
    }

    pub fn create_encryption_zone(
        &mut self,
        path: &str,
        suite: i32,
        version: i32,
        key_name: &str,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("createEncryptionZone")?;
        let xattr = self
            .ns
            .create_encryption_zone(path, suite, version, key_name)?;
        Ok(vec![PendingEdit {
            code: OP_SET_XATTR,
            body: crate::xattr::encode_xattr_edit(path, &[xattr]),
        }])
    }

    pub fn list_encryption_zones(
        &self,
        prev_id: i64,
    ) -> Result<
        (
            Vec<hdfs_proto::vendor::hadoop::hdfs::EncryptionZoneProto>,
            bool,
        ),
        HdfsError,
    > {
        self.require_readable("listEncryptionZones")?;
        let max_responses = crate::encryption::config().max_list_zones_responses;
        Ok(self.ns.list_encryption_zones(prev_id, max_responses))
    }

    pub fn get_ez_for_path(
        &self,
        path: &str,
    ) -> Result<Option<hdfs_proto::vendor::hadoop::hdfs::EncryptionZoneProto>, HdfsError> {
        self.require_readable("getEZForPath")?;
        self.ns.get_ez_for_path(path)
    }

    pub fn file_encryption_info_for_path(
        &self,
        path: &str,
    ) -> Result<Option<hdfs_proto::vendor::hadoop::hdfs::FileEncryptionInfoProto>, HdfsError> {
        self.ns.file_encryption_info_for_path(path)
    }

    #[must_use]
    pub fn encryption_zone_paths(&self) -> Vec<String> {
        self.ns.encryption_zone_paths()
    }

    pub fn create(
        &mut self,
        path: &str,
        client: &str,
        replication: u32,
        mode: u16,
        create_parent: bool,
        block_size: u64,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.create_with_machine(
            path,
            client,
            replication,
            mode,
            create_parent,
            block_size,
            "127.0.0.1",
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_with_machine(
        &mut self,
        path: &str,
        client: &str,
        replication: u32,
        mode: u16,
        create_parent: bool,
        block_size: u64,
        machine: &str,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.create_with_options(
            path,
            client,
            replication,
            mode,
            create_parent,
            block_size,
            machine,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_with_options(
        &mut self,
        path: &str,
        client: &str,
        replication: u32,
        mode: u16,
        create_parent: bool,
        block_size: u64,
        machine: &str,
        overwrite: bool,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.create_with_options_and_encryption(
            path,
            client,
            replication,
            mode,
            create_parent,
            block_size,
            machine,
            overwrite,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_with_options_and_encryption(
        &mut self,
        path: &str,
        client: &str,
        replication: u32,
        mode: u16,
        create_parent: bool,
        block_size: u64,
        machine: &str,
        overwrite: bool,
        encryption: Option<&crate::encryption::PreparedFileEncryption>,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.touch_clock();
        self.require_active("create")?;
        let mut edits = Vec::new();
        if let Some((parent, _)) = path.rsplit_once('/') {
            let parent = if parent.is_empty() { "/" } else { parent };
            if parent != "/" && !self.ns.path_exists(parent)? {
                if !create_parent {
                    return Err(HdfsError::NotFound(format!(
                        "Parent directory doesn't exist: {parent}"
                    )));
                }
                edits.extend(self.mkdirs(parent, 0o755)?);
            }
        }
        let replication = if replication == 0 {
            self.ns.default_replication()
        } else {
            replication
        };
        let block_size = if block_size == 0 {
            self.ns.default_block_size()
        } else {
            block_size
        };
        let parent_path = path
            .rsplit_once('/')
            .map(|(p, _)| if p.is_empty() { "/" } else { p })
            .unwrap_or("/");
        let (eff_mode, inherited_acls) = if self.acls_enabled {
            self.ns
                .node_by_path(parent_path)
                .ok()
                .map(|p| {
                    crate::acl::inherit_default_acl(
                        &p.acls,
                        mode,
                        false,
                        self.posix_acl_inheritance,
                    )
                })
                .unwrap_or((mode, Vec::new()))
        } else {
            (mode, Vec::new())
        };
        let existed = overwrite && self.ns.path_exists(path)?;
        self.ns
            .open_file(path, client, machine, replication, eff_mode, overwrite)?;
        if existed {
            let mut del_body = Vec::new();
            put_utf8(&mut del_body, path);
            del_body.extend_from_slice(&0u64.to_be_bytes());
            put_absent_rpc_ids(&mut del_body);
            edits.push(PendingEdit {
                code: OP_DELETE,
                body: del_body,
            });
        }
        if !inherited_acls.is_empty() {
            self.ns.set_node_acls(path, inherited_acls.clone())?;
        }
        let mut file_xattrs = Vec::new();
        if let Some(enc) = encryption {
            let xattr = enc.to_file_xattr();
            self.ns.set_node_xattr_internal(path, xattr.clone())?;
            file_xattrs.push(xattr);
        }
        self.ns.set_block_size(path, block_size)?;
        let id = self.ns.inode_id(path)?;
        let stored = self
            .ns
            .get_file_info(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        let created_node = self.ns.node_by_path(path)?;
        edits.push(PendingEdit {
            code: OP_ADD,
            body: add_body_with_acls_and_xattrs(
                id,
                path,
                stored.replication,
                &created_node.user,
                &created_node.group,
                eff_mode,
                client,
                stored.block_size,
                &inherited_acls,
                &file_xattrs,
                created_node.storage_policy as u8,
                created_node.ec_policy_id,
            ),
        });
        Ok(edits)
    }

    pub(crate) fn bump_block_generation_stamp(
        &mut self,
        block_id: u64,
        client: &str,
    ) -> Result<(BlockMeta, Vec<String>, Vec<PendingEdit>), HdfsError> {
        self.require_active("updateBlockForPipeline")?;
        let (_path, block, targets) = self.ns.bump_block_generation_stamp(block_id, client)?;
        Ok((
            block.clone(),
            targets,
            vec![PendingEdit {
                code: OP_SET_GENSTAMP_V2,
                body: block.gen_stamp.to_be_bytes().to_vec(),
            }],
        ))
    }

    pub(crate) fn update_pipeline(
        &mut self,
        client: &str,
        old_id: u64,
        new_id: u64,
        new_stamp: u64,
        new_bytes: u64,
        targets: &[String],
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("updatePipeline")?;
        let (path, blocks) = self
            .ns
            .update_pipeline_for_block(client, old_id, new_id, new_stamp, new_bytes, targets)?;
        Ok(vec![PendingEdit {
            code: OP_UPDATE_BLOCKS,
            body: update_blocks_body(&path, &blocks),
        }])
    }

    pub(crate) fn get_additional_datanode(
        &mut self,
        path: &str,
        client: &str,
        block_id: u64,
        existings: &[String],
        excludes: &[String],
        num_additional: u32,
    ) -> Result<(BlockMeta, Vec<String>), HdfsError> {
        self.require_active("getAdditionalDatanode")?;
        self.ns
            .get_additional_datanode(path, client, block_id, existings, excludes, num_additional)
    }

    pub(crate) fn add_block(
        &mut self,
        path: &str,
        client: &str,
        previous: Option<&BlockMeta>,
        excluded: &[String],
    ) -> Result<(BlockMeta, Vec<String>, Vec<PendingEdit>), HdfsError> {
        self.require_active("addBlock")?;
        let (block, targets) = self.ns.add_block(path, client, previous, excluded)?;
        let blocks = self.ns.file_blocks(path)?;
        Ok((
            block.clone(),
            targets,
            vec![
                PendingEdit {
                    code: OP_ALLOCATE_BLOCK_ID,
                    body: block.id.to_be_bytes().to_vec(),
                },
                PendingEdit {
                    code: OP_SET_GENSTAMP_V2,
                    body: block.gen_stamp.to_be_bytes().to_vec(),
                },
                PendingEdit {
                    code: OP_ADD_BLOCK,
                    body: add_block_body(path, tail_blocks(&blocks)),
                },
            ],
        ))
    }

    pub fn complete(
        &mut self,
        path: &str,
        client: &str,
        len: Option<u64>,
    ) -> Result<(bool, Vec<PendingEdit>), HdfsError> {
        self.require_active("complete")?;
        let closed = self.ns.complete(path, client, len)?;
        if !closed {
            return Ok((false, Vec::new()));
        }
        let blocks = self.ns.file_blocks(path)?;
        let info = self
            .ns
            .get_file_info(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        let closed_node = self.ns.node_by_path(path)?;
        Ok((
            true,
            vec![PendingEdit {
                code: OP_CLOSE,
                body: close_body(
                    path,
                    info.replication,
                    &blocks,
                    &closed_node.user,
                    &closed_node.group,
                    info.mode,
                    self.ns.file_block_size(path)?,
                ),
            }],
        ))
    }

    pub fn list_names(&self, path: &str) -> Result<Vec<String>, HdfsError> {
        self.ns.list_names(path)
    }

    #[must_use]
    pub(crate) fn namespace(&self) -> &Namespace {
        self.ns.namespace()
    }

    /// Enable PQE delegation tokens with the NameNode ML-DSA-87 identity.
    pub fn enable_pqe_tokens(&mut self, identity: hdfs_pqe::PqeIdentityKeypair) {
        self.enable_pqe_tokens_shared(std::sync::Arc::new(identity));
    }

    /// Enable PQE delegation tokens from a shared NameNode identity.
    pub fn enable_pqe_tokens_shared(
        &mut self,
        identity: std::sync::Arc<hdfs_pqe::PqeIdentityKeypair>,
    ) {
        self.tokens.identity = Some(identity);
        self.tokens.enabled = true;
        if self.tokens.service.is_empty() || self.tokens.service == "hdfs-namenode" {
            self.tokens.service = self.block_pool.clone();
        }
    }

    #[must_use]
    pub fn pqe_tokens_enabled(&self) -> bool {
        self.tokens.enabled
    }

    /// Install RPC caller identity for the current namesystem call.
    pub fn set_rpc_caller(&mut self, caller: Option<String>, real_user: Option<String>) {
        self.tokens.caller = caller;
        self.tokens.real_user = real_user;
    }

    /// Override token clocks in tests.
    pub fn set_token_clock(&mut self, now_ms: u64, renew_ms: u64, max_ms: u64) {
        self.tokens.now_ms = Some(now_ms);
        self.tokens.renew_interval_ms = renew_ms;
        self.tokens.max_lifetime_ms = max_ms;
    }

    pub fn get_delegation_token(
        &mut self,
        renewer: &str,
    ) -> Result<
        (
            hdfs_proto::vendor::hadoop::common::TokenProto,
            Vec<PendingEdit>,
        ),
        HdfsError,
    > {
        self.require_active("getDelegationToken")?;
        crate::token::issue_token(self.ns.namespace_mut(), &self.tokens, renewer)
    }

    pub fn renew_delegation_token(
        &mut self,
        token: &hdfs_proto::vendor::hadoop::common::TokenProto,
    ) -> Result<(u64, Vec<PendingEdit>), HdfsError> {
        self.require_active("renewDelegationToken")?;
        crate::token::renew_token(self.ns.namespace_mut(), &self.tokens, token)
    }

    pub fn cancel_delegation_token(
        &mut self,
        token: &hdfs_proto::vendor::hadoop::common::TokenProto,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("cancelDelegationToken")?;
        crate::token::cancel_token(self.ns.namespace_mut(), &self.tokens, token)
    }

    pub fn verify_delegation_token(
        &mut self,
        token: &hdfs_proto::vendor::hadoop::common::TokenProto,
    ) -> Result<hdfs_pqe::DelegationTokenIdentifier, HdfsError> {
        crate::token::verify_token(self.ns.namespace_mut(), &self.tokens, token)
    }

    pub fn rotate_delegation_master_key(&mut self) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("updateMasterKey")?;
        crate::token::rotate_master_key(self.ns.namespace_mut(), &self.tokens)
    }

    pub fn list_statuses(
        &self,
        path: &str,
        start_after: &[u8],
        limit: usize,
    ) -> Result<Vec<crate::client::FileInfo>, HdfsError> {
        self.ns.list_statuses(path, start_after, limit)
    }

    pub fn get_file_info(&self, path: &str) -> Result<Option<crate::client::FileInfo>, HdfsError> {
        self.ns.get_file_info(path)
    }

    /// First live in-service DataNode HTTP URL for a WebHDFS `CREATE` redirect
    /// (`NamenodeWebHdfsMethods.java` 790-804).
    pub fn create_redirect(
        &self,
        path: &str,
        extra_query: &str,
        nn_rpc_addr: &str,
    ) -> Option<String> {
        let live = self.ns.in_service_nodes();
        let uuid = live.into_iter().find(|u| self.nodes.contains_key(u))?;
        let addr = self.nodes.get(&uuid)?;
        let suffix = if extra_query.is_empty() {
            String::new()
        } else {
            format!("&{extra_query}")
        };
        Some(format!(
            "http://{}:{}/webhdfs/v1{}?op=CREATE&namenoderpcaddress={}{}",
            addr.host, addr.info, path, nn_rpc_addr, suffix
        ))
    }

    /// First live replica HTTP URL for a read-only WebHDFS `OPEN` redirect.
    pub fn open_redirect(&self, path: &str) -> Option<String> {
        let located = self.ns.get_block_locations(path).ok()?;
        let first = located.first()?;
        let uuid = first.dns.first()?;
        let addr = self.nodes.get(uuid)?;
        Some(format!(
            "http://{}:{}/webhdfs/v1{}?op=OPEN&namenoderpcaddress=localhost:8020&offset=0",
            addr.host, addr.info, path
        ))
    }

    pub fn ui_status(&self, path: &str) -> Result<Option<crate::client::UiStatus>, HdfsError> {
        self.ns.ui_status(path)
    }

    pub fn ui_listing(&self, path: &str) -> Result<Vec<crate::client::UiStatus>, HdfsError> {
        self.ns.ui_listing(path)
    }

    pub fn ui_listing_batch(
        &self,
        path: &str,
        start_after: &[u8],
        limit: usize,
    ) -> Result<(Vec<crate::client::UiStatus>, usize), HdfsError> {
        self.ns.ui_listing_batch(path, start_after, limit)
    }

    pub fn create_symlink(
        &mut self,
        target: &str,
        link: &str,
        _mode: u16,
        create_parent: bool,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("createSymlink")?;
        self.touch_clock();
        // Hadoop 3.5.0 FSDirSymlinkOp.addSymlink gives the link itself
        // FsPermission.getDefault() (0777); dirPerm only applies to parent
        // directories created when createParent is set.
        // Ancestors that createParent will create must be logged as OP_MKDIR
        // before OP_SYMLINK, or replay cannot find the link's parent.
        let mut missing_parents = Vec::new();
        if create_parent {
            if let Some((parent, _)) = link.rsplit_once('/') {
                let mut built = String::new();
                for part in parent.split('/').filter(|part| !part.is_empty()) {
                    built.push('/');
                    built.push_str(part);
                    if !self.ns.path_exists(&built)? {
                        missing_parents.push(built.clone());
                    }
                }
            }
        }
        // Hadoop createParent creates every missing ancestor directory; the
        // namespace helper only creates the immediate parent.
        // Hadoop FSDirMkdirOp.createAncestorDirectories inherits permissions:
        // each created ancestor gets the existing ancestor's permission bits
        // with u+wx added, not dirPerm.
        let mut created_acls: Vec<(String, Vec<crate::namespace::AclRecord>)> = Vec::new();
        if let Some(first) = missing_parents.first() {
            let existing = first
                .rsplit_once('/')
                .map(|(p, _)| if p.is_empty() { "/" } else { p })
                .unwrap_or("/");
            let base = self.ns.node_by_path(existing)?;
            let ancestor_mode = base.mode | 0o300;
            for dir in &missing_parents {
                let parent_path = dir
                    .rsplit_once('/')
                    .map(|(p, _)| if p.is_empty() { "/" } else { p })
                    .unwrap_or("/");
                let (eff_mode, inherited) = if self.acls_enabled {
                    let parent_acls = self.ns.node_by_path(parent_path)?.acls.clone();
                    crate::acl::inherit_default_acl(
                        &parent_acls,
                        ancestor_mode,
                        true,
                        self.posix_acl_inheritance,
                    )
                } else {
                    (ancestor_mode, Vec::new())
                };
                self.ns.mkdirs(dir, eff_mode)?;
                if !inherited.is_empty() {
                    self.ns.set_node_acls(dir, inherited.clone())?;
                }
                created_acls.push((dir.clone(), inherited));
            }
        }
        let (inode_id, now) = self.ns.create_symlink(target, link, 0o777, create_parent)?;
        let mut edits = Vec::new();
        for dir in &missing_parents {
            let id = self.ns.inode_id(dir)?;
            let created = self.ns.node_by_path(dir)?;
            let acls = created_acls
                .iter()
                .find(|(d, _)| d == dir)
                .map(|(_, a)| a.as_slice())
                .unwrap_or(&[]);
            edits.push(PendingEdit {
                code: OP_MKDIR,
                body: mkdir_body_with_acls(
                    id,
                    dir,
                    created.mtime,
                    created.atime,
                    &created.user,
                    &created.group,
                    created.mode,
                    acls,
                ),
            });
        }
        let stored = self.ns.node_by_path(link)?;
        let mut body = Vec::new();
        body.extend_from_slice(&inode_id.to_be_bytes());
        put_utf8(&mut body, link);
        put_utf8(&mut body, target);
        body.extend_from_slice(&now.to_be_bytes());
        body.extend_from_slice(&now.to_be_bytes());
        // Log the owner and group the namespace stored, as OP_MKDIR and OP_ADD do,
        // so replay and standby keep the caller as owner.
        // PermissionStatus is written with Text.writeString (vint length), not
        // the u16-length strings used for the path and target.
        put_text(&mut body, &stored.user);
        put_text(&mut body, &stored.group);
        body.extend_from_slice(&stored.mode.to_be_bytes());
        put_absent_rpc_ids(&mut body);
        edits.push(PendingEdit {
            code: OP_SYMLINK,
            body,
        });
        Ok(edits)
    }

    pub fn get_link_target(&self, path: &str) -> Result<String, HdfsError> {
        self.ns.get_link_target(path)
    }

    pub fn storage_policy_of(&self, path: &str) -> Result<u8, HdfsError> {
        self.ns.storage_policy_of(path)
    }

    /// Port of `FSNamesystem.setStoragePolicy` + `FSDirAttrOp.setStoragePolicy`.
    pub fn set_storage_policy(
        &mut self,
        path: &str,
        policy_name: &str,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("setStoragePolicy")?;
        crate::storage_policy::check_enabled("set storage policy")?;
        let policy = crate::storage_policy::policy_by_name(policy_name).ok_or_else(|| {
            HdfsError::Remote {
                class: "org.apache.hadoop.HadoopIllegalArgumentException".into(),
                message: format!("Cannot find a block policy with the name {policy_name}"),
            }
        })?;
        self.ns.set_storage_policy(path, policy.id)?;
        let mut body = Vec::new();
        put_utf8(&mut body, path);
        body.push(policy.id);
        Ok(vec![PendingEdit {
            code: OP_SET_STORAGE_POLICY,
            body,
        }])
    }

    /// Port of `FSNamesystem.unsetStoragePolicy` + `FSDirAttrOp.unsetStoragePolicy`.
    pub fn unset_storage_policy(&mut self, path: &str) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("unsetStoragePolicy")?;
        crate::storage_policy::check_enabled("unset storage policy")?;
        self.ns
            .set_storage_policy(path, crate::storage_policy::POLICY_ID_UNSPECIFIED)?;
        let mut body = Vec::new();
        put_utf8(&mut body, path);
        body.push(crate::storage_policy::POLICY_ID_UNSPECIFIED);
        Ok(vec![PendingEdit {
            code: OP_SET_STORAGE_POLICY,
            body,
        }])
    }

    /// Port of `FSNamesystem.satisfyStoragePolicy` when SPS is disabled (the Hadoop 3.5.0 default).
    pub fn satisfy_storage_policy(&mut self, _path: &str) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("satisfyStoragePolicy")?;
        crate::storage_policy::check_enabled("satisfy storage policy")?;
        Err(crate::storage_policy::sps_disabled_error())
    }

    pub fn striped_holders(&self, group_id: u64) -> Vec<(String, u8)> {
        self.ns.striped_holders(group_id)
    }

    pub fn get_erasure_coding_policies(
        &self,
    ) -> Result<Vec<hdfs_proto::vendor::hadoop::hdfs::ErasureCodingPolicyProto>, HdfsError> {
        self.require_readable("getErasureCodingPolicies")?;
        Ok(crate::erasure_coding::all_policies(self.ns.namespace()))
    }

    pub fn get_erasure_coding_codecs(
        &self,
    ) -> Result<Vec<hdfs_proto::vendor::hadoop::hdfs::CodecProto>, HdfsError> {
        self.require_readable("getErasureCodingCodecs")?;
        Ok(crate::erasure_coding::supported_codecs())
    }

    pub fn get_erasure_coding_policy(
        &self,
        path: &str,
    ) -> Result<Option<hdfs_proto::vendor::hadoop::hdfs::ErasureCodingPolicyProto>, HdfsError> {
        self.require_readable("getErasureCodingPolicy")?;
        // Java resolves /.reserved/raw paths before the lookup (FSDirectory.resolvePath).
        let (clean, _) = crate::encryption::strip_reserved_raw(path);
        self.ns
            .effective_ec_policy_for_path(clean)
            .map_err(|err| match err {
                HdfsError::Remote { class, message }
                    if class == "java.io.FileNotFoundException"
                        && message == format!("File does not exist: {clean}") =>
                {
                    HdfsError::Remote {
                        class,
                        message: format!("Path not found: {clean}"),
                    }
                }
                other => other,
            })
    }

    pub fn set_erasure_coding_policy(
        &mut self,
        path: &str,
        policy_name: Option<&str>,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("setErasureCodingPolicy")?;
        let target_name = match policy_name.filter(|s| !s.is_empty()) {
            Some(name) => name.to_string(),
            None => "RS-6-3-1024k".to_string(),
        };
        let policy = crate::erasure_coding::get_enabled_by_name(self.ns.namespace(), &target_name)?;
        let node = self.ns.node_by_path(path).map_err(|_| HdfsError::Remote {
            class: "java.io.FileNotFoundException".into(),
            message: format!("Path not found: {path}"),
        })?;
        if node.kind != crate::namespace::Kind::Directory {
            return Err(crate::erasure_coding::io_error(format!(
                "Attempt to set an erasure coding policy for a file {path}"
            )));
        }
        let resolved_name = policy.name.as_deref().unwrap_or(&target_name);
        let xattr = crate::erasure_coding::ec_xattr_record(resolved_name);
        self.ns.set_node_xattr_internal(path, xattr.clone())?;
        Ok(vec![PendingEdit {
            code: OP_SET_XATTR,
            body: crate::xattr::encode_xattr_edit(path, &[xattr]),
        }])
    }

    pub fn unset_erasure_coding_policy(
        &mut self,
        path: &str,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("unsetErasureCodingPolicy")?;
        let node = self.ns.node_by_path(path).map_err(|_| HdfsError::Remote {
            class: "java.io.FileNotFoundException".into(),
            message: format!("Path not found: {path}"),
        })?;
        if node.kind != crate::namespace::Kind::Directory {
            return Err(crate::erasure_coding::io_error(format!(
                "Cannot unset an erasure coding policy on a file {path}"
            )));
        }
        let existing = node
            .xattrs
            .iter()
            .find(|x| crate::erasure_coding::is_ec_xattr(x))
            .cloned();
        let Some(xattr) = existing else {
            return Err(crate::erasure_coding::no_ec_policy_set_error(path));
        };
        let id = node.id;
        self.ns
            .namespace_mut()
            .node_mut_of(id)?
            .xattrs
            .retain(|x| !crate::erasure_coding::is_ec_xattr(x));
        Ok(vec![PendingEdit {
            code: OP_REMOVE_XATTR,
            body: crate::xattr::encode_xattr_edit(path, &[xattr]),
        }])
    }

    pub fn enable_erasure_coding_policy(
        &mut self,
        policy_name: &str,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("enableErasureCodingPolicy")?;
        let changed = self
            .ns
            .namespace_mut()
            .apply_enable_ec_policy(policy_name)?;
        if changed {
            Ok(vec![PendingEdit {
                code: OP_ENABLE_ERASURE_CODING_POLICY,
                body: crate::erasure_coding::encode_policy_name_edit(policy_name),
            }])
        } else {
            Ok(Vec::new())
        }
    }

    pub fn disable_erasure_coding_policy(
        &mut self,
        policy_name: &str,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("disableErasureCodingPolicy")?;
        let changed = self
            .ns
            .namespace_mut()
            .apply_disable_ec_policy(policy_name)?;
        if changed {
            Ok(vec![PendingEdit {
                code: OP_DISABLE_ERASURE_CODING_POLICY,
                body: crate::erasure_coding::encode_policy_name_edit(policy_name),
            }])
        } else {
            Ok(Vec::new())
        }
    }

    pub fn add_erasure_coding_policies(
        &mut self,
        policies: &[hdfs_proto::vendor::hadoop::hdfs::ErasureCodingPolicyProto],
    ) -> Result<
        (
            Vec<hdfs_proto::vendor::hadoop::hdfs::AddErasureCodingPolicyResponseProto>,
            Vec<PendingEdit>,
        ),
        HdfsError,
    > {
        self.require_active("addErasureCodingPolicies")?;
        let mut responses = Vec::with_capacity(policies.len());
        let mut edits = Vec::new();
        for p in policies {
            match self.ns.namespace_mut().apply_add_ec_policy(p.clone()) {
                Ok(added) => {
                    edits.push(PendingEdit {
                        code: OP_ADD_ERASURE_CODING_POLICY,
                        body: crate::erasure_coding::encode_add_policy_edit(&added),
                    });
                    responses.push(crate::erasure_coding::add_policy_response_ok(added));
                }
                Err(err) => {
                    responses.push(crate::erasure_coding::add_policy_response_err(
                        p.clone(),
                        err.to_string(),
                    ));
                }
            }
        }
        Ok((responses, edits))
    }

    pub fn remove_erasure_coding_policy(
        &mut self,
        policy_name: &str,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("removeErasureCodingPolicy")?;
        self.ns
            .namespace_mut()
            .apply_remove_ec_policy(policy_name)?;
        Ok(vec![PendingEdit {
            code: OP_REMOVE_ERASURE_CODING_POLICY,
            body: crate::erasure_coding::encode_policy_name_edit(policy_name),
        }])
    }

    pub fn get_ec_topology_result_for_policies(
        &self,
        policy_names: &[String],
    ) -> Result<hdfs_proto::vendor::hadoop::hdfs::EcTopologyVerifierResultProto, HdfsError> {
        self.require_readable("getECTopologyResultForPolicies")?;
        let policies = if policy_names.is_empty() {
            crate::erasure_coding::enabled_policies(self.ns.namespace())
        } else {
            let mut list = Vec::with_capacity(policy_names.len());
            for name in policy_names {
                let p = crate::erasure_coding::get_by_name(self.ns.namespace(), name).ok_or_else(
                    || {
                        crate::erasure_coding::io_error(format!(
                            "The policy name {name} does not exist"
                        ))
                    },
                )?;
                list.push(p);
            }
            list
        };
        let mut live_dns = 0usize;
        let mut racks = std::collections::BTreeSet::new();
        for (uuid, info) in &self.nodes {
            if self.ns.is_datanode_alive(uuid) {
                live_dns += 1;
                racks.insert(info.rack.clone());
            }
        }
        Ok(crate::erasure_coding::verify_topology(
            racks.len(),
            live_dns,
            &policies,
        ))
    }

    /// Choose a live DataNode HTTP (host, info_port) for WebHDFS CREATE/APPEND,
    /// spreading redirects round-robin across all live non-excluded DataNodes.
    pub fn choose_webhdfs_datanode_for_write(&self, excluded: &[String]) -> Option<(String, u32)> {
        self.choose_webhdfs_datanode_for_write_sized(excluded, self.ns.default_block_size())
    }

    pub(crate) fn choose_webhdfs_datanode_for_write_sized(
        &self,
        excluded: &[String],
        block_size: u64,
    ) -> Option<(String, u32)> {
        self.choose_webhdfs_round_robin(excluded, Some(block_size))
            .or_else(|| self.choose_webhdfs_round_robin(excluded, None))
    }

    fn choose_webhdfs_round_robin(
        &self,
        excluded: &[String],
        write_size: Option<u64>,
    ) -> Option<(String, u32)> {
        static WEBHDFS_WRITE_RR: std::sync::atomic::AtomicUsize =
            std::sync::atomic::AtomicUsize::new(0);
        let live = self.ns.in_service_nodes();
        let candidates: Vec<(String, u32)> = live
            .iter()
            .filter(|uuid| write_size.is_none_or(|size| self.ns.has_placement_space(uuid, size)))
            .filter_map(|uuid| self.nodes.get(uuid))
            .filter(|addr| !is_excluded_dn(addr, excluded))
            .map(|addr| (addr.host.clone(), addr.info))
            .collect();
        if candidates.is_empty() {
            return None;
        }
        let idx =
            WEBHDFS_WRITE_RR.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % candidates.len();
        Some(candidates[idx].clone())
    }

    /// Choose a live DataNode HTTP (host, info_port) holding the block at
    /// `offset` (or the first/last block if `offset` is `None`), spreading
    /// redirects round-robin across live non-excluded replicas, and falling
    /// back to any live in-service DataNode for empty files.
    pub fn choose_webhdfs_datanode(
        &self,
        path: &str,
        offset: Option<u64>,
        excluded: &[String],
    ) -> Option<(String, u32)> {
        static WEBHDFS_READ_RR: std::sync::atomic::AtomicUsize =
            std::sync::atomic::AtomicUsize::new(0);
        if let Ok(located) = self.ns.get_block_locations(path) {
            let chosen_block = match offset {
                Some(off) => located
                    .iter()
                    .find(|b| off >= b.offset && off < b.offset.saturating_add(b.len))
                    .or_else(|| {
                        located
                            .last()
                            .filter(|b| off >= b.offset && !self.block_complete_flag(b.id))
                    })
                    .or_else(|| located.first()),
                None => located.last(),
            };
            if let Some(block) = chosen_block {
                let candidates: Vec<(String, u32)> = block
                    .dns
                    .iter()
                    .filter_map(|uuid| self.nodes.get(uuid))
                    .filter(|addr| !is_excluded_dn(addr, excluded))
                    .map(|addr| (addr.host.clone(), addr.info))
                    .collect();
                if !candidates.is_empty() {
                    let idx = WEBHDFS_READ_RR.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                        % candidates.len();
                    return Some(candidates[idx].clone());
                }
            }
        }
        self.choose_webhdfs_round_robin(excluded, None)
    }

    #[must_use]
    pub fn inode_count(&self) -> u64 {
        self.ns.inode_count()
    }

    #[must_use]
    pub fn started_ms(&self) -> u64 {
        self.started_ms
    }

    #[must_use]
    pub fn last_ha_ms(&self) -> u64 {
        self.last_ha_ms
    }

    #[must_use]
    pub fn checkpoint_ms(&self) -> u64 {
        self.checkpoint_ms
    }

    #[must_use]
    pub fn node_storage(&self, uuid: &str) -> (u64, u64, u64) {
        self.ns.node_storage(uuid)
    }

    #[must_use]
    pub fn node_alive(&self, uuid: &str) -> bool {
        self.ns.node_alive(uuid)
    }

    #[must_use]
    pub fn node_blocks(&self, uuid: &str) -> u64 {
        self.ns.node_blocks(uuid)
    }

    #[must_use]
    pub fn block_health(&self) -> crate::blockmap::BlockHealth {
        self.ns.block_health()
    }

    pub fn note_volume_failures(
        &mut self,
        uuid: &str,
        report: crate::blockmap::VolumeFailureReport,
    ) {
        self.ns.note_volume_failures(uuid, report);
    }

    #[must_use]
    pub fn node_volume_failures(&self, uuid: &str) -> crate::blockmap::VolumeFailureReport {
        self.ns.node_volume_failures(uuid)
    }

    #[must_use]
    pub fn volume_failures_total(&self) -> (u64, u64) {
        self.ns.volume_failures_total()
    }

    #[must_use]
    pub fn node_last(&self, uuid: &str) -> u64 {
        self.ns.node_last(uuid)
    }

    #[must_use]
    pub fn live_node_count(&self) -> u64 {
        self.ns.datanode_report().len() as u64
    }

    #[must_use]
    pub fn dead_node_count(&self) -> u64 {
        self.nodes
            .keys()
            .filter(|uuid| !self.ns.node_alive(uuid))
            .count() as u64
    }

    fn drain_pending(&mut self) -> Result<(), HdfsError> {
        let queued = std::mem::take(&mut self.pending);
        let mut keep = Vec::new();
        for report in queued {
            // A still-future stamp stays queued so a later tail can apply it
            // once the edits catch up. Promotion drops whatever remains.
            if report.stamp <= self.ns.generation_stamp() {
                self.ns.block_received(
                    &report.uuid,
                    &report.storage,
                    report.block,
                    report.bytes,
                    report.stamp,
                )?;
            } else {
                keep.push(report);
            }
        }
        self.pending = keep;
        Ok(())
    }

    /// Hadoop 3.5.0 `StandbyState.checkOperation(OperationCategory.WRITE)`:
    /// Observer throws `ObserverRetryOnActiveException` (a subclass of
    /// `StandbyException`) so `ObserverReadProxyProvider` retries on Active;
    /// Standby throws `StandbyException`.
    pub(crate) fn require_active(&self, op: &str) -> Result<(), HdfsError> {
        match self.role {
            ProcessRole::Active => Ok(()),
            ProcessRole::Observer => Err(HdfsError::Remote {
                class: "org.apache.hadoop.ipc.ObserverRetryOnActiveException".into(),
                message: format!(
                    "Operation category WRITE is not supported in state observer ({op})"
                ),
            }),
            ProcessRole::Standby => Err(HdfsError::Remote {
                class: "org.apache.hadoop.ipc.StandbyException".into(),
                message: format!(
                    "Operation category WRITE is not supported in state standby ({op})"
                ),
            }),
        }
    }

    /// Hadoop 3.5.0 `NameNodeRpcServer.msync()`: checks `OperationCategory.WRITE`
    /// so only Active succeeds and returns its latest txid in `RpcResponseHeaderProto.stateId`.
    pub fn msync(&self) -> Result<(), HdfsError> {
        self.require_active("msync")
    }

    #[cfg(test)]
    pub(crate) fn advance_txid_for_test(&mut self, target: u64) {
        self.ns.set_txid(target);
    }

    #[cfg(test)]
    pub(crate) fn apply_test_edits(&mut self, edits: &[PendingEdit]) {
        let mut seg = Vec::new();
        seg.extend_from_slice(&(-67i32).to_be_bytes());
        seg.extend_from_slice(&0i32.to_be_bytes());
        let mut tx = self.ns.txid();
        for edit in edits {
            tx += 1;
            seg.extend_from_slice(
                &hdfs_journalnode::encode_edit(edit.code, tx, &edit.body).unwrap(),
            );
        }
        seg.push(0xff);
        let tail = crate::qtail::Tail {
            limit: tx,
            segments: vec![crate::qtail::SegmentBytes {
                start: self.ns.txid() + 1,
                end: tx,
                bytes: seg,
            }],
        };
        self.apply_remote_tail(&tail).unwrap();
    }

    /// Hadoop 3.5.0 `StandbyState.checkOperation`: Active and Observer serve
    /// `ClientProtocol` reads. Standby throws `StandbyException`.
    pub(crate) fn require_readable(&self, op: &str) -> Result<(), HdfsError> {
        match self.role {
            ProcessRole::Active | ProcessRole::Observer => Ok(()),
            ProcessRole::Standby => Err(HdfsError::Remote {
                class: "org.apache.hadoop.ipc.StandbyException".into(),
                message: format!(
                    "Operation category READ is not supported in state standby ({op})"
                ),
            }),
        }
    }
}

impl Default for NameNodeProcess {
    fn default() -> Self {
        Self::new()
    }
}

fn put_acl_edit_entries(body: &mut Vec<u8>, acls: &[crate::namespace::AclRecord]) {
    body.extend_from_slice(&(acls.len() as u32).to_be_bytes());
    for entry in acls {
        let has_name = !entry.name.is_empty();
        let bits = (entry.perm & 7)
            | ((entry.kind & 3) << 3)
            | ((entry.scope & 1) << 5)
            | (u8::from(has_name) << 6);
        body.push(bits);
        if has_name {
            put_utf8(body, &entry.name);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn mkdir_body_with_acls(
    id: u64,
    path: &str,
    mtime: u64,
    atime: u64,
    owner: &str,
    group: &str,
    mode: u16,
    acls: &[crate::namespace::AclRecord],
) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&id.to_be_bytes());
    put_utf8(&mut body, path);
    body.extend_from_slice(&mtime.to_be_bytes());
    body.extend_from_slice(&atime.to_be_bytes());
    put_perm(&mut body, owner, group, mode);
    put_acl_edit_entries(&mut body, acls);
    body.push(0);
    body
}

#[allow(clippy::too_many_arguments)]
fn add_body_with_acls_and_xattrs(
    id: u64,
    path: &str,
    replication: u32,
    owner: &str,
    group: &str,
    mode: u16,
    client: &str,
    block_size: u64,
    acls: &[crate::namespace::AclRecord],
    xattrs: &[crate::namespace::XAttrRecord],
    storage_policy: u8,
    ec_policy_id: u8,
) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&id.to_be_bytes());
    put_utf8(&mut body, path);
    body.extend_from_slice(&(replication as u16).to_be_bytes());
    body.extend_from_slice(&0u64.to_be_bytes());
    body.extend_from_slice(&0u64.to_be_bytes());
    body.extend_from_slice(&block_size.to_be_bytes());
    body.extend_from_slice(&0u32.to_be_bytes());
    put_perm(&mut body, owner, group, mode);
    put_acl_edit_entries(&mut body, acls);
    body.extend_from_slice(&crate::xattr::encode_xattr_edit_proto(xattrs));
    put_utf8(&mut body, client);
    put_utf8(&mut body, "127.0.0.1");
    body.push(0);
    body.push(storage_policy);
    body.push(ec_policy_id);
    put_absent_rpc_ids(&mut body);
    body
}

fn lease_edit(edit: crate::client::LeaseEdit) -> PendingEdit {
    match edit {
        crate::client::LeaseEdit::GenStamp(stamp) => PendingEdit {
            code: OP_SET_GENSTAMP_V2,
            body: stamp.to_be_bytes().to_vec(),
        },
        crate::client::LeaseEdit::Reassign {
            holder,
            path,
            new_holder,
        } => {
            let mut body = Vec::new();
            put_utf8(&mut body, &holder);
            put_utf8(&mut body, &path);
            put_utf8(&mut body, &new_holder);
            PendingEdit {
                code: OP_REASSIGN_LEASE,
                body,
            }
        }
        crate::client::LeaseEdit::UpdateBlocks { path, blocks } => PendingEdit {
            code: OP_UPDATE_BLOCKS,
            body: update_blocks_body(&path, &blocks),
        },
        crate::client::LeaseEdit::Close {
            path,
            replication,
            blocks,
            owner,
            group,
            mode,
            block_size,
        } => PendingEdit {
            code: OP_CLOSE,
            body: close_body(
                &path,
                replication,
                &blocks,
                &owner,
                &group,
                mode,
                block_size,
            ),
        },
    }
}

fn update_blocks_body(path: &str, blocks: &[BlockMeta]) -> Vec<u8> {
    let mut body = Vec::new();
    put_utf8(&mut body, path);
    put_vint(&mut body, blocks.len() as i64);
    let mut prev_size = 0i64;
    let mut prev_stamp = 0i64;
    for block in blocks {
        body.extend_from_slice(&block.id.to_be_bytes());
        put_vint(&mut body, block.num_bytes as i64 - prev_size);
        put_vint(&mut body, block.gen_stamp as i64 - prev_stamp);
        prev_size = block.num_bytes as i64;
        prev_stamp = block.gen_stamp as i64;
    }
    put_absent_rpc_ids(&mut body);
    body
}

fn close_body(
    path: &str,
    replication: u32,
    blocks: &[BlockMeta],
    owner: &str,
    group: &str,
    mode: u16,
    block_size: u64,
) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&0u64.to_be_bytes());
    put_utf8(&mut body, path);
    body.extend_from_slice(&(replication as u16).to_be_bytes());
    body.extend_from_slice(&0u64.to_be_bytes());
    body.extend_from_slice(&0u64.to_be_bytes());
    body.extend_from_slice(&block_size.to_be_bytes());
    body.extend_from_slice(&(blocks.len() as u32).to_be_bytes());
    for block in blocks {
        body.extend_from_slice(&block.id.to_be_bytes());
        body.extend_from_slice(&block.num_bytes.to_be_bytes());
        body.extend_from_slice(&block.gen_stamp.to_be_bytes());
    }
    put_perm(&mut body, owner, group, mode);
    body
}

/// `FSEditLog.logAddBlock` records only the penultimate block and the last.
fn tail_blocks(blocks: &[BlockMeta]) -> &[BlockMeta] {
    if blocks.len() <= 2 {
        blocks
    } else {
        &blocks[blocks.len() - 2..]
    }
}

fn add_block_body(path: &str, blocks: &[BlockMeta]) -> Vec<u8> {
    let mut body = Vec::new();
    put_utf8(&mut body, path);
    put_vint(&mut body, blocks.len() as i64);
    let mut prev_size = 0i64;
    let mut prev_stamp = 0i64;
    for block in blocks {
        body.extend_from_slice(&block.id.to_be_bytes());
        put_vint(&mut body, block.num_bytes as i64 - prev_size);
        put_vint(&mut body, block.gen_stamp as i64 - prev_stamp);
        prev_size = block.num_bytes as i64;
        prev_stamp = block.gen_stamp as i64;
    }
    put_absent_rpc_ids(&mut body);
    body
}

/// Empty client id and `INVALID_CALL_ID`, the Hadoop 3.5.0 trailer for an edit
/// that was not logged from an RPC retry-cache request.
fn put_absent_rpc_ids(body: &mut Vec<u8>) {
    body.extend_from_slice(&0u16.to_be_bytes());
    body.extend_from_slice(&INVALID_CALL_ID.to_be_bytes());
}

fn put_utf8(body: &mut Vec<u8>, value: &str) {
    let bytes = value.as_bytes();
    body.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    body.extend_from_slice(bytes);
}

fn put_perm(body: &mut Vec<u8>, owner: &str, group: &str, mode: u16) {
    put_text(body, owner);
    put_text(body, group);
    body.extend_from_slice(&mode.to_be_bytes());
}

fn put_text(body: &mut Vec<u8>, value: &str) {
    body.push(value.len() as u8);
    body.extend_from_slice(value.as_bytes());
}

fn put_vint(body: &mut Vec<u8>, value: i64) {
    if (-112..=127).contains(&value) {
        body.push(value as u8);
        return;
    }
    let mut len = -112i64;
    let mut tmp = if value < 0 { !value } else { value };
    while tmp != 0 {
        tmp >>= 8;
        len -= 1;
    }
    body.push(len as u8);
    let mut shift = ((-112 - len - 1) * 8) as u32;
    let raw = if value < 0 { !value } else { value };
    loop {
        body.push(((raw >> shift) & 0xff) as u8);
        if shift < 8 {
            break;
        }
        shift -= 8;
    }
}

/// Twenty-seed walk. Prints the same `PROC` lines as `ProcessRandom`.
#[must_use]
pub fn process_walk() -> String {
    let mut nn = NameNodeProcess::new();
    let mut lines = Vec::new();
    let mut step = 0usize;
    let mut coverage = std::collections::BTreeMap::<&str, u32>::new();
    for seed in 1..=20 {
        if nn.role() != ProcessRole::Standby {
            nn.become_standby();
        }
        let path = format!("/proc/s{seed}");
        let refused = nn.mkdirs(&path, 0o755);
        let detail = match refused {
            Err(HdfsError::Remote { class, .. }) if class.ends_with("StandbyException") => {
                "StandbyException"
            }
            Ok(_) => "ok",
            Err(_) => "error",
        };
        push(&mut lines, &mut step, seed, "standby-write", detail);
        bump(&mut coverage, "standby-write");

        let dn = format!("dn-{seed}");
        let dn2 = format!("dn-b-{seed}");
        nn.register(&dn);
        nn.register(&dn2);
        push(&mut lines, &mut step, seed, "register", "ok");
        bump(&mut coverage, "register");

        nn.heartbeat(&dn, 1_000_000_000, 0, 1_000_000_000);
        nn.heartbeat(&dn2, 1_000_000_000, 0, 1_000_000_000);
        let future = 1_073_741_824 + seed as u64;
        let _ = nn.received(&dn, &format!("s{seed}"), future, 10, 2_000);
        push(
            &mut lines,
            &mut step,
            seed,
            "report-queued",
            &nn.pending_count().to_string(),
        );
        bump(&mut coverage, "report-queued");

        push(&mut lines, &mut step, seed, "heartbeat", "ok");
        bump(&mut coverage, "heartbeat");

        let _ = nn.become_active_logged();
        push(&mut lines, &mut step, seed, "to-active", "active");
        bump(&mut coverage, "to-active");
        push(
            &mut lines,
            &mut step,
            seed,
            "report-applied",
            &nn.pending_count().to_string(),
        );
        bump(&mut coverage, "report-applied");

        let safe = if nn.in_safemode() { "on" } else { "off" };
        push(&mut lines, &mut step, seed, "safemode", safe);
        bump(&mut coverage, "safemode");

        let edits = nn.mkdirs(&path, 0o755).expect("mkdir");
        note_edits(&mut nn, edits.len());
        push(&mut lines, &mut step, seed, "mkdir", "ok");
        bump(&mut coverage, "mkdir");

        let file = format!("{path}/f");
        let edits = nn
            .create(&file, "client", 1, 0o644, true, 134_217_728)
            .expect("create");
        note_edits(&mut nn, edits.len());
        push(&mut lines, &mut step, seed, "create", "ok");
        bump(&mut coverage, "create");

        nn.heartbeat(&dn, 1_000_000_000, 0, 1_000_000_000);
        nn.heartbeat(&dn2, 1_000_000_000, 0, 1_000_000_000);
        let (block, targets, edits) = nn.add_block(&file, "client", None, &[]).expect("addBlock");
        note_edits(&mut nn, edits.len());
        push(
            &mut lines,
            &mut step,
            seed,
            "addblock",
            &format!("targets={}", targets.len()),
        );
        bump(&mut coverage, "addblock");
        push(
            &mut lines,
            &mut step,
            seed,
            "placement",
            &format!("targets={}", targets.len()),
        );
        bump(&mut coverage, "placement");

        let storage = format!("s{seed}");
        let _ = nn.received(&dn, &storage, block.id, block.num_bytes, block.gen_stamp);
        let (closed, edits) = nn
            .complete(&file, "client", Some(block.num_bytes))
            .expect("complete");
        note_edits(&mut nn, edits.len());
        push(
            &mut lines,
            &mut step,
            seed,
            "complete",
            if closed { "true" } else { "false" },
        );
        bump(&mut coverage, "complete");

        let txid = nn.roll().expect("roll");
        push(&mut lines, &mut step, seed, "roll", &format!("txid={txid}"));
        bump(&mut coverage, "roll");
        bump(&mut coverage, "journal");

        let monitor = if nn.lease_monitor_running() {
            "running"
        } else {
            "stopped"
        };
        push(&mut lines, &mut step, seed, "lease-monitor", monitor);
        bump(&mut coverage, "lease-monitor");

        push(&mut lines, &mut step, seed, "jmx", nn.jmx_state());
        bump(&mut coverage, "jmx");

        push(
            &mut lines,
            &mut step,
            seed,
            "image",
            &nn.image_status(1).to_string(),
        );
        bump(&mut coverage, "image");

        let _ = nn.received(&dn, &storage, block.id, 10, block.gen_stamp);
        push(&mut lines, &mut step, seed, "report-full", "ok");
        bump(&mut coverage, "report-full");
    }
    for (name, count) in coverage {
        lines.push(format!("proc coverage {name}={count}"));
    }
    lines.push(format!("proc steps={step}"));
    lines.join("\n")
}

fn monotonic_ms() -> u64 {
    static START: OnceLock<(u64, Instant)> = OnceLock::new();
    let (origin_ms, start) = START.get_or_init(|| (wall_ms(), Instant::now()));
    origin_ms.saturating_add(u64::try_from(start.elapsed().as_millis()).unwrap_or(0))
}

fn image_checkpoint(name_dir: &Path) -> Option<(u64, u64)> {
    let current = name_dir.join("current");
    let mut best: Option<(u64, std::path::PathBuf)> = None;
    let entries = std::fs::read_dir(&current).ok()?;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(rest) = name.strip_prefix("fsimage_") else {
            continue;
        };
        if rest.len() != 19 || !rest.bytes().all(|byte| byte.is_ascii_digit()) {
            continue;
        }
        let txid = rest.parse().ok()?;
        if best.as_ref().is_some_and(|(have, _)| *have >= txid) {
            continue;
        }
        best = Some((txid, entry.path()));
    }
    let (txid, path) = best?;
    let modified = path.metadata().ok()?.modified().ok()?;
    let ms = modified
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0);
    Some((txid, ms))
}

fn wall_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn note_edits(nn: &mut NameNodeProcess, count: usize) {
    for _ in 0..count {
        let txid = nn.next_txid;
        nn.note_txid(txid);
    }
}

fn push(lines: &mut Vec<String>, step: &mut usize, seed: i32, kind: &str, detail: &str) {
    *step += 1;
    lines.push(format!("PROC {seed} {step} {kind} {detail}"));
}

fn bump(coverage: &mut std::collections::BTreeMap<&str, u32>, name: &'static str) {
    *coverage.entry(name).or_insert(0) += 1;
}

fn is_excluded_dn(addr: &NodeAddr, excluded: &[String]) -> bool {
    excluded.iter().any(|entry| {
        let e = entry.trim();
        !e.is_empty()
            && (e.eq_ignore_ascii_case(&addr.host)
                || e == addr.ip
                || e.eq_ignore_ascii_case(&format!("{}:{}", addr.host, addr.xfer))
                || e == format!("{}:{}", addr.ip, addr.xfer))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Opcodes whose Hadoop 3.5.0 body ends with an RPC client id and call id.
    const RPC_EDIT_CODES: &[u8] = &[
        OP_ADD,
        OP_ADD_BLOCK,
        OP_UPDATE_BLOCKS,
        OP_DELETE,
        OP_RENAME_OLD,
        OP_RENAME,
    ];

    #[test]
    fn rust_edits_use_hadoop_absent_rpc_ids() {
        let (bytes, edits) = rust_edit_segment();
        let codes: Vec<u8> = edits.iter().map(|edit| edit.code).collect();
        for code in RPC_EDIT_CODES {
            assert!(
                codes.contains(code),
                "segment missed opcode {code}; wrote {codes:?}"
            );
        }
        for edit in &edits {
            if RPC_EDIT_CODES.contains(&edit.code) {
                assert_absent_rpc_ids(edit.code, &edit.body);
            }
        }
        let frames = hdfs_journalnode::read_frames(&bytes).unwrap();
        for frame in &frames {
            if RPC_EDIT_CODES.contains(&frame.code) {
                assert_absent_rpc_ids(frame.code, &frame.body);
            }
        }
        let mut replay = crate::client::ClientNamesystem::new(1);
        replay.replay_segment(&bytes).unwrap();
        assert!(replay
            .get_file_info("/chip-data/prusa-metrics")
            .unwrap()
            .is_some());
        java_loads_edits(&bytes);
    }

    #[test]
    fn pipeline_recovery_edits_replay_the_bumped_stamp() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        for uuid in ["dn-a", "dn-b", "dn-c", "dn-d"] {
            nn.register_addr(uuid, "127.0.0.1", uuid, 9866);
            nn.heartbeat(uuid, 1_000_000_000, 0, 1_000_000_000);
        }
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(-67i32).to_be_bytes());
        bytes.extend_from_slice(&0i32.to_be_bytes());
        let mut txid = 1u64;
        bytes.extend(hdfs_journalnode::encode_marker(
            hdfs_journalnode::SegmentMarker::Start,
            txid,
        ));
        txid += 1;
        let push = |batch: Vec<PendingEdit>, bytes: &mut Vec<u8>, txid: &mut u64| {
            for edit in batch {
                bytes.extend(hdfs_journalnode::encode_edit(edit.code, *txid, &edit.body).unwrap());
                *txid += 1;
            }
        };
        push(nn.mkdirs("/pipe", 0o755).unwrap(), &mut bytes, &mut txid);
        push(
            nn.create("/pipe/f", "writer", 3, 0o644, true, 134_217_728)
                .unwrap(),
            &mut bytes,
            &mut txid,
        );
        let (block, targets, add) = nn.add_block("/pipe/f", "writer", None, &[]).unwrap();
        push(add, &mut bytes, &mut txid);
        assert_eq!(targets.len(), 3);
        let (bumped, _, stamp_edit) = nn.bump_block_generation_stamp(block.id, "writer").unwrap();
        assert!(bumped.gen_stamp > block.gen_stamp);
        push(stamp_edit, &mut bytes, &mut txid);
        let recovered = vec![targets[1].clone(), targets[2].clone(), "dn-d".to_string()];
        push(
            nn.update_pipeline(
                "writer",
                block.id,
                block.id,
                bumped.gen_stamp,
                8,
                &recovered,
            )
            .unwrap(),
            &mut bytes,
            &mut txid,
        );
        bytes.extend(hdfs_journalnode::encode_marker(
            hdfs_journalnode::SegmentMarker::End,
            txid,
        ));
        let mut replay = crate::client::ClientNamesystem::new(3);
        replay.replay_segment(&bytes).unwrap();
        let blocks = replay.file_blocks("/pipe/f").unwrap();
        assert_eq!(blocks[0].gen_stamp, bumped.gen_stamp);
        assert_eq!(blocks[0].num_bytes, 8);
        assert_eq!(replay.generation_stamp(), bumped.gen_stamp);
        let info = replay.get_file_info("/pipe/f").unwrap().unwrap();
        assert!(info.under_construction);
        assert_eq!(info.lease, "writer");
    }

    #[test]
    fn rust_replays_prior_empty_client_id_and_java_rpc_ids() {
        let (bytes, _) = rust_edit_segment();
        let prior_bytes = rewrite_rpc_trailers(&bytes, &[], 0);
        let mut prior = crate::client::ClientNamesystem::new(1);
        prior.replay_segment(&prior_bytes).unwrap();
        assert!(prior
            .get_file_info("/chip-data/prusa-metrics")
            .unwrap()
            .is_some());

        let java_ids = rewrite_rpc_trailers(&bytes, &[0x5a; 16], 7);
        let mut java = crate::client::ClientNamesystem::new(1);
        java.replay_segment(&java_ids).unwrap();
        assert!(java
            .get_file_info("/chip-data/prusa-metrics")
            .unwrap()
            .is_some());
    }

    fn rust_edit_segment() -> (Vec<u8>, Vec<PendingEdit>) {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.register_addr("dn-a", "10.0.0.8", "dn-a.example", 9866);
        nn.heartbeat("dn-a", 1_000_000_000, 0, 1_000_000_000);
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(-67i32).to_be_bytes());
        bytes.extend_from_slice(&0i32.to_be_bytes());
        let mut txid = 1u64;
        bytes.extend(hdfs_journalnode::encode_marker(
            hdfs_journalnode::SegmentMarker::Start,
            txid,
        ));
        txid += 1;
        let mut edits = Vec::new();
        let mut push = |batch: Vec<PendingEdit>, bytes: &mut Vec<u8>, txid: &mut u64| {
            for edit in batch {
                bytes.extend(hdfs_journalnode::encode_edit(edit.code, *txid, &edit.body).unwrap());
                *txid += 1;
                edits.push(edit);
            }
        };
        push(
            nn.mkdirs("/chip-data/prusa-metrics", 0o755).unwrap(),
            &mut bytes,
            &mut txid,
        );
        let copying = "/chip-data/prusa-metrics/.upload-fe656a3e3fb24f8c9bc65bdd473bd21._COPYING_";
        push(
            nn.create(copying, "client", 1, 0o644, false, 134_217_728)
                .unwrap(),
            &mut bytes,
            &mut txid,
        );
        let (block, _, add_block) = nn.add_block(copying, "client", None, &[]).unwrap();
        push(add_block, &mut bytes, &mut txid);
        nn.received("dn-a", "s1", block.id, 10, block.gen_stamp)
            .unwrap();
        let (_, close) = nn.complete(copying, "client", Some(10)).unwrap();
        push(close, &mut bytes, &mut txid);
        push(
            nn.rename(
                copying,
                "/chip-data/prusa-metrics/metrics.prom",
                false,
                false,
            )
            .unwrap(),
            &mut bytes,
            &mut txid,
        );
        push(
            nn.create(
                "/chip-data/prusa-metrics/rename2",
                "client",
                1,
                0o644,
                false,
                134_217_728,
            )
            .unwrap(),
            &mut bytes,
            &mut txid,
        );
        let (block, _, add_block) = nn
            .add_block("/chip-data/prusa-metrics/rename2", "client", None, &[])
            .unwrap();
        push(add_block, &mut bytes, &mut txid);
        nn.received("dn-a", "s1", block.id, 4, block.gen_stamp)
            .unwrap();
        let (_, close) = nn
            .complete("/chip-data/prusa-metrics/rename2", "client", Some(4))
            .unwrap();
        push(close, &mut bytes, &mut txid);
        push(
            nn.rename(
                "/chip-data/prusa-metrics/rename2",
                "/chip-data/prusa-metrics/renamed",
                false,
                true,
            )
            .unwrap(),
            &mut bytes,
            &mut txid,
        );
        let (_, _) = nn
            .set_replication("/chip-data/prusa-metrics/renamed", 1)
            .unwrap();
        push(
            nn.create(
                "/chip-data/prusa-metrics/open",
                "client",
                1,
                0o644,
                false,
                134_217_728,
            )
            .unwrap(),
            &mut bytes,
            &mut txid,
        );
        let (block, _, add_block) = nn
            .add_block("/chip-data/prusa-metrics/open", "client", None, &[])
            .unwrap();
        push(add_block, &mut bytes, &mut txid);
        nn.received("dn-a", "s1", block.id, 8, block.gen_stamp)
            .unwrap();
        let (_, lease) = nn
            .recover_lease("/chip-data/prusa-metrics/open", "other")
            .unwrap();
        push(lease, &mut bytes, &mut txid);
        let queued = nn.take_block_recoveries("dn-a");
        assert_eq!(queued.len(), 1, "recoverLease queued no block recovery");
        push(
            nn.commit_block_synchronization(
                queued[0].block_id,
                queued[0].new_stamp,
                8,
                true,
                false,
                &queued[0].locations,
                &["s1".into()],
            )
            .unwrap(),
            &mut bytes,
            &mut txid,
        );
        let (_, deleted) = nn
            .delete("/chip-data/prusa-metrics/metrics.prom", false)
            .unwrap();
        push(deleted, &mut bytes, &mut txid);
        bytes.extend(hdfs_journalnode::encode_marker(
            hdfs_journalnode::SegmentMarker::End,
            txid,
        ));
        (bytes, edits)
    }

    fn assert_absent_rpc_ids(code: u8, body: &[u8]) {
        assert!(
            body.len() >= 6,
            "opcode {code} body is {} bytes",
            body.len()
        );
        let trailer = &body[body.len() - 6..];
        assert_eq!(&trailer[..2], &[0, 0], "opcode {code} client id length");
        assert_eq!(
            &trailer[2..],
            &INVALID_CALL_ID.to_be_bytes(),
            "opcode {code} call id"
        );
    }

    fn rewrite_rpc_trailers(bytes: &[u8], client_id: &[u8], call_id: i32) -> Vec<u8> {
        let frames = hdfs_journalnode::read_frames(bytes).unwrap();
        let mut rebuilt = Vec::new();
        rebuilt.extend_from_slice(&bytes[..8]);
        for frame in frames {
            let mut body = frame.body;
            if RPC_EDIT_CODES.contains(&frame.code) {
                assert!(body.len() >= 6);
                body.truncate(body.len() - 6);
                body.extend_from_slice(&(client_id.len() as u16).to_be_bytes());
                body.extend_from_slice(client_id);
                body.extend_from_slice(&call_id.to_be_bytes());
            }
            rebuilt.extend(hdfs_journalnode::encode_edit(frame.code, frame.txid, &body).unwrap());
        }
        rebuilt
    }

    fn java_loads_edits(bytes: &[u8]) {
        let Some(hadoop) = hadoop_home() else {
            return;
        };
        let root = std::env::temp_dir().join(format!(
            "hdfs-java-replay-{}-{}",
            std::process::id(),
            wall_ms()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let edits = root.join("rust.edits");
        std::fs::write(&edits, bytes).unwrap();
        let java_home = std::env::var("JAVA_HOME")
            .unwrap_or_else(|_| "/usr/lib/jvm/java-21-openjdk-amd64".into());
        let javac = std::path::Path::new(&java_home).join("bin/javac");
        let java = std::path::Path::new(&java_home).join("bin/java");
        let hadoop_bin = hadoop.join("bin/hadoop");
        let classpath = std::process::Command::new(&hadoop_bin)
            .args(["classpath", "--glob"])
            .output()
            .expect("hadoop classpath");
        assert!(
            classpath.status.success(),
            "hadoop classpath: {}",
            String::from_utf8_lossy(&classpath.stderr)
        );
        let cp = String::from_utf8(classpath.stdout).unwrap();
        let classes = root.join("classes");
        std::fs::create_dir_all(&classes).unwrap();
        let source =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("harness/LoadRustEdits.java");
        let compiled = std::process::Command::new(&javac)
            .args([
                "--release",
                "17",
                "-cp",
                cp.trim(),
                "-d",
                classes.to_str().unwrap(),
                source.to_str().unwrap(),
            ])
            .output()
            .expect("javac LoadRustEdits");
        assert!(
            compiled.status.success(),
            "javac LoadRustEdits: {}",
            String::from_utf8_lossy(&compiled.stderr)
        );
        let loaded = std::process::Command::new(&java)
            .args([
                "-cp",
                &format!("{}:{}", classes.display(), cp.trim()),
                "org.apache.hadoop.hdfs.server.namenode.LoadRustEdits",
                edits.to_str().unwrap(),
                root.join("nn").to_str().unwrap(),
            ])
            .output()
            .expect("java LoadRustEdits");
        let stdout = String::from_utf8_lossy(&loaded.stdout);
        let stderr = String::from_utf8_lossy(&loaded.stderr);
        assert!(
            loaded.status.success(),
            "Java Hadoop 3.5.0 failed to replay Rust edits:\n{stdout}\n{stderr}"
        );
        assert!(
            stdout.contains("loaded"),
            "Java load printed no success line:\n{stdout}\n{stderr}"
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    fn hadoop_home() -> Option<std::path::PathBuf> {
        let mut candidates = Vec::new();
        if let Ok(home) = std::env::var("HADOOP_HOME") {
            candidates.push(std::path::PathBuf::from(home));
        }
        candidates.push(std::path::PathBuf::from(
            "/home/ubuntu/.cache/hdfs-rs/hadoop/hadoop-3.5.0",
        ));
        candidates.push(std::path::PathBuf::from("/tmp/hadoop-dist/hadoop-3.5.0"));
        candidates
            .into_iter()
            .find(|path| path.join("bin/hadoop").is_file())
    }

    #[test]
    fn an_applied_edit_must_be_the_next_txid() {
        let mut nn = NameNodeProcess::new();
        nn.note_applied(1).unwrap();
        assert_eq!(nn.txid(), 1);
        let err = nn.note_applied(3).unwrap_err();
        assert!(err.to_string().contains("not one past"), "{err}");
        assert_eq!(nn.txid(), 1);
        assert_eq!(nn.role(), ProcessRole::Standby);
    }

    #[test]
    fn create_honors_configured_defaults_and_client_overrides_across_restart() {
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-create-defaults-{}-{}",
            std::process::id(),
            wall_ms()
        ));
        let _ = std::fs::remove_dir_all(&scratch);
        crate::standby::write_fresh_name_dir(&scratch).unwrap();
        let settings = hdfs_config::HdfsSettings {
            dfs_replication: 2,
            dfs_blocksize: 64 * 1024 * 1024,
            ..hdfs_config::HdfsSettings::default()
        };

        let mut nn = NameNodeProcess::load(&scratch, &[]).unwrap();
        nn.apply_settings(&settings);
        nn.become_active_logged().unwrap();
        nn.mkdirs("/data", 0o755).unwrap();
        nn.create("/data/defaults", "client", 0, 0o644, true, 0)
            .unwrap();
        nn.complete("/data/defaults", "client", Some(0)).unwrap();
        nn.create("/data/explicit", "client", 1, 0o644, true, 32 * 1024 * 1024)
            .unwrap();
        nn.complete("/data/explicit", "client", Some(0)).unwrap();

        let defaults = nn.get_file_info("/data/defaults").unwrap().unwrap();
        assert_eq!(defaults.replication, 2);
        assert_eq!(defaults.block_size, 64 * 1024 * 1024);
        let explicit = nn.get_file_info("/data/explicit").unwrap().unwrap();
        assert_eq!(explicit.replication, 1);
        assert_eq!(explicit.block_size, 32 * 1024 * 1024);

        nn.set_safe_mode("enter").unwrap();
        nn.save_namespace().unwrap();
        nn.set_safe_mode("leave").unwrap();
        let mut loaded = NameNodeProcess::load(&scratch, &[]).unwrap();
        loaded.apply_settings(&settings);
        let defaults = loaded.get_file_info("/data/defaults").unwrap().unwrap();
        assert_eq!(defaults.replication, 2);
        assert_eq!(defaults.block_size, 64 * 1024 * 1024);
        let explicit = loaded.get_file_info("/data/explicit").unwrap().unwrap();
        assert_eq!(explicit.replication, 1);
        assert_eq!(explicit.block_size, 32 * 1024 * 1024);
        let _ = std::fs::remove_dir_all(&scratch);
    }

    pub(super) fn journal_segment(edits: &[PendingEdit]) -> (Vec<u8>, u64) {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(-67i32).to_be_bytes());
        bytes.extend_from_slice(&0i32.to_be_bytes());
        let mut txid = 1u64;
        bytes.extend(hdfs_journalnode::encode_marker(
            hdfs_journalnode::SegmentMarker::Start,
            txid,
        ));
        txid += 1;
        for edit in edits {
            bytes.extend(hdfs_journalnode::encode_edit(edit.code, txid, &edit.body).unwrap());
            txid += 1;
        }
        bytes.extend(hdfs_journalnode::encode_marker(
            hdfs_journalnode::SegmentMarker::End,
            txid,
        ));
        (bytes, txid)
    }

    #[test]
    fn apply_remote_tail_drains_ready_pending_ibrs_and_keeps_future_ones() {
        let mut active = NameNodeProcess::new();
        active.become_active_logged().unwrap();
        active.register("dn-a");
        active.heartbeat("dn-a", 1_000_000_000, 0, 1_000_000_000);
        let mut edits = Vec::new();
        edits.extend(active.mkdirs("/tail", 0o755).unwrap());
        edits.extend(
            active
                .create("/tail/f", "client", 1, 0o644, true, 134_217_728)
                .unwrap(),
        );
        let (block, _, add) = active.add_block("/tail/f", "client", None, &[]).unwrap();
        edits.extend(add);
        let (bytes, end_txid) = journal_segment(&edits);

        let mut standby = NameNodeProcess::new();
        standby.register("dn-a");
        standby.heartbeat("dn-a", 1_000_000_000, 0, 1_000_000_000);
        standby
            .received("dn-a", "s1", block.id, 8, block.gen_stamp)
            .unwrap();
        let future_stamp = block.gen_stamp.saturating_add(50);
        standby
            .received("dn-a", "s1", block.id + 1, 4, future_stamp)
            .unwrap();
        assert_eq!(standby.pending_count(), 2);
        assert!(standby.holders(block.id).is_empty());

        let tail = crate::qtail::Tail {
            segments: vec![crate::qtail::SegmentBytes {
                start: 1,
                end: end_txid,
                bytes,
            }],
            limit: end_txid,
        };
        standby.apply_remote_tail(&tail).unwrap();
        assert!(
            standby.holders(block.id).contains(&"dn-a".to_string()),
            "matching pending IBR was not applied after the tail"
        );
        assert_eq!(
            standby.pending_count(),
            1,
            "still-future IBR was dropped while tailing"
        );

        standby.become_active_logged().unwrap();
        assert_eq!(
            standby.pending_count(),
            0,
            "promotion must drop unmatched future IBRs"
        );
    }

    #[test]
    fn a_segment_start_past_the_namespace_is_refused() {
        let mut nn = NameNodeProcess::new();
        let err = nn.accept_segment_start(5).unwrap_err();
        assert!(err.to_string().contains("not one behind"), "{err}");
        assert_eq!(nn.txid(), 0);
        assert_eq!(nn.role(), ProcessRole::Standby);
    }

    #[test]
    fn catch_up_errors_when_the_quorum_is_short() {
        let mut nn = NameNodeProcess::new();
        let missing = std::path::PathBuf::from("/tmp/hdfs-rs-missing-journal-promo");
        let err = nn
            .catch_up_until(&[missing.clone(), missing], None, 1)
            .unwrap_err();
        assert!(err.to_string().contains("catch-up"), "{err}");
        assert_eq!(nn.txid(), 0);
        assert_eq!(nn.role(), ProcessRole::Standby);
    }

    #[test]
    fn process_random_matches_java() {
        let rust = process_walk();
        let Ok(path) = std::env::var("HDFS_PROCESS_JAVA") else {
            assert!(rust.contains("proc steps=340"), "{rust}");
            return;
        };
        let java = std::fs::read_to_string(path).expect("java walk");
        let java_lines: Vec<&str> = java
            .lines()
            .filter(|line| line.starts_with("PROC ") || line.starts_with("proc "))
            .collect();
        let rust_lines: Vec<&str> = rust.lines().collect();
        assert_eq!(java_lines, rust_lines);
    }

    /// The served process loads the image and the edits, and the RPC/HTTP
    /// server answers version, reports, deletes, and image upload.
    #[test]
    fn process_server_covers_the_review() {
        if let (Ok(name), Ok(journal)) = (
            std::env::var("HDFS_PROCESS_NAME"),
            std::env::var("HDFS_PROCESS_JOURNAL"),
        ) {
            let loaded = NameNodeProcess::load(
                std::path::Path::new(&name),
                &[std::path::PathBuf::from(journal)],
            )
            .expect("load image and edits");
            assert!(
                loaded.get_file_info("/proc/s1").unwrap().is_some(),
                "served namespace missed the tailed edits"
            );
            assert_ne!(loaded.block_pool(), "BP-1");
            assert_ne!(loaded.identity().namespace_id, 0);
        }
        let missing = std::env::temp_dir().join(format!("hdfs-missing-{}", wall_ms()));
        let err = match NameNodeProcess::load(&missing, &[]) {
            Err(err) => err,
            Ok(_) => panic!("missing image loaded"),
        };
        assert!(
            !err.to_string().contains("BP-0"),
            "missing image must not fall back to an empty namespace: {err}"
        );
        assert!(prepare_served(&missing, &[]).is_err());
        assert!(peek_served().is_none());
        let corrupt = std::env::temp_dir().join(format!("hdfs-corrupt-{}", wall_ms()));
        let _ = write_name_dir(&corrupt);
        std::fs::write(
            corrupt
                .join("current")
                .join("fsimage_0000000000000000000.md5"),
            "00000000000000000000000000000000 *fsimage_0000000000000000000\n",
        )
        .unwrap();
        match NameNodeProcess::load(&corrupt, &[]) {
            Err(_) => {}
            Ok(_) => panic!("corrupt image loaded"),
        }

        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn.register_addr("dn-a", "10.0.0.8", "dn-a.example", 9866);
        nn.heartbeat("dn-a", 1_000_000_000, 0, 1_000_000_000);
        nn.mkdirs("/three", 0o755).unwrap();
        nn.create("/three/f", "client", 1, 0o644, true, 134_217_728)
            .unwrap();
        let missing = nn.create("/no/such/f", "client", 1, 0o644, false, 134_217_728);
        assert!(
            missing.is_err(),
            "createParent false must not invent parents"
        );
        let mut last = None;
        for _ in 0..3 {
            let (block, targets, edits) = nn.add_block("/three/f", "client", None, &[]).unwrap();
            assert_eq!(targets, vec!["dn-a".to_string()]);
            assert_eq!(nn.node("dn-a").unwrap().xfer, 9866);
            assert_eq!(nn.node("dn-a").unwrap().host, "dn-a.example");
            let body = &edits
                .iter()
                .find(|edit| edit.code == OP_ADD_BLOCK)
                .unwrap()
                .body;
            let count = body[body_path_end("/three/f")] as i8;
            assert!(
                count == 1 || count == 2,
                "addBlock edit listed {count} blocks"
            );
            nn.received("dn-a", "s1", block.id, 10, block.gen_stamp)
                .unwrap();
            last = Some(block);
        }
        let last = last.unwrap();
        assert_eq!(nn.holders(last.id), vec!["dn-a".to_string()]);
        nn.deleted("dn-a", "s1", last.id, 10, last.gen_stamp)
            .unwrap();
        assert!(nn.holders(last.id).is_empty(), "deleted replica stayed");

        nn.heartbeat("dn-b", 2_000_000_000, 0, 2_000_000_000);
        let (_, _, cap_used_rem) = {
            let stats = nn.stats();
            (stats.0, stats.1, (stats.2, stats.3, stats.4))
        };
        assert_eq!(cap_used_rem.0, 3_000_000_000, "jmx capacity was not summed");

        server_round_trip();
    }

    fn body_path_end(path: &str) -> usize {
        2 + path.len()
    }

    fn server_round_trip() {
        use std::io::Write;
        use std::net::{TcpListener, TcpStream};
        use std::sync::atomic::AtomicBool;
        use std::thread;
        use std::time::Duration;

        use hdfs_journalnode::{Epoch, JournalFormat, Quorum};
        use hdfs_proto::vendor::hadoop::common::{
            HaRequestSource, HaStateChangeRequestInfoProto, TransitionToActiveRequestProto,
        };
        use hdfs_proto::vendor::hadoop::hdfs::datanode::{
            DatanodeRegistrationProto, RegisterDatanodeRequestProto,
        };
        use hdfs_proto::vendor::hadoop::hdfs::{
            DatanodeIdProto, ExportedBlockKeysProto, StorageInfoProto, VersionRequestProto,
            VersionResponseProto,
        };
        use prost::Message;

        let scratch =
            std::env::temp_dir().join(format!("hdfs-proc-{}-{}", std::process::id(), wall_ms()));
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
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let http = TcpListener::bind("127.0.0.1:0").unwrap();
        let http_port = http.local_addr().unwrap().port();
        drop(http);
        let name = write_name_dir(&scratch.join("name"));
        let mut loaded = NameNodeProcess::load(&name, &[]).expect("load");
        loaded.set_hard_limit_ms(2_000);
        loaded.set_name_dir(name.clone());
        let expect = loaded.identity().clone();
        install_served(loaded);
        let served = peek_served().expect("served process");
        crate::ha::set_http_address(&format!("127.0.0.1:{http_port}"));
        let stop = AtomicBool::new(false);
        thread::spawn(move || {
            crate::ha::serve_ha(
                listener,
                dirs,
                "ns1".into(),
                JournalFormat::hadoop_3_5(7, "CID-test"),
                1,
                crate::ha::FailoverLease::held(),
                &stop,
            )
            .unwrap();
        });
        thread::sleep(Duration::from_millis(80));
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client.write_all(b"hrpc").unwrap();
        client.write_all(&[9, 0, 0]).unwrap();
        {
            let user = crate::security::process_user();
            let mut ctx = Vec::new();
            hdfs_proto::vendor::hadoop::common::RpcRequestHeaderProto {
                rpc_kind: None,
                rpc_op: None,
                call_id: -3,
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
            hdfs_proto::vendor::hadoop::common::IpcConnectionContextProto {
                user_info: Some(hdfs_proto::vendor::hadoop::common::UserInformationProto {
                    effective_user: Some(user),
                    real_user: None,
                }),
                protocol: Some("org.apache.hadoop.hdfs.protocol.ClientProtocol".into()),
            }
            .encode_length_delimited(&mut ctx)
            .unwrap();
            client.write_all(&(ctx.len() as u32).to_be_bytes()).unwrap();
            client.write_all(&ctx).unwrap();
            client.flush().unwrap();
        }
        let version = rpc_bytes(
            &mut client,
            1,
            "versionRequest",
            &VersionRequestProto {}.encode_to_vec(),
        );
        let version = VersionResponseProto::decode(version.as_slice()).expect("versionRequest");
        assert_eq!(version.info.block_pool_id, expect.block_pool);
        assert_eq!(
            version.info.storage_info.namespce_id,
            expect.namespace_id as u32
        );
        assert_eq!(version.info.storage_info.cluster_id, expect.cluster_id);
        assert_eq!(version.info.storage_info.c_time, expect.ctime as u64);
        assert_eq!(version.info.capabilities, Some(1));

        let refused = rpc_raw(
            &mut client,
            2,
            "mkdirs",
            &hdfs_proto::vendor::hadoop::hdfs::MkdirsRequestProto {
                src: "/standby".into(),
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

        let registration = registration_proto();
        let _ = rpc_bytes(
            &mut client,
            8,
            "registerDatanode",
            &RegisterDatanodeRequestProto {
                registration: registration.clone(),
            }
            .encode_to_vec(),
        );
        let _ = rpc_bytes(
            &mut client,
            9,
            "blockReport",
            &hdfs_proto::vendor::hadoop::hdfs::datanode::BlockReportRequestProto {
                registration: registration.clone(),
                block_pool_id: expect.block_pool.clone(),
                reports: vec![
                    hdfs_proto::vendor::hadoop::hdfs::datanode::StorageBlockReportProto {
                        storage: hdfs_proto::vendor::hadoop::hdfs::DatanodeStorageProto {
                            storage_uuid: "s1".into(),
                            state: None,
                            storage_type: None,
                        },
                        blocks: vec![2, 0, 50, 10, 1000, 51, 10, 5_000],
                        number_of_blocks: None,
                        blocks_buffers: Vec::new(),
                    },
                ],
                context: None,
            }
            .encode_to_vec(),
        );
        {
            let guard = served.read().unwrap_or_else(|err| err.into_inner());
            assert!(
                guard.holders(50).contains(&"dn-a".to_string()),
                "standby dropped a non-future block"
            );
            assert_eq!(guard.pending_count(), 1, "future block was not queued");
        }

        let _ = rpc_bytes(
            &mut client,
            3,
            "transitionToActive",
            &TransitionToActiveRequestProto {
                req_info: HaStateChangeRequestInfoProto {
                    req_source: HaRequestSource::RequestByUser as i32,
                },
            }
            .encode_to_vec(),
        );
        let registration = DatanodeRegistrationProto {
            datanode_id: DatanodeIdProto {
                ip_addr: "10.0.0.8".into(),
                host_name: "dn-a.example".into(),
                datanode_uuid: "dn-a".into(),
                xfer_port: 9866,
                info_port: 9864,
                ipc_port: 9867,
                info_secure_port: Some(0),
            },
            storage_info: StorageInfoProto {
                layout_version: (-67i32) as u32,
                namespce_id: 7,
                cluster_id: "CID-test".into(),
                c_time: 0,
            },
            keys: ExportedBlockKeysProto {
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
        };
        let _ = rpc_bytes(
            &mut client,
            4,
            "registerDatanode",
            &RegisterDatanodeRequestProto {
                registration: registration.clone(),
            }
            .encode_to_vec(),
        );
        let heartbeat = hdfs_proto::vendor::hadoop::hdfs::datanode::HeartbeatRequestProto {
            registration,
            reports: vec![hdfs_proto::vendor::hadoop::hdfs::StorageReportProto {
                #[allow(deprecated)]
                storage_uuid: "s1".into(),
                failed: Some(false),
                capacity: Some(1_000_000_000),
                dfs_used: Some(0),
                remaining: Some(1_000_000_000),
                block_pool_used: Some(0),
                storage: Some(hdfs_proto::vendor::hadoop::hdfs::DatanodeStorageProto {
                    storage_uuid: "s1".into(),
                    state: None,
                    storage_type: None,
                }),
                non_dfs_used: Some(0),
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
        let _ = rpc_bytes(&mut client, 5, "sendHeartbeat", &heartbeat.encode_to_vec());

        let mkdir = hdfs_proto::vendor::hadoop::hdfs::MkdirsRequestProto {
            src: "/rpc".into(),
            masked: hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto { perm: 0o755 },
            create_parent: true,
            unmasked: None,
        };
        let _ = rpc_bytes(&mut client, 6, "mkdirs", &mkdir.encode_to_vec());
        let journal = scratch.join("jn0/ns1/current/edits_inprogress_0000000000000000002");
        let bytes = std::fs::read(&journal).expect("journal segment");
        assert!(
            bytes.windows(4).any(|window| window == b"/rpc"),
            "mkdir did not journal"
        );

        let jmx = http_get(http_port, "/jmx");
        assert!(jmx.contains("200"), "{jmx}");
        assert!(jmx.contains("NameNodeStatus"), "{jmx}");
        let missing = http_get(http_port, "/not-a-page");
        assert!(missing.contains("404"), "{missing}");

        let created = rpc_raw(
            &mut client,
            10,
            "create",
            &hdfs_proto::vendor::hadoop::hdfs::CreateRequestProto {
                src: "/lease/empty".into(),
                masked: hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto { perm: 0o644 },
                client_name: "client".into(),
                create_flag: 1,
                create_parent: true,
                replication: 1,
                block_size: 134_217_728,
                crypto_protocol_version: Vec::new(),
                unmasked: None,
                ec_policy_name: None,
                storage_policy: None,
            }
            .encode_to_vec(),
        );
        assert!(created.exception_class_name.is_none(), "{created:?}");
        thread::sleep(Duration::from_millis(1_200));
        let still = rpc_raw(
            &mut client,
            11,
            "create",
            &hdfs_proto::vendor::hadoop::hdfs::CreateRequestProto {
                src: "/lease/empty".into(),
                masked: hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto { perm: 0o644 },
                client_name: "client".into(),
                create_flag: 1,
                create_parent: true,
                replication: 1,
                block_size: 134_217_728,
                crypto_protocol_version: Vec::new(),
                unmasked: None,
                ec_policy_name: None,
                storage_policy: None,
            }
            .encode_to_vec(),
        );
        let still_msg = format!("{still:?}");
        assert!(
            still_msg.contains("lease is held"),
            "empty file expired before the hard limit: {still_msg}"
        );
        thread::sleep(Duration::from_millis(2_500));
        let later = rpc_raw(
            &mut client,
            12,
            "create",
            &hdfs_proto::vendor::hadoop::hdfs::CreateRequestProto {
                src: "/lease/empty".into(),
                masked: hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto { perm: 0o644 },
                client_name: "client".into(),
                create_flag: 1,
                create_parent: true,
                replication: 1,
                block_size: 134_217_728,
                crypto_protocol_version: Vec::new(),
                unmasked: None,
                ec_policy_name: None,
                storage_policy: None,
            }
            .encode_to_vec(),
        );
        let later_msg = format!("{later:?}");
        assert!(
            later_msg.contains("already exists"),
            "file stayed open past the hard limit: {later_msg}"
        );

        let young = http_put(http_port, 9, b"young");
        assert!(young.contains("409"), "fresh image must reject: {young}");
        age_image(&name, 4_000);
        let old = http_put(http_port, 10, b"old-checkpoint");
        assert!(old.contains("200"), "old image must accept: {old}");
        assert!(name
            .join("current")
            .join("fsimage_0000000000000000010")
            .is_file());
    }

    fn registration_proto() -> hdfs_proto::vendor::hadoop::hdfs::datanode::DatanodeRegistrationProto
    {
        use hdfs_proto::vendor::hadoop::hdfs::{
            DatanodeIdProto, ExportedBlockKeysProto, StorageInfoProto,
        };
        hdfs_proto::vendor::hadoop::hdfs::datanode::DatanodeRegistrationProto {
            datanode_id: DatanodeIdProto {
                ip_addr: "10.0.0.8".into(),
                host_name: "dn-a.example".into(),
                datanode_uuid: "dn-a".into(),
                xfer_port: 9866,
                info_port: 9864,
                ipc_port: 9867,
                info_secure_port: Some(0),
            },
            storage_info: StorageInfoProto {
                layout_version: (-67i32) as u32,
                namespce_id: 671_032_138,
                cluster_id: "CID-review".into(),
                c_time: 1_797_886_878_179,
            },
            keys: ExportedBlockKeysProto {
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
        }
    }

    fn write_name_dir(dir: &std::path::Path) -> std::path::PathBuf {
        let current = dir.join("current");
        std::fs::create_dir_all(&current).unwrap();
        std::fs::write(
            current.join("VERSION"),
            "namespaceID=671032138\nclusterID=CID-review\ncTime=1797886878179\nlayoutVersion=-67\nblockpoolID=BP-671032138-127.0.0.1-1797886878179\nstorageType=NAME_NODE\n",
        )
        .unwrap();
        let image = current.join("fsimage_0000000000000000000");
        let mut file = std::fs::File::create(&image).unwrap();
        let mut namespace = crate::namespace::Namespace::fresh(671_032_138);
        namespace
            .add_file(crate::namespace::NewFile {
                inode_id: 16_386,
                path: "/standby-block".into(),
                replication: 1,
                mtime: 1,
                atime: 1,
                block_size: 128,
                blocks: vec![crate::namespace::BlockMeta {
                    id: 50,
                    num_bytes: 10,
                    gen_stamp: 1000,
                }],
                user: "hdfs".into(),
                group: "supergroup".into(),
                mode: 0o644,
                client_name: String::new(),
                client_machine: String::new(),
                overwrite: false,
                storage_policy: 0,
                ec_policy_id: 0,
                under_construction: false,
            })
            .unwrap();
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
        dir.to_path_buf()
    }

    fn age_image(dir: &std::path::Path, seconds: u64) {
        let image = dir.join("current").join("fsimage_0000000000000000000");
        let file = std::fs::File::options().write(true).open(&image).unwrap();
        let when = std::time::SystemTime::now() - std::time::Duration::from_secs(seconds);
        file.set_modified(when).unwrap();
    }

    fn http_put(port: u16, txid: u64, body: &[u8]) -> String {
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        let req = format!(
            "PUT /imagetransfer?txid={txid} HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(req.as_bytes()).unwrap();
        stream.write_all(body).unwrap();
        let mut text = String::new();
        stream.read_to_string(&mut text).unwrap();
        text
    }

    fn rpc_bytes(stream: &mut std::net::TcpStream, id: i32, method: &str, body: &[u8]) -> Vec<u8> {
        let header = rpc_raw(stream, id, method, body);
        assert!(
            header.exception_class_name.is_none(),
            "{method}: {header:?}"
        );
        // The success body is read by rpc_raw's caller via a second read.
        // rpc_raw returns the header; the payload is stashed on the stream
        // only if we read it here. Re-read is not possible, so rpc_raw
        // stores the last payload in a thread local.
        LAST_BODY.with(|slot| slot.borrow().clone())
    }

    thread_local! {
        static LAST_BODY: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
    }

    fn rpc_raw(
        stream: &mut std::net::TcpStream,
        id: i32,
        method: &str,
        body: &[u8],
    ) -> hdfs_proto::vendor::hadoop::common::RpcResponseHeaderProto {
        use hdfs_proto::vendor::hadoop::common::{
            RequestHeaderProto, RpcRequestHeaderProto, RpcResponseHeaderProto,
        };
        use prost::Message;
        use std::io::{Read, Write};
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
        write_delim(&mut frame, body);
        let len = u32::try_from(frame.len()).unwrap();
        stream.write_all(&len.to_be_bytes()).unwrap();
        stream.write_all(&frame).unwrap();
        stream.flush().unwrap();
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).unwrap();
        let mut payload = vec![0u8; u32::from_be_bytes(len_buf) as usize];
        stream.read_exact(&mut payload).unwrap();
        let (header_bytes, header_len) = delim(&payload);
        let header = RpcResponseHeaderProto::decode(header_bytes).unwrap();
        let rest = &payload[header_len..];
        let body = if rest.is_empty() {
            Vec::new()
        } else {
            delim(rest).0.to_vec()
        };
        LAST_BODY.with(|slot| *slot.borrow_mut() = body);
        header
    }

    fn write_delim(out: &mut Vec<u8>, bytes: &[u8]) {
        let mut value = bytes.len();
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
        out.extend_from_slice(bytes);
    }

    fn delim(data: &[u8]) -> (&[u8], usize) {
        let mut value = 0usize;
        let mut at = 0usize;
        for (index, byte) in data.iter().enumerate() {
            value |= usize::from(byte & 0x7f) << (index * 7);
            if byte & 0x80 == 0 {
                at = index + 1;
                break;
            }
        }
        (&data[at..at + value], at + value)
    }

    fn http_get(port: u16, path: &str) -> String {
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        let req = format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
        stream.write_all(req.as_bytes()).unwrap();
        let mut body = String::new();
        stream.read_to_string(&mut body).unwrap();
        body
    }

    #[test]
    fn rpc_delete_snapshot_releases_blocks_held_only_by_that_snapshot() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        for uuid in ["dn-a", "dn-b", "dn-c"] {
            nn.register_addr(uuid, "127.0.0.1", uuid, 9866);
            nn.heartbeat(uuid, 1_000_000_000, 0, 1_000_000_000);
        }
        nn.mkdirs("/snaproot", 0o755).unwrap();
        nn.allow_snapshot("/snaproot").unwrap();
        nn.create("/snaproot/f", "writer", 3, 0o644, true, 134_217_728)
            .unwrap();
        let (block, _, _) = nn.add_block("/snaproot/f", "writer", None, &[]).unwrap();
        nn.complete("/snaproot/f", "writer", None).unwrap();
        nn.create_snapshot("/snaproot", Some("s1")).unwrap();
        nn.delete("/snaproot/f", false).unwrap();
        assert!(
            nn.block_replication(block.id).is_some(),
            "snapshot must keep the block after the live file is deleted"
        );
        nn.delete_snapshot("/snaproot", "s1").unwrap();
        assert!(
            nn.block_replication(block.id).is_none(),
            "deleteSnapshot must release a block held only by the deleted snapshot"
        );
    }

    #[test]
    fn standby_save_namespace_interacts_with_checkpoints_and_uploads() {
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-save-namespace-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&scratch);
        crate::standby::write_fresh_name_dir(&scratch).unwrap();
        let mut nn = NameNodeProcess::load(&scratch, &[]).unwrap();
        let mut active = NameNodeProcess::new();
        active.become_active_logged().unwrap();
        let apply = |nn: &mut NameNodeProcess, edits: Vec<crate::process::PendingEdit>| {
            let mut bytes = Vec::new();
            let start = nn.txid() + 1;
            let mut txid = start;
            bytes.extend_from_slice(&(-67i32).to_be_bytes());
            bytes.extend_from_slice(&0i32.to_be_bytes());
            bytes.extend(hdfs_journalnode::encode_marker(
                hdfs_journalnode::SegmentMarker::Start,
                txid,
            ));
            txid += 1;
            for edit in edits {
                bytes.extend(hdfs_journalnode::encode_edit(edit.code, txid, &edit.body).unwrap());
                txid += 1;
            }
            bytes.extend(hdfs_journalnode::encode_marker(
                hdfs_journalnode::SegmentMarker::End,
                txid,
            ));
            let tail = crate::qtail::Tail {
                segments: vec![crate::qtail::SegmentBytes {
                    start,
                    end: txid,
                    bytes,
                }],
                limit: txid,
            };
            nn.apply_remote_tail(&tail).unwrap();
        };
        apply(&mut nn, active.mkdirs("/saved", 0o755).unwrap());
        assert_eq!(nn.role(), ProcessRole::Standby);
        let current = scratch.join("current");
        let txid = nn.txid();
        let image = current.join(format!("fsimage_{txid:019}"));

        let err = nn.save_namespace().unwrap_err().to_string();
        assert!(err.contains("Safe mode should be turned ON"), "{err}");
        assert!(!image.exists());

        nn.set_safe_mode("enter").unwrap();
        assert!(nn.save_namespace_conditional(0, 0).unwrap());
        assert!(image.is_file());
        assert_eq!(nn.checkpoint_txid(), txid);
        assert!(nn.checkpoint_ms() > 0);
        assert!(nn.save_standby_checkpoint().unwrap().is_none());

        for role in [ProcessRole::Standby, ProcessRole::Observer] {
            nn.role = role;
            assert!(!nn.save_namespace_conditional(3600, 10).unwrap());
        }
        nn.role = ProcessRole::Standby;

        // Age the latest image beyond the requested time window.
        std::fs::OpenOptions::new()
            .write(true)
            .open(&image)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(100))
            .unwrap();
        assert!(nn.save_namespace_conditional(10, 10).unwrap());
        assert!(!nn.save_namespace_conditional(10, 10).unwrap());

        apply(&mut nn, active.mkdirs("/later", 0o755).unwrap());
        let later = nn.txid();
        assert!(!nn.save_namespace_conditional(3600, 10).unwrap());
        assert!(nn.save_namespace_conditional(3600, 0).unwrap());
        assert_eq!(nn.checkpoint_txid(), later);

        // After new transactions the periodic checkpointer resumes.
        apply(&mut nn, active.mkdirs("/periodic", 0o755).unwrap());
        assert!(nn.save_standby_checkpoint().unwrap().is_some());
        let periodic = nn.txid();

        // An upload for another transaction that finishes late must not
        // replace the newer checkpoint recorded by a manual save.
        nn.role = ProcessRole::Active;
        apply(&mut nn, active.mkdirs("/upload", 0o755).unwrap());
        let upload = nn.txid();
        assert!(upload > periodic);
        for entry in std::fs::read_dir(&current).unwrap().flatten() {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with("fsimage_") && !name.ends_with(".md5") {
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(entry.path())
                    .unwrap()
                    .set_modified(
                        std::time::SystemTime::now() - std::time::Duration::from_secs(4000),
                    )
                    .unwrap();
            }
        }
        assert_eq!(nn.admit_upload(upload, wall_ms()), 200);
        let err = nn.save_namespace().unwrap_err().to_string();
        assert!(err.contains("FS image is being downloaded"), "{err}");
        nn.finish_upload(upload, wall_ms(), false);

        assert_eq!(nn.admit_upload(upload, wall_ms()), 200);
        apply(
            &mut nn,
            active.mkdirs("/after-upload-started", 0o755).unwrap(),
        );
        nn.save_namespace().unwrap();
        let newest = nn.txid();
        nn.finish_upload(upload, wall_ms(), true);
        assert_eq!(nn.checkpoint_txid(), newest);
        assert_eq!(nn.admit_upload(newest, wall_ms()), 409);

        let loaded = NameNodeProcess::load(&scratch, &[]).unwrap();
        assert_eq!(loaded.checkpoint_txid(), newest);
        assert!(loaded.get_file_info("/saved").unwrap().is_some());
        assert!(loaded
            .get_file_info("/after-upload-started")
            .unwrap()
            .is_some());
        let _ = std::fs::remove_dir_all(&scratch);
    }
    #[test]
    fn interrupted_save_namespace_recovers_its_matching_checksum() {
        let scratch = std::env::temp_dir().join(format!(
            "hdfs-save-checksum-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&scratch);
        crate::standby::write_fresh_name_dir(&scratch).unwrap();
        let mut nn = NameNodeProcess::load(&scratch, &[]).unwrap();
        nn.ns.set_txid(5);
        nn.write_saved_namespace().unwrap();
        let current = scratch.join("current");
        let image = current.join("fsimage_0000000000000000005");
        let md5 = current.join("fsimage_0000000000000000005.md5");
        let pending = current.join("fsimage_0000000000000000005.save.md5.tmp");
        let saved = std::fs::read(&image).unwrap();
        let checksum = std::fs::read_to_string(&md5).unwrap();
        let stale = "00000000000000000000000000000000 *fsimage_0000000000000000005\n";

        // Crash after publishing the image, with either no sidecar or an old one.
        for old in [None, Some(stale), Some("partial")] {
            std::fs::write(&pending, &checksum).unwrap();
            match old {
                Some(old) => std::fs::write(&md5, old).unwrap(),
                None => std::fs::remove_file(&md5).unwrap(),
            }
            let loaded = NameNodeProcess::load(&scratch, &[]).unwrap();
            assert_eq!(loaded.txid(), 5);
            assert_eq!(std::fs::read_to_string(&md5).unwrap(), checksum);
            assert!(!pending.exists());
        }

        // The pending checksum does not make a corrupted image valid.
        let mut corrupt = saved.clone();
        corrupt.push(0);
        std::fs::write(&image, &corrupt).unwrap();
        std::fs::write(&pending, &checksum).unwrap();
        std::fs::write(&md5, stale).unwrap();
        assert!(NameNodeProcess::load(&scratch, &[]).is_err());
        assert_eq!(std::fs::read_to_string(&md5).unwrap(), stale);

        // A partial pending checksum is not enough to load either.
        std::fs::write(&image, &saved).unwrap();
        std::fs::write(&pending, &checksum[..10]).unwrap();
        std::fs::remove_file(&md5).unwrap();
        assert!(NameNodeProcess::load(&scratch, &[]).is_err());

        // Crash before publishing: the existing valid pair still loads.
        std::fs::write(&md5, &checksum).unwrap();
        std::fs::write(&pending, stale).unwrap();
        assert_eq!(NameNodeProcess::load(&scratch, &[]).unwrap().txid(), 5);
        assert_eq!(std::fs::read_to_string(&md5).unwrap(), checksum);

        // A new transaction interrupted before its image was published leaves
        // only a pending checksum, which is ignored.
        std::fs::write(
            current.join("fsimage_0000000000000000006.save.md5.tmp"),
            stale,
        )
        .unwrap();
        assert_eq!(NameNodeProcess::load(&scratch, &[]).unwrap().txid(), 5);

        // If publishing the checksum returns an error after the image rename,
        // retain the pending checksum for the next load.
        std::fs::remove_file(&md5).unwrap();
        std::fs::create_dir(&md5).unwrap();
        assert!(nn.write_saved_namespace().is_err());
        assert!(pending.is_file());
        std::fs::remove_dir(&md5).unwrap();
        assert_eq!(NameNodeProcess::load(&scratch, &[]).unwrap().txid(), 5);

        let _ = std::fs::remove_dir_all(&scratch);
    }

    #[test]
    fn check_access_uses_cached_groups_and_enforces_mode() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        let _ = nn.mkdirs("/acc", 0o750).unwrap();
        let _ = nn.set_owner("/acc", Some("alice"), Some("staff")).unwrap();

        // Owner allowed read/write/exec; non-owner non-group denied.
        assert!(nn.check_access("/acc", 0o7, Some("alice")).is_ok());
        assert!(nn.check_access("/acc", 0o4, Some("bob")).is_err());
        // Superuser always allowed.
        assert!(nn.check_access("/acc", 0o7, Some("hdfs")).is_ok());
    }
}

#[cfg(test)]
mod placement_webhdfs_tests {
    use super::*;

    #[test]
    fn webhdfs_write_redirect_skips_full_datanodes_but_read_fallback_remains() {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        for i in 1..=2 {
            let uuid = format!("dn-{i}");
            nn.register_addr_info(
                &uuid,
                &format!("127.0.0.{i}"),
                &format!("dn{i}.local"),
                9866,
                9864 + i as u32,
            )
            .unwrap();
        }
        nn.heartbeat("dn-1", 1024, 0, 1024);
        nn.heartbeat("dn-2", 1_000_000_000, 0, 1_000_000_000);
        for _ in 0..4 {
            assert_eq!(
                nn.choose_webhdfs_datanode_for_write(&[]).unwrap().0,
                "dn2.local"
            );
        }
        // Hadoop falls back to a live DataNode when none has room for the block.
        assert!(nn
            .choose_webhdfs_datanode_for_write_sized(&[], 2_000_000_000)
            .is_some());
        nn.heartbeat("dn-2", 1024, 0, 1024);
        assert!(nn.choose_webhdfs_datanode_for_write(&[]).is_some());
        assert!(nn.choose_webhdfs_datanode("/missing", None, &[]).is_some());
    }

    #[test]
    fn standby_deleted_cancels_queued_received_and_empty_first_report_reconciles() {
        let mut active = NameNodeProcess::new();
        active.become_active_logged().unwrap();
        let mut standby = NameNodeProcess::new();
        for uuid in ["dn1", "dn2", "dn3", "dn4"] {
            active.register(uuid);
            active.heartbeat(uuid, 1_000_000, 0, 1_000_000);
            standby.register(uuid);
            standby.heartbeat(uuid, 1_000_000, 0, 1_000_000);
            // Initial empty full block report on standby must still mark storage reported.
            standby
                .full_report(uuid, &format!("stor-{uuid}"), &[])
                .unwrap();
        }
        let mkdir_edits = active.mkdirs("/d", 0o755).unwrap();
        let create_edits = active.create("/d/f", "cli", 3, 0o644, true, 1024).unwrap();
        let (block, _, add_edits) = active.add_block("/d/f", "cli", None, &[]).unwrap();

        // Standby has not tailed the edits yet; dn3 reports Received then Deleted.
        standby
            .received("dn3", "stor-dn3", block.id, 100, block.gen_stamp)
            .unwrap();
        assert_eq!(standby.pending_count(), 1);
        standby
            .deleted("dn3", "stor-dn3", block.id, 100, block.gen_stamp)
            .unwrap();
        assert_eq!(standby.pending_count(), 0);

        // dn1, dn2, dn4 report Received while standby still lags.
        for uuid in ["dn1", "dn2", "dn4"] {
            standby
                .received(
                    uuid,
                    &format!("stor-{uuid}"),
                    block.id,
                    100,
                    block.gen_stamp,
                )
                .unwrap();
        }
        // Tail edits and promote standby to active.
        let mut edits = Vec::new();
        edits.extend(mkdir_edits);
        edits.extend(create_edits);
        edits.extend(add_edits);
        let (bytes, end_txid) = super::tests::journal_segment(&edits);
        let tail = crate::qtail::Tail {
            segments: vec![crate::qtail::SegmentBytes {
                start: 1,
                end: end_txid,
                bytes,
            }],
            limit: end_txid,
        };
        standby.apply_remote_tail(&tail).unwrap();
        standby.become_active_logged().unwrap();
        let holders = standby.holders(block.id);
        assert!(
            !holders.iter().any(|h| h == "dn3"),
            "deleted replica on dn3 must not be resurrected by drain_pending: {holders:?}"
        );

        // Also verify failover full block report prunes a stale replica even if it was
        // present before promotion.
        standby
            .received("dn3", "stor-dn3", block.id, 100, block.gen_stamp)
            .unwrap();
        assert!(standby.holders(block.id).iter().any(|h| h == "dn3"));
        standby.full_report("dn3", "stor-dn3", &[]).unwrap();
        assert!(
            !standby.holders(block.id).iter().any(|h| h == "dn3"),
            "full block report omitting block must prune stale replica on dn3"
        );
    }

    #[test]
    fn standby_first_report_with_queued_future_block_does_not_drop_replica() {
        let mut active = NameNodeProcess::new();
        active.become_active_logged().unwrap();
        let mut standby = NameNodeProcess::new();
        for uuid in ["dn1", "dn2", "dn3"] {
            active.register(uuid);
            active.heartbeat(uuid, 1_000_000, 0, 1_000_000);
            standby.register(uuid);
            standby.heartbeat(uuid, 1_000_000, 0, 1_000_000);
        }
        let mut edits = Vec::new();
        edits.extend(active.mkdirs("/r", 0o755).unwrap());
        edits.extend(active.create("/r/f1", "cli", 3, 0o644, true, 1024).unwrap());
        let (b1, _, add1) = active.add_block("/r/f1", "cli", None, &[]).unwrap();
        edits.extend(add1);
        active
            .received("dn3", "stor-dn3", b1.id, 100, b1.gen_stamp)
            .unwrap();
        let (closed1, comp1) = active.complete("/r/f1", "cli", Some(100)).unwrap();
        assert!(closed1);
        edits.extend(comp1);

        edits.extend(active.create("/r/f2", "cli", 3, 0o644, true, 1024).unwrap());
        let (b2, _, add2) = active.add_block("/r/f2", "cli", None, &[]).unwrap();
        edits.extend(add2);
        active
            .received("dn3", "stor-dn3", b2.id, 100, b2.gen_stamp)
            .unwrap();
        let (closed2, comp2) = active.complete("/r/f2", "cli", Some(100)).unwrap();
        assert!(closed2);
        edits.extend(comp2);

        // Standby catches up and already knows dn3 holds completed b1 via IBR.
        let (bytes, end_txid) = super::tests::journal_segment(&edits);
        let tail = crate::qtail::Tail {
            segments: vec![crate::qtail::SegmentBytes {
                start: 1,
                end: end_txid,
                bytes,
            }],
            limit: end_txid,
        };
        standby.apply_remote_tail(&tail).unwrap();
        standby
            .received("dn3", "stor-dn3", b1.id, 100, b1.gen_stamp)
            .unwrap();
        assert_eq!(standby.holders(b1.id), vec!["dn3".to_string()]);

        // dn3's first full report lists b1 with a future stamp (+50) and b2 with current stamp.
        let future_stamp = b1.gen_stamp + 50;
        standby
            .full_report(
                "dn3",
                "stor-dn3",
                &[(b1.id, 100, future_stamp), (b2.id, 100, b2.gen_stamp)],
            )
            .unwrap();
        assert_eq!(standby.pending_count(), 1);
        assert!(
            standby.holders(b1.id).contains(&"dn3".to_string()),
            "first full report on standby must not drop replica queued as future"
        );

        // After promotion (which drops unmatched future pending reports), dn3 still holds b1.
        standby.become_active_logged().unwrap();
        assert!(
            standby.holders(b1.id).contains(&"dn3".to_string()),
            "dn3 holder of b1 must survive promotion"
        );
    }

    #[test]
    fn ec_policy_lookup_resolves_reserved_raw_paths() {
        let mut proc = NameNodeProcess::new();
        proc.become_active(1).unwrap();
        proc.mkdirs("/rawec", 0o755).unwrap();
        proc.set_erasure_coding_policy("/rawec", Some("RS-6-3-1024k"))
            .unwrap();
        proc.create("/rawec/f", "c", 3, 0o644, false, 1024 * 1024)
            .unwrap();
        proc.mkdirs("/rawplain", 0o755).unwrap();
        for (plain, raw) in [
            ("/rawec", "/.reserved/raw/rawec"),
            ("/rawec/f", "/.reserved/raw/rawec/f"),
            ("/rawplain", "/.reserved/raw/rawplain"),
        ] {
            let want = proc.get_erasure_coding_policy(plain).unwrap();
            let got = proc.get_erasure_coding_policy(raw).unwrap();
            assert_eq!(
                got.as_ref().and_then(|p| p.name.clone()),
                want.as_ref().and_then(|p| p.name.clone()),
                "{raw}"
            );
        }
        assert!(proc
            .get_erasure_coding_policy("/rawec/f")
            .unwrap()
            .is_some());
        assert!(proc
            .get_erasure_coding_policy("/.reserved/raw/rawplain")
            .unwrap()
            .is_none());
        assert!(proc
            .get_erasure_coding_policy("/.reserved/raw/missing")
            .is_err());
    }
}
