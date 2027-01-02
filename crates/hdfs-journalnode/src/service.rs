//! One JournalNode: the edits directory, the journals it has open, and the
//! `QJournalProtocol` methods a Java NameNode calls.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::Write;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use hdfs_config::HdfsSettings;
use hdfs_proto::vendor::hadoop::hdfs::qjournal as qj;
use hdfs_proto::vendor::hadoop::hdfs::{RemoteEditLogManifestProto, RemoteEditLogProto};
use hdfs_proto::HdfsError;
use prost::Message;
use tracing::info;

use crate::dirfd::JournalDir;
use crate::epoch::Epoch;
use crate::http;
use crate::journal::{Journal, JournalId};
use crate::rpc;
use crate::segment::{self, layout_is_supported};
use crate::storage::{self, JournalFormat};
use crate::syncer::{self, SyncRuntime, SyncSettings};

#[derive(Debug)]
pub(crate) enum RpcError {
    Io(String),
    OutOfSync(String),
    NotFormatted(String),
    IllegalState(String),
    IllegalArgument(String),
    /// Java `AssertionError` / `alwaysAssert` on a recovery that would drop
    /// a committed txid or rewrite a finalized segment.
    Assertion(String),
    NoSuchMethod,
}

#[derive(Debug)]
pub(crate) enum SegmentLookup {
    NotFound,
    Forbidden,
    Failed(HdfsError),
}

impl RpcError {
    fn message(&self) -> String {
        match self {
            Self::Io(text)
            | Self::OutOfSync(text)
            | Self::NotFormatted(text)
            | Self::IllegalState(text)
            | Self::IllegalArgument(text)
            | Self::Assertion(text) => text.clone(),
            Self::NoSuchMethod => "no such method".into(),
        }
    }

    pub(crate) fn class(&self) -> &'static str {
        match self {
            Self::Io(text) if text.contains("current/VERSION") => {
                "org.apache.hadoop.hdfs.server.common.InconsistentFSStateException"
            }
            Self::Io(_) | Self::NoSuchMethod => "java.io.IOException",
            Self::OutOfSync(_) => {
                "org.apache.hadoop.hdfs.qjournal.protocol.JournalOutOfSyncException"
            }
            Self::NotFormatted(_) => {
                "org.apache.hadoop.hdfs.qjournal.protocol.JournalNotFormattedException"
            }
            Self::IllegalState(_) => "java.lang.IllegalStateException",
            Self::IllegalArgument(_) => "java.lang.IllegalArgumentException",
            Self::Assertion(_) => "java.lang.AssertionError",
        }
    }
}

pub(crate) struct Live {
    journal: Arc<Journal>,
    /// `None` is Java's `-1`: no IPC has been accepted in this epoch yet.
    ipc_serial: Option<u64>,
    batches_written: u64,
    txns_written: u64,
    bytes_written: u64,
    last_journal_timestamp_ms: u64,
}

/// `JournalNode.journalsById` (`JournalNode.java` 80, 98-109). One journal id
/// has one live journal. `reserved` is the directory chosen on first access,
/// including `isFormatted` of a journal that has not been formatted yet.
struct JournalTable {
    by_inode: HashMap<JournalId, Arc<Mutex<Live>>>,
    by_name: HashMap<String, Arc<Mutex<Live>>>,
    reserved: HashMap<String, PathBuf>,
}

impl JournalTable {
    fn new() -> Self {
        Self {
            by_inode: HashMap::new(),
            by_name: HashMap::new(),
            reserved: HashMap::new(),
        }
    }

    fn live(&self, id: &str) -> Option<Arc<Mutex<Live>>> {
        self.by_name.get(id).cloned()
    }

    /// First directory wins. A later nameservice does not move the binding.
    fn reserve(&mut self, id: &str, root: PathBuf) -> PathBuf {
        if let Some(root) = self.reserved.get(id) {
            return root.clone();
        }
        self.reserved.insert(id.to_string(), root.clone());
        root
    }
}

pub(crate) struct Node {
    default_edits: PathBuf,
    nameservice_edits: BTreeMap<String, PathBuf>,
    http_port: u32,
    from_url: Option<String>,
    journals: Mutex<JournalTable>,
    edits_locks: Mutex<Vec<File>>,
    sync: SyncRuntime,
    started_ms: u64,
    started_at: Instant,
    pub(crate) metrics: crate::metrics::JournalNodeMetrics,
    pub(crate) security: hdfs_pqe::RpcSecurity,
}

#[derive(Clone, Debug)]
pub(crate) struct SegmentSnapshot {
    pub name: String,
    pub start_txid: u64,
    pub end_txid: Option<u64>,
    pub in_progress: bool,
    pub size_bytes: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct JournalSnapshot {
    pub journal_id: String,
    pub formatted: bool,
    pub layout_version: i32,
    pub namespace_id: i32,
    pub cluster_id: String,
    pub ctime: i64,
    pub last_promised_epoch: u64,
    pub last_writer_epoch: u64,
    pub committed_txid: u64,
    pub highest_txid: u64,
    pub current_lag_txns: u64,
    pub batches_written: u64,
    pub txns_written: u64,
    pub bytes_written: u64,
    pub last_journal_timestamp_ms: u64,
    pub storage_dir: String,
    pub segments: Vec<SegmentSnapshot>,
    /// Journal sync latency and write counters (Hadoop `JournalMetrics`).
    pub syncs_60s_num_ops: u64,
    pub syncs_60s_p50_micros: u64,
    pub syncs_60s_p99_micros: u64,
}

#[derive(Clone, Debug)]
pub(crate) struct NodeSnapshot {
    pub hostname: String,
    pub http_port: u32,
    pub started_ms: u64,
    pub uptime_secs: u64,
    pub storage_dir: String,
    pub disk_total_bytes: u64,
    pub disk_avail_bytes: u64,
    pub disk_used_bytes: u64,
    pub journals: Vec<JournalSnapshot>,
}

pub(crate) fn run(
    settings: &HdfsSettings,
    extra: &BTreeMap<String, String>,
) -> Result<(), HdfsError> {
    let edits = local_edits_dir(&settings.dfs_journalnode_edits_dir)?;
    let nameservice_edits = nameservice_dirs(extra)?;
    let bind = bind_rpc_address(
        &settings.dfs_journalnode_rpc_address,
        extra
            .get("dfs.journalnode.rpc-bind-host")
            .map(String::as_str),
    )?;
    // Listen before the edits directories are created or locked. A process
    // killed on this port leaves the address in TIME_WAIT, and the next
    // start has to bind anyway. Accept waits until those locks are held;
    // a failed lock drops the sockets and returns.
    let rpc_listener = bind_listener(&bind)?;
    let http_listener = bind_listener(&settings.dfs_journalnode_http_address)?;
    let mut dirs = vec![edits.clone()];
    dirs.extend(nameservice_edits.values().cloned());
    let edits_locks = lock_roots(&dirs)?;
    // `JournalNode.getOrCreateJournal` (`JournalNode.java` 104-109) keeps
    // the first binding for a journal id.
    let mut claimed = Vec::new();
    let mut seen_ids = std::collections::HashSet::new();
    for dir in std::iter::once(&edits).chain(nameservice_edits.values()) {
        for journal in claim_formatted_journals(dir)? {
            let id = journal.state().journal_id;
            if seen_ids.insert(id) {
                claimed.push(journal);
            }
        }
    }
    let rpc_addr = rpc_listener
        .local_addr()
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let http_addr = http_listener
        .local_addr()
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    info!(
        addr = %rpc_addr,
        http = %http_addr,
        dir = %edits.display(),
        protocol = rpc::PROTOCOL,
        "journalnode listening"
    );
    let sync = syncer::settings_from_extra(extra, &settings.dfs_journalnode_rpc_address)?;
    let mut node = Node::with_sync(edits, nameservice_edits, http_addr, sync);
    node.security =
        hdfs_config::rpc_security(settings).map_err(|err| HdfsError::Protocol(err.to_string()))?;
    hdfs_pqe::install_rpc_security(node.security.clone());
    let node = Arc::new(node);
    node.sync.attach(Arc::downgrade(&node));
    node.sync.set_rpc_port(rpc_addr.port());
    *node
        .edits_locks
        .lock()
        .unwrap_or_else(|err| err.into_inner()) = edits_locks;
    node.remember(claimed);
    node.start_syncers();
    let http_node = Arc::clone(&node);
    thread::Builder::new()
        .name("jn-http".into())
        .spawn(move || http::serve(http_listener, http_node))
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    rpc::serve(rpc_listener, node)
}

/// One JournalNode on loopback, for a writer test. Does not dial the cluster.
pub(crate) fn serve_loopback(
    edits_dir: &std::path::Path,
) -> Result<(std::net::SocketAddr, std::net::SocketAddr), HdfsError> {
    serve_loopback_inner(edits_dir, None)
}

/// [`serve_loopback`], but `getJournalState` reports `fromURL` as
/// `http://{advertised_host}:{port}`. The socket stays on `127.0.0.1`.
pub(crate) fn serve_loopback_advertised(
    edits_dir: &std::path::Path,
    advertised_host: &str,
) -> Result<(std::net::SocketAddr, std::net::SocketAddr), HdfsError> {
    serve_loopback_inner(edits_dir, Some(advertised_host))
}

pub(crate) fn serve_loopback_with_security(
    edits_dir: &std::path::Path,
    security: hdfs_pqe::RpcSecurity,
) -> Result<(std::net::SocketAddr, std::net::SocketAddr), HdfsError> {
    serve_loopback_inner_security(edits_dir, None, security)
}

fn serve_loopback_inner(
    edits_dir: &std::path::Path,
    advertised_host: Option<&str>,
) -> Result<(std::net::SocketAddr, std::net::SocketAddr), HdfsError> {
    serve_loopback_inner_security(edits_dir, advertised_host, hdfs_pqe::RpcSecurity::simple())
}

fn serve_loopback_inner_security(
    edits_dir: &std::path::Path,
    advertised_host: Option<&str>,
    security: hdfs_pqe::RpcSecurity,
) -> Result<(std::net::SocketAddr, std::net::SocketAddr), HdfsError> {
    let edits = edits_dir.to_path_buf();
    let rpc_listener = bind_listener("127.0.0.1:0")?;
    let http_listener = bind_listener("127.0.0.1:0")?;
    let edits_locks = lock_roots(std::slice::from_ref(&edits))?;
    let rpc_addr = rpc_listener
        .local_addr()
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let http_addr = http_listener
        .local_addr()
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let mut node = Node::new(edits, BTreeMap::new(), http_addr);
    node.security = security;
    if let Some(host) = advertised_host {
        node.from_url = Some(format!("http://{host}:{}", http_addr.port()));
    }
    let node = Arc::new(node);
    node.sync.attach(Arc::downgrade(&node));
    node.sync.set_rpc_port(rpc_addr.port());
    *node
        .edits_locks
        .lock()
        .unwrap_or_else(|err| err.into_inner()) = edits_locks;
    let http_node = Arc::clone(&node);
    thread::Builder::new()
        .name("jn-http".into())
        .spawn(move || http::serve(http_listener, http_node))
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    thread::Builder::new()
        .name("jn-rpc".into())
        .spawn(move || {
            let _ = rpc::serve(rpc_listener, node);
        })
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok((rpc_addr, http_addr))
}

impl Node {
    pub(crate) fn new(
        default_edits: PathBuf,
        nameservice_edits: BTreeMap<String, PathBuf>,
        http_addr: SocketAddr,
    ) -> Self {
        Self::with_sync(
            default_edits,
            nameservice_edits,
            http_addr,
            SyncSettings {
                enabled: false,
                interval: syncer::DEFAULT_SYNC_INTERVAL,
                peers: Vec::new(),
                journal_id: None,
            },
        )
    }

    pub(crate) fn with_sync(
        default_edits: PathBuf,
        nameservice_edits: BTreeMap<String, PathBuf>,
        http_addr: SocketAddr,
        sync: SyncSettings,
    ) -> Self {
        let from_url = if http_addr.ip().is_unspecified() {
            None
        } else {
            Some(format!("http://{http_addr}"))
        };
        Self {
            default_edits,
            nameservice_edits,
            http_port: u32::from(http_addr.port()),
            from_url,
            journals: Mutex::new(JournalTable::new()),
            edits_locks: Mutex::new(Vec::new()),
            sync: SyncRuntime::new(sync),
            started_ms: now_epoch_ms(),
            started_at: Instant::now(),
            metrics: crate::metrics::JournalNodeMetrics::new(),
            security: hdfs_pqe::RpcSecurity::simple(),
        }
    }

    pub(crate) fn journal_segment(
        &self,
        id: &str,
        start: u64,
        in_progress_ok: bool,
        storage_info: Option<&str>,
    ) -> Result<File, SegmentLookup> {
        let live = self.get_or_open(id, None).map_err(|err| match err {
            RpcError::NotFormatted(_) => SegmentLookup::NotFound,
            other => SegmentLookup::Failed(HdfsError::Protocol(other.message())),
        })?;
        let live = live.lock().unwrap_or_else(|err| err.into_inner());
        live.journal
            .with_current(|dir| open_segment_file(dir, start, in_progress_ok, storage_info))
    }

    /// Point-in-time snapshot of the JournalNode for `/`, `/jmx`, and `/prom`.
    pub(crate) fn snapshot(&self) -> NodeSnapshot {
        let live_entries: Vec<(String, Arc<Mutex<Live>>)> = {
            let table = self.journals.lock().unwrap_or_else(|err| err.into_inner());
            let mut entries: Vec<(String, Arc<Mutex<Live>>)> = table
                .by_name
                .iter()
                .map(|(id, live)| (id.clone(), Arc::clone(live)))
                .collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            entries
        };

        let mut journals = Vec::with_capacity(live_entries.len());
        for (jid, live_arc) in live_entries {
            let (
                state,
                committed,
                highest,
                current_dir,
                batches_written,
                txns_written,
                bytes_written,
                last_journal_timestamp_ms,
            ) = {
                let live = live_arc.lock().unwrap_or_else(|err| err.into_inner());
                let state = live.journal.state();
                let committed = live.journal.stored_committed().unwrap_or(0);
                let highest = live.journal.highest_txid();
                let current_dir = live.journal.current_dir();
                (
                    state,
                    committed,
                    highest,
                    current_dir,
                    live.batches_written,
                    live.txns_written,
                    live.bytes_written,
                    live.last_journal_timestamp_ms,
                )
            };
            // Scan segment files outside the per-journal RPC mutex so HTTP
            // /jmx and /prom scrapes never stall active journal() writes.
            let segments = snapshot_segments_path(&current_dir).unwrap_or_default();
            let lag = committed.saturating_sub(highest);
            journals.push(JournalSnapshot {
                journal_id: jid,
                formatted: true,
                layout_version: state.layout_version,
                namespace_id: state.namespace_id,
                cluster_id: state.cluster_id,
                ctime: 0,
                last_promised_epoch: state.last_promised_epoch,
                last_writer_epoch: state.last_writer_epoch,
                committed_txid: committed,
                highest_txid: highest,
                current_lag_txns: lag,
                batches_written,
                txns_written,
                bytes_written,
                last_journal_timestamp_ms,
                storage_dir: current_dir.display().to_string(),
                segments,
                syncs_60s_num_ops: 0,
                syncs_60s_p50_micros: 0,
                syncs_60s_p99_micros: 0,
            });
        }
        // Merge the per-journal sync metrics recorded on each `journal()` call.
        for sync in self.metrics.snapshots() {
            if let Some(j) = journals
                .iter_mut()
                .find(|j| j.journal_id == sync.journal_id)
            {
                j.syncs_60s_num_ops = sync.syncs_60s_num_ops;
                j.syncs_60s_p50_micros = sync.syncs_60s_p50_micros;
                j.syncs_60s_p99_micros = sync.syncs_60s_p99_micros;
            } else {
                journals.push(JournalSnapshot {
                    journal_id: sync.journal_id.clone(),
                    formatted: false,
                    layout_version: 0,
                    namespace_id: 0,
                    cluster_id: String::new(),
                    ctime: 0,
                    last_promised_epoch: sync.last_promised_epoch,
                    last_writer_epoch: sync.last_writer_epoch,
                    committed_txid: 0,
                    highest_txid: sync.last_written_txid,
                    current_lag_txns: 0,
                    batches_written: sync.batches_written,
                    txns_written: sync.txns_written,
                    bytes_written: sync.bytes_written,
                    last_journal_timestamp_ms: 0,
                    storage_dir: self.default_edits.display().to_string(),
                    segments: Vec::new(),
                    syncs_60s_num_ops: sync.syncs_60s_num_ops,
                    syncs_60s_p50_micros: sync.syncs_60s_p50_micros,
                    syncs_60s_p99_micros: sync.syncs_60s_p99_micros,
                });
            }
        }

        let (disk_total_bytes, disk_avail_bytes) = disk_space(&self.default_edits);
        let disk_used_bytes = disk_total_bytes.saturating_sub(disk_avail_bytes);
        NodeSnapshot {
            hostname: local_hostname(),
            http_port: self.http_port,
            started_ms: self.started_ms,
            uptime_secs: self.started_at.elapsed().as_secs(),
            storage_dir: self.default_edits.display().to_string(),
            disk_total_bytes,
            disk_avail_bytes,
            disk_used_bytes,
            journals,
        }
    }

    // java: Journal.doRollback
    // java: Journal.canRollBack
    // java: JournalNodeRpcServer.doRollback
    // java: JournalNodeRpcServer.canRollBack
    // java: FileJournalManager.doRollback
    // java: JournalNode.doRollback
    // java: JournalNode.canRollBack
    pub(crate) fn dispatch(&self, method: &str, body: &[u8]) -> Result<Vec<u8>, RpcError> {
        match method {
            "isFormatted" => self.is_formatted(&decode(body)?),
            "getJournalCTime" => self.journal_ctime(&decode(body)?),
            "doPreUpgrade" => {
                let request: qj::DoPreUpgradeRequestProto = decode(body)?;
                self.refuse_open(jid(&request.jid), None)
            }
            "doUpgrade" => {
                let request: qj::DoUpgradeRequestProto = decode(body)?;
                self.refuse_open(jid(&request.jid), None)
            }
            "doFinalize" => {
                let request: qj::DoFinalizeRequestProto = decode(body)?;
                self.refuse_open(jid(&request.jid), ns(&request.name_service_id))
            }
            "canRollBack" => {
                let request: qj::CanRollBackRequestProto = decode(body)?;
                let _live = self.get_or_open(jid(&request.jid), ns(&request.name_service_id))?;
                Ok(encoded(&qj::CanRollBackResponseProto {
                    can_roll_back: false,
                }))
            }
            "doRollback" => {
                let request: qj::DoRollbackRequestProto = decode(body)?;
                let live = self.get_or_open(jid(&request.jid), ns(&request.nameservice_id))?;
                let guard = Self::lock_live_for_rpc(&live)?;
                let previous = guard
                    .journal
                    .current_dir()
                    .parent()
                    .map(|root| root.join("previous"));
                if previous.as_ref().is_some_and(|path| path.exists()) {
                    return Err(RpcError::Io("journal storage is not being upgraded".into()));
                }
                // A formatted journal with no `previous/` has nothing to roll
                // back. The 3.5.0 JournalNode returns success and leaves
                // `current/` in place.
                Ok(encoded(&qj::DoRollbackResponseProto {}))
            }
            "discardSegments" => self.discard(&decode(body)?),
            "getJournalState" => self.journal_state(&decode(body)?),
            "newEpoch" => self.new_epoch(&decode(body)?),
            "format" => self.format_journal(&decode(body)?),
            "journal" => self.journal(&decode(body)?),
            "heartbeat" => self.heartbeat(&decode(body)?),
            "startLogSegment" => self.start_segment(&decode(body)?),
            "finalizeLogSegment" => self.finalize_segment(&decode(body)?),
            "purgeLogs" => self.purge(&decode(body)?),
            "getEditLogManifest" | "getEditLogManifestFromJournal" => self.manifest(&decode(body)?),
            "getStorageInfo" => self.storage_info(&decode(body)?),
            "getJournaledEdits" => self.journaled_edits(&decode(body)?),
            "prepareRecovery" => self.prepare_recovery(&decode(body)?),
            "acceptRecovery" => self.accept_recovery(&decode(body)?),
            _ => Err(RpcError::NoSuchMethod),
        }
    }

    // java: Journal.isFormatted
    // java: JNStorage.isFormatted
    // java: JournalNodeRpcServer.isFormatted
    fn is_formatted(&self, request: &qj::IsFormattedRequestProto) -> Result<Vec<u8>, RpcError> {
        let id = jid(&request.jid);
        let name_service = ns(&request.name_service_id);
        // `JournalNode.getOrCreateJournal` (`JournalNode.java` 98-109) runs
        // before `Journal.isFormatted`. The id is reserved even when the
        // answer is false, so a later format cannot pick another directory.
        {
            let mut map = self.journals.lock().unwrap_or_else(|err| err.into_inner());
            if map.live(id).is_none() {
                map.reserve(id, self.edits_root(name_service));
            }
        }
        let formatted = match self.get_or_open(id, name_service) {
            Ok(_) => true,
            Err(RpcError::NotFormatted(_)) => false,
            Err(err) => return Err(err),
        };
        Ok(encoded(&qj::IsFormattedResponseProto {
            is_formatted: formatted,
        }))
    }

    // java: JournalNodeRpcServer.getJournalState
    fn journal_state(
        &self,
        request: &qj::GetJournalStateRequestProto,
    ) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.jid), ns(&request.name_service_id), |live| {
            Ok(encoded(&qj::GetJournalStateResponseProto {
                last_promised_epoch: live.journal.last_promised_epoch(),
                http_port: self.http_port,
                from_url: self.from_url.clone(),
            }))
        })
    }

    // java: Journal.getJournalCTime
    // java: FileJournalManager.getJournalCTime
    // java: JournalNodeRpcServer.getJournalCTime
    // java: JournalNode.getJournalCTime
    fn journal_ctime(
        &self,
        request: &qj::GetJournalCTimeRequestProto,
    ) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.jid), ns(&request.name_service_id), |live| {
            let text = live
                .journal
                .with_current(|dir| dir.read_string("VERSION"))
                .map_err(map_err)?;
            let format = storage::version_from_text(&text).map_err(map_err)?;
            Ok(encoded(&qj::GetJournalCTimeResponseProto {
                result_c_time: format.ctime,
            }))
        })
    }

    // java: JournalNodeRpcServer.format
    fn format_journal(&self, request: &qj::FormatRequestProto) -> Result<Vec<u8>, RpcError> {
        let id = jid(&request.jid);
        storage::check_name("journal id", id).map_err(map_err)?;
        let spec = format_from_ns(&request.ns_info)?;
        let force = request.force.unwrap_or(false);
        // Hadoop `JNStorage.format` (`JNStorage.java` 212-231) accepts a remote
        // force format and clears the journal directory. SIMPLE keeps that
        // behavior. Under PQE a remote force format stays refused.
        if force && self.security.requires_pqe() {
            return Err(RpcError::Io(
                "remote force-format is disabled under PQE; format journal storage locally".into(),
            ));
        }
        let name_service = ns(&request.name_service_id);
        // `JournalNode.getOrCreateJournal` (`JournalNode.java` 98-109) is
        // synchronized. The id is bound to one directory before `Journal.format`
        // (`Journal.java` 251-257) runs, and a second caller waits.
        let mut map = self.journals.lock().unwrap_or_else(|err| err.into_inner());
        if let Some(live) = map.live(id) {
            drop(map);
            if !force {
                return Err(RpcError::Io(format!("journal {id} is already formatted")));
            }
            let mut guard = Self::lock_live_for_rpc(&live)?;
            guard.journal.force_format(&spec).map_err(map_err)?;
            guard.ipc_serial = None;
            drop(guard);
            self.sync.start_journal(id);
            return Ok(encoded(&qj::FormatResponseProto {}));
        }
        let root = map.reserve(id, self.edits_root(name_service));
        if !force && current_has_entries(&root.join(id).join("current")) {
            return Err(RpcError::Io(format!("journal {id} directory is not empty")));
        }
        #[cfg(test)]
        if SLOW_FIRST_FORMAT.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
        let journal = Journal::open(&root, id, &spec).map_err(map_err)?;
        remember_journal(&mut map, journal);
        map.reserved.remove(id);
        drop(map);
        self.sync.start_journal(id);
        Ok(encoded(&qj::FormatResponseProto {}))
    }

    // java: JournalNodeRpcServer.newEpoch
    fn new_epoch(&self, request: &qj::NewEpochRequestProto) -> Result<Vec<u8>, RpcError> {
        const MAX_ALLOWED_EPOCH: u64 = (i64::MAX as u64) - 1_000_000;
        const MAX_EPOCH_JUMP: u64 = 1_000_000;
        if request.epoch == 0 || request.epoch > MAX_ALLOWED_EPOCH {
            return Err(RpcError::IllegalArgument(format!(
                "requested epoch {} exceeds allowed ceiling {MAX_ALLOWED_EPOCH}",
                request.epoch
            )));
        }
        self.with_live(jid(&request.jid), ns(&request.name_service_id), |live| {
            ensure_same_namespace(&live.journal, &request.ns_info)?;
            let current = live.journal.last_promised_epoch();
            if request.epoch > current.saturating_add(MAX_EPOCH_JUMP) {
                return Err(RpcError::IllegalArgument(format!(
                    "requested epoch {} jumps too far ahead of current epoch {current}",
                    request.epoch
                )));
            }
            let id = live.journal.state().journal_id;
            live.journal
                .new_epoch(Epoch::new(request.epoch), &id)
                .map_err(map_err)?;
            live.ipc_serial = None;
            live.journal.resume_sync().map_err(map_err)?;
            let last = live
                .journal
                .with_current(|dir| {
                    // `Journal.newEpoch` (`Journal.java` 358-362) reports the
                    // start of the newest file that contains a transaction.
                    segment::retire_empty_logs(dir).map(|found| found.map(|(start, _)| start))
                })
                .map_err(map_err)?;
            Ok(encoded(&qj::NewEpochResponseProto {
                last_segment_tx_id: last,
            }))
        })
    }

    // java: JournalNodeRpcServer.journal
    fn journal(&self, request: &qj::JournalRequestProto) -> Result<Vec<u8>, RpcError> {
        self.with_live(
            jid(&request.req_info.journal_id),
            ns(&request.req_info.name_service_id),
            |live| {
                check_request(live, &request.req_info)?;
                if request.num_txns == 0 {
                    if !request.records.is_empty() {
                        return Err(RpcError::IllegalArgument(
                            "numTxns is 0 but records are not empty".into(),
                        ));
                    }
                    return Ok(encoded(&qj::JournalResponseProto {}));
                }
                if request.req_info.epoch != live.journal.last_writer_epoch() {
                    return Err(RpcError::Io(format!(
                        "IPC's epoch {} is not the current writer epoch {}",
                        request.req_info.epoch,
                        live.journal.last_writer_epoch()
                    )));
                }
                let ops = segment::parse_ops(&request.records).map_err(map_err)?;
                let count = u32::try_from(ops.len()).unwrap_or(u32::MAX);
                if count != request.num_txns {
                    return Err(RpcError::IllegalArgument(format!(
                        "numTxns {} does not match {} ops",
                        request.num_txns,
                        ops.len()
                    )));
                }
                let sync_started = std::time::Instant::now();
                if let Err(err) = live.journal.journal(
                    Epoch::new(request.req_info.epoch),
                    request.segment_txn_id,
                    request.first_txn_id,
                    &request.records,
                ) {
                    self.sync.nudge(&request.req_info.journal_id.identifier);
                    return Err(map_err(err));
                }
                live.batches_written = live.batches_written.saturating_add(1);
                live.txns_written = live
                    .txns_written
                    .saturating_add(u64::from(request.num_txns));
                live.bytes_written = live
                    .bytes_written
                    .saturating_add(u64::try_from(request.records.len()).unwrap_or(u64::MAX));
                live.last_journal_timestamp_ms = now_epoch_ms();
                let elapsed_us =
                    u64::try_from(sync_started.elapsed().as_micros()).unwrap_or(u64::MAX);
                let last_txid = request
                    .first_txn_id
                    .saturating_add(u64::from(request.num_txns).saturating_sub(1));
                let writer_epoch = live.journal.last_writer_epoch();
                let promised_epoch = live.journal.last_promised_epoch();
                self.metrics.record_sync(
                    &request.req_info.journal_id.identifier,
                    elapsed_us,
                    u64::from(request.num_txns),
                    request.records.len() as u64,
                    last_txid,
                    writer_epoch,
                    promised_epoch,
                );
                Ok(encoded(&qj::JournalResponseProto {}))
            },
        )
    }

    // java: Journal.heartbeat
    // java: JournalNodeRpcServer.heartbeat
    fn heartbeat(&self, request: &qj::HeartbeatRequestProto) -> Result<Vec<u8>, RpcError> {
        self.with_live(
            jid(&request.req_info.journal_id),
            ns(&request.req_info.name_service_id),
            |live| {
                check_request(live, &request.req_info)?;
                Ok(encoded(&qj::HeartbeatResponseProto {}))
            },
        )
    }

    // java: JournalNodeRpcServer.startLogSegment
    fn start_segment(
        &self,
        request: &qj::StartLogSegmentRequestProto,
    ) -> Result<Vec<u8>, RpcError> {
        self.with_live(
            jid(&request.req_info.journal_id),
            ns(&request.req_info.name_service_id),
            |live| {
                check_request(live, &request.req_info)?;
                let layout = request
                    .layout_version
                    .unwrap_or_else(|| live.journal.state().layout_version);
                if !layout_is_supported(layout) {
                    return Err(RpcError::Io(format!(
                        "layout {layout} is not a length-prefixed edit log"
                    )));
                }
                let prev_highest = live.journal.highest_txid();
                live.journal
                    .start_segment_for_rpc(Epoch::new(request.req_info.epoch), request.txid, layout)
                    .map_err(map_err)?;
                if request.txid > prev_highest.saturating_add(1) {
                    self.sync.nudge(&request.req_info.journal_id.identifier);
                }
                Ok(encoded(&qj::StartLogSegmentResponseProto {}))
            },
        )
    }

    // java: JournalNodeRpcServer.finalizeLogSegment
    fn finalize_segment(
        &self,
        request: &qj::FinalizeLogSegmentRequestProto,
    ) -> Result<Vec<u8>, RpcError> {
        self.with_live(
            jid(&request.req_info.journal_id),
            ns(&request.req_info.name_service_id),
            |live| {
                check_request(live, &request.req_info)?;
                let writer_before = live.journal.last_writer_epoch();
                let result = live.journal.finalize_at_promise(
                    Epoch::new(request.req_info.epoch),
                    request.start_tx_id,
                    request.end_tx_id,
                );
                if result.is_err() && live.journal.last_writer_epoch() != writer_before {
                    return Err(RpcError::Io(
                        "finalize changed last-writer-epoch before the segment was accepted".into(),
                    ));
                }
                if let Err(err) = result {
                    self.sync.nudge(&request.req_info.journal_id.identifier);
                    return Err(map_err(err));
                }
                Ok(encoded(&qj::FinalizeLogSegmentResponseProto {}))
            },
        )
    }

    // java: Journal.purgeLogsOlderThan
    // java: FileJournalManager.purgeLogsOlderThan
    // java: JournalNodeRpcServer.purgeLogsOlderThan
    // java: FileJournalManager.isStaleInProgressLog
    fn purge(&self, request: &qj::PurgeLogsRequestProto) -> Result<Vec<u8>, RpcError> {
        self.with_live(
            jid(&request.req_info.journal_id),
            ns(&request.req_info.name_service_id),
            |live| {
                check_request(live, &request.req_info)?;
                let writing = live.journal.writing_segment();
                live.journal
                    .with_current(|dir| purge_files(dir, request.min_tx_id_to_keep, writing))
                    .map_err(map_err)?;
                Ok(encoded(&qj::PurgeLogsResponseProto {}))
            },
        )
    }

    // java: Journal.getEditLogManifest
    // java: JournalNodeRpcServer.getEditLogManifest
    // java: JournalNodeRpcServer.getEditLogManifestFromJournal
    fn manifest(&self, request: &qj::GetEditLogManifestRequestProto) -> Result<Vec<u8>, RpcError> {
        let in_progress_ok = request.in_progress_ok.unwrap_or(false);
        let since = request.since_tx_id;
        if !in_progress_ok {
            // Finalized-only manifests (used by JournalNodeSyncer) only read
            // immutable filenames, so run the directory scan outside live.lock().
            let live_arc = self.get_or_open(jid(&request.jid), ns(&request.name_service_id))?;
            let (current_dir, highest, committed) = {
                let live = Self::lock_live_for_rpc(&live_arc)?;
                (
                    live.journal.current_dir(),
                    live.journal.highest_txid(),
                    live.journal.stored_committed(),
                )
            };
            let held = File::open(&current_dir)
                .map_err(|err| map_err(storage::io_err(&current_dir, &err)))?;
            let dir = crate::dirfd::borrow_dir(&held, "current");
            let logs = list_logs(&dir, since, false, highest, committed).map_err(map_err)?;
            let committed_txn_id = match committed {
                None => INVALID_TXID,
                Some(value) => value,
            };
            return Ok(encoded(&qj::GetEditLogManifestResponseProto {
                manifest: RemoteEditLogManifestProto {
                    logs,
                    committed_txn_id: Some(committed_txn_id),
                },
                http_port: self.http_port,
                from_url: self.from_url.clone(),
            }));
        }
        self.with_live(jid(&request.jid), ns(&request.name_service_id), |live| {
            let highest = live.journal.highest_txid();
            let committed = live.journal.stored_committed();
            let logs = live
                .journal
                .with_current(|dir| list_logs(dir, since, in_progress_ok, highest, committed))
                .map_err(map_err)?;
            // `Journal.getEditLogManifest` / `BestEffortLongFile.get`.
            let committed_txn_id = match live.journal.stored_committed() {
                None => INVALID_TXID,
                Some(value) => value,
            };
            Ok(encoded(&qj::GetEditLogManifestResponseProto {
                manifest: RemoteEditLogManifestProto {
                    logs,
                    committed_txn_id: Some(committed_txn_id),
                },
                http_port: self.http_port,
                from_url: self.from_url.clone(),
            }))
        })
    }

    // java: JournalNodeRpcServer.getStorageInfo
    fn storage_info(&self, request: &qj::GetStorageInfoRequestProto) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.jid), ns(&request.name_service_id), |live| {
            let text = live
                .journal
                .with_current(|dir| dir.read_string("VERSION"))
                .map_err(map_err)?;
            let format = storage::version_from_text(&text).map_err(map_err)?;
            Ok(encoded(
                &hdfs_proto::vendor::hadoop::hdfs::StorageInfoProto {
                    layout_version: u32::from_ne_bytes(format.layout_version.to_ne_bytes()),
                    namespce_id: u32::try_from(format.namespace_id).unwrap_or(0),
                    cluster_id: format.cluster_id,
                    c_time: u64::try_from(format.ctime).unwrap_or(0),
                },
            ))
        })
    }

    // java: Journal.getJournaledEdits
    // java: JournalNodeRpcServer.getJournaledEdits
    fn journaled_edits(
        &self,
        request: &qj::GetJournaledEditsRequestProto,
    ) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.jid), ns(&request.name_service_id), |live| {
            live.journal
                .refresh_highest_if_dir_changed()
                .map_err(map_err)?;
            let highest = live.journal.highest_txid();
            let since = request.since_tx_id;
            if since == highest.saturating_add(1) {
                return Ok(encoded(&qj::GetJournaledEditsResponseProto {
                    txn_count: 0,
                    edit_log: None,
                }));
            }
            if since > highest.saturating_add(1) {
                return Err(RpcError::Io(format!(
                    "highest txn id in the journal is {highest}, requested txns starting at {since}"
                )));
            }
            // `Journal.getJournaledEdits` reads `JournaledEditsCache`, which
            // is empty after a process restart even when the files are on disk.
            if !live.journal.cache_covers(since) {
                return Err(RpcError::Io(
                    "The journal edits cache does not contain the requested txid".into(),
                ));
            }
            let writing = live.journal.writing_segment();
            let batch = live
                .journal
                .with_current(|dir| {
                    segment::copy_journaled_edits_with_hint(
                        dir,
                        since,
                        request.max_txns,
                        segment::JOURNALED_EDITS_BUDGET,
                        writing,
                    )
                })
                .map_err(map_err)?;
            Ok(encoded(&qj::GetJournaledEditsResponseProto {
                txn_count: batch.txn_count,
                edit_log: if batch.bytes.is_empty() {
                    None
                } else {
                    Some(batch.bytes)
                },
            }))
        })
    }

    // java: Journal.prepareRecovery
    // java: JournalNodeRpcServer.prepareRecovery
    fn prepare_recovery(
        &self,
        request: &qj::PrepareRecoveryRequestProto,
    ) -> Result<Vec<u8>, RpcError> {
        self.with_live(
            jid(&request.req_info.journal_id),
            ns(&request.req_info.name_service_id),
            |live| {
                check_request(live, &request.req_info)?;
                live.journal.abort_segment();
                let segment_tx_id = request.segment_tx_id;
                if let Some(paxos) = live
                    .journal
                    .with_current(|dir| load_paxos(dir, segment_tx_id))?
                {
                    live.journal
                        .with_current(|dir| complete_half_done(dir, &paxos))
                        .map_err(map_err)?;
                    live.journal.note_highest(paxos.segment_state.end_tx_id);
                }
                let on_disk = live
                    .journal
                    .with_current(|dir| segment_state(dir, segment_tx_id))
                    .map_err(map_err)?;
                let finalized = on_disk.as_ref().is_some_and(|state| !state.is_in_progress);
                let paxos = live
                    .journal
                    .with_current(|dir| load_paxos(dir, segment_tx_id))?;
                let (segment_state, accepted_in_epoch) = match paxos {
                    Some(paxos) if !finalized => {
                        if let Some(disk) = &on_disk {
                            if disk.end_tx_id != paxos.segment_state.end_tx_id {
                                return Err(RpcError::Io(
                                    "accepted recovery does not match the segment on disk".into(),
                                ));
                            }
                        }
                        (Some(paxos.segment_state), Some(paxos.accepted_in_epoch))
                    }
                    _ => (on_disk, None),
                };
                // `Journal.prepareRecovery` (`Journal.java` 857-860). A stored
                // 0 is present. A missing file is `INVALID_TXID` and is omitted.
                let last_committed_tx_id = live.journal.stored_committed();
                Ok(encoded(&qj::PrepareRecoveryResponseProto {
                    segment_state,
                    accepted_in_epoch,
                    last_writer_epoch: live.journal.last_writer_epoch(),
                    last_committed_tx_id,
                }))
            },
        )
    }

    // java: Journal.txnRange
    // java: Journal.acceptRecovery
    // java: JournalNodeRpcServer.acceptRecovery
    fn accept_recovery(
        &self,
        request: &qj::AcceptRecoveryRequestProto,
    ) -> Result<Vec<u8>, RpcError> {
        self.with_live(
            jid(&request.req_info.journal_id),
            ns(&request.req_info.name_service_id),
            |live| {
                check_request(live, &request.req_info)?;
                let state = &request.state_to_accept;
                if state.end_tx_id == 0 || state.end_tx_id < state.start_tx_id {
                    return Err(RpcError::IllegalArgument(format!(
                        "bad recovery state for segment {}",
                        state.start_tx_id
                    )));
                }
                live.journal.abort_segment();
                // `Journal.acceptRecovery` (`Journal.java` 888-901). A decision
                // for another start, or a higher accepted epoch, is rejected
                // before any download.
                if let Some(old) = live
                    .journal
                    .with_current(|dir| load_paxos(dir, state.start_tx_id))?
                {
                    if old.segment_state.start_tx_id != state.start_tx_id {
                        return Err(RpcError::Assertion(format!(
                            "persisted decision starts at {}, not {}",
                            old.segment_state.start_tx_id, state.start_tx_id
                        )));
                    }
                    if old.accepted_in_epoch > request.req_info.epoch {
                        return Err(RpcError::Assertion(format!(
                            "Bad paxos transition, out-of-order epochs. Old: {} New: {}",
                            old.accepted_in_epoch, request.req_info.epoch
                        )));
                    }
                }
                let current = live
                    .journal
                    .with_current(|dir| segment_state(dir, state.start_tx_id))
                    .map_err(map_err)?;
                // `Journal.java` 921-934, before `syncLog`.
                if let Some(have) = &current {
                    if let Some(committed) = live.journal.stored_committed() {
                        let have_committed =
                            have.start_tx_id <= committed && committed <= have.end_tx_id;
                        let proposal_committed =
                            state.start_tx_id <= committed && committed <= state.end_tx_id;
                        if have_committed && !proposal_committed {
                            return Err(RpcError::Assertion(format!(
                                "Cannot replace segment {}-{} with {}-{}: would discard already-committed txn {committed}",
                                have.start_tx_id, have.end_tx_id, state.start_tx_id, state.end_tx_id
                            )));
                        }
                    }
                }
                // `Journal.acceptRecovery` (`Journal.java` 907-908) compares the
                // end txid, not the in-progress flag.
                let matches = current
                    .as_ref()
                    .is_some_and(|have| have.end_tx_id == state.end_tx_id);
                if !matches {
                    if current.as_ref().is_some_and(|have| !have.is_in_progress) {
                        // `Journal.java` 938-940 `alwaysAssert`.
                        return Err(RpcError::Assertion(
                            "Should never be asked to synchronize a different log on top of an already-finalized segment".into(),
                        ));
                    }
                    // `Journal.acceptRecovery` (`Journal.java` 909-946), before
                    // `syncLog`. A missing segment raises the high-water mark.
                    // A shorter replacement assigns it when the old mark fell
                    // inside the segment being replaced.
                    if current.is_none() {
                        live.journal.note_highest(state.end_tx_id);
                    } else if let Some(have) = &current {
                        let highest = live.journal.highest_txid();
                        if have.start_tx_id <= highest && highest <= have.end_tx_id {
                            live.journal.assign_highest(state.end_tx_id);
                        }
                    }
                    let staged = staged_recovery_name(state.start_tx_id, request.req_info.epoch);
                    let url = request.from_url.clone();
                    let end = state.end_tx_id;
                    // `Journal.syncLog` (`Journal.java` 1001-1033).
                    live.journal
                        .with_current(|dir| fetch_recovered(dir, &url, &staged, end))
                        .map_err(map_err)?;
                    // `JournalFaultInjector.beforePersistPaxosData` (`Journal.java` 975).
                    #[cfg(test)]
                    recovery_fault("before-persist-paxos")?;
                    daemon_failpoint("before-persist-paxos")?;
                    let epoch = request.req_info.epoch;
                    let state = *state;
                    live.journal
                        .publish_if_epoch(epoch, |dir| {
                            commit_recovered_segment(dir, &state, epoch)
                                .map_err(|err| HdfsError::Protocol(err.message()))
                        })
                        .map_err(map_err)?;
                } else {
                    // `JournalFaultInjector.beforePersistPaxosData` (`Journal.java` 975).
                    #[cfg(test)]
                    recovery_fault("before-persist-paxos")?;
                    daemon_failpoint("before-persist-paxos")?;
                    let epoch = request.req_info.epoch;
                    let state = *state;
                    live.journal
                        .publish_if_epoch(epoch, |dir| {
                            persist_paxos(dir, &state, epoch)
                                .map_err(|err| HdfsError::Protocol(err.message()))?;
                            // `JournalFaultInjector.afterPersistPaxosData`
                            // (`Journal.java` 977). There is no downloaded file
                            // to rename when the local end already matches.
                            #[cfg(test)]
                            recovery_fault("after-persist-paxos")
                                .map_err(|err| HdfsError::Protocol(err.message()))?;
                            Ok(())
                        })
                        .map_err(map_err)?;
                }
                live.journal.resume_sync().map_err(map_err)?;
                Ok(encoded(&qj::AcceptRecoveryResponseProto {}))
            },
        )
    }

    // java: Journal.discardSegments
    // java: FileJournalManager.discardSegments
    // java: FileJournalManager.discardEditLogSegments
    // java: JournalNodeRpcServer.discardSegments
    // java: JournalNode.discardSegments
    fn discard(&self, request: &qj::DiscardSegmentsRequestProto) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.jid), ns(&request.name_service_id), |live| {
            live.journal.abort_segment();
            live.journal
                .with_current(|dir| discard_files(dir, request.start_tx_id))
                .map_err(map_err)?;
            live.journal
                .reset_committed(request.start_tx_id.saturating_sub(1))
                .map_err(map_err)?;
            live.journal.refresh_highest().map_err(map_err)?;
            Ok(encoded(&qj::DiscardSegmentsResponseProto {}))
        })
    }

    fn refuse_open(&self, id: &str, name_service: Option<&str>) -> Result<Vec<u8>, RpcError> {
        let _live = self.get_or_open(id, name_service)?;
        Err(RpcError::Io("journal storage is not being upgraded".into()))
    }

    /// Take the per-journal RPC mutex. While waiting, check every few
    /// milliseconds whether the RPC client has closed its connection; a client
    /// that timed out and went away gets no work done on its behalf and its
    /// thread and socket are released instead of queueing behind the lock.
    fn lock_live_for_rpc(live: &Mutex<Live>) -> Result<std::sync::MutexGuard<'_, Live>, RpcError> {
        use std::sync::TryLockError;
        loop {
            match live.try_lock() {
                Ok(guard) => return Ok(guard),
                Err(TryLockError::Poisoned(poisoned)) => return Ok(poisoned.into_inner()),
                Err(TryLockError::WouldBlock) => {
                    if crate::rpc::peer_disconnected() {
                        return Err(RpcError::Io(
                            "client disconnected while waiting for the journal lock".into(),
                        ));
                    }
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
            }
        }
    }

    fn with_live<T>(
        &self,
        id: &str,
        name_service: Option<&str>,
        f: impl FnOnce(&mut Live) -> Result<T, RpcError>,
    ) -> Result<T, RpcError> {
        let live = self.get_or_open(id, name_service)?;
        let mut guard = Self::lock_live_for_rpc(&live)?;
        f(&mut guard)
    }

    /// The only RPC lookup. A journal this process already holds is returned
    /// before any path is opened, which is Hadoop's journal-id map.
    // java: JournalNode.getOrCreateJournal
    fn get_or_open(
        &self,
        id: &str,
        name_service: Option<&str>,
    ) -> Result<Arc<Mutex<Live>>, RpcError> {
        storage::check_name("journal id", id).map_err(map_err)?;
        let root = {
            let mut map = self.journals.lock().unwrap_or_else(|err| err.into_inner());
            if let Some(live) = map.live(id) {
                return Ok(live);
            }
            // `JournalNode.getOrCreateJournal` (`JournalNode.java` 104-109).
            map.reserve(id, self.edits_root(name_service))
        };
        let journal = Journal::open_existing(&root, id).map_err(map_err)?;
        let mut map = self.journals.lock().unwrap_or_else(|err| err.into_inner());
        if let Some(live) = map.live(id) {
            return Ok(live);
        }
        let live = remember_journal(&mut map, journal);
        map.reserved.remove(id);
        drop(map);
        self.sync.start_journal(id);
        Ok(live)
    }

    fn remember(&self, journals: Vec<Arc<Journal>>) {
        let mut map = self.journals.lock().unwrap_or_else(|err| err.into_inner());
        for journal in journals {
            remember_journal(&mut map, journal);
        }
    }

    // java: JournalNode.startSyncer
    fn start_syncers(&self) {
        let ids: Vec<String> = self
            .journals
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .by_name
            .keys()
            .cloned()
            .collect();
        self.sync.start_known(ids);
    }

    /// Open journal handle for the background syncer. Does not take the
    /// per-journal RPC mutex, so a download cannot stall `journal`.
    pub(crate) fn live_journal(&self, id: &str) -> Result<LiveJournal, RpcError> {
        let live = self.get_or_open(id, None)?;
        let guard = live.lock().unwrap_or_else(|err| err.into_inner());
        Ok(LiveJournal {
            journal: Arc::clone(&guard.journal),
        })
    }

    /// Test hook: the per-journal RPC mutex, so a test can hold it the way a
    /// slow handler does.
    #[cfg(test)]
    pub(crate) fn live_mutex_for_test(&self, id: &str) -> Arc<Mutex<Live>> {
        self.get_or_open(id, None).unwrap()
    }

    fn edits_root(&self, name_service: Option<&str>) -> PathBuf {
        if let Some(name_service) = name_service {
            if let Some(dir) = self.nameservice_edits.get(name_service) {
                return dir.clone();
            }
        }
        self.default_edits.clone()
    }
}

pub(crate) struct LiveJournal {
    pub journal: Arc<Journal>,
}

fn check_request(live: &mut Live, info: &qj::RequestInfoProto) -> Result<(), RpcError> {
    let promised = live.journal.last_promised_epoch();
    if info.epoch < promised {
        return Err(RpcError::Io(format!(
            "IPC's epoch {} is less than the last promised epoch {promised}",
            info.epoch
        )));
    }
    if info.epoch > promised {
        let id = live.journal.state().journal_id;
        live.journal
            .new_epoch(Epoch::new(info.epoch), &id)
            .map_err(map_err)?;
        live.ipc_serial = None;
    }
    if let Some(prev) = live.ipc_serial {
        if info.ipc_serial_number <= prev {
            return Err(RpcError::OutOfSync(format!(
                "IPC serial {} was not higher than prior highest IPC serial {prev}",
                info.ipc_serial_number
            )));
        }
    }
    live.ipc_serial = Some(info.ipc_serial_number);
    if let Some(txid) = info.committed_tx_id {
        live.journal
            .record_committed_watermark(txid)
            .map_err(map_err)?;
    }
    Ok(())
}

fn ensure_same_namespace(
    journal: &Journal,
    ns: &hdfs_proto::vendor::hadoop::hdfs::NamespaceInfoProto,
) -> Result<(), RpcError> {
    let spec = format_from_ns(ns)?;
    let state = journal.state();
    if state.namespace_id != spec.namespace_id || state.cluster_id != spec.cluster_id {
        return Err(RpcError::Io(format!(
            "namespace {} cluster {} does not match this journal",
            spec.namespace_id, spec.cluster_id
        )));
    }
    Ok(())
}

fn format_from_ns(
    ns: &hdfs_proto::vendor::hadoop::hdfs::NamespaceInfoProto,
) -> Result<JournalFormat, RpcError> {
    let storage = &ns.storage_info;
    let namespace_id = i32::try_from(storage.namespce_id).map_err(|_| {
        RpcError::IllegalArgument(format!(
            "namespace id {} does not fit a Java int",
            storage.namespce_id
        ))
    })?;
    if namespace_id == 0 {
        return Err(RpcError::IllegalArgument(
            "can't format with uninitialized namespace info".into(),
        ));
    }
    let layout = i32::from_ne_bytes(storage.layout_version.to_ne_bytes());
    if !layout_is_supported(layout) {
        return Err(RpcError::Io(format!(
            "layout {layout} is not a length-prefixed edit log"
        )));
    }
    let ctime = i64::try_from(storage.c_time).map_err(|_| {
        RpcError::IllegalArgument(format!("cTime {} does not fit a Java long", storage.c_time))
    })?;
    if storage.cluster_id.is_empty() {
        return Err(RpcError::IllegalArgument("cluster id is empty".into()));
    }
    Ok(JournalFormat {
        namespace_id,
        cluster_id: storage.cluster_id.clone(),
        ctime,
        layout_version: layout,
    })
}

fn jid(id: &qj::JournalIdProto) -> &str {
    id.identifier.as_str()
}

fn local_edits_dir(value: &str) -> Result<PathBuf, HdfsError> {
    let first = value.split(',').next().unwrap_or(value).trim();
    if first.is_empty() {
        return Err(HdfsError::InvalidArgument(
            "dfs.journalnode.edits.dir is empty".into(),
        ));
    }
    let path = first
        .strip_prefix("file://")
        .or_else(|| first.strip_prefix("file:"))
        .unwrap_or(first);
    if path.is_empty() {
        return Err(HdfsError::InvalidArgument(
            "dfs.journalnode.edits.dir has no path".into(),
        ));
    }
    Ok(PathBuf::from(path))
}

fn ns(value: &Option<String>) -> Option<&str> {
    value.as_deref().filter(|text| !text.is_empty())
}

fn remember_journal(map: &mut JournalTable, journal: Arc<Journal>) -> Arc<Mutex<Live>> {
    let name = journal.state().journal_id.clone();
    // `JournalNode.journalsById` (`JournalNode.java` 104-109). A second
    // directory for the same id is not inserted.
    if let Some(live) = map.by_name.get(&name) {
        return Arc::clone(live);
    }
    if let Some(live) = map
        .by_inode
        .get(&journal.directory_id())
        .or_else(|| map.by_inode.get(&journal.current_id()))
    {
        let live = Arc::clone(live);
        map.by_name.insert(name, Arc::clone(&live));
        return live;
    }
    let live = Arc::new(Mutex::new(Live {
        journal: Arc::clone(&journal),
        ipc_serial: None,
        batches_written: 0,
        txns_written: 0,
        bytes_written: 0,
        last_journal_timestamp_ms: 0,
    }));
    map.by_inode
        .insert(journal.directory_id(), Arc::clone(&live));
    map.by_inode.insert(journal.current_id(), Arc::clone(&live));
    map.by_name.insert(name, Arc::clone(&live));
    live
}

/// One exclusive flock per directory inode. A nameservice edits dir that is
/// the default dir must not lock that directory twice.
pub(crate) fn lock_roots(dirs: &[PathBuf]) -> Result<Vec<File>, HdfsError> {
    let mut locks = Vec::new();
    let mut seen = Vec::new();
    for dir in dirs {
        fs::create_dir_all(dir).map_err(|err| storage::io_err(dir, &err))?;
        let canonical = dir.canonicalize().unwrap_or_else(|_| dir.clone());
        if seen.iter().any(|have: &PathBuf| have == &canonical) {
            continue;
        }
        locks.push(storage::lock_edits_root(&canonical)?);
        seen.push(canonical);
    }
    Ok(locks)
}

fn current_has_entries(current: &Path) -> bool {
    let Ok(entries) = fs::read_dir(current) else {
        return false;
    };
    entries.flatten().next().is_some()
}

/// Take the journal lock for every formatted journal before a listener exists.
pub(crate) fn claim_formatted_journals(edits: &Path) -> Result<Vec<Arc<Journal>>, HdfsError> {
    let mut claimed = Vec::new();
    if !edits.is_dir() {
        return Ok(claimed);
    }
    for entry in fs::read_dir(edits).map_err(|err| storage::io_err(edits, &err))? {
        let entry = entry.map_err(|err| storage::io_err(edits, &err))?;
        let Some(id) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        if storage::check_name("journal id", &id).is_err() {
            continue;
        }
        if entry.path().join("current").join("VERSION").is_file() {
            match Journal::open_existing(edits, &id) {
                Ok(journal) => claimed.push(journal),
                // A crash can leave VERSION half-written. Java still binds
                // and fails the journal call. A lock error still refuses
                // to listen.
                Err(err) if err.to_string().contains("current/VERSION") => {}
                Err(err) => return Err(err),
            }
        }
    }
    Ok(claimed)
}

/// Bind a listening socket with `SO_REUSEADDR`.
///
/// After this process closes a connection, or a killed process leaves one
/// behind, the port stays in `TIME_WAIT`. The next JournalNode has to bind
/// that same port. `SO_REUSEADDR` is set before `bind`.
pub(crate) fn bind_listener(address: &str) -> Result<TcpListener, HdfsError> {
    let mut failure = None;
    let resolved = std::net::ToSocketAddrs::to_socket_addrs(address)
        .map_err(|err| HdfsError::Protocol(format!("cannot resolve {address}: {err}")))?;
    for addr in resolved {
        match bind_socket(addr) {
            Ok(listener) => return Ok(listener),
            Err(err) => failure = Some(err),
        }
    }
    Err(failure.unwrap_or_else(|| HdfsError::Protocol(format!("cannot bind {address}"))))
}

fn bind_socket(addr: SocketAddr) -> Result<TcpListener, HdfsError> {
    let family = if addr.is_ipv6() {
        rustix::net::AddressFamily::INET6
    } else {
        rustix::net::AddressFamily::INET
    };
    let sock = rustix::net::socket_with(
        family,
        rustix::net::SocketType::STREAM,
        rustix::net::SocketFlags::CLOEXEC,
        None,
    )
    .map_err(|err| HdfsError::Protocol(format!("cannot open a socket for {addr}: {err}")))?;
    rustix::net::sockopt::set_socket_reuseaddr(&sock, true)
        .map_err(|err| HdfsError::Protocol(format!("cannot set SO_REUSEADDR on {addr}: {err}")))?;
    if addr.is_ipv6() {
        rustix::net::sockopt::set_ipv6_v6only(&sock, true).map_err(|err| {
            HdfsError::Protocol(format!("cannot set IPV6_V6ONLY on {addr}: {err}"))
        })?;
    }
    rustix::net::bind(&sock, &addr)
        .map_err(|err| HdfsError::Protocol(format!("cannot bind {addr}: {err}")))?;
    rustix::net::listen(&sock, 128)
        .map_err(|err| HdfsError::Protocol(format!("cannot listen on {addr}: {err}")))?;
    Ok(TcpListener::from(sock))
}

/// `dfs.journalnode.rpc-bind-host` selects the interface. The port stays the
/// one in `dfs.journalnode.rpc-address`.
pub(crate) fn bind_rpc_address(
    advertised: &str,
    bind_host: Option<&str>,
) -> Result<String, HdfsError> {
    let (host, port) = split_host_port(advertised)?;
    let host = bind_host
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(host);
    Ok(format!("{host}:{port}"))
}

fn split_host_port(address: &str) -> Result<(&str, &str), HdfsError> {
    let Some((host, port)) = address.rsplit_once(':') else {
        return Err(HdfsError::InvalidArgument(format!(
            "journal address {address} has no port"
        )));
    };
    if host.is_empty() || port.is_empty() || port.parse::<u16>().is_err() {
        return Err(HdfsError::InvalidArgument(format!(
            "journal address {address} is not host:port"
        )));
    }
    Ok((host, port))
}

fn nameservice_dirs(
    extra: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, PathBuf>, HdfsError> {
    let mut dirs = BTreeMap::new();
    let prefix = "dfs.journalnode.edits.dir.";
    for (key, value) in extra {
        let Some(name) = key.strip_prefix(prefix) else {
            continue;
        };
        if name.is_empty() {
            continue;
        }
        dirs.insert(name.to_string(), local_edits_dir(value)?);
    }
    Ok(dirs)
}

fn open_segment_file(
    dir: &JournalDir<'_>,
    start: u64,
    in_progress_ok: bool,
    storage_info: Option<&str>,
) -> Result<File, SegmentLookup> {
    if let Some(info) = storage_info {
        let text = dir.read_string("VERSION").map_err(SegmentLookup::Failed)?;
        let format = storage::version_from_text(&text).map_err(SegmentLookup::Failed)?;
        match storage_matches(&format, info) {
            Ok(true) => {}
            Ok(false) => return Err(SegmentLookup::Forbidden),
            Err(err) => return Err(SegmentLookup::Failed(err)),
        }
    }
    let found = segment::locate_segment(dir, start).map_err(SegmentLookup::Failed)?;
    let name = match found {
        Some(segment::LocatedSegment::Finalized { name, .. }) => name,
        Some(segment::LocatedSegment::InProgress { name, .. }) if in_progress_ok => name,
        _ => return Err(SegmentLookup::NotFound),
    };
    dir.open_ro(&name).map_err(SegmentLookup::Failed)
}

fn storage_matches(format: &JournalFormat, storage_info: &str) -> Result<bool, HdfsError> {
    let parts: Vec<&str> = storage_info.split(':').collect();
    if parts.len() < 4 {
        return Err(HdfsError::InvalidArgument(
            "storageInfo is not layout:namespace:ctime:cluster".into(),
        ));
    }
    let namespace_id: i32 = parts[1].parse().map_err(|_| {
        HdfsError::InvalidArgument(format!("storageInfo namespace {} is not an int", parts[1]))
    })?;
    Ok(namespace_id == format.namespace_id && parts[3] == format.cluster_id)
}

// java: Journal.getSegmentInfo
fn segment_state(
    dir: &JournalDir<'_>,
    start: u64,
) -> Result<Option<qj::SegmentStateProto>, HdfsError> {
    // `FileJournalManager.getLogFile` (`FileJournalManager.java` 499-519).
    match segment::locate_segment(dir, start)? {
        Some(segment::LocatedSegment::InProgress { name, .. }) => {
            let mut file = dir.open_ro(&name)?;
            let scan = segment::scan_file(&mut file, true)?;
            let Some(end) = scan.last_txid else {
                // `Journal.getSegmentInfo` (`Journal.java` 808-812) calls
                // `EditLogFile.moveAsideEmptyFile`.
                drop(file);
                let dest = format!("{name}.empty");
                if dir.is_file(&dest) {
                    let _ = dir.unlink(&dest);
                }
                dir.rename(&name, &dest)?;
                return Ok(None);
            };
            Ok(Some(qj::SegmentStateProto {
                start_tx_id: start,
                end_tx_id: end,
                is_in_progress: true,
            }))
        }
        Some(segment::LocatedSegment::Finalized { end, .. }) => Ok(Some(qj::SegmentStateProto {
            start_tx_id: start,
            end_tx_id: end,
            is_in_progress: false,
        })),
        None => Ok(None),
    }
}

/// `HdfsServerConstants.INVALID_TXID`. The manifest proto stores it as
/// `uint64`; these are the same bits Java writes for the signed long.
const INVALID_TXID: u64 = (-12345i64) as u64;

/// `FileJournalManager.getRemoteEditLogs`. Finalized logs, plus in-progress
/// logs when `inProgressOk` is set. A log is skipped when its last txid is
/// before `since`. In-progress files are scanned for the last valid txid.
/// `Journal.getEditLogManifest` then sorts and passes the list to
/// `RemoteEditLogManifest.checkState`.
fn list_logs(
    dir: &JournalDir<'_>,
    since: u64,
    in_progress_ok: bool,
    highest_written: u64,
    committed: Option<u64>,
) -> Result<Vec<RemoteEditLogProto>, HdfsError> {
    let mut logs = Vec::new();
    for name in dir.file_names()? {
        match segment::classify_segment_name(&name) {
            Some(segment::SegmentFile::Finalized { start, end }) => {
                if end < since {
                    continue;
                }
                logs.push(RemoteEditLogProto {
                    start_tx_id: start,
                    end_tx_id: end,
                    is_in_progress: Some(false),
                });
            }
            Some(segment::SegmentFile::InProgress { start }) if in_progress_ok => {
                let mut file = match dir.open_ro(&name) {
                    Ok(file) => file,
                    Err(_) => continue,
                };
                let scan = match segment::scan_file(&mut file, true) {
                    Ok(scan) => scan,
                    Err(_) => continue,
                };
                let Some(end) = scan.last_txid else {
                    continue;
                };
                if end < since {
                    continue;
                }
                logs.push(RemoteEditLogProto {
                    start_tx_id: start,
                    end_tx_id: end,
                    is_in_progress: Some(true),
                });
            }
            Some(segment::SegmentFile::InProgress { .. }) | None => {}
        }
    }
    logs.sort_by_key(|log| log.start_tx_id);
    // `JournalSet.getEditLogManifest` keeps a logger that still has a usable
    // chain. `RemoteEditLogManifest.checkState` then accepts that chain.
    // A stale `edits_inprogress` whose start sits inside a finalized segment,
    // or at or before committed-txid while a later segment exists, is not part
    // of the chain. The open segment that starts after that range stays.
    // Leaving the stale file in and rewriting it to `highestWrittenTxId`
    // makes `checkState` throw and drops the whole logger.
    if in_progress_ok {
        let committed = committed.filter(|txid| *txid > 0 && *txid <= i64::MAX as u64);
        let starts: Vec<u64> = logs.iter().map(|log| log.start_tx_id).collect();
        let keep: Vec<bool> = logs
            .iter()
            .map(|log| keep_log(log, &logs, committed, &starts))
            .collect();
        let mut index = 0;
        logs.retain(|_| {
            let kept = keep[index];
            index += 1;
            kept
        });
        // `Journal.getEditLogManifest` (`Journal.java` 725-737): the first
        // remaining in-progress log is removed and appended with
        // `endTxId = highestWrittenTxId`.
        if let Some(index) = logs.iter().position(|log| log.is_in_progress == Some(true)) {
            let start = logs[index].start_tx_id;
            logs.remove(index);
            logs.push(RemoteEditLogProto {
                start_tx_id: start,
                end_tx_id: highest_written,
                is_in_progress: Some(true),
            });
        }
    }
    check_manifest(&logs)?;
    Ok(logs)
}

/// Whether this log belongs in the manifest `JournalSet` would hand to
/// `RemoteEditLogManifest`.
fn keep_log(
    log: &RemoteEditLogProto,
    logs: &[RemoteEditLogProto],
    committed: Option<u64>,
    starts: &[u64],
) -> bool {
    if log.is_in_progress != Some(true) {
        return true;
    }
    let inside_finalized = logs.iter().any(|other| {
        other.is_in_progress != Some(true)
            && log.start_tx_id >= other.start_tx_id
            && log.start_tx_id <= other.end_tx_id
    });
    if inside_finalized {
        return false;
    }
    if let Some(committed) = committed {
        if log.start_tx_id <= committed && starts.iter().any(|start| *start > log.start_tx_id) {
            return false;
        }
    }
    true
}

/// `RemoteEditLogManifest.checkState`. Logs do not need to be contiguous.
/// Overlap, including a later log that starts at or before the previous end,
/// is rejected.
fn check_manifest(logs: &[RemoteEditLogProto]) -> Result<(), HdfsError> {
    let mut previous: Option<&RemoteEditLogProto> = None;
    for log in logs {
        if let Some(previous) = previous {
            if log.start_tx_id <= previous.end_tx_id {
                return Err(HdfsError::Protocol(format!(
                    "Invalid log manifest (log {}-{} overlaps {}-{})",
                    log.start_tx_id, log.end_tx_id, previous.start_tx_id, previous.end_tx_id
                )));
            }
        }
        previous = Some(log);
    }
    Ok(())
}

fn purge_files(
    dir: &JournalDir<'_>,
    min_tx_id: u64,
    writing: Option<u64>,
) -> Result<(), HdfsError> {
    // `FileJournalManager.purgeLogsOlderThan` (`FileJournalManager.java` 198-223).
    // A failed unlink or rename is ignored. The listing error still fails.
    let names = dir.file_names()?;
    for name in names {
        if let Some((start, end)) = segment::parse_finalized_name(&name) {
            if start < min_tx_id && end < min_tx_id {
                let _ = dir.unlink(&name);
            }
            continue;
        }
        let Some(start) = segment::parse_in_progress_name(&name).or_else(|| sidecar_start(&name))
        else {
            continue;
        };
        let mut file = match dir.open_ro(&name) {
            Ok(file) => file,
            Err(_) => continue,
        };
        let last = segment::scan_file(&mut file, true)
            .ok()
            .and_then(|scan| scan.last_txid)
            .unwrap_or(0);
        drop(file);
        if start < min_tx_id && last < min_tx_id {
            let _ = dir.unlink(&name);
        } else if start >= min_tx_id
            && writing != Some(start)
            && segment::parse_in_progress_name(&name).is_some()
        {
            let dest = format!("{name}.stale");
            if !dir.exists(&dest) {
                let _ = dir.rename(&name, &dest);
            }
        }
    }
    purge_paxos(dir, min_tx_id, false)
}

/// `edits_inprogress_<txid>.empty`, `.corrupt`, `.stale`, or `.epoch=<n>`.
/// `FileJournalManager.matchEditLogs` includes these when purging.
fn sidecar_start(name: &str) -> Option<u64> {
    let base = if let Some((prefix, _)) = name.split_once(".epoch=") {
        prefix
    } else {
        name.strip_suffix(".empty")
            .or_else(|| name.strip_suffix(".corrupt"))
            .or_else(|| name.strip_suffix(".stale"))?
    };
    segment::parse_in_progress_name(base)
}

fn discard_files(dir: &JournalDir<'_>, start_tx_id: u64) -> Result<(), HdfsError> {
    let mut trash = Vec::new();
    for name in dir.file_names()? {
        let start = segment::parse_in_progress_name(&name)
            .or_else(|| segment::parse_finalized_name(&name).map(|(start, _)| start));
        let Some(start) = start else {
            continue;
        };
        if start >= start_tx_id {
            trash.push(name);
            continue;
        }
        let end = segment::parse_finalized_name(&name).map(|(_, end)| end);
        if end.is_some_and(|end| end >= start_tx_id) {
            return Err(HdfsError::InvalidArgument(format!(
                "discard txid {start_tx_id} falls inside {name}"
            )));
        }
    }
    for name in trash {
        let dest = format!("{name}.trash");
        if dir.exists(&dest) {
            dir.unlink(&dest)?;
        }
        dir.rename(&name, &dest)?;
    }
    purge_paxos(dir, start_tx_id, true)
}

// java: JNStorage.purgeDataOlderThan
// java: JNStorage.purgeMatching
fn purge_paxos(dir: &JournalDir<'_>, txid: u64, discard_from: bool) -> Result<(), HdfsError> {
    if !dir.is_dir("paxos") {
        return Ok(());
    }
    let sub = dir.open_dir("paxos")?;
    let paxos = JournalDir::new(&sub, "paxos");
    let names = paxos.file_names()?;
    for name in names {
        let Ok(file_txid) = name.parse::<u64>() else {
            continue;
        };
        let remove = if discard_from {
            file_txid >= txid
        } else {
            file_txid < txid
        };
        if remove {
            paxos.unlink(&name)?;
        }
    }
    Ok(())
}

fn fetch_recovered(
    dir: &crate::dirfd::JournalDir<'_>,
    url: &str,
    name: &str,
    end: u64,
) -> Result<(), HdfsError> {
    let label = Path::new(name);
    // A same-epoch retry replaces `edits_inprogress_….epoch=N` left by an
    // interrupted download. Java's temporary file is not exclusive.
    if dir.exists(name) {
        dir.unlink(name)?;
    }
    let mut file = dir.write_new(name)?;
    if let Err(err) = http::fetch_segment_file(url, &mut file, label) {
        let _ = dir.unlink(name);
        return Err(err);
    }
    drop(file);
    let mut file = dir.open_rw(name)?;
    let scan = match segment::scan_file(&mut file, true) {
        Ok(scan) => scan,
        Err(err) => {
            let _ = dir.unlink(name);
            return Err(err);
        }
    };
    if scan.last_txid != Some(end) {
        let _ = dir.unlink(name);
        return Err(HdfsError::Protocol(format!(
            "recovered segment ends at {:?}, writer sent {end}",
            scan.last_txid
        )));
    }
    Ok(())
}

fn staged_recovery_name(start: u64, epoch: u64) -> String {
    format!("{}.epoch={epoch}", segment::in_progress_name(start))
}

/// Persist the decision, sync the directory that holds it, then replace the
/// live segment. The sync result is checked before the rename.
fn commit_recovered_segment(
    dir: &JournalDir<'_>,
    state: &qj::SegmentStateProto,
    epoch: u64,
) -> Result<(), RpcError> {
    // `Journal.persistPaxosData` (`Journal.java` 976, 1097-1122).
    persist_paxos(dir, state, epoch)?;
    // `JournalFaultInjector.afterPersistPaxosData` (`Journal.java` 977).
    // The rename below has not run, so a crash here leaves the old name in
    // place and `prepareRecovery` rolls the staged file forward.
    #[cfg(test)]
    recovery_fault("after-persist-paxos")?;
    daemon_failpoint("after-persist-paxos")?;
    // `Journal.acceptRecovery` (`Journal.java` 979-982) then
    // `FileUtil.replaceFile` (`FileUtil.java` 1567-1586).
    complete_half_done(
        dir,
        &qj::PersistedRecoveryPaxosData {
            segment_state: *state,
            accepted_in_epoch: epoch,
        },
    )
    .map_err(map_err)
}

// java: Journal.completeHalfDoneAcceptRecovery
fn complete_half_done(
    dir: &JournalDir<'_>,
    paxos: &qj::PersistedRecoveryPaxosData,
) -> Result<(), HdfsError> {
    let start = paxos.segment_state.start_tx_id;
    let staged = staged_recovery_name(start, paxos.accepted_in_epoch);
    if !dir.is_file(&staged) {
        return Ok(());
    }
    // `JNStorage.getInProgressEditLog` (`JNStorage.java` 108-110) is the
    // canonical padded name. `FileUtil.replaceFile` (`FileUtil.java` 1567-1586)
    // renames onto that name in one call. On Linux the rename replaces an
    // existing file, so the live name is not unlinked first.
    let dest = segment::in_progress_name(start);
    #[cfg(test)]
    note_recovery_step("rename-segment");
    #[cfg(test)]
    if FAIL_BEFORE_REPLACE.with(std::cell::Cell::get) {
        return Err(HdfsError::Protocol(
            "injected fault before replaceFile".into(),
        ));
    }
    dir.rename(&staged, &dest)?;
    // Java does not fsync the directory after `renameTo`. This fsync makes
    // the directory entry durable across power loss. It is not a weaker window.
    dir.sync()
}

/// `Journal.persistPaxosData` (`Journal.java` 1097-1122) writes through
/// `AtomicFileOutputStream` (`AtomicFileOutputStream.java` 65-93): fsync the
/// temporary file, then rename it over `paxos/<txid>`. Rust also fsyncs the
/// paxos directory around that rename. Java does not. The extra directory
/// sync is a stronger crash point, not a weaker one.
// java: Journal.persistPaxosData
fn persist_paxos(
    dir: &JournalDir<'_>,
    state: &qj::SegmentStateProto,
    epoch: u64,
) -> Result<(), RpcError> {
    dir.mkdir("paxos").map_err(map_err)?;
    let published = format!("paxos/{}", state.start_tx_id);
    let temporary = format!("paxos/{}.tmp", state.start_tx_id);
    let data = qj::PersistedRecoveryPaxosData {
        segment_state: *state,
        accepted_in_epoch: epoch,
    };
    let mut body = Vec::new();
    data.encode_length_delimited(&mut body)
        .map_err(|err| RpcError::Io(err.to_string()))?;
    body.push(b'\n');
    body.extend(format!("segment {} epoch {epoch}\n", state.start_tx_id).into_bytes());
    {
        let mut file = dir
            .write_new(&temporary)
            .or_else(|_| dir.open_rw(&temporary))
            .map_err(map_err)?;
        file.write_all(&body)
            .map_err(|err| RpcError::Io(format!("paxos temp: {err}")))?;
        file.sync_all()
            .map_err(|err| RpcError::Io(format!("paxos temp: {err}")))?;
    }
    sync_paxos_dir(dir)?;
    #[cfg(test)]
    note_recovery_step("publish-paxos");
    dir.rename(&temporary, &published).map_err(map_err)?;
    sync_paxos_dir(dir)?;
    Ok(())
}

#[cfg(test)]
thread_local! {
    static RECOVERY_STEPS: std::cell::RefCell<Vec<&'static str>> = const { std::cell::RefCell::new(Vec::new()) };
    static FAIL_PAXOS_DIR_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_BEFORE_REPLACE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static RECOVERY_FAULT: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
static SLOW_FIRST_FORMAT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

#[cfg(test)]
fn note_recovery_step(step: &'static str) {
    RECOVERY_STEPS.with(|steps| steps.borrow_mut().push(step));
}

/// `JournalFaultInjector` (`Journal.java` 975-977). One armed point fails the
/// next recovery step and then stays armed until the test clears it.
#[cfg(test)]
fn recovery_fault(point: &'static str) -> Result<(), RpcError> {
    if RECOVERY_FAULT.with(std::cell::Cell::get) == Some(point) {
        return Err(RpcError::Io(format!("Injected - {point}")));
    }
    Ok(())
}

#[cfg(test)]
fn arm_recovery_fault(point: Option<&'static str>) {
    RECOVERY_FAULT.with(|flag| flag.set(point));
}

// java: JournalFaultInjector.beforePersistPaxosData
// java: JournalFaultInjector.afterPersistPaxosData
// `Journal.java` 975 is after `syncLog` and before `persistPaxosData`.
// Inert unless `HDFS_RS_JN_FAILPOINT` names the point or a file whose
// contents are that point. The test shim writes the file when the
// Java injector mock is stubbed to throw.
fn daemon_failpoint(point: &str) -> Result<(), RpcError> {
    let Some(flag) = std::env::var_os("HDFS_RS_JN_FAILPOINT") else {
        return Ok(());
    };
    let raw = flag.to_string_lossy();
    let armed = if raw.contains('/') {
        fs::read_to_string(raw.as_ref()).unwrap_or_default()
    } else {
        raw.into_owned()
    };
    if armed.lines().any(|line| line.trim() == point) {
        return Err(RpcError::Io("Injected".into()));
    }
    Ok(())
}

fn sync_paxos_dir(dir: &JournalDir<'_>) -> Result<(), RpcError> {
    #[cfg(test)]
    {
        note_recovery_step("sync-paxos-dir");
        if FAIL_PAXOS_DIR_SYNC.with(std::cell::Cell::get) {
            return Err(RpcError::Io("paxos directory sync failed".into()));
        }
    }
    let file = dir.open_dir("paxos").map_err(map_err)?;
    file.sync_all()
        .map_err(|err| RpcError::Io(format!("paxos directory sync: {err}")))
}

// java: Journal.getPersistedPaxosData
fn load_paxos(
    dir: &JournalDir<'_>,
    start: u64,
) -> Result<Option<qj::PersistedRecoveryPaxosData>, RpcError> {
    let name = format!("paxos/{start}");
    if !dir.is_file(&name) {
        return Ok(None);
    }
    let bytes = dir.read(&name).map_err(map_err)?;
    qj::PersistedRecoveryPaxosData::decode_length_delimited(bytes.as_slice())
        .map_err(|err| RpcError::Io(format!("paxos data: {err}")))
        .map(Some)
}

fn map_err(err: HdfsError) -> RpcError {
    match err {
        HdfsError::StaleEpoch { offered, current } => RpcError::Io(format!(
            "IPC's epoch {offered} is not the current epoch {current}"
        )),
        HdfsError::InvalidArgument(message) => RpcError::IllegalArgument(message),
        HdfsError::AlreadyExists(message) => RpcError::IllegalState(message),
        HdfsError::NotFound(message) => RpcError::Io(message),
        other => {
            let message = other.to_string();
            if message.contains("out of sync") || message.contains("different bytes") {
                RpcError::OutOfSync(message)
            } else if message.contains("Invalid log manifest") {
                RpcError::IllegalState(message)
            } else if message.contains("not formatted") {
                RpcError::NotFormatted(message)
            } else {
                RpcError::Io(message)
            }
        }
    }
}

fn decode<T: Message + Default>(bytes: &[u8]) -> Result<T, RpcError> {
    T::decode(bytes).map_err(|err| RpcError::Io(format!("cannot read request: {err}")))
}

fn encoded<T: Message>(message: &T) -> Vec<u8> {
    message.encode_to_vec()
}

fn now_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_millis()).ok())
        .unwrap_or(0)
}

fn local_hostname() -> String {
    std::env::var("HOSTNAME")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::fs::read_to_string("/etc/hostname")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| "localhost".to_string())
}

fn disk_space(path: &Path) -> (u64, u64) {
    let Ok(stat) = rustix::fs::statvfs(path) else {
        return (0, 0);
    };
    let frsize = if stat.f_frsize > 0 {
        stat.f_frsize
    } else {
        stat.f_bsize
    };
    let total = stat.f_blocks.saturating_mul(frsize);
    let avail = stat.f_bavail.saturating_mul(frsize);
    (total, avail)
}

fn snapshot_segments_path(current_dir: &Path) -> Result<Vec<SegmentSnapshot>, HdfsError> {
    let held = File::open(current_dir).map_err(|err| storage::io_err(current_dir, &err))?;
    let dir = crate::dirfd::borrow_dir(&held, "current");
    snapshot_segments(&dir)
}

fn snapshot_segments(dir: &JournalDir<'_>) -> Result<Vec<SegmentSnapshot>, HdfsError> {
    let mut segments = Vec::new();
    for name in dir.file_names()? {
        match segment::classify_segment_name(&name) {
            Some(segment::SegmentFile::Finalized { start, end }) => {
                let size_bytes = dir.file_size(&name);
                segments.push(SegmentSnapshot {
                    name,
                    start_txid: start,
                    end_txid: Some(end),
                    in_progress: false,
                    size_bytes,
                });
            }
            Some(segment::SegmentFile::InProgress { start }) => {
                let size_bytes = dir.file_size(&name);
                segments.push(SegmentSnapshot {
                    name,
                    start_txid: start,
                    end_txid: None,
                    in_progress: true,
                    size_bytes,
                });
            }
            None => {}
        }
    }
    segments.sort_by_key(|seg| {
        (
            seg.start_txid,
            seg.in_progress,
            seg.end_txid.unwrap_or(u64::MAX),
        )
    });
    Ok(segments)
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::net::TcpListener;

    use hdfs_proto::vendor::hadoop::hdfs::{NamespaceInfoProto, StorageInfoProto};
    use prost::Message;

    use super::*;
    use crate::epoch::Epoch;
    use crate::segment::{self, encode_marker, header_bytes, SegmentMarker, LAYOUT_VERSION};
    use crate::Journal;

    #[test]
    fn a_restart_binds_while_the_previous_connection_is_in_time_wait() {
        let listener = bind_listener("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let addr = format!("127.0.0.1:{port}");
        let client = std::net::TcpStream::connect(&addr).unwrap();
        let accepted = listener.accept().unwrap().0;
        drop(accepted);
        drop(listener);
        std::thread::sleep(std::time::Duration::from_millis(50));
        let again = bind_listener(&addr);
        assert!(
            again.is_ok(),
            "restart must bind {addr} while the previous connection is in TIME_WAIT: {again:?}"
        );
        drop(client);
        drop(again);
    }

    #[test]
    fn a_second_process_fails_at_start_before_it_listens() {
        if std::env::var_os("HDFS_RS_JN_START_PROBE").is_some() {
            let edits = std::env::var("HDFS_RS_JN_START_DIR").unwrap();
            let json = hdfs_config::JsonSource {
                source: "test".into(),
                text: format!(
                    "{{\"dfs.journalnode.edits.dir\":\"{edits}\",\"dfs.journalnode.rpc-address\":\"127.0.0.1:0\",\"dfs.journalnode.http-address\":\"127.0.0.1:0\"}}"
                ),
            };
            let loaded =
                hdfs_config::load(&[], Some(&json), &hdfs_config::LoadOptions::for_user("ada"))
                    .unwrap_or_else(|err| {
                        eprintln!("{err}");
                        std::process::exit(3);
                    });
            let err = crate::run(&loaded.settings);
            std::process::exit(if err.is_err() { 0 } else { 2 });
        }
        let root = scratch("start-lock");
        let edits = root.join("edits");
        let format = crate::JournalFormat::hadoop_3_5(7, "CID-ns1");
        let _held = Journal::open(&edits, "ns1", &format).unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("service::tests::a_second_process_fails_at_start_before_it_listens")
            .arg("--exact")
            .env("HDFS_RS_JN_START_PROBE", "1")
            .env("HDFS_RS_JN_START_DIR", &edits)
            .spawn()
            .unwrap();
        let started = std::time::Instant::now();
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(
                    status.success(),
                    "the second process stayed up or failed for another reason: {status}"
                );
                break;
            }
            assert!(
                started.elapsed() < std::time::Duration::from_secs(2),
                "the second process bound a listener before the journal lock failed"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    fn scratch(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("hdfs-jn-svc-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn ns_info() -> NamespaceInfoProto {
        NamespaceInfoProto {
            build_version: "3.5.0".into(),
            unused: 0,
            block_pool_id: "BP-test".into(),
            storage_info: StorageInfoProto {
                layout_version: u32::from_ne_bytes((-67i32).to_ne_bytes()),
                namespce_id: 7,
                cluster_id: "CID-test".into(),
                c_time: 0,
            },
            software_version: "3.5.0".into(),
            capabilities: None,
            state: None,
        }
    }

    #[test]
    fn rpc_bind_host_is_not_the_advertised_address() {
        let bound = bind_rpc_address("192.0.2.10:0", Some("127.0.0.1")).unwrap();
        assert_eq!(bound, "127.0.0.1:0");
        let listener = TcpListener::bind(&bound).unwrap();
        assert!(listener.local_addr().unwrap().ip().is_loopback());
    }

    #[test]
    fn nameservice_edits_dir_is_not_the_global_directory() {
        let root = scratch("ns-dir");
        let global = root.join("global");
        let specific = root.join("ns1");
        fs::create_dir_all(&global).unwrap();
        fs::create_dir_all(&specific).unwrap();
        let mut map = BTreeMap::new();
        map.insert("ns1".into(), specific.clone());
        let node = Node::new(global.clone(), map, "127.0.0.1:9".parse().unwrap());
        node.format_journal(&qj::FormatRequestProto {
            jid: qj::JournalIdProto {
                identifier: "ns1".into(),
            },
            ns_info: ns_info(),
            name_service_id: Some("ns1".into()),
            force: None,
        })
        .unwrap();
        assert!(specific
            .join("ns1")
            .join("current")
            .join("VERSION")
            .is_file());
        assert!(!global.join("ns1").exists());
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn journal_uses_the_nested_nameservice_id() {
        let root = scratch("nested-ns");
        let global = root.join("global");
        let specific = root.join("ns1");
        fs::create_dir_all(&global).unwrap();
        fs::create_dir_all(&specific).unwrap();
        let mut map = BTreeMap::new();
        map.insert("ns1".into(), specific.clone());
        let node = Node::new(global.clone(), map, "127.0.0.1:9".parse().unwrap());
        let jid = qj::JournalIdProto {
            identifier: "ns1".into(),
        };
        node.format_journal(&qj::FormatRequestProto {
            jid: jid.clone(),
            ns_info: ns_info(),
            name_service_id: Some("ns1".into()),
            force: None,
        })
        .unwrap();
        node.new_epoch(&qj::NewEpochRequestProto {
            jid: jid.clone(),
            ns_info: ns_info(),
            epoch: 1,
            name_service_id: Some("ns1".into()),
        })
        .unwrap();
        let nested = qj::RequestInfoProto {
            journal_id: jid,
            epoch: 1,
            ipc_serial_number: 1,
            committed_tx_id: None,
            name_service_id: Some("ns1".into()),
        };
        node.start_segment(&qj::StartLogSegmentRequestProto {
            req_info: nested.clone(),
            txid: 1,
            layout_version: Some(-67),
        })
        .unwrap();
        let mut append = nested.clone();
        append.ipc_serial_number = 2;
        node.journal(&qj::JournalRequestProto {
            req_info: append,
            first_txn_id: 1,
            num_txns: 1,
            records: encode_marker(SegmentMarker::Start, 1),
            segment_txn_id: 1,
            name_service_id: None,
        })
        .unwrap();
        assert!(specific
            .join("ns1")
            .join("current")
            .join(segment::in_progress_name(1))
            .is_file());
        assert!(!global.join("ns1").exists());
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn an_rpc_after_rename_uses_the_locked_journal() {
        let edits = scratch("rpc-rename");
        let node = Node::new(
            edits.clone(),
            BTreeMap::new(),
            "127.0.0.1:9".parse().unwrap(),
        );
        let jid = qj::JournalIdProto {
            identifier: "ns1".into(),
        };
        node.format_journal(&qj::FormatRequestProto {
            jid: jid.clone(),
            ns_info: ns_info(),
            name_service_id: None,
            force: None,
        })
        .unwrap();
        node.new_epoch(&qj::NewEpochRequestProto {
            jid: jid.clone(),
            ns_info: ns_info(),
            epoch: 1,
            name_service_id: None,
        })
        .unwrap();
        let info = qj::RequestInfoProto {
            journal_id: jid,
            epoch: 1,
            ipc_serial_number: 1,
            committed_tx_id: Some(1),
            name_service_id: None,
        };
        node.start_segment(&qj::StartLogSegmentRequestProto {
            req_info: info.clone(),
            txid: 1,
            layout_version: Some(-67),
        })
        .unwrap();
        let root = edits.join("ns1");
        let aside = edits.join("ns1.aside");
        fs::rename(&root, &aside).unwrap();
        fs::create_dir_all(root.join("current")).unwrap();
        fs::write(
            root.join("current").join("VERSION"),
            b"storageType=JOURNAL_NODE\nnamespaceID=9\nclusterID=CID-other\ncTime=0\nlayoutVersion=-67\n",
        )
        .unwrap();
        let mut append = info.clone();
        append.ipc_serial_number = 2;
        node.journal(&qj::JournalRequestProto {
            req_info: append,
            first_txn_id: 1,
            num_txns: 1,
            records: encode_marker(SegmentMarker::Start, 1),
            segment_txn_id: 1,
            name_service_id: None,
        })
        .unwrap();
        let segment = aside.join("current").join(segment::in_progress_name(1));
        assert!(segment.is_file(), "the append missed the locked directory");
        assert!(fs::read(&segment).unwrap().len() > 8);
        let replacement = root.join("current");
        assert!(!replacement.join(segment::in_progress_name(1)).exists());
        assert!(!replacement.join("last-promised-epoch").exists());
        let response = node
            .manifest(&qj::GetEditLogManifestRequestProto {
                jid: info.journal_id.clone(),
                since_tx_id: 1,
                in_progress_ok: Some(true),
                name_service_id: None,
            })
            .unwrap();
        let manifest = qj::GetEditLogManifestResponseProto::decode(response.as_slice())
            .unwrap()
            .manifest;
        assert_eq!(manifest.committed_txn_id, Some(1));
        assert_eq!(manifest.logs.len(), 1);
        assert_eq!(manifest.logs[0].start_tx_id, 1);
        let _ = fs::remove_dir_all(&edits);
    }

    #[test]
    fn manifest_matches_hadoop_check_state() {
        let edits = scratch("manifest");
        let node = Node::new(
            edits.clone(),
            BTreeMap::new(),
            "127.0.0.1:9".parse().unwrap(),
        );
        let jid = qj::JournalIdProto {
            identifier: "ns1".into(),
        };
        node.format_journal(&qj::FormatRequestProto {
            jid: jid.clone(),
            ns_info: ns_info(),
            name_service_id: None,
            force: None,
        })
        .unwrap();
        let current = edits.join("ns1").join("current");
        fs::write(current.join(segment::finalized_name(101, 200)), b"later").unwrap();
        fs::write(current.join(segment::finalized_name(1, 100)), b"early").unwrap();
        fs::write(
            current.join(format!("{}.empty", segment::in_progress_name(901))),
            b"aside",
        )
        .unwrap();
        fs::write(current.join("random-file"), b"ignore").unwrap();
        let mut bytes = header_bytes(LAYOUT_VERSION);
        bytes.extend(encode_marker(SegmentMarker::Start, 201));
        fs::write(current.join(segment::in_progress_name(201)), &bytes).unwrap();

        let manifest = |since, in_progress_ok| {
            let response = node
                .manifest(&qj::GetEditLogManifestRequestProto {
                    jid: jid.clone(),
                    since_tx_id: since,
                    in_progress_ok: Some(in_progress_ok),
                    name_service_id: None,
                })
                .unwrap();
            qj::GetEditLogManifestResponseProto::decode(response.as_slice())
                .unwrap()
                .manifest
        };
        let logs = manifest(1, false);
        assert_eq!(
            logs.logs
                .iter()
                .map(|log| (log.start_tx_id, log.end_tx_id, log.is_in_progress))
                .collect::<Vec<_>>(),
            vec![(1, 100, Some(false)), (101, 200, Some(false))]
        );
        assert_eq!(logs.committed_txn_id, Some(INVALID_TXID));
        let from_middle = manifest(150, false);
        assert_eq!(from_middle.logs.len(), 1);
        assert_eq!(from_middle.logs[0].start_tx_id, 101);
        let with_open = manifest(1, true);
        assert_eq!(with_open.logs.len(), 3);
        assert_eq!(with_open.logs[2].start_tx_id, 201);
        assert_eq!(with_open.logs[2].is_in_progress, Some(true));

        fs::remove_file(current.join(segment::finalized_name(101, 200))).unwrap();
        fs::write(current.join(segment::finalized_name(301, 400)), b"gap").unwrap();
        let gapped = manifest(1, false);
        assert_eq!(
            gapped
                .logs
                .iter()
                .map(|log| (log.start_tx_id, log.end_tx_id))
                .collect::<Vec<_>>(),
            vec![(1, 100), (301, 400)]
        );

        fs::remove_file(current.join(segment::finalized_name(301, 400))).unwrap();
        fs::write(current.join(segment::finalized_name(50, 120)), b"overlap").unwrap();
        let err = node
            .manifest(&qj::GetEditLogManifestRequestProto {
                jid,
                since_tx_id: 1,
                in_progress_ok: Some(false),
                name_service_id: None,
            })
            .unwrap_err();
        let RpcError::IllegalState(message) = err else {
            panic!("expected an overlap, got {err:?}");
        };
        assert!(message.contains("overlaps"), "{message}");
        let _ = fs::remove_dir_all(&edits);
    }

    #[test]
    fn an_abandoned_in_progress_segment_stays_visible() {
        let edits = scratch("abandoned");
        let node = Node::new(
            edits.clone(),
            BTreeMap::new(),
            "127.0.0.1:9".parse().unwrap(),
        );
        let jid = qj::JournalIdProto {
            identifier: "ns1".into(),
        };
        node.format_journal(&qj::FormatRequestProto {
            jid: jid.clone(),
            ns_info: ns_info(),
            name_service_id: None,
            force: None,
        })
        .unwrap();
        node.new_epoch(&qj::NewEpochRequestProto {
            jid: jid.clone(),
            ns_info: ns_info(),
            epoch: 1,
            name_service_id: None,
        })
        .unwrap();
        let info = qj::RequestInfoProto {
            journal_id: jid.clone(),
            epoch: 1,
            ipc_serial_number: 1,
            committed_tx_id: None,
            name_service_id: None,
        };
        node.start_segment(&qj::StartLogSegmentRequestProto {
            req_info: info.clone(),
            txid: 1,
            layout_version: Some(-67),
        })
        .unwrap();
        let mut records = Vec::new();
        for txid in 1..=10 {
            records.extend(encode_marker(SegmentMarker::Start, txid));
        }
        let mut append = info.clone();
        append.ipc_serial_number = 2;
        node.journal(&qj::JournalRequestProto {
            req_info: append,
            first_txn_id: 1,
            num_txns: 10,
            records,
            segment_txn_id: 1,
            name_service_id: None,
        })
        .unwrap();
        let mut next = info.clone();
        next.ipc_serial_number = 3;
        node.start_segment(&qj::StartLogSegmentRequestProto {
            req_info: next.clone(),
            txid: 11,
            layout_version: Some(-67),
        })
        .unwrap();
        let mut written = next;
        written.ipc_serial_number = 4;
        node.journal(&qj::JournalRequestProto {
            req_info: written,
            first_txn_id: 11,
            num_txns: 1,
            records: encode_marker(SegmentMarker::Start, 11),
            segment_txn_id: 11,
            name_service_id: None,
        })
        .unwrap();
        let current = edits.join("ns1").join("current");
        let older = current.join(segment::in_progress_name(1));
        assert!(
            older.is_file(),
            "startLogSegment renamed the abandoned segment"
        );
        assert!(!current
            .join(format!("{}.stale", segment::in_progress_name(1)))
            .exists());
        assert!(current.join(segment::in_progress_name(11)).is_file());
        let fetched = node.journal_segment("ns1", 1, true, None).unwrap();
        assert!(fetched.metadata().unwrap().len() > 8);

        let manifest = |in_progress_ok| {
            let response = node
                .manifest(&qj::GetEditLogManifestRequestProto {
                    jid: jid.clone(),
                    since_tx_id: 1,
                    in_progress_ok: Some(in_progress_ok),
                    name_service_id: None,
                })
                .unwrap();
            qj::GetEditLogManifestResponseProto::decode(response.as_slice())
                .unwrap()
                .manifest
                .logs
        };
        assert!(manifest(false).is_empty());
        // Java rewrites the first in-progress end to the highest written txid
        // and appends it, so the two open segments overlap and checkState throws.
        let err = node
            .manifest(&qj::GetEditLogManifestRequestProto {
                jid: jid.clone(),
                since_tx_id: 1,
                in_progress_ok: Some(true),
                name_service_id: None,
            })
            .unwrap_err();
        let RpcError::IllegalState(message) = err else {
            panic!("expected an overlap, got {err:?}");
        };
        assert!(message.contains("overlaps"), "{message}");
        let _ = fs::remove_dir_all(&edits);
    }

    /// chip006's shape, with small txids: a stale `edits_inprogress` at 5
    /// overlaps committed txid 10, and the open segment starts at 11.
    /// The live disks are 34348 / 34546 / 34547. `JournalSet` keeps the
    /// logger; `RemoteEditLogManifest.checkState` accepts the chain that
    /// omits the stale file.
    #[test]
    fn a_stale_in_progress_overlapping_committed_txid_stays_in_the_manifest() {
        let edits = scratch("stale-overlap");
        let node = Node::new(
            edits.clone(),
            BTreeMap::new(),
            "127.0.0.1:9".parse().unwrap(),
        );
        let jid = qj::JournalIdProto {
            identifier: "ns1".into(),
        };
        node.format_journal(&qj::FormatRequestProto {
            jid: jid.clone(),
            ns_info: ns_info(),
            name_service_id: None,
            force: None,
        })
        .unwrap();
        node.new_epoch(&qj::NewEpochRequestProto {
            jid: jid.clone(),
            ns_info: ns_info(),
            epoch: 1,
            name_service_id: None,
        })
        .unwrap();
        let info = qj::RequestInfoProto {
            journal_id: jid.clone(),
            epoch: 1,
            ipc_serial_number: 1,
            committed_tx_id: None,
            name_service_id: None,
        };
        node.start_segment(&qj::StartLogSegmentRequestProto {
            req_info: info.clone(),
            txid: 1,
            layout_version: Some(-67),
        })
        .unwrap();
        let mut records = Vec::new();
        for txid in 1..=10 {
            records.extend(encode_marker(SegmentMarker::Start, txid));
        }
        let mut append = info.clone();
        append.ipc_serial_number = 2;
        append.committed_tx_id = Some(10);
        node.journal(&qj::JournalRequestProto {
            req_info: append,
            first_txn_id: 1,
            num_txns: 10,
            records,
            segment_txn_id: 1,
            name_service_id: None,
        })
        .unwrap();
        let mut finalize = info.clone();
        finalize.ipc_serial_number = 3;
        finalize.committed_tx_id = Some(10);
        node.finalize_segment(&qj::FinalizeLogSegmentRequestProto {
            req_info: finalize,
            start_tx_id: 1,
            end_tx_id: 10,
        })
        .unwrap();
        let mut next = info.clone();
        next.ipc_serial_number = 4;
        next.committed_tx_id = Some(10);
        node.start_segment(&qj::StartLogSegmentRequestProto {
            req_info: next.clone(),
            txid: 11,
            layout_version: Some(-67),
        })
        .unwrap();
        let mut written = next;
        written.ipc_serial_number = 5;
        node.journal(&qj::JournalRequestProto {
            req_info: written,
            first_txn_id: 11,
            num_txns: 1,
            records: encode_marker(SegmentMarker::Start, 11),
            segment_txn_id: 11,
            name_service_id: None,
        })
        .unwrap();
        let current = edits.join("ns1").join("current");
        let mut stale = header_bytes(LAYOUT_VERSION);
        stale.extend(encode_marker(SegmentMarker::Start, 5));
        fs::write(current.join(segment::in_progress_name(5)), &stale).unwrap();

        let response = node
            .manifest(&qj::GetEditLogManifestRequestProto {
                jid: jid.clone(),
                since_tx_id: 1,
                in_progress_ok: Some(true),
                name_service_id: None,
            })
            .unwrap();
        let manifest = qj::GetEditLogManifestResponseProto::decode(response.as_slice())
            .unwrap()
            .manifest;
        let listed = manifest
            .logs
            .iter()
            .map(|log| (log.start_tx_id, log.end_tx_id, log.is_in_progress))
            .collect::<Vec<_>>();
        assert_eq!(
            listed,
            vec![(1, 10, Some(false)), (11, 11, Some(true))],
            "stale in-progress at 5 must not drop the logger"
        );
        assert_eq!(manifest.committed_txn_id, Some(10));
        let _ = fs::remove_dir_all(&edits);
    }

    #[test]
    fn a_missing_journal_is_not_formatted_and_an_idle_one_can_be_reformatted() {
        let edits = scratch("format-idle");
        let node = Node::new(
            edits.clone(),
            BTreeMap::new(),
            "127.0.0.1:9".parse().unwrap(),
        );
        let response = node
            .is_formatted(&qj::IsFormattedRequestProto {
                jid: qj::JournalIdProto {
                    identifier: "missing".into(),
                },
                name_service_id: None,
            })
            .unwrap();
        let response = qj::IsFormattedResponseProto::decode(response.as_slice()).unwrap();
        assert!(!response.is_formatted);
        let jid = qj::JournalIdProto {
            identifier: "ns1".into(),
        };
        node.format_journal(&qj::FormatRequestProto {
            jid: jid.clone(),
            ns_info: ns_info(),
            name_service_id: None,
            force: None,
        })
        .unwrap();
        let err = node.format_journal(&qj::FormatRequestProto {
            jid,
            ns_info: ns_info(),
            name_service_id: None,
            force: Some(true),
        });
        // SIMPLE keeps Hadoop behavior: a remote force format succeeds.
        err.unwrap();
        assert!(edits.join("ns1").join("current").join("VERSION").is_file());
        let _ = fs::remove_dir_all(&edits);
    }

    #[test]
    fn force_format_clears_the_journal_that_was_resolved() {
        let root = scratch("force-ns");
        let global = root.join("global");
        let specific = root.join("ns1");
        fs::create_dir_all(&global).unwrap();
        fs::create_dir_all(&specific).unwrap();
        let mut map = BTreeMap::new();
        map.insert("ns1".into(), specific.clone());
        let node = Node::new(global.clone(), map, "127.0.0.1:9".parse().unwrap());
        let jid = qj::JournalIdProto {
            identifier: "j".into(),
        };
        node.format_journal(&qj::FormatRequestProto {
            jid: jid.clone(),
            ns_info: ns_info(),
            name_service_id: Some("ns1".into()),
            force: None,
        })
        .unwrap();
        let current = specific.join("j").join("current");
        fs::write(current.join(segment::in_progress_name(1)), b"edits-stay").unwrap();
        let journal_root = specific.join("j");
        let aside = specific.join("j.aside");
        fs::rename(&journal_root, &aside).unwrap();
        fs::create_dir_all(journal_root.join("current")).unwrap();
        fs::write(journal_root.join("current").join("MARKER"), b"replacement").unwrap();
        node.format_journal(&qj::FormatRequestProto {
            jid,
            ns_info: ns_info(),
            name_service_id: None,
            force: Some(true),
        })
        .unwrap();
        let cleared = aside.join("current");
        assert!(cleared.join("VERSION").is_file());
        assert!(!cleared.join(segment::in_progress_name(1)).exists());
        assert_eq!(
            fs::read(journal_root.join("current").join("MARKER")).unwrap(),
            b"replacement"
        );
        assert!(!global.join("j").exists());
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn a_stored_zero_commit_is_not_invalid() {
        let edits = scratch("commit-zero");
        let node = Node::new(
            edits.clone(),
            BTreeMap::new(),
            "127.0.0.1:9".parse().unwrap(),
        );
        let jid = qj::JournalIdProto {
            identifier: "ns1".into(),
        };
        node.format_journal(&qj::FormatRequestProto {
            jid: jid.clone(),
            ns_info: ns_info(),
            name_service_id: None,
            force: None,
        })
        .unwrap();
        let manifest = || {
            let response = node
                .manifest(&qj::GetEditLogManifestRequestProto {
                    jid: jid.clone(),
                    since_tx_id: 1,
                    in_progress_ok: Some(false),
                    name_service_id: None,
                })
                .unwrap();
            qj::GetEditLogManifestResponseProto::decode(response.as_slice())
                .unwrap()
                .manifest
                .committed_txn_id
        };
        assert_eq!(manifest(), Some(INVALID_TXID));
        node.discard(&qj::DiscardSegmentsRequestProto {
            jid: jid.clone(),
            start_tx_id: 1,
            name_service_id: None,
        })
        .unwrap();
        assert_eq!(manifest(), Some(0));
        assert!(edits
            .join("ns1")
            .join("current")
            .join("committed-txid")
            .is_file());
        fs::write(
            edits.join("ns1").join("current").join("edits_1-10"),
            b"unpadded",
        )
        .unwrap();
        let response = node
            .manifest(&qj::GetEditLogManifestRequestProto {
                jid,
                since_tx_id: 1,
                in_progress_ok: Some(false),
                name_service_id: None,
            })
            .unwrap();
        let logs = qj::GetEditLogManifestResponseProto::decode(response.as_slice())
            .unwrap()
            .manifest
            .logs;
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].start_tx_id, 1);
        assert_eq!(logs[0].end_tx_id, 10);
        let _ = fs::remove_dir_all(&edits);
    }

    #[test]
    fn recovery_syncs_the_paxos_directory_before_replacing_the_segment() {
        let edits = scratch("paxos-sync");
        let node = Node::new(
            edits.clone(),
            BTreeMap::new(),
            "127.0.0.1:9".parse().unwrap(),
        );
        let jid = qj::JournalIdProto {
            identifier: "jn".into(),
        };
        node.format_journal(&qj::FormatRequestProto {
            jid: jid.clone(),
            ns_info: ns_info(),
            name_service_id: None,
            force: None,
        })
        .unwrap();
        let current = edits.join("jn").join("current");
        let live = current.join(segment::in_progress_name(1));
        let mut kept = header_bytes(LAYOUT_VERSION);
        kept.extend(encode_marker(SegmentMarker::Start, 1));
        fs::write(&live, &kept).unwrap();
        let staged_name = staged_recovery_name(1, 4);
        let staged = current.join(&staged_name);
        let mut replacement = header_bytes(LAYOUT_VERSION);
        replacement.extend(encode_marker(SegmentMarker::End, 1));
        fs::write(&staged, &replacement).unwrap();
        let state = qj::SegmentStateProto {
            start_tx_id: 1,
            end_tx_id: 1,
            is_in_progress: true,
        };
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                FAIL_PAXOS_DIR_SYNC.with(|flag| flag.set(false));
            }
        }
        let _reset = Reset;
        RECOVERY_STEPS.with(|steps| steps.borrow_mut().clear());
        FAIL_PAXOS_DIR_SYNC.with(|flag| flag.set(true));
        let current_fd = File::open(&current).unwrap();
        let current_dir = crate::dirfd::borrow_dir(&current_fd, "current");
        let err = commit_recovered_segment(&current_dir, &state, 4).unwrap_err();
        let RpcError::Io(message) = err else {
            panic!("expected the directory sync to fail, got {err:?}");
        };
        assert!(message.contains("paxos directory sync failed"), "{message}");
        let steps = RECOVERY_STEPS.with(|steps| steps.borrow().clone());
        assert_eq!(steps, ["sync-paxos-dir"]);
        let published = current.join("paxos").join("1");
        let ignored = current.join("paxos").join("1.tmp");
        assert!(
            ignored.is_file(),
            "the decision was not left under a name prepareRecovery ignores"
        );
        assert!(
            !published.exists(),
            "the decision was published before the directory sync"
        );
        assert!(load_paxos(&current_dir, 1).unwrap().is_none());
        // Cleanup of the published name would fail: nothing was published,
        // so a failed remove cannot be what keeps the old segment.
        let cleanup = fs::remove_file(&published).unwrap_err();
        assert_eq!(cleanup.kind(), std::io::ErrorKind::NotFound, "{cleanup}");
        assert_eq!(fs::read(&live).unwrap(), kept);
        assert_eq!(fs::read(&staged).unwrap(), replacement);

        FAIL_PAXOS_DIR_SYNC.with(|flag| flag.set(false));
        RECOVERY_STEPS.with(|steps| steps.borrow_mut().clear());
        let response = node
            .prepare_recovery(&qj::PrepareRecoveryRequestProto {
                req_info: qj::RequestInfoProto {
                    journal_id: jid,
                    epoch: 4,
                    ipc_serial_number: 1,
                    committed_tx_id: None,
                    name_service_id: None,
                },
                segment_tx_id: 1,
            })
            .unwrap();
        let response = qj::PrepareRecoveryResponseProto::decode(response.as_slice()).unwrap();
        assert!(response.accepted_in_epoch.is_none());
        let steps = RECOVERY_STEPS.with(|steps| steps.borrow().clone());
        assert!(
            !steps.contains(&"rename-segment"),
            "prepareRecovery replaced the segment after a failed sync: {steps:?}"
        );
        assert_eq!(fs::read(&live).unwrap(), kept);
        assert_eq!(fs::read(&staged).unwrap(), replacement);
        let _ = fs::remove_dir_all(&edits);
    }

    #[test]
    fn paxos_file_is_length_delimited_and_ignores_a_suffix() {
        let dir = scratch("paxos");
        let state = qj::SegmentStateProto {
            start_tx_id: 1,
            end_tx_id: 3,
            is_in_progress: true,
        };
        let dir_fd = File::open(&dir).unwrap();
        let held = crate::dirfd::borrow_dir(&dir_fd, "current");
        persist_paxos(&held, &state, 2).unwrap();
        let path = dir.join("paxos").join("1");
        let bytes = fs::read(&path).unwrap();
        let bare = qj::PersistedRecoveryPaxosData {
            segment_state: state,
            accepted_in_epoch: 2,
        }
        .encode_to_vec();
        assert_ne!(bytes, bare);
        assert!(bytes.windows(1).any(|window| window == b"\n"));
        let loaded = load_paxos(&held, 1).unwrap().unwrap();
        assert_eq!(loaded.accepted_in_epoch, 2);
        assert_eq!(loaded.segment_state.end_tx_id, 3);
        let mut with_suffix = bytes.clone();
        with_suffix.extend(b"more diagnostic text\n");
        fs::write(&path, &with_suffix).unwrap();
        assert_eq!(load_paxos(&held, 1).unwrap().unwrap().accepted_in_epoch, 2);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn recovery_keeps_the_local_segment_until_paxos_is_recorded() {
        let dir = scratch("recover");
        fs::create_dir_all(&dir).unwrap();
        let original = dir.join(segment::in_progress_name(1));
        let mut bytes = header_bytes(LAYOUT_VERSION);
        bytes.extend(encode_marker(SegmentMarker::Start, 1));
        fs::write(&original, &bytes).unwrap();
        let staged = dir.join(staged_recovery_name(1, 4));
        fs::write(&staged, &bytes).unwrap();
        assert_eq!(fs::read(&original).unwrap(), bytes);
        let state = qj::SegmentStateProto {
            start_tx_id: 1,
            end_tx_id: 1,
            is_in_progress: true,
        };
        let dir_fd = File::open(&dir).unwrap();
        let held = crate::dirfd::borrow_dir(&dir_fd, "current");
        persist_paxos(&held, &state, 4).unwrap();
        assert_eq!(
            fs::read(&original).unwrap(),
            bytes,
            "rename ran before paxos"
        );
        assert!(staged.is_file());
        complete_half_done(
            &held,
            &qj::PersistedRecoveryPaxosData {
                segment_state: state,
                accepted_in_epoch: 4,
            },
        )
        .unwrap();
        assert!(!staged.exists());
        assert_eq!(fs::read(&original).unwrap(), bytes);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn discard_inside_a_segment_removes_nothing() {
        let dir = scratch("discard");
        fs::create_dir_all(&dir).unwrap();
        let early = dir.join(segment::finalized_name(1, 100));
        let later = dir.join(segment::finalized_name(101, 200));
        fs::write(&early, b"early").unwrap();
        fs::write(&later, b"later").unwrap();
        let dir_fd = File::open(&dir).unwrap();
        let held = crate::dirfd::borrow_dir(&dir_fd, "current");
        let err = discard_files(&held, 50).unwrap_err();
        assert!(err.to_string().contains("inside"), "{err}");
        assert_eq!(fs::read(&early).unwrap(), b"early");
        assert_eq!(fs::read(&later).unwrap(), b"later");
        assert!(!dir
            .join(format!(
                "{}.trash",
                later.file_name().unwrap().to_str().unwrap()
            ))
            .exists());
        discard_files(&held, 101).unwrap();
        assert!(early.is_file());
        assert!(!later.is_file());
        let trashed = dir.join(format!("{}.trash", segment::finalized_name(101, 200)));
        assert_eq!(fs::read(&trashed).unwrap(), b"later");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn http_get_rejects_a_different_namespace() {
        let root = scratch("http-ns");
        let node = Node::new(
            root.clone(),
            BTreeMap::new(),
            "127.0.0.1:9".parse().unwrap(),
        );
        node.format_journal(&qj::FormatRequestProto {
            jid: qj::JournalIdProto {
                identifier: "ns1".into(),
            },
            ns_info: ns_info(),
            name_service_id: None,
            force: None,
        })
        .unwrap();
        let current = root.join("ns1").join("current");
        let mut bytes = header_bytes(LAYOUT_VERSION);
        bytes.extend(encode_marker(SegmentMarker::Start, 1));
        fs::write(current.join(segment::in_progress_name(1)), &bytes).unwrap();
        let wrong = node.journal_segment("ns1", 1, true, Some("-67:9:0:CID-other"));
        assert!(matches!(wrong, Err(SegmentLookup::Forbidden)));
        let right = node
            .journal_segment("ns1", 1, true, Some("-67:7:0:CID-test"))
            .unwrap();
        assert!(right.metadata().unwrap().is_file());
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn journaled_edits_see_a_segment_recovered_past_the_cached_highest() {
        let root = scratch("highest");
        let journal = Journal::open(
            &root,
            "ns1",
            &crate::JournalFormat::hadoop_3_5(7, "CID-test"),
        )
        .unwrap();
        journal.new_epoch(Epoch::new(1), "ns1").unwrap();
        journal.start_segment(Epoch::new(1), 1).unwrap();
        journal
            .journal(Epoch::new(1), 1, 1, &encode_marker(SegmentMarker::Start, 1))
            .unwrap();
        journal.finalize_segment(Epoch::new(1), 1, 1).unwrap();
        assert_eq!(journal.highest_txid(), 1);
        let mut extra = header_bytes(LAYOUT_VERSION);
        extra.extend(encode_marker(SegmentMarker::Start, 2));
        fs::write(
            journal.current_dir().join(segment::in_progress_name(2)),
            &extra,
        )
        .unwrap();
        let node = Node::new(
            root.clone(),
            BTreeMap::new(),
            "127.0.0.1:9".parse().unwrap(),
        );
        node.remember(vec![journal]);
        let missed = node
            .journaled_edits(&qj::GetJournaledEditsRequestProto {
                jid: qj::JournalIdProto {
                    identifier: "ns1".into(),
                },
                since_tx_id: 2,
                max_txns: 10,
                name_service_id: None,
            })
            .unwrap_err();
        let shown = format!("{missed:?}");
        assert!(
            shown.contains("cache"),
            "a txid this process did not write is a cache miss, got {shown}"
        );
        let response = node
            .journaled_edits(&qj::GetJournaledEditsRequestProto {
                jid: qj::JournalIdProto {
                    identifier: "ns1".into(),
                },
                since_tx_id: 1,
                max_txns: 10,
                name_service_id: None,
            })
            .unwrap();
        let parsed = qj::GetJournaledEditsResponseProto::decode(response.as_slice()).unwrap();
        assert!(parsed.txn_count >= 1);
        let _ = fs::remove_dir_all(&root);
    }

    /// Round-8 critical finding: two directories bound to one journal id.
    /// `JournalNode.getOrCreateJournal` (`JournalNode.java` 98-109) reserves
    /// the id on first access, including an unformatted journal.
    #[test]
    fn two_directories_cannot_bind_one_journal_id() {
        let root = scratch("two-bind");
        let dir_a = root.join("a");
        let dir_b = root.join("b");
        fs::create_dir_all(&dir_a).unwrap();
        fs::create_dir_all(&dir_b).unwrap();
        let mut map = BTreeMap::new();
        map.insert("a".into(), dir_a.clone());
        map.insert("b".into(), dir_b.clone());
        let node = std::sync::Arc::new(Node::new(
            dir_a.clone(),
            map,
            "127.0.0.1:9".parse().unwrap(),
        ));
        let formatted = node
            .is_formatted(&qj::IsFormattedRequestProto {
                jid: qj::JournalIdProto {
                    identifier: "shared".into(),
                },
                name_service_id: Some("a".into()),
            })
            .unwrap();
        let formatted = qj::IsFormattedResponseProto::decode(formatted.as_slice()).unwrap();
        assert!(!formatted.is_formatted);
        node.format_journal(&qj::FormatRequestProto {
            jid: qj::JournalIdProto {
                identifier: "shared".into(),
            },
            ns_info: ns_info(),
            name_service_id: Some("b".into()),
            force: None,
        })
        .unwrap();
        let version_a = dir_a.join("shared").join("current").join("VERSION");
        let version_b = dir_b.join("shared").join("current").join("VERSION");
        assert!(
            version_a.is_file(),
            "isFormatted did not reserve nameservice a"
        );
        assert!(
            !version_b.is_file(),
            "a second nameservice formatted the same journal id"
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn concurrent_first_formats_bind_one_directory() {
        let root = scratch("two-race");
        let dir_a = root.join("a");
        let dir_b = root.join("b");
        fs::create_dir_all(&dir_a).unwrap();
        fs::create_dir_all(&dir_b).unwrap();
        let mut map = BTreeMap::new();
        map.insert("a".into(), dir_a.clone());
        map.insert("b".into(), dir_b.clone());
        let node = std::sync::Arc::new(Node::new(
            dir_a.clone(),
            map,
            "127.0.0.1:9".parse().unwrap(),
        ));
        let gate = std::sync::Arc::new(std::sync::Barrier::new(2));
        SLOW_FIRST_FORMAT.store(true, std::sync::atomic::Ordering::SeqCst);
        let spawn =
            |node: std::sync::Arc<Node>, ns: String, gate: std::sync::Arc<std::sync::Barrier>| {
                std::thread::spawn(move || {
                    gate.wait();
                    node.format_journal(&qj::FormatRequestProto {
                        jid: qj::JournalIdProto {
                            identifier: "race".into(),
                        },
                        ns_info: ns_info(),
                        name_service_id: Some(ns),
                        force: None,
                    })
                })
            };
        let left = spawn(
            std::sync::Arc::clone(&node),
            "a".into(),
            std::sync::Arc::clone(&gate),
        );
        let right = spawn(node, "b".into(), gate);
        let left = left.join().unwrap();
        let right = right.join().unwrap();
        SLOW_FIRST_FORMAT.store(false, std::sync::atomic::Ordering::SeqCst);
        let race_a = dir_a.join("race").join("current").join("VERSION").is_file();
        let race_b = dir_b.join("race").join("current").join("VERSION").is_file();
        assert!(
            race_a ^ race_b,
            "concurrent first formats bound both directories (a={race_a} b={race_b}) left={left:?} right={right:?}"
        );
        let successes = [&left, &right]
            .iter()
            .filter(|result| result.is_ok())
            .count();
        assert_eq!(successes, 1, "left={left:?} right={right:?}");
        let _ = fs::remove_dir_all(&root);
    }

    /// Round-8 critical finding: restarting an accepted one-edit segment
    /// must delete the Paxos decision before truncating the header.
    /// `Journal.startLogSegment` (`Journal.java` 614-620).
    #[test]
    fn accepted_one_edit_restart_deletes_the_decision_before_truncating() {
        let edits = scratch("paxos-before-trunc");
        let node = Node::new(
            edits.clone(),
            BTreeMap::new(),
            "127.0.0.1:9".parse().unwrap(),
        );
        let jid = qj::JournalIdProto {
            identifier: "jn".into(),
        };
        node.format_journal(&qj::FormatRequestProto {
            jid: jid.clone(),
            ns_info: ns_info(),
            name_service_id: None,
            force: None,
        })
        .unwrap();
        node.new_epoch(&qj::NewEpochRequestProto {
            jid: jid.clone(),
            ns_info: ns_info(),
            epoch: 1,
            name_service_id: None,
        })
        .unwrap();
        let info = |serial| qj::RequestInfoProto {
            journal_id: jid.clone(),
            epoch: 1,
            ipc_serial_number: serial,
            committed_tx_id: None,
            name_service_id: None,
        };
        node.start_segment(&qj::StartLogSegmentRequestProto {
            req_info: info(1),
            txid: 1,
            layout_version: Some(-67),
        })
        .unwrap();
        node.journal(&qj::JournalRequestProto {
            req_info: info(2),
            first_txn_id: 1,
            num_txns: 1,
            records: encode_marker(SegmentMarker::Start, 1),
            segment_txn_id: 1,
            name_service_id: None,
        })
        .unwrap();
        let state = qj::SegmentStateProto {
            start_tx_id: 1,
            end_tx_id: 1,
            is_in_progress: true,
        };
        node.accept_recovery(&qj::AcceptRecoveryRequestProto {
            req_info: info(3),
            state_to_accept: state,
            from_url: "http://127.0.0.1:9/unused".into(),
        })
        .unwrap();
        let decision = edits.join("jn").join("current").join("paxos").join("1");
        assert!(
            decision.is_file(),
            "acceptRecovery did not record the decision"
        );
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                segment::arm_header_sync_fault(false);
            }
        }
        let _reset = Reset;
        segment::arm_header_sync_fault(true);
        let err = node
            .start_segment(&qj::StartLogSegmentRequestProto {
                req_info: info(4),
                txid: 1,
                layout_version: Some(-67),
            })
            .unwrap_err();
        assert!(
            err.message().contains("injected fault after header sync"),
            "{err:?}"
        );
        assert!(
            !decision.exists(),
            "the Paxos decision was still on disk after the replacement header was synced"
        );
        let _ = fs::remove_dir_all(&edits);
    }

    /// Round-8 critical finding: recovery must not unlink the live segment
    /// before its replacement is durable. `FileUtil.replaceFile`
    /// (`FileUtil.java` 1567-1586) is one rename.
    #[test]
    fn recovery_does_not_unlink_the_live_segment_before_replace() {
        let dir = scratch("replace-live");
        fs::create_dir_all(&dir).unwrap();
        let live = dir.join(segment::in_progress_name(1));
        let mut original = header_bytes(LAYOUT_VERSION);
        original.extend(encode_marker(SegmentMarker::Start, 1));
        fs::write(&live, &original).unwrap();
        let staged_name = staged_recovery_name(1, 4);
        let staged = dir.join(&staged_name);
        let mut replacement = header_bytes(LAYOUT_VERSION);
        replacement.extend(encode_marker(SegmentMarker::End, 1));
        fs::write(&staged, &replacement).unwrap();
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                FAIL_BEFORE_REPLACE.with(|flag| flag.set(false));
            }
        }
        let _reset = Reset;
        FAIL_BEFORE_REPLACE.with(|flag| flag.set(true));
        let dir_fd = File::open(&dir).unwrap();
        let held = crate::dirfd::borrow_dir(&dir_fd, "current");
        let err = complete_half_done(
            &held,
            &qj::PersistedRecoveryPaxosData {
                segment_state: qj::SegmentStateProto {
                    start_tx_id: 1,
                    end_tx_id: 1,
                    is_in_progress: true,
                },
                accepted_in_epoch: 4,
            },
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("injected fault before replaceFile"),
            "{err}"
        );
        assert_eq!(
            fs::read(&live).unwrap(),
            original,
            "the live segment was unlinked before the staged file was renamed into place"
        );
        assert_eq!(fs::read(&staged).unwrap(), replacement);
        let _ = fs::remove_dir_all(&dir);
    }

    /// `TestQJMWithFaults.testRandomized`: faults at
    /// `JournalFaultInjector.beforePersistPaxosData` and
    /// `afterPersistPaxosData` (`Journal.java` 975-977). A failed attempt is
    /// retried. The segment that remains covers every transaction the
    /// successful attempt accepted, and a Paxos decision never outlives the
    /// bytes it names.
    #[test]
    fn randomized_recovery_faults_match_the_java_injector() {
        const ITERATIONS: u64 = 300;
        let root = scratch("qjm-faults");
        let mut rng = 0x3510_f365_u64;
        let mut next = || {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            rng
        };
        for iteration in 0..ITERATIONS {
            let local_end = 1 + next() % 4;
            let proposal_end = 1 + next() % 4;
            let fault = next() % 3;
            let reject = proposal_end < local_end && next() % 2 == 0;
            let edits = root.join(format!("n{iteration}"));
            fs::create_dir_all(&edits).unwrap();
            let node = Node::new(
                edits.clone(),
                BTreeMap::new(),
                "127.0.0.1:9".parse().unwrap(),
            );
            let jid = qj::JournalIdProto {
                identifier: "jn".into(),
            };
            node.format_journal(&qj::FormatRequestProto {
                jid: jid.clone(),
                ns_info: ns_info(),
                name_service_id: None,
                force: None,
            })
            .unwrap_or_else(|err| panic!("iter {iteration} format: {err:?}"));
            node.new_epoch(&qj::NewEpochRequestProto {
                jid: jid.clone(),
                ns_info: ns_info(),
                epoch: 1,
                name_service_id: None,
            })
            .unwrap_or_else(|err| panic!("iter {iteration} epoch: {err:?}"));
            let mut serial = 1u64;
            let info = |serial| qj::RequestInfoProto {
                journal_id: jid.clone(),
                epoch: 1,
                ipc_serial_number: serial,
                committed_tx_id: None,
                name_service_id: None,
            };
            node.start_segment(&qj::StartLogSegmentRequestProto {
                req_info: info(serial),
                txid: 1,
                layout_version: Some(LAYOUT_VERSION),
            })
            .unwrap_or_else(|err| panic!("iter {iteration} start: {err:?}"));
            serial += 1;
            let mut records = Vec::new();
            for txid in 1..=local_end {
                records.extend(encode_marker(SegmentMarker::Start, txid));
            }
            node.journal(&qj::JournalRequestProto {
                req_info: info(serial),
                first_txn_id: 1,
                num_txns: u32::try_from(local_end).unwrap(),
                records,
                segment_txn_id: 1,
                name_service_id: None,
            })
            .unwrap_or_else(|err| panic!("iter {iteration} journal: {err:?}"));
            serial += 1;
            if reject {
                let mut committed = info(serial);
                committed.committed_tx_id = Some(local_end);
                node.heartbeat(&qj::HeartbeatRequestProto {
                    req_info: committed,
                })
                .unwrap_or_else(|err| panic!("iter {iteration} heartbeat: {err:?}"));
                serial += 1;
            }
            let current = edits.join("jn").join("current");
            let live = current.join(segment::in_progress_name(1));
            let original = fs::read(&live).unwrap();
            let proposal = segment_bytes(proposal_end);
            let url = if proposal_end == local_end {
                "http://127.0.0.1:9/unused".to_string()
            } else {
                serve_segment(proposal.clone(), if fault == 1 { 2 } else { 1 })
            };
            let state = qj::SegmentStateProto {
                start_tx_id: 1,
                end_tx_id: proposal_end,
                is_in_progress: true,
            };
            struct Clear;
            impl Drop for Clear {
                fn drop(&mut self) {
                    arm_recovery_fault(None);
                }
            }
            let _clear = Clear;
            if !reject {
                let point = match fault {
                    1 => Some("before-persist-paxos"),
                    2 => Some("after-persist-paxos"),
                    _ => None,
                };
                arm_recovery_fault(point);
            }
            let first = node.accept_recovery(&qj::AcceptRecoveryRequestProto {
                req_info: info(serial),
                state_to_accept: state,
                from_url: url.clone(),
            });
            serial += 1;
            arm_recovery_fault(None);
            if reject {
                let err = first.expect_err("a shorter committed segment must be refused");
                assert!(
                    matches!(err, RpcError::Assertion(_)),
                    "iter {iteration} expected Assertion, got {err:?}"
                );
                assert_eq!(fs::read(&live).unwrap(), original, "iter {iteration}");
                assert!(
                    !current.join("paxos").join("1").exists(),
                    "iter {iteration}"
                );
                continue;
            }
            match fault {
                0 => {
                    first.unwrap_or_else(|err| panic!("iter {iteration} accept: {err:?}"));
                }
                1 => {
                    let err = first.expect_err("before-persist fault");
                    assert!(
                        err.message().contains("before-persist-paxos"),
                        "iter {iteration} {err:?}"
                    );
                    assert_eq!(fs::read(&live).unwrap(), original, "iter {iteration}");
                    assert!(
                        !current.join("paxos").join("1").exists(),
                        "iter {iteration}"
                    );
                    node.accept_recovery(&qj::AcceptRecoveryRequestProto {
                        req_info: info(serial),
                        state_to_accept: qj::SegmentStateProto {
                            start_tx_id: 1,
                            end_tx_id: proposal_end,
                            is_in_progress: true,
                        },
                        from_url: url,
                    })
                    .unwrap_or_else(|err| panic!("iter {iteration} retry: {err:?}"));
                }
                2 => {
                    let err = first.expect_err("after-persist fault");
                    assert!(
                        err.message().contains("after-persist-paxos"),
                        "iter {iteration} {err:?}"
                    );
                    assert!(
                        current.join("paxos").join("1").is_file(),
                        "iter {iteration}"
                    );
                    if proposal_end != local_end {
                        assert_eq!(fs::read(&live).unwrap(), original, "iter {iteration}");
                    }
                    node.prepare_recovery(&qj::PrepareRecoveryRequestProto {
                        req_info: info(serial),
                        segment_tx_id: 1,
                    })
                    .unwrap_or_else(|err| panic!("iter {iteration} roll forward: {err:?}"));
                }
                _ => unreachable!(),
            }
            let scan = segment::scan_segment(&live, true)
                .unwrap_or_else(|err| panic!("iter {iteration} scan: {err}"));
            assert_eq!(scan.last_txid, Some(proposal_end), "iter {iteration}");
            let dir_fd = File::open(&current).unwrap();
            let held = crate::dirfd::borrow_dir(&dir_fd, "current");
            let decision = load_paxos(&held, 1).unwrap().expect("decision");
            assert_eq!(
                decision.segment_state.end_tx_id, proposal_end,
                "iter {iteration}"
            );
            let highest = node
                .get_or_open("jn", None)
                .unwrap()
                .lock()
                .unwrap()
                .journal
                .highest_txid();
            assert_eq!(highest, proposal_end, "iter {iteration} highest");
            assert!(
                live.is_file(),
                "iter {iteration} canonical segment name is missing"
            );
        }
        let _ = fs::remove_dir_all(&root);
    }

    fn segment_bytes(end: u64) -> Vec<u8> {
        let mut bytes = header_bytes(LAYOUT_VERSION);
        for txid in 1..=end {
            bytes.extend(encode_marker(SegmentMarker::Start, txid));
        }
        bytes
    }

    fn serve_segment(body: Vec<u8>, accepts: usize) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for _ in 0..accepts {
                let Ok((mut sock, _)) = listener.accept() else {
                    break;
                };
                let mut buf = [0u8; 2048];
                let _ = std::io::Read::read(&mut sock, &mut buf);
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = std::io::Write::write_all(&mut sock, header.as_bytes());
                let _ = std::io::Write::write_all(&mut sock, &body);
            }
        });
        format!("http://127.0.0.1:{port}/getJournal")
    }
}
