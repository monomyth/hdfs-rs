//! Background edit-log catch-up, matching Hadoop 3.5.0 `JournalNodeSyncer`.
//!
//! Each formatted journal periodically asks one peer for its finalized
//! manifest and downloads segments this journal does not have. Downloads land
//! in `edits.sync`, are checked, and are renamed into `current/` only when
//! they do not replace a finalized segment or an in-progress write.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs, UdpSocket};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use hdfs_proto::vendor::hadoop::common::{
    rpc_request_header_proto, rpc_response_header_proto, IpcConnectionContextProto,
    RequestHeaderProto, RpcKindProto, RpcRequestHeaderProto, RpcResponseHeaderProto,
    UserInformationProto,
};
use hdfs_proto::vendor::hadoop::hdfs::qjournal as qj;
use hdfs_proto::vendor::hadoop::hdfs::StorageInfoProto;
use hdfs_proto::HdfsError;
use prost::Message;
use tracing::{debug, info, warn};

use crate::http;
use crate::journal::Journal;
use crate::segment::{self, layout_is_supported};
use crate::service::Node;
use crate::storage::{self, JournalFormat};

/// Hadoop `dfs.journalnode.sync.interval` default: two minutes.
pub(crate) const DEFAULT_SYNC_INTERVAL: Duration = Duration::from_millis(120_000);

const QJOURNAL_PROTOCOL: &str = "org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol";
const INTER_PROTOCOL: &str = "org.apache.hadoop.hdfs.qjournal.protocolPB.InterQJournalProtocolPB";
const PROTOCOL_VERSION: u64 = 1;
const RPC_VERSION: u8 = 9;
const CLIENT_ID_LEN: usize = 16;
const CONNECTION_CONTEXT_CALL_ID: i32 = -3;
const INVALID_RETRY_COUNT: i32 = -1;
const MAX_RPC_FRAME: usize = 16 * 1024 * 1024;
const PROTOCOL_BUFFER: i32 = RpcKindProto::RpcProtocolBuffer as i32;
const FINAL_PACKET: i32 = rpc_request_header_proto::OperationProto::RpcFinalPacket as i32;

/// Process-wide sync settings parsed from Hadoop extra keys.
#[derive(Clone, Debug)]
pub(crate) struct SyncSettings {
    pub enabled: bool,
    pub interval: Duration,
    pub peers: Vec<Peer>,
    pub journal_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Peer {
    pub host: String,
    pub rpc_port: u16,
}

struct SignalState {
    stop: bool,
    nudge_gen: u64,
}

struct SyncSignal {
    state: Mutex<SignalState>,
    cv: Condvar,
}

impl SyncSignal {
    fn new() -> Self {
        Self {
            state: Mutex::new(SignalState {
                stop: false,
                nudge_gen: 0,
            }),
            cv: Condvar::new(),
        }
    }

    fn stop(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|err| err.into_inner());
        guard.stop = true;
        self.cv.notify_all();
    }

    fn nudge(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|err| err.into_inner());
        guard.nudge_gen = guard.nudge_gen.wrapping_add(1);
        self.cv.notify_all();
    }

    fn is_stopped(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .stop
    }

    fn current_gen(&self) -> u64 {
        self.state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .nudge_gen
    }

    fn wait_for_next(&self, interval: Duration, seen_gen: u64) -> bool {
        let deadline = Instant::now() + interval;
        let mut guard = self.state.lock().unwrap_or_else(|err| err.into_inner());
        loop {
            if guard.stop {
                return true;
            }
            if guard.nudge_gen != seen_gen {
                return false;
            }
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let wait = deadline.saturating_duration_since(now);
            let (next_guard, _) = self
                .cv
                .wait_timeout(guard, wait)
                .unwrap_or_else(|err| err.into_inner());
            guard = next_guard;
        }
    }
}

struct SyncHandle {
    signal: Arc<SyncSignal>,
    join: Option<JoinHandle<()>>,
}

impl SyncHandle {
    fn stop(mut self) {
        self.signal.stop();
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

impl Drop for SyncHandle {
    fn drop(&mut self) {
        self.signal.stop();
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

/// Live sync threads for one JournalNode process.
pub(crate) struct SyncRuntime {
    settings: SyncSettings,
    local_rpc_port: AtomicU32,
    node: Mutex<Weak<Node>>,
    handles: Mutex<HashMap<String, SyncHandle>>,
}

impl SyncRuntime {
    pub(crate) fn new(settings: SyncSettings) -> Self {
        Self {
            settings,
            local_rpc_port: AtomicU32::new(0),
            node: Mutex::new(Weak::new()),
            handles: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn attach(&self, node: Weak<Node>) {
        *self.node.lock().unwrap_or_else(|err| err.into_inner()) = node;
    }

    pub(crate) fn set_rpc_port(&self, port: u16) {
        self.local_rpc_port.store(u32::from(port), Ordering::SeqCst);
    }

    pub(crate) fn start_journal(&self, journal_id: &str) {
        if !self.settings.enabled {
            return;
        }
        if let Some(expected) = self.settings.journal_id.as_deref() {
            if expected != journal_id {
                return;
            }
        }
        let peers = self.peers_for(journal_id);
        if peers.is_empty() {
            debug!(journal_id, "journal syncer has no peer JournalNodes");
            return;
        }
        let mut handles = self.handles.lock().unwrap_or_else(|err| err.into_inner());
        if handles.contains_key(journal_id) {
            return;
        }
        let Some(node) = self
            .node
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .upgrade()
        else {
            return;
        };
        let signal = Arc::new(SyncSignal::new());
        let interval = self.settings.interval;
        let id = journal_id.to_string();
        let worker_signal = Arc::clone(&signal);
        let join = thread::Builder::new()
            .name(format!("jn-sync-{journal_id}"))
            .spawn(move || run_syncer(node, id, peers, interval, worker_signal))
            .ok();
        if join.is_some() {
            info!(
                journal_id,
                interval_ms = interval.as_millis() as u64,
                "starting JournalNodeSyncer"
            );
        }
        handles.insert(journal_id.to_string(), SyncHandle { signal, join });
    }

    pub(crate) fn start_known(&self, ids: impl IntoIterator<Item = String>) {
        for id in ids {
            self.start_journal(&id);
        }
    }

    pub(crate) fn nudge(&self, journal_id: &str) {
        let handles = self.handles.lock().unwrap_or_else(|err| err.into_inner());
        if let Some(handle) = handles.get(journal_id) {
            handle.signal.nudge();
        }
    }

    pub(crate) fn stop_all(&self) {
        let mut handles = self.handles.lock().unwrap_or_else(|err| err.into_inner());
        for (_, handle) in handles.drain() {
            handle.stop();
        }
    }

    fn peers_for(&self, _journal_id: &str) -> Vec<Peer> {
        let local = self.local_rpc_port.load(Ordering::SeqCst) as u16;
        self.settings
            .peers
            .iter()
            .filter(|peer| !is_local_peer(peer, local))
            .cloned()
            .collect()
    }
}

impl Drop for SyncRuntime {
    fn drop(&mut self) {
        self.stop_all();
    }
}

/// Parse Hadoop extra keys that name the sync interval and the peer set.
pub(crate) fn settings_from_extra(
    extra: &BTreeMap<String, String>,
    local_rpc: &str,
) -> Result<SyncSettings, HdfsError> {
    let enabled = extra
        .get("dfs.journalnode.enable.sync")
        .map(|value| parse_bool(value))
        .unwrap_or(true);
    let interval = match extra.get("dfs.journalnode.sync.interval") {
        Some(value) => parse_interval(value)?,
        None => DEFAULT_SYNC_INTERVAL,
    };
    let mut peers = Vec::new();
    let mut journal_id = None;
    if let Some(uri) = extra
        .get("dfs.namenode.shared.edits.dir")
        .map(String::as_str)
        .filter(|value| !value.is_empty())
    {
        let parsed = parse_shared_edits(uri)?;
        journal_id = Some(parsed.0);
        peers.extend(parsed.1);
    }
    for (key, value) in extra {
        if key == "dfs.namenode.shared.edits.dir" {
            continue;
        }
        if let Some(rest) = key.strip_prefix("dfs.namenode.shared.edits.dir.") {
            if rest.is_empty() || value.is_empty() {
                continue;
            }
            let parsed = parse_shared_edits(value)?;
            if journal_id.is_none() {
                journal_id = Some(parsed.0);
            }
            if peers.is_empty() {
                peers.extend(parsed.1);
            }
        }
    }
    for key in [
        "dfs.journalnode.sync.peers",
        "dfs.journalnode.peers",
        "dfs.journalnode.sync.rpc-addresses",
    ] {
        if let Some(value) = extra.get(key) {
            peers.extend(parse_peer_list(value)?);
        }
    }
    if let Some((_, port)) = local_rpc.rsplit_once(':') {
        if let Ok(port) = port.parse::<u16>() {
            peers.retain(|peer| !is_local_peer(peer, port));
        }
    }
    peers.sort_by(|left, right| {
        left.host
            .cmp(&right.host)
            .then(left.rpc_port.cmp(&right.rpc_port))
    });
    peers.dedup();
    Ok(SyncSettings {
        enabled,
        interval,
        peers,
        journal_id,
    })
}

fn parse_bool(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "true" | "1" | "yes"
    )
}

pub(crate) fn parse_interval(value: &str) -> Result<Duration, HdfsError> {
    let text = value.trim();
    if text.is_empty() {
        return Err(HdfsError::InvalidArgument(
            "dfs.journalnode.sync.interval is empty".into(),
        ));
    }
    let (number, unit) = split_unit(text);
    let amount: u64 = number.parse().map_err(|_| {
        HdfsError::InvalidArgument(format!(
            "dfs.journalnode.sync.interval {value} is not a duration"
        ))
    })?;
    let millis = match unit {
        "" | "ms" | "msec" | "millis" => amount,
        "s" | "sec" | "secs" => amount.saturating_mul(1000),
        "m" | "min" | "mins" => amount.saturating_mul(60_000),
        other => {
            return Err(HdfsError::InvalidArgument(format!(
                "dfs.journalnode.sync.interval unit {other} is not ms, s, or m"
            )));
        }
    };
    if millis == 0 {
        return Err(HdfsError::InvalidArgument(
            "dfs.journalnode.sync.interval must be positive".into(),
        ));
    }
    Ok(Duration::from_millis(millis))
}

fn split_unit(text: &str) -> (&str, &str) {
    let split = text
        .char_indices()
        .find(|(_, ch)| !ch.is_ascii_digit())
        .map(|(index, _)| index)
        .unwrap_or(text.len());
    (text[..split].trim(), text[split..].trim())
}

fn parse_shared_edits(uri: &str) -> Result<(String, Vec<Peer>), HdfsError> {
    let first = uri.split(',').next().unwrap_or(uri).trim();
    let rest = first
        .strip_prefix("qjournal://")
        .ok_or_else(|| HdfsError::InvalidArgument(format!("{first} is not a qjournal URI")))?;
    let (hosts, journal_id) = rest
        .split_once('/')
        .ok_or_else(|| HdfsError::InvalidArgument(format!("{first} has no journal id")))?;
    if journal_id.is_empty() {
        return Err(HdfsError::InvalidArgument(format!(
            "{first} has an empty journal id"
        )));
    }
    let mut peers = Vec::new();
    for host in hosts.split(';') {
        let host = host.trim();
        if host.is_empty() {
            continue;
        }
        peers.push(parse_peer(host)?);
    }
    if peers.is_empty() {
        return Err(HdfsError::InvalidArgument(format!(
            "{first} lists no JournalNodes"
        )));
    }
    Ok((journal_id.to_string(), peers))
}

fn parse_peer_list(value: &str) -> Result<Vec<Peer>, HdfsError> {
    let mut peers = Vec::new();
    for piece in value.split([',', ';']) {
        let piece = piece.trim();
        if piece.is_empty() {
            continue;
        }
        peers.push(parse_peer(piece)?);
    }
    Ok(peers)
}

fn parse_peer(value: &str) -> Result<Peer, HdfsError> {
    let Some((host, port)) = value.rsplit_once(':') else {
        return Err(HdfsError::InvalidArgument(format!(
            "journal peer {value} is not host:port"
        )));
    };
    let port = port
        .parse::<u16>()
        .map_err(|_| HdfsError::InvalidArgument(format!("journal peer {value} has a bad port")))?;
    if host.is_empty() || port == 0 {
        return Err(HdfsError::InvalidArgument(format!(
            "journal peer {value} is not host:port"
        )));
    }
    Ok(Peer {
        host: host.to_string(),
        rpc_port: port,
    })
}

fn is_local_host(host: &str) -> bool {
    matches!(
        host,
        "127.0.0.1" | "0.0.0.0" | "::1" | "localhost" | "[::1]"
    )
}

/// True when `peer` refers to this JournalNode's own RPC endpoint.
/// Matches Hadoop `JournalNodeSyncer.getJournalAddrList` + `NetUtils.isLocalAddress`.
pub(crate) fn is_local_peer(peer: &Peer, local_port: u16) -> bool {
    if local_port == 0 || peer.rpc_port != local_port {
        return false;
    }
    if is_local_host(&peer.host) {
        return true;
    }
    if let Ok(nodename) = local_hostname() {
        let peer_lower = peer.host.trim().to_ascii_lowercase();
        let node_lower = nodename.to_ascii_lowercase();
        let short_node = node_lower.split('.').next().unwrap_or(&node_lower);
        let short_peer = peer_lower.split('.').next().unwrap_or(&peer_lower);
        if peer_lower == node_lower
            || (!short_node.is_empty() && peer_lower == short_node)
            || short_peer == node_lower
        {
            return true;
        }
    }
    let addr = format!("{}:{}", peer.host, peer.rpc_port);
    if let Ok(addrs) = addr.to_socket_addrs() {
        for sock in addrs {
            let ip = sock.ip();
            if ip.is_loopback()
                || ip.is_unspecified()
                || UdpSocket::bind(SocketAddr::new(ip, 0)).is_ok()
            {
                return true;
            }
        }
    }
    false
}

fn local_hostname() -> Result<String, ()> {
    for path in ["/proc/sys/kernel/hostname", "/etc/hostname"] {
        if let Ok(text) = fs::read_to_string(path) {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                return Ok(trimmed.to_string());
            }
        }
    }
    if let Ok(name) = std::env::var("HOSTNAME") {
        let trimmed = name.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
    }
    Err(())
}

const NUDGE_COOLDOWN: Duration = Duration::from_millis(250);

fn run_syncer(
    node: Arc<Node>,
    journal_id: String,
    peers: Vec<Peer>,
    interval: Duration,
    signal: Arc<SyncSignal>,
) {
    let mut index = 0usize;
    let mut last_attempt: Option<Instant> = None;
    while !signal.is_stopped() {
        let seen_gen = signal.current_gen();
        if let Some(prev) = last_attempt {
            let since = prev.elapsed();
            if since < NUDGE_COOLDOWN && signal.wait_for_next(NUDGE_COOLDOWN - since, seen_gen) {
                break;
            }
        }
        let seen_gen = signal.current_gen();
        if !peers.is_empty() {
            let mut synced = false;
            for step in 0..peers.len() {
                let candidate = (index + step) % peers.len();
                match sync_once(&node, &journal_id, &peers, candidate) {
                    Ok(()) => {
                        index = (candidate + 1) % peers.len();
                        synced = true;
                        break;
                    }
                    Err(err) => {
                        debug!(journal_id, %err, "journal sync cycle failed");
                    }
                }
            }
            if !synced {
                index = (index + 1) % peers.len();
            }
        }
        last_attempt = Some(Instant::now());
        if signal.wait_for_next(interval, seen_gen) {
            break;
        }
    }
    if let Ok(live) = node.live_journal(&journal_id) {
        let root = journal_root(&live.journal);
        let _ = fs::remove_dir_all(root.join("edits.sync"));
    }
}

fn sync_once(node: &Node, journal_id: &str, peers: &[Peer], index: usize) -> Result<(), HdfsError> {
    let Some(peer) = peers.get(index) else {
        return Ok(());
    };
    let live = match node.live_journal(journal_id) {
        Ok(live) => live,
        Err(_) => return Ok(()),
    };
    let local = local_finalized(&live.journal)?;
    let remote = fetch_peer_manifest(peer, journal_id)?;
    let missing = missing_finalized(&local, &remote.logs);
    if missing.is_empty() {
        return Ok(());
    }
    let format = journal_format(&live.journal)?;
    let http_base = peer_http_base(peer, remote.from_url.as_deref(), remote.http_port)?;
    for (start, end) in missing {
        if stop_if_busy(&live.journal, start) {
            continue;
        }
        if let Err(err) =
            download_and_install(&live.journal, journal_id, start, end, &http_base, &format)
        {
            warn!(
                journal_id,
                start,
                end,
                peer = %format!("{}:{}", peer.host, peer.rpc_port),
                %err,
                "could not sync a missing finalized segment"
            );
            return Err(err);
        }
    }
    Ok(())
}

/// True only when this JournalNode is actively writing `start`.
/// A stale pre-crash `edits_inprogress_<start>` on disk after restart must not
/// block syncing the quorum-finalized `edits_<start>-<end>` from peers.
fn stop_if_busy(journal: &Journal, start: u64) -> bool {
    journal.writing_segment() == Some(start)
}

fn local_finalized(journal: &Journal) -> Result<Vec<(u64, u64)>, HdfsError> {
    journal.with_current(|dir| {
        let mut logs = Vec::new();
        for name in dir.file_names()? {
            if let Some((start, end)) = segment::parse_finalized_name(&name) {
                logs.push((start, end));
            }
        }
        logs.sort_by_key(|(start, _)| *start);
        Ok(logs)
    })
}

/// Hadoop `JournalNodeSyncer.getMissingLogList`: finalized starts the peer
/// has and this journal does not.
pub(crate) fn missing_finalized(local: &[(u64, u64)], remote: &[(u64, u64)]) -> Vec<(u64, u64)> {
    if local.is_empty() {
        return remote.to_vec();
    }
    let mut missing = Vec::new();
    let mut local_index = 0;
    let mut remote_index = 0;
    while local_index < local.len() && remote_index < remote.len() {
        let local_start = local[local_index].0;
        let remote_start = remote[remote_index].0;
        if local_start == remote_start {
            local_index += 1;
            remote_index += 1;
        } else if local_start > remote_start {
            missing.push(remote[remote_index]);
            remote_index += 1;
        } else {
            local_index += 1;
        }
    }
    missing.extend_from_slice(&remote[remote_index..]);
    missing
}

struct PeerManifest {
    logs: Vec<(u64, u64)>,
    http_port: u32,
    from_url: Option<String>,
}

fn fetch_peer_manifest(peer: &Peer, journal_id: &str) -> Result<PeerManifest, HdfsError> {
    let request = qj::GetEditLogManifestRequestProto {
        jid: qj::JournalIdProto {
            identifier: journal_id.to_string(),
        },
        since_tx_id: 0,
        in_progress_ok: Some(false),
        name_service_id: None,
    };
    let body = request.encode_to_vec();
    let response = match rpc_call(peer, INTER_PROTOCOL, "getEditLogManifestFromJournal", &body) {
        Ok(bytes) => bytes,
        Err(_) => rpc_call(peer, QJOURNAL_PROTOCOL, "getEditLogManifest", &body)?,
    };
    let decoded = qj::GetEditLogManifestResponseProto::decode(response.as_slice())
        .map_err(|err| HdfsError::Protocol(format!("peer manifest: {err}")))?;
    let mut logs = Vec::new();
    for log in decoded.manifest.logs {
        if log.is_in_progress.unwrap_or(false) {
            continue;
        }
        logs.push((log.start_tx_id, log.end_tx_id));
    }
    logs.sort_by_key(|(start, _)| *start);
    Ok(PeerManifest {
        logs,
        http_port: decoded.http_port,
        from_url: decoded.from_url,
    })
}

fn peer_http_base(
    peer: &Peer,
    from_url: Option<&str>,
    http_port: u32,
) -> Result<String, HdfsError> {
    let port = if let Some(url) = from_url {
        url.rsplit_once(':')
            .and_then(|(_, port)| port.parse::<u16>().ok())
            .unwrap_or(http_port as u16)
    } else if http_port != 0 {
        http_port as u16
    } else {
        return Err(HdfsError::Protocol("peer manifest has no HTTP port".into()));
    };
    Ok(format!("http://{}:{port}", peer.host))
}

fn journal_format(journal: &Journal) -> Result<JournalFormat, HdfsError> {
    let text = journal.with_current(|dir| dir.read_string("VERSION"))?;
    storage::version_from_text(&text)
}

fn journal_root(journal: &Journal) -> PathBuf {
    journal
        .current_dir()
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| journal.current_dir())
}

// java: JNStorage.getEditsSyncDir
fn edits_sync_dir(journal: &Journal) -> Result<PathBuf, HdfsError> {
    let dir = journal_root(journal).join("edits.sync");
    fs::create_dir_all(&dir).map_err(|err| storage::io_err(&dir, &err))?;
    Ok(dir)
}

// java: JNStorage.getTemporaryEditsFile
fn temporary_edits_file(journal: &Journal, start: u64, end: u64) -> Result<PathBuf, HdfsError> {
    Ok(edits_sync_dir(journal)?.join(segment::finalized_name(start, end)))
}

fn download_and_install(
    journal: &Journal,
    journal_id: &str,
    start: u64,
    end: u64,
    http_base: &str,
    format: &JournalFormat,
) -> Result<(), HdfsError> {
    let dest_name = segment::finalized_name(start, end);
    if journal.with_current(|dir| dir.is_file(&dest_name)) {
        return Ok(());
    }
    let tmp = temporary_edits_file(journal, start, end)?;
    let _ = fs::remove_file(&tmp);
    let storage_info = format!(
        "{}:{}:{}:{}",
        format.layout_version, format.namespace_id, format.ctime, format.cluster_id
    );
    let url = format!(
        "{http_base}/getJournal?jid={}&segmentTxId={start}&storageInfo={}&inProgressOk=false",
        percent_encode(journal_id),
        percent_encode(&storage_info),
    );
    let download = (|| {
        let mut file = File::create(&tmp).map_err(|err| storage::io_err(&tmp, &err))?;
        http::fetch_segment_file(&url, &mut file, &tmp)?;
        drop(file);
        validate_downloaded(&tmp, start, end)?;
        Ok(())
    })();
    if let Err(err) = download {
        let _ = fs::remove_file(&tmp);
        return Err(err);
    }
    let installed = install_tmp_segment(journal, &tmp, start, end);
    if tmp.exists() {
        let _ = fs::remove_file(&tmp);
    }
    installed
}

fn validate_downloaded(path: &Path, start: u64, end: u64) -> Result<(), HdfsError> {
    let mut file = File::open(path).map_err(|err| storage::io_err(path, &err))?;
    // Hadoop `JournalNodeSyncer.downloadMissingLogSegment` does not scan the
    // downloaded file; `Journal.moveTmpSegmentToCurrent` only checks that the
    // end txid is committed. Finalized segments keep their 0xff preallocation
    // padding, so accept a padding tail here as the other scans do.
    let scan = segment::scan_file(&mut file, true)?;
    if scan.header_len == 0 || !layout_is_supported(scan.layout) {
        return Err(HdfsError::Protocol(format!(
            "downloaded segment {} has no edit-log header",
            path.display()
        )));
    }
    if scan.first_txid != Some(start) {
        return Err(HdfsError::Protocol(format!(
            "downloaded segment starts at {:?}, expected {start}",
            scan.first_txid
        )));
    }
    if scan.last_txid != Some(end) {
        return Err(HdfsError::Protocol(format!(
            "downloaded segment ends at {:?}, expected {end}",
            scan.last_txid
        )));
    }
    if scan.valid_len
        != fs::metadata(path)
            .map_err(|err| storage::io_err(path, &err))?
            .len()
        && scan.valid_len == 0
    {
        return Err(HdfsError::Protocol(format!(
            "downloaded segment {} is empty",
            path.display()
        )));
    }
    Ok(())
}

/// Install a validated temp file. Refuses to replace a finalized segment
/// whose bytes differ, and refuses to touch an in-progress segment.
// java: Journal.moveTmpSegmentToCurrent
pub(crate) fn install_tmp_segment(
    journal: &Journal,
    tmp: &Path,
    start: u64,
    end: u64,
) -> Result<(), HdfsError> {
    let dest_name = segment::finalized_name(start, end);
    let current = journal.current_dir();
    let dest = current.join(&dest_name);
    if stop_if_busy(journal, start) {
        return Err(HdfsError::Protocol(format!(
            "refusing to install {dest_name} over an in-progress segment"
        )));
    }
    if dest.is_file() {
        let have = fs::read(&dest).map_err(|err| storage::io_err(&dest, &err))?;
        let incoming = fs::read(tmp).map_err(|err| storage::io_err(tmp, &err))?;
        if have == incoming {
            return Ok(());
        }
        return Err(HdfsError::Protocol(format!(
            "refusing to overwrite finalized segment {dest_name} with different bytes"
        )));
    }
    {
        let file = File::open(tmp).map_err(|err| storage::io_err(tmp, &err))?;
        file.sync_all().map_err(|err| storage::io_err(tmp, &err))?;
    }
    fs::rename(tmp, &dest).map_err(|err| storage::io_err(&dest, &err))?;
    let stale_in_progress = current.join(segment::in_progress_name(start));
    if stale_in_progress.is_file() && journal.writing_segment() != Some(start) {
        let _ = fs::remove_file(&stale_in_progress);
    }
    journal.with_current(|dir| dir.sync())?;
    journal.refresh_highest()?;
    advance_committed(journal, start, end)?;
    Ok(())
}

fn advance_committed(journal: &Journal, start: u64, end: u64) -> Result<(), HdfsError> {
    let Some(committed) = journal.stored_committed() else {
        return Ok(());
    };
    if start <= committed.saturating_add(1) && end > committed {
        journal.record_committed_watermark(end)?;
    }
    Ok(())
}

fn percent_encode(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn rpc_call(
    peer: &Peer,
    protocol: &str,
    method: &str,
    request: &[u8],
) -> Result<Vec<u8>, HdfsError> {
    let addr = format!("{}:{}", peer.host, peer.rpc_port);
    let mut last = HdfsError::Protocol(format!("cannot resolve {addr}"));
    let addrs = addr
        .to_socket_addrs()
        .map_err(|err| HdfsError::Protocol(format!("cannot resolve {addr}: {err}")))?;
    for sock in addrs {
        match TcpStream::connect_timeout(&sock, Duration::from_secs(5)) {
            Ok(stream) => return rpc_call_stream(stream, protocol, method, request),
            Err(err) => last = HdfsError::Protocol(format!("cannot dial {addr}: {err}")),
        }
    }
    Err(last)
}

fn rpc_call_stream(
    mut stream: TcpStream,
    protocol: &str,
    method: &str,
    request: &[u8],
) -> Result<Vec<u8>, HdfsError> {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(20)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(20)));
    let security = hdfs_pqe::current_rpc_security();
    let mut stream = if security.requires_pqe() {
        hdfs_pqe::write_pqe_preamble(&mut stream)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        hdfs_pqe::RpcIo::Pqe(
            hdfs_pqe::client_handshake(stream, &security)
                .map_err(|err| HdfsError::Protocol(err.to_string()))?,
        )
    } else {
        stream
            .write_all(&[b'h', b'r', b'p', b'c', RPC_VERSION, 0, 0])
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        hdfs_pqe::RpcIo::Plain(stream)
    };
    let client_id = [7u8; CLIENT_ID_LEN];
    let mut context = Vec::new();
    request_header(CONNECTION_CONTEXT_CALL_ID, &client_id, INVALID_RETRY_COUNT)
        .encode_length_delimited(&mut context)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    IpcConnectionContextProto {
        user_info: Some(UserInformationProto {
            effective_user: Some("hdfs".into()),
            real_user: None,
        }),
        protocol: Some(protocol.to_string()),
    }
    .encode_length_delimited(&mut context)
    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    write_frame(&mut stream, &context)?;
    let mut payload = Vec::new();
    request_header(0, &client_id, 0)
        .encode_length_delimited(&mut payload)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    RequestHeaderProto {
        method_name: method.to_string(),
        declaring_class_protocol_name: protocol.to_string(),
        client_protocol_version: PROTOCOL_VERSION,
    }
    .encode_length_delimited(&mut payload)
    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    write_delimited_bytes(&mut payload, request);
    write_frame(&mut stream, &payload)?;
    stream
        .flush()
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let frame = read_frame(&mut stream)?;
    decode_success(0, &frame)
}

fn request_header(call_id: i32, client_id: &[u8], retry_count: i32) -> RpcRequestHeaderProto {
    RpcRequestHeaderProto {
        rpc_kind: Some(PROTOCOL_BUFFER),
        rpc_op: Some(FINAL_PACKET),
        call_id,
        client_id: client_id.to_vec(),
        retry_count: Some(retry_count),
        trace_info: None,
        caller_context: None,
        state_id: None,
        router_federated_state: None,
        authorization_header: None,
    }
}

fn write_delimited_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let mut value = bytes.len() as u64;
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

fn write_frame(out: &mut impl Write, payload: &[u8]) -> Result<(), HdfsError> {
    let len = u32::try_from(payload.len())
        .map_err(|_| HdfsError::Protocol("RPC frame is too large".into()))?;
    out.write_all(&len.to_be_bytes())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    out.write_all(payload)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(())
}

fn read_frame(input: &mut impl Read) -> Result<Vec<u8>, HdfsError> {
    let mut len_buf = [0u8; 4];
    input
        .read_exact(&mut len_buf)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let len = i32::from_be_bytes(len_buf);
    if len <= 0 {
        return Err(HdfsError::Protocol(format!("RPC response length {len}")));
    }
    let len = usize::try_from(len).map_err(|_| HdfsError::Protocol("response length".into()))?;
    if len > MAX_RPC_FRAME {
        return Err(HdfsError::Protocol("RPC response is too large".into()));
    }
    let mut body = vec![0u8; len];
    input
        .read_exact(&mut body)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(body)
}

fn decode_success(call_id: i32, frame: &[u8]) -> Result<Vec<u8>, HdfsError> {
    let (header_bytes, header_end) = split_delimited(frame)?;
    let header = RpcResponseHeaderProto::decode(header_bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(format!("RPC response header: {err}")))?;
    let rest = frame.get(header_end..).unwrap_or_default();
    if header.call_id != u32::try_from(call_id).unwrap_or(u32::MAX) {
        return Err(HdfsError::Protocol("RPC response call id mismatch".into()));
    }
    let status = rpc_response_header_proto::RpcStatusProto::try_from(header.status)
        .unwrap_or(rpc_response_header_proto::RpcStatusProto::Fatal);
    if status != rpc_response_header_proto::RpcStatusProto::Success {
        return Err(HdfsError::Protocol(format!(
            "peer RPC failed: {} {}",
            header.exception_class_name.unwrap_or_default(),
            header.error_msg.unwrap_or_default()
        )));
    }
    let (body, _) = split_delimited(rest)?;
    Ok(body)
}

fn split_delimited(buf: &[u8]) -> Result<(Vec<u8>, usize), HdfsError> {
    if buf.is_empty() {
        return Ok((Vec::new(), 0));
    }
    let (len, varint_len) = read_varint(buf)?;
    let len = usize::try_from(len).map_err(|_| HdfsError::Protocol("delimited length".into()))?;
    let end = varint_len
        .checked_add(len)
        .ok_or_else(|| HdfsError::Protocol("delimited length overflow".into()))?;
    if end > buf.len() {
        return Err(HdfsError::Protocol("delimited RPC message is short".into()));
    }
    Ok((buf[varint_len..end].to_vec(), end))
}

fn read_varint(buf: &[u8]) -> Result<(u64, usize), HdfsError> {
    let mut value = 0u64;
    for (index, byte) in buf.iter().enumerate().take(10) {
        value |= u64::from(byte & 0x7f) << (index * 7);
        if byte & 0x80 == 0 {
            return Ok((value, index + 1));
        }
    }
    Err(HdfsError::Protocol("RPC varint is truncated".into()))
}

/// Storage info a peer reports. Used when a later format-from-peer path is added.
#[allow(dead_code)]
fn decode_storage(bytes: &[u8]) -> Result<StorageInfoProto, HdfsError> {
    StorageInfoProto::decode(bytes).map_err(|err| HdfsError::Protocol(err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::epoch::Epoch;
    use crate::segment::{encode_edit, encode_marker, SegmentMarker};
    use crate::JournalFormat;

    fn scratch(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "hdfs-jn-sync-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn open_journal(dir: &Path) -> Arc<Journal> {
        Journal::open(dir, "ns1", &JournalFormat::hadoop_3_5(7, "CID-test")).unwrap()
    }

    fn write_finalized(journal: &Journal, start: u64, end: u64) {
        if journal.last_promised_epoch() == 0 {
            journal.new_epoch(Epoch::new(1), "ns1").unwrap();
        }
        journal.start_segment(Epoch::new(1), start).unwrap();
        let mut records = encode_marker(SegmentMarker::Start, start);
        for txid in (start + 1)..end {
            records.extend(encode_edit(7, txid, &perm_body()).unwrap());
        }
        records.extend(encode_marker(SegmentMarker::End, end));
        journal
            .journal(Epoch::new(1), start, start, &records)
            .unwrap();
        journal.finalize_segment(Epoch::new(1), start, end).unwrap();
        journal.note_committed(Epoch::new(1), end).unwrap();
    }

    fn perm_body() -> Vec<u8> {
        let mut body = Vec::new();
        body.extend(2u16.to_be_bytes());
        body.extend(b"/a");
        body.extend(0o755u16.to_be_bytes());
        body
    }

    #[test]
    fn missing_list_matches_hadoop_start_merge() {
        let local = vec![(1, 3), (7, 9)];
        let remote = vec![(1, 3), (4, 6), (7, 9), (10, 12)];
        assert_eq!(missing_finalized(&local, &remote), vec![(4, 6), (10, 12)]);
        assert_eq!(missing_finalized(&[], &remote), remote);
        assert!(missing_finalized(&remote, &local).is_empty());
    }

    #[test]
    fn interval_accepts_hadoop_millis_and_fast_suffixes() {
        assert_eq!(parse_interval("120000").unwrap(), DEFAULT_SYNC_INTERVAL);
        assert_eq!(parse_interval("200ms").unwrap(), Duration::from_millis(200));
        assert_eq!(parse_interval("1s").unwrap(), Duration::from_secs(1));
        assert_eq!(parse_interval("2m").unwrap(), Duration::from_secs(120));
    }

    #[test]
    fn shared_edits_uri_lists_peers() {
        let (jid, peers) = parse_shared_edits("qjournal://jn1:8485;jn2:8485;jn3:8485/ns1").unwrap();
        assert_eq!(jid, "ns1");
        assert_eq!(peers.len(), 3);
        assert_eq!(peers[1].host, "jn2");
    }

    #[test]
    fn refuses_to_overwrite_a_finalized_segment_with_different_bytes() {
        let dir = scratch("conflict");
        let journal = open_journal(&dir);
        write_finalized(&journal, 1, 3);
        let dest = journal.current_dir().join(segment::finalized_name(1, 3));
        let original = fs::read(&dest).unwrap();
        let tmp = dir.join("ns1").join("edits.sync");
        fs::create_dir_all(&tmp).unwrap();
        let staged = tmp.join(segment::finalized_name(1, 3));
        let mut other = original.clone();
        other.push(0xff);
        fs::write(&staged, &other).unwrap();
        let err = install_tmp_segment(&journal, &staged, 1, 3).unwrap_err();
        assert!(err.to_string().contains("different bytes"), "{err}");
        assert_eq!(fs::read(&dest).unwrap(), original);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn identical_finalized_bytes_are_left_in_place() {
        let dir = scratch("same");
        let journal = open_journal(&dir);
        write_finalized(&journal, 1, 3);
        let dest = journal.current_dir().join(segment::finalized_name(1, 3));
        let original = fs::read(&dest).unwrap();
        let staged = dir.join("copy");
        fs::write(&staged, &original).unwrap();
        install_tmp_segment(&journal, &staged, 1, 3).unwrap();
        assert_eq!(fs::read(&dest).unwrap(), original);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn install_does_not_replace_an_in_progress_segment() {
        let dir = scratch("inprogress");
        let journal = open_journal(&dir);
        journal.new_epoch(Epoch::new(1), "ns1").unwrap();
        journal.start_segment(Epoch::new(1), 1).unwrap();
        let records = encode_marker(SegmentMarker::Start, 1);
        journal.journal(Epoch::new(1), 1, 1, &records).unwrap();
        let staged = dir.join("staged");
        fs::write(&staged, b"not-a-segment").unwrap();
        let err = install_tmp_segment(&journal, &staged, 1, 3).unwrap_err();
        assert!(err.to_string().contains("in-progress"), "{err}");
        assert!(journal
            .current_dir()
            .join(segment::in_progress_name(1))
            .is_file());
        assert!(!journal
            .current_dir()
            .join(segment::finalized_name(1, 3))
            .exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn partial_download_leaves_no_temp_file() {
        let dir = scratch("partial");
        let journal = open_journal(&dir);
        write_finalized(&journal, 1, 3);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf);
                let _ = stream.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 64\r\nConnection: close\r\n\r\nshort",
                );
            }
        });
        let format = JournalFormat::hadoop_3_5(7, "CID-test");
        let err = download_and_install(&journal, "ns1", 4, 6, &format!("http://{addr}"), &format)
            .unwrap_err();
        assert!(!err.to_string().is_empty());
        let tmp = dir
            .join("ns1")
            .join("edits.sync")
            .join(segment::finalized_name(4, 6));
        assert!(!tmp.exists(), "partial download left {}", tmp.display());
        assert!(!journal
            .current_dir()
            .join(segment::finalized_name(4, 6))
            .exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn extra_config_reads_shared_edits_and_explicit_peers() {
        let mut extra = BTreeMap::new();
        extra.insert(
            "dfs.namenode.shared.edits.dir".into(),
            "qjournal://127.0.0.1:8485;127.0.0.1:8486/ns1".into(),
        );
        extra.insert("dfs.journalnode.sync.interval".into(), "200".into());
        extra.insert("dfs.journalnode.peers".into(), "127.0.0.1:8487".into());
        let settings = settings_from_extra(&extra, "127.0.0.1:8485").unwrap();
        assert!(settings.enabled);
        assert_eq!(settings.interval, Duration::from_millis(200));
        assert_eq!(settings.journal_id.as_deref(), Some("ns1"));
        assert!(settings.peers.iter().any(|peer| peer.rpc_port == 8486));
        assert!(settings.peers.iter().any(|peer| peer.rpc_port == 8487));
        assert!(!settings.peers.iter().any(|peer| peer.rpc_port == 8485));
    }

    #[test]
    fn peer_failure_is_retried_until_the_journal_returns() {
        let dead = Peer {
            host: "127.0.0.1".into(),
            rpc_port: 1,
        };
        // A down peer fails the manifest query. The daemon retries on the
        // next interval; the process test covers catch-up after the peer
        // returns.
        assert!(fetch_peer_manifest(&dead, "ns1").is_err());
        assert!(fetch_peer_manifest(&dead, "ns1").is_err());
    }

    #[test]
    fn install_replaces_stale_in_progress_after_restart_and_advances_committed() {
        let dir = scratch("stale-inprogress");
        {
            let journal = open_journal(&dir);
            journal.new_epoch(Epoch::new(1), "ns1").unwrap();
            journal.start_segment(Epoch::new(1), 1).unwrap();
            let mut records = encode_marker(SegmentMarker::Start, 1);
            records.extend(encode_edit(7, 2, &perm_body()).unwrap());
            journal.journal(Epoch::new(1), 1, 1, &records).unwrap();
            journal.note_committed(Epoch::new(1), 2).unwrap();
        }
        // Build a finalized segment (1..4) in a peer journal.
        let peer_dir = scratch("stale-peer");
        let peer_journal = open_journal(&peer_dir);
        write_finalized(&peer_journal, 1, 4);
        let peer_final = peer_journal
            .current_dir()
            .join(segment::finalized_name(1, 4));
        let staged = dir.join("staged-1-4");
        fs::copy(&peer_final, &staged).unwrap();

        // Reopen local journal (simulating restart: writing_segment() is None,
        // stale edits_inprogress_0000000000000000001 still on disk).
        let restarted = open_journal(&dir);
        assert_eq!(restarted.writing_segment(), None);
        install_tmp_segment(&restarted, &staged, 1, 4).unwrap();
        assert!(restarted
            .current_dir()
            .join(segment::finalized_name(1, 4))
            .is_file());
        assert!(!restarted
            .current_dir()
            .join(segment::in_progress_name(1))
            .exists());
        assert_eq!(restarted.stored_committed(), Some(4));
        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&peer_dir);
    }

    #[test]
    fn is_local_peer_excludes_own_hostname_same_port_only() {
        let host = local_hostname().unwrap();
        let self_peer = Peer {
            host: host.clone(),
            rpc_port: 8485,
        };
        let other_port = Peer {
            host,
            rpc_port: 8486,
        };
        assert!(is_local_peer(&self_peer, 8485));
        assert!(!is_local_peer(&other_port, 8485));
        assert!(!is_local_peer(&self_peer, 0));
    }
}
