//! Read-only edit tail for a `qjournal://` standby.
//!
//! `EditLogTailer.doTailEdits` asks the edit log for streams from
//! `lastApplied + 1` (`EditLogTailer.java` 343-344) with `onlyDurableTxns`
//! true. `QuorumJournalManager.selectInputStreams` (`QuorumJournalManager.java`
//! 513-533) then either:
//!
//! - `getJournaledEdits` on the journal RPC port, when in-progress tailing is
//!   on (`selectRpcInputStreams`, lines 545-603), or
//! - `getEditLogManifest` on that RPC port and `GET /getJournal` on the HTTP
//!   port from the manifest (`selectStreamingInputStreams`, lines 609-655).
//!
//! `dfs.ha.tail-edits.in-progress` defaults to false
//! (`DFSConfigKeys.java` 1382-1384), so the usual path is the manifest and
//! then HTTP. The RPC port default is 8485 and the HTTP port default is 8480.
//! This module never calls `newEpoch`, `startLogSegment`, `journal`, or any
//! other write method.

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use hdfs_datanode::RpcClient;
use hdfs_proto::vendor::hadoop::hdfs::qjournal::{
    GetEditLogManifestRequestProto, GetEditLogManifestResponseProto, GetJournaledEditsRequestProto,
    GetJournaledEditsResponseProto, JournalIdProto,
};
use hdfs_proto::vendor::hadoop::hdfs::RemoteEditLogProto;
use hdfs_proto::HdfsError;
use prost::Message;

/// `QJournalProtocol` and version 1, as the JournalNode server checks them.
const PROTOCOL: &str = "org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol";
const PROTOCOL_VERSION: u64 = 1;
/// `QuorumJournalManager.QJM_RPC_MAX_TXNS_DEFAULT`.
const MAX_TXNS_PER_RPC: u32 = 5000;
/// `DFS_QJOURNAL_SELECT_INPUT_STREAMS_TIMEOUT_DEFAULT`.
const SELECT_TIMEOUT: Duration = Duration::from_secs(20);

const READ_RPC: &[&str] = &["getEditLogManifest", "getJournaledEdits"];

/// One JournalNode from `qjournal://host:port;host:port/journalId`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Logger {
    pub host: String,
    pub rpc_port: u16,
}

/// `Util.getAddressesList` splits the authority on `;`. The path is the
/// journal id (`QuorumJournalManager.parseJournalId`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct QuorumUri {
    pub loggers: Vec<Logger>,
    pub journal_id: String,
}

/// Edits selected for one tail. `limit` is the last txid the caller may apply.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Tail {
    pub segments: Vec<SegmentBytes>,
    pub limit: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SegmentBytes {
    pub start: u64,
    pub end: u64,
    pub bytes: Vec<u8>,
}

/// Read RPCs and the HTTP segment fetch. A write method is refused.
pub(crate) trait JournalRead {
    fn rpc(&mut self, index: usize, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError>;
    fn http(&mut self, index: usize, port: u16, path: &str) -> Result<Vec<u8>, HdfsError>;

    /// How long one `selectInputStreams` quorum may wait
    /// (`QuorumJournalManager.java` 169-171, `AsyncLoggerSet.java` 124-140).
    fn select_timeout(&self) -> Duration {
        SELECT_TIMEOUT
    }

    /// Ask every logger. The default calls them in order. `TcpQuorum` returns
    /// once a majority has answered, so one unreachable journal does not add
    /// its own timeout on top of the others.
    fn rpc_quorum(
        &mut self,
        n: usize,
        method: &str,
        request: &[u8],
        timeout: Duration,
    ) -> Vec<(usize, Result<Vec<u8>, HdfsError>)> {
        let _ = timeout;
        (0..n)
            .map(|index| (index, self.rpc(index, method, request)))
            .collect()
    }
}

pub(crate) fn parse_quorum(uri: &str) -> Result<QuorumUri, HdfsError> {
    let rest = uri
        .strip_prefix("qjournal://")
        .ok_or_else(|| HdfsError::InvalidArgument(format!("{uri} is not a qjournal URI")))?;
    let (authority, path) = rest
        .split_once('/')
        .ok_or_else(|| HdfsError::InvalidArgument(format!("{uri} has no journal id")))?;
    let journal_id = path.trim_matches('/');
    if journal_id.is_empty() || journal_id.contains('/') || journal_id.starts_with('.') {
        return Err(HdfsError::InvalidArgument(format!(
            "bad journal id in {uri}"
        )));
    }
    if authority.is_empty() {
        return Err(HdfsError::InvalidArgument(format!(
            "{uri} has no authority"
        )));
    }
    let mut loggers = Vec::new();
    for part in authority.split(';') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let (host, port) = match part.rsplit_once(':') {
            Some((host, port)) if !host.is_empty() => {
                let port: u16 = port.parse().map_err(|_| {
                    HdfsError::InvalidArgument(format!("{part} has no journal RPC port"))
                })?;
                (host.to_string(), port)
            }
            _ => (part.to_string(), 8485),
        };
        loggers.push(Logger {
            host,
            rpc_port: port,
        });
    }
    if loggers.is_empty() {
        return Err(HdfsError::InvalidArgument(format!(
            "{uri} has no JournalNode"
        )));
    }
    Ok(QuorumUri {
        loggers,
        journal_id: journal_id.to_string(),
    })
}

pub(crate) fn majority(n: usize) -> usize {
    n / 2 + 1
}

/// `EditLogTailer.catchupDuringFailover`: finalized streams only
/// (`doTailEdits(false)`), repeated until `tip` is covered. A pass that adds
/// nothing before `tip` is an error. There is no attempt cap.
/// `EditLogTailer.catchupDuringFailover`: finalized streams only
/// (`doTailEdits(false)`), repeated until `tip` is covered. A pass that adds
/// nothing before `tip` is an error. There is no attempt cap.
pub(crate) fn catch_up_with_limits(
    uri: &str,
    storage_info: &str,
    applied: u64,
    tip: u64,
    select_timeout: Duration,
    http_open: Duration,
    http_read: Duration,
) -> Result<Vec<Vec<u8>>, HdfsError> {
    if applied >= tip {
        return Ok(Vec::new());
    }
    let parsed = parse_quorum(uri)?;
    let mut io = TcpQuorum::with_limits(&parsed, select_timeout, http_open, http_read);
    let mut since = applied.saturating_add(1);
    let mut reached = applied;
    let mut segments = Vec::new();
    loop {
        let tail = select_input_streams(&parsed, since, storage_info, false, &mut io)?;
        if tail.segments.is_empty() || tail.limit < since {
            break;
        }
        let mut end = reached;
        for segment in tail.segments {
            end = end.max(segment.end);
            segments.push(segment.bytes);
        }
        if end < since {
            break;
        }
        reached = end;
        since = end.saturating_add(1);
        if reached >= tip {
            break;
        }
    }
    if reached < tip {
        return Err(HdfsError::Protocol(format!(
            "catch-up stopped at txid {reached}, recovered tip is {tip}"
        )));
    }
    Ok(segments)
}

/// `EditLogTailer.doTailEdits` for one pass, starting at `since` (the first
/// txid to read, which is `lastApplied + 1`).
pub(crate) fn select_input_streams<R: JournalRead>(
    uri: &QuorumUri,
    since: u64,
    storage_info: &str,
    in_progress: bool,
    io: &mut R,
) -> Result<Tail, HdfsError> {
    // Both flags are `dfs.ha.tail-edits.in-progress`. When they are true,
    // RPC tailing is tried and a failure falls back to the manifest.
    if in_progress {
        match select_rpc(uri, since, io) {
            Ok(tail) => return Ok(tail),
            Err(err) => {
                tracing::warn!(%err, "in-progress RPC tail failed; using the manifest");
            }
        }
    }
    select_streaming(uri, since, storage_info, in_progress, io)
}

fn select_rpc<R: JournalRead>(uri: &QuorumUri, since: u64, io: &mut R) -> Result<Tail, HdfsError> {
    let request = GetJournaledEditsRequestProto {
        jid: jid(&uri.journal_id),
        since_tx_id: since,
        max_txns: MAX_TXNS_PER_RPC,
        name_service_id: None,
    }
    .encode_to_vec();
    let mut responses = Vec::new();
    for (index, result) in io.rpc_quorum(
        uri.loggers.len(),
        "getJournaledEdits",
        &request,
        io.select_timeout(),
    ) {
        match result {
            Ok(bytes) => {
                let response = GetJournaledEditsResponseProto::decode(bytes.as_slice())
                    .map_err(|err| HdfsError::Protocol(format!("getJournaledEdits: {err}")))?;
                responses.push(response);
            }
            Err(err) => {
                tracing::warn!(index, %err, "getJournaledEdits failed");
            }
        }
    }
    let need = majority(uri.loggers.len());
    if responses.len() < need {
        return Err(HdfsError::Protocol(format!(
            "getJournaledEdits reached {} of {} journals; need {need}",
            responses.len(),
            uri.loggers.len()
        )));
    }
    // `onlyDurableTxns` is true. The allowed count is the majority-th
    // largest response (`QuorumJournalManager.java` 581-582).
    let mut counts: Vec<u32> = responses
        .iter()
        .map(|response| response.txn_count)
        .collect();
    counts.sort_unstable();
    let max_allowed = counts[counts.len() - need];
    if max_allowed == 0 {
        return Ok(Tail {
            segments: Vec::new(),
            limit: since.saturating_sub(1),
        });
    }
    let bytes = responses
        .into_iter()
        .find(|response| response.txn_count >= max_allowed)
        .and_then(|response| response.edit_log)
        .ok_or_else(|| HdfsError::Protocol("getJournaledEdits returned no bytes".into()))?;
    let end = since
        .checked_add(u64::from(max_allowed) - 1)
        .ok_or_else(|| HdfsError::Protocol("journaled edit txid overflowed".into()))?;
    Ok(Tail {
        segments: vec![SegmentBytes {
            start: since,
            end,
            bytes,
        }],
        limit: end,
    })
}

fn select_streaming<R: JournalRead>(
    uri: &QuorumUri,
    since: u64,
    storage_info: &str,
    in_progress: bool,
    io: &mut R,
) -> Result<Tail, HdfsError> {
    let request = GetEditLogManifestRequestProto {
        jid: jid(&uri.journal_id),
        since_tx_id: since,
        in_progress_ok: Some(in_progress),
        name_service_id: None,
    }
    .encode_to_vec();
    let mut manifests = Vec::new();
    for (index, result) in io.rpc_quorum(
        uri.loggers.len(),
        "getEditLogManifest",
        &request,
        io.select_timeout(),
    ) {
        match result {
            Ok(bytes) => {
                let response = GetEditLogManifestResponseProto::decode(bytes.as_slice())
                    .map_err(|err| HdfsError::Protocol(format!("getEditLogManifest: {err}")))?;
                manifests.push((index, response));
            }
            Err(err) => {
                tracing::warn!(index, %err, "getEditLogManifest failed");
            }
        }
    }
    let need = majority(uri.loggers.len());
    if manifests.len() < need {
        return Err(HdfsError::Protocol(format!(
            "getEditLogManifest reached {} of {} journals; need {need}",
            manifests.len(),
            uri.loggers.len()
        )));
    }
    let mut logs = Vec::new();
    for (index, response) in &manifests {
        let committed = response.manifest.committed_txn_id.unwrap_or(0);
        let http_port = http_port(*index, response, &uri.loggers)?;
        for log in &response.manifest.logs {
            let Some(end) = durable_end(log, committed, in_progress) else {
                continue;
            };
            if end < since {
                continue;
            }
            logs.push(RemoteLog {
                start: log.start_tx_id,
                end,
                in_progress: log.is_in_progress.unwrap_or(false),
                index: *index,
                http_port,
            });
        }
    }
    logs.sort_by(|left, right| left.start.cmp(&right.start).then(left.end.cmp(&right.end)));
    let groups = chain_groups(logs);
    let mut segments = Vec::new();
    let mut limit = since.saturating_sub(1);
    for group in groups {
        let Some(first) = group.first() else {
            continue;
        };
        let bytes = fetch_group(uri, &group, storage_info, in_progress, io)?;
        if first.end > limit {
            limit = first.end;
        }
        segments.push(SegmentBytes {
            start: first.start,
            end: first.end,
            bytes,
        });
    }
    Ok(Tail { segments, limit })
}

struct RemoteLog {
    start: u64,
    end: u64,
    in_progress: bool,
    index: usize,
    http_port: u16,
}

/// `QuorumJournalManager.selectStreamingInputStreams` lines 639-647.
fn durable_end(log: &RemoteEditLogProto, committed: u64, in_progress_ok: bool) -> Option<u64> {
    let in_progress = log.is_in_progress.unwrap_or(false);
    if !(in_progress_ok && in_progress) {
        return Some(log.end_tx_id);
    }
    // Committed ids are Java longs. `INVALID_TXID` (-12345) is below every
    // start, so the end is pulled back to the start txid.
    let mut end = (log.end_tx_id as i64).min(committed as i64);
    if end < log.start_tx_id as i64 {
        end = log.start_tx_id as i64;
    }
    if end < 0 {
        return None;
    }
    Some(end as u64)
}

/// `JournalSet.chainAndMakeRedundantStreams`: same start txid is one group,
/// and a finalized segment drops the in-progress copies of that start.
fn chain_groups(logs: Vec<RemoteLog>) -> Vec<Vec<RemoteLog>> {
    let mut groups: Vec<Vec<RemoteLog>> = Vec::new();
    for log in logs {
        if groups
            .last()
            .is_some_and(|group| group[0].start == log.start)
        {
            let group = groups.last_mut().expect("group just checked");
            let have_final = group.iter().any(|item| !item.in_progress);
            if log.in_progress {
                if !have_final && group.iter().all(|item| item.in_progress) {
                    group.push(log);
                }
            } else {
                if group.iter().all(|item| item.in_progress) {
                    group.clear();
                }
                group.push(log);
            }
        } else {
            groups.push(vec![log]);
        }
    }
    groups
}

fn fetch_group<R: JournalRead>(
    uri: &QuorumUri,
    group: &[RemoteLog],
    storage_info: &str,
    in_progress: bool,
    io: &mut R,
) -> Result<Vec<u8>, HdfsError> {
    let mut last = HdfsError::Protocol("no journal served the segment".into());
    for log in group {
        let path = journal_path(&uri.journal_id, log.start, storage_info, in_progress);
        match io.http(log.index, log.http_port, &path) {
            Ok(bytes) => return Ok(bytes),
            Err(err) => last = err,
        }
    }
    Err(last)
}

fn http_port(
    index: usize,
    response: &GetEditLogManifestResponseProto,
    loggers: &[Logger],
) -> Result<u16, HdfsError> {
    // `IPCLoggerChannel.constructHttpServerURI`: fromURL's port, else httpPort.
    // The host stays the journal address from the qjournal URI.
    let port = if let Some(url) = response.from_url.as_deref() {
        url_port(url).unwrap_or(response.http_port)
    } else {
        response.http_port
    };
    u16::try_from(port).map_err(|_| {
        HdfsError::Protocol(format!(
            "journal {} http port {port} does not fit",
            loggers[index].host
        ))
    })
}

fn url_port(url: &str) -> Option<u32> {
    let rest = url.split_once("://")?.1;
    let authority = rest.split('/').next().unwrap_or(rest);
    let port = authority.rsplit_once(':')?.1;
    port.parse().ok()
}

/// `GetJournalEditServlet.buildPath`.
fn journal_path(
    journal_id: &str,
    segment_tx_id: u64,
    storage_info: &str,
    in_progress: bool,
) -> String {
    format!(
        "/getJournal?jid={}&segmentTxId={segment_tx_id}&storageInfo={}&inProgressOk={in_progress}",
        url_encode(journal_id),
        url_encode(storage_info),
    )
}

fn jid(journal_id: &str) -> JournalIdProto {
    JournalIdProto {
        identifier: journal_id.to_string(),
    }
}

fn url_encode(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

/// Dials each JournalNode. Only the two read methods are sent.
pub(crate) struct TcpQuorum {
    loggers: Vec<Logger>,
    select_timeout: Duration,
    http_open: Duration,
    http_read: Duration,
}

impl TcpQuorum {
    pub(crate) fn new(uri: &QuorumUri) -> Self {
        Self::with_limits(
            uri,
            SELECT_TIMEOUT,
            Duration::from_secs(60),
            Duration::from_secs(60),
        )
    }

    pub(crate) fn with_limits(
        uri: &QuorumUri,
        select_timeout: Duration,
        http_open: Duration,
        http_read: Duration,
    ) -> Self {
        Self {
            loggers: uri.loggers.clone(),
            select_timeout,
            http_open,
            http_read,
        }
    }
}

impl JournalRead for TcpQuorum {
    fn rpc(&mut self, index: usize, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
        if !READ_RPC.contains(&method) {
            return Err(HdfsError::Protocol(format!(
                "standby refuses {method}; it is not a read of the edit log"
            )));
        }
        let logger = self
            .loggers
            .get(index)
            .ok_or_else(|| HdfsError::Protocol(format!("journal {index} is not in the quorum")))?;
        let addr = format!("{}:{}", logger.host, logger.rpc_port);
        let stream = connect_timeout(&addr, self.select_timeout)?;
        let mut id = [0x71u8; 16];
        id[..4].copy_from_slice(&std::process::id().to_le_bytes());
        let mut rpc = RpcClient::handshake(stream, "hdfs", id, PROTOCOL, PROTOCOL_VERSION)?;
        rpc.call(method, request)
    }

    fn http(&mut self, index: usize, port: u16, path: &str) -> Result<Vec<u8>, HdfsError> {
        let logger = self
            .loggers
            .get(index)
            .ok_or_else(|| HdfsError::Protocol(format!("journal {index} is not in the quorum")))?;
        let authority = format!("{}:{port}", logger.host);
        let mut stream = connect_timeout(&authority, self.http_open)?;
        let _ = stream.set_read_timeout(Some(self.http_read));
        let _ = stream.set_write_timeout(Some(self.http_open));
        let request =
            format!("GET {path} HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n");
        stream
            .write_all(request.as_bytes())
            .map_err(|err| HdfsError::Protocol(format!("journal HTTP: {err}")))?;
        let mut raw = Vec::new();
        stream
            .read_to_end(&mut raw)
            .map_err(|err| HdfsError::Protocol(format!("journal HTTP: {err}")))?;
        let split = raw
            .windows(4)
            .position(|window| window == b"\r\n\r\n")
            .ok_or_else(|| HdfsError::Protocol("journal HTTP has no header".into()))?;
        let header = String::from_utf8_lossy(&raw[..split]);
        let status = header.lines().next().unwrap_or("");
        if !status.contains(" 200 ") {
            return Err(HdfsError::Protocol(format!(
                "journal HTTP status is {status}"
            )));
        }
        Ok(raw[split + 4..].to_vec())
    }

    fn select_timeout(&self) -> Duration {
        self.select_timeout
    }

    fn rpc_quorum(
        &mut self,
        n: usize,
        method: &str,
        request: &[u8],
        timeout: Duration,
    ) -> Vec<(usize, Result<Vec<u8>, HdfsError>)> {
        if !READ_RPC.contains(&method) {
            return (0..n)
                .map(|index| {
                    (
                        index,
                        Err(HdfsError::Protocol(format!(
                            "standby refuses {method}; it is not a read of the edit log"
                        ))),
                    )
                })
                .collect();
        }
        let loggers = self.loggers.clone();
        let request = request.to_vec();
        let method = method.to_string();
        collect_until_majority(n, majority(n), timeout, move |index| {
            let Some(logger) = loggers.get(index) else {
                return Err(HdfsError::Protocol(format!(
                    "journal {index} is not in the quorum"
                )));
            };
            rpc_one(logger, &method, &request, timeout)
        })
    }
}

fn rpc_one(
    logger: &Logger,
    method: &str,
    request: &[u8],
    timeout: Duration,
) -> Result<Vec<u8>, HdfsError> {
    let addr = format!("{}:{}", logger.host, logger.rpc_port);
    let stream = connect_timeout(&addr, timeout)?;
    let mut id = [0x71u8; 16];
    id[..4].copy_from_slice(&std::process::id().to_le_bytes());
    let mut rpc = RpcClient::handshake(stream, "hdfs", id, PROTOCOL, PROTOCOL_VERSION)?;
    rpc.call(method, request)
}

/// `AsyncLoggerSet.waitForWriteQuorum` (`AsyncLoggerSet.java` 124-140): return
/// when a majority has succeeded, a majority has failed, or the timeout hits.
pub(crate) fn collect_until_majority<T: Send + 'static>(
    n: usize,
    majority: usize,
    timeout: Duration,
    one: impl Fn(usize) -> Result<T, HdfsError> + Send + Sync + 'static,
) -> Vec<(usize, Result<T, HdfsError>)> {
    if n == 0 || majority == 0 {
        return Vec::new();
    }
    let (tx, rx) = std::sync::mpsc::channel();
    let one = std::sync::Arc::new(one);
    for index in 0..n {
        let tx = tx.clone();
        let one = std::sync::Arc::clone(&one);
        std::thread::spawn(move || {
            let _ = tx.send((index, one(index)));
        });
    }
    drop(tx);
    let deadline = std::time::Instant::now() + timeout;
    let mut out = Vec::new();
    let mut ok = 0usize;
    let mut failed = 0usize;
    while out.len() < n && ok < majority && failed < majority {
        let rest = deadline.saturating_duration_since(std::time::Instant::now());
        if rest.is_zero() {
            break;
        }
        match rx.recv_timeout(rest) {
            Ok((index, result)) => {
                if result.is_ok() {
                    ok += 1;
                } else {
                    failed += 1;
                }
                out.push((index, result));
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => break,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    out
}

fn connect_timeout(addr: &str, timeout: Duration) -> Result<TcpStream, HdfsError> {
    let mut addrs: Vec<_> = addr
        .to_socket_addrs()
        .map_err(|err| HdfsError::Protocol(format!("cannot resolve {addr}: {err}")))?
        .collect();
    addrs.sort_by_key(|item| !item.is_ipv4());
    let mut last = String::from("no address");
    for item in &addrs {
        match TcpStream::connect_timeout(item, timeout) {
            Ok(stream) => {
                let _ = stream.set_nodelay(true);
                let _ = stream.set_read_timeout(Some(timeout));
                let _ = stream.set_write_timeout(Some(timeout));
                return Ok(stream);
            }
            Err(err) => last = err.to_string(),
        }
    }
    Err(HdfsError::Protocol(format!(
        "cannot reach journal {addr}: {last}"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use hdfs_proto::vendor::hadoop::hdfs::{RemoteEditLogManifestProto, RemoteEditLogProto};

    struct Fake {
        methods: Vec<String>,
        http_ports: Vec<u16>,
        http_paths: Vec<String>,
        fail_journaled: bool,
        body: Vec<u8>,
    }

    impl JournalRead for Fake {
        fn rpc(
            &mut self,
            _index: usize,
            method: &str,
            _request: &[u8],
        ) -> Result<Vec<u8>, HdfsError> {
            self.methods.push(method.to_string());
            if !READ_RPC.contains(&method) {
                return Err(HdfsError::Protocol(format!("write rpc {method}")));
            }
            if method == "getJournaledEdits" {
                if self.fail_journaled {
                    return Err(HdfsError::Protocol("cache miss".into()));
                }
                return Ok(GetJournaledEditsResponseProto {
                    txn_count: 0,
                    edit_log: None,
                }
                .encode_to_vec());
            }
            Ok(GetEditLogManifestResponseProto {
                manifest: RemoteEditLogManifestProto {
                    logs: vec![RemoteEditLogProto {
                        start_tx_id: 1,
                        end_tx_id: 1,
                        is_in_progress: Some(false),
                    }],
                    committed_txn_id: Some(1),
                },
                http_port: 8480,
                from_url: None,
            }
            .encode_to_vec())
        }

        fn http(&mut self, _index: usize, port: u16, path: &str) -> Result<Vec<u8>, HdfsError> {
            self.http_ports.push(port);
            self.http_paths.push(path.to_string());
            Ok(self.body.clone())
        }
    }

    fn chip() -> QuorumUri {
        parse_quorum("qjournal://192.168.1.44:8485;192.168.1.46:8485;192.168.1.49:8485/chip-hdfs")
            .unwrap()
    }

    fn assert_reads_only(methods: &[String]) {
        assert!(!methods.is_empty());
        for method in methods {
            assert!(
                READ_RPC.contains(&method.as_str()),
                "standby called {method}, which is not a read of the edit log"
            );
        }
    }

    #[test]
    fn the_chip_uri_is_three_rpc_loggers() {
        let uri = chip();
        assert_eq!(uri.journal_id, "chip-hdfs");
        assert_eq!(
            uri.loggers,
            vec![
                Logger {
                    host: "192.168.1.44".into(),
                    rpc_port: 8485
                },
                Logger {
                    host: "192.168.1.46".into(),
                    rpc_port: 8485
                },
                Logger {
                    host: "192.168.1.49".into(),
                    rpc_port: 8485
                },
            ]
        );
    }

    #[test]
    fn a_finalized_manifest_uses_http_and_no_write_rpc() {
        let uri = chip();
        let mut fake = Fake {
            methods: Vec::new(),
            http_ports: Vec::new(),
            http_paths: Vec::new(),
            fail_journaled: false,
            body: b"segment".to_vec(),
        };
        let tail = select_input_streams(&uri, 1, "-67:7:1:CID", false, &mut fake).unwrap();
        assert_reads_only(&fake.methods);
        assert!(fake
            .methods
            .iter()
            .all(|method| method == "getEditLogManifest"));
        assert_eq!(fake.methods.len(), 3);
        assert!(fake.http_ports.iter().all(|port| *port == 8480));
        assert!(fake.http_paths.iter().any(|path| {
            path.starts_with("/getJournal?")
                && path.contains("jid=chip-hdfs")
                && path.contains("segmentTxId=1")
                && path.contains("inProgressOk=false")
        }));
        assert_eq!(tail.limit, 1);
        assert_eq!(tail.segments.len(), 1);
        assert_eq!(tail.segments[0].bytes, b"segment");
    }

    #[test]
    fn in_progress_rpc_failure_falls_back_without_a_write() {
        let uri = chip();
        let mut fake = Fake {
            methods: Vec::new(),
            http_ports: Vec::new(),
            http_paths: Vec::new(),
            fail_journaled: true,
            body: b"segment".to_vec(),
        };
        let tail = select_input_streams(&uri, 1, "-67:7:1:CID", true, &mut fake).unwrap();
        assert_reads_only(&fake.methods);
        assert!(fake
            .methods
            .iter()
            .any(|method| method == "getJournaledEdits"));
        assert!(fake
            .methods
            .iter()
            .any(|method| method == "getEditLogManifest"));
        assert_eq!(tail.limit, 1);
    }

    /// One logger sleeps past the timeout. A majority of the others answer
    /// immediately. `waitForWriteQuorum` returns on that majority
    /// (`AsyncLoggerSet.java` 128-131), so the pass stays inside the timeout.
    #[test]
    fn an_unreachable_journal_does_not_stall_past_the_quorum_timeout() {
        let timeout = Duration::from_secs(2);
        let started = std::time::Instant::now();
        let answers = collect_until_majority(3, 2, timeout, |index| {
            if index == 0 {
                std::thread::sleep(Duration::from_secs(1));
                return Err(HdfsError::Protocol("journal down".into()));
            }
            Ok(index)
        });
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_millis(500),
            "quorum waited {elapsed:?}, longer than a majority of live journals"
        );
        assert!(
            elapsed < timeout,
            "quorum waited {elapsed:?} past {timeout:?}"
        );
        let ok = answers.iter().filter(|(_, result)| result.is_ok()).count();
        assert!(ok >= 2, "{answers:?}");
    }
}
