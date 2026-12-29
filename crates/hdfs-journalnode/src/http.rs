//! Journal HTTP.
//!
//! A Java NameNode streams a segment with `GET /getJournal`. Recovery copies
//! that same URL. The response body is the edit file, header included.
//!
//! Operator endpoints:
//! - `/` and `/journalnode.html`: lightweight dark-editorial status UI
//! - `/jmx` (with optional `?qry=` Hadoop ObjectName filter)
//! - `/prom` and `/metrics`: Prometheus text format

use std::fmt::Write as FmtWrite;
use std::fs::File;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use hdfs_proto::HdfsError;
use tracing::debug;

use crate::service::{JournalSnapshot, Node, NodeSnapshot};
use crate::storage::io_err;

const MAX_JN_HTTP_CONNECTIONS: usize = 64;
const MAX_JN_HTTP_PER_IP: usize = 16;
const JN_HTTP_PRE_AUTH_TIMEOUT: Duration = Duration::from_secs(5);
const JN_HTTP_IO_TIMEOUT: Duration = Duration::from_secs(60);
/// Default recovered-segment cap: 64 GiB. 0 means unlimited.
/// Configurable with `dfs.journalnode.recovery.max-bytes`.
const DEFAULT_MAX_RECOVERY_SEGMENT_BYTES: u64 = 64 * 1024 * 1024 * 1024;
static MAX_RECOVERY_SEGMENT_BYTES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(DEFAULT_MAX_RECOVERY_SEGMENT_BYTES);

pub(crate) fn set_max_recovery_segment_bytes(limit: u64) {
    MAX_RECOVERY_SEGMENT_BYTES.store(limit, std::sync::atomic::Ordering::Release);
}

fn max_recovery_segment_bytes() -> u64 {
    MAX_RECOVERY_SEGMENT_BYTES.load(std::sync::atomic::Ordering::Acquire)
}

struct HttpConnLimiter {
    state: std::sync::Mutex<(usize, std::collections::HashMap<std::net::IpAddr, usize>)>,
}

impl HttpConnLimiter {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: std::sync::Mutex::new((0, std::collections::HashMap::new())),
        })
    }

    fn try_acquire(self: &Arc<Self>, ip: std::net::IpAddr) -> Option<HttpConnPermit> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if guard.0 >= MAX_JN_HTTP_CONNECTIONS {
            return None;
        }
        let per_ip = guard.1.get(&ip).copied().unwrap_or(0);
        if per_ip >= MAX_JN_HTTP_PER_IP {
            return None;
        }
        guard.0 += 1;
        *guard.1.entry(ip).or_insert(0) += 1;
        Some(HttpConnPermit {
            limiter: Arc::clone(self),
            ip,
        })
    }
}

struct HttpConnPermit {
    limiter: Arc<HttpConnLimiter>,
    ip: std::net::IpAddr,
}

impl Drop for HttpConnPermit {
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

// java: Journal.syncLog
pub(crate) fn serve(listener: TcpListener, node: Arc<Node>) {
    let limiter = HttpConnLimiter::new();
    for conn in listener.incoming() {
        let Ok(stream) = conn else {
            continue;
        };
        let ip = stream
            .peer_addr()
            .map(|a| a.ip())
            .unwrap_or_else(|_| std::net::IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED));
        let Some(permit) = limiter.try_acquire(ip) else {
            debug!(%ip, "journal http connection limit reached; dropping");
            drop(stream);
            continue;
        };
        let node = Arc::clone(&node);
        let _ = std::thread::Builder::new()
            .name("jn-http".into())
            .spawn(move || {
                let _permit = permit;
                if let Err(err) = serve_stream(stream, &node) {
                    debug!(%err, "journal http closed");
                }
            });
    }
}

fn serve_stream(mut stream: TcpStream, node: &Node) -> Result<(), HdfsError> {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(JN_HTTP_PRE_AUTH_TIMEOUT));
    let _ = stream.set_write_timeout(Some(JN_HTTP_IO_TIMEOUT));
    let mut header = Vec::new();
    let mut buf = [0u8; 1024];
    loop {
        if header.len() > 16 * 1024 {
            return write_status(&mut stream, 400, b"header too large");
        }
        let n = stream
            .read(&mut buf)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        if n == 0 {
            return Ok(());
        }
        header.extend_from_slice(&buf[..n]);
        if header.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    let text = String::from_utf8_lossy(&header);
    let line = text.lines().next().unwrap_or("");
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    if method != "GET" && method != "HEAD" {
        return write_status(&mut stream, 405, b"method not allowed");
    }
    let head_only = method == "HEAD";
    let Some((path, query)) = split_target(target) else {
        return write_status(&mut stream, 400, b"bad request target");
    };
    match path {
        "/getJournal" => {
            if head_only {
                return write_status(&mut stream, 405, b"method not allowed");
            }
            let _ = stream.set_read_timeout(Some(JN_HTTP_IO_TIMEOUT));
            serve_get_journal(&mut stream, node, target, query, &text)
        }
        "/" | "/journalnode.html" => {
            let snap = node.snapshot();
            let proc_sample = read_process_sample();
            let html = render_html(&snap, proc_sample);
            write_response(
                &mut stream,
                200,
                "text/html; charset=utf-8",
                html.as_bytes(),
                head_only,
            )
        }
        "/jmx" => {
            let snap = node.snapshot();
            let proc_sample = read_process_sample();
            let qry = query_param(query, "qry");
            let body = render_jmx(&snap, proc_sample, qry.as_deref());
            write_response(
                &mut stream,
                200,
                "application/json; charset=utf-8",
                body.as_bytes(),
                head_only,
            )
        }
        "/prom" | "/metrics" => {
            let snap = node.snapshot();
            let proc_sample = read_process_sample();
            let body = render_prometheus(&snap, proc_sample);
            write_response(
                &mut stream,
                200,
                "text/plain; version=0.0.4; charset=utf-8",
                body.as_bytes(),
                head_only,
            )
        }
        _ => write_status(&mut stream, 404, b"not found"),
    }
}

fn find_http_header<'a>(headers_text: &'a str, name: &str) -> Option<&'a str> {
    for line in headers_text.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case(name) {
                return Some(v.trim());
            }
        }
    }
    None
}

fn serve_get_journal(
    stream: &mut TcpStream,
    node: &Node,
    target: &str,
    query: &str,
    headers_text: &str,
) -> Result<(), HdfsError> {
    let Some(jid) = query_param(query, "jid") else {
        return write_status(stream, 400, b"missing jid");
    };
    if node.security.requires_pqe() {
        let Some(trust) = node.security.trust.as_deref() else {
            return write_status(stream, 403, b"PQE trust store is not configured");
        };
        let Some(auth_hdr) = find_http_header(headers_text, hdfs_pqe::PQE_AUTH_HEADER) else {
            return write_status(stream, 401, b"PQE authentication required for /getJournal");
        };
        let empty_digest = hdfs_pqe::body_sha512_hex(&[]);
        let binding =
            match hdfs_pqe::verify_http_request(trust, auth_hdr, "GET", target, &empty_digest) {
                Ok(b) => b,
                Err(_) => {
                    return write_status(stream, 401, b"invalid PQE HTTP authentication");
                }
            };
        let role_ok = binding.has_role(hdfs_pqe::PeerRole::NameNode)
            || binding.has_role(hdfs_pqe::PeerRole::JournalNode);
        if !role_ok || !binding.matches_namespace(&jid) {
            return write_status(
                stream,
                403,
                b"peer is not authorized for /getJournal on this namespace",
            );
        }
    }
    let Some(txid) = query_param(query, "segmentTxId").and_then(|value| value.parse::<u64>().ok())
    else {
        return write_status(stream, 400, b"missing segmentTxId");
    };
    let in_progress_ok = query_param(query, "inProgressOk").as_deref() != Some("false");
    let storage_info = query_param(query, "storageInfo");
    let mut input = match node.journal_segment(&jid, txid, in_progress_ok, storage_info.as_deref())
    {
        Ok(file) => file,
        Err(crate::service::SegmentLookup::NotFound) => {
            return write_status(stream, 404, b"no such segment");
        }
        Err(crate::service::SegmentLookup::Forbidden) => {
            return write_status(stream, 403, b"storage info does not match this journal");
        }
        Err(crate::service::SegmentLookup::Failed(err)) => {
            return write_status(stream, 400, err.to_string().as_bytes());
        }
    };
    let label = Path::new("current");
    let len = input.metadata().map_err(|err| io_err(label, &err))?.len();
    let status = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {len}\r\nConnection: close\r\n\r\n"
    );
    stream
        .write_all(status.as_bytes())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let mut left = len;
    let mut buf = [0u8; 8192];
    while left > 0 {
        let n = usize::try_from(left.min(buf.len() as u64)).unwrap_or(buf.len());
        let got = input
            .read(&mut buf[..n])
            .map_err(|err| io_err(label, &err))?;
        if got == 0 {
            break;
        }
        stream
            .write_all(&buf[..got])
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        left -= got as u64;
    }
    stream
        .flush()
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(())
}

#[derive(Clone, Copy, Debug, Default)]
struct ProcessSample {
    rss_bytes: u64,
    threads: u64,
}

fn read_process_sample() -> ProcessSample {
    let mut sample = ProcessSample::default();
    if let Ok(text) = std::fs::read_to_string("/proc/self/status") {
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                sample.rss_bytes = rest
                    .split_whitespace()
                    .next()
                    .and_then(|n| n.parse::<u64>().ok())
                    .unwrap_or(0)
                    .saturating_mul(1024);
            } else if let Some(rest) = line.strip_prefix("Threads:") {
                sample.threads = rest.trim().parse().unwrap_or(0);
            }
        }
    }
    sample
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let v = bytes as f64;
    if v >= GIB {
        format!("{:.2} GiB", v / GIB)
    } else if v >= MIB {
        format!("{:.2} MiB", v / MIB)
    } else if v >= KIB {
        format!("{:.2} KiB", v / KIB)
    } else {
        format!("{bytes} B")
    }
}

fn format_uptime(secs: u64) -> String {
    if secs < 60 {
        format!("{secs} s")
    } else if secs < 3600 {
        let m = secs / 60;
        let s = secs % 60;
        format!("{m} m {s} s")
    } else {
        let h = secs / 3600;
        let m = (secs % 3600) / 60;
        let s = secs % 60;
        format!("{h} h {m} m {s} s")
    }
}

fn render_jmx(snap: &NodeSnapshot, proc_sample: ProcessSample, qry: Option<&str>) -> String {
    let mut beans = Vec::new();

    // Hadoop:service=JournalNode,name=JournalNodeInfo (JournalNodeMXBean.java)
    let mut status_entries = String::from("{");
    let mut cluster_ids = String::from("[");
    let mut storage_infos = String::from("[");
    for (idx, j) in snap.journals.iter().enumerate() {
        if idx > 0 {
            status_entries.push(',');
            cluster_ids.push(',');
            storage_infos.push(',');
        }
        let _ = write!(
            status_entries,
            "\"{}\":{{\"Formatted\":\"{}\"}}",
            json_escape(&j.journal_id),
            j.formatted
        );
        let _ = write!(cluster_ids, "\"{}\"", json_escape(&j.cluster_id));
        let _ = write!(
            storage_infos,
            "\"{}:{}:{}:{}\"",
            j.layout_version,
            j.namespace_id,
            j.ctime,
            json_escape(&j.cluster_id)
        );
    }
    status_entries.push('}');
    cluster_ids.push(']');
    storage_infos.push(']');

    let host_and_port = format!("{}:{}", snap.hostname, snap.http_port);
    beans.push(format!(
        concat!(
            "{{\"name\":\"Hadoop:service=JournalNode,name=JournalNodeInfo\",",
            "\"modelerType\":\"org.apache.hadoop.hdfs.qjournal.server.JournalNode\",",
            "\"JournalsStatus\":\"{status}\",",
            "\"HostAndPort\":\"{host_port}\",",
            "\"ClusterIds\":{clusters},",
            "\"Version\":\"3.5.0, rhdfs-rs\",",
            "\"JNStartedTimeInMillis\":{started},",
            "\"UptimeSecs\":{uptime},",
            "\"StorageDir\":\"{dir}\",",
            "\"StorageCapacityBytes\":{cap},",
            "\"StorageUsedBytes\":{used},",
            "\"StorageAvailableBytes\":{avail},",
            "\"StorageInfos\":{infos}}}"
        ),
        status = json_escape(&status_entries),
        host_port = json_escape(&host_and_port),
        clusters = cluster_ids,
        started = snap.started_ms,
        uptime = snap.uptime_secs,
        dir = json_escape(&snap.storage_dir),
        cap = snap.disk_total_bytes,
        used = snap.disk_used_bytes,
        avail = snap.disk_avail_bytes,
        infos = storage_infos,
    ));

    // Hadoop:service=JournalNode,name=JvmMetrics
    let rss_mib = proc_sample.rss_bytes as f64 / (1024.0 * 1024.0);
    beans.push(format!(
        concat!(
            "{{\"name\":\"Hadoop:service=JournalNode,name=JvmMetrics\",",
            "\"modelerType\":\"JvmMetrics\",",
            "\"tag.Context\":\"jvm\",",
            "\"tag.ProcessName\":\"JournalNode\",",
            "\"tag.Hostname\":\"{host}\",",
            "\"MemHeapUsedM\":{rss_mib:.2},",
            "\"MemNonHeapUsedM\":0.00,",
            "\"RssMiB\":{rss_mib:.2},",
            "\"RssBytes\":{rss_bytes},",
            "\"ThreadsRunnable\":{threads}}}"
        ),
        host = json_escape(&snap.hostname),
        rss_mib = rss_mib,
        rss_bytes = proc_sample.rss_bytes,
        threads = proc_sample.threads,
    ));

    // One Hadoop:service=JournalNode,name=Journal-<jid> bean per journal (JournalMetrics.java)
    for j in &snap.journals {
        let finalized = j.segments.iter().filter(|s| !s.in_progress).count();
        let in_progress = j.segments.iter().filter(|s| s.in_progress).count();
        let total_seg_bytes: u64 = j.segments.iter().map(|s| s.size_bytes).sum();
        beans.push(format!(
            concat!(
                "{{\"name\":\"Hadoop:service=JournalNode,name=Journal-{jid}\",",
                "\"modelerType\":\"JournalNode\",",
                "\"tag.Context\":\"dfs\",",
                "\"tag.JournalId\":\"{jid}\",",
                "\"tag.Hostname\":\"{host}\",",
                "\"Formatted\":{formatted},",
                "\"ClusterId\":\"{cluster}\",",
                "\"NamespaceId\":{ns},",
                "\"LayoutVersion\":{layout},",
                "\"LastPromisedEpoch\":{promised},",
                "\"LastWriterEpoch\":{writer},",
                "\"CommittedTxId\":{committed},",
                "\"LastWrittenTxId\":{highest},",
                "\"CurrentLagTxns\":{lag},",
                "\"Syncs60sNumOps\":{syncs},",
                "\"Syncs60s50thPercentileLatencyMicros\":{sync_p50},",
                "\"Syncs60s99thPercentileLatencyMicros\":{sync_p99},",
                "\"BatchesWritten\":{batches},",
                "\"TxnsWritten\":{txns},",
                "\"BytesWritten\":{bytes},",
                "\"LastJournalTimestamp\":{ts},",
                "\"FinalizedSegmentCount\":{finalized},",
                "\"InProgressSegmentCount\":{in_progress},",
                "\"TotalSegmentBytes\":{seg_bytes},",
                "\"StorageDir\":\"{dir}\"}}"
            ),
            jid = json_escape(&j.journal_id),
            host = json_escape(&snap.hostname),
            formatted = j.formatted,
            cluster = json_escape(&j.cluster_id),
            ns = j.namespace_id,
            layout = j.layout_version,
            promised = j.last_promised_epoch,
            writer = j.last_writer_epoch,
            committed = j.committed_txid,
            highest = j.highest_txid,
            lag = j.current_lag_txns,
            syncs = j.syncs_60s_num_ops,
            sync_p50 = j.syncs_60s_p50_micros,
            sync_p99 = j.syncs_60s_p99_micros,
            batches = j.batches_written,
            txns = j.txns_written,
            bytes = j.bytes_written,
            ts = j.last_journal_timestamp_ms,
            finalized = finalized,
            in_progress = in_progress,
            seg_bytes = total_seg_bytes,
            dir = json_escape(&j.storage_dir),
        ));
    }

    let filtered: Vec<&String> = match qry {
        Some(pattern) if !pattern.is_empty() => beans
            .iter()
            .filter(|bean| bean_matches(bean, pattern))
            .collect(),
        _ => beans.iter().collect(),
    };

    let mut out = String::from("{\"beans\":[");
    for (idx, bean) in filtered.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(bean);
    }
    out.push_str("]}");
    out
}

fn render_prometheus(snap: &NodeSnapshot, proc_sample: ProcessSample) -> String {
    let mut out = String::with_capacity(2048);
    let host = prom_escape(&snap.hostname);

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_uptime_seconds JournalNode uptime in seconds"
    );
    let _ = writeln!(out, "# TYPE hdfs_journalnode_uptime_seconds gauge");
    let _ = writeln!(
        out,
        "hdfs_journalnode_uptime_seconds{{hostname=\"{host}\"}} {}",
        snap.uptime_secs
    );

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_process_resident_memory_bytes Resident memory in bytes"
    );
    let _ = writeln!(
        out,
        "# TYPE hdfs_journalnode_process_resident_memory_bytes gauge"
    );
    let _ = writeln!(
        out,
        "hdfs_journalnode_process_resident_memory_bytes{{hostname=\"{host}\"}} {}",
        proc_sample.rss_bytes
    );

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_storage_capacity_bytes Storage filesystem capacity in bytes"
    );
    let _ = writeln!(out, "# TYPE hdfs_journalnode_storage_capacity_bytes gauge");
    let _ = writeln!(
        out,
        "hdfs_journalnode_storage_capacity_bytes{{hostname=\"{host}\"}} {}",
        snap.disk_total_bytes
    );

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_storage_used_bytes Storage filesystem used bytes"
    );
    let _ = writeln!(out, "# TYPE hdfs_journalnode_storage_used_bytes gauge");
    let _ = writeln!(
        out,
        "hdfs_journalnode_storage_used_bytes{{hostname=\"{host}\"}} {}",
        snap.disk_used_bytes
    );

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_storage_available_bytes Storage filesystem available bytes"
    );
    let _ = writeln!(out, "# TYPE hdfs_journalnode_storage_available_bytes gauge");
    let _ = writeln!(
        out,
        "hdfs_journalnode_storage_available_bytes{{hostname=\"{host}\"}} {}",
        snap.disk_avail_bytes
    );

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_journal_formatted Whether the journal is formatted (1=yes, 0=no)"
    );
    let _ = writeln!(out, "# TYPE hdfs_journalnode_journal_formatted gauge");
    for j in &snap.journals {
        let jid = prom_escape(&j.journal_id);
        let _ = writeln!(
            out,
            "hdfs_journalnode_journal_formatted{{journal_id=\"{jid}\",hostname=\"{host}\"}} {}",
            u8::from(j.formatted)
        );
    }

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_journal_last_promised_epoch Last promised writer epoch"
    );
    let _ = writeln!(
        out,
        "# TYPE hdfs_journalnode_journal_last_promised_epoch gauge"
    );
    for j in &snap.journals {
        let jid = prom_escape(&j.journal_id);
        let _ = writeln!(
            out,
            "hdfs_journalnode_journal_last_promised_epoch{{journal_id=\"{jid}\",hostname=\"{host}\"}} {}",
            j.last_promised_epoch
        );
    }

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_journal_last_writer_epoch Last active writer epoch"
    );
    let _ = writeln!(
        out,
        "# TYPE hdfs_journalnode_journal_last_writer_epoch gauge"
    );
    for j in &snap.journals {
        let jid = prom_escape(&j.journal_id);
        let _ = writeln!(
            out,
            "hdfs_journalnode_journal_last_writer_epoch{{journal_id=\"{jid}\",hostname=\"{host}\"}} {}",
            j.last_writer_epoch
        );
    }

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_journal_committed_txid Highest committed transaction id"
    );
    let _ = writeln!(out, "# TYPE hdfs_journalnode_journal_committed_txid gauge");
    for j in &snap.journals {
        let jid = prom_escape(&j.journal_id);
        let _ = writeln!(
            out,
            "hdfs_journalnode_journal_committed_txid{{journal_id=\"{jid}\",hostname=\"{host}\"}} {}",
            j.committed_txid
        );
    }

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_journal_last_written_txid Highest written transaction id"
    );
    let _ = writeln!(
        out,
        "# TYPE hdfs_journalnode_journal_last_written_txid gauge"
    );
    for j in &snap.journals {
        let jid = prom_escape(&j.journal_id);
        let _ = writeln!(
            out,
            "hdfs_journalnode_journal_last_written_txid{{journal_id=\"{jid}\",hostname=\"{host}\"}} {}",
            j.highest_txid
        );
    }

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_journal_current_lag_txns Transactions behind committed txid"
    );
    let _ = writeln!(
        out,
        "# TYPE hdfs_journalnode_journal_current_lag_txns gauge"
    );
    for j in &snap.journals {
        let jid = prom_escape(&j.journal_id);
        let _ = writeln!(
            out,
            "hdfs_journalnode_journal_current_lag_txns{{journal_id=\"{jid}\",hostname=\"{host}\"}} {}",
            j.current_lag_txns
        );
    }

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_journal_batches_written_total Total edit batches written"
    );
    let _ = writeln!(
        out,
        "# TYPE hdfs_journalnode_journal_batches_written_total counter"
    );
    for j in &snap.journals {
        let jid = prom_escape(&j.journal_id);
        let _ = writeln!(
            out,
            "hdfs_journalnode_journal_batches_written_total{{journal_id=\"{jid}\",hostname=\"{host}\"}} {}",
            j.batches_written
        );
    }

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_journal_txns_written_total Total transactions written"
    );
    let _ = writeln!(
        out,
        "# TYPE hdfs_journalnode_journal_txns_written_total counter"
    );
    for j in &snap.journals {
        let jid = prom_escape(&j.journal_id);
        let _ = writeln!(
            out,
            "hdfs_journalnode_journal_txns_written_total{{journal_id=\"{jid}\",hostname=\"{host}\"}} {}",
            j.txns_written
        );
    }

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_journal_bytes_written_total Total edit bytes written"
    );
    let _ = writeln!(
        out,
        "# TYPE hdfs_journalnode_journal_bytes_written_total counter"
    );
    for j in &snap.journals {
        let jid = prom_escape(&j.journal_id);
        let _ = writeln!(
            out,
            "hdfs_journalnode_journal_bytes_written_total{{journal_id=\"{jid}\",hostname=\"{host}\"}} {}",
            j.bytes_written
        );
    }

    let sync_series = [
        (
            "hdfs_journalnode_journal_syncs_60s_num_ops",
            "Journal syncs recorded (Syncs60sNumOps, count)",
            "counter",
        ),
        (
            "hdfs_journalnode_journal_syncs_60s_p50_latency_micros",
            "Journal sync latency 50th percentile (Syncs60s50thPercentileLatencyMicros, microseconds)",
            "gauge",
        ),
        (
            "hdfs_journalnode_journal_syncs_60s_p99_latency_micros",
            "Journal sync latency 99th percentile (Syncs60s99thPercentileLatencyMicros, microseconds)",
            "gauge",
        ),
    ];
    for (idx, (metric, help, kind)) in sync_series.iter().enumerate() {
        let _ = writeln!(out, "# HELP {metric} {help}");
        let _ = writeln!(out, "# TYPE {metric} {kind}");
        for j in &snap.journals {
            let jid = prom_escape(&j.journal_id);
            let val = match idx {
                0 => j.syncs_60s_num_ops,
                1 => j.syncs_60s_p50_micros,
                _ => j.syncs_60s_p99_micros,
            };
            let _ = writeln!(
                out,
                "{metric}{{journal_id=\"{jid}\",hostname=\"{host}\"}} {val}"
            );
        }
    }

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_journal_segments_finalized Number of finalized edit segments"
    );
    let _ = writeln!(
        out,
        "# TYPE hdfs_journalnode_journal_segments_finalized gauge"
    );
    for j in &snap.journals {
        let jid = prom_escape(&j.journal_id);
        let count = j.segments.iter().filter(|s| !s.in_progress).count();
        let _ = writeln!(
            out,
            "hdfs_journalnode_journal_segments_finalized{{journal_id=\"{jid}\",hostname=\"{host}\"}} {count}"
        );
    }

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_journal_segments_in_progress Number of in-progress edit segments"
    );
    let _ = writeln!(
        out,
        "# TYPE hdfs_journalnode_journal_segments_in_progress gauge"
    );
    for j in &snap.journals {
        let jid = prom_escape(&j.journal_id);
        let count = j.segments.iter().filter(|s| s.in_progress).count();
        let _ = writeln!(
            out,
            "hdfs_journalnode_journal_segments_in_progress{{journal_id=\"{jid}\",hostname=\"{host}\"}} {count}"
        );
    }

    let _ = writeln!(
        out,
        "# HELP hdfs_journalnode_journal_segments_bytes Total bytes across all edit segments"
    );
    let _ = writeln!(out, "# TYPE hdfs_journalnode_journal_segments_bytes gauge");
    for j in &snap.journals {
        let jid = prom_escape(&j.journal_id);
        let total: u64 = j.segments.iter().map(|s| s.size_bytes).sum();
        let _ = writeln!(
            out,
            "hdfs_journalnode_journal_segments_bytes{{journal_id=\"{jid}\",hostname=\"{host}\"}} {total}"
        );
    }

    out
}

fn render_html(snap: &NodeSnapshot, proc_sample: ProcessSample) -> String {
    let rss_mib = proc_sample.rss_bytes as f64 / (1024.0 * 1024.0);
    let disk_pct = if snap.disk_total_bytes > 0 {
        (snap.disk_used_bytes as f64 / snap.disk_total_bytes as f64) * 100.0
    } else {
        0.0
    };
    let uptime = format_uptime(snap.uptime_secs);
    let mut journal_rows = String::new();
    let mut segment_sections = String::new();

    if snap.journals.is_empty() {
        journal_rows.push_str(
            "<tr><td colspan=\"9\" class=\"muted\">No formatted journals opened yet.</td></tr>",
        );
    } else {
        for j in &snap.journals {
            render_journal_row(&mut journal_rows, j);
            render_segment_section(&mut segment_sections, j);
        }
    }

    format!(
        r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>JournalNode — {host}:{port}</title>
<style>
:root {{
  --bg: #0e1116;
  --panel: #161b22;
  --border: #262d38;
  --text: #e6edf3;
  --muted: #8b949e;
  --accent: #f0a830;
  --ok: #3fb950;
  --warn: #d29922;
}}
* {{ box-sizing: border-box; }}
body {{
  margin: 0;
  background: var(--bg);
  color: var(--text);
  font-family: ui-sans-serif, system-ui, -apple-system, sans-serif;
  font-size: 14px;
  line-height: 1.5;
}}
.wrap {{ max-width: 1120px; margin: 0 auto; padding: 24px 20px 48px; }}
header {{
  display: flex; flex-wrap: wrap; align-items: baseline; justify-content: space-between;
  border-bottom: 1px solid var(--border); padding-bottom: 14px; margin-bottom: 20px;
}}
h1 {{ margin: 0; font-size: 20px; font-weight: 600; letter-spacing: -0.01em; }}
.sub {{ color: var(--muted); font-size: 13px; }}
nav a {{
  color: var(--accent); text-decoration: none; margin-left: 16px; font-size: 13px;
}}
nav a:hover {{ text-decoration: underline; }}
.cards {{
  display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
  gap: 12px; margin-bottom: 24px;
}}
.card {{
  background: var(--panel); border: 1px solid var(--border); border-radius: 6px;
  padding: 14px 16px;
}}
.card .k {{ color: var(--muted); font-size: 11px; text-transform: uppercase; letter-spacing: 0.06em; }}
.card .v {{ font-size: 18px; font-weight: 600; margin-top: 4px; font-variant-numeric: tabular-nums; }}
.card .s {{ color: var(--muted); font-size: 12px; margin-top: 2px; word-break: break-all; }}
h2 {{ font-size: 15px; font-weight: 600; margin: 24px 0 10px; }}
table {{
  width: 100%; border-collapse: collapse; background: var(--panel);
  border: 1px solid var(--border); border-radius: 6px; overflow: hidden;
}}
th, td {{
  text-align: left; padding: 9px 12px; border-bottom: 1px solid var(--border);
  font-variant-numeric: tabular-nums;
}}
th {{ color: var(--muted); font-size: 11px; text-transform: uppercase; letter-spacing: 0.05em; }}
tr:last-child td {{ border-bottom: none; }}
.num {{ text-align: right; }}
.mono {{ font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 12px; }}
.pill {{
  display: inline-block; padding: 2px 8px; border-radius: 10px; font-size: 11px; font-weight: 600;
}}
.pill.ok {{ background: rgba(63,185,80,0.16); color: var(--ok); }}
.pill.warn {{ background: rgba(210,153,34,0.18); color: var(--warn); }}
.muted {{ color: var(--muted); }}
footer {{ margin-top: 28px; color: var(--muted); font-size: 12px; display: flex; justify-content: space-between; }}
</style>
</head>
<body>
<div class="wrap">
  <header>
    <div>
      <h1>HDFS JournalNode</h1>
      <div class="sub mono">{host}:{port} &middot; Hadoop 3.5.0 compatible (hdfs-rs)</div>
    </div>
    <nav>
      <a href="/journalnode.html">Overview</a>
      <a href="/jmx">JMX</a>
      <a href="/prom">Prometheus</a>
      <a href="/metrics">Metrics</a>
    </nav>
  </header>

  <section class="cards">
    <div class="card">
      <div class="k">Uptime</div>
      <div class="v">{uptime}</div>
      <div class="s">Started {started_ms} ms (epoch)</div>
    </div>
    <div class="card">
      <div class="k">Resident Memory</div>
      <div class="v">{rss_mib:.2} MiB</div>
      <div class="s">{threads} threads</div>
    </div>
    <div class="card">
      <div class="k">Disk Usage</div>
      <div class="v">{disk_pct:.1}%</div>
      <div class="s">{disk_used} used / {disk_total} total ({disk_avail} free)</div>
    </div>
    <div class="card">
      <div class="k">Storage Directory</div>
      <div class="v">{journal_count} journals</div>
      <div class="s mono">{storage_dir}</div>
    </div>
  </section>

  <h2>Journals</h2>
  <table>
    <thead>
      <tr>
        <th>Journal ID</th>
        <th>State</th>
        <th class="num">Promised Epoch</th>
        <th class="num">Writer Epoch</th>
        <th class="num">Committed TxID</th>
        <th class="num">Highest TxID</th>
        <th class="num">Lag</th>
        <th class="num">Written</th>
        <th>Storage</th>
      </tr>
    </thead>
    <tbody>
      {journal_rows}
    </tbody>
  </table>

  {segment_sections}

  <footer>
    <span>Endpoints: /getJournal &middot; /jmx &middot; /prom &middot; /metrics</span>
    <span><a href="/journalnode.html" style="color:var(--accent);text-decoration:none;">Refresh</a></span>
  </footer>
</div>
</body>
</html>
"#,
        host = html_escape(&snap.hostname),
        port = snap.http_port,
        uptime = html_escape(&uptime),
        started_ms = snap.started_ms,
        rss_mib = rss_mib,
        threads = proc_sample.threads,
        disk_pct = disk_pct,
        disk_used = format_bytes(snap.disk_used_bytes),
        disk_total = format_bytes(snap.disk_total_bytes),
        disk_avail = format_bytes(snap.disk_avail_bytes),
        journal_count = snap.journals.len(),
        storage_dir = html_escape(&snap.storage_dir),
        journal_rows = journal_rows,
        segment_sections = segment_sections,
    )
}

fn render_journal_row(out: &mut String, j: &JournalSnapshot) {
    let state_pill = if j.formatted {
        "<span class=\"pill ok\">Formatted</span>"
    } else {
        "<span class=\"pill warn\">Unformatted</span>"
    };
    let _ = write!(
        out,
        "<tr><td class=\"mono\">{}</td><td>{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{} txns</td><td class=\"num\">{} ({} txns)</td><td class=\"mono\">{}</td></tr>",
        html_escape(&j.journal_id),
        state_pill,
        j.last_promised_epoch,
        j.last_writer_epoch,
        j.committed_txid,
        j.highest_txid,
        j.current_lag_txns,
        format_bytes(j.bytes_written),
        j.txns_written,
        html_escape(&j.storage_dir),
    );
}

fn render_segment_section(out: &mut String, j: &JournalSnapshot) {
    let total_bytes: u64 = j.segments.iter().map(|s| s.size_bytes).sum();
    let _ = write!(
        out,
        "<h2>Segments &mdash; <span class=\"mono\">{}</span> <span class=\"sub\">({} segments, {})</span></h2>",
        html_escape(&j.journal_id),
        j.segments.len(),
        format_bytes(total_bytes),
    );
    out.push_str(
        "<table><thead><tr><th>Segment File</th><th>State</th><th class=\"num\">Start TxID</th><th class=\"num\">End TxID</th><th class=\"num\">Size</th></tr></thead><tbody>",
    );
    if j.segments.is_empty() {
        out.push_str("<tr><td colspan=\"5\" class=\"muted\">No edit segments stored.</td></tr>");
    } else {
        for seg in &j.segments {
            let state = if seg.in_progress {
                "<span class=\"pill warn\">In-Progress</span>"
            } else {
                "<span class=\"pill ok\">Finalized</span>"
            };
            let end_label = match seg.end_txid {
                Some(end) => end.to_string(),
                None => String::from("open"),
            };
            let _ = write!(
                out,
                "<tr><td class=\"mono\">{}</td><td>{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td></tr>",
                html_escape(&seg.name),
                state,
                seg.start_txid,
                end_label,
                format_bytes(seg.size_bytes),
            );
        }
    }
    out.push_str("</tbody></table>");
}

fn write_response(
    stream: &mut TcpStream,
    code: u16,
    content_type: &str,
    body: &[u8],
    head_only: bool,
) -> Result<(), HdfsError> {
    let reason = match code {
        200 => "OK",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        _ => "Error",
    };
    let header = format!(
        "HTTP/1.1 {code} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream
        .write_all(header.as_bytes())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if !head_only {
        stream
            .write_all(body)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    }
    stream
        .flush()
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(())
}

fn write_status(stream: &mut TcpStream, code: u16, body: &[u8]) -> Result<(), HdfsError> {
    write_response(stream, code, "text/plain", body, false)
}

fn bean_matches(bean: &str, qry: &str) -> bool {
    let name = bean
        .split("\"name\":\"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .unwrap_or("");
    object_name_matches(name, qry)
}

fn object_name_matches(name: &str, qry: &str) -> bool {
    let parts: Vec<&str> = qry.split('*').collect();
    let mut rest = name;
    if !rest.starts_with(parts[0]) {
        return false;
    }
    rest = &rest[parts[0].len()..];
    for (index, part) in parts.iter().enumerate().skip(1) {
        if part.is_empty() {
            if index + 1 == parts.len() {
                return true;
            }
            continue;
        }
        let Some(found) = rest.find(part) else {
            return false;
        };
        rest = &rest[found + part.len()..];
    }
    rest.is_empty() || qry.ends_with('*')
}

fn json_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other => out.push(other),
        }
    }
    out
}

fn prom_escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn html_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn split_target(target: &str) -> Option<(&str, &str)> {
    let target = target.split('#').next().unwrap_or(target);
    match target.split_once('?') {
        Some((path, query)) => Some((path, query)),
        None => Some((target, "")),
    }
}

fn query_param(query: &str, key: &str) -> Option<String> {
    for pair in query.split('&') {
        let Some((name, value)) = pair.split_once('=') else {
            continue;
        };
        if name == key {
            return Some(percent_decode(value));
        }
    }
    None
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).unwrap_or("");
            if let Ok(byte) = u8::from_str_radix(hex, 16) {
                out.push(byte);
                index += 3;
                continue;
            }
        }
        if bytes[index] == b'+' {
            out.push(b' ');
        } else {
            out.push(bytes[index]);
        }
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Download one journal segment. `url` is the `fromURL` a NameNode sends.
pub(crate) fn fetch_segment_file(
    url: &str,
    file: &mut File,
    label: &Path,
) -> Result<(), HdfsError> {
    let (mut stream, pending) = recovery_response(url)?;
    write_body(&mut stream, &pending, file, label)
}

fn recovery_response(url: &str) -> Result<(TcpStream, Vec<u8>), HdfsError> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| HdfsError::InvalidArgument("recovery URL is not http".into()))?;
    if rest.contains('@') {
        return Err(HdfsError::InvalidArgument(
            "recovery URL must not carry user info".into(),
        ));
    }
    let (authority, path) = match rest.split_once('/') {
        Some((authority, path)) => (authority, format!("/{path}")),
        None => {
            return Err(HdfsError::InvalidArgument(
                "recovery URL has no path".into(),
            ))
        }
    };
    if authority.is_empty() || !authority.contains(':') {
        return Err(HdfsError::InvalidArgument(
            "recovery URL needs a host and port".into(),
        ));
    }
    if !path.starts_with("/getJournal?") && path != "/getJournal" {
        return Err(HdfsError::InvalidArgument(
            "recovery URL path must target /getJournal".into(),
        ));
    }
    if let Ok(allowed) = std::env::var("HDFS_JN_RECOVERY_ALLOWLIST") {
        let allowed_hosts: Vec<&str> = allowed
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if !allowed_hosts.is_empty() && !allowed_hosts.contains(&authority) {
            return Err(HdfsError::InvalidArgument(format!(
                "recovery URL authority {authority} is not in HDFS_JN_RECOVERY_ALLOWLIST"
            )));
        }
    }
    // Java builds this URL from the journal hostname
    // (IPCLoggerChannel.buildURLToFetchLogs). That name can resolve to an
    // IPv6 address before the IPv4 address the JournalNode bound. Try each.
    let mut addrs: Vec<SocketAddr> = authority
        .to_socket_addrs()
        .map_err(|err| HdfsError::Protocol(format!("cannot resolve {authority}: {err}")))?
        .collect();
    if addrs.is_empty() {
        return Err(HdfsError::Protocol(format!("cannot resolve {authority}")));
    }
    addrs.sort_by_key(|addr| !addr.is_ipv4());
    let mut last_err = String::from("no address");
    let mut stream = None;
    for addr in &addrs {
        let forbidden_ip = match addr.ip() {
            std::net::IpAddr::V4(v4) => {
                v4.is_link_local() || v4.is_multicast() || v4.is_broadcast() || v4.is_unspecified()
            }
            std::net::IpAddr::V6(v6) => {
                v6.is_multicast() || v6.is_unspecified() || ((v6.segments()[0] & 0xffc0) == 0xfe80)
            }
        };
        if forbidden_ip {
            return Err(HdfsError::InvalidArgument(format!(
                "recovery URL resolved to disallowed address {}",
                addr.ip()
            )));
        }
        match TcpStream::connect_timeout(addr, Duration::from_secs(10)) {
            Ok(connected) => {
                stream = Some(connected);
                break;
            }
            Err(err) => last_err = err.to_string(),
        }
    }
    let mut stream = stream.ok_or_else(|| {
        HdfsError::Protocol(format!("cannot fetch journal from {authority}: {last_err}"))
    })?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(60)));
    let mut auth_line = String::new();
    let sec = hdfs_pqe::current_rpc_security();
    if sec.requires_pqe() {
        if let Some(id) = sec.identity.as_deref() {
            let empty_digest = hdfs_pqe::body_sha512_hex(&[]);
            if let Ok(hdr) = hdfs_pqe::sign_http_request(id, "GET", &path, &empty_digest) {
                auth_line = format!("{}: {hdr}\r\n", hdfs_pqe::PQE_AUTH_HEADER);
            }
        }
    }
    let request =
        format!("GET {path} HTTP/1.1\r\nHost: {authority}\r\n{auth_line}Connection: close\r\n\r\n");
    stream
        .write_all(request.as_bytes())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let (status, pending) = read_http_header(&mut stream)?;
    if status.contains(" 301 ")
        || status.contains(" 302 ")
        || status.contains(" 303 ")
        || status.contains(" 307 ")
        || status.contains(" 308 ")
    {
        return Err(HdfsError::Protocol(format!(
            "journal HTTP redirects are forbidden ({status})"
        )));
    }
    if !status.contains(" 200 ") {
        return Err(HdfsError::Protocol(format!(
            "journal HTTP status is {status}"
        )));
    }
    Ok((stream, pending))
}

fn write_body(
    stream: &mut TcpStream,
    pending: &[u8],
    file: &mut File,
    dest: &Path,
) -> Result<(), HdfsError> {
    let mut written = write_limited(file, dest, pending, 0)?;
    let mut buf = [0u8; 8192];
    loop {
        let got = stream
            .read(&mut buf)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        if got == 0 {
            break;
        }
        written = write_limited(file, dest, &buf[..got], written)?;
    }
    file.sync_all().map_err(|err| io_err(dest, &err))?;
    Ok(())
}

fn read_http_header(stream: &mut TcpStream) -> Result<(String, Vec<u8>), HdfsError> {
    let mut raw = Vec::new();
    let mut buf = [0u8; 1024];
    loop {
        if raw.len() > 16 * 1024 {
            return Err(HdfsError::Protocol(
                "journal HTTP header is too large".into(),
            ));
        }
        let got = stream
            .read(&mut buf)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        if got == 0 {
            return Err(HdfsError::Protocol(
                "journal HTTP response ended before its header".into(),
            ));
        }
        raw.extend_from_slice(&buf[..got]);
        if let Some(split) = raw.windows(4).position(|window| window == b"\r\n\r\n") {
            let header = String::from_utf8_lossy(&raw[..split]).into_owned();
            let status = header.lines().next().unwrap_or("").to_string();
            let pending = raw[split + 4..].to_vec();
            return Ok((status, pending));
        }
    }
}

fn write_limited(
    file: &mut File,
    dest: &Path,
    bytes: &[u8],
    written: u64,
) -> Result<u64, HdfsError> {
    let next = written
        .checked_add(bytes.len() as u64)
        .ok_or_else(|| HdfsError::Protocol("recovered segment length overflows".into()))?;
    let limit = max_recovery_segment_bytes();
    if limit > 0 && next > limit {
        return Err(HdfsError::Protocol(format!(
            "recovered segment exceeds maximum allowed size of {limit} bytes"
        )));
    }
    file.write_all(bytes).map_err(|err| io_err(dest, &err))?;
    Ok(next)
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpStream;

    use super::{format_bytes, write_limited};

    fn http_get(addr: std::net::SocketAddr, path: &str) -> (String, String) {
        let mut stream = TcpStream::connect(addr).expect("connect jn http");
        let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        stream.write_all(req.as_bytes()).unwrap();
        let mut raw = String::new();
        stream.read_to_string(&mut raw).unwrap();
        let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
        (head.to_string(), body.to_string())
    }

    #[test]
    fn recovery_accepts_a_segment_larger_than_one_gib() {
        let path = std::env::temp_dir().join(format!("hdfs-jn-gib-{}", std::process::id()));
        let mut file = std::fs::File::create(&path).unwrap();
        let next = write_limited(&mut file, &path, &[0x11], 1024 * 1024 * 1024).unwrap();
        assert_eq!(next, 1024 * 1024 * 1024 + 1);
        drop(file);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn byte_formatter_includes_explicit_units() {
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(2048), "2.00 KiB");
        assert_eq!(format_bytes(5 * 1024 * 1024), "5.00 MiB");
        assert_eq!(format_bytes(3 * 1024 * 1024 * 1024), "3.00 GiB");
    }

    #[test]
    fn journalnode_http_serves_ui_jmx_prom_and_get_journal() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-jn-http-ui-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let (rpc_addr, http_addr) = crate::serve_loopback(&dir).unwrap();

        // Format a journal via QJournalProtocol RPC so /jmx and /prom show live journal metrics.
        let rpc_stream = TcpStream::connect(rpc_addr).unwrap();
        let mut client = hdfs_datanode::RpcClient::handshake(
            rpc_stream,
            "hdfs",
            [7u8; 16],
            "org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol",
            1,
        )
        .unwrap();
        use prost::Message;
        let fmt_req = hdfs_proto::vendor::hadoop::hdfs::qjournal::FormatRequestProto {
            jid: hdfs_proto::vendor::hadoop::hdfs::qjournal::JournalIdProto {
                identifier: "cluster-a".into(),
            },
            ns_info: hdfs_proto::vendor::hadoop::hdfs::NamespaceInfoProto {
                build_version: "3.5.0".into(),
                unused: 0,
                block_pool_id: "BP-1".into(),
                storage_info: hdfs_proto::vendor::hadoop::hdfs::StorageInfoProto {
                    layout_version: (-66i32) as u32,
                    namespce_id: 42,
                    cluster_id: "CID-test".into(),
                    c_time: 100,
                },
                software_version: "3.5.0".into(),
                capabilities: None,
                state: None,
            },
            name_service_id: None,
            force: Some(false),
        };
        let mut buf = Vec::new();
        fmt_req.encode(&mut buf).unwrap();
        let _ = client.call("format", &buf).unwrap();

        // 1. UI root and /journalnode.html
        let (head, body) = http_get(http_addr, "/");
        assert!(head.contains("200 OK"), "head={head}");
        assert!(body.contains("HDFS JournalNode"));
        assert!(body.contains("cluster-a"));
        assert!(body.contains("MiB"));
        assert!(body.contains("Formatted"));

        let (head_jn, body_jn) = http_get(http_addr, "/journalnode.html");
        assert!(head_jn.contains("200 OK"));
        assert!(body_jn.contains("cluster-a"));

        // 2. /jmx and /jmx?qry=
        let (head_jmx, body_jmx) = http_get(http_addr, "/jmx");
        assert!(head_jmx.contains("200 OK"));
        assert!(body_jmx.contains("Hadoop:service=JournalNode,name=JournalNodeInfo"));
        assert!(body_jmx.contains("Hadoop:service=JournalNode,name=JvmMetrics"));
        assert!(body_jmx.contains("Hadoop:service=JournalNode,name=Journal-cluster-a"));

        let (head_qry, body_qry) = http_get(
            http_addr,
            "/jmx?qry=Hadoop:service=JournalNode,name=Journal-*",
        );
        assert!(head_qry.contains("200 OK"));
        assert!(body_qry.contains("Journal-cluster-a"));
        assert!(!body_qry.contains("JvmMetrics"));

        // 3. /prom and /metrics
        let (head_prom, body_prom) = http_get(http_addr, "/prom");
        assert!(head_prom.contains("200 OK"));
        assert!(body_prom.contains("hdfs_journalnode_uptime_seconds"));
        assert!(body_prom.contains("hdfs_journalnode_journal_formatted{journal_id=\"cluster-a\""));

        let (head_metrics, body_metrics) = http_get(http_addr, "/metrics");
        assert!(head_metrics.contains("200 OK"));
        assert!(body_metrics.contains("hdfs_journalnode_process_resident_memory_bytes"));

        // 4. GET /getJournal still returns 404 for missing segment (unchanged behavior)
        let (head_seg, _) = http_get(http_addr, "/getJournal?jid=cluster-a&segmentTxId=1");
        assert!(head_seg.contains("404 Not Found"), "head_seg={head_seg}");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn journalnode_http_serves_jmx_and_prom_metrics() {
        use std::io::{Read, Write};
        use std::net::{TcpListener, TcpStream};
        use std::sync::Arc;
        let dir = std::env::temp_dir().join(format!("hdfs-jn-http-met-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let node = Arc::new(crate::service::Node::new(
            dir.clone(),
            std::collections::BTreeMap::new(),
            addr,
        ));
        node.metrics.record_sync("ns1", 320, 4, 512, 99, 3, 3);
        let server_node = Arc::clone(&node);
        std::thread::spawn(move || super::serve(listener, server_node));

        let get = |path: &str| -> String {
            let mut s = TcpStream::connect(addr).unwrap();
            write!(s, "GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").unwrap();
            let mut out = String::new();
            s.read_to_string(&mut out).unwrap();
            out
        };
        let jmx = get("/jmx");
        assert!(jmx.contains("200 OK"), "{jmx}");
        assert!(
            jmx.contains("Hadoop:service=JournalNode,name=Journal-ns1"),
            "{jmx}"
        );
        assert!(jmx.contains("\"Syncs60sNumOps\":1"), "{jmx}");
        assert!(
            jmx.contains("\"Syncs60s50thPercentileLatencyMicros\":320"),
            "{jmx}"
        );
        assert!(jmx.contains("\"BatchesWritten\":1"), "{jmx}");
        assert!(jmx.contains("\"TxnsWritten\":4"), "{jmx}");
        assert!(jmx.contains("\"BytesWritten\":512"), "{jmx}");
        assert!(jmx.contains("\"LastWrittenTxId\":99"), "{jmx}");

        let prom = get("/prom");
        assert!(prom.contains("200 OK"), "{prom}");
        assert!(
            prom.contains("hdfs_journalnode_journal_syncs_60s_num_ops{journal_id=\"ns1\""),
            "{prom}"
        );
        assert!(
            prom.contains("hdfs_journalnode_journal_last_written_txid{journal_id=\"ns1\""),
            "{prom}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
