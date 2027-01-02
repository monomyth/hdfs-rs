//! NameNode HTTP on the HA port: the Hadoop 3.5.0 UI paths, `/jmx`, and
//! read-only WebHDFS. `PUT /imagetransfer` stays in `ha.rs`.

use std::collections::BTreeMap;
use std::io::Write;
use std::net::TcpStream;
use std::sync::{Mutex, RwLock};

use hdfs_proto::HdfsError;

use crate::active::FailoverController;
use crate::ha::Service;

const INDEX_HTML: &str = include_str!("../web/index.html");
const DFSHEALTH_HTML: &str = include_str!("../web/dfshealth.html");
const EXPLORER_HTML: &str = include_str!("../web/explorer.html");
const APP_CSS: &str = include_str!("../web/app.css");
const APP_JS: &str = include_str!("../web/app.js");
const ROBOTS: &str = "User-agent: *\nDisallow: /\n";

static HTTP_META: Mutex<HttpMeta> = Mutex::new(HttpMeta {
    props: BTreeMap::new(),
    rpc: String::new(),
    log_dir: String::new(),
});

struct HttpMeta {
    props: BTreeMap<String, String>,
    rpc: String,
    log_dir: String,
}

/// Configuration and addresses the UI pages read. Called from `main`.
pub fn set_http_meta(mut props: BTreeMap<String, String>, rpc: &str, log_dir: &str) {
    if props
        .get("dfs.nameservice.id")
        .map(|value| value.trim().is_empty())
        .unwrap_or(true)
    {
        if let Some(ns) = crate::ha::nameservice_id(&props) {
            props.insert("dfs.nameservice.id".into(), ns);
        }
    }
    if props
        .get("dfs.ha.namenode.id")
        .map(|value| value.trim().is_empty())
        .unwrap_or(true)
    {
        if let Some(ns) = crate::ha::nameservice_id(&props) {
            if let Some(id) = crate::ha::local_namenode_id(&props, &ns) {
                props.insert("dfs.ha.namenode.id".into(), id);
            }
        }
    }
    let rpc = if let Some(addr) = props
        .get("dfs.namenode.rpc-address")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    {
        addr.to_string()
    } else if let Some(addr) = crate::ha::advertised_rpc_address(&props) {
        addr
    } else if rpc.is_empty() {
        "0.0.0.0:8020".to_string()
    } else {
        rpc.to_string()
    };
    let mut meta = HTTP_META.lock().unwrap_or_else(|err| err.into_inner());
    meta.props = props;
    meta.rpc = rpc;
    meta.log_dir = log_dir.to_string();
}

pub(crate) fn handle_ui<C: FailoverController>(
    stream: &mut TcpStream,
    service: &RwLock<Service<C>>,
    head: &str,
    rest: &[u8],
) -> Result<bool, HdfsError> {
    let line = head.lines().next().unwrap_or("");
    let method = line.split_whitespace().next().unwrap_or("");
    let raw_path = line.split_whitespace().nth(1).unwrap_or("/");
    let (path, query) = split_query(raw_path);
    if method == "PUT" && path.starts_with("/imagetransfer") {
        return Ok(false);
    }
    if path.starts_with("/webhdfs/v1") {
        let _ = rest;
        let auth = match authenticate_http_caller(service, head, method, raw_path, query) {
            Ok(auth) => auth,
            Err((status, msg)) => {
                write_resp(stream, status, "application/json", msg.as_bytes())?;
                return Ok(true);
            }
        };
        if method == "PUT" || method == "POST" || method == "DELETE" {
            if let Err((status, msg)) = authorize_webhdfs_write(service, path, method, query, &auth)
            {
                write_resp(stream, status, "application/json", msg.as_bytes())?;
                return Ok(true);
            }
        } else if let Err((status, msg)) = authorize_webhdfs_read(service, path, query, &auth) {
            write_resp(stream, status, "application/json", msg.as_bytes())?;
            return Ok(true);
        }
        let bound_query;
        let query = if let Some(binding) = auth.pqe_binding.as_ref() {
            if query_param(query, "doas").is_some_and(|v| !v.is_empty()) {
                write_resp(
                    stream,
                    403,
                    "application/json",
                    br#"{"RemoteException":{"exception":"AccessControlException","message":"doas is not allowed under PQE"}}"#,
                )?;
                return Ok(true);
            }
            bound_query = pqe_bound_webhdfs_query(query, &binding.principal);
            bound_query.as_str()
        } else {
            query
        };
        let owner = auth
            .caller
            .clone()
            .filter(|u| !u.is_empty())
            .unwrap_or_else(crate::security::default_web_user);
        let _owner_guard = crate::client::CreateOwnerGuard::for_caller(Some(&owner));
        return crate::webhdfs::handle_request(stream, service, method, path, query, head);
    }
    if method != "GET" && method != "HEAD" {
        if path.starts_with("/webhdfs/") {
            write_resp(
                stream,
                405,
                "application/json",
                br#"{"RemoteException":{"exception":"UnsupportedOperationException","javaClassName":"java.lang.UnsupportedOperationException","message":"unsupported HTTP method for WebHDFS"}}"#,
            )?;
            return Ok(true);
        }
        write_resp(stream, 405, "text/plain", b"method not allowed\n")?;
        return Ok(true);
    }
    let _ = rest;
    route(
        stream,
        service,
        head,
        method,
        raw_path,
        path,
        query,
        method == "HEAD",
    )
}

#[allow(clippy::too_many_arguments)]
fn route<C: FailoverController>(
    stream: &mut TcpStream,
    service: &RwLock<Service<C>>,
    head: &str,
    method: &str,
    raw_path: &str,
    path: &str,
    query: &str,
    head_only: bool,
) -> Result<bool, HdfsError> {
    match path {
        "/" => {
            write_redirect(stream, "/index.html")?;
            Ok(true)
        }
        "/index.html" => write_html(stream, INDEX_HTML, head_only),
        "/dfshealth.html" => write_html(stream, DFSHEALTH_HTML, head_only),
        "/explorer.html" => write_html(stream, EXPLORER_HTML, head_only),
        "/robots.txt" => write_text(stream, "text/plain", ROBOTS, head_only),
        "/static/app.css" => write_text(stream, "text/css; charset=utf-8", APP_CSS, head_only),
        "/static/app.js" => write_text(
            stream,
            "application/javascript; charset=utf-8",
            APP_JS,
            head_only,
        ),
        "/jmx" => {
            let body = jmx_document(service, query_param(query, "qry").as_deref());
            write_text(stream, "application/json", &body, head_only)
        }
        "/lockstats" => {
            if query_param(query, "reset").as_deref() == Some("1") {
                crate::lockstats::reset();
            }
            let body = crate::lockstats::to_json();
            write_text(stream, "application/json", &body, head_only)
        }
        "/prom" | "/metrics" => {
            let body = prometheus(service);
            write_text(stream, "text/plain; version=0.0.4", &body, head_only)
        }
        "/conf" => {
            if let Err((status, msg)) =
                require_pqe_http_admin_if_enabled(service, head, method, raw_path)
            {
                write_resp(stream, status, "text/plain; charset=utf-8", msg.as_bytes())?;
                return Ok(true);
            }
            write_text(stream, "text/xml; charset=utf-8", &conf_xml(), head_only)
        }
        "/imagetransfer" => {
            if let Err((status, msg)) =
                require_pqe_http_admin_if_enabled(service, head, method, raw_path)
            {
                write_resp(stream, status, "text/plain; charset=utf-8", msg.as_bytes())?;
                return Ok(true);
            }
            serve_latest_fsimage(stream, service, query, head_only)
        }
        "/startupProgress" => {
            let body = startup_json(service);
            write_text(stream, "application/json; charset=utf-8", &body, head_only)
        }
        "/isActive" => {
            let active = {
                let guard = service.read().unwrap_or_else(|err| err.into_inner());
                let state = guard.namesystem_read().jmx_state() == "active";
                state
            };
            if active {
                write_text(
                    stream,
                    "text/plain; charset=utf-8",
                    "I am Active!",
                    head_only,
                )
            } else {
                write_resp(
                    stream,
                    405,
                    "text/plain; charset=utf-8",
                    b"I am not Active!",
                )?;
                Ok(true)
            }
        }
        "/topology" => {
            let body = topology(service);
            write_text(stream, "text/plain; charset=utf-8", &body, head_only)
        }
        "/fsck" => {
            let mutating = query_param(query, "delete").as_deref() == Some("1")
                || query_param(query, "move").as_deref() == Some("1");
            if mutating {
                let auth = match authenticate_fsck_caller(service, head, method, raw_path, query) {
                    Ok(a) => a,
                    Err((status, msg)) => {
                        write_resp(stream, status, "text/plain; charset=utf-8", msg.as_bytes())?;
                        return Ok(true);
                    }
                };
                if !crate::security::is_caller_superuser(
                    auth.caller.as_deref(),
                    auth.pqe_binding.as_ref(),
                    &auth.supergroup,
                ) {
                    write_resp(
                        stream,
                        403,
                        "text/plain; charset=utf-8",
                        b"superuser required for mutating fsck",
                    )?;
                    return Ok(true);
                }
            } else if let Err((status, msg)) =
                require_pqe_http_if_enabled(service, head, method, raw_path)
            {
                write_resp(stream, status, "text/plain; charset=utf-8", msg.as_bytes())?;
                return Ok(true);
            }
            let body = fsck(service, query);
            write_text(stream, "text/plain; charset=utf-8", &body, head_only)
        }
        "/stacks" => write_html(
            stream,
            &page(
                "Thread dump",
                &format!("<pre>{}</pre>", html_escape(&thread_dump())),
            ),
            head_only,
        ),
        "/logLevel" => write_html(stream, LOG_LEVEL_HTML, head_only),
        "/logs" => {
            write_redirect(stream, "/logs/")?;
            Ok(true)
        }
        "/logs/" => write_html(stream, &logs_index(), head_only),
        other if other.starts_with("/logs/") => {
            let name = other.trim_start_matches("/logs/");
            match read_log(name) {
                Some(body) => write_html(
                    stream,
                    &page(
                        &format!("Log {name}"),
                        &format!("<pre>{}</pre>", html_escape(&body)),
                    ),
                    head_only,
                ),
                None => {
                    write_resp(stream, 404, "text/plain", b"not found\n")?;
                    Ok(true)
                }
            }
        }
        other if other.starts_with("/webhdfs/v1") => {
            let auth = match authenticate_http_caller(service, head, method, raw_path, query) {
                Ok(a) => a,
                Err((status, msg)) => {
                    write_resp(stream, status, "application/json", msg.as_bytes())?;
                    return Ok(true);
                }
            };
            if crate::security::permissions_enabled()
                && !crate::security::is_caller_superuser(
                    auth.caller.as_deref(),
                    auth.pqe_binding.as_ref(),
                    &auth.supergroup,
                )
            {
                let fs_path = webhdfs_path(other);
                let user = auth.caller.as_deref().unwrap_or("");
                let groups = crate::security::cached_unix_groups(user);
                let guard = service.read().unwrap_or_else(|err| err.into_inner());
                let nn = guard.namesystem_read();
                if let Err(err) = crate::security::check_path_access(
                    &nn,
                    &fs_path,
                    crate::security::FsAccess::Read,
                    user,
                    &groups,
                ) {
                    return write_webhdfs_hdfs_error(stream, &err);
                }
            }
            webhdfs(stream, service, other, query, head_only)
        }
        _ => {
            write_resp(stream, 404, "text/plain", b"")?;
            Ok(true)
        }
    }
}

const LOG_LEVEL_HTML: &str = "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\" /><meta name=\"viewport\" content=\"width=device-width, initial-scale=1\" /><title>Log Level</title><link rel=\"stylesheet\" href=\"/static/app.css\" /></head><body><div class=\"wrap\"><h1>Log Level</h1><p>hdfs-rs uses the process tracing filter. This page is read-only. Log-level changes are refused.</p><p><a href=\"/dfshealth.html\">Back to overview</a></p></div></body></html>";

fn write_html(stream: &mut TcpStream, body: &str, head_only: bool) -> Result<bool, HdfsError> {
    write_text(stream, "text/html; charset=utf-8", body, head_only)
}

pub(crate) fn http_rpc_addr() -> String {
    let meta = HTTP_META.lock().unwrap_or_else(|err| err.into_inner());
    if meta.rpc.is_empty() {
        "localhost:8020".to_string()
    } else {
        meta.rpc.clone()
    }
}

pub(crate) fn write_text(
    stream: &mut TcpStream,
    content_type: &str,
    body: &str,
    head_only: bool,
) -> Result<bool, HdfsError> {
    if head_only {
        write_resp(stream, 200, content_type, b"")?;
    } else {
        write_resp(stream, 200, content_type, body.as_bytes())?;
    }
    Ok(true)
}

fn serve_latest_fsimage<C: FailoverController>(
    stream: &mut TcpStream,
    service: &RwLock<Service<C>>,
    query: &str,
    head_only: bool,
) -> Result<bool, HdfsError> {
    if query_param(query, "getimage").as_deref() != Some("1") {
        write_resp(stream, 400, "text/plain", b"getimage=1 is required\n")?;
        return Ok(true);
    }
    let name_dir = {
        let guard = service.read().unwrap_or_else(|err| err.into_inner());
        let dir = guard
            .namesystem_read()
            .name_dir()
            .map(std::path::Path::to_path_buf);
        dir
    };
    let Some(name_dir) = name_dir else {
        write_resp(stream, 404, "text/plain", b"name directory is not set\n")?;
        return Ok(true);
    };
    let current = name_dir.join("current");
    let mut best: Option<(u64, std::path::PathBuf)> = None;
    if let Ok(entries) = std::fs::read_dir(&current) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if let Some(rest) = name_str.strip_prefix("fsimage_") {
                if !rest.contains('.') {
                    if let Ok(txid) = rest.parse::<u64>() {
                        if best.as_ref().is_none_or(|(b, _)| txid > *b) {
                            best = Some((txid, entry.path()));
                        }
                    }
                }
            }
        }
    }
    let Some((txid, path)) = best else {
        write_resp(stream, 404, "text/plain", b"no fsimage found\n")?;
        return Ok(true);
    };
    let bytes = std::fs::read(&path).map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let conn = http_connection_header();
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nX-Image-TxId: {txid}\r\nContent-Length: {}\r\nConnection: {conn}\r\n\r\n",
        bytes.len()
    );
    stream
        .write_all(header.as_bytes())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if !head_only {
        stream
            .write_all(&bytes)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    }
    Ok(true)
}

thread_local! {
    static HTTP_KEEP_ALIVE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(crate) fn set_http_keep_alive(enabled: bool) {
    HTTP_KEEP_ALIVE.with(|cell| cell.set(enabled));
}

pub(crate) fn http_connection_header() -> &'static str {
    HTTP_KEEP_ALIVE.with(|cell| if cell.get() { "keep-alive" } else { "close" })
}

fn write_redirect(stream: &mut TcpStream, location: &str) -> Result<(), HdfsError> {
    let conn = http_connection_header();
    let header = format!(
        "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: {conn}\r\n\r\n"
    );
    stream
        .write_all(header.as_bytes())
        .map_err(|err| HdfsError::Protocol(err.to_string()))
}

pub(crate) fn write_resp(
    stream: &mut TcpStream,
    status: u16,
    content_type: &str,
    body: &[u8],
) -> Result<(), HdfsError> {
    let reason = match status {
        200 => "OK",
        302 => "Found",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        417 => "Expectation Failed",
        500 => "Internal Server Error",
        _ => "Error",
    };
    let conn = http_connection_header();
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: {conn}\r\n\r\n",
        body.len()
    );
    let mut combined = Vec::with_capacity(header.len() + body.len());
    combined.extend_from_slice(header.as_bytes());
    combined.extend_from_slice(body);
    stream
        .write_all(&combined)
        .map_err(|err| HdfsError::Protocol(err.to_string()))
}

fn split_query(raw: &str) -> (&str, &str) {
    match raw.split_once('?') {
        Some((path, query)) => (path, query),
        None => (raw, ""),
    }
}

fn query_param(query: &str, key: &str) -> Option<String> {
    for part in query.split('&') {
        let (name, value) = part.split_once('=').unwrap_or((part, ""));
        if name == key {
            return Some(url_decode(value));
        }
    }
    None
}

pub(crate) fn url_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hex = &input[i + 1..i + 3];
                if let Ok(value) = u8::from_str_radix(hex, 16) {
                    out.push(value);
                    i += 3;
                } else {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            other => {
                out.push(other);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(crate) fn json_escape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn rss_bytes() -> u64 {
    let Ok(text) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: u64 = rest
                .split_whitespace()
                .next()
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
            return kb.saturating_mul(1024);
        }
    }
    0
}

fn thread_count() -> u64 {
    std::fs::read_dir("/proc/self/task")
        .map(|dir| dir.count() as u64)
        .unwrap_or(1)
}

struct Snap {
    state: &'static str,
    files: u64,
    blocks: u64,
    cap: u64,
    used: u64,
    rem: u64,
    live: u64,
    dead: u64,
    stale: u64,
    safemode: bool,
    txid: u64,
    checkpoint_txid: u64,
    checkpoint_ms: u64,
    started_ms: u64,
    last_ha_ms: u64,
    cluster_id: String,
    block_pool: String,
    name_dir: String,
    live_json: String,
    dead_json: String,
    host_port: String,
    rpc_port: u16,
    block_health: crate::blockmap::BlockHealth,
    corrupt_files: Vec<String>,
    admin_counts: crate::blockmap::AdminNodeCounts,
    vol_failures_total: u64,
    est_cap_lost_total: u64,
    snapshottable_dirs_count: usize,
    snapshots_count: usize,
    snapshottable_dirs_json: String,
    snapshots_json: String,
    acls_enabled: bool,
    metrics: crate::metrics::NameNodeMetricsSnapshot,
}

fn snapshot<C: FailoverController>(service: &RwLock<Service<C>>) -> Snap {
    let guard = service.read().unwrap_or_else(|err| err.into_inner());
    if crate::process::published_pending() {
        guard.namesystem().absorb_published();
    }
    let t_wait = std::time::Instant::now();
    let nn = guard.namesystem_read();
    let wait_us = t_wait.elapsed().as_micros() as u64;
    let t_hold = std::time::Instant::now();
    let (files, blocks, cap, used, rem, live) = nn.stats_read();
    let stale = u64::try_from(nn.stale_storages_read()).unwrap_or(u64::MAX);
    let (snapshottable_dirs_count, snapshots_count) = nn.snapshot_summary_counts();
    let (snap_dirs, snap_items) = nn.snapshot_jmx_entries();
    let snapshottable_dirs_json = format!(
        "[{}]",
        snap_dirs
            .iter()
            .map(|d| format!(
                r#"{{"path":"{}","snapshotNumber":{},"snapshotQuota":{},"modificationTime":{},"permission":"{}","owner":"{}","group":"{}"}}"#,
                json_escape(&d.path),
                d.snapshot_number,
                d.snapshot_quota,
                d.modification_time,
                json_escape(&d.permission),
                json_escape(&d.owner),
                json_escape(&d.group),
            ))
            .collect::<Vec<_>>()
            .join(",")
    );
    let snapshots_json = format!(
        "[{}]",
        snap_items
            .iter()
            .map(|s| format!(
                r#"{{"snapshotID":{},"snapshotDirectory":"{}","modificationTime":{}}}"#,
                s.snapshot_id,
                json_escape(&s.snapshot_directory),
                s.modification_time,
            ))
            .collect::<Vec<_>>()
            .join(",")
    );
    let acls_enabled = nn.acls_enabled();
    let meta = HTTP_META.lock().unwrap_or_else(|err| err.into_inner());
    let host_port = if meta.rpc.is_empty() {
        "0.0.0.0:8020".to_string()
    } else {
        meta.rpc.clone()
    };
    drop(meta);
    let rpc_port = host_port
        .rsplit(':')
        .next()
        .and_then(|port| port.parse::<u16>().ok())
        .unwrap_or(8020);
    let block_health = nn.block_health();
    let corrupt_files = nn
        .list_corrupt_file_blocks("/", None)
        .map(|(files, _)| files)
        .unwrap_or_default();
    let admin_counts = nn.admin_node_counts();
    let (vol_failures_total, est_cap_lost_total) = nn.volume_failures_total();
    let metrics = crate::metrics::nn_metrics().snapshot();
    let (live_json, dead_json) = node_maps(&nn);
    let snap = Snap {
        state: nn.jmx_state(),
        files,
        blocks,
        cap,
        used,
        rem,
        live,
        dead: nn.dead_node_count(),
        stale,
        safemode: nn.in_safemode(),
        txid: nn.last_txid(),
        checkpoint_txid: nn.checkpoint_txid(),
        checkpoint_ms: nn.checkpoint_ms(),
        started_ms: nn.started_ms(),
        last_ha_ms: nn.last_ha_ms(),
        cluster_id: nn.identity().cluster_id.clone(),
        block_pool: nn.block_pool().to_string(),
        name_dir: nn
            .name_dir()
            .map(|path| path.display().to_string())
            .unwrap_or_default(),
        live_json,
        dead_json,
        host_port,
        rpc_port,
        block_health,
        corrupt_files,
        admin_counts,
        vol_failures_total,
        est_cap_lost_total,
        snapshottable_dirs_count,
        snapshots_count,
        snapshottable_dirs_json,
        snapshots_json,
        acls_enabled,
        metrics,
    };
    let hold_us = t_hold.elapsed().as_micros() as u64;
    drop(nn);
    crate::lockstats::record(crate::lockstats::LockOp::Jmx, wait_us, hold_us);
    snap
}

fn node_maps(nn: &crate::process::NameNodeProcess) -> (String, String) {
    let now = nn.now_ms();
    let mut live = String::from("{");
    let mut dead = String::from("{");
    let mut live_first = true;
    let mut dead_first = true;
    for (uuid, ip, host, xfer) in nn.datanode_report() {
        let addr = nn.node(&uuid);
        let info = addr.map(|node| node.info).unwrap_or(9864);
        let rack = addr
            .map(|node| node.rack.as_str())
            .unwrap_or(crate::topology::DEFAULT_RACK);
        let (cap, used, rem) = nn.node_storage(&uuid);
        let last = nn.node_last(&uuid);
        let contact = now.saturating_sub(last) / 1000;
        let blocks = nn.node_blocks(&uuid);
        let vol = nn.node_volume_failures(&uuid);
        let failed_ids: Vec<String> = vol
            .failed_storage_locations
            .iter()
            .map(|loc| format!("\"{}\"", json_escape(loc)))
            .collect();
        let failed_ids_json = format!("[{}]", failed_ids.join(","));
        let admin_label = match nn.admin_state(&uuid) {
            1 => "Decommission In Progress",
            2 => "Decommissioned",
            3 => "Entering Maintenance",
            4 => "In Maintenance",
            _ => "In Service",
        };
        let key = format!("{host}:{xfer}");
        let info_addr = format!("{host}:{info}");
        let row = format!(
            "\"{}\":{{\"infoAddr\":\"{}\",\"infoSecureAddr\":\"\",\"xferaddr\":\"{}:{}\",\"location\":\"{}\",\"lastContact\":{},\"lastBlockReport\":0,\"usedSpace\":{},\"capacity\":{},\"nonDfsUsedSpace\":0,\"remaining\":{},\"blockPoolUsed\":{},\"blockPoolUsedPercent\":{},\"numBlocks\":{},\"adminState\":\"{}\",\"version\":\"3.5.0\",\"used\":{},\"volfails\":{},\"lastVolumeFailureDate\":{},\"estimatedCapacityLostTotal\":{},\"failedStorageIDs\":{}}}",
            json_escape(&key),
            json_escape(&info_addr),
            json_escape(&ip),
            xfer,
            json_escape(rack),
            contact,
            used,
            cap,
            rem,
            used,
            used.saturating_mul(100).checked_div(cap).unwrap_or(0),
            blocks,
            admin_label,
            used,
            vol.failed_volumes,
            vol.last_volume_failure_date,
            vol.estimated_capacity_lost_total,
            failed_ids_json
        );
        if nn.node_alive(&uuid) {
            if !live_first {
                live.push(',');
            }
            live_first = false;
            live.push_str(&row);
        } else {
            if !dead_first {
                dead.push(',');
            }
            dead_first = false;
            dead.push_str(&row);
        }
    }
    live.push('}');
    dead.push('}');
    (live, dead)
}

fn jmx_document<C: FailoverController>(service: &RwLock<Service<C>>, qry: Option<&str>) -> String {
    let snap = snapshot(service);
    let beans = all_beans(&snap);
    let selected: Vec<&str> = match qry {
        Some(filter) if !filter.is_empty() => beans
            .iter()
            .filter(|(name, _)| name.contains(filter))
            .map(|(_, body)| body.as_str())
            .collect(),
        _ => beans.iter().map(|(_, body)| body.as_str()).collect(),
    };
    let mut out = String::from("{\n  \"beans\" : [ ");
    for (index, body) in selected.iter().enumerate() {
        if index > 0 {
            out.push_str(", ");
        }
        out.push_str(body);
    }
    out.push_str(" ]\n}");
    out
}

fn bean(name: &str, fields: &str) -> (String, String) {
    (
        name.to_string(),
        format!("{{\n    \"name\" : \"{name}\",\n{fields}\n  }}"),
    )
}

fn all_beans(snap: &Snap) -> Vec<(String, String)> {
    let pct_used = if snap.cap == 0 {
        0.0
    } else {
        (snap.used as f64) * 100.0 / (snap.cap as f64)
    };
    let pct_rem = if snap.cap == 0 {
        0.0
    } else {
        (snap.rem as f64) * 100.0 / (snap.cap as f64)
    };
    let safemode = if snap.safemode {
        "Safe mode is ON."
    } else {
        ""
    };
    let rss = rss_bytes();
    let threads = thread_count();
    let name_dir = json_escape(&snap.name_dir);
    let live = json_escape(&snap.live_json);
    let dead = json_escape(&snap.dead_json);
    let journal = json_escape(&format!(
        "[{{\"manager\":\"QJM or local journal for {}\",\"stream\":\"edits\"}}]",
        snap.name_dir
    ));
    let dir_size = json_escape(&format!(
        "{{\"{}\":{}}}",
        snap.name_dir,
        name_dir_size(&snap.name_dir)
    ));
    let missing_blocks = snap.block_health.missing_blocks;
    let missing_repl_one = snap.block_health.missing_repl_one_blocks;
    let corrupt_files_count = snap.corrupt_files.len();
    let snapshottable_dirs_count = snap.snapshottable_dirs_count;
    let corrupt_files_json = json_escape(&format!(
        "[{}]",
        snap.corrupt_files
            .iter()
            .map(|p| format!("\"{}\"", json_escape(p)))
            .collect::<Vec<_>>()
            .join(",")
    ));
    let storage_types = if snap.live == 0 {
        "[]".to_string()
    } else {
        format!(
            "[ {{ \"key\" : \"DISK\", \"value\" : {{ \"capacityTotal\" : {}, \"capacityUsed\" : {}, \"capacityRemaining\" : {}, \"blockPoolUsed\" : {}, \"nodesInService\" : {} }} }} ]",
            snap.cap, snap.used, snap.rem, snap.used, snap.live
        )
    };
    vec![
        bean(
            "Hadoop:service=NameNode,name=NameNodeStatus",
            &format!(
                "    \"modelerType\" : \"org.apache.hadoop.hdfs.server.namenode.NameNode\",\n    \"State\" : \"{}\",\n    \"NNRole\" : \"NameNode\",\n    \"SecurityEnabled\" : false,\n    \"LastHATransitionTime\" : {},\n    \"HostAndPort\" : \"{}\",\n    \"SlowPeersReport\" : null,\n    \"SlowDisksReport\" : null,\n    \"BytesWithFutureGenerationStamps\" : 0",
                snap.state,
                snap.last_ha_ms,
                json_escape(&snap.host_port)
            ),
        ),
        bean(
            "Hadoop:service=NameNode,name=FSNamesystemState",
            &format!(
                "    \"modelerType\" : \"org.apache.hadoop.hdfs.server.namenode.FSNamesystem\",\n    \"FilesTotal\" : {},\n    \"BlocksTotal\" : {},\n    \"CapacityTotal\" : {},\n    \"CapacityUsed\" : {},\n    \"CapacityRemaining\" : {},\n    \"NumLiveDataNodes\" : {},\n    \"NumStaleStorages\" : {},\n    \"NumDeadDataNodes\" : {},\n    \"NumDecomLiveDataNodes\" : {},\n    \"NumDecomDeadDataNodes\" : {},\n    \"NumDecommissioningDataNodes\" : {},\n    \"NumEnteringMaintenanceDataNodes\" : {},\n    \"NumInMaintenanceLiveDataNodes\" : {},\n    \"NumInMaintenanceDeadDataNodes\" : {},\n    \"NumInServiceLiveDataNodes\" : {},\n    \"NumStaleDataNodes\" : 0,\n    \"UnderReplicatedBlocks\" : {},\n    \"PendingDeletionBlocks\" : {},\n    \"PendingReplicationBlocks\" : {},\n    \"PendingReconstructionBlocks\" : {},\n    \"ScheduledReplicationBlocks\" : {},\n    \"LowRedundancyBlocks\" : {},\n    \"VolumeFailuresTotal\" : {},\n    \"EstimatedCapacityLostTotal\" : {},\n    \"BlockDeletionStartTime\" : {},\n    \"FSState\" : \"{}\",\n    \"NumEncryptionZones\" : 0,\n    \"PendingSPSPaths\" : 0,\n    \"ProvidedCapacityTotal\" : 0,\n    \"ReconstructionQueuesInitProgress\" : 1.0,\n    \"MaxObjects\" : 0,\n    \"TotalLoad\" : {},\n    \"CurrentTokensCount\" : 0,\n    \"FsLockQueueLength\" : 0,\n    \"SnapshotStats\" : \"{{\\\"SnapshottableDirectories\\\":0,\\\"Snapshots\\\":0}}\",\n    \"TopUserOpCounts\" : \"{{\\\"windows\\\":[]}}\",\n    \"TotalSyncCount\" : {}",
                snap.files,
                snap.blocks,
                snap.cap,
                snap.used,
                snap.rem,
                snap.live,
                snap.stale,
                snap.dead,
                snap.admin_counts.decom_live,
                snap.admin_counts.decom_dead,
                snap.admin_counts.decommissioning,
                snap.admin_counts.entering_maintenance,
                snap.admin_counts.in_maintenance_live,
                snap.admin_counts.in_maintenance_dead,
                snap.admin_counts.in_service_live,
                snap.block_health.under_replicated_blocks,
                snap.block_health.pending_deletion_blocks,
                snap.block_health.pending_replication_blocks,
                snap.block_health.pending_replication_blocks,
                snap.block_health.scheduled_replication_blocks,
                snap.block_health.under_replicated_blocks,
                snap.vol_failures_total,
                snap.est_cap_lost_total,
                snap.started_ms,
                if snap.safemode { "safeMode" } else { "Operational" },
                snap.live,
                snap.metrics.journal_sync.ops
            ),
        ),
        bean(
            "Hadoop:service=NameNode,name=NameNodeInfo",
            &format!(
                "    \"modelerType\" : \"FSNamesystem\",\n    \"Threads\" : {threads},\n    \"Version\" : \"3.5.0, rhdfs-rs\",\n    \"SoftwareVersion\" : \"3.5.0\",\n    \"ClusterId\" : \"{}\",\n    \"BlockPoolId\" : \"{}\",\n    \"Used\" : {},\n    \"Free\" : {},\n    \"Total\" : {},\n    \"PercentUsed\" : {pct_used},\n    \"PercentRemaining\" : {pct_rem},\n    \"NonDfsUsedSpace\" : 0,\n    \"BlockPoolUsedSpace\" : {},\n    \"PercentBlockPoolUsed\" : {pct_used},\n    \"ProvidedCapacity\" : 0,\n    \"CacheCapacity\" : 0,\n    \"CacheUsed\" : 0,\n    \"TotalBlocks\" : {},\n    \"NumberOfMissingBlocks\" : {missing_blocks},\n    \"NumberOfMissingBlocksWithReplicationFactorOne\" : {missing_repl_one},\n    \"NumberOfBadlyDistributedBlocks\" : 0,\n    \"Safemode\" : \"{safemode}\",\n    \"UpgradeFinalized\" : true,\n    \"LiveNodes\" : \"{live}\",\n    \"DeadNodes\" : \"{dead}\",\n    \"DecomNodes\" : \"{{}}\",\n    \"EnteringMaintenanceNodes\" : \"{{}}\",\n    \"NameDirStatuses\" : \"{{\\\"active\\\":{{\\\"{name_dir}\\\":\\\"IMAGE_AND_EDITS\\\"}},\\\"failed\\\":{{}}}}\",\n    \"NodeUsage\" : \"{{\\\"nodeUsage\\\":{{\\\"min\\\":\\\"0.00%\\\",\\\"median\\\":\\\"0.00%\\\",\\\"max\\\":\\\"0.00%\\\",\\\"stdDev\\\":\\\"0.00%\\\"}}}}\",\n    \"NameJournalStatus\" : \"{journal}\",\n    \"JournalTransactionInfo\" : \"{{\\\"LastAppliedOrWrittenTxId\\\":\\\"{}\\\",\\\"MostRecentCheckpointTxId\\\":\\\"{}\\\"}}\",\n    \"NNStartedTimeInMillis\" : {},\n    \"CompileInfo\" : \"hdfs-rs\",\n    \"CorruptFiles\" : \"{corrupt_files_json}\",\n    \"CorruptFilesCount\" : {corrupt_files_count},\n    \"NumberOfSnapshottableDirs\" : {snapshottable_dirs_count},\n    \"DistinctVersionCount\" : 0,\n    \"DistinctVersions\" : [],\n    \"NameDirSize\" : \"{dir_size}\"",
                json_escape(&snap.cluster_id),
                json_escape(&snap.block_pool),
                snap.used,
                snap.rem,
                snap.cap,
                snap.used,
                snap.blocks,
                snap.txid,
                snap.checkpoint_txid,
                snap.started_ms
            ),
        ),
        bean(
            "Hadoop:service=NameNode,name=FSNamesystem",
            &format!(
                "    \"modelerType\" : \"FSNamesystem\",\n    \"tag.HAState\" : \"{}\",\n    \"FilesTotal\" : {},\n    \"BlocksTotal\" : {},\n    \"CapacityTotal\" : {},\n    \"CapacityUsed\" : {},\n    \"CapacityRemaining\" : {},\n    \"NumLiveDataNodes\" : {},\n    \"NumDeadDataNodes\" : {},\n    \"LastCheckpointTime\" : {},\n    \"LastWrittenTransactionId\" : {},\n    \"TransactionsSinceLastCheckpoint\" : {},\n    \"MissingBlocks\" : {},\n    \"MissingReplOneBlocks\" : {},\n    \"CorruptBlocks\" : {},\n    \"UnderReplicatedBlocks\" : {},\n    \"PendingReplicationBlocks\" : {},\n    \"PendingDeletionBlocks\" : {},\n    \"VolumeFailuresTotal\" : {},\n    \"EstimatedCapacityLostTotal\" : {}",
                snap.state,
                snap.files,
                snap.blocks,
                snap.cap,
                snap.used,
                snap.rem,
                snap.live,
                snap.dead,
                snap.checkpoint_ms,
                snap.txid,
                snap.txid.saturating_sub(snap.checkpoint_txid),
                snap.block_health.missing_blocks,
                snap.block_health.missing_repl_one_blocks,
                snap.block_health.corrupt_blocks,
                snap.block_health.under_replicated_blocks,
                snap.block_health.pending_replication_blocks,
                snap.block_health.pending_deletion_blocks,
                snap.vol_failures_total,
                snap.est_cap_lost_total
            ),
        ),
        bean(
            "Hadoop:service=NameNode,name=ReplicatedBlocksState",
            &format!(
                "    \"modelerType\" : \"org.apache.hadoop.hdfs.server.namenode.FSNamesystem\",\n    \"TotalReplicatedBlocks\" : {},\n    \"LowRedundancyReplicatedBlocks\" : {},\n    \"CorruptReplicatedBlocks\" : {},\n    \"MissingReplicatedBlocks\" : {},\n    \"MissingReplicationOneBlocks\" : {},\n    \"BytesInFutureReplicatedBlocks\" : 0,\n    \"PendingDeletionReplicatedBlocks\" : {},\n    \"BadlyDistributedBlocks\" : 0",
                snap.blocks,
                snap.block_health.under_replicated_blocks,
                snap.block_health.corrupt_blocks,
                snap.block_health.missing_blocks,
                snap.block_health.missing_repl_one_blocks,
                snap.block_health.pending_deletion_blocks
            ),
        ),
        bean(
            "Hadoop:service=NameNode,name=ECBlockGroupsState",
            "    \"modelerType\" : \"org.apache.hadoop.hdfs.server.namenode.FSNamesystem\",\n    \"TotalECBlockGroups\" : 0,\n    \"LowRedundancyECBlockGroups\" : 0,\n    \"CorruptECBlockGroups\" : 0,\n    \"MissingECBlockGroups\" : 0,\n    \"BytesInFutureECBlockGroups\" : 0,\n    \"PendingDeletionECBlocks\" : 0,\n    \"EnabledEcPolicies\" : \"\"",
        ),
        bean(
            "Hadoop:service=NameNode,name=BlockStats",
            &format!(
                "    \"modelerType\" : \"org.apache.hadoop.hdfs.server.blockmanagement.BlockManager\",\n    \"StorageTypeStats\" : {storage_types}"
            ),
        ),
        bean(
            "Hadoop:service=NameNode,name=SnapshotInfo",
            &format!(
                "    \"modelerType\" : \"org.apache.hadoop.hdfs.server.namenode.snapshot.SnapshotManager\",\n    \"SnapshottableDirectoriesCount\" : {},\n    \"SnapshotsCount\" : {},\n    \"AclsEnabled\" : {},\n    \"XAttrsEnabled\" : true,\n    \"SnapshottableDirectories\" : {},\n    \"Snapshots\" : {}",
                snap.snapshottable_dirs_count,
                snap.snapshots_count,
                snap.acls_enabled,
                snap.snapshottable_dirs_json,
                snap.snapshots_json,
            ),
        ),
        bean(
            "Hadoop:service=NameNode,name=NameNode",
            &format!(
                "    \"modelerType\" : \"NameNode\",\n    \"tag.Context\" : \"dfs\",\n    \"NameNodeState\" : {}",
                if snap.state == "active" { 1 } else { 0 }
            ),
        ),
        bean(
            "Hadoop:service=NameNode,name=StartupProgress",
            &format!(
                "    \"modelerType\" : \"StartupProgress\",\n    \"ElapsedTime\" : {},\n    \"PercentComplete\" : 1.0,\n    \"LoadingFsImagePercentComplete\" : 1.0,\n    \"LoadingEditsPercentComplete\" : 1.0,\n    \"SavingCheckpointPercentComplete\" : 1.0,\n    \"SafeModePercentComplete\" : 1.0",
                now_ms().saturating_sub(snap.started_ms)
            ),
        ),
        bean(
            "java.lang:type=Memory",
            &format!(
                "    \"modelerType\" : \"sun.management.MemoryImpl\",\n    \"HeapMemoryUsage\" : {{ \"init\" : {rss}, \"used\" : {rss}, \"committed\" : {rss}, \"max\" : {rss} }},\n    \"NonHeapMemoryUsage\" : {{ \"init\" : 0, \"used\" : 0, \"committed\" : 0, \"max\" : -1 }},\n    \"Verbose\" : false,\n    \"ObjectPendingFinalizationCount\" : 0"
            ),
        ),
        bean(
            "Hadoop:service=NameNode,name=NameNodeActivity",
            &format!(
                "    \"modelerType\" : \"NameNodeActivity\",\n    \"tag.Context\" : \"dfs\",\n    \"BlockReportNumOps\" : {},\n    \"BlockReportAvgTime\" : {:.3},\n    \"BlockReportMaxTime\" : {:.3},\n    \"StorageBlockReportNumOps\" : {},\n    \"StorageBlockReportAvgTime\" : {:.3},\n    \"JournalSyncNumOps\" : {},\n    \"JournalSyncAvgTime\" : {:.3},\n    \"JournalSyncP99Time\" : {:.3},\n    \"JournalQuorumErrors\" : {},\n    \"JournalNodeFailures\" : {}",
                snap.metrics.block_report.ops,
                snap.metrics.block_report.avg_ms,
                snap.metrics.block_report.max_ms,
                snap.metrics.storage_block_report.ops,
                snap.metrics.storage_block_report.avg_ms,
                snap.metrics.journal_sync.ops,
                snap.metrics.journal_sync.avg_ms,
                snap.metrics.journal_sync.p99_ms,
                snap.metrics.journal_quorum_errors,
                u64_map_json(&snap.metrics.journal_node_failures)
            ),
        ),
        bean(
            &format!("Hadoop:service=NameNode,name=RpcActivityForPort{}", snap.rpc_port),
            &format!(
                "    \"modelerType\" : \"RpcActivityForPort{}\",\n    \"tag.Context\" : \"rpc\",\n    \"tag.port\" : \"{}\",\n    \"RpcQueueTimeNumOps\" : {},\n    \"RpcQueueTimeAvgTime\" : {:.3},\n    \"RpcQueueTime50thPercentileLatencyMs\" : {:.3},\n    \"RpcQueueTime99thPercentileLatencyMs\" : {:.3},\n    \"RpcProcessingTimeNumOps\" : {},\n    \"RpcProcessingTimeAvgTime\" : {:.3},\n    \"RpcProcessingTime50thPercentileLatencyMs\" : {:.3},\n    \"RpcProcessingTime99thPercentileLatencyMs\" : {:.3},\n    \"RpcSlowCalls\" : {},\n    \"RpcErrors\" : {},\n    \"RpcErrorsByException\" : {}",
                snap.rpc_port,
                snap.rpc_port,
                snap.metrics.rpc_queue.ops,
                snap.metrics.rpc_queue.avg_ms,
                snap.metrics.rpc_queue.p50_ms,
                snap.metrics.rpc_queue.p99_ms,
                snap.metrics.rpc_processing.ops,
                snap.metrics.rpc_processing.avg_ms,
                snap.metrics.rpc_processing.p50_ms,
                snap.metrics.rpc_processing.p99_ms,
                snap.metrics.rpc_slow_calls,
                snap.metrics.rpc_errors,
                u64_map_json(&snap.metrics.rpc_errors_by_exception)
            ),
        ),
        bean(
            "Hadoop:service=NameNode,name=JvmMetrics",
            &format!(
                "    \"modelerType\" : \"JvmMetrics\",\n    \"MemHeapUsedM\" : {},\n    \"MemHeapCommittedM\" : {},\n    \"MemHeapMaxM\" : {},\n    \"ThreadsRunnable\" : {threads}",
                rss / (1024 * 1024),
                rss / (1024 * 1024),
                rss / (1024 * 1024)
            ),
        ),
    ]
}

fn prometheus<C: FailoverController>(service: &RwLock<Service<C>>) -> String {
    let snap = snapshot(service);
    let mut out = String::new();
    let rows = [
        ("fs_namesystem_files_total", "FilesTotal", snap.files),
        ("fs_namesystem_blocks_total", "BlocksTotal", snap.blocks),
        ("fs_namesystem_capacity_total", "CapacityTotal", snap.cap),
        ("fs_namesystem_capacity_used", "CapacityUsed", snap.used),
        (
            "fs_namesystem_capacity_remaining",
            "CapacityRemaining",
            snap.rem,
        ),
        (
            "fs_namesystem_num_live_data_nodes",
            "NumLiveDataNodes",
            snap.live,
        ),
        (
            "fs_namesystem_num_dead_data_nodes",
            "NumDeadDataNodes",
            snap.dead,
        ),
        (
            "fs_namesystem_num_stale_storages",
            "NumStaleStorages",
            snap.stale,
        ),
        (
            "namenode_last_ha_transition_time",
            "LastHATransitionTime",
            snap.last_ha_ms,
        ),
        (
            "jvm_metrics_mem_heap_used_m",
            "MemHeapUsedM",
            rss_bytes() / (1024 * 1024),
        ),
    ];
    for (metric, help, value) in rows {
        out.push_str(&format!("# HELP {metric} {help}\n"));
        out.push_str(&format!("# TYPE {metric} gauge\n"));
        out.push_str(&format!("{metric}{{context=\"dfs\"}} {value}\n"));
    }
    let health_rows = [
        (
            "fs_namesystem_missing_blocks",
            "MissingBlocks (blocks)",
            snap.block_health.missing_blocks,
        ),
        (
            "fs_namesystem_missing_repl_one_blocks",
            "MissingReplOneBlocks (blocks)",
            snap.block_health.missing_repl_one_blocks,
        ),
        (
            "fs_namesystem_corrupt_blocks",
            "CorruptBlocks (blocks)",
            snap.block_health.corrupt_blocks,
        ),
        (
            "fs_namesystem_under_replicated_blocks",
            "UnderReplicatedBlocks (blocks)",
            snap.block_health.under_replicated_blocks,
        ),
        (
            "fs_namesystem_pending_replication_blocks",
            "PendingReplicationBlocks (blocks)",
            snap.block_health.pending_replication_blocks,
        ),
        (
            "fs_namesystem_pending_deletion_blocks",
            "PendingDeletionBlocks (blocks)",
            snap.block_health.pending_deletion_blocks,
        ),
        (
            "fs_namesystem_volume_failures_total",
            "VolumeFailuresTotal (count)",
            snap.vol_failures_total,
        ),
        (
            "fs_namesystem_estimated_capacity_lost_total",
            "EstimatedCapacityLostTotal (bytes)",
            snap.est_cap_lost_total,
        ),
    ];
    for (metric, help, value) in health_rows {
        out.push_str(&format!("# HELP {metric} {help}\n"));
        out.push_str(&format!("# TYPE {metric} gauge\n"));
        out.push_str(&format!("{metric}{{context=\"dfs\"}} {value}\n"));
    }
    let counter_rows = [
        (
            "rpc_activity_rpc_queue_time_num_ops",
            "RpcQueueTimeNumOps (count)",
            "rpc",
            snap.metrics.rpc_queue.ops,
        ),
        (
            "rpc_activity_rpc_processing_time_num_ops",
            "RpcProcessingTimeNumOps (count)",
            "rpc",
            snap.metrics.rpc_processing.ops,
        ),
        (
            "rpc_activity_rpc_slow_calls",
            "RpcSlowCalls (count)",
            "rpc",
            snap.metrics.rpc_slow_calls,
        ),
        (
            "rpc_activity_rpc_errors",
            "RpcErrors (count)",
            "rpc",
            snap.metrics.rpc_errors,
        ),
        (
            "namenode_activity_block_report_num_ops",
            "BlockReportNumOps (count)",
            "dfs",
            snap.metrics.block_report.ops,
        ),
        (
            "namenode_activity_storage_block_report_num_ops",
            "StorageBlockReportNumOps (count)",
            "dfs",
            snap.metrics.storage_block_report.ops,
        ),
        (
            "namenode_activity_journal_sync_num_ops",
            "JournalSyncNumOps (count)",
            "dfs",
            snap.metrics.journal_sync.ops,
        ),
        (
            "namenode_activity_journal_quorum_errors",
            "JournalQuorumErrors (count)",
            "dfs",
            snap.metrics.journal_quorum_errors,
        ),
    ];
    for (metric, help, ctx, value) in counter_rows {
        out.push_str(&format!("# HELP {metric} {help}\n"));
        out.push_str(&format!("# TYPE {metric} counter\n"));
        out.push_str(&format!("{metric}{{context=\"{ctx}\"}} {value}\n"));
    }
    let latency_rows = [
        (
            "rpc_activity_rpc_queue_time_avg_time_ms",
            "RpcQueueTimeAvgTime (ms)",
            "rpc",
            snap.metrics.rpc_queue.avg_ms,
        ),
        (
            "rpc_activity_rpc_queue_time_p50_ms",
            "RpcQueueTime50thPercentileLatencyMs (ms)",
            "rpc",
            snap.metrics.rpc_queue.p50_ms,
        ),
        (
            "rpc_activity_rpc_queue_time_p99_ms",
            "RpcQueueTime99thPercentileLatencyMs (ms)",
            "rpc",
            snap.metrics.rpc_queue.p99_ms,
        ),
        (
            "rpc_activity_rpc_processing_time_avg_time_ms",
            "RpcProcessingTimeAvgTime (ms)",
            "rpc",
            snap.metrics.rpc_processing.avg_ms,
        ),
        (
            "rpc_activity_rpc_processing_time_p50_ms",
            "RpcProcessingTime50thPercentileLatencyMs (ms)",
            "rpc",
            snap.metrics.rpc_processing.p50_ms,
        ),
        (
            "rpc_activity_rpc_processing_time_p99_ms",
            "RpcProcessingTime99thPercentileLatencyMs (ms)",
            "rpc",
            snap.metrics.rpc_processing.p99_ms,
        ),
        (
            "namenode_activity_block_report_avg_time_ms",
            "BlockReportAvgTime (ms)",
            "dfs",
            snap.metrics.block_report.avg_ms,
        ),
        (
            "namenode_activity_block_report_max_time_ms",
            "BlockReportMaxTime (ms)",
            "dfs",
            snap.metrics.block_report.max_ms,
        ),
        (
            "namenode_activity_storage_block_report_avg_time_ms",
            "StorageBlockReportAvgTime (ms)",
            "dfs",
            snap.metrics.storage_block_report.avg_ms,
        ),
        (
            "namenode_activity_journal_sync_avg_time_ms",
            "JournalSyncAvgTime (ms)",
            "dfs",
            snap.metrics.journal_sync.avg_ms,
        ),
        (
            "namenode_activity_journal_sync_p99_time_ms",
            "JournalSyncP99Time (ms)",
            "dfs",
            snap.metrics.journal_sync.p99_ms,
        ),
    ];
    for (metric, help, ctx, value) in latency_rows {
        out.push_str(&format!("# HELP {metric} {help}\n"));
        out.push_str(&format!("# TYPE {metric} gauge\n"));
        out.push_str(&format!("{metric}{{context=\"{ctx}\"}} {value:.3}\n"));
    }
    if !snap.metrics.rpc_errors_by_exception.is_empty() {
        out.push_str("# HELP rpc_activity_rpc_errors_by_exception RpcErrorsByException (count)\n");
        out.push_str("# TYPE rpc_activity_rpc_errors_by_exception counter\n");
        for (exc, count) in &snap.metrics.rpc_errors_by_exception {
            out.push_str(&format!(
                "rpc_activity_rpc_errors_by_exception{{context=\"rpc\",exception=\"{}\"}} {count}\n",
                json_escape(exc)
            ));
        }
    }
    if !snap.metrics.journal_node_failures.is_empty() {
        out.push_str(
            "# HELP namenode_activity_journal_node_failures JournalNodeFailures (count)\n",
        );
        out.push_str("# TYPE namenode_activity_journal_node_failures counter\n");
        for (node, count) in &snap.metrics.journal_node_failures {
            out.push_str(&format!(
                "namenode_activity_journal_node_failures{{context=\"dfs\",node=\"{}\"}} {count}\n",
                json_escape(node)
            ));
        }
    }
    out
}

fn u64_map_json(map: &std::collections::BTreeMap<String, u64>) -> String {
    let mut out = String::from("{");
    for (idx, (key, val)) in map.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(&format!("\"{}\":{val}", json_escape(key)));
    }
    out.push('}');
    out
}

fn conf_xml() -> String {
    let meta = HTTP_META.lock().unwrap_or_else(|err| err.into_inner());
    let mut out = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"no\"?><configuration>\n",
    );
    if meta.props.is_empty() {
        out.push_str("<property><name>dfs.namenode.http-address</name><value>0.0.0.0:9870</value><final>false</final><source>programmatically</source></property>\n");
    } else {
        for (key, value) in &meta.props {
            let safe_val = hdfs_config::redact_value(key, value);
            out.push_str(&format!(
                "<property><name>{}</name><value>{}</value><final>false</final><source>programmatically</source></property>\n",
                xml_escape(key),
                xml_escape(safe_val)
            ));
        }
    }
    out.push_str("</configuration>\n");
    out
}

fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn startup_json<C: FailoverController>(service: &RwLock<Service<C>>) -> String {
    let started = {
        let guard = service.read().unwrap_or_else(|err| err.into_inner());
        let started = guard.namesystem_read().started_ms();
        started
    };
    let elapsed = now_ms().saturating_sub(started);
    format!(
        "{{\"elapsedTime\":{elapsed},\"percentComplete\":1.0,\"phases\":[{{\"name\":\"LoadingFsImage\",\"desc\":\"Loading fsimage\",\"status\":\"COMPLETE\",\"percentComplete\":1.0,\"elapsedTime\":{elapsed},\"steps\":[]}},{{\"name\":\"LoadingEdits\",\"desc\":\"Loading edits\",\"status\":\"COMPLETE\",\"percentComplete\":1.0,\"elapsedTime\":0,\"steps\":[]}},{{\"name\":\"SavingCheckpoint\",\"desc\":\"Saving checkpoint\",\"status\":\"COMPLETE\",\"percentComplete\":1.0,\"elapsedTime\":0,\"steps\":[]}},{{\"name\":\"SafeMode\",\"desc\":\"Safe mode\",\"status\":\"COMPLETE\",\"percentComplete\":1.0,\"elapsedTime\":0,\"steps\":[]}}]}}"
    )
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn name_dir_size(dir: &str) -> u64 {
    if dir.is_empty() {
        return 0;
    }
    let current = std::path::Path::new(dir).join("current");
    let Ok(entries) = std::fs::read_dir(current) else {
        return 0;
    };
    entries
        .flatten()
        .filter_map(|entry| entry.metadata().ok())
        .map(|meta| meta.len())
        .sum()
}

fn html_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn page(title: &str, body: &str) -> String {
    format!(
        "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\" /><meta name=\"viewport\" content=\"width=device-width, initial-scale=1\" /><title>{}</title><link rel=\"stylesheet\" href=\"/static/app.css\" /></head><body><div class=\"wrap\"><p><a href=\"/dfshealth.html\">Overview</a></p><h1>{}</h1>{}</div></body></html>",
        html_escape(title),
        html_escape(title),
        body
    )
}

fn topology<C: FailoverController>(service: &RwLock<Service<C>>) -> String {
    let guard = service.read().unwrap_or_else(|err| err.into_inner());
    let nn = guard.namesystem_read();
    let nodes = nn.datanode_report();
    if nodes.is_empty() {
        return "No DataNodes".to_string();
    }
    let mut out = String::new();
    for (uuid, ip, host, xfer) in nodes {
        let rack = nn.node_rack(&uuid);
        out.push_str(&format!("{rack}/{host}:{xfer} ({ip})\n"));
    }
    out
}

fn fsck<C: FailoverController>(service: &RwLock<Service<C>>, query: &str) -> String {
    let parsed = crate::fsck::FsckQuery::parse(query);
    if parsed.mutating() {
        match crate::ha::run_write_op(service, |nn| {
            let (body, edits) = nn.fsck_run(&parsed);
            Ok((body, edits))
        }) {
            Ok(body) => body,
            Err(err) => format!("Fsck on path '{}' FAILED\n{err}\n", parsed.path),
        }
    } else {
        let guard = service.read().unwrap_or_else(|err| err.into_inner());
        let mut nn = guard.namesystem();
        nn.fsck_run(&parsed).0
    }
}

fn thread_dump() -> String {
    let mut out = String::from("hdfs-rs NameNode thread dump\n");
    if let Ok(dir) = std::fs::read_dir("/proc/self/task") {
        for entry in dir.flatten() {
            let tid = entry.file_name();
            let comm = std::fs::read_to_string(entry.path().join("comm")).unwrap_or_default();
            out.push_str(&format!(
                "thread {} {}\n",
                tid.to_string_lossy(),
                comm.trim()
            ));
        }
    }
    out
}

fn logs_index() -> String {
    let meta = HTTP_META.lock().unwrap_or_else(|err| err.into_inner());
    let dir = meta.log_dir.clone();
    drop(meta);
    let mut rows = String::new();
    if !dir.is_empty() {
        if let Ok(entries) = std::fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                rows.push_str(&format!("<li><a href=\"/logs/{name}\">{name}</a></li>\n"));
            }
        }
    }
    if rows.is_empty() {
        if dir.is_empty() {
            rows.push_str("<li>No log directory is configured. Set HADOOP_LOG_DIR.</li>");
        } else {
            rows.push_str("<li>No log files in the configured directory.</li>");
        }
    }
    page("Directory: /logs/", &format!("<ul>{rows}</ul>"))
}

fn read_log(name: &str) -> Option<String> {
    if name.contains("..") || name.contains('/') {
        return None;
    }
    let meta = HTTP_META.lock().unwrap_or_else(|err| err.into_inner());
    let dir = meta.log_dir.clone();
    drop(meta);
    if dir.is_empty() {
        return None;
    }
    std::fs::read_to_string(std::path::Path::new(&dir).join(name)).ok()
}

fn webhdfs<C: FailoverController>(
    stream: &mut TcpStream,
    service: &RwLock<Service<C>>,
    path: &str,
    query: &str,
    head_only: bool,
) -> Result<bool, HdfsError> {
    let op = query_param(query, "op").unwrap_or_else(|| "GETFILESTATUS".into());
    let op_upper = op.to_ascii_uppercase();
    match op_upper.as_str() {
        "GETFILESTATUS"
        | "LISTSTATUS"
        | "GETCONTENTSUMMARY"
        | "GETBLOCKLOCATIONS"
        | "GET_BLOCK_LOCATIONS"
        | "OPEN"
        | "GETFILECHECKSUM" => {}
        _ => {
            write_resp(
                stream,
                403,
                "application/json",
                br#"{"RemoteException":{"exception":"SecurityException","message":"read-only UI refuses writes"}}"#,
            )?;
            return Ok(true);
        }
    }
    let fs_path = webhdfs_path(path);
    let guard = service.read().unwrap_or_else(|err| err.into_inner());
    if crate::process::published_pending() {
        guard.namesystem().absorb_published();
    }
    let nn = guard.namesystem_read();
    let started_ms = nn.started_ms();
    match op_upper.as_str() {
        "LISTSTATUS" => match nn.ui_listing(&fs_path) {
            Ok(list) => {
                let mut body = String::from("{\"FileStatuses\":{\"FileStatus\":[");
                for (index, item) in list.iter().enumerate() {
                    if index > 0 {
                        body.push(',');
                    }
                    body.push_str(&file_status_json(item, started_ms));
                }
                body.push_str("]}}");
                write_text(stream, "application/json", &body, head_only)
            }
            Err(_) => {
                write_resp(
                    stream,
                    404,
                    "application/json",
                    br#"{"RemoteException":{"exception":"FileNotFoundException","message":"File does not exist"}}"#,
                )?;
                Ok(true)
            }
        },
        "GETFILESTATUS" => match nn.ui_status(&fs_path) {
            Ok(Some(item)) => {
                let body = format!("{{\"FileStatus\":{}}}", file_status_json(&item, started_ms));
                write_text(stream, "application/json", &body, head_only)
            }
            _ => {
                write_resp(
                    stream,
                    404,
                    "application/json",
                    br#"{"RemoteException":{"exception":"FileNotFoundException","message":"File does not exist"}}"#,
                )?;
                Ok(true)
            }
        },
        "GETCONTENTSUMMARY" => {
            let summary = content_summary(&nn, &fs_path);
            match summary {
                Some(body) => write_text(stream, "application/json", &body, head_only),
                None => {
                    write_resp(stream, 404, "application/json", b"{}")?;
                    Ok(true)
                }
            }
        }
        "OPEN" => {
            let locations = nn.open_redirect(&fs_path);
            match locations {
                Some(url) => {
                    write_redirect(stream, &url)?;
                    Ok(true)
                }
                None => {
                    write_resp(stream, 404, "application/json", b"{}")?;
                    Ok(true)
                }
            }
        }
        "GETBLOCKLOCATIONS" | "GET_BLOCK_LOCATIONS" => {
            match nn.reader_block_locations(&fs_path).map(|view| view.blocks) {
                Ok(blocks) => {
                    let mut body = String::from("{\"LocatedBlocks\":{\"locatedBlocks\":[");
                    let mut offset = 0u64;
                    for (index, (block, dns)) in blocks.iter().enumerate() {
                        if index > 0 {
                            body.push(',');
                        }
                        body.push_str(&format!(
                        "{{\"offset\":{},\"block\":{{\"blockId\":{},\"numBytes\":{},\"generationStamp\":{}}},\"locations\":[",
                        offset, block.id, block.num_bytes, block.gen_stamp
                    ));
                        for (loc_index, uuid) in dns.iter().enumerate() {
                            if loc_index > 0 {
                                body.push(',');
                            }
                            let host = nn.node(uuid).map(|node| node.host.as_str()).unwrap_or("");
                            body.push_str(&format!("{{\"hostName\":\"{}\"}}", json_escape(host)));
                        }
                        body.push_str("]}");
                        offset = offset.saturating_add(block.num_bytes);
                    }
                    body.push_str("]}}");
                    write_text(stream, "application/json", &body, head_only)
                }
                Err(_) => {
                    write_resp(stream, 404, "application/json", b"{}")?;
                    Ok(true)
                }
            }
        }
        _ => write_text(stream, "application/json", "{}", head_only),
    }
}

fn write_webhdfs_error(
    stream: &mut TcpStream,
    status: u16,
    exception: &str,
    message: &str,
) -> Result<bool, HdfsError> {
    let body = format!(
        "{{\"RemoteException\":{{\"exception\":\"{}\",\"message\":\"{}\"}}}}",
        json_escape(exception),
        json_escape(message)
    );
    write_resp(stream, status, "application/json", body.as_bytes())?;
    Ok(true)
}

fn write_webhdfs_hdfs_error(stream: &mut TcpStream, err: &HdfsError) -> Result<bool, HdfsError> {
    let msg = err.to_string();
    match err {
        HdfsError::NotFound(_) => write_webhdfs_error(stream, 404, "FileNotFoundException", &msg),
        HdfsError::InvalidArgument(_) => {
            write_webhdfs_error(stream, 400, "IllegalArgumentException", &msg)
        }
        HdfsError::Protocol(text) if text.contains("standby") => {
            write_webhdfs_error(stream, 403, "StandbyException", text)
        }
        HdfsError::Protocol(text) if text.contains("safe mode") => {
            write_webhdfs_error(stream, 403, "SafeModeException", text)
        }
        _ => write_webhdfs_error(stream, 500, "IOException", &msg),
    }
}

fn wall_stamp(started_ms: u64, stamp: u64) -> u64 {
    // The namesystem clock is monotonic from process start. WebHDFS times are
    // wall-clock milliseconds, matching Hadoop.
    if stamp == 0 || stamp > 1_000_000_000_000 {
        stamp
    } else {
        started_ms.saturating_add(stamp)
    }
}

fn file_status_json(item: &crate::client::UiStatus, started_ms: u64) -> String {
    format!(
        "{{\"accessTime\":{},\"blockSize\":{},\"childrenNum\":{},\"fileId\":{},\"group\":\"{}\",\"length\":{},\"modificationTime\":{},\"owner\":\"{}\",\"pathSuffix\":\"{}\",\"permission\":\"{:o}\",\"replication\":{},\"snapshotEnabled\":false,\"storagePolicy\":0,\"type\":\"{}\"}}",
        wall_stamp(started_ms, item.atime),
        item.block_size,
        item.children,
        item.file_id,
        json_escape(&item.group),
        item.length,
        wall_stamp(started_ms, item.mtime),
        json_escape(&item.owner),
        json_escape(&item.path_suffix),
        item.mode,
        item.replication,
        item.kind
    )
}

fn webhdfs_path(path: &str) -> String {
    let rest = path.strip_prefix("/webhdfs/v1").unwrap_or(path);
    let decoded = url_decode(rest);
    // Resolve the same filesystem path as the WebHDFS handlers.
    if decoded.is_empty() {
        "/".to_string()
    } else if decoded.starts_with('/') {
        decoded
    } else {
        format!("/{decoded}")
    }
}

fn content_summary(nn: &crate::process::NameNodeProcess, path: &str) -> Option<String> {
    let status = nn.ui_status(path).ok().flatten()?;
    let mut files = 0u64;
    let mut dirs = 0u64;
    let mut length = 0u64;
    fn walk(
        nn: &crate::process::NameNodeProcess,
        path: &str,
        files: &mut u64,
        dirs: &mut u64,
        length: &mut u64,
    ) {
        if let Ok(list) = nn.ui_listing(path) {
            for item in list {
                let child = if path == "/" {
                    format!("/{}", item.path_suffix)
                } else {
                    format!("{path}/{}", item.path_suffix)
                };
                if item.kind == "DIRECTORY" {
                    *dirs += 1;
                    walk(nn, &child, files, dirs, length);
                } else {
                    *files += 1;
                    *length += item.length;
                }
            }
        }
    }
    if status.kind == "DIRECTORY" {
        dirs = 1;
        walk(nn, path, &mut files, &mut dirs, &mut length);
    } else {
        files = 1;
        length = status.length;
    }
    Some(format!(
        "{{\"ContentSummary\":{{\"directoryCount\":{dirs},\"ecPolicy\":\"\",\"fileCount\":{files},\"length\":{length},\"quota\":9223372036854775807,\"snapshotDirectoryCount\":0,\"snapshotFileCount\":0,\"snapshotLength\":0,\"snapshotSpaceConsumed\":0,\"spaceConsumed\":{length},\"spaceQuota\":-1,\"typeQuota\":{{}}}}}}"
    ))
}

struct HttpAuthContext {
    caller: Option<String>,
    pqe_binding: Option<hdfs_pqe::PeerBinding>,
    supergroup: String,
}

fn http_header_value<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines().skip(1).find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.trim().eq_ignore_ascii_case(name).then_some(v.trim())
    })
}

fn require_pqe_http_if_enabled<C: FailoverController>(
    service: &RwLock<Service<C>>,
    head: &str,
    method: &str,
    raw_path: &str,
) -> Result<Option<hdfs_pqe::PeerBinding>, (u16, String)> {
    let sec = {
        let guard = service.read().unwrap_or_else(|err| err.into_inner());
        guard.rpc_security.clone()
    };
    if !sec.requires_pqe() {
        return Ok(None);
    }
    let Some(trust) = sec.trust.as_deref() else {
        return Err((403, "PQE trust store is not configured".into()));
    };
    let Some(auth_hdr) = http_header_value(head, hdfs_pqe::PQE_AUTH_HEADER) else {
        return Err((401, "PQE authentication required".into()));
    };
    let empty_digest = hdfs_pqe::body_sha512_hex(&[]);
    let binding = hdfs_pqe::verify_http_request(trust, auth_hdr, method, raw_path, &empty_digest)
        .map_err(|_| (401, "invalid PQE HTTP authentication".into()))?;
    Ok(Some(binding))
}

fn require_pqe_http_admin_if_enabled<C: FailoverController>(
    service: &RwLock<Service<C>>,
    head: &str,
    method: &str,
    raw_path: &str,
) -> Result<(), (u16, String)> {
    if let Some(binding) = require_pqe_http_if_enabled(service, head, method, raw_path)? {
        if !(binding.is_admin() || binding.is_daemon()) {
            return Err((403, "admin or daemon PQE role required".into()));
        }
    }
    Ok(())
}

/// Authenticate an /fsck caller: under PQE uses the verified PQE principal;
/// under SIMPLE reads user.name, falling back to Hadoop DFSck's ugi=
/// parameter (short user before any comma-separated groups), then dr.who.
fn authenticate_fsck_caller<C: FailoverController>(
    service: &RwLock<Service<C>>,
    head: &str,
    method: &str,
    raw_path: &str,
    query: &str,
) -> Result<HttpAuthContext, (u16, String)> {
    let supergroup = {
        let guard = service.read().unwrap_or_else(|err| err.into_inner());
        guard.supergroup.clone()
    };
    if let Some(binding) = require_pqe_http_if_enabled(service, head, method, raw_path)? {
        return Ok(HttpAuthContext {
            caller: Some(binding.principal.clone()),
            pqe_binding: Some(binding),
            supergroup,
        });
    }
    let caller = query_param(query, "user.name")
        .filter(|u| !u.is_empty())
        .or_else(|| {
            query_param(query, "ugi")
                .map(|raw| raw.split(',').next().unwrap_or("").trim().to_string())
                .filter(|u| !u.is_empty())
        })
        .or_else(|| Some(crate::security::default_web_user()));
    Ok(HttpAuthContext {
        caller,
        pqe_binding: None,
        supergroup,
    })
}

fn authenticate_http_caller<C: FailoverController>(
    service: &RwLock<Service<C>>,
    head: &str,
    method: &str,
    raw_path: &str,
    query: &str,
) -> Result<HttpAuthContext, (u16, String)> {
    let supergroup = {
        let guard = service.read().unwrap_or_else(|err| err.into_inner());
        guard.supergroup.clone()
    };
    if let Some(binding) = require_pqe_http_if_enabled(service, head, method, raw_path)? {
        return Ok(HttpAuthContext {
            caller: Some(binding.principal.clone()),
            pqe_binding: Some(binding),
            supergroup,
        });
    }
    let caller = query_param(query, "user.name")
        .filter(|u| !u.is_empty())
        .or_else(|| Some(crate::security::default_web_user()));
    Ok(HttpAuthContext {
        caller,
        pqe_binding: None,
        supergroup,
    })
}

fn pqe_bound_webhdfs_query(query: &str, principal: &str) -> String {
    let mut parts: Vec<String> = query
        .split('&')
        .filter(|part| {
            let key = part.split('=').next().unwrap_or("");
            !key.eq_ignore_ascii_case("user.name")
                && !key.eq_ignore_ascii_case("doas")
                && !key.eq_ignore_ascii_case("delegation")
        })
        .filter(|part| !part.is_empty())
        .map(str::to_string)
        .collect();
    parts.push(format!("user.name={principal}"));
    parts.join("&")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WebHdfsOpClass {
    PathCheck,
    AdminSuperuser,
    NoPath,
    Unclassified,
}

/// Classify every WebHDFS operation the NameNode HTTP server parses.
fn classify_webhdfs_op(op: &str) -> WebHdfsOpClass {
    match op {
        "GETFILESTATUS"
        | "GETFILELINKSTATUS"
        | "GETLINKTARGET"
        | "CHECKACCESS"
        | "LISTSTATUS"
        | "LISTSTATUS_BATCH"
        | "GETSNAPSHOTLIST"
        | "GETSNAPSHOTTABLEDIRECTORYLIST"
        | "OPEN"
        | "GETFILECHECKSUM"
        | "GET_BLOCK_LOCATIONS"
        | "GETBLOCKLOCATIONS"
        | "GETFILEBLOCKLOCATIONS"
        | "GETACLSTATUS"
        | "GETXATTRS"
        | "LISTXATTRS"
        | "GETCONTENTSUMMARY"
        | "GETQUOTAUSAGE"
        | "CREATE"
        | "CREATESYMLINK"
        | "MKDIRS"
        | "DELETE"
        | "RENAME"
        | "APPEND"
        | "TRUNCATE"
        | "CONCAT"
        | "SETPERMISSION"
        | "SETREPLICATION"
        | "SETOWNER"
        | "SETTIMES"
        | "SETXATTR"
        | "REMOVEXATTR"
        | "SETACL"
        | "MODIFYACLENTRIES"
        | "REMOVEACLENTRIES"
        | "REMOVEDEFAULTACL"
        | "REMOVEACL"
        | "CREATESNAPSHOT"
        | "DELETESNAPSHOT"
        | "RENAMESNAPSHOT" => WebHdfsOpClass::PathCheck,
        "ALLOWSNAPSHOT" | "DISALLOWSNAPSHOT" | "SETQUOTA" | "SETQUOTABYSTORAGETYPE" => {
            WebHdfsOpClass::AdminSuperuser
        }
        "GETHOMEDIRECTORY"
        | "GETTRASHROOT"
        | "GETTRASHROOTS"
        | "GETSERVERDEFAULTS"
        | "GETSTATUS"
        | "GETALLSTORAGEPOLICY"
        | "GETSTORAGEPOLICY"
        | "GETECPOLICIES"
        | "GETECCODECS"
        | "GETDELEGATIONTOKEN"
        | "RENEWDELEGATIONTOKEN"
        | "CANCELDELEGATIONTOKEN"
        | "GETSNAPSHOTDIFF"
        | "GETSNAPSHOTDIFFLISTING"
        | "SETSTORAGEPOLICY"
        | "SATISFYSTORAGEPOLICY"
        | "UNSETSTORAGEPOLICY" => WebHdfsOpClass::NoPath,
        "GETECPOLICY" | "SETECPOLICY" | "UNSETECPOLICY" => WebHdfsOpClass::PathCheck,
        "ENABLEECPOLICY" | "DISABLEECPOLICY" => WebHdfsOpClass::AdminSuperuser,
        _ => WebHdfsOpClass::Unclassified,
    }
}

fn webhdfs_denied(err: HdfsError) -> (u16, String) {
    (
        403,
        format!(
            r#"{{"RemoteException":{{"exception":"AccessControlException","message":"{}"}}}}"#,
            json_escape(&err.to_string())
        ),
    )
}

fn authorize_webhdfs_op<C: FailoverController>(
    service: &RwLock<Service<C>>,
    clean_path: &str,
    query: &str,
    auth: &HttpAuthContext,
) -> Result<(), (u16, String)> {
    use hdfs_proto::vendor::hadoop::hdfs::{
        AppendRequestProto, ConcatRequestProto, CreateRequestProto, DeleteRequestProto,
        FsPermissionProto, GetBlockLocationsRequestProto, GetContentSummaryRequestProto,
        GetFileInfoRequestProto, GetListingRequestProto, MkdirsRequestProto, RenameRequestProto,
        SetOwnerRequestProto, SetPermissionRequestProto, SetReplicationRequestProto,
        SetTimesRequestProto, TruncateRequestProto,
    };
    use prost::Message;

    let op = query_param(query, "op")
        .unwrap_or_default()
        .to_ascii_uppercase();
    // Authorize erasure-coding requests using the same operation parser as
    // the WebHDFS handlers.
    let handler_op = query
        .split('&')
        .filter(|part| !part.is_empty())
        .map(|part| part.split_once('=').unwrap_or((part, "")))
        .find(|(name, _)| name.eq_ignore_ascii_case("op"))
        .map(|(_, value)| url_decode(value).to_ascii_uppercase())
        .unwrap_or_default();
    let ec_ops = [
        "GETECPOLICY",
        "GETECPOLICIES",
        "GETECCODECS",
        "SETECPOLICY",
        "UNSETECPOLICY",
        "ENABLEECPOLICY",
        "DISABLEECPOLICY",
    ];
    if (ec_ops.contains(&handler_op.as_str()) || ec_ops.contains(&op.as_str())) && handler_op != op
    {
        return Err(webhdfs_denied(crate::security::access_denied(
            "Invalid or conflicting WebHDFS op parameter",
        )));
    }
    let fs_path = webhdfs_path(clean_path);
    let caller = auth.caller.as_deref();
    let binding = auth.pqe_binding.as_ref();

    let admin = matches!(op.as_str(), "ALLOWSNAPSHOT" | "DISALLOWSNAPSHOT");
    if classify_webhdfs_op(&op) == WebHdfsOpClass::Unclassified
        && !crate::security::is_caller_superuser(caller, binding, &auth.supergroup)
        && crate::security::permissions_enabled()
    {
        return Err(webhdfs_denied(crate::security::access_denied(format!(
            "WebHDFS operation {op} is denied by NameNode policy"
        ))));
    }
    if admin {
        return crate::security::check_method_policy(
            if op == "ALLOWSNAPSHOT" {
                "allowSnapshot"
            } else {
                "disallowSnapshot"
            },
            &[],
            caller,
            binding,
            &auth.supergroup,
            true,
        )
        .map_err(webhdfs_denied);
    }

    if op == "ENABLEECPOLICY" || op == "DISABLEECPOLICY" {
        let Some(_) = query_param_for_ec(query) else {
            // NamenodeWebHdfsMethods validates the parameter before the RPC.
            return Ok(());
        };
        let method = if op == "ENABLEECPOLICY" {
            "enableErasureCodingPolicy"
        } else {
            "disableErasureCodingPolicy"
        };
        if crate::security::check_method_policy(
            method,
            &[],
            caller,
            binding,
            &auth.supergroup,
            true,
        )
        .is_ok()
        {
            return Ok(());
        }
        let body = serde_json_denied(caller.unwrap_or("<anonymous>"), method);
        return Err((403, body));
    }

    let (method, body) = match op.as_str() {
        "GETECPOLICY" => (
            "getErasureCodingPolicy",
            hdfs_proto::vendor::hadoop::hdfs::GetErasureCodingPolicyRequestProto {
                src: fs_path.clone(),
            }
            .encode_to_vec(),
        ),
        "SETECPOLICY" => {
            let policy = query_param_for_ec(query);
            if policy.is_none() {
                return Ok(());
            }
            (
                "setErasureCodingPolicy",
                hdfs_proto::vendor::hadoop::hdfs::SetErasureCodingPolicyRequestProto {
                    src: fs_path.clone(),
                    ec_policy_name: policy,
                }
                .encode_to_vec(),
            )
        }
        "UNSETECPOLICY" => (
            "unsetErasureCodingPolicy",
            hdfs_proto::vendor::hadoop::hdfs::UnsetErasureCodingPolicyRequestProto {
                src: fs_path.clone(),
            }
            .encode_to_vec(),
        ),
        "GETFILESTATUS" | "GETFILELINKSTATUS" | "GETLINKTARGET" | "CHECKACCESS" => (
            "getFileInfo",
            GetFileInfoRequestProto {
                src: fs_path.clone(),
            }
            .encode_to_vec(),
        ),
        "LISTSTATUS" | "LISTSTATUS_BATCH" | "GETSNAPSHOTLIST" | "GETSNAPSHOTTABLEDIRECTORYLIST" => {
            (
                "getListing",
                GetListingRequestProto {
                    src: fs_path.clone(),
                    start_after: Vec::new(),
                    need_location: false,
                }
                .encode_to_vec(),
            )
        }
        "OPEN"
        | "GETFILECHECKSUM"
        | "GET_BLOCK_LOCATIONS"
        | "GETBLOCKLOCATIONS"
        | "GETFILEBLOCKLOCATIONS"
        | "GETACLSTATUS"
        | "GETXATTRS"
        | "LISTXATTRS" => (
            "getBlockLocations",
            GetBlockLocationsRequestProto {
                src: fs_path.clone(),
                offset: 0,
                length: 0,
            }
            .encode_to_vec(),
        ),
        "GETCONTENTSUMMARY" | "GETQUOTAUSAGE" => (
            "getContentSummary",
            GetContentSummaryRequestProto {
                path: fs_path.clone(),
            }
            .encode_to_vec(),
        ),
        "CREATE" | "CREATESYMLINK" => (
            "create",
            CreateRequestProto {
                src: fs_path.clone(),
                masked: FsPermissionProto { perm: 0o644 },
                client_name: "webhdfs".into(),
                create_flag: 1,
                create_parent: true,
                replication: 1,
                block_size: 1,
                crypto_protocol_version: Vec::new(),
                unmasked: None,
                ec_policy_name: None,
                storage_policy: None,
            }
            .encode_to_vec(),
        ),
        "MKDIRS" => (
            "mkdirs",
            MkdirsRequestProto {
                src: fs_path.clone(),
                masked: FsPermissionProto { perm: 0o755 },
                create_parent: true,
                unmasked: None,
            }
            .encode_to_vec(),
        ),
        "DELETE" => (
            "delete",
            DeleteRequestProto {
                src: fs_path.clone(),
                recursive: false,
            }
            .encode_to_vec(),
        ),
        "RENAME" => {
            let dst = query_param(query, "destination").unwrap_or_default();
            let dst = if dst.starts_with('/') {
                dst
            } else {
                format!("/{dst}")
            };
            (
                "rename",
                RenameRequestProto {
                    src: fs_path.clone(),
                    dst,
                }
                .encode_to_vec(),
            )
        }
        "APPEND" => (
            "append",
            AppendRequestProto {
                src: fs_path.clone(),
                client_name: "webhdfs".into(),
                flag: None,
            }
            .encode_to_vec(),
        ),
        "TRUNCATE" => (
            "truncate",
            TruncateRequestProto {
                src: fs_path.clone(),
                new_length: 0,
                client_name: "webhdfs".into(),
            }
            .encode_to_vec(),
        ),
        "CONCAT" => {
            let srcs = query_param(query, "sources")
                .unwrap_or_default()
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect();
            (
                "concat",
                ConcatRequestProto {
                    trg: fs_path.clone(),
                    srcs,
                }
                .encode_to_vec(),
            )
        }
        "SETPERMISSION" => (
            "setPermission",
            SetPermissionRequestProto {
                src: fs_path.clone(),
                permission: FsPermissionProto { perm: 0o644 },
            }
            .encode_to_vec(),
        ),
        "SETREPLICATION" => (
            "setReplication",
            SetReplicationRequestProto {
                src: fs_path.clone(),
                replication: 1,
            }
            .encode_to_vec(),
        ),
        "SETOWNER" => (
            "setOwner",
            SetOwnerRequestProto {
                src: fs_path.clone(),
                username: query_param(query, "owner"),
                groupname: query_param(query, "group"),
            }
            .encode_to_vec(),
        ),
        "SETTIMES" | "SETXATTR" | "REMOVEXATTR" => (
            "setTimes",
            SetTimesRequestProto {
                src: fs_path.clone(),
                mtime: 0,
                atime: 0,
            }
            .encode_to_vec(),
        ),
        "SETACL" | "MODIFYACLENTRIES" | "REMOVEACLENTRIES" | "REMOVEDEFAULTACL" | "REMOVEACL" => (
            "setAcl",
            hdfs_proto::vendor::hadoop::hdfs::SetAclRequestProto {
                src: fs_path.clone(),
                acl_spec: Vec::new(),
            }
            .encode_to_vec(),
        ),
        "CREATESNAPSHOT" | "DELETESNAPSHOT" | "RENAMESNAPSHOT" => (
            "createSnapshot",
            hdfs_proto::vendor::hadoop::hdfs::CreateSnapshotRequestProto {
                snapshot_root: fs_path.clone(),
                snapshot_name: None,
            }
            .encode_to_vec(),
        ),
        "GETSNAPSHOTDIFF" | "GETSNAPSHOTDIFFLISTING" => (
            if op == "GETSNAPSHOTDIFF" {
                "getSnapshotDiffReport"
            } else {
                "getSnapshotDiffReportListing"
            },
            hdfs_proto::vendor::hadoop::hdfs::GetSnapshotDiffReportRequestProto {
                snapshot_root: fs_path.clone(),
                from_snapshot: query_param(query, "oldsnapshotname").unwrap_or_default(),
                to_snapshot: query_param(query, "snapshotname").unwrap_or_default(),
            }
            .encode_to_vec(),
        ),
        "GETHOMEDIRECTORY"
        | "GETTRASHROOT"
        | "GETTRASHROOTS"
        | "GETSERVERDEFAULTS"
        | "GETSTATUS"
        | "GETALLSTORAGEPOLICY"
        | "GETSTORAGEPOLICY"
        | "GETECPOLICIES"
        | "GETECCODECS"
        | "RENEWDELEGATIONTOKEN"
        | "CANCELDELEGATIONTOKEN" => {
            return Ok(());
        }
        "SETQUOTA" | "SETQUOTABYSTORAGETYPE" => {
            if crate::security::is_caller_superuser(caller, binding, &auth.supergroup) {
                return Ok(());
            }
            return Err(webhdfs_denied(crate::security::access_denied(
                "superuser privilege is required to set quota",
            )));
        }
        _ => {
            if crate::security::is_caller_superuser(caller, binding, &auth.supergroup) {
                return Ok(());
            }
            if !crate::security::permissions_enabled() {
                return Ok(());
            }
            return Err(webhdfs_denied(crate::security::access_denied(format!(
                "WebHDFS operation {op} is denied by NameNode policy"
            ))));
        }
    };

    let guard = service.read().unwrap_or_else(|err| err.into_inner());
    let nn = guard.namesystem_read();
    crate::security::check_client_rpc_permissions(
        &nn,
        method,
        &body,
        caller,
        binding,
        &auth.supergroup,
    )
    .map_err(|err| {
        if ec_ops.contains(&op.as_str()) {
            if let HdfsError::Remote { class, message } = err {
                let simple = class.rsplit('.').next().unwrap_or(&class);
                let status = if simple == "HadoopIllegalArgumentException" {
                    400
                } else {
                    403
                };
                return (
                    status,
                    serde_json::json!({
                        "RemoteException": {
                            "exception": simple,
                            "javaClassName": class,
                            "message": message,
                        }
                    })
                    .to_string(),
                );
            }
            return webhdfs_denied(err);
        }
        webhdfs_denied(err)
    })
}

fn query_param_for_ec(query: &str) -> Option<String> {
    for part in query.split('&') {
        if part.is_empty() {
            continue;
        }
        let (name, value) = part.split_once('=').unwrap_or((part, ""));
        if name.eq_ignore_ascii_case("ecpolicy") {
            let value = url_decode(value);
            return (!value.is_empty()).then_some(value);
        }
    }
    None
}

fn serde_json_denied(caller: &str, method: &str) -> String {
    serde_json::json!({
        "RemoteException": {
            "exception": "AccessControlException",
            "javaClassName": "org.apache.hadoop.security.AccessControlException",
            "message": format!(
                "Access denied for user {caller}. Superuser privilege is required for operation {method}"
            ),
        }
    })
    .to_string()
}

fn authorize_webhdfs_read<C: FailoverController>(
    service: &RwLock<Service<C>>,
    clean_path: &str,
    query: &str,
    auth: &HttpAuthContext,
) -> Result<(), (u16, String)> {
    authorize_webhdfs_op(service, clean_path, query, auth)
}

fn authorize_webhdfs_write<C: FailoverController>(
    service: &RwLock<Service<C>>,
    clean_path: &str,
    _method: &str,
    query: &str,
    auth: &HttpAuthContext,
) -> Result<(), (u16, String)> {
    authorize_webhdfs_op(service, clean_path, query, auth)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::net::TcpListener;
    use std::thread;

    #[test]
    fn ui_routes_and_jmx_keep_legacy_beans() {
        let body = {
            // Build a document without a live HA service by formatting beans
            // through the same helpers the HTTP path uses.
            let snap = Snap {
                state: "standby",
                files: 1,
                blocks: 0,
                cap: 0,
                used: 0,
                rem: 0,
                live: 0,
                dead: 0,
                stale: 0,
                safemode: false,
                txid: 0,
                checkpoint_txid: 0,
                checkpoint_ms: 0,
                started_ms: 1,
                last_ha_ms: 0,
                cluster_id: "CID".into(),
                block_pool: "BP-0".into(),
                name_dir: "/tmp/nn".into(),
                live_json: "{}".into(),
                dead_json: "{}".into(),
                host_port: "127.0.0.1:8020".into(),
                rpc_port: 8020,
                block_health: crate::blockmap::BlockHealth::default(),
                corrupt_files: Vec::new(),
                admin_counts: crate::blockmap::AdminNodeCounts::default(),
                vol_failures_total: 0,
                est_cap_lost_total: 0,
                snapshottable_dirs_count: 0,
                snapshots_count: 0,
                snapshottable_dirs_json: "[]".into(),
                snapshots_json: "[]".into(),
                acls_enabled: true,
                metrics: crate::metrics::NameNodeMetricsSnapshot::default(),
            };
            let beans = all_beans(&snap);
            let mut out = String::from("{\n  \"beans\" : [ ");
            for (index, (_, body)) in beans.iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                out.push_str(body);
            }
            out.push_str(" ]\n}");
            out
        };
        assert!(body.contains("Hadoop:service=NameNode,name=NameNodeStatus"));
        assert!(body.contains("\"State\" : \"standby\""));
        assert!(body.contains("Hadoop:service=NameNode,name=FSNamesystemState"));
        assert!(body.contains("\"FilesTotal\" : 1"));
        assert!(body.contains("NameNodeInfo"));
        assert!(body.contains("java.lang:type=Memory"));
        let filtered = filter_named(&body, "NameNodeStatus");
        assert!(filtered.contains("NameNodeStatus"));
        assert!(!filtered.contains("FSNamesystemState"));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 512];
            let _ = stream.read(&mut buf);
            write_resp(
                &mut stream,
                200,
                "text/html; charset=utf-8",
                DFSHEALTH_HTML.as_bytes(),
            )
            .unwrap();
        });
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client
            .write_all(b"GET /dfshealth.html HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).unwrap();
        handle.join().unwrap();
        assert!(INDEX_HTML.contains("dfshealth.html"));
        assert!(response.contains("Overview"));
        assert!(response.contains("Datanodes"));
        assert!(DFSHEALTH_HTML.contains("Volume Failures"));
    }

    #[test]
    fn ha_config_fills_overview_nameservice_and_rpc_address() {
        let mut props = BTreeMap::new();
        props.insert("dfs.nameservices".into(), "chip-hdfs".into());
        props.insert("dfs.ha.namenodes.chip-hdfs".into(), "nn1,nn2".into());
        props.insert(
            "dfs.namenode.rpc-address.chip-hdfs.nn1".into(),
            "127.0.0.1:8020".into(),
        );
        props.insert(
            "dfs.namenode.rpc-address.chip-hdfs.nn2".into(),
            "192.0.2.42:8020".into(),
        );
        set_http_meta(props, "0.0.0.0:8020", "");
        let xml = conf_xml();
        assert!(
            xml.contains("<name>dfs.nameservice.id</name><value>chip-hdfs</value>"),
            "{xml}"
        );
        assert!(
            xml.contains("<name>dfs.ha.namenode.id</name><value>nn1</value>"),
            "{xml}"
        );
        let meta = HTTP_META.lock().unwrap_or_else(|err| err.into_inner());
        assert_eq!(meta.rpc, "127.0.0.1:8020");
    }

    fn filter_named(body: &str, qry: &str) -> String {
        let mut selected = Vec::new();
        for chunk in body.split("\"name\" : \"") {
            if chunk.starts_with(qry) || chunk.contains(&format!("name={qry}")) {
                selected.push(chunk);
            }
        }
        selected.join("")
    }

    #[test]
    fn webhdfs_write_ops_cover_mkdirs_perm_owner_rename_setrep_create_delete_and_standby() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-webhdfs-write-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let service = crate::ha::test_active_service(&dir);
        // Register a live DataNode so CREATE redirect has a target
        {
            let guard = service.read().unwrap();
            let mut nn = guard.namesystem();
            nn.register_addr_info("dn-1", "127.0.0.1", "127.0.0.1", 9866, 9864)
                .unwrap();
        }

        let send = |method: &str, target: &str| -> (String, String) {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let req = format!(
                "{method} {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            );
            let client_handle = thread::spawn(move || {
                let mut client = TcpStream::connect(addr).unwrap();
                client.write_all(req.as_bytes()).unwrap();
                let mut resp = String::new();
                client.read_to_string(&mut resp).unwrap();
                resp
            });
            let (mut server, _) = listener.accept().unwrap();
            let mut buf = [0u8; 4096];
            let n = server.read(&mut buf).unwrap();
            let head = String::from_utf8_lossy(&buf[..n]).into_owned();
            handle_ui(&mut server, &service, &head, &[]).unwrap();
            drop(server);
            let raw = client_handle.join().unwrap();
            let (h, b) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
            (h.to_string(), b.to_string())
        };

        // MKDIRS
        let superuser = crate::security::process_user();
        // Unauthenticated WebHDFS write without user.name must be rejected with 403.
        let (unauth_h, _) = send("PUT", "/webhdfs/v1/ops/unauth?op=MKDIRS&permission=750");
        assert!(unauth_h.starts_with("HTTP/1.1 403"), "{unauth_h}");
        let (h, b) = send(
            "PUT",
            &format!("/webhdfs/v1/ops/sub?op=MKDIRS&permission=750&user.name={superuser}"),
        );
        assert!(h.contains("200 OK"), "h={h} b={b}");
        assert_eq!(b, "{\"boolean\":true}");

        // GETFILESTATUS verifies directory + permission 750
        let (h, b) = send(
            "GET",
            &format!("/webhdfs/v1/ops/sub?op=GETFILESTATUS&user.name={superuser}"),
        );
        assert!(h.contains("200 OK"), "h={h} b={b}");
        assert!(b.contains("\"permission\":\"750\""), "b={b}");

        // SETPERMISSION -> 700
        let (h, b) = send(
            "PUT",
            &format!("/webhdfs/v1/ops/sub?op=SETPERMISSION&permission=700&user.name={superuser}"),
        );
        assert!(h.contains("200 OK"), "h={h} b={b}");
        let (_, b) = send(
            "GET",
            &format!("/webhdfs/v1/ops/sub?op=GETFILESTATUS&user.name={superuser}"),
        );
        assert!(b.contains("\"permission\":\"700\""), "b={b}");

        // SETOWNER -> alice:eng (and error when both empty)
        let (h, _) = send(
            "PUT",
            &format!("/webhdfs/v1/ops/sub?op=SETOWNER&user.name={superuser}"),
        );
        assert!(h.contains("400 "), "h={h}");
        let (h, b) = send(
            "PUT",
            &format!("/webhdfs/v1/ops/sub?op=SETOWNER&owner=alice&group=eng&user.name={superuser}"),
        );
        assert!(h.contains("200 OK"), "h={h} b={b}");
        let (_, b) = send(
            "GET",
            &format!("/webhdfs/v1/ops/sub?op=GETFILESTATUS&user.name={superuser}"),
        );
        assert!(b.contains("\"owner\":\"alice\""), "b={b}");
        assert!(b.contains("\"group\":\"eng\""), "b={b}");

        // RENAME
        let (h, b) = send(
            "PUT",
            &format!("/webhdfs/v1/ops/sub?op=RENAME&destination=/ops/moved&user.name={superuser}"),
        );
        assert!(h.contains("200 OK"), "h={h} b={b}");
        assert_eq!(b, "{\"boolean\":true}");

        // CREATE -> 307 Temporary Redirect to DataNode HTTP
        let (h, _) = send(
            "PUT",
            &format!("/webhdfs/v1/ops/moved/hello.txt?op=CREATE&overwrite=true&replication=2&user.name={superuser}"),
        );
        assert!(h.contains("307 Temporary Redirect"), "h={h}");
        assert!(
            h.contains("Location: http://127.0.0.1:9864/webhdfs/v1/ops/moved/hello.txt?op=CREATE"),
            "h={h}"
        );

        // CREATE with noredirect=true -> 200 {"Location": "..."}
        let (h, b) = send(
            "PUT",
            &format!(
                "/webhdfs/v1/ops/moved/hello.txt?op=CREATE&noredirect=true&user.name={superuser}"
            ),
        );
        assert!(h.contains("200 OK"), "h={h} b={b}");
        assert!(
            b.contains(
                "\"Location\":\"http://127.0.0.1:9864/webhdfs/v1/ops/moved/hello.txt?op=CREATE"
            ),
            "b={b}"
        );

        // SETREPLICATION on directory returns false (matching Hadoop)
        let (h, b) = send(
            "PUT",
            &format!("/webhdfs/v1/ops/moved?op=SETREPLICATION&replication=2&user.name={superuser}"),
        );
        assert!(h.contains("200 OK"), "h={h} b={b}");
        assert_eq!(b, "{\"boolean\":false}");

        // DELETE recursive=true
        let (h, b) = send(
            "DELETE",
            &format!("/webhdfs/v1/ops?op=DELETE&recursive=true&user.name={superuser}"),
        );
        assert!(h.contains("200 OK"), "h={h} b={b}");
        assert_eq!(b, "{\"boolean\":true}");
        let (h, _) = send(
            "GET",
            &format!("/webhdfs/v1/ops?op=GETFILESTATUS&user.name={superuser}"),
        );
        assert!(h.contains("404 "), "h={h}");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn jmx_and_prom_expose_live_block_disk_rpc_and_qjm_metrics() {
        let m = crate::metrics::NameNodeMetrics::new();
        m.record_rpc_queue(std::time::Duration::from_micros(250));
        m.record_rpc_processing(std::time::Duration::from_millis(12));
        m.record_rpc_error("org.apache.hadoop.ipc.StandbyException");
        m.record_block_report(std::time::Duration::from_millis(18));
        m.record_storage_block_report(std::time::Duration::from_millis(9));
        m.record_journal_sync(std::time::Duration::from_millis(4));
        m.record_journal_quorum_error();
        m.record_journal_node_failure("10.0.0.2:8485");

        let snap = Snap {
            state: "active",
            files: 10,
            blocks: 6,
            cap: 100_000,
            used: 20_000,
            rem: 80_000,
            live: 3,
            dead: 0,
            stale: 0,
            safemode: false,
            txid: 42,
            checkpoint_txid: 40,
            checkpoint_ms: 1000,
            started_ms: 500,
            last_ha_ms: 600,
            cluster_id: "CID-MET".into(),
            block_pool: "BP-MET".into(),
            name_dir: "/tmp/nn-met".into(),
            live_json: "{}".into(),
            dead_json: "{}".into(),
            host_port: "127.0.0.1:8020".into(),
            rpc_port: 8020,
            block_health: crate::blockmap::BlockHealth {
                missing_blocks: 2,
                missing_repl_one_blocks: 1,
                corrupt_blocks: 1,
                under_replicated_blocks: 3,
                pending_replication_blocks: 2,
                scheduled_replication_blocks: 1,
                pending_deletion_blocks: 4,
            },
            corrupt_files: Vec::new(),
            admin_counts: crate::blockmap::AdminNodeCounts::default(),
            vol_failures_total: 2,
            est_cap_lost_total: 4_000_000_000,
            snapshottable_dirs_count: 0,
            snapshots_count: 0,
            snapshottable_dirs_json: "[]".into(),
            snapshots_json: "[]".into(),
            acls_enabled: true,
            metrics: m.snapshot(),
        };
        let beans = all_beans(&snap);
        let jmx: String = beans
            .iter()
            .map(|(_, b)| b.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(jmx.contains("\"MissingBlocks\" : 2"));
        assert!(jmx.contains("\"MissingReplOneBlocks\" : 1"));
        assert!(jmx.contains("\"CorruptBlocks\" : 1"));
        assert!(jmx.contains("\"UnderReplicatedBlocks\" : 3"));
        assert!(jmx.contains("\"PendingReplicationBlocks\" : 2"));
        assert!(jmx.contains("\"PendingDeletionBlocks\" : 4"));
        assert!(jmx.contains("\"VolumeFailuresTotal\" : 2"));
        assert!(jmx.contains("\"EstimatedCapacityLostTotal\" : 4000000000"));
        assert!(jmx.contains("Hadoop:service=NameNode,name=NameNodeActivity"));
        assert!(jmx.contains("\"BlockReportNumOps\" : 1"));
        assert!(jmx.contains("\"JournalSyncNumOps\" : 1"));
        assert!(jmx.contains("\"JournalQuorumErrors\" : 1"));
        assert!(jmx.contains("\"10.0.0.2:8485\":1"));
        assert!(jmx.contains("Hadoop:service=NameNode,name=RpcActivityForPort8020"));
        assert!(jmx.contains("\"RpcQueueTimeNumOps\" : 1"));
        assert!(jmx.contains("\"RpcProcessingTimeNumOps\" : 1"));
        assert!(jmx.contains("\"RpcErrors\" : 1"));
        assert!(jmx.contains("\"StandbyException\":1"));
    }

    #[test]
    fn fsck_http_honors_path_scope_and_query_flags() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-fsck-http-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let service = crate::ha::test_active_service(&dir);
        {
            let guard = service.read().unwrap();
            let mut nn = guard.namesystem();
            nn.register("dn-a");
            nn.heartbeat("dn-a", 1_000_000_000, 0, 1_000_000_000);
            nn.mkdirs("/data", 0o755).unwrap();
            nn.mkdirs("/other", 0o755).unwrap();
            nn.create("/data/ok", "client", 1, 0o644, true, 134_217_728)
                .unwrap();
            let (block, _, _) = nn.add_block("/data/ok", "client", None, &[]).unwrap();
            nn.received("dn-a", "s1", block.id, 10, block.gen_stamp)
                .unwrap();
            nn.complete("/data/ok", "client", Some(10)).unwrap();
            nn.create("/other/big", "client", 1, 0o644, true, 134_217_728)
                .unwrap();
            let (other, _, _) = nn.add_block("/other/big", "client", None, &[]).unwrap();
            nn.received("dn-a", "s1", other.id, 40, other.gen_stamp)
                .unwrap();
            nn.complete("/other/big", "client", Some(40)).unwrap();
        }

        let send = |target: &str| -> String {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let req =
                format!("GET {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
            let client_handle = thread::spawn(move || {
                let mut client = TcpStream::connect(addr).unwrap();
                client.write_all(req.as_bytes()).unwrap();
                let mut resp = String::new();
                client.read_to_string(&mut resp).unwrap();
                resp
            });
            let (mut server, _) = listener.accept().unwrap();
            let mut buf = [0u8; 4096];
            let n = server.read(&mut buf).unwrap();
            let head = String::from_utf8_lossy(&buf[..n]).into_owned();
            handle_ui(&mut server, &service, &head, &[]).unwrap();
            drop(server);
            let raw = client_handle.join().unwrap();
            raw.split_once("\r\n\r\n")
                .map(|(_, body)| body.to_string())
                .unwrap_or(raw)
        };

        let scoped = send("/fsck?path=/data");
        assert!(scoped.contains("Total files:\t1"), "{scoped}");
        assert!(scoped.contains("Total size:\t10 B"), "{scoped}");
        assert!(
            scoped.contains("The filesystem under path '/data' is HEALTHY"),
            "{scoped}"
        );
        assert!(!scoped.contains("Total size:\t50 B"), "{scoped}");

        let listed = send("/fsck?path=/data&files=1&blocks=1&locations=1&racks=1&replicadetails=1");
        assert!(listed.contains("/data/ok 10 bytes"), "{listed}");
        assert!(listed.contains("Live_repl=1"), "{listed}");
        assert!(listed.contains("(LIVE)"), "{listed}");

        let missing = send("/fsck?path=/no/such");
        assert!(
            missing.contains("Path '/no/such' does not exist"),
            "{missing}"
        );

        {
            let guard = service.read().unwrap();
            let mut nn = guard.namesystem();
            nn.create("/data/bad", "client", 1, 0o644, true, 134_217_728)
                .unwrap();
            let (bad, _, _) = nn.add_block("/data/bad", "client", None, &[]).unwrap();
            nn.received("dn-a", "s1", bad.id, 10, bad.gen_stamp)
                .unwrap();
            nn.complete("/data/bad", "client", Some(10)).unwrap();
            nn.received("dn-a", "s1", bad.id, 9, bad.gen_stamp).unwrap();
        }
        let superuser = crate::security::process_user();
        let denied_ugi = send("/fsck?path=/data&move=1&ugi=non-superuser-alice");
        assert!(
            denied_ugi.contains("superuser required for mutating fsck"),
            "{denied_ugi}"
        );
        let moved = send(&format!("/fsck?path=/data&move=1&user.name={superuser}"));
        assert!(
            moved.contains("The filesystem under path '/data' is CORRUPT"),
            "{moved}"
        );
        {
            let guard = service.read().unwrap();
            let nn = guard.namesystem();
            assert!(nn.path_exists("/data/ok").unwrap());
            assert!(!nn.path_exists("/data/bad").unwrap());
            assert!(nn.path_exists("/lost+found/data/bad").unwrap());
        }
        let deleted = send(&format!(
            "/fsck?path=/lost%2Bfound&delete=1&ugi={superuser},supergroup"
        ));
        assert!(
            deleted.contains("CORRUPT") || deleted.contains("FAILED"),
            "{deleted}"
        );
        {
            let guard = service.read().unwrap();
            let nn = guard.namesystem();
            assert!(nn.path_exists("/data/ok").unwrap());
            assert!(!nn.path_exists("/lost+found/data/bad").unwrap());
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn every_parsed_webhdfs_op_is_classified() {
        let source = include_str!("webhdfs.rs");
        let mut ops = Vec::new();
        for line in source.lines() {
            let trimmed = line.trim();
            if !trimmed.contains("=>") && !trimmed.starts_with('|') && !trimmed.starts_with('"') {
                continue;
            }
            if !(trimmed.contains("=>") || trimmed.starts_with('|') || trimmed.ends_with('|')) {
                continue;
            }
            let mut rest = trimmed;
            while let Some(start) = rest.find('"') {
                rest = &rest[start + 1..];
                let Some(end) = rest.find('"') else { break };
                let name = &rest[..end];
                rest = &rest[end + 1..];
                if name.len() >= 3
                    && name
                        .chars()
                        .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
                    && name.chars().any(|c| c.is_ascii_uppercase())
                {
                    ops.push(name.to_string());
                }
            }
        }
        ops.sort();
        ops.dedup();
        let skip = [
            "GET",
            "HEAD",
            "PUT",
            "POST",
            "DELETE",
            "OPTIONS",
            "DIRECTORY",
            "NULL",
            "CRC32",
            "OVERWRITE",
            "CREATE",
            "REPLACE",
            "PQE",
            "FILE",
            "SYMLINK",
        ];
        let storage = [
            "ALL_SSD",
            "ARCHIVE",
            "COLD",
            "DECOMMISSIONED",
            "DECOMMISSION_INPROGRESS",
            "DISK",
            "ENTERING_MAINTENANCE",
            "HOT",
            "IN_MAINTENANCE",
            "LAZY_PERSIST",
            "NORMAL",
            "NVDIMM",
            "ONE_SSD",
            "PROVIDED",
            "RAM_DISK",
            "SSD",
            "WARM",
        ];
        let mut missing = Vec::new();
        for op in &ops {
            if skip.contains(&op.as_str()) || storage.contains(&op.as_str()) {
                continue;
            }
            if op == "HDFS_DELEGATION_TOKEN" {
                continue;
            }
            if classify_webhdfs_op(op) == WebHdfsOpClass::Unclassified {
                missing.push(op.clone());
            }
        }
        assert!(
            ops.iter().any(|op| op == "MKDIRS"),
            "parser scan missed MKDIRS: {ops:?}"
        );
        assert!(missing.is_empty(), "unclassified WebHDFS ops: {missing:?}");
    }
}
