//! DataNode HTTP on the info port: Hadoop 3.5.0 UI paths, `/jmx`, and `/prom`.
//!
//! Idle sockets stay off the worker threads. Boards have 483 MB RAM, so the
//! pending set and the worker pool stay small.

use std::collections::{BTreeMap, VecDeque};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use hdfs_config::HdfsSettings;
use tracing::{info, warn};

use crate::metrics::{process_sample, DnMetrics};
use crate::replica::ReplicaSet;
use crate::status::DnStatus;

const INDEX_HTML: &str = include_str!("../web/index.html");
const DATANODE_HTML: &str = include_str!("../web/datanode.html");
const APP_CSS: &str = include_str!("../web/app.css");
const APP_JS: &str = include_str!("../web/app.js");
const ROBOTS: &str = "User-agent: *\nDisallow: /\n";
const LOG_LEVEL_HTML: &str = "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\" /><meta name=\"viewport\" content=\"width=device-width, initial-scale=1\" /><title>Log Level</title><link rel=\"stylesheet\" href=\"/static/app.css\" /></head><body><div class=\"wrap\"><h1>Log Level</h1><p>hdfs-rs uses the process tracing filter. This page is read-only. Log-level changes are refused.</p><p><a href=\"/datanode.html\">Back to overview</a></p></div></body></html>";

/// Idle browser/keep-alive sockets stay off worker threads in the poll set.
/// Worker count scales with CPUs (8..=32) so 512 MB CHIP boards stay bounded
/// (8 x 256 KiB = 2 MiB stack) while multi-core hosts handle bursts.
const HTTP_READ_TIMEOUT: Duration = Duration::from_secs(5);
const HTTP_HEADER_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(15);
const HTTP_HEADER_LIMIT: usize = 16 * 1024;
const HTTP_WORKER_STACK: usize = 256 * 1024;

fn dn_http_workers() -> usize {
    thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .clamp(4, 16)
}

fn dn_http_max_connections() -> usize {
    let cpus = thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    if cpus <= 2 {
        64
    } else {
        128
    }
}

thread_local! {
    static DN_HTTP_KEEP_ALIVE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(crate) fn set_http_keep_alive(enabled: bool) {
    DN_HTTP_KEEP_ALIVE.with(|cell| cell.set(enabled));
}

pub(crate) fn http_connection_header() -> &'static str {
    DN_HTTP_KEEP_ALIVE.with(|cell| if cell.get() { "keep-alive" } else { "close" })
}

pub(crate) fn is_http_keep_alive() -> bool {
    DN_HTTP_KEEP_ALIVE.with(std::cell::Cell::get)
}

fn dn_request_wants_keep_alive(head: &str, rest: &[u8]) -> bool {
    let first_line = head.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let raw_path = parts.next().unwrap_or("/");
    let (path, _) = split_query(raw_path);
    let consumes_body = path.starts_with("/webhdfs/v1") && matches!(method, "PUT" | "POST");

    let mut content_length_count = 0usize;
    let mut has_nonzero_cl = false;
    let mut has_te = false;
    let mut explicit_conn: Option<bool> = None;

    for line in head.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim();
            let val = v.trim();
            if key.eq_ignore_ascii_case("content-length") {
                content_length_count += 1;
                if val.parse::<u64>().unwrap_or(1) > 0 {
                    has_nonzero_cl = true;
                }
            } else if key.eq_ignore_ascii_case("transfer-encoding") {
                has_te = true;
            } else if key.eq_ignore_ascii_case("connection") {
                let lower = val.to_ascii_lowercase();
                if lower.contains("close") {
                    explicit_conn = Some(false);
                } else if lower.contains("keep-alive") && explicit_conn.is_none() {
                    explicit_conn = Some(true);
                }
            }
        }
    }

    if content_length_count > 1 {
        return false;
    }
    if !consumes_body && (!rest.is_empty() || has_nonzero_cl || has_te) {
        return false;
    }
    match explicit_conn {
        Some(v) => v,
        None => first_line.contains("HTTP/1.1"),
    }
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

/// Shared state the HTTP workers read.
#[derive(Clone)]
pub struct HttpState {
    pub hostname: String,
    pub xfer_port: u32,
    pub uuid: String,
    pub metrics: DnMetrics,
    pub status: DnStatus,
    pub replicas: ReplicaSet,
    pub settings: HdfsSettings,
    pub extra: BTreeMap<String, String>,
    pub log_dir: String,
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

struct HttpPool {
    jobs: Mutex<VecDeque<HttpJob>>,
    ready: Condvar,
}

/// Serve the info port until the process exits.
pub fn serve_http(listener: TcpListener, state: HttpState) {
    info!("http listening on / /datanode.html /jmx /prom /metrics");
    if listener.set_nonblocking(true).is_err() {
        warn!("datanode http could not become nonblocking");
        return;
    }
    let pool = Arc::new(HttpPool {
        jobs: Mutex::new(VecDeque::new()),
        ready: Condvar::new(),
    });
    let returned: Arc<Mutex<Vec<PendingHttp>>> = Arc::new(Mutex::new(Vec::new()));
    let wake_fd = make_wake_fd().map(Arc::new);
    let in_flight = Arc::new(AtomicUsize::new(0));
    let state = Arc::new(state);
    let workers = dn_http_workers();
    for index in 0..workers {
        let pool = Arc::clone(&pool);
        let state = Arc::clone(&state);
        let in_flight = Arc::clone(&in_flight);
        let returned = Arc::clone(&returned);
        let wake_fd = wake_fd.clone();
        let spawned = thread::Builder::new()
            .name(format!("dn-http-{index}"))
            .stack_size(HTTP_WORKER_STACK)
            .spawn(move || loop {
                let job = {
                    let mut jobs = pool.jobs.lock().unwrap_or_else(|err| err.into_inner());
                    while jobs.is_empty() {
                        jobs = pool.ready.wait(jobs).unwrap_or_else(|err| err.into_inner());
                    }
                    jobs.pop_front()
                };
                let Some(mut job) = job else {
                    continue;
                };
                let _ = job.stream.set_nonblocking(false);
                let _ = job.stream.set_read_timeout(Some(HTTP_READ_TIMEOUT));
                let _ = job.stream.set_write_timeout(Some(HTTP_READ_TIMEOUT));
                let wants_ka = dn_request_wants_keep_alive(&job.head, &job.rest);
                set_http_keep_alive(wants_ka);
                handle_request(&mut job.stream, &state, &job.head, &job.rest);
                let keep_alive = is_http_keep_alive();
                set_http_keep_alive(false);
                if keep_alive && job.stream.set_nonblocking(true).is_ok() {
                    let mut ret = returned.lock().unwrap_or_else(|err| err.into_inner());
                    ret.push(PendingHttp {
                        stream: job.stream,
                        buf: Vec::new(),
                        last_activity: Instant::now(),
                        header_started: None,
                        keep_alive: true,
                    });
                    drop(ret);
                }
                in_flight.fetch_sub(1, Ordering::SeqCst);
                signal_wake(wake_fd.as_deref());
            });
        if spawned.is_err() {
            warn!("datanode http worker did not start");
            return;
        }
    }
    let max_connections = dn_http_max_connections();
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

fn dispatch_ready(pool: &HttpPool, ready: &mut Vec<HttpJob>, in_flight: &AtomicUsize) {
    if ready.is_empty() {
        return;
    }
    let mut jobs = pool.jobs.lock().unwrap_or_else(|err| err.into_inner());
    while !ready.is_empty() {
        if jobs.len() >= dn_http_max_connections() {
            break;
        }
        jobs.push_back(ready.remove(0));
        in_flight.fetch_add(1, Ordering::SeqCst);
        pool.ready.notify_one();
    }
}

fn handle_request(stream: &mut TcpStream, state: &HttpState, head: &str, rest: &[u8]) {
    let line = head.lines().next().unwrap_or("");
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let raw_path = parts.next().unwrap_or("/");
    let (path, query) = split_query(raw_path);
    if path.starts_with("/webhdfs/v1") {
        crate::webhdfs::handle_request(stream, state, method, path, query, head, rest);
        return;
    }
    if method != "GET" && method != "HEAD" {
        let _ = write_http(stream, 405, "text/plain", b"method not allowed\n", false);
        return;
    }
    let head_only = method == "HEAD";
    let sample = process_sample();
    state.metrics.set_process(&sample);
    refresh_dataset(state);
    match path {
        "/" | "/datanode.html" => {
            let _ = write_http(
                stream,
                200,
                "text/html; charset=utf-8",
                DATANODE_HTML.as_bytes(),
                head_only,
            );
        }
        "/index.html" => {
            let _ = write_http(
                stream,
                200,
                "text/html; charset=utf-8",
                INDEX_HTML.as_bytes(),
                head_only,
            );
        }
        "/robots.txt" => {
            let _ = write_http(stream, 200, "text/plain", ROBOTS.as_bytes(), head_only);
        }
        "/static/app.css" => {
            let _ = write_http(
                stream,
                200,
                "text/css; charset=utf-8",
                APP_CSS.as_bytes(),
                head_only,
            );
        }
        "/static/app.js" => {
            let _ = write_http(
                stream,
                200,
                "application/javascript; charset=utf-8",
                APP_JS.as_bytes(),
                head_only,
            );
        }
        "/jmx" => {
            let info = state.status.view(&state.metrics, Some(&state.replicas));
            let qry = query_param(query, "qry");
            let body = state.metrics.jmx_with_info(
                &state.hostname,
                state.xfer_port,
                &state.uuid,
                qry.as_deref(),
                Some(&info),
            );
            let _ = write_http(stream, 200, "application/json", body.as_bytes(), head_only);
        }
        "/prom" | "/metrics" => {
            let info = state.status.view(&state.metrics, Some(&state.replicas));
            let body =
                state
                    .metrics
                    .prometheus_with_info(&state.hostname, state.xfer_port, Some(&info));
            let _ = write_http(
                stream,
                200,
                "text/plain; version=0.0.4",
                body.as_bytes(),
                head_only,
            );
        }
        "/conf" => {
            let sec = hdfs_pqe::current_rpc_security();
            if sec.requires_pqe() {
                let auth_ok = sec.trust.as_deref().and_then(|trust| {
                    head.lines()
                        .skip(1)
                        .find_map(|line| {
                            let (k, v) = line.split_once(':')?;
                            k.trim()
                                .eq_ignore_ascii_case(hdfs_pqe::PQE_AUTH_HEADER)
                                .then_some(v.trim())
                        })
                        .and_then(|hdr| {
                            let empty = hdfs_pqe::body_sha512_hex(&[]);
                            hdfs_pqe::verify_http_request(trust, hdr, method, raw_path, &empty).ok()
                        })
                });
                match auth_ok {
                    Some(b) if b.is_admin() || b.is_daemon() => {}
                    Some(_) => {
                        let _ = write_http(stream, 403, "text/plain", b"forbidden", head_only);
                        return;
                    }
                    None => {
                        let _ = write_http(
                            stream,
                            401,
                            "text/plain",
                            b"PQE authentication required",
                            head_only,
                        );
                        return;
                    }
                }
            }
            let body = conf_xml(state);
            let _ = write_http(
                stream,
                200,
                "text/xml; charset=utf-8",
                body.as_bytes(),
                head_only,
            );
        }
        "/stacks" => {
            let body = page(
                "Thread dump",
                &format!("<pre>{}</pre>", html_escape(&thread_dump())),
            );
            let _ = write_http(
                stream,
                200,
                "text/html; charset=utf-8",
                body.as_bytes(),
                head_only,
            );
        }
        "/logLevel" => {
            let _ = write_http(
                stream,
                200,
                "text/html; charset=utf-8",
                LOG_LEVEL_HTML.as_bytes(),
                head_only,
            );
        }
        "/logs" => {
            let _ = write_redirect(stream, "/logs/");
        }
        "/logs/" => {
            let body = logs_index(&state.log_dir);
            let _ = write_http(
                stream,
                200,
                "text/html; charset=utf-8",
                body.as_bytes(),
                head_only,
            );
        }
        other if other.starts_with("/logs/") => {
            let name = other.trim_start_matches("/logs/");
            match read_log(&state.log_dir, name) {
                Some(body) => {
                    let page = page(
                        &format!("Log {name}"),
                        &format!("<pre>{}</pre>", html_escape(&body)),
                    );
                    let _ = write_http(
                        stream,
                        200,
                        "text/html; charset=utf-8",
                        page.as_bytes(),
                        head_only,
                    );
                }
                None => {
                    let _ = write_http(stream, 404, "text/plain", b"not found\n", false);
                }
            }
        }
        _ => {
            let _ = write_http(stream, 404, "text/plain", b"not found\n", false);
        }
    }
}

fn refresh_dataset(state: &HttpState) {
    let root = state.replicas.storage().root();
    let Some((capacity, avail)) = disk_bytes(&root) else {
        let _ = state.metrics.check_volume_health(&root);
        return;
    };
    let _ = state.metrics.check_volume_health(&root);
    let reserved = state
        .extra
        .get("dfs.datanode.du.reserved")
        .map(|raw| parse_bytes(raw))
        .unwrap_or(0);
    let snapshot = state.replicas.report_dfs_snapshot();
    let dfs_used = state
        .replicas
        .storage()
        .disk_space()
        .dfs_bytes_for_report(snapshot.dfs);
    let (capacity, remaining) = match state
        .replicas
        .storage()
        .disk_space()
        .report(state.replicas.storage().root_path(), || snapshot.dfs)
    {
        Ok(report) => (report.capacity, report.available),
        Err(_) => (capacity, avail.saturating_sub(reserved)),
    };
    let blocks = snapshot.blocks;
    state
        .metrics
        .set_dataset(capacity, dfs_used, remaining, blocks);
}

fn disk_bytes(path: &std::path::Path) -> Option<(u64, u64)> {
    let output = std::process::Command::new("df")
        .args(["-B1", "--output=size,avail"])
        .arg(path)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let line = text.lines().nth(1)?;
    let mut nums = line.split_whitespace();
    let size = nums.next()?.parse().ok()?;
    let avail = nums.next()?.parse().ok()?;
    Some((size, avail))
}

fn parse_bytes(raw: &str) -> u64 {
    let raw = raw.trim();
    let split = raw
        .find(|ch: char| ch.is_ascii_alphabetic())
        .unwrap_or(raw.len());
    let (number, suffix) = raw.split_at(split);
    let factor: u64 = match suffix.to_ascii_lowercase().as_str() {
        "" => 1,
        "k" => 1024,
        "m" => 1024 * 1024,
        "g" => 1024 * 1024 * 1024,
        _ => 1,
    };
    number
        .trim()
        .parse::<u64>()
        .unwrap_or(0)
        .saturating_mul(factor)
}

fn write_http(
    stream: &mut TcpStream,
    status: u16,
    content: &str,
    body: &[u8],
    head_only: bool,
) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        302 => "Found",
        404 => "Not Found",
        405 => "Method Not Allowed",
        _ => "Error",
    };
    let payload = if head_only { &[] } else { body };
    let conn = http_connection_header();
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content}\r\nContent-Length: {}\r\nConnection: {conn}\r\n\r\n",
        body.len()
    );
    let mut combined = Vec::with_capacity(header.len() + payload.len());
    combined.extend_from_slice(header.as_bytes());
    combined.extend_from_slice(payload);
    let res = stream.write_all(&combined);
    if res.is_err() {
        set_http_keep_alive(false);
    }
    res
}

fn write_redirect(stream: &mut TcpStream, location: &str) -> std::io::Result<()> {
    let conn = http_connection_header();
    let header = format!(
        "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: {conn}\r\n\r\n"
    );
    let res = stream.write_all(header.as_bytes());
    if res.is_err() {
        set_http_keep_alive(false);
    }
    res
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

fn url_decode(input: &str) -> String {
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

fn conf_xml(state: &HttpState) -> String {
    let mut props = state.extra.clone();
    props.insert("fs.defaultFS".into(), state.settings.fs_default_fs.clone());
    props.insert(
        "dfs.replication".into(),
        state.settings.dfs_replication.to_string(),
    );
    props.insert(
        "dfs.blocksize".into(),
        state.settings.dfs_blocksize.to_string(),
    );
    props.insert(
        "dfs.datanode.data.dir".into(),
        state.settings.dfs_datanode_data_dir.clone(),
    );
    props.insert(
        "dfs.datanode.address".into(),
        state.settings.dfs_datanode_address.clone(),
    );
    props.insert(
        "dfs.datanode.ipc.address".into(),
        state.settings.dfs_datanode_ipc_address.clone(),
    );
    props.insert(
        "dfs.datanode.http.address".into(),
        state.settings.dfs_datanode_http_address.clone(),
    );
    props.insert(
        "dfs.datanode.hostname".into(),
        state.settings.dfs_datanode_hostname.clone(),
    );
    props.insert(
        "dfs.heartbeat.interval".into(),
        state.settings.dfs_heartbeat_interval_sec.to_string(),
    );
    props.insert(
        "dfs.checksum.type".into(),
        state.settings.dfs_checksum_type.clone(),
    );
    let mut out = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"no\"?><configuration>\n",
    );
    for (key, value) in &props {
        let safe_val = hdfs_config::redact_value(key, value);
        out.push_str(&format!(
            "<property><name>{}</name><value>{}</value><final>false</final><source>programmatically</source></property>\n",
            xml_escape(key),
            xml_escape(safe_val)
        ));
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

fn html_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn page(title: &str, body: &str) -> String {
    format!(
        "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\" /><meta name=\"viewport\" content=\"width=device-width, initial-scale=1\" /><title>{}</title><link rel=\"stylesheet\" href=\"/static/app.css\" /></head><body><div class=\"wrap\"><p><a href=\"/datanode.html\">Overview</a></p><h1>{}</h1>{}</div></body></html>",
        html_escape(title),
        html_escape(title),
        body
    )
}

fn thread_dump() -> String {
    let mut out = String::from("hdfs-rs DataNode thread dump\n");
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

fn logs_index(dir: &str) -> String {
    let mut rows = String::new();
    if !dir.is_empty() {
        if let Ok(entries) = std::fs::read_dir(dir) {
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

fn read_log(dir: &str, name: &str) -> Option<String> {
    if name.contains("..") || name.contains('/') {
        return None;
    }
    if dir.is_empty() {
        return None;
    }
    std::fs::read_to_string(std::path::Path::new(dir).join(name)).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::BlockStorage;
    use std::net::TcpListener;

    fn test_state(dir: &std::path::Path) -> HttpState {
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let metrics = DnMetrics::new();
        metrics.set_dataset(1000, 40, 500, 1);
        let status = DnStatus::new();
        let registration = crate::messages::Registration {
            ip_addr: "127.0.0.1".into(),
            hostname: "nodea.example".into(),
            uuid: "dn-1".into(),
            xfer_port: 9866,
            info_port: 9864,
            ipc_port: 9867,
            layout_version: 0,
            namespace_id: 0,
            cluster_id: "CID-1".into(),
            ctime: 0,
            block_pool_id: "BP-1".into(),
            storage_uuid: "ds-1".into(),
            storage_type: 1,
        };
        status.set_identity(&registration, &dir.display().to_string(), 0);
        status.note_registration("127.0.0.1:8020", "BP-1", "CID-1");
        HttpState {
            hostname: "nodea.example".into(),
            xfer_port: 9866,
            uuid: "ds-1".into(),
            metrics,
            status,
            replicas,
            settings: HdfsSettings::default(),
            extra: BTreeMap::new(),
            log_dir: String::new(),
        }
    }

    fn start_http() -> (u16, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-rs-dn-http-{}-{}",
            std::process::id(),
            now_tag()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let state = test_state(&dir);
        thread::spawn(move || serve_http(listener, state));
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                return (port, dir);
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("datanode http did not listen on {port}");
    }

    fn now_tag() -> u128 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or(0)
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
    fn ui_routes_and_datanode_info_bean() {
        let (port, dir) = start_http();
        let root = http_get(port, "/");
        assert!(root.contains("HTTP/1.1 200"), "{root}");
        assert!(root.contains("DataNode Information"), "{root}");
        assert!(root.contains("Block Pools"), "{root}");
        assert!(root.contains("Volume Information"), "{root}");
        let page = http_get(port, "/datanode.html");
        assert!(page.contains("HTTP/1.1 200"), "{page}");
        assert!(page.contains("hdfs-rs DataNode"), "{page}");
        let index = http_get(port, "/index.html");
        assert!(index.contains("datanode.html"), "{index}");
        let css = http_get(port, "/static/app.css");
        assert!(css.contains("HTTP/1.1 200"), "{css}");
        let js = http_get(port, "/static/app.js");
        assert!(js.contains("DataNodeInfo"), "{js}");
        let jmx = http_get(port, "/jmx?qry=Hadoop:service=DataNode,name=DataNodeInfo");
        assert!(jmx.contains("HTTP/1.1 200"), "{jmx}");
        assert!(jmx.contains("DataNodeInfo"), "{jmx}");
        assert!(jmx.contains("\"DataPort\":\"9866\""), "{jmx}");
        assert!(jmx.contains("BPServiceActorInfo"), "{jmx}");
        assert!(jmx.contains("VolumeInfo"), "{jmx}");
        assert!(jmx.contains("ClusterId"), "{jmx}");
        let all = http_get(port, "/jmx");
        assert!(all.contains("DataNodeActivity-nodea.example-9866"), "{all}");
        assert!(all.contains("DataNodeInfo"), "{all}");
        let prom = http_get(port, "/prom");
        assert!(prom.contains("data_node_info_xceiver_count"), "{prom}");
        assert!(prom.contains("data_node_activity_bytes_written"), "{prom}");
        let metrics = http_get(port, "/metrics");
        assert!(
            metrics.contains("data_node_info_xmits_in_progress"),
            "{metrics}"
        );
        let conf = http_get(port, "/conf");
        assert!(conf.contains("dfs.datanode.http.address"), "{conf}");
        let missing = http_get(port, "/not-a-page");
        assert!(missing.contains("HTTP/1.1 404"), "{missing}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn idle_http_connection_does_not_delay_jmx() {
        let (port, dir) = start_http();
        let _idle = TcpStream::connect(("127.0.0.1", port)).unwrap();
        thread::sleep(Duration::from_millis(50));
        let started = Instant::now();
        let response = http_get(port, "/jmx?qry=Hadoop:service=DataNode,name=DataNodeInfo");
        let elapsed = started.elapsed();
        assert!(
            response.contains("HTTP/1.1 200"),
            "jmx response was {response}"
        );
        assert!(response.contains("DataNodeInfo"), "jmx body was {response}");
        assert!(
            elapsed < Duration::from_secs(2),
            "idle connection delayed /jmx for {elapsed:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn slow_http_headers_do_not_delay_jmx() {
        let (port, dir) = start_http();
        let mut slow = TcpStream::connect(("127.0.0.1", port)).unwrap();
        slow.write_all(b"GET /jmx").unwrap();
        thread::sleep(Duration::from_millis(50));
        let started = Instant::now();
        let response = http_get(port, "/datanode.html");
        let elapsed = started.elapsed();
        assert!(
            response.contains("HTTP/1.1 200"),
            "page response was {response}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "slow headers delayed /datanode.html for {elapsed:?}"
        );
        drop(slow);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn keep_alive_disabled_for_unread_bodies_and_duplicate_cl() {
        assert!(dn_request_wants_keep_alive(
            "GET /jmx HTTP/1.1\r\nHost: localhost",
            b""
        ));
        assert!(!dn_request_wants_keep_alive(
            "POST /jmx HTTP/1.1\r\nContent-Length: 50",
            b""
        ));
        assert!(!dn_request_wants_keep_alive(
            "GET /jmx HTTP/1.1\r\nTransfer-Encoding: chunked",
            b""
        ));
        assert!(!dn_request_wants_keep_alive(
            "GET /webhdfs/v1/f?op=OPEN HTTP/1.1\r\nHost: localhost",
            b"GET /jmx HTTP/1.1\r\n"
        ));
        assert!(!dn_request_wants_keep_alive(
            "GET /jmx HTTP/1.1\r\nContent-Length: 0\r\nContent-Length: 10",
            b""
        ));
        assert!(dn_request_wants_keep_alive(
            "PUT /webhdfs/v1/f?op=CREATE HTTP/1.1\r\nContent-Length: 100",
            b"hello"
        ));
        assert!(!dn_request_wants_keep_alive(
            "PUT /webhdfs/v1/f?op=CREATE HTTP/1.1\r\nContent-Length: 0\r\nContent-Length: 10",
            b""
        ));
    }
}
