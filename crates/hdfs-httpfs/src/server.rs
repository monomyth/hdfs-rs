//! HTTP/1.1 (+ optional rustls HTTPS) server implementing Hadoop 3.5.0 `HttpFSServer`.

use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use hdfs_proto::vendor::hadoop::hdfs::SnapshotDiffReportCursorProto;
use hdfs_proto::HdfsError;
use serde_json::json;

use crate::auth::{
    authenticate_and_authorize, normalize_decoded_path, normalize_webhdfs_path, query_param_ci,
    query_params_all_ci, AuthError,
};
use crate::backend::{
    create_file_with_opts, delete_raw, get_block_locations_raw, get_file_info, get_file_link_info,
    get_server_defaults, get_trash_root, hadoop_file_checksum, list_status_batch_raw,
    list_status_raw, mkdirs_with_perm, CreateOptions, HttpFsBackend,
};
use crate::config::{AccessMode, HttpFsConfig};
use crate::json::{
    acl_status_json, block_locations_json, content_summary_json, decode_xattr_value,
    directory_listing_json, file_checksum_json, file_status_json, file_statuses_json,
    fs_status_json, list_xattrs_json, located_blocks_json, map_hdfs_error, parse_acl_spec,
    parse_fs_action, parse_xattr_name, quota_usage_json, remote_exception_json,
    server_defaults_json, snapshot_diff_listing_json, snapshot_diff_report_json,
    snapshot_listing_json, snapshottable_dir_listing_json, storage_policies_json,
    storage_policy_json, xattrs_json,
};
use crate::metrics::HttpFsMetrics;

const MAX_HEADER_BYTES: usize = 65_536;
const MAX_CONCURRENT_CONNS: usize = 1000;

struct ConnGuard(Arc<AtomicUsize>);
impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
const IO_TIMEOUT: Duration = Duration::from_secs(60);

pub struct HttpFsServer {
    pub config: Arc<HttpFsConfig>,
    pub backend: Arc<HttpFsBackend>,
    pub metrics: Arc<HttpFsMetrics>,
    pub tls_config: Option<Arc<rustls::ServerConfig>>,
    listener: TcpListener,
    pub local_addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    active_conns: Arc<AtomicUsize>,
}

impl HttpFsServer {
    pub fn bind(config: HttpFsConfig) -> Result<Self, String> {
        let backend = HttpFsBackend::from_loaded(&config.hdfs)?;
        let tls_config = if config.ssl_enabled {
            let cert_path = config.tls_cert.as_deref().ok_or_else(|| {
                "httpfs.ssl.enabled=true requires httpfs.ssl.cert / --tls-cert".to_string()
            })?;
            let key_path = config.tls_key.as_deref().ok_or_else(|| {
                "httpfs.ssl.enabled=true requires httpfs.ssl.key / --tls-key".to_string()
            })?;
            Some(Arc::new(load_tls_config(cert_path, key_path)?))
        } else {
            None
        };

        let bind_addr = format!("{}:{}", config.bind_host, config.bind_port);
        let listener = TcpListener::bind(&bind_addr)
            .map_err(|e| format!("failed to bind {bind_addr}: {e}"))?;
        let local_addr = listener
            .local_addr()
            .map_err(|e| format!("failed to get local_addr: {e}"))?;
        let _ = listener.set_nonblocking(true);

        Ok(Self {
            config: Arc::new(config),
            backend: Arc::new(backend),
            metrics: Arc::new(HttpFsMetrics::new()),
            tls_config,
            listener,
            local_addr,
            shutdown: Arc::new(AtomicBool::new(false)),
            active_conns: Arc::new(AtomicUsize::new(0)),
        })
    }

    pub fn shutdown_handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shutdown)
    }

    /// Run accept loop until `shutdown` is set.
    pub fn serve(&self) {
        let scheme = if self.tls_config.is_some() {
            "https"
        } else {
            "http"
        };
        tracing::info!(
            "hdfs-httpfs listening on {scheme}://{} (access_mode={:?})",
            self.local_addr,
            self.config.access_mode
        );
        while !self.shutdown.load(Ordering::Relaxed) {
            match self.listener.accept() {
                Ok((mut stream, peer_addr)) => {
                    let cur = self.active_conns.fetch_add(1, Ordering::Relaxed);
                    if cur >= MAX_CONCURRENT_CONNS {
                        self.active_conns.fetch_sub(1, Ordering::Relaxed);
                        let _ = stream.write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        );
                        continue;
                    }
                    let guard = ConnGuard(Arc::clone(&self.active_conns));
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(IO_TIMEOUT));
                    let _ = stream.set_write_timeout(Some(IO_TIMEOUT));
                    let _ = stream.set_nodelay(true);
                    let cfg = Arc::clone(&self.config);
                    let backend = Arc::clone(&self.backend);
                    let metrics = Arc::clone(&self.metrics);
                    let tls = self.tls_config.clone();
                    thread::spawn(move || {
                        let _guard = guard;
                        if let Some(tls_cfg) = tls {
                            match rustls::ServerConnection::new(tls_cfg) {
                                Ok(conn) => {
                                    let tls_stream = rustls::StreamOwned::new(conn, stream);
                                    handle_connection(
                                        tls_stream,
                                        peer_addr.ip(),
                                        true,
                                        &cfg,
                                        &backend,
                                        &metrics,
                                    );
                                }
                                Err(e) => {
                                    tracing::warn!("TLS setup error from {peer_addr}: {e}");
                                }
                            }
                        } else {
                            handle_connection(
                                stream,
                                peer_addr.ip(),
                                false,
                                &cfg,
                                &backend,
                                &metrics,
                            );
                        }
                    });
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(20));
                }
                Err(e) => {
                    if !self.shutdown.load(Ordering::Relaxed) {
                        tracing::warn!("accept error: {e}");
                        thread::sleep(Duration::from_millis(50));
                    }
                }
            }
        }
    }
}

fn load_tls_config(cert_path: &Path, key_path: &Path) -> Result<rustls::ServerConfig, String> {
    let cert_file =
        File::open(cert_path).map_err(|e| format!("open cert {}: {e}", cert_path.display()))?;
    let mut cert_reader = BufReader::new(cert_file);
    let certs: Vec<_> = rustls_pemfile::certs(&mut cert_reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("parse certs {}: {e}", cert_path.display()))?;
    if certs.is_empty() {
        return Err(format!("no certificates found in {}", cert_path.display()));
    }

    let key_file =
        File::open(key_path).map_err(|e| format!("open key {}: {e}", key_path.display()))?;
    let mut key_reader = BufReader::new(key_file);
    let key = rustls_pemfile::private_key(&mut key_reader)
        .map_err(|e| format!("parse key {}: {e}", key_path.display()))?
        .ok_or_else(|| format!("no private key found in {}", key_path.display()))?;

    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS protocol versions: {e}"))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| format!("TLS cert/key mismatch: {e}"))
}

struct ParsedHeaders {
    method: String,
    target: String,
    host: Option<String>,
    cookie: Option<String>,
    content_length: Option<usize>,
    chunked: bool,
    expect_continue: bool,
}

fn read_bounded_line<S: Read>(
    reader: &mut BufReader<S>,
    out: &mut String,
    limit: usize,
) -> Result<usize, String> {
    let mut limited = reader.take((limit + 1) as u64);
    let n = limited
        .read_line(out)
        .map_err(|e| format!("read header line: {e}"))?;
    if n > limit {
        return Err("request headers too large".to_string());
    }
    Ok(n)
}

fn validate_host_header(host: &str) -> Result<String, String> {
    let trimmed = host.trim();
    if trimmed.is_empty()
        || trimmed.len() > 255
        || trimmed
            .bytes()
            .any(|b| b <= 0x20 || b == 0x7f || b == b'/' || b == b'\\')
    {
        return Err("Invalid Host header".to_string());
    }
    Ok(trimmed.to_string())
}

fn read_headers<S: Read>(reader: &mut BufReader<S>) -> Result<Option<ParsedHeaders>, String> {
    let mut req_line = String::new();
    let n = read_bounded_line(reader, &mut req_line, MAX_HEADER_BYTES)?;
    if n == 0 {
        return Ok(None);
    }
    let req_line = req_line.trim_end_matches(&['\r', '\n'][..]);
    let mut parts = req_line.split_whitespace();
    let method = parts
        .next()
        .ok_or_else(|| "malformed request line".to_string())?
        .to_ascii_uppercase();
    let target = parts
        .next()
        .ok_or_else(|| "missing request target".to_string())?
        .to_string();

    let mut total = n;
    let mut host = None;
    let mut cookie = None;
    let mut content_length = None;
    let mut chunked = false;
    let mut expect_continue = false;

    loop {
        let mut line = String::new();
        let remaining = MAX_HEADER_BYTES.saturating_sub(total);
        if remaining == 0 {
            return Err("request headers too large".to_string());
        }
        let bytes = read_bounded_line(reader, &mut line, remaining)?;
        if bytes == 0 {
            break;
        }
        total += bytes;
        if total > MAX_HEADER_BYTES {
            return Err("request headers too large".to_string());
        }
        let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim();
            match key.as_str() {
                "host" => host = Some(validate_host_header(val)?),
                "cookie" => cookie = Some(val.to_string()),
                "content-length" => {
                    content_length = val.parse::<usize>().ok();
                }
                "transfer-encoding" => {
                    if val.to_ascii_lowercase().contains("chunked") {
                        chunked = true;
                    }
                }
                "expect" if val.to_ascii_lowercase().contains("100-continue") => {
                    expect_continue = true;
                }
                _ => {}
            }
        }
    }

    Ok(Some(ParsedHeaders {
        method,
        target,
        host,
        cookie,
        content_length,
        chunked,
        expect_continue,
    }))
}

fn read_body<S: Read + Write>(
    reader: &mut BufReader<S>,
    hdrs: &ParsedHeaders,
    max_bytes: usize,
) -> Result<Vec<u8>, String> {
    if hdrs.expect_continue {
        let _ = reader.get_mut().write_all(b"HTTP/1.1 100 Continue\r\n\r\n");
        let _ = reader.get_mut().flush();
    }
    if hdrs.chunked {
        let mut body = Vec::new();
        loop {
            let mut size_line = String::new();
            let n = reader
                .read_line(&mut size_line)
                .map_err(|e| format!("read chunk size: {e}"))?;
            if n == 0 {
                break;
            }
            let size_hex = size_line.trim().split(';').next().unwrap_or("").trim();
            let chunk_len = usize::from_str_radix(size_hex, 16)
                .map_err(|e| format!("invalid chunk size {size_hex:?}: {e}"))?;
            if chunk_len == 0 {
                // Consume trailing CRLF / trailers
                let mut trailer = String::new();
                while reader.read_line(&mut trailer).unwrap_or(0) > 0 {
                    if trailer.trim().is_empty() {
                        break;
                    }
                    trailer.clear();
                }
                break;
            }
            if body.len().saturating_add(chunk_len) > max_bytes {
                return Err(format!("upload exceeds limit of {max_bytes} bytes"));
            }
            let start = body.len();
            body.resize(start + chunk_len, 0);
            reader
                .read_exact(&mut body[start..])
                .map_err(|e| format!("read chunk data: {e}"))?;
            let mut crlf = [0u8; 2];
            reader
                .read_exact(&mut crlf)
                .map_err(|e| format!("read chunk CRLF: {e}"))?;
        }
        return Ok(body);
    }

    if let Some(len) = hdrs.content_length {
        if len > max_bytes {
            return Err(format!("upload exceeds limit of {max_bytes} bytes"));
        }
        let mut body = vec![0u8; len];
        if len > 0 {
            reader
                .read_exact(&mut body)
                .map_err(|e| format!("read request body: {e}"))?;
        }
        return Ok(body);
    }
    Ok(Vec::new())
}

struct HttpResponse {
    status: u16,
    content_type: &'static str,
    body: Vec<u8>,
    location: Option<String>,
    set_cookie: Option<String>,
    www_authenticate: Option<&'static str>,
    extra_headers: Vec<(&'static str, &'static str)>,
}

impl HttpResponse {
    fn json(status: u16, body: String) -> Self {
        Self {
            status,
            content_type: "application/json",
            body: body.into_bytes(),
            location: None,
            set_cookie: None,
            www_authenticate: None,
            extra_headers: Vec::new(),
        }
    }

    fn empty(status: u16) -> Self {
        Self {
            status,
            content_type: "application/json",
            body: Vec::new(),
            location: None,
            set_cookie: None,
            www_authenticate: None,
            extra_headers: Vec::new(),
        }
    }

    fn octet_stream(body: Vec<u8>) -> Self {
        Self {
            status: 200,
            content_type: "application/octet-stream",
            body,
            location: None,
            set_cookie: None,
            www_authenticate: None,
            extra_headers: Vec::new(),
        }
    }

    fn redirect(location: String) -> Self {
        Self {
            status: 307,
            content_type: "application/json",
            body: Vec::new(),
            location: Some(location),
            set_cookie: None,
            www_authenticate: None,
            extra_headers: Vec::new(),
        }
    }
}

fn status_reason(code: u16) -> &'static str {
    match code {
        200 => "OK",
        201 => "Created",
        307 => "Temporary Redirect",
        400 => "Bad Request",
        401 => "Authentication required",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        500 => "Internal Server Error",
        _ => "Error",
    }
}

fn write_response<S: Write>(stream: &mut S, resp: &HttpResponse, head_only: bool) {
    let reason = status_reason(resp.status);
    let mut hdr = format!(
        "HTTP/1.1 {} {reason}\r\nCache-Control: no-cache\r\nPragma: no-cache\r\nX-Content-Type-Options: nosniff\r\nX-XSS-Protection: 1; mode=block\r\n",
        resp.status
    );
    if let Some(ref www) = resp.www_authenticate {
        hdr.push_str(&format!("WWW-Authenticate: {www}\r\n"));
    }
    if let Some(ref cookie) = resp.set_cookie {
        hdr.push_str(&format!("Set-Cookie: {cookie}\r\n"));
    }
    if let Some(ref loc) = resp.location {
        hdr.push_str(&format!("Location: {loc}\r\n"));
    }
    for (k, v) in &resp.extra_headers {
        hdr.push_str(&format!("{k}: {v}\r\n"));
    }
    if !resp.body.is_empty() || resp.status == 200 || resp.status == 201 {
        hdr.push_str(&format!("Content-Type: {}\r\n", resp.content_type));
    }
    hdr.push_str(&format!(
        "Content-Length: {}\r\nConnection: close\r\n\r\n",
        resp.body.len()
    ));
    let _ = stream.write_all(hdr.as_bytes());
    if !head_only && !resp.body.is_empty() {
        let _ = stream.write_all(&resp.body);
    }
    let _ = stream.flush();
}

fn handle_connection<S: Read + Write>(
    stream: S,
    peer_ip: IpAddr,
    is_tls: bool,
    config: &HttpFsConfig,
    backend: &HttpFsBackend,
    metrics: &HttpFsMetrics,
) {
    let mut reader = BufReader::new(stream);
    let hdrs = match read_headers(&mut reader) {
        Ok(Some(h)) => h,
        Ok(None) => return,
        Err(msg) => {
            let resp = HttpResponse::json(
                400,
                remote_exception_json(
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    &msg,
                ),
            );
            write_response(reader.get_mut(), &resp, false);
            return;
        }
    };

    metrics.total_requests.fetch_add(1, Ordering::Relaxed);
    let head_only = hdrs.method == "HEAD";

    let (raw_path, query) = match hdrs.target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (hdrs.target.as_str(), ""),
    };

    // Public lightweight health/status endpoint.
    if raw_path == "/status" && (hdrs.method == "GET" || head_only) {
        let body = json!({
            "service": "hdfs-httpfs",
            "status": "ok",
            "port": config.bind_port,
            "accessMode": format!("{:?}", config.access_mode),
        })
        .to_string();
        write_response(reader.get_mut(), &HttpResponse::json(200, body), head_only);
        return;
    }

    // Authenticate & authorize (matching HttpFSAuthenticationFilter).
    let auth = match authenticate_and_authorize(config, query, hdrs.cookie.as_deref(), peer_ip) {
        Ok(a) => a,
        Err(AuthError::Unauthenticated) => {
            metrics.total_errors.fetch_add(1, Ordering::Relaxed);
            let mut resp = HttpResponse {
                status: 401,
                content_type: "text/html;charset=iso-8859-1",
                body: b"<html><head><title>Error 401 Authentication required</title></head><body><h2>HTTP ERROR 401 Authentication required</h2></body></html>".to_vec(),
                location: None,
                set_cookie: Some("hadoop.auth=; Path=/; HttpOnly".to_string()),
                www_authenticate: Some("PseudoAuth"),
                extra_headers: Vec::new(),
            };
            resp.extra_headers
                .push(("Cache-Control", "must-revalidate,no-cache,no-store"));
            write_response(reader.get_mut(), &resp, head_only);
            return;
        }
        Err(AuthError::UnauthorizedImpersonation { real_user, doas }) => {
            metrics.total_errors.fetch_add(1, Ordering::Relaxed);
            let body = remote_exception_json(
                "AuthorizationException",
                "org.apache.hadoop.security.authorize.AuthorizationException",
                &format!("User: {real_user} is not allowed to impersonate {doas}"),
            );
            write_response(reader.get_mut(), &HttpResponse::json(403, body), head_only);
            return;
        }
        Err(AuthError::BadRequest(msg)) => {
            metrics.total_errors.fetch_add(1, Ordering::Relaxed);
            let body = remote_exception_json(
                "IllegalArgumentException",
                "java.lang.IllegalArgumentException",
                &msg,
            );
            write_response(reader.get_mut(), &HttpResponse::json(400, body), head_only);
            return;
        }
    };

    if hdrs.method == "OPTIONS" {
        let mut resp = HttpResponse::empty(200);
        resp.set_cookie = auth.set_cookie;
        resp.extra_headers = vec![
            ("Access-Control-Allow-Origin", "*"),
            ("Access-Control-Allow-Headers", "Accept, Content-Type"),
            (
                "Access-Control-Allow-Methods",
                "GET, HEAD, PUT, POST, DELETE, OPTIONS",
            ),
            ("Access-Control-Max-Age", "1728000"),
        ];
        write_response(reader.get_mut(), &resp, false);
        return;
    }

    // /jmx endpoint (authenticated, matching Hadoop Jetty HttpServer2 + HttpFSAuthenticationFilter).
    if raw_path == "/jmx" && (hdrs.method == "GET" || head_only) {
        let qry = query_param_ci(query, "qry");
        let mut resp = HttpResponse::json(200, metrics.jmx_json(qry.as_deref()));
        resp.set_cookie = auth.set_cookie;
        write_response(reader.get_mut(), &resp, head_only);
        return;
    }

    if !raw_path.starts_with("/webhdfs/v1") {
        metrics.total_errors.fetch_add(1, Ordering::Relaxed);
        let mut resp = HttpResponse::json(
            404,
            remote_exception_json(
                "FileNotFoundException",
                "java.io.FileNotFoundException",
                &format!("Not found: {raw_path}"),
            ),
        );
        resp.set_cookie = auth.set_cookie;
        write_response(reader.get_mut(), &resp, head_only);
        return;
    }

    let fs_path = match normalize_webhdfs_path(raw_path) {
        Ok(p) => p,
        Err(msg) => {
            metrics.total_errors.fetch_add(1, Ordering::Relaxed);
            let mut resp = HttpResponse::json(
                400,
                remote_exception_json(
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    &msg,
                ),
            );
            resp.set_cookie = auth.set_cookie;
            write_response(reader.get_mut(), &resp, head_only);
            return;
        }
    };

    let scheme = if is_tls { "https" } else { "http" };
    let host_port = hdrs
        .host
        .clone()
        .unwrap_or_else(|| format!("{}:{}", config.bind_host, config.bind_port));

    let mut resp = match hdrs.method.as_str() {
        "GET" | "HEAD" => {
            metrics.ops_get.fetch_add(1, Ordering::Relaxed);
            dispatch_get(
                &fs_path,
                raw_path,
                query,
                scheme,
                &host_port,
                &auth.effective_user,
                backend,
                metrics,
            )
        }
        "PUT" => {
            metrics.ops_put.fetch_add(1, Ordering::Relaxed);
            if config.access_mode == AccessMode::ReadOnly {
                HttpResponse::empty(403)
            } else {
                dispatch_put(
                    &mut reader,
                    &hdrs,
                    &fs_path,
                    raw_path,
                    query,
                    scheme,
                    &host_port,
                    &auth.effective_user,
                    config,
                    backend,
                    metrics,
                )
            }
        }
        "POST" => {
            metrics.ops_post.fetch_add(1, Ordering::Relaxed);
            if config.access_mode == AccessMode::ReadOnly {
                HttpResponse::empty(403)
            } else {
                dispatch_post(
                    &mut reader,
                    &hdrs,
                    &fs_path,
                    raw_path,
                    query,
                    scheme,
                    &host_port,
                    &auth.effective_user,
                    config,
                    backend,
                    metrics,
                )
            }
        }
        "DELETE" => {
            metrics.ops_delete.fetch_add(1, Ordering::Relaxed);
            if config.access_mode == AccessMode::ReadOnly {
                HttpResponse::empty(403)
            } else {
                dispatch_delete(&fs_path, query, &auth.effective_user, backend)
            }
        }
        other => HttpResponse::json(
            405,
            remote_exception_json(
                "UnsupportedOperationException",
                "java.lang.UnsupportedOperationException",
                &format!("Unsupported HTTP method: {other}"),
            ),
        ),
    };

    if resp.status >= 400 {
        metrics.total_errors.fetch_add(1, Ordering::Relaxed);
    }
    resp.set_cookie = auth.set_cookie;
    write_response(reader.get_mut(), &resp, head_only);
}

fn parse_bool_param(query: &str, name: &str, default: bool) -> bool {
    match query_param_ci(query, name) {
        Some(v) if v.eq_ignore_ascii_case("true") => true,
        Some(v) if v.eq_ignore_ascii_case("false") => false,
        _ => default,
    }
}

fn parse_octal_perm(query: &str, name: &str) -> Result<Option<u32>, String> {
    let Some(raw) = query_param_ci(query, name).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let val = u32::from_str_radix(raw.trim(), 8)
        .map_err(|_| format!("Invalid octal permission for {name}: {raw}"))?;
    if val > 0o1777 {
        return Err(format!("Permission out of range for {name}: {raw}"));
    }
    Ok(Some(val))
}

fn build_upload_redirect_url(
    scheme: &str,
    host_port: &str,
    raw_path: &str,
    query: &str,
    op_name: &str,
) -> String {
    let mut kept = Vec::new();
    kept.push(format!("op={op_name}"));
    kept.push("data=true".to_string());
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let key = pair.split_once('=').map(|(k, _)| k).unwrap_or(pair);
        if key.eq_ignore_ascii_case("op")
            || key.eq_ignore_ascii_case("noredirect")
            || key.eq_ignore_ascii_case("data")
        {
            continue;
        }
        kept.push(pair.to_string());
    }
    format!("{scheme}://{host_port}{raw_path}?{}", kept.join("&"))
}

fn strip_noredirect_url(scheme: &str, host_port: &str, raw_path: &str, query: &str) -> String {
    let mut kept = Vec::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let key = pair.split_once('=').map(|(k, _)| k).unwrap_or(pair);
        if key.eq_ignore_ascii_case("noredirect") {
            continue;
        }
        kept.push(pair.to_string());
    }
    if kept.is_empty() {
        format!("{scheme}://{host_port}{raw_path}")
    } else {
        format!("{scheme}://{host_port}{raw_path}?{}", kept.join("&"))
    }
}

fn hdfs_err_resp(err: &HdfsError) -> HttpResponse {
    let (status, body) = map_hdfs_error(err);
    HttpResponse::json(status, body)
}

/// Hadoop 3.5.0 HttpFSServer defines no ENABLEECPOLICY or DISABLEECPOLICY operation.
fn ec_toggle_unsupported(method: &str) -> HttpResponse {
    if method == "DELETE" {
        HttpResponse::json(
            500,
            remote_exception_json(
                "NotAllowedException",
                "javax.ws.rs.NotAllowedException",
                "HTTP 405 Method Not Allowed",
            ),
        )
    } else {
        HttpResponse::json(
            500,
            remote_exception_json(
                "QueryParamException",
                "org.glassfish.jersey.server.ParamException$QueryParamException",
                "HTTP 404 Not Found",
            ),
        )
    }
}

/// Hadoop IPC rebuilds only some server exceptions as their original class;
/// HadoopIllegalArgumentException remains a generic RemoteException.
fn ec_err_resp(err: &HdfsError) -> HttpResponse {
    match err {
        HdfsError::Remote { class, message }
            if class == "org.apache.hadoop.HadoopIllegalArgumentException"
                || class == "java.io.IOException" =>
        {
            HttpResponse::json(
                500,
                remote_exception_json(
                    "RemoteException",
                    "org.apache.hadoop.ipc.RemoteException",
                    message,
                ),
            )
        }
        _ => hdfs_err_resp(err),
    }
}

fn ec_empty_ok() -> HttpResponse {
    let mut resp = HttpResponse::empty(200);
    resp.content_type = "text/plain;charset=utf-8";
    resp
}

fn bad_req(msg: &str) -> HttpResponse {
    HttpResponse::json(
        400,
        remote_exception_json(
            "IllegalArgumentException",
            "java.lang.IllegalArgumentException",
            msg,
        ),
    )
}

fn unsupported_op(msg: &str) -> HttpResponse {
    HttpResponse::json(
        400,
        remote_exception_json(
            "UnsupportedOperationException",
            "java.lang.UnsupportedOperationException",
            msg,
        ),
    )
}

fn invalid_http_op(method: &str, op: &str) -> HttpResponse {
    HttpResponse::json(
        500,
        remote_exception_json(
            "IOException",
            "java.io.IOException",
            &format!("Invalid HTTP {method} operation [{op}]"),
        ),
    )
}

#[allow(clippy::too_many_arguments)]
fn dispatch_get(
    fs_path: &str,
    raw_path: &str,
    query: &str,
    scheme: &str,
    host_port: &str,
    user: &str,
    backend: &HttpFsBackend,
    metrics: &HttpFsMetrics,
) -> HttpResponse {
    let Some(op_raw) = query_param_ci(query, "op").filter(|s| !s.is_empty()) else {
        return bad_req("Missing required query parameter [op]");
    };
    let op = op_raw.to_ascii_uppercase();

    match op.as_str() {
        "OPEN" => {
            if parse_bool_param(query, "noredirect", false) {
                let loc = strip_noredirect_url(scheme, host_port, raw_path, query);
                return HttpResponse::json(200, json!({ "Location": loc }).to_string());
            }
            let offset = match query_param_ci(query, "offset") {
                Some(v) if !v.is_empty() => match v.parse::<u64>() {
                    Ok(n) => n,
                    Err(_) => return bad_req(&format!("Invalid offset: {v}")),
                },
                _ => 0,
            };
            let length_opt = match query_param_ci(query, "length") {
                Some(v) if !v.is_empty() => match v.parse::<u64>() {
                    Ok(n) => Some(n),
                    Err(_) => return bad_req(&format!("Invalid length: {v}")),
                },
                _ => None,
            };
            match backend.with_session(user, |names, blocks| {
                let st = get_file_info(names, fs_path)?;
                if st.file_type
                    == hdfs_proto::vendor::hadoop::hdfs::hdfs_file_status_proto::FileType::IsDir
                        as i32
                {
                    return Err(HdfsError::Remote {
                        class: "java.io.IOException".into(),
                        message: format!("Path is not a file: {fs_path}"),
                    });
                }
                let remaining = st.length.saturating_sub(offset);
                let to_read = length_opt.map(|l| l.min(remaining)).unwrap_or(remaining);
                if to_read == 0 {
                    return Ok(Vec::new());
                }
                hdfs_client::read_range(names, blocks, fs_path, offset, to_read)
            }) {
                Ok(bytes) => {
                    metrics
                        .bytes_read
                        .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                    HttpResponse::octet_stream(bytes)
                }
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETFILESTATUS" => {
            match backend.with_session(user, |names, _| get_file_info(names, fs_path)) {
                Ok(st) => HttpResponse::json(200, file_status_json(&st)),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETFILELINKSTATUS" => {
            match backend.with_session(user, |names, _| get_file_link_info(names, fs_path)) {
                Ok(st) => HttpResponse::json(200, file_status_json(&st)),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "LISTSTATUS" => {
            let filter = query_param_ci(query, "filter").filter(|s| !s.is_empty());
            match backend.with_session(user, |names, _| list_status_raw(names, fs_path)) {
                Ok((mut items, is_file)) => {
                    if let Some(ref f) = filter {
                        items.retain(|st| {
                            let name = String::from_utf8_lossy(&st.path);
                            name.contains(f.as_str())
                        });
                    }
                    HttpResponse::json(200, file_statuses_json(&items, is_file))
                }
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "LISTSTATUS_BATCH" => {
            let start_after = query_param_ci(query, "startAfter").unwrap_or_default();
            match backend.with_session(user, |names, _| {
                list_status_batch_raw(names, fs_path, start_after.as_bytes())
            }) {
                Ok((items, remaining, is_file)) => {
                    HttpResponse::json(200, directory_listing_json(&items, remaining, is_file))
                }
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETHOMEDIRECTORY" => {
            if fs_path != "/" {
                return unsupported_op(&format!(
                    "Operation [GETHOMEDIRECTORY], invalid path [{fs_path}], must be '/'"
                ));
            }
            HttpResponse::json(200, json!({ "Path": format!("/user/{user}") }).to_string())
        }
        "INSTRUMENTATION" => {
            if fs_path != "/" {
                return unsupported_op(&format!(
                    "Operation [INSTRUMENTATION], invalid path [{fs_path}], must be '/'"
                ));
            }
            HttpResponse::json(200, metrics.instrumentation_json())
        }
        "GETCONTENTSUMMARY" => {
            match backend.with_session(user, |names, _| {
                hdfs_client::content_summary(names, fs_path)
            }) {
                Ok(cs) => HttpResponse::json(200, content_summary_json(&cs)),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETQUOTAUSAGE" => {
            match backend.with_session(user, |names, _| hdfs_client::quota_usage(names, fs_path)) {
                Ok(q) => HttpResponse::json(200, quota_usage_json(&q)),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETSTATUS" => {
            if fs_path != "/" {
                return unsupported_op(&format!(
                    "Operation [GETSTATUS], invalid path [{fs_path}], must be '/'"
                ));
            }
            match backend.with_session(user, |names, _| hdfs_client::fs_stats(names)) {
                Ok(s) => HttpResponse::json(200, fs_status_json(&s)),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETFILECHECKSUM" => {
            if parse_bool_param(query, "noredirect", false) {
                let loc = strip_noredirect_url(scheme, host_port, raw_path, query);
                return HttpResponse::json(200, json!({ "Location": loc }).to_string());
            }
            match backend.with_session(user, |names, blocks| {
                hadoop_file_checksum(names, blocks, fs_path, backend.checksum_mode)
            }) {
                Ok(c) => HttpResponse::json(200, file_checksum_json(&c)),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETFILEBLOCKLOCATIONS" | "GET_BLOCK_LOCATIONS" => {
            let offset = match query_param_ci(query, "offset").filter(|s| !s.is_empty()) {
                Some(v) => match v.parse::<u64>() {
                    Ok(n) => n,
                    Err(_) => return bad_req(&format!("Invalid offset: {v}")),
                },
                None => 0,
            };
            let length = match query_param_ci(query, "length").filter(|s| !s.is_empty()) {
                Some(v) => match v.parse::<u64>() {
                    Ok(n) => n,
                    Err(_) => return bad_req(&format!("Invalid length: {v}")),
                },
                None => i64::MAX as u64,
            };
            match backend.with_session(user, |names, _| {
                get_block_locations_raw(names, fs_path, offset, length)
            }) {
                Ok(lbs) => {
                    let body = if op == "GETFILEBLOCKLOCATIONS" {
                        block_locations_json(&lbs)
                    } else {
                        located_blocks_json(&lbs)
                    };
                    HttpResponse::json(200, body)
                }
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETACLSTATUS" => {
            match backend.with_session(user, |names, _| hdfs_client::get_acl_status(names, fs_path))
            {
                Ok(st) => HttpResponse::json(200, acl_status_json(&st)),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETXATTRS" => {
            let encoding = query_param_ci(query, "encoding").unwrap_or_else(|| "TEXT".to_string());
            let raw_names = query_params_all_ci(query, "xattr.name");
            let mut protos = Vec::new();
            for n in &raw_names {
                match parse_xattr_name(n) {
                    Ok(p) => protos.push(p),
                    Err(e) => return bad_req(&e),
                }
            }
            match backend.with_session(user, |names, _| {
                hdfs_client::get_xattrs(names, fs_path, protos)
            }) {
                Ok(attrs) => HttpResponse::json(200, xattrs_json(&attrs, &encoding)),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "LISTXATTRS" => {
            match backend.with_session(user, |names, _| hdfs_client::list_xattrs(names, fs_path)) {
                Ok(attrs) => HttpResponse::json(200, list_xattrs_json(&attrs)),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETTRASHROOT" => {
            match backend.with_session(user, |names, _| get_trash_root(names, fs_path)) {
                Ok(p) => HttpResponse::json(200, json!({ "Path": p }).to_string()),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETTRASHROOTS" => {
            let all_users = parse_bool_param(query, "allusers", false);
            match backend.with_session(user, |names, _| {
                let mut roots = Vec::new();
                if !all_users {
                    let home_trash = format!("/user/{user}/.Trash");
                    if let Ok(st) = get_file_info(names, &home_trash) {
                        roots.push(st);
                    }
                } else if let Ok((users, false)) = list_status_raw(names, "/user") {
                    for u in users {
                        let uname = String::from_utf8_lossy(&u.path);
                        let t = format!("/user/{uname}/.Trash");
                        if let Ok(st) = get_file_info(names, &t) {
                            roots.push(st);
                        }
                    }
                }
                Ok(roots)
            }) {
                Ok(roots) => {
                    let arr: Vec<_> = roots
                        .iter()
                        .map(|st| crate::json::file_status_value(st, None))
                        .collect();
                    HttpResponse::json(200, json!({ "Paths": arr }).to_string())
                }
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETALLSTORAGEPOLICY" => {
            match backend.with_session(user, |names, _| hdfs_client::get_storage_policies(names)) {
                Ok(policies) => HttpResponse::json(200, storage_policies_json(&policies)),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETSTORAGEPOLICY" => {
            match backend.with_session(user, |names, _| {
                hdfs_client::get_storage_policy(names, fs_path)
            }) {
                Ok(policy) => HttpResponse::json(200, storage_policy_json(&policy)),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETSNAPSHOTDIFF" => {
            let old_snap = query_param_ci(query, "oldsnapshotname").unwrap_or_default();
            let snap = query_param_ci(query, "snapshotname").unwrap_or_default();
            match backend.with_session(user, |names, _| {
                hdfs_client::get_snapshot_diff_report(names, fs_path, &old_snap, &snap)
            }) {
                Ok(report) => HttpResponse::json(200, snapshot_diff_report_json(&report)),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETSNAPSHOTDIFFLISTING" => {
            let old_snap = query_param_ci(query, "oldsnapshotname").unwrap_or_default();
            let snap = query_param_ci(query, "snapshotname").unwrap_or_default();
            let start_path = query_param_ci(query, "snapshotdiffstartpath").unwrap_or_default();
            let idx = query_param_ci(query, "snapshotdiffindex")
                .and_then(|v| v.parse::<i32>().ok())
                .unwrap_or(-1);
            let cursor = if start_path.is_empty() && idx < 0 {
                None
            } else {
                Some(SnapshotDiffReportCursorProto {
                    start_path: start_path.into_bytes(),
                    index: idx,
                })
            };
            match backend.with_session(user, |names, _| {
                hdfs_client::get_snapshot_diff_report_listing(
                    names, fs_path, &old_snap, &snap, cursor,
                )
            }) {
                Ok(listing) => HttpResponse::json(200, snapshot_diff_listing_json(&listing)),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETSNAPSHOTTABLEDIRECTORYLIST" => {
            match backend.with_session(user, |names, _| {
                hdfs_client::get_snapshottable_dir_listing(names)
            }) {
                Ok(listing) => HttpResponse::json(200, snapshottable_dir_listing_json(&listing)),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETSNAPSHOTLIST" => {
            match backend.with_session(user, |names, _| {
                hdfs_client::get_snapshot_listing(names, fs_path)
            }) {
                Ok(listing) => HttpResponse::json(200, snapshot_listing_json(&listing)),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETSERVERDEFAULTS" => {
            match backend.with_session(user, |names, _| get_server_defaults(names)) {
                Ok(d) => HttpResponse::json(200, server_defaults_json(&d)),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "CHECKACCESS" => {
            let Some(action_raw) = query_param_ci(query, "fsaction").filter(|s| !s.is_empty())
            else {
                return bad_req("Missing required query parameter [fsaction]");
            };
            let mode = match parse_fs_action(&action_raw) {
                Ok(m) => m,
                Err(e) => return bad_req(&e),
            };
            match backend.with_session(user, |names, _| {
                hdfs_client::check_access(names, fs_path, mode)
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "GETECPOLICY" => {
            match backend.with_session(user, |names, _| hdfs_client::get_ec_policy(names, fs_path))
            {
                Ok(policy) => {
                    let body = policy
                        .filter(|p| p.id != 0)
                        .map(|p| hdfs_proto::ec_json::policy(&p))
                        .unwrap_or(serde_json::Value::Null);
                    HttpResponse::json(200, body.to_string())
                }
                Err(e) => ec_err_resp(&e),
            }
        }
        "GETECPOLICIES" => {
            match backend.with_session(user, |names, _| hdfs_client::get_ec_policies(names)) {
                Ok(list) => {
                    HttpResponse::json(200, hdfs_proto::ec_json::policies(&list).to_string())
                }
                Err(e) => ec_err_resp(&e),
            }
        }
        "GETECCODECS" => {
            match backend.with_session(user, |names, _| hdfs_client::get_ec_codecs(names)) {
                Ok(list) => HttpResponse::json(200, hdfs_proto::ec_json::codecs(&list).to_string()),
                Err(e) => ec_err_resp(&e),
            }
        }
        "ENABLEECPOLICY" | "DISABLEECPOLICY" => ec_toggle_unsupported("GET"),
        "CREATE"
        | "MKDIRS"
        | "RENAME"
        | "SETOWNER"
        | "SETPERMISSION"
        | "SETREPLICATION"
        | "SETTIMES"
        | "SETACL"
        | "REMOVEACL"
        | "MODIFYACLENTRIES"
        | "REMOVEACLENTRIES"
        | "REMOVEDEFAULTACL"
        | "SETXATTR"
        | "REMOVEXATTR"
        | "ALLOWSNAPSHOT"
        | "DISALLOWSNAPSHOT"
        | "CREATESNAPSHOT"
        | "RENAMESNAPSHOT"
        | "SETSTORAGEPOLICY"
        | "SATISFYSTORAGEPOLICY"
        | "SETECPOLICY"
        | "APPEND"
        | "CONCAT"
        | "TRUNCATE"
        | "UNSETSTORAGEPOLICY"
        | "UNSETECPOLICY"
        | "DELETE"
        | "DELETESNAPSHOT" => invalid_http_op("GET", &op),
        _ => bad_req(&format!("Unknown operation [{op_raw}]")),
    }
}

#[allow(clippy::too_many_arguments)]
fn dispatch_put<S: Read + Write>(
    reader: &mut BufReader<S>,
    hdrs: &ParsedHeaders,
    fs_path: &str,
    raw_path: &str,
    query: &str,
    scheme: &str,
    host_port: &str,
    user: &str,
    config: &HttpFsConfig,
    backend: &HttpFsBackend,
    metrics: &HttpFsMetrics,
) -> HttpResponse {
    let Some(op_raw) = query_param_ci(query, "op").filter(|s| !s.is_empty()) else {
        return bad_req("Missing required query parameter [op]");
    };
    let op = op_raw.to_ascii_uppercase();

    match op.as_str() {
        "CREATE" => {
            let no_redirect = parse_bool_param(query, "noredirect", false);
            let has_data = parse_bool_param(query, "data", false);
            let redirect_url =
                build_upload_redirect_url(scheme, host_port, raw_path, query, "CREATE");
            if no_redirect {
                return HttpResponse::json(200, json!({ "Location": redirect_url }).to_string());
            }
            if !has_data {
                return HttpResponse::redirect(redirect_url);
            }
            let body = match read_body(reader, hdrs, config.max_upload_bytes) {
                Ok(b) => b,
                Err(e) => return bad_req(&e),
            };
            let overwrite = parse_bool_param(query, "overwrite", true);
            let block_size = match query_param_ci(query, "blocksize").filter(|s| !s.is_empty()) {
                Some(v) => match v.parse::<u64>() {
                    Ok(n) if n > 0 => Some(n),
                    _ => return bad_req(&format!("Invalid blocksize: {v}")),
                },
                None => None,
            };
            let replication = match query_param_ci(query, "replication").filter(|s| !s.is_empty()) {
                Some(v) => match v.parse::<u32>() {
                    Ok(n) if n > 0 => Some(n),
                    _ => return bad_req(&format!("Invalid replication: {v}")),
                },
                None => None,
            };
            let permission = match parse_octal_perm(query, "permission") {
                Ok(Some(p)) => p,
                Ok(None) => 0o755,
                Err(e) => return bad_req(&e),
            };
            let unmasked_permission = match parse_octal_perm(query, "unmaskedpermission") {
                Ok(p) => p,
                Err(e) => return bad_req(&e),
            };
            let opts = CreateOptions {
                overwrite,
                block_size,
                replication,
                permission,
                unmasked_permission,
            };
            match backend.with_session(user, |names, blocks| {
                create_file_with_opts(names, blocks, fs_path, &body, &opts)
            }) {
                Ok(()) => {
                    metrics
                        .bytes_written
                        .fetch_add(body.len() as u64, Ordering::Relaxed);
                    let loc = format!("{scheme}://{host_port}{raw_path}");
                    let mut resp = HttpResponse::json(201, json!({ "Location": loc }).to_string());
                    resp.location = Some(loc);
                    resp
                }
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "MKDIRS" => {
            let permission = match parse_octal_perm(query, "permission") {
                Ok(Some(p)) => p,
                Ok(None) => 0o755,
                Err(e) => return bad_req(&e),
            };
            let unmasked = match parse_octal_perm(query, "unmaskedpermission") {
                Ok(p) => p,
                Err(e) => return bad_req(&e),
            };
            match backend.with_session(user, |names, _| {
                mkdirs_with_perm(names, fs_path, permission, unmasked)
            }) {
                Ok(ok) => HttpResponse::json(200, json!({ "boolean": ok }).to_string()),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "RENAME" => {
            let Some(dst) = query_param_ci(query, "destination").filter(|s| !s.is_empty()) else {
                return bad_req("Missing required query parameter [destination]");
            };
            let dst_norm = match normalize_decoded_path(&dst) {
                Ok(p) => p,
                Err(e) => return bad_req(&e),
            };
            match backend.with_session(user, |names, _| {
                match hdfs_client::rename(names, fs_path, &dst_norm, false) {
                    Ok(()) => Ok(true),
                    Err(HdfsError::NotFound(_)) | Err(HdfsError::AlreadyExists(_)) => Ok(false),
                    Err(e) => Err(e),
                }
            }) {
                Ok(ok) => HttpResponse::json(200, json!({ "boolean": ok }).to_string()),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "SETOWNER" => {
            let owner = query_param_ci(query, "owner").filter(|s| !s.is_empty());
            let group = query_param_ci(query, "group").filter(|s| !s.is_empty());
            match backend.with_session(user, |names, _| {
                hdfs_client::set_owner(names, fs_path, owner.as_deref(), group.as_deref())
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "SETPERMISSION" => {
            let perm = match parse_octal_perm(query, "permission") {
                Ok(Some(p)) => p,
                Ok(None) => 0o755,
                Err(e) => return bad_req(&e),
            };
            match backend.with_session(user, |names, _| {
                hdfs_client::set_permission(names, fs_path, perm)
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "SETREPLICATION" => {
            let rep = match query_param_ci(query, "replication").and_then(|v| v.parse::<u16>().ok())
            {
                Some(r) if r > 0 => r,
                _ => return bad_req("Missing or invalid query parameter [replication]"),
            };
            match backend.with_session(user, |names, _| {
                hdfs_client::set_replication(names, fs_path, rep, false)
            }) {
                Ok(ok) => HttpResponse::json(200, json!({ "boolean": ok }).to_string()),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "SETTIMES" => {
            let mtime = query_param_ci(query, "modificationtime")
                .and_then(|v| v.parse::<i64>().ok())
                .unwrap_or(-1);
            let atime = query_param_ci(query, "accesstime")
                .and_then(|v| v.parse::<i64>().ok())
                .unwrap_or(-1);
            match backend.with_session(user, |names, _| {
                hdfs_client::set_times(names, fs_path, mtime, atime)
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "SETACL" => {
            let spec = query_param_ci(query, "aclspec").unwrap_or_default();
            let entries = match parse_acl_spec(&spec, true) {
                Ok(e) => e,
                Err(e) => return bad_req(&e),
            };
            match backend.with_session(user, |names, _| {
                hdfs_client::set_acl(names, fs_path, entries)
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "MODIFYACLENTRIES" => {
            let spec = query_param_ci(query, "aclspec").unwrap_or_default();
            let entries = match parse_acl_spec(&spec, true) {
                Ok(e) => e,
                Err(e) => return bad_req(&e),
            };
            match backend.with_session(user, |names, _| {
                hdfs_client::modify_acl_entries(names, fs_path, entries)
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "REMOVEACLENTRIES" => {
            let spec = query_param_ci(query, "aclspec").unwrap_or_default();
            let entries = match parse_acl_spec(&spec, false) {
                Ok(e) => e,
                Err(e) => return bad_req(&e),
            };
            match backend.with_session(user, |names, _| {
                hdfs_client::remove_acl_entries(names, fs_path, entries)
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "REMOVEDEFAULTACL" => {
            match backend.with_session(user, |names, _| {
                hdfs_client::remove_default_acl(names, fs_path)
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "REMOVEACL" => {
            match backend.with_session(user, |names, _| hdfs_client::remove_acl(names, fs_path)) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "SETXATTR" => {
            let Some(name_raw) = query_param_ci(query, "xattr.name").filter(|s| !s.is_empty())
            else {
                return bad_req("Missing required query parameter [xattr.name]");
            };
            let mut xattr = match parse_xattr_name(&name_raw) {
                Ok(x) => x,
                Err(e) => return bad_req(&e),
            };
            if let Some(val_raw) = query_param_ci(query, "xattr.value") {
                match decode_xattr_value(&val_raw) {
                    Ok(v) => xattr.value = Some(v),
                    Err(e) => return bad_req(&e),
                }
            }
            let flag_raw = query_param_ci(query, "flag").unwrap_or_else(|| "CREATE,REPLACE".into());
            let mut flag = 0u32;
            for part in flag_raw.split(',') {
                match part.trim().to_ascii_uppercase().as_str() {
                    "CREATE" => flag |= 1,
                    "REPLACE" => flag |= 2,
                    "" => {}
                    other => return bad_req(&format!("Invalid xattr flag: {other}")),
                }
            }
            if flag == 0 {
                flag = 3;
            }
            match backend.with_session(user, |names, _| {
                hdfs_client::set_xattr(names, fs_path, xattr, flag)
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "REMOVEXATTR" => {
            let Some(name_raw) = query_param_ci(query, "xattr.name").filter(|s| !s.is_empty())
            else {
                return bad_req("Missing required query parameter [xattr.name]");
            };
            let xattr = match parse_xattr_name(&name_raw) {
                Ok(x) => x,
                Err(e) => return bad_req(&e),
            };
            match backend.with_session(user, |names, _| {
                hdfs_client::remove_xattr(names, fs_path, xattr)
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "ALLOWSNAPSHOT" => {
            match backend.with_session(user, |names, _| hdfs_client::allow_snapshot(names, fs_path))
            {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "DISALLOWSNAPSHOT" => {
            match backend.with_session(user, |names, _| {
                hdfs_client::disallow_snapshot(names, fs_path)
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "CREATESNAPSHOT" => {
            let snap_name = query_param_ci(query, "snapshotname").filter(|s| !s.is_empty());
            match backend.with_session(user, |names, _| {
                hdfs_client::create_snapshot(names, fs_path, snap_name.as_deref())
            }) {
                Ok(path) => HttpResponse::json(200, json!({ "Path": path }).to_string()),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "RENAMESNAPSHOT" => {
            let Some(old_name) = query_param_ci(query, "oldsnapshotname").filter(|s| !s.is_empty())
            else {
                return bad_req("Missing required query parameter [oldsnapshotname]");
            };
            let Some(new_name) = query_param_ci(query, "snapshotname").filter(|s| !s.is_empty())
            else {
                return bad_req("Missing required query parameter [snapshotname]");
            };
            match backend.with_session(user, |names, _| {
                hdfs_client::rename_snapshot(names, fs_path, &old_name, &new_name)
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "SETSTORAGEPOLICY" => {
            let Some(policy) = query_param_ci(query, "storagepolicy")
                .or_else(|| query_param_ci(query, "policyname"))
                .filter(|s| !s.is_empty())
            else {
                return bad_req("Missing required query parameter [storagepolicy]");
            };
            match backend.with_session(user, |names, _| {
                hdfs_client::set_storage_policy(names, fs_path, &policy)
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "SATISFYSTORAGEPOLICY" => {
            match backend.with_session(user, |names, _| {
                hdfs_client::satisfy_storage_policy(names, fs_path)
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "SETECPOLICY" => {
            // Hadoop HttpFS passes an absent or empty policy through as null,
            // which selects the NameNode's default policy.
            let policy = query_param_ci(query, "ecpolicy").filter(|p| !p.is_empty());
            match backend.with_session(user, |names, _| {
                hdfs_client::set_ec_policy(names, fs_path, policy.as_deref())
            }) {
                Ok(()) => ec_empty_ok(),
                Err(e) => ec_err_resp(&e),
            }
        }
        "ENABLEECPOLICY" | "DISABLEECPOLICY" => ec_toggle_unsupported("PUT"),
        "OPEN"
        | "GETFILESTATUS"
        | "LISTSTATUS"
        | "LISTSTATUS_BATCH"
        | "GETHOMEDIRECTORY"
        | "INSTRUMENTATION"
        | "GETCONTENTSUMMARY"
        | "GETQUOTAUSAGE"
        | "GETFILECHECKSUM"
        | "GETFILEBLOCKLOCATIONS"
        | "GET_BLOCK_LOCATIONS"
        | "GETACLSTATUS"
        | "GETXATTRS"
        | "LISTXATTRS"
        | "GETTRASHROOT"
        | "GETTRASHROOTS"
        | "GETALLSTORAGEPOLICY"
        | "GETSTORAGEPOLICY"
        | "GETSNAPSHOTDIFF"
        | "GETSNAPSHOTDIFFLISTING"
        | "GETSNAPSHOTTABLEDIRECTORYLIST"
        | "GETSNAPSHOTLIST"
        | "GETSERVERDEFAULTS"
        | "CHECKACCESS"
        | "GETFILELINKSTATUS"
        | "GETSTATUS"
        | "GETECPOLICY"
        | "GETECPOLICIES"
        | "GETECCODECS"
        | "APPEND"
        | "CONCAT"
        | "TRUNCATE"
        | "UNSETSTORAGEPOLICY"
        | "UNSETECPOLICY"
        | "DELETE"
        | "DELETESNAPSHOT" => invalid_http_op("PUT", &op),
        _ => bad_req(&format!("Unknown operation [{op_raw}]")),
    }
}

#[allow(clippy::too_many_arguments)]
fn dispatch_post<S: Read + Write>(
    reader: &mut BufReader<S>,
    hdrs: &ParsedHeaders,
    fs_path: &str,
    raw_path: &str,
    query: &str,
    scheme: &str,
    host_port: &str,
    user: &str,
    config: &HttpFsConfig,
    backend: &HttpFsBackend,
    metrics: &HttpFsMetrics,
) -> HttpResponse {
    let Some(op_raw) = query_param_ci(query, "op").filter(|s| !s.is_empty()) else {
        return bad_req("Missing required query parameter [op]");
    };
    let op = op_raw.to_ascii_uppercase();

    match op.as_str() {
        "APPEND" => {
            let no_redirect = parse_bool_param(query, "noredirect", false);
            let has_data = parse_bool_param(query, "data", false);
            let redirect_url =
                build_upload_redirect_url(scheme, host_port, raw_path, query, "APPEND");
            if no_redirect {
                return HttpResponse::json(200, json!({ "Location": redirect_url }).to_string());
            }
            if !has_data {
                return HttpResponse::redirect(redirect_url);
            }
            let body = match read_body(reader, hdrs, config.max_upload_bytes) {
                Ok(b) => b,
                Err(e) => return bad_req(&e),
            };
            match backend.with_session(user, |names, blocks| {
                hdfs_client::append_bytes(names, blocks, fs_path, &body, false)
            }) {
                Ok(()) => {
                    metrics
                        .bytes_written
                        .fetch_add(body.len() as u64, Ordering::Relaxed);
                    HttpResponse::empty(200)
                }
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "CONCAT" => {
            let Some(sources_raw) = query_param_ci(query, "sources").filter(|s| !s.is_empty())
            else {
                return bad_req("Missing required query parameter [sources]");
            };
            let mut sources = Vec::new();
            for s in sources_raw.split(',') {
                let norm = match normalize_decoded_path(s.trim()) {
                    Ok(p) => p,
                    Err(e) => return bad_req(&e),
                };
                sources.push(norm);
            }
            match backend.with_session(user, |names, _| {
                hdfs_client::concat_files(names, fs_path, &sources)
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "TRUNCATE" => {
            let Some(new_len) =
                query_param_ci(query, "newlength").and_then(|v| v.parse::<u64>().ok())
            else {
                return bad_req("Missing or invalid query parameter [newlength]");
            };
            match backend.with_session(user, |names, _| {
                hdfs_client::truncate_file(names, fs_path, new_len)
            }) {
                Ok(ready) => HttpResponse::json(200, json!({ "boolean": ready }).to_string()),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "UNSETSTORAGEPOLICY" => {
            match backend.with_session(user, |names, _| {
                hdfs_client::unset_storage_policy(names, fs_path)
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "UNSETECPOLICY" => {
            match backend.with_session(user, |names, _| {
                hdfs_client::unset_ec_policy(names, fs_path)
            }) {
                Ok(()) => ec_empty_ok(),
                Err(e) => ec_err_resp(&e),
            }
        }
        "ENABLEECPOLICY" | "DISABLEECPOLICY" => ec_toggle_unsupported("POST"),
        "OPEN"
        | "GETFILESTATUS"
        | "LISTSTATUS"
        | "LISTSTATUS_BATCH"
        | "GETHOMEDIRECTORY"
        | "INSTRUMENTATION"
        | "GETCONTENTSUMMARY"
        | "GETQUOTAUSAGE"
        | "GETFILECHECKSUM"
        | "GETFILEBLOCKLOCATIONS"
        | "GET_BLOCK_LOCATIONS"
        | "GETACLSTATUS"
        | "GETXATTRS"
        | "LISTXATTRS"
        | "GETTRASHROOT"
        | "GETTRASHROOTS"
        | "GETALLSTORAGEPOLICY"
        | "GETSTORAGEPOLICY"
        | "GETSNAPSHOTDIFF"
        | "GETSNAPSHOTDIFFLISTING"
        | "GETSNAPSHOTTABLEDIRECTORYLIST"
        | "GETSNAPSHOTLIST"
        | "GETSERVERDEFAULTS"
        | "CHECKACCESS"
        | "GETFILELINKSTATUS"
        | "GETSTATUS"
        | "GETECPOLICY"
        | "GETECPOLICIES"
        | "GETECCODECS"
        | "CREATE"
        | "MKDIRS"
        | "RENAME"
        | "SETOWNER"
        | "SETPERMISSION"
        | "SETREPLICATION"
        | "SETTIMES"
        | "SETACL"
        | "REMOVEACL"
        | "MODIFYACLENTRIES"
        | "REMOVEACLENTRIES"
        | "REMOVEDEFAULTACL"
        | "SETXATTR"
        | "REMOVEXATTR"
        | "ALLOWSNAPSHOT"
        | "DISALLOWSNAPSHOT"
        | "CREATESNAPSHOT"
        | "RENAMESNAPSHOT"
        | "SETSTORAGEPOLICY"
        | "SATISFYSTORAGEPOLICY"
        | "SETECPOLICY"
        | "DELETE"
        | "DELETESNAPSHOT" => invalid_http_op("POST", &op),
        _ => bad_req(&format!("Unknown operation [{op_raw}]")),
    }
}

fn dispatch_delete(
    fs_path: &str,
    query: &str,
    user: &str,
    backend: &HttpFsBackend,
) -> HttpResponse {
    let Some(op_raw) = query_param_ci(query, "op").filter(|s| !s.is_empty()) else {
        return bad_req("Missing required query parameter [op]");
    };
    let op = op_raw.to_ascii_uppercase();

    match op.as_str() {
        "DELETE" => {
            let recursive = parse_bool_param(query, "recursive", false);
            match backend.with_session(user, |names, _| delete_raw(names, fs_path, recursive)) {
                Ok(ok) => HttpResponse::json(200, json!({ "boolean": ok }).to_string()),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "ENABLEECPOLICY" | "DISABLEECPOLICY" => ec_toggle_unsupported("DELETE"),
        "DELETESNAPSHOT" => {
            let Some(snap_name) = query_param_ci(query, "snapshotname").filter(|s| !s.is_empty())
            else {
                return bad_req("Missing required query parameter [snapshotname]");
            };
            match backend.with_session(user, |names, _| {
                hdfs_client::delete_snapshot(names, fs_path, &snap_name)
            }) {
                Ok(()) => HttpResponse::empty(200),
                Err(e) => hdfs_err_resp(&e),
            }
        }
        "OPEN"
        | "GETFILESTATUS"
        | "LISTSTATUS"
        | "LISTSTATUS_BATCH"
        | "GETHOMEDIRECTORY"
        | "INSTRUMENTATION"
        | "GETCONTENTSUMMARY"
        | "GETQUOTAUSAGE"
        | "GETFILECHECKSUM"
        | "GETFILEBLOCKLOCATIONS"
        | "GET_BLOCK_LOCATIONS"
        | "GETACLSTATUS"
        | "GETXATTRS"
        | "LISTXATTRS"
        | "GETTRASHROOT"
        | "GETTRASHROOTS"
        | "GETALLSTORAGEPOLICY"
        | "GETSTORAGEPOLICY"
        | "GETSNAPSHOTDIFF"
        | "GETSNAPSHOTDIFFLISTING"
        | "GETSNAPSHOTTABLEDIRECTORYLIST"
        | "GETSNAPSHOTLIST"
        | "GETSERVERDEFAULTS"
        | "CHECKACCESS"
        | "GETFILELINKSTATUS"
        | "GETSTATUS"
        | "GETECPOLICY"
        | "GETECPOLICIES"
        | "GETECCODECS"
        | "CREATE"
        | "MKDIRS"
        | "RENAME"
        | "SETOWNER"
        | "SETPERMISSION"
        | "SETREPLICATION"
        | "SETTIMES"
        | "SETACL"
        | "REMOVEACL"
        | "MODIFYACLENTRIES"
        | "REMOVEACLENTRIES"
        | "REMOVEDEFAULTACL"
        | "SETXATTR"
        | "REMOVEXATTR"
        | "ALLOWSNAPSHOT"
        | "DISALLOWSNAPSHOT"
        | "CREATESNAPSHOT"
        | "RENAMESNAPSHOT"
        | "SETSTORAGEPOLICY"
        | "SATISFYSTORAGEPOLICY"
        | "SETECPOLICY"
        | "APPEND"
        | "CONCAT"
        | "TRUNCATE"
        | "UNSETSTORAGEPOLICY"
        | "UNSETECPOLICY" => invalid_http_op("DELETE", &op),
        _ => bad_req(&format!("Unknown operation [{op_raw}]")),
    }
}
