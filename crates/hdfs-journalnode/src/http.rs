//! Journal HTTP.
//!
//! A Java NameNode streams a segment with `GET /getJournal`. Recovery copies
//! that same URL. The response body is the edit file, header included.

use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use hdfs_proto::HdfsError;
use tracing::debug;

use crate::segment;
use crate::service::Node;
use crate::storage::io_err;

const MAX_SEGMENT_BYTES: u64 = 1024 * 1024 * 1024;

pub(crate) fn serve(listener: TcpListener, node: Arc<Node>) {
    for conn in listener.incoming() {
        let Ok(stream) = conn else {
            continue;
        };
        let node = Arc::clone(&node);
        let _ = std::thread::Builder::new()
            .name("jn-http".into())
            .spawn(move || {
                if let Err(err) = serve_stream(stream, &node) {
                    debug!(%err, "journal http closed");
                }
            });
    }
}

fn serve_stream(mut stream: TcpStream, node: &Node) -> Result<(), HdfsError> {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(60)));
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
    if method != "GET" {
        return write_status(&mut stream, 405, b"method not allowed");
    }
    let Some((path, query)) = split_target(target) else {
        return write_status(&mut stream, 400, b"bad request target");
    };
    if path != "/getJournal" {
        return write_status(&mut stream, 404, b"not found");
    }
    let Some(jid) = query_param(query, "jid") else {
        return write_status(&mut stream, 400, b"missing jid");
    };
    let Some(txid) = query_param(query, "segmentTxId").and_then(|value| value.parse::<u64>().ok())
    else {
        return write_status(&mut stream, 400, b"missing segmentTxId");
    };
    let in_progress_ok = query_param(query, "inProgressOk").as_deref() != Some("false");
    let storage_info = query_param(query, "storageInfo");
    let file = match node.journal_segment(&jid, txid, in_progress_ok, storage_info.as_deref()) {
        Ok(path) => path,
        Err(crate::service::SegmentLookup::NotFound) => {
            return write_status(&mut stream, 404, b"no such segment");
        }
        Err(crate::service::SegmentLookup::Forbidden) => {
            return write_status(
                &mut stream,
                403,
                b"storage info does not match this journal",
            );
        }
        Err(crate::service::SegmentLookup::Failed(err)) => {
            return write_status(&mut stream, 400, err.to_string().as_bytes());
        }
    };
    let meta = fs::metadata(&file).map_err(|err| io_err(&file, &err))?;
    let len = meta.len();
    let mut input = File::open(&file).map_err(|err| io_err(&file, &err))?;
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
            .map_err(|err| io_err(&file, &err))?;
        if got == 0 {
            break;
        }
        stream
            .write_all(&buf[..got])
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        left -= u64::try_from(got).unwrap_or(0);
    }
    stream
        .flush()
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(())
}

fn write_status(stream: &mut TcpStream, code: u16, body: &[u8]) -> Result<(), HdfsError> {
    let reason = match code {
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        _ => "Error",
    };
    let header = format!(
        "HTTP/1.1 {code} {reason}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream
        .write_all(header.as_bytes())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    stream
        .write_all(body)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(())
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
pub(crate) fn fetch_segment(url: &str, dest: &Path) -> Result<(), HdfsError> {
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
    let mut addrs = authority
        .to_socket_addrs()
        .map_err(|err| HdfsError::Protocol(format!("cannot resolve {authority}: {err}")))?;
    let Some(addr) = addrs.next() else {
        return Err(HdfsError::Protocol(format!("cannot resolve {authority}")));
    };
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(10))
        .map_err(|err| HdfsError::Protocol(format!("cannot fetch journal: {err}")))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(60)));
    let request = format!("GET {path} HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(request.as_bytes())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let (status, pending) = read_http_header(&mut stream)?;
    if !status.contains(" 200 ") {
        return Err(HdfsError::Protocol(format!(
            "journal HTTP status is {status}"
        )));
    }
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent).map_err(|err| io_err(parent, &err))?;
    }
    let mut file = File::create(dest).map_err(|err| io_err(dest, &err))?;
    let mut written = 0u64;
    written = write_limited(&mut file, dest, &pending, written)?;
    let mut buf = [0u8; 8192];
    loop {
        let got = stream
            .read(&mut buf)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        if got == 0 {
            break;
        }
        written = write_limited(&mut file, dest, &buf[..got], written)?;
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
    if next > MAX_SEGMENT_BYTES {
        return Err(HdfsError::Protocol(
            "recovered segment is larger than 1 GiB".into(),
        ));
    }
    file.write_all(bytes).map_err(|err| io_err(dest, &err))?;
    Ok(next)
}

pub(crate) fn segment_path(
    dir: &Path,
    start: u64,
    in_progress_ok: bool,
) -> Result<PathBuf, HdfsError> {
    let mut in_progress = None;
    let mut finalized = None;
    if dir.is_dir() {
        for path in segment::logical_files(dir)? {
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if segment::parse_in_progress_name(name) == Some(start) {
                in_progress = Some(path);
            } else if segment::parse_finalized_name(name)
                .is_some_and(|(file_start, _)| file_start == start)
            {
                finalized = Some(path);
            }
        }
    }
    if let Some(path) = finalized {
        return Ok(path);
    }
    if in_progress_ok {
        if let Some(path) = in_progress {
            return Ok(path);
        }
    }
    Err(HdfsError::NotFound(format!(
        "no edit log starting at txid {start}"
    )))
}
