//! WebHDFS HTTP client and `hdfs dfs` dispatcher for `webhdfs://` URIs.
//!
//! When any argument to `hdfs dfs` uses a `webhdfs://host:port/path` URI (or
//! `fs.defaultFS` starts with `webhdfs://`), `hdfs-cli` dispatches directly
//! over HTTP `/webhdfs/v1/...`, following 307 redirects to DataNodes.

use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use hdfs_proto::{HdfsError, INodeKind};
use serde_json::Value;

use crate::dfs::{DfsOp, DfsOutput};
use crate::dfs_fmt::{format_ls_line, format_stat};

const HTTP_TIMEOUT: Duration = Duration::from_secs(60);

/// Extract `host:port` if any CLI arg starts with `webhdfs://`.
pub fn detect_webhdfs_authority(args: &[String]) -> Option<String> {
    for arg in args {
        if let Some((auth, _)) = parse_webhdfs_uri(arg) {
            return Some(auth);
        }
    }
    None
}

/// Parse `webhdfs://host[:port][/path]` into `(host:port, path)`.
pub fn parse_webhdfs_uri(raw: &str) -> Option<(String, String)> {
    let rest = raw.strip_prefix("webhdfs://")?;
    let (auth, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    if auth.is_empty() {
        return None;
    }
    let host_port = if auth.contains(':') {
        auth.to_string()
    } else {
        format!("{auth}:9870")
    };
    let clean_path = if path.is_empty() {
        "/".to_string()
    } else {
        path.to_string()
    };
    Some((host_port, clean_path))
}

fn resolve_target(default_authority: &str, raw: &str) -> (String, String) {
    if let Some((auth, path)) = parse_webhdfs_uri(raw) {
        (auth, path)
    } else if raw.starts_with('/') {
        (default_authority.to_string(), raw.to_string())
    } else {
        (default_authority.to_string(), format!("/{raw}"))
    }
}

pub struct WebHdfsClient {
    pub default_authority: String,
    pub user: String,
}

impl WebHdfsClient {
    pub fn new(default_authority: String, user: String) -> Self {
        Self {
            default_authority,
            user,
        }
    }

    pub fn call_json(
        &self,
        method: &str,
        raw_path: &str,
        op: &str,
        extra_params: &[(&str, &str)],
    ) -> Result<Value, HdfsError> {
        let (auth, path) = resolve_target(&self.default_authority, raw_path);
        let url_path = build_url_path(&path, op, &self.user, extra_params);
        let resp = http_request(&auth, method, &url_path, &[])?;
        let resp = if resp.status == 307 || resp.status == 302 {
            let loc = resp
                .location
                .ok_or_else(|| HdfsError::Protocol("redirect missing Location header".into()))?;
            let (r_auth, r_path) = parse_http_url(&loc)?;
            http_request(&r_auth, method, &r_path, &[])?
        } else {
            resp
        };
        check_webhdfs_status(&resp)?;
        if resp.body.is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_slice(&resp.body)
            .map_err(|e| HdfsError::Protocol(format!("invalid WebHDFS JSON: {e}")))
    }

    pub fn open_bytes(&self, raw_path: &str) -> Result<Vec<u8>, HdfsError> {
        let (auth, path) = resolve_target(&self.default_authority, raw_path);
        let url_path = build_url_path(&path, "OPEN", &self.user, &[]);
        let resp = http_request(&auth, "GET", &url_path, &[])?;
        let resp = if resp.status == 307 || resp.status == 302 {
            let loc = resp
                .location
                .ok_or_else(|| HdfsError::Protocol("OPEN redirect missing Location".into()))?;
            let (r_auth, r_path) = parse_http_url(&loc)?;
            http_request(&r_auth, "GET", &r_path, &[])?
        } else {
            resp
        };
        check_webhdfs_status(&resp)?;
        Ok(resp.body)
    }

    pub fn create_bytes(
        &self,
        raw_path: &str,
        data: &[u8],
        overwrite: bool,
    ) -> Result<(), HdfsError> {
        let (auth, path) = resolve_target(&self.default_authority, raw_path);
        let ow = if overwrite { "true" } else { "false" };
        let url_path = build_url_path(&path, "CREATE", &self.user, &[("overwrite", ow)]);
        let resp = http_request(&auth, "PUT", &url_path, &[])?;
        let resp = if resp.status == 307 || resp.status == 302 {
            let loc = resp
                .location
                .ok_or_else(|| HdfsError::Protocol("CREATE redirect missing Location".into()))?;
            let (r_auth, r_path) = parse_http_url(&loc)?;
            http_request(&r_auth, "PUT", &r_path, data)?
        } else {
            resp
        };
        check_webhdfs_status(&resp)?;
        Ok(())
    }

    pub fn append_bytes(&self, raw_path: &str, data: &[u8]) -> Result<(), HdfsError> {
        let (auth, path) = resolve_target(&self.default_authority, raw_path);
        let url_path = build_url_path(&path, "APPEND", &self.user, &[]);
        let resp = http_request(&auth, "POST", &url_path, &[])?;
        let resp = if resp.status == 307 || resp.status == 302 {
            let loc = resp
                .location
                .ok_or_else(|| HdfsError::Protocol("APPEND redirect missing Location".into()))?;
            let (r_auth, r_path) = parse_http_url(&loc)?;
            http_request(&r_auth, "POST", &r_path, data)?
        } else {
            resp
        };
        check_webhdfs_status(&resp)?;
        Ok(())
    }
}

pub fn execute_webhdfs(
    op: &DfsOp,
    default_authority: &str,
    user: &str,
) -> Result<DfsOutput, HdfsError> {
    let client = WebHdfsClient::new(default_authority.to_string(), user.to_string());
    let mut out = Vec::new();
    match op {
        DfsOp::Ls { paths, options } => {
            let targets = if paths.is_empty() {
                vec!["/".to_string()]
            } else {
                paths.clone()
            };
            for target in &targets {
                let (_, clean_path) = resolve_target(default_authority, target);
                let doc = client.call_json("GET", target, "LISTSTATUS", &[])?;
                let arr = doc["FileStatuses"]["FileStatus"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                if !options.path_only && arr.len() > 1 {
                    let _ = writeln!(out, "Found {} items", arr.len());
                }
                let entries: Vec<hdfs_client::Entry> = arr
                    .iter()
                    .map(|item| json_to_entry(&clean_path, item))
                    .collect();
                for entry in &entries {
                    if options.path_only {
                        let _ = writeln!(out, "{}", entry.path);
                    } else {
                        let line = format_ls_line(
                            entry,
                            options.human,
                            options.use_atime,
                            options.hide_non_printable,
                        );
                        let _ = writeln!(out, "{line}");
                    }
                }
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::Cat { paths } => {
            for target in paths {
                let bytes = client.open_bytes(target)?;
                out.extend_from_slice(&bytes);
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::Put {
            locals,
            remote,
            options,
            ..
        } => {
            for local in locals {
                let data = fs::read(local)
                    .map_err(|e| HdfsError::Protocol(format!("cannot read {local}: {e}")))?;
                client.create_bytes(remote, &data, options.overwrite)?;
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::Get { remotes, local, .. } => {
            for remote in remotes {
                let bytes = client.open_bytes(remote)?;
                if local == "-" {
                    out.extend_from_slice(&bytes);
                } else {
                    fs::write(local, &bytes)
                        .map_err(|e| HdfsError::Protocol(format!("cannot write {local}: {e}")))?;
                }
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::Mkdir { paths, .. } => {
            for p in paths {
                client.call_json("PUT", p, "MKDIRS", &[])?;
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::Rm {
            recursive,
            force,
            skip_trash: _,
            paths,
        } => {
            let rec = if *recursive { "true" } else { "false" };
            for p in paths {
                let doc = client.call_json("DELETE", p, "DELETE", &[("recursive", rec)])?;
                if !doc["boolean"].as_bool().unwrap_or(false) && !*force {
                    return Err(HdfsError::NotFound(p.clone()));
                }
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::Mv { sources, dest } => {
            let (_, dest_path) = resolve_target(default_authority, dest);
            for src in sources {
                let doc = client.call_json("PUT", src, "RENAME", &[("destination", &dest_path)])?;
                if !doc["boolean"].as_bool().unwrap_or(false) {
                    return Err(HdfsError::Protocol(format!(
                        "failed to rename {src} to {dest}"
                    )));
                }
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::Chmod { mode, paths, .. } => {
            for p in paths {
                client.call_json("PUT", p, "SETPERMISSION", &[("permission", mode)])?;
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::Chown {
            owner,
            group,
            paths,
            ..
        } => {
            let mut params: Vec<(&str, &str)> = Vec::new();
            if let Some(o) = owner.as_deref() {
                params.push(("owner", o));
            }
            if let Some(g) = group.as_deref() {
                params.push(("group", g));
            }
            for p in paths {
                client.call_json("PUT", p, "SETOWNER", &params)?;
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::Chgrp { group, paths, .. } => {
            for p in paths {
                client.call_json("PUT", p, "SETOWNER", &[("group", group)])?;
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::SetRep {
            replication, paths, ..
        } => {
            let rep = replication.to_string();
            for p in paths {
                client.call_json("PUT", p, "SETREPLICATION", &[("replication", &rep)])?;
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::Stat { format, paths } => {
            for p in paths {
                let (_, clean_path) = resolve_target(default_authority, p);
                let doc = client.call_json("GET", p, "GETFILESTATUS", &[])?;
                let entry = json_to_entry(&clean_path, &doc["FileStatus"]);
                let formatted = format_stat(&entry, format).map_err(HdfsError::InvalidArgument)?;
                let _ = writeln!(out, "{formatted}");
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::Checksum { paths, .. } => {
            for p in paths {
                let doc = client.call_json("GET", p, "GETFILECHECKSUM", &[])?;
                let algo = doc["FileChecksum"]["algorithm"].as_str().unwrap_or("");
                let bytes = doc["FileChecksum"]["bytes"].as_str().unwrap_or("");
                let _ = writeln!(out, "{p}\t{algo}\t{bytes}");
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::Count { paths, .. } => {
            for p in paths {
                let doc = client.call_json("GET", p, "GETCONTENTSUMMARY", &[])?;
                let cs = &doc["ContentSummary"];
                let dirs = cs["directoryCount"].as_u64().unwrap_or(0);
                let files = cs["fileCount"].as_u64().unwrap_or(0);
                let len = cs["length"].as_u64().unwrap_or(0);
                let _ = writeln!(out, "{dirs:>12} {files:>12} {len:>18} {p}");
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::Truncate { length, paths, .. } => {
            let len_s = length.to_string();
            for p in paths {
                client.call_json("POST", p, "TRUNCATE", &[("newlength", &len_s)])?;
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::AppendToFile { sources, dest, .. } => {
            for local in sources {
                let data = fs::read(local)
                    .map_err(|e| HdfsError::Protocol(format!("cannot read {local}: {e}")))?;
                client.append_bytes(dest, &data)?;
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::Touchz { paths } => {
            for p in paths {
                client.create_bytes(p, &[], false)?;
            }
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        DfsOp::Df { .. } => {
            let doc = client.call_json("GET", "/", "GETSTATUS", &[])?;
            let st = &doc["FsStatus"];
            let cap = st["capacity"].as_u64().unwrap_or(0);
            let used = st["used"].as_u64().unwrap_or(0);
            let rem = st["remaining"].as_u64().unwrap_or(0);
            let pct = (used * 100).checked_div(cap).unwrap_or(0);
            let _ = writeln!(out, "Filesystem\tSize\tUsed\tAvailable\tUse%");
            let _ = writeln!(
                out,
                "webhdfs://{default_authority}\t{cap}\t{used}\t{rem}\t{pct}%"
            );
            Ok(DfsOutput {
                stdout: out,
                code: 0,
            })
        }
        _ => Err(HdfsError::InvalidArgument(
            "this hdfs dfs subcommand is not yet supported over webhdfs://".into(),
        )),
    }
}

fn json_to_entry(parent_or_path: &str, v: &Value) -> hdfs_client::Entry {
    let suffix = v["pathSuffix"].as_str().unwrap_or("");
    let full_path = if suffix.is_empty() {
        parent_or_path.to_string()
    } else if parent_or_path == "/" {
        format!("/{suffix}")
    } else {
        format!("{parent_or_path}/{suffix}")
    };
    let kind = match v["type"].as_str().unwrap_or("FILE") {
        "DIRECTORY" => INodeKind::Directory,
        "SYMLINK" => INodeKind::Symlink,
        _ => INodeKind::File,
    };
    let perm = v["permission"]
        .as_str()
        .and_then(|s| u32::from_str_radix(s, 8).ok())
        .unwrap_or(0o644);
    hdfs_client::Entry {
        path: full_path,
        kind,
        length: v["length"].as_u64().unwrap_or(0),
        replication: v["replication"].as_u64().unwrap_or(0) as u32,
        block_size: v["blockSize"].as_u64().unwrap_or(0),
        owner: v["owner"].as_str().unwrap_or("").to_string(),
        group: v["group"].as_str().unwrap_or("").to_string(),
        permission: perm,
        mtime_ms: v["modificationTime"].as_u64().unwrap_or(0),
        atime_ms: v["accessTime"].as_u64().unwrap_or(0),
    }
}

struct HttpResp {
    status: u16,
    location: Option<String>,
    body: Vec<u8>,
}

fn build_url_path(path: &str, op: &str, user: &str, extra: &[(&str, &str)]) -> String {
    let mut q = format!("op={op}");
    let user = if user.is_empty() {
        hdfs_config::current_user_name()
    } else {
        user.to_string()
    };
    q.push_str(&format!("&user.name={}", url_encode(&user)));
    for (k, v) in extra {
        q.push_str(&format!("&{k}={}", url_encode(v)));
    }
    format!("/webhdfs/v1{}?{q}", url_encode_path(path))
}

fn parse_http_url(url: &str) -> Result<(String, String), HdfsError> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| HdfsError::Protocol(format!("unsupported redirect URL: {url}")))?;
    match rest.find('/') {
        Some(idx) => Ok((rest[..idx].to_string(), rest[idx..].to_string())),
        None => Ok((rest.to_string(), "/".to_string())),
    }
}

fn http_request(
    authority: &str,
    method: &str,
    url_path: &str,
    body: &[u8],
) -> Result<HttpResp, HdfsError> {
    let mut stream = TcpStream::connect(authority)
        .map_err(|e| HdfsError::Protocol(format!("cannot connect to {authority}: {e}")))?;
    let _ = stream.set_read_timeout(Some(HTTP_TIMEOUT));
    let _ = stream.set_write_timeout(Some(HTTP_TIMEOUT));
    let req = format!(
        "{method} {url_path} HTTP/1.1\r\nHost: {authority}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream
        .write_all(req.as_bytes())
        .and_then(|()| stream.write_all(body))
        .map_err(|e| HdfsError::Protocol(e.to_string()))?;
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|e| HdfsError::Protocol(e.to_string()))?;
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| HdfsError::Protocol("malformed HTTP response".into()))?;
    let head = String::from_utf8_lossy(&raw[..split]);
    let status: u16 = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(500);
    let mut location = None;
    for line in head.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("location") {
                location = Some(v.trim().to_string());
            }
        }
    }
    Ok(HttpResp {
        status,
        location,
        body: raw[split + 4..].to_vec(),
    })
}

fn check_webhdfs_status(resp: &HttpResp) -> Result<(), HdfsError> {
    if (200..300).contains(&resp.status) {
        return Ok(());
    }
    if let Ok(doc) = serde_json::from_slice::<Value>(&resp.body) {
        if let Some(re) = doc.get("RemoteException") {
            let ex = re["exception"].as_str().unwrap_or("IOException");
            let msg = re["message"].as_str().unwrap_or("");
            if ex == "FileNotFoundException" {
                return Err(HdfsError::NotFound(msg.to_string()));
            }
            if ex == "IllegalArgumentException" || ex == "UnsupportedOperationException" {
                return Err(HdfsError::InvalidArgument(msg.to_string()));
            }
            if ex == "FileAlreadyExistsException" {
                return Err(HdfsError::AlreadyExists(msg.to_string()));
            }
            return Err(HdfsError::Protocol(format!("{ex}: {msg}")));
        }
    }
    Err(HdfsError::Protocol(format!(
        "WebHDFS HTTP {}: {}",
        resp.status,
        String::from_utf8_lossy(&resp.body)
    )))
}

fn url_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn url_encode_path(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_webhdfs_uris_with_and_without_port() {
        assert_eq!(
            parse_webhdfs_uri("webhdfs://nn1:9870/data/a.txt"),
            Some(("nn1:9870".into(), "/data/a.txt".into()))
        );
        assert_eq!(
            parse_webhdfs_uri("webhdfs://nn1/"),
            Some(("nn1:9870".into(), "/".into()))
        );
        assert_eq!(
            parse_webhdfs_uri("webhdfs://nn1"),
            Some(("nn1:9870".into(), "/".into()))
        );
        assert_eq!(parse_webhdfs_uri("hdfs://nn1:8020/a"), None);
    }
}
