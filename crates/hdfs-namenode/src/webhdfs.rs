//! Full WebHDFS v1 implementation on the NameNode HTTP port.
//!
//! Matches Apache Hadoop 3.5.0 `NamenodeWebHdfsMethods`, `JsonUtil`, and
//! `ExceptionHandler`:
//! - All 30 `GetOpParam.Op` operations
//! - All 28 `PutOpParam.Op` operations
//! - All 5 `PostOpParam.Op` operations
//! - All 2 `DeleteOpParam.Op` operations
//! - 307 Temporary Redirect (or 200 `{"Location":...}` when `noredirect=true`)
//!   to a live DataNode for `OPEN`, `CREATE`, `APPEND`, and `GETFILECHECKSUM`
//! - Hadoop `RemoteException` JSON with `exception`, `javaClassName`, and
//!   `message`, and exact `ExceptionHandler` HTTP status codes
//! - Hadoop `Token.encodeToUrlString` / `decodeFromUrlString` for delegation
//!   tokens under PQE and SIMPLE auth.

use std::io::Write;
use std::net::TcpStream;
use std::sync::RwLock;

use hdfs_proto::vendor::hadoop::common::TokenProto;
use hdfs_proto::vendor::hadoop::hdfs::{AclEntryProto, AclStatusProto};
use hdfs_proto::HdfsError;

use crate::active::FailoverController;
use crate::client::UiStatus;
use crate::ha::Service;
use crate::http::{http_rpc_addr, json_escape, url_decode, write_resp, write_text};
use crate::process::NameNodeProcess;

/// Entry point for all `/webhdfs/v1` requests on the NameNode HTTP port.
pub(crate) fn handle_request<C: FailoverController>(
    stream: &mut TcpStream,
    service: &RwLock<Service<C>>,
    method: &str,
    path: &str,
    query: &str,
    _head: &str,
) -> Result<bool, HdfsError> {
    let head_only = method == "HEAD";
    let ec_op = query_param_ci(query, "op")
        .unwrap_or_default()
        .to_ascii_uppercase();
    let ec_method = match ec_op.as_str() {
        "GETECPOLICY" | "GETECPOLICIES" | "GETECCODECS" => Some("GET"),
        "SETECPOLICY" | "ENABLEECPOLICY" | "DISABLEECPOLICY" => Some("PUT"),
        "UNSETECPOLICY" => Some("POST"),
        _ => None,
    };
    if let Some(expected) = ec_method {
        let actual = if method == "HEAD" { "GET" } else { method };
        if matches!(actual, "GET" | "PUT" | "POST" | "DELETE") && actual != expected {
            return write_webhdfs_error(
                stream,
                400,
                "IllegalArgumentException",
                "java.lang.IllegalArgumentException",
                &format!(
                    "Invalid value for webhdfs parameter \"op\": java.lang.IllegalArgumentException: {ec_op} is not a valid {actual} operation."
                ),
            );
        }
    }
    match method {
        "GET" | "HEAD" => handle_get(stream, service, path, query, head_only),
        "PUT" => handle_put(stream, service, path, query),
        "POST" => handle_post(stream, service, path, query),
        "DELETE" => handle_delete(stream, service, path, query),
        "OPTIONS" => handle_options(stream),
        _ => write_webhdfs_error(
            stream,
            405,
            "UnsupportedOperationException",
            "java.lang.UnsupportedOperationException",
            &format!("Unsupported HTTP method for WebHDFS: {method}"),
        ),
    }
}

fn handle_options(stream: &mut TcpStream) -> Result<bool, HdfsError> {
    let conn = crate::http::http_connection_header();
    let header = format!(
        "HTTP/1.1 200 OK\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Headers: Accept, Content-Type\r\nAccess-Control-Allow-Methods: GET, HEAD, PUT, POST, DELETE, OPTIONS\r\nAccess-Control-Max-Age: 1728000\r\nContent-Length: 0\r\nConnection: {conn}\r\n\r\n"
    );
    stream
        .write_all(header.as_bytes())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(true)
}

/// Resolve the effective caller for a WebHDFS request.
///
/// Under PQE (when a `delegation` query parameter is supplied), the token is
/// decoded and verified against the NameNode's delegation token store. Under
/// SIMPLE mode, `doas` or `user.name` is used, falling back to the process
/// user when absent (matching Hadoop's `JspHelper.getUGI` in SIMPLE mode for
/// read-only/home-dir defaults).
fn resolve_caller<C: FailoverController>(
    service: &RwLock<Service<C>>,
    query: &str,
) -> Result<String, HdfsError> {
    if let Some(tok_str) = query_param_ci(query, "delegation").filter(|v| !v.is_empty()) {
        let proto = decode_token_url_string(&tok_str)?;
        let guard = service.read().unwrap_or_else(|err| err.into_inner());
        let mut nn = guard.namesystem();
        let ident = nn.verify_delegation_token(&proto)?;
        let owner = ident.owner;
        if let Some(doas) = query_param_ci(query, "doas").filter(|v| !v.is_empty()) {
            return Ok(doas);
        }
        return Ok(owner);
    }
    if let Some(doas) = query_param_ci(query, "doas").filter(|v| !v.is_empty()) {
        return Ok(doas);
    }
    if let Some(user) = query_param_ci(query, "user.name").filter(|v| !v.is_empty()) {
        return Ok(user);
    }
    Ok(crate::security::default_web_user())
}

/// Snapshottable-directory trash root for WebHDFS GETTRASHROOT, when
/// dfs.namenode.snapshot.trashroot.enabled is true. Encryption zones are
/// not supported, so no encryption-zone root is considered.
fn snapshot_trash_root<C: FailoverController>(
    service: &RwLock<Service<C>>,
    fs_path: &str,
    caller: &str,
) -> Option<String> {
    if !crate::trash::config().snapshot_trash_root_enabled {
        return None;
    }
    let guard = service.read().unwrap_or_else(|err| err.into_inner());
    let nn = guard.namesystem_read();
    let mut best: Option<String> = None;
    for dir in nn.snapshottable_dirs() {
        if (fs_path == dir || dir == "/" || fs_path.starts_with(&format!("{dir}/")))
            && best.as_ref().map(|b| dir.len() > b.len()).unwrap_or(true)
        {
            best = Some(dir);
        }
    }
    best.map(|dir| {
        if dir == "/" {
            format!("/.Trash/{caller}")
        } else {
            format!("{dir}/.Trash/{caller}")
        }
    })
}

fn handle_get<C: FailoverController>(
    stream: &mut TcpStream,
    service: &RwLock<Service<C>>,
    path: &str,
    query: &str,
    head_only: bool,
) -> Result<bool, HdfsError> {
    let op = query_param_ci(query, "op").unwrap_or_else(|| "GETFILESTATUS".into());
    let op_upper = op.to_ascii_uppercase();
    let fs_path = webhdfs_path(path);

    let caller = match resolve_caller(service, query) {
        Ok(u) => u,
        Err(err) => return write_webhdfs_hdfs_error(stream, &err),
    };

    // Ops that mutate or issue delegation tokens use run_write_op.
    if op_upper == "GETDELEGATIONTOKEN" {
        if query_param_ci(query, "delegation")
            .map(|v| !v.is_empty())
            .unwrap_or(false)
        {
            return write_webhdfs_error(
                stream,
                400,
                "IllegalArgumentException",
                "java.lang.IllegalArgumentException",
                "delegation parameter is not null.",
            );
        }
        let renewer = query_param_ci(query, "renewer").unwrap_or_default();
        let service_name = query_param_ci(query, "service").unwrap_or_default();
        let token_kind = query_param_ci(query, "kind").unwrap_or_default();
        let res = crate::ha::run_write_op(service, |nn| nn.get_delegation_token(&renewer));
        return match res {
            Ok(mut token) => {
                if !service_name.is_empty() {
                    token.service = service_name;
                }
                if !token_kind.is_empty() {
                    token.kind = token_kind;
                }
                let encoded = encode_token_url_string(&token);
                let body = format!(
                    "{{\"Token\":{{\"urlString\":\"{}\"}}}}",
                    json_escape(&encoded)
                );
                write_text(stream, "application/json", &body, head_only)
            }
            Err(err) => write_webhdfs_hdfs_error(stream, &err),
        };
    }

    // Absorb any published standby checkpoint before reading.
    {
        let guard = service.read().unwrap_or_else(|err| err.into_inner());
        if crate::process::published_pending() {
            guard.namesystem().absorb_published();
        }
    }

    match op_upper.as_str() {
        "OPEN" => {
            let noredirect = parse_bool_param(query, "noredirect", false);
            let offset = match parse_optional_u64(query, "offset") {
                Ok(v) => v.unwrap_or(0),
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    )
                }
            };
            let length = match parse_optional_u64(query, "length") {
                Ok(v) => v,
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    )
                }
            };
            let buffersize = match parse_optional_u64(query, "buffersize") {
                Ok(v) => v,
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    )
                }
            };
            let excluded = parse_excluded_datanodes(query);
            let nn_rpc = http_rpc_addr();
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            let status = match web_ui_status(&nn, &fs_path) {
                Ok(Some(s)) => s,
                Ok(None) => {
                    return write_webhdfs_error(
                        stream,
                        404,
                        "FileNotFoundException",
                        "java.io.FileNotFoundException",
                        &format!("File does not exist: {fs_path}"),
                    )
                }
                Err(err) => return write_webhdfs_hdfs_error(stream, &err),
            };
            if status.kind == "DIRECTORY" {
                return write_webhdfs_error(
                    stream,
                    404,
                    "FileNotFoundException",
                    "java.io.FileNotFoundException",
                    &format!("Path is not a file: {fs_path}"),
                );
            }
            let Some((host, info_port)) =
                nn.choose_webhdfs_datanode(&fs_path, Some(offset), &excluded)
            else {
                return write_webhdfs_error(
                    stream,
                    403,
                    "IOException",
                    "java.io.IOException",
                    "Failed to find datanode, suggest to check cluster health.",
                );
            };
            let mut params = vec![
                "op=OPEN".to_string(),
                format!("namenoderpcaddress={}", url_encode_query(&nn_rpc)),
                format!("offset={offset}"),
            ];
            if let Some(len) = length {
                params.push(format!("length={len}"));
            }
            if let Some(bs) = buffersize {
                params.push(format!("buffersize={bs}"));
            }
            append_auth_redirect_params(&mut params, query, &caller);
            let location = format!(
                "http://{host}:{info_port}/webhdfs/v1{}?{}",
                url_encode_path(&fs_path),
                params.join("&")
            );
            write_redirect_or_location(stream, &location, noredirect, head_only)
        }
        "GETFILECHECKSUM" => {
            let noredirect = parse_bool_param(query, "noredirect", false);
            let excluded = parse_excluded_datanodes(query);
            let nn_rpc = http_rpc_addr();
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            let status = match web_ui_status(&nn, &fs_path) {
                Ok(Some(s)) => s,
                Ok(None) => {
                    return write_webhdfs_error(
                        stream,
                        404,
                        "FileNotFoundException",
                        "java.io.FileNotFoundException",
                        &format!("File does not exist: {fs_path}"),
                    )
                }
                Err(err) => return write_webhdfs_hdfs_error(stream, &err),
            };
            if status.kind == "DIRECTORY" {
                return write_webhdfs_error(
                    stream,
                    404,
                    "FileNotFoundException",
                    "java.io.FileNotFoundException",
                    &format!("Path is not a file: {fs_path}"),
                );
            }
            let Some((host, info_port)) = nn.choose_webhdfs_datanode(&fs_path, Some(0), &excluded)
            else {
                return write_webhdfs_error(
                    stream,
                    403,
                    "IOException",
                    "java.io.IOException",
                    "Failed to find datanode, suggest to check cluster health.",
                );
            };
            let mut params = vec![
                "op=GETFILECHECKSUM".to_string(),
                format!("namenoderpcaddress={}", url_encode_query(&nn_rpc)),
            ];
            append_auth_redirect_params(&mut params, query, &caller);
            let location = format!(
                "http://{host}:{info_port}/webhdfs/v1{}?{}",
                url_encode_path(&fs_path),
                params.join("&")
            );
            write_redirect_or_location(stream, &location, noredirect, head_only)
        }
        "GETFILESTATUS" | "GETFILELINKSTATUS" => {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            let started_ms = nn.started_ms();
            match web_ui_status(&nn, &fs_path) {
                Ok(Some(mut item)) => {
                    // Hadoop JsonUtil.toJsonString(HdfsFileStatus, true) uses empty pathSuffix for getFileInfo.
                    item.path_suffix.clear();
                    let body =
                        format!("{{\"FileStatus\":{}}}", file_status_json(&item, started_ms));
                    write_text(stream, "application/json", &body, head_only)
                }
                Ok(None) => write_webhdfs_error(
                    stream,
                    404,
                    "FileNotFoundException",
                    "java.io.FileNotFoundException",
                    &format!("File does not exist: {fs_path}"),
                ),
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "LISTSTATUS" => {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            let started_ms = nn.started_ms();
            match web_ui_status(&nn, &fs_path) {
                Ok(None) => write_webhdfs_error(
                    stream,
                    404,
                    "FileNotFoundException",
                    "java.io.FileNotFoundException",
                    &format!("File {fs_path} does not exist."),
                ),
                Ok(Some(mut status)) if status.kind != "DIRECTORY" => {
                    // Hadoop LISTSTATUS on a single file returns a 1-element array with empty pathSuffix.
                    status.path_suffix.clear();
                    let body = format!(
                        "{{\"FileStatuses\":{{\"FileStatus\":[{}]}}}}",
                        file_status_json(&status, started_ms)
                    );
                    write_text(stream, "application/json", &body, head_only)
                }
                Ok(Some(_)) => match web_ui_listing(&nn, &fs_path) {
                    Ok(list) => {
                        let body = file_statuses_json(&list, started_ms);
                        write_text(stream, "application/json", &body, head_only)
                    }
                    Err(err) => write_webhdfs_hdfs_error(stream, &err),
                },
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "LISTSTATUS_BATCH" => {
            let start_after = query_param_ci(query, "startafter").unwrap_or_default();
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            let started_ms = nn.started_ms();
            match nn.ui_listing_batch(&fs_path, start_after.as_bytes(), 1000) {
                Ok((list, remaining)) => {
                    let partial = file_statuses_json(&list, started_ms);
                    let body = format!(
                        "{{\"DirectoryListing\":{{\"partialListing\":{partial},\"remainingEntries\":{remaining}}}}}"
                    );
                    write_text(stream, "application/json", &body, head_only)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "GETCONTENTSUMMARY" => {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match nn.ui_content_summary(&fs_path) {
                Ok(s) => {
                    let (snap_len, snap_files, snap_dirs, snap_space) =
                        nn.snapshot_content_summary(&fs_path);
                    let body = format!(
                        "{{\"ContentSummary\":{{\"directoryCount\":{},\"ecPolicy\":\"Replicated\",\"fileCount\":{},\"length\":{},\"quota\":{},\"snapshotDirectoryCount\":{snap_dirs},\"snapshotFileCount\":{snap_files},\"snapshotLength\":{snap_len},\"snapshotSpaceConsumed\":{snap_space},\"spaceConsumed\":{},\"spaceQuota\":{},\"typeQuota\":{{}}}}}}",
                        s.directory_count,
                        s.file_count,
                        s.length,
                        s.quota,
                        s.space_consumed,
                        s.space_quota
                    );
                    write_text(stream, "application/json", &body, head_only)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "GETQUOTAUSAGE" => {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match nn.get_quota_usage(&fs_path) {
                Ok(q) => {
                    let body = format!(
                        "{{\"QuotaUsage\":{{\"fileAndDirectoryCount\":{},\"quota\":{},\"spaceConsumed\":{},\"spaceQuota\":{},\"typeQuota\":{{}}}}}}",
                        q.file_and_directory_count,
                        q.quota,
                        q.space_consumed,
                        q.space_quota
                    );
                    write_text(stream, "application/json", &body, head_only)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "GETHOMEDIRECTORY" => {
            let home = format!("/user/{caller}");
            let body = format!("{{\"Path\":\"{}\"}}", json_escape(&home));
            write_text(stream, "application/json", &body, head_only)
        }
        "GETTRASHROOT" => {
            let ss_trash = snapshot_trash_root(service, &fs_path, &caller);
            let ez_trash = {
                let guard = service.read().unwrap_or_else(|err| err.into_inner());
                let nn = guard.namesystem_read();
                let parent = if fs_path == "/" {
                    "/"
                } else {
                    match fs_path.trim_end_matches('/').rsplit_once('/') {
                        Some(("", _)) => "/",
                        Some((p, _)) => p,
                        None => "/",
                    }
                };
                nn.get_ez_for_path(parent).ok().flatten().map(|ez| {
                    if ez.path == "/" {
                        format!("/.Trash/{caller}")
                    } else {
                        format!("{}/.Trash/{caller}", ez.path.trim_end_matches('/'))
                    }
                })
            };
            let trash = match (ss_trash, ez_trash) {
                (Some(s), Some(e)) => {
                    if s.len() > e.len() {
                        s
                    } else {
                        e
                    }
                }
                (Some(s), None) => s,
                (None, Some(e)) => e,
                (None, None) => format!("/user/{caller}/.Trash"),
            };
            let body = format!("{{\"Path\":\"{}\"}}", json_escape(&trash));
            write_text(stream, "application/json", &body, head_only)
        }
        "GETTRASHROOTS" => {
            let all_users = parse_bool_param(query, "allusers", false);
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            let started_ms = nn.started_ms();
            let mut found: Vec<(String, UiStatus)> = Vec::new();
            if all_users {
                if let Ok(users) = nn.ui_listing("/user") {
                    for u in users {
                        if u.kind == "DIRECTORY" && !u.path_suffix.is_empty() {
                            let tp = format!("/user/{}/.Trash", u.path_suffix);
                            if let Ok(Some(st)) = nn.ui_status(&tp) {
                                found.push((tp, st));
                            }
                        }
                    }
                }
            } else {
                let tp = format!("/user/{caller}/.Trash");
                if let Ok(Some(st)) = nn.ui_status(&tp) {
                    found.push((tp, st));
                }
            }
            for dir in nn.encryption_zone_paths() {
                let base = if dir == "/" {
                    "/.Trash".to_string()
                } else {
                    format!("{dir}/.Trash")
                };
                if !matches!(nn.ui_status(&base), Ok(Some(_))) {
                    continue;
                }
                if all_users {
                    if let Ok(children) = nn.ui_listing(&base) {
                        for c in children {
                            let tp = format!("{base}/{}", c.path_suffix);
                            if !found.iter().any(|(p, _)| p == &tp) {
                                if let Ok(Some(st)) = nn.ui_status(&tp) {
                                    found.push((tp, st));
                                }
                            }
                        }
                    }
                } else {
                    let tp = format!("{base}/{caller}");
                    if !found.iter().any(|(p, _)| p == &tp) {
                        if let Ok(Some(st)) = nn.ui_status(&tp) {
                            found.push((tp, st));
                        }
                    }
                }
            }
            if crate::trash::config().snapshot_trash_root_enabled {
                for dir in nn.snapshottable_dirs() {
                    let base = if dir == "/" {
                        "/.Trash".to_string()
                    } else {
                        format!("{dir}/.Trash")
                    };
                    if !matches!(nn.ui_status(&base), Ok(Some(_))) {
                        continue;
                    }
                    if all_users {
                        if let Ok(children) = nn.ui_listing(&base) {
                            for c in children {
                                let tp = format!("{base}/{}", c.path_suffix);
                                if let Ok(Some(st)) = nn.ui_status(&tp) {
                                    found.push((tp, st));
                                }
                            }
                        }
                    } else {
                        let tp = format!("{base}/{caller}");
                        if let Ok(Some(st)) = nn.ui_status(&tp) {
                            found.push((tp, st));
                        }
                    }
                }
            }
            let body = if found.is_empty() {
                "{\"Paths\":null}".to_string()
            } else {
                let mut out = String::from("{\"Paths\":[");
                for (i, (tp, st)) in found.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(&trash_file_status_json(tp, st, started_ms));
                }
                out.push_str("]}");
                out
            };
            write_text(stream, "application/json", &body, head_only)
        }
        "GET_BLOCK_LOCATIONS" | "GETBLOCKLOCATIONS" => {
            let offset = match parse_optional_u64(query, "offset") {
                Ok(v) => v.unwrap_or(0),
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    )
                }
            };
            let length = match parse_optional_u64(query, "length") {
                Ok(v) => v.unwrap_or(u64::MAX),
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    )
                }
            };
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match located_blocks_json(&nn, &fs_path, offset, length) {
                Ok(body) => write_text(stream, "application/json", &body, head_only),
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "GETFILEBLOCKLOCATIONS" => {
            let offset = match parse_optional_u64(query, "offset") {
                Ok(v) => v.unwrap_or(0),
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    )
                }
            };
            let length = match parse_optional_u64(query, "length") {
                Ok(v) => v.unwrap_or(u64::MAX),
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    )
                }
            };
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match block_locations_array_json(&nn, &fs_path, offset, length) {
                Ok(body) => write_text(stream, "application/json", &body, head_only),
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "GETSERVERDEFAULTS" => {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            let d = nn.configured_defaults();
            let checksum_id: u32 = match d.checksum_type.as_str() {
                "NULL" => 0,
                "CRC32" => 1,
                _ => 2, // CRC32C
            };
            let kp_json = match crate::encryption::config().key_provider_uri {
                Some(ref u) => format!("\"{}\"", json_escape(u)),
                None => "null".to_string(),
            };
            let body = format!(
                "{{\"FsServerDefaults\":{{\"blockSize\":{},\"bytesPerChecksum\":{},\"checksumType\":{},\"defaultStoragePolicyId\":7,\"encryptDataTransfer\":false,\"fileBufferSize\":4096,\"keyProviderUri\":{kp_json},\"replication\":{},\"trashInterval\":{},\"writePacketSize\":65536}}}}",
                d.block_size,
                d.bytes_per_checksum,
                checksum_id,
                d.replication,
                crate::trash::config().server_interval_minutes
            );
            write_text(stream, "application/json", &body, head_only)
        }
        "GETSTATUS" => {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            let s = nn.fs_stats();
            let body = format!(
                "{{\"FsStatus\":{{\"capacity\":{},\"remaining\":{},\"used\":{}}}}}",
                s.capacity, s.remaining, s.used
            );
            write_text(stream, "application/json", &body, head_only)
        }
        "GETLINKTARGET" => {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match nn.get_link_target(&fs_path) {
                Ok(target) => {
                    let body = format!("{{\"Path\":\"{}\"}}", json_escape(&target));
                    write_text(stream, "application/json", &body, head_only)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "GETALLSTORAGEPOLICY" => {
            let body = all_storage_policies_json();
            write_text(stream, "application/json", &body, head_only)
        }
        "GETSTORAGEPOLICY" => {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match nn.storage_policy_of(&fs_path) {
                Ok(policy_id) => {
                    let body = format!(
                        "{{\"BlockStoragePolicy\":{}}}",
                        storage_policy_json(policy_id)
                    );
                    write_text(stream, "application/json", &body, head_only)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "GETECPOLICY" => {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match nn.get_erasure_coding_policy(&fs_path) {
                Ok(policy) => {
                    let body = policy
                        .filter(|p| p.id != 0)
                        .map(|p| hdfs_proto::ec_json::policy(&p))
                        .unwrap_or(serde_json::Value::Null);
                    write_text(stream, "application/json", &body.to_string(), head_only)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "GETECPOLICIES" => {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match nn.get_erasure_coding_policies() {
                Ok(list) => write_text(
                    stream,
                    "application/json",
                    &hdfs_proto::ec_json::policies(&list).to_string(),
                    head_only,
                ),
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "GETECCODECS" => {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match nn.get_erasure_coding_codecs() {
                Ok(list) => write_text(
                    stream,
                    "application/json",
                    &hdfs_proto::ec_json::codecs(&list).to_string(),
                    head_only,
                ),
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "GETACLSTATUS" => {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match nn.get_acl_status(&fs_path) {
                Ok(status) => {
                    let body = acl_status_json(&status);
                    write_text(stream, "application/json", &body, head_only)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "CHECKACCESS" => {
            let Some(action_raw) = query_param_ci(query, "fsaction").filter(|v| !v.is_empty())
            else {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "CHECKACCESS requires fsaction parameter",
                );
            };
            let Some(mode) = parse_fs_action(&action_raw) else {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    &format!("Invalid fsaction: {action_raw}"),
                );
            };
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match nn.check_access(&fs_path, mode, Some(&caller)) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "GETXATTRS" => {
            let encoding = query_param_ci(query, "encoding").unwrap_or_else(|| "text".into());
            let raw_names = query_params_all_ci(query, "xattr.name");
            let mut filter = Vec::with_capacity(raw_names.len());
            for raw in raw_names {
                match parse_xattr_prefixed_name(&raw) {
                    Ok((ns, name)) => filter.push(hdfs_proto::vendor::hadoop::hdfs::XAttrProto {
                        namespace: ns,
                        name,
                        value: None,
                    }),
                    Err(msg) => {
                        return write_webhdfs_error(
                            stream,
                            400,
                            "IllegalArgumentException",
                            "java.lang.IllegalArgumentException",
                            &msg,
                        );
                    }
                }
            }
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match nn.get_xattrs(&fs_path, &filter) {
                Ok(xattrs) => {
                    let mut items = Vec::with_capacity(xattrs.len());
                    for x in xattrs {
                        let name = format_xattr_prefixed_name(x.namespace, &x.name);
                        let val = match x.value {
                            Some(bytes) => match encode_xattr_value(&bytes, &encoding) {
                                Ok(s) => serde_json::Value::String(s),
                                Err(msg) => {
                                    return write_webhdfs_error(
                                        stream,
                                        400,
                                        "IllegalArgumentException",
                                        "java.lang.IllegalArgumentException",
                                        &msg,
                                    );
                                }
                            },
                            None => serde_json::Value::Null,
                        };
                        items.push(serde_json::json!({ "name": name, "value": val }));
                    }
                    let body = serde_json::json!({ "XAttrs": items }).to_string();
                    write_resp(
                        stream,
                        200,
                        "application/json",
                        if head_only { b"" } else { body.as_bytes() },
                    )?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "LISTXATTRS" => {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match nn.list_xattrs(&fs_path) {
                Ok(xattrs) => {
                    let names: Vec<String> = xattrs
                        .into_iter()
                        .map(|x| format_xattr_prefixed_name(x.namespace, &x.name))
                        .collect();
                    let names_json =
                        serde_json::to_string(&names).unwrap_or_else(|_| "[]".to_string());
                    let body = serde_json::json!({ "XAttrNames": names_json }).to_string();
                    write_resp(
                        stream,
                        200,
                        "application/json",
                        if head_only { b"" } else { body.as_bytes() },
                    )?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "GETSNAPSHOTDIFF" => {
            let old_name = query_param_ci(query, "oldsnapshotname").unwrap_or_default();
            let name = query_param_ci(query, "snapshotname").unwrap_or_default();
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match nn.get_snapshot_diff_report(&fs_path, &old_name, &name) {
                Ok(report) => {
                    let body = snapshot_diff_report_json(&report);
                    write_text(stream, "application/json", &body, head_only)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "GETSNAPSHOTDIFFLISTING" => {
            let old_name = query_param_ci(query, "oldsnapshotname").unwrap_or_default();
            let name = query_param_ci(query, "snapshotname").unwrap_or_default();
            let start_path = query_param_ci(query, "snapshotdiffstartpath").unwrap_or_default();
            let index = query_param_ci(query, "snapshotdiffindex")
                .and_then(|v| v.parse::<i32>().ok())
                .unwrap_or(-1);
            let cursor = hdfs_proto::vendor::hadoop::hdfs::SnapshotDiffReportCursorProto {
                start_path: start_path.into_bytes(),
                index,
            };
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match nn.get_snapshot_diff_report_listing(&fs_path, &old_name, &name, Some(&cursor)) {
                Ok(listing) => {
                    let body = snapshot_diff_listing_json(&listing);
                    write_text(stream, "application/json", &body, head_only)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "GETSNAPSHOTTABLEDIRECTORYLIST" => {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match nn.get_snapshottable_dir_listing() {
                Ok(list) => {
                    let started_ms = nn.started_ms();
                    let body = snapshottable_dir_list_json(&list, started_ms);
                    write_text(stream, "application/json", &body, head_only)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "GETSNAPSHOTLIST" => {
            let guard = service.read().unwrap_or_else(|err| err.into_inner());
            let nn = guard.namesystem_read();
            match nn.get_snapshot_listing(&fs_path) {
                Ok(list) => {
                    let started_ms = nn.started_ms();
                    let body = snapshot_list_json(&list, started_ms);
                    write_text(stream, "application/json", &body, head_only)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        _ => write_webhdfs_error(
            stream,
            400,
            "UnsupportedOperationException",
            "java.lang.UnsupportedOperationException",
            &format!("Unsupported WebHDFS GET operation: {op_upper}"),
        ),
    }
}

fn handle_put<C: FailoverController>(
    stream: &mut TcpStream,
    service: &RwLock<Service<C>>,
    path: &str,
    query: &str,
) -> Result<bool, HdfsError> {
    let op = query_param_ci(query, "op").unwrap_or_default();
    let op_upper = op.to_ascii_uppercase();
    if op_upper.is_empty() {
        return write_webhdfs_error(
            stream,
            400,
            "IllegalArgumentException",
            "java.lang.IllegalArgumentException",
            "Missing required WebHDFS op parameter",
        );
    }
    let fs_path = webhdfs_path(path);
    let caller = match resolve_caller(service, query) {
        Ok(u) => u,
        Err(err) => return write_webhdfs_hdfs_error(stream, &err),
    };

    match op_upper.as_str() {
        "CREATE" => {
            let noredirect = parse_bool_param(query, "noredirect", false);
            let excluded = parse_excluded_datanodes(query);
            let nn_rpc = http_rpc_addr();
            let redirect_res: Result<Option<(String, u32)>, HdfsError> =
                crate::ha::run_write_op(service, |nn| {
                    let size = query_param_ci(query, "blocksize")
                        .and_then(|v| v.parse::<u64>().ok())
                        .filter(|v| *v > 0)
                        .unwrap_or_else(|| nn.default_webhdfs_block_size());
                    Ok((
                        nn.choose_webhdfs_datanode_for_write_sized(&excluded, size),
                        Vec::new(),
                    ))
                });
            match redirect_res {
                Ok(Some((host, info_port))) => {
                    let mut params = vec![
                        "op=CREATE".to_string(),
                        format!("namenoderpcaddress={}", url_encode_query(&nn_rpc)),
                    ];
                    for key in [
                        "overwrite",
                        "blocksize",
                        "replication",
                        "permission",
                        "unmaskedpermission",
                        "buffersize",
                        "createparent",
                        "createflag",
                    ] {
                        if let Some(val) = query_param_ci(query, key).filter(|v| !v.is_empty()) {
                            params.push(format!("{key}={}", url_encode_query(&val)));
                        }
                    }
                    append_auth_redirect_params(&mut params, query, &caller);
                    let location = format!(
                        "http://{host}:{info_port}/webhdfs/v1{}?{}",
                        url_encode_path(&fs_path),
                        params.join("&")
                    );
                    write_redirect_or_location(stream, &location, noredirect, false)
                }
                Ok(None) => write_webhdfs_error(
                    stream,
                    403,
                    "IOException",
                    "java.io.IOException",
                    "No live DataNodes available for WebHDFS CREATE",
                ),
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "MKDIRS" => {
            let mode = match query_param_ci(query, "permission") {
                Some(raw) if !raw.is_empty() => match u16::from_str_radix(&raw, 8) {
                    Ok(m) => m & 0o777,
                    Err(_) => {
                        return write_webhdfs_error(
                            stream,
                            400,
                            "IllegalArgumentException",
                            "java.lang.IllegalArgumentException",
                            &format!("Invalid octal permission: {raw}"),
                        )
                    }
                },
                _ => 0o755,
            };
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.mkdirs(&fs_path, mode)?;
                Ok(((), edits))
            }) {
                Ok(()) => write_text(stream, "application/json", "{\"boolean\":true}", false),
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "CREATESYMLINK" => {
            let Some(destination) = query_param_ci(query, "destination").filter(|v| !v.is_empty())
            else {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "CREATESYMLINK requires destination parameter",
                );
            };
            let create_parent = parse_bool_param(query, "createparent", false);
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.create_symlink(&destination, &fs_path, 0o777, create_parent)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "RENAME" => {
            let Some(dest) = query_param_ci(query, "destination").filter(|v| !v.is_empty()) else {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "RENAME requires destination parameter",
                );
            };
            let options_raw = query_param_ci(query, "renameoptions").unwrap_or_default();
            let has_options = !options_raw.trim().is_empty();
            let overwrite = options_raw
                .split(',')
                .any(|tok| tok.trim().eq_ignore_ascii_case("OVERWRITE"));
            if has_options {
                match crate::ha::run_write_op(service, |nn| {
                    let edits = nn.rename(&fs_path, &dest, overwrite, true)?;
                    Ok(((), edits))
                }) {
                    Ok(()) => {
                        write_resp(stream, 200, "application/octet-stream", b"")?;
                        Ok(true)
                    }
                    Err(err) => write_webhdfs_hdfs_error(stream, &err),
                }
            } else {
                match crate::ha::run_write_op(service, |nn| {
                    match nn.rename(&fs_path, &dest, false, false) {
                        Ok(edits) => Ok((true, edits)),
                        Err(HdfsError::NotFound(_) | HdfsError::AlreadyExists(_)) => {
                            Ok((false, Vec::new()))
                        }
                        Err(err) => Err(err),
                    }
                }) {
                    Ok(ok) => write_text(
                        stream,
                        "application/json",
                        &format!("{{\"boolean\":{ok}}}"),
                        false,
                    ),
                    Err(err) => write_webhdfs_hdfs_error(stream, &err),
                }
            }
        }
        "SETREPLICATION" => {
            let rep = match query_param_ci(query, "replication") {
                Some(raw) if !raw.is_empty() => match raw.parse::<u32>() {
                    Ok(v) if v >= 1 => v,
                    _ => {
                        return write_webhdfs_error(
                            stream,
                            400,
                            "IllegalArgumentException",
                            "java.lang.IllegalArgumentException",
                            &format!("Invalid replication: {raw}"),
                        )
                    }
                },
                _ => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        "SETREPLICATION requires replication parameter",
                    )
                }
            };
            match crate::ha::run_write_op(service, |nn| nn.set_replication(&fs_path, rep)) {
                Ok(ok) => write_text(
                    stream,
                    "application/json",
                    &format!("{{\"boolean\":{ok}}}"),
                    false,
                ),
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "SETOWNER" => {
            let owner = query_param_ci(query, "owner").filter(|v| !v.is_empty());
            let group = query_param_ci(query, "group").filter(|v| !v.is_empty());
            if owner.is_none() && group.is_none() {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "Both owner and group are empty.",
                );
            }
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.set_owner(&fs_path, owner.as_deref(), group.as_deref())?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "SETPERMISSION" => {
            let mode = match query_param_ci(query, "permission") {
                Some(raw) if !raw.is_empty() => match u16::from_str_radix(&raw, 8) {
                    Ok(m) => m & 0o777,
                    Err(_) => {
                        return write_webhdfs_error(
                            stream,
                            400,
                            "IllegalArgumentException",
                            "java.lang.IllegalArgumentException",
                            &format!("Invalid octal permission: {raw}"),
                        )
                    }
                },
                _ => 0o755,
            };
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.set_permission(&fs_path, mode)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "SETQUOTA" => {
            let ns_quota = match parse_optional_i64(query, "namespacequota") {
                Ok(v) => v.unwrap_or(-1),
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    )
                }
            };
            let ss_quota = match parse_optional_i64(query, "storagespacequota") {
                Ok(v) => v.unwrap_or(-1),
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    )
                }
            };
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.set_quota(&fs_path, ns_quota, ss_quota, None)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "SETQUOTABYSTORAGETYPE" => {
            let ss_quota = match parse_optional_i64(query, "storagespacequota") {
                Ok(Some(v)) => v,
                Ok(None) => crate::quota::QUOTA_RESET,
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    )
                }
            };
            let Some(st_raw) = query_param_ci(query, "storagetype").filter(|v| !v.is_empty())
            else {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "SETQUOTABYSTORAGETYPE requires storagetype parameter",
                );
            };
            let Some(st_id) = parse_storage_type_id(&st_raw) else {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    &format!("Invalid storage type: {st_raw}"),
                );
            };
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.set_quota(
                    &fs_path,
                    crate::quota::QUOTA_DONT_SET,
                    ss_quota,
                    Some(st_id),
                )?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "RENEWDELEGATIONTOKEN" => {
            let Some(tok_str) = query_param_ci(query, "token").filter(|v| !v.is_empty()) else {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "RENEWDELEGATIONTOKEN requires token parameter",
                );
            };
            let proto = match decode_token_url_string(&tok_str) {
                Ok(p) => p,
                Err(err) => return write_webhdfs_hdfs_error(stream, &err),
            };
            match crate::ha::run_write_op(service, |nn| nn.renew_delegation_token(&proto)) {
                Ok(expiry) => write_text(
                    stream,
                    "application/json",
                    &format!("{{\"long\":{expiry}}}"),
                    false,
                ),
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "CANCELDELEGATIONTOKEN" => {
            let Some(tok_str) = query_param_ci(query, "token").filter(|v| !v.is_empty()) else {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "CANCELDELEGATIONTOKEN requires token parameter",
                );
            };
            let proto = match decode_token_url_string(&tok_str) {
                Ok(p) => p,
                Err(err) => return write_webhdfs_hdfs_error(stream, &err),
            };
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.cancel_delegation_token(&proto)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "SETTIMES" => {
            let mtime = match parse_optional_i64(query, "modificationtime") {
                Ok(v) => v.unwrap_or(-1),
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    )
                }
            };
            let atime = match parse_optional_i64(query, "accesstime") {
                Ok(v) => v.unwrap_or(-1),
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    )
                }
            };
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.set_times(&fs_path, mtime, atime)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "SETACL" => {
            let Some(spec_raw) = query_param_ci(query, "aclspec").filter(|v| !v.is_empty()) else {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "SETACL requires aclspec parameter",
                );
            };
            let entries = match parse_acl_spec(&spec_raw, true) {
                Ok(e) => e,
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    )
                }
            };
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.set_acl(&fs_path, &entries)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "MODIFYACLENTRIES" => {
            let Some(spec_raw) = query_param_ci(query, "aclspec").filter(|v| !v.is_empty()) else {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "MODIFYACLENTRIES requires aclspec parameter",
                );
            };
            let entries = match parse_acl_spec(&spec_raw, true) {
                Ok(e) => e,
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    )
                }
            };
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.modify_acl_entries(&fs_path, &entries)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "REMOVEACLENTRIES" => {
            let Some(spec_raw) = query_param_ci(query, "aclspec").filter(|v| !v.is_empty()) else {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "REMOVEACLENTRIES requires aclspec parameter",
                );
            };
            let entries = match parse_acl_spec(&spec_raw, false) {
                Ok(e) => e,
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    )
                }
            };
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.remove_acl_entries(&fs_path, &entries)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "REMOVEDEFAULTACL" => {
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.remove_default_acl(&fs_path)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "REMOVEACL" => {
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.remove_acl(&fs_path)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "SETXATTR" => {
            let Some(raw_name) = query_param_ci(query, "xattr.name").filter(|s| !s.is_empty())
            else {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "Missing required parameter: xattr.name",
                );
            };
            let (ns, name) = match parse_xattr_prefixed_name(&raw_name) {
                Ok(v) => v,
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    );
                }
            };
            let value = match query_param_ci(query, "xattr.value") {
                Some(raw) => match decode_xattr_value(&raw) {
                    Ok(v) => Some(v),
                    Err(msg) => {
                        return write_webhdfs_error(
                            stream,
                            400,
                            "IOException",
                            "java.io.IOException",
                            &msg,
                        );
                    }
                },
                None => None,
            };
            let flag = match parse_xattr_flag(query_param_ci(query, "flag").as_deref()) {
                Ok(f) => f,
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    );
                }
            };
            let proto = hdfs_proto::vendor::hadoop::hdfs::XAttrProto {
                namespace: ns,
                name,
                value,
            };
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.set_xattr(&fs_path, &proto, flag)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "REMOVEXATTR" => {
            let Some(raw_name) = query_param_ci(query, "xattr.name").filter(|s| !s.is_empty())
            else {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "Missing required parameter: xattr.name",
                );
            };
            let (ns, name) = match parse_xattr_prefixed_name(&raw_name) {
                Ok(v) => v,
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    );
                }
            };
            let proto = hdfs_proto::vendor::hadoop::hdfs::XAttrProto {
                namespace: ns,
                name,
                value: None,
            };
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.remove_xattr(&fs_path, &proto)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "ALLOWSNAPSHOT" => match crate::ha::run_write_op(service, |nn| {
            let edits = nn.allow_snapshot(&fs_path)?;
            Ok(((), edits))
        }) {
            Ok(()) => {
                write_resp(stream, 200, "application/octet-stream", b"")?;
                Ok(true)
            }
            Err(err) => write_webhdfs_hdfs_error(stream, &err),
        },
        "DISALLOWSNAPSHOT" => match crate::ha::run_write_op(service, |nn| {
            let edits = nn.disallow_snapshot(&fs_path)?;
            Ok(((), edits))
        }) {
            Ok(()) => {
                write_resp(stream, 200, "application/octet-stream", b"")?;
                Ok(true)
            }
            Err(err) => write_webhdfs_hdfs_error(stream, &err),
        },
        "CREATESNAPSHOT" => {
            let name = query_param_ci(query, "snapshotname").filter(|v| !v.is_empty());
            match crate::ha::run_write_op(service, |nn| {
                let (snapshot_path, edits) = nn.create_snapshot(&fs_path, name.as_deref())?;
                Ok((snapshot_path, edits))
            }) {
                Ok(snapshot_path) => write_text(
                    stream,
                    "application/json",
                    &format!("{{\"Path\":\"{}\"}}", json_escape(&snapshot_path)),
                    false,
                ),
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "RENAMESNAPSHOT" => {
            let old_name = query_param_ci(query, "oldsnapshotname").unwrap_or_default();
            let name = query_param_ci(query, "snapshotname").unwrap_or_default();
            if old_name.is_empty() || name.is_empty() {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "RENAMESNAPSHOT requires oldsnapshotname and snapshotname",
                );
            }
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.rename_snapshot(&fs_path, &old_name, &name)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "SETSTORAGEPOLICY" => {
            let policy = query_param_ci(query, "storagepolicy").unwrap_or_default();
            if policy.is_empty() {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "Storage policy name is empty.",
                );
            }
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.set_storage_policy(&fs_path, &policy)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "SATISFYSTORAGEPOLICY" => {
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.satisfy_storage_policy(&fs_path)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "ENABLEECPOLICY" | "DISABLEECPOLICY" | "SETECPOLICY" => {
            let Some(policy) = query_param_ci(query, "ecpolicy").filter(|p| !p.is_empty()) else {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    &format!("Required param ecpolicy for op: {op_upper} is null or empty"),
                );
            };
            match crate::ha::run_write_op(service, |nn| {
                let edits = match op_upper.as_str() {
                    "ENABLEECPOLICY" => nn.enable_erasure_coding_policy(&policy)?,
                    "DISABLEECPOLICY" => nn.disable_erasure_coding_policy(&policy)?,
                    _ => nn.set_erasure_coding_policy(&fs_path, Some(&policy))?,
                };
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        _ => write_webhdfs_error(
            stream,
            400,
            "UnsupportedOperationException",
            "java.lang.UnsupportedOperationException",
            &format!("Unsupported WebHDFS PUT operation: {op_upper}"),
        ),
    }
}

fn handle_post<C: FailoverController>(
    stream: &mut TcpStream,
    service: &RwLock<Service<C>>,
    path: &str,
    query: &str,
) -> Result<bool, HdfsError> {
    let op = query_param_ci(query, "op").unwrap_or_default();
    let op_upper = op.to_ascii_uppercase();
    if op_upper.is_empty() {
        return write_webhdfs_error(
            stream,
            400,
            "IllegalArgumentException",
            "java.lang.IllegalArgumentException",
            "Missing required WebHDFS op parameter",
        );
    }
    let fs_path = webhdfs_path(path);
    let caller = match resolve_caller(service, query) {
        Ok(u) => u,
        Err(err) => return write_webhdfs_hdfs_error(stream, &err),
    };

    match op_upper.as_str() {
        "APPEND" => {
            let noredirect = parse_bool_param(query, "noredirect", false);
            let excluded = parse_excluded_datanodes(query);
            let nn_rpc = http_rpc_addr();
            let redirect_res: Result<Option<(String, u32)>, HdfsError> =
                crate::ha::run_write_op(service, |nn| {
                    let Some(st) = web_ui_status(nn, &fs_path)? else {
                        return Err(HdfsError::NotFound(fs_path.clone()));
                    };
                    if st.kind == "DIRECTORY" {
                        return Err(HdfsError::NotFound(format!(
                            "Path is not a file: {fs_path}"
                        )));
                    }
                    Ok((
                        nn.choose_webhdfs_datanode(&fs_path, None, &excluded)
                            .or_else(|| nn.choose_webhdfs_datanode_for_write(&excluded)),
                        Vec::new(),
                    ))
                });
            match redirect_res {
                Ok(Some((host, info_port))) => {
                    let mut params = vec![
                        "op=APPEND".to_string(),
                        format!("namenoderpcaddress={}", url_encode_query(&nn_rpc)),
                    ];
                    if let Some(bs) = query_param_ci(query, "buffersize").filter(|v| !v.is_empty())
                    {
                        params.push(format!("buffersize={}", url_encode_query(&bs)));
                    }
                    append_auth_redirect_params(&mut params, query, &caller);
                    let location = format!(
                        "http://{host}:{info_port}/webhdfs/v1{}?{}",
                        url_encode_path(&fs_path),
                        params.join("&")
                    );
                    write_redirect_or_location(stream, &location, noredirect, false)
                }
                Ok(None) => write_webhdfs_error(
                    stream,
                    403,
                    "IOException",
                    "java.io.IOException",
                    "No live DataNodes available for WebHDFS APPEND",
                ),
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "CONCAT" => {
            let Some(raw_sources) = query_param_ci(query, "sources").filter(|v| !v.is_empty())
            else {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "CONCAT requires sources parameter",
                );
            };
            let sources: Vec<String> = raw_sources
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            if sources.is_empty() {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "CONCAT requires at least one source path",
                );
            }
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.concat(&fs_path, &sources)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "TRUNCATE" => {
            let new_length = match parse_optional_u64(query, "newlength") {
                Ok(Some(v)) => v,
                Ok(None) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        "TRUNCATE requires newlength parameter",
                    )
                }
                Err(msg) => {
                    return write_webhdfs_error(
                        stream,
                        400,
                        "IllegalArgumentException",
                        "java.lang.IllegalArgumentException",
                        &msg,
                    )
                }
            };
            let client = format!("WebHDFS_{caller}");
            match crate::ha::run_write_op(service, |nn| {
                nn.truncate(&fs_path, new_length, &client, "127.0.0.1")
            }) {
                Ok(ready) => write_text(
                    stream,
                    "application/json",
                    &format!("{{\"boolean\":{ready}}}"),
                    false,
                ),
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "UNSETSTORAGEPOLICY" => {
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.unset_storage_policy(&fs_path)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "UNSETECPOLICY" => {
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.unset_erasure_coding_policy(&fs_path)?;
                Ok(((), edits))
            }) {
                Ok(()) => write_empty_ok(stream),
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        _ => write_webhdfs_error(
            stream,
            400,
            "UnsupportedOperationException",
            "java.lang.UnsupportedOperationException",
            &format!("Unsupported WebHDFS POST operation: {op_upper}"),
        ),
    }
}

fn handle_delete<C: FailoverController>(
    stream: &mut TcpStream,
    service: &RwLock<Service<C>>,
    path: &str,
    query: &str,
) -> Result<bool, HdfsError> {
    let op = query_param_ci(query, "op").unwrap_or_default();
    let op_upper = op.to_ascii_uppercase();
    if op_upper.is_empty() {
        return write_webhdfs_error(
            stream,
            400,
            "IllegalArgumentException",
            "java.lang.IllegalArgumentException",
            "Missing required WebHDFS op parameter",
        );
    }
    let fs_path = webhdfs_path(path);
    if let Err(err) = resolve_caller(service, query) {
        return write_webhdfs_hdfs_error(stream, &err);
    }

    match op_upper.as_str() {
        "DELETE" => {
            let recursive = parse_bool_param(query, "recursive", false);
            match crate::ha::run_write_op(service, |nn| nn.delete(&fs_path, recursive)) {
                Ok(ok) => write_text(
                    stream,
                    "application/json",
                    &format!("{{\"boolean\":{ok}}}"),
                    false,
                ),
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        "DELETESNAPSHOT" => {
            let Some(name) = query_param_ci(query, "snapshotname").filter(|v| !v.is_empty()) else {
                return write_webhdfs_error(
                    stream,
                    400,
                    "IllegalArgumentException",
                    "java.lang.IllegalArgumentException",
                    "DELETESNAPSHOT requires snapshotname",
                );
            };
            match crate::ha::run_write_op(service, |nn| {
                let edits = nn.delete_snapshot(&fs_path, &name)?;
                Ok(((), edits))
            }) {
                Ok(()) => {
                    write_resp(stream, 200, "application/octet-stream", b"")?;
                    Ok(true)
                }
                Err(err) => write_webhdfs_hdfs_error(stream, &err),
            }
        }
        _ => write_webhdfs_error(
            stream,
            400,
            "UnsupportedOperationException",
            "java.lang.UnsupportedOperationException",
            &format!("Unsupported WebHDFS DELETE operation: {op_upper}"),
        ),
    }
}

fn write_redirect_or_location(
    stream: &mut TcpStream,
    location: &str,
    noredirect: bool,
    head_only: bool,
) -> Result<bool, HdfsError> {
    if noredirect {
        write_text(
            stream,
            "application/json",
            &format!("{{\"Location\":\"{}\"}}", json_escape(location)),
            head_only,
        )
    } else {
        write_temp_redirect(stream, location)?;
        Ok(true)
    }
}

fn write_temp_redirect(stream: &mut TcpStream, location: &str) -> Result<(), HdfsError> {
    let conn = crate::http::http_connection_header();
    let header = format!(
        "HTTP/1.1 307 Temporary Redirect\r\nLocation: {location}\r\nContent-Type: application/octet-stream\r\nContent-Length: 0\r\nConnection: {conn}\r\n\r\n"
    );
    stream
        .write_all(header.as_bytes())
        .map_err(|err| HdfsError::Protocol(err.to_string()))
}

/// Hadoop's Response.ok().build() has no content type (UNSETECPOLICY).
fn write_empty_ok(stream: &mut TcpStream) -> Result<bool, HdfsError> {
    let conn = crate::http::http_connection_header();
    let header = format!("HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: {conn}\r\n\r\n");
    stream
        .write_all(header.as_bytes())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(true)
}

fn write_webhdfs_error(
    stream: &mut TcpStream,
    status: u16,
    exception: &str,
    java_class: &str,
    message: &str,
) -> Result<bool, HdfsError> {
    let body = format!(
        "{{\"RemoteException\":{{\"exception\":\"{}\",\"javaClassName\":\"{}\",\"message\":\"{}\"}}}}",
        json_escape(exception),
        json_escape(java_class),
        json_escape(message)
    );
    write_resp(stream, status, "application/json", body.as_bytes())?;
    Ok(true)
}

fn write_webhdfs_hdfs_error(stream: &mut TcpStream, err: &HdfsError) -> Result<bool, HdfsError> {
    let msg = err.to_string();
    match err {
        HdfsError::NotFound(_) => write_webhdfs_error(
            stream,
            404,
            "FileNotFoundException",
            "java.io.FileNotFoundException",
            &msg,
        ),
        HdfsError::InvalidArgument(_) => write_webhdfs_error(
            stream,
            400,
            "IllegalArgumentException",
            "java.lang.IllegalArgumentException",
            &msg,
        ),
        HdfsError::AlreadyExists(_) => write_webhdfs_error(
            stream,
            403,
            "FileAlreadyExistsException",
            "org.apache.hadoop.fs.FileAlreadyExistsException",
            &msg,
        ),
        HdfsError::Protocol(text) if text.contains("standby") => write_webhdfs_error(
            stream,
            403,
            "StandbyException",
            "org.apache.hadoop.ipc.StandbyException",
            text,
        ),
        HdfsError::Protocol(text) if text.contains("safe mode") => write_webhdfs_error(
            stream,
            403,
            "SafeModeException",
            "org.apache.hadoop.hdfs.server.namenode.SafeModeException",
            text,
        ),
        HdfsError::Protocol(text)
            if text.contains("Permission denied")
                || text.contains("AccessControlException")
                || text.contains("superuser") =>
        {
            write_webhdfs_error(
                stream,
                403,
                "AccessControlException",
                "org.apache.hadoop.security.AccessControlException",
                text,
            )
        }
        HdfsError::Remote { class, message } => {
            let simple = class.rsplit('.').next().unwrap_or(class.as_str());
            let code = match simple {
                "FileNotFoundException" => 404,
                "IllegalArgumentException"
                | "HadoopIllegalArgumentException"
                | "UnsupportedOperationException" => 400,
                _ => 403,
            };
            write_webhdfs_error(stream, code, simple, class, message)
        }
        _ => write_webhdfs_error(stream, 403, "IOException", "java.io.IOException", &msg),
    }
}

fn wall_stamp(started_ms: u64, stamp: u64) -> u64 {
    if stamp == 0 || stamp > 1_000_000_000_000 {
        stamp
    } else {
        started_ms.saturating_add(stamp)
    }
}

fn bytes_text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn snapshot_dir_status_json(
    status: &hdfs_proto::vendor::hadoop::hdfs::HdfsFileStatusProto,
    started_ms: u64,
) -> String {
    let flags = status.flags.unwrap_or(0);
    let acl_field = if flags & 0x01 != 0 {
        ",\"aclBit\":true"
    } else {
        ""
    };
    let enc_field = if flags & 0x02 != 0 {
        ",\"encBit\":true"
    } else {
        ""
    };
    let snap_field = if flags & 0x08 != 0 {
        ",\"snapshotEnabled\":true"
    } else {
        ""
    };
    let kind = match status.file_type {
        2 => "FILE",
        3 => "SYMLINK",
        _ => "DIRECTORY",
    };
    format!(
        "{{\"accessTime\":{}{acl_field},\"blockSize\":{},\"childrenNum\":{}{enc_field},\"fileId\":{},\"group\":\"{}\",\"length\":{},\"modificationTime\":{},\"owner\":\"{}\",\"pathSuffix\":\"{}\",\"permission\":\"{:o}\",\"replication\":{}{snap_field},\"storagePolicy\":{},\"type\":\"{kind}\"}}",
        wall_stamp(started_ms, status.access_time),
        status.blocksize.unwrap_or(0),
        status.children_num.unwrap_or(-1),
        status.file_id.unwrap_or(0),
        json_escape(&status.group),
        status.length,
        wall_stamp(started_ms, status.modification_time),
        json_escape(&status.owner),
        json_escape(&bytes_text(&status.path)),
        status.permission.perm & 0o7777,
        status.block_replication.unwrap_or(0),
        status.storage_policy.unwrap_or(0),
    )
}

fn snapshottable_dir_list_json(
    list: &hdfs_proto::vendor::hadoop::hdfs::SnapshottableDirectoryListingProto,
    started_ms: u64,
) -> String {
    let mut items = Vec::new();
    for item in &list.snapshottable_dir_listing {
        items.push(format!(
            "{{\"dirStatus\":{},\"parentFullPath\":\"{}\",\"snapshotNumber\":{},\"snapshotQuota\":{}}}",
            snapshot_dir_status_json(&item.dir_status, started_ms),
            json_escape(&bytes_text(&item.parent_fullpath)),
            item.snapshot_number,
            item.snapshot_quota,
        ));
    }
    format!("{{\"SnapshottableDirectoryList\":[{}]}}", items.join(","))
}

fn snapshot_list_json(
    list: &hdfs_proto::vendor::hadoop::hdfs::SnapshotListingProto,
    started_ms: u64,
) -> String {
    let mut items = Vec::new();
    for item in &list.snapshot_listing {
        let parent = bytes_text(&item.parent_fullpath);
        let root = parent
            .strip_suffix("/.snapshot")
            .map(|s| if s.is_empty() { "/" } else { s })
            .unwrap_or(parent.as_str());
        let root = if root.is_empty() { "/" } else { root };
        let local = bytes_text(&item.dir_status.path);
        let full = if root == "/" {
            format!("/.snapshot/{local}")
        } else {
            format!("{root}/.snapshot/{local}")
        };
        items.push(format!(
            "{{\"deletionStatus\":\"{}\",\"dirStatus\":{},\"fullPath\":\"{}\",\"snapshotID\":{}}}",
            if item.is_deleted { "DELETED" } else { "ACTIVE" },
            snapshot_dir_status_json(&item.dir_status, started_ms),
            json_escape(&full),
            item.snapshot_id,
        ));
    }
    format!("{{\"SnapshotList\":[{}]}}", items.join(","))
}

fn snapshot_diff_report_json(
    report: &hdfs_proto::vendor::hadoop::hdfs::SnapshotDiffReportProto,
) -> String {
    let mut items = Vec::new();
    for entry in &report.diff_report_entries {
        let mut fields = vec![format!(
            "\"sourcePath\":\"{}\"",
            json_escape(&bytes_text(&entry.fullpath))
        )];
        if let Some(target) = entry.target_path.as_deref() {
            fields.push(format!(
                "\"targetPath\":\"{}\"",
                json_escape(&bytes_text(target))
            ));
        }
        fields.push(format!(
            "\"type\":\"{}\"",
            json_escape(&entry.modification_label)
        ));
        fields.sort();
        items.push(format!("{{{}}}", fields.join(",")));
    }
    format!(
        "{{\"SnapshotDiffReport\":{{\"diffList\":[{}],\"fromSnapshot\":\"{}\",\"snapshotRoot\":\"{}\",\"toSnapshot\":\"{}\"}}}}",
        items.join(","),
        json_escape(&report.from_snapshot),
        json_escape(&report.snapshot_root),
        json_escape(&report.to_snapshot),
    )
}

fn snapshot_diff_listing_entry_json(
    entry: &hdfs_proto::vendor::hadoop::hdfs::SnapshotDiffReportListingEntryProto,
) -> String {
    let mut fields = vec![
        format!("\"dirId\":{}", entry.dir_id),
        format!("\"fileId\":{}", entry.file_id.unwrap_or(0)),
        format!("\"isReference\":{}", entry.is_reference),
        format!(
            "\"sourcePath\":\"{}\"",
            json_escape(&bytes_text(&entry.fullpath))
        ),
    ];
    if let Some(target) = entry.target_path.as_deref() {
        fields.push(format!(
            "\"targetPath\":\"{}\"",
            json_escape(&bytes_text(target))
        ));
    }
    fields.sort();
    format!("{{{}}}", fields.join(","))
}

fn snapshot_diff_listing_json(
    listing: &hdfs_proto::vendor::hadoop::hdfs::SnapshotDiffReportListingProto,
) -> String {
    let join =
        |entries: &[hdfs_proto::vendor::hadoop::hdfs::SnapshotDiffReportListingEntryProto]| {
            entries
                .iter()
                .map(snapshot_diff_listing_entry_json)
                .collect::<Vec<_>>()
                .join(",")
        };
    let (last_path, last_index) = match listing.cursor.as_ref() {
        Some(cursor) => (bytes_text(&cursor.start_path), cursor.index),
        None => (String::new(), -1),
    };
    format!(
        "{{\"SnapshotDiffReportListing\":{{\"createList\":[{}],\"deleteList\":[{}],\"isFromEarlier\":{},\"lastIndex\":{},\"lastPath\":\"{}\",\"modifyList\":[{}]}}}}",
        join(&listing.created_entries),
        join(&listing.deleted_entries),
        listing.is_from_earlier,
        last_index,
        json_escape(&last_path),
        join(&listing.modified_entries),
    )
}

fn node_ui_status(node: &crate::namespace::Node, path: &str, children: u64) -> UiStatus {
    let kind = match node.kind {
        crate::namespace::Kind::Directory => "DIRECTORY",
        crate::namespace::Kind::File => "FILE",
        crate::namespace::Kind::Symlink => "SYMLINK",
    };
    let suffix = path.rsplit('/').next().unwrap_or("").to_string();
    UiStatus {
        path_suffix: if path == "/" { String::new() } else { suffix },
        kind,
        length: node.blocks.iter().map(|block| block.num_bytes).sum(),
        replication: node.replication,
        block_size: node.block_size,
        mode: node.mode,
        owner: node.user.clone(),
        group: node.group.clone(),
        mtime: node.mtime,
        atime: node.atime,
        file_id: node.id,
        children,
        storage_policy: if node.kind == crate::namespace::Kind::Symlink {
            0
        } else {
            node.storage_policy as u8
        },
        symlink: if node.kind == crate::namespace::Kind::Symlink {
            Some(node.target.clone())
        } else {
            None
        },
        has_acl: !node.acls.is_empty(),
        is_encrypted: node.xattrs.iter().any(|x| {
            x.namespace == crate::xattr::NS_RAW
                && x.name == crate::encryption::CRYPTO_XATTR_FILE_ENCRYPTION_INFO_NAME
        }),
    }
}

/// File status that also resolves Hadoop \`.snapshot\` paths, like RPC getFileInfo.
fn web_ui_status(nn: &NameNodeProcess, path: &str) -> Result<Option<UiStatus>, HdfsError> {
    if let Some(resolved) = crate::snapshot::resolve_snapshot_path(nn.namespace(), path)? {
        let (node, children) = match resolved {
            crate::snapshot::ResolvedSnapshot::DotSnapshotDir {
                root_node,
                snapshots,
            } => (root_node, snapshots.len() as u64),
            crate::snapshot::ResolvedSnapshot::Node(snap) => {
                let children = snap.children.len() as u64;
                (snap.to_temp_node(), children)
            }
        };
        return Ok(Some(node_ui_status(&node, path, children)));
    }
    nn.ui_status(path)
}

/// Directory listing that also resolves Hadoop \`.snapshot\` paths, like RPC getListing.
fn web_ui_listing(nn: &NameNodeProcess, path: &str) -> Result<Vec<UiStatus>, HdfsError> {
    let ns = nn.namespace();
    if let Some(resolved) = crate::snapshot::resolve_snapshot_path(ns, path)? {
        let mut out = Vec::new();
        match resolved {
            crate::snapshot::ResolvedSnapshot::DotSnapshotDir {
                mut root_node,
                snapshots,
            } => {
                // Avoid copying every snapshot into each listing entry.
                root_node.snapshots.clear();
                for snap in snapshots {
                    let mut node = root_node.clone();
                    node.name = snap.name.clone();
                    node.mode = snap.mode;
                    node.mtime = snap.mtime;
                    node.user = snap.user;
                    node.group = snap.group;
                    let mut status = node_ui_status(&node, &snap.name, 0);
                    status.path_suffix = node.name.clone();
                    out.push(status);
                }
            }
            crate::snapshot::ResolvedSnapshot::Node(snap) => {
                if snap.kind == crate::namespace::Kind::Directory {
                    for child_name in &snap.children {
                        let child_path = format!("{}/{child_name}", path.trim_end_matches('/'));
                        if let Some(crate::snapshot::ResolvedSnapshot::Node(child)) =
                            crate::snapshot::resolve_snapshot_path(ns, &child_path)?
                        {
                            let children = child.children.len() as u64;
                            let mut status =
                                node_ui_status(&child.to_temp_node(), child_name, children);
                            status.path_suffix = child_name.clone();
                            out.push(status);
                        }
                    }
                }
            }
        }
        return Ok(out);
    }
    nn.ui_listing(path)
}

fn file_status_json(item: &UiStatus, started_ms: u64) -> String {
    let acl_field = if item.has_acl { ",\"aclBit\":true" } else { "" };
    let enc_field = if item.is_encrypted {
        ",\"encBit\":true"
    } else {
        ""
    };
    let symlink_field = match item.symlink.as_deref() {
        Some(target) => format!(",\"symlink\":\"{}\"", json_escape(target)),
        None => String::new(),
    };
    format!(
        "{{\"accessTime\":{}{acl_field},\"blockSize\":{},\"childrenNum\":{}{enc_field},\"fileId\":{},\"group\":\"{}\",\"length\":{},\"modificationTime\":{},\"owner\":\"{}\",\"pathSuffix\":\"{}\",\"permission\":\"{:o}\",\"replication\":{},\"storagePolicy\":{}{},\"type\":\"{}\"}}",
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
        item.storage_policy,
        symlink_field,
        item.kind
    )
}

fn file_statuses_json(list: &[UiStatus], started_ms: u64) -> String {
    let mut body = String::from("{\"FileStatuses\":{\"FileStatus\":[");
    for (index, item) in list.iter().enumerate() {
        if index > 0 {
            body.push(',');
        }
        body.push_str(&file_status_json(item, started_ms));
    }
    body.push_str("]}}");
    body
}

fn trash_file_status_json(path: &str, item: &UiStatus, started_ms: u64) -> String {
    format!(
        "{{\"access_time\":{},\"block_replication\":{},\"blocksize\":{},\"group\":\"{}\",\"isdir\":{},\"length\":{},\"modification_time\":{},\"owner\":\"{}\",\"path\":\"{}\",\"permission\":\"{:o}\"}}",
        wall_stamp(started_ms, item.atime),
        item.replication,
        item.block_size,
        json_escape(&item.group),
        item.kind == "DIRECTORY",
        item.length,
        wall_stamp(started_ms, item.mtime),
        json_escape(&item.owner),
        json_escape(path),
        item.mode,
    )
}

fn located_blocks_json(
    nn: &NameNodeProcess,
    path: &str,
    offset: u64,
    length: u64,
) -> Result<String, HdfsError> {
    if nn.get_file_info(path)?.is_none() {
        return Err(HdfsError::NotFound(format!("File does not exist: {path}")));
    }
    let view = nn.reader_block_locations(path)?;
    let blocks = &view.blocks;
    let end = offset.saturating_add(length);
    let pool_id = nn.block_pool();

    let mut filtered = Vec::new();
    let mut cur_off = 0u64;
    let mut last_block_json = String::from("null");
    let mut is_last_complete = false;

    for (block, dns) in blocks {
        let block_start = cur_off;
        let block_end = cur_off.saturating_add(block.num_bytes);
        cur_off = block_end;
        let bj = located_block_json(nn, pool_id, block, block_start, dns);
        last_block_json = bj.clone();
        is_last_complete = view.in_snapshot || nn.block_complete_flag(block.id);
        if block_end > offset && block_start < end
            || (block.num_bytes == 0 && block_start == offset)
        {
            filtered.push(bj);
        }
    }

    Ok(format!(
        "{{\"LocatedBlocks\":{{\"fileLength\":{},\"isLastBlockComplete\":{},\"isUnderConstruction\":{},\"lastLocatedBlock\":{},\"locatedBlocks\":[{}]}}}}",
        if let Some(len) = view.file_length {
            len
        } else if is_last_complete || blocks.is_empty() {
            cur_off
        } else {
            cur_off.saturating_sub(blocks.last().map(|(b, _)| b.num_bytes).unwrap_or(0))
        },
        is_last_complete,
        view.under_construction,
        last_block_json,
        filtered.join(",")
    ))
}

fn located_block_json(
    nn: &NameNodeProcess,
    pool_id: &str,
    block: &crate::namespace::BlockMeta,
    start_offset: u64,
    dns: &[String],
) -> String {
    let is_corrupt = nn.block_corrupt(block.id);
    let mut locs = Vec::with_capacity(dns.len());
    let mut stypes = Vec::with_capacity(dns.len());
    for uuid in dns {
        stypes.push("\"DISK\"");
        if let Some(addr) = nn.node(uuid) {
            let admin = match nn.admin_state(uuid) {
                1 => "DECOMMISSION_INPROGRESS",
                2 => "DECOMMISSIONED",
                3 => "ENTERING_MAINTENANCE",
                4 => "IN_MAINTENANCE",
                _ => "NORMAL",
            };
            locs.push(format!(
                "{{\"adminState\":\"{admin}\",\"blockPoolUsed\":0,\"cacheCapacity\":0,\"cacheUsed\":0,\"capacity\":0,\"dfsUsed\":0,\"hostName\":\"{}\",\"infoPort\":{},\"infoSecurePort\":0,\"ipAddr\":\"{}\",\"ipcPort\":50020,\"lastBlockReportMonotonic\":0,\"lastBlockReportTime\":0,\"lastUpdate\":0,\"lastUpdateMonotonic\":0,\"name\":\"{}:{}\",\"networkLocation\":\"{}\",\"remaining\":0,\"storageID\":\"{}\",\"xceiverCount\":0,\"xferPort\":{}}}",
                json_escape(&addr.host),
                addr.info,
                json_escape(&addr.ip),
                json_escape(&addr.ip),
                addr.xfer,
                json_escape(&addr.rack),
                json_escape(uuid),
                addr.xfer,
            ));
        }
    }
    format!(
        "{{\"block\":{{\"blockId\":{},\"blockPoolId\":\"{}\",\"generationStamp\":{},\"numBytes\":{}}},\"blockToken\":{{\"urlString\":\"\"}},\"cachedLocations\":[],\"isCorrupt\":{},\"locations\":[{}],\"startOffset\":{},\"storageTypes\":[{}]}}",
        block.id,
        json_escape(pool_id),
        block.gen_stamp,
        block.num_bytes,
        is_corrupt,
        locs.join(","),
        start_offset,
        stypes.join(","),
    )
}

fn block_locations_array_json(
    nn: &NameNodeProcess,
    path: &str,
    offset: u64,
    length: u64,
) -> Result<String, HdfsError> {
    if nn.get_file_info(path)?.is_none() {
        return Err(HdfsError::NotFound(format!("File does not exist: {path}")));
    }
    let blocks = nn.reader_block_locations(path)?.blocks;
    let end = offset.saturating_add(length);
    let mut entries = Vec::new();
    let mut cur_off = 0u64;
    for (block, dns) in &blocks {
        let block_start = cur_off;
        let block_end = cur_off.saturating_add(block.num_bytes);
        cur_off = block_end;
        if !(block_end > offset && block_start < end)
            && !(block.num_bytes == 0 && block_start == offset)
        {
            continue;
        }
        let corrupt = nn.block_corrupt(block.id);
        let mut hosts = Vec::with_capacity(dns.len());
        let mut names = Vec::with_capacity(dns.len());
        let mut topo = Vec::with_capacity(dns.len());
        let mut stypes = Vec::with_capacity(dns.len());
        for uuid in dns {
            if let Some(addr) = nn.node(uuid) {
                hosts.push(format!("\"{}\"", json_escape(&addr.host)));
                names.push(format!("\"{}:{}\"", json_escape(&addr.ip), addr.xfer));
                let rack = if addr.rack.ends_with('/') {
                    addr.rack.clone()
                } else {
                    format!("{}/", addr.rack)
                };
                topo.push(format!(
                    "\"{}{}:{}\"",
                    json_escape(&rack),
                    json_escape(&addr.ip),
                    addr.xfer
                ));
                stypes.push("\"DISK\"");
            }
        }
        entries.push(format!(
            "{{\"cachedHosts\":[],\"corrupt\":{},\"hosts\":[{}],\"length\":{},\"names\":[{}],\"offset\":{},\"storageTypes\":[{}],\"topologyPaths\":[{}]}}",
            corrupt,
            hosts.join(","),
            block.num_bytes,
            names.join(","),
            block_start,
            stypes.join(","),
            topo.join(","),
        ));
    }
    Ok(format!(
        "{{\"BlockLocations\":{{\"BlockLocation\":[{}]}}}}",
        entries.join(",")
    ))
}

fn storage_policy_json(id: u8) -> String {
    crate::storage_policy::policy_by_id(id).to_json()
}

fn all_storage_policies_json() -> String {
    crate::storage_policy::all_policies_json()
}

fn parse_storage_type_id(raw: &str) -> Option<u32> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "RAM_DISK" => Some(0),
        "SSD" => Some(1),
        "DISK" => Some(2),
        "ARCHIVE" => Some(3),
        "PROVIDED" => Some(4),
        "NVDIMM" => Some(5),
        _ => None,
    }
}

fn append_auth_redirect_params(params: &mut Vec<String>, query: &str, caller: &str) {
    if let Some(tok) = query_param_ci(query, "delegation").filter(|v| !v.is_empty()) {
        params.push(format!("delegation={}", url_encode_query(&tok)));
        return;
    }
    if let Some(doas) = query_param_ci(query, "doas").filter(|v| !v.is_empty()) {
        params.push(format!("doas={}", url_encode_query(&doas)));
    }
    if let Some(user) = query_param_ci(query, "user.name").filter(|v| !v.is_empty()) {
        params.push(format!("user.name={}", url_encode_query(&user)));
    } else if !caller.is_empty() {
        params.push(format!("user.name={}", url_encode_query(caller)));
    }
}

fn parse_excluded_datanodes(query: &str) -> Vec<String> {
    query_param_ci(query, "excludedatanodes")
        .map(|raw| {
            raw.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

fn webhdfs_path(path: &str) -> String {
    let rest = path.strip_prefix("/webhdfs/v1").unwrap_or(path);
    let decoded = url_decode(rest);
    if decoded.is_empty() {
        "/".to_string()
    } else if decoded.starts_with('/') {
        decoded
    } else {
        format!("/{decoded}")
    }
}

fn query_param_ci(query: &str, key: &str) -> Option<String> {
    for part in query.split('&') {
        if part.is_empty() {
            continue;
        }
        let (name, value) = part.split_once('=').unwrap_or((part, ""));
        if name.eq_ignore_ascii_case(key) {
            return Some(url_decode(value));
        }
    }
    None
}

fn parse_bool_param(query: &str, key: &str, default: bool) -> bool {
    query_param_ci(query, key)
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(default)
}

fn parse_optional_u64(query: &str, key: &str) -> Result<Option<u64>, String> {
    match query_param_ci(query, key) {
        Some(raw) if !raw.is_empty() => raw
            .parse::<u64>()
            .map(Some)
            .map_err(|_| format!("Invalid value for webhdfs parameter \"{key}\": {raw}")),
        _ => Ok(None),
    }
}

fn parse_optional_i64(query: &str, key: &str) -> Result<Option<i64>, String> {
    match query_param_ci(query, key) {
        Some(raw) if !raw.is_empty() => raw
            .parse::<i64>()
            .map(Some)
            .map_err(|_| format!("Invalid value for webhdfs parameter \"{key}\": {raw}")),
        _ => Ok(None),
    }
}

fn url_encode_query(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b':') {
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

/// Encode a Hadoop `TokenProto` using Hadoop `Token.encodeToUrlString()`
/// (Writable VInt-prefixed fields + unpadded URL-safe Base64).
pub(crate) fn encode_token_url_string(token: &TokenProto) -> String {
    let mut buf = Vec::new();
    write_writable_vint(&mut buf, token.identifier.len() as i64);
    buf.extend_from_slice(&token.identifier);
    write_writable_vint(&mut buf, token.password.len() as i64);
    buf.extend_from_slice(&token.password);
    let kind_bytes = token.kind.as_bytes();
    write_writable_vint(&mut buf, kind_bytes.len() as i64);
    buf.extend_from_slice(kind_bytes);
    let svc_bytes = token.service.as_bytes();
    write_writable_vint(&mut buf, svc_bytes.len() as i64);
    buf.extend_from_slice(svc_bytes);
    base64url_encode(&buf)
}

/// Decode a Hadoop `Token.encodeToUrlString()` string back to `TokenProto`.
pub(crate) fn decode_token_url_string(encoded: &str) -> Result<TokenProto, HdfsError> {
    let raw = base64url_decode(encoded)
        .map_err(|msg| HdfsError::InvalidArgument(format!("invalid delegation token: {msg}")))?;
    let mut pos = 0usize;
    let id_len = read_writable_vint(&raw, &mut pos)? as usize;
    let identifier = take_slice(&raw, &mut pos, id_len)?.to_vec();
    let pw_len = read_writable_vint(&raw, &mut pos)? as usize;
    let password = take_slice(&raw, &mut pos, pw_len)?.to_vec();
    let kind_len = read_writable_vint(&raw, &mut pos)? as usize;
    let kind = String::from_utf8(take_slice(&raw, &mut pos, kind_len)?.to_vec())
        .map_err(|_| HdfsError::InvalidArgument("invalid token kind UTF-8".into()))?;
    let svc_len = read_writable_vint(&raw, &mut pos)? as usize;
    let service = String::from_utf8(take_slice(&raw, &mut pos, svc_len)?.to_vec())
        .map_err(|_| HdfsError::InvalidArgument("invalid token service UTF-8".into()))?;
    Ok(TokenProto {
        identifier,
        password,
        kind,
        service,
    })
}

fn take_slice<'a>(raw: &'a [u8], pos: &mut usize, len: usize) -> Result<&'a [u8], HdfsError> {
    let end = pos
        .checked_add(len)
        .filter(|&e| e <= raw.len())
        .ok_or_else(|| HdfsError::InvalidArgument("truncated delegation token".into()))?;
    let slice = &raw[*pos..end];
    *pos = end;
    Ok(slice)
}

/// Hadoop `WritableUtils.writeVLong`.
fn write_writable_vint(out: &mut Vec<u8>, value: i64) {
    if (-112..=127).contains(&value) {
        out.push(value as i8 as u8);
        return;
    }
    let (mut len, i) = if value < 0 {
        (-120i8, !value)
    } else {
        (-112i8, value)
    };
    let mut tmp = i;
    while tmp != 0 {
        tmp >>= 8;
        len -= 1;
    }
    out.push(len as u8);
    let nbytes = if len < -120 {
        -(len + 120)
    } else {
        -(len + 112)
    } as usize;
    for idx in (0..nbytes).rev() {
        out.push(((i >> (idx * 8)) & 0xff) as u8);
    }
}

/// Hadoop `WritableUtils.readVLong`.
fn read_writable_vint(raw: &[u8], pos: &mut usize) -> Result<i64, HdfsError> {
    if *pos >= raw.len() {
        return Err(HdfsError::InvalidArgument("truncated VInt in token".into()));
    }
    let first = raw[*pos] as i8;
    *pos += 1;
    if first >= -112 {
        return Ok(i64::from(first));
    }
    let (neg, len) = if first < -120 {
        (true, (-(first + 120)) as usize)
    } else {
        (false, (-(first + 112)) as usize)
    };
    if len > 8 || *pos + len > raw.len() {
        return Err(HdfsError::InvalidArgument(
            "invalid VInt length in token".into(),
        ));
    }
    let mut val = 0i64;
    for _ in 0..len {
        val = (val << 8) | i64::from(raw[*pos]);
        *pos += 1;
    }
    Ok(if neg { !val } else { val })
}

fn base64url_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity((input.len() * 4).div_ceil(3));
    let mut i = 0;
    while i < input.len() {
        let b0 = input[i];
        let b1 = if i + 1 < input.len() { input[i + 1] } else { 0 };
        let b2 = if i + 2 < input.len() { input[i + 2] } else { 0 };
        out.push(TABLE[(b0 >> 2) as usize] as char);
        out.push(TABLE[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
        if i + 1 < input.len() {
            out.push(TABLE[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char);
        }
        if i + 2 < input.len() {
            out.push(TABLE[(b2 & 0x3f) as usize] as char);
        }
        i += 3;
    }
    out
}

fn base64url_decode(input: &str) -> Result<Vec<u8>, &'static str> {
    let mut vals = Vec::with_capacity(input.len());
    for b in input.bytes() {
        match b {
            b'A'..=b'Z' => vals.push(b - b'A'),
            b'a'..=b'z' => vals.push(b - b'a' + 26),
            b'0'..=b'9' => vals.push(b - b'0' + 52),
            b'-' | b'+' => vals.push(62),
            b'_' | b'/' => vals.push(63),
            b'=' | b'\r' | b'\n' | b' ' => {}
            _ => return Err("invalid base64 character"),
        }
    }
    let mut out = Vec::with_capacity((vals.len() * 3) / 4);
    let mut i = 0;
    while i + 1 < vals.len() {
        let v0 = vals[i];
        let v1 = vals[i + 1];
        out.push((v0 << 2) | (v1 >> 4));
        if i + 2 < vals.len() {
            let v2 = vals[i + 2];
            out.push((v1 << 4) | (v2 >> 2));
            if i + 3 < vals.len() {
                let v3 = vals[i + 3];
                out.push((v2 << 6) | v3);
            }
        }
        i += 4;
    }
    Ok(out)
}

fn acl_status_json(status: &AclStatusProto) -> String {
    let mut entries = Vec::with_capacity(status.entries.len());
    for e in &status.entries {
        entries.push(format!("\"{}\"", json_escape(&format_acl_entry(e))));
    }
    let perm_field = match status.permission.as_ref() {
        Some(p) => format!(",\"permission\":\"{:o}\"", p.perm),
        None => String::new(),
    };
    format!(
        "{{\"AclStatus\":{{\"entries\":[{}],\"group\":\"{}\",\"owner\":\"{}\"{},\"stickyBit\":{}}}}}",
        entries.join(","),
        json_escape(&status.group),
        json_escape(&status.owner),
        perm_field,
        status.sticky
    )
}

fn format_acl_entry(e: &AclEntryProto) -> String {
    let prefix = if e.scope == 1 { "default:" } else { "" };
    let kind = match e.r#type {
        0 => "user",
        1 => "group",
        2 => "mask",
        _ => "other",
    };
    let name = e.name.as_deref().unwrap_or("");
    let p = e.permissions & 7;
    let r = if p & 4 != 0 { 'r' } else { '-' };
    let w = if p & 2 != 0 { 'w' } else { '-' };
    let x = if p & 1 != 0 { 'x' } else { '-' };
    format!("{prefix}{kind}:{name}:{r}{w}{x}")
}

fn parse_acl_spec(spec: &str, include_perm: bool) -> Result<Vec<AclEntryProto>, String> {
    let mut out = Vec::new();
    for raw in spec.split(',') {
        let item = raw.trim();
        if item.is_empty() {
            continue;
        }
        let parts: Vec<&str> = item.split(':').collect();
        let (scope, rest) = if parts
            .first()
            .map(|s| s.eq_ignore_ascii_case("default"))
            .unwrap_or(false)
        {
            (1i32, &parts[1..])
        } else {
            (0i32, &parts[..])
        };
        if rest.len() < 2 || rest.len() > 3 {
            return Err(format!("Invalid ACL entry: {item}"));
        }
        let kind = match rest[0].to_ascii_lowercase().as_str() {
            "user" => 0i32,
            "group" => 1i32,
            "mask" => 2i32,
            "other" => 3i32,
            _ => return Err(format!("Invalid ACL entry type in: {item}")),
        };
        let name = if rest[1].is_empty() {
            None
        } else {
            Some(rest[1].to_string())
        };
        let perm = if rest.len() == 3 && !rest[2].is_empty() {
            parse_fs_action(rest[2]).ok_or_else(|| format!("Invalid ACL permission in: {item}"))?
                as i32
        } else if include_perm {
            return Err(format!("Missing permission in ACL entry: {item}"));
        } else {
            0i32
        };
        out.push(AclEntryProto {
            r#type: kind,
            scope,
            permissions: perm,
            name,
        });
    }
    if out.is_empty() {
        return Err("ACL specification is empty".to_string());
    }
    Ok(out)
}

fn parse_fs_action(raw: &str) -> Option<u8> {
    let s = raw.trim().to_ascii_lowercase();
    match s.as_str() {
        "---" | "none" => Some(0),
        "--x" | "x" | "execute" => Some(1),
        "-w-" | "w" | "write" => Some(2),
        "-wx" | "wx" | "write_execute" => Some(3),
        "r--" | "r" | "read" => Some(4),
        "r-x" | "rx" | "read_execute" => Some(5),
        "rw-" | "rw" | "read_write" => Some(6),
        "rwx" | "all" => Some(7),
        _ => None,
    }
}

fn query_params_all_ci(query: &str, key: &str) -> Vec<String> {
    let mut out = Vec::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        if url_decode(k).eq_ignore_ascii_case(key) {
            out.push(url_decode(v));
        }
    }
    out
}

fn parse_xattr_prefixed_name(raw: &str) -> Result<(i32, String), String> {
    let Some((ns_str, name)) = raw.split_once('.') else {
        return Err(format!(
            "XAttr name must be prefixed with namespace (e.g. user.foo): {raw}"
        ));
    };
    if name.is_empty() {
        return Err(format!("XAttr name cannot be empty: {raw}"));
    }
    let ns = match ns_str.to_ascii_lowercase().as_str() {
        "user" => i32::from(crate::xattr::NS_USER),
        "trusted" => i32::from(crate::xattr::NS_TRUSTED),
        "security" => i32::from(crate::xattr::NS_SECURITY),
        "system" => i32::from(crate::xattr::NS_SYSTEM),
        "raw" => i32::from(crate::xattr::NS_RAW),
        _ => return Err(format!("Unknown XAttr namespace: {ns_str}")),
    };
    Ok((ns, name.to_string()))
}

fn format_xattr_prefixed_name(namespace: i32, name: &str) -> String {
    let prefix = match u8::try_from(namespace).unwrap_or(255) {
        crate::xattr::NS_USER => "user",
        crate::xattr::NS_TRUSTED => "trusted",
        crate::xattr::NS_SECURITY => "security",
        crate::xattr::NS_SYSTEM => "system",
        crate::xattr::NS_RAW => "raw",
        _ => "user",
    };
    format!("{prefix}.{name}")
}

fn decode_xattr_value(raw: &str) -> Result<Vec<u8>, String> {
    if raw.len() >= 2 && raw.starts_with('"') && raw.ends_with('"') {
        return Ok(raw.as_bytes()[1..raw.len() - 1].to_vec());
    }
    if let Some(hex) = raw.strip_prefix("0x").or_else(|| raw.strip_prefix("0X")) {
        if !hex.len().is_multiple_of(2) {
            return Err("Odd number of hex characters in xattr.value".into());
        }
        let mut out = Vec::with_capacity(hex.len() / 2);
        let bytes = hex.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            let hi = (bytes[i] as char).to_digit(16);
            let lo = (bytes[i + 1] as char).to_digit(16);
            match (hi, lo) {
                (Some(h), Some(l)) => out.push(((h << 4) | l) as u8),
                _ => return Err("Invalid hex in xattr.value".into()),
            }
            i += 2;
        }
        return Ok(out);
    }
    if let Some(b64) = raw.strip_prefix("0s").or_else(|| raw.strip_prefix("0S")) {
        return decode_base64_standard(b64)
            .ok_or_else(|| "Invalid base64 in xattr.value".to_string());
    }
    Ok(raw.as_bytes().to_vec())
}

fn decode_base64_standard(input: &str) -> Option<Vec<u8>> {
    let mut vals = Vec::with_capacity(input.len());
    for b in input.bytes() {
        if b.is_ascii_whitespace() || b == b'=' {
            continue;
        }
        let v = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => return None,
        };
        vals.push(v);
    }
    let mut out = Vec::with_capacity(vals.len() * 3 / 4);
    let mut i = 0;
    while i + 1 < vals.len() {
        let a = vals[i];
        let b = vals[i + 1];
        out.push((a << 2) | (b >> 4));
        if i + 2 < vals.len() {
            let c = vals[i + 2];
            out.push((b << 4) | (c >> 2));
            if i + 3 < vals.len() {
                let d = vals[i + 3];
                out.push((c << 6) | d);
            }
        }
        i += 4;
    }
    Some(out)
}

fn encode_base64_standard(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    let mut i = 0;
    while i < bytes.len() {
        let b0 = bytes[i];
        let b1 = if i + 1 < bytes.len() { bytes[i + 1] } else { 0 };
        let b2 = if i + 2 < bytes.len() { bytes[i + 2] } else { 0 };
        out.push(TABLE[(b0 >> 2) as usize] as char);
        out.push(TABLE[(((b0 & 0x03) << 4) | (b1 >> 4)) as usize] as char);
        if i + 1 < bytes.len() {
            out.push(TABLE[(((b1 & 0x0f) << 2) | (b2 >> 6)) as usize] as char);
        } else {
            out.push('=');
        }
        if i + 2 < bytes.len() {
            out.push(TABLE[(b2 & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        i += 3;
    }
    out
}

fn encode_xattr_value(bytes: &[u8], encoding: &str) -> Result<String, String> {
    match encoding.to_ascii_lowercase().as_str() {
        "" | "text" => Ok(format!("\"{}\"", String::from_utf8_lossy(bytes))),
        "hex" => {
            let mut s = String::with_capacity(2 + bytes.len() * 2);
            s.push_str("0x");
            for b in bytes {
                s.push_str(&format!("{b:02x}"));
            }
            Ok(s)
        }
        "base64" => Ok(format!("0s{}", encode_base64_standard(bytes))),
        other => Err(format!("Invalid XAttr encoding: {other}")),
    }
}

fn parse_xattr_flag(raw: Option<&str>) -> Result<u32, String> {
    let Some(raw) = raw.filter(|s| !s.is_empty()) else {
        return Ok(crate::xattr::FLAG_CREATE | crate::xattr::FLAG_REPLACE);
    };
    let mut flag = 0u32;
    for part in raw.split(',') {
        match part.trim().to_ascii_uppercase().as_str() {
            "CREATE" => flag |= crate::xattr::FLAG_CREATE,
            "REPLACE" => flag |= crate::xattr::FLAG_REPLACE,
            other => return Err(format!("Invalid XAttr set flag: {other}")),
        }
    }
    if flag == 0 {
        return Err("Empty XAttr set flag".into());
    }
    Ok(flag)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::net::TcpListener;
    use std::thread;

    fn send_req<C: FailoverController>(
        service: &RwLock<Service<C>>,
        method: &str,
        target: &str,
    ) -> (String, String) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let target = if target.contains("user.name=") {
            target.to_string()
        } else if target.contains('?') {
            format!("{target}&user.name={}", crate::security::process_user())
        } else {
            format!("{target}?user.name={}", crate::security::process_user())
        };
        let req =
            format!("{method} {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        let client = thread::spawn(move || {
            let mut s = TcpStream::connect(addr).unwrap();
            s.write_all(req.as_bytes()).unwrap();
            let mut resp = String::new();
            s.read_to_string(&mut resp).unwrap();
            resp
        });
        let (mut server, _) = listener.accept().unwrap();
        let mut buf = [0u8; 4096];
        let n = server.read(&mut buf).unwrap();
        let head = String::from_utf8_lossy(&buf[..n]).into_owned();
        crate::http::handle_ui(&mut server, service, &head, &[]).unwrap();
        drop(server);
        let raw = client.join().unwrap();
        let (h, b) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
        (h.to_string(), b.to_string())
    }

    #[test]
    fn token_url_string_roundtrips_like_hadoop() {
        let tok = TokenProto {
            identifier: vec![1, 2, 3, 4, 200, 255],
            password: vec![9, 8, 7, 6, 5],
            kind: "HDFS_DELEGATION_TOKEN".to_string(),
            service: "127.0.0.1:8020".to_string(),
        };
        let encoded = encode_token_url_string(&tok);
        assert!(!encoded.contains('+') && !encoded.contains('/') && !encoded.contains('='));
        let decoded = decode_token_url_string(&encoded).unwrap();
        assert_eq!(decoded, tok);
    }

    #[test]
    fn webhdfs_parity_covers_all_implemented_get_put_post_delete_ops() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-webhdfs-parity-{}-{}",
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
            nn.register_addr_info("dn-1", "127.0.0.1", "dn1.local", 9866, 9864)
                .unwrap();
            nn.register_addr_info("dn-2", "127.0.0.2", "dn2.local", 9866, 9865)
                .unwrap();
            nn.heartbeat("dn-1", 1_000_010_000, 10_000, 1_000_000_000);
            nn.heartbeat("dn-2", 1_000_020_000, 20_000, 1_000_000_000);
        }

        // GETHOMEDIRECTORY & GETTRASHROOT
        let (h, b) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/?op=GETHOMEDIRECTORY&user.name=alice",
        );
        assert!(h.contains("200 OK"), "{h} {b}");
        assert_eq!(b, "{\"Path\":\"/user/alice\"}");

        let (h, b) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/?op=GETTRASHROOT&user.name=alice",
        );
        assert!(h.contains("200 OK"), "{h} {b}");
        assert_eq!(b, "{\"Path\":\"/user/alice/.Trash\"}");

        // GETTRASHROOTS empty -> null, then after mkdir -> array
        let (h, b) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/?op=GETTRASHROOTS&user.name=alice",
        );
        assert!(h.contains("200 OK"), "{h} {b}");
        assert_eq!(b, "{\"Paths\":null}");
        let (h, _) = send_req(&service, "PUT", "/webhdfs/v1/user/alice/.Trash?op=MKDIRS");
        assert!(h.contains("200 OK"), "{h}");
        let (h, b) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/?op=GETTRASHROOTS&allusers=true",
        );
        assert!(h.contains("200 OK"), "{h} {b}");
        assert!(b.contains("/user/alice/.Trash"), "{b}");

        // GETSERVERDEFAULTS & GETSTATUS
        {
            let guard = service.read().unwrap();
            let mut nn = guard.namesystem();
            nn.heartbeat("dn-1", 100_000, 10_000, 90_000);
            nn.heartbeat("dn-2", 100_000, 20_000, 80_000);
        }
        let (h, b) = send_req(&service, "GET", "/webhdfs/v1/?op=GETSERVERDEFAULTS");
        assert!(h.contains("200 OK"), "{h} {b}");
        assert!(
            b.contains("\"FsServerDefaults\"") && b.contains("\"blockSize\""),
            "{b}"
        );

        let (h, b) = send_req(&service, "GET", "/webhdfs/v1/?op=GETSTATUS");
        assert!(h.contains("200 OK"), "{h} {b}");
        assert!(
            b.contains("\"FsStatus\"") && b.contains("\"capacity\":200000"),
            "{b}"
        );

        {
            let guard = service.read().unwrap();
            let mut nn = guard.namesystem();
            nn.heartbeat("dn-1", 1_000_010_000, 10_000, 1_000_000_000);
            nn.heartbeat("dn-2", 1_000_020_000, 20_000, 1_000_000_000);
        }

        // GETALLSTORAGEPOLICY, GETSTORAGEPOLICY, GETECPOLICY, GETECPOLICIES, GETECCODECS
        let (h, b) = send_req(&service, "GET", "/webhdfs/v1/?op=GETALLSTORAGEPOLICY");
        assert!(
            h.contains("200 OK") && b.contains("\"HOT\"") && b.contains("\"COLD\""),
            "{h} {b}"
        );
        let (h, b) = send_req(&service, "GET", "/webhdfs/v1/?op=GETSTORAGEPOLICY");
        assert!(
            h.contains("200 OK") && b.contains("\"BlockStoragePolicy\""),
            "{h} {b}"
        );
        let (h, b) = send_req(&service, "GET", "/webhdfs/v1/?op=GETECPOLICY");
        assert!(h.contains("200 OK") && b == "null", "{h} {b}");
        let (h, b) = send_req(&service, "GET", "/webhdfs/v1/?op=GETECPOLICIES");
        assert!(
            h.contains("200 OK") && b.contains("\"ErasureCodingPolicies\""),
            "{h} {b}"
        );
        let (h, b) = send_req(&service, "GET", "/webhdfs/v1/?op=GETECCODECS");
        assert!(
            h.contains("200 OK")
                && serde_json::from_str::<serde_json::Value>(&b).unwrap()
                    == hdfs_proto::ec_json::codecs(&crate::erasure_coding::supported_codecs()),
            "{h} {b}"
        );

        // SETQUOTA + GETQUOTAUSAGE + GETCONTENTSUMMARY
        let (h, _) = send_req(&service, "PUT", "/webhdfs/v1/qdir?op=MKDIRS");
        assert!(h.contains("200 OK"), "{h}");
        let (h, _) = send_req(
            &service,
            "PUT",
            "/webhdfs/v1/qdir?op=SETQUOTA&namespacequota=42&storagespacequota=1048576",
        );
        assert!(h.contains("200 OK"), "{h}");
        let (h, b) = send_req(&service, "GET", "/webhdfs/v1/qdir?op=GETQUOTAUSAGE");
        assert!(
            h.contains("200 OK")
                && b.contains("\"quota\":42")
                && b.contains("\"spaceQuota\":1048576"),
            "{h} {b}"
        );
        let (h, b) = send_req(&service, "GET", "/webhdfs/v1/qdir?op=GETCONTENTSUMMARY");
        assert!(
            h.contains("200 OK")
                && b.contains("\"quota\":42")
                && b.contains("\"ecPolicy\":\"Replicated\""),
            "{h} {b}"
        );

        // LISTSTATUS_BATCH with startAfter
        for name in ["a", "b", "c"] {
            let (h, _) = send_req(
                &service,
                "PUT",
                &format!("/webhdfs/v1/qdir/{name}?op=MKDIRS"),
            );
            assert!(h.contains("200 OK"), "{h}");
        }
        let (h, b) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/qdir?op=LISTSTATUS_BATCH&startAfter=a",
        );
        assert!(
            h.contains("200 OK")
                && b.contains("\"DirectoryListing\"")
                && !b.contains("\"pathSuffix\":\"a\"")
                && b.contains("\"pathSuffix\":\"b\""),
            "{h} {b}"
        );

        // CREATESYMLINK + GETLINKTARGET + GETFILELINKSTATUS
        let (h, _) = send_req(
            &service,
            "PUT",
            "/webhdfs/v1/qdir/link1?op=CREATESYMLINK&destination=/qdir/a",
        );
        assert!(h.contains("200 OK"), "{h}");
        let (h, b) = send_req(&service, "GET", "/webhdfs/v1/qdir/link1?op=GETLINKTARGET");
        assert!(
            h.contains("200 OK") && b == "{\"Path\":\"/qdir/a\"}",
            "{h} {b}"
        );
        let (h, b) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/qdir/link1?op=GETFILELINKSTATUS",
        );
        assert!(
            h.contains("200 OK")
                && b.contains("\"type\":\"SYMLINK\"")
                && b.contains("\"symlink\":\"/qdir/a\""),
            "{h} {b}"
        );

        // RENAME with renameoptions=OVERWRITE
        let (h, b) = send_req(
            &service,
            "PUT",
            "/webhdfs/v1/qdir/b?op=RENAME&destination=/qdir/c&renameoptions=OVERWRITE",
        );
        assert!(h.contains("200 OK") && b.is_empty(), "{h} {b}");

        // CREATE / OPEN / APPEND / GETFILECHECKSUM redirects + excludedatanodes + noredirect
        let (h, b) = send_req(
            &service,
            "PUT",
            "/webhdfs/v1/qdir/f.bin?op=CREATE&noredirect=true&excludedatanodes=dn1.local",
        );
        assert!(
            h.contains("200 OK") && b.contains("dn2.local:9865"),
            "{h} {b}"
        );

        // Create an empty file directly in namesystem to test OPEN/APPEND/GETFILECHECKSUM/GET_BLOCK_LOCATIONS/GETFILEBLOCKLOCATIONS/TRUNCATE
        {
            crate::ha::run_write_op(&service, |nn| {
                let edits = nn.create("/qdir/f.bin", "c1", 0o644, 1, true, 65536)?;
                Ok(((), edits))
            })
            .unwrap();
            crate::ha::run_write_op(&service, |nn| {
                let (_, edits) = nn.complete("/qdir/f.bin", "c1", None)?;
                Ok(((), edits))
            })
            .unwrap();
        }
        let (h, _) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/qdir/f.bin?op=OPEN&offset=0&length=10",
        );
        assert!(
            h.contains("307 Temporary Redirect")
                && h.contains("op=OPEN")
                && h.contains("length=10"),
            "{h}"
        );
        let (h, b) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/qdir/f.bin?op=GETFILECHECKSUM&noredirect=true",
        );
        assert!(
            h.contains("200 OK") && b.contains("op=GETFILECHECKSUM"),
            "{h} {b}"
        );
        let (h, _) = send_req(
            &service,
            "POST",
            "/webhdfs/v1/qdir/f.bin?op=APPEND&buffersize=8192",
        );
        assert!(
            h.contains("307 Temporary Redirect")
                && h.contains("op=APPEND")
                && h.contains("buffersize=8192"),
            "{h}"
        );
        let (h, b) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/qdir/f.bin?op=GET_BLOCK_LOCATIONS",
        );
        assert!(
            h.contains("200 OK")
                && b.contains("\"LocatedBlocks\"")
                && b.contains("\"fileLength\":0"),
            "{h} {b}"
        );
        let (h, b) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/qdir/f.bin?op=GETFILEBLOCKLOCATIONS",
        );
        assert!(
            h.contains("200 OK") && b.contains("\"BlockLocations\""),
            "{h} {b}"
        );
        let (h, b) = send_req(
            &service,
            "POST",
            "/webhdfs/v1/qdir/f.bin?op=TRUNCATE&newlength=0",
        );
        assert!(h.contains("200 OK") && b == "{\"boolean\":true}", "{h} {b}");

        // Under SIMPLE auth, GETDELEGATIONTOKEN is refused with PQE-only IOException;
        // passing delegation= to GETDELEGATIONTOKEN is refused with 400 IllegalArgumentException.
        let (h, b) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/?op=GETDELEGATIONTOKEN&renewer=alice",
        );
        assert!(h.contains("403 ") && b.contains("PQE"), "{h} {b}");
        let (h, b) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/?op=GETDELEGATIONTOKEN&delegation=abc",
        );
        assert!(
            h.contains("400 ") && b.contains("IllegalArgumentException"),
            "{h} {b}"
        );

        // SETTIMES + CHECKACCESS
        let (h, _) = send_req(&service, "PUT", "/webhdfs/v1/qdir/f.bin?op=SETTIMES&modificationtime=1700000000000&accesstime=1700000001000");
        assert!(h.contains("200 OK"), "{h}");
        let (_, b) = send_req(&service, "GET", "/webhdfs/v1/qdir/f.bin?op=GETFILESTATUS");
        assert!(
            b.contains("\"modificationTime\":1700000000000")
                && b.contains("\"accessTime\":1700000001000"),
            "{b}"
        );
        let (h, _) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/qdir/f.bin?op=CHECKACCESS&fsaction=r--&user.name=hdfs",
        );
        assert!(h.contains("200 OK"), "{h}");

        // ACLs: enable ACLs on test service, then SETACL, GETACLSTATUS, MODIFYACLENTRIES, REMOVEACLENTRIES, REMOVEDEFAULTACL, REMOVEACL
        {
            let guard = service.read().unwrap();
            guard.namesystem().set_acls_enabled(true);
        }
        let (h, _) = send_req(&service, "PUT", "/webhdfs/v1/qdir?op=SETACL&aclspec=user::rwx,user:alice:r-x,group::r-x,mask::r-x,other::r-x,default:user::rwx,default:user:alice:r-x,default:group::r-x,default:mask::r-x,default:other::r-x");
        assert!(h.contains("200 OK"), "{h}");
        let (h, b) = send_req(&service, "GET", "/webhdfs/v1/qdir?op=GETACLSTATUS");
        assert!(
            h.contains("200 OK")
                && b.contains("\"AclStatus\"")
                && b.contains("user:alice:r-x")
                && b.contains("default:user:alice:r-x"),
            "{h} {b}"
        );
        let (_, st_b) = send_req(&service, "GET", "/webhdfs/v1/qdir?op=GETFILESTATUS");
        assert!(st_b.contains("\"aclBit\":true"), "{st_b}");
        let (h, _) = send_req(
            &service,
            "PUT",
            "/webhdfs/v1/qdir?op=MODIFYACLENTRIES&aclspec=user:bob:r--",
        );
        assert!(h.contains("200 OK"), "{h}");
        let (_, b) = send_req(&service, "GET", "/webhdfs/v1/qdir?op=GETACLSTATUS");
        assert!(b.contains("user:bob:r--"), "{b}");
        let (h, _) = send_req(
            &service,
            "PUT",
            "/webhdfs/v1/qdir?op=REMOVEACLENTRIES&aclspec=user:bob:",
        );
        assert!(h.contains("200 OK"), "{h}");
        let (h, _) = send_req(&service, "PUT", "/webhdfs/v1/qdir?op=REMOVEDEFAULTACL");
        assert!(h.contains("200 OK"), "{h}");
        let (_, b) = send_req(&service, "GET", "/webhdfs/v1/qdir?op=GETACLSTATUS");
        assert!(!b.contains("default:"), "{b}");
        let (h, _) = send_req(&service, "PUT", "/webhdfs/v1/qdir?op=REMOVEACL");
        assert!(h.contains("200 OK"), "{h}");

        // RemoteException includes javaClassName and exact status
        let (h, b) = send_req(&service, "GET", "/webhdfs/v1/no-such-file?op=GETFILESTATUS");
        assert!(
            h.contains("404 ") && b.contains("\"javaClassName\":\"java.io.FileNotFoundException\""),
            "{h} {b}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn xattr_ops_roundtrip_and_encodings() {
        let dir = std::env::temp_dir().join(format!("hdfs-webhdfs-xattr-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let service = crate::ha::test_active_service(&dir);
        let (h, _) = send_req(&service, "PUT", "/webhdfs/v1/xdir?op=MKDIRS");
        assert!(h.contains("200 OK"), "{h}");

        // SETXATTR text + hex
        let (h, b) = send_req(
            &service,
            "PUT",
            "/webhdfs/v1/xdir?op=SETXATTR&xattr.name=user.greeting&xattr.value=hello&flag=CREATE",
        );
        assert!(h.contains("200 OK"), "{h} {b}");

        let (h, b) = send_req(
            &service,
            "PUT",
            "/webhdfs/v1/xdir?op=SETXATTR&xattr.name=user.bin&xattr.value=0xdeadbeef&flag=CREATE",
        );
        assert!(h.contains("200 OK"), "{h} {b}");

        // LISTXATTRS returns JSON-encoded string in XAttrNames
        let (h, b) = send_req(&service, "GET", "/webhdfs/v1/xdir?op=LISTXATTRS");
        assert!(h.contains("200 OK"), "{h} {b}");
        let j: serde_json::Value = serde_json::from_str(&b).unwrap();
        let names: Vec<String> = serde_json::from_str(j["XAttrNames"].as_str().unwrap()).unwrap();
        assert!(names.contains(&"user.greeting".to_string()), "{names:?}");
        assert!(names.contains(&"user.bin".to_string()), "{names:?}");

        // GETXATTRS hex + base64
        let (h, b) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/xdir?op=GETXATTRS&xattr.name=user.bin&encoding=hex",
        );
        assert!(h.contains("200 OK"), "{h} {b}");
        let j: serde_json::Value = serde_json::from_str(&b).unwrap();
        assert_eq!(j["XAttrs"][0]["name"], "user.bin");
        assert_eq!(j["XAttrs"][0]["value"], "0xdeadbeef");

        let (h, b) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/xdir?op=GETXATTRS&xattr.name=user.greeting&encoding=base64",
        );
        assert!(h.contains("200 OK"), "{h} {b}");
        let j: serde_json::Value = serde_json::from_str(&b).unwrap();
        assert_eq!(j["XAttrs"][0]["value"], "0saGVsbG8=");

        // REMOVEXATTR
        let (h, b) = send_req(
            &service,
            "PUT",
            "/webhdfs/v1/xdir?op=REMOVEXATTR&xattr.name=user.bin",
        );
        assert!(h.contains("200 OK"), "{h} {b}");
        let (_, b) = send_req(&service, "GET", "/webhdfs/v1/xdir?op=LISTXATTRS");
        let j: serde_json::Value = serde_json::from_str(&b).unwrap();
        let names: Vec<String> = serde_json::from_str(j["XAttrNames"].as_str().unwrap()).unwrap();
        assert_eq!(names, vec!["user.greeting"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn snapshot_ops_roundtrip_json_shapes() {
        let dir = std::env::temp_dir().join(format!("hdfs-webhdfs-snap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let service = crate::ha::test_active_service(&dir);
        let (h, _) = send_req(&service, "PUT", "/webhdfs/v1/snapdir?op=MKDIRS");
        assert!(h.contains("200 OK"), "{h}");
        let (h, b) = send_req(&service, "PUT", "/webhdfs/v1/snapdir?op=ALLOWSNAPSHOT");
        assert!(h.contains("200 OK"), "{h} {b}");
        let (h, b) = send_req(
            &service,
            "PUT",
            "/webhdfs/v1/snapdir?op=CREATESNAPSHOT&snapshotname=s1",
        );
        assert!(h.contains("200 OK"), "{h} {b}");
        let j: serde_json::Value = serde_json::from_str(&b).unwrap();
        assert_eq!(j["Path"], "/snapdir/.snapshot/s1", "{b}");

        let (h, b) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/?op=GETSNAPSHOTTABLEDIRECTORYLIST",
        );
        assert!(h.contains("200 OK"), "{h} {b}");
        let j: serde_json::Value = serde_json::from_str(&b).unwrap();
        assert_eq!(
            j["SnapshottableDirectoryList"][0]["snapshotNumber"], 1,
            "{b}"
        );

        let (h, b) = send_req(&service, "GET", "/webhdfs/v1/snapdir?op=GETSNAPSHOTLIST");
        assert!(h.contains("200 OK"), "{h} {b}");
        let j: serde_json::Value = serde_json::from_str(&b).unwrap();
        assert_eq!(
            j["SnapshotList"][0]["fullPath"], "/snapdir/.snapshot/s1",
            "{b}"
        );
        assert_eq!(j["SnapshotList"][0]["deletionStatus"], "ACTIVE", "{b}");

        let (h, _) = send_req(&service, "PUT", "/webhdfs/v1/snapdir/f?op=MKDIRS");
        assert!(h.contains("200 OK"), "{h}");
        let (h, b) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/snapdir?op=GETSNAPSHOTDIFF&oldsnapshotname=s1&snapshotname=",
        );
        assert!(h.contains("200 OK"), "{h} {b}");
        let j: serde_json::Value = serde_json::from_str(&b).unwrap();
        assert_eq!(j["SnapshotDiffReport"]["fromSnapshot"], "s1", "{b}");
        assert!(
            j["SnapshotDiffReport"]["diffList"]
                .as_array()
                .unwrap()
                .iter()
                .any(|e| e["type"] == "+" && e["sourcePath"] == "f"),
            "{b}"
        );
        let (h, b) = send_req(
            &service,
            "GET",
            "/webhdfs/v1/snapdir?op=GETSNAPSHOTDIFFLISTING&oldsnapshotname=s1",
        );
        assert!(h.contains("200 OK"), "{h} {b}");
        let j: serde_json::Value = serde_json::from_str(&b).unwrap();
        assert!(
            j["SnapshotDiffReportListing"]["createList"].is_array(),
            "{b}"
        );

        let (h, b) = send_req(
            &service,
            "PUT",
            "/webhdfs/v1/snapdir?op=RENAMESNAPSHOT&oldsnapshotname=s1&snapshotname=s2",
        );
        assert!(h.contains("200 OK"), "{h} {b}");
        let (_, b) = send_req(&service, "GET", "/webhdfs/v1/snapdir?op=GETSNAPSHOTLIST");
        assert!(b.contains("/snapdir/.snapshot/s2"), "{b}");
        let (h, b) = send_req(
            &service,
            "DELETE",
            "/webhdfs/v1/snapdir?op=DELETESNAPSHOT&snapshotname=s2",
        );
        assert!(h.contains("200 OK"), "{h} {b}");
        let (h, b) = send_req(&service, "PUT", "/webhdfs/v1/snapdir?op=DISALLOWSNAPSHOT");
        assert!(h.contains("200 OK"), "{h} {b}");
        let (h, b) = send_req(
            &service,
            "PUT",
            "/webhdfs/v1/snapdir?op=CREATESNAPSHOT&snapshotname=s3",
        );
        assert!(h.contains("403 "), "{h} {b}");
        assert!(b.contains("SnapshotException"), "{b}");
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[test]
    fn webhdfs_redirect_spreads_across_datanodes() {
        let dir = std::env::temp_dir().join(format!("hdfs-nn-rr-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let service = crate::ha::test_active_service(&dir);
        {
            let guard = service.read().unwrap();
            let mut nn = guard.namesystem();
            for i in 1..=4u32 {
                nn.register_addr_info(
                    &format!("dn-{i}"),
                    &format!("10.0.0.{i}"),
                    &format!("dn{i}.local"),
                    9866,
                    9864,
                )
                .unwrap();
                nn.heartbeat(&format!("dn-{i}"), 1_000_000_000, 0, 1_000_000_000);
            }
            let mut seen = std::collections::BTreeSet::new();
            for _ in 0..8 {
                let (host, port) = nn.choose_webhdfs_datanode_for_write(&[]).unwrap();
                assert_eq!(port, 9864);
                seen.insert(host);
            }
            assert_eq!(
                seen.len(),
                4,
                "expected all 4 DNs to receive redirects, got {seen:?}"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn webhdfs_set_quota_by_storage_type_succeeds() {
        let dir = std::env::temp_dir().join(format!("hdfs-nn-quota-st-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let service = crate::ha::test_active_service(&dir);
        let (h, b) = send_req(&service, "PUT", "/webhdfs/v1/qdir?op=MKDIRS");
        assert!(h.contains("200 OK"), "{h} {b}");
        let (h, b) = send_req(
            &service,
            "PUT",
            "/webhdfs/v1/qdir?op=SETQUOTABYSTORAGETYPE&storagetype=DISK&storagespacequota=536870912",
        );
        assert!(h.contains("200 OK"), "expected 200 OK, got {h} {b}");
        {
            let guard = service.read().unwrap();
            let nn = guard.namesystem_read();
            let id = nn.namespace().lookup("/qdir").unwrap().unwrap();
            let node = nn.namespace().node(id).unwrap();
            assert!(
                node.type_quotas.iter().any(|&(_, q)| q == 536_870_912),
                "expected DISK quota 536870912 on /qdir, got {:?}",
                node.type_quotas
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
