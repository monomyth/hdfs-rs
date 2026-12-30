//! DataNode WebHDFS v1 handler (`/webhdfs/v1/...`).
//!
//! Matches Apache Hadoop 3.5.0 `WebHdfsHandler.java`:
//! - `PUT ?op=CREATE`: streams request body (Content-Length or chunked, with
//!   `Expect: 100-continue`) into HDFS via NameNode `ClientProtocol` +
//!   `DataTransferProtocol`, returning `201 Created` with `Location: hdfs://...`.
//! - `POST ?op=APPEND`: streams request body to an existing HDFS file,
//!   returning `200 OK`.
//! - `GET ?op=OPEN`: reads `[offset, offset + length)` from HDFS (local replica
//!   fast path with CRC verification, or streaming remote read) and streams
//!   `200 OK` `application/octet-stream` with CORS headers.
//! - `GET ?op=GETFILECHECKSUM`: computes Hadoop `MD5MD5CRC32FileChecksum`
//!   and returns `200 OK` `application/json`.
//! - `OPTIONS ?op=CREATE`: CORS preflight response.

use std::io::{self, Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use hdfs_proto::vendor::hadoop::hdfs::{
    AbandonBlockRequestProto, AbandonBlockResponseProto, AddBlockRequestProto,
    AddBlockResponseProto, AppendRequestProto, AppendResponseProto, ChecksumTypeProto,
    CompleteRequestProto, CompleteResponseProto, CreateRequestProto, CreateResponseProto,
    ExtendedBlockProto, FsPermissionProto, GetBlockLocationsRequestProto,
    GetBlockLocationsResponseProto, GetFileInfoRequestProto, GetFileInfoResponseProto,
    GetServerDefaultsRequestProto, GetServerDefaultsResponseProto, LocatedBlockProto,
};
use hdfs_proto::HdfsError;
use prost::Message;

use crate::data_xceiver::{
    client_block_checksum, client_read_block_to_writer, client_stream_block, set_transfer_token,
    stream_local_block, TransferNode, STAGE_APPEND, STAGE_CREATE,
};
use crate::endpoints::namenode_endpoints;
use crate::http::{http_connection_header, set_http_keep_alive, HttpState};
use crate::rpc::{RpcClient, CLIENT_ID_LEN};

const CLIENT_PROTOCOL: &str = "org.apache.hadoop.hdfs.protocol.ClientProtocol";
const CREATE_FLAG: u32 = 0x01;
const OVERWRITE_FLAG: u32 = 0x02;
const WEBHDFS_IO_TIMEOUT: Duration = Duration::from_secs(60);
const STREAM_PEEK_BYTES: usize = 64 * 1024;
const NN_POOL_MAX_IDLE: usize = 32;
const NN_POOL_TTL: Duration = Duration::from_secs(30);
const DEFAULTS_CACHE_TTL: Duration = Duration::from_secs(60);
const MAX_CHUNK_LINE_BYTES: usize = 1024;

static WEBHDFS_CLIENT_SEQ: AtomicU64 = AtomicU64::new(1);

fn webhdfs_process_nonce() -> u64 {
    static NONCE: OnceLock<u64> = OnceLock::new();
    *NONCE.get_or_init(|| {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        nanos ^ u64::from(std::process::id()).rotate_left(32)
    })
}

fn next_webhdfs_client_name(uuid: &str) -> String {
    let seq = WEBHDFS_CLIENT_SEQ.fetch_add(1, Ordering::Relaxed);
    let nonce = webhdfs_process_nonce();
    format!("WebHDFS_DN_{uuid}_{nonce:x}_{seq}")
}

pub(crate) fn handle_request(
    stream: &mut TcpStream,
    state: &HttpState,
    method: &str,
    path: &str,
    query: &str,
    head: &str,
    rest: &[u8],
) {
    let _ = stream.set_read_timeout(Some(WEBHDFS_IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(WEBHDFS_IO_TIMEOUT));

    let op = query_param_ci(query, "op").unwrap_or_default();
    let op_upper = op.to_ascii_uppercase();
    let fs_path = webhdfs_path(path);

    let res = match (method, op_upper.as_str()) {
        ("PUT", "CREATE") => on_create(stream, state, &fs_path, query, head, rest),
        ("POST", "APPEND") => on_append(stream, state, &fs_path, query, head, rest),
        ("GET" | "HEAD", "OPEN") => on_open(stream, state, &fs_path, query, method == "HEAD"),
        ("GET" | "HEAD", "GETFILECHECKSUM") => {
            on_get_file_checksum(stream, state, &fs_path, query, method == "HEAD")
        }
        ("OPTIONS", "CREATE") | ("OPTIONS", _) => {
            write_cors_preflight(stream).map_err(|e| HdfsError::Protocol(e.to_string()))
        }
        _ => {
            set_http_keep_alive(false);
            let _ = write_webhdfs_error(
                stream,
                400,
                "IllegalArgumentException",
                "java.lang.IllegalArgumentException",
                &format!("Invalid operation {op_upper}"),
            );
            return;
        }
    };

    if let Err(err) = res {
        set_http_keep_alive(false);
        let _ = write_webhdfs_hdfs_error(stream, &err);
    }
}

fn read_up_to(reader: &mut impl Read, buf: &mut [u8]) -> io::Result<usize> {
    let mut total = 0usize;
    while total < buf.len() {
        match reader.read(&mut buf[total..]) {
            Ok(0) => break,
            Ok(n) => total += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(total)
}

fn on_create(
    stream: &mut TcpStream,
    state: &HttpState,
    fs_path: &str,
    query: &str,
    head: &str,
    rest: &[u8],
) -> Result<(), HdfsError> {
    HttpBodyReader::validate_headers(head)?;

    let nn_addr = resolve_nn_addr(state, query)?;
    let user = resolve_user(query);
    let mut conn = checkout_nn(&nn_addr, &user)?;
    let defaults = get_cached_server_defaults(&nn_addr, &user, &mut conn)?;

    let overwrite = parse_bool_param(query, "overwrite", false);
    let create_parent = parse_bool_param(query, "createparent", true);
    let replication = query_param_ci(query, "replication")
        .and_then(|v| v.parse::<u32>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(defaults.replication);
    let block_size = query_param_ci(query, "blocksize")
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(defaults.block_size);
    let perm = query_param_ci(query, "permission")
        .and_then(|v| u32::from_str_radix(&v, 8).ok())
        .map(|m| m & 0o777)
        .unwrap_or(0o644);
    let mut flags = CREATE_FLAG;
    if overwrite {
        flags |= OVERWRITE_FLAG;
    }
    if let Some(cf) = query_param_ci(query, "createflag") {
        for tok in cf.split(',') {
            if tok.trim().eq_ignore_ascii_case("OVERWRITE") {
                flags |= OVERWRITE_FLAG;
            }
        }
    }

    let client_name = next_webhdfs_client_name(&state.uuid);
    let create_req = CreateRequestProto {
        src: fs_path.to_string(),
        masked: FsPermissionProto { perm },
        client_name: client_name.clone(),
        create_flag: flags,
        create_parent,
        replication,
        block_size,
        crypto_protocol_version: Vec::new(),
        unmasked: None,
        ec_policy_name: None,
        storage_policy: None,
    };
    let created: CreateResponseProto = rpc_call(&mut conn.client, "create", &create_req)?;
    let file_id = created.fs.as_ref().and_then(|s| s.file_id);

    if expects_continue(head) {
        let _ = stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n");
        let _ = stream.flush();
    }

    let mut body_reader = HttpBodyReader::new(stream, head, rest)?;
    let mut peek_buf = vec![
        0u8;
        STREAM_PEEK_BYTES.min(
            usize::try_from(block_size)
                .unwrap_or(STREAM_PEEK_BYTES)
                .max(1)
        )
    ];
    let mut previous: Option<ExtendedBlockProto> = None;
    let mut active_block: Option<ExtendedBlockProto> = None;
    let mut add_block_failed = false;

    let upload_res: Result<(), HdfsError> = (|| {
        loop {
            let peek_n = read_up_to(&mut body_reader, &mut peek_buf)
                .map_err(|e| HdfsError::Protocol(e.to_string()))?;
            if peek_n == 0 {
                break;
            }
            let added: AddBlockResponseProto = match rpc_call(
                &mut conn.client,
                "addBlock",
                &AddBlockRequestProto {
                    src: fs_path.to_string(),
                    client_name: client_name.clone(),
                    previous: previous.clone(),
                    exclude_nodes: Vec::new(),
                    file_id,
                    favored_nodes: Vec::new(),
                    flags: Vec::new(),
                },
            ) {
                Ok(resp) => resp,
                Err(err) => {
                    add_block_failed = true;
                    return Err(err);
                }
            };
            let lb = added.block;
            active_block = Some(lb.b.clone());
            let nodes = transfer_nodes_from_located(&lb);
            if nodes.is_empty() {
                return Err(HdfsError::Protocol("addBlock returned no DataNodes".into()));
            }
            set_transfer_token(non_empty_token(&lb.block_token));
            let block_written = client_stream_block(
                &client_name,
                &lb.b.pool_id,
                lb.b.block_id,
                lb.b.generation_stamp,
                defaults.bytes_per_checksum,
                &nodes,
                STAGE_CREATE,
                0,
                block_size,
                &peek_buf[..peek_n],
                &mut body_reader,
            )?;
            active_block = None;
            previous = Some(ExtendedBlockProto {
                pool_id: lb.b.pool_id,
                block_id: lb.b.block_id,
                generation_stamp: lb.b.generation_stamp,
                num_bytes: Some(block_written),
            });
            if block_written < block_size {
                break;
            }
        }
        Ok(())
    })();

    let fully_consumed = body_reader.is_fully_consumed();
    drop(body_reader);

    if let Err(err) = upload_res {
        let mut abandoned_ok = true;
        if let Some(blk) = active_block {
            let abandon_res: Result<AbandonBlockResponseProto, _> = rpc_call(
                &mut conn.client,
                "abandonBlock",
                &AbandonBlockRequestProto {
                    b: blk,
                    src: fs_path.to_string(),
                    holder: client_name.clone(),
                    file_id,
                },
            );
            abandoned_ok = abandon_res.is_ok();
        }
        // Only close via complete() if addBlock did not fail and any active block was
        // cleanly abandoned (NameNode complete ignores last-block id and uses only the
        // length). NameNode complete() enforces the unique lease holder, so it cannot
        // affect a file overwritten by another client at the same path.
        if !add_block_failed && abandoned_ok {
            let _: Result<CompleteResponseProto, _> = rpc_call(
                &mut conn.client,
                "complete",
                &CompleteRequestProto {
                    src: fs_path.to_string(),
                    client_name,
                    last: previous,
                    file_id,
                },
            );
        }
        return Err(err);
    }

    let _: CompleteResponseProto = rpc_call(
        &mut conn.client,
        "complete",
        &CompleteRequestProto {
            src: fs_path.to_string(),
            client_name,
            last: previous,
            file_id,
        },
    )?;
    checkin_nn(nn_addr.clone(), user, conn.client);

    if !fully_consumed {
        set_http_keep_alive(false);
    }
    let conn_hdr = http_connection_header();
    let location = format!("hdfs://{nn_addr}{fs_path}");
    let header = format!(
        "HTTP/1.1 201 Created\r\nLocation: {location}\r\nAccess-Control-Allow-Origin: *\r\nContent-Length: 0\r\nConnection: {conn_hdr}\r\n\r\n"
    );
    stream
        .write_all(header.as_bytes())
        .map_err(|e| HdfsError::Protocol(e.to_string()))
}

fn on_append(
    stream: &mut TcpStream,
    state: &HttpState,
    fs_path: &str,
    query: &str,
    head: &str,
    rest: &[u8],
) -> Result<(), HdfsError> {
    HttpBodyReader::validate_headers(head)?;

    let nn_addr = resolve_nn_addr(state, query)?;
    let user = resolve_user(query);
    let mut conn = checkout_nn(&nn_addr, &user)?;
    let defaults = get_cached_server_defaults(&nn_addr, &user, &mut conn)?;
    let client_name = next_webhdfs_client_name(&state.uuid);

    let append_req = AppendRequestProto {
        src: fs_path.to_string(),
        client_name: client_name.clone(),
        flag: None,
    };
    let resp: AppendResponseProto = rpc_call(&mut conn.client, "append", &append_req)?;

    if expects_continue(head) {
        let _ = stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n");
        let _ = stream.flush();
    }
    let file_id = resp.stat.as_ref().and_then(|s| s.file_id);
    let file_block_size = resp
        .stat
        .as_ref()
        .and_then(|s| s.blocksize)
        .filter(|&v| v > 0)
        .unwrap_or(defaults.block_size);

    let mut body_reader = HttpBodyReader::new(stream, head, rest)?;
    let mut peek_buf = vec![0u8; STREAM_PEEK_BYTES];
    let mut previous: Option<ExtendedBlockProto> = None;

    if let Some(lb) = resp.block.as_ref() {
        let existing = lb.b.num_bytes.unwrap_or(0);
        if existing < file_block_size {
            let room = file_block_size - existing;
            let peek_cap = usize::try_from(room)
                .unwrap_or(STREAM_PEEK_BYTES)
                .min(STREAM_PEEK_BYTES);
            let peek_n = read_up_to(&mut body_reader, &mut peek_buf[..peek_cap])
                .map_err(|e| HdfsError::Protocol(e.to_string()))?;
            if peek_n > 0 {
                let nodes = transfer_nodes_from_located(lb);
                if nodes.is_empty() {
                    return Err(HdfsError::Protocol("append block has no DataNodes".into()));
                }
                set_transfer_token(non_empty_token(&lb.block_token));
                let appended = client_stream_block(
                    &client_name,
                    &lb.b.pool_id,
                    lb.b.block_id,
                    lb.b.generation_stamp,
                    defaults.bytes_per_checksum,
                    &nodes,
                    STAGE_APPEND,
                    existing,
                    room,
                    &peek_buf[..peek_n],
                    &mut body_reader,
                )?;
                previous = Some(ExtendedBlockProto {
                    pool_id: lb.b.pool_id.clone(),
                    block_id: lb.b.block_id,
                    generation_stamp: lb.b.generation_stamp,
                    num_bytes: Some(existing + appended),
                });
            } else {
                previous = Some(lb.b.clone());
            }
        } else {
            previous = Some(lb.b.clone());
        }
    }

    let mut active_block: Option<ExtendedBlockProto> = None;
    let append_loop_res: Result<(), HdfsError> = (|| {
        loop {
            let peek_cap = usize::try_from(file_block_size)
                .unwrap_or(STREAM_PEEK_BYTES)
                .clamp(1, STREAM_PEEK_BYTES);
            let peek_n = read_up_to(&mut body_reader, &mut peek_buf[..peek_cap])
                .map_err(|e| HdfsError::Protocol(e.to_string()))?;
            if peek_n == 0 {
                break;
            }
            let added: AddBlockResponseProto = rpc_call(
                &mut conn.client,
                "addBlock",
                &AddBlockRequestProto {
                    src: fs_path.to_string(),
                    client_name: client_name.clone(),
                    previous: previous.clone(),
                    exclude_nodes: Vec::new(),
                    file_id,
                    favored_nodes: Vec::new(),
                    flags: Vec::new(),
                },
            )?;
            let lb = added.block;
            active_block = Some(lb.b.clone());
            let nodes = transfer_nodes_from_located(&lb);
            if nodes.is_empty() {
                return Err(HdfsError::Protocol("addBlock returned no DataNodes".into()));
            }
            set_transfer_token(non_empty_token(&lb.block_token));
            let block_written = client_stream_block(
                &client_name,
                &lb.b.pool_id,
                lb.b.block_id,
                lb.b.generation_stamp,
                defaults.bytes_per_checksum,
                &nodes,
                STAGE_CREATE,
                0,
                file_block_size,
                &peek_buf[..peek_n],
                &mut body_reader,
            )?;
            active_block = None;
            previous = Some(ExtendedBlockProto {
                pool_id: lb.b.pool_id,
                block_id: lb.b.block_id,
                generation_stamp: lb.b.generation_stamp,
                num_bytes: Some(block_written),
            });
            if block_written < file_block_size {
                break;
            }
        }
        Ok(())
    })();

    let fully_consumed = body_reader.is_fully_consumed();
    drop(body_reader);

    if let Err(err) = append_loop_res {
        if let Some(blk) = active_block {
            let _: Result<AbandonBlockResponseProto, _> = rpc_call(
                &mut conn.client,
                "abandonBlock",
                &AbandonBlockRequestProto {
                    b: blk,
                    src: fs_path.to_string(),
                    holder: client_name.clone(),
                    file_id,
                },
            );
        }
        return Err(err);
    }

    let _: CompleteResponseProto = rpc_call(
        &mut conn.client,
        "complete",
        &CompleteRequestProto {
            src: fs_path.to_string(),
            client_name,
            last: previous,
            file_id,
        },
    )?;
    checkin_nn(nn_addr, user, conn.client);

    if !fully_consumed {
        set_http_keep_alive(false);
    }
    let conn_hdr = http_connection_header();
    let header = format!("HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: {conn_hdr}\r\n\r\n");
    stream
        .write_all(header.as_bytes())
        .map_err(|e| HdfsError::Protocol(e.to_string()))
}

fn on_open(
    stream: &mut TcpStream,
    state: &HttpState,
    fs_path: &str,
    query: &str,
    head_only: bool,
) -> Result<(), HdfsError> {
    let offset = query_param_ci(query, "offset")
        .filter(|v| !v.is_empty())
        .map(|v| {
            v.parse::<u64>()
                .map_err(|_| HdfsError::InvalidArgument(format!("Invalid offset: {v}")))
        })
        .transpose()?
        .unwrap_or(0);
    let req_len = query_param_ci(query, "length")
        .filter(|v| !v.is_empty())
        .map(|v| {
            v.parse::<u64>()
                .map_err(|_| HdfsError::InvalidArgument(format!("Invalid length: {v}")))
        })
        .transpose()?;

    let nn_addr = resolve_nn_addr(state, query)?;
    let user = resolve_user(query);
    let mut conn = checkout_nn(&nn_addr, &user)?;
    let client_name = format!("WebHDFS_DN_{}", state.uuid);

    // Single RPC: getBlockLocations returns both file_length and located blocks.
    let loc_req = GetBlockLocationsRequestProto {
        src: fs_path.to_string(),
        offset,
        length: req_len.unwrap_or(i64::MAX as u64),
    };
    let loc_resp: GetBlockLocationsResponseProto =
        rpc_call_retry(&nn_addr, &user, &mut conn, "getBlockLocations", &loc_req)?;
    checkin_nn(nn_addr, user, conn.client);

    let Some(mut locations) = loc_resp.locations else {
        return Err(HdfsError::NotFound(format!(
            "File does not exist: {fs_path}"
        )));
    };
    let file_len = resolve_visible_webhdfs_length(state, &mut locations)?;
    if offset > file_len {
        return Err(HdfsError::InvalidArgument(format!(
            "Offset {offset} exceeds file length {file_len}"
        )));
    }
    let avail = file_len - offset;
    let to_read = match req_len {
        Some(l) => avail.min(l),
        None => avail,
    };

    let conn_hdr = http_connection_header();
    let header = format!(
        "HTTP/1.1 200 OK\r\nAccess-Control-Allow-Methods: GET\r\nAccess-Control-Allow-Origin: *\r\nContent-Type: application/octet-stream\r\nContent-Length: {to_read}\r\nConnection: {conn_hdr}\r\n\r\n"
    );
    stream
        .write_all(header.as_bytes())
        .map_err(|e| HdfsError::Protocol(e.to_string()))?;
    if head_only || to_read == 0 {
        return Ok(());
    }

    // Headers are already on the wire; any mid-stream error must close the socket
    // rather than writing a JSON error body onto the binary payload.
    let mut remaining = to_read;
    let mut cur = offset;
    for lb in &locations.blocks {
        if remaining == 0 {
            break;
        }
        let b_start = lb.offset;
        let b_len = lb.b.num_bytes.unwrap_or(0);
        let b_end = b_start.saturating_add(b_len);
        if cur >= b_end || cur < b_start {
            continue;
        }
        let in_block_off = cur - b_start;
        let take = remaining.min(b_len - in_block_off);

        // Fast path: stream directly from local finalized replica with CRC verification
        // (when block tokens are enabled, use the DataTransfer path so token verification runs).
        if !state.replicas.tokens_enabled() {
            match stream_local_block(
                &state.replicas,
                &lb.b.pool_id,
                lb.b.block_id,
                lb.b.generation_stamp,
                in_block_off,
                take,
                stream,
            ) {
                Ok(Some(emitted)) => {
                    cur += emitted;
                    remaining = remaining.saturating_sub(emitted);
                    continue;
                }
                Ok(None) => {}
                Err(_) => {
                    set_http_keep_alive(false);
                    return Ok(());
                }
            }
        }

        // Fallback: stream packets from peer DataNode directly to HTTP socket.
        let mut nodes = transfer_nodes_from_located(lb);
        if nodes.is_empty() {
            set_http_keep_alive(false);
            return Ok(());
        }
        if let Some(pos) = nodes.iter().position(|n| n.uuid == state.uuid) {
            nodes.swap(0, pos);
        }
        set_transfer_token(non_empty_token(&lb.block_token));
        match client_read_block_to_writer(
            &client_name,
            &lb.b.pool_id,
            lb.b.block_id,
            lb.b.generation_stamp,
            &nodes,
            in_block_off,
            take,
            stream,
        ) {
            Ok(emitted) => {
                cur += emitted;
                remaining = remaining.saturating_sub(emitted);
            }
            Err(_) => {
                set_http_keep_alive(false);
                return Ok(());
            }
        }
    }

    if remaining > 0 {
        set_http_keep_alive(false);
    }
    Ok(())
}

/// Determine the readable length of an incomplete file as Hadoop's
/// WebHdfsHandler does through DFSInputStream.getVisibleLength().
fn resolve_visible_webhdfs_length(
    state: &HttpState,
    locations: &mut hdfs_proto::vendor::hadoop::hdfs::LocatedBlocksProto,
) -> Result<u64, HdfsError> {
    if locations.is_last_block_complete {
        return Ok(locations.file_length);
    }
    let Some(mut last) = locations.last_block.clone() else {
        return Ok(locations.file_length);
    };
    crate::ipc::authorize_visible_length(
        &state.replicas,
        &last.b,
        non_empty_token(&last.block_token).as_ref(),
        hdfs_pqe::current_rpc_security().requires_pqe(),
    )
    .map_err(HdfsError::Protocol)?;
    let local = state.replicas.locate(last.b.block_id).filter(|replica| {
        !replica.block_pool_id.is_empty()
            && replica.block_pool_id == last.b.pool_id
            && replica.generation >= last.b.generation_stamp
    });
    let visible = match local {
        Some(replica) => replica.length,
        None => crate::ipc::client_replica_visible_length(
            &last.b,
            &transfer_nodes_from_located(&last),
            non_empty_token(&last.block_token).as_ref(),
        )?,
    };
    last.b.num_bytes = Some(visible);
    locations
        .blocks
        .retain(|b| b.b.block_id != last.b.block_id && b.offset < last.offset);
    if visible > 0 {
        locations.blocks.push(last.clone());
    }
    Ok(last.offset.saturating_add(visible))
}

fn on_get_file_checksum(
    stream: &mut TcpStream,
    state: &HttpState,
    fs_path: &str,
    query: &str,
    head_only: bool,
) -> Result<(), HdfsError> {
    let nn_addr = resolve_nn_addr(state, query)?;
    let user = resolve_user(query);
    let mut conn = checkout_nn(&nn_addr, &user)?;
    let defaults = get_cached_server_defaults(&nn_addr, &user, &mut conn)?;
    let client_name = format!("WebHDFS_DN_{}", state.uuid);

    let info: GetFileInfoResponseProto = rpc_call_retry(
        &nn_addr,
        &user,
        &mut conn,
        "getFileInfo",
        &GetFileInfoRequestProto {
            src: fs_path.to_string(),
        },
    )?;
    let Some(fs) = info.fs else {
        checkin_nn(nn_addr, user, conn.client);
        return Err(HdfsError::NotFound(format!(
            "File does not exist: {fs_path}"
        )));
    };

    let loc_resp: GetBlockLocationsResponseProto = rpc_call(
        &mut conn.client,
        "getBlockLocations",
        &GetBlockLocationsRequestProto {
            src: fs_path.to_string(),
            offset: 0,
            length: fs.length,
        },
    )?;
    checkin_nn(nn_addr, user, conn.client);
    let blocks = loc_resp.locations.map(|l| l.blocks).unwrap_or_default();

    let mut combined = Vec::new();
    let mut bytes_per_crc = defaults.bytes_per_checksum;
    let mut crc_per_block = 0u64;
    let mut crc_name = "CRC32C";

    for lb in &blocks {
        let nodes = transfer_nodes_from_located(lb);
        if nodes.is_empty() {
            return Err(HdfsError::Protocol(format!(
                "No DataNode replicas for block {}",
                lb.b.block_id
            )));
        }
        set_transfer_token(non_empty_token(&lb.block_token));
        let (bpc, cpb, digest, ctype) = client_block_checksum(
            &client_name,
            &lb.b.pool_id,
            lb.b.block_id,
            lb.b.generation_stamp,
            lb.b.num_bytes.unwrap_or(0),
            &nodes,
        )?;
        bytes_per_crc = bpc;
        if crc_per_block == 0 {
            crc_per_block = cpb;
        }
        crc_name = match ChecksumTypeProto::try_from(ctype) {
            Ok(ChecksumTypeProto::ChecksumCrc32) => "CRC32",
            _ => "CRC32C",
        };
        combined.extend_from_slice(&digest);
    }

    let final_md5 = md5_digest(&combined);
    let mut writable = Vec::with_capacity(4 + 8 + 16);
    writable.extend_from_slice(&bytes_per_crc.to_be_bytes());
    writable.extend_from_slice(&crc_per_block.to_be_bytes());
    writable.extend_from_slice(&final_md5);
    let mut hex = String::with_capacity(writable.len() * 2);
    for b in &writable {
        hex.push_str(&format!("{b:02x}"));
    }
    let algorithm = format!("MD5-of-{crc_per_block}MD5-of-{bytes_per_crc}{crc_name}");
    let body = format!(
        "{{\"FileChecksum\":{{\"algorithm\":\"{algorithm}\",\"bytes\":\"{hex}\",\"length\":{}}}}}",
        writable.len()
    );
    let payload = if head_only {
        b"".as_slice()
    } else {
        body.as_bytes()
    };
    let conn_hdr = http_connection_header();
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: {conn_hdr}\r\n\r\n",
        payload.len()
    );
    let mut combined_resp = Vec::with_capacity(header.len() + payload.len());
    combined_resp.extend_from_slice(header.as_bytes());
    combined_resp.extend_from_slice(payload);
    stream
        .write_all(&combined_resp)
        .map_err(|e| HdfsError::Protocol(e.to_string()))
}

#[derive(Clone, Copy)]
struct ServerDefaults {
    block_size: u64,
    replication: u32,
    bytes_per_checksum: u32,
}

struct PooledRpc {
    addr: String,
    user: String,
    client: RpcClient<TcpStream>,
    last_used: Instant,
}

struct CheckedOutRpc {
    client: RpcClient<TcpStream>,
    from_pool: bool,
}

fn nn_pool() -> &'static Mutex<Vec<PooledRpc>> {
    static POOL: OnceLock<Mutex<Vec<PooledRpc>>> = OnceLock::new();
    POOL.get_or_init(|| Mutex::new(Vec::new()))
}

fn defaults_cache() -> &'static Mutex<Vec<(String, ServerDefaults, Instant)>> {
    static CACHE: OnceLock<Mutex<Vec<(String, ServerDefaults, Instant)>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(Vec::new()))
}

fn checkout_nn(addr: &str, user: &str) -> Result<CheckedOutRpc, HdfsError> {
    if hdfs_pqe::current_rpc_security().requires_pqe() {
        return Ok(CheckedOutRpc {
            client: connect_nn(addr, user)?,
            from_pool: false,
        });
    }
    let mut pool = nn_pool().lock().unwrap_or_else(|e| e.into_inner());
    let now = Instant::now();
    pool.retain(|entry| now.duration_since(entry.last_used) < NN_POOL_TTL);
    while let Some(pos) = pool
        .iter()
        .rposition(|entry| entry.addr == addr && entry.user == user)
    {
        let entry = pool.swap_remove(pos);
        if entry.client.is_socket_healthy() {
            return Ok(CheckedOutRpc {
                client: entry.client,
                from_pool: true,
            });
        }
    }
    drop(pool);
    Ok(CheckedOutRpc {
        client: connect_nn(addr, user)?,
        from_pool: false,
    })
}

fn checkin_nn(addr: String, user: String, client: RpcClient<TcpStream>) {
    if hdfs_pqe::current_rpc_security().requires_pqe() {
        return;
    }
    let mut pool = nn_pool().lock().unwrap_or_else(|e| e.into_inner());
    let now = Instant::now();
    pool.retain(|entry| now.duration_since(entry.last_used) < NN_POOL_TTL);
    if pool.len() >= NN_POOL_MAX_IDLE {
        pool.remove(0);
    }
    pool.push(PooledRpc {
        addr,
        user,
        client,
        last_used: now,
    });
}

fn get_cached_server_defaults(
    addr: &str,
    user: &str,
    conn: &mut CheckedOutRpc,
) -> Result<ServerDefaults, HdfsError> {
    {
        let mut cache = defaults_cache().lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        cache.retain(|(_, _, ts)| now.duration_since(*ts) < DEFAULTS_CACHE_TTL);
        if let Some((_, d, _)) = cache.iter().find(|(a, _, _)| a == addr) {
            return Ok(*d);
        }
    }
    let resp: GetServerDefaultsResponseProto = rpc_call_retry(
        addr,
        user,
        conn,
        "getServerDefaults",
        &GetServerDefaultsRequestProto {},
    )?;
    let d = resp.server_defaults;
    let _ = ChecksumTypeProto::try_from(d.checksum_type.unwrap_or(2));
    let defaults = ServerDefaults {
        block_size: d.block_size.max(512),
        replication: d.replication.max(1),
        bytes_per_checksum: d.bytes_per_checksum.max(1),
    };
    let mut cache = defaults_cache().lock().unwrap_or_else(|e| e.into_inner());
    cache.retain(|(a, _, _)| a != addr);
    if cache.len() >= 16 {
        cache.remove(0);
    }
    cache.push((addr.to_string(), defaults, Instant::now()));
    Ok(defaults)
}

fn connect_nn(addr: &str, user: &str) -> Result<RpcClient<TcpStream>, HdfsError> {
    let stream = TcpStream::connect(addr)
        .map_err(|e| HdfsError::Protocol(format!("cannot connect to NameNode {addr}: {e}")))?;
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(WEBHDFS_IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(WEBHDFS_IO_TIMEOUT));
    RpcClient::handshake(stream, user, [0u8; CLIENT_ID_LEN], CLIENT_PROTOCOL, 1)
}

fn rpc_call_retry<Req: Message, Resp: Message + Default>(
    addr: &str,
    user: &str,
    conn: &mut CheckedOutRpc,
    method: &str,
    req: &Req,
) -> Result<Resp, HdfsError> {
    match rpc_call(&mut conn.client, method, req) {
        Ok(resp) => {
            conn.from_pool = false;
            Ok(resp)
        }
        Err(HdfsError::Protocol(_)) if conn.from_pool => {
            conn.client = connect_nn(addr, user)?;
            conn.from_pool = false;
            rpc_call(&mut conn.client, method, req)
        }
        Err(err) => Err(err),
    }
}

fn rpc_call<Req: Message, Resp: Message + Default>(
    rpc: &mut RpcClient<TcpStream>,
    method: &str,
    req: &Req,
) -> Result<Resp, HdfsError> {
    let raw = rpc.call(method, &req.encode_to_vec())?;
    Resp::decode(raw.as_slice()).map_err(|e| HdfsError::Protocol(e.to_string()))
}

fn transfer_nodes_from_located(lb: &LocatedBlockProto) -> Vec<TransferNode> {
    lb.locs
        .iter()
        .map(|dn| TransferNode {
            ip: dn.id.ip_addr.clone(),
            host: dn.id.host_name.clone(),
            uuid: dn.id.datanode_uuid.clone(),
            xfer_port: dn.id.xfer_port,
            info_port: dn.id.info_port,
            ipc_port: dn.id.ipc_port,
        })
        .collect()
}

fn resolve_nn_addr(state: &HttpState, query: &str) -> Result<String, HdfsError> {
    if let Some(addr) = query_param_ci(query, "namenoderpcaddress").filter(|v| !v.is_empty()) {
        return Ok(addr);
    }
    let eps = namenode_endpoints(&state.settings, &state.extra);
    if let Some(first) = eps.first() {
        return Ok(first.rpc_address.clone());
    }
    Err(HdfsError::InvalidArgument(
        "Missing namenoderpcaddress parameter".into(),
    ))
}

fn resolve_user(query: &str) -> String {
    if let Some(doas) = query_param_ci(query, "doas").filter(|v| !v.is_empty()) {
        return doas;
    }
    if let Some(user) = query_param_ci(query, "user.name").filter(|v| !v.is_empty()) {
        return user;
    }
    "dr.who".to_string()
}

fn expects_continue(head: &str) -> bool {
    head.lines().skip(1).any(|line| {
        let Some((k, v)) = line.split_once(':') else {
            return false;
        };
        k.trim().eq_ignore_ascii_case("expect")
            && v.trim().to_ascii_lowercase().contains("100-continue")
    })
}

fn header_value<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    for line in head.lines().skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case(name) {
                return Some(v.trim());
            }
        }
    }
    None
}

/// Streaming HTTP request body reader supporting both `Content-Length` (64-bit,
/// unbounded file size) and `Transfer-Encoding: chunked` with O(64 KiB) RAM.
enum HttpBodyReader<'a> {
    Fixed {
        stream: &'a mut TcpStream,
        rest: &'a [u8],
        rest_pos: usize,
        remaining: u64,
    },
    Chunked {
        stream: &'a mut TcpStream,
        pending: Vec<u8>,
        pos: usize,
        cur_chunk_rem: usize,
        need_crlf: bool,
        finished: bool,
    },
}

impl<'a> HttpBodyReader<'a> {
    fn validate_headers(head: &str) -> Result<(), HdfsError> {
        let mut cl_count = 0usize;
        for line in head.lines().skip(1) {
            if let Some((k, v)) = line.split_once(':') {
                if k.trim().eq_ignore_ascii_case("content-length") {
                    cl_count += 1;
                    if cl_count > 1 {
                        return Err(HdfsError::InvalidArgument(
                            "Duplicate Content-Length header".into(),
                        ));
                    }
                    let cl = v.trim();
                    cl.parse::<u64>().map_err(|_| {
                        HdfsError::InvalidArgument(format!("Invalid Content-Length: {cl}"))
                    })?;
                }
            }
        }
        Ok(())
    }

    fn new(stream: &'a mut TcpStream, head: &str, rest: &'a [u8]) -> Result<Self, HdfsError> {
        Self::validate_headers(head)?;
        if let Some(te) = header_value(head, "transfer-encoding") {
            if te.to_ascii_lowercase().contains("chunked") {
                return Ok(Self::Chunked {
                    stream,
                    pending: rest.to_vec(),
                    pos: 0,
                    cur_chunk_rem: 0,
                    need_crlf: false,
                    finished: false,
                });
            }
        }
        let remaining = match header_value(head, "content-length") {
            Some(cl) => cl
                .parse::<u64>()
                .map_err(|_| HdfsError::InvalidArgument(format!("Invalid Content-Length: {cl}")))?,
            None => rest.len() as u64,
        };
        Ok(Self::Fixed {
            stream,
            rest,
            rest_pos: 0,
            remaining,
        })
    }

    fn is_fully_consumed(&self) -> bool {
        match self {
            Self::Fixed {
                rest,
                rest_pos,
                remaining,
                ..
            } => *remaining == 0 && *rest_pos == rest.len(),
            Self::Chunked {
                pending,
                pos,
                finished,
                ..
            } => *finished && *pos == pending.len(),
        }
    }
}

impl Read for HttpBodyReader<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        match self {
            Self::Fixed {
                stream,
                rest,
                rest_pos,
                remaining,
            } => {
                if *remaining == 0 {
                    return Ok(0);
                }
                if *rest_pos < rest.len() {
                    let avail = rest.len() - *rest_pos;
                    let take = usize::try_from(*remaining)
                        .unwrap_or(out.len())
                        .min(out.len())
                        .min(avail);
                    out[..take].copy_from_slice(&rest[*rest_pos..*rest_pos + take]);
                    *rest_pos += take;
                    *remaining -= take as u64;
                    return Ok(take);
                }
                let want = usize::try_from(*remaining)
                    .unwrap_or(out.len())
                    .min(out.len());
                let n = stream.read(&mut out[..want])?;
                if n == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "unexpected EOF reading WebHDFS body",
                    ));
                }
                *remaining -= n as u64;
                Ok(n)
            }
            Self::Chunked {
                stream,
                pending,
                pos,
                cur_chunk_rem,
                need_crlf,
                finished,
            } => {
                loop {
                    if *finished {
                        return Ok(0);
                    }
                    if *cur_chunk_rem > 0 {
                        let avail = pending.len() - *pos;
                        if avail > 0 {
                            let take = avail.min(*cur_chunk_rem).min(out.len());
                            out[..take].copy_from_slice(&pending[*pos..*pos + take]);
                            *pos += take;
                            *cur_chunk_rem -= take;
                            if *cur_chunk_rem == 0 {
                                *need_crlf = true;
                            }
                            if *pos >= 64 * 1024 {
                                pending.drain(..*pos);
                                *pos = 0;
                            }
                            return Ok(take);
                        }
                        // Pending buffer empty: read directly from socket into `out`!
                        pending.clear();
                        *pos = 0;
                        let want = (*cur_chunk_rem).min(out.len());
                        let n = stream.read(&mut out[..want])?;
                        if n == 0 {
                            return Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "unexpected EOF in chunk payload",
                            ));
                        }
                        *cur_chunk_rem -= n;
                        if *cur_chunk_rem == 0 {
                            *need_crlf = true;
                        }
                        return Ok(n);
                    }
                    if *need_crlf {
                        while pending.len() - *pos < 2 {
                            let mut tmp = [0u8; 4096];
                            let n = stream.read(&mut tmp)?;
                            if n == 0 {
                                return Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "unexpected EOF waiting for chunk CRLF",
                                ));
                            }
                            pending.extend_from_slice(&tmp[..n]);
                        }
                        if &pending[*pos..*pos + 2] != b"\r\n" {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "missing CRLF after chunk payload",
                            ));
                        }
                        *pos += 2;
                        *need_crlf = false;
                        if *pos >= 64 * 1024 {
                            pending.drain(..*pos);
                            *pos = 0;
                        }
                    }
                    // Parse next chunk-size line ending in \r\n
                    let line_end = loop {
                        if let Some(rel) = pending[*pos..].windows(2).position(|w| w == b"\r\n") {
                            break *pos + rel;
                        }
                        if pending.len() - *pos > MAX_CHUNK_LINE_BYTES {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "chunk header line too long",
                            ));
                        }
                        let mut tmp = [0u8; 4096];
                        let n = stream.read(&mut tmp)?;
                        if n == 0 {
                            return Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "unexpected EOF in chunk header",
                            ));
                        }
                        pending.extend_from_slice(&tmp[..n]);
                    };
                    let line = std::str::from_utf8(&pending[*pos..line_end]).map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidData, "invalid chunk header")
                    })?;
                    let size_hex = line.split(';').next().unwrap_or("").trim();
                    let chunk_size = usize::from_str_radix(size_hex, 16).map_err(|_| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("invalid chunk size: {size_hex}"),
                        )
                    })?;
                    *pos = line_end + 2;
                    if chunk_size == 0 {
                        // Consume trailing CRLF (or trailers ending in empty line) so keep-alive stays clean.
                        loop {
                            if let Some(rel) = pending[*pos..].windows(2).position(|w| w == b"\r\n")
                            {
                                *pos += rel + 2;
                                if rel == 0 {
                                    break;
                                }
                                continue;
                            }
                            if pending.len() - *pos > MAX_CHUNK_LINE_BYTES {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "chunk trailer line too long",
                                ));
                            }
                            let mut tmp = [0u8; 256];
                            let n = stream.read(&mut tmp)?;
                            if n == 0 {
                                return Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "unexpected EOF in chunk trailer",
                                ));
                            }
                            pending.extend_from_slice(&tmp[..n]);
                        }
                        *finished = true;
                        return Ok(0);
                    }
                    *cur_chunk_rem = chunk_size;
                }
            }
        }
    }
}

fn write_cors_preflight(stream: &mut TcpStream) -> std::io::Result<()> {
    let conn = http_connection_header();
    let header = format!(
        "HTTP/1.1 200 OK\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Headers: Accept\r\nAccess-Control-Allow-Methods: PUT, POST, GET, OPTIONS\r\nAccess-Control-Max-Age: 1728000\r\nContent-Length: 0\r\nConnection: {conn}\r\n\r\n"
    );
    stream.write_all(header.as_bytes())
}

fn write_webhdfs_error(
    stream: &mut TcpStream,
    status: u16,
    exception: &str,
    java_class: &str,
    message: &str,
) -> std::io::Result<()> {
    let reason = match status {
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        _ => "Internal Server Error",
    };
    let body = format!(
        "{{\"RemoteException\":{{\"exception\":\"{}\",\"javaClassName\":\"{}\",\"message\":\"{}\"}}}}",
        json_escape(exception),
        json_escape(java_class),
        json_escape(message)
    );
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes())?;
    stream.write_all(body.as_bytes())
}

fn write_webhdfs_hdfs_error(stream: &mut TcpStream, err: &HdfsError) -> std::io::Result<()> {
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
        _ => write_webhdfs_error(stream, 403, "IOException", "java.io.IOException", &msg),
    }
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
                if let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2])) {
                    out.push((hi << 4) | lo);
                    i += 3;
                } else {
                    out.push(b'%');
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

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn json_escape(value: &str) -> String {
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

fn md5_digest(data: &[u8]) -> [u8; 16] {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76a_a478,
        0xe8c7_b756,
        0x2420_70db,
        0xc1bd_ceee,
        0xf57c_0faf,
        0x4787_c62a,
        0xa830_4613,
        0xfd46_9501,
        0x6980_98d8,
        0x8b44_f7af,
        0xffff_5bb1,
        0x895c_d7be,
        0x6b90_1122,
        0xfd98_7193,
        0xa679_438e,
        0x49b4_0821,
        0xf61e_2562,
        0xc040_b340,
        0x265e_5a51,
        0xe9b6_c7aa,
        0xd62f_105d,
        0x0244_1453,
        0xd8a1_e681,
        0xe7d3_fbc8,
        0x21e1_cde6,
        0xc337_07d6,
        0xf4d5_0d87,
        0x455a_14ed,
        0xa9e3_e905,
        0xfcef_a3f8,
        0x676f_02d9,
        0x8d2a_4c8a,
        0xfffa_3942,
        0x8771_f681,
        0x6d9d_6122,
        0xfde5_380c,
        0xa4be_ea44,
        0x4bde_cfa9,
        0xf6bb_4b60,
        0xbebf_bc70,
        0x289b_7ec6,
        0xeaa1_27fa,
        0xd4ef_3085,
        0x0488_1d05,
        0xd9d4_d039,
        0xe6db_99e5,
        0x1fa2_7cf8,
        0xc4ac_5665,
        0xf429_2244,
        0x432a_ff97,
        0xab94_23a7,
        0xfc93_a039,
        0x655b_59c3,
        0x8f0c_cc92,
        0xffef_f47d,
        0x8584_5dd1,
        0x6fa8_7e4f,
        0xfe2c_e6e0,
        0xa301_4314,
        0x4e08_11a1,
        0xf753_7e82,
        0xbd3a_f235,
        0x2ad7_d2bb,
        0xeb86_d391,
    ];
    let mut state = [0x6745_2301_u32, 0xefcd_ab89, 0x98ba_dcfe, 0x1032_5476];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_le_bytes());
    for chunk in padded.as_chunks::<64>().0 {
        let mut words = [0u32; 16];
        for (index, word) in words.iter_mut().enumerate() {
            let start = index * 4;
            *word = u32::from_le_bytes([
                chunk[start],
                chunk[start + 1],
                chunk[start + 2],
                chunk[start + 3],
            ]);
        }
        let (mut a, mut b, mut c, mut d) = (state[0], state[1], state[2], state[3]);
        for i in 0..64 {
            let (f, g) = match i {
                0..=15 => ((b & c) | (!b & d), i),
                16..=31 => ((d & b) | (!d & c), (5 * i + 1) % 16),
                32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | !d), (7 * i) % 16),
            };
            let next = b.wrapping_add(
                f.wrapping_add(a)
                    .wrapping_add(K[i])
                    .wrapping_add(words[g])
                    .rotate_left(S[i]),
            );
            a = d;
            d = c;
            c = b;
            b = next;
        }
        state[0] = state[0].wrapping_add(a);
        state[1] = state[1].wrapping_add(b);
        state[2] = state[2].wrapping_add(c);
        state[3] = state[3].wrapping_add(d);
    }
    let mut out = [0u8; 16];
    for (index, word) in state.iter().enumerate() {
        out[index * 4..index * 4 + 4].copy_from_slice(&word.to_le_bytes());
    }
    out
}

fn non_empty_token(
    tok: &hdfs_proto::vendor::hadoop::common::TokenProto,
) -> Option<hdfs_proto::vendor::hadoop::common::TokenProto> {
    if tok.identifier.is_empty() && tok.password.is_empty() {
        None
    } else {
        Some(tok.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::thread;

    #[test]
    fn streaming_body_reader_fixed_and_chunked() {
        // Fixed Content-Length spanning initial rest + socket bytes
        let payload: Vec<u8> = (0..(200 * 1024 + 19)).map(|i| (i % 251) as u8).collect();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let send_payload = payload[100..].to_vec();
        let t = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            s.write_all(&send_payload).unwrap();
        });
        let mut client = TcpStream::connect(addr).unwrap();
        let head = format!(
            "PUT /webhdfs/v1/x?op=CREATE HTTP/1.1\r\nContent-Length: {}\r\n",
            payload.len()
        );
        let mut reader = HttpBodyReader::new(&mut client, &head, &payload[..100]).unwrap();
        let mut got = Vec::new();
        reader.read_to_end(&mut got).unwrap();
        assert!(reader.is_fully_consumed());
        assert_eq!(got, payload);
        t.join().unwrap();

        // Transfer-Encoding: chunked across multiple chunks
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let t = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            s.write_all(b"5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n")
                .unwrap();
        });
        let mut client = TcpStream::connect(addr).unwrap();
        let head = "PUT /webhdfs/v1/x?op=CREATE HTTP/1.1\r\nTransfer-Encoding: chunked\r\n";
        let mut reader = HttpBodyReader::new(&mut client, head, b"").unwrap();
        let mut got = Vec::new();
        reader.read_to_end(&mut got).unwrap();
        assert!(reader.is_fully_consumed());
        assert_eq!(got, b"hello world");
        t.join().unwrap();
    }

    #[test]
    fn body_reader_rejects_truncated_and_pipelined_and_bad_trailers() {
        // 1. Truncated Content-Length returns UnexpectedEof
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let t = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            s.write_all(b"short").unwrap();
        });
        let mut client = TcpStream::connect(addr).unwrap();
        let head = "PUT /webhdfs/v1/x?op=CREATE HTTP/1.1\r\nContent-Length: 100\r\n";
        let mut reader = HttpBodyReader::new(&mut client, head, b"").unwrap();
        let mut got = Vec::new();
        let err = reader.read_to_end(&mut got).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert!(!reader.is_fully_consumed());
        t.join().unwrap();

        // 2. Truncated chunked trailer (EOF before terminating CRLF) returns UnexpectedEof
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let t = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            s.write_all(b"5\r\nhello\r\n0\r\nX-Trail: abc").unwrap();
        });
        let mut client = TcpStream::connect(addr).unwrap();
        let head = "PUT /webhdfs/v1/x?op=CREATE HTTP/1.1\r\nTransfer-Encoding: chunked\r\n";
        let mut reader = HttpBodyReader::new(&mut client, head, b"").unwrap();
        let mut got = Vec::new();
        let err = reader.read_to_end(&mut got).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert!(!reader.is_fully_consumed());
        t.join().unwrap();

        // 3. Oversized chunked trailer (> MAX_CHUNK_LINE_BYTES) returns InvalidData
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let t = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut payload = b"0\r\n".to_vec();
            payload.extend(std::iter::repeat_n(b'a', MAX_CHUNK_LINE_BYTES + 64));
            let _ = s.write_all(&payload);
        });
        let mut client = TcpStream::connect(addr).unwrap();
        let head = "PUT /webhdfs/v1/x?op=CREATE HTTP/1.1\r\nTransfer-Encoding: chunked\r\n";
        let mut reader = HttpBodyReader::new(&mut client, head, b"").unwrap();
        let mut got = Vec::new();
        let err = reader.read_to_end(&mut got).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(!reader.is_fully_consumed());
        t.join().unwrap();

        // 4. Trailing pipelined bytes mark is_fully_consumed() == false
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let t = thread::spawn(move || {
            let (_s, _) = listener.accept().unwrap();
        });
        let mut client = TcpStream::connect(addr).unwrap();
        let head = "PUT /webhdfs/v1/x?op=CREATE HTTP/1.1\r\nContent-Length: 5\r\n";
        let mut reader =
            HttpBodyReader::new(&mut client, head, b"helloGET / HTTP/1.1\r\n").unwrap();
        let mut got = Vec::new();
        reader.read_to_end(&mut got).unwrap();
        assert_eq!(got, b"hello");
        assert!(!reader.is_fully_consumed());
        t.join().unwrap();

        // 5. Duplicate Content-Length rejected by validate_headers
        assert!(HttpBodyReader::validate_headers(
            "PUT /webhdfs/v1/x?op=CREATE HTTP/1.1\r\nContent-Length: 0\r\nContent-Length: 5\r\n"
        )
        .is_err());

        // 6. Each WebHDFS write request gets a distinct lease holder name
        let a = next_webhdfs_client_name("dn-1");
        let b = next_webhdfs_client_name("dn-1");
        assert_ne!(a, b);
    }
}
