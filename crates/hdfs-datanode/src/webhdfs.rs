//! DataNode WebHDFS v1 handler (`/webhdfs/v1/...`).
//!
//! Matches Apache Hadoop 3.5.0 `WebHdfsHandler.java`:
//! - `PUT ?op=CREATE`: streams request body (Content-Length or chunked, with
//!   `Expect: 100-continue`) into HDFS via NameNode `ClientProtocol` +
//!   `DataTransferProtocol`, returning `201 Created` with `Location: hdfs://...`.
//! - `POST ?op=APPEND`: appends request body to an existing HDFS file,
//!   returning `200 OK`.
//! - `GET ?op=OPEN`: reads `[offset, offset + length)` from HDFS and streams
//!   `200 OK` `application/octet-stream` with CORS headers.
//! - `GET ?op=GETFILECHECKSUM`: computes Hadoop `MD5MD5CRC32FileChecksum`
//!   and returns `200 OK` `application/json`.
//! - `OPTIONS ?op=CREATE`: CORS preflight response.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use hdfs_proto::vendor::hadoop::hdfs::{
    AddBlockRequestProto, AddBlockResponseProto, AppendRequestProto, AppendResponseProto,
    ChecksumTypeProto, CompleteRequestProto, CompleteResponseProto, CreateRequestProto,
    CreateResponseProto, ExtendedBlockProto, FsPermissionProto, GetBlockLocationsRequestProto,
    GetBlockLocationsResponseProto, GetFileInfoRequestProto, GetFileInfoResponseProto,
    GetServerDefaultsRequestProto, GetServerDefaultsResponseProto, LocatedBlockProto,
};
use hdfs_proto::HdfsError;
use prost::Message;

use crate::data_xceiver::{
    client_append_block, client_block_checksum, client_read_block, client_write_block,
    set_transfer_token, TransferNode,
};
use crate::endpoints::namenode_endpoints;
use crate::http::HttpState;
use crate::rpc::{RpcClient, CLIENT_ID_LEN};

const CLIENT_PROTOCOL: &str = "org.apache.hadoop.hdfs.protocol.ClientProtocol";
const CREATE_FLAG: u32 = 0x01;
const OVERWRITE_FLAG: u32 = 0x02;
const WEBHDFS_IO_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_WEBHDFS_BODY_BYTES: usize = 256 * 1024 * 1024;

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
        let _ = write_webhdfs_hdfs_error(stream, &err);
    }
}

fn on_create(
    stream: &mut TcpStream,
    state: &HttpState,
    fs_path: &str,
    query: &str,
    head: &str,
    rest: &[u8],
) -> Result<(), HdfsError> {
    if expects_continue(head) {
        let _ = stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n");
        let _ = stream.flush();
    }
    let body = read_request_body(stream, head, rest)?;

    let nn_addr = resolve_nn_addr(state, query)?;
    let user = resolve_user(query);
    let mut rpc = connect_nn(&nn_addr, &user)?;
    let defaults = get_server_defaults(&mut rpc)?;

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

    let client_name = format!("WebHDFS_DN_{}", state.uuid);
    let created: CreateResponseProto = rpc_call(
        &mut rpc,
        "create",
        &CreateRequestProto {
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
        },
    )?;
    let file_id = created.fs.as_ref().and_then(|s| s.file_id);

    let mut previous: Option<ExtendedBlockProto> = None;
    let mut written = 0usize;
    while written < body.len() {
        let added: AddBlockResponseProto = rpc_call(
            &mut rpc,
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
        let nodes = transfer_nodes_from_located(&lb);
        if nodes.is_empty() {
            return Err(HdfsError::Protocol("addBlock returned no DataNodes".into()));
        }
        set_transfer_token(non_empty_token(&lb.block_token));
        let chunk_len = (block_size as usize).min(body.len() - written);
        let slice = &body[written..written + chunk_len];
        client_write_block(
            &client_name,
            &lb.b.pool_id,
            lb.b.block_id,
            lb.b.generation_stamp,
            defaults.bytes_per_checksum,
            &nodes,
            slice,
        )?;
        previous = Some(ExtendedBlockProto {
            pool_id: lb.b.pool_id,
            block_id: lb.b.block_id,
            generation_stamp: lb.b.generation_stamp,
            num_bytes: Some(chunk_len as u64),
        });
        written += chunk_len;
    }

    let _: CompleteResponseProto = rpc_call(
        &mut rpc,
        "complete",
        &CompleteRequestProto {
            src: fs_path.to_string(),
            client_name,
            last: previous,
            file_id,
        },
    )?;

    let location = format!("hdfs://{nn_addr}{fs_path}");
    let header = format!(
        "HTTP/1.1 201 Created\r\nLocation: {location}\r\nAccess-Control-Allow-Origin: *\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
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
    if expects_continue(head) {
        let _ = stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n");
        let _ = stream.flush();
    }
    let body = read_request_body(stream, head, rest)?;

    let nn_addr = resolve_nn_addr(state, query)?;
    let user = resolve_user(query);
    let mut rpc = connect_nn(&nn_addr, &user)?;
    let defaults = get_server_defaults(&mut rpc)?;
    let client_name = format!("WebHDFS_DN_{}", state.uuid);

    let resp: AppendResponseProto = rpc_call(
        &mut rpc,
        "append",
        &AppendRequestProto {
            src: fs_path.to_string(),
            client_name: client_name.clone(),
            flag: None,
        },
    )?;
    let file_id = resp.stat.as_ref().and_then(|s| s.file_id);
    let file_block_size = resp
        .stat
        .as_ref()
        .and_then(|s| s.blocksize)
        .filter(|&v| v > 0)
        .unwrap_or(defaults.block_size);

    let mut written = 0usize;
    let mut previous: Option<ExtendedBlockProto> = None;

    if let Some(lb) = resp.block.as_ref() {
        let existing = lb.b.num_bytes.unwrap_or(0);
        if existing < file_block_size && written < body.len() {
            let room = (file_block_size - existing) as usize;
            let take = room.min(body.len() - written);
            let nodes = transfer_nodes_from_located(lb);
            if nodes.is_empty() {
                return Err(HdfsError::Protocol("append block has no DataNodes".into()));
            }
            set_transfer_token(non_empty_token(&lb.block_token));
            client_append_block(
                &client_name,
                &lb.b.pool_id,
                lb.b.block_id,
                lb.b.generation_stamp,
                defaults.bytes_per_checksum,
                &nodes,
                existing,
                &body[written..written + take],
            )?;
            previous = Some(ExtendedBlockProto {
                pool_id: lb.b.pool_id.clone(),
                block_id: lb.b.block_id,
                generation_stamp: lb.b.generation_stamp,
                num_bytes: Some(existing + take as u64),
            });
            written += take;
        } else {
            previous = Some(lb.b.clone());
        }
    }

    while written < body.len() {
        let added: AddBlockResponseProto = rpc_call(
            &mut rpc,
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
        let nodes = transfer_nodes_from_located(&lb);
        if nodes.is_empty() {
            return Err(HdfsError::Protocol("addBlock returned no DataNodes".into()));
        }
        set_transfer_token(non_empty_token(&lb.block_token));
        let take = (file_block_size as usize).min(body.len() - written);
        client_write_block(
            &client_name,
            &lb.b.pool_id,
            lb.b.block_id,
            lb.b.generation_stamp,
            defaults.bytes_per_checksum,
            &nodes,
            &body[written..written + take],
        )?;
        previous = Some(ExtendedBlockProto {
            pool_id: lb.b.pool_id,
            block_id: lb.b.block_id,
            generation_stamp: lb.b.generation_stamp,
            num_bytes: Some(take as u64),
        });
        written += take;
    }

    let _: CompleteResponseProto = rpc_call(
        &mut rpc,
        "complete",
        &CompleteRequestProto {
            src: fs_path.to_string(),
            client_name,
            last: previous,
            file_id,
        },
    )?;

    let header = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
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
    let mut rpc = connect_nn(&nn_addr, &user)?;
    let client_name = format!("WebHDFS_DN_{}", state.uuid);

    let info: GetFileInfoResponseProto = rpc_call(
        &mut rpc,
        "getFileInfo",
        &GetFileInfoRequestProto {
            src: fs_path.to_string(),
        },
    )?;
    let Some(fs) = info.fs else {
        return Err(HdfsError::NotFound(format!(
            "File does not exist: {fs_path}"
        )));
    };
    let file_len = fs.length;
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

    let header = format!(
        "HTTP/1.1 200 OK\r\nAccess-Control-Allow-Methods: GET\r\nAccess-Control-Allow-Origin: *\r\nContent-Type: application/octet-stream\r\nContent-Length: {to_read}\r\nConnection: close\r\n\r\n"
    );
    if head_only || to_read == 0 {
        stream
            .write_all(header.as_bytes())
            .map_err(|e| HdfsError::Protocol(e.to_string()))?;
        return Ok(());
    }

    let loc_resp: GetBlockLocationsResponseProto = rpc_call(
        &mut rpc,
        "getBlockLocations",
        &GetBlockLocationsRequestProto {
            src: fs_path.to_string(),
            offset,
            length: to_read,
        },
    )?;
    let blocks = loc_resp.locations.map(|l| l.blocks).unwrap_or_default();

    let mut out = Vec::with_capacity(to_read as usize);
    let mut remaining = to_read;
    let mut cur = offset;

    for lb in &blocks {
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
        let nodes = transfer_nodes_from_located(lb);
        if nodes.is_empty() {
            return Err(HdfsError::Protocol(format!(
                "No DataNode replicas for block {}",
                lb.b.block_id
            )));
        }
        set_transfer_token(non_empty_token(&lb.block_token));
        // HDFS DataTransfer checksums are per 512-byte chunk; align down and trim.
        let bpc = 512u64;
        let chunk_start = (in_block_off / bpc) * bpc;
        let lead = (in_block_off - chunk_start) as usize;
        let aligned_end = (in_block_off + take)
            .div_ceil(bpc)
            .saturating_mul(bpc)
            .min(b_len);
        let aligned_len = aligned_end.saturating_sub(chunk_start);
        let data = client_read_block(
            &client_name,
            &lb.b.pool_id,
            lb.b.block_id,
            lb.b.generation_stamp,
            &nodes,
            chunk_start,
            aligned_len,
        )?;
        let slice_end = (lead + take as usize).min(data.len());
        let slice = if lead < slice_end {
            &data[lead..slice_end]
        } else {
            &[]
        };
        out.extend_from_slice(slice);
        cur += slice.len() as u64;
        remaining = remaining.saturating_sub(slice.len() as u64);
    }

    let actual_header = format!(
        "HTTP/1.1 200 OK\r\nAccess-Control-Allow-Methods: GET\r\nAccess-Control-Allow-Origin: *\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        out.len()
    );
    stream
        .write_all(actual_header.as_bytes())
        .and_then(|()| stream.write_all(&out))
        .map_err(|e| HdfsError::Protocol(e.to_string()))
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
    let mut rpc = connect_nn(&nn_addr, &user)?;
    let defaults = get_server_defaults(&mut rpc)?;
    let client_name = format!("WebHDFS_DN_{}", state.uuid);

    let info: GetFileInfoResponseProto = rpc_call(
        &mut rpc,
        "getFileInfo",
        &GetFileInfoRequestProto {
            src: fs_path.to_string(),
        },
    )?;
    let Some(fs) = info.fs else {
        return Err(HdfsError::NotFound(format!(
            "File does not exist: {fs_path}"
        )));
    };

    let loc_resp: GetBlockLocationsResponseProto = rpc_call(
        &mut rpc,
        "getBlockLocations",
        &GetBlockLocationsRequestProto {
            src: fs_path.to_string(),
            offset: 0,
            length: fs.length,
        },
    )?;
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
        crc_name = match ctype {
            1 => "CRC32",
            2 => "CRC32C",
            _ => "NULL",
        };
        combined.extend_from_slice(&digest);
    }

    let final_md5 = md5_digest(&combined);
    let mut writable = Vec::with_capacity(28);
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
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    stream
        .write_all(header.as_bytes())
        .and_then(|()| stream.write_all(payload))
        .map_err(|e| HdfsError::Protocol(e.to_string()))
}

struct ServerDefaults {
    block_size: u64,
    replication: u32,
    bytes_per_checksum: u32,
}

fn get_server_defaults(rpc: &mut RpcClient<TcpStream>) -> Result<ServerDefaults, HdfsError> {
    let resp: GetServerDefaultsResponseProto =
        rpc_call(rpc, "getServerDefaults", &GetServerDefaultsRequestProto {})?;
    let d = resp.server_defaults;
    let _ = ChecksumTypeProto::try_from(d.checksum_type.unwrap_or(2));
    Ok(ServerDefaults {
        block_size: d.block_size.max(512),
        replication: d.replication.max(1),
        bytes_per_checksum: d.bytes_per_checksum.max(1),
    })
}

fn connect_nn(addr: &str, user: &str) -> Result<RpcClient<TcpStream>, HdfsError> {
    let stream = TcpStream::connect(addr)
        .map_err(|e| HdfsError::Protocol(format!("cannot connect to NameNode {addr}: {e}")))?;
    let _ = stream.set_read_timeout(Some(WEBHDFS_IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(WEBHDFS_IO_TIMEOUT));
    RpcClient::handshake(stream, user, [0u8; CLIENT_ID_LEN], CLIENT_PROTOCOL, 1)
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
    std::env::var("USER").unwrap_or_else(|_| "hdfs".into())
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

fn read_request_body(
    stream: &mut TcpStream,
    head: &str,
    rest: &[u8],
) -> Result<Vec<u8>, HdfsError> {
    if let Some(te) = header_value(head, "transfer-encoding") {
        if te.to_ascii_lowercase().contains("chunked") {
            return read_chunked_body(stream, rest);
        }
    }
    let Some(cl) = header_value(head, "content-length") else {
        return Ok(rest.to_vec());
    };
    let expected: usize = cl
        .parse()
        .map_err(|_| HdfsError::InvalidArgument(format!("Invalid Content-Length: {cl}")))?;
    if expected > MAX_WEBHDFS_BODY_BYTES {
        return Err(HdfsError::InvalidArgument(format!(
            "Request body {expected} exceeds maximum {MAX_WEBHDFS_BODY_BYTES}"
        )));
    }
    let mut buf = Vec::with_capacity(expected);
    let take = rest.len().min(expected);
    buf.extend_from_slice(&rest[..take]);
    while buf.len() < expected {
        let mut tmp = vec![0u8; (expected - buf.len()).min(64 * 1024)];
        let n = stream
            .read(&mut tmp)
            .map_err(|e| HdfsError::Protocol(e.to_string()))?;
        if n == 0 {
            return Err(HdfsError::Protocol(
                "unexpected EOF reading WebHDFS body".into(),
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    Ok(buf)
}

fn read_chunked_body(stream: &mut TcpStream, initial: &[u8]) -> Result<Vec<u8>, HdfsError> {
    let mut pending = initial.to_vec();
    let mut pos = 0usize;
    let mut out = Vec::new();
    loop {
        // Read chunk-size line ending in \r\n
        let line_end = loop {
            if let Some(rel) = pending[pos..].windows(2).position(|w| w == b"\r\n") {
                break pos + rel;
            }
            let mut tmp = [0u8; 4096];
            let n = stream
                .read(&mut tmp)
                .map_err(|e| HdfsError::Protocol(e.to_string()))?;
            if n == 0 {
                return Err(HdfsError::Protocol("unexpected EOF in chunked body".into()));
            }
            pending.extend_from_slice(&tmp[..n]);
        };
        let line = std::str::from_utf8(&pending[pos..line_end])
            .map_err(|_| HdfsError::InvalidArgument("invalid chunk header".into()))?;
        let size_hex = line.split(';').next().unwrap_or("").trim();
        let chunk_size = usize::from_str_radix(size_hex, 16)
            .map_err(|_| HdfsError::InvalidArgument(format!("invalid chunk size: {size_hex}")))?;
        pos = line_end + 2;
        if chunk_size == 0 {
            break;
        }
        if out.len().saturating_add(chunk_size) > MAX_WEBHDFS_BODY_BYTES {
            return Err(HdfsError::InvalidArgument(
                "chunked body exceeds limit".into(),
            ));
        }
        while pending.len() - pos < chunk_size + 2 {
            let mut tmp = vec![0u8; 64 * 1024];
            let n = stream
                .read(&mut tmp)
                .map_err(|e| HdfsError::Protocol(e.to_string()))?;
            if n == 0 {
                return Err(HdfsError::Protocol(
                    "unexpected EOF in chunk payload".into(),
                ));
            }
            pending.extend_from_slice(&tmp[..n]);
        }
        out.extend_from_slice(&pending[pos..pos + chunk_size]);
        pos += chunk_size + 2; // skip trailing \r\n
        if pos > 64 * 1024 {
            pending.drain(..pos);
            pos = 0;
        }
    }
    Ok(out)
}

fn write_cors_preflight(stream: &mut TcpStream) -> std::io::Result<()> {
    let header = "HTTP/1.1 200 OK\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Headers: Accept\r\nAccess-Control-Allow-Methods: PUT, POST, GET, OPTIONS\r\nAccess-Control-Max-Age: 1728000\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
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
