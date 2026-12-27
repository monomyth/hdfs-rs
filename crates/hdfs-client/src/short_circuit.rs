//! Short-circuit local reads over the DataNode Unix domain socket.
//!
//! When `dfs.client.read.shortcircuit` is on and `dfs.domain.socket.path` is
//! reachable, the client asks for block and meta file descriptors, verifies
//! checksums from the meta FD, and otherwise falls back to TCP.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::ToSocketAddrs;

use hdfs_proto::vendor::hadoop::common::TokenProto;
use hdfs_proto::vendor::hadoop::hdfs::{
    BaseHeaderProto, BlockOpResponseProto, OpRequestShortCircuitAccessProto,
    ReleaseShortCircuitAccessRequestProto, ReleaseShortCircuitAccessResponseProto,
    ShortCircuitFdResponse, ShortCircuitShmIdProto, ShortCircuitShmRequestProto,
    ShortCircuitShmResponseProto, ShortCircuitShmSlotProto, Status,
};
use hdfs_proto::HdfsError;
use prost::Message;

use crate::blocks::{BlockLoc, DataNode};
use crate::checksum::{parse_meta, verify_range};
use crate::transfer::{read_delimited, tcp_read_block, write_delimited};

const DATA_TRANSFER_VERSION: u16 = 28;
const OP_REQUEST_SHORT_CIRCUIT_FDS: u8 = 87;
const OP_RELEASE_SHORT_CIRCUIT_FDS: u8 = 88;
const OP_REQUEST_SHORT_CIRCUIT_SHM: u8 = 89;
const VALID_FLAG: u64 = 1 << 63;
const BYTES_PER_SLOT: u64 = 64;
const CURRENT_BLOCK_FORMAT_VERSION: u32 = 1;

/// Client settings for short-circuit reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShortCircuitClientConfig {
    pub enabled: bool,
    pub domain_socket_path: String,
    pub client_name: String,
}

impl Default for ShortCircuitClientConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            domain_socket_path: String::new(),
            client_name: "hdfs-rs".into(),
        }
    }
}

impl ShortCircuitClientConfig {
    #[must_use]
    pub fn from_extra(extra: &BTreeMap<String, String>, client_name: impl Into<String>) -> Self {
        Self {
            enabled: extra
                .get("dfs.client.read.shortcircuit")
                .is_some_and(|raw| raw.trim().eq_ignore_ascii_case("true")),
            domain_socket_path: extra
                .get("dfs.domain.socket.path")
                .map(|value| value.trim().to_string())
                .unwrap_or_default(),
            client_name: client_name.into(),
        }
    }

    #[must_use]
    pub fn socket_path(&self, port: u32) -> Option<String> {
        if !self.enabled || self.domain_socket_path.is_empty() {
            None
        } else {
            Some(self.domain_socket_path.replace("_PORT", &port.to_string()))
        }
    }
}

/// Read a block, preferring short-circuit when the DataNode is local.
pub fn read_prefer_short_circuit(
    config: &ShortCircuitClientConfig,
    loc: &BlockLoc,
    offset: u64,
    length: u64,
) -> Result<Vec<u8>, HdfsError> {
    if config.enabled {
        for node in &loc.locations {
            if !is_local_datanode(node) {
                continue;
            }
            match short_circuit_read(config, loc, node, offset, length) {
                Ok(bytes) => return Ok(bytes),
                Err(_) => continue,
            }
        }
    }
    tcp_read_block(&config.client_name, loc, offset, length)
}

fn is_local_datanode(node: &DataNode) -> bool {
    if node.ip == "127.0.0.1" || node.ip == "::1" || node.ip == "0.0.0.0" {
        return true;
    }
    if node.host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    if let Ok(hostname) = hostname() {
        if node.host.eq_ignore_ascii_case(&hostname) || node.ip == hostname {
            return true;
        }
    }
    local_ips().iter().any(|ip| ip == &node.ip)
}

fn hostname() -> Result<String, HdfsError> {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .or_else(|_| std::fs::read_to_string("/etc/hostname"))
        .map(|text| text.trim().to_string())
        .map_err(|err| HdfsError::Protocol(err.to_string()))
}

fn local_ips() -> Vec<String> {
    let mut ips = vec!["127.0.0.1".into(), "::1".into()];
    if let Ok(addrs) = ("localhost", 0).to_socket_addrs() {
        for addr in addrs {
            ips.push(addr.ip().to_string());
        }
    }
    ips
}

#[cfg(unix)]
fn short_circuit_read(
    config: &ShortCircuitClientConfig,
    loc: &BlockLoc,
    node: &DataNode,
    offset: u64,
    length: u64,
) -> Result<Vec<u8>, HdfsError> {
    let Some(path) = config.socket_path(node.xfer_port) else {
        return Err(HdfsError::Protocol("domain socket path is empty".into()));
    };
    let mut shm_stream = std::os::unix::net::UnixStream::connect(&path)
        .map_err(|err| HdfsError::Protocol(format!("{path}: {err}")))?;
    let shm = request_shm(&mut shm_stream, &config.client_name)?;
    mark_slot_valid(&shm.file, 0)?;
    let slot = ShortCircuitShmSlotProto {
        shm_id: ShortCircuitShmIdProto {
            hi: shm.hi,
            lo: shm.lo,
        },
        slot_idx: 0,
    };
    let (data_fd, meta_fd) = request_fds(&path, loc, Some(slot))?;
    let bytes = read_and_verify(data_fd, meta_fd, offset, length)?;
    let _ = release_fds(&path, &slot);
    drop(shm_stream);
    Ok(bytes)
}

#[cfg(not(unix))]
fn short_circuit_read(
    _config: &ShortCircuitClientConfig,
    _loc: &BlockLoc,
    _node: &DataNode,
    _offset: u64,
    _length: u64,
) -> Result<Vec<u8>, HdfsError> {
    Err(HdfsError::Protocol(
        "short-circuit reads require a Unix domain socket".into(),
    ))
}

struct ShmHandle {
    hi: i64,
    lo: i64,
    file: File,
}

#[cfg(unix)]
fn request_shm(
    stream: &mut std::os::unix::net::UnixStream,
    client_name: &str,
) -> Result<ShmHandle, HdfsError> {
    stream
        .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
        .map_err(io_err)?;
    stream
        .write_all(&[OP_REQUEST_SHORT_CIRCUIT_SHM])
        .map_err(io_err)?;
    write_delimited(
        stream,
        &ShortCircuitShmRequestProto {
            client_name: client_name.to_string(),
            trace_info: None,
        }
        .encode_to_vec(),
    )
    .map_err(io_err)?;
    let bytes = read_delimited(stream).map_err(io_err)?;
    let resp = ShortCircuitShmResponseProto::decode(bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if resp.status != Status::Success as i32 {
        return Err(HdfsError::Protocol(format!(
            "REQUEST_SHORT_CIRCUIT_SHM status {}",
            resp.status
        )));
    }
    let id = resp
        .id
        .ok_or_else(|| HdfsError::Protocol("SHM response omitted id".into()))?;
    let mut payload = [0u8; 1];
    let mut fds = recv_fds(stream, 1, &mut payload)?;
    let file = File::from(fds.remove(0));
    Ok(ShmHandle {
        hi: id.hi,
        lo: id.lo,
        file,
    })
}

#[cfg(unix)]
fn request_fds(
    path: &str,
    loc: &BlockLoc,
    slot: Option<ShortCircuitShmSlotProto>,
) -> Result<(File, File), HdfsError> {
    let mut fds_stream = std::os::unix::net::UnixStream::connect(path)
        .map_err(|err| HdfsError::Protocol(format!("{path}: {err}")))?;
    fds_stream
        .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
        .map_err(io_err)?;
    fds_stream
        .write_all(&[OP_REQUEST_SHORT_CIRCUIT_FDS])
        .map_err(io_err)?;
    let op = OpRequestShortCircuitAccessProto {
        header: BaseHeaderProto {
            block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                pool_id: loc.pool_id.clone(),
                block_id: loc.block_id,
                generation_stamp: loc.generation,
                num_bytes: Some(loc.length),
            },
            token: Some(TokenProto {
                identifier: Vec::new(),
                password: Vec::new(),
                kind: String::new(),
                service: String::new(),
            }),
            trace_info: None,
        },
        max_version: CURRENT_BLOCK_FORMAT_VERSION,
        slot_id: slot,
        supports_receipt_verification: Some(true),
    };
    write_delimited(&mut fds_stream, &op.encode_to_vec()).map_err(io_err)?;
    let bytes = read_delimited(&mut fds_stream).map_err(io_err)?;
    let resp = BlockOpResponseProto::decode(bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if resp.status != Status::Success as i32 {
        return Err(HdfsError::Protocol(format!(
            "REQUEST_SHORT_CIRCUIT_FDS status {} {}",
            resp.status,
            resp.message.unwrap_or_default()
        )));
    }
    let mut payload = [0u8; 1];
    let mut fds = recv_fds(&fds_stream, 2, &mut payload)?;
    if payload[0] == ShortCircuitFdResponse::UseReceiptVerification as u8 {
        fds_stream.write_all(&[0]).map_err(io_err)?;
    }
    let meta = File::from(fds.pop().unwrap());
    let data = File::from(fds.pop().unwrap());
    Ok((data, meta))
}

fn read_and_verify(
    mut data: File,
    mut meta: File,
    offset: u64,
    length: u64,
) -> Result<Vec<u8>, HdfsError> {
    let mut meta_bytes = Vec::new();
    meta.read_to_end(&mut meta_bytes)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let parsed = parse_meta(&meta_bytes).map_err(HdfsError::Protocol)?;
    data.seek(SeekFrom::Start(offset))
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let take = usize::try_from(length)
        .map_err(|_| HdfsError::Protocol("read length does not fit this platform".into()))?;
    let mut buf = vec![0u8; take];
    data.read_exact(&mut buf)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    // Verify checksums against the chunk-aligned window that covers the read.
    let chunk = u64::from(parsed.bytes_per_checksum.max(1));
    let aligned = offset - (offset % chunk);
    let mut window_file = data;
    window_file
        .seek(SeekFrom::Start(aligned))
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let window_len = offset.saturating_add(length).saturating_sub(aligned);
    let mut window = vec![0u8; usize::try_from(window_len).unwrap_or(0)];
    if window_file.read_exact(&mut window).is_ok() {
        verify_range(&parsed, &window, aligned).map_err(HdfsError::Protocol)?;
    } else {
        verify_range(&parsed, &buf, offset).map_err(HdfsError::Protocol)?;
    }
    Ok(buf)
}

#[cfg(unix)]
fn release_fds(path: &str, slot: &ShortCircuitShmSlotProto) -> Result<(), HdfsError> {
    let mut stream = std::os::unix::net::UnixStream::connect(path)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    stream
        .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
        .map_err(io_err)?;
    stream
        .write_all(&[OP_RELEASE_SHORT_CIRCUIT_FDS])
        .map_err(io_err)?;
    write_delimited(
        &mut stream,
        &ReleaseShortCircuitAccessRequestProto {
            slot_id: *slot,
            trace_info: None,
        }
        .encode_to_vec(),
    )
    .map_err(io_err)?;
    let bytes = read_delimited(&mut stream).map_err(io_err)?;
    let resp = ReleaseShortCircuitAccessResponseProto::decode(bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if resp.status != Status::Success as i32 {
        return Err(HdfsError::Protocol(format!(
            "RELEASE_SHORT_CIRCUIT_FDS status {}",
            resp.status
        )));
    }
    Ok(())
}

#[cfg(unix)]
fn mark_slot_valid(file: &File, slot_idx: i32) -> Result<(), HdfsError> {
    use std::os::unix::fs::FileExt;
    let offset = u64::try_from(slot_idx)
        .unwrap_or(0)
        .saturating_mul(BYTES_PER_SLOT);
    file.write_all_at(&VALID_FLAG.to_ne_bytes(), offset)
        .map_err(|err| HdfsError::Protocol(err.to_string()))
}

#[cfg(unix)]
fn recv_fds(
    stream: &std::os::unix::net::UnixStream,
    expect: usize,
    payload: &mut [u8],
) -> Result<Vec<std::os::fd::OwnedFd>, HdfsError> {
    use rustix::io::IoSliceMut;
    use rustix::net::{recvmsg, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags};
    use std::mem::MaybeUninit;

    let mut space = [MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(2))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let mut iov = [IoSliceMut::new(payload)];
    let received = recvmsg(stream, &mut iov, &mut control, RecvFlags::empty())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if received.bytes == 0 {
        return Err(HdfsError::Protocol(
            "domain socket closed before file descriptors arrived".into(),
        ));
    }
    let mut fds = Vec::new();
    for message in control.drain() {
        if let RecvAncillaryMessage::ScmRights(iter) = message {
            fds.extend(iter);
        }
    }
    if fds.len() < expect {
        return Err(HdfsError::Protocol(format!(
            "expected {expect} file descriptors, got {}",
            fds.len()
        )));
    }
    Ok(fds)
}

fn io_err(err: std::io::Error) -> HdfsError {
    HdfsError::Protocol(err.to_string())
}

/// Direct short-circuit read used by tests. Does not fall back to TCP.
pub fn short_circuit_read_block(
    config: &ShortCircuitClientConfig,
    loc: &BlockLoc,
    offset: u64,
    length: u64,
) -> Result<Vec<u8>, HdfsError> {
    let node = loc
        .locations
        .first()
        .ok_or_else(|| HdfsError::InvalidArgument("block has no datanode".into()))?;
    short_circuit_read(config, loc, node, offset, length)
}
