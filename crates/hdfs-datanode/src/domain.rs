//! Unix domain socket listener for short-circuit reads.
//!
//! Hadoop binds `dfs.domain.socket.path` after replacing `_PORT` with the
//! DataNode transfer port. File descriptors travel with `SCM_RIGHTS`.

use std::io::{self, Read, Write};

use hdfs_proto::vendor::hadoop::hdfs::{
    BlockOpResponseProto, OpRequestShortCircuitAccessProto, ReleaseShortCircuitAccessRequestProto,
    ReleaseShortCircuitAccessResponseProto, ShortCircuitFdResponse, ShortCircuitShmRequestProto,
    ShortCircuitShmResponseProto, ShortCircuitShmSlotProto, Status,
};
use prost::Message;

use crate::replica::{self, ReplicaSet};
use crate::short_circuit::{
    locate_for_short_circuit, ShmId, ShortCircuitRegistry, SlotId, CURRENT_BLOCK_FORMAT_VERSION,
};

/// Hadoop `Op` codes.
pub const OP_REQUEST_SHORT_CIRCUIT_FDS: u8 = 87;
pub const OP_RELEASE_SHORT_CIRCUIT_FDS: u8 = 88;
pub const OP_REQUEST_SHORT_CIRCUIT_SHM: u8 = 89;
pub const DATA_TRANSFER_VERSION: u16 = 28;

/// Bind and serve the domain socket until the process exits.
#[cfg(unix)]
pub fn domain_loop(path: String, replicas: ReplicaSet) {
    let _ = std::fs::remove_file(&path);
    let listener = match std::os::unix::net::UnixListener::bind(&path) {
        Ok(listener) => listener,
        Err(err) => {
            tracing::warn!(%path, %err, "cannot bind domain socket");
            return;
        }
    };
    tracing::info!(%path, "datanode domain socket listening");
    for conn in listener.incoming() {
        let Ok(stream) = conn else {
            continue;
        };
        let replicas = replicas.clone();
        let _ = std::thread::Builder::new()
            .name("domain-xceiver".into())
            .spawn(move || {
                if let Err(err) = serve_domain_connection(stream, &replicas) {
                    tracing::debug!(%err, "domain connection closed");
                }
            });
    }
}

#[cfg(not(unix))]
pub fn domain_loop(_path: String, _replicas: ReplicaSet) {}

/// `RELEASE_SHORT_CIRCUIT_FDS` on the TCP data port.
pub fn release_on_tcp(
    stream: &mut impl Write,
    body: &[u8],
    registry: &ShortCircuitRegistry,
) -> io::Result<()> {
    let request = match ReleaseShortCircuitAccessRequestProto::decode(body) {
        Ok(request) => request,
        Err(err) => {
            let msg = ReleaseShortCircuitAccessResponseProto {
                status: Status::ErrorInvalid as i32,
                error: Some(err.to_string()),
            };
            return write_delimited(stream, &msg.encode_to_vec());
        }
    };
    let (status, error) = match registry.unregister_slot(slot_from_proto(&request.slot_id)) {
        Ok(()) => (Status::Success, None),
        Err(err) if err.kind() == io::ErrorKind::Unsupported => (
            Status::ErrorUnsupported,
            Some("unsupported operation".into()),
        ),
        Err(err) => (Status::ErrorInvalid, Some(err.to_string())),
    };
    let msg = ReleaseShortCircuitAccessResponseProto {
        status: status as i32,
        error,
    };
    write_delimited(stream, &msg.encode_to_vec())
}

/// Serve one domain-socket client. Successful shared-memory sessions are handed
/// to the shared watcher, and this function returns.
#[cfg(unix)]
pub fn serve_domain_connection(
    stream: std::os::unix::net::UnixStream,
    replicas: &ReplicaSet,
) -> io::Result<()> {
    serve_domain_connection_with_timeout(stream, replicas, std::time::Duration::from_secs(60))
}

#[cfg(unix)]
fn serve_domain_connection_with_timeout(
    mut stream: std::os::unix::net::UnixStream,
    replicas: &ReplicaSet,
    timeout: std::time::Duration,
) -> io::Result<()> {
    let mut owned = OwnedShm::new(replicas.short_circuit().clone());
    let handoff = serve_requests(&mut stream, replicas, &mut owned, timeout)?;
    if handoff {
        crate::domain_watcher::watch(stream, owned)?;
    }
    Ok(())
}

#[cfg(unix)]
fn serve_requests(
    stream: &mut std::os::unix::net::UnixStream,
    replicas: &ReplicaSet,
    owned: &mut OwnedShm,
    timeout: std::time::Duration,
) -> io::Result<bool> {
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(std::time::Duration::from_secs(60)));
    loop {
        // Hadoop writes the transfer version before every domain-socket op.
        let mut version = [0u8; 2];
        match stream.read_exact(&mut version) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(false),
            Err(err) => return Err(err),
        }
        if u16::from_be_bytes(version) != DATA_TRANSFER_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "data transfer version",
            ));
        }
        let mut op = [0u8; 1];
        match stream.read_exact(&mut op) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(false),
            Err(err) => return Err(err),
        }
        let body = read_delimited(stream)?;
        match op[0] {
            OP_REQUEST_SHORT_CIRCUIT_FDS => {
                request_fds(stream, &body, replicas)?;
            }
            OP_RELEASE_SHORT_CIRCUIT_FDS => {
                release_fds(stream, &body, replicas.short_circuit())?;
            }
            OP_REQUEST_SHORT_CIRCUIT_SHM => {
                request_shm(stream, &body, replicas.short_circuit(), owned)?;
                // Hadoop hands this socket to the watcher after SHM setup.
                if !owned.ids.is_empty() {
                    return Ok(true);
                }
                wait_until_closed(stream);
                return Ok(false);
            }
            _ => {
                write_block_response(
                    stream,
                    Status::ErrorUnsupported,
                    None,
                    Some("op is not implemented on the domain socket"),
                )?;
            }
        }
    }
}

/// Shared-memory segments allocated for one domain-socket connection.
#[cfg(unix)]
pub(crate) struct OwnedShm {
    pub(crate) registry: ShortCircuitRegistry,
    pub(crate) ids: Vec<ShmId>,
}

#[cfg(unix)]
impl OwnedShm {
    fn new(registry: ShortCircuitRegistry) -> Self {
        Self {
            registry,
            ids: Vec::new(),
        }
    }

    fn track(&mut self, shm_id: ShmId) {
        self.ids.push(shm_id);
    }
}

#[cfg(unix)]
impl Drop for OwnedShm {
    fn drop(&mut self) {
        for shm_id in self.ids.drain(..) {
            self.registry.drop_segment(shm_id);
        }
    }
}

#[cfg(unix)]
fn wait_until_closed(stream: &mut std::os::unix::net::UnixStream) {
    let mut buf = [0u8; 1];
    loop {
        match stream.read(&mut buf) {
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

#[cfg(unix)]
fn request_shm(
    stream: &mut std::os::unix::net::UnixStream,
    body: &[u8],
    registry: &ShortCircuitRegistry,
    owned: &mut OwnedShm,
) -> io::Result<()> {
    let _request = ShortCircuitShmRequestProto::decode(body)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    if !registry.is_enabled() {
        return write_shm_response(
            stream,
            Status::ErrorUnsupported,
            None,
            Some("This datanode has not been configured to support short-circuit shared memory segments."),
        );
    }
    match registry.create_segment() {
        Ok((id, file)) => {
            owned.track(id);
            write_shm_response(
                stream,
                Status::Success,
                Some(hdfs_proto::vendor::hadoop::hdfs::ShortCircuitShmIdProto {
                    hi: id.hi,
                    lo: id.lo,
                }),
                None,
            )?;
            send_fds(stream, &[std::os::fd::AsFd::as_fd(&file)], &[0])?;
            Ok(())
        }
        Err(err) => write_shm_response(
            stream,
            Status::Error,
            None,
            Some(&format!("Failed to create shared file descriptor: {err}")),
        ),
    }
}

#[cfg(unix)]
fn request_fds(
    stream: &mut std::os::unix::net::UnixStream,
    body: &[u8],
    replicas: &ReplicaSet,
) -> io::Result<()> {
    let request = match OpRequestShortCircuitAccessProto::decode(body) {
        Ok(request) => request,
        Err(err) => {
            return write_block_response(
                stream,
                Status::ErrorInvalid,
                None,
                Some(&err.to_string()),
            );
        }
    };
    if !replicas.short_circuit().is_enabled() {
        return write_block_response(
            stream,
            Status::ErrorUnsupported,
            Some(CURRENT_BLOCK_FORMAT_VERSION),
            Some("File descriptor passing was not configured."),
        );
    }
    if request.max_version < CURRENT_BLOCK_FORMAT_VERSION {
        return write_block_response(
            stream,
            Status::ErrorUnsupported,
            Some(CURRENT_BLOCK_FORMAT_VERSION),
            Some("client short-circuit version is too old"),
        );
    }
    let block = &request.header.block;
    if let Err(err) = crate::block_tokens::check_token(
        request.header.token.as_ref(),
        &block.pool_id,
        block.block_id,
        hdfs_pqe::AccessMode::READ,
    ) {
        return write_block_response(stream, Status::ErrorAccessToken, None, Some(&err));
    }
    let Some(replica) = locate_for_short_circuit(
        replicas,
        &block.pool_id,
        block.block_id,
        block.generation_stamp,
    ) else {
        return write_block_response(stream, Status::Error, None, Some("block not found"));
    };
    if let Some(slot) = request.slot_id.as_ref() {
        if let Err(err) = replicas
            .short_circuit()
            .register_slot(slot_from_proto(slot))
        {
            return write_block_response(
                stream,
                Status::ErrorInvalid,
                None,
                Some(&err.to_string()),
            );
        }
    }
    let data = replica::open_read_nofollow(&replica.data)?;
    let meta = replica::open_read_nofollow(&replica.meta)?;
    write_block_response(
        stream,
        Status::Success,
        Some(CURRENT_BLOCK_FORMAT_VERSION),
        None,
    )?;
    let receipt = if request.supports_receipt_verification.unwrap_or(false) {
        ShortCircuitFdResponse::UseReceiptVerification as u8
    } else {
        ShortCircuitFdResponse::DoNotUseReceiptVerification as u8
    };
    send_fds(
        stream,
        &[
            std::os::fd::AsFd::as_fd(&data),
            std::os::fd::AsFd::as_fd(&meta),
        ],
        &[receipt],
    )?;
    if request.supports_receipt_verification.unwrap_or(false) {
        let mut ack = [0u8; 1];
        stream.read_exact(&mut ack)?;
    }
    Ok(())
}

#[cfg(unix)]
fn release_fds(
    stream: &mut std::os::unix::net::UnixStream,
    body: &[u8],
    registry: &ShortCircuitRegistry,
) -> io::Result<()> {
    let request = match ReleaseShortCircuitAccessRequestProto::decode(body) {
        Ok(request) => request,
        Err(err) => {
            return write_release(stream, Status::ErrorInvalid, Some(&err.to_string()));
        }
    };
    match registry.unregister_slot(slot_from_proto(&request.slot_id)) {
        Ok(()) => write_release(stream, Status::Success, None),
        Err(err) if err.kind() == io::ErrorKind::Unsupported => write_release(
            stream,
            Status::ErrorUnsupported,
            Some("unsupported operation"),
        ),
        Err(err) => write_release(stream, Status::ErrorInvalid, Some(&err.to_string())),
    }
}

fn slot_from_proto(slot: &ShortCircuitShmSlotProto) -> SlotId {
    SlotId {
        shm: crate::short_circuit::ShmId {
            hi: slot.shm_id.hi,
            lo: slot.shm_id.lo,
        },
        slot_idx: slot.slot_idx,
    }
}

#[cfg(unix)]
fn write_block_response(
    stream: &mut impl Write,
    status: Status,
    version: Option<u32>,
    message: Option<&str>,
) -> io::Result<()> {
    let msg = BlockOpResponseProto {
        status: status as i32,
        first_bad_link: None,
        checksum_response: None,
        read_op_checksum_info: None,
        message: message.map(str::to_string),
        short_circuit_access_version: version,
    };
    write_delimited(stream, &msg.encode_to_vec())
}

#[cfg(unix)]
fn write_shm_response(
    stream: &mut impl Write,
    status: Status,
    id: Option<hdfs_proto::vendor::hadoop::hdfs::ShortCircuitShmIdProto>,
    error: Option<&str>,
) -> io::Result<()> {
    let msg = ShortCircuitShmResponseProto {
        status: status as i32,
        error: error.map(str::to_string),
        id,
    };
    write_delimited(stream, &msg.encode_to_vec())
}

#[cfg(unix)]
fn write_release(stream: &mut impl Write, status: Status, error: Option<&str>) -> io::Result<()> {
    let msg = ReleaseShortCircuitAccessResponseProto {
        status: status as i32,
        error: error.map(str::to_string),
    };
    write_delimited(stream, &msg.encode_to_vec())
}

/// Send file descriptors with `SCM_RIGHTS` plus a payload.
#[cfg(unix)]
pub fn send_fds(
    stream: &std::os::unix::net::UnixStream,
    fds: &[std::os::fd::BorrowedFd<'_>],
    payload: &[u8],
) -> io::Result<()> {
    use rustix::io::IoSlice;
    use rustix::net::{sendmsg, SendAncillaryBuffer, SendAncillaryMessage, SendFlags};
    use std::mem::MaybeUninit;

    let mut space = [MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(2))];
    let mut control = SendAncillaryBuffer::new(&mut space);
    if !fds.is_empty() && !control.push(SendAncillaryMessage::ScmRights(fds)) {
        return Err(io::Error::other("SCM_RIGHTS buffer is too small"));
    }
    let iov = [IoSlice::new(payload)];
    let sent = sendmsg(stream, &iov, &mut control, SendFlags::empty()).map_err(io::Error::from)?;
    if sent != payload.len() {
        return Err(io::Error::new(
            io::ErrorKind::WriteZero,
            "short SCM_RIGHTS send",
        ));
    }
    Ok(())
}

/// Receive file descriptors sent with `SCM_RIGHTS`.
#[cfg(unix)]
pub fn recv_fds(
    stream: &std::os::unix::net::UnixStream,
    max_fds: usize,
    payload: &mut [u8],
) -> io::Result<Vec<std::os::fd::OwnedFd>> {
    use rustix::io::IoSliceMut;
    use rustix::net::{recvmsg, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags};
    use std::mem::MaybeUninit;

    let mut space = [MaybeUninit::<u8>::uninit(); rustix::cmsg_space!(ScmRights(2))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let mut iov = [IoSliceMut::new(payload)];
    let received =
        recvmsg(stream, &mut iov, &mut control, RecvFlags::empty()).map_err(io::Error::from)?;
    if received.bytes == 0 {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "domain socket closed before file descriptors arrived",
        ));
    }
    let mut fds = Vec::new();
    for message in control.drain() {
        if let RecvAncillaryMessage::ScmRights(iter) = message {
            fds.extend(iter);
        }
    }
    if fds.len() < max_fds {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("expected {max_fds} file descriptors, got {}", fds.len()),
        ));
    }
    Ok(fds)
}

pub fn read_delimited(input: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut len = 0u64;
    let mut shift = 0;
    for _ in 0..10 {
        let mut byte = [0u8; 1];
        input.read_exact(&mut byte)?;
        len |= u64::from(byte[0] & 0x7f) << shift;
        if byte[0] & 0x80 == 0 {
            let len = usize::try_from(len).unwrap_or(usize::MAX);
            if len > 8 * 1024 * 1024 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "delimited message too large",
                ));
            }
            let mut buf = vec![0u8; len];
            input.read_exact(&mut buf)?;
            return Ok(buf);
        }
        shift += 7;
    }
    Err(io::Error::new(io::ErrorKind::InvalidData, "varint"))
}

pub fn write_delimited(output: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    let mut len = bytes.len();
    loop {
        let mut byte = (len & 0x7f) as u8;
        len >>= 7;
        if len != 0 {
            byte |= 0x80;
        }
        output.write_all(&[byte])?;
        if len == 0 {
            break;
        }
    }
    output.write_all(bytes)?;
    output.flush()?;
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::fs;
    use std::io::{Read, Seek, SeekFrom};
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::thread;

    use hdfs_proto::vendor::hadoop::common::TokenProto;
    use hdfs_proto::vendor::hadoop::hdfs::{
        BaseHeaderProto, ExtendedBlockProto, ShortCircuitShmIdProto,
    };

    use crate::short_circuit::{mark_slot_valid, ShortCircuitRegistry};
    use crate::storage::BlockStorage;

    fn start_domain() -> (
        String,
        ReplicaSet,
        crate::java_layout::SampleVolume,
        thread::JoinHandle<()>,
    ) {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-rs-domain-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let mut replicas = ReplicaSet::new(storage);
        replicas.set_short_circuit(ShortCircuitRegistry::enabled());
        let path = format!(
            "/tmp/hdfs-rs-dn-{}-{}.sock",
            std::process::id(),
            sample.existing_id
        );
        let _ = fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();
        let replicas_bg = replicas.clone();
        let handle = thread::spawn(move || {
            for _ in 0..4 {
                let (stream, _) = listener.accept().unwrap();
                let replicas = replicas_bg.clone();
                thread::spawn(move || {
                    let _ = serve_domain_connection(stream, &replicas);
                });
            }
        });
        (path, replicas, sample, handle)
    }

    fn connect(path: &str) -> UnixStream {
        for _ in 0..50 {
            if let Ok(stream) = UnixStream::connect(path) {
                return stream;
            }
            thread::sleep(std::time::Duration::from_millis(20));
        }
        UnixStream::connect(path).unwrap()
    }

    #[test]
    fn domain_socket_passes_shm_and_block_fds() {
        let (path, _replicas, sample, _server) = start_domain();
        let mut shm_stream = connect(&path);
        shm_stream
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        shm_stream
            .write_all(&[OP_REQUEST_SHORT_CIRCUIT_SHM])
            .unwrap();
        write_delimited(
            &mut shm_stream,
            &ShortCircuitShmRequestProto {
                client_name: "test".into(),
                trace_info: None,
            }
            .encode_to_vec(),
        )
        .unwrap();
        let shm_resp = ShortCircuitShmResponseProto::decode(
            read_delimited(&mut shm_stream).unwrap().as_slice(),
        )
        .unwrap();
        assert_eq!(shm_resp.status, Status::Success as i32);
        let id = shm_resp.id.unwrap();
        let mut payload = [0u8; 1];
        let mut shm_fds = recv_fds(&shm_stream, 1, &mut payload).unwrap();
        let shm_file = fs::File::from(shm_fds.remove(0));
        mark_slot_valid(&shm_file, 0).unwrap();

        let mut fds_stream = connect(&path);
        fds_stream
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        fds_stream
            .write_all(&[OP_REQUEST_SHORT_CIRCUIT_FDS])
            .unwrap();
        write_delimited(
            &mut fds_stream,
            &OpRequestShortCircuitAccessProto {
                header: BaseHeaderProto {
                    block: ExtendedBlockProto {
                        pool_id: sample.pool_id.clone(),
                        block_id: sample.existing_id,
                        generation_stamp: sample.existing_generation,
                        num_bytes: Some(sample.existing_bytes.len() as u64),
                    },
                    token: Some(TokenProto {
                        identifier: Vec::new(),
                        password: Vec::new(),
                        kind: String::new(),
                        service: String::new(),
                    }),
                    trace_info: None,
                },
                max_version: 1,
                slot_id: Some(ShortCircuitShmSlotProto {
                    shm_id: ShortCircuitShmIdProto {
                        hi: id.hi,
                        lo: id.lo,
                    },
                    slot_idx: 0,
                }),
                supports_receipt_verification: Some(true),
            }
            .encode_to_vec(),
        )
        .unwrap();
        let fds_resp =
            BlockOpResponseProto::decode(read_delimited(&mut fds_stream).unwrap().as_slice())
                .unwrap();
        assert_eq!(fds_resp.status, Status::Success as i32);
        assert_eq!(fds_resp.short_circuit_access_version, Some(1));
        let mut receipt = [0u8; 1];
        let fds = recv_fds(&fds_stream, 2, &mut receipt).unwrap();
        assert_eq!(
            receipt[0],
            ShortCircuitFdResponse::UseReceiptVerification as u8
        );
        fds_stream.write_all(&[0]).unwrap();
        let mut data = fs::File::from(fds[0].try_clone().unwrap());
        let mut meta = fs::File::from(fds[1].try_clone().unwrap());
        data.seek(SeekFrom::Start(0)).unwrap();
        let mut bytes = Vec::new();
        data.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, sample.existing_bytes);
        let mut meta_bytes = Vec::new();
        meta.read_to_end(&mut meta_bytes).unwrap();
        assert!(meta_bytes.len() > 7);
        assert_eq!(&meta_bytes[0..2], &[0, 1]);

        let mut release = connect(&path);
        release
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        release.write_all(&[OP_RELEASE_SHORT_CIRCUIT_FDS]).unwrap();
        write_delimited(
            &mut release,
            &ReleaseShortCircuitAccessRequestProto {
                slot_id: ShortCircuitShmSlotProto {
                    shm_id: ShortCircuitShmIdProto {
                        hi: id.hi,
                        lo: id.lo,
                    },
                    slot_idx: 0,
                },
                trace_info: None,
            }
            .encode_to_vec(),
        )
        .unwrap();
        let released = ReleaseShortCircuitAccessResponseProto::decode(
            read_delimited(&mut release).unwrap().as_slice(),
        )
        .unwrap();
        assert_eq!(released.status, Status::Success as i32);
        drop(shm_stream);
        let _ = fs::remove_file(&path);
        let _ = fs::remove_dir_all(&sample.root);
    }

    fn wait_for_segment_count(registry: &ShortCircuitRegistry, expect: usize) {
        for _ in 0..100 {
            if registry.segment_count() == expect {
                return;
            }
            thread::sleep(std::time::Duration::from_millis(20));
        }
        assert_eq!(registry.segment_count(), expect);
    }

    fn request_shm_on(path: &str) -> UnixStream {
        let mut stream = connect(path);
        stream
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        stream.write_all(&[OP_REQUEST_SHORT_CIRCUIT_SHM]).unwrap();
        write_delimited(
            &mut stream,
            &ShortCircuitShmRequestProto {
                client_name: "leak-test".into(),
                trace_info: None,
            }
            .encode_to_vec(),
        )
        .unwrap();
        let shm_resp =
            ShortCircuitShmResponseProto::decode(read_delimited(&mut stream).unwrap().as_slice())
                .unwrap();
        assert_eq!(shm_resp.status, Status::Success as i32);
        let mut payload = [0u8; 1];
        let shm_fds = recv_fds(&stream, 1, &mut payload).unwrap();
        assert_eq!(shm_fds.len(), 1);
        stream
    }

    #[test]
    fn repeated_short_circuit_connections_do_not_leak_segments() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-rs-domain-leak-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let mut replicas = ReplicaSet::new(storage);
        replicas.set_short_circuit(ShortCircuitRegistry::enabled());
        let path = format!(
            "/tmp/hdfs-rs-dn-leak-{}-{}.sock",
            std::process::id(),
            sample.existing_id
        );
        let _ = fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();
        let replicas_bg = replicas.clone();
        thread::spawn(move || {
            for conn in listener.incoming() {
                let Ok(stream) = conn else {
                    continue;
                };
                let replicas = replicas_bg.clone();
                thread::spawn(move || {
                    let _ = serve_domain_connection(stream, &replicas);
                });
            }
        });

        for _ in 0..12 {
            let stream = request_shm_on(&path);
            assert_eq!(replicas.short_circuit().segment_count(), 1);
            drop(stream);
            wait_for_segment_count(replicas.short_circuit(), 0);
        }

        // Error/EOF before a clean SHM handshake must not leave a segment.
        let mut truncated = connect(&path);
        truncated
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        drop(truncated);
        wait_for_segment_count(replicas.short_circuit(), 0);

        // Allocate a segment, then close without reading the FD payload.
        let mut early = connect(&path);
        early
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        early.write_all(&[OP_REQUEST_SHORT_CIRCUIT_SHM]).unwrap();
        write_delimited(
            &mut early,
            &ShortCircuitShmRequestProto {
                client_name: "early-close".into(),
                trace_info: None,
            }
            .encode_to_vec(),
        )
        .unwrap();
        let shm_resp =
            ShortCircuitShmResponseProto::decode(read_delimited(&mut early).unwrap().as_slice())
                .unwrap();
        assert_eq!(shm_resp.status, Status::Success as i32);
        drop(early);
        wait_for_segment_count(replicas.short_circuit(), 0);

        let _ = fs::remove_file(&path);
        let _ = fs::remove_dir_all(&sample.root);
    }

    fn serve_pair(
        replicas: &ReplicaSet,
        timeout: std::time::Duration,
    ) -> (UnixStream, thread::JoinHandle<io::Result<()>>) {
        let (server, client) = UnixStream::pair().unwrap();
        client
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        let replicas = replicas.clone();
        let handle =
            thread::spawn(move || serve_domain_connection_with_timeout(server, &replicas, timeout));
        (client, handle)
    }

    #[test]
    fn shared_memory_lives_until_client_closes_without_disabling_idle_timeouts() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-rs-domain-lifetime-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let sample = crate::java_layout::write_sample_volume(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let mut replicas = ReplicaSet::new(storage);
        replicas.set_short_circuit(ShortCircuitRegistry::enabled());
        let timeout = std::time::Duration::from_millis(100);

        let (mut shm, shm_thread) = serve_pair(&replicas, timeout);
        shm.write_all(&DATA_TRANSFER_VERSION.to_be_bytes()).unwrap();
        shm.write_all(&[OP_REQUEST_SHORT_CIRCUIT_SHM]).unwrap();
        write_delimited(
            &mut shm,
            &ShortCircuitShmRequestProto {
                client_name: "lifetime-test".into(),
                trace_info: None,
            }
            .encode_to_vec(),
        )
        .unwrap();
        let response =
            ShortCircuitShmResponseProto::decode(read_delimited(&mut shm).unwrap().as_slice())
                .unwrap();
        assert_eq!(response.status, Status::Success as i32);
        let id = response.id.unwrap();
        let mut payload = [0u8; 1];
        let mut files = recv_fds(&shm, 1, &mut payload).unwrap();
        let shm_file = fs::File::from(files.remove(0));

        // Multiple requests on one socket, with a version before every op,
        // still work after the shared-memory socket has outlived the timeout.
        let (mut requests, request_thread) =
            serve_pair(&replicas, std::time::Duration::from_secs(5));
        for slot_idx in 0..3 {
            mark_slot_valid(&shm_file, slot_idx).unwrap();
            let slot = ShortCircuitShmSlotProto {
                shm_id: ShortCircuitShmIdProto {
                    hi: id.hi,
                    lo: id.lo,
                },
                slot_idx,
            };
            thread::sleep(std::time::Duration::from_millis(100));
            assert_eq!(replicas.short_circuit().segment_count(), 1);

            requests
                .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
                .unwrap();
            requests.write_all(&[OP_REQUEST_SHORT_CIRCUIT_FDS]).unwrap();
            write_delimited(
                &mut requests,
                &OpRequestShortCircuitAccessProto {
                    header: BaseHeaderProto {
                        block: ExtendedBlockProto {
                            pool_id: sample.pool_id.clone(),
                            block_id: sample.existing_id,
                            generation_stamp: sample.existing_generation,
                            num_bytes: Some(sample.existing_bytes.len() as u64),
                        },
                        token: None,
                        trace_info: None,
                    },
                    max_version: 1,
                    slot_id: Some(slot),
                    supports_receipt_verification: Some(false),
                }
                .encode_to_vec(),
            )
            .unwrap();
            let response =
                BlockOpResponseProto::decode(read_delimited(&mut requests).unwrap().as_slice())
                    .unwrap();
            assert_eq!(response.status, Status::Success as i32);
            let fds = recv_fds(&requests, 2, &mut payload).unwrap();
            assert_eq!(fds.len(), 2);

            requests
                .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
                .unwrap();
            requests.write_all(&[OP_RELEASE_SHORT_CIRCUIT_FDS]).unwrap();
            write_delimited(
                &mut requests,
                &ReleaseShortCircuitAccessRequestProto {
                    slot_id: slot,
                    trace_info: None,
                }
                .encode_to_vec(),
            )
            .unwrap();
            let released = ReleaseShortCircuitAccessResponseProto::decode(
                read_delimited(&mut requests).unwrap().as_slice(),
            )
            .unwrap();
            assert_eq!(released.status, Status::Success as i32);
        }
        drop(requests);
        request_thread.join().unwrap().unwrap();

        // Ordinary idle request sockets still time out.
        let (mut idle, idle_thread) = serve_pair(&replicas, timeout);
        assert_eq!(idle.read(&mut [0u8; 1]).unwrap(), 0);
        assert!(idle_thread.join().unwrap().is_err());

        // Closing the client removes the shared-memory segment.
        shm_thread.join().unwrap().unwrap();
        drop(shm);
        wait_for_segment_count(replicas.short_circuit(), 0);
        drop(replicas);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn idle_shared_memory_connections_release_handler_threads_and_free_slots() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-rs-domain-watch-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let sample = crate::java_layout::write_sample_volume(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let mut replicas = ReplicaSet::new(storage);
        replicas.set_short_circuit(ShortCircuitRegistry::enabled());
        let timeout = std::time::Duration::from_millis(100);

        let mut clients = Vec::new();
        for _ in 0..16 {
            let (mut client, handler) = serve_pair(&replicas, timeout);
            client
                .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
                .unwrap();
            client.write_all(&[OP_REQUEST_SHORT_CIRCUIT_SHM]).unwrap();
            write_delimited(
                &mut client,
                &ShortCircuitShmRequestProto {
                    client_name: "watcher-test".into(),
                    trace_info: None,
                }
                .encode_to_vec(),
            )
            .unwrap();
            let response = ShortCircuitShmResponseProto::decode(
                read_delimited(&mut client).unwrap().as_slice(),
            )
            .unwrap();
            assert_eq!(response.status, Status::Success as i32);
            let id = response.id.unwrap();
            let mut fds = recv_fds(&client, 1, &mut [0u8; 1]).unwrap();
            let file = fs::File::from(fds.remove(0));
            mark_slot_valid(&file, 0).unwrap();
            let slot = crate::short_circuit::SlotId {
                shm: ShmId {
                    hi: id.hi,
                    lo: id.lo,
                },
                slot_idx: 0,
            };
            replicas.short_circuit().register_slot(slot).unwrap();

            // The connection handler must exit while the idle client stays open.
            let start = std::time::Instant::now();
            while !handler.is_finished() {
                assert!(
                    start.elapsed() < std::time::Duration::from_secs(5),
                    "idle shared-memory connection still holds its handler thread"
                );
                thread::sleep(std::time::Duration::from_millis(10));
            }
            handler.join().unwrap().unwrap();
            clients.push((client, file, slot));
        }

        #[cfg(target_os = "linux")]
        {
            let watchers = fs::read_dir("/proc/self/task")
                .unwrap()
                .filter_map(|task| fs::read_to_string(task.ok()?.path().join("comm")).ok())
                .filter(|name| name.trim_end() == crate::domain_watcher::WATCHER_THREAD)
                .count();
            assert_eq!(watchers, 1);
        }

        // An FD-request socket that has already served a request still times out.
        let (mut request, request_handler) = serve_pair(&replicas, timeout);
        let first_slot = clients[0].2;
        replicas
            .short_circuit()
            .unregister_slot(first_slot)
            .unwrap();
        mark_slot_valid(&clients[0].1, 0).unwrap();
        request
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        request.write_all(&[OP_REQUEST_SHORT_CIRCUIT_FDS]).unwrap();
        write_delimited(
            &mut request,
            &OpRequestShortCircuitAccessProto {
                header: BaseHeaderProto {
                    block: ExtendedBlockProto {
                        pool_id: sample.pool_id.clone(),
                        block_id: sample.existing_id,
                        generation_stamp: sample.existing_generation,
                        num_bytes: Some(sample.existing_bytes.len() as u64),
                    },
                    token: None,
                    trace_info: None,
                },
                max_version: 1,
                slot_id: Some(ShortCircuitShmSlotProto {
                    shm_id: ShortCircuitShmIdProto {
                        hi: first_slot.shm.hi,
                        lo: first_slot.shm.lo,
                    },
                    slot_idx: 0,
                }),
                supports_receipt_verification: Some(false),
            }
            .encode_to_vec(),
        )
        .unwrap();
        let response =
            BlockOpResponseProto::decode(read_delimited(&mut request).unwrap().as_slice()).unwrap();
        assert_eq!(response.status, Status::Success as i32);
        assert_eq!(recv_fds(&request, 2, &mut [0u8; 1]).unwrap().len(), 2);
        assert_eq!(request.read(&mut [0u8; 1]).unwrap(), 0);
        assert!(request_handler.join().unwrap().is_err());

        thread::sleep(timeout * 3);
        assert_eq!(replicas.short_circuit().segment_count(), 16);

        // Half-closing the client's write side is also a disconnect.
        clients[0].0.shutdown(std::net::Shutdown::Write).unwrap();
        wait_for_segment_count(replicas.short_circuit(), 15);

        // Hadoop also closes a segment if the client writes unexpected data.
        clients[1].0.write_all(&[1]).unwrap();
        wait_for_segment_count(replicas.short_circuit(), 14);

        let mut remaining = 16;
        for (index, (client, _, slot)) in clients.drain(..).enumerate() {
            drop(client);
            remaining -= 1;
            let expected = if index == 0 { 14 } else { remaining.min(14) };
            wait_for_segment_count(replicas.short_circuit(), expected);
            assert!(replicas.short_circuit().unregister_slot(slot).is_err());
            assert!(replicas.short_circuit().register_slot(slot).is_err());
        }

        // A rejected shared-memory request keeps the ordinary timeout.
        let mut disabled = replicas.clone();
        disabled.set_short_circuit(ShortCircuitRegistry::disabled());
        let (mut rejected, rejected_handler) = serve_pair(&disabled, timeout);
        rejected
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        rejected.write_all(&[OP_REQUEST_SHORT_CIRCUIT_SHM]).unwrap();
        write_delimited(
            &mut rejected,
            &ShortCircuitShmRequestProto {
                client_name: "disabled".into(),
                trace_info: None,
            }
            .encode_to_vec(),
        )
        .unwrap();
        let response =
            ShortCircuitShmResponseProto::decode(read_delimited(&mut rejected).unwrap().as_slice())
                .unwrap();
        assert_eq!(response.status, Status::ErrorUnsupported as i32);
        assert_eq!(rejected.read(&mut [0u8; 1]).unwrap(), 0);
        rejected_handler.join().unwrap().unwrap();

        drop(disabled);
        drop(replicas);
        let _ = fs::remove_dir_all(&dir);
    }
}
