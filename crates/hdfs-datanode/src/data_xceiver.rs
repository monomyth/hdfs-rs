//! DataTransferProtocol on the DataNode data port.
//!
//! Version 28, then one op byte, then a delimited protobuf. Reads and writes
//! stream one packet at a time. A write with downstream targets is forwarded
//! on a second connection; this process does not buffer the block.
//!
//! Phase-1 files land under `blocks/`. An adopted Java volume writes
//! `blk_<id>` and `blk_<id>_<generation>.meta` instead, and does not rewrite
//! a block file that was already there.

use crate::checksum::checksums_match;
use std::cell::RefCell;
use std::fs::{self, File};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use std::os::unix::fs::{FileExt, MetadataExt};

use hdfs_proto::vendor::hadoop::hdfs::{
    BlockChecksumOptionsProto, BlockChecksumTypeProto, BlockOpResponseProto, ChecksumProto,
    ChecksumTypeProto, ClientReadStatusProto, DatanodeIdProto, DatanodeInfoProto,
    OpBlockChecksumProto, OpBlockChecksumResponseProto, OpCopyBlockProto, OpReadBlockProto,
    OpReplaceBlockProto, OpTransferBlockProto, OpWriteBlockProto, PipelineAckProto,
    ReadOpChecksumInfoProto, Status,
};
use hdfs_proto::HdfsError;
use prost::Message;

use crate::checksum::{checksum_reader, md5, ChecksumKind, ChunkChecksum, RunningCrc};
use crate::java_layout::ReplicaState;
use crate::messages::{BlockChange, BlockEvent, Registration};
use crate::metrics::DnMetrics;
use crate::replica::{
    self, publish_live_rbw, reserve_live_rbw, RbwMeta, RbwMetaOpen, ReplicaSet, Sidecar,
};
use crate::transfer::{
    encode_data_packet_into, verify_packet_checksums, write_block_packets_stream, BlockPacketRead,
    Packet, PacketReader, PacketWriter, DEFAULT_PACKET_DATA, PQE_PACKET_DATA, PQE_PIPELINE_DEPTH,
};

/// Hadoop 3.5.0 DataNode transfer settings used by one xceiver.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct XceiverConfig {
    /// `dfs.datanode.synconclose`. Hadoop 3.5.0 defaults to `false`.
    pub sync_on_close: bool,
    /// `dfs.datanode.transferTo.allowed`. Hadoop 3.5.0 defaults to `true`.
    pub transfer_to_allowed: bool,
}

impl Default for XceiverConfig {
    fn default() -> Self {
        Self {
            sync_on_close: false,
            transfer_to_allowed: true,
        }
    }
}

impl XceiverConfig {
    /// Read the two keys from Hadoop extra config. Missing keys keep the
    /// Hadoop 3.5.0 defaults.
    #[must_use]
    pub fn from_extra(extra: &std::collections::BTreeMap<String, String>) -> Self {
        Self {
            sync_on_close: extra_bool(extra, "dfs.datanode.synconclose", false),
            transfer_to_allowed: extra_bool(extra, "dfs.datanode.transferTo.allowed", true),
        }
    }
}

fn extra_bool(
    extra: &std::collections::BTreeMap<String, String>,
    key: &str,
    default: bool,
) -> bool {
    extra
        .get(key)
        .map_or(default, |raw| raw.trim().eq_ignore_ascii_case("true"))
}

/// Whether the last packet or a `syncBlock` packet must `sync_data`.
#[must_use]
pub fn should_sync_replica(sync_block: bool, last_in_block: bool, sync_on_close: bool) -> bool {
    sync_block || (last_in_block && sync_on_close)
}

/// Window for comparing a peer replica with the local file.
pub const COMPARE_CHUNK: usize = 64 * 1024;

/// Times adoption has read another replica's bytes. Startup must stay at zero.
pub static PEER_CONTENT_READS: AtomicUsize = AtomicUsize::new(0);

/// Times finalize re-read a replica to rebuild `.meta`. Sequential writes skip this.
pub static REPLICA_CHECKSUM_REFRESHES: AtomicUsize = AtomicUsize::new(0);

/// Times finalize kept the `.meta` written from verified packets.
pub static REPLICA_CHECKSUM_REUSES: AtomicUsize = AtomicUsize::new(0);

static PEER_READ_IN_FLIGHT: AtomicUsize = AtomicUsize::new(0);
static PEER_READ_MAX_IN_FLIGHT: AtomicUsize = AtomicUsize::new(0);

pub(crate) const STAGE_APPEND: i32 = 0;
const STAGE_APPEND_RECOVERY: i32 = 1;
const STAGE_STREAMING_RECOVERY: i32 = 3;
const STAGE_CLOSE: i32 = 4;
const STAGE_CLOSE_RECOVERY: i32 = 5;
pub(crate) const STAGE_CREATE: i32 = 6;
const STAGE_TRANSFER_RBW: i32 = 7;
const STAGE_TRANSFER_FINALIZED: i32 = 8;

const DATA_TRANSFER_VERSION: u16 = 28;
const OP_WRITE_BLOCK: u8 = 80;
const OP_READ_BLOCK: u8 = 81;
const OP_REPLACE_BLOCK: u8 = 83;
const OP_COPY_BLOCK: u8 = 84;
const OP_BLOCK_CHECKSUM: u8 = 85;
mod file_checksum;
pub use file_checksum::client_file_block_checksum;
const OP_TRANSFER_BLOCK: u8 = 86;

thread_local! {
    static TRANSFER_TOKEN: RefCell<Option<hdfs_proto::vendor::hadoop::common::TokenProto>> =
        const { RefCell::new(None) };
}

/// Attach a block token to the next client DataTransfer ops on this thread.
pub fn set_transfer_token(token: Option<hdfs_proto::vendor::hadoop::common::TokenProto>) {
    TRANSFER_TOKEN.with(|slot| *slot.borrow_mut() = token);
}

fn attached_token() -> Option<hdfs_proto::vendor::hadoop::common::TokenProto> {
    TRANSFER_TOKEN.with(|slot| slot.borrow().clone())
}

fn dn_or_attached_token(
    replicas: &ReplicaSet,
    pool_id: &str,
    block_id: u64,
    mode: hdfs_pqe::AccessMode,
) -> Option<hdfs_proto::vendor::hadoop::common::TokenProto> {
    attached_token().or_else(|| replicas.issue_block_token(pool_id, block_id, mode))
}

#[cfg_attr(not(test), allow(dead_code))]
pub fn handle_connection(
    stream: TcpStream,
    replicas: &ReplicaSet,
    metrics: &DnMetrics,
    identity: &Registration,
    block_size: u64,
) {
    handle_connection_with_config(
        stream,
        replicas,
        metrics,
        identity,
        block_size,
        XceiverConfig::default(),
    );
}

pub fn handle_connection_with_config(
    stream: TcpStream,
    replicas: &ReplicaSet,
    metrics: &DnMetrics,
    identity: &Registration,
    block_size: u64,
    config: XceiverConfig,
) {
    stream.set_nodelay(true).ok();
    let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(60)));
    let mut stream =
        match hdfs_pqe::maybe_encrypt_server_stream_with(stream, &replicas.transfer_security()) {
            Ok(stream) => stream,
            Err(err) => {
                tracing::debug!(%err, "data transfer encryption handshake failed");
                return;
            }
        };
    let Ok(read_stream) = stream.try_clone() else {
        return;
    };
    let mut reader = BufReader::with_capacity(PACKET_READ_BUFFER, read_stream);
    let Some(_permit) = metrics.try_enter_xceiver() else {
        let _ = respond_busy(&mut stream, &mut reader);
        return;
    };
    if let Err(err) = dispatch(
        &mut stream,
        &mut reader,
        replicas,
        metrics,
        identity,
        block_size,
        config,
    ) {
        tracing::debug!(%err, "data connection closed");
    }
}

/// Socket read-ahead for packet headers and payloads. One buffer is shared
/// for the life of the connection so a later op still sees bytes already
/// pulled off the socket.
const PACKET_READ_BUFFER: usize = 512 * 1024;

/// Staged native checksums flush once the trailer grows by this many bytes.
const CHECKSUM_FLUSH_BYTES: usize = 256 * 1024;

/// Sequential replica writes are coalesced up to this many bytes.
const WRITE_BUFFER_BYTES: usize = 256 * 1024;

fn respond_busy(
    stream: &mut hdfs_pqe::TransferStream,
    reader: &mut BufReader<hdfs_pqe::TransferStream>,
) -> io::Result<()> {
    let mut version = [0u8; 2];
    reader.read_exact(&mut version)?;
    let mut op = [0u8; 1];
    reader.read_exact(&mut op)?;
    let _ = read_delimited(reader)?;
    write_response(stream, Status::Error, None, None, Some("too many xceivers"))
}

fn dispatch(
    stream: &mut hdfs_pqe::TransferStream,
    reader: &mut BufReader<hdfs_pqe::TransferStream>,
    replicas: &ReplicaSet,
    metrics: &DnMetrics,
    identity: &Registration,
    block_size: u64,
    config: XceiverConfig,
) -> io::Result<()> {
    loop {
        // Hadoop `Sender.op` writes the transfer version before every op,
        // including the next op on a PeerCache socket.
        let mut version = [0u8; 2];
        match reader.read_exact(&mut version) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(err) => return Err(err),
        }
        if u16::from_be_bytes(version) != DATA_TRANSFER_VERSION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "data transfer version",
            ));
        }
        let mut op = [0u8; 1];
        match reader.read_exact(&mut op) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(err) => return Err(err),
        }
        let body = read_delimited(reader)?;
        if let Err(err) = verify_op_token(op[0], &body, replicas) {
            write_response(stream, Status::ErrorAccessToken, None, None, Some(&err))?;
            continue;
        }
        match op[0] {
            OP_WRITE_BLOCK => write_block(
                stream, reader, &body, replicas, metrics, identity, block_size, config,
            )?,
            OP_READ_BLOCK => {
                // Hadoop 3.5.0 DataXceiver.readBlock waits for ClientReadStatusProto
                // after a complete range so PeerCache can reuse the socket. Clients
                // that omit the optional status and close the connection still work.
                if read_block(stream, &body, replicas, metrics, config)?
                    && !consume_client_read_status(reader)?
                {
                    return Ok(());
                }
            }
            OP_REPLACE_BLOCK => replace_block(stream, reader, &body, replicas, identity)?,
            OP_COPY_BLOCK => copy_block(stream, &body, replicas, config)?,
            OP_BLOCK_CHECKSUM => block_checksum(stream, &body, replicas)?,
            file_checksum::OP_BLOCK_GROUP_CHECKSUM => {
                file_checksum::block_group_checksum(stream, &body)?
            }
            OP_TRANSFER_BLOCK => transfer_block(stream, &body, replicas, identity)?,
            crate::domain::OP_REQUEST_SHORT_CIRCUIT_FDS
            | crate::domain::OP_REQUEST_SHORT_CIRCUIT_SHM => {
                write_response(
                    stream,
                    Status::ErrorInvalid,
                    None,
                    None,
                    Some("short-circuit file descriptors require a UNIX domain socket"),
                )?;
            }
            crate::domain::OP_RELEASE_SHORT_CIRCUIT_FDS => {
                crate::domain::release_on_tcp(stream, &body, replicas.short_circuit())?;
            }
            _ => {
                write_response(
                    stream,
                    Status::ErrorUnsupported,
                    None,
                    None,
                    Some("op is not implemented"),
                )?;
            }
        }
    }
}

/// Backing storage for a received packet's wire bytes: owned on plain/tail
/// hops, or shared with `DownstreamForwarder` on encrypted forwarding hops so
/// decrypt, local disk write, and downstream encrypt+send overlap across cores
/// with zero extra copies.
enum PacketBacking {
    Owned(Vec<u8>),
    Shared(Arc<Vec<u8>>),
}

impl PacketBacking {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Owned(buf) => buf.as_slice(),
            Self::Shared(buf) => buf.as_slice(),
        }
    }
}

/// Asynchronous downstream packet forwarder for encrypted DataNode hops.
///
/// Overlaps upstream AES-256-GCM decryption and local disk writes on the
/// receiver thread with downstream AES-256-GCM encryption and TCP writes on a
/// dedicated thread, recycling `Vec<u8>` buffers through a bounded channel.
struct DownstreamForwarder {
    tx: Option<mpsc::SyncSender<Arc<Vec<u8>>>>,
    recycle_rx: mpsc::Receiver<Arc<Vec<u8>>>,
    free_bufs: Vec<Vec<u8>>,
    handle: Option<thread::JoinHandle<io::Result<()>>>,
}

impl DownstreamForwarder {
    const QUEUE_DEPTH: usize = PQE_PIPELINE_DEPTH;

    fn start(mut downstream: hdfs_pqe::TransferStream) -> io::Result<Self> {
        let (tx, rx) = mpsc::sync_channel::<Arc<Vec<u8>>>(Self::QUEUE_DEPTH);
        let (recycle_tx, recycle_rx) = mpsc::sync_channel::<Arc<Vec<u8>>>(Self::QUEUE_DEPTH);
        let handle =
            thread::Builder::new()
                .name("dn-pqe-fwd".into())
                .spawn(move || -> io::Result<()> {
                    while let Ok(buf) = rx.recv() {
                        downstream.write_all(&buf)?;
                        let _ = recycle_tx.try_send(buf);
                    }
                    downstream.flush()?;
                    Ok(())
                })?;
        Ok(Self {
            tx: Some(tx),
            recycle_rx,
            free_bufs: Vec::with_capacity(Self::QUEUE_DEPTH),
            handle: Some(handle),
        })
    }

    fn try_recycle(&mut self) -> Option<Vec<u8>> {
        while let Ok(arc) = self.recycle_rx.try_recv() {
            if let Ok(buf) = Arc::try_unwrap(arc) {
                if self.free_bufs.len() < Self::QUEUE_DEPTH {
                    self.free_bufs.push(buf);
                }
            }
        }
        self.free_bufs.pop()
    }

    fn send(&mut self, buf: Arc<Vec<u8>>) -> io::Result<()> {
        let Some(tx) = self.tx.as_ref() else {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "downstream forwarder already finished",
            ));
        };
        if tx.send(buf).is_err() {
            self.finish()?;
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "downstream forwarder stopped",
            ));
        }
        Ok(())
    }

    fn finish(&mut self) -> io::Result<()> {
        self.tx.take();
        if let Some(handle) = self.handle.take() {
            match handle.join() {
                Ok(res) => return res,
                Err(_) => {
                    return Err(io::Error::other("downstream forwarder panicked"));
                }
            }
        }
        Ok(())
    }
}

impl Drop for DownstreamForwarder {
    fn drop(&mut self) {
        self.tx.take();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// Source of unverified incoming packets for `write_block`: direct on plain
/// connections, or backed by a bounded scoped reader/decryptor thread on
/// encrypted connections so upstream AEAD decryption overlaps local checksum
/// verification and disk writes.
enum WritePacketSource<'a> {
    Direct(PacketReader<&'a mut BufReader<hdfs_pqe::TransferStream>>),
    Pipelined {
        rx: Receiver<io::Result<Packet>>,
        free_tx: mpsc::SyncSender<Vec<u8>>,
        queued: Arc<AtomicUsize>,
    },
}

impl WritePacketSource<'_> {
    fn next_packet(&mut self) -> io::Result<Option<Packet>> {
        match self {
            Self::Direct(reader) => reader.read_unverified(),
            Self::Pipelined { rx, queued, .. } => match rx.recv() {
                Ok(res) => {
                    queued.fetch_sub(1, Ordering::AcqRel);
                    res.map(Some)
                }
                Err(_) => Ok(None),
            },
        }
    }

    fn recycle_wire(&mut self, buf: Vec<u8>) {
        match self {
            Self::Direct(reader) => reader.recycle_wire(buf),
            Self::Pipelined { free_tx, .. } => {
                let _ = free_tx.try_send(buf);
            }
        }
    }

    fn has_more_packet_bytes(&self) -> bool {
        match self {
            Self::Direct(reader) => has_more_packet_bytes(reader.inner()),
            Self::Pipelined { queued, .. } => queued.load(Ordering::Acquire) > 0,
        }
    }
}

/// Write `[DATA_TRANSFER_VERSION, opcode, varint(len), op_bytes]` in one
/// `write_all` so PQE streams seal the entire op header as a single AEAD frame.
fn write_op_header(stream: &mut impl Write, opcode: u8, op_bytes: &[u8]) -> io::Result<()> {
    let mut frame = Vec::with_capacity(3 + 10 + op_bytes.len());
    frame.extend_from_slice(&DATA_TRANSFER_VERSION.to_be_bytes());
    frame.push(opcode);
    let mut len = op_bytes.len();
    loop {
        let mut byte = (len & 0x7f) as u8;
        len >>= 7;
        if len != 0 {
            byte |= 0x80;
        }
        frame.push(byte);
        if len == 0 {
            break;
        }
    }
    frame.extend_from_slice(op_bytes);
    stream.write_all(&frame)?;
    stream.flush()
}

#[allow(clippy::too_many_arguments)]
fn write_block(
    upstream: &mut hdfs_pqe::TransferStream,
    read_half: &mut BufReader<hdfs_pqe::TransferStream>,
    body: &[u8],
    replicas: &ReplicaSet,
    metrics: &DnMetrics,
    identity: &Registration,
    block_size: u64,
    config: XceiverConfig,
) -> io::Result<()> {
    let op = OpWriteBlockProto::decode(body)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    let block_id = op.header.base_header.block.block_id;
    // Append and recovery put the new stamp in `latestGenerationStamp` and
    // leave the previous one in the block header. Create does the same when
    // `latestGenerationStamp` is set. A zero latest stamp means "use the header".
    let generation = if op.latest_generation_stamp != 0 {
        op.latest_generation_stamp
    } else {
        op.header.base_header.block.generation_stamp
    };
    if block_id == 0 {
        write_response(
            upstream,
            Status::ErrorInvalid,
            None,
            None,
            Some("block id 0"),
        )?;
        return Ok(());
    }
    let transfer = matches!(op.stage, STAGE_TRANSFER_RBW | STAGE_TRANSFER_FINALIZED);
    if transfer && !op.targets.is_empty() {
        write_response(
            upstream,
            Status::Error,
            None,
            None,
            Some("TRANSFER_RBW/TRANSFER_FINALIZED does not support multiple targets"),
        )?;
        return Ok(());
    }
    let kind = kind_of(op.requested_checksum.r#type);
    let bpc = op.requested_checksum.bytes_per_checksum.max(1);
    // Hadoop DataXceiver.writeBlock: the request's numBytes is the estimated
    // block length; zero means use the DataNode's dfs.blocksize.
    let (mut reservation, reserved_start) = match reserve_write(replicas, &op, block_id, block_size)
    {
        Ok(reserved) => reserved,
        Err(err) => {
            write_response(upstream, Status::Error, None, None, Some(&err.to_string()))?;
            return Ok(());
        }
    };
    let downstream = match connect_downstream(&op, identity, replicas) {
        Ok(stream) => stream,
        Err(link) => {
            write_response(
                upstream,
                Status::Error,
                None,
                Some(link.as_str()),
                Some("downstream"),
            )?;
            return Ok(());
        }
    };
    let mut downstream = downstream;
    if let Some(next) = downstream.as_mut() {
        let status = read_response_status(next)?;
        if status != Status::Success as i32 {
            let link = op
                .targets
                .first()
                .map(|target| format!("{}:{}", target.id.ip_addr, target.id.xfer_port));
            write_response(
                upstream,
                Status::Error,
                None,
                link.as_deref(),
                Some("downstream refused"),
            )?;
            return Ok(());
        }
    }
    let opened = match open_replica(
        replicas,
        block_id,
        generation,
        op.stage,
        op.min_bytes_rcvd,
        &op.header.base_header.block.pool_id,
        block_size,
    ) {
        Ok(file) => file,
        Err(err) => {
            write_response(upstream, Status::Error, None, None, Some(&err.to_string()))?;
            return Ok(());
        }
    };
    reservation.finish_open(opened.copied);
    let file = opened.file;
    let mut on_disk = opened.on_disk;
    let (mut sums, existing_meta_valid) = if on_disk == 0 {
        (ChunkChecksum::new(kind, bpc), false)
    } else if let Some((loaded, meta_ok)) = load_existing_checksums(
        &file,
        replicas,
        block_id,
        on_disk,
        kind,
        bpc,
        opened.truncated,
    ) {
        (loaded, meta_ok && opened.existing_meta_on_rbw)
    } else {
        match checksums_on_disk(replicas, block_id, kind, bpc) {
            Ok(sums) => (sums, false),
            Err(err) => {
                write_response(upstream, Status::Error, None, None, Some(&err.to_string()))?;
                return Err(err);
            }
        }
    };
    let crc_cap = crc_bytes_for_len(block_size, bpc);
    sums.reserve_data_len(block_size);
    let create = op.stage == STAGE_CREATE
        || op.stage == STAGE_TRANSFER_RBW
        || op.stage == STAGE_TRANSFER_FINALIZED;
    let recovery = matches!(
        op.stage,
        STAGE_APPEND | STAGE_APPEND_RECOVERY | STAGE_STREAMING_RECOVERY | STAGE_CLOSE_RECOVERY
    );
    let keep_existing_meta = existing_meta_valid && !opened.copied && !create;
    let mut meta = match open_rbw_meta(RbwSetup {
        replicas,
        block_id,
        generation,
        kind,
        bpc,
        len: on_disk,
        sums: &sums,
        pool: &op.header.base_header.block.pool_id,
        create,
        keep_existing_meta,
    }) {
        Ok(mut meta) => {
            meta.reserve_checksums(crc_cap);
            Some(meta)
        }
        Err(err) => {
            write_response(upstream, Status::Error, None, None, Some(&err.to_string()))?;
            return Err(err);
        }
    };
    if recovery {
        // Generation-stamp bump and pipeline recovery persist any copied or
        // truncated replica before more packets arrive. A clean in-place rename
        // for append has no dirty data pages to flush.
        if opened.copied || opened.truncated {
            file.sync_data()?;
        }
        if opened.copied || opened.truncated || !keep_existing_meta {
            meta.as_mut()
                .expect("rbw meta stays open until the last packet")
                .sync()?;
        }
    }
    // Hadoop sends the connect ack for a client write that is not a
    // TRANSFER_RBW / TRANSFER_FINALIZED. Those stages reply after the last
    // packet (`DataXceiver.writeBlock`).
    if !transfer {
        write_response(upstream, Status::Success, None, None, None)?;
    }
    replicas.publish(BlockEvent {
        block_id,
        generation,
        num_bytes: on_disk,
        change: BlockChange::Receiving,
        block_pool_id: op.header.base_header.block.pool_id.clone(),
    });

    let live_rbw = Some(
        replicas.register_live_rbw(crate::replica::LiveRbwUpdate {
            block_id,
            generation,
            len: on_disk,
            pool: &op.header.base_header.block.pool_id,
            data: io_path(replicas.storage().rbw_file(block_id))?,
            meta: meta
                .as_ref()
                .expect("rbw meta stays open until the last packet")
                .path()
                .to_path_buf(),
            kind,
            bpc,
            sums: &sums,
        }),
    );
    if let Some(live) = live_rbw.as_ref() {
        reserve_live_rbw(live, crc_cap);
    }
    if sums.completed().len() > crate::checksum::MAX_WRITE_CHECKSUM_MEMORY {
        meta.as_mut()
            .expect("rbw meta stays open until the last packet")
            .stream_completed(&mut sums, on_disk, live_rbw.as_ref())?;
        if let Some(live) = live_rbw.as_ref() {
            publish_live_rbw(live, generation, on_disk, &sums);
        }
    }

    let pipeline = if !transfer && downstream.is_some() {
        let view = Arc::new(PipelineView {
            acked: std::sync::atomic::AtomicU64::new(on_disk),
            data: std::sync::Mutex::new(PipelineData {
                buffer: SeqWriteBuf::with_capacity(0, false, block_size),
                sums: ChunkChecksum::new(kind, bpc),
                active: true,
            }),
            file: file.try_clone()?,
            downstream: op.targets.len(),
        });
        Some(view)
    } else {
        None
    };
    let _close_pipeline = ClosePipelineView(pipeline.clone());
    let mut ack_pipe = if transfer {
        None
    } else if let Some(next) = downstream.as_ref() {
        Some(AckPipeline::start_with_view(
            upstream,
            next,
            pipeline.clone(),
        )?)
    } else {
        None
    };

    // Hadoop `BlockReceiver.shouldVerifyChecksum()`: skip CRC only when this
    // DN is not last in the pipeline and the writer is a client. Checksum
    // translation would also force verification; this receiver stores the
    // requested polynomial, so translation is not required.
    let should_verify = downstream.is_none() || op.header.client_name.is_empty();

    // On encrypted forwarding hops, overlap upstream decrypt + local disk writes
    // with downstream encrypt + TCP writes on a dedicated thread.
    let mut forwarder = if downstream.as_ref().is_some_and(|s| s.is_encrypted()) {
        let next = downstream.take().expect("checked is_some");
        Some(DownstreamForwarder::start(next)?)
    } else {
        None
    };

    let mut raw_reader = PacketReader::new(&mut *read_half, kind, bpc)?.for_block_writes();
    // `sums` and `RbwMeta` track every chunk CRC across create, append, and
    // recovery (via verified packet CRCs or incremental `sums.push`), so
    // finalize can reuse the open `.meta` without re-reading the whole block.
    let mut write_buf =
        SeqWriteBuf::with_capacity(WRITE_BUFFER_BYTES, op.stage == STAGE_CREATE, block_size);
    write_buf.block_size = write_buf.block_size.min(reservation.limit());
    if let Some(view) = pipeline.as_ref() {
        {
            let mut data = view.lock();
            std::mem::swap(&mut data.buffer, &mut write_buf);
            std::mem::swap(&mut data.sums, &mut sums);
        }
        if let Some(live) = live_rbw.as_ref() {
            crate::replica::attach_pipeline_view(live, Arc::clone(view));
        }
    }
    let mut tail_ack_buf = Vec::with_capacity(128);
    let mut tail_ack = PipelineAckProto::default();
    let mut pending_tail_acks: Vec<i64> = Vec::with_capacity(8);
    let mut published_len = on_disk;
    let use_pipelined_read = upstream.is_encrypted();
    let loop_result = thread::scope(|scope| -> io::Result<()> {
        let (mut reader, _reader_handle) = if use_pipelined_read {
            let (pkt_tx, pkt_rx) = mpsc::sync_channel::<io::Result<Packet>>(PQE_PIPELINE_DEPTH);
            let (free_tx, free_rx) = mpsc::sync_channel::<Vec<u8>>(PQE_PIPELINE_DEPTH);
            let queued = Arc::new(AtomicUsize::new(0));
            let queued_prod = Arc::clone(&queued);
            let handle = scope.spawn(move || loop {
                if let Ok(buf) = free_rx.try_recv() {
                    raw_reader.recycle_wire(buf);
                }
                match raw_reader.read_unverified() {
                    Ok(Some(packet)) => {
                        let last = packet.last_in_block;
                        queued_prod.fetch_add(1, Ordering::Release);
                        if pkt_tx.send(Ok(packet)).is_err() {
                            break;
                        }
                        if last {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(err) => {
                        queued_prod.fetch_add(1, Ordering::Release);
                        let _ = pkt_tx.send(Err(err));
                        break;
                    }
                }
            });
            (
                WritePacketSource::Pipelined {
                    rx: pkt_rx,
                    free_tx,
                    queued,
                },
                Some(handle),
            )
        } else {
            (WritePacketSource::Direct(raw_reader), None)
        };
        let res = (|| -> io::Result<()> {
            loop {
                if let Some(fwd) = forwarder.as_mut() {
                    if let Some(buf) = fwd.try_recycle() {
                        reader.recycle_wire(buf);
                    }
                }
                let Some(mut packet) = reader.next_packet()? else {
                    break;
                };
                let incoming_data = packet.data();
                if !incoming_data.is_empty() && packet.offset_in_block <= on_disk {
                    let end = packet
                        .offset_in_block
                        .saturating_add(incoming_data.len() as u64);
                    let flushed = meta.as_ref().is_none_or(|meta| !meta.is_dirty());
                    let metadata = metadata_disk_bytes(replicas.storage(), kind, bpc, on_disk, end);
                    let check = (|| {
                        if end > reservation.limit() {
                            let actual = match pipeline.as_ref() {
                                Some(view) => view.lock().buffer.occupied_len(on_disk),
                                None => write_buf.occupied_len(on_disk),
                            };
                            reservation.record_written(reserved_start, actual);
                            reservation.ensure(replicas.storage().root_path(), end, 0, || {
                                replicas.exact_dfs_snapshot()
                            })?;
                        }
                        reservation.reserve_metadata(
                            replicas.storage().root_path(),
                            metadata,
                            flushed,
                            || replicas.exact_dfs_snapshot(),
                        )
                    })();
                    if let Err(err) = check {
                        if ack_pipe.is_none() && !transfer {
                            let _ = write_ack(upstream, packet.seqno, &[Status::Error as i32]);
                        }
                        return Err(err);
                    }
                }
                let backing = if let Some(fwd) = forwarder.as_mut() {
                    let wire = Arc::new(std::mem::take(&mut packet.wire));
                    fwd.send(Arc::clone(&wire))?;
                    PacketBacking::Shared(wire)
                } else {
                    if let Some(next) = downstream.as_mut() {
                        next.write_all(&packet.wire)?;
                    }
                    PacketBacking::Owned(std::mem::take(&mut packet.wire))
                };
                let wire_bytes = backing.as_slice();
                let pkt_data = wire_bytes.get(packet.data_range.clone()).unwrap_or(&[]);
                let pkt_crcs = wire_bytes.get(packet.checksum_range.clone()).unwrap_or(&[]);
                if should_verify
                    && !(packet.seqno == -1 && pkt_data.is_empty() && !packet.last_in_block)
                    && !checksums_match(kind, bpc, pkt_data, pkt_crcs)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "packet checksum mismatch",
                    ));
                }
                let mut access = match pipeline.as_ref() {
                    Some(view) => PipelineAccess::Shared(view.lock()),
                    None => PipelineAccess::Local {
                        buffer: &mut write_buf,
                        sums: &mut sums,
                    },
                };
                let (write_buf, sums) = access.split();
                // Overlap the downstream ACK with the local disk write on
                // non-verifying DNs. Sync, last, and verifying packets stay
                // strictly after local write/flush/sync/finalize.
                let early_ack = !should_verify && !packet.sync_block && !packet.last_in_block;
                let heartbeat = packet.seqno == -1 && pkt_data.is_empty();
                let chunk = u64::from(bpc);
                let mut short_packet = false;
                if !heartbeat {
                    let data_len = u64::try_from(pkt_data.len()).unwrap_or(u64::MAX);
                    let end = packet.offset_in_block.saturating_add(data_len);
                    // Hadoop rejects only an offset past the bytes already on disk.
                    // hflush keeps a short chunk, and the next packet (or a retry, or
                    // close) starts again at that chunk boundary and repeats the tail.
                    let starts_mid_chunk = chunk > 1 && packet.offset_in_block % chunk != 0;
                    // Hadoop `BlockReceiver.receivePacket` only rejects a packet
                    // whose offset is past the bytes already received. It does not
                    // cap the packet at `dfs.blocksize`: the write request carries
                    // no block size, and a file's block size can exceed the
                    // DataNode's configured default.
                    if packet.offset_in_block > on_disk {
                        write_buf.flush_to(&file)?;
                        if !transfer {
                            write_ack(upstream, packet.seqno, &[Status::Error as i32])?;
                        }
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "packet offset is past the replica length",
                        ));
                    }
                    let _ = starts_mid_chunk;
                    // Hadoop DFSOutputStream's default 64 KiB packet carries 127 x 512 B
                    // chunks = 65,024 data bytes (less than 65,536 after header + CRCs).
                    // Treat >= 63 KiB chunk-aligned packets as full so SeqWriteBuf actually
                    // coalesces contiguous non-tail pwrites.
                    const FULL_PACKET_DATA_FLOOR: usize = 63 * 1024;
                    short_packet = !pkt_data.is_empty()
                        && (pkt_data.len() < FULL_PACKET_DATA_FLOOR
                            || starts_mid_chunk
                            || end % chunk.max(1) != 0);
                    let skip =
                        usize::try_from(on_disk - packet.offset_in_block).unwrap_or(usize::MAX);
                    if skip > 0 && !write_buf.is_empty() {
                        write_buf.flush_to(&file)?;
                        if !pending_tail_acks.is_empty() {
                            if on_disk != published_len {
                                if let Some(live) = live_rbw.as_ref() {
                                    publish_live_rbw(live, generation, on_disk, sums);
                                }
                                published_len = on_disk;
                            }
                            flush_tail_acks(
                                upstream,
                                &mut pending_tail_acks,
                                &mut tail_ack_buf,
                                &mut tail_ack,
                            )?;
                        }
                    }
                    let new_bytes = pkt_data.get(skip..).unwrap_or(&[]);
                    let batch_tail = !early_ack && ack_pipe.is_none() && !transfer;
                    if !new_bytes.is_empty() {
                        if !early_ack && !batch_tail && write_buf.is_empty() {
                            write_buf.write_direct(&file, new_bytes, on_disk)?;
                        } else {
                            if !write_buf.is_empty() && write_buf.end() != on_disk {
                                write_buf.flush_to(&file)?;
                                if !pending_tail_acks.is_empty() {
                                    if on_disk != published_len {
                                        if let Some(live) = live_rbw.as_ref() {
                                            publish_live_rbw(live, generation, on_disk, sums);
                                        }
                                        published_len = on_disk;
                                    }
                                    flush_tail_acks(
                                        upstream,
                                        &mut pending_tail_acks,
                                        &mut tail_ack_buf,
                                        &mut tail_ack,
                                    )?;
                                }
                            }
                            write_buf.append(new_bytes, on_disk)?;
                        }
                        // The resent prefix is already in `sums`. Pushing it again
                        // would checksum those bytes twice.
                        let reused = skip == 0
                            && packet.offset_in_block % chunk.max(1) == 0
                            && sums.push_verified(new_bytes, pkt_crcs);
                        if !reused {
                            sums.push(new_bytes);
                        }
                        on_disk =
                            on_disk.saturating_add(u64::try_from(new_bytes.len()).unwrap_or(0));
                    }
                }
                if early_ack {
                    if let Some(pipe) = ack_pipe.as_ref() {
                        pipe.expect_queued(QueuedPacket::new(&packet, on_disk))?;
                    }
                }
                let flush_data = packet.sync_block
                    || packet.last_in_block
                    || short_packet
                    || write_buf.len() >= WRITE_BUFFER_BYTES
                    || (!write_buf.is_empty() && write_buf.end() != on_disk);
                if flush_data {
                    write_buf.flush_to(&file)?;
                }
                // Stage checksums in memory. Persist them on hsync, the last packet,
                // or when the staged trailer reaches CHECKSUM_FLUSH_BYTES. Drop still
                // flushes if the connection closes after hflush.
                if !heartbeat && (!pkt_data.is_empty() || packet.sync_block || packet.last_in_block)
                {
                    let meta_ref = meta
                        .as_mut()
                        .expect("rbw meta stays open until the last packet");
                    meta_ref.append_checksums(sums, on_disk)?;
                    if sums.completed().len() > crate::checksum::MAX_WRITE_CHECKSUM_MEMORY {
                        write_buf.flush_to(&file)?;
                        meta_ref.stream_completed(sums, on_disk, live_rbw.as_ref())?;
                    }
                    if flush_data || packet.sync_block || packet.last_in_block || short_packet {
                        if on_disk != published_len {
                            if let Some(live) = live_rbw.as_ref() {
                                publish_live_rbw(live, generation, on_disk, sums);
                            }
                            published_len = on_disk;
                        }
                        if packet.sync_block
                            || packet.last_in_block
                            || meta_ref.pending_checksum_bytes() >= CHECKSUM_FLUSH_BYTES
                        {
                            // Recovery must not find checksums for data that has
                            // not reached the block file.
                            write_buf.flush_to(&file)?;
                            meta_ref.flush()?;
                        }
                    }
                }
                if should_sync_replica(
                    packet.sync_block,
                    packet.last_in_block,
                    config.sync_on_close,
                ) {
                    write_buf.flush_to(&file)?;
                    file.sync_data()?;
                    meta.as_mut()
                        .expect("rbw meta stays open until the last packet")
                        .sync()?;
                }
                reservation.record_written(reserved_start, write_buf.occupied_len(on_disk));
                if packet.last_in_block {
                    write_buf.flush_to(&file)?;
                    write_buf.release_excess_preallocation(&file, on_disk)?;
                    if let Some(fwd) = forwarder.as_mut() {
                        fwd.finish()?;
                    }
                    if let Some(pipe) = ack_pipe.as_ref() {
                        pipe.expect_last_queued(QueuedPacket::new(&packet, on_disk))?;
                        pipe.wait_last_downstream()?;
                    }
                    let mut received_seq = None;
                    if !heartbeat && op.stage != STAGE_TRANSFER_RBW {
                        if let Some(mut open_meta) = meta.take() {
                            open_meta.flush()?;
                        }
                        finalize_replica(replicas, block_id, !create, on_disk, kind, bpc, sums)?;
                        reservation.release();
                        replicas.clear_live_rbw(block_id);
                        received_seq = Some(replicas.publish(BlockEvent {
                            block_id,
                            generation,
                            num_bytes: on_disk,
                            change: BlockChange::Received,
                            block_pool_id: op.header.base_header.block.pool_id.clone(),
                        }));
                    } else if !heartbeat {
                        if let Some(open_meta) = meta.take() {
                            let meta_path = open_meta.path().to_path_buf();
                            drop(open_meta);
                            replicas
                                .storage()
                                .retarget_rbw(block_id, meta_path, generation, on_disk);
                        }
                        replicas.clear_live_rbw(block_id);
                    }
                    if !heartbeat {
                        metrics.add_bytes_written(on_disk);
                    }
                    if let Some(pipe) = ack_pipe.as_ref() {
                        pipe.release_last()?;
                    } else if !transfer {
                        if let Some(seq) = received_seq {
                            replicas.wait_active_ibr_flushed(seq, Duration::from_millis(50));
                        }
                        pending_tail_acks.push(packet.seqno);
                        flush_tail_acks(
                            upstream,
                            &mut pending_tail_acks,
                            &mut tail_ack_buf,
                            &mut tail_ack,
                        )?;
                    }
                    match backing {
                        PacketBacking::Owned(w) => reader.recycle_wire(w),
                        PacketBacking::Shared(arc) => {
                            if let Ok(w) = Arc::try_unwrap(arc) {
                                reader.recycle_wire(w);
                            }
                        }
                    }
                    break;
                }
                if !early_ack {
                    let defer_tail_ack = ack_pipe.is_none()
                        && !transfer
                        && !heartbeat
                        && !packet.sync_block
                        && !short_packet
                        && !write_buf.is_empty()
                        && write_buf.len() < WRITE_BUFFER_BYTES
                        && reader.has_more_packet_bytes();
                    if defer_tail_ack {
                        pending_tail_acks.push(packet.seqno);
                    } else {
                        // Verifying, sync, and single-DN packets ACK only after the
                        // bytes are on disk so hflush/hsync readers can see them.
                        write_buf.flush_to(&file)?;
                        reservation.record_written(reserved_start, write_buf.occupied_len(on_disk));
                        if on_disk != published_len {
                            if let Some(live) = live_rbw.as_ref() {
                                publish_live_rbw(live, generation, on_disk, sums);
                            }
                            published_len = on_disk;
                        }
                        if let Some(pipe) = ack_pipe.as_ref() {
                            pipe.expect_queued(QueuedPacket::new(&packet, on_disk))?;
                        } else if !transfer {
                            pending_tail_acks.push(packet.seqno);
                            flush_tail_acks(
                                upstream,
                                &mut pending_tail_acks,
                                &mut tail_ack_buf,
                                &mut tail_ack,
                            )?;
                        }
                    }
                }
                match backing {
                    PacketBacking::Owned(w) => reader.recycle_wire(w),
                    PacketBacking::Shared(arc) => {
                        if let Ok(w) = Arc::try_unwrap(arc) {
                            reader.recycle_wire(w);
                        }
                    }
                }
            }
            write_buf.flush_to(&file)?;
            if on_disk != published_len {
                if let Some(live) = live_rbw.as_ref() {
                    publish_live_rbw(live, generation, on_disk, &sums);
                }
            }
            Ok(())
        })();
        if res.is_err() && use_pipelined_read {
            let _ = upstream.shutdown(std::net::Shutdown::Both);
        }
        drop(reader);
        res
    });
    if let Some(view) = pipeline.as_ref() {
        let mut data = view.lock();
        data.active = false;
        std::mem::swap(&mut data.buffer, &mut write_buf);
        // Readers that already found this replica can still ask for checksums.
    }
    if loop_result.is_err() {
        let _ = write_buf.flush_to(&file);
        let _ = write_buf.release_excess_preallocation(&file, on_disk);
    }
    if let Some(open_meta) = meta.take() {
        let meta_path = open_meta.path().to_path_buf();
        drop(open_meta);
        replicas
            .storage()
            .retarget_rbw(block_id, meta_path, generation, on_disk);
        replicas.clear_live_rbw(block_id);
    }
    // Account for bytes flushed when a writer disconnects or fails before
    // releasing its reservation. Released or deleted writers are ignored here.
    reservation.record_written(reserved_start, write_buf.occupied_len(on_disk));
    // Finalized, transferred, aborted, or disconnected: Hadoop releases any
    // remaining reservation when opWriteBlock ends.
    reservation.release();
    let fwd_result = if let Some(mut fwd) = forwarder.take() {
        fwd.finish()
    } else {
        Ok(())
    };
    loop_result?;
    fwd_result?;
    if let Some(pipe) = ack_pipe.take() {
        pipe.finish()?;
    }
    if transfer {
        write_response(upstream, Status::Success, None, None, None)?;
    }
    Ok(())
}

/// Disk bytes of sidecar checksums added when a replica grows from start
/// to end. Native sidecars store each checksum as eight hex characters.
fn metadata_disk_bytes(
    storage: &crate::storage::BlockStorage,
    kind: ChecksumKind,
    bpc: u32,
    start: u64,
    end: u64,
) -> u64 {
    if kind == ChecksumKind::Null {
        return 0;
    }
    let chunk = u64::from(bpc.max(1));
    let added = end.div_ceil(chunk).saturating_sub(start.div_ceil(chunk));
    added.saturating_mul(if storage.is_java() { 4 } else { 8 })
}

/// Reserve disk space before touching the replica, so a rejected write leaves
/// an existing replica unchanged.
fn reserve_write(
    replicas: &ReplicaSet,
    op: &OpWriteBlockProto,
    block_id: u64,
    block_size: u64,
) -> io::Result<(crate::disk_space::Reservation, u64)> {
    use crate::disk_space::Admission;
    let storage = replicas.storage();
    let requested = op.header.base_header.block.num_bytes.unwrap_or(0);
    let estimate = if requested == 0 {
        block_size
    } else {
        requested
    };
    let create = matches!(
        op.stage,
        STAGE_CREATE | STAGE_TRANSFER_RBW | STAGE_TRANSFER_FINALIZED
    );
    let (start, copy_bytes, admission) = if create {
        (0, 0, Admission::Create)
    } else {
        let rbw = storage
            .rbw_file(block_id)
            .ok()
            .and_then(|path| fs::symlink_metadata(path).ok());
        let (existing, copy) = if let Some(meta) = rbw {
            (meta.len(), 0)
        } else if let Some(meta) = storage
            .block_file(block_id)
            .ok()
            .and_then(|path| fs::symlink_metadata(path).ok())
        {
            (meta.len(), if meta.nlink() > 1 { meta.len() } else { 0 })
        } else {
            (0, 0)
        };
        let recovery = matches!(
            op.stage,
            STAGE_APPEND | STAGE_APPEND_RECOVERY | STAGE_STREAMING_RECOVERY | STAGE_CLOSE_RECOVERY
        );
        let start = if recovery {
            op.min_bytes_rcvd.min(existing)
        } else {
            existing
        };
        let admission = if op.stage == STAGE_APPEND {
            Admission::Append
        } else {
            Admission::Recovery
        };
        (start, copy, admission)
    };
    let end = if matches!(op.stage, STAGE_CLOSE | STAGE_CLOSE_RECOVERY) {
        start
    } else {
        estimate.max(start)
    };
    let reservation = storage.disk_space().reserve(
        storage.root_path(),
        block_id,
        start,
        end,
        copy_bytes,
        admission,
        || replicas.exact_dfs_snapshot(),
    )?;
    Ok((reservation, start))
}

fn crc_bytes_for_len(len: u64, bpc: u32) -> usize {
    let chunk = u64::from(bpc.max(1));
    usize::try_from(len.div_ceil(chunk).saturating_mul(4)).unwrap_or(0)
}

/// Delay `fallocate` until a replica has received at least 1 MiB so tiny files
/// never reserve a full block on disk.
const PREALLOCATE_MIN_BYTES: u64 = 1024 * 1024;
/// Bound each `KEEP_SIZE` preallocation step to 8 MiB ahead of the write cursor.
const PREALLOCATE_CHUNK_BYTES: u64 = 8 * 1024 * 1024;

/// Coalesce contiguous replica `pwrite` calls into one sequential write.
struct SeqWriteBuf {
    bytes: Vec<u8>,
    offset: u64,
    preallocate: bool,
    block_size: u64,
    preallocated_to: u64,
    allocated_to: u64,
}

impl SeqWriteBuf {
    fn with_capacity(capacity: usize, preallocate: bool, block_size: u64) -> Self {
        Self {
            bytes: Vec::with_capacity(capacity),
            offset: 0,
            preallocate,
            block_size,
            preallocated_to: 0,
            allocated_to: 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    fn flushed_len(&self, logical: u64) -> u64 {
        if self.bytes.is_empty() {
            logical
        } else {
            self.offset
        }
    }

    /// End of the range that already occupies disk, including successful
    /// KEEP_SIZE preallocation.
    fn occupied_len(&self, logical: u64) -> u64 {
        self.flushed_len(logical).max(self.allocated_to)
    }

    fn len(&self) -> usize {
        self.bytes.len()
    }

    fn end(&self) -> u64 {
        self.offset
            .saturating_add(u64::try_from(self.bytes.len()).unwrap_or(u64::MAX))
    }

    fn append(&mut self, data: &[u8], at: u64) -> io::Result<()> {
        if self.bytes.is_empty() {
            self.offset = at;
        } else if self.end() != at {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "write buffer offset is not contiguous",
            ));
        }
        self.bytes.extend_from_slice(data);
        Ok(())
    }

    fn maybe_preallocate(&mut self, file: &File, end: u64) {
        if self.preallocate && end >= PREALLOCATE_MIN_BYTES && end > self.preallocated_to {
            let target = end
                .saturating_add(PREALLOCATE_CHUNK_BYTES)
                .min(self.block_size);
            if target > self.preallocated_to {
                if preallocate_range(file, self.preallocated_to, target - self.preallocated_to) {
                    self.allocated_to = target;
                }
                self.preallocated_to = target;
            }
        }
    }

    fn write_direct(&mut self, file: &File, data: &[u8], at: u64) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let end = at.saturating_add(u64::try_from(data.len()).unwrap_or(u64::MAX));
        self.maybe_preallocate(file, end);
        file.write_all_at(data, at)
    }

    fn flush_to(&mut self, file: &File) -> io::Result<()> {
        if self.bytes.is_empty() {
            return Ok(());
        }
        let end = self.end();
        self.maybe_preallocate(file, end);
        file.write_all_at(&self.bytes, self.offset)?;
        self.bytes.clear();
        Ok(())
    }

    fn release_excess_preallocation(&mut self, file: &File, on_disk: u64) -> io::Result<()> {
        if self.preallocated_to > on_disk {
            file.set_len(on_disk)?;
            self.preallocated_to = on_disk;
            self.allocated_to = self.allocated_to.min(on_disk);
        }
        Ok(())
    }
}

fn preallocate_range(file: &File, offset: u64, len: u64) -> bool {
    #[cfg(target_os = "linux")]
    {
        if len == 0 {
            return false;
        }
        // Best-effort KEEP_SIZE preallocation. Ignore unsupported filesystems
        // and space errors; the subsequent writes still extend the file.
        rustix::fs::fallocate(file, rustix::fs::FallocateFlags::KEEP_SIZE, offset, len).is_ok()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (file, offset, len);
        false
    }
}

/// Returns true when the reader already has buffered bytes or the underlying
/// TCP socket is immediately readable without blocking.
fn has_more_packet_bytes(reader: &BufReader<hdfs_pqe::TransferStream>) -> bool {
    if !reader.buffer().is_empty() || reader.get_ref().has_buffered_read() {
        return true;
    }
    #[cfg(unix)]
    {
        use rustix::event::{poll, PollFd, PollFlags, Timespec};
        let zero = Timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        let mut fds = [PollFd::new(reader.get_ref(), PollFlags::IN)];
        poll(&mut fds, Some(&zero)).is_ok_and(|n| n > 0)
    }
    #[cfg(not(unix))]
    {
        false
    }
}

/// Read the next downstream ACK, relaying out-of-band ACKs like Hadoop
/// PacketResponder. Plain and encrypted forwarding share this path.
fn read_downstream_ack(
    up: &mut hdfs_pqe::TransferStream,
    down: &mut BufReader<hdfs_pqe::TransferStream>,
    read_buf: &mut Vec<u8>,
    incoming: &mut PipelineAckProto,
) -> io::Result<()> {
    loop {
        read_ack_into(down, read_buf, incoming)?;
        let oob = incoming.seqno == -2
            && incoming.reply.iter().any(|reply| {
                (Status::OobRestart as i32..=Status::OobReserved3 as i32).contains(reply)
            });
        if !oob {
            return Ok(());
        }
        write_ack(up, -2, &incoming.reply)?;
    }
}

/// Hadoop compares the downstream ACK with the packet that was actually
/// received, not with the previous sequence number plus one. Empty hsync
/// packets can leave gaps, and heartbeats use -1.
fn fail_ack_mismatch(
    up: &mut hdfs_pqe::TransferStream,
    down: &hdfs_pqe::TransferStream,
    expected: i64,
    received: i64,
) -> io::Error {
    let message = format!("downstream ack seqno: expected={expected}, received={received}");
    tracing::warn!("{message}");
    // Hadoop marks the downstream node bad so the client starts pipeline recovery.
    let _ = write_ack(
        up,
        expected,
        &[Status::Success as i32, Status::Error as i32],
    );
    let _ = down.shutdown(std::net::Shutdown::Both);
    let _ = up.shutdown(std::net::Shutdown::Write);
    // Wake the receiver if it is blocked reading more packets, releasing the
    // disk reservation.
    let _ = up.shutdown(std::net::Shutdown::Read);
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn flush_tail_acks(
    stream: &mut impl Write,
    pending: &mut Vec<i64>,
    buf: &mut Vec<u8>,
    ack: &mut PipelineAckProto,
) -> io::Result<()> {
    if pending.is_empty() {
        return Ok(());
    }
    buf.clear();
    let replies = [Status::Success as i32];
    for &seqno in pending.iter() {
        ack.clear();
        ack.seqno = seqno;
        ack.reply.extend_from_slice(&replies);
        ack.downstream_ack_time_nanos = Some(0);
        append_varint(buf, ack.encoded_len());
        ack.encode(&mut *buf)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    }
    pending.clear();
    stream.write_all(buf)?;
    stream.flush()
}

struct OpenedReplica {
    file: File,
    on_disk: u64,
    truncated: bool,
    copied: bool,
    existing_meta_on_rbw: bool,
}

fn open_replica(
    replicas: &ReplicaSet,
    block_id: u64,
    generation: u64,
    stage: i32,
    min_bytes_rcvd: u64,
    pool: &str,
    block_size: u64,
) -> io::Result<OpenedReplica> {
    let storage = replicas.storage();
    let prior_meta = storage.current_meta(block_id);
    storage.note_generation(block_id, generation);
    if storage.is_protected(block_id) {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "refusing to rewrite an existing Java block file",
        ));
    }
    let rbw = io_path(storage.rbw_file(block_id))?;
    if let Some(parent) = rbw.parent() {
        replica::ensure_real_directory(parent)?;
    }
    let create =
        stage == STAGE_CREATE || stage == STAGE_TRANSFER_RBW || stage == STAGE_TRANSFER_FINALIZED;
    let recovery = matches!(
        stage,
        STAGE_APPEND | STAGE_APPEND_RECOVERY | STAGE_STREAMING_RECOVERY | STAGE_CLOSE_RECOVERY
    );
    if create {
        if let Some(meta_path) = prior_meta {
            if let Some(existing) = replica::read_sidecar(&meta_path) {
                if existing.generation > generation {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "newer replica generation",
                    ));
                }
                if native_pool_conflict(&meta_path, &existing, pool) {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "replica belongs to another block pool",
                    ));
                }
            }
        }
        let _ = block_size;
        let file = replica::open_write_nofollow(&rbw, true, true)?;
        return Ok(OpenedReplica {
            file,
            on_disk: 0,
            truncated: false,
            copied: false,
            existing_meta_on_rbw: false,
        });
    }
    if recovery {
        if let Some(existing) = prior_meta.as_deref().and_then(replica::read_sidecar) {
            if existing.generation > generation {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "newer replica generation",
                ));
            }
        }
    }
    let block_path = io_path(storage.block_file(block_id))?;
    let rbw_meta = io_path(storage.rbw_sidecar(block_id))?;
    let mut copied = false;
    let mut existing_meta_on_rbw = false;
    let source = if replica::open_read_nofollow(&rbw).is_ok() {
        let pool_meta = if rbw_meta.exists() {
            rbw_meta.as_path()
        } else if let Some(prev) = prior_meta.as_deref().filter(|p| p.exists()) {
            prev
        } else {
            rbw_meta.as_path()
        };
        require_native_pool(pool_meta, pool)?;
        if rbw_meta.exists() {
            existing_meta_on_rbw = true;
        } else if storage.is_java() {
            if let Some(prev) = prior_meta.as_deref() {
                if prev.exists() && prev != rbw_meta && fs::rename(prev, &rbw_meta).is_ok() {
                    existing_meta_on_rbw = true;
                    let len = fs::metadata(&rbw).map(|m| m.len()).unwrap_or(0);
                    storage.retarget_rbw(block_id, rbw_meta.clone(), generation, len);
                }
            }
        }
        rbw.clone()
    } else if replica::open_read_nofollow(&block_path).is_ok() {
        let old_meta = prior_meta
            .clone()
            .filter(|p| p.exists())
            .unwrap_or_else(|| {
                io_path(storage.sidecar_file(block_id)).unwrap_or_else(|_| rbw_meta.clone())
            });
        require_native_pool(&old_meta, pool)?;
        let _guard = storage.lock_disk();
        let meta_stat = fs::symlink_metadata(&block_path)?;
        // Move finalized -> rbw in O(1) when not hard-linked (matches Hadoop
        // FsDatasetImpl.append); copy-on-write only if nlink > 1 or EXDEV.
        if meta_stat.nlink() == 1 && fs::rename(&block_path, &rbw).is_ok() {
            // On Java layout, rename .meta into rbw/ so it can be adopted in
            // place. On legacy native layout, keep blocks/<id>.chk intact as
            // the crash-safe sidecar until finalize atomically replaces it.
            if storage.is_java()
                && old_meta.exists()
                && old_meta != rbw_meta
                && fs::symlink_metadata(&old_meta)
                    .map(|m| m.nlink() == 1)
                    .unwrap_or(false)
                && fs::rename(&old_meta, &rbw_meta).is_ok()
            {
                existing_meta_on_rbw = true;
            }
            let promoted_meta = if existing_meta_on_rbw {
                rbw_meta.clone()
            } else {
                old_meta.clone()
            };
            storage.promote_finalized_to_rbw(
                block_id,
                generation,
                meta_stat.len(),
                pool,
                rbw.clone(),
                promoted_meta,
            );
        } else {
            copy_regular(&block_path, &rbw)?;
            copied = true;
        }
        rbw.clone()
    } else if stage == STAGE_CLOSE {
        replica::open_write_nofollow(&rbw, true, true)?;
        rbw.clone()
    } else {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "replica is not on this datanode",
        ));
    };
    let file = replica::open_write_nofollow(&source, false, false)?;
    let old_len = file.metadata()?.len();
    if recovery {
        let kept = min_bytes_rcvd.min(old_len);
        let truncated = kept < old_len;
        if truncated {
            file.set_len(kept)?;
        }
        return Ok(OpenedReplica {
            file,
            on_disk: kept,
            truncated,
            copied,
            existing_meta_on_rbw,
        });
    }
    Ok(OpenedReplica {
        file,
        on_disk: old_len,
        truncated: false,
        copied,
        existing_meta_on_rbw,
    })
}

fn finalize_replica(
    replicas: &ReplicaSet,
    block_id: u64,
    clean_old_metas: bool,
    on_disk: u64,
    kind: ChecksumKind,
    bpc: u32,
    sums: &ChunkChecksum,
) -> io::Result<()> {
    let _guard = replicas.storage().lock_disk();
    let storage = replicas.storage();
    if storage.is_protected(block_id) {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "refusing to rewrite an existing Java block file",
        ));
    }
    let data_dst = io_path(storage.block_file(block_id))?;
    let meta_dst = io_path(storage.sidecar_file(block_id))?;
    let data_src = io_path(storage.rbw_file(block_id))?;
    let meta_src = io_path(storage.rbw_sidecar(block_id))?;
    if let Some(parent) = data_dst.parent() {
        fs::create_dir_all(parent)?;
    }
    // Sequential writes already stored verified packet checksums. Recovery,
    // append, and partial-chunk writes still rebuild `.meta` from the bytes.
    // Coverage is checked from the in-memory checksum state so finalize does
    // not re-read and hex-decode the `.chk` file.
    let rebuilt = if checksums_cover_memory(on_disk, kind, bpc, sums) {
        REPLICA_CHECKSUM_REUSES.fetch_add(1, Ordering::Relaxed);
        false
    } else {
        refresh_replica_checksums(&data_src, &meta_src)?;
        true
    };
    fs::rename(&data_src, &data_dst)?;
    if let Err(err) = fs::rename(&meta_src, &meta_dst) {
        let _ = fs::rename(&data_dst, &data_src);
        return Err(err);
    }
    if storage.is_java() && (clean_old_metas || rebuilt) {
        if let Some(rbw_dir) = data_src.parent() {
            remove_block_metas_in(rbw_dir, block_id, &meta_dst);
        }
        if let Some(finalized_dir) = meta_dst.parent() {
            remove_block_metas_in(finalized_dir, block_id, &meta_dst);
        }
    }
    storage
        .note_finalized(block_id)
        .map_err(|err| io::Error::other(err.to_string()))?;
    storage.bump_epoch();
    Ok(())
}

/// Load existing full-chunk CRCs from the replica sidecar and read only the
/// trailing partial chunk (`< bpc` bytes) from `file`, avoiding a full-block
/// disk read and CRC32C recomputation on append reopen.
fn load_existing_checksums(
    file: &File,
    replicas: &ReplicaSet,
    block_id: u64,
    on_disk: u64,
    kind: ChecksumKind,
    bpc: u32,
    truncated: bool,
) -> Option<(ChunkChecksum, bool)> {
    let meta_path = io_path(replicas.storage().rbw_sidecar(block_id))
        .ok()
        .filter(|p| p.exists())
        .or_else(|| replicas.storage().current_meta(block_id))?;
    let sidecar = replica::read_sidecar(&meta_path)?;
    if sidecar.kind != kind || sidecar.bpc != bpc {
        return None;
    }
    if kind == ChecksumKind::Null {
        return Some((ChunkChecksum::new(kind, bpc), true));
    }
    let chunk = u64::from(bpc.max(1));
    let full_chunks = on_disk / chunk;
    let rem = usize::try_from(on_disk % chunk).ok()?;
    let need_completed = usize::try_from(full_chunks.saturating_mul(4)).ok()?;
    let expected_crc_bytes = need_completed.checked_add(if rem > 0 { 4 } else { 0 })?;
    if sidecar.crcs.len() < need_completed
        || (!truncated && sidecar.crcs.len() != expected_crc_bytes)
    {
        return None;
    }
    let mut tail = vec![0u8; rem];
    if rem > 0 && file.read_exact_at(&mut tail, full_chunks * chunk).is_err() {
        return None;
    }
    let sums =
        ChunkChecksum::from_existing(kind, bpc, sidecar.crcs[..need_completed].to_vec(), &tail);
    let partial_matches = if rem == 0 {
        sidecar.crcs.len() == need_completed
    } else if truncated {
        false
    } else {
        let expect = sums.partial_checksum()?;
        sidecar.crcs.len() == need_completed + 4
            && sidecar.crcs.get(need_completed..need_completed + 4) == Some(expect.as_slice())
    };
    Some((sums, partial_matches))
}

fn checksums_on_disk(
    replicas: &ReplicaSet,
    block_id: u64,
    kind: ChecksumKind,
    bpc: u32,
) -> io::Result<ChunkChecksum> {
    let mut sums = ChunkChecksum::new(kind, bpc);
    let data = io_path(replicas.storage().rbw_file(block_id))?;
    let mut file = replica::open_read_nofollow(&data)?;
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        sums.push(&buf[..n]);
    }
    Ok(sums)
}

/// Native replicas are not scoped by a directory. A different pool's bytes
/// stay where they are; this request does not keep or relabel them.
fn native_pool_conflict(meta_path: &Path, side: &Sidecar, request_pool: &str) -> bool {
    if meta_path.extension().and_then(|ext| ext.to_str()) == Some("meta") {
        return false;
    }
    side.block_pool_id.is_empty() || side.block_pool_id != request_pool
}

fn require_native_pool(meta_path: &Path, request_pool: &str) -> io::Result<()> {
    if meta_path.extension().and_then(|ext| ext.to_str()) == Some("meta") {
        return Ok(());
    }
    let Some(side) = replica::read_sidecar(meta_path) else {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "replica belongs to another block pool",
        ));
    };
    if native_pool_conflict(meta_path, &side, request_pool) {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "replica belongs to another block pool",
        ));
    }
    Ok(())
}

fn copy_regular(from: &Path, to: &Path) -> io::Result<u64> {
    let mut source = replica::open_read_nofollow(from)?;
    let mut dest = replica::open_write_nofollow(to, true, true)?;
    io::copy(&mut source, &mut dest)
}

struct RbwSetup<'a> {
    replicas: &'a ReplicaSet,
    block_id: u64,
    generation: u64,
    kind: ChecksumKind,
    bpc: u32,
    len: u64,
    sums: &'a ChunkChecksum,
    pool: &'a str,
    create: bool,
    keep_existing_meta: bool,
}

fn open_rbw_meta(setup: RbwSetup<'_>) -> io::Result<RbwMeta> {
    let replicas = setup.replicas;
    let block_id = setup.block_id;
    let generation = setup.generation;
    let len = setup.len;
    let pool = setup.pool;
    let _guard = replicas.storage().lock_disk();
    let had_prior_meta = replicas.storage().current_meta(block_id).is_some();
    let path = io_path(replicas.storage().rbw_sidecar(block_id))?;
    let meta = RbwMeta::open(RbwMetaOpen {
        path: &path,
        generation,
        kind: setup.kind,
        bpc: setup.bpc,
        pool,
        existing: setup.sums,
        len,
        create: setup.create,
        keep_existing_meta: setup.keep_existing_meta,
    })?;
    // A new generation stamp is a new filename. Java refuses a directory
    // that still has the previous `blk_<id>_<stamp>.meta`. Skip the directory
    // scan on a fresh create that has no prior replica on this volume.
    if !setup.create || had_prior_meta {
        if let Some(dir) = path.parent() {
            remove_block_metas_in(dir, block_id, &path);
        }
    }
    let data = io_path(replicas.storage().rbw_file(block_id))?;
    replicas
        .storage()
        .note_rbw(block_id, generation, len, pool, data, path.clone());
    replicas
        .storage()
        .retarget_rbw(block_id, path, generation, len);
    replicas.storage().bump_epoch();
    Ok(meta)
}

/// Buffered data and checksums shared by a forwarding receiver and readers.
/// The receiver owns this state while processing a packet; readers take it only
/// when they need the bytes or checksums.
struct PipelineData {
    buffer: SeqWriteBuf,
    sums: ChunkChecksum,
    active: bool,
}

pub(crate) struct PipelineView {
    acked: std::sync::atomic::AtomicU64,
    data: std::sync::Mutex<PipelineData>,
    file: File,
    downstream: usize,
}

impl std::fmt::Debug for PipelineView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipelineView")
            .field("acked", &self.visible_len())
            .finish()
    }
}

struct ClosePipelineView(Option<Arc<PipelineView>>);

impl Drop for ClosePipelineView {
    fn drop(&mut self) {
        if let Some(view) = self.0.as_ref() {
            view.set_active(false);
        }
    }
}

impl PipelineView {
    fn lock(&self) -> std::sync::MutexGuard<'_, PipelineData> {
        self.data.lock().unwrap_or_else(|err| err.into_inner())
    }

    pub(crate) fn visible_len(&self) -> u64 {
        self.acked.load(Ordering::Acquire)
    }

    fn set_active(&self, active: bool) -> bool {
        let mut data = self.lock();
        std::mem::replace(&mut data.active, active)
    }

    pub(crate) fn disable(&self) -> bool {
        self.set_active(false)
    }

    pub(crate) fn restore(&self, active: bool) {
        self.set_active(active);
    }

    fn flush_locked(&self, data: &mut PipelineData, visible: u64) -> io::Result<()> {
        if data.active && !data.buffer.is_empty() && data.buffer.offset < visible {
            data.buffer.flush_to(&self.file)?;
        }
        Ok(())
    }

    pub(crate) fn prepare_read(&self) -> io::Result<u64> {
        let mut data = self.lock();
        let visible = self.visible_len();
        self.flush_locked(&mut data, visible)?;
        Ok(visible)
    }

    pub(crate) fn read_snapshot(
        &self,
        meta: &Path,
        sidecar: &mut Sidecar,
        range: Option<(u64, u64)>,
    ) -> io::Result<u64> {
        let mut data = self.lock();
        let visible = self.visible_len();
        self.flush_locked(&mut data, visible)?;
        sidecar.len = visible;
        sidecar.crc_base = 0;
        sidecar.crcs.clear();
        if sidecar.kind == ChecksumKind::Null {
            return Ok(visible);
        }
        let chunk = u64::from(sidecar.bpc.max(1));
        let full = usize::try_from((visible / chunk) * 4)
            .map_err(|_| io::Error::other("checksum length overflow"))?;
        let completed = data.sums.completed();
        let tail = (visible % chunk) as usize;
        let mut need_tail = tail != 0;
        if data.sums.base() == 0 {
            let prefix = completed.get(..full).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "live checksums are missing")
            })?;
            sidecar.crcs.extend_from_slice(prefix);
        } else {
            let completed_visible = completed
                .get(..full.saturating_sub(data.sums.base()))
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "live checksums are missing")
                })?;
            // Include the tail slot to determine whether this range needs it.
            let end = full + if tail != 0 { 4 } else { 0 };
            let mut memory = Vec::new();
            let window = if tail != 0 {
                memory.reserve_exact(completed_visible.len() + 4);
                memory.extend_from_slice(completed_visible);
                memory.extend_from_slice(&[0; 4]);
                memory.as_slice()
            } else {
                completed_visible
            };
            let (base, crcs) = crate::replica::streamed_checksums(
                meta,
                range,
                sidecar.bpc,
                end,
                data.sums.base(),
                window,
            )?;
            sidecar.crc_base = base;
            sidecar.crcs = crcs;
            if tail != 0 && base + sidecar.crcs.len() == end && !sidecar.crcs.is_empty() {
                let n = sidecar.crcs.len();
                sidecar.crcs.truncate(n - 4);
            } else {
                need_tail = false;
            }
        }
        if need_tail {
            let mut bytes = vec![0u8; tail];
            self.file.read_exact_at(&mut bytes, visible - tail as u64)?;
            sidecar
                .crcs
                .extend_from_slice(&sidecar.kind.of_chunk(&bytes).to_be_bytes());
        }
        Ok(visible)
    }
}

enum PipelineAccess<'a> {
    Local {
        buffer: &'a mut SeqWriteBuf,
        sums: &'a mut ChunkChecksum,
    },
    Shared(std::sync::MutexGuard<'a, PipelineData>),
}

impl PipelineAccess<'_> {
    fn split(&mut self) -> (&mut SeqWriteBuf, &mut ChunkChecksum) {
        match self {
            Self::Local { buffer, sums } => (buffer, sums),
            Self::Shared(data) => {
                let data = &mut **data;
                (&mut data.buffer, &mut data.sums)
            }
        }
    }
}

/// A packet forwarded downstream. Hadoop stores the same pair for each
/// pending acknowledgment.
#[derive(Clone, Copy, Debug)]
struct QueuedPacket {
    seqno: i64,
    last_byte_in_block: u64,
}

impl QueuedPacket {
    fn new(packet: &crate::transfer::Packet, local_len: u64) -> Self {
        let data_len = packet.data_range.len() as u64;
        let last_byte_in_block = if packet.seqno == -1 {
            0
        } else {
            packet
                .offset_in_block
                .saturating_add(data_len)
                .min(local_len)
        };
        Self {
            seqno: packet.seqno,
            last_byte_in_block,
        }
    }
}

/// FIFO of forwarded packets awaiting downstream acknowledgments.
#[derive(Default)]
struct AckQueue {
    pending: std::collections::VecDeque<QueuedPacket>,
    failed: bool,
}

impl AckQueue {
    fn push(&mut self, packet: QueuedPacket) {
        self.pending.push_back(packet);
    }

    fn front(&self) -> io::Result<QueuedPacket> {
        self.pending.front().copied().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "no packet awaits acknowledgment",
            )
        })
    }

    fn pop(&mut self) -> io::Result<QueuedPacket> {
        self.pending.pop_front().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "no packet awaits acknowledgment",
            )
        })
    }

    fn acknowledge(
        &mut self,
        incoming: &PipelineAckProto,
        view: Option<&PipelineView>,
    ) -> io::Result<QueuedPacket> {
        let expected = self.front()?.seqno;
        if incoming.seqno != expected {
            self.failed = true;
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "downstream ack seqno: expected={expected}, received={}",
                    incoming.seqno
                ),
            ));
        }
        let packet = self.pop()?;
        if let Some(view) = view {
            let success = incoming.reply.len() == view.downstream
                && incoming
                    .reply
                    .iter()
                    .all(|status| *status == Status::Success as i32);
            if !success {
                self.failed = true;
            } else if !self.failed
                && packet.seqno != -1
                && packet.last_byte_in_block > view.acked.load(Ordering::Relaxed)
            {
                view.acked
                    .store(packet.last_byte_in_block, Ordering::Release);
            }
        }
        Ok(packet)
    }
}

/// Forwards downstream ACKs upstream without stalling packet receive.
///
/// Hadoop `PacketResponder` reads the mirror ACK on its own thread. This
/// process does the same so a pipeline is not stop-and-wait on every packet.
struct AckPipeline {
    expect: Sender<AckCmd>,
    last_ready: Receiver<io::Result<()>>,
    release: Sender<()>,
    done: Receiver<io::Result<()>>,
    worker: Option<JoinHandle<()>>,
    pending: std::sync::Arc<AtomicUsize>,
}

enum AckCmd {
    Packet(QueuedPacket),
    Last(QueuedPacket),
    Stop,
}

impl AckPipeline {
    #[cfg(test)]
    fn start(
        upstream: &hdfs_pqe::TransferStream,
        downstream: &hdfs_pqe::TransferStream,
    ) -> io::Result<Self> {
        Self::start_with_view(upstream, downstream, None)
    }

    fn start_with_view(
        upstream: &hdfs_pqe::TransferStream,
        downstream: &hdfs_pqe::TransferStream,
        view: Option<Arc<PipelineView>>,
    ) -> io::Result<Self> {
        let mut up = upstream.try_clone()?;
        let down = downstream.try_clone()?;
        let (expect_tx, expect_rx) = mpsc::channel();
        let (ready_tx, ready_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let pending = std::sync::Arc::new(AtomicUsize::new(0));
        let pending_bg = pending.clone();
        let worker = thread::Builder::new()
            .name("dn-ack".into())
            .spawn(move || {
                let result = ack_loop(
                    &mut up,
                    down,
                    &expect_rx,
                    &ready_tx,
                    &release_rx,
                    &pending_bg,
                    view.as_deref(),
                );
                let _ = done_tx.send(result);
            })?;
        Ok(Self {
            expect: expect_tx,
            last_ready: ready_rx,
            release: release_tx,
            done: done_rx,
            worker: Some(worker),
            pending,
        })
    }

    #[cfg(test)]
    fn expect_ack(&self, seqno: i64) -> io::Result<()> {
        self.expect_queued(QueuedPacket {
            seqno,
            last_byte_in_block: 0,
        })
    }

    fn expect_queued(&self, packet: QueuedPacket) -> io::Result<()> {
        self.pending.fetch_add(1, Ordering::Relaxed);
        self.expect
            .send(AckCmd::Packet(packet))
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "ack pipeline stopped"))
    }

    fn expect_last_queued(&self, packet: QueuedPacket) -> io::Result<()> {
        self.pending.fetch_add(1, Ordering::Relaxed);
        self.expect
            .send(AckCmd::Last(packet))
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "ack pipeline stopped"))
    }

    fn wait_last_downstream(&self) -> io::Result<()> {
        self.last_ready.recv().unwrap_or_else(|_| {
            Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "ack pipeline stopped",
            ))
        })
    }

    fn release_last(&self) -> io::Result<()> {
        self.release
            .send(())
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "ack pipeline stopped"))
    }

    fn finish(mut self) -> io::Result<()> {
        let _ = self.expect.send(AckCmd::Stop);
        let result = match self.done.recv_timeout(Duration::from_secs(60)) {
            Ok(result) => result,
            Err(RecvTimeoutError::Timeout) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "downstream ack timed out",
            )),
            Err(RecvTimeoutError::Disconnected) => Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "ack pipeline stopped",
            )),
        };
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
        result
    }
}

impl Drop for AckPipeline {
    fn drop(&mut self) {
        let _ = self.release.send(());
        let _ = self.expect.send(AckCmd::Stop);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn check_ack_seqno(
    queue: &mut AckQueue,
    received: i64,
    up: &mut hdfs_pqe::TransferStream,
    down: &hdfs_pqe::TransferStream,
) -> io::Result<()> {
    let expected = queue.front()?.seqno;
    if received != expected {
        queue.failed = true;
        return Err(fail_ack_mismatch(up, down, expected, received));
    }
    Ok(())
}

fn ack_loop(
    up: &mut hdfs_pqe::TransferStream,
    down: hdfs_pqe::TransferStream,
    expect: &Receiver<AckCmd>,
    last_ready: &Sender<io::Result<()>>,
    release: &Receiver<()>,
    pending: &AtomicUsize,
    view: Option<&PipelineView>,
) -> io::Result<()> {
    let mut queue = AckQueue::default();
    let mut down = BufReader::new(down);
    let mut read_buf = Vec::new();
    let mut replies = Vec::new();
    let mut ack_buf = Vec::new();
    let mut incoming = PipelineAckProto::default();
    let mut outgoing = PipelineAckProto::default();
    loop {
        match expect.recv() {
            Ok(AckCmd::Packet(packet)) => {
                queue.push(packet);
                let seqno = queue.front()?.seqno;
                read_downstream_ack(up, &mut down, &mut read_buf, &mut incoming)?;
                check_ack_seqno(&mut queue, incoming.seqno, up, down.get_ref())?;
                let packet = queue.acknowledge(&incoming, view)?;
                debug_assert_eq!(packet.seqno, seqno);
                replies.clear();
                replies.push(Status::Success as i32);
                replies.extend_from_slice(&incoming.reply);
                write_ack_reused(up, seqno, &replies, &mut ack_buf, &mut outgoing)?;
                pending.fetch_sub(1, Ordering::Relaxed);
            }
            Ok(AckCmd::Last(packet)) => {
                queue.push(packet);
                let seqno = queue.front()?.seqno;
                if let Err(err) = read_downstream_ack(up, &mut down, &mut read_buf, &mut incoming)
                    .and_then(|()| check_ack_seqno(&mut queue, incoming.seqno, up, down.get_ref()))
                {
                    let _ = last_ready.send(Err(io::Error::new(err.kind(), err.to_string())));
                    return Err(err);
                }
                replies.clear();
                replies.push(Status::Success as i32);
                replies.extend_from_slice(&incoming.reply);
                let _ = queue.acknowledge(&incoming, view)?;
                let _ = last_ready.send(Ok(()));
                let _ = release.recv();
                write_ack_reused(up, seqno, &replies, &mut ack_buf, &mut outgoing)?;
                pending.fetch_sub(1, Ordering::Relaxed);
            }
            Ok(AckCmd::Stop) | Err(_) => return Ok(()),
        }
    }
}

/// Delete every other `blk_<id>_*.meta` in `dir`. Data files and other blocks
/// stay. `keep` is the meta just written for this replica.
fn remove_block_metas_in(dir: &Path, block_id: u64, keep: &Path) {
    let prefix = format!("blk_{}_", block_id as i64);
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path == keep {
            continue;
        }
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if name.starts_with(&prefix) && name.ends_with(".meta") {
            let _ = fs::remove_file(path);
        }
    }
}

fn checksums_cover_memory(len: u64, kind: ChecksumKind, bpc: u32, sums: &ChunkChecksum) -> bool {
    if kind == ChecksumKind::Null {
        return sums.completed().is_empty() && sums.partial_checksum().is_none();
    }
    let chunk = u64::from(bpc.max(1));
    let chunks = if len == 0 { 0 } else { len.div_ceil(chunk) };
    let need = usize::try_from(chunks.saturating_mul(4)).unwrap_or(usize::MAX);
    let have = sums
        .base()
        .saturating_add(sums.completed().len())
        .saturating_add(usize::from(sums.partial_checksum().is_some()) * 4);
    have == need
}

fn refresh_replica_checksums(data: &Path, meta: &Path) -> io::Result<()> {
    REPLICA_CHECKSUM_REFRESHES.fetch_add(1, Ordering::Relaxed);
    let Some(mut sidecar) = replica::read_sidecar(meta) else {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "replica meta is missing",
        ));
    };
    let file = replica::open_read_nofollow(data)?;
    sidecar.len = file.metadata()?.len();
    sidecar.crcs = checksum_reader(file, sidecar.kind, sidecar.bpc)?;
    replica::write_sidecar(meta, &sidecar)
}

fn io_path(result: Result<PathBuf, HdfsError>) -> io::Result<PathBuf> {
    result.map_err(|err| io::Error::other(err.to_string()))
}

/// `DataXceiver.transferBlock` / `DataNode.transferReplicaForPipelineRecovery`.
/// The client asks this DataNode to stream its RBW or finalized replica to
/// the replacement node with `TRANSFER_RBW` or `TRANSFER_FINALIZED`.
fn transfer_block(
    client: &mut hdfs_pqe::TransferStream,
    body: &[u8],
    replicas: &ReplicaSet,
    identity: &Registration,
) -> io::Result<()> {
    let op = OpTransferBlockProto::decode(body)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    let block = &op.header.base_header.block;
    let Some(located) = replicas.locate(block.block_id) else {
        write_response(client, Status::Error, None, None, Some("block not found"))?;
        return Ok(());
    };
    if located.generation < block.generation_stamp {
        write_response(
            client,
            Status::Error,
            None,
            None,
            Some("stored generation stamp is behind the request"),
        )?;
        return Ok(());
    }
    let stage = match located.state {
        ReplicaState::Rbw => STAGE_TRANSFER_RBW,
        ReplicaState::Finalized => STAGE_TRANSFER_FINALIZED,
    };
    let Some(meta) = replicas
        .live_sidecar(block.block_id)
        .map(|(_, side)| side)
        .or_else(|| replica::read_sidecar(&located.meta))
    else {
        write_response(
            client,
            Status::Error,
            None,
            None,
            Some("replica meta is missing"),
        )?;
        return Ok(());
    };
    if op.targets.is_empty() {
        write_response(client, Status::Success, None, None, None)?;
        return Ok(());
    }
    let target = &op.targets[0];
    let addr = format!("{}:{}", target.id.ip_addr, target.id.xfer_port);
    let socket = addr
        .to_socket_addrs()
        .map_err(|err| io::Error::other(format!("{addr}: {err}")))?
        .next()
        .ok_or_else(|| io::Error::other(addr.clone()))?;
    let dest = TcpStream::connect_timeout(&socket, Duration::from_secs(10))?;
    dest.set_nodelay(true).ok();
    let _ = dest.set_read_timeout(Some(Duration::from_secs(60)));
    let _ = dest.set_write_timeout(Some(Duration::from_secs(60)));
    let mut dest = hdfs_pqe::maybe_encrypt_client_stream(dest)
        .map_err(|err| io::Error::other(err.to_string()))?;
    let mut write = write_request(
        &op.header.client_name,
        &block.pool_id,
        block.block_id,
        located.generation,
        located.length,
        meta.bpc,
        &[],
    );
    if write.header.base_header.token.is_none() {
        write.header.base_header.token = dn_or_attached_token(
            replicas,
            &block.pool_id,
            block.block_id,
            hdfs_pqe::AccessMode::WRITE.union(hdfs_pqe::AccessMode::COPY),
        );
    }
    write.targets = op.targets.iter().skip(1).cloned().collect();
    write.stage = stage;
    write.pipeline_size = 0;
    write.min_bytes_rcvd = 0;
    write.max_bytes_rcvd = 0;
    write.latest_generation_stamp = 0;
    write.requested_checksum = ChecksumProto {
        r#type: proto_type(meta.kind),
        bytes_per_checksum: meta.bpc,
    };
    write.source = Some(our_info(identity));
    if let Some(kind) = op.target_storage_types.first().copied() {
        write.storage_type = Some(kind);
        write.target_storage_types = op.target_storage_types.iter().skip(1).copied().collect();
    }
    if let Some(id) = op.target_storage_ids.first() {
        write.storage_id = Some(id.clone());
        write.target_storage_ids = op.target_storage_ids.iter().skip(1).cloned().collect();
    }
    dest.write_all(&DATA_TRANSFER_VERSION.to_be_bytes())?;
    dest.write_all(&[OP_WRITE_BLOCK])?;
    write_delimited(&mut dest, &write.encode_to_vec())?;
    let mut file = replica::open_read_nofollow(&located.data)?;
    let mut limited = (&mut file).take(located.length);
    let mut writer =
        PacketWriter::with_packet_size(&mut dest, meta.kind, meta.bpc, DEFAULT_PACKET_DATA)?;
    writer.write_from(&mut limited)?;
    writer.finish(false)?;
    let status = read_response_status(&mut dest)?;
    if status != Status::Success as i32 {
        write_response(
            client,
            Status::Error,
            None,
            None,
            Some("transfer destination refused the replica"),
        )?;
        return Ok(());
    }
    write_response(client, Status::Success, None, None, None)
}

/// `DataXceiver.copyBlock`. Streams the replica with the balancer throttler.
fn copy_block(
    stream: &mut hdfs_pqe::TransferStream,
    body: &[u8],
    replicas: &ReplicaSet,
    config: XceiverConfig,
) -> io::Result<()> {
    let op = OpCopyBlockProto::decode(body)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    let block_id = op.header.block.block_id;
    let Some((located, meta)) = replicas.live_sidecar(block_id).or_else(|| {
        replicas
            .locate(block_id)
            .and_then(|located| replica::read_sidecar(&located.meta).map(|side| (located, side)))
    }) else {
        write_response(stream, Status::Error, None, None, Some("block not found"))?;
        return Ok(());
    };
    if located.generation < op.header.block.generation_stamp {
        write_response(
            stream,
            Status::Error,
            None,
            None,
            Some("stored generation stamp is behind the request"),
        )?;
        return Ok(());
    }
    let info = ReadOpChecksumInfoProto {
        checksum: ChecksumProto {
            r#type: proto_type(meta.kind),
            bytes_per_checksum: meta.bpc,
        },
        chunk_offset: 0,
    };
    write_response(stream, Status::Success, Some(info), None, None)?;
    let mut file = replica::open_read_nofollow(&located.data)?;
    let mut writer =
        PacketWriter::with_packet_size(&mut *stream, meta.kind, meta.bpc, DEFAULT_PACKET_DATA)?;
    if meta.kind != ChecksumKind::Null {
        writer.set_stored_checksums(meta.crcs.clone());
    }
    let mut left = located.length;
    while left > 0 {
        let want = left.min(u64::try_from(DEFAULT_PACKET_DATA).unwrap_or(u64::MAX));
        let mut limited = (&mut file).take(want);
        let sent = writer.write_from(&mut limited)?;
        if sent == 0 {
            break;
        }
        replicas.throttle_balance(sent);
        left = left.saturating_sub(sent);
    }
    writer.finish(false)?;
    drop(writer);
    let _ = config;
    stream.write_all(b"d")?;
    stream.flush()?;
    Ok(())
}

/// `DataXceiver.replaceBlock`. The target pulls the replica from `source`
/// with `COPY_BLOCK`, stores it, and reports the receive to the NameNode.
fn replace_block(
    client: &mut hdfs_pqe::TransferStream,
    _reader: &mut BufReader<hdfs_pqe::TransferStream>,
    body: &[u8],
    replicas: &ReplicaSet,
    identity: &Registration,
) -> io::Result<()> {
    let op = OpReplaceBlockProto::decode(body)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    let block = &op.header.block;
    if replicas.locate(block.block_id).is_some() {
        write_response(client, Status::Success, None, None, None)?;
        return Ok(());
    }
    let source = TransferNode {
        ip: op.source.id.ip_addr.clone(),
        host: op.source.id.host_name.clone(),
        uuid: op.source.id.datanode_uuid.clone(),
        xfer_port: op.source.id.xfer_port,
        info_port: op.source.id.info_port,
        ipc_port: op.source.id.ipc_port,
    };
    let mut proxy = match connect_transfer(&source) {
        Ok(stream) => stream,
        Err(err) => {
            write_response(client, Status::Error, None, None, Some(&err.to_string()))?;
            return Ok(());
        }
    };
    proxy.write_all(&DATA_TRANSFER_VERSION.to_be_bytes())?;
    proxy.write_all(&[OP_COPY_BLOCK])?;
    write_delimited(
        &mut proxy,
        &OpCopyBlockProto {
            header: {
                let mut header = op.header.clone();
                if header.token.is_none() {
                    header.token = dn_or_attached_token(
                        replicas,
                        &header.block.pool_id,
                        header.block.block_id,
                        hdfs_pqe::AccessMode::COPY,
                    );
                }
                header
            },
        }
        .encode_to_vec(),
    )?;
    let bytes = read_delimited(&mut proxy)?;
    let resp = BlockOpResponseProto::decode(bytes.as_slice())
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    if resp.status != Status::Success as i32 {
        write_response(
            client,
            Status::Error,
            None,
            None,
            Some("copy block from proxy failed"),
        )?;
        return Ok(());
    }
    let info = resp.read_op_checksum_info.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "copy block omitted checksum info",
        )
    })?;
    let kind = kind_of(info.checksum.r#type);
    let bpc = info.checksum.bytes_per_checksum.max(1);
    let generation = block.generation_stamp;
    let pool = block.pool_id.clone();
    let block_id = block.block_id;
    let mut reservation = match replicas.storage().disk_space().reserve(
        replicas.storage().root_path(),
        block_id,
        0,
        block.num_bytes.unwrap_or(0),
        0,
        crate::disk_space::Admission::Create,
        || replicas.exact_dfs_snapshot(),
    ) {
        Ok(reservation) => reservation,
        Err(err) => {
            write_response(client, Status::Error, None, None, Some(&err.to_string()))?;
            return Ok(());
        }
    };
    let file = open_replica(replicas, block_id, generation, STAGE_CREATE, 0, &pool, 0)?.file;
    let mut sums = ChunkChecksum::new(kind, bpc);
    let mut meta = open_rbw_meta(RbwSetup {
        replicas,
        block_id,
        generation,
        kind,
        bpc,
        len: 0,
        sums: &sums,
        pool: &pool,
        create: true,
        keep_existing_meta: false,
    })?;
    let mut reader = PacketReader::new(&mut proxy, kind, bpc)?;
    let mut on_disk = 0u64;
    while let Some(packet) = reader.read_packet()? {
        if !packet.data().is_empty() {
            let end = on_disk.saturating_add(packet.data().len() as u64);
            if end > reservation.limit() {
                reservation.ensure(replicas.storage().root_path(), end, 0, || {
                    replicas.exact_dfs_snapshot()
                })?;
            }
            reservation.reserve_metadata(
                replicas.storage().root_path(),
                metadata_disk_bytes(replicas.storage(), kind, bpc, on_disk, end),
                !meta.is_dirty(),
                || replicas.exact_dfs_snapshot(),
            )?;
            file.write_all_at(packet.data(), on_disk)?;
            reservation.record_written(0, end);
            if !sums.push_verified(packet.data(), packet.checksums()) {
                sums.push(packet.data());
            }
            on_disk = on_disk.saturating_add(u64::try_from(packet.data().len()).unwrap_or(0));
            replicas.throttle_balance(u64::try_from(packet.data().len()).unwrap_or(0));
            meta.append_checksums(&sums, on_disk)?;
            if sums.completed().len() > crate::checksum::MAX_WRITE_CHECKSUM_MEMORY {
                meta.stream_completed(&mut sums, on_disk, None)?;
            }
        }
        let last = packet.last_in_block;
        reader.recycle(packet);
        if last {
            break;
        }
    }
    meta.flush()?;
    drop(meta);
    finalize_replica(replicas, block_id, false, on_disk, kind, bpc, &sums)?;
    replicas.publish(BlockEvent {
        block_id,
        generation,
        num_bytes: on_disk,
        change: BlockChange::Received,
        block_pool_id: pool,
    });
    let mut trailer = [0u8; 1];
    let _ = proxy.read_exact(&mut trailer);
    let _ = identity;
    write_response(client, Status::Success, None, None, None)
}

/// Returns `true` when the requested range was sent and the client should
/// follow with `ClientReadStatusProto`.
fn read_block(
    stream: &mut hdfs_pqe::TransferStream,
    body: &[u8],
    replicas: &ReplicaSet,
    metrics: &DnMetrics,
    config: XceiverConfig,
) -> io::Result<bool> {
    let op = OpReadBlockProto::decode(body)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    let block_id = op.header.base_header.block.block_id;
    let Some((located, meta)) = locate_readable(replicas, block_id, &op) else {
        write_response(stream, Status::Error, None, None, Some("block not found"))?;
        return Ok(false);
    };
    let native = located.meta.extension().and_then(|ext| ext.to_str()) != Some("meta");
    if native
        && (located.block_pool_id.is_empty()
            || located.block_pool_id != op.header.base_header.block.pool_id)
    {
        write_response(stream, Status::Error, None, None, Some("block not found"))?;
        return Ok(false);
    }
    let path = located.data;
    let mut file = match replica::open_read_nofollow(&path) {
        Ok(file) => file,
        Err(_) => {
            write_response(stream, Status::Error, None, None, Some("block not found"))?;
            return Ok(false);
        }
    };
    let file_len = file.metadata().map(|meta| meta.len()).unwrap_or(0);
    let end = op.offset.saturating_add(op.len);
    // Hadoop 3.5.0 BlockSender.java:274-284: reject when the replica's
    // generation stamp is behind the request, and allow reading when the
    // replica has a newer generation stamp (e.g. a snapshotted partial block
    // that was appended in place).
    if meta.generation < op.header.base_header.block.generation_stamp
        || op.offset > file_len
        || end > file_len
    {
        write_response(
            stream,
            Status::ErrorInvalid,
            None,
            None,
            Some("offset or generation"),
        )?;
        return Ok(false);
    }
    let send_checksums = op.send_checksums.unwrap_or(true);
    let kind = if send_checksums {
        meta.kind
    } else {
        ChecksumKind::Null
    };
    let chunk = u64::from(meta.bpc.max(1));
    let chunk_offset = op.offset - (op.offset % chunk);
    let send_len = end.saturating_sub(chunk_offset);
    if meta.kind != ChecksumKind::Null {
        let first = usize::try_from((chunk_offset / chunk).saturating_mul(4)).unwrap_or(usize::MAX);
        let chunks = if send_len == 0 {
            0
        } else {
            send_len.div_ceil(chunk)
        };
        let need = usize::try_from(chunks.saturating_mul(4)).unwrap_or(usize::MAX);
        let relative = first.saturating_sub(meta.crc_base);
        if meta.crc_base > first || meta.crcs.len() < relative.saturating_add(need) {
            replicas.note_bad_block(
                &op.header.base_header.block.pool_id,
                block_id,
                meta.generation,
                file_len,
            );
            write_response(stream, Status::ErrorChecksum, None, None, Some("checksum"))?;
            return Ok(false);
        }
    }
    let info = ReadOpChecksumInfoProto {
        checksum: ChecksumProto {
            r#type: proto_type(kind),
            bytes_per_checksum: meta.bpc,
        },
        chunk_offset,
    };
    write_response(stream, Status::Success, Some(info), None, None)?;
    let stored = if send_checksums && meta.kind != ChecksumKind::Null {
        let first = usize::try_from((chunk_offset / chunk).saturating_mul(4)).unwrap_or(0);
        let relative = first.saturating_sub(meta.crc_base);
        Some(meta.crcs.get(relative..).unwrap_or(&[]))
    } else {
        None
    };
    let sent = write_block_packets_stream(
        stream,
        &mut file,
        BlockPacketRead {
            kind,
            bytes_per_checksum: meta.bpc,
            start: chunk_offset,
            len: send_len,
            stored_crcs: stored,
            transfer_to: config.transfer_to_allowed,
        },
    )?;
    metrics.add_bytes_read(sent);
    Ok(true)
}

/// Read the optional Hadoop `ClientReadStatusProto` that follows a finished
/// `OP_READ_BLOCK`. Returns `false` when the client closed without sending it.
fn consume_client_read_status(reader: &mut impl Read) -> io::Result<bool> {
    let mut first = [0u8; 1];
    match reader.read(&mut first) {
        Ok(0) => return Ok(false),
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(false),
        Err(err) => return Err(err),
    }
    let mut len = u64::from(first[0] & 0x7f);
    let mut shift = 7;
    if first[0] & 0x80 != 0 {
        loop {
            if shift >= 70 {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "varint"));
            }
            let mut byte = [0u8; 1];
            reader.read_exact(&mut byte)?;
            len |= u64::from(byte[0] & 0x7f) << shift;
            if byte[0] & 0x80 == 0 {
                break;
            }
            shift += 7;
        }
    }
    let len = usize::try_from(len).unwrap_or(usize::MAX);
    if len > 64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "client read status is too large",
        ));
    }
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf)?;
    ClientReadStatusProto::decode(buf.as_slice())
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    Ok(true)
}

/// Find a replica the reader can open.
///
/// After a partial native-to-Java adoption the process may restart with
/// `current/VERSION` present while some replicas still live only as
/// `blocks/<id>`. `locate` falls back to those native files. If the Java
/// index has a stale generation, the native pair with the requested stamp
/// is used instead.
fn locate_readable(
    replicas: &ReplicaSet,
    block_id: u64,
    op: &OpReadBlockProto,
) -> Option<(crate::java_layout::StoredReplica, Sidecar)> {
    let want = op.header.base_header.block.generation_stamp;
    // Native volumes decode the `.chk` once here. `read_block` reuses it.
    if let Some(live) = replicas.live_sidecar_for_read(block_id, op.offset, op.len) {
        return Some(live);
    }
    if !replicas.storage().is_java() {
        return crate::replica::locate_native_sidecar_for_read(
            &replicas.storage().root(),
            block_id,
        );
    }
    let indexed = replicas.locate(block_id);
    if let Some(located) = indexed.as_ref() {
        if let Some(sidecar) = replica::read_sidecar_for_read(&located.meta, op.offset, op.len) {
            if sidecar.generation == want {
                return Some((located.clone(), sidecar));
            }
        }
    }
    if let Some(native) =
        crate::replica::locate_native_sidecar_for_read(&replicas.storage().root(), block_id)
    {
        if native.1.generation == want {
            return Some(native);
        }
    }
    let located = indexed?;
    let sidecar = replica::read_sidecar_for_read(&located.meta, op.offset, op.len)?;
    Some((located, sidecar))
}

fn connect_downstream(
    op: &OpWriteBlockProto,
    identity: &Registration,
    replicas: &ReplicaSet,
) -> Result<Option<hdfs_pqe::TransferStream>, String> {
    let Some(target) = op.targets.first() else {
        return Ok(None);
    };
    let addr = format!("{}:{}", target.id.ip_addr, target.id.xfer_port);
    let socket = addr
        .to_socket_addrs()
        .map_err(|err| format!("{addr}: {err}"))?
        .next()
        .ok_or_else(|| addr.clone())?;
    let stream =
        TcpStream::connect_timeout(&socket, Duration::from_secs(10)).map_err(|_| addr.clone())?;
    stream.set_nodelay(true).ok();
    let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(60)));
    let stream = hdfs_pqe::maybe_encrypt_client_stream(stream).map_err(|err| err.to_string())?;
    let mut forwarded = op.clone();
    forwarded.targets = op.targets.iter().skip(1).cloned().collect();
    if let Some(kind) = op.target_storage_types.first().copied() {
        forwarded.storage_type = Some(kind);
        forwarded.target_storage_types = op.target_storage_types.iter().skip(1).copied().collect();
    }
    if let Some(id) = op.target_storage_ids.first() {
        forwarded.storage_id = Some(id.clone());
        forwarded.target_storage_ids = op.target_storage_ids.iter().skip(1).cloned().collect();
    }
    if let Some(pin) = op.target_pinnings.first().copied() {
        forwarded.pinning = Some(pin);
        forwarded.target_pinnings = op.target_pinnings.iter().skip(1).copied().collect();
    }
    forwarded.source = Some(our_info(identity));
    if forwarded.header.base_header.token.is_none() {
        forwarded.header.base_header.token = dn_or_attached_token(
            replicas,
            &forwarded.header.base_header.block.pool_id,
            forwarded.header.base_header.block.block_id,
            hdfs_pqe::AccessMode::WRITE,
        );
    }
    let mut out = &stream;
    out.write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
        .map_err(|_| addr.clone())?;
    out.write_all(&[OP_WRITE_BLOCK]).map_err(|_| addr.clone())?;
    let bytes = forwarded.encode_to_vec();
    write_delimited(&mut out, &bytes).map_err(|_| addr)?;
    Ok(Some(stream))
}

fn our_info(identity: &Registration) -> DatanodeInfoProto {
    DatanodeInfoProto {
        id: DatanodeIdProto {
            ip_addr: identity.ip_addr.clone(),
            host_name: identity.hostname.clone(),
            datanode_uuid: identity.uuid.clone(),
            xfer_port: identity.xfer_port,
            info_port: identity.info_port,
            ipc_port: identity.ipc_port,
            info_secure_port: None,
        },
        capacity: None,
        dfs_used: None,
        remaining: None,
        block_pool_used: None,
        last_update: None,
        xceiver_count: None,
        location: None,
        non_dfs_used: None,
        admin_state: None,
        cache_capacity: None,
        cache_used: None,
        last_update_monotonic: None,
        upgrade_domain: None,
        last_block_report_time: None,
        last_block_report_monotonic: None,
        num_blocks: None,
        software_version: None,
    }
}

/// `OP_BLOCK_CHECKSUM` (85). `hdfs dfs -checksum` asks for `MD5CRC`: the MD5
/// of the stored chunk CRCs. `COMPOSITE_CRC` is one CRC per stripe of the
/// block bytes. The reply status is `SUCCESS`, with `checksumResponse` set.
fn block_checksum(
    stream: &mut hdfs_pqe::TransferStream,
    body: &[u8],
    replicas: &ReplicaSet,
) -> io::Result<()> {
    let op = match OpBlockChecksumProto::decode(body) {
        Ok(op) => op,
        Err(err) => {
            return write_response(
                stream,
                Status::ErrorInvalid,
                None,
                None,
                Some(&err.to_string()),
            );
        }
    };
    let block = &op.header.block;
    let Some(located) = replicas.locate(block.block_id) else {
        return write_response(
            stream,
            Status::ErrorInvalid,
            None,
            None,
            Some("block not found"),
        );
    };
    let Some(meta) = replicas
        .live_sidecar(block.block_id)
        .map(|(_, side)| side)
        .or_else(|| replica::read_sidecar(&located.meta))
    else {
        return write_response(
            stream,
            Status::ErrorInvalid,
            None,
            None,
            Some("block not found"),
        );
    };
    if block.generation_stamp != meta.generation {
        return write_response(
            stream,
            Status::ErrorInvalid,
            None,
            None,
            Some("generation stamp does not match"),
        );
    }
    let requested = block.num_bytes.unwrap_or(meta.len).min(meta.len);
    let options = op
        .block_checksum_options
        .unwrap_or(BlockChecksumOptionsProto {
            block_checksum_type: Some(BlockChecksumTypeProto::Md5crc as i32),
            stripe_length: None,
        });
    let checksum_type = options
        .block_checksum_type
        .unwrap_or(BlockChecksumTypeProto::Md5crc as i32);
    let digest = if checksum_type == BlockChecksumTypeProto::CompositeCrc as i32 {
        composite_crc(
            &located.data,
            meta.kind,
            requested,
            options.stripe_length.unwrap_or(0),
        )?
    } else {
        md5(&md5crc_bytes(&meta, requested, &located.data)?).to_vec()
    };
    let crc_per_block =
        u64::try_from(meta.crcs.len().checked_div(meta.kind.width()).unwrap_or(0)).unwrap_or(0);
    let response = OpBlockChecksumResponseProto {
        bytes_per_crc: meta.bpc,
        crc_per_block,
        block_checksum: digest,
        crc_type: Some(proto_type(meta.kind)),
        block_checksum_options: Some(options),
    };
    let msg = BlockOpResponseProto {
        status: Status::Success as i32,
        first_bad_link: None,
        checksum_response: Some(response),
        read_op_checksum_info: None,
        message: None,
        short_circuit_access_version: None,
    };
    write_delimited(stream, &msg.encode_to_vec())
}

/// Bytes Hadoop feeds to `MD5Hash.digest` for an `MD5CRC` block checksum.
fn md5crc_bytes(meta: &Sidecar, requested: u64, path: &Path) -> io::Result<Vec<u8>> {
    if meta.kind == ChecksumKind::Null || requested >= meta.len {
        return Ok(meta.crcs.clone());
    }
    let chunk = u64::from(meta.bpc.max(1));
    let width = u64::try_from(meta.kind.width()).unwrap_or(0);
    let full = requested / chunk;
    let partial = requested % chunk;
    let prefix = usize::try_from(full.saturating_mul(width)).unwrap_or(usize::MAX);
    let mut out = meta
        .crcs
        .get(..prefix.min(meta.crcs.len()))
        .unwrap_or(&[])
        .to_vec();
    if partial > 0 && meta.kind.width() > 0 {
        let start = full.saturating_mul(chunk);
        let mut file = File::open(path)?;
        file.seek(SeekFrom::Start(start))?;
        let mut buf = vec![0u8; usize::try_from(partial).unwrap_or(0)];
        file.read_exact(&mut buf)?;
        out.extend_from_slice(&meta.kind.of_chunk(&buf).to_be_bytes());
    }
    Ok(out)
}

const MIN_COMPOSITE_CRC_STRIPE: u64 = 512;

/// `COMPOSITE_CRC`: one big-endian CRC per stripe of the block bytes.
fn composite_crc(path: &Path, kind: ChecksumKind, len: u64, stripe: u64) -> io::Result<Vec<u8>> {
    if kind == ChecksumKind::Null || len == 0 {
        return Ok(Vec::new());
    }
    if stripe > 0 && stripe < MIN_COMPOSITE_CRC_STRIPE && stripe < len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "COMPOSITE_CRC stripe_length {stripe} is below safe minimum {MIN_COMPOSITE_CRC_STRIPE}"
            ),
        ));
    }
    let stripe = if stripe == 0 || stripe > len {
        len
    } else {
        stripe
    };
    let mut file = File::open(path)?;
    let mut out = Vec::new();
    let mut left = len;
    let mut buf = [0u8; 64 * 1024];
    while left > 0 {
        let this = left.min(stripe);
        let Some(mut running) = RunningCrc::new(kind) else {
            return Ok(Vec::new());
        };
        let mut stripe_left = this;
        while stripe_left > 0 {
            let want = usize::try_from(stripe_left.min(buf.len() as u64)).unwrap_or(buf.len());
            let n = file.read(&mut buf[..want])?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "block shorter than its sidecar",
                ));
            }
            running.update(&buf[..n]);
            stripe_left -= u64::try_from(n).unwrap_or(0);
        }
        out.extend_from_slice(&running.finish().to_be_bytes());
        left -= this;
    }
    Ok(out)
}

fn write_response(
    stream: &mut impl Write,
    status: Status,
    info: Option<ReadOpChecksumInfoProto>,
    first_bad_link: Option<&str>,
    message: Option<&str>,
) -> io::Result<()> {
    let msg = BlockOpResponseProto {
        status: status as i32,
        first_bad_link: first_bad_link.map(str::to_string),
        checksum_response: None,
        read_op_checksum_info: info,
        message: message.map(str::to_string),
        short_circuit_access_version: None,
    };
    let bytes = msg.encode_to_vec();
    write_delimited(stream, &bytes)
}

fn write_ack(stream: &mut impl Write, seqno: i64, replies: &[i32]) -> io::Result<()> {
    let mut buf = Vec::new();
    write_ack_into(stream, seqno, replies, &mut buf)
}

fn write_ack_into(
    stream: &mut impl Write,
    seqno: i64,
    replies: &[i32],
    buf: &mut Vec<u8>,
) -> io::Result<()> {
    let mut ack = PipelineAckProto::default();
    write_ack_reused(stream, seqno, replies, buf, &mut ack)
}

fn write_ack_reused(
    stream: &mut impl Write,
    seqno: i64,
    replies: &[i32],
    buf: &mut Vec<u8>,
    ack: &mut PipelineAckProto,
) -> io::Result<()> {
    ack.clear();
    ack.seqno = seqno;
    ack.reply.extend_from_slice(replies);
    ack.downstream_ack_time_nanos = Some(0);
    buf.clear();
    append_varint(buf, ack.encoded_len());
    ack.encode(buf)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    stream.write_all(buf)?;
    stream.flush()?;
    Ok(())
}

fn append_varint(buf: &mut Vec<u8>, mut len: usize) {
    loop {
        let mut byte = (len & 0x7f) as u8;
        len >>= 7;
        if len != 0 {
            byte |= 0x80;
        }
        buf.push(byte);
        if len == 0 {
            break;
        }
    }
}

fn read_response_status(stream: &mut impl Read) -> io::Result<i32> {
    let bytes = read_delimited(stream)?;
    let msg = BlockOpResponseProto::decode(bytes.as_slice())
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    Ok(msg.status)
}

fn read_ack(stream: &mut impl Read) -> io::Result<PipelineAckProto> {
    let bytes = read_delimited(stream)?;
    PipelineAckProto::decode(bytes.as_slice())
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))
}

fn read_ack_into(
    stream: &mut impl Read,
    buf: &mut Vec<u8>,
    ack: &mut PipelineAckProto,
) -> io::Result<()> {
    read_delimited_into(stream, buf)?;
    ack.clear();
    ack.merge(buf.as_slice())
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))
}

fn read_delimited(input: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    read_delimited_into(input, &mut buf)?;
    Ok(buf)
}

fn read_delimited_into(input: &mut impl Read, buf: &mut Vec<u8>) -> io::Result<()> {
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
            buf.resize(len, 0);
            input.read_exact(buf)?;
            return Ok(());
        }
        shift += 7;
    }
    Err(io::Error::new(io::ErrorKind::InvalidData, "varint"))
}

fn write_delimited(output: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    let mut len = bytes.len();
    let mut prefix = Vec::new();
    loop {
        let mut byte = (len & 0x7f) as u8;
        len >>= 7;
        if len != 0 {
            byte |= 0x80;
        }
        prefix.push(byte);
        if len == 0 {
            break;
        }
    }
    output.write_all(&prefix)?;
    output.write_all(bytes)?;
    output.flush()?;
    Ok(())
}

fn kind_of(value: i32) -> ChecksumKind {
    match ChecksumTypeProto::try_from(value) {
        Ok(ChecksumTypeProto::ChecksumCrc32) => ChecksumKind::Crc32,
        Ok(ChecksumTypeProto::ChecksumCrc32c) => ChecksumKind::Crc32c,
        _ => ChecksumKind::Null,
    }
}

fn proto_type(kind: ChecksumKind) -> i32 {
    match kind {
        ChecksumKind::Crc32 => ChecksumTypeProto::ChecksumCrc32 as i32,
        ChecksumKind::Crc32c => ChecksumTypeProto::ChecksumCrc32c as i32,
        ChecksumKind::Null => ChecksumTypeProto::ChecksumNull as i32,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferNode {
    pub ip: String,
    pub host: String,
    pub uuid: String,
    pub xfer_port: u32,
    pub info_port: u32,
    pub ipc_port: u32,
}

pub fn client_write_block(
    client_name: &str,
    pool_id: &str,
    block_id: u64,
    generation: u64,
    bytes_per_checksum: u32,
    nodes: &[TransferNode],
    data: &[u8],
) -> Result<(), HdfsError> {
    let num_bytes = u64::try_from(data.len())
        .map_err(|_| HdfsError::Protocol("write length does not fit u64".into()))?;
    client_write_block_reader(
        client_name,
        pool_id,
        block_id,
        generation,
        bytes_per_checksum,
        nodes,
        num_bytes,
        &mut io::Cursor::new(data),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn client_write_block_from_file(
    client_name: &str,
    pool_id: &str,
    block_id: u64,
    generation: u64,
    bytes_per_checksum: u32,
    nodes: &[TransferNode],
    path: &Path,
) -> Result<(), HdfsError> {
    let mut file = File::open(path).map_err(transfer_io)?;
    let num_bytes = file.metadata().map_err(transfer_io)?.len();
    client_write_block_reader(
        client_name,
        pool_id,
        block_id,
        generation,
        bytes_per_checksum,
        nodes,
        num_bytes,
        &mut file,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn client_write_block_reader(
    client_name: &str,
    pool_id: &str,
    block_id: u64,
    generation: u64,
    bytes_per_checksum: u32,
    nodes: &[TransferNode],
    num_bytes: u64,
    source: &mut impl Read,
) -> Result<(), HdfsError> {
    if nodes.is_empty() {
        return Err(HdfsError::InvalidArgument("block has no datanode".into()));
    }
    if bytes_per_checksum == 0 {
        return Err(HdfsError::InvalidArgument(
            "bytes per checksum must be non-zero".into(),
        ));
    }
    let op = write_request(
        client_name,
        pool_id,
        block_id,
        generation,
        num_bytes,
        bytes_per_checksum,
        nodes,
    );
    let mut stream = connect_transfer(&nodes[0])?;
    write_op_header(&mut stream, OP_WRITE_BLOCK, &op.encode_to_vec()).map_err(transfer_io)?;
    let status = read_response_status(&mut stream).map_err(transfer_io)?;
    if status != Status::Success as i32 {
        return Err(HdfsError::Protocol(format!(
            "write block {block_id} status {status}"
        )));
    }
    let packet_data = if stream.is_encrypted() {
        PQE_PACKET_DATA
    } else {
        DEFAULT_PACKET_DATA
    };
    let mut acks = stream.try_clone().map_err(transfer_io)?;
    let expected_replies = nodes.len();
    let packet_u64 = u64::try_from(packet_data).unwrap_or(u64::MAX);
    let data_packets = num_bytes.div_ceil(packet_u64);
    let total_packets = data_packets.saturating_add(1);
    let mut buf = vec![0u8; packet_data];
    if total_packets <= 2 {
        let mut writer = PacketWriter::with_packet_size(
            &mut stream,
            ChecksumKind::Crc32c,
            bytes_per_checksum,
            packet_data,
        )
        .map_err(transfer_io)?;
        let mut expected_seqno = 0i64;
        let mut remaining = num_bytes;
        while remaining > 0 {
            let want = usize::try_from(remaining.min(packet_u64)).unwrap_or(packet_data);
            source.read_exact(&mut buf[..want]).map_err(transfer_io)?;
            writer.write_slice(&buf[..want]).map_err(transfer_io)?;
            expect_packet_ack(&mut acks, block_id, expected_seqno, expected_replies)?;
            expected_seqno += 1;
            remaining -= want as u64;
        }
        writer.finish(false).map_err(transfer_io)?;
        return expect_packet_ack(&mut acks, block_id, expected_seqno, expected_replies);
    }
    const MAX_IN_FLIGHT: usize = 16;
    let cancel_stream = stream.try_clone().map_err(transfer_io)?;
    thread::scope(|scope| {
        let (ack_tx, ack_rx) = mpsc::channel::<Result<(), HdfsError>>();
        scope.spawn(move || {
            for seqno in 0..total_packets {
                let res = expect_packet_ack(&mut acks, block_id, seqno as i64, expected_replies);
                let failed = res.is_err();
                if ack_tx.send(res).is_err() || failed {
                    break;
                }
            }
        });
        let res = if stream.is_encrypted() {
            let (pkt_tx, pkt_rx) = mpsc::sync_channel::<Vec<u8>>(PQE_PIPELINE_DEPTH);
            let (free_tx, free_rx) = mpsc::sync_channel::<Vec<u8>>(PQE_PIPELINE_DEPTH);
            let send_stream = &mut stream;
            let sender_handle = scope.spawn(move || -> Result<(), HdfsError> {
                let mut in_flight = 0usize;
                let send_res = (|| -> Result<(), HdfsError> {
                    for wire in &pkt_rx {
                        while in_flight >= MAX_IN_FLIGHT {
                            match ack_rx.recv() {
                                Ok(Ok(())) => in_flight -= 1,
                                Ok(Err(err)) => return Err(err),
                                Err(_) => {
                                    return Err(HdfsError::Protocol(format!(
                                        "write block {block_id} ack reader closed"
                                    )));
                                }
                            }
                        }
                        while let Ok(res) = ack_rx.try_recv() {
                            res?;
                            in_flight -= 1;
                        }
                        if let Err(err) = send_stream.write_all(&wire) {
                            while let Ok(res) = ack_rx.try_recv() {
                                res?;
                            }
                            return Err(transfer_io(err));
                        }
                        let _ = free_tx.try_send(wire);
                        in_flight += 1;
                    }
                    if let Err(err) = send_stream.flush() {
                        while let Ok(res) = ack_rx.try_recv() {
                            res?;
                        }
                        return Err(transfer_io(err));
                    }
                    while in_flight > 0 {
                        match ack_rx.recv() {
                            Ok(Ok(())) => in_flight -= 1,
                            Ok(Err(err)) => return Err(err),
                            Err(_) => {
                                return Err(HdfsError::Protocol(format!(
                                    "write block {block_id} ack reader closed"
                                )));
                            }
                        }
                    }
                    Ok(())
                })();
                if send_res.is_err() {
                    let _ = send_stream.shutdown(std::net::Shutdown::Both);
                }
                drop(pkt_rx);
                drop(free_tx);
                send_res
            });

            let prep_res = (|| -> Result<(), HdfsError> {
                let mut header_buf = Vec::with_capacity(64);
                let mut allocated = 0usize;
                let mut seqno = 0i64;
                let mut offset = 0u64;
                let mut remaining = num_bytes;
                while remaining > 0 {
                    let want = usize::try_from(remaining.min(packet_u64)).unwrap_or(packet_data);
                    source.read_exact(&mut buf[..want]).map_err(transfer_io)?;
                    let mut wire = match free_rx.try_recv() {
                        Ok(w) => w,
                        Err(_) if allocated < PQE_PIPELINE_DEPTH => {
                            allocated += 1;
                            Vec::with_capacity(want + 4096)
                        }
                        Err(_) => match free_rx.recv() {
                            Ok(w) => w,
                            Err(_) => return Ok(()),
                        },
                    };
                    encode_data_packet_into(
                        &mut wire,
                        &mut header_buf,
                        ChecksumKind::Crc32c,
                        bytes_per_checksum,
                        offset,
                        seqno,
                        false,
                        &buf[..want],
                    )
                    .map_err(transfer_io)?;
                    if pkt_tx.send(wire).is_err() {
                        return Ok(());
                    }
                    seqno = seqno.saturating_add(1);
                    offset = offset.saturating_add(want as u64);
                    remaining -= want as u64;
                }
                let mut last_wire = free_rx
                    .try_recv()
                    .unwrap_or_else(|_| Vec::with_capacity(64));
                encode_data_packet_into(
                    &mut last_wire,
                    &mut header_buf,
                    ChecksumKind::Crc32c,
                    bytes_per_checksum,
                    offset,
                    seqno,
                    true,
                    &[],
                )
                .map_err(transfer_io)?;
                let _ = pkt_tx.send(last_wire);
                Ok(())
            })();
            drop(pkt_tx);
            let send_res = sender_handle
                .join()
                .map_err(|_| HdfsError::Protocol("write block sender thread panicked".into()))?;
            send_res?;
            prep_res
        } else {
            (|| -> Result<(), HdfsError> {
                let mut writer = PacketWriter::with_packet_size(
                    &mut stream,
                    ChecksumKind::Crc32c,
                    bytes_per_checksum,
                    packet_data,
                )
                .map_err(transfer_io)?;
                let mut in_flight = 0usize;
                let mut remaining = num_bytes;
                while remaining > 0 {
                    while in_flight >= MAX_IN_FLIGHT {
                        match ack_rx.recv() {
                            Ok(Ok(())) => in_flight -= 1,
                            Ok(Err(err)) => return Err(err),
                            Err(_) => {
                                return Err(HdfsError::Protocol(format!(
                                    "write block {block_id} ack reader closed"
                                )));
                            }
                        }
                    }
                    while let Ok(res) = ack_rx.try_recv() {
                        res?;
                        in_flight -= 1;
                    }
                    let want = usize::try_from(remaining.min(packet_u64)).unwrap_or(packet_data);
                    source.read_exact(&mut buf[..want]).map_err(transfer_io)?;
                    if let Err(err) = writer.write_slice(&buf[..want]) {
                        while let Ok(res) = ack_rx.try_recv() {
                            res?;
                        }
                        return Err(transfer_io(err));
                    }
                    in_flight += 1;
                    remaining -= want as u64;
                }
                if let Err(err) = writer.finish(false) {
                    while let Ok(res) = ack_rx.try_recv() {
                        res?;
                    }
                    return Err(transfer_io(err));
                }
                in_flight += 1;
                while in_flight > 0 {
                    match ack_rx.recv() {
                        Ok(Ok(())) => in_flight -= 1,
                        Ok(Err(err)) => return Err(err),
                        Err(_) => {
                            return Err(HdfsError::Protocol(format!(
                                "write block {block_id} ack reader closed"
                            )));
                        }
                    }
                }
                Ok(())
            })()
        };
        if res.is_err() {
            let _ = cancel_stream.shutdown(std::net::Shutdown::Both);
        }
        res
    })
}

/// Append `data` to a replica that already holds `existing` bytes.
#[allow(clippy::too_many_arguments)]
pub fn client_append_block(
    client_name: &str,
    pool_id: &str,
    block_id: u64,
    generation: u64,
    bytes_per_checksum: u32,
    nodes: &[TransferNode],
    existing: u64,
    data: &[u8],
) -> Result<(), HdfsError> {
    if nodes.is_empty() {
        return Err(HdfsError::InvalidArgument("block has no datanode".into()));
    }
    if bytes_per_checksum == 0 {
        return Err(HdfsError::InvalidArgument(
            "bytes per checksum must be non-zero".into(),
        ));
    }
    let extra = u64::try_from(data.len())
        .map_err(|_| HdfsError::Protocol("write length does not fit u64".into()))?;
    let num_bytes = existing
        .checked_add(extra)
        .ok_or_else(|| HdfsError::Protocol("append length overflow".into()))?;
    let mut op = write_request(
        client_name,
        pool_id,
        block_id,
        generation,
        num_bytes,
        bytes_per_checksum,
        nodes,
    );
    op.stage = STAGE_APPEND;
    op.min_bytes_rcvd = existing;
    op.max_bytes_rcvd = num_bytes;
    let mut stream = connect_transfer(&nodes[0])?;
    stream
        .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
        .map_err(transfer_io)?;
    stream.write_all(&[OP_WRITE_BLOCK]).map_err(transfer_io)?;
    write_delimited(&mut stream, &op.encode_to_vec()).map_err(transfer_io)?;
    let status = read_response_status(&mut stream).map_err(transfer_io)?;
    if status != Status::Success as i32 {
        return Err(HdfsError::Protocol(format!(
            "append block {block_id} status {status}"
        )));
    }
    let mut acks = stream.try_clone().map_err(transfer_io)?;
    let mut writer = PacketWriter::new(&mut stream, ChecksumKind::Crc32c, bytes_per_checksum)
        .map_err(transfer_io)?;
    writer.set_offset(existing);
    let mut offset = 0usize;
    let bpc = u64::from(bytes_per_checksum.max(1));
    let rem = existing % bpc;
    if rem != 0 && !data.is_empty() {
        let first_len = usize::try_from(bpc - rem)
            .unwrap_or(data.len())
            .min(data.len());
        writer
            .write_from(&mut io::Cursor::new(&data[..first_len]))
            .map_err(transfer_io)?;
        expect_success(&mut acks, block_id)?;
        offset = first_len;
    }
    while offset < data.len() {
        let end = offset.saturating_add(DEFAULT_PACKET_DATA).min(data.len());
        writer
            .write_from(&mut io::Cursor::new(&data[offset..end]))
            .map_err(transfer_io)?;
        expect_success(&mut acks, block_id)?;
        offset = end;
    }
    writer.finish(false).map_err(transfer_io)?;
    expect_success(&mut acks, block_id)
}

/// Read up to `buf.len()` bytes from `reader`, looping on short reads until full or EOF.
fn read_full_chunk(reader: &mut (impl Read + ?Sized), buf: &mut [u8]) -> io::Result<usize> {
    let mut total = 0usize;
    while total < buf.len() {
        match reader.read(&mut buf[total..]) {
            Ok(0) => break,
            Ok(n) => total += n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(total)
}

/// Stream up to `max_bytes` from `initial` followed by `reader` into a new block
/// (when `stage == STAGE_CREATE`) or an existing block at `existing` (when
/// `stage == STAGE_APPEND`), using pipelined packet ACKs when more than one
/// packet is sent. Returns the number of bytes written to this block.
#[allow(clippy::too_many_arguments)]
pub fn client_stream_block(
    client_name: &str,
    pool_id: &str,
    block_id: u64,
    generation: u64,
    bytes_per_checksum: u32,
    nodes: &[TransferNode],
    stage: i32,
    existing: u64,
    max_bytes: u64,
    initial: &[u8],
    reader: &mut dyn Read,
) -> Result<u64, HdfsError> {
    if nodes.is_empty() {
        return Err(HdfsError::InvalidArgument("block has no datanode".into()));
    }
    if bytes_per_checksum == 0 {
        return Err(HdfsError::InvalidArgument(
            "bytes per checksum must be non-zero".into(),
        ));
    }
    let mut op = write_request(
        client_name,
        pool_id,
        block_id,
        generation,
        existing,
        bytes_per_checksum,
        nodes,
    );
    op.stage = stage;
    op.min_bytes_rcvd = existing;
    op.max_bytes_rcvd = existing;

    let mut stream = connect_transfer(&nodes[0])?;
    stream
        .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
        .map_err(transfer_io)?;
    stream.write_all(&[OP_WRITE_BLOCK]).map_err(transfer_io)?;
    write_delimited(&mut stream, &op.encode_to_vec()).map_err(transfer_io)?;
    let status = read_response_status(&mut stream).map_err(transfer_io)?;
    if status != Status::Success as i32 {
        return Err(HdfsError::Protocol(format!(
            "write block {block_id} status {status}"
        )));
    }

    let mut acks = stream.try_clone().map_err(transfer_io)?;
    let mut writer = PacketWriter::new(&mut stream, ChecksumKind::Crc32c, bytes_per_checksum)
        .map_err(transfer_io)?;
    if existing > 0 {
        writer.set_offset(existing);
    }

    let bpc = u64::from(bytes_per_checksum.max(1));
    let mut remaining = max_bytes;
    let mut written = 0u64;
    let mut init_pos = 0usize;

    // Helper closure to pull up to `want` bytes from `initial` then `reader`.
    let pull = |want: usize,
                init_pos: &mut usize,
                reader: &mut dyn Read,
                out: &mut [u8]|
     -> io::Result<usize> {
        let mut got = 0usize;
        if *init_pos < initial.len() && got < want {
            let take = (initial.len() - *init_pos).min(want - got);
            out[..take].copy_from_slice(&initial[*init_pos..*init_pos + take]);
            *init_pos += take;
            got += take;
        }
        if got < want {
            let n = read_full_chunk(reader, &mut out[got..want])?;
            got += n;
        }
        Ok(got)
    };

    let mut buf = vec![0u8; DEFAULT_PACKET_DATA];

    // If appending mid-chunk, align the first packet to the next checksum boundary
    // so all subsequent packets are chunk-aligned (works with both Rust & Java DNs).
    let rem = existing % bpc;
    if rem != 0 && remaining > 0 {
        let first_cap = usize::try_from((bpc - rem).min(remaining))
            .unwrap_or(DEFAULT_PACKET_DATA)
            .min(DEFAULT_PACKET_DATA);
        let n = pull(first_cap, &mut init_pos, reader, &mut buf).map_err(transfer_io)?;
        if n > 0 {
            writer
                .write_from(&mut io::Cursor::new(&buf[..n]))
                .map_err(transfer_io)?;
            expect_success(&mut acks, block_id)?;
            written += n as u64;
            remaining -= n as u64;
            if n < first_cap {
                writer.finish(false).map_err(transfer_io)?;
                expect_success(&mut acks, block_id)?;
                return Ok(written);
            }
        } else {
            writer.finish(false).map_err(transfer_io)?;
            expect_success(&mut acks, block_id)?;
            return Ok(written);
        }
    }

    // Read the first full packet. If it's the only packet (EOF or block full),
    // send synchronously with zero thread-spawn overhead (fast path for small files).
    if remaining == 0 {
        writer.finish(false).map_err(transfer_io)?;
        expect_success(&mut acks, block_id)?;
        return Ok(written);
    }
    let first_want = usize::try_from(remaining)
        .unwrap_or(DEFAULT_PACKET_DATA)
        .min(DEFAULT_PACKET_DATA);
    let first_n = pull(first_want, &mut init_pos, reader, &mut buf).map_err(transfer_io)?;
    if first_n == 0 {
        writer.finish(false).map_err(transfer_io)?;
        expect_success(&mut acks, block_id)?;
        return Ok(written);
    }
    if first_n < first_want || (first_n as u64) == remaining {
        writer
            .write_from(&mut io::Cursor::new(&buf[..first_n]))
            .map_err(transfer_io)?;
        expect_success(&mut acks, block_id)?;
        written += first_n as u64;
        writer.finish(false).map_err(transfer_io)?;
        expect_success(&mut acks, block_id)?;
        return Ok(written);
    }

    // Multi-packet stream: pipeline up to 16 in-flight packets (1 MiB) using a
    // scoped ACK-reader thread so HTTP receive overlaps with pipeline replication.
    const MAX_IN_FLIGHT: usize = 16;
    let shutdown_handle = acks.try_clone().map_err(transfer_io)?;
    let (tx, rx) = std::sync::mpsc::sync_channel::<()>(MAX_IN_FLIGHT);
    std::thread::scope(|scope| -> Result<u64, HdfsError> {
        let ack_handle = scope.spawn(move || -> Result<(), HdfsError> {
            while rx.recv().is_ok() {
                expect_success(&mut acks, block_id)?;
            }
            Ok(())
        });

        let send_result: Result<u64, HdfsError> = (|| {
            // Send the already-read first packet.
            tx.send(())
                .map_err(|_| HdfsError::Protocol("pipeline ack reader stopped".into()))?;
            writer
                .write_from(&mut io::Cursor::new(&buf[..first_n]))
                .map_err(transfer_io)?;
            written += first_n as u64;
            remaining -= first_n as u64;

            while remaining > 0 {
                let want = usize::try_from(remaining)
                    .unwrap_or(DEFAULT_PACKET_DATA)
                    .min(DEFAULT_PACKET_DATA);
                let n = pull(want, &mut init_pos, reader, &mut buf).map_err(transfer_io)?;
                if n == 0 {
                    break;
                }
                tx.send(())
                    .map_err(|_| HdfsError::Protocol("pipeline ack reader stopped".into()))?;
                writer
                    .write_from(&mut io::Cursor::new(&buf[..n]))
                    .map_err(transfer_io)?;
                written += n as u64;
                remaining -= n as u64;
                if n < want {
                    break;
                }
            }
            tx.send(())
                .map_err(|_| HdfsError::Protocol("pipeline ack reader stopped".into()))?;
            writer.finish(false).map_err(transfer_io)?;
            Ok(written)
        })();

        drop(tx);
        if send_result.is_err() {
            // Unblock ack_handle immediately instead of waiting for read_timeout.
            let _ = shutdown_handle.shutdown(std::net::Shutdown::Both);
        }
        let ack_result = ack_handle
            .join()
            .unwrap_or_else(|_| Err(HdfsError::Protocol("pipeline ack thread panicked".into())));
        let sent = send_result?;
        ack_result?;
        Ok(sent)
    })
}

/// Stream a local finalized replica directly to `out` with bounded 64 KiB RAM
/// and full CRC verification against the stored `.meta` checksums.
/// Returns `Ok(None)` if the replica is not finalized locally with matching
/// pool/generation, so callers can fall back to `client_read_block_to_writer`.
#[allow(clippy::too_many_arguments)]
pub fn stream_local_block(
    replicas: &ReplicaSet,
    pool_id: &str,
    block_id: u64,
    generation: u64,
    offset: u64,
    length: u64,
    out: &mut impl Write,
) -> Result<Option<u64>, HdfsError> {
    if length == 0 {
        return Ok(Some(0));
    }
    let Some(located) = replicas.locate(block_id) else {
        return Ok(None);
    };
    let Some(meta) = replica::read_sidecar(&located.meta) else {
        return Ok(None);
    };
    let native = located.meta.extension().and_then(|ext| ext.to_str()) != Some("meta");
    if native && (located.block_pool_id.is_empty() || located.block_pool_id != pool_id) {
        return Ok(None);
    }
    if meta.generation != generation {
        return Ok(None);
    }
    let mut file = match replica::open_read_nofollow(&located.data) {
        Ok(f) => f,
        Err(_) => return Ok(None),
    };
    let file_len = file.metadata().map(|m| m.len()).unwrap_or(0);
    let end = offset.saturating_add(length);
    if offset > file_len || end > file_len {
        return Ok(None);
    }
    let bpc = u64::from(meta.bpc.max(1));
    let chunk_offset = offset - (offset % bpc);
    let mut lead = usize::try_from(offset - chunk_offset).unwrap_or(0);
    let aligned_end = end.div_ceil(bpc).saturating_mul(bpc).min(file_len);
    let mut aligned_rem = aligned_end.saturating_sub(chunk_offset);
    let mut to_emit = length;
    let mut crc_idx = usize::try_from((chunk_offset / bpc).saturating_mul(4)).unwrap_or(usize::MAX);
    if meta.kind != ChecksumKind::Null {
        let chunks = aligned_rem.div_ceil(bpc);
        let need = usize::try_from(chunks.saturating_mul(4)).unwrap_or(usize::MAX);
        if meta.crcs.len() < crc_idx.saturating_add(need) {
            return Ok(None);
        }
    }
    file.seek(SeekFrom::Start(chunk_offset))
        .map_err(transfer_io)?;
    // Buffer is a multiple of bpc (64 KiB for default 512 B chunks).
    let bpc_usize = usize::try_from(bpc).unwrap_or(512).max(1);
    let buf_cap = (64 * 1024 / bpc_usize).max(1) * bpc_usize;
    let mut buf = vec![0u8; buf_cap];
    let mut emitted = 0u64;
    while aligned_rem > 0 && to_emit > 0 {
        let want = usize::try_from(aligned_rem).unwrap_or(buf_cap).min(buf_cap);
        let n = read_full_chunk(&mut file, &mut buf[..want]).map_err(transfer_io)?;
        if n == 0 {
            return Err(HdfsError::Protocol(format!(
                "unexpected EOF reading local block {block_id}"
            )));
        }
        if meta.kind != ChecksumKind::Null {
            let mut pos = 0usize;
            while pos < n {
                let cend = (pos + bpc_usize).min(n);
                let expected = meta.crcs.get(crc_idx..crc_idx + 4);
                let actual = meta.kind.of_chunk(&buf[pos..cend]).to_be_bytes();
                if expected != Some(actual.as_slice()) {
                    replicas.note_bad_block(pool_id, block_id, generation, file_len);
                    return Err(HdfsError::Protocol(format!(
                        "checksum mismatch on local block {block_id}"
                    )));
                }
                crc_idx += 4;
                pos = cend;
            }
        }
        let slice_start = lead.min(n);
        let avail = n - slice_start;
        let emit_now = usize::try_from(to_emit).unwrap_or(avail).min(avail);
        if emit_now > 0 {
            out.write_all(&buf[slice_start..slice_start + emit_now])
                .map_err(transfer_io)?;
            emitted += emit_now as u64;
            to_emit -= emit_now as u64;
        }
        lead = 0;
        aligned_rem = aligned_rem.saturating_sub(n as u64);
    }
    Ok(Some(emitted))
}

/// Stream a remote block read directly into `out` with O(64 KiB) RAM (zero full-block buffering).
#[allow(clippy::too_many_arguments)]
pub fn client_read_block_to_writer(
    client_name: &str,
    pool_id: &str,
    block_id: u64,
    generation: u64,
    nodes: &[TransferNode],
    offset: u64,
    length: u64,
    out: &mut impl Write,
) -> Result<u64, HdfsError> {
    if nodes.is_empty() {
        return Err(HdfsError::InvalidArgument("block has no datanode".into()));
    }
    if length == 0 {
        return Ok(0);
    }
    let _guard = PeerReadGuard::enter();
    let op = read_block_op(client_name, pool_id, block_id, generation, length);
    let op = OpReadBlockProto {
        offset,
        len: length,
        ..op
    };
    let mut stream = connect_transfer(&nodes[0])?;
    write_op_header(&mut stream, OP_READ_BLOCK, &op.encode_to_vec()).map_err(transfer_io)?;
    let bytes = read_delimited(&mut stream).map_err(transfer_io)?;
    let resp = BlockOpResponseProto::decode(bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if resp.status != Status::Success as i32 {
        return Err(HdfsError::Protocol(format!(
            "read block {block_id} status {}",
            resp.status
        )));
    }
    let info = resp.read_op_checksum_info.ok_or_else(|| {
        HdfsError::Protocol(format!("read block {block_id} omitted checksum info"))
    })?;
    let kind = kind_of(info.checksum.r#type);
    let bpc = info.checksum.bytes_per_checksum.max(1);
    let mut skip = usize::try_from(offset.saturating_sub(info.chunk_offset))
        .map_err(|_| HdfsError::Protocol("read offset does not fit this platform".into()))?;
    let mut remaining = length;
    let mut emitted = 0u64;
    if stream.is_encrypted() && length > PQE_PACKET_DATA as u64 {
        let cancel = stream.try_clone().map_err(transfer_io)?;
        let mut reader = PacketReader::new(&mut stream, kind, bpc).map_err(transfer_io)?;
        return thread::scope(|scope| {
            let (pkt_tx, pkt_rx) = mpsc::sync_channel::<io::Result<Packet>>(PQE_PIPELINE_DEPTH);
            let (free_tx, free_rx) = mpsc::sync_channel::<Vec<u8>>(PQE_PIPELINE_DEPTH);
            scope.spawn(move || loop {
                if let Ok(buf) = free_rx.try_recv() {
                    reader.recycle_wire(buf);
                }
                match reader.read_unverified() {
                    Ok(Some(packet)) => {
                        let last = packet.last_in_block;
                        if pkt_tx.send(Ok(packet)).is_err() || last {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(err) => {
                        let _ = pkt_tx.send(Err(err));
                        break;
                    }
                }
            });
            let res = (|| -> Result<u64, HdfsError> {
                for item in &pkt_rx {
                    let packet = item.map_err(transfer_io)?;
                    verify_packet_checksums(kind, bpc, &packet).map_err(transfer_io)?;
                    if packet.seqno != -1 && remaining > 0 {
                        let data = packet.data();
                        if skip >= data.len() {
                            skip -= data.len();
                        } else {
                            let slice = &data[skip..];
                            skip = 0;
                            let take = usize::try_from(remaining)
                                .unwrap_or(slice.len())
                                .min(slice.len());
                            if take > 0 {
                                out.write_all(&slice[..take]).map_err(transfer_io)?;
                                emitted += take as u64;
                                remaining -= take as u64;
                            }
                        }
                    }
                    let last = packet.last_in_block;
                    let _ = free_tx.try_send(packet.wire);
                    if last {
                        break;
                    }
                }
                Ok(emitted)
            })();
            if res.is_err() {
                let _ = cancel.shutdown(std::net::Shutdown::Both);
            }
            drop(pkt_rx);
            drop(free_tx);
            res
        });
    }
    let mut reader = PacketReader::new(&mut stream, kind, bpc).map_err(transfer_io)?;
    while let Some(packet) = reader.read_packet().map_err(transfer_io)? {
        if packet.seqno != -1 && remaining > 0 {
            let data = packet.data();
            if skip >= data.len() {
                skip -= data.len();
            } else {
                let slice = &data[skip..];
                skip = 0;
                let take = usize::try_from(remaining)
                    .unwrap_or(slice.len())
                    .min(slice.len());
                if take > 0 {
                    out.write_all(&slice[..take]).map_err(transfer_io)?;
                    emitted += take as u64;
                    remaining -= take as u64;
                }
            }
        }
        let last = packet.last_in_block;
        reader.recycle(packet);
        if last {
            break;
        }
    }
    Ok(emitted)
}

/// Ask `source` to stream one replica with `COPY_BLOCK`.
pub fn client_copy_block(
    pool_id: &str,
    block_id: u64,
    generation: u64,
    source: &TransferNode,
) -> Result<Vec<u8>, HdfsError> {
    let mut stream = connect_transfer(source)?;
    stream
        .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
        .map_err(transfer_io)?;
    stream.write_all(&[OP_COPY_BLOCK]).map_err(transfer_io)?;
    let op = OpCopyBlockProto {
        header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
            block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                pool_id: pool_id.to_string(),
                block_id,
                generation_stamp: generation,
                num_bytes: None,
            },
            token: attached_token(),
            trace_info: None,
        },
    };
    write_delimited(&mut stream, &op.encode_to_vec()).map_err(transfer_io)?;
    let bytes = read_delimited(&mut stream).map_err(transfer_io)?;
    let resp = BlockOpResponseProto::decode(bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if resp.status != Status::Success as i32 {
        return Err(HdfsError::Protocol(format!(
            "copy block {block_id} status {}",
            resp.status
        )));
    }
    let info = resp.read_op_checksum_info.ok_or_else(|| {
        HdfsError::Protocol(format!("copy block {block_id} omitted checksum info"))
    })?;
    let kind = kind_of(info.checksum.r#type);
    let bpc = info.checksum.bytes_per_checksum.max(1);
    let mut reader = PacketReader::new(&mut stream, kind, bpc).map_err(transfer_io)?;
    let mut data = Vec::new();
    while let Some(packet) = reader.read_packet().map_err(transfer_io)? {
        data.extend_from_slice(packet.data());
        let last = packet.last_in_block;
        reader.recycle(packet);
        if last {
            break;
        }
    }
    let mut trailer = [0u8; 1];
    let _ = stream.read_exact(&mut trailer);
    Ok(data)
}

/// Ask `target` to pull `block_id` from `source` with `REPLACE_BLOCK`.
pub fn client_replace_block(
    pool_id: &str,
    block_id: u64,
    generation: u64,
    source: &TransferNode,
    target: &TransferNode,
    del_hint: &str,
) -> Result<(), HdfsError> {
    let mut stream = connect_transfer(target)?;
    stream
        .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
        .map_err(transfer_io)?;
    stream.write_all(&[OP_REPLACE_BLOCK]).map_err(transfer_io)?;
    let op = OpReplaceBlockProto {
        header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
            block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                pool_id: pool_id.to_string(),
                block_id,
                generation_stamp: generation,
                num_bytes: None,
            },
            token: attached_token(),
            trace_info: None,
        },
        del_hint: del_hint.to_string(),
        source: transfer_info(source),
        storage_type: None,
        storage_id: None,
    };
    write_delimited(&mut stream, &op.encode_to_vec()).map_err(transfer_io)?;
    let status = read_response_status(&mut stream).map_err(transfer_io)?;
    if status != Status::Success as i32 {
        return Err(HdfsError::Protocol(format!(
            "replace block {block_id} status {status}"
        )));
    }
    Ok(())
}

/// Ask `source` to copy its replica of `block_id` to `targets`.
pub fn client_transfer_block(
    client_name: &str,
    pool_id: &str,
    block_id: u64,
    generation: u64,
    source: &TransferNode,
    targets: &[TransferNode],
) -> Result<(), HdfsError> {
    let mut stream = connect_transfer(source)?;
    stream
        .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
        .map_err(transfer_io)?;
    stream
        .write_all(&[OP_TRANSFER_BLOCK])
        .map_err(transfer_io)?;
    let op = OpTransferBlockProto {
        header: hdfs_proto::vendor::hadoop::hdfs::ClientOperationHeaderProto {
            base_header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
                block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                    pool_id: pool_id.to_string(),
                    block_id,
                    generation_stamp: generation,
                    num_bytes: None,
                },
                token: attached_token(),
                trace_info: None,
            },
            client_name: client_name.to_string(),
        },
        targets: targets.iter().map(transfer_info).collect(),
        target_storage_types: Vec::new(),
        target_storage_ids: Vec::new(),
    };
    write_delimited(&mut stream, &op.encode_to_vec()).map_err(transfer_io)?;
    let status = read_response_status(&mut stream).map_err(transfer_io)?;
    if status != Status::Success as i32 {
        return Err(HdfsError::Protocol(format!(
            "transfer block {block_id} status {status}"
        )));
    }
    Ok(())
}

const HEARTBEAT_SEQNO: i64 = -1;

fn expect_packet_ack(
    stream: &mut impl Read,
    block_id: u64,
    expected_seqno: i64,
    expected_replies: usize,
) -> Result<(), HdfsError> {
    loop {
        let ack = read_ack(stream).map_err(transfer_io)?;
        if ack.reply.is_empty()
            || ack
                .reply
                .iter()
                .any(|status| *status != Status::Success as i32)
        {
            return Err(HdfsError::Protocol(format!(
                "write block {block_id} ack {:?}",
                ack.reply
            )));
        }
        if ack.seqno == HEARTBEAT_SEQNO {
            continue;
        }
        if ack.seqno != expected_seqno {
            return Err(HdfsError::Protocol(format!(
                "write block {block_id} expected ack seqno {expected_seqno}, got {}",
                ack.seqno
            )));
        }
        if ack.reply.len() < expected_replies {
            return Err(HdfsError::Protocol(format!(
                "write block {block_id} short ack reply: expected {expected_replies}, got {}",
                ack.reply.len()
            )));
        }
        return Ok(());
    }
}

fn expect_success(stream: &mut impl Read, block_id: u64) -> Result<(), HdfsError> {
    let ack = read_ack(stream).map_err(transfer_io)?;
    if ack.reply.is_empty()
        || ack
            .reply
            .iter()
            .any(|status| *status != Status::Success as i32)
    {
        return Err(HdfsError::Protocol(format!(
            "write block {block_id} ack {:?}",
            ack.reply
        )));
    }
    Ok(())
}

/// Compare `local` with one peer in [`COMPARE_CHUNK`] windows.
///
/// One packet is held at a time and dropped before the next packet is read.
/// The block is not assembled.
pub fn remote_matches_reader(
    local: &mut impl Read,
    pool_id: &str,
    block_id: u64,
    generation: u64,
    length: u64,
    peer: &TransferNode,
) -> Result<bool, HdfsError> {
    let _guard = PeerReadGuard::enter();
    let mut stream = connect_transfer(peer)?;
    stream
        .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
        .map_err(transfer_io)?;
    stream.write_all(&[OP_READ_BLOCK]).map_err(transfer_io)?;
    let op = read_block_op("hdfs-rs", pool_id, block_id, generation, length);
    write_delimited(&mut stream, &op.encode_to_vec()).map_err(transfer_io)?;
    let bytes = read_delimited(&mut stream).map_err(transfer_io)?;
    let resp = BlockOpResponseProto::decode(bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if resp.status != Status::Success as i32 {
        return Err(HdfsError::Protocol(format!(
            "read block {block_id} status {}",
            resp.status
        )));
    }
    let info = resp.read_op_checksum_info.ok_or_else(|| {
        HdfsError::Protocol(format!("read block {block_id} omitted checksum info"))
    })?;
    let kind = kind_of(info.checksum.r#type);
    let bpc = info.checksum.bytes_per_checksum.max(1);
    let packets = PacketReader::new(&mut stream, kind, bpc).map_err(transfer_io)?;
    let mut remote = PacketStream {
        packets,
        current: Vec::new(),
        at: 0,
        done: false,
    };
    readers_match(local, &mut remote, length).map_err(transfer_io)
}

/// Byte-for-byte compare using two fixed [`COMPARE_CHUNK`] windows.
pub fn readers_match(left: &mut impl Read, right: &mut impl Read, len: u64) -> io::Result<bool> {
    let mut local_buf = [0u8; COMPARE_CHUNK];
    let mut remote_buf = [0u8; COMPARE_CHUNK];
    let mut compared = 0u64;
    while compared < len {
        let want =
            usize::try_from((len - compared).min(COMPARE_CHUNK as u64)).unwrap_or(COMPARE_CHUNK);
        left.read_exact(&mut local_buf[..want])?;
        right.read_exact(&mut remote_buf[..want])?;
        if local_buf[..want] != remote_buf[..want] {
            return Ok(false);
        }
        compared = compared.saturating_add(want as u64);
    }
    Ok(true)
}

struct PeerReadGuard;

impl PeerReadGuard {
    fn enter() -> Self {
        PEER_CONTENT_READS.fetch_add(1, Ordering::Relaxed);
        let now = PEER_READ_IN_FLIGHT
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        PEER_READ_MAX_IN_FLIGHT.fetch_max(now, Ordering::Relaxed);
        Self
    }
}

impl Drop for PeerReadGuard {
    fn drop(&mut self) {
        PEER_READ_IN_FLIGHT.fetch_sub(1, Ordering::Relaxed);
    }
}

struct PacketStream<R> {
    packets: PacketReader<R>,
    current: Vec<u8>,
    at: usize,
    done: bool,
}

impl<R: Read> Read for PacketStream<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        while self.at >= self.current.len() {
            if self.done {
                return Ok(0);
            }
            match self.packets.read_packet()? {
                Some(packet) if packet.data().is_empty() => {
                    if packet.last_in_block {
                        self.done = true;
                        self.current = Vec::new();
                        self.at = 0;
                        return Ok(0);
                    }
                    continue;
                }
                Some(packet) => {
                    self.current = packet.data().to_vec();
                    self.at = 0;
                }
                None => {
                    self.done = true;
                    self.current = Vec::new();
                    self.at = 0;
                    return Ok(0);
                }
            }
        }
        let n = buf.len().min(self.current.len() - self.at);
        buf[..n].copy_from_slice(&self.current[self.at..self.at + n]);
        self.at += n;
        if self.at >= self.current.len() {
            self.current = Vec::new();
            self.at = 0;
        }
        Ok(n)
    }
}

fn read_block_op(
    client_name: &str,
    pool_id: &str,
    block_id: u64,
    generation: u64,
    length: u64,
) -> OpReadBlockProto {
    OpReadBlockProto {
        header: hdfs_proto::vendor::hadoop::hdfs::ClientOperationHeaderProto {
            base_header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
                block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                    pool_id: pool_id.to_string(),
                    block_id,
                    generation_stamp: generation,
                    num_bytes: Some(length),
                },
                token: attached_token(),
                trace_info: None,
            },
            client_name: client_name.to_string(),
        },
        offset: 0,
        len: length,
        send_checksums: Some(true),
        caching_strategy: None,
    }
}

/// Ask one DataNode for the Hadoop `MD5CRC` of `block_id`.
pub fn client_block_checksum(
    client_name: &str,
    pool_id: &str,
    block_id: u64,
    generation: u64,
    length: u64,
    nodes: &[TransferNode],
) -> Result<(u32, u64, Vec<u8>, i32), HdfsError> {
    if nodes.is_empty() {
        return Err(HdfsError::InvalidArgument("block has no datanode".into()));
    }
    let op = OpBlockChecksumProto {
        header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
            block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                pool_id: pool_id.to_string(),
                block_id,
                generation_stamp: generation,
                num_bytes: Some(length),
            },
            token: attached_token(),
            trace_info: None,
        },
        block_checksum_options: Some(BlockChecksumOptionsProto {
            block_checksum_type: Some(BlockChecksumTypeProto::Md5crc as i32),
            stripe_length: None,
        }),
    };
    let _ = client_name;
    let mut stream = connect_transfer(&nodes[0])?;
    stream
        .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
        .map_err(transfer_io)?;
    stream
        .write_all(&[OP_BLOCK_CHECKSUM])
        .map_err(transfer_io)?;
    write_delimited(&mut stream, &op.encode_to_vec()).map_err(transfer_io)?;
    let bytes = read_delimited(&mut stream).map_err(transfer_io)?;
    let resp = BlockOpResponseProto::decode(bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if resp.status != Status::Success as i32 {
        return Err(HdfsError::Protocol(format!(
            "block checksum {block_id} status {}",
            resp.status
        )));
    }
    let checksum = resp.checksum_response.ok_or_else(|| {
        HdfsError::Protocol(format!("block checksum {block_id} omitted the digest"))
    })?;
    Ok((
        checksum.bytes_per_crc,
        checksum.crc_per_block,
        checksum.block_checksum,
        checksum
            .crc_type
            .unwrap_or(ChecksumTypeProto::ChecksumCrc32c as i32),
    ))
}

pub fn client_read_block(
    client_name: &str,
    pool_id: &str,
    block_id: u64,
    generation: u64,
    nodes: &[TransferNode],
    offset: u64,
    length: u64,
) -> Result<Vec<u8>, HdfsError> {
    if nodes.is_empty() {
        return Err(HdfsError::InvalidArgument("block has no datanode".into()));
    }
    let _guard = PeerReadGuard::enter();
    let op = read_block_op(client_name, pool_id, block_id, generation, length);
    let op = OpReadBlockProto {
        offset,
        len: length,
        ..op
    };
    let mut stream = connect_transfer(&nodes[0])?;
    write_op_header(&mut stream, OP_READ_BLOCK, &op.encode_to_vec()).map_err(transfer_io)?;
    let bytes = read_delimited(&mut stream).map_err(transfer_io)?;
    let resp = BlockOpResponseProto::decode(bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if resp.status != Status::Success as i32 {
        return Err(HdfsError::Protocol(format!(
            "read block {block_id} status {}",
            resp.status
        )));
    }
    let info = resp.read_op_checksum_info.ok_or_else(|| {
        HdfsError::Protocol(format!("read block {block_id} omitted checksum info"))
    })?;
    let kind = kind_of(info.checksum.r#type);
    let bpc = info.checksum.bytes_per_checksum.max(1);
    let mut skip = usize::try_from(offset.saturating_sub(info.chunk_offset))
        .map_err(|_| HdfsError::Protocol("read offset does not fit this platform".into()))?;
    let want = usize::try_from(length)
        .map_err(|_| HdfsError::Protocol("read length does not fit this platform".into()))?;
    let mut out = Vec::with_capacity(want);
    let mut total_received = 0usize;
    if stream.is_encrypted() && length > PQE_PACKET_DATA as u64 {
        let cancel = stream.try_clone().map_err(transfer_io)?;
        let mut reader = PacketReader::new(&mut stream, kind, bpc).map_err(transfer_io)?;
        thread::scope(|scope| {
            let (pkt_tx, pkt_rx) = mpsc::sync_channel::<io::Result<Packet>>(PQE_PIPELINE_DEPTH);
            let (free_tx, free_rx) = mpsc::sync_channel::<Vec<u8>>(PQE_PIPELINE_DEPTH);
            scope.spawn(move || loop {
                if let Ok(buf) = free_rx.try_recv() {
                    reader.recycle_wire(buf);
                }
                match reader.read_unverified() {
                    Ok(Some(packet)) => {
                        let last = packet.last_in_block;
                        if pkt_tx.send(Ok(packet)).is_err() || last {
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(err) => {
                        let _ = pkt_tx.send(Err(err));
                        break;
                    }
                }
            });
            let res = (|| -> Result<(), HdfsError> {
                for item in &pkt_rx {
                    let packet = item.map_err(transfer_io)?;
                    verify_packet_checksums(kind, bpc, &packet).map_err(transfer_io)?;
                    if packet.seqno != -1 {
                        let data = packet.data();
                        total_received = total_received.saturating_add(data.len());
                        if out.len() < want {
                            if skip >= data.len() {
                                skip -= data.len();
                            } else {
                                let slice = &data[skip..];
                                skip = 0;
                                let take = (want - out.len()).min(slice.len());
                                if take > 0 {
                                    out.extend_from_slice(&slice[..take]);
                                }
                            }
                        }
                    }
                    let last = packet.last_in_block;
                    let _ = free_tx.try_send(packet.wire);
                    if last {
                        break;
                    }
                }
                Ok(())
            })();
            if res.is_err() {
                let _ = cancel.shutdown(std::net::Shutdown::Both);
            }
            drop(pkt_rx);
            drop(free_tx);
            res
        })?;
    } else {
        let mut reader = PacketReader::new(&mut stream, kind, bpc).map_err(transfer_io)?;
        while let Some(packet) = reader.read_packet().map_err(transfer_io)? {
            if packet.seqno != -1 {
                let data = packet.data();
                total_received = total_received.saturating_add(data.len());
                if out.len() < want {
                    if skip >= data.len() {
                        skip -= data.len();
                    } else {
                        let slice = &data[skip..];
                        skip = 0;
                        let take = (want - out.len()).min(slice.len());
                        if take > 0 {
                            out.extend_from_slice(&slice[..take]);
                        }
                    }
                }
            }
            let last = packet.last_in_block;
            reader.recycle(packet);
            if last {
                break;
            }
        }
    }
    if out.len() < want {
        return Err(HdfsError::Protocol(format!(
            "read {offset}+{length} returned {total_received} bytes"
        )));
    }
    Ok(out)
}

pub(crate) fn write_request(
    client_name: &str,
    pool_id: &str,
    block_id: u64,
    generation: u64,
    num_bytes: u64,
    bytes_per_checksum: u32,
    nodes: &[TransferNode],
) -> OpWriteBlockProto {
    let targets = nodes.iter().skip(1).map(transfer_info).collect::<Vec<_>>();
    OpWriteBlockProto {
        header: hdfs_proto::vendor::hadoop::hdfs::ClientOperationHeaderProto {
            base_header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
                block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                    pool_id: pool_id.to_string(),
                    block_id,
                    generation_stamp: generation,
                    num_bytes: Some(num_bytes),
                },
                token: attached_token(),
                trace_info: None,
            },
            client_name: client_name.to_string(),
        },
        targets,
        source: None,
        stage: STAGE_CREATE,
        pipeline_size: u32::try_from(nodes.len()).unwrap_or(u32::MAX),
        min_bytes_rcvd: 0,
        max_bytes_rcvd: 0,
        latest_generation_stamp: generation,
        requested_checksum: ChecksumProto {
            r#type: ChecksumTypeProto::ChecksumCrc32c as i32,
            bytes_per_checksum,
        },
        caching_strategy: None,
        storage_type: None,
        target_storage_types: Vec::new(),
        allow_lazy_persist: None,
        pinning: None,
        target_pinnings: Vec::new(),
        storage_id: None,
        target_storage_ids: Vec::new(),
    }
}

fn transfer_info(node: &TransferNode) -> DatanodeInfoProto {
    DatanodeInfoProto {
        id: DatanodeIdProto {
            ip_addr: node.ip.clone(),
            host_name: node.host.clone(),
            datanode_uuid: node.uuid.clone(),
            xfer_port: node.xfer_port,
            info_port: node.info_port,
            ipc_port: node.ipc_port,
            info_secure_port: None,
        },
        capacity: None,
        dfs_used: None,
        remaining: None,
        block_pool_used: None,
        last_update: None,
        xceiver_count: None,
        location: None,
        non_dfs_used: None,
        admin_state: None,
        cache_capacity: None,
        cache_used: None,
        last_update_monotonic: None,
        upgrade_domain: None,
        last_block_report_time: None,
        last_block_report_monotonic: None,
        num_blocks: None,
        software_version: None,
    }
}

fn connect_transfer(node: &TransferNode) -> Result<hdfs_pqe::TransferStream, HdfsError> {
    let addr = format!("{}:{}", node.ip, node.xfer_port);
    let socket = addr
        .to_socket_addrs()
        .map_err(|err| HdfsError::Protocol(format!("{addr}: {err}")))?
        .next()
        .ok_or_else(|| HdfsError::Protocol(format!("{addr} did not resolve")))?;
    let stream = TcpStream::connect_timeout(&socket, Duration::from_secs(10))
        .map_err(|err| HdfsError::Protocol(format!("{addr}: {err}")))?;
    stream.set_nodelay(true).ok();
    let _ = stream.set_read_timeout(Some(Duration::from_secs(20)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(20)));
    hdfs_pqe::maybe_encrypt_client_stream(stream)
        .map_err(|err| HdfsError::Protocol(err.to_string()))
}

fn verify_op_token(op: u8, body: &[u8], replicas: &ReplicaSet) -> Result<(), String> {
    use hdfs_pqe::AccessMode;
    use hdfs_proto::vendor::hadoop::hdfs::{
        OpBlockChecksumProto, OpCopyBlockProto, OpReadBlockProto, OpReplaceBlockProto,
        OpTransferBlockProto, OpWriteBlockProto,
    };
    if !replicas.tokens_enabled() {
        return Ok(());
    }
    let (token, pool, block, mode) = match op {
        OP_WRITE_BLOCK => {
            let parsed = OpWriteBlockProto::decode(body).map_err(|err| err.to_string())?;
            (
                parsed.header.base_header.token,
                parsed.header.base_header.block.pool_id,
                parsed.header.base_header.block.block_id,
                AccessMode::WRITE,
            )
        }
        OP_READ_BLOCK => {
            let parsed = OpReadBlockProto::decode(body).map_err(|err| err.to_string())?;
            (
                parsed.header.base_header.token,
                parsed.header.base_header.block.pool_id,
                parsed.header.base_header.block.block_id,
                AccessMode::READ,
            )
        }
        OP_COPY_BLOCK => {
            let parsed = OpCopyBlockProto::decode(body).map_err(|err| err.to_string())?;
            (
                parsed.header.token,
                parsed.header.block.pool_id,
                parsed.header.block.block_id,
                AccessMode::COPY,
            )
        }
        OP_REPLACE_BLOCK => {
            let parsed = OpReplaceBlockProto::decode(body).map_err(|err| err.to_string())?;
            (
                parsed.header.token,
                parsed.header.block.pool_id,
                parsed.header.block.block_id,
                AccessMode::REPLACE,
            )
        }
        OP_TRANSFER_BLOCK => {
            let parsed = OpTransferBlockProto::decode(body).map_err(|err| err.to_string())?;
            (
                parsed.header.base_header.token,
                parsed.header.base_header.block.pool_id,
                parsed.header.base_header.block.block_id,
                AccessMode::COPY,
            )
        }
        OP_BLOCK_CHECKSUM => {
            let parsed = OpBlockChecksumProto::decode(body).map_err(|err| err.to_string())?;
            (
                parsed.header.token,
                parsed.header.block.pool_id,
                parsed.header.block.block_id,
                AccessMode::READ,
            )
        }
        file_checksum::OP_BLOCK_GROUP_CHECKSUM => {
            let parsed = hdfs_proto::vendor::hadoop::hdfs::OpBlockGroupChecksumProto::decode(body)
                .map_err(|err| err.to_string())?;
            (
                parsed.header.token,
                parsed.header.block.pool_id,
                parsed.header.block.block_id,
                AccessMode::READ,
            )
        }
        _ => return Ok(()),
    };
    replicas.check_block_token(token.as_ref(), &pool, block, mode)
}

fn transfer_io(err: io::Error) -> HdfsError {
    HdfsError::Protocol(err.to_string())
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::thread;

    use super::*;
    use crate::checksum::checksum_bytes;
    use crate::messages::Registration;
    use crate::storage::BlockStorage;

    fn identity() -> Registration {
        Registration {
            ip_addr: "127.0.0.1".into(),
            hostname: "localhost".into(),
            uuid: "dn".into(),
            xfer_port: 0,
            info_port: 0,
            ipc_port: 0,
            layout_version: 0,
            namespace_id: 0,
            cluster_id: String::new(),
            ctime: 0,
            block_pool_id: "BP".into(),
            storage_uuid: "ds".into(),
            storage_type: 1,
        }
    }

    #[test]
    fn transfer_rbw_and_finalized_copy_the_replica() {
        let src_dir = std::env::temp_dir().join(format!("hdfs-rs-xfer-src-{}", std::process::id()));
        let dst_dir = std::env::temp_dir().join(format!("hdfs-rs-xfer-dst-{}", std::process::id()));
        let _ = fs::remove_dir_all(&src_dir);
        let _ = fs::remove_dir_all(&dst_dir);
        let src_port = serve_concurrent(&src_dir);
        let dst_port = serve_concurrent(&dst_dir);
        let source = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "src".into(),
            xfer_port: u32::from(src_port),
            info_port: 0,
            ipc_port: 0,
        };
        let dest = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dst".into(),
            xfer_port: u32::from(dst_port),
            info_port: 0,
            ipc_port: 0,
        };
        let payload = b"pipeline-recovery-bytes";
        let mut writer = TcpStream::connect(("127.0.0.1", src_port)).unwrap();
        writer
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        writer.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let op = write_op(11, STAGE_CREATE, payload.len() as u64);
        write_delimited(&mut writer, &op.encode_to_vec()).unwrap();
        assert_eq!(
            read_response_status(&mut writer).unwrap(),
            Status::Success as i32
        );
        let mut packets = PacketWriter::new(&mut writer, ChecksumKind::Crc32c, 512).unwrap();
        packets
            .write_from(&mut std::io::Cursor::new(payload.to_vec()))
            .unwrap();
        packets.flush().unwrap();
        let _ = read_ack(&mut writer).unwrap();
        client_transfer_block(
            "writer",
            "BP",
            11,
            1001,
            &source,
            std::slice::from_ref(&dest),
        )
        .unwrap();
        let copied = fs::read(dst_dir.join("rbw").join("11")).unwrap();
        assert_eq!(copied, payload);
        drop(writer);

        let mut closer = TcpStream::connect(("127.0.0.1", src_port)).unwrap();
        send_write(&mut closer, 12, payload);
        client_transfer_block(
            "writer",
            "BP",
            12,
            1001,
            &source,
            std::slice::from_ref(&dest),
        )
        .unwrap();
        assert_eq!(
            fs::read(dst_dir.join("blocks").join("12")).unwrap(),
            payload
        );
        let _ = fs::remove_dir_all(&src_dir);
        let _ = fs::remove_dir_all(&dst_dir);
    }

    #[test]
    fn replace_block_copies_through_copy_block_and_throttles() {
        let src_dir = std::env::temp_dir().join(format!("hdfs-rs-bal-src-{}", std::process::id()));
        let dst_dir = std::env::temp_dir().join(format!("hdfs-rs-bal-dst-{}", std::process::id()));
        let _ = fs::remove_dir_all(&src_dir);
        let _ = fs::remove_dir_all(&dst_dir);
        let (src_port, src_replicas) = serve_with_replicas(&src_dir);
        let dst_port = serve_concurrent(&dst_dir);
        let source = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "src".into(),
            xfer_port: u32::from(src_port),
            info_port: 0,
            ipc_port: 0,
        };
        let dest = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dst".into(),
            xfer_port: u32::from(dst_port),
            info_port: 0,
            ipc_port: 0,
        };
        let payload = vec![7u8; 2048];
        let mut writer = TcpStream::connect(("127.0.0.1", src_port)).unwrap();
        send_write(&mut writer, 21, &payload);
        let copied = client_copy_block("BP", 21, 1001, &source).unwrap();
        assert_eq!(copied, payload);
        client_replace_block("BP", 21, 1001, &source, &dest, "src").unwrap();
        assert_eq!(
            fs::read(dst_dir.join("blocks").join("21")).unwrap(),
            payload
        );

        src_replicas.set_balancer_bandwidth(1024);
        let started = std::time::Instant::now();
        let again = client_copy_block("BP", 21, 1001, &source).unwrap();
        assert_eq!(again, payload);
        assert!(
            started.elapsed() >= std::time::Duration::from_millis(800),
            "COPY_BLOCK was not throttled: {:?}",
            started.elapsed()
        );
        let _ = fs::remove_dir_all(&src_dir);
        let _ = fs::remove_dir_all(&dst_dir);
    }

    fn serve_with_replicas(dir: &std::path::Path) -> (u16, ReplicaSet) {
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C");
        let replicas = ReplicaSet::new(storage);
        let metrics = DnMetrics::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let replicas_bg = replicas.clone();
        let ident = identity();
        thread::spawn(move || {
            for incoming in listener.incoming() {
                let Ok(sock) = incoming else {
                    continue;
                };
                let replicas = replicas_bg.clone();
                let metrics = metrics.clone();
                let ident = ident.clone();
                thread::spawn(move || {
                    handle_connection(sock, &replicas, &metrics, &ident, 128 * 1024 * 1024);
                });
            }
        });
        (port, replicas)
    }

    #[test]
    fn write_then_read_streams_one_block() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-xceiver-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C");
        let replicas = ReplicaSet::new(storage);
        let metrics = DnMetrics::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let replicas_bg = replicas.clone();
        let metrics_bg = metrics.clone();
        let ident = identity();
        thread::spawn(move || {
            for _ in 0..2 {
                let (sock, _) = listener.accept().unwrap();
                let replicas_bg = replicas_bg.clone();
                let metrics_bg = metrics_bg.clone();
                let ident = ident.clone();
                thread::spawn(move || {
                    handle_connection(sock, &replicas_bg, &metrics_bg, &ident, 128 * 1024 * 1024);
                });
            }
        });
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let payload = b"hello-block";
        send_write(&mut client, 9, payload);
        let mut reader = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let got = send_read(&mut reader, 9, payload.len() as u64);
        assert_eq!(got, payload);
        assert!(replicas.storage().block_file(9).unwrap().is_file());
        assert_eq!(replicas.finalized().len(), 1);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_chunked_compare_stays_under_the_board_budget() {
        assert_eq!(COMPARE_CHUNK, 64 * 1024);
        let bytes = vec![7u8; 8 * 1024 * 1024];
        let before = rss_bytes();
        assert!(readers_match(&mut &bytes[..], &mut &bytes[..], bytes.len() as u64).unwrap());
        let after = rss_bytes();
        let growth = after.saturating_sub(before);
        assert!(
            growth < 80 * 1024 * 1024,
            "compare grew resident memory by {growth} bytes"
        );
        assert!(
            growth < 4 * 1024 * 1024,
            "compare held the block: resident memory grew by {growth} bytes"
        );
    }

    fn rss_bytes() -> u64 {
        let text = std::fs::read_to_string("/proc/self/status").unwrap();
        for line in text.lines() {
            let Some(rest) = line.strip_prefix("VmRSS:") else {
                continue;
            };
            let kb: u64 = rest.split_whitespace().next().unwrap().parse().unwrap();
            return kb.saturating_mul(1024);
        }
        0
    }

    #[test]
    fn client_write_read_roundtrip_on_localhost() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-pipe-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let port = serve_n(&dir, 2);
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dn".into(),
            xfer_port: u32::from(port),
            info_port: 0,
            ipc_port: 0,
        };
        let payload = vec![0x5a; 70_000];
        let nodes = [node];
        client_write_block("hdfs-rs", "BP", 9, 1001, 512, &nodes, &payload).unwrap();
        let got = client_read_block("hdfs-rs", "BP", 9, 1001, &nodes, 0, 70_000).unwrap();
        assert_eq!(got, payload);
        let _ = fs::remove_dir_all(&dir);
    }

    static SECURITY_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn reset_transfer_security() {
        hdfs_pqe::install_transfer_security(hdfs_pqe::TransferSecurity::default());
        crate::block_tokens::install_exported_keys(
            &hdfs_proto::vendor::hadoop::hdfs::ExportedBlockKeysProto {
                is_block_token_enabled: false,
                key_update_interval: 0,
                token_life_time: 0,
                current_key: hdfs_proto::vendor::hadoop::hdfs::BlockKeyProto {
                    key_id: 0,
                    expiry_date: 0,
                    key_bytes: None,
                },
                all_keys: Vec::new(),
            },
        );
        set_transfer_token(None);
    }

    fn pqe_security(cipher: hdfs_pqe::PqeCipher) -> hdfs_pqe::TransferSecurity {
        let identity = hdfs_pqe::PqeIdentityKeypair::generate();
        let mut trust = hdfs_pqe::PqeTrustStore::new();
        trust.pin(identity.public_key().clone());
        hdfs_pqe::TransferSecurity::from_rpc(
            false,
            true,
            cipher,
            &hdfs_pqe::RpcSecurity::pqe(identity, trust, cipher).unwrap(),
        )
    }

    #[test]
    fn pqe_tokens_accept_valid_reads_and_writes_and_reject_bad_tokens() {
        let _guard = SECURITY_LOCK.lock().unwrap_or_else(|err| err.into_inner());
        reset_transfer_security();
        let dir = std::env::temp_dir().join(format!("hdfs-rs-token-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let hmac = hdfs_pqe::derive_block_key(&[3u8; 32], 1).unwrap();
        let key = hdfs_pqe::BlockKey {
            key_id: 1,
            expiry_ms: u64::MAX,
            hmac_key: hmac,
            namenode_public: None,
        };
        let exported = hdfs_proto::vendor::hadoop::hdfs::ExportedBlockKeysProto {
            is_block_token_enabled: true,
            key_update_interval: 1,
            token_life_time: 1,
            current_key: hdfs_proto::vendor::hadoop::hdfs::BlockKeyProto {
                key_id: 1,
                expiry_date: u64::MAX,
                key_bytes: Some(key.to_bytes()),
            },
            all_keys: vec![hdfs_proto::vendor::hadoop::hdfs::BlockKeyProto {
                key_id: 1,
                expiry_date: u64::MAX,
                key_bytes: Some(key.to_bytes()),
            }],
        };
        let port = serve_secured(&dir, None, Some(exported)).0;
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dn".into(),
            xfer_port: u32::from(port),
            info_port: 0,
            ipc_port: 0,
        };
        let payload = b"token-bytes";
        set_transfer_token(None);
        assert!(client_write_block(
            "hdfs-rs",
            "BP",
            21,
            1001,
            512,
            std::slice::from_ref(&node),
            payload
        )
        .is_err());

        let write_id = hdfs_pqe::BlockTokenId {
            expiry_ms: u64::MAX,
            key_id: 1,
            user: "ada".into(),
            pool_id: "BP".into(),
            block_id: 21,
            modes: hdfs_pqe::AccessMode::WRITE,
        };
        let write_token = hdfs_pqe::issue_block_token(&key, &write_id, None).unwrap();
        set_transfer_token(Some(write_token.clone()));
        client_write_block(
            "hdfs-rs",
            "BP",
            21,
            1001,
            512,
            std::slice::from_ref(&node),
            payload,
        )
        .unwrap();

        let read_id = hdfs_pqe::BlockTokenId {
            modes: hdfs_pqe::AccessMode::READ,
            ..write_id.clone()
        };
        let read_token = hdfs_pqe::issue_block_token(&key, &read_id, None).unwrap();
        set_transfer_token(Some(read_token));
        let got = client_read_block(
            "hdfs-rs",
            "BP",
            21,
            1001,
            std::slice::from_ref(&node),
            0,
            payload.len() as u64,
        )
        .unwrap();
        assert_eq!(got, payload);

        set_transfer_token(Some(write_token.clone()));
        assert!(client_read_block(
            "hdfs-rs",
            "BP",
            21,
            1001,
            std::slice::from_ref(&node),
            0,
            payload.len() as u64
        )
        .is_err());

        let mut forged = write_token;
        forged.password[0] ^= 0xff;
        set_transfer_token(Some(forged));
        assert!(client_write_block(
            "hdfs-rs",
            "BP",
            22,
            1001,
            512,
            std::slice::from_ref(&node),
            payload
        )
        .is_err());

        let wrong_block = hdfs_pqe::issue_block_token(
            &key,
            &hdfs_pqe::BlockTokenId {
                block_id: 99,
                modes: hdfs_pqe::AccessMode::WRITE,
                ..write_id.clone()
            },
            None,
        )
        .unwrap();
        set_transfer_token(Some(wrong_block));
        assert!(client_write_block(
            "hdfs-rs",
            "BP",
            23,
            1001,
            512,
            std::slice::from_ref(&node),
            payload
        )
        .is_err());

        let expired = hdfs_pqe::issue_block_token(
            &key,
            &hdfs_pqe::BlockTokenId {
                expiry_ms: 1,
                modes: hdfs_pqe::AccessMode::WRITE,
                ..write_id
            },
            None,
        )
        .unwrap();
        set_transfer_token(Some(expired));
        assert!(client_write_block(
            "hdfs-rs",
            "BP",
            24,
            1001,
            512,
            std::slice::from_ref(&node),
            payload
        )
        .is_err());

        reset_transfer_security();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn dn_to_dn_transfer_succeeds_when_block_tokens_are_enabled() {
        let _guard = SECURITY_LOCK.lock().unwrap_or_else(|err| err.into_inner());
        reset_transfer_security();
        let src_dir = std::env::temp_dir().join(format!("hdfs-rs-dn-src-{}", std::process::id()));
        let dst_dir = std::env::temp_dir().join(format!("hdfs-rs-dn-dst-{}", std::process::id()));
        let _ = fs::remove_dir_all(&src_dir);
        let _ = fs::remove_dir_all(&dst_dir);
        let hmac = hdfs_pqe::derive_block_key(&[5u8; 32], 2).unwrap();
        let key = hdfs_pqe::BlockKey {
            key_id: 2,
            expiry_ms: u64::MAX,
            hmac_key: hmac,
            namenode_public: None,
        };
        let exported = hdfs_proto::vendor::hadoop::hdfs::ExportedBlockKeysProto {
            is_block_token_enabled: true,
            key_update_interval: 600_000,
            token_life_time: 600_000,
            current_key: hdfs_proto::vendor::hadoop::hdfs::BlockKeyProto {
                key_id: 2,
                expiry_date: u64::MAX,
                key_bytes: Some(key.to_bytes()),
            },
            all_keys: vec![hdfs_proto::vendor::hadoop::hdfs::BlockKeyProto {
                key_id: 2,
                expiry_date: u64::MAX,
                key_bytes: Some(key.to_bytes()),
            }],
        };
        let (src_port, _) = serve_secured(&src_dir, None, Some(exported.clone()));
        let (dst_port, _) = serve_secured(&dst_dir, None, Some(exported));
        let source = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "src".into(),
            xfer_port: u32::from(src_port),
            info_port: 0,
            ipc_port: 0,
        };
        let dest = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dst".into(),
            xfer_port: u32::from(dst_port),
            info_port: 0,
            ipc_port: 0,
        };
        let payload = b"dn-to-dn-token-bytes";
        let write_token = hdfs_pqe::issue_block_token(
            &key,
            &hdfs_pqe::BlockTokenId {
                expiry_ms: u64::MAX,
                key_id: 2,
                user: "ada".into(),
                pool_id: "BP".into(),
                block_id: 41,
                modes: hdfs_pqe::AccessMode::WRITE,
            },
            None,
        )
        .unwrap();
        set_transfer_token(Some(write_token));
        client_write_block(
            "hdfs-rs",
            "BP",
            41,
            1001,
            512,
            std::slice::from_ref(&source),
            payload,
        )
        .unwrap();
        set_transfer_token(None);
        let copy_token = hdfs_pqe::issue_block_token(
            &key,
            &hdfs_pqe::BlockTokenId {
                expiry_ms: u64::MAX,
                key_id: 2,
                user: "ada".into(),
                pool_id: "BP".into(),
                block_id: 41,
                modes: hdfs_pqe::AccessMode::COPY,
            },
            None,
        )
        .unwrap();
        set_transfer_token(Some(copy_token));
        client_transfer_block(
            "DN_TRANSFER",
            "BP",
            41,
            1001,
            &source,
            std::slice::from_ref(&dest),
        )
        .unwrap();
        set_transfer_token(None);
        let read_token = hdfs_pqe::issue_block_token(
            &key,
            &hdfs_pqe::BlockTokenId {
                expiry_ms: u64::MAX,
                key_id: 2,
                user: "ada".into(),
                pool_id: "BP".into(),
                block_id: 41,
                modes: hdfs_pqe::AccessMode::READ,
            },
            None,
        )
        .unwrap();
        set_transfer_token(Some(read_token));
        let got = client_read_block(
            "hdfs-rs",
            "BP",
            41,
            1001,
            std::slice::from_ref(&dest),
            0,
            payload.len() as u64,
        )
        .unwrap();
        assert_eq!(got, payload);
        reset_transfer_security();
        let _ = fs::remove_dir_all(&src_dir);
        let _ = fs::remove_dir_all(&dst_dir);
    }

    fn encrypted_round_trip(cipher: hdfs_pqe::PqeCipher, dir_name: &str) {
        let security = pqe_security(cipher);
        hdfs_pqe::set_client_transfer_security(Some(security.clone()));
        let dir = std::env::temp_dir().join(format!("{dir_name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let port = serve_secured(&dir, Some(security), None).0;
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dn".into(),
            xfer_port: u32::from(port),
            info_port: 0,
            ipc_port: 0,
        };
        let payload = b"encrypted-bytes";
        client_write_block(
            "hdfs-rs",
            "BP",
            31,
            1001,
            512,
            std::slice::from_ref(&node),
            payload,
        )
        .unwrap();
        let got = client_read_block(
            "hdfs-rs",
            "BP",
            31,
            1001,
            std::slice::from_ref(&node),
            0,
            payload.len() as u64,
        )
        .unwrap();
        assert_eq!(got, payload);
        hdfs_pqe::set_client_transfer_security(None);
        let _ = fs::remove_dir_all(&dir);
    }

    fn check_open_pipeline_visibility(native: bool, encrypted: bool) {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-rs-open-pipeline-{}-{}-{}-{}",
            std::process::id(),
            native,
            encrypted,
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let security = encrypted.then(|| pqe_security(hdfs_pqe::PqeCipher::Aes256Gcm));
        let mut nodes = Vec::new();
        let mut sets = Vec::new();
        for i in 0..3 {
            let root = dir.join(format!("dn{i}"));
            fs::create_dir_all(&root).unwrap();
            let base = BlockStorage::open(root.to_string_lossy().to_string(), "CRC32C");
            let storage = if native {
                base.prepare_native().unwrap()
            } else {
                let storage = base.prepare().unwrap();
                storage
                    .format_java("dn", "DS-test", "CID-test", 1, "BP", 0)
                    .unwrap();
                storage
            };
            let replicas = ReplicaSet::new(storage);
            if let Some(security) = security.as_ref() {
                replicas.set_transfer_security(security.clone());
            }
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let serving = replicas.clone();
            let thread_security = security.clone();
            thread::spawn(move || {
                let (sock, _) = listener.accept().unwrap();
                hdfs_pqe::set_client_transfer_security(thread_security);
                handle_connection(
                    sock,
                    &serving,
                    &DnMetrics::new(),
                    &identity(),
                    128 * 1024 * 1024,
                );
            });
            nodes.push(TransferNode {
                ip: "127.0.0.1".into(),
                host: "127.0.0.1".into(),
                uuid: format!("dn{i}"),
                xfer_port: u32::from(port),
                info_port: 0,
                ipc_port: 0,
            });
            sets.push(replicas);
        }

        let sock = TcpStream::connect(("127.0.0.1", nodes[0].xfer_port as u16)).unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut client = match security.as_ref() {
            Some(security) => hdfs_pqe::maybe_encrypt_client_stream_with(sock, security).unwrap(),
            None => hdfs_pqe::TransferStream::plain(sock),
        };
        client
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        client.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let op = write_request("test", "BP", 501, 1001, 0, 512, &nodes);
        write_delimited(&mut client, &op.encode_to_vec()).unwrap();
        client.flush().unwrap();
        assert_eq!(
            read_response_status(&mut client).unwrap(),
            Status::Success as i32
        );

        let mut expected = Vec::new();
        let mut ack_stream = client.try_clone().unwrap();
        let mut writer =
            PacketWriter::with_packet_size(&mut client, ChecksumKind::Crc32c, 512, 64512).unwrap();
        for (n, size) in [64512usize, 64512, 100, 64512, 700, 1024]
            .into_iter()
            .enumerate()
        {
            let chunk: Vec<u8> = (0..size).map(|i| ((i + n) % 251) as u8).collect();
            if n == 5 {
                writer.write_synced(&chunk).unwrap();
            } else {
                writer.write_slice(&chunk).unwrap();
            }
            writer.flush().unwrap();
            expected.extend_from_slice(&chunk);
            let ack = read_ack(&mut ack_stream).unwrap();
            assert_eq!(ack.reply.len(), 3, "ack {ack:?}");
            assert!(
                ack.reply.iter().all(|r| *r == Status::Success as i32),
                "ack {ack:?}"
            );
            for (i, set) in sets.iter().enumerate() {
                let replica = set.locate(501).unwrap();
                assert_eq!(
                    replica.length,
                    expected.len() as u64,
                    "node {i}, packet {n}, native={native}, encrypted={encrypted}"
                );
                let data = fs::read(&replica.data).unwrap();
                assert_eq!(&data[..expected.len()], expected.as_slice());
                let (_, live) = set.live_sidecar(501).unwrap();
                assert_eq!(
                    live.crcs,
                    checksum_bytes(ChecksumKind::Crc32c, 512, &expected),
                    "checksums on node {i}, packet {n}"
                );
            }
        }
        writer.finish(false).unwrap();
        writer.flush().unwrap();
        let ack = read_ack(&mut ack_stream).unwrap();
        assert!(
            ack.reply.iter().all(|r| *r == Status::Success as i32),
            "ack {ack:?}"
        );
        drop(writer);
        drop(ack_stream);
        drop(client);
        for set in &sets {
            let replica = set.locate(501).unwrap();
            assert_eq!(fs::read(replica.data).unwrap(), expected);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn open_pipeline_writes_are_visible_on_every_replica() {
        check_open_pipeline_visibility(false, false);
        check_open_pipeline_visibility(true, false);
    }

    #[test]
    fn encrypted_open_pipeline_writes_are_visible_on_every_replica() {
        let _guard = SECURITY_LOCK.lock().unwrap_or_else(|err| err.into_inner());
        reset_transfer_security();
        check_open_pipeline_visibility(false, true);
        check_open_pipeline_visibility(true, true);
        reset_transfer_security();
    }

    fn check_pipeline_ack_visibility(outcome: &str) {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-review-pipeline-{}-{}",
            std::process::id(),
            outcome
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare_native()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let down_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let ports = [
            listener.local_addr().unwrap().port(),
            down_listener.local_addr().unwrap().port(),
            down_listener.local_addr().unwrap().port(),
        ];
        let nodes: Vec<TransferNode> = ports
            .iter()
            .enumerate()
            .map(|(i, port)| TransferNode {
                ip: "127.0.0.1".into(),
                host: "127.0.0.1".into(),
                uuid: format!("dn{i}"),
                xfer_port: u32::from(*port),
                info_port: 0,
                ipc_port: 0,
            })
            .collect();
        let serving = replicas.clone();
        thread::spawn(move || {
            let (sock, _) = listener.accept().unwrap();
            handle_connection(
                sock,
                &serving,
                &DnMetrics::new(),
                &identity(),
                128 * 1024 * 1024,
            );
        });
        let (packet_tx, packet_rx) = mpsc::channel();
        let (ack_tx, ack_rx) = mpsc::channel::<(i64, Vec<i32>)>();
        thread::spawn(move || {
            let (mut sock, _) = down_listener.accept().unwrap();
            let mut prefix = [0u8; 3];
            sock.read_exact(&mut prefix).unwrap();
            let _ = read_delimited(&mut sock).unwrap();
            write_response(&mut sock, Status::Success, None, None, None).unwrap();
            let mut ack_sock = sock.try_clone().unwrap();
            thread::spawn(move || {
                while let Ok((seq, replies)) = ack_rx.recv() {
                    write_ack(&mut ack_sock, seq, &replies).unwrap();
                }
            });
            let mut reader = PacketReader::new(BufReader::new(sock), ChecksumKind::Crc32c, 512)
                .unwrap()
                .for_block_writes();
            while let Ok(Some(p)) = reader.read_unverified() {
                let last = p.last_in_block;
                let _ = packet_tx.send(p.seqno);
                if last {
                    break;
                }
            }
        });

        let sock = TcpStream::connect(("127.0.0.1", ports[0])).unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut client = hdfs_pqe::TransferStream::plain(sock);
        client
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        client.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let op = write_request("test", "BP", 501, 1001, 0, 512, &nodes);
        write_delimited(&mut client, &op.encode_to_vec()).unwrap();
        client.flush().unwrap();
        assert_eq!(
            read_response_status(&mut client).unwrap(),
            Status::Success as i32
        );

        let mut ack_stream = client.try_clone().unwrap();
        let mut heartbeat = client.try_clone().unwrap();
        let mut writer =
            PacketWriter::with_packet_size(&mut client, ChecksumKind::Crc32c, 512, 64512).unwrap();
        let ok = vec![Status::Success as i32; 2];
        let send_heartbeat = |stream: &mut hdfs_pqe::TransferStream| {
            let header = hdfs_proto::vendor::hadoop::hdfs::PacketHeaderProto {
                offset_in_block: 3 * 64512,
                seqno: -1,
                last_packet_in_block: false,
                data_len: 0,
                sync_block: None,
            };
            let encoded = header.encode_to_vec();
            let mut frame = Vec::new();
            frame.extend_from_slice(&4u32.to_be_bytes());
            frame.extend_from_slice(&(encoded.len() as u16).to_be_bytes());
            frame.extend_from_slice(&encoded);
            stream.write_all(&frame).unwrap();
            stream.flush().unwrap();
        };

        if outcome == "heartbeat" {
            // A heartbeat before the first data acknowledgment must not expose
            // any of the packets that the receiver has already buffered.
            writer.write_slice(&vec![1u8; 64512]).unwrap();
            writer.flush().unwrap();
            assert_eq!(packet_rx.recv_timeout(Duration::from_secs(10)).unwrap(), 0);
            send_heartbeat(&mut heartbeat);
            assert_eq!(packet_rx.recv_timeout(Duration::from_secs(10)).unwrap(), -1);
            ack_tx.send((0, ok.clone())).unwrap();
            assert_eq!(read_ack(&mut ack_stream).unwrap().seqno, 0);
            ack_tx.send((-1, ok.clone())).unwrap();
            assert_eq!(read_ack(&mut ack_stream).unwrap().seqno, -1);
            assert_eq!(replicas.locate(501).unwrap().length, 64512);
        }

        let first = if outcome == "heartbeat" { 1 } else { 0 };
        if outcome != "heartbeat" {
            // Send the heartbeat first to verify that acknowledging it does
            // not publish later data.
            send_heartbeat(&mut heartbeat);
            assert_eq!(packet_rx.recv_timeout(Duration::from_secs(10)).unwrap(), -1);
        }
        for n in first..3u8 {
            writer.write_slice(&vec![n + 1; 64512]).unwrap();
        }
        writer.flush().unwrap();
        for n in first..3 {
            assert_eq!(
                packet_rx.recv_timeout(Duration::from_secs(10)).unwrap(),
                i64::from(n)
            );
        }
        send_heartbeat(&mut heartbeat);
        assert_eq!(packet_rx.recv_timeout(Duration::from_secs(10)).unwrap(), -1);

        if outcome == "heartbeat" {
            ack_tx.send((1, ok.clone())).unwrap();
            assert_eq!(read_ack(&mut ack_stream).unwrap().seqno, 1);
            assert_eq!(replicas.locate(501).unwrap().length, 2 * 64512);
            ack_tx.send((2, ok.clone())).unwrap();
            assert_eq!(read_ack(&mut ack_stream).unwrap().seqno, 2);
        } else {
            ack_tx.send((-1, ok.clone())).unwrap();
            assert_eq!(read_ack(&mut ack_stream).unwrap().seqno, -1);
            assert_eq!(
                replicas.locate(501).unwrap().length,
                0,
                "heartbeat exposed data"
            );

            let data_path = replicas.locate(501).unwrap().data;
            assert_eq!(fs::metadata(&data_path).unwrap().len(), 0);
            ack_tx.send((0, ok.clone())).unwrap();
            assert_eq!(read_ack(&mut ack_stream).unwrap().seqno, 0);
            // Locating the replica above flushed nothing because no bytes were
            // acknowledged. An acknowledgment itself must not flush the buffer.
            assert_eq!(
                fs::metadata(&data_path).unwrap().len(),
                0,
                "ACK flushed buffered data"
            );
            assert_eq!(replicas.locate(501).unwrap().length, 64512);

            let failure = if outcome == "partial" {
                vec![Status::Success as i32]
            } else {
                vec![Status::Success as i32, Status::Error as i32]
            };
            ack_tx.send((1, failure)).unwrap();
            let failed = read_ack(&mut ack_stream).unwrap();
            assert_eq!(failed.seqno, 1);
            assert_eq!(replicas.locate(501).unwrap().length, 64512);

            ack_tx.send((2, ok.clone())).unwrap();
            assert_eq!(read_ack(&mut ack_stream).unwrap().seqno, 2);
            assert_eq!(replicas.locate(501).unwrap().length, 64512);

            let (replica, sidecar) = replicas.live_sidecar(501).unwrap();
            assert_eq!(replica.length, 64512);
            assert_eq!(
                sidecar.crcs,
                checksum_bytes(ChecksumKind::Crc32c, 512, &vec![1u8; 64512])
            );
            let data = fs::read(replica.data).unwrap();
            assert_eq!(&data[..64512], vec![1u8; 64512].as_slice());
        }

        ack_tx.send((-1, ok)).unwrap();
        assert_eq!(read_ack(&mut ack_stream).unwrap().seqno, -1);
        let expected = if outcome == "heartbeat" {
            3 * 64512
        } else {
            64512
        };
        assert_eq!(replicas.locate(501).unwrap().length, expected);

        drop(writer);
        let _ = client.shutdown(std::net::Shutdown::Both);
        thread::sleep(Duration::from_millis(200));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn pipeline_ack_limits_visibility_after_failed_packet() {
        check_pipeline_ack_visibility("failed");
    }

    #[test]
    fn pipeline_ack_limits_visibility_after_partial_packet() {
        check_pipeline_ack_visibility("partial");
    }

    #[test]
    fn pipeline_heartbeat_does_not_advance_visibility() {
        check_pipeline_ack_visibility("heartbeat");
    }

    #[test]
    fn encrypted_datatransfer_aes_and_chacha() {
        let _guard = SECURITY_LOCK.lock().unwrap_or_else(|err| err.into_inner());
        reset_transfer_security();
        encrypted_round_trip(hdfs_pqe::PqeCipher::Aes256Gcm, "hdfs-rs-enc-aes");
        encrypted_round_trip(hdfs_pqe::PqeCipher::ChaCha20Poly1305, "hdfs-rs-enc-chacha");
        reset_transfer_security();
    }

    #[test]
    fn encrypted_datatransfer_rejects_plaintext_and_weak_ciphers() {
        let _guard = SECURITY_LOCK.lock().unwrap_or_else(|err| err.into_inner());
        reset_transfer_security();
        let security = pqe_security(hdfs_pqe::PqeCipher::Aes256Gcm);
        let dir = std::env::temp_dir().join(format!("hdfs-rs-enc-deny-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let port = serve_secured(&dir, Some(security), None).0;
        let mut plain = TcpStream::connect(("127.0.0.1", port)).unwrap();
        plain
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        plain.write_all(&[OP_READ_BLOCK]).unwrap();
        let mut buf = [0u8; 8];
        let read = plain.read(&mut buf);
        assert!(read.is_err() || read.unwrap() == 0);

        for name in [
            "AES-128",
            "3DES",
            "RC4",
            "SHA-1",
            "MD5",
            "AES/CTR/NoPadding",
        ] {
            assert!(
                hdfs_pqe::AlgorithmValidator::reject_weak(name).is_err()
                    || hdfs_pqe::reject_transfer_cipher(name).is_err(),
                "{name}"
            );
            assert!(hdfs_pqe::reject_transfer_cipher(name).is_err(), "{name}");
        }
        reset_transfer_security();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn write_pipeline_includes_every_datanode_after_the_first() {
        let nodes = [
            TransferNode {
                ip: "192.0.2.10".into(),
                host: "a".into(),
                uuid: "a".into(),
                xfer_port: 1,
                info_port: 2,
                ipc_port: 3,
            },
            TransferNode {
                ip: "192.0.2.2".into(),
                host: "b".into(),
                uuid: "b".into(),
                xfer_port: 4,
                info_port: 5,
                ipc_port: 6,
            },
        ];
        let op = write_request("hdfs-rs", "BP", 1, 7, 4, 512, &nodes);
        assert_eq!(op.pipeline_size, 2);
        assert_eq!(op.targets.len(), 1);
        assert_eq!(op.targets[0].id.ip_addr, "192.0.2.2");
        assert_eq!(op.header.base_header.block.num_bytes, Some(4));
    }

    fn transfer_node(port: u16, uuid: &str) -> TransferNode {
        TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: uuid.into(),
            xfer_port: u32::from(port),
            info_port: 0,
            ipc_port: 0,
        }
    }

    fn send_packet_bytes(
        stream: &mut TcpStream,
        seqno: i64,
        offset: u64,
        data: &[u8],
        checksums: &[u8],
        last: bool,
    ) {
        let header = hdfs_proto::vendor::hadoop::hdfs::PacketHeaderProto {
            offset_in_block: i64::try_from(offset).unwrap(),
            seqno,
            last_packet_in_block: last,
            data_len: i32::try_from(data.len()).unwrap(),
            sync_block: None,
        };
        let mut header_buf = Vec::new();
        header.encode(&mut header_buf).unwrap();
        let payload_len = 4u32
            .saturating_add(u32::try_from(checksums.len()).unwrap())
            .saturating_add(u32::try_from(data.len()).unwrap());
        stream.write_all(&payload_len.to_be_bytes()).unwrap();
        stream
            .write_all(&(u16::try_from(header_buf.len()).unwrap()).to_be_bytes())
            .unwrap();
        stream.write_all(&header_buf).unwrap();
        stream.write_all(checksums).unwrap();
        stream.write_all(data).unwrap();
        stream.flush().unwrap();
    }

    fn begin_pipeline_write(
        stream: &mut TcpStream,
        client_name: &str,
        block: u64,
        len: u64,
        targets: &[TransferNode],
    ) {
        stream
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        stream.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let op = write_request(client_name, "BP", block, 1001, len, 512, targets);
        write_delimited(stream, &op.encode_to_vec()).unwrap();
        assert_eq!(
            read_response_status(stream).unwrap(),
            Status::Success as i32
        );
    }

    #[test]
    fn two_datanode_pipeline_replicates_a_block() {
        let dir1 = std::env::temp_dir().join(format!("hdfs-rs-pipe-a-{}", std::process::id()));
        let dir2 = std::env::temp_dir().join(format!("hdfs-rs-pipe-b-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir1);
        let _ = fs::remove_dir_all(&dir2);
        let port1 = serve_concurrent(&dir1);
        let port2 = serve_concurrent(&dir2);
        let nodes = [transfer_node(port1, "a"), transfer_node(port2, "b")];
        let payload: Vec<u8> = (0..70_000).map(|i| (i % 251) as u8).collect();
        client_write_block("hdfs-rs", "BP", 41, 1001, 512, &nodes, &payload).unwrap();
        assert_eq!(fs::read(dir1.join("blocks").join("41")).unwrap(), payload);
        assert_eq!(fs::read(dir2.join("blocks").join("41")).unwrap(), payload);
        let _ = fs::remove_dir_all(&dir1);
        let _ = fs::remove_dir_all(&dir2);
    }

    #[test]
    fn tail_datanode_rejects_a_corrupt_pipeline_packet() {
        let dir1 = std::env::temp_dir().join(format!("hdfs-rs-tail-a-{}", std::process::id()));
        let dir2 = std::env::temp_dir().join(format!("hdfs-rs-tail-b-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir1);
        let _ = fs::remove_dir_all(&dir2);
        let port1 = serve_concurrent(&dir1);
        let port2 = serve_concurrent(&dir2);
        let nodes = [transfer_node(port1, "a"), transfer_node(port2, "b")];
        let payload = b"pipeline-checksum-bytes";
        let mut corrupt = payload.to_vec();
        corrupt[0] ^= 0xff;
        let checksums = checksum_bytes(ChecksumKind::Crc32c, 512, payload);
        let mut client = TcpStream::connect(("127.0.0.1", port1)).unwrap();
        begin_pipeline_write(&mut client, "hdfs-rs", 42, payload.len() as u64, &nodes);
        send_packet_bytes(&mut client, 0, 0, &corrupt, &checksums, false);
        send_packet_bytes(&mut client, 1, payload.len() as u64, &[], &[], true);
        let ack = read_ack(&mut client);
        assert!(
            ack.is_err()
                || ack
                    .unwrap()
                    .reply
                    .iter()
                    .any(|status| *status != Status::Success as i32),
            "tail datanode must reject a corrupt packet"
        );
        assert!(
            !dir2.join("blocks").join("42").is_file(),
            "corrupt replica must not finalize on the tail"
        );
        let _ = fs::remove_dir_all(&dir1);
        let _ = fs::remove_dir_all(&dir2);
    }

    #[test]
    fn datanode_transfer_still_verifies_checksums_on_the_receiver() {
        let dir1 = std::env::temp_dir().join(format!("hdfs-rs-dn-a-{}", std::process::id()));
        let dir2 = std::env::temp_dir().join(format!("hdfs-rs-dn-b-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir1);
        let _ = fs::remove_dir_all(&dir2);
        let port1 = serve_concurrent(&dir1);
        let port2 = serve_concurrent(&dir2);
        let nodes = [transfer_node(port1, "a"), transfer_node(port2, "b")];
        let payload = b"dn-to-dn-checksum-bytes";
        let mut corrupt = payload.to_vec();
        corrupt[0] ^= 0xff;
        let checksums = checksum_bytes(ChecksumKind::Crc32c, 512, payload);
        let mut client = TcpStream::connect(("127.0.0.1", port1)).unwrap();
        // Empty client name is the DN-to-DN transfer marker. The first DN is
        // not the tail, but it still verifies because the writer is a datanode.
        begin_pipeline_write(&mut client, "", 43, payload.len() as u64, &nodes);
        send_packet_bytes(&mut client, 0, 0, &corrupt, &checksums, false);
        send_packet_bytes(&mut client, 1, payload.len() as u64, &[], &[], true);
        let ack = read_ack(&mut client);
        assert!(
            ack.is_err()
                || ack
                    .unwrap()
                    .reply
                    .iter()
                    .any(|status| *status != Status::Success as i32),
            "DN-to-DN receiver must reject a corrupt packet"
        );
        assert!(
            !dir1.join("blocks").join("43").is_file(),
            "corrupt DN-to-DN replica must not finalize on the receiver"
        );
        let _ = fs::remove_dir_all(&dir1);
        let _ = fs::remove_dir_all(&dir2);
    }

    #[test]
    fn adopted_volume_write_uses_the_java_block_file() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-xceiver-java-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let before = fs::read(&sample.existing_data).unwrap();
        let before_meta = fs::read(&sample.existing_meta).unwrap();
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let metrics = DnMetrics::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let replicas_bg = replicas.clone();
        let metrics_bg = metrics.clone();
        let ident = identity();
        thread::spawn(move || {
            for _ in 0..2 {
                let (sock, _) = listener.accept().unwrap();
                let replicas_bg = replicas_bg.clone();
                let metrics_bg = metrics_bg.clone();
                let ident = ident.clone();
                thread::spawn(move || {
                    handle_connection(sock, &replicas_bg, &metrics_bg, &ident, 128 * 1024 * 1024);
                });
            }
        });
        let new_id = 76_290u64;
        let payload = b"pipeline-block";
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_write(&mut client, new_id, payload);
        assert_eq!(fs::read(&sample.existing_data).unwrap(), before);
        assert_eq!(fs::read(&sample.existing_meta).unwrap(), before_meta);
        let (outer, inner_dir) = crate::java_layout::subdir_indexes(new_id, -58).unwrap();
        let written = sample
            .root
            .join("current")
            .join(&sample.pool_id)
            .join("current")
            .join("finalized")
            .join(format!("subdir{outer}"))
            .join(format!("subdir{inner_dir}"))
            .join(format!("blk_{new_id}"));
        let meta = written.with_file_name(format!("blk_{new_id}_1001.meta"));
        assert_eq!(fs::read(&written).unwrap(), payload);
        crate::java_layout::verify_block(&written, &meta).unwrap();
        let mut reader = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let got = send_read(&mut reader, new_id, payload.len() as u64);
        assert_eq!(got, payload);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn close_recovery_keeps_the_new_generation_after_restart() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-xceiver-gs-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let metrics = DnMetrics::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let replicas_bg = replicas.clone();
        let metrics_bg = metrics.clone();
        let ident = identity();
        let server = thread::spawn(move || {
            let mut workers = Vec::new();
            for _ in 0..2 {
                let (sock, _) = listener.accept().unwrap();
                let replicas_bg = replicas_bg.clone();
                let metrics_bg = metrics_bg.clone();
                let ident = ident.clone();
                workers.push(thread::spawn(move || {
                    handle_connection(sock, &replicas_bg, &metrics_bg, &ident, 128 * 1024 * 1024);
                }));
            }
            for worker in workers {
                worker.join().unwrap();
            }
        });
        let block_id = 76_291u64;
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_stage_write(&mut client, block_id, 1001, STAGE_CREATE, 0, b"first-gen");
        let mut recovery = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_stage_write(
            &mut recovery,
            block_id,
            1002,
            STAGE_CLOSE_RECOVERY,
            0,
            b"second-generation",
        );
        drop(client);
        drop(recovery);
        server.join().unwrap();
        drop(replicas);
        let reopened = crate::java_layout::JavaVolume::open(&sample.root).unwrap();
        let replica = reopened
            .replicas()
            .into_iter()
            .find(|replica| replica.block_id == block_id)
            .unwrap();
        let (outer, inner_dir) = crate::java_layout::subdir_indexes(block_id, -58).unwrap();
        let dir = sample
            .root
            .join("current")
            .join(&sample.pool_id)
            .join("current")
            .join("finalized")
            .join(format!("subdir{outer}"))
            .join(format!("subdir{inner_dir}"));
        let new_meta = dir.join(format!("blk_{block_id}_1002.meta"));
        let old_meta = dir.join(format!("blk_{block_id}_1001.meta"));
        assert_eq!(
            replica.generation,
            1002,
            "restart reported {}",
            replica.meta.display()
        );
        assert_eq!(replica.meta, new_meta);
        assert!(new_meta.is_file());
        assert!(
            !old_meta.exists(),
            "stale meta still at {}",
            old_meta.display()
        );
        assert_eq!(fs::read(&replica.data).unwrap(), b"second-generation");
        crate::java_layout::verify_block(&replica.data, &new_meta).unwrap();
        let _ = fs::remove_dir_all(&sample.root);
    }

    #[test]
    fn close_recovery_checksums_bytes_it_does_not_resend() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-xceiver-keep-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let before = fs::read(&sample.existing_data).unwrap();
        let before_meta = fs::read(&sample.existing_meta).unwrap();
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let metrics = DnMetrics::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let replicas_bg = replicas.clone();
        let metrics_bg = metrics.clone();
        let ident = identity();
        let server = thread::spawn(move || {
            let mut workers = Vec::new();
            for _ in 0..2 {
                let (sock, _) = listener.accept().unwrap();
                let replicas_bg = replicas_bg.clone();
                let metrics_bg = metrics_bg.clone();
                let ident = ident.clone();
                workers.push(thread::spawn(move || {
                    handle_connection(sock, &replicas_bg, &metrics_bg, &ident, 128 * 1024 * 1024);
                }));
            }
            for worker in workers {
                worker.join().unwrap();
            }
        });
        let block_id = 76_293u64;
        let payload = b"0123456789A";
        assert_eq!(payload.len(), 11);
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_stage_write(&mut client, block_id, 1001, STAGE_CREATE, 0, payload);
        let mut recovery = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_close_recovery_without_data(&mut recovery, block_id, 1002, 11);
        drop(client);
        drop(recovery);
        server.join().unwrap();
        drop(replicas);
        let reopened = crate::java_layout::JavaVolume::open(&sample.root).unwrap();
        let replica = reopened
            .replicas()
            .into_iter()
            .find(|replica| replica.block_id == block_id)
            .unwrap();
        assert_eq!(replica.generation, 1002);
        assert!(replica.meta.ends_with("blk_76293_1002.meta"));
        assert_eq!(fs::read(&replica.data).unwrap(), payload);
        crate::java_layout::verify_block(&replica.data, &replica.meta).unwrap();
        assert_eq!(fs::read(&sample.existing_data).unwrap(), before);
        assert_eq!(fs::read(&sample.existing_meta).unwrap(), before_meta);
        let _ = fs::remove_dir_all(&sample.root);
    }

    fn send_close_recovery_without_data(
        stream: &mut TcpStream,
        block: u64,
        generation: u64,
        kept: u64,
    ) {
        stream
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        stream.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let op = OpWriteBlockProto {
            header: hdfs_proto::vendor::hadoop::hdfs::ClientOperationHeaderProto {
                base_header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
                    block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                        pool_id: "BP".into(),
                        block_id: block,
                        generation_stamp: generation,
                        num_bytes: Some(kept),
                    },
                    token: None,
                    trace_info: None,
                },
                client_name: "test".into(),
            },
            targets: Vec::new(),
            source: None,
            stage: STAGE_CLOSE_RECOVERY,
            pipeline_size: 1,
            min_bytes_rcvd: kept,
            max_bytes_rcvd: kept,
            latest_generation_stamp: generation,
            requested_checksum: ChecksumProto {
                r#type: ChecksumTypeProto::ChecksumCrc32c as i32,
                bytes_per_checksum: 512,
            },
            caching_strategy: None,
            storage_type: None,
            target_storage_types: Vec::new(),
            allow_lazy_persist: None,
            pinning: None,
            target_pinnings: Vec::new(),
            storage_id: None,
            target_storage_ids: Vec::new(),
        };
        write_delimited(stream, &op.encode_to_vec()).unwrap();
        let status = read_response_status(stream).unwrap();
        assert_eq!(status, Status::Success as i32);
        let mut writer = PacketWriter::new(&mut *stream, ChecksumKind::Crc32c, 512).unwrap();
        writer.set_offset(kept);
        writer.finish(false).unwrap();
        let _ = read_ack(stream).unwrap();
    }

    #[test]
    fn append_honors_latest_generation_stamp() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-xceiver-gs2-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let before = fs::read(&sample.existing_data).unwrap();
        let before_meta = fs::read(&sample.existing_meta).unwrap();
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let metrics = DnMetrics::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let replicas_bg = replicas.clone();
        let metrics_bg = metrics.clone();
        let ident = identity();
        let server = thread::spawn(move || {
            let mut workers = Vec::new();
            for _ in 0..2 {
                let (sock, _) = listener.accept().unwrap();
                let replicas_bg = replicas_bg.clone();
                let metrics_bg = metrics_bg.clone();
                let ident = ident.clone();
                workers.push(thread::spawn(move || {
                    handle_connection(sock, &replicas_bg, &metrics_bg, &ident, 128 * 1024 * 1024);
                }));
            }
            for worker in workers {
                worker.join().unwrap();
            }
        });
        let block_id = 76_295u64;
        let original = b"0123456789A";
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_stage_write(&mut client, block_id, 1001, STAGE_CREATE, 0, original);
        let mut append = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_append(
            &mut append,
            block_id,
            1001,
            1007,
            original.len() as u64,
            b"-more",
        );
        drop(client);
        drop(append);
        server.join().unwrap();
        drop(replicas);
        let reopened = crate::java_layout::JavaVolume::open(&sample.root).unwrap();
        let replica = reopened
            .replicas()
            .into_iter()
            .find(|replica| replica.block_id == block_id)
            .unwrap();
        assert_eq!(replica.generation, 1007);
        assert!(replica.meta.ends_with("blk_76295_1007.meta"));
        assert!(!replica.meta.with_file_name("blk_76295_1001.meta").exists());
        assert_eq!(fs::read(&replica.data).unwrap(), b"0123456789A-more");
        crate::java_layout::verify_block(&replica.data, &replica.meta).unwrap();
        assert_eq!(fs::read(&sample.existing_data).unwrap(), before);
        assert_eq!(fs::read(&sample.existing_meta).unwrap(), before_meta);
        let _ = fs::remove_dir_all(&sample.root);
    }

    #[test]
    fn hsync_writes_rbw_meta_before_the_last_packet() {
        let dir =
            std::env::temp_dir().join(format!("hdfs-rs-xceiver-hsync-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let before = fs::read(&sample.existing_data).unwrap();
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let metrics = DnMetrics::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let replicas_bg = replicas.clone();
        let metrics_bg = metrics.clone();
        let ident = identity();
        let server = thread::spawn(move || {
            let (sock, _) = listener.accept().unwrap();
            handle_connection(sock, &replicas_bg, &metrics_bg, &ident, 128 * 1024 * 1024);
        });
        let block_id = 76_296u64;
        let payload = vec![b'x'; 3000];
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        client.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let op = OpWriteBlockProto {
            header: hdfs_proto::vendor::hadoop::hdfs::ClientOperationHeaderProto {
                base_header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
                    block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                        pool_id: "BP".into(),
                        block_id,
                        generation_stamp: 1001,
                        num_bytes: Some(payload.len() as u64),
                    },
                    token: None,
                    trace_info: None,
                },
                client_name: "test".into(),
            },
            targets: Vec::new(),
            source: None,
            stage: STAGE_CREATE,
            pipeline_size: 1,
            min_bytes_rcvd: 0,
            max_bytes_rcvd: payload.len() as u64,
            latest_generation_stamp: 1001,
            requested_checksum: ChecksumProto {
                r#type: ChecksumTypeProto::ChecksumCrc32c as i32,
                bytes_per_checksum: 512,
            },
            caching_strategy: None,
            storage_type: None,
            target_storage_types: Vec::new(),
            allow_lazy_persist: None,
            pinning: None,
            target_pinnings: Vec::new(),
            storage_id: None,
            target_storage_ids: Vec::new(),
        };
        write_delimited(&mut client, &op.encode_to_vec()).unwrap();
        assert_eq!(
            read_response_status(&mut client).unwrap(),
            Status::Success as i32
        );
        let mut writer = PacketWriter::new(&mut client, ChecksumKind::Crc32c, 512).unwrap();
        writer.write_synced(&payload).unwrap();
        let _ = read_ack(&mut client).unwrap();
        drop(client);
        server.join().unwrap();
        drop(replicas);
        let reopened = crate::java_layout::JavaVolume::open(&sample.root).unwrap();
        let replica = reopened
            .replicas()
            .into_iter()
            .find(|replica| replica.block_id == block_id)
            .unwrap();
        assert_eq!(replica.state, crate::java_layout::ReplicaState::Rbw);
        assert_eq!(replica.generation, 1001);
        assert_eq!(replica.length, 3000);
        assert!(replica.meta.ends_with("blk_76296_1001.meta"));
        assert_eq!(fs::read(&replica.data).unwrap(), payload);
        crate::java_layout::verify_block(&replica.data, &replica.meta).unwrap();
        assert_eq!(fs::read(&sample.existing_data).unwrap(), before);
        let _ = fs::remove_dir_all(&sample.root);
    }

    #[test]
    fn hflush_keeps_acked_bytes_without_sync() {
        let dir =
            std::env::temp_dir().join(format!("hdfs-rs-xceiver-hflush-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let before = fs::read(&sample.existing_data).unwrap();
        let before_meta = fs::read(&sample.existing_meta).unwrap();
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let metrics = DnMetrics::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let replicas_bg = replicas.clone();
        let metrics_bg = metrics.clone();
        let ident = identity();
        let server = thread::spawn(move || {
            let (sock, _) = listener.accept().unwrap();
            handle_connection(sock, &replicas_bg, &metrics_bg, &ident, 128 * 1024 * 1024);
        });
        let block_id = 76_297u64;
        let payload = b"hflush-only-no-hsync-0123456789";
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        client.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let op = OpWriteBlockProto {
            header: hdfs_proto::vendor::hadoop::hdfs::ClientOperationHeaderProto {
                base_header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
                    block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                        pool_id: "BP".into(),
                        block_id,
                        generation_stamp: 1001,
                        num_bytes: Some(payload.len() as u64),
                    },
                    token: None,
                    trace_info: None,
                },
                client_name: "test".into(),
            },
            targets: Vec::new(),
            source: None,
            stage: STAGE_CREATE,
            pipeline_size: 1,
            min_bytes_rcvd: 0,
            max_bytes_rcvd: payload.len() as u64,
            latest_generation_stamp: 1001,
            requested_checksum: ChecksumProto {
                r#type: ChecksumTypeProto::ChecksumCrc32c as i32,
                bytes_per_checksum: 512,
            },
            caching_strategy: None,
            storage_type: None,
            target_storage_types: Vec::new(),
            allow_lazy_persist: None,
            pinning: None,
            target_pinnings: Vec::new(),
            storage_id: None,
            target_storage_ids: Vec::new(),
        };
        write_delimited(&mut client, &op.encode_to_vec()).unwrap();
        assert_eq!(
            read_response_status(&mut client).unwrap(),
            Status::Success as i32
        );
        let mut writer = PacketWriter::new(&mut client, ChecksumKind::Crc32c, 512).unwrap();
        writer
            .write_from(&mut std::io::Cursor::new(payload.to_vec()))
            .unwrap();
        let _ = read_ack(&mut client).unwrap();
        drop(client);
        server.join().unwrap();
        drop(replicas);
        let reopened = crate::java_layout::JavaVolume::open(&sample.root).unwrap();
        let replica = reopened
            .replicas()
            .into_iter()
            .find(|replica| replica.block_id == block_id)
            .unwrap();
        assert_eq!(replica.state, crate::java_layout::ReplicaState::Rbw);
        assert_eq!(replica.generation, 1001);
        assert_eq!(replica.length, payload.len() as u64);
        assert_eq!(fs::read(&replica.data).unwrap(), payload);
        crate::java_layout::verify_block(&replica.data, &replica.meta).unwrap();
        assert_eq!(fs::read(&sample.existing_data).unwrap(), before);
        assert_eq!(fs::read(&sample.existing_meta).unwrap(), before_meta);
        let _ = fs::remove_dir_all(&sample.root);
    }

    #[test]
    fn second_hflush_continues_a_short_chunk() {
        let (sample, port, server) = serve_java("chunk", 1);
        let before = fs::read(&sample.existing_data).unwrap();
        let before_meta = fs::read(&sample.existing_meta).unwrap();
        let block_id = 76_300u64;
        let mut payload = vec![0u8; 600];
        for (index, byte) in payload.iter_mut().enumerate() {
            *byte = (index % 251) as u8;
        }
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let mut acks = client.try_clone().unwrap();
        begin_create(&mut client, block_id, 610);
        {
            let mut writer = PacketWriter::new(&mut client, ChecksumKind::Crc32c, 512).unwrap();
            writer
                .write_from(&mut std::io::Cursor::new(payload.clone()))
                .unwrap();
            writer.flush().unwrap();
            expect_success(&mut acks);
            let mut continued = payload[512..].to_vec();
            continued.extend_from_slice(&[9, 8, 7, 6, 5, 4, 3, 2, 1, 0]);
            writer.set_offset(512);
            writer
                .write_from(&mut std::io::Cursor::new(continued))
                .unwrap();
            writer.flush().unwrap();
            expect_success(&mut acks);
        }
        drop(acks);
        drop(client);
        server.join().unwrap();
        let reopened = crate::java_layout::JavaVolume::open(&sample.root).unwrap();
        let replica = reopened
            .replicas()
            .into_iter()
            .find(|replica| replica.block_id == block_id)
            .unwrap();
        payload.extend_from_slice(&[9, 8, 7, 6, 5, 4, 3, 2, 1, 0]);
        assert_eq!(replica.length, 610);
        assert_eq!(fs::read(&replica.data).unwrap(), payload);
        let meta = fs::read(&replica.meta).unwrap();
        let first = checksum_bytes(ChecksumKind::Crc32c, 512, &payload[..512]);
        assert_eq!(&meta[7..11], first.as_slice());
        crate::java_layout::verify_block(&replica.data, &replica.meta).unwrap();
        assert_eq!(meta_paths(&sample.root, block_id).len(), 1);
        assert_eq!(fs::read(&sample.existing_data).unwrap(), before);
        assert_eq!(fs::read(&sample.existing_meta).unwrap(), before_meta);
        let _ = fs::remove_dir_all(&sample.root);
    }

    #[test]
    fn resent_packet_and_close_finalize_one_meta() {
        let (sample, port, server) = serve_java("close", 1);
        let before = fs::read(&sample.existing_data).unwrap();
        let block_id = 76_301u64;
        let payload = vec![7u8; 600];
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let mut acks = client.try_clone().unwrap();
        begin_create(&mut client, block_id, 600);
        {
            let mut writer = PacketWriter::new(&mut client, ChecksumKind::Crc32c, 512).unwrap();
            writer
                .write_from(&mut std::io::Cursor::new(payload.clone()))
                .unwrap();
            writer.flush().unwrap();
            expect_success(&mut acks);
            let meta_after_flush = rbw_meta_bytes(&sample.root, block_id);
            writer.set_offset(0);
            writer
                .write_from(&mut std::io::Cursor::new(payload.clone()))
                .unwrap();
            writer.flush().unwrap();
            expect_success(&mut acks);
            assert_eq!(rbw_meta_bytes(&sample.root, block_id), meta_after_flush);
            writer.set_offset(512);
            writer
                .write_from(&mut std::io::Cursor::new(payload[512..].to_vec()))
                .unwrap();
            writer.flush().unwrap();
            expect_success(&mut acks);
            writer.set_offset(600);
            writer.finish(false).unwrap();
            writer.flush().unwrap();
            expect_success(&mut acks);
        }
        drop(acks);
        drop(client);
        server.join().unwrap();
        let reopened = crate::java_layout::JavaVolume::open(&sample.root).unwrap();
        let replica = reopened
            .replicas()
            .into_iter()
            .find(|replica| replica.block_id == block_id)
            .unwrap();
        assert_eq!(replica.state, crate::java_layout::ReplicaState::Finalized);
        assert_eq!(replica.generation, 1001);
        assert_eq!(replica.length, 600);
        assert_eq!(fs::read(&replica.data).unwrap(), payload);
        crate::java_layout::verify_block(&replica.data, &replica.meta).unwrap();
        assert_eq!(meta_paths(&sample.root, block_id).len(), 1);
        assert_eq!(fs::read(&sample.existing_data).unwrap(), before);
        let _ = fs::remove_dir_all(&sample.root);
    }

    #[test]
    fn streaming_recovery_replaces_the_previous_meta() {
        let (sample, port, server) = serve_java("recover-meta", 2);
        let before = fs::read(&sample.existing_data).unwrap();
        let before_meta = fs::read(&sample.existing_meta).unwrap();
        let block_id = 76_302u64;
        let mut payload = vec![0u8; 1200];
        for (index, byte) in payload.iter_mut().enumerate() {
            *byte = (index % 251) as u8;
        }
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let mut acks = client.try_clone().unwrap();
        begin_create(&mut client, block_id, payload.len() as u64);
        {
            let mut writer = PacketWriter::new(&mut client, ChecksumKind::Crc32c, 512).unwrap();
            writer
                .write_from(&mut std::io::Cursor::new(payload.clone()))
                .unwrap();
            writer.flush().unwrap();
            expect_success(&mut acks);
        }
        drop(acks);
        drop(client);

        let mut recovery = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_stage_write(
            &mut recovery,
            block_id,
            1002,
            STAGE_STREAMING_RECOVERY,
            600,
            &payload[..600],
        );
        drop(recovery);
        server.join().unwrap();
        let reopened = crate::java_layout::JavaVolume::open(&sample.root).unwrap();
        let replica = reopened
            .replicas()
            .into_iter()
            .find(|replica| replica.block_id == block_id)
            .unwrap();
        assert_eq!(replica.state, crate::java_layout::ReplicaState::Finalized);
        assert_eq!(replica.generation, 1002);
        assert_eq!(fs::read(&replica.data).unwrap(), &payload[..600]);
        crate::java_layout::verify_block(&replica.data, &replica.meta).unwrap();
        let metas = meta_paths(&sample.root, block_id);
        assert_eq!(metas.len(), 1, "meta files: {metas:?}");
        assert!(metas[0].ends_with("blk_76302_1002.meta"));
        assert_eq!(fs::read(&sample.existing_data).unwrap(), before);
        assert_eq!(fs::read(&sample.existing_meta).unwrap(), before_meta);
        let _ = fs::remove_dir_all(&sample.root);
    }

    fn serve_java(
        name: &str,
        conns: usize,
    ) -> (
        crate::java_layout::SampleVolume,
        u16,
        thread::JoinHandle<()>,
    ) {
        let dir =
            std::env::temp_dir().join(format!("hdfs-rs-{name}-{}-{}", std::process::id(), conns));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let metrics = DnMetrics::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let ident = identity();
        let server = thread::spawn(move || {
            let mut workers = Vec::new();
            for _ in 0..conns {
                let (sock, _) = listener.accept().unwrap();
                let replicas = replicas.clone();
                let metrics = metrics.clone();
                let ident = ident.clone();
                workers.push(thread::spawn(move || {
                    handle_connection(sock, &replicas, &metrics, &ident, 128 * 1024 * 1024);
                }));
            }
            for worker in workers {
                worker.join().unwrap();
            }
        });
        (sample, port, server)
    }

    fn begin_create(stream: &mut TcpStream, block: u64, len: u64) {
        stream
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        stream.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let mut op = write_op(block, STAGE_CREATE, len);
        op.max_bytes_rcvd = len;
        write_delimited(stream, &op.encode_to_vec()).unwrap();
        assert_eq!(
            read_response_status(stream).unwrap(),
            Status::Success as i32
        );
    }

    fn expect_success(stream: &mut TcpStream) {
        let ack = read_ack(stream).unwrap();
        assert_eq!(ack.reply[0], Status::Success as i32);
    }

    fn rbw_meta_bytes(root: &std::path::Path, block_id: u64) -> Vec<u8> {
        meta_paths(root, block_id)
            .into_iter()
            .find(|path| path.components().any(|part| part.as_os_str() == "rbw"))
            .map(|path| fs::read(path).unwrap())
            .unwrap_or_default()
    }

    fn meta_paths(root: &std::path::Path, block_id: u64) -> Vec<std::path::PathBuf> {
        let prefix = format!("blk_{block_id}_");
        let mut found = Vec::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(dir) = stack.pop() {
            let Ok(entries) = fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                    continue;
                }
                let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                    continue;
                };
                if name.starts_with(&prefix) && name.ends_with(".meta") {
                    found.push(path);
                }
            }
        }
        found
    }

    fn send_append(
        stream: &mut TcpStream,
        block: u64,
        header_stamp: u64,
        latest_stamp: u64,
        kept: u64,
        extra: &[u8],
    ) {
        stream
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        stream.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let op = OpWriteBlockProto {
            header: hdfs_proto::vendor::hadoop::hdfs::ClientOperationHeaderProto {
                base_header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
                    block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                        pool_id: "BP".into(),
                        block_id: block,
                        generation_stamp: header_stamp,
                        num_bytes: Some(kept + extra.len() as u64),
                    },
                    token: None,
                    trace_info: None,
                },
                client_name: "test".into(),
            },
            targets: Vec::new(),
            source: None,
            stage: STAGE_APPEND,
            pipeline_size: 1,
            min_bytes_rcvd: kept,
            max_bytes_rcvd: kept + extra.len() as u64,
            latest_generation_stamp: latest_stamp,
            requested_checksum: ChecksumProto {
                r#type: ChecksumTypeProto::ChecksumCrc32c as i32,
                bytes_per_checksum: 512,
            },
            caching_strategy: None,
            storage_type: None,
            target_storage_types: Vec::new(),
            allow_lazy_persist: None,
            pinning: None,
            target_pinnings: Vec::new(),
            storage_id: None,
            target_storage_ids: Vec::new(),
        };
        write_delimited(stream, &op.encode_to_vec()).unwrap();
        let status = read_response_status(stream).unwrap();
        assert_eq!(status, Status::Success as i32);
        let mut writer = PacketWriter::new(&mut *stream, ChecksumKind::Crc32c, 512).unwrap();
        writer.set_offset(kept);
        writer
            .write_from(&mut std::io::Cursor::new(extra.to_vec()))
            .unwrap();
        writer.finish(false).unwrap();
        let _ = read_ack(stream).unwrap();
        let _ = read_ack(stream).unwrap();
    }

    fn send_write(stream: &mut TcpStream, block: u64, data: &[u8]) {
        send_stage_write(stream, block, 1001, STAGE_CREATE, 0, data);
    }

    fn send_stage_write(
        stream: &mut TcpStream,
        block: u64,
        generation: u64,
        stage: i32,
        min_bytes_rcvd: u64,
        data: &[u8],
    ) {
        stream
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        stream.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let op = OpWriteBlockProto {
            header: hdfs_proto::vendor::hadoop::hdfs::ClientOperationHeaderProto {
                base_header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
                    block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                        pool_id: "BP".into(),
                        block_id: block,
                        generation_stamp: generation,
                        num_bytes: Some(data.len() as u64),
                    },
                    token: None,
                    trace_info: None,
                },
                client_name: "test".into(),
            },
            targets: Vec::new(),
            source: None,
            stage,
            pipeline_size: 1,
            min_bytes_rcvd,
            max_bytes_rcvd: data.len() as u64,
            latest_generation_stamp: generation,
            requested_checksum: ChecksumProto {
                r#type: ChecksumTypeProto::ChecksumCrc32c as i32,
                bytes_per_checksum: 512,
            },
            caching_strategy: None,
            storage_type: None,
            target_storage_types: Vec::new(),
            allow_lazy_persist: None,
            pinning: None,
            target_pinnings: Vec::new(),
            storage_id: None,
            target_storage_ids: Vec::new(),
        };
        write_delimited(stream, &op.encode_to_vec()).unwrap();
        let status = read_response_status(stream).unwrap();
        assert_eq!(status, Status::Success as i32);
        let mut writer = PacketWriter::new(&mut *stream, ChecksumKind::Crc32c, 512).unwrap();
        writer
            .write_from(&mut std::io::Cursor::new(data.to_vec()))
            .unwrap();
        writer.finish(false).unwrap();
        // acks: one for data, one for the empty last packet
        let _ = read_ack(stream).unwrap();
        let _ = read_ack(stream).unwrap();
    }

    fn send_read(stream: &mut TcpStream, block: u64, len: u64) -> Vec<u8> {
        send_read_again(stream, block, len)
    }

    fn send_read_again(stream: &mut TcpStream, block: u64, len: u64) -> Vec<u8> {
        stream
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        stream.write_all(&[OP_READ_BLOCK]).unwrap();
        let op = OpReadBlockProto {
            header: hdfs_proto::vendor::hadoop::hdfs::ClientOperationHeaderProto {
                base_header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
                    block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                        pool_id: "BP".into(),
                        block_id: block,
                        generation_stamp: 1001,
                        num_bytes: Some(len),
                    },
                    token: None,
                    trace_info: None,
                },
                client_name: "test".into(),
            },
            offset: 0,
            len,
            send_checksums: Some(true),
            caching_strategy: None,
        };
        write_delimited(stream, &op.encode_to_vec()).unwrap();
        let bytes = read_delimited(stream).unwrap();
        let resp = BlockOpResponseProto::decode(bytes.as_slice()).unwrap();
        assert_eq!(resp.status, Status::Success as i32);
        let mut reader = PacketReader::new(&mut *stream, ChecksumKind::Crc32c, 512).unwrap();
        let mut out = Vec::new();
        while let Some(packet) = reader.read_packet().unwrap() {
            out.extend_from_slice(packet.data());
            if packet.last_in_block {
                break;
            }
        }
        out
    }

    fn serve_concurrent(dir: &std::path::Path) -> u16 {
        serve_secured(dir, None, None).0
    }

    fn serve_secured(
        dir: &std::path::Path,
        transfer: Option<hdfs_pqe::TransferSecurity>,
        keys: Option<hdfs_proto::vendor::hadoop::hdfs::ExportedBlockKeysProto>,
    ) -> (u16, ReplicaSet) {
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C");
        let replicas = ReplicaSet::new(storage);
        if let Some(transfer) = transfer {
            replicas.set_transfer_security(transfer);
        }
        if let Some(keys) = keys {
            replicas.install_block_keys(&keys);
        }
        let metrics = DnMetrics::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let ident = identity();
        let serving = replicas.clone();
        thread::spawn(move || {
            for incoming in listener.incoming() {
                let Ok(sock) = incoming else {
                    continue;
                };
                let replicas = serving.clone();
                let metrics = metrics.clone();
                let ident = ident.clone();
                thread::spawn(move || {
                    handle_connection(sock, &replicas, &metrics, &ident, 128 * 1024 * 1024);
                });
            }
        });
        (port, replicas)
    }

    fn serve_n(dir: &std::path::Path, n: usize) -> u16 {
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C");
        let replicas = ReplicaSet::new(storage);
        let metrics = DnMetrics::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let ident = identity();
        thread::spawn(move || {
            for _ in 0..n {
                let (sock, _) = listener.accept().unwrap();
                let replicas = replicas.clone();
                let metrics = metrics.clone();
                let ident = ident.clone();
                thread::spawn(move || {
                    handle_connection(sock, &replicas, &metrics, &ident, 128 * 1024 * 1024);
                });
            }
        });
        port
    }

    #[test]
    fn recovery_keeps_acked_bytes() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-recover-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let port = serve_n(&dir, 2);
        let mut first = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_write(&mut first, 3, b"hello-");
        drop(first);
        let mut second = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_at(&mut second, 3, 3, 6, b"block");
        let stored = fs::read(dir.join("blocks").join("3")).unwrap();
        assert_eq!(stored, b"hello-block");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn stale_recovery_does_not_truncate_a_newer_replica() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-stale-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let port = serve_n(&dir, 2);
        let mut first = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_write(&mut first, 3, b"hello-");
        drop(first);
        let mut second = TcpStream::connect(("127.0.0.1", port)).unwrap();
        second
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        second.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let mut op = write_op(3, 3, 0);
        op.header.base_header.block.generation_stamp = 1000;
        op.latest_generation_stamp = 1000;
        op.min_bytes_rcvd = 0;
        write_delimited(&mut second, &op.encode_to_vec()).unwrap();
        let status = read_response_status(&mut second).unwrap();
        assert_ne!(status, Status::Success as i32);
        assert_eq!(fs::read(dir.join("blocks").join("3")).unwrap(), b"hello-");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn huge_offset_is_rejected() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-sparse-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let port = serve_n(&dir, 1);
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        client.write_all(&[OP_WRITE_BLOCK]).unwrap();
        // stage CREATE, then a packet at 1 TiB
        let op = write_op(4, 6, 0);
        write_delimited(&mut client, &op.encode_to_vec()).unwrap();
        assert_eq!(
            read_response_status(&mut client).unwrap(),
            Status::Success as i32
        );
        let mut writer = PacketWriter::new(&mut client, ChecksumKind::Crc32c, 512).unwrap();
        writer.set_offset(1 << 40);
        writer
            .write_from(&mut std::io::Cursor::new(b"x".to_vec()))
            .unwrap();
        let ack = read_ack(&mut client).unwrap();
        assert_eq!(ack.reply[0], Status::Error as i32);
        let rbw = dir.join("rbw").join("4");
        if rbw.exists() {
            assert!(fs::metadata(&rbw).unwrap().len() < 1024);
        }
        let _ = fs::remove_dir_all(&dir);
    }

    fn send_at(stream: &mut TcpStream, block: u64, stage: i32, offset: u64, data: &[u8]) {
        stream
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        stream.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let mut op = write_op(block, stage, offset);
        op.min_bytes_rcvd = offset;
        write_delimited(stream, &op.encode_to_vec()).unwrap();
        assert_eq!(
            read_response_status(stream).unwrap(),
            Status::Success as i32
        );
        let mut writer = PacketWriter::new(&mut *stream, ChecksumKind::Crc32c, 512).unwrap();
        writer.set_offset(offset);
        writer
            .write_from(&mut std::io::Cursor::new(data.to_vec()))
            .unwrap();
        writer.finish(false).unwrap();
        let _ = read_ack(stream).unwrap();
        let _ = read_ack(stream).unwrap();
    }

    fn write_op(block: u64, stage: i32, len: u64) -> OpWriteBlockProto {
        OpWriteBlockProto {
            header: hdfs_proto::vendor::hadoop::hdfs::ClientOperationHeaderProto {
                base_header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
                    block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                        pool_id: "BP".into(),
                        block_id: block,
                        generation_stamp: 1001,
                        num_bytes: Some(len),
                    },
                    token: None,
                    trace_info: None,
                },
                client_name: "test".into(),
            },
            targets: Vec::new(),
            source: None,
            stage,
            pipeline_size: 1,
            min_bytes_rcvd: 0,
            max_bytes_rcvd: 0,
            latest_generation_stamp: 1001,
            requested_checksum: ChecksumProto {
                r#type: ChecksumTypeProto::ChecksumCrc32c as i32,
                bytes_per_checksum: 512,
            },
            caching_strategy: None,
            storage_type: None,
            target_storage_types: Vec::new(),
            allow_lazy_persist: None,
            pinning: None,
            target_pinnings: Vec::new(),
            storage_id: None,
            target_storage_ids: Vec::new(),
        }
    }

    #[test]
    fn append_does_not_keep_another_pools_prefix() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-pool-append-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("rbw")).unwrap();
        let bytes = b"pool-a-bytes";
        fs::write(dir.join("rbw").join("4"), bytes).unwrap();
        crate::replica::write_sidecar(
            &dir.join("rbw").join("4.chk"),
            &crate::replica::Sidecar {
                generation: 10,
                kind: ChecksumKind::Crc32c,
                bpc: 512,
                len: bytes.len() as u64,
                crcs: checksum_bytes(ChecksumKind::Crc32c, 512, bytes),
                crc_base: 0,
                block_pool_id: "BP-a".into(),
            },
        )
        .unwrap();
        let before = fs::read(dir.join("rbw").join("4.chk")).unwrap();
        let port = serve_n(&dir, 1);
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        client.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let mut op = write_op(4, STAGE_APPEND, 0);
        op.header.base_header.block.pool_id = "BP-b".into();
        op.latest_generation_stamp = 11;
        write_delimited(&mut client, &op.encode_to_vec()).unwrap();
        assert_ne!(
            read_response_status(&mut client).unwrap(),
            Status::Success as i32
        );
        assert_eq!(fs::read(dir.join("rbw").join("4")).unwrap(), bytes);
        assert_eq!(fs::read(dir.join("rbw").join("4.chk")).unwrap(), before);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn block_checksum_matches_md5_of_the_chunk_crcs() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-sum-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let port = serve_n(&dir, 3);
        let data = b"hello-block";
        let mut writer = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_write(&mut writer, 9, data);
        drop(writer);

        let md5_sum = ask_checksum(
            &port,
            9,
            data.len() as u64,
            BlockChecksumTypeProto::Md5crc as i32,
        );
        let expect = md5(&checksum_bytes(ChecksumKind::Crc32c, 512, data));
        assert_eq!(md5_sum.bytes_per_crc, 512);
        assert_eq!(md5_sum.crc_per_block, 1);
        assert_eq!(md5_sum.block_checksum, expect);

        let composite = ask_checksum(
            &port,
            9,
            data.len() as u64,
            BlockChecksumTypeProto::CompositeCrc as i32,
        );
        assert_eq!(
            composite.block_checksum,
            ChecksumKind::Crc32c.of_chunk(data).to_be_bytes()
        );
        let _ = fs::remove_dir_all(&dir);
    }

    fn ask_checksum(
        port: &u16,
        block: u64,
        len: u64,
        checksum_type: i32,
    ) -> OpBlockChecksumResponseProto {
        let mut stream = TcpStream::connect(("127.0.0.1", *port)).unwrap();
        stream
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        stream.write_all(&[OP_BLOCK_CHECKSUM]).unwrap();
        let op = OpBlockChecksumProto {
            header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
                block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                    pool_id: "BP".into(),
                    block_id: block,
                    generation_stamp: 1001,
                    num_bytes: Some(len),
                },
                token: None,
                trace_info: None,
            },
            block_checksum_options: Some(BlockChecksumOptionsProto {
                block_checksum_type: Some(checksum_type),
                stripe_length: None,
            }),
        };
        write_delimited(&mut stream, &op.encode_to_vec()).unwrap();
        let bytes = read_delimited(&mut stream).unwrap();
        let resp = BlockOpResponseProto::decode(bytes.as_slice()).unwrap();
        assert_eq!(resp.status, Status::Success as i32);
        resp.checksum_response.unwrap()
    }

    #[test]
    fn concurrent_streams_write_crc32c_meta_without_quadratic_rewrite() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-stream-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let metrics = DnMetrics::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let ident = identity();
        thread::spawn(move || {
            for incoming in listener.incoming() {
                let Ok(sock) = incoming else {
                    continue;
                };
                let replicas = replicas.clone();
                let metrics = metrics.clone();
                let ident = ident.clone();
                thread::spawn(move || {
                    handle_connection(sock, &replicas, &metrics, &ident, 128 * 1024 * 1024);
                });
            }
        });
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dn".into(),
            xfer_port: u32::from(port),
            info_port: 0,
            ipc_port: 0,
        };
        let streams = 4usize;
        let block_len = 32 * 1024 * 1024usize;
        let pool_id = sample.pool_id.clone();
        let started = std::time::Instant::now();
        let mut joins = Vec::new();
        for index in 0..streams {
            let node = node.clone();
            let pool_id = pool_id.clone();
            joins.push(thread::spawn(move || {
                let block_id = 80_000 + index as u64;
                let mut payload = vec![0u8; block_len];
                for (offset, byte) in payload.iter_mut().enumerate() {
                    *byte = ((offset + index) % 251) as u8;
                }
                client_write_block(
                    "hdfs-rs",
                    &pool_id,
                    block_id,
                    1001,
                    512,
                    std::slice::from_ref(&node),
                    &payload,
                )
                .unwrap();
                let got = client_read_block(
                    "hdfs-rs",
                    &pool_id,
                    block_id,
                    1001,
                    std::slice::from_ref(&node),
                    0,
                    block_len as u64,
                )
                .unwrap();
                assert_eq!(got, payload);
                (block_id, payload)
            }));
        }
        let mut written = Vec::new();
        for join in joins {
            written.push(join.join().unwrap());
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_secs(45),
            "concurrent 32 MiB streams took {elapsed:?}; per-packet meta rewrite or fsync is still on the hot path"
        );
        for (block_id, payload) in written {
            let (outer, inner) = crate::java_layout::subdir_indexes(block_id, -58).unwrap();
            let data = sample
                .root
                .join("current")
                .join(&sample.pool_id)
                .join("current")
                .join("finalized")
                .join(format!("subdir{outer}"))
                .join(format!("subdir{inner}"))
                .join(format!("blk_{block_id}"));
            let meta = data.with_file_name(format!("blk_{block_id}_1001.meta"));
            let bytes = fs::read(&meta).unwrap();
            assert!(bytes.len() >= 7, "meta header missing for {block_id}");
            assert_eq!(&bytes[0..2], &1i16.to_be_bytes());
            assert_eq!(bytes[2], 2, "CRC32C type id");
            assert_eq!(&bytes[3..7], &512u32.to_be_bytes());
            let chunks = payload.len().div_ceil(512);
            assert_eq!(bytes.len(), 7 + chunks * 4);
            crate::java_layout::verify_block(&data, &meta).unwrap();
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn restart_reads_native_replica_after_partial_java_version() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-restart-read-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("blocks")).unwrap();
        let block_id = 91u64;
        let payload = vec![0x3c; 2 * 1024 * 1024];
        let port = serve_concurrent(&dir);
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dn".into(),
            xfer_port: u32::from(port),
            info_port: 0,
            ipc_port: 0,
        };
        client_write_block(
            "hdfs-rs",
            "BP-restart",
            block_id,
            1001,
            512,
            std::slice::from_ref(&node),
            &payload,
        )
        .unwrap();
        // A partial adoption writes VERSION before every native replica has a
        // blk_ hard link. Restart then opens the volume as Java layout.
        fs::create_dir_all(dir.join("current").join("BP-restart").join("current")).unwrap();
        fs::write(
            dir.join("current").join("VERSION"),
            "storageType=DATA_NODE\nclusterID=CID\ncTime=1\nlayoutVersion=-57\nstorageID=DS\ndatanodeUuid=dn\n",
        )
        .unwrap();
        fs::write(
            dir.join("current")
                .join("BP-restart")
                .join("current")
                .join("VERSION"),
            "namespaceID=1\ncTime=1\nlayoutVersion=-57\nblockpoolID=BP-restart\n",
        )
        .unwrap();
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        assert!(storage.is_java());
        let replicas = ReplicaSet::new(storage);
        let metrics = DnMetrics::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let restart_port = listener.local_addr().unwrap().port();
        let ident = identity();
        thread::spawn(move || {
            let (sock, _) = listener.accept().unwrap();
            handle_connection(sock, &replicas, &metrics, &ident, 128 * 1024 * 1024);
        });
        let restarted = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dn".into(),
            xfer_port: u32::from(restart_port),
            info_port: 0,
            ipc_port: 0,
        };
        let got = client_read_block(
            "hdfs-rs",
            "BP-restart",
            block_id,
            1001,
            std::slice::from_ref(&restarted),
            0,
            payload.len() as u64,
        )
        .unwrap();
        assert_eq!(got, payload);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn sequential_finalize_meta_matches_the_block_without_a_rebuild() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-seq-meta-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let port = serve_concurrent(&dir);
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dn".into(),
            xfer_port: u32::from(port),
            info_port: 0,
            ipc_port: 0,
        };
        let mut payload = vec![0u8; 1500];
        for (index, byte) in payload.iter_mut().enumerate() {
            *byte = (index % 251) as u8;
        }
        let before = REPLICA_CHECKSUM_REUSES.load(Ordering::Relaxed);
        client_write_block(
            "hdfs-rs",
            "BP",
            42,
            1001,
            512,
            std::slice::from_ref(&node),
            &payload,
        )
        .unwrap();
        let after = REPLICA_CHECKSUM_REUSES.load(Ordering::Relaxed);
        let data = dir.join("blocks").join("42");
        let meta = dir.join("blocks").join("42.chk");
        let stored = crate::replica::read_sidecar(&meta).unwrap();
        assert_eq!(
            stored.crcs,
            checksum_bytes(ChecksumKind::Crc32c, 512, &payload)
        );
        assert_eq!(fs::read(&data).unwrap(), payload);
        assert!(
            after > before,
            "sequential finalize rebuilt checksums instead of reusing packet CRCs"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn append_unaligned_reuses_meta_and_moves_finalized_in_place() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-append-fast-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let port = serve_concurrent(&dir);
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dn".into(),
            xfer_port: u32::from(port),
            info_port: 0,
            ipc_port: 0,
        };
        let initial: Vec<u8> = (0..(4096 + 1000)).map(|i| ((i * 31) % 251) as u8).collect();
        client_write_block(
            "hdfs-rs",
            "BP",
            43,
            1001,
            512,
            std::slice::from_ref(&node),
            &initial,
        )
        .unwrap();
        let data = dir.join("blocks").join("43");
        let meta = dir.join("blocks").join("43.chk");
        let ino_before = fs::metadata(&data).unwrap().ino();

        let extra: Vec<u8> = (0..(65_536 + 500))
            .map(|i| ((i * 17 + 7) % 251) as u8)
            .collect();
        let reuses_before = REPLICA_CHECKSUM_REUSES.load(Ordering::Relaxed);
        let refreshes_before = REPLICA_CHECKSUM_REFRESHES.load(Ordering::Relaxed);
        client_append_block(
            "hdfs-rs",
            "BP",
            43,
            1002,
            512,
            std::slice::from_ref(&node),
            initial.len() as u64,
            &extra,
        )
        .unwrap();
        let reuses_after = REPLICA_CHECKSUM_REUSES.load(Ordering::Relaxed);
        let refreshes_after = REPLICA_CHECKSUM_REFRESHES.load(Ordering::Relaxed);

        let mut expected = initial.clone();
        expected.extend_from_slice(&extra);
        assert_eq!(fs::read(&data).unwrap(), expected);
        let stored = crate::replica::read_sidecar(&meta).unwrap();
        assert_eq!(
            stored.crcs,
            checksum_bytes(ChecksumKind::Crc32c, 512, &expected)
        );
        assert_eq!(
            fs::metadata(&data).unwrap().ino(),
            ino_before,
            "nlink == 1 append should rename finalized block in place without copying"
        );
        assert!(
            reuses_after > reuses_before,
            "append finalize should reuse incremental checksums"
        );
        assert_eq!(
            refreshes_after, refreshes_before,
            "append finalize should not re-read the whole block to rebuild checksums"
        );

        // Hard-linked block (nlink > 1) must copy-on-write so the link stays intact.
        let snapshot_link = dir.join("snapshot-43");
        fs::hard_link(&data, &snapshot_link).unwrap();
        let tail: Vec<u8> = (0..2048).map(|i| ((i * 13 + 3) % 251) as u8).collect();
        client_append_block(
            "hdfs-rs",
            "BP",
            43,
            1003,
            512,
            std::slice::from_ref(&node),
            expected.len() as u64,
            &tail,
        )
        .unwrap();
        assert_eq!(fs::read(&snapshot_link).unwrap(), expected);
        expected.extend_from_slice(&tail);
        assert_eq!(fs::read(&data).unwrap(), expected);
        assert_ne!(
            fs::metadata(&data).unwrap().ino(),
            ino_before,
            "hard-linked block must copy-on-write on append"
        );
        let stored = crate::replica::read_sidecar(&meta).unwrap();
        assert_eq!(
            stored.crcs,
            checksum_bytes(ChecksumKind::Crc32c, 512, &expected)
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn recovery_and_partial_chunk_writes_keep_valid_meta() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-partial-meta-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let port = serve_n(&dir, 2);
        let mut first = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_write(&mut first, 7, b"hello-");
        drop(first);
        let mut second = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_at(&mut second, 7, STAGE_STREAMING_RECOVERY, 6, b"world");
        let data = dir.join("blocks").join("7");
        let meta = dir.join("blocks").join("7.chk");
        let stored = crate::replica::read_sidecar(&meta).unwrap();
        assert_eq!(fs::read(&data).unwrap(), b"hello-world");
        assert_eq!(
            stored.crcs,
            checksum_bytes(ChecksumKind::Crc32c, 512, b"hello-world")
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_block_uses_stored_checksums_from_unaligned_offsets() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-unaligned-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let port = serve_concurrent(&dir);
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dn".into(),
            xfer_port: u32::from(port),
            info_port: 0,
            ipc_port: 0,
        };
        let payload: Vec<u8> = (0..2000).map(|i| (i % 251) as u8).collect();
        client_write_block(
            "hdfs-rs",
            "BP",
            8,
            1001,
            512,
            std::slice::from_ref(&node),
            &payload,
        )
        .unwrap();
        let got = client_read_block(
            "hdfs-rs",
            "BP",
            8,
            1001,
            std::slice::from_ref(&node),
            100,
            50,
        )
        .unwrap();
        assert_eq!(got, payload[100..150]);
        let missing = client_read_block(
            "hdfs-rs",
            "BP",
            99,
            1001,
            std::slice::from_ref(&node),
            0,
            10,
        );
        assert!(missing.is_err());
        let data_path = dir.join("blocks").join("8");
        let mut bytes = fs::read(&data_path).unwrap();
        bytes[120] ^= 0xff;
        fs::write(&data_path, &bytes).unwrap();
        // A full read sends the stored chunk CRCs. The client rejects the
        // corrupt payload. The DataNode does not re-hash the replica first.
        let corrupt = client_read_block(
            "hdfs-rs",
            "BP",
            8,
            1001,
            std::slice::from_ref(&node),
            0,
            payload.len() as u64,
        );
        assert!(corrupt.is_err(), "corrupt replica must not return bytes");
        let meta_path = dir.join("blocks").join("8.chk");
        fs::write(
            &meta_path,
            b"gen=1001\nchecksum=CRC32C\nbpc=512\nlen=2000\npool=BP\ncrcs=\n",
        )
        .unwrap();
        let truncated =
            client_read_block("hdfs-rs", "BP", 8, 1001, std::slice::from_ref(&node), 0, 50);
        assert!(truncated.is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    #[ignore = "manual 128 MiB throughput measurement"]
    fn measure_128mib_write_read_throughput() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-128mib-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let port = serve_concurrent(&dir);
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dn".into(),
            xfer_port: u32::from(port),
            info_port: 0,
            ipc_port: 0,
        };
        let payload = vec![0x5au8; 128 * 1024 * 1024];
        let write_started = std::time::Instant::now();
        client_write_block(
            "hdfs-rs",
            "BP",
            128_001,
            1001,
            512,
            std::slice::from_ref(&node),
            &payload,
        )
        .unwrap();
        let write_elapsed = write_started.elapsed();
        let read_started = std::time::Instant::now();
        let got = client_read_block(
            "hdfs-rs",
            "BP",
            128_001,
            1001,
            std::slice::from_ref(&node),
            0,
            payload.len() as u64,
        )
        .unwrap();
        let read_elapsed = read_started.elapsed();
        assert_eq!(got, payload);
        let mib = payload.len() as f64 / (1024.0 * 1024.0);
        eprintln!(
            "128MiB write {:.1} MiB/s ({write_elapsed:?}); read {:.1} MiB/s ({read_elapsed:?})",
            mib / write_elapsed.as_secs_f64(),
            mib / read_elapsed.as_secs_f64()
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn synconclose_and_transferto_follow_hadoop_defaults() {
        let defaults = XceiverConfig::from_extra(&std::collections::BTreeMap::new());
        assert!(!defaults.sync_on_close);
        assert!(defaults.transfer_to_allowed);
        let mut extra = std::collections::BTreeMap::new();
        extra.insert("dfs.datanode.synconclose".into(), "true".into());
        extra.insert("dfs.datanode.transferTo.allowed".into(), "false".into());
        let parsed = XceiverConfig::from_extra(&extra);
        assert!(parsed.sync_on_close);
        assert!(!parsed.transfer_to_allowed);
        assert!(!should_sync_replica(false, true, false));
        assert!(should_sync_replica(false, true, true));
        assert!(should_sync_replica(true, false, false));
        assert!(should_sync_replica(true, true, false));
        assert!(!should_sync_replica(false, false, true));
    }

    fn serve_with_config(dir: &std::path::Path, config: XceiverConfig) -> u16 {
        serve_with_block_size(dir, config, 128 * 1024 * 1024)
    }

    fn serve_with_block_size(dir: &std::path::Path, config: XceiverConfig, block_size: u64) -> u16 {
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C");
        let replicas = ReplicaSet::new(storage);
        let metrics = DnMetrics::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let ident = identity();
        thread::spawn(move || {
            for incoming in listener.incoming() {
                let Ok(sock) = incoming else {
                    continue;
                };
                let replicas = replicas.clone();
                let metrics = metrics.clone();
                let ident = ident.clone();
                thread::spawn(move || {
                    handle_connection_with_config(
                        sock, &replicas, &metrics, &ident, block_size, config,
                    );
                });
            }
        });
        port
    }

    fn read_raw_packets(
        stream: &mut TcpStream,
        block: u64,
        offset: u64,
        len: u64,
        send_checksums: bool,
    ) -> (Vec<u8>, Vec<u8>) {
        stream
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        stream.write_all(&[OP_READ_BLOCK]).unwrap();
        let op = OpReadBlockProto {
            header: hdfs_proto::vendor::hadoop::hdfs::ClientOperationHeaderProto {
                base_header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
                    block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                        pool_id: "BP".into(),
                        block_id: block,
                        generation_stamp: 1001,
                        num_bytes: Some(len),
                    },
                    token: None,
                    trace_info: None,
                },
                client_name: "test".into(),
            },
            offset,
            len,
            send_checksums: Some(send_checksums),
            caching_strategy: None,
        };
        write_delimited(stream, &op.encode_to_vec()).unwrap();
        let bytes = read_delimited(stream).unwrap();
        let resp = BlockOpResponseProto::decode(bytes.as_slice()).unwrap();
        assert_eq!(resp.status, Status::Success as i32);
        let kind = if send_checksums {
            ChecksumKind::Crc32c
        } else {
            ChecksumKind::Null
        };
        let mut reader = PacketReader::new(&mut *stream, kind, 512).unwrap();
        let mut wire = Vec::new();
        let mut payload = Vec::new();
        while let Some(packet) = reader.read_packet().unwrap() {
            if send_checksums {
                reader.verify_packet(&packet).unwrap();
            }
            wire.extend_from_slice(&packet.wire);
            payload.extend_from_slice(packet.data());
            if packet.last_in_block {
                assert!(packet.data().is_empty());
                break;
            }
        }
        (wire, payload)
    }

    #[test]
    fn native_multi_packet_write_flushes_chk_on_hflush_hsync_and_finalize() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-chk-flush-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let port = serve_concurrent(&dir);
        let payload: Vec<u8> = (0..70_000).map(|i| (i % 251) as u8).collect();

        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        client.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let op = write_op(21, STAGE_CREATE, payload.len() as u64);
        write_delimited(&mut client, &op.encode_to_vec()).unwrap();
        assert_eq!(
            read_response_status(&mut client).unwrap(),
            Status::Success as i32
        );
        let mut acks = client.try_clone().unwrap();
        let mut writer = PacketWriter::new(&mut client, ChecksumKind::Crc32c, 512).unwrap();
        writer
            .write_from(&mut std::io::Cursor::new(payload[..65_536].to_vec()))
            .unwrap();
        writer.flush().unwrap();
        expect_success(&mut acks);
        let after_first = crate::replica::read_sidecar(&dir.join("rbw").join("21.chk")).unwrap();
        assert_eq!(
            after_first.len, 0,
            "hflush packets do not set syncBlock; checksums stay staged until sync, close, or the flush threshold"
        );
        writer.set_offset(65_536);
        writer
            .write_from(&mut std::io::Cursor::new(payload[65_536..].to_vec()))
            .unwrap();
        writer.flush().unwrap();
        expect_success(&mut acks);
        drop(acks);
        drop(client);
        let chk = dir.join("rbw").join("21.chk");
        for _ in 0..50 {
            if crate::replica::read_sidecar(&chk)
                .map(|side| side.len == payload.len() as u64)
                .unwrap_or(false)
            {
                break;
            }
            thread::sleep(std::time::Duration::from_millis(10));
        }

        let mut synced = TcpStream::connect(("127.0.0.1", port)).unwrap();
        synced
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        synced.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let sync_op = write_op(23, STAGE_CREATE, 1024);
        write_delimited(&mut synced, &sync_op.encode_to_vec()).unwrap();
        assert_eq!(
            read_response_status(&mut synced).unwrap(),
            Status::Success as i32
        );
        let mut sync_acks = synced.try_clone().unwrap();
        let mut sync_writer = PacketWriter::new(&mut synced, ChecksumKind::Crc32c, 512).unwrap();
        sync_writer.write_synced(&payload[..1024]).unwrap();
        expect_success(&mut sync_acks);
        drop(sync_acks);
        drop(synced);
        let synced_side = crate::replica::read_sidecar(&dir.join("rbw").join("23.chk")).unwrap();
        assert_eq!(synced_side.len, 1024);
        assert_eq!(
            synced_side.crcs,
            checksum_bytes(ChecksumKind::Crc32c, 512, &payload[..1024])
        );

        let restarted = ReplicaSet::new(BlockStorage::open(
            dir.to_string_lossy().to_string(),
            "CRC32C",
        ));
        let located = restarted.storage().locate(21).unwrap();
        assert_eq!(located.length, payload.len() as u64);
        let side = crate::replica::read_sidecar(&located.meta).unwrap();
        assert_eq!(
            side.crcs,
            checksum_bytes(ChecksumKind::Crc32c, 512, &payload)
        );

        let mut closer = TcpStream::connect(("127.0.0.1", port)).unwrap();
        // `send_write` reads one data ack. Keep this payload inside one packet.
        let finalized_bytes = &payload[..2048];
        send_write(&mut closer, 22, finalized_bytes);
        let finalized = crate::replica::read_sidecar(&dir.join("blocks").join("22.chk")).unwrap();
        assert_eq!(
            finalized.crcs,
            checksum_bytes(ChecksumKind::Crc32c, 512, finalized_bytes)
        );
        assert_eq!(
            fs::read(dir.join("blocks").join("22")).unwrap(),
            finalized_bytes
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn synconclose_true_and_sync_block_still_finalize() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-synconclose-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let port = serve_with_config(
            &dir,
            XceiverConfig {
                sync_on_close: true,
                transfer_to_allowed: true,
            },
        );
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dn".into(),
            xfer_port: u32::from(port),
            info_port: 0,
            ipc_port: 0,
        };
        let payload = vec![0x3c; 2048];
        client_write_block(
            "hdfs-rs",
            "BP",
            31,
            1001,
            512,
            std::slice::from_ref(&node),
            &payload,
        )
        .unwrap();
        let got = client_read_block(
            "hdfs-rs",
            "BP",
            31,
            1001,
            std::slice::from_ref(&node),
            0,
            payload.len() as u64,
        )
        .unwrap();
        assert_eq!(got, payload);

        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        client.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let op = write_op(32, STAGE_CREATE, 1024);
        write_delimited(&mut client, &op.encode_to_vec()).unwrap();
        assert_eq!(
            read_response_status(&mut client).unwrap(),
            Status::Success as i32
        );
        let mut acks = client.try_clone().unwrap();
        let mut writer = PacketWriter::new(&mut client, ChecksumKind::Crc32c, 512).unwrap();
        writer.write_synced(&payload[..1024]).unwrap();
        expect_success(&mut acks);
        writer.finish(true).unwrap();
        expect_success(&mut acks);
        let got = client_read_block(
            "hdfs-rs",
            "BP",
            32,
            1001,
            std::slice::from_ref(&node),
            0,
            1024,
        )
        .unwrap();
        assert_eq!(got, payload[..1024]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn sendfile_reads_match_buffered_reads_for_offsets_and_checksums() {
        let dir =
            std::env::temp_dir().join(format!("hdfs-rs-sendfile-read-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let sendfile_port = serve_with_config(&dir, XceiverConfig::default());
        let payload: Vec<u8> = (0..70_000).map(|i| (i % 251) as u8).collect();
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dn".into(),
            xfer_port: u32::from(sendfile_port),
            info_port: 0,
            ipc_port: 0,
        };
        client_write_block(
            "hdfs-rs",
            "BP",
            41,
            1001,
            512,
            std::slice::from_ref(&node),
            &payload,
        )
        .unwrap();

        let buffered_dir =
            std::env::temp_dir().join(format!("hdfs-rs-buffered-read-{}", std::process::id()));
        let _ = fs::remove_dir_all(&buffered_dir);
        fs::create_dir_all(&buffered_dir).unwrap();
        let buffered_port = serve_with_config(
            &buffered_dir,
            XceiverConfig {
                sync_on_close: false,
                transfer_to_allowed: false,
            },
        );
        let buffered_node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dn".into(),
            xfer_port: u32::from(buffered_port),
            info_port: 0,
            ipc_port: 0,
        };
        client_write_block(
            "hdfs-rs",
            "BP",
            41,
            1001,
            512,
            std::slice::from_ref(&buffered_node),
            &payload,
        )
        .unwrap();

        for (offset, len, checksums) in [
            (0, payload.len() as u64, true),
            (100, 50, true),
            (512, 600, true),
            (0, payload.len() as u64, false),
            (100, 50, false),
        ] {
            let mut sendfile = TcpStream::connect(("127.0.0.1", sendfile_port)).unwrap();
            let mut buffered = TcpStream::connect(("127.0.0.1", buffered_port)).unwrap();
            let (send_wire, send_payload) =
                read_raw_packets(&mut sendfile, 41, offset, len, checksums);
            let (buf_wire, buf_payload) =
                read_raw_packets(&mut buffered, 41, offset, len, checksums);
            assert_eq!(
                send_wire, buf_wire,
                "offset {offset} len {len} checksums {checksums}"
            );
            let chunk = offset - (offset % 512);
            let skip = usize::try_from(offset - chunk).unwrap();
            let take = usize::try_from(len).unwrap();
            assert_eq!(
                &send_payload[skip..skip + take],
                &payload[offset as usize..offset as usize + take]
            );
            assert_eq!(send_payload, buf_payload);
        }
        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&buffered_dir);
    }

    #[test]
    fn native_read_does_not_rehash_block_bytes_before_streaming() {
        let dir =
            std::env::temp_dir().join(format!("hdfs-rs-read-norehash-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let port = serve_concurrent(&dir);
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "local".into(),
            uuid: "dn".into(),
            xfer_port: u32::from(port),
            info_port: 0,
            ipc_port: 0,
        };
        let payload = b"native-read-payload";
        client_write_block(
            "hdfs-rs",
            "BP",
            51,
            1001,
            512,
            std::slice::from_ref(&node),
            payload,
        )
        .unwrap();
        let data_path = dir.join("blocks").join("51");
        let mut corrupted = fs::read(&data_path).unwrap();
        corrupted[0] ^= 0xff;
        fs::write(&data_path, &corrupted).unwrap();
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let (_wire, got) = read_raw_packets(&mut client, 51, 0, payload.len() as u64, false);
        assert_eq!(got, corrupted);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn write_then_read_reuses_one_connection_with_buffered_packets() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-conn-reuse-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let port = serve_concurrent(&dir);
        let payload = b"reuse-after-write";
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_write(&mut client, 61, payload);
        let got = send_read_again(&mut client, 61, payload.len() as u64);
        assert_eq!(got, payload);
        let _ = fs::remove_dir_all(&dir);
    }

    fn review_server(
        dir: &std::path::Path,
        transfer_to: bool,
    ) -> (u16, Arc<ReplicaSet>, DnMetrics) {
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = Arc::new(ReplicaSet::new(storage));
        let metrics = DnMetrics::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let (r, m) = (replicas.clone(), metrics.clone());
        thread::spawn(move || {
            for sock in listener.incoming() {
                let Ok(sock) = sock else { continue };
                let (r, m) = (r.clone(), m.clone());
                thread::spawn(move || {
                    handle_connection_with_config(
                        sock,
                        &r,
                        &m,
                        &identity(),
                        128 * 1024 * 1024,
                        XceiverConfig {
                            sync_on_close: false,
                            transfer_to_allowed: transfer_to,
                        },
                    );
                });
            }
        });
        (port, replicas, metrics)
    }

    fn review_connect(port: u16) -> TcpStream {
        let client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client
    }

    fn review_status(client: &mut TcpStream) {
        write_delimited(
            client,
            &ClientReadStatusProto {
                status: Status::ChecksumOk as i32,
            }
            .encode_to_vec(),
        )
        .unwrap();
    }

    fn review_closed(client: &mut TcpStream) {
        let mut byte = [0u8; 1];
        match client.read(&mut byte) {
            Ok(0) => {}
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::ConnectionReset | io::ErrorKind::UnexpectedEof
                ) => {}
            other => panic!("DataNode did not close the connection: {other:?}"),
        }
    }

    #[test]
    fn ranged_reads_send_valid_checksums_in_both_layouts() {
        let payload: Vec<u8> = (0..70_137)
            .map(|i| ((i * 7 + i / 512) % 251) as u8)
            .collect();
        for java in [false, true] {
            for transfer_to in [false, true] {
                let dir = std::env::temp_dir().join(format!(
                    "hdfs-rs-review-range-{}-{java}-{transfer_to}",
                    std::process::id()
                ));
                let _ = fs::remove_dir_all(&dir);
                fs::create_dir_all(&dir).unwrap();
                if java {
                    crate::java_layout::write_sample_volume(&dir);
                } else {
                    fs::create_dir_all(dir.join("blocks")).unwrap();
                }
                let (port, replicas, _) = review_server(&dir, transfer_to);
                assert_eq!(replicas.storage().is_java(), java);
                let mut writer = review_connect(port);
                send_write(&mut writer, 71, &payload);
                drop(writer);
                // The multi-packet write sends more acknowledgements than
                // send_write reads. Wait until the replica is finalized.
                let mut finalized = false;
                for _ in 0..500 {
                    let loc = replicas.locate(71);
                    if loc.is_some_and(|r| {
                        r.state == ReplicaState::Finalized && r.length == payload.len() as u64
                    }) {
                        finalized = true;
                        break;
                    }
                    thread::sleep(Duration::from_millis(10));
                }
                assert!(finalized, "replica was not finalized");

                let n = payload.len() as u64;
                let mut reader = review_connect(port);
                for (offset, len) in [
                    (0, 1),
                    (1, 1),
                    (511, 2),
                    (3, 509),
                    (512, 512),
                    (700, 1500),
                    (511, 66_000),
                    (0, n),
                    (n - 137, 137),
                    (n - 10, 10),
                    (n - 200, 200),
                    (n - 1, 1),
                ] {
                    let (_, got) = read_raw_packets(&mut reader, 71, offset, len, true);
                    assert_eq!(
                        &got[got.len() - len as usize..],
                        &payload[(offset as usize)..(offset + len) as usize],
                        "java={java} transfer_to={transfer_to} offset={offset} len={len}"
                    );
                    review_status(&mut reader);
                }
                let (_, got) = read_raw_packets(&mut reader, 71, 13, 700, false);
                assert!(got.ends_with(&payload[13..713]));
                review_status(&mut reader);
                drop(reader);

                // A block ending on a chunk boundary: reads stopping inside its
                // last chunk must still carry checksums for the bytes sent.
                let mut writer = review_connect(port);
                send_write(&mut writer, 74, &payload[..2048]);
                drop(writer);
                let mut client = review_connect(port);
                for (block, offset, len) in [
                    (74, 1536usize, 1usize),
                    (74, 1500, 100),
                    (74, 2047, 1),
                    (74, 1536, 512),
                    (71, 70_000, 10),
                ] {
                    let (_, got) =
                        read_raw_packets(&mut client, block, offset as u64, len as u64, true);
                    assert_eq!(&got[got.len() - len..], &payload[offset..offset + len]);
                    review_status(&mut client);
                }
                drop(client);

                // Read a replica while its writer is still open.
                let mut open = review_connect(port);
                let mut acks = open.try_clone().unwrap();
                begin_create(&mut open, 72, 1200);
                {
                    let mut packets =
                        PacketWriter::new(&mut open, ChecksumKind::Crc32c, 512).unwrap();
                    packets.write_synced(&payload[..1200]).unwrap();
                    expect_success(&mut acks);
                    let mut client = review_connect(port);
                    for (offset, len) in [
                        (0u64, 1200usize),
                        (1, 20),
                        (510, 690),
                        (1024, 176),
                        (1199, 1),
                    ] {
                        let (_, got) = read_raw_packets(&mut client, 72, offset, len as u64, true);
                        assert_eq!(
                            &got[got.len() - len..],
                            &payload[offset as usize..offset as usize + len]
                        );
                        review_status(&mut client);
                    }
                }
                drop(acks);
                drop(open);

                // Corrupt one stored checksum: a full-chunk read must still forward
                // the stored checksum so the client detects corruption.
                let located = replicas.locate(71).unwrap();
                if java {
                    let mut meta = fs::read(&located.meta).unwrap();
                    meta[7 + 4] ^= 1;
                    fs::write(&located.meta, meta).unwrap();
                    let mut client = review_connect(port);
                    let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        read_raw_packets(&mut client, 71, 512, 1024, true);
                    }));
                    assert!(failed.is_err(), "corrupt stored checksum was hidden");
                }
                drop(replicas);
                let _ = fs::remove_dir_all(&dir);
            }
        }
    }

    #[test]
    fn read_status_closes_for_absent_and_truncated_clients() {
        let dir =
            std::env::temp_dir().join(format!("hdfs-rs-review-status-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::create_dir_all(dir.join("blocks")).unwrap();
        let (port, _, metrics) = review_server(&dir, true);
        let payload = vec![7u8; 1024];
        let mut writer = review_connect(port);
        send_write(&mut writer, 73, &payload);
        drop(writer);

        let good = {
            let body = ClientReadStatusProto {
                status: Status::ChecksumOk as i32,
            }
            .encode_to_vec();
            let mut v = vec![body.len() as u8];
            v.extend(body);
            v
        };
        let cases: Vec<Vec<u8>> = vec![
            vec![],
            good.clone(),
            vec![0x80],
            vec![3],
            vec![3, 8],
            vec![0x80; 11],
            vec![65],
            vec![2, 0xff, 0xff],
        ];
        for case in cases {
            let mut client = review_connect(port);
            assert_eq!(send_read(&mut client, 73, payload.len() as u64), payload);
            client.write_all(&case).unwrap();
            client.shutdown(std::net::Shutdown::Write).unwrap();
            review_closed(&mut client);
        }

        // Fragmented status, followed by another read on the same socket.
        let mut client = review_connect(port);
        client.set_nodelay(true).unwrap();
        for _ in 0..2 {
            assert_eq!(send_read(&mut client, 73, payload.len() as u64), payload);
            for byte in &good {
                client.write_all(&[*byte]).unwrap();
            }
        }
        client.shutdown(std::net::Shutdown::Both).unwrap();
        drop(client);
        for _ in 0..200 {
            if metrics.xceiver_count() == 0 {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(metrics.xceiver_count(), 0);

        for (bytes, ok) in [
            (vec![], Some(false)),
            (good, Some(true)),
            (vec![0x80], None),
            (vec![3, 8], None),
        ] {
            let result = consume_client_read_status(&mut std::io::Cursor::new(bytes));
            match ok {
                Some(value) => assert_eq!(result.unwrap(), value),
                None => assert!(result.is_err()),
            }
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn two_reads_reuse_one_connection_after_client_read_status() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-read-status-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let port = serve_concurrent(&dir);
        let payload = b"reuse-after-read-status";
        let mut writer = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_write(&mut writer, 62, payload);
        drop(writer);

        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        let first = send_read(&mut client, 62, payload.len() as u64);
        assert_eq!(first, payload);
        write_delimited(
            &mut client,
            &ClientReadStatusProto {
                status: Status::ChecksumOk as i32,
            }
            .encode_to_vec(),
        )
        .unwrap();
        let second = send_read_again(&mut client, 62, payload.len() as u64);
        assert_eq!(second, payload);
        write_delimited(
            &mut client,
            &ClientReadStatusProto {
                status: Status::ChecksumOk as i32,
            }
            .encode_to_vec(),
        )
        .unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    fn send_write_again(stream: &mut TcpStream, block: u64, data: &[u8]) {
        stream
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        stream.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let op = OpWriteBlockProto {
            header: hdfs_proto::vendor::hadoop::hdfs::ClientOperationHeaderProto {
                base_header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
                    block: hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
                        pool_id: "BP".into(),
                        block_id: block,
                        generation_stamp: 1001,
                        num_bytes: Some(data.len() as u64),
                    },
                    token: None,
                    trace_info: None,
                },
                client_name: "test".into(),
            },
            targets: Vec::new(),
            source: None,
            stage: STAGE_CREATE,
            pipeline_size: 1,
            min_bytes_rcvd: 0,
            max_bytes_rcvd: data.len() as u64,
            latest_generation_stamp: 1001,
            requested_checksum: ChecksumProto {
                r#type: ChecksumTypeProto::ChecksumCrc32c as i32,
                bytes_per_checksum: 512,
            },
            caching_strategy: None,
            storage_type: None,
            target_storage_types: Vec::new(),
            allow_lazy_persist: None,
            pinning: None,
            target_pinnings: Vec::new(),
            storage_id: None,
            target_storage_ids: Vec::new(),
        };
        write_delimited(stream, &op.encode_to_vec()).unwrap();
        assert_eq!(
            read_response_status(stream).unwrap(),
            Status::Success as i32
        );
        let mut writer = PacketWriter::new(&mut *stream, ChecksumKind::Crc32c, 512).unwrap();
        writer
            .write_from(&mut std::io::Cursor::new(data.to_vec()))
            .unwrap();
        writer.finish(false).unwrap();
        let _ = read_ack(stream).unwrap();
        let _ = read_ack(stream).unwrap();
    }

    #[test]
    fn two_block_writes_reuse_one_connection() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-two-writes-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let port = serve_concurrent(&dir);
        let first = b"first-block-on-same-socket";
        let second = b"second-block-on-same-socket";
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        send_write(&mut client, 71, first);
        send_write_again(&mut client, 72, second);
        assert_eq!(fs::read(dir.join("blocks").join("71")).unwrap(), first);
        assert_eq!(fs::read(dir.join("blocks").join("72")).unwrap(), second);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn ack_pipeline_finish_waits_for_stop_without_polling() {
        let up_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let down_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let up_addr = up_listener.local_addr().unwrap();
        let down_addr = down_listener.local_addr().unwrap();
        let client = thread::spawn(move || {
            let mut stream = TcpStream::connect(up_addr).unwrap();
            let ack = read_ack(&mut stream).unwrap();
            assert_eq!(ack.seqno, 4);
            assert_eq!(
                ack.reply,
                vec![Status::Success as i32, Status::Success as i32]
            );
        });
        let peer = thread::spawn(move || {
            let (mut stream, _) = down_listener.accept().unwrap();
            write_ack(&mut stream, 4, &[Status::Success as i32]).unwrap();
        });
        let (upstream, _) = up_listener.accept().unwrap();
        let downstream = TcpStream::connect(down_addr).unwrap();
        let up_stream = hdfs_pqe::TransferStream::plain(upstream.try_clone().unwrap());
        let down_stream = hdfs_pqe::TransferStream::plain(downstream.try_clone().unwrap());
        let pipe = AckPipeline::start(&up_stream, &down_stream).unwrap();
        pipe.expect_ack(4).unwrap();
        pipe.finish().unwrap();
        client.join().unwrap();
        peer.join().unwrap();
    }
    #[test]
    fn write_past_configured_block_size_when_file_block_is_larger() {
        // The DataNode's dfs.blocksize is 64 KiB, but the file was created
        // with a 256 KiB block. Hadoop does not cap packets at dfs.blocksize.
        let dir = std::env::temp_dir().join(format!(
            "hdfs-rs-block-size-cap-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("blocks")).unwrap();
        fs::create_dir_all(dir.join("rbw")).unwrap();
        let port = serve_with_block_size(&dir, XceiverConfig::default(), 64 * 1024);
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        client
            .set_read_timeout(Some(std::time::Duration::from_secs(20)))
            .unwrap();
        client
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .unwrap();
        client.write_all(&[OP_WRITE_BLOCK]).unwrap();
        let op = write_op(91, STAGE_CREATE, 0);
        write_delimited(&mut client, &op.encode_to_vec()).unwrap();
        assert_eq!(
            read_response_status(&mut client).unwrap(),
            Status::Success as i32
        );
        let mut acks = client.try_clone().unwrap();
        let mut writer =
            PacketWriter::with_packet_size(&mut client, ChecksumKind::Crc32c, 512, 64 * 1024)
                .unwrap();
        let payload: Vec<u8> = (0..130_000u32).map(|i| (i % 251) as u8).collect();
        writer.write_from(&mut payload.as_slice()).unwrap();
        writer.finish(false).unwrap();
        // 130,000 bytes is two data packets (seqno 0 and 1) plus the empty
        // last packet (seqno 2).
        let mut seqnos = Vec::new();
        for _ in 0..3 {
            let ack = read_ack(&mut acks).unwrap();
            assert_eq!(ack.reply[0], Status::Success as i32, "ack {ack:?}");
            seqnos.push(ack.seqno);
        }
        assert_eq!(seqnos, vec![0, 1, 2]);
        drop(writer);
        drop(client);
        let stored = fs::read(dir.join("blocks").join("91")).unwrap();
        assert_eq!(stored, payload);
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn small_and_medium_replicas_do_not_leak_preallocated_disk_blocks() {
        use std::os::unix::fs::MetadataExt;

        let dir =
            std::env::temp_dir().join(format!("hdfs-rs-fallocate-bounds-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let port = serve_with_config(&dir, XceiverConfig::default());

        // 1) Tiny 4 KiB file with a 128 MiB block_size must not preallocate 128 MiB.
        let block_size = 128 * 1024 * 1024;
        {
            let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
            client
                .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
                .unwrap();
            client.write_all(&[OP_WRITE_BLOCK]).unwrap();
            let op = write_op(71, STAGE_CREATE, block_size);
            write_delimited(&mut client, &op.encode_to_vec()).unwrap();
            assert_eq!(
                read_response_status(&mut client).unwrap(),
                Status::Success as i32
            );
            let mut acks = client.try_clone().unwrap();
            let mut writer = PacketWriter::new(&mut client, ChecksumKind::Crc32c, 512).unwrap();
            let small = vec![0x5a; 4096];
            writer.write_from(&mut &small[..]).unwrap();
            writer.flush().unwrap();
            expect_success(&mut acks);
            writer.finish(true).unwrap();
            expect_success(&mut acks);
        }
        let small_meta = fs::metadata(dir.join("blocks").join("71")).unwrap();
        assert_eq!(small_meta.len(), 4096);
        let small_alloc = small_meta.blocks() * 512;
        assert!(
            small_alloc < 1024 * 1024,
            "tiny 4 KiB replica allocated {small_alloc} bytes on disk"
        );

        // 2) 2 MiB file triggers lazy chunked preallocation and releases excess on finalize.
        {
            let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
            client
                .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
                .unwrap();
            client.write_all(&[OP_WRITE_BLOCK]).unwrap();
            let op = write_op(72, STAGE_CREATE, block_size);
            write_delimited(&mut client, &op.encode_to_vec()).unwrap();
            assert_eq!(
                read_response_status(&mut client).unwrap(),
                Status::Success as i32
            );
            let mut acks = client.try_clone().unwrap();
            let mut writer = PacketWriter::new(&mut client, ChecksumKind::Crc32c, 512).unwrap();
            let chunk = vec![0xa5; 64 * 1024];
            for _ in 0..32 {
                writer.write_from(&mut &chunk[..]).unwrap();
                writer.flush().unwrap();
                expect_success(&mut acks);
            }
            writer.finish(true).unwrap();
            expect_success(&mut acks);
        }
        let med_meta = fs::metadata(dir.join("blocks").join("72")).unwrap();
        assert_eq!(med_meta.len(), 2 * 1024 * 1024);
        let med_alloc = med_meta.blocks() * 512;
        assert!(
            med_alloc < 4 * 1024 * 1024,
            "2 MiB replica kept {med_alloc} allocated bytes after finalize"
        );

        let _ = fs::remove_dir_all(&dir);
    }
    #[test]
    fn mid_chunk_append_over_512_bytes_preserves_data_and_crcs() {
        let dir =
            std::env::temp_dir().join(format!("hdfs-dn-mid-chunk-append-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let port = serve_n(&dir, 6);
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "127.0.0.1".into(),
            uuid: "dn-mid".into(),
            xfer_port: u32::from(port),
            info_port: 0,
            ipc_port: 0,
        };
        let block_id = 910_001u64;
        let mut expected = vec![0xABu8];
        client_write_block(
            "c",
            "BP",
            block_id,
            1000,
            512,
            std::slice::from_ref(&node),
            &expected,
        )
        .unwrap();

        // Append 513, 1024, 4096, and 65536 bytes starting from non-512-aligned lengths.
        let mut gen = 1001u64;
        for (i, add_len) in [513usize, 1024, 4096, 65536].into_iter().enumerate() {
            let chunk: Vec<u8> = (0..add_len).map(|j| ((i * 37 + j) & 0xff) as u8).collect();
            let existing = expected.len() as u64;
            if i == 0 {
                // Send a single unaligned >512B packet directly to verify the DataNode receiver accepts it.
                let mut stream = connect_transfer(&node).unwrap();
                let mut op = write_request(
                    "c",
                    "BP",
                    block_id,
                    gen,
                    existing + add_len as u64,
                    512,
                    std::slice::from_ref(&node),
                );
                op.stage = STAGE_APPEND;
                op.min_bytes_rcvd = existing;
                op.max_bytes_rcvd = existing + add_len as u64;
                stream
                    .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
                    .unwrap();
                stream.write_all(&[OP_WRITE_BLOCK]).unwrap();
                write_delimited(&mut stream, &op.encode_to_vec()).unwrap();
                assert_eq!(
                    read_response_status(&mut stream).unwrap(),
                    Status::Success as i32
                );
                let mut acks = stream.try_clone().unwrap();
                let mut w = PacketWriter::new(&mut stream, ChecksumKind::Crc32c, 512).unwrap();
                w.set_offset(existing);
                w.write_from(&mut io::Cursor::new(&chunk)).unwrap();
                super::expect_success(&mut acks, block_id).unwrap();
                w.finish(false).unwrap();
                super::expect_success(&mut acks, block_id).unwrap();
            } else {
                let mut cur = io::Cursor::new(&chunk);
                let written = client_stream_block(
                    "c",
                    "BP",
                    block_id,
                    gen,
                    512,
                    std::slice::from_ref(&node),
                    STAGE_APPEND,
                    existing,
                    16 * 1024 * 1024 - existing,
                    &[],
                    &mut cur,
                )
                .unwrap();
                assert_eq!(written, add_len as u64);
            }
            expected.extend_from_slice(&chunk);
            gen += 1;
        }
        let final_gen = gen - 1;

        // Verify full block via local streaming fast path (checks every 512B CRC against .meta).
        let storage = BlockStorage::open(dir.to_string_lossy().into_owned(), "CRC32C");
        let replicas = ReplicaSet::new(storage);
        let mut local_out = Vec::new();
        let local_n = stream_local_block(
            &replicas,
            "BP",
            block_id,
            final_gen,
            0,
            expected.len() as u64,
            &mut local_out,
        )
        .unwrap()
        .expect("replica should be finalized locally");
        assert_eq!(local_n, expected.len() as u64);
        assert_eq!(local_out, expected);

        // Also verify unaligned slice via remote streaming reader.
        let mut remote_out = Vec::new();
        let remote_n = client_read_block_to_writer(
            "c",
            "BP",
            block_id,
            final_gen,
            &[node],
            17,
            2000,
            &mut remote_out,
        )
        .unwrap();
        assert_eq!(remote_n, 2000);
        assert_eq!(remote_out, expected[17..2017]);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn streaming_multi_packet_write_and_local_read_roundtrip() {
        let dir = std::env::temp_dir().join(format!("hdfs-dn-stream-mp-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let port = serve_n(&dir, 1);
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "127.0.0.1".into(),
            uuid: "dn-mp".into(),
            xfer_port: u32::from(port),
            info_port: 0,
            ipc_port: 0,
        };
        let payload: Vec<u8> = (0usize..(512 * 1024 + 333))
            .map(|i| (i.wrapping_mul(31) & 0xff) as u8)
            .collect();
        let mut cursor = io::Cursor::new(&payload[1000..]);
        let written = client_stream_block(
            "c",
            "BP",
            910_002,
            2000,
            512,
            &[node],
            STAGE_CREATE,
            0,
            16 * 1024 * 1024,
            &payload[..1000],
            &mut cursor,
        )
        .unwrap();
        assert_eq!(written, payload.len() as u64);

        let storage = BlockStorage::open(dir.to_string_lossy().into_owned(), "CRC32C");
        let replicas = ReplicaSet::new(storage);
        let mut out = Vec::new();
        let read_n = stream_local_block(
            &replicas,
            "BP",
            910_002,
            2000,
            777,
            payload.len() as u64 - 777,
            &mut out,
        )
        .unwrap()
        .unwrap();
        assert_eq!(read_n, payload.len() as u64 - 777);
        assert_eq!(out, payload[777..]);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn client_stream_block_aborts_promptly_on_reader_error() {
        struct FailAfter {
            left: usize,
        }
        impl Read for FailAfter {
            fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
                if self.left == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "client disconnected mid-upload",
                    ));
                }
                let take = self.left.min(buf.len());
                buf[..take].fill(0x42);
                self.left -= take;
                Ok(take)
            }
        }
        let dir = std::env::temp_dir().join(format!("hdfs-dn-stream-abort-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let port = serve_n(&dir, 1);
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "127.0.0.1".into(),
            uuid: "dn-abort".into(),
            xfer_port: u32::from(port),
            info_port: 0,
            ipc_port: 0,
        };
        let started = std::time::Instant::now();
        let mut reader = FailAfter { left: 200 * 1024 };
        let res = client_stream_block(
            "c",
            "BP",
            910_003,
            2001,
            512,
            &[node],
            STAGE_CREATE,
            0,
            16 * 1024 * 1024,
            &[0x42u8; 1024],
            &mut reader,
        );
        assert!(res.is_err(), "expected error on mid-stream disconnect");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "abort stalled for {:?}",
            started.elapsed()
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn load_existing_checksums_rejects_mismatched_meta_length() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-bad-meta-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("blocks")).unwrap();
        fs::create_dir_all(dir.join("rbw")).unwrap();
        let storage =
            crate::storage::BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
                .prepare_native()
                .unwrap();
        let replicas = ReplicaSet::new(storage);
        let data_path = dir.join("rbw").join("88");
        let meta_path = dir.join("rbw").join("88.chk");
        let data = vec![42u8; 1024];
        fs::write(&data_path, &data).unwrap();
        // Write 3 chunks of CRCs (12 bytes) for a 1024-byte (2-chunk) block.
        let bogus_crcs = checksum_bytes(ChecksumKind::Crc32c, 512, &[99u8; 1536]);
        crate::replica::write_sidecar(
            &meta_path,
            &Sidecar {
                generation: 1001,
                kind: ChecksumKind::Crc32c,
                bpc: 512,
                len: 1024,
                crc_base: 0,
                block_pool_id: "BP".into(),
                crcs: bogus_crcs,
            },
        )
        .unwrap();
        let file = File::open(&data_path).unwrap();
        assert!(
            load_existing_checksums(&file, &replicas, 88, 1024, ChecksumKind::Crc32c, 512, false)
                .is_none(),
            "mismatched .meta CRC length on non-truncated reopen must force full recomputation"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn client_write_block_pipelined_mid_pipeline_downstream_failure_fails_fast() {
        // Head DataNode forwards to a mock downstream DN that aborts after 2 packets.
        let dir = std::env::temp_dir().join(format!("hdfs-dn-pipe-fail-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let head_port = serve_n(&dir, 1);

        let tail_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let tail_port = tail_listener.local_addr().unwrap().port();
        let tail = thread::spawn(move || {
            let (mut stream, _) = tail_listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut version = [0u8; 2];
            reader.read_exact(&mut version).unwrap();
            let mut op = [0u8; 1];
            reader.read_exact(&mut op).unwrap();
            let _ = read_delimited(&mut reader).unwrap();
            write_response(&mut stream, Status::Success, None, None, None).unwrap();
            let mut packets = PacketReader::new(&mut reader, ChecksumKind::Crc32c, 512).unwrap();
            for seqno in 0..2i64 {
                let _ = packets.read_packet().unwrap();
                write_ack(&mut stream, seqno, &[Status::Success as i32]).unwrap();
            }
            // Simulate mid-block downstream failure on packet 2.
            let _ = packets.read_packet();
            let _ = write_ack(&mut stream, 2, &[Status::Error as i32]);
        });

        let nodes = vec![
            TransferNode {
                ip: "127.0.0.1".into(),
                host: "127.0.0.1".into(),
                uuid: "dn-head".into(),
                xfer_port: u32::from(head_port),
                info_port: 0,
                ipc_port: 0,
            },
            TransferNode {
                ip: "127.0.0.1".into(),
                host: "127.0.0.1".into(),
                uuid: "dn-tail".into(),
                xfer_port: u32::from(tail_port),
                info_port: 0,
                ipc_port: 0,
            },
        ];
        // > 2 * 64 KiB so client_write_block enters the pipelined path.
        let payload = vec![0x5Au8; 512 * 1024];
        let started = std::time::Instant::now();
        let res = client_write_block("hdfs-rs", "BP", 910_101, 3001, 512, &nodes, &payload);
        assert!(res.is_err(), "expected mid-pipeline failure");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "pipelined write stalled for {:?} on downstream failure",
            started.elapsed()
        );
        tail.join().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn client_write_block_pipelined_skips_heartbeat_and_rejects_out_of_order_ack() {
        // 1. Server injects a heartbeat ACK (seqno = -1) before real ACKs -> succeeds.
        let hb_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let hb_port = hb_listener.local_addr().unwrap().port();
        let hb_server = thread::spawn(move || {
            let (mut stream, _) = hb_listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut version = [0u8; 2];
            reader.read_exact(&mut version).unwrap();
            let mut op = [0u8; 1];
            reader.read_exact(&mut op).unwrap();
            let _ = read_delimited(&mut reader).unwrap();
            write_response(&mut stream, Status::Success, None, None, None).unwrap();
            let mut packets = PacketReader::new(&mut reader, ChecksumKind::Crc32c, 512).unwrap();
            write_ack(&mut stream, HEARTBEAT_SEQNO, &[Status::Success as i32]).unwrap();
            loop {
                let pkt = packets.read_packet().unwrap().unwrap();
                write_ack(&mut stream, pkt.seqno, &[Status::Success as i32]).unwrap();
                if pkt.last_in_block {
                    break;
                }
            }
        });
        let node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "127.0.0.1".into(),
            uuid: "dn-hb".into(),
            xfer_port: u32::from(hb_port),
            info_port: 0,
            ipc_port: 0,
        };
        let payload = vec![0x33u8; 256 * 1024];
        client_write_block("hdfs-rs", "BP", 910_102, 3002, 512, &[node], &payload).unwrap();
        hb_server.join().unwrap();

        // 2. Server returns out-of-order seqno -> rejected fast.
        let ooo_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let ooo_port = ooo_listener.local_addr().unwrap().port();
        let ooo_server = thread::spawn(move || {
            let (mut stream, _) = ooo_listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut version = [0u8; 2];
            reader.read_exact(&mut version).unwrap();
            let mut op = [0u8; 1];
            reader.read_exact(&mut op).unwrap();
            let _ = read_delimited(&mut reader).unwrap();
            write_response(&mut stream, Status::Success, None, None, None).unwrap();
            let mut packets = PacketReader::new(&mut reader, ChecksumKind::Crc32c, 512).unwrap();
            let _ = packets.read_packet().unwrap();
            let _ = write_ack(&mut stream, 99, &[Status::Success as i32]);
            // Keep the socket open until the client closes so Linux does not
            // send an immediate RST while unread pipelined packets are queued.
            let mut drain = [0u8; 4096];
            while reader.read(&mut drain).unwrap_or(0) > 0 {}
        });
        let ooo_node = TransferNode {
            ip: "127.0.0.1".into(),
            host: "127.0.0.1".into(),
            uuid: "dn-ooo".into(),
            xfer_port: u32::from(ooo_port),
            info_port: 0,
            ipc_port: 0,
        };
        let started = std::time::Instant::now();
        let err = client_write_block("hdfs-rs", "BP", 910_103, 3003, 512, &[ooo_node], &payload)
            .unwrap_err();
        assert!(
            err.to_string().contains("expected ack seqno 0, got 99"),
            "unexpected error: {err}"
        );
        assert!(started.elapsed() < Duration::from_secs(5));
        ooo_server.join().unwrap();
    }
    #[test]
    fn downstream_forwarder_streams_and_propagates_errors() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let recv_thread = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut got = Vec::new();
            sock.read_to_end(&mut got).unwrap();
            got
        });
        let sock = TcpStream::connect(addr).unwrap();
        let mut fwd = DownstreamForwarder::start(hdfs_pqe::TransferStream::plain(sock)).unwrap();
        let mut expected = Vec::new();
        for i in 0u8..32 {
            let mut buf = fwd.try_recycle().unwrap_or_default();
            buf.clear();
            buf.extend_from_slice(&[i; 4096]);
            expected.extend_from_slice(&buf);
            fwd.send(Arc::new(buf)).unwrap();
        }
        fwd.finish().unwrap();
        let got = recv_thread.join().unwrap();
        assert_eq!(got, expected);
        assert_eq!(DownstreamForwarder::QUEUE_DEPTH, PQE_PIPELINE_DEPTH);

        // Downstream peer closes early: forwarder must propagate the write error.
        let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr2 = listener2.local_addr().unwrap();
        let drop_peer = thread::spawn(move || {
            let (sock, _) = listener2.accept().unwrap();
            drop(sock);
        });
        let sock2 = TcpStream::connect(addr2).unwrap();
        drop_peer.join().unwrap();
        let mut fwd2 = DownstreamForwarder::start(hdfs_pqe::TransferStream::plain(sock2)).unwrap();
        let mut saw_err = false;
        for _ in 0..64 {
            if fwd2.send(Arc::new(vec![0xAB; 65_536])).is_err() {
                saw_err = true;
                break;
            }
        }
        if !saw_err {
            saw_err = fwd2.finish().is_err();
        }
        assert!(saw_err, "forwarder must propagate downstream write error");
    }

    #[test]
    fn pqe_transfer_256k_packets_round_trip_and_unaligned_read() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let payload: Vec<u8> = (0..(PQE_PACKET_DATA * 2 + 12345))
            .map(|i| (i.wrapping_mul(31) & 0xff) as u8)
            .collect();
        let payload_srv = payload.clone();
        let block_path =
            std::env::temp_dir().join(format!("hdfs-rs-pqe-256k-{}.blk", std::process::id()));
        std::fs::write(&block_path, &payload_srv).unwrap();
        let crcs = crate::checksum::checksum_bytes(ChecksumKind::Crc32c, 512, &payload_srv);

        let keys = hdfs_pqe::SessionKeys {
            client_to_server: [0x42u8; 32],
            server_to_client: [0x84u8; 32],
        };
        let keys_srv = keys.clone();
        let block_path_srv = block_path.clone();
        let srv = thread::spawn(move || {
            let (sock, _) = listener.accept().unwrap();
            sock.set_nodelay(true).unwrap();
            let ch =
                hdfs_pqe::PqeChannel::new(hdfs_pqe::PqeCipher::Aes256Gcm, keys_srv, false).unwrap();
            let mut stream =
                hdfs_pqe::TransferStream::Pqe(hdfs_pqe::PqeTransferStream::new(sock, ch).unwrap());
            let mut file = std::fs::File::open(&block_path_srv).unwrap();
            write_block_packets_stream(
                &mut stream,
                &mut file,
                BlockPacketRead {
                    kind: ChecksumKind::Crc32c,
                    bytes_per_checksum: 512,
                    start: 0,
                    len: payload_srv.len() as u64,
                    stored_crcs: Some(&crcs),
                    transfer_to: true,
                },
            )
            .unwrap()
        });

        let sock = TcpStream::connect(addr).unwrap();
        sock.set_nodelay(true).unwrap();
        let ch = hdfs_pqe::PqeChannel::new(hdfs_pqe::PqeCipher::Aes256Gcm, keys, true).unwrap();
        let mut stream =
            hdfs_pqe::TransferStream::Pqe(hdfs_pqe::PqeTransferStream::new(sock, ch).unwrap());
        let mut reader = PacketReader::new(&mut stream, ChecksumKind::Crc32c, 512).unwrap();
        let mut got = Vec::with_capacity(payload.len());
        let mut data_packets = 0usize;
        while let Some(pkt) = reader.read_packet().unwrap() {
            if !pkt.data().is_empty() {
                data_packets += 1;
                got.extend_from_slice(pkt.data());
            }
            let last = pkt.last_in_block;
            reader.recycle(pkt);
            if last {
                break;
            }
        }
        let sent = srv.join().unwrap();
        let _ = std::fs::remove_file(&block_path);
        assert_eq!(sent as usize, payload.len());
        assert_eq!(got, payload);
        // 2 full 256 KiB packets + 1 tail packet = 3 data packets (vs 9 at 64 KiB)
        assert_eq!(data_packets, 3);
    }
    mod reserve_ack_tests;
}
