//! Streaming `DataTransferProtocol` packets.
//!
//! A packet is a 4-byte payload length, a 2-byte header length, a
//! `PacketHeaderProto`, checksums, then data. The payload length includes its
//! own 4 bytes plus checksums and data, and does not include the header.
//! That layout is unchanged from Hadoop 2.7 through 3.5.0.
//!
//! One packet is in memory at a time. Block offsets and the total byte count
//! are `u64`. The header's `sfixed64` / `sfixed32` fields are the wire types.

use std::fs::File;
use std::io::{self, IoSlice, Read, Seek, SeekFrom, Write};
use std::net::TcpStream;
use std::os::unix::fs::FileExt;
use std::sync::mpsc;
#[cfg(target_os = "linux")]
use std::sync::{mpsc::SyncSender, Arc, OnceLock};
use std::thread;

use hdfs_proto::vendor::hadoop::hdfs::PacketHeaderProto;
use prost::Message;

use crate::checksum::{checksum_bytes, checksums_match, ChecksumKind};

/// One packet plus its header. The Java client default is 64 KiB. A peer
/// cannot ask this process to buffer a 16 MiB packet on a 483 MB board.
pub const MAX_PACKET_SIZE: usize = 1024 * 1024 + 64 * 1024;
/// `dfs.bytes-per-checksum` default.
pub const DEFAULT_BYTES_PER_CHECKSUM: u32 = 512;
/// `dfs.client-write-packet-size` default. This is one packet, not a block.
pub const DEFAULT_PACKET_DATA: usize = 65_536;
/// Larger packet payload for PQE-encrypted DataTransfer streams (512 x 512 B chunks).
/// Fits comfortably within `MAX_PACKET_SIZE` (1 MiB + 64 KiB) for wire compatibility
/// with `03fc4fb` peers and Java Hadoop 3.5.0.
pub const PQE_PACKET_DATA: usize = 256 * 1024;
/// Bounded in-flight packet count for encrypted data-path pipelines.
/// Keeps peak buffer memory small on 512 MB CHIP DataNodes (~1-1.5 MiB per
/// active transfer at 256 KiB packets) while overlapping adjacent stages.
pub const PQE_PIPELINE_DEPTH: usize = 4;

/// Writes packets to `inner`. The reusable buffer is one packet of payload.
#[derive(Debug)]
pub struct PacketWriter<W> {
    inner: W,
    kind: ChecksumKind,
    bytes_per_checksum: u32,
    max_packet_data: usize,
    next_seqno: i64,
    offset: u64,
    read_buf: Vec<u8>,
    header_buf: Vec<u8>,
    checksum_buf: Vec<u8>,
    stored_crcs: Vec<u8>,
    stored_at: usize,
    partial_read: bool,
}

impl<W: Write> PacketWriter<W> {
    pub fn new(inner: W, kind: ChecksumKind, bytes_per_checksum: u32) -> Result<Self, io::Error> {
        Self::with_packet_size(inner, kind, bytes_per_checksum, DEFAULT_PACKET_DATA)
    }

    pub fn with_packet_size(
        inner: W,
        kind: ChecksumKind,
        bytes_per_checksum: u32,
        max_packet_data: usize,
    ) -> Result<Self, io::Error> {
        if bytes_per_checksum == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "bytes per checksum must be non-zero",
            ));
        }
        if max_packet_data == 0 || max_packet_data > MAX_PACKET_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "packet size must be between 1 byte and 1 MiB",
            ));
        }
        Ok(Self {
            inner,
            kind,
            bytes_per_checksum,
            max_packet_data,
            next_seqno: 0,
            offset: 0,
            read_buf: vec![0u8; max_packet_data],
            header_buf: Vec::with_capacity(32),
            checksum_buf: Vec::new(),
            stored_crcs: Vec::new(),
            stored_at: 0,
            partial_read: false,
        })
    }

    /// Use checksums already stored in the replica `.meta` instead of hashing
    /// each packet. `crcs` starts at the first chunk this writer will send.
    pub fn set_stored_checksums(&mut self, crcs: Vec<u8>) {
        self.stored_crcs = crcs;
        self.stored_at = 0;
    }

    #[must_use]
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Next packet's block offset. Reads that start on a checksum chunk use this.
    pub fn set_offset(&mut self, offset: u64) {
        self.offset = offset;
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }

    /// One data packet with `syncBlock`, not the last packet of the block.
    ///
    /// This is the `hsync` packet: the DataNode must persist checksums for the
    /// bytes it acks, and the block stays open.
    pub fn write_synced(&mut self, data: &[u8]) -> io::Result<()> {
        if data.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "synced packet needs data",
            ));
        }
        self.write_data(data, true)?;
        self.inner.flush()
    }

    /// Read `src` in packet-sized pieces and write one packet per piece.
    ///
    /// The read buffer is `max_packet_data` bytes. It is not sized to the block.
    pub fn write_from<R: Read>(&mut self, src: &mut R) -> io::Result<u64> {
        let mut total = 0u64;
        loop {
            let n = src.read(&mut self.read_buf)?;
            if n == 0 {
                break;
            }
            let buf = std::mem::take(&mut self.read_buf);
            let wrote = self.write_data(&buf[..n], false);
            self.read_buf = buf;
            wrote?;
            total = total.saturating_add(u64::try_from(n).unwrap_or(u64::MAX));
        }
        Ok(total)
    }

    /// Write a single packet directly from `data` without copying through `read_buf`.
    pub fn write_slice(&mut self, data: &[u8]) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        self.write_data(data, false)
    }

    /// Test helper: empty packet with `syncBlock` that does not end the block,
    /// like a repeated Java `hsync` with no new data.
    #[cfg(test)]
    fn write_empty_non_last(&mut self) -> io::Result<()> {
        let offset = i64::try_from(self.offset).unwrap();
        let header = PacketHeaderProto {
            offset_in_block: offset,
            seqno: self.next_seqno,
            last_packet_in_block: false,
            data_len: 0,
            sync_block: Some(true),
        };
        let mut header_buf = Vec::new();
        header.encode(&mut header_buf).unwrap();
        self.inner.write_all(&4u32.to_be_bytes())?;
        self.inner
            .write_all(&u16::try_from(header_buf.len()).unwrap().to_be_bytes())?;
        self.inner.write_all(&header_buf)?;
        self.next_seqno += 1;
        Ok(())
    }

    /// Empty packet with `lastPacketInBlock`. Hadoop sends this after the data.
    pub fn finish(&mut self, sync_block: bool) -> io::Result<()> {
        self.write_data(&[], sync_block)?;
        self.inner.flush()
    }

    fn write_data(&mut self, data: &[u8], sync_block: bool) -> io::Result<()> {
        let last = data.is_empty();
        if !last && data.len() > self.max_packet_data {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "packet payload exceeds the packet size",
            ));
        }
        let data_len = i32::try_from(data.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "packet longer than i32"))?;
        let offset = i64::try_from(self.offset).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "block offset does not fit i64")
        })?;
        self.fill_checksums(data)?;
        let header = PacketHeaderProto {
            offset_in_block: offset,
            seqno: self.next_seqno,
            last_packet_in_block: last,
            data_len,
            sync_block: sync_block.then_some(true),
        };
        self.header_buf.clear();
        header
            .encode(&mut self.header_buf)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?;
        let header_len = u16::try_from(self.header_buf.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "packet header is too long")
        })?;
        let payload_len = 4u32
            .checked_add(u32::try_from(self.checksum_buf.len()).unwrap_or(u32::MAX))
            .and_then(|n| n.checked_add(u32::try_from(data.len()).unwrap_or(u32::MAX)))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "packet length overflow"))?;
        let payload_len = payload_len.to_be_bytes();
        let header_len = header_len.to_be_bytes();
        let mut slices = [
            IoSlice::new(&payload_len),
            IoSlice::new(&header_len),
            IoSlice::new(&self.header_buf),
            IoSlice::new(&self.checksum_buf),
            IoSlice::new(data),
        ];
        write_all_vectored(&mut self.inner, &mut slices)?;
        self.next_seqno = self.next_seqno.saturating_add(1);
        self.offset = self
            .offset
            .saturating_add(u64::try_from(data.len()).unwrap_or(u64::MAX));
        Ok(())
    }

    fn fill_checksums(&mut self, data: &[u8]) -> io::Result<()> {
        self.checksum_buf.clear();
        if self.kind == ChecksumKind::Null || data.is_empty() {
            return Ok(());
        }
        let chunk = usize::try_from(self.bytes_per_checksum)
            .unwrap_or(usize::MAX)
            .max(1);
        if !self.stored_crcs.is_empty() {
            let mut offset = 0usize;
            while offset < data.len() {
                let end = (offset + chunk).min(data.len());
                let piece = &data[offset..end];
                let stored = self.stored_crcs.get(self.stored_at..self.stored_at + 4);
                // A stored CRC covers a full chunk, or the short last chunk of
                // the replica. A read that stops mid-chunk still hashes that tail.
                let use_stored = piece.len() == chunk
                    || (!self.partial_read && self.stored_at + 4 == self.stored_crcs.len());
                if use_stored {
                    let Some(crc) = stored else {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "stored checksums are truncated",
                        ));
                    };
                    self.checksum_buf.extend_from_slice(crc);
                } else {
                    self.checksum_buf
                        .extend_from_slice(&self.kind.of_chunk(piece).to_be_bytes());
                }
                self.stored_at = self.stored_at.saturating_add(4);
                offset = end;
            }
            return Ok(());
        }
        self.checksum_buf.extend_from_slice(&checksum_bytes(
            self.kind,
            self.bytes_per_checksum,
            data,
        ));
        Ok(())
    }
}

/// Arguments for [`write_block_packets`].
pub struct BlockPacketRead<'a> {
    pub kind: ChecksumKind,
    pub bytes_per_checksum: u32,
    pub start: u64,
    pub len: u64,
    pub stored_crcs: Option<&'a [u8]>,
    pub transfer_to: bool,
}

/// Stream one block as `DataTransferProtocol` packets.
///
/// On Linux, when `transfer_to` is true and `file` is a regular file, packet
/// headers and checksums are written to the socket and the payload is sent
/// with `sendfile`. Other platforms or a disabled
/// `dfs.datanode.transferTo.allowed` use the buffered [`PacketWriter`] path.
#[cfg(test)]
pub fn write_block_packets(
    stream: &mut TcpStream,
    file: &mut File,
    request: BlockPacketRead<'_>,
) -> io::Result<u64> {
    #[cfg(target_os = "linux")]
    if request.transfer_to && file.metadata().map(|meta| meta.is_file()).unwrap_or(false) {
        return write_block_packets_sendfile(stream, file, request);
    }
    write_block_packets_buffered(stream, file, request)
}

pub fn write_block_packets_stream(
    stream: &mut hdfs_pqe::TransferStream,
    file: &mut File,
    request: BlockPacketRead<'_>,
) -> io::Result<u64> {
    #[cfg(target_os = "linux")]
    if request.transfer_to && file.metadata().map(|meta| meta.is_file()).unwrap_or(false) {
        if let Some(tcp) = stream.as_plain_tcp_mut() {
            return write_block_packets_sendfile(tcp, file, request);
        }
    }
    if stream.is_encrypted() {
        if request.len > PQE_PACKET_DATA as u64 {
            return write_block_packets_pipelined(stream, file, request, PQE_PACKET_DATA);
        }
        return write_block_packets_buffered_sized(stream, file, request, PQE_PACKET_DATA);
    }
    write_block_packets_buffered_sized(stream, file, request, DEFAULT_PACKET_DATA)
}

/// Encode a single data-transfer packet into `out`, reusing existing capacity.
#[allow(clippy::too_many_arguments)]
pub fn encode_data_packet_into(
    out: &mut Vec<u8>,
    header_buf: &mut Vec<u8>,
    kind: ChecksumKind,
    bytes_per_checksum: u32,
    offset: u64,
    seqno: i64,
    last: bool,
    data: &[u8],
) -> io::Result<()> {
    let data_len = i32::try_from(data.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "packet longer than i32"))?;
    let offset_i64 = i64::try_from(offset).map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidInput, "block offset does not fit i64")
    })?;
    let header = PacketHeaderProto {
        offset_in_block: offset_i64,
        seqno,
        last_packet_in_block: last,
        data_len,
        sync_block: None,
    };
    header_buf.clear();
    header
        .encode(header_buf)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?;
    let header_len = u16::try_from(header_buf.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "packet header is too long"))?;
    let checksums = if kind == ChecksumKind::Null || data.is_empty() {
        Vec::new()
    } else {
        checksum_bytes(kind, bytes_per_checksum, data)
    };
    let payload_len = 4u32
        .checked_add(u32::try_from(checksums.len()).unwrap_or(u32::MAX))
        .and_then(|n| n.checked_add(u32::try_from(data.len()).unwrap_or(u32::MAX)))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "packet length overflow"))?;
    let total = 6usize
        .saturating_add(header_buf.len())
        .saturating_add(checksums.len())
        .saturating_add(data.len());
    out.clear();
    if out.capacity() < total {
        out.reserve(total - out.capacity());
    }
    out.extend_from_slice(&payload_len.to_be_bytes());
    out.extend_from_slice(&header_len.to_be_bytes());
    out.extend_from_slice(header_buf);
    out.extend_from_slice(&checksums);
    out.extend_from_slice(data);
    Ok(())
}

/// Bounded 2-stage pipeline for encrypted DataNode sends: overlaps file reads
/// and readahead on a scoped producer thread with packet framing, AEAD
/// encryption, and TCP writes on the caller thread.
fn write_block_packets_pipelined<W: Write>(
    stream: &mut W,
    file: &mut File,
    request: BlockPacketRead<'_>,
    packet_data: usize,
) -> io::Result<u64> {
    file.seek(SeekFrom::Start(request.start))?;
    let partial_read = read_ends_inside_chunk(file, &request)?;
    let mut writer = PacketWriter::with_packet_size(
        stream,
        request.kind,
        request.bytes_per_checksum,
        packet_data,
    )?;
    writer.set_offset(request.start);
    writer.partial_read = partial_read;
    if let Some(crcs) = request.stored_crcs {
        writer.set_stored_checksums(crcs.to_vec());
    }
    let req_start = request.start;
    let req_len = request.len;

    thread::scope(|scope| {
        let (data_tx, data_rx) = mpsc::sync_channel::<(Vec<u8>, usize)>(PQE_PIPELINE_DEPTH);
        let (free_tx, free_rx) = mpsc::sync_channel::<Vec<u8>>(PQE_PIPELINE_DEPTH);
        let reader_handle = scope.spawn(move || -> io::Result<()> {
            #[cfg(target_os = "linux")]
            let (readahead_file, mut readahead_to) = {
                let ra = if req_len >= READAHEAD_MIN_LEN
                    && file.metadata().map(|meta| meta.is_file()).unwrap_or(false)
                {
                    let _ = rustix::fs::fadvise(
                        &*file,
                        req_start,
                        std::num::NonZeroU64::new(req_len),
                        rustix::fs::Advice::Sequential,
                    );
                    file.try_clone().ok().map(Arc::new)
                } else {
                    None
                };
                let mut to = req_start;
                if let Some(ra_file) = ra.as_ref() {
                    let first = req_len.min(READAHEAD_BYTES);
                    submit_readahead(ra_file, req_start, first);
                    to = req_start.saturating_add(first);
                }
                (ra, to)
            };
            let end = req_start.saturating_add(req_len);
            let mut allocated = 0usize;
            let mut read_total = 0u64;
            while read_total < req_len {
                #[cfg(target_os = "linux")]
                if let Some(ra_file) = readahead_file.as_ref() {
                    let cur = req_start.saturating_add(read_total);
                    if readahead_to < end
                        && cur.saturating_add(READAHEAD_STEP_BYTES) >= readahead_to
                    {
                        let next_len = (end - readahead_to).min(READAHEAD_BYTES);
                        submit_readahead(ra_file, readahead_to, next_len);
                        readahead_to = readahead_to.saturating_add(next_len);
                    }
                }
                let mut buf = match free_rx.try_recv() {
                    Ok(b) => b,
                    Err(_) if allocated < PQE_PIPELINE_DEPTH => {
                        allocated += 1;
                        vec![0u8; packet_data]
                    }
                    Err(_) => match free_rx.recv() {
                        Ok(b) => b,
                        Err(_) => return Ok(()),
                    },
                };
                let want = usize::try_from(req_len - read_total)
                    .unwrap_or(packet_data)
                    .min(packet_data);
                let mut filled = 0usize;
                while filled < want {
                    match file.read(&mut buf[filled..want]) {
                        Ok(0) => break,
                        Ok(n) => filled += n,
                        Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                        Err(err) => return Err(err),
                    }
                }
                if filled == 0 {
                    break;
                }
                read_total = read_total.saturating_add(u64::try_from(filled).unwrap_or(u64::MAX));
                if data_tx.send((buf, filled)).is_err() {
                    return Ok(());
                }
            }
            #[cfg(not(target_os = "linux"))]
            let _ = end;
            Ok(())
        });

        let mut sent = 0u64;
        let write_res = (|| -> io::Result<()> {
            for (buf, filled) in &data_rx {
                writer.write_slice(&buf[..filled])?;
                sent = sent.saturating_add(u64::try_from(filled).unwrap_or(u64::MAX));
                let _ = free_tx.try_send(buf);
            }
            Ok(())
        })();
        drop(data_rx);
        drop(free_tx);
        let read_res = reader_handle
            .join()
            .map_err(|_| io::Error::other("block read thread panicked"))?;
        write_res?;
        read_res?;
        writer.finish(false)?;
        Ok(sent)
    })
}

#[cfg(test)]
fn write_block_packets_buffered<W: Write>(
    stream: &mut W,
    file: &mut File,
    request: BlockPacketRead<'_>,
) -> io::Result<u64> {
    write_block_packets_buffered_sized(stream, file, request, DEFAULT_PACKET_DATA)
}

fn write_block_packets_buffered_sized<W: Write>(
    stream: &mut W,
    file: &mut File,
    request: BlockPacketRead<'_>,
    packet_data: usize,
) -> io::Result<u64> {
    file.seek(SeekFrom::Start(request.start))?;
    #[cfg(target_os = "linux")]
    let (readahead_file, mut readahead_to) = {
        let ra = if request.len >= READAHEAD_MIN_LEN
            && file.metadata().map(|meta| meta.is_file()).unwrap_or(false)
        {
            let _ = rustix::fs::fadvise(
                &*file,
                request.start,
                std::num::NonZeroU64::new(request.len),
                rustix::fs::Advice::Sequential,
            );
            file.try_clone().ok().map(Arc::new)
        } else {
            None
        };
        let mut to = request.start;
        if let Some(ra_file) = ra.as_ref() {
            let first = request.len.min(READAHEAD_BYTES);
            submit_readahead(ra_file, request.start, first);
            to = request.start.saturating_add(first);
        }
        (ra, to)
    };
    let mut writer = PacketWriter::with_packet_size(
        stream,
        request.kind,
        request.bytes_per_checksum,
        packet_data,
    )?;
    writer.set_offset(request.start);
    writer.partial_read = read_ends_inside_chunk(file, &request)?;
    if let Some(crcs) = request.stored_crcs {
        writer.set_stored_checksums(crcs.to_vec());
    }
    let end = request.start.saturating_add(request.len);
    let mut buf = vec![0u8; packet_data];
    let mut sent = 0u64;
    while sent < request.len {
        #[cfg(target_os = "linux")]
        if let Some(ra_file) = readahead_file.as_ref() {
            let cur = request.start.saturating_add(sent);
            if readahead_to < end && cur.saturating_add(READAHEAD_STEP_BYTES) >= readahead_to {
                let next_len = (end - readahead_to).min(READAHEAD_BYTES);
                submit_readahead(ra_file, readahead_to, next_len);
                readahead_to = readahead_to.saturating_add(next_len);
            }
        }
        let want = usize::try_from(request.len - sent)
            .unwrap_or(packet_data)
            .min(packet_data);
        let mut filled = 0usize;
        while filled < want {
            match file.read(&mut buf[filled..want]) {
                Ok(0) => break,
                Ok(n) => filled += n,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
                Err(err) => return Err(err),
            }
        }
        if filled == 0 {
            break;
        }
        writer.write_slice(&buf[..filled])?;
        sent = sent.saturating_add(u64::try_from(filled).unwrap_or(u64::MAX));
    }
    #[cfg(not(target_os = "linux"))]
    let _ = end;
    writer.finish(false)?;
    Ok(sent)
}

/// Hadoop `dfs.datanode.readahead.bytes` default: 4 MiB.
#[cfg(target_os = "linux")]
const READAHEAD_BYTES: u64 = 4 * 1024 * 1024;
/// Issue the next 4 MiB readahead once half the window has been sent.
#[cfg(target_os = "linux")]
const READAHEAD_STEP_BYTES: u64 = 2 * 1024 * 1024;
/// Only trigger readahead on sequential reads at least this large.
#[cfg(target_os = "linux")]
const READAHEAD_MIN_LEN: u64 = 256 * 1024;

#[cfg(target_os = "linux")]
struct ReadaheadReq {
    file: Arc<File>,
    offset: u64,
    len: u64,
}

#[cfg(target_os = "linux")]
fn readahead_pool() -> &'static SyncSender<ReadaheadReq> {
    static POOL: OnceLock<SyncSender<ReadaheadReq>> = OnceLock::new();
    POOL.get_or_init(|| {
        let (tx, rx) = mpsc::sync_channel::<ReadaheadReq>(64);
        let shared = Arc::new(std::sync::Mutex::new(rx));
        for worker_id in 0..2 {
            let rx = Arc::clone(&shared);
            let _ = std::thread::Builder::new()
                .name(format!("dn-readahead-{worker_id}"))
                .spawn(move || loop {
                    let req = {
                        let Ok(guard) = rx.lock() else {
                            break;
                        };
                        guard.recv()
                    };
                    let Ok(req) = req else {
                        break;
                    };
                    let _ = rustix::fs::fadvise(
                        &*req.file,
                        req.offset,
                        std::num::NonZeroU64::new(req.len),
                        rustix::fs::Advice::WillNeed,
                    );
                });
        }
        tx
    })
}

#[cfg(target_os = "linux")]
fn submit_readahead(file: &Arc<File>, offset: u64, len: u64) {
    if len == 0 {
        return;
    }
    let _ = readahead_pool().try_send(ReadaheadReq {
        file: Arc::clone(file),
        offset,
        len,
    });
}

#[cfg(target_os = "linux")]
fn write_block_packets_sendfile(
    stream: &mut TcpStream,
    file: &mut File,
    request: BlockPacketRead<'_>,
) -> io::Result<u64> {
    if request.bytes_per_checksum == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "bytes per checksum must be non-zero",
        ));
    }
    let chunk = u64::from(request.bytes_per_checksum.max(1));
    // Hadoop 3.5.0 BlockSender uses TRANSFERTO_BUFFER_SIZE =
    // max(io.file.buffer.size, 64 KiB). Keep 64 KiB packets so Java
    // BlockReaderRemote sees the same sizes it already accepts.
    let packet = u64::try_from(DEFAULT_PACKET_DATA).unwrap_or(u64::MAX);
    let mut offset = request.start;
    let end = request.start.saturating_add(request.len);
    let mut seqno = 0i64;
    let mut stored_at = 0usize;
    let mut header_buf = Vec::with_capacity(32);
    let mut checksum_buf = Vec::with_capacity((DEFAULT_PACKET_DATA / 512) * 4);
    // Lazily allocated only if a chunk actually needs on-the-fly hashing.
    let mut hash_buf = Vec::new();
    // Match Hadoop BlockSender: hint sequential access and pipeline 4 MiB
    // asynchronous POSIX_FADV_WILLNEED readahead so cold sendfile reads do not
    // stall on synchronous 64 KiB disk round-trips.
    let mut readahead_to = offset;
    let readahead_file = if request.len >= READAHEAD_MIN_LEN {
        let _ = rustix::fs::fadvise(
            &*file,
            request.start,
            std::num::NonZeroU64::new(request.len),
            rustix::fs::Advice::Sequential,
        );
        file.try_clone().ok().map(Arc::new)
    } else {
        None
    };
    if let Some(ra_file) = readahead_file.as_ref() {
        let first = request.len.min(READAHEAD_BYTES);
        submit_readahead(ra_file, offset, first);
        readahead_to = offset.saturating_add(first);
    }
    let partial_read = read_ends_inside_chunk(file, &request)?;
    // Cork so the packet prefix and sendfile payload leave as one segment.
    // Drop clears TCP_CORK on every return path, including errors, so a
    // reused connection with TCP_NODELAY stays usable.
    let cork = TcpCorkGuard::arm(stream);
    while offset < end {
        if let Some(ra_file) = readahead_file.as_ref() {
            if readahead_to < end && offset.saturating_add(READAHEAD_STEP_BYTES) >= readahead_to {
                let next_len = (end - readahead_to).min(READAHEAD_BYTES);
                submit_readahead(ra_file, readahead_to, next_len);
                readahead_to = readahead_to.saturating_add(next_len);
            }
        }
        let data_len = (end - offset).min(packet);
        fill_packet_checksums(
            file,
            request.kind,
            PacketChecksumSpan {
                offset,
                data_len,
                chunk,
                stored_crcs: request.stored_crcs,
                partial_read,
            },
            &mut stored_at,
            PacketChecksumBufs {
                checksums: &mut checksum_buf,
                hash: &mut hash_buf,
            },
        )?;
        write_packet_prefix(
            stream,
            &mut header_buf,
            offset,
            seqno,
            data_len,
            &checksum_buf,
        )?;
        sendfile_all(stream, file, offset, data_len)?;
        offset = offset.saturating_add(data_len);
        seqno = seqno.saturating_add(1);
    }
    checksum_buf.clear();
    write_last_packet(stream, &mut header_buf, end, seqno)?;
    drop(cork);
    stream.flush()?;
    Ok(request.len)
}

/// Holds `TCP_CORK` for the sendfile packet loop and always clears it.
///
/// The guard owns a cloned handle so the packet loop can still write the
/// original stream while cork is armed.
#[cfg(target_os = "linux")]
struct TcpCorkGuard {
    stream: TcpStream,
    armed: bool,
}

#[cfg(target_os = "linux")]
impl TcpCorkGuard {
    fn arm(stream: &TcpStream) -> Option<Self> {
        let cloned = stream.try_clone().ok()?;
        let armed = rustix::net::sockopt::set_tcp_cork(&cloned, true).is_ok();
        Some(Self {
            stream: cloned,
            armed,
        })
    }
}

#[cfg(target_os = "linux")]
impl Drop for TcpCorkGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = rustix::net::sockopt::set_tcp_cork(&self.stream, false);
            self.armed = false;
        }
    }
}

#[cfg(target_os = "linux")]
struct PacketChecksumBufs<'a> {
    checksums: &'a mut Vec<u8>,
    hash: &'a mut Vec<u8>,
}

fn read_ends_inside_chunk(file: &File, request: &BlockPacketRead<'_>) -> io::Result<bool> {
    let chunk = u64::from(request.bytes_per_checksum.max(1));
    let end = request.start.saturating_add(request.len);
    if request.kind == ChecksumKind::Null || request.len == 0 || end.is_multiple_of(chunk) {
        return Ok(false);
    }
    Ok(end < file.metadata()?.len())
}

struct PacketChecksumSpan<'a> {
    partial_read: bool,
    offset: u64,
    data_len: u64,
    chunk: u64,
    stored_crcs: Option<&'a [u8]>,
}

fn fill_packet_checksums(
    file: &File,
    kind: ChecksumKind,
    span: PacketChecksumSpan<'_>,
    stored_at: &mut usize,
    bufs: PacketChecksumBufs<'_>,
) -> io::Result<()> {
    let PacketChecksumBufs {
        checksums: checksum_buf,
        hash: hash_buf,
    } = bufs;
    checksum_buf.clear();
    if kind == ChecksumKind::Null || span.data_len == 0 {
        return Ok(());
    }
    let chunk_usize = usize::try_from(span.chunk).unwrap_or(usize::MAX).max(1);
    let data_len_usize = usize::try_from(span.data_len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "packet does not fit"))?;
    if let Some(crcs) = span.stored_crcs {
        let chunks = data_len_usize.div_ceil(chunk_usize);
        let need = chunks.saturating_mul(4);
        let end_pos = stored_at.saturating_add(need);
        if (data_len_usize % chunk_usize == 0 || (!span.partial_read && end_pos == crcs.len()))
            && end_pos <= crcs.len()
        {
            checksum_buf.extend_from_slice(&crcs[*stored_at..end_pos]);
            *stored_at = end_pos;
            return Ok(());
        }
    }
    let mut done = 0usize;
    while done < data_len_usize {
        let end = (done + chunk_usize).min(data_len_usize);
        let piece_len = end - done;
        let stored = span
            .stored_crcs
            .and_then(|crcs| crcs.get(*stored_at..stored_at.saturating_add(4)));
        // Same rule as [`PacketWriter::fill_checksums`]: a stored CRC covers a
        // full chunk, or the short last chunk of the replica. A read that
        // stops mid-chunk still hashes that tail.
        let use_stored = span.stored_crcs.is_some()
            && (piece_len == chunk_usize
                || (!span.partial_read
                    && span
                        .stored_crcs
                        .is_some_and(|crcs| stored_at.saturating_add(4) == crcs.len())));
        if use_stored {
            let Some(crc) = stored else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "stored checksums are truncated",
                ));
            };
            checksum_buf.extend_from_slice(crc);
        } else {
            if hash_buf.len() < piece_len {
                hash_buf.resize(piece_len.max(chunk_usize), 0);
            }
            let at = span
                .offset
                .saturating_add(u64::try_from(done).unwrap_or(u64::MAX));
            file.read_exact_at(&mut hash_buf[..piece_len], at)?;
            checksum_buf.extend_from_slice(&kind.of_chunk(&hash_buf[..piece_len]).to_be_bytes());
        }
        if span.stored_crcs.is_some() {
            *stored_at = stored_at.saturating_add(4);
        }
        done = end;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn write_packet_prefix(
    stream: &mut TcpStream,
    header_buf: &mut Vec<u8>,
    offset: u64,
    seqno: i64,
    data_len: u64,
    checksums: &[u8],
) -> io::Result<()> {
    let data_len_i32 = i32::try_from(data_len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "packet longer than i32"))?;
    let offset_i64 = i64::try_from(offset).map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidInput, "block offset does not fit i64")
    })?;
    let header = PacketHeaderProto {
        offset_in_block: offset_i64,
        seqno,
        last_packet_in_block: false,
        data_len: data_len_i32,
        sync_block: None,
    };
    header_buf.clear();
    header
        .encode(header_buf)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?;
    write_packet_bytes(stream, header_buf, checksums, data_len)
}

#[cfg(target_os = "linux")]
fn write_last_packet(
    stream: &mut TcpStream,
    header_buf: &mut Vec<u8>,
    offset: u64,
    seqno: i64,
) -> io::Result<()> {
    let offset_i64 = i64::try_from(offset).map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidInput, "block offset does not fit i64")
    })?;
    let header = PacketHeaderProto {
        offset_in_block: offset_i64,
        seqno,
        last_packet_in_block: true,
        data_len: 0,
        sync_block: None,
    };
    header_buf.clear();
    header
        .encode(header_buf)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?;
    write_packet_bytes(stream, header_buf, &[], 0)?;
    Ok(())
}

#[cfg(target_os = "linux")]
fn write_packet_bytes(
    stream: &mut TcpStream,
    header_buf: &[u8],
    checksums: &[u8],
    data_len: u64,
) -> io::Result<()> {
    let header_len = u16::try_from(header_buf.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "packet header is too long"))?;
    let payload_len = 4u32
        .checked_add(u32::try_from(checksums.len()).unwrap_or(u32::MAX))
        .and_then(|n| n.checked_add(u32::try_from(data_len).unwrap_or(u32::MAX)))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "packet length overflow"))?;
    let payload_len = payload_len.to_be_bytes();
    let header_len = header_len.to_be_bytes();
    let mut slices = [
        IoSlice::new(&payload_len),
        IoSlice::new(&header_len),
        IoSlice::new(header_buf),
        IoSlice::new(checksums),
    ];
    write_all_vectored(stream, &mut slices)
}

#[cfg(target_os = "linux")]
fn sendfile_all(
    stream: &TcpStream,
    file: &File,
    mut offset: u64,
    mut remaining: u64,
) -> io::Result<()> {
    while remaining > 0 {
        // `count` is `usize`. A 64 KiB packet fits on 32-bit ARM; clamp anyway
        // so a larger caller cannot pass a length that does not fit `usize`.
        let count = usize::try_from(remaining).unwrap_or(usize::MAX);
        match rustix::fs::sendfile(stream, file, Some(&mut offset), count) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "sendfile wrote 0 bytes",
                ));
            }
            Ok(n) => {
                remaining = remaining.saturating_sub(u64::try_from(n).unwrap_or(u64::MAX));
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => return Err(io::Error::from(err)),
        }
    }
    Ok(())
}

fn write_all_vectored(writer: &mut impl Write, mut slices: &mut [IoSlice<'_>]) -> io::Result<()> {
    while !slices.is_empty() {
        match writer.write_vectored(slices) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "failed to write packet",
                ));
            }
            Ok(n) => IoSlice::advance_slices(&mut slices, n),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

/// One decoded packet. Payload and checksums are slices of [`Self::wire`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Packet {
    pub offset_in_block: u64,
    pub seqno: i64,
    pub last_in_block: bool,
    pub sync_block: bool,
    /// On-wire bytes, including the length prefixes, so a pipeline can forward
    /// this packet without rebuilding it.
    pub wire: Vec<u8>,
    /// Byte range of the chunk checksums inside [`Self::wire`].
    pub checksum_range: std::ops::Range<usize>,
    /// Byte range of the payload inside [`Self::wire`].
    pub data_range: std::ops::Range<usize>,
}

impl Packet {
    /// Payload bytes for this packet only.
    #[must_use]
    pub fn data(&self) -> &[u8] {
        self.wire.get(self.data_range.clone()).unwrap_or(&[])
    }

    /// Chunk checksums from the packet, already split off the payload.
    #[must_use]
    pub fn checksums(&self) -> &[u8] {
        self.wire.get(self.checksum_range.clone()).unwrap_or(&[])
    }
}

/// Verify packet checksums against the payload using the given checksum parameters.
pub fn verify_packet_checksums(
    kind: ChecksumKind,
    bytes_per_checksum: u32,
    packet: &Packet,
) -> io::Result<()> {
    if packet.seqno == -1 && packet.data().is_empty() && !packet.last_in_block {
        return Ok(());
    }
    if !checksums_match(kind, bytes_per_checksum, packet.data(), packet.checksums()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "packet checksum mismatch",
        ));
    }
    Ok(())
}

#[derive(Debug)]
pub struct PacketReader<R> {
    inner: R,
    kind: ChecksumKind,
    bytes_per_checksum: u32,
    prev_seqno: Option<i64>,
    allow_seqno_gaps: bool,
    finished: bool,
    wire: Vec<u8>,
}

impl<R: Read> PacketReader<R> {
    pub fn new(inner: R, kind: ChecksumKind, bytes_per_checksum: u32) -> Result<Self, io::Error> {
        if bytes_per_checksum == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "bytes per checksum must be non-zero",
            ));
        }
        Ok(Self {
            inner,
            kind,
            bytes_per_checksum,
            prev_seqno: None,
            allow_seqno_gaps: false,
            finished: false,
            wire: Vec::new(),
        })
    }

    /// Return the packet buffer so the next read can reuse the allocation.
    pub fn recycle(&mut self, packet: Packet) {
        self.wire = packet.wire;
    }

    /// Return a raw wire buffer so the next read can reuse the allocation.
    pub fn recycle_wire(&mut self, wire: Vec<u8>) {
        self.wire = wire;
    }

    /// Accept nonconsecutive sequence numbers only for incoming block writes.
    /// Reads and replication pulls concatenate packet data and still require
    /// consecutive sequence numbers, as Hadoop's BlockReaderRemote does.
    pub fn for_block_writes(mut self) -> Self {
        self.allow_seqno_gaps = true;
        self
    }

    /// Prepare this reader for the next block on a reused connection.
    pub fn reset_block(&mut self) {
        self.prev_seqno = None;
        self.finished = false;
    }

    /// `Ok(None)` after the packet with `lastPacketInBlock`.
    pub fn read_packet(&mut self) -> io::Result<Option<Packet>> {
        let Some(packet) = self.read_unverified()? else {
            return Ok(None);
        };
        self.verify_packet(&packet)?;
        Ok(Some(packet))
    }

    /// Read a packet without hashing it. The write pipeline forwards first,
    /// then calls [`Self::verify_packet`].
    pub fn read_unverified(&mut self) -> io::Result<Option<Packet>> {
        if self.finished {
            return Ok(None);
        }
        let packet = self.read_one()?;
        // DFSOutputStream heartbeat: seqno -1, no data, not the end of the block.
        if packet.seqno == -1 && packet.data().is_empty() && !packet.last_in_block {
            return Ok(Some(packet));
        }
        // Hadoop `BlockReceiver.receivePacket` does not require consecutive
        // sequence numbers. A repeated hsync with no new data can skip one:
        // `DFSOutputStream.flushOrSync` re-checksums the kept partial chunk into
        // a new packet, then replaces that unsent packet with an empty sync
        // packet whose seqno is one higher.
        if !self.allow_seqno_gaps {
            if let Some(prev) = self.prev_seqno {
                if packet.seqno != prev.saturating_add(1) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("packet seqno {} does not follow {prev}", packet.seqno),
                    ));
                }
            }
            if packet.seqno >= 0 {
                self.prev_seqno = Some(packet.seqno);
            }
        }
        if packet.last_in_block {
            if !packet.data().is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "last packet must be empty",
                ));
            }
            self.finished = true;
        }
        Ok(Some(packet))
    }

    /// Borrow the underlying reader (e.g. to check for buffered or readable bytes).
    pub fn inner(&self) -> &R {
        &self.inner
    }

    /// Check packet checksums against the payload. Call after forwarding.
    pub fn verify_packet(&self, packet: &Packet) -> io::Result<()> {
        verify_packet_checksums(self.kind, self.bytes_per_checksum, packet)
    }

    /// Copy packet payloads to `dst` until the last packet. Returns the byte count.
    pub fn copy_to<W: Write>(&mut self, dst: &mut W) -> io::Result<u64> {
        let mut total = 0u64;
        while let Some(packet) = self.read_packet()? {
            dst.write_all(packet.data())?;
            total = total.saturating_add(u64::try_from(packet.data().len()).unwrap_or(u64::MAX));
            self.recycle(packet);
        }
        Ok(total)
    }

    fn read_one(&mut self) -> io::Result<Packet> {
        let mut prefix = [0u8; 6];
        self.inner.read_exact(&mut prefix)?;
        let payload_len = u32::from_be_bytes(prefix[0..4].try_into().unwrap());
        let header_len = u16::from_be_bytes(prefix[4..6].try_into().unwrap());
        if payload_len < 4 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("packet payload length {payload_len}"),
            ));
        }
        let data_and_checksum = (payload_len - 4) as usize;
        let total = data_and_checksum.saturating_add(usize::from(header_len));
        if total > MAX_PACKET_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("packet is {total} bytes"),
            ));
        }
        let rest_len = usize::from(header_len) + data_and_checksum;
        let wire_len = 6usize.saturating_add(rest_len);
        if self.wire.len() < wire_len {
            self.wire.resize(wire_len, 0);
        } else if self.wire.len() > wire_len {
            self.wire.truncate(wire_len);
        }
        self.wire[..6].copy_from_slice(&prefix);
        self.inner.read_exact(&mut self.wire[6..wire_len])?;
        let header_end = 6usize.saturating_add(usize::from(header_len));
        let header = PacketHeaderProto::decode(&self.wire[6..header_end]).map_err(|err| {
            io::Error::new(io::ErrorKind::InvalidData, format!("packet header: {err}"))
        })?;
        if header.data_len < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "negative packet data length",
            ));
        }
        let data_len = header.data_len as usize;
        let after_header = wire_len.saturating_sub(header_end);
        if data_len > after_header {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "packet data length exceeds the payload",
            ));
        }
        let checksum_len = after_header - data_len;
        let data_start = header_end.saturating_add(checksum_len);
        let offset = u64::try_from(header.offset_in_block)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "negative block offset"))?;
        Ok(Packet {
            offset_in_block: offset,
            seqno: header.seqno,
            last_in_block: header.last_packet_in_block,
            sync_block: header.sync_block.unwrap_or(false),
            checksum_range: header_end..data_start,
            data_range: data_start..wire_len,
            wire: std::mem::take(&mut self.wire),
        })
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn encode_data_packet_into_matches_packet_writer_wire_bytes() {
        let payload: Vec<u8> = (0..(PQE_PACKET_DATA + 1234))
            .map(|i| (i.wrapping_mul(17) & 0xff) as u8)
            .collect();
        let mut via_writer = Vec::new();
        {
            let mut pw = PacketWriter::with_packet_size(
                &mut via_writer,
                ChecksumKind::Crc32c,
                512,
                PQE_PACKET_DATA,
            )
            .unwrap();
            pw.write_slice(&payload[..PQE_PACKET_DATA]).unwrap();
            pw.write_slice(&payload[PQE_PACKET_DATA..]).unwrap();
            pw.finish(false).unwrap();
        }
        let mut via_helper = Vec::new();
        let mut wire = Vec::new();
        let mut hbuf = Vec::new();
        encode_data_packet_into(
            &mut wire,
            &mut hbuf,
            ChecksumKind::Crc32c,
            512,
            0,
            0,
            false,
            &payload[..PQE_PACKET_DATA],
        )
        .unwrap();
        via_helper.extend_from_slice(&wire);
        encode_data_packet_into(
            &mut wire,
            &mut hbuf,
            ChecksumKind::Crc32c,
            512,
            PQE_PACKET_DATA as u64,
            1,
            false,
            &payload[PQE_PACKET_DATA..],
        )
        .unwrap();
        via_helper.extend_from_slice(&wire);
        encode_data_packet_into(
            &mut wire,
            &mut hbuf,
            ChecksumKind::Crc32c,
            512,
            payload.len() as u64,
            2,
            true,
            &[],
        )
        .unwrap();
        via_helper.extend_from_slice(&wire);
        assert_eq!(via_writer, via_helper);
    }

    use super::*;
    use crate::checksum::ChecksumKind;

    struct Short<R>(R);

    impl<R: Read> Read for Short<R> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if buf.is_empty() {
                return Ok(0);
            }
            self.0.read(&mut buf[..1])
        }
    }

    struct Probe<R> {
        inner: R,
        max_buf: usize,
    }

    impl<R: Read> Read for Probe<R> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.max_buf = self.max_buf.max(buf.len());
            self.inner.read(buf)
        }
    }

    fn roundtrip(data: &[u8], packet: usize, chunk: u32) -> Vec<Packet> {
        let mut writer =
            PacketWriter::with_packet_size(Vec::new(), ChecksumKind::Crc32c, chunk, packet)
                .unwrap();
        let mut probe = Probe {
            inner: std::io::Cursor::new(data.to_vec()),
            max_buf: 0,
        };
        let n = writer.write_from(&mut probe).unwrap();
        assert_eq!(n, data.len() as u64);
        assert!(probe.max_buf <= packet);
        writer.finish(true).unwrap();
        let bytes = writer.inner;
        let mut reader = PacketReader::new(
            Short(std::io::Cursor::new(bytes)),
            ChecksumKind::Crc32c,
            chunk,
        )
        .unwrap();
        let mut packets = Vec::new();
        while let Some(packet) = reader.read_packet().unwrap() {
            packets.push(packet);
        }
        assert!(reader.read_packet().unwrap().is_none());
        packets
    }

    #[test]
    fn streams_packets_without_buffering_the_block() {
        let data: Vec<u8> = (0..20).collect();
        let packets = roundtrip(&data, 8, 4);
        assert_eq!(packets.len(), 4);
        assert_eq!(packets[0].data(), (0..8).collect::<Vec<u8>>());
        assert_eq!(packets[0].offset_in_block, 0);
        assert_eq!(packets[0].seqno, 0);
        assert!(!packets[0].last_in_block);
        assert_eq!(packets[1].offset_in_block, 8);
        assert_eq!(packets[2].data(), (16..20).collect::<Vec<u8>>());
        assert!(packets[3].data().is_empty());
        assert!(packets[3].last_in_block);
        assert!(packets[3].sync_block);
        assert_eq!(packets[3].offset_in_block, 20);
        assert_eq!(packets[3].seqno, 3);
        let mut joined = Vec::new();
        for packet in &packets {
            joined.extend_from_slice(packet.data());
        }
        assert_eq!(joined, data);
    }

    #[test]
    fn first_packet_keeps_a_zero_offset_and_checksum() {
        let mut writer =
            PacketWriter::with_packet_size(Vec::new(), ChecksumKind::Crc32c, 512, 64).unwrap();
        writer
            .write_from(&mut std::io::Cursor::new(b"123456789".to_vec()))
            .unwrap();
        writer.finish(false).unwrap();
        let bytes = writer.inner;
        let payload_len = u32::from_be_bytes(bytes[0..4].try_into().unwrap());
        let header_len = u16::from_be_bytes(bytes[4..6].try_into().unwrap()) as usize;
        assert_eq!(payload_len, 4 + 4 + 9);
        let header = &bytes[6..6 + header_len];
        assert_eq!(header[0], 0x09);
        assert_eq!(&header[1..9], &[0; 8]);
        let checksum = &bytes[6 + header_len..6 + header_len + 4];
        assert_eq!(
            checksum,
            &ChecksumKind::Crc32c.of_chunk(b"123456789").to_be_bytes()
        );
        assert_eq!(
            &bytes[6 + header_len + 4..6 + header_len + 4 + 9],
            b"123456789"
        );
    }

    #[test]
    fn flipped_byte_fails_the_checksum() {
        let mut writer = PacketWriter::new(Vec::new(), ChecksumKind::Crc32, 512).unwrap();
        writer
            .write_from(&mut std::io::Cursor::new(b"abcdef".to_vec()))
            .unwrap();
        writer.finish(false).unwrap();
        let mut bytes = writer.inner;
        let header_len = u16::from_be_bytes(bytes[4..6].try_into().unwrap()) as usize;
        bytes[6 + header_len + 4] ^= 0xff;
        let mut reader =
            PacketReader::new(std::io::Cursor::new(bytes), ChecksumKind::Crc32, 512).unwrap();
        let err = reader.read_packet().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    fn packet_bytes_from_file(
        data: &[u8],
        start: u64,
        len: u64,
        send_checksums: bool,
        transfer_to: bool,
    ) -> Vec<u8> {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-rs-sendfile-{}-{}-{}-{}-{}",
            std::process::id(),
            start,
            len,
            u8::from(send_checksums),
            u8::from(transfer_to)
        ));
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("blk");
        std::fs::write(&path, data).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let kind = if send_checksums {
            ChecksumKind::Crc32c
        } else {
            ChecksumKind::Null
        };
        let crcs = checksum_bytes(ChecksumKind::Crc32c, 512, data);
        let chunk = 512u64;
        let first = usize::try_from((start / chunk).saturating_mul(4)).unwrap_or(0);
        let stored = send_checksums.then(|| crcs[first..].to_vec());
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut file = File::open(&path).unwrap();
            write_block_packets(
                &mut stream,
                &mut file,
                BlockPacketRead {
                    kind,
                    bytes_per_checksum: 512,
                    start,
                    len,
                    stored_crcs: stored.as_deref(),
                    transfer_to,
                },
            )
            .unwrap();
        });
        let mut client = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        let mut reader = PacketReader::new(&mut client, kind, 512).unwrap();
        let mut wire = Vec::new();
        let mut payload = Vec::new();
        while let Some(packet) = reader.read_packet().unwrap() {
            wire.extend_from_slice(&packet.wire);
            payload.extend_from_slice(packet.data());
            if packet.last_in_block {
                break;
            }
        }
        assert_eq!(payload, data[start as usize..(start + len) as usize]);
        let _ = std::fs::remove_dir_all(&dir);
        wire
    }

    #[test]
    fn sendfile_packets_match_buffered_wire_bytes() {
        let data: Vec<u8> = (0..70_000).map(|i| (i % 251) as u8).collect();
        let buffered = packet_bytes_from_file(&data, 0, data.len() as u64, true, false);
        let sendfile = packet_bytes_from_file(&data, 0, data.len() as u64, true, true);
        assert_eq!(sendfile, buffered);
        let offset = packet_bytes_from_file(&data, 512, 600, true, true);
        let offset_buffered = packet_bytes_from_file(&data, 512, 600, true, false);
        assert_eq!(offset, offset_buffered);
        let no_crc = packet_bytes_from_file(&data, 100, 50, false, true);
        let no_crc_buffered = packet_bytes_from_file(&data, 100, 50, false, false);
        assert_eq!(no_crc, no_crc_buffered);
        let empty = packet_bytes_from_file(&data, 0, 0, true, true);
        let empty_buffered = packet_bytes_from_file(&data, 0, 0, true, false);
        assert_eq!(empty, empty_buffered);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn sendfile_clears_tcp_cork_after_success_and_keeps_nodelay() {
        let data: Vec<u8> = (0..70_000).map(|i| (i % 251) as u8).collect();
        let dir = std::env::temp_dir().join(format!("hdfs-rs-cork-ok-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("blk");
        std::fs::write(&path, &data).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let path_bg = path.clone();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.set_nodelay(true).unwrap();
            let mut file = File::open(&path_bg).unwrap();
            write_block_packets(
                &mut stream,
                &mut file,
                BlockPacketRead {
                    kind: ChecksumKind::Crc32c,
                    bytes_per_checksum: 512,
                    start: 0,
                    len: data.len() as u64,
                    stored_crcs: None,
                    transfer_to: true,
                },
            )
            .unwrap();
            assert!(
                !rustix::net::sockopt::tcp_cork(&stream).unwrap(),
                "TCP_CORK must be cleared after the last packet"
            );
            assert!(stream.nodelay().unwrap());
            // Connection reuse: a second sendfile on the same socket.
            let mut file = File::open(&path_bg).unwrap();
            write_block_packets(
                &mut stream,
                &mut file,
                BlockPacketRead {
                    kind: ChecksumKind::Crc32c,
                    bytes_per_checksum: 512,
                    start: 0,
                    len: 1024,
                    stored_crcs: None,
                    transfer_to: true,
                },
            )
            .unwrap();
            assert!(!rustix::net::sockopt::tcp_cork(&stream).unwrap());
            assert!(stream.nodelay().unwrap());
        });
        let mut client = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        let mut reader = PacketReader::new(&mut client, ChecksumKind::Crc32c, 512).unwrap();
        let mut first = Vec::new();
        while let Some(packet) = reader.read_packet().unwrap() {
            first.extend_from_slice(packet.data());
            if packet.last_in_block {
                break;
            }
        }
        assert_eq!(first.len(), 70_000);
        let mut reader = PacketReader::new(&mut client, ChecksumKind::Crc32c, 512).unwrap();
        let mut second = Vec::new();
        while let Some(packet) = reader.read_packet().unwrap() {
            second.extend_from_slice(packet.data());
            if packet.last_in_block {
                break;
            }
        }
        assert_eq!(second.len(), 1024);
        server.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn sendfile_clears_tcp_cork_after_error() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-cork-err-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("blk");
        std::fs::write(&path, vec![3u8; 100]).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let path_bg = path.clone();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.set_nodelay(true).unwrap();
            let mut file = File::open(&path_bg).unwrap();
            let err = write_block_packets(
                &mut stream,
                &mut file,
                BlockPacketRead {
                    kind: ChecksumKind::Crc32c,
                    bytes_per_checksum: 512,
                    start: 0,
                    len: 4096,
                    stored_crcs: None,
                    transfer_to: true,
                },
            )
            .unwrap_err();
            assert_ne!(err.kind(), io::ErrorKind::InvalidInput);
            assert!(
                !rustix::net::sockopt::tcp_cork(&stream).unwrap(),
                "TCP_CORK must be cleared after a sendfile error"
            );
            assert!(stream.nodelay().unwrap());
        });
        let client = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        drop(client);
        server.join().unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn encode_block(data: &[u8]) -> Vec<u8> {
        let mut writer = PacketWriter::new(Vec::new(), ChecksumKind::Crc32c, 512).unwrap();
        writer
            .write_from(&mut std::io::Cursor::new(data.to_vec()))
            .unwrap();
        writer.finish(false).unwrap();
        writer.inner
    }

    #[test]
    fn packet_reader_reuses_one_wire_buffer_across_blocks() {
        let first = encode_block(b"block-one-bytes");
        let second = encode_block(&(0..70_000).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let mut joined = first.clone();
        joined.extend_from_slice(&second);
        let mut reader =
            PacketReader::new(std::io::Cursor::new(joined), ChecksumKind::Crc32c, 512).unwrap();
        let mut got_first = Vec::new();
        while let Some(packet) = reader.read_packet().unwrap() {
            assert_eq!(
                packet.data(),
                &packet.wire[packet.data_range.clone()],
                "payload is a slice of the wire buffer"
            );
            assert_eq!(
                packet.checksums(),
                &packet.wire[packet.checksum_range.clone()]
            );
            got_first.extend_from_slice(packet.data());
            let last = packet.last_in_block;
            reader.recycle(packet);
            if last {
                break;
            }
        }
        assert_eq!(got_first, b"block-one-bytes");
        reader.reset_block();
        let mut got_second = Vec::new();
        while let Some(packet) = reader.read_packet().unwrap() {
            reader.verify_packet(&packet).unwrap();
            got_second.extend_from_slice(packet.data());
            let last = packet.last_in_block;
            reader.recycle(packet);
            if last {
                break;
            }
        }
        assert_eq!(got_second.len(), 70_000);
        assert!(reader.read_packet().unwrap().is_none());
    }

    #[test]
    fn verify_packet_rejects_a_flipped_payload_byte_in_place() {
        let mut writer = PacketWriter::new(Vec::new(), ChecksumKind::Crc32c, 512).unwrap();
        writer
            .write_from(&mut std::io::Cursor::new(vec![9u8; 1024]))
            .unwrap();
        writer.finish(false).unwrap();
        let mut reader = PacketReader::new(
            std::io::Cursor::new(writer.inner),
            ChecksumKind::Crc32c,
            512,
        )
        .unwrap();
        let mut packet = reader.read_unverified().unwrap().unwrap();
        reader.verify_packet(&packet).unwrap();
        let at = packet.data_range.start;
        packet.wire[at] ^= 0xff;
        let err = reader.verify_packet(&packet).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn accepts_seqno_gap_from_repeated_hsync_empty_sync_packet() {
        // Java DFSOutputStream, second hsync with no new data after a partial
        // chunk: packet seqno 0 carries the data, then the
        // empty sync packet arrives with seqno 2 (seqno 1 was allocated for a
        // packet that was never sent).
        let mut writer =
            PacketWriter::with_packet_size(Vec::new(), ChecksumKind::Crc32c, 512, 64 * 1024)
                .unwrap();
        writer.write_slice(&[7u8; 1000]).unwrap();
        writer.next_seqno = 2;
        writer.write_empty_non_last().unwrap();
        writer.finish(false).unwrap();
        let mut reader = PacketReader::new(
            std::io::Cursor::new(writer.inner),
            ChecksumKind::Crc32c,
            512,
        )
        .unwrap()
        .for_block_writes();
        let mut seqnos = Vec::new();
        while let Some(packet) = reader.read_packet().unwrap() {
            seqnos.push((packet.seqno, packet.sync_block, packet.last_in_block));
            let last = packet.last_in_block;
            reader.recycle(packet);
            if last {
                break;
            }
        }
        assert_eq!(
            seqnos,
            vec![(0, false, false), (2, true, false), (3, false, true)]
        );
    }
    #[test]
    fn read_packets_still_reject_gaps_duplicates_and_out_of_order_seqnos() {
        for bad in [0, 1, 3] {
            let mut writer =
                PacketWriter::with_packet_size(Vec::new(), ChecksumKind::Crc32c, 512, 512).unwrap();
            writer.write_slice(&[1u8; 512]).unwrap();
            writer.write_slice(&[2u8; 512]).unwrap();
            writer.next_seqno = bad;
            writer.write_slice(&[3u8; 512]).unwrap();
            writer.finish(false).unwrap();
            let mut reader = PacketReader::new(
                std::io::Cursor::new(writer.inner),
                ChecksumKind::Crc32c,
                512,
            )
            .unwrap();
            for expected in 0..2 {
                let packet = reader.read_packet().unwrap().unwrap();
                assert_eq!(packet.seqno, expected);
                reader.recycle(packet);
            }
            let err = reader.read_packet().unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert_eq!(
                err.to_string(),
                format!("packet seqno {bad} does not follow 1")
            );

            // An empty final packet on a read is also checked.
            let mut writer =
                PacketWriter::with_packet_size(Vec::new(), ChecksumKind::Crc32c, 512, 512).unwrap();
            writer.write_slice(&[1u8; 512]).unwrap();
            writer.write_slice(&[2u8; 512]).unwrap();
            writer.next_seqno = bad;
            writer.finish(false).unwrap();
            let mut out = Vec::new();
            let mut reader = PacketReader::new(
                std::io::Cursor::new(writer.inner),
                ChecksumKind::Crc32c,
                512,
            )
            .unwrap();
            assert_eq!(
                reader.copy_to(&mut out).unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
    }

    #[test]
    fn block_write_accepts_duplicate_and_out_of_order_seqnos_and_stops_at_last() {
        let mut writer =
            PacketWriter::with_packet_size(Vec::new(), ChecksumKind::Crc32c, 512, 512).unwrap();
        for seqno in [0, 0, 5, 2] {
            writer.next_seqno = seqno;
            writer.write_slice(&[seqno as u8; 512]).unwrap();
        }
        writer.next_seqno = 9;
        writer.finish(false).unwrap();
        writer.write_slice(&[8u8; 512]).unwrap();
        let mut reader = PacketReader::new(
            std::io::Cursor::new(writer.inner),
            ChecksumKind::Crc32c,
            512,
        )
        .unwrap()
        .for_block_writes();
        let mut seqnos = Vec::new();
        while let Some(packet) = reader.read_packet().unwrap() {
            seqnos.push(packet.seqno);
        }
        assert_eq!(seqnos, vec![0, 0, 5, 2, 9]);
    }
}
