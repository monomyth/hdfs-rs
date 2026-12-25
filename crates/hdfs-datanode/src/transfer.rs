//! Streaming `DataTransferProtocol` packets.
//!
//! A packet is a 4-byte payload length, a 2-byte header length, a
//! `PacketHeaderProto`, checksums, then data. The payload length includes its
//! own 4 bytes plus checksums and data, and does not include the header.
//! That layout is unchanged from Hadoop 2.7 through 3.5.0.
//!
//! One packet is in memory at a time. Block offsets and the total byte count
//! are `u64`. The header's `sfixed64` / `sfixed32` fields are the wire types.

use std::io::{self, IoSlice, Read, Write};

use hdfs_proto::vendor::hadoop::hdfs::PacketHeaderProto;
use prost::Message;

use crate::checksum::{checksum_bytes, ChecksumKind};

/// One packet plus its header. The Java client default is 64 KiB. A peer
/// cannot ask this process to buffer a 16 MiB packet on a 483 MB board.
pub const MAX_PACKET_SIZE: usize = 1024 * 1024 + 64 * 1024;
/// `dfs.bytes-per-checksum` default.
pub const DEFAULT_BYTES_PER_CHECKSUM: u32 = 512;
/// `dfs.client-write-packet-size` default. This is one packet, not a block.
pub const DEFAULT_PACKET_DATA: usize = 65_536;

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
                let use_stored =
                    piece.len() == chunk || self.stored_at + 4 == self.stored_crcs.len();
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

/// One decoded packet. `data` is this packet only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Packet {
    pub offset_in_block: u64,
    pub seqno: i64,
    pub last_in_block: bool,
    pub sync_block: bool,
    pub data: Vec<u8>,
    /// Chunk checksums from the packet, already split off the payload.
    pub checksums: Vec<u8>,
    /// On-wire bytes, including the length prefixes, so a pipeline can forward
    /// this packet without rebuilding it.
    pub wire: Vec<u8>,
}

#[derive(Debug)]
pub struct PacketReader<R> {
    inner: R,
    kind: ChecksumKind,
    bytes_per_checksum: u32,
    prev_seqno: Option<i64>,
    finished: bool,
    rest: Vec<u8>,
    wire: Vec<u8>,
    data: Vec<u8>,
    checksums: Vec<u8>,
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
            finished: false,
            rest: Vec::new(),
            wire: Vec::new(),
            data: Vec::new(),
            checksums: Vec::new(),
        })
    }

    /// Return packet buffers so the next read can reuse the allocations.
    pub fn recycle(&mut self, packet: Packet) {
        self.wire = packet.wire;
        self.data = packet.data;
        self.checksums = packet.checksums;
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
        if packet.seqno == -1 && packet.data.is_empty() && !packet.last_in_block {
            return Ok(Some(packet));
        }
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
        if packet.last_in_block {
            if !packet.data.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "last packet must be empty",
                ));
            }
            self.finished = true;
        }
        Ok(Some(packet))
    }

    /// Check packet checksums against the payload. Call after forwarding.
    pub fn verify_packet(&self, packet: &Packet) -> io::Result<()> {
        if packet.seqno == -1 && packet.data.is_empty() && !packet.last_in_block {
            return Ok(());
        }
        let expected = checksum_bytes(self.kind, self.bytes_per_checksum, &packet.data);
        if packet.checksums != expected {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "packet checksum mismatch",
            ));
        }
        Ok(())
    }

    /// Copy packet payloads to `dst` until the last packet. Returns the byte count.
    pub fn copy_to<W: Write>(&mut self, dst: &mut W) -> io::Result<u64> {
        let mut total = 0u64;
        while let Some(packet) = self.read_packet()? {
            dst.write_all(&packet.data)?;
            total = total.saturating_add(u64::try_from(packet.data.len()).unwrap_or(u64::MAX));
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
        self.rest.resize(rest_len, 0);
        self.inner.read_exact(&mut self.rest)?;
        self.wire.clear();
        self.wire.extend_from_slice(&prefix);
        self.wire.extend_from_slice(&self.rest);
        let header =
            PacketHeaderProto::decode(&self.rest[..usize::from(header_len)]).map_err(|err| {
                io::Error::new(io::ErrorKind::InvalidData, format!("packet header: {err}"))
            })?;
        if header.data_len < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "negative packet data length",
            ));
        }
        let data_len = header.data_len as usize;
        let after_header = &self.rest[usize::from(header_len)..];
        if data_len > after_header.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "packet data length exceeds the payload",
            ));
        }
        let checksum_len = after_header.len() - data_len;
        self.checksums.clear();
        self.checksums
            .extend_from_slice(&after_header[..checksum_len]);
        self.data.clear();
        self.data.extend_from_slice(&after_header[checksum_len..]);
        let offset = u64::try_from(header.offset_in_block)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "negative block offset"))?;
        Ok(Packet {
            offset_in_block: offset,
            seqno: header.seqno,
            last_in_block: header.last_packet_in_block,
            sync_block: header.sync_block.unwrap_or(false),
            data: std::mem::take(&mut self.data),
            checksums: std::mem::take(&mut self.checksums),
            wire: std::mem::take(&mut self.wire),
        })
    }
}

#[cfg(test)]
mod tests {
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
        assert_eq!(packets[0].data, (0..8).collect::<Vec<u8>>());
        assert_eq!(packets[0].offset_in_block, 0);
        assert_eq!(packets[0].seqno, 0);
        assert!(!packets[0].last_in_block);
        assert_eq!(packets[1].offset_in_block, 8);
        assert_eq!(packets[2].data, (16..20).collect::<Vec<u8>>());
        assert!(packets[3].data.is_empty());
        assert!(packets[3].last_in_block);
        assert!(packets[3].sync_block);
        assert_eq!(packets[3].offset_in_block, 20);
        assert_eq!(packets[3].seqno, 3);
        let mut joined = Vec::new();
        for packet in &packets {
            joined.extend_from_slice(&packet.data);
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
}
