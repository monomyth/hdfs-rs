//! TCP `DataTransferProtocol` block reads used when short-circuit is unavailable.

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use hdfs_proto::vendor::hadoop::hdfs::{
    BaseHeaderProto, BlockOpResponseProto, ChecksumTypeProto, ClientOperationHeaderProto,
    ExtendedBlockProto, OpReadBlockProto, PacketHeaderProto, ReadOpChecksumInfoProto, Status,
};
use hdfs_proto::HdfsError;
use prost::Message;

use crate::blocks::{BlockLoc, DataNode};
use crate::checksum::ChecksumKind;

const DATA_TRANSFER_VERSION: u16 = 28;
const OP_READ_BLOCK: u8 = 81;
const MAX_PACKET_SIZE: usize = 1024 * 1024 + 64 * 1024;

pub fn tcp_read_block(
    client_name: &str,
    loc: &BlockLoc,
    offset: u64,
    length: u64,
) -> Result<Vec<u8>, HdfsError> {
    if loc.locations.is_empty() {
        return Err(HdfsError::InvalidArgument("block has no datanode".into()));
    }
    let mut last = HdfsError::Protocol("block has no datanode".into());
    for node in &loc.locations {
        match tcp_read_one(client_name, loc, node, offset, length) {
            Ok(bytes) => return Ok(bytes),
            Err(err) => last = err,
        }
    }
    Err(last)
}

fn tcp_read_one(
    client_name: &str,
    loc: &BlockLoc,
    node: &DataNode,
    offset: u64,
    length: u64,
) -> Result<Vec<u8>, HdfsError> {
    let mut stream = connect_dn(node)?;
    stream
        .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
        .map_err(io_err)?;
    stream.write_all(&[OP_READ_BLOCK]).map_err(io_err)?;
    let op = OpReadBlockProto {
        header: ClientOperationHeaderProto {
            base_header: BaseHeaderProto {
                block: ExtendedBlockProto {
                    pool_id: loc.pool_id.clone(),
                    block_id: loc.block_id,
                    generation_stamp: loc.generation,
                    num_bytes: Some(loc.length),
                },
                token: loc.token.clone(),
                trace_info: None,
            },
            client_name: client_name.to_string(),
        },
        offset,
        len: length,
        send_checksums: Some(true),
        caching_strategy: None,
    };
    write_delimited(&mut stream, &op.encode_to_vec()).map_err(io_err)?;
    let bytes = read_delimited(&mut stream).map_err(io_err)?;
    let resp = BlockOpResponseProto::decode(bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if resp.status != Status::Success as i32 {
        return Err(HdfsError::Protocol(format!(
            "read block {} status {}",
            loc.block_id, resp.status
        )));
    }
    let info = resp.read_op_checksum_info.ok_or_else(|| {
        HdfsError::Protocol(format!("read block {} omitted checksum info", loc.block_id))
    })?;
    let mut raw = read_packets(&mut stream, &info)?;
    let skip = usize::try_from(offset.saturating_sub(info.chunk_offset))
        .map_err(|_| HdfsError::Protocol("read offset does not fit this platform".into()))?;
    let take = usize::try_from(length)
        .map_err(|_| HdfsError::Protocol("read length does not fit this platform".into()))?;
    let end = skip
        .checked_add(take)
        .ok_or_else(|| HdfsError::Protocol("read length overflow".into()))?;
    if end > raw.len() {
        return Err(HdfsError::Protocol(format!(
            "read {offset}+{length} returned {} bytes",
            raw.len()
        )));
    }
    Ok(raw.drain(skip..end).collect())
}

fn connect_dn(node: &DataNode) -> Result<hdfs_pqe::TransferStream, HdfsError> {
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

fn read_packets(
    stream: &mut impl Read,
    info: &ReadOpChecksumInfoProto,
) -> Result<Vec<u8>, HdfsError> {
    let kind = match ChecksumTypeProto::try_from(info.checksum.r#type) {
        Ok(ChecksumTypeProto::ChecksumCrc32) => ChecksumKind::Crc32,
        Ok(ChecksumTypeProto::ChecksumCrc32c) => ChecksumKind::Crc32c,
        _ => ChecksumKind::Null,
    };
    let bpc = info.checksum.bytes_per_checksum.max(1);
    let mut raw = Vec::new();
    loop {
        let packet = read_one_packet(stream, kind, bpc)?;
        if packet.seqno != -1 {
            raw.extend_from_slice(&packet.data);
        }
        if packet.last {
            break;
        }
    }
    Ok(raw)
}

struct Packet {
    seqno: i64,
    last: bool,
    data: Vec<u8>,
}

fn read_one_packet(
    stream: &mut impl Read,
    kind: ChecksumKind,
    bpc: u32,
) -> Result<Packet, HdfsError> {
    let mut prefix = [0u8; 6];
    stream.read_exact(&mut prefix).map_err(io_err)?;
    let payload_len = u32::from_be_bytes(prefix[0..4].try_into().unwrap_or([0; 4]));
    let header_len = u16::from_be_bytes(prefix[4..6].try_into().unwrap_or([0; 2]));
    if payload_len < 4 {
        return Err(HdfsError::Protocol(format!(
            "packet payload length {payload_len}"
        )));
    }
    let data_and_checksum = (payload_len - 4) as usize;
    let total = data_and_checksum.saturating_add(usize::from(header_len));
    if total > MAX_PACKET_SIZE {
        return Err(HdfsError::Protocol(format!("packet is {total} bytes")));
    }
    let mut rest = vec![0u8; usize::from(header_len) + data_and_checksum];
    stream.read_exact(&mut rest).map_err(io_err)?;
    let header = PacketHeaderProto::decode(&rest[..usize::from(header_len)])
        .map_err(|err| HdfsError::Protocol(format!("packet header: {err}")))?;
    let data_len = usize::try_from(header.data_len.max(0)).unwrap_or(0);
    let checksum_len = if kind == ChecksumKind::Null || bpc == 0 {
        0
    } else {
        data_len.div_ceil(bpc as usize).saturating_mul(kind.width())
    };
    let body = &rest[usize::from(header_len)..];
    if body.len() < checksum_len + data_len {
        return Err(HdfsError::Protocol("packet body is truncated".into()));
    }
    let checksums = &body[..checksum_len];
    let data = body[checksum_len..checksum_len + data_len].to_vec();
    if kind != ChecksumKind::Null {
        let mut at = 0usize;
        let mut crc_at = 0usize;
        while at < data.len() {
            let take = (bpc as usize).min(data.len() - at);
            let expect =
                u32::from_be_bytes(checksums[crc_at..crc_at + 4].try_into().unwrap_or([0; 4]));
            if kind.of_chunk(&data[at..at + take]) != expect {
                return Err(HdfsError::Protocol("packet checksum mismatch".into()));
            }
            at += take;
            crc_at += 4;
        }
    }
    Ok(Packet {
        seqno: header.seqno,
        last: header.last_packet_in_block,
        data,
    })
}

pub fn read_delimited(input: &mut impl Read) -> std::io::Result<Vec<u8>> {
    let mut len = 0u64;
    let mut shift = 0;
    for _ in 0..10 {
        let mut byte = [0u8; 1];
        input.read_exact(&mut byte)?;
        len |= u64::from(byte[0] & 0x7f) << shift;
        if byte[0] & 0x80 == 0 {
            let len = usize::try_from(len).unwrap_or(usize::MAX);
            if len > 8 * 1024 * 1024 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "delimited message too large",
                ));
            }
            let mut buf = vec![0u8; len];
            input.read_exact(&mut buf)?;
            return Ok(buf);
        }
        shift += 7;
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        "varint",
    ))
}

pub fn write_delimited(output: &mut impl Write, bytes: &[u8]) -> std::io::Result<()> {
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

fn io_err(err: std::io::Error) -> HdfsError {
    HdfsError::Protocol(err.to_string())
}
