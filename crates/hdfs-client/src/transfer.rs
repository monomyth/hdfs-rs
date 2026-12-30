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
    write_op_header(&mut stream, OP_READ_BLOCK, &op.encode_to_vec()).map_err(io_err)?;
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
    let skip = usize::try_from(offset.saturating_sub(info.chunk_offset))
        .map_err(|_| HdfsError::Protocol("read offset does not fit this platform".into()))?;
    let take = usize::try_from(length)
        .map_err(|_| HdfsError::Protocol("read length does not fit this platform".into()))?;
    read_packets_into(&mut stream, &info, offset, length, skip, take)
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

fn write_op_header(output: &mut impl Write, opcode: u8, bytes: &[u8]) -> std::io::Result<()> {
    let mut frame = Vec::with_capacity(3 + 10 + bytes.len());
    frame.extend_from_slice(&DATA_TRANSFER_VERSION.to_be_bytes());
    frame.push(opcode);
    let mut len = bytes.len();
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
    frame.extend_from_slice(bytes);
    output.write_all(&frame)?;
    output.flush()
}

fn read_packets_into(
    stream: &mut impl Read,
    info: &ReadOpChecksumInfoProto,
    offset: u64,
    length: u64,
    mut skip: usize,
    want: usize,
) -> Result<Vec<u8>, HdfsError> {
    let kind = match ChecksumTypeProto::try_from(info.checksum.r#type) {
        Ok(ChecksumTypeProto::ChecksumCrc32) => ChecksumKind::Crc32,
        Ok(ChecksumTypeProto::ChecksumCrc32c) => ChecksumKind::Crc32c,
        _ => ChecksumKind::Null,
    };
    let bpc = info.checksum.bytes_per_checksum.max(1);
    let mut out = Vec::with_capacity(want);
    let mut rest = Vec::new();
    let mut total_received = 0usize;
    loop {
        let (seqno, last, data_range) = read_one_packet_into(stream, kind, bpc, &mut rest)?;
        if seqno != -1 {
            let data = &rest[data_range];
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
        if last {
            break;
        }
    }
    if out.len() < want {
        return Err(HdfsError::Protocol(format!(
            "read {offset}+{length} returned {total_received} bytes"
        )));
    }
    Ok(out)
}

fn read_one_packet_into(
    stream: &mut impl Read,
    kind: ChecksumKind,
    bpc: u32,
    rest: &mut Vec<u8>,
) -> Result<(i64, bool, std::ops::Range<usize>), HdfsError> {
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
    if rest.len() < total {
        rest.resize(total, 0);
    }
    stream.read_exact(&mut rest[..total]).map_err(io_err)?;
    let hlen = usize::from(header_len);
    let header = PacketHeaderProto::decode(&rest[..hlen])
        .map_err(|err| HdfsError::Protocol(format!("packet header: {err}")))?;
    let data_len = usize::try_from(header.data_len.max(0)).unwrap_or(0);
    let checksum_len = if kind == ChecksumKind::Null || bpc == 0 {
        0
    } else {
        data_len.div_ceil(bpc as usize).saturating_mul(kind.width())
    };
    let body_len = total - hlen;
    if body_len < checksum_len + data_len {
        return Err(HdfsError::Protocol("packet body is truncated".into()));
    }
    let data_start = hlen + checksum_len;
    let data_end = data_start + data_len;
    if kind != ChecksumKind::Null {
        let checksums = &rest[hlen..data_start];
        let data = &rest[data_start..data_end];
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
    Ok((
        header.seqno,
        header.last_packet_in_block,
        data_start..data_end,
    ))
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
