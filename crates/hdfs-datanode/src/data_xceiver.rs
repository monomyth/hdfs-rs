//! DataTransferProtocol on the DataNode data port.
//!
//! Version 28, then one op byte, then a delimited protobuf. Reads and writes
//! stream one packet at a time. A write with downstream targets is forwarded
//! on a second connection; this process does not buffer the block.
//!
//! Files land under `blocks/` in the data directory. That is not Java's
//! `blk_*` layout.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::Path;
use std::time::Duration;

use hdfs_proto::vendor::hadoop::hdfs::{
    BlockOpResponseProto, ChecksumProto, ChecksumTypeProto, DatanodeIdProto, DatanodeInfoProto,
    OpReadBlockProto, OpWriteBlockProto, PipelineAckProto, ReadOpChecksumInfoProto, Status,
};
use prost::Message;

use crate::checksum::ChecksumKind;
use crate::messages::Registration;
use crate::metrics::DnMetrics;
use crate::storage::BlockStorage;
use crate::transfer::{
    PacketReader, PacketWriter, DEFAULT_BYTES_PER_CHECKSUM, DEFAULT_PACKET_DATA,
};

const DATA_TRANSFER_VERSION: u16 = 28;
const OP_WRITE_BLOCK: u8 = 80;
const OP_READ_BLOCK: u8 = 81;

pub fn handle_connection(
    mut stream: TcpStream,
    storage: &BlockStorage,
    metrics: &DnMetrics,
    identity: &Registration,
) {
    stream.set_nodelay(true).ok();
    let _ = stream.set_read_timeout(Some(Duration::from_secs(120)));
    if let Err(err) = dispatch(&mut stream, storage, metrics, identity) {
        tracing::debug!(%err, "data connection closed");
    }
}

fn dispatch(
    stream: &mut TcpStream,
    storage: &BlockStorage,
    metrics: &DnMetrics,
    identity: &Registration,
) -> io::Result<()> {
    let mut version = [0u8; 2];
    stream.read_exact(&mut version)?;
    if u16::from_be_bytes(version) != DATA_TRANSFER_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "data transfer version",
        ));
    }
    let mut op = [0u8; 1];
    stream.read_exact(&mut op)?;
    let body = read_delimited(stream)?;
    match op[0] {
        OP_WRITE_BLOCK => write_block(stream, &body, storage, metrics, identity),
        OP_READ_BLOCK => read_block(stream, &body, storage, metrics),
        _ => {
            write_response(
                stream,
                Status::ErrorUnsupported,
                None,
                Some("op is not implemented"),
            )?;
            Ok(())
        }
    }
}

fn write_block(
    upstream: &mut TcpStream,
    body: &[u8],
    storage: &BlockStorage,
    metrics: &DnMetrics,
    identity: &Registration,
) -> io::Result<()> {
    let op = OpWriteBlockProto::decode(body)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    let block_id = op.header.base_header.block.block_id;
    if block_id == 0 {
        write_response(upstream, Status::ErrorInvalid, None, Some("block id 0"))?;
        return Ok(());
    }
    let kind = kind_of(op.requested_checksum.r#type);
    let bpc = op.requested_checksum.bytes_per_checksum.max(1);
    let mut downstream = connect_downstream(&op, identity)?;
    if let Some(next) = downstream.as_mut() {
        let status = read_response_status(next)?;
        if status != Status::Success as i32 {
            write_response(upstream, Status::Error, None, Some("downstream refused"))?;
            return Ok(());
        }
    }
    write_response(upstream, Status::Success, None, None)?;

    let path = storage.block_file(block_id);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(&path)?;
    let mut read_half = upstream.try_clone()?;
    let mut reader = PacketReader::new(&mut read_half, kind, bpc)?;
    let mut written = 0u64;
    while let Some(packet) = reader.read_packet()? {
        if !packet.data.is_empty() {
            file.seek(SeekFrom::Start(packet.offset_in_block))?;
            file.write_all(&packet.data)?;
            written = written.saturating_add(u64::try_from(packet.data.len()).unwrap_or(0));
        }
        if packet.sync_block || packet.last_in_block {
            file.flush()?;
        }
        let mut replies = vec![Status::Success as i32];
        if let Some(next) = downstream.as_mut() {
            next.write_all(&packet.wire)?;
            let ack = read_ack(next)?;
            replies.extend(ack.reply);
        }
        write_ack(upstream, packet.seqno, &replies)?;
        if packet.last_in_block {
            break;
        }
    }
    write_sidecar(&storage.sidecar_file(block_id), &op, written)?;
    metrics.add_bytes_written(written);
    Ok(())
}

fn read_block(
    stream: &mut TcpStream,
    body: &[u8],
    storage: &BlockStorage,
    metrics: &DnMetrics,
) -> io::Result<()> {
    let op = OpReadBlockProto::decode(body)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err.to_string()))?;
    let block_id = op.header.base_header.block.block_id;
    let path = storage.block_file(block_id);
    if !path.is_file() {
        write_response(stream, Status::Error, None, Some("block not found"))?;
        return Ok(());
    }
    let (kind, bpc) = read_sidecar(&storage.sidecar_file(block_id))
        .unwrap_or((ChecksumKind::Crc32c, DEFAULT_BYTES_PER_CHECKSUM));
    let send_checksums = op.send_checksums.unwrap_or(true);
    let kind = if send_checksums {
        kind
    } else {
        ChecksumKind::Null
    };
    let chunk = u64::from(bpc.max(1));
    let chunk_offset = op.offset - (op.offset % chunk);
    let info = ReadOpChecksumInfoProto {
        checksum: ChecksumProto {
            r#type: proto_type(kind),
            bytes_per_checksum: bpc,
        },
        chunk_offset,
    };
    write_response(stream, Status::Success, Some(info), None)?;
    let mut file = File::open(&path)?;
    let file_len = file.metadata()?.len();
    let end = op.offset.saturating_add(op.len).min(file_len);
    let start = chunk_offset.min(file_len);
    file.seek(SeekFrom::Start(start))?;
    let mut limited = file.take(end.saturating_sub(start));
    let mut writer = PacketWriter::with_packet_size(&mut *stream, kind, bpc, DEFAULT_PACKET_DATA)?;
    writer.set_offset(start);
    let sent = writer.write_from(&mut limited)?;
    writer.finish(false)?;
    metrics.add_bytes_read(sent);
    Ok(())
}

fn connect_downstream(
    op: &OpWriteBlockProto,
    identity: &Registration,
) -> io::Result<Option<TcpStream>> {
    let Some(target) = op.targets.first() else {
        return Ok(None);
    };
    let addr = format!("{}:{}", target.id.ip_addr, target.id.xfer_port);
    let socket = addr
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "downstream address"))?;
    let stream = TcpStream::connect_timeout(&socket, Duration::from_secs(10))?;
    stream.set_nodelay(true).ok();
    let mut forwarded = op.clone();
    forwarded.targets = op.targets.iter().skip(1).cloned().collect();
    forwarded.source = Some(our_info(identity));
    let mut out = &stream;
    out.write_all(&DATA_TRANSFER_VERSION.to_be_bytes())?;
    out.write_all(&[OP_WRITE_BLOCK])?;
    let bytes = forwarded.encode_to_vec();
    write_delimited(&mut out, &bytes)?;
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

fn write_response(
    stream: &mut impl Write,
    status: Status,
    info: Option<ReadOpChecksumInfoProto>,
    message: Option<&str>,
) -> io::Result<()> {
    let msg = BlockOpResponseProto {
        status: status as i32,
        first_bad_link: None,
        checksum_response: None,
        read_op_checksum_info: info,
        message: message.map(str::to_string),
        short_circuit_access_version: None,
    };
    let bytes = msg.encode_to_vec();
    write_delimited(stream, &bytes)
}

fn write_ack(stream: &mut impl Write, seqno: i64, replies: &[i32]) -> io::Result<()> {
    let ack = PipelineAckProto {
        seqno,
        reply: replies.to_vec(),
        downstream_ack_time_nanos: Some(0),
        flag: Vec::new(),
    };
    write_delimited(stream, &ack.encode_to_vec())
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

fn read_delimited(input: &mut impl Read) -> io::Result<Vec<u8>> {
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

fn write_sidecar(path: &Path, op: &OpWriteBlockProto, len: u64) -> io::Result<()> {
    let checksum = match kind_of(op.requested_checksum.r#type) {
        ChecksumKind::Crc32 => "CRC32",
        ChecksumKind::Crc32c => "CRC32C",
        ChecksumKind::Null => "NULL",
    };
    let text = format!(
        "gen={}\nchecksum={checksum}\nbpc={}\nlen={len}\n",
        op.header.base_header.block.generation_stamp, op.requested_checksum.bytes_per_checksum,
    );
    fs::write(path, text)
}

fn read_sidecar(path: &Path) -> io::Result<(ChecksumKind, u32)> {
    let text = fs::read_to_string(path)?;
    let mut kind = ChecksumKind::Crc32c;
    let mut bpc = DEFAULT_BYTES_PER_CHECKSUM;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("checksum=") {
            kind = match rest.trim() {
                "CRC32" => ChecksumKind::Crc32,
                "NULL" => ChecksumKind::Null,
                _ => ChecksumKind::Crc32c,
            };
        } else if let Some(rest) = line.strip_prefix("bpc=") {
            bpc = rest.trim().parse().unwrap_or(bpc);
        }
    }
    Ok((kind, bpc))
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::thread;

    use super::*;
    use crate::messages::Registration;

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
        }
    }

    #[test]
    fn write_then_read_streams_one_block() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-xceiver-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C");
        let metrics = DnMetrics::new();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let storage_bg = storage.clone();
        let metrics_bg = DnMetrics::new();
        // Share metrics via a leak-free channel: handle uses its own DnMetrics.
        // The test checks the file and a second metrics updated inside the thread
        // by using the same Arc... DnMetrics is not wrapped. Use the file length.
        let ident = identity();
        thread::spawn(move || {
            let (sock, _) = listener.accept().unwrap();
            handle_connection(sock, &storage_bg, &metrics_bg, &ident);
            let (sock, _) = listener.accept().unwrap();
            handle_connection(sock, &storage_bg, &metrics_bg, &ident);
        });
        let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let payload = b"hello-block";
        send_write(&mut client, 9, payload);
        let mut reader = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let got = send_read(&mut reader, 9, payload.len() as u64);
        assert_eq!(got, payload);
        assert!(storage.block_file(9).is_file());
        let _ = metrics;
        let _ = fs::remove_dir_all(&dir);
    }

    fn send_write(stream: &mut TcpStream, block: u64, data: &[u8]) {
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
            stage: 6,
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
            out.extend_from_slice(&packet.data);
            if packet.last_in_block {
                break;
            }
        }
        out
    }
}
