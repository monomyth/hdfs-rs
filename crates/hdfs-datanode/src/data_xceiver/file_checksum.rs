use super::*;
use hdfs_proto::file_checksum::{
    crc_combine, crc_type_name, internal_block_length, padded_buffer, read_crc, BlockDigest,
    ChecksumCombineMode,
};
use hdfs_proto::vendor::hadoop::common::TokenProto;
use hdfs_proto::vendor::hadoop::hdfs::{
    BaseHeaderProto, DatanodeInfoProto, DatanodeInfosProto, ErasureCodingPolicyProto,
    ExtendedBlockProto, LocatedBlockProto, OpBlockGroupChecksumProto,
};

fn node(d: &DatanodeInfoProto) -> TransferNode {
    TransferNode {
        ip: d.id.ip_addr.clone(),
        host: d.id.host_name.clone(),
        uuid: d.id.datanode_uuid.clone(),
        xfer_port: d.id.xfer_port,
        info_port: d.id.info_port,
        ipc_port: d.id.ipc_port,
    }
}

fn exchange(
    target: &TransferNode,
    opcode: u8,
    op: &impl Message,
    block_id: u64,
) -> Result<OpBlockChecksumResponseProto, HdfsError> {
    let mut stream = connect_transfer(target)?;
    stream
        .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
        .map_err(transfer_io)?;
    stream.write_all(&[opcode]).map_err(transfer_io)?;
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
    resp.checksum_response
        .ok_or_else(|| HdfsError::Protocol(format!("block checksum {block_id} omitted the digest")))
}

fn token(t: &TokenProto) -> Option<TokenProto> {
    if t.identifier.is_empty() && t.password.is_empty() {
        None
    } else {
        Some(t.clone())
    }
}

fn block_request(
    target: &TransferNode,
    block: ExtendedBlockProto,
    block_token: Option<TokenProto>,
    mode: ChecksumCombineMode,
    stripe: u64,
) -> Result<OpBlockChecksumResponseProto, HdfsError> {
    let id = block.block_id;
    let op = OpBlockChecksumProto {
        header: BaseHeaderProto {
            block,
            token: block_token,
            trace_info: None,
        },
        block_checksum_options: Some(BlockChecksumOptionsProto {
            block_checksum_type: Some(mode.wire_type()),
            stripe_length: Some(stripe),
        }),
    };
    let reply = exchange(target, OP_BLOCK_CHECKSUM, &op, id)?;
    check_mode(&reply, mode)?;
    Ok(reply)
}

fn check_mode(
    reply: &OpBlockChecksumResponseProto,
    mode: ChecksumCombineMode,
) -> Result<(), HdfsError> {
    if mode == ChecksumCombineMode::CompositeCrc
        && reply
            .block_checksum_options
            .as_ref()
            .and_then(|o| o.block_checksum_type)
            .unwrap_or(BlockChecksumTypeProto::Md5crc as i32)
            != BlockChecksumTypeProto::CompositeCrc as i32
    {
        return Err(HdfsError::Protocol(
            "Unexpected blockChecksumType, expecting COMPOSITE_CRC".into(),
        ));
    }
    Ok(())
}

/// Fetch one block or block-group checksum for any of the file checksum entry points.
pub fn client_file_block_checksum(
    located: &LocatedBlockProto,
    requested: u64,
    ec: Option<&ErasureCodingPolicyProto>,
    mode: ChecksumCombineMode,
) -> Result<BlockDigest, HdfsError> {
    let mut last = HdfsError::InvalidArgument("block has no datanode".into());
    for dn in &located.locs {
        let target = node(dn);
        let result = if let Some(policy) = ec {
            let op = OpBlockGroupChecksumProto {
                header: BaseHeaderProto {
                    block: located.b.clone(),
                    token: token(&located.block_token),
                    trace_info: None,
                },
                datanodes: DatanodeInfosProto {
                    datanodes: located.locs.clone(),
                },
                block_tokens: located.block_tokens.clone(),
                ec_policy: policy.clone(),
                block_indices: located
                    .block_indices
                    .as_deref()
                    .unwrap_or(&[])
                    .iter()
                    .map(|i| u32::from(*i))
                    .collect(),
                requested_num_bytes: requested,
                block_checksum_options: Some(BlockChecksumOptionsProto {
                    block_checksum_type: Some(mode.wire_type()),
                    stripe_length: Some(0),
                }),
            };
            exchange(&target, OP_BLOCK_GROUP_CHECKSUM, &op, located.b.block_id).and_then(|reply| {
                check_mode(&reply, mode)?;
                Ok(reply)
            })
        } else {
            let mut block = located.b.clone();
            block.num_bytes = Some(requested);
            block_request(&target, block, token(&located.block_token), mode, 0)
        };
        match result {
            Ok(reply) => {
                return Ok(BlockDigest {
                    bytes_per_crc: reply.bytes_per_crc,
                    crc_per_block: reply.crc_per_block,
                    digest: reply.block_checksum,
                    crc_type: crc_type_name(
                        reply
                            .crc_type
                            .unwrap_or(ChecksumTypeProto::ChecksumCrc32c as i32),
                    )
                    .into(),
                });
            }
            Err(err) => last = err,
        }
    }
    Err(last)
}

/// Hadoop 3.5.0 BlockChecksumHelper.BlockGroupNonStripedChecksumComputer.
fn compute_group(
    op: &OpBlockGroupChecksumProto,
) -> Result<OpBlockChecksumResponseProto, HdfsError> {
    let err = |m: &str| HdfsError::Protocol(m.to_string());
    // PBHelperClient.convertErasureCodingPolicy: built-in policies are sent by ID only.
    let (data_units, parity_units, cell_size): (usize, usize, u64) = match op.ec_policy.id & 0xff {
        1 | 3 => (6, 3, 1024 * 1024),
        2 => (3, 2, 1024 * 1024),
        4 => (2, 1, 1024 * 1024),
        5 => (10, 4, 1024 * 1024),
        _ => {
            let schema = op
                .ec_policy
                .schema
                .as_ref()
                .ok_or_else(|| err("erasure coding policy has no schema"))?;
            (
                schema.data_units as usize,
                schema.parity_units as usize,
                u64::from(op.ec_policy.cell_size.unwrap_or(0)),
            )
        }
    };
    if data_units == 0 || cell_size == 0 || data_units + parity_units > 256 {
        return Err(err("invalid erasure coding policy"));
    }
    let datanodes = &op.datanodes.datanodes;
    if datanodes.len() != op.block_indices.len() {
        return Err(err("striped block locations and indices differ"));
    }
    let options = op
        .block_checksum_options
        .unwrap_or(BlockChecksumOptionsProto {
            block_checksum_type: Some(BlockChecksumTypeProto::Md5crc as i32),
            stripe_length: None,
        });
    let mode = match options
        .block_checksum_type
        .unwrap_or(BlockChecksumTypeProto::Md5crc as i32)
    {
        1 => ChecksumCombineMode::Md5Md5Crc,
        2 => ChecksumCombineMode::CompositeCrc,
        _ => return Err(err("unrecognized block checksum type")),
    };
    let mut combined = Vec::new();
    let mut positions = vec![0usize; data_units];
    let mut checksum_len = 0u64;
    let mut bytes_per_crc = 0u32;
    let mut crc_per_block = 0u64;
    let mut crc_type = -1i32;

    for (idx, start) in positions
        .iter_mut()
        .enumerate()
        .take(data_units.min(op.block_indices.len()))
    {
        *start = combined.len();
        let mut block = op.header.block.clone();
        block.block_id = block
            .block_id
            .checked_add(idx as u64)
            .ok_or_else(|| err("striped block id overflow"))?;
        let len = internal_block_length(
            op.requested_num_bytes,
            cell_size,
            data_units as u64,
            idx as u64,
        );
        block.num_bytes = Some(len);
        let position = op
            .block_indices
            .iter()
            .rposition(|i| *i == idx as u32)
            .ok_or_else(|| {
                HdfsError::Protocol(format!(
                    "striped data block index {idx} is missing; reconstruction requires erasure coding"
                ))
            })?;
        let child_token = op.block_tokens.get(position).and_then(token);
        let stripe = if mode == ChecksumCombineMode::CompositeCrc {
            cell_size
        } else {
            0
        };
        let reply = block_request(
            &node(&datanodes[position]),
            block,
            child_token,
            mode,
            stripe,
        )?;
        let ct = reply
            .crc_type
            .unwrap_or(ChecksumTypeProto::ChecksumNull as i32);
        if idx == 0 {
            bytes_per_crc = reply.bytes_per_crc;
            crc_per_block = reply.crc_per_block;
            crc_type = ct;
        } else {
            if reply.bytes_per_crc != bytes_per_crc {
                return Err(HdfsError::Protocol(format!(
                    "Byte-per-checksum not matched: bpc={} but bytesPerCRC={bytes_per_crc}",
                    reply.bytes_per_crc
                )));
            }
            if crc_type != 4 && crc_type != ct {
                if mode == ChecksumCombineMode::CompositeCrc {
                    return Err(err("BlockChecksumType COMPOSITE_CRC doesn't support MIXED"));
                }
                crc_type = 4;
            }
        }
        if mode == ChecksumCombineMode::Md5Md5Crc && reply.block_checksum.len() != 16 {
            return Err(err("striped block MD5 checksum has wrong length"));
        }
        combined.extend_from_slice(&reply.block_checksum);
        checksum_len += len;
        if checksum_len >= op.requested_num_bytes {
            break;
        }
    }

    let block_checksum = match mode {
        ChecksumCombineMode::Md5Md5Crc => {
            hdfs_proto::file_checksum::md5(&padded_buffer(&combined)).to_vec()
        }
        ChecksumCombineMode::CompositeCrc => {
            let kind = crc_type_name(crc_type);
            let padded = padded_buffer(&combined);
            let mut cursors = positions;
            let mut crc = 0u32;
            let mut remaining = checksum_len;
            let mut cell = 0usize;
            while remaining > 0 {
                let index = cell % data_units;
                let cursor = cursors
                    .get_mut(index)
                    .ok_or_else(|| err("invalid striped index"))?;
                if *cursor % 4 != 0 {
                    return Err(err("invalid composite striped checksum"));
                }
                let part = read_crc(&padded, *cursor / 4)?;
                *cursor += 4;
                let len = remaining.min(cell_size);
                crc = crc_combine(kind, crc, part, len)?;
                remaining -= len;
                cell += 1;
            }
            crc.to_be_bytes().to_vec()
        }
    };
    Ok(OpBlockChecksumResponseProto {
        bytes_per_crc,
        crc_per_block,
        block_checksum,
        crc_type: if crc_type >= 0 { Some(crc_type) } else { None },
        block_checksum_options: Some(options),
    })
}

pub(super) const OP_BLOCK_GROUP_CHECKSUM: u8 = 90;

pub(super) fn block_group_checksum(
    stream: &mut hdfs_pqe::TransferStream,
    body: &[u8],
) -> io::Result<()> {
    let op = match OpBlockGroupChecksumProto::decode(body) {
        Ok(op) => op,
        Err(e) => {
            return write_response(
                stream,
                Status::ErrorInvalid,
                None,
                None,
                Some(&e.to_string()),
            )
        }
    };
    match compute_group(&op) {
        Ok(checksum) => {
            let msg = BlockOpResponseProto {
                status: Status::Success as i32,
                first_bad_link: None,
                checksum_response: Some(checksum),
                read_op_checksum_info: None,
                message: None,
                short_circuit_access_version: None,
            };
            write_delimited(stream, &msg.encode_to_vec())
        }
        Err(e) => write_response(stream, Status::Error, None, None, Some(&e.to_string())),
    }
}
