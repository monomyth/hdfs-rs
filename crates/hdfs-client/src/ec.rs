//! Client-side HDFS Erasure Coding: policy RPCs, `DFSStripedOutputStream`,
//! and `DFSStripedInputStream` (with degraded read decoding).

use std::collections::BTreeMap;

use hdfs_ec::RawErasureCoder;
use hdfs_proto::vendor::hadoop::common::TokenProto;
use hdfs_proto::vendor::hadoop::hdfs::{
    AddBlockRequestProto, AddBlockResponseProto, AddErasureCodingPoliciesRequestProto,
    AddErasureCodingPoliciesResponseProto, AddErasureCodingPolicyResponseProto, CodecProto,
    CompleteRequestProto, CompleteResponseProto, DisableErasureCodingPolicyRequestProto,
    DisableErasureCodingPolicyResponseProto, EcTopologyVerifierResultProto,
    EnableErasureCodingPolicyRequestProto, EnableErasureCodingPolicyResponseProto,
    ErasureCodingPolicyProto, ExtendedBlockProto, GetBlockLocationsRequestProto,
    GetBlockLocationsResponseProto, GetEcTopologyResultForPoliciesRequestProto,
    GetEcTopologyResultForPoliciesResponseProto, GetErasureCodingCodecsRequestProto,
    GetErasureCodingCodecsResponseProto, GetErasureCodingPoliciesRequestProto,
    GetErasureCodingPoliciesResponseProto, GetErasureCodingPolicyRequestProto,
    GetErasureCodingPolicyResponseProto, LocatedBlockProto, RemoveErasureCodingPolicyRequestProto,
    RemoveErasureCodingPolicyResponseProto, SetErasureCodingPolicyRequestProto,
    SetErasureCodingPolicyResponseProto, UnsetErasureCodingPolicyRequestProto,
    UnsetErasureCodingPolicyResponseProto,
};
use hdfs_proto::HdfsError;

use crate::blocks::{BlockLoc, Blocks, DataNode};
use crate::rpc::{request, Rpc};
use crate::Names;

pub fn get_ec_policies<R: Rpc>(
    names: &mut Names<'_, R>,
) -> Result<Vec<ErasureCodingPolicyProto>, HdfsError> {
    let resp: GetErasureCodingPoliciesResponseProto = request(
        names,
        "getErasureCodingPolicies",
        &GetErasureCodingPoliciesRequestProto {},
    )?;
    Ok(resp.ec_policies)
}

pub fn get_ec_codecs<R: Rpc>(names: &mut Names<'_, R>) -> Result<Vec<CodecProto>, HdfsError> {
    let resp: GetErasureCodingCodecsResponseProto = request(
        names,
        "getErasureCodingCodecs",
        &GetErasureCodingCodecsRequestProto {},
    )?;
    Ok(resp.codec)
}

pub fn get_ec_policy<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
) -> Result<Option<ErasureCodingPolicyProto>, HdfsError> {
    let resp: GetErasureCodingPolicyResponseProto = request(
        names,
        "getErasureCodingPolicy",
        &GetErasureCodingPolicyRequestProto {
            src: path.to_string(),
        },
    )?;
    Ok(resp.ec_policy)
}

pub fn set_ec_policy<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    policy_name: Option<&str>,
) -> Result<(), HdfsError> {
    let _: SetErasureCodingPolicyResponseProto = request(
        names,
        "setErasureCodingPolicy",
        &SetErasureCodingPolicyRequestProto {
            src: path.to_string(),
            ec_policy_name: policy_name.map(str::to_string),
        },
    )?;
    Ok(())
}

pub fn unset_ec_policy<R: Rpc>(names: &mut Names<'_, R>, path: &str) -> Result<(), HdfsError> {
    let _: UnsetErasureCodingPolicyResponseProto = request(
        names,
        "unsetErasureCodingPolicy",
        &UnsetErasureCodingPolicyRequestProto {
            src: path.to_string(),
        },
    )?;
    Ok(())
}

pub fn enable_ec_policy<R: Rpc>(names: &mut Names<'_, R>, name: &str) -> Result<(), HdfsError> {
    let _: EnableErasureCodingPolicyResponseProto = request(
        names,
        "enableErasureCodingPolicy",
        &EnableErasureCodingPolicyRequestProto {
            ec_policy_name: name.to_string(),
        },
    )?;
    Ok(())
}

pub fn disable_ec_policy<R: Rpc>(names: &mut Names<'_, R>, name: &str) -> Result<(), HdfsError> {
    let _: DisableErasureCodingPolicyResponseProto = request(
        names,
        "disableErasureCodingPolicy",
        &DisableErasureCodingPolicyRequestProto {
            ec_policy_name: name.to_string(),
        },
    )?;
    Ok(())
}

pub fn add_ec_policies<R: Rpc>(
    names: &mut Names<'_, R>,
    policies: Vec<ErasureCodingPolicyProto>,
) -> Result<Vec<AddErasureCodingPolicyResponseProto>, HdfsError> {
    let resp: AddErasureCodingPoliciesResponseProto = request(
        names,
        "addErasureCodingPolicies",
        &AddErasureCodingPoliciesRequestProto {
            ec_policies: policies,
        },
    )?;
    Ok(resp.responses)
}

pub fn remove_ec_policy<R: Rpc>(names: &mut Names<'_, R>, name: &str) -> Result<(), HdfsError> {
    let _: RemoveErasureCodingPolicyResponseProto = request(
        names,
        "removeErasureCodingPolicy",
        &RemoveErasureCodingPolicyRequestProto {
            ec_policy_name: name.to_string(),
        },
    )?;
    Ok(())
}

pub fn verify_cluster_setup<R: Rpc>(
    names: &mut Names<'_, R>,
    policies: Vec<String>,
) -> Result<EcTopologyVerifierResultProto, HdfsError> {
    let resp: GetEcTopologyResultForPoliciesResponseProto = request(
        names,
        "getECTopologyResultForPolicies",
        &GetEcTopologyResultForPoliciesRequestProto { policies },
    )?;
    Ok(resp.response)
}

fn datanode_from_proto(loc: &hdfs_proto::vendor::hadoop::hdfs::DatanodeInfoProto) -> DataNode {
    DataNode {
        ip: loc.id.ip_addr.clone(),
        host: loc.id.host_name.clone(),
        uuid: loc.id.datanode_uuid.clone(),
        xfer_port: loc.id.xfer_port,
        info_port: loc.id.info_port,
        ipc_port: loc.id.ipc_port,
    }
}

fn extract_ec_params(
    policy: &ErasureCodingPolicyProto,
) -> Result<(String, usize, usize, usize), HdfsError> {
    if let Some(schema) = policy.schema.as_ref() {
        let cell_size = policy.cell_size.unwrap_or(hdfs_ec::DEFAULT_CELL_SIZE) as usize;
        if cell_size == 0 || schema.data_units == 0 || schema.parity_units == 0 {
            return Err(HdfsError::Protocol("invalid EC policy parameters".into()));
        }
        return Ok((
            schema.codec_name.clone(),
            schema.data_units as usize,
            schema.parity_units as usize,
            cell_size,
        ));
    }
    if let Some(sys) = hdfs_ec::system_policy_by_id(policy.id as u8) {
        return Ok((
            sys.codec_name,
            sys.num_data_units as usize,
            sys.num_parity_units as usize,
            sys.cell_size as usize,
        ));
    }
    Err(HdfsError::Protocol(format!(
        "EC policy id={} missing schema",
        policy.id
    )))
}

/// Write a file using HDFS erasure coding striping (`DFSStripedOutputStream`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn write_striped_file<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    remote: &str,
    file_id: Option<u64>,
    ec_policy: &ErasureCodingPolicyProto,
    data: &[u8],
    block_size: u64,
    bytes_per_checksum: u32,
) -> Result<(), HdfsError> {
    let (codec, k, p, cell_size) = extract_ec_params(ec_policy)?;
    let coder = RawErasureCoder::new(&codec, k, p)
        .map_err(|e| HdfsError::Protocol(format!("EC coder init failed: {e}")))?;

    // Each striped block group holds up to block_size * k logical bytes.
    let group_max_len = (block_size as usize).saturating_mul(k).max(cell_size * k);
    let stripe_size = cell_size * k;
    let total = k + p;

    let mut written = 0usize;
    let mut previous: Option<ExtendedBlockProto> = None;

    while written < data.len() {
        let group_len = group_max_len.min(data.len() - written);
        let group_slice = &data[written..written + group_len];

        let added: AddBlockResponseProto = request(
            names,
            "addBlock",
            &AddBlockRequestProto {
                src: remote.to_string(),
                client_name: names.client_name.to_string(),
                previous: previous.clone(),
                exclude_nodes: Vec::new(),
                file_id,
                favored_nodes: Vec::new(),
                flags: Vec::new(),
            },
        )?;
        let lb = &added.block;
        let group_id = lb.b.block_id;
        let gen_stamp = lb.b.generation_stamp;
        let pool_id = lb.b.pool_id.clone();

        // Build internal block buffers for this block group
        let mut unit_bufs: Vec<Vec<u8>> = (0..total).map(|_| Vec::new()).collect();
        let mut pos = 0usize;
        while pos < group_slice.len() {
            let stripe_len = stripe_size.min(group_slice.len() - pos);
            let stripe = &group_slice[pos..pos + stripe_len];
            let encode_len = stripe_len.min(cell_size);

            // Prepare k equal-length input buffers (zero-padded to encode_len for parity math)
            let mut pad_bufs: Vec<Vec<u8>> = Vec::with_capacity(k);
            #[allow(clippy::needless_range_loop)]
            for i in 0..k {
                let c_start = (i * cell_size).min(stripe.len());
                let c_end = ((i + 1) * cell_size).min(stripe.len());
                let cell = &stripe[c_start..c_end];
                unit_bufs[i].extend_from_slice(cell);
                let mut padded = vec![0u8; encode_len];
                padded[..cell.len()].copy_from_slice(cell);
                pad_bufs.push(padded);
            }
            let input_refs: Vec<&[u8]> = pad_bufs.iter().map(|v| v.as_slice()).collect();
            let mut parity_bufs: Vec<Vec<u8>> = (0..p).map(|_| vec![0u8; encode_len]).collect();
            let mut parity_refs: Vec<&mut [u8]> =
                parity_bufs.iter_mut().map(|v| v.as_mut_slice()).collect();
            coder
                .encode(&input_refs, &mut parity_refs)
                .map_err(|e| HdfsError::Protocol(format!("EC encode failed: {e}")))?;
            #[allow(clippy::needless_range_loop)]
            for l in 0..p {
                unit_bufs[k + l].extend_from_slice(&parity_bufs[l]);
            }
            pos += stripe_len;
        }

        // Write each non-empty internal block to its assigned DataNode
        let indices: Vec<u8> = lb
            .block_indices
            .clone()
            .unwrap_or_else(|| (0..lb.locs.len() as u8).collect());
        let mut successes = 0usize;
        let mut written_idx: std::collections::BTreeSet<usize> = std::collections::BTreeSet::new();
        let mut last_err: Option<HdfsError> = None;
        for (slot, dn_proto) in lb.locs.iter().enumerate() {
            let idx = *indices.get(slot).unwrap_or(&(slot as u8)) as usize;
            if idx >= total || unit_bufs[idx].is_empty() {
                continue;
            }
            let internal_id = hdfs_ec::internal_block_id(group_id, idx as u8);
            let token = lb
                .block_tokens
                .get(slot)
                .cloned()
                .or_else(|| Some(lb.block_token.clone()));
            let loc = BlockLoc {
                pool_id: pool_id.clone(),
                block_id: internal_id,
                generation: gen_stamp,
                offset: 0,
                length: unit_bufs[idx].len() as u64,
                bytes_per_checksum,
                locations: vec![datanode_from_proto(dn_proto)],
                token,
            };
            match blocks.write(&loc, &unit_bufs[idx]) {
                Ok(()) => {
                    successes += 1;
                    written_idx.insert(idx);
                }
                Err(e) => last_err = Some(e),
            }
        }
        let real_data =
            hdfs_ec::real_data_block_num(group_len as u64, cell_size as u32, k as u32) as usize;
        // Every data cell that holds bytes must be stored. Parity cells alone
        // must not let a short last group (real_data == 1) count as written.
        let missing_data =
            (0..real_data).any(|i| !unit_bufs[i].is_empty() && !written_idx.contains(&i));
        if successes < real_data || missing_data {
            return Err(last_err.unwrap_or_else(|| {
                HdfsError::Protocol(format!(
                    "EC write failed: only {successes} of {real_data} required internal blocks written"
                ))
            }));
        }

        previous = Some(ExtendedBlockProto {
            pool_id,
            block_id: group_id,
            generation_stamp: gen_stamp,
            num_bytes: Some(group_len as u64),
        });
        written += group_len;
    }

    // Complete the file (retry briefly if DataNode IBRs are still arriving)
    for _ in 0..40 {
        let resp: CompleteResponseProto = request(
            names,
            "complete",
            &CompleteRequestProto {
                src: remote.to_string(),
                client_name: names.client_name.to_string(),
                last: previous.clone(),
                file_id,
            },
        )?;
        if resp.result {
            return Ok(());
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    Err(HdfsError::Protocol(format!(
        "complete({remote}) did not succeed after retries"
    )))
}

/// Read a striped EC file (`DFSStripedInputStream`), transparently falling back
/// to Reed-Solomon / XOR degraded decoding when 1..=p DataNodes are missing or fail.
pub(crate) fn read_striped_file<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    remote: &str,
    file_len: u64,
) -> Result<Vec<u8>, HdfsError> {
    if file_len == 0 {
        return Ok(Vec::new());
    }
    let resp: GetBlockLocationsResponseProto = request(
        names,
        "getBlockLocations",
        &GetBlockLocationsRequestProto {
            src: remote.to_string(),
            offset: 0,
            length: file_len,
        },
    )?;
    let locations = resp
        .locations
        .ok_or_else(|| HdfsError::NotFound(remote.to_string()))?;
    let ec_policy = locations
        .ec_policy
        .as_ref()
        .ok_or_else(|| HdfsError::Protocol(format!("{remote} has no EC policy")))?;
    let (codec, k, p, cell_size) = extract_ec_params(ec_policy)?;
    let coder = RawErasureCoder::new(&codec, k, p)
        .map_err(|e| HdfsError::Protocol(format!("EC coder init failed: {e}")))?;

    let mut out = Vec::with_capacity(file_len as usize);
    for lb in &locations.blocks {
        read_striped_block_group(blocks, lb, &coder, k, p, cell_size, &mut out)?;
    }
    if out.len() > file_len as usize {
        out.truncate(file_len as usize);
    }
    Ok(out)
}

fn read_striped_block_group<B: Blocks>(
    blocks: &mut B,
    lb: &LocatedBlockProto,
    coder: &RawErasureCoder,
    k: usize,
    p: usize,
    cell_size: usize,
    out: &mut Vec<u8>,
) -> Result<(), HdfsError> {
    let group_id = lb.b.block_id;
    let group_len = lb.b.num_bytes.unwrap_or(0) as usize;
    if group_len == 0 {
        return Ok(());
    }
    let total = k + p;
    let indices: Vec<u8> = lb
        .block_indices
        .clone()
        .unwrap_or_else(|| (0..lb.locs.len() as u8).collect());

    // Map internal block index -> Vec<(DataNode, TokenProto)>
    let mut index_locs: BTreeMap<usize, Vec<(DataNode, Option<TokenProto>)>> = BTreeMap::new();
    for (slot, dn_proto) in lb.locs.iter().enumerate() {
        let idx = *indices.get(slot).unwrap_or(&(slot as u8)) as usize;
        if idx < total {
            let tok = lb
                .block_tokens
                .get(slot)
                .cloned()
                .or_else(|| Some(lb.block_token.clone()));
            index_locs
                .entry(idx)
                .or_default()
                .push((datanode_from_proto(dn_proto), tok));
        }
    }

    let stripe_size = cell_size * k;
    let num_stripes = group_len.div_ceil(stripe_size);

    for s in 0..num_stripes {
        let stripe_start = s * stripe_size;
        let stripe_len = stripe_size.min(group_len - stripe_start);
        let encode_len = stripe_len.min(cell_size);
        let blk_offset = (s * cell_size) as u64;

        // First attempt normal read of all data cells needed in this stripe
        let mut cells: Vec<Option<Vec<u8>>> = vec![None; total];
        let mut missing_data: Vec<usize> = Vec::new();
        let mut actual_cell_lens: Vec<usize> = Vec::with_capacity(k);

        #[allow(clippy::needless_range_loop)]
        for i in 0..k {
            let c_start = (i * cell_size).min(stripe_len);
            let c_end = ((i + 1) * cell_size).min(stripe_len);
            let c_len = c_end - c_start;
            actual_cell_lens.push(c_len);
            if c_len == 0 {
                // Empty trailing cell in partial last stripe: implicitly all zeros!
                cells[i] = Some(vec![0u8; encode_len]);
                continue;
            }
            match read_internal_cell(
                blocks,
                &lb.b.pool_id,
                group_id,
                lb.b.generation_stamp,
                i as u8,
                blk_offset,
                c_len as u64,
                &index_locs,
            ) {
                Ok(mut bytes) => {
                    if bytes.len() < encode_len {
                        bytes.resize(encode_len, 0);
                    }
                    cells[i] = Some(bytes);
                }
                Err(_) => {
                    missing_data.push(i);
                }
            }
        }

        if !missing_data.is_empty() {
            if missing_data.len() > p {
                return Err(HdfsError::Protocol(format!(
                    "Cannot decode striped block group {group_id}: {} data cells missing, only {p} parity units",
                    missing_data.len()
                )));
            }
            // Degraded read: fetch parity cells until we have k valid units
            let mut have_valid = k - missing_data.len();
            for l in 0..p {
                if have_valid >= k {
                    break;
                }
                let unit_idx = k + l;
                if let Ok(bytes) = read_internal_cell(
                    blocks,
                    &lb.b.pool_id,
                    group_id,
                    lb.b.generation_stamp,
                    unit_idx as u8,
                    blk_offset,
                    encode_len as u64,
                    &index_locs,
                ) {
                    if bytes.len() == encode_len {
                        cells[unit_idx] = Some(bytes);
                        have_valid += 1;
                    }
                }
            }
            if have_valid < k {
                return Err(HdfsError::Protocol(format!(
                    "Cannot decode striped block group {group_id}: only {have_valid} of {k} required cells readable"
                )));
            }
            let input_refs: Vec<Option<&[u8]>> = cells.iter().map(|c| c.as_deref()).collect();
            let mut recovered: Vec<Vec<u8>> =
                missing_data.iter().map(|_| vec![0u8; encode_len]).collect();
            let mut rec_refs: Vec<&mut [u8]> =
                recovered.iter_mut().map(|v| v.as_mut_slice()).collect();
            coder
                .decode(&input_refs, &missing_data, &mut rec_refs)
                .map_err(|e| HdfsError::Protocol(format!("EC decode failed: {e}")))?;
            for (slot, &idx) in missing_data.iter().enumerate() {
                cells[idx] = Some(std::mem::take(&mut recovered[slot]));
            }
        }

        #[allow(clippy::needless_range_loop)]
        for i in 0..k {
            let c_len = actual_cell_lens[i];
            if c_len > 0 {
                let buf = cells[i]
                    .as_ref()
                    .ok_or_else(|| HdfsError::Protocol("missing decoded cell".into()))?;
                out.extend_from_slice(&buf[..c_len]);
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn read_internal_cell<B: Blocks>(
    blocks: &mut B,
    pool_id: &str,
    group_id: u64,
    generation: u64,
    idx: u8,
    offset: u64,
    length: u64,
    index_locs: &BTreeMap<usize, Vec<(DataNode, Option<TokenProto>)>>,
) -> Result<Vec<u8>, HdfsError> {
    let candidates = index_locs
        .get(&(idx as usize))
        .ok_or_else(|| HdfsError::NotFound(format!("internal block index {idx}")))?;
    let internal_id = hdfs_ec::internal_block_id(group_id, idx);
    let mut last_err = HdfsError::NotFound(format!("internal block {internal_id}"));
    for (dn, tok) in candidates {
        let loc = BlockLoc {
            pool_id: pool_id.to_string(),
            block_id: internal_id,
            generation,
            offset: 0,
            length: offset + length,
            bytes_per_checksum: 512,
            locations: vec![dn.clone()],
            token: tok.clone(),
        };
        match blocks.read(&loc, offset, length) {
            Ok(bytes) if bytes.len() == length as usize => return Ok(bytes),
            Ok(bytes) => {
                last_err = HdfsError::Protocol(format!(
                    "short read on internal block {internal_id}: got {}, expected {length}",
                    bytes.len()
                ));
            }
            Err(e) => last_err = e,
        }
    }
    Err(last_err)
}
