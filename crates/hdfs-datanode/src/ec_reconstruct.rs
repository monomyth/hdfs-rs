//! DataNode-side erasure coding block group reconstruction (`BlockECReconstructionCommand`).
//!
//! Mirrors Hadoop's `StripedBlockReconstructor`: reads `k` live internal blocks
//! in bounded 64 KiB slices (low RSS for ARM boards), decodes each missing
//! internal block with `hdfs_ec::RawErasureCoder`, and streams the reconstructed
//! bytes to the target DataNode via `DataTransferProtocol` (`OP_WRITE_BLOCK`).

use std::collections::BTreeSet;
use std::io::{self, Read};

use hdfs_ec::{
    internal_block_id, internal_block_length, real_data_block_num, EcPolicy, RawErasureCoder,
};
use hdfs_proto::HdfsError;
use tracing::{info, warn};

use crate::commands::EcReconstructJob;
use crate::data_xceiver::{
    client_read_block, client_write_block_reader, set_transfer_token, TransferNode,
};
use crate::replica::ReplicaSet;

const CHUNK_BYTES: usize = 65_536;

/// Execute one `BlockECReconstructionCommand` job.
pub(crate) fn reconstruct_one(
    replicas: &ReplicaSet,
    job: &EcReconstructJob,
) -> Result<(), HdfsError> {
    let policy = &job.policy;
    let k = policy.num_data_units as usize;
    let p = policy.num_parity_units as usize;
    let total = k + p;
    let cell = policy.cell_size;
    let real_data = real_data_block_num(job.num_bytes, cell, policy.num_data_units) as usize;
    if real_data == 0 {
        return Ok(());
    }
    if job.sources.len() < real_data {
        return Err(HdfsError::Protocol(format!(
            "ec reconstruct group {}: only {} live sources, need {}",
            job.block_group_id,
            job.sources.len(),
            real_data
        )));
    }
    if job.targets.is_empty() {
        return Ok(());
    }

    // Identify missing indices (those in 0..real_data and k..total not in live sources).
    let live_set: BTreeSet<u8> = job.sources.iter().map(|(_, idx)| *idx).collect();
    let mut missing_indices: Vec<u8> = Vec::new();
    for idx in 0..real_data {
        let b = idx as u8;
        if !live_set.contains(&b) {
            missing_indices.push(b);
        }
    }
    for idx in k..total {
        let b = idx as u8;
        if !live_set.contains(&b) {
            missing_indices.push(b);
        }
    }
    if missing_indices.is_empty() {
        return Ok(());
    }

    let coder = RawErasureCoder::new(&policy.codec_name, k, p)
        .map_err(|e| HdfsError::Protocol(format!("ec coder init failed: {e}")))?;

    let target_count = missing_indices.len().min(job.targets.len());
    let chunk_size = CHUNK_BYTES.min(cell as usize).max(512);

    for i in 0..target_count {
        let target_idx = missing_indices[i];
        let target_node = &job.targets[i];
        let target_len = internal_block_length(
            job.num_bytes,
            cell,
            policy.num_data_units,
            u32::from(target_idx),
        );
        let target_blk_id = internal_block_id(job.block_group_id, target_idx);

        let mut reader = ReconstructReader {
            replicas,
            pool_id: &job.pool_id,
            block_group_id: job.block_group_id,
            num_bytes: job.num_bytes,
            generation: job.generation,
            policy,
            coder: &coder,
            sources: &job.sources,
            real_data,
            target_idx,
            target_len,
            chunk_size,
            offset: 0,
            buf: Vec::new(),
            buf_pos: 0,
        };

        set_transfer_token(replicas.issue_block_token(
            &job.pool_id,
            target_blk_id,
            hdfs_pqe::AccessMode::WRITE.union(hdfs_pqe::AccessMode::COPY),
        ));
        let res = client_write_block_reader(
            "DN_EC_RECONSTRUCT",
            &job.pool_id,
            target_blk_id,
            job.generation,
            512,
            std::slice::from_ref(target_node),
            target_len,
            &mut reader,
        );
        set_transfer_token(None);
        res?;
        info!(
            group_id = job.block_group_id,
            target_idx,
            target_blk_id,
            target_len,
            target = %target_node.uuid,
            "EC internal block reconstructed"
        );
    }
    Ok(())
}

struct ReconstructReader<'a> {
    replicas: &'a ReplicaSet,
    pool_id: &'a str,
    block_group_id: u64,
    num_bytes: u64,
    generation: u64,
    policy: &'a EcPolicy,
    coder: &'a RawErasureCoder,
    sources: &'a [(TransferNode, u8)],
    real_data: usize,
    target_idx: u8,
    target_len: u64,
    chunk_size: usize,
    offset: u64,
    buf: Vec<u8>,
    buf_pos: usize,
}

impl ReconstructReader<'_> {
    fn fill_next_chunk(&mut self) -> io::Result<usize> {
        if self.offset >= self.target_len {
            return Ok(0);
        }
        let slice_len = ((self.target_len - self.offset) as usize).min(self.chunk_size);
        let k = self.policy.num_data_units as usize;
        let total = k + self.policy.num_parity_units as usize;
        let cell = self.policy.cell_size;

        let mut inputs: Vec<Option<Vec<u8>>> = vec![None; total];
        let mut have = 0usize;

        // Virtual zero data units when file has fewer than k data cells.
        for slot in inputs.iter_mut().take(k).skip(self.real_data) {
            *slot = Some(vec![0u8; slice_len]);
            have += 1;
        }

        // Read from live sources until we have k valid inputs.
        for (node, src_idx) in self.sources {
            if have >= k {
                break;
            }
            let idx = *src_idx as usize;
            if idx >= total || inputs[idx].is_some() {
                continue;
            }
            let src_len = internal_block_length(
                self.num_bytes,
                cell,
                self.policy.num_data_units,
                u32::from(*src_idx),
            );
            let mut data = vec![0u8; slice_len];
            if self.offset < src_len {
                let to_read = (src_len - self.offset).min(slice_len as u64);
                let src_blk_id = internal_block_id(self.block_group_id, *src_idx);
                set_transfer_token(self.replicas.issue_block_token(
                    self.pool_id,
                    src_blk_id,
                    hdfs_pqe::AccessMode::READ,
                ));
                let read_res = client_read_block(
                    "DN_EC_RECONSTRUCT",
                    self.pool_id,
                    src_blk_id,
                    self.generation,
                    std::slice::from_ref(node),
                    self.offset,
                    to_read,
                );
                set_transfer_token(None);
                match read_res {
                    Ok(bytes) if bytes.len() == to_read as usize => {
                        data[..bytes.len()].copy_from_slice(&bytes);
                    }
                    Ok(bytes) => {
                        warn!(
                            group_id = self.block_group_id,
                            src_idx,
                            got = bytes.len(),
                            want = to_read,
                            "short read during EC reconstruction; trying another source"
                        );
                        continue;
                    }
                    Err(err) => {
                        warn!(
                            group_id = self.block_group_id,
                            src_idx,
                            %err,
                            "source read failed during EC reconstruction; trying another source"
                        );
                        continue;
                    }
                }
            }
            inputs[idx] = Some(data);
            have += 1;
        }

        if have < k {
            return Err(io::Error::other(format!(
                "ec reconstruct group {}: only {} readable inputs at offset {}, need {}",
                self.block_group_id, have, self.offset, k
            )));
        }

        let input_refs: Vec<Option<&[u8]>> = inputs.iter().map(|o| o.as_deref()).collect();
        let mut out = vec![0u8; slice_len];
        let mut out_refs: Vec<&mut [u8]> = vec![out.as_mut_slice()];
        self.coder
            .decode(&input_refs, &[self.target_idx as usize], &mut out_refs)
            .map_err(|e| io::Error::other(format!("ec decode failed: {e}")))?;

        self.offset += slice_len as u64;
        self.buf = out;
        self.buf_pos = 0;
        Ok(slice_len)
    }
}

impl Read for ReconstructReader<'_> {
    fn read(&mut self, dst: &mut [u8]) -> io::Result<usize> {
        if self.buf_pos >= self.buf.len() && self.fill_next_chunk()? == 0 {
            return Ok(0);
        }
        let avail = self.buf.len() - self.buf_pos;
        let n = avail.min(dst.len());
        dst[..n].copy_from_slice(&self.buf[self.buf_pos..self.buf_pos + n]);
        self.buf_pos += n;
        Ok(n)
    }
}
