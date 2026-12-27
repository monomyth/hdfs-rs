use std::collections::BTreeMap;

use hdfs_proto::vendor::hadoop::common::TokenProto;
use hdfs_proto::HdfsError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataNode {
    pub ip: String,
    pub host: String,
    pub uuid: String,
    pub xfer_port: u32,
    pub info_port: u32,
    pub ipc_port: u32,
}

#[derive(Clone, Debug, PartialEq)]
pub struct BlockLoc {
    pub pool_id: String,
    pub block_id: u64,
    pub generation: u64,
    pub offset: u64,
    pub length: u64,
    pub bytes_per_checksum: u32,
    pub locations: Vec<DataNode>,
    pub token: Option<TokenProto>,
}

pub trait Blocks {
    fn write(&mut self, loc: &BlockLoc, data: &[u8]) -> Result<(), HdfsError>;
    fn read(&mut self, loc: &BlockLoc, offset: u64, length: u64) -> Result<Vec<u8>, HdfsError>;

    /// Append `data` to a replica that already holds `existing` bytes.
    fn append(&mut self, loc: &BlockLoc, existing: u64, data: &[u8]) -> Result<(), HdfsError> {
        let _ = (loc, existing, data);
        Err(HdfsError::Unimplemented("block append"))
    }
}

#[derive(Debug, Default)]
pub struct MemoryBlocks {
    blocks: BTreeMap<u64, Vec<u8>>,
}

impl Blocks for MemoryBlocks {
    fn write(&mut self, loc: &BlockLoc, data: &[u8]) -> Result<(), HdfsError> {
        let written = u64::try_from(data.len())
            .map_err(|_| HdfsError::Protocol("write length does not fit u64".into()))?;
        if written != loc.length {
            return Err(HdfsError::Protocol(format!(
                "wrote {written} bytes; block {} length is {}",
                loc.block_id, loc.length
            )));
        }
        self.blocks.insert(loc.block_id, data.to_vec());
        Ok(())
    }

    fn read(&mut self, loc: &BlockLoc, offset: u64, length: u64) -> Result<Vec<u8>, HdfsError> {
        let data = self
            .blocks
            .get(&loc.block_id)
            .ok_or_else(|| HdfsError::NotFound(format!("block {}", loc.block_id)))?;
        let start = fit(offset)?;
        let len = fit(length)?;
        let end = start
            .checked_add(len)
            .ok_or_else(|| HdfsError::Protocol("read length overflow".into()))?;
        if end > data.len() {
            return Err(HdfsError::Protocol(format!(
                "read {offset}+{length} past block {} ({} bytes)",
                loc.block_id,
                data.len()
            )));
        }
        Ok(data[start..end].to_vec())
    }

    fn append(&mut self, loc: &BlockLoc, existing: u64, data: &[u8]) -> Result<(), HdfsError> {
        let current = self
            .blocks
            .get(&loc.block_id)
            .ok_or_else(|| HdfsError::NotFound(format!("block {}", loc.block_id)))?;
        if u64::try_from(current.len()).unwrap_or(u64::MAX) != existing {
            return Err(HdfsError::Protocol(format!(
                "append expected {existing} bytes in block {}; found {}",
                loc.block_id,
                current.len()
            )));
        }
        let mut next = current.clone();
        next.extend_from_slice(data);
        self.blocks.insert(loc.block_id, next);
        Ok(())
    }
}

pub(crate) fn fit(value: u64) -> Result<usize, HdfsError> {
    usize::try_from(value).map_err(|_| {
        HdfsError::Protocol(format!("{value} does not fit this platform's address size"))
    })
}
