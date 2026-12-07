use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::{BlockId, DatanodeId, FileStatus, GenerationStamp, HdfsError};

/// Largest native frame we will encode or accept (16 MiB).
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Provisional framing for the native protocol: a big-endian `u32` length
/// followed by a JSON body.
///
/// This is not Hadoop IPC. Hadoop compatibility is a later phase; see
/// `docs/PROTOCOL.md`.
pub fn encode_frame(payload: &[u8]) -> Result<Vec<u8>, HdfsError> {
    if payload.len() > MAX_FRAME_BYTES {
        return Err(HdfsError::Protocol(format!(
            "frame is {} bytes; max is {MAX_FRAME_BYTES}",
            payload.len()
        )));
    }
    let len = u32::try_from(payload.len()).map_err(|_| {
        HdfsError::Protocol(format!(
            "frame is {} bytes; does not fit in u32",
            payload.len()
        ))
    })?;
    let mut out = Vec::with_capacity(4 + payload.len());
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(payload);
    Ok(out)
}

pub fn decode_frame(frame: &[u8]) -> Result<&[u8], HdfsError> {
    if frame.len() < 4 {
        return Err(HdfsError::Protocol(
            "frame is shorter than its length prefix".into(),
        ));
    }
    let mut prefix = [0u8; 4];
    prefix.copy_from_slice(&frame[..4]);
    let len = usize::try_from(u32::from_be_bytes(prefix)).map_err(|_| {
        HdfsError::Protocol("frame length prefix does not fit this platform".into())
    })?;
    if len > MAX_FRAME_BYTES {
        return Err(HdfsError::Protocol(format!(
            "frame length {len} exceeds max {MAX_FRAME_BYTES}"
        )));
    }
    let payload = &frame[4..];
    if payload.len() != len {
        return Err(HdfsError::Protocol(format!(
            "frame length prefix {len} does not match {} payload bytes",
            payload.len()
        )));
    }
    Ok(payload)
}

pub fn encode_json<T: Serialize>(value: &T) -> Result<Vec<u8>, HdfsError> {
    let payload = serde_json::to_vec(value).map_err(|err| HdfsError::Protocol(err.to_string()))?;
    encode_frame(&payload)
}

pub fn decode_json<T: DeserializeOwned>(frame: &[u8]) -> Result<T, HdfsError> {
    let payload = decode_frame(frame)?;
    serde_json::from_slice(payload).map_err(|err| HdfsError::Protocol(err.to_string()))
}

/// Native client ↔ NameNode requests.
///
/// The operation set follows the HDFS calls we need first. Field names and
/// the framing are ours, not `ClientNamenodeProtocol.proto`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ClientRequest {
    ListStatus {
        path: String,
    },
    GetFileInfo {
        path: String,
    },
    Mkdirs {
        path: String,
        create_parent: bool,
    },
    Create {
        path: String,
        replication: u32,
        block_size: u64,
        overwrite: bool,
    },
    Delete {
        path: String,
        recursive: bool,
    },
    AddBlock {
        src: String,
        client_name: String,
    },
    Complete {
        src: String,
        client_name: String,
    },
    GetBlockLocations {
        src: String,
        offset: u64,
        length: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocatedBlock {
    pub block: BlockId,
    pub generation: GenerationStamp,
    pub offset: u64,
    pub length: u64,
    pub locations: Vec<DatanodeId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ClientResponse {
    FileStatuses { entries: Vec<FileStatus> },
    LocatedBlocks { blocks: Vec<LocatedBlock> },
    Complete,
    Error { message: String },
}

/// Dev stand-ins for DataNode → NameNode calls.
///
/// A DataNode talking to a Java NameNode does not use these. It uses the
/// vendored Hadoop `DatanodeProtocol` protos. See `docs/PROTOCOL.md`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum DatanodeRequest {
    Register {
        datanode: DatanodeId,
    },
    Heartbeat {
        datanode: DatanodeId,
        capacity_bytes: u64,
        used_bytes: u64,
        remaining_bytes: u64,
    },
    BlockReport {
        datanode: DatanodeId,
        blocks: Vec<BlockId>,
    },
}

/// Dev stand-ins for block transfer.
///
/// Offsets and lengths are `u64`, never `usize`. The Java DataNode path uses
/// Hadoop `DataTransferProtocol` (packets and checksums), not these messages.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum BlockOp {
    Read {
        block: BlockId,
        generation: GenerationStamp,
        offset: u64,
        length: u64,
    },
    Write {
        block: BlockId,
        generation: GenerationStamp,
        pipeline: Vec<DatanodeId>,
    },
}

/// Native NameNode → JournalNode requests.
///
/// Epoch fencing matches the QJM rule: a writer must present an epoch
/// strictly greater than the last promised epoch. The bytes are still our
/// JSON framing, not `QJournalProtocol.proto`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum JournalRequest {
    NewEpoch {
        epoch: u64,
        namespace: String,
    },
    StartSegment {
        epoch: u64,
        txid: u64,
    },
    Journal {
        epoch: u64,
        segment_txid: u64,
        first_txid: u64,
        records: Vec<u8>,
    },
    FinalizeSegment {
        epoch: u64,
        start_txid: u64,
        end_txid: u64,
    },
    GetJournalState {
        namespace: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ack {
    pub ok: bool,
    pub message: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_request_roundtrips_through_a_length_prefix() {
        let request = ClientRequest::Create {
            path: "/a".into(),
            replication: 1,
            block_size: 128,
            overwrite: false,
        };
        let frame = encode_json(&request).unwrap();
        assert_eq!(decode_json::<ClientRequest>(&frame).unwrap(), request);
        assert!(decode_frame(&frame[..3]).is_err());
    }

    #[test]
    fn block_op_rejects_a_zero_block_id_on_decode() {
        let bad =
            encode_frame(br#"{"op":"read","block":0,"generation":1001,"offset":0,"length":1}"#)
                .unwrap();
        assert!(decode_json::<BlockOp>(&bad).is_err());
    }
}
