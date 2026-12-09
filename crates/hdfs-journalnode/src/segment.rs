//! Edit-log segments in the Hadoop 3.5.0 binary layout.
//!
//! `EditLogFileOutputStream.writeHeader` writes a big-endian layout version
//! and, since layout `-50`, `LayoutFlags` (a big-endian zero). Each op is
//! `FSEditLogOp.Writer.writeOp`: opcode, a big-endian length, a big-endian
//! txid, the op body, then a big-endian CRC32 of everything before the
//! checksum. The CRC is `java.util.zip.CRC32`. Length counts every byte after
//! the opcode except the checksum. `OP_START_LOG_SEGMENT` (24) and
//! `OP_END_LOG_SEGMENT` (23) have an empty body.
//!
//! File names are `edits_inprogress_%019d` and `edits_%019d-%019d`.

use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use hdfs_proto::HdfsError;

use crate::storage::io_err;

/// `NameNodeLayoutVersion.Feature.NVDIMM_SUPPORT`, the 3.5.0 current layout.
pub const LAYOUT_VERSION: i32 = -67;

/// `LayoutVersion.Feature.ADD_LAYOUT_FLAGS`. This and every newer layout
/// (a smaller negative number) stores a flags int after the version.
pub const ADD_LAYOUT_FLAGS: i32 = -50;

pub const OP_END_LOG_SEGMENT: u8 = 23;
pub const OP_START_LOG_SEGMENT: u8 = 24;

const MIN_BODY_LEN: i32 = 12;
const CHECKSUM_LEN: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentMarker {
    Start,
    End,
}

impl SegmentMarker {
    #[must_use]
    pub const fn code(self) -> u8 {
        match self {
            Self::Start => OP_START_LOG_SEGMENT,
            Self::End => OP_END_LOG_SEGMENT,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedOp {
    pub code: u8,
    pub txid: u64,
}

pub(crate) struct OpenSegment {
    start_txid: u64,
    next_txid: u64,
    path: PathBuf,
    file: File,
}

impl OpenSegment {
    pub(crate) fn create(
        dir: &Path,
        start_txid: u64,
        layout_version: i32,
    ) -> Result<Self, HdfsError> {
        if start_txid == 0 {
            return Err(HdfsError::InvalidArgument(
                "segment txid must be at least 1".into(),
            ));
        }
        let path = dir.join(in_progress_name(start_txid));
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|err| io_err(&path, &err))?;
        file.write_all(&header_bytes(layout_version))
            .map_err(|err| io_err(&path, &err))?;
        file.sync_all().map_err(|err| io_err(&path, &err))?;
        Ok(Self {
            start_txid,
            next_txid: start_txid,
            path,
            file,
        })
    }

    pub(crate) fn resume(
        dir: &Path,
        start_txid: u64,
        layout_version: i32,
    ) -> Result<Self, HdfsError> {
        let path = dir.join(in_progress_name(start_txid));
        let (layout, ops) = read_segment(&path)?;
        if layout != layout_version {
            return Err(HdfsError::Protocol(format!(
                "{} layout is {layout}, journal is {layout_version}",
                path.display()
            )));
        }
        let next_txid = match ops.last() {
            Some(op) => op.txid.checked_add(1).ok_or_else(|| {
                HdfsError::InvalidArgument(format!("txid {} has no successor", op.txid))
            })?,
            None => start_txid,
        };
        if let Some(first) = ops.first() {
            if first.txid != start_txid {
                return Err(HdfsError::Protocol(format!(
                    "{} starts at txid {}, file name says {start_txid}",
                    path.display(),
                    first.txid
                )));
            }
        }
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .map_err(|err| io_err(&path, &err))?;
        file.seek(SeekFrom::End(0))
            .map_err(|err| io_err(&path, &err))?;
        Ok(Self {
            start_txid,
            next_txid,
            path,
            file,
        })
    }

    pub(crate) fn start_txid(&self) -> u64 {
        self.start_txid
    }

    pub(crate) fn next_txid(&self) -> u64 {
        self.next_txid
    }

    pub(crate) fn append(&mut self, records: &[u8], first_txid: u64) -> Result<u64, HdfsError> {
        let ops = parse_ops(records)?;
        if ops.is_empty() {
            return Err(HdfsError::InvalidArgument(
                "journal batch has no transactions".into(),
            ));
        }
        if ops[0].txid != first_txid || ops[0].txid != self.next_txid {
            return Err(HdfsError::InvalidArgument(format!(
                "next txid is {}, batch starts at {}",
                self.next_txid, ops[0].txid
            )));
        }
        for pair in ops.windows(2) {
            if pair[1].txid != pair[0].txid + 1 {
                return Err(HdfsError::InvalidArgument(format!(
                    "txid {} does not follow {}",
                    pair[1].txid, pair[0].txid
                )));
            }
        }
        let last = ops[ops.len() - 1].txid;
        let start = self
            .file
            .stream_position()
            .map_err(|err| io_err(&self.path, &err))?;
        if let Err(err) = self.file.write_all(records) {
            let _ = self.file.set_len(start);
            return Err(io_err(&self.path, &err));
        }
        if let Err(err) = self.file.sync_all() {
            let _ = self.file.set_len(start);
            return Err(io_err(&self.path, &err));
        }
        self.next_txid = last
            .checked_add(1)
            .ok_or_else(|| HdfsError::InvalidArgument(format!("txid {last} has no successor")))?;
        Ok(last)
    }

    pub(crate) fn finalize(self, end_txid: u64) -> Result<(), HdfsError> {
        if self.next_txid
            != end_txid.checked_add(1).ok_or_else(|| {
                HdfsError::InvalidArgument(format!("end txid {end_txid} has no successor"))
            })?
        {
            return Err(HdfsError::InvalidArgument(format!(
                "segment {} has been written through txid {}, not {end_txid}",
                self.start_txid,
                self.next_txid.saturating_sub(1)
            )));
        }
        self.file
            .sync_all()
            .map_err(|err| io_err(&self.path, &err))?;
        drop(self.file);
        let dest = self
            .path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join(finalized_name(self.start_txid, end_txid));
        if dest.exists() {
            return Err(HdfsError::AlreadyExists(dest.display().to_string()));
        }
        fs::rename(&self.path, &dest).map_err(|err| io_err(&dest, &err))?;
        if let Some(parent) = dest.parent() {
            let dir = File::open(parent).map_err(|err| io_err(parent, &err))?;
            dir.sync_all().map_err(|err| io_err(parent, &err))?;
        }
        Ok(())
    }
}

#[must_use]
pub fn in_progress_name(start_txid: u64) -> String {
    format!("edits_inprogress_{start_txid:019}")
}

#[must_use]
pub fn finalized_name(start_txid: u64, end_txid: u64) -> String {
    format!("edits_{start_txid:019}-{end_txid:019}")
}

#[must_use]
pub fn encode_marker(marker: SegmentMarker, txid: u64) -> Vec<u8> {
    let mut frame = Vec::with_capacity(17);
    frame.push(marker.code());
    frame.extend_from_slice(&MIN_BODY_LEN.to_be_bytes());
    frame.extend_from_slice(&txid.to_be_bytes());
    let sum = crc32(&frame);
    frame.extend_from_slice(&sum.to_be_bytes());
    frame
}

pub fn parse_ops(records: &[u8]) -> Result<Vec<ParsedOp>, HdfsError> {
    let mut offset = 0;
    let mut ops = Vec::new();
    while offset < records.len() {
        let (op, next) = parse_one(&records[offset..]).map_err(|err| match err {
            HdfsError::Protocol(message) => {
                HdfsError::Protocol(format!("at byte {offset}: {message}"))
            }
            other => other,
        })?;
        ops.push(op);
        offset += next;
    }
    Ok(ops)
}

pub fn read_segment(path: &Path) -> Result<(i32, Vec<ParsedOp>), HdfsError> {
    let bytes = fs::read(path).map_err(|err| io_err(path, &err))?;
    if bytes.len() < 4 {
        return Err(HdfsError::Protocol(format!(
            "{} is shorter than an edit-log header",
            path.display()
        )));
    }
    let layout = i32::from_be_bytes(bytes[0..4].try_into().expect("4 header bytes"));
    let body = if layout <= ADD_LAYOUT_FLAGS {
        if bytes.len() < 8 {
            return Err(HdfsError::Protocol(format!(
                "{} is missing layout flags",
                path.display()
            )));
        }
        let flags = i32::from_be_bytes(bytes[4..8].try_into().expect("4 flag bytes"));
        if flags != 0 {
            return Err(HdfsError::Protocol(format!(
                "{} has layout flags {flags}",
                path.display()
            )));
        }
        &bytes[8..]
    } else {
        &bytes[4..]
    };
    Ok((layout, parse_ops(body)?))
}

pub(crate) fn header_bytes(layout_version: i32) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(8);
    bytes.extend_from_slice(&layout_version.to_be_bytes());
    if layout_version <= ADD_LAYOUT_FLAGS {
        bytes.extend_from_slice(&0i32.to_be_bytes());
    }
    bytes
}

fn parse_one(records: &[u8]) -> Result<(ParsedOp, usize), HdfsError> {
    if records.len() < 17 {
        return Err(HdfsError::Protocol(
            "edit op is shorter than the 17-byte minimum".into(),
        ));
    }
    let code = records[0];
    if code == 0xff {
        return Err(HdfsError::Protocol(
            "edit batch contains the invalid-op terminator".into(),
        ));
    }
    let length = i32::from_be_bytes(records[1..5].try_into().expect("4 length bytes"));
    if length < MIN_BODY_LEN {
        return Err(HdfsError::Protocol(format!(
            "edit op length {length} is below {MIN_BODY_LEN}"
        )));
    }
    let length = usize::try_from(length).map_err(|_| {
        HdfsError::Protocol(format!(
            "edit op length {length} does not fit this platform"
        ))
    })?;
    let total = 1usize
        .checked_add(length)
        .and_then(|sum| sum.checked_add(CHECKSUM_LEN))
        .ok_or_else(|| HdfsError::Protocol("edit op length overflows".into()))?;
    if records.len() < total {
        return Err(HdfsError::Protocol(format!(
            "edit op needs {total} bytes, {} remain",
            records.len()
        )));
    }
    let frame = &records[..1 + length];
    let stored = u32::from_be_bytes(
        records[1 + length..total]
            .try_into()
            .expect("4 checksum bytes"),
    );
    let actual = crc32(frame);
    if stored != actual {
        return Err(HdfsError::Protocol(format!(
            "edit op checksum is {stored:08x}, computed {actual:08x}"
        )));
    }
    let txid = u64::from_be_bytes(records[5..13].try_into().expect("8 txid bytes"));
    if txid == 0 {
        return Err(HdfsError::InvalidArgument(
            "edit op txid must be at least 1".into(),
        ));
    }
    Ok((ParsedOp { code, txid }, total))
}

fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xffff_ffffu32;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xedb8_8320 & mask);
        }
    }
    !crc
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc32_matches_java_util_zip() {
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
    }

    #[test]
    fn start_marker_matches_the_hadoop_frame() {
        let frame = encode_marker(SegmentMarker::Start, 1);
        assert_eq!(frame.len(), 17);
        assert_eq!(frame[0], OP_START_LOG_SEGMENT);
        assert_eq!(&frame[1..5], &12i32.to_be_bytes());
        assert_eq!(&frame[5..13], &1u64.to_be_bytes());
        assert_eq!(&frame[13..17], &0x7043_f0b7u32.to_be_bytes());
        let ops = parse_ops(&frame).unwrap();
        assert_eq!(ops, vec![ParsedOp { code: 24, txid: 1 }]);
    }

    #[test]
    fn a_bad_checksum_is_refused() {
        let mut frame = encode_marker(SegmentMarker::End, 2);
        frame[16] ^= 0xff;
        assert!(parse_ops(&frame).is_err());
    }
}
