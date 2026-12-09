//! Read-only view of one journal directory.
//!
//! Opening a journal for append takes `in_use.lock`. A standby must not take
//! that lock: the same process would drop the writer's lock when the guard
//! closed, and another process would block a JournalNode. This module only
//! reads `current/`.

use std::path::{Path, PathBuf};

use hdfs_proto::HdfsError;

use crate::segment::{self, SegmentReader};
use crate::storage::{self, io_err};

/// What a standby can see without becoming the writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalTail {
    pub namespace_id: i32,
    pub cluster_id: String,
    pub ctime: i64,
    pub layout_version: i32,
    /// `0` when `committed-txid` is absent. Otherwise the txid this journal
    /// has both recorded and stored. A watermark ahead of the local bytes is
    /// lowered to the stored tail.
    pub committed_txid: u64,
    pub highest_txid: u64,
    pub out_of_sync: bool,
    pub current: PathBuf,
}

/// One validated edit. `body` is the bytes after the txid and before the
/// checksum.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditFrame {
    pub code: u8,
    pub txid: u64,
    pub body: Vec<u8>,
    pub logical_crc: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FrameMeta {
    pub file_index: usize,
    pub start: u64,
    pub code: u8,
    pub txid: u64,
    pub logical_crc: u32,
}

/// Walks finalized segments and then the in-progress segment, in txid order.
pub struct EditCursor {
    files: Vec<PathBuf>,
    index: usize,
    reader: Option<SegmentReader>,
}

impl EditCursor {
    pub fn open(current: &Path) -> Result<Self, HdfsError> {
        let files = segment::logical_files(current)?;
        let mut cursor = Self {
            files,
            index: 0,
            reader: None,
        };
        cursor.open_next()?;
        Ok(cursor)
    }

    fn open_next(&mut self) -> Result<(), HdfsError> {
        self.reader = None;
        if self.index >= self.files.len() {
            return Ok(());
        }
        let path = &self.files[self.index];
        self.reader = Some(SegmentReader::open(path)?);
        Ok(())
    }

    /// Checksum the next frame and drop its body.
    pub fn next_meta(&mut self) -> Result<Option<FrameMeta>, HdfsError> {
        loop {
            let Some(reader) = self.reader.as_mut() else {
                return Ok(None);
            };
            if let Some(frame) = reader.next_frame(false)? {
                return Ok(Some(FrameMeta {
                    file_index: self.index,
                    start: frame.start,
                    code: frame.code,
                    txid: frame.txid,
                    logical_crc: frame.logical_crc,
                }));
            }
            self.index += 1;
            self.open_next()?;
        }
    }

    /// Read the body of a frame [`Self::next_meta`] just returned.
    pub fn load_at(&mut self, meta: FrameMeta) -> Result<EditFrame, HdfsError> {
        if meta.file_index != self.index {
            return Err(HdfsError::Protocol(
                "edit cursor moved past the frame it was asked to reload".into(),
            ));
        }
        let reader = self
            .reader
            .as_mut()
            .ok_or_else(|| HdfsError::Protocol("edit cursor has no open segment".into()))?;
        reader.seek_to(meta.start)?;
        let frame = reader.next_frame(true)?.ok_or_else(|| {
            HdfsError::Protocol("edit frame disappeared while it was reloaded".into())
        })?;
        if frame.txid != meta.txid
            || frame.logical_crc != meta.logical_crc
            || frame.code != meta.code
        {
            return Err(HdfsError::Protocol(
                "reloaded edit frame does not match the frame just scanned".into(),
            ));
        }
        Ok(EditFrame {
            code: frame.code,
            txid: frame.txid,
            body: frame.body,
            logical_crc: frame.logical_crc,
        })
    }

    /// Byte-compare a frame with `body`. CRC equality is not enough: two
    /// different bodies can share a CRC32. The cursor stays on this frame's
    /// file and is left just after it.
    pub fn matches(&mut self, meta: FrameMeta, body: &[u8]) -> Result<bool, HdfsError> {
        if meta.file_index != self.index {
            return Err(HdfsError::Protocol(
                "edit cursor moved past the frame it was asked to compare".into(),
            ));
        }
        let reader = self
            .reader
            .as_mut()
            .ok_or_else(|| HdfsError::Protocol("edit cursor has no open segment".into()))?;
        reader.matches_body(meta.start, meta.code, meta.txid, body)
    }
}

/// Read `dir/current` or `dir` when `dir` is already the `current` directory.
pub fn inspect_journal(dir: &Path) -> Result<JournalTail, HdfsError> {
    let current = if dir.join("current").join("VERSION").is_file() {
        dir.join("current")
    } else if dir.join("VERSION").is_file() {
        dir.to_path_buf()
    } else {
        return Err(HdfsError::NotFound(format!(
            "{} has no journal VERSION",
            dir.display()
        )));
    };
    let fields = read_properties(&current.join("VERSION"))?;
    let storage_type = require(&fields, "storageType", &current)?;
    if storage_type != "JOURNAL_NODE" {
        return Err(HdfsError::Protocol(format!(
            "{} storageType is {storage_type}",
            current.display()
        )));
    }
    let namespace_id = parse_i32(require(&fields, "namespaceID", &current)?, "namespaceID")?;
    let cluster_id = require(&fields, "clusterID", &current)?.to_string();
    let layout_version = parse_i32(
        require(&fields, "layoutVersion", &current)?,
        "layoutVersion",
    )?;
    if !segment::layout_is_supported(layout_version) {
        return Err(HdfsError::Protocol(format!(
            "{} layoutVersion {layout_version} is not a length-prefixed edit log",
            current.display()
        )));
    }
    let ctime = parse_i64(require(&fields, "cTime", &current)?, "cTime")?;
    let recorded = storage::load_committed(&current.join("committed-txid"))?.unwrap_or(0);
    let mut highest = 0u64;
    for path in segment::logical_files(&current)? {
        let scan = segment::scan_segment(&path, true)?;
        if let Some(txid) = scan.last_txid {
            highest = highest.max(txid);
        }
    }
    let committed_txid = if recorded == 0 {
        0
    } else {
        recorded.min(highest)
    };
    Ok(JournalTail {
        namespace_id,
        cluster_id,
        ctime,
        layout_version,
        committed_txid,
        highest_txid: highest,
        out_of_sync: current.join("out-of-sync").is_file(),
        current,
    })
}

fn read_properties(path: &Path) -> Result<Vec<(String, String)>, HdfsError> {
    let text = std::fs::read_to_string(path).map_err(|err| io_err(path, &err))?;
    let mut fields = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with('!') {
            continue;
        }
        let Some((key, value)) = split_property(line) else {
            continue;
        };
        fields.push((key, value));
    }
    Ok(fields)
}

fn split_property(line: &str) -> Option<(String, String)> {
    let bytes = line.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        if byte == b'=' || byte == b':' || byte.is_ascii_whitespace() {
            let key = line[..index].trim().to_string();
            let mut rest = line[index + 1..].trim();
            if byte.is_ascii_whitespace() {
                rest = rest.trim_start_matches(['=', ':']).trim_start();
            }
            if key.is_empty() {
                return None;
            }
            return Some((key, rest.to_string()));
        }
        index += 1;
    }
    None
}

fn require<'a>(
    fields: &'a [(String, String)],
    key: &str,
    path: &Path,
) -> Result<&'a str, HdfsError> {
    match fields
        .iter()
        .rev()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value.as_str())
    {
        Some(value) if !value.is_empty() => Ok(value),
        _ => Err(HdfsError::Protocol(format!(
            "{} is missing {key}",
            path.display()
        ))),
    }
}

fn parse_i32(text: &str, what: &str) -> Result<i32, HdfsError> {
    text.parse::<i32>()
        .map_err(|_| HdfsError::Protocol(format!("{what} is not an int")))
}

fn parse_i64(text: &str, what: &str) -> Result<i64, HdfsError> {
    text.parse::<i64>()
        .map_err(|_| HdfsError::Protocol(format!("{what} is not a long")))
}
