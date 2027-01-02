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

use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use hdfs_proto::HdfsError;

use crate::dirfd::JournalDir;
use crate::storage::io_err;

/// `NameNodeLayoutVersion.Feature.NVDIMM_SUPPORT`, the 3.5.0 current layout.
pub const LAYOUT_VERSION: i32 = -67;

/// `LayoutVersion.Feature.ADD_LAYOUT_FLAGS`. This and every newer layout
/// (a smaller negative number) stores a flags int after the version.
pub const ADD_LAYOUT_FLAGS: i32 = -50;

/// `NameNodeLayoutVersion.Feature.EDITLOG_LENGTH`. Older layouts do not
/// length-prefix ops, so this writer refuses them.
pub const EDITLOG_LENGTH: i32 = -56;

/// Layouts this process can write and reopen: Hadoop 3.5.0's `-67` through
/// the length-prefixed format introduced at `-56`.
#[must_use]
pub const fn layout_is_supported(layout: i32) -> bool {
    layout >= LAYOUT_VERSION && layout <= EDITLOG_LENGTH
}

pub const OP_END_LOG_SEGMENT: u8 = 23;
pub const OP_START_LOG_SEGMENT: u8 = 24;

const MIN_BODY_LEN: i32 = 12;
const CHECKSUM_LEN: usize = 4;

/// `dfs.namenode.max.op.size` default. A declared length above this is rejected
/// before any buffer of that size is allocated.
pub const MAX_OP_BYTES: usize = 50 * 1024 * 1024;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AppendFate {
    Written(u64),
    Replay(u64),
    Conflict,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SegmentScan {
    pub layout: i32,
    pub header_len: usize,
    pub first_txid: Option<u64>,
    pub last_txid: Option<u64>,
    pub next_txid: u64,
    pub valid_len: u64,
    pub crc: u32,
}

pub(crate) struct OpenSegment {
    start_txid: u64,
    next_txid: u64,
    path: PathBuf,
    file: File,
    broken: bool,
}

impl OpenSegment {
    // java: FileJournalManager.startLogSegment
    // java: EditLogFileOutputStream.create
    pub(crate) fn create_in(
        dir: &JournalDir<'_>,
        start_txid: u64,
        layout_version: i32,
    ) -> Result<Self, HdfsError> {
        if start_txid == 0 {
            return Err(HdfsError::InvalidArgument(
                "segment txid must be at least 1".into(),
            ));
        }
        // Reuse the file `getLogFile` found, including `edits_inprogress_1`,
        // so a second 19-digit sibling is not created beside it.
        let name = match locate_segment(dir, start_txid)? {
            Some(LocatedSegment::InProgress { name, .. }) => name,
            _ => in_progress_name(start_txid),
        };
        let mut file = if dir.is_file(&name) {
            let existing = dir.open_rw(&name)?;
            existing
                .set_len(0)
                .map_err(|err| HdfsError::Protocol(format!("{} {name}: {err}", dir.label())))?;
            existing
        } else {
            dir.write_new(&name)?
        };
        // `EditLogFileOutputStream.create`: header, then a 1MiB `OP_INVALID`
        // tail. `abort` leaves that tail; `close` truncates it on finalize.
        let header = header_bytes(layout_version);
        file.seek(SeekFrom::Start(0))
            .map_err(|err| HdfsError::Protocol(format!("{} {name}: {err}", dir.label())))?;
        preallocate(&mut file, Path::new(&name), header.len() as u64)?;
        file.seek(SeekFrom::Start(0))
            .map_err(|err| HdfsError::Protocol(format!("{} {name}: {err}", dir.label())))?;
        file.write_all(&header)
            .map_err(|err| HdfsError::Protocol(format!("{} {name}: {err}", dir.label())))?;
        file.seek(SeekFrom::Start(header.len() as u64))
            .map_err(|err| HdfsError::Protocol(format!("{} {name}: {err}", dir.label())))?;
        file.sync_all()
            .map_err(|err| HdfsError::Protocol(format!("{} {name}: {err}", dir.label())))?;
        // `Journal.startLogSegment` already deleted the Paxos decision
        // (`Journal.java` 614-620). A fault here is after that delete and
        // after the replacement header is durable.
        #[cfg(test)]
        if FAIL_AFTER_HEADER_SYNC.with(std::cell::Cell::get) {
            return Err(HdfsError::Protocol(
                "injected fault after header sync".into(),
            ));
        }
        Ok(Self {
            start_txid,
            next_txid: start_txid,
            path: PathBuf::from(&name),
            file,
            broken: false,
        })
    }

    // java: EditLogFileOutputStream.close
    // java: EditLogFileOutputStream.abort
    pub(crate) fn resume_in(
        dir: &JournalDir<'_>,
        start_txid: u64,
        layout_version: i32,
    ) -> Result<Self, HdfsError> {
        let name = in_progress_name(start_txid);
        let mut file = dir.open_rw(&name)?;
        let scan = scan_reader(&mut file, Path::new(dir.label()), true)?;
        if scan.layout != layout_version {
            return Err(HdfsError::Protocol(format!(
                "{} {name} layout is {}, journal is {layout_version}",
                dir.label(),
                scan.layout
            )));
        }
        let next_txid = match scan.last_txid {
            Some(txid) => txid.checked_add(1).ok_or_else(|| {
                HdfsError::InvalidArgument(format!("txid {txid} has no successor"))
            })?,
            None => start_txid,
        };
        // `valid_len` is the offset after the last frame `scanEditLog` kept,
        // including a gap a damaged `0xff` skipped. Padding after that offset
        // is the preallocation tail. Later frames are not cut off.
        file.set_len(scan.valid_len)
            .map_err(|err| HdfsError::Protocol(format!("{} {name}: {err}", dir.label())))?;
        file.seek(SeekFrom::Start(scan.valid_len))
            .map_err(|err| HdfsError::Protocol(format!("{} {name}: {err}", dir.label())))?;
        Ok(Self {
            start_txid,
            next_txid,
            path: PathBuf::from(name),
            file,
            broken: false,
        })
    }

    pub(crate) fn saved_layout(&mut self) -> i32 {
        let pos = self.file.stream_position().unwrap_or(0);
        let _ = self.file.seek(SeekFrom::Start(0));
        let layout = scan_file(&mut self.file, true)
            .map(|scan| scan.layout)
            .unwrap_or(LAYOUT_VERSION);
        let _ = self.file.seek(SeekFrom::Start(pos));
        layout
    }

    pub(crate) fn start_txid(&self) -> u64 {
        self.start_txid
    }

    pub(crate) fn next_txid(&self) -> u64 {
        self.next_txid
    }

    /// `Replay` means these bytes are already the durable prefix. `Conflict`
    /// means the same txids are durable with different bytes.
    pub(crate) fn append(
        &mut self,
        records: &[u8],
        first_txid: u64,
    ) -> Result<AppendFate, HdfsError> {
        if self.broken {
            return Err(HdfsError::Protocol(format!(
                "{} cannot accept another append after a failed rollback",
                self.path.display()
            )));
        }
        let ops = validated_batch(records)?;
        if ops[0].txid != first_txid {
            return Err(HdfsError::InvalidArgument(format!(
                "batch starts at {}, writer said {first_txid}",
                ops[0].txid
            )));
        }
        let last = ops[ops.len() - 1].txid;
        if first_txid < self.next_txid {
            return match self.stored_matches(records, first_txid)? {
                true => Ok(AppendFate::Replay(last)),
                false => Ok(AppendFate::Conflict),
            };
        }
        if first_txid != self.next_txid {
            return Err(HdfsError::InvalidArgument(format!(
                "next txid is {}, batch starts at {first_txid}",
                self.next_txid
            )));
        }
        let start = self
            .file
            .stream_position()
            .map_err(|err| io_err(&self.path, &err))?;
        if let Err(err) = preallocate(&mut self.file, &self.path, records.len() as u64) {
            self.rollback(start)?;
            return Err(err);
        }
        if let Err(err) = self.file.write_all(records) {
            self.rollback(start)?;
            return Err(io_err(&self.path, &err));
        }
        // Hadoop `EditLogFileOutputStream.flush` calls `fc.force(false)`
        // (`fdatasync`). Segment create and finalize still `sync_all` because
        // those paths change the inode size and directory entry.
        if let Err(err) = self.file.sync_data() {
            self.rollback(start)?;
            return Err(io_err(&self.path, &err));
        }
        self.next_txid = last
            .checked_add(1)
            .ok_or_else(|| HdfsError::InvalidArgument(format!("txid {last} has no successor")))?;
        Ok(AppendFate::Written(last))
    }

    fn rollback(&mut self, at: u64) -> Result<(), HdfsError> {
        let truncated = self.file.set_len(at);
        let sought = self.file.seek(SeekFrom::Start(at));
        if truncated.is_err() || sought.is_err() {
            self.broken = true;
            return Err(HdfsError::Protocol(format!(
                "{} could not roll back a failed append",
                self.path.display()
            )));
        }
        let pos = self
            .file
            .stream_position()
            .map_err(|err| io_err(&self.path, &err))?;
        let len = self
            .file
            .metadata()
            .map_err(|err| io_err(&self.path, &err))?
            .len();
        if pos != at || len != at {
            self.broken = true;
            return Err(HdfsError::Protocol(format!(
                "{} rolled back to the wrong offset",
                self.path.display()
            )));
        }
        Ok(())
    }

    fn stored_matches(&mut self, records: &[u8], first_txid: u64) -> Result<bool, HdfsError> {
        let resume_at = self
            .file
            .stream_position()
            .map_err(|err| io_err(&self.path, &err))?;
        self.file
            .seek(SeekFrom::Start(0))
            .map_err(|err| io_err(&self.path, &err))?;
        let matched = read_stored_slice(&mut self.file, &self.path, first_txid, records);
        self.file
            .seek(SeekFrom::Start(resume_at))
            .map_err(|err| io_err(&self.path, &err))?;
        matched
    }

    /// Finalize through the held directory fd: renameat, then fsync that fd.
    // java: FileJournalManager.finalizeLogSegment
    pub(crate) fn finalize_in(
        mut self,
        dir: &JournalDir<'_>,
        end_txid: u64,
    ) -> Result<(), HdfsError> {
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
        let end = self
            .file
            .stream_position()
            .map_err(|err| HdfsError::Protocol(format!("{} segment: {err}", dir.label())))?;
        // `EditLogFileOutputStream.close` drops the preallocated tail.
        self.file
            .set_len(end)
            .map_err(|err| HdfsError::Protocol(format!("{} segment: {err}", dir.label())))?;
        self.file
            .sync_all()
            .map_err(|err| HdfsError::Protocol(format!("{} segment: {err}", dir.label())))?;
        drop(self.file);
        let from = in_progress_name(self.start_txid);
        let to = finalized_name(self.start_txid, end_txid);
        if dir.is_file(&to) {
            return Err(HdfsError::AlreadyExists(to));
        }
        dir.rename(&from, &to)?;
        dir.sync()
    }
}

#[cfg(test)]
thread_local! {
    static FAIL_AFTER_HEADER_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Stop `EditLogFileOutputStream.create` after the header fsync.
#[cfg(test)]
pub(crate) fn arm_header_sync_fault(on: bool) {
    FAIL_AFTER_HEADER_SYNC.with(|flag| flag.set(on));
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
    encode_framed(marker.code(), txid)
}

#[must_use]
pub(crate) fn encode_framed(code: u8, txid: u64) -> Vec<u8> {
    let mut frame = Vec::with_capacity(17);
    frame.push(code);
    frame.extend_from_slice(&MIN_BODY_LEN.to_be_bytes());
    frame.extend_from_slice(&txid.to_be_bytes());
    let sum = crc32(&frame);
    frame.extend_from_slice(&sum.to_be_bytes());
    frame
}

/// One edit from a segment, body only (the bytes `writeFields` wrote).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EditRecord {
    pub code: u8,
    pub txid: u64,
    pub body: Vec<u8>,
}

/// Read a layout -67 segment, including a finalized file whose tail is
/// `0xff` padding and a segment that has no `OP_END_LOG_SEGMENT`.
pub fn read_frames(bytes: &[u8]) -> Result<Vec<EditRecord>, HdfsError> {
    if bytes.len() < 4 {
        return Err(HdfsError::Protocol("edit segment has no header".into()));
    }
    let layout = i32::from_be_bytes(bytes[0..4].try_into().expect("layout int"));
    if !layout_is_supported(layout) && layout != -1 {
        return Err(HdfsError::Protocol(format!(
            "edit segment layout {layout} is not a length-prefixed edit log"
        )));
    }
    let mut offset = 4usize;
    if layout <= ADD_LAYOUT_FLAGS {
        if bytes.len() < 8 {
            return Err(HdfsError::Protocol("edit segment header is short".into()));
        }
        let flags = i32::from_be_bytes(bytes[4..8].try_into().expect("flags int"));
        if flags != 0 {
            return Err(HdfsError::Protocol(format!(
                "edit segment has layout flags {flags}"
            )));
        }
        offset = 8;
    }
    let mut records = Vec::new();
    while offset < bytes.len() {
        match take_frame(&bytes[offset..])? {
            Frame::Padding => break,
            Frame::Torn => {
                return Err(HdfsError::Protocol(format!(
                    "edit segment stopped at byte {offset}"
                )));
            }
            Frame::Op(op, total) => {
                let length = usize::try_from(i32::from_be_bytes(
                    bytes[offset + 1..offset + 5].try_into().expect("length"),
                ))
                .unwrap_or(0);
                let body_end = offset + 1 + length;
                let body = bytes[offset + 13..body_end].to_vec();
                records.push(EditRecord {
                    code: op.code,
                    txid: op.txid,
                    body,
                });
                offset += total;
            }
        }
    }
    Ok(records)
}

pub fn parse_ops(records: &[u8]) -> Result<Vec<ParsedOp>, HdfsError> {
    let mut offset = 0;
    let mut ops = Vec::new();
    while offset < records.len() {
        match take_frame(&records[offset..])? {
            Frame::Op(op, next) => {
                ops.push(op);
                offset += next;
            }
            Frame::Padding | Frame::Torn => {
                return Err(HdfsError::Protocol(format!(
                    "edit batch stopped at byte {offset}"
                )));
            }
        }
    }
    Ok(ops)
}

#[cfg(test)]
#[allow(dead_code)]
pub(crate) fn read_segment(path: &Path) -> Result<(i32, Vec<ParsedOp>), HdfsError> {
    // In-progress files keep Java's 1MiB `OP_INVALID` tail. The ops are the
    // valid prefix; the tail is not part of the record.
    let scan = scan_segment(path, true)?;
    let mut file = File::open(path).map_err(|err| io_err(path, &err))?;
    let mut header = vec![0u8; scan.header_len];
    file.read_exact(&mut header)
        .map_err(|err| io_err(path, &err))?;
    let mut body = vec![0u8; usize::try_from(scan.valid_len).unwrap_or(0) - scan.header_len];
    if !body.is_empty() {
        file.read_exact(&mut body)
            .map_err(|err| io_err(path, &err))?;
    }
    Ok((scan.layout, parse_ops(&body)?))
}

pub(crate) fn scan_segment(path: &Path, allow_tail: bool) -> Result<SegmentScan, HdfsError> {
    let mut file = File::open(path).map_err(|err| io_err(path, &err))?;
    scan_reader(&mut file, path, allow_tail)
}

// java: FileJournalManager.scanLog
pub(crate) fn scan_file(file: &mut File, allow_tail: bool) -> Result<SegmentScan, HdfsError> {
    match scan_reader(file, Path::new("current"), allow_tail) {
        Ok(scan) => Ok(scan),
        // `EditLogFileInputStream.scanEditLog` (`EditLogFileInputStream.java`
        // 356-359) returns `INVALID_TXID` when the header is missing.
        // `Journal.scanStorageForLatestEdits` then moves the file aside.
        Err(err) if short_header(&err) => Ok(empty_scan()),
        Err(err) => Err(err),
    }
}

fn short_header(err: &HdfsError) -> bool {
    err.to_string().contains("shorter than an edit-log header")
}

fn empty_scan() -> SegmentScan {
    SegmentScan {
        layout: 0,
        header_len: 0,
        first_txid: None,
        last_txid: None,
        next_txid: 0,
        valid_len: 0,
        crc: 0,
    }
}

#[allow(dead_code)]
pub(crate) fn directory_history_in(dir: &JournalDir<'_>) -> Result<(u64, u32), HdfsError> {
    let mut crc = Crc32::new();
    let mut total = 0u64;
    for name in logical_names(dir)? {
        let mut file = dir.open_rw(&name)?;
        let scan = scan_file(&mut file, true)?;
        file.seek(SeekFrom::Start(0))
            .map_err(|err| HdfsError::Protocol(format!("{} {name}: {err}", dir.label())))?;
        hash_reader(&mut file, scan.valid_len, &mut crc, dir.label())?;
        total += scan.valid_len;
    }
    Ok((total, crc.finish()))
}

#[allow(dead_code)]
pub(crate) fn history_prefix_crc_in(
    dir: &JournalDir<'_>,
    mut prefix: u64,
) -> Result<u32, HdfsError> {
    let mut crc = Crc32::new();
    for name in logical_names(dir)? {
        if prefix == 0 {
            break;
        }
        let mut file = dir.open_rw(&name)?;
        let scan = scan_file(&mut file, true)?;
        let take = prefix.min(scan.valid_len);
        file.seek(SeekFrom::Start(0))
            .map_err(|err| HdfsError::Protocol(format!("{} {name}: {err}", dir.label())))?;
        hash_reader(&mut file, take, &mut crc, dir.label())?;
        prefix -= take;
    }
    if prefix != 0 {
        return Err(HdfsError::Protocol(format!(
            "{} is shorter than the requested prefix",
            dir.label()
        )));
    }
    Ok(crc.finish())
}

fn logical_names(dir: &JournalDir<'_>) -> Result<Vec<String>, HdfsError> {
    let mut names = Vec::new();
    for name in dir.file_names()? {
        if parse_finalized_name(&name).is_some() || parse_in_progress_name(&name).is_some() {
            names.push(name);
        }
    }
    names.sort_by_key(|name| {
        parse_finalized_name(name)
            .map(|(start, _)| start)
            .or_else(|| parse_in_progress_name(name))
            .unwrap_or(0)
    });
    Ok(names)
}

#[allow(dead_code)]
fn hash_reader(
    file: &mut File,
    mut left: u64,
    crc: &mut Crc32,
    label: &str,
) -> Result<(), HdfsError> {
    let mut buf = [0u8; 8192];
    while left > 0 {
        let n = usize::try_from(left.min(8192)).unwrap_or(0);
        let got = file
            .read(&mut buf[..n])
            .map_err(|err| HdfsError::Protocol(format!("{label}: {err}")))?;
        if got == 0 {
            return Err(HdfsError::Protocol(format!(
                "{label} ended before its validated length"
            )));
        }
        crc.update(&buf[..got]);
        left -= u64::try_from(got).unwrap_or(0);
    }
    Ok(())
}

// java: FileJournalManager.getLogFiles
pub(crate) fn logical_files(dir: &Path) -> Result<Vec<PathBuf>, HdfsError> {
    let mut finalized = Vec::new();
    let mut in_progress = Vec::new();
    let entries = fs::read_dir(dir).map_err(|err| io_err(dir, &err))?;
    for entry in entries {
        let entry = entry.map_err(|err| io_err(dir, &err))?;
        if !entry
            .file_type()
            .map(|kind| kind.is_file())
            .unwrap_or(false)
        {
            continue;
        }
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if let Some((start, _)) = parse_finalized_name(&name) {
            finalized.push((start, entry.path()));
        } else if let Some(start) = parse_in_progress_name(&name) {
            in_progress.push((start, entry.path()));
        }
    }
    finalized.sort_by_key(|(start, _)| *start);
    in_progress.sort_by_key(|(start, _)| *start);
    let mut paths = Vec::new();
    paths.extend(finalized.into_iter().map(|(_, path)| path));
    paths.extend(in_progress.into_iter().map(|(_, path)| path));
    Ok(paths)
}

/// Bytes returned by `getJournaledEdits`, including one layout header.
///
/// The batch is contiguous from `since`. A board with a few hundred megabytes
/// of RAM cannot hold every selected segment at once, so `max_bytes` stops
/// the batch early and `txn_count` is only what was copied.
#[derive(Debug)]
pub(crate) struct JournaledEdits {
    pub txn_count: u32,
    pub bytes: Vec<u8>,
}

/// Aggregate cap for one `getJournaledEdits` response, header included.
pub(crate) const JOURNALED_EDITS_BUDGET: usize = 8 * 1024 * 1024;

// java: FileJournalManager.getRemoteEditLogs
// java: FileJournalManager.selectInputStreams
pub(crate) fn copy_journaled_edits_in(
    dir: &JournalDir<'_>,
    since: u64,
    max_txns: u32,
    max_bytes: usize,
) -> Result<JournaledEdits, HdfsError> {
    copy_journaled_edits_from_names(dir, since, max_txns, max_bytes, None)
}

pub(crate) fn copy_journaled_edits_with_hint(
    dir: &JournalDir<'_>,
    since: u64,
    max_txns: u32,
    max_bytes: usize,
    open_segment: Option<u64>,
) -> Result<JournaledEdits, HdfsError> {
    if let Some(start) = open_segment {
        if since >= start {
            let candidate = in_progress_name(start);
            if dir.is_file(&candidate) {
                if let Ok(batch) = copy_journaled_edits_from_names(
                    dir,
                    since,
                    max_txns,
                    max_bytes,
                    Some(vec![candidate]),
                ) {
                    if batch.txn_count > 0 || max_txns == 0 {
                        return Ok(batch);
                    }
                }
            }
        }
    }
    copy_journaled_edits_in(dir, since, max_txns, max_bytes)
}

fn copy_journaled_edits_from_names(
    dir: &JournalDir<'_>,
    since: u64,
    max_txns: u32,
    max_bytes: usize,
    explicit: Option<Vec<String>>,
) -> Result<JournaledEdits, HdfsError> {
    let mut out = Vec::new();
    let mut count = 0u32;
    let mut expected = since;
    let mut layout = None;
    if max_txns == 0 {
        return Ok(JournaledEdits {
            txn_count: 0,
            bytes: out,
        });
    }
    let candidates = match explicit {
        Some(names) => names,
        None => logical_names(dir)?,
    };
    for name in candidates {
        if count >= max_txns {
            break;
        }
        if let Some((_start, end)) = parse_finalized_name(&name) {
            if end < since {
                continue;
            }
        }
        let label = Path::new(&name);
        let mut file = dir.open_ro(&name)?;
        let scan = scan_file(&mut file, true)?;
        if scan.last_txid.is_some_and(|last| last < since) {
            continue;
        }
        if let Some(started) = layout {
            if scan.layout != started {
                break;
            }
        }
        file.seek(std::io::SeekFrom::Start(0))
            .map_err(|err| io_err(label, &err))?;
        let mut limited = file.take(scan.valid_len);
        let mut header = vec![0u8; scan.header_len];
        if limited.read_exact(&mut header).is_err() {
            continue;
        }
        loop {
            if count >= max_txns {
                break;
            }
            let Some(frame) = read_one_frame(&mut limited, label)? else {
                break;
            };
            let txid = frame_txid(&frame)?;
            if txid < expected {
                continue;
            }
            if txid != expected {
                if count == 0 {
                    return Err(HdfsError::NotFound(format!(
                        "journal edits cache miss at txid {since}"
                    )));
                }
                return Ok(JournaledEdits {
                    txn_count: count,
                    bytes: out,
                });
            }
            let header_len = if layout.is_none() {
                header_bytes(scan.layout).len()
            } else {
                0
            };
            if out
                .len()
                .saturating_add(header_len)
                .saturating_add(frame.len())
                > max_bytes
            {
                if count == 0 {
                    return Err(HdfsError::Protocol(
                        "journaled edits response budget cannot hold one edit".into(),
                    ));
                }
                return Ok(JournaledEdits {
                    txn_count: count,
                    bytes: out,
                });
            }
            if layout.is_none() {
                out.extend(header_bytes(scan.layout));
                layout = Some(scan.layout);
            }
            out.extend(frame);
            count += 1;
            expected = expected
                .checked_add(1)
                .ok_or_else(|| HdfsError::InvalidArgument("txid overflow".into()))?;
        }
    }
    if count == 0 {
        return Err(HdfsError::NotFound(format!(
            "journal edits cache miss at txid {since}"
        )));
    }
    Ok(JournaledEdits {
        txn_count: count,
        bytes: out,
    })
}

fn read_one_frame(file: &mut impl Read, path: &Path) -> Result<Option<Vec<u8>>, HdfsError> {
    let mut opcode = [0u8; 1];
    match file.read(&mut opcode) {
        Ok(0) => return Ok(None),
        Ok(_) => {}
        Err(err) => return Err(io_err(path, &err)),
    }
    if opcode[0] == 0xff {
        return Ok(None);
    }
    let mut len_buf = [0u8; 4];
    if file.read_exact(&mut len_buf).is_err() {
        return Ok(None);
    }
    let length = i32::from_be_bytes(len_buf);
    if length < MIN_BODY_LEN {
        return Err(HdfsError::Protocol(format!(
            "{} edit op length {length} is below {MIN_BODY_LEN}",
            path.display()
        )));
    }
    let length_us = usize::try_from(length).map_err(|_| {
        HdfsError::Protocol(format!(
            "{} edit op length {length} does not fit",
            path.display()
        ))
    })?;
    let total = 5usize.saturating_add(length_us);
    if total > MAX_OP_BYTES {
        return Err(HdfsError::Protocol(format!(
            "{} edit op is {total} bytes; max is {MAX_OP_BYTES}",
            path.display()
        )));
    }
    let mut frame = vec![0u8; total];
    frame[0] = opcode[0];
    frame[1..5].copy_from_slice(&len_buf);
    if file.read_exact(&mut frame[5..]).is_err() {
        return Ok(None);
    }
    take_frame(&frame)?;
    Ok(Some(frame))
}

fn frame_txid(frame: &[u8]) -> Result<u64, HdfsError> {
    if frame.len() < 13 {
        return Err(HdfsError::Protocol(
            "edit op is shorter than its txid".into(),
        ));
    }
    let mut txid = [0u8; 8];
    txid.copy_from_slice(&frame[5..13]);
    Ok(u64::from_be_bytes(txid))
}

// java: FileJournalManager.isInProgress
pub(crate) fn parse_in_progress_name(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("edits_inprogress_")?;
    parse_fixed_txid(rest)
}

// java: FileJournalManager.getFirstTxId
// java: FileJournalManager.getLastTxId
pub(crate) fn parse_finalized_name(name: &str) -> Option<(u64, u64)> {
    let rest = name.strip_prefix("edits_")?;
    let (start, end) = rest.split_once('-')?;
    Some((parse_fixed_txid(start)?, parse_fixed_txid(end)?))
}

/// A name `FileJournalManager` recognizes. Moved-aside copies are known and
/// are not manifest entries. Anything else is ignored and does not stop a scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SegmentFile {
    Finalized { start: u64, end: u64 },
    InProgress { start: u64 },
}

/// `FileJournalManager` `EDITS_REGEX` and `EDITS_INPROGRESS_REGEX`.
/// Suffixes such as `.trash` do not match.
/// One segment file `FileJournalManager.getLogFile` would return.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LocatedSegment {
    Finalized { name: String, start: u64, end: u64 },
    InProgress { name: String, start: u64 },
}

/// `FileJournalManager.getLogFile` (`FileJournalManager.java` 499-519).
/// Any digit width. More than one match is an error.
// java: FileJournalManager.getLogFile
pub(crate) fn locate_segment(
    dir: &JournalDir<'_>,
    start: u64,
) -> Result<Option<LocatedSegment>, HdfsError> {
    let mut found = Vec::new();
    for name in dir.file_names()? {
        match classify_segment_name(&name) {
            Some(SegmentFile::Finalized {
                start: file_start,
                end,
            }) if file_start == start => found.push(LocatedSegment::Finalized {
                name,
                start: file_start,
                end,
            }),
            Some(SegmentFile::InProgress { start: file_start }) if file_start == start => found
                .push(LocatedSegment::InProgress {
                    name,
                    start: file_start,
                }),
            _ => {}
        }
    }
    match found.len() {
        0 => Ok(None),
        1 => Ok(found.pop()),
        _ => Err(HdfsError::AlreadyExists(format!(
            "More than one log segment starting at txid {start}"
        ))),
    }
}

/// `Journal.scanStorageForLatestEdits` (`Journal.java` 221-243).
/// Walks newest start first, renames a header-only file to `.empty`, and
/// returns the latest file that contains a transaction.
// java: Journal.scanStorageForLatestEdits
// java: FileJournalManager.moveAsideEmptyFile
pub(crate) fn retire_empty_logs(dir: &JournalDir<'_>) -> Result<Option<(u64, u64)>, HdfsError> {
    let mut files = Vec::new();
    for name in dir.file_names()? {
        let start = match classify_segment_name(&name) {
            Some(SegmentFile::Finalized { start, .. })
            | Some(SegmentFile::InProgress { start }) => start,
            None => continue,
        };
        files.push((start, name));
    }
    files.sort_by_key(|(start, _)| *start);
    while let Some((_, name)) = files.pop() {
        let mut file = dir.open_ro(&name)?;
        let scan = scan_file(&mut file, true)?;
        drop(file);
        if scan.last_txid.is_none() {
            // `EditLogFile.moveAsideEmptyFile` renames with `.empty`.
            let dest = format!("{name}.empty");
            if dir.exists(&dest) {
                let _ = dir.unlink(&dest);
            }
            dir.rename(&name, &dest)?;
            continue;
        }
        let start = match classify_segment_name(&name) {
            Some(SegmentFile::Finalized { start, .. })
            | Some(SegmentFile::InProgress { start }) => start,
            None => continue,
        };
        return Ok(Some((start, scan.last_txid.unwrap_or(start))));
    }
    dir.sync()?;
    Ok(None)
}

// java: FileJournalManager.matchEditLogs
pub(crate) fn classify_segment_name(name: &str) -> Option<SegmentFile> {
    if let Some((start, end)) = parse_finalized_name(name) {
        return Some(SegmentFile::Finalized { start, end });
    }
    if let Some(start) = parse_in_progress_name(name) {
        return Some(SegmentFile::InProgress { start });
    }
    None
}

/// `FileJournalManager` `edits_(\\d+)` / `edits_inprogress_(\\d+)`.
/// Any digit count, parsed as a Java `long`. Names this writer creates are
/// still zero-padded to 19 digits.
fn parse_fixed_txid(text: &str) -> Option<u64> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let value = text.parse::<i64>().ok()?;
    if value < 0 {
        return None;
    }
    Some(value as u64)
}

/// `EditLogFileOutputStream.MIN_PREALLOCATION_LENGTH`, filled with `OP_INVALID`.
const PREALLOC_LEN: u64 = 1024 * 1024;

/// Extend the file with 1MiB `0xff` chunks until `incoming` bytes fit after
/// the current position. The position is unchanged, matching
/// `EditLogFileOutputStream.preallocate`.
// java: EditLogFileOutputStream.preallocate
// java: EditLogFileOutputStream.flushAndSync
fn preallocate(file: &mut File, label: &Path, incoming: u64) -> Result<(), HdfsError> {
    let position = file.stream_position().map_err(|err| io_err(label, &err))?;
    let mut size = file.metadata().map_err(|err| io_err(label, &err))?.len();
    let mut need = incoming as i64 - (size as i64 - position as i64);
    if need <= 0 {
        return Ok(());
    }
    let fill = vec![0xffu8; PREALLOC_LEN as usize];
    while need > 0 {
        file.seek(SeekFrom::Start(size))
            .map_err(|err| io_err(label, &err))?;
        file.write_all(&fill).map_err(|err| io_err(label, &err))?;
        need -= PREALLOC_LEN as i64;
        size += PREALLOC_LEN;
    }
    file.seek(SeekFrom::Start(position))
        .map_err(|err| io_err(label, &err))?;
    Ok(())
}

// java: EditLogFileOutputStream.writeHeader
pub(crate) fn header_bytes(layout_version: i32) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(8);
    bytes.extend_from_slice(&layout_version.to_be_bytes());
    if layout_version <= ADD_LAYOUT_FLAGS {
        bytes.extend_from_slice(&0i32.to_be_bytes());
    }
    bytes
}

enum Frame {
    Op(ParsedOp, usize),
    Padding,
    Torn,
}

fn take_frame(records: &[u8]) -> Result<Frame, HdfsError> {
    if records.is_empty() {
        return Ok(Frame::Torn);
    }
    let code = records[0];
    // `0xff` is `OP_INVALID`, the preallocation terminator. `0x00` is `OP_ADD`.
    if code == 0xff {
        if records.iter().all(|byte| *byte == 0x00 || *byte == 0xff) {
            return Ok(Frame::Padding);
        }
        return Ok(Frame::Torn);
    }
    if records.len() < 17 {
        return Ok(Frame::Torn);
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
    let Some(total) = 1usize
        .checked_add(length)
        .and_then(|sum| sum.checked_add(CHECKSUM_LEN))
    else {
        return Err(HdfsError::Protocol("edit op length overflows".into()));
    };
    if total > MAX_OP_BYTES {
        // Same ceiling as the scanner. An edit this writer accepts must
        // still be one `scan_file` can reopen.
        return Err(HdfsError::Protocol(format!(
            "edit op is {total} bytes; max is {MAX_OP_BYTES}"
        )));
    }
    if records.len() < total {
        return Ok(Frame::Torn);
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
    if txid == 0 || txid > i64::MAX as u64 {
        return Err(HdfsError::InvalidArgument(format!(
            "edit op txid {txid} is outside Java's positive long range"
        )));
    }
    Ok(Frame::Op(ParsedOp { code, txid }, total))
}

fn validated_batch(records: &[u8]) -> Result<Vec<ParsedOp>, HdfsError> {
    let ops = parse_ops(records)?;
    if ops.is_empty() {
        return Err(HdfsError::InvalidArgument(
            "journal batch has no transactions".into(),
        ));
    }
    // A NameNode batch is the raw length-prefixed ops, including bodies.
    // Segment markers are the empty ops the quorum tests write; mkdir and
    // the other edit opcodes use the same frame.
    for pair in ops.windows(2) {
        if pair[1].txid != pair[0].txid + 1 {
            return Err(HdfsError::InvalidArgument(format!(
                "txid {} does not follow {}",
                pair[1].txid, pair[0].txid
            )));
        }
    }
    let last = ops[ops.len() - 1].txid;
    if last == i64::MAX as u64 {
        return Err(HdfsError::InvalidArgument(
            "txid has no successor in Java's long range".into(),
        ));
    }
    Ok(ops)
}

// java: FileJournalManager.hasCorruptHeader
// java: FileJournalManager.containsTxId
// java: FileJournalManager.moveAsideCorruptFile
// java: FileJournalManager.moveAsideTrashFile
// java: FileJournalManager.moveAsideStaleInprogressFile
// java: FileJournalManager.renameSelf
fn scan_reader(file: &mut File, path: &Path, allow_tail: bool) -> Result<SegmentScan, HdfsError> {
    let mut header = [0u8; 4];
    read_exact_some(file, &mut header, path)?;
    let layout = i32::from_be_bytes(header);
    // `EditLogFileInputStream.init` (`EditLogFileInputStream.java` 166-174).
    // A preallocation of `0xff` with no header is layout -1: no transactions.
    if layout == -1 {
        return Ok(empty_scan());
    }
    if !layout_is_supported(layout) {
        return Err(HdfsError::Protocol(format!(
            "{} layout {layout} is not a length-prefixed edit log",
            path.display()
        )));
    }
    let mut crc = Crc32::new();
    crc.update(&header);
    let mut header_len = 4usize;
    if layout <= ADD_LAYOUT_FLAGS {
        let mut flags = [0u8; 4];
        read_exact_some(file, &mut flags, path)?;
        let flag_value = i32::from_be_bytes(flags);
        if flag_value != 0 {
            return Err(HdfsError::Protocol(format!(
                "{} has layout flags {flag_value}",
                path.display()
            )));
        }
        crc.update(&flags);
        header_len = 8;
    }
    let mut valid_len = header_len as u64;
    let mut first_txid = None;
    let mut last_txid = None;
    let mut previous = None;
    loop {
        let mut probe = [0u8; 1];
        let got = read_some(file, &mut probe, path)?;
        if got == 0 {
            break;
        }
        if probe[0] == 0xff {
            let at = file.stream_position().map_err(|err| io_err(path, &err))? - 1;
            // `FSEditLogOp.Reader.verifyTerminator`. A pure 0x00/0xff tail ends
            // the scan. Any other byte is not a terminator:
            // `FSEditLogLoader.scanEditLog` catches, calls `resync`, and keeps
            // reading. Restart does not cut the file off at that byte.
            match padding_tail(file, path)? {
                true => {
                    if !allow_tail {
                        return Err(HdfsError::Protocol(format!(
                            "{} has preallocation padding",
                            path.display()
                        )));
                    }
                    break;
                }
                false => {
                    let Some(next) = resync_frame(file, path, at + 1)? else {
                        break;
                    };
                    file.seek(SeekFrom::Start(next))
                        .map_err(|err| io_err(path, &err))?;
                    continue;
                }
            }
        }
        let opcode_at = file.stream_position().map_err(|err| io_err(path, &err))? - 1;
        // `FSEditLogLoader.scanEditLog` catches a bad frame, calls `resync`,
        // and keeps a later intact op. A finalized file still reports the error.
        match read_op(file, path, probe[0], allow_tail, &mut crc) {
            Err(ref err) if allow_tail && err.to_string().contains("checksum") => {
                let Some(next) = resync_frame(file, path, opcode_at + 1)? else {
                    break;
                };
                file.seek(SeekFrom::Start(next))
                    .map_err(|err| io_err(path, &err))?;
                continue;
            }
            Err(err) => return Err(err),
            Ok(None) => break,
            Ok(Some((op, _frame_len))) => {
                if let Some(prev) = previous {
                    if op.txid != prev + 1 {
                        return Err(HdfsError::Protocol(format!(
                            "{} txid {} does not follow {prev}",
                            path.display(),
                            op.txid
                        )));
                    }
                }
                previous = Some(op.txid);
                if first_txid.is_none() {
                    first_txid = Some(op.txid);
                }
                last_txid = Some(op.txid);
                // File offset, so a skipped gap stays inside the kept prefix.
                // `resume_in` truncates to this length and must not drop a
                // later frame. `FSEditLogLoader.EditLogValidation.validLength`.
                valid_len = file.stream_position().map_err(|err| io_err(path, &err))?;
            }
        }
    }
    finish_scan(layout, header_len, first_txid, last_txid, valid_len, crc)
}

fn finish_scan(
    layout: i32,
    header_len: usize,
    first_txid: Option<u64>,
    last_txid: Option<u64>,
    valid_len: u64,
    crc: Crc32,
) -> Result<SegmentScan, HdfsError> {
    let next_txid = match last_txid {
        Some(txid) => txid
            .checked_add(1)
            .ok_or_else(|| HdfsError::InvalidArgument(format!("txid {txid} has no successor")))?,
        None => 0,
    };
    Ok(SegmentScan {
        layout,
        header_len,
        first_txid,
        last_txid,
        next_txid,
        valid_len,
        crc: crc.finish(),
    })
}

/// Byte after a damaged `0xff`, where the next frame or a real terminator starts.
///
/// `EditLogInputStream.resync` / `FSEditLogOp.Reader.readOp(skipBrokenEdits)`.
/// One bad byte is skipped at a time. A later intact frame is kept. A pure
/// `0x00`/`0xff` tail is returned so the caller can end the scan there
/// without treating it as a transaction.
fn resync_frame(file: &mut File, path: &Path, start: u64) -> Result<Option<u64>, HdfsError> {
    let end = file
        .seek(SeekFrom::End(0))
        .map_err(|err| io_err(path, &err))?;
    let mut pos = start;
    while pos < end {
        file.seek(SeekFrom::Start(pos))
            .map_err(|err| io_err(path, &err))?;
        let mut probe = [0u8; 1];
        if read_some(file, &mut probe, path)? == 0 {
            return Ok(None);
        }
        if probe[0] == 0xff {
            if padding_tail(file, path)? {
                return Ok(Some(pos));
            }
            pos += 1;
            continue;
        }
        file.seek(SeekFrom::Start(pos))
            .map_err(|err| io_err(path, &err))?;
        let mut opcode = [0u8; 1];
        if read_some(file, &mut opcode, path)? == 0 {
            return Ok(None);
        }
        let mut ignore = Crc32::new();
        match read_op(file, path, opcode[0], true, &mut ignore) {
            Ok(Some(_)) => return Ok(Some(pos)),
            Ok(None) | Err(_) => pos += 1,
        }
    }
    Ok(None)
}

/// `true` when every byte still in the file is preallocation (`0x00` or `0xff`).
fn padding_tail(file: &mut File, path: &Path) -> Result<bool, HdfsError> {
    let mut buf = [0u8; 8192];
    loop {
        let got = read_some(file, &mut buf, path)?;
        if got == 0 {
            return Ok(true);
        }
        if buf[..got].iter().any(|byte| *byte != 0x00 && *byte != 0xff) {
            return Ok(false);
        }
    }
}

/// Stream one edit. `None` means a torn tail that an in-progress log may keep
/// as a prefix. The logical CRC covers the opcode through the body, not the
/// checksum, and never allocates the frame.
fn read_op(
    file: &mut File,
    path: &Path,
    opcode: u8,
    allow_tail: bool,
    logical: &mut Crc32,
) -> Result<Option<(ParsedOp, usize)>, HdfsError> {
    let mut len_buf = [0u8; 4];
    if read_some(file, &mut len_buf, path)? < 4 {
        return torn(allow_tail, path);
    }
    let length = i32::from_be_bytes(len_buf);
    if length < MIN_BODY_LEN {
        return Err(HdfsError::Protocol(format!(
            "{} edit op length {length} is below {MIN_BODY_LEN}",
            path.display()
        )));
    }
    let length = usize::try_from(length).map_err(|_| {
        HdfsError::Protocol(format!(
            "{} edit op length {length} does not fit",
            path.display()
        ))
    })?;
    let total = 1usize
        .checked_add(length)
        .and_then(|sum| sum.checked_add(CHECKSUM_LEN))
        .ok_or_else(|| {
            HdfsError::Protocol(format!("{} edit op length overflows", path.display()))
        })?;
    if total > MAX_OP_BYTES {
        // An in-progress scan stops at an impossible length and keeps the
        // prefix. A `0x00` byte is not a gap Java skips to find a later op.
        if allow_tail {
            return Ok(None);
        }
        return Err(HdfsError::Protocol(format!(
            "{} edit op is {total} bytes; max is {MAX_OP_BYTES}",
            path.display()
        )));
    }
    let mut txid_buf = [0u8; 8];
    if read_some(file, &mut txid_buf, path)? < 8 {
        return torn(allow_tail, path);
    }
    let txid = u64::from_be_bytes(txid_buf);
    if txid == 0 || txid > i64::MAX as u64 {
        // A crash can leave the txid bytes as preallocation (0xff, or 0x00).
        // An in-progress log keeps the validated prefix. A finalized log and
        // any tail that is not padding stay errors.
        let unwritten = txid_buf.iter().all(|byte| *byte == 0x00 || *byte == 0xff);
        if allow_tail && unwritten && padding_tail(file, path)? {
            return Ok(None);
        }
        return Err(HdfsError::InvalidArgument(format!(
            "{} txid {txid} is outside Java's positive long range",
            path.display()
        )));
    }
    let mut op_crc = Crc32::new();
    op_crc.update(&[opcode]);
    op_crc.update(&len_buf);
    op_crc.update(&txid_buf);
    logical.update(&[opcode]);
    logical.update(&len_buf);
    logical.update(&txid_buf);
    let mut left = length - 12;
    let mut buf = [0u8; 8192];
    while left > 0 {
        let n = left.min(buf.len());
        let got = read_some(file, &mut buf[..n], path)?;
        if got < n {
            return torn(allow_tail, path);
        }
        op_crc.update(&buf[..got]);
        logical.update(&buf[..got]);
        left -= got;
    }
    let mut sum = [0u8; 4];
    if read_some(file, &mut sum, path)? < 4 {
        return torn(allow_tail, path);
    }
    let stored = u32::from_be_bytes(sum);
    if stored != op_crc.finish() {
        if allow_tail && padding_tail(file, path)? {
            return Ok(None);
        }
        return Err(HdfsError::Protocol(format!(
            "{} edit op checksum is {stored:08x}",
            path.display()
        )));
    }
    Ok(Some((ParsedOp { code: opcode, txid }, total)))
}

fn torn(allow_tail: bool, path: &Path) -> Result<Option<(ParsedOp, usize)>, HdfsError> {
    if allow_tail {
        Ok(None)
    } else {
        Err(HdfsError::Protocol(format!(
            "{} has a torn tail",
            path.display()
        )))
    }
}

fn read_stored_slice(
    file: &mut File,
    path: &Path,
    first_txid: u64,
    records: &[u8],
) -> Result<bool, HdfsError> {
    file.seek(SeekFrom::Start(0))
        .map_err(|err| io_err(path, &err))?;
    let mut header = [0u8; 4];
    read_exact_some(file, &mut header, path)?;
    let layout = i32::from_be_bytes(header);
    if layout <= ADD_LAYOUT_FLAGS {
        let mut flags = [0u8; 4];
        read_exact_some(file, &mut flags, path)?;
    }
    loop {
        let start = file.stream_position().map_err(|err| io_err(path, &err))?;
        let mut probe = [0u8; 1];
        if read_some(file, &mut probe, path)? == 0 || probe[0] == 0xff {
            return Ok(false);
        }
        let mut len_buf = [0u8; 4];
        if read_some(file, &mut len_buf, path)? < 4 {
            return Ok(false);
        }
        let length = i32::from_be_bytes(len_buf);
        if length < MIN_BODY_LEN {
            return Ok(false);
        }
        let length = usize::try_from(length).unwrap_or(0);
        let total = 1 + length + CHECKSUM_LEN;
        let mut skip = total - 5;
        let mut buf = [0u8; 4096];
        while skip > 0 {
            let n = skip.min(buf.len());
            if read_some(file, &mut buf[..n], path)? < n {
                return Ok(false);
            }
            skip -= n;
        }
        let txid = {
            file.seek(SeekFrom::Start(start + 5))
                .map_err(|err| io_err(path, &err))?;
            let mut raw = [0u8; 8];
            read_exact_some(file, &mut raw, path)?;
            u64::from_be_bytes(raw)
        };
        file.seek(SeekFrom::Start(start + u64::try_from(total).unwrap_or(0)))
            .map_err(|err| io_err(path, &err))?;
        if txid == first_txid {
            file.seek(SeekFrom::Start(start))
                .map_err(|err| io_err(path, &err))?;
            let mut got = vec![0u8; records.len()];
            let n = read_some(file, &mut got, path)?;
            return Ok(n == records.len() && got == records);
        }
    }
}

fn read_exact_some(file: &mut File, buf: &mut [u8], path: &Path) -> Result<(), HdfsError> {
    if read_some(file, buf, path)? == buf.len() {
        Ok(())
    } else {
        Err(HdfsError::Protocol(format!(
            "{} is shorter than an edit-log header",
            path.display()
        )))
    }
}

fn read_some(file: &mut File, buf: &mut [u8], path: &Path) -> Result<usize, HdfsError> {
    let mut got = 0;
    while got < buf.len() {
        match file.read(&mut buf[got..]) {
            Ok(0) => return Ok(got),
            Ok(n) => got += n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(io_err(path, &err)),
        }
    }
    Ok(got)
}

struct Crc32 {
    state: u32,
}

impl Crc32 {
    fn new() -> Self {
        Self { state: 0xffff_ffff }
    }

    fn update(&mut self, data: &[u8]) {
        for &byte in data {
            self.state ^= u32::from(byte);
            for _ in 0..8 {
                let mask = (self.state & 1).wrapping_neg();
                self.state = (self.state >> 1) ^ (0xedb8_8320 & mask);
            }
        }
    }

    fn finish(self) -> u32 {
        !self.state
    }
}

pub(crate) fn crc32(data: &[u8]) -> u32 {
    let mut crc = Crc32::new();
    crc.update(data);
    crc.finish()
}

/// One length-prefixed edit, including a non-empty body.
///
/// `body` is the bytes after the txid and before the checksum. Length counts
/// the txid and the body, which is the rule in `FSEditLogOp.Writer.writeOp`.
// java: EditLogFileOutputStream.write
// java: EditLogFileOutputStream.writeRaw
pub fn encode_edit(code: u8, txid: u64, body: &[u8]) -> Result<Vec<u8>, HdfsError> {
    if code == 0xff {
        return Err(HdfsError::InvalidArgument(
            "opcode 0xff is the edit-log padding marker".into(),
        ));
    }
    if txid == 0 || txid > i64::MAX as u64 {
        return Err(HdfsError::InvalidArgument(format!(
            "edit op txid {txid} is outside Java's positive long range"
        )));
    }
    let body_len = i32::try_from(body.len()).map_err(|_| {
        HdfsError::InvalidArgument(format!(
            "edit body is {} bytes; it does not fit a Java int",
            body.len()
        ))
    })?;
    let length = body_len
        .checked_add(MIN_BODY_LEN)
        .ok_or_else(|| HdfsError::InvalidArgument("edit op length overflows".into()))?;
    if length < MIN_BODY_LEN {
        return Err(HdfsError::InvalidArgument(format!(
            "edit op length {length} is below {MIN_BODY_LEN}"
        )));
    }
    let length_us = usize::try_from(length).map_err(|_| {
        HdfsError::InvalidArgument(format!(
            "edit op length {length} does not fit this platform"
        ))
    })?;
    let total = 1usize
        .checked_add(length_us)
        .and_then(|sum| sum.checked_add(CHECKSUM_LEN))
        .ok_or_else(|| HdfsError::InvalidArgument("edit op length overflows".into()))?;
    if total > MAX_OP_BYTES {
        return Err(HdfsError::InvalidArgument(format!(
            "edit op is {total} bytes; max is {MAX_OP_BYTES}"
        )));
    }
    let mut frame = Vec::with_capacity(total);
    frame.push(code);
    frame.extend_from_slice(&length.to_be_bytes());
    frame.extend_from_slice(&txid.to_be_bytes());
    frame.extend_from_slice(body);
    let sum = crc32(&frame);
    frame.extend_from_slice(&sum.to_be_bytes());
    Ok(frame)
}

/// A validated edit inside one segment. `body` is empty when the caller asked
/// not to keep it. `logical_crc` covers the opcode through the body.
pub(crate) struct ReadFrame {
    pub code: u8,
    pub txid: u64,
    pub body: Vec<u8>,
    pub start: u64,
    pub logical_crc: u32,
}

pub(crate) struct SegmentReader {
    file: File,
    path: PathBuf,
    valid_end: u64,
}

impl SegmentReader {
    pub(crate) fn open(path: &Path) -> Result<Self, HdfsError> {
        let file = File::open(path).map_err(|err| io_err(path, &err))?;
        Self::from_file(file, &path.display().to_string())
    }

    pub(crate) fn from_file(mut file: File, label: &str) -> Result<Self, HdfsError> {
        let scan = scan_file(&mut file, true)?;
        let header = u64::try_from(scan.header_len).unwrap_or(0);
        file.seek(SeekFrom::Start(header))
            .map_err(|err| HdfsError::Protocol(format!("{label}: {err}")))?;
        Ok(Self {
            file,
            path: PathBuf::from(label),
            valid_end: scan.valid_len,
        })
    }

    pub(crate) fn position(&mut self) -> Result<u64, HdfsError> {
        self.file
            .stream_position()
            .map_err(|err| io_err(&self.path, &err))
    }

    pub(crate) fn seek_to(&mut self, pos: u64) -> Result<(), HdfsError> {
        self.file
            .seek(SeekFrom::Start(pos))
            .map_err(|err| io_err(&self.path, &err))?;
        Ok(())
    }

    /// Compare one frame's body to `body` in 8 KiB pieces. A valid frame with
    /// different bytes returns false. A bad checksum is an error. The reader
    /// is left at the end of the frame.
    pub(crate) fn matches_body(
        &mut self,
        start: u64,
        expect_code: u8,
        expect_txid: u64,
        body: &[u8],
    ) -> Result<bool, HdfsError> {
        self.seek_to(start)?;
        let mut code_buf = [0u8; 1];
        read_exact_some(&mut self.file, &mut code_buf, &self.path)?;
        let mut len_buf = [0u8; 4];
        read_exact_some(&mut self.file, &mut len_buf, &self.path)?;
        let length = i32::from_be_bytes(len_buf);
        if length < MIN_BODY_LEN {
            return Err(HdfsError::Protocol(format!(
                "{} edit op length {length} is below {MIN_BODY_LEN}",
                self.path.display()
            )));
        }
        let length_us = usize::try_from(length).map_err(|_| {
            HdfsError::Protocol(format!(
                "{} edit op length {length} does not fit",
                self.path.display()
            ))
        })?;
        let mut txid_buf = [0u8; 8];
        read_exact_some(&mut self.file, &mut txid_buf, &self.path)?;
        let txid = u64::from_be_bytes(txid_buf);
        let mut logical = Crc32::new();
        logical.update(&code_buf);
        logical.update(&len_buf);
        logical.update(&txid_buf);
        let mut left = length_us - 12;
        let mut offset = 0usize;
        let mut equal = code_buf[0] == expect_code && txid == expect_txid && left == body.len();
        let mut buf = [0u8; 8192];
        while left > 0 {
            let n = left.min(buf.len());
            read_exact_some(&mut self.file, &mut buf[..n], &self.path)?;
            logical.update(&buf[..n]);
            if equal && buf[..n] != body[offset..offset + n] {
                equal = false;
            }
            offset += n;
            left -= n;
        }
        let mut sum = [0u8; 4];
        read_exact_some(&mut self.file, &mut sum, &self.path)?;
        if u32::from_be_bytes(sum) != logical.finish() {
            return Err(HdfsError::Protocol(format!(
                "{} edit op checksum does not match",
                self.path.display()
            )));
        }
        let end = self.position()?;
        if end > self.valid_end {
            return Err(HdfsError::Protocol(format!(
                "{} frame extends past its validated prefix",
                self.path.display()
            )));
        }
        Ok(equal)
    }

    /// Read the next frame that `scan_segment` accepted. `keep_body` retains
    /// the bytes after the txid. The checksum is checked either way, and the
    /// body is copied in 8 KiB pieces so a large op is still bounded by
    /// [`MAX_OP_BYTES`].
    pub(crate) fn next_frame(&mut self, keep_body: bool) -> Result<Option<ReadFrame>, HdfsError> {
        let start = self.position()?;
        if start >= self.valid_end {
            return Ok(None);
        }
        let mut code_buf = [0u8; 1];
        read_exact_some(&mut self.file, &mut code_buf, &self.path)?;
        let code = code_buf[0];
        if code == 0xff {
            return Err(HdfsError::Protocol(format!(
                "{} has padding inside its validated prefix",
                self.path.display()
            )));
        }
        let mut len_buf = [0u8; 4];
        read_exact_some(&mut self.file, &mut len_buf, &self.path)?;
        let length = i32::from_be_bytes(len_buf);
        if length < MIN_BODY_LEN {
            return Err(HdfsError::Protocol(format!(
                "{} edit op length {length} is below {MIN_BODY_LEN}",
                self.path.display()
            )));
        }
        let length_us = usize::try_from(length).map_err(|_| {
            HdfsError::Protocol(format!(
                "{} edit op length {length} does not fit",
                self.path.display()
            ))
        })?;
        let total = 1usize
            .checked_add(length_us)
            .and_then(|sum| sum.checked_add(CHECKSUM_LEN))
            .ok_or_else(|| {
                HdfsError::Protocol(format!("{} edit op length overflows", self.path.display()))
            })?;
        if total > MAX_OP_BYTES {
            return Err(HdfsError::Protocol(format!(
                "{} edit op is {total} bytes; max is {MAX_OP_BYTES}",
                self.path.display()
            )));
        }
        let mut txid_buf = [0u8; 8];
        read_exact_some(&mut self.file, &mut txid_buf, &self.path)?;
        let txid = u64::from_be_bytes(txid_buf);
        if txid == 0 || txid > i64::MAX as u64 {
            return Err(HdfsError::InvalidArgument(format!(
                "{} txid {txid} is outside Java's positive long range",
                self.path.display()
            )));
        }
        let mut logical = Crc32::new();
        logical.update(&code_buf);
        logical.update(&len_buf);
        logical.update(&txid_buf);
        let mut left = length_us - 12;
        let mut buf = [0u8; 8192];
        let mut body = Vec::new();
        if keep_body {
            body.reserve(left);
        }
        while left > 0 {
            let n = left.min(buf.len());
            read_exact_some(&mut self.file, &mut buf[..n], &self.path)?;
            logical.update(&buf[..n]);
            if keep_body {
                body.extend_from_slice(&buf[..n]);
            }
            left -= n;
        }
        let mut sum = [0u8; 4];
        read_exact_some(&mut self.file, &mut sum, &self.path)?;
        let stored = u32::from_be_bytes(sum);
        let logical_crc = logical.finish();
        if stored != logical_crc {
            return Err(HdfsError::Protocol(format!(
                "{} edit op checksum is {stored:08x}",
                self.path.display()
            )));
        }
        let end = self.position()?;
        if end > self.valid_end {
            return Err(HdfsError::Protocol(format!(
                "{} frame extends past its validated prefix",
                self.path.display()
            )));
        }
        Ok(Some(ReadFrame {
            code,
            txid,
            body,
            start,
            logical_crc,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_names_accept_moved_aside_copies_and_ignore_unknown() {
        assert_eq!(
            classify_segment_name("edits_0000000000000000001-0000000000000000100"),
            Some(SegmentFile::Finalized { start: 1, end: 100 })
        );
        assert_eq!(
            classify_segment_name("edits_inprogress_0000000000000000201"),
            Some(SegmentFile::InProgress { start: 201 })
        );
        assert!(classify_segment_name("edits_inprogress_0000000000000000201.empty").is_none());
        assert!(classify_segment_name("edits_inprogress_0000000000000000201.corrupt").is_none());
        assert!(classify_segment_name("edits_inprogress_0000000000000000201.stale").is_none());
        assert!(
            classify_segment_name("edits_0000000000000000001-0000000000000000100.trash").is_none()
        );
        assert_eq!(
            classify_segment_name("edits_1-10"),
            Some(SegmentFile::Finalized { start: 1, end: 10 })
        );
        assert_eq!(
            classify_segment_name("edits_inprogress_11"),
            Some(SegmentFile::InProgress { start: 11 })
        );
        assert!(classify_segment_name("VERSION").is_none());
        assert!(classify_segment_name("edits_1-10.trash").is_none());
        assert!(classify_segment_name("edits_short").is_none());
    }

    #[test]
    fn crc32_matches_java_util_zip() {
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
    }

    #[test]
    fn an_edit_with_a_body_parses_as_one_op() {
        let frame = encode_edit(7, 2, b"hello").unwrap();
        let ops = parse_ops(&frame).unwrap();
        assert_eq!(ops, vec![ParsedOp { code: 7, txid: 2 }]);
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

    #[test]
    fn an_add_op_before_padding_is_kept() {
        let dir = std::env::temp_dir().join(format!("hdfs-jn-add-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(in_progress_name(1));
        let mut bytes = header_bytes(LAYOUT_VERSION);
        bytes.extend(encode_marker(SegmentMarker::Start, 1));
        bytes.extend(encode_framed(0, 2));
        bytes.extend_from_slice(&[0xff, 0xff, 0xff]);
        fs::write(&path, &bytes).unwrap();
        let scan = scan_segment(&path, true).unwrap();
        assert_eq!(scan.last_txid, Some(2));
        assert_eq!(scan.valid_len, (bytes.len() - 3) as u64);
        let held = File::open(&dir).unwrap();
        let view = crate::dirfd::borrow_dir(&held, "current");
        let segment = OpenSegment::resume_in(&view, 1, LAYOUT_VERSION).unwrap();
        assert_eq!(segment.next_txid(), 3);
        assert_eq!(fs::metadata(&path).unwrap().len(), scan.valid_len);
        drop(segment);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_huge_declared_length_is_rejected_without_allocating_it() {
        let dir = std::env::temp_dir().join(format!("hdfs-jn-huge-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("edits_0000000000000000001-0000000000000000001");
        let mut bytes = header_bytes(LAYOUT_VERSION);
        bytes.push(0);
        bytes.extend_from_slice(&(MAX_OP_BYTES as i32).to_be_bytes());
        bytes.extend_from_slice(&1u64.to_be_bytes());
        fs::write(&path, &bytes).unwrap();
        let err = scan_segment(&path, false).unwrap_err();
        let text = err.to_string();
        assert!(text.contains("max"), "{text}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_preallocated_txid_keeps_the_valid_prefix() {
        let dir = std::env::temp_dir().join(format!("hdfs-jn-torn-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join(in_progress_name(1));
        let mut bytes = header_bytes(LAYOUT_VERSION);
        bytes.extend(encode_marker(SegmentMarker::Start, 1));
        let prefix = bytes.len() as u64;
        bytes.push(0);
        bytes.extend_from_slice(&12i32.to_be_bytes());
        bytes.extend_from_slice(&[0xff; 8]);
        bytes.extend_from_slice(&[0xff; 16]);
        fs::write(&path, &bytes).unwrap();
        let scan = scan_segment(&path, true).unwrap();
        assert_eq!(scan.last_txid, Some(1));
        assert_eq!(scan.valid_len, prefix);
        assert!(scan_segment(&path, false).is_err());
        let held = File::open(&dir).unwrap();
        let view = crate::dirfd::borrow_dir(&held, "current");
        let segment = OpenSegment::resume_in(&view, 1, LAYOUT_VERSION).unwrap();
        assert_eq!(segment.next_txid(), 2);
        assert_eq!(fs::metadata(&path).unwrap().len(), prefix);
        drop(segment);
        let interior = dir.join("edits_0000000000000000001-0000000000000000001");
        let mut corrupt = bytes[..prefix as usize].to_vec();
        corrupt.push(0);
        corrupt.extend_from_slice(&12i32.to_be_bytes());
        corrupt.extend_from_slice(&[0xff; 8]);
        corrupt.push(0x01);
        fs::write(&interior, &corrupt).unwrap();
        assert!(scan_segment(&interior, true).is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn journaled_edits_start_with_the_layout_header() {
        let dir = write_segment("header", 1);
        let held = File::open(&dir).unwrap();
        let view = crate::dirfd::borrow_dir(&held, "current");
        let batch = copy_journaled_edits_in(&view, 1, 10, JOURNALED_EDITS_BUDGET).unwrap();
        assert!(batch.txn_count >= 1);
        assert_eq!(&batch.bytes[..4], &LAYOUT_VERSION.to_be_bytes());
        assert_ne!(&batch.bytes[..4], &0x1800_0000u32.to_be_bytes());
    }

    #[test]
    fn journaled_edits_stop_at_the_byte_budget() {
        let dir = write_segment("budget", 1);
        let one = header_bytes(LAYOUT_VERSION).len() + 17;
        let held = File::open(&dir).unwrap();
        let view = crate::dirfd::borrow_dir(&held, "current");
        let batch = copy_journaled_edits_in(&view, 1, 10, one).unwrap();
        assert_eq!(batch.txn_count, 1);
        assert!(batch.bytes.len() <= one);
    }

    #[test]
    fn journaled_edits_reject_a_request_that_starts_in_a_gap() {
        let dir = write_segment("gap-read", 101);
        let held = File::open(&dir).unwrap();
        let view = crate::dirfd::borrow_dir(&held, "current");
        let err = copy_journaled_edits_in(&view, 50, 10, JOURNALED_EDITS_BUDGET).unwrap_err();
        assert!(err.to_string().contains("cache miss"), "{err}");
    }

    #[test]
    fn copy_journaled_edits_skips_old_finalized_segments_without_opening() {
        let dir = write_segment("skip-old", 101);
        // Place a corrupt finalized segment for txids 1..=2; since=101 must skip it without opening.
        fs::write(dir.join(finalized_name(1, 2)), b"not a valid edit log").unwrap();
        let held = File::open(&dir).unwrap();
        let view = crate::dirfd::borrow_dir(&held, "current");
        let batch = copy_journaled_edits_in(&view, 101, 10, JOURNALED_EDITS_BUDGET).unwrap();
        assert_eq!(batch.txn_count, 1);
    }

    fn write_segment(name: &str, start: u64) -> PathBuf {
        let root = std::env::temp_dir().join(format!("hdfs-jn-copy-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let journal = crate::Journal::open(
            &root,
            "ns1",
            &crate::JournalFormat::hadoop_3_5(7, "CID-test"),
        )
        .unwrap();
        journal.new_epoch(crate::Epoch::new(1), "ns1").unwrap();
        journal
            .start_segment_for_rpc(crate::Epoch::new(1), start, LAYOUT_VERSION)
            .unwrap();
        let records = if start == 1 {
            let mut records = encode_marker(SegmentMarker::Start, 1);
            records.extend(encode_marker(SegmentMarker::End, 2));
            records
        } else {
            encode_marker(SegmentMarker::Start, start)
        };
        let count = if start == 1 { 2 } else { 1 };
        let _ = count;
        journal
            .journal(crate::Epoch::new(1), start, start, &records)
            .unwrap();
        journal.current_dir().to_path_buf()
    }
}
