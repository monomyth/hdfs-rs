//! Recovery of one unclosed edit segment, as Hadoop 3.5.0 does in
//! `QuorumJournalManager.recoverUnclosedSegment` and `Journal.prepareRecovery`
//! / `acceptRecovery` / `finalizeLogSegment`.
//!
//! The NameNode chooses the epoch and stores it before calling this. A
//! finalized segment is preferred to an in-progress one. Two in-progress
//! copies are ordered by `max(acceptedEpoch, lastWriterEpoch)`, then by the
//! longer valid txid. The chosen bytes are copied onto journals that end at
//! a different txid, and a quorum then finalizes that range. Empty in-progress
//! files are renamed aside to `*.empty`, which is Hadoop's `moveAsideEmptyFile`.
//! Paxos data is `PersistedRecoveryPaxosData` in `current/paxos/<startTxId>`,
//! length-delimited, so a Java JournalNode can read a decision this process
//! stored and did not yet purge.

use std::cmp::Ordering;
use std::io::{Read, Seek, SeekFrom, Write};

use hdfs_proto::HdfsError;

use crate::dirfd::JournalDir;
use crate::segment;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SegmentState {
    pub start: u64,
    pub end: u64,
    pub in_progress: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Prepared {
    pub segment: Option<SegmentState>,
    /// `0` when this journal has not accepted a recovery for the segment.
    /// Hadoop's proto getter returns `0` for an unset `acceptedInEpoch`.
    pub accepted_epoch: u64,
    pub last_writer_epoch: u64,
    /// `0` is Java's invalid txid: this journal has not recorded a commit.
    pub committed_txid: u64,
}

pub(crate) fn latest_segment_start(dir: &JournalDir<'_>) -> Result<Option<u64>, HdfsError> {
    let mut latest = None;
    for name in dir.file_names()? {
        let Some(start) = segment_start(&name) else {
            continue;
        };
        latest = Some(latest.map_or(start, |current: u64| current.max(start)));
    }
    Ok(latest)
}

pub(crate) fn last_finalized_txid(dir: &JournalDir<'_>) -> Result<u64, HdfsError> {
    let mut highest = 0u64;
    for name in dir.file_names()? {
        if let Some((_, end)) = segment::parse_finalized_name(&name) {
            highest = highest.max(end);
        }
    }
    Ok(highest)
}

pub(crate) fn prepare(
    dir: &JournalDir<'_>,
    segment_txid: u64,
    last_writer_epoch: u64,
    committed_txid: u64,
) -> Result<Prepared, HdfsError> {
    roll_forward(dir, segment_txid)?;
    let on_disk = segment_info(dir, segment_txid)?;
    let paxos = read_paxos(dir, segment_txid)?;
    let finalized = on_disk.is_some_and(|segment| !segment.in_progress);
    let (segment, accepted_epoch) = if let Some(paxos) = paxos.filter(|_| !finalized) {
        match on_disk {
            Some(segment) if segment.end == paxos.end && segment.start == paxos.start => {
                (Some(paxos.segment()), paxos.accepted_epoch)
            }
            Some(segment) => {
                return Err(HdfsError::Protocol(format!(
                    "paxos for segment {segment_txid} ends at {} but the file ends at {}",
                    paxos.end, segment.end
                )));
            }
            None => {
                return Err(HdfsError::Protocol(format!(
                    "paxos for segment {segment_txid} has no edit file to roll forward"
                )));
            }
        }
    } else {
        (on_disk, 0)
    };
    Ok(Prepared {
        segment,
        accepted_epoch,
        last_writer_epoch,
        committed_txid,
    })
}

/// Bounded copy. A segment is never loaded into one buffer.
pub(crate) const COPY_CHUNK: usize = 64 * 1024;

pub(crate) fn accept(
    dir: &JournalDir<'_>,
    epoch: u64,
    segment: SegmentState,
    source_dir: &JournalDir<'_>,
    committed_txid: u64,
) -> Result<u64, HdfsError> {
    if segment.end == 0 || segment.end < segment.start {
        return Err(HdfsError::InvalidArgument(format!(
            "recovery segment {}-{} is empty",
            segment.start, segment.end
        )));
    }
    if let Some(existing) = read_paxos(dir, segment.start)? {
        if existing.accepted_epoch > epoch {
            return Err(HdfsError::Protocol(format!(
                "segment {} was already accepted in epoch {}, which is above {epoch}",
                segment.start, existing.accepted_epoch
            )));
        }
    }
    let current = segment_info(dir, segment.start)?;
    if let Some(current) = current {
        if committed_txid > 0
            && covers(current.start, current.end, committed_txid)
            && !covers(segment.start, segment.end, committed_txid)
        {
            return Err(HdfsError::Protocol(format!(
                "recovering segment {}-{} would discard committed txid {committed_txid}",
                segment.start, segment.end
            )));
        }
        if !current.in_progress && current.end != segment.end {
            return Err(HdfsError::Protocol(format!(
                "refusing to replace finalized segment {}-{} with {}-{}",
                current.start, current.end, segment.start, segment.end
            )));
        }
    }
    let source_name = find_segment(source_dir, segment.start)?.ok_or_else(|| {
        HdfsError::NotFound(format!(
            "recovery source has no segment starting at {}",
            segment.start
        ))
    })?;
    if let Some(current_state) = current {
        if committed_txid > 0 && covers(current_state.start, current_state.end, committed_txid) {
            if let Some(local) = find_segment(dir, segment.start)? {
                if !committed_prefix_matches(source_dir, &source_name, dir, &local, committed_txid)?
                {
                    return Err(HdfsError::Protocol(format!(
                        "recovery source for segment {} disagrees through committed txid {committed_txid}",
                        segment.start
                    )));
                }
            }
        }
    }
    let same_end = current.is_some_and(|current| current.end == segment.end);
    let same_bytes = if same_end {
        match find_segment(dir, segment.start)? {
            Some(local) => files_match(source_dir, &source_name, dir, &local)?,
            None => false,
        }
    } else {
        false
    };
    if !same_bytes {
        let tmp = format!("{}.epoch={epoch}", segment::in_progress_name(segment.start));
        stream_valid(source_dir, &source_name, dir, &tmp)?;
        let scan = scan_name(dir, &tmp)?;
        if scan.first_txid != Some(segment.start) || scan.last_txid != Some(segment.end) {
            let _ = dir.unlink(&tmp);
            return Err(HdfsError::Protocol(format!(
                "recovery bytes for segment {} do not end at {}",
                segment.start, segment.end
            )));
        }
        write_paxos(dir, segment, epoch)?;
        let dest = segment::in_progress_name(segment.start);
        dir.rename(&tmp, &dest)?;
        dir.sync()?;
    } else {
        write_paxos(dir, segment, epoch)?;
    }
    Ok(segment.end)
}

pub(crate) fn finalize(
    dir: &JournalDir<'_>,
    start_txid: u64,
    end_txid: u64,
) -> Result<(), HdfsError> {
    if finalized_file(dir, start_txid, end_txid)? {
        purge_paxos(dir, start_txid)?;
        return Ok(());
    }
    let path = segment::in_progress_name(start_txid);
    if !dir.is_file(&path) {
        return Err(HdfsError::Protocol(format!(
            "no log file to finalize at transaction {start_txid}"
        )));
    }
    let scan = scan_name(dir, &path)?;
    if scan.first_txid != Some(start_txid) || scan.last_txid != Some(end_txid) {
        return Err(HdfsError::Protocol(format!(
            "segment {start_txid} on disk ends at {:?}, not {end_txid}",
            scan.last_txid
        )));
    }
    let dest = segment::finalized_name(start_txid, end_txid);
    if dir.is_file(&dest) {
        return Err(HdfsError::AlreadyExists(dest));
    }
    dir.rename(&path, &dest)?;
    dir.sync()?;
    purge_paxos(dir, start_txid)?;
    Ok(())
}

fn segment_info(
    dir: &JournalDir<'_>,
    segment_txid: u64,
) -> Result<Option<SegmentState>, HdfsError> {
    let Some(name) = find_segment(dir, segment_txid)? else {
        return Ok(None);
    };
    let in_progress = segment::parse_in_progress_name(&name).is_some();
    if let Some((start, named_end)) = segment::parse_finalized_name(&name) {
        let scan = scan_name(dir, &name)?;
        if scan.first_txid != Some(start) || scan.last_txid != Some(named_end) {
            return Err(HdfsError::Protocol(format!(
                "{name} is finalized as {start}-{named_end} but the readable records end at {:?}",
                scan.last_txid
            )));
        }
        return Ok(Some(SegmentState {
            start,
            end: named_end,
            in_progress: false,
        }));
    }
    let scan = scan_name(dir, &name)?;
    let Some(end) = scan.last_txid else {
        if in_progress {
            move_aside_empty(dir, &name)?;
            return Ok(None);
        }
        return Err(HdfsError::Protocol(format!(
            "{name} is finalized and has no transactions"
        )));
    };
    if scan.first_txid != Some(segment_txid) {
        return Err(HdfsError::Protocol(format!(
            "{name} starts at {:?}, not {segment_txid}",
            scan.first_txid
        )));
    }
    Ok(Some(SegmentState {
        start: segment_txid,
        end,
        in_progress,
    }))
}

fn roll_forward(dir: &JournalDir<'_>, segment_txid: u64) -> Result<(), HdfsError> {
    let Some(paxos) = read_paxos(dir, segment_txid)? else {
        return Ok(());
    };
    let tmp = format!(
        "{}.epoch={}",
        segment::in_progress_name(segment_txid),
        paxos.accepted_epoch
    );
    if !dir.is_file(&tmp) {
        return Ok(());
    }
    let dest = segment::in_progress_name(segment_txid);
    dir.rename(&tmp, &dest)?;
    dir.sync()?;
    Ok(())
}

fn find_segment(dir: &JournalDir<'_>, start_txid: u64) -> Result<Option<String>, HdfsError> {
    let in_progress = segment::in_progress_name(start_txid);
    if dir.is_file(&in_progress) {
        return Ok(Some(in_progress));
    }
    for name in dir.file_names()? {
        if segment::parse_finalized_name(&name).is_some_and(|(start, _)| start == start_txid) {
            return Ok(Some(name));
        }
    }
    Ok(None)
}

fn finalized_file(dir: &JournalDir<'_>, start_txid: u64, end_txid: u64) -> Result<bool, HdfsError> {
    let name = segment::finalized_name(start_txid, end_txid);
    if !dir.is_file(&name) {
        return Ok(false);
    }
    let scan = scan_name(dir, &name)?;
    if scan.first_txid == Some(start_txid) && scan.last_txid == Some(end_txid) {
        Ok(true)
    } else {
        Err(HdfsError::Protocol(format!(
            "{name} does not contain transactions {start_txid}-{end_txid}"
        )))
    }
}

fn segment_start(name: &str) -> Option<u64> {
    segment::parse_finalized_name(name)
        .map(|(start, _)| start)
        .or_else(|| segment::parse_in_progress_name(name))
}

fn move_aside_empty(dir: &JournalDir<'_>, name: &str) -> Result<(), HdfsError> {
    let mut dest = format!("{name}.empty");
    let mut n = 1u32;
    while dir.exists(&dest) {
        dest = format!("{name}.empty.{n}");
        n += 1;
        if n > 1000 {
            return Err(HdfsError::AlreadyExists(format!(
                "{name} already has too many empty-segment copies"
            )));
        }
    }
    dir.rename(name, &dest)?;
    dir.sync()
}

fn committed_prefix_matches(
    source: &JournalDir<'_>,
    source_name: &str,
    local: &JournalDir<'_>,
    local_name: &str,
    committed: u64,
) -> Result<bool, HdfsError> {
    let Some(source_len) = prefix_len(source, source_name, committed)? else {
        return Ok(false);
    };
    let Some(local_len) = prefix_len(local, local_name, committed)? else {
        return Ok(false);
    };
    if source_len != local_len {
        return Ok(false);
    }
    same_bytes(source, source_name, local, local_name, source_len)
}

fn prefix_len(dir: &JournalDir<'_>, name: &str, txid: u64) -> Result<Option<u64>, HdfsError> {
    let file = dir.open_ro(name)?;
    let mut reader = segment::SegmentReader::from_file(file, name)?;
    loop {
        let Some(frame) = reader.next_frame(false)? else {
            return Ok(None);
        };
        if frame.txid == txid {
            return Ok(Some(reader.position()?));
        }
        if frame.txid > txid {
            return Ok(None);
        }
    }
}

fn files_match(
    left_dir: &JournalDir<'_>,
    left_name: &str,
    right_dir: &JournalDir<'_>,
    right_name: &str,
) -> Result<bool, HdfsError> {
    let left_scan = scan_name(left_dir, left_name)?;
    let right_scan = scan_name(right_dir, right_name)?;
    if left_scan.valid_len != right_scan.valid_len {
        return Ok(false);
    }
    same_bytes(
        left_dir,
        left_name,
        right_dir,
        right_name,
        left_scan.valid_len,
    )
}

fn same_bytes(
    left_dir: &JournalDir<'_>,
    left_name: &str,
    right_dir: &JournalDir<'_>,
    right_name: &str,
    len: u64,
) -> Result<bool, HdfsError> {
    let mut left_file = left_dir.open_ro(left_name)?;
    let mut right_file = right_dir.open_ro(right_name)?;
    let mut pending = len;
    let mut left_buf = [0u8; 8192];
    let mut right_buf = [0u8; 8192];
    while pending > 0 {
        let n = usize::try_from(pending.min(8192)).unwrap_or(8192);
        left_file
            .read_exact(&mut left_buf[..n])
            .map_err(|err| HdfsError::Protocol(format!("{left_name}: {err}")))?;
        right_file
            .read_exact(&mut right_buf[..n])
            .map_err(|err| HdfsError::Protocol(format!("{right_name}: {err}")))?;
        if left_buf[..n] != right_buf[..n] {
            return Ok(false);
        }
        pending -= u64::try_from(n).unwrap_or(0);
    }
    Ok(true)
}

fn stream_valid(
    source: &JournalDir<'_>,
    source_name: &str,
    dest: &JournalDir<'_>,
    dest_name: &str,
) -> Result<(), HdfsError> {
    let mut input = source.open_ro(source_name)?;
    let scan = segment::scan_file(&mut input, true)?;
    input
        .seek(SeekFrom::Start(0))
        .map_err(|err| HdfsError::Protocol(format!("{source_name}: {err}")))?;
    let mut output = dest.write_new(dest_name)?;
    let mut pending = scan.valid_len;
    let mut buf = vec![0u8; COPY_CHUNK];
    while pending > 0 {
        let n = usize::try_from(pending.min(u64::try_from(COPY_CHUNK).unwrap_or(0))).unwrap_or(0);
        if n == 0 {
            return Err(HdfsError::Protocol(format!(
                "{source_name} is too large to copy"
            )));
        }
        input
            .read_exact(&mut buf[..n])
            .map_err(|err| HdfsError::Protocol(format!("{source_name}: {err}")))?;
        output
            .write_all(&buf[..n])
            .map_err(|err| HdfsError::Protocol(format!("{dest_name}: {err}")))?;
        pending -= u64::try_from(n).unwrap_or(0);
    }
    output
        .sync_all()
        .map_err(|err| HdfsError::Protocol(format!("{dest_name}: {err}")))?;
    dest.sync()
}

fn covers(start: u64, end: u64, txid: u64) -> bool {
    txid >= start && txid <= end
}

fn scan_name(dir: &JournalDir<'_>, name: &str) -> Result<segment::SegmentScan, HdfsError> {
    let mut file = dir.open_ro(name)?;
    segment::scan_file(&mut file, true)
}

fn read_paxos(dir: &JournalDir<'_>, segment_txid: u64) -> Result<Option<Paxos>, HdfsError> {
    let name = format!("paxos/{segment_txid}");
    if !dir.is_file(&name) {
        return Ok(None);
    }
    let bytes = dir.read(&name)?;
    let paxos = decode_delimited(&bytes)?;
    if paxos.start != segment_txid {
        return Err(HdfsError::Protocol(format!(
            "{name} records segment {}, not {segment_txid}",
            paxos.start
        )));
    }
    Ok(Some(paxos))
}

fn write_paxos(dir: &JournalDir<'_>, segment: SegmentState, epoch: u64) -> Result<(), HdfsError> {
    dir.mkdir("paxos")?;
    let name = format!("paxos/{}", segment.start);
    let bytes = encode_paxos(&Paxos {
        start: segment.start,
        end: segment.end,
        in_progress: segment.in_progress,
        accepted_epoch: epoch,
    });
    dir.write_atomic(&name, &bytes)?;
    let paxos = dir.open_dir("paxos")?;
    paxos
        .sync_all()
        .map_err(|err| HdfsError::Protocol(format!("paxos directory sync: {err}")))
}

fn purge_paxos(dir: &JournalDir<'_>, segment_txid: u64) -> Result<(), HdfsError> {
    let name = format!("paxos/{segment_txid}");
    if dir.is_file(&name) {
        dir.unlink(&name)?;
        let paxos = dir.open_dir("paxos")?;
        paxos
            .sync_all()
            .map_err(|err| HdfsError::Protocol(format!("paxos directory sync: {err}")))?;
    }
    Ok(())
}

/// The segment `choose_recovery` told the writer to synchronize.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChosenSegment {
    pub start: u64,
    pub end: u64,
    pub in_progress: bool,
}

/// One `prepareRecovery` answer, in the shape `QuorumJournalManager` compares.
///
/// `start` and `end` are both set when the logger had a segment. A missing
/// segment is `None` for both. `committed_txid` is `0` when the logger has
/// not stored one (`INVALID_TXID` is not a commit).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveryOffer {
    pub start: Option<u64>,
    pub end: Option<u64>,
    pub in_progress: bool,
    pub accepted_epoch: u64,
    pub last_writer_epoch: u64,
    pub committed_txid: u64,
}

/// Pick the segment `QuorumJournalManager.recoverUnclosedSegment` would sync.
///
/// A finalized copy beats an in-progress copy. Two in-progress copies are
/// ordered by `max(acceptedEpoch, lastWriterEpoch)`, then by the longer tail.
/// `Ok(None)` means no responder had a segment. A committed txid past the
/// chosen end is an error, as in `recoverUnclosedSegment`.
pub fn choose_recovery(
    offers: &[RecoveryOffer],
) -> Result<Option<(usize, ChosenSegment)>, HdfsError> {
    let prepared = offers
        .iter()
        .map(|offer| Prepared {
            segment: match (offer.start, offer.end) {
                (Some(start), Some(end)) => Some(SegmentState {
                    start,
                    end,
                    in_progress: offer.in_progress,
                }),
                _ => None,
            },
            accepted_epoch: offer.accepted_epoch,
            last_writer_epoch: offer.last_writer_epoch,
            committed_txid: offer.committed_txid,
        })
        .collect::<Vec<_>>();
    // `Collections.max` with `SegmentRecoveryComparator`: replace the
    // candidate only when the new reply is strictly greater. A tie keeps the
    // earlier logger. The index is that winning logger, which is who
    // `recoverUnclosedSegment` downloads from.
    let mut winner: Option<usize> = None;
    for (index, response) in prepared.iter().enumerate() {
        winner = Some(match winner {
            None => index,
            Some(current) => match compare_prepared(response, &prepared[current])? {
                Ordering::Greater => index,
                Ordering::Less | Ordering::Equal => current,
            },
        });
    }
    let Some(index) = winner else {
        return Ok(None);
    };
    let Some(segment) = prepared[index].segment else {
        return Ok(None);
    };
    committed_fits(&prepared, segment.end)?;
    Ok(Some((
        index,
        ChosenSegment {
            start: segment.start,
            end: segment.end,
            in_progress: segment.in_progress,
        },
    )))
}

/// `Ok(None)` means no responder had a non-empty segment. Hadoop allows that
/// when the only copy disappeared between `newEpoch` and `prepareRecovery`.
pub(crate) fn choose(responses: &[Prepared]) -> Result<Option<SegmentState>, HdfsError> {
    let mut best: Option<&Prepared> = None;
    for response in responses {
        best = Some(match best {
            None => response,
            Some(current) => match compare_prepared(response, current)? {
                Ordering::Greater => response,
                Ordering::Less | Ordering::Equal => current,
            },
        });
    }
    Ok(best.and_then(|response| response.segment))
}

pub(crate) fn committed_fits(responses: &[Prepared], end_txid: u64) -> Result<(), HdfsError> {
    for response in responses {
        if response.committed_txid > end_txid {
            return Err(HdfsError::Protocol(format!(
                "refusing to recover through txid {end_txid}; a journal has committed {}",
                response.committed_txid
            )));
        }
    }
    Ok(())
}

pub(crate) fn compare_prepared(left: &Prepared, right: &Prepared) -> Result<Ordering, HdfsError> {
    match (left.segment, right.segment) {
        (None, None) => Ok(Ordering::Equal),
        (None, Some(_)) => Ok(Ordering::Less),
        (Some(_), None) => Ok(Ordering::Greater),
        (Some(left_segment), Some(right_segment)) => {
            if left_segment.start != right_segment.start {
                return Err(HdfsError::Protocol(format!(
                    "recovery responses start at {} and {}",
                    left_segment.start, right_segment.start
                )));
            }
            if left_segment.in_progress != right_segment.in_progress {
                return Ok(right_segment.in_progress.cmp(&left_segment.in_progress));
            }
            if !left_segment.in_progress {
                if left_segment.end != right_segment.end {
                    return Err(HdfsError::Protocol(format!(
                        "finalized segments end at {} and {}",
                        left_segment.end, right_segment.end
                    )));
                }
                return Ok(Ordering::Equal);
            }
            let left_epoch = left.accepted_epoch.max(left.last_writer_epoch);
            let right_epoch = right.accepted_epoch.max(right.last_writer_epoch);
            Ok(left_epoch
                .cmp(&right_epoch)
                .then(left_segment.end.cmp(&right_segment.end)))
        }
    }
}

struct Paxos {
    start: u64,
    end: u64,
    in_progress: bool,
    accepted_epoch: u64,
}

impl Paxos {
    fn segment(&self) -> SegmentState {
        SegmentState {
            start: self.start,
            end: self.end,
            in_progress: self.in_progress,
        }
    }
}

fn encode_paxos(paxos: &Paxos) -> Vec<u8> {
    let mut segment = Vec::new();
    push_varint_field(&mut segment, 1, paxos.start);
    push_varint_field(&mut segment, 2, paxos.end);
    push_varint_field(&mut segment, 3, u64::from(paxos.in_progress));
    let mut message = Vec::new();
    push_bytes_field(&mut message, 1, &segment);
    push_varint_field(&mut message, 2, paxos.accepted_epoch);
    let mut out = Vec::new();
    push_varint(&mut out, u64_len(message.len()));
    out.extend_from_slice(&message);
    out
}

fn decode_delimited(bytes: &[u8]) -> Result<Paxos, HdfsError> {
    let (len, offset) = read_varint(bytes)?;
    let len = usize::try_from(len).map_err(|_| proto("paxos message is too large"))?;
    let end = offset
        .checked_add(len)
        .filter(|end| *end <= bytes.len())
        .ok_or_else(|| proto("paxos message is truncated"))?;
    decode_paxos(&bytes[offset..end])
}

fn decode_paxos(mut bytes: &[u8]) -> Result<Paxos, HdfsError> {
    let mut start = None;
    let mut end = None;
    let mut in_progress = None;
    let mut accepted = None;
    while !bytes.is_empty() {
        let (tag, n) = read_varint(bytes)?;
        bytes = &bytes[n..];
        let field = u32::try_from(tag >> 3).unwrap_or(u32::MAX);
        let wire = u32::try_from(tag & 0x7).unwrap_or(u32::MAX);
        if field == 1 && wire == 2 {
            let (len, n) = read_varint(bytes)?;
            let len = usize::try_from(len).map_err(|_| proto("segment state is too large"))?;
            if n.checked_add(len).is_none_or(|end| end > bytes.len()) {
                return Err(proto("segment state is truncated"));
            }
            let (segment_start, segment_end, progress) = decode_segment(&bytes[n..n + len])?;
            start = Some(segment_start);
            end = Some(segment_end);
            in_progress = Some(progress);
            bytes = &bytes[n + len..];
        } else if field == 2 && wire == 0 {
            let (value, n) = read_varint(bytes)?;
            accepted = Some(value);
            bytes = &bytes[n..];
        } else {
            let n = skip_field(wire, bytes)?;
            bytes = &bytes[n..];
        }
    }
    match (start, end, in_progress, accepted) {
        (Some(start), Some(end), Some(in_progress), Some(accepted_epoch)) => Ok(Paxos {
            start,
            end,
            in_progress,
            accepted_epoch,
        }),
        _ => Err(proto("paxos recovery data is missing a field")),
    }
}

fn decode_segment(mut bytes: &[u8]) -> Result<(u64, u64, bool), HdfsError> {
    let mut start = None;
    let mut end = None;
    let mut in_progress = None;
    while !bytes.is_empty() {
        let (tag, n) = read_varint(bytes)?;
        bytes = &bytes[n..];
        let field = u32::try_from(tag >> 3).unwrap_or(u32::MAX);
        let wire = u32::try_from(tag & 0x7).unwrap_or(u32::MAX);
        if wire == 0 && (field == 1 || field == 2 || field == 3) {
            let (value, n) = read_varint(bytes)?;
            bytes = &bytes[n..];
            match field {
                1 => start = Some(value),
                2 => end = Some(value),
                3 => {
                    in_progress = Some(match value {
                        0 => false,
                        1 => true,
                        _ => return Err(proto("segment in-progress flag is not a bool")),
                    });
                }
                _ => {}
            }
        } else {
            let n = skip_field(wire, bytes)?;
            bytes = &bytes[n..];
        }
    }
    match (start, end, in_progress) {
        (Some(start), Some(end), Some(in_progress)) => Ok((start, end, in_progress)),
        _ => Err(proto("segment state is missing a field")),
    }
}

fn skip_field(wire: u32, bytes: &[u8]) -> Result<usize, HdfsError> {
    match wire {
        0 => Ok(read_varint(bytes)?.1),
        1 => {
            if bytes.len() < 8 {
                return Err(proto("paxos field is truncated"));
            }
            Ok(8)
        }
        5 => {
            if bytes.len() < 4 {
                return Err(proto("paxos field is truncated"));
            }
            Ok(4)
        }
        2 => {
            let (len, n) = read_varint(bytes)?;
            let len = usize::try_from(len).map_err(|_| proto("paxos field is too large"))?;
            n.checked_add(len)
                .filter(|end| *end <= bytes.len())
                .ok_or_else(|| proto("paxos field is truncated"))
        }
        _ => Err(proto("paxos field has an unsupported wire type")),
    }
}

fn u64_len(len: usize) -> u64 {
    u64::try_from(len).expect("length fits in a u64")
}

fn push_varint_field(out: &mut Vec<u8>, field: u32, value: u64) {
    push_varint(out, u64::from(field << 3));
    push_varint(out, value);
}

fn push_bytes_field(out: &mut Vec<u8>, field: u32, bytes: &[u8]) {
    push_varint(out, u64::from((field << 3) | 2));
    push_varint(out, u64_len(bytes.len()));
    out.extend_from_slice(bytes);
}

fn push_varint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let mut byte = u8::try_from(value & 0x7f).expect("varint byte");
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

fn read_varint(bytes: &[u8]) -> Result<(u64, usize), HdfsError> {
    let mut value = 0u64;
    for (index, byte) in bytes.iter().enumerate().take(10) {
        let bits = u64::from(byte & 0x7f);
        let shift = u32::try_from(index * 7).unwrap_or(70);
        if shift >= 64 || (shift == 63 && bits > 1) {
            return Err(proto("paxos varint overflows"));
        }
        value |= bits << shift;
        if byte & 0x80 == 0 {
            return Ok((value, index + 1));
        }
    }
    Err(proto("paxos varint is truncated"))
}

fn proto(message: &str) -> HdfsError {
    HdfsError::Protocol(message.to_string())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    fn prepared(segment: Option<SegmentState>, accepted: u64, writer: u64) -> Prepared {
        Prepared {
            segment,
            accepted_epoch: accepted,
            last_writer_epoch: writer,
            committed_txid: 0,
        }
    }

    fn segment(end: u64, in_progress: bool) -> SegmentState {
        SegmentState {
            start: 1,
            end,
            in_progress,
        }
    }

    #[test]
    fn finalized_beats_in_progress_and_a_higher_epoch_beats_a_longer_log() {
        let finalized = prepared(Some(segment(1, false)), 0, 1);
        let longer = prepared(Some(segment(4, true)), 0, 1);
        assert_eq!(
            compare_prepared(&finalized, &longer).unwrap(),
            Ordering::Greater
        );
        let short_high = prepared(Some(segment(2, true)), 9, 1);
        let long_low = prepared(Some(segment(8, true)), 0, 4);
        assert_eq!(
            compare_prepared(&short_high, &long_low).unwrap(),
            Ordering::Greater
        );
        let same_epoch_longer = prepared(Some(segment(5, true)), 0, 3);
        let same_epoch_shorter = prepared(Some(segment(2, true)), 0, 3);
        assert_eq!(
            compare_prepared(&same_epoch_longer, &same_epoch_shorter).unwrap(),
            Ordering::Greater
        );
        assert_eq!(
            choose(&[longer, finalized]).unwrap(),
            Some(segment(1, false))
        );
    }

    #[test]
    fn mismatched_finalized_lengths_are_an_error() {
        let one = prepared(Some(segment(2, false)), 0, 1);
        let other = prepared(Some(segment(3, false)), 0, 1);
        assert!(compare_prepared(&one, &other).is_err());
    }

    #[test]
    fn paxos_bytes_match_hadoop_delimited_protobuf() {
        let paxos = Paxos {
            start: 1,
            end: 1,
            in_progress: false,
            accepted_epoch: 1,
        };
        let bytes = encode_paxos(&paxos);
        assert_eq!(
            bytes,
            [
                0x0a, // delimited length 10
                0x0a, 0x06, 0x08, 0x01, 0x10, 0x01, 0x18, 0x00, // segmentState
                0x10, 0x01, // acceptedInEpoch
            ]
        );
        let mut with_debug = bytes.clone();
        with_debug.extend_from_slice(b"\nsegment_state {\n}\n");
        let decoded = decode_delimited(&with_debug).unwrap();
        assert_eq!(decoded.start, 1);
        assert_eq!(decoded.end, 1);
        assert!(!decoded.in_progress);
        assert_eq!(decoded.accepted_epoch, 1);
    }

    #[test]
    fn recovery_streams_a_segment_larger_than_the_copy_buffer() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-recover-stream-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(-67i32).to_be_bytes());
        bytes.extend_from_slice(&0i32.to_be_bytes());
        let count = (COPY_CHUNK / 17) + 8;
        for txid in 1..=count as u64 {
            bytes.extend(crate::segment::encode_marker(
                crate::segment::SegmentMarker::Start,
                txid,
            ));
        }
        assert!(bytes.len() > COPY_CHUNK);
        fs::write(dir.join("source"), &bytes).unwrap();
        let held = std::fs::File::open(&dir).unwrap();
        let view = crate::dirfd::borrow_dir(&held, "current");
        stream_valid(&view, "source", &view, "dest").unwrap();
        assert!(same_bytes(&view, "source", &view, "dest", bytes.len() as u64).unwrap());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn an_existing_empty_suffix_does_not_block_the_next_recovery() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-recover-empty-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let mut header = Vec::new();
        header.extend_from_slice(&(-67i32).to_be_bytes());
        header.extend_from_slice(&0i32.to_be_bytes());
        let in_progress = dir.join(crate::segment::in_progress_name(101));
        fs::write(&in_progress, &header).unwrap();
        let empty = dir.join(format!("{}.empty", crate::segment::in_progress_name(101)));
        fs::write(&empty, b"previous").unwrap();
        let held = std::fs::File::open(&dir).unwrap();
        let view = crate::dirfd::borrow_dir(&held, "current");
        let prepared = prepare(&view, 101, 1, 0).unwrap();
        assert!(prepared.segment.is_none());
        assert!(!in_progress.exists());
        assert!(empty.is_file());
        let _ = fs::remove_dir_all(&dir);
    }
}
