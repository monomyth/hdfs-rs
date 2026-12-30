//! Takeover of the edit log.
//!
//! Hadoop 3.5.0's active NameNode runs `FSEditLog.recoverUnclosedStreams`,
//! which asks the quorum journal to fence the previous writer and finalize
//! its newest unclosed segment, then `openForWrite`, which starts the next
//! segment and syncs `OP_START_LOG_SEGMENT`. This module does those two
//! steps. It does not install a process, restart one, or fail a cluster over.
//!
//! The failover controller is re-read before recovery starts, inside
//! [`claim_epoch`] immediately before the new epoch is stored, before a
//! recovery copy, and again immediately before the `OP_START_LOG_SEGMENT`
//! sync that returns the writer. A no before the epoch leaves the promised
//! epoch and the edit files as they were. A no before the sync does not
//! append that marker and does not return a writer.

use std::cell::RefCell;
use std::fs;
use std::path::{Path, PathBuf};
use std::process;
#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use crate::editcommit::{EditBuf, GroupCommit};

use hdfs_journalnode::{encode_marker, Epoch, JournalFormat, Quorum, SegmentMarker};
use hdfs_proto::HdfsError;

thread_local! {
    static FENCED_LOCAL: RefCell<Option<Arc<AtomicBool>>> = const { RefCell::new(None) };
}

/// Test-only stall injected into journal `drain` / `finalize_open`.
#[cfg(test)]
pub static JOURNAL_IO_DELAY_MS: AtomicU64 = AtomicU64::new(0);

/// Sleep when a test asked journal I/O to stall. Production builds compile
/// this to a no-op so drain and finalize stay on the fast path.
pub fn delay_journal_io_for_test() {
    #[cfg(test)]
    {
        let delay = JOURNAL_IO_DELAY_MS.load(Ordering::SeqCst);
        if delay > 0 {
            std::thread::sleep(std::time::Duration::from_millis(delay));
        }
    }
}

/// Re-reads whether this NameNode still holds the failover lock.
///
/// The check is a callback because a boolean captured before recovery can be
/// stale by the time the epoch is stored, and again while a segment is copied.
pub trait FailoverController: Send + Sync {
    fn confirm_lock(&self) -> Result<(), HdfsError>;

    /// Drop the lock. The next `confirm_lock` can then fail.
    fn release_lock(&self) {}
}

/// Epoch this takeover promised, and the first txid of the segment it opened.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Recovery {
    pub epoch: u64,
    pub next_txid: u64,
}

/// The writer created by [`transition_to_active`].
///
/// `OP_START_LOG_SEGMENT` is already synced. [`ActiveWriter::log`] syncs the
/// next segment marker. The journal accepts those markers; other opcodes are
/// a later phase.
pub struct ActiveWriter<C: FailoverController> {
    shared: Arc<LocalShared<C>>,
}

impl<C: FailoverController> Clone for ActiveWriter<C> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

struct LocalShared<C: FailoverController> {
    confirm: C,
    open: AtomicBool,
    quorum: Mutex<Option<Quorum>>,
    inner: Mutex<LocalInner>,
    commit: GroupCommit,
}

struct LocalInner {
    epoch: Epoch,
    segment_txid: u64,
    next_txid: u64,
    current: EditBuf,
    ready: EditBuf,
}

impl<C: FailoverController> ActiveWriter<C> {
    fn from_open(
        quorum: Quorum,
        epoch: Epoch,
        segment_txid: u64,
        next_txid: u64,
        confirm: C,
    ) -> Self {
        Self {
            shared: Arc::new(LocalShared {
                confirm,
                open: AtomicBool::new(true),
                quorum: Mutex::new(Some(quorum)),
                inner: Mutex::new(LocalInner {
                    epoch,
                    segment_txid,
                    next_txid,
                    current: EditBuf::default(),
                    ready: EditBuf::default(),
                }),
                commit: GroupCommit::new(segment_txid),
            }),
        }
    }

    fn inner(&self) -> std::sync::MutexGuard<'_, LocalInner> {
        self.shared
            .inner
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }

    fn quorum(&self) -> std::sync::MutexGuard<'_, Option<Quorum>> {
        self.shared
            .quorum
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }

    fn fence_writer(&self, err: HdfsError) -> HdfsError {
        self.shared.open.store(false, Ordering::SeqCst);
        self.quorum().take();
        self.shared.commit.abort(err.to_string());
        err
    }

    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.inner().epoch.get()
    }

    #[must_use]
    pub fn segment_txid(&self) -> u64 {
        self.inner().segment_txid
    }

    #[must_use]
    pub fn next_txid(&self) -> u64 {
        self.inner().next_txid
    }

    /// Assign the next txid and append one encoded edit. Does not sync.
    pub fn append_encoded(&self, encoded: &[u8]) -> Result<u64, HdfsError> {
        if let Err(err) = self.shared.confirm.confirm_lock() {
            return Err(self.fence_writer(err));
        }
        if !self.shared.open.load(Ordering::SeqCst) {
            return Err(HdfsError::Protocol("failover lock is not held".into()));
        }
        let mut inner = self.inner();
        let txid = inner.next_txid;
        inner.current.append(txid, encoded)?;
        inner.next_txid = txid
            .checked_add(1)
            .ok_or_else(|| HdfsError::InvalidArgument(format!("txid {txid} has no successor")))?;
        Ok(txid)
    }

    /// Assign consecutive txids and append every namesystem edit from one RPC.
    pub fn append_edits(&self, edits: &[crate::process::PendingEdit]) -> Result<u64, HdfsError> {
        if edits.is_empty() {
            return Ok(self.inner().next_txid.saturating_sub(1));
        }
        let mut last = 0;
        for edit in edits {
            let txid = self.inner().next_txid;
            let encoded = hdfs_journalnode::encode_edit(edit.code, txid, &edit.body)?;
            last = self.append_encoded(&encoded)?;
        }
        Ok(last)
    }

    /// Wait until `txid` is durable, flushing a batch when this thread is the
    /// syncer. Does not need the namesystem lock.
    pub fn log_sync(&self, txid: u64) -> Result<(), HdfsError> {
        self.shared.commit.log_sync(txid, || self.flush_ready())
    }

    /// Sync every edit appended so far.
    pub fn drain(&self) -> Result<(), HdfsError> {
        delay_journal_io_for_test();
        let txid = self.inner().next_txid.saturating_sub(1);
        if txid == 0 {
            return Ok(());
        }
        self.log_sync(txid)
    }

    fn flush_ready(&self) -> Result<u64, HdfsError> {
        let (epoch, segment, batch) = {
            let mut inner = self.inner();
            if inner.ready.is_empty() {
                let inner = &mut *inner;
                std::mem::swap(&mut inner.current, &mut inner.ready);
            }
            (inner.epoch, inner.segment_txid, inner.ready.take())
        };
        if batch.is_empty() {
            return Ok(self.shared.commit.synced_txid());
        }
        let quorum = self.quorum();
        let Some(quorum) = quorum.as_ref() else {
            return Err(HdfsError::Protocol("failover lock is not held".into()));
        };
        if let Err(err) = quorum.journal(epoch, segment, batch.first_txid, &batch.records) {
            abort_quorum_write(err);
        }
        Ok(batch.last_txid)
    }

    /// Sync one segment-marker edit at the next transaction id.
    ///
    /// A lost failover lock fences the writer and drops the journal handles
    /// before any edit is appended.
    pub fn log(&mut self, marker: SegmentMarker) -> Result<u64, HdfsError> {
        self.drain()?;
        let txid = self.next_txid();
        let records = encode_marker(marker, txid);
        let assigned = self.append_encoded(&records)?;
        self.log_sync(assigned)?;
        Ok(assigned)
    }

    /// Sync one namesystem edit. `body` is the bytes after the txid.
    pub fn log_edit(&mut self, code: u8, body: &[u8]) -> Result<u64, HdfsError> {
        let txid = self.next_txid();
        let records = hdfs_journalnode::encode_edit(code, txid, body)?;
        let assigned = self.append_encoded(&records)?;
        self.log_sync(assigned)?;
        Ok(assigned)
    }

    /// Finalize the open segment and open the next one. Returns the new
    /// segment's first txid, which is what `rollEditLog` reports.
    pub fn roll_segment(&mut self) -> Result<u64, HdfsError> {
        let end = self.log(SegmentMarker::End)?;
        let epoch = self.inner().epoch;
        let segment = self.inner().segment_txid;
        {
            let quorum = self.quorum();
            let Some(quorum) = quorum.as_ref() else {
                return Err(HdfsError::Protocol("failover lock is not held".into()));
            };
            if let Err(err) = quorum.finalize_segment(epoch, segment, end) {
                abort_quorum_write(err);
            }
        }
        let start = self.next_txid();
        {
            let quorum = self.quorum();
            let Some(quorum) = quorum.as_ref() else {
                return Err(HdfsError::Protocol("failover lock is not held".into()));
            };
            if let Err(err) = quorum.start_segment(epoch, start) {
                abort_quorum_write(err);
            }
        }
        self.inner().segment_txid = start;
        self.log(SegmentMarker::Start)?;
        Ok(start)
    }

    /// Start the segment after a finalized one, after saving the namespace.
    pub(crate) fn start_next_segment(&mut self) -> Result<u64, HdfsError> {
        let start = self.next_txid();
        let epoch = self.inner().epoch;
        {
            let quorum = self.quorum();
            let Some(quorum) = quorum.as_ref() else {
                return Err(HdfsError::Protocol("failover lock is not held".into()));
            };
            if let Err(err) = quorum.start_segment(epoch, start) {
                abort_quorum_write(err);
            }
        }
        self.inner().segment_txid = start;
        self.log(SegmentMarker::Start)?;
        Ok(start)
    }

    /// Finalize the open segment without opening the next one.
    pub fn finalize_open(&mut self) -> Result<u64, HdfsError> {
        delay_journal_io_for_test();
        let end = self.log(SegmentMarker::End)?;
        let epoch = self.inner().epoch;
        let segment = self.inner().segment_txid;
        let quorum = self.quorum();
        let Some(quorum) = quorum.as_ref() else {
            return Err(HdfsError::Protocol("failover lock is not held".into()));
        };
        if let Err(err) = quorum.finalize_segment(epoch, segment, end) {
            abort_quorum_write(err);
        }
        Ok(end)
    }
}

/// A fenced journal whose unclosed segment is recovered and whose new
/// segment is not open yet. Dropping it leaves no `OP_START_LOG_SEGMENT`.
pub struct PreparedLocal<C: FailoverController> {
    quorum: Quorum,
    epoch: Epoch,
    next_txid: u64,
    confirm: C,
}

impl<C: FailoverController> PreparedLocal<C> {
    /// First txid of the segment that [`Self::open`] will start.
    #[must_use]
    pub fn next_txid(&self) -> u64 {
        self.next_txid
    }
}

impl<C: FailoverController + Clone> PreparedLocal<C> {
    /// `FSEditLog.openForWrite` at `next_txid`, then `OP_START_LOG_SEGMENT`.
    pub fn open(self) -> Result<ActiveWriter<C>, HdfsError> {
        self.confirm.confirm_lock()?;
        if let Err(err) = self.quorum.start_segment(self.epoch, self.next_txid) {
            abort_quorum_write(err);
        }
        self.confirm.confirm_lock()?;
        let records = encode_marker(SegmentMarker::Start, self.next_txid);
        if let Err(err) = self
            .quorum
            .journal(self.epoch, self.next_txid, self.next_txid, &records)
        {
            abort_quorum_write(err);
        }
        let following = self.next_txid.checked_add(1).ok_or_else(|| {
            HdfsError::InvalidArgument(format!("txid {} has no successor", self.next_txid))
        })?;
        tracing::info!(
            epoch = self.epoch.get(),
            segment = self.next_txid,
            "namenode is the edit log writer"
        );
        Ok(ActiveWriter::from_open(
            self.quorum,
            self.epoch,
            self.next_txid,
            following,
            self.confirm,
        ))
    }
}

/// Fence and recover unclosed segments. Does not open the next segment.
pub fn prepare_transition<C: FailoverController + Clone>(
    journals: &[PathBuf],
    journal_id: &str,
    format: &JournalFormat,
    last_applied: u64,
    controller: &C,
) -> Result<PreparedLocal<C>, HdfsError> {
    prepare_transition_tracking_fence(
        journals,
        journal_id,
        format,
        last_applied,
        controller,
        &Arc::new(AtomicBool::new(false)),
    )
}

/// [`prepare_transition`], setting `fenced` once the local journals accept the new epoch.
pub fn prepare_transition_tracking_fence<C: FailoverController + Clone>(
    journals: &[PathBuf],
    journal_id: &str,
    format: &JournalFormat,
    last_applied: u64,
    controller: &C,
    fenced: &Arc<AtomicBool>,
) -> Result<PreparedLocal<C>, HdfsError> {
    controller.confirm_lock()?;
    let quorum = Quorum::open_for_namenode(journals, journal_id, format)?;
    FENCED_LOCAL.with(|slot| *slot.borrow_mut() = Some(Arc::clone(fenced)));
    let recovery = recover_unclosed_streams(&quorum, journal_id, last_applied, controller);
    FENCED_LOCAL.with(|slot| *slot.borrow_mut() = None);
    let recovery = recovery?;
    controller.confirm_lock()?;
    Ok(PreparedLocal {
        quorum,
        epoch: Epoch::new(recovery.epoch),
        next_txid: recovery.next_txid,
        confirm: controller.clone(),
    })
}

/// Become the edit-log writer for `journals`.
///
/// Refuses when `controller` reports that the failover lock is gone. A
/// refusal does not promise an epoch and does not write an edit.
pub fn transition_to_active<C: FailoverController + Clone>(
    journals: &[PathBuf],
    journal_id: &str,
    format: &JournalFormat,
    last_applied: u64,
    controller: &C,
) -> Result<ActiveWriter<C>, HdfsError> {
    prepare_transition(journals, journal_id, format, last_applied, controller)?.open()
}

/// Fence the previous writer and finalize its newest unclosed segment.
///
/// The epoch is `max(last-promised-epoch) + 1` across a quorum. The lock is
/// confirmed again inside [`claim_epoch`], immediately before that epoch is
/// stored. Recovery then follows Hadoop 3.5.0: prepare the newest segment,
/// keep a finalized copy ahead of an in-progress one and otherwise the copy
/// with the higher writer epoch and the longer valid tail, sync that tail,
/// and finalize it on a quorum. An empty in-progress file is moved aside and
/// is not finalized.
pub fn recover_unclosed_streams(
    quorum: &Quorum,
    namespace: &str,
    last_applied: u64,
    controller: &impl FailoverController,
) -> Result<Recovery, HdfsError> {
    let max_promised = quorum.max_promised_epoch()?;
    let epoch = max_promised.checked_add(1).ok_or_else(|| {
        HdfsError::InvalidArgument(format!("promised epoch {max_promised} has no successor"))
    })?;
    claim_epoch(quorum, namespace, epoch, controller)?;
    FENCED_LOCAL.with(|flag| {
        if let Some(flag) = flag.borrow().as_ref() {
            flag.store(true, Ordering::SeqCst);
        }
    });
    let recovered =
        quorum.recover_latest_segment(Epoch::new(epoch), &|| controller.confirm_lock())?;
    let committed = quorum.max_committed_txid()?;
    let finalized = quorum.last_written_txid()?;
    let floor = last_applied.max(committed).max(finalized);
    let written = match recovered {
        Some(end) => {
            if finalized > end.max(floor) {
                return Err(HdfsError::Protocol(format!(
                    "a journal has finalized txid {finalized} past recovered segment {end}"
                )));
            }
            end.max(floor)
        }
        None => floor,
    };
    if written < last_applied || written < committed {
        return Err(HdfsError::Protocol(format!(
            "recovered txid {written} is behind applied {last_applied} committed {committed}"
        )));
    }
    let next_txid = written
        .checked_add(1)
        .ok_or_else(|| HdfsError::InvalidArgument(format!("txid {written} has no successor")))?;
    if next_txid <= last_applied || (committed > 0 && next_txid <= committed) {
        return Err(HdfsError::Protocol(format!(
            "refusing to open txid {next_txid} at or behind the checkpoint"
        )));
    }
    Ok(Recovery { epoch, next_txid })
}

/// Highest `fsimage_<txid>` in `name_dir/current`, or 0 when the directory
/// has no image yet.
#[must_use]
pub fn applied_txid(name_dir: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(name_dir.join("current")) else {
        return 0;
    };
    let mut best = 0u64;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(rest) = name.strip_prefix("fsimage_") else {
            continue;
        };
        if rest.len() == 19 && rest.bytes().all(|byte| byte.is_ascii_digit()) {
            if let Ok(txid) = rest.parse::<u64>() {
                best = best.max(txid);
            }
        }
    }
    best
}

/// Highest image txid across every reachable entry in a comma-separated
/// `dfs.namenode.name.dir`. A missing or unreadable directory contributes
/// nothing. An empty list is 0.
#[must_use]
pub fn reachable_applied_txid(name_dirs: &str) -> u64 {
    name_dirs
        .split(',')
        .filter_map(|entry| name_dir_path(entry.trim()))
        .map(|dir| applied_txid(&dir))
        .max()
        .unwrap_or(0)
}

fn name_dir_path(entry: &str) -> Option<PathBuf> {
    if entry.is_empty() {
        return None;
    }
    let path = entry
        .strip_prefix("file://")
        .or_else(|| entry.strip_prefix("file:"))
        .unwrap_or(entry);
    if path.is_empty() {
        None
    } else {
        Some(PathBuf::from(path))
    }
}

/// A failed quorum write is fatal. The NameNode does not retry it and does
/// not keep serving; `QuorumJournalManager` surfaces the same failure and the
/// process exits.
pub fn abort_quorum_write(err: HdfsError) -> ! {
    eprintln!("hdfs-namenode: quorum write failed: {err}");
    process::exit(1);
}

/// Store `epoch` only while the failover controller still holds the lock.
///
/// `confirm_lock` and `new_epoch` run here, in that order. The check is not
/// repeated after `new_epoch` returns: the promise is already on disk then.
fn claim_epoch(
    quorum: &Quorum,
    namespace: &str,
    epoch: u64,
    controller: &impl FailoverController,
) -> Result<(), HdfsError> {
    if epoch == 0 || epoch > i64::MAX as u64 {
        return Err(HdfsError::InvalidArgument(format!(
            "epoch {epoch} is outside Java's positive long range"
        )));
    }
    controller.confirm_lock()?;
    quorum.new_epoch_settled(Epoch::new(epoch), namespace)
}

#[cfg(test)]
mod tests {
    use std::fs::{self, OpenOptions};
    use std::io::Write;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use hdfs_journalnode::{encode_marker, Epoch, JournalFormat, Quorum, SegmentMarker};

    use super::*;

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "hdfs-nn-takeover-{name}-{}-{n}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[derive(Clone)]
    struct Held;

    impl FailoverController for Held {
        fn confirm_lock(&self) -> Result<(), HdfsError> {
            Ok(())
        }
    }

    /// First answer is the check before recovery. The next answer is the
    /// epoch claim and is a refusal.
    #[derive(Clone)]
    struct LoseBeforeEpoch {
        calls: Arc<AtomicUsize>,
    }

    impl FailoverController for LoseBeforeEpoch {
        fn confirm_lock(&self) -> Result<(), HdfsError> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                Ok(())
            } else {
                Err(HdfsError::Protocol("failover lock is not held".into()))
            }
        }
    }

    fn format() -> JournalFormat {
        JournalFormat::hadoop_3_5(7, "CID-test")
    }

    /// Epoch 1, in-progress segment at txid 1, `OP_START_LOG_SEGMENT` stored.
    ///
    /// A majority acknowledgement can return before the slow journal finishes,
    /// so after the locks drain every directory is given the same segment.
    fn seed_unclosed(scratch: &Scratch) -> Vec<PathBuf> {
        let dirs: Vec<PathBuf> = (0..3)
            .map(|index| scratch.0.join(format!("jn{index}")))
            .collect();
        let start = encode_marker(SegmentMarker::Start, 1);
        {
            let quorum = Quorum::open(&dirs, "ns1", &format()).unwrap();
            quorum.new_epoch_settled(Epoch::new(1), "ns1").unwrap();
            quorum.start_segment(Epoch::new(1), 1).unwrap();
            quorum.journal(Epoch::new(1), 1, 1, &start).unwrap();
        }
        wait_until_quiet(&dirs);
        let mut canonical = None;
        for dir in &dirs {
            if let Ok(bytes) = fs::read(in_progress(dir, 1)) {
                if bytes.ends_with(&start) {
                    canonical = Some(bytes);
                    break;
                }
            }
        }
        let canonical = canonical.unwrap_or_else(|| {
            let mut bytes = Vec::new();
            bytes.extend_from_slice(&(-67i32).to_be_bytes());
            bytes.extend_from_slice(&0i32.to_be_bytes());
            bytes.extend_from_slice(&start);
            bytes
        });
        for dir in &dirs {
            let path = in_progress(dir, 1);
            if fs::read(&path).ok().as_deref() != Some(canonical.as_slice()) {
                fs::write(&path, &canonical).unwrap();
            }
            let committed = current(dir).join("committed-txid");
            if !committed.is_file() {
                fs::write(&committed, 1i64.to_be_bytes()).unwrap();
            }
            fs::write(current(dir).join("last-writer-epoch"), "1\n").unwrap();
        }
        dirs
    }

    fn wait_until_quiet(dirs: &[PathBuf]) {
        let mut last = String::new();
        for _ in 0..50 {
            match Quorum::open(dirs, "ns1", &format()) {
                Ok(quorum) => {
                    drop(quorum);
                    return;
                }
                Err(err) => {
                    last = err.to_string();
                    if !last.contains("already open") && !last.contains("is locked") {
                        panic!("{last}");
                    }
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
            }
        }
        panic!("journals stayed busy: {last}");
    }

    fn current(dir: &Path) -> PathBuf {
        dir.join("ns1").join("current")
    }

    fn promised(dir: &Path) -> String {
        fs::read_to_string(current(dir).join("last-promised-epoch"))
            .unwrap()
            .trim()
            .to_string()
    }

    fn in_progress(dir: &Path, txid: u64) -> PathBuf {
        current(dir).join(format!("edits_inprogress_{txid:019}"))
    }

    #[test]
    fn lock_lost_before_the_new_epoch_writes_no_edit() {
        let scratch = Scratch::new("lost");
        let dirs = seed_unclosed(&scratch);
        let before: Vec<Vec<u8>> = dirs
            .iter()
            .map(|dir| fs::read(in_progress(dir, 1)).unwrap())
            .collect();
        let controller = LoseBeforeEpoch {
            calls: Arc::new(AtomicUsize::new(0)),
        };
        let err = match transition_to_active(&dirs, "ns1", &format(), 0, &controller) {
            Ok(_) => panic!("promotion stored an epoch after the lock was lost"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("failover lock is not held"),
            "{err}"
        );
        assert!(
            controller.calls.load(Ordering::SeqCst) >= 2,
            "the epoch claim did not re-check the lock"
        );
        for (dir, bytes) in dirs.iter().zip(before) {
            assert_eq!(promised(dir), "1", "{}", dir.display());
            let found = fs::read(in_progress(dir, 1)).unwrap_or_else(|err| {
                let names = fs::read_dir(current(dir))
                    .map(|entries| {
                        entries
                            .flatten()
                            .map(|entry| entry.file_name().to_string_lossy().into_owned())
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                panic!("{err} in {}: {names:?}", current(dir).display());
            });
            assert_eq!(found, bytes);
            assert!(!current(dir)
                .join("edits_0000000000000000001-0000000000000000001")
                .exists());
            assert!(!in_progress(dir, 2).exists());
            assert!(!in_progress(dir, 3).exists());
        }
    }

    #[test]
    fn a_takeover_claims_one_epoch_recovers_the_longer_tail_and_can_log() {
        let scratch = Scratch::new("takeover");
        let dirs = seed_unclosed(&scratch);
        let end = encode_marker(SegmentMarker::End, 2);
        for dir in dirs.iter().take(2) {
            let path = in_progress(dir, 1);
            let mut file = OpenOptions::new().append(true).open(&path).unwrap();
            file.write_all(&end).unwrap();
            file.sync_all().unwrap();
        }
        let long = fs::read(in_progress(&dirs[0], 1)).unwrap();
        assert_eq!(fs::read(in_progress(&dirs[1], 1)).unwrap(), long);
        assert_ne!(
            fs::read(in_progress(&dirs[2], 1)).unwrap(),
            long,
            "the short journal should not already have the longer tail"
        );
        for dir in &dirs {
            assert!(
                !current(dir).join("out-of-sync").exists(),
                "out of sync before takeover: {}",
                dir.display()
            );
        }

        let mut writer = transition_to_active(&dirs, "ns1", &format(), 0, &Held)
            .unwrap_or_else(|err| panic!("{err}"));
        assert_eq!(writer.epoch(), 2);
        assert_eq!(writer.segment_txid(), 3);
        let logged = writer.log(SegmentMarker::End).unwrap();
        assert_eq!(logged, 4);
        drop(writer);
        wait_until_quiet(&dirs);

        let finalized = "edits_0000000000000000001-0000000000000000002";
        let mut committed_four = 0usize;
        for dir in &dirs {
            assert_eq!(promised(dir), "2", "{}", dir.display());
            assert!(
                !current(dir).join("out-of-sync").exists(),
                "{}",
                dir.display()
            );
            assert_eq!(
                fs::read(current(dir).join(finalized)).unwrap(),
                long,
                "{}",
                dir.display()
            );
            assert!(!in_progress(dir, 1).exists(), "{}", dir.display());
            assert!(in_progress(dir, 3).is_file(), "{}", dir.display());
            let committed = fs::read(current(dir).join("committed-txid")).unwrap_or_default();
            if committed == 4i64.to_be_bytes() {
                committed_four += 1;
            }
        }
        assert!(
            committed_four >= 2,
            "the new edit was committed on {committed_four} journals"
        );
    }

    #[test]
    fn transition_uses_the_journal_it_was_given() {
        let scratch = Scratch::new("resolve");
        let dirs = seed_unclosed(&scratch);
        let roots: Vec<PathBuf> = dirs.iter().map(|dir| dir.join("ns1")).collect();
        transition_to_active(&roots, "ns1", &format(), 0, &Held).unwrap();
        for root in &roots {
            assert!(
                !root.join("ns1").exists(),
                "takeover formatted a nested journal at {}",
                root.join("ns1").display()
            );
            assert_eq!(
                fs::read_to_string(root.join("current").join("last-promised-epoch"))
                    .unwrap()
                    .trim(),
                "2"
            );
        }
    }

    #[test]
    fn recovery_does_not_reopen_txid_one_over_a_checkpoint() {
        let scratch = Scratch::new("checkpoint");
        let dirs: Vec<PathBuf> = (0..3)
            .map(|index| scratch.0.join(format!("jn{index}")))
            .collect();
        {
            let quorum = Quorum::open(&dirs, "ns1", &format()).unwrap();
            quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        }
        wait_until_quiet(&dirs);
        let mut header = Vec::new();
        header.extend_from_slice(&(-67i32).to_be_bytes());
        header.extend_from_slice(&0i32.to_be_bytes());
        for dir in &dirs {
            fs::write(in_progress(dir, 101), &header).unwrap();
            fs::write(current(dir).join("committed-txid"), 100i64.to_be_bytes()).unwrap();
        }
        let writer = transition_to_active(&dirs, "ns1", &format(), 100, &Held).unwrap();
        assert_eq!(writer.segment_txid(), 101);
        for dir in &dirs {
            assert!(!in_progress(dir, 1).exists(), "{}", dir.display());
            assert!(in_progress(dir, 101).is_file(), "{}", dir.display());
        }
    }

    /// Name dir A is missing. B holds checkpoint 100. Empty journals must open
    /// txid 101, which is what happens when only A is inspected.
    #[test]
    fn recovery_sees_every_reachable_name_dir() {
        let scratch = Scratch::new("namedirs");
        let missing = scratch.0.join("name-a");
        let present = scratch.0.join("name-b");
        fs::create_dir_all(present.join("current")).unwrap();
        fs::write(
            present.join("current").join("fsimage_0000000000000000100"),
            [],
        )
        .unwrap();
        let listed = format!("file:{},file:{}", missing.display(), present.display());
        assert_eq!(reachable_applied_txid(&listed), 100);
        assert_eq!(applied_txid(&missing), 0);

        let dirs: Vec<PathBuf> = (0..3)
            .map(|index| scratch.0.join(format!("jn{index}")))
            .collect();
        {
            let quorum = Quorum::open(&dirs, "ns1", &format()).unwrap();
            quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        }
        wait_until_quiet(&dirs);
        let writer = transition_to_active(
            &dirs,
            "ns1",
            &format(),
            reachable_applied_txid(&listed),
            &Held,
        )
        .unwrap();
        assert_eq!(writer.segment_txid(), 101);
        for dir in &dirs {
            assert!(!in_progress(dir, 1).exists(), "{}", dir.display());
        }
    }

    #[test]
    fn the_lock_is_rechecked_before_recovery_copies() {
        let scratch = Scratch::new("copy-lock");
        let dirs = seed_unclosed(&scratch);
        let end = encode_marker(SegmentMarker::End, 2);
        for dir in dirs.iter().take(2) {
            let mut file = OpenOptions::new()
                .append(true)
                .open(in_progress(dir, 1))
                .unwrap();
            file.write_all(&end).unwrap();
            file.sync_all().unwrap();
        }
        let short = fs::read(in_progress(&dirs[2], 1)).unwrap();
        let controller = LoseOnCopy {
            calls: Arc::new(AtomicUsize::new(0)),
        };
        let err = match transition_to_active(&dirs, "ns1", &format(), 0, &controller) {
            Ok(_) => panic!("promotion copied a segment after the lock was lost"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("failover lock"), "{err}");
        assert_eq!(fs::read(in_progress(&dirs[2], 1)).unwrap(), short);
        assert!(!in_progress(&dirs[2], 3).exists());

        let scratch = Scratch::new("log-lock");
        let dirs = seed_unclosed(&scratch);
        let hold = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let controller = Revocable {
            hold: Arc::clone(&hold),
        };
        let mut writer = transition_to_active(&dirs, "ns1", &format(), 0, &controller).unwrap();
        let segment = in_progress(&dirs[0], writer.segment_txid());
        let before = fs::read(&segment).unwrap();
        hold.store(false, Ordering::SeqCst);
        let err = writer.log(SegmentMarker::End).unwrap_err();
        assert!(err.to_string().contains("failover lock"), "{err}");
        assert_eq!(fs::read(&segment).unwrap(), before);
    }

    /// Confirms through the copy succeed. The sync that would return the
    /// writer is the one that sees the revoked lock.
    #[test]
    fn the_lock_is_rechecked_before_the_writer_sync() {
        let scratch = Scratch::new("sync-lock");
        let dirs = seed_unclosed(&scratch);
        let calls = Arc::new(AtomicUsize::new(0));
        let controller = LoseOnSync {
            calls: Arc::clone(&calls),
        };
        let err = match transition_to_active(&dirs, "ns1", &format(), 0, &controller) {
            Ok(_) => panic!("the start sync returned a writer after the lock was lost"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("failover lock"), "{err}");
        assert_eq!(calls.load(Ordering::SeqCst), 5, "confirm was not the sync");
        let committed = 1i64.to_be_bytes();
        for dir in &dirs {
            assert_eq!(
                fs::read(current(dir).join("committed-txid")).unwrap(),
                committed
            );
        }
    }

    #[test]
    fn a_held_journalnode_lock_does_not_block_promotion() {
        let scratch = Scratch::new("jn-lock");
        let dirs = seed_unclosed(&scratch);
        let mut locks = Vec::new();
        for dir in &dirs {
            let path = dir.join("ns1").join("in_use.lock");
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .unwrap();
            rustix::fs::fcntl_lock(&file, rustix::fs::FlockOperation::LockExclusive).unwrap();
            locks.push(file);
        }
        let roots: Vec<PathBuf> = dirs.iter().map(|dir| dir.join("ns1")).collect();
        let writer = transition_to_active(&roots, "ns1", &format(), 0, &Held).unwrap();
        assert_eq!(writer.epoch(), 2);
        drop(locks);
    }

    struct LoseOnSync {
        calls: Arc<AtomicUsize>,
    }

    impl Clone for LoseOnSync {
        fn clone(&self) -> Self {
            Self {
                calls: Arc::clone(&self.calls),
            }
        }
    }

    impl FailoverController for LoseOnSync {
        fn confirm_lock(&self) -> Result<(), HdfsError> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call >= 4 {
                Err(HdfsError::Protocol("failover lock is not held".into()))
            } else {
                Ok(())
            }
        }
    }

    struct LoseOnCopy {
        calls: Arc<AtomicUsize>,
    }

    impl Clone for LoseOnCopy {
        fn clone(&self) -> Self {
            Self {
                calls: Arc::clone(&self.calls),
            }
        }
    }

    impl FailoverController for LoseOnCopy {
        fn confirm_lock(&self) -> Result<(), HdfsError> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call >= 2 {
                Err(HdfsError::Protocol("failover lock is not held".into()))
            } else {
                Ok(())
            }
        }
    }

    struct Revocable {
        hold: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Clone for Revocable {
        fn clone(&self) -> Self {
            Self {
                hold: Arc::clone(&self.hold),
            }
        }
    }

    impl FailoverController for Revocable {
        fn confirm_lock(&self) -> Result<(), HdfsError> {
            if self.hold.load(Ordering::SeqCst) {
                Ok(())
            } else {
                Err(HdfsError::Protocol("failover lock is not held".into()))
            }
        }
    }

    fn user_namespace_refused(stderr: &str) -> bool {
        let text = stderr.to_ascii_lowercase();
        text.contains("operation not permitted")
            || text.contains("permission denied")
            || (text.contains("unshare") && text.contains("invalid argument"))
    }

    /// A is the epoch-1 writer. B promises epoch 2 on the JournalNodes.
    /// A's next quorum write fails, and the NameNode process exits with the
    /// segment unchanged.
    #[test]
    fn a_fenced_writer_aborts_without_a_later_edit() {
        if std::env::var_os("HDFS_RS_NN_FENCE_CHILD").is_some() {
            fenced_writer_child();
        }
        let scratch = Scratch::new("fence-exit");
        let status = std::process::Command::new("unshare")
            .args(["--user", "--map-root-user", "--mount"])
            .arg(std::env::current_exe().unwrap())
            .arg("active::tests::a_fenced_writer_aborts_without_a_later_edit")
            .arg("--exact")
            .env("HDFS_RS_NN_FENCE_CHILD", "1")
            .env("HDFS_RS_NN_FENCE_DIR", &scratch.0)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&status.stderr);
        // The gate container refuses `unshare --user`. The child never starts,
        // so there is no segment to compare. Where a user namespace is
        // allowed, the child must abort and leave the segment unchanged.
        if !status.status.success()
            && !scratch.0.join("before").exists()
            && user_namespace_refused(&stderr)
        {
            eprintln!("skipped fenced-writer abort: this environment refused a user namespace");
            return;
        }
        assert_eq!(
            status.status.code(),
            Some(1),
            "namenode did not abort: status {:?} stderr {stderr}",
            status.status.code()
        );
        let before = fs::read(scratch.0.join("before")).unwrap();
        let segment = fs::read(scratch.0.join("segment")).unwrap();
        assert_eq!(segment, before);
    }

    fn fenced_writer_child() -> ! {
        let scratch = PathBuf::from(std::env::var("HDFS_RS_NN_FENCE_DIR").unwrap());
        let dirs: Vec<PathBuf> = (0..3)
            .map(|index| scratch.join(format!("jn{index}")))
            .collect();
        let aliases: Vec<PathBuf> = (0..3)
            .map(|index| scratch.join(format!("alias{index}")))
            .collect();
        for (src, dst) in dirs.iter().zip(&aliases) {
            fs::create_dir_all(src).unwrap();
            fs::create_dir_all(dst).unwrap();
            let mounted = std::process::Command::new("mount")
                .args(["--bind"])
                .arg(src)
                .arg(dst)
                .status()
                .unwrap();
            assert!(mounted.success(), "bind mount failed: {mounted}");
        }
        let quorum = Quorum::open(&dirs, "ns1", &format()).unwrap();
        let other = Quorum::open(&aliases, "ns1", &format()).unwrap();
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        let start = encode_marker(SegmentMarker::Start, 1);
        quorum.journal(Epoch::new(1), 1, 1, &start).unwrap();
        let segment = in_progress(&dirs[0], 1);
        let before = fs::read(&segment).unwrap();
        fs::write(scratch.join("before"), &before).unwrap();
        quorum.set_yield_before_fsync(true);
        let quorum = std::sync::Arc::new(quorum);
        let running = std::sync::Arc::clone(&quorum);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let result =
                running.journal(Epoch::new(1), 1, 2, &encode_marker(SegmentMarker::End, 2));
            let _ = tx.send(result);
        });
        let started = std::time::Instant::now();
        while quorum.yields_before_fsync() < 2 {
            if started.elapsed() > std::time::Duration::from_secs(2) {
                std::process::exit(4);
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        other.new_epoch_settled(Epoch::new(2), "ns1").unwrap();
        quorum.set_yield_before_fsync(false);
        let err = match rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap_or_else(|_| std::process::exit(5))
        {
            Ok(_) => std::process::exit(0),
            Err(err) => err,
        };
        let after = fs::read(&segment).unwrap();
        fs::write(scratch.join("segment"), &after).unwrap();
        if after != before {
            std::process::exit(3);
        }
        abort_quorum_write(err);
    }
}
