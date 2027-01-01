//! Quorum over JournalNode disks.
//!
//! Each [`Journal`](crate::Journal) owns its own epoch and segment. This type
//! owns the decision to acknowledge. `new_epoch` and `journal` succeed only
//! when a majority of the journals accept. For three journals that majority
//! is two. `committed-txid` is advanced only on journals that stored the
//! batch, and only after that majority exists. One journal can be down.
//!
//! `recover_latest_segment` is Hadoop 3.5.0's recovery of the newest unclosed
//! segment: prepare, pick the log, accept, and finalize. It does not choose
//! the epoch. The NameNode stores the epoch after it re-checks the failover
//! lock, then calls this.

use std::collections::{BTreeMap, HashSet};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use hdfs_proto::{HdfsError, JournalRequest};

use crate::epoch::Epoch;
use crate::journal::Journal;
use crate::storage::{self, JournalFormat};

struct Member {
    journal: Arc<Journal>,
    #[cfg(test)]
    stalled: Arc<AtomicBool>,
    /// Shared with [`Journal::history`]. Cleared without taking the journal lock.
    #[cfg(test)]
    history_stalled: Arc<AtomicBool>,
}

pub struct Quorum {
    members: usize,
    journals: Vec<Member>,
    /// Directory whose edit bytes are the history a member must match or prefix
    /// before it can resume, append, or finalize for the current epoch.
    authority: Mutex<Option<usize>>,
    /// How long a recovery phase waits for a straggler after a majority has
    /// already answered. A stalled member must not hold the epoch forever.
    phase_timeout_ms: AtomicU64,
    /// Stalls the history reread inside reconciliation. The first history
    /// read does not look at it.
    reread_stalled: Arc<AtomicBool>,
    reread_entered: Arc<AtomicUsize>,
    reread_passes: Arc<AtomicUsize>,
    #[cfg(test)]
    wait_for_all: AtomicBool,
}

impl Quorum {
    pub fn open(
        edits_dirs: &[impl AsRef<Path>],
        journal_id: &str,
        format: &JournalFormat,
    ) -> Result<Self, HdfsError> {
        if edits_dirs.is_empty() {
            return Err(HdfsError::InvalidArgument(
                "a quorum needs at least one journal directory".into(),
            ));
        }
        let mut seen_paths = HashSet::new();
        let mut seen_inodes = HashSet::new();
        let mut to_open = Vec::new();
        let mut failure = None;
        for dir in edits_dirs {
            let canonical = match storage::canonical_member(dir.as_ref(), journal_id) {
                Ok(path) => path,
                Err(err) => {
                    if failure.is_none() {
                        failure = Some(err);
                    }
                    continue;
                }
            };
            if !seen_paths.insert(canonical.clone()) {
                return Err(HdfsError::InvalidArgument(format!(
                    "journal {} is listed twice",
                    canonical.display()
                )));
            }
            if canonical.exists() {
                match std::fs::metadata(&canonical) {
                    Ok(meta) => {
                        let inode = (meta.dev(), meta.ino());
                        if !seen_inodes.insert(inode) {
                            return Err(HdfsError::InvalidArgument(format!(
                                "journal {} is an alias of another member",
                                canonical.display()
                            )));
                        }
                    }
                    Err(err) => {
                        if failure.is_none() {
                            failure = Some(storage::io_err(&canonical, &err));
                        }
                        continue;
                    }
                }
            }
            to_open.push(dir.as_ref());
        }
        let members = edits_dirs.len();
        let mut journals: Vec<Member> = Vec::new();
        for dir in to_open {
            match Journal::open(dir, journal_id, format) {
                Ok(journal) => {
                    if journals.iter().any(|member| {
                        Arc::ptr_eq(&member.journal, &journal)
                            || member.journal.directory_id() == journal.directory_id()
                            || member.journal.current_id() == journal.current_id()
                    }) {
                        return Err(HdfsError::InvalidArgument(format!(
                            "journal {} is an alias of another member",
                            dir.display()
                        )));
                    }
                    #[cfg(test)]
                    let stalled = journal.stall_flag();
                    #[cfg(test)]
                    let history_stalled = journal.history_flag();
                    journals.push(Member {
                        journal,
                        #[cfg(test)]
                        stalled,
                        #[cfg(test)]
                        history_stalled,
                    });
                }
                Err(err) => {
                    if failure.is_none() {
                        failure = Some(err);
                    }
                }
            }
        }
        let need = members / 2 + 1;
        if journals.len() < need {
            return Err(failure.unwrap_or_else(|| {
                HdfsError::Protocol(format!(
                    "opened {} of {members} journals; need {need}",
                    journals.len()
                ))
            }));
        }
        Ok(Self {
            members,
            journals,
            authority: Mutex::new(None),
            phase_timeout_ms: AtomicU64::new(5_000),
            reread_stalled: Arc::new(AtomicBool::new(false)),
            reread_entered: Arc::new(AtomicUsize::new(0)),
            reread_passes: Arc::new(AtomicUsize::new(0)),
            #[cfg(test)]
            wait_for_all: AtomicBool::new(true),
        })
    }

    /// Open journals that already exist.
    ///
    /// A path may be the storage root (the directory that contains `current/`),
    /// `current` itself, or the edits directory whose child is `journal_id`.
    /// Those are the paths a standby checkpoint and `Quorum::open` already
    /// use. Missing storage is an error and is not formatted. `in_use.lock`
    /// is not taken.
    pub fn open_for_namenode(
        journals: &[impl AsRef<Path>],
        journal_id: &str,
        format: &JournalFormat,
    ) -> Result<Self, HdfsError> {
        if journals.is_empty() {
            return Err(HdfsError::InvalidArgument(
                "a quorum needs at least one journal directory".into(),
            ));
        }
        let mut seen = HashSet::new();
        let mut opened = Vec::new();
        for dir in journals {
            let root = resolve_namenode_root(dir.as_ref(), journal_id)?;
            let canonical = root
                .canonicalize()
                .map_err(|err| storage::io_err(&root, &err))?;
            if !seen.insert(canonical) {
                return Err(HdfsError::InvalidArgument(format!(
                    "journal {} is listed twice",
                    root.display()
                )));
            }
            let journal = Journal::open_without_lock(&root, format)?;
            if journal.state().journal_id != journal_id {
                return Err(HdfsError::InvalidArgument(format!(
                    "journal {} is not {journal_id}",
                    root.display()
                )));
            }
            #[cfg(test)]
            let stalled = journal.stall_flag();
            #[cfg(test)]
            let history_stalled = journal.history_flag();
            opened.push(Member {
                journal,
                #[cfg(test)]
                stalled,
                #[cfg(test)]
                history_stalled,
            });
        }
        let members = journals.len();
        Ok(Self {
            members,
            journals: opened,
            authority: Mutex::new(None),
            phase_timeout_ms: AtomicU64::new(5_000),
            reread_stalled: Arc::new(AtomicBool::new(false)),
            reread_entered: Arc::new(AtomicUsize::new(0)),
            reread_passes: Arc::new(AtomicUsize::new(0)),
            #[cfg(test)]
            wait_for_all: AtomicBool::new(true),
        })
    }

    /// Majority of `members`, the same count [`Quorum::majority`] uses.
    ///
    /// A network writer has no local journals. It still needs this count:
    /// `newEpoch`, `journal`, and `finalizeLogSegment` succeed only when at
    /// least this many loggers stored the call.
    #[must_use]
    pub fn write_majority(members: usize) -> usize {
        members / 2 + 1
    }

    /// Majority of the configured membership, including journals that did not open.
    #[must_use]
    pub fn majority(&self) -> usize {
        Self::write_majority(self.members)
    }

    pub fn new_epoch(&self, epoch: Epoch, namespace: &str) -> Result<(), HdfsError> {
        self.promise_epoch(epoch, namespace, false)
    }

    /// Promise `epoch` and reconcile only after every journal has answered.
    ///
    /// Takeover uses this so the recovery history includes every disk.
    pub fn new_epoch_settled(&self, epoch: Epoch, namespace: &str) -> Result<(), HdfsError> {
        self.promise_epoch(epoch, namespace, true)
    }

    fn promise_epoch(&self, epoch: Epoch, namespace: &str, settle: bool) -> Result<(), HdfsError> {
        let namespace = namespace.to_string();
        // Without settle, stop once one history is a majority. Two different
        // histories are not that majority, so the call keeps reading until
        // the matching journal answers or every member has answered.
        let results = if settle {
            self.drive_all(move |journal| journal.new_epoch(epoch, &namespace))
        } else {
            self.drive_for_history(move |journal| journal.new_epoch(epoch, &namespace))
        };
        self.require_majority("new epoch", &results)?;
        let promised = results
            .iter()
            .filter_map(|(index, result)| result.is_ok().then_some(*index))
            .collect::<Vec<_>>();
        self.reconcile(&promised, epoch.get())?;
        Ok(())
    }

    pub fn start_segment(&self, epoch: Epoch, txid: u64) -> Result<(), HdfsError> {
        let authority = self.authority_journal();
        let results = self.drive(move |journal| {
            gate(journal, authority.as_deref())?;
            journal.start_segment(epoch, txid)
        });
        if let Err(err) = self.require_majority("start segment", &results) {
            let detail = results.iter().find_map(|(_, result)| result.as_ref().err());
            return Err(match detail {
                Some(detail) => HdfsError::Protocol(format!("{err}; {detail}")),
                None => err,
            });
        }
        Ok(())
    }

    /// Append `records` and acknowledge them only after a majority has them
    /// on disk and has stored that txid as `committed-txid`.
    pub fn journal(
        &self,
        epoch: Epoch,
        segment_txid: u64,
        first_txid: u64,
        records: &[u8],
    ) -> Result<(), HdfsError> {
        let owned = records.to_vec();
        let authority = self.authority_journal();
        let results = self.drive_journal_write(move |journal| {
            if journal.extends_segment(segment_txid, first_txid) {
                gate(journal, authority.as_deref())?;
            }
            journal.journal(epoch, segment_txid, first_txid, &owned)
        });
        let mut stored = Vec::new();
        let mut agreed = None;
        for (index, result) in &results {
            if let Ok(last) = result {
                if agreed.is_some_and(|previous| previous != *last) {
                    return Err(HdfsError::Protocol(
                        "journals stored different transaction ids for one batch".into(),
                    ));
                }
                agreed = Some(*last);
                stored.push(*index);
            }
        }
        let need = self.majority();
        if stored.len() < need {
            return Err(HdfsError::Protocol(format!(
                "journal txid {first_txid} at epoch {} has {} of {} journals; need {need}",
                epoch.get(),
                stored.len(),
                self.members
            )));
        }
        let last = agreed.expect("a majority stored the batch");
        let mut committed_on = 0usize;
        for index in &stored {
            let result = {
                let journal = &self.journals[*index].journal;
                if journal.is_out_of_sync() {
                    Err(HdfsError::Protocol("journal is out of sync".into()))
                } else {
                    journal.note_committed(epoch, last)
                }
            };
            if result.is_ok() {
                committed_on += 1;
            }
        }
        if committed_on < need {
            return Err(HdfsError::Protocol(format!(
                "commit txid {last} has {committed_on} of {} journals; need {need}",
                self.members
            )));
        }
        Ok(())
    }

    pub fn finalize_segment(
        &self,
        epoch: Epoch,
        start_txid: u64,
        end_txid: u64,
    ) -> Result<(), HdfsError> {
        let authority = self.authority_journal();
        let results = self.drive(move |journal| {
            if !journal.already_finalized(start_txid, end_txid)? {
                gate(journal, authority.as_deref())?;
            }
            journal.finalize_segment(epoch, start_txid, end_txid)
        });
        self.require_majority("finalize segment", &results)
    }

    pub fn apply(&self, request: &JournalRequest) -> Result<(), HdfsError> {
        match request {
            JournalRequest::NewEpoch { epoch, namespace } => {
                self.new_epoch(Epoch::new(*epoch), namespace)
            }
            JournalRequest::StartSegment { epoch, txid } => {
                self.start_segment(Epoch::new(*epoch), *txid)
            }
            JournalRequest::Journal {
                epoch,
                segment_txid,
                first_txid,
                records,
            } => self.journal(Epoch::new(*epoch), *segment_txid, *first_txid, records),
            JournalRequest::FinalizeSegment {
                epoch,
                start_txid,
                end_txid,
            } => self.finalize_segment(Epoch::new(*epoch), *start_txid, *end_txid),
            JournalRequest::GetJournalState { namespace } => {
                let found = self
                    .journals
                    .iter()
                    .any(|member| member.journal.state().journal_id == *namespace);
                if found {
                    Ok(())
                } else {
                    Err(HdfsError::InvalidArgument(format!(
                        "namespace {namespace} does not match this quorum"
                    )))
                }
            }
        }
    }

    /// Highest `last-promised-epoch` among the journals that answer.
    /// A majority must answer. The NameNode adds one and stores that epoch
    /// only after the failover controller still holds the lock.
    pub fn max_committed_txid(&self) -> Result<u64, HdfsError> {
        let results = self.drive_all(|journal| Ok(journal.committed_txid()));
        self.require_majority("read committed txid", &results)?;
        Ok(results
            .into_iter()
            .filter_map(|(_, result)| result.ok())
            .max()
            .unwrap_or(0))
    }

    pub fn max_promised_epoch(&self) -> Result<u64, HdfsError> {
        let results = self.drive_all(|journal| Ok(journal.last_promised_epoch()));
        self.require_majority("read promised epoch", &results)?;
        results
            .into_iter()
            .filter_map(|(_, result)| result.ok())
            .max()
            .ok_or_else(|| HdfsError::Protocol("no journal reported a promised epoch".into()))
    }

    /// Highest finalized end txid visible to a majority, or `0` when none
    /// of those journals has a finalized segment.
    pub fn last_written_txid(&self) -> Result<u64, HdfsError> {
        let results = self.drive_all(|journal| journal.last_finalized_txid());
        self.require_majority("read finalized txid", &results)?;
        Ok(results
            .into_iter()
            .filter_map(|(_, result)| result.ok())
            .max()
            .unwrap_or(0))
    }

    /// Recover the newest segment, which `newEpoch` would have reported as
    /// `lastSegmentTxId`. `Ok(None)` means no journal in the prepare quorum
    /// had a non-empty segment, so there is nothing to finalize.
    pub fn recover_latest_segment(
        &self,
        epoch: Epoch,
        confirm: &(impl Fn() -> Result<(), HdfsError> + Sync),
    ) -> Result<Option<u64>, HdfsError> {
        let epoch_value = epoch.get();
        let listed = self.drive_all(move |journal| -> Result<HeldSegment, HdfsError> {
            if journal.last_promised_epoch() != epoch_value {
                return Ok(HeldSegment::OtherEpoch);
            }
            Ok(HeldSegment::Current(journal.latest_segment_start()?))
        });
        let mut holders = 0usize;
        let mut latest = None;
        for (_, result) in &listed {
            if let Ok(HeldSegment::Current(start)) = result {
                holders += 1;
                if let Some(start) = start {
                    latest = Some(latest.map_or(*start, |current: u64| current.max(*start)));
                }
            }
        }
        if holders < self.majority() {
            return Err(listed
                .into_iter()
                .find_map(|(_, result)| result.err())
                .unwrap_or_else(|| {
                    HdfsError::Protocol("the new epoch is not on a quorum of journals".into())
                }));
        }
        let Some(segment_txid) = latest else {
            return Ok(None);
        };
        tracing::info!(
            segment = segment_txid,
            epoch = epoch_value,
            "recovering unclosed edit segment"
        );
        let prepared = self.drive_all(move |journal| journal.prepare_recovery(epoch, segment_txid));
        if let Err(err) = self.require_majority("prepare recovery", &prepared) {
            let detail = prepared
                .iter()
                .find_map(|(_, result)| result.as_ref().err());
            return Err(match detail {
                Some(detail) => HdfsError::Protocol(format!("{err}; {detail}")),
                None => err,
            });
        }
        let views: Vec<(usize, crate::recover::Prepared)> = prepared
            .iter()
            .filter_map(|(index, result)| result.as_ref().ok().map(|view| (*index, view.clone())))
            .collect();
        let responses: Vec<crate::recover::Prepared> =
            views.iter().map(|(_, view)| view.clone()).collect();
        let Some(segment) = crate::recover::choose(&responses)? else {
            tracing::info!(
                segment = segment_txid,
                "no journal had an unclosed segment to finalize"
            );
            return Ok(None);
        };
        crate::recover::committed_fits(&responses, segment.end)?;
        let best = views
            .iter()
            .find(|(_, view)| view.segment == Some(segment))
            .map(|(index, _)| *index)
            .ok_or_else(|| {
                HdfsError::Protocol("recovery chose a segment no journal holds".into())
            })?;
        let source = {
            let journal = &self.journals[best].journal;
            if journal.is_out_of_sync() {
                return Err(HdfsError::Protocol(
                    "recovery elected an out-of-sync journal".into(),
                ));
            }
            if !journal.is_admitted(epoch_value) {
                return Err(HdfsError::Protocol(
                    "recovery elected a journal that was not admitted".into(),
                ));
            }
            Arc::clone(journal)
        };
        // The lock is re-read here, after the epoch is stored and before any
        // segment bytes are replaced.
        confirm()?;
        let accept =
            self.drive_all(move |journal| journal.accept_recovery(epoch, segment, &source));
        self.require_majority("accept recovery", &accept)?;
        let finalized = self.drive_all(move |journal| {
            journal.finalize_recovered(epoch, segment.start, segment.end)
        });
        self.require_majority("finalize recovered segment", &finalized)?;
        tracing::info!(
            start = segment.start,
            end = segment.end,
            epoch = epoch_value,
            "finalized recovered edit segment"
        );
        Ok(Some(segment.end))
    }

    #[cfg(test)]
    pub(crate) fn with_journal<T>(&self, index: usize, f: impl FnOnce(&Journal) -> T) -> T {
        f(&self.journals[index].journal)
    }

    #[cfg(test)]
    pub(crate) fn with_journal_mut<T>(&self, index: usize, f: impl FnOnce(&Journal) -> T) -> T {
        f(&self.journals[index].journal)
    }

    /// Test hook. `journal` waits after the epoch check so another handle can
    /// persist `newEpoch` before the fsync.
    pub fn set_yield_before_fsync(&self, pause: bool) {
        for member in &self.journals {
            member.journal.set_yield_before_fsync(pause);
        }
    }

    #[must_use]
    pub fn yields_before_fsync(&self) -> usize {
        self.journals
            .iter()
            .map(|member| member.journal.yields_before_fsync())
            .sum()
    }

    #[cfg(test)]
    pub(crate) fn set_member_stalled(&self, index: usize, stalled: bool) {
        self.journals[index]
            .stalled
            .store(stalled, Ordering::SeqCst);
    }

    /// Stall `history` on one journal without stalling its epoch promise.
    /// The flag is shared, so this does not take the journal lock.
    #[cfg(test)]
    pub(crate) fn set_history_stalled(&self, index: usize, stalled: bool) {
        self.journals[index]
            .history_stalled
            .store(stalled, Ordering::SeqCst);
    }

    /// Stall the reconciliation reread. The first history read still returns.
    #[cfg(test)]
    pub(crate) fn set_history_reread_stalled(&self, stalled: bool) {
        self.reread_stalled.store(stalled, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn history_reread_entered(&self) -> usize {
        self.reread_entered.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn history_reread_passes(&self) -> usize {
        self.reread_passes.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn set_phase_timeout(&self, timeout: Duration) {
        let millis = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
        self.phase_timeout_ms.store(millis, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn set_wait_for_all(&self, wait: bool) {
        self.wait_for_all.store(wait, Ordering::SeqCst);
    }

    fn require_majority<T>(
        &self,
        what: &str,
        results: &[(usize, Result<T, HdfsError>)],
    ) -> Result<(), HdfsError> {
        let ok = results.iter().filter(|(_, result)| result.is_ok()).count();
        let need = self.majority();
        if ok < need {
            Err(HdfsError::Protocol(format!(
                "{what} has {ok} of {} journals; need {need}",
                self.members
            )))
        } else {
            Ok(())
        }
    }

    fn drive_for_history<F>(&self, op: F) -> Vec<(usize, Result<(), HdfsError>)>
    where
        F: Fn(&Journal) -> Result<(), HdfsError> + Send + Sync + 'static,
    {
        let op = Arc::new(op);
        let (tx, rx) = mpsc::channel();
        for (index, member) in self.journals.iter().enumerate() {
            let tx = tx.clone();
            let journal = Arc::clone(&member.journal);
            let op = Arc::clone(&op);
            thread::spawn(move || {
                let _ = tx.send((index, op(&journal)));
            });
        }
        drop(tx);
        let mut out = Vec::new();
        while let Ok(item) = rx.recv() {
            out.push(item);
            let promised = out
                .iter()
                .filter_map(|(index, result)| result.is_ok().then_some(*index))
                .collect::<Vec<_>>();
            if self.has_history_majority(&promised) && !self.waits_for_all() {
                break;
            }
        }
        out
    }

    /// Wait until every journal answers, or until the phase deadline once a
    /// majority has already succeeded. A stalled member does not hold the
    /// caller after that deadline.
    fn drive_all<T, F>(&self, op: F) -> Vec<(usize, Result<T, HdfsError>)>
    where
        T: Send + 'static,
        F: Fn(&Journal) -> Result<T, HdfsError> + Send + Sync + 'static,
    {
        let op = Arc::new(op);
        let (tx, rx) = mpsc::channel();
        for (index, member) in self.journals.iter().enumerate() {
            let tx = tx.clone();
            let journal = Arc::clone(&member.journal);
            let op = Arc::clone(&op);
            thread::spawn(move || {
                let result = op(&journal);
                let _ = tx.send((index, result));
            });
        }
        drop(tx);
        let timeout = Duration::from_millis(self.phase_timeout_ms.load(Ordering::SeqCst));
        let started = Instant::now();
        let need = self.majority();
        let mut successes = 0usize;
        let mut out = Vec::new();
        loop {
            let elapsed = started.elapsed();
            if elapsed >= timeout && successes >= need {
                break;
            }
            let slice = timeout.saturating_sub(elapsed);
            if slice.is_zero() {
                break;
            }
            match rx.recv_timeout(slice) {
                Ok(item) => {
                    if item.1.is_ok() {
                        successes += 1;
                    }
                    out.push(item);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => break,
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        out
    }

    fn has_history_majority(&self, indexes: &[usize]) -> bool {
        let mut counts = BTreeMap::<(u64, u32), usize>::new();
        for index in indexes {
            let Ok(history) = self.journals[*index].journal.history() else {
                continue;
            };
            *counts.entry(history).or_default() += 1;
        }
        counts.values().any(|count| *count >= self.majority())
    }

    fn drive<T, F>(&self, op: F) -> Vec<(usize, Result<T, HdfsError>)>
    where
        T: Send + 'static,
        F: Fn(&Journal) -> Result<T, HdfsError> + Send + Sync + 'static,
    {
        self.drive_wait(op, false)
    }

    /// Journal appends acknowledge a majority, then give a healthy lagging
    /// journal a short grace to store the same bytes. A stalled journal still
    /// does not hold the caller.
    fn drive_journal_write<T, F>(&self, op: F) -> Vec<(usize, Result<T, HdfsError>)>
    where
        T: Send + 'static,
        F: Fn(&Journal) -> Result<T, HdfsError> + Send + Sync + 'static,
    {
        let op = Arc::new(op);
        let (tx, rx) = mpsc::channel();
        for (index, member) in self.journals.iter().enumerate() {
            let tx = tx.clone();
            let journal = Arc::clone(&member.journal);
            let op = Arc::clone(&op);
            thread::spawn(move || {
                let result = op(&journal);
                let _ = tx.send((index, result));
            });
        }
        drop(tx);
        let need = self.majority();
        let mut out = Vec::new();
        let mut successes = 0usize;
        while let Ok(item) = rx.recv() {
            if item.1.is_ok() {
                successes += 1;
            }
            out.push(item);
            if successes >= need {
                let deadline = Instant::now() + Duration::from_millis(50);
                while out.len() < self.journals.len() {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        break;
                    }
                    match rx.recv_timeout(left) {
                        Ok(item) => out.push(item),
                        Err(_) => break,
                    }
                }
                break;
            }
        }
        out
    }

    fn drive_wait<T, F>(&self, op: F, wait_all: bool) -> Vec<(usize, Result<T, HdfsError>)>
    where
        T: Send + 'static,
        F: Fn(&Journal) -> Result<T, HdfsError> + Send + Sync + 'static,
    {
        let op = Arc::new(op);
        let (tx, rx) = mpsc::channel();
        for (index, member) in self.journals.iter().enumerate() {
            let tx = tx.clone();
            let journal = Arc::clone(&member.journal);
            let op = Arc::clone(&op);
            thread::spawn(move || {
                let result = op(&journal);
                let _ = tx.send((index, result));
            });
        }
        drop(tx);
        let need = self.majority();
        let mut out = Vec::new();
        let mut successes = 0usize;
        while let Ok(item) = rx.recv() {
            if item.1.is_ok() {
                successes += 1;
            }
            let enough = successes >= need;
            out.push(item);
            if enough && !wait_all && !self.waits_for_all() {
                break;
            }
        }
        out
    }

    fn waits_for_all(&self) -> bool {
        #[cfg(test)]
        {
            self.wait_for_all.load(Ordering::SeqCst)
        }
        #[cfg(not(test))]
        {
            false
        }
    }

    fn authority_journal(&self) -> Option<Arc<Journal>> {
        let index = self
            .authority
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .as_ref()
            .copied()?;
        self.journals
            .get(index)
            .map(|member| Arc::clone(&member.journal))
    }

    fn reconcile(&self, indexes: &[usize], epoch: u64) -> Result<(), HdfsError> {
        let deadline =
            Instant::now() + Duration::from_millis(self.phase_timeout_ms.load(Ordering::SeqCst));
        let rows = self.collect_histories(indexes, deadline)?;
        if rows.is_empty() {
            return Ok(());
        }
        // Ranking rereads each candidate on the time still left. It does not
        // start a second budget after the first reads have used theirs.
        let Some(score) = self.score_histories(&rows, deadline)? else {
            return Ok(());
        };
        let supporters = score.supporters;
        let authority_dir = score.authority;
        if supporters.len() < self.majority() {
            // Only journals that answered. A stalled history read still holds
            // its lock, and locking it here would block the quorum that already
            // promised.
            for row in &rows {
                self.journals[row.index].journal.mark_out_of_sync()?;
            }
            return Err(HdfsError::Protocol(
                "new epoch histories do not contain a majority".into(),
            ));
        }
        *self.authority.lock().unwrap_or_else(|err| err.into_inner()) = Some(authority_dir);
        for row in &rows {
            let journal = &self.journals[row.index].journal;
            if supporters.contains(&row.index) {
                journal.admit(epoch);
            } else {
                journal.mark_out_of_sync()?;
            }
        }
        Ok(())
    }

    /// History reads share the epoch deadline. A journal that already promised
    /// and then stalls here is left out; the caller continues with whoever
    /// answered.
    fn collect_histories(
        &self,
        indexes: &[usize],
        deadline: Instant,
    ) -> Result<Vec<HistoryRow>, HdfsError> {
        let (tx, rx) = mpsc::channel();
        let expected = indexes.len();
        for index in indexes {
            let tx = tx.clone();
            let journal = Arc::clone(&self.journals[*index].journal);
            let index = *index;
            thread::spawn(move || {
                let result = journal
                    .history()
                    .map(|history| (history, Arc::clone(&journal)));
                let _ = tx.send((index, result));
            });
        }
        drop(tx);
        let mut rows = Vec::new();
        while rows.len() < expected {
            let slice = deadline.saturating_duration_since(Instant::now());
            if slice.is_zero() {
                break;
            }
            match rx.recv_timeout(slice) {
                Ok((index, result)) => {
                    let (history, journal) = result?;
                    rows.push(HistoryRow {
                        index,
                        history,
                        journal,
                    });
                }
                Err(mpsc::RecvTimeoutError::Timeout | mpsc::RecvTimeoutError::Disconnected) => {
                    break
                }
            }
        }
        Ok(rows)
    }

    fn score_histories(
        &self,
        rows: &[HistoryRow],
        deadline: Instant,
    ) -> Result<Option<HistoryScore>, HdfsError> {
        let (tx, rx) = mpsc::channel();
        let rows = rows.to_vec();
        let stall = Arc::clone(&self.reread_stalled);
        let entered = Arc::clone(&self.reread_entered);
        let passes = Arc::clone(&self.reread_passes);
        thread::spawn(move || {
            entered.fetch_add(1, Ordering::SeqCst);
            let result = rank_histories(&rows, &stall);
            let _ = tx.send(result);
            passes.fetch_add(1, Ordering::SeqCst);
        });
        let timeout = deadline.saturating_duration_since(Instant::now());
        match rx.recv_timeout(timeout) {
            Ok(result) => result.map(Some),
            Err(mpsc::RecvTimeoutError::Timeout | mpsc::RecvTimeoutError::Disconnected) => Ok(None),
        }
    }
}

#[derive(Clone)]
struct HistoryRow {
    index: usize,
    history: (u64, u32),
    journal: Arc<Journal>,
}

struct HistoryScore {
    supporters: Vec<usize>,
    authority: usize,
}

fn rank_histories(rows: &[HistoryRow], stall: &AtomicBool) -> Result<HistoryScore, HdfsError> {
    let mut best: Option<Vec<usize>> = None;
    let mut best_index = None;
    let mut best_len = 0u64;
    for candidate in rows {
        let mut supporters = Vec::new();
        for other in rows {
            if history_fits(other, &candidate.journal, stall)? {
                supporters.push(other.index);
            }
        }
        let better = match &best {
            None => true,
            Some(current) => {
                supporters.len() > current.len()
                    || (supporters.len() == current.len() && candidate.history.0 > best_len)
            }
        };
        if better {
            best_len = candidate.history.0;
            best_index = Some(candidate.index);
            best = Some(supporters);
        }
    }
    let (Some(supporters), Some(authority)) = (best, best_index) else {
        return Err(HdfsError::Protocol(
            "reconciliation has no history to rank".into(),
        ));
    };
    Ok(HistoryScore {
        supporters,
        authority,
    })
}

fn history_fits(
    row: &HistoryRow,
    authority: &Journal,
    stall: &AtomicBool,
) -> Result<bool, HdfsError> {
    while stall.load(Ordering::SeqCst) {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    let (len, _) = authority.history()?;
    Ok(row.history.0 <= len && authority.prefix_crc(row.history.0)? == row.history.1)
}

fn resolve_namenode_root(path: &Path, journal_id: &str) -> Result<PathBuf, HdfsError> {
    if let Ok(root) = storage::resolve_journal_root(path) {
        return Ok(root);
    }
    let nested = path.join(journal_id);
    if let Ok(root) = storage::resolve_journal_root(&nested) {
        return Ok(root);
    }
    Err(HdfsError::NotFound(format!(
        "{} is not an existing journal",
        path.display()
    )))
}

enum HeldSegment {
    OtherEpoch,
    Current(Option<u64>),
}

fn gate(journal: &Journal, authority: Option<&Journal>) -> Result<(), HdfsError> {
    let epoch = journal.last_promised_epoch();
    if journal.is_admitted(epoch) {
        return Ok(());
    }
    let Some(dir) = authority else {
        return Err(HdfsError::Protocol(
            "journal has not been reconciled for this epoch".into(),
        ));
    };
    let (mine_len, mine_crc) = journal.history()?;
    let (auth_len, auth_crc) = dir.history()?;
    let matches = if mine_len == auth_len {
        mine_crc == auth_crc
    } else if mine_len < auth_len {
        dir.prefix_crc(mine_len)? == mine_crc
    } else {
        false
    };
    if !matches {
        journal.mark_out_of_sync()?;
        return Err(HdfsError::Protocol(
            "journal history diverges from the quorum".into(),
        ));
    }
    journal.admit(epoch);
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs::{self, OpenOptions};
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{mpsc, Arc};
    use std::thread;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::segment::{
        encode_marker, finalized_name, in_progress_name, read_segment, SegmentMarker,
        OP_END_LOG_SEGMENT, OP_START_LOG_SEGMENT,
    };

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let path =
                std::env::temp_dir().join(format!("hdfs-jn-{name}-{}-{n}", std::process::id()));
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

    fn three(scratch: &Scratch) -> Quorum {
        let dirs: Vec<PathBuf> = (0..3).map(|i| scratch.0.join(format!("jn{i}"))).collect();
        Quorum::open(&dirs, "ns1", &JournalFormat::hadoop_3_5(7, "CID-ns1")).unwrap()
    }

    fn marker_batch() -> Vec<u8> {
        let mut records = encode_marker(SegmentMarker::Start, 1);
        records.extend(encode_marker(SegmentMarker::End, 2));
        records
    }

    #[test]
    fn quorum_epoch_bounds() {
        for mask in 0u8..8 {
            for epochs in [[1u64].as_slice(), &[1, 1], &[1, 2], &[2], &[2, 1]] {
                check_epochs(mask, epochs);
            }
            check_ack(mask);
        }
    }

    fn check_epochs(mask: u8, epochs: &[u64]) {
        let scratch = Scratch::new("epochs");
        let quorum = three(&scratch);
        for index in 0..3 {
            let accepting = (mask & (1 << index)) != 0;
            quorum.with_journal_mut(index, |journal| journal.set_accepting(accepting));
        }
        let mut promised = [0u64; 3];
        for &epoch in epochs {
            let result = quorum.new_epoch(Epoch::new(epoch), "ns1");
            let mut successes = 0usize;
            for (index, promised_epoch) in promised.iter_mut().enumerate() {
                let accepting = (mask & (1 << index)) != 0;
                if accepting && epoch > *promised_epoch {
                    successes += 1;
                    *promised_epoch = epoch;
                }
                quorum.with_journal(index, |journal| {
                    assert_eq!(
                        journal.last_promised_epoch(),
                        *promised_epoch,
                        "mask {mask:#b} epoch {epoch}"
                    );
                    assert!(journal.last_writer_epoch() <= journal.last_promised_epoch());
                    assert!(journal.committed_txid() <= journal.highest_txid());
                });
            }
            assert_eq!(
                result.is_ok(),
                successes >= 2,
                "mask {mask:#b} epoch {epoch} successes {successes}"
            );
        }
    }

    fn check_ack(mask: u8) {
        let scratch = Scratch::new("ack");
        let quorum = three(&scratch);
        for index in 0..3 {
            let accepting = (mask & (1 << index)) != 0;
            quorum.with_journal_mut(index, |journal| journal.set_accepting(accepting));
        }
        let live = mask.count_ones() as usize;
        let _ = quorum.new_epoch(Epoch::new(1), "ns1");
        let _ = quorum.start_segment(Epoch::new(1), 1);
        let result = quorum.journal(Epoch::new(1), 1, 1, &marker_batch());
        assert_eq!(result.is_ok(), live >= 2, "mask {mask:#b}");
        for index in 0..3 {
            let up = (mask & (1 << index)) != 0;
            quorum.with_journal(index, |journal| {
                if result.is_ok() && up {
                    assert_eq!(journal.committed_txid(), 2, "mask {mask:#b} node {index}");
                    assert_eq!(journal.highest_txid(), 2);
                } else {
                    assert_eq!(journal.committed_txid(), 0, "mask {mask:#b} node {index}");
                }
            });
        }
        if live >= 2 {
            quorum.new_epoch(Epoch::new(2), "ns1").unwrap();
            let stale = quorum.journal(Epoch::new(1), 1, 3, &encode_marker(SegmentMarker::End, 3));
            assert!(stale.is_err(), "mask {mask:#b}");
            for index in 0..3 {
                quorum.with_journal(index, |journal| {
                    if journal.last_promised_epoch() == 2 {
                        assert_eq!(journal.committed_txid(), 2);
                    }
                });
            }
        }
    }

    #[test]
    fn two_of_three_finalize_a_segment_java_can_parse() {
        let scratch = Scratch::new("final");
        let quorum = three(&scratch);
        quorum.with_journal_mut(0, |journal| journal.set_accepting(false));
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        quorum
            .journal(Epoch::new(1), 1, 1, &marker_batch())
            .unwrap();
        quorum.finalize_segment(Epoch::new(1), 1, 2).unwrap();

        assert_eq!(
            quorum.with_journal(0, |journal| journal.committed_txid()),
            0
        );
        assert_eq!(quorum.with_journal(0, |journal| journal.highest_txid()), 0);
        for index in 1..3 {
            quorum.with_journal(index, |journal| {
                assert_eq!(journal.committed_txid(), 2);
                let path = journal
                    .current_dir()
                    .join("edits_0000000000000000001-0000000000000000002");
                let (layout, ops) = read_segment(&path).unwrap();
                assert_eq!(layout, -67);
                assert_eq!(ops[0].code, OP_START_LOG_SEGMENT);
                assert_eq!(ops[0].txid, 1);
                assert_eq!(ops[1].code, OP_END_LOG_SEGMENT);
                assert_eq!(ops[1].txid, 2);
                let promised =
                    fs::read_to_string(journal.current_dir().join("last-promised-epoch")).unwrap();
                assert_eq!(promised, "1\n");
                let committed = fs::read(journal.current_dir().join("committed-txid")).unwrap();
                assert_eq!(committed, 2i64.to_be_bytes());
            });
        }

        let current = quorum.with_journal(1, |journal| journal.current_dir().to_path_buf());
        drop(quorum);
        let again = Journal::open(
            &scratch.0.join("jn1"),
            "ns1",
            &JournalFormat::hadoop_3_5(7, "CID-ns1"),
        )
        .unwrap();
        assert_eq!(again.last_promised_epoch(), 1);
        assert_eq!(again.last_writer_epoch(), 1);
        assert_eq!(again.committed_txid(), 2);
        assert_eq!(again.highest_txid(), 2);
        java_reads_segment(&current);
        drop(again);
    }

    fn java_reads_segment(current: &std::path::Path) {
        let javac = std::process::Command::new("javac").arg("-version").output();
        let Ok(compiled) = javac else {
            eprintln!("javac is not on PATH; skipped the Java edit-log reader");
            return;
        };
        if !compiled.status.success() {
            eprintln!("javac failed; skipped the Java edit-log reader");
            return;
        }
        let classes = current.parent().unwrap().join("classes");
        fs::create_dir_all(&classes).unwrap();
        let source =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/read_edits/ReadEdits.java");
        let status = std::process::Command::new("javac")
            .arg("-d")
            .arg(&classes)
            .arg(&source)
            .status()
            .unwrap();
        assert!(status.success(), "javac {}", source.display());
        let output = std::process::Command::new("java")
            .arg("-cp")
            .arg(&classes)
            .arg("ReadEdits")
            .arg(current)
            .arg("edits_0000000000000000001-0000000000000000002")
            .output()
            .unwrap();
        let text = String::from_utf8(output.stdout).unwrap();
        assert!(
            output.status.success(),
            "java ReadEdits failed: {} {text}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(text.contains("op 24 1\n"), "{text}");
        assert!(text.contains("op 23 2\n"), "{text}");
        assert!(text.contains("promised 1\n"), "{text}");
        assert!(text.contains("writer 1\n"), "{text}");
        assert!(text.contains("committed 2\n"), "{text}");
        assert!(text.contains("layout -67\n"), "{text}");
    }

    #[test]
    fn an_equal_epoch_does_not_replace_the_promise() {
        let scratch = Scratch::new("equal");
        let quorum = three(&scratch);
        quorum.new_epoch(Epoch::new(4), "ns1").unwrap();
        let err = quorum.new_epoch(Epoch::new(4), "ns1").unwrap_err();
        assert!(matches!(err, HdfsError::Protocol(_)));
        for index in 0..3 {
            assert_eq!(
                quorum.with_journal(index, |journal| journal.last_promised_epoch()),
                4
            );
        }
    }

    #[test]
    fn a_bad_checksum_is_not_committed() {
        let scratch = Scratch::new("bad");
        let quorum = three(&scratch);
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        let mut records = marker_batch();
        let last = records.len() - 1;
        records[last] ^= 0xff;
        assert!(quorum.journal(Epoch::new(1), 1, 1, &records).is_err());
        for index in 0..3 {
            quorum.with_journal(index, |journal| {
                assert_eq!(journal.committed_txid(), 0);
                assert_eq!(journal.highest_txid(), 0);
            });
        }
    }

    #[test]
    fn apply_follows_journal_request() {
        let scratch = Scratch::new("apply");
        let quorum = three(&scratch);
        quorum
            .apply(&JournalRequest::NewEpoch {
                epoch: 1,
                namespace: "ns1".into(),
            })
            .unwrap();
        quorum
            .apply(&JournalRequest::StartSegment { epoch: 1, txid: 1 })
            .unwrap();
        quorum
            .apply(&JournalRequest::Journal {
                epoch: 1,
                segment_txid: 1,
                first_txid: 1,
                records: marker_batch(),
            })
            .unwrap();
        for index in 0..3 {
            assert_eq!(
                quorum.with_journal(index, |journal| journal.committed_txid()),
                2
            );
        }
    }

    #[test]
    fn two_opens_return_the_same_journal() {
        let scratch = Scratch::new("same-arc");
        let edits = scratch.0.join("edits");
        let format = JournalFormat::hadoop_3_5(7, "CID-ns1");
        let first = Journal::open(&edits, "ns1", &format).unwrap();
        let second = Journal::open(&edits, "ns1", &format).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        first.new_epoch(Epoch::new(1), "ns1").unwrap();
        assert!(second.new_epoch(Epoch::new(1), "ns1").is_err());
        assert_eq!(second.last_promised_epoch(), 1);
    }

    #[test]
    fn a_relative_path_and_a_symlink_return_the_same_journal() {
        let scratch = Scratch::new("rel");
        let edits = scratch.0.join("edits");
        let format = JournalFormat::hadoop_3_5(7, "CID-ns1");
        let first = Journal::open(&edits, "ns1", &format).unwrap();
        let via = edits.join("ns1").join("..");
        let second = Journal::open(&via, "ns1", &format).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        let link = scratch.0.join("link");
        std::os::unix::fs::symlink(&edits, &link).unwrap();
        let third = Journal::open(&link, "ns1", &format).unwrap();
        assert!(Arc::ptr_eq(&first, &third));
    }

    #[test]
    fn a_symlinked_current_directory_is_refused() {
        let scratch = Scratch::new("current-link");
        let edits = scratch.0.join("edits");
        let target = scratch.0.join("elsewhere");
        fs::create_dir_all(&target).unwrap();
        fs::write(target.join("block"), b"block-bytes").unwrap();
        let root = edits.join("ns1");
        fs::create_dir_all(&root).unwrap();
        std::os::unix::fs::symlink(&target, root.join("current")).unwrap();
        let err = Journal::open(&edits, "ns1", &JournalFormat::hadoop_3_5(7, "CID-ns1"));
        match err {
            Ok(_) => panic!("a symlinked current directory was opened"),
            Err(err) => assert!(err.to_string().contains("symlink"), "{err}"),
        }
        assert_eq!(fs::read(target.join("block")).unwrap(), b"block-bytes");
    }

    #[test]
    fn a_stale_start_does_not_rename_the_new_writers_segment() {
        let scratch = Scratch::new("stale-start");
        let edits = scratch.0.join("edits");
        let format = JournalFormat::hadoop_3_5(7, "CID-ns1");
        let journal = Journal::open(&edits, "ns1", &format).unwrap();
        journal.new_epoch(Epoch::new(1), "ns1").unwrap();
        journal.start_segment(Epoch::new(1), 1).unwrap();
        journal
            .journal(Epoch::new(1), 1, 1, &encode_marker(SegmentMarker::Start, 1))
            .unwrap();
        journal.new_epoch(Epoch::new(2), "ns1").unwrap();
        journal
            .start_segment_for_rpc(Epoch::new(2), 5, crate::segment::LAYOUT_VERSION)
            .unwrap();
        let segment = journal.current_dir().join(in_progress_name(5));
        assert!(segment.is_file());
        assert!(journal
            .start_segment_for_rpc(Epoch::new(1), 1, crate::segment::LAYOUT_VERSION)
            .is_err());
        assert!(segment.is_file(), "epoch 1 renamed the epoch 2 segment");
        assert!(!journal
            .current_dir()
            .join(format!("{}.stale", in_progress_name(5)))
            .exists());
    }

    #[test]
    fn a_second_open_checks_the_cluster_before_returning_the_handle() {
        let scratch = Scratch::new("cluster");
        let edits = scratch.0.join("edits");
        let first = Journal::open(&edits, "ns1", &JournalFormat::hadoop_3_5(7, "CID-a")).unwrap();
        let err = match Journal::open(&edits, "ns1", &JournalFormat::hadoop_3_5(9, "CID-b")) {
            Ok(_) => panic!("a different cluster received the open journal"),
            Err(err) => err,
        };
        let text = err.to_string();
        assert!(text.contains("CID-a"), "{text}");
        assert_eq!(first.state().cluster_id, "CID-a");
        assert_eq!(first.state().namespace_id, 7);
    }

    #[test]
    fn two_aliases_are_not_two_votes() {
        let scratch = Scratch::new("alias-vote");
        let edits = scratch.0.join("edits");
        let link = scratch.0.join("link");
        fs::create_dir_all(&edits).unwrap();
        std::os::unix::fs::symlink(&edits, &link).unwrap();
        let err = Quorum::open(
            &[edits, link],
            "ns1",
            &JournalFormat::hadoop_3_5(7, "CID-ns1"),
        );
        assert!(
            err.is_err(),
            "two paths to one directory counted as two members"
        );
    }

    #[test]
    fn a_fenced_append_does_not_leave_the_new_writer_at_the_old_epoch() {
        let scratch = Scratch::new("fenced-writer");
        let dir = scratch.0.join("jn0");
        let format = JournalFormat::hadoop_3_5(7, "CID-ns1");
        let quorum = Quorum::open(std::slice::from_ref(&dir), "ns1", &format).unwrap();
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        quorum
            .journal(Epoch::new(1), 1, 1, &encode_marker(SegmentMarker::Start, 1))
            .unwrap();
        quorum.new_epoch(Epoch::new(2), "ns1").unwrap();
        assert!(quorum
            .journal(Epoch::new(1), 1, 2, &encode_marker(SegmentMarker::End, 2))
            .is_err());
        quorum.start_segment(Epoch::new(2), 1).unwrap();
        let writer =
            fs::read_to_string(dir.join("ns1").join("current").join("last-writer-epoch")).unwrap();
        assert_eq!(
            writer.trim(),
            "2",
            "start_segment left last-writer-epoch at {writer:?}"
        );
    }

    #[test]
    fn java_record_lock_and_the_journal_lock_exclude_each_other() {
        let scratch = Scratch::new("java-lock");
        let edits = scratch.0.join("edits");
        let format = JournalFormat::hadoop_3_5(7, "CID-ns1");
        let held = Journal::open(&edits, "ns1", &format).unwrap();
        let lock_path = edits.join("ns1").join("in_use.lock");
        let denied = java_try_lock(&lock_path, false);
        assert_eq!(
            denied.code(),
            Some(2),
            "Java FileChannel.tryLock acquired a lock Rust holds"
        );
        drop(held);

        let mut java = java_try_lock_hold(&lock_path);
        let stdout = java.stdout.as_mut().unwrap();
        let mut buf = [0u8; 7];
        std::io::Read::read_exact(stdout, &mut buf).unwrap();
        assert_eq!(&buf, b"locked\n");
        let err = match Journal::open(&edits, "ns1", &format) {
            Ok(_) => panic!("Rust opened a journal Java had locked"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("locked"),
            "Rust opened a journal Java had locked: {err}"
        );
        let _ = java.kill();
        let _ = java.wait();
    }

    fn java_try_lock(lock_path: &Path, hold: bool) -> std::process::ExitStatus {
        let mut command = java_try_lock_command(lock_path);
        if hold {
            command.arg("hold");
        }
        command.status().unwrap()
    }

    fn java_try_lock_hold(lock_path: &Path) -> std::process::Child {
        java_try_lock_command(lock_path)
            .arg("hold")
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap()
    }

    fn java_try_lock_command(lock_path: &Path) -> std::process::Command {
        let classes = std::env::temp_dir().join(format!("hdfs-jn-trylock-{}", std::process::id()));
        fs::create_dir_all(&classes).unwrap();
        let source = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/try_lock/TryLock.java");
        let compiled = std::process::Command::new("javac")
            .arg("-d")
            .arg(&classes)
            .arg(&source)
            .status()
            .unwrap();
        assert!(compiled.success(), "javac {}", source.display());
        let mut command = std::process::Command::new("java");
        command
            .arg("-cp")
            .arg(&classes)
            .arg("TryLock")
            .arg(lock_path);
        command
    }

    #[test]
    fn opening_refuses_an_unfinished_java_transition() {
        let scratch = Scratch::new("upgrade");
        let root = scratch.0.join("edits").join("ns1");
        fs::create_dir_all(root.join("previous.tmp")).unwrap();
        let opened = Journal::open(
            &scratch.0.join("edits"),
            "ns1",
            &JournalFormat::hadoop_3_5(7, "CID-ns1"),
        );
        assert!(opened.is_err());
        assert!(!root.join("current").join("VERSION").exists());
    }

    #[test]
    fn an_older_layout_is_not_formatted() {
        let scratch = Scratch::new("layout");
        let format = JournalFormat {
            namespace_id: 7,
            cluster_id: "CID-ns1".into(),
            ctime: 0,
            layout_version: -55,
        };
        assert!(Journal::open(&scratch.0.join("edits"), "ns1", &format).is_err());
        assert!(!scratch.0.join("edits").join("ns1").join("current").exists());
    }

    #[test]
    fn new_storage_is_private_and_uses_java_names() {
        let scratch = Scratch::new("mode");
        let journal = Journal::open(
            &scratch.0.join("edits"),
            "ns1",
            &JournalFormat::hadoop_3_5(7, "CID-ns1"),
        )
        .unwrap();
        let mode = fs::metadata(journal.current_dir())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o700);
        let version = fs::read_to_string(journal.current_dir().join("VERSION")).unwrap();
        assert!(version.contains("storageType=JOURNAL_NODE"));
        assert!(!journal.current_dir().join("committed-txid").exists());
    }

    #[test]
    fn duplicate_members_are_rejected() {
        let scratch = Scratch::new("dup");
        let dir = scratch.0.join("edits");
        let err = Quorum::open(
            &[dir.clone(), dir],
            "ns1",
            &JournalFormat::hadoop_3_5(7, "CID-ns1"),
        );
        assert!(err.is_err());
    }

    #[test]
    fn one_unreadable_member_still_forms_a_quorum() {
        let scratch = Scratch::new("partial");
        let good_a = scratch.0.join("a");
        let good_b = scratch.0.join("b");
        let bad = scratch.0.join("bad");
        fs::write(&bad, b"not a directory").unwrap();
        let quorum = Quorum::open(
            &[good_a, bad, good_b],
            "ns1",
            &JournalFormat::hadoop_3_5(7, "CID-ns1"),
        )
        .unwrap();
        assert_eq!(quorum.majority(), 2);
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        quorum
            .journal(Epoch::new(1), 1, 1, &marker_batch())
            .unwrap();
    }

    #[test]
    fn a_divergent_tail_cannot_vote_again() {
        let scratch = Scratch::new("diverge");
        let quorum = three(&scratch);
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        quorum
            .journal(Epoch::new(1), 1, 1, &encode_marker(SegmentMarker::Start, 1))
            .unwrap();
        quorum.with_journal_mut(1, |journal| journal.set_accepting(false));
        quorum.with_journal_mut(2, |journal| journal.set_accepting(false));
        let extra = encode_marker(SegmentMarker::End, 2);
        assert!(quorum.journal(Epoch::new(1), 1, 2, &extra).is_err());
        quorum.with_journal_mut(0, |journal| journal.set_accepting(false));
        quorum.with_journal_mut(1, |journal| journal.set_accepting(true));
        quorum.with_journal_mut(2, |journal| journal.set_accepting(true));
        let other = encode_marker(SegmentMarker::Start, 2);
        quorum.journal(Epoch::new(1), 1, 2, &other).unwrap();
        quorum.with_journal_mut(0, |journal| journal.set_accepting(true));
        quorum.new_epoch(Epoch::new(2), "ns1").unwrap();
        assert!(quorum.with_journal(0, |journal| journal.is_out_of_sync()));
        quorum.start_segment(Epoch::new(2), 1).unwrap();
        let next = encode_marker(SegmentMarker::End, 3);
        quorum.journal(Epoch::new(2), 1, 3, &next).unwrap();
        assert_eq!(
            quorum.with_journal(0, |journal| journal.committed_txid()),
            1
        );
        assert_eq!(
            quorum.with_journal(1, |journal| journal.committed_txid()),
            3
        );
    }

    #[test]
    fn a_stored_batch_can_retry_its_commit() {
        let scratch = Scratch::new("retry");
        let quorum = three(&scratch);
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        for index in 0..3 {
            quorum.with_journal_mut(index, |journal| journal.fail_next_commits(1));
        }
        assert!(quorum
            .journal(Epoch::new(1), 1, 1, &marker_batch())
            .is_err());
        quorum
            .journal(Epoch::new(1), 1, 1, &marker_batch())
            .unwrap();
        assert_eq!(
            quorum.with_journal(0, |journal| journal.committed_txid()),
            2
        );
    }

    #[test]
    fn epoch_zero_and_oversized_values_are_rejected() {
        let scratch = Scratch::new("bounds");
        let quorum = three(&scratch);
        assert!(quorum.start_segment(Epoch::new(0), 1).is_err());
        assert!(quorum.new_epoch(Epoch::new(u64::MAX), "ns1").is_err());
        assert!(quorum.start_segment(Epoch::new(1), 1 << 63).is_err());
    }

    #[test]
    fn finalized_ranges_cannot_overlap() {
        let scratch = Scratch::new("overlap");
        let quorum = three(&scratch);
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        quorum
            .journal(Epoch::new(1), 1, 1, &marker_batch())
            .unwrap();
        quorum.finalize_segment(Epoch::new(1), 1, 2).unwrap();
        assert!(quorum.start_segment(Epoch::new(1), 2).is_err());
        quorum.finalize_segment(Epoch::new(1), 1, 2).unwrap();
        quorum.start_segment(Epoch::new(1), 3).unwrap();
    }

    #[test]
    fn a_lagging_java_watermark_still_opens() {
        let scratch = Scratch::new("watermark");
        let edits = scratch.0.join("edits");
        let journal =
            Journal::open(&edits, "ns1", &JournalFormat::hadoop_3_5(7, "CID-ns1")).unwrap();
        let current = journal.current_dir().to_path_buf();
        drop(journal);
        fs::write(current.join("committed-txid"), 200i64.to_be_bytes()).unwrap();
        let again = Journal::open(&edits, "ns1", &JournalFormat::hadoop_3_5(7, "CID-ns1")).unwrap();
        assert_eq!(again.committed_txid(), 200);
        assert_eq!(again.highest_txid(), 0);
    }

    #[test]
    fn recovery_suffixes_and_padding_do_not_block_a_segment() {
        let scratch = Scratch::new("pad");
        let edits = scratch.0.join("edits");
        let journal =
            Journal::open(&edits, "ns1", &JournalFormat::hadoop_3_5(7, "CID-ns1")).unwrap();
        journal.new_epoch(Epoch::new(1), "ns1").unwrap();
        journal.start_segment(Epoch::new(1), 1).unwrap();
        journal
            .journal(Epoch::new(1), 1, 1, &encode_marker(SegmentMarker::Start, 1))
            .unwrap();
        let current = journal.current_dir().to_path_buf();
        drop(journal);
        let mut bytes = fs::read(current.join("edits_inprogress_0000000000000000001")).unwrap();
        bytes.extend_from_slice(&[0xff, 0xff, 0xff, 0x00]);
        fs::write(current.join("edits_inprogress_0000000000000000001"), &bytes).unwrap();
        fs::write(
            current.join("edits_inprogress_0000000000000000001.empty"),
            &bytes,
        )
        .unwrap();
        let again = Journal::open(&edits, "ns1", &JournalFormat::hadoop_3_5(7, "CID-ns1")).unwrap();
        assert_eq!(again.highest_txid(), 1);
        again.start_segment(Epoch::new(1), 1).unwrap();
        drop(again);
    }

    #[test]
    fn rust_opens_a_journal_java_formatted() {
        let scratch = Scratch::new("java-layout");
        let current = scratch.0.join("edits").join("ns1").join("current");
        fs::create_dir_all(&current).unwrap();
        fs::write(
            current.join("VERSION"),
            "#Mon Dec 08 12:00:00 UTC 2026\n\
             namespaceID=7\n\
             clusterID=CID-ns1\n\
             cTime=0\n\
             layoutVersion=-67\n\
             storageType=JOURNAL_NODE\n",
        )
        .unwrap();
        fs::write(current.join("last-promised-epoch"), "4\n").unwrap();
        fs::write(current.join("last-writer-epoch"), "4\n").unwrap();
        fs::write(current.join("committed-txid"), 9i64.to_be_bytes()).unwrap();
        let mut segment = Vec::new();
        segment.extend_from_slice(&(-67i32).to_be_bytes());
        segment.extend_from_slice(&0i32.to_be_bytes());
        segment.extend(encode_marker(SegmentMarker::Start, 1));
        segment.extend_from_slice(&[0xff, 0xff]);
        fs::write(
            current.join("edits_inprogress_0000000000000000001"),
            &segment,
        )
        .unwrap();
        let journal = Journal::open(
            &scratch.0.join("edits"),
            "ns1",
            &JournalFormat::hadoop_3_5(7, "CID-ns1"),
        )
        .unwrap();
        assert_eq!(journal.last_promised_epoch(), 4);
        assert_eq!(journal.last_writer_epoch(), 4);
        assert_eq!(journal.committed_txid(), 9);
        assert_eq!(journal.highest_txid(), 1);
    }

    #[test]
    fn a_stalled_member_does_not_block_the_majority() {
        let scratch = Scratch::new("stall");
        let quorum = three(&scratch);
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        quorum.set_wait_for_all(false);
        quorum.set_member_stalled(0, true);
        let started = std::time::Instant::now();
        quorum
            .journal(Epoch::new(1), 1, 1, &marker_batch())
            .unwrap();
        assert!(started.elapsed() < std::time::Duration::from_secs(2));
        quorum.set_member_stalled(0, false);
        assert_eq!(
            quorum.with_journal(1, |journal| journal.committed_txid()),
            2
        );
    }

    #[test]
    fn a_duplicate_open_does_not_drop_the_process_lock() {
        if std::env::var_os("HDFS_RS_JN_LOCK_PROBE").is_some() {
            let edits = std::env::var("HDFS_RS_JN_LOCK_DIR").unwrap();
            let opened = Journal::open(
                Path::new(&edits),
                "ns1",
                &JournalFormat::hadoop_3_5(7, "CID-ns1"),
            );
            let expect_locked =
                std::env::var("HDFS_RS_JN_LOCK_EXPECT").ok().as_deref() == Some("locked");
            let matched = if expect_locked {
                opened.is_err()
            } else {
                opened.is_ok()
            };
            std::process::exit(if matched { 0 } else { 2 });
        }
        let scratch = Scratch::new("proclock");
        let edits = scratch.0.join("edits");
        let held = Journal::open(&edits, "ns1", &JournalFormat::hadoop_3_5(7, "CID-ns1")).unwrap();
        let again = Journal::open(&edits, "ns1", &JournalFormat::hadoop_3_5(7, "CID-ns1")).unwrap();
        assert!(Arc::ptr_eq(&held, &again));
        let lock_path = edits.join("ns1").join("in_use.lock");
        let owner = String::from_utf8(
            std::process::Command::new("cat")
                .arg(&lock_path)
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap();
        assert!(
            owner.starts_with(&format!("{}@", std::process::id())),
            "lock file is {owner:?}"
        );
        drop(std::fs::File::open(&lock_path).unwrap());
        let java = java_try_lock(&lock_path, false);
        assert_eq!(
            java.code(),
            Some(2),
            "closing another fd released the open-file-description lock"
        );
        let locked = probe_journal_lock(&edits, "locked");
        assert!(locked.success(), "a second process took the live lock");
        drop(again);
        drop(held);
        let free = probe_journal_lock(&edits, "free");
        assert!(
            free.success(),
            "the lock stayed held after the handle dropped"
        );
    }

    fn probe_journal_lock(edits: &Path, expect: &str) -> std::process::ExitStatus {
        std::process::Command::new(std::env::current_exe().unwrap())
            .arg("quorum::tests::a_duplicate_open_does_not_drop_the_process_lock")
            .arg("--exact")
            .env("HDFS_RS_JN_LOCK_PROBE", "1")
            .env("HDFS_RS_JN_LOCK_EXPECT", expect)
            .env("HDFS_RS_JN_LOCK_DIR", edits)
            .status()
            .unwrap()
    }

    #[test]
    fn a_late_divergent_member_cannot_finalize_its_tail() {
        let scratch = Scratch::new("late");
        let quorum = three(&scratch);
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        quorum
            .journal(Epoch::new(1), 1, 1, &encode_marker(SegmentMarker::Start, 1))
            .unwrap();
        quorum.with_journal_mut(1, |journal| journal.set_accepting(false));
        quorum.with_journal_mut(2, |journal| journal.set_accepting(false));
        assert!(quorum
            .journal(Epoch::new(1), 1, 2, &encode_marker(SegmentMarker::End, 2))
            .is_err());
        quorum.with_journal_mut(1, |journal| journal.set_accepting(true));
        quorum.with_journal_mut(2, |journal| journal.set_accepting(true));
        quorum.set_wait_for_all(false);
        quorum.set_member_stalled(0, true);
        quorum.new_epoch(Epoch::new(2), "ns1").unwrap();
        quorum.set_member_stalled(0, false);
        quorum.with_journal(0, |_| ());
        quorum.start_segment(Epoch::new(2), 1).unwrap();
        let other = encode_marker(SegmentMarker::Start, 2);
        quorum.journal(Epoch::new(2), 1, 2, &other).unwrap();
        assert!(quorum.with_journal(0, |journal| journal.is_out_of_sync()));
        assert_eq!(
            quorum.with_journal(0, |journal| journal.committed_txid()),
            1
        );
        assert_eq!(
            quorum.with_journal(1, |journal| journal.committed_txid()),
            2
        );
    }

    #[test]
    fn a_restart_retries_the_commit_without_start_segment() {
        let scratch = Scratch::new("recommit");
        let edits = scratch.0.join("edits");
        let format = JournalFormat::hadoop_3_5(7, "CID-ns1");
        let journal = Journal::open(&edits, "ns1", &format).unwrap();
        journal.new_epoch(Epoch::new(1), "ns1").unwrap();
        journal.start_segment(Epoch::new(1), 1).unwrap();
        journal
            .journal(Epoch::new(1), 1, 1, &marker_batch())
            .unwrap();
        drop(journal);
        let again = Journal::open(&edits, "ns1", &format).unwrap();
        again.journal(Epoch::new(1), 1, 1, &marker_batch()).unwrap();
        again.note_committed(Epoch::new(1), 2).unwrap();
        assert_eq!(again.committed_txid(), 2);
        assert_eq!(again.highest_txid(), 2);
    }

    #[test]
    fn an_unreadable_identity_does_not_block_the_other_members() {
        let scratch = Scratch::new("identity");
        let hidden = scratch.0.join("hidden");
        fs::create_dir_all(hidden.join("ns1")).unwrap();
        fs::set_permissions(&hidden, fs::Permissions::from_mode(0o000)).unwrap();
        let opened = Quorum::open(
            &[scratch.0.join("a"), hidden.clone(), scratch.0.join("b")],
            "ns1",
            &JournalFormat::hadoop_3_5(7, "CID-ns1"),
        );
        fs::set_permissions(&hidden, fs::Permissions::from_mode(0o700)).unwrap();
        opened.unwrap().new_epoch(Epoch::new(1), "ns1").unwrap();
    }

    fn current_of(dir: &Path) -> PathBuf {
        dir.join("ns1").join("current")
    }

    fn header() -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(-67i32).to_be_bytes());
        bytes.extend_from_slice(&0i32.to_be_bytes());
        bytes
    }

    fn frames_through(n: u64) -> Vec<u8> {
        let mut bytes = header();
        for txid in 1..=n {
            bytes.extend(encode_marker(SegmentMarker::Start, txid));
        }
        bytes
    }

    #[test]
    fn an_out_of_sync_journal_cannot_overwrite_a_committed_prefix() {
        let scratch = Scratch::new("quarantine");
        let dirs: Vec<PathBuf> = (0..3).map(|i| scratch.0.join(format!("jn{i}"))).collect();
        let quorum = Quorum::open(&dirs, "ns1", &JournalFormat::hadoop_3_5(7, "CID-ns1")).unwrap();
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        quorum
            .journal(Epoch::new(1), 1, 1, &encode_marker(SegmentMarker::Start, 1))
            .unwrap();
        quorum.with_journal_mut(1, |journal| journal.set_accepting(false));
        quorum.with_journal_mut(2, |journal| journal.set_accepting(false));
        let mut bad = encode_marker(SegmentMarker::Start, 2);
        bad.extend(encode_marker(SegmentMarker::End, 3));
        assert!(quorum.journal(Epoch::new(1), 1, 2, &bad).is_err());
        quorum.with_journal_mut(0, |journal| journal.set_accepting(false));
        quorum.with_journal_mut(1, |journal| journal.set_accepting(true));
        quorum.with_journal_mut(2, |journal| journal.set_accepting(true));
        quorum
            .journal(Epoch::new(1), 1, 2, &encode_marker(SegmentMarker::End, 2))
            .unwrap();
        quorum.with_journal_mut(0, |journal| journal.set_accepting(true));
        quorum.new_epoch(Epoch::new(2), "ns1").unwrap();
        assert!(quorum.with_journal(0, |journal| journal.is_out_of_sync()));
        let healthy = current_of(&dirs[1]).join(in_progress_name(1));
        let before = fs::read(&healthy).unwrap();
        quorum
            .recover_latest_segment(Epoch::new(2), &|| Ok(()))
            .unwrap();
        let after = fs::read(current_of(&dirs[1]).join(finalized_name(1, 2))).unwrap();
        assert_eq!(before, after);
        let (_layout, ops) =
            read_segment(&current_of(&dirs[1]).join(finalized_name(1, 2))).unwrap();
        assert!(ops
            .iter()
            .any(|op| op.txid == 2 && op.code == OP_END_LOG_SEGMENT));
        assert!(ops.iter().all(|op| op.txid != 3));
    }

    #[test]
    fn a_truncated_finalized_segment_cannot_shorten_intact_copies() {
        let scratch = Scratch::new("truncated");
        let dirs: Vec<PathBuf> = (0..3).map(|i| scratch.0.join(format!("jn{i}"))).collect();
        {
            let quorum =
                Quorum::open(&dirs, "ns1", &JournalFormat::hadoop_3_5(7, "CID-ns1")).unwrap();
            quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
            quorum.start_segment(Epoch::new(1), 1).unwrap();
            let mut batch = encode_marker(SegmentMarker::Start, 1);
            batch.extend(encode_marker(SegmentMarker::End, 2));
            batch.extend(encode_marker(SegmentMarker::Start, 3));
            quorum.journal(Epoch::new(1), 1, 1, &batch).unwrap();
        }
        let intact = fs::read(current_of(&dirs[1]).join(in_progress_name(1))).unwrap();
        let short = intact[..8 + 17 * 2].to_vec();
        let lie = current_of(&dirs[0]).join(finalized_name(1, 3));
        fs::rename(current_of(&dirs[0]).join(in_progress_name(1)), &lie).unwrap();
        let mut file = OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&lie)
            .unwrap();
        file.write_all(&short).unwrap();
        file.sync_all().unwrap();
        fs::write(
            current_of(&dirs[0]).join("committed-txid"),
            2i64.to_be_bytes(),
        )
        .unwrap();
        let quorum = Quorum::open(&dirs, "ns1", &JournalFormat::hadoop_3_5(7, "CID-ns1")).unwrap();
        quorum.new_epoch_settled(Epoch::new(2), "ns1").unwrap();
        quorum
            .recover_latest_segment(Epoch::new(2), &|| Ok(()))
            .unwrap();
        let kept = fs::read(current_of(&dirs[1]).join(finalized_name(1, 3))).unwrap();
        assert_eq!(kept, intact);
        let (_layout, ops) =
            read_segment(&current_of(&dirs[1]).join(finalized_name(1, 3))).unwrap();
        assert!(ops.iter().any(|op| op.txid == 3));
    }

    #[test]
    fn a_shorter_valid_tail_is_not_marked_out_of_sync() {
        let scratch = Scratch::new("lag");
        let dirs: Vec<PathBuf> = (0..3).map(|i| scratch.0.join(format!("jn{i}"))).collect();
        {
            let quorum =
                Quorum::open(&dirs, "ns1", &JournalFormat::hadoop_3_5(7, "CID-ns1")).unwrap();
            quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
            quorum.start_segment(Epoch::new(1), 1).unwrap();
        }
        let full = frames_through(5);
        for (dir, n) in dirs.iter().zip([3u64, 4, 5]) {
            let bytes = frames_through(n);
            assert!(full.starts_with(&bytes));
            fs::write(current_of(dir).join(in_progress_name(1)), &bytes).unwrap();
            fs::write(
                current_of(dir).join("committed-txid"),
                (n as i64).to_be_bytes(),
            )
            .unwrap();
            fs::write(current_of(dir).join("last-writer-epoch"), "1\n").unwrap();
        }
        let quorum = Quorum::open(&dirs, "ns1", &JournalFormat::hadoop_3_5(7, "CID-ns1")).unwrap();
        quorum.new_epoch_settled(Epoch::new(2), "ns1").unwrap();
        for index in 0..3 {
            assert!(
                !quorum.with_journal(index, |journal| journal.is_out_of_sync()),
                "journal {index} was quarantined for a shorter valid tail"
            );
        }
        quorum
            .recover_latest_segment(Epoch::new(2), &|| Ok(()))
            .unwrap();
        quorum.start_segment(Epoch::new(2), 6).unwrap();
    }

    #[test]
    fn a_stalled_member_does_not_block_a_quorum_epoch() {
        let scratch = Scratch::new("stall-phase");
        let quorum = three(&scratch);
        // The phase budget also bounds the epoch promises of the healthy
        // members, which write to disk. A 40 ms budget expired before any
        // journal promised when the machine was busy, and the call failed
        // with "new epoch has 0 of 3 journals". The stalled member stays
        // stalled until the end of the test, so a call that waited on it
        // would still miss the 2 s deadline below.
        quorum.set_phase_timeout(Duration::from_millis(1_000));
        quorum.set_member_stalled(2, true);
        let started = Instant::now();
        quorum.new_epoch_settled(Epoch::new(1), "ns1").unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "settled epoch waited on the stalled member"
        );
        assert_eq!(
            quorum.with_journal(0, |journal| journal.last_promised_epoch()),
            1
        );
        assert_eq!(
            quorum.with_journal(1, |journal| journal.last_promised_epoch()),
            1
        );
        quorum.set_member_stalled(2, false);
    }

    /// C promises after reconciliation. It is not out of sync and was not
    /// admitted, so its longer divergent tail cannot replace A and B.
    #[test]
    fn a_journal_that_missed_reconciliation_cannot_be_elected() {
        let scratch = Scratch::new("late-elect");
        let dirs: Vec<PathBuf> = (0..3).map(|i| scratch.0.join(format!("jn{i}"))).collect();
        let quorum = Quorum::open(&dirs, "ns1", &JournalFormat::hadoop_3_5(7, "CID-ns1")).unwrap();
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        quorum
            .journal(Epoch::new(1), 1, 1, &encode_marker(SegmentMarker::Start, 1))
            .unwrap();
        quorum.with_journal_mut(1, |journal| journal.set_accepting(false));
        quorum.with_journal_mut(2, |journal| journal.set_accepting(false));
        let mut bad = encode_marker(SegmentMarker::Start, 2);
        bad.extend(encode_marker(SegmentMarker::End, 3));
        assert!(quorum.journal(Epoch::new(1), 1, 2, &bad).is_err());
        quorum.with_journal_mut(0, |journal| journal.set_accepting(false));
        quorum.with_journal_mut(1, |journal| journal.set_accepting(true));
        quorum.with_journal_mut(2, |journal| journal.set_accepting(true));
        quorum
            .journal(Epoch::new(1), 1, 2, &encode_marker(SegmentMarker::End, 2))
            .unwrap();
        quorum.with_journal_mut(0, |journal| journal.set_accepting(true));
        let (_layout, late_ops) =
            read_segment(&current_of(&dirs[0]).join(in_progress_name(1))).unwrap();
        assert!(
            late_ops.iter().any(|op| op.txid == 3),
            "the late journal has no divergent tail to elect"
        );

        // Long enough that ranking the two journals that already answered is
        // not lost when the process is busy. Short enough that the stalled
        // journal does not hold the call for the default phase budget.
        quorum.set_phase_timeout(Duration::from_millis(1_000));
        quorum.set_member_stalled(0, true);
        quorum.new_epoch_settled(Epoch::new(2), "ns1").unwrap();
        quorum.set_member_stalled(0, false);
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if quorum.with_journal(0, |journal| journal.last_promised_epoch()) == 2 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the late journal never stored the new epoch"
            );
            thread::sleep(Duration::from_millis(5));
        }
        assert!(!quorum.with_journal(0, |journal| journal.is_out_of_sync()));
        assert!(!quorum.with_journal(0, |journal| journal.is_admitted(2)));
        assert!(quorum.with_journal(1, |journal| journal.is_admitted(2)));

        let healthy = current_of(&dirs[1]).join(in_progress_name(1));
        let before = fs::read(&healthy).unwrap();
        quorum
            .recover_latest_segment(Epoch::new(2), &|| Ok(()))
            .unwrap();
        let after = fs::read(current_of(&dirs[1]).join(finalized_name(1, 2))).unwrap();
        assert_eq!(before, after);
        let (_layout, ops) =
            read_segment(&current_of(&dirs[1]).join(finalized_name(1, 2))).unwrap();
        assert!(ops
            .iter()
            .any(|op| op.txid == 2 && op.code == OP_END_LOG_SEGMENT));
        assert!(ops.iter().all(|op| op.txid != 3));
    }

    /// The epoch is already on A and B. C's history read must not hold the call.
    #[test]
    fn a_stalled_history_read_does_not_block_a_promised_quorum() {
        let scratch = Scratch::new("stall-history");
        let quorum = Arc::new(three(&scratch));
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        // The phase budget also bounds the epoch promises, which write to
        // disk. A 40 ms budget expired before any journal promised when the
        // machine was busy, and the call failed with 0 of 3 journals. The
        // budget only has to be shorter than the wait below: C's history read
        // stays stalled until that wait ends, so a call that waited on it
        // would still miss the deadline.
        let budget = Duration::from_millis(1_000);
        let wait = Duration::from_secs(4);
        quorum.set_phase_timeout(budget);
        quorum.set_history_stalled(2, true);
        let started = Instant::now();
        let (tx, rx) = mpsc::channel();
        let background = Arc::clone(&quorum);
        thread::spawn(move || {
            let result = background.new_epoch_settled(Epoch::new(2), "ns1");
            let _ = tx.send((started.elapsed(), result));
        });
        let message = rx.recv_timeout(wait);
        quorum.set_history_stalled(2, false);
        quorum.with_journal(2, |_| ());
        let (elapsed, result) = message.expect("a stalled history read blocked the epoch");
        result.expect("epoch");
        assert!(
            elapsed < wait,
            "history read held the epoch for {elapsed:?}"
        );
        assert_eq!(
            quorum.with_journal(0, |journal| journal.last_promised_epoch()),
            2
        );
        assert_eq!(
            quorum.with_journal(1, |journal| journal.last_promised_epoch()),
            2
        );
    }

    /// One history read uses up the phase budget. The reread then stalls for
    /// longer than that budget. The epoch call has to return on the time
    /// already spent, not on a second full budget.
    #[test]
    fn a_stalled_history_reread_does_not_block_a_promised_quorum() {
        let scratch = Scratch::new("stall-reread");
        let quorum = Arc::new(three(&scratch));
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        let budget = Duration::from_millis(500);
        quorum.set_phase_timeout(budget);
        quorum.set_history_stalled(2, true);
        quorum.set_history_reread_stalled(true);
        let started = Instant::now();
        let (tx, rx) = mpsc::channel();
        let background = Arc::clone(&quorum);
        thread::spawn(move || {
            let result = background.new_epoch_settled(Epoch::new(2), "ns1");
            let _ = tx.send((started.elapsed(), result));
        });
        // Shorter than the stall, and shorter than a second full budget
        // stacked on the first read (2 * budget = 1000 ms), with enough
        // scheduling slack to stay stable under parallel nextest load.
        let allowed = budget + Duration::from_millis(300);
        let message = rx.recv_timeout(allowed);
        quorum.set_history_stalled(2, false);
        quorum.set_history_reread_stalled(false);
        quorum.with_journal(2, |_| ());
        let _ = rx.recv_timeout(Duration::from_secs(2));
        let quiet = Instant::now() + Duration::from_secs(2);
        while quorum.history_reread_passes() < quorum.history_reread_entered()
            && Instant::now() < quiet
        {
            thread::sleep(Duration::from_millis(1));
        }
        let (elapsed, result) =
            message.expect("the history reread started a new timeout after the deadline");
        result.expect("epoch");
        assert!(
            elapsed < allowed,
            "history reread held the epoch for {elapsed:?}; budget was {budget:?}"
        );
        assert_eq!(
            quorum.with_journal(0, |journal| journal.last_promised_epoch()),
            2
        );
        assert_eq!(
            quorum.with_journal(1, |journal| journal.last_promised_epoch()),
            2
        );
    }

    /// The JournalNodes own the directories. A wrote epoch 1. B persisted
    /// epoch 2 on a majority. A's next append is rejected and the segment
    /// does not gain an epoch-1 edit after that promise.
    #[test]
    fn a_later_epoch_rejects_the_old_writer_on_the_journalnode() {
        let scratch = Scratch::new("jn-fence");
        let dirs: Vec<PathBuf> = (0..3).map(|i| scratch.0.join(format!("jn{i}"))).collect();
        let format = JournalFormat::hadoop_3_5(7, "CID-ns1");
        let journals = Quorum::open(&dirs, "ns1", &format).unwrap();
        journals.new_epoch(Epoch::new(1), "ns1").unwrap();
        journals.start_segment(Epoch::new(1), 1).unwrap();
        let start = encode_marker(SegmentMarker::Start, 1);
        journals.journal(Epoch::new(1), 1, 1, &start).unwrap();
        let before: Vec<_> = (0..3)
            .map(|index| fs::read(current_of(&dirs[index]).join(in_progress_name(1))).unwrap())
            .collect();
        journals.new_epoch_settled(Epoch::new(2), "ns1").unwrap();
        let mut promised = 0usize;
        for dir in &dirs {
            let text =
                fs::read_to_string(current_of(dir).join("last-promised-epoch")).unwrap_or_default();
            if text.trim() == "2" {
                promised += 1;
            }
        }
        assert!(promised >= 2, "epoch 2 is not on a majority");
        assert!(journals
            .journal(Epoch::new(1), 1, 2, &encode_marker(SegmentMarker::End, 2))
            .is_err());
        for (index, dir) in dirs.iter().enumerate() {
            assert_eq!(
                fs::read(current_of(dir).join(in_progress_name(1))).unwrap(),
                before[index]
            );
        }
    }

    /// journal(1) passes the epoch check, another handle persists newEpoch(2),
    /// then the first handle reaches fsync. The shared Journal rejects it.
    #[test]
    fn an_inflight_append_fails_after_another_handle_promises() {
        let scratch = Scratch::new("yield-fence");
        let dirs: Vec<PathBuf> = (0..3).map(|i| scratch.0.join(format!("jn{i}"))).collect();
        let format = JournalFormat::hadoop_3_5(7, "CID-ns1");
        let writer = Quorum::open(&dirs, "ns1", &format).unwrap();
        let other = Quorum::open(&dirs, "ns1", &format).unwrap();
        for index in 0..3 {
            assert!(Arc::ptr_eq(
                &writer.journals[index].journal,
                &other.journals[index].journal
            ));
        }
        writer.new_epoch(Epoch::new(1), "ns1").unwrap();
        writer.start_segment(Epoch::new(1), 1).unwrap();
        let start = encode_marker(SegmentMarker::Start, 1);
        writer.journal(Epoch::new(1), 1, 1, &start).unwrap();
        let before: Vec<_> = (0..3)
            .map(|index| fs::read(current_of(&dirs[index]).join(in_progress_name(1))).unwrap())
            .collect();
        writer.set_yield_before_fsync(true);
        let running = Arc::new(writer);
        let background = Arc::clone(&running);
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let result =
                background.journal(Epoch::new(1), 1, 2, &encode_marker(SegmentMarker::End, 2));
            let _ = tx.send(result);
        });
        let started = Instant::now();
        while running.yields_before_fsync() < 2 {
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "the append did not pass the epoch check"
            );
            thread::sleep(Duration::from_millis(1));
        }
        other.new_epoch_settled(Epoch::new(2), "ns1").unwrap();
        running.set_yield_before_fsync(false);
        let result = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("the append did not finish");
        assert!(result.is_err(), "epoch 1 fsynced after newEpoch(2)");
        let mut promised = 0usize;
        for dir in &dirs {
            let text =
                fs::read_to_string(current_of(dir).join("last-promised-epoch")).unwrap_or_default();
            if text.trim() == "2" {
                promised += 1;
            }
        }
        assert!(promised >= 2, "epoch 2 is not on a majority");
        for (index, dir) in dirs.iter().enumerate() {
            assert_eq!(
                fs::read(current_of(dir).join(in_progress_name(1))).unwrap(),
                before[index]
            );
        }
    }

    /// `unshare --user` is refused inside the gate container. The inner test
    /// still runs anywhere a user namespace is allowed. A refused namespace
    /// is not a failed journal.
    fn run_user_namespace(test: &str, inner_env: &str, dir_env: &str, scratch: &Path) {
        let output = match std::process::Command::new("unshare")
            .args(["--user", "--map-root-user", "--mount"])
            .arg(std::env::current_exe().unwrap())
            .arg(test)
            .arg("--exact")
            .env(inner_env, "1")
            .env(dir_env, scratch)
            .output()
        {
            Ok(output) => output,
            Err(err) => panic!("unshare failed to start: {err}"),
        };
        if output.status.success() {
            return;
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        if namespace_unavailable(&stderr)
            && !stdout.contains("FAILED")
            && !stderr.contains("panicked at")
        {
            eprintln!("skipped {test}: this environment refused a user namespace");
            return;
        }
        panic!(
            "user namespace test {test} failed: status {:?} stdout {stdout} stderr {stderr}",
            output.status.code()
        );
    }

    fn namespace_unavailable(stderr: &str) -> bool {
        let text = stderr.to_ascii_lowercase();
        text.contains("operation not permitted")
            || text.contains("permission denied")
            || (text.contains("unshare") && text.contains("invalid argument"))
    }

    /// Two bind-mount paths of one directory are one Journal. The in-flight
    /// epoch-1 append still fails after the other path persists epoch 2.
    #[test]
    fn two_roots_sharing_current_are_one_journal() {
        if std::env::var_os("HDFS_RS_CURRENT_INNER").is_some() {
            shared_current_inner();
            return;
        }
        let scratch = Scratch::new("shared-current");
        run_user_namespace(
            "quorum::tests::two_roots_sharing_current_are_one_journal",
            "HDFS_RS_CURRENT_INNER",
            "HDFS_RS_CURRENT_DIR",
            &scratch.0,
        );
    }

    fn shared_current_inner() {
        let scratch = PathBuf::from(std::env::var("HDFS_RS_CURRENT_DIR").unwrap());
        let format = JournalFormat::hadoop_3_5(7, "CID-ns1");
        let primary = scratch.join("primary");
        let other = scratch.join("other");
        let first = Journal::open(&primary, "ns1", &format).unwrap();
        let current = other.join("ns1").join("current");
        fs::create_dir_all(&current).unwrap();
        let mounted = std::process::Command::new("mount")
            .args(["--bind"])
            .arg(first.current_dir())
            .arg(&current)
            .status()
            .unwrap();
        assert!(mounted.success(), "bind mount of current failed: {mounted}");
        let second = Journal::open(&other, "ns1", &format).unwrap();
        assert!(
            Arc::ptr_eq(&first, &second),
            "a second root with the same current directory built another Journal"
        );
        first.new_epoch(Epoch::new(1), "ns1").unwrap();
        first.start_segment(Epoch::new(1), 1).unwrap();
        let start = encode_marker(SegmentMarker::Start, 1);
        first.journal(Epoch::new(1), 1, 1, &start).unwrap();
        let before = fs::read(first.current_dir().join(in_progress_name(1))).unwrap();
        second.new_epoch(Epoch::new(2), "ns1").unwrap();
        assert!(first
            .journal(Epoch::new(1), 1, 2, &encode_marker(SegmentMarker::End, 2))
            .is_err());
        assert_eq!(
            fs::read(first.current_dir().join(in_progress_name(1))).unwrap(),
            before
        );
    }

    #[test]
    fn two_bind_mounts_share_one_journal_and_fence_the_old_writer() {
        if std::env::var_os("HDFS_RS_BIND_INNER").is_some() {
            bind_mount_inner();
            return;
        }
        let scratch = Scratch::new("bind");
        run_user_namespace(
            "quorum::tests::two_bind_mounts_share_one_journal_and_fence_the_old_writer",
            "HDFS_RS_BIND_INNER",
            "HDFS_RS_BIND_DIR",
            &scratch.0,
        );
    }

    fn bind_mount_inner() {
        let scratch = PathBuf::from(std::env::var("HDFS_RS_BIND_DIR").unwrap());
        let format = JournalFormat::hadoop_3_5(7, "CID-ns1");
        let mut real = Vec::new();
        let mut alias = Vec::new();
        for index in 0..3 {
            let src = scratch.join(format!("jn{index}"));
            let dst = scratch.join(format!("alias{index}"));
            fs::create_dir_all(&src).unwrap();
            fs::create_dir_all(&dst).unwrap();
            let mounted = std::process::Command::new("mount")
                .args(["--bind"])
                .arg(&src)
                .arg(&dst)
                .status()
                .unwrap();
            assert!(mounted.success(), "bind mount failed: {mounted}");
            real.push(src);
            alias.push(dst);
        }
        let writer = Quorum::open(&real, "ns1", &format).unwrap();
        let other = Quorum::open(&alias, "ns1", &format).unwrap();
        for index in 0..3 {
            assert!(
                Arc::ptr_eq(
                    &writer.journals[index].journal,
                    &other.journals[index].journal
                ),
                "bind-mount path opened a second Journal"
            );
        }
        writer.new_epoch(Epoch::new(1), "ns1").unwrap();
        writer.start_segment(Epoch::new(1), 1).unwrap();
        let start = encode_marker(SegmentMarker::Start, 1);
        writer.journal(Epoch::new(1), 1, 1, &start).unwrap();
        let before: Vec<_> = (0..3)
            .map(|index| fs::read(current_of(&real[index]).join(in_progress_name(1))).unwrap())
            .collect();
        writer.set_yield_before_fsync(true);
        let running = Arc::new(writer);
        let background = Arc::clone(&running);
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let result =
                background.journal(Epoch::new(1), 1, 2, &encode_marker(SegmentMarker::End, 2));
            let _ = tx.send(result);
        });
        let started = Instant::now();
        while running.yields_before_fsync() < 2 {
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "the append did not pass the epoch check"
            );
            thread::sleep(Duration::from_millis(1));
        }
        other.new_epoch_settled(Epoch::new(2), "ns1").unwrap();
        running.set_yield_before_fsync(false);
        let result = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("the append did not finish");
        assert!(result.is_err(), "epoch 1 fsynced after newEpoch(2)");
        let mut promised = 0usize;
        for dir in &real {
            let text =
                fs::read_to_string(current_of(dir).join("last-promised-epoch")).unwrap_or_default();
            if text.trim() == "2" {
                promised += 1;
            }
        }
        assert!(promised >= 2, "epoch 2 is not on a majority");
        for (index, dir) in real.iter().enumerate() {
            assert_eq!(
                fs::read(current_of(dir).join(in_progress_name(1))).unwrap(),
                before[index]
            );
        }
    }

    #[test]
    fn new_epoch_waits_for_a_matching_history() {
        let scratch = Scratch::new("history-majority");
        let quorum = three(&scratch);
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        quorum
            .journal(Epoch::new(1), 1, 1, &encode_marker(SegmentMarker::Start, 1))
            .unwrap();
        quorum.with_journal(0, |journal| {
            journal
                .journal(Epoch::new(1), 1, 2, &encode_marker(SegmentMarker::End, 2))
                .unwrap();
        });
        quorum.with_journal(1, |journal| {
            journal
                .journal(Epoch::new(1), 1, 2, &encode_marker(SegmentMarker::Start, 2))
                .unwrap();
        });
        quorum.with_journal(2, |journal| {
            journal
                .journal(Epoch::new(1), 1, 2, &encode_marker(SegmentMarker::End, 2))
                .unwrap();
        });
        // 0 and 2 match. 1 does not. Stall the second match so the first two
        // answers are the divergent pair. Success before 2 answers would be
        // a quorum the protocol does not have.
        quorum.set_member_stalled(2, true);
        thread::scope(|scope| {
            let worker = scope.spawn(|| quorum.new_epoch(Epoch::new(2), "ns1"));
            thread::sleep(std::time::Duration::from_millis(200));
            assert!(
                !worker.is_finished(),
                "new_epoch returned before the matching journal answered"
            );
            quorum.set_member_stalled(2, false);
            worker.join().unwrap().unwrap();
        });
        assert!(quorum.with_journal(1, |journal| journal.is_out_of_sync()));
        assert!(!quorum.with_journal(0, |journal| journal.is_out_of_sync()));
    }

    /// `checkRequest` persists a higher epoch before the append is considered.
    #[test]
    fn a_higher_write_epoch_is_promised_before_the_append() {
        let scratch = Scratch::new("promise-first");
        let dirs = vec![scratch.0.join("jn0")];
        let format = JournalFormat::hadoop_3_5(7, "CID-ns1");
        let journals = Quorum::open(&dirs, "ns1", &format).unwrap();
        journals.new_epoch(Epoch::new(1), "ns1").unwrap();
        journals.start_segment(Epoch::new(1), 1).unwrap();
        let start = encode_marker(SegmentMarker::Start, 1);
        journals.journal(Epoch::new(1), 1, 1, &start).unwrap();
        let segment = current_of(&dirs[0]).join(in_progress_name(1));
        let before = fs::read(&segment).unwrap();
        assert!(journals
            .journal(Epoch::new(3), 1, 2, &encode_marker(SegmentMarker::End, 2))
            .is_err());
        assert_eq!(
            fs::read_to_string(current_of(&dirs[0]).join("last-promised-epoch"))
                .unwrap()
                .trim(),
            "3"
        );
        assert_eq!(fs::read(&segment).unwrap(), before);
    }
}
