//! Quorum over JournalNode disks.
//!
//! Each [`Journal`](crate::Journal) owns its own epoch and segment. This type
//! owns the decision to acknowledge. `new_epoch` and `journal` succeed only
//! when a majority of the journals accept. For three journals that majority
//! is two. `committed-txid` is advanced only on journals that stored the
//! batch, and only after that majority exists. One journal can be down.

use std::collections::{BTreeMap, HashSet};
use std::os::unix::fs::MetadataExt;
use std::path::Path;
#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;

use hdfs_proto::{HdfsError, JournalRequest};

use crate::epoch::Epoch;
use crate::journal::Journal;
use crate::storage::{self, JournalFormat};

struct Member {
    journal: Arc<Journal>,
    #[cfg(test)]
    stalled: Arc<AtomicBool>,
}

pub struct Quorum {
    members: usize,
    journals: Vec<Member>,
    /// Directory whose edit bytes are the history a member must match or prefix
    /// before it can resume, append, or finalize for the current epoch.
    authority: Mutex<Option<usize>>,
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
                    journals.push(Member {
                        journal,
                        #[cfg(test)]
                        stalled,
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
            #[cfg(test)]
            wait_for_all: AtomicBool::new(true),
        })
    }

    /// Majority of the configured membership, including journals that did not open.
    #[must_use]
    pub fn majority(&self) -> usize {
        self.members / 2 + 1
    }

    pub fn new_epoch(&self, epoch: Epoch, namespace: &str) -> Result<(), HdfsError> {
        let namespace = namespace.to_string();
        // Stop once one history is a majority of the quorum. Two different
        // histories are not that majority, so the call keeps reading until
        // the matching journal answers or every member has answered.
        let results = self.drive_for_history(move |journal| journal.new_epoch(epoch, &namespace));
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
        self.require_majority("start segment", &results)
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
        let results = self.drive(move |journal| {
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
            let journal = &self.journals[*index].journal;
            let result = if journal.is_out_of_sync() {
                Err(HdfsError::Protocol("journal is out of sync".into()))
            } else {
                journal.note_committed(epoch, last)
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

    #[cfg(test)]
    pub(crate) fn with_journal<T>(&self, index: usize, f: impl FnOnce(&Journal) -> T) -> T {
        f(&self.journals[index].journal)
    }

    #[cfg(test)]
    pub(crate) fn with_journal_mut<T>(&self, index: usize, f: impl FnOnce(&Journal) -> T) -> T {
        f(&self.journals[index].journal)
    }

    #[cfg(test)]
    pub(crate) fn set_member_stalled(&self, index: usize, stalled: bool) {
        self.journals[index]
            .stalled
            .store(stalled, Ordering::SeqCst);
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
            let cause = results.iter().find_map(|(_, result)| match result {
                Err(err) => Some(err.to_string()),
                Ok(_) => None,
            });
            Err(HdfsError::Protocol(format!(
                "{what} has {ok} of {} journals; need {need}{}",
                self.members,
                cause.map(|text| format!("; {text}")).unwrap_or_default()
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
        let mut groups: BTreeMap<(u64, u32), Vec<usize>> = BTreeMap::new();
        for index in indexes {
            let history = self.journals[*index].journal.history()?;
            groups.entry(history).or_default().push(*index);
        }
        let Some(authority) = groups
            .iter()
            .max_by_key(|(_, members)| members.len())
            .map(|(history, members)| (*history, members.clone()))
        else {
            return Ok(());
        };
        if authority.1.len() < self.majority() {
            for index in indexes {
                self.journals[*index].journal.mark_out_of_sync()?;
            }
            return Err(HdfsError::Protocol(
                "new epoch histories do not contain a majority".into(),
            ));
        }
        let authority_index = authority.1[0];
        *self.authority.lock().unwrap_or_else(|err| err.into_inner()) = Some(authority_index);
        let authority_journal = &self.journals[authority_index].journal;
        for index in &authority.1 {
            self.journals[*index].journal.admit(epoch);
        }
        for (history, members) in &groups {
            if members.len() == authority.1.len() && *history == authority.0 {
                continue;
            }
            for index in members {
                let prefix = {
                    let (len, _) = authority_journal.history()?;
                    history.0 <= len && authority_journal.prefix_crc(history.0)? == history.1
                };
                let journal = &self.journals[*index].journal;
                if prefix {
                    journal.admit(epoch);
                } else {
                    journal.mark_out_of_sync()?;
                }
            }
        }
        Ok(())
    }

    #[cfg(test)]
    fn set_yield_before_fsync(&self, pause: bool) {
        for member in &self.journals {
            member.journal.set_yield_before_fsync(pause);
        }
    }

    #[cfg(test)]
    fn yields_before_fsync(&self) -> usize {
        self.journals
            .iter()
            .map(|member| member.journal.yields_before_fsync())
            .sum()
    }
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
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use super::*;
    use crate::segment::{
        encode_marker, in_progress_name, read_segment, SegmentMarker, OP_END_LOG_SEGMENT,
        OP_START_LOG_SEGMENT,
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
        // `Journal.startLogSegment` refuses a file that already holds a later
        // transaction. The next segment starts at 3. Node 0 is out of sync.
        assert!(quorum.start_segment(Epoch::new(2), 1).is_err());
        quorum.start_segment(Epoch::new(2), 3).unwrap();
        let next = encode_marker(SegmentMarker::End, 3);
        quorum.journal(Epoch::new(2), 3, 3, &next).unwrap();
        assert_eq!(
            quorum.with_journal(0, |journal| journal.committed_txid()),
            1
        );
        assert_eq!(
            quorum.with_journal(1, |journal| journal.committed_txid()),
            3
        );
        assert_eq!(
            quorum.with_journal(2, |journal| journal.committed_txid()),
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
        // Node 0 stored a divergent tx 2, so `startLogSegment` refuses it.
        // The other two have exactly tx 1, so Java truncates and restarts.
        quorum.start_segment(Epoch::new(2), 1).unwrap();
        let other = encode_marker(SegmentMarker::End, 1);
        quorum.journal(Epoch::new(2), 1, 1, &other).unwrap();
        assert!(quorum.with_journal(0, |journal| journal.is_out_of_sync()));
        assert_eq!(
            quorum.with_journal(0, |journal| journal.committed_txid()),
            1
        );
        assert_eq!(
            quorum.with_journal(1, |journal| journal.committed_txid()),
            1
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
    fn start_segment_on_a_short_name_deletes_the_paxos_decision_first() {
        let scratch = Scratch::new("short-paxos");
        let edits = scratch.0.join("edits");
        let format = JournalFormat::hadoop_3_5(7, "CID-ns1");
        let quorum = Quorum::open(std::slice::from_ref(&edits), "ns1", &format).unwrap();
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        let current = quorum.with_journal(0, |journal| journal.current_dir());
        let mut body = crate::segment::header_bytes(crate::segment::LAYOUT_VERSION);
        body.extend(encode_marker(SegmentMarker::Start, 1));
        fs::write(current.join("edits_inprogress_1"), &body).unwrap();
        fs::create_dir_all(current.join("paxos")).unwrap();
        fs::write(current.join("paxos").join("1"), b"decision").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        assert!(
            !current.join("paxos").join("1").exists(),
            "paxos/1 remained after the short in-progress file was truncated"
        );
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
        other.new_epoch(Epoch::new(2), "ns1").unwrap();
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

    #[test]
    fn two_roots_sharing_current_are_one_journal() {
        if std::env::var_os("HDFS_RS_CURRENT_INNER").is_some() {
            shared_current_inner();
            return;
        }
        let scratch = Scratch::new("shared-current");
        let status = std::process::Command::new("unshare")
            .args(["--user", "--map-root-user", "--mount"])
            .arg(std::env::current_exe().unwrap())
            .arg("quorum::tests::two_roots_sharing_current_are_one_journal")
            .arg("--exact")
            .env("HDFS_RS_CURRENT_INNER", "1")
            .env("HDFS_RS_CURRENT_DIR", &scratch.0)
            .status()
            .unwrap();
        assert!(status.success(), "shared current test failed: {status}");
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
        let status = std::process::Command::new("unshare")
            .args(["--user", "--map-root-user", "--mount"])
            .arg(std::env::current_exe().unwrap())
            .arg("quorum::tests::two_bind_mounts_share_one_journal_and_fence_the_old_writer")
            .arg("--exact")
            .env("HDFS_RS_BIND_INNER", "1")
            .env("HDFS_RS_BIND_DIR", &scratch.0)
            .status()
            .unwrap();
        assert!(status.success(), "bind-mount journal test failed: {status}");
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
        other.new_epoch(Epoch::new(2), "ns1").unwrap();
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
}
