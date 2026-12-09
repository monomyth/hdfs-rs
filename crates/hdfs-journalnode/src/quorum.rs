//! Quorum over JournalNode disks.
//!
//! Each [`Journal`](crate::Journal) owns its own epoch and segment. This type
//! owns the decision to acknowledge. `new_epoch` and `journal` succeed only
//! when a majority of the journals accept. For three journals that majority
//! is two. `committed-txid` is advanced only on journals that stored the
//! batch, and only after that majority exists. One journal can be down.

use std::path::Path;

use hdfs_proto::{HdfsError, JournalRequest};

use crate::epoch::Epoch;
use crate::journal::Journal;
use crate::storage::JournalFormat;

pub struct Quorum {
    journals: Vec<Journal>,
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
        let mut journals = Vec::with_capacity(edits_dirs.len());
        for dir in edits_dirs {
            journals.push(Journal::open(dir.as_ref(), journal_id, format)?);
        }
        Ok(Self { journals })
    }

    #[must_use]
    pub fn majority(&self) -> usize {
        self.journals.len() / 2 + 1
    }

    #[must_use]
    pub fn journals(&self) -> &[Journal] {
        &self.journals
    }

    #[cfg(test)]
    pub(crate) fn journals_mut(&mut self) -> &mut [Journal] {
        &mut self.journals
    }

    pub fn new_epoch(&mut self, epoch: Epoch, namespace: &str) -> Result<(), HdfsError> {
        let what = format!("new epoch {}", epoch.get());
        self.at_majority(&what, |journal| journal.new_epoch(epoch, namespace))
    }

    pub fn start_segment(&mut self, epoch: Epoch, txid: u64) -> Result<(), HdfsError> {
        let what = format!("start segment {txid} at epoch {}", epoch.get());
        self.at_majority(&what, |journal| journal.start_segment(epoch, txid))
    }

    /// Append `records` and acknowledge them only after a majority has them
    /// on disk and has stored that txid as `committed-txid`.
    pub fn journal(
        &mut self,
        epoch: Epoch,
        segment_txid: u64,
        first_txid: u64,
        records: &[u8],
    ) -> Result<(), HdfsError> {
        let mut stored = Vec::new();
        let mut agreed: Option<u64> = None;
        for (index, journal) in self.journals.iter_mut().enumerate() {
            if let Ok(last) = journal.journal(epoch, segment_txid, first_txid, records) {
                if agreed.is_some_and(|previous| previous != last) {
                    return Err(HdfsError::Protocol(
                        "journals stored different transaction ids for one batch".into(),
                    ));
                }
                agreed = Some(last);
                stored.push(index);
            }
        }
        let need = self.majority();
        let total = self.journals.len();
        if stored.len() < need {
            return Err(HdfsError::Protocol(format!(
                "journal txid {first_txid} at epoch {} has {} of {total} journals; need {need}",
                epoch.get(),
                stored.len()
            )));
        }
        let last = agreed.expect("a majority stored the batch");
        let mut committed_on = 0usize;
        for index in &stored {
            if self.journals[*index].note_committed(epoch, last).is_ok() {
                committed_on += 1;
            }
        }
        if committed_on < need {
            return Err(HdfsError::Protocol(format!(
                "commit txid {last} has {committed_on} of {total} journals; need {need}"
            )));
        }
        Ok(())
    }

    pub fn finalize_segment(
        &mut self,
        epoch: Epoch,
        start_txid: u64,
        end_txid: u64,
    ) -> Result<(), HdfsError> {
        let what = format!("finalize segment {start_txid}-{end_txid}");
        self.at_majority(&what, |journal| {
            journal.finalize_segment(epoch, start_txid, end_txid)
        })
    }

    pub fn apply(&mut self, request: &JournalRequest) -> Result<(), HdfsError> {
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
                if self
                    .journals
                    .iter()
                    .any(|journal| journal.state().journal_id == *namespace)
                {
                    Ok(())
                } else {
                    Err(HdfsError::InvalidArgument(format!(
                        "namespace {namespace} does not match this quorum"
                    )))
                }
            }
        }
    }

    fn at_majority(
        &mut self,
        what: &str,
        mut op: impl FnMut(&mut Journal) -> Result<(), HdfsError>,
    ) -> Result<(), HdfsError> {
        let mut ok = 0usize;
        for journal in &mut self.journals {
            if op(journal).is_ok() {
                ok += 1;
            }
        }
        let need = self.journals.len() / 2 + 1;
        if ok < need {
            Err(HdfsError::Protocol(format!(
                "{what} has {ok} of {} journals; need {need}",
                self.journals.len()
            )))
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::segment::{
        encode_marker, read_segment, SegmentMarker, OP_END_LOG_SEGMENT, OP_START_LOG_SEGMENT,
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
        let mut quorum = three(&scratch);
        for (index, journal) in quorum.journals_mut().iter_mut().enumerate() {
            journal.set_accepting((mask & (1 << index)) != 0);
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
                let journal = &quorum.journals()[index];
                assert_eq!(
                    journal.last_promised_epoch(),
                    *promised_epoch,
                    "mask {mask:#b} epoch {epoch}"
                );
                assert!(journal.last_writer_epoch() <= journal.last_promised_epoch());
                assert!(journal.committed_txid() <= journal.highest_txid());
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
        let mut quorum = three(&scratch);
        for (index, journal) in quorum.journals_mut().iter_mut().enumerate() {
            journal.set_accepting((mask & (1 << index)) != 0);
        }
        let live = mask.count_ones() as usize;
        let _ = quorum.new_epoch(Epoch::new(1), "ns1");
        let _ = quorum.start_segment(Epoch::new(1), 1);
        let result = quorum.journal(Epoch::new(1), 1, 1, &marker_batch());
        assert_eq!(result.is_ok(), live >= 2, "mask {mask:#b}");
        for (index, journal) in quorum.journals().iter().enumerate() {
            let up = (mask & (1 << index)) != 0;
            if result.is_ok() && up {
                assert_eq!(journal.committed_txid(), 2, "mask {mask:#b} node {index}");
                assert_eq!(journal.highest_txid(), 2);
            } else {
                assert_eq!(journal.committed_txid(), 0, "mask {mask:#b} node {index}");
            }
        }
        if live >= 2 {
            quorum.new_epoch(Epoch::new(2), "ns1").unwrap();
            let stale = quorum.journal(Epoch::new(1), 1, 3, &encode_marker(SegmentMarker::End, 3));
            assert!(stale.is_err(), "mask {mask:#b}");
            for journal in quorum.journals() {
                if journal.last_promised_epoch() == 2 {
                    assert_eq!(journal.committed_txid(), 2);
                }
            }
        }
    }

    #[test]
    fn two_of_three_finalize_a_segment_java_can_parse() {
        let scratch = Scratch::new("final");
        let mut quorum = three(&scratch);
        quorum.journals_mut()[0].set_accepting(false);
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        quorum
            .journal(Epoch::new(1), 1, 1, &marker_batch())
            .unwrap();
        quorum.finalize_segment(Epoch::new(1), 1, 2).unwrap();

        assert_eq!(quorum.journals()[0].committed_txid(), 0);
        assert_eq!(quorum.journals()[0].highest_txid(), 0);
        for journal in quorum.journals().iter().skip(1) {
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
            let committed =
                fs::read_to_string(journal.current_dir().join("committed-txid")).unwrap();
            assert_eq!(committed, "2\n");
        }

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
        java_reads_segment(again.current_dir());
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
        let mut quorum = three(&scratch);
        quorum.new_epoch(Epoch::new(4), "ns1").unwrap();
        let err = quorum.new_epoch(Epoch::new(4), "ns1").unwrap_err();
        assert!(matches!(err, HdfsError::Protocol(_)));
        for journal in quorum.journals() {
            assert_eq!(journal.last_promised_epoch(), 4);
        }
    }

    #[test]
    fn a_bad_checksum_is_not_committed() {
        let scratch = Scratch::new("bad");
        let mut quorum = three(&scratch);
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        let mut records = marker_batch();
        let last = records.len() - 1;
        records[last] ^= 0xff;
        assert!(quorum.journal(Epoch::new(1), 1, 1, &records).is_err());
        for journal in quorum.journals() {
            assert_eq!(journal.committed_txid(), 0);
            assert_eq!(journal.highest_txid(), 0);
        }
    }

    #[test]
    fn apply_follows_journal_request() {
        let scratch = Scratch::new("apply");
        let mut quorum = three(&scratch);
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
        assert!(quorum
            .journals()
            .iter()
            .all(|journal| journal.committed_txid() == 2));
    }
}
