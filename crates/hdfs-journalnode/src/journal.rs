//! One JournalNode directory.
//!
//! The disk owns `last-promised-epoch`, `last-writer-epoch`, `committed-txid`,
//! and the edit segment. A new epoch is stored only when it is strictly
//! greater than the promise already on disk. `journal` appends bytes and
//! `fsync`s them. It does not move `committed-txid`; the quorum does that
//! after a majority has the bytes.

use std::path::Path;

use hdfs_proto::HdfsError;

use crate::epoch::Epoch;
use crate::segment::{self, OpenSegment};
use crate::storage::{self, JournalFormat, StoragePaths};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalState {
    pub journal_id: String,
    pub layout_version: i32,
    pub namespace_id: i32,
    pub cluster_id: String,
    pub last_promised_epoch: u64,
    pub last_writer_epoch: u64,
    pub committed_txid: u64,
    pub highest_txid: u64,
}

pub struct Journal {
    journal_id: String,
    paths: StoragePaths,
    format: JournalFormat,
    last_promised: u64,
    last_writer: u64,
    committed: u64,
    highest: u64,
    segment: Option<OpenSegment>,
    accepting: bool,
}

impl Journal {
    pub fn open(
        edits_dir: &Path,
        journal_id: &str,
        format: &JournalFormat,
    ) -> Result<Self, HdfsError> {
        let (paths, format) = storage::open_storage(edits_dir, journal_id, format)?;
        let last_promised = storage::load_long(&paths.current.join("last-promised-epoch"))?;
        let last_writer = storage::load_long(&paths.current.join("last-writer-epoch"))?;
        let committed = storage::load_long(&paths.current.join("committed-txid"))?;
        let highest = highest_txid(&paths.current)?;
        if committed > highest {
            return Err(HdfsError::Protocol(format!(
                "{} committed-txid {committed} is past the last stored txid {highest}",
                paths.current.display()
            )));
        }
        if last_writer > last_promised {
            return Err(HdfsError::Protocol(format!(
                "{} last-writer-epoch {last_writer} is above last-promised-epoch {last_promised}",
                paths.current.display()
            )));
        }
        Ok(Self {
            journal_id: journal_id.to_string(),
            paths,
            format,
            last_promised,
            last_writer,
            committed,
            highest,
            segment: None,
            accepting: true,
        })
    }

    #[must_use]
    pub fn state(&self) -> JournalState {
        JournalState {
            journal_id: self.journal_id.clone(),
            layout_version: self.format.layout_version,
            namespace_id: self.format.namespace_id,
            cluster_id: self.format.cluster_id.clone(),
            last_promised_epoch: self.last_promised,
            last_writer_epoch: self.last_writer,
            committed_txid: self.committed,
            highest_txid: self.highest,
        }
    }

    #[must_use]
    pub fn last_promised_epoch(&self) -> u64 {
        self.last_promised
    }

    #[must_use]
    pub fn last_writer_epoch(&self) -> u64 {
        self.last_writer
    }

    #[must_use]
    pub fn committed_txid(&self) -> u64 {
        self.committed
    }

    #[must_use]
    pub fn highest_txid(&self) -> u64 {
        self.highest
    }

    #[must_use]
    pub fn current_dir(&self) -> &Path {
        &self.paths.current
    }

    /// Test hook. A journal that is not accepting fails every mutation and
    /// leaves the disk alone, which is how a quorum test takes one node down.
    #[cfg(test)]
    pub(crate) fn set_accepting(&mut self, accepting: bool) {
        self.accepting = accepting;
    }

    pub fn new_epoch(&mut self, epoch: Epoch, namespace: &str) -> Result<(), HdfsError> {
        self.ensure_accepting()?;
        self.ensure_namespace(namespace)?;
        if !epoch.fences(Epoch::new(self.last_promised)) {
            return Err(HdfsError::StaleEpoch {
                offered: epoch.get(),
                current: self.last_promised,
            });
        }
        let path = self.paths.current.join("last-promised-epoch");
        storage::store_long(&path, epoch.get())?;
        self.last_promised = epoch.get();
        self.segment = None;
        Ok(())
    }

    pub fn start_segment(&mut self, epoch: Epoch, txid: u64) -> Result<(), HdfsError> {
        self.ensure_accepting()?;
        self.ensure_writer(epoch)?;
        if txid == 0 {
            return Err(HdfsError::InvalidArgument(
                "segment txid must be at least 1".into(),
            ));
        }
        if let Some(segment) = &self.segment {
            if segment.start_txid() == txid {
                return Ok(());
            }
            return Err(HdfsError::InvalidArgument(format!(
                "journal is writing segment {}, not {txid}",
                segment.start_txid()
            )));
        }
        if in_progress_conflict(&self.paths.current, txid)? {
            return Err(HdfsError::InvalidArgument(format!(
                "another in-progress segment is already in {}",
                self.paths.current.display()
            )));
        }
        if finalized_covers(&self.paths.current, txid)? {
            return Err(HdfsError::AlreadyExists(format!(
                "finalized segment starting at {txid}"
            )));
        }
        if self.last_writer != epoch.get() {
            let path = self.paths.current.join("last-writer-epoch");
            storage::store_long(&path, epoch.get())?;
            self.last_writer = epoch.get();
        }
        let in_progress = self.paths.current.join(segment::in_progress_name(txid));
        let segment = if in_progress.is_file() {
            let segment =
                OpenSegment::resume(&self.paths.current, txid, self.format.layout_version)?;
            self.highest = self.highest.max(segment.next_txid().saturating_sub(1));
            segment
        } else {
            OpenSegment::create(&self.paths.current, txid, self.format.layout_version)?
        };
        self.segment = Some(segment);
        Ok(())
    }

    pub fn journal(
        &mut self,
        epoch: Epoch,
        segment_txid: u64,
        first_txid: u64,
        records: &[u8],
    ) -> Result<u64, HdfsError> {
        self.ensure_accepting()?;
        self.ensure_current_writer(epoch)?;
        let segment = self
            .segment
            .as_mut()
            .ok_or_else(|| HdfsError::InvalidArgument("journal has no open segment".into()))?;
        if segment.start_txid() != segment_txid {
            return Err(HdfsError::InvalidArgument(format!(
                "open segment is {}, writer sent {segment_txid}",
                segment.start_txid()
            )));
        }
        let last = segment.append(records, first_txid)?;
        self.highest = self.highest.max(last);
        Ok(last)
    }

    /// Record a commit the quorum has already reached. Refuses a txid this
    /// journal has not stored, and never moves `committed-txid` backward.
    pub fn note_committed(&mut self, epoch: Epoch, txid: u64) -> Result<(), HdfsError> {
        self.ensure_accepting()?;
        self.ensure_current_writer(epoch)?;
        if txid > self.highest {
            return Err(HdfsError::InvalidArgument(format!(
                "cannot commit txid {txid}; this journal has stored through {}",
                self.highest
            )));
        }
        if txid <= self.committed {
            return Ok(());
        }
        let path = self.paths.current.join("committed-txid");
        storage::store_long(&path, txid)?;
        self.committed = txid;
        Ok(())
    }

    pub fn finalize_segment(
        &mut self,
        epoch: Epoch,
        start_txid: u64,
        end_txid: u64,
    ) -> Result<(), HdfsError> {
        self.ensure_accepting()?;
        self.ensure_current_writer(epoch)?;
        let Some(segment) = self.segment.as_ref() else {
            return Err(HdfsError::InvalidArgument(
                "journal has no open segment to finalize".into(),
            ));
        };
        if segment.start_txid() != start_txid {
            return Err(HdfsError::InvalidArgument(format!(
                "open segment is {}, finalize asked for {start_txid}",
                segment.start_txid()
            )));
        }
        let segment = self.segment.take().expect("segment was just checked");
        match segment.finalize(end_txid) {
            Ok(()) => Ok(()),
            Err(err) => {
                if let Ok(resumed) =
                    OpenSegment::resume(&self.paths.current, start_txid, self.format.layout_version)
                {
                    self.segment = Some(resumed);
                }
                Err(err)
            }
        }
    }

    fn ensure_accepting(&self) -> Result<(), HdfsError> {
        if self.accepting {
            Ok(())
        } else {
            Err(HdfsError::Protocol("journal is not accepting".into()))
        }
    }

    fn ensure_namespace(&self, namespace: &str) -> Result<(), HdfsError> {
        if namespace == self.journal_id {
            Ok(())
        } else {
            Err(HdfsError::InvalidArgument(format!(
                "namespace {namespace} does not match journal {}",
                self.journal_id
            )))
        }
    }

    fn ensure_writer(&self, epoch: Epoch) -> Result<(), HdfsError> {
        if epoch.get() != self.last_promised {
            return Err(HdfsError::StaleEpoch {
                offered: epoch.get(),
                current: self.last_promised,
            });
        }
        Ok(())
    }

    fn ensure_current_writer(&self, epoch: Epoch) -> Result<(), HdfsError> {
        self.ensure_writer(epoch)?;
        if epoch.get() != self.last_writer {
            return Err(HdfsError::StaleEpoch {
                offered: epoch.get(),
                current: self.last_writer,
            });
        }
        Ok(())
    }
}

fn highest_txid(current: &Path) -> Result<u64, HdfsError> {
    let mut highest = 0u64;
    let entries = std::fs::read_dir(current).map_err(|err| storage::io_err(current, &err))?;
    for entry in entries {
        let entry = entry.map_err(|err| storage::io_err(current, &err))?;
        if !entry
            .file_type()
            .map(|kind| kind.is_file())
            .unwrap_or(false)
        {
            continue;
        }
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with("edits_") {
            continue;
        }
        let (_layout, ops) = segment::read_segment(&entry.path())?;
        if let Some(op) = ops.last() {
            highest = highest.max(op.txid);
        }
    }
    Ok(highest)
}

fn in_progress_conflict(current: &Path, txid: u64) -> Result<bool, HdfsError> {
    let wanted = segment::in_progress_name(txid);
    let entries = std::fs::read_dir(current).map_err(|err| storage::io_err(current, &err))?;
    for entry in entries {
        let entry = entry.map_err(|err| storage::io_err(current, &err))?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("edits_inprogress_") && name != wanted {
            return Ok(true);
        }
    }
    Ok(false)
}

fn finalized_covers(current: &Path, start_txid: u64) -> Result<bool, HdfsError> {
    let prefix = format!("edits_{start_txid:019}-");
    let entries = std::fs::read_dir(current).map_err(|err| storage::io_err(current, &err))?;
    for entry in entries {
        let entry = entry.map_err(|err| storage::io_err(current, &err))?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with(&prefix) {
            return Ok(true);
        }
    }
    Ok(false)
}
