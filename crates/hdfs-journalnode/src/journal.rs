//! One JournalNode directory.
//!
//! The disk owns `last-promised-epoch`, `last-writer-epoch`, `committed-txid`,
//! and the edit segment. A new epoch is stored only when it is strictly
//! greater than the promise already on disk. `journal` appends bytes and
//! `fsync`s them. It does not move `committed-txid`; the quorum does that
//! after a majority has the bytes.

use std::collections::HashMap;
use std::fs::{self, File};
use std::os::fd::OwnedFd;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use rustix::fs::{fstat, mkdirat, open, openat, statat, AtFlags, Mode, OFlags};

use hdfs_proto::HdfsError;

use crate::epoch::Epoch;
use crate::segment::{self, AppendFate, OpenSegment};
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

struct JournalCore {
    journal_id: String,
    paths: StoragePaths,
    format: JournalFormat,
    last_promised: u64,
    last_writer: u64,
    committed: Option<u64>,
    highest: u64,
    segment: Option<OpenSegment>,
    /// `FileJournalManager.currentInProgress`. Purge excludes this file.
    /// Aborting the stream does not clear it. Only finalizing this txid does.
    current_in_progress: Option<u64>,
    accepting: bool,
    out_of_sync: bool,
    admitted_epoch: Option<u64>,
    stalled: Arc<AtomicBool>,
    history_stalled: Arc<AtomicBool>,
    fail_commits: u32,
    /// Open `committed-txid` handle. Hadoop `BestEffortLongFile` keeps this
    /// for the journal's life and `pwrite`s eight bytes at offset 0.
    committed_file: Option<File>,
    /// Modification stamp of current/ at the last getJournaledEdits rescan.
    /// None until the first one.
    highest_scan_stamp: Option<(i64, i64)>,
    /// Txids written by this process. `getJournaledEdits` serves only this
    /// cache. A restart starts empty, which is Java's `JournaledEditsCache`.
    cached_from: Option<u64>,
    cached_through: u64,
}

/// One journal directory in this process, keyed by `(st_dev, st_ino)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct JournalId {
    dev: u64,
    ino: u64,
}

fn registry() -> &'static Mutex<HashMap<JournalId, Weak<Journal>>> {
    static JOURNALS: OnceLock<Mutex<HashMap<JournalId, Weak<Journal>>>> = OnceLock::new();
    JOURNALS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub(crate) fn install_registry() {
    let _ = registry();
}

fn id_of(fd: &OwnedFd) -> Result<JournalId, HdfsError> {
    let stat = fstat(fd).map_err(|err| {
        HdfsError::Protocol(format!(
            "cannot fstat a journal directory: {}",
            std::io::Error::from(err)
        ))
    })?;
    Ok(JournalId {
        dev: stat.st_dev,
        ino: stat.st_ino,
    })
}

fn live(map: &mut HashMap<JournalId, Weak<Journal>>, id: JournalId) -> Option<Arc<Journal>> {
    let alive = map.get(&id).and_then(Weak::upgrade);
    if alive.is_none() {
        map.remove(&id);
    }
    alive
}

fn accept_existing(
    existing: &Arc<Journal>,
    format: Option<&JournalFormat>,
) -> Result<Arc<Journal>, HdfsError> {
    if let Some(format) = format {
        let state = existing.state();
        if state.cluster_id != format.cluster_id || state.namespace_id != format.namespace_id {
            return Err(HdfsError::Protocol(format!(
                "journal is already open for cluster {} namespace {}, not {} {}",
                state.cluster_id, state.namespace_id, format.cluster_id, format.namespace_id
            )));
        }
    }
    Ok(Arc::clone(existing))
}

fn open_journal_dir(root: &Path, create: bool) -> Result<OwnedFd, HdfsError> {
    let flags = OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    match open(root, flags, Mode::empty()) {
        Ok(fd) => Ok(fd),
        Err(rustix::io::Errno::NOENT) if create => {
            fs::create_dir_all(root).map_err(|err| storage::io_err(root, &err))?;
            let _ = fs::set_permissions(root, fs::Permissions::from_mode(0o700));
            open(root, flags, Mode::empty())
                .map_err(|err| storage::io_err(root, &std::io::Error::from(err)))
        }
        Err(rustix::io::Errno::NOENT) => Err(HdfsError::Protocol(format!(
            "journal {} is not formatted",
            root.display()
        ))),
        Err(rustix::io::Errno::LOOP) | Err(rustix::io::Errno::NOTDIR) => Err(HdfsError::Protocol(
            format!("{} is a symlink", root.display()),
        )),
        Err(err) => Err(storage::io_err(root, &std::io::Error::from(err))),
    }
}

fn retiring(map: &HashMap<JournalId, Weak<Journal>>, id: JournalId) -> bool {
    // `upgrade` would be the last `Arc` if the other owner drops, and `Drop`
    // would lock this same mutex. `strong_count` does not take ownership.
    map.get(&id).is_some_and(|weak| weak.strong_count() == 0)
}

fn refuse_pending(dir: &OwnedFd, root: &Path) -> Result<(), HdfsError> {
    for name in storage::PENDING_TRANSITIONS {
        match statat(dir, *name, AtFlags::SYMLINK_NOFOLLOW) {
            Ok(_) => {
                return Err(HdfsError::Protocol(format!(
                    "{} has unfinished Java storage {name}",
                    root.display()
                )))
            }
            Err(rustix::io::Errno::NOENT) => {}
            Err(err) => {
                return Err(storage::io_err(
                    &root.join(name),
                    &std::io::Error::from(err),
                ))
            }
        }
    }
    Ok(())
}

fn open_current(dir: &OwnedFd, root: &Path, create: bool) -> Result<OwnedFd, HdfsError> {
    let flags = OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    match openat(dir, "current", flags, Mode::empty()) {
        Ok(fd) => Ok(fd),
        Err(rustix::io::Errno::LOOP) | Err(rustix::io::Errno::NOTDIR) => Err(HdfsError::Protocol(
            format!("{} current is a symlink", root.display()),
        )),
        Err(rustix::io::Errno::NOENT) if create => {
            mkdirat(dir, "current", Mode::from_raw_mode(0o700)).map_err(|err| {
                storage::io_err(&root.join("current"), &std::io::Error::from(err))
            })?;
            openat(dir, "current", flags, Mode::empty())
                .map_err(|err| storage::io_err(&root.join("current"), &std::io::Error::from(err)))
        }
        Err(rustix::io::Errno::NOENT) => Err(HdfsError::Protocol(format!(
            "journal {} is not formatted",
            root.display()
        ))),
        Err(err) => Err(storage::io_err(
            &root.join("current"),
            &std::io::Error::from(err),
        )),
    }
}

/// Shared journal. The mutex is the critical section for epoch and segment writes.
pub struct Journal {
    directory_id: JournalId,
    current_id: JournalId,
    core: Mutex<JournalCore>,
    yield_before_fsync: AtomicBool,
    yield_entered: AtomicUsize,
}

impl Journal {
    /// Registry claim for a new or existing journal.
    pub fn open(
        edits_dir: &Path,
        journal_id: &str,
        format: &JournalFormat,
    ) -> Result<Arc<Self>, HdfsError> {
        Self::claim(edits_dir, journal_id, Some(format), true)
    }

    /// Registry claim for a journal that already has `current/VERSION`.
    // java: Journal.checkFormatted
    pub(crate) fn open_existing(
        edits_dir: &Path,
        journal_id: &str,
    ) -> Result<Arc<Self>, HdfsError> {
        Self::claim(edits_dir, journal_id, None, true)
    }

    /// Open an existing journal for a NameNode. Does not take `in_use.lock`.
    pub(crate) fn open_without_lock(
        storage_root: &Path,
        format: &JournalFormat,
    ) -> Result<Arc<Self>, HdfsError> {
        let journal_id = storage_root
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| {
                HdfsError::InvalidArgument(format!("{} has no journal id", storage_root.display()))
            })?;
        let edits_dir = storage_root.parent().ok_or_else(|| {
            HdfsError::InvalidArgument(format!("{} has no parent", storage_root.display()))
        })?;
        Self::claim(edits_dir, journal_id, Some(format), false)
    }

    /// The only constructor. Lookup, both locks, and insert happen under the
    /// registry mutex. The registry key is the `current` directory inode.
    /// `format` is checked before an existing handle is returned.
    /// `take_lock` is false only for a NameNode read that must not block on a
    /// live JournalNode's `in_use.lock`.
    fn claim(
        edits_dir: &Path,
        journal_id: &str,
        format: Option<&JournalFormat>,
        take_lock: bool,
    ) -> Result<Arc<Self>, HdfsError> {
        let root = edits_dir.join(journal_id);
        if let Some(format) = format.as_ref() {
            if !segment::layout_is_supported(format.layout_version) {
                return Err(HdfsError::InvalidArgument(format!(
                    "layout {} is not a length-prefixed edit log this writer implements",
                    format.layout_version
                )));
            }
        }
        loop {
            let mut map = registry().lock().unwrap_or_else(|err| err.into_inner());
            let dir = open_journal_dir(&root, format.is_some())?;
            refuse_pending(&dir, &root)?;
            let directory_id = id_of(&dir)?;
            // Identify current before any cached handle is returned. A symlink
            // fails closed here, including when this root is already open.
            let current_fd = open_current(&dir, &root, format.is_some())?;
            let current_id = id_of(&current_fd)?;
            if retiring(&map, directory_id) || retiring(&map, current_id) {
                drop(map);
                std::thread::sleep(std::time::Duration::from_millis(1));
                continue;
            }
            if let Some(existing) = live(&mut map, current_id) {
                return accept_existing(&existing, format);
            }
            if let Some(existing) = live(&mut map, directory_id) {
                if existing.current_id() != current_id {
                    return Err(HdfsError::Protocol(format!(
                        "{} current directory changed while the journal was open",
                        root.display()
                    )));
                }
                return accept_existing(&existing, format);
            }
            let current = File::from(current_fd);
            let data = if take_lock {
                let lock = storage::lock_journal(&dir, current, &root)?;
                match format {
                    Some(format) => JournalCore::open(edits_dir, journal_id, format, lock)?,
                    None => JournalCore::open_existing(edits_dir, journal_id, lock)?,
                }
            } else {
                let format = format.ok_or_else(|| {
                    HdfsError::InvalidArgument("an unlocked open needs a format".into())
                })?;
                JournalCore::open_without_lock(edits_dir, journal_id, format, current)?
            };
            let journal = Arc::new(Self {
                directory_id,
                current_id,
                core: Mutex::new(data),
                yield_before_fsync: AtomicBool::new(false),
                yield_entered: AtomicUsize::new(0),
            });
            let weak = Arc::downgrade(&journal);
            map.insert(directory_id, weak.clone());
            map.insert(current_id, weak);
            return Ok(journal);
        }
    }

    #[must_use]
    pub fn directory_id(&self) -> JournalId {
        self.directory_id
    }

    #[must_use]
    pub fn current_id(&self) -> JournalId {
        self.current_id
    }

    pub(crate) fn publish_if_epoch(
        &self,
        epoch: u64,
        publish: impl FnOnce(&crate::dirfd::JournalDir<'_>) -> Result<(), HdfsError>,
    ) -> Result<(), HdfsError> {
        let core = self.lock();
        core.promise_matches_disk()?;
        if epoch != core.last_promised {
            return Err(HdfsError::StaleEpoch {
                offered: epoch,
                current: core.last_promised,
            });
        }
        publish(&core.dir())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, JournalCore> {
        self.core.lock().unwrap_or_else(|err| err.into_inner())
    }

    pub fn set_yield_before_fsync(&self, pause: bool) {
        self.yield_before_fsync.store(pause, Ordering::SeqCst);
    }

    #[must_use]
    pub fn yields_before_fsync(&self) -> usize {
        self.yield_entered.load(Ordering::SeqCst)
    }

    // java: Journal.getJournalId
    pub fn state(&self) -> JournalState {
        self.lock().state()
    }

    // java: Journal.getLastPromisedEpoch
    pub fn last_promised_epoch(&self) -> u64 {
        self.lock().last_promised_epoch()
    }

    // java: Journal.getLastWriterEpoch
    pub fn last_writer_epoch(&self) -> u64 {
        self.lock().last_writer_epoch()
    }

    pub fn committed_txid(&self) -> u64 {
        self.lock().committed_txid()
    }

    /// `BestEffortLongFile.get`. `None` is a missing file (`INVALID_TXID`).
    /// `Some(0)` is a stored zero, which `discardSegments(1)` writes.
    // java: Journal.getCommittedTxnId
    pub fn stored_committed(&self) -> Option<u64> {
        self.lock().committed
    }

    pub fn is_out_of_sync(&self) -> bool {
        self.lock().is_out_of_sync()
    }

    #[allow(dead_code)]
    pub(crate) fn history(&self) -> Result<(u64, u32), HdfsError> {
        self.lock().history()
    }

    #[allow(dead_code)]
    pub(crate) fn prefix_crc(&self, len: u64) -> Result<u32, HdfsError> {
        self.lock().prefix_crc(len)
    }

    #[cfg(test)]
    pub(crate) fn history_flag(&self) -> Arc<AtomicBool> {
        self.lock().history_flag()
    }

    #[allow(dead_code)]
    pub(crate) fn mark_out_of_sync(&self) -> Result<(), HdfsError> {
        self.lock().mark_out_of_sync()
    }

    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn stall_flag(&self) -> Arc<AtomicBool> {
        self.lock().stall_flag()
    }

    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn fail_next_commits(&self, count: u32) {
        self.lock().fail_next_commits(count);
    }

    // java: Journal.getHighestWrittenTxId
    pub fn highest_txid(&self) -> u64 {
        self.lock().highest_txid()
    }

    pub fn current_dir(&self) -> PathBuf {
        self.lock().current_dir().to_path_buf()
    }

    pub(crate) fn with_current<T>(&self, f: impl FnOnce(&crate::dirfd::JournalDir<'_>) -> T) -> T {
        let core = self.lock();
        f(&core.dir())
    }

    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn set_accepting(&self, accepting: bool) {
        self.lock().set_accepting(accepting);
    }

    // java: Journal.newEpoch
    // java: Journal.updateLastPromisedEpoch
    pub fn new_epoch(&self, epoch: Epoch, namespace: &str) -> Result<(), HdfsError> {
        self.lock().new_epoch(epoch, namespace)
    }

    #[allow(dead_code)]
    pub(crate) fn is_admitted(&self, epoch: u64) -> bool {
        self.lock().is_admitted(epoch)
    }

    #[allow(dead_code)]
    pub(crate) fn admit(&self, epoch: u64) {
        self.lock().admit(epoch);
    }

    #[allow(dead_code)]
    pub(crate) fn extends_segment(&self, segment_txid: u64, first_txid: u64) -> bool {
        self.lock().extends_segment(segment_txid, first_txid)
    }

    pub fn start_segment(&self, epoch: Epoch, txid: u64) -> Result<(), HdfsError> {
        self.lock().start_segment(epoch, txid)
    }

    // java: Journal.startLogSegment
    pub(crate) fn start_segment_for_rpc(
        &self,
        epoch: Epoch,
        txid: u64,
        layout: i32,
    ) -> Result<(), HdfsError> {
        let mut core = self.lock();
        core.wait_stall();
        core.promise_matches_disk()?;
        core.ensure_accepting()?;
        core.ensure_in_sync()?;
        core.ensure_writer(epoch)?;
        // `Journal.startLogSegment` aborts the open stream and leaves the
        // previous `edits_inprogress_*` name in place.
        core.abort_segment();
        core.resume_sync()?;
        core.start_segment_for_rpc(epoch, txid, layout)
    }

    /// True when this process has written `since` and still has it cached.
    pub fn cache_covers(&self, since: u64) -> bool {
        let core = self.lock();
        match core.cached_from {
            Some(from) => from <= since && since <= core.cached_through,
            None => false,
        }
    }

    // java: Journal.journal
    pub fn journal(
        &self,
        epoch: Epoch,
        segment_txid: u64,
        first_txid: u64,
        records: &[u8],
    ) -> Result<u64, HdfsError> {
        if !self.yield_before_fsync.load(Ordering::SeqCst) {
            return self
                .lock()
                .journal(epoch, segment_txid, first_txid, records);
        }
        {
            let core = self.lock();
            core.wait_stall();
            core.promise_matches_disk()?;
            core.ensure_accepting()?;
            core.ensure_in_sync()?;
            core.ensure_current_writer(epoch)?;
            self.yield_entered.fetch_add(1, Ordering::SeqCst);
        }
        while self.yield_before_fsync.load(Ordering::SeqCst) {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        self.lock()
            .journal(epoch, segment_txid, first_txid, records)
    }

    pub fn note_committed(&self, epoch: Epoch, txid: u64) -> Result<(), HdfsError> {
        self.lock().note_committed(epoch, txid)
    }

    // java: Journal.finalizeLogSegment
    pub fn finalize_segment(
        &self,
        epoch: Epoch,
        start_txid: u64,
        end_txid: u64,
    ) -> Result<(), HdfsError> {
        self.lock().finalize_segment(epoch, start_txid, end_txid)
    }

    pub(crate) fn finalize_at_promise(
        &self,
        epoch: Epoch,
        start_txid: u64,
        end_txid: u64,
    ) -> Result<(), HdfsError> {
        self.lock().finalize_at_promise(epoch, start_txid, end_txid)
    }

    pub(crate) fn note_highest(&self, txid: u64) {
        self.lock().note_highest(txid);
    }

    /// `Journal.updateHighestWrittenTxId` (`Journal.java` 320-321) assigns the
    /// value. It does not keep a larger mark from the segment just replaced.
    // java: Journal.updateHighestWrittenTxId
    pub(crate) fn assign_highest(&self, txid: u64) {
        self.lock().assign_highest(txid);
    }

    pub(crate) fn refresh_highest(&self) -> Result<(), HdfsError> {
        self.lock().refresh_highest()
    }

    /// Like refresh_highest, for getJournaledEdits. The full scan reads every
    /// edit segment, and the standby NameNode calls getJournaledEdits often,
    /// so the scan runs only when the current/ directory changed since the
    /// last scan. Appending to the open segment does not change the
    /// directory, and this process already tracks those writes in highest.
    pub(crate) fn refresh_highest_if_dir_changed(&self) -> Result<(), HdfsError> {
        self.lock().refresh_highest_if_dir_changed()
    }

    // java: Journal.abortCurSegment
    pub(crate) fn abort_segment(&self) {
        self.lock().abort_segment();
    }

    pub(crate) fn writing_segment(&self) -> Option<u64> {
        self.lock().writing_segment()
    }

    pub(crate) fn open_segment_start(&self) -> Option<u64> {
        self.lock().open_segment_start()
    }

    pub(crate) fn clone_current_dir_fd(&self) -> Result<File, HdfsError> {
        self.with_current(|dir| dir.try_clone_fd())
    }

    pub(crate) fn resume_sync(&self) -> Result<(), HdfsError> {
        self.lock().resume_sync()
    }

    // java: Journal.checkRequest
    pub(crate) fn record_committed_watermark(&self, txid: u64) -> Result<(), HdfsError> {
        self.lock().record_committed_watermark(txid)
    }

    pub(crate) fn reset_committed(&self, txid: u64) -> Result<(), HdfsError> {
        self.lock().reset_committed(txid)
    }

    // java: Journal.format
    pub(crate) fn force_format(&self, format: &JournalFormat) -> Result<(), HdfsError> {
        self.lock().force_format(format)
    }

    #[allow(dead_code)]
    pub(crate) fn already_finalized(
        &self,
        start_txid: u64,
        end_txid: u64,
    ) -> Result<bool, HdfsError> {
        self.lock().already_finalized(start_txid, end_txid)
    }

    pub(crate) fn latest_segment_start(&self) -> Result<Option<u64>, HdfsError> {
        self.lock().latest_segment_start()
    }

    pub(crate) fn last_finalized_txid(&self) -> Result<u64, HdfsError> {
        self.lock().last_finalized_txid()
    }

    pub(crate) fn prepare_recovery(
        &self,
        epoch: Epoch,
        segment_txid: u64,
    ) -> Result<crate::recover::Prepared, HdfsError> {
        self.lock().prepare_recovery(epoch, segment_txid)
    }

    pub(crate) fn accept_recovery(
        &self,
        epoch: Epoch,
        segment: crate::recover::SegmentState,
        source: &Journal,
    ) -> Result<(), HdfsError> {
        if std::ptr::eq(self, source) {
            return self.lock().accept_local(epoch, segment);
        }
        if (self as *const Journal) < (source as *const Journal) {
            let mut core = self.lock();
            source.with_current(|src| core.accept_recovery(epoch, segment, src))
        } else {
            source.with_current(|src| {
                let mut core = self.lock();
                core.accept_recovery(epoch, segment, src)
            })
        }
    }

    pub(crate) fn finalize_recovered(
        &self,
        epoch: Epoch,
        start_txid: u64,
        end_txid: u64,
    ) -> Result<(), HdfsError> {
        self.lock().finalize_recovered(epoch, start_txid, end_txid)
    }
}

impl Drop for Journal {
    // java: Journal.close
    // java: JNStorage.close
    fn drop(&mut self) {
        let mut map = registry().lock().unwrap_or_else(|err| err.into_inner());
        let core = match self.core.get_mut() {
            Ok(core) => core,
            Err(poison) => poison.into_inner(),
        };
        core.paths.lock.take();
        forget_slot(&mut map, self.directory_id, self);
        forget_slot(&mut map, self.current_id, self);
    }
}

fn forget_slot(map: &mut HashMap<JournalId, Weak<Journal>>, id: JournalId, journal: &Journal) {
    if map
        .get(&id)
        .is_some_and(|weak| std::ptr::eq(weak.as_ptr(), journal))
    {
        map.remove(&id);
    }
}

impl JournalCore {
    pub fn open(
        edits_dir: &Path,
        journal_id: &str,
        format: &JournalFormat,
        lock: storage::LockGuard,
    ) -> Result<Self, HdfsError> {
        let (paths, format) = storage::open_storage(edits_dir, journal_id, format, lock)?;
        // `Journal` constructor (`Journal.java` 174-177) scans and moves
        // header-only files aside before remembering the newest txid.
        segment::retire_empty_logs(&paths.dir())?;
        let last_promised = storage::load_long_in(&paths.dir(), "last-promised-epoch")?;
        let last_writer = storage::load_long_in(&paths.dir(), "last-writer-epoch")?;
        let committed = storage::load_committed_in(&paths.dir(), "committed-txid")?;
        let highest = highest_txid(&paths.dir())?;
        let out_of_sync = paths.dir().is_file("out-of-sync");
        if last_writer > last_promised {
            return Err(HdfsError::Protocol(format!(
                "current last-writer-epoch {last_writer} is above last-promised-epoch {last_promised}"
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
            current_in_progress: None,
            accepting: true,
            out_of_sync,
            admitted_epoch: None,
            stalled: Arc::new(AtomicBool::new(false)),
            history_stalled: Arc::new(AtomicBool::new(false)),
            fail_commits: 0,
            committed_file: None,
            highest_scan_stamp: None,
            cached_from: None,
            cached_through: 0,
        })
    }

    /// Open a journal that already has `current/VERSION`.
    ///
    /// The on-disk namespace is the expected one. `format` is how a new
    /// journal is created; this path does not invent a namespace.
    pub fn open_existing(
        edits_dir: &Path,
        journal_id: &str,
        lock: storage::LockGuard,
    ) -> Result<Self, HdfsError> {
        let format = {
            let dir = crate::dirfd::borrow_dir(lock.current_file(), "current");
            if !dir.is_file("VERSION") {
                return Err(HdfsError::Protocol(format!(
                    "journal {journal_id} is not formatted"
                )));
            }
            storage::version_from_text(&dir.read_string("VERSION")?)?
        };
        Self::open(edits_dir, journal_id, &format, lock)
    }

    fn open_without_lock(
        edits_dir: &Path,
        journal_id: &str,
        format: &JournalFormat,
        current: File,
    ) -> Result<Self, HdfsError> {
        let (paths, format) = storage::hold_current(edits_dir, journal_id, format, current)?;
        let last_promised = storage::load_long_in(&paths.dir(), "last-promised-epoch")?;
        let last_writer = storage::load_long_in(&paths.dir(), "last-writer-epoch")?;
        let committed = storage::load_committed_in(&paths.dir(), "committed-txid")?;
        let highest = highest_txid(&paths.dir())?;
        let out_of_sync = paths.dir().is_file("out-of-sync");
        if last_writer > last_promised {
            return Err(HdfsError::Protocol(format!(
                "current last-writer-epoch {last_writer} is above last-promised-epoch {last_promised}"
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
            current_in_progress: None,
            accepting: true,
            out_of_sync,
            admitted_epoch: None,
            stalled: Arc::new(AtomicBool::new(false)),
            history_stalled: Arc::new(AtomicBool::new(false)),
            fail_commits: 0,
            committed_file: None,
            highest_scan_stamp: None,
            cached_from: None,
            cached_through: 0,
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
            committed_txid: self.committed_txid(),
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
    /// `0` means Java's `INVALID_TXID`: no commit has been recorded.
    /// A non-zero value is the cluster watermark and may be ahead of this
    /// journal's locally stored tail.
    pub fn committed_txid(&self) -> u64 {
        self.committed.unwrap_or(0)
    }

    #[must_use]
    pub fn is_out_of_sync(&self) -> bool {
        self.out_of_sync
    }

    #[allow(dead_code)]
    pub(crate) fn history(&self) -> Result<(u64, u32), HdfsError> {
        while self.history_stalled.load(Ordering::SeqCst) {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        segment::directory_history_in(&self.dir())
    }

    #[allow(dead_code)]
    pub(crate) fn prefix_crc(&self, len: u64) -> Result<u32, HdfsError> {
        while self.history_stalled.load(Ordering::SeqCst) {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        segment::history_prefix_crc_in(&self.dir(), len)
    }

    #[cfg(test)]
    pub(crate) fn history_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.history_stalled)
    }

    pub(crate) fn mark_out_of_sync(&mut self) -> Result<(), HdfsError> {
        if !self.dir().is_file("out-of-sync") {
            storage::store_long_in(&self.dir(), "out-of-sync", 1)?;
        }
        self.out_of_sync = true;
        self.segment = None;
        Ok(())
    }

    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn stall_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.stalled)
    }

    /// Test hook. The next `count` commit writes fail after the bytes are stored.
    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn fail_next_commits(&mut self, count: u32) {
        self.fail_commits = count;
    }

    #[must_use]
    pub fn highest_txid(&self) -> u64 {
        self.highest
    }

    #[must_use]
    pub fn current_dir(&self) -> &Path {
        &self.paths.log_path
    }

    fn dir(&self) -> crate::dirfd::JournalDir<'_> {
        self.paths.dir()
    }

    /// Test hook. A journal that is not accepting fails every mutation and
    /// leaves the disk alone, which is how a quorum test takes one node down.
    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn set_accepting(&mut self, accepting: bool) {
        self.accepting = accepting;
    }

    pub fn new_epoch(&mut self, epoch: Epoch, namespace: &str) -> Result<(), HdfsError> {
        self.wait_stall();
        self.promise_matches_disk()?;
        self.ensure_accepting()?;
        self.ensure_namespace(namespace)?;
        storage::positive_java_long(epoch.get(), "epoch")?;
        if !epoch.fences(Epoch::new(self.last_promised)) {
            return Err(HdfsError::StaleEpoch {
                offered: epoch.get(),
                current: self.last_promised,
            });
        }
        storage::store_long_in(&self.dir(), "last-promised-epoch", epoch.get())?;
        self.last_promised = epoch.get();
        self.admitted_epoch = None;
        // `Journal.newEpoch` does not drop `curSegment`. The stream is
        // aborted by the next `startLogSegment`, which still protects
        // `currentInProgress` until that file is finalized.
        self.segment = None;
        Ok(())
    }

    #[must_use]
    #[allow(dead_code)]
    pub(crate) fn is_admitted(&self, epoch: u64) -> bool {
        self.admitted_epoch == Some(epoch)
    }

    #[allow(dead_code)]
    pub(crate) fn admit(&mut self, epoch: u64) {
        self.admitted_epoch = Some(epoch);
    }

    /// Reopen the in-progress segment after a restart so a stored batch can be
    /// compared and its commit retried without `start_segment`.
    pub(crate) fn reopen_in_progress(&mut self, segment_txid: u64) -> Result<(), HdfsError> {
        if self.segment.is_some() {
            return Ok(());
        }
        let name = segment::in_progress_name(segment_txid);
        if !self.dir().is_file(&name) {
            return Ok(());
        }
        let segment =
            OpenSegment::resume_in(&self.dir(), segment_txid, self.format.layout_version)?;
        self.highest = self.highest.max(segment.next_txid().saturating_sub(1));
        self.segment = Some(segment);
        Ok(())
    }

    /// True when this batch would append bytes that are not already stored.
    #[must_use]
    #[allow(dead_code)]
    pub(crate) fn extends_segment(&self, segment_txid: u64, first_txid: u64) -> bool {
        match &self.segment {
            Some(segment) if segment.start_txid() == segment_txid => {
                first_txid >= segment.next_txid()
            }
            _ => true,
        }
    }

    pub fn start_segment(&mut self, epoch: Epoch, txid: u64) -> Result<(), HdfsError> {
        // Embedded start used by the quorum client. A 19-digit in-progress
        // file is resumed. A short name is truncated in `create_in`.
        self.open_segment(epoch, txid, self.format.layout_version, false, false)
    }

    /// QJournal `startLogSegment`. A later non-overlapping txid is allowed so a
    /// node can rejoin after a gap, and the segment header uses the layout the
    /// NameNode asked for.
    pub(crate) fn start_segment_for_rpc(
        &mut self,
        epoch: Epoch,
        txid: u64,
        layout: i32,
    ) -> Result<(), HdfsError> {
        if !segment::layout_is_supported(layout) {
            return Err(HdfsError::InvalidArgument(format!(
                "layout {layout} is not a length-prefixed edit log"
            )));
        }
        // `Journal.startLogSegment` (`Journal.java` 574-583) aborts the open
        // stream and leaves that file's name in place.
        self.segment.take();
        // `Journal.java` 585-604: the finalized and in-progress checks happen
        // before `lastWriterEpoch` is persisted at 606-611. `getLogFile`
        // matches any digit width (`FileJournalManager.java` 499-519).
        if let Some(found) = segment::locate_segment(&self.dir(), txid)? {
            match found {
                segment::LocatedSegment::Finalized { name, .. } => {
                    return Err(HdfsError::AlreadyExists(format!(
                        "Already have a finalized segment {name} beginning at {txid}"
                    )));
                }
                segment::LocatedSegment::InProgress { name, .. } => {
                    let mut file = self.dir().open_ro(&name)?;
                    let scan = segment::scan_file(&mut file, true)?;
                    // Exactly the start transaction. A header-only file has
                    // no txid, so last != start and the restart is refused.
                    if scan.last_txid != Some(txid) {
                        return Err(HdfsError::AlreadyExists(format!(
                            "The log file {name} seems to contain valid transactions"
                        )));
                    }
                }
            }
        }
        // `Journal.startLogSegment` (`Journal.java` 606-620). Store the writer
        // epoch, delete the Paxos decision, and only then let
        // `FileJournalManager.startLogSegment` (`FileJournalManager.java` 121-127)
        // truncate the file through `EditLogFileOutputStream.create`.
        self.note_writer_epoch(epoch)?;
        purge_paxos_file(&self.dir(), txid)?;
        self.open_segment(epoch, txid, layout, true, true)?;
        Ok(())
    }

    fn open_segment(
        &mut self,
        epoch: Epoch,
        txid: u64,
        layout: i32,
        allow_gap: bool,
        fresh: bool,
    ) -> Result<(), HdfsError> {
        self.wait_stall();
        self.promise_matches_disk()?;
        self.ensure_accepting()?;
        self.ensure_in_sync()?;
        self.ensure_writer(epoch)?;
        storage::positive_java_long(txid, "segment txid")?;
        if self.last_writer != epoch.get() {
            storage::store_long_in(&self.dir(), "last-writer-epoch", epoch.get())?;
            self.last_writer = epoch.get();
        }
        if !fresh {
            if let Some(segment) = &self.segment {
                if segment.start_txid() == txid {
                    return Ok(());
                }
                return Err(HdfsError::InvalidArgument(format!(
                    "journal is writing segment {}, not {txid}",
                    segment.start_txid()
                )));
            }
        }
        ensure_no_overlap(&self.dir(), txid, allow_gap)?;
        let name = segment::in_progress_name(txid);
        let segment = if !fresh && self.dir().is_file(&name) {
            let segment = OpenSegment::resume_in(&self.dir(), txid, layout)?;
            self.highest = self.highest.max(segment.next_txid().saturating_sub(1));
            segment
        } else {
            // The RPC path already deleted the decision. This branch also
            // deletes it before `create_in` truncates, including a short name.
            purge_paxos_file(&self.dir(), txid)?;
            OpenSegment::create_in(&self.dir(), txid, layout)?
        };
        self.current_in_progress = Some(txid);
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
        self.wait_stall();
        self.check_request(epoch)?;
        self.ensure_accepting()?;
        self.ensure_in_sync()?;
        self.ensure_current_writer(epoch)?;
        self.reopen_in_progress(segment_txid)?;
        let open = self
            .segment
            .as_ref()
            .map(|segment| segment.start_txid())
            .ok_or_else(|| HdfsError::InvalidArgument("journal has no open segment".into()))?;
        if open != segment_txid {
            // `Journal.journal` (`Journal.java` 408-420) aborts the segment.
            self.abort_segment();
            return Err(HdfsError::InvalidArgument(format!(
                "Writer out of sync: it thinks it is writing segment {segment_txid} but current segment is {open} ; journal id: {}",
                self.journal_id
            )));
        }
        let segment = self.segment.as_mut().expect("segment checked above");
        match segment.append(records, first_txid)? {
            AppendFate::Written(last) | AppendFate::Replay(last) => {
                self.highest = self.highest.max(last);
                if self.cached_from.is_none() || last < self.cached_from.unwrap_or(last) {
                    self.cached_from = Some(first_txid);
                }
                self.cached_through = self.cached_through.max(last);
                Ok(last)
            }
            AppendFate::Conflict => {
                self.mark_out_of_sync()?;
                Err(HdfsError::Protocol(
                    "journal already stored different bytes for this txid".into(),
                ))
            }
        }
    }

    /// Record a commit the quorum has already reached. Refuses a txid this
    /// journal has not stored, and never moves `committed-txid` backward.
    pub fn note_committed(&mut self, epoch: Epoch, txid: u64) -> Result<(), HdfsError> {
        self.wait_stall();
        self.promise_matches_disk()?;
        self.ensure_accepting()?;
        self.ensure_in_sync()?;
        self.ensure_current_writer(epoch)?;
        storage::positive_java_long(txid, "committed txid")?;
        if self.fail_commits > 0 {
            self.fail_commits -= 1;
            return Err(HdfsError::Protocol(
                "committed-txid could not be replaced".into(),
            ));
        }
        if self.committed.is_some_and(|current| txid <= current) {
            return Ok(());
        }
        if txid > self.highest {
            return Err(HdfsError::InvalidArgument(format!(
                "cannot commit txid {txid}; this journal has stored through {}",
                self.highest
            )));
        }
        self.write_committed(txid)?;
        self.committed = Some(txid);
        Ok(())
    }

    pub fn finalize_segment(
        &mut self,
        epoch: Epoch,
        start_txid: u64,
        end_txid: u64,
    ) -> Result<(), HdfsError> {
        self.wait_stall();
        self.promise_matches_disk()?;
        self.ensure_accepting()?;
        self.ensure_in_sync()?;
        self.ensure_current_writer(epoch)?;
        self.finalize_open(start_txid, end_txid)
    }

    /// Finalize when `epoch` is the promised epoch. Does not write
    /// `last-writer-epoch`. A failed length check must leave an older tail's
    /// writer epoch alone, or recovery can prefer that tail over an accepted end.
    pub(crate) fn finalize_at_promise(
        &mut self,
        epoch: Epoch,
        start_txid: u64,
        end_txid: u64,
    ) -> Result<(), HdfsError> {
        self.wait_stall();
        self.promise_matches_disk()?;
        self.ensure_accepting()?;
        self.ensure_in_sync()?;
        self.ensure_writer(epoch)?;
        self.finalize_open(start_txid, end_txid)
    }

    fn finalize_open(&mut self, start_txid: u64, end_txid: u64) -> Result<(), HdfsError> {
        if finalized_matches(&self.dir(), start_txid, end_txid)? {
            // `Journal.finalizeLogSegment` (`Journal.java` 637-643) closes the
            // stream only when this txid is the segment being written.
            // Re-finalizing an older segment leaves `curSegment` and
            // `currentInProgress` alone, so purge cannot hide the live file.
            self.release_writer(start_txid);
            // `Journal.java` 680-684: a finalized segment no longer needs
            // its accepted decision.
            purge_paxos_file(&self.dir(), start_txid)?;
            return Ok(());
        }
        let in_progress = match segment::locate_segment(&self.dir(), start_txid)? {
            Some(segment::LocatedSegment::InProgress { name, .. }) => name,
            _ => segment::in_progress_name(start_txid),
        };
        // A segment this process is not writing is renamed in place.
        // `EditLogFileOutputStream.close` truncates padding only for the
        // stream that was just writing. After a restart that stream is gone,
        // and the preallocated tail stays in the finalized file.
        if self.segment.is_none() && self.dir().is_file(&in_progress) {
            let mut file = self.dir().open_ro(&in_progress)?;
            let scan = segment::scan_file(&mut file, true)?;
            drop(file);
            if scan.last_txid != Some(end_txid) {
                return Err(HdfsError::Protocol(format!(
                    "in-progress segment {start_txid} contains txid {:?}, not {end_txid}",
                    scan.last_txid
                )));
            }
            let finalized = segment::finalized_name(start_txid, end_txid);
            self.dir().rename(&in_progress, &finalized)?;
            self.dir().sync()?;
            self.highest = self.highest.max(end_txid);
            self.release_writer(start_txid);
            purge_paxos_file(&self.dir(), start_txid)?;
            return Ok(());
        }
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
        let mut segment = self.segment.take().expect("segment was just checked");
        let layout = segment_layout_of(&mut segment);
        match segment.finalize_in(&self.dir(), end_txid) {
            Ok(()) => {
                self.release_writer(start_txid);
                purge_paxos_file(&self.dir(), start_txid)?;
                Ok(())
            }
            Err(err) => {
                if let Ok(resumed) = OpenSegment::resume_in(&self.dir(), start_txid, layout) {
                    self.segment = Some(resumed);
                }
                Err(err)
            }
        }
    }

    pub(crate) fn note_highest(&mut self, txid: u64) {
        self.highest = self.highest.max(txid);
    }

    pub(crate) fn assign_highest(&mut self, txid: u64) {
        self.highest = txid;
    }

    /// `Journal.startLogSegment` (`Journal.java` 606-611). This runs before
    /// `purgePaxosDecision` and before the segment file is truncated.
    fn note_writer_epoch(&mut self, epoch: Epoch) -> Result<(), HdfsError> {
        self.wait_stall();
        self.promise_matches_disk()?;
        self.ensure_accepting()?;
        self.ensure_in_sync()?;
        self.ensure_writer(epoch)?;
        if self.last_writer != epoch.get() {
            storage::store_long_in(&self.dir(), "last-writer-epoch", epoch.get())?;
            self.last_writer = epoch.get();
        }
        Ok(())
    }

    pub(crate) fn refresh_highest(&mut self) -> Result<(), HdfsError> {
        self.highest = highest_txid(&self.dir())?;
        Ok(())
    }

    pub(crate) fn refresh_highest_if_dir_changed(&mut self) -> Result<(), HdfsError> {
        let stamp = dir_stamp(self.current_dir());
        if stamp.is_some() && stamp == self.highest_scan_stamp {
            return Ok(());
        }
        // Read the stamp before listing, so a change made during the scan is
        // seen by the next call.
        self.highest = highest_txid(&self.dir())?;
        self.highest_scan_stamp = stamp;
        Ok(())
    }

    /// Drop the in-memory segment. The file stays on disk.
    pub(crate) fn abort_segment(&mut self) {
        self.segment = None;
    }

    /// `FileJournalManager.currentInProgress` (`FileJournalManager.java` 216-223).
    /// Purge renames every other in-progress file to `.stale`. Aborting the
    /// stream does not clear this.
    pub(crate) fn writing_segment(&self) -> Option<u64> {
        self.current_in_progress
    }

    pub(crate) fn open_segment_start(&self) -> Option<u64> {
        self.segment.as_ref().map(OpenSegment::start_txid)
    }

    /// Drop the writer only when `start_txid` is the segment this process
    /// started. `Journal.java` 637-643 and `FileJournalManager.java` 158-160.
    fn release_writer(&mut self, start_txid: u64) {
        if self
            .segment
            .as_ref()
            .is_some_and(|segment| segment.start_txid() == start_txid)
        {
            self.segment = None;
        }
        if self.current_in_progress == Some(start_txid) {
            self.current_in_progress = None;
        }
    }

    /// A new writer may start a segment after a divergent batch.
    pub(crate) fn resume_sync(&mut self) -> Result<(), HdfsError> {
        if self.dir().exists("out-of-sync") {
            self.dir().unlink("out-of-sync")?;
        }
        self.out_of_sync = false;
        Ok(())
    }

    /// Java's `BestEffortLongFile` watermark. It may move ahead of the
    /// transactions stored on this disk, and it never moves backward.
    pub(crate) fn record_committed_watermark(&mut self, txid: u64) -> Result<(), HdfsError> {
        // `Journal.checkRequest` (`Journal.java` 503-510). Zero is a stored
        // watermark. A decrease, including an explicit 0 after a positive
        // value, is rejected. An explicit 0 on an unset journal is recorded.
        if txid > i64::MAX as u64 {
            return Err(HdfsError::InvalidArgument(format!(
                "committed txid {txid} does not fit a Java long"
            )));
        }
        if let Some(current) = self.committed {
            if txid < current {
                return Err(HdfsError::InvalidArgument(format!(
                    "Client trying to move committed txid backward from {current} to {txid}"
                )));
            }
            if txid == current {
                return Ok(());
            }
        }
        self.write_committed(txid)?;
        self.committed = Some(txid);
        Ok(())
    }

    /// `Journal.discardSegments` sets the tracker to `startTxId - 1`, including 0.
    pub(crate) fn reset_committed(&mut self, txid: u64) -> Result<(), HdfsError> {
        self.write_committed(txid)?;
        self.committed = Some(txid);
        Ok(())
    }

    fn write_committed(&mut self, txid: u64) -> Result<(), HdfsError> {
        if self.committed_file.is_none() {
            let file = storage::open_committed_in(&self.dir(), "committed-txid")?;
            self.committed_file = Some(file);
        }
        let file = self
            .committed_file
            .as_ref()
            .expect("committed-txid handle is open");
        storage::write_committed_at(file, "committed-txid", txid)
    }

    /// `Journal.format(force)` / `StorageDirectory.clearDirectory` on the held
    /// `current` fd. The directory inode does not change.
    pub(crate) fn force_format(&mut self, format: &JournalFormat) -> Result<(), HdfsError> {
        self.segment = None;
        self.committed_file = None;
        storage::format_directory(&self.dir(), format)?;
        self.format = format.clone();
        self.last_promised = 0;
        self.last_writer = 0;
        self.committed = None;
        self.highest = 0;
        self.accepting = true;
        self.out_of_sync = false;
        self.admitted_epoch = None;
        Ok(())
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

    // java: Journal.checkSync
    fn ensure_in_sync(&self) -> Result<(), HdfsError> {
        if self.out_of_sync {
            Err(HdfsError::Protocol(format!(
                "journal {} is out of sync with the quorum",
                self.journal_id
            )))
        } else {
            Ok(())
        }
    }

    fn wait_stall(&self) {
        while self.stalled.load(Ordering::SeqCst) {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    fn promise_matches_disk(&self) -> Result<(), HdfsError> {
        let disk = storage::load_long_in(&self.dir(), "last-promised-epoch")?;
        if disk != self.last_promised {
            return Err(HdfsError::Protocol(format!(
                "promised epoch in memory is {} and on disk is {disk}",
                self.last_promised
            )));
        }
        Ok(())
    }

    fn ensure_writer(&self, epoch: Epoch) -> Result<(), HdfsError> {
        storage::positive_java_long(epoch.get(), "epoch")?;
        if epoch.get() != self.last_promised {
            return Err(HdfsError::StaleEpoch {
                offered: epoch.get(),
                current: self.last_promised,
            });
        }
        Ok(())
    }

    // java: Journal.checkWriteRequest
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

    #[allow(dead_code)]
    pub(crate) fn already_finalized(
        &self,
        start_txid: u64,
        end_txid: u64,
    ) -> Result<bool, HdfsError> {
        finalized_matches(&self.dir(), start_txid, end_txid)
    }

    pub(crate) fn latest_segment_start(&self) -> Result<Option<u64>, HdfsError> {
        crate::recover::latest_segment_start(&self.dir())
    }

    pub(crate) fn last_finalized_txid(&self) -> Result<u64, HdfsError> {
        crate::recover::last_finalized_txid(&self.dir())
    }

    pub(crate) fn prepare_recovery(
        &mut self,
        epoch: Epoch,
        segment_txid: u64,
    ) -> Result<crate::recover::Prepared, HdfsError> {
        self.ensure_accepting()?;
        self.ensure_in_sync()?;
        self.ensure_writer(epoch)?;
        if !self.is_admitted(epoch.get()) {
            return Err(HdfsError::Protocol(
                "journal was not admitted for this epoch".into(),
            ));
        }
        self.segment = None;
        crate::recover::prepare(
            &self.dir(),
            segment_txid,
            self.last_writer,
            self.committed_txid(),
        )
    }

    pub(crate) fn accept_recovery(
        &mut self,
        epoch: Epoch,
        segment: crate::recover::SegmentState,
        source: &crate::dirfd::JournalDir<'_>,
    ) -> Result<(), HdfsError> {
        self.check_request(epoch)?;
        self.ensure_accepting()?;
        self.ensure_writer(epoch)?;
        self.segment = None;
        let committed = self.committed_txid();
        let highest = {
            let dir = self.dir();
            crate::recover::accept(&dir, epoch.get(), segment, source, committed)?
        };
        self.highest = highest;
        Ok(())
    }

    fn accept_local(
        &mut self,
        epoch: Epoch,
        segment: crate::recover::SegmentState,
    ) -> Result<(), HdfsError> {
        self.check_request(epoch)?;
        self.ensure_accepting()?;
        self.ensure_writer(epoch)?;
        self.segment = None;
        let committed = self.committed_txid();
        let highest = {
            let dir = self.dir();
            crate::recover::accept(&dir, epoch.get(), segment, &dir, committed)?
        };
        self.highest = highest;
        Ok(())
    }

    pub(crate) fn finalize_recovered(
        &mut self,
        epoch: Epoch,
        start_txid: u64,
        end_txid: u64,
    ) -> Result<(), HdfsError> {
        self.ensure_accepting()?;
        self.ensure_writer(epoch)?;
        self.segment = None;
        crate::recover::finalize(&self.dir(), start_txid, end_txid)
    }

    fn check_request(&mut self, epoch: Epoch) -> Result<(), HdfsError> {
        self.promise_matches_disk()?;
        storage::positive_java_long(epoch.get(), "epoch")?;
        if epoch.get() < self.last_promised {
            return Err(HdfsError::StaleEpoch {
                offered: epoch.get(),
                current: self.last_promised,
            });
        }
        if epoch.get() > self.last_promised {
            storage::store_long_in(&self.dir(), "last-promised-epoch", epoch.get())?;
            self.last_promised = epoch.get();
            self.admitted_epoch = None;
        }
        Ok(())
    }
}

fn dir_stamp(dir: &Path) -> Option<(i64, i64)> {
    use std::os::unix::fs::MetadataExt;
    let meta = fs::metadata(dir).ok()?;
    Some((meta.mtime(), meta.mtime_nsec()))
}

fn highest_txid(current: &crate::dirfd::JournalDir<'_>) -> Result<u64, HdfsError> {
    let mut highest = 0u64;
    let mut in_progress = Vec::new();
    let mut finalized = Vec::new();
    for name in current.file_names()? {
        if let Some((_start, end)) = segment::parse_finalized_name(&name) {
            finalized.push((end, name));
        } else if segment::parse_in_progress_name(&name).is_some() {
            in_progress.push(name);
        }
    }
    for name in in_progress {
        let mut file = current.open_ro(&name)?;
        let scan = segment::scan_file(&mut file, true)?;
        if let Some(txid) = scan.last_txid {
            highest = highest.max(txid);
        }
    }
    finalized.sort_by_key(|a| std::cmp::Reverse(a.0));
    for (end, name) in finalized {
        if end <= highest {
            break;
        }
        let mut file = current.open_ro(&name)?;
        let scan = segment::scan_file(&mut file, true)?;
        if let Some(txid) = scan.last_txid {
            highest = highest.max(txid);
        }
    }
    Ok(highest)
}

fn segment_layout_of(segment: &mut OpenSegment) -> i32 {
    segment.saved_layout()
}

fn ensure_no_overlap(
    current: &crate::dirfd::JournalDir<'_>,
    txid: u64,
    allow_gap: bool,
) -> Result<(), HdfsError> {
    let mut max_end = None;
    for name in current.file_names()? {
        let Some((start, end)) = segment::parse_finalized_name(&name) else {
            continue;
        };
        if start <= txid && txid <= end {
            return Err(HdfsError::AlreadyExists(format!(
                "txid {txid} is already in {name}"
            )));
        }
        max_end = Some(max_end.map_or(end, |current: u64| current.max(end)));
    }
    let resuming = current.is_file(&segment::in_progress_name(txid));
    if let Some(end) = max_end {
        let next = end
            .checked_add(1)
            .ok_or_else(|| HdfsError::InvalidArgument(format!("txid {end} has no successor")))?;
        if !allow_gap && txid != next && !resuming {
            return Err(HdfsError::InvalidArgument(format!(
                "next segment must start at {next}"
            )));
        }
    }
    Ok(())
}

fn finalized_matches(
    current: &crate::dirfd::JournalDir<'_>,
    start_txid: u64,
    end_txid: u64,
) -> Result<bool, HdfsError> {
    // `Journal.finalizeLogSegment` (`Journal.java` 673-677) accepts an
    // already-finalized file by the end txid in its name. A preallocated
    // `0xff` tail does not change that name.
    match segment::locate_segment(current, start_txid)? {
        Some(segment::LocatedSegment::Finalized { end, .. }) => Ok(end == end_txid),
        _ => Ok(false),
    }
}

/// `Journal.purgePaxosDecision` (`Journal.java` 704-711).
// java: Journal.purgePaxosDecision
fn purge_paxos_file(dir: &crate::dirfd::JournalDir<'_>, txid: u64) -> Result<(), HdfsError> {
    let name = format!("paxos/{txid}");
    if dir.is_file(&name) {
        dir.unlink(&name)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::segment::{encode_edit, encode_marker, SegmentMarker};

    fn scratch(name: &str) -> std::path::PathBuf {
        let path =
            std::env::temp_dir().join(format!("hdfs-jn-{name}-{}-{}", std::process::id(), name));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn open_ns(dir: &std::path::Path) -> Arc<Journal> {
        Journal::open(dir, "ns1", &JournalFormat::hadoop_3_5(7, "CID-test")).unwrap()
    }

    #[test]
    fn a_zero_byte_segment_is_moved_aside_on_open() {
        let edits = scratch("zero-byte");
        drop(open_ns(&edits));
        let current = edits.join("ns1").join("current");
        let zero = current.join(segment::in_progress_name(1));
        fs::write(&zero, b"").unwrap();
        drop(Journal::open_existing(&edits, "ns1").unwrap());
        let aside = current.join(format!("{}.empty", segment::in_progress_name(1)));
        assert!(
            aside.is_file(),
            "scanStorageForLatestEdits did not move the zero-byte log aside"
        );
        assert!(!zero.exists());
        fs::write(
            current.join(segment::in_progress_name(2)),
            [0xff, 0xff, 0xff, 0xff],
        )
        .unwrap();
        drop(Journal::open_existing(&edits, "ns1").unwrap());
        assert!(current
            .join(format!("{}.empty", segment::in_progress_name(2)))
            .is_file());
        let _ = fs::remove_dir_all(&edits);
    }

    #[test]
    fn a_renamed_root_keeps_writes_on_the_locked_directory() {
        let edits = scratch("rename-root");
        let journal = open_ns(&edits);
        let root = edits.join("ns1");
        let aside = edits.join("ns1.aside");
        fs::rename(&root, &aside).unwrap();
        fs::create_dir_all(root.join("current")).unwrap();
        journal.new_epoch(Epoch::new(1), "ns1").unwrap();
        journal.start_segment(Epoch::new(1), 1).unwrap();
        let promised =
            fs::read_to_string(aside.join("current").join("last-promised-epoch")).unwrap();
        assert!(promised.starts_with('1'), "{promised}");
        assert!(aside
            .join("current")
            .join(segment::in_progress_name(1))
            .is_file());
        let replacement = root.join("current");
        assert!(!replacement.join("last-promised-epoch").exists());
        assert!(!replacement.join("VERSION").exists());
        assert!(!replacement.join(segment::in_progress_name(1)).exists());
        let entries = fs::read_dir(&replacement).unwrap().count();
        assert_eq!(entries, 0, "the replacement directory was written");
        drop(journal);
        let _ = fs::remove_dir_all(&edits);
    }

    #[test]
    fn two_listings_return_the_same_segments() {
        let dir = scratch("list-twice");
        let journal = open_ns(&dir);
        let current = journal.current_dir();
        for index in 0..50u64 {
            let start = index * 10 + 1;
            let end = start + 9;
            fs::write(
                current.join(segment::finalized_name(start, end)),
                b"segment",
            )
            .unwrap();
        }
        fs::write(current.join("notes"), b"ignore").unwrap();
        fs::write(
            current.join(format!("{}.stale", segment::in_progress_name(501))),
            b"old",
        )
        .unwrap();
        fs::write(
            current.join(format!("{}.trash", segment::finalized_name(601, 610))),
            b"trash",
        )
        .unwrap();
        let finalized = |journal: &Journal| {
            journal
                .with_current(|dir| {
                    let mut segments = Vec::new();
                    for name in dir.file_names()? {
                        if let Some(segment::SegmentFile::Finalized { start, end }) =
                            segment::classify_segment_name(&name)
                        {
                            segments.push((start, end));
                        }
                    }
                    segments.sort_unstable();
                    Ok::<_, hdfs_proto::HdfsError>(segments)
                })
                .unwrap()
        };
        let first = finalized(&journal);
        let second = finalized(&journal);
        assert_eq!(first.len(), 50, "{first:?}");
        assert_eq!(first, second);
        assert_eq!(first[0], (1, 10));
        assert_eq!(*first.last().unwrap(), (491, 500));
        drop(journal);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn journal_is_constructed_in_one_function() {
        let src =
            fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/src/journal.rs")).unwrap();
        let implementation = src.split("mod tests").next().unwrap();
        assert_eq!(
            implementation.matches("Arc::new(Self").count(),
            1,
            "Journal has more than one constructor"
        );
        assert!(src.contains("fn claim("));
        for name in ["service.rs", "storage.rs", "segment.rs", "lib.rs"] {
            let text =
                fs::read_to_string(format!("{}/src/{name}", env!("CARGO_MANIFEST_DIR"))).unwrap();
            assert!(
                !text.contains("JournalCore::open"),
                "{name} opens a journal without claim()"
            );
        }
    }

    fn permissions(src: &str, mode: u16) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend(u16::try_from(src.len()).unwrap().to_be_bytes());
        body.extend(src.as_bytes());
        body.extend(mode.to_be_bytes());
        body
    }

    #[test]
    fn a_failed_finalize_does_not_record_the_new_writer_epoch() {
        let dir = scratch("writer-epoch");
        let journal = open_ns(&dir);
        journal.new_epoch(Epoch::new(1), "ns1").unwrap();
        journal.start_segment(Epoch::new(1), 1).unwrap();
        let mut records = encode_marker(SegmentMarker::Start, 1);
        records.extend(encode_edit(7, 2, &permissions("/a", 0o755)).unwrap());
        journal.journal(Epoch::new(1), 1, 1, &records).unwrap();
        journal.new_epoch(Epoch::new(7), "ns1").unwrap();
        let err = journal.finalize_at_promise(Epoch::new(7), 1, 1);
        assert!(err.is_err(), "end 1 cannot accept a tail through 2");
        let writer = fs::read_to_string(journal.current_dir().join("last-writer-epoch")).unwrap();
        assert_eq!(
            writer, "1\n",
            "writer epoch moved before the length was accepted"
        );
        assert!(journal
            .current_dir()
            .join(segment::in_progress_name(1))
            .is_file());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rpc_start_allows_a_later_segment_and_keeps_history() {
        let dir = scratch("gap");
        let journal = open_ns(&dir);
        journal.new_epoch(Epoch::new(1), "ns1").unwrap();
        journal.start_segment(Epoch::new(1), 1).unwrap();
        let mut records = encode_marker(SegmentMarker::Start, 1);
        records.extend(encode_marker(SegmentMarker::End, 2));
        journal.journal(Epoch::new(1), 1, 1, &records).unwrap();
        journal.finalize_segment(Epoch::new(1), 1, 2).unwrap();
        let strict = journal.start_segment(Epoch::new(1), 5);
        assert!(
            strict.is_err(),
            "the quorum writer still requires the next txid"
        );
        journal
            .start_segment_for_rpc(Epoch::new(1), 5, segment::LAYOUT_VERSION)
            .unwrap();
        assert!(journal
            .current_dir()
            .join(segment::finalized_name(1, 2))
            .is_file());
        assert!(journal
            .current_dir()
            .join(segment::in_progress_name(5))
            .is_file());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn rpc_start_uses_the_requested_segment_layout() {
        let dir = scratch("layout");
        let format = JournalFormat {
            namespace_id: 7,
            cluster_id: "CID-test".into(),
            ctime: 0,
            layout_version: -66,
        };
        let journal = Journal::open(&dir, "ns1", &format).unwrap();
        journal.new_epoch(Epoch::new(1), "ns1").unwrap();
        journal
            .start_segment_for_rpc(Epoch::new(1), 1, -67)
            .unwrap();
        let bytes = fs::read(journal.current_dir().join(segment::in_progress_name(1))).unwrap();
        assert_eq!(&bytes[..4], &(-67i32).to_be_bytes());
        let version = fs::read_to_string(journal.current_dir().join("VERSION")).unwrap();
        assert!(version.contains("layoutVersion=-66"), "{version}");
        let _ = fs::remove_dir_all(&dir);
    }
}
