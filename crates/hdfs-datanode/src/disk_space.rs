//! In-memory disk reservations for replicas being written.
//!
//! Hadoop 3.5.0 `FsVolumeImpl` reserves the estimated block length when an RBW
//! replica is created, reduces that reservation as bytes reach disk, and
//! releases the rest when the replica is finalized or the writer closes.
//! Nothing here is persisted: a restarted DataNode starts with no reservations.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Calculator {
    Absolute,
    Percentage,
    Conservative,
    Aggressive,
}

#[derive(Clone, Debug)]
struct Config {
    reserved_bytes: u64,
    reserved_pct: u64,
    calculator: Calculator,
    additional_available: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            reserved_bytes: 0,
            reserved_pct: 0,
            calculator: Calculator::Absolute,
            // Hadoop's RoundRobin policy defaults this to 1 GiB. A 512 MB
            // CHIP board would then reject every write, so Rust applies this
            // margin only when the operator sets it explicitly.
            additional_available: 0,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Usage {
    capacity: u64,
    used: u64,
    available: u64,
}

/// Accounting owned by one writer. Publishing progress here avoids taking
/// the volume mutex for every packet.
#[derive(Debug, Default)]
struct Progress {
    /// Data or preallocated bytes already occupying disk.
    written: AtomicU64,
    /// Copy bytes still reserved before the copy is on disk.
    copy: AtomicU64,
    metadata: AtomicU64,
    deleted: AtomicBool,
}

#[derive(Debug)]
struct Entry {
    block_id: u64,
    /// Absolute replica length covered by this reservation.
    limit: u64,
    data: u64,
    progress: Arc<Progress>,
}

impl Entry {
    fn reserved(&self) -> u64 {
        let p = &self.progress;
        self.data
            .saturating_sub(p.written.load(Ordering::Acquire))
            .saturating_add(p.copy.load(Ordering::Acquire))
            .saturating_add(p.metadata.load(Ordering::Acquire))
    }
}

#[derive(Debug, Default)]
struct State {
    config: Config,
    entries: HashMap<u64, Entry>,
    next_id: u64,
    #[cfg(test)]
    fake: Option<FakeDisk>,
}

impl State {
    fn total(&self) -> u64 {
        self.entries
            .values()
            .fold(0u64, |sum, e| sum.saturating_add(e.reserved()))
    }
}

#[cfg(test)]
#[derive(Debug, Default)]
struct FakeDisk {
    capacity: u64,
    external_used: u64,
}

#[derive(Debug, Default)]
struct Inner {
    state: Mutex<State>,
    /// All bytes writers have placed on disk, including completed writers and copies.
    cumulative: AtomicU64,
    deletions: Mutex<Deletions>,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Deletions {
    bytes: u64,
    version: u64,
    active: u64,
}

/// Keeps a deletion in progress until both files and index entries are removed.
pub(crate) struct DeletionGuard {
    space: DiskSpace,
    freed: u64,
    credit: bool,
}

impl DeletionGuard {
    pub(crate) fn remove(&mut self, path: &Path) {
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::symlink_metadata(path).ok();
        if std::fs::remove_file(path).is_ok() {
            if let Some(meta) = meta {
                if meta.is_file() && meta.nlink() == 1 {
                    // Writers record logical lengths. Credit no more than that
                    // or the allocated size, whichever is smaller.
                    let bytes = meta.blocks().saturating_mul(512).min(meta.len());
                    self.freed = self.freed.saturating_add(bytes);
                }
            }
        }
    }
}

impl Drop for DeletionGuard {
    fn drop(&mut self) {
        let mut state = self.space.deletions();
        if self.credit {
            state.bytes = state.bytes.saturating_add(self.freed);
        }
        state.active -= 1;
        state.version = state.version.wrapping_add(1);
    }
}

/// DFS usage together with the write counter from when that usage was scanned.
/// The pair belongs to one caller, so concurrent scans cannot mix their values.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct DfsSnapshot {
    bytes: u64,
    mark: u64,
    deleted: Option<u64>,
    report_deletions: bool,
}

impl DfsSnapshot {
    pub(crate) fn new(bytes: u64, mark: u64) -> Self {
        Self {
            bytes,
            mark,
            ..Self::default()
        }
    }

    pub(crate) fn with_deletions(mut self, before: Deletions, after: Deletions) -> Self {
        // If a deletion overlapped the scan, the scan may already exclude it.
        // Wait for a clean scan before crediting later deletions.
        if before.active == 0 && after.active == 0 && before.version == after.version {
            self.deleted = Some(after.bytes);
        }
        self
    }

    pub(crate) fn for_periodic_report(mut self) -> Self {
        self.report_deletions = true;
        self
    }

    pub(crate) fn bytes(self) -> u64 {
        self.bytes
    }
}

pub(crate) trait DfsInput {
    fn into_snapshot(self, space: &DiskSpace) -> DfsSnapshot;
}

impl DfsInput for DfsSnapshot {
    fn into_snapshot(self, _space: &DiskSpace) -> DfsSnapshot {
        self
    }
}

/// Tests that pass a literal value describe the current disk usage.
#[cfg(test)]
impl DfsInput for u64 {
    fn into_snapshot(self, space: &DiskSpace) -> DfsSnapshot {
        DfsSnapshot::new(self, space.progress_mark())
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct DiskSpace {
    inner: Arc<Inner>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct SpaceReport {
    pub capacity: u64,
    pub available: u64,
    pub reserved: u64,
    pub reserved_for_replicas: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Admission {
    Create,
    Append,
    /// Recovery may only need to close a replica. Reserve what is needed if
    /// possible; otherwise check each packet as it arrives.
    Recovery,
}

#[derive(Debug)]
pub(crate) struct Reservation {
    space: DiskSpace,
    id: u64,
    limit: u64,
    metadata_credit: u64,
    progress: Arc<Progress>,
}

fn out_of_space(message: String) -> io::Error {
    tracing::warn!(%message, "DiskOutOfSpaceException");
    io::Error::new(
        io::ErrorKind::StorageFull,
        format!("org.apache.hadoop.util.DiskChecker$DiskOutOfSpaceException: {message}"),
    )
}

fn parse_size(raw: &str) -> Option<u64> {
    let raw = raw.trim();
    let split = raw
        .find(|ch: char| ch.is_ascii_alphabetic())
        .unwrap_or(raw.len());
    let (number, suffix) = raw.split_at(split);
    let suffix = suffix.trim().to_ascii_lowercase();
    let unit = match suffix.as_str() {
        "kb" | "kib" => "k",
        "mb" | "mib" => "m",
        "gb" | "gib" => "g",
        "tb" | "tib" => "t",
        "pb" | "pib" => "p",
        other => other,
    };
    let factor: u64 = match unit {
        "" | "b" => 1,
        "k" => 1 << 10,
        "m" => 1 << 20,
        "g" => 1 << 30,
        "t" => 1 << 40,
        "p" => 1 << 50,
        _ => return None,
    };
    number.trim().parse::<u64>().ok()?.checked_mul(factor)
}

impl Config {
    fn reserved(&self, capacity: u64) -> u64 {
        let pct = u64::try_from((u128::from(capacity) * u128::from(self.reserved_pct)) / 100)
            .unwrap_or(u64::MAX);
        match self.calculator {
            Calculator::Absolute => self.reserved_bytes,
            Calculator::Percentage => pct,
            Calculator::Conservative => self.reserved_bytes.max(pct),
            Calculator::Aggressive => self.reserved_bytes.min(pct),
        }
    }
}

fn disk_usage(root: &Path) -> io::Result<Usage> {
    let stat = rustix::fs::statvfs(root).map_err(io::Error::from)?;
    let frsize = if stat.f_frsize == 0 {
        stat.f_bsize
    } else {
        stat.f_frsize
    };
    let capacity = stat.f_blocks.saturating_mul(frsize);
    let free = stat.f_bfree.saturating_mul(frsize);
    Ok(Usage {
        capacity,
        used: capacity.saturating_sub(free),
        available: stat.f_bavail.saturating_mul(frsize),
    })
}

impl DiskSpace {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }

    pub(crate) fn configure(
        &self,
        extra: &BTreeMap<String, String>,
        root: &Path,
        configured_dir: &str,
    ) -> Result<(), String> {
        let canonical = root.display().to_string();
        let lookup = |key: &str| -> Option<(&str, &String)> {
            let mut dirs = vec![canonical.as_str()];
            if configured_dir != canonical {
                dirs.push(configured_dir);
            }
            let mut candidates = Vec::new();
            for dir in &dirs {
                candidates.push(format!("{key}.{dir}.disk"));
            }
            for dir in &dirs {
                candidates.push(format!("{key}.{dir}"));
            }
            candidates.push(format!("{key}.disk"));
            candidates.push(key.to_string());
            for candidate in candidates {
                if let Some((k, v)) = extra.get_key_value(&candidate) {
                    return Some((k.as_str(), v));
                }
            }
            None
        };
        let calculator_key = "dfs.datanode.du.reserved.calculator";
        let calculator = match extra.get(calculator_key).map(|s| s.trim()) {
            None | Some("") => Calculator::Absolute,
            Some(name) => {
                let short = name
                    .rsplit('$')
                    .next()
                    .unwrap_or(name)
                    .rsplit('.')
                    .next()
                    .unwrap_or(name);
                match short {
                    "ReservedSpaceCalculatorAbsolute" => Calculator::Absolute,
                    "ReservedSpaceCalculatorPercentage" => Calculator::Percentage,
                    "ReservedSpaceCalculatorConservative" => Calculator::Conservative,
                    "ReservedSpaceCalculatorAggressive" => Calculator::Aggressive,
                    _ => return Err(format!("unsupported {calculator_key}: {name}")),
                }
            }
        };
        let read = |found: Option<(&str, &String)>| -> Result<u64, String> {
            match found {
                None => Ok(0),
                Some((key, value)) => {
                    parse_size(value).ok_or_else(|| format!("invalid {key}: {value}"))
                }
            }
        };
        let reserved_bytes = match calculator {
            Calculator::Percentage => 0,
            _ => read(lookup("dfs.datanode.du.reserved"))?,
        };
        let reserved_pct = match calculator {
            Calculator::Absolute => 0,
            _ => match lookup("dfs.datanode.du.reserved.pct") {
                None => 0,
                Some((key, value)) => value
                    .trim()
                    .parse::<u64>()
                    .map_err(|_| format!("invalid {key}: {value}"))?,
            },
        };
        let additional_key =
            "dfs.datanode.round-robin-volume-choosing-policy.additional-available-space";
        let policy = extra
            .get("dfs.datanode.fsdataset.volume.choosing.policy")
            .map(|s| s.trim())
            .unwrap_or("");
        // Hadoop only uses this margin with RoundRobinVolumeChoosingPolicy.
        let additional_available =
            if policy.is_empty() || policy.ends_with("RoundRobinVolumeChoosingPolicy") {
                read(
                    extra
                        .get_key_value(additional_key)
                        .map(|(k, v)| (k.as_str(), v)),
                )?
            } else {
                0
            };
        self.lock().config = Config {
            reserved_bytes,
            reserved_pct,
            calculator,
            additional_available,
        };
        Ok(())
    }

    fn needs_dfs_usage(state: &State) -> bool {
        #[cfg(test)]
        if state.fake.is_some() {
            return true;
        }
        let c = &state.config;
        match c.calculator {
            Calculator::Absolute => c.reserved_bytes != 0,
            Calculator::Percentage => c.reserved_pct != 0,
            Calculator::Conservative | Calculator::Aggressive => {
                c.reserved_bytes != 0 || c.reserved_pct != 0
            }
        }
    }

    /// Collect DFS usage before taking the reservation lock.
    fn usage_and_dfs<R: DfsInput>(
        &self,
        root: &Path,
        dfs_used: impl FnOnce() -> R,
    ) -> (Usage, DfsSnapshot, io::Result<()>) {
        let needs = Self::needs_dfs_usage(&self.lock());
        let dfs = if needs {
            dfs_used().into_snapshot(self)
        } else {
            DfsSnapshot::default()
        };
        match disk_usage(root) {
            Ok(usage) => (usage, dfs, Ok(())),
            Err(err) => (Usage::default(), dfs, Err(err)),
        }
    }

    fn report_locked(&self, state: &State, usage: Usage, snapshot: DfsSnapshot) -> SpaceReport {
        let dfs = snapshot.bytes;
        #[cfg(test)]
        let mut usage = usage;
        #[cfg(test)]
        if let Some(fake) = &state.fake {
            let used = fake.external_used.saturating_add(dfs);
            usage = Usage {
                capacity: fake.capacity,
                used,
                available: fake.capacity.saturating_sub(used),
            };
        }
        let reserved = state.config.reserved(usage.capacity);
        if reserved == 0 {
            return SpaceReport {
                capacity: usage.capacity,
                available: usage.available.saturating_sub(state.total()),
                reserved,
                reserved_for_replicas: state.total(),
            };
        }
        // Read deletions before writes so every credited deletion's earlier
        // writes are included in the write counter.
        let deleted = match snapshot.deleted {
            Some(mark) if snapshot.report_deletions => self.deletions().bytes.saturating_sub(mark),
            _ => 0,
        };
        // Only add writes made after the DFS usage snapshot was taken.
        let active = self
            .inner
            .cumulative
            .load(Ordering::Acquire)
            .saturating_sub(snapshot.mark);
        let dfs = dfs.saturating_add(active).saturating_sub(deleted);
        let non_dfs = usage.used.saturating_sub(dfs);
        let remaining_reserved = reserved.saturating_sub(non_dfs);
        let capacity = usage.capacity.saturating_sub(reserved);
        let by_capacity = capacity.saturating_sub(dfs).saturating_sub(state.total());
        let by_available = usage
            .available
            .saturating_sub(remaining_reserved)
            .saturating_sub(state.total());
        SpaceReport {
            capacity,
            available: by_capacity.min(by_available),
            reserved,
            reserved_for_replicas: state.total(),
        }
    }

    pub(crate) fn report<R: DfsInput>(
        &self,
        root: &Path,
        dfs_used: impl FnOnce() -> R,
    ) -> io::Result<SpaceReport> {
        let (usage, dfs, result) = self.usage_and_dfs(root, dfs_used);
        let state = self.lock();
        #[cfg(test)]
        if state.fake.is_some() {
            return Ok(self.report_locked(&state, usage, dfs));
        }
        result?;
        Ok(self.report_locked(&state, usage, dfs))
    }

    fn deletions(&self) -> MutexGuard<'_, Deletions> {
        self.inner
            .deletions
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }

    pub(crate) fn deletion_state(&self) -> Deletions {
        *self.deletions()
    }

    pub(crate) fn begin_deletion(&self, block_id: u64) -> DeletionGuard {
        let reservations = self.lock();
        let credit = !reservations
            .entries
            .values()
            .any(|entry| entry.block_id == block_id);
        let mut state = self.deletions();
        state.active += 1;
        state.version = state.version.wrapping_add(1);
        DeletionGuard {
            space: self.clone(),
            freed: 0,
            credit,
        }
    }

    /// DFS bytes for a periodic usage report built from `snapshot`.
    ///
    /// The snapshot may be a cached scan up to the report reuse window old.
    /// Add the bytes written since that scan and subtract the bytes deleted
    /// since it, so heartbeats report current usage without rescanning the
    /// volume. The balancer plans moves from this figure.
    pub(crate) fn dfs_bytes_for_report(&self, snapshot: DfsSnapshot) -> u64 {
        let deleted = match snapshot.deleted {
            Some(mark) if snapshot.report_deletions => self.deletions().bytes.saturating_sub(mark),
            _ => 0,
        };
        let written = self
            .inner
            .cumulative
            .load(Ordering::Acquire)
            .saturating_sub(snapshot.mark);
        snapshot
            .bytes
            .saturating_add(written)
            .saturating_sub(deleted)
    }

    pub(crate) fn progress_mark(&self) -> u64 {
        self.inner.cumulative.load(Ordering::Acquire)
    }

    pub(crate) fn reserved_for_replicas(&self) -> u64 {
        self.lock().total()
    }

    /// Reserve space for a replica. `start` is the existing length and
    /// `end` the estimated final length.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn reserve<R: DfsInput>(
        &self,
        root: &Path,
        block_id: u64,
        start: u64,
        end: u64,
        copy_bytes: u64,
        admission: Admission,
        dfs_used: impl FnOnce() -> R,
    ) -> io::Result<Reservation> {
        let (usage, dfs, result) = self.usage_and_dfs(root, dfs_used);
        let mut state = self.lock();
        if !Self::is_fake(&state) {
            result?;
        }
        let report = self.report_locked(&state, usage, dfs);
        let mut bytes = end.saturating_sub(start);
        let need = bytes.saturating_add(copy_bytes);
        let available = report.available;
        let ok = match admission {
            Admission::Create => available > need.saturating_add(state.config.additional_available),
            Admission::Append | Admission::Recovery => available >= need,
        };
        if !ok {
            if admission == Admission::Recovery && available >= copy_bytes {
                bytes = 0;
            } else {
                let message = if admission == Admission::Create {
                    format!(
                        "Out of space: The volume with the most available space (= {available} B) is less than the block size (= {need} B)."
                    )
                } else {
                    format!(
                        "Insufficient space for appending to blk_{block_id}: available space (= {available} B), needed (= {need} B)."
                    )
                };
                return Err(out_of_space(message));
            }
        }
        state.next_id = state.next_id.wrapping_add(1);
        let id = state.next_id;
        let limit = start.saturating_add(bytes);
        let progress = Arc::new(Progress::default());
        progress.copy.store(copy_bytes, Ordering::Release);
        state.entries.insert(
            id,
            Entry {
                block_id,
                limit,
                data: bytes,
                progress: Arc::clone(&progress),
            },
        );
        Ok(Reservation {
            space: self.clone(),
            id,
            limit,
            metadata_credit: 0,
            progress,
        })
    }

    fn is_fake(_state: &State) -> bool {
        #[cfg(test)]
        {
            _state.fake.is_some()
        }
        #[cfg(not(test))]
        {
            false
        }
    }

    /// Release reservations for a block deleted by the NameNode.
    pub(crate) fn release_block(&self, block_id: u64) {
        let mut state = self.lock();
        state.entries.retain(|_, entry| {
            if entry.block_id == block_id {
                entry.progress.deleted.store(true, Ordering::Release);
                false
            } else {
                true
            }
        });
    }

    #[cfg(test)]
    pub(crate) fn set_fake(&self, capacity: u64, external_used: u64) {
        self.lock().fake = Some(FakeDisk {
            capacity,
            external_used,
        });
    }
}

impl Reservation {
    pub(crate) fn limit(&self) -> u64 {
        self.limit
    }

    /// Make sure the replica can grow to `end`. Extends the reservation when
    /// the client writes past the estimated block length.
    pub(crate) fn ensure<R: DfsInput>(
        &mut self,
        root: &Path,
        end: u64,
        overhead: u64,
        dfs_used: impl FnOnce() -> R,
    ) -> io::Result<()> {
        {
            let state = self.space.lock();
            match state.entries.get(&self.id) {
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "replica was deleted while it was being written",
                    ))
                }
                Some(entry) if end <= entry.limit => return Ok(()),
                Some(_) => {}
            }
        }
        let (usage, dfs, result) = self.space.usage_and_dfs(root, dfs_used);
        let mut state = self.space.lock();
        if !DiskSpace::is_fake(&state) {
            result?;
        }
        let report = self.space.report_locked(&state, usage, dfs);
        let Some(entry) = state.entries.get_mut(&self.id) else {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "replica was deleted while it was being written",
            ));
        };
        let extra = end.saturating_sub(entry.limit);
        let need = extra.saturating_add(overhead);
        if report.available < need {
            return Err(out_of_space(format!(
                "Out of space: writing blk_{} past its reservation needs {need} B, available space is {} B.",
                entry.block_id, report.available
            )));
        }
        entry.limit = end;
        entry.data = entry.data.saturating_add(extra);
        self.limit = end;
        Ok(())
    }

    /// Bytes up to flushed are on disk, so the filesystem now counts them
    /// as used. start is where this writer began.
    pub(crate) fn record_written(&self, start: u64, flushed: u64) {
        let written = flushed.saturating_sub(start);
        let previous = self.progress.written.load(Ordering::Relaxed);
        if written <= previous {
            return;
        }
        self.progress.written.store(written, Ordering::Release);
        if !self.progress.deleted.load(Ordering::Acquire) {
            self.space
                .inner
                .cumulative
                .fetch_add(written - previous, Ordering::AcqRel);
        }
    }

    /// The replica has been opened. Any copy made while opening is now on
    /// disk, and an unused copy reservation can be released.
    pub(crate) fn finish_open(&mut self, copied: bool) {
        let copy = self.progress.copy.swap(0, Ordering::AcqRel);
        if copied && copy > 0 {
            self.space
                .inner
                .cumulative
                .fetch_add(copy, Ordering::AcqRel);
        }
    }

    fn deleted() -> io::Error {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "replica was deleted while it was being written",
        )
    }

    /// Reserve disk space for checksum metadata before accepting a packet.
    /// Reserve up to 16 KiB ahead to avoid querying the filesystem for every
    /// packet. Metadata already flushed to disk is counted by the filesystem.
    pub(crate) fn reserve_metadata<R: DfsInput>(
        &mut self,
        root: &Path,
        bytes: u64,
        previous_flushed: bool,
        dfs_used: impl FnOnce() -> R,
    ) -> io::Result<()> {
        const BATCH: u64 = 16 * 1024;
        if self.progress.deleted.load(Ordering::Acquire) {
            return Err(Self::deleted());
        }
        let mut metadata = self.progress.metadata.load(Ordering::Relaxed);
        if previous_flushed && metadata > self.metadata_credit {
            metadata = self.metadata_credit;
            self.progress.metadata.store(metadata, Ordering::Release);
        }
        if bytes == 0 {
            return Ok(());
        }
        if self.metadata_credit >= bytes {
            self.metadata_credit -= bytes;
            return Ok(());
        }
        let need = bytes - self.metadata_credit;
        let (usage, dfs, result) = self.space.usage_and_dfs(root, dfs_used);
        let state = self.space.lock();
        if !DiskSpace::is_fake(&state) {
            result?;
        }
        let report = self.space.report_locked(&state, usage, dfs);
        let Some(entry) = state.entries.get(&self.id) else {
            return Err(Self::deleted());
        };
        if report.available < need {
            return Err(out_of_space(format!(
                "Out of space: checksum metadata for blk_{} needs {need} B, available space is {} B.",
                entry.block_id, report.available
            )));
        }
        let take = if report.available >= BATCH.max(need) {
            BATCH.max(need)
        } else {
            need
        };
        self.progress
            .metadata
            .store(metadata.saturating_add(take), Ordering::Release);
        self.metadata_credit = take - need;
        Ok(())
    }

    pub(crate) fn release(&mut self) {
        if !self.progress.deleted.load(Ordering::Acquire) {
            release(&self.space, self.id);
        }
    }
}

fn release(space: &DiskSpace, id: u64) {
    let mut state = space.lock();
    if let Some(entry) = state.entries.remove(&id) {
        entry.progress.deleted.store(true, Ordering::Release);
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.release();
    }
}

thread_local! {
    static COPY_CONTEXT: std::cell::RefCell<Option<crate::storage::BlockStorage>> =
        const { std::cell::RefCell::new(None) };
}

/// Share this volume's reservations with synchronous copy-on-truncate code.
pub(crate) fn with_copy_context<T>(
    storage: &crate::storage::BlockStorage,
    run: impl FnOnce() -> T,
) -> T {
    struct Reset(Option<crate::storage::BlockStorage>);
    impl Drop for Reset {
        fn drop(&mut self) {
            COPY_CONTEXT.with(|c| *c.borrow_mut() = self.0.take());
        }
    }
    let _reset = Reset(COPY_CONTEXT.with(|c| c.borrow_mut().replace(storage.clone())));
    run()
}

/// A copy-on-truncate reservation. On drop it records the completed copy
/// before releasing the reservation, so reports always count one or the other.
#[derive(Debug)]
pub(crate) struct CopyReservation {
    reservation: Reservation,
    copied: u64,
}

impl CopyReservation {
    /// Remember the allocated size of a copy that reached its destination.
    pub(crate) fn copied(&mut self, path: &Path, logical_len: u64) {
        use std::os::unix::fs::MetadataExt;
        self.copied = std::fs::metadata(path)
            .map(|meta| meta.blocks().saturating_mul(512))
            .unwrap_or(logical_len);
    }
}

impl Drop for CopyReservation {
    fn drop(&mut self) {
        if self.copied > 0 {
            self.reservation
                .space
                .inner
                .cumulative
                .fetch_add(self.copied, Ordering::AcqRel);
        }
    }
}

/// Reserve a temporary copy and its checksum metadata before creating it.
pub(crate) fn reserve_copy(
    block_id: u64,
    len: u64,
    fallback_root: &Path,
    native: bool,
) -> io::Result<CopyReservation> {
    let reservation = reserve_copy_inner(block_id, len, fallback_root, native)?;
    Ok(CopyReservation {
        reservation,
        copied: 0,
    })
}

fn reserve_copy_inner(
    block_id: u64,
    len: u64,
    fallback_root: &Path,
    native: bool,
) -> io::Result<Reservation> {
    let context = COPY_CONTEXT.with(|c| c.borrow().clone());
    let per_chunk = if native { 8 } else { 4 };
    let metadata = len.div_ceil(512).saturating_mul(per_chunk);
    let bytes = len.saturating_add(metadata);
    match context {
        Some(storage) => storage.disk_space().reserve(
            storage.root_path(),
            block_id,
            0,
            bytes,
            0,
            Admission::Append,
            || storage.scan_data_allocated_bytes(),
        ),
        None => DiskSpace::default().reserve(
            fallback_root,
            block_id,
            0,
            bytes,
            0,
            Admission::Append,
            || DfsSnapshot::new(0, 0),
        ),
    }
}
