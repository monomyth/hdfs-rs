use super::*;
use crate::disk_space::{Admission, DfsSnapshot, SpaceReport};
use std::path::PathBuf;

const M: u64 = 1024 * 1024;

struct Fixture {
    base: PathBuf,
    dir: PathBuf,
    replicas: Option<ReplicaSet>,
}

impl Fixture {
    fn new(name: &str, native: bool) -> Self {
        let base = super::scratch(&format!("usage-{name}-{}", if native { "native" } else { "java" }));
        let dir = base.join("data");
        std::fs::create_dir_all(&dir).unwrap();
        if native {
            super::write_native(&dir, "blocks", 1, 1001, &vec![1u8; 8 * M as usize], "BP-native");
            std::fs::create_dir_all(dir.join("rbw")).unwrap();
        }
        let mut fixture = Self {
            base,
            dir,
            replicas: None,
        };
        fixture.open();
        if !native {
            let st = fixture.r().storage();
            st.format_java(
                &crate::java_layout::generate_uuid_v4(),
                &crate::java_layout::generate_storage_id(),
                "CID-usage",
                42,
                "BP-12345-127.0.0.1-1000",
                987654321,
            )
            .unwrap();
            st.write_new_block(1, 1001, &vec![1u8; 8 * M as usize]).unwrap();
            st.bump_epoch();
        }
        fixture.configure();
        fixture
    }

    fn open(&mut self) {
        self.replicas = Some(super::start_datanode(&self.dir));
    }

    fn r(&self) -> &ReplicaSet {
        self.replicas.as_ref().unwrap()
    }

    fn configure(&self) {
        let st = self.r().storage();
        let stat = rustix::fs::statvfs(st.root_path()).unwrap();
        let used = (stat.f_blocks - stat.f_bfree) * stat.f_frsize;
        let available = stat.f_bavail * stat.f_frsize;
        let non_dfs = used.saturating_sub(self.r().allocated_bytes());
        let reserved = non_dfs + available.saturating_sub(24 * M) + 1;
        let extra = std::collections::BTreeMap::from([(
            "dfs.datanode.du.reserved".to_string(),
            reserved.to_string(),
        )]);
        st.disk_space()
            .configure(&extra, st.root_path(), &self.dir.to_string_lossy())
            .unwrap();
    }

    fn report(&self, snapshot: DfsSnapshot) -> SpaceReport {
        let st = self.r().storage();
        st.disk_space()
            .report(st.root_path(), || snapshot)
            .unwrap()
    }

    fn cached(&self) -> SpaceReport {
        self.report(self.r().report_dfs_snapshot().dfs)
    }

    fn exact(&self) -> SpaceReport {
        self.report(self.r().exact_dfs_snapshot())
    }

    fn scans(&self) -> u64 {
        self.r().lock().dataset_scan_sequence
    }

    fn write(&self, id: u64, bytes: u64) {
        let r = self.r();
        let st = r.storage();
        let reservation = st
            .disk_space()
            .reserve(st.root_path(), id, 0, bytes, 0, Admission::Create, || {
                r.exact_dfs_snapshot()
            })
            .unwrap();
        if st.is_java() {
            st.write_new_block(id, 1001, &vec![2u8; bytes as usize]).unwrap();
        } else {
            super::write_native(&self.dir, "blocks", id, 1001, &vec![2u8; bytes as usize], "BP-native");
        }
        reservation.record_written(0, bytes);
        drop(reservation);
        st.bump_epoch();
        r.clear_native_cache();
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.replicas.take();
        let moved = self.base.join("moved");
        if moved.exists() {
            let _ = std::fs::remove_dir_all(&self.dir);
            let _ = std::fs::rename(moved, &self.dir);
        }
        let _ = std::fs::remove_dir_all(&self.base);
    }
}

// Other tests and processes can change the shared filesystem between two
// reports. The regressions themselves are several MiB.
const TOLERANCE: u64 = M;

fn assert_not_overstated(cached: SpaceReport, exact: SpaceReport) {
    assert!(
        cached.available <= exact.available + TOLERANCE,
        "cached report {cached:?} overstates exact report {exact:?}"
    );
}

#[test]
fn copy_on_truncate_reduces_cached_remaining_space_in_both_layouts() {
    for native in [true, false] {
        for hard_link in [false, true] {
            let f = Fixture::new("copy", native);
            let r = f.r();
            let before_dfs = r
                .storage()
                .disk_space()
                .dfs_bytes_for_report(r.report_dfs_snapshot().dfs);
            let _before = f.cached();
            let scans = f.scans();
            let original = r.storage().locate(1).unwrap().data;
            if hard_link {
                std::fs::hard_link(&original, f.base.join("snapshot-link")).unwrap();
                r.storage().recover_or_truncate(1, 1002, 4 * M, None, true).unwrap();
            } else {
                r.storage()
                    .recover_or_truncate(1, 1002, 8 * M, Some(2), true)
                    .unwrap();
            }
            let cached = f.cached();
            let after_dfs = r
                .storage()
                .disk_space()
                .dfs_bytes_for_report(r.report_dfs_snapshot().dfs);
            assert_eq!(f.scans(), scans, "copy should be reflected without a full rescan");
            assert_eq!(r.storage().disk_space().reserved_for_replicas(), 0);
            let copied = if hard_link { 4 * M } else { 8 * M };
            assert!(
                after_dfs >= before_dfs + copied,
                "before_dfs={before_dfs}, after_dfs={after_dfs}, copied={copied}, native={native}, hard_link={hard_link}"
            );
            let exact = f.exact();
            assert_not_overstated(cached, exact);
            let st = r.storage();
            let admission = st.disk_space().reserve(
                st.root_path(),
                9,
                0,
                exact.available + TOLERANCE,
                0,
                Admission::Append,
                || r.exact_dfs_snapshot(),
            );
            assert!(admission.is_err(), "exact admission must reject an oversized write");

            if !hard_link {
                let mark = st.disk_space().progress_mark();
                st.recover_or_truncate(1, 1002, 8 * M, Some(2), true).unwrap();
                assert_eq!(
                    st.disk_space().progress_mark(),
                    mark,
                    "an idempotent copy must not count the same bytes again"
                );
            }
        }
    }
}

#[test]
fn cached_and_fresh_reports_keep_their_own_snapshot_markers() {
    for native in [true, false] {
        let f = Fixture::new("race", native);
        let r = f.r();
        let initial = f.cached();
        f.write(2, 4 * M);
        let old = r.report_dfs_snapshot().dfs;

        // A fresh scan and an admission run between reading the cached value
        // and building the cached report.
        let fresh = r.exact_dfs_snapshot();
        assert!(fresh.bytes() > old.bytes());
        let st = r.storage();
        let reservation = st
            .disk_space()
            .reserve(st.root_path(), 3, 0, 2 * M, 0, Admission::Append, || {
                r.exact_dfs_snapshot()
            })
            .unwrap();
        let raced = f.report(old);
        let exact = f.exact();
        assert_eq!(raced.reserved_for_replicas, 2 * M);
        assert_not_overstated(raced, exact);
        drop(reservation);

        // Reverse order: the cached report is collected before a previously
        // captured fresh snapshot is used by admission.
        let without = f.cached();
        assert!(without.available + 4 * M <= initial.available + TOLERANCE);
        let cached_again = r.report_dfs_snapshot().dfs;
        let remaining = f.report(fresh).available;
        assert_eq!(cached_again.bytes(), fresh.bytes());
        let fits = st
            .disk_space()
            .reserve(
                st.root_path(),
                4,
                0,
                remaining.saturating_sub(TOLERANCE),
                0,
                Admission::Append,
                || fresh,
            )
            .expect("a cached report must not make exact admission count writes twice");
        drop(fits);
        assert_not_overstated(f.report(cached_again), f.exact());
    }
}

#[test]
fn usage_report_cache_expires_and_reflects_deletions_and_restart() {
    for native in [true, false] {
        let mut f = Fixture::new("delete", native);
        f.cached();
        f.write(2, 2 * M);
        let before = f.cached();
        let scans = f.scans();
        assert!(f.r().invalidate(2));
        let after = f.cached();
        assert_eq!(f.scans(), scans, "deletion should not force another full scan");
        assert!(
            after.available >= before.available + 2 * M - TOLERANCE,
            "deletion did not return space: before {before:?}, after {after:?}"
        );
        assert_not_overstated(after, f.exact());

        // External changes are picked up when the reporting window expires.
        let st = f.r().storage();
        if st.is_java() {
            st.write_new_block(5, 1001, &vec![5u8; M as usize]).unwrap();
        } else {
            super::write_native(&f.dir, "blocks", 5, 1001, &vec![5u8; M as usize], "BP-native");
        }
        st.bump_epoch();
        {
            let mut q = f.r().lock();
            let last = q.dataset_last.as_mut().unwrap();
            last.at = std::time::Instant::now() - crate::replica::DATASET_REPORT_MAX_AGE;
        }
        let scans = f.scans();
        let expired = f.r().dataset_stats_for_report();
        assert_eq!(f.scans(), scans + 1);
        assert_eq!(expired, (f.r().allocated_bytes(), 2));

        f.replicas.take();
        f.open();
        f.configure();
        assert_eq!(f.r().dataset_stats_for_report(), expired);
        assert_not_overstated(f.cached(), f.exact());
    }
}

#[test]
fn missing_volume_is_not_cached_and_recovers_when_restored() {
    for native in [true, false] {
        let f = Fixture::new("missing", native);
        let r = f.r();
        let before = r.dataset_stats_for_report();
        let moved = f.base.join("moved");
        std::fs::rename(&f.dir, &moved).unwrap();

        let missing = r.dataset_stats_for_report();
        assert_eq!(missing.0, 0);
        assert!(r.lock().dataset_last.is_none());
        assert!(r.lock().dataset_cache.is_none());
        let st = r.storage();
        assert!(st
            .disk_space()
            .report(st.root_path(), || r.report_dfs_snapshot().dfs)
            .is_err());

        std::fs::rename(moved, &f.dir).unwrap();
        assert_eq!(r.dataset_stats_for_report(), before);
        assert!(r.lock().dataset_last.is_some());
    }
}

#[test]
fn older_overlapping_scan_does_not_replace_newer_scan() {
    let f = Fixture::new("overlap", true);
    let r = f.r();
    let old = r.dataset_stats();
    let old_sequence = r.lock().dataset_scan_sequence;
    let old_epoch = r.storage().epoch();
    f.write(2, 2 * M);
    let new = r.dataset_stats();
    assert!(new.dfs.bytes() > old.dfs.bytes());

    r.publish_dataset_scan(old_epoch, old_sequence, old, true);
    let last = r.lock().dataset_last.unwrap();
    assert_eq!(last.dfs, new.dfs);
    assert_eq!(last.at, new.at);
    assert_eq!(r.exact_dfs_snapshot(), new.dfs);

    // A failed older scan must not discard a newer successful scan either.
    r.publish_dataset_scan(old_epoch, old_sequence, old, false);
    assert_eq!(r.lock().dataset_last.unwrap().dfs, new.dfs);
}

#[test]
fn concurrent_usage_reports_share_one_scan() {
    let f = Fixture::new("concurrent", true);
    let r = f.r();
    {
        let mut q = r.lock();
        q.dataset_cache = None;
        q.dataset_last = None;
    }
    let before = f.scans();
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
    let results: Vec<_> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let barrier = barrier.clone();
                scope.spawn(move || {
                    barrier.wait();
                    r.dataset_stats_for_report()
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    assert_eq!(f.scans(), before + 1);
    for result in results {
        assert_eq!(result.1, 1);
        assert_eq!(result.0, 8 * M);
    }
}
