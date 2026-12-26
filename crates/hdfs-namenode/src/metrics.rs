//! Lock-free operational metrics for NameNode RPC, block reports, and QJM sync.
//!
//! Hot-path recording uses `Relaxed` atomics and a fixed 1024-sample ring buffer
//! (8 KiB per tracker, zero heap allocations) so metrics never contend with RPC
//! handlers or bloat memory on low-RAM ARMv7 boards.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

const SAMPLE_RING_LEN: usize = 1024;
/// Default slow RPC threshold (1000 ms), matching Hadoop `ipc.server.log.slow.rpc`.
const DEFAULT_SLOW_RPC_US: u64 = 1_000_000;

/// Snapshot of a [`LatencyTracker`].
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct LatencySnapshot {
    pub ops: u64,
    pub avg_ms: f64,
    pub max_ms: f64,
    pub p50_ms: f64,
    pub p99_ms: f64,
    pub p50_us: u64,
    pub p99_us: u64,
}

/// Lock-free latency tracker with exact count/mean/max and recent-window quantiles.
pub struct LatencyTracker {
    ops: AtomicU64,
    total_us: AtomicU64,
    max_us: AtomicU64,
    cursor: AtomicUsize,
    samples: Box<[AtomicU64; SAMPLE_RING_LEN]>,
}

impl Default for LatencyTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyTracker {
    #[must_use]
    pub fn new() -> Self {
        let samples: Vec<AtomicU64> = (0..SAMPLE_RING_LEN).map(|_| AtomicU64::new(0)).collect();
        let boxed: Box<[AtomicU64; SAMPLE_RING_LEN]> = samples
            .into_boxed_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("ring size is fixed"));
        Self {
            ops: AtomicU64::new(0),
            total_us: AtomicU64::new(0),
            max_us: AtomicU64::new(0),
            cursor: AtomicUsize::new(0),
            samples: boxed,
        }
    }

    #[inline]
    pub fn record_us(&self, us: u64) {
        self.ops.fetch_add(1, Ordering::Relaxed);
        self.total_us.fetch_add(us, Ordering::Relaxed);
        self.max_us.fetch_max(us, Ordering::Relaxed);
        let idx = self.cursor.fetch_add(1, Ordering::Relaxed) & (SAMPLE_RING_LEN - 1);
        self.samples[idx].store(us, Ordering::Relaxed);
    }

    #[inline]
    pub fn record_duration(&self, duration: Duration) {
        let us = u64::try_from(duration.as_micros()).unwrap_or(u64::MAX);
        self.record_us(us);
    }

    #[must_use]
    pub fn snapshot(&self) -> LatencySnapshot {
        let ops = self.ops.load(Ordering::Relaxed);
        if ops == 0 {
            return LatencySnapshot::default();
        }
        let total_us = self.total_us.load(Ordering::Relaxed);
        let max_us = self.max_us.load(Ordering::Relaxed);
        let count = usize::try_from(ops.min(SAMPLE_RING_LEN as u64)).unwrap_or(SAMPLE_RING_LEN);
        let mut vals = Vec::with_capacity(count);
        for slot in &self.samples[..count] {
            vals.push(slot.load(Ordering::Relaxed));
        }
        vals.sort_unstable();
        let p50_us = quantile(&vals, 0.50);
        let p99_us = quantile(&vals, 0.99);
        LatencySnapshot {
            ops,
            avg_ms: (total_us as f64) / (ops as f64) / 1000.0,
            max_ms: (max_us as f64) / 1000.0,
            p50_ms: (p50_us as f64) / 1000.0,
            p99_ms: (p99_us as f64) / 1000.0,
            p50_us,
            p99_us,
        }
    }
}

fn quantile(sorted: &[u64], q: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() - 1) as f64 * q).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

/// Snapshot of NameNode operational performance & HA metrics.
#[derive(Debug, Clone, Default)]
pub struct NameNodeMetricsSnapshot {
    pub rpc_queue: LatencySnapshot,
    pub rpc_processing: LatencySnapshot,
    pub rpc_slow_calls: u64,
    pub rpc_errors: u64,
    pub rpc_errors_by_exception: BTreeMap<String, u64>,
    pub block_report: LatencySnapshot,
    pub storage_block_report: LatencySnapshot,
    pub journal_sync: LatencySnapshot,
    pub journal_quorum_errors: u64,
    pub journal_node_failures: BTreeMap<String, u64>,
}

/// Process-wide NameNode operational metrics.
pub struct NameNodeMetrics {
    rpc_queue: LatencyTracker,
    rpc_processing: LatencyTracker,
    rpc_slow_calls: AtomicU64,
    slow_rpc_threshold_us: AtomicU64,
    rpc_errors: AtomicU64,
    rpc_errors_by_exception: Mutex<BTreeMap<String, u64>>,
    block_report: LatencyTracker,
    storage_block_report: LatencyTracker,
    journal_sync: LatencyTracker,
    journal_quorum_errors: AtomicU64,
    journal_node_failures: Mutex<BTreeMap<String, u64>>,
}

impl Default for NameNodeMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl NameNodeMetrics {
    #[must_use]
    pub fn new() -> Self {
        Self {
            rpc_queue: LatencyTracker::new(),
            rpc_processing: LatencyTracker::new(),
            rpc_slow_calls: AtomicU64::new(0),
            slow_rpc_threshold_us: AtomicU64::new(DEFAULT_SLOW_RPC_US),
            rpc_errors: AtomicU64::new(0),
            rpc_errors_by_exception: Mutex::new(BTreeMap::new()),
            block_report: LatencyTracker::new(),
            storage_block_report: LatencyTracker::new(),
            journal_sync: LatencyTracker::new(),
            journal_quorum_errors: AtomicU64::new(0),
            journal_node_failures: Mutex::new(BTreeMap::new()),
        }
    }

    #[inline]
    pub fn record_rpc_queue(&self, duration: Duration) {
        self.rpc_queue.record_duration(duration);
    }

    #[inline]
    pub fn record_rpc_processing(&self, duration: Duration) {
        let us = u64::try_from(duration.as_micros()).unwrap_or(u64::MAX);
        self.rpc_processing.record_us(us);
        if us >= self.slow_rpc_threshold_us.load(Ordering::Relaxed) {
            self.rpc_slow_calls.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_rpc_error(&self, exception_class: &str) {
        self.rpc_errors.fetch_add(1, Ordering::Relaxed);
        let short = exception_class
            .rsplit('.')
            .next()
            .unwrap_or(exception_class);
        let mut map = self
            .rpc_errors_by_exception
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        *map.entry(short.to_string()).or_insert(0) += 1;
    }

    #[inline]
    pub fn record_block_report(&self, duration: Duration) {
        self.block_report.record_duration(duration);
    }

    #[inline]
    pub fn record_storage_block_report(&self, duration: Duration) {
        self.storage_block_report.record_duration(duration);
    }

    #[inline]
    pub fn record_journal_sync(&self, duration: Duration) {
        self.journal_sync.record_duration(duration);
    }

    #[inline]
    pub fn record_journal_quorum_error(&self) {
        self.journal_quorum_errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_journal_node_failure(&self, node: &str) {
        let mut map = self
            .journal_node_failures
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        *map.entry(node.to_string()).or_insert(0) += 1;
    }

    #[must_use]
    pub fn snapshot(&self) -> NameNodeMetricsSnapshot {
        let rpc_errors_by_exception = self
            .rpc_errors_by_exception
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone();
        let journal_node_failures = self
            .journal_node_failures
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone();
        NameNodeMetricsSnapshot {
            rpc_queue: self.rpc_queue.snapshot(),
            rpc_processing: self.rpc_processing.snapshot(),
            rpc_slow_calls: self.rpc_slow_calls.load(Ordering::Relaxed),
            rpc_errors: self.rpc_errors.load(Ordering::Relaxed),
            rpc_errors_by_exception,
            block_report: self.block_report.snapshot(),
            storage_block_report: self.storage_block_report.snapshot(),
            journal_sync: self.journal_sync.snapshot(),
            journal_quorum_errors: self.journal_quorum_errors.load(Ordering::Relaxed),
            journal_node_failures,
        }
    }
}

static METRICS: OnceLock<NameNodeMetrics> = OnceLock::new();

/// Process-wide NameNode operational metrics singleton.
#[must_use]
pub fn nn_metrics() -> &'static NameNodeMetrics {
    METRICS.get_or_init(NameNodeMetrics::new)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latency_tracker_computes_avg_max_and_quantiles() {
        let tracker = LatencyTracker::new();
        for us in [1_000, 2_000, 3_000, 4_000, 10_000] {
            tracker.record_us(us);
        }
        let snap = tracker.snapshot();
        assert_eq!(snap.ops, 5);
        assert!((snap.avg_ms - 4.0).abs() < 1e-6);
        assert!((snap.max_ms - 10.0).abs() < 1e-6);
        assert!((snap.p50_ms - 3.0).abs() < 1e-6);
        assert!((snap.p99_ms - 10.0).abs() < 1e-6);
    }

    #[test]
    fn namenode_metrics_tracks_rpc_errors_and_jn_failures() {
        let m = NameNodeMetrics::new();
        m.record_rpc_queue(Duration::from_micros(500));
        m.record_rpc_processing(Duration::from_millis(1200));
        m.record_rpc_error("org.apache.hadoop.ipc.StandbyException");
        m.record_block_report(Duration::from_millis(25));
        m.record_journal_sync(Duration::from_millis(7));
        m.record_journal_quorum_error();
        m.record_journal_node_failure("10.0.0.1:8485");

        let snap = m.snapshot();
        assert_eq!(snap.rpc_queue.ops, 1);
        assert_eq!(snap.rpc_processing.ops, 1);
        assert_eq!(snap.rpc_slow_calls, 1);
        assert_eq!(snap.rpc_errors, 1);
        assert_eq!(
            snap.rpc_errors_by_exception.get("StandbyException"),
            Some(&1)
        );
        assert_eq!(snap.block_report.ops, 1);
        assert!((snap.block_report.avg_ms - 25.0).abs() < 1e-3);
        assert_eq!(snap.journal_sync.ops, 1);
        assert_eq!(snap.journal_quorum_errors, 1);
        assert_eq!(snap.journal_node_failures.get("10.0.0.1:8485"), Some(&1));
    }
}
