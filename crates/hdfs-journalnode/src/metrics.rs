//! Operational metrics for JournalNode (`Journal-<journalId>` JMX bean + Prometheus).
//!
//! Follows Hadoop 3.5.0 `JournalMetrics.java`: sync latency quantiles are in
//! microseconds (`Syncs60sNumOps`, `Syncs60s50thPercentileLatencyMicros`,
//! `Syncs60s99thPercentileLatencyMicros`), alongside `BatchesWritten`,
//! `TxnsWritten`, `BytesWritten`, and `LastWrittenTxId`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

const SAMPLE_RING_LEN: usize = 1024;

/// Snapshot of one journal's sync and write metrics.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JournalMetricsSnapshot {
    pub journal_id: String,
    pub syncs_60s_num_ops: u64,
    pub syncs_60s_p50_micros: u64,
    pub syncs_60s_p99_micros: u64,
    pub batches_written: u64,
    pub txns_written: u64,
    pub bytes_written: u64,
    pub last_written_txid: u64,
    pub last_writer_epoch: u64,
    pub last_promised_epoch: u64,
}

/// Per-journal lock-free sync & write counters.
pub struct JournalSyncMetrics {
    sync_ops: AtomicU64,
    cursor: AtomicUsize,
    samples_us: Box<[AtomicU64; SAMPLE_RING_LEN]>,
    batches_written: AtomicU64,
    txns_written: AtomicU64,
    bytes_written: AtomicU64,
    last_written_txid: AtomicU64,
    last_writer_epoch: AtomicU64,
    last_promised_epoch: AtomicU64,
}

impl Default for JournalSyncMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl JournalSyncMetrics {
    #[must_use]
    pub fn new() -> Self {
        let samples: Vec<AtomicU64> = (0..SAMPLE_RING_LEN).map(|_| AtomicU64::new(0)).collect();
        let boxed: Box<[AtomicU64; SAMPLE_RING_LEN]> = samples
            .into_boxed_slice()
            .try_into()
            .unwrap_or_else(|_| unreachable!("ring size is fixed"));
        Self {
            sync_ops: AtomicU64::new(0),
            cursor: AtomicUsize::new(0),
            samples_us: boxed,
            batches_written: AtomicU64::new(0),
            txns_written: AtomicU64::new(0),
            bytes_written: AtomicU64::new(0),
            last_written_txid: AtomicU64::new(0),
            last_writer_epoch: AtomicU64::new(0),
            last_promised_epoch: AtomicU64::new(0),
        }
    }

    pub fn record_sync(
        &self,
        elapsed_us: u64,
        num_txns: u64,
        bytes: u64,
        last_txid: u64,
        writer_epoch: u64,
        promised_epoch: u64,
    ) {
        self.sync_ops.fetch_add(1, Ordering::Relaxed);
        let idx = self.cursor.fetch_add(1, Ordering::Relaxed) & (SAMPLE_RING_LEN - 1);
        self.samples_us[idx].store(elapsed_us, Ordering::Relaxed);
        self.batches_written.fetch_add(1, Ordering::Relaxed);
        self.txns_written.fetch_add(num_txns, Ordering::Relaxed);
        self.bytes_written.fetch_add(bytes, Ordering::Relaxed);
        self.last_written_txid
            .fetch_max(last_txid, Ordering::Relaxed);
        self.last_writer_epoch
            .store(writer_epoch, Ordering::Relaxed);
        self.last_promised_epoch
            .store(promised_epoch, Ordering::Relaxed);
    }

    #[must_use]
    pub fn snapshot(&self, journal_id: &str) -> JournalMetricsSnapshot {
        let ops = self.sync_ops.load(Ordering::Relaxed);
        let (p50, p99) = if ops == 0 {
            (0, 0)
        } else {
            let count = usize::try_from(ops.min(SAMPLE_RING_LEN as u64)).unwrap_or(SAMPLE_RING_LEN);
            let mut vals = Vec::with_capacity(count);
            for slot in &self.samples_us[..count] {
                vals.push(slot.load(Ordering::Relaxed));
            }
            vals.sort_unstable();
            (quantile(&vals, 0.50), quantile(&vals, 0.99))
        };
        JournalMetricsSnapshot {
            journal_id: journal_id.to_string(),
            syncs_60s_num_ops: ops,
            syncs_60s_p50_micros: p50,
            syncs_60s_p99_micros: p99,
            batches_written: self.batches_written.load(Ordering::Relaxed),
            txns_written: self.txns_written.load(Ordering::Relaxed),
            bytes_written: self.bytes_written.load(Ordering::Relaxed),
            last_written_txid: self.last_written_txid.load(Ordering::Relaxed),
            last_writer_epoch: self.last_writer_epoch.load(Ordering::Relaxed),
            last_promised_epoch: self.last_promised_epoch.load(Ordering::Relaxed),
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

/// Node-wide registry of per-journal metrics.
#[derive(Default)]
pub struct JournalNodeMetrics {
    journals: Mutex<BTreeMap<String, Arc<JournalSyncMetrics>>>,
}

impl JournalNodeMetrics {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn journal(&self, journal_id: &str) -> Arc<JournalSyncMetrics> {
        let mut map = self.journals.lock().unwrap_or_else(|err| err.into_inner());
        Arc::clone(
            map.entry(journal_id.to_string())
                .or_insert_with(|| Arc::new(JournalSyncMetrics::new())),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_sync(
        &self,
        journal_id: &str,
        elapsed_us: u64,
        num_txns: u64,
        bytes: u64,
        last_txid: u64,
        writer_epoch: u64,
        promised_epoch: u64,
    ) {
        let entry = self.journal(journal_id);
        entry.record_sync(
            elapsed_us,
            num_txns,
            bytes,
            last_txid,
            writer_epoch,
            promised_epoch,
        );
    }

    #[must_use]
    pub fn snapshots(&self) -> Vec<JournalMetricsSnapshot> {
        let entries: Vec<(String, Arc<JournalSyncMetrics>)> = {
            let map = self.journals.lock().unwrap_or_else(|err| err.into_inner());
            map.iter()
                .map(|(k, v)| (k.clone(), Arc::clone(v)))
                .collect()
        };
        entries.into_iter().map(|(id, m)| m.snapshot(&id)).collect()
    }

    /// Render Hadoop `/jmx` JSON for all journals and process memory.
    #[must_use]
    pub fn jmx(&self, qry: Option<&str>) -> String {
        let mut beans = Vec::new();
        for snap in self.snapshots() {
            let jid = json_escape(&snap.journal_id);
            let name = format!("Hadoop:service=JournalNode,name=Journal-{jid}");
            let body = format!(
                "{{\n    \"name\" : \"{name}\",\n    \"modelerType\" : \"Journal-{jid}\",\n    \"tag.Context\" : \"dfs\",\n    \"tag.JournalId\" : \"{jid}\",\n    \"Syncs60sNumOps\" : {},\n    \"Syncs60s50thPercentileLatencyMicros\" : {},\n    \"Syncs60s99thPercentileLatencyMicros\" : {},\n    \"BatchesWritten\" : {},\n    \"TxnsWritten\" : {},\n    \"BytesWritten\" : {},\n    \"LastWrittenTxId\" : {},\n    \"LastWriterEpoch\" : {},\n    \"LastPromisedEpoch\" : {}\n  }}",
                snap.syncs_60s_num_ops,
                snap.syncs_60s_p50_micros,
                snap.syncs_60s_p99_micros,
                snap.batches_written,
                snap.txns_written,
                snap.bytes_written,
                snap.last_written_txid,
                snap.last_writer_epoch,
                snap.last_promised_epoch,
            );
            beans.push((name, body));
        }
        let rss_mb = rss_bytes() / (1024 * 1024);
        let jvm_name = "Hadoop:service=JournalNode,name=JvmMetrics".to_string();
        let jvm_body = format!(
            "{{\n    \"name\" : \"{jvm_name}\",\n    \"modelerType\" : \"JvmMetrics\",\n    \"MemHeapUsedM\" : {rss_mb},\n    \"MemHeapCommittedM\" : {rss_mb},\n    \"MemHeapMaxM\" : {rss_mb}\n  }}"
        );
        beans.push((jvm_name, jvm_body));

        let selected: Vec<&str> = match qry {
            Some(filter) if !filter.is_empty() => beans
                .iter()
                .filter(|(name, _)| name.contains(filter))
                .map(|(_, body)| body.as_str())
                .collect(),
            _ => beans.iter().map(|(_, body)| body.as_str()).collect(),
        };
        let mut out = String::from("{\n  \"beans\" : [ ");
        for (idx, body) in selected.iter().enumerate() {
            if idx > 0 {
                out.push_str(", ");
            }
            out.push_str(body);
        }
        out.push_str(" ]\n}");
        out
    }

    /// Render Prometheus text exposition for JournalNode metrics.
    #[must_use]
    pub fn prometheus(&self) -> String {
        let mut out = String::new();
        for snap in self.snapshots() {
            let jid = json_escape(&snap.journal_id);
            let counters = [
                (
                    "journalnode_syncs_60s_num_ops",
                    "Syncs60sNumOps (count)",
                    snap.syncs_60s_num_ops,
                ),
                (
                    "journalnode_batches_written",
                    "BatchesWritten (count)",
                    snap.batches_written,
                ),
                (
                    "journalnode_txns_written",
                    "TxnsWritten (count)",
                    snap.txns_written,
                ),
                (
                    "journalnode_bytes_written",
                    "BytesWritten (bytes)",
                    snap.bytes_written,
                ),
            ];
            for (metric, help, val) in counters {
                out.push_str(&format!("# HELP {metric} {help}\n"));
                out.push_str(&format!("# TYPE {metric} counter\n"));
                out.push_str(&format!("{metric}{{journal_id=\"{jid}\"}} {val}\n"));
            }
            let gauges = [
                (
                    "journalnode_syncs_60s_p50_latency_micros",
                    "Syncs60s50thPercentileLatencyMicros (us)",
                    snap.syncs_60s_p50_micros,
                ),
                (
                    "journalnode_syncs_60s_p99_latency_micros",
                    "Syncs60s99thPercentileLatencyMicros (us)",
                    snap.syncs_60s_p99_micros,
                ),
                (
                    "journalnode_last_written_txid",
                    "LastWrittenTxId (txid)",
                    snap.last_written_txid,
                ),
                (
                    "journalnode_last_writer_epoch",
                    "LastWriterEpoch (epoch)",
                    snap.last_writer_epoch,
                ),
                (
                    "journalnode_last_promised_epoch",
                    "LastPromisedEpoch (epoch)",
                    snap.last_promised_epoch,
                ),
            ];
            for (metric, help, val) in gauges {
                out.push_str(&format!("# HELP {metric} {help}\n"));
                out.push_str(&format!("# TYPE {metric} gauge\n"));
                out.push_str(&format!("{metric}{{journal_id=\"{jid}\"}} {val}\n"));
            }
        }
        let rss_mb = rss_bytes() / (1024 * 1024);
        out.push_str("# HELP journalnode_jvm_mem_heap_used_m MemHeapUsedM (MiB)\n");
        out.push_str("# TYPE journalnode_jvm_mem_heap_used_m gauge\n");
        out.push_str(&format!("journalnode_jvm_mem_heap_used_m {rss_mb}\n"));
        out
    }
}

fn json_escape(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

fn rss_bytes() -> u64 {
    let Ok(text) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let kb: u64 = rest
                .split_whitespace()
                .next()
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
            return kb.saturating_mul(1024);
        }
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn journal_metrics_tracks_syncs_and_renders_jmx_and_prom() {
        let m = JournalNodeMetrics::new();
        m.record_sync("mycluster", 150, 3, 256, 10, 2, 2);
        m.record_sync("mycluster", 450, 5, 512, 15, 2, 2);
        let jmx = m.jmx(None);
        assert!(jmx.contains("Hadoop:service=JournalNode,name=Journal-mycluster"));
        assert!(jmx.contains("\"Syncs60sNumOps\" : 2"));
        assert!(jmx.contains("\"BatchesWritten\" : 2"));
        assert!(jmx.contains("\"TxnsWritten\" : 8"));
        assert!(jmx.contains("\"BytesWritten\" : 768"));
        assert!(jmx.contains("\"LastWrittenTxId\" : 15"));
        let prom = m.prometheus();
        assert!(prom.contains("journalnode_syncs_60s_num_ops{journal_id=\"mycluster\"} 2"));
        assert!(prom.contains("journalnode_bytes_written{journal_id=\"mycluster\"} 768"));
    }
}
