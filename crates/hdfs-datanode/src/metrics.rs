//! DataNode metrics for the scrapers already aimed at port 9864.
//!
//! crusher's json-exporter job `hdfs-datanode` reads Hadoop `/jmx` and
//! lowercases DataNodeActivity attributes (`BlocksRemoved` becomes
//! `hadoop_datanode_blocksremoved`). Those attributes live on
//! `Hadoop:service=DataNode,name=DataNodeActivity-<host>-<xferPort>`.
//! On chip010 that bean is `DataNodeActivity-chip010.local-9866`.
//!
//! Per-NameNode block-report counters use Hadoop's suffix
//! `BlockReportsFor` + `{nameservice}-{nnid}` (`BlockReportsForchip-hdfs-nn1NumOps`).
//! They are on the same bean. They are not graphed today.
//!
//! JVM panels on crusher are filled by `chip-runtime-metrics.py` from the
//! Java process, not from this HTTP server. `JvmMetrics.MemHeapUsedM` here is
//! resident set in megabytes, and `java.lang:type=OperatingSystem`
//! `ProcessCpuTime` is CPU nanoseconds, so that script could be pointed here
//! later. This process does not write the node_exporter textfile.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use crate::messages::StorageStats;

pub const MAX_XCEIVERS: u32 = 32;

/// Counters and gauges the HTTP pages render.
///
/// `AtomicU64` is not used: `armv7-unknown-linux-gnueabihf` has no 64-bit
/// atomics. One mutex covers the set.
#[derive(Debug, Clone)]
pub struct DnMetrics {
    inner: Arc<Mutex<Snapshot>>,
    xceivers: Arc<AtomicU32>,
}

#[derive(Debug, Clone, Default)]
struct Snapshot {
    bytes_written: u64,
    bytes_read: u64,
    blocks_written: u64,
    blocks_read: u64,
    blocks_removed: u64,
    volume_failures: u64,
    ram_disk_blocks_evicted_without_read: u64,
    block_reports: u64,
    incremental_block_reports: u64,
    per_nn: Vec<NnReport>,
    capacity: u64,
    dfs_used: u64,
    remaining: u64,
    num_blocks: u64,
    mem_heap_used_m: u64,
    mem_heap_committed_m: u64,
    mem_heap_max_m: u64,
    threads_runnable: u64,
    cpu_nanos: u64,
}

#[derive(Debug, Clone)]
struct NnReport {
    suffix: String,
    block_reports: u64,
    incremental: u64,
}

impl Default for DnMetrics {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Snapshot::default())),
            xceivers: Arc::new(AtomicU32::new(0)),
        }
    }
}

impl DnMetrics {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_bytes_written(&self, n: u64) {
        let mut snap = self.lock();
        snap.bytes_written = snap.bytes_written.saturating_add(n);
        snap.blocks_written = snap.blocks_written.saturating_add(1);
        snap.dfs_used = snap.dfs_used.saturating_add(n);
        snap.num_blocks = snap.num_blocks.saturating_add(1);
    }

    pub fn add_bytes_read(&self, n: u64) {
        let mut snap = self.lock();
        snap.bytes_read = snap.bytes_read.saturating_add(n);
        snap.blocks_read = snap.blocks_read.saturating_add(1);
    }

    pub fn add_blocks_removed(&self, n: u64) {
        let mut snap = self.lock();
        snap.blocks_removed = snap.blocks_removed.saturating_add(n);
    }

    /// `None` when 32 transfers are already in progress.
    pub fn try_enter_xceiver(&self) -> Option<XceiverGuard> {
        let prev = self.xceivers.fetch_add(1, Ordering::Relaxed);
        if prev >= MAX_XCEIVERS {
            self.xceivers.fetch_sub(1, Ordering::Relaxed);
            None
        } else {
            Some(XceiverGuard {
                left: Arc::clone(&self.xceivers),
            })
        }
    }

    #[must_use]
    pub fn xceiver_count(&self) -> u32 {
        self.xceivers.load(Ordering::Relaxed).min(MAX_XCEIVERS)
    }

    #[must_use]
    pub fn storage_view(&self) -> StorageStats {
        let snap = self.lock();
        StorageStats {
            capacity: snap.capacity,
            dfs_used: snap.dfs_used,
            remaining: snap.remaining,
            block_pool_used: snap.dfs_used,
            blocks: snap.num_blocks,
            xmits_in_progress: 0,
            xceiver_count: 0,
        }
    }

    pub fn set_volume_failures(&self, n: u64) {
        self.lock().volume_failures = n;
    }

    pub fn set_dataset(&self, capacity: u64, dfs_used: u64, remaining: u64, num_blocks: u64) {
        let mut snap = self.lock();
        snap.capacity = capacity;
        snap.dfs_used = dfs_used;
        snap.remaining = remaining;
        snap.num_blocks = num_blocks;
    }

    pub fn set_process(&self, sample: &ProcessSample) {
        let mut snap = self.lock();
        let used_m = sample.rss_bytes / (1024 * 1024);
        snap.mem_heap_used_m = used_m;
        snap.mem_heap_committed_m = used_m;
        snap.mem_heap_max_m = sample.mem_total_bytes / (1024 * 1024);
        snap.threads_runnable = sample.threads;
        snap.cpu_nanos = sample.cpu_nanos;
    }

    /// One full block report, plus the `For{nameservice}-{nnid}` counter.
    pub fn incr_block_report(&self, rpc_suffix: &str) {
        let mut snap = self.lock();
        snap.block_reports = snap.block_reports.saturating_add(1);
        if !rpc_suffix.is_empty() {
            let row = touch(&mut snap.per_nn, rpc_suffix);
            row.block_reports = row.block_reports.saturating_add(1);
        }
    }

    pub fn incr_incremental_block_report(&self, rpc_suffix: &str) {
        let mut snap = self.lock();
        snap.incremental_block_reports = snap.incremental_block_reports.saturating_add(1);
        if !rpc_suffix.is_empty() {
            let row = touch(&mut snap.per_nn, rpc_suffix);
            row.incremental = row.incremental.saturating_add(1);
        }
    }

    /// Prometheus text, Hadoop 3.5 `PrometheusMetricsSink` names.
    #[must_use]
    pub fn prometheus(&self, hostname: &str, xfer_port: u32) -> String {
        let snap = self.lock();
        let activity = format!("DataNodeActivity-{hostname}-{xfer_port}");
        let mut out = String::new();
        prom_counter(
            &mut out,
            "DataNodeActivity",
            "BytesWritten",
            &activity,
            hostname,
            snap.bytes_written,
        );
        prom_counter(
            &mut out,
            "DataNodeActivity",
            "BytesRead",
            &activity,
            hostname,
            snap.bytes_read,
        );
        prom_counter(
            &mut out,
            "DataNodeActivity",
            "BlocksWritten",
            &activity,
            hostname,
            snap.blocks_written,
        );
        prom_counter(
            &mut out,
            "DataNodeActivity",
            "BlocksRead",
            &activity,
            hostname,
            snap.blocks_read,
        );
        prom_counter(
            &mut out,
            "DataNodeActivity",
            "BlocksRemoved",
            &activity,
            hostname,
            snap.blocks_removed,
        );
        prom_gauge(
            &mut out,
            "DataNodeActivity",
            "VolumeFailures",
            &activity,
            hostname,
            snap.volume_failures,
        );
        prom_gauge(
            &mut out,
            "FSDatasetState",
            "Capacity",
            "FSDatasetState",
            hostname,
            snap.capacity,
        );
        prom_gauge(
            &mut out,
            "FSDatasetState",
            "DfsUsed",
            "FSDatasetState",
            hostname,
            snap.dfs_used,
        );
        prom_gauge(
            &mut out,
            "FSDatasetState",
            "Remaining",
            "FSDatasetState",
            hostname,
            snap.remaining,
        );
        prom_gauge(
            &mut out,
            "FSDatasetState",
            "NumBlocks",
            "FSDatasetState",
            hostname,
            snap.num_blocks,
        );
        prom_gauge(
            &mut out,
            "JvmMetrics",
            "MemHeapUsedM",
            "JvmMetrics",
            hostname,
            snap.mem_heap_used_m,
        );
        prom_gauge(&mut out, "JvmMetrics", "GcCount", "JvmMetrics", hostname, 0);
        prom_gauge(
            &mut out,
            "JvmMetrics",
            "ThreadsRunnable",
            "JvmMetrics",
            hostname,
            snap.threads_runnable,
        );
        out
    }

    /// Hadoop `/jmx` document. `qry` is the optional `?qry=` ObjectName filter.
    #[must_use]
    pub fn jmx(
        &self,
        hostname: &str,
        xfer_port: u32,
        datanode_uuid: &str,
        qry: Option<&str>,
    ) -> String {
        let snap = self.lock();
        let activity = format!("DataNodeActivity-{hostname}-{xfer_port}");
        let dataset = format!("FSDatasetState-{datanode_uuid}");
        let mut per_nn = String::new();
        for row in &snap.per_nn {
            let suffix = json_escape(&row.suffix);
            per_nn.push_str(&format!(
                ",\"BlockReportsFor{suffix}NumOps\":{br},\"BlockReportsFor{suffix}AvgTime\":0,\"IncrementalBlockReportsFor{suffix}NumOps\":{inc},\"IncrementalBlockReportsFor{suffix}AvgTime\":0",
                br = row.block_reports,
                inc = row.incremental,
            ));
        }
        let beans = [
            format!(
                concat!(
                    "{{\"name\":\"Hadoop:service=DataNode,name={activity}\",",
                    "\"modelerType\":\"org.apache.hadoop.hdfs.server.datanode.metrics.DataNodeMetrics\",",
                    "\"tag.Hostname\":\"{hostname}\",",
                    "\"BytesWritten\":{bytes_written},\"BytesRead\":{bytes_read},",
                    "\"BlocksWritten\":{blocks_written},\"BlocksRead\":{blocks_read},",
                    "\"BlocksRemoved\":{blocks_removed},\"VolumeFailures\":{volume_failures},",
                    "\"RamDiskBlocksEvictedWithoutRead\":{ram},",
                    "\"BlockReportsNumOps\":{br},\"BlockReportsAvgTime\":0,",
                    "\"IncrementalBlockReportsNumOps\":{ibr},\"IncrementalBlockReportsAvgTime\":0",
                    "{per_nn}}}"
                ),
                activity = json_escape(&activity),
                hostname = json_escape(hostname),
                bytes_written = snap.bytes_written,
                bytes_read = snap.bytes_read,
                blocks_written = snap.blocks_written,
                blocks_read = snap.blocks_read,
                blocks_removed = snap.blocks_removed,
                volume_failures = snap.volume_failures,
                ram = snap.ram_disk_blocks_evicted_without_read,
                br = snap.block_reports,
                ibr = snap.incremental_block_reports,
                per_nn = per_nn,
            ),
            format!(
                concat!(
                    "{{\"name\":\"Hadoop:service=DataNode,name={dataset}\",",
                    "\"modelerType\":\"org.apache.hadoop.hdfs.server.datanode.fsdataset.impl.FsDatasetImpl\",",
                    "\"tag.Hostname\":\"{hostname}\",",
                    "\"Capacity\":{capacity},\"DfsUsed\":{dfs_used},\"Remaining\":{remaining},",
                    "\"NumBlocks\":{num_blocks},\"NumFailedVolumes\":{volume_failures}}}"
                ),
                dataset = json_escape(&dataset),
                hostname = json_escape(hostname),
                capacity = snap.capacity,
                dfs_used = snap.dfs_used,
                remaining = snap.remaining,
                num_blocks = snap.num_blocks,
                volume_failures = snap.volume_failures,
            ),
            format!(
                concat!(
                    "{{\"name\":\"Hadoop:service=DataNode,name=JvmMetrics\",",
                    "\"modelerType\":\"org.apache.hadoop.metrics2.source.JvmMetrics\",",
                    "\"tag.ProcessName\":\"DataNode\",",
                    "\"MemHeapUsedM\":{used},\"MemHeapCommittedM\":{committed},\"MemHeapMaxM\":{max},",
                    "\"GcCount\":0,\"GcTimeMillis\":0,\"ThreadsRunnable\":{threads}}}"
                ),
                used = snap.mem_heap_used_m,
                committed = snap.mem_heap_committed_m,
                max = snap.mem_heap_max_m,
                threads = snap.threads_runnable,
            ),
            format!(
                "{{\"name\":\"java.lang:type=OperatingSystem\",\"ProcessCpuTime\":{}}}",
                snap.cpu_nanos
            ),
        ];
        let kept: Vec<&str> = beans
            .iter()
            .map(String::as_str)
            .filter(|bean| qry.is_none_or(|query| bean_matches(bean, query)))
            .collect();
        format!("{{\"beans\":[{}]}}", kept.join(","))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Snapshot> {
        self.inner.lock().unwrap_or_else(|err| err.into_inner())
    }
}

/// `PrometheusMetricsSink.prometheusName` for one record and one metric.
#[must_use]
pub fn prometheus_name(record: &str, metric: &str) -> String {
    let base = format!("{}{}", capitalize(record), capitalize(metric));
    let mut parts: Vec<String> = Vec::new();
    let mut current = String::new();
    let chars: Vec<char> = base.chars().collect();
    for (index, ch) in chars.iter().copied().enumerate() {
        if index > 0 && camel_split(&chars, index) && !current.is_empty() {
            parts.push(std::mem::take(&mut current));
        }
        current.push(ch);
    }
    if !current.is_empty() {
        parts.push(current);
    }
    let mut joined = parts.join("_").to_ascii_lowercase();
    let mut cleaned = String::with_capacity(joined.len());
    let mut prev_underscore = false;
    for ch in joined.drain(..) {
        if ch.is_ascii_alphanumeric() {
            cleaned.push(ch);
            prev_underscore = false;
        } else if !prev_underscore {
            cleaned.push('_');
            prev_underscore = true;
        }
    }
    cleaned.trim_matches('_').to_string()
}

fn capitalize(value: &str) -> String {
    let mut chars = value.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
        None => String::new(),
    }
}

fn camel_split(chars: &[char], index: usize) -> bool {
    let cur = chars[index];
    if !cur.is_ascii_uppercase() {
        return false;
    }
    let prev = chars[index - 1];
    let prev_is_boundary = prev == '_' || prev.is_ascii_uppercase();
    let next_lower = chars
        .get(index + 1)
        .is_some_and(|next| next.is_ascii_lowercase());
    !prev_is_boundary || next_lower
}

fn prom_counter(
    out: &mut String,
    record: &str,
    metric: &str,
    name: &str,
    hostname: &str,
    value: u64,
) {
    prom_line(out, record, metric, "counter", name, hostname, value);
}

fn prom_gauge(
    out: &mut String,
    record: &str,
    metric: &str,
    name: &str,
    hostname: &str,
    value: u64,
) {
    prom_line(out, record, metric, "gauge", name, hostname, value);
}

fn prom_line(
    out: &mut String,
    record: &str,
    metric: &str,
    kind: &str,
    name: &str,
    hostname: &str,
    value: u64,
) {
    let key = prometheus_name(record, metric);
    out.push_str("# HELP ");
    out.push_str(&key);
    out.push(' ');
    out.push_str(record);
    out.push(' ');
    out.push_str(metric);
    out.push('\n');
    out.push_str("# TYPE ");
    out.push_str(&key);
    out.push(' ');
    out.push_str(kind);
    out.push('\n');
    out.push_str(&key);
    out.push_str("{name=\"");
    out.push_str(name);
    out.push_str("\",hostname=\"");
    out.push_str(hostname);
    out.push_str("\"} ");
    out.push_str(&value.to_string());
    out.push('\n');
}

fn json_escape(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

pub struct XceiverGuard {
    left: Arc<AtomicU32>,
}

impl Drop for XceiverGuard {
    fn drop(&mut self) {
        self.left.fetch_sub(1, Ordering::Relaxed);
    }
}

fn touch<'a>(rows: &'a mut Vec<NnReport>, suffix: &str) -> &'a mut NnReport {
    if let Some(index) = rows.iter().position(|row| row.suffix == suffix) {
        return &mut rows[index];
    }
    rows.push(NnReport {
        suffix: suffix.to_string(),
        block_reports: 0,
        incremental: 0,
    });
    rows.last_mut().expect("just pushed")
}

fn bean_matches(bean: &str, qry: &str) -> bool {
    let name = bean
        .split("\"name\":\"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .unwrap_or("");
    object_name_matches(name, qry)
}

/// Hadoop ObjectName query: `*` is a run of any characters.
fn object_name_matches(name: &str, qry: &str) -> bool {
    let parts: Vec<&str> = qry.split('*').collect();
    let mut rest = name;
    if !rest.starts_with(parts[0]) {
        return false;
    }
    rest = &rest[parts[0].len()..];
    for (index, part) in parts.iter().enumerate().skip(1) {
        if part.is_empty() {
            if index + 1 == parts.len() {
                return true;
            }
            continue;
        }
        let Some(found) = rest.find(part) else {
            return false;
        };
        rest = &rest[found + part.len()..];
    }
    rest.is_empty() || qry.ends_with('*')
}

/// Process counters a later chip-runtime-metrics change could read from `/jmx`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ProcessSample {
    pub rss_bytes: u64,
    pub threads: u64,
    /// `utime+stime` converted with a 100 Hz tick, in nanoseconds.
    pub cpu_nanos: u64,
    pub mem_total_bytes: u64,
}

/// Resident set, CPU time, and machine RAM from `/proc`. Zeros off Linux.
#[must_use]
pub fn process_sample() -> ProcessSample {
    let mut sample = ProcessSample::default();
    if let Ok(text) = std::fs::read_to_string("/proc/self/status") {
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                sample.rss_bytes = rest
                    .split_whitespace()
                    .next()
                    .and_then(|n| n.parse::<u64>().ok())
                    .unwrap_or(0)
                    .saturating_mul(1024);
            } else if let Some(rest) = line.strip_prefix("Threads:") {
                sample.threads = rest.trim().parse().unwrap_or(0);
            }
        }
    }
    if let Ok(text) = std::fs::read_to_string("/proc/meminfo") {
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                let kb = rest
                    .split_whitespace()
                    .next()
                    .and_then(|n| n.parse::<u64>().ok())
                    .unwrap_or(0);
                sample.mem_total_bytes = kb.saturating_mul(1024);
            }
        }
    }
    if let Ok(stat) = std::fs::read_to_string("/proc/self/stat") {
        if let Some((_, after)) = stat.rsplit_once(')') {
            let mut fields = after.split_whitespace();
            let utime = fields.nth(11).and_then(|n| n.parse::<u64>().ok());
            let stime = fields.next().and_then(|n| n.parse::<u64>().ok());
            if let (Some(utime), Some(stime)) = (utime, stime) {
                // Linux CLK_TCK is 100 on the armv7 boards and on x86_64.
                sample.cpu_nanos = utime.saturating_add(stime).saturating_mul(10_000_000);
            }
        }
    }
    sample
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prometheus_names_match_hadoop_3_5_sink() {
        assert_eq!(
            prometheus_name("DataNodeActivity", "BytesWritten"),
            "data_node_activity_bytes_written"
        );
        assert_eq!(
            prometheus_name("FSDatasetState", "Capacity"),
            "fs_dataset_state_capacity"
        );
        assert_eq!(
            prometheus_name("FSDatasetState", "DfsUsed"),
            "fs_dataset_state_dfs_used"
        );
        assert_eq!(
            prometheus_name("JvmMetrics", "MemHeapUsedM"),
            "jvm_metrics_mem_heap_used_m"
        );
        assert_eq!(
            prometheus_name("DataNodeActivity-chip010-9866", "BytesRead"),
            "data_node_activity_chip010_9866_bytes_read"
        );
    }

    #[test]
    fn jmx_and_prom_include_the_three_beans() {
        let metrics = DnMetrics::new();
        metrics.add_bytes_written(40);
        metrics.set_dataset(1000, 40, 500, 1);
        metrics.set_process(&ProcessSample {
            rss_bytes: 3 * 1024 * 1024,
            threads: 4,
            cpu_nanos: 2_000_000_000,
            mem_total_bytes: 483 * 1024 * 1024,
        });
        metrics.incr_block_report("chip-hdfs-nn1");
        metrics.incr_incremental_block_report("chip-hdfs-nn2");
        let prom = metrics.prometheus("chip010.local", 9866);
        assert!(prom.contains("data_node_activity_bytes_written"));
        assert!(prom.contains("fs_dataset_state_capacity"));
        assert!(prom.contains("jvm_metrics_mem_heap_used_m"));
        assert!(prom.contains("} 40\n") || prom.contains(" 40\n"));
        let jmx = metrics.jmx("chip010.local", 9866, "dn-1", None);
        assert!(jmx.contains("name=DataNodeActivity-chip010.local-9866"));
        assert!(jmx.contains("\"RamDiskBlocksEvictedWithoutRead\":0"));
        assert!(jmx.contains("\"BlocksRemoved\":0"));
        assert!(jmx.contains("\"VolumeFailures\":0"));
        assert!(jmx.contains("\"BlockReportsNumOps\":1"));
        assert!(jmx.contains("\"IncrementalBlockReportsNumOps\":1"));
        assert!(jmx.contains("\"BlockReportsForchip-hdfs-nn1NumOps\":1"));
        assert!(jmx.contains("\"IncrementalBlockReportsForchip-hdfs-nn2NumOps\":1"));
        assert!(jmx.contains("name=FSDatasetState-dn-1"));
        assert!(jmx.contains("name=JvmMetrics"));
        assert!(jmx.contains("\"MemHeapUsedM\":3"));
        assert!(jmx.contains("\"MemHeapCommittedM\":3"));
        assert!(jmx.contains("\"GcCount\":0"));
        assert!(jmx.contains("\"ProcessCpuTime\":2000000000"));
        let filtered = metrics.jmx(
            "chip010.local",
            9866,
            "dn-1",
            Some("Hadoop:service=DataNode,name=DataNodeActivity*"),
        );
        assert!(filtered.contains("BlocksRemoved"));
        assert!(!filtered.contains("FSDatasetState"));
        assert!(!filtered.contains("ProcessCpuTime"));
    }
}
