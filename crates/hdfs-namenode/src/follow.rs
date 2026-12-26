//! Long-lived standby. It tails JournalNodes and writes local images.
//!
//! `EditLogTailer` (`EditLogTailer.java` 74-75, 502-569) loops on
//! `dfs.ha.tail-edits.period`. A journal read that fails is logged and the
//! loop tries again (`EditLogTailer.java` 345-351). This loop does not call
//! `ExitUtil.terminate` (`EditLogTailer.java` 548-551): a journal failure
//! must not stop the process.
//!
//! `StandbyCheckpointer.doWork` (`StandbyCheckpointer.java` 431-490) saves an
//! image when the txn or time threshold is crossed, then uploads it
//! (`StandbyCheckpointer.java` 248-349).
//!
//! When `dfs.ha.log-roll.period` is non-negative and has elapsed, and this
//! standby has applied transactions past the last roll it asked for, it
//! calls `NamenodeProtocol.rollEditLog` (`EditLogTailer.java` 405-447,
//! 507-515). That call is not a journal write. A failure is logged and the
//! loop continues (`EditLogTailer.java` 438-445).
//!
//! Image retention is `NNStorageRetentionManager.getImageTxIdToRetain`
//! (`NNStorageRetentionManager.java` 189-206). It stays off unless
//! `dfs.namenode.retention.purge` is true. Edit-log purge
//! (`NNStorageRetentionManager.java` 125-171) is not done: this process does
//! not write journals.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use hdfs_proto::HdfsError;

use crate::duration::{self, TimeUnit};
use crate::qtail::{self, JournalRead, QuorumUri, TcpQuorum};
use crate::standby::{purge_images, MemoryStandby};

/// Defaults from `DFSConfigKeys.java` at the pin.
const TAIL_PERIOD_DEFAULT: u64 = 60;
const TAIL_BACKOFF_MAX_DEFAULT: u64 = 0;
const CHECKPOINT_PERIOD_DEFAULT: u64 = 3600;
const CHECKPOINT_CHECK_DEFAULT: u64 = 60;
const CHECKPOINT_TXNS_DEFAULT: u64 = 1_000_000;
const RETAIN_DEFAULT: u32 = 2;
const EXTRA_EDITS_RETAINED_DEFAULT: u64 = 1_000_000;
const MAX_EXTRA_EDITS_SEGMENTS_DEFAULT: usize = 10_000;

#[derive(Clone, Debug)]
pub struct FollowConfig {
    pub period: Duration,
    pub max_sleep: Duration,
    pub in_progress: bool,
    pub checkpoint_period: Duration,
    pub checkpoint_check: Duration,
    pub checkpoint_txns: u64,
    /// `dfs.qjournal.select-input-streams.timeout.ms`. Bounds one tail quorum.
    pub select_timeout: Duration,
    /// `dfs.qjournal.http.open.timeout.ms`.
    pub http_open: Duration,
    /// `dfs.qjournal.http.read.timeout.ms`.
    pub http_read: Duration,
    /// HTTP addresses of the other NameNodes. Empty skips upload.
    pub upload_to: Vec<String>,
    /// `dfs.image.transfer.timeout`. Bounds the checkpoint upload connect.
    pub transfer_timeout: Duration,
    /// `dfs.ha.log-roll.period` in milliseconds. Negative disables the roll.
    pub log_roll_period_ms: i64,
    /// `dfs.ha.log-roll.rpc.timeout`.
    pub roll_rpc_timeout: Duration,
    /// `dfs.ha.tail-edits.rolledits.timeout`.
    pub roll_timeout: Duration,
    /// `dfs.ha.tail-edits.namenode-retries`.
    pub roll_retries: u32,
    /// RPC addresses of the other NameNodes. Empty skips the roll.
    pub roll_targets: Vec<String>,
    /// `dfs.namenode.retention.purge`. False deletes nothing.
    pub purge: bool,
    pub retain: u32,
    /// `dfs.namenode.num.extra.edits.retained` (default 1_000_000).
    pub extra_edits_retained: u64,
    /// `dfs.namenode.max.extra.edits.segments.retained` (default 10_000).
    pub max_extra_edits_segments: usize,
    /// `dfs.namenode.safemode.min.datanodes` (default 0).
    pub safemode_min_datanodes: u32,
    pub http: String,
}

impl Default for FollowConfig {
    fn default() -> Self {
        Self {
            period: Duration::from_secs(TAIL_PERIOD_DEFAULT),
            max_sleep: Duration::from_secs(TAIL_BACKOFF_MAX_DEFAULT),
            in_progress: false,
            checkpoint_period: Duration::from_secs(CHECKPOINT_PERIOD_DEFAULT),
            checkpoint_check: Duration::from_secs(CHECKPOINT_CHECK_DEFAULT),
            checkpoint_txns: CHECKPOINT_TXNS_DEFAULT,
            select_timeout: Duration::from_millis(20_000),
            http_open: Duration::from_millis(60_000),
            http_read: Duration::from_millis(60_000),
            upload_to: Vec::new(),
            transfer_timeout: Duration::from_millis(60_000),
            log_roll_period_ms: 120_000,
            roll_rpc_timeout: Duration::from_millis(20_000),
            roll_timeout: Duration::from_secs(60),
            roll_retries: 3,
            roll_targets: Vec::new(),
            purge: false,
            retain: RETAIN_DEFAULT,
            extra_edits_retained: EXTRA_EDITS_RETAINED_DEFAULT,
            max_extra_edits_segments: MAX_EXTRA_EDITS_SEGMENTS_DEFAULT,
            safemode_min_datanodes: 0,
            http: "0.0.0.0:0".into(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Status {
    pub state: &'static str,
    pub applied: u64,
    pub checkpoint: u64,
    pub files: u64,
}

/// `EditLogTailer` sleep after one pass (`EditLogTailer.java` 554-564).
/// A configured max below the period disables backoff (`EditLogTailer.java` 228-233).
#[must_use]
pub fn next_sleep_ms(current_ms: u64, period_ms: u64, max_ms: u64, edits: u64) -> u64 {
    if edits == 0 && max_ms > 0 {
        let base = if current_ms == 0 { 1 } else { current_ms };
        max_ms.min(base.saturating_mul(2))
    } else {
        period_ms
    }
}

/// `StandbyCheckpointer` txn and time triggers (`StandbyCheckpointer.java` 462-474).
#[must_use]
pub fn need_checkpoint(uncheckpointed: u64, secs_since: u64, txns: u64, period_secs: u64) -> bool {
    uncheckpointed >= txns || secs_since >= period_secs
}

pub fn config_from_extra(
    extra: &std::collections::BTreeMap<String, String>,
) -> Result<FollowConfig, HdfsError> {
    let period_ms = duration::read_time(
        extra,
        "dfs.ha.tail-edits.period",
        i64::try_from(TAIL_PERIOD_DEFAULT).unwrap_or(i64::MAX),
        TimeUnit::Seconds,
        TimeUnit::Millis,
    )?;
    let mut max_ms = duration::read_time(
        extra,
        "dfs.ha.tail-edits.period.backoff-max",
        i64::try_from(TAIL_BACKOFF_MAX_DEFAULT).unwrap_or(0),
        TimeUnit::Seconds,
        TimeUnit::Millis,
    )?;
    if max_ms > 0 && max_ms < period_ms {
        tracing::warn!(
            max_ms,
            period_ms,
            "dfs.ha.tail-edits.period.backoff-max is below the tail period; backoff is off"
        );
        max_ms = 0;
    }
    let checkpoint_secs = duration::read_time(
        extra,
        "dfs.namenode.checkpoint.period",
        i64::try_from(CHECKPOINT_PERIOD_DEFAULT).unwrap_or(i64::MAX),
        TimeUnit::Seconds,
        TimeUnit::Seconds,
    )?;
    let check_secs = duration::read_time(
        extra,
        "dfs.namenode.checkpoint.check.period",
        i64::try_from(CHECKPOINT_CHECK_DEFAULT).unwrap_or(i64::MAX),
        TimeUnit::Seconds,
        TimeUnit::Seconds,
    )?;
    let checkpoint_check = check_secs.min(checkpoint_secs);
    // The tail quorum uses the select-input-streams timeout
    // (`QuorumJournalManager.java` 169-171, 550-551). The roll below is
    // `NamenodeProtocol.rollEditLog`, not a journal write.
    let roll_edit = duration::read_time(
        extra,
        "dfs.ha.tail-edits.rolledits.timeout",
        60,
        TimeUnit::Seconds,
        TimeUnit::Millis,
    )?;
    let roll_rpc = duration::read_time(
        extra,
        "dfs.ha.log-roll.rpc.timeout",
        20_000,
        TimeUnit::Millis,
        TimeUnit::Millis,
    )?;
    let log_roll_period_ms = duration::read_time(
        extra,
        "dfs.ha.log-roll.period",
        120,
        TimeUnit::Seconds,
        TimeUnit::Millis,
    )?;
    let _operations = duration::read_time(
        extra,
        "dfs.qjm.operations.timeout",
        60_000,
        TimeUnit::Millis,
        TimeUnit::Millis,
    )?;
    let select_ms = duration::read_time(
        extra,
        "dfs.qjournal.select-input-streams.timeout.ms",
        20_000,
        TimeUnit::Millis,
        TimeUnit::Millis,
    )?;
    let http_open = duration::read_time(
        extra,
        "dfs.qjournal.http.open.timeout.ms",
        60_000,
        TimeUnit::Millis,
        TimeUnit::Millis,
    )?;
    let http_read = duration::read_time(
        extra,
        "dfs.qjournal.http.read.timeout.ms",
        60_000,
        TimeUnit::Millis,
        TimeUnit::Millis,
    )?;
    Ok(FollowConfig {
        period: duration::as_duration(period_ms),
        max_sleep: duration::as_duration(max_ms),
        in_progress: extra_bool(extra, "dfs.ha.tail-edits.in-progress"),
        checkpoint_period: duration::as_duration(checkpoint_secs.saturating_mul(1000)),
        checkpoint_check: duration::as_duration(checkpoint_check.saturating_mul(1000)),
        checkpoint_txns: extra_u64(
            extra,
            "dfs.namenode.checkpoint.txns",
            CHECKPOINT_TXNS_DEFAULT,
        ),
        select_timeout: duration::as_duration(select_ms),
        http_open: duration::as_duration(http_open),
        http_read: duration::as_duration(http_read),
        purge: extra_bool(extra, "dfs.namenode.retention.purge"),
        retain: extra_u32(
            extra,
            "dfs.namenode.num.checkpoints.retained",
            RETAIN_DEFAULT,
        ),
        extra_edits_retained: extra_u64(
            extra,
            "dfs.namenode.num.extra.edits.retained",
            EXTRA_EDITS_RETAINED_DEFAULT,
        ),
        max_extra_edits_segments: usize::try_from(extra_u64(
            extra,
            "dfs.namenode.max.extra.edits.segments.retained",
            MAX_EXTRA_EDITS_SEGMENTS_DEFAULT as u64,
        ))
        .unwrap_or(MAX_EXTRA_EDITS_SEGMENTS_DEFAULT),
        safemode_min_datanodes: extra_u32(extra, "dfs.namenode.safemode.min.datanodes", 0),
        http: extra
            .get("dfs.namenode.http-address")
            .filter(|value| !value.is_empty())
            .cloned()
            .unwrap_or_else(|| "0.0.0.0:0".into()),
        upload_to: other_http(extra),
        transfer_timeout: crate::standby::image_transfer_timeout(extra)?,
        log_roll_period_ms,
        roll_rpc_timeout: duration::as_duration(roll_rpc.max(0)),
        roll_timeout: duration::as_duration(roll_edit.max(0)),
        roll_retries: extra_u32(extra, "dfs.ha.tail-edits.namenode-retries", 3),
        roll_targets: other_rpc(extra),
    })
}

/// Other NameNodes' `dfs.namenode.http-address.<ns>.<id>`, as
/// `StandbyCheckpointer.setNameNodeAddresses` looks them up.
fn other_http(extra: &std::collections::BTreeMap<String, String>) -> Vec<String> {
    let Some(ns) = extra.get("dfs.nameservices") else {
        return Vec::new();
    };
    let Some(mine) = extra.get("dfs.ha.namenode.id") else {
        return Vec::new();
    };
    let Some(nodes) = extra.get(&format!("dfs.ha.namenodes.{ns}")) else {
        return Vec::new();
    };
    nodes
        .split(',')
        .map(str::trim)
        .filter(|id| !id.is_empty() && *id != mine)
        .filter_map(|id| extra.get(&format!("dfs.namenode.http-address.{ns}.{id}")))
        .filter(|addr| !addr.is_empty())
        .map(|addr| {
            if addr.starts_with("http://") || addr.starts_with("https://") {
                addr.clone()
            } else {
                format!("http://{addr}")
            }
        })
        .collect()
}

/// Other NameNodes' `dfs.namenode.rpc-address.<ns>.<id>`.
/// `EditLogTailer` calls `rollEditLog` on these (`EditLogTailer.java` 419-421).
fn other_rpc(extra: &std::collections::BTreeMap<String, String>) -> Vec<String> {
    let Some(ns) = extra.get("dfs.nameservices") else {
        return Vec::new();
    };
    let Some(mine) = extra.get("dfs.ha.namenode.id") else {
        return Vec::new();
    };
    let Some(nodes) = extra.get(&format!("dfs.ha.namenodes.{ns}")) else {
        return Vec::new();
    };
    nodes
        .split(',')
        .map(str::trim)
        .filter(|id| !id.is_empty() && *id != mine)
        .filter_map(|id| extra.get(&format!("dfs.namenode.rpc-address.{ns}.{id}")))
        .filter(|addr| !addr.is_empty())
        .cloned()
        .collect()
}

fn extra_u64(extra: &std::collections::BTreeMap<String, String>, key: &str, default: u64) -> u64 {
    extra
        .get(key)
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn extra_u32(extra: &std::collections::BTreeMap<String, String>, key: &str, default: u32) -> u32 {
    extra
        .get(key)
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn extra_bool(extra: &std::collections::BTreeMap<String, String>, key: &str) -> bool {
    extra
        .get(key)
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

/// One tail. A journal failure returns 0 so the caller sleeps and retries.
pub fn tail_pass<R: JournalRead>(
    standby: &mut MemoryStandby,
    uri: &QuorumUri,
    in_progress: bool,
    dump: bool,
    io: &mut R,
) -> u64 {
    let since = standby
        .applied()
        .checked_add(1)
        .unwrap_or(standby.applied());
    match qtail::select_input_streams(uri, since, standby.storage(), in_progress, io) {
        Ok(tail) => match standby.apply_tail(&tail, dump) {
            Ok(loaded) => {
                crate::process::publish_namespace(standby.namespace().clone(), standby.applied());
                loaded
            }
            Err(err) => {
                tracing::warn!(%err, "standby could not apply edits; will try again");
                0
            }
        },
        Err(err) => {
            tracing::warn!(%err, "standby journal read failed; will try again");
            0
        }
    }
}

struct Shared {
    status: Mutex<Status>,
    rss_kb: AtomicU64,
}

/// Tail until `stop` is set. Binds the status HTTP listener first and prints
/// `standby-http-port <port>` so another machine can curl it.
pub fn follow_qjournal(
    shared_edits: &str,
    name_dir: &std::path::Path,
    config: &FollowConfig,
    stop: &AtomicBool,
) -> Result<(), HdfsError> {
    let uri = qtail::parse_quorum(shared_edits)?;
    let mut io = TcpQuorum::with_limits(
        &uri,
        config.select_timeout,
        config.http_open,
        config.http_read,
    );
    follow_with(&uri, name_dir, config, stop, &mut io)
}

pub fn follow_with<R: JournalRead>(
    uri: &QuorumUri,
    name_dir: &std::path::Path,
    config: &FollowConfig,
    stop: &AtomicBool,
    io: &mut R,
) -> Result<(), HdfsError> {
    let mut standby = MemoryStandby::open(name_dir)?;
    let shared = Arc::new(Shared {
        status: Mutex::new(Status {
            state: "standby",
            applied: standby.applied(),
            checkpoint: standby.checkpoint_txid(),
            files: standby.files(),
        }),
        rss_kb: AtomicU64::new(rss_kb()),
    });
    let listener = TcpListener::bind(&config.http)
        .map_err(|err| HdfsError::Protocol(format!("standby HTTP {}: {err}", config.http)))?;
    listener
        .set_nonblocking(false)
        .map_err(|err| HdfsError::Protocol(format!("standby HTTP: {err}")))?;
    let port = listener
        .local_addr()
        .map_err(|err| HdfsError::Protocol(format!("standby HTTP: {err}")))?
        .port();
    println!("standby-http-port {port}");
    let _ = std::io::Write::flush(&mut std::io::stdout());
    let http_stop = Arc::new(AtomicBool::new(false));
    let http = serve_status(listener, Arc::clone(&shared), Arc::clone(&http_stop));
    let mut last_checkpoint = Instant::now();
    let mut last_check = Instant::now();
    let mut last_roll = Instant::now();
    let mut last_roll_txid: Option<u64> = None;
    let mut sleep_ms = duration_ms(config.period);
    let period_ms = duration_ms(config.period);
    let max_ms = duration_ms(config.max_sleep);
    while !stop.load(Ordering::SeqCst) {
        if !config.roll_targets.is_empty()
            && crate::roll::should_trigger_roll(
                config.log_roll_period_ms,
                elapsed_ms(last_roll),
                last_roll_txid,
                standby.applied(),
            )
        {
            match crate::roll::trigger_active_log_roll(
                &config.roll_targets,
                config.roll_rpc_timeout,
                config.roll_timeout,
                config.roll_retries,
            ) {
                Ok(()) => {
                    last_roll = Instant::now();
                    last_roll_txid = Some(standby.applied());
                }
                Err(err) => {
                    tracing::warn!(%err, "unable to trigger a roll of the active namenode");
                }
            }
        }
        if stop.load(Ordering::SeqCst) {
            break;
        }
        let edits = tail_pass(&mut standby, uri, config.in_progress, false, io);
        publish_status(&shared, &standby);
        if last_check.elapsed() >= config.checkpoint_check && !stop.load(Ordering::SeqCst) {
            last_check = Instant::now();
            let uncheckpointed = standby.applied().saturating_sub(standby.checkpoint_txid());
            let secs = last_checkpoint.elapsed().as_secs();
            if uncheckpointed > 0
                && need_checkpoint(
                    uncheckpointed,
                    secs,
                    config.checkpoint_txns,
                    config.checkpoint_period.as_secs(),
                )
            {
                match standby.save() {
                    Ok(true) => {
                        last_checkpoint = Instant::now();
                        let image = name_dir
                            .join("current")
                            .join(format!("fsimage_{:019}", standby.checkpoint_txid()));
                        let mut failures = 0usize;
                        for target in &config.upload_to {
                            match crate::standby::upload_image(
                                target,
                                &name_dir.join("current"),
                                &image,
                                standby.checkpoint_txid(),
                                config.transfer_timeout,
                            ) {
                                Ok(crate::standby::UploadResult::Success) => {
                                    tracing::info!(%target, "uploaded checkpoint");
                                }
                                Ok(crate::standby::UploadResult::OldTransaction) => {
                                    tracing::info!(%target, "active already has this checkpoint");
                                }
                                Ok(crate::standby::UploadResult::NotActive) => {
                                    tracing::info!(%target, "peer is not active; checkpoint stays local");
                                }
                                Err(err) => {
                                    tracing::warn!(%target, %err, "checkpoint upload failed");
                                    failures += 1;
                                }
                            }
                        }
                        if !config.upload_to.is_empty() && failures > config.upload_to.len() / 2 {
                            tracing::warn!("checkpoint upload failed for a majority of peers");
                        }
                        if config.purge {
                            let current = name_dir.join("current");
                            if let Err(err) = purge_images(&current, config.retain) {
                                tracing::warn!(%err, "standby image retention failed");
                            } else if let Some(min_image_txid) =
                                oldest_retained_image_txid(&current)
                            {
                                // Match Hadoop 3.5.0 `NNStorageRetentionManager.purgeOldStorage`
                                // (`NNStorageRetentionManager.java` 125-171) & `FSEditLog.purgeLogsOlderThan`
                                // (`FSEditLog.java` 1522): read-only standby purges local edit segments
                                // without calling QJM `newEpoch` (which would fence the active NameNode).
                                let local_segs = list_finalized_local_edits(&current);
                                let purge_from = compute_purge_logs_from(
                                    min_image_txid,
                                    &local_segs,
                                    config.extra_edits_retained,
                                    config.max_extra_edits_segments,
                                );
                                if let Err(err) = purge_local_edits(&current, purge_from) {
                                    tracing::warn!(%err, purge_from, "standby local edit-log purge failed");
                                }
                            }
                        }
                    }
                    Ok(false) => {}
                    Err(err) => {
                        tracing::warn!(%err, "standby checkpoint failed; will try again");
                    }
                }
                publish_status(&shared, &standby);
            }
        }
        sleep_ms = next_sleep_ms(sleep_ms, period_ms, max_ms, edits);
        if wait_stop(stop, Duration::from_millis(sleep_ms)) {
            break;
        }
    }
    http_stop.store(true, Ordering::SeqCst);
    let _ = TcpStream::connect(("127.0.0.1", port));
    let _ = http.join();
    let peak = rss_kb().max(shared.rss_kb.load(Ordering::SeqCst));
    println!("standby rss={peak}");
    let _ = std::io::Write::flush(&mut std::io::stdout());
    Ok(())
}

fn publish_status(shared: &Shared, standby: &MemoryStandby) {
    if let Ok(mut status) = shared.status.lock() {
        status.state = "standby";
        status.applied = standby.applied();
        status.checkpoint = standby.checkpoint_txid();
        status.files = standby.files();
    }
    let sample = rss_kb();
    shared.rss_kb.fetch_max(sample, Ordering::SeqCst);
}

fn serve_status(
    listener: TcpListener,
    shared: Arc<Shared>,
    stop: Arc<AtomicBool>,
) -> JoinHandle<()> {
    thread::spawn(move || {
        let _ = listener.set_nonblocking(true);
        while !stop.load(Ordering::SeqCst) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_read_timeout(Some(Duration::from_millis(200)));
                    let mut buf = [0u8; 1024];
                    let _ = stream.read(&mut buf);
                    let body = status_json(&shared);
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(response.as_bytes());
                }
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(50));
                }
                Err(_) => thread::sleep(Duration::from_millis(50)),
            }
        }
    })
}

fn status_json(shared: &Shared) -> String {
    let status = shared.status.lock().unwrap_or_else(|err| err.into_inner());
    format!(
        "{{\"beans\":[{{\"name\":\"Hadoop:service=NameNode,name=NameNodeStatus\",\"State\":\"{}\",\"LastAppliedTxId\":{},\"LastCheckpointTxId\":{},\"Files\":{}}}]}}",
        status.state, status.applied, status.checkpoint, status.files
    )
}

fn wait_stop(stop: &AtomicBool, total: Duration) -> bool {
    if total.is_zero() {
        return stop.load(Ordering::SeqCst);
    }
    let step = Duration::from_millis(50);
    let start = Instant::now();
    while start.elapsed() < total {
        if stop.load(Ordering::SeqCst) {
            return true;
        }
        thread::sleep(step.min(total.saturating_sub(start.elapsed())));
    }
    stop.load(Ordering::SeqCst)
}

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn elapsed_ms(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
}

fn rss_kb() -> u64 {
    let Ok(text) = std::fs::read_to_string("/proc/self/status") else {
        return 0;
    };
    for key in ["VmHWM:", "VmRSS:"] {
        if let Some(line) = text.lines().find(|line| line.starts_with(key)) {
            if let Some(value) = line.split_whitespace().nth(1) {
                if let Ok(kb) = value.parse::<u64>() {
                    return kb;
                }
            }
        }
    }
    0
}

/// Compute `minTxIdToKeep` for edit-log purge, matching Hadoop 3.5.0
/// `NNStorageRetentionManager.purgeOldStorage` (`NNStorageRetentionManager.java` 132-170).
///
/// Guarantees `result <= min_image_txid + 1`, so edit segments required to
/// replay past the oldest retained checkpoint are never purged.
#[must_use]
pub fn compute_purge_logs_from(
    min_image_txid: u64,
    finalized_segments: &[(u64, u64)],
    extra_edits_retained: u64,
    max_extra_edits_segments: usize,
) -> u64 {
    let minimum_required_txid = min_image_txid.saturating_add(1);
    let mut purge_logs_from = minimum_required_txid.saturating_sub(extra_edits_retained);

    let mut extra: Vec<(u64, u64)> = finalized_segments
        .iter()
        .copied()
        .filter(|&(start, end)| end >= purge_logs_from && start < minimum_required_txid)
        .collect();
    extra.sort_unstable();

    while extra.len() > max_extra_edits_segments {
        let (_, end) = extra.remove(0);
        purge_logs_from = end.saturating_add(1);
    }

    // Invariant from `NNStorageRetentionManager.java` 164-168.
    purge_logs_from.min(minimum_required_txid)
}

/// Oldest retained `fsimage_<txid>` in `current`, if any.
#[must_use]
pub fn oldest_retained_image_txid(current: &std::path::Path) -> Option<u64> {
    let mut oldest: Option<u64> = None;
    let Ok(entries) = std::fs::read_dir(current) else {
        return None;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(rest) = name.strip_prefix("fsimage_") else {
            continue;
        };
        if rest.contains('.') {
            continue;
        }
        if let Ok(txid) = rest.parse::<u64>() {
            oldest = Some(match oldest {
                Some(prev) => prev.min(txid),
                None => txid,
            });
        }
    }
    oldest
}

/// Parse finalized `edits_<start>-<end>` filenames in `current`.
#[must_use]
pub fn list_finalized_local_edits(current: &std::path::Path) -> Vec<(u64, u64)> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(current) else {
        return out;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if let Some(pair) = parse_finalized_edit_name(name) {
            out.push(pair);
        }
    }
    out.sort_unstable();
    out
}

fn parse_finalized_edit_name(name: &str) -> Option<(u64, u64)> {
    let rest = name.strip_prefix("edits_")?;
    if rest.starts_with("inprogress_") {
        return None;
    }
    let (a, b) = rest.split_once('-')?;
    let start = a.parse::<u64>().ok()?;
    let end = b.parse::<u64>().ok()?;
    if start == 0 || end < start {
        return None;
    }
    Some((start, end))
}

/// Remove finalized `edits_<start>-<end>` files in `current` with
/// `end < min_txid_to_keep`. Never deletes `edits_inprogress_*` or segments
/// covering `min_txid_to_keep` or later.
pub fn purge_local_edits(
    current: &std::path::Path,
    min_txid_to_keep: u64,
) -> Result<u32, HdfsError> {
    if min_txid_to_keep == 0 {
        return Ok(0);
    }
    let mut removed = 0u32;
    let entries = std::fs::read_dir(current)
        .map_err(|err| HdfsError::Protocol(format!("read {}: {err}", current.display())))?;
    for entry in entries {
        let entry = entry.map_err(|err| HdfsError::Protocol(err.to_string()))?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Some((_, end)) = parse_finalized_edit_name(name_str) else {
            continue;
        };
        if end < min_txid_to_keep {
            std::fs::remove_file(entry.path())
                .map_err(|err| HdfsError::Protocol(format!("remove {name_str}: {err}")))?;
            removed += 1;
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hdfs_proto::vendor::hadoop::hdfs::qjournal::{
        GetEditLogManifestResponseProto, GetJournaledEditsResponseProto,
    };
    use hdfs_proto::vendor::hadoop::hdfs::RemoteEditLogManifestProto;
    use prost::Message;

    struct Fake {
        methods: Vec<String>,
        fail_times: u32,
        calls: u32,
        stop: Arc<AtomicBool>,
    }

    impl JournalRead for Fake {
        fn rpc(
            &mut self,
            _index: usize,
            method: &str,
            _request: &[u8],
        ) -> Result<Vec<u8>, HdfsError> {
            self.methods.push(method.to_string());
            self.calls += 1;
            if self.calls >= 200 {
                self.stop.store(true, Ordering::SeqCst);
            }
            if method != "getEditLogManifest" && method != "getJournaledEdits" {
                return Err(HdfsError::Protocol(format!("write rpc {method}")));
            }
            if self.fail_times > 0 {
                self.fail_times -= 1;
                return Err(HdfsError::Protocol("journal down".into()));
            }
            if method == "getJournaledEdits" {
                return Ok(GetJournaledEditsResponseProto {
                    txn_count: 0,
                    edit_log: None,
                }
                .encode_to_vec());
            }
            Ok(GetEditLogManifestResponseProto {
                manifest: RemoteEditLogManifestProto {
                    logs: Vec::new(),
                    committed_txn_id: Some(0),
                },
                http_port: 8480,
                from_url: None,
            }
            .encode_to_vec())
        }

        fn http(&mut self, _index: usize, _port: u16, path: &str) -> Result<Vec<u8>, HdfsError> {
            self.methods.push(format!("HTTP {path}"));
            Err(HdfsError::Protocol("no segment".into()))
        }
    }

    #[test]
    fn sleep_backs_off_only_when_a_max_is_set() {
        assert_eq!(next_sleep_ms(1000, 1000, 0, 0), 1000);
        assert_eq!(next_sleep_ms(1000, 1000, 8000, 0), 2000);
        assert_eq!(next_sleep_ms(0, 1000, 8000, 0), 2);
        assert_eq!(next_sleep_ms(8000, 1000, 8000, 0), 8000);
        assert_eq!(next_sleep_ms(8000, 1000, 8000, 4), 1000);
    }

    #[test]
    fn checkpoint_triggers_match_the_standby_checkpointer() {
        assert!(!need_checkpoint(0, 10, 100, 3600));
        assert!(need_checkpoint(100, 0, 100, 3600));
        assert!(need_checkpoint(1, 3600, 1_000_000, 3600));
        assert!(!need_checkpoint(3, 10, 1_000_000, 3600));
    }

    #[test]
    fn backoff_below_the_period_is_disabled() {
        let mut extra = std::collections::BTreeMap::new();
        extra.insert("dfs.ha.tail-edits.period".into(), "60".into());
        extra.insert("dfs.ha.tail-edits.period.backoff-max".into(), "1".into());
        let config = config_from_extra(&extra).unwrap();
        assert_eq!(config.period, Duration::from_secs(60));
        assert_eq!(config.max_sleep, Duration::from_secs(0));
        extra.insert("dfs.ha.tail-edits.period".into(), "5s".into());
        let live = config_from_extra(&extra).unwrap();
        assert_eq!(live.period, Duration::from_secs(5));
        extra.insert(
            "dfs.qjournal.select-input-streams.timeout.ms".into(),
            "5s".into(),
        );
        let timed = config_from_extra(&extra).unwrap();
        assert_eq!(timed.select_timeout, Duration::from_secs(5));
        assert!(!config.purge);
        assert_eq!(config.retain, 2);
        assert_eq!(config.log_roll_period_ms, 120_000);
        assert_eq!(config.roll_retries, 3);
        assert_eq!(config.transfer_timeout, Duration::from_millis(60_000));
        extra.insert("dfs.image.transfer.timeout".into(), "10000".into());
        let bounded = config_from_extra(&extra).unwrap();
        assert_eq!(bounded.transfer_timeout, Duration::from_millis(10_000));
    }

    #[test]
    fn log_roll_period_follows_the_tailer_keys() {
        let mut extra = std::collections::BTreeMap::new();
        extra.insert("dfs.ha.log-roll.period".into(), "-1".into());
        let off = config_from_extra(&extra).unwrap();
        assert!(off.log_roll_period_ms < 0);
        assert!(!crate::roll::should_trigger_roll(
            off.log_roll_period_ms,
            1_000_000,
            None,
            9
        ));
        extra.insert("dfs.ha.log-roll.period".into(), "2m".into());
        extra.insert("dfs.nameservices".into(), "ns".into());
        extra.insert("dfs.ha.namenode.id".into(), "nn2".into());
        extra.insert("dfs.ha.namenodes.ns".into(), "nn1,nn2".into());
        extra.insert(
            "dfs.namenode.rpc-address.ns.nn1".into(),
            "127.0.0.1:8020".into(),
        );
        extra.insert(
            "dfs.namenode.rpc-address.ns.nn2".into(),
            "127.0.0.1:8021".into(),
        );
        let on = config_from_extra(&extra).unwrap();
        assert_eq!(on.log_roll_period_ms, 120_000);
        assert_eq!(on.roll_targets, vec!["127.0.0.1:8020".to_string()]);
        assert_eq!(on.roll_timeout, Duration::from_secs(60));
        assert_eq!(on.roll_rpc_timeout, Duration::from_millis(20_000));
    }

    #[test]
    fn a_long_tail_uses_only_read_rpcs_and_retries_a_down_journal() {
        let stop = Arc::new(AtomicBool::new(false));
        let mut fake = Fake {
            methods: Vec::new(),
            fail_times: 3,
            calls: 0,
            stop: Arc::clone(&stop),
        };
        let uri = qtail::parse_quorum("qjournal://127.0.0.1:1/ns").unwrap();
        let mut loaded = 0u64;
        let mut failures = 0u32;
        while !stop.load(Ordering::SeqCst) {
            let since = 1u64;
            match qtail::select_input_streams(&uri, since, "storage", false, &mut fake) {
                Ok(tail) => loaded += tail.limit,
                Err(_) => failures += 1,
            }
        }
        assert!(failures >= 3, "failures {failures}");
        assert_eq!(loaded, 0);
        assert!(fake.methods.len() >= 200, "{}", fake.methods.len());
        let before = fake.methods.len();
        crate::ha::tail_only_active_is_refused();
        assert_eq!(fake.methods.len(), before);
        for method in &fake.methods {
            assert!(
                method == "getEditLogManifest" || method == "getJournaledEdits",
                "{method}"
            );
        }
    }

    #[test]
    fn compute_purge_logs_from_respects_extra_edits_and_max_segments() {
        // min_image_txid = 100 -> minimum_required_txid = 101
        let segs = vec![(1, 20), (21, 40), (41, 60), (61, 80), (81, 100), (101, 120)];
        // Extra edits = 50 -> purge_from = 51, segments in [51..101) are (41,60), (61,80), (81,100) (3 segs)
        assert_eq!(compute_purge_logs_from(100, &segs, 50, 10), 51);
        // Cap max_extra_edits_segments = 1 -> drops (41,60) and (61,80), purge_from = 81
        assert_eq!(compute_purge_logs_from(100, &segs, 50, 1), 81);
        // Cap max_extra_edits_segments = 0 -> drops all extra segments, never exceeds 101
        assert_eq!(compute_purge_logs_from(100, &segs, 50, 0), 101);
        // Huge extra_edits_retained saturates at 0
        assert_eq!(compute_purge_logs_from(100, &segs, 1_000_000, 10_000), 0);
    }

    #[test]
    fn purge_local_edits_keeps_required_and_inprogress_segments() {
        let dir = std::env::temp_dir().join(format!("hdfs-follow-purge-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("edits_0000000000000000001-0000000000000000020"),
            b"a",
        )
        .unwrap();
        std::fs::write(
            dir.join("edits_0000000000000000021-0000000000000000040"),
            b"b",
        )
        .unwrap();
        std::fs::write(
            dir.join("edits_0000000000000000041-0000000000000000060"),
            b"c",
        )
        .unwrap();
        std::fs::write(dir.join("edits_inprogress_0000000000000000061"), b"d").unwrap();
        std::fs::write(dir.join("fsimage_0000000000000000040"), b"img").unwrap();

        assert_eq!(oldest_retained_image_txid(&dir), Some(40));
        let removed = purge_local_edits(&dir, 41).unwrap();
        assert_eq!(removed, 2);
        assert!(!dir
            .join("edits_0000000000000000001-0000000000000000020")
            .exists());
        assert!(!dir
            .join("edits_0000000000000000021-0000000000000000040")
            .exists());
        assert!(dir
            .join("edits_0000000000000000041-0000000000000000060")
            .exists());
        assert!(dir.join("edits_inprogress_0000000000000000061").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
