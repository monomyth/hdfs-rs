//! Network writer for an active NameNode.
//!
//! Hadoop 3.5.0's `QuorumJournalManager` fences with `getJournalState` and
//! `newEpoch`, recovers the newest unclosed segment, then `startLogSegment`,
//! `journal`, and `finalizeLogSegment`. Those calls go to
//! `qjournal://` JournalNodes on the QJournal RPC port. This type does not
//! open a local journal directory.
//!
//! The majority count is [`hdfs_journalnode::Quorum::write_majority`]. The
//! segment to sync is [`hdfs_journalnode::choose_recovery`], the same ordering
//! the local quorum uses for `recoverUnclosedSegment`.

use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hdfs_datanode::RpcClient;
use hdfs_journalnode::{choose_recovery, count_edits, JournalFormat, Quorum, RecoveryOffer};

use crate::editcommit::{EditBuf, GroupCommit};
use hdfs_proto::vendor::hadoop::hdfs::qjournal::{
    AcceptRecoveryRequestProto, FinalizeLogSegmentRequestProto, GetEditLogManifestRequestProto,
    GetEditLogManifestResponseProto, GetJournalStateRequestProto, GetJournalStateResponseProto,
    JournalIdProto, JournalRequestProto, NewEpochRequestProto, NewEpochResponseProto,
    PrepareRecoveryRequestProto, PrepareRecoveryResponseProto, PurgeLogsRequestProto,
    RequestInfoProto, StartLogSegmentRequestProto,
};
use hdfs_proto::vendor::hadoop::hdfs::{NamespaceInfoProto, StorageInfoProto};
use hdfs_proto::HdfsError;
use prost::Message;

use crate::active::{abort_quorum_write, FailoverController};

const PROTOCOL: &str = "org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol";
const PROTOCOL_VERSION: u64 = 1;
const RPC_TIMEOUT: Duration = Duration::from_secs(20);
/// After a majority answers, wait this long for the last journal before
/// treating it as failed. A blackholed journal must not hold promotion for
/// the full RPC timeout on every call.
const MAJORITY_GRACE: Duration = Duration::from_millis(250);
/// `HdfsServerConstants.INVALID_TXID`. A missing committed id is not this value.
const INVALID_TXID: u64 = (-12345i64) as u64;
/// `dfs.qjournal.queued-edits.limit.mb` default. A journal whose queued edits
/// would pass this is treated as too far behind, matching `IPCLoggerChannel`.
const QUEUED_EDITS_LIMIT: usize = 10 * 1024 * 1024;
#[cfg(test)]
static TEST_QUEUE_LIMIT: AtomicUsize = AtomicUsize::new(QUEUED_EDITS_LIMIT);

fn queue_limit() -> usize {
    #[cfg(test)]
    {
        TEST_QUEUE_LIMIT.load(Ordering::SeqCst)
    }
    #[cfg(not(test))]
    QUEUED_EDITS_LIMIT
}

/// One logger from `qjournal://host:port;host:port/journalId`.
struct Logger {
    host: String,
    rpc_port: u16,
    http_port: Option<u32>,
    from_url: Option<String>,
    serial: u64,
    out_of_sync: bool,
    /// Set by this journal's worker when a request actually fails.
    failed: Arc<AtomicBool>,
    /// True while this journal's worker is actively executing a job.
    busy: Arc<AtomicBool>,
    /// Bytes of journal edits queued for this journal and not yet finished.
    queued_bytes: Arc<AtomicUsize>,
    /// One queue per journal. Requests are sent in call order, matching
    /// Hadoop `IPCLoggerChannel`'s single-thread executor.
    jobs: Sender<JournalJob>,
}

struct JournalJob {
    method: String,
    request: Vec<u8>,
    queued: usize,
    index: usize,
    done: Sender<(usize, JournalAnswer)>,
}

#[derive(Debug)]
enum JournalAnswer {
    Ok(Vec<u8>),
    Failed(HdfsError),
    Pending,
}

/// Active writer aimed at a `qjournal://` quorum.
///
/// `open` only parses the URI. The first RPC is `getJournalState`.
pub struct QJournal {
    loggers: Vec<Logger>,
    journal_id: String,
    namespace: NamespaceInfoProto,
    layout_version: i32,
    epoch: Option<u64>,
    committed: Option<u64>,
    journal_calls: usize,
}

/// Epoch promised by `fence`, and the start txid `newEpoch` reported, if any.
pub struct Fence {
    pub epoch: u64,
    pub latest_segment: Option<u64>,
}

impl QJournal {
    /// Parse `uri`. Does not connect and does not create a directory.
    pub fn open(uri: &str, format: &JournalFormat) -> Result<Self, HdfsError> {
        let (mut loggers, journal_id) = parse_quorum(uri)?;
        if loggers.is_empty() {
            return Err(HdfsError::InvalidArgument(
                "a quorum journal needs a logger".into(),
            ));
        }
        for (index, logger) in loggers.iter_mut().enumerate() {
            logger.jobs = start_journal_worker(
                format!("{}:{}", logger.host, logger.rpc_port),
                index,
                Arc::clone(&logger.failed),
                Arc::clone(&logger.busy),
                Arc::clone(&logger.queued_bytes),
            );
        }
        Ok(Self {
            loggers,
            journal_id,
            namespace: namespace_info(format)?,
            layout_version: format.layout_version,
            epoch: None,
            committed: None,
            journal_calls: 0,
        })
    }

    #[cfg(test)]
    fn journal_calls(&self) -> usize {
        self.journal_calls
    }

    #[must_use]
    pub fn journal_id(&self) -> &str {
        &self.journal_id
    }

    #[must_use]
    pub fn epoch(&self) -> Option<u64> {
        self.epoch
    }

    /// `QuorumJournalManager.createNewUniqueEpoch`.
    ///
    /// The epoch is one above the highest `lastPromisedEpoch` from a write
    /// majority. An equal or lower epoch is not sent.
    pub fn fence(&mut self) -> Result<Fence, HdfsError> {
        self.fence_tracking(&AtomicBool::new(false))
    }

    /// [`Self::fence`], setting `fenced` as soon as `newEpoch` reaches a majority.
    pub fn fence_tracking(&mut self, fenced: &AtomicBool) -> Result<Fence, HdfsError> {
        // `Journal.getLastPromisedEpoch` and `Journal.newEpoch` call
        // `checkFormatted`. An unformatted JournalNode is
        // `JournalNotFormattedException`, not an epoch-0 vote, and this
        // method does not format it.
        let states = self.quorum("getJournalState", |journal, _index| {
            Ok(GetJournalStateRequestProto {
                jid: jid(&journal.journal_id),
                name_service_id: None,
            }
            .encode_to_vec())
        })?;
        let mut promised = Vec::new();
        for (index, bytes) in &states {
            let response = GetJournalStateResponseProto::decode(bytes.as_slice())
                .map_err(|err| HdfsError::Protocol(format!("getJournalState: {err}")))?;
            let logger = &mut self.loggers[*index];
            logger.http_port = Some(response.http_port);
            if response.from_url.is_some() {
                logger.from_url = response.from_url.clone();
            }
            promised.push(response.last_promised_epoch);
        }
        let max_promised = promised
            .into_iter()
            .max()
            .ok_or_else(|| HdfsError::Protocol("no journal reported a promised epoch".into()))?;
        let epoch = max_promised.checked_add(1).ok_or_else(|| {
            HdfsError::InvalidArgument(format!("promised epoch {max_promised} has no successor"))
        })?;
        if epoch == 0 || epoch > i64::MAX as u64 {
            return Err(HdfsError::InvalidArgument(format!(
                "epoch {epoch} is outside Java's positive long range"
            )));
        }
        let namespace = self.namespace.clone();
        let journal_id = self.journal_id.clone();
        let responses = self.quorum("newEpoch", move |_journal, _index| {
            Ok(NewEpochRequestProto {
                jid: jid(&journal_id),
                ns_info: namespace.clone(),
                epoch,
                name_service_id: None,
            }
            .encode_to_vec())
        })?;
        // A majority accepted the new epoch. A later decode failure must still
        // count as fenced: the previous writer can no longer journal.
        fenced.store(true, Ordering::SeqCst);
        self.epoch = Some(epoch);
        let mut latest = None;
        for (_, bytes) in &responses {
            let response = NewEpochResponseProto::decode(bytes.as_slice())
                .map_err(|err| HdfsError::Protocol(format!("newEpoch: {err}")))?;
            if let Some(start) = response.last_segment_tx_id {
                latest = Some(latest.map_or(start, |current: u64| current.max(start)));
            }
        }
        Ok(Fence {
            epoch,
            latest_segment: latest,
        })
    }

    /// `QuorumJournalManager.recoverUnclosedSegment` for `segment_txid`.
    ///
    /// `Ok(None)` means no logger in the prepare majority had that segment.
    /// `Ok(Some(end))` means a write majority finalized that end.
    pub fn recover_segment(&mut self, segment_txid: u64) -> Result<Option<u64>, HdfsError> {
        if segment_txid == 0 {
            return Err(HdfsError::InvalidArgument(
                "recovery segment txid is 0".into(),
            ));
        }
        let txid = segment_txid;
        self.wait_for_queued_edits();
        let prepared = self.quorum("prepareRecovery", move |journal, index| {
            Ok(PrepareRecoveryRequestProto {
                req_info: journal.request_info(index)?,
                segment_tx_id: txid,
            }
            .encode_to_vec())
        })?;
        let mut offers = Vec::new();
        for (_, bytes) in &prepared {
            let response = PrepareRecoveryResponseProto::decode(bytes.as_slice())
                .map_err(|err| HdfsError::Protocol(format!("prepareRecovery: {err}")))?;
            let (start, end, in_progress) = match response.segment_state {
                Some(state) => (
                    Some(state.start_tx_id),
                    Some(state.end_tx_id),
                    state.is_in_progress,
                ),
                None => (None, None, false),
            };
            offers.push(RecoveryOffer {
                start,
                end,
                in_progress,
                accepted_epoch: response.accepted_in_epoch.unwrap_or(0),
                last_writer_epoch: response.last_writer_epoch,
                committed_txid: usable_txid(response.last_committed_tx_id),
            });
        }
        let Some((source, chosen)) = choose_recovery(&offers)? else {
            return Ok(None);
        };
        let source = prepared
            .get(source)
            .map(|(index, _)| *index)
            .ok_or_else(|| {
                HdfsError::Protocol("recovery winner was not a prepared logger".into())
            })?;
        let url = self.fetch_url(source, chosen.start)?;
        let state = hdfs_proto::vendor::hadoop::hdfs::qjournal::SegmentStateProto {
            start_tx_id: chosen.start,
            end_tx_id: chosen.end,
            is_in_progress: chosen.in_progress,
        };
        self.quorum("acceptRecovery", move |journal, index| {
            Ok(AcceptRecoveryRequestProto {
                req_info: journal.request_info(index)?,
                state_to_accept: state,
                from_url: url.clone(),
            }
            .encode_to_vec())
        })?;
        let start = chosen.start;
        let end = chosen.end;
        self.quorum("finalizeLogSegment", move |journal, index| {
            Ok(FinalizeLogSegmentRequestProto {
                req_info: journal.request_info(index)?,
                start_tx_id: start,
                end_tx_id: end,
            }
            .encode_to_vec())
        })?;
        Ok(Some(end))
    }

    /// `QuorumJournalManager.startLogSegment`.
    pub fn start_segment(&mut self, txid: u64) -> Result<(), HdfsError> {
        self.require_epoch()?;
        self.wait_for_queued_edits();
        let layout = self.layout_version;
        let results = self.fanout("startLogSegment", true, move |journal, index| {
            Ok(StartLogSegmentRequestProto {
                req_info: journal.request_info(index)?,
                txid,
                layout_version: Some(layout),
            }
            .encode_to_vec())
        })?;
        let stored = require_majority("startLogSegment", self.loggers.len(), &results)?;
        for (index, _) in &stored {
            self.loggers[*index].out_of_sync = false;
            self.loggers[*index].failed.store(false, Ordering::SeqCst);
        }
        Ok(())
    }

    /// `QuorumOutputStream.flushAndSync` / `journal`.
    ///
    /// Loggers that missed an earlier batch in this segment are not asked.
    /// The call succeeds only when a write majority stored this batch.
    pub fn journal(
        &mut self,
        segment_txid: u64,
        first_txid: u64,
        records: &[u8],
    ) -> Result<(), HdfsError> {
        self.require_epoch()?;
        self.journal_calls = self.journal_calls.saturating_add(1);
        let num_txns = u32::try_from(count_edits(records)?).map_err(|_| {
            HdfsError::InvalidArgument(format!("edit batch has more than {} ops", u32::MAX))
        })?;
        let owned = records.to_vec();
        let mut was_out_of_sync = Vec::with_capacity(self.loggers.len());
        for logger in &mut self.loggers {
            if !logger.out_of_sync && logger.failed.load(Ordering::SeqCst) {
                logger.out_of_sync = true;
                let node = format!("{}:{}", logger.host, logger.rpc_port);
                crate::metrics::nn_metrics().record_journal_node_failure(&node);
            }
            was_out_of_sync.push(logger.out_of_sync);
        }
        let sync_started = std::time::Instant::now();
        let results = self.fanout("journal", false, move |journal, index| {
            Ok(JournalRequestProto {
                req_info: journal.request_info(index)?,
                first_txn_id: first_txid,
                num_txns,
                records: owned.clone(),
                segment_txn_id: segment_txid,
                name_service_id: None,
            }
            .encode_to_vec())
        })?;
        crate::metrics::nn_metrics().record_journal_sync(sync_started.elapsed());
        for (index, result) in results.iter().enumerate() {
            if matches!(result, JournalAnswer::Failed(_)) {
                self.loggers[index].out_of_sync = true;
                self.loggers[index].failed.store(true, Ordering::SeqCst);
                if !was_out_of_sync[index] {
                    let node = format!(
                        "{}:{}",
                        self.loggers[index].host, self.loggers[index].rpc_port
                    );
                    crate::metrics::nn_metrics().record_journal_node_failure(&node);
                }
            }
        }
        if let Err(err) = require_majority("journal", self.loggers.len(), &results) {
            crate::metrics::nn_metrics().record_journal_quorum_error();
            return Err(err);
        }
        if num_txns > 0 {
            let last = first_txid
                .checked_add(u64::from(num_txns) - 1)
                .ok_or_else(|| HdfsError::InvalidArgument("journal txid overflowed".into()))?;
            self.committed = Some(self.committed.map_or(last, |current| current.max(last)));
        }
        Ok(())
    }

    /// `QuorumJournalManager.finalizeLogSegment`.
    pub fn finalize_segment(&mut self, start_txid: u64, end_txid: u64) -> Result<(), HdfsError> {
        self.require_epoch()?;
        self.wait_for_queued_edits();
        let results = self.fanout("finalizeLogSegment", false, move |journal, index| {
            Ok(FinalizeLogSegmentRequestProto {
                req_info: journal.request_info(index)?,
                start_tx_id: start_txid,
                end_tx_id: end_txid,
            }
            .encode_to_vec())
        })?;
        require_majority("finalizeLogSegment", self.loggers.len(), &results)?;
        Ok(())
    }

    /// `QuorumJournalManager.purgeLogsOlderThan` (`QuorumJournalManager.java` 466-471).
    /// Best-effort purge of finalized segments strictly older than `min_tx_id_to_keep`.
    pub fn purge_logs_older_than(&mut self, min_tx_id_to_keep: u64) -> Result<(), HdfsError> {
        if min_tx_id_to_keep == 0 {
            return Ok(());
        }
        self.require_epoch()?;
        let results = self.fanout("purgeLogs", false, move |journal, index| {
            Ok(PurgeLogsRequestProto {
                req_info: journal.request_info(index)?,
                min_tx_id_to_keep,
            }
            .encode_to_vec())
        })?;
        let ok_count = results
            .iter()
            .filter(|ans| matches!(ans, JournalAnswer::Ok(_)))
            .count();
        if ok_count == 0 && !results.is_empty() {
            tracing::warn!(
                min_tx_id_to_keep,
                "purgeLogsOlderThan failed on all JournalNodes"
            );
        }
        Ok(())
    }

    /// Highest committed txid and finalized end visible to a write majority.
    pub fn horizon(&mut self) -> Result<(u64, u64), HdfsError> {
        let journal_id = self.journal_id.clone();
        let responses = self.quorum("getEditLogManifest", move |_journal, _index| {
            Ok(GetEditLogManifestRequestProto {
                jid: jid(&journal_id),
                since_tx_id: 1,
                in_progress_ok: Some(false),
                name_service_id: None,
            }
            .encode_to_vec())
        })?;
        let mut committed = 0u64;
        let mut finalized = 0u64;
        for (_, bytes) in &responses {
            let response = GetEditLogManifestResponseProto::decode(bytes.as_slice())
                .map_err(|err| HdfsError::Protocol(format!("getEditLogManifest: {err}")))?;
            committed = committed.max(usable_txid(response.manifest.committed_txn_id));
            for log in &response.manifest.logs {
                if log.is_in_progress != Some(true) {
                    finalized = finalized.max(log.end_tx_id);
                }
            }
        }
        Ok((committed, finalized))
    }

    fn require_epoch(&self) -> Result<u64, HdfsError> {
        self.epoch.ok_or_else(|| {
            HdfsError::Protocol("journal epoch is not established; fence first".into())
        })
    }

    fn request_info(&mut self, index: usize) -> Result<RequestInfoProto, HdfsError> {
        let epoch = self.require_epoch()?;
        let logger = &mut self.loggers[index];
        let serial = logger.serial;
        logger.serial = logger
            .serial
            .checked_add(1)
            .ok_or_else(|| HdfsError::Protocol(format!("journal {index} ipc serial overflowed")))?;
        Ok(RequestInfoProto {
            journal_id: jid(&self.journal_id),
            epoch,
            ipc_serial_number: serial,
            committed_tx_id: self.committed,
            name_service_id: None,
        })
    }

    fn fetch_url(&self, index: usize, segment_txid: u64) -> Result<String, HdfsError> {
        let logger = &self.loggers[index];
        let Some(http_port) = logger.http_port else {
            return Err(HdfsError::Protocol(format!(
                "journal {} has no http endpoint for recovery",
                logger.host
            )));
        };
        // `IPCLoggerChannel.getHttpServerURI` keeps the scheme and port from
        // `fromURL` and dials the host from the qjournal address. The
        // JournalNode's own host, including `0.0.0.0`, is not the dial target.
        let base = journal_http_base(&logger.host, logger.from_url.as_deref(), http_port)?;
        let storage = storage_info(&self.namespace);
        Ok(format!(
            "{base}/getJournal?jid={}&segmentTxId={segment_txid}&storageInfo={}&inProgressOk=true",
            url_encode(&self.journal_id),
            url_encode(&storage),
        ))
    }

    fn quorum(
        &mut self,
        method: &str,
        build: impl Fn(&mut Self, usize) -> Result<Vec<u8>, HdfsError>,
    ) -> Result<Vec<(usize, Vec<u8>)>, HdfsError> {
        let results = self.fanout(method, true, build)?;
        let ok = require_majority(method, self.loggers.len(), &results)?;
        Ok(ok)
    }

    fn fanout(
        &mut self,
        method: &str,
        every_logger: bool,
        mut build: impl FnMut(&mut Self, usize) -> Result<Vec<u8>, HdfsError>,
    ) -> Result<Vec<JournalAnswer>, HdfsError> {
        let mut results: Vec<Option<JournalAnswer>> =
            (0..self.loggers.len()).map(|_| None).collect();
        let (done, reply) = mpsc::channel();
        let mut pending = 0usize;
        for index in 0..self.loggers.len() {
            if !every_logger && self.loggers[index].out_of_sync {
                results[index] = Some(JournalAnswer::Failed(HdfsError::Protocol(
                    "journal is out of sync until the next segment".into(),
                )));
                continue;
            }
            if method == "startLogSegment"
                && (self.loggers[index].out_of_sync
                    || self.loggers[index].failed.load(Ordering::SeqCst))
                && self.loggers[index].busy.load(Ordering::SeqCst)
            {
                results[index] = Some(JournalAnswer::Failed(HdfsError::Protocol(
                    "journal reconnect already in progress".into(),
                )));
                continue;
            }
            match build(self, index) {
                Ok(bytes) => {
                    let queued = if method == "journal" { bytes.len() } else { 0 };
                    if queued > 0 && !reserve_queue(&self.loggers[index].queued_bytes, queued) {
                        self.loggers[index].out_of_sync = true;
                        results[index] = Some(JournalAnswer::Failed(HdfsError::Protocol(format!(
                            "journal {index} is too far behind"
                        ))));
                        continue;
                    }
                    self.loggers[index]
                        .jobs
                        .send(JournalJob {
                            method: method.to_string(),
                            request: bytes,
                            queued,
                            index,
                            done: done.clone(),
                        })
                        .map_err(|_| {
                            HdfsError::Protocol(format!("journal {index} worker stopped"))
                        })?;
                    pending += 1;
                }
                Err(err) => results[index] = Some(JournalAnswer::Failed(err)),
            }
        }
        drop(done);
        let need = hdfs_journalnode::Quorum::write_majority(self.loggers.len());
        let mut ok = results
            .iter()
            .filter(|item| matches!(item, Some(JournalAnswer::Ok(_))))
            .count();
        let early_majority = method == "journal";
        let mut grace_deadline = None;
        while pending > 0 {
            if early_majority && ok >= need {
                break;
            }
            if ok >= need && grace_deadline.is_none() {
                grace_deadline = Some(std::time::Instant::now() + MAJORITY_GRACE);
            }
            let wait = match grace_deadline {
                Some(deadline) => deadline.saturating_duration_since(std::time::Instant::now()),
                None => RPC_TIMEOUT.saturating_mul(2),
            };
            if wait.is_zero() {
                break;
            }
            match reply.recv_timeout(wait) {
                Ok((index, answer)) => {
                    if matches!(answer, JournalAnswer::Ok(_)) {
                        ok += 1;
                    }
                    if let Some(slot) = results.get_mut(index) {
                        *slot = Some(answer);
                    }
                    pending = pending.saturating_sub(1);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => break,
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        Ok(results
            .into_iter()
            .map(|item| item.unwrap_or(JournalAnswer::Pending))
            .collect())
    }

    /// A `journal` call can return at majority while one logger is still
    /// writing. Segment rolls wait until healthy loggers finish queued edits,
    /// without blocking for the full RPC timeout on a dead or blackholed one.
    fn wait_for_queued_edits(&self) {
        let need = hdfs_journalnode::Quorum::write_majority(self.loggers.len());
        let deadline = std::time::Instant::now() + RPC_TIMEOUT;
        let mut grace_deadline: Option<std::time::Instant> = None;
        while std::time::Instant::now() < deadline {
            let all_active_drained = self.loggers.iter().all(|logger| {
                logger.out_of_sync
                    || logger.failed.load(Ordering::SeqCst)
                    || logger.queued_bytes.load(Ordering::SeqCst) == 0
            });
            if all_active_drained {
                return;
            }
            let drained = self
                .loggers
                .iter()
                .filter(|logger| {
                    !logger.out_of_sync
                        && !logger.failed.load(Ordering::SeqCst)
                        && logger.queued_bytes.load(Ordering::SeqCst) == 0
                })
                .count();
            if drained >= need {
                let grace = *grace_deadline
                    .get_or_insert_with(|| std::time::Instant::now() + MAJORITY_GRACE);
                if std::time::Instant::now() >= grace {
                    return;
                }
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

fn start_journal_worker(
    addr: String,
    index: usize,
    failed: Arc<AtomicBool>,
    busy: Arc<AtomicBool>,
    queued_bytes: Arc<AtomicUsize>,
) -> Sender<JournalJob> {
    let (tx, rx) = mpsc::channel::<JournalJob>();
    std::thread::spawn(move || {
        let mut rpc: Option<RpcClient<TcpStream>> = None;
        while let Ok(job) = rx.recv() {
            busy.store(true, Ordering::SeqCst);
            let answer = match rpc_persistent(&mut rpc, &addr, index, &job.method, &job.request) {
                Ok(bytes) => JournalAnswer::Ok(bytes),
                Err(err) => {
                    failed.store(true, Ordering::SeqCst);
                    JournalAnswer::Failed(err)
                }
            };
            busy.store(false, Ordering::SeqCst);
            if job.queued > 0 {
                queued_bytes.fetch_sub(job.queued, Ordering::SeqCst);
            }
            let _ = job.done.send((job.index, answer));
        }
    });
    tx
}

fn reserve_queue(queued: &AtomicUsize, size: usize) -> bool {
    loop {
        let current = queued.load(Ordering::SeqCst);
        if current > 0 && current.saturating_add(size) > queue_limit() {
            return false;
        }
        if queued
            .compare_exchange(
                current,
                current.saturating_add(size),
                Ordering::SeqCst,
                Ordering::SeqCst,
            )
            .is_ok()
        {
            return true;
        }
    }
}

fn journal_client_id(index: usize) -> [u8; 16] {
    let mut id = [0x71u8; 16];
    id[..4].copy_from_slice(&std::process::id().to_le_bytes());
    id[4] = u8::try_from(index).unwrap_or(u8::MAX);
    id
}

fn open_journal_rpc(addr: &str, index: usize) -> Result<RpcClient<TcpStream>, HdfsError> {
    let stream = connect_timeout(addr)?;
    let _ = stream.set_nodelay(true);
    RpcClient::handshake(
        stream,
        "hdfs",
        journal_client_id(index),
        PROTOCOL,
        PROTOCOL_VERSION,
    )
}

fn connection_lost(err: &HdfsError) -> bool {
    match err {
        HdfsError::Unanswered(_) => true,
        HdfsError::Protocol(message) => {
            let lower = message.to_ascii_lowercase();
            lower.contains("broken pipe")
                || lower.contains("connection reset")
                || lower.contains("connection aborted")
                || lower.contains("not connected")
                || lower.contains("unexpected eof")
                || lower.contains("failed to fill whole buffer")
                || lower.contains("os error 32")
                || lower.contains("os error 104")
                || lower.contains("timed out")
        }
        HdfsError::Remote { .. } | HdfsError::StaleEpoch { .. } => false,
        _ => false,
    }
}

/// Reuse one RPC connection per JournalNode. A broken pipe or other I/O
/// failure drops that socket, reconnects, and retries the same call once.
/// Epoch and fencing errors stay on the live connection and are not retried.
fn rpc_persistent(
    slot: &mut Option<RpcClient<TcpStream>>,
    addr: &str,
    index: usize,
    method: &str,
    request: &[u8],
) -> Result<Vec<u8>, HdfsError> {
    if slot.is_none() {
        *slot = Some(open_journal_rpc(addr, index)?);
    }
    let first = slot
        .as_mut()
        .expect("journal rpc client")
        .call(method, request);
    match first {
        Ok(bytes) => Ok(bytes),
        Err(err) if connection_lost(&err) => {
            *slot = None;
            *slot = Some(open_journal_rpc(addr, index)?);
            slot.as_mut()
                .expect("journal rpc client")
                .call(method, request)
        }
        Err(err) => {
            if !matches!(err, HdfsError::Remote { .. } | HdfsError::StaleEpoch { .. }) {
                *slot = None;
            }
            Err(err)
        }
    }
}

/// Fenced `qjournal://` writer whose next segment is not open yet.
pub struct PreparedRemote<C: FailoverController> {
    quorum: QJournal,
    epoch: u64,
    next_txid: u64,
    confirm: C,
}

impl<C: FailoverController> PreparedRemote<C> {
    /// First txid of the segment that [`Self::open`] will start.
    #[must_use]
    pub fn next_txid(&self) -> u64 {
        self.next_txid
    }
}

impl<C: FailoverController + Clone> PreparedRemote<C> {
    /// Start the segment and sync `OP_START_LOG_SEGMENT`.
    pub fn open(mut self) -> Result<RemoteActiveWriter<C>, HdfsError> {
        self.confirm.confirm_lock()?;
        if let Err(err) = self.quorum.start_segment(self.next_txid) {
            abort_quorum_write(err);
        }
        self.confirm.confirm_lock()?;
        let records =
            hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::Start, self.next_txid);
        if let Err(err) = self
            .quorum
            .journal(self.next_txid, self.next_txid, &records)
        {
            abort_quorum_write(err);
        }
        let following = self.next_txid.checked_add(1).ok_or_else(|| {
            HdfsError::InvalidArgument(format!("txid {} has no successor", self.next_txid))
        })?;
        tracing::info!(
            epoch = self.epoch,
            segment = self.next_txid,
            "namenode is the edit log writer"
        );
        Ok(RemoteActiveWriter::from_open(
            self.quorum,
            self.epoch,
            self.next_txid,
            following,
            self.confirm,
        ))
    }
}

/// Fence and recover the newest unclosed segment. Does not open the next one.
pub fn prepare_qjournal<C: FailoverController + Clone>(
    uri: &str,
    format: &JournalFormat,
    last_applied: u64,
    controller: &C,
) -> Result<PreparedRemote<C>, HdfsError> {
    prepare_qjournal_tracking_fence(
        uri,
        format,
        last_applied,
        controller,
        &AtomicBool::new(false),
    )
}

/// [`prepare_qjournal`], recording whether `newEpoch` reached a majority.
pub fn prepare_qjournal_tracking_fence<C: FailoverController + Clone>(
    uri: &str,
    format: &JournalFormat,
    last_applied: u64,
    controller: &C,
    fenced: &AtomicBool,
) -> Result<PreparedRemote<C>, HdfsError> {
    controller.confirm_lock()?;
    let mut quorum = QJournal::open(uri, format)?;
    controller.confirm_lock()?;
    let fence = quorum.fence_tracking(fenced)?;
    let recovered = match fence.latest_segment {
        Some(start) => quorum.recover_segment(start)?,
        None => None,
    };
    let (committed, finalized) = quorum.horizon()?;
    let written = recovered
        .unwrap_or(0)
        .max(committed)
        .max(finalized)
        .max(last_applied);
    let next_txid = written
        .checked_add(1)
        .ok_or_else(|| HdfsError::InvalidArgument(format!("txid {written} has no successor")))?;
    if next_txid <= last_applied || (committed > 0 && next_txid <= committed) {
        return Err(HdfsError::Protocol(format!(
            "refusing to open txid {next_txid} at or behind the checkpoint"
        )));
    }
    Ok(PreparedRemote {
        quorum,
        epoch: fence.epoch,
        next_txid,
        confirm: controller.clone(),
    })
}

/// Become the edit-log writer for `uri`.
///
/// The same steps as [`crate::transition_to_active`]: fence, recover the
/// newest unclosed segment, start the next segment, and sync
/// `OP_START_LOG_SEGMENT`. The journals are the hosts in `uri`. No local
/// journal directory is opened.
pub fn transition_to_active_qjournal<C: FailoverController + Clone>(
    uri: &str,
    format: &JournalFormat,
    last_applied: u64,
    controller: &C,
) -> Result<RemoteActiveWriter<C>, HdfsError> {
    prepare_qjournal(uri, format, last_applied, controller)?.open()
}

/// Writer returned by [`transition_to_active_qjournal`].
pub struct RemoteActiveWriter<C: FailoverController> {
    shared: Arc<RemoteShared<C>>,
}

impl<C: FailoverController> Clone for RemoteActiveWriter<C> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

struct RemoteShared<C: FailoverController> {
    confirm: C,
    open: AtomicBool,
    quorum: Mutex<Option<QJournal>>,
    inner: Mutex<RemoteInner>,
    commit: GroupCommit,
}

struct RemoteInner {
    epoch: u64,
    segment_txid: u64,
    next_txid: u64,
    current: EditBuf,
    ready: EditBuf,
}

impl<C: FailoverController> RemoteActiveWriter<C> {
    fn from_open(
        quorum: QJournal,
        epoch: u64,
        segment_txid: u64,
        next_txid: u64,
        confirm: C,
    ) -> Self {
        Self {
            shared: Arc::new(RemoteShared {
                confirm,
                open: AtomicBool::new(true),
                quorum: Mutex::new(Some(quorum)),
                inner: Mutex::new(RemoteInner {
                    epoch,
                    segment_txid,
                    next_txid,
                    current: EditBuf::default(),
                    ready: EditBuf::default(),
                }),
                commit: GroupCommit::new(segment_txid),
            }),
        }
    }

    fn inner(&self) -> std::sync::MutexGuard<'_, RemoteInner> {
        self.shared
            .inner
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }

    fn quorum(&self) -> std::sync::MutexGuard<'_, Option<QJournal>> {
        self.shared
            .quorum
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }

    fn fence_writer(&self, err: HdfsError) -> HdfsError {
        self.shared.open.store(false, Ordering::SeqCst);
        self.quorum().take();
        self.shared.commit.abort(err.to_string());
        err
    }

    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.inner().epoch
    }

    #[must_use]
    pub fn segment_txid(&self) -> u64 {
        self.inner().segment_txid
    }

    #[must_use]
    pub fn next_txid(&self) -> u64 {
        self.inner().next_txid
    }

    /// How many `journal()` RPCs this writer has issued. Test accounting.
    #[cfg(test)]
    pub fn journal_calls(&self) -> usize {
        self.quorum()
            .as_ref()
            .map(QJournal::journal_calls)
            .unwrap_or(0)
    }

    /// Assign the next txid and append one encoded edit. Does not sync.
    pub fn append_encoded(&self, encoded: &[u8]) -> Result<u64, HdfsError> {
        if let Err(err) = self.shared.confirm.confirm_lock() {
            return Err(self.fence_writer(err));
        }
        if !self.shared.open.load(Ordering::SeqCst) {
            return Err(HdfsError::Protocol("failover lock is not held".into()));
        }
        let mut inner = self.inner();
        let txid = inner.next_txid;
        inner.current.append(txid, encoded)?;
        inner.next_txid = txid
            .checked_add(1)
            .ok_or_else(|| HdfsError::InvalidArgument(format!("txid {txid} has no successor")))?;
        Ok(txid)
    }

    /// Assign consecutive txids and append every namesystem edit from one RPC.
    pub fn append_edits(&self, edits: &[crate::process::PendingEdit]) -> Result<u64, HdfsError> {
        if edits.is_empty() {
            return Ok(self.inner().next_txid.saturating_sub(1));
        }
        let mut last = 0;
        for edit in edits {
            let txid = self.inner().next_txid;
            let encoded = hdfs_journalnode::encode_edit(edit.code, txid, &edit.body)?;
            last = self.append_encoded(&encoded)?;
        }
        Ok(last)
    }

    /// Wait until `txid` is durable, flushing a batch when this thread is the
    /// syncer. Does not need the namesystem lock.
    pub fn log_sync(&self, txid: u64) -> Result<(), HdfsError> {
        self.shared.commit.log_sync(txid, || self.flush_ready())
    }

    /// Sync every edit appended so far.
    pub fn drain(&self) -> Result<(), HdfsError> {
        crate::active::delay_journal_io_for_test();
        let txid = self.inner().next_txid.saturating_sub(1);
        if txid == 0 {
            return Ok(());
        }
        self.log_sync(txid)
    }

    fn flush_ready(&self) -> Result<u64, HdfsError> {
        let (segment, batch) = {
            let mut inner = self.inner();
            if inner.ready.is_empty() {
                let inner = &mut *inner;
                std::mem::swap(&mut inner.current, &mut inner.ready);
            }
            (inner.segment_txid, inner.ready.take())
        };
        if batch.is_empty() {
            return Ok(self.shared.commit.synced_txid());
        }
        let mut quorum = self.quorum();
        let Some(quorum) = quorum.as_mut() else {
            return Err(HdfsError::Protocol("failover lock is not held".into()));
        };
        if let Err(err) = quorum.journal(segment, batch.first_txid, &batch.records) {
            abort_quorum_write(err);
        }
        Ok(batch.last_txid)
    }

    /// Sync one segment-marker edit at the next transaction id.
    pub fn log(&mut self, marker: hdfs_journalnode::SegmentMarker) -> Result<u64, HdfsError> {
        self.drain()?;
        let txid = self.next_txid();
        let records = hdfs_journalnode::encode_marker(marker, txid);
        let assigned = self.append_encoded(&records)?;
        self.log_sync(assigned)?;
        Ok(assigned)
    }

    /// Sync one namesystem edit. `body` is the bytes after the txid.
    pub fn log_edit(&mut self, code: u8, body: &[u8]) -> Result<u64, HdfsError> {
        let txid = self.next_txid();
        let records = hdfs_journalnode::encode_edit(code, txid, body)?;
        let assigned = self.append_encoded(&records)?;
        self.log_sync(assigned)?;
        Ok(assigned)
    }

    /// Finalize the open segment and open the next one. Returns the new
    /// segment's first txid.
    pub fn roll_segment(&mut self) -> Result<u64, HdfsError> {
        let end = self.log(hdfs_journalnode::SegmentMarker::End)?;
        let segment = self.inner().segment_txid;
        {
            let mut quorum = self.quorum();
            let Some(quorum) = quorum.as_mut() else {
                return Err(HdfsError::Protocol("failover lock is not held".into()));
            };
            if let Err(err) = quorum.finalize_segment(segment, end) {
                abort_quorum_write(err);
            }
        }
        let start = self.next_txid();
        {
            let mut quorum = self.quorum();
            let Some(quorum) = quorum.as_mut() else {
                return Err(HdfsError::Protocol("failover lock is not held".into()));
            };
            if let Err(err) = quorum.start_segment(start) {
                abort_quorum_write(err);
            }
        }
        self.inner().segment_txid = start;
        self.log(hdfs_journalnode::SegmentMarker::Start)?;
        Ok(start)
    }

    /// Finalize the open segment without opening the next one.
    /// `FSEditLog.purgeLogsOlderThan` (`FSEditLog.java` 1519-1542): never purges
    /// past the active segment's start txid.
    pub fn purge_logs_older_than(&mut self, min_tx_id_to_keep: u64) -> Result<(), HdfsError> {
        if min_tx_id_to_keep == 0 || min_tx_id_to_keep > self.segment_txid() {
            return Ok(());
        }
        self.drain()?;
        let mut quorum = self.quorum();
        let Some(quorum) = quorum.as_mut() else {
            return Err(HdfsError::Protocol("failover lock is not held".into()));
        };
        quorum.purge_logs_older_than(min_tx_id_to_keep)
    }

    /// Start the segment after a finalized one, after saving the namespace.
    pub(crate) fn start_next_segment(&mut self) -> Result<u64, HdfsError> {
        let start = self.next_txid();
        {
            let mut quorum = self.quorum();
            let Some(quorum) = quorum.as_mut() else {
                return Err(HdfsError::Protocol("failover lock is not held".into()));
            };
            if let Err(err) = quorum.start_segment(start) {
                abort_quorum_write(err);
            }
        }
        self.inner().segment_txid = start;
        self.log(hdfs_journalnode::SegmentMarker::Start)?;
        Ok(start)
    }

    pub fn finalize_open(&mut self) -> Result<u64, HdfsError> {
        crate::active::delay_journal_io_for_test();
        let end = self.log(hdfs_journalnode::SegmentMarker::End)?;
        let segment = self.inner().segment_txid;
        let mut quorum = self.quorum();
        let Some(quorum) = quorum.as_mut() else {
            return Err(HdfsError::Protocol("failover lock is not held".into()));
        };
        if let Err(err) = quorum.finalize_segment(segment, end) {
            abort_quorum_write(err);
        }
        Ok(end)
    }
}

/// Re-export so a caller can name the recovery record without opening disks.
#[must_use]
pub fn write_majority(members: usize) -> usize {
    Quorum::write_majority(members)
}

/// Scheme and port come from `fromURL` when the JournalNode sent one.
/// The host is always the qjournal address.
fn journal_http_base(
    host: &str,
    from_url: Option<&str>,
    http_port: u32,
) -> Result<String, HdfsError> {
    let (scheme, port) = match from_url {
        Some(url) => {
            let (scheme, port) = scheme_and_port(url)?;
            (scheme, port.unwrap_or(http_port))
        }
        None => ("http".to_string(), http_port),
    };
    Ok(format!("{scheme}://{host}:{port}"))
}

fn scheme_and_port(url: &str) -> Result<(String, Option<u32>), HdfsError> {
    let (scheme, rest) = if let Some(rest) = url.strip_prefix("https://") {
        ("https", rest)
    } else if let Some(rest) = url.strip_prefix("http://") {
        ("http", rest)
    } else {
        return Err(HdfsError::Protocol(format!(
            "journal fromURL {url} is not http"
        )));
    };
    let authority = rest.split('/').next().unwrap_or(rest);
    let port = match authority.rfind(':') {
        Some(split) => {
            let text = &authority[split + 1..];
            if text.is_empty() || text.contains(']') {
                None
            } else {
                Some(text.parse::<u32>().map_err(|_| {
                    HdfsError::Protocol(format!("journal fromURL {url} has no port"))
                })?)
            }
        }
        None => None,
    };
    Ok((scheme.to_string(), port))
}

fn require_majority(
    what: &str,
    members: usize,
    results: &[JournalAnswer],
) -> Result<Vec<(usize, Vec<u8>)>, HdfsError> {
    let need = write_majority(members);
    let mut ok = Vec::new();
    let mut first_err = None;
    for (index, result) in results.iter().enumerate() {
        match result {
            JournalAnswer::Ok(bytes) => ok.push((index, bytes.clone())),
            JournalAnswer::Failed(err) => {
                if first_err.is_none() {
                    first_err = Some(err.clone());
                }
            }
            JournalAnswer::Pending => {}
        }
    }
    if ok.len() < need {
        let detail = first_err.map_or_else(String::new, |err| format!("; {err}"));
        return Err(HdfsError::Protocol(format!(
            "{what} has {} of {members} journals; need {need}{detail}",
            ok.len()
        )));
    }
    Ok(ok)
}

fn usable_txid(value: Option<u64>) -> u64 {
    match value {
        Some(txid) if txid != INVALID_TXID && txid <= i64::MAX as u64 => txid,
        _ => 0,
    }
}

fn jid(journal_id: &str) -> JournalIdProto {
    JournalIdProto {
        identifier: journal_id.to_string(),
    }
}

fn namespace_info(format: &JournalFormat) -> Result<NamespaceInfoProto, HdfsError> {
    if format.namespace_id <= 0 {
        return Err(HdfsError::InvalidArgument(
            "namespace id must be a positive Java int".into(),
        ));
    }
    if format.cluster_id.is_empty() {
        return Err(HdfsError::InvalidArgument("cluster id is empty".into()));
    }
    let namespace_id = u32::try_from(format.namespace_id).map_err(|_| {
        HdfsError::InvalidArgument(format!("namespace id {} does not fit", format.namespace_id))
    })?;
    let c_time = u64::try_from(format.ctime)
        .map_err(|_| HdfsError::InvalidArgument(format!("cTime {} does not fit", format.ctime)))?;
    Ok(NamespaceInfoProto {
        build_version: "3.5.0".into(),
        unused: 0,
        block_pool_id: format!("BP-{}", format.cluster_id),
        storage_info: StorageInfoProto {
            layout_version: u32::from_ne_bytes(format.layout_version.to_ne_bytes()),
            namespce_id: namespace_id,
            cluster_id: format.cluster_id.clone(),
            c_time,
        },
        software_version: "3.5.0".into(),
        capabilities: None,
        state: None,
    })
}

fn storage_info(namespace: &NamespaceInfoProto) -> String {
    let storage = &namespace.storage_info;
    let layout = i32::from_ne_bytes(storage.layout_version.to_ne_bytes());
    let ctime = i64::try_from(storage.c_time).unwrap_or(0);
    format!(
        "{layout}:{}:{ctime}:{}",
        storage.namespce_id, storage.cluster_id
    )
}

fn parse_quorum(uri: &str) -> Result<(Vec<Logger>, String), HdfsError> {
    let rest = uri
        .strip_prefix("qjournal://")
        .ok_or_else(|| HdfsError::InvalidArgument(format!("{uri} is not a qjournal URI")))?;
    let (hosts, journal_id) = rest
        .split_once('/')
        .ok_or_else(|| HdfsError::InvalidArgument(format!("{uri} has no journal id")))?;
    check_journal_id(journal_id)?;
    let mut loggers = Vec::new();
    for part in hosts.split(';').filter(|part| !part.is_empty()) {
        let (host, port) = match part.rsplit_once(':') {
            Some((host, port)) => {
                let port = port.parse::<u16>().map_err(|_| {
                    HdfsError::InvalidArgument(format!("journal port {port} in {uri}"))
                })?;
                (host.to_string(), port)
            }
            None => (part.to_string(), 8485),
        };
        if host.is_empty() {
            return Err(HdfsError::InvalidArgument(format!(
                "{uri} has an empty logger host"
            )));
        }
        loggers.push(Logger {
            host,
            rpc_port: port,
            http_port: None,
            from_url: None,
            serial: 0,
            out_of_sync: false,
            failed: Arc::new(AtomicBool::new(false)),
            busy: Arc::new(AtomicBool::new(false)),
            queued_bytes: Arc::new(AtomicUsize::new(0)),
            jobs: mpsc::channel().0,
        });
    }
    if loggers.is_empty() {
        return Err(HdfsError::InvalidArgument(format!(
            "{uri} lists no journal nodes"
        )));
    }
    Ok((loggers, journal_id.to_string()))
}

fn check_journal_id(journal_id: &str) -> Result<(), HdfsError> {
    if journal_id.is_empty() || journal_id.contains('/') || journal_id.starts_with('.') {
        return Err(HdfsError::InvalidArgument(format!(
            "bad journal id: {journal_id}"
        )));
    }
    Ok(())
}

fn url_encode(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn connect_timeout(addr: &str) -> Result<TcpStream, HdfsError> {
    let mut addrs: Vec<_> = addr
        .to_socket_addrs()
        .map_err(|err| HdfsError::Protocol(format!("cannot resolve {addr}: {err}")))?
        .collect();
    addrs.sort_by_key(|item| !item.is_ipv4());
    let mut last = String::from("no address");
    for item in &addrs {
        match TcpStream::connect_timeout(item, RPC_TIMEOUT) {
            Ok(stream) => {
                let _ = stream.set_read_timeout(Some(RPC_TIMEOUT));
                let _ = stream.set_write_timeout(Some(RPC_TIMEOUT));
                return Ok(stream);
            }
            Err(err) => last = err.to_string(),
        }
    }
    Err(HdfsError::Protocol(format!(
        "cannot reach journal {addr}: {last}"
    )))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::{Read, Write};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    use hdfs_datanode::RpcClient;
    use hdfs_journalnode::{JournalFormat, Quorum};
    use hdfs_proto::vendor::hadoop::hdfs::qjournal::{
        FormatRequestProto, FormatResponseProto, JournalIdProto,
    };
    use hdfs_proto::HdfsError;
    use prost::Message;

    use super::*;
    use crate::active::FailoverController;

    #[derive(Clone)]
    struct Held;

    impl FailoverController for Held {
        fn confirm_lock(&self) -> Result<(), HdfsError> {
            Ok(())
        }
    }

    #[test]
    fn an_unformatted_journal_does_not_count_as_epoch_zero() {
        let scratch = Scratch::new("qwriter-unformatted");
        let edits = scratch.0.join("jn0");
        fs::create_dir_all(&edits).unwrap();
        let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
        let format = JournalFormat::hadoop_3_5(7, "CID-test");
        let uri = format!("qjournal://127.0.0.1:{}/ns1", rpc.port());
        let mut writer = QJournal::open(&uri, &format).unwrap();
        let Err(err) = writer.fence() else {
            panic!("unformatted journal was fenced");
        };
        assert!(err.to_string().contains("not formatted"), "{err}");
        assert!(!edits.join("current").join("VERSION").is_file());
    }

    #[test]
    fn the_design_uri_parses_and_does_not_connect() {
        let format = JournalFormat::hadoop_3_5(7, "CID-chip");
        let journal = QJournal::open(
            "qjournal://192.168.1.44:8485;192.168.1.46:8485;192.168.1.49:8485/chip-hdfs",
            &format,
        )
        .unwrap();
        assert_eq!(journal.journal_id(), "chip-hdfs");
        assert_eq!(journal.loggers.len(), 3);
        assert_eq!(journal.loggers[0].host, "192.168.1.44");
        assert_eq!(journal.loggers[0].rpc_port, 8485);
        assert_eq!(journal.loggers[2].host, "192.168.1.49");
        assert!(journal.epoch().is_none());
        assert_eq!(write_majority(3), Quorum::write_majority(3));
    }

    #[test]
    fn recovery_downloads_the_higher_epoch_when_the_lengths_match() {
        let older = RecoveryOffer {
            start: Some(1),
            end: Some(1),
            in_progress: true,
            accepted_epoch: 0,
            last_writer_epoch: 4,
            committed_txid: 0,
        };
        let newer = RecoveryOffer {
            start: Some(1),
            end: Some(1),
            in_progress: true,
            accepted_epoch: 0,
            last_writer_epoch: 5,
            committed_txid: 0,
        };
        let empty = RecoveryOffer {
            start: None,
            end: None,
            in_progress: false,
            accepted_epoch: 0,
            last_writer_epoch: 0,
            committed_txid: 0,
        };
        let (index, chosen) = choose_recovery(&[older, newer, empty]).unwrap().unwrap();
        assert_eq!(index, 1);
        assert_eq!(chosen.end, 1);
        assert!(chosen.in_progress);

        let finalized = RecoveryOffer {
            start: Some(1),
            end: Some(1),
            in_progress: false,
            accepted_epoch: 0,
            last_writer_epoch: 1,
            committed_txid: 0,
        };
        let longer = RecoveryOffer {
            start: Some(1),
            end: Some(9),
            in_progress: true,
            accepted_epoch: 0,
            last_writer_epoch: 9,
            committed_txid: 0,
        };
        let (index, chosen) = choose_recovery(&[longer, finalized]).unwrap().unwrap();
        assert_eq!(index, 1);
        assert!(!chosen.in_progress);
    }

    #[test]
    fn recovery_url_keeps_the_qjournal_host() {
        assert_eq!(
            journal_http_base("10.1.2.3", Some("http://0.0.0.0:8480"), 9).unwrap(),
            "http://10.1.2.3:8480"
        );
        assert_eq!(
            journal_http_base("jn.example", Some("https://wrong.example:8481/extra"), 80).unwrap(),
            "https://jn.example:8481"
        );
        assert_eq!(
            journal_http_base("10.1.2.3", None, 8480).unwrap(),
            "http://10.1.2.3:8480"
        );
    }

    #[test]
    fn a_short_journal_copies_the_newer_writers_bytes_not_the_advertised_host() {
        let scratch = Scratch::new("qwriter-recover");
        let format = JournalFormat::hadoop_3_5(7, "CID-test");
        let mut rpc_addrs = Vec::new();
        let mut edit_dirs = Vec::new();
        for index in 0..3 {
            let edits = scratch.0.join(format!("jn{index}"));
            fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) =
                hdfs_journalnode::serve_loopback_advertised(&edits, "192.0.2.1").unwrap();
            format_journal(rpc, &format);
            rpc_addrs.push(rpc);
            edit_dirs.push(edits);
        }
        let older = hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::End, 1);
        let newer = hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::Start, 1);
        assert_eq!(older.len(), newer.len());
        assert_ne!(older, newer);
        seed_segment(rpc_addrs[0], &format, 4, &older);
        seed_segment(rpc_addrs[1], &format, 5, &newer);
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{}/ns1",
            rpc_addrs[0].port(),
            rpc_addrs[1].port(),
            rpc_addrs[2].port()
        );
        let mut writer = QJournal::open(&uri, &format).unwrap();
        let fence = writer.fence().unwrap();
        assert_eq!(fence.epoch, 6);
        assert_eq!(fence.latest_segment, Some(1));
        assert_eq!(writer.recover_segment(1).unwrap(), Some(1));
        let kept = fs::read(finalized(&edit_dirs[1], 1, 1)).unwrap();
        let copied_path = finalized(&edit_dirs[2], 1, 1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while !copied_path.exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let copied = fs::read(copied_path).unwrap();
        let stale = fs::read(finalized(&edit_dirs[0], 1, 1)).unwrap();
        assert_eq!(copied, kept);
        assert_ne!(stale, kept);
        assert!(kept
            .windows(newer.len())
            .any(|window| window == newer.as_slice()));
        assert!(stale
            .windows(older.len())
            .any(|window| window == older.as_slice()));
    }

    #[test]
    fn network_writer_matches_the_local_quorum_on_recover_journal_and_finalize() {
        let scratch = Scratch::new("qwriter");
        let format = JournalFormat::hadoop_3_5(7, "CID-test");
        let mut rpc_ports = Vec::new();
        let mut edit_dirs = Vec::new();
        for index in 0..3 {
            let edits = scratch.0.join(format!("jn{index}"));
            fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
            format_journal(rpc, &format);
            rpc_ports.push(rpc.port());
            edit_dirs.push(edits);
        }
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_port = closed.local_addr().unwrap().port();
        drop(closed);
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{closed_port}/ns1",
            rpc_ports[0], rpc_ports[1]
        );
        let writer = transition_to_active_qjournal(&uri, &format, 0, &Held).unwrap();
        assert_eq!(writer.epoch(), 1);
        assert_eq!(writer.segment_txid(), 1);
        drop(writer);

        let local_roots = (0..3)
            .map(|index| {
                let parent = scratch.0.join(format!("local{index}"));
                fs::create_dir_all(&parent).unwrap();
                parent
            })
            .collect::<Vec<_>>();
        {
            let formatted = Quorum::open(&local_roots, "ns1", &format).unwrap();
            drop(formatted);
        }
        let local_dirs: Vec<PathBuf> = local_roots
            .iter()
            .map(|parent| parent.join("ns1"))
            .collect();
        let local = crate::transition_to_active(&local_dirs, "ns1", &format, 0, &Held).unwrap();
        assert_eq!(local.epoch(), 1);
        assert_eq!(local.segment_txid(), 1);
        let network_bytes = fs::read(in_progress(&edit_dirs[0], 1)).unwrap();
        let local_bytes = fs::read(
            local_dirs[0]
                .join("current")
                .join("edits_inprogress_0000000000000000001"),
        )
        .unwrap();
        assert_eq!(network_bytes, local_bytes);
        drop(local);

        let again = transition_to_active_qjournal(&uri, &format, 0, &Held).unwrap();
        assert_eq!(again.epoch(), 2);
        assert_eq!(again.segment_txid(), 2);
        drop(again);
        let local_again =
            crate::transition_to_active(&local_dirs, "ns1", &format, 0, &Held).unwrap();
        assert_eq!(local_again.epoch(), 2);
        assert_eq!(local_again.segment_txid(), 2);
        let network_final = fs::read(finalized(&edit_dirs[0], 1, 1)).unwrap();
        let local_final = fs::read(
            local_dirs[0]
                .join("current")
                .join("edits_0000000000000000001-0000000000000000001"),
        )
        .unwrap();
        assert_eq!(network_final, local_final);
        let network_open = fs::read(in_progress(&edit_dirs[0], 2)).unwrap();
        let local_open = fs::read(
            local_dirs[0]
                .join("current")
                .join("edits_inprogress_0000000000000000002"),
        )
        .unwrap();
        assert_eq!(network_open, local_open);
    }

    fn format_journal(rpc: std::net::SocketAddr, format: &JournalFormat) {
        let stream = TcpStream::connect(rpc).unwrap();
        let mut client =
            RpcClient::handshake(stream, "hdfs", [9; 16], PROTOCOL, PROTOCOL_VERSION).unwrap();
        let namespace = namespace_info(format).unwrap();
        let request = FormatRequestProto {
            jid: JournalIdProto {
                identifier: "ns1".into(),
            },
            ns_info: namespace,
            name_service_id: None,
            force: None,
        };
        let bytes = client.call("format", &request.encode_to_vec()).unwrap();
        FormatResponseProto::decode(bytes.as_slice()).unwrap();
    }

    fn seed_segment(rpc: std::net::SocketAddr, format: &JournalFormat, epoch: u64, records: &[u8]) {
        let stream = std::net::TcpStream::connect(rpc).unwrap();
        let mut client =
            RpcClient::handshake(stream, "hdfs", [8; 16], PROTOCOL, PROTOCOL_VERSION).unwrap();
        let namespace = namespace_info(format).unwrap();
        let jid = JournalIdProto {
            identifier: "ns1".into(),
        };
        let epoch_request = hdfs_proto::vendor::hadoop::hdfs::qjournal::NewEpochRequestProto {
            jid: jid.clone(),
            ns_info: namespace,
            epoch,
            name_service_id: None,
        };
        client
            .call("newEpoch", &epoch_request.encode_to_vec())
            .unwrap();
        let start = hdfs_proto::vendor::hadoop::hdfs::qjournal::StartLogSegmentRequestProto {
            req_info: hdfs_proto::vendor::hadoop::hdfs::qjournal::RequestInfoProto {
                journal_id: jid.clone(),
                epoch,
                ipc_serial_number: 1,
                committed_tx_id: None,
                name_service_id: None,
            },
            txid: 1,
            layout_version: Some(format.layout_version),
        };
        client
            .call("startLogSegment", &start.encode_to_vec())
            .unwrap();
        let journal = hdfs_proto::vendor::hadoop::hdfs::qjournal::JournalRequestProto {
            req_info: hdfs_proto::vendor::hadoop::hdfs::qjournal::RequestInfoProto {
                journal_id: jid,
                epoch,
                ipc_serial_number: 2,
                committed_tx_id: None,
                name_service_id: None,
            },
            first_txn_id: 1,
            num_txns: 1,
            records: records.to_vec(),
            segment_txn_id: 1,
            name_service_id: None,
        };
        client.call("journal", &journal.encode_to_vec()).unwrap();
    }

    fn in_progress(edits: &std::path::Path, txid: u64) -> PathBuf {
        edits
            .join("ns1")
            .join("current")
            .join(format!("edits_inprogress_{txid:019}"))
    }

    fn finalized(edits: &std::path::Path, start: u64, end: u64) -> PathBuf {
        edits
            .join("ns1")
            .join("current")
            .join(format!("edits_{start:019}-{end:019}"))
    }

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir()
                .join(format!("hdfs-nn-qwriter-{name}-{}-{n}", std::process::id()));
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

    fn delay_proxy(target: std::net::SocketAddr, delay: std::time::Duration) -> u16 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for incoming in listener.incoming().flatten() {
                let target = target;
                std::thread::spawn(move || {
                    std::thread::sleep(delay);
                    let Ok(mut upstream) = std::net::TcpStream::connect(target) else {
                        return;
                    };
                    let mut downstream = incoming;
                    let mut up = upstream.try_clone().unwrap();
                    let mut down = downstream.try_clone().unwrap();
                    std::thread::spawn(move || {
                        let _ = std::io::copy(&mut down, &mut up);
                    });
                    let _ = std::io::copy(&mut upstream, &mut downstream);
                });
            }
        });
        port
    }

    /// A slow journal must see requests in call order, and a majority return
    /// must not mark that journal out of sync.
    #[test]
    fn a_slow_journal_keeps_call_order_and_stays_in_sync() {
        let scratch = Scratch::new("qwriter-slow");
        let format = JournalFormat::hadoop_3_5(7, "CID-test");
        let mut rpc_ports = Vec::new();
        let mut edit_dirs = Vec::new();
        for index in 0..3 {
            let edits = scratch.0.join(format!("jn{index}"));
            fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
            format_journal(rpc, &format);
            edit_dirs.push(edits);
            if index == 2 {
                rpc_ports.push(delay_proxy(rpc, std::time::Duration::from_millis(400)));
            } else {
                rpc_ports.push(rpc.port());
            }
        }
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{}/ns1",
            rpc_ports[0], rpc_ports[1], rpc_ports[2]
        );
        let mut writer = QJournal::open(&uri, &format).unwrap();
        writer.fence().unwrap();
        writer.start_segment(1).unwrap();
        let start = hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::Start, 1);
        writer.journal(1, 1, &start).unwrap();
        let first = hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::End, 2);
        let second = hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::Start, 3);
        writer.journal(1, 2, &first).unwrap();
        writer.journal(1, 3, &second).unwrap();
        let path = in_progress(&edit_dirs[2], 1);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let bytes = loop {
            if let Ok(bytes) = fs::read(&path) {
                if bytes
                    .windows(second.len())
                    .any(|window| window == second.as_slice())
                {
                    break bytes;
                }
            }
            if std::time::Instant::now() > deadline {
                panic!("slow journal did not apply the later edit in order");
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        };
        let first_at = bytes
            .windows(first.len())
            .position(|window| window == first.as_slice())
            .expect("first edit missing");
        let second_at = bytes
            .windows(second.len())
            .position(|window| window == second.as_slice())
            .expect("second edit missing");
        assert!(
            first_at < second_at,
            "slow journal applied edits out of order"
        );
        let third = hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::End, 4);
        writer.journal(1, 4, &third).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if let Ok(bytes) = fs::read(&path) {
                if bytes
                    .windows(third.len())
                    .any(|window| window == third.as_slice())
                {
                    break;
                }
            }
            if std::time::Instant::now() > deadline {
                panic!("slow journal was skipped after a majority answered first");
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }

    #[test]
    fn a_blackholed_journal_queue_stops_at_the_edit_limit() {
        TEST_QUEUE_LIMIT.store(200, Ordering::SeqCst);
        let scratch = Scratch::new("qwriter-queue");
        let format = JournalFormat::hadoop_3_5(7, "CID-test");
        let mut rpc_ports = Vec::new();
        for index in 0..2 {
            let edits = scratch.0.join(format!("jn{index}"));
            fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
            format_journal(rpc, &format);
            rpc_ports.push(rpc.port());
        }
        let blackhole = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let blackhole_port = blackhole.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let mut held = Vec::new();
            for stream in blackhole.incoming().flatten() {
                held.push(stream);
            }
        });
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{blackhole_port}/ns1",
            rpc_ports[0], rpc_ports[1]
        );
        let mut writer = QJournal::open(&uri, &format).unwrap();
        writer.fence().unwrap();
        writer.start_segment(1).unwrap();
        let start = hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::Start, 1);
        writer.journal(1, 1, &start).unwrap();
        let mut txid = 2;
        for _ in 0..8 {
            let edit = hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::End, txid);
            writer.journal(1, txid, &edit).unwrap();
            txid += 1;
        }
        assert!(
            writer.loggers[2].out_of_sync,
            "blackholed journal stayed in sync after its queue passed the limit"
        );
        let edit = hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::Start, txid);
        writer.journal(1, txid, &edit).unwrap();
        TEST_QUEUE_LIMIT.store(QUEUED_EDITS_LIMIT, Ordering::SeqCst);
    }

    #[test]
    fn blackholed_journal_does_not_stall_sync_or_segment_roll() {
        let scratch = Scratch::new("qwriter-blackhole-latency");
        let format = JournalFormat::hadoop_3_5(7, "CID-test");
        let mut rpc_ports = Vec::new();
        for index in 0..2 {
            let edits = scratch.0.join(format!("jn{index}"));
            fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
            format_journal(rpc, &format);
            rpc_ports.push(rpc.port());
        }
        // Blackholed third JournalNode: accepts TCP and never replies.
        let blackhole = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let blackhole_port = blackhole.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let mut held = Vec::new();
            for stream in blackhole.incoming().flatten() {
                held.push(stream);
            }
        });
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{blackhole_port}/ns1",
            rpc_ports[0], rpc_ports[1]
        );
        let mut writer = QJournal::open(&uri, &format).unwrap();
        writer.fence().unwrap();
        writer.start_segment(1).unwrap();
        let start = hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::Start, 1);
        writer.journal(1, 1, &start).unwrap();
        // Syncs and segment rolls must stay near healthy quorum latency, not RPC_TIMEOUT (20s).
        let t0 = std::time::Instant::now();
        let end = hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::End, 2);
        writer.journal(1, 2, &end).unwrap();
        writer.finalize_segment(1, 2).unwrap();
        writer.start_segment(3).unwrap();
        let next = hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::Start, 3);
        writer.journal(3, 3, &next).unwrap();
        let elapsed = t0.elapsed();
        assert!(
            elapsed < Duration::from_secs(3),
            "sync + roll with one blackholed journal took {elapsed:?} (expected < 3s)"
        );
    }

    fn boot_journals(scratch: &Scratch, format: &JournalFormat) -> (Vec<u16>, String) {
        let mut rpc_ports = Vec::new();
        for index in 0..3 {
            let edits = scratch.0.join(format!("jn{index}"));
            fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
            format_journal(rpc, format);
            rpc_ports.push(rpc.port());
        }
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{}/ns1",
            rpc_ports[0], rpc_ports[1], rpc_ports[2]
        );
        (rpc_ports, uri)
    }

    fn counting_proxy(target: std::net::SocketAddr) -> (u16, Arc<AtomicUsize>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let connects = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&connects);
        std::thread::spawn(move || {
            for incoming in listener.incoming().flatten() {
                seen.fetch_add(1, Ordering::SeqCst);
                let target = target;
                std::thread::spawn(move || {
                    let Ok(mut upstream) = std::net::TcpStream::connect(target) else {
                        return;
                    };
                    let mut downstream = incoming;
                    let mut up = upstream.try_clone().unwrap();
                    let mut down = downstream.try_clone().unwrap();
                    std::thread::spawn(move || {
                        let _ = std::io::copy(&mut down, &mut up);
                    });
                    let _ = std::io::copy(&mut upstream, &mut downstream);
                });
            }
        });
        (port, connects)
    }

    fn resettable_proxy(
        target: std::net::SocketAddr,
    ) -> (u16, Arc<AtomicUsize>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let connects = Arc::new(AtomicUsize::new(0));
        let generation = Arc::new(AtomicUsize::new(0));
        let closed = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&connects);
        let gen = Arc::clone(&generation);
        let drops = Arc::clone(&closed);
        std::thread::spawn(move || {
            for incoming in listener.incoming().flatten() {
                seen.fetch_add(1, Ordering::SeqCst);
                let target = target;
                let gen = Arc::clone(&gen);
                let drops = Arc::clone(&drops);
                let born = gen.load(Ordering::SeqCst);
                std::thread::spawn(move || {
                    let Ok(mut upstream) = std::net::TcpStream::connect(target) else {
                        return;
                    };
                    let _ = incoming.set_read_timeout(Some(std::time::Duration::from_millis(50)));
                    let _ = upstream.set_read_timeout(Some(std::time::Duration::from_millis(50)));
                    let mut downstream = incoming;
                    let mut buf = [0u8; 8192];
                    loop {
                        if gen.load(Ordering::SeqCst) != born {
                            break;
                        }
                        match downstream.read(&mut buf) {
                            Ok(0) => break,
                            Ok(n) => {
                                if upstream.write_all(&buf[..n]).is_err() {
                                    break;
                                }
                            }
                            Err(err)
                                if err.kind() == std::io::ErrorKind::WouldBlock
                                    || err.kind() == std::io::ErrorKind::TimedOut => {}
                            Err(_) => break,
                        }
                        match upstream.read(&mut buf) {
                            Ok(0) => break,
                            Ok(n) => {
                                if downstream.write_all(&buf[..n]).is_err() {
                                    break;
                                }
                            }
                            Err(err)
                                if err.kind() == std::io::ErrorKind::WouldBlock
                                    || err.kind() == std::io::ErrorKind::TimedOut => {}
                            Err(_) => break,
                        }
                    }
                    // Close both sockets before reporting the reset, so a
                    // waiter knows the client side has seen the drop.
                    let reset = gen.load(Ordering::SeqCst) != born;
                    drop(downstream);
                    drop(upstream);
                    if reset {
                        drops.fetch_add(1, Ordering::SeqCst);
                    }
                });
            }
        });
        (port, connects, generation, closed)
    }

    fn delay_each_chunk_proxy(target: std::net::SocketAddr, delay: std::time::Duration) -> u16 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for incoming in listener.incoming().flatten() {
                let target = target;
                std::thread::spawn(move || {
                    let Ok(mut upstream) = std::net::TcpStream::connect(target) else {
                        return;
                    };
                    let mut downstream = incoming;
                    let mut up = upstream.try_clone().unwrap();
                    let mut down = downstream.try_clone().unwrap();
                    std::thread::spawn(move || {
                        let mut buf = [0u8; 8192];
                        loop {
                            match down.read(&mut buf) {
                                Ok(0) | Err(_) => break,
                                Ok(n) => {
                                    std::thread::sleep(delay);
                                    if up.write_all(&buf[..n]).is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                    });
                    let mut buf = [0u8; 8192];
                    loop {
                        match upstream.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if downstream.write_all(&buf[..n]).is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
        });
        port
    }

    #[test]
    fn multi_edit_rpc_is_one_batched_journal_call() {
        let scratch = Scratch::new("qwriter-batch");
        let format = JournalFormat::hadoop_3_5(7, "CID-test");
        let (_ports, uri) = boot_journals(&scratch, &format);
        let writer = transition_to_active_qjournal(&uri, &format, 0, &Held).unwrap();
        let before = writer.journal_calls();
        let edits = [
            crate::process::PendingEdit {
                code: 32,
                body: 1u64.to_be_bytes().to_vec(),
            },
            crate::process::PendingEdit {
                code: 44,
                body: 2u64.to_be_bytes().to_vec(),
            },
            crate::process::PendingEdit {
                code: 21,
                body: b"/file".to_vec(),
            },
        ];
        let last = writer.append_edits(&edits).unwrap();
        writer.log_sync(last).unwrap();
        assert_eq!(
            writer.journal_calls() - before,
            1,
            "three edits from one RPC must share a single journal() call"
        );
        assert_eq!(writer.next_txid(), last + 1);
    }

    #[test]
    fn concurrent_writers_group_commit_into_one_journal_call() {
        let scratch = Scratch::new("qwriter-group");
        let format = JournalFormat::hadoop_3_5(7, "CID-test");
        let mut rpc_ports = Vec::new();
        for index in 0..3 {
            let edits = scratch.0.join(format!("jn{index}"));
            fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
            format_journal(rpc, &format);
            rpc_ports.push(delay_each_chunk_proxy(
                rpc,
                std::time::Duration::from_millis(40),
            ));
        }
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{}/ns1",
            rpc_ports[0], rpc_ports[1], rpc_ports[2]
        );
        let writer = transition_to_active_qjournal(&uri, &format, 0, &Held).unwrap();
        let before = writer.journal_calls();
        let first = writer
            .append_edits(&[crate::process::PendingEdit {
                code: 3,
                body: b"/a".to_vec(),
            }])
            .unwrap();
        let syncing = writer.clone();
        let started = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&started);
        let handle = std::thread::spawn(move || {
            flag.store(true, Ordering::SeqCst);
            syncing.log_sync(first).unwrap();
        });
        while !started.load(Ordering::SeqCst) {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        std::thread::sleep(std::time::Duration::from_millis(15));
        let second = writer
            .append_edits(&[crate::process::PendingEdit {
                code: 3,
                body: b"/b".to_vec(),
            }])
            .unwrap();
        let third = writer
            .append_edits(&[crate::process::PendingEdit {
                code: 3,
                body: b"/c".to_vec(),
            }])
            .unwrap();
        writer.log_sync(second).unwrap();
        writer.log_sync(third).unwrap();
        handle.join().unwrap();
        let calls = writer.journal_calls() - before;
        assert!(
            calls <= 2,
            "concurrent writers should group-commit, got {calls} journal() calls"
        );
        assert_eq!(writer.next_txid(), third + 1);
        assert!(writer.shared.commit.synced_txid() >= third);
    }

    #[test]
    fn persistent_journal_connections_are_reused_and_reconnect_after_drop() {
        let scratch = Scratch::new("qwriter-persist");
        let format = JournalFormat::hadoop_3_5(7, "CID-test");
        let mut targets = Vec::new();
        let mut counters = Vec::new();
        for index in 0..3 {
            let edits = scratch.0.join(format!("jn{index}"));
            fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
            format_journal(rpc, &format);
            let (port, connects) = counting_proxy(rpc);
            targets.push(port);
            counters.push(connects);
        }
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{}/ns1",
            targets[0], targets[1], targets[2]
        );
        let mut writer = transition_to_active_qjournal(&uri, &format, 0, &Held).unwrap();
        let after_open: Vec<usize> = counters
            .iter()
            .map(|count| count.load(Ordering::SeqCst))
            .collect();
        writer.log_edit(3, b"/persist-a").unwrap();
        writer.log_edit(3, b"/persist-b").unwrap();
        for (index, count) in counters.iter().enumerate() {
            assert_eq!(
                count.load(Ordering::SeqCst),
                after_open[index],
                "journal {index} opened a new TCP connection for a later journal() call"
            );
        }

        let scratch = Scratch::new("qwriter-reconnect");
        let format = JournalFormat::hadoop_3_5(7, "CID-test");
        let mut ports = Vec::new();
        let mut gens = Vec::new();
        let mut connects = Vec::new();
        let mut closed_counts: Vec<Arc<AtomicUsize>> = Vec::new();
        for index in 0..3 {
            let edits = scratch.0.join(format!("jn{index}"));
            fs::create_dir_all(&edits).unwrap();
            let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
            format_journal(rpc, &format);
            let (port, count, generation, closed) = resettable_proxy(rpc);
            closed_counts.push(closed);
            ports.push(port);
            connects.push(count);
            gens.push(generation);
        }
        let uri = format!(
            "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{}/ns1",
            ports[0], ports[1], ports[2]
        );
        let mut writer = transition_to_active_qjournal(&uri, &format, 0, &Held).unwrap();
        writer.log_edit(3, b"/reconnect-a").unwrap();
        let before: Vec<usize> = connects
            .iter()
            .map(|count| count.load(Ordering::SeqCst))
            .collect();
        for generation in &gens {
            generation.fetch_add(1, Ordering::SeqCst);
        }
        // The proxy notices a generation change only after its current
        // 50 ms read timeouts expire (up to about 100 ms per loop), so a
        // fixed short sleep raced the drop. Wait until every proxy has
        // actually closed its sockets.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while closed_counts
            .iter()
            .any(|count| count.load(Ordering::SeqCst) == 0)
        {
            assert!(
                std::time::Instant::now() < deadline,
                "proxy did not drop the journal sockets within 10 s"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        writer.log_edit(3, b"/reconnect-b").unwrap();
        // A `journal` call returns once a majority of journals answer, so a
        // slower journal may still be reconnecting when it returns. Wait for
        // every journal to reconnect before checking the counters.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while connects
            .iter()
            .zip(&before)
            .any(|(count, start)| count.load(Ordering::SeqCst) <= *start)
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        for (index, count) in connects.iter().enumerate() {
            assert!(
                count.load(Ordering::SeqCst) > before[index],
                "journal {index} did not reconnect after the proxy dropped the socket"
            );
        }
        writer.log_edit(3, b"/reconnect-c").unwrap();
    }
}
