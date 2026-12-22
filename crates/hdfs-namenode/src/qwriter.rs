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
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::time::Duration;

use hdfs_datanode::RpcClient;
use hdfs_journalnode::{choose_recovery, count_edits, JournalFormat, Quorum, RecoveryOffer};
use hdfs_proto::vendor::hadoop::hdfs::qjournal::{
    AcceptRecoveryRequestProto, FinalizeLogSegmentRequestProto, GetEditLogManifestRequestProto,
    GetEditLogManifestResponseProto, GetJournalStateRequestProto, GetJournalStateResponseProto,
    JournalIdProto, JournalRequestProto, NewEpochRequestProto, NewEpochResponseProto,
    PrepareRecoveryRequestProto, PrepareRecoveryResponseProto, RequestInfoProto,
    StartLogSegmentRequestProto,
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
    done: Sender<JournalAnswer>,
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
        })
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
        let num_txns = u32::try_from(count_edits(records)?).map_err(|_| {
            HdfsError::InvalidArgument(format!("edit batch has more than {} ops", u32::MAX))
        })?;
        let owned = records.to_vec();
        for logger in &mut self.loggers {
            if logger.failed.load(Ordering::SeqCst) {
                logger.out_of_sync = true;
            }
        }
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
        for (index, result) in results.iter().enumerate() {
            if matches!(result, JournalAnswer::Failed(_)) {
                self.loggers[index].out_of_sync = true;
                self.loggers[index].failed.store(true, Ordering::SeqCst);
            }
        }
        require_majority("journal", self.loggers.len(), &results)?;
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
        let mut waiting: Vec<Option<Receiver<JournalAnswer>>> =
            (0..self.loggers.len()).map(|_| None).collect();
        for index in 0..self.loggers.len() {
            if !every_logger && self.loggers[index].out_of_sync {
                results[index] = Some(JournalAnswer::Failed(HdfsError::Protocol(
                    "journal is out of sync until the next segment".into(),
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
                    let (done, reply) = mpsc::channel();
                    self.loggers[index]
                        .jobs
                        .send(JournalJob {
                            method: method.to_string(),
                            request: bytes,
                            queued,
                            done,
                        })
                        .map_err(|_| {
                            HdfsError::Protocol(format!("journal {index} worker stopped"))
                        })?;
                    waiting[index] = Some(reply);
                }
                Err(err) => results[index] = Some(JournalAnswer::Failed(err)),
            }
        }
        let need = hdfs_journalnode::Quorum::write_majority(self.loggers.len());
        let mut ok = results
            .iter()
            .filter(|item| matches!(item, Some(JournalAnswer::Ok(_))))
            .count();
        let mut grace_deadline = None;
        loop {
            let pending = waiting.iter().any(Option::is_some);
            if !pending {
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
            let mut progressed = false;
            for index in 0..waiting.len() {
                let Some(reply) = waiting[index].as_ref() else {
                    continue;
                };
                match reply.recv_timeout(Duration::from_millis(5).min(wait)) {
                    Ok(answer) => {
                        if matches!(answer, JournalAnswer::Ok(_)) {
                            ok += 1;
                        }
                        results[index] = Some(answer);
                        waiting[index] = None;
                        progressed = true;
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        results[index] = Some(JournalAnswer::Failed(HdfsError::Protocol(format!(
                            "journal {index} worker stopped"
                        ))));
                        waiting[index] = None;
                        progressed = true;
                    }
                }
            }
            if !progressed
                && grace_deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline)
            {
                break;
            }
        }
        Ok(results
            .into_iter()
            .map(|item| item.unwrap_or(JournalAnswer::Pending))
            .collect())
    }
}

fn start_journal_worker(
    addr: String,
    index: usize,
    failed: Arc<AtomicBool>,
    queued_bytes: Arc<AtomicUsize>,
) -> Sender<JournalJob> {
    let (tx, rx) = mpsc::channel::<JournalJob>();
    std::thread::spawn(move || {
        while let Ok(job) = rx.recv() {
            let answer = match rpc_at(&addr, index, &job.method, &job.request) {
                Ok(bytes) => JournalAnswer::Ok(bytes),
                Err(err) => {
                    failed.store(true, Ordering::SeqCst);
                    JournalAnswer::Failed(err)
                }
            };
            if job.queued > 0 {
                queued_bytes.fetch_sub(job.queued, Ordering::SeqCst);
            }
            let _ = job.done.send(answer);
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

fn rpc_at(addr: &str, index: usize, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
    let stream = connect_timeout(addr)?;
    let mut id = [0x71u8; 16];
    id[..4].copy_from_slice(&std::process::id().to_le_bytes());
    id[4] = u8::try_from(index).unwrap_or(u8::MAX);
    let mut rpc = RpcClient::handshake(stream, "hdfs", id, PROTOCOL, PROTOCOL_VERSION)?;
    rpc.call(method, request)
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
        Ok(RemoteActiveWriter {
            quorum: Some(self.quorum),
            epoch: self.epoch,
            segment_txid: self.next_txid,
            next_txid: following,
            confirm: self.confirm,
        })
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
    quorum: Option<QJournal>,
    epoch: u64,
    segment_txid: u64,
    next_txid: u64,
    confirm: C,
}

impl<C: FailoverController> RemoteActiveWriter<C> {
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    #[must_use]
    pub fn segment_txid(&self) -> u64 {
        self.segment_txid
    }

    #[must_use]
    pub fn next_txid(&self) -> u64 {
        self.next_txid
    }

    /// Sync one segment-marker edit at the next transaction id.
    pub fn log(&mut self, marker: hdfs_journalnode::SegmentMarker) -> Result<u64, HdfsError> {
        if let Err(err) = self.confirm.confirm_lock() {
            self.quorum.take();
            return Err(err);
        }
        let Some(quorum) = self.quorum.as_mut() else {
            return Err(HdfsError::Protocol("failover lock is not held".into()));
        };
        let txid = self.next_txid;
        let records = hdfs_journalnode::encode_marker(marker, txid);
        if let Err(err) = quorum.journal(self.segment_txid, txid, &records) {
            abort_quorum_write(err);
        }
        self.next_txid = txid
            .checked_add(1)
            .ok_or_else(|| HdfsError::InvalidArgument(format!("txid {txid} has no successor")))?;
        Ok(txid)
    }

    /// Sync one namesystem edit. `body` is the bytes after the txid.
    pub fn log_edit(&mut self, code: u8, body: &[u8]) -> Result<u64, HdfsError> {
        if let Err(err) = self.confirm.confirm_lock() {
            self.quorum.take();
            return Err(err);
        }
        let Some(quorum) = self.quorum.as_mut() else {
            return Err(HdfsError::Protocol("failover lock is not held".into()));
        };
        let txid = self.next_txid;
        let records = hdfs_journalnode::encode_edit(code, txid, body)?;
        if let Err(err) = quorum.journal(self.segment_txid, txid, &records) {
            abort_quorum_write(err);
        }
        self.next_txid = txid
            .checked_add(1)
            .ok_or_else(|| HdfsError::InvalidArgument(format!("txid {txid} has no successor")))?;
        Ok(txid)
    }

    /// Finalize the open segment and open the next one. Returns the new
    /// segment's first txid.
    pub fn roll_segment(&mut self) -> Result<u64, HdfsError> {
        let end = self.log(hdfs_journalnode::SegmentMarker::End)?;
        let Some(quorum) = self.quorum.as_mut() else {
            return Err(HdfsError::Protocol("failover lock is not held".into()));
        };
        if let Err(err) = quorum.finalize_segment(self.segment_txid, end) {
            abort_quorum_write(err);
        }
        let start = self.next_txid;
        if let Err(err) = quorum.start_segment(start) {
            abort_quorum_write(err);
        }
        self.segment_txid = start;
        self.log(hdfs_journalnode::SegmentMarker::Start)?;
        Ok(start)
    }

    /// Finalize the open segment without opening the next one.
    pub fn finalize_open(&mut self) -> Result<u64, HdfsError> {
        let end = self.log(hdfs_journalnode::SegmentMarker::End)?;
        let Some(quorum) = self.quorum.as_mut() else {
            return Err(HdfsError::Protocol("failover lock is not held".into()));
        };
        if let Err(err) = quorum.finalize_segment(self.segment_txid, end) {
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
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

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
}
