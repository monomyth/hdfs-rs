//! One JournalNode: the edits directory, the journals it has open, and the
//! `QJournalProtocol` methods a Java NameNode calls.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::Write;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::thread;

use hdfs_config::HdfsSettings;
use hdfs_proto::vendor::hadoop::hdfs::qjournal as qj;
use hdfs_proto::vendor::hadoop::hdfs::{RemoteEditLogManifestProto, RemoteEditLogProto};
use hdfs_proto::HdfsError;
use prost::Message;
use tracing::info;

use crate::epoch::Epoch;
use crate::http;
use crate::journal::Journal;
use crate::rpc;
use crate::segment::{self, layout_is_supported};
use crate::storage::{self, JournalFormat};

#[derive(Debug)]
pub(crate) enum RpcError {
    Io(String),
    OutOfSync(String),
    NotFormatted(String),
    IllegalState(String),
    IllegalArgument(String),
    NoSuchMethod,
}

impl RpcError {
    pub(crate) fn class(&self) -> &'static str {
        match self {
            Self::Io(_) | Self::NoSuchMethod => "java.io.IOException",
            Self::OutOfSync(_) => {
                "org.apache.hadoop.hdfs.qjournal.protocol.JournalOutOfSyncException"
            }
            Self::NotFormatted(_) => {
                "org.apache.hadoop.hdfs.qjournal.protocol.JournalNotFormattedException"
            }
            Self::IllegalState(_) => "java.lang.IllegalStateException",
            Self::IllegalArgument(_) => "java.lang.IllegalArgumentException",
        }
    }
}

struct Live {
    journal: Journal,
    /// `None` is Java's `-1`: no IPC has been accepted in this epoch yet.
    ipc_serial: Option<u64>,
}

pub(crate) struct Node {
    edits: PathBuf,
    http_port: u32,
    from_url: Option<String>,
    journals: Mutex<HashMap<String, Arc<Mutex<Live>>>>,
}

pub(crate) fn run(settings: &HdfsSettings) -> Result<(), HdfsError> {
    let edits = local_edits_dir(&settings.dfs_journalnode_edits_dir)?;
    fs::create_dir_all(&edits).map_err(|err| storage::io_err(&edits, &err))?;
    let rpc_listener = TcpListener::bind(&settings.dfs_journalnode_rpc_address).map_err(|err| {
        HdfsError::Protocol(format!(
            "cannot bind {}: {err}",
            settings.dfs_journalnode_rpc_address
        ))
    })?;
    let http_listener =
        TcpListener::bind(&settings.dfs_journalnode_http_address).map_err(|err| {
            HdfsError::Protocol(format!(
                "cannot bind {}: {err}",
                settings.dfs_journalnode_http_address
            ))
        })?;
    let rpc_addr = rpc_listener
        .local_addr()
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let http_addr = http_listener
        .local_addr()
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    info!(
        addr = %rpc_addr,
        http = %http_addr,
        dir = %edits.display(),
        protocol = rpc::PROTOCOL,
        "journalnode listening"
    );
    let node = Arc::new(Node::new(edits, http_addr));
    let http_node = Arc::clone(&node);
    thread::Builder::new()
        .name("jn-http".into())
        .spawn(move || http::serve(http_listener, http_node))
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    rpc::serve(rpc_listener, node)
}

impl Node {
    fn new(edits: PathBuf, http_addr: SocketAddr) -> Self {
        let from_url = if http_addr.ip().is_unspecified() {
            None
        } else {
            Some(format!("http://{http_addr}"))
        };
        Self {
            edits,
            http_port: u32::from(http_addr.port()),
            from_url,
            journals: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn journal_segment(
        &self,
        id: &str,
        start: u64,
        in_progress_ok: bool,
    ) -> Result<PathBuf, HdfsError> {
        storage::check_name("journal id", id)?;
        http::segment_path(&self.current_dir(id), start, in_progress_ok)
    }

    pub(crate) fn dispatch(&self, method: &str, body: &[u8]) -> Result<Vec<u8>, RpcError> {
        match method {
            "isFormatted" => self.is_formatted(&decode(body)?),
            "getJournalCTime" => self.journal_ctime(&decode(body)?),
            "doPreUpgrade" => self.refuse_upgrade::<qj::DoPreUpgradeRequestProto>(body),
            "doUpgrade" => self.refuse_upgrade::<qj::DoUpgradeRequestProto>(body),
            "doFinalize" => self.refuse_upgrade::<qj::DoFinalizeRequestProto>(body),
            "canRollBack" => {
                let _request: qj::CanRollBackRequestProto = decode(body)?;
                Ok(encoded(&qj::CanRollBackResponseProto {
                    can_roll_back: false,
                }))
            }
            "doRollback" => self.refuse_upgrade::<qj::DoRollbackRequestProto>(body),
            "discardSegments" => self.discard(&decode(body)?),
            "getJournalState" => self.journal_state(&decode(body)?),
            "newEpoch" => self.new_epoch(&decode(body)?),
            "format" => self.format_journal(&decode(body)?),
            "journal" => self.journal(&decode(body)?),
            "heartbeat" => self.heartbeat(&decode(body)?),
            "startLogSegment" => self.start_segment(&decode(body)?),
            "finalizeLogSegment" => self.finalize_segment(&decode(body)?),
            "purgeLogs" => self.purge(&decode(body)?),
            "getEditLogManifest" => self.manifest(&decode(body)?),
            "getJournaledEdits" => self.journaled_edits(&decode(body)?),
            "prepareRecovery" => self.prepare_recovery(&decode(body)?),
            "acceptRecovery" => self.accept_recovery(&decode(body)?),
            _ => Err(RpcError::NoSuchMethod),
        }
    }

    fn is_formatted(&self, request: &qj::IsFormattedRequestProto) -> Result<Vec<u8>, RpcError> {
        let id = jid(&request.jid);
        storage::check_name("journal id", id).map_err(map_err)?;
        Ok(encoded(&qj::IsFormattedResponseProto {
            is_formatted: self.version_file(id).is_file(),
        }))
    }

    fn journal_state(
        &self,
        request: &qj::GetJournalStateRequestProto,
    ) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.jid), |live| {
            Ok(encoded(&qj::GetJournalStateResponseProto {
                last_promised_epoch: live.journal.last_promised_epoch(),
                http_port: self.http_port,
                from_url: self.from_url.clone(),
            }))
        })
    }

    fn journal_ctime(
        &self,
        request: &qj::GetJournalCTimeRequestProto,
    ) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.jid), |live| {
            let version = live.journal.current_dir().join("VERSION");
            let format = storage::read_version(&version).map_err(map_err)?;
            Ok(encoded(&qj::GetJournalCTimeResponseProto {
                result_c_time: format.ctime,
            }))
        })
    }

    fn format_journal(&self, request: &qj::FormatRequestProto) -> Result<Vec<u8>, RpcError> {
        let id = jid(&request.jid);
        storage::check_name("journal id", id).map_err(map_err)?;
        let spec = format_from_ns(&request.ns_info)?;
        let force = request.force.unwrap_or(false);
        let mut map = self.journals.lock().unwrap_or_else(|err| err.into_inner());
        if self.version_file(id).is_file() && !force {
            return Err(RpcError::Io(format!("journal {id} is already formatted")));
        }
        if let Some(existing) = map.remove(id) {
            match Arc::try_unwrap(existing) {
                Ok(mutex) => drop(mutex),
                Err(existing) => {
                    map.insert(id.to_string(), existing);
                    return Err(RpcError::Io(format!("journal {id} is in use")));
                }
            }
        }
        if force {
            remove_journal_tree(&self.edits, id)?;
        }
        let journal = Journal::open(&self.edits, id, &spec).map_err(map_err)?;
        map.insert(
            id.to_string(),
            Arc::new(Mutex::new(Live {
                journal,
                ipc_serial: None,
            })),
        );
        Ok(encoded(&qj::FormatResponseProto {}))
    }

    fn new_epoch(&self, request: &qj::NewEpochRequestProto) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.jid), |live| {
            ensure_same_namespace(&live.journal, &request.ns_info)?;
            let id = live.journal.state().journal_id;
            live.journal
                .new_epoch(Epoch::new(request.epoch), &id)
                .map_err(map_err)?;
            live.ipc_serial = None;
            live.journal.resume_sync().map_err(map_err)?;
            let dir = live.journal.current_dir().to_path_buf();
            let last = latest_segment_start(&dir).map_err(map_err)?;
            Ok(encoded(&qj::NewEpochResponseProto {
                last_segment_tx_id: last,
            }))
        })
    }

    fn journal(&self, request: &qj::JournalRequestProto) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.req_info.journal_id), |live| {
            check_request(live, &request.req_info)?;
            if request.num_txns == 0 {
                if !request.records.is_empty() {
                    return Err(RpcError::IllegalArgument(
                        "numTxns is 0 but records are not empty".into(),
                    ));
                }
                return Ok(encoded(&qj::JournalResponseProto {}));
            }
            if request.req_info.epoch != live.journal.last_writer_epoch() {
                return Err(RpcError::Io(format!(
                    "IPC's epoch {} is not the current writer epoch {}",
                    request.req_info.epoch,
                    live.journal.last_writer_epoch()
                )));
            }
            let ops = segment::parse_ops(&request.records).map_err(map_err)?;
            let count = u32::try_from(ops.len()).unwrap_or(u32::MAX);
            if count != request.num_txns {
                return Err(RpcError::IllegalArgument(format!(
                    "numTxns {} does not match {} ops",
                    request.num_txns,
                    ops.len()
                )));
            }
            live.journal
                .journal(
                    Epoch::new(request.req_info.epoch),
                    request.segment_txn_id,
                    request.first_txn_id,
                    &request.records,
                )
                .map_err(map_err)?;
            Ok(encoded(&qj::JournalResponseProto {}))
        })
    }

    fn heartbeat(&self, request: &qj::HeartbeatRequestProto) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.req_info.journal_id), |live| {
            check_request(live, &request.req_info)?;
            Ok(encoded(&qj::HeartbeatResponseProto {}))
        })
    }

    fn start_segment(
        &self,
        request: &qj::StartLogSegmentRequestProto,
    ) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.req_info.journal_id), |live| {
            check_request(live, &request.req_info)?;
            let layout = live.journal.state().layout_version;
            if let Some(asked) = request.layout_version {
                if asked != layout || !layout_is_supported(asked) {
                    return Err(RpcError::Io(format!(
                        "layout {asked} does not match this journal's {layout}"
                    )));
                }
            }
            live.journal.abort_segment();
            live.journal.resume_sync().map_err(map_err)?;
            let dir = live.journal.current_dir().to_path_buf();
            move_aside_other_in_progress(&dir, request.txid).map_err(map_err)?;
            live.journal
                .start_segment(Epoch::new(request.req_info.epoch), request.txid)
                .map_err(map_err)?;
            Ok(encoded(&qj::StartLogSegmentResponseProto {}))
        })
    }

    fn finalize_segment(
        &self,
        request: &qj::FinalizeLogSegmentRequestProto,
    ) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.req_info.journal_id), |live| {
            check_request(live, &request.req_info)?;
            live.journal
                .adopt_writer(Epoch::new(request.req_info.epoch))
                .map_err(map_err)?;
            live.journal
                .finalize_segment(
                    Epoch::new(request.req_info.epoch),
                    request.start_tx_id,
                    request.end_tx_id,
                )
                .map_err(map_err)?;
            Ok(encoded(&qj::FinalizeLogSegmentResponseProto {}))
        })
    }

    fn purge(&self, request: &qj::PurgeLogsRequestProto) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.req_info.journal_id), |live| {
            check_request(live, &request.req_info)?;
            let dir = live.journal.current_dir().to_path_buf();
            purge_files(&dir, request.min_tx_id_to_keep).map_err(map_err)?;
            Ok(encoded(&qj::PurgeLogsResponseProto {}))
        })
    }

    fn manifest(&self, request: &qj::GetEditLogManifestRequestProto) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.jid), |live| {
            let dir = live.journal.current_dir().to_path_buf();
            let in_progress_ok = request.in_progress_ok.unwrap_or(false);
            let logs = list_logs(&dir, request.since_tx_id, in_progress_ok).map_err(map_err)?;
            let committed = live.journal.committed_txid();
            Ok(encoded(&qj::GetEditLogManifestResponseProto {
                manifest: RemoteEditLogManifestProto {
                    logs,
                    committed_txn_id: (committed > 0).then_some(committed),
                },
                http_port: self.http_port,
                from_url: self.from_url.clone(),
            }))
        })
    }

    fn journaled_edits(
        &self,
        request: &qj::GetJournaledEditsRequestProto,
    ) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.jid), |live| {
            let highest = live.journal.highest_txid();
            let since = request.since_tx_id;
            if since == highest.saturating_add(1) {
                return Ok(encoded(&qj::GetJournaledEditsResponseProto {
                    txn_count: 0,
                    edit_log: None,
                }));
            }
            if since > highest.saturating_add(1) {
                return Err(RpcError::Io(format!(
                    "highest txn id in the journal is {highest}, requested txns starting at {since}"
                )));
            }
            let dir = live.journal.current_dir().to_path_buf();
            let (count, bytes) =
                segment::copy_journaled_edits(&dir, since, request.max_txns).map_err(map_err)?;
            Ok(encoded(&qj::GetJournaledEditsResponseProto {
                txn_count: count,
                edit_log: if bytes.is_empty() { None } else { Some(bytes) },
            }))
        })
    }

    fn prepare_recovery(
        &self,
        request: &qj::PrepareRecoveryRequestProto,
    ) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.req_info.journal_id), |live| {
            check_request(live, &request.req_info)?;
            live.journal.abort_segment();
            let dir = live.journal.current_dir().to_path_buf();
            let on_disk = segment_state(&dir, request.segment_tx_id).map_err(map_err)?;
            let finalized = on_disk.as_ref().is_some_and(|state| !state.is_in_progress);
            let paxos = load_paxos(&dir, request.segment_tx_id)?;
            let (segment_state, accepted_in_epoch) = match paxos {
                Some(paxos) if !finalized => {
                    if let Some(disk) = &on_disk {
                        if disk.end_tx_id != paxos.segment_state.end_tx_id {
                            return Err(RpcError::Io(
                                "accepted recovery does not match the segment on disk".into(),
                            ));
                        }
                    }
                    (Some(paxos.segment_state), Some(paxos.accepted_in_epoch))
                }
                _ => (on_disk, None),
            };
            let committed = live.journal.committed_txid();
            Ok(encoded(&qj::PrepareRecoveryResponseProto {
                segment_state,
                accepted_in_epoch,
                last_writer_epoch: live.journal.last_writer_epoch(),
                last_committed_tx_id: (committed > 0).then_some(committed),
            }))
        })
    }

    fn accept_recovery(
        &self,
        request: &qj::AcceptRecoveryRequestProto,
    ) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.req_info.journal_id), |live| {
            check_request(live, &request.req_info)?;
            let state = &request.state_to_accept;
            if state.end_tx_id == 0 || state.end_tx_id < state.start_tx_id {
                return Err(RpcError::IllegalArgument(format!(
                    "bad recovery state for segment {}",
                    state.start_tx_id
                )));
            }
            live.journal.abort_segment();
            let dir = live.journal.current_dir().to_path_buf();
            let current = segment_state(&dir, state.start_tx_id).map_err(map_err)?;
            let matches = current.as_ref().is_some_and(|have| {
                have.end_tx_id == state.end_tx_id && have.is_in_progress == state.is_in_progress
            });
            if !matches {
                if current.as_ref().is_some_and(|have| !have.is_in_progress) {
                    return Err(RpcError::IllegalState(
                        "cannot replace an already-finalized segment".into(),
                    ));
                }
                install_segment(&dir, state, &request.from_url)?;
            }
            persist_paxos(&dir, state, request.req_info.epoch)?;
            live.journal.resume_sync().map_err(map_err)?;
            Ok(encoded(&qj::AcceptRecoveryResponseProto {}))
        })
    }

    fn discard(&self, request: &qj::DiscardSegmentsRequestProto) -> Result<Vec<u8>, RpcError> {
        self.with_live(jid(&request.jid), |live| {
            live.journal.abort_segment();
            let dir = live.journal.current_dir().to_path_buf();
            discard_files(&dir, request.start_tx_id).map_err(map_err)?;
            live.journal
                .reset_committed(request.start_tx_id.saturating_sub(1))
                .map_err(map_err)?;
            Ok(encoded(&qj::DiscardSegmentsResponseProto {}))
        })
    }

    fn refuse_upgrade<T: Message + Default>(&self, body: &[u8]) -> Result<Vec<u8>, RpcError> {
        let _request = decode::<T>(body)?;
        Err(RpcError::Io("journal storage is not being upgraded".into()))
    }

    fn with_live<T>(
        &self,
        id: &str,
        f: impl FnOnce(&mut Live) -> Result<T, RpcError>,
    ) -> Result<T, RpcError> {
        let live = self.open_formatted(id)?;
        let mut guard = live.lock().unwrap_or_else(|err| err.into_inner());
        f(&mut guard)
    }

    fn open_formatted(&self, id: &str) -> Result<Arc<Mutex<Live>>, RpcError> {
        storage::check_name("journal id", id).map_err(map_err)?;
        let mut map = self.journals.lock().unwrap_or_else(|err| err.into_inner());
        if let Some(live) = map.get(id) {
            return Ok(Arc::clone(live));
        }
        if !self.version_file(id).is_file() {
            return Err(RpcError::NotFormatted(format!(
                "Journal {} not formatted",
                self.edits.join(id).display()
            )));
        }
        let journal = Journal::open_existing(&self.edits, id).map_err(map_err)?;
        let live = Arc::new(Mutex::new(Live {
            journal,
            ipc_serial: None,
        }));
        map.insert(id.to_string(), Arc::clone(&live));
        Ok(live)
    }

    fn version_file(&self, id: &str) -> PathBuf {
        self.current_dir(id).join("VERSION")
    }

    fn current_dir(&self, id: &str) -> PathBuf {
        self.edits.join(id).join("current")
    }
}

fn check_request(live: &mut Live, info: &qj::RequestInfoProto) -> Result<(), RpcError> {
    let promised = live.journal.last_promised_epoch();
    if info.epoch < promised {
        return Err(RpcError::Io(format!(
            "IPC's epoch {} is less than the last promised epoch {promised}",
            info.epoch
        )));
    }
    if info.epoch > promised {
        let id = live.journal.state().journal_id;
        live.journal
            .new_epoch(Epoch::new(info.epoch), &id)
            .map_err(map_err)?;
        live.ipc_serial = None;
    }
    if let Some(prev) = live.ipc_serial {
        if info.ipc_serial_number <= prev {
            return Err(RpcError::OutOfSync(format!(
                "IPC serial {} was not higher than prior highest IPC serial {prev}",
                info.ipc_serial_number
            )));
        }
    }
    live.ipc_serial = Some(info.ipc_serial_number);
    if let Some(txid) = info.committed_tx_id {
        live.journal
            .record_committed_watermark(txid)
            .map_err(map_err)?;
    }
    Ok(())
}

fn ensure_same_namespace(
    journal: &Journal,
    ns: &hdfs_proto::vendor::hadoop::hdfs::NamespaceInfoProto,
) -> Result<(), RpcError> {
    let spec = format_from_ns(ns)?;
    let state = journal.state();
    if state.namespace_id != spec.namespace_id || state.cluster_id != spec.cluster_id {
        return Err(RpcError::Io(format!(
            "namespace {} cluster {} does not match this journal",
            spec.namespace_id, spec.cluster_id
        )));
    }
    Ok(())
}

fn format_from_ns(
    ns: &hdfs_proto::vendor::hadoop::hdfs::NamespaceInfoProto,
) -> Result<JournalFormat, RpcError> {
    let storage = &ns.storage_info;
    let namespace_id = i32::try_from(storage.namespce_id).map_err(|_| {
        RpcError::IllegalArgument(format!(
            "namespace id {} does not fit a Java int",
            storage.namespce_id
        ))
    })?;
    if namespace_id == 0 {
        return Err(RpcError::IllegalArgument(
            "can't format with uninitialized namespace info".into(),
        ));
    }
    let layout = i32::from_ne_bytes(storage.layout_version.to_ne_bytes());
    if !layout_is_supported(layout) {
        return Err(RpcError::Io(format!(
            "layout {layout} is not a length-prefixed edit log"
        )));
    }
    let ctime = i64::try_from(storage.c_time).map_err(|_| {
        RpcError::IllegalArgument(format!("cTime {} does not fit a Java long", storage.c_time))
    })?;
    if storage.cluster_id.is_empty() {
        return Err(RpcError::IllegalArgument("cluster id is empty".into()));
    }
    Ok(JournalFormat {
        namespace_id,
        cluster_id: storage.cluster_id.clone(),
        ctime,
        layout_version: layout,
    })
}

fn jid(id: &qj::JournalIdProto) -> &str {
    id.identifier.as_str()
}

fn local_edits_dir(value: &str) -> Result<PathBuf, HdfsError> {
    let first = value.split(',').next().unwrap_or(value).trim();
    if first.is_empty() {
        return Err(HdfsError::InvalidArgument(
            "dfs.journalnode.edits.dir is empty".into(),
        ));
    }
    let path = first
        .strip_prefix("file://")
        .or_else(|| first.strip_prefix("file:"))
        .unwrap_or(first);
    if path.is_empty() {
        return Err(HdfsError::InvalidArgument(
            "dfs.journalnode.edits.dir has no path".into(),
        ));
    }
    Ok(PathBuf::from(path))
}

fn remove_journal_tree(edits: &Path, id: &str) -> Result<(), RpcError> {
    let root = edits.join(id);
    if !root.exists() {
        return Ok(());
    }
    let edits_canon = edits
        .canonicalize()
        .map_err(|err| map_err(storage::io_err(edits, &err)))?;
    let root_canon = root
        .canonicalize()
        .map_err(|err| map_err(storage::io_err(&root, &err)))?;
    if root_canon == edits_canon || !root_canon.starts_with(&edits_canon) {
        return Err(RpcError::Io(format!(
            "refusing to delete {}",
            root.display()
        )));
    }
    fs::remove_dir_all(&root_canon).map_err(|err| map_err(storage::io_err(&root_canon, &err)))?;
    Ok(())
}

fn latest_segment_start(dir: &Path) -> Result<Option<u64>, HdfsError> {
    let mut latest = None;
    for path in segment::logical_files(dir)? {
        let start = segment_start(&path);
        if let Some(start) = start {
            latest = Some(latest.map_or(start, |current: u64| current.max(start)));
        }
    }
    Ok(latest)
}

fn segment_start(path: &Path) -> Option<u64> {
    let name = file_name(path);
    segment::parse_in_progress_name(name)
        .or_else(|| segment::parse_finalized_name(name).map(|(start, _)| start))
}

fn segment_state(dir: &Path, start: u64) -> Result<Option<qj::SegmentStateProto>, HdfsError> {
    for path in segment::logical_files(dir)? {
        let name = file_name(&path);
        if segment::parse_in_progress_name(name) == Some(start) {
            let scan = segment::scan_segment(&path, true)?;
            let Some(end) = scan.last_txid else {
                return Ok(None);
            };
            return Ok(Some(qj::SegmentStateProto {
                start_tx_id: start,
                end_tx_id: end,
                is_in_progress: true,
            }));
        }
        if let Some((file_start, end)) = segment::parse_finalized_name(name) {
            if file_start == start {
                return Ok(Some(qj::SegmentStateProto {
                    start_tx_id: start,
                    end_tx_id: end,
                    is_in_progress: false,
                }));
            }
        }
    }
    Ok(None)
}

fn list_logs(
    dir: &Path,
    since: u64,
    in_progress_ok: bool,
) -> Result<Vec<RemoteEditLogProto>, HdfsError> {
    let mut logs = Vec::new();
    for path in segment::logical_files(dir)? {
        let name = file_name(&path);
        if let Some((start, end)) = segment::parse_finalized_name(name) {
            if end >= since {
                logs.push(RemoteEditLogProto {
                    start_tx_id: start,
                    end_tx_id: end,
                    is_in_progress: None,
                });
            }
        } else if in_progress_ok {
            if let Some(start) = segment::parse_in_progress_name(name) {
                let scan = segment::scan_segment(&path, true)?;
                if let Some(end) = scan.last_txid {
                    if end >= since {
                        logs.push(RemoteEditLogProto {
                            start_tx_id: start,
                            end_tx_id: end,
                            is_in_progress: Some(true),
                        });
                    }
                }
            }
        }
    }
    Ok(logs)
}

fn move_aside_other_in_progress(dir: &Path, keep: u64) -> Result<(), HdfsError> {
    for path in segment::logical_files(dir)? {
        let name = file_name(&path);
        let Some(start) = segment::parse_in_progress_name(name) else {
            continue;
        };
        if start == keep {
            continue;
        }
        let stale = path.with_file_name(format!("{name}.stale"));
        fs::rename(&path, &stale).map_err(|err| storage::io_err(&path, &err))?;
    }
    Ok(())
}

fn purge_files(dir: &Path, min_tx_id: u64) -> Result<(), HdfsError> {
    for path in segment::logical_files(dir)? {
        let name = file_name(&path);
        if let Some((_, end)) = segment::parse_finalized_name(name) {
            if end < min_tx_id {
                fs::remove_file(&path).map_err(|err| storage::io_err(&path, &err))?;
            }
        }
    }
    purge_paxos(dir, min_tx_id, false)
}

fn discard_files(dir: &Path, start_tx_id: u64) -> Result<(), HdfsError> {
    for path in segment::logical_files(dir)? {
        let Some(start) = segment_start(&path) else {
            continue;
        };
        if start >= start_tx_id {
            fs::remove_file(&path).map_err(|err| storage::io_err(&path, &err))?;
        }
    }
    purge_paxos(dir, start_tx_id, true)
}

fn purge_paxos(dir: &Path, txid: u64, discard_from: bool) -> Result<(), HdfsError> {
    let paxos = dir.join("paxos");
    if !paxos.is_dir() {
        return Ok(());
    }
    for entry in fs::read_dir(&paxos).map_err(|err| storage::io_err(&paxos, &err))? {
        let entry = entry.map_err(|err| storage::io_err(&paxos, &err))?;
        let name = entry.file_name();
        let Some(text) = name.to_str() else {
            continue;
        };
        let Ok(file_txid) = text.parse::<u64>() else {
            continue;
        };
        let remove = if discard_from {
            file_txid >= txid
        } else {
            file_txid < txid
        };
        if remove {
            fs::remove_file(entry.path()).map_err(|err| storage::io_err(&entry.path(), &err))?;
        }
    }
    Ok(())
}

fn install_segment(
    dir: &Path,
    state: &qj::SegmentStateProto,
    from_url: &str,
) -> Result<(), RpcError> {
    let dest = http::recovery_dest(
        dir,
        state.start_tx_id,
        state.end_tx_id,
        state.is_in_progress,
    );
    let temp = dest.with_file_name(format!(
        "{}.sync",
        dest.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("segment")
    ));
    http::fetch_segment(from_url, &temp).map_err(map_err)?;
    let scan = segment::scan_segment(&temp, state.is_in_progress).map_err(|err| {
        let _ = fs::remove_file(&temp);
        map_err(err)
    })?;
    if scan.last_txid != Some(state.end_tx_id) {
        let _ = fs::remove_file(&temp);
        return Err(RpcError::Io(format!(
            "recovered segment ends at {:?}, writer sent {}",
            scan.last_txid, state.end_tx_id
        )));
    }
    remove_same_start(dir, state.start_tx_id).map_err(map_err)?;
    fs::rename(&temp, &dest).map_err(|err| map_err(storage::io_err(&dest, &err)))?;
    if let Some(parent) = dest.parent() {
        let _ = File::open(parent).and_then(|dir| dir.sync_all());
    }
    Ok(())
}

fn remove_same_start(dir: &Path, start: u64) -> Result<(), HdfsError> {
    for path in segment::logical_files(dir)? {
        if segment_start(&path) == Some(start) {
            fs::remove_file(&path).map_err(|err| storage::io_err(&path, &err))?;
        }
    }
    Ok(())
}

fn persist_paxos(dir: &Path, state: &qj::SegmentStateProto, epoch: u64) -> Result<(), RpcError> {
    let paxos = dir.join("paxos");
    fs::create_dir_all(&paxos).map_err(|err| map_err(storage::io_err(&paxos, &err)))?;
    let path = paxos.join(state.start_tx_id.to_string());
    let data = qj::PersistedRecoveryPaxosData {
        segment_state: *state,
        accepted_in_epoch: epoch,
    };
    write_atomic(&path, &data.encode_to_vec())
}

fn load_paxos(dir: &Path, start: u64) -> Result<Option<qj::PersistedRecoveryPaxosData>, RpcError> {
    let path = dir.join("paxos").join(start.to_string());
    if !path.is_file() {
        return Ok(None);
    }
    let bytes = fs::read(&path).map_err(|err| map_err(storage::io_err(&path, &err)))?;
    qj::PersistedRecoveryPaxosData::decode(bytes.as_slice())
        .map_err(|err| RpcError::Io(format!("paxos data: {err}")))
        .map(Some)
}

fn write_atomic(path: &Path, body: &[u8]) -> Result<(), RpcError> {
    let tmp = path.with_file_name(format!(
        "{}.tmp",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("paxos")
    ));
    {
        let mut file = File::create(&tmp).map_err(|err| map_err(storage::io_err(&tmp, &err)))?;
        file.write_all(body)
            .map_err(|err| map_err(storage::io_err(&tmp, &err)))?;
        file.sync_all()
            .map_err(|err| map_err(storage::io_err(&tmp, &err)))?;
    }
    fs::rename(&tmp, path).map_err(|err| map_err(storage::io_err(path, &err)))?;
    Ok(())
}

fn file_name(path: &Path) -> &str {
    path.file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("")
}

fn map_err(err: HdfsError) -> RpcError {
    match err {
        HdfsError::StaleEpoch { offered, current } => RpcError::Io(format!(
            "IPC's epoch {offered} is not the current epoch {current}"
        )),
        HdfsError::InvalidArgument(message) => RpcError::IllegalArgument(message),
        HdfsError::AlreadyExists(message) => RpcError::IllegalState(message),
        HdfsError::NotFound(message) => RpcError::Io(message),
        other => {
            let message = other.to_string();
            if message.contains("out of sync") || message.contains("different bytes") {
                RpcError::OutOfSync(message)
            } else if message.contains("not formatted") {
                RpcError::NotFormatted(message)
            } else {
                RpcError::Io(message)
            }
        }
    }
}

fn decode<T: Message + Default>(bytes: &[u8]) -> Result<T, RpcError> {
    T::decode(bytes).map_err(|err| RpcError::Io(format!("cannot read request: {err}")))
}

fn encoded<T: Message>(message: &T) -> Vec<u8> {
    message.encode_to_vec()
}
