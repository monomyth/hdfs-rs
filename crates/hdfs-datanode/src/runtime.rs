//! Process loop: one actor thread per NameNode, the data port, the IPC port, and `/prom`.
//!
//! With no NameNode addresses the process returns. That is the default config
//! used by tests. A real `hdfs-site.xml` has the HA pair and this loop stays up.

use std::fs;
use std::io::Read;
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::sync::mpsc::Receiver;
use std::thread;
use std::time::{Duration, Instant};

use hdfs_config::LoadedConfig;
use hdfs_proto::HdfsError;
use tracing::{info, warn};

use crate::commands::CommandEffect;
use crate::data_xceiver::{handle_connection_with_config, XceiverConfig};
use crate::endpoints::{namenode_endpoints, registration_from_settings};
use crate::heartbeat::BpServiceActor;
use crate::http::{serve_http, HttpState};
use crate::ipc::ipc_loop;
use crate::messages::{BlockChange, BlockEvent, HaRole, Registration, DATANODE_PROTOCOL};
use crate::metrics::DnMetrics;
use crate::replica::ReplicaSet;
use crate::rpc::{NamenodeRpc, RpcClient, CLIENT_ID_LEN};
use crate::status::DnStatus;
use crate::storage::BlockStorage;

pub fn serve(loaded: &LoadedConfig) -> Result<(), HdfsError> {
    let permissions = loaded
        .extra
        .get("dfs.permissions.enabled")
        .map(|v| !v.trim().eq_ignore_ascii_case("false"))
        .unwrap_or(true);
    crate::ipc::set_datanode_permission_policy(
        permissions,
        loaded
            .extra
            .get("dfs.permissions.superusergroup")
            .map(String::as_str),
    );
    let settings = &loaded.settings;
    let storage = BlockStorage::open(&settings.dfs_datanode_data_dir, &settings.dfs_checksum_type)
        .prepare()?;
    let endpoints = namenode_endpoints(settings, &loaded.extra);
    let names = endpoints
        .iter()
        .map(|endpoint| endpoint.rpc_address.as_str())
        .collect::<Vec<_>>()
        .join(",");
    info!(
        data_dir = storage.data_dir(),
        checksum = storage.checksum_type(),
        actors = endpoints.len(),
        namenodes = %names,
        heartbeat_sec = settings.dfs_heartbeat_interval_sec,
        proto = hdfs_proto::hadoop::HADOOP_PROTO_VERSION,
        "datanode initialized"
    );
    if endpoints.is_empty() {
        info!("no namenode endpoints; not connecting");
        return Ok(());
    }
    if let Some(identity) = storage.java_identity() {
        info!(
            datanode_uuid = %identity.datanode_uuid,
            storage_id = %identity.storage_id,
            cluster_id = %identity.cluster_id,
            layout_version = identity.layout_version,
            block_pools = identity.block_pools.len(),
            "opened Java DataNode storage; HDFS_RS_NEW_DATANODE is not used"
        );
    } else if storage.is_java() {
        info!("fresh Java DataNode storage; will format current/VERSION on NameNode handshake");
    } else {
        info!("opened legacy native DataNode storage");
    }
    let (dn_uuid, storage_uuid) = load_or_create_ids(&storage)?;
    let namenode_rpc = endpoints
        .first()
        .map(|endpoint| endpoint.rpc_address.clone());
    let registration =
        registration_from_settings(settings, &dn_uuid, &storage_uuid, namenode_rpc.as_deref())?;
    let metrics = DnMetrics::new();
    let status = DnStatus::new();
    let short_circuit = crate::short_circuit::ShortCircuitConfig::from_extra(&loaded.extra);
    let mut replicas = ReplicaSet::new(storage.clone());
    if short_circuit.enabled {
        replicas.set_short_circuit(crate::short_circuit::ShortCircuitRegistry::enabled());
    }
    replicas.configure_balancer_bandwidth(&loaded.extra);
    let transfer = hdfs_config::transfer_security(settings)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    replicas.set_transfer_security(transfer.clone());
    hdfs_pqe::install_transfer_security(transfer);
    storage
        .disk_space()
        .configure(
            &loaded.extra,
            storage.root_path(),
            &crate::storage::configured_data_dir(&settings.dfs_datanode_data_dir),
        )
        .map_err(HdfsError::Protocol)?;
    let reserved = storage
        .disk_space()
        .report(storage.root_path(), || replicas.exact_dfs_snapshot())
        .map(|report| report.reserved)
        .unwrap_or_else(|_| reserved_bytes(&loaded.extra));
    status.set_identity(&registration, storage.data_dir(), reserved);
    let interval = Duration::from_secs(settings.dfs_heartbeat_interval_sec.max(1));
    let report_every = block_report_interval(&loaded.extra);
    let block_size = settings.dfs_blocksize;
    let xceiver = XceiverConfig::from_extra(&loaded.extra);
    let data_listener = TcpListener::bind(&settings.dfs_datanode_address).map_err(|err| {
        HdfsError::Protocol(format!(
            "cannot bind {}: {err}",
            settings.dfs_datanode_address
        ))
    })?;
    let http_listener = TcpListener::bind(&settings.dfs_datanode_http_address).map_err(|err| {
        HdfsError::Protocol(format!(
            "cannot bind {}: {err}",
            settings.dfs_datanode_http_address
        ))
    })?;
    let ipc_listener = TcpListener::bind(&settings.dfs_datanode_ipc_address).map_err(|err| {
        HdfsError::Protocol(format!(
            "cannot bind {}: {err}",
            settings.dfs_datanode_ipc_address
        ))
    })?;
    let workers = CommandWorkers::spawn(replicas.clone(), metrics.clone())?;
    {
        let bg_replicas = replicas.clone();
        thread::Builder::new()
            .name("dataset-refresh".into())
            .spawn(move || {
                let mut elapsed = 0u64;
                while bg_replicas.shutdown_requested().is_none() {
                    thread::sleep(Duration::from_secs(1));
                    elapsed += 1;
                    if elapsed >= 20 {
                        elapsed = 0;
                        bg_replicas.refresh_report_dfs_snapshot();
                    }
                }
            })
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    }
    for endpoint in endpoints {
        let reg = registration.clone();
        let metrics = metrics.clone();
        let status = status.clone();
        let replicas = replicas.clone();
        let workers = workers.clone();
        thread::Builder::new()
            .name(format!("bp-{}", endpoint.namenode_id))
            .spawn(move || {
                actor_loop(
                    endpoint,
                    reg,
                    interval,
                    report_every,
                    reserved,
                    replicas,
                    ActorShared { metrics, status },
                    workers,
                )
            })
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    }
    let data_addr = settings.dfs_datanode_address.clone();
    let http_addr = settings.dfs_datanode_http_address.clone();
    let ipc_addr = settings.dfs_datanode_ipc_address.clone();
    let http_state = HttpState {
        hostname: registration.hostname.clone(),
        xfer_port: registration.xfer_port,
        uuid: registration.uuid.clone(),
        metrics: metrics.clone(),
        status: status.clone(),
        replicas: replicas.clone(),
        settings: settings.clone(),
        extra: loaded.extra.clone(),
        log_dir: std::env::var("HADOOP_LOG_DIR").unwrap_or_default(),
    };
    thread::Builder::new()
        .name("http".into())
        .spawn(move || serve_http(http_listener, http_state))
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if let Some(scan_interval) = crate::scanner::scan_interval_from_extra(&loaded.extra) {
        let scan_replicas = replicas.clone();
        let scan_metrics = metrics.clone();
        let block_scan_cfg = crate::scanner::block_scanner_config_from_extra(&loaded.extra);
        thread::Builder::new()
            .name("dir-scanner".into())
            .spawn(move || {
                crate::scanner::scanner_loop(
                    scan_replicas,
                    scan_metrics,
                    scan_interval,
                    block_scan_cfg,
                )
            })
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    }
    let ipc_replicas = replicas.clone();
    let ipc_identity = registration.clone();
    let ipc_security =
        hdfs_config::rpc_security(settings).map_err(|err| HdfsError::Protocol(err.to_string()))?;
    hdfs_pqe::install_rpc_security(ipc_security);
    let ipc_short = short_circuit.clone();
    thread::Builder::new()
        .name("ipc".into())
        .spawn(move || ipc_loop(ipc_listener, ipc_replicas, ipc_identity, ipc_short))
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if short_circuit.enabled {
        let port = u16::try_from(registration.xfer_port).unwrap_or(9866);
        if let Some(path) = short_circuit.effective_socket_path(port) {
            let domain_replicas = replicas.clone();
            thread::Builder::new()
                .name("domain".into())
                .spawn(move || crate::domain::domain_loop(path, domain_replicas))
                .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        }
    }
    info!(%data_addr, %http_addr, %ipc_addr, "datanode listening");
    data_loop(
        data_listener,
        replicas,
        metrics,
        registration,
        block_size,
        xceiver,
    )
}

struct ActorShared {
    metrics: DnMetrics,
    status: DnStatus,
}

/// Batches each command queue holds. Sized for low-RAM DataNode boards:
/// each batch is one heartbeat's commands (at most `dfs.block.invalidate.limit`
/// blocks for invalidates, or `MAX_STREAMS` for transfers).
/// - `dn-invalidate` buffers overflow batches in memory without blocking the
///   heartbeat thread and without dropping any invalidate (matching Hadoop
///   `FsDatasetAsyncDiskService`, where excess replica invalidates are not
///   resent until failover, while a hung disk must not stall heartbeats).
/// - `dn-transfer` drops when full (`try_send`) so slow network transfers never
///   stall heartbeats; the NameNode reschedules under-replicated transfers
///   after `dfs.namenode.reconstruction.pending.timeout-sec`.
const COMMAND_QUEUE_BATCHES: usize = 64;

type InvalidateBatch = Vec<(String, Vec<(u64, u64)>)>;

const TRANSFER_WORKERS: usize = 2;

enum TransferWork {
    Copy(crate::commands::TransferJob),
    EcReconstruct(crate::commands::EcReconstructJob),
}

#[derive(Clone)]
struct CommandWorkers {
    invalidate_tx: std::sync::mpsc::Sender<InvalidateBatch>,
    invalidate_queued: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    transfer_tx: std::sync::mpsc::SyncSender<TransferWork>,
}

/// Run `job`, catching a panic so the worker thread survives it.
fn run_caught(name: &str, job: impl FnOnce()) {
    if std::panic::catch_unwind(std::panic::AssertUnwindSafe(job)).is_err() {
        tracing::error!(worker = name, "worker panicked on a command; continuing");
    }
}

/// RAII guard so `xmits_in_progress` is decremented even if `transfer_one` panics.
struct XmitGuard<'a>(&'a DnMetrics);

impl Drop for XmitGuard<'_> {
    fn drop(&mut self) {
        self.0.add_xmits_in_progress(-1);
    }
}

/// Serve `rx` until every sender is gone. The receiver sits behind a mutex so
/// a supervisor can start a new worker on the same queue if this loop panics
/// outside a command.
fn serve_queue<T>(
    name: &str,
    rx: &std::sync::Mutex<std::sync::mpsc::Receiver<T>>,
    mut handle: impl FnMut(T),
) {
    loop {
        let item = {
            let guard = rx.lock().unwrap_or_else(|err| err.into_inner());
            guard.recv_timeout(Duration::from_millis(500))
        };
        match item {
            Ok(item) => run_caught(name, || handle(item)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return,
        }
    }
}

fn spawn_supervised<T: Send + 'static>(
    name: &'static str,
    rx: std::sync::mpsc::Receiver<T>,
    handle: impl FnMut(T) + Send + 'static,
) -> std::io::Result<()> {
    let rx = std::sync::Arc::new(std::sync::Mutex::new(rx));
    thread::Builder::new().name(name.into()).spawn(move || {
        let mut handle = handle;
        loop {
            let finished = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                serve_queue(name, &rx, &mut handle)
            }));
            match finished {
                Ok(()) => break,
                Err(_) => {
                    tracing::error!(worker = name, "worker thread panicked; restarting it");
                }
            }
        }
    })?;
    Ok(())
}

/// Non-blocking enqueue for invalidates: buffers overflow batches without
/// stalling the heartbeat thread and without dropping any invalidate.
fn enqueue_lossless<T>(
    name: &str,
    tx: &std::sync::mpsc::Sender<T>,
    queued: &std::sync::atomic::AtomicUsize,
    item: T,
) {
    let depth = queued.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
    if depth > COMMAND_QUEUE_BATCHES
        && (depth == COMMAND_QUEUE_BATCHES + 1 || depth.is_power_of_two())
    {
        warn!(
            worker = name,
            queued = depth,
            soft_limit = COMMAND_QUEUE_BATCHES,
            "invalidate queue above soft limit; buffering overflow without blocking heartbeats"
        );
    }
    if tx.send(item).is_err() {
        queued.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        tracing::error!(worker = name, "worker is gone; dropping commands");
    }
}

struct QueueDepthGuard<'a>(&'a std::sync::atomic::AtomicUsize);

impl Drop for QueueDepthGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Non-blocking offer for slow network transfers; NameNode reschedules after
/// the pending timeout.
fn offer<T>(name: &str, tx: &std::sync::mpsc::SyncSender<T>, item: T) {
    match tx.try_send(item) {
        Ok(()) => {}
        Err(std::sync::mpsc::TrySendError::Full(_)) => {
            warn!(
                worker = name,
                limit = COMMAND_QUEUE_BATCHES,
                "transfer queue full; dropping batch, NameNode will reschedule after pending timeout"
            );
        }
        Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
            tracing::error!(worker = name, "worker is gone; dropping commands");
        }
    }
}

impl CommandWorkers {
    fn spawn(replicas: ReplicaSet, metrics: DnMetrics) -> Result<Self, HdfsError> {
        let (invalidate_tx, invalidate_rx) = std::sync::mpsc::channel::<InvalidateBatch>();
        let invalidate_queued = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let inv_queued = std::sync::Arc::clone(&invalidate_queued);
        let inv_replicas = replicas.clone();
        spawn_supervised("dn-invalidate", invalidate_rx, move |batches| {
            let _depth = QueueDepthGuard(&inv_queued);
            #[cfg(test)]
            inv_replicas.wait_invalidate_gate();
            for (pool_id, blocks) in batches {
                for (id, generation) in blocks {
                    inv_replicas.invalidate_in_pool(&pool_id, id, Some(generation));
                }
            }
            inv_replicas.flush_deferred_invalidates();
        })
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;

        let (transfer_tx, transfer_rx) =
            std::sync::mpsc::sync_channel::<TransferWork>(COMMAND_QUEUE_BATCHES * TRANSFER_WORKERS);
        let shared_rx = std::sync::Arc::new(std::sync::Mutex::new(transfer_rx));
        for worker_idx in 0..TRANSFER_WORKERS {
            let rx = std::sync::Arc::clone(&shared_rx);
            let replicas = replicas.clone();
            let metrics = metrics.clone();
            let name: &'static str = if worker_idx == 0 {
                "dn-transfer-0"
            } else {
                "dn-transfer-1"
            };
            thread::Builder::new()
                .name(name.into())
                .spawn(move || {
                    let mut handle = move |work: TransferWork| {
                        metrics.add_xmits_in_progress(1);
                        let _guard = XmitGuard(&metrics);
                        match work {
                            TransferWork::Copy(job) => {
                                if let Err(err) = transfer_one(&replicas, &job) {
                                    warn!(block_id = job.block_id, %err, "block transfer failed");
                                }
                            }
                            TransferWork::EcReconstruct(job) => {
                                if let Err(err) =
                                    crate::ec_reconstruct::reconstruct_one(&replicas, &job)
                                {
                                    warn!(
                                        group_id = job.block_group_id,
                                        %err,
                                        "EC block reconstruction failed"
                                    );
                                }
                            }
                        }
                    };
                    loop {
                        let finished =
                            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                serve_queue(name, &rx, &mut handle)
                            }));
                        match finished {
                            Ok(()) => break,
                            Err(_) => {
                                tracing::error!(
                                    worker = name,
                                    "worker thread panicked; restarting it"
                                );
                            }
                        }
                    }
                })
                .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        }

        Ok(Self {
            invalidate_tx,
            invalidate_queued,
            transfer_tx,
        })
    }

    fn enqueue_invalidate(&self, effects: &[CommandEffect]) {
        let batches: InvalidateBatch = effects
            .iter()
            .filter_map(|effect| match effect {
                CommandEffect::Invalidate { pool_id, blocks } if !blocks.is_empty() => {
                    Some((pool_id.clone(), blocks.clone()))
                }
                _ => None,
            })
            .collect();
        if !batches.is_empty() {
            enqueue_lossless(
                "dn-invalidate",
                &self.invalidate_tx,
                &self.invalidate_queued,
                batches,
            );
        }
    }

    fn enqueue_transfer(&self, effects: &[CommandEffect]) {
        for effect in effects {
            match effect {
                CommandEffect::Transfer { jobs } => {
                    for job in jobs {
                        offer(
                            "dn-transfer",
                            &self.transfer_tx,
                            TransferWork::Copy(job.clone()),
                        );
                    }
                }
                CommandEffect::EcReconstruct { jobs } => {
                    for job in jobs {
                        offer(
                            "dn-transfer",
                            &self.transfer_tx,
                            TransferWork::EcReconstruct(job.clone()),
                        );
                    }
                }
                _ => {}
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn actor_loop(
    endpoint: crate::endpoints::NamenodeEndpoint,
    registration: Registration,
    interval: Duration,
    report_every: Duration,
    reserved: u64,
    replicas: ReplicaSet,
    shared: ActorShared,
    workers: CommandWorkers,
) {
    let metrics = shared.metrics;
    let status = shared.status;
    let user = std::env::var("USER").unwrap_or_else(|_| "hdfs".into());
    let addr = endpoint.rpc_address.clone();
    loop {
        match connect_actor(&addr, &user) {
            Ok(rpc) => {
                let wake = replicas.register_actor(&addr);
                let mut actor = BpServiceActor::new(endpoint.clone(), rpc, registration.clone());
                actor.share_metrics(metrics.clone());
                actor.share_status(status.clone());
                actor.guard_copied_uuid();
                if let Some(identity) = replicas.storage().java_identity() {
                    actor.expect_java_volume(&identity);
                }
                match actor.startup_reporting(Some(&replicas)) {
                    Ok(beat) => {
                        if let Some(keys) = crate::block_tokens::current_exported_keys() {
                            replicas.install_block_keys(&keys);
                        }
                        apply_balancer_bandwidth(&replicas, &beat.effects);
                        for effect in &beat.effects {
                            if let CommandEffect::Invalidate { blocks, .. } = effect {
                                for (id, _) in blocks {
                                    replicas.log_fresh_invalidate(*id);
                                }
                            }
                        }
                    }
                    Err(err) => {
                        status.note_actor(&addr, "INIT_FAILED");
                        warn!(namenode = %addr, %err, "register failed");
                        thread::sleep(interval);
                        continue;
                    }
                }
                run_actor_session(
                    &mut actor,
                    &addr,
                    interval,
                    report_every,
                    reserved,
                    &replicas,
                    &metrics,
                    wake,
                    None,
                    Some(&workers),
                );
                status.note_actor(&addr, "EXITED");
            }
            Err(err) => {
                status.note_actor(&addr, "CONNECTING");
                warn!(namenode = %addr, %err, "namenode connect failed");
                thread::sleep(interval);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_actor_session<C: NamenodeRpc>(
    actor: &mut BpServiceActor<C>,
    addr: &str,
    interval: Duration,
    report_every: Duration,
    reserved: u64,
    replicas: &ReplicaSet,
    metrics: &DnMetrics,
    wake: Receiver<()>,
    stop: Option<&std::sync::atomic::AtomicBool>,
    workers: Option<&CommandWorkers>,
) {
    let mut last_report = Instant::now();
    // First pass heartbeats immediately, matching the previous loop.
    let mut last_heartbeat = Instant::now()
        .checked_sub(interval)
        .unwrap_or_else(Instant::now);
    loop {
        if stop.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Relaxed))
            || replicas.shutdown_requested().is_some()
        {
            break;
        }
        if let Some(incremental) = replicas.take_triggered_report(addr) {
            if incremental {
                let (pending, seq) = replicas.take_with_seq(addr);
                if !pending.is_empty() {
                    if let Err(err) = actor.send_incremental(&pending) {
                        replicas.requeue(addr, pending);
                        warn!(namenode = %addr, %err, "triggered incremental block report failed");
                        break;
                    }
                    replicas.note_ibr_flushed(addr, seq);
                }
            } else if let Err(err) = actor.send_full_report(replicas) {
                warn!(namenode = %addr, %err, "triggered full block report failed");
                break;
            } else {
                last_report = Instant::now();
            }
        }
        let (events, seq) = replicas.take_with_seq(addr);
        if !events.is_empty() {
            #[cfg(test)]
            replicas.note_ibr_flush();
            if let Err(err) = actor.send_incremental(&events) {
                replicas.requeue(addr, events);
                warn!(namenode = %addr, %err, "incremental block report failed");
                break;
            }
            replicas.note_ibr_flushed(addr, seq);
        }
        let bad_blocks = replicas.take_bad_blocks(addr);
        if !bad_blocks.is_empty() {
            if let Err(err) = actor.report_bad_blocks(&bad_blocks) {
                warn!(namenode = %addr, %err, "reportBadBlocks failed");
            }
        }
        for (code, msg) in replicas.take_error_reports(addr) {
            if let Err(err) = actor.error_report(code, &msg) {
                warn!(namenode = %addr, %err, "errorReport failed");
            }
        }
        if last_heartbeat.elapsed() >= interval {
            if last_report.elapsed() >= report_every {
                match actor.send_full_report(replicas) {
                    Ok(beat) => {
                        last_report = Instant::now();
                        replicas.note_actor_role(addr, beat.role == HaRole::Active);
                        if beat.role == HaRole::Active {
                            dispatch_invalidate(workers, replicas, &beat.effects);
                        }
                    }
                    Err(err) => {
                        warn!(namenode = %addr, %err, "full block report failed");
                        break;
                    }
                }
            }
            refresh_dataset(replicas, reserved, metrics);
            let mut stats = metrics.storage_view();
            stats.xceiver_count = metrics.xceiver_count();
            stats.block_pool_used = stats.dfs_used;
            #[cfg(test)]
            replicas.note_heartbeat();
            match actor.heartbeat(&stats, &[]) {
                Ok(beat) => {
                    if let Some(keys) = crate::block_tokens::current_exported_keys() {
                        replicas.install_block_keys(&keys);
                    }
                    #[cfg(test)]
                    replicas.note_adoption_check();
                    if replicas.needs_adoption() && replicas.try_begin_adoption() {
                        let (adoption, me) = actor.adoption_context();
                        let worker = replicas.clone();
                        let namenode = addr.to_string();
                        match thread::Builder::new().name("adopt".into()).spawn(move || {
                            let _done = crate::replica::AdoptionDone(&worker);
                            crate::nn_blocks::adopt_after_heartbeat(
                                &worker, &namenode, &adoption, &me,
                            );
                        }) {
                            Ok(_) => {}
                            Err(err) => {
                                replicas.end_adoption();
                                warn!(%err, "adoption worker did not start");
                            }
                        }
                    }
                    replicas.note_actor_role(addr, beat.role == HaRole::Active);
                    if beat.report_after_active {
                        match actor.send_full_report(replicas) {
                            Ok(report) => {
                                last_report = Instant::now();
                                replicas.note_actor_role(addr, report.role == HaRole::Active);
                                apply_balancer_bandwidth(replicas, &report.effects);
                                if report.role == HaRole::Active {
                                    dispatch_invalidate(workers, replicas, &report.effects);
                                }
                            }
                            Err(err) => {
                                warn!(namenode = %addr, %err, "full block report failed");
                                break;
                            }
                        }
                    }
                    apply_balancer_bandwidth(replicas, &beat.effects);
                    if beat.role == HaRole::Active {
                        dispatch_invalidate(workers, replicas, &beat.effects);
                        dispatch_transfer(workers, replicas, metrics, &beat.effects);
                        apply_recovery(actor, replicas, &beat.effects);
                    }
                }
                Err(err) => {
                    warn!(namenode = %addr, %err, "heartbeat failed");
                    break;
                }
            }
            last_heartbeat = Instant::now();
        }
        let wait = interval.saturating_sub(last_heartbeat.elapsed());
        match wake.recv_timeout(wait) {
            Ok(()) => while wake.try_recv().is_ok() {},
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    replicas.note_actor_role(addr, false);
}

fn dispatch_invalidate(
    workers: Option<&CommandWorkers>,
    replicas: &ReplicaSet,
    effects: &[CommandEffect],
) {
    if let Some(workers) = workers {
        workers.enqueue_invalidate(effects);
    } else {
        apply_invalidate(replicas, effects);
        replicas.flush_deferred_invalidates();
    }
}

fn dispatch_transfer(
    workers: Option<&CommandWorkers>,
    replicas: &ReplicaSet,
    metrics: &DnMetrics,
    effects: &[CommandEffect],
) {
    if let Some(workers) = workers {
        workers.enqueue_transfer(effects);
    } else {
        apply_transfer(replicas, metrics, effects);
    }
}

fn connect_actor(addr: &str, user: &str) -> Result<RpcClient<TcpStream>, HdfsError> {
    let socket = addr
        .to_socket_addrs_first()
        .ok_or_else(|| HdfsError::Protocol(format!("bad namenode address {addr}")))?;
    let stream = TcpStream::connect_timeout(&socket, Duration::from_secs(10))
        .map_err(|err| HdfsError::Protocol(format!("{addr}: {err}")))?;
    stream
        .set_nodelay(true)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
    RpcClient::handshake_datanode(stream, user, client_id())
}

trait FirstAddr {
    fn to_socket_addrs_first(&self) -> Option<std::net::SocketAddr>;
}

impl FirstAddr for str {
    fn to_socket_addrs_first(&self) -> Option<std::net::SocketAddr> {
        self.to_socket_addrs().ok()?.next()
    }
}

fn client_id() -> [u8; CLIENT_ID_LEN] {
    let mut id = [0u8; CLIENT_ID_LEN];
    if let Ok(mut file) = fs::File::open("/dev/urandom") {
        let _ = file.read_exact(&mut id);
    }
    id
}

fn data_loop(
    listener: TcpListener,
    replicas: ReplicaSet,
    metrics: DnMetrics,
    identity: Registration,
    block_size: u64,
    xceiver: XceiverConfig,
) -> Result<(), HdfsError> {
    loop {
        for conn in listener.incoming() {
            match conn {
                Ok(stream) => {
                    let replicas = replicas.clone();
                    let metrics = metrics.clone();
                    let identity = identity.clone();
                    let _ = thread::Builder::new()
                        .name("xceiver".into())
                        .spawn(move || {
                            handle_connection_with_config(
                                stream, &replicas, &metrics, &identity, block_size, xceiver,
                            );
                        });
                }
                Err(err) => warn!(%err, "accept failed"),
            }
        }
    }
}

/// Hadoop BlockRecoveryWorker RecoveryTaskContiguous.syncBlock.
///
/// Candidates are (original state, length) with Hadoop ReplicaState values
/// (0 FINALIZED, 1 RBW, 2 RWR). Replicas of length 0 and states worse than RWR
/// are ignored, as RecoveryTaskContiguous.recover does. Returns the synced
/// length and a predicate telling whether a replica participates, or None when
/// no replica qualifies. For truncate recovery the length is the truncate
/// target, but the participating set is chosen the same way.
///
/// Which replicas syncBlock sends updateReplicaUnderRecovery to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SyncParticipants {
    /// Best state FINALIZED: finalized replicas, plus RBW replicas whose
    /// length equals the finalized length.
    Finalized { finalized: u64 },
    /// Best state RBW or RWR: only replicas in that same state.
    Best(i32),
}

impl SyncParticipants {
    fn contains(self, state: i32, len: u64) -> bool {
        match self {
            Self::Finalized { finalized } => state == 0 || (state == 1 && len == finalized),
            Self::Best(best) => state == best,
        }
    }
}

fn sync_recovery(
    candidates: &[(i32, u64)],
    truncate_len: Option<u64>,
) -> Result<Option<(u64, SyncParticipants)>, String> {
    const FINALIZED: i32 = 0;
    const RWR: i32 = 2;
    let sync_list: Vec<(i32, u64)> = candidates
        .iter()
        .copied()
        .filter(|(state, len)| *len > 0 && (FINALIZED..=RWR).contains(state))
        .collect();
    let Some(best) = sync_list.iter().map(|(state, _)| *state).min() else {
        return Ok(None);
    };
    let (len, participating) = if best == FINALIZED {
        let mut finalized_len: Option<u64> = None;
        for &(state, len) in &sync_list {
            if state == FINALIZED {
                if let Some(prev) = finalized_len {
                    if prev != len {
                        return Err(format!(
                            "Inconsistent size of finalized replicas: {len} != {prev}"
                        ));
                    }
                }
                finalized_len = Some(len);
            }
        }
        let finalized = finalized_len.expect("best == FINALIZED implies finalized replica");
        (finalized, SyncParticipants::Finalized { finalized })
    } else {
        let min_len = sync_list
            .iter()
            .filter(|(state, _)| *state == best)
            .map(|(_, len)| *len)
            .min()
            .expect("sync_list non-empty");
        (min_len, SyncParticipants::Best(best))
    };
    Ok(Some((truncate_len.unwrap_or(len), participating)))
}

fn apply_recovery<C: NamenodeRpc>(
    actor: &mut BpServiceActor<C>,
    replicas: &ReplicaSet,
    effects: &[CommandEffect],
) {
    use hdfs_proto::vendor::hadoop::hdfs::DatanodeIdProto;

    for effect in effects {
        let CommandEffect::Recover { blocks } = effect else {
            continue;
        };
        let reg = actor.registration().clone();
        for block in blocks {
            let is_truncate = block.truncate_block.is_some();
            let new_block_id = block.truncate_block.as_ref().map(|tb| tb.block_id);
            let mut pool = block.pool_id.clone();

            // Phase 1: initReplicaRecovery on local + all peer replicas to agree on sync length
            // (Hadoop BlockRecoveryWorker.RecoveryTaskContiguous.recover).
            if pool.is_empty() {
                if let Some(local) = replicas.locate_for_recovery(block.block_id) {
                    pool = local.block_pool_id;
                }
            }
            let effective_pool = if pool.is_empty() {
                reg.block_pool_id.clone()
            } else {
                pool.clone()
            };
            let mut error_count: usize = 0;
            let mut total_locs: usize = 1;
            let mut candidate_replica_cnt: usize = 0;
            let mut aborted_in_progress = false;

            let mut local_info: Option<crate::replica::InitRecoveryInfo> = None;
            match replicas.init_replica_recovery(
                block.block_id,
                &effective_pool,
                block.generation,
                block.new_generation,
            ) {
                Ok(info) => {
                    if info.generation >= block.generation && info.length > 0 {
                        candidate_replica_cnt += 1;
                        local_info = Some(info);
                    }
                }
                Err(crate::replica::RecoveryError::NotFound) => {}
                Err(crate::replica::RecoveryError::RecoveryInProgress(msg)) => {
                    warn!(
                        block_id = block.block_id,
                        recovery_id = block.new_generation,
                        %msg,
                        "local recovery already in progress; aborting"
                    );
                    aborted_in_progress = true;
                }
                Err(crate::replica::RecoveryError::Io(msg)) => {
                    error_count += 1;
                    warn!(
                        block_id = block.block_id,
                        %msg,
                        "local initReplicaRecovery failed"
                    );
                }
            }
            if aborted_in_progress {
                continue;
            }

            let mut peer_sessions = Vec::new();
            for peer in &block.locations {
                if peer.uuid == reg.uuid || peer.ipc_port == 0 {
                    continue;
                }
                total_locs += 1;
                match crate::ipc::init_peer_replica_recovery(
                    peer,
                    &effective_pool,
                    block.block_id,
                    block.generation,
                    block.num_bytes,
                    block.new_generation,
                    block.truncate_block.as_ref(),
                ) {
                    Ok(Some(session)) => {
                        if session.generation >= block.generation && session.length > 0 {
                            candidate_replica_cnt += 1;
                            peer_sessions.push(session);
                        }
                    }
                    Ok(None) => {}
                    Err(crate::ipc::PeerInitError::RecoveryInProgress(msg)) => {
                        warn!(
                            block_id = block.block_id,
                            peer = %peer.uuid,
                            recovery_id = block.new_generation,
                            %msg,
                            "peer recovery already in progress; aborting"
                        );
                        aborted_in_progress = true;
                        break;
                    }
                    Err(crate::ipc::PeerInitError::Io(err)) => {
                        error_count += 1;
                        warn!(
                            block_id = block.block_id,
                            peer = %peer.uuid,
                            %err,
                            "peer initReplicaRecovery failed"
                        );
                    }
                }
            }
            if aborted_in_progress {
                continue;
            }
            if error_count == total_locs {
                warn!(
                    block_id = block.block_id,
                    "all datanodes failed initReplicaRecovery"
                );
                continue;
            }

            let mut candidates: Vec<(i32, u64)> = Vec::new();
            if let Some(info) = local_info {
                candidates.push((info.state, info.length));
            }
            for session in &peer_sessions {
                candidates.push((session.state, session.length));
            }
            let sync = match sync_recovery(
                &candidates,
                block.truncate_block.as_ref().map(|tb| tb.num_bytes),
            ) {
                Ok(sync) => sync,
                Err(msg) => {
                    warn!(block_id = block.block_id, %msg, "block recovery aborted");
                    continue;
                }
            };
            let Some((target_len, participating)) = sync else {
                if candidate_replica_cnt > 0 {
                    warn!(
                        block_id = block.block_id,
                        candidate_replica_cnt,
                        "block recovery: candidate replicas exist but none is RWR or better"
                    );
                    continue;
                }
                // All datanodes lack the block or have 0-length replicas: delete block.
                if let Err(err) = actor.commit_block_synchronization_delete(
                    &effective_pool,
                    block.block_id,
                    block.generation,
                    block.new_generation,
                ) {
                    warn!(
                        block_id = block.block_id,
                        %err,
                        "commitBlockSynchronization(deleteBlock=true) failed"
                    );
                }
                continue;
            };
            let local_participates =
                local_info.is_some_and(|info| participating.contains(info.state, info.length));

            // Phase 2: updateReplicaUnderRecovery on local + participating peers.
            let mut targets: Vec<DatanodeIdProto> = Vec::new();
            let mut storages: Vec<String> = Vec::new();

            if let Some(info) = local_info {
                if local_participates && info.length >= target_len {
                    match replicas.update_replica_under_recovery(
                        block.block_id,
                        &effective_pool,
                        Some(info.length),
                        block.new_generation,
                        new_block_id,
                        target_len,
                        is_truncate,
                    ) {
                        Ok(updated) => {
                            if pool.is_empty() {
                                pool = updated.block_pool_id.clone();
                            }
                            replicas.publish(BlockEvent {
                                block_id: updated.block_id,
                                generation: updated.generation,
                                num_bytes: updated.length,
                                change: BlockChange::Received,
                                block_pool_id: updated.block_pool_id.clone(),
                            });
                            targets.push(DatanodeIdProto {
                                ip_addr: reg.ip_addr.clone(),
                                host_name: reg.hostname.clone(),
                                datanode_uuid: reg.uuid.clone(),
                                xfer_port: reg.xfer_port,
                                info_port: reg.info_port,
                                ipc_port: reg.ipc_port,
                                info_secure_port: None,
                            });
                            storages.push(reg.storage_uuid.clone());
                        }
                        Err(err) => {
                            warn!(
                                block_id = block.block_id,
                                ?err,
                                "block recovery left local replica unchanged"
                            );
                        }
                    }
                }
            }

            for session in peer_sessions {
                if !participating.contains(session.state, session.length)
                    || session.length < target_len
                {
                    warn!(
                        block_id = block.block_id,
                        peer = %session.target.uuid,
                        have = session.length,
                        want = target_len,
                        "skipping peer replica that does not participate in recovery"
                    );
                    continue;
                }
                let peer = session.target.clone();
                match session.update(
                    &effective_pool,
                    block.block_id,
                    block.new_generation,
                    target_len,
                    block.truncate_block.as_ref(),
                ) {
                    Ok(storage_uuid) => {
                        targets.push(DatanodeIdProto {
                            ip_addr: peer.ip_addr,
                            host_name: peer.hostname,
                            datanode_uuid: peer.uuid,
                            xfer_port: peer.xfer_port,
                            info_port: peer.info_port,
                            ipc_port: peer.ipc_port,
                            info_secure_port: None,
                        });
                        storages.push(storage_uuid);
                    }
                    Err(err) => {
                        warn!(
                            block_id = block.block_id,
                            peer = %peer.uuid,
                            %err,
                            "peer updateReplicaUnderRecovery failed"
                        );
                    }
                }
            }

            if targets.is_empty() {
                warn!(
                    block_id = block.block_id,
                    "block recovery had no participating datanodes; skipping commit"
                );
                continue;
            }
            if pool.is_empty() {
                pool = reg.block_pool_id.clone();
            }
            if let Err(err) = actor.commit_block_synchronization_targets(
                &pool,
                block.block_id,
                block.generation,
                block.new_generation,
                target_len,
                &targets,
                &storages,
            ) {
                warn!(
                    block_id = block.block_id,
                    %err,
                    "commitBlockSynchronization failed"
                );
            } else {
                info!(
                    block_id = block.block_id,
                    length = target_len,
                    generation = block.new_generation,
                    targets = targets.len(),
                    truncate = is_truncate,
                    "block recovery committed"
                );
            }
            let addr = actor.endpoint().rpc_address.clone();
            let (events, seq) = replicas.take_with_seq(&addr);
            if let Err(err) = actor.send_incremental(&events) {
                replicas.requeue(&addr, events);
                warn!(%err, "block recovery incremental report failed");
            } else {
                replicas.note_ibr_flushed(&addr, seq);
            }
        }
    }
}

fn apply_balancer_bandwidth(replicas: &ReplicaSet, effects: &[CommandEffect]) {
    for effect in effects {
        if let CommandEffect::SetBalancerBandwidth { bytes_per_sec } = effect {
            replicas.set_balancer_bandwidth(*bytes_per_sec);
            info!(
                bandwidth = bytes_per_sec,
                "DNA_BALANCERBANDWIDTHUPDATE applied"
            );
        }
    }
}

fn apply_transfer(replicas: &ReplicaSet, metrics: &DnMetrics, effects: &[CommandEffect]) {
    for effect in effects {
        let CommandEffect::Transfer { jobs } = effect else {
            continue;
        };
        for job in jobs {
            metrics.add_xmits_in_progress(1);
            let result = transfer_one(replicas, job);
            metrics.add_xmits_in_progress(-1);
            if let Err(err) = result {
                warn!(block_id = job.block_id, %err, "block transfer failed");
            }
        }
    }
}

fn transfer_one(
    replicas: &ReplicaSet,
    job: &crate::commands::TransferJob,
) -> Result<(), HdfsError> {
    let storage = replicas.storage();
    let data_path = storage.block_file(job.block_id)?;
    let side_path = storage.sidecar_file(job.block_id)?;
    let side = fs::read_to_string(&side_path).unwrap_or_default();
    let generation = side
        .lines()
        .find_map(|line| line.strip_prefix("gen="))
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(job.generation);
    let side_pool = side
        .lines()
        .find_map(|line| line.strip_prefix("pool="))
        .filter(|value| !value.is_empty());
    if let Some(stored_pool) = side_pool {
        if !job.pool_id.is_empty() && stored_pool != job.pool_id {
            return Err(HdfsError::Protocol(format!(
                "refusing cross-pool block transfer for block {}: command pool {} != stored pool {}",
                job.block_id, job.pool_id, stored_pool
            )));
        }
    }
    let pool = if !job.pool_id.is_empty() {
        job.pool_id.as_str()
    } else {
        side_pool.unwrap_or("")
    };
    let bpc = side
        .lines()
        .find_map(|line| line.strip_prefix("bpc="))
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(512);
    for target in &job.targets {
        crate::data_xceiver::set_transfer_token(replicas.issue_block_token(
            pool,
            job.block_id,
            hdfs_pqe::AccessMode::WRITE.union(hdfs_pqe::AccessMode::COPY),
        ));
        crate::data_xceiver::client_write_block_from_file(
            "DN_TRANSFER",
            pool,
            job.block_id,
            generation,
            bpc,
            std::slice::from_ref(target),
            &data_path,
        )?;
        crate::data_xceiver::set_transfer_token(None);
        info!(
            block_id = job.block_id,
            target = %target.uuid,
            "DNA_TRANSFER copied"
        );
    }
    Ok(())
}

fn apply_invalidate(replicas: &ReplicaSet, effects: &[CommandEffect]) {
    for effect in effects {
        if let CommandEffect::Invalidate { pool_id, blocks } = effect {
            for (id, generation) in blocks {
                replicas.invalidate_in_pool(pool_id, *id, Some(*generation));
            }
        }
    }
}

fn refresh_dataset(replicas: &ReplicaSet, reserved: u64, metrics: &DnMetrics) {
    let root = replicas.storage().root();
    let (capacity, avail) = match disk_bytes(&root) {
        Some(pair) => pair,
        None => {
            warn!(path = %root.display(), "df failed; reporting capacity 0");
            (0, 0)
        }
    };
    let snapshot = replicas.report_dfs_snapshot();
    let dfs_used = replicas
        .storage()
        .disk_space()
        .dfs_bytes_for_report(snapshot.dfs);
    let (capacity, remaining) = match replicas
        .storage()
        .disk_space()
        .report(replicas.storage().root_path(), || snapshot.dfs)
    {
        Ok(report) => (report.capacity, report.available),
        Err(_) => (capacity, avail.saturating_sub(reserved)),
    };
    let blocks = snapshot.blocks;
    metrics.set_dataset(capacity, dfs_used, remaining, blocks);
}

fn disk_bytes(path: &std::path::Path) -> Option<(u64, u64)> {
    // rustix wraps `statvfs` without `unsafe`, which this crate forbids.
    // Fields are already `u64` on every Linux target, including armv7.
    let stat = rustix::fs::statvfs(path).ok()?;
    let frsize = if stat.f_frsize == 0 {
        stat.f_bsize
    } else {
        stat.f_frsize
    };
    let capacity = stat.f_blocks.saturating_mul(frsize);
    let avail = stat.f_bavail.saturating_mul(frsize);
    Some((capacity, avail))
}

/// `dfs.blockreport.intervalMsec`. Hadoop 3.5.0 defaults to 6 hours.
fn block_report_interval(extra: &std::collections::BTreeMap<String, String>) -> Duration {
    let ms = extra
        .get("dfs.blockreport.intervalMsec")
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .unwrap_or(21_600_000);
    Duration::from_millis(ms.max(1))
}

fn reserved_bytes(extra: &std::collections::BTreeMap<String, String>) -> u64 {
    extra
        .get("dfs.datanode.du.reserved")
        .map(|raw| parse_bytes(raw))
        .unwrap_or(0)
}

fn parse_bytes(raw: &str) -> u64 {
    let raw = raw.trim();
    let split = raw
        .find(|ch: char| ch.is_ascii_alphabetic())
        .unwrap_or(raw.len());
    let (number, suffix) = raw.split_at(split);
    let factor: u64 = match suffix.to_ascii_lowercase().as_str() {
        "" => 1,
        "k" => 1024,
        "m" => 1024 * 1024,
        "g" => 1024 * 1024 * 1024,
        _ => 1,
    };
    number
        .trim()
        .parse::<u64>()
        .unwrap_or(0)
        .saturating_mul(factor)
}

fn load_or_create_ids(storage: &BlockStorage) -> Result<(String, String), HdfsError> {
    if let Some(identity) = storage.java_identity() {
        if let Ok(from_env) = std::env::var("HDFS_RS_DATANODE_UUID") {
            let from_env = from_env.trim();
            if !from_env.is_empty() && from_env != identity.datanode_uuid {
                warn!(
                    version = %identity.datanode_uuid,
                    env = %from_env,
                    "HDFS_RS_DATANODE_UUID differs from current/VERSION; using the VERSION datanodeUuid"
                );
            }
        }
        return Ok((identity.datanode_uuid, identity.storage_id));
    }
    if storage.is_java() {
        // Fresh unformatted Java volume: do not write legacy `dnid`; the
        // chosen datanodeUuid and Hadoop-compatible DS-<uuid> storageID are
        // persisted to `current/VERSION` during the NameNode handshake.
        if let Ok(uuid) = std::env::var("HDFS_RS_DATANODE_UUID") {
            let uuid = uuid.trim();
            if uuid.is_empty() {
                return Err(HdfsError::Protocol("HDFS_RS_DATANODE_UUID is empty".into()));
            }
            return Ok((uuid.to_string(), crate::java_layout::generate_storage_id()));
        }
        if std::env::var("HDFS_RS_NEW_DATANODE").ok().as_deref() != Some("1") {
            return Err(HdfsError::Protocol(
                "refusing to register a new DataNode UUID. A new UUID at an existing transfer address makes the NameNode removeDatanode and wipe that node's replicas. Set HDFS_RS_DATANODE_UUID to the Java datanodeUuid, or HDFS_RS_NEW_DATANODE=1 only when this address is not already a DataNode.".into(),
            ));
        }
        return Ok((
            crate::java_layout::generate_uuid_v4(),
            crate::java_layout::generate_storage_id(),
        ));
    }
    let root = storage.root();
    let path = root.join("dnid");
    if let Ok(text) = fs::read_to_string(&path) {
        let mut lines = text.lines();
        let dn = lines.next().unwrap_or("").trim();
        let storage = lines.next().unwrap_or("").trim();
        if !dn.is_empty() && !storage.is_empty() {
            return Ok((dn.to_string(), storage.to_string()));
        }
    }
    if let Ok(uuid) = std::env::var("HDFS_RS_DATANODE_UUID") {
        let uuid = uuid.trim();
        if uuid.is_empty() {
            return Err(HdfsError::Protocol("HDFS_RS_DATANODE_UUID is empty".into()));
        }
        let storage = format!("ds-{uuid}");
        fs::write(&path, format!("{uuid}\n{storage}\n")).map_err(|err| {
            HdfsError::Protocol(format!("cannot write {}: {err}", path.display()))
        })?;
        return Ok((uuid.to_string(), storage));
    }
    if std::env::var("HDFS_RS_NEW_DATANODE").ok().as_deref() != Some("1") {
        return Err(HdfsError::Protocol(
            "refusing to register a new DataNode UUID. A new UUID at an existing transfer address makes the NameNode removeDatanode and wipe that node's replicas. Set HDFS_RS_DATANODE_UUID to the Java datanodeUuid, or HDFS_RS_NEW_DATANODE=1 only when this address is not already a DataNode.".into(),
        ));
    }
    let dn = format!("hdfs-rs-{}", hex_id());
    let storage = format!("ds-{}", hex_id());
    fs::write(&path, format!("{dn}\n{storage}\n"))
        .map_err(|err| HdfsError::Protocol(format!("cannot write {}: {err}", path.display())))?;
    Ok((dn, storage))
}

fn hex_id() -> String {
    let mut bytes = [0u8; 8];
    if let Ok(mut file) = fs::File::open("/dev/urandom") {
        let _ = file.read_exact(&mut bytes);
    }
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

// Protocol constant is referenced so the handshake target stays visible here.
const _PROTOCOL: &str = DATANODE_PROTOCOL;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    use hdfs_proto::vendor::hadoop::hdfs::datanode::{
        BlockReceivedAndDeletedResponseProto, BlockReportResponseProto, HeartbeatResponseProto,
        RegisterDatanodeRequestProto, RegisterDatanodeResponseProto,
    };
    use hdfs_proto::vendor::hadoop::hdfs::{
        nnha_status_heartbeat_proto, NamespaceInfoProto, NnhaStatusHeartbeatProto,
        StorageInfoProto, VersionResponseProto,
    };
    use prost::Message;

    use crate::endpoints::NamenodeEndpoint;
    use crate::messages::BlockChange;
    use crate::rpc::NamenodeRpc;

    struct FakeNn {
        calls: Vec<String>,
    }

    impl NamenodeRpc for FakeNn {
        fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
            self.calls.push(method.to_string());
            match method {
                "versionRequest" => Ok(VersionResponseProto {
                    info: NamespaceInfoProto {
                        build_version: "3.5.0".into(),
                        unused: 1,
                        block_pool_id: "BP-example".into(),
                        storage_info: StorageInfoProto {
                            layout_version: 0xffff_ff80,
                            namespce_id: 42,
                            cluster_id: "CID-example".into(),
                            c_time: 9,
                        },
                        software_version: "3.5.0".into(),
                        capabilities: None,
                        state: None,
                    },
                }
                .encode_to_vec()),
                "registerDatanode" => {
                    let req = RegisterDatanodeRequestProto::decode(request).unwrap();
                    Ok(RegisterDatanodeResponseProto {
                        registration: req.registration,
                    }
                    .encode_to_vec())
                }
                "blockReport" => Ok(BlockReportResponseProto { cmd: None }.encode_to_vec()),
                "blockReceivedAndDeleted" => {
                    Ok(BlockReceivedAndDeletedResponseProto {}.encode_to_vec())
                }
                "sendHeartbeat" => Ok(HeartbeatResponseProto {
                    cmds: Vec::new(),
                    ha_status: NnhaStatusHeartbeatProto {
                        state: nnha_status_heartbeat_proto::State::Active as i32,
                        txid: 1,
                    },
                    rolling_upgrade_status: None,
                    rolling_upgrade_status_v2: None,
                    full_block_report_lease_id: None,
                    is_slownode: None,
                }
                .encode_to_vec()),
                other => Err(HdfsError::Protocol(format!("unexpected method {other}"))),
            }
        }
    }

    fn test_registration() -> Registration {
        Registration {
            ip_addr: "192.0.2.50".into(),
            hostname: "nodea.example".into(),
            uuid: "dn-nodea".into(),
            xfer_port: 9866,
            info_port: 9864,
            ipc_port: 9867,
            layout_version: 0,
            namespace_id: 0,
            cluster_id: String::new(),
            ctime: 0,
            block_pool_id: String::new(),
            storage_uuid: "ds-usb".into(),
            storage_type: 1,
        }
    }

    #[test]
    fn adopted_version_does_not_require_a_new_datanode_flag() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-adopt-id-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let sample = crate::java_layout::write_sample_volume(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let (uuid, storage_id) = load_or_create_ids(&storage).unwrap();
        assert_eq!(uuid, sample.uuid);
        assert_eq!(storage_id, sample.storage_id);
        assert!(!dir.join("dnid").exists());
        assert!(sample.existing_data.is_file());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn statvfs_reports_nonzero_capacity_and_avail() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-statvfs-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let (capacity, avail) = disk_bytes(&dir).expect("statvfs");
        assert!(capacity > 0, "capacity {capacity}");
        assert!(avail > 0, "avail {avail}");
        assert!(avail <= capacity, "avail {avail} capacity {capacity}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_burst_of_block_events_drains_wake_without_spinning_heartbeats() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-wake-burst-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        let replicas = ReplicaSet::new(storage);
        let wake = replicas.register_actor("nn");
        let endpoint = NamenodeEndpoint {
            nameservice: "ns1".into(),
            namenode_id: "nn1".into(),
            rpc_address: "nn".into(),
        };
        let mut actor =
            BpServiceActor::new(endpoint, FakeNn { calls: Vec::new() }, test_registration());
        actor.startup_reporting(Some(&replicas)).unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let worker_stop = stop.clone();
        let worker_replicas = replicas.clone();
        let metrics = DnMetrics::new();
        let worker = thread::spawn(move || {
            run_actor_session(
                &mut actor,
                "nn",
                Duration::from_secs(30),
                Duration::from_secs(3_600),
                0,
                &worker_replicas,
                &metrics,
                wake,
                Some(worker_stop.as_ref()),
                None,
            );
        });

        let started = Instant::now();
        while replicas.heartbeats() == 0 && started.elapsed() < Duration::from_secs(2) {
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(replicas.heartbeats(), 1);

        for id in 1..=220u64 {
            replicas.publish(BlockEvent {
                block_id: id,
                generation: 1,
                num_bytes: 4,
                change: BlockChange::Received,
                block_pool_id: "BP-example".into(),
            });
        }

        let flushed = Instant::now();
        while replicas.ibr_flushes() == 0 && flushed.elapsed() < Duration::from_secs(2) {
            thread::sleep(Duration::from_millis(10));
        }
        thread::sleep(Duration::from_millis(50));
        assert!(
            replicas.ibr_flushes() >= 1,
            "incremental reports were not flushed"
        );
        assert!(
            replicas.heartbeats() < 5,
            "wake burst ran {} full heartbeats",
            replicas.heartbeats()
        );
        assert!(
            replicas.adoption_checks() < 5,
            "wake burst ran {} adoption checks",
            replicas.adoption_checks()
        );
        assert_eq!(
            replicas.adoption_scans(),
            1,
            "needs_adoption rescanned sidecars on the wake burst"
        );

        stop.store(true, Ordering::Relaxed);
        replicas.publish(BlockEvent {
            block_id: 999,
            generation: 1,
            num_bytes: 1,
            change: BlockChange::Received,
            block_pool_id: "BP-example".into(),
        });
        worker.join().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn lease_recovery_sync_length_follows_hadoop_sync_block() {
        // RBW (1) beats RWR (2): a shorter restarted replica must not shrink
        // the RBW length, and only RBW replicas participate.
        let (len, part) = sync_recovery(&[(1, 100), (2, 60)], None).unwrap().unwrap();
        assert_eq!(len, 100);
        assert!(part.contains(1, 100));
        assert!(!part.contains(2, 60));
        // Only RWR replicas: minimum RWR length.
        let (len, part) = sync_recovery(&[(2, 90), (2, 70)], None).unwrap().unwrap();
        assert_eq!(len, 70);
        assert!(part.contains(2, 90));
        // RBW replicas: minimum RBW length.
        let (len, _) = sync_recovery(&[(1, 100), (1, 80), (1, 90)], None)
            .unwrap()
            .unwrap();
        assert_eq!(len, 80);
        // FINALIZED wins: RBW participates only at the finalized length.
        let (len, part) = sync_recovery(&[(0, 100), (1, 120), (1, 100), (2, 100)], None)
            .unwrap()
            .unwrap();
        assert_eq!(len, 100);
        assert!(part.contains(0, 100));
        assert!(!part.contains(1, 120));
        assert!(part.contains(1, 100));
        assert!(!part.contains(2, 100));
        // Inconsistent FINALIZED replica sizes must abort recovery (BlockRecoveryWorker.java:226).
        assert!(sync_recovery(&[(0, 100), (0, 80)], None).is_err());
        // Zero-length and RUR/TEMPORARY replicas are ignored.
        assert!(sync_recovery(&[(1, 0), (3, 50), (4, 50)], None)
            .unwrap()
            .is_none());
        // Truncate recovery uses the truncate length with the same participants.
        let (len, part) = sync_recovery(&[(1, 1000), (2, 300)], Some(400))
            .unwrap()
            .unwrap();
        assert_eq!(len, 400);
        assert!(part.contains(1, 1000));
        assert!(!part.contains(2, 300));
    }
}

#[cfg(test)]
mod command_worker_tests {
    use super::*;
    use crate::replica::{write_sidecar, Sidecar};

    fn replicas(name: &str) -> (std::path::PathBuf, ReplicaSet) {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("blocks")).unwrap();
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        (dir, ReplicaSet::new(storage))
    }

    fn write_block(dir: &std::path::Path, id: u64, generation: u64) {
        let payload = vec![0x5Au8; 1024];
        std::fs::write(dir.join("blocks").join(id.to_string()), &payload).unwrap();
        let crcs =
            crate::checksum::checksum_reader(payload.as_slice(), crate::ChecksumKind::Crc32c, 512)
                .unwrap();
        write_sidecar(
            &dir.join("blocks").join(format!("{id}.chk")),
            &Sidecar {
                generation,
                kind: crate::ChecksumKind::Crc32c,
                bpc: 512,
                len: 1024,
                crcs,
                block_pool_id: "BP-q".into(),
                crc_base: 0,
            },
        )
        .unwrap();
    }

    fn restamp(dir: &std::path::Path, id: u64, generation: u64) {
        write_block(dir, id, generation);
    }

    fn exists(dir: &std::path::Path, id: u64) -> bool {
        dir.join("blocks").join(id.to_string()).exists()
    }

    fn invalidate(blocks: Vec<(u64, u64)>) -> CommandEffect {
        CommandEffect::Invalidate {
            pool_id: "BP-q".into(),
            blocks,
        }
    }

    fn wait_until(mut done: impl FnMut() -> bool) -> bool {
        for _ in 0..500 {
            if done() {
                return true;
            }
            thread::sleep(Duration::from_millis(10));
        }
        false
    }

    #[test]
    fn queued_invalidate_skips_replica_restamped_by_recovery() {
        let (dir, replicas) = replicas("queued-invalidate-restamp");
        write_block(&dir, 9101, 1001);
        write_block(&dir, 9102, 1001);
        replicas.set_invalidate_gate(true);
        let workers = CommandWorkers::spawn(replicas.clone(), DnMetrics::default()).unwrap();
        // The NameNode invalidates both blocks at generation 1001.
        workers.enqueue_invalidate(&[invalidate(vec![(9101, 1001), (9102, 1001)])]);
        // While the invalidate is queued, recovery restamps 9101 to 1005.
        restamp(&dir, 9101, 1005);
        replicas.set_invalidate_gate(false);
        assert!(
            wait_until(|| !exists(&dir, 9102)),
            "matching generation is deleted"
        );
        thread::sleep(Duration::from_millis(50));
        assert!(
            exists(&dir, 9101),
            "restamped replica must survive the old invalidate"
        );
        // A later invalidate that names the new generation deletes it.
        workers.enqueue_invalidate(&[invalidate(vec![(9101, 1005)])]);
        assert!(wait_until(|| !exists(&dir, 9101)));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn command_queue_is_bounded_and_drops_when_full() {
        let (tx, rx) = std::sync::mpsc::sync_channel::<u32>(COMMAND_QUEUE_BATCHES);
        for i in 0..COMMAND_QUEUE_BATCHES as u32 {
            offer("test", &tx, i);
        }
        // Full: dropped without blocking.
        offer("test", &tx, 999);
        let mut got = Vec::new();
        while let Ok(v) = rx.try_recv() {
            got.push(v);
        }
        assert_eq!(got.len(), COMMAND_QUEUE_BATCHES);
        assert!(!got.contains(&999));
        drop(rx);
        offer("test", &tx, 1);
    }

    #[test]
    fn worker_survives_panic_and_runs_later_commands() {
        let (tx, rx) = std::sync::mpsc::sync_channel::<u32>(4);
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let out = seen.clone();
        spawn_supervised("test-panic", rx, move |v| {
            if v == 1 {
                panic!("boom");
            }
            out.lock().unwrap().push(v);
        })
        .unwrap();
        tx.send(1).unwrap();
        tx.send(2).unwrap();
        tx.send(3).unwrap();
        assert!(wait_until(|| seen.lock().unwrap().len() == 2));
        assert_eq!(*seen.lock().unwrap(), vec![2, 3]);
    }

    #[test]
    fn invalidate_stamp_zero_is_not_a_wildcard() {
        let (dir, replicas) = replicas("invalidate-no-wildcard");
        write_block(&dir, 9301, 1500);
        replicas.set_invalidate_gate(true);
        let workers = CommandWorkers::spawn(replicas.clone(), DnMetrics::default()).unwrap();
        // Stamp 0 must NOT match a stored replica at stamp 1500.
        workers.enqueue_invalidate(&[invalidate(vec![(9301, 0)])]);
        replicas.set_invalidate_gate(false);
        thread::sleep(Duration::from_millis(80));
        assert!(
            exists(&dir, 9301),
            "stamp 0 must not delete a replica with generation 1500"
        );
        // Exact stamp 1500 deletes it.
        workers.enqueue_invalidate(&[invalidate(vec![(9301, 1500)])]);
        assert!(wait_until(|| !exists(&dir, 9301)));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn invalidate_overflow_never_blocks_heartbeat_thread_and_drops_nothing() {
        let (dir, replicas) = replicas("inv-overflow");
        let total = COMMAND_QUEUE_BATCHES + 16;
        for i in 0..total {
            let bid = 9400 + i as u64;
            write_block(&dir, bid, 1001);
            assert!(exists(&dir, bid));
        }
        let workers = CommandWorkers::spawn(replicas.clone(), DnMetrics::default()).unwrap();
        // Stall dn-invalidate as if the disk is hung.
        replicas.set_invalidate_gate(true);
        let started = std::time::Instant::now();
        for i in 0..total {
            let bid = 9400 + i as u64;
            workers.enqueue_invalidate(&[invalidate(vec![(bid, 1001)])]);
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_millis(500),
            "enqueue_invalidate blocked the heartbeat thread for {elapsed:?} with stalled worker"
        );
        // Unblock disk and verify every queued invalidate runs without drops.
        replicas.set_invalidate_gate(false);
        assert!(wait_until(
            || (0..total).all(|i| !exists(&dir, 9400 + i as u64))
        ));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn xmit_guard_decrements_on_panic() {
        let metrics = DnMetrics::default();
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            metrics.add_xmits_in_progress(1);
            let _guard = XmitGuard(&metrics);
            panic!("simulated transfer panic");
        }));
        assert!(res.is_err());
        assert_eq!(metrics.xmits_in_progress(), 0);
    }
}
