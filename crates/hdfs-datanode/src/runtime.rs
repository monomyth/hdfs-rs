//! Process loop: one actor thread per NameNode, the data port, the IPC port, and `/prom`.
//!
//! With no NameNode addresses the process returns. That is the default config
//! used by tests. A real `hdfs-site.xml` has the HA pair and this loop stays up.

use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::thread;
use std::time::Duration;

use hdfs_config::LoadedConfig;
use hdfs_proto::HdfsError;
use tracing::{info, warn};

use crate::commands::CommandEffect;
use crate::data_xceiver::handle_connection;
use crate::endpoints::{namenode_endpoints, registration_from_settings};
use crate::heartbeat::BpServiceActor;
use crate::ipc::ipc_loop;
use crate::messages::{BlockChange, BlockEvent, HaRole, Registration, DATANODE_PROTOCOL};
use crate::metrics::{process_sample, DnMetrics};
use crate::replica::ReplicaSet;
use crate::rpc::{NamenodeRpc, RpcClient, CLIENT_ID_LEN};
use crate::storage::BlockStorage;

pub fn serve(loaded: &LoadedConfig) -> Result<(), HdfsError> {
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
            "adopted Java DataNode storage; HDFS_RS_NEW_DATANODE is not used"
        );
    }
    let (dn_uuid, storage_uuid) = load_or_create_ids(&storage)?;
    let registration = registration_from_settings(settings, &dn_uuid, &storage_uuid)?;
    let metrics = DnMetrics::new();
    let replicas = ReplicaSet::new(storage.clone());
    let interval = Duration::from_secs(settings.dfs_heartbeat_interval_sec.max(1));
    let report_every = block_report_interval(&loaded.extra);
    let reserved = reserved_bytes(&loaded.extra);
    let block_size = settings.dfs_blocksize;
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
    for endpoint in endpoints {
        let reg = registration.clone();
        let metrics = metrics.clone();
        let replicas = replicas.clone();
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
                    metrics,
                )
            })
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    }
    let data_addr = settings.dfs_datanode_address.clone();
    let http_addr = settings.dfs_datanode_http_address.clone();
    let ipc_addr = settings.dfs_datanode_ipc_address.clone();
    let metrics_http = metrics.clone();
    let host = registration.hostname.clone();
    let xfer = registration.xfer_port;
    let uuid = registration.uuid.clone();
    thread::Builder::new()
        .name("http".into())
        .spawn(move || http_loop(http_listener, &host, xfer, &uuid, metrics_http))
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let ipc_replicas = replicas.clone();
    let ipc_identity = registration.clone();
    thread::Builder::new()
        .name("ipc".into())
        .spawn(move || ipc_loop(ipc_listener, ipc_replicas, ipc_identity))
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    info!(%data_addr, %http_addr, %ipc_addr, "datanode listening");
    data_loop(data_listener, replicas, metrics, registration, block_size)
}

fn actor_loop(
    endpoint: crate::endpoints::NamenodeEndpoint,
    registration: Registration,
    interval: Duration,
    report_every: Duration,
    reserved: u64,
    replicas: ReplicaSet,
    metrics: DnMetrics,
) {
    let user = std::env::var("USER").unwrap_or_else(|_| "hdfs".into());
    let addr = endpoint.rpc_address.clone();
    loop {
        match connect_actor(&addr, &user) {
            Ok(rpc) => {
                let wake = replicas.register_actor(&addr);
                let mut actor = BpServiceActor::new(endpoint.clone(), rpc, registration.clone());
                actor.share_metrics(metrics.clone());
                actor.guard_copied_uuid();
                if let Some(identity) = replicas.storage().java_identity() {
                    actor.expect_java_volume(&identity);
                }
                let mut last_report = std::time::Instant::now();
                match actor.startup_reporting(Some(&replicas)) {
                    Ok(beat) => {
                        for effect in &beat.effects {
                            if let CommandEffect::Invalidate { block_ids } = effect {
                                for id in block_ids {
                                    replicas.log_fresh_invalidate(*id);
                                }
                            }
                        }
                    }
                    Err(err) => {
                        warn!(namenode = %addr, %err, "register failed");
                        thread::sleep(interval);
                        continue;
                    }
                }
                loop {
                    let events = replicas.take(&addr);
                    if !events.is_empty() {
                        if let Err(err) = actor.send_incremental(&events) {
                            replicas.requeue(&addr, events);
                            warn!(namenode = %addr, %err, "incremental block report failed");
                            break;
                        }
                    }
                    if last_report.elapsed() >= report_every {
                        match actor.send_full_report(&replicas) {
                            Ok(beat) => {
                                last_report = std::time::Instant::now();
                                if beat.role == HaRole::Active {
                                    apply_invalidate(&replicas, &beat.effects);
                                    replicas.flush_deferred_invalidates();
                                }
                            }
                            Err(err) => {
                                warn!(namenode = %addr, %err, "full block report failed");
                                break;
                            }
                        }
                    }
                    refresh_dataset(&replicas, reserved, &metrics);
                    let mut stats = metrics.storage_view();
                    stats.xceiver_count = metrics.xceiver_count();
                    stats.block_pool_used = stats.dfs_used;
                    match actor.heartbeat(&stats, &[]) {
                        Ok(beat) => {
                            if replicas.needs_adoption() && replicas.try_begin_adoption() {
                                let (adoption, me) = actor.adoption_context();
                                let worker = replicas.clone();
                                let namenode = addr.clone();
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
                            if beat.report_after_active {
                                match actor.send_full_report(&replicas) {
                                    Ok(report) => {
                                        last_report = std::time::Instant::now();
                                        if report.role == HaRole::Active {
                                            apply_invalidate(&replicas, &report.effects);
                                            replicas.flush_deferred_invalidates();
                                        }
                                    }
                                    Err(err) => {
                                        warn!(namenode = %addr, %err, "full block report failed");
                                        break;
                                    }
                                }
                            }
                            if beat.role == HaRole::Active {
                                apply_invalidate(&replicas, &beat.effects);
                                replicas.flush_deferred_invalidates();
                                apply_transfer(&replicas, &beat.effects);
                                apply_recovery(&mut actor, &replicas, &beat.effects);
                            }
                        }
                        Err(err) => {
                            warn!(namenode = %addr, %err, "heartbeat failed");
                            break;
                        }
                    }
                    match wake.recv_timeout(interval) {
                        Ok(()) | Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                }
            }
            Err(err) => {
                warn!(namenode = %addr, %err, "namenode connect failed");
                thread::sleep(interval);
            }
        }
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
                            handle_connection(stream, &replicas, &metrics, &identity, block_size);
                        });
                }
                Err(err) => warn!(%err, "accept failed"),
            }
        }
    }
}

fn http_loop(
    listener: TcpListener,
    hostname: &str,
    xfer_port: u32,
    uuid: &str,
    metrics: DnMetrics,
) {
    info!("metrics listening on /prom /metrics /jmx");
    for conn in listener.incoming() {
        let Ok(mut stream) = conn else { continue };
        let _ = stream.set_read_timeout(Some(Duration::from_secs(1)));
        let mut buf = [0u8; 2048];
        let n = stream.read(&mut buf).unwrap_or(0);
        let req = String::from_utf8_lossy(&buf[..n]);
        let mut parts = req.split_whitespace();
        let method = parts.next().unwrap_or("");
        let path = parts.next().unwrap_or("/");
        let route = path.split('?').next().unwrap_or("/");
        if method != "GET" {
            let _ = write_http(&mut stream, 405, "text/plain", "method not allowed\n");
            continue;
        }
        let sample = process_sample();
        metrics.set_process(&sample);
        match route {
            "/jmx" => {
                let qry = jmx_query(path);
                let body = metrics.jmx(hostname, xfer_port, uuid, qry.as_deref());
                let _ = write_http(&mut stream, 200, "application/json", &body);
            }
            "/prom" | "/metrics" => {
                let body = metrics.prometheus(hostname, xfer_port);
                let _ = write_http(&mut stream, 200, "text/plain; version=0.0.4", &body);
            }
            _ => {
                let _ = write_http(&mut stream, 404, "text/plain", "not found\n");
            }
        }
    }
}

fn write_http(
    stream: &mut TcpStream,
    status: u16,
    content: &str,
    body: &str,
) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        404 => "Not Found",
        405 => "Method Not Allowed",
        _ => "Error",
    };
    let resp = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(resp.as_bytes())
}

fn jmx_query(path: &str) -> Option<String> {
    let query = path.split_once('?')?.1;
    for part in query.split('&') {
        let mut piece = part;
        if let Some(rest) = piece.strip_prefix("qry=") {
            piece = rest;
        } else {
            continue;
        }
        return Some(
            piece
                .replace("%2A", "*")
                .replace("%2a", "*")
                .replace("%3A", ":")
                .replace("%3a", ":")
                .replace("%2C", ",")
                .replace("%2c", ","),
        );
    }
    None
}

fn apply_recovery<C: NamenodeRpc>(
    actor: &mut BpServiceActor<C>,
    replicas: &ReplicaSet,
    effects: &[CommandEffect],
) {
    for effect in effects {
        let CommandEffect::Recover { blocks } = effect else {
            continue;
        };
        for block in blocks {
            let Some(current) = replicas.storage().locate(block.block_id) else {
                warn!(
                    block_id = block.block_id,
                    "lease recovery: replica is not on this datanode"
                );
                continue;
            };
            if block.new_generation < current.generation {
                warn!(
                    block_id = block.block_id,
                    have = current.generation,
                    want = block.new_generation,
                    "lease recovery stamp is older than the replica"
                );
                continue;
            }
            match replicas.storage().recover_open_replica(
                block.block_id,
                block.new_generation,
                current.length,
            ) {
                Ok(updated) => {
                    let pool = if block.pool_id.is_empty() {
                        updated.block_pool_id.clone()
                    } else {
                        block.pool_id.clone()
                    };
                    replicas.publish(BlockEvent {
                        block_id: block.block_id,
                        generation: updated.generation,
                        num_bytes: updated.length,
                        change: BlockChange::Received,
                        block_pool_id: updated.block_pool_id.clone(),
                    });
                    if let Err(err) = actor.commit_block_synchronization(
                        &pool,
                        block.block_id,
                        block.generation,
                        updated.generation,
                        updated.length,
                    ) {
                        warn!(
                            block_id = block.block_id,
                            %err,
                            "commitBlockSynchronization failed"
                        );
                    } else {
                        info!(
                            block_id = block.block_id,
                            length = updated.length,
                            generation = updated.generation,
                            "lease recovery committed"
                        );
                    }
                    let addr = actor.endpoint().rpc_address.clone();
                    let events = replicas.take(&addr);
                    if let Err(err) = actor.send_incremental(&events) {
                        replicas.requeue(&addr, events);
                        warn!(%err, "lease recovery incremental report failed");
                    }
                }
                Err(err) => {
                    warn!(
                        block_id = block.block_id,
                        %err,
                        "lease recovery left the replica unchanged"
                    );
                }
            }
        }
    }
}

fn apply_transfer(replicas: &ReplicaSet, effects: &[CommandEffect]) {
    for effect in effects {
        let CommandEffect::Transfer { jobs } = effect else {
            continue;
        };
        for job in jobs {
            if let Err(err) = transfer_one(replicas, job) {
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
    let bytes = fs::read(&data_path).map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let side = fs::read_to_string(&side_path).unwrap_or_default();
    let generation = side
        .lines()
        .find_map(|line| line.strip_prefix("gen="))
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(job.generation);
    let pool = side
        .lines()
        .find_map(|line| line.strip_prefix("pool="))
        .filter(|value| !value.is_empty())
        .unwrap_or(job.pool_id.as_str());
    let bpc = side
        .lines()
        .find_map(|line| line.strip_prefix("bpc="))
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(512);
    for target in &job.targets {
        crate::data_xceiver::client_write_block(
            "DN_TRANSFER",
            pool,
            job.block_id,
            generation,
            bpc,
            std::slice::from_ref(target),
            &bytes,
        )?;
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
        if let CommandEffect::Invalidate { block_ids } = effect {
            for id in block_ids {
                replicas.invalidate(*id);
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
    let dfs_used = replicas.allocated_bytes();
    let remaining = avail.saturating_sub(reserved);
    let blocks = replicas.heartbeat_block_count();
    metrics.set_dataset(capacity, dfs_used, remaining, blocks);
}

fn disk_bytes(path: &std::path::Path) -> Option<(u64, u64)> {
    let output = std::process::Command::new("df")
        .args(["-B1", "--output=size,avail"])
        .arg(path)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let line = text.lines().nth(1)?;
    let mut nums = line.split_whitespace();
    let size = nums.next()?.parse().ok()?;
    let avail = nums.next()?.parse().ok()?;
    Some((size, avail))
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
}
