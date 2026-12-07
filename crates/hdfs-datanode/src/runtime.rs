//! Process loop: one actor thread per NameNode, the data port, and `/prom`.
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

use crate::data_xceiver::handle_connection;
use crate::endpoints::{namenode_endpoints, registration_from_settings};
use crate::heartbeat::BpServiceActor;
use crate::messages::{Registration, StorageStats, DATANODE_PROTOCOL};
use crate::metrics::{process_sample, DnMetrics};
use crate::rpc::{RpcClient, CLIENT_ID_LEN};
use crate::storage::BlockStorage;

pub fn serve(loaded: &LoadedConfig) -> Result<(), HdfsError> {
    let settings = &loaded.settings;
    let storage = BlockStorage::open(&settings.dfs_datanode_data_dir, &settings.dfs_checksum_type);
    storage.ensure_not_java_dir()?;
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
    let root = storage.root();
    fs::create_dir_all(root.join("blocks"))
        .map_err(|err| HdfsError::Protocol(format!("cannot create {}: {err}", root.display())))?;
    let (dn_uuid, storage_uuid) = load_or_create_ids(&root)?;
    let registration = registration_from_settings(settings, &dn_uuid, &storage_uuid)?;
    let metrics = DnMetrics::new();
    let interval = Duration::from_secs(settings.dfs_heartbeat_interval_sec.max(1));
    let reserved = reserved_bytes(&loaded.extra);
    for endpoint in endpoints {
        let reg = registration.clone();
        let metrics = metrics.clone();
        let storage = storage.clone();
        thread::Builder::new()
            .name(format!("bp-{}", endpoint.namenode_id))
            .spawn(move || actor_loop(endpoint, reg, interval, reserved, storage, metrics))
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    }
    let data_addr = settings.dfs_datanode_address.clone();
    let http_addr = settings.dfs_datanode_http_address.clone();
    let metrics_http = metrics.clone();
    let host = registration.hostname.clone();
    let xfer = registration.xfer_port;
    let uuid = registration.uuid.clone();
    thread::Builder::new()
        .name("http".into())
        .spawn(move || http_loop(&http_addr, &host, xfer, &uuid, metrics_http))
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    info!(%data_addr, "datanode listening");
    data_loop(&data_addr, storage, metrics, registration)
}

fn actor_loop(
    endpoint: crate::endpoints::NamenodeEndpoint,
    registration: Registration,
    interval: Duration,
    reserved: u64,
    storage: BlockStorage,
    metrics: DnMetrics,
) {
    let user = std::env::var("USER").unwrap_or_else(|_| "hdfs".into());
    let addr = endpoint.rpc_address.clone();
    loop {
        match connect_actor(&addr, &user) {
            Ok(rpc) => {
                let mut actor = BpServiceActor::new(endpoint.clone(), rpc, registration.clone());
                actor.share_metrics(metrics.clone());
                if let Err(err) = actor.startup() {
                    warn!(namenode = %addr, %err, "register failed");
                    thread::sleep(interval);
                    continue;
                }
                loop {
                    refresh_dataset(&storage, reserved, &metrics);
                    let stats = current_stats(&metrics);
                    if let Err(err) = actor.heartbeat(&stats, &[]) {
                        warn!(namenode = %addr, %err, "heartbeat failed");
                        break;
                    }
                    thread::sleep(interval);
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
    addr: &str,
    storage: BlockStorage,
    metrics: DnMetrics,
    identity: Registration,
) -> Result<(), HdfsError> {
    loop {
        let listener = match TcpListener::bind(addr) {
            Ok(listener) => listener,
            Err(err) => {
                warn!(%addr, %err, "data port bind failed");
                thread::sleep(Duration::from_secs(2));
                continue;
            }
        };
        for conn in listener.incoming() {
            match conn {
                Ok(stream) => {
                    let storage = storage.clone();
                    let metrics = metrics.clone();
                    let identity = identity.clone();
                    let _ = thread::Builder::new()
                        .name("xceiver".into())
                        .spawn(move || {
                            handle_connection(stream, &storage, &metrics, &identity);
                        });
                }
                Err(err) => warn!(%err, "accept failed"),
            }
        }
    }
}

fn http_loop(addr: &str, hostname: &str, xfer_port: u32, uuid: &str, metrics: DnMetrics) {
    loop {
        let listener = match TcpListener::bind(addr) {
            Ok(listener) => listener,
            Err(err) => {
                warn!(%addr, %err, "http port bind failed");
                thread::sleep(Duration::from_secs(2));
                continue;
            }
        };
        info!(%addr, "metrics listening on /prom /metrics /jmx");
        for conn in listener.incoming() {
            let Ok(mut stream) = conn else { continue };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let mut buf = [0u8; 1024];
            let n = stream.read(&mut buf).unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]);
            let path = req.split_whitespace().nth(1).unwrap_or("/");
            let sample = process_sample();
            metrics.set_process(&sample);
            let body = if path.starts_with("/jmx") {
                let qry = jmx_query(path);
                metrics.jmx(hostname, xfer_port, uuid, qry.as_deref())
            } else {
                metrics.prometheus(hostname, xfer_port)
            };
            let content = if path.starts_with("/jmx") {
                "application/json"
            } else {
                "text/plain; version=0.0.4"
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: {content}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    }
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

fn refresh_dataset(storage: &BlockStorage, reserved: u64, metrics: &DnMetrics) {
    let root = storage.root();
    let (capacity, avail) = disk_bytes(&root).unwrap_or((0, 0));
    let dfs_used = dir_bytes(&root.join("blocks"));
    let remaining = avail.saturating_sub(reserved);
    let blocks = count_blocks(&root.join("blocks"));
    metrics.set_dataset(capacity, dfs_used, remaining, blocks);
}

fn current_stats(metrics: &DnMetrics) -> StorageStats {
    let prom = metrics.prometheus("", 0);
    let mut stats = StorageStats::default();
    for line in prom.lines() {
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        let mut parts = line.rsplitn(2, ' ');
        let value = parts.next().unwrap_or("0");
        let key = parts.next().unwrap_or("");
        let n = value.parse().unwrap_or(0);
        if key.starts_with("fs_dataset_state_capacity{") {
            stats.capacity = n;
        } else if key.starts_with("fs_dataset_state_dfs_used{") {
            stats.dfs_used = n;
        } else if key.starts_with("fs_dataset_state_remaining{") {
            stats.remaining = n;
        } else if key.starts_with("fs_dataset_state_num_blocks{") {
            stats.blocks = n;
        }
    }
    stats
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

fn dir_bytes(path: &std::path::Path) -> u64 {
    let mut total = 0u64;
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    for entry in entries.flatten() {
        if entry.path().extension().and_then(|ext| ext.to_str()) == Some("chk") {
            continue;
        }
        if let Ok(meta) = entry.metadata() {
            total = total.saturating_add(meta.len());
        }
    }
    total
}

fn count_blocks(path: &std::path::Path) -> u64 {
    let Ok(entries) = fs::read_dir(path) else {
        return 0;
    };
    entries
        .flatten()
        .filter(|entry| entry.path().extension().and_then(|ext| ext.to_str()) != Some("chk"))
        .filter(|entry| entry.path().is_file())
        .count() as u64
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

fn load_or_create_ids(root: &std::path::Path) -> Result<(String, String), HdfsError> {
    let path = root.join("dnid");
    if let Ok(text) = fs::read_to_string(&path) {
        let mut lines = text.lines();
        let dn = lines.next().unwrap_or("").trim();
        let storage = lines.next().unwrap_or("").trim();
        if !dn.is_empty() && !storage.is_empty() {
            return Ok((dn.to_string(), storage.to_string()));
        }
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
