use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

use hdfs_client::{
    read_prefer_short_circuit, BlockLoc, Blocks, DataNode, ObserverConfig, ObserverReadProxy, Peer,
    Rpc, ShortCircuitClientConfig, AUTO_MSYNC_PERIOD_DEFAULT_MS, CLIENT_PROTOCOL,
    CLIENT_PROTOCOL_VERSION, OBSERVER_PROBE_RETRY_PERIOD_DEFAULT_MS,
};
use hdfs_datanode::{
    client_append_block, client_block_checksum, client_read_block, client_write_block,
    ClientStateId, NamenodeEndpoint, RpcClient, TransferNode,
};
use hdfs_proto::HdfsError;

use crate::CliError;

pub struct Wire<S> {
    rpc: RpcClient<S>,
}

impl<S: Read + Write> Wire<S> {
    pub fn set_state_id(&mut self, state_id: Option<Arc<ClientStateId>>) {
        self.rpc.set_state_id(state_id);
    }
}

impl<S: Read + Write> Rpc for Wire<S> {
    fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
        self.rpc.call(method, request)
    }
}

pub enum ClientRpc {
    Direct(Wire<TcpStream>),
    Observer(ObserverReadProxy<Wire<TcpStream>>),
}

impl Rpc for ClientRpc {
    fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
        match self {
            Self::Direct(wire) => wire.call(method, request),
            Self::Observer(proxy) => proxy.call(method, request),
        }
    }
}

fn parse_ms_duration(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if let Ok(n) = s.parse::<i64>() {
        return Some(n);
    }
    if let Some(v) = s.strip_suffix("ms") {
        return v.trim().parse::<i64>().ok();
    }
    if let Some(v) = s.strip_suffix('s') {
        return v.trim().parse::<i64>().ok().map(|n| n.saturating_mul(1000));
    }
    if let Some(v) = s.strip_suffix('m') {
        return v
            .trim()
            .parse::<i64>()
            .ok()
            .map(|n| n.saturating_mul(60_000));
    }
    None
}

/// Detect Hadoop 3.5.0 `ObserverReadProxyProvider` config for `nameservice`.
#[must_use]
pub fn observer_config_from_extra(
    extra: &BTreeMap<String, String>,
    nameservice: &str,
) -> Option<ObserverConfig> {
    let provider_key = if nameservice.is_empty() {
        "dfs.client.failover.proxy.provider".to_string()
    } else {
        format!("dfs.client.failover.proxy.provider.{nameservice}")
    };
    let provider = extra.get(&provider_key)?;
    if !provider.trim().ends_with("ObserverReadProxyProvider") {
        return None;
    }
    let msync_ns_key = format!("dfs.client.failover.observer.auto-msync-period.{nameservice}");
    let auto_msync_period_ms = extra
        .get(&msync_ns_key)
        .or_else(|| extra.get("dfs.client.failover.observer.auto-msync-period"))
        .and_then(|v| parse_ms_duration(v))
        .unwrap_or(AUTO_MSYNC_PERIOD_DEFAULT_MS);
    let probe_retry_period_ms = extra
        .get("dfs.client.failover.observer.probe.retry.period")
        .and_then(|v| parse_ms_duration(v))
        .and_then(|v| u64::try_from(v).ok())
        .unwrap_or(OBSERVER_PROBE_RETRY_PERIOD_DEFAULT_MS);
    Some(ObserverConfig {
        auto_msync_period_ms,
        probe_retry_period_ms,
    })
}

pub fn connect_client_peers(
    endpoints: &[NamenodeEndpoint],
    user: &str,
    nameservice: &str,
    observer: Option<&ObserverConfig>,
) -> Result<Vec<Peer<ClientRpc>>, CliError> {
    let mut peers = connect_peers(endpoints, user, CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION)?;
    if let Some(cfg) = observer {
        let state_id = Arc::new(ClientStateId::new());
        for peer in &mut peers {
            peer.rpc.set_state_id(Some(Arc::clone(&state_id)));
        }
        let proxy = ObserverReadProxy::new(peers, nameservice.to_string(), cfg.clone());
        Ok(vec![Peer {
            id: nameservice.to_string(),
            nameservice: nameservice.to_string(),
            rpc: ClientRpc::Observer(proxy),
        }])
    } else {
        Ok(peers
            .into_iter()
            .map(|p| Peer {
                id: p.id,
                nameservice: p.nameservice,
                rpc: ClientRpc::Direct(p.rpc),
            })
            .collect())
    }
}

pub struct TcpBlocks {
    pub checksum_mode: hdfs_proto::file_checksum::ChecksumCombineMode,
    pub client_name: String,
    pub short_circuit: ShortCircuitClientConfig,
}

impl Blocks for TcpBlocks {
    fn checksum_combine_mode(&self) -> hdfs_proto::file_checksum::ChecksumCombineMode {
        self.checksum_mode
    }

    fn write(&mut self, loc: &BlockLoc, data: &[u8]) -> Result<(), HdfsError> {
        hdfs_datanode::set_transfer_token(loc.token.clone());
        client_write_block(
            &self.client_name,
            &loc.pool_id,
            loc.block_id,
            loc.generation,
            loc.bytes_per_checksum,
            &transfer_nodes(&loc.locations),
            data,
        )
    }

    fn read(&mut self, loc: &BlockLoc, offset: u64, length: u64) -> Result<Vec<u8>, HdfsError> {
        hdfs_datanode::set_transfer_token(loc.token.clone());
        if self.short_circuit.enabled {
            return read_prefer_short_circuit(&self.short_circuit, loc, offset, length);
        }
        hdfs_datanode::set_transfer_token(loc.token.clone());
        client_read_block(
            &self.client_name,
            &loc.pool_id,
            loc.block_id,
            loc.generation,
            &transfer_nodes(&loc.locations),
            offset,
            length,
        )
    }

    fn visible_length(&mut self, loc: &BlockLoc) -> Result<u64, HdfsError> {
        let block = hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
            pool_id: loc.pool_id.clone(),
            block_id: loc.block_id,
            generation_stamp: loc.generation,
            num_bytes: Some(loc.length),
        };
        hdfs_datanode::client_replica_visible_length(
            &block,
            &transfer_nodes(&loc.locations),
            loc.token.as_ref(),
        )
    }

    fn read_under_construction(
        &mut self,
        loc: &BlockLoc,
        offset: u64,
        length: u64,
    ) -> Result<Vec<u8>, HdfsError> {
        // Hadoop disables short-circuit reads for files under construction.
        hdfs_datanode::set_transfer_token(loc.token.clone());
        client_read_block(
            &self.client_name,
            &loc.pool_id,
            loc.block_id,
            loc.generation,
            &transfer_nodes(&loc.locations),
            offset,
            length,
        )
    }

    fn append(&mut self, loc: &BlockLoc, existing: u64, data: &[u8]) -> Result<(), HdfsError> {
        hdfs_datanode::set_transfer_token(loc.token.clone());
        client_append_block(
            &self.client_name,
            &loc.pool_id,
            loc.block_id,
            loc.generation,
            loc.bytes_per_checksum,
            &transfer_nodes(&loc.locations),
            existing,
            data,
        )
    }

    fn file_block_checksum(
        &mut self,
        located: &hdfs_proto::vendor::hadoop::hdfs::LocatedBlockProto,
        requested: u64,
        ec: Option<&hdfs_proto::vendor::hadoop::hdfs::ErasureCodingPolicyProto>,
        mode: hdfs_proto::file_checksum::ChecksumCombineMode,
    ) -> Result<hdfs_client::BlockChecksum, HdfsError> {
        let c = hdfs_datanode::client_file_block_checksum(located, requested, ec, mode)?;
        Ok(hdfs_client::BlockChecksum {
            bytes_per_crc: c.bytes_per_crc,
            crc_per_block: c.crc_per_block,
            digest: c.digest,
            crc_type: c.crc_type,
        })
    }

    fn checksum(&mut self, loc: &BlockLoc) -> Result<hdfs_client::BlockChecksum, HdfsError> {
        hdfs_datanode::set_transfer_token(loc.token.clone());
        let (bytes_per_crc, crc_per_block, digest, crc_type) = client_block_checksum(
            &self.client_name,
            &loc.pool_id,
            loc.block_id,
            loc.generation,
            loc.length,
            &transfer_nodes(&loc.locations),
        )?;
        let crc_type = match crc_type {
            1 => "CRC32",
            2 => "CRC32C",
            _ => "NULL",
        };
        Ok(hdfs_client::BlockChecksum {
            bytes_per_crc,
            crc_per_block,
            digest,
            crc_type: crc_type.into(),
        })
    }
}

pub fn connect_peers(
    endpoints: &[NamenodeEndpoint],
    user: &str,
    protocol: &str,
    version: u64,
) -> Result<Vec<Peer<Wire<TcpStream>>>, CliError> {
    let mut attempts = Vec::with_capacity(endpoints.len());
    for endpoint in endpoints {
        let id = if endpoint.namenode_id.is_empty() {
            endpoint.rpc_address.clone()
        } else {
            endpoint.namenode_id.clone()
        };
        match dial(&endpoint.rpc_address, user, protocol, version) {
            Ok(rpc) => attempts.push(Ok(Peer {
                id,
                nameservice: endpoint.nameservice.clone(),
                rpc,
            })),
            Err(err) => {
                eprintln!("hdfs: {}: {err}", endpoint.rpc_address);
                attempts.push(Err(err));
            }
        }
    }
    collect_peers(attempts)
}

fn collect_peers<T>(
    attempts: impl IntoIterator<Item = Result<T, CliError>>,
) -> Result<Vec<T>, CliError> {
    let mut peers = Vec::new();
    let mut last = None;
    for attempt in attempts {
        match attempt {
            Ok(peer) => peers.push(peer),
            Err(err) => last = Some(err),
        }
    }
    if peers.is_empty() {
        Err(last.unwrap_or_else(|| CliError::Usage("no namenode address".into())))
    } else {
        Ok(peers)
    }
}

/// How long an HA-state probe may wait on one NameNode.
pub(crate) const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// Hadoop 3.5.0 ipc.client.rpc-timeout.ms default is 120000 (core-default.xml).
/// A client waits that long for a response from a NameNode that is slow but
/// alive, for example while an edit-log sync waits on a journal. The old 20 s
/// limit gave up with unanswered (Resource temporarily unavailable) after the
/// NameNode had already applied the write. The client does not resend the
/// call, so a non-idempotent write is not applied twice.
pub(crate) const CLIENT_RPC_TIMEOUT: Duration = Duration::from_secs(120);

pub(crate) fn dial(
    address: &str,
    user: &str,
    protocol: &str,
    version: u64,
) -> Result<Wire<TcpStream>, CliError> {
    dial_timeout(
        address,
        user,
        protocol,
        version,
        Duration::from_secs(10),
        CLIENT_RPC_TIMEOUT,
    )
}

pub(crate) fn dial_timeout(
    address: &str,
    user: &str,
    protocol: &str,
    version: u64,
    connect_timeout: Duration,
    io_timeout: Duration,
) -> Result<Wire<TcpStream>, CliError> {
    let socket = address
        .to_socket_addrs()
        .map_err(|err| CliError::Io(format!("{address}: {err}")))?
        .next()
        .ok_or_else(|| CliError::Io(format!("{address} did not resolve")))?;
    let stream = TcpStream::connect_timeout(&socket, connect_timeout)
        .map_err(|err| CliError::Io(format!("{address}: {err}")))?;
    stream
        .set_nodelay(true)
        .map_err(|err| CliError::Io(err.to_string()))?;
    stream
        .set_read_timeout(Some(io_timeout))
        .map_err(|err| CliError::Io(err.to_string()))?;
    stream
        .set_write_timeout(Some(io_timeout))
        .map_err(|err| CliError::Io(err.to_string()))?;
    let rpc = RpcClient::handshake(stream, user, client_id(), protocol, version)?;
    Ok(Wire { rpc })
}

/// One ClientProtocol connection. `getHAServiceState` and `rollEdits` share it,
/// so the roll is not resolved to a different address than the probe.
pub(crate) struct NamenodeLink {
    address: String,
    user: String,
    rpc: Option<RpcClient<ProbeStream>>,
}

impl NamenodeLink {
    pub(crate) fn new(address: String, user: String) -> Self {
        Self {
            address,
            user,
            rpc: None,
        }
    }
}

impl Rpc for NamenodeLink {
    fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
        if self.rpc.is_none() {
            self.rpc = Some(connect_probe(&self.address, &self.user)?);
        }
        let rpc = self.rpc.as_mut().expect("probe connection");
        let result = rpc.call(method, request);
        if method == "getHAServiceState" {
            rpc.get_mut().relax_after_probe();
        }
        result
    }
}

fn connect_probe(address: &str, user: &str) -> Result<RpcClient<ProbeStream>, HdfsError> {
    let deadline = Instant::now() + PROBE_TIMEOUT;
    let socket = resolve_until(address, deadline)?;
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(HdfsError::Unanswered("probe deadline".into()));
    }
    let stream =
        TcpStream::connect_timeout(&socket, remaining).map_err(|err| HdfsError::from_io(&err))?;
    stream
        .set_nodelay(true)
        .map_err(|err| HdfsError::from_io(&err))?;
    let bounded = ProbeStream {
        stream,
        deadline: Some(deadline),
    };
    RpcClient::handshake(
        bounded,
        user,
        client_id(),
        CLIENT_PROTOCOL,
        CLIENT_PROTOCOL_VERSION,
    )
}

fn resolve_until(address: &str, deadline: Instant) -> Result<std::net::SocketAddr, HdfsError> {
    let owned = address.to_string();
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let resolved = owned.to_socket_addrs().map(|mut addrs| addrs.next());
        let _ = tx.send(resolved);
    });
    let wait = deadline.saturating_duration_since(Instant::now());
    if wait.is_zero() {
        return Err(HdfsError::Unanswered("probe deadline".into()));
    }
    match rx.recv_timeout(wait) {
        Ok(Ok(Some(addr))) => Ok(addr),
        Ok(Ok(None)) => Err(HdfsError::Protocol(format!("{address} did not resolve"))),
        Ok(Err(err)) => Err(HdfsError::from_io(&err)),
        Err(mpsc::RecvTimeoutError::Timeout) => Err(HdfsError::Unanswered("probe deadline".into())),
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            Err(HdfsError::Protocol("name resolution stopped".into()))
        }
    }
}

struct ProbeStream {
    stream: TcpStream,
    deadline: Option<Instant>,
}

impl ProbeStream {
    fn relax_after_probe(&mut self) {
        self.deadline = None;
    }

    fn timeout(&self) -> std::io::Result<Duration> {
        let Some(deadline) = self.deadline else {
            return Ok(Duration::from_secs(20));
        };
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "probe deadline",
            ))
        } else {
            Ok(remaining)
        }
    }
}

impl Read for ProbeStream {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.stream.set_read_timeout(Some(self.timeout()?))?;
        self.stream.read(buf)
    }
}

impl Write for ProbeStream {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.stream.set_write_timeout(Some(self.timeout()?))?;
        self.stream.write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.stream.flush()
    }
}

fn client_id() -> [u8; hdfs_datanode::CLIENT_ID_LEN] {
    let mut id = [0u8; hdfs_datanode::CLIENT_ID_LEN];
    id[..4].copy_from_slice(&std::process::id().to_le_bytes());
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or(0);
    id[4..].copy_from_slice(&nanos.to_le_bytes()[..12]);
    id
}

fn transfer_nodes(nodes: &[DataNode]) -> Vec<TransferNode> {
    nodes
        .iter()
        .map(|node| TransferNode {
            ip: node.ip.clone(),
            host: node.host.clone(),
            uuid: node.uuid.clone(),
            xfer_port: node.xfer_port,
            info_port: node.info_port,
            ipc_port: node.ipc_port,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_rpc_timeout_matches_hadoop_default() {
        // core-default.xml ipc.client.rpc-timeout.ms = 120000.
        assert_eq!(CLIENT_RPC_TIMEOUT, Duration::from_secs(120));
    }

    #[test]
    fn would_block_is_an_unanswered_probe() {
        let err = std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            "Resource temporarily unavailable (os error 11)",
        );
        assert!(matches!(HdfsError::from_io(&err), HdfsError::Unanswered(_)));
        let timed = std::io::Error::new(std::io::ErrorKind::TimedOut, "timed out");
        assert!(matches!(
            HdfsError::from_io(&timed),
            HdfsError::Unanswered(_)
        ));
    }

    #[test]
    fn probe_resolution_stays_inside_the_deadline() {
        let started = Instant::now();
        let err = resolve_until("127.0.0.1:1", Instant::now()).unwrap_err();
        assert!(matches!(err, HdfsError::Unanswered(_)), "{err}");
        assert!(started.elapsed() < Duration::from_millis(500));
    }

    #[test]
    fn probe_read_stops_when_bytes_trickle_past_the_deadline() {
        use std::net::TcpListener;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            for _ in 0..64 {
                thread::sleep(Duration::from_millis(80));
                if stream.write_all(&[1]).is_err() {
                    break;
                }
            }
        });
        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let mut probe = ProbeStream {
            stream,
            deadline: Some(Instant::now() + Duration::from_millis(200)),
        };
        let started = Instant::now();
        let mut buf = [0u8; 64];
        let err = Read::read_exact(&mut probe, &mut buf).unwrap_err();
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "trickle held the probe for {:?}",
            started.elapsed()
        );
        assert!(matches!(HdfsError::from_io(&err), HdfsError::Unanswered(_)));
    }

    #[test]
    fn one_reachable_namenode_is_enough() {
        let peers = collect_peers([Err(CliError::Io("down".into())), Ok(7)]).unwrap();
        assert_eq!(peers, vec![7]);
        assert!(collect_peers::<i32>([
            Err(CliError::Io("down".into())),
            Err(CliError::Io("also down".into())),
        ])
        .is_err());
    }
}
