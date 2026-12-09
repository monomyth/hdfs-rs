use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use hdfs_client::{
    BlockLoc, Blocks, DataNode, Peer, Rpc, CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION, HA_PROTOCOL,
    HA_PROTOCOL_VERSION,
};
use hdfs_datanode::{
    client_read_block, client_write_block, NamenodeEndpoint, RpcClient, TransferNode,
};
use hdfs_proto::HdfsError;

use crate::CliError;

pub struct Wire<S> {
    rpc: RpcClient<S>,
}

impl<S: Read + Write> Rpc for Wire<S> {
    fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
        self.rpc.call(method, request)
    }
}

pub struct TcpBlocks {
    pub client_name: String,
}

impl Blocks for TcpBlocks {
    fn write(&mut self, loc: &BlockLoc, data: &[u8]) -> Result<(), HdfsError> {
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
        Duration::from_secs(20),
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

/// HA probe and client roll use different protocols, so each opens when it
/// is first called. A probe that does not answer stays on the HA socket.
pub(crate) struct NamenodeLink {
    address: String,
    user: String,
    ha: Option<Wire<TcpStream>>,
    client: Option<Wire<TcpStream>>,
}

impl NamenodeLink {
    pub(crate) fn new(address: String, user: String) -> Self {
        Self {
            address,
            user,
            ha: None,
            client: None,
        }
    }
}

impl Rpc for NamenodeLink {
    fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
        if method == "getServiceStatus" {
            if self.ha.is_none() {
                self.ha = Some(
                    dial_timeout(
                        &self.address,
                        &self.user,
                        HA_PROTOCOL,
                        HA_PROTOCOL_VERSION,
                        PROBE_TIMEOUT,
                        PROBE_TIMEOUT,
                    )
                    .map_err(|err| HdfsError::Protocol(err.to_string()))?,
                );
            }
            return self.ha.as_mut().expect("ha probe").call(method, request);
        }
        if self.client.is_none() {
            self.client = Some(
                dial(
                    &self.address,
                    &self.user,
                    CLIENT_PROTOCOL,
                    CLIENT_PROTOCOL_VERSION,
                )
                .map_err(|err| HdfsError::Protocol(err.to_string()))?,
            );
        }
        self.client
            .as_mut()
            .expect("client roll")
            .call(method, request)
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
