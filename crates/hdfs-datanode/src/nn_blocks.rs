//! Block ids the NameNode itself knows.
//!
//! `DatanodeProtocol` has no lookup by block id. This walks `ClientProtocol`
//! `getListing` (with locations) and `getBlockLocations`, and keeps the
//! generation and length the NameNode returns. Another DataNode's bytes are
//! read with `client_read_block`. The local sidecar CRC is not that proof.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use hdfs_proto::vendor::hadoop::hdfs::{
    hdfs_file_status_proto, GetBlockLocationsRequestProto, GetBlockLocationsResponseProto,
    GetListingRequestProto, GetListingResponseProto, HdfsFileStatusProto, LocatedBlockProto,
    LocatedBlocksProto,
};
use hdfs_proto::HdfsError;
use prost::Message;
use tracing::warn;

use crate::data_xceiver::{client_read_block, TransferNode};
use crate::replica::{NnBlock, PeerReplica};
use crate::rpc::{NamenodeRpc, RpcClient, CLIENT_ID_LEN};

/// This DataNode, so its own address is not treated as another replica.
pub struct SelfDataNode {
    pub ip: String,
    pub xfer_port: u32,
    pub uuid: String,
}

const CLIENT_PROTOCOL: &str = "org.apache.hadoop.hdfs.protocol.ClientProtocol";
const CLIENT_PROTOCOL_VERSION: u64 = 1;
const LISTING_LIMIT: u64 = 100_000;

/// NameNode generation and length for every block id the namespace lists.
/// A failed connection or a failed page returns an empty map: untagged
/// replicas then stay hidden.
pub fn namenode_block_index(addr: &str, me: &SelfDataNode) -> BTreeMap<u64, NnBlock> {
    match connect(addr).and_then(|mut rpc| index_blocks(&mut rpc, me)) {
        Ok(found) => found,
        Err(err) => {
            warn!(
                namenode = %addr,
                %err,
                "NameNode block lookup failed; untagged replicas stay hidden"
            );
            BTreeMap::new()
        }
    }
}

pub fn index_blocks(
    rpc: &mut impl NamenodeRpc,
    me: &SelfDataNode,
) -> Result<BTreeMap<u64, NnBlock>, HdfsError> {
    let mut pending_dirs = vec!["/".to_string()];
    let mut located = BTreeMap::new();
    let mut seen = 0u64;
    while let Some(dir) = pending_dirs.pop() {
        for status in list_dir(rpc, &dir)? {
            seen = seen.saturating_add(1);
            if seen > LISTING_LIMIT {
                return Err(HdfsError::Protocol(
                    "NameNode listing exceeded 100000 entries".into(),
                ));
            }
            let child = child_path(&dir, &status.path);
            match hdfs_file_status_proto::FileType::try_from(status.file_type) {
                Ok(hdfs_file_status_proto::FileType::IsDir) => pending_dirs.push(child),
                Ok(hdfs_file_status_proto::FileType::IsFile) => {
                    record_file(rpc, &child, &status, &mut located)?;
                }
                Ok(hdfs_file_status_proto::FileType::IsSymlink) | Err(_) => {}
            }
        }
    }
    let mut found = BTreeMap::new();
    for (block_id, item) in located {
        found.insert(block_id, resolve_peer(me, block_id, item));
    }
    Ok(found)
}

struct Located {
    pool: String,
    generation: u64,
    length: u64,
    peers: Vec<TransferNode>,
}

fn resolve_peer(me: &SelfDataNode, block_id: u64, item: Located) -> NnBlock {
    NnBlock {
        generation: item.generation,
        length: item.length,
        peer: peer_listed_elsewhere(
            me,
            &item.pool,
            block_id,
            item.generation,
            item.length,
            &item.peers,
        ),
    }
}

/// Read one other live replica with the data-transfer client.
///
/// An empty peer list is [`PeerReplica::None`]. A listed peer that cannot
/// be read is [`PeerReplica::Unreadable`]. The bytes are that replica's
/// block, not this DataNode's sidecar checksum.
pub fn peer_bytes(
    pool: &str,
    block_id: u64,
    generation: u64,
    length: u64,
    peers: &[TransferNode],
) -> PeerReplica {
    if peers.is_empty() {
        return PeerReplica::None;
    }
    for peer in peers {
        if let Ok(bytes) = client_read_block(
            "hdfs-rs",
            pool,
            block_id,
            generation,
            std::slice::from_ref(peer),
            0,
            length,
        ) {
            return PeerReplica::Bytes(bytes);
        }
    }
    PeerReplica::Unreadable
}

fn connect(addr: &str) -> Result<RpcClient<TcpStream>, HdfsError> {
    let socket = addr
        .to_socket_addrs()
        .map_err(|err| HdfsError::Protocol(err.to_string()))?
        .next()
        .ok_or_else(|| HdfsError::Protocol(format!("bad namenode address {addr}")))?;
    let stream = TcpStream::connect_timeout(&socket, Duration::from_secs(10))
        .map_err(|err| HdfsError::Protocol(format!("{addr}: {err}")))?;
    stream
        .set_nodelay(true)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(30)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(30)));
    let user = std::env::var("USER").unwrap_or_else(|_| "hdfs".into());
    RpcClient::handshake(
        stream,
        &user,
        client_id(),
        CLIENT_PROTOCOL,
        CLIENT_PROTOCOL_VERSION,
    )
}

fn client_id() -> [u8; CLIENT_ID_LEN] {
    let mut id = [0u8; CLIENT_ID_LEN];
    if let Ok(mut file) = File::open("/dev/urandom") {
        let _ = file.read_exact(&mut id);
    }
    id
}

fn list_dir(rpc: &mut impl NamenodeRpc, path: &str) -> Result<Vec<HdfsFileStatusProto>, HdfsError> {
    let mut start_after = Vec::new();
    let mut entries = Vec::new();
    loop {
        let request = GetListingRequestProto {
            src: path.to_string(),
            start_after: start_after.clone(),
            need_location: true,
        };
        let bytes = rpc.call("getListing", &request.encode_to_vec())?;
        let response = GetListingResponseProto::decode(bytes.as_slice())
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        let Some(page) = response.dir_list else {
            break;
        };
        if page.partial_listing.is_empty() {
            break;
        }
        let next = page
            .partial_listing
            .last()
            .map(|status| status.path.clone())
            .unwrap_or_default();
        if next == start_after {
            break;
        }
        let remaining = page.remaining_entries;
        entries.extend(page.partial_listing);
        if remaining == 0 {
            break;
        }
        start_after = next;
    }
    Ok(entries)
}

fn record_file(
    rpc: &mut impl NamenodeRpc,
    path: &str,
    status: &HdfsFileStatusProto,
    found: &mut BTreeMap<u64, Located>,
) -> Result<(), HdfsError> {
    if let Some(locations) = &status.locations {
        record_located(locations, found);
        return Ok(());
    }
    if status.length == 0 {
        return Ok(());
    }
    let request = GetBlockLocationsRequestProto {
        src: path.to_string(),
        offset: 0,
        length: status.length,
    };
    let bytes = rpc.call("getBlockLocations", &request.encode_to_vec())?;
    let response = GetBlockLocationsResponseProto::decode(bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if let Some(locations) = response.locations {
        record_located(&locations, found);
    }
    Ok(())
}

fn record_located(locations: &LocatedBlocksProto, found: &mut BTreeMap<u64, Located>) {
    for block in &locations.blocks {
        record_block(block, found);
    }
    if let Some(block) = &locations.last_block {
        record_block(block, found);
    }
}

fn record_block(block: &LocatedBlockProto, found: &mut BTreeMap<u64, Located>) {
    if block.b.block_id == 0 {
        return;
    }
    let peers = block
        .locs
        .iter()
        .map(|info| TransferNode {
            ip: info.id.ip_addr.clone(),
            host: info.id.host_name.clone(),
            uuid: info.id.datanode_uuid.clone(),
            xfer_port: info.id.xfer_port,
            info_port: info.id.info_port,
            ipc_port: info.id.ipc_port,
        })
        .collect();
    found.insert(
        block.b.block_id,
        Located {
            pool: block.b.pool_id.clone(),
            generation: block.b.generation_stamp,
            length: block.b.num_bytes.unwrap_or(0),
            peers,
        },
    );
}

fn is_self(me: &SelfDataNode, id: &hdfs_proto::vendor::hadoop::hdfs::DatanodeIdProto) -> bool {
    let me_has_address = !me.ip.is_empty();
    let id_has_address = !id.ip_addr.is_empty();
    if me_has_address && id_has_address {
        // A copied dnid repeats the live node's UUID at another address.
        // The address is what decides whether this location is us.
        return id.ip_addr == me.ip && id.xfer_port == me.xfer_port;
    }
    !me.uuid.is_empty() && id.datanode_uuid == me.uuid
}

/// Drop this process's own address, then read any location that remains.
///
/// A UUID match is not enough to drop a location whose transfer address
/// differs. An empty location list is [`PeerReplica::None`].
pub fn peer_listed_elsewhere(
    me: &SelfDataNode,
    pool: &str,
    block_id: u64,
    generation: u64,
    length: u64,
    locations: &[TransferNode],
) -> PeerReplica {
    let peers = locations
        .iter()
        .filter(|node| !is_self(me, &datanode_id(node)))
        .cloned()
        .collect::<Vec<_>>();
    peer_bytes(pool, block_id, generation, length, &peers)
}

fn datanode_id(node: &TransferNode) -> hdfs_proto::vendor::hadoop::hdfs::DatanodeIdProto {
    hdfs_proto::vendor::hadoop::hdfs::DatanodeIdProto {
        ip_addr: node.ip.clone(),
        host_name: node.host.clone(),
        datanode_uuid: node.uuid.clone(),
        xfer_port: node.xfer_port,
        info_port: node.info_port,
        ipc_port: node.ipc_port,
        info_secure_port: None,
    }
}

fn child_path(parent: &str, name: &[u8]) -> String {
    let name = String::from_utf8_lossy(name);
    if parent == "/" {
        format!("/{name}")
    } else {
        format!("{parent}/{name}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hdfs_proto::vendor::hadoop::common::TokenProto;
    use hdfs_proto::vendor::hadoop::hdfs::{
        DirectoryListingProto, ExtendedBlockProto, FsPermissionProto,
    };

    struct Script {
        calls: Vec<String>,
    }

    impl NamenodeRpc for Script {
        fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
            self.calls.push(method.to_string());
            match method {
                "getListing" => {
                    let req = GetListingRequestProto::decode(request).unwrap();
                    if req.src == "/" {
                        Ok(listing(vec![directory("chip-data"), file_with_block()]))
                    } else if req.src == "/chip-data" {
                        Ok(listing(vec![file_without_locations()]))
                    } else {
                        Ok(listing(Vec::new()))
                    }
                }
                "getBlockLocations" => {
                    let req = GetBlockLocationsRequestProto::decode(request).unwrap();
                    assert_eq!(req.src, "/chip-data/later");
                    Ok(GetBlockLocationsResponseProto {
                        locations: Some(locations(1073742510, 4, 11)),
                    }
                    .encode_to_vec())
                }
                other => Err(HdfsError::Protocol(other.into())),
            }
        }
    }

    #[test]
    fn a_listing_and_block_lookup_are_the_namenode_view() {
        let mut rpc = Script { calls: Vec::new() };
        let me = SelfDataNode {
            ip: "127.0.0.1".into(),
            xfer_port: 9866,
            uuid: "dn".into(),
        };
        let found = index_blocks(&mut rpc, &me).unwrap();
        assert_eq!(
            found.get(&1_073_742_032),
            Some(&NnBlock {
                generation: 1_796_284_080,
                length: 12,
                peer: PeerReplica::None,
            })
        );
        assert_eq!(
            found.get(&1_073_742_510),
            Some(&NnBlock {
                generation: 4,
                length: 11,
                peer: PeerReplica::None,
            })
        );
        assert!(rpc.calls.contains(&"getBlockLocations".to_string()));
    }

    #[test]
    fn a_copied_uuid_at_the_same_address_is_self_and_nowhere_else_is_local_only() {
        let me = SelfDataNode {
            ip: "192.168.1.42".into(),
            xfer_port: 9866,
            uuid: "copied-from-43".into(),
        };
        let here = TransferNode {
            ip: "192.168.1.42".into(),
            host: "dn42".into(),
            uuid: "copied-from-43".into(),
            xfer_port: 9866,
            info_port: 0,
            ipc_port: 0,
        };
        assert_eq!(
            peer_listed_elsewhere(&me, "BP", 1_073_742_032, 1, 0, &[here]),
            PeerReplica::None
        );
        assert_eq!(
            peer_listed_elsewhere(&me, "BP", 1_073_742_510, 1, 0, &[]),
            PeerReplica::None
        );
    }

    fn listing(partial_listing: Vec<HdfsFileStatusProto>) -> Vec<u8> {
        GetListingResponseProto {
            dir_list: Some(DirectoryListingProto {
                partial_listing,
                remaining_entries: 0,
            }),
        }
        .encode_to_vec()
    }

    fn directory(name: &str) -> HdfsFileStatusProto {
        status(name, hdfs_file_status_proto::FileType::IsDir, 0, None)
    }

    fn file_with_block() -> HdfsFileStatusProto {
        status(
            "metrics",
            hdfs_file_status_proto::FileType::IsFile,
            12,
            Some(locations(1_073_742_032, 1_796_284_080, 12)),
        )
    }

    fn file_without_locations() -> HdfsFileStatusProto {
        status("later", hdfs_file_status_proto::FileType::IsFile, 11, None)
    }

    fn status(
        name: &str,
        kind: hdfs_file_status_proto::FileType,
        length: u64,
        locations: Option<LocatedBlocksProto>,
    ) -> HdfsFileStatusProto {
        HdfsFileStatusProto {
            file_type: kind as i32,
            path: name.as_bytes().to_vec(),
            length,
            permission: FsPermissionProto { perm: 0o644 },
            owner: "hdfs".into(),
            group: "supergroup".into(),
            modification_time: 0,
            access_time: 0,
            symlink: None,
            block_replication: Some(2),
            blocksize: Some(134_217_728),
            locations,
            file_id: Some(1),
            children_num: None,
            file_encryption_info: None,
            storage_policy: None,
            ec_policy: None,
            flags: None,
            namespace: None,
        }
    }

    fn locations(block_id: u64, generation: u64, length: u64) -> LocatedBlocksProto {
        LocatedBlocksProto {
            file_length: length,
            blocks: vec![LocatedBlockProto {
                b: ExtendedBlockProto {
                    pool_id: "BP-149889848-192.168.1.41-1795321045047".into(),
                    block_id,
                    generation_stamp: generation,
                    num_bytes: Some(length),
                },
                offset: 0,
                locs: Vec::new(),
                corrupt: false,
                block_token: TokenProto {
                    identifier: Vec::new(),
                    password: Vec::new(),
                    kind: String::new(),
                    service: String::new(),
                },
                is_cached: Vec::new(),
                storage_types: Vec::new(),
                storage_i_ds: Vec::new(),
                block_indices: None,
                block_tokens: Vec::new(),
            }],
            under_construction: false,
            last_block: None,
            is_last_block_complete: true,
            file_encryption_info: None,
            ec_policy: None,
        }
    }
}
