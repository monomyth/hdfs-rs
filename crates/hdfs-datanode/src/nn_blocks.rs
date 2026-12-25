//! Block ids the NameNode itself knows.
//!
//! `DatanodeProtocol` has no lookup by block id. This walks `ClientProtocol`
//! `getListing` (with locations) only for the untagged block ids the DataNode
//! already has. It does not read replica bytes and does not keep the rest of
//! the namespace. A peer compare, when one is needed, happens later, one
//! block at a time.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{Read, Seek};
use std::net::{TcpStream, ToSocketAddrs};
use std::os::unix::fs::MetadataExt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// NameNode listing walks. Startup, which is before register, must stay at zero.
pub static LISTING_WALKS: AtomicUsize = AtomicUsize::new(0);

use hdfs_proto::vendor::hadoop::hdfs::{
    hdfs_file_status_proto, DatanodeReportTypeProto, GetBlockLocationsRequestProto,
    GetBlockLocationsResponseProto, GetDatanodeReportRequestProto, GetDatanodeReportResponseProto,
    GetListingRequestProto, GetListingResponseProto, HdfsFileStatusProto, LocatedBlockProto,
    LocatedBlocksProto,
};
use hdfs_proto::HdfsError;
use prost::Message;
use tracing::warn;

use crate::data_xceiver::{remote_matches_reader, TransferNode};
use crate::replica::{open_read_nofollow, NativeAdoption, NnBlock, PeerReplica, ReplicaSet};
use crate::rpc::{NamenodeRpc, RpcClient, CLIENT_ID_LEN};

/// One DataNode from `getDatanodeReport`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveNode {
    pub uuid: String,
    pub ip: String,
    pub xfer_port: u32,
}

/// This DataNode, so its own address is not treated as another replica.
pub struct SelfDataNode {
    pub ip: String,
    pub xfer_port: u32,
    pub uuid: String,
}

const CLIENT_PROTOCOL: &str = "org.apache.hadoop.hdfs.protocol.ClientProtocol";
const CLIENT_PROTOCOL_VERSION: u64 = 1;
const LISTING_LIMIT: u64 = 100_000;

/// Stop the adoption pass below this much available memory. The DataNode stays up.
pub const ADOPTION_STOP_BELOW: u64 = 100 * 1024 * 1024;

/// NameNode metadata for one wanted block. Peer addresses only; no block bytes.
#[derive(Clone, Debug)]
pub struct BlockSight {
    pub pool: String,
    pub generation: u64,
    pub length: u64,
    pub peers: Vec<TransferNode>,
}

/// Lookup only `wanted` block ids. Does not read replica bytes.
pub fn lookup_candidates(
    addr: &str,
    me: &SelfDataNode,
    wanted: &BTreeSet<u64>,
) -> BTreeMap<u64, BlockSight> {
    if wanted.is_empty() {
        return BTreeMap::new();
    }
    LISTING_WALKS.fetch_add(1, Ordering::Relaxed);
    match connect(addr).and_then(|mut rpc| index_blocks(&mut rpc, me, wanted)) {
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
    wanted: &BTreeSet<u64>,
) -> Result<BTreeMap<u64, BlockSight>, HdfsError> {
    if wanted.is_empty() {
        return Ok(BTreeMap::new());
    }
    let mut pending_dirs = vec!["/".to_string()];
    let mut found = BTreeMap::new();
    let mut seen = 0u64;
    while let Some(dir) = pending_dirs.pop() {
        if found.len() == wanted.len() {
            break;
        }
        let mut start_after = Vec::new();
        loop {
            if found.len() == wanted.len() {
                break;
            }
            let page = listing_page(rpc, &dir, &start_after)?;
            let Some(page) = page else {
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
            for status in page.partial_listing {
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
                        record_file(rpc, &child, &status, me, wanted, &mut found)?;
                    }
                    Ok(hdfs_file_status_proto::FileType::IsSymlink) | Err(_) => {}
                }
                if found.len() == wanted.len() {
                    break;
                }
            }
            if remaining == 0 {
                break;
            }
            start_after = next;
        }
    }
    Ok(found)
}

/// Available memory in bytes, from `MemAvailable` when the host exposes it.
pub fn available_memory_bytes() -> Option<u64> {
    let text = std::fs::read_to_string("/proc/meminfo").ok()?;
    for line in text.lines() {
        let Some(rest) = line.strip_prefix("MemAvailable:") else {
            continue;
        };
        let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
        return Some(kb.saturating_mul(1024));
    }
    None
}

pub fn memory_low(available: Option<u64>) -> bool {
    available.is_some_and(|bytes| bytes < ADOPTION_STOP_BELOW)
}

/// After the first heartbeat: adopt untagged sidecars only.
///
/// A low-memory reading stops this pass and leaves the DataNode registered.
pub fn adopt_after_heartbeat(
    replicas: &ReplicaSet,
    namenode: &str,
    adoption: &NativeAdoption,
    me: &SelfDataNode,
) {
    adopt_pass(replicas, namenode, adoption, me, available_memory_bytes);
}

pub fn adopt_pass<F>(
    replicas: &ReplicaSet,
    namenode: &str,
    adoption: &NativeAdoption,
    me: &SelfDataNode,
    mut memory: F,
) -> usize
where
    F: FnMut() -> Option<u64>,
{
    let wanted = replicas.adoption_ids();
    if wanted.is_empty() {
        return 0;
    }
    if memory_low(memory()) {
        warn!(
            "stopping native adoption; available memory is under 100 MB; datanode stays registered"
        );
        return 0;
    }
    let sights = lookup_candidates(namenode, me, &wanted);
    adopt_known(replicas, adoption, &sights, memory)
}

pub fn adopt_known<F>(
    replicas: &ReplicaSet,
    adoption: &NativeAdoption,
    sights: &BTreeMap<u64, BlockSight>,
    mut memory: F,
) -> usize
where
    F: FnMut() -> Option<u64>,
{
    let mut adopted = 0usize;
    for block_id in replicas.adoption_ids() {
        if memory_low(memory()) {
            warn!(
                block_id,
                "stopping native adoption; available memory is under 100 MB; datanode stays registered"
            );
            break;
        }
        let Some(sight) = sights.get(&block_id) else {
            continue;
        };
        let Some(data) = replicas.adoption_data(block_id, sight.generation, sight.length) else {
            continue;
        };
        let peer = if sight.peers.is_empty() {
            PeerReplica::None
        } else {
            confirm_one(
                &data,
                &sight.pool,
                block_id,
                sight.generation,
                sight.length,
                &sight.peers,
            )
        };
        let mut one = BTreeMap::new();
        one.insert(
            block_id,
            NnBlock {
                generation: sight.generation,
                length: sight.length,
                peer,
            },
        );
        if replicas.adopt_one(adoption, block_id, &mut one) {
            adopted += 1;
        }
        drop(one);
    }
    adopted
}

fn confirm_one(
    data: &std::path::Path,
    pool: &str,
    block_id: u64,
    generation: u64,
    length: u64,
    peers: &[TransferNode],
) -> PeerReplica {
    let Ok(mut file) = open_read_nofollow(data) else {
        return PeerReplica::Unreadable;
    };
    let Some(data_ino) = file.metadata().ok().map(|meta| meta.ino()) else {
        return PeerReplica::Unreadable;
    };
    let Some(meta_ino) = std::fs::symlink_metadata(data.with_extension("chk"))
        .ok()
        .map(|meta| meta.ino())
    else {
        return PeerReplica::Unreadable;
    };
    for peer in peers {
        match remote_matches_reader(&mut file, pool, block_id, generation, length, peer) {
            Ok(true) => {
                return PeerReplica::Matches { data_ino, meta_ino };
            }
            Ok(false) => return PeerReplica::Differs,
            Err(err) => {
                warn!(block_id, %err, "could not read another replica");
            }
        }
        if file.rewind().is_err() {
            return PeerReplica::Unreadable;
        }
    }
    PeerReplica::Unreadable
}

pub fn uuid_conflict(uuid: &str, ip: &str, port: u32, live: &[LiveNode]) -> Option<LiveNode> {
    if uuid.is_empty() {
        return None;
    }
    live.iter()
        .find(|node| node.uuid == uuid && (node.ip != ip || node.xfer_port != port))
        .cloned()
}

pub fn fetch_live_nodes(addr: &str) -> Result<Vec<LiveNode>, HdfsError> {
    let mut rpc = connect(addr)?;
    let request = GetDatanodeReportRequestProto {
        r#type: DatanodeReportTypeProto::Live as i32,
    };
    let bytes = match rpc.call("getDatanodeReport", &request.encode_to_vec()) {
        Ok(bytes) => bytes,
        // Standby rejects ClientProtocol reads. Registration still proceeds;
        // a copied UUID is checked against the Active report.
        Err(HdfsError::Remote { class, .. }) if class.ends_with("StandbyException") => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    let response = GetDatanodeReportResponseProto::decode(bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(response
        .di
        .into_iter()
        .map(|info| LiveNode {
            uuid: info.id.datanode_uuid,
            ip: info.id.ip_addr,
            xfer_port: info.id.xfer_port,
        })
        .collect())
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

fn listing_page(
    rpc: &mut impl NamenodeRpc,
    path: &str,
    start_after: &[u8],
) -> Result<Option<hdfs_proto::vendor::hadoop::hdfs::DirectoryListingProto>, HdfsError> {
    let request = GetListingRequestProto {
        src: path.to_string(),
        start_after: start_after.to_vec(),
        need_location: true,
    };
    let bytes = rpc.call("getListing", &request.encode_to_vec())?;
    let response = GetListingResponseProto::decode(bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(response.dir_list)
}

fn record_file(
    rpc: &mut impl NamenodeRpc,
    path: &str,
    status: &HdfsFileStatusProto,
    me: &SelfDataNode,
    wanted: &BTreeSet<u64>,
    found: &mut BTreeMap<u64, BlockSight>,
) -> Result<(), HdfsError> {
    if let Some(locations) = &status.locations {
        record_located(locations, me, wanted, found);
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
        record_located(&locations, me, wanted, found);
    }
    Ok(())
}

fn record_located(
    locations: &LocatedBlocksProto,
    me: &SelfDataNode,
    wanted: &BTreeSet<u64>,
    found: &mut BTreeMap<u64, BlockSight>,
) {
    for block in &locations.blocks {
        record_block(block, me, wanted, found);
    }
    if let Some(block) = &locations.last_block {
        record_block(block, me, wanted, found);
    }
}

fn record_block(
    block: &LocatedBlockProto,
    me: &SelfDataNode,
    wanted: &BTreeSet<u64>,
    found: &mut BTreeMap<u64, BlockSight>,
) {
    if block.b.block_id == 0 || !wanted.contains(&block.b.block_id) {
        return;
    }
    let locations = block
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
        .collect::<Vec<_>>();
    let peers = peers_elsewhere(me, &locations);
    found.insert(
        block.b.block_id,
        BlockSight {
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

/// Locations whose transfer address is not this DataNode.
///
/// A copied UUID at a different address is kept. This does not read bytes.
pub fn peers_elsewhere(me: &SelfDataNode, locations: &[TransferNode]) -> Vec<TransferNode> {
    locations
        .iter()
        .filter(|node| !is_self(me, &datanode_id(node)))
        .cloned()
        .collect()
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
                        Ok(listing(vec![directory("example-data"), file_with_block()]))
                    } else if req.src == "/example-data" {
                        Ok(listing(vec![file_without_locations()]))
                    } else {
                        Ok(listing(Vec::new()))
                    }
                }
                "getBlockLocations" => {
                    let req = GetBlockLocationsRequestProto::decode(request).unwrap();
                    assert_eq!(req.src, "/example-data/later");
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
        let before =
            crate::data_xceiver::PEER_CONTENT_READS.load(std::sync::atomic::Ordering::Relaxed);
        let mut wanted = BTreeSet::new();
        wanted.insert(1_073_742_032);
        wanted.insert(1_073_742_510);
        wanted.insert(99);
        let found = index_blocks(&mut rpc, &me, &wanted).unwrap();
        assert_eq!(
            found.get(&1_073_742_032).map(|sight| sight.generation),
            Some(1_796_284_080)
        );
        assert_eq!(
            found.get(&1_073_742_032).map(|sight| sight.length),
            Some(12)
        );
        assert!(found.get(&1_073_742_032).unwrap().peers.is_empty());
        assert_eq!(
            found.get(&1_073_742_510).map(|sight| sight.length),
            Some(11)
        );
        assert!(!found.contains_key(&99));
        assert!(rpc.calls.contains(&"getBlockLocations".to_string()));
        assert_eq!(
            crate::data_xceiver::PEER_CONTENT_READS.load(std::sync::atomic::Ordering::Relaxed),
            before
        );
    }

    #[test]
    fn a_copied_uuid_at_the_same_address_is_self_and_nowhere_else_is_local_only() {
        let me = SelfDataNode {
            ip: "192.0.2.42".into(),
            xfer_port: 9866,
            uuid: "copied-from-43".into(),
        };
        let here = TransferNode {
            ip: "192.0.2.42".into(),
            host: "dn42".into(),
            uuid: "copied-from-43".into(),
            xfer_port: 9866,
            info_port: 0,
            ipc_port: 0,
        };
        assert!(peers_elsewhere(&me, &[here]).is_empty());
        assert!(peers_elsewhere(&me, &[]).is_empty());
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
                    pool_id: "BP-100-192.0.2.10-1000".into(),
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
