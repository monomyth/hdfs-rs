//! HDFS backend client for HttpFS with HA NameNode failover and DataNode streaming.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;

use hdfs_client::{
    call_active, read_prefer_short_circuit, BlockLoc, Blocks, DataNode, Names, ObserverConfig,
    ObserverReadProxy, Peer, Rpc, ShortCircuitClientConfig, AUTO_MSYNC_PERIOD_DEFAULT_MS,
    CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION, OBSERVER_PROBE_RETRY_PERIOD_DEFAULT_MS,
};
use hdfs_config::LoadedConfig;
use hdfs_datanode::{
    client_append_block, client_block_checksum, client_read_block, client_write_block,
    namenode_endpoints, ClientStateId, NamenodeEndpoint, RpcClient, TransferNode,
};
use hdfs_proto::vendor::hadoop::hdfs::{
    AddBlockRequestProto, AddBlockResponseProto, CompleteRequestProto, CompleteResponseProto,
    CreateRequestProto, CreateResponseProto, DeleteRequestProto, DeleteResponseProto,
    ExtendedBlockProto, FsPermissionProto, FsServerDefaultsProto, GetBlockLocationsRequestProto,
    GetBlockLocationsResponseProto, GetFileInfoRequestProto, GetFileInfoResponseProto,
    GetFileLinkInfoRequestProto, GetFileLinkInfoResponseProto, GetListingRequestProto,
    GetListingResponseProto, GetServerDefaultsRequestProto, GetServerDefaultsResponseProto,
    HdfsFileStatusProto, LocatedBlockProto, LocatedBlocksProto, MkdirsRequestProto,
    MkdirsResponseProto,
};
use hdfs_proto::HdfsError;
use prost::Message;

const RPC_TIMEOUT: Duration = Duration::from_secs(30);
const CREATE_FLAG: u32 = 0x01;
const OVERWRITE_FLAG: u32 = 0x02;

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
            Self::Direct(w) => w.call(method, request),
            Self::Observer(p) => p.call(method, request),
        }
    }
}

pub struct TcpBlocks {
    pub client_name: String,
    pub short_circuit: ShortCircuitClientConfig,
}

impl Blocks for TcpBlocks {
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

    fn read(&mut self, loc: &BlockLoc, offset: u64, length: u64) -> Result<Vec<u8>, HdfsError> {
        hdfs_datanode::set_transfer_token(loc.token.clone());
        if self.short_circuit.enabled {
            return read_prefer_short_circuit(&self.short_circuit, loc, offset, length);
        }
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
        let block = ExtendedBlockProto {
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

fn transfer_nodes(locs: &[DataNode]) -> Vec<TransferNode> {
    locs.iter()
        .map(|d| TransferNode {
            ip: d.ip.clone(),
            host: d.host.clone(),
            uuid: d.uuid.clone(),
            xfer_port: d.xfer_port,
            info_port: d.info_port,
            ipc_port: d.ipc_port,
        })
        .collect()
}

/// Shared HDFS client factory holding HA NameNode endpoints and security config.
#[derive(Clone)]
pub struct HttpFsBackend {
    pub endpoints: Vec<NamenodeEndpoint>,
    pub nameservice: String,
    pub observer: Option<ObserverConfig>,
    pub short_circuit: ShortCircuitClientConfig,
    pub trash_interval_min: u64,
}

impl HttpFsBackend {
    pub fn from_loaded(loaded: &LoadedConfig) -> Result<Self, String> {
        let rpc_sec = hdfs_config::rpc_security(&loaded.settings)
            .map_err(|e| format!("failed to load RPC security: {e}"))?;
        hdfs_datanode::install_rpc_security(rpc_sec);

        let endpoints = namenode_endpoints(&loaded.settings, &loaded.extra);
        if endpoints.is_empty() {
            return Err("no NameNode RPC endpoints found in HDFS configuration".to_string());
        }
        let nameservice = endpoints
            .first()
            .map(|e| e.nameservice.clone())
            .unwrap_or_default();
        let observer = observer_config_from_extra(&loaded.extra, &nameservice);
        let short_circuit = ShortCircuitClientConfig {
            enabled: loaded
                .extra
                .get("dfs.client.read.shortcircuit")
                .map(|v| v.trim().eq_ignore_ascii_case("true"))
                .unwrap_or(false),
            domain_socket_path: loaded
                .extra
                .get("dfs.domain.socket.path")
                .cloned()
                .unwrap_or_default(),
            client_name: "hdfs-httpfs".to_string(),
        };
        let trash_interval_min = loaded
            .extra
            .get("fs.trash.interval")
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(0);

        Ok(Self {
            endpoints,
            nameservice,
            observer,
            short_circuit,
            trash_interval_min,
        })
    }

    /// Open a per-request HDFS client session as `effective_user` with HA failover.
    pub fn with_session<T>(
        &self,
        effective_user: &str,
        f: impl FnOnce(&mut Names<'_, ClientRpc>, &mut TcpBlocks) -> Result<T, HdfsError>,
    ) -> Result<T, HdfsError> {
        let mut peers = connect_client_peers(
            &self.endpoints,
            effective_user,
            &self.nameservice,
            self.observer.as_ref(),
        )?;
        let client_name = format!("hdfs-httpfs-{effective_user}");
        let mut names = Names {
            client_name: &client_name,
            user: effective_user,
            nameservice: &self.nameservice,
            peers: &mut peers,
            open_authority: None,
            direct: None,
        };
        let mut blocks = TcpBlocks {
            client_name: client_name.clone(),
            short_circuit: self.short_circuit.clone(),
        };
        f(&mut names, &mut blocks)
    }
}

fn connect_client_peers(
    endpoints: &[NamenodeEndpoint],
    user: &str,
    nameservice: &str,
    observer: Option<&ObserverConfig>,
) -> Result<Vec<Peer<ClientRpc>>, HdfsError> {
    let mut raw_peers = Vec::new();
    let mut last_err = None;
    for ep in endpoints {
        match dial_rpc(&ep.rpc_address, user) {
            Ok(wire) => raw_peers.push(Peer {
                id: if ep.namenode_id.is_empty() {
                    ep.rpc_address.clone()
                } else {
                    ep.namenode_id.clone()
                },
                nameservice: ep.nameservice.clone(),
                rpc: wire,
            }),
            Err(e) => last_err = Some(e),
        }
    }
    if raw_peers.is_empty() {
        return Err(last_err.unwrap_or_else(|| HdfsError::Protocol("no reachable namenode".into())));
    }
    if let Some(cfg) = observer {
        let state_id = Arc::new(ClientStateId::new());
        for p in &mut raw_peers {
            p.rpc.set_state_id(Some(Arc::clone(&state_id)));
        }
        let proxy = ObserverReadProxy::new(raw_peers, nameservice.to_string(), cfg.clone());
        Ok(vec![Peer {
            id: nameservice.to_string(),
            nameservice: nameservice.to_string(),
            rpc: ClientRpc::Observer(proxy),
        }])
    } else {
        Ok(raw_peers
            .into_iter()
            .map(|p| Peer {
                id: p.id,
                nameservice: p.nameservice,
                rpc: ClientRpc::Direct(p.rpc),
            })
            .collect())
    }
}

fn dial_rpc(addr: &str, user: &str) -> Result<Wire<TcpStream>, HdfsError> {
    let sock_addr = addr
        .to_socket_addrs()
        .map_err(|e| HdfsError::Protocol(format!("resolve {addr}: {e}")))?
        .next()
        .ok_or_else(|| HdfsError::Protocol(format!("no address for {addr}")))?;
    let stream = TcpStream::connect_timeout(&sock_addr, RPC_TIMEOUT)
        .map_err(|e| HdfsError::Protocol(format!("connect {addr}: {e}")))?;
    let _ = stream.set_read_timeout(Some(RPC_TIMEOUT));
    let _ = stream.set_write_timeout(Some(RPC_TIMEOUT));
    let _ = stream.set_nodelay(true);
    let mut client_id = [0u8; hdfs_datanode::CLIENT_ID_LEN];
    let _ = getrandom::fill(&mut client_id);
    let rpc = RpcClient::handshake(
        stream,
        user,
        client_id,
        CLIENT_PROTOCOL,
        CLIENT_PROTOCOL_VERSION,
    )?;
    Ok(Wire { rpc })
}

fn observer_config_from_extra(
    extra: &BTreeMap<String, String>,
    nameservice: &str,
) -> Option<ObserverConfig> {
    let key = if nameservice.is_empty() {
        "dfs.client.failover.proxy.provider".to_string()
    } else {
        format!("dfs.client.failover.proxy.provider.{nameservice}")
    };
    let provider = extra.get(&key)?;
    if !provider.trim().ends_with("ObserverReadProxyProvider") {
        return None;
    }
    let msync_key = format!("dfs.client.failover.observer.auto-msync-period.{nameservice}");
    let auto_msync_period_ms = extra
        .get(&msync_key)
        .or_else(|| extra.get("dfs.client.failover.observer.auto-msync-period"))
        .and_then(|v| v.trim().parse::<i64>().ok())
        .unwrap_or(AUTO_MSYNC_PERIOD_DEFAULT_MS);
    let probe_retry_period_ms = extra
        .get("dfs.client.failover.observer.probe.retry.period")
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(OBSERVER_PROBE_RETRY_PERIOD_DEFAULT_MS);
    Some(ObserverConfig {
        auto_msync_period_ms,
        probe_retry_period_ms,
    })
}

/// Call a ClientProtocol RPC on active NameNode with failover.
pub fn rpc_call<R: Rpc, M: Message + Default>(
    names: &mut Names<'_, R>,
    method: &str,
    req: &impl Message,
) -> Result<M, HdfsError> {
    let bytes = req.encode_to_vec();
    let resp = call_active(names.peers, names.nameservice, method, &bytes)?;
    M::decode(resp.as_slice()).map_err(|e| HdfsError::Protocol(e.to_string()))
}

pub fn get_file_info<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
) -> Result<HdfsFileStatusProto, HdfsError> {
    let resp: GetFileInfoResponseProto = rpc_call(
        names,
        "getFileInfo",
        &GetFileInfoRequestProto {
            src: path.to_string(),
        },
    )?;
    resp.fs
        .ok_or_else(|| HdfsError::NotFound(format!("File does not exist: {path}")))
}

pub fn get_file_link_info<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
) -> Result<HdfsFileStatusProto, HdfsError> {
    let resp: GetFileLinkInfoResponseProto = rpc_call(
        names,
        "getFileLinkInfo",
        &GetFileLinkInfoRequestProto {
            src: path.to_string(),
        },
    )?;
    resp.fs
        .ok_or_else(|| HdfsError::NotFound(format!("File does not exist: {path}")))
}

pub fn list_status_raw<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
) -> Result<(Vec<HdfsFileStatusProto>, bool), HdfsError> {
    let st = get_file_info(names, path)?;
    let is_file = st.file_type
        != hdfs_proto::vendor::hadoop::hdfs::hdfs_file_status_proto::FileType::IsDir as i32;
    if is_file {
        return Ok((vec![st], true));
    }
    let mut all = Vec::new();
    let mut start_after: Vec<u8> = Vec::new();
    loop {
        let resp: GetListingResponseProto = rpc_call(
            names,
            "getListing",
            &GetListingRequestProto {
                src: path.to_string(),
                start_after: start_after.clone(),
                need_location: false,
            },
        )?;
        let Some(dir) = resp.dir_list else {
            return Err(HdfsError::NotFound(format!("File {path} does not exist.")));
        };
        if let Some(last) = dir.partial_listing.last() {
            start_after = last.path.clone();
        }
        all.extend(dir.partial_listing);
        if dir.remaining_entries == 0 {
            break;
        }
    }
    Ok((all, false))
}

pub fn list_status_batch_raw<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    start_after: &[u8],
) -> Result<(Vec<HdfsFileStatusProto>, u32, bool), HdfsError> {
    let st = get_file_info(names, path)?;
    let is_file = st.file_type
        != hdfs_proto::vendor::hadoop::hdfs::hdfs_file_status_proto::FileType::IsDir as i32;
    if is_file {
        return Ok((vec![st], 0, true));
    }
    let resp: GetListingResponseProto = rpc_call(
        names,
        "getListing",
        &GetListingRequestProto {
            src: path.to_string(),
            start_after: start_after.to_vec(),
            need_location: false,
        },
    )?;
    let Some(dir) = resp.dir_list else {
        return Err(HdfsError::NotFound(format!("File {path} does not exist.")));
    };
    Ok((dir.partial_listing, dir.remaining_entries, false))
}

pub fn get_server_defaults<R: Rpc>(
    names: &mut Names<'_, R>,
) -> Result<FsServerDefaultsProto, HdfsError> {
    let resp: GetServerDefaultsResponseProto = rpc_call(
        names,
        "getServerDefaults",
        &GetServerDefaultsRequestProto {},
    )?;
    Ok(resp.server_defaults)
}

pub fn get_block_locations_raw<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    offset: u64,
    length: u64,
) -> Result<LocatedBlocksProto, HdfsError> {
    let resp: GetBlockLocationsResponseProto = rpc_call(
        names,
        "getBlockLocations",
        &GetBlockLocationsRequestProto {
            src: path.to_string(),
            offset,
            length,
        },
    )?;
    resp.locations
        .ok_or_else(|| HdfsError::NotFound(format!("File does not exist: {path}")))
}

pub fn delete_raw<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    recursive: bool,
) -> Result<bool, HdfsError> {
    let resp: DeleteResponseProto = rpc_call(
        names,
        "delete",
        &DeleteRequestProto {
            src: path.to_string(),
            recursive,
        },
    )?;
    Ok(resp.result)
}

pub fn mkdirs_with_perm<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    permission: u32,
    unmasked: Option<u32>,
) -> Result<bool, HdfsError> {
    let resp: MkdirsResponseProto = rpc_call(
        names,
        "mkdirs",
        &MkdirsRequestProto {
            src: path.to_string(),
            masked: FsPermissionProto { perm: permission },
            create_parent: true,
            unmasked: unmasked.map(|perm| FsPermissionProto { perm }),
        },
    )?;
    Ok(resp.result)
}

#[derive(Clone, Debug)]
pub struct CreateOptions {
    pub overwrite: bool,
    pub block_size: Option<u64>,
    pub replication: Option<u32>,
    pub permission: u32,
    pub unmasked_permission: Option<u32>,
}

/// Full HttpFS `CREATE` matching `FSOperations.FSCreate`: honors permission,
/// unmaskedpermission, overwrite, blocksize, replication, `create_parent = true`,
/// and transparent Encryption Zone encryption via `hdfs_client::crypto`.
pub fn create_file_with_opts<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    path: &str,
    data: &[u8],
    opts: &CreateOptions,
) -> Result<(), HdfsError> {
    let defaults = get_server_defaults(names)?;
    let block_size = opts.block_size.unwrap_or(defaults.block_size);
    let replication = opts.replication.unwrap_or(defaults.replication);
    let bytes_per_checksum = defaults.bytes_per_checksum;

    let flags = if opts.overwrite {
        CREATE_FLAG | OVERWRITE_FLAG
    } else {
        CREATE_FLAG
    };

    let created: CreateResponseProto = rpc_call(
        names,
        "create",
        &CreateRequestProto {
            src: path.to_string(),
            masked: FsPermissionProto {
                perm: opts.permission,
            },
            client_name: names.client_name.to_string(),
            create_flag: flags,
            create_parent: true,
            replication,
            block_size,
            crypto_protocol_version: hdfs_client::crypto::supported_crypto_protocol_versions(),
            unmasked: opts
                .unmasked_permission
                .map(|perm| FsPermissionProto { perm }),
            ec_policy_name: None,
            storage_policy: None,
        },
    )?;

    let file_id = created.fs.as_ref().and_then(|s| s.file_id);
    let fei = created
        .fs
        .as_ref()
        .and_then(|s| s.file_encryption_info.clone());

    let len = data.len() as u64;
    if len == 0 {
        let _: CompleteResponseProto = rpc_call(
            names,
            "complete",
            &CompleteRequestProto {
                src: path.to_string(),
                client_name: names.client_name.to_string(),
                last: None,
                file_id,
            },
        )?;
        return Ok(());
    }

    let encrypted_buf: Option<Vec<u8>> = if let Some(ref fei) = fei {
        let dek = hdfs_client::crypto::decrypt_file_key(names, fei)?;
        let mut buf = data.to_vec();
        hdfs_client::crypto::aes_ctr_crypt_at_offset(&dek, &fei.iv, 0, &mut buf)?;
        Some(buf)
    } else {
        None
    };
    let wire_data = encrypted_buf.as_deref().unwrap_or(data);

    let mut written = 0u64;
    let mut previous: Option<ExtendedBlockProto> = None;
    while written < len {
        let added: AddBlockResponseProto = rpc_call(
            names,
            "addBlock",
            &AddBlockRequestProto {
                src: path.to_string(),
                client_name: names.client_name.to_string(),
                previous: previous.clone(),
                exclude_nodes: Vec::new(),
                file_id,
                favored_nodes: Vec::new(),
                flags: Vec::new(),
            },
        )?;
        let mut loc = located_to_block_loc(&added.block, bytes_per_checksum);
        let chunk = block_size.min(len - written);
        loc.length = chunk;
        let start = written as usize;
        let take = chunk as usize;
        blocks.write(&loc, &wire_data[start..start + take])?;
        let mut eb = added.block.b.clone();
        eb.num_bytes = Some(chunk);
        previous = Some(eb);
        written += chunk;
    }

    let _: CompleteResponseProto = rpc_call(
        names,
        "complete",
        &CompleteRequestProto {
            src: path.to_string(),
            client_name: names.client_name.to_string(),
            last: previous,
            file_id,
        },
    )?;
    Ok(())
}

fn located_to_block_loc(lb: &LocatedBlockProto, bytes_per_checksum: u32) -> BlockLoc {
    BlockLoc {
        pool_id: lb.b.pool_id.clone(),
        block_id: lb.b.block_id,
        generation: lb.b.generation_stamp,
        offset: lb.offset,
        length: lb.b.num_bytes.unwrap_or(0),
        bytes_per_checksum,
        locations: lb
            .locs
            .iter()
            .map(|d| DataNode {
                ip: d.id.ip_addr.clone(),
                host: d.id.host_name.clone(),
                uuid: d.id.datanode_uuid.clone(),
                xfer_port: d.id.xfer_port,
                info_port: d.id.info_port,
                ipc_port: d.id.ipc_port,
            })
            .collect(),
        token: Some(lb.block_token.clone()),
    }
}

/// Resolve `GETTRASHROOT` matching Hadoop's `DistributedFileSystem.getTrashRoot`:
/// returns encryption-zone trash root if `path` is inside an EZ, else `/user/<user>/.Trash`.
pub fn get_trash_root<R: Rpc>(names: &mut Names<'_, R>, path: &str) -> Result<String, HdfsError> {
    if let Ok(Some(ez)) = hdfs_client::crypto::get_ez_for_path(names, path) {
        let root = ez.path.trim_end_matches('/');
        let req_path = path.trim_end_matches('/');
        if root != req_path {
            if root.is_empty() {
                return Ok(format!("/.Trash/{}", names.user));
            }
            return Ok(format!("{root}/.Trash/{}", names.user));
        }
    }
    Ok(format!("/user/{}/.Trash", names.user))
}

/// Compute Hadoop 3.5.0 `MD5MD5CRC32FileChecksum` matching
/// `org.apache.hadoop.hdfs.FileChecksumHelper.makeMd5CrcResult()` (lines 247-282).
///
/// Hadoop's `DataOutputBuffer` starts with a 32-byte backing array and doubles
/// capacity whenever writes exceed it; `MD5Hash.digest(blockChecksumBuf.getData())`
/// hashes the entire zero-padded backing array, not just `0..len`.
pub fn hadoop_file_checksum<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    path: &str,
) -> Result<hdfs_client::FileChecksum, HdfsError> {
    let st = get_file_info(names, path)?;
    if st.file_type
        == hdfs_proto::vendor::hadoop::hdfs::hdfs_file_status_proto::FileType::IsDir as i32
    {
        return Err(HdfsError::NotAFile(path.to_string()));
    }
    let defaults = get_server_defaults(names)?;
    let lbs = get_block_locations_raw(names, path, 0, st.length)?;
    let mut cap = 32usize;
    let mut combined = Vec::with_capacity(cap);
    let mut bytes_per_crc = defaults.bytes_per_checksum;
    let mut crc_per_block = 0u64;
    let mut crc_type = "CRC32C".to_string();

    for lb in &lbs.blocks {
        let loc = located_to_block_loc(lb, defaults.bytes_per_checksum);
        let bc = blocks.checksum(&loc)?;
        bytes_per_crc = bc.bytes_per_crc;
        let block_size = st.blocksize.unwrap_or(defaults.block_size);
        if crc_per_block == 0 && (lbs.blocks.len() > 1 || st.length >= block_size) {
            crc_per_block = bc.crc_per_block;
        }
        crc_type = bc.crc_type;
        let new_len = combined.len() + bc.digest.len();
        while new_len > cap {
            cap *= 2;
        }
        combined.extend_from_slice(&bc.digest);
    }
    // Zero-pad to Hadoop DataOutputBuffer backing capacity (min 32, power of 2).
    combined.resize(cap, 0u8);
    let md5 = md5_digest(&combined);

    let mut bytes = Vec::with_capacity(28);
    bytes.extend_from_slice(&(bytes_per_crc as i32).to_be_bytes());
    bytes.extend_from_slice(&crc_per_block.to_be_bytes());
    bytes.extend_from_slice(&md5);
    let algorithm = if lbs.blocks.is_empty() {
        "MD5-of-0MD5-of-0CRC32".to_string()
    } else {
        format!("MD5-of-{crc_per_block}MD5-of-{bytes_per_crc}{crc_type}")
    };
    Ok(hdfs_client::FileChecksum { algorithm, bytes })
}

/// Pure-Rust RFC 1321 MD5 (used for Hadoop MD5MD5CRC32FileChecksum parity).
fn md5_digest(data: &[u8]) -> [u8; 16] {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];
    let mut a0: u32 = 0x67452301;
    let mut b0: u32 = 0xefcdab89;
    let mut c0: u32 = 0x98badcfe;
    let mut d0: u32 = 0x10325476;

    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());

    for chunk in msg.as_chunks::<64>().0 {
        let mut m = [0u32; 16];
        for (i, w) in m.iter_mut().enumerate() {
            *w = u32::from_le_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = match i {
                0..=15 => ((b & c) | ((!b) & d), i),
                16..=31 => ((d & b) | ((!d) & c), (5 * i + 1) % 16),
                32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | (!d)), (7 * i) % 16),
            };
            let tmp = d;
            d = c;
            c = b;
            b = b.wrapping_add(
                a.wrapping_add(f)
                    .wrapping_add(K[i])
                    .wrapping_add(m[g])
                    .rotate_left(S[i]),
            );
            a = tmp;
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }
    let mut out = [0u8; 16];
    out[0..4].copy_from_slice(&a0.to_le_bytes());
    out[4..8].copy_from_slice(&b0.to_le_bytes());
    out[8..12].copy_from_slice(&c0.to_le_bytes());
    out[12..16].copy_from_slice(&d0.to_le_bytes());
    out
}
