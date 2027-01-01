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
    pub checksum_mode: hdfs_proto::file_checksum::ChecksumCombineMode,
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
            checksum_mode: hdfs_proto::file_checksum::ChecksumCombineMode::from_config(
                loaded
                    .extra
                    .get("dfs.checksum.combine.mode")
                    .map(String::as_str),
            ),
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

    if let Some(ec_policy) = created.fs.as_ref().and_then(|s| s.ec_policy.clone()) {
        return hdfs_client::ec::write_striped_file(
            names,
            blocks,
            path,
            file_id,
            &ec_policy,
            wire_data,
            block_size,
            bytes_per_checksum,
        );
    }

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

pub fn hadoop_file_checksum<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    path: &str,
    mode: hdfs_proto::file_checksum::ChecksumCombineMode,
) -> Result<hdfs_client::FileChecksum, HdfsError> {
    hdfs_client::resolved_file_checksum(names, blocks, path, mode)
}
