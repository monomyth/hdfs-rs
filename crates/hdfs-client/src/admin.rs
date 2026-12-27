use std::collections::BTreeMap;

use hdfs_proto::vendor::hadoop::common::HaServiceStateProto;
use hdfs_proto::vendor::hadoop::hdfs::{
    datanode_info_proto, DatanodeReportTypeProto, GetDatanodeReportRequestProto,
    GetDatanodeReportResponseProto, GetFsStatsResponseProto, GetFsStatusRequestProto,
    HaServiceStateRequestProto, HaServiceStateResponseProto, RollEditsRequestProto,
    RollEditsResponseProto, SafeModeActionProto, SetQuotaRequestProto, SetQuotaResponseProto,
    SetSafeModeRequestProto, SetSafeModeResponseProto, StorageTypeProto,
};
use hdfs_proto::HdfsError;
use prost::Message;

use crate::rpc::{in_nameservice, request, Names, Peer, Rpc};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SafeMode {
    Get,
    Enter,
    Leave,
}

/// `HdfsConstants.QUOTA_DONT_SET`.
pub const QUOTA_DONT_SET: u64 = i64::MAX as u64;
/// `HdfsConstants.QUOTA_RESET` as protobuf `uint64` bits.
pub const QUOTA_RESET: u64 = u64::MAX;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdminAction {
    Report,
    Safemode(SafeMode),
    RollEdits,
    SetQuota {
        quota: u64,
        paths: Vec<String>,
    },
    ClrQuota {
        paths: Vec<String>,
    },
    SetSpaceQuota {
        quota: u64,
        storage_type: Option<i32>,
        paths: Vec<String>,
    },
    ClrSpaceQuota {
        storage_type: Option<i32>,
        paths: Vec<String>,
    },
    SetBalancerBandwidth {
        bandwidth: u64,
    },
}

/// One block `NamenodeProtocol.getBlocks` returned for a DataNode.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockCandidate {
    pub block_id: u64,
    pub generation: u64,
    pub bytes: u64,
    pub holders: Vec<String>,
}

/// Hadoop `StringUtils.TraditionalBinaryPrefix` subset used by dfsadmin.
pub fn parse_bandwidth(raw: &str) -> Result<u64, String> {
    parse_quota_value(raw)
}

pub fn set_balancer_bandwidth<R: Rpc>(
    names: &mut Names<'_, R>,
    bandwidth: u64,
) -> Result<(), HdfsError> {
    let _: hdfs_proto::vendor::hadoop::hdfs::SetBalancerBandwidthResponseProto = request(
        names,
        "setBalancerBandwidth",
        &hdfs_proto::vendor::hadoop::hdfs::SetBalancerBandwidthRequestProto {
            bandwidth: i64::try_from(bandwidth).unwrap_or(i64::MAX),
        },
    )?;
    Ok(())
}

pub fn get_blocks<R: Rpc>(
    names: &mut Names<'_, R>,
    datanode: &hdfs_proto::vendor::hadoop::hdfs::DatanodeIdProto,
    size: u64,
    min_block_size: u64,
) -> Result<Vec<BlockCandidate>, HdfsError> {
    let response: hdfs_proto::vendor::hadoop::hdfs::namenode::GetBlocksResponseProto = request(
        names,
        "getBlocks",
        &hdfs_proto::vendor::hadoop::hdfs::namenode::GetBlocksRequestProto {
            datanode: datanode.clone(),
            size,
            min_block_size: Some(min_block_size),
            time_interval: Some(0),
            storage_type: None,
        },
    )?;
    Ok(response
        .blocks
        .blocks
        .into_iter()
        .map(|block| BlockCandidate {
            block_id: block.block.block_id,
            generation: block.block.gen_stamp,
            bytes: block.block.num_bytes.unwrap_or(0),
            holders: block.datanode_uuids,
        })
        .collect())
}

pub fn admin_text<R: Rpc>(
    names: &mut Names<'_, R>,
    action: AdminAction,
) -> Result<String, HdfsError> {
    match action {
        AdminAction::Report => report(names),
        AdminAction::Safemode(mode) => safemode(names, mode),
        AdminAction::RollEdits => roll_edits_report(names)
            .map(|report| report.text)
            .map_err(|failure| failure.error),
        AdminAction::SetQuota { quota, paths } => {
            set_quotas(names, &paths, quota, QUOTA_DONT_SET, None)
        }
        AdminAction::ClrQuota { paths } => {
            set_quotas(names, &paths, QUOTA_RESET, QUOTA_DONT_SET, None)
        }
        AdminAction::SetSpaceQuota {
            quota,
            storage_type,
            paths,
        } => set_quotas(names, &paths, QUOTA_DONT_SET, quota, storage_type),
        AdminAction::ClrSpaceQuota {
            storage_type,
            paths,
        } => set_quotas(names, &paths, QUOTA_DONT_SET, QUOTA_RESET, storage_type),
        AdminAction::SetBalancerBandwidth { bandwidth } => {
            set_balancer_bandwidth(names, bandwidth)?;
            Ok(format!("Balancer bandwidth is set to {bandwidth}\n"))
        }
    }
}

fn set_quotas<R: Rpc>(
    names: &mut Names<'_, R>,
    paths: &[String],
    ns_quota: u64,
    ss_quota: u64,
    storage_type: Option<i32>,
) -> Result<String, HdfsError> {
    for path in paths {
        let _: SetQuotaResponseProto = request(
            names,
            "setQuota",
            &SetQuotaRequestProto {
                path: path.clone(),
                namespace_quota: ns_quota,
                storagespace_quota: ss_quota,
                storage_type,
            },
        )?;
    }
    Ok(String::new())
}

/// Parse a Hadoop storage type name used by `dfsadmin -storageType`.
pub fn parse_storage_type(name: &str) -> Result<i32, String> {
    match name.to_ascii_uppercase().as_str() {
        "DISK" => Ok(StorageTypeProto::Disk as i32),
        "SSD" => Ok(StorageTypeProto::Ssd as i32),
        "ARCHIVE" => Ok(StorageTypeProto::Archive as i32),
        "PROVIDED" => Ok(StorageTypeProto::Provided as i32),
        "NVDIMM" => Ok(StorageTypeProto::Nvdimm as i32),
        other => Err(format!(
            "Storage type {other} is not available. Available storage types are [DISK, SSD, ARCHIVE, PROVIDED, NVDIMM]"
        )),
    }
}

/// Hadoop `TraditionalBinaryPrefix.string2long`.
pub fn parse_quota_value(text: &str) -> Result<u64, String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(format!("\"{text}\" is not a valid value for a quota."));
    }
    let (digits, shift) = match trimmed.as_bytes().last().copied() {
        Some(b'k' | b'K') => (&trimmed[..trimmed.len() - 1], 10u32),
        Some(b'm' | b'M') => (&trimmed[..trimmed.len() - 1], 20),
        Some(b'g' | b'G') => (&trimmed[..trimmed.len() - 1], 30),
        Some(b't' | b'T') => (&trimmed[..trimmed.len() - 1], 40),
        Some(b'p' | b'P') => (&trimmed[..trimmed.len() - 1], 50),
        Some(b'e' | b'E') => (&trimmed[..trimmed.len() - 1], 60),
        _ => (trimmed, 0),
    };
    let value: u64 = digits
        .parse()
        .map_err(|_| format!("\"{text}\" is not a valid value for a quota."))?;
    value
        .checked_shl(shift)
        .ok_or_else(|| format!("\"{text}\" is not a valid value for a quota."))
}

fn report<R: Rpc>(names: &mut Names<'_, R>) -> Result<String, HdfsError> {
    let stats: GetFsStatsResponseProto = request(names, "getFsStats", &GetFsStatusRequestProto {})?;
    let live = datanodes(names, DatanodeReportTypeProto::Live)?;
    let dead = datanodes(names, DatanodeReportTypeProto::Dead)?;
    let mut text = format!(
        "Configured Capacity: {cap}\nDFS Used: {used}\nDFS Remaining: {remaining}\nUnder replicated blocks: {under}\nBlocks with corrupt replicas: {corrupt}\nMissing blocks: {missing}\n\nLive datanodes ({live_n}):\n",
        cap = stats.capacity,
        used = stats.used,
        remaining = stats.remaining,
        under = stats.under_replicated,
        corrupt = stats.corrupt_blocks,
        missing = stats.missing_blocks,
        live_n = live.len(),
    );
    for node in &live {
        text.push_str(&node_line(node));
    }
    text.push_str(&format!("\nDead datanodes ({}):\n", dead.len()));
    for node in &dead {
        text.push_str(&node_line(node));
    }
    Ok(text)
}

/// Live DataNodes with the capacity figures the balancer uses.
pub fn live_balancer_nodes<R: Rpc>(
    names: &mut Names<'_, R>,
) -> Result<Vec<crate::balancer::BalancerNode>, HdfsError> {
    let live = datanodes(names, DatanodeReportTypeProto::Live)?;
    Ok(live
        .into_iter()
        .map(|node| crate::balancer::BalancerNode {
            uuid: node.id.datanode_uuid,
            ip: node.id.ip_addr,
            host: node.id.host_name,
            xfer_port: node.id.xfer_port,
            ipc_port: node.id.ipc_port,
            rack: node.location.unwrap_or_else(|| "/default-rack".to_string()),
            capacity: node.capacity.unwrap_or(0),
            used: node.dfs_used.unwrap_or(0),
        })
        .collect())
}

/// `NamenodeProtocol.isUpgradeFinalized`.
pub fn upgrade_finalized<R: Rpc>(names: &mut Names<'_, R>) -> Result<bool, HdfsError> {
    let response: hdfs_proto::vendor::hadoop::hdfs::namenode::IsUpgradeFinalizedResponseProto =
        request(
            names,
            "isUpgradeFinalized",
            &hdfs_proto::vendor::hadoop::hdfs::namenode::IsUpgradeFinalizedRequestProto {},
        )?;
    Ok(response.is_upgrade_finalized)
}

/// Block pool id from `versionRequest`.
pub fn block_pool_id<R: Rpc>(names: &mut Names<'_, R>) -> Result<String, HdfsError> {
    let response: hdfs_proto::vendor::hadoop::hdfs::VersionResponseProto = request(
        names,
        "versionRequest",
        &hdfs_proto::vendor::hadoop::hdfs::VersionRequestProto {},
    )?;
    Ok(response.info.block_pool_id)
}

fn datanodes<R: Rpc>(
    names: &mut Names<'_, R>,
    kind: DatanodeReportTypeProto,
) -> Result<Vec<hdfs_proto::vendor::hadoop::hdfs::DatanodeInfoProto>, HdfsError> {
    let response: GetDatanodeReportResponseProto = request(
        names,
        "getDatanodeReport",
        &GetDatanodeReportRequestProto {
            r#type: kind as i32,
        },
    )?;
    Ok(response.di)
}

fn node_line(node: &hdfs_proto::vendor::hadoop::hdfs::DatanodeInfoProto) -> String {
    format!(
        "Name: {ip}:{port} ({host})\nDecommission Status: {state}\nConfigured Capacity: {cap}\nDFS Used: {used}\nDFS Remaining: {remaining}\n",
        ip = node.id.ip_addr,
        port = node.id.xfer_port,
        host = node.id.host_name,
        state = admin_state(node.admin_state.unwrap_or(0)),
        cap = node.capacity.unwrap_or(0),
        used = node.dfs_used.unwrap_or(0),
        remaining = node.remaining.unwrap_or(0),
    )
}

fn admin_state(value: i32) -> &'static str {
    match datanode_info_proto::AdminState::try_from(value) {
        Ok(datanode_info_proto::AdminState::Normal) => "Normal",
        Ok(datanode_info_proto::AdminState::DecommissionInprogress) => "Decommission in progress",
        Ok(datanode_info_proto::AdminState::Decommissioned) => "Decommissioned",
        Ok(datanode_info_proto::AdminState::EnteringMaintenance) => "Entering maintenance",
        Ok(datanode_info_proto::AdminState::InMaintenance) => "In maintenance",
        Err(_) => "Unknown",
    }
}

fn safemode<R: Rpc>(names: &mut Names<'_, R>, mode: SafeMode) -> Result<String, HdfsError> {
    let action = match mode {
        SafeMode::Leave => SafeModeActionProto::SafemodeLeave,
        SafeMode::Enter => SafeModeActionProto::SafemodeEnter,
        SafeMode::Get => SafeModeActionProto::SafemodeGet,
    };
    let response: SetSafeModeResponseProto = request(
        names,
        "setSafeMode",
        &SetSafeModeRequestProto {
            action: action as i32,
            checked: Some(false),
        },
    )?;
    let word = if response.result { "ON" } else { "OFF" };
    Ok(format!("Safe mode is {word}\n"))
}

/// Stdout text from a successful roll, plus probe warnings for stderr.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RollReport {
    pub text: String,
    pub warnings: Vec<String>,
}

/// A failed roll. Probe warnings are kept so stderr still names a silent standby.
#[derive(Debug)]
pub struct RollFailure {
    pub error: HdfsError,
    pub warnings: Vec<String>,
}

impl std::fmt::Display for RollFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.error)
    }
}

/// Probe each NameNode, roll the one that answers `ACTIVE`, and keep going
/// when another NameNode does not answer.
pub fn roll_edits_report<R: Rpc>(names: &mut Names<'_, R>) -> Result<RollReport, RollFailure> {
    let selected = names.nameservice;
    let mut warnings = Vec::new();
    let mut active = None;
    let mut standalone = None;
    for index in 0..names.peers.len() {
        if !in_nameservice(&names.peers[index].nameservice, selected) {
            continue;
        }
        let id = names.peers[index].id.clone();
        match ha_state(&mut names.peers[index]) {
            Ok(HaServiceStateProto::Active) if active.is_none() => active = Some(index),
            Ok(_) => {}
            Err(err) if service_failed(&err) && standalone.is_none() => standalone = Some(index),
            Err(err) if silent_probe(&err) => {
                warnings.push(format!("{id} did not answer; skipping a silent standby"))
            }
            Err(_) => {}
        }
    }
    let Some(index) = active.or(standalone) else {
        return Err(fail(
            HdfsError::Protocol("no active namenode".into()),
            warnings,
        ));
    };
    let response: RollEditsResponseProto = match call_peer(
        &mut names.peers[index],
        "rollEdits",
        &RollEditsRequestProto {},
    ) {
        Ok(response) => response,
        Err(error) => return Err(fail(error, warnings)),
    };
    if response.new_segment_tx_id == 0 {
        return Err(fail(
            HdfsError::Protocol("rollEdits did not return a segment txid".into()),
            warnings,
        ));
    }
    Ok(RollReport {
        text: format!(
            "Successfully rolled edit logs.\nNew segment starts at txid {}\n",
            response.new_segment_tx_id
        ),
        warnings,
    })
}

fn ha_state<R: Rpc>(peer: &mut Peer<R>) -> Result<HaServiceStateProto, HdfsError> {
    let response: HaServiceStateResponseProto =
        call_peer(peer, "getHAServiceState", &HaServiceStateRequestProto {})?;
    HaServiceStateProto::try_from(response.state)
        .map_err(|_| HdfsError::Protocol(format!("ha state {}", response.state)))
}

fn call_peer<R, M>(peer: &mut Peer<R>, method: &str, message: &impl Message) -> Result<M, HdfsError>
where
    R: Rpc,
    M: Message + Default,
{
    let body = peer.rpc.call(method, &message.encode_to_vec())?;
    M::decode(body.as_slice()).map_err(|err| HdfsError::Protocol(err.to_string()))
}

fn fail(error: HdfsError, warnings: Vec<String>) -> RollFailure {
    RollFailure { error, warnings }
}

fn silent_probe(err: &HdfsError) -> bool {
    matches!(err, HdfsError::Unanswered(_))
}

fn service_failed(err: &HdfsError) -> bool {
    matches!(err, HdfsError::Remote { class, .. } if class.ends_with("ServiceFailedException"))
}

/// NameNodes `dfsadmin -rollEdits` may contact.
///
/// The nameservice comes from `dfs.nameservices` and
/// `dfs.ha.namenodes.<ns>`. `fs.defaultFS` selects one when several are
/// configured. A peer of a different nameservice is not a target.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RollTarget {
    pub nameservice: String,
    pub namenode_id: String,
    pub address: String,
}

pub fn roll_edits_targets(
    fs_default_fs: &str,
    namenode_rpc_address: &str,
    extra: &BTreeMap<String, String>,
) -> Result<Vec<RollTarget>, HdfsError> {
    let services = extra
        .get("dfs.nameservices")
        .map(|value| csv(value))
        .unwrap_or_default();
    let named = named_nameservice(fs_default_fs, &services);
    if let Some(nameservice) = named {
        let targets = nameservice_targets(&nameservice, extra);
        if targets.is_empty() {
            return Err(HdfsError::InvalidArgument(format!(
                "no namenode address for {nameservice}"
            )));
        }
        return Ok(targets);
    }
    if let Some(authority) = hdfs_authority(fs_default_fs) {
        return Ok(vec![RollTarget {
            nameservice: String::new(),
            namenode_id: String::new(),
            address: with_port(&authority),
        }]);
    }
    if !services.is_empty() {
        return Err(HdfsError::InvalidArgument(
            "fs.defaultFS does not name the configured nameservice".into(),
        ));
    }
    single_namenode(fs_default_fs, namenode_rpc_address)
}

fn single_namenode(
    fs_default_fs: &str,
    namenode_rpc_address: &str,
) -> Result<Vec<RollTarget>, HdfsError> {
    let address = if !namenode_rpc_address.is_empty() {
        namenode_rpc_address.to_string()
    } else if let Some(authority) = hdfs_authority(fs_default_fs) {
        with_port(&authority)
    } else {
        return Err(HdfsError::InvalidArgument("no namenode address".into()));
    };
    Ok(vec![RollTarget {
        nameservice: String::new(),
        namenode_id: String::new(),
        address,
    }])
}

fn nameservice_targets(nameservice: &str, extra: &BTreeMap<String, String>) -> Vec<RollTarget> {
    let Some(ids) = extra.get(&format!("dfs.ha.namenodes.{nameservice}")) else {
        return Vec::new();
    };
    let mut targets = Vec::new();
    for id in csv(ids) {
        let key = format!("dfs.namenode.rpc-address.{nameservice}.{id}");
        let Some(address) = extra.get(&key).filter(|address| !address.is_empty()) else {
            continue;
        };
        targets.push(RollTarget {
            nameservice: nameservice.to_string(),
            namenode_id: id,
            address: address.clone(),
        });
    }
    targets
}

fn named_nameservice(fs_default_fs: &str, services: &[String]) -> Option<String> {
    let authority = hdfs_authority(fs_default_fs)?;
    if has_port(&authority) {
        return None;
    }
    services
        .iter()
        .find(|service| service.as_str() == authority)
        .cloned()
}

fn hdfs_authority(fs_default_fs: &str) -> Option<String> {
    let rest = fs_default_fs.strip_prefix("hdfs://")?;
    let authority = rest.split('/').next().unwrap_or("");
    if authority.is_empty() {
        None
    } else {
        Some(authority.to_string())
    }
}

fn has_port(authority: &str) -> bool {
    matches!(
        authority.rsplit_once(':'),
        Some((_, port)) if !port.is_empty() && port.bytes().all(|byte| byte.is_ascii_digit())
    )
}

fn with_port(authority: &str) -> String {
    if has_port(authority) {
        authority.to_string()
    } else {
        format!("{authority}:8020")
    }
}

fn csv(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(str::to_string)
        .collect()
}
