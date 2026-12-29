use std::collections::BTreeMap;
use std::thread;
use std::time::Duration;

use hdfs_proto::vendor::hadoop::common::HaServiceStateProto;
use hdfs_proto::vendor::hadoop::hdfs::{
    datanode_info_proto, DatanodeInfoProto, DatanodeReportTypeProto, GetDatanodeReportRequestProto,
    GetDatanodeReportResponseProto, GetFsStatsResponseProto, GetFsStatusRequestProto,
    HaServiceStateRequestProto, HaServiceStateResponseProto, RefreshNodesRequestProto,
    RefreshNodesResponseProto, RollEditsRequestProto, RollEditsResponseProto, SafeModeActionProto,
    SaveNamespaceRequestProto, SaveNamespaceResponseProto, SetQuotaRequestProto,
    SetQuotaResponseProto, SetSafeModeRequestProto, SetSafeModeResponseProto, StorageTypeProto,
};
use hdfs_proto::HdfsError;
use prost::Message;

use crate::rpc::{in_nameservice, request, Names, Peer, Rpc};

/// Hadoop `DFSAdmin` waits this long between `SAFEMODE_GET` polls.
const SAFEMODE_WAIT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SafeMode {
    Get,
    Enter,
    Leave,
    Wait,
    ForceExit,
}

/// `dfsadmin -report` DataNode filters. All false means list every type,
/// matching Hadoop `DFSAdmin.report`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReportFilter {
    pub live: bool,
    pub dead: bool,
    pub decommissioning: bool,
    pub entering_maintenance: bool,
    pub in_maintenance: bool,
}

impl ReportFilter {
    #[must_use]
    pub fn list_all(self) -> bool {
        !self.live
            && !self.dead
            && !self.decommissioning
            && !self.entering_maintenance
            && !self.in_maintenance
    }
}

/// `HdfsConstants.QUOTA_DONT_SET`.
pub const QUOTA_DONT_SET: u64 = i64::MAX as u64;
/// `HdfsConstants.QUOTA_RESET` as protobuf `uint64` bits.
pub const QUOTA_RESET: u64 = u64::MAX;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdminAction {
    Report(ReportFilter),
    Safemode(SafeMode),
    RollEdits,
    RefreshNodes,
    SaveNamespace {
        time_window: u64,
        tx_gap: u64,
        before_shutdown: bool,
    },
    PrintTopology,
    Help,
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
    AllowSnapshot {
        path: String,
    },
    DisallowSnapshot {
        path: String,
    },
    ListOpenFiles {
        blocking_decommission: bool,
        path: Option<String>,
    },
    MetaSave {
        filename: String,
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
        AdminAction::Report(filter) => report(names, filter),
        AdminAction::Safemode(mode) => safemode(names, mode),
        AdminAction::RollEdits => roll_edits_report(names)
            .map(|report| report.text)
            .map_err(|failure| failure.error),
        AdminAction::RefreshNodes => refresh_nodes(names),
        AdminAction::SaveNamespace {
            time_window,
            tx_gap,
            before_shutdown,
        } => save_namespace(names, time_window, tx_gap, before_shutdown),
        AdminAction::PrintTopology => print_topology(names),
        AdminAction::Help => Ok(dfsadmin_usage()),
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
        AdminAction::AllowSnapshot { path } => {
            crate::fsops::allow_snapshot(names, &path)?;
            Ok(format!("Allowing snapshot on {path} succeeded\n"))
        }
        AdminAction::DisallowSnapshot { path } => {
            crate::fsops::disallow_snapshot(names, &path)?;
            Ok(format!("Disallowing snapshot on {path} succeeded\n"))
        }
        AdminAction::ListOpenFiles {
            blocking_decommission,
            path,
        } => list_open_files_report(names, blocking_decommission, path.as_deref()),
        AdminAction::MetaSave { filename } => {
            let _: hdfs_proto::vendor::hadoop::hdfs::MetaSaveResponseProto = request(
                names,
                "metaSave",
                &hdfs_proto::vendor::hadoop::hdfs::MetaSaveRequestProto {
                    filename: filename.clone(),
                },
            )?;
            Ok(format!(
                "Created metasave file {filename} in the log directory of namenode\n"
            ))
        }
    }
}

/// Hadoop 3.5.0 `dfsadmin` usage for commands this client implements.
#[must_use]
pub fn dfsadmin_usage() -> String {
    "usage: hdfs dfsadmin -report [-live] [-dead] [-decommissioning] [-enteringmaintenance] [-inmaintenance] | -safemode get|enter|leave|wait|forceExit | -saveNamespace [-beforeShutdown] [-timeWindow <seconds>] [-txGap <n>] | -rollEdits | -refreshNodes | -printTopology | -setQuota <quota> <dirname>... | -clrQuota <dirname>... | -setSpaceQuota <quota> [-storageType <type>] <dirname>... | -clrSpaceQuota [-storageType <type>] <dirname>... | -setBalancerBandwidth <bandwidth> | -getBalancerBandwidth <datanode> | -refreshNamenodes <datanode> | -deleteBlockPool <datanode> <bpid> [force] | -shutdownDatanode <datanode> [upgrade] | -evictWriters <datanode> | -getDatanodeInfo <datanode> | -triggerBlockReport [-incremental] <datanode> [-namenode <nn>] | -reconfig datanode|namenode <addr> start|status|properties | -refreshServiceAcl | -refreshUserToGroupsMappings | -refreshSuperUserGroupsConfiguration | -refreshCallQueue | -refresh <host:ipc_port> <identifier> [arg...] | -listOpenFiles [-blockingDecommission] [-path <path>] | -metasave <filename> | -fetchImage <local_dir>\n".into()
}

fn list_open_files_report<R: Rpc>(
    names: &mut Names<'_, R>,
    blocking_decommission: bool,
    path: Option<&str>,
) -> Result<String, HdfsError> {
    let types = if blocking_decommission {
        vec![hdfs_proto::vendor::hadoop::hdfs::OpenFilesTypeProto::BlockingDecommission as i32]
    } else {
        vec![hdfs_proto::vendor::hadoop::hdfs::OpenFilesTypeProto::AllOpenFiles as i32]
    };
    let mut prev_id = 0i64;
    let mut out = String::from("Client Host\tClient Name\tOpen File Path\n");
    loop {
        let resp: hdfs_proto::vendor::hadoop::hdfs::ListOpenFilesResponseProto = request(
            names,
            "listOpenFiles",
            &hdfs_proto::vendor::hadoop::hdfs::ListOpenFilesRequestProto {
                id: prev_id,
                types: types.clone(),
                path: path.map(str::to_string),
            },
        )?;
        for entry in &resp.entries {
            out.push_str(&format!(
                "{}\t{}\t{}\n",
                entry.client_machine, entry.client_name, entry.path
            ));
            prev_id = entry.id;
        }
        if !resp.has_more || resp.entries.is_empty() {
            break;
        }
    }
    Ok(out)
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

fn report<R: Rpc>(names: &mut Names<'_, R>, filter: ReportFilter) -> Result<String, HdfsError> {
    let stats: GetFsStatsResponseProto = request(names, "getFsStats", &GetFsStatusRequestProto {})?;
    let present = stats.used.saturating_add(stats.remaining);
    let used_pct = if present == 0 {
        0.0
    } else {
        stats.used as f64 / present as f64
    };
    let mut text = String::new();
    if safemode_on(names)? {
        text.push_str("Safe mode is ON\n");
        if stats.blocks_in_future.unwrap_or(0) > 0 {
            let bytes = stats.blocks_in_future.unwrap_or(0);
            text.push_str("\nWARNING: \n");
            text.push_str("Name node has detected blocks with generation stamps in future.\n");
            text.push_str(&format!(
                "Forcing exit from safemode will cause {bytes} byte(s) to be deleted.\n"
            ));
            text.push_str(
                "If you are sure that the NameNode was started with the correct metadata files then you may proceed with '-safemode forceExit'\n\n",
            );
        }
    }
    text.push_str(&format!(
        "Configured Capacity: {cap} ({cap_h})\nPresent Capacity: {present} ({present_h})\nDFS Remaining: {remaining} ({remaining_h})\nDFS Used: {used} ({used_h})\nDFS Used%: {pct}\n",
        cap = stats.capacity,
        cap_h = byte_desc(stats.capacity),
        present_h = byte_desc(present),
        remaining = stats.remaining,
        remaining_h = byte_desc(stats.remaining),
        used = stats.used,
        used_h = byte_desc(stats.used),
        pct = format_percent(used_pct),
    ));
    text.push_str("Replicated Blocks:\n");
    text.push_str(&format!(
        "\tUnder replicated blocks: {}\n",
        stats.under_replicated
    ));
    text.push_str(&format!(
        "\tBlocks with corrupt replicas: {}\n",
        stats.corrupt_blocks
    ));
    text.push_str(&format!("\tMissing blocks: {}\n", stats.missing_blocks));
    text.push_str(&format!(
        "\tMissing blocks (with replication factor 1): {}\n",
        stats.missing_repl_one_blocks.unwrap_or(0)
    ));
    text.push_str(&format!(
        "\tPending deletion blocks: {}\n",
        stats.pending_deletion_blocks.unwrap_or(0)
    ));
    text.push('\n');
    text.push_str("-------------------------------------------------\n");

    let list_all = filter.list_all();
    if list_all || filter.live {
        append_node_section(
            &mut text,
            "Live",
            &datanodes(names, DatanodeReportTypeProto::Live)?,
            filter.live,
        );
    }
    if list_all || filter.dead {
        append_node_section(
            &mut text,
            "Dead",
            &datanodes(names, DatanodeReportTypeProto::Dead)?,
            filter.dead,
        );
    }
    if list_all || filter.decommissioning {
        append_node_section(
            &mut text,
            "Decommissioning",
            &datanodes(names, DatanodeReportTypeProto::Decommissioning)?,
            filter.decommissioning,
        );
    }
    if list_all || filter.entering_maintenance {
        append_node_section(
            &mut text,
            "Entering maintenance",
            &datanodes(names, DatanodeReportTypeProto::EnteringMaintenance)?,
            filter.entering_maintenance,
        );
    }
    if list_all || filter.in_maintenance {
        append_node_section(
            &mut text,
            "In maintenance",
            &datanodes(names, DatanodeReportTypeProto::InMaintenance)?,
            filter.in_maintenance,
        );
    }
    Ok(text)
}

fn append_node_section(text: &mut String, label: &str, nodes: &[DatanodeInfoProto], listed: bool) {
    if !nodes.is_empty() || listed {
        text.push_str(&format!("{label} datanodes ({}):\n\n", nodes.len()));
    }
    for node in nodes {
        text.push_str(&node_line(node));
        text.push('\n');
    }
}

fn safemode_on<R: Rpc>(names: &mut Names<'_, R>) -> Result<bool, HdfsError> {
    let response: SetSafeModeResponseProto = request(
        names,
        "setSafeMode",
        &SetSafeModeRequestProto {
            action: SafeModeActionProto::SafemodeGet as i32,
            checked: Some(false),
        },
    )?;
    Ok(response.result)
}

/// Hadoop `StringUtils.byteDesc`.
fn byte_desc(n: u64) -> String {
    const UNITS: [(u64, &str); 6] = [
        (1 << 60, "EB"),
        (1 << 50, "PB"),
        (1 << 40, "TB"),
        (1 << 30, "GB"),
        (1 << 20, "MB"),
        (1 << 10, "KB"),
    ];
    if n < 1024 {
        return format!("{n} B");
    }
    for (unit, suffix) in UNITS {
        if n >= unit {
            return format!("{:.2} {suffix}", n as f64 / unit as f64);
        }
    }
    format!("{n} B")
}

fn format_percent(value: f64) -> String {
    format!("{:.2}%", value * 100.0)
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

fn node_line(node: &DatanodeInfoProto) -> String {
    let cap = node.capacity.unwrap_or(0);
    let used = node.dfs_used.unwrap_or(0);
    let remaining = node.remaining.unwrap_or(0);
    let non_dfs = node.non_dfs_used.unwrap_or(0);
    let cache_cap = node.cache_capacity.unwrap_or(0);
    let cache_used = node.cache_used.unwrap_or(0);
    let cache_remaining = cache_cap.saturating_sub(cache_used);
    let used_pct = percent_of(used, cap);
    let remaining_pct = percent_of(remaining, cap);
    let cache_used_pct = percent_of(cache_used, cache_cap);
    let cache_remaining_pct = percent_of(cache_remaining, cache_cap);
    let name = format!("{}:{}", node.id.ip_addr, node.id.xfer_port);
    let mut text = format!("Name: {name}");
    if !node.id.host_name.is_empty() && node.id.host_name != node.id.ip_addr {
        text.push_str(&format!(" ({})", node.id.host_name));
    }
    text.push('\n');
    text.push_str(&format!("Hostname: {}\n", node.id.host_name));
    if let Some(location) = node.location.as_deref() {
        if !location.is_empty() && location != "/default-rack" {
            text.push_str(&format!("Rack: {location}\n"));
        }
    }
    if let Some(domain) = node.upgrade_domain.as_deref() {
        if !domain.is_empty() {
            text.push_str(&format!("Upgrade domain: {domain}\n"));
        }
    }
    text.push_str(&format!(
        "Decommission Status : {}\nConfigured Capacity: {cap} ({cap_h})\nDFS Used: {used} ({used_h})\nNon DFS Used: {non_dfs} ({non_h})\nDFS Remaining: {remaining} ({remaining_h})\nDFS Used%: {used_pct}\nDFS Remaining%: {remaining_pct}\nConfigured Cache Capacity: {cache_cap} ({cache_h})\nCache Used: {cache_used} ({cache_used_h})\nCache Remaining: {cache_remaining} ({cache_rem_h})\nCache Used%: {cache_used_pct}\nCache Remaining%: {cache_remaining_pct}\nXceivers: {xceivers}\nLast contact: {contact}\nLast Block Report: {report}\nNum of Blocks: {blocks}\n",
        admin_state(node.admin_state.unwrap_or(0)),
        cap_h = byte_desc(cap),
        used_h = byte_desc(used),
        non_h = byte_desc(non_dfs),
        remaining_h = byte_desc(remaining),
        cache_h = byte_desc(cache_cap),
        cache_used_h = byte_desc(cache_used),
        cache_rem_h = byte_desc(cache_remaining),
        xceivers = node.xceiver_count.unwrap_or(0),
        contact = stamp(node.last_update.unwrap_or(0)),
        report = stamp(node.last_block_report_time.unwrap_or(0)),
        blocks = node.num_blocks.unwrap_or(0),
    ));
    text
}

fn percent_of(part: u64, whole: u64) -> String {
    if whole == 0 {
        "0.00%".into()
    } else {
        format_percent(part as f64 / whole as f64)
    }
}

fn stamp(ms: u64) -> String {
    if ms == 0 {
        "Never".into()
    } else {
        ms.to_string()
    }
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
        SafeMode::Get | SafeMode::Wait => SafeModeActionProto::SafemodeGet,
        SafeMode::ForceExit => SafeModeActionProto::SafemodeForceExit,
    };
    let peers = nameservice_peer_indexes(names);
    let ha = peers.len() > 1;
    let mut text = String::new();
    for index in peers {
        let mut on = set_safe_mode_peer(&mut names.peers[index], action)?;
        if mode == SafeMode::Wait {
            while on {
                thread::sleep(SAFEMODE_WAIT);
                on = set_safe_mode_peer(&mut names.peers[index], SafeModeActionProto::SafemodeGet)?;
            }
        }
        let word = if on { "ON" } else { "OFF" };
        if ha {
            text.push_str(&format!(
                "Safe mode is {word} in {}\n",
                names.peers[index].id
            ));
        } else {
            text.push_str(&format!("Safe mode is {word}\n"));
        }
    }
    Ok(text)
}

fn set_safe_mode_peer<R: Rpc>(
    peer: &mut Peer<R>,
    action: SafeModeActionProto,
) -> Result<bool, HdfsError> {
    let response: SetSafeModeResponseProto = call_peer(
        peer,
        "setSafeMode",
        &SetSafeModeRequestProto {
            action: action as i32,
            checked: Some(false),
        },
    )?;
    Ok(response.result)
}

fn refresh_nodes<R: Rpc>(names: &mut Names<'_, R>) -> Result<String, HdfsError> {
    let peers = nameservice_peer_indexes(names);
    let ha = peers.len() > 1;
    let mut text = String::new();
    let mut errors = Vec::new();
    for index in peers {
        let id = names.peers[index].id.clone();
        match call_peer::<_, RefreshNodesResponseProto>(
            &mut names.peers[index],
            "refreshNodes",
            &RefreshNodesRequestProto {},
        ) {
            Ok(_) if ha => text.push_str(&format!("Refresh nodes successful for {id}\n")),
            Ok(_) => text.push_str("Refresh nodes successful\n"),
            Err(err) if ha && is_standby(&err) => {}
            Err(err) => {
                errors.push(format!("Refresh nodes failed for {id}: {err}"));
            }
        }
    }
    if !errors.is_empty() {
        return Err(HdfsError::Protocol(errors.join("; ")));
    }
    if text.is_empty() {
        return Err(HdfsError::Protocol("no active namenode".into()));
    }
    Ok(text)
}

fn save_namespace<R: Rpc>(
    names: &mut Names<'_, R>,
    time_window: u64,
    tx_gap: u64,
    before_shutdown: bool,
) -> Result<String, HdfsError> {
    let peers = nameservice_peer_indexes(names);
    let ha = peers.len() > 1;
    let mut text = String::new();
    if before_shutdown {
        text.push_str(&format!(
            "Do checkpoint if necessary before stopping namenode. The time window is {time_window} seconds, and the transaction gap is {tx_gap}\n"
        ));
    }
    let mut errors = Vec::new();
    for index in peers {
        let id = names.peers[index].id.clone();
        match call_peer::<_, SaveNamespaceResponseProto>(
            &mut names.peers[index],
            "saveNamespace",
            &SaveNamespaceRequestProto {
                time_window: Some(time_window),
                tx_gap: Some(tx_gap),
            },
        ) {
            Ok(response) => {
                let saved = response.saved.unwrap_or(true);
                if ha {
                    if saved {
                        text.push_str(&format!("Save namespace successful for {id}\n"));
                    } else {
                        text.push_str(&format!("No extra checkpoint has been made for {id}\n"));
                    }
                } else if saved {
                    text.push_str("Save namespace successful\n");
                } else {
                    text.push_str("No extra checkpoint has been made\n");
                }
            }
            Err(err) if ha && is_standby(&err) => {}
            Err(err) => errors.push(format!("Save namespace failed for {id}: {err}")),
        }
    }
    if !errors.is_empty() {
        return Err(HdfsError::Protocol(errors.join("; ")));
    }
    Ok(text)
}

fn print_topology<R: Rpc>(names: &mut Names<'_, R>) -> Result<String, HdfsError> {
    let nodes = datanodes(names, DatanodeReportTypeProto::All)?;
    let mut racks: BTreeMap<String, BTreeMap<String, (String, String)>> = BTreeMap::new();
    for node in nodes {
        let location = node
            .location
            .clone()
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "/default-rack".into());
        let name = format!("{}:{}", node.id.ip_addr, node.id.xfer_port);
        let host = node.id.host_name.clone();
        let state = topology_state(node.admin_state.unwrap_or(0));
        racks
            .entry(location)
            .or_default()
            .insert(name, (host, state));
    }
    let mut text = String::new();
    for (rack, nodes) in racks {
        text.push_str(&format!("Rack: {rack}\n"));
        for (name, (host, state)) in nodes {
            text.push_str(&format!("  {name}"));
            if !host.is_empty() {
                text.push_str(&format!(" ({host})"));
            }
            text.push_str(&format!(" {state}\n"));
        }
        text.push('\n');
    }
    Ok(text)
}

fn topology_state(value: i32) -> String {
    match datanode_info_proto::AdminState::try_from(value) {
        Ok(datanode_info_proto::AdminState::Normal) => "Normal".into(),
        Ok(datanode_info_proto::AdminState::DecommissionInprogress) => {
            "DecommissionInProgress".into()
        }
        Ok(datanode_info_proto::AdminState::Decommissioned) => "Decommissioned".into(),
        Ok(datanode_info_proto::AdminState::EnteringMaintenance) => "EnteringMaintenance".into(),
        Ok(datanode_info_proto::AdminState::InMaintenance) => "InMaintenance".into(),
        Err(_) => "Unknown".into(),
    }
}

fn nameservice_peer_indexes<R>(names: &Names<'_, R>) -> Vec<usize> {
    names
        .peers
        .iter()
        .enumerate()
        .filter(|(_, peer)| in_nameservice(&peer.nameservice, names.nameservice))
        .map(|(index, _)| index)
        .collect()
}

fn is_standby(err: &HdfsError) -> bool {
    matches!(err, HdfsError::Remote { class, .. } if class.ends_with("StandbyException"))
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
