use hdfs_proto::vendor::hadoop::hdfs::{
    datanode_info_proto, DatanodeReportTypeProto, GetDatanodeReportRequestProto,
    GetDatanodeReportResponseProto, GetFsStatsResponseProto, GetFsStatusRequestProto,
    RollEditsRequestProto, RollEditsResponseProto, SafeModeActionProto, SetSafeModeRequestProto,
    SetSafeModeResponseProto,
};
use hdfs_proto::HdfsError;

use crate::rpc::{request, Names, Rpc};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SafeMode {
    Get,
    Enter,
    Leave,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdminAction {
    Report,
    Safemode(SafeMode),
    RollEdits,
}

pub fn admin_text<R: Rpc>(
    names: &mut Names<'_, R>,
    action: AdminAction,
) -> Result<String, HdfsError> {
    match action {
        AdminAction::Report => report(names),
        AdminAction::Safemode(mode) => safemode(names, mode),
        AdminAction::RollEdits => roll_edits(names),
    }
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

fn roll_edits<R: Rpc>(names: &mut Names<'_, R>) -> Result<String, HdfsError> {
    let response: RollEditsResponseProto = request(names, "rollEdits", &RollEditsRequestProto {})?;
    Ok(format!(
        "Successfully rolled edit logs.\nNew segment starts at txid {}\n",
        response.new_segment_tx_id
    ))
}
