//! Live DataNode identity and actor state for `/jmx` `DataNodeInfo`.
//!
//! Hadoop registers `Hadoop:service=DataNode,name=DataNodeInfo` from
//! `DataNodeMXBean`. The overview page reads that bean.

use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::messages::{HaRole, Registration};
use crate::metrics::DnMetrics;
use crate::replica::ReplicaSet;

/// Hadoop `ipc.maximum.data.length` default.
pub const MAX_DATA_LENGTH: u64 = 128 * 1024 * 1024;

/// Process-wide DataNodeInfo fields. Cheap to clone.
#[derive(Debug, Clone)]
pub struct DnStatus {
    inner: Arc<Mutex<Inner>>,
}

#[derive(Debug, Clone)]
struct Inner {
    hostname: String,
    data_port: u32,
    http_port: u32,
    ipc_port: u32,
    cluster_id: String,
    started_ms: u64,
    volume_dir: String,
    reserved: u64,
    actors: Vec<ActorRow>,
}

#[derive(Debug, Clone)]
struct ActorRow {
    rpc_address: String,
    namenode_host: String,
    ha_state: String,
    block_pool_id: String,
    actor_state: String,
    last_heartbeat_ms: u64,
    last_heartbeat_response_ms: u64,
    last_block_report_ms: u64,
    max_block_report_size: u64,
}

/// Snapshot used to render `DataNodeInfo` and the overview page.
#[derive(Debug, Clone)]
pub struct InfoView {
    pub hostname: String,
    pub data_port: u32,
    pub http_port: u32,
    pub ipc_port: u32,
    pub cluster_id: String,
    pub started_ms: u64,
    pub namenode_addresses: String,
    pub bp_service_actor_info: String,
    pub volume_info: String,
    pub xceiver_count: u32,
    pub active_transfer_threads: u32,
    pub xmits_in_progress: u32,
}

impl Default for DnStatus {
    fn default() -> Self {
        Self::new()
    }
}

impl DnStatus {
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                hostname: String::new(),
                data_port: 0,
                http_port: 0,
                ipc_port: 0,
                cluster_id: String::new(),
                started_ms: now_ms(),
                volume_dir: String::new(),
                reserved: 0,
                actors: Vec::new(),
            })),
        }
    }

    pub fn set_identity(&self, registration: &Registration, volume_dir: &str, reserved: u64) {
        let mut inner = self.lock();
        inner.hostname.clone_from(&registration.hostname);
        inner.data_port = registration.xfer_port;
        inner.http_port = registration.info_port;
        inner.ipc_port = registration.ipc_port;
        if !registration.cluster_id.is_empty() {
            inner.cluster_id.clone_from(&registration.cluster_id);
        }
        inner.volume_dir = volume_dir.to_string();
        inner.reserved = reserved;
    }

    pub fn set_cluster_id(&self, cluster_id: &str) {
        if cluster_id.is_empty() {
            return;
        }
        self.lock().cluster_id = cluster_id.to_string();
    }

    pub fn note_actor(&self, rpc_address: &str, actor_state: &str) {
        let mut inner = self.lock();
        let row = touch_actor(&mut inner.actors, rpc_address);
        row.actor_state = actor_state.to_string();
    }

    pub fn note_registration(&self, rpc_address: &str, block_pool_id: &str, cluster_id: &str) {
        let mut inner = self.lock();
        if !cluster_id.is_empty() {
            inner.cluster_id = cluster_id.to_string();
        }
        let row = touch_actor(&mut inner.actors, rpc_address);
        row.block_pool_id = block_pool_id.to_string();
        row.actor_state = "RUNNING".into();
    }

    pub fn note_ha_state(&self, rpc_address: &str, role: HaRole) {
        let mut inner = self.lock();
        let row = touch_actor(&mut inner.actors, rpc_address);
        row.ha_state = ha_state_name(role).to_string();
    }

    pub fn note_heartbeat_sent(&self, rpc_address: &str) {
        let mut inner = self.lock();
        let row = touch_actor(&mut inner.actors, rpc_address);
        row.last_heartbeat_ms = now_ms();
    }

    pub fn note_heartbeat_response(&self, rpc_address: &str, role: HaRole) {
        let mut inner = self.lock();
        let row = touch_actor(&mut inner.actors, rpc_address);
        row.last_heartbeat_response_ms = now_ms();
        row.ha_state = ha_state_name(role).to_string();
    }

    pub fn note_block_report(&self, rpc_address: &str, report_bytes: u64) {
        let mut inner = self.lock();
        let row = touch_actor(&mut inner.actors, rpc_address);
        row.last_block_report_ms = now_ms();
        if report_bytes > row.max_block_report_size {
            row.max_block_report_size = report_bytes;
        }
    }

    #[must_use]
    pub fn view(&self, metrics: &DnMetrics, replicas: Option<&ReplicaSet>) -> InfoView {
        let inner = self.lock();
        let stats = metrics.storage_view();
        let used = if let Some(replicas) = replicas {
            replicas.allocated_bytes()
        } else {
            stats.dfs_used
        };
        let blocks = if let Some(replicas) = replicas {
            replicas.heartbeat_block_count()
        } else {
            stats.blocks
        };
        let remaining = stats.remaining;
        let volume_dir = if inner.volume_dir.is_empty() {
            "data".to_string()
        } else {
            inner.volume_dir.clone()
        };
        let volume_info = format!(
            "{{\"{dir}\":{{\"usedSpace\":{used},\"freeSpace\":{free},\"reservedSpace\":{reserved},\"reservedSpaceForReplicas\":{reserved_for_replicas},\"numBlocks\":{blocks},\"storageType\":\"DISK\"}}}}",
            dir = json_escape(&volume_dir),
            used = used,
            free = remaining,
            reserved = inner.reserved,
            reserved_for_replicas = replicas
                .map(|r| r.storage().disk_space().reserved_for_replicas())
                .unwrap_or(0),
            blocks = blocks,
        );
        let mut namenode_addresses = String::from("{");
        let mut actors = String::from("[");
        let now = now_ms();
        for (index, row) in inner.actors.iter().enumerate() {
            if index > 0 {
                namenode_addresses.push(',');
                actors.push(',');
            }
            namenode_addresses.push_str(&format!(
                "\"{}\":\"{}\"",
                json_escape(&row.namenode_host),
                json_escape(&row.block_pool_id)
            ));
            actors.push_str(&format!(
                concat!(
                    "{{\"NamenodeAddress\":\"{addr}\",",
                    "\"NamenodeHaState\":\"{ha}\",",
                    "\"BlockPoolID\":\"{pool}\",",
                    "\"ActorState\":\"{actor}\",",
                    "\"LastHeartbeat\":\"{hb}\",",
                    "\"LastHeartbeatResponseTime\":\"{hbr}\",",
                    "\"LastBlockReport\":\"{br}\",",
                    "\"maxBlockReportSize\":\"{max_br}\",",
                    "\"maxDataLength\":\"{max_data}\",",
                    "\"isSlownode\":\"false\"}}"
                ),
                addr = json_escape(&row.rpc_address),
                ha = json_escape(if row.ha_state.is_empty() {
                    "Unknown"
                } else {
                    &row.ha_state
                }),
                pool = json_escape(&row.block_pool_id),
                actor = json_escape(if row.actor_state.is_empty() {
                    "CONNECTING"
                } else {
                    &row.actor_state
                }),
                hb = seconds_since(now, row.last_heartbeat_ms),
                hbr = seconds_since(now, row.last_heartbeat_response_ms),
                br = seconds_since(now, row.last_block_report_ms),
                max_br = row.max_block_report_size,
                max_data = MAX_DATA_LENGTH,
            ));
        }
        namenode_addresses.push('}');
        actors.push(']');
        let xceivers = metrics.xceiver_count();
        InfoView {
            hostname: inner.hostname.clone(),
            data_port: inner.data_port,
            http_port: inner.http_port,
            ipc_port: inner.ipc_port,
            cluster_id: inner.cluster_id.clone(),
            started_ms: inner.started_ms,
            namenode_addresses,
            bp_service_actor_info: actors,
            volume_info,
            xceiver_count: xceivers,
            active_transfer_threads: xceivers,
            xmits_in_progress: metrics.xmits_in_progress(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|err| err.into_inner())
    }
}

fn touch_actor<'a>(rows: &'a mut Vec<ActorRow>, rpc_address: &str) -> &'a mut ActorRow {
    if let Some(index) = rows.iter().position(|row| row.rpc_address == rpc_address) {
        return &mut rows[index];
    }
    rows.push(ActorRow {
        rpc_address: rpc_address.to_string(),
        namenode_host: host_of(rpc_address),
        ha_state: "Unknown".into(),
        block_pool_id: String::new(),
        actor_state: "CONNECTING".into(),
        last_heartbeat_ms: 0,
        last_heartbeat_response_ms: 0,
        last_block_report_ms: 0,
        max_block_report_size: 0,
    });
    rows.last_mut().expect("just pushed")
}

fn host_of(addr: &str) -> String {
    addr.rsplit_once(':')
        .map(|(host, _)| host.to_string())
        .unwrap_or_else(|| addr.to_string())
}

fn ha_state_name(role: HaRole) -> &'static str {
    match role {
        HaRole::Active => "active",
        HaRole::Standby => "standby",
        HaRole::Observer => "observer",
        HaRole::Unknown => "Unknown",
    }
}

fn seconds_since(now: u64, then: u64) -> u64 {
    if then == 0 {
        return 0;
    }
    now.saturating_sub(then) / 1000
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn json_escape(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::messages::Registration;

    fn registration() -> Registration {
        Registration {
            ip_addr: "192.0.2.50".into(),
            hostname: "nodea.example".into(),
            uuid: "dn-1".into(),
            xfer_port: 9866,
            info_port: 9864,
            ipc_port: 9867,
            layout_version: 0,
            namespace_id: 0,
            cluster_id: "CID-1".into(),
            ctime: 0,
            block_pool_id: "BP-1".into(),
            storage_uuid: "ds-1".into(),
        }
    }

    #[test]
    fn actor_rows_use_hadoop_field_names() {
        let status = DnStatus::new();
        status.set_identity(&registration(), "/data", 1024);
        status.note_actor("192.0.2.10:8020", "CONNECTING");
        status.note_registration("192.0.2.10:8020", "BP-1", "CID-1");
        status.note_heartbeat_sent("192.0.2.10:8020");
        status.note_heartbeat_response("192.0.2.10:8020", HaRole::Active);
        status.note_block_report("192.0.2.10:8020", 4096);
        let view = status.view(&DnMetrics::new(), None);
        assert_eq!(view.hostname, "nodea.example");
        assert_eq!(view.data_port, 9866);
        assert!(view.namenode_addresses.contains("192.0.2.10"));
        assert!(view.namenode_addresses.contains("BP-1"));
        assert!(view.bp_service_actor_info.contains("NamenodeAddress"));
        assert!(view.bp_service_actor_info.contains("NamenodeHaState"));
        assert!(view.bp_service_actor_info.contains("\"active\""));
        assert!(view.bp_service_actor_info.contains("RUNNING"));
        assert!(view.bp_service_actor_info.contains("maxBlockReportSize"));
        assert!(view.volume_info.contains("/data"));
        assert!(view.volume_info.contains("reservedSpace"));
        assert!(view.volume_info.contains("storageType"));
    }
}
