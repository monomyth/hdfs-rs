//! NameNode addresses for one `BPServiceActor` each.
//!
//! HA keys stay in the untyped config map (`docs/CONFIG.md`). chip-hdfs has
//! two NameNodes and manual failover, so the DataNode talks to both rather
//! than following `ConfiguredFailoverProxyProvider` to a single address.

use std::collections::BTreeMap;

use hdfs_config::HdfsSettings;
use hdfs_proto::HdfsError;

use crate::messages::Registration;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamenodeEndpoint {
    pub nameservice: String,
    pub namenode_id: String,
    pub rpc_address: String,
}

/// One actor per `dfs.namenode.rpc-address.<nameservice>.<nnid>`.
///
/// When those keys are absent, a non-empty `dfs.namenode.rpc-address` is a
/// single endpoint. An empty default does not invent an address.
pub fn namenode_endpoints(
    settings: &HdfsSettings,
    extra: &BTreeMap<String, String>,
) -> Vec<NamenodeEndpoint> {
    let Some(services) = extra.get("dfs.nameservices") else {
        return fallback(&settings.dfs_namenode_rpc_address);
    };
    let mut out = Vec::new();
    for ns in split_csv(services) {
        let Some(ids) = extra.get(&format!("dfs.ha.namenodes.{ns}")) else {
            continue;
        };
        for id in split_csv(ids) {
            let key = format!("dfs.namenode.rpc-address.{ns}.{id}");
            if let Some(addr) = extra.get(&key) {
                if !addr.is_empty() {
                    out.push(NamenodeEndpoint {
                        nameservice: ns.clone(),
                        namenode_id: id,
                        rpc_address: addr.clone(),
                    });
                }
            }
        }
    }
    if out.is_empty() {
        fallback(&settings.dfs_namenode_rpc_address)
    } else {
        out
    }
}

fn fallback(rpc_address: &str) -> Vec<NamenodeEndpoint> {
    if rpc_address.is_empty() {
        Vec::new()
    } else {
        vec![NamenodeEndpoint {
            nameservice: String::new(),
            namenode_id: String::new(),
            rpc_address: rpc_address.to_string(),
        }]
    }
}

fn split_csv(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(str::to_string)
        .collect()
}

/// Ports and hostname from the DataNode settings.
///
/// `dfs.datanode.ip-hostname-check` is false on this cluster, so a hostname
/// that is not the reverse DNS of the address is still sent as configured.
pub fn registration_from_settings(
    settings: &HdfsSettings,
    uuid: &str,
    storage_uuid: &str,
) -> Result<Registration, HdfsError> {
    let (ip_addr, xfer_port) = split_host_port(&settings.dfs_datanode_address)?;
    let (_, info_port) = split_host_port(&settings.dfs_datanode_http_address)?;
    let (_, ipc_port) = split_host_port(&settings.dfs_datanode_ipc_address)?;
    let hostname = if settings.dfs_datanode_hostname.is_empty() {
        ip_addr.clone()
    } else {
        settings.dfs_datanode_hostname.clone()
    };
    Ok(Registration {
        ip_addr,
        hostname,
        uuid: uuid.to_string(),
        xfer_port,
        info_port,
        ipc_port,
        layout_version: 0,
        namespace_id: 0,
        cluster_id: String::new(),
        ctime: 0,
        block_pool_id: String::new(),
        storage_uuid: storage_uuid.to_string(),
    })
}

fn split_host_port(addr: &str) -> Result<(String, u32), HdfsError> {
    let (host, port) = addr
        .rsplit_once(':')
        .ok_or_else(|| HdfsError::Protocol(format!("address {addr} has no port")))?;
    if host.is_empty() {
        return Err(HdfsError::Protocol(format!("address {addr} has no host")));
    }
    let port = port
        .parse::<u32>()
        .map_err(|_| HdfsError::Protocol(format!("address {addr} has a bad port")))?;
    Ok((host.to_string(), port))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chip_hdfs_has_one_actor_per_namenode() {
        let mut extra = BTreeMap::new();
        extra.insert("dfs.nameservices".into(), "chip-hdfs".into());
        extra.insert("dfs.ha.namenodes.chip-hdfs".into(), "nn1,nn2".into());
        extra.insert(
            "dfs.namenode.rpc-address.chip-hdfs.nn1".into(),
            "192.168.1.41:8020".into(),
        );
        extra.insert(
            "dfs.namenode.rpc-address.chip-hdfs.nn2".into(),
            "192.168.1.42:8020".into(),
        );
        let endpoints = namenode_endpoints(&HdfsSettings::default(), &extra);
        assert_eq!(endpoints.len(), 2);
        assert_eq!(endpoints[0].namenode_id, "nn1");
        assert_eq!(endpoints[0].rpc_address, "192.168.1.41:8020");
        assert_eq!(endpoints[1].namenode_id, "nn2");
        assert_eq!(endpoints[1].rpc_address, "192.168.1.42:8020");
        assert_eq!(endpoints[0].nameservice, "chip-hdfs");
    }

    #[test]
    fn chip010_ports_come_from_the_datanode_settings() {
        let settings = HdfsSettings {
            dfs_datanode_address: "192.168.1.50:9866".into(),
            dfs_datanode_ipc_address: "192.168.1.50:9867".into(),
            dfs_datanode_http_address: "192.168.1.50:9864".into(),
            dfs_datanode_hostname: "chip010.local".into(),
            ..HdfsSettings::default()
        };
        let reg = registration_from_settings(&settings, "dn-uuid", "ds-1").unwrap();
        assert_eq!(reg.ip_addr, "192.168.1.50");
        assert_eq!(reg.hostname, "chip010.local");
        assert_eq!(reg.xfer_port, 9866);
        assert_eq!(reg.ipc_port, 9867);
        assert_eq!(reg.info_port, 9864);
        assert_eq!(reg.storage_uuid, "ds-1");
    }
}
