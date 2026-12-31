//! NameNode addresses for one `BPServiceActor` each.
//!
//! HA keys stay in the untyped config map (`docs/CONFIG.md`). When a
//! nameservice lists more than one NameNode, the DataNode talks to each
//! address rather than following `ConfiguredFailoverProxyProvider` to one.

use std::collections::BTreeMap;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs, UdpSocket};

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
/// Binding still uses `dfs.datanode.address` as written, including
/// `0.0.0.0` / `::`. Registration advertises a routable IP when that bind
/// host is unspecified.
pub fn registration_from_settings(
    settings: &HdfsSettings,
    uuid: &str,
    storage_uuid: &str,
    namenode_rpc: Option<&str>,
) -> Result<Registration, HdfsError> {
    let (bind_host, xfer_port) = split_host_port(&settings.dfs_datanode_address)?;
    let (_, info_port) = split_host_port(&settings.dfs_datanode_http_address)?;
    let (_, ipc_port) = split_host_port(&settings.dfs_datanode_ipc_address)?;
    let fallback_rpc = settings.dfs_namenode_rpc_address.as_str();
    let namenode_rpc = namenode_rpc.or({
        if fallback_rpc.is_empty() {
            None
        } else {
            Some(fallback_rpc)
        }
    });
    let ip_addr = advertised_ip(&bind_host, &settings.dfs_datanode_hostname, namenode_rpc);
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
        storage_type: crate::storage::parse_storage_type(&settings.dfs_datanode_data_dir) as i32,
    })
}

fn advertised_ip(bind_host: &str, hostname: &str, namenode_rpc: Option<&str>) -> String {
    let host = strip_brackets(bind_host);
    if !is_unspecified_host(host) {
        return host.to_string();
    }
    if !hostname.is_empty() {
        if let Some(ip) = resolve_host_ip(hostname) {
            if !ip.is_unspecified() {
                return ip.to_string();
            }
        }
    }
    local_ip_toward(namenode_rpc).to_string()
}

fn local_ip_toward(namenode_rpc: Option<&str>) -> IpAddr {
    let namenode_loopback = namenode_rpc.is_some_and(rpc_is_loopback);
    if let Some(rpc) = namenode_rpc {
        if let Some(ip) = udp_local_ip(rpc) {
            if usable_local_ip(ip, namenode_loopback) {
                return ip;
            }
        }
    }
    if let Some(ip) = first_non_loopback_ip() {
        return ip;
    }
    IpAddr::V4(Ipv4Addr::LOCALHOST)
}

fn usable_local_ip(ip: IpAddr, namenode_loopback: bool) -> bool {
    if ip.is_unspecified() {
        return false;
    }
    if ip.is_loopback() {
        return namenode_loopback;
    }
    true
}

fn rpc_is_loopback(rpc: &str) -> bool {
    rpc_socket_addr(rpc)
        .map(|addr| addr.ip().is_loopback())
        .unwrap_or(false)
}

fn udp_local_ip(rpc: &str) -> Option<IpAddr> {
    let remote = rpc_socket_addr(rpc)?;
    let bind = if remote.is_ipv6() {
        "[::]:0"
    } else {
        "0.0.0.0:0"
    };
    let socket = UdpSocket::bind(bind).ok()?;
    socket.connect(remote).ok()?;
    Some(canonical_ip(socket.local_addr().ok()?.ip()))
}

fn rpc_socket_addr(rpc: &str) -> Option<SocketAddr> {
    rpc.to_socket_addrs().ok()?.next()
}

fn first_non_loopback_ip() -> Option<IpAddr> {
    first_non_loopback_ipv4().or_else(first_non_loopback_ipv6)
}

fn first_non_loopback_ipv4() -> Option<IpAddr> {
    let text = fs::read_to_string("/proc/net/fib_trie").ok()?;
    let mut candidate = None;
    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed
            .strip_prefix("|-- ")
            .or_else(|| trimmed.strip_prefix("+-- "))
        {
            candidate = rest.split_whitespace().next().map(str::to_string);
            continue;
        }
        if trimmed.contains("/32 host LOCAL") {
            if let Some(raw) = candidate.as_deref() {
                if let Ok(ip) = raw.parse::<Ipv4Addr>() {
                    if !ip.is_loopback() && !ip.is_unspecified() && !ip.is_broadcast() {
                        return Some(IpAddr::V4(ip));
                    }
                }
            }
        }
    }
    None
}

fn first_non_loopback_ipv6() -> Option<IpAddr> {
    let text = fs::read_to_string("/proc/net/if_inet6").ok()?;
    for line in text.lines() {
        let Some(hex) = line.split_whitespace().next() else {
            continue;
        };
        if hex.len() != 32 {
            continue;
        }
        let mut octets = [0u8; 16];
        let mut ok = true;
        for (index, chunk) in hex.as_bytes().chunks(2).enumerate() {
            let parsed = std::str::from_utf8(chunk)
                .ok()
                .and_then(|part| u8::from_str_radix(part, 16).ok());
            match parsed {
                Some(byte) => octets[index] = byte,
                None => {
                    ok = false;
                    break;
                }
            }
        }
        if !ok {
            continue;
        }
        let ip = Ipv6Addr::from(octets);
        if !ip.is_loopback() && !ip.is_unspecified() {
            return Some(IpAddr::V6(ip));
        }
    }
    None
}

fn resolve_host_ip(host: &str) -> Option<IpAddr> {
    let host = strip_brackets(host);
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Some(canonical_ip(ip));
    }
    (host, 0)
        .to_socket_addrs()
        .ok()?
        .map(|addr| canonical_ip(addr.ip()))
        .find(|ip| !ip.is_unspecified())
}

fn is_unspecified_host(host: &str) -> bool {
    let host = strip_brackets(host);
    host.is_empty()
        || host
            .parse::<IpAddr>()
            .map(|ip| ip.is_unspecified())
            .unwrap_or(false)
}

fn strip_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(host)
}

fn canonical_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(v6)),
        other => other,
    }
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
    Ok((strip_brackets(host).to_string(), port))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nameservice_has_one_actor_per_namenode() {
        let mut extra = BTreeMap::new();
        extra.insert("dfs.nameservices".into(), "ns1".into());
        extra.insert("dfs.ha.namenodes.ns1".into(), "nn1,nn2".into());
        extra.insert(
            "dfs.namenode.rpc-address.ns1.nn1".into(),
            "192.0.2.41:8020".into(),
        );
        extra.insert(
            "dfs.namenode.rpc-address.ns1.nn2".into(),
            "192.0.2.42:8020".into(),
        );
        let endpoints = namenode_endpoints(&HdfsSettings::default(), &extra);
        assert_eq!(endpoints.len(), 2);
        assert_eq!(endpoints[0].namenode_id, "nn1");
        assert_eq!(endpoints[0].rpc_address, "192.0.2.41:8020");
        assert_eq!(endpoints[1].namenode_id, "nn2");
        assert_eq!(endpoints[1].rpc_address, "192.0.2.42:8020");
        assert_eq!(endpoints[0].nameservice, "ns1");
    }

    #[test]
    fn nodea_ports_come_from_the_datanode_settings() {
        let settings = HdfsSettings {
            dfs_datanode_address: "192.0.2.50:9866".into(),
            dfs_datanode_ipc_address: "192.0.2.50:9867".into(),
            dfs_datanode_http_address: "192.0.2.50:9864".into(),
            dfs_datanode_hostname: "nodea.example".into(),
            ..HdfsSettings::default()
        };
        let reg = registration_from_settings(&settings, "dn-uuid", "ds-1", None).unwrap();
        assert_eq!(reg.ip_addr, "192.0.2.50");
        assert_eq!(reg.hostname, "nodea.example");
        assert_eq!(reg.xfer_port, 9866);
        assert_eq!(reg.ipc_port, 9867);
        assert_eq!(reg.info_port, 9864);
        assert_eq!(reg.storage_uuid, "ds-1");
    }

    #[test]
    fn wildcard_bind_with_hostname_registers_resolved_ip() {
        let settings = HdfsSettings {
            dfs_datanode_address: "0.0.0.0:9866".into(),
            dfs_datanode_ipc_address: "0.0.0.0:9867".into(),
            dfs_datanode_http_address: "0.0.0.0:9864".into(),
            dfs_datanode_hostname: "192.0.2.50".into(),
            ..HdfsSettings::default()
        };
        let reg = registration_from_settings(&settings, "dn-uuid", "ds-1", Some("192.0.2.41:8020"))
            .unwrap();
        assert_eq!(reg.ip_addr, "192.0.2.50");
        assert_eq!(reg.hostname, "192.0.2.50");
        assert_eq!(reg.xfer_port, 9866);
    }

    #[test]
    fn wildcard_bind_without_hostname_registers_routable_ip() {
        let settings = HdfsSettings {
            dfs_datanode_address: "0.0.0.0:9866".into(),
            dfs_datanode_ipc_address: "0.0.0.0:9867".into(),
            dfs_datanode_http_address: "0.0.0.0:9864".into(),
            dfs_datanode_hostname: String::new(),
            ..HdfsSettings::default()
        };
        let reg = registration_from_settings(&settings, "dn-uuid", "ds-1", Some("127.0.0.1:8020"))
            .unwrap();
        assert_ne!(reg.ip_addr, "0.0.0.0");
        assert_ne!(reg.ip_addr, "::");
        let ip: IpAddr = reg.ip_addr.parse().expect("advertised ip");
        assert!(!ip.is_unspecified());
        assert_eq!(reg.hostname, reg.ip_addr);
        assert_eq!(reg.xfer_port, 9866);
    }

    #[test]
    fn explicit_bind_ip_is_preserved() {
        let settings = HdfsSettings {
            dfs_datanode_address: "192.0.2.50:9866".into(),
            dfs_datanode_ipc_address: "192.0.2.50:9867".into(),
            dfs_datanode_http_address: "192.0.2.50:9864".into(),
            dfs_datanode_hostname: String::new(),
            ..HdfsSettings::default()
        };
        let reg = registration_from_settings(&settings, "dn-uuid", "ds-1", Some("192.0.2.41:8020"))
            .unwrap();
        assert_eq!(reg.ip_addr, "192.0.2.50");
        assert_eq!(reg.hostname, "192.0.2.50");
    }
}
