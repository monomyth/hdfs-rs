//! Hadoop 3.5.0 `HostFileManager` include and exclude host files.
//!
//! `dfs.hosts` is the include allowlist. An empty include set admits every
//! DataNode. A non-empty set admits a DataNode only when an entry matches
//! its hostname, IP, or `host:port` (xfer port). Entries are also resolved
//! to IP addresses, matching `HostSet.match`.

use std::collections::BTreeSet;
use std::net::{IpAddr, ToSocketAddrs};
use std::path::Path;

use hdfs_proto::HdfsError;

/// One hosts-file token after `host` / `host:port` parsing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostEntry {
    pub host: String,
    /// `0` means every DataNode on that host, matching Hadoop.
    pub port: u16,
    pub ips: BTreeSet<String>,
}

/// `HostsFileReader.readFileToSet`: split on whitespace, `#` starts a comment.
pub fn read_hosts_file(path: &Path) -> Result<Vec<String>, HdfsError> {
    let text = std::fs::read_to_string(path)
        .map_err(|err| HdfsError::Protocol(format!("cannot read {}: {err}", path.display())))?;
    let mut hosts = Vec::new();
    for line in text.lines() {
        for token in line.split_whitespace() {
            if token.starts_with('#') {
                break;
            }
            hosts.push(token.to_string());
        }
    }
    Ok(hosts)
}

/// Parse tokens into matchable entries. Unparseable tokens are dropped.
#[must_use]
pub fn parse_entries(tokens: &[String]) -> Vec<HostEntry> {
    tokens
        .iter()
        .filter_map(|token| parse_entry(token))
        .collect()
}

/// Parse one include/exclude token. Hadoop `HostFileManager.parseEntry`
/// ignores a token it cannot parse.
#[must_use]
pub fn parse_entry(token: &str) -> Option<HostEntry> {
    let token = token.trim();
    if token.is_empty() {
        return None;
    }
    let (host, port) = split_host_port(token)?;
    if host.is_empty() {
        return None;
    }
    let ips = resolve_ips(&host);
    Some(HostEntry { host, port, ips })
}

/// `true` when `includes` is empty (`HostFileManager.isIncluded`) or an
/// entry matches this DataNode.
#[must_use]
pub fn is_included(includes: &[HostEntry], host: &str, ip: &str, xfer: u32) -> bool {
    includes.is_empty()
        || includes
            .iter()
            .any(|entry| entry_matches(entry, host, ip, xfer))
}

/// Match hostname, IP, resolved IP, and optional xfer port.
#[must_use]
pub fn entry_matches(entry: &HostEntry, host: &str, ip: &str, xfer: u32) -> bool {
    if entry.port != 0 && u32::from(entry.port) != xfer {
        return false;
    }
    if host_eq(&entry.host, host) || host_eq(&entry.host, ip) {
        return true;
    }
    if !ip.is_empty() && entry.ips.contains(ip) {
        return true;
    }
    let mut dn_ips = BTreeSet::new();
    if !host.is_empty() {
        dn_ips.extend(resolve_ips(host));
    }
    if !ip.is_empty() {
        dn_ips.extend(resolve_ips(ip));
    }
    dn_ips.iter().any(|dn_ip| entry.ips.contains(dn_ip))
}

fn host_eq(left: &str, right: &str) -> bool {
    !left.is_empty() && !right.is_empty() && left.eq_ignore_ascii_case(right)
}

fn split_host_port(token: &str) -> Option<(String, u16)> {
    if let Some(rest) = token.strip_prefix('[') {
        let (host, tail) = rest.split_once(']')?;
        if host.parse::<IpAddr>().is_err() {
            return None;
        }
        if tail.is_empty() {
            return Some((host.to_string(), 0));
        }
        let port = tail.strip_prefix(':')?.parse().ok()?;
        return Some((host.to_string(), port));
    }
    if token.parse::<IpAddr>().is_ok() {
        return Some((token.to_string(), 0));
    }
    if let Some((host, port)) = token.rsplit_once(':') {
        if !host.is_empty() && !host.contains(':') {
            if let Ok(port) = port.parse::<u16>() {
                return Some((host.to_string(), port));
            }
        }
    }
    Some((token.to_string(), 0))
}

fn resolve_ips(host: &str) -> BTreeSet<String> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return BTreeSet::from([ip.to_string()]);
    }
    (host, 0)
        .to_socket_addrs()
        .map(|addrs| addrs.map(|addr| addr.ip().to_string()).collect())
        .unwrap_or_default()
}

/// Hadoop 3.5.0 `DisallowedDatanodeException`.
#[must_use]
pub fn disallowed_error(uuid: &str, host: &str, ip: &str) -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.hdfs.protocol.DisallowedDatanodeException".into(),
        message: format!(
            "Datanode denied communication with namenode because the host is not in the include-list: {uuid} ({host}/{ip})"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_hostname_ip_and_host_port() {
        let host = parse_entry("dn-a.example").unwrap();
        assert_eq!(host.host, "dn-a.example");
        assert_eq!(host.port, 0);

        let ip = parse_entry("10.0.0.8").unwrap();
        assert_eq!(ip.host, "10.0.0.8");
        assert_eq!(ip.port, 0);
        assert!(ip.ips.contains("10.0.0.8"));

        let host_port = parse_entry("dn-a.example:9866").unwrap();
        assert_eq!(host_port.host, "dn-a.example");
        assert_eq!(host_port.port, 9866);

        let ip_port = parse_entry("10.0.0.8:1000").unwrap();
        assert_eq!(ip_port.host, "10.0.0.8");
        assert_eq!(ip_port.port, 1000);

        let v6 = parse_entry("::1").unwrap();
        assert_eq!(v6.host, "::1");
        assert_eq!(v6.port, 0);

        let v6_port = parse_entry("[::1]:9866").unwrap();
        assert_eq!(v6_port.host, "::1");
        assert_eq!(v6_port.port, 9866);
    }

    #[test]
    fn empty_include_list_admits_every_datanode() {
        assert!(is_included(&[], "other", "10.0.0.9", 9866));
    }

    #[test]
    fn matches_hostname_ip_and_port() {
        let includes = parse_entries(&["host-a".into(), "10.0.0.8".into(), "host-c:1000".into()]);
        assert!(is_included(&includes, "host-a", "192.0.2.1", 9866));
        assert!(is_included(&includes, "other", "10.0.0.8", 9866));
        assert!(is_included(&includes, "host-c", "192.0.2.3", 1000));
        assert!(!is_included(&includes, "host-c", "192.0.2.3", 1001));
        assert!(!is_included(&includes, "host-z", "192.0.2.9", 9866));
    }

    #[test]
    fn localhost_resolves_to_loopback_ip() {
        let includes = parse_entries(&["localhost".into()]);
        assert!(is_included(&includes, "localhost", "127.0.0.1", 9866));
        assert!(is_included(&includes, "other", "127.0.0.1", 9866));
    }

    #[test]
    fn hosts_file_strips_comments() {
        let root = std::env::temp_dir().join(format!("hdfs-hosts-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("includes");
        std::fs::write(&path, "host-a other # comment\n# whole line\nhost-b\n").unwrap();
        assert_eq!(
            read_hosts_file(&path).unwrap(),
            vec![
                "host-a".to_string(),
                "other".to_string(),
                "host-b".to_string()
            ]
        );
        std::fs::remove_file(&path).unwrap();
        assert!(read_hosts_file(&path).is_err());
        let _ = std::fs::remove_dir_all(&root);
    }
}
