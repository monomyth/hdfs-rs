//! Hadoop 3.5.0 `HostFileManager` and `CombinedHostFileManager` host files.
//!
//! `dfs.hosts` is the include allowlist. In plain-text mode, an empty include
//! set admits every DataNode, and a non-empty set admits a DataNode only when
//! an entry matches its hostname, IP, or `host:port` (xfer port).
//!
//! In JSON mode (`CombinedHostFileManager` / `CombinedHostsFileReader`), each
//! element describes a DataNode's `hostName`, optional `port`, optional
//! `upgradeDomain`, `adminState` (`NORMAL`, `DECOMMISSIONED`,
//! `IN_MAINTENANCE`, etc.), and `maintenanceExpireTimeInMS`.

use std::collections::BTreeSet;
use std::net::{IpAddr, ToSocketAddrs};
use std::path::Path;

use hdfs_proto::HdfsError;
use serde::Deserialize;

/// Static admin state configured for one DataNode in a combined JSON hosts file.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ConfiguredAdminState {
    #[default]
    Normal,
    Decommissioned,
    InMaintenance,
}

/// One hosts-file token after `host` / `host:port` parsing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostEntry {
    pub host: String,
    /// `0` means every DataNode on that host, matching Hadoop.
    pub port: u16,
    pub ips: BTreeSet<String>,
}

/// One entry in a Hadoop 3.5.0 `CombinedHostFileManager` JSON hosts file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CombinedHostEntry {
    pub entry: HostEntry,
    pub admin_state: ConfiguredAdminState,
    /// Unix epoch timestamp in milliseconds. `u64::MAX` (or `i64::MAX as u64`)
    /// means maintenance never expires.
    pub maintenance_expire_ms: u64,
    pub upgrade_domain: Option<String>,
}

/// Parsed `CombinedHostFileManager` JSON hosts file.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CombinedHostFile {
    pub entries: Vec<CombinedHostEntry>,
    /// `CombinedHostFileManager.HostProperties.emptyInServiceNodeLists`:
    /// true when no entry has `adminState == NORMAL`, which admits every node.
    pub empty_in_service: bool,
}

impl CombinedHostFile {
    /// `CombinedHostFileManager.HostProperties.isIncluded`.
    #[must_use]
    pub fn is_included(&self, host: &str, ip: &str, xfer: u32) -> bool {
        self.empty_in_service
            || self
                .entries
                .iter()
                .any(|item| entry_matches(&item.entry, host, ip, xfer))
    }

    /// Matching configured admin state and maintenance expiry for a DataNode.
    #[must_use]
    pub fn admin_for(
        &self,
        host: &str,
        ip: &str,
        xfer: u32,
    ) -> Option<(ConfiguredAdminState, u64)> {
        self.entries
            .iter()
            .find(|item| entry_matches(&item.entry, host, ip, xfer))
            .map(|item| (item.admin_state, item.maintenance_expire_ms))
    }

    /// Matching `upgradeDomain` for a DataNode, if configured.
    #[must_use]
    pub fn upgrade_domain_for(&self, host: &str, ip: &str, xfer: u32) -> Option<&str> {
        self.entries
            .iter()
            .find(|item| entry_matches(&item.entry, host, ip, xfer))
            .and_then(|item| item.upgrade_domain.as_deref())
            .filter(|s| !s.is_empty())
    }
}

/// Parsed `dfs.hosts` file, either plain-text or combined JSON.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LoadedHosts {
    Plain(Vec<HostEntry>),
    Combined(CombinedHostFile),
}

impl Default for LoadedHosts {
    fn default() -> Self {
        Self::Plain(Vec::new())
    }
}

impl LoadedHosts {
    #[must_use]
    pub fn is_included(&self, host: &str, ip: &str, xfer: u32) -> bool {
        match self {
            Self::Plain(entries) => is_included(entries, host, ip, xfer),
            Self::Combined(file) => file.is_included(host, ip, xfer),
        }
    }

    #[must_use]
    pub fn admin_for(
        &self,
        host: &str,
        ip: &str,
        xfer: u32,
    ) -> Option<(ConfiguredAdminState, u64)> {
        match self {
            Self::Plain(_) => None,
            Self::Combined(file) => file.admin_for(host, ip, xfer),
        }
    }

    #[must_use]
    pub fn upgrade_domain_for(&self, host: &str, ip: &str, xfer: u32) -> Option<&str> {
        match self {
            Self::Plain(_) => None,
            Self::Combined(file) => file.upgrade_domain_for(host, ip, xfer),
        }
    }
}

/// True when `dfs.namenode.hosts.provider.classname` selects
/// `CombinedHostFileManager`.
#[must_use]
pub fn is_combined_provider(classname: Option<&str>) -> bool {
    classname.is_some_and(|name| name.contains("CombinedHostFileManager"))
}

/// Read `dfs.hosts`, using JSON mode when `force_json` is true or the file
/// begins with a JSON array/object token (`[` or `{`). Plain-text host lists
/// remain fully backward compatible.
pub fn load_hosts_file(path: &Path, force_json: bool) -> Result<LoadedHosts, HdfsError> {
    let text = std::fs::read_to_string(path)
        .map_err(|err| HdfsError::Protocol(format!("cannot read {}: {err}", path.display())))?;
    let trimmed = text.trim();
    if force_json || trimmed.starts_with('[') || trimmed.starts_with('{') {
        let combined = parse_combined_hosts_json(trimmed, path)?;
        return Ok(LoadedHosts::Combined(combined));
    }
    let tokens = parse_plain_tokens(&text);
    Ok(LoadedHosts::Plain(parse_entries(&tokens)))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawDatanodeAdminProperties {
    host_name: Option<String>,
    #[serde(default)]
    port: u16,
    upgrade_domain: Option<String>,
    admin_state: Option<String>,
    #[serde(default, alias = "maintenanceExpireTimeInMS")]
    maintenance_expire_time_in_ms: Option<u64>,
}

/// Parse Hadoop `CombinedHostsFileReader` JSON (array or legacy stream of objects).
pub fn parse_combined_hosts_json(text: &str, path: &Path) -> Result<CombinedHostFile, HdfsError> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(CombinedHostFile {
            entries: Vec::new(),
            empty_in_service: true,
        });
    }
    let raw_entries: Vec<RawDatanodeAdminProperties> = if trimmed.starts_with('[') {
        serde_json::from_str(trimmed).map_err(|err| {
            HdfsError::Protocol(format!("invalid JSON hosts file {}: {err}", path.display()))
        })?
    } else {
        // Legacy format: whitespace-separated JSON objects without enclosing array.
        let mut out = Vec::new();
        for item in
            serde_json::Deserializer::from_str(trimmed).into_iter::<RawDatanodeAdminProperties>()
        {
            let props = item.map_err(|err| {
                HdfsError::Protocol(format!("invalid JSON hosts file {}: {err}", path.display()))
            })?;
            out.push(props);
        }
        out
    };

    let mut entries = Vec::with_capacity(raw_entries.len());
    let mut empty_in_service = true;
    for raw in raw_entries {
        let Some(host_raw) = raw.host_name.as_deref().map(str::trim) else {
            continue;
        };
        if host_raw.is_empty() {
            continue;
        }
        let Some(mut entry) = parse_entry(host_raw) else {
            continue;
        };
        if raw.port != 0 {
            entry.port = raw.port;
        }
        let admin_state = parse_admin_state(raw.admin_state.as_deref())?;
        if admin_state == ConfiguredAdminState::Normal {
            empty_in_service = false;
        }
        let maintenance_expire_ms = raw.maintenance_expire_time_in_ms.unwrap_or(u64::MAX);
        entries.push(CombinedHostEntry {
            entry,
            admin_state,
            maintenance_expire_ms,
            upgrade_domain: raw.upgrade_domain.filter(|s| !s.trim().is_empty()),
        });
    }
    Ok(CombinedHostFile {
        entries,
        empty_in_service,
    })
}

fn parse_admin_state(raw: Option<&str>) -> Result<ConfiguredAdminState, HdfsError> {
    let Some(value) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(ConfiguredAdminState::Normal);
    };
    match value.to_ascii_uppercase().as_str() {
        "NORMAL" | "IN SERVICE" => Ok(ConfiguredAdminState::Normal),
        "DECOMMISSIONED" | "DECOMMISSION_INPROGRESS" | "DECOMMISSION IN PROGRESS" => {
            Ok(ConfiguredAdminState::Decommissioned)
        }
        "IN_MAINTENANCE" | "ENTERING_MAINTENANCE" | "IN MAINTENANCE" | "ENTERING MAINTENANCE" => {
            Ok(ConfiguredAdminState::InMaintenance)
        }
        other => Err(HdfsError::Protocol(format!(
            "unsupported adminState {other:?} in combined hosts file"
        ))),
    }
}

/// `HostsFileReader.readFileToSet`: split on whitespace, `#` starts a comment.
pub fn read_hosts_file(path: &Path) -> Result<Vec<String>, HdfsError> {
    let text = std::fs::read_to_string(path)
        .map_err(|err| HdfsError::Protocol(format!("cannot read {}: {err}", path.display())))?;
    Ok(parse_plain_tokens(&text))
}

fn parse_plain_tokens(text: &str) -> Vec<String> {
    let mut hosts = Vec::new();
    for line in text.lines() {
        for token in line.split_whitespace() {
            if token.starts_with('#') {
                break;
            }
            hosts.push(token.to_string());
        }
    }
    hosts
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
    let mut out = BTreeSet::new();
    if let Ok(ip) = host.parse::<IpAddr>() {
        out.insert(ip.to_string());
        return out;
    }
    if let Ok(addrs) = (host, 0).to_socket_addrs() {
        for addr in addrs {
            out.insert(addr.ip().to_string());
        }
    }
    out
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
    fn parses_plain_hosts_and_matches_host_ip_and_port() {
        let entries = parse_entries(&[
            "dn-a.example".into(),
            "127.0.0.2:50010".into(),
            "localhost".into(),
        ]);
        assert!(is_included(&entries, "dn-a.example", "10.0.0.1", 50010));
        assert!(is_included(&entries, "dn-b.example", "127.0.0.2", 50010));
        assert!(!is_included(&entries, "dn-b.example", "127.0.0.2", 50020));
        assert!(is_included(&entries, "other", "127.0.0.1", 50010));
        assert!(!is_included(&entries, "dn-c.example", "10.0.0.9", 50010));
    }

    #[test]
    fn reads_comments_and_whitespace() {
        let root = std::env::temp_dir().join(format!("hdfs-hosts-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&root);
        let file = root.join("includes");
        std::fs::write(
            &file,
            "# header\n127.0.0.1 127.0.0.2 # inline\n\ndn-c:9866\n",
        )
        .unwrap();
        let tokens = read_hosts_file(&file).unwrap();
        assert_eq!(tokens, vec!["127.0.0.1", "127.0.0.2", "dn-c:9866"]);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn parses_combined_json_array_and_legacy_stream() {
        let array_json = r#"[
            {"hostName": "dn-a", "port": 50010},
            {"hostName": "dn-b", "adminState": "DECOMMISSIONED", "upgradeDomain": "ud1"},
            {"hostName": "dn-c", "adminState": "IN_MAINTENANCE", "maintenanceExpireTimeInMS": 1735430400000}
        ]"#;
        let combined = parse_combined_hosts_json(array_json, Path::new("hosts.json")).unwrap();
        assert!(!combined.empty_in_service);
        assert!(combined.is_included("dn-a", "10.0.0.1", 50010));
        assert!(!combined.is_included("dn-a", "10.0.0.1", 50020));
        assert!(!combined.is_included("dn-z", "10.0.0.9", 50010));
        assert_eq!(
            combined.admin_for("dn-b", "10.0.0.2", 50010),
            Some((ConfiguredAdminState::Decommissioned, u64::MAX))
        );
        assert_eq!(
            combined.upgrade_domain_for("dn-b", "10.0.0.2", 50010),
            Some("ud1")
        );
        assert_eq!(
            combined.admin_for("dn-c", "10.0.0.3", 50010),
            Some((ConfiguredAdminState::InMaintenance, 1_735_430_400_000))
        );

        let legacy_json = r#"
            {"hostName": "dn-m", "adminState": "IN_MAINTENANCE", "maintenanceExpireTimeInMS": 42}
            {"hostName": "dn-d", "adminState": "DECOMMISSIONED"}
        "#;
        let legacy = parse_combined_hosts_json(legacy_json, Path::new("hosts.json")).unwrap();
        assert!(
            legacy.empty_in_service,
            "no NORMAL entries => admits any node"
        );
        assert!(legacy.is_included("dn-any", "10.0.0.8", 50010));
        assert_eq!(
            legacy.admin_for("dn-m", "10.0.0.4", 50010),
            Some((ConfiguredAdminState::InMaintenance, 42))
        );
    }
}
