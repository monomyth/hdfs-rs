//! Hadoop 3.5.0 ZKFC keys. Values stay in the untyped config map.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use crate::active_info::{working_dir, ActiveNodeInfo, DEFAULT_PARENT};
use crate::epoch::{self, EditStream};
use crate::extra;
use crate::fence::{parse_fencing_methods, FenceMethod, PeerNn};
use crate::ZkfcError;

pub const ZK_QUORUM: &str = "ha.zookeeper.quorum";
pub const ZK_SESSION_TIMEOUT: &str = "ha.zookeeper.session-timeout.ms";
pub const ZK_PARENT: &str = "ha.zookeeper.parent-znode";
pub const ZK_ACL: &str = "ha.zookeeper.acl";
pub const ZK_AUTH: &str = "ha.zookeeper.auth";
pub const AUTO_FAILOVER: &str = "dfs.ha.automatic-failover.enabled";
pub const FENCING_METHODS: &str = "dfs.ha.fencing.methods";
pub const NAMESERVICES: &str = "dfs.nameservices";
pub const NAMENODE_ID: &str = "dfs.ha.namenode.id";
pub const ZKFC_PORT: &str = "dfs.ha.zkfc.port";
pub const SSH_TIMEOUT: &str = "dfs.ha.fencing.ssh.connect-timeout";
pub const SSH_KEYS: &str = "dfs.ha.fencing.ssh.private-key-files";
pub const HEALTH_INTERVAL: &str = "ha.health-monitor.check-interval.ms";
pub const HEALTH_TIMEOUT: &str = "ha.health-monitor.rpc-timeout.ms";
pub const HEALTH_RETRY: &str = "ha.health-monitor.sleep-after-disconnect.ms";
pub const GRACEFUL_TIMEOUT: &str = "ha.failover-controller.graceful-fence.rpc-timeout.ms";
pub const PROMOTION_TOKEN: &str = "dfs.ha.zkfc.promotion-token";
pub const SHARED_EDITS: &str = "dfs.namenode.shared.edits.dir";
pub const NAME_DIR: &str = "dfs.namenode.name.dir";
/// Hadoop 3.5.0 `DFSConfigKeys.DFS_ADMIN`. The constant name is `DFS_ADMIN`;
/// the configuration key is `dfs.cluster.administrators`.
pub const DFS_ADMIN: &str = "dfs.cluster.administrators";

const SESSION_TIMEOUT_DEFAULT_MS: u64 = 10_000;
const ZKFC_PORT_DEFAULT: i32 = 8019;
const SSH_TIMEOUT_DEFAULT_MS: u64 = 30_000;
const HEALTH_INTERVAL_DEFAULT_MS: u64 = 1_000;
const HEALTH_TIMEOUT_DEFAULT_MS: u64 = 45_000;
const GRACEFUL_TIMEOUT_DEFAULT_MS: u64 = 5_000;
const ACL_DEFAULT: &str = "world:anyone:rwcda";

#[derive(Debug)]
pub struct ZkfcConfig {
    pub quorum: String,
    pub working_dir: String,
    pub session_timeout: Duration,
    pub check_interval: Duration,
    pub retry_interval: Duration,
    pub health_timeout: Duration,
    pub graceful_timeout: Duration,
    pub ssh_timeout: Duration,
    pub ssh_user: String,
    pub ssh_keys: Vec<PathBuf>,
    pub nameservice: String,
    pub namenode_id: String,
    pub data: Vec<u8>,
    pub peers: Vec<PeerNn>,
    pub user: String,
    pub rpc_address: String,
    pub zkfc_port: u16,
    pub zkfc_bind: String,
    pub zk_acl: ZkAclSetting,
    pub zk_auth: Option<ZkAuth>,
    pub promotion_token_path: PathBuf,
    pub shared_edits: Vec<EditStream>,
    pub name_dirs: String,
    pub shell_env: Vec<(String, String)>,
    /// `dfs.cluster.administrators`. Absent means the Java default, a single space.
    pub admin_acl: String,
}

/// Absent `ha.zookeeper.acl` is Java's world default. An explicit empty list
/// is `CREATOR_ALL_ACL`. Children do not inherit the parent ACL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ZkAclSetting {
    World,
    Creator,
    Literal(String),
}

/// Credentials for `ha.zookeeper.auth`. Display redacts the secret.
pub struct ZkAuth {
    pub scheme: String,
    pub auth: Vec<u8>,
}

impl std::fmt::Debug for ZkAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ZkAuth")
            .field("scheme", &self.scheme)
            .field("auth", &"<redacted>")
            .finish()
    }
}

impl ZkfcConfig {
    pub fn parse(
        map: &BTreeMap<String, String>,
        namenode_id: Option<&str>,
        user: &str,
    ) -> Result<Self, ZkfcError> {
        let nameservice = one_nameservice(map)?;
        let namenode_id = namenode_id
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_string)
            .or_else(|| {
                std::env::var("HDFS_RS_NAMENODE_ID")
                    .ok()
                    .map(|id| id.trim().to_string())
                    .filter(|id| !id.is_empty())
            })
            .or_else(|| {
                map.get(NAMENODE_ID)
                    .map(|id| id.trim().to_string())
                    .filter(|id| !id.is_empty())
            })
            .ok_or_else(|| ZkfcError::msg("dfs.ha.namenode.id is not set; pass --namenode-id"))?;
        let quorum = required(map, ZK_QUORUM, &nameservice, &namenode_id)?;
        if zk_tls_required(map, &nameservice, &namenode_id) {
            return Err(ZkfcError::msg(
                "ZooKeeper TLS is required (hadoop.zk.ssl.enabled or dfs.ha.zkfc.client.ssl.enabled) and this controller does not connect without it",
            ));
        }
        if !auto_failover_enabled(map, &nameservice) {
            return Err(ZkfcError::msg(
                "dfs.ha.automatic-failover.enabled is not true",
            ));
        }
        let peers = peers(map, &nameservice)?;
        require_hard_fence(&peers, &namenode_id)?;
        let shared_edits =
            epoch::parse_shared_edits(required(map, SHARED_EDITS, &nameservice, &namenode_id)?)?;
        let name_dirs = required(map, NAME_DIR, &nameservice, &namenode_id)?.to_string();
        let local = peers
            .iter()
            .find(|peer| peer.id == namenode_id)
            .ok_or_else(|| {
                ZkfcError::msg(format!(
                    "namenode {namenode_id} is not in dfs.ha.namenodes.{nameservice}"
                ))
            })?;
        let zkfc_port = u16::try_from(millis_opt(
            map,
            ZKFC_PORT,
            &nameservice,
            &namenode_id,
            u64::try_from(ZKFC_PORT_DEFAULT).unwrap_or(8019),
        ))
        .unwrap_or(u16::try_from(ZKFC_PORT_DEFAULT).unwrap_or(8019));
        let local_host = local.host.clone();
        let local_port = local.port;
        let zkfc_bind = zkfc_bind_host(map, &local_host);
        let info = ActiveNodeInfo::try_new(
            nameservice.clone(),
            namenode_id.clone(),
            local_host.clone(),
            i32::from(local_port),
            i32::from(zkfc_port),
        )?;
        let parent = extra(map, ZK_PARENT, &nameservice, &namenode_id).unwrap_or(DEFAULT_PARENT);
        let pqe_enabled = map
            .get("hadoop.security.authentication")
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("pqe"));
        Ok(Self {
            quorum: quorum.to_string(),
            working_dir: working_dir(parent, &nameservice),
            session_timeout: Duration::from_millis(millis_opt(
                map,
                ZK_SESSION_TIMEOUT,
                &nameservice,
                &namenode_id,
                SESSION_TIMEOUT_DEFAULT_MS,
            )),
            check_interval: Duration::from_millis(millis_opt(
                map,
                HEALTH_INTERVAL,
                &nameservice,
                &namenode_id,
                HEALTH_INTERVAL_DEFAULT_MS,
            )),
            retry_interval: Duration::from_millis(millis_opt(
                map,
                HEALTH_RETRY,
                &nameservice,
                &namenode_id,
                HEALTH_INTERVAL_DEFAULT_MS,
            )),
            health_timeout: Duration::from_millis(millis_opt(
                map,
                HEALTH_TIMEOUT,
                &nameservice,
                &namenode_id,
                HEALTH_TIMEOUT_DEFAULT_MS,
            )),
            graceful_timeout: Duration::from_millis(millis_opt(
                map,
                GRACEFUL_TIMEOUT,
                &nameservice,
                &namenode_id,
                GRACEFUL_TIMEOUT_DEFAULT_MS,
            )),
            ssh_timeout: Duration::from_millis(millis_opt(
                map,
                SSH_TIMEOUT,
                &nameservice,
                &namenode_id,
                SSH_TIMEOUT_DEFAULT_MS,
            )),
            ssh_user: if user.is_empty() {
                "hdfs".to_string()
            } else {
                user.to_string()
            },
            ssh_keys: ssh_keys(map, &nameservice, &namenode_id),
            nameservice: nameservice.clone(),
            namenode_id: namenode_id.clone(),
            data: info.encode(),
            peers,
            user: if user.is_empty() {
                "hdfs".to_string()
            } else {
                user.to_string()
            },
            rpc_address: format!("{local_host}:{local_port}"),
            zkfc_port,
            zkfc_bind,
            zk_acl: zk_acl_setting(map, &nameservice, &namenode_id, pqe_enabled)?,
            zk_auth: zk_auth_checked(map, &nameservice, &namenode_id, pqe_enabled)?,
            promotion_token_path: promotion_token_path(map, &nameservice, &namenode_id, user),
            shared_edits,
            name_dirs,
            shell_env: shell_environment(map),
            admin_acl: extra(map, DFS_ADMIN, &nameservice, &namenode_id)
                .unwrap_or(" ")
                .to_string(),
        })
    }
}

fn require_hard_fence(peers: &[PeerNn], local_id: &str) -> Result<(), ZkfcError> {
    let mut fenced = 0;
    for peer in peers {
        if peer.id == local_id {
            continue;
        }
        fenced += 1;
        if !peer.methods.iter().any(FenceMethod::is_hard) {
            return Err(ZkfcError::msg(format!(
                "no hard fencing method for {} (sshfence or shell); refusing to start",
                peer.id
            )));
        }
    }
    if fenced == 0 {
        return Err(ZkfcError::msg(
            "no hard fencing method configured (sshfence or shell); refusing to start",
        ));
    }
    Ok(())
}

fn shell_environment(map: &BTreeMap<String, String>) -> Vec<(String, String)> {
    map.iter()
        .map(|(key, value)| (key.replace(['.', '-'], "_"), value.clone()))
        .collect()
}

fn promotion_token_path(
    map: &BTreeMap<String, String>,
    nameservice: &str,
    id: &str,
    user: &str,
) -> PathBuf {
    if let Some(value) = extra(map, PROMOTION_TOKEN, nameservice, id) {
        let value = value.trim();
        if !value.is_empty() {
            return PathBuf::from(value);
        }
    }
    let owner = if user.trim().is_empty() {
        "hdfs"
    } else {
        user.trim()
    };
    let base = std::env::var_os("XDG_RUNTIME_DIR")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    base.join(format!("hdfs-zkfc-private-{owner}"))
        .join(format!("hdfs-zkfc-{nameservice}-{id}.promotion"))
}

fn one_nameservice(map: &BTreeMap<String, String>) -> Result<String, ZkfcError> {
    let raw = map
        .get(NAMESERVICES)
        .map(String::as_str)
        .unwrap_or("")
        .trim();
    let ids: Vec<&str> = raw
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .collect();
    match ids.as_slice() {
        [one] => Ok((*one).to_string()),
        _ => Err(ZkfcError::msg(
            "dfs.nameservices must name one nameservice for this ZKFC",
        )),
    }
}

fn peers(map: &BTreeMap<String, String>, nameservice: &str) -> Result<Vec<PeerNn>, ZkfcError> {
    let key = format!("dfs.ha.namenodes.{nameservice}");
    let ids = map
        .get(&key)
        .ok_or_else(|| ZkfcError::msg(format!("{key} is not set")))?;
    let mut peers = Vec::new();
    for id in ids.split(',').map(str::trim).filter(|id| !id.is_empty()) {
        let (host, port) = service_address(map, nameservice, id)?;
        let zkfc_port = u16::try_from(millis_opt(
            map,
            ZKFC_PORT,
            nameservice,
            id,
            u64::try_from(ZKFC_PORT_DEFAULT).unwrap_or(8019),
        ))
        .unwrap_or(u16::try_from(ZKFC_PORT_DEFAULT).unwrap_or(8019));
        peers.push(PeerNn {
            id: id.to_string(),
            host,
            port,
            zkfc_port,
            methods: peer_methods(map, nameservice, id)?,
            ssh_timeout: Duration::from_millis(millis_opt(
                map,
                SSH_TIMEOUT,
                nameservice,
                id,
                SSH_TIMEOUT_DEFAULT_MS,
            )),
            ssh_keys: ssh_keys(map, nameservice, id),
        });
    }
    if peers.is_empty() {
        return Err(ZkfcError::msg(format!("{key} is empty")));
    }
    Ok(peers)
}

fn service_address(
    map: &BTreeMap<String, String>,
    nameservice: &str,
    id: &str,
) -> Result<(String, u16), ZkfcError> {
    let service_key = format!("dfs.namenode.servicerpc-address.{nameservice}.{id}");
    let rpc_key = format!("dfs.namenode.rpc-address.{nameservice}.{id}");
    let addr = map
        .get(&service_key)
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .or_else(|| {
            map.get(&rpc_key)
                .map(|value| value.trim())
                .filter(|value| !value.is_empty())
        })
        .ok_or_else(|| ZkfcError::msg(format!("{rpc_key} must be host:port")))?;
    split_host_port(addr).map_err(|_| ZkfcError::msg(format!("{service_key} must be host:port")))
}

/// Java resolves this key for the nameservice, not for one NameNode.
fn auto_failover_enabled(map: &BTreeMap<String, String>, nameservice: &str) -> bool {
    let nameservice_key = format!("{AUTO_FAILOVER}.{nameservice}");
    if let Some(value) = map.get(&nameservice_key) {
        return parse_bool(value);
    }
    map.get(AUTO_FAILOVER)
        .is_some_and(|value| parse_bool(value))
}

fn peer_methods(
    map: &BTreeMap<String, String>,
    nameservice: &str,
    id: &str,
) -> Result<Vec<FenceMethod>, ZkfcError> {
    let spec = extra(map, FENCING_METHODS, nameservice, id)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| ZkfcError::msg(format!("dfs.ha.fencing.methods is not set for {id}")))?;
    parse_fencing_methods(spec)
}

fn zk_tls_required(map: &BTreeMap<String, String>, nameservice: &str, namenode_id: &str) -> bool {
    scoped_true(map, "hadoop.zk.ssl.enabled", nameservice, namenode_id)
        || scoped_true(
            map,
            "dfs.ha.zkfc.client.ssl.enabled",
            nameservice,
            namenode_id,
        )
}

fn scoped_true(
    map: &BTreeMap<String, String>,
    key: &str,
    nameservice: &str,
    namenode_id: &str,
) -> bool {
    extra(map, key, nameservice, namenode_id).is_some_and(parse_bool)
}

fn acl_has_world_write(spec: &str) -> bool {
    for entry in spec.split(',') {
        let entry = entry.trim();
        let mut parts = entry.splitn(3, ':');
        let scheme = parts.next().unwrap_or("").trim();
        let id = parts.next().unwrap_or("").trim();
        let perms = parts.next().unwrap_or("").trim().to_ascii_lowercase();
        if scheme.eq_ignore_ascii_case("world")
            && id.eq_ignore_ascii_case("anyone")
            && perms.chars().any(|c| matches!(c, 'w' | 'c' | 'd' | 'a'))
        {
            return true;
        }
    }
    false
}

fn zk_acl_setting(
    map: &BTreeMap<String, String>,
    nameservice: &str,
    namenode_id: &str,
    pqe_enabled: bool,
) -> Result<ZkAclSetting, ZkfcError> {
    match extra(map, ZK_ACL, nameservice, namenode_id) {
        None => {
            if pqe_enabled {
                Ok(ZkAclSetting::Creator)
            } else {
                Ok(ZkAclSetting::World)
            }
        }
        Some(value) if value.trim().is_empty() => Ok(ZkAclSetting::Creator),
        Some(value) => {
            let trimmed = value.trim();
            if pqe_enabled && acl_has_world_write(trimmed) {
                return Err(ZkfcError::msg(
                    "world-writable ha.zookeeper.acl is forbidden when hadoop.security.authentication=pqe",
                ));
            }
            if trimmed == ACL_DEFAULT || trimmed == "world:anyone:cdrwa" {
                Ok(ZkAclSetting::World)
            } else {
                Ok(ZkAclSetting::Literal(trimmed.to_string()))
            }
        }
    }
}

fn zk_auth_checked(
    map: &BTreeMap<String, String>,
    nameservice: &str,
    namenode_id: &str,
    pqe_enabled: bool,
) -> Result<Option<ZkAuth>, ZkfcError> {
    let auth = zk_auth(map, nameservice, namenode_id)?;
    if pqe_enabled && auth.is_none() {
        return Err(ZkfcError::msg(
            "ha.zookeeper.auth is required when hadoop.security.authentication=pqe",
        ));
    }
    Ok(auth)
}

fn required<'a>(
    map: &'a BTreeMap<String, String>,
    key: &str,
    nameservice: &str,
    namenode_id: &str,
) -> Result<&'a str, ZkfcError> {
    let value = extra(map, key, nameservice, namenode_id)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    value.ok_or_else(|| ZkfcError::msg(format!("{key} is not set")))
}

fn parse_bool(value: &str) -> bool {
    matches!(value.trim().to_ascii_lowercase().as_str(), "true")
}

fn millis_opt(
    map: &BTreeMap<String, String>,
    key: &str,
    nameservice: &str,
    namenode_id: &str,
    default: u64,
) -> u64 {
    extra(map, key, nameservice, namenode_id)
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

fn ssh_keys(map: &BTreeMap<String, String>, nameservice: &str, namenode_id: &str) -> Vec<PathBuf> {
    extra(map, SSH_KEYS, nameservice, namenode_id)
        .into_iter()
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
        .collect()
}

fn zk_auth(
    map: &BTreeMap<String, String>,
    nameservice: &str,
    namenode_id: &str,
) -> Result<Option<ZkAuth>, ZkfcError> {
    let Some(raw) = extra(map, ZK_AUTH, nameservice, namenode_id)
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(None);
    };
    let Some((scheme, auth)) = raw.split_once(':') else {
        return Err(ZkfcError::msg(
            "ha.zookeeper.auth must be scheme:credentials",
        ));
    };
    if scheme.is_empty() || auth.is_empty() {
        return Err(ZkfcError::msg(
            "ha.zookeeper.auth must be scheme:credentials",
        ));
    }
    Ok(Some(ZkAuth {
        scheme: scheme.to_string(),
        auth: auth.as_bytes().to_vec(),
    }))
}

/// Java `DFSZKFailoverController.getRpcAddressToBindTo`: service bind host,
/// then RPC bind host, then the local NameNode host.
fn zkfc_bind_host(map: &BTreeMap<String, String>, local_host: &str) -> String {
    for key in [
        "dfs.namenode.service.rpc-bind-host",
        "dfs.namenode.rpc-bind-host",
    ] {
        if let Some(value) = map
            .get(key)
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
        {
            return value.to_string();
        }
    }
    local_host.to_string()
}

pub(crate) fn split_host_port(addr: &str) -> Result<(String, u16), ()> {
    let (host, port) = addr.rsplit_once(':').ok_or(())?;
    if host.is_empty() {
        return Err(());
    }
    let port: u16 = port.parse().map_err(|_| ())?;
    if port == 0 {
        return Err(());
    }
    Ok((host.to_string(), port))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chip_site() -> BTreeMap<String, String> {
        let mut map = BTreeMap::new();
        map.insert(NAMESERVICES.into(), "chip-hdfs".into());
        map.insert("dfs.ha.namenodes.chip-hdfs".into(), "nn1,nn2".into());
        map.insert(
            "dfs.namenode.rpc-address.chip-hdfs.nn1".into(),
            "chip001:8020".into(),
        );
        map.insert(
            "dfs.namenode.rpc-address.chip-hdfs.nn2".into(),
            "chip002:8020".into(),
        );
        map.insert(
            ZK_QUORUM.into(),
            "chip001:2181,chip002:2181,chip003:2181".into(),
        );
        map.insert(AUTO_FAILOVER.into(), "true".into());
        map.insert(FENCING_METHODS.into(), "sshfence\nshell(/bin/true)".into());
        map.insert(NAMENODE_ID.into(), "nn1".into());
        map.insert(
            SHARED_EDITS.into(),
            "qjournal://chip003:8485;chip004:8485;chip005:8485/chip-hdfs".into(),
        );
        map.insert(NAME_DIR.into(), "file:///var/lib/hadoop-hdfs/name".into());
        map
    }

    #[test]
    fn reads_the_chip_hdfs_shape_without_contacting_it() {
        let config = ZkfcConfig::parse(&chip_site(), None, "hdfs").unwrap();
        assert_eq!(config.namenode_id, "nn1");
        assert_eq!(config.working_dir, "/hadoop-ha/chip-hdfs");
        assert_eq!(config.rpc_address, "chip001:8020");
        assert_eq!(config.session_timeout, Duration::from_millis(10_000));
        let info = ActiveNodeInfo::decode(&config.data).unwrap();
        assert_eq!(info.hostname, "chip001");
        assert_eq!(info.port, 8020);
        assert_eq!(info.zkfc_port, 8019);
        assert_eq!(config.zkfc_port, 8019);
        assert_eq!(config.zkfc_bind, "chip001");
        assert_eq!(config.peers[1].zkfc_port, 8019);
        assert_eq!(info.namenode_id, "nn1");
        assert!(config.zk_auth.is_none());
        assert_eq!(config.admin_acl, " ");
    }

    #[test]
    fn reads_dfs_cluster_administrators() {
        let mut map = chip_site();
        map.insert(DFS_ADMIN.into(), "alice,bob hdfs-admins".into());
        let config = ZkfcConfig::parse(&map, None, "hdfs").unwrap();
        assert_eq!(config.admin_acl, "alice,bob hdfs-admins");
    }

    #[test]
    fn refuses_to_start_without_failover_or_a_fence() {
        let mut map = chip_site();
        map.insert(AUTO_FAILOVER.into(), "false".into());
        assert!(ZkfcConfig::parse(&map, Some("nn1"), "hdfs")
            .unwrap_err()
            .to_string()
            .contains("automatic-failover"));
        map.insert(AUTO_FAILOVER.into(), "true".into());
        map.remove(FENCING_METHODS);
        assert!(ZkfcConfig::parse(&map, Some("nn1"), "hdfs").is_err());
        map.insert(FENCING_METHODS.into(), "powershell(Stop-Service)".into());
        let graceful_only = ZkfcConfig::parse(&map, Some("nn1"), "hdfs").unwrap_err();
        assert!(
            graceful_only.to_string().contains("refusing to start"),
            "{graceful_only}"
        );
        assert!(
            graceful_only.to_string().contains("hard"),
            "{graceful_only}"
        );
        map.insert(FENCING_METHODS.into(), "sshfence".into());
        map.remove(SHARED_EDITS);
        let no_edits = ZkfcConfig::parse(&map, Some("nn1"), "hdfs").unwrap_err();
        assert!(
            no_edits.to_string().contains("shared.edits.dir"),
            "{no_edits}"
        );
        map.insert(
            SHARED_EDITS.into(),
            "qjournal://chip003:8485;chip004:8485;chip005:8485/chip-hdfs".into(),
        );
        map.remove(ZK_QUORUM);
        assert!(ZkfcConfig::parse(&map, Some("nn1"), "hdfs")
            .unwrap_err()
            .to_string()
            .contains("ha.zookeeper.quorum"));
    }

    #[test]
    fn fencing_methods_follow_the_breadcrumb_namenode() {
        let mut map = chip_site();
        map.insert(
            "dfs.ha.fencing.methods.chip-hdfs.nn1".into(),
            "shell(echo-nn1)".into(),
        );
        map.insert(
            "dfs.ha.fencing.methods.chip-hdfs.nn2".into(),
            "shell(echo-nn2)".into(),
        );
        let config = ZkfcConfig::parse(&map, Some("nn1"), "hdfs").unwrap();
        assert_eq!(shell_active(&config.peers[0]), "echo-nn1");
        assert_eq!(shell_active(&config.peers[1]), "echo-nn2");
    }

    #[test]
    fn breadcrumb_uses_the_service_rpc_address() {
        let mut map = chip_site();
        map.insert(
            "dfs.namenode.servicerpc-address.chip-hdfs.nn1".into(),
            "chip001:8022".into(),
        );
        map.insert(
            "dfs.namenode.servicerpc-address.chip-hdfs.nn2".into(),
            "chip002:8022".into(),
        );
        let config = ZkfcConfig::parse(&map, Some("nn1"), "hdfs").unwrap();
        assert_eq!(config.rpc_address, "chip001:8022");
        let info = ActiveNodeInfo::decode(&config.data).unwrap();
        assert_eq!(info.port, 8022);
        assert_eq!(config.peers[1].port, 8022);
    }

    #[test]
    fn a_per_namenode_failover_flag_does_not_enable_the_nameservice() {
        let mut map = chip_site();
        map.insert(
            "dfs.ha.automatic-failover.enabled.chip-hdfs".into(),
            "false".into(),
        );
        map.insert(
            "dfs.ha.automatic-failover.enabled.chip-hdfs.nn1".into(),
            "true".into(),
        );
        let err = ZkfcConfig::parse(&map, Some("nn1"), "hdfs").unwrap_err();
        assert!(err.to_string().contains("automatic-failover"), "{err}");
    }

    #[test]
    fn zk_acl_and_auth_use_nameservice_scope() {
        let mut map = chip_site();
        map.insert(ZK_ACL.into(), "world:anyone:rwcda".into());
        map.insert(
            "ha.zookeeper.acl.chip-hdfs".into(),
            "sasl:hdfs:rwcda".into(),
        );
        map.insert(
            "ha.zookeeper.auth.chip-hdfs.nn1".into(),
            "digest:secret".into(),
        );
        let config = ZkfcConfig::parse(&map, Some("nn1"), "hdfs").unwrap();
        assert_eq!(
            config.zk_acl,
            ZkAclSetting::Literal("sasl:hdfs:rwcda".into())
        );
        let auth = config.zk_auth.unwrap();
        assert_eq!(auth.scheme, "digest");
        assert_eq!(auth.auth, b"secret");

        map.insert("ha.zookeeper.acl.chip-hdfs".into(), "".into());
        let empty = ZkfcConfig::parse(&map, Some("nn1"), "hdfs").unwrap();
        assert_eq!(empty.zk_acl, ZkAclSetting::Creator);
    }

    #[test]
    fn tls_required_zk_is_refused_before_connect() {
        let mut map = chip_site();
        map.insert("hadoop.zk.ssl.enabled".into(), "true".into());
        let err = ZkfcConfig::parse(&map, Some("nn1"), "hdfs").unwrap_err();
        assert!(err.to_string().contains("TLS"), "{err}");
        map.insert("hadoop.zk.ssl.enabled".into(), "false".into());
        map.insert(
            "dfs.ha.zkfc.client.ssl.enabled.chip-hdfs".into(),
            "true".into(),
        );
        let err = ZkfcConfig::parse(&map, Some("nn1"), "hdfs").unwrap_err();
        assert!(err.to_string().contains("TLS"), "{err}");
    }

    fn shell_active(peer: &PeerNn) -> &str {
        match &peer.methods[0] {
            FenceMethod::Shell { active, .. } => active,
            other => panic!("expected shell, got {other:?}"),
        }
    }
}
