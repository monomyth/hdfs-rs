//! Hadoop 3.5.0 ZKFC keys. Values stay in the untyped config map.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use crate::active_info::{working_dir, ActiveNodeInfo, DEFAULT_PARENT};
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
    pub methods: Vec<FenceMethod>,
    pub user: String,
    pub rpc_address: String,
    pub zk_acl: String,
    pub zk_auth: Option<ZkAuth>,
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
        if !parse_bool(required(map, AUTO_FAILOVER, &nameservice, &namenode_id)?) {
            return Err(ZkfcError::msg(
                "dfs.ha.automatic-failover.enabled is not true",
            ));
        }
        let methods =
            parse_fencing_methods(required(map, FENCING_METHODS, &nameservice, &namenode_id)?)?;
        let peers = peers(map, &nameservice)?;
        let local = peers
            .iter()
            .find(|peer| peer.id == namenode_id)
            .ok_or_else(|| {
                ZkfcError::msg(format!(
                    "namenode {namenode_id} is not in dfs.ha.namenodes.{nameservice}"
                ))
            })?;
        let zkfc_port = i32::try_from(millis_opt(
            map,
            ZKFC_PORT,
            &nameservice,
            &namenode_id,
            u64::try_from(ZKFC_PORT_DEFAULT).unwrap_or(8019),
        ))
        .unwrap_or(ZKFC_PORT_DEFAULT);
        let local_host = local.host.clone();
        let local_port = local.port;
        let info = ActiveNodeInfo::try_new(
            nameservice.clone(),
            namenode_id.clone(),
            local_host.clone(),
            i32::from(local_port),
            zkfc_port,
        )?;
        let parent = extra(map, ZK_PARENT, &nameservice, &namenode_id).unwrap_or(DEFAULT_PARENT);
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
            nameservice,
            namenode_id,
            data: info.encode(),
            peers,
            methods,
            user: if user.is_empty() {
                "hdfs".to_string()
            } else {
                user.to_string()
            },
            rpc_address: format!("{local_host}:{local_port}"),
            zk_acl: extra(map, ZK_ACL, "", "")
                .unwrap_or(ACL_DEFAULT)
                .to_string(),
            zk_auth: zk_auth(map)?,
        })
    }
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
        let addr_key = format!("dfs.namenode.rpc-address.{nameservice}.{id}");
        let addr = map.get(&addr_key).map(String::as_str).unwrap_or("").trim();
        let (host, port) = split_host_port(addr)
            .map_err(|_| ZkfcError::msg(format!("{addr_key} must be host:port")))?;
        peers.push(PeerNn {
            id: id.to_string(),
            host,
            port,
        });
    }
    if peers.is_empty() {
        return Err(ZkfcError::msg(format!("{key} is empty")));
    }
    Ok(peers)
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

fn zk_auth(map: &BTreeMap<String, String>) -> Result<Option<ZkAuth>, ZkfcError> {
    let Some(raw) = map
        .get(ZK_AUTH)
        .map(|value| value.trim())
        .filter(|v| !v.is_empty())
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
        assert_eq!(info.namenode_id, "nn1");
        assert!(config.zk_auth.is_none());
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
        map.insert(FENCING_METHODS.into(), "sshfence".into());
        map.remove(ZK_QUORUM);
        assert!(ZkfcConfig::parse(&map, Some("nn1"), "hdfs")
            .unwrap_err()
            .to_string()
            .contains("ha.zookeeper.quorum"));
    }
}
