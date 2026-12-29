use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::keys::{self, is_numeric, is_typed};
use crate::model::HdfsSettings;
use crate::xml::{self, XmlProperty};
use crate::{ConfigError, ConfigWarning, XmlPolicy};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XmlSource {
    pub source: String,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonSource {
    pub source: String,
    pub text: String,
}

#[derive(Debug, Clone)]
pub struct LoadOptions {
    pub user_name: String,
    pub policy: XmlPolicy,
    pub drop_in: bool,
    pub allow_xml: bool,
}

impl LoadOptions {
    #[must_use]
    pub fn for_user(user_name: impl Into<String>) -> Self {
        Self {
            user_name: user_name.into(),
            policy: XmlPolicy::Warn,
            drop_in: true,
            allow_xml: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LoadedConfig {
    pub settings: HdfsSettings,
    /// Hadoop keys we do not model yet, after substitution.
    pub extra: BTreeMap<String, String>,
    pub warnings: Vec<ConfigWarning>,
}

#[derive(Clone)]
struct RawProp {
    value: String,
    is_final: bool,
    origin: String,
}

/// Files the process was asked to read.
#[derive(Debug, Clone)]
pub struct LoadPaths {
    pub json: Option<PathBuf>,
    pub xml_files: Vec<PathBuf>,
    pub options: LoadOptions,
}

pub fn load(
    xml: &[XmlSource],
    json: Option<&JsonSource>,
    options: &LoadOptions,
) -> Result<LoadedConfig, ConfigError> {
    if !xml.is_empty()
        && options.policy == XmlPolicy::RequireOptIn
        && !options.drop_in
        && !options.allow_xml
    {
        return Err(ConfigError::XmlNotAllowed);
    }

    let mut warnings = Vec::new();
    for source in xml {
        warnings.push(ConfigWarning::XmlDeprecated {
            source: source.source.clone(),
        });
    }

    let mut props = BTreeMap::new();
    for (key, value) in HdfsSettings::raw_defaults() {
        apply(&mut props, key, value.to_string(), false, "default")?;
    }
    for source in xml {
        let parsed = xml::parse_configuration_xml(&source.text, &source.source)?;
        apply_xml(&mut props, &parsed, &source.source)?;
    }
    if let Some(source) = json {
        apply_json(&mut props, source)?;
    }

    let expanded = expand_all(&props, &options.user_name)?;
    parse_loaded(expanded, warnings)
}

pub fn load_paths(paths: &LoadPaths) -> Result<LoadedConfig, ConfigError> {
    let mut xml = Vec::with_capacity(paths.xml_files.len());
    for path in &paths.xml_files {
        let text = read_to_string(path)?;
        xml.push(XmlSource {
            source: path.display().to_string(),
            text,
        });
    }
    let json_owned = match &paths.json {
        Some(path) => Some(JsonSource {
            source: path.display().to_string(),
            text: read_to_string(path)?,
        }),
        None => None,
    };
    load(&xml, json_owned.as_ref(), &paths.options)
}

pub fn to_json_pretty(loaded: &LoadedConfig) -> Result<String, ConfigError> {
    let mut value = serde_json::to_value(&loaded.settings).map_err(|err| ConfigError::Json {
        origin: "json".into(),
        message: err.to_string(),
    })?;
    let Some(object) = value.as_object_mut() else {
        return Err(ConfigError::Json {
            origin: "json".into(),
            message: "settings did not serialize to an object".into(),
        });
    };
    for (key, extra) in &loaded.extra {
        object.insert(key.clone(), Value::String(extra.clone()));
    }
    let mut entries: Vec<(String, Value)> =
        object.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    let mut sorted = serde_json::Map::new();
    for (key, item) in entries {
        sorted.insert(key, item);
    }
    let mut text =
        serde_json::to_string_pretty(&Value::Object(sorted)).map_err(|err| ConfigError::Json {
            origin: "json".into(),
            message: err.to_string(),
        })?;
    text.push('\n');
    Ok(text)
}

/// Explicit XML paths win. When none are given, read `core-site.xml` and
/// `hdfs-site.xml` from `hadoop_conf_dir` if those files exist.
#[must_use]
pub fn resolve_xml_files(
    core_site: Option<PathBuf>,
    hdfs_site: Option<PathBuf>,
    extra: Vec<PathBuf>,
    hadoop_conf_dir: Option<&Path>,
) -> Vec<PathBuf> {
    if core_site.is_none() && hdfs_site.is_none() && extra.is_empty() {
        let Some(dir) = hadoop_conf_dir else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for name in ["core-site.xml", "hdfs-site.xml"] {
            let path = dir.join(name);
            if path.is_file() {
                out.push(path);
            }
        }
        return out;
    }
    let mut out = Vec::new();
    if let Some(path) = core_site {
        out.push(path);
    }
    if let Some(path) = hdfs_site {
        out.push(path);
    }
    out.extend(extra);
    out
}

#[must_use]
pub fn current_user_name() -> String {
    if let Ok(user) = std::env::var("HADOOP_USER_NAME") {
        if !user.is_empty() {
            return user;
        }
    }
    if let Ok(user) = std::env::var("USER") {
        if !user.is_empty() {
            return user;
        }
    }
    if let Ok(user) = std::env::var("LOGNAME") {
        if !user.is_empty() {
            return user;
        }
    }
    static OS_USER: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    OS_USER
        .get_or_init(|| {
            if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
                if let Some(euid) = status
                    .lines()
                    .find_map(|line| line.strip_prefix("Uid:"))
                    .and_then(|rest| rest.split_whitespace().nth(1))
                {
                    if let Ok(passwd) = std::fs::read_to_string("/etc/passwd") {
                        for line in passwd.lines() {
                            let mut fields = line.split(':');
                            let name = fields.next().unwrap_or("");
                            let _pw = fields.next();
                            let uid = fields.next().unwrap_or("");
                            if !name.is_empty() && uid == euid {
                                return name.to_string();
                            }
                        }
                    }
                }
            }
            "unknown".to_string()
        })
        .clone()
}

#[must_use]
pub fn hadoop_conf_dir() -> Option<PathBuf> {
    std::env::var_os("HADOOP_CONF_DIR").map(PathBuf::from)
}

/// Flags shared by `hdfs` and the server binaries.
#[derive(Debug, Clone)]
pub struct ConfigFlags {
    pub config: Option<PathBuf>,
    pub core_site: Option<PathBuf>,
    pub hdfs_site: Option<PathBuf>,
    pub extra_xml: Vec<PathBuf>,
    pub drop_in: bool,
    pub allow_xml: bool,
}

pub fn load_from_flags(flags: &ConfigFlags) -> Result<LoadedConfig, ConfigError> {
    let xml_files = resolve_xml_files(
        flags.core_site.clone(),
        flags.hdfs_site.clone(),
        flags.extra_xml.clone(),
        hadoop_conf_dir().as_deref(),
    );
    load_paths(&LoadPaths {
        json: flags.config.clone(),
        xml_files,
        options: LoadOptions {
            user_name: current_user_name(),
            policy: XmlPolicy::Warn,
            drop_in: flags.drop_in,
            allow_xml: flags.allow_xml,
        },
    })
}

fn read_to_string(path: &Path) -> Result<String, ConfigError> {
    fs::read_to_string(path).map_err(|err| ConfigError::Read {
        path: path.display().to_string(),
        message: err.to_string(),
    })
}

fn apply_xml(
    props: &mut BTreeMap<String, RawProp>,
    properties: &[XmlProperty],
    origin: &str,
) -> Result<(), ConfigError> {
    for property in properties {
        apply(
            props,
            &property.name,
            property.value.clone(),
            property.is_final,
            origin,
        )?;
    }
    Ok(())
}

fn apply_json(
    props: &mut BTreeMap<String, RawProp>,
    source: &JsonSource,
) -> Result<(), ConfigError> {
    let value: Value = serde_json::from_str(&source.text).map_err(|err| ConfigError::Json {
        origin: source.source.clone(),
        message: err.to_string(),
    })?;
    let Some(object) = value.as_object() else {
        return Err(ConfigError::Json {
            origin: source.source.clone(),
            message: "configuration must be a JSON object".into(),
        });
    };
    for (key, item) in object {
        let raw = json_to_raw(key, item)?;
        apply(props, key, raw, false, &source.source)?;
    }
    Ok(())
}

fn json_to_raw(key: &str, item: &Value) -> Result<String, ConfigError> {
    if is_numeric(key) {
        let Some(number) = item.as_u64() else {
            return Err(ConfigError::InvalidValue {
                key: key.to_string(),
                message: "expected an unsigned integer".into(),
            });
        };
        return Ok(number.to_string());
    }
    if let Some(flag) = item.as_bool() {
        return Ok(if flag { "true" } else { "false" }.to_string());
    }
    item.as_str()
        .map(ToOwned::to_owned)
        .ok_or_else(|| ConfigError::InvalidValue {
            key: key.to_string(),
            message: "expected a string".into(),
        })
}

fn apply(
    props: &mut BTreeMap<String, RawProp>,
    key: &str,
    value: String,
    is_final: bool,
    origin: &str,
) -> Result<(), ConfigError> {
    if let Some(previous) = props.get(key) {
        if previous.is_final && previous.value != value {
            return Err(ConfigError::FinalOverride {
                key: key.to_string(),
                previous: previous.origin.clone(),
                attempted: origin.to_string(),
            });
        }
        if previous.is_final {
            return Ok(());
        }
    }
    props.insert(
        key.to_string(),
        RawProp {
            value,
            is_final,
            origin: origin.to_string(),
        },
    );
    Ok(())
}

fn expand_all(
    props: &BTreeMap<String, RawProp>,
    user_name: &str,
) -> Result<BTreeMap<String, String>, ConfigError> {
    let mut cache = BTreeMap::new();
    let keys: Vec<String> = props.keys().cloned().collect();
    for key in keys {
        expand_key(&key, props, user_name, &mut cache, &mut Vec::new())?;
    }
    Ok(cache)
}

fn expand_key(
    key: &str,
    props: &BTreeMap<String, RawProp>,
    user_name: &str,
    cache: &mut BTreeMap<String, String>,
    stack: &mut Vec<String>,
) -> Result<String, ConfigError> {
    if stack.iter().any(|seen| seen == key) {
        return Err(ConfigError::BadReference {
            key: key.to_string(),
        });
    }
    if let Some(done) = cache.get(key) {
        return Ok(done.clone());
    }
    let raw = if let Some(prop) = props.get(key) {
        prop.value.clone()
    } else if key == "user.name" {
        user_name.to_string()
    } else {
        return Ok(format!("${{{key}}}"));
    };
    stack.push(key.to_string());
    let expanded = expand_text(&raw, key, props, user_name, cache, stack)?;
    stack.pop();
    cache.insert(key.to_string(), expanded.clone());
    Ok(expanded)
}

fn expand_text(
    raw: &str,
    owner: &str,
    props: &BTreeMap<String, RawProp>,
    user_name: &str,
    cache: &mut BTreeMap<String, String>,
    stack: &mut Vec<String>,
) -> Result<String, ConfigError> {
    let mut out = String::new();
    let mut rest = raw;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else {
            return Err(ConfigError::BadReference {
                key: owner.to_string(),
            });
        };
        let name = &after[..end];
        if name.is_empty() {
            return Err(ConfigError::BadReference {
                key: owner.to_string(),
            });
        }
        out.push_str(&expand_key(name, props, user_name, cache, stack)?);
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

fn parse_loaded(
    expanded: BTreeMap<String, String>,
    warnings: Vec<ConfigWarning>,
) -> Result<LoadedConfig, ConfigError> {
    let settings = HdfsSettings {
        fs_default_fs: require(&expanded, keys::FS_DEFAULT_FS, false)?,
        dfs_replication: parse_replication(&require(&expanded, keys::DFS_REPLICATION, false)?)?,
        dfs_blocksize: parse_byte_size(
            keys::DFS_BLOCKSIZE,
            &require(&expanded, keys::DFS_BLOCKSIZE, false)?,
        )?,
        dfs_bytes_per_checksum: parse_bytes_per_checksum(&require(
            &expanded,
            keys::DFS_BYTES_PER_CHECKSUM,
            false,
        )?)?,
        dfs_namenode_rpc_address: require(&expanded, keys::DFS_NAMENODE_RPC_ADDRESS, true)?,
        dfs_namenode_name_dir: require(&expanded, keys::DFS_NAMENODE_NAME_DIR, false)?,
        dfs_datanode_data_dir: require(&expanded, keys::DFS_DATANODE_DATA_DIR, false)?,
        dfs_datanode_address: require(&expanded, keys::DFS_DATANODE_ADDRESS, false)?,
        dfs_datanode_ipc_address: require(&expanded, keys::DFS_DATANODE_IPC_ADDRESS, false)?,
        dfs_datanode_http_address: require(&expanded, keys::DFS_DATANODE_HTTP_ADDRESS, false)?,
        dfs_datanode_hostname: require(&expanded, keys::DFS_DATANODE_HOSTNAME, true)?,
        dfs_journalnode_rpc_address: require(&expanded, keys::DFS_JOURNALNODE_RPC_ADDRESS, false)?,
        dfs_journalnode_http_address: require(
            &expanded,
            keys::DFS_JOURNALNODE_HTTP_ADDRESS,
            false,
        )?,
        dfs_journalnode_edits_dir: require(&expanded, keys::DFS_JOURNALNODE_EDITS_DIR, false)?,
        dfs_heartbeat_interval_sec: parse_seconds(
            keys::DFS_HEARTBEAT_INTERVAL,
            &require(&expanded, keys::DFS_HEARTBEAT_INTERVAL, false)?,
        )?,
        dfs_checksum_type: parse_checksum(&require(&expanded, keys::DFS_CHECKSUM_TYPE, false)?)?,
        hadoop_security_authentication: parse_authentication(&require(
            &expanded,
            keys::HADOOP_SECURITY_AUTHENTICATION,
            false,
        )?)?,
        dfs_pqe_key_file: require(&expanded, keys::DFS_PQE_KEY_FILE, true)?,
        dfs_pqe_truststore_file: require(&expanded, keys::DFS_PQE_TRUSTSTORE_FILE, true)?,
        dfs_pqe_cipher: parse_pqe_cipher(&require(&expanded, keys::DFS_PQE_CIPHER, false)?)?,
        dfs_block_access_token_enable: parse_bool(
            keys::DFS_BLOCK_ACCESS_TOKEN_ENABLE,
            &require(&expanded, keys::DFS_BLOCK_ACCESS_TOKEN_ENABLE, false)?,
        )?,
        dfs_encrypt_data_transfer: parse_bool(
            keys::DFS_ENCRYPT_DATA_TRANSFER,
            &require(&expanded, keys::DFS_ENCRYPT_DATA_TRANSFER, false)?,
        )?,
        dfs_encrypt_data_transfer_cipher_suites: parse_transfer_cipher_suites(&require(
            &expanded,
            keys::DFS_ENCRYPT_DATA_TRANSFER_CIPHER_SUITES,
            true,
        )?)?,
        dfs_block_access_key_update_interval_min: parse_minutes(
            keys::DFS_BLOCK_ACCESS_KEY_UPDATE_INTERVAL,
            &require(&expanded, keys::DFS_BLOCK_ACCESS_KEY_UPDATE_INTERVAL, false)?,
        )?,
        dfs_block_access_token_lifetime_min: parse_minutes(
            keys::DFS_BLOCK_ACCESS_TOKEN_LIFETIME,
            &require(&expanded, keys::DFS_BLOCK_ACCESS_TOKEN_LIFETIME, false)?,
        )?,
    };
    let extra = expanded
        .into_iter()
        .filter(|(key, _)| !is_typed(key))
        .collect();
    Ok(LoadedConfig {
        settings,
        extra,
        warnings,
    })
}

fn require(
    map: &BTreeMap<String, String>,
    key: &str,
    allow_empty: bool,
) -> Result<String, ConfigError> {
    let value = map.get(key).ok_or_else(|| ConfigError::Missing {
        key: key.to_string(),
    })?;
    if !allow_empty && value.is_empty() {
        return Err(ConfigError::InvalidValue {
            key: key.to_string(),
            message: "must not be empty".into(),
        });
    }
    Ok(value.clone())
}

fn parse_replication(raw: &str) -> Result<u32, ConfigError> {
    let value: u32 = raw.parse().map_err(|_| ConfigError::InvalidValue {
        key: keys::DFS_REPLICATION.to_string(),
        message: format!("expected an integer, got {raw}"),
    })?;
    if value == 0 {
        return Err(ConfigError::InvalidValue {
            key: keys::DFS_REPLICATION.to_string(),
            message: "must be at least 1".into(),
        });
    }
    Ok(value)
}

fn parse_byte_size(key: &str, raw: &str) -> Result<u64, ConfigError> {
    let raw = raw.trim();
    let split = raw
        .find(|ch: char| ch.is_ascii_alphabetic())
        .unwrap_or(raw.len());
    let (number, suffix) = raw.split_at(split);
    let factor: u64 = match suffix.to_ascii_lowercase().as_str() {
        "" => 1,
        "k" => 1024,
        "m" => 1024 * 1024,
        "g" => 1024 * 1024 * 1024,
        "t" => 1024u64.pow(4),
        "p" => 1024u64.pow(5),
        "e" => 1024u64.pow(6),
        _ => {
            return Err(ConfigError::InvalidValue {
                key: key.to_string(),
                message: format!("unknown size suffix in {raw}"),
            })
        }
    };
    let count: u64 = number.parse().map_err(|_| ConfigError::InvalidValue {
        key: key.to_string(),
        message: format!("expected a size, got {raw}"),
    })?;
    if count == 0 {
        return Err(ConfigError::InvalidValue {
            key: key.to_string(),
            message: "must be at least 1 byte".into(),
        });
    }
    count
        .checked_mul(factor)
        .ok_or_else(|| ConfigError::InvalidValue {
            key: key.to_string(),
            message: format!("{raw} overflows u64"),
        })
}

fn parse_seconds(key: &str, raw: &str) -> Result<u64, ConfigError> {
    let raw = raw.trim();
    let split = raw
        .find(|ch: char| ch.is_ascii_alphabetic())
        .unwrap_or(raw.len());
    let (number, suffix) = raw.split_at(split);
    let count: u64 = number.parse().map_err(|_| ConfigError::InvalidValue {
        key: key.to_string(),
        message: format!("expected a duration, got {raw}"),
    })?;
    let seconds = match suffix.to_ascii_lowercase().as_str() {
        "" | "s" => Some(count),
        "ms" => {
            if !count.is_multiple_of(1000) {
                return Err(ConfigError::InvalidValue {
                    key: key.to_string(),
                    message: format!("{raw} is not a whole number of seconds"),
                });
            }
            Some(count / 1000)
        }
        "m" => count.checked_mul(60),
        "h" => count.checked_mul(3_600),
        "d" => count.checked_mul(86_400),
        _ => {
            return Err(ConfigError::InvalidValue {
                key: key.to_string(),
                message: format!("unknown duration suffix in {raw}"),
            })
        }
    };
    let Some(seconds) = seconds else {
        return Err(ConfigError::InvalidValue {
            key: key.to_string(),
            message: format!("{raw} overflows u64"),
        });
    };
    if seconds == 0 {
        return Err(ConfigError::InvalidValue {
            key: key.to_string(),
            message: "must be at least 1 second".into(),
        });
    }
    Ok(seconds)
}

fn parse_bytes_per_checksum(raw: &str) -> Result<u32, ConfigError> {
    let value: u32 = raw.trim().parse().map_err(|_| ConfigError::InvalidValue {
        key: keys::DFS_BYTES_PER_CHECKSUM.to_string(),
        message: format!("expected an integer, got {raw}"),
    })?;
    if value == 0 {
        return Err(ConfigError::InvalidValue {
            key: keys::DFS_BYTES_PER_CHECKSUM.to_string(),
            message: "must be at least 1".into(),
        });
    }
    Ok(value)
}

fn parse_checksum(raw: &str) -> Result<String, ConfigError> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "CRC32C" => Ok("CRC32C".to_string()),
        "CRC32" => Ok("CRC32".to_string()),
        "NULL" => Ok("NULL".to_string()),
        _ => Err(ConfigError::InvalidValue {
            key: keys::DFS_CHECKSUM_TYPE.to_string(),
            message: format!("expected CRC32C, CRC32, or NULL, got {raw}"),
        }),
    }
}

fn parse_authentication(raw: &str) -> Result<String, ConfigError> {
    hdfs_pqe::AlgorithmValidator::authentication(raw).map_err(|err| ConfigError::InvalidValue {
        key: keys::HADOOP_SECURITY_AUTHENTICATION.to_string(),
        message: err.to_string(),
    })?;
    Ok(raw.trim().to_ascii_lowercase())
}

fn parse_pqe_cipher(raw: &str) -> Result<String, ConfigError> {
    let cipher =
        hdfs_pqe::AlgorithmValidator::cipher(raw).map_err(|err| ConfigError::InvalidValue {
            key: keys::DFS_PQE_CIPHER.to_string(),
            message: err.to_string(),
        })?;
    Ok(cipher.as_str().to_string())
}

fn parse_bool(key: &str, raw: &str) -> Result<bool, ConfigError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(ConfigError::InvalidValue {
            key: key.to_string(),
            message: format!("expected true or false, got {raw}"),
        }),
    }
}

fn parse_minutes(key: &str, raw: &str) -> Result<u64, ConfigError> {
    let value: u64 = raw.trim().parse().map_err(|_| ConfigError::InvalidValue {
        key: key.to_string(),
        message: format!("expected minutes, got {raw}"),
    })?;
    if value == 0 {
        return Err(ConfigError::InvalidValue {
            key: key.to_string(),
            message: "must be at least 1 minute".into(),
        });
    }
    Ok(value)
}

fn parse_transfer_cipher_suites(raw: &str) -> Result<String, ConfigError> {
    let cipher = hdfs_pqe::parse_cipher_suites(raw).map_err(|err| ConfigError::InvalidValue {
        key: keys::DFS_ENCRYPT_DATA_TRANSFER_CIPHER_SUITES.to_string(),
        message: err.to_string(),
    })?;
    Ok(cipher.as_str().to_string())
}

/// True when a Hadoop/HDFS configuration key may carry credentials or secret material
/// and must be redacted before diagnostic output (such as `/conf`).
#[must_use]
pub fn is_secret_key(key: &str) -> bool {
    let lower = key.trim().to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "hadoop.security.authentication"
            | "hadoop.security.authorization"
            | "dfs.block.access.token.enable"
            | "dfs.block.access.token.lifetime"
            | "dfs.block.access.key.update.interval"
            | "dfs.pqe.cipher"
            | "dfs.encrypt.data.transfer"
            | "dfs.encrypt.data.transfer.cipher.suites"
            | "dfs.permissions.enabled"
            | "dfs.permissions.superusergroup"
    ) {
        return false;
    }
    if lower == "ha.zookeeper.auth" || lower.ends_with(".zookeeper.auth") {
        return true;
    }
    [
        "password",
        "passwd",
        "secret",
        "passphrase",
        "credential",
        "private",
        "apikey",
        "api_key",
        "api-key",
        ".auth",
        "token",
    ]
    .iter()
    .any(|needle| lower.contains(needle))
}

/// Return `"<redacted>"` when `key` is a secret property, otherwise `value`.
#[must_use]
pub fn redact_value<'a>(key: &str, value: &'a str) -> &'a str {
    if is_secret_key(key) {
        "<redacted>"
    } else {
        value
    }
}

/// Clone a property map with all secret values replaced by `"<redacted>"`.
#[must_use]
pub fn redacted_properties(props: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    props
        .iter()
        .map(|(k, v)| (k.clone(), redact_value(k, v).to_string()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn xml(source: &str, body: &str) -> XmlSource {
        XmlSource {
            source: source.to_string(),
            text: body.to_string(),
        }
    }

    #[test]
    fn defaults_expand_user_name() {
        let loaded = load(&[], None, &LoadOptions::for_user("ada")).unwrap();
        assert_eq!(loaded.settings.fs_default_fs, "file:///");
        assert_eq!(loaded.settings.dfs_replication, 3);
        assert_eq!(loaded.settings.dfs_blocksize, 134_217_728);
        assert_eq!(loaded.settings.dfs_bytes_per_checksum, 512);
        assert_eq!(loaded.settings.dfs_checksum_type, "CRC32C");
        assert_eq!(loaded.settings.dfs_datanode_address, "0.0.0.0:9866");
        assert_eq!(loaded.settings.dfs_datanode_ipc_address, "0.0.0.0:9867");
        assert_eq!(
            loaded.settings.dfs_namenode_name_dir,
            "file:///tmp/hadoop-ada/dfs/name"
        );
        assert_eq!(
            loaded.extra.get("hadoop.tmp.dir").map(String::as_str),
            Some("/tmp/hadoop-ada")
        );
        assert!(loaded.warnings.is_empty());
    }

    #[test]
    fn later_xml_overrides_and_json_overrides_non_final() {
        let core = xml(
            "core-site.xml",
            "<configuration><property><name>fs.defaultFS</name><value>hdfs://nn:8020</value></property></configuration>",
        );
        let site = xml(
            "hdfs-site.xml",
            "<configuration><property><name>dfs.replication</name><value>2</value></property><property><name>dfs.blocksize</name><value>128m</value></property></configuration>",
        );
        let json = JsonSource {
            source: "hdfs.json".into(),
            text: r#"{"dfs.replication": 1}"#.into(),
        };
        let loaded = load(&[core, site], Some(&json), &LoadOptions::for_user("ada")).unwrap();
        assert_eq!(loaded.settings.fs_default_fs, "hdfs://nn:8020");
        assert_eq!(loaded.settings.dfs_replication, 1);
        assert_eq!(loaded.settings.dfs_blocksize, 128 * 1024 * 1024);
        assert_eq!(loaded.warnings.len(), 2);
    }

    #[test]
    fn final_property_rejects_a_later_override() {
        let core = xml(
            "core-site.xml",
            "<configuration><property><name>dfs.replication</name><value>3</value><final>true</final></property></configuration>",
        );
        let json = JsonSource {
            source: "hdfs.json".into(),
            text: r#"{"dfs.replication": 1}"#.into(),
        };
        let err = load(&[core], Some(&json), &LoadOptions::for_user("ada")).unwrap_err();
        assert!(matches!(err, ConfigError::FinalOverride { .. }));
    }

    #[test]
    fn drop_in_keeps_xml_when_opt_in_is_required() {
        let core = xml(
            "core-site.xml",
            "<configuration><property><name>fs.defaultFS</name><value>hdfs://nn:8020</value></property></configuration>",
        );
        let mut options = LoadOptions::for_user("ada");
        options.policy = XmlPolicy::RequireOptIn;
        options.drop_in = false;
        assert_eq!(
            load(std::slice::from_ref(&core), None, &options).unwrap_err(),
            ConfigError::XmlNotAllowed
        );
        options.drop_in = true;
        let loaded = load(&[core], None, &options).unwrap();
        assert_eq!(loaded.settings.fs_default_fs, "hdfs://nn:8020");
        assert!(matches!(
            &loaded.warnings[0],
            ConfigWarning::XmlDeprecated { source } if source == "core-site.xml"
        ));
    }

    #[test]
    fn heartbeat_suffix_and_bad_checksum() {
        let site = xml(
            "hdfs-site.xml",
            "<configuration><property><name>dfs.heartbeat.interval</name><value>2m</value></property></configuration>",
        );
        let loaded = load(&[site], None, &LoadOptions::for_user("ada")).unwrap();
        assert_eq!(loaded.settings.dfs_heartbeat_interval_sec, 120);

        let bad = JsonSource {
            source: "hdfs.json".into(),
            text: r#"{"dfs.checksum.type": "md5"}"#.into(),
        };
        assert!(load(&[], Some(&bad), &LoadOptions::for_user("ada")).is_err());
    }

    #[test]
    fn cyclic_reference_fails() {
        let site = xml(
            "hdfs-site.xml",
            "<configuration><property><name>a</name><value>${b}</value></property><property><name>b</name><value>${a}</value></property></configuration>",
        );
        assert!(matches!(
            load(&[site], None, &LoadOptions::for_user("ada")).unwrap_err(),
            ConfigError::BadReference { .. }
        ));
    }

    #[test]
    fn checksum_defaults_and_overrides_load() {
        let loaded = load(&[], None, &LoadOptions::for_user("ada")).unwrap();
        assert_eq!(loaded.settings.dfs_bytes_per_checksum, 512);
        assert_eq!(loaded.settings.dfs_checksum_type, "CRC32C");
        let site = xml(
            "hdfs-site.xml",
            "<configuration><property><name>dfs.bytes-per-checksum</name><value>1024</value></property><property><name>dfs.checksum.type</name><value>CRC32</value></property></configuration>",
        );
        let loaded = load(&[site], None, &LoadOptions::for_user("ada")).unwrap();
        assert_eq!(loaded.settings.dfs_bytes_per_checksum, 1024);
        assert_eq!(loaded.settings.dfs_checksum_type, "CRC32");
    }

    #[test]
    fn security_defaults_to_simple_and_rejects_kerberos() {
        let loaded = load(&[], None, &LoadOptions::for_user("ada")).unwrap();
        assert_eq!(loaded.settings.hadoop_security_authentication, "simple");
        assert_eq!(loaded.settings.dfs_pqe_cipher, "AES-256-GCM");
        let bad = JsonSource {
            source: "hdfs.json".into(),
            text: r#"{"hadoop.security.authentication": "kerberos"}"#.into(),
        };
        assert!(load(&[], Some(&bad), &LoadOptions::for_user("ada")).is_err());
        let weak = JsonSource {
            source: "hdfs.json".into(),
            text: r#"{"dfs.pqe.cipher": "AES-128-GCM"}"#.into(),
        };
        assert!(load(&[], Some(&weak), &LoadOptions::for_user("ada")).is_err());
        let pqe = JsonSource {
            source: "hdfs.json".into(),
            text: r#"{"hadoop.security.authentication": "pqe", "dfs.pqe.cipher": "CHACHA20-POLY1305"}"#
                .into(),
        };
        let loaded = load(&[], Some(&pqe), &LoadOptions::for_user("ada")).unwrap();
        assert_eq!(loaded.settings.hadoop_security_authentication, "pqe");
        assert_eq!(loaded.settings.dfs_pqe_cipher, "CHACHA20-POLY1305");
    }

    #[test]
    fn block_tokens_and_transfer_encryption_default_off_and_reject_weak_suites() {
        let loaded = load(&[], None, &LoadOptions::for_user("ada")).unwrap();
        assert!(!loaded.settings.dfs_block_access_token_enable);
        assert!(!loaded.settings.dfs_encrypt_data_transfer);
        assert_eq!(
            loaded.settings.dfs_encrypt_data_transfer_cipher_suites,
            "AES-256-GCM"
        );
        assert_eq!(
            loaded.settings.dfs_block_access_key_update_interval_min,
            600
        );
        assert_eq!(loaded.settings.dfs_block_access_token_lifetime_min, 600);
        for suite in ["AES/CTR/NoPadding", "AES-128-GCM", "3DES", "RC4", "AES-128"] {
            let bad = JsonSource {
                source: "hdfs.json".into(),
                text: format!(r#"{{"dfs.encrypt.data.transfer.cipher.suites": "{suite}"}}"#),
            };
            assert!(
                load(&[], Some(&bad), &LoadOptions::for_user("ada")).is_err(),
                "{suite} must be rejected"
            );
        }
        let ok = JsonSource {
            source: "hdfs.json".into(),
            text: r#"{"dfs.block.access.token.enable": true, "dfs.encrypt.data.transfer": true, "dfs.encrypt.data.transfer.cipher.suites": "CHACHA20-POLY1305"}"#.into(),
        };
        let loaded = load(&[], Some(&ok), &LoadOptions::for_user("ada")).unwrap();
        assert!(loaded.settings.dfs_block_access_token_enable);
        assert!(loaded.settings.dfs_encrypt_data_transfer);
        assert_eq!(
            loaded.settings.dfs_encrypt_data_transfer_cipher_suites,
            "CHACHA20-POLY1305"
        );
    }
}

#[cfg(test)]
mod security_tests {
    use super::*;

    #[test]
    fn redacts_secrets_in_conf_properties() {
        assert!(is_secret_key("ha.zookeeper.auth"));
        assert!(is_secret_key("ssl.server.keystore.password"));
        assert!(is_secret_key("dfs.pqe.private.key"));
        assert!(!is_secret_key("dfs.replication"));
        assert_eq!(
            redact_value("ha.zookeeper.auth", "digest:hdfs:s3cr3t"),
            "<redacted>"
        );
        assert_eq!(redact_value("dfs.replication", "3"), "3");
    }
}
