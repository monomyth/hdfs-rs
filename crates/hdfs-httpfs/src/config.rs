//! HttpFS configuration matching Apache Hadoop 3.5.0 `httpfs-default.xml` and `httpfs-site.xml`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use hdfs_config::{current_user_name, load_paths, LoadOptions, LoadPaths, LoadedConfig};
use quick_xml::events::Event;
use quick_xml::Reader;

/// Access mode for HttpFS (`httpfs.access.mode`), matching `HttpFSServer.AccessMode`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccessMode {
    ReadWrite,
    ReadOnly,
}

impl AccessMode {
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "read-write" | "readwrite" => Ok(Self::ReadWrite),
            "read-only" | "readonly" => Ok(Self::ReadOnly),
            other => Err(format!("invalid httpfs.access.mode: {other}")),
        }
    }
}

/// Proxy-user rule for a single real user (`httpfs.proxyuser.<user>.{hosts,groups,users}`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProxyUserRule {
    pub hosts: Vec<String>,
    pub groups: Vec<String>,
    pub users: Vec<String>,
}

/// Complete runtime configuration for `hdfs-httpfs`.
#[derive(Clone, Debug)]
pub struct HttpFsConfig {
    pub bind_host: String,
    pub bind_port: u16,
    pub access_mode: AccessMode,
    pub ssl_enabled: bool,
    pub tls_cert: Option<PathBuf>,
    pub tls_key: Option<PathBuf>,
    pub anonymous_allowed: bool,
    pub buffer_size: usize,
    pub max_upload_bytes: usize,
    pub signature_secret: Vec<u8>,
    pub proxyusers: BTreeMap<String, ProxyUserRule>,
    pub administrators: BTreeSet<String>,
    pub hdfs: LoadedConfig,
}

impl HttpFsConfig {
    /// Load HttpFS + HDFS configuration from `config_dir` (and optional `httpfs-site.xml`).
    pub fn load(
        config_dir: Option<&Path>,
        namenode_override: Option<&str>,
    ) -> Result<Self, String> {
        let mut props = BTreeMap::new();
        if let Some(dir) = config_dir {
            for name in ["core-site.xml", "hdfs-site.xml", "httpfs-site.xml"] {
                let p = dir.join(name);
                if p.exists() {
                    let parsed = parse_hadoop_xml(&p)?;
                    props.extend(parsed);
                }
            }
        }

        // If httpfs.hadoop.config.dir is set, load HDFS config from there; otherwise config_dir.
        let hadoop_conf_dir = props
            .get("httpfs.hadoop.config.dir")
            .filter(|v| !v.trim().is_empty())
            .map(PathBuf::from)
            .or_else(|| config_dir.map(Path::to_path_buf));

        let mut xml_files = Vec::new();
        if let Some(ref dir) = hadoop_conf_dir {
            for name in ["core-site.xml", "hdfs-site.xml"] {
                let p = dir.join(name);
                if p.exists() {
                    xml_files.push(p);
                }
            }
        }
        let mut options = LoadOptions::for_user(current_user_name());
        options.allow_xml = true;
        let load_paths_cfg = LoadPaths {
            json: None,
            xml_files,
            options,
        };
        let mut hdfs = load_paths(&load_paths_cfg)
            .map_err(|err| format!("failed to load HDFS config: {err}"))?;
        if let Some(nn) = namenode_override {
            let trimmed = nn.trim();
            if !trimmed.is_empty() {
                let addr = trimmed
                    .strip_prefix("hdfs://")
                    .unwrap_or(trimmed)
                    .trim_end_matches('/');
                hdfs.settings.dfs_namenode_rpc_address = addr.to_string();
                hdfs.settings.fs_default_fs = format!("hdfs://{addr}");
            }
        }

        let bind_host = props
            .get("httpfs.http.hostname")
            .cloned()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "0.0.0.0".to_string());

        let bind_port = props
            .get("httpfs.http.port")
            .map(|v| {
                v.trim()
                    .parse::<u16>()
                    .map_err(|e| format!("invalid httpfs.http.port {v:?}: {e}"))
            })
            .transpose()?
            .unwrap_or(14000);

        let access_mode = match props.get("httpfs.access.mode") {
            Some(v) if !v.trim().is_empty() => AccessMode::parse(v)?,
            _ => AccessMode::ReadWrite,
        };

        let ssl_enabled = props
            .get("httpfs.ssl.enabled")
            .map(|v| v.trim().eq_ignore_ascii_case("true"))
            .unwrap_or(false);

        let tls_cert = props
            .get("httpfs.ssl.cert")
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from);
        let tls_key = props
            .get("httpfs.ssl.key")
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from);

        let anonymous_allowed = props
            .get("hadoop.http.authentication.simple.anonymous.allowed")
            .or_else(|| props.get("httpfs.authentication.simple.anonymous.allowed"))
            .map(|v| v.trim().eq_ignore_ascii_case("true"))
            .unwrap_or(false);

        let buffer_size = props
            .get("httpfs.buffer.size")
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(4096);

        let max_upload_bytes = props
            .get("httpfs.max.upload.bytes")
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(512 * 1024 * 1024);

        let signature_secret = load_signature_secret(&props, config_dir);
        let proxyusers = parse_proxyusers(&props);
        let administrators = props
            .get("httpfs.http.administrators")
            .map(|v| {
                v.split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();

        Ok(Self {
            bind_host,
            bind_port,
            access_mode,
            ssl_enabled,
            tls_cert,
            tls_key,
            anonymous_allowed,
            buffer_size,
            max_upload_bytes,
            signature_secret,
            proxyusers,
            administrators,
            hdfs,
        })
    }
}

fn load_signature_secret(props: &BTreeMap<String, String>, config_dir: Option<&Path>) -> Vec<u8> {
    if let Some(secret_path) = props
        .get("hadoop.http.authentication.signature.secret.file")
        .filter(|v| !v.trim().is_empty() && !v.contains("${"))
    {
        if let Ok(bytes) = fs::read(secret_path) {
            if !bytes.is_empty() {
                return bytes;
            }
        }
    }
    if let Some(dir) = config_dir {
        let default_file = dir.join("httpfs-signature.secret");
        if let Ok(bytes) = fs::read(default_file) {
            if !bytes.is_empty() {
                return bytes;
            }
        }
    }
    let mut random = vec![0u8; 32];
    if getrandom::fill(&mut random).is_err() {
        random = b"hdfs-httpfs-fallback-ephemeral-secret".to_vec();
    }
    random
}

fn parse_proxyusers(props: &BTreeMap<String, String>) -> BTreeMap<String, ProxyUserRule> {
    let mut rules: BTreeMap<String, ProxyUserRule> = BTreeMap::new();
    for (key, value) in props {
        let Some(rest) = key.strip_prefix("httpfs.proxyuser.") else {
            continue;
        };
        let Some((user, field)) = rest.rsplit_once('.') else {
            continue;
        };
        if user.is_empty() || user == "#USER#" {
            continue;
        }
        let items: Vec<String> = value
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        let entry = rules.entry(user.to_string()).or_default();
        match field {
            "hosts" => entry.hosts = items,
            "groups" => entry.groups = items,
            "users" => entry.users = items,
            _ => {}
        }
    }
    rules
}

/// Parse a standard Hadoop `<configuration><property><name>..</name><value>..</value></property></configuration>` XML file.
pub fn parse_hadoop_xml(path: &Path) -> Result<BTreeMap<String, String>, String> {
    let content =
        fs::read_to_string(path).map_err(|e| format!("failed to read {}: {e}", path.display()))?;
    let mut reader = Reader::from_str(&content);
    reader.config_mut().trim_text(true);

    let mut out = BTreeMap::new();
    let mut in_property = false;
    let mut current_tag = String::new();
    let mut cur_name = String::new();
    let mut cur_value = String::new();

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let tag = String::from_utf8_lossy(e.name().as_ref()).to_string();
                if tag == "property" {
                    in_property = true;
                    cur_name.clear();
                    cur_value.clear();
                } else if in_property {
                    current_tag = tag;
                }
            }
            Ok(Event::End(e)) => {
                let tag = String::from_utf8_lossy(e.name().as_ref()).to_string();
                if tag == "property" && in_property {
                    if !cur_name.is_empty() {
                        out.insert(cur_name.clone(), cur_value.clone());
                    }
                    in_property = false;
                    current_tag.clear();
                } else if in_property && tag == current_tag {
                    current_tag.clear();
                }
            }
            Ok(Event::Text(e)) => {
                if in_property {
                    let text = e.unescape().map_err(|err| err.to_string())?;
                    match current_tag.as_str() {
                        "name" => cur_name.push_str(&text),
                        "value" => cur_value.push_str(&text),
                        _ => {}
                    }
                }
            }
            Ok(Event::Eof) => break,
            Err(e) => return Err(format!("XML parse error in {}: {e}", path.display())),
            _ => {}
        }
    }
    Ok(out)
}
