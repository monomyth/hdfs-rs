//! HDFS transparent encryption (encryption zones), ported from Hadoop 3.5.0
//! `EncryptionZoneManager`, `FSDirEncryptionZoneOp`, and `KMSClientProvider`.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::{Mutex, OnceLock, RwLock};
use std::time::Duration;

use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use base64::Engine as _;
use hdfs_proto::vendor::hadoop::hdfs::{
    CipherSuiteProto, CryptoProtocolVersionProto, EncryptionZoneProto, FileEncryptionInfoProto,
    PerFileEncryptionInfoProto, ZoneEncryptionInfoProto,
};
use hdfs_proto::HdfsError;
use prost::Message as _;

use crate::kms_tls::{self, KmsTlsConfig};
use crate::namespace::XAttrRecord;
use crate::xattr::NS_RAW;

/// `HdfsServerConstants.CRYPTO_XATTR_ENCRYPTION_ZONE` without the `raw.` prefix.
pub const CRYPTO_XATTR_ENCRYPTION_ZONE_NAME: &str = "hdfs.crypto.encryption.zone";
/// `HdfsServerConstants.CRYPTO_XATTR_FILE_ENCRYPTION_INFO` without the `raw.` prefix.
pub const CRYPTO_XATTR_FILE_ENCRYPTION_INFO_NAME: &str = "hdfs.crypto.file.encryption.info";

/// `DFSConfigKeys.DFS_NAMENODE_LIST_ENCRYPTION_ZONES_NUM_RESPONSES_DEFAULT`.
pub const DEFAULT_LIST_ZONES_NUM_RESPONSES: usize = 100;

/// Number of EDEKs fetched per warm-up batch from KMS.
const EDEK_CACHE_BATCH_SIZE: usize = 10;
const KMS_TIMEOUT: Duration = Duration::from_secs(15);

/// Encryption zone settings loaded from Hadoop XML configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncryptionConfig {
    /// `hadoop.security.key.provider.path` (or deprecated `dfs.encryption.key.provider.uri`).
    pub key_provider_uri: Option<String>,
    /// `dfs.namenode.list.encryption.zones.num.responses`.
    pub max_list_zones_responses: usize,
    /// Login user sent as `user.name` on KMS HTTP requests.
    pub kms_user: String,
    /// TLS truststore settings for `kms://https@` URIs (`ssl-client.xml`).
    pub tls: KmsTlsConfig,
}

impl Default for EncryptionConfig {
    fn default() -> Self {
        Self {
            key_provider_uri: None,
            max_list_zones_responses: DEFAULT_LIST_ZONES_NUM_RESPONSES,
            kms_user: current_login_user(),
            tls: KmsTlsConfig::default(),
        }
    }
}

fn current_login_user() -> String {
    std::env::var("HADOOP_USER_NAME")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| std::env::var("USER").ok().filter(|s| !s.trim().is_empty()))
        .unwrap_or_else(|| "hdfs".to_string())
}

static CONFIG: OnceLock<RwLock<EncryptionConfig>> = OnceLock::new();
static CONFIG_DIRS: OnceLock<RwLock<Vec<std::path::PathBuf>>> = OnceLock::new();

pub fn set_config_dirs(dirs: Vec<std::path::PathBuf>) {
    *CONFIG_DIRS
        .get_or_init(|| RwLock::new(Vec::new()))
        .write()
        .unwrap_or_else(|e| e.into_inner()) = dirs;
}

fn config_dirs() -> Vec<std::path::PathBuf> {
    CONFIG_DIRS
        .get_or_init(|| RwLock::new(Vec::new()))
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

fn config_lock() -> &'static RwLock<EncryptionConfig> {
    CONFIG.get_or_init(|| RwLock::new(EncryptionConfig::default()))
}

pub fn config() -> EncryptionConfig {
    config_lock()
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

pub fn set_config(cfg: EncryptionConfig) {
    *config_lock().write().unwrap_or_else(|e| e.into_inner()) = cfg;
    clear_edek_cache();
}

/// Parse encryption settings from Hadoop XML extra properties.
pub fn parse_config(extra: &BTreeMap<String, String>) -> Result<EncryptionConfig, HdfsError> {
    let mut cfg = EncryptionConfig::default();
    let uri = extra
        .get("hadoop.security.key.provider.path")
        .or_else(|| extra.get("dfs.encryption.key.provider.uri"))
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    cfg.key_provider_uri = uri;

    if let Some(raw) = extra.get("dfs.namenode.list.encryption.zones.num.responses") {
        let parsed: i64 = raw.trim().parse().map_err(|_| {
            HdfsError::Protocol(format!(
                "invalid dfs.namenode.list.encryption.zones.num.responses: {raw}"
            ))
        })?;
        if parsed < 0 {
            return Err(HdfsError::Protocol(
                "dfs.namenode.list.encryption.zones.num.responses must be a positive integer."
                    .into(),
            ));
        }
        cfg.max_list_zones_responses = parsed as usize;
    }
    let mut tls = KmsTlsConfig::from_properties(extra);
    if !tls.has_truststore() {
        let search_dirs = kms_tls::default_conf_dirs(&config_dirs());
        let ssl_conf = extra.get("hadoop.ssl.client.conf").map(String::as_str);
        tls = kms_tls::load_tls_config_from_dirs(&search_dirs, ssl_conf);
    }
    cfg.tls = tls;
    Ok(cfg)
}

pub fn configure(extra: &BTreeMap<String, String>) -> Result<(), HdfsError> {
    let cfg = parse_config(extra)?;
    set_config(cfg);
    Ok(())
}

/// In-memory encryption zone metadata (`EncryptionZoneManager.EncryptionZoneInt`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncryptionZoneEntry {
    pub inode_id: u64,
    pub suite: i32,
    pub version: i32,
    pub key_name: String,
}

impl EncryptionZoneEntry {
    pub fn to_proto(&self, path: String) -> EncryptionZoneProto {
        EncryptionZoneProto {
            id: self.inode_id as i64,
            path,
            suite: self.suite,
            crypto_protocol_version: self.version,
            key_name: self.key_name.clone(),
        }
    }
}

/// Key metadata returned by KMS `GET /v1/key/<name>/_metadata`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyMetadata {
    pub cipher: String,
    pub bit_length: u32,
}

/// Encrypted Data Encryption Key (EDEK) returned by KMS `_eek?eek_op=generate`.
#[derive(Clone)]
pub struct EncryptedKeyVersion {
    pub key_name: String,
    pub key_version_name: String,
    pub iv: Vec<u8>,
    pub encrypted_material: Vec<u8>,
}

impl std::fmt::Debug for EncryptedKeyVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedKeyVersion")
            .field("key_name", &self.key_name)
            .field("key_version_name", &self.key_version_name)
            .field("iv_len", &self.iv.len())
            .field("material_len", &self.encrypted_material.len())
            .finish()
    }
}

/// Pre-generated encryption key info passed into file creation (outside the NN lock).
#[derive(Clone, Debug)]
pub struct PreparedFileEncryption {
    pub suite: i32,
    pub version: i32,
    pub key_name: String,
    pub edek: EncryptedKeyVersion,
}

impl PreparedFileEncryption {
    pub(crate) fn to_file_xattr(&self) -> XAttrRecord {
        encode_file_xattr(
            &self.edek.encrypted_material,
            &self.edek.iv,
            &self.edek.key_version_name,
        )
    }

    pub fn to_proto(&self) -> FileEncryptionInfoProto {
        FileEncryptionInfoProto {
            suite: self.suite,
            crypto_protocol_version: self.version,
            key: self.edek.encrypted_material.clone(),
            iv: self.edek.iv.clone(),
            key_name: self.key_name.clone(),
            ez_key_version_name: self.edek.key_version_name.clone(),
        }
    }
}

/// Strip `/.reserved/raw` prefix if present, returning `(underlying_path, is_raw)`.
#[must_use]
pub fn strip_reserved_raw(path: &str) -> (&str, bool) {
    if path == "/.reserved/raw" || path == "/.reserved/raw/" {
        return ("/", true);
    }
    if let Some(rest) = path.strip_prefix("/.reserved/raw/") {
        // Return slice starting at the '/' before rest.
        let slash_idx = "/.reserved/raw".len();
        return (&path[slash_idx..], !rest.is_empty() || path.ends_with('/'));
    }
    (path, false)
}

pub fn is_crypto_xattr(namespace: u8, name: &str) -> bool {
    namespace == NS_RAW
        && (name == CRYPTO_XATTR_ENCRYPTION_ZONE_NAME
            || name == CRYPTO_XATTR_FILE_ENCRYPTION_INFO_NAME)
}

pub(crate) fn encode_zone_xattr(suite: i32, version: i32, key_name: &str) -> XAttrRecord {
    let proto = ZoneEncryptionInfoProto {
        suite,
        crypto_protocol_version: version,
        key_name: key_name.to_string(),
        reencryption_proto: None,
    };
    let mut value = Vec::new();
    proto
        .encode(&mut value)
        .expect("ZoneEncryptionInfoProto encode cannot fail");
    XAttrRecord {
        namespace: NS_RAW,
        name: CRYPTO_XATTR_ENCRYPTION_ZONE_NAME.to_string(),
        value,
    }
}

pub fn decode_zone_xattr(bytes: &[u8]) -> Result<(i32, i32, String), HdfsError> {
    let proto = ZoneEncryptionInfoProto::decode(bytes)
        .map_err(|e| io_error(format!("Could not parse encryption zone xattr: {e}")))?;
    Ok((proto.suite, proto.crypto_protocol_version, proto.key_name))
}

pub(crate) fn encode_file_xattr(edek: &[u8], iv: &[u8], ez_key_version_name: &str) -> XAttrRecord {
    let proto = PerFileEncryptionInfoProto {
        key: edek.to_vec(),
        iv: iv.to_vec(),
        ez_key_version_name: ez_key_version_name.to_string(),
    };
    let mut value = Vec::new();
    proto
        .encode(&mut value)
        .expect("PerFileEncryptionInfoProto encode cannot fail");
    XAttrRecord {
        namespace: NS_RAW,
        name: CRYPTO_XATTR_FILE_ENCRYPTION_INFO_NAME.to_string(),
        value,
    }
}

pub fn decode_file_xattr(bytes: &[u8]) -> Result<PerFileEncryptionInfoProto, HdfsError> {
    PerFileEncryptionInfoProto::decode(bytes)
        .map_err(|e| io_error(format!("Could not parse file encryption info xattr: {e}")))
}

/// Match Hadoop `CipherSuite.convert(String)`.
pub fn cipher_name_to_suite(cipher: &str) -> Result<i32, HdfsError> {
    match cipher {
        "AES/CTR/NoPadding" => Ok(CipherSuiteProto::AesCtrNopadding as i32),
        "SM4/CTR/NoPadding" => Ok(CipherSuiteProto::Sm4CtrNopadding as i32),
        other => Err(HdfsError::Remote {
            class: "java.lang.IllegalArgumentException".into(),
            message: format!("Unknown cipher suite: {other}"),
        }),
    }
}

/// Match `FSNamesystem.chooseProtocolVersion`.
pub fn choose_protocol_version(zone_version: i32, supported: &[i32]) -> Result<i32, HdfsError> {
    for &v in supported {
        if v == zone_version && v != CryptoProtocolVersionProto::UnknownProtocolVersion as i32 {
            return Ok(v);
        }
    }
    Err(HdfsError::Remote {
        class: "org.apache.hadoop.hdfs.protocol.UnknownCryptoProtocolVersionException".into(),
        message: format!(
            "No protocol version found to match encryption zone protocol version {zone_version}"
        ),
    })
}

pub fn io_error(message: impl Into<String>) -> HdfsError {
    HdfsError::Remote {
        class: "java.io.IOException".into(),
        message: message.into(),
    }
}

// ---------------------------------------------------------------------------
// KMS REST client + EDEK warm-up cache
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KmsEndpoint {
    pub https: bool,
    pub host: String,
    pub port: u16,
    pub base_path: String,
}

/// Parse Hadoop KMS provider URI:
/// - `kms://http@host:port/kms`
/// - `kms://https@host:port/kms`
/// - `kms://https@host1;host2:port/kms`
/// - `http://host:port/kms` / `https://host:port/kms`
pub fn parse_kms_uri(uri: &str) -> Result<Vec<KmsEndpoint>, HdfsError> {
    let trimmed = uri.trim();
    let (https, rest) = if let Some(after) = trimmed.strip_prefix("kms://https@") {
        (true, after)
    } else if let Some(after) = trimmed.strip_prefix("https://") {
        (true, after)
    } else if let Some(after) = trimmed.strip_prefix("kms://http@") {
        (false, after)
    } else if let Some(after) = trimmed.strip_prefix("http://") {
        (false, after)
    } else {
        return Err(io_error(format!("Unsupported key provider URI: {trimmed}")));
    };

    let (authority, path_raw) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/kms"),
    };
    let base_path = path_raw.trim_end_matches('/').to_string();
    let base_path = if base_path.is_empty() {
        "/kms".to_string()
    } else {
        base_path
    };

    // Authority can be `host:port` or `host1;host2:port` or `host1:p1;host2:p2`.
    let (hosts_part, shared_port) = match authority.rfind(':') {
        Some(idx) if !authority[idx + 1..].contains(';') => {
            let p: u16 = authority[idx + 1..]
                .parse()
                .map_err(|_| io_error(format!("Invalid port in KMS URI: {trimmed}")))?;
            (&authority[..idx], Some(p))
        }
        _ => (authority, None),
    };

    let mut endpoints = Vec::new();
    for raw_host in hosts_part.split(';') {
        let h = raw_host.trim();
        if h.is_empty() {
            continue;
        }
        let (host, port) = if let Some(idx) = h.rfind(':') {
            let p: u16 = h[idx + 1..]
                .parse()
                .map_err(|_| io_error(format!("Invalid port in KMS URI: {trimmed}")))?;
            (h[..idx].to_string(), p)
        } else {
            (h.to_string(), shared_port.unwrap_or(9600))
        };
        endpoints.push(KmsEndpoint {
            https,
            host,
            port,
            base_path: base_path.clone(),
        });
    }
    if endpoints.is_empty() {
        return Err(io_error(format!("No hosts in KMS URI: {trimmed}")));
    }
    Ok(endpoints)
}

fn url_encode_component(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

pub fn decode_kms_base64(s: &str) -> Result<Vec<u8>, HdfsError> {
    let trimmed = s.trim();
    URL_SAFE_NO_PAD
        .decode(trimmed)
        .or_else(|_| URL_SAFE.decode(trimmed))
        .or_else(|_| STANDARD_NO_PAD.decode(trimmed))
        .or_else(|_| STANDARD.decode(trimmed))
        .map_err(|e| io_error(format!("Invalid base64 from KMS: {e}")))
}

fn http_get_json(
    endpoint: &KmsEndpoint,
    path_and_query: &str,
    tls_cfg: &KmsTlsConfig,
) -> Result<(u16, serde_json::Value), HdfsError> {
    let tls_client = if endpoint.https {
        Some(kms_tls::build_client_config(tls_cfg).map_err(io_error)?)
    } else {
        None
    };

    let addr = format!("{}:{}", endpoint.host, endpoint.port);
    let sock_addr = addr
        .to_socket_addrs()
        .map_err(|e| io_error(format!("KMS resolve {addr} failed: {e}")))?
        .next()
        .ok_or_else(|| io_error(format!("KMS resolve {addr}: no addresses")))?;

    let mut stream = TcpStream::connect_timeout(&sock_addr, KMS_TIMEOUT)
        .map_err(|e| io_error(format!("KMS connect {addr} failed: {e}")))?;
    let _ = stream.set_read_timeout(Some(KMS_TIMEOUT));
    let _ = stream.set_write_timeout(Some(KMS_TIMEOUT));

    let req = format!(
        "GET {path_and_query} HTTP/1.1\r\nHost: {}:{}\r\nAccept: application/json\r\nConnection: close\r\n\r\n",
        endpoint.host, endpoint.port
    );
    let raw = if let Some(client_cfg) = tls_client {
        kms_tls::https_exchange(&mut stream, &endpoint.host, req.as_bytes(), client_cfg)
            .map_err(io_error)?
    } else {
        stream
            .write_all(req.as_bytes())
            .map_err(|e| io_error(format!("KMS write failed: {e}")))?;
        let mut buf = Vec::new();
        stream
            .read_to_end(&mut buf)
            .map_err(|e| io_error(format!("KMS read failed: {e}")))?;
        buf
    };

    parse_http_json_response(&raw)
}

fn parse_http_json_response(raw: &[u8]) -> Result<(u16, serde_json::Value), HdfsError> {
    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| io_error("Malformed HTTP response from KMS"))?;
    let header_str = std::str::from_utf8(&raw[..header_end])
        .map_err(|_| io_error("Non-UTF8 HTTP headers from KMS"))?;
    let mut lines = header_str.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| io_error("Empty HTTP status line from KMS"))?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| io_error(format!("Invalid HTTP status from KMS: {status_line}")))?;

    let mut is_chunked = false;
    let mut content_length: Option<usize> = None;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
            {
                is_chunked = true;
            } else if k.trim().eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse::<usize>().ok();
            }
        }
    }

    let body_raw = &raw[header_end + 4..];
    let body_bytes = if is_chunked {
        decode_chunked(body_raw)?
    } else {
        if let Some(expected) = content_length {
            if body_raw.len() < expected {
                return Err(io_error(format!(
                    "Truncated HTTP body from KMS (got {} of {expected} bytes)",
                    body_raw.len()
                )));
            }
            body_raw[..expected].to_vec()
        } else {
            body_raw.to_vec()
        }
    };

    if body_bytes.is_empty() {
        return Ok((status, serde_json::Value::Null));
    }
    let val: serde_json::Value = serde_json::from_slice(&body_bytes)
        .map_err(|e| io_error(format!("Invalid JSON from KMS (HTTP {status}): {e}")))?;
    Ok((status, val))
}

fn decode_chunked(mut data: &[u8]) -> Result<Vec<u8>, HdfsError> {
    let mut out = Vec::new();
    let mut saw_zero = false;
    while let Some(pos) = data.windows(2).position(|w| w == b"\r\n") {
        let size_str = std::str::from_utf8(&data[..pos])
            .map_err(|_| io_error("Invalid chunk size from KMS"))?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let size = usize::from_str_radix(size_str, 16)
            .map_err(|_| io_error(format!("Invalid hex chunk size from KMS: {size_str}")))?;
        data = &data[pos + 2..];
        if size == 0 {
            saw_zero = true;
            break;
        }
        if data.len() < size {
            return Err(io_error("Truncated chunked body from KMS"));
        }
        out.extend_from_slice(&data[..size]);
        data = &data[size..];
        if data.starts_with(b"\r\n") {
            data = &data[2..];
        }
    }
    if !saw_zero {
        return Err(io_error(
            "Truncated chunked body from KMS (missing terminator)",
        ));
    }
    Ok(out)
}

fn kms_remote_error(status: u16, val: &serde_json::Value) -> HdfsError {
    if let Some(re) = val.get("RemoteException") {
        let class = re
            .get("javaClassName")
            .and_then(|v| v.as_str())
            .unwrap_or("java.io.IOException")
            .to_string();
        let message = re
            .get("message")
            .and_then(|v| v.as_str())
            .unwrap_or("KMS error")
            .to_string();
        return HdfsError::Remote { class, message };
    }
    io_error(format!("KMS returned HTTP {status}"))
}

fn call_kms_get(
    uri: &str,
    path_and_query_fn: impl Fn(&KmsEndpoint) -> String,
) -> Result<(u16, serde_json::Value), HdfsError> {
    let endpoints = parse_kms_uri(uri)?;
    let tls_cfg = config().tls;
    let mut last_err = None;
    for ep in &endpoints {
        let pq = path_and_query_fn(ep);
        match http_get_json(ep, &pq, &tls_cfg) {
            Ok(resp) => return Ok(resp),
            Err(e) => last_err = Some(e),
        }
    }
    Err(last_err.unwrap_or_else(|| io_error("No KMS endpoints available")))
}

/// `KeyProvider.getMetadata(keyName)` via KMS REST API.
pub fn kms_get_metadata(
    uri: &str,
    user: &str,
    key_name: &str,
) -> Result<Option<KeyMetadata>, HdfsError> {
    let encoded_key = url_encode_component(key_name);
    let encoded_user = url_encode_component(user);
    let (status, val) = call_kms_get(uri, |ep| {
        format!(
            "{}/v1/key/{encoded_key}/_metadata?user.name={encoded_user}",
            ep.base_path
        )
    })?;
    if status == 404 {
        return Ok(None);
    }
    if status != 200 {
        return Err(kms_remote_error(status, &val));
    }
    // Hadoop 3.5.0 KMS returns HTTP 200 with `{}` when a key does not exist.
    let Some(cipher) = val.get("cipher").and_then(|v| v.as_str()) else {
        return Ok(None);
    };
    let bit_length = val.get("length").and_then(|v| v.as_u64()).unwrap_or(128) as u32;
    Ok(Some(KeyMetadata {
        cipher: cipher.to_string(),
        bit_length,
    }))
}

static EDEK_CACHE: OnceLock<Mutex<HashMap<String, VecDeque<EncryptedKeyVersion>>>> =
    OnceLock::new();

fn edek_cache() -> &'static Mutex<HashMap<String, VecDeque<EncryptedKeyVersion>>> {
    EDEK_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn clear_edek_cache() {
    if let Some(cache) = EDEK_CACHE.get() {
        cache.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }
}

fn kms_fetch_edeks(
    uri: &str,
    user: &str,
    key_name: &str,
    num_keys: usize,
) -> Result<Vec<EncryptedKeyVersion>, HdfsError> {
    let encoded_key = url_encode_component(key_name);
    let encoded_user = url_encode_component(user);
    let (status, val) = call_kms_get(uri, |ep| {
        format!(
            "{}/v1/key/{encoded_key}/_eek?eek_op=generate&num_keys={num_keys}&user.name={encoded_user}",
            ep.base_path
        )
    })?;
    if status != 200 {
        return Err(kms_remote_error(status, &val));
    }
    let arr = val
        .as_array()
        .ok_or_else(|| io_error("KMS _eek generate did not return a JSON array"))?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let version_name = item
            .get("versionName")
            .and_then(|v| v.as_str())
            .ok_or_else(|| io_error("KMS EDEK missing versionName"))?
            .to_string();
        let iv_b64 = item
            .get("iv")
            .and_then(|v| v.as_str())
            .ok_or_else(|| io_error("KMS EDEK missing iv"))?;
        let mat_b64 = item
            .get("encryptedKeyVersion")
            .and_then(|v| v.get("material"))
            .and_then(|v| v.as_str())
            .ok_or_else(|| io_error("KMS EDEK missing encryptedKeyVersion.material"))?;
        out.push(EncryptedKeyVersion {
            key_name: key_name.to_string(),
            key_version_name: version_name,
            iv: decode_kms_base64(iv_b64)?,
            encrypted_material: decode_kms_base64(mat_b64)?,
        });
    }
    if out.is_empty() {
        return Err(io_error(format!("KMS returned 0 EDEKs for key {key_name}")));
    }
    Ok(out)
}

/// Pre-populate the EDEK warm-up cache for `key_name` (`provider.warmUpEncryptedKeys`).
pub fn warm_up_edeks(uri: &str, user: &str, key_name: &str) -> Result<(), HdfsError> {
    let batch = kms_fetch_edeks(uri, user, key_name, EDEK_CACHE_BATCH_SIZE)?;
    let mut guard = edek_cache().lock().unwrap_or_else(|e| e.into_inner());
    let q = guard.entry(key_name.to_string()).or_default();
    q.extend(batch);
    Ok(())
}

/// Generate one EDEK for `key_name`, using the warm-up cache when available.
/// Must be called OUTSIDE the NameNode write lock.
pub fn generate_edek(key_name: &str) -> Result<EncryptedKeyVersion, HdfsError> {
    {
        let mut guard = edek_cache().lock().unwrap_or_else(|e| e.into_inner());
        if let Some(q) = guard.get_mut(key_name) {
            if let Some(edek) = q.pop_front() {
                return Ok(edek);
            }
        }
    }
    let cfg = config();
    let uri = cfg.key_provider_uri.as_deref().ok_or_else(|| {
        io_error("No key provider configured to generate encrypted data encryption key.")
    })?;
    let mut batch = kms_fetch_edeks(uri, &cfg.kms_user, key_name, EDEK_CACHE_BATCH_SIZE)?;
    let first = batch.remove(0);
    if !batch.is_empty() {
        let mut guard = edek_cache().lock().unwrap_or_else(|e| e.into_inner());
        guard.entry(key_name.to_string()).or_default().extend(batch);
    }
    Ok(first)
}

/// `FSDirEncryptionZoneOp.ensureKeyIsInitialized`, called OUTSIDE the NameNode write lock.
pub fn ensure_key_is_initialized(key_name: &str, src: &str) -> Result<KeyMetadata, HdfsError> {
    let cfg = config();
    let Some(uri) = cfg.key_provider_uri.as_deref() else {
        return Err(io_error(format!(
            "Can't create an encryption zone for {src} since no key provider is available."
        )));
    };
    if key_name.is_empty() {
        return Err(io_error(
            "Must specify a key name when creating an encryption zone",
        ));
    }
    let Some(meta) = kms_get_metadata(uri, &cfg.kms_user, key_name)? else {
        return Err(io_error(format!("Key {key_name} doesn't exist.")));
    };
    // Warm up the EDEK cache (best-effort if KMS supports it; propagate real errors).
    warm_up_edeks(uri, &cfg.kms_user, key_name)?;
    Ok(meta)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_kms_uris() {
        let eps = parse_kms_uri("kms://http@127.0.0.1:16000/kms").unwrap();
        assert_eq!(eps.len(), 1);
        assert_eq!(eps[0].host, "127.0.0.1");
        assert_eq!(eps[0].port, 16000);
        assert_eq!(eps[0].base_path, "/kms");

        assert!(!eps[0].https);

        let multi = parse_kms_uri("kms://http@k1;k2:9600/kms/").unwrap();
        assert_eq!(multi.len(), 2);
        assert!(!multi[0].https);
        assert_eq!(multi[0].host, "k1");
        assert_eq!(multi[1].host, "k2");
        assert_eq!(multi[1].port, 9600);
        assert_eq!(multi[1].base_path, "/kms");

        let https_multi = parse_kms_uri("kms://https@192.168.1.66;k2:9600/kms").unwrap();
        assert_eq!(https_multi.len(), 2);
        assert!(https_multi[0].https);
        assert!(https_multi[1].https);
        assert_eq!(https_multi[0].host, "192.168.1.66");
        assert_eq!(https_multi[0].port, 9600);
        assert_eq!(https_multi[1].host, "k2");
        assert_eq!(https_multi[1].port, 9600);
    }

    #[test]
    fn https_kms_fails_closed_without_truststore() {
        let ep = parse_kms_uri("kms://https@127.0.0.1:9600/kms")
            .unwrap()
            .remove(0);
        assert!(ep.https);
        let err = http_get_json(&ep, "/kms/v1/keys/names", &KmsTlsConfig::default()).unwrap_err();
        let msg = format!("{err:?}");
        assert!(msg.contains("ssl.client.truststore.location"), "{msg}");
    }

    #[test]
    fn rejects_truncated_content_length() {
        let raw = b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{}";
        assert!(parse_http_json_response(raw).is_err());
    }

    #[test]
    fn decodes_kms_base64_variants() {
        let url_nopad = decode_kms_base64("-ZeoUVjsjFJPJBCxrFfiEQ").unwrap();
        assert_eq!(url_nopad.len(), 16);
        let std_pad = decode_kms_base64("AAAAAAAAAAAAAAAAAAAAAA==").unwrap();
        assert_eq!(std_pad, vec![0u8; 16]);
    }

    #[test]
    fn strips_reserved_raw() {
        assert_eq!(strip_reserved_raw("/.reserved/raw"), ("/", true));
        assert_eq!(strip_reserved_raw("/.reserved/raw/"), ("/", true));
        assert_eq!(strip_reserved_raw("/.reserved/raw/ez/f"), ("/ez/f", true));
        assert_eq!(strip_reserved_raw("/ez/f"), ("/ez/f", false));
    }

    #[test]
    fn zone_and_file_xattrs_roundtrip() {
        let z = encode_zone_xattr(
            CipherSuiteProto::AesCtrNopadding as i32,
            CryptoProtocolVersionProto::EncryptionZones as i32,
            "mykey",
        );
        assert_eq!(z.namespace, NS_RAW);
        assert_eq!(z.name, CRYPTO_XATTR_ENCRYPTION_ZONE_NAME);
        let (suite, ver, key) = decode_zone_xattr(&z.value).unwrap();
        assert_eq!(suite, CipherSuiteProto::AesCtrNopadding as i32);
        assert_eq!(ver, CryptoProtocolVersionProto::EncryptionZones as i32);
        assert_eq!(key, "mykey");

        let f = encode_file_xattr(&[1u8; 16], &[2u8; 16], "mykey@0");
        let dec = decode_file_xattr(&f.value).unwrap();
        assert_eq!(dec.key, vec![1u8; 16]);
        assert_eq!(dec.iv, vec![2u8; 16]);
        assert_eq!(dec.ez_key_version_name, "mykey@0");
    }

    #[test]
    fn no_key_provider_matches_java_error() {
        set_config(EncryptionConfig::default());
        assert_eq!(config().key_provider_uri, None);
        let err = ensure_key_is_initialized("k1", "/ez").unwrap_err();
        assert_eq!(
            err,
            io_error("Can't create an encryption zone for /ez since no key provider is available.")
        );
    }

    #[test]
    fn decodes_chunked_http_body() {
        let raw = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n0\r\n\r\n";
        let (status, val) = parse_http_json_response(raw).unwrap();
        assert_eq!(status, 200);
        assert!(val.is_object());
    }
}
