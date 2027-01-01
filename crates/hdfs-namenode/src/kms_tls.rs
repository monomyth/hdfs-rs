//! Verified TLS support for Hadoop KMS (`kms://https@...`) using rustls + ring.
//!
//! Reads Hadoop's standard `ssl-client.xml` truststore properties:
//! - `ssl.client.truststore.location`
//! - `ssl.client.truststore.type` (`jks`, `pem`, or `der`; default `jks`)
//! - `ssl.client.truststore.password`
//!
//! Certificate and hostname/IP verification are always enforced; there is no
//! verify-off mode and no silent downgrade from HTTPS to HTTP.

use std::collections::BTreeMap;
use std::io::{self, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, Stream};

/// Client TLS truststore settings mirroring Hadoop `ssl-client.xml`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KmsTlsConfig {
    pub truststore_location: Option<String>,
    pub truststore_type: Option<String>,
    pub truststore_password: Option<String>,
}

impl KmsTlsConfig {
    /// Extract TLS truststore properties from an already-loaded property map.
    pub fn from_properties(props: &BTreeMap<String, String>) -> Self {
        Self {
            truststore_location: non_empty(props.get("ssl.client.truststore.location")),
            truststore_type: non_empty(props.get("ssl.client.truststore.type")),
            truststore_password: non_empty(props.get("ssl.client.truststore.password")),
        }
    }

    pub fn has_truststore(&self) -> bool {
        self.truststore_location
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
    }
}

fn non_empty(v: Option<&String>) -> Option<String> {
    v.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

/// Standard Hadoop config search directories, optionally prefixed by explicit dirs.
pub fn default_conf_dirs(extra_dirs: &[PathBuf]) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    for d in extra_dirs {
        if !dirs.contains(d) {
            dirs.push(d.clone());
        }
    }
    if let Ok(v) = std::env::var("HADOOP_CONF_DIR") {
        if !v.is_empty() {
            let p = PathBuf::from(v);
            if !dirs.contains(&p) {
                dirs.push(p);
            }
        }
    }
    if let Ok(v) = std::env::var("HADOOP_HOME") {
        if !v.is_empty() {
            let p = PathBuf::from(v).join("etc/hadoop");
            if !dirs.contains(&p) {
                dirs.push(p);
            }
        }
    }
    for fallback in ["/etc/hadoop-chip-ha", "/etc/hadoop/conf", "/etc/hadoop"] {
        let p = PathBuf::from(fallback);
        if !dirs.contains(&p) {
            dirs.push(p);
        }
    }
    dirs
}

/// Load `KmsTlsConfig` from `ssl-client.xml` (or `hadoop.ssl.client.conf`), falling back
/// to `core-site.xml` and `hdfs-site.xml` in `dirs`.
pub fn load_tls_config_from_dirs(dirs: &[PathBuf], ssl_client_conf: Option<&str>) -> KmsTlsConfig {
    let ssl_file = ssl_client_conf
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("ssl-client.xml");

    // If hadoop.ssl.client.conf is an absolute path, check it first.
    let ssl_path = Path::new(ssl_file);
    if ssl_path.is_absolute() {
        if let Some(cfg) = parse_tls_xml_file(ssl_path) {
            return cfg;
        }
    }

    for dir in dirs {
        // Check if core-site.xml or hdfs-site.xml in this dir specifies hadoop.ssl.client.conf.
        let mut candidates = vec![dir.join(ssl_file)];
        for site in ["core-site.xml", "hdfs-site.xml"] {
            let site_path = dir.join(site);
            if let Ok(text) = std::fs::read_to_string(&site_path) {
                if let Some(custom) = xml_property(&text, "hadoop.ssl.client.conf") {
                    let cp = PathBuf::from(custom);
                    let resolved = if cp.is_absolute() { cp } else { dir.join(cp) };
                    candidates.insert(0, resolved);
                }
            }
        }
        candidates.push(dir.join("core-site.xml"));
        candidates.push(dir.join("hdfs-site.xml"));

        for path in candidates {
            if let Some(cfg) = parse_tls_xml_file(&path) {
                return cfg;
            }
        }
    }
    KmsTlsConfig::default()
}

fn parse_tls_xml_file(path: &Path) -> Option<KmsTlsConfig> {
    let text = std::fs::read_to_string(path).ok()?;
    let loc_raw = xml_property(&text, "ssl.client.truststore.location")?;
    let loc_trimmed = loc_raw.trim();
    if loc_trimmed.is_empty() {
        return None;
    }
    let resolved_loc = {
        let p = Path::new(loc_trimmed);
        if p.is_absolute() || p.exists() {
            loc_trimmed.to_string()
        } else if let Some(parent) = path.parent() {
            parent.join(p).to_string_lossy().into_owned()
        } else {
            loc_trimmed.to_string()
        }
    };
    Some(KmsTlsConfig {
        truststore_location: Some(resolved_loc),
        truststore_type: xml_property(&text, "ssl.client.truststore.type")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()),
        truststore_password: xml_property(&text, "ssl.client.truststore.password")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty()),
    })
}

fn strip_xml_comments(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("<!--") {
        out.push_str(&rest[..start]);
        match rest[start + 4..].find("-->") {
            Some(end) => rest = &rest[start + 4 + end + 3..],
            None => return out,
        }
    }
    out.push_str(rest);
    out
}

pub fn xml_property(text: &str, key: &str) -> Option<String> {
    let cleaned = strip_xml_comments(text);
    let mut rest = cleaned.as_str();
    while let Some(start) = rest.find("<property") {
        let end = rest[start..].find("</property>")? + start;
        let block = &rest[start..end];
        if between(block, "<name>", "</name>")
            .map(|n| n.trim() == key)
            .unwrap_or(false)
        {
            return between(block, "<value>", "</value>").map(|v| v.trim().to_string());
        }
        rest = &rest[end + "</property>".len()..];
    }
    None
}

fn between<'a>(s: &'a str, a: &str, b: &str) -> Option<&'a str> {
    let i = s.find(a)? + a.len();
    let j = s[i..].find(b)? + i;
    Some(&s[i..j])
}

/// Build a verified `rustls::ClientConfig` from `KmsTlsConfig`.
/// Fails closed if `ssl.client.truststore.location` is missing, unreadable,
/// or contains no valid certificates.
pub fn build_client_config(cfg: &KmsTlsConfig) -> Result<Arc<ClientConfig>, String> {
    let location = cfg
        .truststore_location
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            "HTTPS KMS requires ssl.client.truststore.location (in ssl-client.xml or config)"
                .to_string()
        })?;

    let bytes = std::fs::read(location)
        .map_err(|e| format!("Failed to read KMS truststore {location}: {e}"))?;
    let certs = load_certificates_from_bytes(&bytes, cfg.truststore_type.as_deref(), location)?;
    if certs.is_empty() {
        return Err(format!(
            "KMS truststore {location} contains no certificates"
        ));
    }

    let mut roots = RootCertStore::empty();
    let mut added = 0usize;
    for cert in certs {
        if roots.add(cert).is_ok() {
            added += 1;
        }
    }
    if added == 0 {
        return Err(format!(
            "KMS truststore {location} contained no valid X.509 certificates"
        ));
    }

    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls_cfg = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS protocol configuration failed: {e}"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(tls_cfg))
}

/// Load X.509 certificates from PEM, JKS (Java KeyStore), or DER bytes.
pub fn load_certificates_from_bytes(
    bytes: &[u8],
    truststore_type: Option<&str>,
    label: &str,
) -> Result<Vec<CertificateDer<'static>>, String> {
    let kind = truststore_type.unwrap_or("").trim().to_ascii_lowercase();
    let looks_jks = bytes.len() >= 4 && bytes[..4] == [0xFE, 0xED, 0xFE, 0xED];
    let looks_pem = bytes
        .iter()
        .copied()
        .skip_while(|b| b.is_ascii_whitespace())
        .take(11)
        .eq(*b"-----BEGIN ");

    if kind == "pem" || (kind.is_empty() && looks_pem) || (kind == "jks" && looks_pem) {
        let mut reader = BufReader::new(bytes);
        let certs: Result<Vec<_>, _> = rustls_pemfile::certs(&mut reader).collect();
        return certs.map_err(|e| format!("Failed to parse PEM truststore {label}: {e}"));
    }
    if kind == "jks" || (kind.is_empty() && looks_jks) {
        return parse_jks_certificates(bytes)
            .map_err(|e| format!("Failed to parse JKS truststore {label}: {e}"));
    }
    if kind == "der" {
        if bytes.is_empty() {
            return Err(format!("Empty DER truststore {label}"));
        }
        return Ok(vec![CertificateDer::from(bytes.to_vec())]);
    }
    Err(format!(
        "Unsupported truststore format for {label} (type='{}'); use jks, pem, or der",
        truststore_type.unwrap_or("auto")
    ))
}

/// Parse trusted X.509 certificates from a standard Java KeyStore (JKS v1/v2).
pub fn parse_jks_certificates(data: &[u8]) -> Result<Vec<CertificateDer<'static>>, String> {
    const JKS_MAGIC: u32 = 0xFEED_FEED;
    const MAX_ENTRIES: u32 = 10_000;

    let mut cursor = 0usize;
    let read_u16 = |cur: &mut usize| -> Result<u16, String> {
        let end = cur.checked_add(2).ok_or("JKS overflow")?;
        let slice = data.get(*cur..end).ok_or("Unexpected EOF in JKS")?;
        *cur = end;
        Ok(u16::from_be_bytes([slice[0], slice[1]]))
    };
    let read_u32 = |cur: &mut usize| -> Result<u32, String> {
        let end = cur.checked_add(4).ok_or("JKS overflow")?;
        let slice = data.get(*cur..end).ok_or("Unexpected EOF in JKS")?;
        *cur = end;
        Ok(u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]))
    };
    let skip_bytes = |cur: &mut usize, n: usize| -> Result<(), String> {
        let end = cur.checked_add(n).ok_or("JKS overflow")?;
        if end > data.len() {
            return Err("Unexpected EOF in JKS".to_string());
        }
        *cur = end;
        Ok(())
    };
    let read_utf = |cur: &mut usize| -> Result<(), String> {
        let len = read_u16(cur)? as usize;
        skip_bytes(cur, len)
    };

    let magic = read_u32(&mut cursor)?;
    if magic != JKS_MAGIC {
        return Err(format!("Invalid JKS magic: 0x{magic:08X}"));
    }
    let version = read_u32(&mut cursor)?;
    if version != 1 && version != 2 {
        return Err(format!("Unsupported JKS version: {version}"));
    }
    let count = read_u32(&mut cursor)?;
    if count > MAX_ENTRIES {
        return Err(format!("JKS entry count too large: {count}"));
    }

    let mut certs = Vec::new();
    for _ in 0..count {
        let tag = read_u32(&mut cursor)?;
        match tag {
            1 => {
                // Private key entry: skip alias, timestamp, encrypted key, and cert chain.
                read_utf(&mut cursor)?;
                skip_bytes(&mut cursor, 8)?;
                let key_len = read_u32(&mut cursor)? as usize;
                skip_bytes(&mut cursor, key_len)?;
                let chain_len = read_u32(&mut cursor)?;
                if chain_len > 100 {
                    return Err(format!("JKS cert chain too long: {chain_len}"));
                }
                for _ in 0..chain_len {
                    if version == 2 {
                        read_utf(&mut cursor)?;
                    }
                    let cert_len = read_u32(&mut cursor)? as usize;
                    skip_bytes(&mut cursor, cert_len)?;
                }
            }
            2 => {
                // Trusted certificate entry.
                read_utf(&mut cursor)?;
                skip_bytes(&mut cursor, 8)?;
                if version == 2 {
                    read_utf(&mut cursor)?;
                }
                let cert_len = read_u32(&mut cursor)? as usize;
                let end = cursor.checked_add(cert_len).ok_or("JKS overflow")?;
                let slice = data.get(cursor..end).ok_or("Unexpected EOF in JKS cert")?;
                cursor = end;
                certs.push(CertificateDer::from(slice.to_vec()));
            }
            other => return Err(format!("Unknown JKS entry tag: {other}")),
        }
    }
    Ok(certs)
}

/// Perform a verified TLS HTTP request/response exchange over an already-connected `TcpStream`.
pub fn https_exchange(
    stream: &mut TcpStream,
    host: &str,
    request_bytes: &[u8],
    tls_config: Arc<ClientConfig>,
) -> Result<Vec<u8>, String> {
    let server_name = ServerName::try_from(host.to_string())
        .map_err(|_| format!("Invalid TLS server name for KMS host '{host}'"))?;
    let mut conn = ClientConnection::new(tls_config, server_name)
        .map_err(|e| format!("KMS TLS setup failed: {e}"))?;
    let mut tls = Stream::new(&mut conn, stream);
    tls.write_all(request_bytes)
        .map_err(|e| format!("KMS TLS write failed: {e}"))?;
    tls.flush()
        .map_err(|e| format!("KMS TLS flush failed: {e}"))?;

    let mut raw = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        match tls.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => raw.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof && !raw.is_empty() => {
                // Some servers (including Jetty) close TCP after Connection: close
                // without always sending a TLS close_notify alert. The caller still
                // validates HTTP framing (Content-Length / chunked terminator).
                break;
            }
            Err(e) => return Err(format!("KMS TLS read failed: {e}")),
        }
    }
    Ok(raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_minimal_jks(cert_der: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&0xFEED_FEEDu32.to_be_bytes());
        out.extend_from_slice(&2u32.to_be_bytes()); // version 2
        out.extend_from_slice(&1u32.to_be_bytes()); // 1 entry
        out.extend_from_slice(&2u32.to_be_bytes()); // tag 2 = trusted cert
        let alias = b"test-ca";
        out.extend_from_slice(&(alias.len() as u16).to_be_bytes());
        out.extend_from_slice(alias);
        out.extend_from_slice(&0u64.to_be_bytes()); // timestamp
        let ctype = b"X.509";
        out.extend_from_slice(&(ctype.len() as u16).to_be_bytes());
        out.extend_from_slice(ctype);
        out.extend_from_slice(&(cert_der.len() as u32).to_be_bytes());
        out.extend_from_slice(cert_der);
        out.extend_from_slice(&[0u8; 20]); // trailing digest placeholder
        out
    }

    #[test]
    fn parses_jks_trusted_cert_entry() {
        let der = b"\x30\x82\x01\x00dummy-der-cert";
        let jks = build_minimal_jks(der);
        let certs = parse_jks_certificates(&jks).unwrap();
        assert_eq!(certs.len(), 1);
        assert_eq!(certs[0].as_ref(), der);
    }

    #[test]
    fn rejects_invalid_jks_magic() {
        let err = parse_jks_certificates(b"NOT_A_JKS_FILE_AT_ALL").unwrap_err();
        assert!(err.contains("Invalid JKS magic"));
    }

    #[test]
    fn fails_closed_without_truststore() {
        let err = build_client_config(&KmsTlsConfig::default()).unwrap_err();
        assert!(err.contains("ssl.client.truststore.location"));
    }

    #[test]
    fn parses_ssl_client_xml_ignoring_comments() {
        let xml = r#"
        <configuration>
          <!-- <property><name>ssl.client.truststore.location</name><value>/wrong</value></property> -->
          <property>
            <name>ssl.client.truststore.location</name>
            <value>/etc/hadoop-chip-ha/truststore.jks</value>
          </property>
          <property>
            <name>ssl.client.truststore.type</name>
            <value>jks</value>
          </property>
        </configuration>"#;
        assert_eq!(
            xml_property(xml, "ssl.client.truststore.location").as_deref(),
            Some("/etc/hadoop-chip-ha/truststore.jks")
        );
        assert_eq!(
            xml_property(xml, "ssl.client.truststore.type").as_deref(),
            Some("jks")
        );
    }
}
