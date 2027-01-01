//! HDFS transparent encryption client support:
//! - KMS REST client (`decryptEncryptedKey`)
//! - AES-CTR stream encryption/decryption matching Hadoop 3.5.0 `CryptoInputStream` /
//!   `CryptoOutputStream` / `JceCtrCryptoCodec.calculateIV`
//! - ClientProtocol RPC wrappers (`createEncryptionZone`, `listEncryptionZones`,
//!   `getEZForPath`, `provisionEncryptionZoneTrash`, `reencryptEncryptionZone`).

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use aes::{Aes128, Aes192, Aes256};
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use base64::Engine as _;
use cipher::{KeyIvInit, StreamCipher};
use ctr::Ctr128BE;
use hdfs_proto::vendor::hadoop::hdfs::{
    CipherSuiteProto, CreateEncryptionZoneRequestProto, CreateEncryptionZoneResponseProto,
    CryptoProtocolVersionProto, EncryptionZoneProto, FileEncryptionInfoProto,
    GetEzForPathRequestProto, GetEzForPathResponseProto, GetFileInfoRequestProto,
    GetFileInfoResponseProto, GetServerDefaultsRequestProto, GetServerDefaultsResponseProto,
    ListEncryptionZonesRequestProto, ListEncryptionZonesResponseProto, MkdirsRequestProto,
    MkdirsResponseProto, ReencryptActionProto, ReencryptEncryptionZoneRequestProto,
    ReencryptEncryptionZoneResponseProto,
};
use hdfs_proto::{HdfsError, INodeKind};
use zeroize::{Zeroize, Zeroizing};

use crate::dfs::{perm, prepare};
use crate::fsops::file_stat;
use crate::kms_tls::{self, KmsTlsConfig};
use crate::rpc::{request, Names, Rpc};

/// `HdfsAdmin.TRASH_PERMISSION` = `FsPermission(ALL, ALL, ALL, true)` = `0o1777`.
pub const EZ_TRASH_PERMISSION: u32 = 0o1777;

const KMS_TIMEOUT: Duration = Duration::from_secs(15);

/// Supported crypto protocol versions advertised by this client on `create`.
#[must_use]
pub fn supported_crypto_protocol_versions() -> Vec<i32> {
    vec![CryptoProtocolVersionProto::EncryptionZones as i32]
}

/// Port of `JceCtrCryptoCodec.calculateIV(initIV, counter, iv, 16)`.
/// Performs 128-bit big-endian addition `init_iv + counter (mod 2^128)`.
#[must_use]
pub fn calculate_iv(init_iv: &[u8; 16], counter: u64) -> [u8; 16] {
    let mut iv = [0u8; 16];
    let mut c = counter;
    let mut sum: u32 = 0;
    let mut j = 0usize;
    for i in (0..16).rev() {
        sum = u32::from(init_iv[i]) + (sum >> 8);
        if j < 8 {
            sum += (c & 0xff) as u32;
            c >>= 8;
            j += 1;
        }
        iv[i] = (sum & 0xff) as u8;
    }
    iv
}

/// Encrypt or decrypt `data` in place using AES-CTR-NoPadding at `stream_offset`,
/// matching Hadoop 3.5.0 `CryptoInputStream` / `CryptoOutputStream`.
pub fn aes_ctr_crypt_at_offset(
    dek: &[u8],
    init_iv: &[u8],
    stream_offset: u64,
    data: &mut [u8],
) -> Result<(), HdfsError> {
    if data.is_empty() {
        return Ok(());
    }
    let init_iv_arr: [u8; 16] = init_iv.try_into().map_err(|_| {
        HdfsError::Protocol(format!(
            "Unexpected IV length: expected 16 bytes, got {}",
            init_iv.len()
        ))
    })?;
    let counter = stream_offset / 16;
    let padding = (stream_offset % 16) as usize;
    let iv = calculate_iv(&init_iv_arr, counter);
    let mut pad_buf = [0u8; 16];

    let res = match dek.len() {
        16 => {
            let mut cipher = Ctr128BE::<Aes128>::new_from_slices(dek, &iv)
                .map_err(|e| HdfsError::Protocol(format!("AES-128-CTR init failed: {e}")))?;
            if padding > 0 {
                cipher.apply_keystream(&mut pad_buf[..padding]);
            }
            cipher.apply_keystream(data);
            Ok(())
        }
        24 => {
            let mut cipher = Ctr128BE::<Aes192>::new_from_slices(dek, &iv)
                .map_err(|e| HdfsError::Protocol(format!("AES-192-CTR init failed: {e}")))?;
            if padding > 0 {
                cipher.apply_keystream(&mut pad_buf[..padding]);
            }
            cipher.apply_keystream(data);
            Ok(())
        }
        32 => {
            let mut cipher = Ctr128BE::<Aes256>::new_from_slices(dek, &iv)
                .map_err(|e| HdfsError::Protocol(format!("AES-256-CTR init failed: {e}")))?;
            if padding > 0 {
                cipher.apply_keystream(&mut pad_buf[..padding]);
            }
            cipher.apply_keystream(data);
            Ok(())
        }
        other => Err(HdfsError::Protocol(format!(
            "Unsupported AES key length: {other} bytes"
        ))),
    };
    pad_buf.zeroize();
    res
}

// ---------------------------------------------------------------------------
// KMS REST client (decryptEncryptedKey)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
struct KmsEndpoint {
    https: bool,
    host: String,
    port: u16,
    base_path: String,
}

fn parse_kms_uri(uri: &str) -> Result<Vec<KmsEndpoint>, HdfsError> {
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
        return Err(HdfsError::Protocol(format!(
            "Unsupported key provider URI: {trimmed}"
        )));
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

    let (hosts_part, shared_port) = match authority.rfind(':') {
        Some(idx) if !authority[idx + 1..].contains(';') => {
            let p: u16 = authority[idx + 1..]
                .parse()
                .map_err(|_| HdfsError::Protocol(format!("Invalid port in KMS URI: {trimmed}")))?;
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
                .map_err(|_| HdfsError::Protocol(format!("Invalid port in KMS URI: {trimmed}")))?;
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
        return Err(HdfsError::Protocol(format!(
            "No hosts in KMS URI: {trimmed}"
        )));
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

fn decode_kms_base64(s: &str) -> Result<Vec<u8>, HdfsError> {
    let trimmed = s.trim();
    URL_SAFE_NO_PAD
        .decode(trimmed)
        .or_else(|_| URL_SAFE.decode(trimmed))
        .or_else(|_| STANDARD_NO_PAD.decode(trimmed))
        .or_else(|_| STANDARD.decode(trimmed))
        .map_err(|e| HdfsError::Protocol(format!("Invalid base64 from KMS: {e}")))
}

fn decode_chunked(mut data: &[u8]) -> Result<Vec<u8>, HdfsError> {
    let mut out = Vec::new();
    let mut saw_zero = false;
    while let Some(pos) = data.windows(2).position(|w| w == b"\r\n") {
        let size_str = std::str::from_utf8(&data[..pos])
            .map_err(|_| HdfsError::Protocol("Invalid chunk size from KMS".into()))?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let size = usize::from_str_radix(size_str, 16)
            .map_err(|_| HdfsError::Protocol(format!("Invalid chunk size from KMS: {size_str}")))?;
        data = &data[pos + 2..];
        if size == 0 {
            saw_zero = true;
            break;
        }
        if data.len() < size {
            return Err(HdfsError::Protocol(
                "Truncated chunked body from KMS".into(),
            ));
        }
        out.extend_from_slice(&data[..size]);
        data = &data[size..];
        if data.starts_with(b"\r\n") {
            data = &data[2..];
        }
    }
    if !saw_zero {
        return Err(HdfsError::Protocol(
            "Truncated chunked body from KMS (missing terminator)".into(),
        ));
    }
    Ok(out)
}

fn client_tls_config() -> KmsTlsConfig {
    let dirs = kms_tls::default_conf_dirs(&[]);
    kms_tls::load_tls_config_from_dirs(&dirs, None)
}

fn http_post_json(
    endpoint: &KmsEndpoint,
    path_and_query: &str,
    body: &str,
) -> Result<(u16, serde_json::Value), HdfsError> {
    let tls_client = if endpoint.https {
        let tls_cfg = client_tls_config();
        Some(kms_tls::build_client_config(&tls_cfg).map_err(HdfsError::Protocol)?)
    } else {
        None
    };

    let addr = format!("{}:{}", endpoint.host, endpoint.port);
    let sock_addr = addr
        .to_socket_addrs()
        .map_err(|e| HdfsError::Protocol(format!("KMS resolve {addr} failed: {e}")))?
        .next()
        .ok_or_else(|| HdfsError::Protocol(format!("KMS resolve {addr}: no addresses")))?;

    let mut stream = TcpStream::connect_timeout(&sock_addr, KMS_TIMEOUT)
        .map_err(|e| HdfsError::Protocol(format!("KMS connect {addr} failed: {e}")))?;
    let _ = stream.set_read_timeout(Some(KMS_TIMEOUT));
    let _ = stream.set_write_timeout(Some(KMS_TIMEOUT));

    let req = format!(
        "POST {path_and_query} HTTP/1.1\r\nHost: {}:{}\r\nContent-Type: application/json\r\nAccept: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        endpoint.host,
        endpoint.port,
        body.len()
    );
    let raw = if let Some(client_cfg) = tls_client {
        kms_tls::https_exchange(&mut stream, &endpoint.host, req.as_bytes(), client_cfg)
            .map_err(HdfsError::Protocol)?
    } else {
        stream
            .write_all(req.as_bytes())
            .map_err(|e| HdfsError::Protocol(format!("KMS write failed: {e}")))?;
        let mut buf = Vec::new();
        stream
            .read_to_end(&mut buf)
            .map_err(|e| HdfsError::Protocol(format!("KMS read failed: {e}")))?;
        buf
    };

    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| HdfsError::Protocol("Malformed HTTP response from KMS".into()))?;
    let header_str = std::str::from_utf8(&raw[..header_end])
        .map_err(|_| HdfsError::Protocol("Non-UTF8 HTTP headers from KMS".into()))?;
    let mut lines = header_str.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| HdfsError::Protocol("Empty HTTP status line from KMS".into()))?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| {
            HdfsError::Protocol(format!("Invalid HTTP status from KMS: {status_line}"))
        })?;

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
    } else if let Some(expected) = content_length {
        if body_raw.len() < expected {
            return Err(HdfsError::Protocol(format!(
                "Truncated HTTP body from KMS (got {} of {expected} bytes)",
                body_raw.len()
            )));
        }
        body_raw[..expected].to_vec()
    } else {
        body_raw.to_vec()
    };
    if body_bytes.is_empty() {
        return Ok((status, serde_json::Value::Null));
    }
    let val: serde_json::Value = serde_json::from_slice(&body_bytes)
        .map_err(|e| HdfsError::Protocol(format!("Invalid JSON from KMS (HTTP {status}): {e}")))?;
    Ok((status, val))
}

/// Resolve the KMS provider URI from server defaults or client Hadoop XML config.
pub fn resolve_key_provider_uri<R: Rpc>(
    names: &mut Names<'_, R>,
) -> Result<Option<String>, HdfsError> {
    let resp: GetServerDefaultsResponseProto = request(
        names,
        "getServerDefaults",
        &GetServerDefaultsRequestProto {},
    )?;
    if let Some(uri) = resp
        .server_defaults
        .key_provider_uri
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    {
        return Ok(Some(uri));
    }
    Ok(client_config_key_provider_uri())
}

fn client_config_key_provider_uri() -> Option<String> {
    for dir in kms_tls::default_conf_dirs(&[]) {
        for file in ["core-site.xml", "hdfs-site.xml"] {
            let Ok(text) = std::fs::read_to_string(dir.join(file)) else {
                continue;
            };
            for key in [
                "hadoop.security.key.provider.path",
                "dfs.encryption.key.provider.uri",
            ] {
                if let Some(v) = kms_tls::xml_property(&text, key) {
                    if !v.is_empty() {
                        return Some(v);
                    }
                }
            }
        }
    }
    None
}

/// Decrypt a file's EDEK via KMS `POST /v1/keyversion/<ver>/_eek?eek_op=decrypt`.
/// Returns the plaintext DEK wrapped in `Zeroizing` so key material is wiped on drop.
pub fn decrypt_edek(
    kms_uri: &str,
    user: &str,
    fei: &FileEncryptionInfoProto,
) -> Result<Zeroizing<Vec<u8>>, HdfsError> {
    if fei.suite != CipherSuiteProto::AesCtrNopadding as i32 {
        return Err(HdfsError::Protocol(format!(
            "Unsupported cipher suite proto: {}",
            fei.suite
        )));
    }
    let endpoints = parse_kms_uri(kms_uri)?;
    let encoded_ver = url_encode_component(&fei.ez_key_version_name);
    let encoded_user = url_encode_component(user);
    let payload = serde_json::json!({
        "name": fei.key_name,
        "iv": STANDARD.encode(&fei.iv),
        "material": STANDARD.encode(&fei.key),
    })
    .to_string();

    let mut last_err = None;
    for ep in &endpoints {
        let pq = format!(
            "{}/v1/keyversion/{encoded_ver}/_eek?eek_op=decrypt&user.name={encoded_user}",
            ep.base_path
        );
        match http_post_json(ep, &pq, &payload) {
            Ok((200, val)) => {
                let mat_b64 = val
                    .get("material")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        HdfsError::Protocol("KMS decrypt response missing material".into())
                    })?;
                let dek = decode_kms_base64(mat_b64)?;
                return Ok(Zeroizing::new(dek));
            }
            Ok((status, val)) => {
                if let Some(re) = val.get("RemoteException") {
                    let class = re
                        .get("javaClassName")
                        .and_then(|v| v.as_str())
                        .unwrap_or("java.io.IOException")
                        .to_string();
                    let message = re
                        .get("message")
                        .and_then(|v| v.as_str())
                        .unwrap_or("KMS decrypt error")
                        .to_string();
                    return Err(HdfsError::Remote { class, message });
                }
                return Err(HdfsError::Protocol(format!(
                    "KMS decrypt returned HTTP {status}"
                )));
            }
            Err(e) => last_err = Some(e),
        }
    }
    Err(last_err.unwrap_or_else(|| HdfsError::Protocol("No KMS endpoints available".into())))
}

/// Resolve KMS URI and decrypt EDEK for `fei`.
pub fn decrypt_file_key<R: Rpc>(
    names: &mut Names<'_, R>,
    fei: &FileEncryptionInfoProto,
) -> Result<Zeroizing<Vec<u8>>, HdfsError> {
    let kms_uri = resolve_key_provider_uri(names)?.ok_or_else(|| {
        HdfsError::Protocol("No KeyProvider is configured, cannot access an encrypted file".into())
    })?;
    decrypt_edek(&kms_uri, names.user, fei)
}

// ---------------------------------------------------------------------------
// ClientProtocol Encryption Zone RPC wrappers
// ---------------------------------------------------------------------------

pub fn create_encryption_zone<R: Rpc>(
    names: &mut Names<'_, R>,
    raw_path: &str,
    key_name: &str,
    provision_trash: bool,
) -> Result<(), HdfsError> {
    let path = prepare(names, raw_path)?;
    let _: CreateEncryptionZoneResponseProto = request(
        names,
        "createEncryptionZone",
        &CreateEncryptionZoneRequestProto {
            src: path.clone(),
            key_name: Some(key_name.to_string()),
        },
    )?;
    if provision_trash {
        // Matches CryptoAdmin CreateZoneCommand (CreateEncryptionZoneFlag.PROVISION_TRASH).
        let _ = provision_ez_trash(names, &path);
    }
    Ok(())
}

pub fn list_encryption_zones<R: Rpc>(
    names: &mut Names<'_, R>,
) -> Result<Vec<EncryptionZoneProto>, HdfsError> {
    let mut all = Vec::new();
    let mut prev_id: i64 = -1;
    loop {
        let resp: ListEncryptionZonesResponseProto = request(
            names,
            "listEncryptionZones",
            &ListEncryptionZonesRequestProto { id: prev_id },
        )?;
        let last_id = resp.zones.last().map(|z| z.id);
        all.extend(resp.zones);
        if !resp.has_more {
            break;
        }
        let Some(next_id) = last_id else {
            break;
        };
        if next_id <= prev_id {
            break;
        }
        prev_id = next_id;
    }
    Ok(all)
}

pub fn get_ez_for_path<R: Rpc>(
    names: &mut Names<'_, R>,
    raw_path: &str,
) -> Result<Option<EncryptionZoneProto>, HdfsError> {
    let path = prepare(names, raw_path)?;
    let resp: GetEzForPathResponseProto = request(
        names,
        "getEZForPath",
        &GetEzForPathRequestProto { src: path },
    )?;
    Ok(resp.zone)
}

pub fn get_file_encryption_info<R: Rpc>(
    names: &mut Names<'_, R>,
    raw_path: &str,
) -> Result<Option<FileEncryptionInfoProto>, HdfsError> {
    let path = prepare(names, raw_path)?;
    let resp: GetFileInfoResponseProto = request(
        names,
        "getFileInfo",
        &GetFileInfoRequestProto { src: path.clone() },
    )?;
    let status = resp.fs.ok_or(HdfsError::NotFound(path))?;
    Ok(status.file_encryption_info)
}

/// Port of `DistributedFileSystem.provisionEZTrash(path, HdfsAdmin.TRASH_PERMISSION)`.
pub fn provision_ez_trash<R: Rpc>(
    names: &mut Names<'_, R>,
    raw_path: &str,
) -> Result<(), HdfsError> {
    let path = prepare(names, raw_path)?;
    let ez = get_ez_for_path(names, &path)?
        .ok_or_else(|| HdfsError::InvalidArgument(format!("{path} is not an encryption zone.")))?;
    if path != ez.path {
        return Err(HdfsError::InvalidArgument(format!(
            "{path} is not the root of an encryption zone. Do you mean {}?",
            ez.path
        )));
    }
    let trash_path = if ez.path == "/" {
        "/.Trash".to_string()
    } else {
        format!("{}/.Trash", ez.path.trim_end_matches('/'))
    };
    match file_stat(names, &trash_path) {
        Ok(st) => {
            let mut msg = format!(
                "Will not provision new trash directory for encryption zone {}. Path already exists.",
                ez.path
            );
            if st.kind != INodeKind::Directory {
                msg.push_str(&format!("\r\nWarning: {trash_path} is not a directory"));
            }
            if st.permission != EZ_TRASH_PERMISSION {
                msg.push_str(&format!(
                    "\r\nWarning: the permission of {trash_path} is not rwxrwxrwt"
                ));
            }
            return Err(HdfsError::AlreadyExists(msg));
        }
        Err(HdfsError::NotFound(_)) => {}
        Err(e) => return Err(e),
    }
    let _: MkdirsResponseProto = request(
        names,
        "mkdirs",
        &MkdirsRequestProto {
            src: trash_path,
            masked: perm(EZ_TRASH_PERMISSION),
            create_parent: false,
            unmasked: None,
        },
    )?;
    Ok(())
}

pub fn reencrypt_encryption_zone<R: Rpc>(
    names: &mut Names<'_, R>,
    raw_path: &str,
    start: bool,
) -> Result<(), HdfsError> {
    let path = prepare(names, raw_path)?;
    let action = if start {
        ReencryptActionProto::StartReencrypt as i32
    } else {
        ReencryptActionProto::CancelReencrypt as i32
    };
    let _: ReencryptEncryptionZoneResponseProto = request(
        names,
        "reencryptEncryptionZone",
        &ReencryptEncryptionZoneRequestProto { action, zone: path },
    )?;
    Ok(())
}

/// Format `FileEncryptionInfoProto` matching Hadoop 3.5.0 `FileEncryptionInfo.toStringStable()`.
#[must_use]
pub fn format_file_encryption_info(fei: &FileEncryptionInfoProto) -> String {
    let suite = match CipherSuiteProto::try_from(fei.suite) {
        Ok(CipherSuiteProto::AesCtrNopadding) => {
            "CipherSuite{name='AES/CTR/NoPadding', algorithmBlockSize=16}"
        }
        Ok(CipherSuiteProto::Sm4CtrNopadding) => {
            "CipherSuite{name='SM4/CTR/NoPadding', algorithmBlockSize=16}"
        }
        _ => "CipherSuite{name='Unknown', algorithmBlockSize=0}",
    };
    let ver = match CryptoProtocolVersionProto::try_from(fei.crypto_protocol_version) {
        Ok(CryptoProtocolVersionProto::EncryptionZones) => {
            "CryptoProtocolVersion{description='Encryption zones', version=2, unknownValue=null}"
        }
        _ => "CryptoProtocolVersion{description='Unknown', version=1, unknownValue=null}",
    };
    format!(
        "{{cipherSuite: {suite}, cryptoProtocolVersion: {ver}, edek: {}, iv: {}, keyName: {}, ezKeyVersionName: {}}}",
        hex_lower(&fei.key),
        hex_lower(&fei.iv),
        fei.key_name,
        fei.ez_key_version_name
    )
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calculate_iv_matches_java_big_endian_add_and_carry() {
        let init = [0u8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xfe];
        assert_eq!(
            calculate_iv(&init, 0),
            [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xfe]
        );
        assert_eq!(
            calculate_iv(&init, 2),
            [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0x00]
        );
        // Carry across 64-bit boundary into upper 8 bytes
        let boundary = [
            0, 0, 0, 0, 0, 0, 0, 1, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        ];
        assert_eq!(
            calculate_iv(&boundary, 1),
            [0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0]
        );
        // Full 128-bit wrap
        let all_ff = [0xffu8; 16];
        assert_eq!(calculate_iv(&all_ff, 1), [0u8; 16]);
    }

    #[test]
    fn aes_ctr_offset_matches_full_stream_for_128_and_256() {
        let iv = [0x10u8; 16];
        let plaintext: Vec<u8> = (0..1000).map(|i| (i * 37 % 251) as u8).collect();
        for key_len in [16usize, 32] {
            let key: Vec<u8> = (0..key_len).map(|i| (i as u8).wrapping_mul(7)).collect();
            let mut full_ct = plaintext.clone();
            aes_ctr_crypt_at_offset(&key, &iv, 0, &mut full_ct).unwrap();
            assert_ne!(full_ct, plaintext);

            // Decrypt arbitrary non-aligned slices at various offsets
            for &(off, len) in &[
                (0usize, 13),
                (1, 15),
                (15, 2),
                (16, 16),
                (17, 100),
                (503, 497),
            ] {
                let mut slice = full_ct[off..off + len].to_vec();
                aes_ctr_crypt_at_offset(&key, &iv, off as u64, &mut slice).unwrap();
                assert_eq!(
                    slice,
                    plaintext[off..off + len],
                    "mismatch at off={off}, key_len={key_len}"
                );
            }
        }
    }
}

#[cfg(test)]
mod kms_https_tests {
    use super::*;

    #[test]
    fn parses_https_and_multi_host_kms_uris() {
        let eps = parse_kms_uri("kms://https@192.168.1.66:9600/kms").unwrap();
        assert_eq!(eps.len(), 1);
        assert!(eps[0].https);
        assert_eq!(eps[0].host, "192.168.1.66");
        assert_eq!(eps[0].port, 9600);
        assert_eq!(eps[0].base_path, "/kms");

        let multi = parse_kms_uri("kms://https@kms1;kms2:9600/kms/").unwrap();
        assert_eq!(multi.len(), 2);
        assert!(multi[0].https && multi[1].https);
        assert_eq!(multi[0].host, "kms1");
        assert_eq!(multi[1].host, "kms2");
        assert_eq!(multi[1].port, 9600);

        let http = parse_kms_uri("kms://http@127.0.0.1:16000/kms").unwrap();
        assert!(!http[0].https);
    }
}
