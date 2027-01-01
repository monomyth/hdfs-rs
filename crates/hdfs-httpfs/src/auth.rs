//! Simple authentication, signed `hadoop.auth` cookies, `doas` proxy-user
//! authorization, and path normalization matching Hadoop 3.5.0 HttpFS.

use std::collections::BTreeMap;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::time::{SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use ring::hmac;

use crate::config::{HttpFsConfig, ProxyUserRule};

const COOKIE_TTL_MS: u64 = 36_000_000; // 10 hours (Hadoop default)

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthContext {
    pub real_user: String,
    pub effective_user: String,
    pub set_cookie: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuthError {
    /// 401 Authentication required (missing user.name and no valid hadoop.auth cookie).
    Unauthenticated,
    /// 403 Forbidden (proxy-user authorization failed).
    UnauthorizedImpersonation { real_user: String, doas: String },
    /// 400 Bad Request (malformed username or path).
    BadRequest(String),
}

/// Authenticate a request using `user.name` query param or signed `hadoop.auth` cookie,
/// then enforce `doas` proxy-user rules if `doas` is present and differs from `real_user`.
pub fn authenticate_and_authorize(
    config: &HttpFsConfig,
    query: &str,
    cookie_header: Option<&str>,
    peer_ip: IpAddr,
) -> Result<AuthContext, AuthError> {
    let query_user = query_param_exact(query, "user.name").filter(|u| !u.is_empty());
    let (real_user, issue_cookie) = if let Some(u) = query_user {
        validate_username(&u)?;
        (u, true)
    } else if let Some(u) =
        cookie_header.and_then(|hdr| verify_auth_cookie(hdr, &config.signature_secret))
    {
        (u, false)
    } else if config.anonymous_allowed {
        ("dr.who".to_string(), false)
    } else {
        return Err(AuthError::Unauthenticated);
    };

    let effective_user = match query_param_ci(query, "doas").filter(|d| !d.is_empty()) {
        Some(doas) => {
            validate_username(&doas)?;
            if doas != real_user {
                authorize_impersonation(&config.proxyusers, &real_user, &doas, peer_ip)?;
            }
            doas
        }
        None => real_user.clone(),
    };

    let set_cookie = if issue_cookie {
        Some(make_auth_cookie(&real_user, &config.signature_secret))
    } else {
        None
    };

    Ok(AuthContext {
        real_user,
        effective_user,
        set_cookie,
    })
}

fn validate_username(user: &str) -> Result<(), AuthError> {
    if user.is_empty()
        || user.len() > 256
        || user.bytes().any(|b| {
            b <= 0x20 || b == 0x7f || matches!(b, b'&' | b'=' | b';' | b'"' | b'\'' | b'\\')
        })
    {
        return Err(AuthError::BadRequest(format!(
            "Invalid user name: {user:?}"
        )));
    }
    Ok(())
}

/// Check `httpfs.proxyuser.<real_user>.{hosts,users,groups}` matching Hadoop's
/// `DefaultImpersonationProvider.authorize`.
pub fn authorize_impersonation(
    proxyusers: &BTreeMap<String, ProxyUserRule>,
    real_user: &str,
    doas: &str,
    peer_ip: IpAddr,
) -> Result<(), AuthError> {
    let Some(rule) = proxyusers.get(real_user) else {
        return Err(AuthError::UnauthorizedImpersonation {
            real_user: real_user.to_string(),
            doas: doas.to_string(),
        });
    };

    if !host_matches(&rule.hosts, peer_ip) {
        return Err(AuthError::UnauthorizedImpersonation {
            real_user: real_user.to_string(),
            doas: doas.to_string(),
        });
    }

    let user_allowed = rule.users.iter().any(|u| u == "*" || u == doas);
    let group_allowed = if user_allowed || rule.groups.iter().any(|g| g == "*") {
        true
    } else if !rule.groups.is_empty() {
        let doas_groups = lookup_user_groups(doas);
        rule.groups
            .iter()
            .any(|allowed| doas_groups.iter().any(|g| g == allowed))
    } else {
        false
    };

    if !user_allowed && !group_allowed {
        return Err(AuthError::UnauthorizedImpersonation {
            real_user: real_user.to_string(),
            doas: doas.to_string(),
        });
    }
    Ok(())
}

fn host_matches(hosts: &[String], peer_ip: IpAddr) -> bool {
    if hosts.is_empty() {
        return false;
    }
    for h in hosts {
        if h == "*" {
            return true;
        }
        if h.eq_ignore_ascii_case("localhost") && peer_ip.is_loopback() {
            return true;
        }
        if let Ok(ip) = h.parse::<IpAddr>() {
            if ip == peer_ip {
                return true;
            }
            if let (IpAddr::V4(v4), IpAddr::V6(v6)) = (ip, peer_ip) {
                if v6.to_ipv4_mapped() == Some(v4) {
                    return true;
                }
            }
        }
        if let Some((net_str, prefix_str)) = h.split_once('/') {
            if let (Ok(net_ip), Ok(prefix)) = (net_str.parse::<IpAddr>(), prefix_str.parse::<u8>())
            {
                if ip_in_cidr(peer_ip, net_ip, prefix) {
                    return true;
                }
            }
        }
    }
    false
}

fn ip_in_cidr(ip: IpAddr, net: IpAddr, prefix: u8) -> bool {
    match (ip, net) {
        (IpAddr::V4(a), IpAddr::V4(b)) if prefix <= 32 => {
            let mask = if prefix == 0 {
                0u32
            } else {
                u32::MAX << (32 - prefix)
            };
            (u32::from(a) & mask) == (u32::from(b) & mask)
        }
        (IpAddr::V6(a), IpAddr::V6(b)) if prefix <= 128 => {
            let mask = if prefix == 0 {
                0u128
            } else {
                u128::MAX << (128 - prefix)
            };
            (u128::from(a) & mask) == (u128::from(b) & mask)
        }
        (IpAddr::V6(a), IpAddr::V4(b)) if prefix <= 32 => {
            if let Some(a4) = a.to_ipv4_mapped() {
                ip_in_cidr(IpAddr::V4(a4), IpAddr::V4(b), prefix)
            } else {
                false
            }
        }
        (IpAddr::V4(a), IpAddr::V6(b)) if prefix <= 128 => {
            let a6: Ipv6Addr = a.to_ipv6_mapped();
            let _ = Ipv4Addr::UNSPECIFIED;
            ip_in_cidr(IpAddr::V6(a6), IpAddr::V6(b), prefix)
        }
        _ => false,
    }
}

/// Safe, pure-Rust lookup of OS groups for `user` from `/etc/passwd` and `/etc/group`.
fn lookup_user_groups(user: &str) -> Vec<String> {
    let mut groups = Vec::new();
    let mut primary_gid: Option<String> = None;
    if let Ok(passwd) = fs::read_to_string("/etc/passwd") {
        for line in passwd.lines() {
            let parts: Vec<&str> = line.split(':').collect();
            if parts.len() >= 4 && parts[0] == user {
                primary_gid = Some(parts[3].to_string());
                break;
            }
        }
    }
    if let Ok(group_file) = fs::read_to_string("/etc/group") {
        for line in group_file.lines() {
            let parts: Vec<&str> = line.split(':').collect();
            if parts.len() >= 4 {
                let gname = parts[0];
                let gid = parts[2];
                let members = parts[3];
                if (primary_gid.as_deref() == Some(gid)
                    || members.split(',').any(|m| m.trim() == user))
                    && !groups.iter().any(|g| g == gname)
                {
                    groups.push(gname.to_string());
                }
            }
        }
    }
    groups
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn make_auth_cookie(user: &str, secret: &[u8]) -> String {
    let expires = now_ms().saturating_add(COOKIE_TTL_MS);
    let payload = format!("u={user}&p={user}&t=simple-dt&e={expires}");
    let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
    let sig = STANDARD.encode(hmac::sign(&key, payload.as_bytes()).as_ref());
    format!("hadoop.auth=\"{payload}&s={sig}\"; Path=/; HttpOnly")
}

fn verify_auth_cookie(cookie_header: &str, secret: &[u8]) -> Option<String> {
    for part in cookie_header.split(';') {
        let trimmed = part.trim();
        let Some(raw) = trimmed.strip_prefix("hadoop.auth=") else {
            continue;
        };
        let val = raw.trim().trim_matches('"');
        let (payload, sig_b64) = val.rsplit_once("&s=")?;
        let expected_sig = STANDARD.decode(sig_b64).ok()?;
        let key = hmac::Key::new(hmac::HMAC_SHA256, secret);
        hmac::verify(&key, payload.as_bytes(), &expected_sig).ok()?;

        let mut user = None;
        let mut exp: Option<u64> = None;
        for kv in payload.split('&') {
            if let Some((k, v)) = kv.split_once('=') {
                match k {
                    "u" => user = Some(v.to_string()),
                    "e" => exp = v.parse::<u64>().ok(),
                    _ => {}
                }
            }
        }
        let u = user.filter(|s| !s.is_empty())?;
        if let Some(e) = exp {
            if e < now_ms() {
                return None;
            }
        }
        return Some(u);
    }
    None
}

/// Normalize a `/webhdfs/v1/...` path into a canonical absolute HDFS path.
/// Rejects NUL bytes, control characters, and `..` traversal attempts above `/`.
pub fn normalize_webhdfs_path(raw_path: &str) -> Result<String, String> {
    let rest = raw_path.strip_prefix("/webhdfs/v1").unwrap_or(raw_path);
    let decoded = url_decode(rest)?;
    normalize_decoded_path(&decoded)
}

/// Normalize an already URL-decoded HDFS path without double-decoding.
pub fn normalize_decoded_path(decoded: &str) -> Result<String, String> {
    if decoded.bytes().any(|b| b == 0 || b == b'\r' || b == b'\n') {
        return Err("Invalid path: contains control character".to_string());
    }
    let mut parts: Vec<&str> = Vec::new();
    for seg in decoded.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                if parts.pop().is_none() {
                    return Err("Invalid path: path traversal above root".to_string());
                }
            }
            other => parts.push(other),
        }
    }
    if parts.is_empty() {
        Ok("/".to_string())
    } else {
        Ok(format!("/{}", parts.join("/")))
    }
}

pub fn url_decode(s: &str) -> Result<String, String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(format!("Invalid percent-encoding in {s:?}"));
            }
            let hi = from_hex(bytes[i + 1])
                .ok_or_else(|| format!("Invalid percent-encoding in {s:?}"))?;
            let lo = from_hex(bytes[i + 2])
                .ok_or_else(|| format!("Invalid percent-encoding in {s:?}"))?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| "Invalid UTF-8 in URL path".to_string())
}

pub fn url_decode_query_val(s: &str) -> String {
    let plus_replaced = s.replace('+', " ");
    url_decode(&plus_replaced).unwrap_or(plus_replaced)
}

fn from_hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

pub fn query_param_exact(query: &str, name: &str) -> Option<String> {
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        if let Some((k, v)) = pair.split_once('=') {
            if k == name {
                return Some(url_decode_query_val(v));
            }
        }
    }
    None
}

pub fn query_param_ci(query: &str, name: &str) -> Option<String> {
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        if let Some((k, v)) = pair.split_once('=') {
            if k.eq_ignore_ascii_case(name) {
                return Some(url_decode_query_val(v));
            }
        }
    }
    None
}

pub fn query_params_all_ci(query: &str, name: &str) -> Vec<String> {
    let mut out = Vec::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        if let Some((k, v)) = pair.split_once('=') {
            if k.eq_ignore_ascii_case(name) {
                out.push(url_decode_query_val(v));
            }
        }
    }
    out
}
