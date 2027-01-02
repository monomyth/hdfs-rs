//! `hdfs cacheadmin` — port of Hadoop 3.5.0 `CacheAdmin`.
//!
//! Returns the process exit code: 0 success, 1 usage error, 2 remote error,
//! 255 (-1) for an IllegalArgumentException such as a bad number.

use hdfs_client::{
    add_cache_directive, add_cache_pool, list_cache_directives, list_cache_pools,
    modify_cache_directive, modify_cache_pool, remove_cache_directive, remove_cache_pool,
    CacheDirectiveInfo, CachePoolInfo, Names, Rpc,
};
use hdfs_proto::HdfsError;

const NEVER: i64 = i64::MAX / 4;

struct Done {
    out: String,
    err: String,
    code: i32,
}

impl Done {
    fn ok(out: String) -> Self {
        Self {
            out,
            err: String::new(),
            code: 0,
        }
    }
    fn usage(err: impl Into<String>) -> Self {
        Self {
            out: String::new(),
            err: err.into(),
            code: 1,
        }
    }
}

/// AdminHelper.prettifyException: simple class name and the first message line.
fn prettify(err: &HdfsError) -> String {
    match err {
        HdfsError::Remote { class, message } => {
            let simple = class.rsplit('.').next().unwrap_or(class);
            let first = message.split('\n').next().unwrap_or("");
            if message.is_empty() {
                simple.to_string()
            } else {
                format!("{simple}: {first}")
            }
        }
        other => format!("IOException: {other}"),
    }
}

/// listCachePools/listCacheDirectives go through BatchedRemoteIterator, which does
/// not unwrap RemoteException, so the Java CLI prints "RemoteException: ...".
fn remote_list(err: &HdfsError) -> Done {
    match err {
        HdfsError::Remote { message, .. } => Done {
            out: String::new(),
            err: format!(
                "RemoteException: {}\n",
                message.split('\n').next().unwrap_or("")
            ),
            code: 2,
        },
        other => remote(other),
    }
}

fn remote(err: &HdfsError) -> Done {
    Done {
        out: String::new(),
        err: format!("{}\n", prettify(err)),
        code: 2,
    }
}

fn illegal(message: String) -> Done {
    Done {
        out: String::new(),
        err: format!("IllegalArgumentException: {message}\n"),
        code: 255,
    }
}

fn number_error(message: String) -> Done {
    Done {
        out: String::new(),
        err: format!("NumberFormatException: {message}\n"),
        code: 255,
    }
}

fn for_input_string(s: &str, radix: u32) -> Done {
    if radix == 10 {
        number_error(format!("For input string: \"{s}\""))
    } else {
        number_error(format!("For input string: \"{s}\" under radix {radix}"))
    }
}

fn digits_ok(s: &str, radix: u32) -> bool {
    let digits = s
        .strip_prefix('-')
        .or_else(|| s.strip_prefix('+'))
        .unwrap_or(s);
    !digits.is_empty() && digits.chars().all(|c| unicode_digit(c, radix).is_some())
}

#[derive(Clone, Copy)]
enum NumKind {
    Short,
    Long,
    Int,
}

/// Message Java prints when Short.parseShort, Long.parseLong, or Integer.parseInt fails.
fn number_format(s: &str, radix: u32, kind: NumKind) -> Done {
    if !digits_ok(s, radix) {
        return for_input_string(s, radix);
    }
    match kind {
        NumKind::Short => {
            if parse_radix_i64(s, radix).is_some_and(|v| i32::try_from(v).is_ok()) {
                number_error(format!("Value out of range. Value:\"{s}\" Radix:{radix}"))
            } else {
                for_input_string(s, radix)
            }
        }
        NumKind::Long | NumKind::Int => for_input_string(s, radix),
    }
}

/// StringUtils.popOptionWithArgument.
fn pop_option_with_argument(name: &str, args: &mut Vec<String>) -> Result<Option<String>, Done> {
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--" {
            break;
        }
        if args[i] == name {
            args.remove(i);
            if i >= args.len() {
                return Err(illegal(format!("option {name} requires 1 argument.")));
            }
            return Ok(Some(args.remove(i)));
        }
        i += 1;
    }
    Ok(None)
}

fn pop_option(name: &str, args: &mut Vec<String>) -> bool {
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--" {
            break;
        }
        if args[i] == name {
            args.remove(i);
            return true;
        }
        i += 1;
    }
    false
}

fn pop_first_non_option(args: &mut Vec<String>) -> Option<String> {
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--" {
            if i + 1 >= args.len() {
                return None;
            }
            return Some(args.remove(i + 1));
        } else if !args[i].starts_with('-') {
            return Some(args.remove(i));
        }
        i += 1;
    }
    None
}

fn unicode_digit(c: char, radix: u32) -> Option<u32> {
    // Character.digit accepts Unicode decimal digits, not only ASCII.
    if let Some(v) = c.to_digit(radix) {
        return Some(v);
    }
    const RANGES: &[(u32, u32)] = &[
        (0x0660, 0x0669),
        (0x06F0, 0x06F9),
        (0x07C0, 0x07C9),
        (0x0966, 0x096F),
        (0x09E6, 0x09EF),
        (0x0A66, 0x0A6F),
        (0x0AE6, 0x0AEF),
        (0x0B66, 0x0B6F),
        (0x0BE6, 0x0BEF),
        (0x0C66, 0x0C6F),
        (0x0CE6, 0x0CEF),
        (0x0D66, 0x0D6F),
        (0x0DE6, 0x0DEF),
        (0x0E50, 0x0E59),
        (0x0ED0, 0x0ED9),
        (0x0F20, 0x0F29),
        (0x1040, 0x1049),
        (0x1090, 0x1099),
        (0x17E0, 0x17E9),
        (0x1810, 0x1819),
        (0x1946, 0x194F),
        (0x19D0, 0x19D9),
        (0x1A80, 0x1A89),
        (0x1A90, 0x1A99),
        (0x1B50, 0x1B59),
        (0x1BB0, 0x1BB9),
        (0x1C40, 0x1C49),
        (0x1C50, 0x1C59),
        (0xA620, 0xA629),
        (0xA8D0, 0xA8D9),
        (0xA900, 0xA909),
        (0xA9D0, 0xA9D9),
        (0xA9F0, 0xA9F9),
        (0xAA50, 0xAA59),
        (0xABF0, 0xABF9),
        (0xFF10, 0xFF19),
        (0x104A0, 0x104A9),
        (0x10D30, 0x10D39),
        (0x11066, 0x1106F),
        (0x110F0, 0x110F9),
        (0x11136, 0x1113F),
        (0x111D0, 0x111D9),
        (0x112F0, 0x112F9),
        (0x11450, 0x11459),
        (0x114D0, 0x114D9),
        (0x11650, 0x11659),
        (0x116C0, 0x116C9),
        (0x11730, 0x11739),
        (0x118E0, 0x118E9),
        (0x11950, 0x11959),
        (0x11C50, 0x11C59),
        (0x11D50, 0x11D59),
        (0x11DA0, 0x11DA9),
        (0x11F50, 0x11F59),
        (0x16A60, 0x16A69),
        (0x16AC0, 0x16AC9),
        (0x16B50, 0x16B59),
        (0x1D7CE, 0x1D7D7),
        (0x1D7D8, 0x1D7E1),
        (0x1D7E2, 0x1D7EB),
        (0x1D7EC, 0x1D7F5),
        (0x1D7F6, 0x1D7FF),
        (0x1E140, 0x1E149),
        (0x1E2F0, 0x1E2F9),
        (0x1E4F0, 0x1E4F9),
        (0x1E950, 0x1E959),
        (0x1FBF0, 0x1FBF9),
    ];
    let cp = c as u32;
    for &(start, end) in RANGES {
        if cp >= start && cp <= end {
            let v = cp - start;
            return (v < radix).then_some(v);
        }
    }
    None
}

fn parse_radix_i64(s: &str, radix: u32) -> Option<i64> {
    // Long.parseLong walks UTF-16 code units, so a supplementary-plane
    // digit is two surrogate units and is rejected.
    let units: Vec<u16> = s.encode_utf16().collect();
    parse_radix_units(&units, radix)
}

fn parse_radix_units(units: &[u16], radix: u32) -> Option<i64> {
    let (neg, digits) = match units.first() {
        Some(u) if *u == b'-' as u16 => (true, &units[1..]),
        Some(u) if *u == b'+' as u16 => (false, &units[1..]),
        _ => (false, units),
    };
    if digits.is_empty() {
        return None;
    }
    let mut value: i64 = 0;
    for &u in digits {
        if u == b'+' as u16 || u == b'-' as u16 {
            return None;
        }
        let c = char::from_u32(u32::from(u))?;
        let d = unicode_digit(c, radix)?;
        value = value.checked_mul(i64::from(radix))?;
        value = value.checked_sub(i64::from(d))?;
    }
    if neg {
        Some(value)
    } else {
        value.checked_neg()
    }
}

fn utf16_lossy(units: &[u16]) -> String {
    let mut out = String::new();
    let mut i = 0;
    while i < units.len() {
        let u = units[i];
        if (0xD800..=0xDBFF).contains(&u) {
            if i + 1 < units.len() && (0xDC00..=0xDFFF).contains(&units[i + 1]) {
                let cp = 0x10000
                    + (((u32::from(u) - 0xD800) << 10) | (u32::from(units[i + 1]) - 0xDC00));
                out.push(char::from_u32(cp).unwrap_or('?'));
                i += 2;
                continue;
            }
            out.push('?');
        } else if (0xDC00..=0xDFFF).contains(&u) {
            out.push('?');
        } else {
            out.push(char::from_u32(u32::from(u)).unwrap_or('?'));
        }
        i += 1;
    }
    out
}

fn parse_long(s: &str) -> Option<i64> {
    parse_radix_i64(s, 10)
}

/// Integer.parseInt(s, 8), then FsPermission keeps the permission bits.
fn parse_int_octal(s: &str) -> Option<i32> {
    let (neg, digits) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    if digits.is_empty() || digits.starts_with('+') || digits.starts_with('-') {
        return None;
    }
    let signed = if neg {
        format!("-{digits}")
    } else {
        digits.to_string()
    };
    let value = parse_radix_i64(&signed, 8)?;
    let value = i32::try_from(value).ok()?;
    // FsPermission.toShort keeps only the permission bits.
    Some(value & 0o1777)
}

/// Short.parseShort(s) or Short.parseShort(s, 8).
fn parse_short(s: &str, radix: u32) -> Option<i16> {
    let (neg, digits) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    if digits.is_empty() || digits.starts_with('+') || digits.starts_with('-') {
        return None;
    }
    let signed = if neg {
        format!("-{digits}")
    } else {
        digits.to_string()
    };
    let value = parse_radix_i64(&signed, radix)?;
    i16::try_from(value).ok()
}

/// DFSUtil.parseRelativeTime.
fn parse_relative_time(rel: &str) -> Result<i64, String> {
    let units: Vec<u16> = rel.encode_utf16().collect();
    if units.len() < 2 {
        return Err(format!(
            "Unable to parse relative time value of {rel}: too short"
        ));
    }
    let unit = units[units.len() - 1];
    let number_units = &units[..units.len() - 1];
    let number = utf16_lossy(number_units);
    let Ok(mut ttl) = parse_radix_units(number_units, 10).ok_or(()) else {
        return Err(format!(
            "Unable to parse relative time value of {rel}: {number} is not a number"
        ));
    };
    match unit {
        u if u == b's' as u16 => {}
        u if u == b'm' as u16 => ttl = ttl.wrapping_mul(60),
        u if u == b'h' as u16 => ttl = ttl.wrapping_mul(60 * 60),
        u if u == b'd' as u16 => ttl = ttl.wrapping_mul(60 * 60 * 24),
        other => {
            let shown = utf16_lossy(&[other]);
            return Err(format!(
                "Unable to parse relative time value of {rel}: unknown time unit {shown}"
            ));
        }
    }
    Ok(ttl.wrapping_mul(1000))
}

/// CacheAdmin.parseExpirationString.
fn parse_expiration(ttl: Option<&str>) -> Result<Option<(i64, bool)>, String> {
    match ttl {
        None => Ok(None),
        Some(t) if t.eq_ignore_ascii_case("never") => Ok(Some((NEVER, true))),
        Some(t) => {
            let millis = parse_relative_time(t)?;
            // Expiration.newRelative rejects values above MAX_RELATIVE_EXPIRY_MS.
            if millis > NEVER {
                return Err(TOO_FAR.into());
            }
            Ok(Some((millis, true)))
        }
    }
}

fn parse_ttl(ttl: Option<&str>) -> Result<Option<i64>, String> {
    match ttl {
        None => Ok(None),
        Some(t) if t.eq_ignore_ascii_case("never") => Ok(Some(NEVER)),
        Some(t) => Ok(Some(parse_relative_time(t)?)),
    }
}

fn parse_limit(limit: Option<&str>) -> Result<Option<i64>, Done> {
    match limit {
        None => Ok(None),
        Some(l) if l.eq_ignore_ascii_case("unlimited") => Ok(Some(i64::MAX)),
        Some(l) => parse_long(l)
            .map(Some)
            .ok_or_else(|| number_format(l, 10, NumKind::Long)),
    }
}

fn validate_java_path(path: &str) -> Result<(), Done> {
    if path.is_empty() {
        return Err(illegal("Can not create a Path from an empty string".into()));
    }
    if let Some(colon) = path.find(':') {
        let slash = path.find('/');
        if slash.is_none_or(|s| colon < s) {
            let scheme = &path[..colon];
            let rest = &path[colon + 1..];
            if rest.is_empty() {
                let index = path.encode_utf16().count();
                return Err(illegal(format!(
                    "java.net.URISyntaxException: Expected scheme-specific part at index {index}: {path}"
                )));
            }
            if !rest.starts_with('/') {
                let mut normalized = rest.to_string();
                while normalized.contains("//") {
                    normalized = normalized.replace("//", "/")
                }
                if normalized.len() > 1 && normalized.ends_with('/') {
                    normalized.pop();
                }
                let mut quoted = String::new();
                for c in normalized.chars() {
                    let cp = c as u32;
                    if cp <= 0x20 || cp == 0x7f || "\"#%<>?[\\]^`{|}".contains(c) {
                        quoted.push_str(&format!("%{cp:02X}"));
                    } else {
                        quoted.push(c);
                    }
                }
                return Err(illegal(format!(
                    "java.net.URISyntaxException: Relative path in absolute URI: {scheme}:{quoted}"
                )));
            }
        }
    }
    validate_uri_components(path)
}

#[derive(Debug)]
struct JavaPath {
    scheme: Option<String>,
    authority: Option<String>,
    path: String,
}

impl JavaPath {
    fn parse(input: &str) -> Self {
        let mut start = 0;
        let mut scheme = None;
        let mut authority = None;
        if let Some(colon) = input.find(':') {
            if input.find('/').is_none_or(|slash| colon < slash) {
                scheme = Some(input[..colon].to_string());
                start = colon + 1;
            }
        }
        if input[start..].starts_with("//") && input.len() - start > 2 {
            let end = input[start + 2..]
                .find('/')
                .map(|i| start + 2 + i)
                .unwrap_or(input.len());
            let a = &input[start + 2..end];
            if !a.is_empty() {
                authority = Some(a.to_string());
            }
            start = end;
        }
        Self {
            scheme,
            authority,
            path: input[start..].to_string(),
        }
    }

    fn normalized(&self) -> Self {
        Self {
            scheme: self.scheme.clone(),
            authority: self.authority.clone(),
            path: normalize_uri_path(&self.path),
        }
    }

    fn display(&self) -> String {
        let mut out = String::new();
        if let Some(s) = &self.scheme {
            out.push_str(s);
            out.push(':');
        }
        if let Some(a) = &self.authority {
            out.push_str("//");
            out.push_str(a);
        }
        out.push_str(&self.path);
        out
    }
}

fn quote_uri(s: &str) -> String {
    let mut quoted = String::new();
    for c in s.chars() {
        let cp = c as u32;
        if cp <= 0x20
            || cp == 0x7f
            || [34, 35, 37, 60, 62, 63, 91, 92, 93, 94, 96, 123, 124, 125].contains(&cp)
        {
            quoted.push_str(&format!("%{cp:02X}"));
        } else {
            quoted.push(c);
        }
    }
    quoted
}

/// java.net.URI normalization: remove dot segments, retaining unresolved parent segments.
fn normalize_uri_path(path: &str) -> String {
    let mut collapsed = String::new();
    for c in path.chars() {
        if c == '/' && collapsed.ends_with('/') {
            continue;
        }
        collapsed.push(c);
    }
    if collapsed.len() > 1 && collapsed.ends_with('/') {
        collapsed.pop();
    }
    if !collapsed.split('/').any(|p| p == "." || p == "..") {
        return collapsed;
    }
    let absolute = collapsed.starts_with('/');
    let mut parts: Vec<&str> = Vec::new();
    let split: Vec<&str> = collapsed.split('/').collect();
    for part in split.iter().copied() {
        match part {
            "" => {}
            "." => {}
            ".." => {
                if parts.last().is_some_and(|last| *last != "..") {
                    parts.pop();
                } else {
                    parts.push("..");
                }
            }
            other => parts.push(other),
        }
    }
    let mut out = parts.join("/");
    if absolute {
        out.insert(0, '/');
        if split.last() == Some(&".") && out.len() > 1 {
            out.push('/');
        }
    }
    out
}

fn split_authority(authority: &str) -> (String, Option<u16>) {
    let hostport = authority
        .rsplit_once('@')
        .map(|(_, h)| h)
        .unwrap_or(authority);
    if hostport.starts_with('[') {
        if let Some(end) = hostport.find(']') {
            let host = &hostport[..=end];
            let port = hostport[end + 1..]
                .strip_prefix(':')
                .and_then(|p| p.parse().ok());
            return (host.to_string(), port);
        }
    }
    match hostport.rsplit_once(':') {
        Some((host, port)) => (host.to_string(), port.parse::<u16>().ok()),
        None => (hostport.to_string(), None),
    }
}

fn canonical_authority(authority: &str) -> String {
    let default = DEFAULT_FS.with(|u| u.borrow().clone());
    let default_auth = default.strip_prefix("hdfs://").unwrap_or(&default);
    // Logical HA nameservices are not DNS names.
    if authority.eq_ignore_ascii_case(default_auth) {
        return authority.to_ascii_lowercase();
    }
    let (host, port) = split_authority(authority);
    if authority.contains(':') && port.is_none() && !authority.ends_with(']') {
        return authority.to_ascii_lowercase();
    }
    format!("{}:{}", host.to_ascii_lowercase(), port.unwrap_or(8020))
}

fn same_authority(a: &str, b: &str) -> bool {
    if a.eq_ignore_ascii_case(b) {
        return true;
    }
    canonical_authority(a) == canonical_authority(b)
}

fn default_authority() -> String {
    DEFAULT_FS.with(|u| {
        let u = u.borrow();
        u.strip_prefix("hdfs://").unwrap_or(&u).to_string()
    })
}

fn validate_uri_components(input: &str) -> Result<(), Done> {
    let p = JavaPath::parse(input);
    let mut normalized = p.path.clone();
    while normalized.contains("//") {
        normalized = normalized.replace("//", "/");
    }
    if normalized.len() > 1 && normalized.ends_with('/') {
        normalized.pop();
    }
    let mut encoded = String::new();
    if let Some(s) = &p.scheme {
        encoded.push_str(s);
        encoded.push(':');
    }
    let prefix_len = encoded.encode_utf16().count() + 2;
    if let Some(a) = &p.authority {
        encoded.push_str("//");
        encoded.push_str(a);
    }
    if p.authority.is_none() {
        let rest = input
            .find(':')
            .filter(|colon| p.scheme.is_some() && *colon < input.len())
            .map(|colon| &input[colon + 1..])
            .unwrap_or(input);
        if rest.starts_with("///") {
            encoded.push_str("//");
        }
    }
    encoded.push_str(&quote_uri(&normalized));
    let error = |message: &str, index: usize| {
        illegal(format!(
            "java.net.URISyntaxException: {message} at index {index}: {encoded}"
        ))
    };

    if let Some(s) = &p.scheme {
        if s.is_empty() {
            return Err(error("Expected scheme name", 0));
        }
        let mut index = 0;
        for (i, c) in s.chars().enumerate() {
            let valid = if i == 0 {
                c.is_ascii_alphabetic()
            } else {
                c.is_ascii_alphanumeric() || c == '+' || c == '-' || c == '.'
            };
            if !valid {
                return Err(error("Illegal character in scheme name", index));
            }
            index += c.len_utf16();
        }
    }
    if let Some(a) = &p.authority {
        let user_len = a.rfind('@').map(|i| i + 1).unwrap_or(0);
        let host = &a[user_len..];
        let base = prefix_len + a[..user_len].encode_utf16().count();
        if let Some(ipv6) = host.strip_prefix('[') {
            let Some(end) = ipv6.find(']') else {
                return Err(error(
                    "Expected closing bracket for IPv6 address",
                    prefix_len + a.encode_utf16().count(),
                ));
            };
            let address = &ipv6[..end];
            let plain = address.split('%').next().unwrap_or(address);
            if plain.parse::<std::net::Ipv6Addr>().is_err() {
                return Err(error("Malformed IPv6 address", base + 1));
            }
            let suffix = &ipv6[end + 1..];
            if !suffix.is_empty() {
                if let Some(port) = suffix.strip_prefix(':') {
                    if let Some(i) = port.find(|c: char| !c.is_ascii_digit()) {
                        return Err(error(
                            "Illegal character in port number",
                            base + end + 3 + i,
                        ));
                    }
                } else {
                    return Err(error("Illegal character in hostname", base + end + 2));
                }
            }
        } else if let Some(i) = host.find(['[', ']']) {
            return Err(error(
                "Illegal character in hostname",
                base + host[..i].encode_utf16().count(),
            ));
        }
    }
    Ok(())
}

fn check_resolved_uri(
    input: &str,
    expected_authority: &str,
    selected_other: bool,
) -> Result<String, Done> {
    let mut p = JavaPath::parse(input).normalized();
    if !p.path.starts_with('/') && p.scheme.is_none() && p.authority.is_some() {
        p.scheme = Some("hdfs".to_string());
    }
    let expected = format!("hdfs://{expected_authority}");
    if let Some(scheme) = &p.scheme {
        let matches = scheme.eq_ignore_ascii_case("hdfs")
            && match &p.authority {
                Some(a) if selected_other => a.eq_ignore_ascii_case(expected_authority),
                Some(a) => same_authority(a, expected_authority),
                None => true,
            };
        if !matches {
            return Err(illegal(format!(
                "Wrong FS: {}, expected: {expected}",
                p.display()
            )));
        }
    }
    let components: Vec<&str> = p.path.split('/').collect();
    let nonempty: Vec<&str> = components
        .iter()
        .copied()
        .filter(|c| !c.is_empty())
        .collect();
    let mut ok = p.path.starts_with('/');
    for (i, c) in components.iter().copied().enumerate() {
        if c.is_empty() {
            if i != 0 && i != components.len() - 1 {
                ok = false;
            }
            continue;
        }
        if c == "." || c.contains(':') {
            ok = false;
        }
        if c == ".."
            && !(nonempty.len() > 4 && nonempty[0] == ".reserved" && nonempty[1] == ".inodes")
        {
            ok = false;
        }
    }
    if !ok {
        return Err(illegal(format!(
            "Pathname {} from {} is not a valid DFS filename.",
            p.path,
            p.display()
        )));
    }
    let mut out = p.path;
    if out.len() > 1 && out.ends_with('/') {
        out.pop();
    }
    Ok(out)
}

fn filesystem_io_error(removing: bool, full_class: &str, message: String) -> Done {
    let simple = full_class.rsplit('.').next().unwrap_or(full_class);
    if removing {
        Done {
            out: String::new(),
            err: format!("{simple}: {message}\n"),
            code: 2,
        }
    } else {
        Done {
            out: String::new(),
            err: format!("Exception in thread \"main\" {full_class}: {message}\n"),
            code: 1,
        }
    }
}

/// Select the filesystem named by the URI, as addDirective and removeDirectives do.
fn select_path_filesystem<R: Rpc>(
    names: &mut Names<'_, R>,
    input: &str,
    removing: bool,
) -> Result<String, Done> {
    let p = JavaPath::parse(input).normalized();
    if p.scheme.is_none() && p.authority.is_none() {
        return check_dfs_name(input);
    }
    let scheme = p.scheme.as_deref().unwrap_or("null");
    let not_hdfs = |class: &str, uri: String| {
        Err(illegal(format!(
            "FileSystem {uri} is not an HDFS file system. The fs class is: {class}"
        )))
    };
    match scheme {
        "hdfs" => {
            let default = default_authority();
            let Some(authority) = p.authority.as_deref() else {
                return check_resolved_uri(input, &default, false);
            };
            if same_authority(authority, &default) {
                return check_resolved_uri(input, &default, false);
            }
            let (host, port) = split_authority(authority);
            if host.is_empty() {
                return Err(filesystem_io_error(
                    removing,
                    "java.io.IOException",
                    format!("Incomplete HDFS URI, no host: {}", p.display()),
                ));
            }
            let checked = check_resolved_uri(input, authority, true)?;
            let address = if port.is_some() {
                authority.to_string()
            } else {
                format!("{authority}:8020")
            };
            let rpc = match names.open_authority.as_mut() {
                Some(open) => open(&address),
                None => Err(HdfsError::InvalidArgument(format!("no route to {address}"))),
            };
            match rpc {
                Ok(rpc) => {
                    names.direct = Some(rpc);
                    Ok(checked)
                }
                Err(e) => Err(remote(&e)),
            }
        }
        "file" => not_hdfs("org.apache.hadoop.fs.LocalFileSystem", "file:///".into()),
        "http" => not_hdfs("org.apache.hadoop.fs.http.HttpFileSystem", p.display()),
        "https" => not_hdfs("org.apache.hadoop.fs.http.HttpsFileSystem", p.display()),
        "ftp" => not_hdfs("org.apache.hadoop.fs.ftp.FTPFileSystem", p.display()),
        other => Err(filesystem_io_error(
            removing,
            "org.apache.hadoop.fs.UnsupportedFileSystemException",
            format!("No FileSystem for scheme \"{other}\""),
        )),
    }
}

/// Path normalization as the client does with `new Path(path)`.
fn normalize(path: &str) -> String {
    let mut path = path.to_string();
    if !path.starts_with('/') {
        // FileSystem resolves a relative path against the user's home, /user/<login>.
        let user = LOGIN_USER.with(|u| u.borrow().clone());
        path = format!("/user/{user}/{path}");
    }
    while path.contains("//") {
        path = path.replace("//", "/");
    }
    if path.len() > 1 && path.ends_with('/') {
        path.pop();
    }
    let absolute = path.starts_with('/');
    let mut parts: Vec<&str> = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                if parts.last().is_some_and(|last| *last != "..") {
                    parts.pop();
                } else if !absolute {
                    parts.push("..");
                }
            }
            other => parts.push(other),
        }
    }
    let mut out = parts.join("/");
    if absolute {
        out.insert(0, '/');
    }
    out
}

fn duration_to_string(duration_ms: i64) -> String {
    let negative = duration_ms < 0;
    let duration_ms = duration_ms.unsigned_abs();
    let mut secs = duration_ms / 1000;
    let days = secs / 86_400;
    secs -= days * 86_400;
    let hours = secs / 3_600;
    secs -= hours * 3_600;
    let minutes = secs / 60;
    secs -= minutes * 60;
    format!(
        "{}{days:03}:{hours:02}:{minutes:02}:{secs:02}.{:03}",
        if negative { "-" } else { "" },
        duration_ms % 1000
    )
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn be32(data: &[u8], at: usize) -> Option<i64> {
    data.get(at..at + 4)
        .map(|b| i64::from(i32::from_be_bytes([b[0], b[1], b[2], b[3]])))
}

fn be64(data: &[u8], at: usize) -> Option<i64> {
    data.get(at..at + 8)
        .map(|b| i64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]))
}

/// Offset east of UTC at `secs` from the local TZif file.
fn local_offset(secs: i64) -> i64 {
    let tz = std::env::var("TZ").unwrap_or_default();
    let path = if let Some(rest) = tz.strip_prefix(':') {
        format!("/usr/share/zoneinfo/{rest}")
    } else if !tz.is_empty() {
        format!("/usr/share/zoneinfo/{tz}")
    } else {
        "/etc/localtime".to_string()
    };
    let Ok(data) = std::fs::read(&path) else {
        return 0;
    };
    tzif_offset(&data, secs).unwrap_or(0)
}

fn tzif_offset(data: &[u8], secs: i64) -> Option<i64> {
    if data.len() < 44 || &data[..4] != b"TZif" {
        return None;
    }
    let version = data[4];
    let mut base = 0;
    let mut wide = false;
    if version == b'2' || version == b'3' {
        let isut = be32(data, 20)? as usize;
        let isstd = be32(data, 24)? as usize;
        let leap = be32(data, 28)? as usize;
        let timecnt = be32(data, 32)? as usize;
        let typecnt = be32(data, 36)? as usize;
        let charcnt = be32(data, 40)? as usize;
        base = 44 + timecnt * 5 + typecnt * 6 + charcnt + leap * 8 + isstd + isut;
        wide = true;
    }
    let timecnt = be32(data, base + 32)? as usize;
    let typecnt = be32(data, base + 36)? as usize;
    let time_size = if wide { 8 } else { 4 };
    let times_at = base + 44;
    let idx_at = times_at + timecnt * time_size;
    let types_at = idx_at + timecnt;
    let mut chosen: Option<usize> = None;
    for i in 0..timecnt {
        let t = if wide {
            be64(data, times_at + i * 8)?
        } else {
            be32(data, times_at + i * 4)?
        };
        if t <= secs {
            chosen = Some(*data.get(idx_at + i)? as usize);
        } else {
            break;
        }
    }
    let index = match chosen {
        Some(i) => i,
        None => (0..typecnt)
            .find(|i| data.get(types_at + i * 6 + 4) == Some(&0))
            .unwrap_or(0),
    };
    be32(data, types_at + index * 6)
}

fn iso8601(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let offset = local_offset(secs);
    let local = secs + offset;
    let days = local.div_euclid(86_400);
    let rem = local.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let sign = if offset < 0 { '-' } else { '+' };
    let abs = offset.abs();
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}{sign}{:02}{:02}",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60,
        abs / 3600,
        abs % 3600 / 60
    )
}

/// FsPermission.toString.
fn permission_string(mode: i32) -> String {
    let sym = |bits: i32| -> String {
        let mut s = String::new();
        s.push(if bits & 4 != 0 { 'r' } else { '-' });
        s.push(if bits & 2 != 0 { 'w' } else { '-' });
        s.push(if bits & 1 != 0 { 'x' } else { '-' });
        s
    };
    let mut out = format!(
        "{}{}{}",
        sym(mode >> 6 & 7),
        sym(mode >> 3 & 7),
        sym(mode & 7)
    );
    if mode & 0o1000 != 0 {
        let last = if mode & 1 != 0 { 't' } else { 'T' };
        out.pop();
        out.push(last);
    }
    out
}

/// TableListing with no wrapping: columns padded to max width + 1, one space between.
fn table(columns: &[(&str, bool)], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = columns.iter().map(|(title, _)| title.len() + 1).collect();
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            widths[i] = widths[i].max(cell.len() + 1);
        }
    }
    let mut out = String::new();
    let header: Vec<String> = columns.iter().map(|(t, _)| t.to_string()).collect();
    for row in std::iter::once(&header).chain(rows.iter()) {
        let mut line = String::new();
        for (i, cell) in row.iter().enumerate() {
            if i > 0 {
                line.push(' ');
            }
            let pad = widths[i].saturating_sub(cell.len());
            if columns[i].1 {
                line.push_str(&" ".repeat(pad));
                line.push_str(cell);
            } else {
                line.push_str(cell);
                line.push_str(&" ".repeat(pad));
            }
        }
        out.push_str(line.trim_end_matches(|c| c == ' ' && false));
        out.push('\n');
    }
    out
}

thread_local! {
    static DEFAULT_FS: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
    static LOGIN_USER: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
}

/// Hadoop 3.5.0 CacheAdmin -help texts, printed to stderr.
const HELP_ADDDIRECTIVE: &str = "[-addDirective -path <path> -pool <pool-name> [-force] [-replication <replication>] [-ttl <time-to-live>]]\n\nAdd a new cache directive.\n\n<path>          A path to cache. The path can be a directory or a file.        \n<pool-name>     The pool to which the directive will be added. You must have   \n                write permission on the cache pool in order to add new         \n                directives.                                                    \n-force          Skips checking of cache pool resource limits.                  \n<replication>   The cache replication factor to use. Defaults to 1.            \n<time-to-live>  How long the directive is valid. Can be specified in minutes,  \n                hours, and days, e.g. 30m, 4h, 2d. Valid units are [smhd].     \n                \"never\" indicates a directive that never expires. If           \n                unspecified, the directive never expires.                      \n";
const HELP_MODIFYDIRECTIVE: &str = "[-modifyDirective -id <id> [-path <path>] [-force] [-replication <replication>] [-pool <pool-name>] [-ttl <time-to-live>]]\n\nModify a cache directive.\n\n<id>            The ID of the directive to modify (required)                   \n<path>          A path to cache. The path can be a directory or a file.        \n                (optional)                                                     \n-force          Skips checking of cache pool resource limits.                  \n<replication>   The cache replication factor to use. (optional)                \n<pool-name>     The pool to which the directive will be added. You must have   \n                write permission on the cache pool in order to move a directive\n                into it. (optional)                                            \n<time-to-live>  How long the directive is valid. Can be specified in minutes,  \n                hours, and days, e.g. 30m, 4h, 2d. Valid units are [smhd].     \n                \"never\" indicates a directive that never expires.              \n";
const HELP_LISTDIRECTIVES: &str = "[-listDirectives [-stats] [-path <path>] [-pool <pool>] [-id <id>]]\n\nList cache directives.\n\n-stats  List path-based cache directive statistics.                            \n<path>  List only cache directives with this path. Note that if there is a     \n        cache directive for <path> in a cache pool that we don't have read     \n        access for, it will not be listed.                                     \n<pool>  List only path cache directives in that pool.                          \n<id>    List the cache directive with this id.                                 \n";
const HELP_REMOVEDIRECTIVE: &str = "[-removeDirective <id>]\n\nRemove a cache directive.\n\n<id>  The id of the cache directive to remove.  You must have write permission \n      on the pool of the directive in order to remove it.  To see a list of    \n      cache directive IDs, use the -listDirectives command.                    \n";
const HELP_REMOVEDIRECTIVES: &str = "[-removeDirectives -path <path>]\n\nRemove every cache directive with the specified path.\n\n-path <path>  The path of the cache directives to remove.  You must have write \n              permission on the pool of the directive in order to remove it.   \n              To see a list of cache directives, use the -listDirectives       \n              command.                                                         \n";
const HELP_ADDPOOL: &str = "[-addPool <name> [-owner <owner>] [-group <group>] [-mode <mode>] [-limit <limit>] [-defaultReplication <defaultReplication>] [-maxTtl <maxTtl>]]\n\nAdd a new cache pool.\n\n<name>                Name of the new pool.                                    \n<owner>               Username of the owner of the pool. Defaults to the       \n                      current user.                                            \n<group>               Group of the pool. Defaults to the primary group name of \n                      the current user.                                        \n<mode>                UNIX-style permissions for the pool. Permissions are     \n                      specified in octal, e.g. 0755. By default, this is set to\n                      0755.                                                    \n<limit>               The maximum number of bytes that can be cached by        \n                      directives in this pool, in aggregate. By default, no    \n                      limit is set.                                            \n<defaultReplication>  The default replication number for cache directive in the\n                      pool. If not set, the replication is set to 1            \n<maxTtl>              The maximum allowed time-to-live for directives being    \n                      added to the pool. This can be specified in seconds,     \n                      minutes, hours, and days, e.g. 120s, 30m, 4h, 2d. Valid  \n                      units are [smhd]. By default, no maximum is set. A value \n                      of \"never\" specifies that there is no limit.             \n";
const HELP_MODIFYPOOL: &str = "[-modifyPool <name> [-owner <owner>] [-group <group>] [-mode <mode>] [-limit <limit>] [-defaultReplication <defaultReplication>] [-maxTtl <maxTtl>]]\n\nModifies the metadata of an existing cache pool. See usage of -addPool for more\ndetails.\n\n<name>                Name of the pool to modify.                              \n<owner>               Username of the owner of the pool                        \n<group>               Groupname of the group of the pool.                      \n<mode>                Unix-style permissions of the pool in octal.             \n<limit>               Maximum number of bytes that can be cached by this pool. \n<defaultReplication>  Default replication num for directives in this pool      \n<maxTtl>              The maximum allowed time-to-live for directives being    \n                      added to the pool.                                       \n";
const HELP_REMOVEPOOL: &str = "[-removePool <name>]\n\nRemove a cache pool. This also uncaches paths associated with the pool.\n\n<name>  Name of the cache pool to remove.\n";
const HELP_LISTPOOLS: &str = "[-listPools [-stats] [<name>]]\n\nDisplay information about one or more cache pools, e.g. name, owner, group,\npermissions, etc.\n\n-stats  Display additional cache pool statistics.     \n<name>  If specified, list only the named cache pool. \n";
const HELP_HELP: &str = "[-help <command-name>]\n\nGet detailed help about a command.\n\n<command-name>  The command for which to get detailed help. If no command is   \n                specified, print detailed help for all commands                \n";
const HELP_ALL: &str = "[-addDirective -path <path> -pool <pool-name> [-force] [-replication <replication>] [-ttl <time-to-live>]]\n\nAdd a new cache directive.\n\n<path>          A path to cache. The path can be a directory or a file.        \n<pool-name>     The pool to which the directive will be added. You must have   \n                write permission on the cache pool in order to add new         \n                directives.                                                    \n-force          Skips checking of cache pool resource limits.                  \n<replication>   The cache replication factor to use. Defaults to 1.            \n<time-to-live>  How long the directive is valid. Can be specified in minutes,  \n                hours, and days, e.g. 30m, 4h, 2d. Valid units are [smhd].     \n                \"never\" indicates a directive that never expires. If           \n                unspecified, the directive never expires.                      \n\n[-modifyDirective -id <id> [-path <path>] [-force] [-replication <replication>] [-pool <pool-name>] [-ttl <time-to-live>]]\n\nModify a cache directive.\n\n<id>            The ID of the directive to modify (required)                   \n<path>          A path to cache. The path can be a directory or a file.        \n                (optional)                                                     \n-force          Skips checking of cache pool resource limits.                  \n<replication>   The cache replication factor to use. (optional)                \n<pool-name>     The pool to which the directive will be added. You must have   \n                write permission on the cache pool in order to move a directive\n                into it. (optional)                                            \n<time-to-live>  How long the directive is valid. Can be specified in minutes,  \n                hours, and days, e.g. 30m, 4h, 2d. Valid units are [smhd].     \n                \"never\" indicates a directive that never expires.              \n\n[-listDirectives [-stats] [-path <path>] [-pool <pool>] [-id <id>]]\n\nList cache directives.\n\n-stats  List path-based cache directive statistics.                            \n<path>  List only cache directives with this path. Note that if there is a     \n        cache directive for <path> in a cache pool that we don't have read     \n        access for, it will not be listed.                                     \n<pool>  List only path cache directives in that pool.                          \n<id>    List the cache directive with this id.                                 \n\n[-removeDirective <id>]\n\nRemove a cache directive.\n\n<id>  The id of the cache directive to remove.  You must have write permission \n      on the pool of the directive in order to remove it.  To see a list of    \n      cache directive IDs, use the -listDirectives command.                    \n\n[-removeDirectives -path <path>]\n\nRemove every cache directive with the specified path.\n\n-path <path>  The path of the cache directives to remove.  You must have write \n              permission on the pool of the directive in order to remove it.   \n              To see a list of cache directives, use the -listDirectives       \n              command.                                                         \n\n[-addPool <name> [-owner <owner>] [-group <group>] [-mode <mode>] [-limit <limit>] [-defaultReplication <defaultReplication>] [-maxTtl <maxTtl>]]\n\nAdd a new cache pool.\n\n<name>                Name of the new pool.                                    \n<owner>               Username of the owner of the pool. Defaults to the       \n                      current user.                                            \n<group>               Group of the pool. Defaults to the primary group name of \n                      the current user.                                        \n<mode>                UNIX-style permissions for the pool. Permissions are     \n                      specified in octal, e.g. 0755. By default, this is set to\n                      0755.                                                    \n<limit>               The maximum number of bytes that can be cached by        \n                      directives in this pool, in aggregate. By default, no    \n                      limit is set.                                            \n<defaultReplication>  The default replication number for cache directive in the\n                      pool. If not set, the replication is set to 1            \n<maxTtl>              The maximum allowed time-to-live for directives being    \n                      added to the pool. This can be specified in seconds,     \n                      minutes, hours, and days, e.g. 120s, 30m, 4h, 2d. Valid  \n                      units are [smhd]. By default, no maximum is set. A value \n                      of \"never\" specifies that there is no limit.             \n\n[-modifyPool <name> [-owner <owner>] [-group <group>] [-mode <mode>] [-limit <limit>] [-defaultReplication <defaultReplication>] [-maxTtl <maxTtl>]]\n\nModifies the metadata of an existing cache pool. See usage of -addPool for more\ndetails.\n\n<name>                Name of the pool to modify.                              \n<owner>               Username of the owner of the pool                        \n<group>               Groupname of the group of the pool.                      \n<mode>                Unix-style permissions of the pool in octal.             \n<limit>               Maximum number of bytes that can be cached by this pool. \n<defaultReplication>  Default replication num for directives in this pool      \n<maxTtl>              The maximum allowed time-to-live for directives being    \n                      added to the pool.                                       \n\n[-removePool <name>]\n\nRemove a cache pool. This also uncaches paths associated with the pool.\n\n<name>  Name of the cache pool to remove.\n\n[-listPools [-stats] [<name>]]\n\nDisplay information about one or more cache pools, e.g. name, owner, group,\npermissions, etc.\n\n-stats  Display additional cache pool statistics.     \n<name>  If specified, list only the named cache pool. \n\n";

const COMMANDS: &[&str] = &[
    "-addDirective",
    "-modifyDirective",
    "-listDirectives",
    "-removeDirective",
    "-removeDirectives",
    "-addPool",
    "-modifyPool",
    "-removePool",
    "-listPools",
    "-help",
];

fn usage_text() -> String {
    String::from(
        "Usage: bin/hdfs cacheadmin [COMMAND]\n"
            .to_string()
            .as_str(),
    ) + "          [-addDirective -path <path> -pool <pool-name> [-force] [-replication <replication>] [-ttl <time-to-live>]]\n"
        + "          [-modifyDirective -id <id> [-path <path>] [-force] [-replication <replication>] [-pool <pool-name>] [-ttl <time-to-live>]]\n"
        + "          [-listDirectives [-stats] [-path <path>] [-pool <pool>] [-id <id>]]\n"
        + "          [-removeDirective <id>]\n"
        + "          [-removeDirectives -path <path>]\n"
        + "          [-addPool <name> [-owner <owner>] [-group <group>] [-mode <mode>] [-limit <limit>] [-defaultReplication <defaultReplication>] [-maxTtl <maxTtl>]]\n"
        + "          [-modifyPool <name> [-owner <owner>] [-group <group>] [-mode <mode>] [-limit <limit>] [-defaultReplication <defaultReplication>] [-maxTtl <maxTtl>]]\n"
        + "          [-removePool <name>]\n"
        + "          [-listPools [-stats] [<name>]]\n"
        + "          [-help <command-name>]\n"
        + "\nGeneric options supported are:\n"
        + "-conf <configuration file>        specify an application configuration file\n"
        + "-D <property=value>               define a value for a given property\n"
        + "-fs <file:///|hdfs://namenode:port> specify default filesystem URL to use, overrides 'fs.defaultFS' property from configurations.\n"
        + "-jt <local|resourcemanager:port>  specify a ResourceManager\n"
        + "-files <file1,...>                specify a comma-separated list of files to be copied to the map reduce cluster\n"
        + "-libjars <jar1,...>               specify a comma-separated list of jar files to be included in the classpath\n"
        + "-archives <archive1,...>          specify a comma-separated list of archives to be unarchived on the compute machines\n"
        + "\nThe general command line syntax is:\n"
        + "command [genericOptions] [commandOptions]\n\n"
}

const TOO_FAR: &str = "Expiration time is too far in the future!";

/// Hadoop CacheAdmin.run answers usage, unknown commands and -help before it
/// opens the filesystem. Returns that answer, if the arguments are one of them.
pub fn local_response(args: &[String]) -> Option<(String, String, i32)> {
    let usage = |err: String| Some((String::new(), err, 1));
    if args.is_empty() {
        return usage(usage_text());
    }
    let command = args[0].as_str();
    if !COMMANDS.contains(&command) {
        let mut err = format!("Can't understand command '{command}'\n");
        if !command.starts_with('-') {
            err.push_str("Command names must start with dashes.\n");
        }
        err.push_str(&usage_text());
        return usage(err);
    }
    if command == "-help" {
        if args.len() < 2 {
            return usage(HELP_ALL.to_string());
        }
        if args.len() > 2 {
            return usage("You must give exactly one argument to -help.\n".to_string());
        }
        let name = args[1].as_str();
        let text = match name {
            "addDirective" => HELP_ADDDIRECTIVE,
            "modifyDirective" => HELP_MODIFYDIRECTIVE,
            "listDirectives" => HELP_LISTDIRECTIVES,
            "removeDirective" => HELP_REMOVEDIRECTIVE,
            "removeDirectives" => HELP_REMOVEDIRECTIVES,
            "addPool" => HELP_ADDPOOL,
            "modifyPool" => HELP_MODIFYPOOL,
            "removePool" => HELP_REMOVEPOOL,
            "listPools" => HELP_LISTPOOLS,
            "help" => HELP_HELP,
            _ => {
                return usage(format!(
                    "Unknown command '{name}'.\nValid help command names are:\naddDirective, modifyDirective, listDirectives, removeDirective, removeDirectives, addPool, modifyPool, removePool, listPools\n"
                ));
            }
        };
        return Some((String::new(), text.to_string(), 0));
    }
    None
}

pub fn execute<R: Rpc>(names: &mut Names<'_, R>, args: &[String]) -> (String, String, i32) {
    LOGIN_USER.with(|u| *u.borrow_mut() = names.user.to_string());
    DEFAULT_FS.with(|u| *u.borrow_mut() = format!("hdfs://{}", names.nameservice));
    let done = run(names, args);
    (done.out, done.err, done.code)
}

fn run<R: Rpc>(names: &mut Names<'_, R>, args: &[String]) -> Done {
    if args.is_empty() {
        return Done {
            out: String::new(),
            err: usage_text(),
            code: 1,
        };
    }
    let command = args[0].as_str();
    let mut rest: Vec<String> = args[1..].to_vec();
    if !COMMANDS.contains(&command) {
        let mut err = format!("Can't understand command '{command}'\n");
        if !command.starts_with('-') {
            err.push_str("Command names must start with dashes.\n");
        }
        err.push_str(&usage_text());
        return Done {
            out: String::new(),
            err,
            code: 1,
        };
    }
    match command {
        "-addDirective" => add_directive(names, &mut rest),
        "-modifyDirective" => modify_directive(names, &mut rest),
        "-removeDirective" => remove_directive(names, &mut rest),
        "-removeDirectives" => remove_directives(names, &mut rest),
        "-listDirectives" => list_directives(names, &mut rest),
        "-addPool" => add_pool(names, &mut rest),
        "-modifyPool" => modify_pool(names, &mut rest),
        "-removePool" => remove_pool(names, &mut rest),
        "-listPools" => list_pools(names, &mut rest),
        _ => Done {
            out: String::new(),
            err: usage_text(),
            code: 1,
        },
    }
}

macro_rules! pop {
    ($name:expr, $args:expr) => {
        match pop_option_with_argument($name, $args) {
            Ok(v) => v,
            Err(done) => return done,
        }
    };
}

/// DistributedFileSystem.getPathName: IllegalArgumentException for an invalid DFS name.
fn check_dfs_name(path: &str) -> Result<String, Done> {
    let parsed = JavaPath::parse(path);
    if parsed.scheme.is_some() || parsed.authority.is_some() {
        return check_resolved_uri(path, &default_authority(), false);
    }
    let normalized = normalize(path);
    let raw: Vec<&str> = normalized.split('/').collect();
    let mut ok = normalized.starts_with('/');
    let components: Vec<&str> = raw.iter().copied().filter(|c| !c.is_empty()).collect();
    for (i, element) in raw.iter().enumerate() {
        if element.is_empty() && i != 0 && i != raw.len() - 1 {
            ok = false;
        }
        if element.is_empty() {
            continue;
        }
        if *element == "." || element.contains(':') {
            ok = false;
        }
        if *element == ".."
            && !(components.len() > 4 && components[0] == ".reserved" && components[1] == ".inodes")
        {
            ok = false;
        }
    }
    if ok {
        Ok(normalized)
    } else {
        let from = if !path.starts_with('/') {
            DEFAULT_FS.with(|u| format!("{}{normalized}", u.borrow()))
        } else {
            normalized.clone()
        };
        Err(Done {
            out: String::new(),
            err: format!(
                "IllegalArgumentException: Pathname {normalized} from {from} is not a valid DFS filename.\n"
            ),
            code: 255,
        })
    }
}

fn add_directive<R: Rpc>(names: &mut Names<'_, R>, args: &mut Vec<String>) -> Done {
    let path = pop!("-path", args);
    let Some(path) = path else {
        return Done::usage("You must specify a path with -path.\n");
    };
    if let Err(e) = validate_java_path(&path) {
        return e;
    }
    let pool = pop!("-pool", args);
    let Some(pool) = pool else {
        return Done::usage("You must specify a pool name with -pool.\n");
    };
    let force = pop_option("-force", args);
    let replication = pop!("-replication", args);
    let replication = match replication {
        Some(r) => match parse_short(&r, 10) {
            Some(v) => Some(u32::from(v as u16)),
            None => return number_format(&r, 10, NumKind::Short),
        },
        None => None,
    };
    let ttl = pop!("-ttl", args);
    let expiration = match parse_expiration(ttl.as_deref()) {
        Ok(e) => e,
        Err(e) if e == TOO_FAR => return illegal(e),
        Err(e) => return Done::usage(format!("Error while parsing ttl value: {e}\n")),
    };
    if !args.is_empty() {
        return Done::usage(format!("Can't understand argument: {}\n", args[0]));
    }
    let checked = match select_path_filesystem(names, &path, false) {
        Ok(p) => p,
        Err(d) => return d,
    };
    let info = CacheDirectiveInfo {
        id: None,
        path: Some(checked),
        replication,
        pool: Some(pool),
        expiration,
    };
    match add_cache_directive(names, &info, force) {
        Ok(id) => Done::ok(format!("Added cache directive {id}\n")),
        Err(e) => remote(&e),
    }
}

fn modify_directive<R: Rpc>(names: &mut Names<'_, R>, args: &mut Vec<String>) -> Done {
    let mut modified = false;
    let id = pop!("-id", args);
    let Some(id_string) = id else {
        return Done::usage("You must specify a directive ID with -id.\n");
    };
    let Some(id) = parse_long(&id_string) else {
        return number_format(&id_string, 10, NumKind::Long);
    };
    let path = pop!("-path", args);
    if let Some(p) = path.as_deref() {
        if let Err(e) = validate_java_path(p) {
            return e;
        }
    }
    if path.is_some() {
        modified = true;
    }
    let force = pop_option("-force", args);
    let replication = pop!("-replication", args);
    let replication = match replication {
        Some(r) => {
            modified = true;
            match parse_short(&r, 10) {
                Some(v) => Some(u32::from(v as u16)),
                None => return number_format(&r, 10, NumKind::Short),
            }
        }
        None => None,
    };
    let pool = pop!("-pool", args);
    if pool.is_some() {
        modified = true;
    }
    let ttl = pop!("-ttl", args);
    let expiration = match parse_expiration(ttl.as_deref()) {
        Ok(e) => e,
        Err(e) if e == TOO_FAR => return illegal(e),
        Err(e) => return Done::usage(format!("Error while parsing ttl value: {e}\n")),
    };
    if expiration.is_some() {
        modified = true;
    }
    if !args.is_empty() {
        return Done::usage(format!(
            "Can't understand argument: {}\nUsage is [-modifyDirective -id <id> [-path <path>] [-force] [-replication <replication>] [-pool <pool-name>] [-ttl <time-to-live>]]\n\n",
            args[0]
        ));
    }
    if !modified {
        return Done::usage("No modifications were specified.\n");
    }
    let info = CacheDirectiveInfo {
        id: Some(id),
        path: match path.as_deref().map(check_dfs_name).transpose() {
            Ok(p) => p,
            Err(d) => return d,
        },
        replication,
        pool,
        expiration,
    };
    match modify_cache_directive(names, &info, force) {
        Ok(()) => Done::ok(format!("Modified cache directive {id_string}\n")),
        Err(e) => remote(&e),
    }
}

fn remove_directive<R: Rpc>(names: &mut Names<'_, R>, args: &mut Vec<String>) -> Done {
    let Some(id_string) = pop_first_non_option(args) else {
        return Done::usage("You must specify a directive ID to remove.\n");
    };
    let Some(id) = parse_long(&id_string) else {
        return Done::usage(format!(
            "Invalid directive ID {id_string}: expected a numeric value.\n"
        ));
    };
    if id <= 0 {
        return Done::usage(format!(
            "Invalid directive ID {id}: ids must be greater than 0.\n"
        ));
    }
    if !args.is_empty() {
        return Done::usage(format!(
            "Can't understand argument: {}\nUsage is [-removeDirective <id>]\n\n",
            args[0]
        ));
    }
    match remove_cache_directive(names, id) {
        Ok(()) => Done::ok(format!("Removed cached directive {id}\n")),
        Err(e) => remote(&e),
    }
}

fn remove_directives<R: Rpc>(names: &mut Names<'_, R>, args: &mut Vec<String>) -> Done {
    let path = pop!("-path", args);
    let Some(path) = path else {
        return Done::usage("You must specify a path with -path.\n");
    };
    if !args.is_empty() {
        return Done::usage(format!(
            "Can't understand argument: {}\nUsage is [-removeDirectives -path <path>]\n\n",
            args[0]
        ));
    }
    let mut out = String::new();
    let mut err = String::new();
    let mut code = 0;
    let filter = CacheDirectiveInfo {
        path: Some(
            match validate_java_path(&path)
                .and_then(|()| select_path_filesystem(names, &path, true))
            {
                Ok(p) => p,
                Err(d) => return d,
            },
        ),
        ..Default::default()
    };
    match list_cache_directives(names, &filter) {
        Ok(entries) => {
            for (info, _) in entries {
                let id = info.id.unwrap_or(0);
                match remove_cache_directive(names, id) {
                    Ok(()) => out.push_str(&format!("Removed cache directive {id}\n")),
                    Err(e) => {
                        err.push_str(&format!("{}\n", prettify(&e)));
                        code = 2;
                    }
                }
            }
        }
        Err(e) => {
            err.push_str(&remote_list(&e).err);
            code = 2;
        }
    }
    if code == 0 {
        out.push_str(&format!("Removed every cache directive with path {path}\n"));
    }
    Done { out, err, code }
}

fn list_directives<R: Rpc>(names: &mut Names<'_, R>, args: &mut Vec<String>) -> Done {
    let path = pop!("-path", args);
    if let Some(p) = path.as_deref() {
        if let Err(e) = validate_java_path(p) {
            return e;
        }
    }
    let pool = pop!("-pool", args);
    let stats = pop_option("-stats", args);
    let id = pop!("-id", args);
    let id = match id {
        Some(s) => match parse_long(&s) {
            Some(v) => Some(v),
            None => return number_format(&s, 10, NumKind::Long),
        },
        None => None,
    };
    if !args.is_empty() {
        return Done::usage(format!("Can't understand argument: {}\n", args[0]));
    }
    let filter = CacheDirectiveInfo {
        id,
        path: match path.as_deref().map(check_dfs_name).transpose() {
            Ok(p) => p,
            Err(d) => return d,
        },
        replication: None,
        pool,
        expiration: None,
    };
    let entries = match list_cache_directives(names, &filter) {
        Ok(e) => e,
        Err(e) => return remote_list(&e),
    };
    let mut columns = vec![
        ("ID", true),
        ("POOL", false),
        ("REPL", true),
        ("EXPIRY", false),
        ("PATH", false),
    ];
    if stats {
        columns.extend([
            ("BYTES_NEEDED", true),
            ("BYTES_CACHED", true),
            ("FILES_NEEDED", true),
            ("FILES_CACHED", true),
        ]);
    }
    let mut rows = Vec::new();
    for (info, st) in &entries {
        let mut row = vec![
            info.id
                .map(|v| v.to_string())
                .unwrap_or_else(|| "null".into()),
            info.pool.clone().unwrap_or_default(),
            info.replication
                .map(|v| (v as u16 as i16).to_string())
                .unwrap_or_else(|| "null".into()),
        ];
        let expiry = match info.expiration {
            Some((millis, _relative)) if millis > NEVER / 2 => "never".to_string(),
            Some((millis, true)) => duration_to_string(millis),
            Some((millis, false)) => iso8601(millis),
            None => "null".to_string(),
        };
        row.push(expiry);
        row.push(info.path.clone().unwrap_or_default());
        if stats {
            row.push(st.bytes_needed.to_string());
            row.push(st.bytes_cached.to_string());
            row.push(st.files_needed.to_string());
            row.push(st.files_cached.to_string());
        }
        rows.push(row);
    }
    let n = entries.len();
    let mut out = format!("Found {n} entr{}\n", if n == 1 { "y" } else { "ies" });
    if n > 0 {
        out.push_str(&table(&columns, &rows));
    }
    Done::ok(out)
}

struct PoolOptions {
    owner: Option<String>,
    group: Option<String>,
    mode: Option<i32>,
    limit: Option<i64>,
    replication: Option<u32>,
    max_ttl: Option<i64>,
    max_ttl_text: Option<String>,
}

fn pool_options(args: &mut Vec<String>, modify: bool) -> Result<PoolOptions, Done> {
    let owner = pop_option_with_argument("-owner", args)?;
    let group = pop_option_with_argument("-group", args)?;
    let mode_string = pop_option_with_argument("-mode", args)?;
    let mode = match mode_string {
        Some(m) => {
            let parsed = if modify {
                parse_int_octal(&m)
            } else {
                parse_short(&m, 8).map(|v| i32::from(v) & 0o1777)
            };
            match parsed {
                Some(v) => Some(v),
                None => {
                    return Err(number_format(
                        &m,
                        8,
                        if modify { NumKind::Int } else { NumKind::Short },
                    ))
                }
            }
        }
        None => None,
    };
    let limit_string = pop_option_with_argument("-limit", args)?;
    let limit = parse_limit(limit_string.as_deref())?;
    let replication_string = pop_option_with_argument("-defaultReplication", args)?;
    let replication = match replication_string {
        Some(r) => match parse_short(&r, 10) {
            Some(v) => Some(u32::from(v as u16)),
            None => return Err(number_format(&r, 10, NumKind::Short)),
        },
        None => None,
    };
    let max_ttl_string = pop_option_with_argument("-maxTtl", args)?;
    let max_ttl = match parse_ttl(max_ttl_string.as_deref()) {
        Ok(v) => v,
        Err(e) => {
            return Err(Done::usage(format!(
                "Error while parsing maxTtl value: {e}\n"
            )))
        }
    };
    Ok(PoolOptions {
        owner,
        group,
        mode,
        limit,
        replication,
        max_ttl,
        max_ttl_text: max_ttl_string,
    })
}

fn add_pool<R: Rpc>(names: &mut Names<'_, R>, args: &mut Vec<String>) -> Done {
    let name = pop_first_non_option(args);
    let Some(name) = name else {
        return Done::usage("You must specify a name when creating a cache pool.\n");
    };
    let options = match pool_options(args, false) {
        Ok(o) => o,
        Err(d) => return d,
    };
    if !args.is_empty() {
        return Done::usage(format!(
            "Can't understand arguments: {}\nUsage is [-addPool <name> [-owner <owner>] [-group <group>] [-mode <mode>] [-limit <limit>] [-defaultReplication <defaultReplication>] [-maxTtl <maxTtl>]]\n\n",
            args.join(" ")
        ));
    }
    let info = CachePoolInfo {
        name: Some(name.clone()),
        owner: options.owner,
        group: options.group,
        mode: options.mode,
        limit: options.limit,
        max_relative_expiry: options.max_ttl,
        default_replication: options.replication,
    };
    match add_cache_pool(names, &info) {
        Ok(()) => Done::ok(format!("Successfully added cache pool {name}.\n")),
        Err(e) => remote(&e),
    }
}

fn modify_pool<R: Rpc>(names: &mut Names<'_, R>, args: &mut Vec<String>) -> Done {
    let options = match pool_options(args, true) {
        Ok(o) => o,
        Err(d) => return d,
    };
    let name = pop_first_non_option(args);
    let Some(name) = name else {
        return Done::usage("You must specify a name when creating a cache pool.\n");
    };
    if !args.is_empty() {
        return Done::usage(format!(
            "Can't understand arguments: {}\nUsage is [-modifyPool <name> [-owner <owner>] [-group <group>] [-mode <mode>] [-limit <limit>] [-defaultReplication <defaultReplication>] [-maxTtl <maxTtl>]]\n\n",
            args.join(" ")
        ));
    }
    let changed = options.owner.is_some()
        || options.group.is_some()
        || options.mode.is_some()
        || options.limit.is_some()
        || options.replication.is_some()
        || options.max_ttl.is_some();
    if !changed {
        return Done::usage(
            "You must specify at least one attribute to change in the cache pool.\n",
        );
    }
    let info = CachePoolInfo {
        name: Some(name.clone()),
        owner: options.owner.clone(),
        group: options.group.clone(),
        mode: options.mode,
        limit: options.limit,
        max_relative_expiry: options.max_ttl,
        default_replication: options.replication,
    };
    if let Err(e) = modify_cache_pool(names, &info) {
        return remote(&e);
    }
    let mut out = format!("Successfully modified cache pool {name}");
    let mut prefix = " to have ";
    if let Some(owner) = &options.owner {
        out.push_str(&format!("{prefix}owner name {owner}"));
        prefix = " and ";
    }
    if let Some(group) = &options.group {
        out.push_str(&format!("{prefix}group name {group}"));
        prefix = " and ";
    }
    if let Some(mode) = options.mode {
        out.push_str(&format!("{prefix}mode {}", permission_string(mode)));
        prefix = " and ";
    }
    if let Some(limit) = options.limit {
        out.push_str(&format!("{prefix}limit {limit}"));
        prefix = " and ";
    }
    if let Some(repl) = options.replication {
        // CacheAdmin prints this field with println, then continues on the next line.
        out.push_str(&format!("{prefix}replication {}\n", repl as u16 as i16));
        prefix = " replication ";
    }
    if options.max_ttl.is_some() {
        // CacheAdmin prints the maxTtl argument as typed, not the parsed duration.
        let text = options.max_ttl_text.clone().unwrap_or_default();
        out.push_str(&format!("{prefix}max time-to-live {text}"));
    }
    out.push('\n');
    Done::ok(out)
}

fn remove_pool<R: Rpc>(names: &mut Names<'_, R>, args: &mut Vec<String>) -> Done {
    let name = pop_first_non_option(args);
    let Some(name) = name else {
        return Done::usage("You must specify a name when deleting a cache pool.\n");
    };
    if !args.is_empty() {
        return Done::usage(format!(
            "Can't understand arguments: {}\nUsage is [-removePool <name>]\n\n",
            args.join(" ")
        ));
    }
    if let Err(e) = remove_cache_pool(names, &name) {
        return remote(&e);
    }
    Done::ok(format!("Successfully removed cache pool {name}.\n"))
}

fn list_pools<R: Rpc>(names: &mut Names<'_, R>, args: &mut Vec<String>) -> Done {
    let name = pop_first_non_option(args);
    let stats = pop_option("-stats", args);
    if !args.is_empty() {
        return Done::usage(format!(
            "Can't understand arguments: {}\nUsage is [-listPools [-stats] [<name>]]\n\n",
            args.join(" ")
        ));
    }
    let entries = match list_cache_pools(names) {
        Ok(e) => e,
        Err(e) => return remote_list(&e),
    };
    let mut columns = vec![
        ("NAME", false),
        ("OWNER", false),
        ("GROUP", false),
        ("MODE", false),
        ("LIMIT", true),
        ("MAXTTL", true),
        ("DEFAULT_REPLICATION", true),
    ];
    if stats {
        columns.extend([
            ("BYTES_NEEDED", true),
            ("BYTES_CACHED", true),
            ("BYTES_OVERLIMIT", true),
            ("FILES_NEEDED", true),
            ("FILES_CACHED", true),
        ]);
    }
    let mut rows = Vec::new();
    for (info, st) in &entries {
        if let Some(wanted) = &name {
            if info.name.as_deref() != Some(wanted.as_str()) {
                continue;
            }
        }
        let limit = match info.limit {
            Some(l) if l == i64::MAX => "unlimited".to_string(),
            Some(l) => l.to_string(),
            None => "null".to_string(),
        };
        let max_ttl = match info.max_relative_expiry {
            Some(m) if m == NEVER => "never".to_string(),
            Some(m) => duration_to_string(m),
            None => String::new(),
        };
        let mut row = vec![
            info.name.clone().unwrap_or_default(),
            info.owner.clone().unwrap_or_default(),
            info.group.clone().unwrap_or_default(),
            info.mode.map(permission_string).unwrap_or_default(),
            limit,
            max_ttl,
            info.default_replication
                .map(|r| (r as u16 as i16).to_string())
                .unwrap_or_else(|| "null".into()),
        ];
        if stats {
            row.push(st.bytes_needed.to_string());
            row.push(st.bytes_cached.to_string());
            row.push(st.bytes_overlimit.to_string());
            row.push(st.files_needed.to_string());
            row.push(st.files_cached.to_string());
        }
        rows.push(row);
        if name.is_some() {
            break;
        }
    }
    let n = rows.len();
    let mut out = format!("Found {n} result{}.\n", if n == 1 { "" } else { "s" });
    if n > 0 {
        out.push_str(&table(&columns, &rows));
    }
    Done::ok(out)
}
