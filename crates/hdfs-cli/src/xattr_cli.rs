//! `hdfs dfs -getfattr` and `hdfs dfs -setfattr` parsing, formatting, and execution.

use hdfs_client::{file_stat, get_xattrs, list_status, remove_xattr, set_xattr, Names, Rpc};
use hdfs_proto::vendor::hadoop::hdfs::{
    x_attr_proto::XAttrNamespaceProto, XAttrProto, XAttrSetFlagProto,
};
use hdfs_proto::{HdfsError, INodeKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum XAttrEncoding {
    Text,
    Hex,
    Base64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetFattrAction {
    Set { name: String, value: Option<String> },
    Remove { name: String },
}

pub fn parse_xattr_name(raw: &str) -> Result<XAttrProto, String> {
    let (prefix, name) = raw
        .split_once('.')
        .ok_or_else(|| format!("XAttr name must be prefixed with namespace (user., trusted., security., system., raw.): {raw}"))?;
    if name.is_empty() {
        return Err(format!(
            "XAttr name after namespace prefix cannot be empty: {raw}"
        ));
    }
    let ns = match prefix.to_ascii_lowercase().as_str() {
        "user" => XAttrNamespaceProto::User as i32,
        "trusted" => XAttrNamespaceProto::Trusted as i32,
        "security" => XAttrNamespaceProto::Security as i32,
        "system" => XAttrNamespaceProto::System as i32,
        "raw" => XAttrNamespaceProto::Raw as i32,
        other => return Err(format!("unknown XAttr namespace {other:?} in {raw}")),
    };
    Ok(XAttrProto {
        namespace: ns,
        name: name.to_string(),
        value: None,
    })
}

pub fn parse_xattr_value(raw: &str) -> Result<Vec<u8>, String> {
    if let Some(hex) = raw.strip_prefix("0x").or_else(|| raw.strip_prefix("0X")) {
        if !hex.len().is_multiple_of(2) {
            return Err(format!("odd-length hex xattr value: {raw}"));
        }
        let mut out = Vec::with_capacity(hex.len() / 2);
        #[allow(clippy::chunks_exact_to_as_chunks)]
        for chunk in hex.as_bytes().chunks_exact(2) {
            let s = std::str::from_utf8(chunk).map_err(|_| format!("invalid hex: {raw}"))?;
            let b = u8::from_str_radix(s, 16).map_err(|_| format!("invalid hex byte {s}"))?;
            out.push(b);
        }
        return Ok(out);
    }
    if let Some(b64) = raw.strip_prefix("0s").or_else(|| raw.strip_prefix("0S")) {
        return decode_base64(b64);
    }
    let trimmed = raw
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(raw);
    Ok(trimmed.as_bytes().to_vec())
}

fn format_xattr_name(x: &XAttrProto) -> String {
    let prefix = match x.namespace {
        0 => "user",
        1 => "trusted",
        2 => "security",
        3 => "system",
        4 => "raw",
        _ => "unknown",
    };
    format!("{prefix}.{}", x.name)
}

pub fn format_xattr_value(val: &[u8], encoding: XAttrEncoding) -> String {
    match encoding {
        XAttrEncoding::Text => format!("\"{}\"", String::from_utf8_lossy(val)),
        XAttrEncoding::Hex => {
            let mut s = String::from("0x");
            for b in val {
                s.push_str(&format!("{b:02x}"));
            }
            s
        }
        XAttrEncoding::Base64 => format!("0s{}", encode_base64(val)),
    }
}

pub fn getfattr_path<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    name: Option<&str>,
    encoding: XAttrEncoding,
    recursive: bool,
    out: &mut String,
) -> Result<(), HdfsError> {
    let filter = match name {
        Some(n) => vec![parse_xattr_name(n).map_err(HdfsError::InvalidArgument)?],
        None => Vec::new(),
    };
    let attrs = get_xattrs(names, path, filter)?;
    if !attrs.is_empty() {
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&format!("# file: {path}\n"));
        for a in &attrs {
            let k = format_xattr_name(a);
            match &a.value {
                Some(v) if !v.is_empty() => {
                    out.push_str(&format!("{k}={}\n", format_xattr_value(v, encoding)));
                }
                _ => {
                    out.push_str(&format!("{k}\n"));
                }
            }
        }
    }
    if recursive {
        let entry = file_stat(names, path)?;
        if entry.kind == INodeKind::Directory {
            for child in list_status(names, path)?.entries {
                getfattr_path(names, &child.path, name, encoding, true, out)?;
            }
        }
    }
    Ok(())
}

pub fn setfattr_path<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    action: &SetFattrAction,
) -> Result<(), HdfsError> {
    match action {
        SetFattrAction::Set { name, value } => {
            let mut proto = parse_xattr_name(name).map_err(HdfsError::InvalidArgument)?;
            proto.value = match value {
                Some(v) => Some(parse_xattr_value(v).map_err(HdfsError::InvalidArgument)?),
                None => Some(Vec::new()),
            };
            let flag =
                (XAttrSetFlagProto::XattrCreate as u32) | (XAttrSetFlagProto::XattrReplace as u32);
            set_xattr(names, path, proto, flag)
        }
        SetFattrAction::Remove { name } => {
            let proto = parse_xattr_name(name).map_err(HdfsError::InvalidArgument)?;
            remove_xattr(names, path, proto)
        }
    }
}

fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 {
            u32::from(chunk[1])
        } else {
            0
        };
        let b2 = if chunk.len() > 2 {
            u32::from(chunk[2])
        } else {
            0
        };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

fn decode_base64(input: &str) -> Result<Vec<u8>, String> {
    let mut buf = Vec::with_capacity(input.len() * 3 / 4);
    let mut acc = 0u32;
    let mut bits = 0u32;
    for ch in input.bytes() {
        if ch == b'=' || ch.is_ascii_whitespace() {
            continue;
        }
        let val = match ch {
            b'A'..=b'Z' => u32::from(ch - b'A'),
            b'a'..=b'z' => u32::from(ch - b'a' + 26),
            b'0'..=b'9' => u32::from(ch - b'0' + 52),
            b'+' => 62,
            b'/' => 63,
            _ => return Err(format!("invalid base64 char: {}", ch as char)),
        };
        acc = (acc << 6) | val;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            buf.push(((acc >> bits) & 0xff) as u8);
        }
    }
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_and_format_xattr_encodings() {
        let p = parse_xattr_name("raw.crypto.key").unwrap();
        assert_eq!(p.namespace, XAttrNamespaceProto::Raw as i32);
        assert_eq!(p.name, "crypto.key");

        assert_eq!(
            parse_xattr_value("0xdeadbeef").unwrap(),
            vec![0xde, 0xad, 0xbe, 0xef]
        );
        assert_eq!(parse_xattr_value("0saGVsbG8=").unwrap(), b"hello");
        assert_eq!(parse_xattr_value("\"abc\"").unwrap(), b"abc");

        assert_eq!(
            format_xattr_value(b"hello", XAttrEncoding::Text),
            "\"hello\""
        );
        assert_eq!(
            format_xattr_value(&[0xde, 0xad], XAttrEncoding::Hex),
            "0xdead"
        );
        assert_eq!(
            format_xattr_value(b"hello", XAttrEncoding::Base64),
            "0saGVsbG8="
        );
    }
}
