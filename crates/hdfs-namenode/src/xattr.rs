//! Hadoop 3.5.0 Extended Attributes (xattrs): namespaces, limits, RPC helpers,
//! and `OP_SET_XATTR` / `OP_REMOVE_XATTR` edit-log serialization.

use hdfs_proto::vendor::hadoop::hdfs::{
    x_attr_proto::XAttrNamespaceProto, XAttrProto, XAttrSetFlagProto,
};
use hdfs_proto::HdfsError;

use crate::namespace::XAttrRecord;

pub const NS_USER: u8 = 0;
pub const NS_TRUSTED: u8 = 1;
pub const NS_SECURITY: u8 = 2;
pub const NS_SYSTEM: u8 = 3;
pub const NS_RAW: u8 = 4;

/// `DFSConfigKeys.DFS_NAMENODE_MAX_XATTRS_PER_INODE_DEFAULT`
pub const DEFAULT_MAX_XATTRS_PER_INODE: usize = 32;
/// `DFSConfigKeys.DFS_NAMENODE_MAX_XATTR_SIZE_DEFAULT`
pub const DEFAULT_MAX_XATTR_SIZE: usize = 16_384;
/// `DFSConfigKeys.DFS_NAMENODE_MAX_XATTR_SIZE_HARD_LIMIT`
pub const HARD_MAX_XATTR_SIZE: usize = 32_768;

pub const FLAG_CREATE: u32 = XAttrSetFlagProto::XattrCreate as u32;
pub const FLAG_REPLACE: u32 = XAttrSetFlagProto::XattrReplace as u32;

pub fn xattr_error(message: impl Into<String>) -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.HadoopIllegalArgumentException".into(),
        message: message.into(),
    }
}

pub fn io_error(message: impl Into<String>) -> HdfsError {
    HdfsError::Remote {
        class: "java.io.IOException".into(),
        message: message.into(),
    }
}

pub(crate) fn proto_to_record(proto: &XAttrProto) -> Result<XAttrRecord, HdfsError> {
    let ns = u8::try_from(proto.namespace)
        .ok()
        .filter(|v| *v <= NS_RAW)
        .ok_or_else(|| xattr_error(format!("Invalid XAttr namespace: {}", proto.namespace)))?;
    if proto.name.is_empty() {
        return Err(xattr_error("XAttr name cannot be empty."));
    }
    Ok(XAttrRecord {
        namespace: ns,
        name: proto.name.clone(),
        value: proto.value.clone().unwrap_or_default(),
    })
}

#[must_use]
pub(crate) fn record_to_proto(rec: &XAttrRecord, include_value: bool) -> XAttrProto {
    XAttrProto {
        namespace: i32::from(rec.namespace),
        name: rec.name.clone(),
        value: if include_value {
            Some(rec.value.clone())
        } else {
            None
        },
    }
}

/// Apply `setXAttr` validation and mutation on `existing`, matching Hadoop 3.5.0 `FSDirXAttrOp`.
pub(crate) fn apply_set_xattr(
    existing: &mut Vec<XAttrRecord>,
    xattr: &XAttrRecord,
    flag: u32,
    max_per_inode: usize,
    max_size: usize,
    allow_system: bool,
) -> Result<(), HdfsError> {
    if !allow_system && xattr.namespace == NS_SYSTEM {
        return Err(io_error(
            "The system namespace is reserved for internal use.",
        ));
    }
    let effective_max_size = max_size.min(HARD_MAX_XATTR_SIZE);
    let total_size = xattr.name.len() + xattr.value.len();
    if effective_max_size > 0 && total_size > effective_max_size {
        return Err(io_error(format!(
            "The XAttr is too big. The maximum combined size of the name and value is {effective_max_size}, got {total_size}."
        )));
    }

    let pos = existing
        .iter()
        .position(|e| e.namespace == xattr.namespace && e.name == xattr.name);

    let effective_flag = if flag == 0 {
        FLAG_CREATE | FLAG_REPLACE
    } else {
        flag
    };
    let allow_create = (effective_flag & FLAG_CREATE) != 0;
    let allow_replace = (effective_flag & FLAG_REPLACE) != 0;

    match pos {
        Some(idx) => {
            if !allow_replace {
                return Err(io_error(format!(
                    "XAttr {} already exists.",
                    format_xattr_name(xattr.namespace, &xattr.name)
                )));
            }
            existing[idx].value = xattr.value.clone();
        }
        None => {
            if !allow_create {
                return Err(io_error(format!(
                    "XAttr {} does not exist.",
                    format_xattr_name(xattr.namespace, &xattr.name)
                )));
            }
            if max_per_inode > 0 && existing.len() >= max_per_inode {
                return Err(io_error(format!(
                    "Cannot add additional XAttr to inode, would exceed limit of {max_per_inode}."
                )));
            }
            existing.push(xattr.clone());
        }
    }
    Ok(())
}

/// Apply `removeXAttr` on `existing`.
pub(crate) fn apply_remove_xattr(
    existing: &mut Vec<XAttrRecord>,
    namespace: u8,
    name: &str,
    allow_system: bool,
) -> Result<(), HdfsError> {
    if !allow_system && namespace == NS_SYSTEM {
        return Err(io_error(
            "The system namespace is reserved for internal use.",
        ));
    }
    let Some(idx) = existing
        .iter()
        .position(|e| e.namespace == namespace && e.name == name)
    else {
        return Err(io_error(format!(
            "No matching attributes found for remove operation: {}",
            format_xattr_name(namespace, name)
        )));
    };
    existing.remove(idx);
    Ok(())
}

#[must_use]
pub(crate) fn format_xattr_name(namespace: u8, name: &str) -> String {
    let prefix = match namespace {
        NS_USER => "user",
        NS_TRUSTED => "trusted",
        NS_SECURITY => "security",
        NS_SYSTEM => "system",
        NS_RAW => "raw",
        _ => "unknown",
    };
    format!("{prefix}.{name}")
}

/// Encode `EditLogProtos.XAttrEditLogProto` (delimited) + empty RPC ids for `OP_SET_XATTR` / `OP_REMOVE_XATTR`.
/// Field 1: optional string src; Field 2: repeated XAttrProto xAttrs.
#[must_use]
pub(crate) fn encode_xattr_edit(path: &str, xattrs: &[XAttrRecord]) -> Vec<u8> {
    use prost::encoding::{encode_key, encode_varint, WireType};
    use prost::Message;

    let mut msg = Vec::new();
    encode_key(1, WireType::LengthDelimited, &mut msg);
    encode_varint(path.len() as u64, &mut msg);
    msg.extend_from_slice(path.as_bytes());
    for rec in xattrs {
        let proto = record_to_proto(rec, true);
        let len = proto.encoded_len();
        encode_key(2, WireType::LengthDelimited, &mut msg);
        encode_varint(len as u64, &mut msg);
        let _ = proto.encode(&mut msg);
    }
    let mut out = Vec::with_capacity(msg.len() + 12);
    encode_varint(msg.len() as u64, &mut out);
    out.extend_from_slice(&msg);
    // Hadoop 3.5.0 writeRpcIds(DUMMY_CLIENT_ID, INVALID_CALL_ID)
    out.extend_from_slice(&0u16.to_be_bytes());
    out.extend_from_slice(&(-2i32).to_be_bytes());
    out
}

/// Decode `EditLogProtos.XAttrEditLogProto` (delimited) from `OP_SET_XATTR` / `OP_REMOVE_XATTR`
/// (with trailing RPC ids) or from `OP_ADD` / `OP_MKDIR` (without trailing RPC ids).
/// Encode delimited `EditLogProtos.XAttrEditLogProto` (without trailing RPC ids)
/// for `OP_ADD` / `OP_MKDIR`.
#[must_use]
pub(crate) fn encode_xattr_edit_proto(xattrs: &[XAttrRecord]) -> Vec<u8> {
    use prost::encoding::{encode_key, encode_varint, WireType};
    use prost::Message;

    if xattrs.is_empty() {
        return vec![0];
    }
    let mut msg = Vec::new();
    for rec in xattrs {
        let proto = record_to_proto(rec, true);
        let len = proto.encoded_len();
        encode_key(2, WireType::LengthDelimited, &mut msg);
        encode_varint(len as u64, &mut msg);
        let _ = proto.encode(&mut msg);
    }
    let mut out = Vec::with_capacity(msg.len() + 4);
    encode_varint(msg.len() as u64, &mut out);
    out.extend_from_slice(&msg);
    out
}

pub(crate) fn decode_xattr_edit_proto(
    data: &[u8],
) -> Result<(String, Vec<XAttrRecord>, usize), HdfsError> {
    use prost::encoding::{decode_key, decode_varint, WireType};
    use prost::Message;

    let start_len = data.len();
    let mut slice = data;
    let msg_len = decode_varint(&mut slice)
        .map_err(|err| HdfsError::Protocol(format!("XAttrEditLogProto length: {err}")))?
        as usize;
    if slice.len() < msg_len {
        return Err(HdfsError::Protocol(
            "XAttrEditLogProto body truncated".into(),
        ));
    }
    let consumed = (start_len - slice.len()) + msg_len;
    let mut msg = &slice[..msg_len];

    let mut src = String::new();
    let mut xattrs = Vec::new();
    while !msg.is_empty() {
        let (tag, wire_type) = decode_key(&mut msg)
            .map_err(|err| HdfsError::Protocol(format!("XAttrEditLogProto tag: {err}")))?;
        match (tag, wire_type) {
            (1, WireType::LengthDelimited) => {
                let len = decode_varint(&mut msg)
                    .map_err(|err| HdfsError::Protocol(format!("XAttrEditLogProto src: {err}")))?
                    as usize;
                if msg.len() < len {
                    return Err(HdfsError::Protocol(
                        "XAttrEditLogProto src truncated".into(),
                    ));
                }
                src = std::str::from_utf8(&msg[..len])
                    .map_err(|_| HdfsError::Protocol("XAttrEditLogProto src is not UTF-8".into()))?
                    .to_string();
                msg = &msg[len..];
            }
            (2, WireType::LengthDelimited) => {
                let len = decode_varint(&mut msg)
                    .map_err(|err| HdfsError::Protocol(format!("XAttrEditLogProto entry: {err}")))?
                    as usize;
                if msg.len() < len {
                    return Err(HdfsError::Protocol(
                        "XAttrEditLogProto entry truncated".into(),
                    ));
                }
                let proto = XAttrProto::decode(&msg[..len]).map_err(|err| {
                    HdfsError::Protocol(format!("XAttrEditLogProto entry decode: {err}"))
                })?;
                xattrs.push(proto_to_record(&proto)?);
                msg = &msg[len..];
            }
            (_, wt) => {
                prost::encoding::skip_field(
                    wt,
                    tag,
                    &mut msg,
                    prost::encoding::DecodeContext::default(),
                )
                .map_err(|err| HdfsError::Protocol(format!("XAttrEditLogProto skip: {err}")))?;
            }
        }
    }
    Ok((src, xattrs, consumed))
}

#[allow(dead_code)]
fn _enum_check() {
    let _ = XAttrNamespaceProto::Raw;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xattr_limits_and_flags() {
        let mut attrs = Vec::new();
        let rec = XAttrRecord {
            namespace: NS_USER,
            name: "color".into(),
            value: b"blue".to_vec(),
        };
        // REPLACE on missing fails
        assert!(apply_set_xattr(&mut attrs, &rec, FLAG_REPLACE, 32, 16384, false).is_err());
        // CREATE succeeds
        apply_set_xattr(&mut attrs, &rec, FLAG_CREATE, 32, 16384, false).unwrap();
        // CREATE on existing fails
        assert!(apply_set_xattr(&mut attrs, &rec, FLAG_CREATE, 32, 16384, false).is_err());
        // REPLACE updates value
        let rec2 = XAttrRecord {
            namespace: NS_USER,
            name: "color".into(),
            value: b"green".to_vec(),
        };
        apply_set_xattr(&mut attrs, &rec2, FLAG_REPLACE, 32, 16384, false).unwrap();
        assert_eq!(attrs[0].value, b"green");
        // Size limit enforced
        let big = XAttrRecord {
            namespace: NS_USER,
            name: "big".into(),
            value: vec![0u8; 20_000],
        };
        assert!(apply_set_xattr(&mut attrs, &big, FLAG_CREATE, 32, 16384, false).is_err());
        // System namespace rejected for client ops
        let sys = XAttrRecord {
            namespace: NS_SYSTEM,
            name: "internal".into(),
            value: vec![1],
        };
        assert!(apply_set_xattr(&mut attrs, &sys, FLAG_CREATE, 32, 16384, false).is_err());
    }

    #[test]
    fn namenode_xattr_edit_and_fsimage_round_trip() {
        use crate::process::NameNodeProcess;

        let mut proc = NameNodeProcess::new();
        proc.become_active(1).unwrap();

        let mut all_edits = Vec::new();
        all_edits.extend(proc.mkdirs("/xdir", 0o755).unwrap());

        for (ns, name, val, path) in [
            (XAttrNamespaceProto::User, "tag", b"v1".as_slice(), "/xdir"),
            (
                XAttrNamespaceProto::Trusted,
                "owner",
                b"ops".as_slice(),
                "/xdir",
            ),
            (
                XAttrNamespaceProto::Security,
                "label",
                b"s0".as_slice(),
                "/xdir",
            ),
            (
                XAttrNamespaceProto::Raw,
                "crypto",
                b"\x01\x02".as_slice(),
                "/.reserved/raw/xdir",
            ),
        ] {
            let x = XAttrProto {
                namespace: ns as i32,
                name: name.into(),
                value: Some(val.to_vec()),
            };
            all_edits.extend(proc.set_xattr(path, &x, FLAG_CREATE).unwrap());
        }

        // Non-raw path hides raw.* xattrs (Hadoop 3.5.0 parity); /.reserved/raw exposes all 4.
        let listed = proc.list_xattrs("/xdir").unwrap();
        assert_eq!(listed.len(), 3);
        let listed_raw = proc.list_xattrs("/.reserved/raw/xdir").unwrap();
        assert_eq!(listed_raw.len(), 4);
        assert!(listed_raw.iter().all(|x| x.value.is_none()));

        let all = proc.get_xattrs("/xdir", &[]).unwrap();
        assert_eq!(all.len(), 3);
        let all_raw = proc.get_xattrs("/.reserved/raw/xdir", &[]).unwrap();
        assert_eq!(all_raw.len(), 4);

        let one = proc
            .get_xattrs(
                "/.reserved/raw/xdir",
                &[XAttrProto {
                    namespace: XAttrNamespaceProto::Raw as i32,
                    name: "crypto".into(),
                    value: None,
                }],
            )
            .unwrap();
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].value.as_deref(), Some(b"\x01\x02".as_slice()));

        // Replay edits into fresh Namespace and verify fsimage round-trip (including RAW ns_ext bit!)
        let mut replayed = crate::namespace::Namespace::new();
        for edit in &all_edits {
            crate::edits::apply(&mut replayed, edit.code, &edit.body).unwrap();
        }
        let img = std::env::temp_dir().join(format!(
            "hdfs-rs-xattr-test-{}-fsimage_0000000000000000010",
            std::process::id()
        ));
        {
            let mut f = std::fs::File::create(&img).unwrap();
            crate::fsimage::write_image(&replayed, &mut f).unwrap();
        }
        let loaded = crate::fsimage::read_image(&img).unwrap();
        let _ = std::fs::remove_file(&img);
        let node = loaded
            .node(loaded.lookup("/xdir").unwrap().unwrap())
            .unwrap();
        assert_eq!(node.xattrs.len(), 4);
        assert!(node
            .xattrs
            .iter()
            .any(|x| x.namespace == NS_RAW && x.name == "crypto" && x.value == b"\x01\x02"));

        // removeXAttr + replay
        let rem = proc
            .remove_xattr(
                "/xdir",
                &XAttrProto {
                    namespace: XAttrNamespaceProto::User as i32,
                    name: "tag".into(),
                    value: None,
                },
            )
            .unwrap();
        for edit in &rem {
            crate::edits::apply(&mut replayed, edit.code, &edit.body).unwrap();
        }
        assert_eq!(proc.list_xattrs("/xdir").unwrap().len(), 2);
        assert_eq!(proc.list_xattrs("/.reserved/raw/xdir").unwrap().len(), 3);
        let replayed_node = replayed
            .node(replayed.lookup("/xdir").unwrap().unwrap())
            .unwrap();
        assert_eq!(replayed_node.xattrs.len(), 3);
    }
}
