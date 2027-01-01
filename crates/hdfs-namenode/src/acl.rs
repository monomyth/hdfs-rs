//! Hadoop 3.5.0 POSIX ACL semantics: transformation, storage, inheritance,
//! permission checks, and edit-log/proto conversion.

use std::collections::BTreeMap;

use hdfs_proto::vendor::hadoop::hdfs::{
    acl_entry_proto::{AclEntryScopeProto, AclEntryTypeProto, FsActionProto},
    AclEntryProto, AclStatusProto, FsPermissionProto,
};
use hdfs_proto::HdfsError;

use crate::namespace::{AclRecord, Node};

pub const SCOPE_ACCESS: u8 = 0;
pub const SCOPE_DEFAULT: u8 = 1;

pub const TYPE_USER: u8 = 0;
pub const TYPE_GROUP: u8 = 1;
pub const TYPE_MASK: u8 = 2;
pub const TYPE_OTHER: u8 = 3;

/// `AclTransformation.MAX_ENTRIES` per scope (32 access + 32 default).
pub const MAX_ENTRIES: usize = 32;

pub fn acl_exception(message: impl Into<String>) -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.hdfs.protocol.AclException".into(),
        message: message.into(),
    }
}

pub fn access_control_exception(message: impl Into<String>) -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.security.AccessControlException".into(),
        message: message.into(),
    }
}

#[must_use]
pub(crate) fn has_extended_access_acl(feature: &[AclRecord]) -> bool {
    feature.iter().any(|e| e.scope == SCOPE_ACCESS)
}

#[must_use]
pub(crate) fn record_to_proto(rec: &AclRecord) -> AclEntryProto {
    AclEntryProto {
        r#type: i32::from(rec.kind),
        scope: i32::from(rec.scope),
        permissions: i32::from(rec.perm & 7),
        name: (!rec.name.is_empty()).then(|| rec.name.clone()),
    }
}

pub(crate) fn proto_to_record(proto: &AclEntryProto) -> Result<AclRecord, HdfsError> {
    let kind = u8::try_from(proto.r#type)
        .ok()
        .filter(|v| *v <= TYPE_OTHER)
        .ok_or_else(|| acl_exception(format!("Invalid ACL entry type: {}", proto.r#type)))?;
    let scope = u8::try_from(proto.scope)
        .ok()
        .filter(|v| *v <= SCOPE_DEFAULT)
        .ok_or_else(|| acl_exception(format!("Invalid ACL entry scope: {}", proto.scope)))?;
    let perm = u8::try_from(proto.permissions)
        .ok()
        .filter(|v| *v <= 7)
        .ok_or_else(|| {
            acl_exception(format!(
                "Invalid ACL entry permission: {}",
                proto.permissions
            ))
        })?;
    let name = proto.name.clone().unwrap_or_default();
    if !name.is_empty() && matches!(kind, TYPE_MASK | TYPE_OTHER) {
        return Err(acl_exception(
            "Invalid ACL: mask and other entries cannot have a name.",
        ));
    }
    Ok(AclRecord {
        scope,
        kind,
        perm,
        name,
    })
}

/// Build `AclStatusProto` matching Hadoop 3.5.0 `FSNamesystem.getAclStatus`.
#[must_use]
pub(crate) fn acl_status_proto(node: &Node) -> AclStatusProto {
    AclStatusProto {
        owner: node.user.clone(),
        group: node.group.clone(),
        sticky: (node.mode & 0o1000) != 0,
        entries: node.acls.iter().map(record_to_proto).collect(),
        permission: Some(FsPermissionProto {
            perm: u32::from(node.mode),
        }),
    }
}

type Key = (u8, String); // (kind, name)

fn to_map(entries: &[AclRecord]) -> Result<BTreeMap<Key, u8>, HdfsError> {
    let mut map = BTreeMap::new();
    for e in entries {
        if !e.name.is_empty() && matches!(e.kind, TYPE_MASK | TYPE_OTHER) {
            return Err(acl_exception(
                "Invalid ACL: mask and other entries cannot have a name.",
            ));
        }
        let key = (e.kind, e.name.clone());
        if map.insert(key, e.perm & 7).is_some() {
            return Err(acl_exception(
                "Invalid ACL: multiple entries with same scope, type and name.",
            ));
        }
    }
    Ok(map)
}

fn split_scopes(entries: &[AclRecord]) -> (Vec<AclRecord>, Vec<AclRecord>) {
    let mut access = Vec::new();
    let mut default = Vec::new();
    for e in entries {
        if e.scope == SCOPE_DEFAULT {
            default.push(e.clone());
        } else {
            access.push(e.clone());
        }
    }
    (access, default)
}

/// Reconstruct the full canonical access and default ACL lists from `mode` + `AclFeature`.
pub(crate) fn reconstruct_full_acl(
    mode: u16,
    feature: &[AclRecord],
) -> (Vec<AclRecord>, Vec<AclRecord>) {
    let owner_perm = ((mode >> 6) & 7) as u8;
    let group_or_mask_perm = ((mode >> 3) & 7) as u8;
    let other_perm = (mode & 7) as u8;

    let (feat_access, feat_default) = split_scopes(feature);
    let mut access = Vec::with_capacity(feat_access.len() + 3);
    access.push(AclRecord {
        scope: SCOPE_ACCESS,
        kind: TYPE_USER,
        perm: owner_perm,
        name: String::new(),
    });
    if feat_access.is_empty() {
        access.push(AclRecord {
            scope: SCOPE_ACCESS,
            kind: TYPE_GROUP,
            perm: group_or_mask_perm,
            name: String::new(),
        });
    } else {
        access.extend(feat_access);
        access.push(AclRecord {
            scope: SCOPE_ACCESS,
            kind: TYPE_MASK,
            perm: group_or_mask_perm,
            name: String::new(),
        });
    }
    access.push(AclRecord {
        scope: SCOPE_ACCESS,
        kind: TYPE_OTHER,
        perm: other_perm,
        name: String::new(),
    });
    (access, feat_default)
}

fn has_named_entries(map: &BTreeMap<Key, u8>) -> bool {
    map.keys()
        .any(|(kind, name)| !name.is_empty() && (*kind == TYPE_USER || *kind == TYPE_GROUP))
}

fn calculate_mask(map: &BTreeMap<Key, u8>) -> u8 {
    let mut mask = 0u8;
    for ((kind, name), perm) in map {
        if (*kind == TYPE_USER && !name.is_empty()) || *kind == TYPE_GROUP {
            mask |= *perm & 7;
        }
    }
    mask
}

fn map_to_sorted_vec(scope: u8, map: &BTreeMap<Key, u8>) -> Vec<AclRecord> {
    map.iter()
        .map(|((kind, name), perm)| AclRecord {
            scope,
            kind: *kind,
            perm: *perm & 7,
            name: name.clone(),
        })
        .collect()
}

/// Finalize access + default maps into `(new_mode, feature_acls, full_canonical_acls)`.
fn finalize(
    existing_mode: u16,
    mut access_map: BTreeMap<Key, u8>,
    mut default_map: BTreeMap<Key, u8>,
    is_dir: bool,
    explicit_access_mask: bool,
    explicit_default_mask: bool,
) -> Result<(u16, Vec<AclRecord>, Vec<AclRecord>), HdfsError> {
    if !default_map.is_empty() && !is_dir {
        return Err(acl_exception(
            "Invalid ACL: only directories may have a default ACL.",
        ));
    }

    // Access scope must have user::, group::, other::
    let user_perm = *access_map.get(&(TYPE_USER, String::new())).ok_or_else(|| {
        acl_exception("Invalid ACL: the user, group and other entries are required.")
    })?;
    let group_perm = *access_map
        .get(&(TYPE_GROUP, String::new()))
        .ok_or_else(|| {
            acl_exception("Invalid ACL: the user, group and other entries are required.")
        })?;
    let other_perm = *access_map
        .get(&(TYPE_OTHER, String::new()))
        .ok_or_else(|| {
            acl_exception("Invalid ACL: the user, group and other entries are required.")
        })?;

    let access_extended =
        has_named_entries(&access_map) || access_map.contains_key(&(TYPE_MASK, String::new()));
    if access_extended {
        if !explicit_access_mask && !access_map.contains_key(&(TYPE_MASK, String::new())) {
            let mask = calculate_mask(&access_map);
            access_map.insert((TYPE_MASK, String::new()), mask);
        } else if !explicit_access_mask && has_named_entries(&access_map) {
            // Recompute mask when mask was not explicitly provided in this operation.
            let mask = calculate_mask(&access_map);
            access_map.insert((TYPE_MASK, String::new()), mask);
        }
    }

    if access_map.len() > MAX_ENTRIES {
        return Err(acl_exception(format!(
            "Invalid ACL: ACL has {} access entries, which exceeds maximum of {MAX_ENTRIES}.",
            access_map.len()
        )));
    }

    // Default scope: if non-empty, copy missing base entries from access scope.
    if !default_map.is_empty() {
        default_map
            .entry((TYPE_USER, String::new()))
            .or_insert(user_perm);
        default_map
            .entry((TYPE_GROUP, String::new()))
            .or_insert(group_perm);
        default_map
            .entry((TYPE_OTHER, String::new()))
            .or_insert(other_perm);

        let default_extended = has_named_entries(&default_map)
            || default_map.contains_key(&(TYPE_MASK, String::new()));
        if default_extended && !explicit_default_mask {
            let mask = calculate_mask(&default_map);
            default_map.insert((TYPE_MASK, String::new()), mask);
        }
        if default_map.len() > MAX_ENTRIES {
            return Err(acl_exception(format!(
                "Invalid ACL: ACL has {} default entries, which exceeds maximum of {MAX_ENTRIES}.",
                default_map.len()
            )));
        }
    }

    let sticky = existing_mode & 0o1000;
    let group_bits = if access_extended {
        *access_map
            .get(&(TYPE_MASK, String::new()))
            .unwrap_or(&group_perm)
    } else {
        group_perm
    };
    let new_mode =
        sticky | (u16::from(user_perm) << 6) | (u16::from(group_bits) << 3) | u16::from(other_perm);

    let access_vec = map_to_sorted_vec(SCOPE_ACCESS, &access_map);
    let default_vec = map_to_sorted_vec(SCOPE_DEFAULT, &default_map);

    let mut feature = Vec::new();
    if access_extended {
        // Hadoop AclStorage.createAclFeature: omit [0] (user::) and last 2 (mask::, other::).
        if access_vec.len() > 3 {
            feature.extend_from_slice(&access_vec[1..access_vec.len() - 2]);
        }
    }
    feature.extend(default_vec.iter().cloned());

    let mut full = access_vec;
    full.extend(default_vec);

    Ok((new_mode, feature, full))
}

/// `ClientProtocol.modifyAclEntries`
pub(crate) fn modify_acl_entries(
    existing_mode: u16,
    existing_feature: &[AclRecord],
    spec: &[AclRecord],
    is_dir: bool,
) -> Result<(u16, Vec<AclRecord>, Vec<AclRecord>), HdfsError> {
    if spec.is_empty() {
        return Err(acl_exception("Invalid ACL: ACL spec cannot be empty."));
    }
    let (cur_access, cur_default) = reconstruct_full_acl(existing_mode, existing_feature);
    let mut access_map = to_map(&cur_access)?;
    let mut default_map = to_map(&cur_default)?;

    let (spec_access, spec_default) = split_scopes(spec);
    let spec_access_map = to_map(&spec_access)?;
    let spec_default_map = to_map(&spec_default)?;

    let explicit_access_mask = spec_access_map.contains_key(&(TYPE_MASK, String::new()));
    let explicit_default_mask = spec_default_map.contains_key(&(TYPE_MASK, String::new()));

    for (k, v) in spec_access_map {
        access_map.insert(k, v);
    }
    for (k, v) in spec_default_map {
        default_map.insert(k, v);
    }

    finalize(
        existing_mode,
        access_map,
        default_map,
        is_dir,
        explicit_access_mask,
        explicit_default_mask,
    )
}

/// `ClientProtocol.removeAclEntries`
pub(crate) fn remove_acl_entries(
    existing_mode: u16,
    existing_feature: &[AclRecord],
    spec: &[AclRecord],
    is_dir: bool,
) -> Result<(u16, Vec<AclRecord>, Vec<AclRecord>), HdfsError> {
    if spec.is_empty() {
        return Err(acl_exception("Invalid ACL: ACL spec cannot be empty."));
    }
    let (cur_access, cur_default) = reconstruct_full_acl(existing_mode, existing_feature);
    let mut access_map = to_map(&cur_access)?;
    let mut default_map = to_map(&cur_default)?;

    let (spec_access, spec_default) = split_scopes(spec);
    let spec_access_map = to_map(&spec_access)?;
    let spec_default_map = to_map(&spec_default)?;

    for (kind, name) in spec_access_map.keys() {
        if name.is_empty() && matches!(*kind, TYPE_USER | TYPE_GROUP | TYPE_OTHER) {
            return Err(acl_exception(
                "Invalid ACL: the user, group and other entries are required.",
            ));
        }
        access_map.remove(&(*kind, name.clone()));
    }
    if !has_named_entries(&access_map) {
        access_map.remove(&(TYPE_MASK, String::new()));
    }

    for (kind, name) in spec_default_map.keys() {
        if name.is_empty() && matches!(*kind, TYPE_USER | TYPE_GROUP | TYPE_OTHER) {
            return Err(acl_exception(
                "Invalid ACL: the user, group and other entries are required.",
            ));
        }
        default_map.remove(&(*kind, name.clone()));
    }
    if !has_named_entries(&default_map) {
        default_map.remove(&(TYPE_MASK, String::new()));
    }

    finalize(existing_mode, access_map, default_map, is_dir, false, false)
}

/// `ClientProtocol.removeDefaultAcl`
pub(crate) fn remove_default_acl(
    existing_mode: u16,
    existing_feature: &[AclRecord],
    is_dir: bool,
) -> Result<(u16, Vec<AclRecord>, Vec<AclRecord>), HdfsError> {
    let (cur_access, _) = reconstruct_full_acl(existing_mode, existing_feature);
    let access_map = to_map(&cur_access)?;
    let has_mask = access_map.contains_key(&(TYPE_MASK, String::new()));
    finalize(
        existing_mode,
        access_map,
        BTreeMap::new(),
        is_dir,
        has_mask,
        false,
    )
}

/// `ClientProtocol.removeAcl`
pub(crate) fn remove_acl(
    existing_mode: u16,
    existing_feature: &[AclRecord],
) -> (u16, Vec<AclRecord>, Vec<AclRecord>) {
    let (cur_access, _) = reconstruct_full_acl(existing_mode, existing_feature);
    let user_perm = cur_access
        .iter()
        .find(|e| e.kind == TYPE_USER && e.name.is_empty())
        .map_or(((existing_mode >> 6) & 7) as u8, |e| e.perm);
    let group_perm = cur_access
        .iter()
        .find(|e| e.kind == TYPE_GROUP && e.name.is_empty())
        .map_or(((existing_mode >> 3) & 7) as u8, |e| e.perm);
    let other_perm = cur_access
        .iter()
        .find(|e| e.kind == TYPE_OTHER && e.name.is_empty())
        .map_or((existing_mode & 7) as u8, |e| e.perm);

    let sticky = existing_mode & 0o1000;
    let new_mode =
        sticky | (u16::from(user_perm) << 6) | (u16::from(group_perm) << 3) | u16::from(other_perm);
    let minimal = vec![
        AclRecord {
            scope: SCOPE_ACCESS,
            kind: TYPE_USER,
            perm: user_perm,
            name: String::new(),
        },
        AclRecord {
            scope: SCOPE_ACCESS,
            kind: TYPE_GROUP,
            perm: group_perm,
            name: String::new(),
        },
        AclRecord {
            scope: SCOPE_ACCESS,
            kind: TYPE_OTHER,
            perm: other_perm,
            name: String::new(),
        },
    ];
    (new_mode, Vec::new(), minimal)
}

/// `ClientProtocol.setAcl`
pub(crate) fn set_acl(
    existing_mode: u16,
    spec: &[AclRecord],
    is_dir: bool,
) -> Result<(u16, Vec<AclRecord>, Vec<AclRecord>), HdfsError> {
    if spec.is_empty() {
        return Err(acl_exception("Invalid ACL: ACL spec cannot be empty."));
    }
    let (spec_access, spec_default) = split_scopes(spec);
    let access_map = to_map(&spec_access)?;
    let default_map = to_map(&spec_default)?;
    let explicit_access_mask = access_map.contains_key(&(TYPE_MASK, String::new()));
    let explicit_default_mask = default_map.contains_key(&(TYPE_MASK, String::new()));
    finalize(
        existing_mode,
        access_map,
        default_map,
        is_dir,
        explicit_access_mask,
        explicit_default_mask,
    )
}

/// Apply a full ACL entry list from `OP_SET_ACL` edit-log record.
pub(crate) fn apply_full_acl_edit(
    existing_mode: u16,
    entries: &[AclRecord],
    is_dir: bool,
) -> Result<(u16, Vec<AclRecord>), HdfsError> {
    if entries.is_empty() {
        return Ok((existing_mode, Vec::new()));
    }
    let (spec_access, spec_default) = split_scopes(entries);
    let access_map = to_map(&spec_access)?;
    let default_map = to_map(&spec_default)?;
    let explicit_access_mask = access_map.contains_key(&(TYPE_MASK, String::new()));
    let explicit_default_mask = default_map.contains_key(&(TYPE_MASK, String::new()));
    let (new_mode, feature, _full) = finalize(
        existing_mode,
        access_map,
        default_map,
        is_dir,
        explicit_access_mask,
        explicit_default_mask,
    )?;
    Ok((new_mode, feature))
}

/// Hadoop 3.5.0 `AclStorage.copyINodeDefaultAcl` on create/mkdir.
///
/// Returns `(effective_mode, feature_acls)`. When the parent has no default
/// ACL, returns `(requested_mode, Vec::new())`.
#[must_use]
pub(crate) fn inherit_default_acl(
    parent_feature: &[AclRecord],
    requested_mode: u16,
    is_dir: bool,
    posix_inheritance: bool,
) -> (u16, Vec<AclRecord>) {
    let default_entries: Vec<AclRecord> = parent_feature
        .iter()
        .filter(|e| e.scope == SCOPE_DEFAULT)
        .cloned()
        .collect();
    if default_entries.is_empty() {
        return (requested_mode, Vec::new());
    }

    let req_user = ((requested_mode >> 6) & 7) as u8;
    let req_group = ((requested_mode >> 3) & 7) as u8;
    let req_other = (requested_mode & 7) as u8;
    let sticky = requested_mode & 0o1000;

    let mut access_map = BTreeMap::new();
    for e in &default_entries {
        access_map.insert((e.kind, e.name.clone()), e.perm & 7);
    }

    // Apply creation mode mask (POSIX ACL inheritance).
    if posix_inheritance {
        if let Some(p) = access_map.get_mut(&(TYPE_USER, String::new())) {
            *p &= req_user;
        }
        if let Some(p) = access_map.get_mut(&(TYPE_MASK, String::new())) {
            *p &= req_group;
        } else if let Some(p) = access_map.get_mut(&(TYPE_GROUP, String::new())) {
            *p &= req_group;
        }
        if let Some(p) = access_map.get_mut(&(TYPE_OTHER, String::new())) {
            *p &= req_other;
        }
    }

    let default_map = if is_dir {
        let mut m = BTreeMap::new();
        for e in &default_entries {
            m.insert((e.kind, e.name.clone()), e.perm & 7);
        }
        m
    } else {
        BTreeMap::new()
    };

    let explicit_access_mask = access_map.contains_key(&(TYPE_MASK, String::new()));
    let explicit_default_mask = default_map.contains_key(&(TYPE_MASK, String::new()));

    match finalize(
        sticky,
        access_map,
        default_map,
        is_dir,
        explicit_access_mask,
        explicit_default_mask,
    ) {
        Ok((mode, feature, _)) => (mode, feature),
        Err(_) => (requested_mode, Vec::new()),
    }
}

/// Check whether `user` with `groups` has `action` (3-bit FsAction) on `node`.
/// Matches Hadoop 3.5.0 `FSPermissionChecker.check`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn check_inode_access(
    node: &Node,
    path: &str,
    user: &str,
    groups: &[String],
    action: u8,
    acls_enabled: bool,
    superuser: &str,
    supergroup: &str,
) -> Result<(), HdfsError> {
    let required = action & 7;
    if required == 0 {
        return Ok(());
    }
    if user == superuser || groups.iter().any(|g| g == supergroup) {
        return Ok(());
    }

    let granted =
        if user == node.user {
            ((node.mode >> 6) & 7) as u8
        } else if acls_enabled && has_extended_access_acl(&node.acls) {
            let mask = ((node.mode >> 3) & 7) as u8;
            if let Some(named_user) = node
                .acls
                .iter()
                .find(|e| e.scope == SCOPE_ACCESS && e.kind == TYPE_USER && e.name == user)
            {
                named_user.perm & mask
            } else {
                let mut matched_group = false;
                let mut group_union = 0u8;
                if groups.iter().any(|g| g == &node.group) {
                    if let Some(base_group) = node.acls.iter().find(|e| {
                        e.scope == SCOPE_ACCESS && e.kind == TYPE_GROUP && e.name.is_empty()
                    }) {
                        matched_group = true;
                        group_union |= base_group.perm;
                    }
                }
                for e in &node.acls {
                    if e.scope == SCOPE_ACCESS
                        && e.kind == TYPE_GROUP
                        && !e.name.is_empty()
                        && groups.iter().any(|g| g == &e.name)
                    {
                        matched_group = true;
                        group_union |= e.perm;
                    }
                }
                if matched_group {
                    group_union & mask
                } else {
                    (node.mode & 7) as u8
                }
            }
        } else if groups.iter().any(|g| g == &node.group) {
            ((node.mode >> 3) & 7) as u8
        } else {
            (node.mode & 7) as u8
        };

    if (granted & required) == required {
        Ok(())
    } else {
        Err(access_control_exception(format!(
            "Permission denied: user={user}, access={}, inode=\"{path}\":{}:{}:{:o}",
            action_symbol(required),
            node.user,
            node.group,
            node.mode & 0o777
        )))
    }
}

fn action_symbol(action: u8) -> &'static str {
    match action & 7 {
        0 => "NONE",
        1 => "EXECUTE",
        2 => "WRITE",
        3 => "WRITE_EXECUTE",
        4 => "READ",
        5 => "READ_EXECUTE",
        6 => "READ_WRITE",
        7 => "ALL",
        _ => "NONE",
    }
}

/// Convert `FsActionProto` i32 to 3-bit mask.
pub(crate) fn fs_action_from_proto(raw: i32) -> Result<u8, HdfsError> {
    match FsActionProto::try_from(raw) {
        Ok(a) => Ok((a as u8) & 7),
        Err(_) => Err(HdfsError::InvalidArgument(format!(
            "invalid FsActionProto: {raw}"
        ))),
    }
}

/// Encode `EditLogProtos.AclEditLogProto` (delimited) for `OP_SET_ACL`.
/// Field 1: optional string src; Field 2: repeated AclEntryProto entries.
#[must_use]
pub(crate) fn encode_set_acl_edit(path: &str, entries: &[AclRecord]) -> Vec<u8> {
    use prost::encoding::{encode_key, encode_varint, WireType};
    use prost::Message;

    let mut msg = Vec::new();
    // field 1: string src
    encode_key(1, WireType::LengthDelimited, &mut msg);
    encode_varint(path.len() as u64, &mut msg);
    msg.extend_from_slice(path.as_bytes());
    // field 2: repeated AclEntryProto entries
    for entry in entries {
        let proto = record_to_proto(entry);
        let len = proto.encoded_len();
        encode_key(2, WireType::LengthDelimited, &mut msg);
        encode_varint(len as u64, &mut msg);
        let _ = proto.encode(&mut msg);
    }
    let mut out = Vec::with_capacity(msg.len() + 5);
    encode_varint(msg.len() as u64, &mut out);
    out.extend_from_slice(&msg);
    out
}

/// Decode `EditLogProtos.AclEditLogProto` (delimited) from `OP_SET_ACL`.
pub(crate) fn decode_set_acl_edit(body: &[u8]) -> Result<(String, Vec<AclRecord>), HdfsError> {
    use prost::encoding::{decode_key, decode_varint, WireType};
    use prost::Message;

    let mut slice = body;
    let msg_len = decode_varint(&mut slice)
        .map_err(|err| HdfsError::Protocol(format!("OP_SET_ACL length: {err}")))?
        as usize;
    if slice.len() < msg_len {
        return Err(HdfsError::Protocol("OP_SET_ACL body truncated".into()));
    }
    let mut msg = &slice[..msg_len];
    let trailing = &slice[msg_len..];
    if !trailing.is_empty() {
        return Err(HdfsError::Protocol(format!(
            "OP_SET_ACL has {} trailing bytes",
            trailing.len()
        )));
    }

    let mut src = String::new();
    let mut entries = Vec::new();
    while !msg.is_empty() {
        let (tag, wire_type) = decode_key(&mut msg)
            .map_err(|err| HdfsError::Protocol(format!("OP_SET_ACL tag: {err}")))?;
        match (tag, wire_type) {
            (1, WireType::LengthDelimited) => {
                let len = decode_varint(&mut msg)
                    .map_err(|err| HdfsError::Protocol(format!("OP_SET_ACL src len: {err}")))?
                    as usize;
                if msg.len() < len {
                    return Err(HdfsError::Protocol("OP_SET_ACL src truncated".into()));
                }
                src = std::str::from_utf8(&msg[..len])
                    .map_err(|_| HdfsError::Protocol("OP_SET_ACL src is not UTF-8".into()))?
                    .to_string();
                msg = &msg[len..];
            }
            (2, WireType::LengthDelimited) => {
                let len = decode_varint(&mut msg)
                    .map_err(|err| HdfsError::Protocol(format!("OP_SET_ACL entry len: {err}")))?
                    as usize;
                if msg.len() < len {
                    return Err(HdfsError::Protocol("OP_SET_ACL entry truncated".into()));
                }
                let proto = AclEntryProto::decode(&msg[..len])
                    .map_err(|err| HdfsError::Protocol(format!("OP_SET_ACL entry: {err}")))?;
                entries.push(proto_to_record(&proto)?);
                msg = &msg[len..];
            }
            (_, wt) => {
                prost::encoding::skip_field(
                    wt,
                    tag,
                    &mut msg,
                    prost::encoding::DecodeContext::default(),
                )
                .map_err(|err| HdfsError::Protocol(format!("OP_SET_ACL skip: {err}")))?;
            }
        }
    }
    if src.is_empty() {
        return Err(HdfsError::Protocol("OP_SET_ACL missing src".into()));
    }
    Ok((src, entries))
}

/// Ensure enum imports stay referenced.
#[allow(dead_code)]
fn _proto_enums_check() {
    let _ = (
        AclEntryScopeProto::Access,
        AclEntryTypeProto::User,
        FsActionProto::Read,
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(scope: u8, kind: u8, perm: u8, name: &str) -> AclRecord {
        AclRecord {
            scope,
            kind,
            perm,
            name: name.to_string(),
        }
    }

    #[test]
    fn modify_remove_and_mask_calculation() {
        let (mode, feat, full) = modify_acl_entries(
            0o750,
            &[],
            &[rec(SCOPE_ACCESS, TYPE_USER, 6, "alice")],
            true,
        )
        .unwrap();
        // group:: is 5 (r-x), user:alice is 6 (rw-) => mask = 7 (rwx)
        assert_eq!(mode, 0o770);
        assert_eq!(feat.len(), 2); // user:alice + group::
        assert_eq!(full.len(), 5); // user::, user:alice, group::, mask::, other::

        // Removing user:alice restores minimal ACL and group bits.
        let (mode2, feat2, _) = remove_acl_entries(
            mode,
            &feat,
            &[rec(SCOPE_ACCESS, TYPE_USER, 0, "alice")],
            true,
        )
        .unwrap();
        assert_eq!(mode2, 0o750);
        assert!(feat2.is_empty());
    }

    #[test]
    fn default_acl_inheritance_for_file_and_dir() {
        let (_, parent_feat, _) =
            modify_acl_entries(0o755, &[], &[rec(SCOPE_DEFAULT, TYPE_USER, 7, "bob")], true)
                .unwrap();
        // Child file created with 0o666 -> inherits default as access only, masked by 0o666.
        let (file_mode, file_feat) = inherit_default_acl(&parent_feat, 0o666, false, true);
        assert_eq!(file_mode, 0o664); // user=7&6=6, mask=7&6=6, other=5&6=4
        assert!(file_feat.iter().all(|e| e.scope == SCOPE_ACCESS));
        assert!(file_feat
            .iter()
            .any(|e| e.kind == TYPE_USER && e.name == "bob"));

        // Child dir created with 0o777 -> inherits both access and default.
        let (dir_mode, dir_feat) = inherit_default_acl(&parent_feat, 0o777, true, true);
        assert_eq!(dir_mode, 0o775);
        assert!(dir_feat
            .iter()
            .any(|e| e.scope == SCOPE_DEFAULT && e.name == "bob"));
        assert!(dir_feat
            .iter()
            .any(|e| e.scope == SCOPE_ACCESS && e.name == "bob"));
    }

    #[test]
    fn acl_permission_check_with_mask() {
        let mut node = Node {
            id: 2,
            parent: Some(1),
            name: "f".into(),
            kind: crate::namespace::Kind::File,
            user: "owner".into(),
            group: "grp".into(),
            mode: 0o640, // mask = r-- (4)
            mtime: 0,
            atime: 0,
            replication: 3,
            block_size: 128,
            blocks: vec![],
            client_name: None,
            client_machine: None,
            storage_policy: 0,
            ec_policy_id: 0,
            ns_quota: -1,
            ds_quota: -1,
            target: String::new(),
            child_ids: std::collections::BTreeSet::new(),
            acls: vec![
                rec(SCOPE_ACCESS, TYPE_USER, 6, "alice"), // rw-, masked to r--
                rec(SCOPE_ACCESS, TYPE_GROUP, 4, ""),
            ],
            xattrs: vec![],
            snapshottable: false,
            snapshots: vec![],
            type_quotas: vec![],
        };
        // alice can read (6 & 4 = 4), cannot write (2)
        assert!(
            check_inode_access(&node, "/f", "alice", &[], 4, true, "hdfs", "supergroup").is_ok()
        );
        assert!(
            check_inode_access(&node, "/f", "alice", &[], 2, true, "hdfs", "supergroup").is_err()
        );
        // supergroup bypasses
        assert!(check_inode_access(
            &node,
            "/f",
            "alice",
            &["supergroup".into()],
            2,
            true,
            "hdfs",
            "supergroup"
        )
        .is_ok());
        // disabling ACLs falls back to POSIX
        node.acls.clear();
        assert!(
            check_inode_access(&node, "/f", "alice", &[], 4, false, "hdfs", "supergroup").is_err()
        );
    }

    #[test]
    fn set_acl_edit_round_trip() {
        let entries = vec![
            rec(SCOPE_ACCESS, TYPE_USER, 7, ""),
            rec(SCOPE_ACCESS, TYPE_USER, 5, "alice"),
            rec(SCOPE_ACCESS, TYPE_GROUP, 5, ""),
            rec(SCOPE_ACCESS, TYPE_MASK, 5, ""),
            rec(SCOPE_ACCESS, TYPE_OTHER, 0, ""),
        ];
        let encoded = encode_set_acl_edit("/dir/a", &entries);
        let (path, decoded) = decode_set_acl_edit(&encoded).unwrap();
        assert_eq!(path, "/dir/a");
        assert_eq!(decoded, entries);
    }

    #[test]
    fn namenode_acl_settimes_checkaccess_edit_and_fsimage_round_trip() {
        use crate::process::NameNodeProcess;
        use hdfs_proto::vendor::hadoop::hdfs::{
            acl_entry_proto::{AclEntryScopeProto, AclEntryTypeProto, FsActionProto},
            AclEntryProto,
        };

        let mut proc = NameNodeProcess::new();
        proc.become_active(1).unwrap();

        let mut all_edits = Vec::new();
        all_edits.extend(proc.mkdirs("/proj", 0o750).unwrap());

        // Set default + access ACL on /proj
        let spec = vec![
            AclEntryProto {
                r#type: AclEntryTypeProto::User as i32,
                scope: AclEntryScopeProto::Access as i32,
                permissions: FsActionProto::ReadExecute as i32,
                name: Some("alice".into()),
            },
            AclEntryProto {
                r#type: AclEntryTypeProto::User as i32,
                scope: AclEntryScopeProto::Default as i32,
                permissions: FsActionProto::ReadWrite as i32,
                name: Some("bob".into()),
            },
        ];
        all_edits.extend(proc.modify_acl_entries("/proj", &spec).unwrap());

        let status = proc.get_acl_status("/proj").unwrap();
        assert_eq!(status.owner, "hdfs");
        assert!(status
            .entries
            .iter()
            .any(|e| e.name.as_deref() == Some("alice")));
        assert!(status
            .entries
            .iter()
            .any(|e| e.name.as_deref() == Some("bob")));

        // checkAccess: alice has READ_EXECUTE (5), not WRITE (2)
        assert!(proc.check_access("/proj", 5, Some("alice")).is_ok());
        assert!(proc.check_access("/proj", 2, Some("alice")).is_err());

        // Default ACL inheritance on child file & dir
        all_edits.extend(
            proc.create("/proj/file.txt", "cli", 3, 0o660, false, 134_217_728)
                .unwrap(),
        );
        let file_acl = proc.get_acl_status("/proj/file.txt").unwrap();
        assert!(file_acl
            .entries
            .iter()
            .any(|e| e.name.as_deref() == Some("bob")
                && e.scope == AclEntryScopeProto::Access as i32));
        assert!(file_acl
            .entries
            .iter()
            .all(|e| e.scope == AclEntryScopeProto::Access as i32));

        // setTimes
        all_edits.extend(
            proc.set_times("/proj/file.txt", 1_700_000_000_000, 1_700_000_001_000)
                .unwrap(),
        );

        // Replay all edits into a fresh Namespace and verify exact state + fsimage round-trip
        let mut replayed = crate::namespace::Namespace::new();
        for edit in &all_edits {
            crate::edits::apply(&mut replayed, edit.code, &edit.body).unwrap();
        }
        let proj_id = replayed.lookup("/proj").unwrap().unwrap();
        let proj_node = replayed.node(proj_id).unwrap();
        assert!(proj_node.acls.iter().any(|e| e.name == "alice"));
        assert!(proj_node
            .acls
            .iter()
            .any(|e| e.name == "bob" && e.scope == SCOPE_DEFAULT));

        let file_id = replayed.lookup("/proj/file.txt").unwrap().unwrap();
        let file_node = replayed.node(file_id).unwrap();
        assert_eq!(file_node.mtime, 1_700_000_000_000);
        assert_eq!(file_node.atime, 1_700_000_001_000);
        assert!(file_node.acls.iter().any(|e| e.name == "bob"));

        // Write and read back fsimage
        let img = std::env::temp_dir().join(format!(
            "hdfs-rs-acl-test-{}-fsimage_0000000000000000010",
            std::process::id()
        ));
        {
            let mut f = std::fs::File::create(&img).unwrap();
            crate::fsimage::write_image(&replayed, &mut f).unwrap();
        }
        let loaded = crate::fsimage::read_image(&img).unwrap();
        let _ = std::fs::remove_file(&img);
        let loaded_proj = loaded
            .node(loaded.lookup("/proj").unwrap().unwrap())
            .unwrap();
        assert_eq!(loaded_proj.acls, proj_node.acls);
        let loaded_file = loaded
            .node(loaded.lookup("/proj/file.txt").unwrap().unwrap())
            .unwrap();
        assert_eq!(loaded_file.mtime, 1_700_000_000_000);
        assert_eq!(loaded_file.atime, 1_700_000_001_000);
        assert_eq!(loaded_file.acls, file_node.acls);

        // removeDefaultAcl and removeAcl
        let rem_def = proc.remove_default_acl("/proj").unwrap();
        for edit in &rem_def {
            crate::edits::apply(&mut replayed, edit.code, &edit.body).unwrap();
        }
        assert!(proc
            .get_acl_status("/proj")
            .unwrap()
            .entries
            .iter()
            .all(|e| e.scope == AclEntryScopeProto::Access as i32));
        let rem_all = proc.remove_acl("/proj").unwrap();
        for edit in &rem_all {
            crate::edits::apply(&mut replayed, edit.code, &edit.body).unwrap();
        }
        assert!(proc.get_acl_status("/proj").unwrap().entries.is_empty());
    }
}
