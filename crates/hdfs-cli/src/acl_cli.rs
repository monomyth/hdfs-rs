//! `hdfs dfs -getfacl` and `hdfs dfs -setfacl` parsing, formatting, and execution.

use hdfs_client::{
    file_stat, get_acl_status, list_status, modify_acl_entries, remove_acl, remove_acl_entries,
    remove_default_acl, set_acl, Names, Rpc,
};
use hdfs_proto::vendor::hadoop::hdfs::{
    acl_entry_proto::{AclEntryScopeProto, AclEntryTypeProto, FsActionProto},
    AclEntryProto, AclStatusProto,
};
use hdfs_proto::{HdfsError, INodeKind};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetFaclAction {
    RemoveAll,
    RemoveDefault,
    Modify(String),
    RemoveEntries(String),
    Set(String),
}

pub fn parse_acl_spec(spec: &str, require_perm: bool) -> Result<Vec<AclEntryProto>, String> {
    let mut out = Vec::new();
    for raw in spec.split(',') {
        let part = raw.trim();
        if part.is_empty() {
            continue;
        }
        let tokens: Vec<&str> = part.split(':').collect();
        let (scope, idx) = if tokens[0] == "default" {
            (AclEntryScopeProto::Default as i32, 1)
        } else {
            (AclEntryScopeProto::Access as i32, 0)
        };
        let rest = &tokens[idx..];
        if rest.len() < 2 || rest.len() > 3 {
            return Err(format!("invalid ACL entry: {part}"));
        }
        let kind = match rest[0] {
            "user" | "u" => AclEntryTypeProto::User as i32,
            "group" | "g" => AclEntryTypeProto::Group as i32,
            "mask" | "m" => AclEntryTypeProto::Mask as i32,
            "other" | "o" => AclEntryTypeProto::Other as i32,
            other => return Err(format!("invalid ACL type {other:?} in {part}")),
        };
        let name = if rest[1].is_empty() {
            None
        } else {
            Some(rest[1].to_string())
        };
        let perm = if rest.len() == 3 && !rest[2].is_empty() {
            parse_fs_action(rest[2])?
        } else if require_perm {
            return Err(format!("missing permission in ACL entry: {part}"));
        } else {
            FsActionProto::None as i32
        };
        out.push(AclEntryProto {
            r#type: kind,
            scope,
            permissions: perm,
            name,
        });
    }
    if out.is_empty() {
        return Err("ACL spec cannot be empty".to_string());
    }
    Ok(out)
}

fn parse_fs_action(s: &str) -> Result<i32, String> {
    if s.len() != 3 {
        return Err(format!(
            "invalid ACL permission {s:?}, expected 3 chars like rwx"
        ));
    }
    let bytes = s.as_bytes();
    let r = match bytes[0] {
        b'r' => 4,
        b'-' => 0,
        _ => return Err(format!("invalid read char in {s:?}")),
    };
    let w = match bytes[1] {
        b'w' => 2,
        b'-' => 0,
        _ => return Err(format!("invalid write char in {s:?}")),
    };
    let x = match bytes[2] {
        b'x' => 1,
        b'-' => 0,
        _ => return Err(format!("invalid execute char in {s:?}")),
    };
    Ok(r | w | x)
}

fn action_str(perm: i32) -> String {
    let r = if (perm & 4) != 0 { 'r' } else { '-' };
    let w = if (perm & 2) != 0 { 'w' } else { '-' };
    let x = if (perm & 1) != 0 { 'x' } else { '-' };
    format!("{r}{w}{x}")
}

pub fn format_acl_status(path: &str, status: &AclStatusProto) -> String {
    let mut out = String::new();
    out.push_str(&format!("# file: {path}\n"));
    out.push_str(&format!("# owner: {}\n", status.owner));
    out.push_str(&format!("# group: {}\n", status.group));
    if status.sticky {
        out.push_str("# flags: --t\n");
    }
    let perm = status.permission.as_ref().map_or(0, |p| p.perm) as u16;
    let owner_p = ((perm >> 6) & 7) as i32;
    let group_or_mask_p = ((perm >> 3) & 7) as i32;
    let other_p = (perm & 7) as i32;

    let access_entries: Vec<&AclEntryProto> = status
        .entries
        .iter()
        .filter(|e| e.scope == AclEntryScopeProto::Access as i32)
        .collect();
    let default_entries: Vec<&AclEntryProto> = status
        .entries
        .iter()
        .filter(|e| e.scope == AclEntryScopeProto::Default as i32)
        .collect();

    out.push_str(&format!("user::{}\n", action_str(owner_p)));
    if access_entries.is_empty() {
        out.push_str(&format!("group::{}\n", action_str(group_or_mask_p)));
    } else {
        let mask_p = group_or_mask_p;
        for e in &access_entries {
            let line = format_entry(e);
            let eff = e.permissions & mask_p;
            if eff != e.permissions {
                out.push_str(&format!("{line}\t#effective:{}\n", action_str(eff)));
            } else {
                out.push_str(&format!("{line}\n"));
            }
        }
        out.push_str(&format!("mask::{}\n", action_str(mask_p)));
    }
    out.push_str(&format!("other::{}\n", action_str(other_p)));

    if !default_entries.is_empty() {
        let def_mask = default_entries
            .iter()
            .find(|e| e.r#type == AclEntryTypeProto::Mask as i32)
            .map(|e| e.permissions);
        for e in &default_entries {
            let line = format_entry(e);
            if let Some(m) = def_mask {
                let is_masked = (e.r#type == AclEntryTypeProto::User as i32
                    && e.name.as_deref().is_some_and(|n| !n.is_empty()))
                    || e.r#type == AclEntryTypeProto::Group as i32;
                let eff = e.permissions & m;
                if is_masked && eff != e.permissions {
                    out.push_str(&format!("{line}\t#effective:{}\n", action_str(eff)));
                    continue;
                }
            }
            out.push_str(&format!("{line}\n"));
        }
    }
    out
}

fn format_entry(e: &AclEntryProto) -> String {
    let prefix = if e.scope == AclEntryScopeProto::Default as i32 {
        "default:"
    } else {
        ""
    };
    let kind = match e.r#type {
        0 => "user",
        1 => "group",
        2 => "mask",
        3 => "other",
        _ => "unknown",
    };
    let name = e.name.as_deref().unwrap_or("");
    format!("{prefix}{kind}:{name}:{}", action_str(e.permissions))
}

pub fn getfacl_path<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    recursive: bool,
    out: &mut String,
) -> Result<(), HdfsError> {
    let status = get_acl_status(names, path)?;
    if !out.is_empty() {
        out.push('\n');
    }
    out.push_str(&format_acl_status(path, &status));
    if recursive {
        let entry = file_stat(names, path)?;
        if entry.kind == INodeKind::Directory {
            for child in list_status(names, path)?.entries {
                getfacl_path(names, &child.path, true, out)?;
            }
        }
    }
    Ok(())
}

pub fn setfacl_path<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    action: &SetFaclAction,
    recursive: bool,
) -> Result<(), HdfsError> {
    match action {
        SetFaclAction::RemoveAll => remove_acl(names, path)?,
        SetFaclAction::RemoveDefault => remove_default_acl(names, path)?,
        SetFaclAction::Modify(spec) => {
            let entries = parse_acl_spec(spec, true).map_err(HdfsError::InvalidArgument)?;
            modify_acl_entries(names, path, entries)?;
        }
        SetFaclAction::RemoveEntries(spec) => {
            let entries = parse_acl_spec(spec, false).map_err(HdfsError::InvalidArgument)?;
            remove_acl_entries(names, path, entries)?;
        }
        SetFaclAction::Set(spec) => {
            let entries = parse_acl_spec(spec, true).map_err(HdfsError::InvalidArgument)?;
            set_acl(names, path, entries)?;
        }
    }
    if recursive {
        let entry = file_stat(names, path)?;
        if entry.kind == INodeKind::Directory {
            for child in list_status(names, path)?.entries {
                setfacl_path(names, &child.path, action, true)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto;

    #[test]
    fn parse_and_format_acl() {
        let entries = parse_acl_spec("user:alice:r-x,default:group:devs:rwx", true).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].name.as_deref(), Some("alice"));
        assert_eq!(entries[0].permissions, 5);
        assert_eq!(entries[1].scope, AclEntryScopeProto::Default as i32);

        let status = AclStatusProto {
            owner: "hdfs".into(),
            group: "supergroup".into(),
            sticky: true,
            entries: vec![
                AclEntryProto {
                    r#type: AclEntryTypeProto::User as i32,
                    scope: AclEntryScopeProto::Access as i32,
                    permissions: 6,
                    name: Some("alice".into()),
                },
                AclEntryProto {
                    r#type: AclEntryTypeProto::Group as i32,
                    scope: AclEntryScopeProto::Access as i32,
                    permissions: 5,
                    name: None,
                },
            ],
            permission: Some(FsPermissionProto { perm: 0o1740 }), // mask = 4 (r--)
        };
        let text = format_acl_status("/data", &status);
        assert!(text.contains("# file: /data"));
        assert!(text.contains("# flags: --t"));
        assert!(text.contains("user:alice:rw-\t#effective:r--"));
        assert!(text.contains("mask::r--"));
    }
}
