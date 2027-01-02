//! Apply one Hadoop 3.5.0 edit-log body.
//!
//! An opcode this standby does not fully apply is an error. The caller then
//! writes no checkpoint, so a Java NameNode never loads an image that dropped
//! an edit.

use hdfs_journalnode::{OP_END_LOG_SEGMENT, OP_START_LOG_SEGMENT};
use hdfs_proto::HdfsError;

use crate::namespace::{CacheDirective, CachePool, Namespace, NewFile, Symlink};
use crate::wire::{self, Cursor};

const OP_ADD: u8 = 0;
const OP_RENAME_OLD: u8 = 1;
const OP_DELETE: u8 = 2;
const OP_MKDIR: u8 = 3;
const OP_SET_REPLICATION: u8 = 4;
const OP_SET_PERMISSIONS: u8 = 7;
const OP_SET_OWNER: u8 = 8;
const OP_CLOSE: u8 = 9;
const OP_DATANODE_ADD: u8 = 5;
const OP_DATANODE_REMOVE: u8 = 6;
const OP_SET_GENSTAMP_V1: u8 = 10;
const OP_SET_NS_QUOTA: u8 = 11;
const OP_CLEAR_NS_QUOTA: u8 = 12;
const OP_TIMES: u8 = 13;
const OP_SET_QUOTA: u8 = 14;
const OP_RENAME: u8 = 15;
const OP_CONCAT_DELETE: u8 = 16;
const OP_SYMLINK: u8 = 17;
const OP_GET_DELEGATION_TOKEN: u8 = 18;
const OP_RENEW_DELEGATION_TOKEN: u8 = 19;
const OP_CANCEL_DELEGATION_TOKEN: u8 = 20;
const OP_UPDATE_MASTER_KEY: u8 = 21;
const OP_REASSIGN_LEASE: u8 = 22;
const OP_ADD_CACHE_DIRECTIVE: u8 = 34;
const OP_REMOVE_CACHE_DIRECTIVE: u8 = 35;
const OP_ADD_CACHE_POOL: u8 = 36;
const OP_MODIFY_CACHE_POOL: u8 = 37;
const OP_REMOVE_CACHE_POOL: u8 = 38;
const OP_MODIFY_CACHE_DIRECTIVE: u8 = 39;
const OP_ROLLING_UPGRADE_START: u8 = 41;
const OP_ROLLING_UPGRADE_FINALIZE: u8 = 42;
const OP_SET_QUOTA_BY_STORAGETYPE: u8 = 48;
const OP_INVALID: u8 = 0xff;
const OP_UPDATE_BLOCKS: u8 = 25;
const OP_CREATE_SNAPSHOT: u8 = 26;
const OP_DELETE_SNAPSHOT: u8 = 27;
const OP_RENAME_SNAPSHOT: u8 = 28;
const OP_ALLOW_SNAPSHOT: u8 = 29;
const OP_DISALLOW_SNAPSHOT: u8 = 30;
const OP_SET_GENSTAMP_V2: u8 = 31;
const OP_ALLOCATE_BLOCK_ID: u8 = 32;
const OP_ADD_BLOCK: u8 = 33;
const OP_TRUNCATE: u8 = 46;
const OP_APPEND: u8 = 47;
const OP_SET_STORAGE_POLICY: u8 = 45;
const OP_SET_XATTR: u8 = 43;
const OP_REMOVE_XATTR: u8 = 44;
const OP_SET_ACL: u8 = 40;
const OP_ADD_ERASURE_CODING_POLICY: u8 = 49;
const OP_ENABLE_ERASURE_CODING_POLICY: u8 = 50;
const OP_DISABLE_ERASURE_CODING_POLICY: u8 = 51;
const OP_REMOVE_ERASURE_CODING_POLICY: u8 = 52;

/// Paths whose blocks a replayed edit can add, rewrite, or drop.
pub(crate) fn affected_paths(code: u8, body: &[u8]) -> Result<Vec<String>, HdfsError> {
    let mut cursor = Cursor::new(body);
    match code {
        OP_ADD | OP_CLOSE => {
            let file = read_add_prefix(&mut cursor, code == OP_CLOSE)?;
            Ok(vec![file.path])
        }
        OP_APPEND | OP_ADD_BLOCK | OP_UPDATE_BLOCKS | OP_SET_REPLICATION | OP_DELETE
        | OP_TRUNCATE => Ok(vec![cursor.utf8()?]),
        OP_SET_ACL | OP_SET_XATTR | OP_REMOVE_XATTR | OP_ALLOW_SNAPSHOT | OP_DISALLOW_SNAPSHOT
        | OP_CREATE_SNAPSHOT | OP_DELETE_SNAPSHOT | OP_RENAME_SNAPSHOT => Ok(Vec::new()),
        OP_RENAME_OLD | OP_RENAME => {
            let src = cursor.utf8()?;
            let dst = cursor.utf8()?;
            Ok(vec![src, dst])
        }
        OP_CONCAT_DELETE => {
            let target = cursor.utf8()?;
            let count = cursor.u32()?;
            if count > 1024 {
                return Err(HdfsError::Protocol(format!("concat has {count} sources")));
            }
            let mut paths = vec![target];
            for _ in 0..count {
                paths.push(cursor.utf8()?);
            }
            Ok(paths)
        }
        _ => Ok(Vec::new()),
    }
}

pub(crate) fn apply(namespace: &mut Namespace, code: u8, body: &[u8]) -> Result<(), HdfsError> {
    match code {
        OP_START_LOG_SEGMENT | OP_END_LOG_SEGMENT => empty(body),
        OP_MKDIR => mkdir(namespace, body),
        OP_ADD => add(namespace, body),
        OP_CLOSE => close(namespace, body),
        OP_APPEND => append(namespace, body),
        OP_ADD_BLOCK => add_block(namespace, body),
        OP_UPDATE_BLOCKS => update_blocks(namespace, body),
        OP_SET_REPLICATION => set_replication(namespace, body),
        OP_DELETE => delete(namespace, body),
        OP_RENAME_OLD => rename_old(namespace, body),
        OP_RENAME => rename(namespace, body),
        OP_SET_PERMISSIONS => set_permissions(namespace, body),
        OP_SET_OWNER => set_owner(namespace, body),
        OP_TIMES => times(namespace, body),
        OP_SET_GENSTAMP_V1 => set_genstamp_v1(namespace, body),
        OP_SET_GENSTAMP_V2 => set_genstamp_v2(namespace, body),
        OP_ALLOCATE_BLOCK_ID => allocate_block_id(namespace, body),
        OP_SET_QUOTA => set_quota(namespace, body),
        OP_SET_NS_QUOTA => set_ns_quota(namespace, body),
        OP_CLEAR_NS_QUOTA => clear_ns_quota(namespace, body),
        OP_SYMLINK => symlink(namespace, body),
        OP_CONCAT_DELETE => concat(namespace, body),
        OP_TRUNCATE => truncate(namespace, body),
        OP_REASSIGN_LEASE => reassign_lease(namespace, body),
        OP_SET_STORAGE_POLICY => set_storage_policy(namespace, body),
        OP_GET_DELEGATION_TOKEN => crate::token::apply_get(namespace, body),
        OP_RENEW_DELEGATION_TOKEN => crate::token::apply_renew(namespace, body),
        OP_CANCEL_DELEGATION_TOKEN => crate::token::apply_cancel(namespace, body),
        OP_UPDATE_MASTER_KEY => crate::token::apply_master_key(namespace, body),
        OP_SET_QUOTA_BY_STORAGETYPE => set_quota_by_storage_type(namespace, body),
        OP_ADD_CACHE_DIRECTIVE => add_cache_directive(namespace, body),
        OP_MODIFY_CACHE_DIRECTIVE => modify_cache_directive(namespace, body),
        OP_REMOVE_CACHE_DIRECTIVE => remove_cache_directive(namespace, body),
        OP_ADD_CACHE_POOL => add_cache_pool(namespace, body),
        OP_MODIFY_CACHE_POOL => modify_cache_pool(namespace, body),
        OP_REMOVE_CACHE_POOL => remove_cache_pool(namespace, body),
        OP_ROLLING_UPGRADE_START => rolling_upgrade_start(namespace, body),
        OP_ROLLING_UPGRADE_FINALIZE => rolling_upgrade_finalize(namespace, body),
        // FSEditLogOpCodes gives these no class. Reader.decodeOp throws
        // "Read invalid opcode" at FSEditLogOp.java:5203.
        OP_DATANODE_ADD | OP_DATANODE_REMOVE => invalid_opcode(code),
        // A 0xff byte ends the log. FSEditLogOp.java:5238.
        OP_INVALID => Err(HdfsError::Protocol(
            "OP_INVALID is the edit-log terminator".into(),
        )),
        // Snapshot, ACL, xattr, and erasure-coding families are applied by
        // Java's standby. This checkpoint does not apply them yet, so it
        // stops and leaves the previous image. PQE delegation-token opcodes
        // are applied above.
        OP_CREATE_SNAPSHOT => create_snapshot(namespace, body),
        OP_DELETE_SNAPSHOT => delete_snapshot(namespace, body),
        OP_RENAME_SNAPSHOT => rename_snapshot(namespace, body),
        OP_ALLOW_SNAPSHOT => allow_snapshot(namespace, body),
        OP_DISALLOW_SNAPSHOT => disallow_snapshot(namespace, body),
        OP_SET_ACL => set_acl(namespace, body),
        OP_SET_XATTR => set_xattr(namespace, body),
        OP_REMOVE_XATTR => remove_xattr(namespace, body),
        OP_ADD_ERASURE_CODING_POLICY => {
            let policy = crate::erasure_coding::decode_add_policy_edit(body)?;
            let _ = namespace.apply_add_ec_policy(policy)?;
            Ok(())
        }
        OP_ENABLE_ERASURE_CODING_POLICY => {
            let name = crate::erasure_coding::decode_policy_name_edit(body)?;
            let _ = namespace.apply_enable_ec_policy(&name)?;
            Ok(())
        }
        OP_DISABLE_ERASURE_CODING_POLICY => {
            let name = crate::erasure_coding::decode_policy_name_edit(body)?;
            let _ = namespace.apply_disable_ec_policy(&name)?;
            Ok(())
        }
        OP_REMOVE_ERASURE_CODING_POLICY => {
            let name = crate::erasure_coding::decode_policy_name_edit(body)?;
            namespace.apply_remove_ec_policy(&name)
        }
        _ => refuse(code),
    }
}

fn refuse(opcode: u8) -> Result<(), HdfsError> {
    tracing::error!(
        opcode,
        "refusing to checkpoint; the previous image is unchanged"
    );
    Err(HdfsError::Protocol(format!(
        "opcode {opcode} is not applied by this standby; refusing to checkpoint and leaving the previous image"
    )))
}

fn empty(body: &[u8]) -> Result<(), HdfsError> {
    Cursor::new(body).finish()
}

fn mkdir(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let inode_id = wire::positive_long(cursor.u64()?, "inode id")?;
    let path = cursor.utf8()?;
    let timestamp = wire::non_negative_long(cursor.u64()?, "mtime")?;
    let _atime = wire::non_negative_long(cursor.u64()?, "atime")?;
    let (user, group, mode) = cursor.permission()?;
    let acls = cursor.acl_entries()?;
    let xattrs = cursor.xattr_entries()?;
    cursor.finish()?;
    namespace.mkdir(inode_id, &path, timestamp, &user, &group, mode)?;
    if !acls.is_empty() {
        namespace.set_node_acls(&path, acls)?;
    }
    if !xattrs.is_empty() {
        namespace.apply_set_xattrs_edit(&path, &xattrs)?;
    }
    Ok(())
}

fn add(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let file = read_add_prefix(&mut cursor, false)?;
    let acls = cursor.acl_entries()?;
    let xattrs = cursor.xattr_entries()?;
    let client_name = cursor.utf8()?;
    let client_machine = cursor.utf8()?;
    let overwrite = cursor.bool()?;
    let storage_policy = u32::from(cursor.u8()?);
    let erasure = cursor.u8()?;
    cursor.skip_rpc()?;
    cursor.finish()?;
    let path = file.path.clone();
    namespace.add_file(NewFile {
        client_name,
        client_machine,
        overwrite,
        storage_policy,
        ec_policy_id: erasure,
        under_construction: true,
        ..file
    })?;
    if !acls.is_empty() {
        namespace.set_node_acls(&path, acls)?;
    }
    if !xattrs.is_empty() {
        namespace.apply_set_xattrs_edit(&path, &xattrs)?;
    }
    Ok(())
}

fn close(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    // Java's logCloseFile leaves the inode id at 0 and the loader resolves the
    // file by path.
    let file = read_add_prefix(&mut cursor, true)?;
    cursor.finish()?;
    namespace.close_file(file)
}

fn read_add_prefix(cursor: &mut Cursor<'_>, allow_zero_inode: bool) -> Result<NewFile, HdfsError> {
    let raw_id = cursor.u64()?;
    let inode_id = if raw_id == 0 && allow_zero_inode {
        0
    } else {
        wire::positive_long(raw_id, "inode id")?
    };
    let path = cursor.utf8()?;
    let replication = u32::from(cursor.u16()?);
    let mtime = wire::non_negative_long(cursor.u64()?, "mtime")?;
    let atime = wire::non_negative_long(cursor.u64()?, "atime")?;
    let block_size = wire::positive_long(cursor.u64()?, "block size")?;
    let blocks = cursor.raw_blocks()?;
    let (user, group, mode) = cursor.permission()?;
    Ok(NewFile {
        inode_id,
        path,
        replication,
        mtime,
        atime,
        block_size,
        blocks,
        user,
        group,
        mode,
        client_name: String::new(),
        client_machine: String::new(),
        overwrite: false,
        storage_policy: 0,
        ec_policy_id: 0,
        under_construction: false,
    })
}

fn append(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let path = cursor.utf8()?;
    let client = cursor.utf8()?;
    let machine = cursor.utf8()?;
    let _new_block = cursor.bool()?;
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.append(&path, &client, &machine)
}

fn add_block(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let path = cursor.utf8()?;
    let blocks = cursor.compact_blocks()?;
    cursor.skip_rpc()?;
    cursor.finish()?;
    let (penultimate, last) = match blocks.as_slice() {
        [last] => (None, last.clone()),
        [penultimate, last] => (Some(penultimate.clone()), last.clone()),
        _ => {
            return Err(HdfsError::Protocol(
                "addBlock must carry one or two blocks".into(),
            ));
        }
    };
    namespace.add_block(&path, penultimate, last)
}

fn update_blocks(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let path = cursor.utf8()?;
    let blocks = cursor.compact_blocks()?;
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.update_blocks(&path, blocks)
}

fn set_replication(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let path = cursor.utf8()?;
    let replication = u32::from(cursor.u16()?);
    cursor.finish()?;
    namespace.set_replication(&path, replication)
}

fn delete(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let path = cursor.utf8()?;
    let timestamp = wire::non_negative_long(cursor.u64()?, "mtime")?;
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.delete(&path, timestamp)
}

fn rename_old(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let src = cursor.utf8()?;
    let dst = cursor.utf8()?;
    let timestamp = wire::non_negative_long(cursor.u64()?, "mtime")?;
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.rename(&src, &dst, timestamp, false)
}

fn rename(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let src = cursor.utf8()?;
    let dst = cursor.utf8()?;
    let timestamp = wire::non_negative_long(cursor.u64()?, "mtime")?;
    let options = cursor.u32()?;
    if options > 8 {
        return Err(HdfsError::Protocol(format!(
            "rename option list is {options} bytes"
        )));
    }
    let mut overwrite = false;
    for _ in 0..options {
        let flag = cursor.u8()?;
        if flag == 1 {
            overwrite = true;
        }
    }
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.rename(&src, &dst, timestamp, overwrite)
}

fn allow_snapshot(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let root = cursor.utf8()?;
    cursor.finish()?;
    namespace.allow_snapshot(&root)
}

fn disallow_snapshot(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let root = cursor.utf8()?;
    cursor.finish()?;
    namespace.disallow_snapshot(&root)
}

fn create_snapshot(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let root = cursor.utf8()?;
    let name = cursor.utf8()?;
    let mtime = cursor.u64()?;
    cursor.skip_rpc()?;
    cursor.finish()?;
    let _ = namespace.create_snapshot(&root, &name, mtime)?;
    Ok(())
}

fn delete_snapshot(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let root = cursor.utf8()?;
    let name = cursor.utf8()?;
    let _mtime = cursor.u64()?;
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.delete_snapshot(&root, &name)
}

fn rename_snapshot(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let root = cursor.utf8()?;
    let old_name = cursor.utf8()?;
    let new_name = cursor.utf8()?;
    let _mtime = cursor.u64()?;
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.rename_snapshot(&root, &old_name, &new_name)
}

fn set_acl(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let (path, entries) = crate::acl::decode_set_acl_edit(body)?;
    namespace.apply_acl_edit(&path, &entries)
}

fn set_xattr(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let (path, xattrs, consumed) = crate::xattr::decode_xattr_edit_proto(body)?;
    let mut cursor = Cursor::new(&body[consumed..]);
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.apply_set_xattrs_edit(&path, &xattrs)
}

fn remove_xattr(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let (path, xattrs, consumed) = crate::xattr::decode_xattr_edit_proto(body)?;
    let mut cursor = Cursor::new(&body[consumed..]);
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.apply_remove_xattrs_edit(&path, &xattrs)
}

fn set_permissions(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let path = cursor.utf8()?;
    let mode = cursor.u16()?;
    cursor.finish()?;
    namespace.set_permission(&path, mode)
}

fn set_owner(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let path = cursor.utf8()?;
    let user = cursor.utf8()?;
    let group = cursor.utf8()?;
    cursor.finish()?;
    namespace.set_owner(
        &path,
        if user.is_empty() {
            None
        } else {
            Some(user.as_str())
        },
        if group.is_empty() {
            None
        } else {
            Some(group.as_str())
        },
    )
}

fn times(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let path = cursor.utf8()?;
    let mtime = cursor.u64()? as i64;
    let atime = cursor.u64()? as i64;
    cursor.finish()?;
    namespace.set_times(&path, mtime, atime)
}

fn set_genstamp_v1(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let stamp = wire::non_negative_long(cursor.u64()?, "generation stamp")?;
    cursor.finish()?;
    namespace.set_genstamp_v1(stamp);
    Ok(())
}

fn set_genstamp_v2(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let stamp = wire::non_negative_long(cursor.u64()?, "generation stamp")?;
    cursor.finish()?;
    namespace.set_genstamp_v2(stamp);
    Ok(())
}

fn allocate_block_id(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let id = wire::block_id_long(cursor.u64()?)?;
    cursor.finish()?;
    namespace.allocate_block_id(id)
}

fn set_quota(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let path = cursor.utf8()?;
    let ns_quota = cursor.u64()? as i64;
    let ds_quota = cursor.u64()? as i64;
    cursor.finish()?;
    namespace.set_quota(&path, ns_quota, ds_quota)
}

fn set_ns_quota(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let path = cursor.utf8()?;
    let ns_quota = cursor.u64()? as i64;
    cursor.finish()?;
    namespace.set_ns_quota(&path, ns_quota)
}

fn clear_ns_quota(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let path = cursor.utf8()?;
    cursor.finish()?;
    namespace.clear_ns_quota(&path)
}

fn symlink(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let inode_id = wire::positive_long(cursor.u64()?, "inode id")?;
    let path = cursor.utf8()?;
    let target = cursor.utf8()?;
    let mtime = wire::non_negative_long(cursor.u64()?, "mtime")?;
    let atime = wire::non_negative_long(cursor.u64()?, "atime")?;
    let (user, group, mode) = cursor.permission()?;
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.symlink(Symlink {
        inode_id,
        path,
        target,
        mtime,
        atime,
        user,
        group,
        mode,
    })
}

fn concat(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let target = cursor.utf8()?;
    let count = cursor.u32()?;
    if count > 1024 {
        return Err(HdfsError::Protocol(format!("concat has {count} sources")));
    }
    let mut sources = Vec::new();
    for _ in 0..count {
        sources.push(cursor.utf8()?);
    }
    let timestamp = wire::non_negative_long(cursor.u64()?, "mtime")?;
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.concat(&target, &sources, timestamp)
}

fn truncate(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let path = cursor.utf8()?;
    let client = cursor.utf8()?;
    let machine = cursor.utf8()?;
    let new_length = wire::non_negative_long(cursor.u64()?, "length")?;
    let mtime = wire::non_negative_long(cursor.u64()?, "mtime")?;
    let blocks = cursor.compact_blocks()?;
    cursor.finish()?;
    let recovery = match blocks.as_slice() {
        [] => None,
        [block] => Some(block.clone()),
        _ => {
            return Err(HdfsError::Protocol(
                "truncate carries more than one block".into(),
            ));
        }
    };
    namespace.truncate(&path, new_length, mtime, &client, &machine, recovery)
}

fn reassign_lease(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let lease_holder = cursor.utf8()?;
    let path = cursor.utf8()?;
    let new_holder = cursor.utf8()?;
    cursor.finish()?;
    namespace.reassign_lease(&path, &lease_holder, &new_holder)
}

fn set_quota_by_storage_type(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let path = cursor.utf8()?;
    let storage_type = cursor.u32()?;
    let ds_quota = cursor.u64()? as i64;
    cursor.finish()?;
    namespace.set_quota_by_storage_type(&path, storage_type, ds_quota)
}

fn rolling_upgrade_start(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let time = wire::non_negative_long(cursor.u64()?, "rolling upgrade start")?;
    cursor.finish()?;
    namespace.start_rolling_upgrade(time);
    Ok(())
}

fn rolling_upgrade_finalize(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let time = wire::non_negative_long(cursor.u64()?, "rolling upgrade finalize")?;
    cursor.finish()?;
    namespace.finalize_rolling_upgrade(time);
    Ok(())
}

fn read_cache_directive(cursor: &mut Cursor<'_>) -> Result<CacheDirective, HdfsError> {
    let id = cursor.u64()? as i64;
    let flags = cursor.u32()?;
    if flags & !0xF != 0 {
        return Err(HdfsError::Protocol(format!(
            "cache directive flags {flags:#x} are unknown"
        )));
    }
    let path = if flags & 0x1 != 0 {
        Some(cursor.utf8()?)
    } else {
        None
    };
    let replication = if flags & 0x2 != 0 {
        Some(cursor.u16()?)
    } else {
        None
    };
    let pool = if flags & 0x4 != 0 {
        Some(cursor.utf8()?)
    } else {
        None
    };
    let expiration = if flags & 0x8 != 0 {
        Some(cursor.u64()? as i64)
    } else {
        None
    };
    Ok(CacheDirective {
        id,
        path,
        replication,
        pool,
        expiration,
    })
}

fn add_cache_directive(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let directive = read_cache_directive(&mut cursor)?;
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.add_cache_directive(directive)
}

fn modify_cache_directive(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let directive = read_cache_directive(&mut cursor)?;
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.modify_cache_directive(directive)
}

fn remove_cache_directive(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let id = cursor.u64()? as i64;
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.remove_cache_directive(id)
}

fn read_cache_pool(cursor: &mut Cursor<'_>) -> Result<CachePool, HdfsError> {
    let name = cursor.utf8()?;
    let flags = cursor.u32()?;
    if flags & !0x3F != 0 {
        return Err(HdfsError::Protocol(format!(
            "cache pool flags {flags:#x} are unknown"
        )));
    }
    let owner = if flags & 0x1 != 0 {
        Some(cursor.utf8()?)
    } else {
        None
    };
    let group = if flags & 0x2 != 0 {
        Some(cursor.utf8()?)
    } else {
        None
    };
    let mode = if flags & 0x4 != 0 {
        Some(cursor.u16()? & 0o1777)
    } else {
        None
    };
    let limit = if flags & 0x8 != 0 {
        Some(cursor.u64()? as i64)
    } else {
        None
    };
    let max_relative_expiry_ms = if flags & 0x10 != 0 {
        Some(cursor.u64()? as i64)
    } else {
        None
    };
    let default_replication = if flags & 0x20 != 0 {
        Some(cursor.u16()?)
    } else {
        None
    };
    Ok(CachePool {
        name,
        owner,
        group,
        mode,
        limit,
        max_relative_expiry_ms,
        default_replication,
    })
}

fn add_cache_pool(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let pool = read_cache_pool(&mut cursor)?;
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.add_cache_pool(pool)
}

fn modify_cache_pool(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let pool = read_cache_pool(&mut cursor)?;
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.modify_cache_pool(pool)
}

fn remove_cache_pool(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let name = cursor.utf8()?;
    cursor.skip_rpc()?;
    cursor.finish()?;
    namespace.remove_cache_pool(&name)
}

fn invalid_opcode(code: u8) -> Result<(), HdfsError> {
    let name = match code {
        OP_DATANODE_ADD => "OP_DATANODE_ADD",
        OP_DATANODE_REMOVE => "OP_DATANODE_REMOVE",
        _ => "unknown",
    };
    Err(HdfsError::Protocol(format!("Read invalid opcode {name}")))
}

fn set_storage_policy(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    let path = cursor.utf8()?;
    let policy = u32::from(cursor.u8()?);
    cursor.finish()?;
    namespace.set_storage_policy(&path, policy)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIVE_OPS: &[u8] = include_bytes!("../fixtures/live-ops.edits");
    const START_ONLY: &[u8] = include_bytes!("../fixtures/start-only.edits");
    const MARKERS_42: &[u8] = include_bytes!("../fixtures/markers-42.edits");
    const PADDED_1MB: &[u8] = include_bytes!("../fixtures/padded-1mb.edits");
    const LIVE_OEV: &str = include_str!("../fixtures/live-ops.xml");
    const CLIENT_OPS: &[u8] = include_bytes!("../fixtures/client-ops.edits");
    const CLIENT_OEV: &str = include_str!("../fixtures/client-ops.xml");
    const POLICY_CONCAT: &[u8] = include_bytes!("../fixtures/policy-concat.edits");
    const POLICY_OEV: &str = include_str!("../fixtures/policy-concat.xml");
    const REST_OPS: &[u8] = include_bytes!("../fixtures/rest-ops.edits");
    const REST_OEV: &str = include_str!("../fixtures/rest-ops.xml");
    const INVALID_TAIL: &[u8] = include_bytes!("../fixtures/invalid-tail.edits");
    const INVALID_OEV: &str = include_str!("../fixtures/invalid-tail.xml");
    const DATANODE_ADD: &[u8] = include_bytes!("../fixtures/datanode-add.edits");
    const DATANODE_ADD_MSG: &str = include_str!("../fixtures/datanode-add.refused");
    const DATANODE_REMOVE: &[u8] = include_bytes!("../fixtures/datanode-remove.edits");
    const DATANODE_REMOVE_MSG: &str = include_str!("../fixtures/datanode-remove.refused");
    const DEPRECATED_WRITES: &str = include_str!("../fixtures/deprecated-writes.txt");

    /// Hadoop 3.5.0 `FSEditLogOp.Writer` bytes for the 13 opcodes in the live journal.
    #[test]
    fn java_bytes_for_the_live_opcodes_replay() {
        let frames = hdfs_journalnode::read_frames(LIVE_OPS).unwrap();
        let codes: Vec<u8> = frames.iter().map(|frame| frame.code).collect();
        assert_eq!(codes, vec![24, 3, 0, 32, 31, 33, 25, 9, 1, 4, 13, 2, 23]);
        let oev_codes = oev_opcodes(LIVE_OEV);
        assert_eq!(
            oev_codes,
            vec![
                "OP_START_LOG_SEGMENT",
                "OP_MKDIR",
                "OP_ADD",
                "OP_ALLOCATE_BLOCK_ID",
                "OP_SET_GENSTAMP_V2",
                "OP_ADD_BLOCK",
                "OP_UPDATE_BLOCKS",
                "OP_CLOSE",
                "OP_RENAME_OLD",
                "OP_SET_REPLICATION",
                "OP_TIMES",
                "OP_DELETE",
                "OP_END_LOG_SEGMENT",
            ]
        );
        assert_eq!(frames.len(), oev_codes.len());
        let mut namespace = Namespace::new();
        for frame in &frames {
            apply(&mut namespace, frame.code, &frame.body).unwrap();
        }
        assert_eq!(namespace.full_path(16386).unwrap(), "/data");
    }

    /// File operations the Java client logs that were absent from the live journal.
    ///
    /// Bytes come from Hadoop 3.5.0 `FSEditLogOp.Writer`: append, chmod, chown,
    /// symlink, concat, `rename2` (`OP_RENAME`), truncate, and storage policy.
    #[test]
    fn java_bytes_for_client_file_ops_replay() {
        let frames = hdfs_journalnode::read_frames(CLIENT_OPS).unwrap();
        let codes: Vec<u8> = frames.iter().map(|frame| frame.code).collect();
        assert_eq!(
            codes,
            vec![24, 3, 0, 9, 47, 7, 8, 17, 0, 9, 16, 15, 46, 45, 23]
        );
        let oev_codes = oev_opcodes(CLIENT_OEV);
        assert_eq!(
            oev_codes,
            vec![
                "OP_START_LOG_SEGMENT",
                "OP_MKDIR",
                "OP_ADD",
                "OP_CLOSE",
                "OP_APPEND",
                "OP_SET_PERMISSIONS",
                "OP_SET_OWNER",
                "OP_SYMLINK",
                "OP_ADD",
                "OP_CLOSE",
                "OP_CONCAT_DELETE",
                "OP_RENAME",
                "OP_TRUNCATE",
                "OP_SET_STORAGE_POLICY",
                "OP_END_LOG_SEGMENT",
            ]
        );
        assert_eq!(frames.len(), oev_codes.len());
        let mut namespace = Namespace::new();
        for frame in &frames {
            apply(&mut namespace, frame.code, &frame.body).unwrap();
        }
        let file = namespace.node(16401).unwrap();
        assert_eq!(namespace.full_path(16401).unwrap(), "/work/c");
        assert_eq!(file.mode, 0o755);
        assert_eq!(file.user, "bob");
        assert_eq!(file.group, "staff");
        assert_eq!(file.storage_policy, 5);
        assert_eq!(file.client_name.as_deref(), Some("client"));
        assert!(namespace.full_path(16402).is_err());
        let link = namespace.node(16403).unwrap();
        assert_eq!(namespace.full_path(16403).unwrap(), "/work/link");
        assert_eq!(link.target, "/work/a");
    }

    /// Close keeps the policy already on the file. Concat sets both mtimes.
    #[test]
    fn java_bytes_keep_policy_across_close_and_concat_mtime() {
        let frames = hdfs_journalnode::read_frames(POLICY_CONCAT).unwrap();
        let oev_codes = oev_opcodes(POLICY_OEV);
        assert_eq!(
            oev_codes,
            vec![
                "OP_START_LOG_SEGMENT",
                "OP_MKDIR",
                "OP_ADD",
                "OP_CLOSE",
                "OP_SET_STORAGE_POLICY",
                "OP_APPEND",
                "OP_CLOSE",
                "OP_ADD",
                "OP_CLOSE",
                "OP_CONCAT_DELETE",
                "OP_END_LOG_SEGMENT",
            ]
        );
        assert!(oev_codes.iter().all(|code| *code != "OP_TRUNCATE"));
        assert_eq!(frames.len(), oev_codes.len());
        let mut namespace = Namespace::new();
        let mut closes = 0u32;
        for frame in &frames {
            apply(&mut namespace, frame.code, &frame.body).unwrap();
            if frame.code == 9 {
                closes += 1;
                let warm = namespace.node(16501).unwrap();
                if closes == 1 {
                    assert_eq!(warm.storage_policy, 5);
                }
                if closes == 2 {
                    assert_eq!(warm.storage_policy, 7);
                }
            }
            if frame.code == 16 {
                let warm = namespace.node(16501).unwrap();
                assert_eq!(warm.mtime, 1_700_000_200_999);
                assert_eq!(namespace.node(16500).unwrap().mtime, 1_700_000_200_999);
                assert_eq!(warm.storage_policy, 7);
                assert!(namespace.full_path(16502).is_err());
            }
        }
        assert_eq!(closes, 3);
    }

    /// The remaining opcodes, each checked against Hadoop 3.5.0 bytes.
    #[test]
    fn java_bytes_for_the_remaining_opcodes() {
        let frames = hdfs_journalnode::read_frames(REST_OPS).unwrap();
        let oev_codes = oev_opcodes(REST_OEV);
        assert_eq!(
            oev_codes,
            vec![
                "OP_START_LOG_SEGMENT",
                "OP_MKDIR",
                "OP_SET_QUOTA",
                "OP_SET_NS_QUOTA",
                "OP_CLEAR_NS_QUOTA",
                "OP_SET_QUOTA_BY_STORAGETYPE",
                "OP_ADD",
                "OP_REASSIGN_LEASE",
                "OP_SET_GENSTAMP_V1",
                "OP_ADD_CACHE_POOL",
                "OP_ADD_CACHE_DIRECTIVE",
                "OP_MODIFY_CACHE_DIRECTIVE",
                "OP_MODIFY_CACHE_POOL",
                "OP_REMOVE_CACHE_DIRECTIVE",
                "OP_REMOVE_CACHE_POOL",
                "OP_ROLLING_UPGRADE_START",
                "OP_ROLLING_UPGRADE_FINALIZE",
                "OP_END_LOG_SEGMENT",
            ]
        );
        assert_eq!(frames.len(), oev_codes.len());
        // SetNSQuotaOp and ClearNSQuotaOp writeFields throw Deprecated
        // (FSEditLogOp.java:2156 and :2213). Reader still accepts the bodies.
        assert_eq!(
            DEPRECATED_WRITES,
            "opcode 11 writeFields Deprecated\nopcode 12 writeFields Deprecated\n"
        );
        let mut namespace = Namespace::new();
        for (frame, name) in frames.iter().zip(oev_codes.iter()) {
            apply(&mut namespace, frame.code, &frame.body).unwrap();
            match *name {
                "OP_SET_QUOTA" => {
                    let dir = namespace.node(16600).unwrap();
                    assert_eq!(dir.ns_quota, 10);
                    assert_eq!(dir.ds_quota, 20);
                }
                "OP_SET_NS_QUOTA" => {
                    let dir = namespace.node(16600).unwrap();
                    assert_eq!(dir.ns_quota, 7);
                    assert_eq!(dir.ds_quota, 20);
                }
                "OP_CLEAR_NS_QUOTA" => {
                    let dir = namespace.node(16600).unwrap();
                    assert_eq!(dir.ns_quota, -1);
                    assert_eq!(dir.ds_quota, 20);
                }
                "OP_SET_QUOTA_BY_STORAGETYPE" => {
                    assert_eq!(namespace.node(16600).unwrap().type_quotas, vec![(1, 30)]);
                }
                "OP_REASSIGN_LEASE" => {
                    assert_eq!(
                        namespace.node(16601).unwrap().client_name.as_deref(),
                        Some("bob")
                    );
                }
                "OP_SET_GENSTAMP_V1" => assert_eq!(namespace.genstamp_v1, 4000),
                "OP_ADD_CACHE_POOL" => {
                    let pool = namespace.cache_pools.get("pool").unwrap();
                    assert_eq!(pool.owner.as_deref(), Some("alice"));
                    assert_eq!(pool.group.as_deref(), Some("staff"));
                    assert_eq!(pool.mode, Some(0o755));
                    assert_eq!(pool.limit, Some(1000));
                }
                "OP_ADD_CACHE_DIRECTIVE" => {
                    let directive = namespace.cache_directives.get(&1).unwrap();
                    assert_eq!(directive.path.as_deref(), Some("/q/open"));
                    assert_eq!(directive.replication, Some(1));
                    assert_eq!(directive.pool.as_deref(), Some("pool"));
                    assert_eq!(directive.expiration, Some(1_700_000_300_000));
                }
                "OP_MODIFY_CACHE_DIRECTIVE" => {
                    let directive = namespace.cache_directives.get(&1).unwrap();
                    assert_eq!(directive.replication, Some(2));
                    assert_eq!(directive.path.as_deref(), Some("/q/open"));
                }
                "OP_MODIFY_CACHE_POOL" => {
                    assert_eq!(namespace.cache_pools.get("pool").unwrap().limit, Some(50));
                }
                "OP_REMOVE_CACHE_DIRECTIVE" => {
                    assert!(namespace.cache_directives.is_empty());
                }
                "OP_REMOVE_CACHE_POOL" => assert!(namespace.cache_pools.is_empty()),
                "OP_ROLLING_UPGRADE_START" => {
                    assert_eq!(namespace.rolling_upgrade_start, Some(1_700_000_400_000));
                }
                "OP_ROLLING_UPGRADE_FINALIZE" => {
                    assert_eq!(namespace.rolling_upgrade_start, None);
                    assert_eq!(namespace.rolling_upgrade_finalize, Some(1_700_000_400_001));
                }
                _ => {}
            }
        }
    }

    /// Removing a pool deletes its directives. The fixture's own
    /// `OP_REMOVE_CACHE_DIRECTIVE` is not applied.
    #[test]
    fn remove_cache_pool_drops_directives_that_are_still_in_the_log() {
        let frames = hdfs_journalnode::read_frames(REST_OPS).unwrap();
        let mut namespace = Namespace::new();
        let mut saw_directive = false;
        for frame in &frames {
            if frame.code == 35 {
                continue;
            }
            apply(&mut namespace, frame.code, &frame.body).unwrap();
            if frame.code == 34 {
                saw_directive = true;
                assert!(namespace.cache_directives.contains_key(&1));
            }
        }
        assert!(saw_directive);
        assert!(namespace.cache_pools.is_empty());
        assert!(namespace.cache_directives.is_empty());
    }

    /// `OP_DATANODE_ADD` and `OP_DATANODE_REMOVE` have no class.
    /// `FSEditLogOp.Reader.decodeOp` throws at line 5203. `OP_INVALID` is the
    /// 0xff terminator at line 5238, not a record.
    #[test]
    fn java_refuses_datanode_ops_and_stops_at_invalid() {
        assert_eq!(DATANODE_ADD_MSG, "Read invalid opcode OP_DATANODE_ADD");
        assert_eq!(
            DATANODE_REMOVE_MSG,
            "Read invalid opcode OP_DATANODE_REMOVE"
        );
        for (bytes, code) in [(DATANODE_ADD, 5u8), (DATANODE_REMOVE, 6u8)] {
            let frames = hdfs_journalnode::read_frames(bytes).unwrap();
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].code, code);
            let err = apply(&mut Namespace::new(), frames[0].code, &frames[0].body).unwrap_err();
            assert!(err.to_string().contains("Read invalid opcode"), "{err}");
        }
        let frames = hdfs_journalnode::read_frames(INVALID_TAIL).unwrap();
        assert_eq!(oev_opcodes(INVALID_OEV), vec!["OP_START_LOG_SEGMENT"]);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].code, OP_START_LOG_SEGMENT);
        assert!(INVALID_TAIL.ends_with(&[0xff]));
        let err = apply(&mut Namespace::new(), 0xff, &[]).unwrap_err();
        assert!(err.to_string().contains("OP_INVALID"), "{err}");
    }

    #[test]
    fn replay_accepts_the_live_segment_shapes() {
        assert_eq!(START_ONLY.len(), 25);
        let start = hdfs_journalnode::read_frames(START_ONLY).unwrap();
        assert_eq!(start.len(), 1);
        assert_eq!(start[0].code, OP_START_LOG_SEGMENT);
        assert_eq!(start[0].txid, 430);

        assert_eq!(MARKERS_42.len(), 42);
        let markers = hdfs_journalnode::read_frames(MARKERS_42).unwrap();
        assert_eq!(
            markers
                .iter()
                .map(|frame| (frame.code, frame.txid))
                .collect::<Vec<_>>(),
            vec![(OP_START_LOG_SEGMENT, 430), (OP_END_LOG_SEGMENT, 431)]
        );

        assert_eq!(PADDED_1MB.len(), 1024 * 1024);
        assert!(PADDED_1MB.ends_with(&[0xff]));
        let padded = hdfs_journalnode::read_frames(PADDED_1MB).unwrap();
        assert_eq!(padded.len(), 2);
        assert_eq!(padded[0].code, OP_START_LOG_SEGMENT);
        assert_eq!(padded[1].code, OP_END_LOG_SEGMENT);
    }

    #[test]
    fn ec_policy_edits_roundtrip_and_unknown_opcode_refuses() {
        let mut namespace = Namespace::new();
        let enable_body = crate::erasure_coding::encode_policy_name_edit("RS-3-2-1024k");
        apply(
            &mut namespace,
            OP_ENABLE_ERASURE_CODING_POLICY,
            &enable_body,
        )
        .unwrap();
        assert!(crate::erasure_coding::get_enabled_by_name(&namespace, "RS-3-2-1024k").is_ok());
        let disable_body = crate::erasure_coding::encode_policy_name_edit("RS-3-2-1024k");
        apply(
            &mut namespace,
            OP_DISABLE_ERASURE_CODING_POLICY,
            &disable_body,
        )
        .unwrap();
        assert!(crate::erasure_coding::get_enabled_by_name(&namespace, "RS-3-2-1024k").is_err());
        let err = apply(&mut namespace, 250, &[]).unwrap_err();
        assert!(err.to_string().contains("opcode 250"), "{err}");
    }

    fn oev_opcodes(xml: &str) -> Vec<&str> {
        xml.split("<OPCODE>")
            .skip(1)
            .filter_map(|part| part.split("</OPCODE>").next())
            .collect()
    }
}
