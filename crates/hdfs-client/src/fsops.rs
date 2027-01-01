use std::io::{Read, Write};

use hdfs_proto::vendor::hadoop::hdfs::{
    AclEntryProto, AclStatusProto, AllowSnapshotRequestProto, AllowSnapshotResponseProto,
    AppendRequestProto, AppendResponseProto, CheckAccessRequestProto, CheckAccessResponseProto,
    ConcatRequestProto, ConcatResponseProto, CreateRequestProto, CreateResponseProto,
    CreateSnapshotRequestProto, CreateSnapshotResponseProto, DeleteSnapshotRequestProto,
    DeleteSnapshotResponseProto, DisallowSnapshotRequestProto, DisallowSnapshotResponseProto,
    GetAclStatusRequestProto, GetAclStatusResponseProto, GetContentSummaryRequestProto,
    GetContentSummaryResponseProto, GetFsStatsResponseProto, GetFsStatusRequestProto,
    GetQuotaUsageRequestProto, GetQuotaUsageResponseProto,
    GetSnapshotDiffReportListingRequestProto, GetSnapshotDiffReportListingResponseProto,
    GetSnapshotDiffReportRequestProto, GetSnapshotDiffReportResponseProto,
    GetSnapshotListingRequestProto, GetSnapshotListingResponseProto,
    GetSnapshottableDirListingRequestProto, GetSnapshottableDirListingResponseProto,
    GetXAttrsRequestProto, GetXAttrsResponseProto, ListXAttrsRequestProto, ListXAttrsResponseProto,
    ModifyAclEntriesRequestProto, ModifyAclEntriesResponseProto, RemoveAclEntriesRequestProto,
    RemoveAclEntriesResponseProto, RemoveAclRequestProto, RemoveAclResponseProto,
    RemoveDefaultAclRequestProto, RemoveDefaultAclResponseProto, RemoveXAttrRequestProto,
    RemoveXAttrResponseProto, Rename2RequestProto, Rename2ResponseProto, RenameRequestProto,
    RenameResponseProto, RenameSnapshotRequestProto, RenameSnapshotResponseProto,
    SetAclRequestProto, SetAclResponseProto, SetOwnerRequestProto, SetOwnerResponseProto,
    SetPermissionRequestProto, SetPermissionResponseProto, SetTimesRequestProto,
    SetTimesResponseProto, SetXAttrRequestProto, SetXAttrResponseProto,
    SnapshotDiffReportCursorProto, SnapshotDiffReportListingProto, SnapshotDiffReportProto,
    SnapshotListingProto, SnapshottableDirectoryListingProto, TruncateRequestProto,
    TruncateResponseProto, XAttrProto,
};
use hdfs_proto::{HdfsError, INodeKind};

use crate::blocks::{fit, BlockLoc, Blocks};
use crate::dfs::{
    add_block, block_loc, complete, entry_at, file_info, perm, prepare, server_defaults, Entry,
    CREATE_FLAG, FILE_PERM, NEW_BLOCK_FLAG, OVERWRITE_FLAG,
};
use crate::rpc::{request, Names, Rpc};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContentSummary {
    pub length: u64,
    pub file_count: u64,
    pub directory_count: u64,
    pub quota: u64,
    pub space_consumed: u64,
    pub space_quota: u64,
    pub snapshot_length: u64,
    pub snapshot_file_count: u64,
    pub snapshot_directory_count: u64,
    pub snapshot_space_consumed: u64,
}

pub fn file_stat<R: Rpc>(names: &mut Names<'_, R>, raw: &str) -> Result<Entry, HdfsError> {
    let path = prepare(names, raw)?;
    let status = file_info(names, &path)?;
    entry_at(&path, &status)
}

pub fn rename<R: Rpc>(
    names: &mut Names<'_, R>,
    src: &str,
    dst: &str,
    overwrite: bool,
) -> Result<(), HdfsError> {
    let src = prepare(names, src)?;
    let dst = prepare(names, dst)?;
    if overwrite {
        let _: Rename2ResponseProto = request(
            names,
            "rename2",
            &Rename2RequestProto {
                src,
                dst,
                overwrite_dest: true,
                move_to_trash: Some(false),
            },
        )?;
        return Ok(());
    }
    let response: RenameResponseProto = request(
        names,
        "rename",
        &RenameRequestProto {
            src: src.clone(),
            dst: dst.clone(),
        },
    )?;
    if response.result {
        Ok(())
    } else {
        Err(HdfsError::Protocol(format!("rename {src} to {dst} failed")))
    }
}

pub fn set_permission<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    mode: u32,
) -> Result<(), HdfsError> {
    let path = prepare(names, raw)?;
    let _: SetPermissionResponseProto = request(
        names,
        "setPermission",
        &SetPermissionRequestProto {
            src: path,
            permission: perm(mode),
        },
    )?;
    Ok(())
}

pub fn set_owner<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    owner: Option<&str>,
    group: Option<&str>,
) -> Result<(), HdfsError> {
    let path = prepare(names, raw)?;
    let _: SetOwnerResponseProto = request(
        names,
        "setOwner",
        &SetOwnerRequestProto {
            src: path,
            username: owner.map(ToOwned::to_owned),
            groupname: group.map(ToOwned::to_owned),
        },
    )?;
    Ok(())
}

pub fn set_times<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    mtime: i64,
    atime: i64,
) -> Result<(), HdfsError> {
    let path = prepare(names, raw)?;
    let _: SetTimesResponseProto = request(
        names,
        "setTimes",
        &SetTimesRequestProto {
            src: path,
            mtime: mtime as u64,
            atime: atime as u64,
        },
    )?;
    Ok(())
}

pub fn check_access<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    mode: i32,
) -> Result<(), HdfsError> {
    let path = prepare(names, raw)?;
    let _: CheckAccessResponseProto = request(
        names,
        "checkAccess",
        &CheckAccessRequestProto { path, mode },
    )?;
    Ok(())
}

pub fn get_acl_status<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
) -> Result<AclStatusProto, HdfsError> {
    let path = prepare(names, raw)?;
    let response: GetAclStatusResponseProto = request(
        names,
        "getAclStatus",
        &GetAclStatusRequestProto { src: path },
    )?;
    Ok(response.result)
}

pub fn modify_acl_entries<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    acl_spec: Vec<AclEntryProto>,
) -> Result<(), HdfsError> {
    let path = prepare(names, raw)?;
    let _: ModifyAclEntriesResponseProto = request(
        names,
        "modifyAclEntries",
        &ModifyAclEntriesRequestProto {
            src: path,
            acl_spec,
        },
    )?;
    Ok(())
}

pub fn remove_acl_entries<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    acl_spec: Vec<AclEntryProto>,
) -> Result<(), HdfsError> {
    let path = prepare(names, raw)?;
    let _: RemoveAclEntriesResponseProto = request(
        names,
        "removeAclEntries",
        &RemoveAclEntriesRequestProto {
            src: path,
            acl_spec,
        },
    )?;
    Ok(())
}

pub fn remove_default_acl<R: Rpc>(names: &mut Names<'_, R>, raw: &str) -> Result<(), HdfsError> {
    let path = prepare(names, raw)?;
    let _: RemoveDefaultAclResponseProto = request(
        names,
        "removeDefaultAcl",
        &RemoveDefaultAclRequestProto { src: path },
    )?;
    Ok(())
}

pub fn remove_acl<R: Rpc>(names: &mut Names<'_, R>, raw: &str) -> Result<(), HdfsError> {
    let path = prepare(names, raw)?;
    let _: RemoveAclResponseProto =
        request(names, "removeAcl", &RemoveAclRequestProto { src: path })?;
    Ok(())
}

pub fn set_acl<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    acl_spec: Vec<AclEntryProto>,
) -> Result<(), HdfsError> {
    let path = prepare(names, raw)?;
    let _: SetAclResponseProto = request(
        names,
        "setAcl",
        &SetAclRequestProto {
            src: path,
            acl_spec,
        },
    )?;
    Ok(())
}

pub fn set_xattr<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    x_attr: XAttrProto,
    flag: u32,
) -> Result<(), HdfsError> {
    let path = prepare(names, raw)?;
    let _: SetXAttrResponseProto = request(
        names,
        "setXAttr",
        &SetXAttrRequestProto {
            src: path,
            x_attr: Some(x_attr),
            flag: Some(flag),
        },
    )?;
    Ok(())
}

pub fn get_xattrs<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    x_attrs: Vec<XAttrProto>,
) -> Result<Vec<XAttrProto>, HdfsError> {
    let path = prepare(names, raw)?;
    let response: GetXAttrsResponseProto = request(
        names,
        "getXAttrs",
        &GetXAttrsRequestProto { src: path, x_attrs },
    )?;
    Ok(response.x_attrs)
}

pub fn list_xattrs<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
) -> Result<Vec<XAttrProto>, HdfsError> {
    let path = prepare(names, raw)?;
    let response: ListXAttrsResponseProto =
        request(names, "listXAttrs", &ListXAttrsRequestProto { src: path })?;
    Ok(response.x_attrs)
}

pub fn remove_xattr<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    x_attr: XAttrProto,
) -> Result<(), HdfsError> {
    let path = prepare(names, raw)?;
    let _: RemoveXAttrResponseProto = request(
        names,
        "removeXAttr",
        &RemoveXAttrRequestProto {
            src: path,
            x_attr: Some(x_attr),
        },
    )?;
    Ok(())
}

pub fn content_summary<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
) -> Result<ContentSummary, HdfsError> {
    let path = prepare(names, raw)?;
    let response: GetContentSummaryResponseProto = request(
        names,
        "getContentSummary",
        &GetContentSummaryRequestProto { path },
    )?;
    let summary = response.summary;
    Ok(ContentSummary {
        length: summary.length,
        file_count: summary.file_count,
        directory_count: summary.directory_count,
        quota: summary.quota,
        space_consumed: summary.space_consumed,
        space_quota: summary.space_quota,
        snapshot_length: summary.snapshot_length.unwrap_or(0),
        snapshot_file_count: summary.snapshot_file_count.unwrap_or(0),
        snapshot_directory_count: summary.snapshot_directory_count.unwrap_or(0),
        snapshot_space_consumed: summary.snapshot_space_consumed.unwrap_or(0),
    })
}

pub fn allow_snapshot<R: Rpc>(names: &mut Names<'_, R>, raw: &str) -> Result<(), HdfsError> {
    let snapshot_root = prepare(names, raw)?;
    let _: AllowSnapshotResponseProto = request(
        names,
        "allowSnapshot",
        &AllowSnapshotRequestProto { snapshot_root },
    )?;
    Ok(())
}

pub fn disallow_snapshot<R: Rpc>(names: &mut Names<'_, R>, raw: &str) -> Result<(), HdfsError> {
    let snapshot_root = prepare(names, raw)?;
    let _: DisallowSnapshotResponseProto = request(
        names,
        "disallowSnapshot",
        &DisallowSnapshotRequestProto { snapshot_root },
    )?;
    Ok(())
}

pub fn create_snapshot<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    snapshot_name: Option<&str>,
) -> Result<String, HdfsError> {
    let snapshot_root = prepare(names, raw)?;
    let response: CreateSnapshotResponseProto = request(
        names,
        "createSnapshot",
        &CreateSnapshotRequestProto {
            snapshot_root,
            snapshot_name: snapshot_name.map(str::to_string),
        },
    )?;
    Ok(response.snapshot_path)
}

pub fn delete_snapshot<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    snapshot_name: &str,
) -> Result<(), HdfsError> {
    let snapshot_root = prepare(names, raw)?;
    let _: DeleteSnapshotResponseProto = request(
        names,
        "deleteSnapshot",
        &DeleteSnapshotRequestProto {
            snapshot_root,
            snapshot_name: snapshot_name.to_string(),
        },
    )?;
    Ok(())
}

pub fn rename_snapshot<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    old_name: &str,
    new_name: &str,
) -> Result<(), HdfsError> {
    let snapshot_root = prepare(names, raw)?;
    let _: RenameSnapshotResponseProto = request(
        names,
        "renameSnapshot",
        &RenameSnapshotRequestProto {
            snapshot_root,
            snapshot_old_name: old_name.to_string(),
            snapshot_new_name: new_name.to_string(),
        },
    )?;
    Ok(())
}

pub fn get_snapshottable_dir_listing<R: Rpc>(
    names: &mut Names<'_, R>,
) -> Result<SnapshottableDirectoryListingProto, HdfsError> {
    let response: GetSnapshottableDirListingResponseProto = request(
        names,
        "getSnapshottableDirListing",
        &GetSnapshottableDirListingRequestProto {},
    )?;
    Ok(response.snapshottable_dir_list.unwrap_or_default())
}

pub fn get_snapshot_listing<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
) -> Result<SnapshotListingProto, HdfsError> {
    let snapshot_root = prepare(names, raw)?;
    let response: GetSnapshotListingResponseProto = request(
        names,
        "getSnapshotListing",
        &GetSnapshotListingRequestProto { snapshot_root },
    )?;
    Ok(response.snapshot_list.unwrap_or_default())
}

pub fn get_snapshot_diff_report<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    from_snapshot: &str,
    to_snapshot: &str,
) -> Result<SnapshotDiffReportProto, HdfsError> {
    let snapshot_root = prepare(names, raw)?;
    let response: GetSnapshotDiffReportResponseProto = request(
        names,
        "getSnapshotDiffReport",
        &GetSnapshotDiffReportRequestProto {
            snapshot_root,
            from_snapshot: from_snapshot.to_string(),
            to_snapshot: to_snapshot.to_string(),
        },
    )?;
    Ok(response.diff_report)
}

pub fn get_snapshot_diff_report_listing<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    from_snapshot: &str,
    to_snapshot: &str,
    cursor: Option<SnapshotDiffReportCursorProto>,
) -> Result<SnapshotDiffReportListingProto, HdfsError> {
    let snapshot_root = prepare(names, raw)?;
    let response: GetSnapshotDiffReportListingResponseProto = request(
        names,
        "getSnapshotDiffReportListing",
        &GetSnapshotDiffReportListingRequestProto {
            snapshot_root,
            from_snapshot: from_snapshot.to_string(),
            to_snapshot: to_snapshot.to_string(),
            cursor,
        },
    )?;
    Ok(response.diff_report)
}

pub fn create_empty<R: Rpc>(names: &mut Names<'_, R>, raw: &str) -> Result<(), HdfsError> {
    let path = prepare(names, raw)?;
    let defaults = server_defaults(names)?;
    let created: CreateResponseProto = request(
        names,
        "create",
        &CreateRequestProto {
            src: path.clone(),
            masked: perm(FILE_PERM),
            client_name: names.client_name.to_string(),
            create_flag: CREATE_FLAG,
            create_parent: false,
            replication: defaults.replication,
            block_size: defaults.block_size,
            crypto_protocol_version: crate::crypto::supported_crypto_protocol_versions(),
            unmasked: None,
            ec_policy_name: None,
            storage_policy: None,
        },
    )?;
    let file_id = created.fs.as_ref().and_then(|status| status.file_id);
    complete(names, &path, file_id, None)
}

pub fn put_bytes<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    remote: &str,
    data: &[u8],
    overwrite: bool,
) -> Result<(), HdfsError> {
    let remote = prepare(names, remote)?;
    let defaults = server_defaults(names)?;
    let flags = if overwrite {
        CREATE_FLAG | OVERWRITE_FLAG
    } else {
        CREATE_FLAG
    };
    let created: CreateResponseProto = request(
        names,
        "create",
        &CreateRequestProto {
            src: remote.clone(),
            masked: perm(FILE_PERM),
            client_name: names.client_name.to_string(),
            create_flag: flags,
            create_parent: false,
            replication: defaults.replication,
            block_size: defaults.block_size,
            crypto_protocol_version: crate::crypto::supported_crypto_protocol_versions(),
            unmasked: None,
            ec_policy_name: None,
            storage_policy: None,
        },
    )?;
    let file_id = created.fs.as_ref().and_then(|status| status.file_id);
    if let Some(ref fei) = created
        .fs
        .as_ref()
        .and_then(|status| status.file_encryption_info.clone())
    {
        if !data.is_empty() {
            let dek = crate::crypto::decrypt_file_key(names, fei)?;
            let mut enc = data.to_vec();
            crate::crypto::aes_ctr_crypt_at_offset(&dek, &fei.iv, 0, &mut enc)?;
            if let Some(ec_policy) = created.fs.as_ref().and_then(|s| s.ec_policy.clone()) {
                return crate::ec::write_striped_file(
                    names,
                    blocks,
                    &remote,
                    file_id,
                    &ec_policy,
                    &enc,
                    defaults.block_size,
                    defaults.bytes_per_checksum,
                );
            }
            return write_new_file(names, blocks, &remote, file_id, &enc, &defaults);
        }
    }
    if let Some(ec_policy) = created.fs.as_ref().and_then(|s| s.ec_policy.clone()) {
        return crate::ec::write_striped_file(
            names,
            blocks,
            &remote,
            file_id,
            &ec_policy,
            data,
            defaults.block_size,
            defaults.bytes_per_checksum,
        );
    }
    write_new_file(names, blocks, &remote, file_id, data, &defaults)
}

pub fn append_bytes<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    remote: &str,
    data: &[u8],
    new_block: bool,
) -> Result<(), HdfsError> {
    let remote = prepare(names, remote)?;
    match file_stat_prepared(names, &remote) {
        Err(HdfsError::NotFound(_)) => {
            if data.is_empty() {
                return create_empty(names, &remote);
            }
            return put_bytes(names, blocks, &remote, data, false);
        }
        Err(err) => return Err(err),
        Ok(status) if status.kind != INodeKind::File => {
            return Err(HdfsError::NotAFile(remote));
        }
        Ok(_) => {}
    }
    let defaults = server_defaults(names)?;
    let response: AppendResponseProto = request(
        names,
        "append",
        &AppendRequestProto {
            src: remote.clone(),
            client_name: names.client_name.to_string(),
            flag: if new_block {
                Some(NEW_BLOCK_FLAG)
            } else {
                None
            },
        },
    )?;
    let file_id = response.stat.as_ref().and_then(|status| status.file_id);
    let existing_len = response.stat.as_ref().map(|s| s.length).unwrap_or(0);
    let fei = match response
        .stat
        .as_ref()
        .and_then(|s| s.file_encryption_info.clone())
    {
        Some(f) => Some(f),
        None => crate::crypto::get_file_encryption_info(names, &remote)?,
    };
    let enc_buf: Option<Vec<u8>> = if let Some(ref fei) = fei {
        if !data.is_empty() {
            let dek = crate::crypto::decrypt_file_key(names, fei)?;
            let mut buf = data.to_vec();
            crate::crypto::aes_ctr_crypt_at_offset(&dek, &fei.iv, existing_len, &mut buf)?;
            Some(buf)
        } else {
            None
        }
    } else {
        None
    };
    let data: &[u8] = enc_buf.as_deref().unwrap_or(data);
    let mut written = 0usize;
    let mut previous = None;
    if let Some(block) = response.block.as_ref() {
        let mut loc = block_loc(block, defaults.bytes_per_checksum)?;
        if !new_block && loc.length < defaults.block_size && written < data.len() {
            let room = defaults.block_size - loc.length;
            let take = room.min((data.len() - written) as u64);
            let take_usize = fit(take)?;
            let chunk = &data[written..written + take_usize];
            blocks.append(&loc, loc.length, chunk)?;
            loc.length = loc
                .length
                .checked_add(take)
                .ok_or_else(|| HdfsError::Protocol("append length overflow".into()))?;
            written += take_usize;
        }
        previous = Some(hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
            pool_id: loc.pool_id,
            block_id: loc.block_id,
            generation_stamp: loc.generation,
            num_bytes: Some(loc.length),
        });
    }
    while written < data.len() {
        let added = add_block(names, &remote, previous.clone(), file_id)?;
        let mut loc = block_loc(&added.block, defaults.bytes_per_checksum)?;
        let remain = (data.len() - written) as u64;
        let chunk_len = defaults.block_size.min(remain);
        let chunk_usize = fit(chunk_len)?;
        loc.length = chunk_len;
        blocks.write(&loc, &data[written..written + chunk_usize])?;
        previous = Some(hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
            pool_id: loc.pool_id,
            block_id: loc.block_id,
            generation_stamp: loc.generation,
            num_bytes: Some(chunk_len),
        });
        written += chunk_usize;
    }
    complete(names, &remote, file_id, previous)
}

pub fn read_range<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    remote: &str,
    offset: u64,
    length: u64,
) -> Result<Vec<u8>, HdfsError> {
    let remote = prepare(names, remote)?;
    let status = file_info(names, &remote)?;
    let entry = entry_at(&remote, &status)?;
    if entry.kind != INodeKind::File {
        return Err(HdfsError::NotAFile(remote));
    }
    if length == 0 {
        return Ok(Vec::new());
    }
    if status.ec_policy.is_some() {
        // Striped groups are not contiguous replicas: decode the file, then slice.
        let mut all = crate::ec::read_striped_file(names, blocks, &remote, entry.length)?;
        if let Some(ref fei) = crate::crypto::get_file_encryption_info(names, &remote)? {
            let dek = crate::crypto::decrypt_file_key(names, fei)?;
            crate::crypto::aes_ctr_crypt_at_offset(&dek, &fei.iv, 0, &mut all)?;
        }
        let start = usize::try_from(offset.min(all.len() as u64)).unwrap_or(all.len());
        let end = usize::try_from(offset.saturating_add(length).min(all.len() as u64))
            .unwrap_or(all.len());
        return Ok(all[start..end.max(start)].to_vec());
    }
    let (locations, open) = crate::dfs::visible_locations_at(names, blocks, &remote, entry.length)?;
    let readable = if open {
        locations
            .last()
            .map(|loc| loc.offset.saturating_add(loc.length))
            .unwrap_or(0)
    } else {
        entry.length
    };
    if offset >= readable {
        return Ok(Vec::new());
    }
    let want = length.min(readable - offset);
    let end = offset
        .checked_add(want)
        .ok_or_else(|| HdfsError::Protocol("read range overflow".into()))?;
    let mut out = Vec::new();
    for loc in locations {
        let loc_end = loc
            .offset
            .checked_add(loc.length)
            .ok_or_else(|| HdfsError::Protocol("block range overflow".into()))?;
        if loc_end <= offset || loc.offset >= end {
            continue;
        }
        let start = offset.max(loc.offset);
        let stop = end.min(loc_end);
        let local = start - loc.offset;
        out.extend(crate::dfs::read_located(
            blocks,
            &loc,
            local,
            stop - start,
            open,
        )?);
    }
    if let Some(ref fei) = crate::crypto::get_file_encryption_info(names, &remote)? {
        let dek = crate::crypto::decrypt_file_key(names, fei)?;
        crate::crypto::aes_ctr_crypt_at_offset(&dek, &fei.iv, offset, &mut out)?;
    }
    Ok(out)
}

fn file_stat_prepared<R: Rpc>(names: &mut Names<'_, R>, path: &str) -> Result<Entry, HdfsError> {
    let status = file_info(names, path)?;
    entry_at(path, &status)
}

fn write_new_file<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    remote: &str,
    file_id: Option<u64>,
    data: &[u8],
    defaults: &crate::dfs::Defaults,
) -> Result<(), HdfsError> {
    if data.is_empty() {
        return complete(names, remote, file_id, None);
    }
    let mut written = 0usize;
    let mut previous = None;
    while written < data.len() {
        let added = add_block(names, remote, previous.clone(), file_id)?;
        let mut loc: BlockLoc = block_loc(&added.block, defaults.bytes_per_checksum)?;
        let remain = (data.len() - written) as u64;
        let chunk_len = defaults.block_size.min(remain);
        let chunk_usize = fit(chunk_len)?;
        loc.length = chunk_len;
        blocks.write(&loc, &data[written..written + chunk_usize])?;
        previous = Some(hdfs_proto::vendor::hadoop::hdfs::ExtendedBlockProto {
            pool_id: loc.pool_id,
            block_id: loc.block_id,
            generation_stamp: loc.generation,
            num_bytes: Some(chunk_len),
        });
        written += chunk_usize;
    }
    complete(names, remote, file_id, previous)
}

/// Read a local file or stdin (`-`) into memory.
pub fn read_local(path: &str) -> Result<Vec<u8>, HdfsError> {
    if path == "-" {
        let mut buf = Vec::new();
        std::io::stdin()
            .read_to_end(&mut buf)
            .map_err(|err| HdfsError::Protocol(format!("cannot read stdin: {err}")))?;
        return Ok(buf);
    }
    let mut file = std::fs::File::open(path)
        .map_err(|err| HdfsError::Protocol(format!("cannot read {path}: {err}")))?;
    let mut buf = Vec::new();
    file.read_to_end(&mut buf)
        .map_err(|err| HdfsError::Protocol(format!("cannot read {path}: {err}")))?;
    Ok(buf)
}

/// Filesystem capacity from `getFsStats`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FsStats {
    pub capacity: u64,
    pub used: u64,
    pub remaining: u64,
}

/// Directory quota and usage from `getQuotaUsage`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QuotaUsage {
    pub file_and_directory_count: u64,
    pub quota: u64,
    pub space_consumed: u64,
    pub space_quota: u64,
}

/// Combined Hadoop file checksum (`MD5-of-0MD5-of-<bpc><crc>`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileChecksum {
    pub algorithm: String,
    pub bytes: Vec<u8>,
}

pub fn fs_stats<R: Rpc>(names: &mut Names<'_, R>) -> Result<FsStats, HdfsError> {
    let stats: GetFsStatsResponseProto = request(names, "getFsStats", &GetFsStatusRequestProto {})?;
    Ok(FsStats {
        capacity: stats.capacity,
        used: stats.used,
        remaining: stats.remaining,
    })
}

pub fn quota_usage<R: Rpc>(names: &mut Names<'_, R>, raw: &str) -> Result<QuotaUsage, HdfsError> {
    let path = prepare(names, raw)?;
    let response: GetQuotaUsageResponseProto =
        request(names, "getQuotaUsage", &GetQuotaUsageRequestProto { path })?;
    Ok(QuotaUsage {
        file_and_directory_count: response.usage.file_and_directory_count,
        quota: response.usage.quota,
        space_consumed: response.usage.space_consumed,
        space_quota: response.usage.space_quota,
    })
}

/// Truncate `path` to `new_length`. Returns true when the NameNode finished
/// immediately; false means block recovery is still running.
pub fn truncate_file<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    new_length: u64,
) -> Result<bool, HdfsError> {
    let path = prepare(names, raw)?;
    let response: TruncateResponseProto = request(
        names,
        "truncate",
        &TruncateRequestProto {
            src: path,
            new_length,
            client_name: names.client_name.to_string(),
        },
    )?;
    Ok(response.result)
}

pub fn concat_files<R: Rpc>(
    names: &mut Names<'_, R>,
    target: &str,
    sources: &[String],
) -> Result<(), HdfsError> {
    let trg = prepare(names, target)?;
    let mut srcs = Vec::with_capacity(sources.len());
    for source in sources {
        srcs.push(prepare(names, source)?);
    }
    let _: ConcatResponseProto = request(names, "concat", &ConcatRequestProto { trg, srcs })?;
    Ok(())
}

/// Combine DataNode block checksums the way Hadoop 3.5.0 `DFSClient` does.
pub fn file_checksum<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    raw: &str,
) -> Result<FileChecksum, HdfsError> {
    file_checksum_with_mode(
        names,
        blocks,
        raw,
        hdfs_proto::file_checksum::ChecksumCombineMode::Md5Md5Crc,
    )
}

pub fn file_checksum_with_mode<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    raw: &str,
    mode: hdfs_proto::file_checksum::ChecksumCombineMode,
) -> Result<FileChecksum, HdfsError> {
    let path = prepare(names, raw)?;
    let status = file_info(names, &path)?;
    compute_checked_file_checksum(names, blocks, &path, &status, mode)
}

/// Same computation for a path already normalized by the caller.
pub fn resolved_file_checksum<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    path: &str,
    mode: hdfs_proto::file_checksum::ChecksumCombineMode,
) -> Result<FileChecksum, HdfsError> {
    let status = file_info(names, path).map_err(|err| match err {
        HdfsError::NotFound(_) => HdfsError::NotFound(format!("File does not exist: {path}")),
        other => other,
    })?;
    compute_checked_file_checksum(names, blocks, path, &status, mode)
}

fn compute_checked_file_checksum<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    path: &str,
    status: &hdfs_proto::vendor::hadoop::hdfs::HdfsFileStatusProto,
    mode: hdfs_proto::file_checksum::ChecksumCombineMode,
) -> Result<FileChecksum, HdfsError> {
    use hdfs_proto::vendor::hadoop::hdfs::{
        GetBlockLocationsRequestProto, GetBlockLocationsResponseProto,
    };
    let entry = entry_at(path, status)?;
    if entry.kind != INodeKind::File {
        return Err(HdfsError::NotAFile(path.to_string()));
    }
    let locations = if entry.length == 0 {
        None
    } else {
        // Preserve the client's checks on encrypted data transfer.
        server_defaults(names)?;
        let response: GetBlockLocationsResponseProto = request(
            names,
            "getBlockLocations",
            &GetBlockLocationsRequestProto {
                src: path.to_string(),
                offset: 0,
                length: entry.length,
            },
        )?;
        if response.locations.is_none() {
            return Err(HdfsError::NotFound(format!("File does not exist: {path}")));
        }
        response.locations
    };
    let result = hdfs_proto::file_checksum::compute_file_checksum(
        path,
        locations.as_ref(),
        mode,
        |block, requested, ec, mode| {
            let c = blocks.file_block_checksum(block, requested, ec, mode)?;
            Ok(hdfs_proto::file_checksum::BlockDigest {
                bytes_per_crc: c.bytes_per_crc,
                crc_per_block: c.crc_per_block,
                digest: c.digest,
                crc_type: c.crc_type,
            })
        },
    )?;
    Ok(FileChecksum {
        algorithm: result.algorithm,
        bytes: result.bytes,
    })
}

/// Write bytes to a local path.
pub fn write_local(path: &str, data: &[u8]) -> Result<(), HdfsError> {
    let mut file = std::fs::File::create(path)
        .map_err(|err| HdfsError::Protocol(format!("cannot write {path}: {err}")))?;
    file.write_all(data)
        .map_err(|err| HdfsError::Protocol(format!("cannot write {path}: {err}")))?;
    Ok(())
}

/// List all configured block storage policies (`getStoragePolicies`).
pub fn get_storage_policies<R: Rpc>(
    names: &mut Names<'_, R>,
) -> Result<Vec<hdfs_proto::vendor::hadoop::hdfs::BlockStoragePolicyProto>, HdfsError> {
    use hdfs_proto::vendor::hadoop::hdfs::{
        GetStoragePoliciesRequestProto, GetStoragePoliciesResponseProto,
    };
    let resp: GetStoragePoliciesResponseProto = request(
        names,
        "getStoragePolicies",
        &GetStoragePoliciesRequestProto {},
    )?;
    Ok(resp.policies)
}

/// Get the effective storage policy of a path (`getStoragePolicy`).
pub fn get_storage_policy<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
) -> Result<hdfs_proto::vendor::hadoop::hdfs::BlockStoragePolicyProto, HdfsError> {
    use hdfs_proto::vendor::hadoop::hdfs::{
        GetStoragePolicyRequestProto, GetStoragePolicyResponseProto,
    };
    let resp: GetStoragePolicyResponseProto = request(
        names,
        "getStoragePolicy",
        &GetStoragePolicyRequestProto {
            path: path.to_string(),
        },
    )?;
    Ok(resp.storage_policy)
}

/// Get the raw (possibly 0 / unspecified) inherited storage policy ID via `getFileInfo`.
/// Matches `StoragePolicyAdmin.GetStoragePolicyCommand` which inspects `HdfsFileStatus.getStoragePolicy()`.
pub fn get_file_storage_policy_id<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
) -> Result<u8, HdfsError> {
    use hdfs_proto::vendor::hadoop::hdfs::{GetFileInfoRequestProto, GetFileInfoResponseProto};
    let resp: GetFileInfoResponseProto = request(
        names,
        "getFileInfo",
        &GetFileInfoRequestProto {
            src: path.to_string(),
        },
    )?;
    let Some(fs) = resp.fs else {
        return Err(HdfsError::NotFound(format!(
            "File/Directory does not exist: {path}"
        )));
    };
    Ok(fs.storage_policy.unwrap_or(0) as u8)
}

/// Set the storage policy on a file or directory (`setStoragePolicy`).
pub fn set_storage_policy<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    policy_name: &str,
) -> Result<(), HdfsError> {
    use hdfs_proto::vendor::hadoop::hdfs::{
        SetStoragePolicyRequestProto, SetStoragePolicyResponseProto,
    };
    let _: SetStoragePolicyResponseProto = request(
        names,
        "setStoragePolicy",
        &SetStoragePolicyRequestProto {
            src: path.to_string(),
            policy_name: policy_name.to_string(),
        },
    )?;
    Ok(())
}

/// Unset the storage policy on a file or directory (`unsetStoragePolicy`).
pub fn unset_storage_policy<R: Rpc>(names: &mut Names<'_, R>, path: &str) -> Result<(), HdfsError> {
    use hdfs_proto::vendor::hadoop::hdfs::{
        UnsetStoragePolicyRequestProto, UnsetStoragePolicyResponseProto,
    };
    let _: UnsetStoragePolicyResponseProto = request(
        names,
        "unsetStoragePolicy",
        &UnsetStoragePolicyRequestProto {
            src: path.to_string(),
        },
    )?;
    Ok(())
}

/// Request the Storage Policy Satisfier to move blocks (`satisfyStoragePolicy`).
pub fn satisfy_storage_policy<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
) -> Result<(), HdfsError> {
    use hdfs_proto::vendor::hadoop::hdfs::{
        SatisfyStoragePolicyRequestProto, SatisfyStoragePolicyResponseProto,
    };
    let _: SatisfyStoragePolicyResponseProto = request(
        names,
        "satisfyStoragePolicy",
        &SatisfyStoragePolicyRequestProto {
            src: path.to_string(),
        },
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc::{Names, Peer, Seq};
    use prost::Message;

    fn names<'a>(peers: &'a mut [Peer<&'a mut Seq>]) -> Names<'a, &'a mut Seq> {
        Names {
            client_name: "hdfs-rs",
            user: "alice",
            nameservice: "ns1",
            open_authority: None,
            direct: None,
            peers,
        }
    }

    #[test]
    fn rename_and_chmod_call_the_supported_namenode_rpcs() {
        let mut seq = Seq::new(|method, request| match method {
            "rename" => {
                let req = RenameRequestProto::decode(request).unwrap();
                assert_eq!(req.src, "/a");
                assert_eq!(req.dst, "/b");
                Ok(RenameResponseProto { result: true }.encode_to_vec())
            }
            "setPermission" => {
                let req = SetPermissionRequestProto::decode(request).unwrap();
                assert_eq!(req.src, "/b");
                assert_eq!(req.permission.perm, 0o600);
                Ok(SetPermissionResponseProto {}.encode_to_vec())
            }
            other => Err(HdfsError::Protocol(other.into())),
        });
        let mut peers = [Peer {
            id: "nn1".into(),
            nameservice: String::new(),
            rpc: &mut seq,
        }];
        {
            let mut client = names(&mut peers);
            rename(&mut client, "/a", "/b", false).unwrap();
            set_permission(&mut client, "/b", 0o600).unwrap();
        }
        assert_eq!(
            seq.calls,
            vec!["rename".to_string(), "setPermission".to_string()]
        );
    }

    #[test]
    fn content_summary_and_owner_use_client_protocol() {
        let mut seq = Seq::new(|method, request| match method {
            "getContentSummary" => {
                let req = GetContentSummaryRequestProto::decode(request).unwrap();
                assert_eq!(req.path, "/data");
                Ok(GetContentSummaryResponseProto {
                    summary: hdfs_proto::vendor::hadoop::hdfs::ContentSummaryProto {
                        length: 9,
                        file_count: 1,
                        directory_count: 1,
                        quota: u64::MAX,
                        space_consumed: 27,
                        space_quota: u64::MAX,
                        type_quota_infos: None,
                        snapshot_length: Some(0),
                        snapshot_file_count: Some(0),
                        snapshot_directory_count: Some(0),
                        snapshot_space_consumed: Some(0),
                        erasure_coding_policy: None,
                    },
                }
                .encode_to_vec())
            }
            "setOwner" => {
                let req = SetOwnerRequestProto::decode(request).unwrap();
                assert_eq!(req.src, "/data");
                assert_eq!(req.username.as_deref(), Some("alice"));
                assert_eq!(req.groupname.as_deref(), Some("staff"));
                Ok(SetOwnerResponseProto {}.encode_to_vec())
            }
            other => Err(HdfsError::Protocol(other.into())),
        });
        let mut peers = [Peer {
            id: "nn1".into(),
            nameservice: String::new(),
            rpc: &mut seq,
        }];
        let mut client = names(&mut peers);
        let summary = content_summary(&mut client, "/data").unwrap();
        assert_eq!(summary.length, 9);
        set_owner(&mut client, "/data", Some("alice"), Some("staff")).unwrap();
    }
}
