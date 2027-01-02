use std::fs::File;
use std::io::{Read, Write};
use std::thread;
use std::time::{Duration, Instant};

#[cfg(test)]
use hdfs_proto::vendor::hadoop::common::TokenProto;
use hdfs_proto::vendor::hadoop::hdfs::{
    hdfs_file_status_proto, AddBlockRequestProto, AddBlockResponseProto, ChecksumTypeProto,
    CompleteRequestProto, CompleteResponseProto, CreateRequestProto, CreateResponseProto,
    DeleteRequestProto, DeleteResponseProto, ExtendedBlockProto, FsPermissionProto,
    GetBlockLocationsRequestProto, GetBlockLocationsResponseProto, GetFileInfoRequestProto,
    GetFileInfoResponseProto, GetListingRequestProto, GetListingResponseProto,
    GetServerDefaultsRequestProto, GetServerDefaultsResponseProto, HdfsFileStatusProto,
    LocatedBlockProto, MkdirsRequestProto, MkdirsResponseProto, SetReplicationRequestProto,
    SetReplicationResponseProto,
};
#[cfg(test)]
use hdfs_proto::vendor::hadoop::hdfs::{DatanodeIdProto, DatanodeInfoProto};
use hdfs_proto::{HdfsError, INodeKind};

use crate::blocks::{BlockLoc, Blocks, DataNode};
use crate::rpc::{bind_authority, request, resolve_path, Names, Rpc};

pub(crate) const CREATE_FLAG: u32 = 0x01;
pub(crate) const OVERWRITE_FLAG: u32 = 0x02;
pub(crate) const NEW_BLOCK_FLAG: u32 = 0x20;
pub(crate) const FILE_PERM: u32 = 0o644;
const DIR_PERM: u32 = 0o755;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub path: String,
    pub kind: INodeKind,
    pub length: u64,
    pub replication: u32,
    pub block_size: u64,
    pub owner: String,
    pub group: String,
    pub permission: u32,
    pub mtime_ms: u64,
    pub atime_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listing {
    pub directory: bool,
    pub entries: Vec<Entry>,
}

pub(crate) struct Defaults {
    pub block_size: u64,
    pub replication: u32,
    pub bytes_per_checksum: u32,
}

pub fn list_status<R: Rpc>(names: &mut Names<'_, R>, path: &str) -> Result<Listing, HdfsError> {
    let path = prepare(names, path)?;
    let mut start_after = Vec::new();
    let mut entries = Vec::new();
    loop {
        let response: GetListingResponseProto = request(
            names,
            "getListing",
            &GetListingRequestProto {
                src: path.clone(),
                start_after: start_after.clone(),
                need_location: false,
            },
        )?;
        let Some(page) = response.dir_list else {
            let status = file_info(names, &path)?;
            return Ok(Listing {
                directory: false,
                entries: vec![entry_at(&path, &status)?],
            });
        };
        if page.partial_listing.is_empty() {
            return Ok(Listing {
                directory: true,
                entries,
            });
        }
        for status in &page.partial_listing {
            entries.push(child_entry(&path, status)?);
        }
        if page.remaining_entries == 0 {
            return Ok(Listing {
                directory: true,
                entries,
            });
        }
        start_after = page
            .partial_listing
            .last()
            .map(|status| status.path.clone())
            .unwrap_or_default();
    }
}

pub fn mkdir<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    create_parent: bool,
) -> Result<(), HdfsError> {
    let path = prepare(names, path)?;
    let response: MkdirsResponseProto = request(
        names,
        "mkdirs",
        &MkdirsRequestProto {
            src: path.clone(),
            masked: perm(DIR_PERM),
            create_parent,
            unmasked: None,
        },
    )?;
    if response.result {
        Ok(())
    } else {
        Err(HdfsError::AlreadyExists(path))
    }
}

pub fn set_replication<R: Rpc>(
    names: &mut Names<'_, R>,
    raw: &str,
    replication: u16,
    wait: bool,
) -> Result<bool, HdfsError> {
    if replication == 0 {
        return Err(HdfsError::InvalidArgument(
            "replication factor must be at least 1".into(),
        ));
    }
    let path = prepare(names, raw)?;
    let response: SetReplicationResponseProto = request(
        names,
        "setReplication",
        &SetReplicationRequestProto {
            src: path.clone(),
            replication: u32::from(replication),
        },
    )?;
    if response.result && wait {
        let started = Instant::now();
        let target = usize::from(replication);
        loop {
            let status = file_info(names, &path)?;
            let locs = locations_at(names, &path, status.length)?;
            if locs.iter().all(|loc| loc.locations.len() >= target) {
                break;
            }
            if started.elapsed() >= Duration::from_secs(60) {
                return Err(HdfsError::Protocol(format!(
                    "timed out waiting for {path} to reach replication {replication}"
                )));
            }
            thread::sleep(Duration::from_millis(250));
        }
    }
    Ok(response.result)
}

pub fn remove<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    recursive: bool,
) -> Result<(), HdfsError> {
    let path = prepare(names, path)?;
    let response: DeleteResponseProto = request(
        names,
        "delete",
        &DeleteRequestProto {
            src: path.clone(),
            recursive,
        },
    )?;
    if response.result {
        Ok(())
    } else {
        Err(HdfsError::NotFound(path))
    }
}

pub fn put<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    local: &str,
    remote: &str,
) -> Result<(), HdfsError> {
    put_with(names, blocks, local, remote, false)
}

pub fn put_with<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    local: &str,
    remote: &str,
    overwrite: bool,
) -> Result<(), HdfsError> {
    let remote = prepare(names, remote)?;
    let data = if local == "-" {
        crate::fsops::read_local("-")?
    } else {
        let mut file = File::open(local)
            .map_err(|err| HdfsError::Protocol(format!("cannot read {local}: {err}")))?;
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)
            .map_err(|err| HdfsError::Protocol(format!("cannot read {local}: {err}")))?;
        buf
    };
    put_bytes_flags(names, blocks, &remote, &data, overwrite)
}

fn put_bytes_flags<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    remote: &str,
    data: &[u8],
    overwrite: bool,
) -> Result<(), HdfsError> {
    let len = u64::try_from(data.len())
        .map_err(|_| HdfsError::Protocol("file length does not fit u64".into()))?;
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
            src: remote.to_string(),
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
    let fei = created
        .fs
        .as_ref()
        .and_then(|status| status.file_encryption_info.clone());
    if len == 0 {
        return complete(names, remote, file_id, None);
    }
    let encrypted_buf: Option<Vec<u8>> = if let Some(ref fei) = fei {
        let dek = crate::crypto::decrypt_file_key(names, fei)?;
        let mut buf = data.to_vec();
        crate::crypto::aes_ctr_crypt_at_offset(&dek, &fei.iv, 0, &mut buf)?;
        Some(buf)
    } else {
        None
    };
    let wire_data: &[u8] = encrypted_buf.as_deref().unwrap_or(data);
    if let Some(ec_policy) = created.fs.as_ref().and_then(|s| s.ec_policy.as_ref()) {
        return crate::ec::write_striped_file(
            names,
            blocks,
            remote,
            file_id,
            ec_policy,
            wire_data,
            defaults.block_size,
            defaults.bytes_per_checksum,
        );
    }
    let mut written = 0u64;
    let mut previous: Option<ExtendedBlockProto> = None;
    while written < len {
        let added = add_block(names, remote, previous.clone(), file_id)?;
        let mut loc = block_loc(&added.block, defaults.bytes_per_checksum)?;
        let chunk = defaults.block_size.min(len - written);
        loc.length = chunk;
        let start = usize::try_from(written)
            .map_err(|_| HdfsError::Protocol("write offset does not fit usize".into()))?;
        let take = usize::try_from(chunk)
            .map_err(|_| HdfsError::Protocol("write length does not fit usize".into()))?;
        blocks.write(&loc, &wire_data[start..start + take])?;
        previous = Some(ExtendedBlockProto {
            pool_id: loc.pool_id,
            block_id: loc.block_id,
            generation_stamp: loc.generation,
            num_bytes: Some(chunk),
        });
        written = written
            .checked_add(chunk)
            .ok_or_else(|| HdfsError::Protocol("file length overflow".into()))?;
    }
    complete(names, remote, file_id, previous)
}

pub fn get<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    remote: &str,
    local: &str,
) -> Result<(), HdfsError> {
    let bytes = read_file(names, blocks, remote)?;
    if local == "-" {
        std::io::stdout()
            .write_all(&bytes)
            .map_err(|err| HdfsError::Protocol(format!("cannot write stdout: {err}")))?;
        return Ok(());
    }
    let mut file = File::create(local)
        .map_err(|err| HdfsError::Protocol(format!("cannot write {local}: {err}")))?;
    file.write_all(&bytes)
        .map_err(|err| HdfsError::Protocol(format!("cannot write {local}: {err}")))?;
    Ok(())
}

pub fn cat<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    remote: &str,
) -> Result<Vec<u8>, HdfsError> {
    read_file(names, blocks, remote)
}

pub fn format_entry(entry: &Entry) -> String {
    let kind = match entry.kind {
        INodeKind::Directory => 'd',
        INodeKind::File => '-',
        INodeKind::Symlink => 'l',
    };
    let mut mode = String::new();
    mode.push(kind);
    for shift in [6u32, 3, 0] {
        let bits = (entry.permission >> shift) & 7;
        mode.push(if bits & 4 != 0 { 'r' } else { '-' });
        mode.push(if bits & 2 != 0 { 'w' } else { '-' });
        mode.push(if bits & 1 != 0 { 'x' } else { '-' });
    }
    let replication = match entry.kind {
        INodeKind::Directory => "-".to_string(),
        INodeKind::File | INodeKind::Symlink => entry.replication.to_string(),
    };
    format!(
        "{mode} {replication} {} {} {} {} {}",
        entry.owner,
        entry.group,
        entry.length,
        utc_minute(entry.mtime_ms),
        entry.path
    )
}

pub fn read_locations<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    length: u64,
) -> Result<Vec<BlockLoc>, HdfsError> {
    let path = prepare(names, path)?;
    locations_at(names, &path, length)
}

pub(crate) fn locations_at<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    length: u64,
) -> Result<Vec<BlockLoc>, HdfsError> {
    let located: GetBlockLocationsResponseProto = request(
        names,
        "getBlockLocations",
        &GetBlockLocationsRequestProto {
            src: path.to_string(),
            offset: 0,
            length,
        },
    )?;
    let Some(locations) = located.locations else {
        return Ok(Vec::new());
    };
    locations
        .blocks
        .iter()
        .map(|block| block_loc(block, 0))
        .collect()
}

/// Resolve the blocks a reader can see, including a block still being written.
pub(crate) fn visible_locations_at<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    path: &str,
    length: u64,
) -> Result<(Vec<BlockLoc>, bool), HdfsError> {
    let fetch =
        |names: &mut Names<'_, R>, length| -> Result<GetBlockLocationsResponseProto, HdfsError> {
            request(
                names,
                "getBlockLocations",
                &GetBlockLocationsRequestProto {
                    src: path.to_string(),
                    offset: 0,
                    length,
                },
            )
        };
    let Some(mut locations) = fetch(names, length)?.locations else {
        return Ok((Vec::new(), false));
    };
    // The NameNode's length can lag behind the DataNode. Fetch the complete
    // list if the initial range omitted any blocks of an open file.
    if locations.under_construction && length != i64::MAX as u64 {
        let covered = match (locations.blocks.last(), locations.last_block.as_ref()) {
            (Some(a), Some(b)) => a.b.block_id == b.b.block_id,
            (None, None) => true,
            _ => false,
        };
        if !covered {
            let Some(full) = fetch(names, i64::MAX as u64)?.locations else {
                return Ok((Vec::new(), false));
            };
            locations = full;
        }
    }
    let mut open = locations.under_construction;
    if !locations.is_last_block_complete {
        if let Some(mut last) = locations.last_block.take() {
            let initial = block_loc(&last, 0)?;
            let visible = blocks.visible_length(&initial)?;
            last.b.num_bytes = Some(visible);
            locations
                .blocks
                .retain(|b| b.b.block_id != last.b.block_id && b.offset < last.offset);
            if visible > 0 {
                locations.blocks.push(last);
            }
            open = true;
        }
    }
    let file_len = locations.file_length;
    let result = locations
        .blocks
        .iter()
        .map(|block| {
            let mut loc = block_loc(block, 0)?;
            if !open && loc.offset.saturating_add(loc.length) > file_len {
                loc.length = file_len.saturating_sub(loc.offset);
            }
            Ok(loc)
        })
        .collect::<Result<Vec<_>, HdfsError>>()?;
    Ok((result, open))
}

pub(crate) fn read_located<B: Blocks>(
    blocks: &mut B,
    loc: &BlockLoc,
    offset: u64,
    length: u64,
    open: bool,
) -> Result<Vec<u8>, HdfsError> {
    if open {
        blocks.read_under_construction(loc, offset, length)
    } else {
        blocks.read(loc, offset, length)
    }
}

fn read_file<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    remote: &str,
) -> Result<Vec<u8>, HdfsError> {
    let remote = prepare(names, remote)?;
    let status = file_info(names, &remote)?;
    let kind = inode_kind(status.file_type)?;
    if kind != INodeKind::File {
        return Err(HdfsError::NotAFile(remote.clone()));
    }
    let mut out = if status.ec_policy.is_some() {
        crate::ec::read_striped_file(names, blocks, &remote, status.length)?
    } else {
        let mut buf = Vec::new();
        let (locations, open) = visible_locations_at(names, blocks, &remote, status.length)?;
        for loc in locations {
            buf.extend(read_located(blocks, &loc, 0, loc.length, open)?);
        }
        buf
    };
    if let Some(ref fei) = status.file_encryption_info {
        let dek = crate::crypto::decrypt_file_key(names, fei)?;
        crate::crypto::aes_ctr_crypt_at_offset(&dek, &fei.iv, 0, &mut out)?;
    }
    Ok(out)
}

/// Length currently readable from a file, including bytes on a DataNode that
/// the NameNode has not recorded yet.
pub fn visible_file_length<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    remote: &str,
) -> Result<u64, HdfsError> {
    let remote = prepare(names, remote)?;
    let status = file_info(names, &remote)?;
    if inode_kind(status.file_type)? != INodeKind::File {
        return Err(HdfsError::NotAFile(remote));
    }
    if status.ec_policy.is_some() {
        // A striped group's visible length is not the length of internal block 0.
        return Ok(status.length);
    }
    let (locations, open) = visible_locations_at(names, blocks, &remote, status.length)?;
    if !open {
        return Ok(status.length);
    }
    Ok(locations
        .last()
        .map(|loc| loc.offset.saturating_add(loc.length))
        .unwrap_or(0))
}

pub(crate) fn server_defaults<R: Rpc>(names: &mut Names<'_, R>) -> Result<Defaults, HdfsError> {
    let response: GetServerDefaultsResponseProto = request(
        names,
        "getServerDefaults",
        &GetServerDefaultsRequestProto {},
    )?;
    let defaults = response.server_defaults;
    if defaults.encrypt_data_transfer.unwrap_or(false)
        && !hdfs_pqe::current_transfer_security().encrypt
    {
        return Err(HdfsError::InvalidArgument(
            "encrypted data transfer requires PQE transfer security on the client".into(),
        ));
    }
    let checksum = defaults
        .checksum_type
        .unwrap_or(ChecksumTypeProto::ChecksumCrc32 as i32);
    if checksum != ChecksumTypeProto::ChecksumCrc32c as i32 {
        return Err(HdfsError::InvalidArgument(
            "data transfer checksum must be CRC32C".into(),
        ));
    }
    if defaults.replication == 0 || defaults.block_size == 0 || defaults.bytes_per_checksum == 0 {
        return Err(HdfsError::Protocol(
            "server defaults omit replication, block size, or checksum size".into(),
        ));
    }
    Ok(Defaults {
        block_size: defaults.block_size,
        replication: defaults.replication,
        bytes_per_checksum: defaults.bytes_per_checksum,
    })
}

pub(crate) fn prepare<R: Rpc>(names: &mut Names<'_, R>, raw: &str) -> Result<String, HdfsError> {
    let resolved = resolve_path(names.user, raw)?;
    bind_authority(names, resolved.authority.as_deref())?;
    Ok(resolved.path)
}

pub(crate) fn add_block<R: Rpc>(
    names: &mut Names<'_, R>,
    src: &str,
    previous: Option<ExtendedBlockProto>,
    file_id: Option<u64>,
) -> Result<AddBlockResponseProto, HdfsError> {
    let mut retries = 5u32;
    let mut delay = 400u64;
    loop {
        match request::<_, AddBlockResponseProto>(
            names,
            "addBlock",
            &AddBlockRequestProto {
                src: src.to_string(),
                client_name: names.client_name.to_string(),
                previous: previous.clone(),
                exclude_nodes: Vec::new(),
                file_id,
                favored_nodes: Vec::new(),
                flags: Vec::new(),
            },
        ) {
            Ok(response) => return Ok(response),
            Err(err) if not_replicated_yet(&err) && retries > 0 => {
                retries -= 1;
                thread::sleep(Duration::from_millis(delay));
                delay = (delay.saturating_mul(2)).min(10_000);
            }
            Err(err) => return Err(err),
        }
    }
}

fn not_replicated_yet(err: &HdfsError) -> bool {
    matches!(err, HdfsError::Remote { class, .. } if class.ends_with("NotReplicatedYetException"))
}

pub(crate) fn complete<R: Rpc>(
    names: &mut Names<'_, R>,
    src: &str,
    file_id: Option<u64>,
    last: Option<ExtendedBlockProto>,
) -> Result<(), HdfsError> {
    let started = Instant::now();
    let mut delay = 400u64;
    loop {
        let response: CompleteResponseProto = request(
            names,
            "complete",
            &CompleteRequestProto {
                src: src.to_string(),
                client_name: names.client_name.to_string(),
                last: last.clone(),
                file_id,
            },
        )?;
        if response.result {
            return Ok(());
        }
        if started.elapsed() >= Duration::from_secs(60) {
            return Err(HdfsError::Protocol(format!(
                "complete {src} returned false"
            )));
        }
        thread::sleep(Duration::from_millis(delay));
        delay = (delay.saturating_mul(2)).min(4_000);
    }
}

pub(crate) fn file_info<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
) -> Result<HdfsFileStatusProto, HdfsError> {
    let response: GetFileInfoResponseProto = request(
        names,
        "getFileInfo",
        &GetFileInfoRequestProto {
            src: path.to_string(),
        },
    )?;
    response
        .fs
        .ok_or_else(|| HdfsError::NotFound(path.to_string()))
}

fn child_entry(parent: &str, status: &HdfsFileStatusProto) -> Result<Entry, HdfsError> {
    let name = String::from_utf8(status.path.clone())
        .map_err(|_| HdfsError::Protocol("listing name is not utf-8".into()))?;
    let path = if parent == "/" {
        format!("/{name}")
    } else {
        format!("{parent}/{name}")
    };
    entry_at(&path, status)
}

pub(crate) fn entry_at(path: &str, status: &HdfsFileStatusProto) -> Result<Entry, HdfsError> {
    Ok(Entry {
        path: path.to_string(),
        kind: inode_kind(status.file_type)?,
        length: status.length,
        replication: status.block_replication.unwrap_or(0),
        block_size: status.blocksize.unwrap_or(0),
        owner: status.owner.clone(),
        group: status.group.clone(),
        permission: status.permission.perm,
        mtime_ms: status.modification_time,
        atime_ms: status.access_time,
    })
}

fn inode_kind(file_type: i32) -> Result<INodeKind, HdfsError> {
    match hdfs_file_status_proto::FileType::try_from(file_type) {
        Ok(hdfs_file_status_proto::FileType::IsDir) => Ok(INodeKind::Directory),
        Ok(hdfs_file_status_proto::FileType::IsFile) => Ok(INodeKind::File),
        Ok(hdfs_file_status_proto::FileType::IsSymlink) => Ok(INodeKind::Symlink),
        Err(_) => Err(HdfsError::Protocol(format!("file type {file_type}"))),
    }
}

pub(crate) fn block_loc(
    block: &LocatedBlockProto,
    bytes_per_checksum: u32,
) -> Result<BlockLoc, HdfsError> {
    let mut locations = Vec::new();
    for node in &block.locs {
        locations.push(DataNode {
            ip: node.id.ip_addr.clone(),
            host: node.id.host_name.clone(),
            uuid: node.id.datanode_uuid.clone(),
            xfer_port: node.id.xfer_port,
            info_port: node.id.info_port,
            ipc_port: node.id.ipc_port,
        });
    }
    Ok(BlockLoc {
        pool_id: block.b.pool_id.clone(),
        block_id: block.b.block_id,
        generation: block.b.generation_stamp,
        offset: block.offset,
        length: block.b.num_bytes.unwrap_or(0),
        bytes_per_checksum,
        locations,
        token: if block.block_token.identifier.is_empty() {
            None
        } else {
            Some(block.block_token.clone())
        },
    })
}

pub(crate) fn perm(bits: u32) -> FsPermissionProto {
    FsPermissionProto { perm: bits }
}

fn utc_minute(ms: u64) -> String {
    let secs = ms / 1000;
    let days = i64::try_from(secs / 86_400).unwrap_or(i64::MAX);
    let tod = secs % 86_400;
    let (year, month, day) = civil_from_days(days);
    let hour = tod / 3_600;
    let minute = (tod % 3_600) / 60;
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}")
}

fn civil_from_days(days: i64) -> (i32, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };
    (year as i32, month as u32, day as u32)
}

#[cfg(test)]
pub(crate) fn empty_token() -> TokenProto {
    TokenProto {
        identifier: Vec::new(),
        password: Vec::new(),
        kind: String::new(),
        service: String::new(),
    }
}

#[cfg(test)]
pub(crate) fn data_node(ip: &str, port: u32) -> DatanodeInfoProto {
    DatanodeInfoProto {
        id: DatanodeIdProto {
            ip_addr: ip.to_string(),
            host_name: ip.to_string(),
            datanode_uuid: "dn".into(),
            xfer_port: port,
            info_port: 9864,
            ipc_port: 9867,
            info_secure_port: None,
        },
        capacity: None,
        dfs_used: None,
        remaining: None,
        block_pool_used: None,
        last_update: None,
        xceiver_count: None,
        location: None,
        non_dfs_used: None,
        admin_state: Some(0),
        cache_capacity: None,
        cache_used: None,
        last_update_monotonic: None,
        upgrade_domain: None,
        last_block_report_time: None,
        last_block_report_monotonic: None,
        num_blocks: None,
        software_version: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blocks::MemoryBlocks;
    use crate::rpc::{Peer, Seq};
    use hdfs_proto::vendor::hadoop::hdfs::FsServerDefaultsProto;
    use prost::Message;
    use std::collections::BTreeMap;
    use std::io::Write;

    struct Node {
        dir: bool,
        replication: u32,
        block_size: u64,
        blocks: Vec<ExtendedBlockProto>,
        file_id: u64,
        permission: u32,
    }

    struct Mem {
        nodes: BTreeMap<String, Node>,
        next_block: u64,
        next_file: u64,
        pub calls: Vec<String>,
        pub created_replication: u32,
        pub location_offset: u64,
        pub location_length: u64,
    }

    impl Mem {
        fn new() -> Self {
            let mut nodes = BTreeMap::new();
            nodes.insert(
                "/".into(),
                Node {
                    dir: true,
                    replication: 0,
                    block_size: 0,
                    blocks: Vec::new(),
                    file_id: 1,
                    permission: DIR_PERM,
                },
            );
            Self {
                nodes,
                next_block: 10,
                next_file: 2,
                calls: Vec::new(),
                created_replication: 0,
                location_offset: 0,
                location_length: 0,
            }
        }

        fn handle(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
            self.calls.push(method.to_string());
            match method {
                "getServerDefaults" => Ok(GetServerDefaultsResponseProto {
                    server_defaults: FsServerDefaultsProto {
                        block_size: 8,
                        bytes_per_checksum: 512,
                        write_packet_size: 65536,
                        replication: 2,
                        file_buffer_size: 4096,
                        encrypt_data_transfer: Some(false),
                        trash_interval: None,
                        checksum_type: Some(ChecksumTypeProto::ChecksumCrc32c as i32),
                        key_provider_uri: None,
                        policy_id: None,
                        snapshot_trash_root_enabled: None,
                    },
                }
                .encode_to_vec()),
                "create" => self.create(request),
                "addBlock" => self.add_block(request),
                "complete" => self.complete(request),
                "getFileInfo" => self.get_file_info(request),
                "getListing" => self.get_listing(request),
                "getBlockLocations" => self.locations(request),
                "mkdirs" => self.mkdirs(request),
                "delete" => self.delete(request),
                "setReplication" => Err(HdfsError::Protocol("setReplication was called".into())),
                other => Err(HdfsError::Protocol(format!("unexpected {other}"))),
            }
        }

        fn create(&mut self, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
            let req = CreateRequestProto::decode(request).unwrap();
            self.created_replication = req.replication;
            if self.nodes.contains_key(&req.src) {
                return Err(HdfsError::Protocol(
                    "org.apache.hadoop.fs.FileAlreadyExistsException".into(),
                ));
            }
            let parent = parent_of(&req.src);
            let Some(dir) = self.nodes.get(&parent) else {
                return Err(HdfsError::Protocol(
                    "org.apache.hadoop.fs.FileNotFoundException".into(),
                ));
            };
            if !dir.dir {
                return Err(HdfsError::Protocol(
                    "org.apache.hadoop.fs.ParentNotDirectoryException".into(),
                ));
            }
            let file_id = self.next_file;
            self.next_file += 1;
            self.nodes.insert(
                req.src.clone(),
                Node {
                    dir: false,
                    replication: req.replication,
                    block_size: req.block_size,
                    blocks: Vec::new(),
                    file_id,
                    permission: req.masked.perm,
                },
            );
            Ok(CreateResponseProto {
                fs: Some(self.status(&req.src)),
            }
            .encode_to_vec())
        }

        fn add_block(&mut self, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
            let req = AddBlockRequestProto::decode(request).unwrap();
            let block_id = self.next_block;
            self.next_block += 1;
            let node = self.nodes.get_mut(&req.src).unwrap();
            if let Some(previous) = &req.previous {
                if let Some(found) = node
                    .blocks
                    .iter_mut()
                    .find(|block| block.block_id == previous.block_id)
                {
                    found.num_bytes = previous.num_bytes;
                }
            }
            let offset = node
                .blocks
                .iter()
                .map(|block| block.num_bytes.unwrap_or(0))
                .sum();
            let block = ExtendedBlockProto {
                pool_id: "BP".into(),
                block_id,
                generation_stamp: 7,
                num_bytes: Some(0),
            };
            node.blocks.push(block.clone());
            Ok(AddBlockResponseProto {
                block: LocatedBlockProto {
                    b: block,
                    offset,
                    locs: vec![data_node("127.0.0.1", 9866)],
                    corrupt: false,
                    block_token: empty_token(),
                    is_cached: Vec::new(),
                    storage_types: Vec::new(),
                    storage_i_ds: Vec::new(),
                    block_indices: None,
                    block_tokens: Vec::new(),
                },
            }
            .encode_to_vec())
        }

        fn complete(&mut self, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
            let req = CompleteRequestProto::decode(request).unwrap();
            if let Some(last) = &req.last {
                let node = self.nodes.get_mut(&req.src).unwrap();
                if let Some(found) = node
                    .blocks
                    .iter_mut()
                    .find(|block| block.block_id == last.block_id)
                {
                    found.num_bytes = last.num_bytes;
                }
            }
            Ok(CompleteResponseProto { result: true }.encode_to_vec())
        }

        fn get_file_info(&self, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
            let req = GetFileInfoRequestProto::decode(request).unwrap();
            Ok(GetFileInfoResponseProto {
                fs: self.nodes.get(&req.src).map(|_| self.status(&req.src)),
            }
            .encode_to_vec())
        }

        fn get_listing(&self, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
            let req = GetListingRequestProto::decode(request).unwrap();
            let Some(node) = self.nodes.get(&req.src) else {
                return Ok(GetListingResponseProto { dir_list: None }.encode_to_vec());
            };
            if !node.dir {
                return Ok(GetListingResponseProto { dir_list: None }.encode_to_vec());
            }
            let mut names: Vec<String> = self
                .nodes
                .keys()
                .filter(|path| parent_of(path) == req.src)
                .cloned()
                .collect();
            names.sort();
            let start = String::from_utf8_lossy(&req.start_after);
            if !req.start_after.is_empty() {
                names.retain(|path| path.rsplit('/').next().unwrap_or("") > start.as_ref());
            }
            let first = names.first().cloned();
            let remaining = u32::try_from(names.len().saturating_sub(1)).unwrap_or(u32::MAX);
            let partial = first
                .map(|path| vec![self.status(&path)])
                .unwrap_or_default();
            Ok(GetListingResponseProto {
                dir_list: Some(hdfs_proto::vendor::hadoop::hdfs::DirectoryListingProto {
                    partial_listing: partial,
                    remaining_entries: remaining,
                }),
            }
            .encode_to_vec())
        }

        fn locations(&mut self, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
            let req = GetBlockLocationsRequestProto::decode(request).unwrap();
            self.location_offset = req.offset;
            self.location_length = req.length;
            let node = self.nodes.get(&req.src).unwrap();
            let mut offset = 0u64;
            let mut blocks = Vec::new();
            for block in &node.blocks {
                let length = block.num_bytes.unwrap_or(0);
                blocks.push(LocatedBlockProto {
                    b: block.clone(),
                    offset,
                    locs: vec![data_node("127.0.0.1", 9866)],
                    corrupt: false,
                    block_token: empty_token(),
                    is_cached: Vec::new(),
                    storage_types: Vec::new(),
                    storage_i_ds: Vec::new(),
                    block_indices: None,
                    block_tokens: Vec::new(),
                });
                offset += length;
            }
            Ok(GetBlockLocationsResponseProto {
                locations: Some(hdfs_proto::vendor::hadoop::hdfs::LocatedBlocksProto {
                    file_length: offset,
                    blocks,
                    under_construction: false,
                    last_block: None,
                    is_last_block_complete: true,
                    file_encryption_info: None,
                    ec_policy: None,
                }),
            }
            .encode_to_vec())
        }

        fn mkdirs(&mut self, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
            let req = MkdirsRequestProto::decode(request).unwrap();
            if !req.create_parent {
                let parent = parent_of(&req.src);
                if !self.nodes.get(&parent).is_some_and(|node| node.dir) {
                    return Ok(MkdirsResponseProto { result: false }.encode_to_vec());
                }
            }
            self.nodes.insert(
                req.src,
                Node {
                    dir: true,
                    replication: 0,
                    block_size: 0,
                    blocks: Vec::new(),
                    file_id: self.next_file,
                    permission: req.masked.perm,
                },
            );
            self.next_file += 1;
            Ok(MkdirsResponseProto { result: true }.encode_to_vec())
        }

        fn delete(&mut self, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
            let req = DeleteRequestProto::decode(request).unwrap();
            if !self.nodes.contains_key(&req.src) {
                return Ok(DeleteResponseProto { result: false }.encode_to_vec());
            }
            let prefix = format!("{}/", req.src.trim_end_matches('/'));
            if req.recursive {
                self.nodes
                    .retain(|path, _| path != &req.src && !path.starts_with(&prefix));
            } else {
                let child = self.nodes.keys().any(|path| parent_of(path) == req.src);
                if child {
                    return Err(HdfsError::DirectoryNotEmpty(req.src));
                }
                self.nodes.remove(&req.src);
            }
            Ok(DeleteResponseProto { result: true }.encode_to_vec())
        }

        fn status(&self, path: &str) -> HdfsFileStatusProto {
            let node = &self.nodes[path];
            let name = path.rsplit('/').next().unwrap_or("").to_string();
            HdfsFileStatusProto {
                file_type: if node.dir {
                    hdfs_file_status_proto::FileType::IsDir as i32
                } else {
                    hdfs_file_status_proto::FileType::IsFile as i32
                },
                path: name.into_bytes(),
                length: node
                    .blocks
                    .iter()
                    .map(|block| block.num_bytes.unwrap_or(0))
                    .sum(),
                permission: perm(node.permission),
                owner: "hdfs".into(),
                group: "supergroup".into(),
                modification_time: 0,
                access_time: 0,
                symlink: None,
                block_replication: Some(node.replication),
                blocksize: Some(node.block_size),
                locations: None,
                file_id: Some(node.file_id),
                children_num: None,
                file_encryption_info: None,
                storage_policy: None,
                ec_policy: None,
                flags: None,
                namespace: None,
            }
        }
    }

    fn parent_of(path: &str) -> String {
        match path.rfind('/') {
            Some(0) => "/".into(),
            Some(index) => path[..index].to_string(),
            None => "/".into(),
        }
    }

    fn open() -> (Seq, MemoryBlocks, std::sync::Arc<std::sync::Mutex<Mem>>) {
        let mem = std::sync::Arc::new(std::sync::Mutex::new(Mem::new()));
        let shared = std::sync::Arc::clone(&mem);
        let seq = Seq::new(move |method, request| shared.lock().unwrap().handle(method, request));
        (seq, MemoryBlocks::default(), mem)
    }

    #[test]
    fn put_get_uses_server_replication_and_u64_lengths() {
        let (mut seq, mut blocks, mem) = open();
        let dir = std::env::temp_dir().join(format!("hdfs-rs-client-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let local = dir.join("in");
        let mut file = File::create(&local).unwrap();
        file.write_all(b"0123456789abcdefghij").unwrap();
        drop(file);
        let client = "hdfs-rs-test";
        {
            let mut names = Names {
                client_name: client,
                user: "hdfs",
                nameservice: "ns1",
                open_authority: None,
                direct: None,
                peers: &mut [Peer {
                    id: "nn1".into(),
                    nameservice: String::new(),
                    rpc: &mut seq,
                }],
            };
            put(&mut names, &mut blocks, local.to_str().unwrap(), "/data").unwrap();
        }
        let calls = seq.calls.clone();
        assert!(calls.contains(&"getServerDefaults".to_string()));
        assert!(calls.contains(&"create".to_string()));
        assert!(calls.contains(&"addBlock".to_string()));
        assert!(calls.contains(&"complete".to_string()));
        assert!(!calls.iter().any(|call| call == "setReplication"));
        let got = {
            let mut names = Names {
                client_name: client,
                user: "hdfs",
                nameservice: "ns1",
                open_authority: None,
                direct: None,
                peers: &mut [Peer {
                    id: "nn1".into(),
                    nameservice: String::new(),
                    rpc: &mut seq,
                }],
            };
            cat(&mut names, &mut blocks, "/data").unwrap()
        };
        assert_eq!(got, b"0123456789abcdefghij");
        let recorded = mem.lock().unwrap();
        assert_eq!(recorded.created_replication, 2);
        assert_eq!(recorded.location_offset, 0);
        assert_eq!(recorded.location_length, 20);
        assert_eq!(
            recorded
                .calls
                .iter()
                .filter(|call| call.as_str() == "addBlock")
                .count(),
            3
        );
        drop(recorded);
        let _ = std::fs::remove_dir_all(&dir);
    }

    struct HugeRead {
        length: u64,
    }

    impl Blocks for HugeRead {
        fn write(&mut self, _: &BlockLoc, _: &[u8]) -> Result<(), HdfsError> {
            Err(HdfsError::Protocol("no write".into()))
        }

        fn read(&mut self, _: &BlockLoc, offset: u64, length: u64) -> Result<Vec<u8>, HdfsError> {
            assert_eq!(offset, 0);
            self.length = length;
            Err(HdfsError::Protocol("stop".into()))
        }
    }

    #[test]
    fn cat_passes_a_length_past_u32_max() {
        let length = 1u64 << 32;
        let mut seq = Seq::new(move |method, request| match method {
            "getFileInfo" => {
                let status = HdfsFileStatusProto {
                    file_type: hdfs_file_status_proto::FileType::IsFile as i32,
                    path: b"big".to_vec(),
                    length,
                    permission: perm(FILE_PERM),
                    owner: "hdfs".into(),
                    group: "supergroup".into(),
                    modification_time: 0,
                    access_time: 0,
                    symlink: None,
                    block_replication: Some(2),
                    blocksize: Some(length),
                    locations: None,
                    file_id: Some(9),
                    children_num: None,
                    file_encryption_info: None,
                    storage_policy: None,
                    ec_policy: None,
                    flags: None,
                    namespace: None,
                };
                Ok(GetFileInfoResponseProto { fs: Some(status) }.encode_to_vec())
            }
            "getBlockLocations" => {
                let req = GetBlockLocationsRequestProto::decode(request).unwrap();
                assert_eq!(req.offset, 0);
                assert_eq!(req.length, length);
                Ok(GetBlockLocationsResponseProto {
                    locations: Some(hdfs_proto::vendor::hadoop::hdfs::LocatedBlocksProto {
                        file_length: length,
                        blocks: vec![LocatedBlockProto {
                            b: ExtendedBlockProto {
                                pool_id: "BP".into(),
                                block_id: 1,
                                generation_stamp: 1,
                                num_bytes: Some(length),
                            },
                            offset: 0,
                            locs: vec![data_node("127.0.0.1", 9866)],
                            corrupt: false,
                            block_token: empty_token(),
                            is_cached: Vec::new(),
                            storage_types: Vec::new(),
                            storage_i_ds: Vec::new(),
                            block_indices: None,
                            block_tokens: Vec::new(),
                        }],
                        under_construction: false,
                        last_block: None,
                        is_last_block_complete: true,
                        file_encryption_info: None,
                        ec_policy: None,
                    }),
                }
                .encode_to_vec())
            }
            other => Err(HdfsError::Protocol(other.into())),
        });
        let mut seen = HugeRead { length: 0 };
        let err = cat(
            &mut Names {
                client_name: "hdfs-rs",
                user: "hdfs",
                nameservice: "ns1",
                open_authority: None,
                direct: None,
                peers: &mut [Peer {
                    id: "nn1".into(),
                    nameservice: String::new(),
                    rpc: &mut seq,
                }],
            },
            &mut seen,
            "/big",
        );
        assert!(err.is_err());
        assert_eq!(seen.length, length);
    }

    fn names<'a>(
        peers: &'a mut [Peer<&'a mut Seq>],
        user: &'a str,
        dial: Option<&'a mut crate::AuthorityDial>,
    ) -> Names<'a, &'a mut Seq> {
        Names {
            client_name: "hdfs-rs",
            user,
            nameservice: "ns1",
            open_authority: dial,
            direct: None,
            peers,
        }
    }

    #[test]
    fn relative_rm_stays_under_the_user_home() {
        let path = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let path2 = std::sync::Arc::clone(&path);
        let mut seq = Seq::new(move |method, request| {
            assert_eq!(method, "delete");
            let req = DeleteRequestProto::decode(request).unwrap();
            *path2.lock().unwrap() = req.src;
            Ok(DeleteResponseProto { result: true }.encode_to_vec())
        });
        let mut peers = [Peer {
            id: "nn1".into(),
            nameservice: String::new(),
            rpc: &mut seq,
        }];
        remove(&mut names(&mut peers, "alice", None), "tmp", true).unwrap();
        assert_eq!(path.lock().unwrap().as_str(), "/user/alice/tmp");
    }

    #[test]
    fn delete_of_an_hdfs_uri_uses_that_host() {
        let dialed = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let deleted = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let dialed2 = std::sync::Arc::clone(&dialed);
        let deleted2 = std::sync::Arc::clone(&deleted);
        let mut dial = move |address: &str| {
            *dialed2.lock().unwrap() = address.to_string();
            let deleted3 = std::sync::Arc::clone(&deleted2);
            let seq = Seq::new(move |method, request| {
                assert_eq!(method, "delete");
                let req = DeleteRequestProto::decode(request).unwrap();
                *deleted3.lock().unwrap() = req.src;
                Ok(DeleteResponseProto { result: true }.encode_to_vec())
            });
            Ok(Box::new(seq) as Box<dyn crate::Rpc>)
        };
        let mut configured = Seq::new(|method, _| {
            Err(HdfsError::Protocol(format!(
                "configured namenode saw {method}"
            )))
        });
        let mut peers = [Peer {
            id: "nn1".into(),
            nameservice: String::new(),
            rpc: &mut configured,
        }];
        remove(
            &mut names(&mut peers, "alice", Some(&mut dial)),
            "hdfs://other-cluster:8020/data",
            true,
        )
        .unwrap();
        assert_eq!(dialed.lock().unwrap().as_str(), "other-cluster:8020");
        assert_eq!(deleted.lock().unwrap().as_str(), "/data");

        let mut home = Seq::new(move |method, request| {
            assert_eq!(method, "delete");
            let req = DeleteRequestProto::decode(request).unwrap();
            assert_eq!(req.src, "/data");
            Ok(DeleteResponseProto { result: true }.encode_to_vec())
        });
        let mut unused = |_address: &str| -> Result<Box<dyn crate::Rpc>, HdfsError> {
            Err(HdfsError::Protocol("nameservice uri was dialed".into()))
        };
        let mut peers = [Peer {
            id: "nn1".into(),
            nameservice: String::new(),
            rpc: &mut home,
        }];
        remove(
            &mut names(&mut peers, "alice", Some(&mut unused)),
            "hdfs://ns1/data",
            true,
        )
        .unwrap();
    }

    #[test]
    fn put_retries_complete_until_the_namenode_accepts_it() {
        let completes = std::sync::Arc::new(std::sync::Mutex::new(0u32));
        let completes2 = std::sync::Arc::clone(&completes);
        let mut seq = Seq::new(move |method, _| match method {
            "getServerDefaults" => Ok(GetServerDefaultsResponseProto {
                server_defaults: FsServerDefaultsProto {
                    block_size: 8,
                    bytes_per_checksum: 512,
                    write_packet_size: 65536,
                    replication: 2,
                    file_buffer_size: 4096,
                    encrypt_data_transfer: Some(false),
                    trash_interval: None,
                    checksum_type: Some(ChecksumTypeProto::ChecksumCrc32c as i32),
                    key_provider_uri: None,
                    policy_id: None,
                    snapshot_trash_root_enabled: None,
                },
            }
            .encode_to_vec()),
            "create" => Ok(CreateResponseProto { fs: None }.encode_to_vec()),
            "complete" => {
                let mut count = completes2.lock().unwrap();
                *count += 1;
                Ok(CompleteResponseProto {
                    result: *count >= 2,
                }
                .encode_to_vec())
            }
            other => Err(HdfsError::Protocol(other.into())),
        });
        let dir = std::env::temp_dir().join(format!("hdfs-rs-complete-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let local = dir.join("empty");
        File::create(&local).unwrap();
        let mut blocks = MemoryBlocks::default();
        let mut peers = [Peer {
            id: "nn1".into(),
            nameservice: String::new(),
            rpc: &mut seq,
        }];
        put(
            &mut names(&mut peers, "alice", None),
            &mut blocks,
            local.to_str().unwrap(),
            "/f",
        )
        .unwrap();
        assert_eq!(*completes.lock().unwrap(), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn put_retries_add_block_when_the_block_is_not_replicated_yet() {
        let mem = std::sync::Arc::new(std::sync::Mutex::new(Mem::new()));
        let mem2 = std::sync::Arc::clone(&mem);
        let adds = std::sync::Arc::new(std::sync::Mutex::new(0u32));
        let adds2 = std::sync::Arc::clone(&adds);
        let mut seq = Seq::new(move |method, request| {
            if method == "addBlock" {
                let mut count = adds2.lock().unwrap();
                *count += 1;
                if *count == 2 {
                    return Err(HdfsError::Remote {
                        class: "org.apache.hadoop.hdfs.server.namenode.NotReplicatedYetException"
                            .into(),
                        message: "Not replicated yet: /multi".into(),
                    });
                }
            }
            mem2.lock().unwrap().handle(method, request)
        });
        let dir = std::env::temp_dir().join(format!("hdfs-rs-addblock-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let local = dir.join("in");
        std::fs::write(&local, b"0123456789abcdefghij").unwrap();
        let mut blocks = MemoryBlocks::default();
        let mut peers = [Peer {
            id: "nn1".into(),
            nameservice: String::new(),
            rpc: &mut seq,
        }];
        put(
            &mut names(&mut peers, "alice", None),
            &mut blocks,
            local.to_str().unwrap(),
            "/multi",
        )
        .unwrap();
        assert_eq!(*adds.lock().unwrap(), 4);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn server_defaults_allows_encrypted_transfer_when_pqe_enabled() {
        let mut rpc = Seq::new(|method, _| match method {
            "getServerDefaults" => Ok(GetServerDefaultsResponseProto {
                server_defaults: FsServerDefaultsProto {
                    block_size: 1_048_576,
                    bytes_per_checksum: 512,
                    write_packet_size: 65536,
                    replication: 3,
                    file_buffer_size: 4096,
                    encrypt_data_transfer: Some(true),
                    trash_interval: None,
                    checksum_type: Some(ChecksumTypeProto::ChecksumCrc32c as i32),
                    key_provider_uri: None,
                    policy_id: None,
                    snapshot_trash_root_enabled: None,
                },
            }
            .encode_to_vec()),
            other => Err(HdfsError::Protocol(other.into())),
        });
        let mut peers = [Peer {
            id: "nn1".into(),
            nameservice: String::new(),
            rpc: &mut rpc,
        }];
        let mut ns = names(&mut peers, "alice", None);
        let prev = hdfs_pqe::current_transfer_security();
        hdfs_pqe::install_transfer_security(hdfs_pqe::TransferSecurity::default());
        assert!(matches!(
            server_defaults(&mut ns),
            Err(HdfsError::InvalidArgument(_))
        ));

        let enabled = hdfs_pqe::TransferSecurity {
            encrypt: true,
            ..Default::default()
        };
        hdfs_pqe::install_transfer_security(enabled);
        let defaults = server_defaults(&mut ns).unwrap();
        assert_eq!(defaults.block_size, 1_048_576);
        assert_eq!(defaults.replication, 3);
        hdfs_pqe::install_transfer_security(prev);
    }

    struct OpenReader {
        visible: u64,
        queries: usize,
        open_reads: usize,
        closed_reads: usize,
    }

    impl Blocks for OpenReader {
        fn write(&mut self, _: &BlockLoc, _: &[u8]) -> Result<(), HdfsError> {
            unreachable!()
        }

        fn read(&mut self, loc: &BlockLoc, offset: u64, length: u64) -> Result<Vec<u8>, HdfsError> {
            self.closed_reads += 1;
            self.content(loc, offset, length)
        }

        fn visible_length(&mut self, loc: &BlockLoc) -> Result<u64, HdfsError> {
            assert_eq!(loc.block_id, 11);
            self.queries += 1;
            Ok(self.visible)
        }

        fn read_under_construction(
            &mut self,
            loc: &BlockLoc,
            offset: u64,
            length: u64,
        ) -> Result<Vec<u8>, HdfsError> {
            self.open_reads += 1;
            self.content(loc, offset, length)
        }
    }

    impl OpenReader {
        fn content(&self, loc: &BlockLoc, offset: u64, length: u64) -> Result<Vec<u8>, HdfsError> {
            let data: &[u8] = if loc.block_id == 10 {
                b"abcdefgh"
            } else {
                &b"ijklmn"[..self.visible as usize]
            };
            let start = offset as usize;
            let end = start + length as usize;
            Ok(data[start..end].to_vec())
        }
    }

    #[test]
    fn reads_visible_bytes_of_open_files_and_normal_closed_files() {
        use std::sync::{Arc, Mutex};
        let mut mem = Mem::new();
        mem.nodes.insert(
            "/open".into(),
            Node {
                dir: false,
                replication: 1,
                block_size: 8,
                blocks: vec![
                    ExtendedBlockProto {
                        pool_id: "BP".into(),
                        block_id: 10,
                        generation_stamp: 7,
                        num_bytes: Some(8),
                    },
                    ExtendedBlockProto {
                        pool_id: "BP".into(),
                        block_id: 11,
                        generation_stamp: 7,
                        num_bytes: Some(0),
                    },
                ],
                file_id: 2,
                permission: 0o644,
            },
        );
        let state = Arc::new(Mutex::new((mem, true)));
        let shared = Arc::clone(&state);
        let mut seq = Seq::new(move |method, request| {
            let mut guard = shared.lock().unwrap();
            let (mem, open) = &mut *guard;
            let body = mem.handle(method, request)?;
            if method != "getBlockLocations" {
                return Ok(body);
            }
            let req = GetBlockLocationsRequestProto::decode(request).unwrap();
            let mut response = GetBlockLocationsResponseProto::decode(body.as_slice()).unwrap();
            let locations = response.locations.as_mut().unwrap();
            locations.last_block = locations.blocks.last().cloned();
            if *open {
                locations.file_length = 8;
                locations.under_construction = true;
                locations.is_last_block_complete = false;
                // Like Hadoop, omit a last block whose recorded length is zero
                // unless the client asks for the whole file.
                if req.length != i64::MAX as u64 {
                    locations.blocks.pop();
                }
            }
            Ok(response.encode_to_vec())
        });
        let mut peers = [Peer {
            id: "nn1".into(),
            nameservice: String::new(),
            rpc: &mut seq,
        }];
        let mut names = Names {
            client_name: "hdfs-rs-test",
            user: "hdfs",
            nameservice: "ns1",
            open_authority: None,
            direct: None,
            peers: &mut peers,
        };
        let mut reader = OpenReader {
            visible: 0,
            queries: 0,
            open_reads: 0,
            closed_reads: 0,
        };
        assert_eq!(cat(&mut names, &mut reader, "/open").unwrap(), b"abcdefgh");

        // The DataNode has more bytes than the NameNode recorded.
        reader.visible = 6;
        assert_eq!(
            cat(&mut names, &mut reader, "/open").unwrap(),
            b"abcdefghijklmn"
        );
        assert_eq!(
            visible_file_length(&mut names, &mut reader, "/open").unwrap(),
            14
        );
        assert_eq!(
            crate::fsops::read_range(&mut names, &mut reader, "/open", 6, 6).unwrap(),
            b"ghijkl"
        );
        assert_eq!(
            crate::fsops::read_range(&mut names, &mut reader, "/open", 12, 100).unwrap(),
            b"mn"
        );
        assert!(
            crate::fsops::read_range(&mut names, &mut reader, "/open", 14, 1)
                .unwrap()
                .is_empty()
        );
        assert_eq!(reader.closed_reads, 0);

        {
            let mut guard = state.lock().unwrap();
            guard.1 = false;
            guard.0.nodes.get_mut("/open").unwrap().blocks[1].num_bytes = Some(6);
        }
        let queries = reader.queries;
        assert_eq!(
            cat(&mut names, &mut reader, "/open").unwrap(),
            b"abcdefghijklmn"
        );
        assert_eq!(reader.queries, queries);
        assert_eq!(reader.closed_reads, 2);
    }
}
