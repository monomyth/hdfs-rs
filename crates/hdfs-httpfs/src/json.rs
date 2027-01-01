//! Hadoop 3.5.0 HttpFS JSON serializers and `HttpFSExceptionProvider` error mapping.

use base64::engine::general_purpose::STANDARD;
use base64::Engine as _;
use hdfs_client::{ContentSummary, FileChecksum, FsStats, QuotaUsage};
use hdfs_proto::vendor::hadoop::hdfs::{
    acl_entry_proto, hdfs_file_status_proto, x_attr_proto, AclEntryProto, AclStatusProto,
    BlockStoragePolicyProto, FsServerDefaultsProto, HdfsFileStatusProto, LocatedBlockProto,
    LocatedBlocksProto, SnapshotDiffReportListingProto, SnapshotDiffReportProto,
    SnapshotListingProto, SnapshottableDirectoryListingProto, StorageTypeProto, XAttrProto,
};
use hdfs_proto::HdfsError;
use serde_json::{json, Map, Value};

/// Serialize an `HdfsFileStatusProto` matching `FSOperations.toJsonInner`.
#[must_use]
pub fn file_status_value(st: &HdfsFileStatusProto, path_suffix_override: Option<&str>) -> Value {
    let path_suffix = match path_suffix_override {
        Some(s) => s.to_string(),
        None => String::from_utf8_lossy(&st.path).into_owned(),
    };
    let file_type = match hdfs_file_status_proto::FileType::try_from(st.file_type) {
        Ok(hdfs_file_status_proto::FileType::IsDir) => "DIRECTORY",
        Ok(hdfs_file_status_proto::FileType::IsSymlink) => "SYMLINK",
        _ => "FILE",
    };
    let perm = st.permission.perm & 0o1777;
    let perm_str = format!("{perm:o}");

    let mut map = Map::new();
    map.insert("pathSuffix".into(), json!(path_suffix));
    map.insert("type".into(), json!(file_type));
    map.insert("length".into(), json!(st.length));
    map.insert("owner".into(), json!(st.owner));
    map.insert("group".into(), json!(st.group));
    map.insert("permission".into(), json!(perm_str));
    map.insert("accessTime".into(), json!(st.access_time));
    map.insert("modificationTime".into(), json!(st.modification_time));
    map.insert("blockSize".into(), json!(st.blocksize.unwrap_or(0)));
    map.insert(
        "replication".into(),
        json!(st.block_replication.unwrap_or(0)),
    );
    map.insert("childrenNum".into(), json!(st.children_num.unwrap_or(0)));
    map.insert("fileId".into(), json!(st.file_id.unwrap_or(0)));
    map.insert(
        "storagePolicy".into(),
        json!(st.storage_policy.unwrap_or(0)),
    );

    if let Some(ref sym) = st.symlink {
        if !sym.is_empty() {
            map.insert("symlink".into(), json!(String::from_utf8_lossy(sym)));
        }
    }

    let flags = st.flags.unwrap_or(0);
    if (flags & 0x01) != 0 {
        map.insert("aclBit".into(), json!(true));
    }
    if (flags & 0x02) != 0 || st.file_encryption_info.is_some() {
        map.insert("encBit".into(), json!(true));
    }
    if (flags & 0x04) != 0 {
        map.insert("ecBit".into(), json!(true));
    }
    if (flags & 0x08) != 0 {
        map.insert("snapshotEnabled".into(), json!(true));
    }

    Value::Object(map)
}

#[must_use]
pub fn file_status_json(st: &HdfsFileStatusProto) -> String {
    json!({ "FileStatus": file_status_value(st, Some("")) }).to_string()
}

#[must_use]
pub fn file_statuses_json(statuses: &[HdfsFileStatusProto], is_file: bool) -> String {
    let arr: Vec<Value> = statuses
        .iter()
        .map(|st| {
            let suffix = if is_file { Some("") } else { None };
            file_status_value(st, suffix)
        })
        .collect();
    json!({ "FileStatuses": { "FileStatus": arr } }).to_string()
}

#[must_use]
pub fn directory_listing_json(
    statuses: &[HdfsFileStatusProto],
    remaining_entries: u32,
    is_file: bool,
) -> String {
    let arr: Vec<Value> = statuses
        .iter()
        .map(|st| {
            let suffix = if is_file { Some("") } else { None };
            file_status_value(st, suffix)
        })
        .collect();
    json!({
        "DirectoryListing": {
            "partialListing": {
                "FileStatuses": {
                    "FileStatus": arr
                }
            },
            "remainingEntries": remaining_entries
        }
    })
    .to_string()
}

#[must_use]
pub fn content_summary_json(cs: &ContentSummary) -> String {
    json!({
        "ContentSummary": {
            "directoryCount": cs.directory_count,
            "fileCount": cs.file_count,
            "length": cs.length,
            "quota": cs.quota as i64,
            "spaceConsumed": cs.space_consumed,
            "spaceQuota": cs.space_quota as i64,
            "snapshotDirectoryCount": cs.snapshot_directory_count,
            "snapshotFileCount": cs.snapshot_file_count,
            "snapshotLength": cs.snapshot_length,
            "snapshotSpaceConsumed": cs.snapshot_space_consumed,
            "typeQuota": {}
        }
    })
    .to_string()
}

#[must_use]
pub fn quota_usage_json(q: &QuotaUsage) -> String {
    json!({
        "QuotaUsage": {
            "fileAndDirectoryCount": q.file_and_directory_count,
            "quota": q.quota as i64,
            "spaceConsumed": q.space_consumed,
            "spaceQuota": q.space_quota as i64,
            "typeQuota": {}
        }
    })
    .to_string()
}

#[must_use]
pub fn fs_status_json(s: &FsStats) -> String {
    json!({
        "FsStatus": {
            "capacity": s.capacity,
            "remaining": s.remaining,
            "used": s.used
        }
    })
    .to_string()
}

#[must_use]
pub fn file_checksum_json(c: &FileChecksum) -> String {
    let hex: String = c.bytes.iter().map(|b| format!("{b:02x}")).collect();
    json!({
        "FileChecksum": {
            "algorithm": c.algorithm,
            "bytes": hex,
            "length": hdfs_proto::file_checksum::logical_length(&c.bytes)
        }
    })
    .to_string()
}

/// `GETFILEBLOCKLOCATIONS` JSON (`{"BlockLocations":{"BlockLocation":[...]}}`).
#[must_use]
pub fn block_locations_json(lbs: &LocatedBlocksProto) -> String {
    let arr: Vec<Value> = lbs
        .blocks
        .iter()
        .map(|b| {
            let hosts: Vec<String> = b.locs.iter().map(|d| d.id.host_name.clone()).collect();
            let names: Vec<String> = b
                .locs
                .iter()
                .map(|d| format!("{}:{}", d.id.ip_addr, d.id.xfer_port))
                .collect();
            let topology_paths: Vec<String> = b
                .locs
                .iter()
                .map(|d| {
                    let loc = d.location.as_deref().unwrap_or("/default-rack");
                    format!("{loc}/{}:{}", d.id.ip_addr, d.id.xfer_port)
                })
                .collect();
            let cached_hosts: Vec<String> = Vec::new();
            let storage_types: Vec<String> = b
                .storage_types
                .iter()
                .map(|&st| storage_type_name(st).to_string())
                .collect();
            json!({
                "offset": b.offset,
                "length": b.b.num_bytes.unwrap_or(0),
                "corrupt": b.corrupt,
                "hosts": hosts,
                "names": names,
                "topologyPaths": topology_paths,
                "cachedHosts": cached_hosts,
                "storageTypes": storage_types,
            })
        })
        .collect();
    json!({ "BlockLocations": { "BlockLocation": arr } }).to_string()
}

/// `GET_BLOCK_LOCATIONS` JSON (`{"LocatedBlocks":{...}}`).
#[must_use]
pub fn located_blocks_json(lbs: &LocatedBlocksProto) -> String {
    let blocks: Vec<Value> = lbs.blocks.iter().map(located_block_value).collect();
    let last_block = lbs.last_block.as_ref().map(located_block_value);
    json!({
        "LocatedBlocks": {
            "fileLength": lbs.file_length,
            "isUnderConstruction": lbs.under_construction,
            "isLastBlockComplete": lbs.is_last_block_complete,
            "locatedBlocks": blocks,
            "lastLocatedBlock": last_block,
        }
    })
    .to_string()
}

fn located_block_value(b: &LocatedBlockProto) -> Value {
    let locs: Vec<Value> = b
        .locs
        .iter()
        .map(|d| {
            json!({
                "ipAddr": d.id.ip_addr,
                "hostName": d.id.host_name,
                "datanodeUuid": d.id.datanode_uuid,
                "xferPort": d.id.xfer_port,
                "infoPort": d.id.info_port,
                "ipcPort": d.id.ipc_port,
                "networkLocation": d.location.as_deref().unwrap_or("/default-rack"),
            })
        })
        .collect();
    json!({
        "startOffset": b.offset,
        "isCorrupt": b.corrupt,
        "block": {
            "blockPoolId": b.b.pool_id,
            "blockId": b.b.block_id,
            "numBytes": b.b.num_bytes.unwrap_or(0),
            "generationStamp": b.b.generation_stamp,
        },
        "locations": locs,
    })
}

#[must_use]
pub fn acl_status_json(status: &AclStatusProto) -> String {
    let entries: Vec<String> = status.entries.iter().map(format_acl_entry).collect();
    let perm_val = status
        .permission
        .as_ref()
        .map(|p| p.perm & 0o1777)
        .unwrap_or(0);
    json!({
        "AclStatus": {
            "owner": status.owner,
            "group": status.group,
            "stickyBit": status.sticky,
            "permission": format!("{perm_val:o}"),
            "entries": entries,
        }
    })
    .to_string()
}

fn format_acl_entry(e: &AclEntryProto) -> String {
    let prefix = if e.scope == acl_entry_proto::AclEntryScopeProto::Default as i32 {
        "default:"
    } else {
        ""
    };
    let kind = match acl_entry_proto::AclEntryTypeProto::try_from(e.r#type) {
        Ok(acl_entry_proto::AclEntryTypeProto::User) => "user",
        Ok(acl_entry_proto::AclEntryTypeProto::Group) => "group",
        Ok(acl_entry_proto::AclEntryTypeProto::Mask) => "mask",
        Ok(acl_entry_proto::AclEntryTypeProto::Other) => "other",
        Err(_) => "other",
    };
    let name = e.name.as_deref().unwrap_or("");
    let p = e.permissions;
    let r = if (p & 4) != 0 { 'r' } else { '-' };
    let w = if (p & 2) != 0 { 'w' } else { '-' };
    let x = if (p & 1) != 0 { 'x' } else { '-' };
    format!("{prefix}{kind}:{name}:{r}{w}{x}")
}

/// Parse an ACL spec string like `user:alice:rwx,default:group::r-x`.
pub fn parse_acl_spec(spec: &str, require_perms: bool) -> Result<Vec<AclEntryProto>, String> {
    let mut out = Vec::new();
    for raw in spec.split(',') {
        let item = raw.trim();
        if item.is_empty() {
            continue;
        }
        let parts: Vec<&str> = item.split(':').collect();
        let (scope, rest) = if parts.first() == Some(&"default") {
            (
                acl_entry_proto::AclEntryScopeProto::Default as i32,
                &parts[1..],
            )
        } else {
            (
                acl_entry_proto::AclEntryScopeProto::Access as i32,
                &parts[..],
            )
        };
        if rest.len() < 2 || rest.len() > 3 {
            return Err(format!("Invalid ACL entry: {item}"));
        }
        let kind = match rest[0] {
            "user" | "u" => acl_entry_proto::AclEntryTypeProto::User as i32,
            "group" | "g" => acl_entry_proto::AclEntryTypeProto::Group as i32,
            "mask" | "m" => acl_entry_proto::AclEntryTypeProto::Mask as i32,
            "other" | "o" => acl_entry_proto::AclEntryTypeProto::Other as i32,
            other => return Err(format!("Invalid ACL entry type: {other}")),
        };
        let name = if rest[1].is_empty() {
            None
        } else {
            Some(rest[1].to_string())
        };
        let perms = if rest.len() == 3 {
            parse_fs_action(rest[2])?
        } else if require_perms {
            return Err(format!("Missing permissions in ACL entry: {item}"));
        } else {
            0
        };
        out.push(AclEntryProto {
            r#type: kind,
            scope,
            permissions: perms,
            name,
        });
    }
    Ok(out)
}

pub fn parse_fs_action(raw: &str) -> Result<i32, String> {
    let s = raw.trim();
    match s.to_ascii_uppercase().as_str() {
        "NONE" | "---" => Ok(0),
        "EXECUTE" | "--X" => Ok(1),
        "WRITE" | "-W-" => Ok(2),
        "WRITE_EXECUTE" | "-WX" => Ok(3),
        "READ" | "R--" => Ok(4),
        "READ_EXECUTE" | "R-X" => Ok(5),
        "READ_WRITE" | "RW-" => Ok(6),
        "ALL" | "RWX" => Ok(7),
        _ => {
            if s.len() == 3 {
                let b = s.as_bytes();
                let mut m = 0;
                match b[0] {
                    b'r' | b'R' => m |= 4,
                    b'-' => {}
                    _ => return Err(format!("Invalid FsAction: {raw}")),
                }
                match b[1] {
                    b'w' | b'W' => m |= 2,
                    b'-' => {}
                    _ => return Err(format!("Invalid FsAction: {raw}")),
                }
                match b[2] {
                    b'x' | b'X' => m |= 1,
                    b'-' => {}
                    _ => return Err(format!("Invalid FsAction: {raw}")),
                }
                Ok(m)
            } else {
                Err(format!("Invalid FsAction: {raw}"))
            }
        }
    }
}

pub fn parse_xattr_name(full: &str) -> Result<XAttrProto, String> {
    let Some((ns_str, name)) = full.split_once('.') else {
        return Err(format!("Invalid xattr name (missing namespace): {full}"));
    };
    let ns = match ns_str.to_ascii_lowercase().as_str() {
        "user" => x_attr_proto::XAttrNamespaceProto::User as i32,
        "trusted" => x_attr_proto::XAttrNamespaceProto::Trusted as i32,
        "security" => x_attr_proto::XAttrNamespaceProto::Security as i32,
        "system" => x_attr_proto::XAttrNamespaceProto::System as i32,
        "raw" => x_attr_proto::XAttrNamespaceProto::Raw as i32,
        _ => return Err(format!("Invalid xattr namespace: {ns_str}")),
    };
    if name.is_empty() {
        return Err(format!("Empty xattr name in {full}"));
    }
    Ok(XAttrProto {
        namespace: ns,
        name: name.to_string(),
        value: None,
    })
}

pub fn decode_xattr_value(raw: &str) -> Result<Vec<u8>, String> {
    if let Some(hex) = raw.strip_prefix("0x").or_else(|| raw.strip_prefix("0X")) {
        if hex.len() % 2 != 0 {
            return Err("Invalid hex xattr value".into());
        }
        let mut out = Vec::with_capacity(hex.len() / 2);
        let bytes = hex.as_bytes();
        for i in (0..bytes.len()).step_by(2) {
            let s = std::str::from_utf8(&bytes[i..i + 2]).map_err(|e| e.to_string())?;
            let b = u8::from_str_radix(s, 16).map_err(|e| e.to_string())?;
            out.push(b);
        }
        Ok(out)
    } else if let Some(b64) = raw.strip_prefix("0s").or_else(|| raw.strip_prefix("0S")) {
        STANDARD
            .decode(b64)
            .map_err(|e| format!("Invalid base64 xattr value: {e}"))
    } else if raw.starts_with('"') && raw.ends_with('"') && raw.len() >= 2 {
        Ok(raw.as_bytes()[1..raw.len() - 1].to_vec())
    } else {
        Ok(raw.as_bytes().to_vec())
    }
}

pub fn format_xattr_name(x: &XAttrProto) -> String {
    let ns = match x_attr_proto::XAttrNamespaceProto::try_from(x.namespace) {
        Ok(x_attr_proto::XAttrNamespaceProto::User) => "user",
        Ok(x_attr_proto::XAttrNamespaceProto::Trusted) => "trusted",
        Ok(x_attr_proto::XAttrNamespaceProto::Security) => "security",
        Ok(x_attr_proto::XAttrNamespaceProto::System) => "system",
        Ok(x_attr_proto::XAttrNamespaceProto::Raw) => "raw",
        Err(_) => "user",
    };
    format!("{ns}.{}", x.name)
}

#[must_use]
pub fn xattrs_json(attrs: &[XAttrProto], encoding: &str) -> String {
    let enc_upper = encoding.to_ascii_uppercase();
    let arr: Vec<Value> = attrs
        .iter()
        .map(|x| {
            let val = match x.value.as_deref() {
                None => Value::Null,
                Some(bytes) => match enc_upper.as_str() {
                    "HEX" => {
                        let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
                        json!(format!("0x{hex}"))
                    }
                    "BASE64" => json!(format!("0s{}", STANDARD.encode(bytes))),
                    _ => json!(format!("\"{}\"", String::from_utf8_lossy(bytes))),
                },
            };
            json!({
                "name": format_xattr_name(x),
                "value": val,
            })
        })
        .collect();
    json!({ "XAttrs": arr }).to_string()
}

#[must_use]
pub fn list_xattrs_json(attrs: &[XAttrProto]) -> String {
    let names: Vec<String> = attrs.iter().map(format_xattr_name).collect();
    let inner = serde_json::to_string(&names).unwrap_or_else(|_| "[]".to_string());
    json!({ "XAttrNames": inner }).to_string()
}

fn storage_type_name(st: i32) -> &'static str {
    match StorageTypeProto::try_from(st) {
        Ok(StorageTypeProto::RamDisk) => "RAM_DISK",
        Ok(StorageTypeProto::Ssd) => "SSD",
        Ok(StorageTypeProto::Disk) => "DISK",
        Ok(StorageTypeProto::Archive) => "ARCHIVE",
        Ok(StorageTypeProto::Provided) => "PROVIDED",
        Ok(StorageTypeProto::Nvdimm) => "NVDIMM",
        Err(_) => "DISK",
    }
}

#[must_use]
pub fn storage_policy_value(p: &BlockStoragePolicyProto) -> Value {
    let st: Vec<&str> = p
        .creation_policy
        .storage_types
        .iter()
        .map(|&s| storage_type_name(s))
        .collect();
    let cf: Vec<&str> = p
        .creation_fallback_policy
        .as_ref()
        .map(|c| {
            c.storage_types
                .iter()
                .map(|&s| storage_type_name(s))
                .collect()
        })
        .unwrap_or_default();
    let rf: Vec<&str> = p
        .replication_fallback_policy
        .as_ref()
        .map(|c| {
            c.storage_types
                .iter()
                .map(|&s| storage_type_name(s))
                .collect()
        })
        .unwrap_or_default();
    json!({
        "id": p.policy_id,
        "name": p.name,
        "storageTypes": st,
        "creationFallbacks": cf,
        "replicationFallbacks": rf,
        "copyOnCreateFile": false,
    })
}

#[must_use]
pub fn storage_policy_json(p: &BlockStoragePolicyProto) -> String {
    json!({ "BlockStoragePolicy": storage_policy_value(p) }).to_string()
}

#[must_use]
pub fn storage_policies_json(policies: &[BlockStoragePolicyProto]) -> String {
    let arr: Vec<Value> = policies.iter().map(storage_policy_value).collect();
    json!({ "BlockStoragePolicies": { "BlockStoragePolicy": arr } }).to_string()
}

#[must_use]
pub fn snapshot_diff_report_json(report: &SnapshotDiffReportProto) -> String {
    let diff_list: Vec<Value> = report
        .diff_report_entries
        .iter()
        .map(|e| {
            let mut m = Map::new();
            m.insert("type".into(), json!(e.modification_label));
            m.insert(
                "sourcePath".into(),
                json!(String::from_utf8_lossy(&e.fullpath)),
            );
            if let Some(ref target) = e.target_path {
                m.insert("targetPath".into(), json!(String::from_utf8_lossy(target)));
            }
            Value::Object(m)
        })
        .collect();
    json!({
        "SnapshotDiffReport": {
            "snapshotRoot": report.snapshot_root,
            "fromSnapshot": report.from_snapshot,
            "toSnapshot": report.to_snapshot,
            "diffList": diff_list,
        }
    })
    .to_string()
}

#[must_use]
pub fn snapshot_diff_listing_json(listing: &SnapshotDiffReportListingProto) -> String {
    let map_entries = |entries: &[hdfs_proto::vendor::hadoop::hdfs::SnapshotDiffReportListingEntryProto]| -> Vec<Value> {
        entries
            .iter()
            .map(|e| {
                json!({
                    "fullPath": String::from_utf8_lossy(&e.fullpath),
                    "dirId": e.dir_id,
                    "fileId": e.file_id,
                    "isReference": e.is_reference,
                })
            })
            .collect()
    };
    let last_path = listing
        .cursor
        .as_ref()
        .map(|c| String::from_utf8_lossy(&c.start_path).into_owned())
        .unwrap_or_default();
    let last_index = listing.cursor.as_ref().map(|c| c.index).unwrap_or(-1);
    json!({
        "SnapshotDiffReportListing": {
            "lastPath": last_path,
            "lastIndex": last_index,
            "createdList": map_entries(&listing.created_entries),
            "deletedList": map_entries(&listing.deleted_entries),
            "modifiedList": map_entries(&listing.modified_entries),
        }
    })
    .to_string()
}

#[must_use]
pub fn snapshottable_dir_listing_json(listing: &SnapshottableDirectoryListingProto) -> String {
    let arr: Vec<Value> = listing
        .snapshottable_dir_listing
        .iter()
        .map(|d| {
            json!({
                "snapshotNumber": d.snapshot_number,
                "snapshotQuota": d.snapshot_quota,
                "parentFullPath": String::from_utf8_lossy(&d.parent_fullpath),
                "dirStatus": file_status_value(&d.dir_status, None),
            })
        })
        .collect();
    json!({ "SnapshottableDirectoryList": arr }).to_string()
}

#[must_use]
pub fn snapshot_listing_json(listing: &SnapshotListingProto) -> String {
    let arr: Vec<Value> = listing
        .snapshot_listing
        .iter()
        .map(|s| {
            json!({
                "snapshotId": s.snapshot_id,
                "parentFullPath": String::from_utf8_lossy(&s.parent_fullpath),
                "dirStatus": file_status_value(&s.dir_status, None),
            })
        })
        .collect();
    json!({ "SnapshotList": arr }).to_string()
}

#[must_use]
pub fn server_defaults_json(d: &FsServerDefaultsProto) -> String {
    json!({
        "FsServerDefaults": {
            "blockSize": d.block_size,
            "bytesPerChecksum": d.bytes_per_checksum,
            "writePacketSize": d.write_packet_size,
            "replication": d.replication,
            "fileBufferSize": d.file_buffer_size,
            "encryptDataTransfer": d.encrypt_data_transfer.unwrap_or(false),
            "trashInterval": d.trash_interval.unwrap_or(0),
            "checksumType": d.checksum_type.unwrap_or(2),
            "keyProviderUri": d.key_provider_uri,
            "policyId": d.policy_id.unwrap_or(0),
        }
    })
    .to_string()
}

/// Format a Hadoop `RemoteException` JSON body.
#[must_use]
pub fn remote_exception_json(exception: &str, java_class_name: &str, message: &str) -> String {
    json!({
        "RemoteException": {
            "message": message,
            "exception": exception,
            "javaClassName": java_class_name,
        }
    })
    .to_string()
}

/// Map `HdfsError` to `(HTTP status code, RemoteException JSON)` matching
/// `HttpFSExceptionProvider.toResponse(Throwable)`.
#[must_use]
pub fn map_hdfs_error(err: &HdfsError) -> (u16, String) {
    match err {
        HdfsError::NotFound(msg) => (
            404,
            remote_exception_json(
                "FileNotFoundException",
                "java.io.FileNotFoundException",
                msg,
            ),
        ),
        HdfsError::InvalidArgument(msg) | HdfsError::InvalidPath(msg) => (
            400,
            remote_exception_json(
                "IllegalArgumentException",
                "java.lang.IllegalArgumentException",
                msg,
            ),
        ),
        HdfsError::Unimplemented(msg) => (
            400,
            remote_exception_json(
                "UnsupportedOperationException",
                "java.lang.UnsupportedOperationException",
                msg,
            ),
        ),
        HdfsError::AlreadyExists(msg) => (
            500,
            remote_exception_json(
                "FileAlreadyExistsException",
                "org.apache.hadoop.fs.FileAlreadyExistsException",
                msg,
            ),
        ),
        HdfsError::NotADirectory(msg) => (
            500,
            remote_exception_json(
                "ParentNotDirectoryException",
                "org.apache.hadoop.fs.ParentNotDirectoryException",
                msg,
            ),
        ),
        HdfsError::DirectoryNotEmpty(msg) => (
            500,
            remote_exception_json(
                "PathIsNotEmptyDirectoryException",
                "org.apache.hadoop.fs.PathIsNotEmptyDirectoryException",
                msg,
            ),
        ),
        HdfsError::Remote { class, message } => {
            let simple = class.rsplit('.').next().unwrap_or(class.as_str());
            let status = if simple == "FileNotFoundException" {
                404
            } else if simple == "SecurityException" {
                401
            } else if simple == "UnsupportedOperationException"
                || simple == "IllegalArgumentException"
            {
                400
            } else {
                500
            };
            (status, remote_exception_json(simple, class, message))
        }
        other => (
            500,
            remote_exception_json("IOException", "java.io.IOException", &other.to_string()),
        ),
    }
}
