//! Hadoop 3.5.0 fsimage.
//!
//! `FSImageFormatProtobuf.Saver.saveInternal` writes `HDFSIMG1`, then delimited
//! section messages, then a delimited `FileSummary` and the big-endian length
//! of that delimited summary. Section offsets are from the start of the file.
//! The summary's `layoutVersion` is the unsigned bits of `-67`. Compression is
//! omitted, which Java reads as an uncompressed image.
//!
//! Snapshots, ACLs, xattrs, erasure-coding policies, and delegation tokens
//! are open work. Java checkpoints them. This standby fails closed: a section
//! or an inode it cannot rebuild is an error, and no partial image is
//! published over a Java checkpoint. Storage-type quotas and cache pools are
//! refused the same way.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use hdfs_journalnode::LAYOUT_VERSION;
use hdfs_proto::vendor::hadoop::hdfs::fsimage::file_summary::Section;
use hdfs_proto::vendor::hadoop::hdfs::fsimage::files_under_construction_section::FileUnderConstructionEntry;
use hdfs_proto::vendor::hadoop::hdfs::fsimage::i_node_directory_section::DirEntry;
use hdfs_proto::vendor::hadoop::hdfs::fsimage::i_node_section::i_node::Type;
use hdfs_proto::vendor::hadoop::hdfs::fsimage::i_node_section::{
    FileUnderConstructionFeature, INode, INodeDirectory, INodeFile, INodeSymlink,
    XAttrCompactProto, XAttrFeatureProto,
};
use hdfs_proto::vendor::hadoop::hdfs::fsimage::string_table_section::Entry as StringEntry;
use hdfs_proto::vendor::hadoop::hdfs::fsimage::{
    CacheManagerSection, ErasureCodingSection, FileSummary, INodeSection, NameSystemSection,
    SecretManagerSection, SnapshotSection, StringTableSection,
};
use hdfs_proto::vendor::hadoop::hdfs::BlockProto;
use hdfs_proto::HdfsError;
use prost::Message;

use crate::namespace::{
    pack_permission, unpack_permission, BlockMeta, Kind, Namespace, Node, ROOT_INODE_ID,
};

const MAGIC: &[u8; 8] = b"HDFSIMG1";
const FILE_VERSION: u32 = 1;
const MAX_MESSAGE: usize = 8 * 1024 * 1024;
const STRING_MASK_BITS: u32 = 3;
const USER_TABLE: u32 = 1;
const GROUP_TABLE: u32 = 2;
const XATTR_TABLE: u32 = 3;
/// `BlockStoragePolicySuite.STORAGE_POLICY_XATTR_NAME`. A directory policy is
/// this system xattr; a file policy is `INodeFile.storage_policy_id`.
const STORAGE_POLICY_XATTR: &str = "hsm.block.storage.policy.id";
const XATTR_NS_SYSTEM: u32 = 3;

pub(crate) fn write_image(namespace: &Namespace, file: &mut File) -> Result<(), HdfsError> {
    file.write_all(MAGIC)
        .map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))?;
    let mut sections = Vec::new();
    save_name_system(namespace, file, &mut sections)?;
    save_erasure_coding(namespace, file, &mut sections)?;
    let strings = StringIds::from_namespace(namespace)?;
    save_inodes(namespace, &strings, file, &mut sections)?;
    save_directories(namespace, file, &mut sections)?;
    save_under_construction(namespace, file, &mut sections)?;
    save_snapshot(namespace, file, &mut sections)?;
    save_empty(file, &mut sections, "INODE_REFERENCE")?;
    save_secret_manager(file, &mut sections)?;
    save_cache_manager(file, &mut sections)?;
    save_strings(&strings, file, &mut sections)?;
    let summary = FileSummary {
        ondisk_version: FILE_VERSION,
        layout_version: LAYOUT_VERSION as u32,
        codec: None,
        sections,
    };
    let delimited = delimited_bytes(&summary)?;
    file.write_all(&delimited)
        .map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))?;
    let length = u32::try_from(delimited.len())
        .map_err(|_| HdfsError::Protocol("fsimage summary does not fit a Java int".into()))?;
    file.write_all(&length.to_be_bytes())
        .map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))?;
    Ok(())
}

pub(crate) fn read_image(path: &Path) -> Result<Namespace, HdfsError> {
    let mut file = File::open(path).map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    let length = file
        .metadata()
        .map_err(|err| HdfsError::Protocol(format!("{err}")))?
        .len();
    if length < 12 {
        return Err(HdfsError::Protocol(format!(
            "{} is too small to be an fsimage",
            path.display()
        )));
    }
    let mut magic = [0u8; 8];
    file.read_exact(&mut magic)
        .map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    if &magic != MAGIC {
        return Err(HdfsError::Protocol(format!(
            "{} does not start with HDFSIMG1",
            path.display()
        )));
    }
    let summary = read_summary(&mut file, length)?;
    if summary.ondisk_version != FILE_VERSION {
        return Err(HdfsError::Protocol(format!(
            "{} on-disk version is {}",
            path.display(),
            summary.ondisk_version
        )));
    }
    if summary.layout_version as i32 != LAYOUT_VERSION {
        return Err(HdfsError::Protocol(format!(
            "{} layout version is {}",
            path.display(),
            summary.layout_version as i32
        )));
    }
    if summary
        .codec
        .as_ref()
        .is_some_and(|codec| !codec.is_empty())
    {
        return Err(HdfsError::Protocol(format!(
            "{} is compressed; this standby reads uncompressed images",
            path.display()
        )));
    }
    let mut namespace = Namespace::fresh(0);
    let mut saw_ns = false;
    let mut saw_inodes = false;
    let mut saw_strings = false;
    for section in &summary.sections {
        let name = section.name.as_deref().unwrap_or("");
        let offset = section.offset.unwrap_or(0);
        let section_len = section.length.unwrap_or(0);
        match name {
            "NS_INFO" => {
                load_name_system(&mut file, &mut namespace, offset, section_len)?;
                saw_ns = true;
            }
            "STRING_TABLE" => {
                saw_strings = true;
            }
            "INODE" => {
                saw_inodes = true;
            }
            "ERASURE_CODING" => {
                load_erasure_coding(&mut file, &mut namespace, offset, section_len)?
            }
            "INODE_DIR" => {}
            "FILES_UNDERCONSTRUCTION" => {}
            "SNAPSHOT" => load_snapshot_header(&mut file, &mut namespace, offset, section_len)?,
            "INODE_REFERENCE" => reject_payload(name, section_len)?,
            "SECRET_MANAGER" => load_secret(&mut file, offset, section_len)?,
            "CACHE_MANAGER" => load_cache(&mut file, offset, section_len)?,
            "INODE_SUB"
            | "INODE_DIR_SUB"
            | "SNAPSHOT_DIFF"
            | "SNAPSHOT_DIFF_SUB"
            | "INODE_REFERENCE_SUB"
            | "EXTENDED_ACL" => {
                return Err(HdfsError::Protocol(format!(
                    "{} has a {name} section this standby cannot apply",
                    path.display()
                )));
            }
            other => {
                return Err(HdfsError::Protocol(format!(
                    "{} has unknown fsimage section {other}",
                    path.display()
                )));
            }
        }
    }
    if !saw_ns || !saw_inodes || !saw_strings {
        return Err(HdfsError::Protocol(format!(
            "{} is missing a required fsimage section",
            path.display()
        )));
    }
    let strings = load_strings(&mut file, &summary)?;
    load_inodes(&mut file, &mut namespace, &summary, &strings)?;
    load_directories(&mut file, &mut namespace, &summary)?;
    load_leases(&mut file, &mut namespace, &summary)?;
    if !namespace.nodes.contains_key(&ROOT_INODE_ID) {
        return Err(HdfsError::Protocol(format!(
            "{} has no root inode",
            path.display()
        )));
    }
    for (id, node) in &namespace.nodes {
        if *id != ROOT_INODE_ID && node.parent.is_none() {
            return Err(HdfsError::Protocol(format!(
                "{} inode {id} is not linked from a directory",
                path.display()
            )));
        }
    }
    Ok(namespace)
}

fn save_name_system(
    namespace: &Namespace,
    file: &mut File,
    sections: &mut Vec<Section>,
) -> Result<(), HdfsError> {
    let start = position(file)?;
    let namespace_id = u32::try_from(namespace.namespace_id).map_err(|_| {
        HdfsError::Protocol(format!(
            "namespace id {} is negative",
            namespace.namespace_id
        ))
    })?;
    let message = NameSystemSection {
        namespace_id: Some(namespace_id),
        genstamp_v1: Some(namespace.genstamp_v1),
        genstamp_v2: Some(namespace.genstamp_v2),
        genstamp_v1_limit: Some(namespace.genstamp_v1_limit),
        last_allocated_block_id: Some(namespace.last_block_id),
        transaction_id: Some(namespace.txid),
        rolling_upgrade_start_time: namespace.rolling_upgrade_start,
        last_allocated_striped_block_id: Some(namespace.last_striped_block_id),
    };
    write_message(file, &message)?;
    commit(file, sections, "NS_INFO", start)
}

fn save_erasure_coding(
    namespace: &Namespace,
    file: &mut File,
    sections: &mut Vec<Section>,
) -> Result<(), HdfsError> {
    let start = position(file)?;
    write_message(
        file,
        &ErasureCodingSection {
            policies: namespace.erasure_policies.clone(),
        },
    )?;
    commit(file, sections, "ERASURE_CODING", start)
}

fn save_inodes(
    namespace: &Namespace,
    strings: &StringIds,
    file: &mut File,
    sections: &mut Vec<Section>,
) -> Result<(), HdfsError> {
    let start = position(file)?;
    let header = INodeSection {
        last_inode_id: Some(namespace.last_inode_id),
        num_inodes: Some(u64::try_from(namespace.nodes.len()).unwrap_or(0)),
    };
    write_message(file, &header)?;
    for node in namespace.nodes.values() {
        write_message(file, &inode_message(node, strings)?)?;
    }
    commit(file, sections, "INODE", start)
}

fn save_directories(
    namespace: &Namespace,
    file: &mut File,
    sections: &mut Vec<Section>,
) -> Result<(), HdfsError> {
    let start = position(file)?;
    for node in namespace.nodes.values() {
        if node.kind != Kind::Directory || node.child_ids.is_empty() {
            continue;
        }
        let mut children = node.child_ids.clone();
        // `INode.compareTo` uses Guava's signed-byte lexicographic order.
        // UTF-8 bytes at or above 0x80 sort before ASCII.
        children.sort_by(|left, right| {
            let left_name = namespace
                .nodes
                .get(left)
                .map(|child| child.name.as_bytes())
                .unwrap_or(b"");
            let right_name = namespace
                .nodes
                .get(right)
                .map(|child| child.name.as_bytes())
                .unwrap_or(b"");
            cmp_signed_bytes(left_name, right_name)
        });
        write_message(
            file,
            &DirEntry {
                parent: Some(node.id),
                children,
                ref_children: Vec::new(),
            },
        )?;
    }
    commit(file, sections, "INODE_DIR", start)
}

fn save_under_construction(
    namespace: &Namespace,
    file: &mut File,
    sections: &mut Vec<Section>,
) -> Result<(), HdfsError> {
    let start = position(file)?;
    for node in namespace.nodes.values() {
        if node.client_name.is_none() {
            continue;
        }
        write_message(
            file,
            &FileUnderConstructionEntry {
                inode_id: Some(node.id),
                full_path: Some(namespace.full_path(node.id)?),
            },
        )?;
    }
    commit(file, sections, "FILES_UNDERCONSTRUCTION", start)
}

fn save_snapshot(
    namespace: &Namespace,
    file: &mut File,
    sections: &mut Vec<Section>,
) -> Result<(), HdfsError> {
    let start = position(file)?;
    write_message(
        file,
        &SnapshotSection {
            snapshot_counter: Some(namespace.snapshot_counter),
            snapshottable_dir: Vec::new(),
            num_snapshots: Some(0),
        },
    )?;
    commit(file, sections, "SNAPSHOT", start)
}

fn save_secret_manager(file: &mut File, sections: &mut Vec<Section>) -> Result<(), HdfsError> {
    let start = position(file)?;
    write_message(
        file,
        &SecretManagerSection {
            current_id: Some(0),
            token_sequence_number: Some(0),
            num_keys: Some(0),
            num_tokens: Some(0),
        },
    )?;
    commit(file, sections, "SECRET_MANAGER", start)
}

fn save_cache_manager(file: &mut File, sections: &mut Vec<Section>) -> Result<(), HdfsError> {
    let start = position(file)?;
    write_message(
        file,
        &CacheManagerSection {
            next_directive_id: 1,
            num_pools: 0,
            num_directives: 0,
        },
    )?;
    commit(file, sections, "CACHE_MANAGER", start)
}

fn save_strings(
    strings: &StringIds,
    file: &mut File,
    sections: &mut Vec<Section>,
) -> Result<(), HdfsError> {
    let start = position(file)?;
    let entries = strings.entries();
    write_message(
        file,
        &StringTableSection {
            num_entry: Some(u32::try_from(entries.len()).unwrap_or(0)),
            mask_bits: Some(STRING_MASK_BITS),
        },
    )?;
    for (id, name) in entries {
        write_message(
            file,
            &StringEntry {
                id: Some(id),
                r#str: Some(name),
            },
        )?;
    }
    commit(file, sections, "STRING_TABLE", start)
}

fn save_empty(file: &mut File, sections: &mut Vec<Section>, name: &str) -> Result<(), HdfsError> {
    let start = position(file)?;
    commit(file, sections, name, start)
}

fn inode_message(node: &Node, strings: &StringIds) -> Result<INode, HdfsError> {
    let permission = pack_permission(
        strings.user(&node.user)?,
        strings.group(&node.group)?,
        node.mode,
    )?;
    let name = if node.name.is_empty() {
        None
    } else {
        Some(node.name.as_bytes().to_vec())
    };
    let (type_, file, directory, symlink) = match node.kind {
        Kind::Directory => (
            Type::Directory as i32,
            None,
            Some(INodeDirectory {
                modification_time: Some(node.mtime),
                ns_quota: Some(node.ns_quota as u64),
                ds_quota: Some(node.ds_quota as u64),
                permission: Some(permission),
                acl: None,
                x_attrs: directory_storage_xattr(node, strings)?,
                type_quotas: None,
            }),
            None,
        ),
        Kind::File => (
            Type::File as i32,
            Some(file_message(node, permission)?),
            None,
            None,
        ),
        Kind::Symlink => (
            Type::Symlink as i32,
            None,
            None,
            Some(INodeSymlink {
                permission: Some(permission),
                target: Some(node.target.as_bytes().to_vec()),
                modification_time: Some(node.mtime),
                access_time: Some(node.atime),
            }),
        ),
    };
    Ok(INode {
        r#type: type_,
        id: node.id,
        name,
        file,
        directory,
        symlink,
    })
}

fn file_message(node: &Node, permission: u64) -> Result<INodeFile, HdfsError> {
    let mut blocks = Vec::with_capacity(node.blocks.len());
    for block in &node.blocks {
        blocks.push(BlockProto {
            block_id: block.id,
            gen_stamp: block.gen_stamp,
            num_bytes: Some(block.num_bytes),
        });
    }
    let file_uc = match (&node.client_name, &node.client_machine) {
        (Some(name), Some(machine)) => Some(FileUnderConstructionFeature {
            client_name: Some(name.clone()),
            client_machine: Some(machine.clone()),
        }),
        (None, None) => None,
        _ => {
            return Err(HdfsError::Protocol(format!(
                "inode {} has a partial lease",
                node.id
            )));
        }
    };
    Ok(INodeFile {
        replication: Some(node.replication),
        modification_time: Some(node.mtime),
        access_time: Some(node.atime),
        preferred_block_size: Some(node.block_size),
        permission: Some(permission),
        blocks,
        file_uc,
        acl: None,
        x_attrs: None,
        storage_policy_id: Some(node.storage_policy),
        block_type: None,
        erasure_coding_policy_id: None,
    })
}

fn directory_storage_xattr(
    node: &Node,
    strings: &StringIds,
) -> Result<Option<XAttrFeatureProto>, HdfsError> {
    if node.storage_policy == 0 {
        return Ok(None);
    }
    let policy = u8::try_from(node.storage_policy).map_err(|_| {
        HdfsError::Protocol(format!(
            "directory storage policy {} does not fit a byte",
            node.storage_policy
        ))
    })?;
    let serial = strings.xattr(STORAGE_POLICY_XATTR)?;
    Ok(Some(XAttrFeatureProto {
        x_attrs: vec![XAttrCompactProto {
            name: compact_xattr_name(XATTR_NS_SYSTEM, serial),
            value: Some(vec![policy]),
        }],
    }))
}

/// `XAttrFormat.toInt`. `LongBitFormat` lays the fields out from bit 0 as
/// reserved (5), namespace extension (1), name serial (24), namespace (2).
fn compact_xattr_name(namespace: u32, serial: u32) -> u32 {
    let ns = namespace & 0b11;
    let ns_ext = (namespace >> 2) & 0b1;
    (ns << 30) | (ns_ext << 5) | ((serial & 0x00FF_FFFF) << 6)
}

fn unpack_xattr_name(record: u32) -> (u32, u32) {
    let ns = (record >> 30) & 0b11;
    let ns_ext = (record >> 5) & 0b1;
    let serial = (record >> 6) & 0x00FF_FFFF;
    (ns | (ns_ext << 2), serial)
}

struct StringIds {
    users: BTreeMap<String, u32>,
    groups: BTreeMap<String, u32>,
    xattrs: BTreeMap<String, u32>,
}

impl StringIds {
    fn from_namespace(namespace: &Namespace) -> Result<Self, HdfsError> {
        let mut users = BTreeMap::new();
        let mut groups = BTreeMap::new();
        let mut xattrs = BTreeMap::new();
        let mut next_user = 1u32;
        let mut next_group = 1u32;
        let mut saw_directory_policy = false;
        for node in namespace.nodes.values() {
            if !users.contains_key(&node.user) {
                users.insert(node.user.clone(), next_user);
                next_user = next_user
                    .checked_add(1)
                    .ok_or_else(|| HdfsError::Protocol("user string table overflowed".into()))?;
            }
            if !groups.contains_key(&node.group) {
                groups.insert(node.group.clone(), next_group);
                next_group = next_group
                    .checked_add(1)
                    .ok_or_else(|| HdfsError::Protocol("group string table overflowed".into()))?;
            }
            if node.kind == Kind::Directory && node.storage_policy != 0 {
                saw_directory_policy = true;
            }
        }
        if saw_directory_policy {
            xattrs.insert(STORAGE_POLICY_XATTR.to_string(), 1);
        }
        Ok(Self {
            users,
            groups,
            xattrs,
        })
    }

    fn user(&self, name: &str) -> Result<u32, HdfsError> {
        self.users
            .get(name)
            .copied()
            .ok_or_else(|| HdfsError::Protocol(format!("user {name} has no string id")))
    }

    fn group(&self, name: &str) -> Result<u32, HdfsError> {
        self.groups
            .get(name)
            .copied()
            .ok_or_else(|| HdfsError::Protocol(format!("group {name} has no string id")))
    }

    fn xattr(&self, name: &str) -> Result<u32, HdfsError> {
        self.xattrs
            .get(name)
            .copied()
            .ok_or_else(|| HdfsError::Protocol(format!("xattr {name} has no string id")))
    }

    fn entries(&self) -> Vec<(u32, String)> {
        let mut entries = Vec::new();
        for (name, serial) in &self.users {
            entries.push((table_id(USER_TABLE, *serial), name.clone()));
        }
        for (name, serial) in &self.groups {
            entries.push((table_id(GROUP_TABLE, *serial), name.clone()));
        }
        for (name, serial) in &self.xattrs {
            entries.push((table_id(XATTR_TABLE, *serial), name.clone()));
        }
        entries.sort_by_key(|(id, _)| *id);
        entries
    }
}

fn table_id(table: u32, serial: u32) -> u32 {
    (table << (32 - STRING_MASK_BITS)) | serial
}

/// Signed lexicographic order, matching `DFSUtilClient.compareBytes`.
fn cmp_signed_bytes(left: &[u8], right: &[u8]) -> std::cmp::Ordering {
    let shared = left.len().min(right.len());
    for index in 0..shared {
        match (left[index] as i8).cmp(&(right[index] as i8)) {
            std::cmp::Ordering::Equal => {}
            order => return order,
        }
    }
    left.len().cmp(&right.len())
}

fn commit(
    file: &mut File,
    sections: &mut Vec<Section>,
    name: &str,
    start: u64,
) -> Result<(), HdfsError> {
    let end = position(file)?;
    sections.push(Section {
        name: Some(name.to_string()),
        length: Some(end.saturating_sub(start)),
        offset: Some(start),
    });
    Ok(())
}

fn position(file: &mut File) -> Result<u64, HdfsError> {
    file.stream_position()
        .map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))
}

fn write_message(file: &mut File, message: &impl Message) -> Result<(), HdfsError> {
    let bytes = delimited_bytes(message)?;
    file.write_all(&bytes)
        .map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))
}

fn delimited_bytes(message: &impl Message) -> Result<Vec<u8>, HdfsError> {
    if message.encoded_len() > MAX_MESSAGE {
        return Err(HdfsError::Protocol("fsimage message exceeds 8 MiB".into()));
    }
    let mut bytes = Vec::new();
    message
        .encode_length_delimited(&mut bytes)
        .map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))?;
    Ok(bytes)
}

fn read_summary(file: &mut File, length: u64) -> Result<FileSummary, HdfsError> {
    file.seek(SeekFrom::Start(length - 4))
        .map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))?;
    let mut raw = [0u8; 4];
    file.read_exact(&mut raw)
        .map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))?;
    let summary_len = u64::from(u32::from_be_bytes(raw));
    if summary_len == 0 || summary_len > length - 4 || summary_len > MAX_MESSAGE as u64 {
        return Err(HdfsError::Protocol(
            "fsimage summary length is corrupt".into(),
        ));
    }
    file.seek(SeekFrom::Start(length - 4 - summary_len))
        .map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))?;
    let mut bytes = vec![0u8; usize::try_from(summary_len).unwrap_or(0)];
    file.read_exact(&mut bytes)
        .map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))?;
    FileSummary::decode_length_delimited(bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(format!("fsimage summary: {err}")))
}

fn section(summary: &FileSummary, name: &str) -> Option<(u64, u64)> {
    summary.sections.iter().find_map(|section| {
        if section.name.as_deref() == Some(name) {
            Some((section.offset.unwrap_or(0), section.length.unwrap_or(0)))
        } else {
            None
        }
    })
}

fn load_name_system(
    file: &mut File,
    namespace: &mut Namespace,
    offset: u64,
    length: u64,
) -> Result<(), HdfsError> {
    let mut remaining = length;
    seek(file, offset)?;
    let message = read_message::<NameSystemSection>(file, &mut remaining)?;
    expect_consumed(remaining, "NS_INFO")?;
    let namespace_id = i32::try_from(message.namespace_id.unwrap_or(0))
        .map_err(|_| HdfsError::Protocol("namespace id does not fit a Java int".into()))?;
    namespace.namespace_id = namespace_id;
    namespace.genstamp_v1 = message.genstamp_v1.unwrap_or(0);
    namespace.genstamp_v2 = message.genstamp_v2.unwrap_or(0);
    namespace.genstamp_v1_limit = message.genstamp_v1_limit.unwrap_or(0);
    namespace.last_block_id = message.last_allocated_block_id.unwrap_or(0);
    namespace.last_striped_block_id = message.last_allocated_striped_block_id.unwrap_or(0);
    namespace.txid = message.transaction_id.unwrap_or(0);
    namespace.rolling_upgrade_start = message.rolling_upgrade_start_time;
    Ok(())
}

fn load_erasure_coding(
    file: &mut File,
    namespace: &mut Namespace,
    offset: u64,
    length: u64,
) -> Result<(), HdfsError> {
    let mut remaining = length;
    seek(file, offset)?;
    let message = read_message::<ErasureCodingSection>(file, &mut remaining)?;
    expect_consumed(remaining, "ERASURE_CODING")?;
    namespace.erasure_policies = message.policies;
    Ok(())
}

fn load_snapshot_header(
    file: &mut File,
    namespace: &mut Namespace,
    offset: u64,
    length: u64,
) -> Result<(), HdfsError> {
    let mut remaining = length;
    seek(file, offset)?;
    let message = read_message::<SnapshotSection>(file, &mut remaining)?;
    if message.num_snapshots.unwrap_or(0) > 0 || !message.snapshottable_dir.is_empty() {
        return Err(HdfsError::Protocol(
            "fsimage has snapshots this standby does not checkpoint".into(),
        ));
    }
    expect_consumed(remaining, "SNAPSHOT")?;
    namespace.snapshot_counter = message.snapshot_counter.unwrap_or(0);
    Ok(())
}

fn load_secret(file: &mut File, offset: u64, length: u64) -> Result<(), HdfsError> {
    let mut remaining = length;
    seek(file, offset)?;
    let message = read_message::<SecretManagerSection>(file, &mut remaining)?;
    if message.num_keys.unwrap_or(0) > 0 || message.num_tokens.unwrap_or(0) > 0 {
        return Err(HdfsError::Protocol(
            "fsimage has delegation tokens this standby does not checkpoint".into(),
        ));
    }
    expect_consumed(remaining, "SECRET_MANAGER")
}

fn load_cache(file: &mut File, offset: u64, length: u64) -> Result<(), HdfsError> {
    let mut remaining = length;
    seek(file, offset)?;
    let message = read_message::<CacheManagerSection>(file, &mut remaining)?;
    if message.num_pools > 0 || message.num_directives > 0 {
        return Err(HdfsError::Protocol(
            "fsimage has cache pools this standby does not checkpoint".into(),
        ));
    }
    expect_consumed(remaining, "CACHE_MANAGER")
}

fn reject_payload(name: &str, length: u64) -> Result<(), HdfsError> {
    if length == 0 {
        Ok(())
    } else {
        Err(HdfsError::Protocol(format!(
            "{name} is not empty; this standby would drop it"
        )))
    }
}

fn load_strings(
    file: &mut File,
    summary: &FileSummary,
) -> Result<BTreeMap<u32, String>, HdfsError> {
    let (offset, length) = section(summary, "STRING_TABLE")
        .ok_or_else(|| HdfsError::Protocol("fsimage has no STRING_TABLE".into()))?;
    let mut remaining = length;
    seek(file, offset)?;
    let header = read_message::<StringTableSection>(file, &mut remaining)?;
    if header.mask_bits.unwrap_or(0) != STRING_MASK_BITS {
        return Err(HdfsError::Protocol(
            "fsimage string table mask is not the Hadoop 3.5.0 value".into(),
        ));
    }
    let count = header.num_entry.unwrap_or(0) as usize;
    let mut strings = BTreeMap::new();
    for _ in 0..count {
        let entry = read_message::<StringEntry>(file, &mut remaining)?;
        let id = entry.id.unwrap_or(0);
        let value = entry
            .r#str
            .ok_or_else(|| HdfsError::Protocol("string table entry has no value".into()))?;
        strings.insert(id, value);
    }
    expect_consumed(remaining, "STRING_TABLE")?;
    Ok(strings)
}

fn load_inodes(
    file: &mut File,
    namespace: &mut Namespace,
    summary: &FileSummary,
    strings: &BTreeMap<u32, String>,
) -> Result<(), HdfsError> {
    let (offset, length) = section(summary, "INODE")
        .ok_or_else(|| HdfsError::Protocol("fsimage has no INODE section".into()))?;
    let mut remaining = length;
    seek(file, offset)?;
    let header = read_message::<INodeSection>(file, &mut remaining)?;
    namespace.last_inode_id = header.last_inode_id.unwrap_or(namespace.last_inode_id);
    let count = header.num_inodes.unwrap_or(0);
    namespace.nodes.clear();
    for _ in 0..count {
        let inode = read_message::<INode>(file, &mut remaining)?;
        let node = node_from_message(&inode, strings)?;
        if namespace.nodes.insert(node.id, node).is_some() {
            return Err(HdfsError::Protocol(format!(
                "fsimage repeats inode {}",
                inode.id
            )));
        }
    }
    expect_consumed(remaining, "INODE")?;
    Ok(())
}

fn node_from_message(inode: &INode, strings: &BTreeMap<u32, String>) -> Result<Node, HdfsError> {
    let name = inode
        .name
        .as_ref()
        .map(|bytes| {
            String::from_utf8(bytes.clone())
                .map_err(|_| HdfsError::Protocol("inode name is not UTF-8".into()))
        })
        .transpose()?
        .unwrap_or_default();
    let kind = match Type::try_from(inode.r#type)
        .map_err(|_| HdfsError::Protocol(format!("inode {} has type {}", inode.id, inode.r#type)))?
    {
        Type::Directory => Kind::Directory,
        Type::File => Kind::File,
        Type::Symlink => Kind::Symlink,
    };
    let (user, group, mode, mtime, atime, extra) = match kind {
        Kind::Directory => {
            let dir = inode.directory.as_ref().ok_or_else(|| {
                HdfsError::Protocol(format!("inode {} has no directory body", inode.id))
            })?;
            if dir.acl.is_some() || dir.type_quotas.is_some() {
                return Err(HdfsError::Protocol(format!(
                    "inode {} has ACLs or storage-type quotas",
                    inode.id
                )));
            }
            let policy = directory_storage_policy(inode.id, dir, strings)?;
            let (user, group, mode) = names(strings, dir.permission.unwrap_or(0))?;
            (
                user,
                group,
                mode,
                dir.modification_time.unwrap_or(0),
                0,
                Extra::dir(
                    dir.ns_quota.unwrap_or(u64::MAX) as i64,
                    dir.ds_quota.unwrap_or(u64::MAX) as i64,
                    policy,
                ),
            )
        }
        Kind::File => {
            let file = inode.file.as_ref().ok_or_else(|| {
                HdfsError::Protocol(format!("inode {} has no file body", inode.id))
            })?;
            if file.acl.is_some()
                || file.x_attrs.is_some()
                || file.erasure_coding_policy_id.unwrap_or(0) != 0
                || file.block_type.unwrap_or(0) != 0
            {
                return Err(HdfsError::Protocol(format!(
                    "inode {} is not a replicated file this standby can checkpoint",
                    inode.id
                )));
            }
            let (user, group, mode) = names(strings, file.permission.unwrap_or(0))?;
            (
                user,
                group,
                mode,
                file.modification_time.unwrap_or(0),
                file.access_time.unwrap_or(0),
                Extra::file(file)?,
            )
        }
        Kind::Symlink => {
            let link = inode.symlink.as_ref().ok_or_else(|| {
                HdfsError::Protocol(format!("inode {} has no symlink body", inode.id))
            })?;
            let (user, group, mode) = names(strings, link.permission.unwrap_or(0))?;
            let target = link
                .target
                .as_ref()
                .map(|bytes| {
                    String::from_utf8(bytes.clone())
                        .map_err(|_| HdfsError::Protocol("symlink target is not UTF-8".into()))
                })
                .transpose()?
                .unwrap_or_default();
            (
                user,
                group,
                mode,
                link.modification_time.unwrap_or(0),
                link.access_time.unwrap_or(0),
                Extra::symlink(target),
            )
        }
    };
    Ok(Node {
        id: inode.id,
        parent: None,
        name,
        kind,
        user,
        group,
        mode,
        mtime,
        atime,
        replication: extra.replication,
        block_size: extra.block_size,
        blocks: extra.blocks,
        client_name: extra.client_name,
        client_machine: extra.client_machine,
        storage_policy: extra.storage_policy,
        ns_quota: extra.ns_quota,
        ds_quota: extra.ds_quota,
        target: extra.target,
        child_ids: Vec::new(),
    })
}

struct Extra {
    replication: u32,
    block_size: u64,
    blocks: Vec<BlockMeta>,
    client_name: Option<String>,
    client_machine: Option<String>,
    storage_policy: u32,
    ns_quota: i64,
    ds_quota: i64,
    target: String,
}

impl Extra {
    fn dir(ns_quota: i64, ds_quota: i64, storage_policy: u32) -> Self {
        Self {
            replication: 0,
            block_size: 0,
            blocks: Vec::new(),
            client_name: None,
            client_machine: None,
            storage_policy,
            ns_quota,
            ds_quota,
            target: String::new(),
        }
    }

    fn file(file: &INodeFile) -> Result<Self, HdfsError> {
        let mut blocks = Vec::new();
        for block in &file.blocks {
            blocks.push(BlockMeta {
                id: block.block_id,
                num_bytes: block.num_bytes.unwrap_or(0),
                gen_stamp: block.gen_stamp,
            });
        }
        let (client_name, client_machine) = match &file.file_uc {
            Some(lease) => (lease.client_name.clone(), lease.client_machine.clone()),
            None => (None, None),
        };
        Ok(Self {
            replication: file.replication.unwrap_or(0),
            block_size: file.preferred_block_size.unwrap_or(0),
            blocks,
            client_name,
            client_machine,
            storage_policy: file.storage_policy_id.unwrap_or(0),
            ns_quota: -1,
            ds_quota: -1,
            target: String::new(),
        })
    }

    fn symlink(target: String) -> Self {
        Self {
            replication: 0,
            block_size: 0,
            blocks: Vec::new(),
            client_name: None,
            client_machine: None,
            storage_policy: 0,
            ns_quota: -1,
            ds_quota: -1,
            target,
        }
    }
}

fn names(
    strings: &BTreeMap<u32, String>,
    permission: u64,
) -> Result<(String, String, u16), HdfsError> {
    let (user_id, group_id, mode) = unpack_permission(permission);
    let user = lookup_string(strings, USER_TABLE, user_id)?;
    let group = lookup_string(strings, GROUP_TABLE, group_id)?;
    Ok((user, group, mode))
}

fn directory_storage_policy(
    inode_id: u64,
    dir: &INodeDirectory,
    strings: &BTreeMap<u32, String>,
) -> Result<u32, HdfsError> {
    let Some(feature) = &dir.x_attrs else {
        return Ok(0);
    };
    if feature.x_attrs.len() != 1 {
        return Err(HdfsError::Protocol(format!(
            "inode {inode_id} has xattrs this standby cannot apply"
        )));
    }
    let xattr = &feature.x_attrs[0];
    let (namespace, serial) = unpack_xattr_name(xattr.name);
    if namespace != XATTR_NS_SYSTEM {
        return Err(HdfsError::Protocol(format!(
            "inode {inode_id} xattr namespace {namespace} is not system"
        )));
    }
    let name = lookup_string(strings, XATTR_TABLE, serial)?;
    if name != STORAGE_POLICY_XATTR {
        return Err(HdfsError::Protocol(format!(
            "inode {inode_id} has xattr {name}"
        )));
    }
    let value = xattr.value.as_deref().unwrap_or(&[]);
    let [policy] = value else {
        return Err(HdfsError::Protocol(format!(
            "inode {inode_id} storage policy xattr is not one byte"
        )));
    };
    Ok(u32::from(*policy))
}

fn lookup_string(
    strings: &BTreeMap<u32, String>,
    table: u32,
    serial: u32,
) -> Result<String, HdfsError> {
    let id = table_id(table, serial);
    strings
        .get(&id)
        .cloned()
        .ok_or_else(|| HdfsError::Protocol(format!("string id {id} is not in the string table")))
}

fn load_directories(
    file: &mut File,
    namespace: &mut Namespace,
    summary: &FileSummary,
) -> Result<(), HdfsError> {
    let Some((offset, length)) = section(summary, "INODE_DIR") else {
        return Ok(());
    };
    let mut remaining = length;
    seek(file, offset)?;
    while remaining > 0 {
        let entry = read_message::<DirEntry>(file, &mut remaining)?;
        if !entry.ref_children.is_empty() {
            return Err(HdfsError::Protocol(
                "fsimage directory lists snapshot references".into(),
            ));
        }
        let parent = entry.parent.unwrap_or(0);
        if !namespace.nodes.contains_key(&parent) {
            return Err(HdfsError::Protocol(format!(
                "directory entry parent {parent} is missing"
            )));
        }
        for child in entry.children {
            link_child(namespace, parent, child)?;
        }
    }
    Ok(())
}

fn link_child(namespace: &mut Namespace, parent: u64, child: u64) -> Result<(), HdfsError> {
    let name = namespace
        .nodes
        .get(&child)
        .ok_or_else(|| HdfsError::Protocol(format!("directory child {child} is missing")))?
        .name
        .clone();
    if namespace
        .nodes
        .get(&child)
        .and_then(|node| node.parent)
        .is_some()
    {
        return Err(HdfsError::Protocol(format!(
            "inode {child} has two parents"
        )));
    }
    if let Some(node) = namespace.nodes.get_mut(&child) {
        node.parent = Some(parent);
    }
    if let Some(node) = namespace.nodes.get_mut(&parent) {
        node.child_ids.push(child);
    }
    if namespace.adopt(parent, name.clone(), child).is_some() {
        return Err(HdfsError::Protocol(format!(
            "directory {parent} repeats name {name}"
        )));
    }
    Ok(())
}

fn load_leases(
    file: &mut File,
    namespace: &mut Namespace,
    summary: &FileSummary,
) -> Result<(), HdfsError> {
    let Some((offset, length)) = section(summary, "FILES_UNDERCONSTRUCTION") else {
        return Ok(());
    };
    let mut remaining = length;
    seek(file, offset)?;
    while remaining > 0 {
        let entry = read_message::<FileUnderConstructionEntry>(file, &mut remaining)?;
        let id = entry.inode_id.unwrap_or(0);
        let path = entry.full_path.unwrap_or_default();
        let actual = namespace.full_path(id)?;
        if actual != path {
            return Err(HdfsError::Protocol(format!(
                "lease for inode {id} says {path}, tree says {actual}"
            )));
        }
    }
    Ok(())
}

fn seek(file: &mut File, offset: u64) -> Result<(), HdfsError> {
    file.seek(SeekFrom::Start(offset))
        .map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))?;
    Ok(())
}

fn expect_consumed(remaining: u64, name: &str) -> Result<(), HdfsError> {
    if remaining == 0 {
        Ok(())
    } else {
        Err(HdfsError::Protocol(format!(
            "{name} has {remaining} unread bytes"
        )))
    }
}

fn read_message<M: Message + Default>(
    file: &mut File,
    remaining: &mut u64,
) -> Result<M, HdfsError> {
    let len = read_varint(file, remaining)?;
    if len > MAX_MESSAGE as u64 || len > *remaining {
        return Err(HdfsError::Protocol(
            "fsimage message exceeds its section".into(),
        ));
    }
    let mut bytes = vec![0u8; usize::try_from(len).unwrap_or(0)];
    file.read_exact(&mut bytes)
        .map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))?;
    *remaining -= len;
    M::decode(bytes.as_slice()).map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))
}

fn read_varint(file: &mut File, remaining: &mut u64) -> Result<u64, HdfsError> {
    let mut value = 0u64;
    let mut shift = 0;
    for _ in 0..10 {
        if *remaining == 0 {
            return Err(HdfsError::Protocol("fsimage varint ended early".into()));
        }
        let mut byte = [0u8; 1];
        file.read_exact(&mut byte)
            .map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))?;
        *remaining -= 1;
        value |= u64::from(byte[0] & 0x7f) << shift;
        if byte[0] & 0x80 == 0 {
            return Ok(value);
        }
        shift += 7;
    }
    Err(HdfsError::Protocol("fsimage varint is too long".into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::namespace::{Namespace, ROOT_INODE_ID};
    use hdfs_proto::vendor::hadoop::hdfs::ErasureCodingPolicyProto;

    #[test]
    fn children_are_stored_in_name_order_and_policies_round_trip() {
        let mut namespace = Namespace::fresh(7);
        namespace
            .mkdir(16_386, "/z", 1, "hadoop", "hadoop", 0o755)
            .unwrap();
        namespace
            .mkdir(16_387, "/a", 1, "hadoop", "hadoop", 0o755)
            .unwrap();
        namespace
            .mkdir(16_388, "/é", 1, "hadoop", "hadoop", 0o755)
            .unwrap();
        namespace.set_storage_policy("/a", 7).unwrap();
        namespace.erasure_policies.push(ErasureCodingPolicyProto {
            name: Some("RS-6-3-1024k".to_string()),
            schema: None,
            cell_size: Some(1_048_576),
            id: 1,
            state: Some(1),
        });
        let dir = std::env::temp_dir().join(format!("hdfs-img-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("fsimage");
        let mut file = std::fs::File::create(&path).unwrap();
        write_image(&namespace, &mut file).unwrap();
        drop(file);
        let loaded = read_image(&path).unwrap();
        let root = loaded.nodes.get(&ROOT_INODE_ID).unwrap();
        let names: Vec<_> = root
            .child_ids
            .iter()
            .map(|id| loaded.nodes.get(id).unwrap().name.as_str())
            .collect();
        assert_eq!(names, ["é", "a", "z"]);
        assert_eq!(loaded.erasure_policies.len(), 1);
        assert_eq!(loaded.erasure_policies[0].id, 1);
        let policy_dir = loaded.nodes.values().find(|node| node.name == "a").unwrap();
        assert_eq!(policy_dir.storage_policy, 7);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
