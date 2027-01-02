//! Hadoop 3.5.0 fsimage.
//!
//! `FSImageFormatProtobuf.Saver.saveInternal` writes `HDFSIMG1`, then delimited
//! section messages, then a delimited `FileSummary` and the big-endian length
//! of that delimited summary. Section offsets are from the start of the file.
//! The summary's `layoutVersion` is the unsigned bits of `-67`. Compression is
//! omitted, which Java reads as an uncompressed image.
//!
//! ACLs, general xattrs, snapshots, delegation tokens, and erasure-coding
//! policies are written in the same sections Java's standby checkpoints.
//! A section or an inode this standby cannot rebuild is an error, and no
//! partial image is published over the previous checkpoint. `INODE_SUB`,
//! `INODE_DIR_SUB`, `INODE_REFERENCE_SUB`, and `EXTENDED_ACL` are refused.
//! Storage-type quotas and cache pools are written when replay stored them.
//! An empty `CACHE_MANAGER` section is written only when the loaded image already had one.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use hdfs_journalnode::LAYOUT_VERSION;
use hdfs_proto::vendor::hadoop::hdfs::fsimage::file_summary::Section;
use hdfs_proto::vendor::hadoop::hdfs::fsimage::files_under_construction_section::FileUnderConstructionEntry;
use hdfs_proto::vendor::hadoop::hdfs::fsimage::i_node_directory_section::DirEntry;
use hdfs_proto::vendor::hadoop::hdfs::fsimage::i_node_reference_section::INodeReference as PbInodeReference;
use hdfs_proto::vendor::hadoop::hdfs::fsimage::i_node_section::i_node::Type;
use hdfs_proto::vendor::hadoop::hdfs::fsimage::i_node_section::{
    AclFeatureProto, FileUnderConstructionFeature, INode, INodeDirectory, INodeFile, INodeSymlink,
    QuotaByStorageTypeEntryProto, QuotaByStorageTypeFeatureProto, XAttrCompactProto,
    XAttrFeatureProto,
};
use hdfs_proto::vendor::hadoop::hdfs::fsimage::secret_manager_section::{
    DelegationKey, PersistToken,
};
use hdfs_proto::vendor::hadoop::hdfs::fsimage::snapshot_diff_section::diff_entry::Type as DiffType;
use hdfs_proto::vendor::hadoop::hdfs::fsimage::snapshot_diff_section::{
    CreatedListEntry, DiffEntry, DirectoryDiff, FileDiff,
};
use hdfs_proto::vendor::hadoop::hdfs::fsimage::snapshot_section::Snapshot;
use hdfs_proto::vendor::hadoop::hdfs::fsimage::string_table_section::Entry as StringEntry;
use hdfs_proto::vendor::hadoop::hdfs::fsimage::{
    CacheManagerSection, ErasureCodingSection, FileSummary, INodeSection, NameSystemSection,
    SecretManagerSection, SnapshotSection, StringTableSection,
};
use hdfs_proto::vendor::hadoop::hdfs::{
    BlockProto, BlockTypeProto, CacheDirectiveInfoExpirationProto, CacheDirectiveInfoProto,
    CachePoolInfoProto, StorageTypeProto,
};
use hdfs_proto::HdfsError;
use prost::Message;

use crate::namespace::{
    pack_permission, unpack_permission, AclRecord, BlockMeta, DelegKey, DelegToken, Kind,
    Namespace, Node, TakenSnapshot, XAttrRecord, ROOT_INODE_ID,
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
    let snap_plan = build_snapshot_image_plan(namespace, &strings)?;
    let mut ref_list: Vec<PbInodeReference> = Vec::new();
    save_inodes(
        namespace,
        &snap_plan.extra_inodes,
        &strings,
        file,
        &mut sections,
    )?;
    save_directories(namespace, &snap_plan, &mut ref_list, file, &mut sections)?;
    save_under_construction(namespace, file, &mut sections)?;
    save_snapshot(
        namespace,
        &snap_plan,
        &strings,
        &mut ref_list,
        file,
        &mut sections,
    )?;
    save_inode_references(&ref_list, file, &mut sections)?;
    save_secret_manager(namespace, file, &mut sections)?;
    save_cache_manager(namespace, file, &mut sections)?;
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

pub fn read_image(path: &Path) -> Result<Namespace, HdfsError> {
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
            "SNAPSHOT" | "SNAPSHOT_DIFF" | "SNAPSHOT_DIFF_SUB" | "SECRET_MANAGER"
            | "INODE_REFERENCE" => {}
            "CACHE_MANAGER" => load_cache(&mut file, &mut namespace, offset, section_len)?,
            "INODE_SUB" | "INODE_DIR_SUB" | "INODE_REFERENCE_SUB" | "EXTENDED_ACL" => {
                tracing::error!(
                    section = name,
                    "refusing to checkpoint; this image section is not applied"
                );
                return Err(HdfsError::Protocol(format!(
                    "{} has a {name} section this standby cannot apply, so no checkpoint was written",
                    path.display()
                )));
            }
            other => {
                tracing::error!(
                    section = other,
                    "refusing to checkpoint; this image section is unknown"
                );
                return Err(HdfsError::Protocol(format!(
                    "{} has unknown fsimage section {other}, so no checkpoint was written",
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
    let loaded_strings = load_strings(&mut file, &summary)?;
    let strings = &loaded_strings.by_id;
    load_inodes(&mut file, &mut namespace, &summary, strings)?;
    let ref_list = load_inode_references(&mut file, &namespace, &summary)?;
    load_directories(&mut file, &mut namespace, &summary, &ref_list)?;
    load_snapshots(&mut file, &mut namespace, &summary, strings, &ref_list)?;
    load_secret(&mut file, &mut namespace, &summary)?;
    load_leases(&mut file, &mut namespace, &summary)?;
    namespace.string_table = loaded_strings.order;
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
    namespace.rebuild_uc_index();
    namespace.rebuild_encryption_zones();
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
            policies: crate::erasure_coding::persisted_policies(namespace),
        },
    )?;
    commit(file, sections, "ERASURE_CODING", start)
}

fn save_inodes(
    namespace: &Namespace,
    extra_inodes: &BTreeMap<u64, Node>,
    strings: &StringIds,
    file: &mut File,
    sections: &mut Vec<Section>,
) -> Result<(), HdfsError> {
    let start = position(file)?;
    let total = namespace.nodes.len() + extra_inodes.len();
    let header = INodeSection {
        last_inode_id: Some(namespace.last_inode_id),
        num_inodes: Some(u64::try_from(total).unwrap_or(0)),
    };
    write_message(file, &header)?;
    for node in namespace.nodes.values() {
        write_message(file, &inode_message(node, strings)?)?;
    }
    for node in extra_inodes.values() {
        write_message(file, &inode_message(node, strings)?)?;
    }
    commit(file, sections, "INODE", start)
}

fn save_directories(
    namespace: &Namespace,
    plan: &SnapshotImagePlan,
    ref_list: &mut Vec<PbInodeReference>,
    file: &mut File,
    sections: &mut Vec<Section>,
) -> Result<(), HdfsError> {
    let start = position(file)?;
    let extra_inodes = &plan.extra_inodes;
    let lookup_name = |id: &u64| -> &[u8] {
        namespace
            .nodes
            .get(id)
            .or_else(|| extra_inodes.get(id))
            .map(|n| n.name.as_bytes())
            .unwrap_or(b"")
    };
    for (is_live, node) in namespace
        .nodes
        .values()
        .map(|n| (true, n))
        .chain(extra_inodes.values().map(|n| (false, n)))
    {
        if node.kind != Kind::Directory || node.child_ids.is_empty() {
            continue;
        }
        let mut sorted: Vec<u64> = node.child_ids.iter().copied().collect();
        // `INode.compareTo` uses Guava's signed-byte lexicographic order.
        // UTF-8 bytes at or above 0x80 sort before ASCII.
        sorted.sort_by(|left, right| cmp_signed_bytes(lookup_name(left), lookup_name(right)));
        let mut children = Vec::with_capacity(sorted.len());
        let mut ref_children = Vec::new();
        for child_id in sorted {
            if is_live && plan.ref_inodes.contains(&child_id) {
                let dst_snap_id = namespace
                    .dst_references
                    .get(&child_id)
                    .copied()
                    .unwrap_or(crate::namespace::SNAPSHOT_CURRENT_STATE_ID);
                let ref_idx = u32::try_from(ref_list.len())
                    .map_err(|_| HdfsError::Protocol("INodeReference index exceeds u32".into()))?;
                ref_list.push(PbInodeReference {
                    referred_id: Some(child_id),
                    name: None,
                    dst_snapshot_id: Some(dst_snap_id),
                    last_snapshot_id: None,
                });
                ref_children.push(ref_idx);
            } else {
                children.push(child_id);
            }
        }
        write_message(
            file,
            &DirEntry {
                parent: Some(node.id),
                children,
                ref_children,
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

enum PlannedDeletedRef {
    WithName {
        referred_id: u64,
        name: Vec<u8>,
        last_snapshot_id: u32,
    },
}

struct PlannedDirDiff {
    diff: DirectoryDiff,
    created: Vec<Vec<u8>>,
    deleted_refs: Vec<PlannedDeletedRef>,
}

struct SnapshotImagePlan {
    extra_inodes: BTreeMap<u64, Node>,
    ref_inodes: std::collections::BTreeSet<u64>,
    dir_diffs: Vec<(u64, Vec<PlannedDirDiff>)>,
    file_diffs: Vec<(u64, Vec<FileDiff>)>,
    has_rich_diffs: bool,
}

/// Children of a deleted directory that Hadoop keeps in the image.
///
/// DirectoryWithSnapshotFeature.cleanDirectory destroys the created list of
/// the directory's last diff when the current directory is deleted. The last
/// diff belongs to the newest snapshot that contains the directory, so a child
/// survives only if that snapshot listed it under this directory with the same
/// name. Children created after that snapshot, moved in, or renamed are gone.
fn deleted_directory_kept_children(namespace: &Namespace, dir_id: u64) -> Vec<u64> {
    let Some(saved) = namespace.snapshot_deleted.get(&dir_id) else {
        return Vec::new();
    };
    let mut newest: Option<&TakenSnapshot> = None;
    for node in namespace.nodes.values() {
        for snap in &node.snapshots {
            if snap.tree.values().any(|c| c.id == dir_id) && newest.is_none_or(|n| snap.id > n.id) {
                newest = Some(snap);
            }
        }
    }
    let Some(snap) = newest else {
        return Vec::new();
    };
    let Some((dir_rel, dir_sn)) = snap.tree.iter().find(|(_, c)| c.id == dir_id) else {
        return Vec::new();
    };
    let mut kept = Vec::new();
    for &cid in &saved.child_ids {
        if namespace.nodes.contains_key(&cid) {
            continue;
        }
        let child_name = namespace
            .snapshot_deleted
            .get(&cid)
            .map(|c| c.name.as_str());
        let in_snapshot = dir_sn.children.iter().any(|cname| {
            let crel = if dir_rel.is_empty() {
                cname.clone()
            } else {
                format!("{dir_rel}/{cname}")
            };
            snap.tree
                .get(&crel)
                .is_some_and(|csn| csn.id == cid && child_name == Some(cname.as_str()))
        });
        if in_snapshot {
            kept.push(cid);
        }
    }
    kept
}

/// Current metadata of a block id from live files, deleted snapshot files, or
/// a pending copy-on-truncate.
fn current_block_meta(namespace: &Namespace, id: u64) -> Option<crate::namespace::BlockMeta> {
    if let Some(b) = namespace.image_block_meta.get(&id) {
        return Some(b.clone());
    }
    for node in namespace
        .nodes
        .values()
        .chain(namespace.snapshot_deleted.values())
    {
        if node.kind == Kind::File {
            if let Some(b) = node.blocks.iter().find(|b| b.id == id) {
                return Some(b.clone());
            }
        }
    }
    namespace
        .pending_truncates
        .values()
        .find(|e| e.old_block.id == id)
        .map(|e| e.old_block.clone())
}

fn build_snapshot_image_plan(
    namespace: &Namespace,
    strings: &StringIds,
) -> Result<SnapshotImagePlan, HdfsError> {
    let mut plan = SnapshotImagePlan {
        extra_inodes: BTreeMap::new(),
        ref_inodes: std::collections::BTreeSet::new(),
        dir_diffs: Vec::new(),
        file_diffs: Vec::new(),
        has_rich_diffs: false,
    };
    if !namespace.has_snapshots() {
        return Ok(plan);
    }

    let mut dirs: Vec<u64> = namespace
        .nodes
        .values()
        .filter(|node| !node.snapshots.is_empty())
        .map(|node| node.id)
        .collect();
    dirs.sort_unstable();

    // Determine which inodes need INodeReference (WithName / DstReference):
    // any inode in dst_references, or any inode that appears under >1 distinct
    // (parent_id, local_name) across snapshots and the live namespace.
    let mut occurrences: BTreeMap<u64, std::collections::BTreeSet<(Option<u64>, String)>> =
        BTreeMap::new();
    for (&id, node) in &namespace.nodes {
        occurrences
            .entry(id)
            .or_default()
            .insert((node.parent, node.name.clone()));
    }
    for &root_id in &dirs {
        let node = &namespace.nodes[&root_id];
        for snap in &node.snapshots {
            for (rel, sn) in &snap.tree {
                if sn.kind != Kind::Directory {
                    continue;
                }
                for cname in &sn.children {
                    let crel = if rel.is_empty() {
                        cname.clone()
                    } else {
                        format!("{rel}/{cname}")
                    };
                    if let Some(csn) = snap.tree.get(&crel) {
                        occurrences
                            .entry(csn.id)
                            .or_default()
                            .insert((Some(sn.id), cname.clone()));
                    }
                }
            }
        }
    }
    for &ref_id in namespace.dst_references.keys() {
        plan.ref_inodes.insert(ref_id);
    }
    for (id, locs) in &occurrences {
        if locs.len() > 1 {
            plan.ref_inodes.insert(*id);
        }
    }

    let mut dir_diff_map: BTreeMap<u64, Vec<PlannedDirDiff>> = BTreeMap::new();
    let mut file_diff_map: BTreeMap<u64, Vec<FileDiff>> = BTreeMap::new();

    // Helper to insert a deleted snapshot node and its subtree into extra_inodes.
    // Because snapshots are walked newest-to-oldest, the first insertion captures
    // the inode's latest state before deletion.
    let insert_deleted_subtree =
        |tree: &BTreeMap<String, crate::snapshot::SnapshotNode>,
         rel_path: &str,
         extra: &mut BTreeMap<u64, Node>| {
            let mut stack = vec![rel_path.to_string()];
            while let Some(cur_rel) = stack.pop() {
                let Some(sn) = tree.get(&cur_rel) else {
                    continue;
                };
                if namespace.nodes.contains_key(&sn.id) || extra.contains_key(&sn.id) {
                    continue;
                }
                // The deleted inode keeps the state it had when it was deleted,
                // which can be newer than the snapshot copy in snap.tree.
                let mut temp = match namespace.snapshot_deleted.get(&sn.id) {
                    Some(saved) => {
                        let mut t = saved.clone();
                        t.parent = None;
                        // The name in the snapshot is the one recorded there; a
                        // rename before deletion changes the live name only.
                        t.name = sn.name.clone();
                        t.child_ids.clear();
                        t
                    }
                    None => sn.to_temp_node(),
                };
                if sn.kind == Kind::Directory {
                    let saved_children = namespace
                        .snapshot_deleted
                        .get(&sn.id)
                        .map(|saved| saved.child_ids.clone());
                    if saved_children.is_some() {
                        // Children created after the directory's last snapshot
                        // (including ones moved in or renamed) are destroyed
                        // with the directory, so they are not written.
                        let saved_children = deleted_directory_kept_children(namespace, sn.id);
                        for cid in saved_children {
                            if namespace.nodes.contains_key(&cid) {
                                continue;
                            }
                            temp.child_ids.insert(cid);
                            if extra.contains_key(&cid) {
                                continue;
                            }
                            if let Some((child_rel, _)) = tree.iter().find(|(_, c)| c.id == cid) {
                                stack.push(child_rel.clone());
                            } else if let Some(child) = namespace.snapshot_deleted.get(&cid) {
                                let mut ct = child.clone();
                                ct.parent = None;
                                if ct.kind == Kind::Directory {
                                    ct.child_ids.clear();
                                    for kid in deleted_directory_kept_children(namespace, cid) {
                                        ct.child_ids.insert(kid);
                                        if !extra.contains_key(&kid) {
                                            if let Some((kid_rel, _)) =
                                                tree.iter().find(|(_, c)| c.id == kid)
                                            {
                                                stack.push(kid_rel.clone());
                                            }
                                        }
                                    }
                                }
                                extra.insert(cid, ct);
                            }
                        }
                        // Snapshot children deleted BEFORE this parent directory was
                        // deleted are absent from saved_children, so they do not go
                        // into INODE_DIRECTORY_SECTION (temp.child_ids), but they
                        // must still be written to INODE_SECTION (extra) so this
                        // directory's DirectoryDiff deleted_i_node can restore them
                        // on checkpoint reload.
                        for child_name in &sn.children {
                            let child_rel = if cur_rel.is_empty() {
                                child_name.clone()
                            } else {
                                format!("{cur_rel}/{child_name}")
                            };
                            if let Some(child_sn) = tree.get(&child_rel) {
                                if !temp.child_ids.contains(&child_sn.id)
                                    && !namespace.nodes.contains_key(&child_sn.id)
                                    && !extra.contains_key(&child_sn.id)
                                {
                                    stack.push(child_rel);
                                }
                            }
                        }
                    } else {
                        for child_name in &sn.children {
                            let child_rel = if cur_rel.is_empty() {
                                child_name.clone()
                            } else {
                                format!("{cur_rel}/{child_name}")
                            };
                            if let Some(child_sn) = tree.get(&child_rel) {
                                if !namespace.nodes.contains_key(&child_sn.id)
                                    && !extra.contains_key(&child_sn.id)
                                {
                                    temp.child_ids.insert(child_sn.id);
                                    stack.push(child_rel);
                                }
                            }
                        }
                    }
                }
                extra.insert(temp.id, temp);
            }
        };

    for root_id in dirs {
        let node = &namespace.nodes[&root_id];
        if node.snapshots.iter().all(|s| s.tree.is_empty()) {
            continue;
        }
        plan.has_rich_diffs = true;
        let current_tree = crate::snapshot::capture_subtree(namespace, root_id)?;
        let num_snaps = node.snapshots.len();

        // Walk snapshots newest-to-oldest (Hadoop DirectoryDiffList serialization order).
        for i in (0..num_snaps).rev() {
            let snap = &node.snapshots[i];
            let next_tree = if i + 1 < num_snaps {
                &node.snapshots[i + 1].tree
            } else {
                &current_tree
            };
            let next_by_id: BTreeMap<u64, (&str, &crate::snapshot::SnapshotNode)> = next_tree
                .iter()
                .map(|(r, s)| (s.id, (r.as_str(), s)))
                .collect();

            // DirectoryDiffs for every directory present in snap.tree.
            for (rel, before_dir) in &snap.tree {
                if before_dir.kind != Kind::Directory {
                    continue;
                }
                let is_root = rel.is_empty();
                let mut before_children: BTreeMap<&str, u64> = BTreeMap::new();
                for cname in &before_dir.children {
                    let crel = if rel.is_empty() {
                        cname.clone()
                    } else {
                        format!("{rel}/{cname}")
                    };
                    if let Some(csn) = snap.tree.get(&crel) {
                        before_children.insert(cname.as_str(), csn.id);
                    }
                }

                // Find after_children by directory inode ID (handles renamed directories,
                // including directories renamed outside root_id that are still live).
                let after_children_opt: Option<BTreeMap<&str, u64>> =
                    if let Some(&(next_rel, ad)) = next_by_id.get(&before_dir.id) {
                        let mut map = BTreeMap::new();
                        for cname in &ad.children {
                            let crel = if next_rel.is_empty() {
                                cname.clone()
                            } else {
                                format!("{next_rel}/{cname}")
                            };
                            if let Some(csn) = next_tree.get(&crel) {
                                map.insert(cname.as_str(), csn.id);
                            }
                        }
                        Some(map)
                    } else if let Some((later_tree, later_rel, ad)) =
                        node.snapshots[(i + 1)..num_snaps].iter().find_map(|later| {
                            later
                                .tree
                                .iter()
                                .find(|(_, s)| s.id == before_dir.id && s.kind == Kind::Directory)
                                .map(|(r, s)| (&later.tree, r.as_str(), s))
                        })
                    {
                        let mut map = BTreeMap::new();
                        for cname in &ad.children {
                            let crel = if later_rel.is_empty() {
                                cname.clone()
                            } else {
                                format!("{later_rel}/{cname}")
                            };
                            if let Some(csn) = later_tree.get(&crel) {
                                map.insert(cname.as_str(), csn.id);
                            }
                        }
                        Some(map)
                    } else if let Some(live_dir) = namespace
                        .nodes
                        .get(&before_dir.id)
                        .filter(|n| n.kind == Kind::Directory)
                    {
                        let mut map = BTreeMap::new();
                        for &cid in &live_dir.child_ids {
                            if let Some(cn) = namespace.nodes.get(&cid) {
                                map.insert(cn.name.as_str(), cid);
                            }
                        }
                        Some(map)
                    } else if let Some(del_dir) = namespace
                        .snapshot_deleted
                        .get(&before_dir.id)
                        .filter(|n| n.kind == Kind::Directory)
                    {
                        // A deleted directory's INODE_DIRECTORY_SECTION holds the
                        // children it still had when it was deleted (minus those
                        // created after the latest snapshot, and minus children
                        // still live elsewhere). Comparing before_children against
                        // that set emits deleted_i_node for children deleted before
                        // this parent directory and WithName for renamed-out live
                        // children.
                        let mut map = BTreeMap::new();
                        for cid in deleted_directory_kept_children(namespace, before_dir.id) {
                            if let Some(cn) = namespace.snapshot_deleted.get(&cid) {
                                map.insert(cn.name.as_str(), cid);
                            }
                        }
                        let _ = del_dir;
                        Some(map)
                    } else {
                        None
                    };

                // If this non-root directory itself was deleted in next state, its parent's
                // deleted list captures it into extra_inodes. Any child renamed out before
                // deletion (still live in namespace.nodes) is excluded from extra_inodes.child_ids
                // to avoid two parents, so emit a DirectoryDiff with WithName for those children.
                if !is_root && after_children_opt.is_none() {
                    let mut live_moved_refs: Vec<PlannedDeletedRef> = before_children
                        .iter()
                        .filter(|(_, bid)| namespace.nodes.contains_key(bid))
                        .map(|(cname, bid)| PlannedDeletedRef::WithName {
                            referred_id: *bid,
                            name: cname.as_bytes().to_vec(),
                            last_snapshot_id: snap.id,
                        })
                        .collect();
                    if !live_moved_refs.is_empty() {
                        live_moved_refs.sort_by(|a, b| {
                            let PlannedDeletedRef::WithName { name: an, .. } = a;
                            let PlannedDeletedRef::WithName { name: bn, .. } = b;
                            cmp_signed_bytes(an, bn)
                        });
                        let diff = DirectoryDiff {
                            snapshot_id: Some(snap.id),
                            children_size: Some(
                                u32::try_from(before_dir.children.len()).unwrap_or(0),
                            ),
                            is_snapshot_root: Some(false),
                            name: None,
                            snapshot_copy: None,
                            created_list_size: Some(0),
                            deleted_i_node: Vec::new(),
                            deleted_i_node_ref: Vec::new(),
                        };
                        dir_diff_map
                            .entry(before_dir.id)
                            .or_default()
                            .push(PlannedDirDiff {
                                diff,
                                created: Vec::new(),
                                deleted_refs: live_moved_refs,
                            });
                    }
                    continue;
                }
                let after_children = after_children_opt.unwrap_or_default();

                let mut created: Vec<Vec<u8>> = after_children
                    .iter()
                    .filter(|(name, aid)| before_children.get(*name) != Some(*aid))
                    .map(|(name, _)| name.as_bytes().to_vec())
                    .collect();
                created.sort_by(|a, b| cmp_signed_bytes(a, b));

                let mut deleted_plain: Vec<(&str, u64)> = Vec::new();
                let mut deleted_refs: Vec<PlannedDeletedRef> = Vec::new();
                for (cname, bid) in &before_children {
                    if after_children.get(cname) != Some(bid) {
                        let crel = if rel.is_empty() {
                            (*cname).to_string()
                        } else {
                            format!("{rel}/{cname}")
                        };
                        if plan.ref_inodes.contains(bid) {
                            deleted_refs.push(PlannedDeletedRef::WithName {
                                referred_id: *bid,
                                name: cname.as_bytes().to_vec(),
                                last_snapshot_id: snap.id,
                            });
                            if !namespace.nodes.contains_key(bid) {
                                insert_deleted_subtree(&snap.tree, &crel, &mut plan.extra_inodes);
                            }
                        } else {
                            deleted_plain.push((*cname, *bid));
                            insert_deleted_subtree(&snap.tree, &crel, &mut plan.extra_inodes);
                        }
                    }
                }
                deleted_plain.sort_by(|a, b| cmp_signed_bytes(a.0.as_bytes(), b.0.as_bytes()));
                deleted_refs.sort_by(|a, b| {
                    let PlannedDeletedRef::WithName { name: an, .. } = a;
                    let PlannedDeletedRef::WithName { name: bn, .. } = b;
                    cmp_signed_bytes(an, bn)
                });
                let deleted_ids: Vec<u64> = deleted_plain.into_iter().map(|(_, id)| id).collect();

                if is_root
                    || !created.is_empty()
                    || !deleted_ids.is_empty()
                    || !deleted_refs.is_empty()
                {
                    let diff = DirectoryDiff {
                        snapshot_id: Some(snap.id),
                        children_size: Some(u32::try_from(before_dir.children.len()).unwrap_or(0)),
                        is_snapshot_root: Some(is_root),
                        name: None,
                        snapshot_copy: None,
                        created_list_size: Some(u32::try_from(created.len()).unwrap_or(0)),
                        deleted_i_node: deleted_ids,
                        deleted_i_node_ref: Vec::new(),
                    };
                    dir_diff_map
                        .entry(before_dir.id)
                        .or_default()
                        .push(PlannedDirDiff {
                            diff,
                            created,
                            deleted_refs,
                        });
                }
            }

            // FileDiffs for files present in snap.tree and in next state (by inode ID,
            // including files renamed within or outside root_id).
            for bfile in snap.tree.values() {
                if bfile.kind != Kind::File {
                    continue;
                }
                let live_temp;
                let afile: &crate::snapshot::SnapshotNode =
                    if let Some(&(_, af)) = next_by_id.get(&bfile.id) {
                        if af.kind != Kind::File {
                            continue;
                        }
                        af
                    } else if let Some(later_file) =
                        node.snapshots[(i + 1)..num_snaps].iter().find_map(|later| {
                            later
                                .tree
                                .values()
                                .find(|s| s.id == bfile.id && s.kind == Kind::File)
                        })
                    {
                        later_file
                    } else if let Some(live_node) = namespace
                        .nodes
                        .get(&bfile.id)
                        .or_else(|| namespace.snapshot_deleted.get(&bfile.id))
                        .filter(|n| n.kind == Kind::File)
                    {
                        live_temp = crate::snapshot::SnapshotNode::from_node(live_node, Vec::new());
                        &live_temp
                    } else {
                        continue;
                    };
                let meta_changed = bfile.mode != afile.mode
                    || bfile.user != afile.user
                    || bfile.group != afile.group
                    || bfile.mtime != afile.mtime
                    || bfile.atime != afile.atime
                    || bfile.replication != afile.replication
                    || bfile.acls != afile.acls
                    || bfile.xattrs != afile.xattrs;
                let blocks_changed = bfile.blocks != afile.blocks;
                if !meta_changed && !blocks_changed {
                    continue;
                }
                let snapshot_copy = if meta_changed {
                    let temp = bfile.to_temp_node();
                    let perm = pack_permission(
                        strings.user(&temp.user)?,
                        strings.group(&temp.group)?,
                        temp.mode,
                    )?;
                    Some(file_message(&temp, perm, strings)?)
                } else {
                    None
                };
                // Hadoop FSImageFormatPBSnapshot: FileDiff.blocks is only
                // populated when the snapshot's block list diverged from the
                // next state (copy-on-truncate or block-boundary truncate).
                // When bfile.blocks is a block-ID prefix of afile.blocks (pure
                // append, in-place or new block), file_size alone reconstructs
                // the snapshot view and keeps BlockInfo shared on Java reload.
                let blocks_diverged = bfile.blocks.len() > afile.blocks.len()
                    || bfile
                        .blocks
                        .iter()
                        .zip(afile.blocks.iter())
                        .any(|(bb, ab)| bb.id != ab.id);
                let blocks = if blocks_diverged {
                    bfile
                        .blocks
                        .iter()
                        .map(|b| {
                            // Hadoop stores the shared BlockInfo, whose length
                            // and generation stamp may have grown after the
                            // snapshot (append in place before the truncate).
                            let cur = current_block_meta(namespace, b.id)
                                .filter(|c| c.num_bytes >= b.num_bytes)
                                .unwrap_or_else(|| b.clone());
                            BlockProto {
                                block_id: b.id,
                                gen_stamp: cur.gen_stamp,
                                num_bytes: Some(cur.num_bytes),
                            }
                        })
                        .collect()
                } else {
                    Vec::new()
                };
                file_diff_map.entry(bfile.id).or_default().push(FileDiff {
                    snapshot_id: Some(snap.id),
                    file_size: Some(bfile.file_len()),
                    name: None,
                    snapshot_copy,
                    blocks,
                });
            }
        }
    }

    // Ensure each dir's and file's diffs are ordered newest snapshot_id first
    // (when an inode appears in multiple snapshottable roots, e.g. cross-root rename).
    for diffs in dir_diff_map.values_mut() {
        diffs.sort_by_key(|a| std::cmp::Reverse(a.diff.snapshot_id));
    }
    for diffs in file_diff_map.values_mut() {
        diffs.sort_by_key(|a| std::cmp::Reverse(a.snapshot_id));
    }

    plan.dir_diffs = dir_diff_map.into_iter().collect();
    plan.file_diffs = file_diff_map.into_iter().collect();
    Ok(plan)
}

fn save_snapshot(
    namespace: &Namespace,
    plan: &SnapshotImagePlan,
    strings: &StringIds,
    ref_list: &mut Vec<PbInodeReference>,
    file: &mut File,
    sections: &mut Vec<Section>,
) -> Result<(), HdfsError> {
    let start = position(file)?;
    let mut dirs: Vec<u64> = namespace
        .nodes
        .values()
        .filter(|node| node.snapshottable || !node.snapshots.is_empty())
        .map(|node| node.id)
        .collect();
    dirs.sort_unstable();
    let mut count = 0u32;
    for id in &dirs {
        count += u32::try_from(namespace.nodes[id].snapshots.len()).unwrap_or(0);
    }
    write_message(
        file,
        &SnapshotSection {
            snapshot_counter: Some(namespace.snapshot_counter),
            snapshottable_dir: dirs.clone(),
            num_snapshots: Some(count),
        },
    )?;
    for id in &dirs {
        let node = &namespace.nodes[id];
        for snap in &node.snapshots {
            write_message(file, &snapshot_message(node, snap, strings)?)?;
        }
    }
    commit(file, sections, "SNAPSHOT", start)?;
    if plan.has_rich_diffs {
        let diff_start = position(file)?;
        if namespace.snapshot_diff_loaded {
            for (id, kind, num) in &namespace.snapshot_diff_headers {
                if *num == 0
                    && !plan.dir_diffs.iter().any(|(d, _)| d == id)
                    && !plan.file_diffs.iter().any(|(f, _)| f == id)
                {
                    write_message(
                        file,
                        &DiffEntry {
                            r#type: *kind,
                            inode_id: Some(*id),
                            num_of_diff: Some(0),
                        },
                    )?;
                }
            }
        }
        for (dir_id, diffs) in &plan.dir_diffs {
            write_message(
                file,
                &DiffEntry {
                    r#type: DiffType::Directorydiff as i32,
                    inode_id: Some(*dir_id),
                    num_of_diff: Some(u32::try_from(diffs.len()).unwrap_or(0)),
                },
            )?;
            for planned in diffs {
                let mut diff = planned.diff.clone();
                for dref in &planned.deleted_refs {
                    let ref_idx = u32::try_from(ref_list.len()).map_err(|_| {
                        HdfsError::Protocol("INodeReference index exceeds u32".into())
                    })?;
                    match dref {
                        PlannedDeletedRef::WithName {
                            referred_id,
                            name,
                            last_snapshot_id,
                        } => {
                            ref_list.push(PbInodeReference {
                                referred_id: Some(*referred_id),
                                name: Some(name.clone()),
                                dst_snapshot_id: None,
                                last_snapshot_id: Some(*last_snapshot_id),
                            });
                        }
                    }
                    diff.deleted_i_node_ref.push(ref_idx);
                }
                write_message(file, &diff)?;
                for name in &planned.created {
                    write_message(
                        file,
                        &CreatedListEntry {
                            name: Some(name.clone()),
                        },
                    )?;
                }
            }
        }
        for (file_id, diffs) in &plan.file_diffs {
            write_message(
                file,
                &DiffEntry {
                    r#type: DiffType::Filediff as i32,
                    inode_id: Some(*file_id),
                    num_of_diff: Some(u32::try_from(diffs.len()).unwrap_or(0)),
                },
            )?;
            for diff in diffs {
                write_message(file, diff)?;
            }
        }
        commit(file, sections, "SNAPSHOT_DIFF", diff_start)?;
    } else if namespace.snapshot_diff_loaded {
        let diff_start = position(file)?;
        for (id, kind, num) in &namespace.snapshot_diff_headers {
            write_message(
                file,
                &DiffEntry {
                    r#type: *kind,
                    inode_id: Some(*id),
                    num_of_diff: Some(*num),
                },
            )?;
            if *num == 0 {
                continue;
            }
            if *kind != DiffType::Directorydiff as i32 {
                return Err(HdfsError::Protocol(
                    "file snapshot diffs are not checkpointed".into(),
                ));
            }
            let node = namespace.nodes.get(id).ok_or_else(|| {
                HdfsError::Protocol(format!("snapshot diff inode {id} is missing"))
            })?;
            if node.snapshots.len() != usize::try_from(*num).unwrap_or(usize::MAX) {
                return Err(HdfsError::Protocol(format!(
                    "snapshot diff inode {id} has {} snapshots, the image listed {num}",
                    node.snapshots.len()
                )));
            }
            write_directory_diffs(file, node)?;
        }
        commit(file, sections, "SNAPSHOT_DIFF", diff_start)?;
    } else if count > 0 {
        let diff_start = position(file)?;
        for id in &dirs {
            let node = &namespace.nodes[id];
            if node.snapshots.is_empty() {
                continue;
            }
            write_message(
                file,
                &DiffEntry {
                    r#type: DiffType::Directorydiff as i32,
                    inode_id: Some(node.id),
                    num_of_diff: Some(u32::try_from(node.snapshots.len()).unwrap_or(0)),
                },
            )?;
            write_directory_diffs(file, node)?;
        }
        commit(file, sections, "SNAPSHOT_DIFF", diff_start)?;
    }
    Ok(())
}

fn save_inode_references(
    ref_list: &[PbInodeReference],
    file: &mut File,
    sections: &mut Vec<Section>,
) -> Result<(), HdfsError> {
    let start = position(file)?;
    for entry in ref_list {
        write_message(file, entry)?;
    }
    commit(file, sections, "INODE_REFERENCE", start)
}

fn write_directory_diffs(file: &mut File, node: &Node) -> Result<(), HdfsError> {
    for snap in node.snapshots.iter().rev() {
        write_message(
            file,
            &DirectoryDiff {
                snapshot_id: Some(snap.id),
                children_size: Some(snap.children),
                is_snapshot_root: Some(true),
                name: None,
                snapshot_copy: None,
                created_list_size: Some(0),
                deleted_i_node: Vec::new(),
                deleted_i_node_ref: Vec::new(),
            },
        )?;
    }
    Ok(())
}

fn snapshot_message(
    node: &Node,
    snap: &TakenSnapshot,
    strings: &StringIds,
) -> Result<Snapshot, HdfsError> {
    let permission = pack_permission(
        strings.user(&snap.user)?,
        strings.group(&snap.group)?,
        snap.mode,
    )?;
    Ok(Snapshot {
        snapshot_id: Some(snap.id),
        root: Some(INode {
            r#type: Type::Directory as i32,
            id: node.id,
            name: Some(snap.name.as_bytes().to_vec()),
            file: None,
            directory: Some(INodeDirectory {
                modification_time: Some(snap.mtime),
                ns_quota: Some(snap.ns_quota as u64),
                ds_quota: Some(snap.ds_quota as u64),
                permission: Some(permission),
                acl: acl_feature(node.id, &snap.acls, strings)?,
                x_attrs: node_xattrs(node.id, snap.storage_policy, &snap.xattrs, strings)?,
                type_quotas: type_quota_feature(&[])?,
            }),
            symlink: None,
        }),
    })
}

fn save_secret_manager(
    namespace: &Namespace,
    file: &mut File,
    sections: &mut Vec<Section>,
) -> Result<(), HdfsError> {
    let start = position(file)?;
    write_message(
        file,
        &SecretManagerSection {
            current_id: Some(namespace.delegation_key_id),
            token_sequence_number: Some(namespace.delegation_sequence),
            num_keys: Some(u32::try_from(namespace.delegation_keys.len()).unwrap_or(0)),
            num_tokens: Some(u32::try_from(namespace.delegation_tokens.len()).unwrap_or(0)),
        },
    )?;
    for key in &namespace.delegation_keys {
        write_message(
            file,
            &DelegationKey {
                id: Some(key.id),
                expiry_date: Some(key.expiry),
                key: (!key.key.is_empty()).then(|| key.key.clone()),
            },
        )?;
    }
    for token in &namespace.delegation_tokens {
        write_message(
            file,
            &PersistToken {
                version: None,
                owner: Some(token.owner.clone()),
                renewer: Some(token.renewer.clone()),
                real_user: Some(token.real_user.clone()),
                issue_date: Some(token.issue_date),
                max_date: Some(token.max_date),
                sequence_number: Some(token.sequence),
                master_key_id: Some(token.master_key_id),
                expiry_date: Some(token.expiry),
            },
        )?;
    }
    commit(file, sections, "SECRET_MANAGER", start)
}

fn save_cache_manager(
    namespace: &Namespace,
    file: &mut File,
    sections: &mut Vec<Section>,
) -> Result<(), HdfsError> {
    let pools = cache_pool_messages(namespace);
    let directives = cache_directive_messages(namespace);
    if pools.is_empty() && directives.is_empty() && !namespace.cache_image_present {
        return Ok(());
    }
    let start = position(file)?;
    let num_pools = u32::try_from(pools.len())
        .map_err(|_| HdfsError::Protocol("cache pool count does not fit a Java int".into()))?;
    let num_directives = u32::try_from(directives.len())
        .map_err(|_| HdfsError::Protocol("cache directive count does not fit a Java int".into()))?;
    write_message(
        file,
        &CacheManagerSection {
            next_directive_id: namespace.next_directive_id,
            num_pools,
            num_directives,
        },
    )?;
    for pool in &pools {
        write_message(file, pool)?;
    }
    for directive in &directives {
        write_message(file, directive)?;
    }
    commit(file, sections, "CACHE_MANAGER", start)
}

fn cache_pool_messages(namespace: &Namespace) -> Vec<CachePoolInfoProto> {
    namespace
        .cache_pools
        .values()
        .map(|pool| CachePoolInfoProto {
            pool_name: Some(pool.name.clone()),
            owner_name: pool.owner.clone(),
            group_name: pool.group.clone(),
            mode: pool.mode.map(|m| i32::from(m & 0o1777)),
            limit: pool.limit,
            max_relative_expiry: pool.max_relative_expiry_ms,
            // Hadoop 3.5.0 CacheManager.saveState never writes defaultReplication,
            // so a saved image drops it and the loader falls back to 1.
            default_replication: None,
        })
        .collect()
}

fn cache_directive_messages(namespace: &Namespace) -> Vec<CacheDirectiveInfoProto> {
    namespace
        .cache_directives
        .values()
        .map(|directive| CacheDirectiveInfoProto {
            id: Some(directive.id),
            path: directive.path.clone(),
            replication: directive.replication.map(u32::from),
            pool: directive.pool.clone(),
            expiration: directive
                .expiration
                .map(|millis| CacheDirectiveInfoExpirationProto {
                    millis,
                    is_relative: false,
                }),
        })
        .collect()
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

fn inode_message(node: &Node, strings: &StringIds) -> Result<INode, HdfsError> {
    let permission = pack_permission(
        strings.user(&node.user)?,
        strings.group(&node.group)?,
        node.mode,
    )?;
    // Java's `buildINodeCommon` always `setName`, including the root's empty
    // local name. Proto2 writes that as a present zero-length bytes field.
    let name = Some(node.name.as_bytes().to_vec());
    let (type_, file, directory, symlink) = match node.kind {
        Kind::Directory => (
            Type::Directory as i32,
            None,
            Some(INodeDirectory {
                modification_time: Some(node.mtime),
                ns_quota: Some(node.ns_quota as u64),
                ds_quota: Some(node.ds_quota as u64),
                permission: Some(permission),
                acl: acl_feature(node.id, &node.acls, strings)?,
                x_attrs: node_xattrs(node.id, node.storage_policy, &node.xattrs, strings)?,
                type_quotas: type_quota_feature(&node.type_quotas)?,
            }),
            None,
        ),
        Kind::File => (
            Type::File as i32,
            Some(file_message(node, permission, strings)?),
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

fn file_message(node: &Node, permission: u64, strings: &StringIds) -> Result<INodeFile, HdfsError> {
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
    let is_striped = node.ec_policy_id > 0;
    Ok(INodeFile {
        replication: if is_striped {
            None
        } else {
            Some(node.replication)
        },
        modification_time: Some(node.mtime),
        access_time: Some(node.atime),
        preferred_block_size: Some(node.block_size),
        permission: Some(permission),
        blocks,
        file_uc,
        acl: acl_feature(node.id, &node.acls, strings)?,
        // A file's policy is `storagePolicyID`. The directory xattr is not written here.
        x_attrs: node_xattrs(node.id, 0, &node.xattrs, strings)?,
        storage_policy_id: Some(node.storage_policy),
        // Java's `buildINodeFile` always `setBlockType`.
        block_type: Some(if is_striped {
            BlockTypeProto::Striped as i32
        } else {
            BlockTypeProto::Contiguous as i32
        }),
        erasure_coding_policy_id: if is_striped {
            Some(u32::from(node.ec_policy_id))
        } else {
            None
        },
    })
}

fn node_xattrs(
    inode_id: u64,
    storage_policy: u32,
    xattrs: &[XAttrRecord],
    strings: &StringIds,
) -> Result<Option<XAttrFeatureProto>, HdfsError> {
    let mut x_attrs = Vec::new();
    let policy_already = xattrs.iter().any(|item| {
        item.namespace == u8::try_from(XATTR_NS_SYSTEM).unwrap_or(0)
            && item.name == STORAGE_POLICY_XATTR
    });
    if storage_policy != 0 && !policy_already {
        let policy = u8::try_from(storage_policy).map_err(|_| {
            HdfsError::Protocol(format!(
                "inode {inode_id} storage policy {storage_policy} does not fit a byte"
            ))
        })?;
        x_attrs.push(XAttrCompactProto {
            name: compact_xattr_name(XATTR_NS_SYSTEM, strings.xattr(STORAGE_POLICY_XATTR)?),
            value: Some(vec![policy]),
        });
    }
    for item in xattrs {
        x_attrs.push(XAttrCompactProto {
            name: compact_xattr_name(u32::from(item.namespace), strings.xattr(&item.name)?),
            value: (!item.value.is_empty()).then(|| item.value.clone()),
        });
    }
    Ok((!x_attrs.is_empty()).then_some(XAttrFeatureProto { x_attrs }))
}

/// `AclEntryStatusFormat.toInt`: permission 0-2, type 3-4, scope bit 5, name serial 6-29.
fn acl_feature(
    inode_id: u64,
    acls: &[AclRecord],
    strings: &StringIds,
) -> Result<Option<AclFeatureProto>, HdfsError> {
    if acls.is_empty() {
        return Ok(None);
    }
    let mut entries = Vec::new();
    for entry in acls {
        let serial = match (entry.kind, entry.name.is_empty()) {
            (_, true) => 0,
            (0, false) => strings.user(&entry.name)?,
            (1, false) => strings.group(&entry.name)?,
            _ => {
                return Err(HdfsError::Protocol(format!(
                    "inode {inode_id} names a mask or other ACL entry"
                )));
            }
        };
        let packed = u32::from(entry.perm & 7)
            | (u32::from(entry.kind & 3) << 3)
            | (u32::from(entry.scope & 1) << 5)
            | (serial << 6);
        entries.push(packed);
    }
    Ok(Some(AclFeatureProto { entries }))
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
    /// Image order, including strings no inode references. `None` assigns ids.
    saved: Option<Vec<(u32, String)>>,
    extra: Vec<(u32, String)>,
}

impl StringIds {
    fn from_namespace(namespace: &Namespace) -> Result<Self, HdfsError> {
        let mut users = BTreeMap::new();
        let mut groups = BTreeMap::new();
        let mut xattrs = BTreeMap::new();
        let mut next_user = 1u32;
        let mut next_group = 1u32;
        let mut next_xattr = 1u32;
        let saved = (!namespace.string_table.is_empty()).then(|| namespace.string_table.clone());
        if let Some(saved) = &saved {
            for (id, name) in saved {
                let (table, serial) = split_table_id(*id);
                let bump = |next: &mut u32| {
                    *next = (*next).max(serial.saturating_add(1));
                };
                match table {
                    USER_TABLE => {
                        users.insert(name.clone(), serial);
                        bump(&mut next_user);
                    }
                    GROUP_TABLE => {
                        groups.insert(name.clone(), serial);
                        bump(&mut next_group);
                    }
                    XATTR_TABLE => {
                        xattrs.insert(name.clone(), serial);
                        bump(&mut next_xattr);
                    }
                    // `SerialNumberManager.GLOBAL` is ordinal 0. Nothing in the
                    // inode section addresses it. Keep the entry in `saved`.
                    0 => {}
                    other => {
                        return Err(HdfsError::Protocol(format!(
                            "string table id {id} is in unknown namespace {other}"
                        )));
                    }
                }
            }
        }
        let mut add_user = |name: &str| -> Result<(), HdfsError> {
            if !users.contains_key(name) {
                users.insert(name.to_string(), next_user);
                next_user = next_user
                    .checked_add(1)
                    .ok_or_else(|| HdfsError::Protocol("user string table overflowed".into()))?;
            }
            Ok(())
        };
        let mut add_group = |name: &str| -> Result<(), HdfsError> {
            if !groups.contains_key(name) {
                groups.insert(name.to_string(), next_group);
                next_group = next_group
                    .checked_add(1)
                    .ok_or_else(|| HdfsError::Protocol("group string table overflowed".into()))?;
            }
            Ok(())
        };
        let mut add_xattr = |name: &str| -> Result<(), HdfsError> {
            if !xattrs.contains_key(name) {
                xattrs.insert(name.to_string(), next_xattr);
                next_xattr = next_xattr
                    .checked_add(1)
                    .ok_or_else(|| HdfsError::Protocol("xattr string table overflowed".into()))?;
            }
            Ok(())
        };
        for node in namespace.nodes.values() {
            add_user(&node.user)?;
            add_group(&node.group)?;
            if node.kind == Kind::Directory && node.storage_policy != 0 {
                add_xattr(STORAGE_POLICY_XATTR)?;
            }
            for entry in &node.acls {
                match entry.kind {
                    0 if !entry.name.is_empty() => add_user(&entry.name)?,
                    1 if !entry.name.is_empty() => add_group(&entry.name)?,
                    _ => {}
                }
            }
            for item in &node.xattrs {
                add_xattr(&item.name)?;
            }
            for snap in &node.snapshots {
                add_user(&snap.user)?;
                add_group(&snap.group)?;
                if snap.storage_policy != 0 {
                    add_xattr(STORAGE_POLICY_XATTR)?;
                }
                for entry in &snap.acls {
                    match entry.kind {
                        0 if !entry.name.is_empty() => add_user(&entry.name)?,
                        1 if !entry.name.is_empty() => add_group(&entry.name)?,
                        _ => {}
                    }
                }
                for item in &snap.xattrs {
                    add_xattr(&item.name)?;
                }
                for sn in snap.tree.values() {
                    add_user(&sn.user)?;
                    add_group(&sn.group)?;
                    for entry in &sn.acls {
                        match entry.kind {
                            0 if !entry.name.is_empty() => add_user(&entry.name)?,
                            1 if !entry.name.is_empty() => add_group(&entry.name)?,
                            _ => {}
                        }
                    }
                    for item in &sn.xattrs {
                        add_xattr(&item.name)?;
                    }
                }
            }
        }
        for node in namespace.snapshot_deleted.values() {
            add_user(&node.user)?;
            add_group(&node.group)?;
            if node.kind == Kind::Directory && node.storage_policy != 0 {
                add_xattr(STORAGE_POLICY_XATTR)?;
            }
            for entry in &node.acls {
                match entry.kind {
                    0 if !entry.name.is_empty() => add_user(&entry.name)?,
                    1 if !entry.name.is_empty() => add_group(&entry.name)?,
                    _ => {}
                }
            }
            for item in &node.xattrs {
                add_xattr(&item.name)?;
            }
        }
        let known: std::collections::BTreeSet<u32> =
            saved.iter().flatten().map(|(id, _)| *id).collect();
        let mut extra = Vec::new();
        for (name, serial) in &users {
            let id = table_id(USER_TABLE, *serial);
            if !known.contains(&id) {
                extra.push((id, name.clone()));
            }
        }
        for (name, serial) in &groups {
            let id = table_id(GROUP_TABLE, *serial);
            if !known.contains(&id) {
                extra.push((id, name.clone()));
            }
        }
        for (name, serial) in &xattrs {
            let id = table_id(XATTR_TABLE, *serial);
            if !known.contains(&id) {
                extra.push((id, name.clone()));
            }
        }
        extra.sort_by_key(|(id, _)| *id);
        Ok(Self {
            users,
            groups,
            xattrs,
            saved,
            extra,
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
        if let Some(saved) = &self.saved {
            let mut entries = saved.clone();
            entries.extend(self.extra.iter().cloned());
            return entries;
        }
        let mut entries = self.extra.clone();
        entries.sort_by_key(|(id, _)| *id);
        entries
    }
}

fn table_id(table: u32, serial: u32) -> u32 {
    (table << (32 - STRING_MASK_BITS)) | serial
}

fn split_table_id(id: u32) -> (u32, u32) {
    let shift = 32 - STRING_MASK_BITS;
    let serial_mask = (1u32 << shift) - 1;
    (id >> shift, id & serial_mask)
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
    namespace.last_striped_block_id = message
        .last_allocated_striped_block_id
        .filter(|id| *id >= crate::namespace::INITIAL_STRIPED_BLOCK_ID)
        .unwrap_or(crate::namespace::INITIAL_STRIPED_BLOCK_ID);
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
    namespace.ec_default_overlay = true;
    Ok(())
}

#[derive(Clone, Debug)]
enum LoadedInodeRef {
    DstReference {
        referred_id: u64,
        dst_snapshot_id: u32,
    },
    WithName {
        referred_id: u64,
        name: String,
        #[allow(dead_code)]
        last_snapshot_id: u32,
    },
}

impl LoadedInodeRef {
    fn referred_id(&self) -> u64 {
        match self {
            Self::DstReference { referred_id, .. } | Self::WithName { referred_id, .. } => {
                *referred_id
            }
        }
    }
}

fn load_inode_references(
    file: &mut File,
    namespace: &Namespace,
    summary: &FileSummary,
) -> Result<Vec<LoadedInodeRef>, HdfsError> {
    let Some((offset, length)) = section(summary, "INODE_REFERENCE") else {
        return Ok(Vec::new());
    };
    if length == 0 {
        return Ok(Vec::new());
    }
    let mut remaining = length;
    seek(file, offset)?;
    let mut refs = Vec::new();
    while remaining > 0 {
        let entry = read_message::<PbInodeReference>(file, &mut remaining)?;
        let referred_id = entry.referred_id.ok_or_else(|| {
            HdfsError::Protocol("INODE_REFERENCE entry is missing referredId".into())
        })?;
        if !namespace.nodes.contains_key(&referred_id) {
            return Err(HdfsError::Protocol(format!(
                "INODE_REFERENCE refers to missing inode {referred_id}"
            )));
        }
        if let Some(dst_snapshot_id) = entry.dst_snapshot_id {
            refs.push(LoadedInodeRef::DstReference {
                referred_id,
                dst_snapshot_id,
            });
        } else {
            let name = entry
                .name
                .as_ref()
                .map(|bytes| {
                    String::from_utf8(bytes.clone()).map_err(|_| {
                        HdfsError::Protocol("INODE_REFERENCE WithName is not UTF-8".into())
                    })
                })
                .transpose()?
                .unwrap_or_default();
            let last_snapshot_id = entry.last_snapshot_id.unwrap_or(0);
            refs.push(LoadedInodeRef::WithName {
                referred_id,
                name,
                last_snapshot_id,
            });
        }
    }
    expect_consumed(remaining, "INODE_REFERENCE")?;
    Ok(refs)
}

struct LoadedDirDiff {
    snapshot_id: u32,
    created: Vec<String>,
    deleted_inodes: Vec<u64>,
    deleted_inode_refs: Vec<u32>,
}

struct LoadedFileDiff {
    snapshot_id: u32,
    file_size: Option<u64>,
    blocks: Vec<crate::namespace::BlockMeta>,
    snapshot_copy: Option<INodeFile>,
}

fn load_snapshots(
    file: &mut File,
    namespace: &mut Namespace,
    summary: &FileSummary,
    strings: &BTreeMap<u32, String>,
    ref_list: &[LoadedInodeRef],
) -> Result<(), HdfsError> {
    let Some((offset, length)) = section(summary, "SNAPSHOT") else {
        return Ok(());
    };
    let mut remaining = length;
    seek(file, offset)?;
    let message = read_message::<SnapshotSection>(file, &mut remaining)?;
    namespace.snapshot_counter = message.snapshot_counter.unwrap_or(0);
    for id in message.snapshottable_dir {
        let node = namespace.nodes.get_mut(&id).ok_or_else(|| {
            HdfsError::Protocol(format!("snapshottable directory {id} is missing"))
        })?;
        node.snapshottable = true;
    }
    let count = message.num_snapshots.unwrap_or(0);
    for _ in 0..count {
        let snap = read_message::<Snapshot>(file, &mut remaining)?;
        let root = snap
            .root
            .ok_or_else(|| HdfsError::Protocol("snapshot has no root inode".into()))?;
        let dir = root
            .directory
            .as_ref()
            .ok_or_else(|| HdfsError::Protocol("snapshot root is not a directory".into()))?;
        let name = root
            .name
            .as_ref()
            .map(|bytes| {
                String::from_utf8(bytes.clone())
                    .map_err(|_| HdfsError::Protocol("snapshot name is not UTF-8".into()))
            })
            .transpose()?
            .unwrap_or_default();
        let (user, group, mode) = names(strings, dir.permission.unwrap_or(0))?;
        let (storage_policy, xattrs) = directory_xattrs(root.id, dir, strings)?;
        let acls = unpack_acls(root.id, dir.acl.as_ref(), strings)?;
        let taken = TakenSnapshot {
            id: snap.snapshot_id.unwrap_or(0),
            name,
            mtime: dir.modification_time.unwrap_or(0),
            user,
            group,
            mode,
            ns_quota: dir.ns_quota.unwrap_or(u64::MAX) as i64,
            ds_quota: dir.ds_quota.unwrap_or(u64::MAX) as i64,
            children: 0,
            storage_policy,
            acls,
            xattrs,
            tree: BTreeMap::new(),
        };
        let node = namespace.nodes.get_mut(&root.id).ok_or_else(|| {
            HdfsError::Protocol(format!("snapshot directory {} is missing", root.id))
        })?;
        node.snapshottable = true;
        node.snapshots.push(taken);
    }
    expect_consumed(remaining, "SNAPSHOT")?;

    let mut dir_diffs: BTreeMap<u64, Vec<LoadedDirDiff>> = BTreeMap::new();
    let mut file_diffs: BTreeMap<u64, Vec<LoadedFileDiff>> = BTreeMap::new();
    let mut all_deleted_roots: std::collections::BTreeSet<u64> = std::collections::BTreeSet::new();

    if let Some((offset, length)) = section(summary, "SNAPSHOT_DIFF") {
        namespace.snapshot_diff_loaded = true;
        let mut remaining = length;
        seek(file, offset)?;
        while remaining > 0 {
            let entry = read_message::<DiffEntry>(file, &mut remaining)?;
            let diffs = entry.num_of_diff.unwrap_or(0);
            let id = entry.inode_id.unwrap_or(0);
            namespace
                .snapshot_diff_headers
                .push((id, entry.r#type, diffs));
            if entry.r#type == DiffType::Filediff as i32 {
                for _ in 0..diffs {
                    let fd = read_message::<FileDiff>(file, &mut remaining)?;
                    let blocks = fd
                        .blocks
                        .iter()
                        .map(|b| crate::namespace::BlockMeta {
                            id: b.block_id,
                            num_bytes: b.num_bytes.unwrap_or(0),
                            gen_stamp: b.gen_stamp,
                        })
                        .collect::<Vec<crate::namespace::BlockMeta>>();
                    for b in &blocks {
                        let slot = namespace
                            .image_block_meta
                            .entry(b.id)
                            .or_insert_with(|| b.clone());
                        if b.num_bytes > slot.num_bytes {
                            *slot = b.clone();
                        }
                    }
                    file_diffs.entry(id).or_default().push(LoadedFileDiff {
                        snapshot_id: fd.snapshot_id.unwrap_or(0),
                        file_size: fd.file_size,
                        blocks,
                        snapshot_copy: fd.snapshot_copy,
                    });
                }
                continue;
            }
            if entry.r#type != DiffType::Directorydiff as i32 {
                return Err(HdfsError::Protocol(format!(
                    "snapshot diff type {} is not checkpointed",
                    entry.r#type
                )));
            }
            for _ in 0..diffs {
                let diff = read_message::<DirectoryDiff>(file, &mut remaining)?;
                let created_count = diff.created_list_size.unwrap_or(0);
                let mut created = Vec::with_capacity(created_count as usize);
                for _ in 0..created_count {
                    let ce = read_message::<CreatedListEntry>(file, &mut remaining)?;
                    if let Some(raw) = ce.name {
                        created.push(String::from_utf8_lossy(&raw).into_owned());
                    }
                }
                for &del_id in &diff.deleted_i_node {
                    all_deleted_roots.insert(del_id);
                }
                for &ref_idx in &diff.deleted_i_node_ref {
                    let iref = ref_list.get(ref_idx as usize).ok_or_else(|| {
                        HdfsError::Protocol(format!(
                            "SNAPSHOT_DIFF deleted_i_node_ref index {ref_idx} out of range (len {})",
                            ref_list.len()
                        ))
                    })?;
                    all_deleted_roots.insert(iref.referred_id());
                }
                let snap_id = diff.snapshot_id.unwrap_or(0);
                let children_size = diff.children_size.unwrap_or(0);
                let is_root = diff.is_snapshot_root == Some(true);
                if is_root {
                    if let Some(node) = namespace.nodes.get_mut(&id) {
                        if let Some(snap) = node.snapshots.iter_mut().find(|s| s.id == snap_id) {
                            snap.children = children_size;
                        }
                    }
                }
                dir_diffs.entry(id).or_default().push(LoadedDirDiff {
                    snapshot_id: snap_id,
                    created,
                    deleted_inodes: diff.deleted_i_node,
                    deleted_inode_refs: diff.deleted_i_node_ref,
                });
            }
        }
    }

    // Reconstruct each snapshot's frozen subtree by walking backwards from current live state.
    let snap_root_ids: Vec<u64> = namespace
        .nodes
        .values()
        .filter(|n| !n.snapshots.is_empty())
        .map(|n| n.id)
        .collect();

    for root_id in snap_root_ids {
        let snap_ids: Vec<u32> = namespace.nodes[&root_id]
            .snapshots
            .iter()
            .map(|s| s.id)
            .collect();
        let mut working = crate::snapshot::capture_subtree(namespace, root_id)?;
        let mut trees: Vec<(u32, BTreeMap<String, crate::snapshot::SnapshotNode>)> =
            Vec::with_capacity(snap_ids.len());

        for &snap_id in snap_ids.iter().rev() {
            // Apply DirectoryDiffs top-down. When a directory is re-inserted from
            // namespace.nodes (via deleted_inodes or deleted_inode_refs), its state in
            // namespace.nodes is its latest state, so we roll back all its own diffs with
            // snapshot_id >= snap_id (newest-to-oldest).
            let mut applied: std::collections::BTreeSet<(String, u32)> =
                std::collections::BTreeSet::new();
            let mut reinserted_prefixes: Vec<String> = Vec::new();
            loop {
                let dir_paths: Vec<(String, u64)> = working
                    .iter()
                    .filter(|(_, sn)| sn.kind == Kind::Directory)
                    .map(|(rel, sn)| (rel.clone(), sn.id))
                    .collect();
                let mut progress = false;
                for (rel, dir_id) in dir_paths {
                    let Some(diffs) = dir_diffs.get(&dir_id) else {
                        continue;
                    };
                    let is_reinserted = reinserted_prefixes
                        .iter()
                        .any(|p| rel == *p || rel.starts_with(&format!("{p}/")));
                    let mut matching: Vec<&LoadedDirDiff> = diffs
                        .iter()
                        .filter(|d| {
                            if is_reinserted {
                                d.snapshot_id >= snap_id
                            } else {
                                d.snapshot_id == snap_id
                            }
                        })
                        .collect();
                    matching.sort_by_key(|a| std::cmp::Reverse(a.snapshot_id));
                    for d in matching {
                        if !applied.insert((rel.clone(), d.snapshot_id)) {
                            continue;
                        }
                        progress = true;
                        // Remove children created after this snapshot.
                        if !d.created.is_empty() {
                            if let Some(dir_sn) = working.get_mut(&rel) {
                                dir_sn
                                    .children
                                    .retain(|c| !d.created.iter().any(|cr| cr == c));
                            }
                            for cname in &d.created {
                                let prefix = if rel.is_empty() {
                                    cname.clone()
                                } else {
                                    format!("{rel}/{cname}")
                                };
                                let prefix_slash = format!("{prefix}/");
                                working
                                    .retain(|k, _| k != &prefix && !k.starts_with(&prefix_slash));
                            }
                        }
                        // Re-insert plain deleted children from namespace.nodes.
                        for &del_id in &d.deleted_inodes {
                            if let Some(del_node) = namespace.nodes.get(&del_id) {
                                let del_name = del_node.name.clone();
                                let child_rel = if rel.is_empty() {
                                    del_name.clone()
                                } else {
                                    format!("{rel}/{del_name}")
                                };
                                if let Some(dir_sn) = working.get_mut(&rel) {
                                    if !dir_sn.children.contains(&del_name) {
                                        dir_sn.children.push(del_name);
                                        dir_sn.children.sort();
                                    }
                                }
                                capture_loaded_subtree(namespace, del_id, &child_rel, &mut working);
                                reinserted_prefixes.push(child_rel);
                            }
                        }
                        // Re-insert referenced deleted children (WithName / DstReference).
                        for &ref_idx in &d.deleted_inode_refs {
                            let Some(iref) = ref_list.get(ref_idx as usize) else {
                                continue;
                            };
                            let del_id = iref.referred_id();
                            let Some(del_node) = namespace.nodes.get(&del_id) else {
                                continue;
                            };
                            let del_name = match iref {
                                LoadedInodeRef::WithName { name, .. } => name.clone(),
                                LoadedInodeRef::DstReference { .. } => del_node.name.clone(),
                            };
                            let child_rel = if rel.is_empty() {
                                del_name.clone()
                            } else {
                                format!("{rel}/{del_name}")
                            };
                            if let Some(dir_sn) = working.get_mut(&rel) {
                                if !dir_sn.children.contains(&del_name) {
                                    dir_sn.children.push(del_name.clone());
                                    dir_sn.children.sort();
                                }
                            }
                            capture_loaded_subtree(namespace, del_id, &child_rel, &mut working);
                            if let Some(sn) = working.get_mut(&child_rel) {
                                sn.name = del_name;
                            }
                            reinserted_prefixes.push(child_rel);
                        }
                    }
                }
                if !progress {
                    break;
                }
            }

            // Apply FileDiffs for this snapshot_id (and any later diffs for re-inserted files).
            let file_paths: Vec<(String, u64)> = working
                .iter()
                .filter(|(_, sn)| sn.kind == Kind::File)
                .map(|(rel, sn)| (rel.clone(), sn.id))
                .collect();
            for (rel, file_id) in file_paths {
                let Some(diffs) = file_diffs.get(&file_id) else {
                    continue;
                };
                let is_reinserted = reinserted_prefixes
                    .iter()
                    .any(|p| rel == *p || rel.starts_with(&format!("{p}/")));
                let mut matching: Vec<&LoadedFileDiff> = diffs
                    .iter()
                    .filter(|f| {
                        if is_reinserted {
                            f.snapshot_id >= snap_id
                        } else {
                            f.snapshot_id == snap_id
                        }
                    })
                    .collect();
                matching.sort_by_key(|a| std::cmp::Reverse(a.snapshot_id));
                for fd in matching {
                    if let Some(sn) = working.get_mut(&rel) {
                        if !fd.blocks.is_empty() {
                            // Diverged snapshot blocks carry the shared
                            // BlockInfo length, which an in-place append may
                            // have grown. The snapshot view ends at file_size.
                            sn.blocks = fd.blocks.clone();
                            if let Some(fsize) = fd.file_size {
                                truncate_snapshot_blocks(&mut sn.blocks, fsize);
                            }
                        } else if let Some(fsize) = fd.file_size {
                            truncate_snapshot_blocks(&mut sn.blocks, fsize);
                        }
                        if let Some(copy) = &fd.snapshot_copy {
                            if let Ok((u, g, m)) = names(strings, copy.permission.unwrap_or(0)) {
                                sn.user = u;
                                sn.group = g;
                                sn.mode = m;
                            }
                            if let Some(mt) = copy.modification_time {
                                sn.mtime = mt;
                            }
                            if let Some(at) = copy.access_time {
                                sn.atime = at;
                            }
                            if let Some(rep) = copy.replication {
                                sn.replication = rep;
                            }
                            if let Ok(acls) = unpack_acls(file_id, copy.acl.as_ref(), strings) {
                                sn.acls = acls;
                            }
                            if let Ok(xattrs) = file_xattrs(file_id, copy, strings) {
                                sn.xattrs = xattrs;
                            }
                        }
                    }
                }
            }

            trees.push((snap_id, working.clone()));
        }

        if let Some(root_node) = namespace.nodes.get_mut(&root_id) {
            for (snap_id, tree) in trees {
                if let Some(snap) = root_node.snapshots.iter_mut().find(|s| s.id == snap_id) {
                    snap.tree = tree;
                }
            }
        }
    }

    // Remove deleted-snapshot-only inodes (and their descendants) from live namespace.nodes
    // so only live inodes remain in namespace.nodes and the orphan check passes cleanly.
    if !all_deleted_roots.is_empty() {
        let mut to_remove: Vec<u64> = Vec::new();
        let mut stack: Vec<u64> = all_deleted_roots
            .into_iter()
            .filter(|id| namespace.nodes.get(id).is_some_and(|n| n.parent.is_none()))
            .collect();
        while let Some(id) = stack.pop() {
            to_remove.push(id);
            if let Some(node) = namespace.nodes.get(&id) {
                stack.extend(node.child_ids.iter().copied());
            }
        }
        for id in to_remove {
            if let Some(node) = namespace.nodes.remove(&id) {
                namespace.snapshot_deleted.insert(id, node);
            }
            namespace.children.remove(&id);
        }
    }

    Ok(())
}

fn capture_loaded_subtree(
    namespace: &Namespace,
    root_id: u64,
    rel: &str,
    out: &mut BTreeMap<String, crate::snapshot::SnapshotNode>,
) {
    let mut stack = vec![(root_id, rel.to_string())];
    while let Some((id, cur_rel)) = stack.pop() {
        let Some(node) = namespace.nodes.get(&id) else {
            continue;
        };
        let mut child_names = Vec::new();
        if node.kind == Kind::Directory {
            for &cid in &node.child_ids {
                if let Some(cn) = namespace.nodes.get(&cid) {
                    child_names.push(cn.name.clone());
                    let crel = if cur_rel.is_empty() {
                        cn.name.clone()
                    } else {
                        format!("{cur_rel}/{}", cn.name)
                    };
                    stack.push((cid, crel));
                }
            }
            child_names.sort();
        }
        out.insert(
            cur_rel,
            crate::snapshot::SnapshotNode::from_node(node, child_names),
        );
    }
}

fn truncate_snapshot_blocks(blocks: &mut Vec<crate::namespace::BlockMeta>, target_len: u64) {
    let mut acc = 0u64;
    let mut keep = 0usize;
    for b in blocks.iter_mut() {
        if acc >= target_len {
            break;
        }
        let rem = target_len - acc;
        if b.num_bytes > rem {
            b.num_bytes = rem;
        }
        acc += b.num_bytes;
        keep += 1;
    }
    blocks.truncate(keep);
}

fn load_secret(
    file: &mut File,
    namespace: &mut Namespace,
    summary: &FileSummary,
) -> Result<(), HdfsError> {
    let Some((offset, length)) = section(summary, "SECRET_MANAGER") else {
        return Ok(());
    };
    let mut remaining = length;
    seek(file, offset)?;
    let message = read_message::<SecretManagerSection>(file, &mut remaining)?;
    namespace.delegation_key_id = message.current_id.unwrap_or(0);
    namespace.delegation_sequence = message.token_sequence_number.unwrap_or(0);
    let keys = message.num_keys.unwrap_or(0);
    let tokens = message.num_tokens.unwrap_or(0);
    for _ in 0..keys {
        let key = read_message::<DelegationKey>(file, &mut remaining)?;
        namespace.delegation_keys.push(DelegKey {
            id: key.id.unwrap_or(0),
            expiry: key.expiry_date.unwrap_or(0),
            key: key.key.unwrap_or_default(),
        });
    }
    for _ in 0..tokens {
        let token = read_message::<PersistToken>(file, &mut remaining)?;
        namespace.delegation_tokens.push(DelegToken {
            owner: token.owner.unwrap_or_default(),
            renewer: token.renewer.unwrap_or_default(),
            real_user: token.real_user.unwrap_or_default(),
            issue_date: token.issue_date.unwrap_or(0),
            max_date: token.max_date.unwrap_or(0),
            sequence: token.sequence_number.unwrap_or(0),
            master_key_id: token.master_key_id.unwrap_or(0),
            expiry: token.expiry_date.unwrap_or(0),
        });
    }
    expect_consumed(remaining, "SECRET_MANAGER")
}

fn load_cache(
    file: &mut File,
    namespace: &mut Namespace,
    offset: u64,
    length: u64,
) -> Result<(), HdfsError> {
    let mut remaining = length;
    seek(file, offset)?;
    let message = read_message::<CacheManagerSection>(file, &mut remaining)?;
    namespace.cache_image_present = true;
    namespace.next_directive_id = message.next_directive_id;
    namespace.cache_pools.clear();
    namespace.cache_directives.clear();
    for _ in 0..message.num_pools {
        let pool = read_message::<CachePoolInfoProto>(file, &mut remaining)?;
        let name = pool.pool_name.unwrap_or_default();
        namespace.cache_pools.insert(
            name.clone(),
            crate::namespace::CachePool {
                name,
                owner: pool.owner_name,
                group: pool.group_name,
                mode: pool.mode.map(|mode| (mode as u16) & 0o1777),
                limit: pool.limit,
                max_relative_expiry_ms: pool.max_relative_expiry,
                default_replication: pool
                    .default_replication
                    .and_then(|value| u16::try_from(value).ok()),
            },
        );
    }
    for _ in 0..message.num_directives {
        let directive = read_message::<CacheDirectiveInfoProto>(file, &mut remaining)?;
        let id = directive.id.unwrap_or(0);
        if directive
            .expiration
            .is_some_and(|expiry| expiry.is_relative)
        {
            return Err(HdfsError::Protocol(format!(
                "cache directive {id} has a relative expiration"
            )));
        }
        namespace.cache_directives.insert(
            id,
            crate::namespace::CacheDirective {
                id,
                path: directive.path,
                replication: directive
                    .replication
                    .and_then(|value| u16::try_from(value).ok()),
                pool: directive.pool,
                expiration: directive.expiration.map(|expiry| expiry.millis),
            },
        );
    }
    expect_consumed(remaining, "CACHE_MANAGER")
}

fn load_type_quotas(
    inode_id: u64,
    feature: Option<&QuotaByStorageTypeFeatureProto>,
) -> Result<Vec<(u32, i64)>, HdfsError> {
    let Some(feature) = feature else {
        return Ok(Vec::new());
    };
    let mut quotas = Vec::new();
    for entry in &feature.quotas {
        let ordinal = storage_type_ordinal(entry.storage_type)?;
        let quota = i64::try_from(entry.quota).map_err(|_| {
            HdfsError::Protocol(format!(
                "inode {inode_id} storage-type quota does not fit a signed long"
            ))
        })?;
        if quota >= 0 {
            quotas.push((ordinal, quota));
        }
    }
    Ok(quotas)
}

fn type_quota_feature(
    quotas: &[(u32, i64)],
) -> Result<Option<QuotaByStorageTypeFeatureProto>, HdfsError> {
    // `StorageType.getTypesSupportingQuota` is the non-transient types, in
    // enum order: SSD, DISK, ARCHIVE, PROVIDED.
    let mut entries = Vec::new();
    for ordinal in [1u32, 2, 3, 4] {
        let Some((_, quota)) = quotas.iter().find(|(kind, _)| *kind == ordinal) else {
            continue;
        };
        if *quota < 0 {
            continue;
        }
        entries.push(QuotaByStorageTypeEntryProto {
            storage_type: storage_type_proto(ordinal)?,
            quota: u64::try_from(*quota).map_err(|_| {
                HdfsError::Protocol(format!("storage-type quota {quota} is negative"))
            })?,
        });
    }
    for (ordinal, quota) in quotas {
        if *quota >= 0 && !matches!(*ordinal, 1..=4) {
            return Err(HdfsError::Protocol(format!(
                "storage type {ordinal} does not support a quota in the image"
            )));
        }
    }
    if entries.is_empty() {
        Ok(None)
    } else {
        Ok(Some(QuotaByStorageTypeFeatureProto { quotas: entries }))
    }
}

fn storage_type_proto(ordinal: u32) -> Result<i32, HdfsError> {
    let proto = match ordinal {
        1 => StorageTypeProto::Ssd,
        2 => StorageTypeProto::Disk,
        3 => StorageTypeProto::Archive,
        4 => StorageTypeProto::Provided,
        _ => {
            return Err(HdfsError::Protocol(format!(
                "storage type ordinal {ordinal} is not an image quota type"
            )))
        }
    };
    Ok(proto as i32)
}

fn storage_type_ordinal(proto: i32) -> Result<u32, HdfsError> {
    let ordinal = match StorageTypeProto::try_from(proto) {
        Ok(StorageTypeProto::RamDisk) => 0,
        Ok(StorageTypeProto::Ssd) => 1,
        Ok(StorageTypeProto::Disk) => 2,
        Ok(StorageTypeProto::Archive) => 3,
        Ok(StorageTypeProto::Provided) => 4,
        Ok(StorageTypeProto::Nvdimm) => 5,
        Err(_) => {
            return Err(HdfsError::Protocol(format!(
                "storage type proto {proto} is not a Hadoop type"
            )))
        }
    };
    Ok(ordinal)
}

struct LoadedStrings {
    by_id: BTreeMap<u32, String>,
    order: Vec<(u32, String)>,
}

fn load_strings(file: &mut File, summary: &FileSummary) -> Result<LoadedStrings, HdfsError> {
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
    let mut order = Vec::with_capacity(count);
    for _ in 0..count {
        let entry = read_message::<StringEntry>(file, &mut remaining)?;
        let id = entry.id.unwrap_or(0);
        // An empty string is a real entry. Java stores one for an ACL name
        // that was registered and then left unused.
        let value = entry.r#str.unwrap_or_default();
        order.push((id, value.clone()));
        strings.insert(id, value);
    }
    expect_consumed(remaining, "STRING_TABLE")?;
    Ok(LoadedStrings {
        by_id: strings,
        order,
    })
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
            let type_quotas = load_type_quotas(inode.id, dir.type_quotas.as_ref())?;
            let (policy, xattrs) = directory_xattrs(inode.id, dir, strings)?;
            let acls = unpack_acls(inode.id, dir.acl.as_ref(), strings)?;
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
                    acls,
                    xattrs,
                    type_quotas,
                ),
            )
        }
        Kind::File => {
            let file = inode.file.as_ref().ok_or_else(|| {
                HdfsError::Protocol(format!("inode {} has no file body", inode.id))
            })?;
            let _ec_id = file.erasure_coding_policy_id.unwrap_or(0);
            let (user, group, mode) = names(strings, file.permission.unwrap_or(0))?;
            let acls = unpack_acls(inode.id, file.acl.as_ref(), strings)?;
            let xattrs = file_xattrs(inode.id, file, strings)?;
            (
                user,
                group,
                mode,
                file.modification_time.unwrap_or(0),
                file.access_time.unwrap_or(0),
                Extra::file(file, acls, xattrs)?,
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
        ec_policy_id: extra.ec_policy_id,
        ns_quota: extra.ns_quota,
        ds_quota: extra.ds_quota,
        target: extra.target,
        child_ids: std::collections::BTreeSet::new(),
        acls: extra.acls,
        xattrs: extra.xattrs,
        snapshottable: false,
        snapshots: Vec::new(),
        type_quotas: extra.type_quotas,
    })
}

struct Extra {
    replication: u32,
    block_size: u64,
    blocks: Vec<BlockMeta>,
    client_name: Option<String>,
    client_machine: Option<String>,
    storage_policy: u32,
    ec_policy_id: u8,
    ns_quota: i64,
    ds_quota: i64,
    target: String,
    acls: Vec<AclRecord>,
    xattrs: Vec<XAttrRecord>,
    type_quotas: Vec<(u32, i64)>,
}

impl Extra {
    fn dir(
        ns_quota: i64,
        ds_quota: i64,
        storage_policy: u32,
        acls: Vec<AclRecord>,
        xattrs: Vec<XAttrRecord>,
        type_quotas: Vec<(u32, i64)>,
    ) -> Self {
        Self {
            replication: 0,
            block_size: 0,
            blocks: Vec::new(),
            client_name: None,
            client_machine: None,
            storage_policy,
            ec_policy_id: 0,
            ns_quota,
            ds_quota,
            target: String::new(),
            acls,
            xattrs,
            type_quotas,
        }
    }

    fn file(
        file: &INodeFile,
        acls: Vec<AclRecord>,
        xattrs: Vec<XAttrRecord>,
    ) -> Result<Self, HdfsError> {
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
            ec_policy_id: file.erasure_coding_policy_id.unwrap_or(0) as u8,
            ns_quota: -1,
            ds_quota: -1,
            target: String::new(),
            acls,
            xattrs,
            type_quotas: Vec::new(),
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
            ec_policy_id: 0,
            ns_quota: -1,
            ds_quota: -1,
            target,
            acls: Vec::new(),
            xattrs: Vec::new(),
            type_quotas: Vec::new(),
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

fn directory_xattrs(
    inode_id: u64,
    dir: &INodeDirectory,
    strings: &BTreeMap<u32, String>,
) -> Result<(u32, Vec<XAttrRecord>), HdfsError> {
    let Some(feature) = &dir.x_attrs else {
        return Ok((0, Vec::new()));
    };
    decode_xattrs(inode_id, &feature.x_attrs, strings)
}

fn file_xattrs(
    inode_id: u64,
    file: &INodeFile,
    strings: &BTreeMap<u32, String>,
) -> Result<Vec<XAttrRecord>, HdfsError> {
    let Some(feature) = &file.x_attrs else {
        return Ok(Vec::new());
    };
    let (policy, records) = decode_xattrs(inode_id, &feature.x_attrs, strings)?;
    if policy != 0 {
        return Err(HdfsError::Protocol(format!(
            "file {inode_id} stores a directory storage policy xattr"
        )));
    }
    Ok(records)
}

fn decode_xattrs(
    inode_id: u64,
    xattrs: &[XAttrCompactProto],
    strings: &BTreeMap<u32, String>,
) -> Result<(u32, Vec<XAttrRecord>), HdfsError> {
    let mut policy = 0u32;
    let mut records = Vec::new();
    for xattr in xattrs {
        let (namespace, serial) = unpack_xattr_name(xattr.name);
        let name = lookup_string(strings, XATTR_TABLE, serial)?;
        let value = xattr.value.clone().unwrap_or_default();
        if namespace == XATTR_NS_SYSTEM && name == STORAGE_POLICY_XATTR {
            let [byte] = value.as_slice() else {
                return Err(HdfsError::Protocol(format!(
                    "inode {inode_id} storage policy xattr is not one byte"
                )));
            };
            policy = u32::from(*byte);
            continue;
        }
        records.push(XAttrRecord {
            namespace: u8::try_from(namespace).unwrap_or(255),
            name,
            value,
        });
    }
    Ok((policy, records))
}

fn unpack_acls(
    inode_id: u64,
    feature: Option<&AclFeatureProto>,
    strings: &BTreeMap<u32, String>,
) -> Result<Vec<AclRecord>, HdfsError> {
    let Some(feature) = feature else {
        return Ok(Vec::new());
    };
    let mut records = Vec::new();
    for packed in &feature.entries {
        let bits = *packed;
        let perm = (bits & 7) as u8;
        let kind = ((bits >> 3) & 3) as u8;
        let scope = ((bits >> 5) & 1) as u8;
        let serial = (bits >> 6) & 0x00FF_FFFF;
        let name = if serial == 0 {
            String::new()
        } else if kind == 0 {
            lookup_string(strings, USER_TABLE, serial)?
        } else if kind == 1 {
            lookup_string(strings, GROUP_TABLE, serial)?
        } else {
            return Err(HdfsError::Protocol(format!(
                "inode {inode_id} names a mask or other ACL entry"
            )));
        };
        records.push(AclRecord {
            scope,
            kind,
            perm,
            name,
        });
    }
    Ok(records)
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
    ref_list: &[LoadedInodeRef],
) -> Result<(), HdfsError> {
    let Some((offset, length)) = section(summary, "INODE_DIR") else {
        return Ok(());
    };
    let mut remaining = length;
    seek(file, offset)?;
    while remaining > 0 {
        let entry = read_message::<DirEntry>(file, &mut remaining)?;
        let parent = entry.parent.unwrap_or(0);
        if !namespace.nodes.contains_key(&parent) {
            return Err(HdfsError::Protocol(format!(
                "directory entry parent {parent} is missing"
            )));
        }
        for child in entry.children {
            link_child(namespace, parent, child)?;
        }
        for ref_idx in entry.ref_children {
            let iref = ref_list.get(ref_idx as usize).ok_or_else(|| {
                HdfsError::Protocol(format!(
                    "INODE_DIR ref_children index {ref_idx} out of range (len {})",
                    ref_list.len()
                ))
            })?;
            let child = iref.referred_id();
            link_child(namespace, parent, child)?;
            if let LoadedInodeRef::DstReference {
                referred_id,
                dst_snapshot_id,
            } = *iref
            {
                namespace
                    .dst_references
                    .insert(referred_id, dst_snapshot_id);
            }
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
        node.child_ids.insert(child);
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

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn java_oiv_image_rewrites_byte_for_byte() {
        // A Hadoop 3.5.0 NameNode image: root, directories, one file, an ACL,
        // an xattr, one snapshot, an empty snapshot-diff entry, and string-table
        // serials no inode still names. `hdfs oiv -p XML` is the reference for
        // the fields; this test checks the section bytes the viewer parsed.
        for bytes in [
            include_bytes!("../fixtures/java-fsimage-txid0").as_slice(),
            include_bytes!("../fixtures/java-fsimage-txid19").as_slice(),
        ] {
            let dir = std::env::temp_dir().join(format!(
                "hdfs-java-image-{}-{}",
                std::process::id(),
                bytes.len()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let path = dir.join("fsimage");
            std::fs::write(&path, bytes).unwrap();
            let loaded = read_image(&path).unwrap();
            let out = dir.join("rewritten");
            let mut file = std::fs::File::create(&out).unwrap();
            write_image(&loaded, &mut file).unwrap();
            drop(file);
            let rewritten = std::fs::read(&out).unwrap();
            assert_eq!(rewritten, bytes);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn java_builtin_sections_round_trip() {
        // A Hadoop 3.5.0 format image stores the five built-in policies as id
        // plus DISABLED, with no name, schema, or cell size. The empty snapshot
        // section is counter 0 and numSnapshots 0. The secret-manager section
        // is current id 0, sequence 0, 0 keys, and 0 tokens.
        let mut namespace = Namespace::fresh(7);
        namespace.erasure_policies = (1..=5)
            .map(|id| ErasureCodingPolicyProto {
                name: None,
                schema: None,
                cell_size: None,
                id,
                state: Some(1),
            })
            .collect();
        let dir = std::env::temp_dir().join(format!("hdfs-sections-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("fsimage");
        let mut file = std::fs::File::create(&path).unwrap();
        write_image(&namespace, &mut file).unwrap();
        drop(file);
        let bytes = std::fs::read(&path).unwrap();
        let ec = hex("1e0a04200128010a04200228010a04200328010a04200428010a0420052801");
        let snap = hex("0408001800");
        let secret = hex("080800100018002000");
        assert!(bytes.windows(ec.len()).any(|window| window == ec));
        assert!(bytes.windows(snap.len()).any(|window| window == snap));
        assert!(bytes.windows(secret.len()).any(|window| window == secret));
        let loaded = read_image(&path).unwrap();
        assert_eq!(loaded.erasure_policies.len(), 5);
        for (index, policy) in loaded.erasure_policies.iter().enumerate() {
            assert_eq!(policy.id, u32::try_from(index + 1).unwrap());
            assert_eq!(policy.state, Some(1));
            assert!(policy.name.is_none());
            assert!(policy.schema.is_none());
            assert!(policy.cell_size.is_none());
        }
        assert_eq!(loaded.snapshot_counter, 0);
        assert!(loaded.delegation_keys.is_empty());
        assert!(loaded.delegation_tokens.is_empty());
        let again = dir.join("again");
        let mut file = std::fs::File::create(&again).unwrap();
        write_image(&loaded, &mut file).unwrap();
        drop(file);
        let rewritten = std::fs::read(&again).unwrap();
        assert!(rewritten.windows(ec.len()).any(|window| window == ec));
        assert!(rewritten.windows(snap.len()).any(|window| window == snap));
        assert!(rewritten
            .windows(secret.len())
            .any(|window| window == secret));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cache_and_storage_type_quotas_round_trip_and_an_empty_cache_section_is_omitted() {
        let mut namespace = Namespace::fresh(7);
        namespace
            .mkdir(16_600, "/q", 1, "alice", "staff", 0o755)
            .unwrap();
        namespace.set_quota("/q", 10, 20).unwrap();
        namespace.set_quota_by_storage_type("/q", 1, 30).unwrap();
        namespace
            .add_cache_pool(crate::namespace::CachePool {
                name: "pool".into(),
                owner: Some("alice".into()),
                group: Some("staff".into()),
                mode: Some(0o755),
                limit: Some(1000),
                max_relative_expiry_ms: None,
                default_replication: None,
            })
            .unwrap();
        namespace
            .add_cache_directive(crate::namespace::CacheDirective {
                id: 1,
                path: Some("/q".into()),
                replication: Some(1),
                pool: Some("pool".into()),
                expiration: Some(1_700_000_300_000),
            })
            .unwrap();
        let dir = std::env::temp_dir().join(format!("hdfs-cache-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("fsimage");
        let mut file = std::fs::File::create(&path).unwrap();
        write_image(&namespace, &mut file).unwrap();
        drop(file);
        let loaded = read_image(&path).unwrap();
        assert_eq!(loaded.node(16_600).unwrap().ns_quota, 10);
        assert_eq!(loaded.node(16_600).unwrap().ds_quota, 20);
        assert_eq!(loaded.node(16_600).unwrap().type_quotas, vec![(1, 30)]);
        let pool = loaded.cache_pools.get("pool").unwrap();
        assert_eq!(pool.owner.as_deref(), Some("alice"));
        assert_eq!(pool.group.as_deref(), Some("staff"));
        assert_eq!(pool.mode, Some(0o755));
        assert_eq!(pool.limit, Some(1000));
        let directive = loaded.cache_directives.get(&1).unwrap();
        assert_eq!(directive.path.as_deref(), Some("/q"));
        assert_eq!(directive.replication, Some(1));
        assert_eq!(directive.pool.as_deref(), Some("pool"));
        assert_eq!(directive.expiration, Some(1_700_000_300_000));
        assert_eq!(loaded.next_directive_id, 2);
        let empty = dir.join("empty");
        let mut file = std::fs::File::create(&empty).unwrap();
        write_image(&Namespace::fresh(7), &mut file).unwrap();
        drop(file);
        let bytes = std::fs::read(&empty).unwrap();
        assert!(!bytes
            .windows(b"CACHE_MANAGER".len())
            .any(|window| window == b"CACHE_MANAGER"));
        let _ = std::fs::remove_dir_all(&dir);
    }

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
        let mut names: Vec<_> = root
            .child_ids
            .iter()
            .map(|id| loaded.nodes.get(id).unwrap().name.as_str())
            .collect();
        names.sort_by(|left, right| cmp_signed_bytes(left.as_bytes(), right.as_bytes()));
        assert_eq!(names, ["é", "a", "z"]);
        assert_eq!(loaded.erasure_policies.len(), 1);
        assert_eq!(loaded.erasure_policies[0].id, 1);
        let policy_dir = loaded.nodes.values().find(|node| node.name == "a").unwrap();
        assert_eq!(policy_dir.storage_policy, 7);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn malformed_inode_reference_section_fails_closed() {
        let mut ns = Namespace::new();
        let img =
            std::env::temp_dir().join(format!("hdfs-rs-inode-ref-fail-{}.img", std::process::id()));
        // Write a valid image with an INODE_REFERENCE pointing to a non-existent inode.
        {
            let mut f = File::create(&img).unwrap();
            f.write_all(MAGIC).unwrap();
            let mut sections = Vec::new();
            save_name_system(&ns, &mut f, &mut sections).unwrap();
            save_erasure_coding(&ns, &mut f, &mut sections).unwrap();
            let strings = StringIds::from_namespace(&ns).unwrap();
            let empty_plan = SnapshotImagePlan {
                extra_inodes: BTreeMap::new(),
                ref_inodes: std::collections::BTreeSet::new(),
                dir_diffs: Vec::new(),
                file_diffs: Vec::new(),
                has_rich_diffs: false,
            };
            let mut ref_list = Vec::new();
            save_inodes(
                &ns,
                &empty_plan.extra_inodes,
                &strings,
                &mut f,
                &mut sections,
            )
            .unwrap();
            save_directories(&ns, &empty_plan, &mut ref_list, &mut f, &mut sections).unwrap();
            save_under_construction(&ns, &mut f, &mut sections).unwrap();
            save_snapshot(
                &ns,
                &empty_plan,
                &strings,
                &mut ref_list,
                &mut f,
                &mut sections,
            )
            .unwrap();
            ref_list.push(PbInodeReference {
                referred_id: Some(999_999),
                name: Some(b"ghost".to_vec()),
                dst_snapshot_id: None,
                last_snapshot_id: Some(0),
            });
            save_inode_references(&ref_list, &mut f, &mut sections).unwrap();
            save_secret_manager(&ns, &mut f, &mut sections).unwrap();
            save_cache_manager(&ns, &mut f, &mut sections).unwrap();
            save_strings(&strings, &mut f, &mut sections).unwrap();
            let summary = FileSummary {
                ondisk_version: FILE_VERSION,
                layout_version: LAYOUT_VERSION as u32,
                codec: None,
                sections,
            };
            let delimited = delimited_bytes(&summary).unwrap();
            f.write_all(&delimited).unwrap();
            f.write_all(&(delimited.len() as u32).to_be_bytes())
                .unwrap();
        }
        let err = read_image(&img).unwrap_err();
        let _ = std::fs::remove_file(&img);
        assert!(
            err.to_string().contains("INODE_REFERENCE"),
            "expected INODE_REFERENCE fail-closed error, got: {err}"
        );
        let _ = &mut ns;
    }

    #[test]
    #[ignore = "driven by Java 3.5.0 bidirectional fsimage + edit-log interop check"]
    fn java_350_fsimage_acl_xattr_snapshot_interop() {
        use crate::process::NameNodeProcess;
        use crate::snapshot::{resolve_snapshot_path, ResolvedSnapshot};
        use hdfs_proto::vendor::hadoop::hdfs::{
            acl_entry_proto, x_attr_proto, AclEntryProto, XAttrProto,
        };

        if let Ok(out_path) = std::env::var("HDFS_RUST_WRITE_IMG") {
            let mut proc = NameNodeProcess::new();
            proc.become_active(1).unwrap();
            proc.register("dn1");
            proc.heartbeat("dn1", 1_000_000_000, 0, 1_000_000_000);
            let mut all_edits = Vec::new();

            all_edits.extend(proc.mkdirs("/data/sub", 0o755).unwrap());
            all_edits.extend(
                proc.modify_acl_entries(
                    "/data",
                    &[
                        AclEntryProto {
                            r#type: acl_entry_proto::AclEntryTypeProto::User as i32,
                            scope: acl_entry_proto::AclEntryScopeProto::Access as i32,
                            permissions: acl_entry_proto::FsActionProto::ReadExecute as i32,
                            name: Some("alice".into()),
                        },
                        AclEntryProto {
                            r#type: acl_entry_proto::AclEntryTypeProto::User as i32,
                            scope: acl_entry_proto::AclEntryScopeProto::Default as i32,
                            permissions: acl_entry_proto::FsActionProto::Read as i32,
                            name: Some("bob".into()),
                        },
                    ],
                )
                .unwrap(),
            );
            all_edits.extend(
                proc.set_xattr(
                    "/data",
                    &XAttrProto {
                        namespace: x_attr_proto::XAttrNamespaceProto::User as i32,
                        name: "env".into(),
                        value: Some(b"prod".to_vec()),
                    },
                    1,
                )
                .unwrap(),
            );
            all_edits.extend(proc.allow_snapshot("/data").unwrap());

            // 1. Nested file /data/sub/deep.txt with a real 128-byte block, ACL, and xattr
            all_edits.extend(
                proc.create("/data/sub/deep.txt", "c1", 1, 0o644, false, 1024)
                    .unwrap(),
            );
            let (b_deep, _, eb) = proc
                .add_block("/data/sub/deep.txt", "c1", None, &[])
                .unwrap();
            all_edits.extend(eb);
            let _ = proc.received("dn1", "s1", b_deep.id, 128, b_deep.gen_stamp);
            let (_, ec) = proc
                .complete("/data/sub/deep.txt", "c1", Some(128))
                .unwrap();
            all_edits.extend(ec);
            all_edits.extend(
                proc.modify_acl_entries(
                    "/data/sub/deep.txt",
                    &[AclEntryProto {
                        r#type: acl_entry_proto::AclEntryTypeProto::User as i32,
                        scope: acl_entry_proto::AclEntryScopeProto::Access as i32,
                        permissions: acl_entry_proto::FsActionProto::Read as i32,
                        name: Some("alice".into()),
                    }],
                )
                .unwrap(),
            );
            all_edits.extend(
                proc.set_xattr(
                    "/data/sub/deep.txt",
                    &XAttrProto {
                        namespace: x_attr_proto::XAttrNamespaceProto::User as i32,
                        name: "tag".into(),
                        value: Some(b"v1".to_vec()),
                    },
                    1,
                )
                .unwrap(),
            );

            // 2. File /data/mod.txt with a real 100-byte block (will be chmod + appended after s1)
            all_edits.extend(
                proc.create("/data/mod.txt", "c1", 1, 0o644, false, 1024)
                    .unwrap(),
            );
            let (b_mod1, _, eb) = proc.add_block("/data/mod.txt", "c1", None, &[]).unwrap();
            all_edits.extend(eb);
            let _ = proc.received("dn1", "s1", b_mod1.id, 100, b_mod1.gen_stamp);
            let (_, ec) = proc.complete("/data/mod.txt", "c1", Some(100)).unwrap();
            all_edits.extend(ec);

            // Snapshot s1
            let (_, es1) = proc.create_snapshot("/data", Some("s1")).unwrap();
            all_edits.extend(es1);

            // Delete /data/sub/deep.txt, create /data/sub/added.txt (64-byte block), chmod + append /data/mod.txt (+50-byte block)
            let (_, edel) = proc.delete("/data/sub/deep.txt", false).unwrap();
            all_edits.extend(edel);

            all_edits.extend(
                proc.create("/data/sub/added.txt", "c1", 1, 0o644, false, 1024)
                    .unwrap(),
            );
            let (b_add, _, eb) = proc
                .add_block("/data/sub/added.txt", "c1", None, &[])
                .unwrap();
            all_edits.extend(eb);
            let _ = proc.received("dn1", "s1", b_add.id, 64, b_add.gen_stamp);
            let (_, ec) = proc
                .complete("/data/sub/added.txt", "c1", Some(64))
                .unwrap();
            all_edits.extend(ec);

            all_edits.extend(proc.set_permission("/data/mod.txt", 0o600).unwrap());
            let (_, _, eap) = proc
                .append("/data/mod.txt", "c2", "127.0.0.1", false)
                .unwrap();
            all_edits.extend(eap);
            let (b_mod2, _, eb) = proc.add_block("/data/mod.txt", "c2", None, &[]).unwrap();
            all_edits.extend(eb);
            let _ = proc.received("dn1", "s1", b_mod2.id, 50, b_mod2.gen_stamp);
            let (_, ec) = proc.complete("/data/mod.txt", "c2", Some(50)).unwrap();
            all_edits.extend(ec);

            // Snapshot s2
            let (_, es2) = proc.create_snapshot("/data", Some("s2")).unwrap();
            all_edits.extend(es2);

            let mut ns = proc.namespace().clone();
            if let Ok(ns_id) = std::env::var("HDFS_RUST_NAMESPACE_ID") {
                ns.namespace_id = ns_id.parse().unwrap();
            }
            ns.txid = 100;
            let mut f = File::create(&out_path).unwrap();
            write_image(&ns, &mut f).unwrap();

            // Optionally write a Rust edit-log segment containing ACL, xattr, and snapshot opcodes for Java oev verification
            if let Ok(edits_path) = std::env::var("HDFS_RUST_WRITE_EDITS") {
                let mut raw = Vec::new();
                // Hadoop 3.5.0 edit-log header: layoutVersion (-67) + flags (0)
                raw.extend_from_slice(&LAYOUT_VERSION.to_be_bytes());
                raw.extend_from_slice(&0i32.to_be_bytes());
                let mut txid = 1u64;
                let push_frame = |buf: &mut Vec<u8>, code: u8, tid: u64, body: &[u8]| {
                    buf.extend(hdfs_journalnode::encode_edit(code, tid, body).unwrap());
                };
                // OP_START_LOG_SEGMENT (24)
                push_frame(&mut raw, hdfs_journalnode::OP_START_LOG_SEGMENT, txid, &[]);
                txid += 1;
                for e in &all_edits {
                    push_frame(&mut raw, e.code, txid, &e.body);
                    txid += 1;
                }
                // Exercise rename/delete/removeXAttr/disallow opcodes too on a scratch dir
                let mut scratch_proc = NameNodeProcess::new();
                scratch_proc.become_active(1).unwrap();
                for e in scratch_proc.mkdirs("/tmp_snap", 0o755).unwrap() {
                    push_frame(&mut raw, e.code, txid, &e.body);
                    txid += 1;
                }
                let tx_xattr = XAttrProto {
                    namespace: x_attr_proto::XAttrNamespaceProto::User as i32,
                    name: "rm".into(),
                    value: Some(b"1".to_vec()),
                };
                for e in scratch_proc.set_xattr("/tmp_snap", &tx_xattr, 1).unwrap() {
                    push_frame(&mut raw, e.code, txid, &e.body);
                    txid += 1;
                }
                for e in scratch_proc.remove_xattr("/tmp_snap", &tx_xattr).unwrap() {
                    push_frame(&mut raw, e.code, txid, &e.body);
                    txid += 1;
                }
                for e in scratch_proc.allow_snapshot("/tmp_snap").unwrap() {
                    push_frame(&mut raw, e.code, txid, &e.body);
                    txid += 1;
                }
                for e in scratch_proc
                    .create_snapshot("/tmp_snap", Some("a"))
                    .unwrap()
                    .1
                {
                    push_frame(&mut raw, e.code, txid, &e.body);
                    txid += 1;
                }
                for e in scratch_proc.rename_snapshot("/tmp_snap", "a", "b").unwrap() {
                    push_frame(&mut raw, e.code, txid, &e.body);
                    txid += 1;
                }
                for e in scratch_proc.delete_snapshot("/tmp_snap", "b").unwrap() {
                    push_frame(&mut raw, e.code, txid, &e.body);
                    txid += 1;
                }
                for e in scratch_proc.disallow_snapshot("/tmp_snap").unwrap() {
                    push_frame(&mut raw, e.code, txid, &e.body);
                    txid += 1;
                }
                // OP_END_LOG_SEGMENT (25)
                push_frame(&mut raw, hdfs_journalnode::OP_END_LOG_SEGMENT, txid, &[]);
                std::fs::write(&edits_path, &raw).unwrap();
            }
        }

        if let Ok(in_path) = std::env::var("HDFS_JAVA_READ_IMG") {
            let loaded = read_image(Path::new(&in_path)).unwrap();
            // Live tree: /data/sub/deep.txt and /data/sub/added.txt deleted; /data/after_s3.txt present with ACL+xattr
            assert!(loaded.lookup("/data/sub/deep.txt").unwrap().is_none());
            assert!(loaded.lookup("/data/sub/added.txt").unwrap().is_none());
            let after_id = loaded
                .lookup("/data/after_s3.txt")
                .unwrap()
                .expect("/data/after_s3.txt in live tree");
            let after_node = loaded.node(after_id).unwrap();
            assert!(after_node.acls.iter().any(|a| a.name == "dave"));
            assert!(after_node
                .xattrs
                .iter()
                .any(|x| x.name == "origin" && x.value == b"java350"));

            // Snapshot s1: nested /data/sub/deep.txt has 128-byte block, ACL, xattr; /data/mod.txt has 100-byte block & mode 0o644
            let Some(ResolvedSnapshot::Node(s1_deep)) =
                resolve_snapshot_path(&loaded, "/data/.snapshot/s1/sub/deep.txt").unwrap()
            else {
                panic!("missing /data/.snapshot/s1/sub/deep.txt");
            };
            assert_eq!(s1_deep.blocks.len(), 1);
            assert_eq!(s1_deep.blocks[0].num_bytes, 128);
            assert!(s1_deep.acls.iter().any(|a| a.name == "alice"));
            assert!(s1_deep
                .xattrs
                .iter()
                .any(|x| x.name == "tag" && x.value == b"v1"));
            assert!(
                resolve_snapshot_path(&loaded, "/data/.snapshot/s1/sub/added.txt")
                    .unwrap()
                    .is_none()
            );

            let Some(ResolvedSnapshot::Node(s1_mod)) =
                resolve_snapshot_path(&loaded, "/data/.snapshot/s1/mod.txt").unwrap()
            else {
                panic!("missing /data/.snapshot/s1/mod.txt");
            };
            assert_eq!(s1_mod.file_len(), 100);
            assert_eq!(s1_mod.mode & 0o777, 0o644);

            // Snapshot s2: /data/sub/added.txt has 64-byte block; /data/mod.txt has 150 bytes (2 blocks) & mode 0o600
            let Some(ResolvedSnapshot::Node(s2_add)) =
                resolve_snapshot_path(&loaded, "/data/.snapshot/s2/sub/added.txt").unwrap()
            else {
                panic!("missing /data/.snapshot/s2/sub/added.txt");
            };
            assert_eq!(s2_add.blocks.len(), 1);
            assert_eq!(s2_add.blocks[0].num_bytes, 64);

            let Some(ResolvedSnapshot::Node(s2_mod)) =
                resolve_snapshot_path(&loaded, "/data/.snapshot/s2/mod.txt").unwrap()
            else {
                panic!("missing /data/.snapshot/s2/mod.txt");
            };
            assert_eq!(s2_mod.file_len(), 150);
            assert_eq!(s2_mod.mode & 0o777, 0o600);

            // Snapshot s3 (created by Java 3.5.0): has /data/sub/added.txt (64 B) and /data/mod.txt (150 B)
            let Some(ResolvedSnapshot::Node(s3_add)) =
                resolve_snapshot_path(&loaded, "/data/.snapshot/s3/sub/added.txt").unwrap()
            else {
                panic!("missing /data/.snapshot/s3/sub/added.txt");
            };
            assert_eq!(s3_add.blocks[0].num_bytes, 64);
        }

        // Verify Rust replays a Java 3.5.0-written edit-log segment containing ACL/xattr/snapshot ops
        if let (Ok(base_img), Ok(java_edits)) = (
            std::env::var("HDFS_JAVA_BASE_IMG"),
            std::env::var("HDFS_JAVA_READ_EDITS"),
        ) {
            let mut ns = read_image(Path::new(&base_img)).unwrap();
            let raw = std::fs::read(&java_edits).unwrap();
            let frames = hdfs_journalnode::read_frames(&raw).unwrap();
            for frame in &frames {
                crate::edits::apply(&mut ns, frame.code, &frame.body).unwrap();
            }
            let after_id = ns
                .lookup("/data/after_s3.txt")
                .unwrap()
                .expect("/data/after_s3.txt after replaying Java edits");
            let after_node = ns.node(after_id).unwrap();
            assert!(after_node.acls.iter().any(|a| a.name == "dave"));
            assert!(after_node
                .xattrs
                .iter()
                .any(|x| x.name == "origin" && x.value == b"java350"));
            assert!(
                resolve_snapshot_path(&ns, "/data/.snapshot/s3/sub/added.txt")
                    .unwrap()
                    .is_some()
            );
        }
    }
}
