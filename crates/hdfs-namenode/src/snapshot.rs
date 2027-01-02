//! Hadoop 3.5.0 Snapshots: allow/disallow, create/delete/rename,
//! `.snapshot` path resolution, snapshot diff reports, and edit-log codecs.

use std::collections::BTreeMap;

use hdfs_proto::vendor::hadoop::hdfs::{
    hdfs_file_status_proto, FsPermissionProto, HdfsFileStatusProto, SnapshotDiffReportCursorProto,
    SnapshotDiffReportEntryProto, SnapshotDiffReportListingEntryProto,
    SnapshotDiffReportListingProto, SnapshotDiffReportProto, SnapshotListingProto,
    SnapshotStatusProto, SnapshottableDirectoryListingProto, SnapshottableDirectoryStatusProto,
};
use hdfs_proto::HdfsError;

use crate::namespace::{AclRecord, BlockMeta, Kind, Namespace, Node, TakenSnapshot, XAttrRecord};

/// `DFSConfigKeys.DFS_NAMENODE_SNAPSHOT_MAX_LIMIT_DEFAULT`
pub const SNAPSHOT_QUOTA_DEFAULT: u32 = 65_536;

pub const DOT_SNAPSHOT_DIR: &str = ".snapshot";

/// Frozen metadata of one inode inside a snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SnapshotNode {
    pub id: u64,
    pub kind: Kind,
    pub name: String,
    pub user: String,
    pub group: String,
    pub mode: u16,
    pub mtime: u64,
    pub atime: u64,
    pub replication: u32,
    pub block_size: u64,
    pub blocks: Vec<BlockMeta>,
    pub acls: Vec<AclRecord>,
    pub xattrs: Vec<XAttrRecord>,
    pub children: Vec<String>,
    /// Erasure coding policy id of a frozen file (0 = replicated).
    pub ec_policy_id: u8,
}

impl SnapshotNode {
    pub(crate) fn from_node(node: &Node, child_names: Vec<String>) -> Self {
        Self {
            id: node.id,
            kind: node.kind,
            name: node.name.clone(),
            user: node.user.clone(),
            group: node.group.clone(),
            mode: node.mode,
            mtime: node.mtime,
            atime: node.atime,
            replication: node.replication,
            block_size: node.block_size,
            blocks: node.blocks.clone(),
            acls: node.acls.clone(),
            xattrs: node.xattrs.clone(),
            children: child_names,
            ec_policy_id: node.ec_policy_id,
        }
    }

    #[must_use]
    pub(crate) fn file_len(&self) -> u64 {
        self.blocks.iter().map(|b| b.num_bytes).sum()
    }

    #[must_use]
    pub(crate) fn to_temp_node(&self) -> Node {
        Node {
            id: self.id,
            parent: None,
            name: self.name.clone(),
            kind: self.kind,
            user: self.user.clone(),
            group: self.group.clone(),
            mode: self.mode,
            mtime: self.mtime,
            atime: self.atime,
            replication: self.replication,
            block_size: self.block_size,
            blocks: self.blocks.clone(),
            client_name: None,
            client_machine: None,
            storage_policy: 0,
            ec_policy_id: self.ec_policy_id,
            ns_quota: -1,
            ds_quota: -1,
            target: String::new(),
            child_ids: std::collections::BTreeSet::new(),
            acls: self.acls.clone(),
            xattrs: self.xattrs.clone(),
            snapshottable: false,
            snapshots: Vec::new(),
            type_quotas: Vec::new(),
        }
    }
}

pub fn snapshot_exception(message: impl Into<String>) -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.hdfs.protocol.SnapshotException".into(),
        message: message.into(),
    }
}

pub fn snapshot_access_control_exception(message: impl Into<String>) -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.hdfs.protocol.SnapshotAccessControlException".into(),
        message: message.into(),
    }
}

/// Parsed `.snapshot` path:
/// - `/dir/.snapshot` -> `DotSnapshotDir { root: "/dir" }`
/// - `/dir/.snapshot/s1` -> `SnapshotPath { root: "/dir", snap_name: "s1", rel: "" }`
/// - `/dir/.snapshot/s1/a/b` -> `SnapshotPath { root: "/dir", snap_name: "s1", rel: "a/b" }`
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ParsedSnapshotPath {
    DotSnapshotDir {
        root: String,
    },
    SnapshotPath {
        root: String,
        snap_name: String,
        rel: String,
    },
}

#[must_use]
pub(crate) fn parse_snapshot_path(path: &str) -> Option<ParsedSnapshotPath> {
    let parts: Vec<&str> = path.split('/').filter(|p| !p.is_empty()).collect();
    let idx = parts.iter().position(|&p| p == DOT_SNAPSHOT_DIR)?;
    let root = if idx == 0 {
        "/".to_string()
    } else {
        format!("/{}", parts[..idx].join("/"))
    };
    if idx + 1 >= parts.len() {
        return Some(ParsedSnapshotPath::DotSnapshotDir { root });
    }
    let snap_name = parts[idx + 1].to_string();
    let rel = if idx + 2 < parts.len() {
        parts[idx + 2..].join("/")
    } else {
        String::new()
    };
    Some(ParsedSnapshotPath::SnapshotPath {
        root,
        snap_name,
        rel,
    })
}

/// Generate Hadoop default snapshot name `sYYYYMMDD-HHMMSS.mmm` from epoch ms.
#[must_use]
pub(crate) fn default_snapshot_name(now_ms: u64) -> String {
    let secs = (now_ms / 1000) as i64;
    let ms = now_ms % 1000;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let hh = rem / 3600;
    let mm = (rem % 3600) / 60;
    let ss = rem % 60;
    // Howard Hinnant civil-from-days
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("s{year:04}{m:02}{d:02}-{hh:02}{mm:02}{ss:02}.{ms:03}")
}

/// Build a frozen subtree map (relative path -> SnapshotNode) rooted at `root_id`.
pub(crate) fn capture_subtree(
    ns: &Namespace,
    root_id: u64,
) -> Result<BTreeMap<String, SnapshotNode>, HdfsError> {
    let mut tree = BTreeMap::new();
    capture_walk(ns, root_id, "", &mut tree)?;
    Ok(tree)
}

fn capture_walk(
    ns: &Namespace,
    id: u64,
    rel: &str,
    tree: &mut BTreeMap<String, SnapshotNode>,
) -> Result<(), HdfsError> {
    let node = ns.node(id)?;
    let children_map = ns.children_of(id);
    let child_names: Vec<String> = children_map
        .map(|m| m.keys().cloned().collect())
        .unwrap_or_default();
    tree.insert(rel.to_string(), SnapshotNode::from_node(node, child_names));
    if let Some(children) = children_map {
        for (name, &cid) in children {
            let child_rel = if rel.is_empty() {
                name.clone()
            } else {
                format!("{rel}/{name}")
            };
            capture_walk(ns, cid, &child_rel, tree)?;
        }
    }
    Ok(())
}

/// Resolve a `.snapshot` path to either a virtual `.snapshot` dir listing or a frozen `SnapshotNode`.
pub(crate) enum ResolvedSnapshot {
    DotSnapshotDir {
        root_node: Node,
        snapshots: Vec<TakenSnapshot>,
    },
    Node(SnapshotNode),
}

pub(crate) fn resolve_snapshot_path(
    ns: &Namespace,
    path: &str,
) -> Result<Option<ResolvedSnapshot>, HdfsError> {
    let Some(parsed) = parse_snapshot_path(path) else {
        return Ok(None);
    };
    match parsed {
        ParsedSnapshotPath::DotSnapshotDir { root } => {
            let Some(root_id) = ns.lookup(&root)? else {
                return Ok(None);
            };
            let root_node = ns.node(root_id)?;
            if !root_node.snapshottable {
                return Ok(None);
            }
            Ok(Some(ResolvedSnapshot::DotSnapshotDir {
                root_node: root_node.clone(),
                snapshots: root_node.snapshots.clone(),
            }))
        }
        ParsedSnapshotPath::SnapshotPath {
            root,
            snap_name,
            rel,
        } => {
            let Some(root_id) = ns.lookup(&root)? else {
                return Ok(None);
            };
            let root_node = ns.node(root_id)?;
            let Some(snap) = root_node.snapshots.iter().find(|s| s.name == snap_name) else {
                return Ok(None);
            };
            if let Some(entry) = snap.tree.get(&rel) {
                return Ok(Some(ResolvedSnapshot::Node(entry.clone())));
            }
            // If snapshot was loaded from an fsimage with no recorded diffs, fall back to live subtree.
            if snap.tree.is_empty() {
                let target_path = if rel.is_empty() {
                    root.clone()
                } else if root == "/" {
                    format!("/{rel}")
                } else {
                    format!("{root}/{rel}")
                };
                if let Some(id) = ns.lookup(&target_path)? {
                    let n = ns.node(id)?;
                    let cnames = ns
                        .children_of(id)
                        .map(|m| m.keys().cloned().collect())
                        .unwrap_or_default();
                    return Ok(Some(ResolvedSnapshot::Node(SnapshotNode::from_node(
                        n, cnames,
                    ))));
                }
            }
            Ok(None)
        }
    }
}

/// Build `SnapshottableDirectoryListingProto` for `getSnapshottableDirListing`.
pub(crate) fn snapshottable_dir_listing(ns: &Namespace) -> SnapshottableDirectoryListingProto {
    let mut list = Vec::new();
    for (path, node) in ns.snapshottable_dirs() {
        let (parent_fullpath, local_name) = if path == "/" {
            (b"".to_vec(), b"".to_vec())
        } else {
            let (p, n) = path.rsplit_once('/').unwrap_or(("", &path));
            let parent = if p.is_empty() { "/" } else { p };
            (parent.as_bytes().to_vec(), n.as_bytes().to_vec())
        };
        list.push(SnapshottableDirectoryStatusProto {
            dir_status: dir_status_proto(node, local_name),
            snapshot_quota: SNAPSHOT_QUOTA_DEFAULT,
            snapshot_number: u32::try_from(node.snapshots.len()).unwrap_or(u32::MAX),
            parent_fullpath,
        });
    }
    SnapshottableDirectoryListingProto {
        snapshottable_dir_listing: list,
    }
}

/// Build `SnapshotListingProto` for `getSnapshotListing`.
pub(crate) fn snapshot_listing(
    ns: &Namespace,
    snapshot_root: &str,
) -> Result<SnapshotListingProto, HdfsError> {
    let id = ns
        .lookup(snapshot_root)?
        .ok_or_else(|| HdfsError::NotFound(snapshot_root.to_string()))?;
    let node = ns.node(id)?;
    if !node.snapshottable {
        return Err(snapshot_exception(format!(
            "Directory is not a snapshottable directory: {snapshot_root}"
        )));
    }
    let parent_fullpath = if snapshot_root == "/" {
        b"/.snapshot".to_vec()
    } else {
        format!("{snapshot_root}/.snapshot").into_bytes()
    };
    let mut list = Vec::with_capacity(node.snapshots.len());
    let mut template = node.clone();
    template.snapshots.clear();
    for snap in &node.snapshots {
        let mut snap_node = template.clone();
        snap_node.mode = snap.mode;
        snap_node.mtime = snap.mtime;
        snap_node.user = snap.user.clone();
        snap_node.group = snap.group.clone();
        list.push(SnapshotStatusProto {
            dir_status: dir_status_proto(&snap_node, snap.name.as_bytes().to_vec()),
            snapshot_id: snap.id,
            parent_fullpath: parent_fullpath.clone(),
            is_deleted: false,
        });
    }
    Ok(SnapshotListingProto {
        snapshot_listing: list,
    })
}

fn dir_status_proto(node: &Node, local_name: Vec<u8>) -> HdfsFileStatusProto {
    let mut flags = 0u32;
    if !node.acls.is_empty() {
        flags |= 0x01;
    }
    if node.snapshottable {
        flags |= 0x08;
    }
    HdfsFileStatusProto {
        file_type: hdfs_file_status_proto::FileType::IsDir as i32,
        path: local_name,
        length: 0,
        permission: FsPermissionProto {
            perm: u32::from(node.mode),
        },
        owner: node.user.clone(),
        group: node.group.clone(),
        modification_time: node.mtime,
        access_time: node.atime,
        symlink: None,
        block_replication: Some(0),
        blocksize: Some(0),
        locations: None,
        file_id: Some(node.id),
        children_num: Some(-1),
        file_encryption_info: None,
        storage_policy: Some(node.storage_policy),
        ec_policy: None,
        flags: (flags != 0).then_some(flags),
        namespace: None,
    }
}

/// Compute `SnapshotDiffReportProto` between `from_snapshot` and `to_snapshot`.
/// Empty string means the current live tree under `snapshot_root`.
///
/// Port of Hadoop 3.5.0 `SnapshotDiffInfo.java` and
/// `DirectoryWithSnapshotFeature.computeDiffBetweenSnapshots`:
/// - Compares `earlier` vs `later` tree (reversing labels when `from > to`).
/// - Detects renames by matching inode IDs whose `(parent_id, local_name)` changed.
/// - Emits `M <dir>` followed by `+` (non-renamed creates) then `-`/`R` (deletes/renames)
///   per modified directory, recursing only into directories present in both trees.
pub(crate) fn diff_report(
    ns: &Namespace,
    snapshot_root: &str,
    from_snapshot: &str,
    to_snapshot: &str,
) -> Result<SnapshotDiffReportProto, HdfsError> {
    let id = ns
        .lookup(snapshot_root)?
        .ok_or_else(|| HdfsError::NotFound(snapshot_root.to_string()))?;
    let root_node = ns.node(id)?;
    if !root_node.snapshottable {
        return Err(snapshot_exception(format!(
            "Directory is not a snapshottable directory: {snapshot_root}"
        )));
    }
    let from_ord = snapshot_order(root_node, from_snapshot)?;
    let to_ord = snapshot_order(root_node, to_snapshot)?;
    if from_ord == to_ord {
        return Ok(SnapshotDiffReportProto {
            snapshot_root: snapshot_root.to_string(),
            from_snapshot: from_snapshot.to_string(),
            to_snapshot: to_snapshot.to_string(),
            diff_report_entries: Vec::new(),
        });
    }
    let from_earlier = from_ord < to_ord;
    let from_tree = tree_for_snapshot(ns, id, root_node, from_snapshot)?;
    let to_tree = tree_for_snapshot(ns, id, root_node, to_snapshot)?;
    let (earlier, later) = if from_earlier {
        (&from_tree, &to_tree)
    } else {
        (&to_tree, &from_tree)
    };

    // Map inode_id -> (parent_id, local_name, rel_path) in earlier and later trees.
    let earlier_loc = index_tree_locations(earlier);
    let later_loc = index_tree_locations(later);

    // An inode is a rename iff it appears in both trees and its (parent_id, local_name) changed.
    let mut rename_map: BTreeMap<u64, (&str, &str)> = BTreeMap::new();
    for (&inode_id, &(e_parent, e_name, e_path)) in &earlier_loc {
        if let Some(&(l_parent, l_name, l_path)) = later_loc.get(&inode_id) {
            if (e_parent, e_name) != (l_parent, l_name) {
                rename_map.insert(inode_id, (e_path, l_path));
            }
        }
    }

    let mut entries = Vec::new();
    if let Some(e_root) = earlier.get("") {
        emit_dir_diff_entries(
            earlier,
            later,
            &later_loc,
            &rename_map,
            "",
            e_root,
            from_earlier,
            &mut entries,
        );
    }

    Ok(SnapshotDiffReportProto {
        snapshot_root: snapshot_root.to_string(),
        from_snapshot: from_snapshot.to_string(),
        to_snapshot: to_snapshot.to_string(),
        diff_report_entries: entries,
    })
}

fn snapshot_order(root_node: &Node, snap_name: &str) -> Result<usize, HdfsError> {
    if snap_name.is_empty() {
        return Ok(usize::MAX);
    }
    root_node
        .snapshots
        .iter()
        .position(|s| s.name == snap_name)
        .ok_or_else(|| {
            snapshot_exception(format!(
                "Cannot find the snapshot of directory with name {snap_name}"
            ))
        })
}

fn index_tree_locations(
    tree: &BTreeMap<String, SnapshotNode>,
) -> BTreeMap<u64, (Option<u64>, &str, &str)> {
    let mut out = BTreeMap::new();
    if let Some(root) = tree.get("") {
        out.insert(root.id, (None, "", ""));
    }
    for (dir_rel, dir_sn) in tree {
        if dir_sn.kind != Kind::Directory {
            continue;
        }
        for cname in &dir_sn.children {
            let child_rel = if dir_rel.is_empty() {
                cname.clone()
            } else {
                format!("{dir_rel}/{cname}")
            };
            if let Some((k, child_sn)) = tree.get_key_value(&child_rel) {
                out.insert(child_sn.id, (Some(dir_sn.id), cname.as_str(), k.as_str()));
            }
        }
    }
    out
}

#[allow(clippy::too_many_arguments)]
fn emit_dir_diff_entries(
    earlier: &BTreeMap<String, SnapshotNode>,
    later: &BTreeMap<String, SnapshotNode>,
    later_loc: &BTreeMap<u64, (Option<u64>, &str, &str)>,
    rename_map: &BTreeMap<u64, (&str, &str)>,
    e_path: &str,
    e_dir: &SnapshotNode,
    from_earlier: bool,
    entries: &mut Vec<SnapshotDiffReportEntryProto>,
) {
    let Some(&(_, _, l_path)) = later_loc.get(&e_dir.id) else {
        return;
    };
    let Some(l_dir) = later.get(l_path) else {
        return;
    };

    let mut e_children: BTreeMap<&str, u64> = BTreeMap::new();
    for cname in &e_dir.children {
        let crel = join_rel(e_path, cname);
        if let Some(csn) = earlier.get(&crel) {
            e_children.insert(cname.as_str(), csn.id);
        }
    }
    let mut l_children: BTreeMap<&str, u64> = BTreeMap::new();
    for cname in &l_dir.children {
        let crel = join_rel(l_path, cname);
        if let Some(csn) = later.get(&crel) {
            l_children.insert(cname.as_str(), csn.id);
        }
    }

    let created: Vec<(&str, u64)> = l_children
        .iter()
        .filter(|&(name, cid)| e_children.get(name) != Some(cid))
        .map(|(&name, &cid)| (name, cid))
        .collect();
    let deleted: Vec<(&str, u64)> = e_children
        .iter()
        .filter(|&(name, cid)| l_children.get(name) != Some(cid))
        .map(|(&name, &cid)| (name, cid))
        .collect();

    let dir_meta_changed = dir_metadata_modified(e_dir, l_dir);
    if !created.is_empty() || !deleted.is_empty() || dir_meta_changed {
        entries.push(SnapshotDiffReportEntryProto {
            fullpath: e_path.as_bytes().to_vec(),
            modification_label: "M".to_string(),
            target_path: None,
        });
        for (cname, cid) in &created {
            if !rename_map.contains_key(cid) {
                let cpath = join_rel(e_path, cname);
                entries.push(SnapshotDiffReportEntryProto {
                    fullpath: cpath.into_bytes(),
                    modification_label: if from_earlier { "+" } else { "-" }.to_string(),
                    target_path: None,
                });
            }
        }
        for (cname, cid) in &deleted {
            if let Some(&(src_p, dst_p)) = rename_map.get(cid) {
                let (from_p, to_p) = if from_earlier {
                    (src_p, dst_p)
                } else {
                    (dst_p, src_p)
                };
                entries.push(SnapshotDiffReportEntryProto {
                    fullpath: from_p.as_bytes().to_vec(),
                    modification_label: "R".to_string(),
                    target_path: Some(to_p.as_bytes().to_vec()),
                });
            } else {
                let cpath = join_rel(e_path, cname);
                entries.push(SnapshotDiffReportEntryProto {
                    fullpath: cpath.into_bytes(),
                    modification_label: if from_earlier { "-" } else { "+" }.to_string(),
                    target_path: None,
                });
            }
        }
    }

    // Recurse into children present in both trees (in sorted order of earlier names).
    for (cname, cid) in &e_children {
        let Some(&(_, _, child_l_path)) = later_loc.get(cid) else {
            continue;
        };
        let child_e_path = join_rel(e_path, cname);
        let Some(child_e) = earlier.get(&child_e_path) else {
            continue;
        };
        let Some(child_l) = later.get(child_l_path) else {
            continue;
        };
        if child_e.kind == Kind::Directory {
            emit_dir_diff_entries(
                earlier,
                later,
                later_loc,
                rename_map,
                &child_e_path,
                child_e,
                from_earlier,
                entries,
            );
        } else if file_modified(child_e, child_l) {
            entries.push(SnapshotDiffReportEntryProto {
                fullpath: child_e_path.into_bytes(),
                modification_label: "M".to_string(),
                target_path: None,
            });
        }
    }
}

fn join_rel(parent: &str, name: &str) -> String {
    if parent.is_empty() {
        name.to_string()
    } else {
        format!("{parent}/{name}")
    }
}

fn dir_metadata_modified(a: &SnapshotNode, b: &SnapshotNode) -> bool {
    a.mode != b.mode
        || a.user != b.user
        || a.group != b.group
        || a.acls != b.acls
        || a.xattrs != b.xattrs
}

fn file_modified(a: &SnapshotNode, b: &SnapshotNode) -> bool {
    a.mode != b.mode
        || a.user != b.user
        || a.group != b.group
        || a.mtime != b.mtime
        || a.blocks != b.blocks
        || a.acls != b.acls
        || a.xattrs != b.xattrs
}

/// Compute `SnapshotDiffReportListingProto` for `getSnapshotDiffReportListing`.
/// Port of Hadoop 3.5.0 `SnapshotDiffListingInfo.addDirDiff` / `addFileDiff`.
pub(crate) fn diff_report_listing(
    ns: &Namespace,
    snapshot_root: &str,
    from_snapshot: &str,
    to_snapshot: &str,
    _cursor: Option<&SnapshotDiffReportCursorProto>,
) -> Result<SnapshotDiffReportListingProto, HdfsError> {
    let id = ns
        .lookup(snapshot_root)?
        .ok_or_else(|| HdfsError::NotFound(snapshot_root.to_string()))?;
    let root_node = ns.node(id)?;
    if !root_node.snapshottable {
        return Err(snapshot_exception(format!(
            "Directory is not a snapshottable directory: {snapshot_root}"
        )));
    }
    let from_ord = snapshot_order(root_node, from_snapshot)?;
    let to_ord = snapshot_order(root_node, to_snapshot)?;
    if from_ord == to_ord {
        return Ok(SnapshotDiffReportListingProto {
            modified_entries: Vec::new(),
            created_entries: Vec::new(),
            deleted_entries: Vec::new(),
            is_from_earlier: true,
            cursor: Some(SnapshotDiffReportCursorProto {
                start_path: Vec::new(),
                index: -1,
            }),
        });
    }
    let from_earlier = from_ord < to_ord;
    let from_tree = tree_for_snapshot(ns, id, root_node, from_snapshot)?;
    let to_tree = tree_for_snapshot(ns, id, root_node, to_snapshot)?;
    let (earlier, later) = if from_earlier {
        (&from_tree, &to_tree)
    } else {
        (&to_tree, &from_tree)
    };

    let earlier_loc = index_tree_locations(earlier);
    let later_loc = index_tree_locations(later);
    let mut rename_map: BTreeMap<u64, (&str, &str)> = BTreeMap::new();
    for (&inode_id, &(e_parent, e_name, e_path)) in &earlier_loc {
        if let Some(&(l_parent, l_name, l_path)) = later_loc.get(&inode_id) {
            if (e_parent, e_name) != (l_parent, l_name) {
                rename_map.insert(inode_id, (e_path, l_path));
            }
        }
    }

    let mut modified_entries = Vec::new();
    let mut created_entries = Vec::new();
    let mut deleted_entries = Vec::new();
    if let Some(e_root) = earlier.get("") {
        emit_dir_listing_entries(
            earlier,
            later,
            &later_loc,
            &rename_map,
            "",
            e_root,
            &mut modified_entries,
            &mut created_entries,
            &mut deleted_entries,
        );
    }

    Ok(SnapshotDiffReportListingProto {
        modified_entries,
        created_entries,
        deleted_entries,
        is_from_earlier: from_earlier,
        cursor: Some(SnapshotDiffReportCursorProto {
            start_path: Vec::new(),
            index: -1,
        }),
    })
}

#[allow(clippy::too_many_arguments)]
fn emit_dir_listing_entries(
    earlier: &BTreeMap<String, SnapshotNode>,
    later: &BTreeMap<String, SnapshotNode>,
    later_loc: &BTreeMap<u64, (Option<u64>, &str, &str)>,
    rename_map: &BTreeMap<u64, (&str, &str)>,
    e_path: &str,
    e_dir: &SnapshotNode,
    modified_entries: &mut Vec<SnapshotDiffReportListingEntryProto>,
    created_entries: &mut Vec<SnapshotDiffReportListingEntryProto>,
    deleted_entries: &mut Vec<SnapshotDiffReportListingEntryProto>,
) {
    let Some(&(_, _, l_path)) = later_loc.get(&e_dir.id) else {
        return;
    };
    let Some(l_dir) = later.get(l_path) else {
        return;
    };

    let mut e_children: BTreeMap<&str, u64> = BTreeMap::new();
    for cname in &e_dir.children {
        let crel = join_rel(e_path, cname);
        if let Some(csn) = earlier.get(&crel) {
            e_children.insert(cname.as_str(), csn.id);
        }
    }
    let mut l_children: BTreeMap<&str, u64> = BTreeMap::new();
    for cname in &l_dir.children {
        let crel = join_rel(l_path, cname);
        if let Some(csn) = later.get(&crel) {
            l_children.insert(cname.as_str(), csn.id);
        }
    }

    let created: Vec<(&str, u64)> = l_children
        .iter()
        .filter(|&(name, cid)| e_children.get(name) != Some(cid))
        .map(|(&name, &cid)| (name, cid))
        .collect();
    let deleted: Vec<(&str, u64)> = e_children
        .iter()
        .filter(|&(name, cid)| l_children.get(name) != Some(cid))
        .map(|(&name, &cid)| (name, cid))
        .collect();

    if !created.is_empty() || !deleted.is_empty() || dir_metadata_modified(e_dir, l_dir) {
        modified_entries.push(SnapshotDiffReportListingEntryProto {
            fullpath: e_path.as_bytes().to_vec(),
            dir_id: e_dir.id,
            is_reference: true,
            target_path: None,
            file_id: Some(e_dir.id),
        });
        for (cname, cid) in &created {
            let cpath = join_rel(e_path, cname);
            created_entries.push(SnapshotDiffReportListingEntryProto {
                fullpath: cpath.into_bytes(),
                dir_id: e_dir.id,
                is_reference: rename_map.contains_key(cid),
                target_path: None,
                file_id: Some(*cid),
            });
        }
        for (cname, cid) in &deleted {
            let cpath = join_rel(e_path, cname);
            if let Some(&(_, dst_p)) = rename_map.get(cid) {
                deleted_entries.push(SnapshotDiffReportListingEntryProto {
                    fullpath: cpath.into_bytes(),
                    dir_id: e_dir.id,
                    is_reference: true,
                    target_path: Some(dst_p.as_bytes().to_vec()),
                    file_id: Some(*cid),
                });
            } else {
                deleted_entries.push(SnapshotDiffReportListingEntryProto {
                    fullpath: cpath.into_bytes(),
                    dir_id: e_dir.id,
                    is_reference: false,
                    target_path: None,
                    file_id: Some(*cid),
                });
            }
        }
    }

    for (cname, cid) in &e_children {
        let Some(&(_, _, child_l_path)) = later_loc.get(cid) else {
            continue;
        };
        let child_e_path = join_rel(e_path, cname);
        let Some(child_e) = earlier.get(&child_e_path) else {
            continue;
        };
        let Some(child_l) = later.get(child_l_path) else {
            continue;
        };
        if child_e.kind == Kind::Directory {
            emit_dir_listing_entries(
                earlier,
                later,
                later_loc,
                rename_map,
                &child_e_path,
                child_e,
                modified_entries,
                created_entries,
                deleted_entries,
            );
        } else if file_modified(child_e, child_l) {
            modified_entries.push(SnapshotDiffReportListingEntryProto {
                fullpath: child_e_path.into_bytes(),
                dir_id: e_dir.id,
                is_reference: false,
                target_path: None,
                file_id: Some(child_e.id),
            });
        }
    }
}

fn tree_for_snapshot(
    ns: &Namespace,
    root_id: u64,
    root_node: &Node,
    snap_name: &str,
) -> Result<BTreeMap<String, SnapshotNode>, HdfsError> {
    if snap_name.is_empty() {
        return capture_subtree(ns, root_id);
    }
    let snap = root_node
        .snapshots
        .iter()
        .find(|s| s.name == snap_name)
        .ok_or_else(|| {
            snapshot_exception(format!(
                "Cannot find the snapshot of directory with name {snap_name}"
            ))
        })?;
    if !snap.tree.is_empty() {
        Ok(snap.tree.clone())
    } else {
        capture_subtree(ns, root_id)
    }
}

// --- Edit-log encoders (verified against Hadoop 3.5.0 FSEditLogOp) ---

fn put_utf8(out: &mut Vec<u8>, s: &str) {
    let bytes = s.as_bytes();
    out.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    out.extend_from_slice(bytes);
}

fn put_rpc_empty(out: &mut Vec<u8>) {
    out.extend_from_slice(&0u16.to_be_bytes());
    out.extend_from_slice(&(-2i32).to_be_bytes());
}

#[must_use]
pub(crate) fn encode_allow_snapshot(root: &str) -> Vec<u8> {
    let mut out = Vec::new();
    put_utf8(&mut out, root);
    out
}

#[must_use]
pub(crate) fn encode_disallow_snapshot(root: &str) -> Vec<u8> {
    let mut out = Vec::new();
    put_utf8(&mut out, root);
    out
}

#[must_use]
pub(crate) fn encode_create_snapshot(root: &str, name: &str, mtime: u64) -> Vec<u8> {
    let mut out = Vec::new();
    put_utf8(&mut out, root);
    put_utf8(&mut out, name);
    out.extend_from_slice(&mtime.to_be_bytes());
    put_rpc_empty(&mut out);
    out
}

#[must_use]
pub(crate) fn encode_delete_snapshot(root: &str, name: &str, mtime: u64) -> Vec<u8> {
    let mut out = Vec::new();
    put_utf8(&mut out, root);
    put_utf8(&mut out, name);
    out.extend_from_slice(&mtime.to_be_bytes());
    put_rpc_empty(&mut out);
    out
}

#[must_use]
pub(crate) fn encode_rename_snapshot(
    root: &str,
    old_name: &str,
    new_name: &str,
    mtime: u64,
) -> Vec<u8> {
    let mut out = Vec::new();
    put_utf8(&mut out, root);
    put_utf8(&mut out, old_name);
    put_utf8(&mut out, new_name);
    out.extend_from_slice(&mtime.to_be_bytes());
    put_rpc_empty(&mut out);
    out
}

/// Format snapshot diff report matching Hadoop `hdfs snapshotDiff`.
#[must_use]
pub fn format_diff_report(report: &SnapshotDiffReportProto) -> String {
    let from_label = if report.from_snapshot.is_empty() {
        "current directory".to_string()
    } else {
        format!("snapshot {}", report.from_snapshot)
    };
    let to_label = if report.to_snapshot.is_empty() {
        "current directory".to_string()
    } else {
        format!("snapshot {}", report.to_snapshot)
    };
    let mut out = format!(
        "Difference between {from_label} and {to_label} under directory {}:\n",
        report.snapshot_root
    );
    for entry in &report.diff_report_entries {
        let p = String::from_utf8_lossy(&entry.fullpath);
        let display_p = if p.is_empty() {
            ".".to_string()
        } else {
            format!("./{p}")
        };
        if let Some(target) = &entry.target_path {
            let t = String::from_utf8_lossy(target);
            let display_t = if t.is_empty() {
                ".".to_string()
            } else {
                format!("./{t}")
            };
            out.push_str(&format!(
                "{}\t{display_p} -> {display_t}\n",
                entry.modification_label
            ));
        } else {
            out.push_str(&format!("{}\t{display_p}\n", entry.modification_label));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_snapshot_paths() {
        assert_eq!(parse_snapshot_path("/a/b"), None);
        assert_eq!(
            parse_snapshot_path("/a/.snapshot"),
            Some(ParsedSnapshotPath::DotSnapshotDir { root: "/a".into() })
        );
        assert_eq!(
            parse_snapshot_path("/a/.snapshot/s1"),
            Some(ParsedSnapshotPath::SnapshotPath {
                root: "/a".into(),
                snap_name: "s1".into(),
                rel: String::new(),
            })
        );
        assert_eq!(
            parse_snapshot_path("/a/.snapshot/s1/sub/file.txt"),
            Some(ParsedSnapshotPath::SnapshotPath {
                root: "/a".into(),
                snap_name: "s1".into(),
                rel: "sub/file.txt".into(),
            })
        );
    }

    #[test]
    fn listing_many_snapshots_returns_sorted_entries() {
        use crate::process::NameNodeProcess;

        let mut proc = NameNodeProcess::new();
        proc.become_active(1).unwrap();
        proc.mkdirs("/data", 0o755).unwrap();
        proc.allow_snapshot("/data").unwrap();
        for i in (0..300).rev() {
            proc.create_snapshot("/data", Some(&format!("s{i:04}")))
                .unwrap();
        }
        let bytes = crate::nnrpc::encode_get_listing_response_for_test(&proc, "/data/.snapshot");
        // The first entries must be in sorted name order.
        assert!(!bytes.is_empty());
        let first = bytes.windows(5).position(|w| w == b"s0000").unwrap();
        let second = bytes.windows(5).position(|w| w == b"s0001").unwrap();
        assert!(first < second);

        let listing = super::snapshot_listing(proc.namespace(), "/data").unwrap();
        assert_eq!(listing.snapshot_listing.len(), 300);
        let ns = proc.namespace();
        let id = ns.lookup("/data").unwrap().unwrap();
        assert_eq!(ns.node(id).unwrap().snapshots.len(), 300);
    }

    #[test]
    fn namenode_snapshot_lifecycle_diff_edit_and_fsimage_round_trip() {
        use crate::process::NameNodeProcess;

        let mut proc = NameNodeProcess::new();
        proc.become_active(1).unwrap();

        let mut all_edits = Vec::new();
        all_edits.extend(proc.mkdirs("/data", 0o755).unwrap());
        all_edits.extend(
            proc.create("/data/f1.txt", "cli", 3, 0o644, false, 134_217_728)
                .unwrap(),
        );
        all_edits.extend(proc.allow_snapshot("/data").unwrap());

        let (snap_path, edits) = proc.create_snapshot("/data", Some("s1")).unwrap();
        assert_eq!(snap_path, "/data/.snapshot/s1");
        all_edits.extend(edits);

        // Mutate live tree after s1: add f2.txt and delete f1.txt
        all_edits.extend(
            proc.create("/data/f2.txt", "cli", 3, 0o644, false, 134_217_728)
                .unwrap(),
        );
        let (_, del_edits) = proc.delete("/data/f1.txt", false).unwrap();
        all_edits.extend(del_edits);

        let (_, edits2) = proc.create_snapshot("/data", Some("s2")).unwrap();
        all_edits.extend(edits2);

        // Diff s1 -> s2 should show - f1.txt and + f2.txt
        let report = proc.get_snapshot_diff_report("/data", "s1", "s2").unwrap();
        assert!(report
            .diff_report_entries
            .iter()
            .any(|e| e.modification_label == "-" && e.fullpath == b"f1.txt"));
        assert!(report
            .diff_report_entries
            .iter()
            .any(|e| e.modification_label == "+" && e.fullpath == b"f2.txt"));

        // .snapshot path resolution reads f1.txt from s1 even though it's deleted from live tree!
        assert!(proc.get_file_info("/data/f1.txt").unwrap().is_none());
        assert!(proc
            .get_file_info("/data/.snapshot/s1/f1.txt")
            .unwrap()
            .is_some());

        // Rename s2 -> s2_renamed
        all_edits.extend(proc.rename_snapshot("/data", "s2", "s2_renamed").unwrap());
        let listing = proc.get_snapshot_listing("/data").unwrap();
        assert_eq!(listing.snapshot_listing.len(), 2);

        // Replay all edits into fresh Namespace and round-trip fsimage
        let mut replayed = Namespace::new();
        for edit in &all_edits {
            crate::edits::apply(&mut replayed, edit.code, &edit.body).unwrap();
        }
        let img = std::env::temp_dir().join(format!(
            "hdfs-rs-snap-test-{}-fsimage_0000000000000000010",
            std::process::id()
        ));
        {
            let mut f = std::fs::File::create(&img).unwrap();
            crate::fsimage::write_image(&replayed, &mut f).unwrap();
        }
        let loaded = crate::fsimage::read_image(&img).unwrap();
        let _ = std::fs::remove_file(&img);
        let loaded_dir = loaded
            .node(loaded.lookup("/data").unwrap().unwrap())
            .unwrap();
        assert!(loaded_dir.snapshottable);
        assert_eq!(loaded_dir.snapshots.len(), 2);
        assert_eq!(loaded_dir.snapshots[0].name, "s1");
        assert_eq!(loaded_dir.snapshots[1].name, "s2_renamed");

        // Delete snapshots then disallow
        assert!(proc.disallow_snapshot("/data").is_err());
        all_edits.extend(proc.delete_snapshot("/data", "s1").unwrap());
        all_edits.extend(proc.delete_snapshot("/data", "s2_renamed").unwrap());
        all_edits.extend(proc.disallow_snapshot("/data").unwrap());
        assert!(proc
            .get_snapshottable_dir_listing()
            .unwrap()
            .snapshottable_dir_listing
            .is_empty());
    }

    #[test]
    fn snapshot_blocks_stay_protected_readonly_enforced_and_fsimage_preserves_deleted_files() {
        use crate::process::NameNodeProcess;
        use hdfs_proto::vendor::hadoop::hdfs::{
            acl_entry_proto, x_attr_proto, AclEntryProto, XAttrProto,
        };

        let mut proc = NameNodeProcess::new();
        proc.become_active(1).unwrap();
        proc.register("dn1");
        proc.heartbeat("dn1", 1_000_000_000, 0, 1_000_000_000);
        let _ = proc.mkdirs("/data", 0o755).unwrap();
        let _ = proc.allow_snapshot("/data").unwrap();

        // Create /data/pre.txt with a block, ACL, and xattr before snapshot s1
        let _ = proc
            .create("/data/pre.txt", "c1", 1, 0o644, false, 134_217_728)
            .unwrap();
        let (blk, _, _) = proc.add_block("/data/pre.txt", "c1", None, &[]).unwrap();
        let _ = proc.received("dn1", "s1", blk.id, 42, blk.gen_stamp);
        let (closed, _) = proc.complete("/data/pre.txt", "c1", Some(42)).unwrap();
        assert!(closed);

        let acl_entry = AclEntryProto {
            r#type: acl_entry_proto::AclEntryTypeProto::User as i32,
            scope: acl_entry_proto::AclEntryScopeProto::Access as i32,
            permissions: acl_entry_proto::FsActionProto::Read as i32,
            name: Some("alice".into()),
        };
        let _ = proc
            .modify_acl_entries("/data/pre.txt", &[acl_entry])
            .unwrap();
        let xattr = XAttrProto {
            namespace: x_attr_proto::XAttrNamespaceProto::User as i32,
            name: "tag".into(),
            value: Some(b"v1".to_vec()),
        };
        let _ = proc.set_xattr("/data/pre.txt", &xattr, 1).unwrap();

        // Take snapshot s1
        let _ = proc.create_snapshot("/data", Some("s1")).unwrap();

        // Delete live /data/pre.txt and create /data/post.txt after s1
        let (deleted, _) = proc.delete("/data/pre.txt", false).unwrap();
        assert!(deleted);
        let _ = proc
            .create("/data/post.txt", "c1", 1, 0o644, false, 134_217_728)
            .unwrap();
        let (closed, _) = proc.complete("/data/post.txt", "c1", Some(0)).unwrap();
        assert!(closed);

        // Block must STILL be known and locatable via .snapshot/s1/pre.txt!
        let locs = proc
            .reader_block_locations("/data/.snapshot/s1/pre.txt")
            .unwrap()
            .blocks;
        assert_eq!(locs.len(), 1);
        assert_eq!(locs[0].0.id, blk.id);
        assert_eq!(locs[0].1, vec!["dn1".to_string()]);

        // ACLs and xattrs are readable on .snapshot/s1/pre.txt even after live delete
        let snap_acl = proc.get_acl_status("/data/.snapshot/s1/pre.txt").unwrap();
        assert!(snap_acl
            .entries
            .iter()
            .any(|e| e.name.as_deref() == Some("alice")));
        let snap_xattrs = proc.get_xattrs("/data/.snapshot/s1/pre.txt", &[]).unwrap();
        assert!(snap_xattrs
            .iter()
            .any(|x| x.name == "tag" && x.value.as_deref() == Some(b"v1".as_slice())));

        // .snapshot paths are strictly read-only (SnapshotAccessControlException)
        let err = proc
            .delete("/data/.snapshot/s1/pre.txt", false)
            .unwrap_err();
        assert!(
            matches!(err, HdfsError::Remote { ref class, .. } if class.contains("SnapshotException")),
            "{err:?}"
        );
        let err = proc
            .rename(
                "/data/post.txt",
                "/data/.snapshot/s1/post.txt",
                false,
                false,
            )
            .unwrap_err();
        assert!(
            matches!(err, HdfsError::Remote { ref class, .. } if class.contains("SnapshotAccessControlException")),
            "{err:?}"
        );
        let err = proc.mkdirs("/data/.snapshot/s1/sub", 0o755).unwrap_err();
        assert!(
            matches!(err, HdfsError::Remote { ref class, .. } if class.contains("SnapshotAccessControlException")),
            "{err:?}"
        );

        // Deleting a snapshottable directory is forbidden
        let err = proc.delete("/data", true).unwrap_err();
        assert!(
            matches!(err, HdfsError::Remote { ref class, .. } if class.contains("SnapshotException")),
            "{err:?}"
        );

        // JMX entries populated
        let (jmx_dirs, jmx_snaps) = proc.snapshot_jmx_entries();
        assert_eq!(jmx_dirs.len(), 1);
        assert_eq!(jmx_dirs[0].path, "/data");
        assert_eq!(jmx_dirs[0].snapshot_number, 1);
        assert_eq!(jmx_snaps.len(), 1);
        assert_eq!(jmx_snaps[0].snapshot_directory, "/data/.snapshot/s1");

        // Full fsimage save + load preserves deleted file in s1 and excludes post.txt from s1!
        let img = std::env::temp_dir().join(format!(
            "hdfs-rs-snap-diff-rt-{}-fsimage_0000000000000000020",
            std::process::id()
        ));
        {
            let mut f = std::fs::File::create(&img).unwrap();
            crate::fsimage::write_image(proc.namespace(), &mut f).unwrap();
        }
        let loaded = crate::fsimage::read_image(&img).unwrap();
        let _ = std::fs::remove_file(&img);

        // Live tree has post.txt and NOT pre.txt
        assert!(loaded.lookup("/data/pre.txt").unwrap().is_none());
        assert!(loaded.lookup("/data/post.txt").unwrap().is_some());
        // Snapshot s1 tree has pre.txt (with block, ACL, xattr) and NOT post.txt!
        let Some(ResolvedSnapshot::Node(pre_snap)) =
            resolve_snapshot_path(&loaded, "/data/.snapshot/s1/pre.txt").unwrap()
        else {
            panic!("expected /data/.snapshot/s1/pre.txt in loaded fsimage");
        };
        assert_eq!(pre_snap.blocks.len(), 1);
        assert_eq!(pre_snap.blocks[0].id, blk.id);
        assert!(pre_snap.acls.iter().any(|a| a.name == "alice"));
        assert!(pre_snap
            .xattrs
            .iter()
            .any(|x| x.name == "tag" && x.value == b"v1"));
        assert!(
            resolve_snapshot_path(&loaded, "/data/.snapshot/s1/post.txt")
                .unwrap()
                .is_none()
        );

        // Deleting snapshot s1 releases the now-unreferenced block from BlockMap
        let _ = proc.delete_snapshot("/data", "s1").unwrap();
        assert!(proc
            .reader_block_locations("/data/.snapshot/s1/pre.txt")
            .is_err());
    }

    #[test]
    fn rename_of_snapshotted_file_and_dir_preserves_snapshots_and_roundtrips_fsimage() {
        use crate::process::NameNodeProcess;

        let mut proc = NameNodeProcess::new();
        proc.become_active(1).unwrap();
        let mut all_edits = Vec::new();
        all_edits.extend(proc.mkdirs("/data/sub", 0o755).unwrap());
        all_edits.extend(proc.mkdirs("/outside", 0o755).unwrap());
        all_edits.extend(proc.allow_snapshot("/data").unwrap());
        all_edits.extend(
            proc.create("/data/sub/a.txt", "c1", 1, 0o644, false, 134_217_728)
                .unwrap(),
        );
        all_edits.extend(proc.complete("/data/sub/a.txt", "c1", Some(0)).unwrap().1);
        let (_, e) = proc.create_snapshot("/data", Some("s1")).unwrap();
        all_edits.extend(e);

        // Rename snapshotted file inside same snapshottable tree -> succeeds
        all_edits.extend(
            proc.rename("/data/sub/a.txt", "/data/a2.txt", false, false)
                .unwrap(),
        );
        assert!(proc.get_file_info("/data/a2.txt").unwrap().is_some());
        assert!(proc
            .get_file_info("/data/.snapshot/s1/sub/a.txt")
            .unwrap()
            .is_some());

        // Snapshot diff reports M, R
        let diff = proc.get_snapshot_diff_report("/data", "s1", "").unwrap();
        assert!(diff.diff_report_entries.iter().any(|e| {
            e.modification_label == "R"
                && e.fullpath == b"sub/a.txt"
                && e.target_path.as_deref() == Some(b"a2.txt".as_slice())
        }));

        // Rename snapshotted directory -> succeeds
        all_edits.extend(
            proc.rename("/data/sub", "/data/sub2", false, false)
                .unwrap(),
        );
        // Rename snapshotted file out of snapshottable tree -> succeeds, then delete
        all_edits.extend(
            proc.rename("/data/a2.txt", "/outside/a_out.txt", false, false)
                .unwrap(),
        );
        let (_, del_e) = proc.delete("/outside/a_out.txt", false).unwrap();
        all_edits.extend(del_e);
        assert!(proc
            .get_file_info("/data/.snapshot/s1/sub/a.txt")
            .unwrap()
            .is_some());

        // Renaming a snapshottable dir WITH snapshots is still refused
        let err = proc
            .rename("/data", "/data_moved", false, false)
            .unwrap_err();
        assert!(
            matches!(err, HdfsError::Remote { ref class, .. } if class.contains("SnapshotException")),
            "{err:?}"
        );
        // Renaming from/to .snapshot is refused with SnapshotAccessControlException
        let err = proc
            .rename(
                "/data/.snapshot/s1/sub/a.txt",
                "/outside/bad.txt",
                false,
                false,
            )
            .unwrap_err();
        assert!(
            matches!(err, HdfsError::Remote { ref class, .. } if class.contains("SnapshotAccessControlException")),
            "{err:?}"
        );

        // Replay edits + fsimage round-trip
        let mut replayed = Namespace::new();
        for edit in &all_edits {
            crate::edits::apply(&mut replayed, edit.code, &edit.body).unwrap();
        }
        let img = std::env::temp_dir().join(format!(
            "hdfs-rs-snap-rename-{}-fsimage",
            std::process::id()
        ));
        {
            let mut f = std::fs::File::create(&img).unwrap();
            crate::fsimage::write_image(&replayed, &mut f).unwrap();
        }
        let loaded = crate::fsimage::read_image(&img).unwrap();
        let _ = std::fs::remove_file(&img);
        assert!(matches!(
            resolve_snapshot_path(&loaded, "/data/.snapshot/s1/sub/a.txt").unwrap(),
            Some(ResolvedSnapshot::Node(sn)) if sn.name == "a.txt"
        ));
    }

    #[test]
    fn renamed_out_child_of_deleted_snapshotted_dir_roundtrips_fsimage() {
        use crate::process::NameNodeProcess;

        let mut proc = NameNodeProcess::new();
        proc.become_active(1).unwrap();
        let mut edits = Vec::new();
        edits.extend(proc.mkdirs("/snap/dir", 0o755).unwrap());
        edits.extend(proc.mkdirs("/outside", 0o755).unwrap());
        edits.extend(proc.allow_snapshot("/snap").unwrap());
        edits.extend(
            proc.create("/snap/dir/keep.txt", "c1", 1, 0o644, false, 65536)
                .unwrap(),
        );
        edits.extend(
            proc.complete("/snap/dir/keep.txt", "c1", Some(0))
                .unwrap()
                .1,
        );
        let (_, e) = proc.create_snapshot("/snap", Some("s1")).unwrap();
        edits.extend(e);

        edits.extend(
            proc.rename("/snap/dir/keep.txt", "/outside/kept.txt", false, false)
                .unwrap(),
        );
        let (_, de) = proc.delete("/snap/dir", true).unwrap();
        edits.extend(de);

        let mut replayed = Namespace::new();
        for edit in &edits {
            crate::edits::apply(&mut replayed, edit.code, &edit.body).unwrap();
        }
        let img = std::env::temp_dir().join(format!(
            "hdfs-rs-snap-moved-child-{}.img",
            std::process::id()
        ));
        {
            let mut f = std::fs::File::create(&img).unwrap();
            crate::fsimage::write_image(&replayed, &mut f).unwrap();
        }
        let loaded = crate::fsimage::read_image(&img).unwrap();
        let _ = std::fs::remove_file(&img);
        assert!(loaded.lookup("/outside/kept.txt").unwrap().is_some());
        assert!(loaded.lookup("/snap/dir").unwrap().is_none());
        assert!(matches!(
            resolve_snapshot_path(&loaded, "/snap/.snapshot/s1/dir/keep.txt").unwrap(),
            Some(ResolvedSnapshot::Node(sn)) if sn.name == "keep.txt"
        ));
    }

    #[test]
    fn truncate_append_concat_and_overwrite_preserve_snapshot_blocks() {
        use crate::process::NameNodeProcess;

        let mut proc = NameNodeProcess::new();
        proc.become_active(1).unwrap();
        proc.register("dn1");
        proc.heartbeat("dn1", 1_000_000_000, 0, 1_000_000_000);
        let _ = proc.mkdirs("/data", 0o755).unwrap();
        let _ = proc.allow_snapshot("/data").unwrap();

        // 1. Overwrite-create target /data/ow.txt (block b_ow1 = 100 B)
        let _ = proc
            .create("/data/ow.txt", "c1", 1, 0o644, false, 1024)
            .unwrap();
        let (b_ow1, _, _) = proc.add_block("/data/ow.txt", "c1", None, &[]).unwrap();
        let _ = proc.received("dn1", "s1", b_ow1.id, 100, b_ow1.gen_stamp);
        let _ = proc.complete("/data/ow.txt", "c1", Some(100)).unwrap();

        // 2. Truncate target /data/tr.txt (2 blocks: b_tr1 = 1024 B, b_tr2 = 512 B)
        let _ = proc
            .create("/data/tr.txt", "c1", 1, 0o644, false, 1024)
            .unwrap();
        let (b_tr1, _, _) = proc.add_block("/data/tr.txt", "c1", None, &[]).unwrap();
        let _ = proc.received("dn1", "s1", b_tr1.id, 1024, b_tr1.gen_stamp);
        let prev = crate::namespace::BlockMeta {
            id: b_tr1.id,
            num_bytes: 1024,
            gen_stamp: b_tr1.gen_stamp,
        };
        let (b_tr2, _, _) = proc
            .add_block("/data/tr.txt", "c1", Some(&prev), &[])
            .unwrap();
        let _ = proc.received("dn1", "s1", b_tr2.id, 512, b_tr2.gen_stamp);
        let _ = proc.complete("/data/tr.txt", "c1", Some(512)).unwrap();

        // 3. Append target /data/ap.txt (partial block b_ap1 = 100 B < 1024 B)
        let _ = proc
            .create("/data/ap.txt", "c1", 1, 0o644, false, 1024)
            .unwrap();
        let (b_ap1, _, _) = proc.add_block("/data/ap.txt", "c1", None, &[]).unwrap();
        let _ = proc.received("dn1", "s1", b_ap1.id, 100, b_ap1.gen_stamp);
        let _ = proc.complete("/data/ap.txt", "c1", Some(100)).unwrap();

        // Take snapshot s1
        let _ = proc.create_snapshot("/data", Some("s1")).unwrap();

        // Overwrite-create /data/ow.txt with a new block b_ow2 (200 B)
        let _ = proc
            .create_with_options(
                "/data/ow.txt",
                "c2",
                1,
                0o644,
                false,
                1024,
                "127.0.0.1",
                true,
            )
            .unwrap();
        let (b_ow2, _, _) = proc.add_block("/data/ow.txt", "c2", None, &[]).unwrap();
        let _ = proc.received("dn1", "s1", b_ow2.id, 200, b_ow2.gen_stamp);
        let _ = proc.complete("/data/ow.txt", "c2", Some(200)).unwrap();
        let snap_ow = proc
            .reader_block_locations("/data/.snapshot/s1/ow.txt")
            .unwrap()
            .blocks;
        assert_eq!(snap_ow.len(), 1);
        assert_eq!(snap_ow[0].0.id, b_ow1.id);
        assert_eq!(snap_ow[0].1, vec!["dn1".to_string()]);
        let live_ow = proc.reader_block_locations("/data/ow.txt").unwrap().blocks;
        assert_eq!(live_ow[0].0.id, b_ow2.id);

        // Truncate /data/tr.txt to 1024 B (drops b_tr2 from live, must keep b_tr2 for s1)
        let (ready, _) = proc
            .truncate("/data/tr.txt", 1024, "c3", "127.0.0.1")
            .unwrap();
        assert!(ready);
        let snap_tr = proc
            .reader_block_locations("/data/.snapshot/s1/tr.txt")
            .unwrap()
            .blocks;
        assert_eq!(snap_tr.len(), 2);
        assert_eq!(snap_tr[1].0.id, b_tr2.id);
        assert_eq!(snap_tr[1].1, vec!["dn1".to_string()]);
        let live_tr = proc.reader_block_locations("/data/tr.txt").unwrap().blocks;
        assert_eq!(live_tr.len(), 1);

        // Append /data/ap.txt without NEW_BLOCK: Hadoop 3.5.0 reopens the partial
        // last block even when a snapshot still names it, and grows that block.
        let (append_blk, _, _) = proc
            .append("/data/ap.txt", "c4", "127.0.0.1", false)
            .unwrap();
        let append_blk =
            append_blk.expect("append on snapshotted partial block must reopen that block");
        assert_eq!(append_blk.block.id, b_ap1.id);
        let _ = proc.received("dn1", "s1", b_ap1.id, 150, append_blk.block.gen_stamp);
        let _ = proc.complete("/data/ap.txt", "c4", Some(150)).unwrap();
        let snap_ap = proc
            .reader_block_locations("/data/.snapshot/s1/ap.txt")
            .unwrap()
            .blocks;
        assert_eq!(snap_ap.len(), 1);
        assert_eq!(snap_ap[0].0.id, b_ap1.id);
        let live_ap = proc.reader_block_locations("/data/ap.txt").unwrap().blocks;
        assert_eq!(live_ap.len(), 1);
        assert_eq!(live_ap[0].0.id, b_ap1.id);
        assert_eq!(live_ap[0].0.num_bytes, 150);

        // Concat on snapshotted target or source -> SnapshotException
        let err = proc
            .concat("/data/tr.txt", &["/data/ap.txt".into()])
            .unwrap_err();
        assert!(
            matches!(err, HdfsError::Remote { ref class, .. } if class.contains("SnapshotException")),
            "{err:?}"
        );

        // Delete snapshot s1: now-unreferenced b_ow1 and b_tr2 are scheduled for invalidation on dn1
        let _ = proc.delete_snapshot("/data", "s1").unwrap();
        let cmds = proc.take_datanode_commands("dn1");
        let invalidated: Vec<u64> = cmds
            .into_iter()
            .filter_map(|c| match c {
                crate::blockmap::DatanodeCommand::Invalidate { block, .. } => Some(block),
                _ => None,
            })
            .collect();
        assert!(
            invalidated.contains(&b_ow1.id) && invalidated.contains(&b_tr2.id),
            "expected freed snapshot blocks {:?} and {:?} in invalidate queue, got {:?}",
            b_ow1.id,
            b_tr2.id,
            invalidated
        );
        assert!(!invalidated.contains(&b_ow2.id));
        assert!(!invalidated.contains(&b_ap1.id));
    }
    #[test]
    fn renamed_out_modified_before_later_snapshot_roundtrips_fsimage() {
        let mut proc = crate::process::NameNodeProcess::new();
        proc.become_active(1).unwrap();
        proc.register("dn1");
        proc.heartbeat("dn1", 1_000_000_000, 0, 1_000_000_000);
        let _ = proc.mkdirs("/snap_f1/d", 0o755).unwrap();
        let _ = proc.mkdirs("/outside_f1", 0o755).unwrap();
        let _ = proc
            .create("/snap_f1/a.txt", "c1", 1, 0o644, false, 134_217_728)
            .unwrap();
        let _ = proc.complete("/snap_f1/a.txt", "c1", Some(0)).unwrap();
        let _ = proc
            .create("/snap_f1/d/inner.txt", "c1", 1, 0o644, false, 134_217_728)
            .unwrap();
        let _ = proc
            .complete("/snap_f1/d/inner.txt", "c1", Some(0))
            .unwrap();
        let _ = proc.allow_snapshot("/snap_f1").unwrap();
        let _ = proc.create_snapshot("/snap_f1", Some("s1")).unwrap();

        // Rename file and dir OUTSIDE /snap_f1 and modify them while live.
        let _ = proc
            .rename("/snap_f1/a.txt", "/outside_f1/a_live.txt", false, false)
            .unwrap();
        let _ = proc
            .set_permission("/outside_f1/a_live.txt", 0o600)
            .unwrap();
        let _ = proc
            .rename("/snap_f1/d", "/outside_f1/d_live", false, false)
            .unwrap();
        let _ = proc
            .create(
                "/outside_f1/d_live/added.txt",
                "c1",
                1,
                0o644,
                false,
                134_217_728,
            )
            .unwrap();
        let _ = proc
            .complete("/outside_f1/d_live/added.txt", "c1", Some(0))
            .unwrap();

        // Take a LATER snapshot s2 on /snap_f1 so s1 is no longer the latest snapshot.
        let _ = proc.create_snapshot("/snap_f1", Some("s2")).unwrap();

        let img = std::env::temp_dir().join(format!(
            "hdfs-rs-snap-f1-{}-fsimage_0000000000000000031",
            std::process::id()
        ));
        {
            let mut f = std::fs::File::create(&img).unwrap();
            crate::fsimage::write_image(proc.namespace(), &mut f).unwrap();
        }
        let loaded = crate::fsimage::read_image(&img).unwrap();
        let _ = std::fs::remove_file(&img);

        let live_id = loaded.lookup("/outside_f1/a_live.txt").unwrap().unwrap();
        assert_eq!(loaded.nodes[&live_id].mode, 0o600);
        let snap_a = resolve_snapshot_path(&loaded, "/snap_f1/.snapshot/s1/a.txt")
            .unwrap()
            .unwrap();
        match snap_a {
            ResolvedSnapshot::Node(sn) => assert_eq!(sn.mode, 0o644),
            _ => panic!("expected ResolvedSnapshot::Node"),
        }
        assert!(
            resolve_snapshot_path(&loaded, "/snap_f1/.snapshot/s1/d/inner.txt")
                .unwrap()
                .is_some()
        );
        assert!(
            resolve_snapshot_path(&loaded, "/snap_f1/.snapshot/s1/d/added.txt")
                .unwrap()
                .is_none()
        );
        assert!(loaded
            .lookup("/outside_f1/d_live/added.txt")
            .unwrap()
            .is_some());
    }

    #[test]
    fn copy_on_truncate_then_delete_and_child_deleted_before_parent_roundtrip_fsimage() {
        let mut proc = crate::process::NameNodeProcess::new();
        proc.become_active(1).unwrap();
        proc.register("dn1");
        let _ = proc.mkdirs("/snap", 0o755).unwrap();
        let _ = proc.allow_snapshot("/snap").unwrap();

        // File tr1: snap s1 -> copy-on-truncate -> delete (no s2)
        let _ = proc
            .create("/snap/tr1.txt", "c1", 1, 0o644, false, 65_536)
            .unwrap();
        let (b_tr1, _, _) = proc.add_block("/snap/tr1.txt", "c1", None, &[]).unwrap();
        let _ = proc.received("dn1", "s1", b_tr1.id, 100, b_tr1.gen_stamp);
        let _ = proc.complete("/snap/tr1.txt", "c1", Some(100)).unwrap();

        // File tr2: snap s1 -> copy-on-truncate -> snap s2 -> delete
        let _ = proc
            .create("/snap/tr2.txt", "c2", 1, 0o644, false, 65_536)
            .unwrap();
        let (b_tr2_s1, _, _) = proc.add_block("/snap/tr2.txt", "c2", None, &[]).unwrap();
        let _ = proc.received("dn1", "s1", b_tr2_s1.id, 100, b_tr2_s1.gen_stamp);
        let _ = proc.complete("/snap/tr2.txt", "c2", Some(100)).unwrap();

        // Dir parent with c1.txt and c2.txt: delete c1.txt BEFORE deleting parent
        let _ = proc.mkdirs("/snap/parent", 0o755).unwrap();
        let _ = proc
            .create("/snap/parent/c1.txt", "c3", 1, 0o644, false, 65_536)
            .unwrap();
        let (b_c1, _, _) = proc
            .add_block("/snap/parent/c1.txt", "c3", None, &[])
            .unwrap();
        let _ = proc.received("dn1", "s1", b_c1.id, 10, b_c1.gen_stamp);
        let _ = proc
            .complete("/snap/parent/c1.txt", "c3", Some(10))
            .unwrap();

        let _ = proc
            .create("/snap/parent/c2.txt", "c4", 1, 0o644, false, 65_536)
            .unwrap();
        let (b_c2, _, _) = proc
            .add_block("/snap/parent/c2.txt", "c4", None, &[])
            .unwrap();
        let _ = proc.received("dn1", "s1", b_c2.id, 20, b_c2.gen_stamp);
        let _ = proc
            .complete("/snap/parent/c2.txt", "c4", Some(20))
            .unwrap();

        let _ = proc.create_snapshot("/snap", Some("s1")).unwrap();

        // Copy-on-truncate tr1 to 40 B, then delete
        let tr1_res = proc
            .truncate("/snap/tr1.txt", 40, "c5", "127.0.0.1")
            .unwrap();
        assert!(!tr1_res.0);
        let tr1_id = proc.namespace().lookup("/snap/tr1.txt").unwrap().unwrap();
        let b_tr1_cot = proc.namespace().node(tr1_id).unwrap().blocks[0].clone();
        assert_ne!(b_tr1_cot.id, b_tr1.id);
        let _ = proc.received("dn1", "s1", b_tr1_cot.id, 40, b_tr1_cot.gen_stamp);
        let _ = proc
            .commit_block_synchronization(
                b_tr1.id,
                b_tr1_cot.gen_stamp,
                40,
                true,
                false,
                &["dn1".to_string()],
                &["s1".to_string()],
            )
            .unwrap();
        let _ = proc.delete("/snap/tr1.txt", false).unwrap();

        // tr1's copy-on-truncate block (b_tr1_cot) is unreferenced because s1 holds b_tr1
        let unref_tr1 = proc
            .namespace()
            .filter_unreferenced_blocks(&[b_tr1.id, b_tr1_cot.id]);
        assert_eq!(unref_tr1, vec![b_tr1_cot.id]);

        // Copy-on-truncate tr2 to 40 B, take s2, then delete
        let tr2_res = proc
            .truncate("/snap/tr2.txt", 40, "c6", "127.0.0.1")
            .unwrap();
        assert!(!tr2_res.0);
        let tr2_id = proc.namespace().lookup("/snap/tr2.txt").unwrap().unwrap();
        let b_tr2_s2 = proc.namespace().node(tr2_id).unwrap().blocks[0].clone();
        assert_ne!(b_tr2_s2.id, b_tr2_s1.id);
        let _ = proc.received("dn1", "s1", b_tr2_s2.id, 40, b_tr2_s2.gen_stamp);
        let _ = proc
            .commit_block_synchronization(
                b_tr2_s1.id,
                b_tr2_s2.gen_stamp,
                40,
                true,
                false,
                &["dn1".to_string()],
                &["s1".to_string()],
            )
            .unwrap();
        let _ = proc.create_snapshot("/snap", Some("s2")).unwrap();
        let _ = proc.delete("/snap/tr2.txt", false).unwrap();

        // Both b_tr2_s1 (in s1) and b_tr2_s2 (in s2) remain referenced
        let unref_tr2 = proc
            .namespace()
            .filter_unreferenced_blocks(&[b_tr2_s1.id, b_tr2_s2.id]);
        assert!(
            unref_tr2.is_empty(),
            "expected both snapshot blocks retained, got {unref_tr2:?}"
        );

        // Create post-snapshot c3.txt, delete c1.txt first, then delete /snap/parent
        let _ = proc
            .create("/snap/parent/c3.txt", "c7", 1, 0o644, false, 65_536)
            .unwrap();
        let _ = proc.complete("/snap/parent/c3.txt", "c7", Some(0)).unwrap();
        let _ = proc.delete("/snap/parent/c1.txt", false).unwrap();
        let _ = proc.delete("/snap/parent", true).unwrap();

        // Checkpoint round-trip
        let img = std::env::temp_dir().join(format!(
            "hdfs-rs-se136-{}-fsimage_0000000000000000100",
            std::process::id()
        ));
        {
            let mut f = std::fs::File::create(&img).unwrap();
            crate::fsimage::write_image(proc.namespace(), &mut f).unwrap();
        }
        let loaded = crate::fsimage::read_image(&img).unwrap();
        let _ = std::fs::remove_file(&img);

        // Verify tr1 in s1 still has b_tr1 (100 B)
        match resolve_snapshot_path(&loaded, "/snap/.snapshot/s1/tr1.txt")
            .unwrap()
            .unwrap()
        {
            ResolvedSnapshot::Node(sn) => {
                assert_eq!(sn.blocks.len(), 1);
                assert_eq!(sn.blocks[0].id, b_tr1.id);
                assert_eq!(sn.blocks[0].num_bytes, 100);
            }
            _ => panic!("expected tr1 in s1"),
        }
        // Verify tr2 in s1 has b_tr2_s1 (100 B) and in s2 has b_tr2_s2 (40 B)
        match resolve_snapshot_path(&loaded, "/snap/.snapshot/s1/tr2.txt")
            .unwrap()
            .unwrap()
        {
            ResolvedSnapshot::Node(sn) => assert_eq!(sn.blocks[0].id, b_tr2_s1.id),
            _ => panic!("expected tr2 in s1"),
        }
        match resolve_snapshot_path(&loaded, "/snap/.snapshot/s2/tr2.txt")
            .unwrap()
            .unwrap()
        {
            ResolvedSnapshot::Node(sn) => assert_eq!(sn.blocks[0].id, b_tr2_s2.id),
            _ => panic!("expected tr2 in s2"),
        }
        // Verify /snap/.snapshot/s1/parent STILL has both c1.txt and c2.txt (and not c3.txt)
        match resolve_snapshot_path(&loaded, "/snap/.snapshot/s1/parent")
            .unwrap()
            .unwrap()
        {
            ResolvedSnapshot::Node(sn) => {
                assert_eq!(
                    sn.children,
                    vec!["c1.txt".to_string(), "c2.txt".to_string()]
                );
            }
            _ => panic!("expected parent dir in s1"),
        }
        assert!(
            resolve_snapshot_path(&loaded, "/snap/.snapshot/s1/parent/c1.txt")
                .unwrap()
                .is_some()
        );
        assert!(
            resolve_snapshot_path(&loaded, "/snap/.snapshot/s1/parent/c2.txt")
                .unwrap()
                .is_some()
        );
        assert!(
            resolve_snapshot_path(&loaded, "/snap/.snapshot/s1/parent/c3.txt")
                .unwrap()
                .is_none()
        );

        // Deleting s2 releases b_tr2_s2 while keeping b_tr2_s1 for s1
        let _ = proc.delete_snapshot("/snap", "s2").unwrap();
        let unref_after_s2 = proc
            .namespace()
            .filter_unreferenced_blocks(&[b_tr2_s1.id, b_tr2_s2.id]);
        assert_eq!(unref_after_s2, vec![b_tr2_s2.id]);
    }

    fn se136_roundtrip(
        proc: &crate::process::NameNodeProcess,
        tag: &str,
    ) -> Result<crate::namespace::Namespace, String> {
        let img = std::env::temp_dir().join(format!(
            "hdfs-rs-se136-repro-{}-{}-fsimage_0000000000000000200",
            tag,
            std::process::id()
        ));
        let res = (|| {
            let mut f = std::fs::File::create(&img).map_err(|e| e.to_string())?;
            crate::fsimage::write_image(proc.namespace(), &mut f)
                .map_err(|e| format!("write: {e:?}"))?;
            drop(f);
            crate::fsimage::read_image(&img).map_err(|e| format!("read: {e:?}"))
        })();
        let _ = std::fs::remove_file(&img);
        res
    }

    fn se136_base() -> crate::process::NameNodeProcess {
        let mut proc = crate::process::NameNodeProcess::new();
        proc.become_active(1).unwrap();
        proc.register("dn1");
        let _ = proc.mkdirs("/snap", 0o755).unwrap();
        let _ = proc.allow_snapshot("/snap").unwrap();
        proc
    }

    fn se136_file(
        proc: &mut crate::process::NameNodeProcess,
        path: &str,
        client: &str,
        len: u64,
    ) -> crate::namespace::BlockMeta {
        let _ = proc.create(path, client, 1, 0o644, false, 65_536).unwrap();
        let (b, _, _) = proc.add_block(path, client, None, &[]).unwrap();
        let _ = proc.received("dn1", "s1", b.id, len, b.gen_stamp);
        let _ = proc.complete(path, client, Some(len)).unwrap();
        b
    }

    fn se136_children(ns: &crate::namespace::Namespace, path: &str) -> Vec<String> {
        match resolve_snapshot_path(ns, path).unwrap() {
            Some(ResolvedSnapshot::Node(sn)) => sn.children.clone(),
            _ => panic!("{path} is not a snapshot directory"),
        }
    }

    #[test]
    fn se136_review_findings_survive_checkpoint_reload() {
        // Chown then delete: the deleted inode's new owner must be in the string table.
        {
            let mut p = se136_base();
            se136_file(&mut p, "/snap/f", "c1", 100);
            p.create_snapshot("/snap", Some("s1")).unwrap();
            p.set_owner("/snap/f", Some("bob"), None).unwrap();
            p.delete("/snap/f", false).unwrap();
            let ns = se136_roundtrip(&p, "f4").expect("chown-delete image");
            assert!(resolve_snapshot_path(&ns, "/snap/.snapshot/s1/f")
                .unwrap()
                .is_some());
        }
        // Nested children created after the snapshot, parent deleted, later snapshot.
        {
            let mut p = se136_base();
            p.mkdirs("/snap/d", 0o755).unwrap();
            p.create_snapshot("/snap", Some("s1")).unwrap();
            p.mkdirs("/snap/d/e", 0o755).unwrap();
            se136_file(&mut p, "/snap/d/e/f", "c2", 10);
            p.delete("/snap/d", true).unwrap();
            p.create_snapshot("/snap", Some("s2")).unwrap();
            let ns = se136_roundtrip(&p, "f2").expect("nested image");
            assert!(se136_children(&ns, "/snap/.snapshot/s1/d").is_empty());
        }
        // Move a snapshotted file into a directory, then delete the directory.
        {
            let mut p = se136_base();
            se136_file(&mut p, "/snap/x", "c3", 10);
            p.mkdirs("/snap/d", 0o755).unwrap();
            p.create_snapshot("/snap", Some("s1")).unwrap();
            p.rename("/snap/x", "/snap/d/y", false, false).unwrap();
            p.delete("/snap/d", true).unwrap();
            let ns = se136_roundtrip(&p, "f3a").expect("move-in image");
            assert!(se136_children(&ns, "/snap/.snapshot/s1/d").is_empty());
            assert!(resolve_snapshot_path(&ns, "/snap/.snapshot/s1/x")
                .unwrap()
                .is_some());
        }
        // Rename inside a directory, then delete the directory.
        {
            let mut p = se136_base();
            p.mkdirs("/snap/d", 0o755).unwrap();
            se136_file(&mut p, "/snap/d/a", "c4", 10);
            p.create_snapshot("/snap", Some("s1")).unwrap();
            p.rename("/snap/d/a", "/snap/d/b", false, false).unwrap();
            p.delete("/snap/d", true).unwrap();
            let ns = se136_roundtrip(&p, "f3b").expect("rename image");
            assert_eq!(se136_children(&ns, "/snap/.snapshot/s1/d"), vec!["a"]);
        }
        // Append in place, then delete or truncate away, then reload: the
        // grown replica must not be marked corrupt, and the snapshot view
        // stays at the snapshot length.
        for truncate in [false, true] {
            let mut p = se136_base();
            let b = se136_file(&mut p, "/snap/f", "c5", 100);
            p.create_snapshot("/snap", Some("s1")).unwrap();
            let (ab, _, _) = p.append("/snap/f", "c5", "127.0.0.1", false).unwrap();
            let ab = ab.expect("reopen");
            let _ = p.received("dn1", "s1", b.id, 150, ab.block.gen_stamp);
            let _ = p.complete("/snap/f", "c5", Some(150)).unwrap();
            if truncate {
                let _ = p.truncate("/snap/f", 10, "c6", "127.0.0.1").unwrap();
            } else {
                p.delete("/snap/f", false).unwrap();
            }
            let ns = se136_roundtrip(&p, "f1").expect("append image");
            let mut q = crate::process::NameNodeProcess::new();
            q.become_active(1).unwrap();
            q.ns.install_namespace(ns);
            q.register("dn1");
            q.ns.block_report("dn1", "s1", &[(b.id, 150, ab.block.gen_stamp)])
                .unwrap();
            assert!(!q.block_corrupt(b.id), "truncate={truncate}");
            assert!(!q.replica_corrupt(b.id, "dn1"), "truncate={truncate}");
            let snap = q.reader_block_locations("/snap/.snapshot/s1/f").unwrap();
            assert_eq!(snap.file_length, Some(100), "truncate={truncate}");
        }
    }
}
