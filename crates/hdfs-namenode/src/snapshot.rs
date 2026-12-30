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
    let from_tree = tree_for_snapshot(ns, id, root_node, from_snapshot)?;
    let to_tree = tree_for_snapshot(ns, id, root_node, to_snapshot)?;

    let mut from_by_id: BTreeMap<u64, (&str, &SnapshotNode)> = BTreeMap::new();
    for (p, n) in &from_tree {
        from_by_id.insert(n.id, (p.as_str(), n));
    }
    let mut to_by_id: BTreeMap<u64, (&str, &SnapshotNode)> = BTreeMap::new();
    for (p, n) in &to_tree {
        to_by_id.insert(n.id, (p.as_str(), n));
    }

    let mut entries = Vec::new();
    // Renamed / Modified / Deleted from `from_tree`
    for (path, from_node) in &from_tree {
        if let Some((to_path, to_node)) = to_by_id.get(&from_node.id) {
            if *to_path != path.as_str() {
                entries.push(SnapshotDiffReportEntryProto {
                    fullpath: path.as_bytes().to_vec(),
                    modification_label: "R".to_string(),
                    target_path: Some(to_path.as_bytes().to_vec()),
                });
            } else if node_modified(from_node, to_node) {
                entries.push(SnapshotDiffReportEntryProto {
                    fullpath: path.as_bytes().to_vec(),
                    modification_label: "M".to_string(),
                    target_path: None,
                });
            }
        } else {
            entries.push(SnapshotDiffReportEntryProto {
                fullpath: path.as_bytes().to_vec(),
                modification_label: "-".to_string(),
                target_path: None,
            });
        }
    }
    // Created in `to_tree`
    for (path, to_node) in &to_tree {
        if !from_by_id.contains_key(&to_node.id) {
            entries.push(SnapshotDiffReportEntryProto {
                fullpath: path.as_bytes().to_vec(),
                modification_label: "+".to_string(),
                target_path: None,
            });
        }
    }

    Ok(SnapshotDiffReportProto {
        snapshot_root: snapshot_root.to_string(),
        from_snapshot: from_snapshot.to_string(),
        to_snapshot: to_snapshot.to_string(),
        diff_report_entries: entries,
    })
}

/// Compute `SnapshotDiffReportListingProto` for `getSnapshotDiffReportListing`.
pub(crate) fn diff_report_listing(
    ns: &Namespace,
    snapshot_root: &str,
    from_snapshot: &str,
    to_snapshot: &str,
    _cursor: Option<&SnapshotDiffReportCursorProto>,
) -> Result<SnapshotDiffReportListingProto, HdfsError> {
    let report = diff_report(ns, snapshot_root, from_snapshot, to_snapshot)?;
    let mut modified_entries = Vec::new();
    let mut created_entries = Vec::new();
    let mut deleted_entries = Vec::new();
    for e in report.diff_report_entries {
        let item = SnapshotDiffReportListingEntryProto {
            fullpath: e.fullpath,
            dir_id: 0,
            is_reference: false,
            target_path: e.target_path,
            file_id: None,
        };
        match e.modification_label.as_str() {
            "+" => created_entries.push(item),
            "-" => deleted_entries.push(item),
            _ => modified_entries.push(item),
        }
    }
    Ok(SnapshotDiffReportListingProto {
        modified_entries,
        created_entries,
        deleted_entries,
        is_from_earlier: true,
        cursor: Some(SnapshotDiffReportCursorProto {
            start_path: Vec::new(),
            index: -1,
        }),
    })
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

fn node_modified(a: &SnapshotNode, b: &SnapshotNode) -> bool {
    a.mode != b.mode
        || a.user != b.user
        || a.group != b.group
        || a.mtime != b.mtime
        || a.blocks != b.blocks
        || a.acls != b.acls
        || a.xattrs != b.xattrs
        || a.children != b.children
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

        // .snapshot paths are strictly read-only (SnapshotException)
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
            matches!(err, HdfsError::Remote { ref class, .. } if class.contains("SnapshotException")),
            "{err:?}"
        );
        let err = proc.mkdirs("/data/.snapshot/s1/sub", 0o755).unwrap_err();
        assert!(
            matches!(err, HdfsError::Remote { ref class, .. } if class.contains("SnapshotException")),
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
    fn rename_of_snapshotted_file_or_dir_is_refused_while_unsnapshotted_succeeds() {
        use crate::process::NameNodeProcess;

        let mut proc = NameNodeProcess::new();
        proc.become_active(1).unwrap();
        let _ = proc.mkdirs("/data/sub", 0o755).unwrap();
        let _ = proc.mkdirs("/outside", 0o755).unwrap();
        let _ = proc.allow_snapshot("/data").unwrap();
        let _ = proc
            .create("/data/sub/a.txt", "c1", 1, 0o644, false, 134_217_728)
            .unwrap();
        let _ = proc.complete("/data/sub/a.txt", "c1", Some(0)).unwrap();
        let _ = proc.create_snapshot("/data", Some("s1")).unwrap();

        // Rename snapshotted file inside same snapshottable tree -> SnapshotException
        let err = proc
            .rename("/data/sub/a.txt", "/data/sub/a2.txt", false, false)
            .unwrap_err();
        assert!(
            matches!(err, HdfsError::Remote { ref class, .. } if class.contains("SnapshotException")),
            "{err:?}"
        );
        // Rename snapshotted file out of snapshottable tree -> SnapshotException
        let err = proc
            .rename("/data/sub/a.txt", "/outside/a.txt", false, false)
            .unwrap_err();
        assert!(
            matches!(err, HdfsError::Remote { ref class, .. } if class.contains("SnapshotException")),
            "{err:?}"
        );
        // Rename snapshotted directory -> SnapshotException
        let err = proc
            .rename("/data/sub", "/data/sub2", false, false)
            .unwrap_err();
        assert!(
            matches!(err, HdfsError::Remote { ref class, .. } if class.contains("SnapshotException")),
            "{err:?}"
        );

        // Unsnapshotted file created after s1 can be renamed inside or moved into /data
        let _ = proc
            .create("/data/fresh.txt", "c1", 1, 0o644, false, 134_217_728)
            .unwrap();
        let _ = proc.complete("/data/fresh.txt", "c1", Some(0)).unwrap();
        let _ = proc
            .rename("/data/fresh.txt", "/data/fresh2.txt", false, false)
            .unwrap();

        let _ = proc
            .create("/outside/in.txt", "c1", 1, 0o644, false, 134_217_728)
            .unwrap();
        let _ = proc.complete("/outside/in.txt", "c1", Some(0)).unwrap();
        let _ = proc
            .rename("/outside/in.txt", "/data/in.txt", false, false)
            .unwrap();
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

        // Append /data/ap.txt without NEW_BLOCK: must NOT mutate partial snapshotted block b_ap1
        let (append_blk, _, _) = proc
            .append("/data/ap.txt", "c4", "127.0.0.1", false)
            .unwrap();
        assert!(
            append_blk.is_none(),
            "append on snapshotted partial block must force new block allocation"
        );
        let (b_ap2, _, _) = proc.add_block("/data/ap.txt", "c4", None, &[]).unwrap();
        let _ = proc.received("dn1", "s1", b_ap2.id, 50, b_ap2.gen_stamp);
        let _ = proc.complete("/data/ap.txt", "c4", Some(50)).unwrap();
        let snap_ap = proc
            .reader_block_locations("/data/.snapshot/s1/ap.txt")
            .unwrap()
            .blocks;
        assert_eq!(snap_ap.len(), 1);
        assert_eq!(snap_ap[0].0.id, b_ap1.id);
        assert_eq!(snap_ap[0].0.num_bytes, 100);
        let live_ap = proc.reader_block_locations("/data/ap.txt").unwrap().blocks;
        assert_eq!(live_ap.len(), 2);
        assert_eq!(live_ap[1].0.id, b_ap2.id);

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
}
