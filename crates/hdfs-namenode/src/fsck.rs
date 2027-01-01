//! Hadoop 3.5.0 `NamenodeFsck` for the NameNode `/fsck` page.
//!
//! Counts come from the namespace and the block map, scoped to the requested
//! path. Open files are skipped unless `openforwrite` is set. A readable
//! under-replicated file stays `HEALTHY`. Missing or corrupt blocks make the
//! result `CORRUPT`. `-delete` and `-move` touch only closed corrupt files.

use std::collections::BTreeSet;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::client::FileInfo;
use crate::process::{NameNodeProcess, PendingEdit};

const MIN_REPLICATION: u32 = 1;
const LOST_FOUND: &str = "/lost+found";

/// Query flags Hadoop `DFSck` sends to `/fsck`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FsckQuery {
    pub path: String,
    pub files: bool,
    pub blocks: bool,
    pub locations: bool,
    pub racks: bool,
    pub replica_details: bool,
    pub maintenance: bool,
    pub include_snapshots: bool,
    pub open_for_write: bool,
    pub list_corrupt: bool,
    pub show_progress: bool,
    pub delete: bool,
    pub move_lost: bool,
    pub block_ids: Vec<String>,
    pub start_block_after: Option<String>,
    pub user: String,
    pub remote: String,
}

impl FsckQuery {
    /// Parse a raw `/fsck` query string. Flag presence is enough, matching Java.
    #[must_use]
    pub fn parse(query: &str) -> Self {
        let mut out = Self {
            path: "/".into(),
            user: "hdfs".into(),
            remote: "unknown".into(),
            ..Self::default()
        };
        for part in query.split('&') {
            if part.is_empty() {
                continue;
            }
            let (name, value) = part.split_once('=').unwrap_or((part, ""));
            let value = url_decode(value);
            match name {
                "path" if !value.is_empty() => out.path = value,
                "ugi" if !value.is_empty() => out.user = value,
                "files" => out.files = true,
                "blocks" => out.blocks = true,
                "locations" => out.locations = true,
                "racks" => out.racks = true,
                "replicadetails" | "replicaDetails" => out.replica_details = true,
                "maintenance" => out.maintenance = true,
                "includeSnapshots" | "includesnapshots" => out.include_snapshots = true,
                "openforwrite" => out.open_for_write = true,
                "listcorruptfileblocks" => out.list_corrupt = true,
                "showprogress" => out.show_progress = true,
                "delete" => out.delete = true,
                "move" => out.move_lost = true,
                "blockId" => {
                    out.block_ids = value
                        .split_whitespace()
                        .filter(|id| !id.is_empty())
                        .map(ToOwned::to_owned)
                        .collect();
                }
                "startblockafter" => out.start_block_after = Some(value),
                _ => {}
            }
        }
        out
    }

    #[must_use]
    pub fn mutating(&self) -> bool {
        self.delete || self.move_lost
    }
}

#[derive(Default)]
struct Counts {
    dirs: u64,
    files: u64,
    open_files: u64,
    open_files_size: u64,
    open_files_blocks: u64,
    symlinks: u64,
    size: u64,
    blocks: u64,
    min_replicated: u64,
    over_replicated: u64,
    under_replicated: u64,
    mis_replicated: u64,
    missing_blocks: u64,
    missing_size: u64,
    corrupt_blocks: u64,
    corrupt_size: u64,
    corrupt_files: u64,
    missing_replicas: u64,
    total_replicas: u64,
    expected_replicas: u64,
    under_min_replicated: u64,
    decommissioned_replicas: u64,
    decommissioning_replicas: u64,
    entering_maintenance_replicas: u64,
    in_maintenance_replicas: u64,
    ec_size: u64,
    ec_files: u64,
    ec_blocks: u64,
    ec_total_internal_blocks: u64,
    ec_expected_internal_blocks: u64,
    ec_min_replicated: u64,
    ec_under_replicated: u64,
    ec_missing_blocks: u64,
    ec_corrupt_blocks: u64,
    ec_corrupt_files: u64,
    ec_missing_size: u64,
    ec_corrupt_size: u64,
}

impl Counts {
    fn healthy(&self) -> bool {
        self.missing_blocks == 0
            && self.corrupt_blocks == 0
            && self.ec_missing_blocks == 0
            && self.ec_corrupt_blocks == 0
    }

    fn average_replication(&self) -> f32 {
        if self.blocks == 0 {
            0.0
        } else {
            self.total_replicas as f32 / self.blocks as f32
        }
    }
}

struct Walk<'a> {
    query: &'a FsckQuery,
    counts: Counts,
    listing: String,
    notes: Vec<String>,
    edits: Vec<PendingEdit>,
    corrupt_paths: Vec<String>,
    internal_error: bool,
}

pub(crate) fn report(nn: &mut NameNodeProcess, path: &str) -> String {
    let query = FsckQuery {
        path: path.to_string(),
        user: "hdfs".into(),
        remote: "unknown".into(),
        ..FsckQuery::default()
    };
    run(nn, &query).0
}

pub(crate) fn run(nn: &mut NameNodeProcess, query: &FsckQuery) -> (String, Vec<PendingEdit>) {
    nn.absorb_published();
    if !query.block_ids.is_empty() {
        return (block_id_report(nn, query), Vec::new());
    }
    let path = normalize(&query.path);
    if !nn.path_exists(&path).unwrap_or(false) {
        return (format!("\n\nPath '{path}' does not exist"), Vec::new());
    }
    if query.list_corrupt {
        return (list_corrupt(nn, &path, query), Vec::new());
    }
    let live = nn.stats().5;
    let racks = nn.rack_count().max(1);
    let defaults = nn.configured_defaults();
    let mut walk = Walk {
        query,
        counts: Counts {
            dirs: 0,
            files: 0,
            open_files: 0,
            open_files_size: 0,
            open_files_blocks: 0,
            symlinks: 0,
            size: 0,
            blocks: 0,
            min_replicated: 0,
            over_replicated: 0,
            under_replicated: 0,
            mis_replicated: 0,
            missing_blocks: 0,
            missing_size: 0,
            corrupt_blocks: 0,
            corrupt_size: 0,
            corrupt_files: 0,
            missing_replicas: 0,
            total_replicas: 0,
            expected_replicas: 0,
            under_min_replicated: 0,
            decommissioned_replicas: 0,
            decommissioning_replicas: 0,
            entering_maintenance_replicas: 0,
            in_maintenance_replicas: 0,
            ..Default::default()
        },
        listing: String::new(),
        notes: Vec::new(),
        edits: Vec::new(),
        corrupt_paths: Vec::new(),
        internal_error: false,
    };
    if query.mutating() {
        if let Err(err) = prepare_lost_found(nn, query, &mut walk.edits) {
            walk.internal_error = true;
            walk.notes.push(err);
        }
    }
    if let Err(err) = walk_path(nn, &path, &mut walk) {
        return (
            format!("FSCK started for path {path}\n\n{err}\n\nFsck on path '{path}' FAILED\n"),
            walk.edits,
        );
    }
    if query.mutating() {
        apply_repairs(nn, query, &mut walk);
    }
    let status = if walk.counts.healthy() {
        "HEALTHY"
    } else {
        "CORRUPT"
    };
    let mut out = String::new();
    if query.show_progress {
        out.push_str(
            "The fsck switch -showprogress is deprecated and no longer has any effect. Progress is now shown by default.\n",
        );
    }
    out.push_str(&format!(
        "FSCK started by {} from {} for path {path} at {}\n",
        query.user,
        query.remote,
        now_stamp()
    ));
    if !walk.listing.is_empty() {
        out.push_str(&walk.listing);
    }
    out.push_str(&format!(
        "\nStatus: {status}\n Number of data-nodes:\t{live}\n Number of racks:\t\t{racks}\n Total dirs:\t\t\t{}\n Total symlinks:\t\t{}\n\nReplicated Blocks:\n",
        walk.counts.dirs, walk.counts.symlinks
    ));
    out.push_str(&replicated_summary(&walk.counts, defaults.replication));
    out.push_str("\nErasure Coded Block Groups:\n");
    out.push_str(&ec_summary(&walk.counts));
    if racks <= 1 {
        if live > 0 {
            out.push_str(
                " Mis-replicated placement: every registered DataNode is on one rack, so a single-rack policy is satisfied.\n",
            );
        } else {
            out.push_str(" Mis-replicated placement: rack topology has a single rack.\n");
        }
    }
    for note in &walk.notes {
        out.push_str(note);
        out.push('\n');
    }
    out.push_str(&format!("FSCK ended at {}\n", now_stamp()));
    if walk.internal_error {
        out.push_str(&format!("\n\nFsck on path '{path}' FAILED\n"));
        return (out, walk.edits);
    }
    out.push_str(&format!(
        "\n\nThe filesystem under path '{path}' is {status}\n"
    ));
    (out, walk.edits)
}

fn list_corrupt(nn: &NameNodeProcess, path: &str, query: &FsckQuery) -> String {
    let cookie = query.start_block_after.as_deref();
    let (files, next) = nn
        .list_corrupt_file_blocks(path, cookie)
        .unwrap_or_else(|_| (Vec::new(), "0".into()));
    let filler = if !files.is_empty() {
        files.len().to_string()
    } else if cookie.unwrap_or("0") == "0" {
        "no".into()
    } else {
        "no more".into()
    };
    let mut out = format!("Cookie:\t{next}\n");
    for file in files {
        out.push_str(&file);
        out.push('\n');
    }
    out.push_str(&format!(
        "\n\nThe filesystem under path '{path}' has {filler} CORRUPT files\n\n"
    ));
    out
}

fn block_id_report(nn: &NameNodeProcess, query: &FsckQuery) -> String {
    let mut out = format!(
        "FSCK started by {} from {} at {}\n for blockIds: \n",
        query.user,
        query.remote,
        now_stamp()
    );
    for raw in &query.block_ids {
        if !raw.contains("blk_") {
            out.push_str(&format!("Incorrect blockId format: {raw}\n"));
            continue;
        }
        out.push('\n');
        match parse_block_id(raw) {
            Some(id) => out.push_str(&one_block_id(nn, raw, id, query.maintenance)),
            None => out.push_str(&format!("Incorrect blockId format: {raw}\n")),
        }
        out.push_str(&format!("{raw}\n"));
    }
    out
}

fn one_block_id(nn: &NameNodeProcess, raw: &str, id: u64, show_maintenance: bool) -> String {
    let Some(path) = nn.path_for_block(id) else {
        return format!("Block {raw} does not exist\n");
    };
    let census = nn.replica_census(id);
    let expected = nn
        .get_file_info(&path)
        .ok()
        .flatten()
        .map(|info| info.replication)
        .unwrap_or(0);
    let mut out = format!(
        "Block Id: {raw}\nBlock belongs to: {path}\nNo. of Expected Replica: {expected}\nNo. of live Replica: {}\nNo. of excess Replica: {}\nNo. of stale Replica: 0\nNo. of decommissioned Replica: {}\nNo. of decommissioning Replica: {}\nNo. of corrupted Replica: {}\n",
        census.live,
        nn.holders(id)
            .iter()
            .filter(|uuid| nn.replica_excess(id, uuid))
            .count(),
        census.decommissioned,
        census.decommissioning,
        census.corrupt,
    );
    if show_maintenance {
        out.push_str(&format!(
            "No. of entering maintenance Replica: {}\nNo. of in maintenance Replica: {}\n",
            census.entering_maintenance, census.in_maintenance
        ));
    }
    for uuid in nn.holders(id) {
        let host = nn
            .node(&uuid)
            .map(|addr| addr.host.clone())
            .unwrap_or_else(|| uuid.clone());
        let rack = nn.node_rack(&uuid);
        out.push_str(&format!("Block replica on datanode/rack: {host}{rack} "));
        if nn.replica_corrupt(id, &uuid) {
            out.push_str("is CORRUPT\t ReasonCode: NONE\n");
        } else if nn.admin_state(&uuid) == 2 {
            out.push_str("is DECOMMISSIONED\n");
        } else if nn.admin_state(&uuid) == 1 {
            out.push_str("is DECOMMISSIONING\n");
        } else if show_maintenance && nn.admin_state(&uuid) == 3 {
            out.push_str("is ENTERING MAINTENANCE\n");
        } else if show_maintenance && nn.admin_state(&uuid) == 4 {
            out.push_str("is IN MAINTENANCE\n");
        } else if nn.replica_excess(id, &uuid) {
            out.push_str("is EXCESS\n");
        } else {
            out.push_str("is HEALTHY\n");
        }
    }
    out
}

fn walk_path(nn: &NameNodeProcess, path: &str, walk: &mut Walk<'_>) -> Result<(), String> {
    let info = nn
        .get_file_info(path)
        .map_err(|err| err.to_string())?
        .ok_or_else(|| format!("{path} disappeared during fsck"))?;
    let seen = walk.counts.dirs + walk.counts.symlinks + walk.counts.files + walk.counts.open_files;
    if seen > 0 && seen.is_multiple_of(1000) {
        walk.listing.push('\n');
    }
    match info.kind {
        "dir" => {
            if walk.query.files {
                walk.listing.push_str(path);
                walk.listing.push(' ');
                walk.listing.push('\n');
            }
            walk.counts.dirs += 1;
            let names = nn.list_names(path).map_err(|err| err.to_string())?;
            for name in names {
                let child = if path == "/" {
                    format!("/{name}")
                } else {
                    format!("{path}/{name}")
                };
                walk_path(nn, &child, walk)?;
            }
            if walk.query.include_snapshots {
                if let Ok(listing) = nn.get_snapshot_listing(path) {
                    for snap in listing.snapshot_listing {
                        let snap_name = String::from_utf8_lossy(&snap.dir_status.path).into_owned();
                        let snap_root = if path == "/" {
                            format!("/.snapshot/{snap_name}")
                        } else {
                            format!("{path}/.snapshot/{snap_name}")
                        };
                        walk_snapshot_path(nn, &snap_root, walk)?;
                    }
                }
            }
        }
        "symlink" => {
            if walk.query.files {
                walk.listing.push_str(path);
                walk.listing.push(' ');
                walk.listing.push('\n');
            }
            walk.counts.symlinks += 1;
        }
        "file" => check_file(nn, path, &info, walk)?,
        other => walk
            .notes
            .push(format!("{path}: inode kind {other} is not checked")),
    }
    Ok(())
}

fn walk_snapshot_path(nn: &NameNodeProcess, path: &str, walk: &mut Walk<'_>) -> Result<(), String> {
    let Some(resolved) = crate::snapshot::resolve_snapshot_path(nn.namespace(), path)
        .map_err(|err| err.to_string())?
    else {
        return Ok(());
    };
    let crate::snapshot::ResolvedSnapshot::Node(snap) = resolved else {
        return Ok(());
    };
    match snap.kind {
        crate::namespace::Kind::Directory => {
            if walk.query.files {
                walk.listing.push_str(path);
                walk.listing.push(' ');
                walk.listing.push('\n');
            }
            walk.counts.dirs += 1;
            for child_name in &snap.children {
                let child = format!("{path}/{child_name}");
                walk_snapshot_path(nn, &child, walk)?;
            }
        }
        crate::namespace::Kind::Symlink => {
            if walk.query.files {
                walk.listing.push_str(path);
                walk.listing.push(' ');
                walk.listing.push('\n');
            }
            walk.counts.symlinks += 1;
        }
        crate::namespace::Kind::File => {
            let len: u64 = snap.blocks.iter().map(|b| b.num_bytes).sum();
            walk.counts.files += 1;
            walk.counts.size = walk.counts.size.saturating_add(len);
            walk.counts.blocks = walk.counts.blocks.saturating_add(snap.blocks.len() as u64);
            if walk.query.files {
                walk.listing.push_str(&format!(
                    "{path} {len} bytes, replicated: replication={}, {} block(s):  OK\n",
                    snap.replication,
                    snap.blocks.len()
                ));
            }
        }
    }
    Ok(())
}

fn check_file(
    nn: &NameNodeProcess,
    path: &str,
    info: &FileInfo,
    walk: &mut Walk<'_>,
) -> Result<(), String> {
    let blocks = nn.file_blocks(path).map_err(|err| err.to_string())?;
    if info.under_construction && !walk.query.open_for_write {
        walk.counts.open_files += 1;
        walk.counts.open_files_size = walk.counts.open_files_size.saturating_add(info.len);
        walk.counts.open_files_blocks += blocks.len() as u64;
        return Ok(());
    }
    if let Ok(Some(ec_proto)) = nn.get_erasure_coding_policy(path) {
        if let Some(ec_pol) = crate::erasure_coding::proto_to_policy(&ec_proto) {
            return check_ec_file(nn, path, info, &blocks, &ec_pol, walk);
        }
    }
    if info.under_construction {
        walk.listing.push_str(&format!(
            "{path} {} bytes, replicated: replication={}, {} block(s), OPENFORWRITE: ",
            info.len,
            info.replication,
            blocks.len()
        ));
    } else if walk.query.files {
        walk.listing.push_str(&format!(
            "{path} {} bytes, replicated: replication={}, {} block(s): ",
            info.len,
            info.replication,
            blocks.len()
        ));
    } else if (walk.counts.files + 1).is_multiple_of(100) {
        walk.listing.push('.');
    }
    walk.counts.files += 1;
    walk.counts.size = walk.counts.size.saturating_add(info.len);
    walk.counts.blocks += blocks.len() as u64;
    let target = info.replication;
    let mut missing = 0u64;
    let mut missing_size = 0u64;
    let mut corrupt = 0u64;
    let mut corrupt_size = 0u64;
    let mut under_file = 0u64;
    let mut mis_file = 0u64;
    let mut report = String::new();
    for (index, block) in blocks.iter().enumerate() {
        if !nn.block_complete_flag(block.id) {
            continue;
        }
        let census = nn.replica_census(block.id);
        let total = census.total() as u32;
        let live = census.live as u32;
        walk.counts.total_replicas += u64::from(total);
        walk.counts.expected_replicas += u64::from(target);
        walk.counts.decommissioned_replicas += census.decommissioned as u64;
        walk.counts.decommissioning_replicas += census.decommissioning as u64;
        walk.counts.entering_maintenance_replicas += census.entering_maintenance as u64;
        walk.counts.in_maintenance_replicas += census.in_maintenance as u64;
        let corrupt_block = nn.block_corrupt(block.id);
        let missing_block = total == 0 && !corrupt_block;
        if total >= MIN_REPLICATION {
            walk.counts.min_replicated += 1;
        }
        if total < MIN_REPLICATION {
            walk.counts.under_min_replicated += 1;
        }
        if live > target {
            walk.counts.over_replicated += 1;
        }
        if corrupt_block {
            walk.counts.corrupt_blocks += 1;
            walk.counts.corrupt_size = walk.counts.corrupt_size.saturating_add(block.num_bytes);
            corrupt += 1;
            corrupt_size = corrupt_size.saturating_add(block.num_bytes);
            walk.notes
                .push(format!("{path}: CORRUPT blockpool  block blk_{}", block.id));
        }
        if missing_block {
            walk.counts.missing_blocks += 1;
            walk.counts.missing_size = walk.counts.missing_size.saturating_add(block.num_bytes);
            missing += 1;
            missing_size = missing_size.saturating_add(block.num_bytes);
            walk.notes
                .push(format!("{path}: MISSING block blk_{}", block.id));
        }
        if total < target && !missing_block && !corrupt_block {
            walk.counts.under_replicated += 1;
            walk.counts.missing_replicas += u64::from(target - total);
            under_file += 1;
            if !walk.query.files {
                walk.listing.push_str(&format!("\n{path}: "));
            }
            if walk.query.maintenance {
                walk.listing.push_str(&format!(
                    " Under replicated blk_{}. Target Replicas is {target} but found {live} live replica(s), {} decommissioned replica(s), {} decommissioning replica(s), {} entering maintenance replica(s) and {} in maintenance replica(s).\n",
                    block.id,
                    census.decommissioned,
                    census.decommissioning,
                    census.entering_maintenance,
                    census.in_maintenance
                ));
            } else {
                walk.listing.push_str(&format!(
                    " Under replicated blk_{}. Target Replicas is {target} but found {live} live replica(s), {} decommissioned replica(s), {} decommissioning replica(s).\n",
                    block.id, census.decommissioned, census.decommissioning
                ));
            }
        }
        if placement_violated(nn, block.id, target) {
            walk.counts.mis_replicated += 1;
            mis_file += 1;
            if !walk.query.files {
                if under_file == 0 {
                    walk.listing.push('\n');
                }
                walk.listing.push_str(path);
                walk.listing.push_str(": ");
            }
            walk.listing.push_str(&format!(
                " Replica placement policy is violated for blk_{}. Block should be additionally replicated on at least one more rack.\n",
                block.id
            ));
        }
        if walk.query.blocks {
            report.push_str(&format!(
                "{index}. blk_{} len={}",
                block.id, block.num_bytes
            ));
            if missing_block && !corrupt_block {
                report.push_str(" MISSING!");
            } else {
                report.push_str(&format!(" Live_repl={live}"));
                let info = replica_info(nn, block.id, walk.query);
                if !info.is_empty() {
                    report.push(' ');
                    report.push_str(&info);
                }
            }
            report.push('\n');
        }
    }
    if missing > 0 || corrupt > 0 {
        if !walk.query.files {
            if missing > 0 {
                walk.listing.push_str(&format!(
                    "\n{path}: MISSING {missing} blocks of total size {missing_size} B."
                ));
            }
            if corrupt > 0 {
                walk.listing.push_str(&format!(
                    "\n{path}: CORRUPT {corrupt} blocks of total size {corrupt_size} B."
                ));
            }
        }
        walk.counts.corrupt_files += 1;
        if !info.under_construction {
            walk.corrupt_paths.push(path.to_string());
        }
        if walk.query.files {
            if missing > 0 {
                walk.listing.push_str(&format!(
                    " MISSING {missing} blocks of total size {missing_size} B\n"
                ));
            }
            if corrupt > 0 {
                walk.listing.push_str(&format!(
                    " CORRUPT {corrupt} blocks of total size {corrupt_size} B\n"
                ));
            }
        }
    } else if walk.query.files {
        if under_file == 0 && mis_file == 0 {
            walk.listing.push_str(" OK\n");
        } else if !walk.listing.ends_with('\n') {
            walk.listing.push('\n');
        }
    }
    if walk.query.files && walk.query.blocks {
        walk.listing.push_str(&report);
        walk.listing.push('\n');
    }
    Ok(())
}

fn replica_info(nn: &NameNodeProcess, block: u64, query: &FsckQuery) -> String {
    if !(query.locations || query.racks || query.replica_details) {
        return String::new();
    }
    let holders = nn.holders(block);
    if holders.is_empty() {
        return String::new();
    }
    let mut parts = Vec::new();
    for uuid in holders {
        let (host, ip, xfer) = nn
            .node(&uuid)
            .map(|addr| (addr.host.clone(), addr.ip.clone(), addr.xfer))
            .unwrap_or_else(|| (uuid.clone(), uuid.clone(), 0));
        let rack = nn.node_rack(&uuid);
        let storage = nn.storage_id(&uuid).unwrap_or_else(|| uuid.clone());
        let mut item = if query.racks {
            format!("{rack}/{host}:{xfer}")
        } else {
            format!("{ip}:{xfer} ({host}) [{storage}:DISK]")
        };
        if query.replica_details {
            let state = if nn.admin_state(&uuid) == 2 {
                "DECOMMISSIONED"
            } else if nn.admin_state(&uuid) == 1 {
                "DECOMMISSIONING"
            } else if query.maintenance && nn.admin_state(&uuid) == 3 {
                "ENTERING MAINTENANCE"
            } else if query.maintenance && nn.admin_state(&uuid) == 4 {
                "IN MAINTENANCE"
            } else if nn.replica_corrupt(block, &uuid) {
                "CORRUPT"
            } else if nn.replica_excess(block, &uuid) {
                "EXCESS"
            } else {
                "LIVE"
            };
            item.push_str(&format!("({state})"));
        }
        parts.push(item);
    }
    format!("[{}]", parts.join(", "))
}

fn placement_violated(nn: &NameNodeProcess, block: u64, target: u32) -> bool {
    if target <= 1 || nn.rack_count() <= 1 {
        return false;
    }
    let racks: BTreeSet<&str> = nn
        .holders(block)
        .iter()
        .map(|uuid| nn.node_rack(uuid))
        .collect();
    !racks.is_empty() && racks.len() < 2
}

fn prepare_lost_found(
    nn: &mut NameNodeProcess,
    query: &FsckQuery,
    edits: &mut Vec<PendingEdit>,
) -> Result<(), String> {
    if !query.move_lost {
        return Ok(());
    }
    if nn.path_exists(LOST_FOUND).unwrap_or(false) {
        let info = nn
            .get_file_info(LOST_FOUND)
            .map_err(|err| err.to_string())?
            .ok_or_else(|| "lost+found disappeared".to_string())?;
        if info.kind != "dir" {
            return Err("Cannot use /lost+found : a regular file with this name exists.".into());
        }
        return Ok(());
    }
    edits.extend(
        nn.mkdirs(LOST_FOUND, 0o755)
            .map_err(|err| err.to_string())?,
    );
    Ok(())
}

fn apply_repairs(nn: &mut NameNodeProcess, query: &FsckQuery, walk: &mut Walk<'_>) {
    let paths = walk.corrupt_paths.clone();
    for path in paths {
        if query.move_lost {
            if let Err(err) = move_corrupt(nn, &path, walk) {
                walk.internal_error = true;
                walk.notes
                    .push(format!("Fsck: error moving corrupted file {path}: {err}"));
            }
        }
        if query.delete {
            match nn.delete(&path, true) {
                Ok((_, edits)) => walk.edits.extend(edits),
                Err(err) => {
                    walk.internal_error = true;
                    walk.notes
                        .push(format!("Fsck: error deleting corrupted file {path}: {err}"));
                }
            }
        }
    }
}

fn move_corrupt(nn: &mut NameNodeProcess, path: &str, walk: &mut Walk<'_>) -> Result<(), String> {
    if !nn.path_exists(LOST_FOUND).unwrap_or(false) {
        return Err("failed to initialize lost+found".into());
    }
    let dest = format!("{LOST_FOUND}{path}");
    if nn.path_exists(&dest).unwrap_or(false) {
        walk.notes.push(format!(
            "Fsck: can't move {path} to lost+found, because {dest} already exists."
        ));
        return Ok(());
    }
    if let Some(parent) = dest.rsplit_once('/').map(|(parent, _)| parent) {
        if !parent.is_empty() && parent != "/" {
            walk.edits
                .extend(nn.mkdirs(parent, 0o755).map_err(|err| err.to_string())?);
        }
    }
    let edits = nn
        .rename(path, &dest, false, false)
        .map_err(|err| err.to_string())?;
    walk.edits.extend(edits);
    walk.notes
        .push(format!("Fsck: moved the corrupted file {path} to {dest}"));
    Ok(())
}

fn replicated_summary(counts: &Counts, default_replication: u32) -> String {
    let mut out = format!(" Total size:\t{} B", counts.size);
    if counts.open_files_size != 0 {
        out.push_str(&format!(
            " (Total open files size: {} B)",
            counts.open_files_size
        ));
    }
    out.push_str(&format!("\n Total files:\t{}", counts.files));
    if counts.open_files != 0 {
        out.push_str(&format!(
            " (Files currently being written: {})",
            counts.open_files
        ));
    }
    out.push_str(&format!("\n Total blocks (validated):\t{}", counts.blocks));
    if let Some(avg) = counts.size.checked_div(counts.blocks) {
        out.push_str(&format!(" (avg. block size {avg} B)"));
    }
    if counts.open_files_blocks != 0 {
        out.push_str(&format!(
            " (Total open file blocks (not validated): {})",
            counts.open_files_blocks
        ));
    }
    if counts.corrupt_files > 0 || counts.under_min_replicated > 0 {
        out.push_str("\n ********************************");
        if counts.under_min_replicated > 0 {
            out.push_str(&format!(
                "\n UNDER MIN REPL'D BLOCKS:\t{}",
                counts.under_min_replicated
            ));
            if counts.blocks > 0 {
                out.push_str(&format!(
                    " ({} %)",
                    (counts.under_min_replicated * 100) as f32 / counts.blocks as f32
                ));
            }
            out.push_str(&format!("\n MINIMAL BLOCK REPLICATION:\t{MIN_REPLICATION}"));
        }
        if counts.corrupt_files > 0 {
            out.push_str(&format!("\n CORRUPT FILES:\t{}", counts.corrupt_files));
            if counts.missing_size > 0 {
                out.push_str(&format!(
                    "\n MISSING BLOCKS:\t{}\n MISSING SIZE:\t\t{} B",
                    counts.missing_blocks, counts.missing_size
                ));
            }
            if counts.corrupt_blocks > 0 {
                out.push_str(&format!(
                    "\n CORRUPT BLOCKS: \t{}\n CORRUPT SIZE:\t\t{} B",
                    counts.corrupt_blocks, counts.corrupt_size
                ));
            }
        }
        out.push_str("\n ********************************");
    }
    out.push_str(&format!(
        "\n Minimally replicated blocks:\t{}",
        counts.min_replicated
    ));
    if counts.blocks > 0 {
        out.push_str(&format!(
            " ({} %)",
            (counts.min_replicated * 100) as f32 / counts.blocks as f32
        ));
    }
    out.push_str(&format!(
        "\n Over-replicated blocks:\t{}",
        counts.over_replicated
    ));
    if counts.blocks > 0 {
        out.push_str(&format!(
            " ({} %)",
            (counts.over_replicated * 100) as f32 / counts.blocks as f32
        ));
    }
    out.push_str(&format!(
        "\n Under-replicated blocks:\t{}",
        counts.under_replicated
    ));
    if counts.blocks > 0 {
        out.push_str(&format!(
            " ({} %)",
            (counts.under_replicated * 100) as f32 / counts.blocks as f32
        ));
    }
    out.push_str(&format!(
        "\n Mis-replicated blocks:\t\t{}",
        counts.mis_replicated
    ));
    if counts.blocks > 0 {
        out.push_str(&format!(
            " ({} %)",
            (counts.mis_replicated * 100) as f32 / counts.blocks as f32
        ));
    }
    out.push_str(&format!(
        "\n Default replication factor:\t{default_replication}\n Average block replication:\t{}\n Missing blocks:\t\t{}\n Corrupt blocks:\t\t{}\n Missing replicas:\t\t{}",
        format_replication(counts.average_replication()),
        counts.missing_blocks,
        counts.corrupt_blocks,
        counts.missing_replicas
    ));
    if counts.total_replicas > 0 && counts.expected_replicas > 0 {
        out.push_str(&format!(
            " ({} %)",
            (counts.missing_replicas * 100) as f32 / counts.expected_replicas as f32
        ));
    }
    if counts.decommissioned_replicas > 0 {
        out.push_str(&format!(
            "\n DecommissionedReplicas:\t{}",
            counts.decommissioned_replicas
        ));
    }
    if counts.decommissioning_replicas > 0 {
        out.push_str(&format!(
            "\n DecommissioningReplicas:\t{}",
            counts.decommissioning_replicas
        ));
    }
    if counts.entering_maintenance_replicas > 0 {
        out.push_str(&format!(
            "\n EnteringMaintenanceReplicas:\t{}",
            counts.entering_maintenance_replicas
        ));
    }
    if counts.in_maintenance_replicas > 0 {
        out.push_str(&format!(
            "\n InMaintenanceReplicas:\t{}",
            counts.in_maintenance_replicas
        ));
    }
    out.push_str("\n Blocks queued for replication:\t0\n");
    out
}

fn check_ec_file(
    nn: &NameNodeProcess,
    path: &str,
    info: &FileInfo,
    blocks: &[crate::namespace::BlockMeta],
    policy: &hdfs_ec::EcPolicy,
    walk: &mut Walk<'_>,
) -> Result<(), String> {
    if info.under_construction {
        walk.listing.push_str(&format!(
            "{path} {} bytes, erasure coding: policy={}, {} block(s), OPENFORWRITE: ",
            info.len,
            policy.name,
            blocks.len()
        ));
    } else if walk.query.files {
        walk.listing.push_str(&format!(
            "{path} {} bytes, erasure coding: policy={}, {} block(s): ",
            info.len,
            policy.name,
            blocks.len()
        ));
    }
    walk.counts.ec_files += 1;
    walk.counts.ec_size = walk.counts.ec_size.saturating_add(info.len);
    walk.counts.ec_blocks += blocks.len() as u64;
    let mut file_corrupt = false;
    let mut under_file = 0u64;
    for block in blocks {
        if !nn.block_complete_flag(block.id) {
            continue;
        }
        let real_data =
            hdfs_ec::real_data_block_num(block.num_bytes, policy.cell_size, policy.num_data_units)
                as usize;
        let real_total = real_data + policy.num_parity_units as usize;
        let holders = nn.striped_holders(block.id);
        let live_indices: BTreeSet<u8> = holders.iter().map(|(_, idx)| *idx).collect();
        let live = live_indices.len();
        walk.counts.ec_total_internal_blocks += live as u64;
        walk.counts.ec_expected_internal_blocks += real_total as u64;
        if live >= real_data {
            walk.counts.ec_min_replicated += 1;
            if live < real_total {
                walk.counts.ec_under_replicated += 1;
                under_file += 1;
            }
        } else if live == 0 {
            walk.counts.ec_missing_blocks += 1;
            walk.counts.ec_missing_size =
                walk.counts.ec_missing_size.saturating_add(block.num_bytes);
            file_corrupt = true;
            walk.notes
                .push(format!("{path}: MISSING block blk_{}", block.id));
        } else {
            walk.counts.ec_corrupt_blocks += 1;
            walk.counts.ec_corrupt_size =
                walk.counts.ec_corrupt_size.saturating_add(block.num_bytes);
            file_corrupt = true;
            walk.notes
                .push(format!("{path}: CORRUPT blockpool  block blk_{}", block.id));
        }
    }
    if file_corrupt {
        walk.counts.ec_corrupt_files += 1;
        walk.corrupt_paths.push(path.to_string());
    }
    if walk.query.files {
        if file_corrupt {
            walk.listing.push_str(
                " CORRUPT
",
            );
        } else if under_file > 0 {
            walk.listing.push_str(&format!(
                " Under replicated {under_file} block(s).
"
            ));
        } else {
            walk.listing.push_str(
                " OK
",
            );
        }
    }
    Ok(())
}

fn ec_summary(counts: &Counts) -> String {
    if counts.ec_files == 0 && counts.ec_blocks == 0 {
        return empty_ec_summary();
    }
    let avg = if counts.ec_blocks == 0 {
        0.0f32
    } else {
        counts.ec_total_internal_blocks as f32 / counts.ec_blocks as f32
    };
    let min_pct = if counts.ec_blocks == 0 {
        0.0f32
    } else {
        (counts.ec_min_replicated * 100) as f32 / counts.ec_blocks as f32
    };
    let under_pct = if counts.ec_blocks == 0 {
        0.0f32
    } else {
        (counts.ec_under_replicated * 100) as f32 / counts.ec_blocks as f32
    };
    let missing_internal = counts
        .ec_expected_internal_blocks
        .saturating_sub(counts.ec_total_internal_blocks);
    let mut out = format!(
        " Total size:	{} B
 Total files:	{}
 Total block groups (validated):	{}",
        counts.ec_size, counts.ec_files, counts.ec_blocks
    );
    if counts.ec_corrupt_files > 0 {
        out.push_str(&format!(
            "
 ********************************
 UNDER MIN REPL'D BLOCK GROUPS:	{}
 CORRUPT FILES:	{}
 MISSING BLOCK GROUPS:	{}
 MISSING SIZE:		{} B
 CORRUPT BLOCK GROUPS:	{}
 CORRUPT SIZE:		{} B
 ********************************",
            counts.ec_missing_blocks + counts.ec_corrupt_blocks,
            counts.ec_corrupt_files,
            counts.ec_missing_blocks,
            counts.ec_missing_size,
            counts.ec_corrupt_blocks,
            counts.ec_corrupt_size,
        ));
    }
    out.push_str(&format!(
        "
 Minimally erasure-coded block groups:	{} ({min_pct} %)
 Over-erasure-coded block groups:	0 (0.0 %)
 Under-erasure-coded block groups:	{} ({under_pct} %)
 Unsatisfactory placement block groups:	0 (0.0 %)
 Average block group size:	{}
 Missing block groups:		{}
 Corrupt block groups:		{}
 Missing internal blocks:	{missing_internal}
",
        counts.ec_min_replicated,
        counts.ec_under_replicated,
        format_replication(avg),
        counts.ec_missing_blocks,
        counts.ec_corrupt_blocks,
    ));
    out
}

fn empty_ec_summary() -> String {
    " Total size:\t0 B\n Total files:\t0\n Total block groups (validated):\t0\n Minimally erasure-coded block groups:\t0\n Over-erasure-coded block groups:\t0\n Under-erasure-coded block groups:\t0\n Unsatisfactory placement block groups:\t0\n Average block group size:\t0.0\n Missing block groups:\t\t0\n Corrupt block groups:\t\t0\n Missing internal blocks:\t0\n Blocks queued for replication:\t0\n".into()
}

fn parse_block_id(raw: &str) -> Option<u64> {
    let rest = raw.strip_prefix("blk_")?;
    let id = rest.split('_').next().unwrap_or(rest);
    id.parse().ok()
}

fn normalize(path: &str) -> String {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return "/".to_string();
    }
    if trimmed != "/" {
        trimmed.trim_end_matches('/').to_string()
    } else {
        "/".to_string()
    }
}

fn format_replication(value: f32) -> String {
    if (value - value.round()).abs() < f32::EPSILON {
        format!("{:.1}", value)
    } else {
        format!("{value}")
    }
}

fn now_stamp() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format!("{secs}")
}

fn url_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                let hex = &input[i + 1..i + 3];
                if let Ok(value) = u8::from_str_radix(hex, 16) {
                    out.push(value);
                    i += 3;
                } else {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            other => {
                out.push(other);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::process::NameNodeProcess;
    use hdfs_config::HdfsSettings;

    fn active() -> NameNodeProcess {
        let mut nn = NameNodeProcess::new();
        nn.become_active_logged().unwrap();
        nn
    }

    fn live_dn(nn: &mut NameNodeProcess, uuid: &str) {
        nn.register(uuid);
        nn.heartbeat(uuid, 1_000_000_000, 0, 1_000_000_000);
    }

    fn closed_file(
        nn: &mut NameNodeProcess,
        path: &str,
        replication: u32,
        holders: &[&str],
        bytes: u64,
    ) -> (u64, u64) {
        nn.create(path, "client", replication, 0o644, true, 134_217_728)
            .unwrap();
        let (block, _, _) = nn.add_block(path, "client", None, &[]).unwrap();
        for holder in holders {
            nn.received(holder, "s1", block.id, bytes, block.gen_stamp)
                .unwrap();
        }
        let (closed, _) = nn.complete(path, "client", Some(bytes)).unwrap();
        assert!(closed, "{path} did not close");
        (block.id, block.gen_stamp)
    }

    fn query(path: &str) -> FsckQuery {
        FsckQuery {
            path: path.into(),
            user: "hdfs".into(),
            remote: "unknown".into(),
            ..FsckQuery::default()
        }
    }

    #[test]
    fn healthy_directory_reports_real_counts() {
        let mut nn = active();
        live_dn(&mut nn, "dn-a");
        nn.mkdirs("/data", 0o755).unwrap();
        closed_file(&mut nn, "/data/ok", 1, &["dn-a"], 10);
        let report = nn.fsck_report("/data");
        assert!(report.contains("Status: HEALTHY"), "{report}");
        assert!(report.contains("Total size:\t10 B"), "{report}");
        assert!(report.contains("Total dirs:\t\t\t1"), "{report}");
        assert!(report.contains("Total files:\t1"), "{report}");
        assert!(report.contains("Total blocks (validated):\t1"), "{report}");
        assert!(
            report.contains("Default replication factor:\t3"),
            "{report}"
        );
        assert!(
            report.contains("The filesystem under path '/data' is HEALTHY"),
            "{report}"
        );
        assert!(
            !report.contains("Total size:\t0 B\n Total files:\t1"),
            "{report}"
        );
    }

    #[test]
    fn path_scope_excludes_blocks_outside_the_directory() {
        let mut nn = active();
        live_dn(&mut nn, "dn-a");
        nn.mkdirs("/data", 0o755).unwrap();
        nn.mkdirs("/other", 0o755).unwrap();
        closed_file(&mut nn, "/data/ok", 1, &["dn-a"], 10);
        closed_file(&mut nn, "/other/big", 1, &["dn-a"], 99);
        let report = nn.fsck_report("/data");
        assert!(report.contains("Total files:\t1"), "{report}");
        assert!(report.contains("Total size:\t10 B"), "{report}");
        assert!(report.contains("Total blocks (validated):\t1"), "{report}");
        assert!(!report.contains("Total size:\t109 B"), "{report}");
        let root = nn.fsck_report("/");
        assert!(root.contains("Total files:\t2"), "{root}");
        assert!(root.contains("Total size:\t109 B"), "{root}");
    }

    #[test]
    fn under_replicated_readable_file_stays_healthy() {
        let mut nn = active();
        live_dn(&mut nn, "dn-a");
        nn.mkdirs("/data", 0o755).unwrap();
        closed_file(&mut nn, "/data/under", 3, &["dn-a"], 8);
        let report = nn.fsck_report("/data/under");
        assert!(report.contains("Status: HEALTHY"), "{report}");
        assert!(report.contains("Under-replicated blocks:\t1"), "{report}");
        assert!(report.contains("Missing replicas:\t\t2"), "{report}");
        assert!(report.contains("Missing blocks:\t\t0"), "{report}");
        assert!(
            report.contains("The filesystem under path '/data/under' is HEALTHY"),
            "{report}"
        );
    }

    #[test]
    fn corrupt_replica_makes_fsck_corrupt() {
        let mut nn = active();
        live_dn(&mut nn, "dn-a");
        nn.mkdirs("/data", 0o755).unwrap();
        let (block, stamp) = closed_file(&mut nn, "/data/bad", 1, &["dn-a"], 10);
        nn.received("dn-a", "s1", block, 9, stamp).unwrap();
        assert!(nn.block_corrupt(block));
        let report = nn.fsck_report("/data/bad");
        assert!(report.contains("Status: CORRUPT"), "{report}");
        assert!(report.contains("Corrupt blocks:\t\t1"), "{report}");
        assert!(
            report.contains("The filesystem under path '/data/bad' is CORRUPT"),
            "{report}"
        );
    }

    #[test]
    fn missing_block_with_zero_readable_copies_is_corrupt() {
        let mut nn = active();
        live_dn(&mut nn, "dn-a");
        nn.mkdirs("/data", 0o755).unwrap();
        let (block, stamp) = closed_file(&mut nn, "/data/gone", 1, &["dn-a"], 10);
        nn.deleted("dn-a", "s1", block, 10, stamp).unwrap();
        let report = nn.fsck_report("/data/gone");
        assert!(report.contains("Status: CORRUPT"), "{report}");
        assert!(report.contains("Missing blocks:\t\t1"), "{report}");
        assert!(
            report.contains("The filesystem under path '/data/gone' is CORRUPT"),
            "{report}"
        );
    }

    #[test]
    fn nonexistent_path_is_not_healthy() {
        let mut nn = active();
        let report = nn.fsck_report("/no/such");
        assert!(
            report.contains("Path '/no/such' does not exist"),
            "{report}"
        );
        assert!(!report.contains("HEALTHY"), "{report}");
    }

    #[test]
    fn configured_default_replication_is_reported() {
        let mut nn = active();
        let settings = HdfsSettings {
            dfs_replication: 2,
            ..HdfsSettings::default()
        };
        nn.apply_settings(&settings);
        nn.mkdirs("/empty", 0o755).unwrap();
        let report = nn.fsck_report("/empty");
        assert!(
            report.contains("Default replication factor:\t2"),
            "{report}"
        );
        assert!(report.contains("Status: HEALTHY"), "{report}");
    }

    #[test]
    fn files_blocks_locations_and_racks_are_listed() {
        let mut nn = active();
        live_dn(&mut nn, "dn-a");
        nn.mkdirs("/data", 0o755).unwrap();
        let (block, _) = closed_file(&mut nn, "/data/ok", 1, &["dn-a"], 10);
        let mut q = query("/data");
        q.files = true;
        q.blocks = true;
        q.locations = true;
        q.racks = true;
        q.replica_details = true;
        let (report, _) = nn.fsck_run(&q);
        assert!(report.contains("/data "), "{report}");
        assert!(report.contains("/data/ok 10 bytes"), "{report}");
        assert!(report.contains(&format!("blk_{block} len=10")), "{report}");
        assert!(report.contains("Live_repl=1"), "{report}");
        assert!(report.contains("(LIVE)"), "{report}");
        assert!(report.contains("OK"), "{report}");
    }

    #[test]
    fn open_files_are_skipped_unless_openforwrite() {
        let mut nn = active();
        live_dn(&mut nn, "dn-a");
        nn.mkdirs("/data", 0o755).unwrap();
        nn.create("/data/open", "client", 1, 0o644, true, 134_217_728)
            .unwrap();
        let skipped = nn.fsck_report("/data");
        assert!(skipped.contains("Total files:\t0"), "{skipped}");
        assert!(
            skipped.contains("Files currently being written: 1"),
            "{skipped}"
        );
        let mut q = query("/data");
        q.open_for_write = true;
        q.files = true;
        let (shown, _) = nn.fsck_run(&q);
        assert!(shown.contains("OPENFORWRITE"), "{shown}");
        assert!(shown.contains("Total files:\t1"), "{shown}");
    }

    #[test]
    fn list_corruptfileblocks_is_path_scoped() {
        let mut nn = active();
        live_dn(&mut nn, "dn-a");
        nn.mkdirs("/data", 0o755).unwrap();
        nn.mkdirs("/other", 0o755).unwrap();
        let (bad, stamp) = closed_file(&mut nn, "/data/bad", 1, &["dn-a"], 10);
        nn.received("dn-a", "s1", bad, 9, stamp).unwrap();
        closed_file(&mut nn, "/other/ok", 1, &["dn-a"], 4);
        let mut q = query("/data");
        q.list_corrupt = true;
        let (report, _) = nn.fsck_run(&q);
        assert!(report.contains("/data/bad"), "{report}");
        assert!(!report.contains("/other/ok"), "{report}");
        assert!(
            report.contains("The filesystem under path '/data' has 1 CORRUPT files"),
            "{report}"
        );
        let mut other = query("/other");
        other.list_corrupt = true;
        let (clean, _) = nn.fsck_run(&other);
        assert!(
            clean.contains("The filesystem under path '/other' has no CORRUPT files"),
            "{clean}"
        );
    }

    #[test]
    fn block_id_reports_owner_and_replicas() {
        let mut nn = active();
        live_dn(&mut nn, "dn-a");
        nn.mkdirs("/data", 0o755).unwrap();
        let (block, _) = closed_file(&mut nn, "/data/ok", 1, &["dn-a"], 10);
        let mut q = query("/");
        q.block_ids = vec![format!("blk_{block}")];
        let (report, _) = nn.fsck_run(&q);
        assert!(
            report.contains(&format!("Block Id: blk_{block}")),
            "{report}"
        );
        assert!(report.contains("Block belongs to: /data/ok"), "{report}");
        assert!(report.contains("No. of live Replica: 1"), "{report}");
        assert!(report.contains("is HEALTHY"), "{report}");
        q.block_ids = vec!["not-a-block".into()];
        let (bad, _) = nn.fsck_run(&q);
        assert!(
            bad.contains("Incorrect blockId format: not-a-block"),
            "{bad}"
        );
    }

    #[test]
    fn delete_removes_only_corrupt_files() {
        let mut nn = active();
        live_dn(&mut nn, "dn-a");
        nn.mkdirs("/data", 0o755).unwrap();
        closed_file(&mut nn, "/data/ok", 1, &["dn-a"], 10);
        let (bad, stamp) = closed_file(&mut nn, "/data/bad", 1, &["dn-a"], 10);
        nn.received("dn-a", "s1", bad, 9, stamp).unwrap();
        let mut q = query("/data");
        q.delete = true;
        let (report, edits) = nn.fsck_run(&q);
        assert!(!edits.is_empty(), "{report}");
        assert!(nn.path_exists("/data/ok").unwrap());
        assert!(!nn.path_exists("/data/bad").unwrap());
        let after = nn.fsck_report("/data");
        assert!(after.contains("Status: HEALTHY"), "{after}");
    }

    #[test]
    fn move_relocates_only_corrupt_files_to_lost_found() {
        let mut nn = active();
        live_dn(&mut nn, "dn-a");
        nn.mkdirs("/data", 0o755).unwrap();
        closed_file(&mut nn, "/data/ok", 1, &["dn-a"], 10);
        let (bad, stamp) = closed_file(&mut nn, "/data/bad", 1, &["dn-a"], 10);
        nn.received("dn-a", "s1", bad, 9, stamp).unwrap();
        let mut q = query("/data");
        q.move_lost = true;
        let (report, edits) = nn.fsck_run(&q);
        assert!(!edits.is_empty(), "{report}");
        assert!(nn.path_exists("/data/ok").unwrap());
        assert!(!nn.path_exists("/data/bad").unwrap());
        assert!(nn.path_exists("/lost+found/data/bad").unwrap());
        assert!(
            report.contains("moved the corrupted file /data/bad"),
            "{report}"
        );
    }

    #[test]
    fn parse_honors_java_query_flags() {
        let q = FsckQuery::parse(
            "path=%2Fdata&files=1&blocks=1&locations=1&racks=1&openforwrite=1&listcorruptfileblocks=1&blockId=blk_12&replicadetails=1&showprogress=1&delete=1&move=1",
        );
        assert_eq!(q.path, "/data");
        assert!(q.files && q.blocks && q.locations && q.racks);
        assert!(q.open_for_write && q.list_corrupt && q.replica_details);
        assert!(q.show_progress && q.delete && q.move_lost);
        assert_eq!(q.block_ids, vec!["blk_12".to_string()]);
    }
}
