//! Centralized cache management: cache pools and cache directives.
//!
//! Port of Hadoop 3.5.0 CacheManager RPC handlers, FSNDNCacheOp, and the
//! FSNamesystem cache entry points. The CacheReplicationMonitor is not ported:
//! directive and pool statistics are computed from the namespace when they are
//! listed, which equals the monitor's result once it has rescanned.

use hdfs_proto::vendor::hadoop::hdfs::{
    CacheDirectiveInfoExpirationProto, CacheDirectiveInfoProto,
};
use hdfs_proto::HdfsError;

use crate::namespace::{CacheDirective, CachePool, Kind, Namespace, RELATIVE_EXPIRY_NEVER};
use crate::process::{NameNodeProcess, PendingEdit};

pub(crate) const OP_ADD_CACHE_DIRECTIVE: u8 = 34;
pub(crate) const OP_REMOVE_CACHE_DIRECTIVE: u8 = 35;
pub(crate) const OP_ADD_CACHE_POOL: u8 = 36;
pub(crate) const OP_MODIFY_CACHE_POOL: u8 = 37;
pub(crate) const OP_REMOVE_CACHE_POOL: u8 = 38;
pub(crate) const OP_MODIFY_CACHE_DIRECTIVE: u8 = 39;

const LIMIT_UNLIMITED: i64 = i64::MAX;
const DEFAULT_REPLICATION: u16 = 1;
const DEFAULT_MODE: u16 = 0o755;
/// dfs.namenode.list.cache.pools.num.responses default.
const LIST_POOLS_BATCH: usize = 100;
/// dfs.namenode.list.cache.directives.num.responses default.
const LIST_DIRECTIVES_BATCH: usize = 100;
const INVALID_CALL_ID: i32 = -2;

/// A cache directive as the RPC carries it. expiration is (millis, is_relative).
#[derive(Clone, Debug, Default)]
pub struct DirectiveRequest {
    pub id: Option<i64>,
    pub path: Option<String>,
    pub replication: Option<u32>,
    pub pool: Option<String>,
    pub expiration: Option<(i64, bool)>,
}

impl DirectiveRequest {
    pub fn from_proto(info: &CacheDirectiveInfoProto) -> Self {
        Self {
            id: info.id,
            path: info.path.clone(),
            replication: info.replication,
            pool: info.pool.clone(),
            expiration: info.expiration.map(|e| (e.millis, e.is_relative)),
        }
    }
}

/// A cache pool as the RPC carries it.
#[derive(Clone, Debug, Default)]
pub struct PoolRequest {
    pub name: Option<String>,
    pub owner: Option<String>,
    pub group: Option<String>,
    pub mode: Option<i32>,
    pub limit: Option<i64>,
    pub max_relative_expiry: Option<i64>,
    pub default_replication: Option<u32>,
}

impl PoolRequest {
    pub fn from_proto(info: &hdfs_proto::vendor::hadoop::hdfs::CachePoolInfoProto) -> Self {
        Self {
            name: info.pool_name.clone(),
            owner: info.owner_name.clone(),
            group: info.group_name.clone(),
            mode: info.mode.map(|m| (m as u16 & 0o1777) as i32),
            limit: info.limit,
            max_relative_expiry: info.max_relative_expiry,
            default_replication: info.default_replication,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct DirectiveStats {
    pub bytes_needed: i64,
    pub bytes_cached: i64,
    pub files_needed: i64,
    pub files_cached: i64,
    pub has_expired: bool,
}

#[derive(Clone, Debug, Default)]
pub struct PoolStats {
    pub bytes_needed: i64,
    pub bytes_cached: i64,
    pub bytes_overlimit: i64,
    pub files_needed: i64,
    pub files_cached: i64,
}

#[derive(Clone, Debug)]
pub(crate) struct PoolListing {
    pub name: String,
    /// Full info is absent when the caller cannot read the pool.
    pub full: Option<CachePool>,
    pub stats: PoolStats,
}

fn invalid(message: impl Into<String>) -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.fs.InvalidRequestException".into(),
        message: message.into(),
    }
}

fn io_error(message: impl Into<String>) -> HdfsError {
    HdfsError::Remote {
        class: "java.io.IOException".into(),
        message: message.into(),
    }
}

fn access_denied(message: impl Into<String>) -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.security.AccessControlException".into(),
        message: message.into(),
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Path normalization: collapse repeated slashes, drop a trailing slash,
/// and resolve . and .. the way URI.normalize does.
pub fn normalize_path(path: &str) -> String {
    let mut path = path.to_string();
    if !path.starts_with('/') {
        path = format!("./{path}");
    }
    while path.contains("//") {
        path = path.replace("//", "/");
    }
    if path.len() > 1 && path.ends_with('/') {
        path.pop();
    }
    let absolute = path.starts_with('/');
    let mut parts: Vec<&str> = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                if let Some(last) = parts.last() {
                    if *last != ".." {
                        parts.pop();
                        continue;
                    }
                }
                if !absolute {
                    parts.push("..");
                }
            }
            other => parts.push(other),
        }
    }
    let mut out = parts.join("/");
    if absolute {
        out.insert(0, '/');
    } else if out.is_empty() {
        out.push('.');
    }
    out
}

/// DFSUtil.isValidName.
fn is_valid_name(src: &str) -> bool {
    if !src.starts_with('/') {
        return false;
    }
    let raw: Vec<&str> = src.split('/').collect();
    for (i, element) in raw.iter().enumerate() {
        if element.is_empty() && i != 0 && i != raw.len() - 1 {
            return false;
        }
        if element.is_empty() {
            continue;
        }
        if *element == "." || element.contains(':') {
            return false;
        }
        if *element == ".." {
            let components: Vec<&str> = raw.iter().copied().filter(|c| !c.is_empty()).collect();
            if components.len() > 4 && components[0] == ".reserved" && components[1] == ".inodes" {
                continue;
            }
            return false;
        }
    }
    true
}

fn validate_pool_name(directive: &DirectiveRequest) -> Result<String, HdfsError> {
    match directive.pool.as_deref() {
        None => Err(invalid("No pool specified.")),
        Some("") => Err(invalid("Invalid empty pool name.")),
        Some(pool) => Ok(pool.to_string()),
    }
}

fn validate_path(directive: &DirectiveRequest) -> Result<String, HdfsError> {
    let Some(path) = directive.path.as_deref() else {
        return Err(invalid("No path specified."));
    };
    let path = normalize_path(path);
    if !is_valid_name(&path) {
        return Err(invalid(format!("Invalid path '{path}'.")));
    }
    Ok(path)
}

fn validate_replication(directive: &DirectiveRequest, default: i32) -> Result<i32, HdfsError> {
    let repl = directive
        .replication
        .map(|r| i32::from(r as u16 as i16))
        .unwrap_or(default);
    if repl <= 0 {
        return Err(invalid(format!("Invalid replication factor {repl} <= 0")));
    }
    Ok(repl)
}

/// Expiration.toString of the request, used in error messages.
fn expiration_string(expiry: (i64, bool)) -> String {
    if expiry.1 {
        duration_to_string(expiry.0)
    } else {
        iso8601(expiry.0)
    }
}

pub fn duration_to_string(duration_ms: i64) -> String {
    let negative = duration_ms < 0;
    let duration_ms = duration_ms.unsigned_abs();
    let mut secs = duration_ms / 1000;
    let days = secs / 86_400;
    secs -= days * 86_400;
    let hours = secs / 3_600;
    secs -= hours * 3_600;
    let minutes = secs / 60;
    secs -= minutes * 60;
    format!(
        "{}{days:03}:{hours:02}:{minutes:02}:{secs:02}.{:03}",
        if negative { "-" } else { "" },
        duration_ms % 1000
    )
}

/// Seconds east of UTC at `secs` in the local zone, read from the TZif file
/// (the same zoneinfo data the JVM uses for its default zone).
fn local_offset(secs: i64) -> i64 {
    let tz = std::env::var("TZ").unwrap_or_default();
    let path = if let Some(rest) = tz.strip_prefix(':') {
        format!("/usr/share/zoneinfo/{rest}")
    } else if !tz.is_empty() && !tz.contains(',') && !tz.chars().any(|c| c.is_ascii_digit()) {
        format!("/usr/share/zoneinfo/{tz}")
    } else if !tz.is_empty() {
        String::new()
    } else {
        "/etc/localtime".to_string()
    };
    if path.is_empty() {
        return posix_tz_offset(&tz, secs);
    }
    let Ok(data) = std::fs::read(&path) else {
        return 0;
    };
    tzif_offset(&data, secs).unwrap_or(0)
}

/// Minimal POSIX TZ string support for `TZ=PST8PDT` style values: standard offset only.
fn posix_tz_offset(tz: &str, _secs: i64) -> i64 {
    let digits: String = tz
        .chars()
        .skip_while(|c| c.is_ascii_alphabetic())
        .take_while(|c| *c == '-' || *c == '+' || c.is_ascii_digit() || *c == ':')
        .collect();
    let negative = digits.starts_with('-');
    let digits = digits.trim_start_matches(['-', '+']);
    let mut parts = digits.split(':').map(|p| p.parse::<i64>().unwrap_or(0));
    let hours = parts.next().unwrap_or(0);
    let minutes = parts.next().unwrap_or(0);
    // POSIX offsets are west-positive.
    let offset = hours * 3600 + minutes * 60;
    if negative {
        offset
    } else {
        -offset
    }
}

fn be32(data: &[u8], at: usize) -> Option<i64> {
    data.get(at..at + 4)
        .map(|b| i64::from(i32::from_be_bytes([b[0], b[1], b[2], b[3]])))
}

fn be64(data: &[u8], at: usize) -> Option<i64> {
    data.get(at..at + 8)
        .map(|b| i64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]))
}

fn tzif_offset(data: &[u8], secs: i64) -> Option<i64> {
    if data.len() < 44 || &data[..4] != b"TZif" {
        return None;
    }
    let version = data[4];
    let mut base = 0;
    let mut wide = false;
    if version == b'2' || version == b'3' {
        let isut = be32(data, 20)? as usize;
        let isstd = be32(data, 24)? as usize;
        let leap = be32(data, 28)? as usize;
        let timecnt = be32(data, 32)? as usize;
        let typecnt = be32(data, 36)? as usize;
        let charcnt = be32(data, 40)? as usize;
        base = 44 + timecnt * 5 + typecnt * 6 + charcnt + leap * 8 + isstd + isut;
        wide = true;
    }
    let isut = be32(data, base + 20)? as usize;
    let isstd = be32(data, base + 24)? as usize;
    let leap = be32(data, base + 28)? as usize;
    let timecnt = be32(data, base + 32)? as usize;
    let typecnt = be32(data, base + 36)? as usize;
    let charcnt = be32(data, base + 40)? as usize;
    let time_size = if wide { 8 } else { 4 };
    let times_at = base + 44;
    let idx_at = times_at + timecnt * time_size;
    let types_at = idx_at + timecnt;
    let mut chosen: Option<usize> = None;
    for i in 0..timecnt {
        let t = if wide {
            be64(data, times_at + i * 8)?
        } else {
            be32(data, times_at + i * 4)?
        };
        if t <= secs {
            chosen = Some(*data.get(idx_at + i)? as usize);
        } else {
            break;
        }
    }
    let index = match chosen {
        Some(i) => i,
        None => {
            // Before the first transition: first non-DST type, else type 0.
            (0..typecnt)
                .find(|i| data.get(types_at + i * 6 + 4) == Some(&0))
                .unwrap_or(0)
        }
    };
    let _ = (isut, isstd, leap, charcnt);
    be32(data, types_at + index * 6)
}

/// Civil date from days since the Unix epoch (Howard Hinnant's algorithm).
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// DFSUtilClient.dateToIso8601String: local time with a numeric offset.
pub fn iso8601(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let offset = local_offset(secs);
    let local = secs + offset;
    let days = local.div_euclid(86_400);
    let rem = local.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let sign = if offset < 0 { '-' } else { '+' };
    let abs = offset.abs();
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}{sign}{:02}{:02}",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60,
        abs / 3600,
        abs % 3600 / 60
    )
}

fn validate_expiry_time(
    info: &DirectiveRequest,
    max_relative_expiry: i64,
    now: i64,
) -> Result<i64, HdfsError> {
    let max_absolute = now.wrapping_add(max_relative_expiry);
    let Some(expiry) = info.expiration else {
        return Ok(max_absolute);
    };
    if expiry.0 < 0 {
        return Err(invalid(format!(
            "Cannot set a negative expiration: {}",
            expiry.0
        )));
    }
    let (relative, absolute) = if expiry.1 {
        (expiry.0, now.wrapping_add(expiry.0))
    } else {
        (expiry.0.wrapping_sub(now), expiry.0)
    };
    if relative > RELATIVE_EXPIRY_NEVER {
        return Err(invalid(format!(
            "Expiration {} is too far in the future!",
            expiration_string(expiry)
        )));
    }
    if relative > max_relative_expiry {
        return Err(invalid(format!(
            "Expiration {} exceeds the max relative expiration time of {max_relative_expiry} ms.",
            expiration_string(expiry)
        )));
    }
    Ok(absolute)
}

fn validate_name(name: Option<&str>) -> Result<(), HdfsError> {
    match name {
        None | Some("") => Err(io_error("invalid empty cache pool name")),
        Some(_) => Ok(()),
    }
}

fn validate_pool_info(info: &PoolRequest) -> Result<(), HdfsError> {
    if let Some(limit) = info.limit {
        if limit < 0 {
            return Err(invalid("Limit is negative."));
        }
    }
    if let Some(repl) = info.default_replication {
        if (repl as u16 as i16) < 0 {
            return Err(invalid("Default Replication is negative"));
        }
    }
    if let Some(max) = info.max_relative_expiry {
        if max < 0 {
            return Err(invalid("Max relative expiry is negative."));
        }
        if max > RELATIVE_EXPIRY_NEVER {
            return Err(invalid("Max relative expiry is too big."));
        }
    }
    validate_name(info.name.as_deref())
}

fn pool_limit(pool: &CachePool) -> i64 {
    pool.limit.unwrap_or(LIMIT_UNLIMITED)
}

fn pool_default_replication(pool: &CachePool) -> i32 {
    i32::from(pool.default_replication.unwrap_or(DEFAULT_REPLICATION))
}

fn pool_max_expiry(pool: &CachePool) -> i64 {
    pool.max_relative_expiry_ms.unwrap_or(RELATIVE_EXPIRY_NEVER)
}

/// A file or directory a cache directive names, live or inside a snapshot.
struct CacheTarget {
    kind: Kind,
    blocks: Vec<crate::namespace::BlockMeta>,
    /// Direct children: (kind, blocks).
    children: Vec<(Kind, Vec<crate::namespace::BlockMeta>)>,
}

fn live_target(ns: &Namespace, id: u64) -> Option<CacheTarget> {
    let node = ns.node(id).ok()?;
    let children = if node.kind == Kind::Directory {
        ns.children_of(id)
            .map(|children| {
                children
                    .values()
                    .filter_map(|child| ns.node(*child).ok())
                    .map(|child| (child.kind, child.blocks.clone()))
                    .collect()
            })
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    Some(CacheTarget {
        kind: node.kind,
        blocks: node.blocks.clone(),
        children,
    })
}

/// FSDirectory.getINode through INodesInPath.resolve, which follows
/// `.snapshot/<name>` paths. None when the path does not resolve.
fn cache_target(ns: &Namespace, path: &str) -> Option<CacheTarget> {
    use crate::snapshot::{resolve_snapshot_path, ParsedSnapshotPath, ResolvedSnapshot};
    match resolve_snapshot_path(ns, path) {
        Ok(Some(ResolvedSnapshot::DotSnapshotDir { .. })) => {
            // The .snapshot directory itself lists snapshot roots, which are directories.
            let parsed = crate::snapshot::parse_snapshot_path(path)?;
            let ParsedSnapshotPath::DotSnapshotDir { root } = parsed else {
                return None;
            };
            let id = ns.lookup(&root).ok()??;
            let node = ns.node(id).ok()?;
            Some(CacheTarget {
                kind: Kind::Directory,
                blocks: Vec::new(),
                children: node
                    .snapshots
                    .iter()
                    .map(|_| (Kind::Directory, Vec::new()))
                    .collect(),
            })
        }
        Ok(Some(ResolvedSnapshot::Node(snap))) => {
            // Hadoop resolves the snapshot path to the inode, then reads that
            // inode's current state: INodeDirectory.getChildrenList(CURRENT_STATE_ID)
            // and the file's current blocks. A deleted inode stays in the snapshot
            // diff with the state it had when it was deleted.
            let parsed = crate::snapshot::parse_snapshot_path(path);
            let is_root = matches!(
                parsed,
                Some(ParsedSnapshotPath::SnapshotPath { ref rel, .. }) if rel.is_empty()
            );
            if is_root {
                let mut children = Vec::new();
                if let Some(ParsedSnapshotPath::SnapshotPath { root, .. }) = parsed {
                    if let Ok(Some(id)) = ns.lookup(&root) {
                        if let Some(live) = live_target(ns, id) {
                            children = live.children;
                        }
                    }
                }
                return Some(CacheTarget {
                    kind: snap.kind,
                    blocks: snap.blocks.clone(),
                    children,
                });
            }
            if let Some(live) = live_target(ns, snap.id) {
                return Some(live);
            }
            let current = ns.snapshot_deleted.get(&snap.id);
            let blocks = current
                .map(|n| n.blocks.clone())
                .unwrap_or_else(|| snap.blocks.clone());
            let mut children = Vec::new();
            // A deleted directory keeps the children it still had when it was
            // deleted, minus those created after the latest snapshot:
            // DirectoryWithSnapshotFeature.cleanDirectory destroys the last
            // diff's created list. Children deleted or renamed away before the
            // directory was deleted are gone.
            let deleted_dir = current.filter(|n| n.kind == Kind::Directory);
            if let Some(deleted) = deleted_dir {
                if let Some(ParsedSnapshotPath::SnapshotPath { root, .. }) =
                    crate::snapshot::parse_snapshot_path(path)
                {
                    let latest: Option<std::collections::HashSet<u64>> = ns
                        .lookup(&root)
                        .ok()
                        .flatten()
                        .and_then(|root_id| ns.node(root_id).ok())
                        .and_then(|root_node| root_node.snapshots.last())
                        .map(|last| last.tree.values().map(|sn| sn.id).collect());
                    for cid in &deleted.child_ids {
                        if latest.as_ref().is_some_and(|ids| !ids.contains(cid)) {
                            continue;
                        }
                        if let Some(child) = ns.snapshot_deleted.get(cid) {
                            children.push((child.kind, child.blocks.clone()));
                        } else if let Ok(child) = ns.node(*cid) {
                            children.push((child.kind, child.blocks.clone()));
                        }
                    }
                }
            } else if snap.kind == Kind::Directory {
                if let Some(ParsedSnapshotPath::SnapshotPath {
                    root,
                    snap_name,
                    rel,
                }) = crate::snapshot::parse_snapshot_path(path)
                {
                    if let Ok(Some(root_id)) = ns.lookup(&root) {
                        if let Ok(root_node) = ns.node(root_id) {
                            if let Some(taken) =
                                root_node.snapshots.iter().find(|s| s.name == snap_name)
                            {
                                for name in &snap.children {
                                    let child_rel = if rel.is_empty() {
                                        name.clone()
                                    } else {
                                        format!("{rel}/{name}")
                                    };
                                    let Some(child) = taken.tree.get(&child_rel) else {
                                        continue;
                                    };
                                    if let Some(live) = live_target(ns, child.id) {
                                        children.push((live.kind, live.blocks));
                                    } else if let Some(deleted) = ns.snapshot_deleted.get(&child.id)
                                    {
                                        children.push((deleted.kind, deleted.blocks.clone()));
                                    } else {
                                        children.push((child.kind, child.blocks.clone()));
                                    }
                                }
                            }
                        }
                    }
                }
            }
            Some(CacheTarget {
                kind: snap.kind,
                blocks,
                children,
            })
        }
        Ok(None) if crate::snapshot::parse_snapshot_path(path).is_some() => None,
        _ => {
            let id = ns.lookup(path).ok()??;
            live_target(ns, id)
        }
    }
}

fn blocks_size(blocks: &[crate::namespace::BlockMeta]) -> i64 {
    blocks.iter().map(|b| b.num_bytes as i64).sum()
}

/// INodeFile.computeFileSizeNotIncludingLastUcBlock: drops the last block when
/// it is not complete. Used by CacheReplicationMonitor.rescanFile.
fn blocks_size_without_last_uc_block(
    complete: &dyn Fn(u64) -> Option<bool>,
    blocks: &[crate::namespace::BlockMeta],
) -> i64 {
    let Some((last, rest)) = blocks.split_last() else {
        return 0;
    };
    let size = if complete(last.id) == Some(false) {
        0
    } else {
        last.num_bytes as i64
    };
    size + blocks_size(rest)
}

/// Bytes needed as the monitor counts them for -stats listings and pool totals.
fn compute_needed_listed(
    ns: &Namespace,
    complete: &dyn Fn(u64) -> Option<bool>,
    path: &str,
    replication: i32,
) -> i64 {
    let Some(target) = cache_target(ns, path) else {
        return 0;
    };
    let bytes = match target.kind {
        Kind::File => blocks_size_without_last_uc_block(complete, &target.blocks),
        Kind::Directory => target
            .children
            .iter()
            .filter(|(kind, _)| *kind == Kind::File)
            .map(|(_, blocks)| blocks_size_without_last_uc_block(complete, blocks))
            .sum(),
        Kind::Symlink => 0,
    };
    bytes * i64::from(replication)
}

/// Files counted by CacheReplicationMonitor.rescanCacheDirectives: a file is 1,
/// a directory counts only its children that are files.
fn count_files(ns: &Namespace, path: &str) -> i64 {
    let Some(target) = cache_target(ns, path) else {
        return 0;
    };
    match target.kind {
        Kind::File => 1,
        Kind::Directory => target
            .children
            .iter()
            .filter(|(kind, _)| *kind == Kind::File)
            .count() as i64,
        Kind::Symlink => 0,
    }
}

/// CacheManager.computeNeeded: (bytes needed, files needed).
fn compute_needed(ns: &Namespace, path: &str, replication: i32) -> (i64, i64) {
    let Some(target) = cache_target(ns, path) else {
        return (0, 0);
    };
    let (bytes, files) = match target.kind {
        Kind::File => (blocks_size(&target.blocks), 1),
        Kind::Directory => {
            // CacheManager.computeNeeded counts every child for the limit check.
            let bytes = target
                .children
                .iter()
                .filter(|(kind, _)| *kind == Kind::File)
                .map(|(_, blocks)| blocks_size(blocks))
                .sum();
            (bytes, target.children.len() as i64)
        }
        Kind::Symlink => (0, 0),
    };
    (bytes * i64::from(replication), files)
}

fn put_utf8(body: &mut Vec<u8>, value: &str) {
    body.extend_from_slice(&(value.len() as u16).to_be_bytes());
    body.extend_from_slice(value.as_bytes());
}

fn put_absent_rpc_ids(body: &mut Vec<u8>) {
    body.extend_from_slice(&0u16.to_be_bytes());
    body.extend_from_slice(&INVALID_CALL_ID.to_be_bytes());
}

/// FSImageSerialization.writeCachePoolInfo.
fn write_pool_info(body: &mut Vec<u8>, info: &PoolRequest) {
    put_utf8(body, info.name.as_deref().unwrap_or(""));
    let flags = u32::from(info.owner.is_some())
        | (u32::from(info.group.is_some()) << 1)
        | (u32::from(info.mode.is_some()) << 2)
        | (u32::from(info.limit.is_some()) << 3)
        | (u32::from(info.max_relative_expiry.is_some()) << 4)
        | (u32::from(info.default_replication.is_some()) << 5);
    body.extend_from_slice(&flags.to_be_bytes());
    if let Some(owner) = &info.owner {
        put_utf8(body, owner);
    }
    if let Some(group) = &info.group {
        put_utf8(body, group);
    }
    if let Some(mode) = info.mode {
        body.extend_from_slice(&((mode as u16) & 0o1777).to_be_bytes());
    }
    if let Some(limit) = info.limit {
        body.extend_from_slice(&limit.to_be_bytes());
    }
    if let Some(max) = info.max_relative_expiry {
        body.extend_from_slice(&max.to_be_bytes());
    }
    if let Some(repl) = info.default_replication {
        body.extend_from_slice(&(repl as u16).to_be_bytes());
    }
    put_absent_rpc_ids(body);
}

/// FSImageSerialization.writeCacheDirectiveInfo. Expiration is absolute.
fn write_directive_info(body: &mut Vec<u8>, info: &DirectiveRequest) {
    body.extend_from_slice(&info.id.unwrap_or(0).to_be_bytes());
    let flags = u32::from(info.path.is_some())
        | (u32::from(info.replication.is_some()) << 1)
        | (u32::from(info.pool.is_some()) << 2)
        | (u32::from(info.expiration.is_some()) << 3);
    body.extend_from_slice(&flags.to_be_bytes());
    if let Some(path) = &info.path {
        put_utf8(body, path);
    }
    if let Some(repl) = info.replication {
        body.extend_from_slice(&(repl as u16).to_be_bytes());
    }
    if let Some(pool) = &info.pool {
        put_utf8(body, pool);
    }
    if let Some(expiry) = info.expiration {
        body.extend_from_slice(&expiry.0.to_be_bytes());
    }
    put_absent_rpc_ids(body);
}

impl NameNodeProcess {
    pub(crate) fn namespace_mut_for_cache(&mut self) -> &mut Namespace {
        self.ns.namespace_mut()
    }
    fn cache_safemode(&self, message: &str) -> Result<(), HdfsError> {
        if self.in_safemode() {
            return Err(HdfsError::Remote {
                class: "org.apache.hadoop.hdfs.server.namenode.SafeModeException".into(),
                message: format!("{message}. Name node is in safe mode."),
            });
        }
        Ok(())
    }

    fn cache_superuser(&self, caller: Option<&str>, operation: &str) -> Result<(), HdfsError> {
        if !crate::security::permissions_enabled() {
            return Ok(());
        }
        if crate::security::is_caller_superuser(caller, None, self.supergroup()) {
            return Ok(());
        }
        let user = caller
            .filter(|u| !u.is_empty())
            .map(str::to_string)
            .unwrap_or_else(crate::security::process_user);
        Err(access_denied(format!(
            "Access denied for user {user}. Superuser privilege is required for operation {operation}"
        )))
    }

    fn cache_caller(caller: Option<&str>) -> String {
        caller
            .filter(|u| !u.is_empty())
            .map(str::to_string)
            .unwrap_or_else(crate::client::create_owner)
    }

    fn pool_write_permission(
        &self,
        pool: &CachePool,
        caller: Option<&str>,
    ) -> Result<(), HdfsError> {
        self.pool_permission(pool, caller, 0o2, "WRITE")
    }

    fn pool_readable(&self, pool: &CachePool, caller: Option<&str>) -> bool {
        self.pool_permission(pool, caller, 0o4, "READ").is_ok()
    }

    /// FSPermissionChecker.checkPermission(CachePool, FsAction).
    fn pool_permission(
        &self,
        pool: &CachePool,
        caller: Option<&str>,
        bit: u16,
        action: &str,
    ) -> Result<(), HdfsError> {
        if !crate::security::permissions_enabled() {
            return Ok(());
        }
        if crate::security::is_caller_superuser(caller, None, self.supergroup()) {
            return Ok(());
        }
        let user = Self::cache_caller(caller);
        let groups = crate::security::cached_unix_groups(&user);
        let mode = pool.mode.unwrap_or(DEFAULT_MODE);
        let owner = pool.owner.clone().unwrap_or_default();
        let group = pool.group.clone().unwrap_or_default();
        let in_group = groups.contains(&group);
        let allowed = if user == owner {
            mode >> 6 & bit != 0
        } else if in_group {
            mode >> 3 & bit != 0
        } else {
            mode & bit != 0
        };
        if allowed {
            Ok(())
        } else {
            Err(access_denied(format!(
                "Permission denied while accessing pool {}: user {user} does not have {action} permissions.",
                pool.name
            )))
        }
    }

    fn pool_bytes_needed(&self, pool_name: &str) -> i64 {
        let ns = self.namespace();
        let mut total = 0;
        let now = now_ms();
        for directive in ns.cache_directives.values() {
            // CacheReplicationMonitor.rescanCacheDirectives skips expired directives.
            if directive.expiration.is_some_and(|e| e > 0 && e <= now) {
                continue;
            }
            if directive.pool.as_deref() == Some(pool_name) {
                // After waitForRescanIfNeeded, pool bytesNeeded is the monitor total,
                // which excludes an unfinished last block.
                total += compute_needed_listed(
                    ns,
                    &|block| self.ns.block_complete(block),
                    directive.path.as_deref().unwrap_or(""),
                    i32::from(directive.replication.unwrap_or(1)),
                );
            }
        }
        total
    }

    fn check_limit(&self, pool: &CachePool, path: &str, replication: i32) -> Result<(), HdfsError> {
        let limit = pool_limit(pool);
        if limit == LIMIT_UNLIMITED {
            return Ok(());
        }
        let (needed, _) = compute_needed(self.namespace(), path, replication);
        let pool_needed = self.pool_bytes_needed(&pool.name);
        if pool_needed + needed > limit {
            return Err(invalid(format!(
                "Caching path {path} of size {} bytes at replication {replication} would exceed pool {}'s remaining capacity of {} bytes.",
                needed / i64::from(replication),
                pool.name,
                limit - pool_needed
            )));
        }
        Ok(())
    }

    /// FSNamesystem.addCachePool. Returns the edits to log.
    pub fn add_cache_pool(
        &mut self,
        info: &PoolRequest,
        caller: Option<&str>,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("addCachePool")?;
        self.cache_superuser(caller, "addCachePool")?;
        let name = info.name.clone().unwrap_or_else(|| "null".into());
        self.cache_safemode(&format!("Cannot add cache pool{name}"))?;
        validate_pool_info(info)?;
        let pool_name = info.name.clone().unwrap_or_default();
        let user = Self::cache_caller(caller);
        if self.namespace().cache_pools.contains_key(&pool_name) {
            return Err(invalid(format!("Cache pool {pool_name} already exists.")));
        }
        let owner = info.owner.clone().unwrap_or_else(|| user.clone());
        let group = info.group.clone().unwrap_or_else(|| {
            crate::ha::lookup_unix_groups(&user)
                .first()
                .cloned()
                .unwrap_or_else(|| user.clone())
        });
        let pool = CachePool {
            name: pool_name.clone(),
            owner: Some(owner.clone()),
            group: Some(group.clone()),
            mode: Some(
                info.mode
                    .map(|m| (m as u16) & 0o1777)
                    .unwrap_or(DEFAULT_MODE),
            ),
            limit: Some(info.limit.unwrap_or(LIMIT_UNLIMITED)),
            max_relative_expiry_ms: Some(info.max_relative_expiry.unwrap_or(RELATIVE_EXPIRY_NEVER)),
            default_replication: Some(
                info.default_replication
                    .map(|r| r as u16)
                    .unwrap_or(DEFAULT_REPLICATION),
            ),
        };
        let logged = PoolRequest {
            name: Some(pool_name.clone()),
            owner: Some(owner),
            group: Some(group),
            mode: pool.mode.map(i32::from),
            limit: pool.limit,
            max_relative_expiry: pool.max_relative_expiry_ms,
            default_replication: pool.default_replication.map(u32::from),
        };
        self.namespace_mut_for_cache()
            .cache_pools
            .insert(pool_name, pool);
        // FSNDNCacheOp logs pool.getInfo(true): every field filled in.
        let mut body = Vec::new();
        write_pool_info(&mut body, &logged);
        Ok(vec![PendingEdit {
            code: OP_ADD_CACHE_POOL,
            body,
        }])
    }

    pub fn modify_cache_pool(
        &mut self,
        info: &PoolRequest,
        caller: Option<&str>,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("modifyCachePool")?;
        self.cache_superuser(caller, "modifyCachePool")?;
        let name = info.name.clone().unwrap_or_else(|| "null".into());
        self.cache_safemode(&format!("Cannot modify cache pool{name}"))?;
        validate_pool_info(info)?;
        let pool_name = info.name.clone().unwrap_or_default();
        let pool = self
            .ns
            .namespace_mut()
            .cache_pools
            .get_mut(&pool_name)
            .ok_or_else(|| invalid(format!("Cache pool {pool_name} does not exist.")))?;
        if let Some(owner) = &info.owner {
            pool.owner = Some(owner.clone());
        }
        if let Some(group) = &info.group {
            pool.group = Some(group.clone());
        }
        if let Some(mode) = info.mode {
            pool.mode = Some((mode as u16) & 0o1777);
        }
        if let Some(limit) = info.limit {
            pool.limit = Some(limit);
        }
        if let Some(repl) = info.default_replication {
            pool.default_replication = Some(repl as u16);
        }
        if let Some(max) = info.max_relative_expiry {
            pool.max_relative_expiry_ms = Some(max);
        }
        // FSNDNCacheOp logs the request as received.
        let mut body = Vec::new();
        write_pool_info(&mut body, info);
        Ok(vec![PendingEdit {
            code: OP_MODIFY_CACHE_POOL,
            body,
        }])
    }

    pub fn remove_cache_pool(
        &mut self,
        name: &str,
        caller: Option<&str>,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("removeCachePool")?;
        self.cache_superuser(caller, "removeCachePool")?;
        self.cache_safemode(&format!("Cannot modify cache pool{name}"))?;
        validate_name(Some(name))?;
        let ns = self.namespace_mut_for_cache();
        if ns.cache_pools.remove(name).is_none() {
            return Err(invalid(format!(
                "Cannot remove non-existent cache pool {name}"
            )));
        }
        ns.cache_directives
            .retain(|_, directive| directive.pool.as_deref() != Some(name));
        let mut body = Vec::new();
        put_utf8(&mut body, name);
        put_absent_rpc_ids(&mut body);
        Ok(vec![PendingEdit {
            code: OP_REMOVE_CACHE_POOL,
            body,
        }])
    }

    pub(crate) fn list_cache_pools(
        &self,
        prev: &str,
        caller: Option<&str>,
    ) -> Result<(Vec<PoolListing>, bool), HdfsError> {
        self.require_readable("listCachePools")?;
        let complete = |block: u64| self.ns.block_complete(block);
        let ns = self.namespace();
        let mut out = Vec::new();
        for (name, pool) in ns
            .cache_pools
            .range::<str, _>((std::ops::Bound::Excluded(prev), std::ops::Bound::Unbounded))
        {
            if out.len() >= LIST_POOLS_BATCH {
                return Ok((out, true));
            }
            let readable = self.pool_readable(pool, caller);
            let mut stats = PoolStats::default();
            if readable {
                for directive in ns.cache_directives.values() {
                    if directive.pool.as_deref() != Some(name.as_str()) {
                        continue;
                    }
                    if directive.expiration.is_some_and(|e| e > 0 && e <= now_ms()) {
                        continue;
                    }
                    stats.bytes_needed += compute_needed_listed(
                        ns,
                        &complete,
                        directive.path.as_deref().unwrap_or(""),
                        i32::from(directive.replication.unwrap_or(1)),
                    );
                    stats.files_needed += count_files(ns, directive.path.as_deref().unwrap_or(""));
                }
                stats.bytes_overlimit = (stats.bytes_needed - pool_limit(pool)).max(0);
            }
            out.push(PoolListing {
                name: name.clone(),
                full: readable.then(|| CachePool {
                    name: name.clone(),
                    owner: pool.owner.clone(),
                    group: pool.group.clone(),
                    mode: Some(pool.mode.unwrap_or(DEFAULT_MODE)),
                    limit: Some(pool_limit(pool)),
                    max_relative_expiry_ms: Some(pool_max_expiry(pool)),
                    default_replication: Some(
                        pool.default_replication.unwrap_or(DEFAULT_REPLICATION),
                    ),
                }),
                stats,
            });
        }
        Ok((out, false))
    }

    fn get_directive(&self, id: i64) -> Result<CacheDirective, HdfsError> {
        if id <= 0 {
            return Err(invalid("Invalid negative ID."));
        }
        self.namespace()
            .cache_directives
            .get(&id)
            .cloned()
            .ok_or_else(|| invalid(format!("No directive with ID {id} found.")))
    }

    fn pool_named(&self, name: &str) -> Result<CachePool, HdfsError> {
        self.namespace()
            .cache_pools
            .get(name)
            .cloned()
            .ok_or_else(|| invalid(format!("Unknown pool {name}")))
    }

    pub fn add_cache_directive(
        &mut self,
        info: &DirectiveRequest,
        force: bool,
        caller: Option<&str>,
    ) -> Result<(i64, Vec<PendingEdit>), HdfsError> {
        self.require_active("addCacheDirective")?;
        self.cache_safemode("Cannot add cache directive")?;
        if info.id.is_some() {
            return Err(io_error(
                "addDirective: you cannot specify an ID for this operation.",
            ));
        }
        let pool_name = validate_pool_name(info)?;
        let pool = self.pool_named(&pool_name)?;
        self.pool_write_permission(&pool, caller)?;
        let path = validate_path(info)?;
        let replication = validate_replication(info, pool_default_replication(&pool))?;
        let expiry = validate_expiry_time(info, pool_max_expiry(&pool), now_ms())?;
        if !force {
            self.check_limit(&pool, &path, replication)?;
        }
        let ns = self.namespace_mut_for_cache();
        if ns.next_directive_id >= (i64::MAX as u64) - 1 {
            return Err(io_error("No more available IDs."));
        }
        let id = ns.next_directive_id as i64;
        ns.next_directive_id += 1;
        ns.cache_directives.insert(
            id,
            CacheDirective {
                id,
                path: Some(path.clone()),
                replication: Some(replication as u16),
                pool: Some(pool_name.clone()),
                expiration: Some(expiry),
            },
        );
        // The logged effective directive: id, path, replication, pool, absolute expiry.
        let logged = DirectiveRequest {
            id: Some(id),
            path: Some(path),
            replication: Some(replication as u32),
            pool: Some(pool_name),
            expiration: Some((expiry, false)),
        };
        let mut body = Vec::new();
        write_directive_info(&mut body, &logged);
        Ok((
            id,
            vec![PendingEdit {
                code: OP_ADD_CACHE_DIRECTIVE,
                body,
            }],
        ))
    }

    pub fn modify_cache_directive(
        &mut self,
        info: &DirectiveRequest,
        force: bool,
        caller: Option<&str>,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("modifyCacheDirective")?;
        self.cache_safemode("Cannot add cache directive")?;
        let Some(id) = info.id else {
            return Err(invalid("Must supply an ID."));
        };
        let prev = self.get_directive(id)?;
        let src_pool = self.pool_named(prev.pool.as_deref().unwrap_or(""))?;
        self.pool_write_permission(&src_pool, caller)?;
        // createFromInfoAndDefaults
        let merged = DirectiveRequest {
            id: Some(id),
            path: info.path.clone().or_else(|| prev.path.clone()),
            replication: info.replication.or_else(|| prev.replication.map(u32::from)),
            pool: info.pool.clone().or_else(|| prev.pool.clone()),
            expiration: info
                .expiration
                .or_else(|| prev.expiration.map(|e| (e, false))),
        };
        let path = validate_path(&merged)?;
        let replication = validate_replication(&merged, -1)?;
        let dest_name = validate_pool_name(&merged)?;
        let dest_pool = self.pool_named(&dest_name)?;
        if src_pool.name != dest_pool.name {
            self.pool_write_permission(&dest_pool, caller)?;
            if !force {
                self.check_limit(&dest_pool, &path, replication)?;
            }
        }
        let expiry = validate_expiry_time(&merged, pool_max_expiry(&dest_pool), now_ms())?;
        self.namespace_mut_for_cache().cache_directives.insert(
            id,
            CacheDirective {
                id,
                path: Some(path),
                replication: Some(replication as u16),
                pool: Some(dest_name),
                expiration: Some(expiry),
            },
        );
        // FSNDNCacheOp logs the request as received, but the request was built by
        // PBHelperClient.convert: the path went through `new Path(...)` and
        // FSImageSerialization.writeCacheDirectiveInfo writes
        // getAbsoluteMillis(), so a relative TTL is logged as an epoch time.
        let logged = DirectiveRequest {
            id: info.id,
            path: info.path.as_deref().map(normalize_path),
            replication: info.replication,
            pool: info.pool.clone(),
            expiration: info.expiration.map(|(millis, relative)| {
                if relative {
                    (now_ms().saturating_add(millis), false)
                } else {
                    (millis, false)
                }
            }),
        };
        let mut body = Vec::new();
        write_directive_info(&mut body, &logged);
        Ok(vec![PendingEdit {
            code: OP_MODIFY_CACHE_DIRECTIVE,
            body,
        }])
    }

    pub fn remove_cache_directive(
        &mut self,
        id: i64,
        caller: Option<&str>,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("removeCacheDirective")?;
        self.cache_safemode("Cannot remove cache directives")?;
        let directive = self.get_directive(id)?;
        if let Some(pool) = directive
            .pool
            .as_deref()
            .and_then(|p| self.namespace().cache_pools.get(p))
            .cloned()
        {
            self.pool_write_permission(&pool, caller)?;
        }
        self.namespace_mut_for_cache().cache_directives.remove(&id);
        let mut body = Vec::new();
        body.extend_from_slice(&id.to_be_bytes());
        put_absent_rpc_ids(&mut body);
        Ok(vec![PendingEdit {
            code: OP_REMOVE_CACHE_DIRECTIVE,
            body,
        }])
    }

    pub(crate) fn list_cache_directives(
        &self,
        prev_id: i64,
        filter: &DirectiveRequest,
        caller: Option<&str>,
    ) -> Result<(Vec<(CacheDirective, DirectiveStats)>, bool), HdfsError> {
        self.require_readable("listCacheDirectives")?;
        let filter_path = if filter.path.is_some() {
            Some(validate_path(filter)?)
        } else {
            None
        };
        if filter.replication.is_some() {
            return Err(invalid("Filtering by replication is unsupported."));
        }
        let complete = |block: u64| self.ns.block_complete(block);
        let ns = self.namespace();
        let mut prev_id = prev_id;
        if let Some(id) = filter.id {
            if !ns.cache_directives.contains_key(&id) {
                return Err(invalid(format!("Did not find requested id {id}")));
            }
            prev_id = id - 1;
        }
        let mut out = Vec::new();
        let mut replies = 0;
        let start = prev_id.saturating_add(1);
        for (id, directive) in ns.cache_directives.range(start..) {
            if replies >= LIST_DIRECTIVES_BATCH {
                return Ok((out, true));
            }
            if let Some(wanted) = filter.id {
                if *id != wanted {
                    break;
                }
            }
            if let Some(pool) = &filter.pool {
                if directive.pool.as_deref() != Some(pool.as_str()) {
                    continue;
                }
            }
            if let Some(path) = &filter_path {
                if directive.path.as_deref() != Some(path.as_str()) {
                    continue;
                }
            }
            let readable = directive
                .pool
                .as_deref()
                .and_then(|p| ns.cache_pools.get(p))
                .map(|pool| self.pool_readable(pool, caller))
                .unwrap_or(true);
            if !readable {
                continue;
            }
            let expiry = directive.expiration.unwrap_or(0);
            let expired = expiry > 0 && expiry <= now_ms();
            let (_bytes, _files) = if expired {
                (0, 0)
            } else {
                compute_needed(
                    ns,
                    directive.path.as_deref().unwrap_or(""),
                    i32::from(directive.replication.unwrap_or(1)),
                )
            };
            out.push((
                directive.clone(),
                DirectiveStats {
                    bytes_needed: if expired {
                        0
                    } else {
                        compute_needed_listed(
                            ns,
                            &complete,
                            directive.path.as_deref().unwrap_or(""),
                            i32::from(directive.replication.unwrap_or(1)),
                        )
                    },
                    bytes_cached: 0,
                    files_needed: if expired {
                        0
                    } else {
                        count_files(ns, directive.path.as_deref().unwrap_or(""))
                    },
                    files_cached: 0,
                    // CacheDirective.toStats: hasExpired = now > expiryTime.
                    has_expired: now_ms() > expiry,
                },
            ));
            replies += 1;
        }
        Ok((out, false))
    }
}

pub fn directive_proto(directive: &CacheDirective) -> CacheDirectiveInfoProto {
    CacheDirectiveInfoProto {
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
    }
}
