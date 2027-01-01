//! Standby checkpoint.
//!
//! Read committed edits from a quorum of journal directories, or from
//! `qjournal://` over the network, and write
//! `fsimage_<txid>` beside any image already in the name directory. Journal
//! directories are not locked. The name directory's `in_use.lock` is held
//! while the image is chosen and published, so a Java NameNode or a second
//! standby cannot interleave a checksum. This does not promise an epoch, roll
//! a segment, or become active. Java stays the rollback standby.

use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use hdfs_journalnode::{inspect_journal, EditCursor, FrameMeta, JournalTail, LAYOUT_VERSION};

use crate::qtail::{self, JournalRead, QuorumUri, Tail, TcpQuorum};
use hdfs_proto::HdfsError;
use rustix::fs::{fcntl_lock, FlockOperation};

use crate::edits;
use crate::fsimage::{self, read_image};
use crate::md5::Md5;
use crate::namespace::Namespace;

/// One checkpoint attempt. `wrote` is false when the name directory already
/// holds an image at the committed txid.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checkpoint {
    pub txid: u64,
    pub image: Option<PathBuf>,
    pub wrote: bool,
}

/// Options for one checkpoint. The defaults only write a local image.
#[derive(Clone, Debug)]
pub struct CheckpointOptions {
    /// Print `txid=<n> op=<code>` for each applied edit, then one
    /// `checkpoint txid=<n> wrote=<0|1>` line, on stdout.
    pub dump_tail: bool,
    /// `http://host:port` of the active NameNode. After a new image is
    /// published, PUT it to that node's `/imagetransfer` the way
    /// `StandbyCheckpointer` does.
    pub upload_to: Option<String>,
    /// `dfs.image.transfer.timeout`. Zero leaves the connect unbounded,
    /// which is `Util.setTimeout` when the value is not positive
    /// (`Util.java` 355-358).
    pub transfer_timeout: Duration,
}

impl Default for CheckpointOptions {
    fn default() -> Self {
        Self {
            dump_tail: false,
            upload_to: None,
            transfer_timeout: IMAGE_TRANSFER_TIMEOUT_DEFAULT,
        }
    }
}

/// Tail `journals` and write one image under `name_dir/current`.
///
/// Each journal path is the directory that contains `current/`, or `current`
/// itself. A journal that cannot be read does not vote. The checkpoint txid
/// is the highest txid at least a majority have committed and stored, and
/// only when that majority agrees on the bytes.
pub fn checkpoint(journals: &[PathBuf], name_dir: &Path) -> Result<Checkpoint, HdfsError> {
    checkpoint_with(journals, name_dir, &CheckpointOptions::default())
}

/// Options for `hdfs namenode -format`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FormatOptions {
    pub cluster_id: Option<String>,
    pub force: bool,
    pub non_interactive: bool,
}

/// Identity written by `hdfs namenode -format`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FormatReport {
    pub directories: Vec<PathBuf>,
    pub namespace_id: i32,
    pub cluster_id: String,
    pub blockpool_id: String,
    pub layout_version: i32,
}

/// Parse all entries of `dfs.namenode.name.dir` (comma-separated `file:` URIs or paths).
pub fn local_name_dirs(value: &str) -> Result<Vec<PathBuf>, HdfsError> {
    let mut dirs = Vec::new();
    for entry in value.split(',') {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            continue;
        }
        let path = trimmed
            .strip_prefix("file://")
            .or_else(|| trimmed.strip_prefix("file:"))
            .unwrap_or(trimmed);
        if path.is_empty() {
            return Err(HdfsError::InvalidArgument(
                "dfs.namenode.name.dir has an empty path".into(),
            ));
        }
        dirs.push(PathBuf::from(path));
    }
    if dirs.is_empty() {
        return Err(HdfsError::InvalidArgument(
            "dfs.namenode.name.dir is empty".into(),
        ));
    }
    Ok(dirs)
}

/// Format one or more NameNode storage directories with Hadoop 3.5.0
/// `current/VERSION` (`layoutVersion=-67`), `current/seen_txid`,
/// `current/fsimage_0000000000000000000`, and its `.md5` sidecar.
///
/// Refuses to overwrite an existing formatted directory unless `opts.force` is
/// true.
pub fn format_name_dirs(dirs: &[PathBuf], opts: &FormatOptions) -> Result<FormatReport, HdfsError> {
    if dirs.is_empty() {
        return Err(HdfsError::InvalidArgument(
            "no name directory configured".into(),
        ));
    }
    if !opts.force {
        for dir in dirs {
            let version = dir.join("current").join("VERSION");
            if version.exists() {
                return Err(HdfsError::AlreadyExists(format!(
                    "Storage directory {} is already formatted (pass -force to re-format)",
                    dir.display()
                )));
            }
        }
    }
    let now_nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let now_ms = (now_nanos / 1_000_000) as u64;
    let pid = u128::from(std::process::id());
    let mixed = now_nanos ^ (pid.rotate_left(32)) ^ 0x9e37_79b9_7f4a_7c15;
    let namespace_id = ((mixed as u32) & 0x7fff_ffff).max(1) as i32;
    let cluster_id = match opts.cluster_id.as_deref().map(str::trim) {
        Some(cid) if !cid.is_empty() => cid.to_string(),
        _ => format!("CID-{:016x}-{:016x}", (mixed >> 64) as u64, mixed as u64),
    };
    let blockpool_id = format!("BP-{namespace_id}-127.0.0.1-{now_ms}");
    let version_text = format!(
        "#Formatted by hdfs-rs
namespaceID={namespace_id}
clusterID={cluster_id}
cTime=0
storageType=NAME_NODE
blockpoolID={blockpool_id}
layoutVersion={LAYOUT_VERSION}
"
    );
    let namespace = crate::namespace::Namespace::fresh(namespace_id);

    for dir in dirs {
        let current = dir.join("current");
        if opts.force && current.exists() {
            fs::remove_dir_all(&current).map_err(|err| {
                HdfsError::Protocol(format!("remove {}: {err}", current.display()))
            })?;
        }
        fs::create_dir_all(&current)
            .map_err(|err| HdfsError::Protocol(format!("mkdir {}: {err}", current.display())))?;
        fs::write(current.join("VERSION"), &version_text)
            .map_err(|err| HdfsError::Protocol(format!("write VERSION: {err}")))?;
        fs::write(
            current.join("seen_txid"),
            "0
",
        )
        .map_err(|err| HdfsError::Protocol(format!("write seen_txid: {err}")))?;
        let image = current.join("fsimage_0000000000000000000");
        let mut file = File::create(&image)
            .map_err(|err| HdfsError::Protocol(format!("create {}: {err}", image.display())))?;
        crate::fsimage::write_image(&namespace, &mut file)?;
        file.sync_all()
            .map_err(|err| HdfsError::Protocol(format!("sync {}: {err}", image.display())))?;
        drop(file);
        let bytes = fs::read(&image)
            .map_err(|err| HdfsError::Protocol(format!("read {}: {err}", image.display())))?;
        let mut hasher = crate::md5::Md5::new();
        hasher.update(&bytes);
        let digest = crate::md5::hex(&hasher.finish());
        fs::write(
            current.join("fsimage_0000000000000000000.md5"),
            format!(
                "{digest} *fsimage_0000000000000000000
"
            ),
        )
        .map_err(|err| HdfsError::Protocol(format!("write fsimage md5: {err}")))?;
    }

    Ok(FormatReport {
        directories: dirs.to_vec(),
        namespace_id,
        cluster_id,
        blockpool_id,
        layout_version: LAYOUT_VERSION,
    })
}

/// Write a fresh `fsimage_0` and `VERSION` for namespace 7, cluster `CID-tail-ha`.
pub fn write_fresh_name_dir(name_dir: &Path) -> Result<(), HdfsError> {
    let current = name_dir.join("current");
    fs::create_dir_all(&current).map_err(|err| HdfsError::Protocol(err.to_string()))?;
    fs::write(
        current.join("VERSION"),
        "namespaceID=7\nclusterID=CID-tail-ha\ncTime=0\nlayoutVersion=-67\nblockpoolID=BP-7\nstorageType=NAME_NODE\n",
    )
    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let namespace = crate::namespace::Namespace::fresh(7);
    let image = current.join("fsimage_0000000000000000000");
    let mut file = File::create(&image).map_err(|err| HdfsError::Protocol(err.to_string()))?;
    crate::fsimage::write_image(&namespace, &mut file)?;
    file.sync_all()
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    drop(file);
    let bytes = fs::read(&image).map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let mut hasher = crate::md5::Md5::new();
    hasher.update(&bytes);
    let digest = crate::md5::hex(&hasher.finish());
    fs::write(
        current.join("fsimage_0000000000000000000.md5"),
        format!("{digest} *fsimage_0000000000000000000\n"),
    )
    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(())
}

/// [`checkpoint`] for `dfs.namenode.shared.edits.dir` when it is `qjournal://`.
///
/// The journals are read over the network. No write RPC is sent.
pub fn checkpoint_qjournal(
    shared_edits: &str,
    name_dir: &Path,
    in_progress: bool,
    opts: &CheckpointOptions,
) -> Result<Checkpoint, HdfsError> {
    let uri = qtail::parse_quorum(shared_edits)?;
    let mut io = TcpQuorum::new(&uri);
    checkpoint_qjournal_io(&uri, name_dir, in_progress, opts, &mut io)
}

fn checkpoint_qjournal_io<R: JournalRead>(
    uri: &QuorumUri,
    name_dir: &Path,
    in_progress: bool,
    opts: &CheckpointOptions,
    io: &mut R,
) -> Result<Checkpoint, HdfsError> {
    let current = name_dir.join("current");
    let version = fs::read_to_string(current.join("VERSION"))
        .map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    let namespace_id = property(&version, "namespaceID")
        .unwrap_or("")
        .parse::<i32>()
        .map_err(|_| HdfsError::Protocol("VERSION namespaceID is not an int".into()))?;
    let cluster_id = property(&version, "clusterID").unwrap_or("").to_string();
    let identity = Identity {
        namespace_id,
        cluster_id,
    };
    let _lock = NameLock::acquire(name_dir)?;
    require_version(&current, &identity)?;
    let storage = storage_info_string(&version)?;
    let existing = newest_image(&current, namespace_id)?;
    let since = existing
        .txid
        .checked_add(1)
        .ok_or_else(|| HdfsError::Protocol("image txid has no successor".into()))?;
    let tail = qtail::select_input_streams(uri, since, &storage, in_progress, io)?;
    if tail.limit <= existing.txid || tail.segments.is_empty() {
        if opts.dump_tail {
            println!("checkpoint txid={} wrote=0", existing.txid);
        }
        return Ok(Checkpoint {
            txid: existing.txid,
            image: Some(existing.path),
            wrote: false,
        });
    }
    let mut namespace = existing.namespace;
    apply_remote(&tail, existing.txid, &mut namespace, opts.dump_tail)?;
    namespace.txid = tail.limit;
    let image = publish(&current, &namespace, tail.limit)?;
    if let Some(target) = &opts.upload_to {
        upload_image(target, &current, &image, tail.limit, opts.transfer_timeout)?;
    }
    if opts.dump_tail {
        println!("checkpoint txid={} wrote=1", tail.limit);
    }
    Ok(Checkpoint {
        txid: tail.limit,
        image: Some(image),
        wrote: true,
    })
}

fn apply_remote(
    tail: &Tail,
    from: u64,
    namespace: &mut Namespace,
    dump_tail: bool,
) -> Result<(), HdfsError> {
    let tmp = std::env::temp_dir().join(format!("hdfs-qtail-{}-{}", std::process::id(), from));
    let _ = fs::remove_dir_all(&tmp);
    let current = tmp.join("current");
    fs::create_dir_all(&current).map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    for segment in &tail.segments {
        let file_name = format!("edits_{:019}-{:019}", segment.start, segment.end);
        fs::write(current.join(file_name), &segment.bytes)
            .map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    }
    let result = apply_remote_cursor(&current, from, tail.limit, namespace, dump_tail);
    let _ = fs::remove_dir_all(&tmp);
    result
}

fn apply_remote_cursor(
    current: &Path,
    from: u64,
    limit: u64,
    namespace: &mut Namespace,
    dump_tail: bool,
) -> Result<(), HdfsError> {
    let mut cursor = EditCursor::open(current)?;
    let mut expect = from
        .checked_add(1)
        .ok_or_else(|| HdfsError::Protocol("image txid has no successor".into()))?;
    while expect <= limit {
        let Some(meta) = cursor.next_meta()? else {
            return Err(HdfsError::Protocol(format!(
                "journal ended before txid {expect}"
            )));
        };
        if meta.txid <= from {
            continue;
        }
        if meta.txid != expect {
            return Err(HdfsError::Protocol(format!(
                "journal txid {} does not follow {}",
                meta.txid,
                expect.saturating_sub(1)
            )));
        }
        let frame = cursor.load_at(meta)?;
        edits::apply(namespace, frame.code, &frame.body)?;
        if dump_tail {
            println!("txid={expect} op={}", frame.code);
        }
        expect += 1;
    }
    Ok(())
}

/// [`checkpoint`] with a tail dump and an upload to the active.
pub fn checkpoint_with(
    journals: &[PathBuf],
    name_dir: &Path,
    opts: &CheckpointOptions,
) -> Result<Checkpoint, HdfsError> {
    if journals.is_empty() {
        return Err(HdfsError::InvalidArgument(
            "a standby needs at least one journal directory".into(),
        ));
    }
    let majority = journals.len() / 2 + 1;
    reject_duplicate_journals(journals)?;
    let mut tails = Vec::new();
    for journal in journals {
        match inspect_journal(journal) {
            Ok(tail) => tails.push(tail),
            Err(err) => {
                tracing::warn!(
                    journal = %journal.display(),
                    error = %err,
                    "journal is not voting"
                );
            }
        }
    }
    let identity = same_identity(&tails)?;
    let voters: Vec<&JournalTail> = tails.iter().filter(|tail| !tail.out_of_sync).collect();
    if voters.len() < majority {
        return Err(HdfsError::Protocol(format!(
            "{majority} journals are required and {} can vote",
            voters.len()
        )));
    }
    let safe = safe_txid(&voters, majority);
    let _lock = NameLock::acquire(name_dir)?;
    let current = name_dir.join("current");
    require_version(&current, &identity)?;
    let existing = newest_image(&current, identity.namespace_id)?;
    if existing.txid > safe {
        return Err(HdfsError::Protocol(format!(
            "name directory image {} is ahead of committed txid {safe}",
            existing.txid
        )));
    }
    if existing.txid == safe {
        if opts.dump_tail {
            println!("checkpoint txid={safe} wrote=0");
        }
        return Ok(Checkpoint {
            txid: safe,
            image: Some(existing.path),
            wrote: false,
        });
    }
    let mut namespace = existing.namespace;
    let from = namespace.txid;
    apply_edits(
        &voters,
        majority,
        from,
        safe,
        &mut namespace,
        opts.dump_tail,
    )?;
    namespace.txid = safe;
    let image = publish(&current, &namespace, safe)?;
    if let Some(target) = &opts.upload_to {
        upload_image(target, &current, &image, safe, opts.transfer_timeout)?;
    }
    if opts.dump_tail {
        println!("checkpoint txid={safe} wrote=1");
    }
    Ok(Checkpoint {
        txid: safe,
        image: Some(image),
        wrote: true,
    })
}

/// `dfs.namenode.name.dir` may be a comma-separated list of `file:` URIs.
pub fn local_name_dir(value: &str) -> Result<PathBuf, HdfsError> {
    let first = value.split(',').next().unwrap_or(value).trim();
    if first.is_empty() {
        return Err(HdfsError::InvalidArgument(
            "dfs.namenode.name.dir is empty".into(),
        ));
    }
    let path = first
        .strip_prefix("file://")
        .or_else(|| first.strip_prefix("file:"))
        .unwrap_or(first);
    if path.is_empty() {
        return Err(HdfsError::InvalidArgument(
            "dfs.namenode.name.dir has no path".into(),
        ));
    }
    Ok(PathBuf::from(path))
}

struct Identity {
    namespace_id: i32,
    cluster_id: String,
}

fn same_identity(tails: &[JournalTail]) -> Result<Identity, HdfsError> {
    let Some(first) = tails.first() else {
        return Err(HdfsError::Protocol("no journal could be read".into()));
    };
    if first.layout_version != LAYOUT_VERSION {
        return Err(HdfsError::Protocol(format!(
            "journal layout is {}, standby writes {}",
            first.layout_version, LAYOUT_VERSION
        )));
    }
    for tail in tails.iter().skip(1) {
        if tail.namespace_id != first.namespace_id || tail.cluster_id != first.cluster_id {
            return Err(HdfsError::Protocol(format!(
                "journal {} namespace {} cluster {} does not match {} {}",
                tail.current.display(),
                tail.namespace_id,
                tail.cluster_id,
                first.namespace_id,
                first.cluster_id
            )));
        }
        if tail.layout_version != first.layout_version {
            return Err(HdfsError::Protocol(
                "journals do not share a layout version".into(),
            ));
        }
    }
    Ok(Identity {
        namespace_id: first.namespace_id,
        cluster_id: first.cluster_id.clone(),
    })
}

fn safe_txid(voters: &[&JournalTail], majority: usize) -> u64 {
    let mut committed: Vec<u64> = voters.iter().map(|tail| tail.committed_txid).collect();
    committed.sort_unstable_by(|left, right| right.cmp(left));
    committed.get(majority - 1).copied().unwrap_or(0)
}

/// Apply committed edits through `tip`. A short quorum is an error. This is
/// `EditLogTailer.catchupDuringFailover` for local journal directories:
/// finalized streams only, no in-progress tail.
pub(crate) fn catch_up_local(
    namespace: &mut crate::namespace::Namespace,
    journals: &[PathBuf],
    tip: u64,
) -> Result<u64, HdfsError> {
    if namespace.txid >= tip {
        return Ok(namespace.txid);
    }
    if journals.is_empty() {
        return Err(HdfsError::Protocol(
            "catch-up has no journals; need a quorum".into(),
        ));
    }
    let majority = journals.len() / 2 + 1;
    let mut tails = Vec::new();
    for journal in journals {
        match inspect_journal(journal) {
            Ok(tail) => tails.push(tail),
            Err(err) => {
                tracing::warn!(
                    journal = %journal.display(),
                    error = %err,
                    "journal is not voting for catch-up"
                );
            }
        }
    }
    let voters: Vec<&JournalTail> = tails.iter().filter(|tail| !tail.out_of_sync).collect();
    if voters.len() < majority {
        return Err(HdfsError::Protocol(format!(
            "catch-up has {} of {} journals; need {majority}",
            voters.len(),
            journals.len()
        )));
    }
    let safe = safe_txid(&voters, majority);
    if safe > namespace.txid {
        apply_edits(&voters, majority, namespace.txid, safe, namespace, false)?;
        namespace.txid = safe;
    }
    if namespace.txid < tip {
        return Err(HdfsError::Protocol(format!(
            "catch-up reached txid {}, recovered tip is {tip}",
            namespace.txid
        )));
    }
    Ok(namespace.txid)
}

fn apply_edits(
    voters: &[&JournalTail],
    majority: usize,
    from: u64,
    safe: u64,
    namespace: &mut Namespace,
    dump_tail: bool,
) -> Result<(), HdfsError> {
    let mut cursors = Vec::new();
    for tail in voters {
        if tail.committed_txid >= safe {
            cursors.push(EditCursor::open(&tail.current)?);
        }
    }
    if cursors.len() < majority {
        return Err(HdfsError::Protocol(
            "committed txid is not stored by a majority".into(),
        ));
    }
    let mut expect = from
        .checked_add(1)
        .ok_or_else(|| HdfsError::Protocol("image txid has no successor".into()))?;
    while expect <= safe {
        let mut metas = Vec::with_capacity(cursors.len());
        for cursor in &mut cursors {
            let meta = next_after(cursor, from)?;
            if meta.txid != expect {
                return Err(HdfsError::Protocol(format!(
                    "journal txid {} does not follow {}",
                    meta.txid,
                    expect.saturating_sub(1)
                )));
            }
            metas.push(meta);
        }
        let group = crc_shortlist(&metas, majority)?;
        let code = apply_matching_body(&mut cursors, &metas, &group, majority, namespace)?;
        if dump_tail {
            println!("txid={expect} op={code}");
        }
        expect += 1;
    }
    Ok(())
}

fn apply_matching_body(
    cursors: &mut [EditCursor],
    metas: &[FrameMeta],
    group: &[usize],
    majority: usize,
    namespace: &mut Namespace,
) -> Result<u8, HdfsError> {
    for &candidate in group {
        let frame = cursors[candidate].load_at(metas[candidate])?;
        let mut agree = 1usize;
        for &other in group {
            if other == candidate {
                continue;
            }
            if cursors[other].matches(metas[other], &frame.body)? {
                agree += 1;
            }
        }
        if agree >= majority {
            edits::apply(namespace, frame.code, &frame.body)?;
            return Ok(frame.code);
        }
    }
    Err(HdfsError::Protocol(
        "journal quorum does not agree on the edit bytes".into(),
    ))
}

fn crc_shortlist(metas: &[FrameMeta], majority: usize) -> Result<Vec<usize>, HdfsError> {
    let mut best_count = 0usize;
    let mut best_code = 0u8;
    let mut best_crc = 0u32;
    for meta in metas {
        let count = metas
            .iter()
            .filter(|other| other.code == meta.code && other.logical_crc == meta.logical_crc)
            .count();
        if count > best_count {
            best_count = count;
            best_code = meta.code;
            best_crc = meta.logical_crc;
        }
    }
    if best_count < majority {
        return Err(HdfsError::Protocol(
            "journal quorum does not agree on an edit".into(),
        ));
    }
    Ok(metas
        .iter()
        .enumerate()
        .filter(|(_, meta)| meta.code == best_code && meta.logical_crc == best_crc)
        .map(|(index, _)| index)
        .collect())
}

fn next_after(cursor: &mut EditCursor, from: u64) -> Result<FrameMeta, HdfsError> {
    loop {
        let Some(meta) = cursor.next_meta()? else {
            return Err(HdfsError::Protocol(
                "journal ended before the committed txid".into(),
            ));
        };
        if meta.txid > from {
            return Ok(meta);
        }
    }
}

struct StoredImage {
    txid: u64,
    path: PathBuf,
    namespace: Namespace,
}

/// Load the newest fsimage and apply committed local journal edits after it.
/// The served NameNode starts from this namespace.
/// Identity from `current/VERSION`, the source `versionRequest` returns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServedIdentity {
    pub namespace_id: i32,
    pub cluster_id: String,
    pub ctime: i64,
    pub layout_version: i32,
    pub block_pool: String,
}

pub fn load_namespace_for_serve(
    name_dir: &Path,
    journals: &[PathBuf],
) -> Result<(Namespace, u64, ServedIdentity), HdfsError> {
    let current = name_dir.join("current");
    let version = fs::read_to_string(current.join("VERSION"))
        .map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    let namespace_id = property(&version, "namespaceID")
        .unwrap_or("")
        .parse::<i32>()
        .map_err(|_| HdfsError::Protocol("VERSION namespaceID is not an int".into()))?;
    let _storage = storage_info_string(&version)?;
    let cluster_id = property(&version, "clusterID")
        .ok_or_else(|| HdfsError::Protocol("VERSION has no clusterID".into()))?
        .to_string();
    let ctime = property(&version, "cTime")
        .unwrap_or("0")
        .parse::<i64>()
        .map_err(|_| HdfsError::Protocol("VERSION cTime is not a long".into()))?;
    let layout_version = property(&version, "layoutVersion")
        .unwrap_or("-67")
        .parse::<i32>()
        .map_err(|_| HdfsError::Protocol("VERSION layoutVersion is not an int".into()))?;
    let pool = property(&version, "blockpoolID").unwrap_or("").to_string();
    let mut image = newest_image(&current, namespace_id)?;
    let mut txid = image.txid;
    if !journals.is_empty() {
        let majority = journals.len() / 2 + 1;
        let mut tails = Vec::new();
        for journal in journals {
            if let Ok(tail) = inspect_journal(journal) {
                tails.push(tail);
            }
        }
        let voters: Vec<&JournalTail> = tails.iter().filter(|tail| !tail.out_of_sync).collect();
        if voters.len() >= majority {
            let safe = safe_txid(&voters, majority);
            if safe > txid {
                apply_edits(&voters, majority, txid, safe, &mut image.namespace, false)?;
                image.namespace.txid = safe;
                txid = safe;
            }
        }
    }
    let pool = if pool.is_empty() {
        format!("BP-{namespace_id}")
    } else {
        pool
    };
    Ok((
        image.namespace,
        txid,
        ServedIdentity {
            namespace_id,
            cluster_id,
            ctime,
            layout_version,
            block_pool: pool,
        },
    ))
}

fn newest_image(current: &Path, namespace_id: i32) -> Result<StoredImage, HdfsError> {
    if !current.is_dir() {
        return Err(HdfsError::Protocol(format!(
            "{} has no base fsimage",
            current.display()
        )));
    }
    let mut best: Option<(u64, PathBuf)> = None;
    for entry in fs::read_dir(current).map_err(|err| HdfsError::Protocol(format!("{err}")))? {
        let entry = entry.map_err(|err| HdfsError::Protocol(format!("{err}")))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(txid) = image_txid(name) else {
            continue;
        };
        if best.as_ref().is_some_and(|(have, _)| *have >= txid) {
            continue;
        }
        best = Some((txid, entry.path()));
    }
    let Some((txid, path)) = best else {
        return Err(HdfsError::Protocol(format!(
            "{} has no base fsimage",
            current.display()
        )));
    };
    recover_saved_namespace_checksum(&path)?;
    let namespace = read_image(&path)?;
    if namespace.txid != txid {
        return Err(HdfsError::Protocol(format!(
            "{} is named for txid {txid} but stores {}",
            path.display(),
            namespace.txid
        )));
    }
    if namespace.namespace_id != namespace_id {
        return Err(HdfsError::Protocol(format!(
            "image namespace {} does not match journal {namespace_id}",
            namespace.namespace_id
        )));
    }
    Ok(StoredImage {
        txid,
        path,
        namespace,
    })
}

fn image_txid(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("fsimage_")?;
    if rest.len() != 19 || !rest.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    rest.parse().ok()
}

fn verify_md5(image: &Path) -> Result<(), HdfsError> {
    let name = image
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| HdfsError::Protocol(format!("{} has no file name", image.display())))?;
    let md5_path = image.with_file_name(format!("{name}.md5"));
    if !md5_path.is_file() {
        return Err(HdfsError::Protocol(format!(
            "{} has no Hadoop md5 sidecar",
            image.display()
        )));
    }
    let text =
        fs::read_to_string(&md5_path).map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    let line = text.lines().next().unwrap_or("");
    let stored = hadoop_md5_line(line, name)?;
    let actual = hash_file(image)?;
    if stored != actual {
        return Err(HdfsError::Protocol(format!(
            "{} md5 is {stored}, file is {actual}",
            image.display()
        )));
    }
    Ok(())
}

/// Finish publishing a manual save interrupted between its image and checksum
/// renames. Only restore a pending checksum that matches the published image;
/// otherwise preserve the original error and refuse to load.
pub(crate) fn recover_saved_namespace_checksum(image: &Path) -> Result<(), HdfsError> {
    let original = match verify_md5(image) {
        Ok(()) => return Ok(()),
        Err(err) => err,
    };
    let Some(name) = image.file_name().and_then(|name| name.to_str()) else {
        return Err(original);
    };
    let pending = image.with_file_name(format!("{name}.save.md5.tmp"));
    let Ok(text) = fs::read_to_string(&pending) else {
        return Err(original);
    };
    let line = text.lines().next().unwrap_or("");
    let Ok(stored) = hadoop_md5_line(line, name) else {
        return Err(original);
    };
    if stored != hash_file(image)? {
        return Err(original);
    }
    let io = |err: std::io::Error| {
        HdfsError::Protocol(format!(
            "recover fsimage md5 for {}: {err}",
            image.display()
        ))
    };
    // The temporary checksum was synced before the image was published.
    File::open(&pending)
        .and_then(|file| file.sync_all())
        .map_err(io)?;
    fs::rename(&pending, image.with_file_name(format!("{name}.md5"))).map_err(io)?;
    if let Some(parent) = image.parent() {
        sync_dir(parent)?;
    }
    tracing::warn!(image = %image.display(), "recovered checksum of an interrupted namespace save");
    Ok(())
}

/// `MD5FileUtils` accepts `([0-9a-f]{32}) [ \\*](.+)` and the saved line names
/// the image file. A bare digest is not a sidecar Java will load.
fn hadoop_md5_line<'a>(line: &'a str, file_name: &str) -> Result<&'a str, HdfsError> {
    let bytes = line.as_bytes();
    if bytes.len() < 35
        || !bytes[..32]
            .iter()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        || bytes[32] != b' '
        || (bytes[33] != b'*' && bytes[33] != b' ')
        || &line[34..] != file_name
    {
        return Err(HdfsError::Protocol(format!(
            "md5 sidecar for {file_name} is not in Hadoop's md5sum form"
        )));
    }
    Ok(&line[..32])
}

fn publish(current: &Path, namespace: &Namespace, txid: u64) -> Result<PathBuf, HdfsError> {
    let name = format!("fsimage_{txid:019}");
    let image = current.join(&name);
    let md5_path = current.join(format!("{name}.md5"));
    if image.exists() || md5_path.exists() {
        if image.is_file() && md5_path.is_file() {
            verify_md5(&image)?;
            return Ok(image);
        }
        return Err(HdfsError::Protocol(format!(
            "{} already has an incomplete checkpoint pair",
            image.display()
        )));
    }
    let image_tmp = exclusive_temp(current, &name)?;
    let md5_tmp = exclusive_temp(current, &format!("{name}.md5"))?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&image_tmp)
        .map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    let wrote = (|| {
        fsimage::write_image(namespace, &mut file)?;
        file.sync_all()
            .map_err(|err| HdfsError::Protocol(format!("fsimage: {err}")))?;
        drop(file);
        let digest = hash_file(&image_tmp)?;
        let md5_body = format!("{digest} *{name}\n");
        let mut sidecar = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&md5_tmp)
            .map_err(|err| HdfsError::Protocol(format!("{err}")))?;
        sidecar
            .write_all(md5_body.as_bytes())
            .map_err(|err| HdfsError::Protocol(format!("{err}")))?;
        sidecar
            .sync_all()
            .map_err(|err| HdfsError::Protocol(format!("{err}")))?;
        drop(sidecar);
        if image.exists() || md5_path.exists() {
            return Err(HdfsError::Protocol(format!(
                "{} appeared while the checkpoint was written",
                image.display()
            )));
        }
        fs::hard_link(&image_tmp, &image).map_err(|err| {
            HdfsError::Protocol(format!(
                "linking {} to {}: {err}",
                image_tmp.display(),
                image.display()
            ))
        })?;
        if let Err(err) = fs::hard_link(&md5_tmp, &md5_path) {
            let _ = fs::remove_file(&image);
            return Err(HdfsError::Protocol(format!(
                "linking {} to {}: {err}",
                md5_tmp.display(),
                md5_path.display()
            )));
        }
        Ok(())
    })();
    let _ = fs::remove_file(&image_tmp);
    let _ = fs::remove_file(&md5_tmp);
    wrote?;
    sync_dir(current)?;
    Ok(image)
}

fn exclusive_temp(dir: &Path, stem: &str) -> Result<PathBuf, HdfsError> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let path = dir.join(format!(".{stem}.{}.{nanos}.tmp", std::process::id()));
    if path.exists() {
        return Err(HdfsError::Protocol(format!(
            "{} already exists",
            path.display()
        )));
    }
    Ok(path)
}

fn require_version(current: &Path, identity: &Identity) -> Result<(), HdfsError> {
    let path = current.join("VERSION");
    if path.is_file() {
        let text =
            fs::read_to_string(&path).map_err(|err| HdfsError::Protocol(format!("{err}")))?;
        let storage_type = property(&text, "storageType").unwrap_or_default();
        if storage_type != "NAME_NODE" {
            return Err(HdfsError::Protocol(format!(
                "{} storageType is {storage_type}",
                path.display()
            )));
        }
        let layout = property(&text, "layoutVersion")
            .unwrap_or("")
            .parse::<i32>()
            .map_err(|_| HdfsError::Protocol("VERSION layoutVersion is not an int".into()))?;
        if layout != LAYOUT_VERSION {
            return Err(HdfsError::Protocol(format!(
                "name directory layout is {layout}, standby writes {LAYOUT_VERSION}"
            )));
        }
        let namespace_id = property(&text, "namespaceID")
            .unwrap_or("")
            .parse::<i32>()
            .map_err(|_| HdfsError::Protocol("VERSION namespaceID is not an int".into()))?;
        let cluster_id = property(&text, "clusterID").unwrap_or("");
        if namespace_id != identity.namespace_id || cluster_id != identity.cluster_id {
            return Err(HdfsError::Protocol(format!(
                "name directory is namespace {namespace_id} cluster {cluster_id}"
            )));
        }
        let block_pool = property(&text, "blockpoolID").unwrap_or("");
        if block_pool.is_empty() {
            return Err(HdfsError::Protocol(format!(
                "{} has no blockpoolID",
                path.display()
            )));
        }
        return Ok(());
    }
    Err(HdfsError::Protocol(format!(
        "{} is missing; a checkpoint requires the NameNode VERSION and a base fsimage",
        path.display()
    )))
}

fn property<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    text.lines().rev().find_map(|line| {
        let line = line.trim();
        let (name, value) = line.split_once('=')?;
        if name.trim() == key {
            Some(value.trim())
        } else {
            None
        }
    })
}

fn reject_duplicate_journals(journals: &[PathBuf]) -> Result<(), HdfsError> {
    let mut seen = HashSet::new();
    for journal in journals {
        let Some(key) = journal_identity(journal)? else {
            continue;
        };
        if !seen.insert(key) {
            return Err(HdfsError::Protocol(format!(
                "{} is the same journal as another --journal argument",
                journal.display()
            )));
        }
    }
    Ok(())
}

fn journal_identity(dir: &Path) -> Result<Option<(u64, u64)>, HdfsError> {
    let current = if dir.join("current").join("VERSION").is_file() {
        dir.join("current")
    } else if dir.join("VERSION").is_file() {
        dir.to_path_buf()
    } else {
        return Ok(None);
    };
    let canon = fs::canonicalize(&current)
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", current.display())))?;
    let meta = fs::metadata(&canon).map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    Ok(Some((meta.dev(), meta.ino())))
}

struct NameLock {
    file: File,
}

impl Drop for NameLock {
    fn drop(&mut self) {
        let _ = self.file.metadata();
    }
}

impl NameLock {
    fn acquire(name_dir: &Path) -> Result<Self, HdfsError> {
        let path = name_dir.join("in_use.lock");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(&path)
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", path.display())))?;
        match fcntl_lock(&file, FlockOperation::NonBlockingLockExclusive) {
            Ok(()) => Ok(Self { file }),
            Err(err) => {
                let io = std::io::Error::from(err);
                if io.kind() == std::io::ErrorKind::WouldBlock
                    || io.kind() == std::io::ErrorKind::PermissionDenied
                {
                    Err(HdfsError::Protocol(format!(
                        "{} is locked by another NameNode",
                        path.display()
                    )))
                } else {
                    Err(HdfsError::Protocol(format!(
                        "cannot lock {}: {io}",
                        path.display()
                    )))
                }
            }
        }
    }
}

fn hash_file(path: &Path) -> Result<String, HdfsError> {
    let mut file = File::open(path).map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    let mut hasher = Md5::new();
    let mut buf = [0u8; 8192];
    loop {
        let got = file
            .read(&mut buf)
            .map_err(|err| HdfsError::Protocol(format!("{err}")))?;
        if got == 0 {
            break;
        }
        hasher.update(&buf[..got]);
    }
    Ok(crate::md5::hex(&hasher.finish()))
}

fn sync_dir(path: &Path) -> Result<(), HdfsError> {
    let dir = File::open(path).map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    dir.sync_all()
        .map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    Ok(())
}

/// `TransferFsImage.TransferResult` (`TransferFsImage.java` 73-95).
/// 409 and 417 are not failures (`uploadImageFromStorage` 250-256).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UploadResult {
    Success,
    /// HTTP 409, the active already has this txid or a newer one.
    OldTransaction,
    /// HTTP 417, the peer is not the active NameNode.
    NotActive,
}

/// `dfs.image.transfer.timeout` default, 60 seconds (`DFSConfigKeys.java`).
const IMAGE_TRANSFER_TIMEOUT_DEFAULT: Duration = Duration::from_millis(60_000);
/// `dfs.image.transfer.chunksize` default (`TransferFsImage.java` 297-305).
const IMAGE_TRANSFER_CHUNK: u64 = 64 * 1024;

/// `Configuration.getInt("dfs.image.transfer.timeout")`.
/// A missing key is 60 seconds. A non-positive value is a zero duration,
/// and `Util.setTimeout` then does not set a connect timeout
/// (`Util.java` 355-358).
pub fn image_transfer_timeout(
    extra: &std::collections::BTreeMap<String, String>,
) -> Result<Duration, HdfsError> {
    let Some(text) = extra.get("dfs.image.transfer.timeout") else {
        return Ok(IMAGE_TRANSFER_TIMEOUT_DEFAULT);
    };
    let ms: i32 = text.trim().parse().map_err(|_| {
        HdfsError::InvalidArgument(format!(
            "dfs.image.transfer.timeout {text:?} is not an integer number of milliseconds"
        ))
    })?;
    if ms <= 0 {
        Ok(Duration::ZERO)
    } else {
        Ok(Duration::from_millis(u64::try_from(ms).unwrap_or(u64::MAX)))
    }
}

/// PUT `image` to the active NameNode the way `TransferFsImage.uploadImage` does.
///
/// The query is `txid`, `storageInfo` (`layout:namespace:cTime:cluster`),
/// `File-Length`, and `imageFile=IMAGE`. `storageInfo` comes from this name
/// directory's `VERSION`, which bootstrap copies from the active. The body is
/// the image, written in chunks (`TransferFsImage.java` 297-314, 332-346).
/// An image larger than the chunk size uses chunked encoding so the file is
/// not held in memory. `X-MD5-Digest` is the hex digest in the `.md5` sidecar.
/// `timeout` is `dfs.image.transfer.timeout`: it bounds the connect and the
/// read (`Util.java` 355-358).
pub(crate) fn upload_image(
    target: &str,
    current: &Path,
    image: &Path,
    txid: u64,
    timeout: Duration,
) -> Result<UploadResult, HdfsError> {
    let (host, port) = parse_http_host(target)?;
    let version = fs::read_to_string(current.join("VERSION"))
        .map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    let storage = storage_info_string(&version)?;
    let len = image
        .metadata()
        .map_err(|err| HdfsError::Protocol(format!("{err}")))?
        .len();
    let digest = hash_file(image)?;
    let query = image_put_query(&storage, txid, len);
    let chunked = len > IMAGE_TRANSFER_CHUNK;
    let head = upload_head(&host, port, &query, len, &digest, chunked);
    let mut stream = connect_peer(&host, port, timeout)?;
    if !timeout.is_zero() {
        stream
            .set_read_timeout(Some(timeout))
            .map_err(|err| HdfsError::Protocol(format!("upload timeout: {err}")))?;
        stream
            .set_write_timeout(Some(timeout))
            .map_err(|err| HdfsError::Protocol(format!("upload timeout: {err}")))?;
    }
    stream
        .write_all(head.as_bytes())
        .map_err(|err| HdfsError::Protocol(format!("upload to {host}:{port}: {err}")))?;
    let mut file = File::open(image).map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    write_image(
        &mut stream,
        &mut file,
        len,
        IMAGE_TRANSFER_CHUNK,
        &host,
        port,
    )?;
    stream
        .flush()
        .map_err(|err| HdfsError::Protocol(format!("upload to {host}:{port}: {err}")))?;
    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .map_err(|err| HdfsError::Protocol(format!("upload response: {err}")))?;
    let text = String::from_utf8_lossy(&response);
    let status = http_status(&text).ok_or_else(|| {
        HdfsError::Protocol(format!(
            "upload to {host}:{port} returned no status: {}",
            text.chars().take(200).collect::<String>()
        ))
    })?;
    classify_upload(status, &host, port, &text)
}

fn upload_head(
    host: &str,
    port: u16,
    query: &str,
    len: u64,
    digest: &str,
    chunked: bool,
) -> String {
    let length = if chunked {
        "Transfer-Encoding: chunked\r\n".to_string()
    } else {
        format!("Content-Length: {len}\r\n")
    };
    let mut auth_line = String::new();
    let sec = hdfs_pqe::current_rpc_security();
    if sec.requires_pqe() {
        if let Some(id) = sec.identity.as_deref() {
            let path = format!("/imagetransfer?{query}");
            if let Ok(hdr) = hdfs_pqe::sign_http_request(id, "PUT", &path, digest) {
                auth_line = format!("{}: {hdr}\r\n", hdfs_pqe::PQE_AUTH_HEADER);
            }
        }
    }
    format!(
        "PUT /imagetransfer?{query} HTTP/1.1\r\n\
         Host: {host}:{port}\r\n\
         Content-Type: application/octet-stream\r\n\
         Content-Transfer-Encoding: binary\r\n\
         {length}\
         X-MD5-Digest: {digest}\r\n\
         {auth_line}\
         Connection: close\r\n\
         \r\n"
    )
}

fn connect_peer(host: &str, port: u16, timeout: Duration) -> Result<TcpStream, HdfsError> {
    if timeout.is_zero() {
        return TcpStream::connect((host, port)).map_err(|err| {
            HdfsError::Protocol(format!("upload to {host}:{port} failed to connect: {err}"))
        });
    }
    let addr = (host, port)
        .to_socket_addrs()
        .map_err(|err| HdfsError::Protocol(format!("upload to {host}:{port}: {err}")))?
        .next()
        .ok_or_else(|| HdfsError::Protocol(format!("upload to {host}:{port} did not resolve")))?;
    match TcpStream::connect_timeout(&addr, timeout) {
        Ok(stream) => Ok(stream),
        Err(err) if err.kind() == std::io::ErrorKind::TimedOut => {
            Err(HdfsError::Protocol(format!(
                "upload to {host}:{port} timed out connecting after {} ms",
                timeout.as_millis()
            )))
        }
        Err(err) => Err(HdfsError::Protocol(format!(
            "upload to {host}:{port} failed to connect: {err}"
        ))),
    }
}

/// Stream the image. A file larger than `chunk` is HTTP chunked
/// (`TransferFsImage.java` 300-305) so the bytes are not buffered first.
fn write_image(
    stream: &mut TcpStream,
    file: &mut File,
    len: u64,
    chunk: u64,
    host: &str,
    port: u16,
) -> Result<(), HdfsError> {
    let chunked = len > chunk;
    let buf_len = usize::try_from(chunk.max(1)).unwrap_or(64 * 1024);
    let mut buf = vec![0u8; buf_len];
    let mut sent = 0u64;
    loop {
        let got = file
            .read(&mut buf)
            .map_err(|err| HdfsError::Protocol(format!("{err}")))?;
        if got == 0 {
            break;
        }
        if chunked {
            write!(stream, "{got:x}\r\n")
                .map_err(|err| HdfsError::Protocol(format!("upload to {host}:{port}: {err}")))?;
        }
        stream
            .write_all(&buf[..got])
            .map_err(|err| HdfsError::Protocol(format!("upload to {host}:{port}: {err}")))?;
        if chunked {
            stream
                .write_all(b"\r\n")
                .map_err(|err| HdfsError::Protocol(format!("upload to {host}:{port}: {err}")))?;
        }
        sent += u64::try_from(got).unwrap_or(u64::MAX);
    }
    if sent != len {
        return Err(HdfsError::Protocol(
            "image changed length while it was read for upload".into(),
        ));
    }
    if chunked {
        stream
            .write_all(b"0\r\n\r\n")
            .map_err(|err| HdfsError::Protocol(format!("upload to {host}:{port}: {err}")))?;
    }
    Ok(())
}

pub(crate) fn classify_upload(
    status: u16,
    host: &str,
    port: u16,
    text: &str,
) -> Result<UploadResult, HdfsError> {
    match status {
        200 => Ok(UploadResult::Success),
        409 => Ok(UploadResult::OldTransaction),
        417 => Ok(UploadResult::NotActive),
        _ => {
            let snippet: String = text.chars().take(400).collect();
            Err(HdfsError::Protocol(format!(
                "upload to {host}:{port} failed with HTTP {status}: {snippet}"
            )))
        }
    }
}

/// `StorageInfo.toColonSeparatedString` in Hadoop 3.5.0.
fn storage_info_string(version: &str) -> Result<String, HdfsError> {
    let layout = property(version, "layoutVersion")
        .ok_or_else(|| HdfsError::Protocol("VERSION has no layoutVersion".into()))?;
    let namespace = property(version, "namespaceID")
        .ok_or_else(|| HdfsError::Protocol("VERSION has no namespaceID".into()))?;
    let ctime = property(version, "cTime")
        .ok_or_else(|| HdfsError::Protocol("VERSION has no cTime".into()))?;
    let cluster = property(version, "clusterID")
        .ok_or_else(|| HdfsError::Protocol("VERSION has no clusterID".into()))?;
    Ok(format!("{layout}:{namespace}:{ctime}:{cluster}"))
}

/// Query string for `ImageServlet.getParamsForPutImage`.
fn image_put_query(storage: &str, txid: u64, len: u64) -> String {
    format!(
        "txid={txid}&storageInfo={}&File-Length={len}&imageFile=IMAGE",
        form_encode(storage)
    )
}

fn form_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'*' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

fn parse_http_host(target: &str) -> Result<(String, u16), HdfsError> {
    let rest = target
        .strip_prefix("http://")
        .ok_or_else(|| HdfsError::InvalidArgument(format!("upload target {target} is not http")))?;
    let authority = rest.split('/').next().unwrap_or(rest);
    let (host, port) = authority
        .rsplit_once(':')
        .ok_or_else(|| HdfsError::InvalidArgument(format!("upload target {target} has no port")))?;
    if host.is_empty() {
        return Err(HdfsError::InvalidArgument(format!(
            "upload target {target} has no host"
        )));
    }
    let port = port.parse::<u16>().map_err(|_| {
        HdfsError::InvalidArgument(format!("upload target {target} has a bad port"))
    })?;
    Ok((host.to_string(), port))
}

fn http_status(response: &str) -> Option<u16> {
    let line = response.lines().next()?;
    let mut parts = line.split_whitespace();
    let version = parts.next()?;
    if !version.starts_with("HTTP/") {
        return None;
    }
    parts.next()?.parse().ok()
}

/// The namespace a long-lived standby keeps in memory. The name-dir lock is
/// held until this value is dropped, so a second process cannot publish an
/// image over the same directory. This value never opens a journal for write.
pub(crate) struct MemoryStandby {
    namespace: Namespace,
    applied: u64,
    checkpoint: u64,
    storage: String,
    current: PathBuf,
    _lock: NameLock,
}

impl MemoryStandby {
    pub(crate) fn open(name_dir: &Path) -> Result<Self, HdfsError> {
        let current = name_dir.join("current");
        let version = fs::read_to_string(current.join("VERSION"))
            .map_err(|err| HdfsError::Protocol(format!("{err}")))?;
        let namespace_id = property(&version, "namespaceID")
            .unwrap_or("")
            .parse::<i32>()
            .map_err(|_| HdfsError::Protocol("VERSION namespaceID is not an int".into()))?;
        let cluster_id = property(&version, "clusterID").unwrap_or("").to_string();
        let identity = Identity {
            namespace_id,
            cluster_id,
        };
        let lock = NameLock::acquire(name_dir)?;
        require_version(&current, &identity)?;
        let storage = storage_info_string(&version)?;
        let existing = newest_image(&current, namespace_id)?;
        let txid = existing.txid;
        Ok(Self {
            namespace: existing.namespace,
            applied: txid,
            checkpoint: txid,
            storage,
            current,
            _lock: lock,
        })
    }

    pub(crate) fn storage(&self) -> &str {
        &self.storage
    }

    pub(crate) fn applied(&self) -> u64 {
        self.applied
    }

    pub(crate) fn checkpoint_txid(&self) -> u64 {
        self.checkpoint
    }

    pub(crate) fn files(&self) -> u64 {
        self.namespace.inode_count()
    }

    pub(crate) fn namespace(&self) -> &Namespace {
        &self.namespace
    }

    /// Apply one tail. An empty tail loads nothing. Returns how many txids
    /// moved forward.
    pub(crate) fn apply_tail(&mut self, tail: &Tail, dump: bool) -> Result<u64, HdfsError> {
        if tail.limit <= self.applied || tail.segments.is_empty() {
            return Ok(0);
        }
        apply_remote(tail, self.applied, &mut self.namespace, dump)?;
        let loaded = tail.limit - self.applied;
        self.namespace.txid = tail.limit;
        self.applied = tail.limit;
        Ok(loaded)
    }

    /// Save the in-memory namespace when it is ahead of the last image.
    /// `StandbyCheckpointer.doCheckpoint` skips the save when the txid has
    /// not moved (`StandbyCheckpointer.java` 214-218). No image is uploaded.
    pub(crate) fn save(&mut self) -> Result<bool, HdfsError> {
        if self.applied <= self.checkpoint {
            return Ok(false);
        }
        publish(&self.current, &self.namespace, self.applied)?;
        self.checkpoint = self.applied;
        Ok(true)
    }
}

/// Keep the `keep` newest `fsimage_<txid>` files and their `.md5` sidecars.
/// `NNStorageRetentionManager.getImageTxIdToRetain` (`NNStorageRetentionManager.java`
/// 189-206). Edit logs are not deleted: this standby does not write journals.
pub(crate) fn purge_images(current: &Path, keep: u32) -> Result<u32, HdfsError> {
    if keep == 0 {
        return Err(HdfsError::InvalidArgument(
            "Must retain at least one checkpoint".into(),
        ));
    }
    let mut txids = Vec::new();
    for entry in fs::read_dir(current).map_err(|err| HdfsError::Protocol(format!("{err}")))? {
        let entry = entry.map_err(|err| HdfsError::Protocol(format!("{err}")))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if let Some(txid) = image_txid(name) {
            txids.push(txid);
        }
    }
    txids.sort_unstable_by(|left, right| right.cmp(left));
    txids.dedup();
    if txids.len() <= keep as usize {
        return Ok(0);
    }
    let mut removed = 0u32;
    for txid in txids.into_iter().skip(keep as usize) {
        let name = format!("fsimage_{txid:019}");
        for path in [current.join(&name), current.join(format!("{name}.md5"))] {
            if path.exists() {
                fs::remove_file(&path).map_err(|err| {
                    HdfsError::Protocol(format!("cannot delete {}: {err}", path.display()))
                })?;
                removed += 1;
            }
        }
    }
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::{Read, Write};
    use std::path::{Path, PathBuf};
    use std::time::{SystemTime, UNIX_EPOCH};

    use hdfs_journalnode::{
        encode_edit, encode_marker, Epoch, Journal, JournalFormat, SegmentMarker,
        OP_END_LOG_SEGMENT, OP_START_LOG_SEGMENT,
    };

    use super::*;
    use crate::fsimage::read_image;
    use crate::namespace::{Kind, ROOT_INODE_ID};
    use crate::wire::Writer;

    #[test]
    fn upload_query_matches_the_3_5_0_servlet() {
        let version = "\
namespaceID=42
clusterID=CID-standby
cTime=1700000000000
layoutVersion=-67
storageType=NAME_NODE
";
        let storage = storage_info_string(version).unwrap();
        assert_eq!(storage, "-67:42:1700000000000:CID-standby");
        assert_eq!(
            image_put_query(&storage, 9, 100),
            "txid=9&storageInfo=-67%3A42%3A1700000000000%3ACID-standby&File-Length=100&imageFile=IMAGE"
        );
        assert_eq!(
            parse_http_host("http://127.0.0.1:9870").unwrap(),
            ("127.0.0.1".to_string(), 9870)
        );
        assert_eq!(http_status("HTTP/1.1 200 OK\r\n\r\n"), Some(200));
    }

    const ADD: u8 = 0;
    const MKDIR: u8 = 3;
    const SET_REPLICATION: u8 = 4;
    const CLOSE: u8 = 9;

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(label: &str) -> Self {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let path = std::env::temp_dir().join(format!("hdfs-nn-{label}-{nanos}"));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn version() -> String {
        "\
         # test journal\n\
         layoutVersion=-67\n\
         storageType=JOURNAL_NODE\n\
         namespaceID=7\n\
         clusterID=CID-test\n\
         cTime=9\n"
            .to_string()
    }

    fn write_member(dir: &Path, segment: &[u8], committed: u64) {
        let current = dir.join("current");
        fs::create_dir_all(&current).unwrap();
        fs::write(current.join("VERSION"), version()).unwrap();
        fs::write(current.join("committed-txid"), committed.to_be_bytes()).unwrap();
        let name = format!("edits_{:019}-{:019}", 1, committed);
        fs::write(current.join(name), segment).unwrap();
    }

    fn header() -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(-67i32).to_be_bytes());
        bytes.extend_from_slice(&0i32.to_be_bytes());
        bytes
    }

    fn frame(code: u8, txid: u64, body: &[u8]) -> Vec<u8> {
        encode_edit(code, txid, body).unwrap()
    }

    fn mkdir_body(inode: u64, path: &str) -> Vec<u8> {
        let mut writer = Writer::new();
        writer.u64(inode);
        writer.utf8(path);
        writer.u64(10);
        writer.u64(10);
        writer.permission("hdfs", "supergroup", 0o755);
        writer.empty_acl_and_xattr();
        writer.finish()
    }

    fn file_prefix(inode: u64, path: &str, replication: u16) -> Writer {
        let mut writer = Writer::new();
        writer.u64(inode);
        writer.utf8(path);
        writer.u16(replication);
        writer.u64(20);
        writer.u64(21);
        writer.u64(128);
        writer.raw_blocks(&[crate::namespace::BlockMeta {
            id: 1_073_741_825,
            num_bytes: 5_000_000_000,
            gen_stamp: 1001,
        }]);
        writer.permission("alice", "users", 0o644);
        writer
    }

    fn add_body() -> Vec<u8> {
        let mut writer = file_prefix(16_387, "/data/file", 3);
        writer.empty_acl_and_xattr();
        writer.utf8("client");
        writer.utf8("host");
        writer.bool(false);
        writer.u8(0);
        writer.u8(0);
        writer.skip_rpc_empty();
        writer.finish()
    }

    fn close_body() -> Vec<u8> {
        file_prefix(16_387, "/data/file", 3).finish()
    }

    fn setrep_body(replication: u16) -> Vec<u8> {
        let mut writer = Writer::new();
        writer.utf8("/data/file");
        writer.u16(replication);
        writer.finish()
    }

    fn segment(extra_mkdir: Option<&str>) -> (Vec<u8>, u64) {
        let mut bytes = header();
        let mut txid = 1u64;
        let mut push = |code: u8, body: &[u8]| {
            bytes.extend(frame(code, txid, body));
            txid += 1;
        };
        push(OP_START_LOG_SEGMENT, &[]);
        push(MKDIR, &mkdir_body(16_386, "/data"));
        push(ADD, &add_body());
        push(CLOSE, &close_body());
        push(SET_REPLICATION, &setrep_body(2));
        if let Some(path) = extra_mkdir {
            push(MKDIR, &mkdir_body(16_388, path));
        }
        push(OP_END_LOG_SEGMENT, &[]);
        let committed = txid - 1;
        (bytes, committed)
    }

    fn seed_base(name: &Path) {
        let current = name.join("current");
        fs::create_dir_all(&current).unwrap();
        let mut namespace = crate::namespace::Namespace::fresh(7);
        namespace.nodes.get_mut(&ROOT_INODE_ID).unwrap().user = "hadoop".to_string();
        namespace.nodes.get_mut(&ROOT_INODE_ID).unwrap().group = "hadoop".to_string();
        let image = current.join("fsimage_0000000000000000000");
        let mut file = fs::File::create(&image).unwrap();
        crate::fsimage::write_image(&namespace, &mut file).unwrap();
        file.sync_all().unwrap();
        drop(file);
        let bytes = fs::read(&image).unwrap();
        let mut hasher = crate::md5::Md5::new();
        hasher.update(&bytes);
        let digest = crate::md5::hex(&hasher.finish());
        fs::write(
            current.join("fsimage_0000000000000000000.md5"),
            format!("{digest} *fsimage_0000000000000000000\n"),
        )
        .unwrap();
        fs::write(
            current.join("VERSION"),
            "\
             layoutVersion=-67\n\
             storageType=NAME_NODE\n\
             namespaceID=7\n\
             clusterID=CID-test\n\
             cTime=9\n\
             blockpoolID=BP-123-192.0.2.10-1\n",
        )
        .unwrap();
    }

    fn three(scratch: &Scratch, extra: [Option<&str>; 3]) -> Vec<PathBuf> {
        let mut dirs = Vec::new();
        for (index, extra) in extra.iter().enumerate() {
            let dir = scratch.0.join(format!("jn{index}"));
            let (bytes, committed) = segment(*extra);
            write_member(&dir, &bytes, committed);
            dirs.push(dir);
        }
        dirs
    }

    #[test]
    fn a_quorum_checkpoint_keeps_u64_lengths_and_leaves_block_files() {
        let scratch = Scratch::new("checkpoint");
        let journals = three(&scratch, [None, None, None]);
        let name = scratch.0.join("name");
        fs::write(name.join("blk_1073741825"), b"block-bytes").ok();
        fs::create_dir_all(&name).unwrap();
        fs::write(name.join("blk_1073741825"), b"block-bytes").unwrap();
        seed_base(&name);

        let written = checkpoint(&journals, &name).unwrap();
        assert!(written.wrote);
        assert_eq!(written.txid, 6);
        let image = written.image.unwrap();
        assert_eq!(
            image.file_name().and_then(|name| name.to_str()),
            Some("fsimage_0000000000000000006")
        );
        let md5 =
            fs::read_to_string(image.with_file_name("fsimage_0000000000000000006.md5")).unwrap();
        assert!(md5.ends_with(" *fsimage_0000000000000000006\n"), "{md5}");
        let loaded = read_image(&image).unwrap();
        assert_eq!(loaded.txid, 6);
        assert_eq!(loaded.namespace_id, 7);
        let file = loaded
            .nodes
            .values()
            .find(|node| node.name == "file")
            .unwrap();
        assert_eq!(file.kind, Kind::File);
        assert_eq!(file.replication, 2);
        assert_eq!(file.blocks[0].num_bytes, 5_000_000_000);
        assert_eq!(file.blocks[0].id, 1_073_741_825);
        assert!(file.client_name.is_none());
        assert!(loaded.nodes.contains_key(&ROOT_INODE_ID));
        assert_eq!(
            fs::read(name.join("blk_1073741825")).unwrap(),
            b"block-bytes"
        );
        assert!(!name.join("current").join("in_use.lock").exists());
        let version = fs::read_to_string(name.join("current").join("VERSION")).unwrap();
        assert!(version.contains("blockpoolID=BP-123-192.0.2.10-1"));
        assert!(!version.contains("standby"));
        let root = loaded.nodes.get(&ROOT_INODE_ID).unwrap();
        assert_eq!(root.user, "hadoop");
        assert_eq!(root.group, "hadoop");

        let again = super::checkpoint(&journals, &name).unwrap();
        assert!(!again.wrote);
        assert_eq!(again.txid, 6);
    }

    #[test]
    fn a_later_checkpoint_does_not_replace_the_previous_image() {
        let scratch = Scratch::new("second");
        let journals = three(&scratch, [None, None, None]);
        let name = scratch.0.join("name");
        seed_base(&name);
        let first = checkpoint(&journals, &name).unwrap();
        let first_bytes = fs::read(first.image.unwrap()).unwrap();

        for journal in &journals {
            let current = journal.join("current");
            let (bytes, committed) = segment(Some("/data/next"));
            let _ = bytes;
            let name = format!("edits_{:019}-{:019}", 7, 7);
            let mut body = header();
            body.extend(frame(MKDIR, 7, &mkdir_body(16_388, "/data/next")));
            fs::write(current.join(name), body).unwrap();
            fs::write(
                current.join("committed-txid"),
                committed.max(7).to_be_bytes(),
            )
            .unwrap();
        }
        let second = checkpoint(&journals, &name).unwrap();
        assert!(second.wrote);
        assert_eq!(second.txid, 7);
        let previous = name.join("current").join("fsimage_0000000000000000006");
        assert_eq!(fs::read(previous).unwrap(), first_bytes);
        let loaded = read_image(&second.image.unwrap()).unwrap();
        assert!(loaded.nodes.values().any(|node| node.name == "next"));
    }

    #[test]
    fn disagreement_does_not_publish_an_image() {
        let scratch = Scratch::new("split");
        let journals = three(
            &scratch,
            [Some("/data/a"), Some("/data/b"), Some("/data/c")],
        );
        let name = scratch.0.join("name");
        seed_base(&name);
        let error = checkpoint(&journals, &name).unwrap_err();
        assert!(error.to_string().contains("does not agree"));
        assert!(!name
            .join("current")
            .join("fsimage_0000000000000000007")
            .exists());
    }

    #[test]
    fn acl_xattr_and_snapshot_edits_checkpoint_cleanly() {
        let scratch = Scratch::new("acl-xattr-snap");
        let dir = scratch.0.join("jn");
        let mut bytes = header();
        let mut proc = crate::process::NameNodeProcess::new();
        proc.become_active(1).unwrap();
        let mut txid = 1u64;
        let mut push_edits = |edits: Vec<crate::process::PendingEdit>| {
            for e in edits {
                bytes.extend(frame(e.code, txid, &e.body));
                txid += 1;
            }
        };
        push_edits(proc.mkdirs("/data", 0o755).unwrap());
        push_edits(proc.allow_snapshot("/data").unwrap());
        push_edits(
            proc.create("/data/a.txt", "c1", 1, 0o644, false, 134_217_728)
                .unwrap(),
        );
        let (_, close_edits) = proc.complete("/data/a.txt", "c1", Some(0)).unwrap();
        push_edits(close_edits);
        let xattr = hdfs_proto::vendor::hadoop::hdfs::XAttrProto {
            namespace: hdfs_proto::vendor::hadoop::hdfs::x_attr_proto::XAttrNamespaceProto::User
                as i32,
            name: "k".into(),
            value: Some(b"v".to_vec()),
        };
        push_edits(proc.set_xattr("/data/a.txt", &xattr, 1).unwrap());
        let acl = hdfs_proto::vendor::hadoop::hdfs::AclEntryProto {
            r#type: hdfs_proto::vendor::hadoop::hdfs::acl_entry_proto::AclEntryTypeProto::User
                as i32,
            scope: hdfs_proto::vendor::hadoop::hdfs::acl_entry_proto::AclEntryScopeProto::Access
                as i32,
            permissions: hdfs_proto::vendor::hadoop::hdfs::acl_entry_proto::FsActionProto::Read
                as i32,
            name: Some("bob".into()),
        };
        push_edits(proc.modify_acl_entries("/data/a.txt", &[acl]).unwrap());
        let (_, snap_edits) = proc.create_snapshot("/data", Some("s1")).unwrap();
        push_edits(snap_edits);
        let (_, del_edits) = proc.delete("/data/a.txt", false).unwrap();
        push_edits(del_edits);

        let last_txid = txid - 1;
        write_member(&dir, &bytes, last_txid);
        let name = scratch.0.join("name");
        seed_base(&name);
        let ckpt = checkpoint(&[dir], &name).unwrap();
        assert_eq!(ckpt.txid, last_txid);
        let loaded = crate::fsimage::read_image(ckpt.image.as_ref().unwrap()).unwrap();
        assert!(loaded.lookup("/data/a.txt").unwrap().is_none());
        let snap_node = crate::snapshot::resolve_snapshot_path(&loaded, "/data/.snapshot/s1/a.txt")
            .unwrap()
            .expect("deleted file preserved in checkpointed snapshot");
        let crate::snapshot::ResolvedSnapshot::Node(sn) = snap_node else {
            panic!("expected file snapshot node");
        };
        assert!(sn.acls.iter().any(|a| a.name == "bob"));
        assert!(sn.xattrs.iter().any(|x| x.name == "k" && x.value == b"v"));
    }

    #[test]
    fn an_unknown_opcode_does_not_publish_an_image() {
        // An unknown opcode, and an erasure-coding policy opcode (49..=52) whose
        // body is truncated, must refuse the checkpoint and leave the previous image.
        for opcode in [49_u8, 50, 51, 52, 250] {
            let scratch = Scratch::new(&format!("unknown-{opcode}"));
            let dir = scratch.0.join("jn");
            let mut bytes = header();
            bytes.extend(frame(opcode, 1, &[]));
            write_member(&dir, &bytes, 1);
            let name = scratch.0.join("name");
            seed_base(&name);
            let previous = name.join("current").join("fsimage_0000000000000000000");
            let before = fs::read(&previous).unwrap();
            let error = checkpoint(&[dir], &name).unwrap_err();
            if opcode == 250 {
                assert!(
                    error.to_string().contains(&format!("opcode {opcode}")),
                    "{error}"
                );
            }
            let image = name.join("current").join("fsimage_0000000000000000001");
            assert!(
                !image.exists(),
                "opcode {opcode} published {}",
                image.display()
            );
            assert_eq!(fs::read(&previous).unwrap(), before);
        }
    }

    #[test]
    fn two_of_three_journals_are_enough() {
        let scratch = Scratch::new("two");
        let mut journals = three(&scratch, [None, None, None]);
        journals.pop();
        journals.push(scratch.0.join("missing"));
        let name = scratch.0.join("name");
        seed_base(&name);
        let checkpoint = checkpoint(&journals, &name).unwrap();
        assert_eq!(checkpoint.txid, 6);
        assert!(checkpoint.wrote);
    }

    #[test]
    fn a_live_quorum_lock_does_not_stop_the_standby() {
        let scratch = Scratch::new("locked");
        let dirs = [
            scratch.0.join("a"),
            scratch.0.join("b"),
            scratch.0.join("c"),
        ];
        let format = JournalFormat::hadoop_3_5(7, "CID-test");
        let mut records = encode_marker(SegmentMarker::Start, 1);
        records.extend(encode_marker(SegmentMarker::End, 2));
        let mut held = Vec::new();
        for dir in &dirs {
            let journal = Journal::open(dir, "ns1", &format).unwrap();
            journal.new_epoch(Epoch::new(1), "ns1").unwrap();
            journal.start_segment(Epoch::new(1), 1).unwrap();
            journal.journal(Epoch::new(1), 1, 1, &records).unwrap();
            journal.note_committed(Epoch::new(1), 2).unwrap();
            journal.finalize_segment(Epoch::new(1), 1, 2).unwrap();
            held.push(journal);
        }
        let members: Vec<PathBuf> = dirs.iter().map(|dir| dir.join("ns1")).collect();
        let name = scratch.0.join("name");
        seed_base(&name);
        let checkpoint = checkpoint(&members, &name).unwrap();
        assert_eq!(checkpoint.txid, 2);
        assert!(checkpoint.wrote);
        let loaded = read_image(checkpoint.image.as_ref().unwrap()).unwrap();
        assert_eq!(loaded.nodes.len(), 1);
        drop(held);
    }

    #[test]
    fn name_dir_accepts_a_file_uri() {
        assert_eq!(
            local_name_dir("file:///var/lib/hadoop/name").unwrap(),
            PathBuf::from("/var/lib/hadoop/name")
        );
    }

    #[test]
    fn one_journal_cannot_vote_twice() {
        let scratch = Scratch::new("dup");
        let journals = three(&scratch, [None, None, None]);
        let name = scratch.0.join("name");
        seed_base(&name);
        let inputs = vec![
            journals[0].clone(),
            journals[0].join("current"),
            scratch.0.join("missing"),
        ];
        let error = checkpoint(&inputs, &name).unwrap_err();
        assert!(error.to_string().contains("same journal"), "{error}");
    }

    #[test]
    fn a_missing_or_bare_md5_is_not_a_checkpoint() {
        let scratch = Scratch::new("md5");
        let journals = three(&scratch, [None, None, None]);
        let name = scratch.0.join("name");
        seed_base(&name);
        let sidecar = name.join("current").join("fsimage_0000000000000000000.md5");
        fs::remove_file(&sidecar).unwrap();
        let missing = checkpoint(&journals, &name).unwrap_err();
        assert!(missing.to_string().contains("md5"), "{missing}");
        fs::write(&sidecar, "d41d8cd98f00b204e9800998ecf8427e\n").unwrap();
        let bare = checkpoint(&journals, &name).unwrap_err();
        assert!(bare.to_string().contains("md5sum"), "{bare}");
    }

    #[test]
    fn java_close_with_inode_zero_resolves_by_path() {
        let scratch = Scratch::new("close0");
        let dir = scratch.0.join("jn");
        let mut with_dir = header();
        with_dir.extend(frame(OP_START_LOG_SEGMENT, 1, &[]));
        with_dir.extend(frame(MKDIR, 2, &mkdir_body(16_386, "/data")));
        with_dir.extend(frame(ADD, 3, &add_body()));
        let closed = file_prefix(0, "/data/file", 3);
        with_dir.extend(frame(CLOSE, 4, &closed.finish()));
        with_dir.extend(frame(OP_END_LOG_SEGMENT, 5, &[]));
        write_member(&dir, &with_dir, 5);
        let name = scratch.0.join("name");
        seed_base(&name);
        let written = checkpoint(&[dir], &name).unwrap();
        let loaded = read_image(&written.image.unwrap()).unwrap();
        let file = loaded
            .nodes
            .values()
            .find(|node| node.name == "file")
            .unwrap();
        assert!(file.client_name.is_none());
        assert_eq!(file.blocks[0].num_bytes, 5_000_000_000);
    }

    #[test]
    fn retention_keeps_the_newest_images_and_does_not_touch_edits() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-retain-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        for txid in 1..=4 {
            let name = format!("fsimage_{txid:019}");
            fs::write(dir.join(&name), b"x").unwrap();
            fs::write(dir.join(format!("{name}.md5")), b"m").unwrap();
        }
        let edits = dir.join("edits_0000000000000000001-0000000000000000004");
        fs::write(&edits, b"e").unwrap();
        let removed = super::purge_images(&dir, 2).unwrap();
        assert_eq!(removed, 4);
        assert!(dir.join("fsimage_0000000000000000004").is_file());
        assert!(dir.join("fsimage_0000000000000000003").is_file());
        assert!(!dir.join("fsimage_0000000000000000001").exists());
        assert!(edits.is_file());
        assert!(super::purge_images(&dir, 0).is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn upload_status_codes_match_transfer_fs_image() {
        assert_eq!(
            super::classify_upload(200, "h", 1, "").unwrap(),
            super::UploadResult::Success
        );
        assert_eq!(
            super::classify_upload(409, "h", 1, "").unwrap(),
            super::UploadResult::OldTransaction
        );
        assert_eq!(
            super::classify_upload(417, "h", 1, "").unwrap(),
            super::UploadResult::NotActive
        );
        assert!(super::classify_upload(403, "h", 1, "no").is_err());
    }

    /// `TransferFsImage.uploadImageFromStorage` treats 409 and 417 as results,
    /// not exceptions (`TransferFsImage.java` 250-256).
    #[test]
    fn upload_accepts_conflict_and_not_active() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-upload-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(dir.join("current")).unwrap();
        fs::write(
            dir.join("current/VERSION"),
            "namespaceID=1\nclusterID=CID\ncTime=1\nlayoutVersion=-65\n",
        )
        .unwrap();
        let image = dir.join("current/fsimage_0000000000000000001");
        fs::write(&image, b"img").unwrap();
        for (status, want) in [
            (200, super::UploadResult::Success),
            (409, super::UploadResult::OldTransaction),
            (417, super::UploadResult::NotActive),
        ] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = std::thread::spawn(move || {
                let (mut sock, _) = listener.accept().unwrap();
                let _ = sock.set_read_timeout(Some(std::time::Duration::from_secs(2)));
                let mut raw = Vec::new();
                let mut buf = [0u8; 1024];
                let mut header_end = None;
                while header_end.is_none() {
                    let n = sock.read(&mut buf).unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    raw.extend_from_slice(&buf[..n]);
                    header_end = raw.windows(4).position(|window| window == b"\r\n\r\n");
                }
                if let Some(at) = header_end {
                    let header = String::from_utf8_lossy(&raw[..at]).to_ascii_lowercase();
                    let length = header
                        .lines()
                        .find_map(|line| line.strip_prefix("content-length:"))
                        .and_then(|value| value.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    while raw.len() < at + 4 + length {
                        let n = sock.read(&mut buf).unwrap_or(0);
                        if n == 0 {
                            break;
                        }
                        raw.extend_from_slice(&buf[..n]);
                    }
                    assert_eq!(&raw[at + 4..at + 4 + length], b"img");
                }
                let body = format!(
                    "HTTP/1.1 {status} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                sock.write_all(body.as_bytes()).unwrap();
                sock.flush().unwrap();
            });
            let got = super::upload_image(
                &format!("http://127.0.0.1:{port}"),
                &dir.join("current"),
                &image,
                1,
                std::time::Duration::from_secs(2),
            )
            .unwrap();
            assert_eq!(got, want);
            server.join().unwrap();
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn image_transfer_timeout_matches_get_int() {
        let mut extra = std::collections::BTreeMap::new();
        assert_eq!(
            super::image_transfer_timeout(&extra).unwrap(),
            std::time::Duration::from_millis(60_000)
        );
        extra.insert("dfs.image.transfer.timeout".into(), "10000".into());
        assert_eq!(
            super::image_transfer_timeout(&extra).unwrap(),
            std::time::Duration::from_millis(10_000)
        );
        extra.insert("dfs.image.transfer.timeout".into(), "0".into());
        assert_eq!(
            super::image_transfer_timeout(&extra).unwrap(),
            std::time::Duration::ZERO
        );
        extra.insert("dfs.image.transfer.timeout".into(), "-1".into());
        assert_eq!(
            super::image_transfer_timeout(&extra).unwrap(),
            std::time::Duration::ZERO
        );
        extra.insert("dfs.image.transfer.timeout".into(), "60s".into());
        assert!(super::image_transfer_timeout(&extra).is_err());
    }

    /// An unreachable peer must stop at `dfs.image.transfer.timeout`
    /// (`Util.java` 355-358), not at the kernel's connect retry.
    #[test]
    fn an_unreachable_upload_stops_at_the_transfer_timeout() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-upload-timeout-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(dir.join("current")).unwrap();
        fs::write(
            dir.join("current/VERSION"),
            "namespaceID=1\nclusterID=CID\ncTime=1\nlayoutVersion=-65\n",
        )
        .unwrap();
        let image = dir.join("current/fsimage_0000000000000000001");
        fs::write(&image, b"img").unwrap();
        let timeout = std::time::Duration::from_millis(300);
        let started = std::time::Instant::now();
        let err = super::upload_image(
            "http://192.0.2.1:9",
            &dir.join("current"),
            &image,
            1,
            timeout,
        )
        .unwrap_err();
        let elapsed = started.elapsed();
        assert!(err.to_string().contains("timed out connecting"), "{err}");
        assert!(
            elapsed >= std::time::Duration::from_millis(250),
            "{elapsed:?}"
        );
        assert!(elapsed < std::time::Duration::from_secs(2), "{elapsed:?}");
        let _ = fs::remove_dir_all(&dir);
    }

    /// A file larger than the chunk is streamed with chunked encoding
    /// (`TransferFsImage.java` 300-305), and the peer receives every byte.
    #[test]
    fn a_large_image_is_streamed_in_chunks() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-upload-chunk-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(dir.join("current")).unwrap();
        fs::write(
            dir.join("current/VERSION"),
            "namespaceID=1\nclusterID=CID\ncTime=1\nlayoutVersion=-65\n",
        )
        .unwrap();
        let image = dir.join("current/fsimage_0000000000000000001");
        let payload = vec![0x5a_u8; (64 * 1024) + 3];
        fs::write(&image, &payload).unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let expect = payload.clone();
        let server = std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = sock.set_read_timeout(Some(std::time::Duration::from_secs(2)));
            let mut raw = Vec::new();
            let mut buf = [0u8; 8192];
            let mut header_end = None;
            while header_end.is_none() {
                let n = sock.read(&mut buf).unwrap_or(0);
                if n == 0 {
                    break;
                }
                raw.extend_from_slice(&buf[..n]);
                header_end = raw.windows(4).position(|window| window == b"\r\n\r\n");
            }
            let at = header_end.expect("headers");
            let header = String::from_utf8_lossy(&raw[..at]).to_ascii_lowercase();
            assert!(header.contains("transfer-encoding: chunked"), "{header}");
            assert!(!header.contains("content-length:"));
            while !decode_chunks_complete(&raw[at + 4..]) {
                let n = sock.read(&mut buf).unwrap_or(0);
                if n == 0 {
                    break;
                }
                raw.extend_from_slice(&buf[..n]);
            }
            assert_eq!(decode_chunks(&raw[at + 4..]), expect);
            let body = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            sock.write_all(body.as_bytes()).unwrap();
            sock.flush().unwrap();
        });
        let got = super::upload_image(
            &format!("http://127.0.0.1:{port}"),
            &dir.join("current"),
            &image,
            1,
            std::time::Duration::from_secs(2),
        )
        .unwrap();
        assert_eq!(got, super::UploadResult::Success);
        server.join().unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    fn decode_chunks_complete(buf: &[u8]) -> bool {
        let mut rest = buf;
        while let Some(line_end) = rest.windows(2).position(|window| window == b"\r\n") {
            let line = std::str::from_utf8(&rest[..line_end]).unwrap_or("");
            let size = usize::from_str_radix(line.trim(), 16).unwrap_or(usize::MAX);
            if size == usize::MAX || rest.len() < line_end + 2 + size + 2 {
                return false;
            }
            if size == 0 {
                return true;
            }
            rest = &rest[line_end + 2 + size + 2..];
        }
        false
    }

    fn decode_chunks(buf: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut rest = buf;
        while let Some(line_end) = rest.windows(2).position(|window| window == b"\r\n") {
            let line = std::str::from_utf8(&rest[..line_end]).unwrap_or("");
            let size = usize::from_str_radix(line.trim(), 16).unwrap_or(usize::MAX);
            if size == usize::MAX || rest.len() < line_end + 2 + size + 2 {
                break;
            }
            let start = line_end + 2;
            if size == 0 {
                break;
            }
            out.extend_from_slice(&rest[start..start + size]);
            rest = &rest[start + size + 2..];
        }
        out
    }
}
