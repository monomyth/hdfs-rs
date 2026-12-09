//! Standby checkpoint.
//!
//! Read committed edits from a quorum of journal directories and write
//! `fsimage_<txid>` beside any image already in the name directory. This does
//! not take `in_use.lock`, does not promise an epoch, does not roll a segment,
//! and does not become active. Java stays the rollback standby.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use hdfs_journalnode::{inspect_journal, EditCursor, FrameMeta, JournalTail, LAYOUT_VERSION};
use hdfs_proto::HdfsError;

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

/// Tail `journals` and write one image under `name_dir/current`.
///
/// Each journal path is the directory that contains `current/`, or `current`
/// itself. A journal that cannot be read does not vote. The checkpoint txid
/// is the highest txid at least a majority have committed and stored, and
/// only when that majority agrees on the bytes.
pub fn checkpoint(journals: &[PathBuf], name_dir: &Path) -> Result<Checkpoint, HdfsError> {
    if journals.is_empty() {
        return Err(HdfsError::InvalidArgument(
            "a standby needs at least one journal directory".into(),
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
    let current = name_dir.join("current");
    let existing = newest_image(&current)?;
    if let Some(image) = &existing {
        if image.txid > safe {
            return Err(HdfsError::Protocol(format!(
                "name directory image {} is ahead of committed txid {safe}",
                image.txid
            )));
        }
        if image.txid == safe {
            return Ok(Checkpoint {
                txid: safe,
                image: Some(image.path.clone()),
                wrote: false,
            });
        }
    }
    if safe == 0 {
        return Ok(Checkpoint {
            txid: 0,
            image: None,
            wrote: false,
        });
    }
    let mut namespace = match &existing {
        Some(image) => read_image(&image.path)?,
        None => Namespace::fresh(identity.namespace_id),
    };
    if namespace.namespace_id != identity.namespace_id && existing.is_some() {
        return Err(HdfsError::Protocol(format!(
            "image namespace {} does not match journal {}",
            namespace.namespace_id, identity.namespace_id
        )));
    }
    namespace.namespace_id = identity.namespace_id;
    let from = namespace.txid;
    apply_edits(&voters, majority, from, safe, &mut namespace)?;
    namespace.txid = safe;
    let image = publish(&current, &namespace, safe, &identity)?;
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
    ctime: i64,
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
        ctime: first.ctime,
    })
}

fn safe_txid(voters: &[&JournalTail], majority: usize) -> u64 {
    let mut committed: Vec<u64> = voters.iter().map(|tail| tail.committed_txid).collect();
    committed.sort_unstable_by(|left, right| right.cmp(left));
    committed.get(majority - 1).copied().unwrap_or(0)
}

fn apply_edits(
    voters: &[&JournalTail],
    majority: usize,
    from: u64,
    safe: u64,
    namespace: &mut Namespace,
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
        let winner = majority_frame(&metas, majority)?;
        let body = cursors[winner.index].load_at(metas[winner.index])?;
        edits::apply(namespace, body.code, &body.body)?;
        expect += 1;
    }
    Ok(())
}

struct Winner {
    index: usize,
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

fn majority_frame(metas: &[FrameMeta], majority: usize) -> Result<Winner, HdfsError> {
    let mut best: Option<(u8, u32, usize, usize)> = None;
    for (index, meta) in metas.iter().enumerate() {
        let count = metas
            .iter()
            .filter(|other| other.code == meta.code && other.logical_crc == meta.logical_crc)
            .count();
        let replace = match best {
            Some((_, _, best_count, _)) => count > best_count,
            None => true,
        };
        if replace {
            best = Some((meta.code, meta.logical_crc, count, index));
        }
    }
    let Some((_, _, count, index)) = best else {
        return Err(HdfsError::Protocol(
            "journal quorum produced no edit".into(),
        ));
    };
    if count < majority {
        return Err(HdfsError::Protocol(
            "journal quorum does not agree on an edit".into(),
        ));
    }
    Ok(Winner { index })
}

struct StoredImage {
    txid: u64,
    path: PathBuf,
}

fn newest_image(current: &Path) -> Result<Option<StoredImage>, HdfsError> {
    if !current.is_dir() {
        return Ok(None);
    }
    let mut best: Option<StoredImage> = None;
    for entry in fs::read_dir(current).map_err(|err| HdfsError::Protocol(format!("{err}")))? {
        let entry = entry.map_err(|err| HdfsError::Protocol(format!("{err}")))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some(txid) = image_txid(name) else {
            continue;
        };
        if best.as_ref().is_some_and(|image| image.txid >= txid) {
            continue;
        }
        let path = entry.path();
        verify_md5(&path)?;
        best = Some(StoredImage { txid, path });
    }
    Ok(best)
}

fn image_txid(name: &str) -> Option<u64> {
    let rest = name.strip_prefix("fsimage_")?;
    if rest.len() != 19 || !rest.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    rest.parse().ok()
}

fn verify_md5(image: &Path) -> Result<(), HdfsError> {
    let Some(name) = image.file_name().and_then(|name| name.to_str()) else {
        return Ok(());
    };
    let md5_path = image.with_file_name(format!("{name}.md5"));
    if !md5_path.is_file() {
        return Ok(());
    }
    let text =
        fs::read_to_string(&md5_path).map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    let stored = text
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    let actual = hash_file(image)?;
    if stored != actual {
        return Err(HdfsError::Protocol(format!(
            "{} md5 is {stored}, file is {actual}",
            image.display()
        )));
    }
    Ok(())
}

fn publish(
    current: &Path,
    namespace: &Namespace,
    txid: u64,
    identity: &Identity,
) -> Result<PathBuf, HdfsError> {
    fs::create_dir_all(current).map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    let name = format!("fsimage_{txid:019}");
    let image = current.join(&name);
    if image.exists() {
        return Ok(image);
    }
    ensure_version(current, identity, txid)?;
    let temp = current.join(format!("{name}.tmp"));
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&temp)
        .map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    fsimage::write_image(namespace, &mut file)?;
    file.sync_all()
        .map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    drop(file);
    let digest = hash_file(&temp)?;
    let md5_name = format!("{name}.md5");
    let md5_body = format!("{digest} *{name}\n");
    write_new(
        &current.join(format!("{md5_name}.tmp")),
        md5_body.as_bytes(),
    )?;
    replace_sidecar(
        &current.join(format!("{md5_name}.tmp")),
        &current.join(&md5_name),
    )?;
    publish_new(&temp, &image)?;
    sync_dir(current)?;
    Ok(image)
}

fn ensure_version(current: &Path, identity: &Identity, txid: u64) -> Result<(), HdfsError> {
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
        return Ok(());
    }
    let body = format!(
        "# hdfs-rs namenode storage\n\
         layoutVersion={LAYOUT_VERSION}\n\
         storageType=NAME_NODE\n\
         namespaceID={}\n\
         clusterID={}\n\
         cTime={}\n\
         blockpoolID=BP-{}-standby-{}\n",
        identity.namespace_id,
        identity.cluster_id,
        identity.ctime,
        identity.namespace_id,
        identity.ctime
    );
    write_new(&path, body.as_bytes())?;
    let seen = current.join("seen_txid");
    if !seen.exists() {
        write_new(&seen, format!("{txid}\n").as_bytes())?;
    }
    Ok(())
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

fn write_new(path: &Path, body: &[u8]) -> Result<(), HdfsError> {
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", path.display())))?;
    file.write_all(body)
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", path.display())))?;
    file.sync_all()
        .map_err(|err| HdfsError::Protocol(format!("{}: {err}", path.display())))?;
    Ok(())
}

fn replace_sidecar(temp: &Path, dest: &Path) -> Result<(), HdfsError> {
    if dest.exists() {
        fs::remove_file(dest).map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    }
    publish_new(temp, dest)
}

fn publish_new(temp: &Path, dest: &Path) -> Result<(), HdfsError> {
    if dest.exists() {
        let _ = fs::remove_file(temp);
        return Ok(());
    }
    fs::hard_link(temp, dest).map_err(|err| {
        HdfsError::Protocol(format!(
            "linking {} to {}: {err}",
            temp.display(),
            dest.display()
        ))
    })?;
    fs::remove_file(temp).map_err(|err| HdfsError::Protocol(format!("{err}")))?;
    Ok(())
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

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::time::{SystemTime, UNIX_EPOCH};

    use hdfs_journalnode::{
        encode_edit, encode_marker, Epoch, JournalFormat, Quorum, SegmentMarker,
        OP_END_LOG_SEGMENT, OP_START_LOG_SEGMENT,
    };

    use super::*;
    use crate::fsimage::read_image;
    use crate::namespace::{Kind, ROOT_INODE_ID};
    use crate::wire::Writer;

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
        assert!(version.contains("storageType=NAME_NODE"));
        assert!(version.contains("namespaceID=7"));
        assert_eq!(
            fs::read_to_string(name.join("current").join("seen_txid")).unwrap(),
            "6\n"
        );

        let again = super::checkpoint(&journals, &name).unwrap();
        assert!(!again.wrote);
        assert_eq!(again.txid, 6);
    }

    #[test]
    fn a_later_checkpoint_does_not_replace_the_previous_image() {
        let scratch = Scratch::new("second");
        let journals = three(&scratch, [None, None, None]);
        let name = scratch.0.join("name");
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
        let error = checkpoint(&journals, &name).unwrap_err();
        assert!(error.to_string().contains("does not agree"));
        assert!(!name
            .join("current")
            .join("fsimage_0000000000000000007")
            .exists());
    }

    #[test]
    fn an_unknown_opcode_does_not_publish_an_image() {
        let scratch = Scratch::new("unknown");
        let dir = scratch.0.join("jn");
        let mut bytes = header();
        bytes.extend(frame(49, 1, &[]));
        write_member(&dir, &bytes, 1);
        let name = scratch.0.join("name");
        let error = checkpoint(&[dir], &name).unwrap_err();
        assert!(error.to_string().contains("opcode 49"));
        let image = name.join("current").join("fsimage_0000000000000000001");
        assert!(
            !image.exists(),
            "unknown opcode published {}",
            image.display()
        );
    }

    #[test]
    fn two_of_three_journals_are_enough() {
        let scratch = Scratch::new("two");
        let mut journals = three(&scratch, [None, None, None]);
        journals.pop();
        journals.push(scratch.0.join("missing"));
        let name = scratch.0.join("name");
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
        let quorum = Quorum::open(&dirs, "ns1", &JournalFormat::hadoop_3_5(7, "CID-test")).unwrap();
        quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
        quorum.start_segment(Epoch::new(1), 1).unwrap();
        let mut records = encode_marker(SegmentMarker::Start, 1);
        records.extend(encode_marker(SegmentMarker::End, 2));
        quorum.journal(Epoch::new(1), 1, 1, &records).unwrap();
        quorum.finalize_segment(Epoch::new(1), 1, 2).unwrap();
        let members: Vec<PathBuf> = dirs.iter().map(|dir| dir.join("ns1")).collect();
        let checkpoint = checkpoint(&members, &scratch.0.join("name")).unwrap();
        assert_eq!(checkpoint.txid, 2);
        assert!(checkpoint.wrote);
        let loaded = read_image(checkpoint.image.as_ref().unwrap()).unwrap();
        assert_eq!(loaded.nodes.len(), 1);
    }

    #[test]
    fn name_dir_accepts_a_file_uri() {
        assert_eq!(
            local_name_dir("file:///var/lib/hadoop/name").unwrap(),
            PathBuf::from("/var/lib/hadoop/name")
        );
    }
}
