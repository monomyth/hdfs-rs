//! Journal storage directory Java's JournalNode can open again.
//!
//! `current/VERSION` is a Java `Properties` file (`storageType=JOURNAL_NODE`).
//! `last-promised-epoch` and `last-writer-epoch` are the decimal files
//! `PersistentLongFile` writes. `committed-txid` is `BestEffortLongFile`:
//! eight big-endian bytes, or missing/empty for Java's `INVALID_TXID`.
//! `in_use.lock` is held for the journal's life with one open file description.
//! `fcntl` `F_OFD_SETLK` `F_WRLCK` on the whole file conflicts with Java's
//! `FileChannel.tryLock` and is released only when that description's last fd
//! closes. `flock` `LOCK_EX|LOCK_NB` is taken on the same fd. The `current`
//! directory fd is also held with `flock`. Two storage roots that share one
//! `current` are not separated by Java either: Java locks only `root/in_use.lock`.
//! The file contains `pid@hostname`, the same text Java's `Storage.tryLock` writes.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::fs::{DirBuilderExt, FileExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use hdfs_proto::HdfsError;
use rustix::fs::{flock, fstat, openat, FileType, FlockOperation, Mode, OFlags};

use crate::segment::{layout_is_supported, LAYOUT_VERSION};

/// `NodeType.JOURNAL_NODE` in Hadoop 3.5.0.
pub(crate) const STORAGE_TYPE: &str = "JOURNAL_NODE";

const DIR_MODE: u32 = 0o700;
const FILE_MODE: u32 = 0o600;

/// Directories Hadoop uses while an upgrade or rollback is unfinished.
const PENDING_TRANSITIONS: &[&str] = &[
    "previous.tmp",
    "removed.tmp",
    "finalized.tmp",
    "lastcheckpoint.tmp",
];

pub(crate) struct StoragePaths {
    #[allow(dead_code)]
    pub root: PathBuf,
    pub current: PathBuf,
    pub(crate) lock: Option<LockGuard>,
}

/// One `in_use.lock` description and the `current` directory fd. Both stay
/// open until the journal is retired under the registry mutex.
pub(crate) struct LockGuard {
    _journal: File,
    _current: File,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalFormat {
    pub namespace_id: i32,
    pub cluster_id: String,
    pub ctime: i64,
    pub layout_version: i32,
}

impl JournalFormat {
    #[must_use]
    pub fn hadoop_3_5(namespace_id: i32, cluster_id: impl Into<String>) -> Self {
        Self {
            namespace_id,
            cluster_id: cluster_id.into(),
            ctime: 0,
            layout_version: LAYOUT_VERSION,
        }
    }
}

pub(crate) fn open_storage(
    edits_dir: &Path,
    journal_id: &str,
    format: &JournalFormat,
    lock: LockGuard,
) -> Result<(StoragePaths, JournalFormat), HdfsError> {
    check_name("journal id", journal_id)?;
    check_cluster_id(&format.cluster_id)?;
    if !layout_is_supported(format.layout_version) {
        return Err(HdfsError::InvalidArgument(format!(
            "layout {} is not a length-prefixed edit log this writer implements",
            format.layout_version
        )));
    }
    let root = edits_dir.join(journal_id);
    if root.exists() {
        refuse_pending(&root)?;
    } else {
        create_private_dir(&root)?;
    }
    let current = root.join("current");
    let version_path = current.join("VERSION");
    let on_disk = if version_path.is_file() {
        read_format(&version_path, format)?
    } else if current.exists()
        && fs::read_dir(&current)
            .map_err(|err| io_err(&current, &err))?
            .next()
            .is_some()
    {
        return Err(HdfsError::Protocol(format!(
            "{} exists without VERSION",
            current.display()
        )));
    } else {
        create_private_dir(&current)?;
        create_private_dir(&current.join("paxos"))?;
        write_version(&version_path, format)?;
        for name in ["last-promised-epoch", "last-writer-epoch"] {
            let path = current.join(name);
            if !path.exists() {
                store_long(&path, 0)?;
            }
        }
        sync_dir(&current)?;
        format.clone()
    };
    Ok((
        StoragePaths {
            root,
            current,
            lock: Some(lock),
        },
        on_disk,
    ))
}

pub(crate) fn canonical_member(edits_dir: &Path, journal_id: &str) -> Result<PathBuf, HdfsError> {
    let root = edits_dir.join(journal_id);
    if root.exists() {
        return root.canonicalize().map_err(|err| io_err(&root, &err));
    }
    let parent = edits_dir
        .parent()
        .filter(|path| path.exists())
        .map(|path| path.canonicalize())
        .transpose()
        .map_err(|err| io_err(edits_dir, &err))?;
    match (parent, edits_dir.file_name()) {
        (Some(parent), Some(name)) => Ok(parent.join(name).join(journal_id)),
        _ => Ok(root),
    }
}

pub(crate) fn positive_java_long(value: u64, what: &str) -> Result<(), HdfsError> {
    if value == 0 || value > i64::MAX as u64 {
        Err(HdfsError::InvalidArgument(format!(
            "{what} {value} is outside Java's positive long range"
        )))
    } else {
        Ok(())
    }
}

/// Missing or empty is Java's `INVALID_TXID`. Any other length is corrupt.
pub(crate) fn load_committed(path: &Path) -> Result<Option<u64>, HdfsError> {
    if !path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(path).map_err(|err| io_err(path, &err))?;
    if bytes.is_empty() {
        return Ok(None);
    }
    if bytes.len() != 8 {
        return Err(HdfsError::Protocol(format!(
            "{} is {} bytes; Java's committed-txid is 8",
            path.display(),
            bytes.len()
        )));
    }
    let value = i64::from_be_bytes(bytes.try_into().expect("8 committed bytes"));
    if value < 0 {
        Ok(None)
    } else {
        Ok(Some(value as u64))
    }
}

pub(crate) fn store_committed(path: &Path, value: u64) -> Result<(), HdfsError> {
    positive_java_long(value, "committed txid")?;
    let bytes = (value as i64).to_be_bytes();
    write_atomic(path, &bytes)
}

pub(crate) fn store_long(path: &Path, value: u64) -> Result<(), HdfsError> {
    if value > i64::MAX as u64 {
        return Err(HdfsError::InvalidArgument(format!(
            "{} value {value} does not fit a Java long",
            path.display()
        )));
    }
    let mut body = value.to_string();
    body.push('\n');
    write_atomic(path, body.as_bytes())
}

pub(crate) fn load_long(path: &Path) -> Result<u64, HdfsError> {
    if !path.exists() {
        return Ok(0);
    }
    let text = fs::read_to_string(path).map_err(|err| io_err(path, &err))?;
    let line = text.lines().next().unwrap_or("").trim();
    line.parse::<u64>()
        .map_err(|_| HdfsError::Protocol(format!("{} is not a decimal long", path.display())))
}

fn refuse_pending(root: &Path) -> Result<(), HdfsError> {
    for name in PENDING_TRANSITIONS {
        let path = root.join(name);
        if path.exists() {
            return Err(HdfsError::Protocol(format!(
                "{} has unfinished Java storage {}",
                root.display(),
                name
            )));
        }
    }
    Ok(())
}

fn create_private_dir(path: &Path) -> Result<(), HdfsError> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(DIR_MODE)
        .create(path)
        .map_err(|err| io_err(path, &err))?;
    fs::set_permissions(path, fs::Permissions::from_mode(DIR_MODE))
        .map_err(|err| io_err(path, &err))?;
    Ok(())
}

fn write_atomic(path: &Path, body: &[u8]) -> Result<(), HdfsError> {
    let tmp = temp_path(path)?;
    {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(FILE_MODE)
            .open(&tmp)
            .map_err(|err| io_err(&tmp, &err))?;
        file.write_all(body).map_err(|err| io_err(&tmp, &err))?;
        file.sync_all().map_err(|err| io_err(&tmp, &err))?;
    }
    let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(FILE_MODE));
    fs::rename(&tmp, path).map_err(|err| io_err(path, &err))?;
    let _ = fs::set_permissions(path, fs::Permissions::from_mode(FILE_MODE));
    if let Some(parent) = path.parent() {
        sync_dir(parent)?;
    }
    Ok(())
}

/// Lock `in_use.lock` once and `flock` the already-open `current` directory.
/// The caller must not open `in_use.lock` again while this guard is alive.
pub(crate) fn lock_journal(
    dir: impl AsFd,
    current: File,
    root: &Path,
) -> Result<LockGuard, HdfsError> {
    let path = root.join("in_use.lock");
    let flags = OFlags::RDWR | OFlags::CREATE | OFlags::CLOEXEC | OFlags::NOFOLLOW;
    let lock_fd = match openat(&dir, "in_use.lock", flags, Mode::from_raw_mode(FILE_MODE)) {
        Ok(fd) => fd,
        Err(rustix::io::Errno::LOOP) => {
            return Err(HdfsError::Protocol(format!(
                "{} is a symlink",
                path.display()
            )));
        }
        Err(err) => return Err(io_err(&path, &std::io::Error::from(err))),
    };
    let stat = fstat(&lock_fd).map_err(|err| io_err(&path, &std::io::Error::from(err)))?;
    if !FileType::from_raw_mode(stat.st_mode).is_file() || stat.st_nlink != 1 {
        return Err(HdfsError::Protocol(format!(
            "{} is not a single regular lock file",
            path.display()
        )));
    }
    let journal = File::from(lock_fd);
    if let Err(err) = ofd_lock_exclusive(&journal) {
        return Err(lock_failure(&path, err));
    }
    if let Err(err) = flock(&journal, FlockOperation::NonBlockingLockExclusive) {
        return Err(lock_failure(&path, err));
    }
    if let Err(_err) = flock(&current, FlockOperation::NonBlockingLockExclusive) {
        return Err(HdfsError::Protocol(format!(
            "{} current is locked by another JournalNode",
            root.display()
        )));
    }
    let _ = rustix::fs::fchmod(&journal, Mode::from_raw_mode(FILE_MODE));
    let host = fs::read_to_string("/proc/sys/kernel/hostname").unwrap_or_default();
    let body = format!("{}@{}\n", std::process::id(), host.trim());
    journal.set_len(0).map_err(|err| io_err(&path, &err))?;
    journal
        .write_at(body.as_bytes(), 0)
        .map_err(|err| io_err(&path, &err))?;
    journal.sync_all().map_err(|err| io_err(&path, &err))?;
    Ok(LockGuard {
        _journal: journal,
        _current: current,
    })
}

/// `F_OFD_SETLK` `F_WRLCK` for the whole file. `EINVAL` means this kernel has
/// no open file description locks; that is a failed open, not a fallback.
#[allow(unsafe_code)]
fn ofd_lock_exclusive(file: &File) -> Result<(), rustix::io::Errno> {
    let mut lock = libc::flock {
        l_type: libc::F_WRLCK as libc::c_short,
        l_whence: libc::SEEK_SET as libc::c_short,
        l_start: 0,
        l_len: 0,
        l_pid: 0,
    };
    let rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_OFD_SETLK, &mut lock) };
    if rc == 0 {
        Ok(())
    } else {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EINVAL) {
            Err(rustix::io::Errno::INVAL)
        } else {
            Err(rustix::io::Errno::from_io_error(&err).unwrap_or(rustix::io::Errno::IO))
        }
    }
}

pub(crate) fn lock_edits_root(edits: &Path) -> Result<File, HdfsError> {
    fs::create_dir_all(edits).map_err(|err| io_err(edits, &err))?;
    let fd = rustix::fs::open(edits, OFlags::DIRECTORY | OFlags::CLOEXEC, Mode::empty())
        .map_err(|err| io_err(edits, &std::io::Error::from(err)))?;
    let file = File::from(fd);
    flock(&file, FlockOperation::NonBlockingLockExclusive).map_err(|_| {
        HdfsError::Protocol(format!(
            "{} is locked by another JournalNode",
            edits.display()
        ))
    })?;
    Ok(file)
}

fn lock_failure(path: &Path, err: rustix::io::Errno) -> HdfsError {
    if err == rustix::io::Errno::INVAL {
        return HdfsError::Protocol(format!(
            "cannot lock {}: this kernel rejected F_OFD_SETLK",
            path.display()
        ));
    }
    let io = std::io::Error::from(err);
    if io.kind() == std::io::ErrorKind::WouldBlock
        || io.kind() == std::io::ErrorKind::PermissionDenied
    {
        HdfsError::Protocol(format!(
            "{} is locked by another JournalNode",
            path.display()
        ))
    } else {
        HdfsError::Protocol(format!("cannot lock {}: {io}", path.display()))
    }
}

fn lock_storage(root: &Path) -> Result<LockGuard, HdfsError> {
    let dir = rustix::fs::open(root, OFlags::DIRECTORY | OFlags::CLOEXEC, Mode::empty())
        .map_err(|err| io_err(root, &std::io::Error::from(err)))?;
    let current = openat(
        &dir,
        "current",
        OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|err| io_err(&root.join("current"), &std::io::Error::from(err)))?;
    lock_journal(&dir, File::from(current), root)
}

fn write_version(path: &Path, format: &JournalFormat) -> Result<(), HdfsError> {
    let body = format!(
        "# hdfs-rs journal storage\n\
         layoutVersion={}\n\
         storageType={STORAGE_TYPE}\n\
         namespaceID={}\n\
         clusterID={}\n\
         cTime={}\n",
        format.layout_version, format.namespace_id, format.cluster_id, format.ctime
    );
    write_atomic(path, body.as_bytes())
}

fn read_format(path: &Path, expected: &JournalFormat) -> Result<JournalFormat, HdfsError> {
    let on_disk = read_version(path)?;
    if on_disk.namespace_id != expected.namespace_id || on_disk.cluster_id != expected.cluster_id {
        return Err(HdfsError::Protocol(format!(
            "{} is namespace {} cluster {}",
            path.display(),
            on_disk.namespace_id,
            on_disk.cluster_id
        )));
    }
    Ok(on_disk)
}

pub(crate) fn read_version(path: &Path) -> Result<JournalFormat, HdfsError> {
    let text = fs::read_to_string(path).map_err(|err| io_err(path, &err))?;
    let fields = parse_properties(&text);
    let storage_type = require(&fields, "storageType", path)?;
    if storage_type != STORAGE_TYPE {
        return Err(HdfsError::Protocol(format!(
            "{} storageType is {storage_type}",
            path.display()
        )));
    }
    let namespace_id = require(&fields, "namespaceID", path)?
        .parse::<i32>()
        .map_err(|_| {
            HdfsError::Protocol(format!("{} namespaceID is not an int", path.display()))
        })?;
    let cluster_id = require(&fields, "clusterID", path)?.to_string();
    let layout_version = require(&fields, "layoutVersion", path)?
        .parse::<i32>()
        .map_err(|_| {
            HdfsError::Protocol(format!("{} layoutVersion is not an int", path.display()))
        })?;
    let ctime = require(&fields, "cTime", path)?
        .parse::<i64>()
        .map_err(|_| HdfsError::Protocol(format!("{} cTime is not a long", path.display())))?;
    if !layout_is_supported(layout_version) {
        return Err(HdfsError::Protocol(format!(
            "{} layoutVersion {layout_version} is not a length-prefixed edit log",
            path.display()
        )));
    }
    Ok(JournalFormat {
        namespace_id,
        cluster_id,
        ctime,
        layout_version,
    })
}

fn require<'a>(
    fields: &'a BTreeMap<String, String>,
    key: &str,
    path: &Path,
) -> Result<&'a str, HdfsError> {
    match fields.get(key).map(String::as_str) {
        Some(value) if !value.is_empty() => Ok(value),
        _ => Err(HdfsError::Protocol(format!(
            "{} is missing {key}",
            path.display()
        ))),
    }
}

pub(crate) fn check_name(what: &str, name: &str) -> Result<(), HdfsError> {
    let ok = !name.is_empty()
        && name != "."
        && name != ".."
        && name.len() <= 128
        && name.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_' || byte == b'.'
        });
    if ok {
        Ok(())
    } else {
        Err(HdfsError::InvalidArgument(format!(
            "{what} {name} is not a single path segment"
        )))
    }
}

fn check_cluster_id(cluster_id: &str) -> Result<(), HdfsError> {
    check_name("cluster id", cluster_id)
}

fn temp_path(path: &Path) -> Result<PathBuf, HdfsError> {
    let name = path.file_name().ok_or_else(|| {
        HdfsError::InvalidArgument(format!("{} has no file name", path.display()))
    })?;
    let mut tmp = name.to_os_string();
    tmp.push(".tmp");
    Ok(path.with_file_name(tmp))
}

fn sync_dir(path: &Path) -> Result<(), HdfsError> {
    let dir = File::open(path).map_err(|err| io_err(path, &err))?;
    dir.sync_all().map_err(|err| io_err(path, &err))?;
    Ok(())
}

/// Replace journal files without unlinking `in_use.lock` or anything that is
/// not a JournalNode file. The lock is taken first, so a Java process that
/// still holds it keeps the inode.
pub(crate) fn reformat_in_place(root: &Path) -> Result<(), HdfsError> {
    if !root.exists() {
        return Ok(());
    }
    if !root.is_dir() {
        return Err(HdfsError::Protocol(format!(
            "{} is not a journal directory",
            root.display()
        )));
    }
    let _lock = lock_storage(root)?;
    validate_journal_tree(root)?;
    let current = root.join("current");
    if current.exists() {
        // `current` itself must be a real directory. A symlink would make
        // cleanup follow it into some other tree.
        if !is_real_dir(&current)? {
            return Err(HdfsError::Protocol(format!(
                "{} is not a journal directory",
                current.display()
            )));
        }
        clear_current(&current)?;
        fs::remove_dir(&current).map_err(|err| io_err(&current, &err))?;
    }
    Ok(())
}

/// A directory that is not a symlink. `Path::is_dir` follows links.
fn is_real_dir(path: &Path) -> Result<bool, HdfsError> {
    let kind = fs::symlink_metadata(path)
        .map_err(|err| io_err(path, &err))?
        .file_type();
    Ok(kind.is_dir() && !kind.is_symlink())
}

fn is_real_file(path: &Path) -> Result<bool, HdfsError> {
    let kind = fs::symlink_metadata(path)
        .map_err(|err| io_err(path, &err))?
        .file_type();
    Ok(kind.is_file() && !kind.is_symlink())
}

fn validate_journal_tree(root: &Path) -> Result<(), HdfsError> {
    for entry in fs::read_dir(root).map_err(|err| io_err(root, &err))? {
        let entry = entry.map_err(|err| io_err(root, &err))?;
        let name = entry.file_name();
        let name = name.to_str().unwrap_or("");
        if name != "in_use.lock" && name != "current" {
            return Err(HdfsError::Protocol(format!(
                "{} contains non-journal entry {name}",
                root.display()
            )));
        }
    }
    let current = root.join("current");
    if !current.exists() {
        return Ok(());
    }
    if !current.is_dir() {
        return Err(HdfsError::Protocol(format!(
            "{} is not a directory",
            current.display()
        )));
    }
    if !is_real_dir(&current)? {
        return Err(HdfsError::Protocol(format!(
            "{} is not a journal directory",
            current.display()
        )));
    }
    for entry in fs::read_dir(&current).map_err(|err| io_err(&current, &err))? {
        let entry = entry.map_err(|err| io_err(&current, &err))?;
        let name = entry.file_name();
        let name = name.to_str().unwrap_or("");
        let path = entry.path();
        if name == "paxos" {
            if !is_real_dir(&path)? {
                return Err(HdfsError::Protocol(format!(
                    "{} paxos is not a directory",
                    current.display()
                )));
            }
            validate_paxos(&path)?;
            continue;
        }
        // A recognized name that is a directory or a symlink is not a journal
        // file. Do not open it. A block file can sit underneath.
        if !is_journal_current_file(name) || !is_real_file(&path)? {
            return Err(HdfsError::Protocol(format!(
                "{} contains non-journal entry {name}",
                current.display()
            )));
        }
    }
    Ok(())
}

fn validate_paxos(dir: &Path) -> Result<(), HdfsError> {
    for entry in fs::read_dir(dir).map_err(|err| io_err(dir, &err))? {
        let entry = entry.map_err(|err| io_err(dir, &err))?;
        let name = entry.file_name();
        let name = name.to_str().unwrap_or("");
        if name.parse::<u64>().is_err() || !is_real_file(&entry.path())? {
            return Err(HdfsError::Protocol(format!(
                "{} contains non-journal entry {name}",
                dir.display()
            )));
        }
    }
    Ok(())
}

fn is_journal_current_file(name: &str) -> bool {
    matches!(
        name,
        "VERSION"
            | "last-promised-epoch"
            | "last-writer-epoch"
            | "committed-txid"
            | "seen_txid"
            | "out-of-sync"
    ) || is_edit_filename(name)
}

fn is_edit_filename(name: &str) -> bool {
    let base = name
        .strip_suffix(".trash")
        .or_else(|| name.strip_suffix(".empty"))
        .or_else(|| name.strip_suffix(".stale"))
        .unwrap_or(name);
    let base = base.split(".epoch=").next().unwrap_or(base);
    crate::segment::parse_in_progress_name(base).is_some()
        || crate::segment::parse_finalized_name(base).is_some()
}

/// Delete only regular files whose names are journal files. Never follow a
/// directory or a symlink, even when the name is `VERSION` or an edit log.
fn clear_current(current: &Path) -> Result<(), HdfsError> {
    let entries = fs::read_dir(current)
        .map_err(|err| io_err(current, &err))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| io_err(current, &err))?;
    for entry in entries {
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_str().unwrap_or("");
        if name == "paxos" {
            if !is_real_dir(&path)? {
                return Err(HdfsError::Protocol(format!(
                    "{} contains non-journal entry {name}",
                    current.display()
                )));
            }
            clear_paxos_files(&path)?;
            fs::remove_dir(&path).map_err(|err| io_err(&path, &err))?;
            continue;
        }
        if is_journal_current_file(name) && is_real_file(&path)? {
            fs::remove_file(&path).map_err(|err| io_err(&path, &err))?;
            continue;
        }
        return Err(HdfsError::Protocol(format!(
            "{} contains non-journal entry {name}",
            current.display()
        )));
    }
    Ok(())
}

fn clear_paxos_files(dir: &Path) -> Result<(), HdfsError> {
    let entries = fs::read_dir(dir)
        .map_err(|err| io_err(dir, &err))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| io_err(dir, &err))?;
    for entry in entries {
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_str().unwrap_or("");
        if name.parse::<u64>().is_err() || !is_real_file(&path)? {
            return Err(HdfsError::Protocol(format!(
                "{} contains non-journal entry {name}",
                dir.display()
            )));
        }
        fs::remove_file(&path).map_err(|err| io_err(&path, &err))?;
    }
    Ok(())
}

pub(crate) fn io_err(path: &Path, err: &std::io::Error) -> HdfsError {
    HdfsError::Protocol(format!("{}: {err}", path.display()))
}

fn parse_properties(text: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for line in logical_lines(text) {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with('!') {
            continue;
        }
        if let Some((key, value)) = split_property(trimmed) {
            map.insert(key, value);
        }
    }
    map
}

fn logical_lines(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut continuing = false;
    for raw in text.split('\n') {
        let raw = raw.trim_end_matches('\r');
        let piece = if continuing {
            raw.trim_start_matches([' ', '\t'])
        } else {
            raw
        };
        let (body, continues) = split_continuation(piece);
        current.push_str(body);
        if continues {
            continuing = true;
            continue;
        }
        out.push(std::mem::take(&mut current));
        continuing = false;
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

fn split_continuation(line: &str) -> (&str, bool) {
    let mut count = 0usize;
    for byte in line.bytes().rev() {
        if byte != b'\\' {
            break;
        }
        count += 1;
    }
    if count % 2 == 1 {
        (&line[..line.len() - 1], true)
    } else {
        (line, false)
    }
}

fn split_property(line: &str) -> Option<(String, String)> {
    let mut index = 0;
    let mut escaped = false;
    for ch in line.chars() {
        let width = ch.len_utf8();
        if escaped {
            escaped = false;
            index += width;
            continue;
        }
        if ch == '\\' {
            escaped = true;
            index += width;
            continue;
        }
        if ch == '=' || ch == ':' || ch == ' ' || ch == '\t' || ch == '\u{c}' {
            let key = unescape(&line[..index]);
            if key.is_empty() {
                return None;
            }
            let mut rest = &line[index + width..];
            if ch == ' ' || ch == '\t' || ch == '\u{c}' {
                rest = rest.trim_start_matches([' ', '\t', '\u{c}']);
                if rest.starts_with(['=', ':']) {
                    rest = &rest[1..];
                }
            }
            rest = rest.trim_start_matches([' ', '\t', '\u{c}']);
            return Some((key, unescape(rest)));
        }
        index += width;
    }
    let key = unescape(line);
    if key.is_empty() {
        None
    } else {
        Some((key, String::new()))
    }
}

fn unescape(raw: &str) -> String {
    let mut out = String::new();
    let mut chars = raw.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                let code = u32::from_str_radix(&hex, 16).unwrap_or(0);
                out.push(char::from_u32(code).unwrap_or('\u{fffd}'));
            }
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('t') => out.push('\t'),
            Some('f') => out.push('\u{c}'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::MetadataExt;

    use super::*;

    #[test]
    fn properties_reader_accepts_a_java_version_file() {
        let text = "#Mon Dec 08 06:12:00 UTC 2026\nstorageType=JOURNAL_NODE\nclusterID=CID-ab\nnamespaceID=7\nlayoutVersion=-67\ncTime=0\n";
        let map = parse_properties(text);
        assert_eq!(
            map.get("storageType").map(String::as_str),
            Some("JOURNAL_NODE")
        );
        assert_eq!(map.get("namespaceID").map(String::as_str), Some("7"));
        assert_eq!(map.get("clusterID").map(String::as_str), Some("CID-ab"));
    }

    #[test]
    fn a_symlink_lock_is_not_written() {
        let root = std::env::temp_dir().join(format!("hdfs-jn-lock-link-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let parent = root.parent().unwrap();
        let id = root.file_name().unwrap().to_str().unwrap();
        let _journal =
            crate::Journal::open(parent, id, &JournalFormat::hadoop_3_5(7, "CID-test")).unwrap();
        drop(_journal);
        let block = root.join("block");
        fs::write(&block, b"block-bytes").unwrap();
        fs::remove_file(root.join("in_use.lock")).unwrap();
        std::os::unix::fs::symlink(&block, root.join("in_use.lock")).unwrap();
        let err = crate::Journal::open(parent, id, &JournalFormat::hadoop_3_5(7, "CID-test"));
        assert!(err.is_err());
        assert_eq!(fs::read(&block).unwrap(), b"block-bytes");
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn reformat_keeps_block_files_and_the_lock_inode() {
        let root = std::env::temp_dir().join(format!("hdfs-jn-reformat-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("current")).unwrap();
        fs::write(root.join("in_use.lock"), b"").unwrap();
        fs::write(root.join("current").join("blk_1"), b"block-bytes").unwrap();
        let inode = fs::metadata(root.join("in_use.lock")).unwrap().ino();
        let err = reformat_in_place(&root).unwrap_err();
        assert!(err.to_string().contains("non-journal"), "{err}");
        assert_eq!(
            fs::read(root.join("current").join("blk_1")).unwrap(),
            b"block-bytes"
        );
        assert_eq!(fs::metadata(root.join("in_use.lock")).unwrap().ino(), inode);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn reformat_of_a_journal_does_not_unlink_the_lock() {
        let root = std::env::temp_dir().join(format!("hdfs-jn-reformat-ok-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let _journal = crate::Journal::open(
            root.parent().unwrap(),
            root.file_name().unwrap().to_str().unwrap(),
            &JournalFormat::hadoop_3_5(7, "CID-test"),
        )
        .unwrap();
        drop(_journal);
        let inode = fs::metadata(root.join("in_use.lock")).unwrap().ino();
        let segment = root.join("current").join("last-promised-epoch");
        assert!(segment.is_file());
        reformat_in_place(&root).unwrap();
        assert!(!root.join("current").exists());
        assert_eq!(fs::metadata(root.join("in_use.lock")).unwrap().ino(), inode);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn reformat_refuses_a_lock_held_by_another_process() {
        let root =
            std::env::temp_dir().join(format!("hdfs-jn-reformat-lock-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("current")).unwrap();
        let lock_path = root.join("in_use.lock");
        fs::write(&lock_path, b"").unwrap();
        fs::write(
            root.join("current").join("VERSION"),
            b"storageType=JOURNAL_NODE\n",
        )
        .unwrap();
        let inode = fs::metadata(&lock_path).unwrap().ino();
        let mut child = std::process::Command::new("python3")
            .arg("-c")
            .arg(
                "import fcntl,os,sys,time\nfd=os.open(sys.argv[1], os.O_RDWR)\nfcntl.flock(fd, fcntl.LOCK_EX|fcntl.LOCK_NB)\nsys.stdout.write('locked\\n')\nsys.stdout.flush()\ntime.sleep(30)\n",
            )
            .arg(&lock_path)
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("python3");
        let stdout = child.stdout.as_mut().unwrap();
        let mut buf = [0u8; 7];
        std::io::Read::read_exact(stdout, &mut buf).unwrap();
        assert_eq!(&buf, b"locked\n");
        let err = reformat_in_place(&root).unwrap_err();
        assert!(
            err.to_string().contains("locked") || err.to_string().contains("cannot lock"),
            "{err}"
        );
        assert!(root.join("current").join("VERSION").is_file());
        assert_eq!(fs::metadata(&lock_path).unwrap().ino(), inode);
        let _ = child.kill();
        let _ = child.wait();
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn reformat_does_not_descend_into_a_version_directory_or_symlink() {
        let root =
            std::env::temp_dir().join(format!("hdfs-jn-reformat-dir-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("current")).unwrap();
        fs::write(root.join("in_use.lock"), b"").unwrap();
        let version = root.join("current").join("VERSION");
        fs::create_dir(&version).unwrap();
        let block = version.join("blk_42");
        fs::write(&block, b"block-in-version-dir").unwrap();
        let err = reformat_in_place(&root).unwrap_err();
        assert!(err.to_string().contains("non-journal"), "{err}");
        assert_eq!(fs::read(&block).unwrap(), b"block-in-version-dir");

        let link_root =
            std::env::temp_dir().join(format!("hdfs-jn-reformat-link-{}", std::process::id()));
        let _ = fs::remove_dir_all(&link_root);
        fs::create_dir_all(link_root.join("current")).unwrap();
        fs::write(link_root.join("in_use.lock"), b"").unwrap();
        let outside = link_root.join("block-dir");
        fs::create_dir(&outside).unwrap();
        let linked = outside.join("blk_7");
        fs::write(&linked, b"block-behind-symlink").unwrap();
        std::os::unix::fs::symlink(&outside, link_root.join("current").join("VERSION")).unwrap();
        let err = reformat_in_place(&link_root).unwrap_err();
        assert!(err.to_string().contains("non-journal"), "{err}");
        assert_eq!(fs::read(&linked).unwrap(), b"block-behind-symlink");
        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&link_root);
    }
}
