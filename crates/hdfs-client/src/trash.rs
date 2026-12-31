//! Client-side trash, ported from Hadoop 3.5.0 TrashPolicyDefault and the
//! Delete shell commands (-rm without -skipTrash, -expunge).

use hdfs_proto::vendor::hadoop::hdfs::{
    GetServerDefaultsRequestProto, GetServerDefaultsResponseProto, MkdirsRequestProto,
    MkdirsResponseProto, Rename2RequestProto, Rename2ResponseProto, RenameRequestProto,
    RenameResponseProto,
};
use hdfs_proto::{HdfsError, INodeKind};

use crate::dfs::{list_status, prepare, remove};
use crate::fsops::file_stat;
use crate::rpc::{request, Names, Rpc};

const TRASH_PERM: u32 = 0o700;

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn xml_property(text: &str, key: &str) -> Option<String> {
    let mut rest = text;
    while let Some(start) = rest.find("<property") {
        let end = rest[start..].find("</property>")? + start;
        let block = &rest[start..end];
        if between(block, "<name>", "</name>")
            .map(|n| n.trim() == key)
            .unwrap_or(false)
        {
            return between(block, "<value>", "</value>").map(|v| v.trim().to_string());
        }
        rest = &rest[end + "</property>".len()..];
    }
    None
}

fn between<'a>(s: &'a str, a: &str, b: &str) -> Option<&'a str> {
    let i = s.find(a)? + a.len();
    let j = s[i..].find(b)? + i;
    Some(&s[i..j])
}

/// fs.trash.interval from the client's Hadoop configuration, in minutes.
fn client_trash_interval() -> f64 {
    let mut dirs: Vec<std::path::PathBuf> = Vec::new();
    if let Ok(v) = std::env::var("HADOOP_CONF_DIR") {
        if !v.is_empty() {
            dirs.push(v.into());
        }
    }
    if let Ok(v) = std::env::var("HADOOP_HOME") {
        if !v.is_empty() {
            dirs.push(std::path::PathBuf::from(v).join("etc/hadoop"));
        }
    }
    dirs.push("/etc/hadoop".into());
    for dir in dirs {
        let mut value: Option<String> = None;
        let mut seen = false;
        for file in ["core-default.xml", "core-site.xml", "hdfs-site.xml"] {
            let Ok(text) = std::fs::read_to_string(dir.join(file)) else {
                continue;
            };
            seen = true;
            if let Some(v) = xml_property(&text, "fs.trash.interval") {
                value = Some(v);
            }
        }
        if seen {
            return value
                .and_then(|v| v.trim().parse::<f64>().ok())
                .unwrap_or(0.0);
        }
    }
    0.0
}

fn server_defaults<R: Rpc>(
    names: &mut Names<'_, R>,
) -> Result<GetServerDefaultsResponseProto, HdfsError> {
    request(
        names,
        "getServerDefaults",
        &GetServerDefaultsRequestProto {},
    )
}

fn server_interval<R: Rpc>(names: &mut Names<'_, R>) -> Result<u64, HdfsError> {
    Ok(server_defaults(names)?
        .server_defaults
        .trash_interval
        .unwrap_or(0))
}

/// Whether trash is enabled, honoring a non-zero server interval.
pub fn trash_enabled<R: Rpc>(names: &mut Names<'_, R>) -> Result<bool, HdfsError> {
    if server_interval(names)? != 0 {
        return Ok(true);
    }
    Ok(client_trash_interval() > 0.0)
}

fn snapshot_trash_enabled<R: Rpc>(names: &mut Names<'_, R>) -> bool {
    server_defaults(names)
        .ok()
        .and_then(|d| d.server_defaults.snapshot_trash_root_enabled)
        .unwrap_or(false)
}

fn snapshottable_dirs<R: Rpc>(names: &mut Names<'_, R>) -> Vec<String> {
    let Ok(listing) = crate::fsops::get_snapshottable_dir_listing(names) else {
        return Vec::new();
    };
    listing
        .snapshottable_dir_listing
        .iter()
        .map(|s| {
            let parent = String::from_utf8_lossy(&s.parent_fullpath).to_string();
            let local = String::from_utf8_lossy(&s.dir_status.path).to_string();
            match (parent.as_str(), local.as_str()) {
                ("", "") => "/".to_string(),
                ("", l) => format!("/{l}"),
                (p, "") => format!("/{p}"),
                (p, l) => format!("/{p}/{l}"),
            }
        })
        .collect()
}

fn parent(path: &str) -> &str {
    match path.rsplit_once('/') {
        Some(("", _)) => "/",
        Some((p, _)) => p,
        None => "/",
    }
}

fn name_of(path: &str) -> &str {
    path.trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(path)
}

fn exists<R: Rpc>(names: &mut Names<'_, R>, path: &str) -> Result<bool, HdfsError> {
    match file_stat(names, path) {
        Ok(_) => Ok(true),
        Err(HdfsError::NotFound(_)) => Ok(false),
        Err(err) => Err(err),
    }
}

fn dir_state<R: Rpc>(names: &mut Names<'_, R>, path: &str) -> Result<Option<bool>, HdfsError> {
    match file_stat(names, path) {
        Ok(e) => Ok(Some(e.kind == INodeKind::Directory)),
        Err(HdfsError::NotFound(_)) => Ok(None),
        Err(err) => Err(err),
    }
}

/// DistributedFileSystem.getTrashRoot(path), supporting both snapshot and encryption-zone trash roots.
pub fn trash_root<R: Rpc>(
    names: &mut Names<'_, R>,
    path: Option<&str>,
) -> Result<String, HdfsError> {
    let home = format!("/user/{}/.Trash", names.user);
    let Some(path) = path else {
        return Ok(home);
    };
    let ss_trash = if snapshot_trash_enabled(names) {
        let mut best: Option<String> = None;
        for dir in snapshottable_dirs(names) {
            if (path == dir || dir == "/" || path.starts_with(&format!("{dir}/")))
                && best.as_ref().map(|b| dir.len() > b.len()).unwrap_or(true)
            {
                best = Some(dir);
            }
        }
        best.map(|dir| {
            if dir == "/" {
                format!("/.Trash/{}", names.user)
            } else {
                format!("{dir}/.Trash/{}", names.user)
            }
        })
    } else {
        None
    };

    let parent_src = if path == "/" { "/" } else { parent(path) };
    let ez_trash = crate::crypto::get_ez_for_path(names, parent_src)
        .ok()
        .flatten()
        .map(|ez| {
            if ez.path == "/" {
                format!("/.Trash/{}", names.user)
            } else {
                format!("{}/.Trash/{}", ez.path.trim_end_matches('/'), names.user)
            }
        });

    Ok(match (ss_trash, ez_trash) {
        (Some(s), Some(e)) => {
            if s.len() > e.len() {
                s
            } else {
                e
            }
        }
        (Some(s), None) => s,
        (None, Some(e)) => e,
        (None, None) => home,
    })
}

fn mkdirs_0700<R: Rpc>(names: &mut Names<'_, R>, path: &str) -> Result<bool, HdfsError> {
    let mut probe = path.to_string();
    let mut chain = Vec::new();
    while !probe.is_empty() && probe != "/" {
        chain.push(probe.clone());
        probe = parent(&probe).to_string();
    }
    for p in chain.iter().rev() {
        if let Some(false) = dir_state(names, p)? {
            return Err(HdfsError::AlreadyExists(p.clone()));
        }
    }
    let response: MkdirsResponseProto = request(
        names,
        "mkdirs",
        &MkdirsRequestProto {
            src: path.to_string(),
            masked: crate::dfs::perm(TRASH_PERM),
            create_parent: true,
            unmasked: None,
        },
    )?;
    Ok(response.result)
}

fn rename_to_trash<R: Rpc>(
    names: &mut Names<'_, R>,
    src: &str,
    dst: &str,
) -> Result<(), HdfsError> {
    let _: Rename2ResponseProto = request(
        names,
        "rename2",
        &Rename2RequestProto {
            src: src.to_string(),
            dst: dst.to_string(),
            overwrite_dest: false,
            move_to_trash: Some(true),
        },
    )?;
    Ok(())
}

/// TrashPolicyDefault.moveToTrash. False means the shell deletes the path.
pub fn move_to_trash<R: Rpc>(names: &mut Names<'_, R>, raw: &str) -> Result<bool, HdfsError> {
    if !trash_enabled(names)? {
        return Ok(false);
    }
    let path = prepare(names, raw)?;
    file_stat(names, &path)?;
    let trash_root = trash_root(names, Some(&path))?;
    let trash_current = format!("{trash_root}/Current");
    if path == trash_root || path.starts_with(&format!("{trash_root}/")) {
        return Ok(false);
    }
    let root_parent = parent(&trash_root).to_string();
    let contains = root_parent == path
        || (root_parent.starts_with(&path)
            && (path == "/" || root_parent.as_bytes().get(path.len()) == Some(&b'/')));
    if contains {
        return Err(HdfsError::Protocol(format!(
            "Cannot move \"{path}\" to the trash, as it contains the trash"
        )));
    }
    let mut trash_path = format!("{trash_current}{path}");
    let mut base = format!("{trash_current}{}", parent(&path));
    if parent(&path) == "/" {
        base = trash_current.clone();
    }
    let mut cause: Option<HdfsError> = None;
    let mut i = 0;
    while i < 2 {
        match mkdirs_0700(names, &base) {
            Ok(false) => return Ok(false),
            Ok(true) => {}
            Err(HdfsError::AlreadyExists(_)) | Err(HdfsError::NotADirectory(_)) => {
                let mut existing = base.clone();
                while !exists(names, &existing)? {
                    existing = parent(&existing).to_string();
                }
                let stamp = now_ms();
                base = base.replacen(&existing, &format!("{existing}{stamp}"), 1);
                trash_path = format!("{base}/{}", name_of(&trash_path));
                continue;
            }
            Err(err) => {
                cause = Some(err);
                break;
            }
        }
        let orig = trash_path.clone();
        while exists(names, &trash_path)? {
            trash_path = format!("{orig}{}", now_ms());
        }
        match rename_to_trash(names, &path, &trash_path) {
            Ok(()) => return Ok(true),
            Err(err) => cause = Some(err),
        }
        i += 1;
    }
    Err(HdfsError::Protocol(format!(
        "Failed to move {path} to trash {trash_path}: {}",
        cause.map(|c| c.to_string()).unwrap_or_default()
    )))
}

fn trash_roots<R: Rpc>(
    names: &mut Names<'_, R>,
    all_users: bool,
) -> Result<Vec<String>, HdfsError> {
    let mut roots = Vec::new();
    if all_users {
        if let Ok(listing) = list_status(names, "/user") {
            for e in listing.entries {
                if e.kind == INodeKind::Directory {
                    let tp = format!("{}/.Trash", e.path.trim_end_matches('/'));
                    if exists(names, &tp)? {
                        roots.push(tp);
                    }
                }
            }
        }
    } else {
        let tp = format!("/user/{}/.Trash", names.user);
        if exists(names, &tp)? {
            roots.push(tp);
        }
    }
    if let Ok(zones) = crate::crypto::list_encryption_zones(names) {
        for ez in zones {
            let base = if ez.path == "/" {
                "/.Trash".to_string()
            } else {
                format!("{}/.Trash", ez.path.trim_end_matches('/'))
            };
            if !exists(names, &base)? {
                continue;
            }
            if all_users {
                if let Ok(listing) = list_status(names, &base) {
                    for c in listing.entries {
                        if !roots.contains(&c.path) {
                            roots.push(c.path);
                        }
                    }
                }
            } else {
                let tp = format!("{base}/{}", names.user);
                if exists(names, &tp)? && !roots.contains(&tp) {
                    roots.push(tp);
                }
            }
        }
    }
    if snapshot_trash_enabled(names) {
        for dir in snapshottable_dirs(names) {
            let base = if dir == "/" {
                "/.Trash".to_string()
            } else {
                format!("{dir}/.Trash")
            };
            if !exists(names, &base)? {
                continue;
            }
            if all_users {
                if let Ok(listing) = list_status(names, &base) {
                    for c in listing.entries {
                        roots.push(c.path);
                    }
                }
            } else {
                let tp = format!("{base}/{}", names.user);
                if exists(names, &tp)? {
                    roots.push(tp);
                }
            }
        }
    }
    Ok(roots)
}

fn deletion_interval_ms<R: Rpc>(names: &mut Names<'_, R>) -> Result<i64, HdfsError> {
    let server = server_interval(names)?;
    let minutes = if server != 0 {
        server as f64
    } else {
        client_trash_interval()
    };
    let minutes = if minutes < 0.0 { 0.0 } else { minutes };
    Ok((minutes * 60_000.0) as i64)
}

fn delete_checkpoints<R: Rpc>(
    names: &mut Names<'_, R>,
    root: &str,
    immediately: bool,
    interval_ms: i64,
) -> Result<(), HdfsError> {
    let listing = match list_status(names, root) {
        Ok(l) => l,
        Err(HdfsError::NotFound(_)) => return Ok(()),
        Err(err) => return Err(err),
    };
    let now = now_ms() as i64;
    for entry in listing.entries {
        let path = entry.path.clone();
        let name = name_of(&path).to_string();
        if name == "Current" {
            continue;
        }
        if let Some(time) = crate::trash_time::checkpoint_time(&name) {
            if now - interval_ms > time || immediately {
                let _ = remove(names, &path, true);
            }
        }
    }
    Ok(())
}

fn create_checkpoint<R: Rpc>(names: &mut Names<'_, R>, root: &str) -> Result<(), HdfsError> {
    let current = format!("{root}/Current");
    if !exists(names, &current)? {
        return Ok(());
    }
    let base = format!(
        "{root}/{}",
        crate::trash_time::checkpoint_name(now_ms() as i64)
    );
    let mut checkpoint = base.clone();
    let mut attempt = 0;
    loop {
        if exists(names, &checkpoint)? {
            attempt += 1;
            if attempt > 1000 {
                return Err(HdfsError::Protocol(format!(
                    "Failed to checkpoint trash: {checkpoint}"
                )));
            }
            checkpoint = format!("{base}-{attempt}");
            continue;
        }
        let response: RenameResponseProto = request(
            names,
            "rename",
            &RenameRequestProto {
                src: current.clone(),
                dst: checkpoint.clone(),
            },
        )?;
        if response.result || !exists(names, &current)? {
            return Ok(());
        }
        attempt += 1;
        checkpoint = format!("{base}-{attempt}");
    }
}

/// hdfs dfs -expunge [-immediate].
pub fn expunge<R: Rpc>(names: &mut Names<'_, R>, immediate: bool) -> Result<(), HdfsError> {
    let interval = deletion_interval_ms(names)?;
    let roots = trash_roots(names, false)?;
    if immediate {
        for root in &roots {
            create_checkpoint(names, root)?;
        }
        for root in &roots {
            delete_checkpoints(names, root, true, interval)?;
        }
    } else {
        for root in &roots {
            delete_checkpoints(names, root, false, interval)?;
        }
        for root in &roots {
            create_checkpoint(names, root)?;
        }
    }
    Ok(())
}
