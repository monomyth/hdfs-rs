use hdfs_client::{
    append_bytes, cat, content_summary, create_empty, file_stat, format_entry, get, list_status,
    mkdir, put, put_bytes, read_local, read_range, remove, rename, set_owner, set_permission,
    set_replication, Blocks, Entry, Names, Rpc,
};
use hdfs_proto::HdfsError;
use hdfs_proto::INodeKind;

use crate::dfs_fmt::{
    basename, count_header, format_count, format_du_table, format_entry_sized, format_size,
    format_stat, join_path, parse_mode, parse_owner_group,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DfsOp {
    Ls {
        path: String,
        recursive: bool,
        human: bool,
    },
    Put {
        local: String,
        remote: String,
    },
    Get {
        remote: String,
        local: String,
    },
    Mkdir {
        parents: bool,
        paths: Vec<String>,
    },
    Rm {
        recursive: bool,
        force: bool,
        paths: Vec<String>,
    },
    Cat {
        paths: Vec<String>,
    },
    SetRep {
        replication: u16,
        wait: bool,
        recursive: bool,
        paths: Vec<String>,
    },
    Mv {
        sources: Vec<String>,
        dest: String,
    },
    Cp {
        sources: Vec<String>,
        dest: String,
        overwrite: bool,
    },
    Chmod {
        recursive: bool,
        mode: String,
        paths: Vec<String>,
    },
    Chown {
        recursive: bool,
        owner: Option<String>,
        group: Option<String>,
        paths: Vec<String>,
    },
    Chgrp {
        recursive: bool,
        group: String,
        paths: Vec<String>,
    },
    Du {
        summary: bool,
        human: bool,
        header: bool,
        paths: Vec<String>,
    },
    Count {
        quota: bool,
        human: bool,
        header: bool,
        paths: Vec<String>,
    },
    Stat {
        format: String,
        paths: Vec<String>,
    },
    Test {
        flag: char,
        path: String,
    },
    Touchz {
        paths: Vec<String>,
    },
    Touch {
        paths: Vec<String>,
        no_create: bool,
    },
    Rmdir {
        ignore_non_empty: bool,
        paths: Vec<String>,
    },
    Tail {
        path: String,
    },
    Head {
        path: String,
    },
    AppendToFile {
        sources: Vec<String>,
        dest: String,
        new_block: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DfsOutput {
    pub stdout: Vec<u8>,
    pub code: u8,
}

impl DfsOutput {
    fn ok(stdout: Vec<u8>) -> Self {
        Self { stdout, code: 0 }
    }
}

pub fn parse_dfs(args: &[String]) -> Result<DfsOp, String> {
    let Some((command, rest)) = args.split_first() else {
        return Err(usage());
    };
    match command.as_str() {
        "-ls" => parse_ls(rest),
        "-put" => parse_put(rest),
        "-get" => parse_get(rest),
        "-mkdir" => parse_mkdir(rest),
        "-rm" => parse_rm(rest),
        "-cat" => parse_cat(rest),
        "-setrep" => parse_setrep(rest),
        "-mv" => parse_mv(rest),
        "-cp" => parse_cp(rest),
        "-chmod" => parse_chmod(rest),
        "-chown" => parse_chown(rest),
        "-chgrp" => parse_chgrp(rest),
        "-du" => parse_du(rest),
        "-count" => parse_count(rest),
        "-stat" => parse_stat(rest),
        "-test" => parse_test(rest),
        "-touchz" => parse_touchz(rest),
        "-touch" => parse_touch(rest),
        "-rmdir" => parse_rmdir(rest),
        "-tail" => parse_one_path(rest, "-tail"),
        "-head" => parse_one_path(rest, "-head"),
        "-appendToFile" => parse_append(rest),
        other => Err(format!(
            "unknown dfs command {other}; expected -ls, -put, -get, -mkdir, -rm, -cat, -setrep, -mv, -cp, -chmod, -chown, -chgrp, -du, -count, -stat, -test, -touchz, -touch, -rmdir, -tail, -head, or -appendToFile"
        )),
    }
}

pub fn execute_dfs<R: Rpc, B: Blocks>(
    op: &DfsOp,
    names: &mut Names<'_, R>,
    blocks: &mut B,
) -> Result<DfsOutput, HdfsError> {
    match op {
        DfsOp::Ls {
            path,
            recursive,
            human,
        } => Ok(DfsOutput::ok(ls_text(names, path, *recursive, *human)?)),
        DfsOp::Put { local, remote } => {
            put(names, blocks, local, remote)?;
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Get { remote, local } => {
            get(names, blocks, remote, local)?;
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Mkdir { parents, paths } => {
            for path in paths {
                mkdir(names, path, *parents)?;
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Rm {
            recursive,
            force,
            paths,
        } => {
            for path in paths {
                match remove(names, path, *recursive) {
                    Err(HdfsError::NotFound(_)) if *force => {}
                    other => other?,
                }
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Cat { paths } => {
            let mut out = Vec::new();
            for path in paths {
                out.extend(cat(names, blocks, path)?);
            }
            Ok(DfsOutput::ok(out))
        }
        DfsOp::SetRep {
            replication,
            wait,
            recursive,
            paths,
        } => {
            let mut out = String::new();
            for path in paths {
                apply_setrep(names, path, *replication, *wait, *recursive, &mut out)?;
            }
            Ok(DfsOutput::ok(out.into_bytes()))
        }
        DfsOp::Mv { sources, dest } => {
            mv_paths(names, sources, dest)?;
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Cp {
            sources,
            dest,
            overwrite,
        } => {
            cp_paths(names, blocks, sources, dest, *overwrite)?;
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Chmod {
            recursive,
            mode,
            paths,
        } => {
            for path in paths {
                chmod_path(names, path, mode, *recursive)?;
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Chown {
            recursive,
            owner,
            group,
            paths,
        } => {
            for path in paths {
                chown_path(names, path, owner.as_deref(), group.as_deref(), *recursive)?;
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Chgrp {
            recursive,
            group,
            paths,
        } => {
            for path in paths {
                chown_path(names, path, None, Some(group), *recursive)?;
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Du {
            summary,
            human,
            header,
            paths,
        } => Ok(DfsOutput::ok(
            du_text(names, paths, *summary, *human, *header)?.into_bytes(),
        )),
        DfsOp::Count {
            quota,
            human,
            header,
            paths,
        } => Ok(DfsOutput::ok(
            count_text(names, paths, *quota, *human, *header)?.into_bytes(),
        )),
        DfsOp::Stat { format, paths } => {
            let mut out = String::new();
            for path in paths {
                let entry = file_stat(names, path)?;
                let line = format_stat(&entry, format).map_err(HdfsError::InvalidArgument)?;
                out.push_str(&line);
                out.push('\n');
            }
            Ok(DfsOutput::ok(out.into_bytes()))
        }
        DfsOp::Test { flag, path } => Ok(DfsOutput {
            stdout: Vec::new(),
            code: if test_path(names, path, *flag)? { 0 } else { 1 },
        }),
        DfsOp::Touchz { paths } => {
            for path in paths {
                touchz_path(names, path)?;
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Touch { paths, no_create } => {
            for path in paths {
                touch_path(names, path, *no_create)?;
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Rmdir {
            ignore_non_empty,
            paths,
        } => {
            for path in paths {
                rmdir_path(names, path, *ignore_non_empty)?;
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Tail { path } => {
            let entry = file_stat(names, path)?;
            if entry.kind != INodeKind::File {
                return Err(HdfsError::NotAFile(path.clone()));
            }
            let start = entry.length.saturating_sub(1024);
            Ok(DfsOutput::ok(read_range(
                names,
                blocks,
                path,
                start,
                entry.length - start,
            )?))
        }
        DfsOp::Head { path } => {
            let entry = file_stat(names, path)?;
            if entry.kind != INodeKind::File {
                return Err(HdfsError::NotAFile(path.clone()));
            }
            Ok(DfsOutput::ok(read_range(names, blocks, path, 0, 1024)?))
        }
        DfsOp::AppendToFile {
            sources,
            dest,
            new_block,
        } => {
            for source in sources {
                let data = read_local(source)?;
                append_bytes(names, blocks, dest, &data, *new_block)?;
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
    }
}

fn ls_text<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    recursive: bool,
    human: bool,
) -> Result<Vec<u8>, HdfsError> {
    let listing = list_status(names, path)?;
    let mut lines = Vec::new();
    if listing.directory {
        if !recursive {
            lines.push(format!("Found {} items", listing.entries.len()));
        }
        for entry in &listing.entries {
            lines.push(format_ls_entry(entry, human));
            if recursive && entry.kind == INodeKind::Directory {
                let nested = ls_text(names, &entry.path, true, human)?;
                let text = String::from_utf8_lossy(&nested);
                for line in text.lines() {
                    lines.push(line.to_string());
                }
            }
        }
    } else {
        for entry in &listing.entries {
            lines.push(format_ls_entry(entry, human));
        }
    }
    let mut text = lines.join("\n");
    if !text.is_empty() {
        text.push('\n');
    }
    Ok(text.into_bytes())
}

fn format_ls_entry(entry: &Entry, human: bool) -> String {
    if human {
        format_entry_sized(entry, true)
    } else {
        format_entry(entry)
    }
}

fn mv_paths<R: Rpc>(
    names: &mut Names<'_, R>,
    sources: &[String],
    dest: &str,
) -> Result<(), HdfsError> {
    let dest_stat = file_stat(names, dest).ok();
    if sources.len() > 1
        && dest_stat
            .as_ref()
            .is_none_or(|entry| entry.kind != INodeKind::Directory)
    {
        return Err(HdfsError::InvalidArgument(
            "mv: destination must be a directory when moving multiple sources".into(),
        ));
    }
    for src in sources {
        let target = dest_target(dest, dest_stat.as_ref(), src);
        rename(names, src, &target, false)?;
    }
    Ok(())
}

fn cp_paths<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    sources: &[String],
    dest: &str,
    overwrite: bool,
) -> Result<(), HdfsError> {
    let dest_stat = file_stat(names, dest).ok();
    if sources.len() > 1
        && dest_stat
            .as_ref()
            .is_none_or(|entry| entry.kind != INodeKind::Directory)
    {
        return Err(HdfsError::InvalidArgument(
            "cp: destination must be a directory when copying multiple sources".into(),
        ));
    }
    for src in sources {
        let target = dest_target(dest, dest_stat.as_ref(), src);
        copy_one(names, blocks, src, &target, overwrite)?;
    }
    Ok(())
}

fn dest_target(dest: &str, dest_stat: Option<&Entry>, src: &str) -> String {
    if dest_stat.is_some_and(|entry| entry.kind == INodeKind::Directory) {
        join_path(dest, basename(src))
    } else {
        dest.to_string()
    }
}

fn copy_one<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    src: &str,
    dest: &str,
    overwrite: bool,
) -> Result<(), HdfsError> {
    let status = file_stat(names, src)?;
    if status.kind == INodeKind::Directory {
        match file_stat(names, dest) {
            Ok(existing) if existing.kind != INodeKind::Directory => {
                return Err(HdfsError::AlreadyExists(dest.to_string()));
            }
            Ok(_) => {}
            Err(HdfsError::NotFound(_)) => mkdir(names, dest, true)?,
            Err(err) => return Err(err),
        }
        let listing = list_status(names, src)?;
        for child in listing.entries {
            copy_one(
                names,
                blocks,
                &child.path,
                &join_path(dest, basename(&child.path)),
                overwrite,
            )?;
        }
        return Ok(());
    }
    if status.kind != INodeKind::File {
        return Err(HdfsError::NotAFile(src.to_string()));
    }
    match file_stat(names, dest) {
        Ok(_) if !overwrite => return Err(HdfsError::AlreadyExists(dest.to_string())),
        Ok(_) => {
            remove(names, dest, false)?;
        }
        Err(HdfsError::NotFound(_)) => {}
        Err(err) => return Err(err),
    }
    let data = cat(names, blocks, src)?;
    put_bytes(names, blocks, dest, &data, false)
}

fn chmod_path<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    spec: &str,
    recursive: bool,
) -> Result<(), HdfsError> {
    let entry = file_stat(names, path)?;
    let mode = parse_mode(spec, entry.permission).map_err(HdfsError::InvalidArgument)?;
    set_permission(names, path, mode)?;
    if recursive && entry.kind == INodeKind::Directory {
        for child in list_status(names, path)?.entries {
            chmod_path(names, &child.path, spec, true)?;
        }
    }
    Ok(())
}

fn chown_path<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    owner: Option<&str>,
    group: Option<&str>,
    recursive: bool,
) -> Result<(), HdfsError> {
    set_owner(names, path, owner, group)?;
    if recursive {
        let entry = file_stat(names, path)?;
        if entry.kind == INodeKind::Directory {
            for child in list_status(names, path)?.entries {
                chown_path(names, &child.path, owner, group, true)?;
            }
        }
    }
    Ok(())
}

fn du_text<R: Rpc>(
    names: &mut Names<'_, R>,
    paths: &[String],
    summary: bool,
    human: bool,
    header: bool,
) -> Result<String, HdfsError> {
    let mut rows = Vec::new();
    for path in paths {
        let entry = file_stat(names, path)?;
        if !summary && entry.kind == INodeKind::Directory {
            for child in list_status(names, path)?.entries {
                rows.push(du_row(names, &child.path, human)?);
            }
        } else {
            rows.push(du_row(names, path, human)?);
        }
    }
    Ok(format_du_table(&rows, header))
}

fn du_row<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    human: bool,
) -> Result<(String, String, String), HdfsError> {
    let summary = content_summary(names, path)?;
    Ok((
        format_size(summary.length, human),
        format_size(summary.space_consumed, human),
        path.to_string(),
    ))
}

fn count_text<R: Rpc>(
    names: &mut Names<'_, R>,
    paths: &[String],
    quota: bool,
    human: bool,
    header: bool,
) -> Result<String, HdfsError> {
    let mut out = String::new();
    if header {
        out.push_str(&count_header(quota));
        out.push('\n');
    }
    for path in paths {
        let summary = content_summary(names, path)?;
        out.push_str(&format_count(&summary, quota, human));
        out.push_str(path);
        out.push('\n');
    }
    Ok(out)
}

fn test_path<R: Rpc>(names: &mut Names<'_, R>, path: &str, flag: char) -> Result<bool, HdfsError> {
    match file_stat(names, path) {
        Err(HdfsError::NotFound(_)) => Ok(false),
        Err(err) => Err(err),
        Ok(entry) => Ok(match flag {
            'e' => true,
            'd' => entry.kind == INodeKind::Directory,
            'f' => entry.kind == INodeKind::File,
            's' => entry.length > 0,
            'z' => entry.length == 0,
            _ => false,
        }),
    }
}

fn touchz_path<R: Rpc>(names: &mut Names<'_, R>, path: &str) -> Result<(), HdfsError> {
    match file_stat(names, path) {
        Ok(entry) if entry.kind == INodeKind::Directory => {
            Err(HdfsError::InvalidArgument(format!("{path} is a directory")))
        }
        Ok(entry) if entry.length != 0 => Err(HdfsError::InvalidArgument(format!(
            "{path} is not a zero-length file"
        ))),
        Ok(_) => Ok(()),
        Err(HdfsError::NotFound(_)) => create_empty(names, path),
        Err(err) => Err(err),
    }
}

fn touch_path<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    no_create: bool,
) -> Result<(), HdfsError> {
    match file_stat(names, path) {
        Ok(_) => Ok(()),
        Err(HdfsError::NotFound(_)) if no_create => Ok(()),
        Err(HdfsError::NotFound(_)) => create_empty(names, path),
        Err(err) => Err(err),
    }
}

fn rmdir_path<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    ignore_non_empty: bool,
) -> Result<(), HdfsError> {
    let entry = file_stat(names, path)?;
    if entry.kind != INodeKind::Directory {
        return Err(HdfsError::NotADirectory(path.to_string()));
    }
    let listing = list_status(names, path)?;
    if !listing.entries.is_empty() {
        if ignore_non_empty {
            return Ok(());
        }
        return Err(HdfsError::DirectoryNotEmpty(path.to_string()));
    }
    remove(names, path, false)
}

fn apply_setrep<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    replication: u16,
    wait: bool,
    recursive: bool,
    out: &mut String,
) -> Result<(), HdfsError> {
    if recursive {
        let listing = list_status(names, path)?;
        if listing.directory {
            for entry in listing.entries {
                if entry.kind == INodeKind::Directory {
                    apply_setrep(names, &entry.path, replication, wait, true, out)?;
                } else if set_replication(names, &entry.path, replication, wait)? {
                    out.push_str(&format!("Replication {replication} set: {}\n", entry.path));
                }
            }
            return Ok(());
        }
    }
    if set_replication(names, path, replication, wait)? {
        out.push_str(&format!("Replication {replication} set: {path}\n"));
    }
    Ok(())
}

fn usage() -> String {
    "usage: hdfs dfs -ls|-put|-get|-mkdir|-rm|-cat|-setrep|-mv|-cp|-chmod|-chown|-chgrp|-du|-count|-stat|-test|-touchz|-touch|-rmdir|-tail|-head|-appendToFile ...".to_string()
}

fn parse_ls(args: &[String]) -> Result<DfsOp, String> {
    let mut recursive = false;
    let mut human = false;
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-R" | "-r" => recursive = true,
            "-h" => human = true,
            "-Rh" | "-hR" | "-rh" | "-hr" => {
                recursive = true;
                human = true;
            }
            flag if flag.starts_with('-') => {
                return Err(format!("unknown ls flag {flag}"));
            }
            path => paths.push(path.to_string()),
        }
    }
    let path = match paths.as_slice() {
        [] => "/".to_string(),
        [path] => path.clone(),
        _ => return Err("usage: hdfs dfs -ls [-R] [-h] [path]".into()),
    };
    Ok(DfsOp::Ls {
        path,
        recursive,
        human,
    })
}

fn parse_put(args: &[String]) -> Result<DfsOp, String> {
    match args {
        [local, remote] if !local.starts_with('-') && !remote.starts_with('-') => Ok(DfsOp::Put {
            local: local.clone(),
            remote: remote.clone(),
        }),
        _ => Err("usage: hdfs dfs -put <local> <remote>".into()),
    }
}

fn parse_get(args: &[String]) -> Result<DfsOp, String> {
    match args {
        [remote, local] if !remote.starts_with('-') && !local.starts_with('-') => Ok(DfsOp::Get {
            remote: remote.clone(),
            local: local.clone(),
        }),
        _ => Err("usage: hdfs dfs -get <remote> <local>".into()),
    }
}

fn parse_mkdir(args: &[String]) -> Result<DfsOp, String> {
    let mut parents = false;
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-p" => parents = true,
            flag if flag.starts_with('-') => {
                return Err(format!("unknown mkdir flag {flag}"));
            }
            path => paths.push(path.to_string()),
        }
    }
    if paths.is_empty() {
        return Err("usage: hdfs dfs -mkdir [-p] <path>...".into());
    }
    Ok(DfsOp::Mkdir { parents, paths })
}

fn parse_rm(args: &[String]) -> Result<DfsOp, String> {
    let mut recursive = false;
    let mut force = false;
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-r" | "-R" => recursive = true,
            "-f" => force = true,
            "-rf" | "-fr" | "-Rf" | "-fR" | "-r -f" => {
                recursive = true;
                force = true;
            }
            flag if flag.starts_with('-') => {
                return Err(format!("unknown rm flag {flag}"));
            }
            path => paths.push(path.to_string()),
        }
    }
    if paths.is_empty() {
        return Err("usage: hdfs dfs -rm [-r|-R] [-f] <path>...".into());
    }
    Ok(DfsOp::Rm {
        recursive,
        force,
        paths,
    })
}

fn parse_cat(args: &[String]) -> Result<DfsOp, String> {
    if args.is_empty() || args.iter().any(|arg| arg.starts_with('-')) {
        return Err("usage: hdfs dfs -cat <path>...".into());
    }
    Ok(DfsOp::Cat {
        paths: args.to_vec(),
    })
}

fn parse_setrep(args: &[String]) -> Result<DfsOp, String> {
    let mut wait = false;
    let mut recursive = false;
    let mut positional = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-w" => wait = true,
            "-R" | "-r" => recursive = true,
            "-wR" | "-Rw" | "-wr" | "-rw" => {
                wait = true;
                recursive = true;
            }
            flag if flag.starts_with('-') => {
                return Err(format!("unknown setrep flag {flag}"));
            }
            value => positional.push(value.to_string()),
        }
    }
    let Some((rep_str, paths)) = positional.split_first() else {
        return Err("usage: hdfs dfs -setrep [-w] [-R] <rep> <path>...".into());
    };
    if paths.is_empty() {
        return Err("usage: hdfs dfs -setrep [-w] [-R] <rep> <path>...".into());
    }
    let replication: u16 = rep_str
        .parse()
        .map_err(|_| format!("invalid replication factor {rep_str}"))?;
    if replication == 0 {
        return Err("replication factor must be at least 1".into());
    }
    Ok(DfsOp::SetRep {
        replication,
        wait,
        recursive,
        paths: paths.to_vec(),
    })
}

fn parse_mv(args: &[String]) -> Result<DfsOp, String> {
    let paths = positional(args, "mv")?;
    let Some((dest, sources)) = paths.split_last() else {
        return Err("usage: hdfs dfs -mv <src>... <dst>".into());
    };
    if sources.is_empty() {
        return Err("usage: hdfs dfs -mv <src>... <dst>".into());
    }
    Ok(DfsOp::Mv {
        sources: sources.to_vec(),
        dest: dest.clone(),
    })
}

fn parse_cp(args: &[String]) -> Result<DfsOp, String> {
    let mut overwrite = false;
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-f" => overwrite = true,
            flag if flag.starts_with('-') => return Err(format!("unknown cp flag {flag}")),
            path => paths.push(path.to_string()),
        }
    }
    let Some((dest, sources)) = paths.split_last() else {
        return Err("usage: hdfs dfs -cp [-f] <src>... <dst>".into());
    };
    if sources.is_empty() {
        return Err("usage: hdfs dfs -cp [-f] <src>... <dst>".into());
    }
    Ok(DfsOp::Cp {
        sources: sources.to_vec(),
        dest: dest.clone(),
        overwrite,
    })
}

fn parse_chmod(args: &[String]) -> Result<DfsOp, String> {
    let mut recursive = false;
    let mut positional = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-R" | "-r" => recursive = true,
            flag if flag.starts_with('-') && flag != "-" => {
                return Err(format!("unknown chmod flag {flag}"));
            }
            value => positional.push(value.to_string()),
        }
    }
    let Some((mode, paths)) = positional.split_first() else {
        return Err("usage: hdfs dfs -chmod [-R] <mode> <path>...".into());
    };
    if paths.is_empty() {
        return Err("usage: hdfs dfs -chmod [-R] <mode> <path>...".into());
    }
    Ok(DfsOp::Chmod {
        recursive,
        mode: mode.clone(),
        paths: paths.to_vec(),
    })
}

fn parse_chown(args: &[String]) -> Result<DfsOp, String> {
    let mut recursive = false;
    let mut positional = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-R" | "-r" => recursive = true,
            flag if flag.starts_with('-') => return Err(format!("unknown chown flag {flag}")),
            value => positional.push(value.to_string()),
        }
    }
    let Some((spec, paths)) = positional.split_first() else {
        return Err("usage: hdfs dfs -chown [-R] [owner][:group] <path>...".into());
    };
    if paths.is_empty() {
        return Err("usage: hdfs dfs -chown [-R] [owner][:group] <path>...".into());
    }
    let (owner, group) = parse_owner_group(spec)?;
    Ok(DfsOp::Chown {
        recursive,
        owner,
        group,
        paths: paths.to_vec(),
    })
}

fn parse_chgrp(args: &[String]) -> Result<DfsOp, String> {
    let mut recursive = false;
    let mut positional = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-R" | "-r" => recursive = true,
            flag if flag.starts_with('-') => return Err(format!("unknown chgrp flag {flag}")),
            value => positional.push(value.to_string()),
        }
    }
    let Some((group, paths)) = positional.split_first() else {
        return Err("usage: hdfs dfs -chgrp [-R] <group> <path>...".into());
    };
    if paths.is_empty() || group.is_empty() {
        return Err("usage: hdfs dfs -chgrp [-R] <group> <path>...".into());
    }
    Ok(DfsOp::Chgrp {
        recursive,
        group: group.clone(),
        paths: paths.to_vec(),
    })
}

fn parse_du(args: &[String]) -> Result<DfsOp, String> {
    let mut summary = false;
    let mut human = false;
    let mut header = false;
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-s" => summary = true,
            "-h" => human = true,
            "-v" => header = true,
            flag if flag.starts_with('-') => return Err(format!("unknown du flag {flag}")),
            path => paths.push(path.to_string()),
        }
    }
    if paths.is_empty() {
        paths.push("/".into());
    }
    Ok(DfsOp::Du {
        summary,
        human,
        header,
        paths,
    })
}

fn parse_count(args: &[String]) -> Result<DfsOp, String> {
    let mut quota = false;
    let mut human = false;
    let mut header = false;
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-q" => quota = true,
            "-h" => human = true,
            "-v" => header = true,
            flag if flag.starts_with('-') => return Err(format!("unknown count flag {flag}")),
            path => paths.push(path.to_string()),
        }
    }
    if paths.is_empty() {
        return Err("usage: hdfs dfs -count [-q] [-h] [-v] <path>...".into());
    }
    Ok(DfsOp::Count {
        quota,
        human,
        header,
        paths,
    })
}

fn parse_stat(args: &[String]) -> Result<DfsOp, String> {
    if args.is_empty() {
        return Err("usage: hdfs dfs -stat [format] <path>...".into());
    }
    let (format, paths) = if args[0].contains('%') {
        (args[0].clone(), args[1..].to_vec())
    } else {
        ("%y".into(), args.to_vec())
    };
    if paths.is_empty() {
        return Err("usage: hdfs dfs -stat [format] <path>...".into());
    }
    Ok(DfsOp::Stat { format, paths })
}

fn parse_test(args: &[String]) -> Result<DfsOp, String> {
    match args {
        [flag, path] if flag.starts_with('-') && flag.len() == 2 => {
            let ch = flag.chars().nth(1).unwrap_or(' ');
            if matches!(ch, 'e' | 'd' | 'f' | 's' | 'z') {
                Ok(DfsOp::Test {
                    flag: ch,
                    path: path.clone(),
                })
            } else {
                Err("usage: hdfs dfs -test -[edfsz] <path>".into())
            }
        }
        _ => Err("usage: hdfs dfs -test -[edfsz] <path>".into()),
    }
}

fn parse_touchz(args: &[String]) -> Result<DfsOp, String> {
    let paths = positional(args, "touchz")?;
    if paths.is_empty() {
        return Err("usage: hdfs dfs -touchz <path>...".into());
    }
    Ok(DfsOp::Touchz { paths })
}

fn parse_touch(args: &[String]) -> Result<DfsOp, String> {
    let mut no_create = false;
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-c" => no_create = true,
            flag if flag.starts_with('-') => return Err(format!("unknown touch flag {flag}")),
            path => paths.push(path.to_string()),
        }
    }
    if paths.is_empty() {
        return Err("usage: hdfs dfs -touch [-c] <path>...".into());
    }
    Ok(DfsOp::Touch { paths, no_create })
}

fn parse_rmdir(args: &[String]) -> Result<DfsOp, String> {
    let mut ignore_non_empty = false;
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "--ignore-fail-on-non-empty" => ignore_non_empty = true,
            flag if flag.starts_with('-') => return Err(format!("unknown rmdir flag {flag}")),
            path => paths.push(path.to_string()),
        }
    }
    if paths.is_empty() {
        return Err("usage: hdfs dfs -rmdir [--ignore-fail-on-non-empty] <path>...".into());
    }
    Ok(DfsOp::Rmdir {
        ignore_non_empty,
        paths,
    })
}

fn parse_one_path(args: &[String], command: &str) -> Result<DfsOp, String> {
    match args {
        [path] if !path.starts_with('-') => {
            if command == "-tail" {
                Ok(DfsOp::Tail { path: path.clone() })
            } else {
                Ok(DfsOp::Head { path: path.clone() })
            }
        }
        _ => Err(format!("usage: hdfs dfs {command} <path>")),
    }
}

fn parse_append(args: &[String]) -> Result<DfsOp, String> {
    let mut new_block = false;
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-n" => new_block = true,
            flag if flag.starts_with('-') && flag != "-" => {
                return Err(format!("unknown appendToFile flag {flag}"));
            }
            path => paths.push(path.to_string()),
        }
    }
    let Some((dest, sources)) = paths.split_last() else {
        return Err("usage: hdfs dfs -appendToFile [-n] <localsrc>... <dst>".into());
    };
    if sources.is_empty() {
        return Err("usage: hdfs dfs -appendToFile [-n] <localsrc>... <dst>".into());
    }
    Ok(DfsOp::AppendToFile {
        sources: sources.to_vec(),
        dest: dest.clone(),
        new_block,
    })
}

fn positional(args: &[String], command: &str) -> Result<Vec<String>, String> {
    let mut paths = Vec::new();
    for arg in args {
        if arg.starts_with('-') {
            return Err(format!("unknown {command} flag {arg}"));
        }
        paths.push(arg.clone());
    }
    Ok(paths)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn parses_the_hadoop_dfs_surface() {
        assert_eq!(
            parse_dfs(&args(&["-ls"])).unwrap(),
            DfsOp::Ls {
                path: "/".into(),
                recursive: false,
                human: false,
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-ls", "-R", "-h", "/a"])).unwrap(),
            DfsOp::Ls {
                path: "/a".into(),
                recursive: true,
                human: true,
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-put", "local", "/remote"])).unwrap(),
            DfsOp::Put {
                local: "local".into(),
                remote: "/remote".into(),
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-get", "/remote", "local"])).unwrap(),
            DfsOp::Get {
                remote: "/remote".into(),
                local: "local".into(),
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-mkdir", "-p", "/a", "/b"])).unwrap(),
            DfsOp::Mkdir {
                parents: true,
                paths: vec!["/a".into(), "/b".into()],
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-rm", "-rf", "/a"])).unwrap(),
            DfsOp::Rm {
                recursive: true,
                force: true,
                paths: vec!["/a".into()],
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-cat", "/a"])).unwrap(),
            DfsOp::Cat {
                paths: vec!["/a".into()],
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-setrep", "-w", "3", "/a"])).unwrap(),
            DfsOp::SetRep {
                replication: 3,
                wait: true,
                recursive: false,
                paths: vec!["/a".into()],
            }
        );
    }

    #[test]
    fn parses_the_new_tier1_verbs() {
        assert_eq!(
            parse_dfs(&args(&["-mv", "/a", "/b"])).unwrap(),
            DfsOp::Mv {
                sources: vec!["/a".into()],
                dest: "/b".into(),
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-cp", "-f", "/a", "/b"])).unwrap(),
            DfsOp::Cp {
                sources: vec!["/a".into()],
                dest: "/b".into(),
                overwrite: true,
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-chmod", "-R", "755", "/a"])).unwrap(),
            DfsOp::Chmod {
                recursive: true,
                mode: "755".into(),
                paths: vec!["/a".into()],
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-chown", "alice:staff", "/a"])).unwrap(),
            DfsOp::Chown {
                recursive: false,
                owner: Some("alice".into()),
                group: Some("staff".into()),
                paths: vec!["/a".into()],
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-chgrp", "-R", "staff", "/a"])).unwrap(),
            DfsOp::Chgrp {
                recursive: true,
                group: "staff".into(),
                paths: vec!["/a".into()],
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-du", "-s", "-h", "/a"])).unwrap(),
            DfsOp::Du {
                summary: true,
                human: true,
                header: false,
                paths: vec!["/a".into()],
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-count", "-q", "-h", "-v", "/a"])).unwrap(),
            DfsOp::Count {
                quota: true,
                human: true,
                header: true,
                paths: vec!["/a".into()],
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-stat", "%b %n", "/a"])).unwrap(),
            DfsOp::Stat {
                format: "%b %n".into(),
                paths: vec!["/a".into()],
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-test", "-e", "/a"])).unwrap(),
            DfsOp::Test {
                flag: 'e',
                path: "/a".into(),
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-touchz", "/z"])).unwrap(),
            DfsOp::Touchz {
                paths: vec!["/z".into()],
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-rmdir", "/d"])).unwrap(),
            DfsOp::Rmdir {
                ignore_non_empty: false,
                paths: vec!["/d".into()],
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-tail", "/f"])).unwrap(),
            DfsOp::Tail { path: "/f".into() }
        );
        assert_eq!(
            parse_dfs(&args(&["-head", "/f"])).unwrap(),
            DfsOp::Head { path: "/f".into() }
        );
        assert_eq!(
            parse_dfs(&args(&["-appendToFile", "-n", "local", "/f"])).unwrap(),
            DfsOp::AppendToFile {
                sources: vec!["local".into()],
                dest: "/f".into(),
                new_block: true,
            }
        );
    }
}
