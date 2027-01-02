use std::io::Read;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use hdfs_client::{
    append_bytes, cat, concat_files, content_summary, create_empty, create_snapshot,
    delete_snapshot, file_stat, fs_stats, get, list_status, mkdir, put_with, quota_usage,
    read_local, read_range, remove, rename, rename_snapshot, set_owner, set_permission,
    set_replication, set_times, truncate_file, write_local, Blocks, Entry, Names, Rpc,
};
use hdfs_proto::HdfsError;
use hdfs_proto::INodeKind;

use crate::acl_cli::{getfacl_path, setfacl_path, SetFaclAction};
use crate::dfs_fmt::{
    basename, count_header, format_count_opts, format_df, format_du_table, format_entry_sized,
    format_ls_line, format_quota_usage, format_size, format_stat, hex_bytes, join_path, parse_mode,
    parse_owner_group, quota_usage_header,
};
use crate::dfs_help::help_text;
use crate::glob::{component_matches, expand_paths, glob_status};
use crate::xattr_cli::{getfattr_path, setfattr_path, SetFattrAction, XAttrEncoding};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LsOptions {
    pub recursive: bool,
    pub human: bool,
    pub directory: bool,
    pub path_only: bool,
    pub hide_non_printable: bool,
    pub reverse: bool,
    pub sort_time: bool,
    pub sort_size: bool,
    pub use_atime: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyOptions {
    pub overwrite: bool,
    pub preserve: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DfsOp {
    Help {
        commands: Vec<String>,
    },
    Usage {
        commands: Vec<String>,
    },
    Ls {
        paths: Vec<String>,
        options: LsOptions,
    },
    Put {
        locals: Vec<String>,
        remote: String,
        options: CopyOptions,
        remove_local: bool,
    },
    Get {
        remotes: Vec<String>,
        local: String,
        options: CopyOptions,
        remove_remote: bool,
    },
    Mkdir {
        parents: bool,
        paths: Vec<String>,
    },
    Rm {
        recursive: bool,
        force: bool,
        skip_trash: bool,
        paths: Vec<String>,
    },
    Expunge {
        immediate: bool,
    },
    Cat {
        paths: Vec<String>,
    },
    Text {
        paths: Vec<String>,
    },
    Checksum {
        verbose: bool,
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
        preserve: bool,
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
        exclude_snapshots: bool,
        paths: Vec<String>,
    },
    Count {
        quota: bool,
        human: bool,
        header: bool,
        usage_only: bool,
        exclude_snapshots: bool,
        show_snapshots: bool,
        paths: Vec<String>,
    },
    Df {
        human: bool,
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
        change_atime: bool,
        change_mtime: bool,
        timestamp: Option<String>,
    },
    Rmdir {
        ignore_non_empty: bool,
        paths: Vec<String>,
    },
    Tail {
        path: String,
        follow: bool,
        sleep_ms: u64,
    },
    Head {
        path: String,
    },
    AppendToFile {
        sources: Vec<String>,
        dest: String,
        new_block: bool,
    },
    GetMerge {
        sources: Vec<String>,
        local: String,
        newline: bool,
        skip_empty: bool,
    },
    Find {
        paths: Vec<String>,
        name: Option<String>,
        iname: bool,
        print0: bool,
    },
    Truncate {
        length: u64,
        paths: Vec<String>,
        wait: bool,
    },
    Concat {
        target: String,
        sources: Vec<String>,
    },
    Getfacl {
        recursive: bool,
        paths: Vec<String>,
    },
    Setfacl {
        recursive: bool,
        action: SetFaclAction,
        paths: Vec<String>,
    },
    Getfattr {
        recursive: bool,
        name: Option<String>,
        encoding: XAttrEncoding,
        paths: Vec<String>,
    },
    Setfattr {
        action: SetFattrAction,
        paths: Vec<String>,
    },
    CreateSnapshot {
        path: String,
        snapshot_name: Option<String>,
    },
    DeleteSnapshot {
        path: String,
        snapshot_name: String,
    },
    RenameSnapshot {
        path: String,
        old_name: String,
        new_name: String,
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

#[must_use]
pub fn dfs_needs_cluster(op: &DfsOp) -> bool {
    !matches!(op, DfsOp::Help { .. } | DfsOp::Usage { .. })
}

pub fn parse_dfs(args: &[String]) -> Result<DfsOp, String> {
    let Some((command, rest)) = args.split_first() else {
        return Err(usage());
    };
    match command.as_str() {
        "-help" | "help" => Ok(DfsOp::Help {
            commands: rest.to_vec(),
        }),
        "-usage" | "usage" => Ok(DfsOp::Usage {
            commands: rest.to_vec(),
        }),
        "-ls" | "-lsr" => parse_ls(rest, command == "-lsr"),
        "-put" | "-copyFromLocal" => parse_put(rest, false),
        "-moveFromLocal" => parse_put(rest, true),
        "-get" | "-copyToLocal" => parse_get(rest, false),
        "-moveToLocal" => parse_get(rest, true),
        "-mkdir" => parse_mkdir(rest),
        "-rm" | "-rmr" => parse_rm(rest, command == "-rmr"),
        "-expunge" => {
            let mut immediate = false;
            for arg in rest {
                match arg.as_str() {
                    "-immediate" => immediate = true,
                    _ => return Err("usage: hdfs dfs -expunge [-immediate]".into()),
                }
            }
            Ok(DfsOp::Expunge { immediate })
        }
        "-cat" => parse_paths(rest, "-cat").map(|paths| DfsOp::Cat { paths }),
        "-text" => parse_paths(rest, "-text").map(|paths| DfsOp::Text { paths }),
        "-checksum" => parse_checksum(rest),
        "-setrep" => parse_setrep(rest),
        "-mv" => parse_mv(rest),
        "-cp" => parse_cp(rest),
        "-chmod" => parse_chmod(rest),
        "-chown" => parse_chown(rest),
        "-chgrp" => parse_chgrp(rest),
        "-du" | "-dus" => parse_du(rest, command == "-dus"),
        "-count" => parse_count(rest),
        "-df" => parse_df(rest),
        "-stat" => parse_stat(rest),
        "-test" => parse_test(rest),
        "-touchz" => parse_touchz(rest),
        "-touch" => parse_touch(rest),
        "-rmdir" => parse_rmdir(rest),
        "-tail" => parse_tail(rest),
        "-head" => parse_one_path(rest, "-head").map(|path| DfsOp::Head { path }),
        "-appendToFile" => parse_append(rest),
        "-getmerge" => parse_getmerge(rest),
        "-find" => parse_find(rest),
        "-truncate" => parse_truncate(rest),
        "-concat" => parse_concat(rest),
        "-getfacl" => parse_getfacl(rest),
        "-setfacl" => parse_setfacl(rest),
        "-getfattr" => parse_getfattr(rest),
        "-setfattr" => parse_setfattr(rest),
        "-createSnapshot" => match rest {
            [path] => Ok(DfsOp::CreateSnapshot {
                path: path.clone(),
                snapshot_name: None,
            }),
            [path, name] => Ok(DfsOp::CreateSnapshot {
                path: path.clone(),
                snapshot_name: Some(name.clone()),
            }),
            _ => Err("usage: -createSnapshot <snapshotDir> [<snapshotName>]".into()),
        },
        "-deleteSnapshot" => match rest {
            [path, name] => Ok(DfsOp::DeleteSnapshot {
                path: path.clone(),
                snapshot_name: name.clone(),
            }),
            _ => Err("usage: -deleteSnapshot <snapshotDir> <snapshotName>".into()),
        },
        "-renameSnapshot" => match rest {
            [path, old_name, new_name] => Ok(DfsOp::RenameSnapshot {
                path: path.clone(),
                old_name: old_name.clone(),
                new_name: new_name.clone(),
            }),
            _ => Err("usage: -renameSnapshot <snapshotDir> <oldName> <newName>".into()),
        },
        other => Err(format!(
            "unknown dfs command {other}; run hdfs dfs -help for the implemented verbs"
        )),
    }
}

pub fn execute_dfs<R: Rpc, B: Blocks>(
    op: &DfsOp,
    names: &mut Names<'_, R>,
    blocks: &mut B,
) -> Result<DfsOutput, HdfsError> {
    match op {
        DfsOp::Help { commands } => Ok(DfsOutput::ok(
            help_text(commands, true)
                .map_err(HdfsError::InvalidArgument)?
                .into_bytes(),
        )),
        DfsOp::Usage { commands } => Ok(DfsOutput::ok(
            help_text(commands, false)
                .map_err(HdfsError::InvalidArgument)?
                .into_bytes(),
        )),
        DfsOp::Ls { paths, options } => Ok(DfsOutput::ok(ls_text(names, paths, options)?)),
        DfsOp::Put {
            locals,
            remote,
            options,
            remove_local,
        } => {
            put_paths(names, blocks, locals, remote, options, *remove_local)?;
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Get {
            remotes,
            local,
            options,
            remove_remote,
        } => {
            let mut stdout = Vec::new();
            get_paths(
                names,
                blocks,
                remotes,
                local,
                options,
                *remove_remote,
                &mut stdout,
            )?;
            Ok(DfsOutput::ok(stdout))
        }
        DfsOp::Mkdir { parents, paths } => {
            for path in paths {
                mkdir(names, path, *parents)?;
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Expunge { immediate } => {
            hdfs_client::expunge(names, *immediate)?;
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Rm {
            recursive,
            force,
            skip_trash,
            paths,
        } => {
            let expanded = expand_paths(names, paths, *force)?;
            for path in expanded {
                // Hadoop Delete.Rm rejects a directory unless -r is given,
                // before any move to trash.
                if !*recursive {
                    if let Ok(entry) = file_stat(names, &path) {
                        if entry.kind == hdfs_proto::INodeKind::Directory {
                            return Err(HdfsError::InvalidArgument(format!(
                                "`{path}': Is a directory"
                            )));
                        }
                    }
                }
                if !*skip_trash {
                    match hdfs_client::move_to_trash(names, &path) {
                        Ok(true) => continue,
                        Ok(false) => {}
                        Err(HdfsError::NotFound(_)) if *force => continue,
                        Err(err) => return Err(err),
                    }
                }
                match remove(names, &path, *recursive) {
                    Err(HdfsError::NotFound(_)) if *force => {}
                    other => other?,
                }
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Cat { paths } => {
            let mut out = Vec::new();
            for path in expand_paths(names, paths, false)? {
                out.extend(cat(names, blocks, &path)?);
            }
            Ok(DfsOutput::ok(out))
        }
        DfsOp::Text { paths } => {
            let mut out = Vec::new();
            for path in expand_paths(names, paths, false)? {
                out.extend(text_bytes(names, blocks, &path)?);
            }
            Ok(DfsOutput::ok(out))
        }
        DfsOp::Checksum { verbose, paths } => Ok(DfsOutput::ok(
            checksum_text(names, blocks, paths, *verbose)?.into_bytes(),
        )),
        DfsOp::SetRep {
            replication,
            wait,
            recursive,
            paths,
        } => {
            let mut out = String::new();
            for path in expand_paths(names, paths, false)? {
                apply_setrep(names, &path, *replication, *wait, *recursive, &mut out)?;
            }
            Ok(DfsOutput::ok(out.into_bytes()))
        }
        DfsOp::Mv { sources, dest } => {
            let sources = expand_paths(names, sources, false)?;
            mv_paths(names, &sources, dest)?;
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Cp {
            sources,
            dest,
            overwrite,
            preserve,
        } => {
            let sources = expand_paths(names, sources, false)?;
            cp_paths(names, blocks, &sources, dest, *overwrite, *preserve)?;
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Chmod {
            recursive,
            mode,
            paths,
        } => {
            for path in expand_paths(names, paths, false)? {
                chmod_path(names, &path, mode, *recursive)?;
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Chown {
            recursive,
            owner,
            group,
            paths,
        } => {
            for path in expand_paths(names, paths, false)? {
                chown_path(names, &path, owner.as_deref(), group.as_deref(), *recursive)?;
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Chgrp {
            recursive,
            group,
            paths,
        } => {
            for path in expand_paths(names, paths, false)? {
                chown_path(names, &path, None, Some(group), *recursive)?;
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Du {
            summary,
            human,
            header,
            exclude_snapshots,
            paths,
        } => {
            let paths = default_paths(paths);
            let expanded = expand_paths(names, &paths, false)?;
            Ok(DfsOutput::ok(
                du_text(
                    names,
                    &expanded,
                    *summary,
                    *human,
                    *header,
                    *exclude_snapshots,
                )?
                .into_bytes(),
            ))
        }
        DfsOp::Count {
            quota,
            human,
            header,
            usage_only,
            exclude_snapshots,
            show_snapshots,
            paths,
        } => {
            let expanded = expand_paths(names, paths, false)?;
            Ok(DfsOutput::ok(
                count_text(
                    names,
                    &expanded,
                    *quota,
                    *human,
                    *header,
                    *usage_only,
                    *exclude_snapshots,
                    *show_snapshots,
                )?
                .into_bytes(),
            ))
        }
        DfsOp::Df { human, paths } => {
            if !paths.is_empty() {
                let _ = expand_paths(names, paths, false)?;
            }
            let stats = fs_stats(names)?;
            let filesystem = if names.nameservice.is_empty() {
                "hdfs://".to_string()
            } else {
                format!("hdfs://{}", names.nameservice)
            };
            Ok(DfsOutput::ok(
                format_df(&filesystem, &stats, *human).into_bytes(),
            ))
        }
        DfsOp::Stat { format, paths } => {
            let mut out = String::new();
            for path in expand_paths(names, paths, false)? {
                let entry = file_stat(names, &path)?;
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
        DfsOp::Touch {
            paths,
            no_create,
            change_atime,
            change_mtime,
            timestamp,
        } => {
            let ts = match timestamp {
                Some(raw) => parse_touch_timestamp(raw).map_err(HdfsError::InvalidArgument)?,
                None => std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0),
            };
            let (mtime, atime) = match (*change_mtime, *change_atime) {
                (false, false) | (true, true) => (ts, ts),
                (true, false) => (ts, -1),
                (false, true) => (-1, ts),
            };
            for path in paths {
                touch_path(names, path, *no_create, mtime, atime)?;
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Getfacl { recursive, paths } => {
            let mut out = String::new();
            for path in expand_paths(names, paths, false)? {
                getfacl_path(names, &path, *recursive, &mut out)?;
            }
            Ok(DfsOutput::ok(out.into_bytes()))
        }
        DfsOp::Setfacl {
            recursive,
            action,
            paths,
        } => {
            for path in expand_paths(names, paths, false)? {
                setfacl_path(names, &path, action, *recursive)?;
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Getfattr {
            recursive,
            name,
            encoding,
            paths,
        } => {
            let mut out = String::new();
            for path in expand_paths(names, paths, false)? {
                getfattr_path(
                    names,
                    &path,
                    name.as_deref(),
                    *encoding,
                    *recursive,
                    &mut out,
                )?;
            }
            Ok(DfsOutput::ok(out.into_bytes()))
        }
        DfsOp::Setfattr { action, paths } => {
            for path in expand_paths(names, paths, false)? {
                setfattr_path(names, &path, action)?;
            }
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::CreateSnapshot {
            path,
            snapshot_name,
        } => {
            let created = create_snapshot(names, path, snapshot_name.as_deref())?;
            Ok(DfsOutput::ok(
                format!("Created snapshot {created}\n").into_bytes(),
            ))
        }
        DfsOp::DeleteSnapshot {
            path,
            snapshot_name,
        } => {
            delete_snapshot(names, path, snapshot_name)?;
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::RenameSnapshot {
            path,
            old_name,
            new_name,
        } => {
            rename_snapshot(names, path, old_name, new_name)?;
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
        DfsOp::Tail { path, follow, .. } => {
            let path = one_expanded(names, path)?;
            let bytes = tail_bytes(names, blocks, &path)?;
            if *follow {
                return Ok(DfsOutput::ok(bytes));
            }
            Ok(DfsOutput::ok(bytes))
        }
        DfsOp::Head { path } => {
            let path = one_expanded(names, path)?;
            let entry = file_stat(names, &path)?;
            if entry.kind != INodeKind::File {
                return Err(HdfsError::NotAFile(path.clone()));
            }
            Ok(DfsOutput::ok(read_range(names, blocks, &path, 0, 1024)?))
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
        DfsOp::GetMerge {
            sources,
            local,
            newline,
            skip_empty,
        } => {
            getmerge_paths(names, blocks, sources, local, *newline, *skip_empty)?;
            Ok(DfsOutput::ok(Vec::new()))
        }
        DfsOp::Find {
            paths,
            name,
            iname,
            print0,
        } => Ok(DfsOutput::ok(find_text(
            names,
            paths,
            name.as_deref(),
            *iname,
            *print0,
        )?)),
        DfsOp::Truncate {
            length,
            paths,
            wait,
        } => Ok(DfsOutput::ok(
            truncate_paths(names, paths, *length, *wait)?.into_bytes(),
        )),
        DfsOp::Concat { target, sources } => {
            concat_files(names, target, sources)?;
            Ok(DfsOutput::ok(Vec::new()))
        }
    }
}

/// Follow a file after `-tail -f` has printed the initial tail.
pub fn follow_tail<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    path: &str,
    sleep_ms: u64,
    mut emit: impl FnMut(&[u8]) -> Result<(), HdfsError>,
) -> Result<(), HdfsError> {
    let path = one_expanded(names, path)?;
    let mut offset = hdfs_client::visible_file_length(names, blocks, &path)?;
    loop {
        thread::sleep(Duration::from_millis(sleep_ms.max(1)));
        let length = hdfs_client::visible_file_length(names, blocks, &path)?;
        if length > offset {
            let chunk = read_range(names, blocks, &path, offset, length - offset)?;
            emit(&chunk)?;
            offset = offset.saturating_add(chunk.len() as u64);
        } else if length < offset {
            offset = length;
        }
    }
}

fn default_paths(paths: &[String]) -> Vec<String> {
    if paths.is_empty() {
        vec!["/".into()]
    } else {
        paths.to_vec()
    }
}

fn one_expanded<R: Rpc>(names: &mut Names<'_, R>, path: &str) -> Result<String, HdfsError> {
    let expanded = expand_paths(names, &[path.to_string()], false)?;
    match expanded.as_slice() {
        [one] => Ok(one.clone()),
        [] => Err(HdfsError::NotFound(path.to_string())),
        _ => Err(HdfsError::InvalidArgument(format!(
            "{path} matched more than one path"
        ))),
    }
}

fn ls_text<R: Rpc>(
    names: &mut Names<'_, R>,
    paths: &[String],
    options: &LsOptions,
) -> Result<Vec<u8>, HdfsError> {
    let paths = default_paths(paths);
    let mut lines = Vec::new();
    for pattern in paths {
        let entries = glob_status(names, &pattern)?;
        if entries.is_empty() {
            return Err(HdfsError::NotFound(pattern));
        }
        for entry in entries {
            ls_entry(names, &entry, options, false, &mut lines)?;
        }
    }
    let mut text = lines.join("\n");
    if !text.is_empty() {
        text.push('\n');
    }
    Ok(text.into_bytes())
}

fn ls_entry<R: Rpc>(
    names: &mut Names<'_, R>,
    entry: &Entry,
    options: &LsOptions,
    nested: bool,
    lines: &mut Vec<String>,
) -> Result<(), HdfsError> {
    if entry.kind == INodeKind::Directory && !options.directory {
        let listing = list_status(names, &entry.path)?;
        let mut children = listing.entries;
        sort_entries(&mut children, options);
        if !options.recursive && !options.path_only && !nested {
            lines.push(format!("Found {} items", children.len()));
        }
        for child in &children {
            lines.push(format_ls_entry(child, options));
            if options.recursive && child.kind == INodeKind::Directory {
                ls_entry(names, child, options, true, lines)?;
            }
        }
        return Ok(());
    }
    lines.push(format_ls_entry(entry, options));
    Ok(())
}

fn format_ls_entry(entry: &Entry, options: &LsOptions) -> String {
    if options.path_only {
        if options.hide_non_printable {
            crate::dfs_fmt::printable_path(&entry.path)
        } else {
            entry.path.clone()
        }
    } else {
        if options.human {
            format_entry_sized(entry, true)
        } else {
            format_ls_line(entry, false, options.use_atime, options.hide_non_printable)
        }
    }
}

fn sort_entries(entries: &mut [Entry], options: &LsOptions) {
    entries.sort_by(|a, b| {
        let order = if options.sort_time {
            let left = if options.use_atime {
                a.atime_ms
            } else {
                a.mtime_ms
            };
            let right = if options.use_atime {
                b.atime_ms
            } else {
                b.mtime_ms
            };
            right.cmp(&left)
        } else if options.sort_size {
            b.length.cmp(&a.length)
        } else {
            a.path.cmp(&b.path)
        };
        if options.reverse {
            order.reverse()
        } else {
            order
        }
    });
}

fn put_paths<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    locals: &[String],
    remote: &str,
    options: &CopyOptions,
    remove_local: bool,
) -> Result<(), HdfsError> {
    let dest_stat = file_stat(names, remote).ok();
    if locals.len() > 1
        && dest_stat
            .as_ref()
            .is_none_or(|entry| entry.kind != INodeKind::Directory)
    {
        return Err(HdfsError::InvalidArgument(
            "put: destination must be a directory when copying multiple sources".into(),
        ));
    }
    for local in locals {
        let target = dest_target(remote, dest_stat.as_ref(), local);
        put_one(names, blocks, local, &target, options)?;
        if remove_local && local != "-" {
            std::fs::remove_file(local)
                .or_else(|_| std::fs::remove_dir_all(local))
                .map_err(|err| HdfsError::Protocol(format!("cannot remove {local}: {err}")))?;
        }
    }
    Ok(())
}

fn put_one<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    local: &str,
    remote: &str,
    options: &CopyOptions,
) -> Result<(), HdfsError> {
    if local != "-" && Path::new(local).is_dir() {
        match file_stat(names, remote) {
            Ok(existing) if existing.kind != INodeKind::Directory => {
                return Err(HdfsError::AlreadyExists(remote.to_string()));
            }
            Ok(_) => {}
            Err(HdfsError::NotFound(_)) => mkdir(names, remote, true)?,
            Err(err) => return Err(err),
        }
        for child in std::fs::read_dir(local)
            .map_err(|err| HdfsError::Protocol(format!("cannot read {local}: {err}")))?
        {
            let child = child.map_err(|err| HdfsError::Protocol(err.to_string()))?;
            let name = child.file_name();
            let name = name.to_string_lossy();
            put_one(
                names,
                blocks,
                &child.path().to_string_lossy(),
                &join_path(remote, &name),
                options,
            )?;
        }
        return Ok(());
    }
    if !options.overwrite && file_stat(names, remote).is_ok() {
        return Err(HdfsError::AlreadyExists(remote.to_string()));
    }
    put_with(names, blocks, local, remote, options.overwrite)?;
    if options.preserve && local != "-" {
        preserve_remote_from_local(names, local, remote)?;
    }
    Ok(())
}

fn preserve_remote_from_local<R: Rpc>(
    names: &mut Names<'_, R>,
    local: &str,
    remote: &str,
) -> Result<(), HdfsError> {
    let meta = std::fs::metadata(local)
        .map_err(|err| HdfsError::Protocol(format!("cannot stat {local}: {err}")))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        set_permission(names, remote, meta.permissions().mode() & 0o777)?;
    }
    let _ = meta;
    Ok(())
}

fn get_paths<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    remotes: &[String],
    local: &str,
    options: &CopyOptions,
    remove_remote: bool,
    stdout: &mut Vec<u8>,
) -> Result<(), HdfsError> {
    let remotes = expand_paths(names, remotes, false)?;
    let dest_is_dir = local != "-" && Path::new(local).is_dir();
    if remotes.len() > 1 && !dest_is_dir {
        return Err(HdfsError::InvalidArgument(
            "get: destination must be a directory when copying multiple sources".into(),
        ));
    }
    for remote in remotes {
        let target = if dest_is_dir {
            Path::new(local)
                .join(basename(&remote))
                .to_string_lossy()
                .into_owned()
        } else {
            local.to_string()
        };
        get_one(names, blocks, &remote, &target, options, stdout)?;
        if remove_remote {
            remove(names, &remote, true)?;
        }
    }
    Ok(())
}

fn get_one<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    remote: &str,
    local: &str,
    options: &CopyOptions,
    stdout: &mut Vec<u8>,
) -> Result<(), HdfsError> {
    let entry = file_stat(names, remote)?;
    if entry.kind == INodeKind::Directory {
        if local == "-" {
            return Err(HdfsError::InvalidArgument(
                "cannot write a directory to stdout".into(),
            ));
        }
        std::fs::create_dir_all(local)
            .map_err(|err| HdfsError::Protocol(format!("cannot create {local}: {err}")))?;
        for child in list_status(names, remote)?.entries {
            let child_local = Path::new(local)
                .join(basename(&child.path))
                .to_string_lossy()
                .into_owned();
            get_one(names, blocks, &child.path, &child_local, options, stdout)?;
        }
        return Ok(());
    }
    if local == "-" {
        stdout.extend(cat(names, blocks, remote)?);
        return Ok(());
    }
    if Path::new(local).exists() && !options.overwrite {
        return Err(HdfsError::AlreadyExists(local.to_string()));
    }
    get(names, blocks, remote, local)?;
    if options.preserve {
        preserve_local_from_remote(local, &entry)?;
    }
    Ok(())
}

fn preserve_local_from_remote(local: &str, entry: &Entry) -> Result<(), HdfsError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(
            local,
            std::fs::Permissions::from_mode(entry.permission & 0o777),
        )
        .map_err(|err| HdfsError::Protocol(format!("cannot chmod {local}: {err}")))?;
    }
    let mtime = std::time::UNIX_EPOCH + Duration::from_millis(entry.mtime_ms);
    let file = std::fs::File::open(local)
        .map_err(|err| HdfsError::Protocol(format!("cannot open {local}: {err}")))?;
    file.set_modified(mtime)
        .map_err(|err| HdfsError::Protocol(format!("cannot set mtime {local}: {err}")))?;
    Ok(())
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
    preserve: bool,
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
        copy_one(names, blocks, src, &target, overwrite, preserve)?;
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
    preserve: bool,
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
                preserve,
            )?;
        }
        if preserve {
            set_permission(names, dest, status.permission)?;
            set_times(names, dest, status.mtime_ms as i64, status.atime_ms as i64)?;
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
    hdfs_client::put_bytes(names, blocks, dest, &data, false)?;
    if preserve {
        set_permission(names, dest, status.permission)?;
        set_owner(names, dest, Some(&status.owner), Some(&status.group))?;
        set_times(names, dest, status.mtime_ms as i64, status.atime_ms as i64)?;
    }
    Ok(())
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
    exclude_snapshots: bool,
) -> Result<String, HdfsError> {
    let mut rows = Vec::new();
    for path in paths {
        let entry = file_stat(names, path)?;
        if !summary && entry.kind == INodeKind::Directory {
            for child in list_status(names, path)?.entries {
                rows.push(du_row(names, &child.path, human, exclude_snapshots)?);
            }
        } else {
            rows.push(du_row(names, path, human, exclude_snapshots)?);
        }
    }
    Ok(format_du_table(&rows, header))
}

fn du_row<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    human: bool,
    exclude_snapshots: bool,
) -> Result<(String, String, String), HdfsError> {
    let summary = content_summary(names, path)?;
    let len = if exclude_snapshots {
        summary.length.saturating_sub(summary.snapshot_length)
    } else {
        summary.length
    };
    let space = if exclude_snapshots {
        summary
            .space_consumed
            .saturating_sub(summary.snapshot_space_consumed)
    } else {
        summary.space_consumed
    };
    Ok((
        format_size(len, human),
        format_size(space, human),
        path.to_string(),
    ))
}

#[allow(clippy::too_many_arguments)]
fn count_text<R: Rpc>(
    names: &mut Names<'_, R>,
    paths: &[String],
    quota: bool,
    human: bool,
    header: bool,
    usage_only: bool,
    exclude_snapshots: bool,
    show_snapshots: bool,
) -> Result<String, HdfsError> {
    let mut out = String::new();
    if header {
        if usage_only {
            out.push_str(&quota_usage_header());
        } else if show_snapshots {
            out.push_str(&format!(
                "{:>12} {:>12} {:>18} {}",
                "SNAP_DIRS",
                "SNAP_FILES",
                "SNAP_SIZE",
                count_header(quota)
            ));
        } else {
            out.push_str(&count_header(quota));
        }
        out.push('\n');
    }
    for path in paths {
        if usage_only {
            let usage = quota_usage(names, path)?;
            out.push_str(&format_quota_usage(&usage, human));
        } else {
            let summary = content_summary(names, path)?;
            if show_snapshots {
                out.push_str(&format!(
                    "{:>12} {:>12} {:>18} ",
                    format_size(summary.snapshot_directory_count, human),
                    format_size(summary.snapshot_file_count, human),
                    format_size(summary.snapshot_length, human),
                ));
            }
            out.push_str(&format_count_opts(
                &summary,
                quota,
                human,
                exclude_snapshots,
            ));
        }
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
    mtime: i64,
    atime: i64,
) -> Result<(), HdfsError> {
    match file_stat(names, path) {
        Ok(_) => set_times(names, path, mtime, atime),
        Err(HdfsError::NotFound(_)) if no_create => Ok(()),
        Err(HdfsError::NotFound(_)) => {
            create_empty(names, path)?;
            set_times(names, path, mtime, atime)
        }
        Err(err) => Err(err),
    }
}

/// Parse Hadoop `-touch -t yyyyMMdd:HHmmss` (UTC) to epoch milliseconds.
fn parse_touch_timestamp(raw: &str) -> Result<i64, String> {
    let (date, time) = raw
        .split_once(':')
        .ok_or_else(|| format!("invalid timestamp {raw:?}, expected yyyyMMdd:HHmmss"))?;
    if date.len() != 8 || time.len() != 6 {
        return Err(format!(
            "invalid timestamp {raw:?}, expected yyyyMMdd:HHmmss"
        ));
    }
    let y: i64 = date[0..4]
        .parse()
        .map_err(|_| format!("invalid year in {raw:?}"))?;
    let m: i64 = date[4..6]
        .parse()
        .map_err(|_| format!("invalid month in {raw:?}"))?;
    let d: i64 = date[6..8]
        .parse()
        .map_err(|_| format!("invalid day in {raw:?}"))?;
    let hh: i64 = time[0..2]
        .parse()
        .map_err(|_| format!("invalid hour in {raw:?}"))?;
    let mm: i64 = time[2..4]
        .parse()
        .map_err(|_| format!("invalid minute in {raw:?}"))?;
    let ss: i64 = time[4..6]
        .parse()
        .map_err(|_| format!("invalid second in {raw:?}"))?;
    if !(1..=12).contains(&m)
        || !(1..=31).contains(&d)
        || !(0..=23).contains(&hh)
        || !(0..=59).contains(&mm)
        || !(0..=59).contains(&ss)
    {
        return Err(format!("timestamp out of range: {raw:?}"));
    }
    // Howard Hinnant civil-from-days inverse (UTC epoch days).
    let y_adj = if m <= 2 { y - 1 } else { y };
    let era = if y_adj >= 0 { y_adj } else { y_adj - 399 } / 400;
    let yoe = y_adj - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let secs = days * 86_400 + hh * 3600 + mm * 60 + ss;
    Ok(secs * 1000)
}

fn parse_getfacl(args: &[String]) -> Result<DfsOp, String> {
    let mut recursive = false;
    let mut paths = Vec::new();
    for arg in args {
        if arg == "-R" && paths.is_empty() {
            recursive = true;
        } else if arg.starts_with('-') && paths.is_empty() {
            return Err(format!("unknown option {arg} for -getfacl"));
        } else {
            paths.push(arg.clone());
        }
    }
    if paths.is_empty() {
        return Err("-getfacl requires at least one path".to_string());
    }
    Ok(DfsOp::Getfacl { recursive, paths })
}

fn parse_setfacl(args: &[String]) -> Result<DfsOp, String> {
    let mut recursive = false;
    let mut action: Option<SetFaclAction> = None;
    let mut paths = Vec::new();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-R" if paths.is_empty() => recursive = true,
            "-b" if paths.is_empty() => action = Some(SetFaclAction::RemoveAll),
            "-k" if paths.is_empty() => action = Some(SetFaclAction::RemoveDefault),
            "-m" if paths.is_empty() => {
                i += 1;
                let spec = args
                    .get(i)
                    .ok_or_else(|| "-setfacl -m requires an ACL spec".to_string())?;
                action = Some(SetFaclAction::Modify(spec.clone()));
            }
            "-x" if paths.is_empty() => {
                i += 1;
                let spec = args
                    .get(i)
                    .ok_or_else(|| "-setfacl -x requires an ACL spec".to_string())?;
                action = Some(SetFaclAction::RemoveEntries(spec.clone()));
            }
            "--set" if paths.is_empty() => {
                i += 1;
                let spec = args
                    .get(i)
                    .ok_or_else(|| "-setfacl --set requires an ACL spec".to_string())?;
                action = Some(SetFaclAction::Set(spec.clone()));
            }
            other if other.starts_with('-') && paths.is_empty() => {
                return Err(format!("unknown option {other} for -setfacl"));
            }
            path => paths.push(path.to_string()),
        }
        i += 1;
    }
    let action = action.ok_or_else(|| {
        "-setfacl requires one of -b, -k, -m <spec>, -x <spec>, or --set <spec>".to_string()
    })?;
    if paths.is_empty() {
        return Err("-setfacl requires at least one path".to_string());
    }
    Ok(DfsOp::Setfacl {
        recursive,
        action,
        paths,
    })
}

fn parse_getfattr(args: &[String]) -> Result<DfsOp, String> {
    let mut recursive = false;
    let mut dump = false;
    let mut name: Option<String> = None;
    let mut encoding = XAttrEncoding::Text;
    let mut paths = Vec::new();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-R" if paths.is_empty() => recursive = true,
            "-d" if paths.is_empty() => dump = true,
            "-n" if paths.is_empty() => {
                i += 1;
                name = Some(
                    args.get(i)
                        .ok_or_else(|| "-getfattr -n requires an attribute name".to_string())?
                        .clone(),
                );
            }
            "-e" if paths.is_empty() => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| "-getfattr -e requires text, hex, or base64".to_string())?;
                encoding = match raw.to_ascii_lowercase().as_str() {
                    "text" => XAttrEncoding::Text,
                    "hex" => XAttrEncoding::Hex,
                    "base64" => XAttrEncoding::Base64,
                    other => return Err(format!("unknown encoding {other:?} for -getfattr -e")),
                };
            }
            other if other.starts_with('-') && paths.is_empty() => {
                return Err(format!("unknown option {other} for -getfattr"));
            }
            path => paths.push(path.to_string()),
        }
        i += 1;
    }
    if !dump && name.is_none() {
        return Err("-getfattr requires either -d or -n <name>".to_string());
    }
    if paths.is_empty() {
        return Err("-getfattr requires at least one path".to_string());
    }
    Ok(DfsOp::Getfattr {
        recursive,
        name: if dump { None } else { name },
        encoding,
        paths,
    })
}

fn parse_setfattr(args: &[String]) -> Result<DfsOp, String> {
    let mut set_name: Option<String> = None;
    let mut set_value: Option<String> = None;
    let mut remove_name: Option<String> = None;
    let mut paths = Vec::new();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-n" if paths.is_empty() => {
                i += 1;
                set_name = Some(
                    args.get(i)
                        .ok_or_else(|| "-setfattr -n requires an attribute name".to_string())?
                        .clone(),
                );
            }
            "-v" if paths.is_empty() => {
                i += 1;
                set_value = Some(
                    args.get(i)
                        .ok_or_else(|| "-setfattr -v requires a value".to_string())?
                        .clone(),
                );
            }
            "-x" if paths.is_empty() => {
                i += 1;
                remove_name = Some(
                    args.get(i)
                        .ok_or_else(|| "-setfattr -x requires an attribute name".to_string())?
                        .clone(),
                );
            }
            other if other.starts_with('-') && paths.is_empty() => {
                return Err(format!("unknown option {other} for -setfattr"));
            }
            path => paths.push(path.to_string()),
        }
        i += 1;
    }
    let action = match (set_name, remove_name) {
        (Some(name), None) => SetFattrAction::Set {
            name,
            value: set_value,
        },
        (None, Some(name)) => SetFattrAction::Remove { name },
        _ => {
            return Err("-setfattr requires either -n <name> [-v <value>] or -x <name>".to_string())
        }
    };
    if paths.is_empty() {
        return Err("-setfattr requires at least one path".to_string());
    }
    Ok(DfsOp::Setfattr { action, paths })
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

fn tail_bytes<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    path: &str,
) -> Result<Vec<u8>, HdfsError> {
    let entry = file_stat(names, path)?;
    if entry.kind != INodeKind::File {
        return Err(HdfsError::NotAFile(path.to_string()));
    }
    let length = hdfs_client::visible_file_length(names, blocks, path)?;
    let start = length.saturating_sub(1024);
    read_range(names, blocks, path, start, length - start)
}

fn text_bytes<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    path: &str,
) -> Result<Vec<u8>, HdfsError> {
    let data = cat(names, blocks, path)?;
    if data.len() >= 2 && data[0] == 0x1f && data[1] == 0x8b {
        let mut decoder = flate2::read::GzDecoder::new(data.as_slice());
        let mut out = Vec::new();
        decoder
            .read_to_end(&mut out)
            .map_err(|err| HdfsError::Protocol(format!("cannot decompress {path}: {err}")))?;
        return Ok(out);
    }
    if data.starts_with(b"SEQ") {
        return Err(HdfsError::InvalidArgument(format!(
            "{path} is a SequenceFile; -text does not decode SequenceFile"
        )));
    }
    if data.starts_with(b"Obj") {
        return Err(HdfsError::InvalidArgument(format!(
            "{path} is an Avro file; -text does not decode Avro"
        )));
    }
    Ok(data)
}

fn checksum_text<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    paths: &[String],
    verbose: bool,
) -> Result<String, HdfsError> {
    let mut out = String::new();
    for path in expand_paths(names, paths, false)? {
        let checksum = hdfs_client::file_checksum_with_mode(
            names,
            blocks,
            &path,
            blocks.checksum_combine_mode(),
        )?;
        if verbose {
            let entry = file_stat(names, &path)?;
            out.push_str(&format!(
                "{path}\t{}\t{}\tBlockSize={}\n",
                checksum.algorithm,
                hex_bytes(
                    &checksum.bytes[..hdfs_proto::file_checksum::logical_length(&checksum.bytes)
                        .min(checksum.bytes.len())]
                ),
                entry.block_size
            ));
        } else {
            out.push_str(&format!(
                "{path}\t{}\t{}\n",
                checksum.algorithm,
                hex_bytes(
                    &checksum.bytes[..hdfs_proto::file_checksum::logical_length(&checksum.bytes)
                        .min(checksum.bytes.len())]
                )
            ));
        }
    }
    Ok(out)
}

fn getmerge_paths<R: Rpc, B: Blocks>(
    names: &mut Names<'_, R>,
    blocks: &mut B,
    sources: &[String],
    local: &str,
    newline: bool,
    skip_empty: bool,
) -> Result<(), HdfsError> {
    if Path::new(local).is_dir() {
        return Err(HdfsError::InvalidArgument(format!(
            "{local} is a directory"
        )));
    }
    let mut files = Vec::new();
    for source in expand_paths(names, sources, false)? {
        collect_merge_files(names, &source, &mut files)?;
    }
    files.sort();
    let mut out = Vec::new();
    for path in files {
        let data = cat(names, blocks, &path)?;
        if data.is_empty() {
            if newline && !skip_empty {
                out.push(b'\n');
            }
            continue;
        }
        out.extend(data);
        if newline {
            out.push(b'\n');
        }
    }
    write_local(local, &out)
}

fn collect_merge_files<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    files: &mut Vec<String>,
) -> Result<(), HdfsError> {
    let entry = file_stat(names, path)?;
    if entry.kind == INodeKind::Directory {
        for child in list_status(names, path)?.entries {
            if child.kind == INodeKind::File {
                files.push(child.path);
            }
        }
        return Ok(());
    }
    files.push(path.to_string());
    Ok(())
}

fn find_text<R: Rpc>(
    names: &mut Names<'_, R>,
    paths: &[String],
    name: Option<&str>,
    iname: bool,
    print0: bool,
) -> Result<Vec<u8>, HdfsError> {
    let paths = if paths.is_empty() {
        vec![".".into()]
    } else {
        paths.to_vec()
    };
    let mut out = Vec::new();
    for path in expand_paths(names, &paths, false)? {
        find_walk(names, &path, name, iname, print0, &mut out)?;
    }
    Ok(out)
}

fn find_walk<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    name: Option<&str>,
    iname: bool,
    print0: bool,
    out: &mut Vec<u8>,
) -> Result<(), HdfsError> {
    let entry = file_stat(names, path)?;
    if find_matches(&entry, name, iname)? {
        out.extend(entry.path.as_bytes());
        out.push(if print0 { 0 } else { b'\n' });
    }
    if entry.kind == INodeKind::Directory {
        for child in list_status(names, path)?.entries {
            find_walk(names, &child.path, name, iname, print0, out)?;
        }
    }
    Ok(())
}

fn find_matches(entry: &Entry, name: Option<&str>, iname: bool) -> Result<bool, HdfsError> {
    let Some(pattern) = name else {
        return Ok(true);
    };
    let base = basename(&entry.path);
    if iname {
        component_matches(&pattern.to_ascii_lowercase(), &base.to_ascii_lowercase())
    } else {
        component_matches(pattern, base)
    }
}

fn truncate_paths<R: Rpc>(
    names: &mut Names<'_, R>,
    paths: &[String],
    length: u64,
    wait: bool,
) -> Result<String, HdfsError> {
    let mut out = String::new();
    let mut pending = Vec::new();
    for path in expand_paths(names, paths, false)? {
        let entry = file_stat(names, &path)?;
        if entry.kind != INodeKind::File {
            return Err(HdfsError::NotAFile(path));
        }
        if length > entry.length {
            return Err(HdfsError::InvalidArgument(format!(
                "Cannot truncate to a larger file size. Current size: {}, truncate size: {length}.",
                entry.length
            )));
        }
        if truncate_file(names, &path, length)? {
            out.push_str(&format!("Truncated {path} to length: {length}\n"));
        } else if wait {
            pending.push(path);
        } else {
            out.push_str(&format!(
                "Truncating {path} to length: {length}. Wait for block recovery to complete before further updating this file.\n"
            ));
        }
    }
    if wait {
        let started = Instant::now();
        for path in pending {
            out.push_str(&format!("Waiting for {path} ...\n"));
            loop {
                if file_stat(names, &path)?.length == length {
                    break;
                }
                if started.elapsed() >= Duration::from_secs(60) {
                    return Err(HdfsError::Protocol(format!(
                        "timed out waiting for truncate of {path}"
                    )));
                }
                thread::sleep(Duration::from_millis(250));
            }
            out.push_str(&format!("Truncated {path} to length: {length}\n"));
        }
    }
    Ok(out)
}

fn usage() -> String {
    "usage: hdfs dfs <command> ...; run hdfs dfs -help".to_string()
}

fn parse_ls(args: &[String], recursive_alias: bool) -> Result<DfsOp, String> {
    let mut options = LsOptions {
        recursive: recursive_alias,
        human: false,
        directory: false,
        path_only: false,
        hide_non_printable: false,
        reverse: false,
        sort_time: false,
        sort_size: false,
        use_atime: false,
    };
    let mut paths = Vec::new();
    for arg in expand_short_args(args) {
        match arg.as_str() {
            "-R" => options.recursive = true,
            "-r" => options.reverse = true,
            "-h" => options.human = true,
            "-d" => options.directory = true,
            "-C" => options.path_only = true,
            "-q" => options.hide_non_printable = true,
            "-t" => options.sort_time = true,
            "-S" => options.sort_size = true,
            "-u" => options.use_atime = true,
            "-l" => {}
            flag if flag.starts_with('-') => return Err(format!("unknown ls flag {flag}")),
            path => paths.push(path.to_string()),
        }
    }
    Ok(DfsOp::Ls { paths, options })
}

fn parse_put(args: &[String], remove_local: bool) -> Result<DfsOp, String> {
    let mut options = CopyOptions {
        overwrite: false,
        preserve: false,
    };
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-f" => options.overwrite = true,
            "-p" => options.preserve = true,
            "-d" | "-l" => {}
            flag if flag.starts_with('-') && flag != "-" => {
                return Err(format!("unknown put flag {flag}"));
            }
            path => paths.push(path.to_string()),
        }
    }
    let Some((remote, locals)) = paths.split_last() else {
        return Err("usage: hdfs dfs -put [-f] [-p] <localsrc> ... <dst>".into());
    };
    if locals.is_empty() {
        return Err("usage: hdfs dfs -put [-f] [-p] <localsrc> ... <dst>".into());
    }
    Ok(DfsOp::Put {
        locals: locals.to_vec(),
        remote: remote.clone(),
        options,
        remove_local,
    })
}

fn parse_get(args: &[String], remove_remote: bool) -> Result<DfsOp, String> {
    let mut options = CopyOptions {
        overwrite: false,
        preserve: false,
    };
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-f" => options.overwrite = true,
            "-p" => options.preserve = true,
            "-crc" | "-ignoreCrc" => {}
            flag if flag.starts_with('-') && flag != "-" => {
                return Err(format!("unknown get flag {flag}"));
            }
            path => paths.push(path.to_string()),
        }
    }
    let Some((local, remotes)) = paths.split_last() else {
        return Err("usage: hdfs dfs -get [-f] [-p] <src> ... <localdst>".into());
    };
    if remotes.is_empty() {
        return Err("usage: hdfs dfs -get [-f] [-p] <src> ... <localdst>".into());
    }
    Ok(DfsOp::Get {
        remotes: remotes.to_vec(),
        local: local.clone(),
        options,
        remove_remote,
    })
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

fn parse_rm(args: &[String], recursive_alias: bool) -> Result<DfsOp, String> {
    let mut recursive = recursive_alias;
    let mut force = false;
    let mut skip_trash = false;
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-r" | "-R" => recursive = true,
            "-f" => force = true,
            "-skipTrash" => skip_trash = true,
            "-rf" | "-fr" | "-Rf" | "-fR" => {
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
        return Err("usage: hdfs dfs -rm [-r|-R] [-f] [-skipTrash] <path>...".into());
    }
    Ok(DfsOp::Rm {
        recursive,
        force,
        skip_trash,
        paths,
    })
}

fn parse_paths(args: &[String], command: &str) -> Result<Vec<String>, String> {
    if args.is_empty() || args.iter().any(|arg| arg.starts_with('-') && arg != "-") {
        return Err(format!("usage: hdfs dfs {command} <path>..."));
    }
    Ok(args.to_vec())
}

fn parse_checksum(args: &[String]) -> Result<DfsOp, String> {
    let mut verbose = false;
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-v" => verbose = true,
            flag if flag.starts_with('-') => return Err(format!("unknown checksum flag {flag}")),
            path => paths.push(path.to_string()),
        }
    }
    if paths.is_empty() {
        return Err("usage: hdfs dfs -checksum [-v] <src> ...".into());
    }
    Ok(DfsOp::Checksum { verbose, paths })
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
    let mut preserve = false;
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-f" => overwrite = true,
            "-d" => {}
            other if other == "-p" || other.starts_with("-p") => preserve = true,
            flag if flag.starts_with('-') => return Err(format!("unknown cp flag {flag}")),
            path => paths.push(path.to_string()),
        }
    }
    let Some((dest, sources)) = paths.split_last() else {
        return Err("usage: hdfs dfs -cp [-f] [-p] [-d] <src>... <dst>".into());
    };
    if sources.is_empty() {
        return Err("usage: hdfs dfs -cp [-f] [-p] [-d] <src>... <dst>".into());
    }
    Ok(DfsOp::Cp {
        sources: sources.to_vec(),
        dest: dest.clone(),
        overwrite,
        preserve,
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

fn parse_du(args: &[String], summary_alias: bool) -> Result<DfsOp, String> {
    let mut summary = summary_alias;
    let mut human = false;
    let mut header = false;
    let mut exclude_snapshots = false;
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-s" => summary = true,
            "-h" => human = true,
            "-v" => header = true,
            "-x" => exclude_snapshots = true,
            flag if flag.starts_with('-') => return Err(format!("unknown du flag {flag}")),
            path => paths.push(path.to_string()),
        }
    }
    Ok(DfsOp::Du {
        summary,
        human,
        header,
        exclude_snapshots,
        paths,
    })
}

fn parse_count(args: &[String]) -> Result<DfsOp, String> {
    let mut quota = false;
    let mut human = false;
    let mut header = false;
    let mut usage_only = false;
    let mut exclude_snapshots = false;
    let mut show_snapshots = false;
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-q" => quota = true,
            "-h" => human = true,
            "-v" => header = true,
            "-u" => usage_only = true,
            "-x" => exclude_snapshots = true,
            "-s" => show_snapshots = true,
            flag if flag.starts_with('-') => return Err(format!("unknown count flag {flag}")),
            path => paths.push(path.to_string()),
        }
    }
    if paths.is_empty() {
        return Err("usage: hdfs dfs -count [-q] [-h] [-v] [-u] [-x] [-s] <path>...".into());
    }
    Ok(DfsOp::Count {
        quota,
        human,
        header,
        usage_only,
        exclude_snapshots,
        show_snapshots,
        paths,
    })
}

fn parse_df(args: &[String]) -> Result<DfsOp, String> {
    let mut human = false;
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-h" => human = true,
            flag if flag.starts_with('-') => return Err(format!("unknown df flag {flag}")),
            path => paths.push(path.to_string()),
        }
    }
    Ok(DfsOp::Df { human, paths })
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
    let mut change_atime = false;
    let mut change_mtime = false;
    let mut timestamp = None;
    let mut paths = Vec::new();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-c" => no_create = true,
            "-a" => change_atime = true,
            "-m" => change_mtime = true,
            "-t" => {
                i += 1;
                let Some(value) = args.get(i) else {
                    return Err("missing timestamp for -touch -t".into());
                };
                timestamp = Some(value.clone());
            }
            flag if flag.starts_with('-') => return Err(format!("unknown touch flag {flag}")),
            path => paths.push(path.to_string()),
        }
        i += 1;
    }
    if paths.is_empty() {
        return Err("usage: hdfs dfs -touch [-a] [-m] [-t timestamp] [-c] <path>...".into());
    }
    Ok(DfsOp::Touch {
        paths,
        no_create,
        change_atime,
        change_mtime,
        timestamp,
    })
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

fn parse_one_path(args: &[String], command: &str) -> Result<String, String> {
    match args {
        [path] if !path.starts_with('-') => Ok(path.clone()),
        _ => Err(format!("usage: hdfs dfs {command} <path>")),
    }
}

fn parse_tail(args: &[String]) -> Result<DfsOp, String> {
    let mut follow = false;
    let mut sleep_ms = 5000;
    let mut paths = Vec::new();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-f" => follow = true,
            "-s" => {
                i += 1;
                let Some(value) = args.get(i) else {
                    return Err("missing sleep interval for -tail -s".into());
                };
                sleep_ms = value
                    .parse()
                    .map_err(|_| format!("invalid sleep interval {value}"))?;
            }
            flag if flag.starts_with('-') => return Err(format!("unknown tail flag {flag}")),
            path => paths.push(path.to_string()),
        }
        i += 1;
    }
    match paths.as_slice() {
        [path] => Ok(DfsOp::Tail {
            path: path.clone(),
            follow,
            sleep_ms,
        }),
        _ => Err("usage: hdfs dfs -tail [-f] [-s ms] <path>".into()),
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

fn parse_getmerge(args: &[String]) -> Result<DfsOp, String> {
    let mut newline = false;
    let mut skip_empty = false;
    let mut paths = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-nl" => newline = true,
            "-skip-empty-file" => skip_empty = true,
            flag if flag.starts_with('-') => return Err(format!("unknown getmerge flag {flag}")),
            path => paths.push(path.to_string()),
        }
    }
    let Some((local, sources)) = paths.split_last() else {
        return Err(
            "usage: hdfs dfs -getmerge [-nl] [-skip-empty-file] <src> ... <localdst>".into(),
        );
    };
    if sources.is_empty() {
        return Err(
            "usage: hdfs dfs -getmerge [-nl] [-skip-empty-file] <src> ... <localdst>".into(),
        );
    }
    Ok(DfsOp::GetMerge {
        sources: sources.to_vec(),
        local: local.clone(),
        newline,
        skip_empty,
    })
}

fn parse_find(args: &[String]) -> Result<DfsOp, String> {
    let mut paths = Vec::new();
    let mut name = None;
    let mut iname = false;
    let mut print0 = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-name" | "-iname" => {
                iname = args[i] == "-iname";
                i += 1;
                let Some(value) = args.get(i) else {
                    return Err("missing pattern for -find -name".into());
                };
                name = Some(value.clone());
            }
            "-print" => {}
            "-print0" => print0 = true,
            flag if flag.starts_with('-') => return Err(format!("unknown find expression {flag}")),
            path => paths.push(path.to_string()),
        }
        i += 1;
    }
    Ok(DfsOp::Find {
        paths,
        name,
        iname,
        print0,
    })
}

fn parse_truncate(args: &[String]) -> Result<DfsOp, String> {
    let mut wait = false;
    let mut positional = Vec::new();
    for arg in args {
        match arg.as_str() {
            "-w" => wait = true,
            flag if flag.starts_with('-') => return Err(format!("unknown truncate flag {flag}")),
            value => positional.push(value.to_string()),
        }
    }
    let Some((length, paths)) = positional.split_first() else {
        return Err("usage: hdfs dfs -truncate [-w] <length> <path> ...".into());
    };
    if paths.is_empty() {
        return Err("usage: hdfs dfs -truncate [-w] <length> <path> ...".into());
    }
    let length: u64 = length
        .parse()
        .map_err(|_| format!("invalid truncate length {length}"))?;
    Ok(DfsOp::Truncate {
        length,
        paths: paths.to_vec(),
        wait,
    })
}

fn parse_concat(args: &[String]) -> Result<DfsOp, String> {
    if args.len() < 3 {
        return Err("usage: hdfs dfs -concat <target> <src> ...".into());
    }
    Ok(DfsOp::Concat {
        target: args[0].clone(),
        sources: args[1..].to_vec(),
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

fn expand_short_args(args: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    for arg in args {
        if arg.starts_with('-') && arg.len() > 2 && !arg.starts_with("--") {
            for ch in arg.chars().skip(1) {
                out.push(format!("-{ch}"));
            }
        } else {
            out.push(arg.clone());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    fn default_ls() -> LsOptions {
        LsOptions {
            recursive: false,
            human: false,
            directory: false,
            path_only: false,
            hide_non_printable: false,
            reverse: false,
            sort_time: false,
            sort_size: false,
            use_atime: false,
        }
    }

    #[test]
    fn parses_the_hadoop_dfs_surface() {
        assert_eq!(
            parse_dfs(&args(&["-ls"])).unwrap(),
            DfsOp::Ls {
                paths: Vec::new(),
                options: default_ls(),
            }
        );
        let parsed = parse_dfs(&args(&["-ls", "-R", "-h", "/a"])).unwrap();
        match parsed {
            DfsOp::Ls { paths, options } => {
                assert_eq!(paths, vec!["/a".to_string()]);
                assert!(options.recursive);
                assert!(options.human);
            }
            other => panic!("{other:?}"),
        }
        let reverse = parse_dfs(&args(&["-ls", "-r", "/a"])).unwrap();
        match reverse {
            DfsOp::Ls { options, .. } => {
                assert!(options.reverse);
                assert!(!options.recursive);
            }
            other => panic!("{other:?}"),
        }
        match parse_dfs(&args(&["-put", "local", "/remote"])).unwrap() {
            DfsOp::Put { locals, remote, .. } => {
                assert_eq!(locals, vec!["local".to_string()]);
                assert_eq!(remote, "/remote");
            }
            other => panic!("{other:?}"),
        }
        match parse_dfs(&args(&["-get", "/remote", "local"])).unwrap() {
            DfsOp::Get { remotes, local, .. } => {
                assert_eq!(remotes, vec!["/remote".to_string()]);
                assert_eq!(local, "local");
            }
            other => panic!("{other:?}"),
        }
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
                skip_trash: false,
                paths: vec!["/a".into()],
            }
        );
        assert_eq!(
            parse_dfs(&args(&["-rm", "-r", "-skipTrash", "/a"])).unwrap(),
            DfsOp::Rm {
                recursive: true,
                force: false,
                skip_trash: true,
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
        match parse_dfs(&args(&["-cp", "-f", "/a", "/b"])).unwrap() {
            DfsOp::Cp {
                sources,
                dest,
                overwrite,
                ..
            } => {
                assert_eq!(sources, vec!["/a".to_string()]);
                assert_eq!(dest, "/b");
                assert!(overwrite);
            }
            other => panic!("{other:?}"),
        }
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
                exclude_snapshots: false,
                paths: vec!["/a".into()],
            }
        );
        match parse_dfs(&args(&["-count", "-q", "-h", "-v", "/a"])).unwrap() {
            DfsOp::Count {
                quota,
                human,
                header,
                paths,
                ..
            } => {
                assert!(quota && human && header);
                assert_eq!(paths, vec!["/a".to_string()]);
            }
            other => panic!("{other:?}"),
        }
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
        match parse_dfs(&args(&["-tail", "/f"])).unwrap() {
            DfsOp::Tail { path, follow, .. } => {
                assert_eq!(path, "/f");
                assert!(!follow);
            }
            other => panic!("{other:?}"),
        }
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

    #[test]
    fn parses_the_new_parity_verbs_and_flags() {
        assert!(matches!(
            parse_dfs(&args(&["-df", "-h"])).unwrap(),
            DfsOp::Df { human: true, .. }
        ));
        assert!(matches!(
            parse_dfs(&args(&["-copyFromLocal", "a", "/b"])).unwrap(),
            DfsOp::Put { .. }
        ));
        assert!(matches!(
            parse_dfs(&args(&["-getmerge", "-nl", "/src", "out"])).unwrap(),
            DfsOp::GetMerge { newline: true, .. }
        ));
        assert!(matches!(
            parse_dfs(&args(&["-find", "/data", "-name", "*.txt"])).unwrap(),
            DfsOp::Find { .. }
        ));
        assert!(matches!(
            parse_dfs(&args(&["-text", "/a.gz"])).unwrap(),
            DfsOp::Text { .. }
        ));
        assert!(matches!(
            parse_dfs(&args(&["-truncate", "-w", "10", "/a"])).unwrap(),
            DfsOp::Truncate { wait: true, .. }
        ));
        assert!(matches!(
            parse_dfs(&args(&["-concat", "/t", "/a", "/b"])).unwrap(),
            DfsOp::Concat { .. }
        ));
        assert!(matches!(
            parse_dfs(&args(&["-checksum", "-v", "/a"])).unwrap(),
            DfsOp::Checksum { verbose: true, .. }
        ));
        assert!(matches!(
            parse_dfs(&args(&["-help", "ls"])).unwrap(),
            DfsOp::Help { .. }
        ));
        assert!(matches!(
            parse_dfs(&args(&["-usage"])).unwrap(),
            DfsOp::Usage { .. }
        ));
        match parse_dfs(&args(&["-ls", "-ltr", "/a", "/b"])).unwrap() {
            DfsOp::Ls { paths, options } => {
                assert_eq!(paths, vec!["/a".to_string(), "/b".to_string()]);
                assert!(options.sort_time && options.reverse);
            }
            other => panic!("{other:?}"),
        }
        match parse_dfs(&args(&["-put", "-f", "-p", "a", "b", "/dir"])).unwrap() {
            DfsOp::Put {
                locals, options, ..
            } => {
                assert_eq!(locals, vec!["a".to_string(), "b".to_string()]);
                assert!(options.overwrite && options.preserve);
            }
            other => panic!("{other:?}"),
        }
        match parse_dfs(&args(&["-count", "-u", "-x", "/a"])).unwrap() {
            DfsOp::Count { usage_only, .. } => assert!(usage_only),
            other => panic!("{other:?}"),
        }
        match parse_dfs(&args(&["-tail", "-f", "/a"])).unwrap() {
            DfsOp::Tail { follow, .. } => assert!(follow),
            other => panic!("{other:?}"),
        }
        match parse_dfs(&args(&["-touch", "-c", "/a"])).unwrap() {
            DfsOp::Touch { no_create, .. } => assert!(no_create),
            other => panic!("{other:?}"),
        }
    }
}
