use hdfs_client::{cat, format_entry, get, list_status, mkdir, put, remove, Blocks, Names, Rpc};
use hdfs_proto::HdfsError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DfsOp {
    Ls {
        path: String,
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
        "-setrep" => {
            Err("hdfs dfs -setrep is refused; this client does not change replication".into())
        }
        other => Err(format!(
            "unknown dfs command {other}; expected -ls, -put, -get, -mkdir, -rm, or -cat"
        )),
    }
}

pub fn execute_dfs<R: Rpc, B: Blocks>(
    op: &DfsOp,
    names: &mut Names<'_, R>,
    blocks: &mut B,
) -> Result<Vec<u8>, HdfsError> {
    match op {
        DfsOp::Ls { path } => {
            let listing = list_status(names, path)?;
            let mut lines = Vec::new();
            if listing.directory {
                lines.push(format!("Found {} items", listing.entries.len()));
            }
            for entry in &listing.entries {
                lines.push(format_entry(entry));
            }
            let mut text = lines.join("\n");
            if !text.is_empty() {
                text.push('\n');
            }
            Ok(text.into_bytes())
        }
        DfsOp::Put { local, remote } => {
            put(names, blocks, local, remote)?;
            Ok(Vec::new())
        }
        DfsOp::Get { remote, local } => {
            get(names, blocks, remote, local)?;
            Ok(Vec::new())
        }
        DfsOp::Mkdir { parents, paths } => {
            for path in paths {
                mkdir(names, path, *parents)?;
            }
            Ok(Vec::new())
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
            Ok(Vec::new())
        }
        DfsOp::Cat { paths } => {
            let mut out = Vec::new();
            for path in paths {
                out.extend(cat(names, blocks, path)?);
            }
            Ok(out)
        }
    }
}

fn usage() -> String {
    "usage: hdfs dfs -ls|-put|-get|-mkdir|-rm|-cat ...".to_string()
}

fn parse_ls(args: &[String]) -> Result<DfsOp, String> {
    match args {
        [] => Ok(DfsOp::Ls { path: "/".into() }),
        [path] if !path.starts_with('-') => Ok(DfsOp::Ls { path: path.clone() }),
        _ => Err("usage: hdfs dfs -ls [path]".into()),
    }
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
            DfsOp::Ls { path: "/".into() }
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
        let refused = parse_dfs(&args(&["-setrep", "3", "/a"])).unwrap_err();
        assert!(refused.contains("refused"), "{refused}");
    }
}
