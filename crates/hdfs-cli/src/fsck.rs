use hdfs_client::FsckOptions;

pub fn parse_fsck(args: &[String]) -> Result<FsckOptions, String> {
    let mut path = None;
    let mut files = false;
    let mut blocks = false;
    let mut locations = false;
    for arg in args {
        match arg.as_str() {
            "-files" => files = true,
            "-blocks" => blocks = true,
            "-locations" => locations = true,
            "-delete" => {
                return Err("hdfs fsck -delete is refused".into());
            }
            "-move" => {
                return Err("hdfs fsck -move is refused".into());
            }
            "-help" | "help" => return Err(usage()),
            flag if flag.starts_with('-') => {
                return Err(format!("unknown fsck flag {flag}"));
            }
            other => {
                if path.is_some() {
                    return Err(usage());
                }
                path = Some(other.to_string());
            }
        }
    }
    Ok(FsckOptions {
        path: path.unwrap_or_else(|| "/".into()),
        files,
        blocks,
        locations,
    })
}

fn usage() -> String {
    "usage: hdfs fsck [path] [-files] [-blocks] [-locations]".into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn parses_read_only_fsck_and_refuses_delete() {
        let opts = parse_fsck(&args(&["/data", "-files", "-blocks"])).unwrap();
        assert_eq!(opts.path, "/data");
        assert!(opts.files);
        assert!(opts.blocks);
        assert!(!opts.locations);
        assert!(parse_fsck(&args(&["/", "-delete"]))
            .unwrap_err()
            .contains("refused"));
        assert!(parse_fsck(&args(&["-move", "/"]))
            .unwrap_err()
            .contains("refused"));
    }
}
