use hdfs_client::{parse_bandwidth, parse_quota_value, parse_storage_type, AdminAction};

pub fn parse_dfsadmin(args: &[String]) -> Result<AdminAction, String> {
    match args {
        [cmd] if cmd == "-report" => Ok(AdminAction::Report),
        [cmd, mode] if cmd == "-safemode" => Ok(AdminAction::Safemode(parse_mode(mode)?)),
        [cmd] if cmd == "-rollEdits" => Ok(AdminAction::RollEdits),
        [cmd, quota, paths @ ..] if cmd == "-setQuota" && !paths.is_empty() => {
            let quota = parse_quota_value(quota)?;
            if quota == 0 {
                return Err("quota must be a positive integer".into());
            }
            Ok(AdminAction::SetQuota {
                quota,
                paths: paths.to_vec(),
            })
        }
        [cmd, paths @ ..] if cmd == "-clrQuota" && !paths.is_empty() => Ok(AdminAction::ClrQuota {
            paths: paths.to_vec(),
        }),
        [cmd, rest @ ..] if cmd == "-setSpaceQuota" => parse_space_quota(rest, false),
        [cmd, rest @ ..] if cmd == "-clrSpaceQuota" => parse_space_quota(rest, true),
        [cmd, bandwidth] if cmd == "-setBalancerBandwidth" => {
            Ok(AdminAction::SetBalancerBandwidth {
                bandwidth: parse_bandwidth(bandwidth)?,
            })
        }
        [cmd] if cmd == "-help" || cmd == "help" => Err(usage()),
        [] => Err(usage()),
        [cmd, ..] => Err(format!("unknown dfsadmin command {cmd}; {}", usage())),
    }
}

fn parse_space_quota(args: &[String], clear: bool) -> Result<AdminAction, String> {
    let mut storage_type = None;
    let mut rest = Vec::new();
    let mut index = 0usize;
    while index < args.len() {
        if args[index] == "-storageType" {
            let Some(name) = args.get(index + 1) else {
                return Err("-storageType requires a value".into());
            };
            storage_type = Some(parse_storage_type(name)?);
            index += 2;
            continue;
        }
        rest.push(args[index].clone());
        index += 1;
    }
    if clear {
        if rest.is_empty() {
            return Err(usage());
        }
        return Ok(AdminAction::ClrSpaceQuota {
            storage_type,
            paths: rest,
        });
    }
    let Some((quota, paths)) = rest.split_first() else {
        return Err(usage());
    };
    if paths.is_empty() {
        return Err(usage());
    }
    Ok(AdminAction::SetSpaceQuota {
        quota: parse_quota_value(quota)?,
        storage_type,
        paths: paths.to_vec(),
    })
}

fn parse_mode(mode: &str) -> Result<hdfs_client::SafeMode, String> {
    match mode {
        "get" => Ok(hdfs_client::SafeMode::Get),
        "enter" => Ok(hdfs_client::SafeMode::Enter),
        "leave" => Ok(hdfs_client::SafeMode::Leave),
        other => Err(format!(
            "unknown safemode action {other}; expected get, enter, or leave"
        )),
    }
}

fn usage() -> String {
    "usage: hdfs dfsadmin -report | -safemode get|enter|leave | -rollEdits | -setQuota <quota> <dirname>... | -clrQuota <dirname>... | -setSpaceQuota <quota> [-storageType <type>] <dirname>... | -clrSpaceQuota [-storageType <type>] <dirname>... | -setBalancerBandwidth <bandwidth> | -getBalancerBandwidth <datanode>".into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn parses_report_and_safemode() {
        assert_eq!(
            parse_dfsadmin(&args(&["-report"])).unwrap(),
            AdminAction::Report
        );
        assert_eq!(
            parse_dfsadmin(&args(&["-safemode", "get"])).unwrap(),
            AdminAction::Safemode(hdfs_client::SafeMode::Get)
        );
        assert!(parse_dfsadmin(&args(&["-refreshNodes"])).is_err());
    }

    #[test]
    fn unknown_command_still_fails_and_roll_edits_is_accepted() {
        let err = parse_dfsadmin(&args(&["-refreshNodes"])).unwrap_err();
        assert!(
            err.contains("unknown dfsadmin command -refreshNodes"),
            "{err}"
        );
        assert_eq!(
            parse_dfsadmin(&args(&["-rollEdits"])).unwrap(),
            AdminAction::RollEdits
        );
        let extra = parse_dfsadmin(&args(&["-rollEdits", "now"])).unwrap_err();
        assert!(
            extra.contains("unknown dfsadmin command -rollEdits"),
            "{extra}"
        );
    }

    #[test]
    fn parses_quota_commands_and_binary_prefixes() {
        assert_eq!(
            parse_dfsadmin(&args(&["-setQuota", "100", "/data", "/tmp"])).unwrap(),
            AdminAction::SetQuota {
                quota: 100,
                paths: vec!["/data".into(), "/tmp".into()],
            }
        );
        assert_eq!(
            parse_dfsadmin(&args(&["-clrQuota", "/data"])).unwrap(),
            AdminAction::ClrQuota {
                paths: vec!["/data".into()],
            }
        );
        assert_eq!(
            parse_dfsadmin(&args(&["-setSpaceQuota", "2g", "/data"])).unwrap(),
            AdminAction::SetSpaceQuota {
                quota: 2 * 1024 * 1024 * 1024,
                storage_type: None,
                paths: vec!["/data".into()],
            }
        );
        match parse_dfsadmin(&args(&[
            "-setSpaceQuota",
            "1m",
            "-storageType",
            "SSD",
            "/data",
        ]))
        .unwrap()
        {
            AdminAction::SetSpaceQuota {
                quota,
                storage_type,
                paths,
            } => {
                assert_eq!(quota, 1024 * 1024);
                assert_eq!(storage_type, Some(2));
                assert_eq!(paths, vec!["/data".to_string()]);
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(
            parse_dfsadmin(&args(&["-clrSpaceQuota", "/data"])).unwrap(),
            AdminAction::ClrSpaceQuota {
                storage_type: None,
                paths: vec!["/data".into()],
            }
        );
        assert!(parse_dfsadmin(&args(&["-setQuota", "0", "/data"])).is_err());
    }

    #[test]
    fn parses_set_balancer_bandwidth() {
        assert_eq!(
            parse_dfsadmin(&args(&["-setBalancerBandwidth", "1048576"])).unwrap(),
            AdminAction::SetBalancerBandwidth {
                bandwidth: 1_048_576
            }
        );
        assert_eq!(
            parse_dfsadmin(&args(&["-setBalancerBandwidth", "1m"])).unwrap(),
            AdminAction::SetBalancerBandwidth {
                bandwidth: 1024 * 1024
            }
        );
    }
}
