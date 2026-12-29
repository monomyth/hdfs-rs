use hdfs_client::{
    dfsadmin_usage, parse_bandwidth, parse_quota_value, parse_storage_type, AdminAction,
    ReportFilter,
};

pub fn parse_dfsadmin(args: &[String]) -> Result<AdminAction, String> {
    match args {
        [cmd, rest @ ..] if cmd == "-report" => Ok(AdminAction::Report(parse_report_filter(rest)?)),
        [cmd, mode] if cmd == "-safemode" => Ok(AdminAction::Safemode(parse_mode(mode)?)),
        [cmd] if cmd == "-rollEdits" => Ok(AdminAction::RollEdits),
        [cmd] if cmd == "-refreshNodes" => Ok(AdminAction::RefreshNodes),
        [cmd] if cmd == "-printTopology" => Ok(AdminAction::PrintTopology),
        [cmd, rest @ ..] if cmd == "-saveNamespace" => parse_save_namespace(rest),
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
        [cmd, path] if cmd == "-allowSnapshot" => {
            Ok(AdminAction::AllowSnapshot { path: path.clone() })
        }
        [cmd, path] if cmd == "-disallowSnapshot" => {
            Ok(AdminAction::DisallowSnapshot { path: path.clone() })
        }
        [cmd, rest @ ..] if cmd == "-listOpenFiles" => parse_list_open_files(rest),
        [cmd, filename] if cmd == "-metasave" => Ok(AdminAction::MetaSave {
            filename: filename.clone(),
        }),
        [cmd] if cmd == "-help" || cmd == "help" => Ok(AdminAction::Help),
        [] => Err(usage()),
        [cmd, ..] => Err(format!("unknown dfsadmin command {cmd}; {}", usage())),
    }
}

fn parse_list_open_files(args: &[String]) -> Result<AdminAction, String> {
    let mut blocking_decommission = false;
    let mut path = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-blockingDecommission" => blocking_decommission = true,
            "-path" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err("missing value for -path".into());
                };
                path = Some(val.clone());
            }
            other => {
                return Err(format!(
                    "unknown -listOpenFiles flag {other}; expected -blockingDecommission or -path <path>"
                ));
            }
        }
        i += 1;
    }
    Ok(AdminAction::ListOpenFiles {
        blocking_decommission,
        path,
    })
}

fn parse_report_filter(args: &[String]) -> Result<ReportFilter, String> {
    let mut filter = ReportFilter::default();
    for arg in args {
        match arg.as_str() {
            "-live" => filter.live = true,
            "-dead" => filter.dead = true,
            "-decommissioning" => filter.decommissioning = true,
            "-enteringmaintenance" => filter.entering_maintenance = true,
            "-inmaintenance" => filter.in_maintenance = true,
            "-slownodes" => {
                return Err(
                    "-slownodes requires NamenodeProtocol.getSlowDatanodeReport, which this NameNode does not serve"
                        .into(),
                );
            }
            other => {
                return Err(format!(
                    "unknown -report flag {other}; expected -live, -dead, -decommissioning, -enteringmaintenance, or -inmaintenance"
                ));
            }
        }
    }
    Ok(filter)
}

fn parse_save_namespace(args: &[String]) -> Result<AdminAction, String> {
    let mut before_shutdown = false;
    let mut time_window = 0u64;
    let mut tx_gap = 0u64;
    let mut index = 0usize;
    while index < args.len() {
        match args[index].as_str() {
            "-beforeShutdown" => {
                before_shutdown = true;
                index += 1;
            }
            "-timeWindow" => {
                let Some(value) = args.get(index + 1) else {
                    return Err("-timeWindow requires a value".into());
                };
                time_window = value
                    .parse()
                    .map_err(|_| format!("invalid -timeWindow {value}"))?;
                index += 2;
            }
            "-txGap" => {
                let Some(value) = args.get(index + 1) else {
                    return Err("-txGap requires a value".into());
                };
                tx_gap = value
                    .parse()
                    .map_err(|_| format!("invalid -txGap {value}"))?;
                index += 2;
            }
            other => {
                return Err(format!(
                    "unknown -saveNamespace flag {other}; expected -beforeShutdown, -timeWindow, or -txGap"
                ));
            }
        }
    }
    Ok(AdminAction::SaveNamespace {
        time_window,
        tx_gap,
        before_shutdown,
    })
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
        "wait" => Ok(hdfs_client::SafeMode::Wait),
        "forceExit" => Ok(hdfs_client::SafeMode::ForceExit),
        other => Err(format!(
            "unknown safemode action {other}; expected get, enter, leave, wait, or forceExit"
        )),
    }
}

fn usage() -> String {
    dfsadmin_usage()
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
            AdminAction::Report(ReportFilter::default())
        );
        assert_eq!(
            parse_dfsadmin(&args(&["-safemode", "get"])).unwrap(),
            AdminAction::Safemode(hdfs_client::SafeMode::Get)
        );
        assert_eq!(
            parse_dfsadmin(&args(&["-safemode", "wait"])).unwrap(),
            AdminAction::Safemode(hdfs_client::SafeMode::Wait)
        );
        assert_eq!(
            parse_dfsadmin(&args(&["-safemode", "forceExit"])).unwrap(),
            AdminAction::Safemode(hdfs_client::SafeMode::ForceExit)
        );
        assert_eq!(
            parse_dfsadmin(&args(&["-refreshNodes"])).unwrap(),
            AdminAction::RefreshNodes
        );
        assert_eq!(
            parse_dfsadmin(&args(&["-printTopology"])).unwrap(),
            AdminAction::PrintTopology
        );
    }

    #[test]
    fn parses_report_filters_and_rejects_slownodes() {
        match parse_dfsadmin(&args(&["-report", "-live", "-dead"])).unwrap() {
            AdminAction::Report(filter) => {
                assert!(filter.live);
                assert!(filter.dead);
                assert!(!filter.list_all());
            }
            other => panic!("{other:?}"),
        }
        match parse_dfsadmin(&args(&[
            "-report",
            "-decommissioning",
            "-enteringmaintenance",
            "-inmaintenance",
        ]))
        .unwrap()
        {
            AdminAction::Report(filter) => {
                assert!(filter.decommissioning);
                assert!(filter.entering_maintenance);
                assert!(filter.in_maintenance);
            }
            other => panic!("{other:?}"),
        }
        let err = parse_dfsadmin(&args(&["-report", "-slownodes"])).unwrap_err();
        assert!(err.contains("getSlowDatanodeReport"), "{err}");
    }

    #[test]
    fn unknown_command_still_fails_and_roll_edits_is_accepted() {
        let err = parse_dfsadmin(&args(&["-notACommand"])).unwrap_err();
        assert!(
            err.contains("unknown dfsadmin command -notACommand"),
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
    fn parses_save_namespace_flags() {
        assert_eq!(
            parse_dfsadmin(&args(&["-saveNamespace"])).unwrap(),
            AdminAction::SaveNamespace {
                time_window: 0,
                tx_gap: 0,
                before_shutdown: false,
            }
        );
        assert_eq!(
            parse_dfsadmin(&args(&[
                "-saveNamespace",
                "-beforeShutdown",
                "-timeWindow",
                "30",
                "-txGap",
                "10"
            ]))
            .unwrap(),
            AdminAction::SaveNamespace {
                time_window: 30,
                tx_gap: 10,
                before_shutdown: true,
            }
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

    #[test]
    fn parses_list_open_files_and_metasave() {
        assert_eq!(
            parse_dfsadmin(&args(&[
                "-listOpenFiles",
                "-blockingDecommission",
                "-path",
                "/data"
            ]))
            .unwrap(),
            AdminAction::ListOpenFiles {
                blocking_decommission: true,
                path: Some("/data".into()),
            }
        );
        assert_eq!(
            parse_dfsadmin(&args(&["-metasave", "meta.out"])).unwrap(),
            AdminAction::MetaSave {
                filename: "meta.out".into(),
            }
        );
    }
}
