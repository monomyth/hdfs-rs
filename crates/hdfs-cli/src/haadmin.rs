use hdfs_client::HaAction;

/// Parsed `hdfs haadmin` invocation, including Hadoop 3.5.0 flags that are
/// not part of the HA RPC itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HaCommand {
    pub nameservice: Option<String>,
    pub force_manual: bool,
    pub action: HaAction,
}

pub fn parse_haadmin(args: &[String]) -> Result<HaCommand, String> {
    let mut force_active = false;
    let mut force_fence = false;
    let mut force_manual = false;
    let mut nameservice = None;
    let mut rest = Vec::new();
    let mut index = 0usize;
    while index < args.len() {
        let arg = args[index].as_str();
        if arg == "-forceactive" || arg == "--forceactive" {
            force_active = true;
        } else if arg == "-forcefence" || arg == "--forcefence" {
            force_fence = true;
        } else if arg == "-forcemanual" || arg == "--forcemanual" {
            force_manual = true;
        } else if arg == "-ns" || arg == "--ns" {
            let Some(value) = args.get(index + 1) else {
                return Err("missing nameservice ID".into());
            };
            nameservice = Some(value.clone());
            index += 2;
            continue;
        } else {
            rest.push(arg);
        }
        index += 1;
    }
    let action = match rest.as_slice() {
        [cmd] if *cmd == "-getAllServiceState" => HaAction::ServiceState { id: None },
        [cmd, id] if *cmd == "-getServiceState" => HaAction::ServiceState {
            id: Some((*id).to_string()),
        },
        [cmd, id] if *cmd == "-checkHealth" => HaAction::CheckHealth {
            id: (*id).to_string(),
        },
        [cmd, id] if *cmd == "-transitionToActive" => HaAction::Transition {
            id: (*id).to_string(),
            active: true,
            observer: false,
            force: force_active,
        },
        [cmd, id] if *cmd == "-transitionToStandby" => HaAction::Transition {
            id: (*id).to_string(),
            active: false,
            observer: false,
            force: force_active,
        },
        [cmd, id] if *cmd == "-transitionToObserver" => HaAction::Transition {
            id: (*id).to_string(),
            active: false,
            observer: true,
            force: false,
        },
        [cmd, from, to] if *cmd == "-failover" => HaAction::Failover {
            from: (*from).to_string(),
            to: (*to).to_string(),
            force_fence,
            force_active,
        },
        [cmd, ..] if *cmd == "-failover" => {
            return Err(
                "usage: hdfs haadmin -failover [--forcefence] [--forceactive] <from> <to>".into(),
            );
        }
        [cmd] if *cmd == "-help" || *cmd == "help" => {
            return Ok(HaCommand {
                nameservice,
                force_manual,
                action: HaAction::Help,
            });
        }
        [] => return Err(usage()),
        [cmd, ..] => return Err(format!("unknown haadmin command {cmd}; {}", usage())),
    };
    Ok(HaCommand {
        nameservice,
        force_manual,
        action,
    })
}

fn usage() -> String {
    "usage: hdfs haadmin [-ns <nameserviceId>] -getServiceState <id> | -getAllServiceState | -checkHealth <id> | -transitionToActive [--forceactive] [--forcemanual] <id> | -transitionToStandby [--forcemanual] <id> | -transitionToObserver [--forcemanual] <id> | -failover [--forcefence] [--forceactive] <from> <to>"
        .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn parses_ha_reads_and_refuses_failover() {
        assert_eq!(
            parse_haadmin(&args(&["-getAllServiceState"]))
                .unwrap()
                .action,
            HaAction::ServiceState { id: None }
        );
        assert_eq!(
            parse_haadmin(&args(&["-getServiceState", "nn1"]))
                .unwrap()
                .action,
            HaAction::ServiceState {
                id: Some("nn1".into())
            }
        );
        assert_eq!(
            parse_haadmin(&args(&["-failover", "nn1", "nn2"]))
                .unwrap()
                .action,
            HaAction::Failover {
                from: "nn1".into(),
                to: "nn2".into(),
                force_fence: false,
                force_active: false,
            }
        );
        assert_eq!(
            parse_haadmin(&args(&[
                "-failover",
                "--forcefence",
                "--forceactive",
                "nn1",
                "nn2"
            ]))
            .unwrap()
            .action,
            HaAction::Failover {
                from: "nn1".into(),
                to: "nn2".into(),
                force_fence: true,
                force_active: true,
            }
        );
        assert!(
            parse_haadmin(&args(&["-transitionToActive", "nn2"]))
                .unwrap()
                .action
                == HaAction::Transition {
                    id: "nn2".into(),
                    active: true,
                    observer: false,
                    force: false,
                }
        );
        assert_eq!(
            parse_haadmin(&args(&["-forceactive", "-transitionToActive", "nn2"]))
                .unwrap()
                .action,
            HaAction::Transition {
                id: "nn2".into(),
                active: true,
                observer: false,
                force: true,
            }
        );
    }

    #[test]
    fn parses_ns_forcemanual_and_observer() {
        let parsed = parse_haadmin(&args(&[
            "-ns",
            "ns1",
            "--forcemanual",
            "-transitionToStandby",
            "nn1",
        ]))
        .unwrap();
        assert_eq!(parsed.nameservice.as_deref(), Some("ns1"));
        assert!(parsed.force_manual);
        assert_eq!(
            parsed.action,
            HaAction::Transition {
                id: "nn1".into(),
                active: false,
                observer: false,
                force: false,
            }
        );
        assert_eq!(
            parse_haadmin(&args(&["-transitionToObserver", "nn2"]))
                .unwrap()
                .action,
            HaAction::Transition {
                id: "nn2".into(),
                active: false,
                observer: true,
                force: false,
            }
        );
        assert!(parse_haadmin(&args(&["-ns"])).is_err());
    }
}
