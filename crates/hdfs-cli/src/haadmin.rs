use hdfs_client::HaAction;

pub fn parse_haadmin(args: &[String]) -> Result<HaAction, String> {
    let mut force_active = false;
    let mut force_fence = false;
    let mut rest = Vec::new();
    for arg in args {
        if arg == "-forceactive" || arg == "--forceactive" {
            force_active = true;
        } else if arg == "-forcefence" || arg == "--forcefence" {
            force_fence = true;
        } else {
            rest.push(arg.as_str());
        }
    }
    match rest.as_slice() {
        [cmd] if *cmd == "-getAllServiceState" => Ok(HaAction::ServiceState { id: None }),
        [cmd, id] if *cmd == "-getServiceState" => Ok(HaAction::ServiceState {
            id: Some((*id).to_string()),
        }),
        [cmd, id] if *cmd == "-checkHealth" => Ok(HaAction::CheckHealth {
            id: (*id).to_string(),
        }),
        [cmd, id] if *cmd == "-transitionToActive" => Ok(HaAction::Transition {
            id: (*id).to_string(),
            active: true,
            force: force_active,
        }),
        [cmd, id] if *cmd == "-transitionToStandby" => Ok(HaAction::Transition {
            id: (*id).to_string(),
            active: false,
            force: force_active,
        }),
        [cmd, from, to] if *cmd == "-failover" => Ok(HaAction::Failover {
            from: (*from).to_string(),
            to: (*to).to_string(),
            force_fence,
            force_active,
        }),
        [cmd, ..] if *cmd == "-failover" => {
            Err("usage: hdfs haadmin -failover [--forcefence] [--forceactive] <from> <to>".into())
        }
        [cmd] if *cmd == "-help" || *cmd == "help" => Err(usage()),
        [] => Err(usage()),
        [cmd, ..] => Err(format!("unknown haadmin command {cmd}; {}", usage())),
    }
}

fn usage() -> String {
    "usage: hdfs haadmin -getServiceState <id> | -getAllServiceState | -checkHealth <id> | -transitionToActive [-forceactive] <id> | -transitionToStandby <id> | -failover [--forcefence] [--forceactive] <from> <to>"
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
            parse_haadmin(&args(&["-getAllServiceState"])).unwrap(),
            HaAction::ServiceState { id: None }
        );
        assert_eq!(
            parse_haadmin(&args(&["-getServiceState", "nn1"])).unwrap(),
            HaAction::ServiceState {
                id: Some("nn1".into())
            }
        );
        assert_eq!(
            parse_haadmin(&args(&["-failover", "nn1", "nn2"])).unwrap(),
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
            .unwrap(),
            HaAction::Failover {
                from: "nn1".into(),
                to: "nn2".into(),
                force_fence: true,
                force_active: true,
            }
        );
        assert!(
            parse_haadmin(&args(&["-transitionToActive", "nn2"])).unwrap()
                == HaAction::Transition {
                    id: "nn2".into(),
                    active: true,
                    force: false,
                }
        );
        assert_eq!(
            parse_haadmin(&args(&["-forceactive", "-transitionToActive", "nn2"])).unwrap(),
            HaAction::Transition {
                id: "nn2".into(),
                active: true,
                force: true,
            }
        );
    }
}
