use hdfs_client::HaAction;

pub fn parse_haadmin(args: &[String]) -> Result<HaAction, String> {
    let mut force = false;
    let mut rest = Vec::new();
    for arg in args {
        if arg == "-forceactive" || arg == "--forceactive" {
            force = true;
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
            force,
        }),
        [cmd, id] if *cmd == "-transitionToStandby" => Ok(HaAction::Transition {
            id: (*id).to_string(),
            active: false,
            force,
        }),
        [cmd, ..] if *cmd == "-failover" => {
            Err("hdfs haadmin -failover is refused; this client does not fence a namenode".into())
        }
        [cmd] if *cmd == "-help" || *cmd == "help" => Err(usage()),
        [] => Err(usage()),
        [cmd, ..] => Err(format!("unknown haadmin command {cmd}; {}", usage())),
    }
}

fn usage() -> String {
    "usage: hdfs haadmin -getServiceState <id> | -getAllServiceState | -checkHealth <id> | -transitionToActive [-forceactive] <id> | -transitionToStandby <id>"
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
        let refused = parse_haadmin(&args(&["-failover", "nn1", "nn2"])).unwrap_err();
        assert!(refused.contains("refused"), "{refused}");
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
