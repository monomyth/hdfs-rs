use hdfs_client::{AdminAction, SafeMode};

pub fn parse_dfsadmin(args: &[String]) -> Result<AdminAction, String> {
    match args {
        [cmd] if cmd == "-report" => Ok(AdminAction::Report),
        [cmd, mode] if cmd == "-safemode" => Ok(AdminAction::Safemode(parse_mode(mode)?)),
        [cmd] if cmd == "-help" || cmd == "help" => Err(usage()),
        [] => Err(usage()),
        [cmd, ..] => Err(format!("unknown dfsadmin command {cmd}; {}", usage())),
    }
}

fn parse_mode(mode: &str) -> Result<SafeMode, String> {
    match mode {
        "get" => Ok(SafeMode::Get),
        "enter" => Ok(SafeMode::Enter),
        "leave" => Ok(SafeMode::Leave),
        other => Err(format!(
            "unknown safemode action {other}; expected get, enter, or leave"
        )),
    }
}

fn usage() -> String {
    "usage: hdfs dfsadmin -report | -safemode get|enter|leave".into()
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
            AdminAction::Safemode(SafeMode::Get)
        );
        assert!(parse_dfsadmin(&args(&["-refreshNodes"])).is_err());
    }
}
