use std::process::Command;

fn hdfs() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_hdfs"));
    command.env_remove("HADOOP_CONF_DIR");
    command.env_remove("HADOOP_HOME");
    command
}

#[test]
fn help_lists_server_commands() {
    let output = hdfs().arg("--help").output().unwrap();
    assert!(output.status.success());
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("namenode"));
    assert!(text.contains("datanode"));
    assert!(text.contains("journalnode"));
    assert!(text.contains("dfsadmin"));
    assert!(text.contains("fsck"));
    assert!(text.contains("haadmin"));
    assert!(text.contains("config"));
}

#[test]
fn datanode_with_defaults_exits_zero() {
    let output = hdfs().arg("datanode").output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn dfs_without_a_namenode_does_not_run() {
    let output = hdfs().args(["dfs", "-ls", "/"]).output().unwrap();
    assert!(!output.status.success());
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(err.contains("no namenode address"), "{err}");
}

#[test]
fn setrep_fsck_delete_and_failover_are_refused_before_a_connection() {
    for args in [
        vec!["dfs", "-setrep", "3", "/a"],
        vec!["fsck", "/", "-delete"],
        vec!["fsck", "-move", "/"],
        vec!["haadmin", "-failover", "nn1", "nn2"],
    ] {
        let output = hdfs().args(&args).output().unwrap();
        assert!(!output.status.success(), "{args:?}");
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(err.contains("refused"), "{args:?} {err}");
    }
    for args in [
        vec!["dfsadmin", "-report"],
        vec!["fsck", "/"],
        vec!["haadmin", "-getAllServiceState"],
    ] {
        let output = hdfs().args(&args).output().unwrap();
        assert!(!output.status.success(), "{args:?}");
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(err.contains("no namenode address"), "{args:?} {err}");
    }
}

#[test]
fn unknown_dfsadmin_command_still_fails_before_a_connection() {
    let output = hdfs().args(["dfsadmin", "-notACommand"]).output().unwrap();
    assert_eq!(output.status.code(), Some(2));
    let err = String::from_utf8(output.stderr).unwrap();
    assert!(
        err.contains("unknown dfsadmin command -notACommand"),
        "{err}"
    );
    assert!(output.stdout.is_empty());

    let rolled = hdfs().args(["dfsadmin", "-rollEdits"]).output().unwrap();
    assert_eq!(rolled.status.code(), Some(2));
    let err = String::from_utf8(rolled.stderr).unwrap();
    assert!(err.contains("no namenode address"), "{err}");
    assert!(!err.contains("unknown dfsadmin command"), "{err}");
    assert!(rolled.stdout.is_empty());
}

#[test]
fn convert_examples_to_json() {
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let out = std::env::temp_dir().join(format!("hdfs-rs-convert-{}.json", std::process::id()));
    let output = hdfs()
        .args([
            "config",
            "convert",
            "--core-site",
            root.join("examples/core-site.xml").to_str().unwrap(),
            "--hdfs-site",
            root.join("examples/hdfs-site.xml").to_str().unwrap(),
            "--out",
            out.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(err.contains("deprecated"), "{err}");
    let text = std::fs::read_to_string(&out).unwrap();
    assert!(text.contains("\"fs.defaultFS\": \"hdfs://127.0.0.1:8020\""));
    assert!(text.contains("\"dfs.replication\": 1"));
    assert!(text.contains("\"dfs.datanode.ipc.address\": \"127.0.0.1:9867\""));
    let _ = std::fs::remove_file(&out);
}
