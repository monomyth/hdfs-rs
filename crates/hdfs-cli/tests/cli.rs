use std::process::Command;

fn hdfs() -> Command {
    Command::new(env!("CARGO_BIN_EXE_hdfs"))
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
fn dfs_ls_is_not_implemented() {
    let output = hdfs().args(["dfs", "-ls", "/"]).output().unwrap();
    assert!(!output.status.success());
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(err.contains("not implemented"), "{err}");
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
