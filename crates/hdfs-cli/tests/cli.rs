use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use hdfs_proto::vendor::hadoop::common::{
    rpc_response_header_proto, HaServiceStateProto, RpcRequestHeaderProto, RpcResponseHeaderProto,
};
use hdfs_proto::vendor::hadoop::hdfs::{HaServiceStateResponseProto, RollEditsResponseProto};
use prost::Message;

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
    assert!(text.contains("zkfc"));
    assert!(text.contains("dfsadmin"));
    assert!(text.contains("fsck"));
    assert!(text.contains("haadmin"));
    assert!(text.contains("config"));
}

#[test]
fn zkfc_without_a_quorum_exits_before_connecting() {
    let output = hdfs().arg("zkfc").output().unwrap();
    assert!(!output.status.success());
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(
        err.contains("dfs.nameservices") || err.contains("ha.zookeeper.quorum"),
        "{err}"
    );
    assert!(!err.contains("connect failed"), "{err}");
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

#[test]
fn roll_edits_exits_zero_when_a_standby_probe_times_out() {
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let active = TcpListener::bind("127.0.0.1:0").unwrap();
    let silent_addr = silent.local_addr().unwrap();
    let active_addr = active.local_addr().unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let active_calls = Arc::clone(&calls);
    let accepts = Arc::new(AtomicUsize::new(0));
    let active_accepts = Arc::clone(&accepts);
    thread::spawn(move || accept_for(silent, Duration::from_secs(8), hang));
    thread::spawn(move || {
        accept_for(active, Duration::from_secs(8), move |stream| {
            active_accepts.fetch_add(1, Ordering::SeqCst);
            serve_namenode(
                stream,
                HaServiceStateProto::Active,
                77,
                false,
                &active_calls,
            );
        });
    });
    let dir = conf_dir(
        "silent-standby",
        &silent_addr.to_string(),
        &active_addr.to_string(),
    );
    let output = hdfs()
        .env("HADOOP_CONF_DIR", &dir)
        .args(["dfsadmin", "-rollEdits"])
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&output.stderr);
    let out = String::from_utf8_lossy(&output.stdout);
    assert_eq!(output.status.code(), Some(0), "stderr {err} stdout {out}");
    assert!(err.contains("standby"), "{err}");
    assert!(out.contains("New segment starts at txid 77"), "{out}");
    let seen = calls.lock().unwrap().clone();
    assert_eq!(accepts.load(Ordering::SeqCst), 1, "{seen:?}");
    assert!(seen.contains(&"getHAServiceState".to_string()), "{seen:?}");
    assert_eq!(
        seen.iter()
            .filter(|call| call.as_str() == "rollEdits")
            .count(),
        1,
        "{seen:?}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn roll_edits_does_not_roll_when_no_namenode_is_active() {
    let nn1 = TcpListener::bind("127.0.0.1:0").unwrap();
    let nn2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let nn1_addr = nn1.local_addr().unwrap();
    let nn2_addr = nn2.local_addr().unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let nn1_calls = Arc::clone(&calls);
    let nn2_calls = Arc::clone(&calls);
    thread::spawn(move || {
        accept_for(nn1, Duration::from_secs(8), move |stream| {
            serve_namenode(stream, HaServiceStateProto::Standby, 1, false, &nn1_calls);
        });
    });
    thread::spawn(move || {
        accept_for(nn2, Duration::from_secs(8), move |stream| {
            serve_namenode(stream, HaServiceStateProto::Standby, 1, false, &nn2_calls);
        });
    });
    let dir = conf_dir("no-active", &nn1_addr.to_string(), &nn2_addr.to_string());
    let output = hdfs()
        .env("HADOOP_CONF_DIR", &dir)
        .args(["dfsadmin", "-rollEdits"])
        .output()
        .unwrap();
    assert_ne!(output.status.code(), Some(0));
    let seen = calls.lock().unwrap().clone();
    assert!(
        !seen.iter().any(|call| call == "rollEdits"),
        "{seen:?} stderr {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn roll_edits_prints_the_standby_when_the_roll_fails() {
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let active = TcpListener::bind("127.0.0.1:0").unwrap();
    let silent_addr = silent.local_addr().unwrap();
    let active_addr = active.local_addr().unwrap();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let active_calls = Arc::clone(&calls);
    thread::spawn(move || accept_for(silent, Duration::from_secs(8), hang));
    thread::spawn(move || {
        accept_for(active, Duration::from_secs(8), move |stream| {
            serve_namenode(stream, HaServiceStateProto::Active, 77, true, &active_calls);
        });
    });
    let dir = conf_dir(
        "roll-fails",
        &silent_addr.to_string(),
        &active_addr.to_string(),
    );
    let output = hdfs()
        .env("HADOOP_CONF_DIR", &dir)
        .args(["dfsadmin", "-rollEdits"])
        .output()
        .unwrap();
    let err = String::from_utf8_lossy(&output.stderr);
    assert_ne!(output.status.code(), Some(0), "{err}");
    assert!(err.contains("standby"), "{err}");
    assert!(err.contains("nn1"), "{err}");
    let seen = calls.lock().unwrap().clone();
    assert!(seen.contains(&"rollEdits".to_string()), "{seen:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

fn conf_dir(name: &str, nn1: &str, nn2: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("hdfs-rs-roll-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("core-site.xml"),
        "<configuration><property><name>fs.defaultFS</name><value>hdfs://testns</value></property></configuration>",
    )
    .unwrap();
    std::fs::write(
        dir.join("hdfs-site.xml"),
        format!(
            "<configuration>\
            <property><name>dfs.nameservices</name><value>testns</value></property>\
            <property><name>dfs.ha.namenodes.testns</name><value>nn1,nn2</value></property>\
            <property><name>dfs.namenode.rpc-address.testns.nn1</name><value>{nn1}</value></property>\
            <property><name>dfs.namenode.rpc-address.testns.nn2</name><value>{nn2}</value></property>\
            </configuration>"
        ),
    )
    .unwrap();
    dir
}

fn accept_for(listener: TcpListener, limit: Duration, mut handle: impl FnMut(TcpStream)) {
    listener.set_nonblocking(true).unwrap();
    let started = Instant::now();
    while started.elapsed() < limit {
        match listener.accept() {
            Ok((stream, _)) => handle(stream),
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(20));
            }
            Err(_) => break,
        }
    }
}

fn hang(mut stream: TcpStream) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(8)));
    let mut buf = [0u8; 4096];
    loop {
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(_) => {}
            Err(_) => break,
        }
    }
    thread::sleep(Duration::from_secs(4));
}

fn serve_namenode(
    mut stream: TcpStream,
    state: HaServiceStateProto,
    txid: u64,
    fail_roll: bool,
    calls: &Mutex<Vec<String>>,
) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
    let mut preamble = [0u8; 7];
    if stream.read_exact(&mut preamble).is_err() {
        return;
    }
    if read_frame(&mut stream).is_err() {
        return;
    }
    while let Ok(frame) = read_frame(&mut stream) {
        let text = String::from_utf8_lossy(&frame);
        let method = if text.contains("rollEdits") {
            "rollEdits"
        } else if text.contains("getHAServiceState") {
            "getHAServiceState"
        } else {
            "other"
        };
        calls.lock().unwrap().push(method.to_string());
        let call_id = request_call_id(&frame);
        if method == "rollEdits" && fail_roll {
            if stream.write_all(&error_frame(call_id)).is_err() {
                return;
            }
            continue;
        }
        let body = if method == "rollEdits" {
            RollEditsResponseProto {
                new_segment_tx_id: txid,
            }
            .encode_to_vec()
        } else {
            HaServiceStateResponseProto {
                state: state as i32,
            }
            .encode_to_vec()
        };
        if stream.write_all(&success_frame(call_id, &body)).is_err() {
            return;
        }
    }
}

fn request_call_id(frame: &[u8]) -> u32 {
    let header = RpcRequestHeaderProto::decode(first_delimited(frame)).unwrap();
    u32::try_from(header.call_id).unwrap_or(0)
}

fn first_delimited(buf: &[u8]) -> &[u8] {
    let mut value = 0usize;
    let mut index = 0;
    let mut shift = 0;
    loop {
        let byte = buf[index];
        value |= usize::from(byte & 0x7f) << shift;
        index += 1;
        if byte & 0x80 == 0 {
            break;
        }
        shift += 7;
    }
    &buf[index..index + value]
}

fn error_frame(call_id: u32) -> Vec<u8> {
    let header = RpcResponseHeaderProto {
        call_id,
        status: rpc_response_header_proto::RpcStatusProto::Error as i32,
        server_ipc_version_num: Some(9),
        exception_class_name: Some("java.io.IOException".into()),
        error_msg: Some("roll failed".into()),
        error_detail: None,
        client_id: None,
        retry_count: None,
        state_id: None,
        router_federated_state: None,
    };
    let mut payload = Vec::new();
    header.encode_length_delimited(&mut payload).unwrap();
    let mut frame = Vec::new();
    frame.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_be_bytes());
    frame.extend_from_slice(&payload);
    frame
}

fn success_frame(call_id: u32, message: &[u8]) -> Vec<u8> {
    let header = RpcResponseHeaderProto {
        call_id,
        status: rpc_response_header_proto::RpcStatusProto::Success as i32,
        server_ipc_version_num: Some(9),
        exception_class_name: None,
        error_msg: None,
        error_detail: None,
        client_id: None,
        retry_count: None,
        state_id: None,
        router_federated_state: None,
    };
    let mut payload = Vec::new();
    header.encode_length_delimited(&mut payload).unwrap();
    write_delimited(&mut payload, message);
    let mut frame = Vec::new();
    frame.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_be_bytes());
    frame.extend_from_slice(&payload);
    frame
}

fn write_delimited(out: &mut Vec<u8>, bytes: &[u8]) {
    let mut value = bytes.len();
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
    out.extend_from_slice(bytes);
}

fn read_frame(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let len = usize::try_from(i32::from_be_bytes(len_buf)).unwrap_or(0);
    let mut body = vec![0u8; len];
    stream.read_exact(&mut body)?;
    Ok(body)
}
