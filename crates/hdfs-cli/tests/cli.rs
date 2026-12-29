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
    assert!(text.contains("balancer"));
    assert!(text.contains("fetchdt"));
    assert!(text.contains("config"));
    assert!(text.contains("version"));
    assert!(text.contains("getconf"));
    assert!(text.contains("groups"));
    assert!(text.contains("jmxget"));
    assert!(text.contains("oiv"));
    assert!(text.contains("oev"));
}

#[test]
fn version_prints_package_and_revision() {
    let output = hdfs().arg("version").output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("hdfs-rs "), "{text}");
    assert!(
        text.contains("Source code repository hdfs-rs -r "),
        "{text}"
    );
    assert!(text.contains("Compiled with "), "{text}");
}

#[test]
fn getconf_reads_replication_and_namenodes() {
    let dir = std::env::temp_dir().join(format!("hdfs-rs-getconf-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("core-site.xml"),
        "<configuration><property><name>fs.defaultFS</name><value>hdfs://testns</value></property></configuration>",
    )
    .unwrap();
    std::fs::write(
        dir.join("hdfs-site.xml"),
        "<configuration>\
         <property><name>dfs.nameservices</name><value>testns</value></property>\
         <property><name>dfs.ha.namenodes.testns</name><value>nn1,nn2</value></property>\
         <property><name>dfs.namenode.rpc-address.testns.nn1</name><value>nn-a:8020</value></property>\
         <property><name>dfs.namenode.rpc-address.testns.nn2</name><value>nn-b:8020</value></property>\
         <property><name>dfs.replication</name><value>2</value></property>\
         <property><name>dfs.hosts</name><value>/etc/hadoop/dfs.hosts</value></property>\
         </configuration>",
    )
    .unwrap();
    let hosts = hdfs()
        .env("HADOOP_CONF_DIR", &dir)
        .args(["getconf", "-namenodes"])
        .output()
        .unwrap();
    assert!(
        hosts.status.success(),
        "{}",
        String::from_utf8_lossy(&hosts.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&hosts.stdout), "nn-a nn-b\n");
    let rpc = hdfs()
        .env("HADOOP_CONF_DIR", &dir)
        .args(["getconf", "-nnRpcAddresses"])
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&rpc.stdout),
        "nn-a:8020\nnn-b:8020\n"
    );
    let key = hdfs()
        .env("HADOOP_CONF_DIR", &dir)
        .args(["getconf", "-confKey", "dfs.replication"])
        .output()
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&key.stdout), "2\n");
    let include = hdfs()
        .env("HADOOP_CONF_DIR", &dir)
        .args(["getconf", "-includeFile"])
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&include.stdout),
        "/etc/hadoop/dfs.hosts\n"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn groups_prints_current_user() {
    let output = hdfs().arg("groups").output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(text.contains(" :"), "{text}");
}

#[test]
fn oiv_and_oev_dump_namenode_fixtures() {
    let fixtures =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../hdfs-namenode/fixtures");
    let image = fixtures.join("java-fsimage-txid19");
    let xml = hdfs()
        .args(["oiv", "-i", image.to_str().unwrap(), "-p", "XML"])
        .output()
        .unwrap();
    assert!(
        xml.status.success(),
        "{}",
        String::from_utf8_lossy(&xml.stderr)
    );
    let xml_text = String::from_utf8_lossy(&xml.stdout);
    assert!(xml_text.contains("<fsimage>"), "{xml_text}");
    assert!(xml_text.contains("<INodeSection>"), "{xml_text}");
    let delimited = hdfs()
        .args(["oiv", "-i", image.to_str().unwrap(), "-p", "Delimited"])
        .output()
        .unwrap();
    assert!(delimited.status.success());
    let delimited_text = String::from_utf8_lossy(&delimited.stdout);
    assert!(
        delimited_text.contains("/dir/nested/hello.txt"),
        "{delimited_text}"
    );
    let edits = fixtures.join("client-ops.edits");
    let oev = hdfs()
        .args(["oev", "-i", edits.to_str().unwrap(), "-p", "xml"])
        .output()
        .unwrap();
    assert!(
        oev.status.success(),
        "{}",
        String::from_utf8_lossy(&oev.stderr)
    );
    let oev_text = String::from_utf8_lossy(&oev.stdout);
    assert!(oev_text.contains("<OPCODE>OP_MKDIR</OPCODE>"), "{oev_text}");
    assert!(oev_text.contains("<PATH>/work</PATH>"), "{oev_text}");
    let stats = hdfs()
        .args(["oev", "-i", edits.to_str().unwrap(), "-p", "stats"])
        .output()
        .unwrap();
    assert!(stats.status.success());
    let stats_text = String::from_utf8_lossy(&stats.stdout);
    assert!(stats_text.contains("OP_MKDIR"), "{stats_text}");
}

#[test]
fn jmxget_prints_beans_from_http_jmx() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buf = [0u8; 1024];
        let _ = stream.read(&mut buf);
        let body = r#"{"beans":[{"name":"Hadoop:service=NameNode,name=NameNodeStatus","State":"active"}]}"#;
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes());
    });
    let output = hdfs()
        .args([
            "jmxget",
            "-server",
            "127.0.0.1",
            "-port",
            &port.to_string(),
            "State",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout), "State=active\n");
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
fn dfs_help_and_usage_do_not_need_a_namenode() {
    let help = hdfs().args(["dfs", "-help"]).output().unwrap();
    assert!(
        help.status.success(),
        "{}",
        String::from_utf8_lossy(&help.stderr)
    );
    let text = String::from_utf8_lossy(&help.stdout);
    assert!(text.contains("-ls"), "{text}");
    assert!(text.contains("-checksum"), "{text}");
    let usage = hdfs().args(["dfs", "-usage", "df"]).output().unwrap();
    assert!(usage.status.success());
    let usage_text = String::from_utf8_lossy(&usage.stdout);
    assert!(usage_text.contains("-df"), "{usage_text}");
}

#[test]
fn setrep_fsck_delete_and_failover_are_refused_before_a_connection() {
    for args in [
        vec!["fsck", "/", "-storagepolicies"],
        vec!["fsck", "/", "-ec"],
    ] {
        let output = hdfs().args(&args).output().unwrap();
        assert!(!output.status.success(), "{args:?}");
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(err.contains("not implemented"), "{args:?} {err}");
        assert!(err.contains("needs"), "{args:?} {err}");
    }
    for args in [
        vec!["dfs", "-setrep", "3", "/a"],
        vec!["dfsadmin", "-report"],
        vec!["fsck", "/"],
        vec!["fsck", "/", "-includeSnapshots"],
        vec!["fsck", "/", "-delete"],
        vec!["fsck", "-move", "/"],
        vec!["haadmin", "-getAllServiceState"],
        vec!["haadmin", "-failover", "nn1", "nn2"],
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

    let quota = hdfs()
        .args(["dfsadmin", "-setQuota", "10", "/data"])
        .output()
        .unwrap();
    assert_eq!(quota.status.code(), Some(2));
    let err = String::from_utf8(quota.stderr).unwrap();
    assert!(err.contains("no namenode address"), "{err}");
    assert!(!err.contains("unknown dfsadmin command"), "{err}");

    let bandwidth = hdfs()
        .args(["dfsadmin", "-setBalancerBandwidth", "1048576"])
        .output()
        .unwrap();
    assert_eq!(bandwidth.status.code(), Some(2));
    let err = String::from_utf8(bandwidth.stderr).unwrap();
    assert!(err.contains("no namenode address"), "{err}");

    for args in [
        vec!["dfsadmin", "-refreshNodes"],
        vec!["dfsadmin", "-saveNamespace"],
        vec!["dfsadmin", "-printTopology"],
        vec!["dfsadmin", "-safemode", "wait"],
        vec!["dfsadmin", "-safemode", "forceExit"],
        vec!["dfsadmin", "-report", "-live"],
    ] {
        let output = hdfs().args(&args).output().unwrap();
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        let err = String::from_utf8(output.stderr).unwrap();
        assert!(err.contains("no namenode address"), "{args:?} {err}");
        assert!(!err.contains("unknown dfsadmin command"), "{args:?} {err}");
    }

    let fetch = hdfs()
        .args(["dfsadmin", "-fetchImage", "/tmp"])
        .output()
        .unwrap();
    assert_eq!(fetch.status.code(), Some(2));
    let err = String::from_utf8(fetch.stderr).unwrap();
    assert!(err.contains("no namenode address"), "{err}");

    let help = hdfs().args(["dfsadmin", "-help"]).output().unwrap();
    assert!(help.status.success());
    let text = String::from_utf8(help.stdout).unwrap();
    assert!(text.contains("-refreshNodes"), "{text}");
    assert!(text.contains("-printTopology"), "{text}");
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

fn run_ok(conf: &std::path::Path, args: &[&str]) -> std::process::Output {
    let output = hdfs()
        .env("HADOOP_CONF_DIR", conf)
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{args:?} failed: stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output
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

#[test]
fn namenode_format_creates_hadoop_35_storage_and_respects_force() {
    let base = std::env::temp_dir().join(format!(
        "hdfs-rs-cli-fmt-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let name_dir = base.join("name");
    let conf = base.join("hdfs.json");
    std::fs::create_dir_all(&base).unwrap();
    std::fs::write(
        &conf,
        format!(r#"{{"dfs.namenode.name.dir":"{}"}}"#, name_dir.display()),
    )
    .unwrap();

    let output = hdfs()
        .args([
            "namenode",
            "-format",
            "-clusterid",
            "CID-cli-format",
            "-nonInteractive",
            "--config",
            conf.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "stdout={stdout} stderr={stderr}");
    assert!(stdout.contains("CID-cli-format"), "{stdout}");
    assert!(stdout.contains("layoutVersion=-67"), "{stdout}");

    let version = std::fs::read_to_string(name_dir.join("current/VERSION")).unwrap();
    assert!(version.contains("clusterID=CID-cli-format"), "{version}");
    assert!(version.contains("storageType=NAME_NODE"), "{version}");
    assert!(version.contains("layoutVersion=-67"), "{version}");
    assert!(version.contains("cTime=0"), "{version}");
    assert!(name_dir.join("current/seen_txid").is_file());
    assert!(name_dir
        .join("current/fsimage_0000000000000000000")
        .is_file());
    assert!(name_dir
        .join("current/fsimage_0000000000000000000.md5")
        .is_file());

    // Without -force, re-format fails
    let second = hdfs()
        .args([
            "namenode",
            "-format",
            "-nonInteractive",
            "--config",
            conf.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!second.status.success());

    // With -force, re-format succeeds
    let forced = hdfs()
        .args([
            "namenode",
            "-format",
            "-force",
            "-clusterid",
            "CID-cli-reformat",
            "--config",
            conf.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        forced.status.success(),
        "{}",
        String::from_utf8_lossy(&forced.stderr)
    );
    let version2 = std::fs::read_to_string(name_dir.join("current/VERSION")).unwrap();
    assert!(
        version2.contains("clusterID=CID-cli-reformat"),
        "{version2}"
    );

    let metadata = hdfs()
        .args([
            "namenode",
            "-metadataVersion",
            "--config",
            conf.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    let metadata_out = String::from_utf8_lossy(&metadata.stdout);
    assert!(
        metadata.status.success(),
        "{}",
        String::from_utf8_lossy(&metadata.stderr)
    );
    assert!(
        metadata_out.contains("HDFS Image Version: -67"),
        "{metadata_out}"
    );
    assert!(
        metadata_out.contains("Software format version: -67"),
        "{metadata_out}"
    );

    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn haadmin_failover_calls_zkfc_graceful_failover_when_auto_failover_enabled() {
    let zkfc = TcpListener::bind("127.0.0.1:0").unwrap();
    let zkfc_port = zkfc.local_addr().unwrap().port();
    let calls = Arc::new(Mutex::new(Vec::<String>::new()));
    let zkfc_calls = Arc::clone(&calls);
    thread::spawn(move || {
        accept_for(zkfc, Duration::from_secs(6), move |mut stream| {
            let mut prefix = [0u8; 7];
            if stream.read_exact(&mut prefix).is_err() {
                return;
            }
            let _ = read_frame(&mut stream);
            while let Ok(frame) = read_frame(&mut stream) {
                if frame
                    .windows(b"gracefulFailover".len())
                    .any(|w| w == b"gracefulFailover")
                {
                    zkfc_calls.lock().unwrap().push("gracefulFailover".into());
                }
                let call_id = request_call_id(&frame);
                let resp = success_frame(call_id, &[]);
                if stream.write_all(&resp).is_err() {
                    break;
                }
            }
        });
    });

    let base = std::env::temp_dir().join(format!(
        "hdfs-rs-haadmin-zkfc-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&base).unwrap();
    std::fs::write(
        base.join("core-site.xml"),
        "<configuration><property><name>fs.defaultFS</name><value>hdfs://ns1</value></property></configuration>",
    )
    .unwrap();
    std::fs::write(
        base.join("hdfs-site.xml"),
        format!(
            "<configuration>            <property><name>dfs.nameservices</name><value>ns1</value></property>            <property><name>dfs.ha.namenodes.ns1</name><value>nn1,nn2</value></property>            <property><name>dfs.namenode.rpc-address.ns1.nn1</name><value>127.0.0.1:18020</value></property>            <property><name>dfs.namenode.rpc-address.ns1.nn2</name><value>127.0.0.1:18021</value></property>            <property><name>dfs.ha.automatic-failover.enabled.ns1</name><value>true</value></property>            <property><name>dfs.ha.zkfc.port.ns1.nn2</name><value>{zkfc_port}</value></property>            </configuration>"
        ),
    )
    .unwrap();

    let output = hdfs()
        .env("HADOOP_CONF_DIR", &base)
        .args(["haadmin", "-failover", "nn1", "nn2"])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "stdout={stdout} stderr={stderr}");
    assert!(stdout.contains("Failover to nn2 successful"), "{stdout}");
    assert_eq!(
        calls.lock().unwrap().as_slice(),
        &["gracefulFailover".to_string()]
    );

    // --forceactive is rejected when auto-failover is enabled
    let bad = hdfs()
        .env("HADOOP_CONF_DIR", &base)
        .args(["haadmin", "-failover", "--forceactive", "nn1", "nn2"])
        .output()
        .unwrap();
    assert!(!bad.status.success());

    let _ = std::fs::remove_dir_all(&base);
}

/// `prepare_served` installs one process-wide NameNode. Two in-process servers
/// started by parallel tests can steal that slot, and the loser serves a fresh
/// process with no name directory. Hold this lock from `prepare_served` until
/// the server has taken the installed process.
static SERVED_NN: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn lock_served_nn() -> std::sync::MutexGuard<'static, ()> {
    SERVED_NN.lock().unwrap_or_else(|err| err.into_inner())
}

#[test]
fn rust_cli_put_cat_setrep_report_fsck_against_rust_namenode_and_datanode() {
    use hdfs_journalnode::{JournalFormat, Quorum};
    use hdfs_namenode::{
        format_name_dirs, prepare_served, serve_ha, set_http_address, set_served_settings,
        FailoverLease, FormatOptions,
    };
    use std::sync::atomic::AtomicBool;

    let base = std::env::temp_dir().join(format!(
        "hdfs-rs-e2e-cli-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let name_dir = base.join("name");
    let journal_dir = base.join("jn1");
    let dn_dir = base.join("dn1");
    let conf_dir_path = base.join("conf");
    std::fs::create_dir_all(&conf_dir_path).unwrap();
    std::fs::create_dir_all(&dn_dir).unwrap();

    let report = format_name_dirs(
        std::slice::from_ref(&name_dir),
        &FormatOptions {
            cluster_id: Some("CID-e2e-cli".into()),
            force: true,
            non_interactive: true,
        },
    )
    .unwrap();
    let settings = hdfs_config::HdfsSettings {
        dfs_replication: 1,
        dfs_blocksize: 1024 * 1024,
        dfs_bytes_per_checksum: 512,
        dfs_checksum_type: "CRC32C".into(),
        ..Default::default()
    };

    let served_guard = lock_served_nn();
    prepare_served(&name_dir, &[]).unwrap();
    set_served_settings(&settings);

    let format = JournalFormat {
        layout_version: report.layout_version,
        namespace_id: report.namespace_id,
        cluster_id: report.cluster_id.clone(),
        ctime: 0,
    };
    let quorum = Quorum::open(std::slice::from_ref(&journal_dir), "e2e", &format).unwrap();
    drop(quorum);

    let nn_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let nn_addr = nn_listener.local_addr().unwrap();
    let nn_http = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    set_http_address(&nn_http.to_string());

    let stop = Arc::new(AtomicBool::new(false));
    let stop_nn = Arc::clone(&stop);
    let lease = FailoverLease::held();
    let jn_path = journal_dir.clone();
    let nn_thread = thread::spawn(move || {
        let _ = serve_ha(
            nn_listener,
            vec![jn_path],
            "e2e".into(),
            format,
            0,
            lease,
            &stop_nn,
        );
    });
    for _ in 0..200 {
        if hdfs_namenode::peek_served().is_none() {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    drop(served_guard);

    // Pick ephemeral free ports for DataNode
    let dn_xfer = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let dn_ipc = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let dn_http = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();

    std::fs::write(
        conf_dir_path.join("core-site.xml"),
        format!(
            "<configuration><property><name>fs.defaultFS</name><value>hdfs://{nn_addr}</value></property></configuration>"
        ),
    )
    .unwrap();
    std::fs::write(
        conf_dir_path.join("hdfs-site.xml"),
        format!(
            "<configuration>            <property><name>dfs.namenode.rpc-address</name><value>{nn_addr}</value></property>            <property><name>dfs.namenode.http-address</name><value>{nn_http}</value></property>            <property><name>dfs.replication</name><value>1</value></property>            <property><name>dfs.blocksize</name><value>1048576</value></property>            <property><name>dfs.bytes-per-checksum</name><value>512</value></property>            <property><name>dfs.checksum.type</name><value>CRC32C</value></property>            <property><name>dfs.datanode.data.dir</name><value>{}</value></property>            <property><name>dfs.datanode.address</name><value>127.0.0.1:{dn_xfer}</value></property>            <property><name>dfs.datanode.ipc.address</name><value>127.0.0.1:{dn_ipc}</value></property>            <property><name>dfs.datanode.http.address</name><value>127.0.0.1:{dn_http}</value></property>            <property><name>dfs.heartbeat.interval</name><value>1</value></property>            </configuration>",
            dn_dir.display()
        ),
    )
    .unwrap();

    // Transition NameNode to active via hdfs haadmin -transitionToActive
    let act = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["haadmin", "-transitionToActive", &nn_addr.to_string()])
        .output()
        .unwrap();
    assert!(
        act.status.success(),
        "transitionToActive failed: stdout={} stderr={}",
        String::from_utf8_lossy(&act.stdout),
        String::from_utf8_lossy(&act.stderr)
    );

    let rolled = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["dfsadmin", "-rollEdits"])
        .output()
        .unwrap();
    assert!(
        rolled.status.success(),
        "dfsadmin -rollEdits failed: stdout={} stderr={}",
        String::from_utf8_lossy(&rolled.stdout),
        String::from_utf8_lossy(&rolled.stderr)
    );
    let rolled_out = String::from_utf8_lossy(&rolled.stdout);
    assert!(
        rolled_out.contains("Successfully rolled edit logs."),
        "{rolled_out}"
    );
    assert!(
        rolled_out.contains("New segment starts at txid"),
        "{rolled_out}"
    );

    let mut dn_child = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .env("HDFS_RS_NEW_DATANODE", "1")
        .args(["datanode"])
        .spawn()
        .unwrap();

    // Wait for DataNode to register with NameNode
    let mut registered = false;
    for _ in 0..50 {
        let rep = hdfs()
            .env("HADOOP_CONF_DIR", &conf_dir_path)
            .args(["dfsadmin", "-report"])
            .output()
            .unwrap();
        let out = String::from_utf8_lossy(&rep.stdout);
        if rep.status.success() && out.contains("Live datanodes (1):") {
            registered = true;
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }
    assert!(
        registered,
        "DataNode did not register with NameNode in time"
    );

    // 1. hdfs dfs -put
    let local_src = base.join("hello.txt");
    std::fs::write(&local_src, b"hello from rust cli put!\n").unwrap();
    let put_out = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["dfs", "-put", local_src.to_str().unwrap(), "/hello.txt"])
        .output()
        .unwrap();
    assert!(
        put_out.status.success(),
        "put failed: stdout={} stderr={}",
        String::from_utf8_lossy(&put_out.stdout),
        String::from_utf8_lossy(&put_out.stderr)
    );

    // 2. hdfs dfs -cat
    let cat_out = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["dfs", "-cat", "/hello.txt"])
        .output()
        .unwrap();
    assert!(cat_out.status.success());
    assert_eq!(cat_out.stdout, b"hello from rust cli put!\n");

    // 3. hdfs dfs -setrep 1 /hello.txt
    let setrep_out = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["dfs", "-setrep", "-w", "1", "/hello.txt"])
        .output()
        .unwrap();
    assert!(
        setrep_out.status.success(),
        "setrep failed: {}",
        String::from_utf8_lossy(&setrep_out.stderr)
    );
    assert!(String::from_utf8_lossy(&setrep_out.stdout).contains("Replication 1 set: /hello.txt"));

    // 4. hdfs dfsadmin -report
    let report_out = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["dfsadmin", "-report"])
        .output()
        .unwrap();
    assert!(report_out.status.success());
    let report_text = String::from_utf8_lossy(&report_out.stdout);
    assert!(report_text.contains("Live datanodes (1):"), "{report_text}");
    assert!(!report_text.contains("Dead datanodes"), "{report_text}");
    assert!(
        report_text.contains("Configured Capacity:"),
        "{report_text}"
    );
    assert!(report_text.contains("DFS Used%:"), "{report_text}");

    let live_only = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["dfsadmin", "-report", "-live"])
        .output()
        .unwrap();
    assert!(live_only.status.success());
    let live_text = String::from_utf8_lossy(&live_only.stdout);
    assert!(live_text.contains("Live datanodes (1):"), "{live_text}");
    assert!(!live_text.contains("Dead datanodes"), "{live_text}");

    let refresh = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["dfsadmin", "-refreshNodes"])
        .output()
        .unwrap();
    assert!(
        refresh.status.success(),
        "refreshNodes failed: {}",
        String::from_utf8_lossy(&refresh.stderr)
    );
    assert!(String::from_utf8_lossy(&refresh.stdout).contains("Refresh nodes successful"));

    let safemode = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["dfsadmin", "-safemode", "get"])
        .output()
        .unwrap();
    assert!(safemode.status.success());
    let wait = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["dfsadmin", "-safemode", "wait"])
        .output()
        .unwrap();
    assert!(
        wait.status.success(),
        "safemode wait failed: {}",
        String::from_utf8_lossy(&wait.stderr)
    );

    let enter = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["dfsadmin", "-safemode", "enter"])
        .output()
        .unwrap();
    assert!(enter.status.success());
    let saved = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["dfsadmin", "-saveNamespace"])
        .output()
        .unwrap();
    assert!(
        saved.status.success(),
        "saveNamespace failed: {}",
        String::from_utf8_lossy(&saved.stderr)
    );
    assert!(String::from_utf8_lossy(&saved.stdout).contains("Save namespace successful"));
    let leave = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["dfsadmin", "-safemode", "leave"])
        .output()
        .unwrap();
    assert!(leave.status.success());

    let topology = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["dfsadmin", "-printTopology"])
        .output()
        .unwrap();
    assert!(
        topology.status.success(),
        "printTopology failed: {}",
        String::from_utf8_lossy(&topology.stderr)
    );
    let topology_text = String::from_utf8_lossy(&topology.stdout);
    assert!(topology_text.contains("Rack:"), "{topology_text}");

    // 5. hdfs fsck /
    let fsck_out = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["fsck", "/"])
        .output()
        .unwrap();
    assert!(
        fsck_out.status.success(),
        "fsck failed: {}",
        String::from_utf8_lossy(&fsck_out.stderr)
    );
    let fsck_text = String::from_utf8_lossy(&fsck_out.stdout);
    assert!(fsck_text.contains("Total files:\t1"), "{fsck_text}");
    assert!(fsck_text.contains("Status: HEALTHY"), "{fsck_text}");
    assert!(
        fsck_text.contains("The filesystem under path '/' is HEALTHY"),
        "{fsck_text}"
    );
    let fsck_files = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["fsck", "/", "-files", "-blocks", "-locations"])
        .output()
        .unwrap();
    assert!(
        fsck_files.status.success(),
        "fsck -files failed: {}",
        String::from_utf8_lossy(&fsck_files.stderr)
    );
    let fsck_files_text = String::from_utf8_lossy(&fsck_files.stdout);
    assert!(fsck_files_text.contains("/hello.txt"), "{fsck_files_text}");
    assert!(fsck_files_text.contains("Live_repl="), "{fsck_files_text}");

    run_ok(&conf_dir_path, &["dfs", "-mkdir", "-p", "/tier1/sub"]);
    run_ok(&conf_dir_path, &["dfs", "-touchz", "/tier1/empty"]);
    run_ok(&conf_dir_path, &["dfs", "-chmod", "600", "/hello.txt"]);
    run_ok(&conf_dir_path, &["dfs", "-chgrp", "staff", "/hello.txt"]);
    run_ok(
        &conf_dir_path,
        &["dfs", "-chown", "-R", "cliuser:staff", "/tier1"],
    );
    let stat = run_ok(
        &conf_dir_path,
        &["dfs", "-stat", "%F %n %b %a %g", "/hello.txt"],
    );
    assert!(
        String::from_utf8_lossy(&stat.stdout).contains("regular file hello.txt"),
        "{}",
        String::from_utf8_lossy(&stat.stdout)
    );
    assert!(
        run_ok(&conf_dir_path, &["dfs", "-test", "-e", "/hello.txt"])
            .status
            .success()
    );
    let missing = hdfs()
        .env("HADOOP_CONF_DIR", &conf_dir_path)
        .args(["dfs", "-test", "-e", "/no-such"])
        .output()
        .unwrap();
    assert_eq!(missing.status.code(), Some(1));
    assert!(missing.stdout.is_empty());
    let du = run_ok(&conf_dir_path, &["dfs", "-du", "-s", "/hello.txt"]);
    assert!(
        String::from_utf8_lossy(&du.stdout).contains("/hello.txt"),
        "{}",
        String::from_utf8_lossy(&du.stdout)
    );
    let count = run_ok(&conf_dir_path, &["dfs", "-count", "-q", "-v", "/tier1"]);
    let count_text = String::from_utf8_lossy(&count.stdout);
    assert!(count_text.contains("DIR_COUNT"), "{count_text}");
    assert!(count_text.contains("/tier1"), "{count_text}");
    run_ok(
        &conf_dir_path,
        &["dfs", "-cp", "/hello.txt", "/tier1/copy.txt"],
    );
    run_ok(
        &conf_dir_path,
        &["dfs", "-mv", "/tier1/copy.txt", "/tier1/moved.txt"],
    );
    let cat_moved = run_ok(&conf_dir_path, &["dfs", "-cat", "/tier1/moved.txt"]);
    assert_eq!(cat_moved.stdout, b"hello from rust cli put!\n");
    let extra = base.join("more.txt");
    std::fs::write(&extra, b" more").unwrap();
    run_ok(
        &conf_dir_path,
        &[
            "dfs",
            "-appendToFile",
            extra.to_str().unwrap(),
            "/hello.txt",
        ],
    );
    let cat_appended = run_ok(&conf_dir_path, &["dfs", "-cat", "/hello.txt"]);
    assert_eq!(cat_appended.stdout, b"hello from rust cli put!\n more");
    let head = run_ok(&conf_dir_path, &["dfs", "-head", "/hello.txt"]);
    assert_eq!(head.stdout, b"hello from rust cli put!\n more");
    let tail = run_ok(&conf_dir_path, &["dfs", "-tail", "/hello.txt"]);
    assert_eq!(tail.stdout, b"hello from rust cli put!\n more");
    let listing = run_ok(&conf_dir_path, &["dfs", "-ls", "-R", "-h", "/tier1"]);
    let listing_text = String::from_utf8_lossy(&listing.stdout);
    assert!(listing_text.contains("/tier1/moved.txt"), "{listing_text}");
    run_ok(&conf_dir_path, &["dfs", "-rmdir", "/tier1/sub"]);
    run_ok(&conf_dir_path, &["dfs", "-rm", "-r", "-f", "/tier1"]);
    run_ok(&conf_dir_path, &["dfs", "-touch", "/touched"]);
    assert!(run_ok(&conf_dir_path, &["dfs", "-test", "-z", "/touched"])
        .status
        .success());

    run_ok(&conf_dir_path, &["dfs", "-mkdir", "-p", "/parity"]);
    let glob_a = base.join("glob-a.txt");
    let glob_b = base.join("glob-b.txt");
    std::fs::write(&glob_a, b"alpha\n").unwrap();
    std::fs::write(&glob_b, b"beta\n").unwrap();
    run_ok(
        &conf_dir_path,
        &[
            "dfs",
            "-put",
            glob_a.to_str().unwrap(),
            glob_b.to_str().unwrap(),
            "/parity",
        ],
    );
    let globbed = run_ok(&conf_dir_path, &["dfs", "-ls", "-C", "/parity/*.txt"]);
    let globbed_text = String::from_utf8_lossy(&globbed.stdout);
    assert!(
        globbed_text.contains("/parity/glob-a.txt"),
        "{globbed_text}"
    );
    assert!(
        globbed_text.contains("/parity/glob-b.txt"),
        "{globbed_text}"
    );
    let cat_glob = run_ok(&conf_dir_path, &["dfs", "-cat", "/parity/glob-?.txt"]);
    assert_eq!(cat_glob.stdout, b"alpha\nbeta\n");
    let df = run_ok(&conf_dir_path, &["dfs", "-df", "-h"]);
    let df_text = String::from_utf8_lossy(&df.stdout);
    assert!(df_text.contains("Filesystem"), "{df_text}");
    assert!(df_text.contains("Use%"), "{df_text}");
    let found = run_ok(
        &conf_dir_path,
        &["dfs", "-find", "/parity", "-name", "glob-*.txt"],
    );
    let found_text = String::from_utf8_lossy(&found.stdout);
    assert!(found_text.contains("/parity/glob-a.txt"), "{found_text}");
    let merged = base.join("merged.txt");
    run_ok(
        &conf_dir_path,
        &[
            "dfs",
            "-getmerge",
            "-nl",
            "/parity",
            merged.to_str().unwrap(),
        ],
    );
    let merged_text = std::fs::read_to_string(&merged).unwrap();
    assert!(merged_text.contains("alpha"), "{merged_text}");
    assert!(merged_text.contains("beta"), "{merged_text}");
    let checksum = run_ok(&conf_dir_path, &["dfs", "-checksum", "/parity/glob-a.txt"]);
    let checksum_text = String::from_utf8_lossy(&checksum.stdout);
    assert!(checksum_text.contains("MD5-of-0MD5-of-"), "{checksum_text}");
    run_ok(
        &conf_dir_path,
        &["dfs", "-truncate", "-w", "0", "/parity/glob-a.txt"],
    );
    let truncated = run_ok(&conf_dir_path, &["dfs", "-cat", "/parity/glob-a.txt"]);
    assert_eq!(truncated.stdout, b"");
    let concat_a = base.join("concat-a");
    let concat_b = base.join("concat-b");
    let concat_t = base.join("concat-t");
    std::fs::write(&concat_a, b"AAAA").unwrap();
    std::fs::write(&concat_b, b"BBBB").unwrap();
    std::fs::write(&concat_t, b"TTTT").unwrap();
    run_ok(
        &conf_dir_path,
        &["dfs", "-put", concat_t.to_str().unwrap(), "/parity/target"],
    );
    run_ok(
        &conf_dir_path,
        &["dfs", "-put", concat_a.to_str().unwrap(), "/parity/src-a"],
    );
    run_ok(
        &conf_dir_path,
        &["dfs", "-put", concat_b.to_str().unwrap(), "/parity/src-b"],
    );
    run_ok(
        &conf_dir_path,
        &[
            "dfs",
            "-concat",
            "/parity/target",
            "/parity/src-a",
            "/parity/src-b",
        ],
    );
    let concatenated = run_ok(&conf_dir_path, &["dfs", "-cat", "/parity/target"]);
    assert_eq!(concatenated.stdout, b"TTTTAAAABBBB");
    let gz_path = base.join("note.gz");
    {
        use std::io::Write;
        let file = std::fs::File::create(&gz_path).unwrap();
        let mut encoder = flate2::write::GzEncoder::new(file, flate2::Compression::default());
        encoder.write_all(b"gzip-body\n").unwrap();
        encoder.finish().unwrap();
    }
    run_ok(
        &conf_dir_path,
        &["dfs", "-put", gz_path.to_str().unwrap(), "/parity/note.gz"],
    );
    let text = run_ok(&conf_dir_path, &["dfs", "-text", "/parity/note.gz"]);
    assert_eq!(text.stdout, b"gzip-body\n");
    let local_get = base.join("got-a.txt");
    run_ok(
        &conf_dir_path,
        &[
            "dfs",
            "-copyToLocal",
            "/parity/glob-b.txt",
            local_get.to_str().unwrap(),
        ],
    );
    assert_eq!(std::fs::read(&local_get).unwrap(), b"beta\n");
    run_ok(&conf_dir_path, &["dfs", "-count", "-u", "-v", "/parity"]);
    run_ok(&conf_dir_path, &["dfs", "-du", "-x", "/parity"]);
    run_ok(
        &conf_dir_path,
        &["dfs", "-rm", "-r", "-skipTrash", "/parity"],
    );
    run_ok(&conf_dir_path, &["dfs", "-rm", "-skipTrash", "/touched"]);

    let _ = dn_child.kill();
    let _ = dn_child.wait();
    stop.store(true, Ordering::SeqCst);
    let _ = TcpStream::connect(nn_addr);
    let _ = nn_thread.join();
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn balancer_bandwidth_and_rebalance_between_two_datanodes() {
    use hdfs_journalnode::{JournalFormat, Quorum};
    use hdfs_namenode::{
        format_name_dirs, prepare_served, serve_ha, set_served_settings, FailoverLease,
        FormatOptions,
    };
    use std::sync::atomic::AtomicBool;

    let base = std::env::temp_dir().join(format!(
        "hdfs-rs-balancer-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let name_dir = base.join("name");
    let journal_dir = base.join("jn1");
    let dn1_dir = base.join("dn1");
    let dn2_dir = base.join("dn2");
    let conf1 = base.join("conf1");
    let conf2 = base.join("conf2");
    std::fs::create_dir_all(&conf1).unwrap();
    std::fs::create_dir_all(&conf2).unwrap();
    std::fs::create_dir_all(&dn1_dir).unwrap();
    std::fs::create_dir_all(&dn2_dir).unwrap();

    let report = format_name_dirs(
        std::slice::from_ref(&name_dir),
        &FormatOptions {
            cluster_id: Some("CID-balancer".into()),
            force: true,
            non_interactive: true,
        },
    )
    .unwrap();
    let settings = hdfs_config::HdfsSettings {
        dfs_replication: 1,
        dfs_blocksize: 1024 * 1024,
        dfs_bytes_per_checksum: 512,
        dfs_checksum_type: "CRC32C".into(),
        ..Default::default()
    };
    let served_guard = lock_served_nn();
    prepare_served(&name_dir, &[]).unwrap();
    set_served_settings(&settings);
    let format = JournalFormat {
        layout_version: report.layout_version,
        namespace_id: report.namespace_id,
        cluster_id: report.cluster_id.clone(),
        ctime: 0,
    };
    let quorum = Quorum::open(std::slice::from_ref(&journal_dir), "balancer", &format).unwrap();
    drop(quorum);

    let nn_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let nn_addr = nn_listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_nn = Arc::clone(&stop);
    let lease = FailoverLease::held();
    let jn_path = journal_dir.clone();
    let nn_thread = thread::spawn(move || {
        let _ = serve_ha(
            nn_listener,
            vec![jn_path],
            "balancer".into(),
            format,
            0,
            lease,
            &stop_nn,
        );
    });
    for _ in 0..200 {
        if hdfs_namenode::peek_served().is_none() {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    drop(served_guard);

    let ports = |dir: &std::path::Path, conf: &std::path::Path| {
        let xfer = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let ipc = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let http = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        std::fs::write(
            conf.join("core-site.xml"),
            format!(
                "<configuration><property><name>fs.defaultFS</name><value>hdfs://{nn_addr}</value></property></configuration>"
            ),
        )
        .unwrap();
        std::fs::write(
            conf.join("hdfs-site.xml"),
            format!(
                "<configuration>\
                 <property><name>dfs.namenode.rpc-address</name><value>{nn_addr}</value></property>\
                 <property><name>dfs.replication</name><value>1</value></property>\
                 <property><name>dfs.blocksize</name><value>1048576</value></property>\
                 <property><name>dfs.bytes-per-checksum</name><value>512</value></property>\
                 <property><name>dfs.checksum.type</name><value>CRC32C</value></property>\
                 <property><name>dfs.datanode.data.dir</name><value>{}</value></property>\
                 <property><name>dfs.datanode.address</name><value>127.0.0.1:{xfer}</value></property>\
                 <property><name>dfs.datanode.ipc.address</name><value>127.0.0.1:{ipc}</value></property>\
                 <property><name>dfs.datanode.http.address</name><value>127.0.0.1:{http}</value></property>\
                 <property><name>dfs.heartbeat.interval</name><value>1</value></property>\
                 <property><name>dfs.balancer.getBlocks.min-block-size</name><value>1</value></property>\
                 </configuration>",
                dir.display()
            ),
        )
        .unwrap();
        ipc
    };
    let dn1_ipc = ports(&dn1_dir, &conf1);
    let _dn2_ipc = ports(&dn2_dir, &conf2);

    let act = hdfs()
        .env("HADOOP_CONF_DIR", &conf1)
        .args(["haadmin", "-transitionToActive", &nn_addr.to_string()])
        .output()
        .unwrap();
    assert!(
        act.status.success(),
        "transitionToActive failed: {}",
        String::from_utf8_lossy(&act.stderr)
    );

    let mut dn1 = hdfs()
        .env("HADOOP_CONF_DIR", &conf1)
        .env("HDFS_RS_NEW_DATANODE", "1")
        .args(["datanode"])
        .spawn()
        .unwrap();
    wait_live(&conf1, 1);

    for index in 0..4 {
        let local = base.join(format!("f{index}.txt"));
        std::fs::write(&local, vec![b'a' + index as u8; 4096]).unwrap();
        let put = hdfs()
            .env("HADOOP_CONF_DIR", &conf1)
            .args([
                "dfs",
                "-put",
                local.to_str().unwrap(),
                &format!("/f{index}.txt"),
            ])
            .output()
            .unwrap();
        assert!(
            put.status.success(),
            "put failed: {}",
            String::from_utf8_lossy(&put.stderr)
        );
    }

    let set_bw = hdfs()
        .env("HADOOP_CONF_DIR", &conf1)
        .args(["dfsadmin", "-setBalancerBandwidth", "12345"])
        .output()
        .unwrap();
    assert!(
        set_bw.status.success(),
        "setBalancerBandwidth failed: {}",
        String::from_utf8_lossy(&set_bw.stderr)
    );
    let mut saw_bw = false;
    for _ in 0..20 {
        let get_bw = hdfs()
            .env("HADOOP_CONF_DIR", &conf1)
            .args([
                "dfsadmin",
                "-getBalancerBandwidth",
                &format!("127.0.0.1:{dn1_ipc}"),
            ])
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&get_bw.stdout);
        if get_bw.status.success() && text.contains("12345") {
            saw_bw = true;
            break;
        }
        thread::sleep(Duration::from_millis(250));
    }
    assert!(saw_bw, "DataNode did not apply balancer bandwidth");

    let mut dn2 = hdfs()
        .env("HADOOP_CONF_DIR", &conf2)
        .env("HDFS_RS_NEW_DATANODE", "1")
        .args(["datanode"])
        .spawn()
        .unwrap();
    wait_live(&conf1, 2);

    let balanced = hdfs()
        .env("HADOOP_CONF_DIR", &conf1)
        .args(["balancer", "-threshold", "10", "-idleiterations", "3"])
        .output()
        .unwrap();
    assert!(
        balanced.status.success(),
        "balancer failed: stdout={} stderr={}",
        String::from_utf8_lossy(&balanced.stdout),
        String::from_utf8_lossy(&balanced.stderr)
    );
    let report = hdfs()
        .env("HADOOP_CONF_DIR", &conf1)
        .args(["dfsadmin", "-report"])
        .output()
        .unwrap();
    let report_text = String::from_utf8_lossy(&report.stdout);
    assert!(report_text.contains("Live datanodes (2):"), "{report_text}");
    let used: Vec<u64> = report_text
        .lines()
        .filter_map(|line| line.strip_prefix("DFS Used: "))
        .filter_map(|value| value.split_whitespace().next())
        .filter_map(|value| value.parse().ok())
        .collect();
    assert!(
        used.iter().filter(|value| **value > 0).count() >= 2,
        "balancer did not move blocks onto the empty DataNode: {report_text}"
    );
    let cat = hdfs()
        .env("HADOOP_CONF_DIR", &conf1)
        .args(["dfs", "-cat", "/f0.txt"])
        .output()
        .unwrap();
    assert!(cat.status.success());
    assert_eq!(cat.stdout, vec![b'a'; 4096]);

    let _ = dn1.kill();
    let _ = dn1.wait();
    let _ = dn2.kill();
    let _ = dn2.wait();
    stop.store(true, Ordering::SeqCst);
    let _ = TcpStream::connect(nn_addr);
    let _ = nn_thread.join();
    let _ = std::fs::remove_dir_all(&base);
}

fn wait_live(conf: &std::path::Path, count: usize) {
    for _ in 0..50 {
        let rep = hdfs()
            .env("HADOOP_CONF_DIR", conf)
            .args(["dfsadmin", "-report"])
            .output()
            .unwrap();
        let out = String::from_utf8_lossy(&rep.stdout);
        if rep.status.success() && out.contains(&format!("Live datanodes ({count}):")) {
            return;
        }
        thread::sleep(Duration::from_millis(100));
    }
    panic!("expected {count} live datanodes");
}
