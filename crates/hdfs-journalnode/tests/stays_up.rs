//! The JournalNode process has to stay up. A config line and exit 0 is not a
//! listener, and systemd `Restart=on-failure` will not bring that process back.

use std::fs::{self, File};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use hdfs_datanode::RpcClient;
use hdfs_journalnode::{encode_edit, encode_marker, SegmentMarker};
use hdfs_proto::vendor::hadoop::hdfs::qjournal as qj;
use hdfs_proto::vendor::hadoop::hdfs::{NamespaceInfoProto, StorageInfoProto};
use prost::Message;

const PROTOCOL: &str = "org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol";

#[test]
fn process_binds_and_does_not_exit() {
    let dir = std::env::temp_dir().join(format!("hdfs-jn-serve-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let rpc_port = free_port();
    let http_port = free_port();
    let edits = dir.join("edits");
    let config = dir.join("hdfs.json");
    fs::write(
        &config,
        format!(
            r#"{{
  "dfs.journalnode.rpc-address": "127.0.0.1:{rpc_port}",
  "dfs.journalnode.http-address": "127.0.0.1:{http_port}",
  "dfs.journalnode.edits.dir": "{}"
}}"#,
            edits.display()
        ),
    )
    .unwrap();
    let log_path = dir.join("stderr.log");
    let log = File::create(&log_path).unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_hdfs-journalnode"))
        .arg("--config")
        .arg(&config)
        .arg("--no-drop-in")
        .stderr(Stdio::from(log))
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let mut guard = ChildGuard { child };

    wait_for_port(rpc_port, &log_path);
    assert!(
        edits.is_dir(),
        "journal directory was not created\n{}",
        fs::read_to_string(&log_path).unwrap_or_default()
    );
    thread::sleep(Duration::from_millis(500));
    assert!(
        guard.child.try_wait().unwrap().is_none(),
        "journalnode exited on its own\n{}",
        fs::read_to_string(&log_path).unwrap_or_default()
    );
    TcpStream::connect(("127.0.0.1", rpc_port)).unwrap();

    let stream = TcpStream::connect(("127.0.0.1", rpc_port)).unwrap();
    let mut rpc = RpcClient::handshake(stream, "hdfs", [7; 16], PROTOCOL, 1).unwrap();
    let formatted: qj::IsFormattedResponseProto = rpc_call(
        &mut rpc,
        "isFormatted",
        &qj::IsFormattedRequestProto {
            jid: journal_id(),
            name_service_id: None,
        },
    );
    assert!(!formatted.is_formatted);

    let _: qj::FormatResponseProto = rpc_call(
        &mut rpc,
        "format",
        &qj::FormatRequestProto {
            jid: journal_id(),
            ns_info: namespace(),
            name_service_id: None,
            force: None,
        },
    );
    let state: qj::GetJournalStateResponseProto = rpc_call(
        &mut rpc,
        "getJournalState",
        &qj::GetJournalStateRequestProto {
            jid: journal_id(),
            name_service_id: None,
        },
    );
    assert_eq!(state.last_promised_epoch, 0);
    assert_eq!(state.http_port, u32::from(http_port));
    assert_eq!(
        state.from_url.as_deref(),
        Some(format!("http://127.0.0.1:{http_port}")).as_deref()
    );

    let _: qj::NewEpochResponseProto = rpc_call(
        &mut rpc,
        "newEpoch",
        &qj::NewEpochRequestProto {
            jid: journal_id(),
            ns_info: namespace(),
            epoch: 1,
            name_service_id: None,
        },
    );
    let mut records = encode_marker(SegmentMarker::Start, 1);
    records.extend(encode_edit(7, 2, &set_permissions_body("/a", 0o755)).unwrap());
    records.extend(encode_marker(SegmentMarker::End, 3));
    let _: qj::StartLogSegmentResponseProto = rpc_call(
        &mut rpc,
        "startLogSegment",
        &qj::StartLogSegmentRequestProto {
            req_info: request_info(1, None),
            txid: 1,
            layout_version: Some(-67),
        },
    );
    let _: qj::JournalResponseProto = rpc_call(
        &mut rpc,
        "journal",
        &qj::JournalRequestProto {
            req_info: request_info(2, None),
            first_txn_id: 1,
            num_txns: 3,
            records: records.clone(),
            segment_txn_id: 1,
            name_service_id: None,
        },
    );
    let _: qj::HeartbeatResponseProto = rpc_call(
        &mut rpc,
        "heartbeat",
        &qj::HeartbeatRequestProto {
            req_info: request_info(3, Some(3)),
        },
    );
    let _: qj::FinalizeLogSegmentResponseProto = rpc_call(
        &mut rpc,
        "finalizeLogSegment",
        &qj::FinalizeLogSegmentRequestProto {
            req_info: request_info(4, None),
            start_tx_id: 1,
            end_tx_id: 3,
        },
    );

    let current = edits.join("ns1").join("current");
    let segment = current.join("edits_0000000000000000001-0000000000000000003");
    assert!(segment.is_file(), "missing {}", segment.display());
    let url = format!("http://127.0.0.1:{http_port}/getJournal?jid=ns1&segmentTxId=1");
    let body = http_get(&url);
    assert_eq!(body, fs::read(&segment).unwrap());
    java_reads(&current, &log_path);

    assert!(
        guard.child.try_wait().unwrap().is_none(),
        "journalnode exited after serving\n{}",
        fs::read_to_string(&log_path).unwrap_or_default()
    );
    drop(guard);
    let _ = fs::remove_dir_all(&dir);
}

/// `FSImageSerialization.writeString` plus `FsPermission.write`: a UTF length
/// and the permission short. Opcode 7 is `OP_SET_PERMISSIONS`.
fn set_permissions_body(src: &str, mode: u16) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend(u16::try_from(src.len()).unwrap().to_be_bytes());
    body.extend(src.as_bytes());
    body.extend(mode.to_be_bytes());
    body
}

fn journal_id() -> qj::JournalIdProto {
    qj::JournalIdProto {
        identifier: "ns1".into(),
    }
}

fn request_info(serial: u64, committed: Option<u64>) -> qj::RequestInfoProto {
    qj::RequestInfoProto {
        journal_id: journal_id(),
        epoch: 1,
        ipc_serial_number: serial,
        committed_tx_id: committed,
        name_service_id: None,
    }
}

fn namespace() -> NamespaceInfoProto {
    NamespaceInfoProto {
        build_version: "3.5.0".into(),
        unused: 0,
        block_pool_id: "BP-test".into(),
        storage_info: StorageInfoProto {
            layout_version: u32::from_ne_bytes((-67i32).to_ne_bytes()),
            namespce_id: 7,
            cluster_id: "CID-test".into(),
            c_time: 42,
        },
        software_version: "3.5.0".into(),
        capabilities: None,
        state: None,
    }
}

fn rpc_call<T: Message + Default>(
    rpc: &mut RpcClient<TcpStream>,
    method: &str,
    request: &impl Message,
) -> T {
    let bytes = rpc
        .call(method, &request.encode_to_vec())
        .unwrap_or_else(|err| {
            panic!("{method} failed: {err}");
        });
    T::decode(bytes.as_slice()).unwrap_or_else(|err| panic!("{method} response: {err}"))
}

fn http_get(url: &str) -> Vec<u8> {
    let rest = url.strip_prefix("http://").unwrap();
    let (authority, path) = rest.split_once('/').unwrap();
    let addr = authority.parse::<std::net::SocketAddr>().unwrap();
    let mut stream = TcpStream::connect(addr).unwrap();
    let request = format!("GET /{path} HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let split = raw
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap();
    let header = String::from_utf8_lossy(&raw[..split]);
    assert!(
        header.lines().next().unwrap_or("").contains(" 200 "),
        "{header}"
    );
    raw[split + 4..].to_vec()
}

fn java_reads(current: &Path, log_path: &Path) {
    let javac = Command::new("javac").arg("-version").output();
    let Ok(compiled) = javac else {
        eprintln!("javac is not on PATH; skipped the Java edit-log reader");
        return;
    };
    if !compiled.status.success() {
        eprintln!("javac failed; skipped the Java edit-log reader");
        return;
    }
    let classes = current.parent().unwrap().join("classes");
    fs::create_dir_all(&classes).unwrap();
    let source = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/read_edits/ReadEdits.java");
    let status = Command::new("javac")
        .arg("-d")
        .arg(&classes)
        .arg(&source)
        .status()
        .unwrap();
    assert!(status.success(), "javac {}", source.display());
    let output = Command::new("java")
        .arg("-cp")
        .arg(&classes)
        .arg("ReadEdits")
        .arg(current)
        .arg("edits_0000000000000000001-0000000000000000003")
        .output()
        .unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(
        output.status.success(),
        "java ReadEdits failed: {} {text}\n{}",
        String::from_utf8_lossy(&output.stderr),
        fs::read_to_string(log_path).unwrap_or_default()
    );
    assert!(text.contains("op 24 1\n"), "{text}");
    assert!(text.contains("op 7 2\n"), "{text}");
    assert!(text.contains("src /a\n"), "{text}");
    assert!(text.contains("mode 493\n"), "{text}");
    assert!(text.contains("op 23 3\n"), "{text}");
    assert!(text.contains("promised 1\n"), "{text}");
    assert!(text.contains("writer 1\n"), "{text}");
    assert!(text.contains("committed 3\n"), "{text}");
    assert!(text.contains("layout -67\n"), "{text}");
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn wait_for_port(port: u16, log_path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!(
        "journalnode did not listen on {port}\n{}",
        fs::read_to_string(log_path).unwrap_or_default()
    );
}

struct ChildGuard {
    child: Child,
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
