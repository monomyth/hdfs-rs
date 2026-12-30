//! The real HA NameNode saves on active and standby and closes its journal on a signal.

use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use hdfs_journalnode::JournalFormat;
use hdfs_proto::vendor::hadoop::common::{
    HaRequestSource, HaStateChangeRequestInfoProto, RequestHeaderProto, RpcRequestHeaderProto,
    RpcResponseHeaderProto, TransitionToActiveRequestProto,
};
use hdfs_proto::vendor::hadoop::hdfs::qjournal::{FormatRequestProto, JournalIdProto};
use hdfs_proto::vendor::hadoop::hdfs::{NamespaceInfoProto, StorageInfoProto};
use prost::Message;

fn format_journal(rpc: std::net::SocketAddr, format: &JournalFormat) {
    let mut stream = TcpStream::connect(rpc).unwrap();
    stream.write_all(b"hrpc").unwrap();
    stream.write_all(&[9, 0, 0]).unwrap();
    let request = FormatRequestProto {
        jid: JournalIdProto {
            identifier: "ns1".into(),
        },
        ns_info: NamespaceInfoProto {
            build_version: "3.5.0".into(),
            unused: 0,
            block_pool_id: format!("BP-{}", format.cluster_id),
            storage_info: StorageInfoProto {
                layout_version: u32::from_ne_bytes(format.layout_version.to_ne_bytes()),
                namespce_id: format.namespace_id as u32,
                cluster_id: format.cluster_id.clone(),
                c_time: format.ctime as u64,
            },
            software_version: "3.5.0".into(),
            capabilities: None,
            state: None,
        },
        name_service_id: None,
        force: None,
    };
    let _ = rpc_call(
        &mut stream,
        1,
        "format",
        "org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol",
        &request.encode_to_vec(),
    );
}

fn transition_to_active(port: u16) -> RpcResponseHeaderProto {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream.write_all(b"hrpc").unwrap();
    stream.write_all(&[9, 0, 0]).unwrap();
    let user = std::env::var("HADOOP_USER_NAME")
        .ok()
        .filter(|u| !u.is_empty())
        .or_else(|| {
            std::process::Command::new("id")
                .arg("-un")
                .output()
                .ok()
                .filter(|o| o.status.success())
                .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
                .filter(|u| !u.is_empty())
        })
        .or_else(|| std::env::var("USER").ok().filter(|u| !u.is_empty()))
        .unwrap_or_else(|| "hdfs".into());
    let mut ctx = Vec::new();
    RpcRequestHeaderProto {
        rpc_kind: None,
        rpc_op: None,
        call_id: -3,
        client_id: vec![0; 16],
        retry_count: Some(-1),
        trace_info: None,
        caller_context: None,
        state_id: None,
        router_federated_state: None,
        authorization_header: None,
    }
    .encode_length_delimited(&mut ctx)
    .unwrap();
    hdfs_proto::vendor::hadoop::common::IpcConnectionContextProto {
        user_info: Some(hdfs_proto::vendor::hadoop::common::UserInformationProto {
            effective_user: Some(user),
            real_user: None,
        }),
        protocol: Some("org.apache.hadoop.ha.HAServiceProtocol".into()),
    }
    .encode_length_delimited(&mut ctx)
    .unwrap();
    stream.write_all(&(ctx.len() as u32).to_be_bytes()).unwrap();
    stream.write_all(&ctx).unwrap();
    stream.flush().unwrap();
    let body = TransitionToActiveRequestProto {
        req_info: HaStateChangeRequestInfoProto {
            req_source: HaRequestSource::RequestByUser as i32,
        },
    }
    .encode_to_vec();
    rpc_call(
        &mut stream,
        1,
        "transitionToActive",
        "org.apache.hadoop.ha.HAServiceProtocol",
        &body,
    )
}

fn rpc_call(
    stream: &mut TcpStream,
    id: i32,
    method: &str,
    protocol: &str,
    body: &[u8],
) -> RpcResponseHeaderProto {
    let mut frame = Vec::new();
    RpcRequestHeaderProto {
        rpc_kind: None,
        rpc_op: None,
        call_id: id,
        client_id: vec![0; 16],
        retry_count: Some(0),
        trace_info: None,
        caller_context: None,
        state_id: None,
        router_federated_state: None,
        authorization_header: None,
    }
    .encode_length_delimited(&mut frame)
    .unwrap();
    RequestHeaderProto {
        method_name: method.into(),
        declaring_class_protocol_name: protocol.into(),
        client_protocol_version: 1,
    }
    .encode_length_delimited(&mut frame)
    .unwrap();
    let mut sized = Vec::new();
    prost::encoding::encode_varint(body.len() as u64, &mut sized);
    sized.extend_from_slice(body);
    frame.extend_from_slice(&sized);
    let len = u32::try_from(frame.len()).unwrap();
    stream.write_all(&len.to_be_bytes()).unwrap();
    stream.write_all(&frame).unwrap();
    stream.flush().unwrap();
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).unwrap();
    let n = u32::from_be_bytes(len_buf) as usize;
    let mut reply = vec![0u8; n];
    stream.read_exact(&mut reply).unwrap();
    RpcResponseHeaderProto::decode_length_delimited(reply.as_slice()).unwrap()
}

const CLIENT: &str = "org.apache.hadoop.hdfs.protocol.ClientProtocol";

struct Cluster {
    root: PathBuf,
    children: Vec<Option<std::process::Child>>,
    ports: Vec<u16>,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for child in self.children.iter_mut().flatten() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if !std::thread::panicking() {
            let _ = fs::remove_dir_all(&self.root);
        } else {
            eprintln!("test files kept in {}", self.root.display());
        }
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

impl Cluster {
    fn start(&mut self, index: usize) {
        let config = self.root.join(format!("nn{index}.json"));
        let log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.root.join(format!("nn{index}.log")))
            .unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_hdfs-namenode"))
            .args(["--config", config.to_str().unwrap(), "--no-drop-in"])
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .unwrap();
        self.children[index] = Some(child);
        let port = self.ports[index];
        until("namenode listen", || {
            TcpStream::connect(("127.0.0.1", port)).is_ok()
        });
    }

    fn stop(&mut self, index: usize, signal: &str) {
        let mut child = self.children[index].take().unwrap();
        let idle = TcpStream::connect(("127.0.0.1", self.ports[index])).unwrap();
        let start = Instant::now();
        assert!(Command::new("kill")
            .args([signal, &child.id().to_string()])
            .status()
            .unwrap()
            .success());
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert!(status.success(), "namenode {index} exited with {status}");
                break;
            }
            if start.elapsed() > Duration::from_secs(8) {
                let _ = child.kill();
                let _ = child.wait();
                panic!("namenode {index} did not stop promptly");
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        drop(idle);
    }
}

fn until(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(30));
    }
}

fn call(port: u16, method: &str, body: &[u8]) -> RpcResponseHeaderProto {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(15)))
        .unwrap();
    stream.write_all(b"hrpc").unwrap();
    stream.write_all(&[9, 0, 0]).unwrap();
    let user = Command::new("id").arg("-un").output().unwrap();
    let user = String::from_utf8(user.stdout).unwrap().trim().to_string();
    let mut ctx = Vec::new();
    RpcRequestHeaderProto {
        call_id: -3,
        client_id: vec![0; 16],
        retry_count: Some(-1),
        ..Default::default()
    }
    .encode_length_delimited(&mut ctx)
    .unwrap();
    hdfs_proto::vendor::hadoop::common::IpcConnectionContextProto {
        user_info: Some(hdfs_proto::vendor::hadoop::common::UserInformationProto {
            effective_user: Some(user),
            real_user: None,
        }),
        protocol: Some(CLIENT.into()),
    }
    .encode_length_delimited(&mut ctx)
    .unwrap();
    stream.write_all(&(ctx.len() as u32).to_be_bytes()).unwrap();
    stream.write_all(&ctx).unwrap();
    rpc_call(&mut stream, 1, method, CLIENT, body)
}

fn success(reply: &RpcResponseHeaderProto) -> bool {
    reply.status == 0 && reply.exception_class_name.is_none()
}

fn ok(port: u16, method: &str, body: &[u8]) {
    let reply = call(port, method, body);
    assert!(success(&reply), "{method} failed: {reply:?}");
}

fn safe(port: u16, enter: bool) {
    let body = hdfs_proto::vendor::hadoop::hdfs::SetSafeModeRequestProto {
        action: if enter { 2 } else { 1 },
        checked: None,
    }
    .encode_to_vec();
    ok(port, "setSafeMode", &body);
}

fn mkdir(port: u16, path: &str) {
    let body = hdfs_proto::vendor::hadoop::hdfs::MkdirsRequestProto {
        src: path.into(),
        masked: hdfs_proto::vendor::hadoop::hdfs::FsPermissionProto { perm: 0o755 },
        create_parent: true,
        unmasked: None,
    }
    .encode_to_vec();
    ok(port, "mkdirs", &body);
}

fn save(port: u16, time_window: u64, tx_gap: u64) -> RpcResponseHeaderProto {
    let body = hdfs_proto::vendor::hadoop::hdfs::SaveNamespaceRequestProto {
        time_window: Some(time_window),
        tx_gap: Some(tx_gap),
    }
    .encode_to_vec();
    call(port, "saveNamespace", &body)
}

fn names(dir: &Path) -> Vec<String> {
    let mut result: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    result.sort();
    result
}

fn images(dir: &Path) -> Vec<u64> {
    names(&dir.join("current"))
        .iter()
        .filter_map(|name| {
            let rest = name.strip_prefix("fsimage_")?;
            if rest.len() == 19 && rest.bytes().all(|b| b.is_ascii_digit()) {
                rest.parse().ok()
            } else {
                None
            }
        })
        .collect()
}

fn latest(dir: &Path) -> u64 {
    *images(dir).last().unwrap()
}

#[test]
fn active_and_standby_save_namespace_and_stop_cleanly() {
    let root = std::env::temp_dir().join(format!(
        "hdfs-nn-save-stop-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let ports = vec![free_port(), free_port()];
    let mut cluster = Cluster {
        root: root.clone(),
        children: vec![None, None],
        ports: ports.clone(),
    };
    let format = JournalFormat::hadoop_3_5(7, "CID-tail-ha");
    let mut journal_ports = Vec::new();
    for index in 0..3 {
        let edits = root.join(format!("jn{index}"));
        fs::create_dir_all(&edits).unwrap();
        let (rpc, _) = hdfs_journalnode::serve_loopback(&edits).unwrap();
        format_journal(rpc, &format);
        journal_ports.push(format!("127.0.0.1:{}", rpc.port()));
    }
    let uri = format!("qjournal://{}/ns1", journal_ports.join(";"));
    let dirs = [root.join("nn0"), root.join("nn1")];
    for dir in &dirs {
        hdfs_namenode::write_fresh_name_dir(dir).unwrap();
    }
    // All NameNodes in an HA namespace share its identity.
    fs::copy(
        dirs[0].join("current/VERSION"),
        dirs[1].join("current/VERSION"),
    )
    .unwrap();
    for (index, dir) in dirs.iter().enumerate() {
        let config = serde_json::json!({
            "dfs.blocksize": 134217728,
            "dfs.checksum.type": "CRC32C",
            "dfs.datanode.address": "127.0.0.1:9866",
            "dfs.datanode.data.dir": format!("file://{}", root.join("data").display()),
            "dfs.datanode.hostname": "",
            "dfs.datanode.http.address": "127.0.0.1:9864",
            "dfs.datanode.ipc.address": "127.0.0.1:9867",
            "dfs.heartbeat.interval": 3,
            "dfs.namenode.name.dir": format!("file://{}", dir.display()),
            "dfs.namenode.rpc-address": format!("127.0.0.1:{}", ports[index]),
            "dfs.namenode.shared.edits.dir": uri,
            "dfs.namenode.http-address": "127.0.0.1:0",
            "dfs.replication": 1,
            "fs.defaultFS": format!("hdfs://127.0.0.1:{}", ports[index]),
            "dfs.ha.tail-edits.period": "100ms",
            "dfs.ha.tail-edits.in-progress": "true"
        });
        fs::write(root.join(format!("nn{index}.json")), config.to_string()).unwrap();
    }
    cluster.start(0);
    cluster.start(1);
    let active = ports[0];
    let standby = ports[1];
    let promoted = transition_to_active(active);
    assert!(success(&promoted), "{promoted:?}");
    mkdir(active, "/before-save");

    for port in [active, standby] {
        let reply = save(port, 0, 0);
        assert!(!success(&reply));
        assert_eq!(
            reply.exception_class_name.as_deref(),
            Some("java.io.IOException"),
            "{reply:?}"
        );
        safe(port, true);
    }

    assert!(success(&save(active, 0, 0)));
    let active_image = latest(&dirs[0]);
    assert!(active_image > 0);

    // The standby saves its own applied state without writing to the journals.
    let mut saved_standby = false;
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        let journals_before: Vec<_> = (0..3)
            .map(|i| names(&root.join(format!("jn{i}/ns1/current"))))
            .collect();
        safe(standby, true);
        assert!(success(&save(standby, 0, 0)));
        let journals_after: Vec<_> = (0..3)
            .map(|i| names(&root.join(format!("jn{i}/ns1/current"))))
            .collect();
        assert_eq!(journals_before, journals_after);
        if latest(&dirs[1]) >= active_image {
            saved_standby = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(saved_standby, "standby did not save the active edits");

    safe(active, false);
    mkdir(active, "/between-saves");
    safe(active, true);
    assert!(success(&save(active, 3600, 1000)));
    assert_eq!(
        latest(&dirs[0]),
        active_image,
        "recent checkpoint must skip"
    );

    assert!(success(&save(active, 0, 1000)));
    let second = latest(&dirs[0]);
    assert!(second > active_image, "expired time window must save");

    safe(active, false);
    mkdir(active, "/after-save");
    safe(active, true);
    assert!(success(&save(active, 3600, 0)));
    assert!(
        latest(&dirs[0]) > second,
        "exceeded transaction gap must save"
    );
    safe(active, false);
    mkdir(active, "/last-edit");

    // Standby shutdown leaves the active journal segment open.
    cluster.stop(1, "-INT");
    for i in 0..3 {
        assert!(names(&root.join(format!("jn{i}/ns1/current")))
            .iter()
            .any(|n| n.starts_with("edits_inprogress_")));
    }

    cluster.stop(0, "-TERM");
    for i in 0..3 {
        let files = names(&root.join(format!("jn{i}/ns1/current")));
        assert!(
            !files.iter().any(|n| n.starts_with("edits_inprogress_")),
            "journal {i} still open: {files:?}"
        );
    }

    // Restart and verify that saved images and later edits are both recovered.
    cluster.start(0);
    let promoted = transition_to_active(active);
    assert!(success(&promoted), "{promoted:?}");
    for path in [
        "/before-save",
        "/between-saves",
        "/after-save",
        "/last-edit",
    ] {
        let body = hdfs_proto::vendor::hadoop::hdfs::GetFileInfoRequestProto { src: path.into() }
            .encode_to_vec();
        ok(active, "getFileInfo", &body);
    }
    let loaded = hdfs_namenode::NameNodeProcess::load(&dirs[0], &[]).unwrap();
    for path in ["/before-save", "/between-saves"] {
        assert!(
            loaded.get_file_info(path).unwrap().is_some(),
            "saved image is missing {path}"
        );
    }
    cluster.stop(0, "-TERM");
}

struct JournalProxy {
    port: u16,
    pause: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

fn start_journal_proxy(target: std::net::SocketAddr) -> JournalProxy {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let pause = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flag = std::sync::Arc::clone(&pause);
    std::thread::spawn(move || {
        for incoming in listener.incoming() {
            let Ok(client) = incoming else { continue };
            let Ok(server) = TcpStream::connect(target) else {
                continue;
            };
            let pause_a = std::sync::Arc::clone(&flag);
            let pause_b = std::sync::Arc::clone(&flag);
            let mut client_read = client.try_clone().unwrap();
            let mut server_write = server.try_clone().unwrap();
            let mut server_read = server;
            let mut client_write = client;
            std::thread::spawn(move || {
                copy_until_closed(&mut client_read, &mut server_write, &pause_a)
            });
            std::thread::spawn(move || {
                copy_until_closed(&mut server_read, &mut client_write, &pause_b)
            });
        }
    });
    JournalProxy { port, pause }
}

fn copy_until_closed(
    from: &mut TcpStream,
    to: &mut TcpStream,
    pause: &std::sync::Arc<std::sync::atomic::AtomicBool>,
) {
    let mut buf = [0u8; 8192];
    loop {
        while pause.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(20));
        }
        let _ = from.set_read_timeout(Some(Duration::from_millis(50)));
        match from.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                if to.write_all(&buf[..n]).is_err() {
                    break;
                }
            }
            Err(err)
                if err.kind() == std::io::ErrorKind::WouldBlock
                    || err.kind() == std::io::ErrorKind::TimedOut => {}
            Err(_) => break,
        }
    }
}

#[test]
fn second_stop_signal_exits_before_the_shutdown_deadline() {
    let root = std::env::temp_dir().join(format!(
        "hdfs-nn-second-signal-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let format = JournalFormat::hadoop_3_5(7, "CID-tail-ha");
    let mut proxies = Vec::new();
    let mut journal_ports = Vec::new();
    for index in 0..3 {
        let edits = root.join(format!("jn{index}"));
        fs::create_dir_all(&edits).unwrap();
        let (rpc, _) = hdfs_journalnode::serve_loopback(&edits).unwrap();
        format_journal(rpc, &format);
        let proxy = start_journal_proxy(rpc);
        journal_ports.push(format!("127.0.0.1:{}", proxy.port));
        proxies.push(proxy);
    }
    let uri = format!("qjournal://{}/ns1", journal_ports.join(";"));
    let port = free_port();
    let dir = root.join("nn0");
    hdfs_namenode::write_fresh_name_dir(&dir).unwrap();
    let config = serde_json::json!({
        "dfs.blocksize": 134217728,
        "dfs.checksum.type": "CRC32C",
        "dfs.datanode.address": "127.0.0.1:9866",
        "dfs.datanode.data.dir": format!("file://{}", root.join("data").display()),
        "dfs.datanode.hostname": "",
        "dfs.datanode.http.address": "127.0.0.1:9864",
        "dfs.datanode.ipc.address": "127.0.0.1:9867",
        "dfs.heartbeat.interval": 3,
        "dfs.namenode.name.dir": format!("file://{}", dir.display()),
        "dfs.namenode.rpc-address": format!("127.0.0.1:{port}"),
        "dfs.namenode.shared.edits.dir": uri,
        "dfs.namenode.http-address": "127.0.0.1:0",
        "dfs.replication": 1,
        "fs.defaultFS": format!("hdfs://127.0.0.1:{port}"),
        "dfs.ha.tail-edits.period": "100ms",
        "dfs.ha.tail-edits.in-progress": "true"
    });
    let config_path = root.join("nn0.json");
    fs::write(&config_path, config.to_string()).unwrap();
    let log = fs::File::create(root.join("nn0.log")).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_hdfs-namenode"))
        .args(["--config", config_path.to_str().unwrap(), "--no-drop-in"])
        .stdout(Stdio::null())
        .stderr(log)
        .spawn()
        .unwrap();
    until("namenode listen", || {
        TcpStream::connect(("127.0.0.1", port)).is_ok()
    });
    let promoted = transition_to_active(port);
    assert!(success(&promoted), "{promoted:?}");
    mkdir(port, "/before-stop");

    for proxy in &proxies {
        proxy.pause.store(true, std::sync::atomic::Ordering::SeqCst);
    }
    let pid = child.id().to_string();
    assert!(Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .unwrap()
        .success());
    std::thread::sleep(Duration::from_millis(400));
    let start = Instant::now();
    assert!(Command::new("kill")
        .args(["-TERM", &pid])
        .status()
        .unwrap()
        .success());
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if start.elapsed() > Duration::from_secs(4) {
            let _ = child.kill();
            let _ = child.wait();
            let log = fs::read_to_string(root.join("nn0.log")).unwrap_or_default();
            panic!("second stop signal did not force exit: {log}");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(status.code(), Some(2), "second signal exit: {status}");
    assert!(
        start.elapsed() < Duration::from_secs(4),
        "second signal exit took {:?}",
        start.elapsed()
    );
    let _ = fs::remove_dir_all(&root);
}
