//! The real `hdfs-namenode` process exits after a promotion failure past the fence.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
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

#[test]
fn namenode_exits_after_a_promotion_failure_past_the_fence() {
    let scratch = std::env::temp_dir().join(format!(
        "hdfs-nn-exit-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&scratch);
    std::fs::create_dir_all(&scratch).unwrap();
    let name_dir = scratch.join("name");
    hdfs_namenode::write_fresh_name_dir(&name_dir).unwrap();
    let format = JournalFormat::hadoop_3_5(7, "CID-tail-ha");
    let mut ports = Vec::new();
    for index in 0..3 {
        let edits = scratch.join(format!("jn{index}"));
        std::fs::create_dir_all(&edits).unwrap();
        let (rpc, _http) = hdfs_journalnode::serve_loopback(&edits).unwrap();
        format_journal(rpc, &format);
        ports.push(fail_after_new_epoch(rpc));
    }
    let uri = format!(
        "qjournal://127.0.0.1:{};127.0.0.1:{};127.0.0.1:{}/ns1",
        ports[0], ports[1], ports[2]
    );
    let ha = TcpListener::bind("127.0.0.1:0").unwrap();
    let ha_port = ha.local_addr().unwrap().port();
    drop(ha);
    let config = scratch.join("hdfs.json");
    std::fs::write(
        &config,
        format!(
            r#"{{
  "dfs.blocksize": 134217728,
  "dfs.checksum.type": "CRC32C",
  "dfs.datanode.address": "127.0.0.1:9866",
  "dfs.datanode.data.dir": "file://{data}",
  "dfs.datanode.hostname": "",
  "dfs.datanode.http.address": "127.0.0.1:9864",
  "dfs.datanode.ipc.address": "127.0.0.1:9867",
  "dfs.heartbeat.interval": 3,
  "dfs.journalnode.edits.dir": "file://{journal}",
  "dfs.journalnode.rpc-address": "127.0.0.1:8485",
  "dfs.namenode.name.dir": "file://{name}",
  "dfs.namenode.rpc-address": "127.0.0.1:{ha_port}",
  "dfs.namenode.shared.edits.dir": "{uri}",
  "dfs.namenode.http-address": "127.0.0.1:0",
  "dfs.replication": 1,
  "fs.defaultFS": "hdfs://127.0.0.1:{ha_port}"
}}"#,
            data = scratch.join("data").display(),
            journal = scratch.join("jn0").display(),
            name = name_dir.display(),
        ),
    )
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_hdfs-namenode"))
        .args(["--config", config.to_str().unwrap(), "--no-drop-in"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if TcpStream::connect(("127.0.0.1", ha_port)).is_ok() {
            break;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("namenode did not listen");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let header = transition_to_active(ha_port);
    assert!(
        header.exception_class_name.is_some() || header.status != 0,
        "{header:?}"
    );
    let status = wait_exit(&mut child, Duration::from_secs(5));
    assert_eq!(status.code(), Some(2), "namenode exit {status:?}");
    let _ = std::fs::remove_dir_all(&scratch);
}

fn wait_exit(child: &mut std::process::Child, timeout: Duration) -> std::process::ExitStatus {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("namenode stayed up after a promotion failure past the fence");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn fail_after_new_epoch(target: std::net::SocketAddr) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    std::thread::spawn(move || {
        for incoming in listener.incoming().flatten() {
            if seen.load(std::sync::atomic::Ordering::SeqCst) {
                drop(incoming);
                continue;
            }
            let seen = std::sync::Arc::clone(&seen);
            std::thread::spawn(move || {
                let Ok(mut upstream) = TcpStream::connect(target) else {
                    return;
                };
                let mut downstream = incoming;
                let mut client = downstream.try_clone().unwrap();
                let mut server = upstream.try_clone().unwrap();
                let flag = std::sync::Arc::clone(&seen);
                std::thread::spawn(move || {
                    let mut buf = [0u8; 4096];
                    let mut window = Vec::new();
                    let mut drop_next = false;
                    while let Ok(n) = client.read(&mut buf) {
                        if n == 0 {
                            break;
                        }
                        if drop_next {
                            break;
                        }
                        window.extend_from_slice(&buf[..n]);
                        if window.windows(8).any(|part| part == b"newEpoch") {
                            flag.store(true, std::sync::atomic::Ordering::SeqCst);
                            drop_next = true;
                        }
                        if server.write_all(&buf[..n]).is_err() {
                            break;
                        }
                    }
                });
                let _ = std::io::copy(&mut upstream, &mut downstream);
            });
        }
    });
    port
}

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
