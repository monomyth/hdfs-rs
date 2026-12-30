//! `dfs.hosts` include allowlist: registration, heartbeat, refresh, and exclude.

use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::thread;
use std::time::{Duration, Instant};

use hdfs_config::{load, JsonSource, LoadOptions, XmlSource};
use hdfs_journalnode::{Epoch, JournalFormat, Quorum};
use hdfs_proto::vendor::hadoop::common::{
    RequestHeaderProto, RpcRequestHeaderProto, RpcResponseHeaderProto,
};
use hdfs_proto::vendor::hadoop::hdfs::datanode::{
    DatanodeRegistrationProto, HeartbeatRequestProto, RegisterDatanodeRequestProto,
};
use hdfs_proto::vendor::hadoop::hdfs::{
    BlockKeyProto, DatanodeIdProto, ExportedBlockKeysProto, RefreshNodesRequestProto,
    StorageInfoProto,
};
use hdfs_proto::HdfsError;
use prost::Message;

use crate::fsimage;
use crate::md5::{hex, Md5};
use crate::namespace::Namespace;
use crate::nnrpc::dispatch;
use crate::process::NameNodeProcess;

fn includes_file(name: &str, body: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!(
        "hdfs-hosts-{}-{}-{}",
        name,
        std::process::id(),
        Instant::now().elapsed().as_nanos()
    ));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let path = root.join("includes");
    fs::write(&path, body).unwrap();
    path
}

fn registration(uuid: &str, ip: &str, host: &str, xfer: u32) -> Vec<u8> {
    RegisterDatanodeRequestProto {
        registration: registration_proto(uuid, ip, host, xfer),
    }
    .encode_to_vec()
}

fn heartbeat(uuid: &str, ip: &str, host: &str, xfer: u32) -> Vec<u8> {
    HeartbeatRequestProto {
        registration: registration_proto(uuid, ip, host, xfer),
        reports: Vec::new(),
        xmits_in_progress: None,
        xceiver_count: None,
        failed_volumes: None,
        cache_capacity: None,
        cache_used: None,
        volume_failure_summary: None,
        request_full_block_report_lease: None,
        slow_peers: Vec::new(),
        slow_disks: Vec::new(),
    }
    .encode_to_vec()
}

fn registration_proto(uuid: &str, ip: &str, host: &str, xfer: u32) -> DatanodeRegistrationProto {
    DatanodeRegistrationProto {
        datanode_id: DatanodeIdProto {
            ip_addr: ip.into(),
            host_name: host.into(),
            datanode_uuid: uuid.into(),
            xfer_port: xfer,
            info_port: 9864,
            ipc_port: 9867,
            info_secure_port: Some(0),
        },
        storage_info: StorageInfoProto {
            layout_version: 0,
            namespce_id: 0,
            cluster_id: String::new(),
            c_time: 0,
        },
        keys: ExportedBlockKeysProto {
            is_block_token_enabled: false,
            key_update_interval: 0,
            token_life_time: 0,
            current_key: BlockKeyProto {
                key_id: 0,
                expiry_date: 0,
                key_bytes: None,
            },
            all_keys: Vec::new(),
        },
        software_version: "3.5.0".into(),
    }
}

fn assert_disallowed(err: HdfsError) {
    match err {
        HdfsError::Remote { class, message } => {
            assert!(
                class.ends_with("DisallowedDatanodeException"),
                "{class}: {message}"
            );
            assert!(
                message.contains("include-list"),
                "unexpected disallow message: {message}"
            );
        }
        other => panic!("expected DisallowedDatanodeException, got {other}"),
    }
}

#[test]
fn unset_include_file_admits_every_datanode() {
    let mut process = NameNodeProcess::new();
    process.become_active(1).unwrap();
    process
        .register_addr_info("dn-a", "10.0.0.1", "host-a", 9866, 9864)
        .unwrap();
    process.try_heartbeat("dn-a", 1_000, 0, 1_000).unwrap();
    dispatch(
        "registerDatanode",
        &registration("dn-b", "10.0.0.2", "host-b", 9866),
        &mut process,
        None,
    )
    .unwrap();
}

#[test]
fn empty_include_file_admits_every_datanode() {
    let path = includes_file("empty", "# none\n");
    let mut process = NameNodeProcess::new();
    process.become_active(1).unwrap();
    process.set_include_file(path);
    process
        .register_addr_info("dn-a", "10.0.0.1", "host-a", 9866, 9864)
        .unwrap();
}

#[test]
fn include_matches_hostname_ip_and_host_port() {
    let path = includes_file("match", "host-a\n10.0.0.2\nhost-c:1000\n");
    let mut process = NameNodeProcess::new();
    process.become_active(1).unwrap();
    process.set_include_file(path);

    dispatch(
        "registerDatanode",
        &registration("dn-a", "192.0.2.1", "host-a", 9866),
        &mut process,
        None,
    )
    .unwrap();
    dispatch(
        "registerDatanode",
        &registration("dn-b", "10.0.0.2", "other", 9866),
        &mut process,
        None,
    )
    .unwrap();
    dispatch(
        "registerDatanode",
        &registration("dn-c", "192.0.2.3", "host-c", 1000),
        &mut process,
        None,
    )
    .unwrap();

    let refused_port = dispatch(
        "registerDatanode",
        &registration("dn-c-wrong", "192.0.2.3", "host-c", 1001),
        &mut process,
        None,
    )
    .unwrap_err();
    assert_disallowed(refused_port);

    let refused = dispatch(
        "registerDatanode",
        &registration("dn-z", "192.0.2.9", "host-z", 9866),
        &mut process,
        None,
    )
    .unwrap_err();
    assert_disallowed(refused);
    assert!(process.node("dn-z").is_none());
}

#[test]
fn heartbeat_rejects_a_datanode_removed_from_includes() {
    let path = includes_file("refresh", "host-a\nhost-b\n");
    let mut process = NameNodeProcess::new();
    process.become_active(1).unwrap();
    process.set_include_file(path.clone());
    process
        .register_addr_info("dn-a", "10.0.0.1", "host-a", 9866, 9864)
        .unwrap();
    process
        .register_addr_info("dn-b", "10.0.0.2", "host-b", 9866, 9864)
        .unwrap();

    fs::write(&path, "host-a\n").unwrap();
    process.refresh_nodes(&[]).unwrap();
    process.try_heartbeat("dn-a", 1_000, 0, 1_000).unwrap();
    let err = process.try_heartbeat("dn-b", 1_000, 0, 1_000).unwrap_err();
    assert_disallowed(err);

    let rpc_err = dispatch(
        "sendHeartbeat",
        &heartbeat("dn-b", "10.0.0.2", "host-b", 9866),
        &mut process,
        None,
    )
    .unwrap_err();
    assert_disallowed(rpc_err);

    fs::write(&path, "host-a\nhost-b\n").unwrap();
    process.refresh_nodes(&[]).unwrap();
    dispatch(
        "registerDatanode",
        &registration("dn-b", "10.0.0.2", "host-b", 9866),
        &mut process,
        None,
    )
    .unwrap();
    process.try_heartbeat("dn-b", 1_000, 0, 1_000).unwrap();
}

#[test]
fn include_and_exclude_interact_on_refresh() {
    let include = includes_file("both-in", "host-a\nhost-b\n");
    let exclude = include.parent().unwrap().join("exclude");
    fs::write(&exclude, "host-b\n").unwrap();
    let mut process = NameNodeProcess::new();
    process.become_active(1).unwrap();
    process.set_include_file(include.clone());
    process.set_exclude_file(exclude);
    process
        .register_addr_info("dn-a", "10.0.0.1", "host-a", 9866, 9864)
        .unwrap();
    process
        .register_addr_info("dn-b", "10.0.0.2", "host-b", 9866, 9864)
        .unwrap();
    process
        .register_addr_info("dn-c", "10.0.0.3", "host-c", 9866, 9864)
        .unwrap_err();

    let excluded = process.exclude_hosts().unwrap();
    process.refresh_nodes(&excluded).unwrap();
    assert_eq!(process.admin_state("dn-a"), 0);
    assert_eq!(
        process.admin_state("dn-b"),
        1,
        "included and excluded decommissions"
    );
    process
        .try_heartbeat("dn-b", 1_000, 0, 1_000)
        .expect("excluded nodes stay allowed to heartbeat");

    fs::write(&include, "host-a\n").unwrap();
    process.refresh_nodes(&excluded).unwrap();
    let err = process.try_heartbeat("dn-b", 1_000, 0, 1_000).unwrap_err();
    assert_disallowed(err);
}

#[test]
fn unreadable_include_file_fails_closed() {
    let path = includes_file("missing", "host-a\n");
    let mut process = NameNodeProcess::new();
    process.set_include_file(path.clone());
    fs::remove_file(&path).unwrap();
    process.set_include_file(path);
    let err = process
        .register_addr_info("dn-a", "10.0.0.1", "host-a", 9866, 9864)
        .unwrap_err();
    assert_disallowed(err);
}

#[test]
fn xml_and_json_config_keep_dfs_hosts() {
    let xml = XmlSource {
        source: "hdfs-site.xml".into(),
        text: "<configuration><property><name>dfs.hosts</name><value>/etc/hadoop/includes</value></property></configuration>".into(),
    };
    let loaded = load(&[xml], None, &LoadOptions::for_user("hdfs")).unwrap();
    assert_eq!(
        loaded.extra.get("dfs.hosts").map(String::as_str),
        Some("/etc/hadoop/includes")
    );

    let json = JsonSource {
        source: "hdfs.json".into(),
        text: r#"{"dfs.hosts":"/etc/hadoop/includes-json"}"#.into(),
    };
    let loaded = load(&[], Some(&json), &LoadOptions::for_user("hdfs")).unwrap();
    assert_eq!(
        loaded.extra.get("dfs.hosts").map(String::as_str),
        Some("/etc/hadoop/includes-json")
    );
}

#[test]
fn namenode_enforces_dfs_hosts_from_xml_and_json() {
    enforce_live_includes(ConfigKind::Xml);
    enforce_live_includes(ConfigKind::Json);
}

enum ConfigKind {
    Xml,
    Json,
}

fn enforce_live_includes(kind: ConfigKind) {
    let bin_nn = workspace_bin("hdfs-namenode");
    assert!(bin_nn.is_file(), "missing {}", bin_nn.display());

    let root = std::env::temp_dir().join(format!(
        "hdfs-hosts-live-{}-{}",
        std::process::id(),
        Instant::now().elapsed().as_nanos()
    ));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let nn_rpc = free_port();
    let nn_http = free_port();
    let include = root.join("includes");
    fs::write(&include, "allowed-dn\n127.0.0.1\n").unwrap();

    let journal = root.join("jn").join("hostsjn");
    fs::create_dir_all(journal.parent().unwrap()).unwrap();
    let format = JournalFormat::hadoop_3_5(671_032_140, "CID-hosts");
    {
        let parent = root.join("jn");
        let quorum = Quorum::open(&[parent], "hostsjn", &format).unwrap();
        quorum.new_epoch(Epoch::new(1), "hostsjn").unwrap();
    }
    let name = write_name(&root.join("name"), 671_032_140);

    let mut args = vec!["--journal".into(), journal.to_str().unwrap().to_string()];
    match kind {
        ConfigKind::Xml => {
            let site = root.join("nn-site.xml");
            fs::write(
                &site,
                format!(
                    "<?xml version='1.0'?><configuration>\
                    <property><name>dfs.namenode.name.dir</name><value>{}</value></property>\
                    <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:{nn_rpc}</value></property>\
                    <property><name>dfs.namenode.http-address</name><value>127.0.0.1:{nn_http}</value></property>\
                    <property><name>dfs.hosts</name><value>{}</value></property>\
                    </configuration>",
                    name.display(),
                    include.display()
                ),
            )
            .unwrap();
            args.extend([
                "--allow-xml".into(),
                "--no-drop-in".into(),
                "--hdfs-site".into(),
                site.to_str().unwrap().to_string(),
            ]);
        }
        ConfigKind::Json => {
            let site = root.join("hdfs.json");
            fs::write(
                &site,
                format!(
                    "{{\
                    \"dfs.namenode.name.dir\":\"{}\",\
                    \"dfs.namenode.rpc-address\":\"127.0.0.1:{nn_rpc}\",\
                    \"dfs.namenode.http-address\":\"127.0.0.1:{nn_http}\",\
                    \"dfs.hosts\":\"{}\"\
                    }}",
                    name.display(),
                    include.display()
                ),
            )
            .unwrap();
            args.extend([
                "--no-drop-in".into(),
                "--config".into(),
                site.to_str().unwrap().to_string(),
            ]);
        }
    }

    let mut namenode = Command::new(&bin_nn)
        .args(&args)
        .env("HADOOP_USER_NAME", "hdfs")
        .env("RUST_LOG", "info")
        .stdout(fs::File::create(root.join("nn.log")).unwrap())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let _kill = KillOnDrop(&mut namenode);
    wait_port(nn_rpc, Duration::from_secs(15));

    let mut rpc = connect(nn_rpc);
    let active = call(
        &mut rpc,
        1,
        "transitionToActive",
        &hdfs_proto::vendor::hadoop::common::TransitionToActiveRequestProto {
            req_info: hdfs_proto::vendor::hadoop::common::HaStateChangeRequestInfoProto {
                req_source: 0,
            },
        }
        .encode_to_vec(),
    );
    assert!(active.0.is_none(), "transitionToActive: {}", active.1);
    let allowed = call(
        &mut rpc,
        2,
        "registerDatanode",
        &registration("dn-allowed", "127.0.0.1", "allowed-dn", 9866),
    );
    assert!(allowed.0.is_none(), "allowed register: {}", allowed.1);

    let denied = call(
        &mut rpc,
        3,
        "registerDatanode",
        &registration("dn-denied", "192.0.2.10", "denied-dn", 9866),
    );
    assert!(
        denied
            .0
            .as_deref()
            .is_some_and(|class| class.ends_with("DisallowedDatanodeException")),
        "denied register: {:?} {}",
        denied.0,
        denied.1
    );

    fs::write(&include, "nobody\n").unwrap();
    let refresh = call(
        &mut rpc,
        4,
        "refreshNodes",
        &RefreshNodesRequestProto {}.encode_to_vec(),
    );
    assert!(refresh.0.is_none(), "refreshNodes: {}", refresh.1);

    let beat = call(
        &mut rpc,
        5,
        "sendHeartbeat",
        &heartbeat("dn-allowed", "127.0.0.1", "allowed-dn", 9866),
    );
    assert!(
        beat.0
            .as_deref()
            .is_some_and(|class| class.ends_with("DisallowedDatanodeException")),
        "heartbeat after removal: {:?} {}",
        beat.0,
        beat.1
    );
}

fn workspace_bin(name: &str) -> PathBuf {
    if let Some(dir) = std::env::var_os("CARGO_TARGET_DIR") {
        return PathBuf::from(dir).join("debug").join(name);
    }
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/debug")
        .join(name)
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn wait_port(port: u16, budget: Duration) {
    let deadline = Instant::now() + budget;
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("port {port} did not open");
}

fn connect(port: u16) -> TcpStream {
    let mut rpc = TcpStream::connect(("127.0.0.1", port)).unwrap();
    rpc.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    rpc.set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    rpc.write_all(b"hrpc").unwrap();
    rpc.write_all(&[9, 0, 0]).unwrap();
    {
        let user = "hdfs".to_string();
        let mut ctx = Vec::new();
        RpcRequestHeaderProto {
            rpc_kind: None,
            rpc_op: None,
            call_id: -3,
            client_id: vec![1; 16],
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
        rpc.write_all(&(ctx.len() as u32).to_be_bytes()).unwrap();
        rpc.write_all(&ctx).unwrap();
        rpc.flush().unwrap();
    }
    rpc
}

fn call(
    rpc: &mut TcpStream,
    call_id: i32,
    method: &str,
    body: &[u8],
) -> (Option<String>, String, Vec<u8>) {
    let protocol = match method {
        "registerDatanode" | "sendHeartbeat" => {
            "org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol"
        }
        "transitionToActive" => "org.apache.hadoop.ha.HAServiceProtocol",
        _ => "org.apache.hadoop.hdfs.protocol.ClientProtocol",
    };
    let mut payload = Vec::new();
    RpcRequestHeaderProto {
        rpc_kind: None,
        rpc_op: None,
        call_id,
        client_id: vec![1; 16],
        retry_count: Some(0),
        trace_info: None,
        caller_context: None,
        state_id: None,
        router_federated_state: None,
        authorization_header: None,
    }
    .encode_length_delimited(&mut payload)
    .unwrap();
    RequestHeaderProto {
        method_name: method.into(),
        declaring_class_protocol_name: protocol.into(),
        client_protocol_version: 1,
    }
    .encode_length_delimited(&mut payload)
    .unwrap();
    write_delimited(&mut payload, body);
    rpc.write_all(&(payload.len() as u32).to_be_bytes())
        .unwrap();
    rpc.write_all(&payload).unwrap();
    rpc.flush().unwrap();

    let mut len = [0u8; 4];
    rpc.read_exact(&mut len).unwrap();
    let mut reply = vec![0u8; u32::from_be_bytes(len) as usize];
    rpc.read_exact(&mut reply).unwrap();
    let header = RpcResponseHeaderProto::decode_length_delimited(reply.as_slice()).unwrap();
    let failed = header.status != 0;
    let class = if failed {
        header
            .exception_class_name
            .clone()
            .or_else(|| Some("error".into()))
    } else {
        header.exception_class_name.clone()
    };
    let message = header.error_msg.clone().unwrap_or_default();
    let rest = if class.is_some() {
        Vec::new()
    } else {
        let (header_len, header_tag) = varint(&reply);
        let body = &reply[header_tag + header_len..];
        let (body_len, body_tag) = varint(body);
        body[body_tag..body_tag + body_len].to_vec()
    };
    (class, message, rest)
}

fn write_delimited(out: &mut Vec<u8>, bytes: &[u8]) {
    let mut value = bytes.len();
    loop {
        let mut byte = u8::try_from(value & 0x7f).unwrap_or(0x7f);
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

fn varint(buf: &[u8]) -> (usize, usize) {
    let mut value = 0usize;
    for (i, byte) in buf.iter().enumerate() {
        value |= usize::from(byte & 0x7f) << (7 * i);
        if byte & 0x80 == 0 {
            return (value, i + 1);
        }
    }
    (value, buf.len())
}

fn write_name(dir: &Path, namespace_id: i32) -> PathBuf {
    let current = dir.join("current");
    fs::create_dir_all(&current).unwrap();
    fs::write(
        current.join("VERSION"),
        format!(
            "namespaceID={namespace_id}\nclusterID=CID-hosts\ncTime=1797886878179\nlayoutVersion=-67\nblockpoolID=BP-{namespace_id}-127.0.0.1-1797886878179\nstorageType=NAME_NODE\n"
        ),
    )
    .unwrap();
    let image = current.join("fsimage_0000000000000000000");
    let mut file = fs::File::create(&image).unwrap();
    let namespace = Namespace::fresh(namespace_id);
    fsimage::write_image(&namespace, &mut file).unwrap();
    drop(file);
    let bytes = fs::read(&image).unwrap();
    let mut digest = Md5::new();
    digest.update(&bytes);
    fs::write(
        current.join("fsimage_0000000000000000000.md5"),
        format!("{} *fsimage_0000000000000000000\n", hex(&digest.finish())),
    )
    .unwrap();
    dir.to_path_buf()
}

struct KillOnDrop<'a>(&'a mut Child);

impl Drop for KillOnDrop<'_> {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn maintenance_mode_combined_json_min_repl_expiry_and_fsck() {
    use crate::blockmap::{AdminState, DatanodeCommand};

    let hosts_file = includes_file(
        "maint",
        r#"[
            {"hostName": "dn-a", "port": 50010},
            {"hostName": "dn-b", "port": 50010},
            {"hostName": "dn-c", "port": 50010, "upgradeDomain": "ud-c"}
        ]"#,
    );
    let root = hosts_file.parent().unwrap().to_path_buf();

    let mut process = NameNodeProcess::new();
    process.become_active_logged().unwrap();
    process.set_min_maintenance_replication(1);
    process.set_wall_clock_ms(Some(1_700_000_000_000));
    process.set_hosts_provider(
        "org.apache.hadoop.hdfs.server.blockmanagement.CombinedHostFileManager".into(),
    );
    process.set_include_file(hosts_file.clone());

    for (uuid, host, ip) in [
        ("dn-a", "dn-a", "10.0.0.1"),
        ("dn-b", "dn-b", "10.0.0.2"),
        ("dn-c", "dn-c", "10.0.0.3"),
    ] {
        process.register_addr(uuid, ip, host, 50010);
        process.heartbeat(uuid, 1_000_000_000, 0, 1_000_000_000);
    }
    assert_eq!(process.node_upgrade_domain("dn-c").as_deref(), Some("ud-c"));

    // Create a file with replication 3 and report block on all 3 nodes.
    let _ = process
        .create("/data.bin", "hdfs", 3, 0o644, false, 1024)
        .unwrap();
    let (block, _, _) = process.add_block("/data.bin", "hdfs", None, &[]).unwrap();
    let bid = block.id;
    let stamp = block.gen_stamp;
    for uuid in ["dn-a", "dn-b", "dn-c"] {
        process
            .full_report(uuid, &format!("stor-{uuid}"), &[(bid, 100, stamp)])
            .unwrap();
    }
    process.complete("/data.bin", "hdfs", Some(100)).unwrap();

    // Put dn-c into IN_MAINTENANCE with expiry at +60s.
    let expire_at = 1_700_000_060_000u64;
    fs::write(
        &hosts_file,
        format!(
            r#"[
                {{"hostName": "dn-a", "port": 50010}},
                {{"hostName": "dn-b", "port": 50010}},
                {{"hostName": "dn-c", "port": 50010, "adminState": "IN_MAINTENANCE", "maintenanceExpireTimeInMS": {expire_at}}}
            ]"#
        ),
    )
    .unwrap();
    process.refresh_nodes(&[]).unwrap();

    // 2 live replicas >= min_maintenance_replication (1), so dn-c transitions straight to IN_MAINTENANCE.
    assert_eq!(
        process.admin_state("dn-c"),
        AdminState::InMaintenance.proto()
    );
    assert_eq!(process.block_health().under_replicated_blocks, 0);
    // No re-replication should be queued onto dn-a or dn-b.
    let cmds_a = process.take_datanode_commands("dn-a");
    let cmds_b = process.take_datanode_commands("dn-b");
    assert!(
        !cmds_a
            .iter()
            .chain(cmds_b.iter())
            .any(|c| matches!(c, DatanodeCommand::Transfer { .. })),
        "maintenance must not trigger re-replication when live >= min_maintenance_replication"
    );

    // fsck -maintenance reports InMaintenanceReplicas and healthy status.
    let query = crate::fsck::FsckQuery::parse(
        "path=/&files=1&blocks=1&locations=1&replicadetails=1&maintenance=1",
    );
    let (fsck_out, _) = crate::fsck::run(&mut process, &query);
    assert!(fsck_out.contains("InMaintenanceReplicas:\t1"), "{fsck_out}");
    assert!(fsck_out.contains("(IN MAINTENANCE)"), "{fsck_out}");
    assert!(fsck_out.contains("is HEALTHY"), "{fsck_out}");

    // Admin node counts reflect 1 live in-maintenance node and 2 in-service nodes.
    let counts = process.admin_node_counts();
    assert_eq!(counts.in_service_live, 2);
    assert_eq!(counts.in_maintenance_live, 1);

    // Simulate dn-c going dead while IN_MAINTENANCE: replicas are preserved, still no re-replication.
    process.advance_ms(700_000);
    process.set_wall_clock_ms(Some(1_700_000_010_000));
    process.heartbeat("dn-a", 1_000_000_000, 0, 1_000_000_000);
    process.heartbeat("dn-b", 1_000_000_000, 0, 1_000_000_000);
    process.redundancy_tick();
    assert!(!process.node_alive("dn-c"));
    assert_eq!(
        process.admin_state("dn-c"),
        AdminState::InMaintenance.proto()
    );
    assert_eq!(process.admin_node_counts().in_maintenance_dead, 1);
    assert_eq!(
        process.block_health().under_replicated_blocks,
        0,
        "dead IN_MAINTENANCE node must preserve replica accounting"
    );

    // Advance wall clock past maintenanceExpireTimeInMS -> expires to NORMAL, dead replicas dropped,
    // block becomes under-replicated.
    process.set_wall_clock_ms(Some(expire_at + 1));
    process.redundancy_tick();
    assert_eq!(process.admin_state("dn-c"), AdminState::Normal.proto());
    assert_eq!(
        process.block_health().under_replicated_blocks,
        1,
        "expired dead maintenance node must drop replicas and trigger re-replication"
    );

    let _ = fs::remove_dir_all(&root);
}

#[test]
fn maintenance_mode_min_replication_forces_entering_until_replicated() {
    use crate::blockmap::{AdminState, DatanodeCommand};

    let hosts_file = includes_file(
        "maint-min",
        r#"[
            {"hostName": "dn-a"},
            {"hostName": "dn-b"},
            {"hostName": "dn-c"}
        ]"#,
    );
    let root = hosts_file.parent().unwrap().to_path_buf();

    let mut process = NameNodeProcess::new();
    process.become_active_logged().unwrap();
    process.set_min_maintenance_replication(2);
    process.set_wall_clock_ms(Some(1_700_000_000_000));
    process.set_include_file(hosts_file.clone());

    for (uuid, ip) in [
        ("dn-a", "10.0.1.1"),
        ("dn-b", "10.0.1.2"),
        ("dn-c", "10.0.1.3"),
    ] {
        process.register_addr(uuid, ip, uuid, 50010);
        process.heartbeat(uuid, 1_000_000_000, 0, 1_000_000_000);
    }

    // Create a 2-replica block on dn-a and dn-b (dn-c has no copy yet).
    let _ = process
        .create("/min.bin", "hdfs", 2, 0o644, false, 1024)
        .unwrap();
    let (block, _, _) = process.add_block("/min.bin", "hdfs", None, &[]).unwrap();
    let (bid, stamp) = (block.id, block.gen_stamp);
    for uuid in ["dn-a", "dn-b"] {
        process
            .full_report(uuid, &format!("stor-{uuid}"), &[(bid, 64, stamp)])
            .unwrap();
    }
    process.complete("/min.bin", "hdfs", Some(64)).unwrap();

    // Put dn-b into maintenance. Only 1 live replica (dn-a) < min_maintenance_replication (2).
    // Must stay ENTERING_MAINTENANCE and schedule a transfer to dn-c!
    fs::write(
        &hosts_file,
        r#"[
            {"hostName": "dn-a"},
            {"hostName": "dn-b", "adminState": "IN_MAINTENANCE"},
            {"hostName": "dn-c"}
        ]"#,
    )
    .unwrap();
    process.refresh_nodes(&[]).unwrap();
    assert_eq!(
        process.admin_state("dn-b"),
        AdminState::EnteringMaintenance.proto()
    );
    let cmds_a = process.take_datanode_commands("dn-a");
    let cmds_b = process.take_datanode_commands("dn-b");
    assert!(
        cmds_a
            .iter()
            .chain(cmds_b.iter())
            .any(|c| matches!(c, DatanodeCommand::Transfer { block, target } if *block == bid && target == "dn-c")),
        "must replicate up to min_maintenance_replication before entering IN_MAINTENANCE"
    );

    // Once dn-c receives the copy, dn-b transitions to IN_MAINTENANCE.
    process
        .full_report("dn-c", "stor-dn-c", &[(bid, 64, stamp)])
        .unwrap();
    process.redundancy_tick();
    assert_eq!(
        process.admin_state("dn-b"),
        AdminState::InMaintenance.proto()
    );

    let _ = fs::remove_dir_all(&root);
}
