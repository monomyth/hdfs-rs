//! End-to-end replication and decommission against a running NameNode and DataNodes.

use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::thread;
use std::time::{Duration, Instant};

use hdfs_datanode::{client_read_block, client_write_block, TransferNode};
use hdfs_journalnode::{Epoch, JournalFormat, Quorum};
use hdfs_proto::vendor::hadoop::common::{
    RequestHeaderProto, RpcRequestHeaderProto, RpcResponseHeaderProto,
};
use hdfs_proto::vendor::hadoop::hdfs::{
    AddBlockRequestProto, AddBlockResponseProto, CompleteRequestProto, CompleteResponseProto,
    CreateRequestProto, CreateResponseProto, ExtendedBlockProto, FsPermissionProto,
    GetBlockLocationsRequestProto, GetBlockLocationsResponseProto, GetDatanodeReportRequestProto,
    GetDatanodeReportResponseProto, RefreshNodesRequestProto, SetReplicationRequestProto,
    SetReplicationResponseProto, VersionRequestProto, VersionResponseProto,
};
use prost::Message;

use crate::client::ClientNamesystem;
use crate::fsimage;
use crate::md5::{hex, Md5};
use crate::namespace::Namespace;

#[test]
fn replication_and_decommission_end_to_end() {
    let bin_nn = workspace_bin("hdfs-namenode");
    let bin_dn = workspace_bin("hdfs-datanode");
    assert!(bin_nn.is_file(), "missing {}", bin_nn.display());
    assert!(bin_dn.is_file(), "missing {}", bin_dn.display());

    let root = std::env::temp_dir().join(format!(
        "hdfs-repl-{}-{}",
        std::process::id(),
        Instant::now().elapsed().as_nanos()
    ));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let nn_rpc = free_port();
    let nn_http = free_port();
    let exclude = root.join("exclude");
    fs::write(&exclude, "").unwrap();

    let journal = root.join("jn").join("repljn");
    fs::create_dir_all(journal.parent().unwrap()).unwrap();
    let format = JournalFormat::hadoop_3_5(671_032_139, "CID-repl");
    {
        let parent = root.join("jn");
        let quorum = Quorum::open(&[parent], "repljn", &format).unwrap();
        quorum.new_epoch(Epoch::new(1), "repljn").unwrap();
    }
    let name = write_name(&root.join("name"), 671_032_139);
    let nn_site = root.join("nn-site.xml");
    fs::write(
        &nn_site,
        format!(
            "<?xml version='1.0'?><configuration>\
            <property><name>dfs.namenode.name.dir</name><value>{}</value></property>\
            <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:{nn_rpc}</value></property>\
            <property><name>dfs.namenode.http-address</name><value>127.0.0.1:{nn_http}</value></property>\
            <property><name>dfs.heartbeat.interval</name><value>1</value></property>\
            <property><name>dfs.namenode.heartbeat.recheck-interval</name><value>1000</value></property>\
            <property><name>dfs.namenode.reconstruction.pending.timeout-sec</name><value>5</value></property>\
            <property><name>dfs.hosts.exclude</name><value>{}</value></property>\
            </configuration>",
            name.display(),
            exclude.display()
        ),
    )
    .unwrap();
    let mut namenode = Command::new(&bin_nn)
        .args([
            "--allow-xml",
            "--no-drop-in",
            "--hdfs-site",
            nn_site.to_str().unwrap(),
            "--journal",
            journal.to_str().unwrap(),
        ])
        .env("HADOOP_USER_NAME", "hdfs")
        .env("RUST_LOG", "info,hdfs_namenode::blockmap=debug")
        .stdout(fs::File::create(root.join("nn.log")).unwrap())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let _kill_nn = KillOnDrop(&mut namenode);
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

    let mut nodes = Vec::new();
    let mut children = Vec::new();
    for index in 0..4 {
        let xfer = free_port();
        let ipc = free_port();
        let http = free_port();
        let uuid = format!("dn-repl-{index}");
        let dir = root.join(format!("dn{index}"));
        fs::create_dir_all(&dir).unwrap();
        let site = root.join(format!("dn{index}-site.xml"));
        fs::write(
            &site,
            format!(
                "<?xml version='1.0'?><configuration>\
                <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:{nn_rpc}</value></property>\
                <property><name>dfs.datanode.data.dir</name><value>{}</value></property>\
                <property><name>dfs.datanode.address</name><value>127.0.0.1:{xfer}</value></property>\
                <property><name>dfs.datanode.ipc.address</name><value>127.0.0.1:{ipc}</value></property>\
                <property><name>dfs.datanode.http.address</name><value>127.0.0.1:{http}</value></property>\
                <property><name>dfs.datanode.hostname</name><value>{uuid}</value></property>\
                <property><name>dfs.heartbeat.interval</name><value>1</value></property>\
                <property><name>dfs.blockreport.intervalMsec</name><value>2000</value></property>\
                </configuration>",
                dir.display()
            ),
        )
        .unwrap();
        let child = Command::new(&bin_dn)
            .args([
                "--allow-xml",
                "--no-drop-in",
                "--hdfs-site",
                site.to_str().unwrap(),
            ])
            .env("HADOOP_USER_NAME", "hdfs")
            .env("USER", "hdfs")
            .env("HDFS_RS_DATANODE_UUID", &uuid)
            .stdout(fs::File::create(root.join(format!("dn{index}.log"))).unwrap())
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap();
        wait_port(xfer, Duration::from_secs(15));
        nodes.push((uuid, dir, transfer(xfer, ipc, http)));
        children.push(child);
    }
    thread::sleep(Duration::from_secs(3));

    let pool = version_pool(&mut rpc);
    let payload = b"replication-bytes";
    let (block_id, stamp, targets) = open_file(&mut rpc, "/repl/file", "writer", 2);
    assert_eq!(targets.len(), 2, "replication 2 needs two targets");
    let pipeline: Vec<TransferNode> = targets
        .iter()
        .map(|uuid| {
            nodes
                .iter()
                .find(|(id, _, _)| id == uuid)
                .unwrap()
                .2
                .clone()
        })
        .collect();
    client_write_block("writer", &pool, block_id, stamp, 512, &pipeline, payload).unwrap();
    complete(
        &mut rpc,
        "/repl/file",
        "writer",
        block_id,
        stamp,
        payload.len() as u64,
    );
    wait_locations(&mut rpc, "/repl/file", 2);

    let victim = targets[0].clone();
    let victim_index = nodes.iter().position(|(id, _, _)| id == &victim).unwrap();
    children[victim_index].kill().unwrap();
    let _ = children[victim_index].wait();

    let deadline = Instant::now() + Duration::from_secs(90);
    let mut restored = false;
    while Instant::now() < deadline {
        let log = fs::read_to_string(root.join("nn.log")).unwrap_or_default();
        let live_files = nodes
            .iter()
            .filter(|(id, dir, _)| id != &victim && has_block_file(dir, block_id))
            .count();
        if log.contains("datanode dead") && log.contains("DNA_TRANSFER queued") && live_files >= 2 {
            restored = true;
            break;
        }
        thread::sleep(Duration::from_millis(500));
    }
    let log = fs::read_to_string(root.join("nn.log")).unwrap_or_default();
    assert!(
        restored,
        "replication was not restored after the DataNode died; dead={} transfer={} locations={:?} log={}",
        log.contains("datanode dead"),
        log.contains("DNA_TRANSFER queued"),
        locations(&mut rpc, "/repl/file"),
        log.lines().rev().take(12).collect::<Vec<_>>().join(" | ")
    );
    let survivor = nodes
        .iter()
        .find(|(id, dir, _)| id != &victim && has_block_file(dir, block_id))
        .expect("a surviving replica");
    let bytes = client_read_block(
        "reader",
        &pool,
        block_id,
        stamp,
        std::slice::from_ref(&survivor.2),
        0,
        payload.len() as u64,
    )
    .unwrap();
    assert_eq!(bytes, payload);

    let set = call(
        &mut rpc,
        50,
        "setReplication",
        &SetReplicationRequestProto {
            src: "/repl/file".into(),
            replication: 1,
        }
        .encode_to_vec(),
    );
    assert!(set.0.is_none(), "setReplication: {}", set.1);
    assert!(
        SetReplicationResponseProto::decode(set.2.as_slice())
            .unwrap()
            .result
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut trimmed = false;
    while Instant::now() < deadline {
        let holders = on_disk(&nodes, block_id)
            .into_iter()
            .filter(|uuid| uuid != &victim)
            .collect::<Vec<_>>();
        let log = fs::read_to_string(root.join("nn.log")).unwrap_or_default();
        if holders.len() == 1 && log.contains("DNA_INVALIDATE queued") {
            trimmed = true;
            break;
        }
        thread::sleep(Duration::from_millis(500));
    }
    assert!(trimmed, "excess replica was not invalidated");

    let stray_id = 1_073_741_999_u64;
    let stray = nodes.iter().find(|(id, _, _)| id != &victim).unwrap();
    // The first full report already happened at registration. Writing a block
    // the namespace does not own makes the DataNode report it, and the
    // NameNode invalidates it.
    client_write_block(
        "stray",
        &pool,
        stray_id,
        1001,
        512,
        std::slice::from_ref(&stray.2),
        b"stray-bytes",
    )
    .unwrap();
    assert!(
        has_block_file(&stray.1, stray_id),
        "stray block was not written"
    );
    let storage = storage_uuid_from_dir(&stray.1, &stray.0);
    let mut reported = vec![0, 0];
    if has_block_file(&stray.1, block_id) {
        reported[0] += 1;
        reported.extend([block_id, payload.len() as u64, stamp]);
    }
    reported[0] += 1;
    reported.extend([stray_id, 11, 1001]);
    let report = call_dn(
        &mut rpc,
        60,
        "blockReport",
        &hdfs_proto::vendor::hadoop::hdfs::datanode::BlockReportRequestProto {
            registration: hdfs_proto::vendor::hadoop::hdfs::datanode::DatanodeRegistrationProto {
                datanode_id: hdfs_proto::vendor::hadoop::hdfs::DatanodeIdProto {
                    ip_addr: "127.0.0.1".into(),
                    host_name: stray.0.clone(),
                    datanode_uuid: stray.0.clone(),
                    xfer_port: stray.2.xfer_port,
                    info_port: stray.2.info_port,
                    info_secure_port: Some(0),
                    ipc_port: stray.2.ipc_port,
                },
                storage_info: hdfs_proto::vendor::hadoop::hdfs::StorageInfoProto {
                    layout_version: (-57i32) as u32,
                    namespce_id: 0,
                    cluster_id: String::new(),
                    c_time: 0,
                },
                keys: hdfs_proto::vendor::hadoop::hdfs::ExportedBlockKeysProto {
                    is_block_token_enabled: false,
                    key_update_interval: 0,
                    token_life_time: 0,
                    current_key: hdfs_proto::vendor::hadoop::hdfs::BlockKeyProto {
                        key_id: 0,
                        expiry_date: 0,
                        key_bytes: None,
                    },
                    all_keys: Vec::new(),
                },
                software_version: "3.5.0".into(),
            },
            block_pool_id: pool.clone(),
            reports: vec![
                hdfs_proto::vendor::hadoop::hdfs::datanode::StorageBlockReportProto {
                    storage: hdfs_proto::vendor::hadoop::hdfs::DatanodeStorageProto {
                        storage_uuid: storage.clone(),
                        state: None,
                        storage_type: None,
                    },
                    blocks: reported.clone(),
                    number_of_blocks: None,
                    blocks_buffers: Vec::new(),
                },
            ],
            context: None,
        }
        .encode_to_vec(),
    );
    assert!(report.0.is_none(), "blockReport: {}", report.1);
    let again = call_dn(
        &mut rpc,
        61,
        "blockReport",
        &hdfs_proto::vendor::hadoop::hdfs::datanode::BlockReportRequestProto {
            registration: hdfs_proto::vendor::hadoop::hdfs::datanode::DatanodeRegistrationProto {
                datanode_id: hdfs_proto::vendor::hadoop::hdfs::DatanodeIdProto {
                    ip_addr: "127.0.0.1".into(),
                    host_name: stray.0.clone(),
                    datanode_uuid: stray.0.clone(),
                    xfer_port: stray.2.xfer_port,
                    info_port: stray.2.info_port,
                    info_secure_port: Some(0),
                    ipc_port: stray.2.ipc_port,
                },
                storage_info: hdfs_proto::vendor::hadoop::hdfs::StorageInfoProto {
                    layout_version: (-57i32) as u32,
                    namespce_id: 0,
                    cluster_id: String::new(),
                    c_time: 0,
                },
                keys: hdfs_proto::vendor::hadoop::hdfs::ExportedBlockKeysProto {
                    is_block_token_enabled: false,
                    key_update_interval: 0,
                    token_life_time: 0,
                    current_key: hdfs_proto::vendor::hadoop::hdfs::BlockKeyProto {
                        key_id: 0,
                        expiry_date: 0,
                        key_bytes: None,
                    },
                    all_keys: Vec::new(),
                },
                software_version: "3.5.0".into(),
            },
            block_pool_id: pool.clone(),
            reports: vec![
                hdfs_proto::vendor::hadoop::hdfs::datanode::StorageBlockReportProto {
                    storage: hdfs_proto::vendor::hadoop::hdfs::DatanodeStorageProto {
                        storage_uuid: storage.clone(),
                        state: None,
                        storage_type: None,
                    },
                    blocks: reported.clone(),
                    number_of_blocks: None,
                    blocks_buffers: Vec::new(),
                },
            ],
            context: None,
        }
        .encode_to_vec(),
    );
    assert!(again.0.is_none(), "second blockReport: {}", again.1);
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut stray_gone = false;
    while Instant::now() < deadline {
        if !has_block_file(&stray.1, stray_id) {
            stray_gone = true;
            break;
        }
        thread::sleep(Duration::from_millis(400));
    }
    let log = fs::read_to_string(root.join("nn.log")).unwrap_or_default();
    assert!(
        stray_gone,
        "stray block was not invalidated; queued={} log={}",
        log.contains(&format!("DNA_INVALIDATE queued block_id={stray_id}")),
        log.lines().rev().take(8).collect::<Vec<_>>().join(" | ")
    );

    // Put the factor back to 2 so decommission has a spare node to copy onto.
    let set = call(
        &mut rpc,
        51,
        "setReplication",
        &SetReplicationRequestProto {
            src: "/repl/file".into(),
            replication: 2,
        }
        .encode_to_vec(),
    );
    assert!(set.0.is_none(), "setReplication up: {}", set.1);
    wait_locations(&mut rpc, "/repl/file", 2);
    let holders = locations(&mut rpc, "/repl/file");
    let decom = holders
        .iter()
        .find(|uuid| *uuid != &victim)
        .cloned()
        .expect("a live holder");
    // Hostname match, with a comment and a second token on the line.
    fs::write(&exclude, format!("{decom} spare # hostname\n")).unwrap();
    let refresh = call(
        &mut rpc,
        52,
        "refreshNodes",
        &RefreshNodesRequestProto {}.encode_to_vec(),
    );
    assert!(refresh.0.is_none(), "refreshNodes: {}", refresh.1);
    assert_eq!(admin_state(&mut rpc, &decom), 1, "DECOMMISSION_INPROGRESS");
    let deadline = Instant::now() + Duration::from_secs(40);
    let mut done = false;
    while Instant::now() < deadline {
        if admin_state(&mut rpc, &decom) == 2 {
            let locs = locations(&mut rpc, "/repl/file");
            if locs
                .iter()
                .filter(|uuid| *uuid != &decom && *uuid != &victim)
                .count()
                >= 2
                || locs.iter().any(|uuid| uuid != &decom && uuid != &victim)
            {
                done = true;
                break;
            }
        }
        thread::sleep(Duration::from_millis(500));
    }
    assert!(done, "decommission did not finish");
    let reader = nodes
        .iter()
        .find(|(id, dir, _)| id != &decom && id != &victim && has_block_file(dir, block_id))
        .expect("replica off the decommissioned node");
    let bytes = client_read_block(
        "reader",
        &pool,
        block_id,
        stamp,
        std::slice::from_ref(&reader.2),
        0,
        payload.len() as u64,
    )
    .unwrap();
    assert_eq!(bytes, payload);

    fs::write(&exclude, "").unwrap();
    let refresh = call(
        &mut rpc,
        53,
        "refreshNodes",
        &RefreshNodesRequestProto {}.encode_to_vec(),
    );
    assert!(refresh.0.is_none(), "recommission: {}", refresh.1);
    assert_eq!(
        admin_state(&mut rpc, &decom),
        0,
        "NORMAL after recommission"
    );

    let log = fs::read_to_string(root.join("nn.log")).unwrap_or_default();
    let dead = log.matches("datanode dead").count();
    let transfers = log.matches("DNA_TRANSFER queued").count();
    let invalidates = log.matches("DNA_INVALIDATE queued").count();
    println!("replication dead={dead} transfer={transfers} invalidate={invalidates}");
    assert!(dead >= 1 && transfers >= 1 && invalidates >= 1);

    for child in &mut children {
        let _ = child.kill();
        let _ = child.wait();
    }
}

fn open_file(
    rpc: &mut TcpStream,
    path: &str,
    client: &str,
    replication: u32,
) -> (u64, u64, Vec<String>) {
    let created = call(
        rpc,
        30,
        "create",
        &CreateRequestProto {
            src: path.into(),
            masked: FsPermissionProto { perm: 0o644 },
            client_name: client.into(),
            create_flag: 1,
            create_parent: true,
            replication,
            block_size: 134_217_728,
            crypto_protocol_version: Vec::new(),
            unmasked: None,
            ec_policy_name: None,
            storage_policy: None,
        }
        .encode_to_vec(),
    );
    assert!(created.0.is_none(), "create {path}: {}", created.1);
    let _ = CreateResponseProto::decode(created.2.as_slice()).unwrap();
    let added = call(
        rpc,
        31,
        "addBlock",
        &AddBlockRequestProto {
            src: path.into(),
            client_name: client.into(),
            previous: None,
            exclude_nodes: Vec::new(),
            file_id: None,
            favored_nodes: Vec::new(),
            flags: Vec::new(),
        }
        .encode_to_vec(),
    );
    assert!(added.0.is_none(), "addBlock {path}: {}", added.1);
    let response = AddBlockResponseProto::decode(added.2.as_slice()).unwrap();
    let targets = response
        .block
        .locs
        .iter()
        .map(|loc| loc.id.datanode_uuid.clone())
        .collect();
    (
        response.block.b.block_id,
        response.block.b.generation_stamp,
        targets,
    )
}

fn complete(rpc: &mut TcpStream, path: &str, client: &str, block: u64, stamp: u64, len: u64) {
    let done = call(
        rpc,
        32,
        "complete",
        &CompleteRequestProto {
            src: path.into(),
            client_name: client.into(),
            last: Some(ExtendedBlockProto {
                pool_id: String::new(),
                block_id: block,
                generation_stamp: stamp,
                num_bytes: Some(len),
            }),
            file_id: None,
        }
        .encode_to_vec(),
    );
    assert!(done.0.is_none(), "complete {path}: {}", done.1);
    let response = CompleteResponseProto::decode(done.2.as_slice()).unwrap();
    assert!(response.result, "complete stayed open");
}

fn locations(rpc: &mut TcpStream, path: &str) -> Vec<String> {
    let response = call(
        rpc,
        33,
        "getBlockLocations",
        &GetBlockLocationsRequestProto {
            src: path.into(),
            offset: 0,
            length: 134_217_728,
        }
        .encode_to_vec(),
    );
    if response.0.is_some() {
        return Vec::new();
    }
    let parsed = GetBlockLocationsResponseProto::decode(response.2.as_slice()).unwrap();
    parsed
        .locations
        .map(|located| {
            located
                .blocks
                .first()
                .map(|block| {
                    block
                        .locs
                        .iter()
                        .map(|loc| loc.id.datanode_uuid.clone())
                        .collect()
                })
                .unwrap_or_default()
        })
        .unwrap_or_default()
}

fn wait_locations(rpc: &mut TcpStream, path: &str, want: usize) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if locations(rpc, path).len() >= want {
            return;
        }
        thread::sleep(Duration::from_millis(200));
    }
    panic!("{path} never reached {want} locations");
}

fn admin_state(rpc: &mut TcpStream, uuid: &str) -> i32 {
    let response = call(
        rpc,
        34,
        "getDatanodeReport",
        &GetDatanodeReportRequestProto { r#type: 1 }.encode_to_vec(),
    );
    assert!(response.0.is_none(), "getDatanodeReport: {}", response.1);
    let report = GetDatanodeReportResponseProto::decode(response.2.as_slice()).unwrap();
    report
        .di
        .iter()
        .find(|info| info.id.datanode_uuid == uuid)
        .and_then(|info| info.admin_state)
        .unwrap_or(-1)
}

fn on_disk(nodes: &[(String, PathBuf, TransferNode)], block_id: u64) -> Vec<String> {
    nodes
        .iter()
        .filter(|(_, dir, _)| has_block_file(dir, block_id))
        .map(|(id, _, _)| id.clone())
        .collect()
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

fn version_pool(rpc: &mut TcpStream) -> String {
    let response = call(
        rpc,
        2,
        "versionRequest",
        &VersionRequestProto {}.encode_to_vec(),
    );
    assert!(response.0.is_none(), "{}", response.1);
    VersionResponseProto::decode(response.2.as_slice())
        .unwrap()
        .info
        .block_pool_id
}

fn write_name(dir: &Path, namespace_id: i32) -> PathBuf {
    let current = dir.join("current");
    fs::create_dir_all(&current).unwrap();
    fs::write(
        current.join("VERSION"),
        format!(
            "namespaceID={namespace_id}\nclusterID=CID-repl\ncTime=1797886878179\nlayoutVersion=-67\nblockpoolID=BP-{namespace_id}-127.0.0.1-1797886878179\nstorageType=NAME_NODE\n"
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

fn transfer(xfer: u16, ipc: u16, http: u16) -> TransferNode {
    TransferNode {
        ip: "127.0.0.1".into(),
        host: "127.0.0.1".into(),
        uuid: String::new(),
        xfer_port: u32::from(xfer),
        info_port: u32::from(http),
        ipc_port: u32::from(ipc),
    }
}

fn call_dn(
    stream: &mut TcpStream,
    id: i32,
    method: &str,
    body: &[u8],
) -> (Option<String>, String, Vec<u8>) {
    call_protocol(
        stream,
        id,
        method,
        body,
        "org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol",
    )
}

fn call(
    stream: &mut TcpStream,
    id: i32,
    method: &str,
    body: &[u8],
) -> (Option<String>, String, Vec<u8>) {
    call_protocol(
        stream,
        id,
        method,
        body,
        "org.apache.hadoop.hdfs.protocol.ClientProtocol",
    )
}

fn call_protocol(
    stream: &mut TcpStream,
    id: i32,
    method: &str,
    body: &[u8],
    protocol: &str,
) -> (Option<String>, String, Vec<u8>) {
    let mut frame = Vec::new();
    RpcRequestHeaderProto {
        rpc_kind: None,
        rpc_op: None,
        call_id: id,
        client_id: vec![1; 16],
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
    write_delimited(&mut frame, body);
    let total = u32::try_from(frame.len()).unwrap();
    stream.write_all(&total.to_be_bytes()).unwrap();
    stream.write_all(&frame).unwrap();
    stream.flush().unwrap();
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).unwrap();
    let n = u32::from_be_bytes(len_buf) as usize;
    let mut reply = vec![0u8; n];
    stream.read_exact(&mut reply).unwrap();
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

fn varint(data: &[u8]) -> (usize, usize) {
    let mut value = 0usize;
    for (index, byte) in data.iter().enumerate() {
        value |= usize::from(byte & 0x7f) << (index * 7);
        if byte & 0x80 == 0 {
            return (value, index + 1);
        }
    }
    (0, 0)
}

#[test]
fn reload_keeps_replication_and_leaves_an_open_block_incomplete() {
    let mut namespace = Namespace::fresh(7);
    namespace
        .add_file(crate::namespace::NewFile {
            inode_id: 16_386,
            path: "/closed".into(),
            replication: 3,
            mtime: 1,
            atime: 1,
            block_size: 128,
            blocks: vec![crate::namespace::BlockMeta {
                id: 1_073_741_825,
                num_bytes: 4,
                gen_stamp: 1001,
            }],
            user: "hdfs".into(),
            group: "supergroup".into(),
            mode: 0o644,
            client_name: String::new(),
            client_machine: String::new(),
            overwrite: false,
            storage_policy: 0,
            ec_policy_id: 0,
            under_construction: false,
        })
        .unwrap();
    namespace
        .add_file(crate::namespace::NewFile {
            inode_id: 16_387,
            path: "/open".into(),
            replication: 2,
            mtime: 1,
            atime: 1,
            block_size: 128,
            blocks: vec![crate::namespace::BlockMeta {
                id: 1_073_741_826,
                num_bytes: 0,
                gen_stamp: 1002,
            }],
            user: "hdfs".into(),
            group: "supergroup".into(),
            mode: 0o644,
            client_name: "writer".into(),
            client_machine: "127.0.0.1".into(),
            overwrite: false,
            storage_policy: 0,
            ec_policy_id: 0,
            under_construction: true,
        })
        .unwrap();
    let root = std::env::temp_dir().join(format!("hdfs-reload-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    let current = root.join("current");
    fs::create_dir_all(&current).unwrap();
    fs::write(
        current.join("VERSION"),
        "namespaceID=7\nclusterID=CID-reload\ncTime=1\nlayoutVersion=-67\nblockpoolID=BP-7\nstorageType=NAME_NODE\n",
    )
    .unwrap();
    let image = current.join("fsimage_0000000000000000000");
    let mut file = fs::File::create(&image).unwrap();
    crate::fsimage::write_image(&namespace, &mut file).unwrap();
    drop(file);
    let bytes = fs::read(&image).unwrap();
    let mut digest = crate::md5::Md5::new();
    digest.update(&bytes);
    fs::write(
        current.join("fsimage_0000000000000000000.md5"),
        format!(
            "{} *fsimage_0000000000000000000\n",
            crate::md5::hex(&digest.finish())
        ),
    )
    .unwrap();

    let mut process = crate::process::NameNodeProcess::load(&root, &[]).unwrap();
    process.become_active(1).unwrap();
    assert_eq!(process_block_replication(&process, 1_073_741_825), Some(3));
    assert_eq!(process_block_complete(&process, 1_073_741_825), Some(true));
    assert_eq!(process_block_replication(&process, 1_073_741_826), Some(2));
    assert_eq!(process_block_complete(&process, 1_073_741_826), Some(false));

    process.register("dn-a");
    process.register("dn-b");
    process.register("dn-c");
    process
        .full_report("dn-a", "s", &[(1_073_741_825, 4, 1001)])
        .unwrap();
    process
        .full_report("dn-b", "s", &[(1_073_741_825, 4, 1001)])
        .unwrap();
    process
        .full_report("dn-c", "s", &[(1_073_741_825, 4, 1001)])
        .unwrap();
    process.redundancy_tick();
    for uuid in ["dn-a", "dn-b", "dn-c"] {
        let commands = process.take_datanode_commands(uuid);
        assert!(
            commands.iter().all(|command| !matches!(
                command,
                crate::blockmap::DatanodeCommand::Invalidate { .. }
            )),
            "{uuid} invalidated a replication-3 block: {commands:?}"
        );
    }
    assert_eq!(process_block_replication(&process, 1_073_741_825), Some(3));
}

#[test]
fn a_later_full_report_invalidates_an_unknown_block() {
    let mut ns = ClientNamesystem::with_leases(1, 60_000, 3_600_000);
    ns.register_datanode("dn-a", 1_000, 0, 1_000);
    ns.block_report("dn-a", "stor", &[(99, 4, 1001)]).unwrap();
    let first = ns.take_datanode_commands("dn-a");
    assert!(
        first.is_empty(),
        "the first report must not invalidate an unknown block: {first:?}"
    );
    ns.block_report("dn-a", "stor", &[(99, 4, 1001)]).unwrap();
    let second = ns.take_datanode_commands("dn-a");
    assert!(
        second.iter().any(|command| matches!(
            command,
            crate::blockmap::DatanodeCommand::Invalidate {
                block: 99,
                bytes: 4,
                stamp: 1001
            }
        )),
        "a later report must invalidate the unknown block: {second:?}"
    );
}

#[test]
fn refresh_nodes_matches_hostname_and_ip_and_standby_refuses() {
    let mut process = crate::process::NameNodeProcess::new();
    process.become_active(1).unwrap();
    process.register_addr("dn-a", "127.0.0.2", "host-a", 1000);
    process.register_addr("dn-b", "127.0.0.3", "host-b", 1001);
    process.refresh_nodes(&["host-a".into()]).unwrap();
    assert_eq!(process.admin_state("dn-a"), 1);
    assert_eq!(process.admin_state("dn-b"), 0);
    process.refresh_nodes(&["127.0.0.3".into()]).unwrap();
    assert_eq!(process.admin_state("dn-a"), 0);
    assert_eq!(process.admin_state("dn-b"), 1);
    process.become_standby();
    let err = process.refresh_nodes(&["host-a".into()]).unwrap_err();
    assert!(err.to_string().contains("standby"), "{err}");
}

#[test]
fn exclude_file_strips_comments_and_rejects_an_unreadable_file() {
    let root = std::env::temp_dir().join(format!("hdfs-exclude-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let path = root.join("exclude");
    fs::write(&path, "host-a other # comment\n# whole line\nhost-b\n").unwrap();
    let mut process = crate::process::NameNodeProcess::new();
    process.set_exclude_file(path.clone());
    assert_eq!(
        process.exclude_hosts().unwrap(),
        vec![
            "host-a".to_string(),
            "other".to_string(),
            "host-b".to_string()
        ]
    );
    fs::remove_file(&path).unwrap();
    assert!(process.exclude_hosts().is_err());
}

fn process_block_replication(process: &crate::process::NameNodeProcess, block: u64) -> Option<u32> {
    process.block_replication(block)
}

fn process_block_complete(process: &crate::process::NameNodeProcess, block: u64) -> Option<bool> {
    process.block_complete(block)
}

struct KillOnDrop<'a>(&'a mut Child);

impl Drop for KillOnDrop<'_> {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn has_block_file(dn_dir: &Path, block_id: u64) -> bool {
    fn find_file(dir: &Path, target: &str) -> bool {
        let Ok(entries) = fs::read_dir(dir) else {
            return false;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if find_file(&path, target) {
                    return true;
                }
            } else if path.file_name().and_then(|n| n.to_str()) == Some(target) {
                return true;
            }
        }
        false
    }
    let java_name = format!("blk_{block_id}");
    if find_file(&dn_dir.join("current"), &java_name) {
        return true;
    }
    dn_dir.join("blocks").join(block_id.to_string()).is_file()
}

fn storage_uuid_from_dir(dn_dir: &Path, fallback_uuid: &str) -> String {
    if let Ok(text) = fs::read_to_string(dn_dir.join("current").join("VERSION")) {
        if let Some(id) = text
            .lines()
            .find_map(|line| line.strip_prefix("storageID="))
            .map(str::trim)
            .filter(|id| !id.is_empty())
        {
            return id.to_string();
        }
    }
    fs::read_to_string(dn_dir.join("dnid"))
        .ok()
        .and_then(|text| text.lines().nth(1).map(|line| line.trim().to_string()))
        .filter(|id| !id.is_empty())
        .unwrap_or_else(|| format!("ds-{fallback_uuid}"))
}
