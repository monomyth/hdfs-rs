//! End-to-end lease and block recovery against a running NameNode and DataNode.

use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::thread;
use std::time::{Duration, Instant};

use hdfs_datanode::{client_read_block, client_write_block, TransferNode};
use hdfs_journalnode::{read_frames, Epoch, JournalFormat, Quorum};
use hdfs_proto::vendor::hadoop::common::{
    RequestHeaderProto, RpcRequestHeaderProto, RpcResponseHeaderProto,
};
use hdfs_proto::vendor::hadoop::hdfs::{
    AddBlockRequestProto, AddBlockResponseProto, CreateRequestProto, CreateResponseProto,
    FsPermissionProto, GetFileInfoRequestProto, GetFileInfoResponseProto, RecoverLeaseRequestProto,
    RecoverLeaseResponseProto, VersionRequestProto, VersionResponseProto,
};
use prost::Message;

use crate::client::ClientNamesystem;
use crate::fsimage;
use crate::md5::{hex, Md5};
use crate::namespace::Namespace;

const DN_UUID: &str = "dn-lease-1";

#[test]
fn block_recovery_commits_and_replays() {
    let mut ns = ClientNamesystem::with_leases(1, 1_000, 5_000);
    ns.register_datanode(DN_UUID, 1_000_000_000, 0, 1_000_000_000);
    ns.mkdirs("/lease", 0o755).unwrap();
    ns.create("/lease/open", "writer", "127.0.0.1", 1, 0o644)
        .unwrap();
    let (block, targets) = ns.add_block("/lease/open", "writer", None, &[]).unwrap();
    assert_eq!(targets, vec![DN_UUID.to_string()]);
    let (closed, started) = ns.recover_lease("/lease/open", "other").unwrap();
    assert!(!closed, "a located block stays open until commit");
    assert!(started
        .iter()
        .any(|edit| matches!(edit, crate::client::LeaseEdit::GenStamp(_))));
    assert!(started.iter().any(|edit| matches!(
        edit,
        crate::client::LeaseEdit::Reassign { new_holder, .. } if new_holder == "other"
    )));
    let queued = ns.take_block_recoveries(DN_UUID);
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].block_id, block.id);
    assert!(queued[0].new_stamp > queued[0].old_stamp);
    let committed = ns
        .commit_block_synchronization(
            block.id,
            queued[0].new_stamp,
            11,
            true,
            false,
            &targets,
            &["s1".into()],
        )
        .unwrap();
    assert!(committed
        .iter()
        .any(|edit| matches!(edit, crate::client::LeaseEdit::UpdateBlocks { .. })));
    assert!(committed
        .iter()
        .any(|edit| matches!(edit, crate::client::LeaseEdit::Close { .. })));
    let info = ns.get_file_info("/lease/open").unwrap().unwrap();
    assert!(!info.under_construction);
    assert_eq!(info.len, 11);
    let _ = (started, committed);
}

#[test]
fn a_timed_out_recovery_rotates_to_the_other_live_primary() {
    let mut ns = ClientNamesystem::with_leases(2, 60_000, 3_600_000);
    ns.set_recovery_timeout_ms(1_000);
    ns.register_datanode("dn-a", 1_000, 0, 1_000);
    ns.register_datanode("dn-b", 1_000, 0, 1_000);
    ns.advance_ms(10);
    ns.datanode_heartbeat("dn-b");
    ns.advance_ms(10);
    ns.datanode_heartbeat("dn-a");
    ns.mkdirs("/lease", 0o755).unwrap();
    ns.create("/lease/open", "writer", "127.0.0.1", 2, 0o644)
        .unwrap();
    let (block, targets) = ns.add_block("/lease/open", "writer", None, &[]).unwrap();
    assert_eq!(targets.len(), 2);
    assert!(!ns.recover_lease("/lease/open", "other").unwrap().0);
    let first = ns.take_block_recoveries("dn-a");
    assert_eq!(first.len(), 1, "the newer heartbeat is the first primary");
    assert!(ns.take_block_recoveries("dn-b").is_empty());
    assert_eq!(first[0].locations.len(), 2);
    assert!(first[0].locations.iter().any(|uuid| uuid == "dn-a"));
    assert!(first[0].locations.iter().any(|uuid| uuid == "dn-b"));
    ns.advance_ms(1_001);
    assert!(!ns.recover_lease("/lease/open", "other").unwrap().0);
    assert!(
        ns.take_block_recoveries("dn-a").is_empty(),
        "dn-a was already tried"
    );
    let second = ns.take_block_recoveries("dn-b");
    assert_eq!(second.len(), 1);
    assert_ne!(second[0].new_stamp, first[0].new_stamp);
    assert_eq!(second[0].locations.len(), 2);
    let committed = ns
        .commit_block_synchronization(
            block.id,
            second[0].new_stamp,
            8,
            true,
            false,
            &targets,
            &["sa".into(), "sb".into()],
        )
        .unwrap();
    assert!(committed
        .iter()
        .any(|edit| matches!(edit, crate::client::LeaseEdit::UpdateBlocks { .. })));
    let info = ns.get_file_info("/lease/open").unwrap().unwrap();
    assert!(!info.under_construction);
    assert_eq!(info.len, 8);
}

#[test]
fn deleting_the_named_block_still_logs_update_blocks() {
    let mut ns = ClientNamesystem::with_leases(1, 60_000, 3_600_000);
    ns.register_datanode("dn-a", 1_000, 0, 1_000);
    ns.advance_ms(1);
    ns.datanode_heartbeat("dn-a");
    ns.mkdirs("/lease", 0o755).unwrap();
    ns.create("/lease/drop", "writer", "127.0.0.1", 1, 0o644)
        .unwrap();
    let (block, _) = ns.add_block("/lease/drop", "writer", None, &[]).unwrap();
    let _ = ns.recover_lease("/lease/drop", "other").unwrap();
    let queued = ns.take_block_recoveries("dn-a");
    let edits = ns
        .commit_block_synchronization(
            block.id,
            queued[0].new_stamp,
            0,
            false,
            true,
            &["dn-a".into()],
            &["stor".into()],
        )
        .unwrap();
    assert!(edits.iter().any(|edit| matches!(
        edit,
        crate::client::LeaseEdit::UpdateBlocks { blocks, .. } if blocks.is_empty()
    )));
    assert!(edits
        .iter()
        .all(|edit| !matches!(edit, crate::client::LeaseEdit::Close { .. })));
    let info = ns.get_file_info("/lease/drop").unwrap().unwrap();
    assert!(info.under_construction);
    assert!(info.blocks.is_empty());
}

#[test]
fn lease_and_block_recovery_end_to_end() {
    let bin_nn = workspace_bin("hdfs-namenode");
    let bin_dn = workspace_bin("hdfs-datanode");
    assert!(bin_nn.is_file(), "missing {}", bin_nn.display());
    assert!(bin_dn.is_file(), "missing {}", bin_dn.display());

    let root = std::env::temp_dir().join(format!(
        "hdfs-lease-{}-{}",
        std::process::id(),
        Instant::now().elapsed().as_nanos()
    ));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    // Hold the sockets until the matching process is about to bind. Dropping
    // them at allocation time lets a parallel test steal the port while this
    // test is still formatting the journal or starting the NameNode.
    let mut nn_rpc_hold = HeldPort::bind();
    let mut nn_http_hold = HeldPort::bind();
    let mut dn_xfer_hold = HeldPort::bind();
    let mut dn_ipc_hold = HeldPort::bind();
    let mut dn_http_hold = HeldPort::bind();
    let nn_rpc = nn_rpc_hold.port;
    let nn_http = nn_http_hold.port;
    let dn_xfer = dn_xfer_hold.port;
    let dn_ipc = dn_ipc_hold.port;
    let dn_http = dn_http_hold.port;

    let journal = root.join("jn").join("leasejn");
    fs::create_dir_all(journal.parent().unwrap()).unwrap();
    let format = JournalFormat::hadoop_3_5(671_032_138, "CID-lease");
    {
        let parent = root.join("jn");
        let quorum = Quorum::open(&[parent], "leasejn", &format).unwrap();
        quorum.new_epoch(Epoch::new(1), "leasejn").unwrap();
    }
    let name = write_name(&root.join("name"), 671_032_138);
    let nn_site = root.join("nn-site.xml");
    fs::write(
        &nn_site,
        format!(
            "<?xml version='1.0'?><configuration>\
            <property><name>dfs.namenode.name.dir</name><value>{}</value></property>\
            <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:{nn_rpc}</value></property>\
            <property><name>dfs.namenode.http-address</name><value>127.0.0.1:{nn_http}</value></property>\
            <property><name>dfs.namenode.lease-hard-limit-sec</name><value>2</value></property>\
            </configuration>",
            name.display()
        ),
    )
    .unwrap();
    nn_rpc_hold.release();
    nn_http_hold.release();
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
        .env("RUST_LOG", "info")
        .stdout(fs::File::create(root.join("nn.log")).unwrap())
        .stderr(fs::File::create(root.join("nn.err")).unwrap())
        .spawn()
        .unwrap();
    let _kill_nn = KillOnDrop(&mut namenode);
    wait_port(
        nn_rpc,
        Duration::from_secs(15),
        &[root.join("nn.log"), root.join("nn.err")],
    );

    let mut rpc = TcpStream::connect(("127.0.0.1", nn_rpc)).unwrap();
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

    let dn_dir = root.join("dn");
    fs::create_dir_all(&dn_dir).unwrap();
    let dn_site = root.join("dn-site.xml");
    fs::write(
        &dn_site,
        format!(
            "<?xml version='1.0'?><configuration>\
            <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:{nn_rpc}</value></property>\
            <property><name>dfs.datanode.data.dir</name><value>{}</value></property>\
            <property><name>dfs.datanode.address</name><value>127.0.0.1:{dn_xfer}</value></property>\
            <property><name>dfs.datanode.ipc.address</name><value>127.0.0.1:{dn_ipc}</value></property>\
            <property><name>dfs.datanode.http.address</name><value>127.0.0.1:{dn_http}</value></property>\
            <property><name>dfs.datanode.hostname</name><value>127.0.0.1</value></property>\
            <property><name>dfs.heartbeat.interval</name><value>1</value></property>\
            </configuration>",
            dn_dir.display()
        ),
    )
    .unwrap();
    dn_xfer_hold.release();
    dn_ipc_hold.release();
    dn_http_hold.release();
    let mut datanode = Command::new(&bin_dn)
        .args([
            "--allow-xml",
            "--no-drop-in",
            "--hdfs-site",
            dn_site.to_str().unwrap(),
        ])
        .env("HADOOP_USER_NAME", "hdfs")
        .env("USER", "hdfs")
        .env("HDFS_RS_DATANODE_UUID", DN_UUID)
        .stdout(fs::File::create(root.join("dn.log")).unwrap())
        .stderr(fs::File::create(root.join("dn.err")).unwrap())
        .spawn()
        .unwrap();
    let _kill_dn = KillOnDrop(&mut datanode);
    wait_port(
        dn_xfer,
        Duration::from_secs(15),
        &[root.join("dn.log"), root.join("dn.err")],
    );
    thread::sleep(Duration::from_secs(2));

    let pool = version_pool(&mut rpc);
    let (block_id, stamp) = open_file(&mut rpc, "/lease/client", "writer");
    let payload = b"lease-bytes-ok";
    let node = transfer(dn_xfer, dn_ipc, dn_http);
    client_write_block(
        "writer",
        &pool,
        block_id,
        stamp,
        512,
        std::slice::from_ref(&node),
        payload,
    )
    .unwrap();
    let recovered = call(
        &mut rpc,
        20,
        "recoverLease",
        &RecoverLeaseRequestProto {
            src: "/lease/client".into(),
            client_name: "recoverer".into(),
        }
        .encode_to_vec(),
    );
    assert!(recovered.0.is_none(), "recoverLease: {}", recovered.1);
    let response = RecoverLeaseResponseProto::decode(recovered.2.as_slice()).unwrap();
    assert!(
        !response.result,
        "located block is not closed by recoverLease"
    );
    wait_closed(&mut rpc, "/lease/client", payload.len() as u64);
    let client_bytes = client_read_block(
        "reader",
        &pool,
        block_id,
        replica_generation(&dn_dir, block_id),
        std::slice::from_ref(&node),
        0,
        payload.len() as u64,
    )
    .unwrap();
    assert_eq!(client_bytes, payload);

    let (hard_id, hard_stamp) = open_file(&mut rpc, "/lease/hard", "writer");
    let hard_payload = b"hard-limit";
    client_write_block(
        "writer",
        &pool,
        hard_id,
        hard_stamp,
        512,
        std::slice::from_ref(&node),
        hard_payload,
    )
    .unwrap();
    wait_closed(&mut rpc, "/lease/hard", hard_payload.len() as u64);
    let hard_bytes = client_read_block(
        "reader",
        &pool,
        hard_id,
        replica_generation(&dn_dir, hard_id),
        &[node],
        0,
        hard_payload.len() as u64,
    )
    .unwrap();
    assert_eq!(hard_bytes, hard_payload);

    let codes = journal_opcodes(&journal);
    for code in [9_u8, 22, 25, 31, 33] {
        assert!(
            codes.contains(&code),
            "journal missing opcode {code} in {codes:?}"
        );
    }
    let mut standby = ClientNamesystem::new(1);
    for segment in journal_segments(&journal) {
        standby.replay_segment(&segment).unwrap();
    }
    let client = standby.get_file_info("/lease/client").unwrap().unwrap();
    let hard = standby.get_file_info("/lease/hard").unwrap().unwrap();
    assert!(
        !client.under_construction,
        "standby left the client file open"
    );
    assert_eq!(client.len, payload.len() as u64);
    assert!(
        !hard.under_construction,
        "standby left the hard-limit file open"
    );
    assert_eq!(hard.len, hard_payload.len() as u64);
    let log = fs::read_to_string(root.join("nn.log")).unwrap_or_default();
    let dna = log.matches("DNA_RECOVERBLOCK queued").count();
    let commits = log.matches("commitBlockSynchronization applied").count();
    assert!(dna >= 1, "nn log counted no recovery commands:\n{log}");
    assert!(commits >= 1, "nn log counted no commits:\n{log}");
    println!(
        "lease recovery recoverLease=1 hard=1 dna={dna} commit={commits} replay=1 opcodes={}",
        codes.len()
    );
}

fn replica_generation(dn_dir: &Path, block_id: u64) -> u64 {
    fn find_java_meta_gen(dir: &Path, prefix: &str) -> Option<u64> {
        for entry in fs::read_dir(dir).ok()?.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if let Some(gen) = find_java_meta_gen(&path, prefix) {
                    return Some(gen);
                }
            } else if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                if let Some(rest) = name
                    .strip_prefix(prefix)
                    .and_then(|s| s.strip_suffix(".meta"))
                {
                    if let Ok(gen) = rest.parse::<u64>() {
                        return Some(gen);
                    }
                }
            }
        }
        None
    }
    let prefix = format!("blk_{block_id}_");
    if let Some(gen) = find_java_meta_gen(&dn_dir.join("current"), &prefix) {
        return gen;
    }
    let text = fs::read_to_string(dn_dir.join("blocks").join(format!("{block_id}.chk"))).unwrap();
    text.lines()
        .find_map(|line| line.strip_prefix("gen="))
        .unwrap()
        .parse()
        .unwrap()
}

fn transfer(xfer: u16, ipc: u16, http: u16) -> TransferNode {
    TransferNode {
        ip: "127.0.0.1".into(),
        host: "127.0.0.1".into(),
        uuid: DN_UUID.into(),
        xfer_port: u32::from(xfer),
        info_port: u32::from(http),
        ipc_port: u32::from(ipc),
    }
}

fn open_file(rpc: &mut TcpStream, path: &str, client: &str) -> (u64, u64) {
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
            replication: 1,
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
    assert!(
        response.block.b.block_id != 0,
        "addBlock decoded an empty block from {} bytes",
        added.2.len()
    );
    (response.block.b.block_id, response.block.b.generation_stamp)
}

fn wait_closed(rpc: &mut TcpStream, path: &str, len: u64) {
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut last = String::new();
    while Instant::now() < deadline {
        let info = call(
            rpc,
            40,
            "getFileInfo",
            &GetFileInfoRequestProto { src: path.into() }.encode_to_vec(),
        );
        if info.0.is_none() {
            if let Ok(parsed) = GetFileInfoResponseProto::decode(info.2.as_slice()) {
                if parsed
                    .fs
                    .as_ref()
                    .is_some_and(|status| status.length == len)
                {
                    let again = call(
                        rpc,
                        41,
                        "create",
                        &CreateRequestProto {
                            src: path.into(),
                            masked: FsPermissionProto { perm: 0o644 },
                            client_name: "writer".into(),
                            create_flag: 1,
                            create_parent: false,
                            replication: 1,
                            block_size: 134_217_728,
                            crypto_protocol_version: Vec::new(),
                            unmasked: None,
                            ec_policy_name: None,
                            storage_policy: None,
                        }
                        .encode_to_vec(),
                    );
                    if again.1.contains("already exists") || again.1.contains("AlreadyExists") {
                        return;
                    }
                    last = again.1;
                } else {
                    last = format!(
                        "length {:?}",
                        parsed.fs.as_ref().map(|status| status.length)
                    );
                }
            }
        } else {
            last = info.1;
        }
        thread::sleep(Duration::from_millis(200));
    }
    panic!("{path} was not finalized ({last})");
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

fn journal_opcodes(journal: &Path) -> Vec<u8> {
    let mut codes = Vec::new();
    for bytes in journal_segments(journal) {
        if let Ok(frames) = read_frames(&bytes) {
            codes.extend(frames.into_iter().map(|frame| frame.code));
        }
    }
    codes
}

fn journal_segments(journal: &Path) -> Vec<Vec<u8>> {
    let current = journal.join("current");
    let mut files = Vec::new();
    if let Ok(entries) = fs::read_dir(&current) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            if name.starts_with("edits_") {
                files.push(entry.path());
            }
        }
    }
    files.sort();
    files
        .into_iter()
        .filter_map(|path| fs::read(path).ok())
        .collect()
}

fn write_name(dir: &Path, namespace_id: i32) -> PathBuf {
    let current = dir.join("current");
    fs::create_dir_all(&current).unwrap();
    fs::write(
        current.join("VERSION"),
        format!(
            "namespaceID={namespace_id}\nclusterID=CID-lease\ncTime=1797886878179\nlayoutVersion=-67\nblockpoolID=BP-{namespace_id}-127.0.0.1-1797886878179\nstorageType=NAME_NODE\n"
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

struct HeldPort {
    listener: Option<TcpListener>,
    port: u16,
}

impl HeldPort {
    fn bind() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        Self {
            listener: Some(listener),
            port,
        }
    }

    fn release(&mut self) {
        self.listener.take();
    }
}

fn wait_port(port: u16, budget: Duration, logs: &[PathBuf]) {
    let deadline = Instant::now() + budget;
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("port {port} did not open\n{}", read_logs(logs));
}

fn read_logs(logs: &[PathBuf]) -> String {
    let mut out = String::new();
    for path in logs {
        out.push_str(&format!("--- {} ---\n", path.display()));
        out.push_str(&fs::read_to_string(path).unwrap_or_default());
        out.push('\n');
    }
    out
}

fn call(
    stream: &mut TcpStream,
    id: i32,
    method: &str,
    body: &[u8],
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
        declaring_class_protocol_name: "org.apache.hadoop.hdfs.protocol.ClientProtocol".into(),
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

struct KillOnDrop<'a>(&'a mut Child);

impl Drop for KillOnDrop<'_> {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
