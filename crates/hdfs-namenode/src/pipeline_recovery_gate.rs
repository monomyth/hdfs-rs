//! End-to-end Java-client write-pipeline recovery against four DataNodes.

use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::thread;
use std::time::{Duration, Instant};

use hdfs_datanode::{
    client_read_block, client_transfer_block, ChecksumKind, PacketWriter, TransferNode,
};
use hdfs_journalnode::{read_frames, Epoch, JournalFormat, Quorum};
use hdfs_proto::vendor::hadoop::common::{
    RequestHeaderProto, RpcRequestHeaderProto, RpcResponseHeaderProto,
};
use hdfs_proto::vendor::hadoop::hdfs::{
    AddBlockRequestProto, AddBlockResponseProto, ChecksumProto, ChecksumTypeProto,
    ClientOperationHeaderProto, CompleteRequestProto, CompleteResponseProto, CreateRequestProto,
    CreateResponseProto, DatanodeIdProto, DatanodeInfoProto, ExtendedBlockProto, FsPermissionProto,
    GetAdditionalDatanodeRequestProto, GetAdditionalDatanodeResponseProto,
    GetDatanodeReportRequestProto, GetDatanodeReportResponseProto, GetFileInfoRequestProto,
    GetFileInfoResponseProto, OpWriteBlockProto, UpdateBlockForPipelineRequestProto,
    UpdateBlockForPipelineResponseProto, UpdatePipelineRequestProto, VersionRequestProto,
    VersionResponseProto,
};
use prost::Message;

use crate::fsimage;
use crate::md5::{hex, Md5};
use crate::namespace::Namespace;

const STAGE_CREATE: i32 = 6;
const STAGE_STREAMING_RECOVERY: i32 = 3;
const DATA_TRANSFER_VERSION: u16 = 28;
const OP_WRITE_BLOCK: u8 = 80;

#[test]
fn pipeline_recovery_survives_first_middle_and_last_datanode_loss() {
    let bin_nn = workspace_bin("hdfs-namenode");
    let bin_dn = workspace_bin("hdfs-datanode");
    assert!(bin_nn.is_file(), "missing {}", bin_nn.display());
    assert!(bin_dn.is_file(), "missing {}", bin_dn.display());

    let root = std::env::temp_dir().join(format!(
        "hdfs-pipe-{}-{}",
        std::process::id(),
        Instant::now().elapsed().as_nanos()
    ));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let journal = root.join("jn").join("pipejn");
    fs::create_dir_all(journal.parent().unwrap()).unwrap();
    let format = JournalFormat::hadoop_3_5(671_032_140, "CID-pipe");
    {
        let parent = root.join("jn");
        let quorum = Quorum::open(&[parent], "pipejn", &format).unwrap();
        quorum.new_epoch(Epoch::new(1), "pipejn").unwrap();
    }
    let name = write_name(&root.join("name"), 671_032_140);
    let nn_site = root.join("nn-site.xml");
    let mut namenode = None;
    let mut nn_rpc = 0u16;
    let mut last_nn_logs = String::new();
    for _ in 0..8 {
        // Hold the sockets until the NameNode is about to bind. Dropping them
        // at allocation time lets a parallel nextest job steal the port.
        let mut nn_rpc_hold = HeldPort::bind();
        let mut nn_http_hold = HeldPort::bind();
        nn_rpc = nn_rpc_hold.port;
        let nn_http = nn_http_hold.port;
        fs::write(
            &nn_site,
            format!(
                "<?xml version='1.0'?><configuration>\
                <property><name>dfs.namenode.name.dir</name><value>{}</value></property>\
                <property><name>dfs.namenode.rpc-address</name><value>127.0.0.1:{nn_rpc}</value></property>\
                <property><name>dfs.namenode.http-address</name><value>127.0.0.1:{nn_http}</value></property>\
                <property><name>dfs.heartbeat.interval</name><value>1</value></property>\
                <property><name>dfs.namenode.heartbeat.recheck-interval</name><value>1000</value></property>\
                </configuration>",
                name.display()
            ),
        )
        .unwrap();
        nn_rpc_hold.release();
        nn_http_hold.release();
        let mut child = Command::new(&bin_nn)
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
        if wait_port_ok(nn_rpc, Duration::from_secs(15), Some(&mut child)) {
            namenode = Some(child);
            break;
        }
        let _ = child.kill();
        let _ = child.wait();
        last_nn_logs = read_logs(&[root.join("nn.log"), root.join("nn.err")]);
    }
    let mut namenode = namenode.unwrap_or_else(|| {
        panic!("namenode rpc port did not open after bind retries\n{last_nn_logs}");
    });
    let _kill_nn = KillOnDrop(&mut namenode);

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
    let mut children: Vec<Option<Child>> = Vec::new();
    let mut held_ports: Vec<Option<HeldTriple>> = Vec::new();
    for index in 0..4 {
        let (node, child) = start_datanode(&bin_dn, &root, nn_rpc, index, None, None);
        nodes.push(node);
        children.push(Some(child));
        held_ports.push(None);
    }
    let mut boot_id = 10i32;
    wait_live_datanodes(&mut rpc, &mut boot_id, 4);
    let pool = version_pool(&mut rpc);

    let trials = [
        ("first-early", 0usize, 2_048usize),
        ("first-late", 0, 60_000),
        ("middle-early", 1, 2_048),
        ("middle-late", 1, 60_000),
        ("last-early", 2, 2_048),
        ("last-late", 2, 60_000),
    ];
    let mut call_id = 40i32;
    for (name, victim_at, early_bytes) in trials {
        restart_dead(
            &bin_dn,
            &root,
            nn_rpc,
            &mut nodes,
            &mut children,
            &mut held_ports,
        );
        wait_live_datanodes(&mut rpc, &mut call_id, 4);
        let path = format!("/pipe/{name}");
        let payload = patterned(70_000, name.as_bytes()[0]);
        recover_one_write(
            &mut rpc,
            &mut call_id,
            &pool,
            &path,
            &payload,
            victim_at,
            early_bytes,
            &nodes,
            &mut children,
            &mut held_ports,
        );
    }

    let codes = journal_opcodes(&journal);
    assert!(
        codes.contains(&31),
        "journal missed OP_SET_GENSTAMP_V2: {codes:?}"
    );
    assert!(
        codes.contains(&25),
        "journal missed OP_UPDATE_BLOCKS: {codes:?}"
    );

    for child in children.iter_mut().flatten() {
        let _ = child.kill();
        let _ = child.wait();
    }
    let _ = fs::remove_dir_all(&root);
}

struct LiveNode {
    uuid: String,
    dir: PathBuf,
    transfer: TransferNode,
    index: usize,
}

struct KillOnDrop<'a>(&'a mut Child);

impl Drop for KillOnDrop<'_> {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[allow(clippy::too_many_arguments)]
fn recover_one_write(
    rpc: &mut TcpStream,
    call_id: &mut i32,
    pool: &str,
    path: &str,
    payload: &[u8],
    victim_at: usize,
    early_bytes: usize,
    nodes: &[LiveNode],
    children: &mut [Option<Child>],
    held_ports: &mut [Option<HeldTriple>],
) {
    let (block_id, start_stamp, targets) = open_file(rpc, call_id, path, "writer", 3);
    assert_eq!(targets.len(), 3, "{path} needs a 3-node pipeline");
    let pipeline: Vec<TransferNode> = targets
        .iter()
        .map(|uuid| node_of(nodes, uuid).transfer.clone())
        .collect();
    let mut writer = PipelineWriter::connect(
        pool,
        "writer",
        block_id,
        start_stamp,
        0,
        STAGE_CREATE,
        &pipeline,
    )
    .unwrap_or_else(|err| panic!("{path} create pipeline: {err}"));
    writer
        .write(&payload[..early_bytes])
        .unwrap_or_else(|err| panic!("{path} early write: {err}"));

    let victim = targets[victim_at].clone();
    let victim_index = node_of(nodes, &victim).index;
    if let Some(child) = children[victim_index].as_mut() {
        let _ = child.kill();
        let _ = child.wait();
    }
    children[victim_index] = None;
    // Re-bind the stopped node's ports immediately. A parallel nextest job
    // can otherwise take the HTTP/IPC/data port before restart.
    held_ports[victim_index] = hold_ports(node_ports(&nodes[victim_index]));
    writer.drop_sockets();

    let survivors: Vec<String> = targets
        .iter()
        .filter(|uuid| *uuid != &victim)
        .cloned()
        .collect();
    let acked = min_replica_len(nodes, &survivors, block_id).min(early_bytes as u64);
    assert!(acked > 0, "{path} survivors have no acked bytes");

    let additional = get_additional(
        rpc,
        call_id,
        path,
        "writer",
        pool,
        block_id,
        start_stamp,
        &survivors,
        std::slice::from_ref(&victim),
        nodes,
    );
    let replacement = additional
        .iter()
        .find(|uuid| !survivors.iter().any(|known| known == *uuid))
        .cloned()
        .unwrap_or_else(|| panic!("{path} getAdditionalDatanode returned {additional:?}"));
    let source = node_of(nodes, &survivors[0]);
    let dest = node_of(nodes, &replacement);
    client_transfer_block(
        "writer",
        pool,
        block_id,
        start_stamp,
        &source.transfer,
        std::slice::from_ref(&dest.transfer),
    )
    .unwrap_or_else(|err| panic!("{path} TRANSFER_RBW: {err}"));

    let bumped = update_block(rpc, call_id, pool, block_id, start_stamp, "writer");
    assert!(
        bumped > start_stamp,
        "{path} generation stamp did not advance"
    );
    let mut recovered = survivors.clone();
    recovered.push(replacement);
    let recovered_nodes: Vec<TransferNode> = recovered
        .iter()
        .map(|uuid| node_of(nodes, uuid).transfer.clone())
        .collect();
    let mut writer = PipelineWriter::connect(
        pool,
        "writer",
        block_id,
        bumped,
        acked,
        STAGE_STREAMING_RECOVERY,
        &recovered_nodes,
    )
    .unwrap_or_else(|err| panic!("{path} streaming recovery: {err}"));
    writer
        .write(&payload[acked as usize..])
        .unwrap_or_else(|err| panic!("{path} resume write: {err}"));
    writer
        .finish()
        .unwrap_or_else(|err| panic!("{path} close pipeline: {err}"));
    update_pipeline(
        rpc,
        call_id,
        "writer",
        pool,
        block_id,
        start_stamp,
        bumped,
        payload.len() as u64,
        &recovered_nodes,
    );
    complete(
        rpc,
        call_id,
        path,
        "writer",
        block_id,
        bumped,
        payload.len() as u64,
    );
    wait_closed(rpc, call_id, path, payload.len() as u64);

    assert_eq!(
        file_len(rpc, call_id, path),
        payload.len() as u64,
        "{path} length"
    );
    let live = wait_replicas(nodes, children, block_id, 3);
    assert_eq!(live.len(), 3, "{path} replicas {live:?}");
    let reader = node_of(nodes, &live[0]);
    let got = client_read_block(
        "reader",
        pool,
        block_id,
        bumped,
        std::slice::from_ref(&reader.transfer),
        0,
        payload.len() as u64,
    )
    .unwrap_or_else(|err| panic!("{path} read: {err}"));
    assert_eq!(got, payload, "{path} bytes");
    assert_eq!(sha256_hex(&got), sha256_hex(payload), "{path} sha256");
}

struct PipelineWriter {
    acks: TcpStream,
    packets: PacketWriter<TcpStream>,
}

impl PipelineWriter {
    fn connect(
        pool: &str,
        client: &str,
        block_id: u64,
        stamp: u64,
        acked: u64,
        stage: i32,
        nodes: &[TransferNode],
    ) -> Result<Self, String> {
        let mut stream = TcpStream::connect(("127.0.0.1", nodes[0].xfer_port as u16))
            .map_err(|err| err.to_string())?;
        stream.set_nodelay(true).ok();
        let _ = stream.set_read_timeout(Some(Duration::from_secs(20)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(20)));
        stream
            .write_all(&DATA_TRANSFER_VERSION.to_be_bytes())
            .map_err(|err| err.to_string())?;
        stream
            .write_all(&[OP_WRITE_BLOCK])
            .map_err(|err| err.to_string())?;
        let op = OpWriteBlockProto {
            header: ClientOperationHeaderProto {
                base_header: hdfs_proto::vendor::hadoop::hdfs::BaseHeaderProto {
                    block: ExtendedBlockProto {
                        pool_id: pool.into(),
                        block_id,
                        generation_stamp: stamp,
                        num_bytes: Some(0),
                    },
                    token: None,
                    trace_info: None,
                },
                client_name: client.into(),
            },
            targets: nodes.iter().skip(1).map(info_of).collect(),
            source: None,
            stage,
            pipeline_size: nodes.len() as u32,
            min_bytes_rcvd: acked,
            max_bytes_rcvd: acked,
            latest_generation_stamp: stamp,
            requested_checksum: ChecksumProto {
                r#type: ChecksumTypeProto::ChecksumCrc32c as i32,
                bytes_per_checksum: 512,
            },
            caching_strategy: None,
            storage_type: None,
            target_storage_types: Vec::new(),
            allow_lazy_persist: None,
            pinning: None,
            target_pinnings: Vec::new(),
            storage_id: None,
            target_storage_ids: Vec::new(),
        };
        write_delimited_stream(&mut stream, &op.encode_to_vec()).map_err(|err| err.to_string())?;
        let status = read_status(&mut stream)?;
        if status != 0 {
            return Err(format!("writeBlock status {status}"));
        }
        let acks = stream.try_clone().map_err(|err| err.to_string())?;
        let mut packets =
            PacketWriter::new(stream, ChecksumKind::Crc32c, 512).map_err(|err| err.to_string())?;
        packets.set_offset(acked);
        Ok(Self { acks, packets })
    }

    fn write(&mut self, data: &[u8]) -> Result<(), String> {
        let mut offset = 0usize;
        while offset < data.len() {
            let at = self.packets.offset();
            let chunk = 512u64;
            let room = if at.is_multiple_of(chunk) {
                16 * 1024
            } else {
                usize::try_from(chunk - (at % chunk)).unwrap_or(512)
            };
            let end = (offset + room).min(data.len());
            self.packets
                .write_from(&mut std::io::Cursor::new(data[offset..end].to_vec()))
                .map_err(|err| err.to_string())?;
            self.packets.flush().map_err(|err| err.to_string())?;
            expect_ack(&mut self.acks)?;
            offset = end;
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<(), String> {
        self.packets.finish(false).map_err(|err| err.to_string())?;
        expect_ack(&mut self.acks)
    }

    fn drop_sockets(&mut self) {
        let _ = self.acks.shutdown(std::net::Shutdown::Both);
    }
}

fn start_datanode(
    bin_dn: &Path,
    root: &Path,
    nn_rpc: u16,
    index: usize,
    mut ports: Option<(u16, u16, u16)>,
    mut held_restart: Option<HeldTriple>,
) -> (LiveNode, Child) {
    let uuid = format!("dn-pipe-{index}");
    let dir = root.join(format!("dn{index}"));
    fs::create_dir_all(&dir).unwrap();
    let site = root.join(format!("dn{index}-site.xml"));
    let log = root.join(format!("dn{index}.log"));
    let err = root.join(format!("dn{index}.err"));
    let mut last_logs = String::new();
    for _ in 0..8 {
        let mut held = if ports.is_none() {
            Some((HeldPort::bind(), HeldPort::bind(), HeldPort::bind()))
        } else {
            held_restart.take()
        };
        let (xfer, ipc, http) = if let Some(ports) = ports {
            ports
        } else {
            let held = held.as_ref().unwrap();
            (held.0.port, held.1.port, held.2.port)
        };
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
        if let Some(held) = held.as_mut() {
            held.0.release();
            held.1.release();
            held.2.release();
        }
        let mut child = Command::new(bin_dn)
            .args([
                "--allow-xml",
                "--no-drop-in",
                "--hdfs-site",
                site.to_str().unwrap(),
            ])
            .env("HADOOP_USER_NAME", "hdfs")
            .env("USER", "hdfs")
            .env("HDFS_RS_DATANODE_UUID", &uuid)
            .stdout(
                fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&log)
                    .unwrap(),
            )
            .stderr(
                fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&err)
                    .unwrap(),
            )
            .spawn()
            .unwrap();
        if wait_port_ok(xfer, Duration::from_secs(15), Some(&mut child))
            && wait_port_ok(http, Duration::from_secs(2), Some(&mut child))
            && wait_port_ok(ipc, Duration::from_secs(2), Some(&mut child))
        {
            return (
                LiveNode {
                    uuid: uuid.clone(),
                    dir,
                    transfer: transfer(&uuid, xfer, ipc, http),
                    index,
                },
                child,
            );
        }
        let _ = child.kill();
        let _ = child.wait();
        last_logs = read_logs(&[log.clone(), err.clone()]);
        if ports.is_some() {
            // The reserved restart ports were stolen or still busy. Later
            // attempts allocate a fresh triple and rewrite dn-site.xml.
            ports = None;
            wait_port_closed(xfer, Duration::from_secs(5));
            wait_port_closed(http, Duration::from_secs(5));
            wait_port_closed(ipc, Duration::from_secs(5));
        }
    }
    panic!("datanode {index} data port did not open after bind retries\n{last_logs}");
}

fn restart_dead(
    bin_dn: &Path,
    root: &Path,
    nn_rpc: u16,
    nodes: &mut [LiveNode],
    children: &mut [Option<Child>],
    held_ports: &mut [Option<HeldTriple>],
) {
    for index in 0..nodes.len() {
        if children[index].is_some() {
            continue;
        }
        let held = held_ports[index].take();
        let ports = held
            .as_ref()
            .map(|held| (held.0.port, held.1.port, held.2.port));
        if held.is_none() {
            let current = node_ports(&nodes[index]);
            wait_port_closed(current.0, Duration::from_secs(5));
            wait_port_closed(current.1, Duration::from_secs(5));
            wait_port_closed(current.2, Duration::from_secs(5));
        }
        thread::sleep(Duration::from_secs(3));
        let (node, child) = start_datanode(bin_dn, root, nn_rpc, index, ports, held);
        let xfer = node.transfer.xfer_port as u16;
        nodes[index] = node;
        children[index] = Some(child);
        wait_port(
            xfer,
            Duration::from_secs(15),
            &[
                root.join(format!("dn{index}.log")),
                root.join(format!("dn{index}.err")),
            ],
            children[index].as_mut(),
        );
    }
}

fn node_ports(node: &LiveNode) -> (u16, u16, u16) {
    (
        node.transfer.xfer_port as u16,
        node.transfer.ipc_port as u16,
        node.transfer.info_port as u16,
    )
}

fn hold_ports(ports: (u16, u16, u16)) -> Option<HeldTriple> {
    Some((
        HeldPort::bind_addr(ports.0)?,
        HeldPort::bind_addr(ports.1)?,
        HeldPort::bind_addr(ports.2)?,
    ))
}

fn wait_live_datanodes(rpc: &mut TcpStream, call_id: &mut i32, want: usize) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        *call_id += 1;
        let response = call(
            rpc,
            *call_id,
            "getDatanodeReport",
            &GetDatanodeReportRequestProto { r#type: 1 }.encode_to_vec(),
        );
        if response.0.is_none() {
            if let Ok(report) = GetDatanodeReportResponseProto::decode(response.2.as_slice()) {
                if report.di.len() >= want {
                    return;
                }
            }
        }
        thread::sleep(Duration::from_millis(200));
    }
    panic!("cluster never reached {want} live datanodes");
}

fn wait_port_closed(port: u16, budget: Duration) {
    let deadline = Instant::now() + budget;
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_err() {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn open_file(
    rpc: &mut TcpStream,
    call_id: &mut i32,
    path: &str,
    client: &str,
    replication: u32,
) -> (u64, u64, Vec<String>) {
    *call_id += 1;
    let created = call(
        rpc,
        *call_id,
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
    *call_id += 1;
    let added = call(
        rpc,
        *call_id,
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

#[allow(clippy::too_many_arguments)]
fn get_additional(
    rpc: &mut TcpStream,
    call_id: &mut i32,
    path: &str,
    client: &str,
    pool: &str,
    block_id: u64,
    stamp: u64,
    existings: &[String],
    excludes: &[String],
    nodes: &[LiveNode],
) -> Vec<String> {
    *call_id += 1;
    let response = call(
        rpc,
        *call_id,
        "getAdditionalDatanode",
        &GetAdditionalDatanodeRequestProto {
            src: path.into(),
            blk: ExtendedBlockProto {
                pool_id: pool.into(),
                block_id,
                generation_stamp: stamp,
                num_bytes: Some(0),
            },
            existings: existings
                .iter()
                .map(|uuid| info_of(&node_of(nodes, uuid).transfer))
                .collect(),
            excludes: excludes
                .iter()
                .map(|uuid| info_of(&node_of(nodes, uuid).transfer))
                .collect(),
            num_additional_nodes: 1,
            client_name: client.into(),
            existing_storage_uuids: Vec::new(),
            file_id: None,
        }
        .encode_to_vec(),
    );
    assert!(
        response.0.is_none(),
        "getAdditionalDatanode {path}: {}",
        response.1
    );
    GetAdditionalDatanodeResponseProto::decode(response.2.as_slice())
        .unwrap()
        .block
        .locs
        .iter()
        .map(|loc| loc.id.datanode_uuid.clone())
        .collect()
}

fn update_block(
    rpc: &mut TcpStream,
    call_id: &mut i32,
    pool: &str,
    block_id: u64,
    stamp: u64,
    client: &str,
) -> u64 {
    *call_id += 1;
    let response = call(
        rpc,
        *call_id,
        "updateBlockForPipeline",
        &UpdateBlockForPipelineRequestProto {
            block: ExtendedBlockProto {
                pool_id: pool.into(),
                block_id,
                generation_stamp: stamp,
                num_bytes: Some(0),
            },
            client_name: client.into(),
        }
        .encode_to_vec(),
    );
    assert!(
        response.0.is_none(),
        "updateBlockForPipeline: {}",
        response.1
    );
    UpdateBlockForPipelineResponseProto::decode(response.2.as_slice())
        .unwrap()
        .block
        .b
        .generation_stamp
}

#[allow(clippy::too_many_arguments)]
fn update_pipeline(
    rpc: &mut TcpStream,
    call_id: &mut i32,
    client: &str,
    pool: &str,
    block_id: u64,
    old_stamp: u64,
    new_stamp: u64,
    len: u64,
    nodes: &[TransferNode],
) {
    *call_id += 1;
    let response = call(
        rpc,
        *call_id,
        "updatePipeline",
        &UpdatePipelineRequestProto {
            client_name: client.into(),
            old_block: ExtendedBlockProto {
                pool_id: pool.into(),
                block_id,
                generation_stamp: old_stamp,
                num_bytes: Some(0),
            },
            new_block: ExtendedBlockProto {
                pool_id: pool.into(),
                block_id,
                generation_stamp: new_stamp,
                num_bytes: Some(len),
            },
            new_nodes: nodes
                .iter()
                .map(|node| DatanodeIdProto {
                    ip_addr: node.ip.clone(),
                    host_name: node.host.clone(),
                    datanode_uuid: node.uuid.clone(),
                    xfer_port: node.xfer_port,
                    info_port: node.info_port,
                    ipc_port: node.ipc_port,
                    info_secure_port: None,
                })
                .collect(),
            storage_i_ds: nodes.iter().map(|node| node.uuid.clone()).collect(),
        }
        .encode_to_vec(),
    );
    assert!(response.0.is_none(), "updatePipeline: {}", response.1);
}

fn complete(
    rpc: &mut TcpStream,
    call_id: &mut i32,
    path: &str,
    client: &str,
    block: u64,
    stamp: u64,
    len: u64,
) {
    *call_id += 1;
    let done = call(
        rpc,
        *call_id,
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

fn wait_closed(rpc: &mut TcpStream, call_id: &mut i32, path: &str, len: u64) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if file_len(rpc, call_id, path) == len {
            let info = file_info(rpc, call_id, path);
            if info.fs.as_ref().is_some_and(|status| status.length == len) {
                return;
            }
        }
        thread::sleep(Duration::from_millis(200));
    }
    panic!("{path} did not close at length {len}");
}

fn file_len(rpc: &mut TcpStream, call_id: &mut i32, path: &str) -> u64 {
    file_info(rpc, call_id, path)
        .fs
        .map(|status| status.length)
        .unwrap_or(0)
}

fn file_info(rpc: &mut TcpStream, call_id: &mut i32, path: &str) -> GetFileInfoResponseProto {
    *call_id += 1;
    let response = call(
        rpc,
        *call_id,
        "getFileInfo",
        &GetFileInfoRequestProto { src: path.into() }.encode_to_vec(),
    );
    assert!(response.0.is_none(), "getFileInfo {path}: {}", response.1);
    GetFileInfoResponseProto::decode(response.2.as_slice()).unwrap()
}

fn wait_replicas(
    nodes: &[LiveNode],
    children: &[Option<Child>],
    block_id: u64,
    want: usize,
) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        let live = live_replicas(nodes, children, block_id);
        if live.len() >= want {
            return live;
        }
        thread::sleep(Duration::from_millis(200));
    }
    live_replicas(nodes, children, block_id)
}

fn live_replicas(nodes: &[LiveNode], children: &[Option<Child>], block_id: u64) -> Vec<String> {
    nodes
        .iter()
        .filter(|node| {
            children[node.index].is_some() && replica_path(&node.dir, block_id).is_file()
        })
        .map(|node| node.uuid.clone())
        .collect()
}

fn min_replica_len(nodes: &[LiveNode], uuids: &[String], block_id: u64) -> u64 {
    uuids
        .iter()
        .map(|uuid| {
            let node = node_of(nodes, uuid);
            replica_path(&node.dir, block_id)
                .metadata()
                .map(|meta| meta.len())
                .unwrap_or(0)
        })
        .min()
        .unwrap_or(0)
}

fn replica_path(dir: &Path, block_id: u64) -> PathBuf {
    let finalized = dir.join("blocks").join(block_id.to_string());
    if finalized.is_file() {
        return finalized;
    }
    let native_rbw = dir.join("rbw").join(block_id.to_string());
    if native_rbw.is_file() {
        return native_rbw;
    }
    let mut stack = vec![dir.join("current")];
    let prefix = format!("blk_{block_id}");
    while let Some(next) = stack.pop() {
        let Ok(entries) = fs::read_dir(&next) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
                continue;
            }
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if name == prefix {
                return path;
            }
        }
    }
    native_rbw
}

fn node_of<'a>(nodes: &'a [LiveNode], uuid: &str) -> &'a LiveNode {
    nodes
        .iter()
        .find(|node| node.uuid == uuid)
        .unwrap_or_else(|| panic!("unknown datanode {uuid}"))
}

fn patterned(len: usize, salt: u8) -> Vec<u8> {
    (0..len)
        .map(|index| salt.wrapping_add((index % 251) as u8))
        .collect()
}

fn sha256_hex(bytes: &[u8]) -> String {
    let dir = std::env::temp_dir().join(format!("hdfs-sha-{}", std::process::id()));
    let _ = fs::create_dir_all(&dir);
    let path = dir.join("payload");
    fs::write(&path, bytes).unwrap();
    let out = Command::new("sha256sum").arg(&path).output().unwrap();
    String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_string()
}

fn info_of(node: &TransferNode) -> DatanodeInfoProto {
    DatanodeInfoProto {
        id: DatanodeIdProto {
            ip_addr: node.ip.clone(),
            host_name: node.host.clone(),
            datanode_uuid: node.uuid.clone(),
            xfer_port: node.xfer_port,
            info_port: node.info_port,
            ipc_port: node.ipc_port,
            info_secure_port: None,
        },
        capacity: None,
        dfs_used: None,
        remaining: None,
        block_pool_used: None,
        last_update: None,
        xceiver_count: None,
        location: None,
        non_dfs_used: None,
        admin_state: None,
        cache_capacity: None,
        cache_used: None,
        last_update_monotonic: None,
        upgrade_domain: None,
        last_block_report_time: None,
        last_block_report_monotonic: None,
        num_blocks: None,
        software_version: None,
    }
}

fn connect(port: u16) -> TcpStream {
    let mut rpc = TcpStream::connect(("127.0.0.1", port)).unwrap();
    rpc.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    rpc.set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    rpc.write_all(b"hrpc").unwrap();
    rpc.write_all(&[9, 0, 0]).unwrap();
    {
        let user = std::env::var("USER")
            .or_else(|_| std::env::var("LOGNAME"))
            .unwrap_or_else(|_| "hdfs".into());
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
            "namespaceID={namespace_id}\nclusterID=CID-pipe\ncTime=1797886878179\nlayoutVersion=-67\nblockpoolID=BP-{namespace_id}-127.0.0.1-1797886878179\nstorageType=NAME_NODE\n"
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

fn journal_opcodes(journal: &Path) -> Vec<u8> {
    let mut codes = Vec::new();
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
    for path in files {
        if let Ok(bytes) = fs::read(path) {
            if let Ok(frames) = read_frames(&bytes) {
                codes.extend(frames.into_iter().map(|frame| frame.code));
            }
        }
    }
    codes
}

fn workspace_bin(name: &str) -> PathBuf {
    if let Some(dir) = std::env::var_os("CARGO_TARGET_DIR") {
        return PathBuf::from(dir).join("debug").join(name);
    }
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/debug")
        .join(name)
}

type HeldTriple = (HeldPort, HeldPort, HeldPort);

struct HeldPort {
    listener: Option<TcpListener>,
    port: u16,
}

impl HeldPort {
    fn bind() -> Self {
        Self::bind_addr(0).expect("ephemeral port")
    }

    fn bind_addr(port: u16) -> Option<Self> {
        let listener = TcpListener::bind(("127.0.0.1", port)).ok()?;
        let port = listener.local_addr().ok()?.port();
        Some(Self {
            listener: Some(listener),
            port,
        })
    }

    fn release(&mut self) {
        self.listener.take();
    }
}

fn wait_port(port: u16, budget: Duration, logs: &[PathBuf], child: Option<&mut Child>) {
    if wait_port_ok(port, budget, child) {
        return;
    }
    panic!("port {port} did not open\n{}", read_logs(logs));
}

fn wait_port_ok(port: u16, budget: Duration, mut child: Option<&mut Child>) -> bool {
    let deadline = Instant::now() + budget;
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return true;
        }
        if let Some(child) = child.as_mut() {
            if matches!(child.try_wait(), Ok(Some(_))) {
                return false;
            }
        }
        thread::sleep(Duration::from_millis(50));
    }
    false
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

fn transfer(uuid: &str, xfer: u16, ipc: u16, http: u16) -> TransferNode {
    TransferNode {
        ip: "127.0.0.1".into(),
        host: "127.0.0.1".into(),
        uuid: uuid.into(),
        xfer_port: u32::from(xfer),
        info_port: u32::from(http),
        ipc_port: u32::from(ipc),
    }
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

fn write_delimited_stream(stream: &mut TcpStream, bytes: &[u8]) -> std::io::Result<()> {
    let mut prefix = Vec::new();
    write_delimited(&mut prefix, bytes);
    stream.write_all(&prefix[..prefix.len() - bytes.len()])?;
    stream.write_all(bytes)?;
    stream.flush()
}

fn read_status(stream: &mut TcpStream) -> Result<i32, String> {
    let bytes = read_delimited_stream(stream)?;
    let msg = hdfs_proto::vendor::hadoop::hdfs::BlockOpResponseProto::decode(bytes.as_slice())
        .map_err(|err| err.to_string())?;
    Ok(msg.status)
}

fn expect_ack(stream: &mut TcpStream) -> Result<(), String> {
    let bytes = read_delimited_stream(stream)?;
    let ack = hdfs_proto::vendor::hadoop::hdfs::PipelineAckProto::decode(bytes.as_slice())
        .map_err(|err| err.to_string())?;
    if ack.reply.iter().any(|status| *status != 0) {
        return Err(format!("pipeline ack {:?}", ack.reply));
    }
    Ok(())
}

fn read_delimited_stream(stream: &mut TcpStream) -> Result<Vec<u8>, String> {
    let mut len = 0usize;
    let mut shift = 0;
    for _ in 0..10 {
        let mut byte = [0u8; 1];
        stream
            .read_exact(&mut byte)
            .map_err(|err| err.to_string())?;
        len |= usize::from(byte[0] & 0x7f) << shift;
        if byte[0] & 0x80 == 0 {
            let mut buf = vec![0u8; len];
            stream.read_exact(&mut buf).map_err(|err| err.to_string())?;
            return Ok(buf);
        }
        shift += 7;
    }
    Err("varint".into())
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
