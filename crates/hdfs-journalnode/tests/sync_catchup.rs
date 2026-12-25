//! Three JournalNodes: one misses finalized segments, the syncer catches up,
//! and the remaining pair can still commit and replay the namespace.

use std::fs::{self, File};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use hdfs_datanode::RpcClient;
use hdfs_journalnode::{encode_edit, encode_marker, inspect_journal, EditCursor, SegmentMarker};
use hdfs_proto::vendor::hadoop::hdfs::qjournal as qj;
use hdfs_proto::vendor::hadoop::hdfs::{NamespaceInfoProto, StorageInfoProto};
use prost::Message;

const PROTOCOL: &str = "org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol";
const INTER_PROTOCOL: &str = "org.apache.hadoop.hdfs.qjournal.protocolPB.InterQJournalProtocolPB";

#[test]
fn syncer_catches_up_a_restarted_journal_and_the_pair_keeps_the_namespace() {
    let dir = std::env::temp_dir().join(format!(
        "hdfs-jn-sync-e2e-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();

    let mut ports = Vec::new();
    for _ in 0..3 {
        ports.push((free_port(), free_port()));
    }
    let journals: Vec<u16> = ports.iter().map(|(rpc, _)| *rpc).collect();
    let mut nodes = Vec::new();
    for (index, (rpc_port, http_port)) in ports.iter().copied().enumerate() {
        nodes.push(JournalProc::boot(
            &dir, index, rpc_port, http_port, &journals,
        ));
    }
    for node in &nodes {
        format_journal(node.rpc_port);
    }

    let mut writer = Writer::new(&journals);
    writer.fence(1);
    // Segments 1-3, 4-6, 7-9 while all three journals are up.
    writer.roll_segment(1, 3);
    writer.roll_segment(4, 6);
    writer.roll_segment(7, 9);

    nodes[2].stop();
    writer.drop_journal(2);
    writer.roll_segment(10, 12);
    writer.roll_segment(13, 15);
    writer.roll_segment(16, 18);

    nodes[2] = JournalProc::start_one(&dir, 2, &journals, nodes[2].http_port);
    wait_for_segments(
        &nodes[2].edits,
        &[(1, 3), (4, 6), (7, 9), (10, 12), (13, 15), (16, 18)],
        Duration::from_secs(15),
    );
    for (start, end) in [(10, 12), (13, 15), (16, 18)] {
        let name = finalized_name(start, end);
        let left = fs::read(nodes[0].edits.join("current").join(&name)).unwrap();
        let caught = fs::read(nodes[2].edits.join("current").join(&name)).unwrap();
        assert_eq!(caught, left, "JN3 segment {name} does not match JN1");
        let mid = fs::read(nodes[1].edits.join("current").join(&name)).unwrap();
        assert_eq!(caught, mid, "JN3 segment {name} does not match JN2");
    }

    nodes[1].stop();
    writer.drop_journal(1);
    writer.attach(2, nodes[2].rpc_port);
    writer.roll_segment(19, 21);

    let latest = 21;
    for index in [0usize, 2] {
        let tail = inspect_journal(&nodes[index].edits.join("current")).unwrap();
        assert!(
            tail.highest_txid >= latest,
            "JN{} highest {} is behind {latest}",
            index + 1,
            tail.highest_txid
        );
        let txids = read_txids(&nodes[index].edits.join("current"));
        assert_eq!(txids.first().copied(), Some(1));
        assert_eq!(txids.last().copied(), Some(latest));
        for expected in 1..=latest {
            assert!(
                txids.contains(&expected),
                "JN{} is missing txid {expected}: {txids:?}",
                index + 1
            );
        }
    }

    // Peer manifest query on InterQJournalProtocol, the JN-to-JN path.
    let manifest = inter_manifest(nodes[0].rpc_port);
    assert!(manifest
        .manifest
        .logs
        .iter()
        .any(|log| log.start_tx_id == 10));

    drop(writer);
    for node in &mut nodes {
        node.stop();
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn syncer_retries_until_a_down_peer_returns() {
    let dir = std::env::temp_dir().join(format!(
        "hdfs-jn-sync-retry-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let ports = [(free_port(), free_port()), (free_port(), free_port())];
    let journals = [ports[0].0, ports[1].0];

    let mut late = JournalProc::boot(&dir, 1, ports[1].0, ports[1].1, &journals);
    format_journal(late.rpc_port);
    thread::sleep(Duration::from_millis(600));
    assert!(
        !late
            .edits
            .join("current")
            .join(finalized_name(1, 3))
            .exists(),
        "syncer installed a segment before the peer was up"
    );

    let mut peer = JournalProc::boot(&dir, 0, ports[0].0, ports[0].1, &journals);
    format_journal(peer.rpc_port);
    let mut writer = Writer::new(&journals);
    writer.drop_journal(1);
    writer.fence(1);
    writer.roll_segment(1, 3);

    wait_for_segments(&late.edits, &[(1, 3)], Duration::from_secs(10));
    let peer_bytes = fs::read(peer.edits.join("current").join(finalized_name(1, 3))).unwrap();
    let caught = fs::read(late.edits.join("current").join(finalized_name(1, 3))).unwrap();
    assert_eq!(caught, peer_bytes);

    peer.stop();
    late.stop();
    let _ = fs::remove_dir_all(&dir);
}

struct JournalProc {
    rpc_port: u16,
    http_port: u16,
    edits: PathBuf,
    child: Option<Child>,
}

impl JournalProc {
    fn start_one(root: &Path, index: usize, journals: &[u16], http_port: u16) -> Self {
        let rpc_port = journals[index];
        Self::boot(root, index, rpc_port, http_port, journals)
    }

    fn boot(root: &Path, index: usize, rpc_port: u16, http_port: u16, journals: &[u16]) -> Self {
        let edits = root.join(format!("jn{index}"));
        fs::create_dir_all(&edits).unwrap();
        let peers = journals
            .iter()
            .map(|port| format!("127.0.0.1:{port}"))
            .collect::<Vec<_>>()
            .join(";");
        let config = root.join(format!("jn{index}.json"));
        fs::write(
            &config,
            format!(
                r#"{{
  "dfs.journalnode.rpc-address": "127.0.0.1:{rpc_port}",
  "dfs.journalnode.http-address": "127.0.0.1:{http_port}",
  "dfs.journalnode.edits.dir": "{}",
  "dfs.namenode.shared.edits.dir": "qjournal://{peers}/ns1",
  "dfs.journalnode.sync.interval": "200"
}}"#,
                edits.display()
            ),
        )
        .unwrap();
        let log_path = root.join(format!("jn{index}.log"));
        let log = File::create(&log_path).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_hdfs-journalnode"))
            .arg("--config")
            .arg(&config)
            .arg("--no-drop-in")
            .stderr(Stdio::from(log))
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        wait_for_port(rpc_port, &log_path);
        Self {
            rpc_port,
            http_port,
            edits: edits.join("ns1"),
            child: Some(child),
        }
    }

    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if TcpStream::connect(("127.0.0.1", self.rpc_port)).is_err() {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for JournalProc {
    fn drop(&mut self) {
        self.stop();
    }
}

struct Writer {
    journals: Vec<Option<u16>>,
    serial: Vec<u64>,
    epoch: u64,
}

impl Writer {
    fn new(ports: &[u16]) -> Self {
        Self {
            journals: ports.iter().copied().map(Some).collect(),
            serial: vec![0; ports.len()],
            epoch: 0,
        }
    }

    fn drop_journal(&mut self, index: usize) {
        self.journals[index] = None;
    }

    fn attach(&mut self, index: usize, port: u16) {
        self.journals[index] = Some(port);
        self.serial[index] = 0;
    }

    fn fence(&mut self, epoch: u64) {
        self.epoch = epoch;
        for index in 0..self.journals.len() {
            if self.journals[index].is_none() {
                continue;
            }
            let _: qj::NewEpochResponseProto = self.call(
                index,
                "newEpoch",
                &qj::NewEpochRequestProto {
                    jid: journal_id(),
                    ns_info: namespace(),
                    epoch,
                    name_service_id: None,
                },
            );
            self.serial[index] = 0;
        }
    }

    fn roll_segment(&mut self, start: u64, end: u64) {
        for index in 0..self.journals.len() {
            if self.journals[index].is_none() {
                continue;
            }
            self.serial[index] += 1;
            let serial = self.serial[index];
            let _: qj::StartLogSegmentResponseProto = self.call(
                index,
                "startLogSegment",
                &qj::StartLogSegmentRequestProto {
                    req_info: self.info(index, serial, None),
                    txid: start,
                    layout_version: Some(-67),
                },
            );
        }
        let mut records = encode_marker(SegmentMarker::Start, start);
        for txid in (start + 1)..end {
            records.extend(encode_edit(7, txid, &perm_body()).unwrap());
        }
        records.extend(encode_marker(SegmentMarker::End, end));
        let num_txns = u32::try_from(end - start + 1).unwrap();
        for index in 0..self.journals.len() {
            if self.journals[index].is_none() {
                continue;
            }
            self.serial[index] += 1;
            let serial = self.serial[index];
            let _: qj::JournalResponseProto = self.call(
                index,
                "journal",
                &qj::JournalRequestProto {
                    req_info: self.info(index, serial, None),
                    first_txn_id: start,
                    num_txns,
                    records: records.clone(),
                    segment_txn_id: start,
                    name_service_id: None,
                },
            );
        }
        for index in 0..self.journals.len() {
            if self.journals[index].is_none() {
                continue;
            }
            self.serial[index] += 1;
            let serial = self.serial[index];
            let _: qj::HeartbeatResponseProto = self.call(
                index,
                "heartbeat",
                &qj::HeartbeatRequestProto {
                    req_info: self.info(index, serial, Some(end)),
                },
            );
        }
        for index in 0..self.journals.len() {
            if self.journals[index].is_none() {
                continue;
            }
            self.serial[index] += 1;
            let serial = self.serial[index];
            let _: qj::FinalizeLogSegmentResponseProto = self.call(
                index,
                "finalizeLogSegment",
                &qj::FinalizeLogSegmentRequestProto {
                    req_info: self.info(index, serial, Some(end)),
                    start_tx_id: start,
                    end_tx_id: end,
                },
            );
        }
    }

    fn info(&self, _index: usize, serial: u64, committed: Option<u64>) -> qj::RequestInfoProto {
        qj::RequestInfoProto {
            journal_id: journal_id(),
            epoch: self.epoch,
            ipc_serial_number: serial,
            committed_tx_id: committed,
            name_service_id: None,
        }
    }

    fn call<T: Message + Default>(&self, index: usize, method: &str, request: &impl Message) -> T {
        let port = self.journals[index].expect("journal is up");
        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let mut rpc = RpcClient::handshake(stream, "hdfs", [9; 16], PROTOCOL, 1).unwrap();
        let bytes = rpc
            .call(method, &request.encode_to_vec())
            .unwrap_or_else(|err| panic!("{method} on journal {index} failed: {err}"));
        T::decode(bytes.as_slice()).unwrap_or_else(|err| panic!("{method} response: {err}"))
    }
}

fn format_journal(port: u16) {
    let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let mut rpc = RpcClient::handshake(stream, "hdfs", [8; 16], PROTOCOL, 1).unwrap();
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
}

fn inter_manifest(port: u16) -> qj::GetEditLogManifestResponseProto {
    let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let mut rpc = RpcClient::handshake(stream, "hdfs", [5; 16], INTER_PROTOCOL, 1).unwrap();
    rpc_call(
        &mut rpc,
        "getEditLogManifestFromJournal",
        &qj::GetEditLogManifestRequestProto {
            jid: journal_id(),
            since_tx_id: 0,
            in_progress_ok: Some(false),
            name_service_id: None,
        },
    )
}

fn wait_for_segments(journal: &Path, ranges: &[(u64, u64)], timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let missing: Vec<_> = ranges
            .iter()
            .filter(|(start, end)| {
                !journal
                    .join("current")
                    .join(finalized_name(*start, *end))
                    .is_file()
            })
            .copied()
            .collect();
        if missing.is_empty() {
            return;
        }
        if Instant::now() > deadline {
            panic!(
                "syncer did not install {missing:?} under {}",
                journal.display()
            );
        }
        thread::sleep(Duration::from_millis(50));
    }
}

fn read_txids(current: &Path) -> Vec<u64> {
    let mut cursor = EditCursor::open(current).unwrap();
    let mut txids = Vec::new();
    while let Some(meta) = cursor.next_meta().unwrap() {
        txids.push(meta.txid);
    }
    txids
}

fn finalized_name(start: u64, end: u64) -> String {
    format!("edits_{start:019}-{end:019}")
}

fn perm_body() -> Vec<u8> {
    let mut body = Vec::new();
    body.extend(2u16.to_be_bytes());
    body.extend(b"/a");
    body.extend(0o755u16.to_be_bytes());
    body
}

fn journal_id() -> qj::JournalIdProto {
    qj::JournalIdProto {
        identifier: "ns1".into(),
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
        .unwrap_or_else(|err| panic!("{method} failed: {err}"));
    T::decode(bytes.as_slice()).unwrap_or_else(|err| panic!("{method} response: {err}"))
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn wait_for_port(port: u16, log_path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(8);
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
