use super::*;

const MIB: u64 = 1024 * 1024;

struct Temp(PathBuf);

impl Temp {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "hdfs-rs-reserve-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Server {
    port: u16,
    replicas: ReplicaSet,
    stop: Arc<std::sync::atomic::AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Server {
    fn start(dir: &Path, native: bool, security: Option<hdfs_pqe::TransferSecurity>) -> Self {
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C");
        let storage = if native {
            storage.prepare_native().unwrap()
        } else {
            storage.prepare().unwrap()
        };
        if !native {
            storage
                .format_java("ds", "ds", "CID", 1, "BP-reserve", 0)
                .unwrap();
        }
        let replicas = ReplicaSet::new(storage);
        if let Some(security) = security {
            replicas.set_transfer_security(security);
        }
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (r, stopping) = (replicas.clone(), stop.clone());
        let thread = thread::spawn(move || {
            let mut workers = Vec::new();
            let metrics = DnMetrics::new();
            for sock in listener.incoming() {
                if stopping.load(Ordering::SeqCst) {
                    break;
                }
                let Ok(sock) = sock else { continue };
                let (r, metrics) = (r.clone(), metrics.clone());
                workers.push(thread::spawn(move || {
                    handle_connection(sock, &r, &metrics, &identity(), 128 * 1024 * 1024);
                }));
            }
            for worker in workers {
                let _ = worker.join();
            }
        });
        Self {
            port,
            replicas,
            stop,
            thread: Some(thread),
        }
    }

    fn reserved(&self) -> u64 {
        self.replicas.storage().disk_space().reserved_for_replicas()
    }

    fn connect(&self) -> TcpStream {
        review_connect(self.port)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(("127.0.0.1", self.port));
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn wait_reserved(replicas: &ReplicaSet, expected: u64) {
    let start = std::time::Instant::now();
    loop {
        let got = replicas.storage().disk_space().reserved_for_replicas();
        if got == expected {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "reserved {got} B, expected {expected} B"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn request(stream: &mut impl Write, op: &OpWriteBlockProto) {
    write_op_header(stream, OP_WRITE_BLOCK, &op.encode_to_vec()).unwrap();
}

fn begin(server: &Server, op: &OpWriteBlockProto) -> TcpStream {
    let mut client = server.connect();
    request(&mut client, op);
    let response =
        BlockOpResponseProto::decode(read_delimited(&mut client).unwrap().as_slice()).unwrap();
    assert_eq!(response.status, Status::Success as i32, "{response:?}");
    client
}

fn packet<W: Write>(stream: &mut W, bpc: u32, seqno: i64, offset: u64, data: &[u8], last: bool) {
    let header = hdfs_proto::vendor::hadoop::hdfs::PacketHeaderProto {
        offset_in_block: i64::try_from(offset).unwrap(),
        seqno,
        last_packet_in_block: last,
        data_len: i32::try_from(data.len()).unwrap(),
        sync_block: None,
    };
    let encoded = header.encode_to_vec();
    let crcs = checksum_bytes(ChecksumKind::Crc32c, bpc, data);
    let mut wire = Vec::new();
    wire.extend_from_slice(
        &u32::try_from(4 + crcs.len() + data.len())
            .unwrap()
            .to_be_bytes(),
    );
    wire.extend_from_slice(&u16::try_from(encoded.len()).unwrap().to_be_bytes());
    wire.extend_from_slice(&encoded);
    wire.extend_from_slice(&crcs);
    wire.extend_from_slice(data);
    stream.write_all(&wire).unwrap();
    stream.flush().unwrap();
}

fn send(stream: &mut TcpStream, seqno: i64, offset: u64, data: &[u8]) {
    packet(stream, 512, seqno, offset, data, false);
}

fn finish(stream: &mut TcpStream, seqno: i64, offset: u64) {
    packet(stream, 512, seqno, offset, &[], true);
    let ack = read_ack(stream).unwrap();
    assert_eq!(ack.seqno, seqno);
    assert!(
        ack.reply.iter().all(|s| *s == Status::Success as i32),
        "{ack:?}"
    );
}

fn assert_data_and_metadata(replicas: &ReplicaSet, data: u64) {
    let got = replicas.storage().disk_space().reserved_for_replicas();
    assert!(
        got > data && got <= data + 16 * 1024,
        "reserved {got} B, expected {data} B of data plus checksum metadata"
    );
}

fn rejected(server: &Server, op: &OpWriteBlockProto) {
    let mut client = server.connect();
    request(&mut client, op);
    let response =
        BlockOpResponseProto::decode(read_delimited(&mut client).unwrap().as_slice()).unwrap();
    assert_eq!(response.status, Status::Error as i32, "{response:?}");
    assert!(
        response
            .message
            .as_deref()
            .unwrap_or("")
            .contains("DiskOutOfSpaceException"),
        "{response:?}"
    );
}

#[test]
fn small_volume_reserves_and_releases_on_finalize_abort_and_restart() {
    let dir = Temp::new("lifecycle");
    let server = Server::start(&dir.0, true, None);
    let space = server.replicas.storage().disk_space().clone();
    space.set_fake(4 * MIB, 0);

    rejected(&server, &write_op(1, STAGE_CREATE, 5 * MIB));
    assert!(!server.replicas.storage().rbw_file(1).unwrap().exists());
    assert_eq!(server.reserved(), 0);

    let mut first = begin(&server, &write_op(2, STAGE_CREATE, 2 * MIB));
    assert_eq!(server.reserved(), 2 * MIB);
    // Concurrent writers cannot both reserve the same free space.
    rejected(&server, &write_op(3, STAGE_CREATE, 2 * MIB));

    send(&mut first, 0, 0, &[7; 512]);
    expect_success(&mut first);
    assert_data_and_metadata(&server.replicas, 2 * MIB - 512);
    let report = space
        .report(server.replicas.storage().root_path(), || {
            server.replicas.allocated_bytes()
        })
        .unwrap();
    assert_eq!(report.reserved_for_replicas, server.reserved());
    // Written data and its checksum may not be in the cached count.
    assert!(report.available <= 2 * MIB + 512);

    finish(&mut first, 1, 512);
    wait_reserved(&server.replicas, 0);
    assert_eq!(
        fs::read(server.replicas.storage().block_file(2).unwrap()).unwrap(),
        vec![7; 512]
    );

    let mut aborted = begin(&server, &write_op(4, STAGE_CREATE, 3 * MIB));
    send(&mut aborted, 0, 0, &[8; 512]);
    expect_success(&mut aborted);
    assert_data_and_metadata(&server.replicas, 3 * MIB - 512);
    drop(aborted);
    wait_reserved(&server.replicas, 0);

    let mut open = begin(&server, &write_op(6, STAGE_CREATE, MIB));
    send(&mut open, 0, 0, &[9; 512]);
    expect_success(&mut open);
    assert_data_and_metadata(&server.replicas, MIB - 512);
    drop(open);
    drop(first);
    drop(server);
    drop(space);

    let restarted = Server::start(&dir.0, true, None);
    restarted
        .replicas
        .storage()
        .disk_space()
        .set_fake(4 * MIB, 0);
    assert_eq!(restarted.reserved(), 0);
    assert_eq!(
        fs::read(restarted.replicas.storage().rbw_file(6).unwrap()).unwrap(),
        vec![9; 512]
    );
    let mut recovery = write_op(6, STAGE_STREAMING_RECOVERY, MIB);
    recovery.min_bytes_rcvd = 512;
    recovery.latest_generation_stamp = 1002;
    let mut client = begin(&restarted, &recovery);
    assert_eq!(restarted.reserved(), MIB - 512);
    send(&mut client, 0, 512, &[10; 512]);
    expect_success(&mut client);
    finish(&mut client, 1, 1024);
    wait_reserved(&restarted.replicas, 0);
}

#[test]
fn writes_past_the_reserved_block_extend_or_fail() {
    let dir = Temp::new("growth");
    let server = Server::start(&dir.0, false, None);
    server
        .replicas
        .storage()
        .disk_space()
        .set_fake(128 * 1024, 0);

    let mut client = begin(&server, &write_op(11, STAGE_CREATE, 1024));
    send(&mut client, 0, 0, &[1; 1024]);
    expect_success(&mut client);
    send(&mut client, 1, 1024, &[2; 1024]);
    expect_success(&mut client);
    assert_eq!(
        fs::metadata(server.replicas.storage().rbw_file(11).unwrap())
            .unwrap()
            .len(),
        2048
    );

    server
        .replicas
        .storage()
        .disk_space()
        .set_fake(128 * 1024, 128 * 1024 - 8192);
    let err_data = vec![3; 16 * 1024];
    send(&mut client, 2, 2048, &err_data);
    let ack = read_ack(&mut client).unwrap();
    assert_eq!(ack.seqno, 2);
    assert_eq!(ack.reply, vec![Status::Error as i32]);
    wait_reserved(&server.replicas, 0);
    assert_eq!(
        fs::metadata(server.replicas.storage().rbw_file(11).unwrap())
            .unwrap()
            .len(),
        2048
    );
}

#[test]
fn reserved_space_and_percentage_calculators_limit_writes() {
    let dir = Temp::new("config");
    let server = Server::start(&dir.0, false, None);
    let storage = server.replicas.storage();
    let space = storage.disk_space();
    space.set_fake(10 * MIB, MIB);

    let configure = |pairs: &[(&str, &str)]| {
        let extra: std::collections::BTreeMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        space
            .configure(&extra, storage.root_path(), &dir.0.to_string_lossy())
            .unwrap();
    };
    configure(&[("dfs.datanode.du.reserved", "4m")]);
    rejected(&server, &write_op(21, STAGE_CREATE, 6 * MIB));
    let report = space.report(storage.root_path(), || 0).unwrap();
    assert_eq!(report.capacity, 6 * MIB);
    assert_eq!(report.available, 6 * MIB);

    // The default calculator is absolute, as in Hadoop.
    configure(&[("dfs.datanode.du.reserved.pct", "50")]);
    assert_eq!(space.report(storage.root_path(), || 0).unwrap().reserved, 0);

    let calc = "dfs.datanode.du.reserved.calculator";
    for (name, expected) in [
        ("ReservedSpaceCalculatorPercentage", 5),
        ("ReservedSpaceCalculatorConservative", 5),
        ("ReservedSpaceCalculatorAggressive", 2),
    ] {
        let class = name.to_string();
        configure(&[
            (calc, &class),
            ("dfs.datanode.du.reserved", "2m"),
            ("dfs.datanode.du.reserved.pct", "50"),
        ]);
        assert_eq!(
            space.report(storage.root_path(), || 0).unwrap().reserved,
            expected * MIB
        );
    }

    let specific = format!("dfs.datanode.du.reserved.{}", dir.0.display());
    configure(&[("dfs.datanode.du.reserved", "1m"), (&specific, "8m")]);
    rejected(&server, &write_op(22, STAGE_CREATE, 3 * MIB));
    let ok = begin(&server, &write_op(23, STAGE_CREATE, MIB));
    drop(ok);
    wait_reserved(&server.replicas, 0);
}

enum AckFault {
    None,
    /// Index of the packet whose acknowledgment gets a wrong sequence number.
    At(usize, i64),
}

fn run_pipeline(block: u64, encrypted: bool, fault: AckFault) {
    let dir = Temp::new(&format!("ack-{block}"));
    let security = encrypted.then(|| pqe_security(hdfs_pqe::PqeCipher::Aes256Gcm));
    if let Some(security) = &security {
        hdfs_pqe::install_transfer_security(security.clone());
    }
    let server = Server::start(&dir.0, false, security.clone());
    server.replicas.storage().disk_space().set_fake(8 * MIB, 0);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let tail_port = listener.local_addr().unwrap().port();
    let tail_security = security.clone();
    let fails = matches!(fault, AckFault::At(..));
    let fault_index = match fault {
        AckFault::At(index, _) => Some(index),
        AckFault::None => None,
    };

    let tail = thread::spawn(move || {
        let (sock, _) = listener.accept().unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut stream = match &tail_security {
            Some(security) => hdfs_pqe::maybe_encrypt_server_stream_with(sock, security).unwrap(),
            None => hdfs_pqe::TransferStream::plain(sock),
        };
        let mut prefix = [0u8; 3];
        stream.read_exact(&mut prefix).unwrap();
        let _ = read_delimited(&mut stream).unwrap();
        write_response(&mut stream, Status::Success, None, None, None).unwrap();
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut packets = PacketReader::new(&mut reader, ChecksumKind::Crc32c, 512)
            .unwrap()
            .for_block_writes();
        let mut seen = Vec::new();
        while let Ok(Some(pkt)) = packets.read_packet() {
            let index = seen.len();
            seen.push(pkt.seqno);
            let mut ack = pkt.seqno;
            if let AckFault::At(at, wrong) = fault {
                if at == index {
                    ack = wrong;
                }
            }
            if index == 0 {
                write_ack(&mut stream, -2, &[Status::OobRestart as i32]).unwrap();
            }
            if write_ack(&mut stream, ack, &[Status::Success as i32]).is_err()
                || pkt.last_in_block
                || fault_index == Some(index)
            {
                break;
            }
        }
        seen
    });

    let connect = || {
        let sock = server.connect();
        match &security {
            Some(security) => hdfs_pqe::maybe_encrypt_client_stream_with(sock, security).unwrap(),
            None => hdfs_pqe::TransferStream::plain(sock),
        }
    };
    let nodes = [
        transfer_node(server.port, "head"),
        transfer_node(tail_port, "tail"),
    ];
    let mut op = write_op(block, STAGE_CREATE, 64 * 1024);
    op.targets = write_request("test", "BP-reserve", block, 1001, 64 * 1024, 512, &nodes).targets;
    op.pipeline_size = 2;
    let mut client = connect();
    request(&mut client, &op);
    assert_eq!(
        read_response_status(&mut client).unwrap(),
        Status::Success as i32
    );

    // Sequence number 2 is absent, as after an empty hsync that skips one.
    let script: [(i64, u64, usize, bool); 5] = [
        (0, 0, 512, false),
        (-1, 512, 0, false),
        (1, 512, 512, false),
        (3, 1024, 0, false),
        (4, 1024, 0, true),
    ];
    for (index, (seqno, offset, len, last)) in script.iter().copied().enumerate() {
        packet(&mut client, 512, seqno, offset, &vec![5; len], last);
        let mut ack = read_ack(&mut client).unwrap();
        if index == 0 {
            assert_eq!(ack.seqno, -2);
            assert_eq!(ack.reply, vec![Status::OobRestart as i32]);
            ack = read_ack(&mut client).unwrap();
        }
        assert_eq!(ack.seqno, seqno);
        if fault_index == Some(index) {
            assert_eq!(
                ack.reply,
                vec![Status::Success as i32, Status::Error as i32]
            );
            break;
        }
        assert_eq!(ack.reply, vec![Status::Success as i32; 2], "{ack:?}");
    }
    drop(client);
    let seen = tail.join().unwrap();
    assert_eq!(
        seen.len(),
        fault_index.map_or(script.len(), |index| index + 1)
    );
    wait_reserved(&server.replicas, 0);

    let finalized = server.replicas.storage().block_file(block).unwrap();
    assert_eq!(finalized.exists(), !fails);
    if fails {
        // On the error ACK the client rebuilds the pipeline without the bad
        // downstream DataNode and sends the remaining bytes.
        let path = server.replicas.storage().rbw_file(block).unwrap();
        let data = fs::read(path).unwrap();
        let mut op = write_op(block, STAGE_STREAMING_RECOVERY, 64 * 1024);
        op.latest_generation_stamp = 1002;
        op.min_bytes_rcvd = data.len() as u64;
        let mut recovery = connect();
        request(&mut recovery, &op);
        assert_eq!(
            read_response_status(&mut recovery).unwrap(),
            Status::Success as i32
        );
        if data.len() < 1024 {
            packet(
                &mut recovery,
                512,
                0,
                data.len() as u64,
                &vec![5; 1024 - data.len()],
                false,
            );
            assert_eq!(
                read_ack(&mut recovery).unwrap().reply,
                vec![Status::Success as i32]
            );
        }
        packet(&mut recovery, 512, 1, 1024, &[], true);
        assert_eq!(
            read_ack(&mut recovery).unwrap().reply,
            vec![Status::Success as i32]
        );
        drop(recovery);
        wait_reserved(&server.replicas, 0);
    }
    assert_eq!(fs::read(finalized).unwrap(), vec![5; 1024]);
    drop(server);
}

#[test]
fn downstream_acks_accept_skipped_hsync_and_heartbeat_sequences() {
    let _guard = SECURITY_LOCK.lock().unwrap_or_else(|err| err.into_inner());
    reset_transfer_security();
    run_pipeline(31, false, AckFault::None);
    reset_transfer_security();
}

#[test]
fn downstream_ack_mismatch_fails_and_the_pipeline_recovers() {
    let _guard = SECURITY_LOCK.lock().unwrap_or_else(|err| err.into_inner());
    reset_transfer_security();
    run_pipeline(32, false, AckFault::At(0, 1));
    run_pipeline(33, false, AckFault::At(1, 0));
    run_pipeline(34, false, AckFault::At(3, 2));
    run_pipeline(35, false, AckFault::At(4, 3));
    reset_transfer_security();
}

#[test]
fn encrypted_downstream_ack_mismatch_fails_and_the_pipeline_recovers() {
    // Downstream connections use process-wide transfer security. Run this
    // test in its own process so parallel tests keep plaintext connections.
    const CHILD: &str = "HDFS_RS_ENCRYPTED_ACK_TEST_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "data_xceiver::tests::reserve_ack_tests::encrypted_downstream_ack_mismatch_fails_and_the_pipeline_recovers",
                "--test-threads=1",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "encrypted ACK test failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let _guard = SECURITY_LOCK.lock().unwrap_or_else(|err| err.into_inner());
    reset_transfer_security();
    run_pipeline(36, true, AckFault::None);
    reset_transfer_security();
    run_pipeline(37, true, AckFault::At(2, 9));
    reset_transfer_security();
}

#[test]
fn oversized_writes_stream_checksums_and_remain_readable() {
    for native in [false, true] {
        let dir = Temp::new(if native {
            "stream-native"
        } else {
            "stream-java"
        });
        let server = Server::start(&dir.0, native, None);
        let bpc = 2u32;
        // More than two checksum windows, ending in a partial chunk.
        let data: Vec<u8> = (0..1_200_001usize).map(|i| (i % 251) as u8).collect();
        let mut op = write_op(41, STAGE_CREATE, data.len() as u64);
        op.requested_checksum.bytes_per_checksum = bpc;
        let mut client = begin(&server, &op);
        let mut offset = 0usize;
        let mut seqno = 0i64;
        for chunk in data.chunks(32 * 1024) {
            packet(&mut client, bpc, seqno, offset as u64, chunk, false);
            offset += chunk.len();
            seqno += 1;
            let ack = read_ack(&mut client).unwrap();
            assert_eq!(ack.reply, vec![Status::Success as i32], "native={native}");
        }
        assert!(server.replicas.live_checksums_streamed(41));

        let expected = checksum_bytes(ChecksumKind::Crc32c, bpc, &data);
        let (_, side) = server
            .replicas
            .live_sidecar_for_read(41, 600_000, 100)
            .unwrap();
        assert_eq!(side.len, data.len() as u64);
        let index = (600_000 / bpc as usize) * 4;
        let at = index - side.crc_base;
        assert_eq!(&side.crcs[at..at + 4], &expected[index..index + 4]);
        let (_, whole) = server.replicas.live_sidecar(41).unwrap();
        assert_eq!(whole.crcs, expected, "native={native}");

        packet(&mut client, bpc, seqno, data.len() as u64, &[], true);
        expect_success(&mut client);
        let final_side =
            replica::read_sidecar(&server.replicas.storage().sidecar_file(41).unwrap()).unwrap();
        assert_eq!(final_side.crcs, expected, "native={native}");
        assert_eq!(
            fs::read(server.replicas.storage().block_file(41).unwrap()).unwrap(),
            data
        );
        drop(client);
        wait_reserved(&server.replicas, 0);
    }
}

#[test]
fn deleted_replica_releases_its_reservation() {
    let dir = Temp::new("delete");
    let server = Server::start(&dir.0, false, None);
    server.replicas.storage().disk_space().set_fake(4 * MIB, 0);
    let mut client = begin(&server, &write_op(51, STAGE_CREATE, MIB));
    send(&mut client, 0, 0, &[1; 512]);
    expect_success(&mut client);
    assert!(server.reserved() > 0);
    assert!(server.replicas.invalidate(51));
    wait_reserved(&server.replicas, 0);
    send(&mut client, 1, 512, &[2; 512]);
    let ack = read_ack(&mut client).unwrap();
    assert_eq!(ack.reply, vec![Status::Error as i32]);
}
