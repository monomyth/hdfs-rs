#![cfg(test)]

use std::fs;
use std::net::IpAddr;
use std::thread;

use hdfs_datanode::{serve_domain_connection, BlockStorage, ReplicaSet, ShortCircuitRegistry};
use hdfs_proto::HdfsError;

use crate::blocks::{BlockLoc, DataNode};
use crate::short_circuit::{
    read_prefer_short_circuit, short_circuit_read_block, ShortCircuitClientConfig,
};

struct ShortCircuitFixture {
    dir: std::path::PathBuf,
    sock: String,
    loc: BlockLoc,
    config: ShortCircuitClientConfig,
    replicas: ReplicaSet,
    payload: Vec<u8>,
}

#[cfg(unix)]
fn start_fixture(payload: &[u8]) -> ShortCircuitFixture {
    let dir = std::env::temp_dir().join(format!(
        "hdfs-rs-client-scr-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    let sample = write_native_replica(&dir, payload);
    let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
        .prepare()
        .unwrap();
    let mut replicas = ReplicaSet::new(storage);
    replicas.set_short_circuit(ShortCircuitRegistry::enabled());
    let sock = format!(
        "/tmp/hdfs-rs-client-{}-{}-{}.sock",
        std::process::id(),
        sample.0,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let _ = fs::remove_file(&sock);
    let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    let replicas_bg = replicas.clone();
    thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(stream) = conn else { continue };
            let replicas = replicas_bg.clone();
            thread::spawn(move || {
                let _ = serve_domain_connection(stream, &replicas);
            });
        }
    });
    thread::sleep(std::time::Duration::from_millis(50));

    let loc = BlockLoc {
        pool_id: "BP-native".into(),
        block_id: sample.0,
        generation: 1001,
        offset: 0,
        length: payload.len() as u64,
        bytes_per_checksum: 512,
        locations: vec![DataNode {
            ip: "127.0.0.1".into(),
            host: "localhost".into(),
            uuid: "dn".into(),
            xfer_port: 1,
            info_port: 0,
            ipc_port: 0,
        }],
        token: None,
    };
    let config = ShortCircuitClientConfig {
        enabled: true,
        domain_socket_path: sock.clone(),
        client_name: "test".into(),
    };
    ShortCircuitFixture {
        dir,
        sock,
        loc,
        config,
        replicas,
        payload: payload.to_vec(),
    }
}

#[cfg(unix)]
impl Drop for ShortCircuitFixture {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.sock);
        let _ = fs::remove_dir_all(&self.dir);
    }
}

#[cfg(unix)]
fn wait_for_segment_count(replicas: &ReplicaSet, expect: usize) {
    for _ in 0..100 {
        if replicas.short_circuit().segment_count() == expect {
            return;
        }
        thread::sleep(std::time::Duration::from_millis(20));
    }
    assert_eq!(replicas.short_circuit().segment_count(), expect);
}

#[cfg(unix)]
fn first_lan_ipv4() -> String {
    let text = fs::read_to_string("/proc/net/fib_trie").expect("fib_trie");
    let mut candidate = None;
    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed
            .strip_prefix("|-- ")
            .or_else(|| trimmed.strip_prefix("+-- "))
        {
            candidate = rest.split_whitespace().next().map(str::to_string);
            continue;
        }
        if trimmed.contains("/32 host LOCAL") {
            if let Some(raw) = candidate.as_deref() {
                if let Ok(ip) = raw.parse::<std::net::Ipv4Addr>() {
                    if !ip.is_loopback() && !ip.is_unspecified() && !ip.is_broadcast() {
                        return ip.to_string();
                    }
                }
            }
        }
    }
    panic!("this host should advertise a LAN IPv4 address");
}

#[cfg(unix)]
#[test]
fn client_short_circuit_reads_and_falls_back_to_tcp() {
    let fixture = start_fixture(b"short-circuit-bytes");
    let bytes =
        short_circuit_read_block(&fixture.config, &fixture.loc, 0, fixture.loc.length).unwrap();
    assert_eq!(bytes, fixture.payload);

    let fallback = ShortCircuitClientConfig {
        enabled: true,
        domain_socket_path: "/tmp/hdfs-rs-missing-domain.sock".into(),
        client_name: "test".into(),
    };
    let err =
        read_prefer_short_circuit(&fallback, &fixture.loc, 0, fixture.loc.length).unwrap_err();
    assert!(matches!(err, HdfsError::Protocol(_)));

    let remote = BlockLoc {
        locations: vec![DataNode {
            ip: "192.0.2.10".into(),
            host: "remote".into(),
            uuid: "dn".into(),
            xfer_port: 9866,
            info_port: 0,
            ipc_port: 0,
        }],
        ..fixture.loc.clone()
    };
    let err =
        read_prefer_short_circuit(&fixture.config, &remote, 0, fixture.loc.length).unwrap_err();
    assert!(matches!(err, HdfsError::Protocol(_)));
}

#[cfg(unix)]
#[test]
fn lan_ip_datanode_uses_short_circuit_reads() {
    let fixture = start_fixture(b"lan-ip-short-circuit");
    let lan = first_lan_ipv4();
    assert!(
        lan.parse::<IpAddr>()
            .ok()
            .is_some_and(|ip| !ip.is_loopback()),
        "{lan}"
    );
    let loc = BlockLoc {
        locations: vec![DataNode {
            ip: lan,
            host: "advertised-lan-address".into(),
            uuid: "dn".into(),
            xfer_port: 1,
            info_port: 0,
            ipc_port: 0,
        }],
        ..fixture.loc.clone()
    };
    let bytes = read_prefer_short_circuit(&fixture.config, &loc, 0, loc.length).unwrap();
    assert_eq!(bytes, fixture.payload);
}

#[cfg(unix)]
#[test]
fn short_circuit_reads_mid_chunk_offsets_and_lengths() {
    let payload: Vec<u8> = (0..1500).map(|i| (i % 251) as u8).collect();
    let fixture = start_fixture(&payload);
    let cases = [
        (100, 50),
        (500, 50),
        (512, 20),
        (1023, 10),
        (1100, 80),
        (0, 513),
        (1490, 10),
        (1, 1498),
    ];
    for (offset, length) in cases {
        let bytes =
            short_circuit_read_block(&fixture.config, &fixture.loc, offset, length).unwrap();
        let start = offset as usize;
        let end = start + length as usize;
        assert_eq!(
            bytes,
            &payload[start..end],
            "offset {offset} length {length}"
        );
    }
}

#[cfg(unix)]
#[test]
fn repeated_short_circuit_reads_do_not_leak_segments() {
    let fixture = start_fixture(b"segment-lifetime");
    for _ in 0..8 {
        let bytes =
            short_circuit_read_block(&fixture.config, &fixture.loc, 0, fixture.loc.length).unwrap();
        assert_eq!(bytes, fixture.payload);
        wait_for_segment_count(&fixture.replicas, 0);
    }
}

fn write_native_replica(dir: &std::path::Path, bytes: &[u8]) -> (u64, u64) {
    let id = 15u64;
    let generation = 1001u64;
    fs::create_dir_all(dir.join("blocks")).unwrap();
    fs::write(dir.join("blocks").join(id.to_string()), bytes).unwrap();
    let crcs = hdfs_datanode::checksum_bytes(hdfs_datanode::ChecksumKind::Crc32c, 512, bytes);
    let hex: String = crcs.iter().map(|b| format!("{b:02x}")).collect();
    fs::write(
        dir.join("blocks").join(format!("{id}.chk")),
        format!(
            "gen={generation}\nchecksum=CRC32C\nbpc=512\nlen={}\npool=BP-native\ncrcs={hex}\n",
            bytes.len()
        ),
    )
    .unwrap();
    (id, generation)
}
