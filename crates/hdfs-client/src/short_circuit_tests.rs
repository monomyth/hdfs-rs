#![cfg(test)]

use std::fs;
use std::thread;

use hdfs_datanode::{serve_domain_connection, BlockStorage, ReplicaSet, ShortCircuitRegistry};
use hdfs_proto::HdfsError;

use crate::blocks::{BlockLoc, DataNode};
use crate::short_circuit::{
    read_prefer_short_circuit, short_circuit_read_block, ShortCircuitClientConfig,
};

#[cfg(unix)]
#[test]
fn client_short_circuit_reads_and_falls_back_to_tcp() {
    let dir = std::env::temp_dir().join(format!(
        "hdfs-rs-client-scr-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    let sample = write_native_replica(&dir, b"short-circuit-bytes");
    let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
        .prepare()
        .unwrap();
    let mut replicas = ReplicaSet::new(storage);
    replicas.set_short_circuit(ShortCircuitRegistry::enabled());
    let sock = format!(
        "/tmp/hdfs-rs-client-{}-{}.sock",
        std::process::id(),
        sample.0
    );
    let _ = fs::remove_file(&sock);
    let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
    let replicas_bg = replicas.clone();
    thread::spawn(move || {
        for conn in listener.incoming().take(8) {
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
        length: b"short-circuit-bytes".len() as u64,
        bytes_per_checksum: 512,
        locations: vec![DataNode {
            ip: "127.0.0.1".into(),
            host: "localhost".into(),
            uuid: "dn".into(),
            xfer_port: 1,
            info_port: 0,
            ipc_port: 0,
        }],
    };
    let config = ShortCircuitClientConfig {
        enabled: true,
        domain_socket_path: sock.clone(),
        client_name: "test".into(),
    };
    let bytes = short_circuit_read_block(&config, &loc, 0, loc.length).unwrap();
    assert_eq!(bytes, b"short-circuit-bytes");

    let fallback = ShortCircuitClientConfig {
        enabled: true,
        domain_socket_path: "/tmp/hdfs-rs-missing-domain.sock".into(),
        client_name: "test".into(),
    };
    let err = read_prefer_short_circuit(&fallback, &loc, 0, loc.length).unwrap_err();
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
        ..loc.clone()
    };
    let err = read_prefer_short_circuit(&config, &remote, 0, loc.length).unwrap_err();
    assert!(matches!(err, HdfsError::Protocol(_)));

    let _ = fs::remove_file(&sock);
    let _ = fs::remove_dir_all(&dir);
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
