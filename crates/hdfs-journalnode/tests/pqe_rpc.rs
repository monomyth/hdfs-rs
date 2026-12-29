//! PQE mutual-auth RPC against a loopback JournalNode.

use std::fs;
use std::io::Write;
use std::net::TcpStream;
use std::thread;
use std::time::Duration;

use hdfs_datanode::RpcClient;
use hdfs_journalnode::serve_loopback_with_security;
use hdfs_pqe::{
    PeerBinding, PeerRole, PqeCipher, PqeIdentityKeypair, PqeTrustStore, RpcSecurity, TrustDomain,
};
use hdfs_proto::vendor::hadoop::hdfs::qjournal as qj;
use prost::Message;

const PROTOCOL: &str = "org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol";

fn pair() -> (RpcSecurity, RpcSecurity) {
    let client = PqeIdentityKeypair::generate();
    let server = PqeIdentityKeypair::generate();
    let mut client_trust = PqeTrustStore::new();
    client_trust.pin(server.public_key().clone());
    let mut server_trust = PqeTrustStore::new();
    server_trust
        .pin_bound(
            client.public_key().clone(),
            PeerBinding::new("hdfs", TrustDomain::Daemon, [PeerRole::NameNode]).unwrap(),
        )
        .unwrap();
    (
        RpcSecurity::pqe(client, client_trust, PqeCipher::ChaCha20Poly1305).unwrap(),
        RpcSecurity::pqe(server, server_trust, PqeCipher::ChaCha20Poly1305).unwrap(),
    )
}

#[test]
fn pqe_journalnode_answers_is_formatted() {
    let (client_sec, server_sec) = pair();
    let dir = std::env::temp_dir().join(format!("hdfs-jn-pqe-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let (rpc_addr, _) = serve_loopback_with_security(&dir, server_sec).unwrap();
    thread::sleep(Duration::from_millis(50));
    let stream = TcpStream::connect(rpc_addr).unwrap();
    let mut rpc =
        RpcClient::handshake_with_security(stream, "hdfs", [4; 16], PROTOCOL, 1, &client_sec)
            .unwrap();
    let body = rpc
        .call(
            "isFormatted",
            &qj::IsFormattedRequestProto {
                jid: qj::JournalIdProto {
                    identifier: "ns1".into(),
                },
                name_service_id: None,
            }
            .encode_to_vec(),
        )
        .unwrap();
    let formatted = qj::IsFormattedResponseProto::decode(body.as_slice()).unwrap();
    assert!(!formatted.is_formatted);
}

#[test]
fn simple_journalnode_client_is_rejected_when_pqe_is_required() {
    let (_client_sec, server_sec) = pair();
    let dir = std::env::temp_dir().join(format!("hdfs-jn-pqe-simple-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let (rpc_addr, _) = serve_loopback_with_security(&dir, server_sec).unwrap();
    thread::sleep(Duration::from_millis(50));
    let mut stream = TcpStream::connect(rpc_addr).unwrap();
    stream
        .write_all(&[b'h', b'r', b'p', b'c', 9, 0, 0])
        .unwrap();
    stream.flush().unwrap();
    let handshake = RpcClient::handshake(stream, "hdfs", [5; 16], PROTOCOL, 1);
    assert!(handshake.is_err() || handshake.unwrap().call("isFormatted", &[]).is_err());
}

#[test]
fn unprivileged_pqe_client_is_rejected_by_journalnode() {
    let client = PqeIdentityKeypair::generate();
    let server = PqeIdentityKeypair::generate();
    let mut client_trust = PqeTrustStore::new();
    client_trust.pin(server.public_key().clone());
    let mut server_trust = PqeTrustStore::new();
    // Default pin() grants Client domain/role only — not NameNode!
    server_trust.pin(client.public_key().clone());
    let client_sec = RpcSecurity::pqe(client, client_trust, PqeCipher::ChaCha20Poly1305).unwrap();
    let server_sec = RpcSecurity::pqe(server, server_trust, PqeCipher::ChaCha20Poly1305).unwrap();

    let dir = std::env::temp_dir().join(format!("hdfs-jn-pqe-unpriv-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let (rpc_addr, _) = serve_loopback_with_security(&dir, server_sec).unwrap();
    thread::sleep(Duration::from_millis(50));
    let stream = TcpStream::connect(rpc_addr).unwrap();
    let mut rpc =
        RpcClient::handshake_with_security(stream, "hdfs", [6; 16], PROTOCOL, 1, &client_sec)
            .unwrap();
    let res = rpc.call(
        "isFormatted",
        &qj::IsFormattedRequestProto {
            jid: qj::JournalIdProto {
                identifier: "ns1".into(),
            },
            name_service_id: None,
        }
        .encode_to_vec(),
    );
    assert!(
        res.is_err(),
        "Client-role PQE key must be rejected by JournalNode"
    );
}
