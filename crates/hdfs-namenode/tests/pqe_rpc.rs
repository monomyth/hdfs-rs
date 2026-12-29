//! PQE mutual-auth RPC against the NameNode HA port.

use std::net::{TcpListener, TcpStream};
use std::sync::atomic::AtomicBool;
use std::sync::Mutex;
use std::thread;
use std::time::Duration;

static TEST_LOCK: Mutex<()> = Mutex::new(());

use hdfs_datanode::RpcClient;
use hdfs_journalnode::{encode_marker, Epoch, JournalFormat, Quorum, SegmentMarker};
use hdfs_namenode::{serve_ha, set_rpc_security, FailoverLease};
use hdfs_pqe::{
    PeerBinding, PeerRole, PqeCipher, PqeIdentityKeypair, PqeTrustStore, RpcSecurity, TrustDomain,
};
use hdfs_proto::vendor::hadoop::common::GetServiceStatusResponseProto;
use prost::Message;

fn process_user() -> String {
    if let Ok(user) = std::env::var("HADOOP_USER_NAME") {
        if !user.is_empty() {
            return user;
        }
    }
    let output = std::process::Command::new("id").arg("-un").output();
    if let Ok(output) = output {
        if output.status.success() {
            let name = String::from_utf8_lossy(&output.stdout).trim().to_string();
            if !name.is_empty() {
                return name;
            }
        }
    }
    "nobody".into()
}

fn pair() -> (RpcSecurity, RpcSecurity) {
    let client = PqeIdentityKeypair::generate();
    let server = PqeIdentityKeypair::generate();
    let mut client_trust = PqeTrustStore::new();
    client_trust.pin(server.public_key().clone());
    let mut server_trust = PqeTrustStore::new();
    server_trust
        .pin_bound(
            client.public_key().clone(),
            PeerBinding::new(
                process_user(),
                TrustDomain::Daemon,
                [PeerRole::Admin, PeerRole::Zkfc, PeerRole::DataNode],
            )
            .unwrap(),
        )
        .unwrap();
    (
        RpcSecurity::pqe(client, client_trust, PqeCipher::Aes256Gcm).unwrap(),
        RpcSecurity::pqe(server, server_trust, PqeCipher::Aes256Gcm).unwrap(),
    )
}

fn journals() -> (std::path::PathBuf, Vec<std::path::PathBuf>) {
    let scratch = std::env::temp_dir().join(format!(
        "hdfs-nn-pqe-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&scratch);
    std::fs::create_dir_all(&scratch).unwrap();
    let dirs: Vec<_> = (0..3)
        .map(|index| scratch.join(format!("jn{index}")))
        .collect();
    let quorum = Quorum::open(&dirs, "ns1", &JournalFormat::hadoop_3_5(7, "CID-pqe")).unwrap();
    quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
    quorum.start_segment(Epoch::new(1), 1).unwrap();
    quorum
        .journal(Epoch::new(1), 1, 1, &encode_marker(SegmentMarker::Start, 1))
        .unwrap();
    (scratch, dirs)
}

#[test]
fn pqe_client_can_call_get_service_status() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|err| err.into_inner());
    let (client_sec, server_sec) = pair();
    set_rpc_security(server_sec);
    let (_scratch, dirs) = journals();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let stop = AtomicBool::new(false);
    thread::spawn(move || {
        serve_ha(
            listener,
            dirs,
            "ns1".into(),
            JournalFormat::hadoop_3_5(7, "CID-pqe"),
            0,
            FailoverLease::held(),
            &stop,
        )
        .unwrap();
    });
    thread::sleep(Duration::from_millis(80));
    let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let user = process_user();
    let mut rpc = RpcClient::handshake_with_security(
        stream,
        &user,
        [3; 16],
        "org.apache.hadoop.ha.HAServiceProtocol",
        1,
        &client_sec,
    )
    .unwrap();
    let body = rpc.call("getServiceStatus", &[]).unwrap();
    let status = GetServiceStatusResponseProto::decode(body.as_slice()).unwrap();
    assert_eq!(
        status.state,
        hdfs_proto::vendor::hadoop::common::HaServiceStateProto::Standby as i32
    );

    let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut dn = RpcClient::handshake_with_security(
        stream,
        &user,
        [8; 16],
        "org.apache.hadoop.hdfs.server.protocol.DatanodeProtocol",
        1,
        &client_sec,
    )
    .unwrap();
    dn.call("versionRequest", &[]).unwrap();
}

#[test]
fn simple_client_is_rejected_when_pqe_is_required() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|err| err.into_inner());
    let (_client_sec, server_sec) = pair();
    set_rpc_security(server_sec);
    let (_scratch, dirs) = journals();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let stop = AtomicBool::new(false);
    thread::spawn(move || {
        let _ = serve_ha(
            listener,
            dirs,
            "ns1".into(),
            JournalFormat::hadoop_3_5(7, "CID-pqe"),
            0,
            FailoverLease::held(),
            &stop,
        );
    });
    thread::sleep(Duration::from_millis(80));
    let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let handshake = RpcClient::handshake(
        stream,
        "hdfs",
        [6; 16],
        "org.apache.hadoop.ha.HAServiceProtocol",
        1,
    );
    assert!(handshake.is_err() || handshake.unwrap().call("getServiceStatus", &[]).is_err());
}

#[test]
fn pqe_client_cannot_impersonate_admin_via_effective_user() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|err| err.into_inner());
    let client = PqeIdentityKeypair::generate();
    let server = PqeIdentityKeypair::generate();
    let mut client_trust = PqeTrustStore::new();
    client_trust.pin(server.public_key().clone());
    let mut server_trust = PqeTrustStore::new();
    // Client key pinned with default least-privilege Client role only.
    server_trust.pin(client.public_key().clone());
    let client_sec = RpcSecurity::pqe(client, client_trust, PqeCipher::Aes256Gcm).unwrap();
    let server_sec = RpcSecurity::pqe(server, server_trust, PqeCipher::Aes256Gcm).unwrap();
    set_rpc_security(server_sec);
    let (_scratch, dirs) = journals();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let stop = AtomicBool::new(false);
    thread::spawn(move || {
        serve_ha(
            listener,
            dirs,
            "ns1".into(),
            JournalFormat::hadoop_3_5(7, "CID-pqe"),
            0,
            FailoverLease::held(),
            &stop,
        )
        .unwrap();
    });
    thread::sleep(Duration::from_millis(80));
    let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let user = process_user();
    let mut rpc = RpcClient::handshake_with_security(
        stream,
        &user,
        [8; 16],
        "org.apache.hadoop.ha.HAServiceProtocol",
        1,
        &client_sec,
    )
    .unwrap();
    assert!(
        rpc.call("getServiceStatus", &[]).is_err(),
        "Client-role PQE key must not be able to impersonate superuser via effective_user"
    );
}
