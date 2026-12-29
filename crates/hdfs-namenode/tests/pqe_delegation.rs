//! PQE delegation tokens on the NameNode ClientProtocol port.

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
    install_presented_token, present_token, PeerBinding, PeerRole, PqeCipher, PqeIdentityKeypair,
    PqeTrustStore, RpcSecurity, TrustDomain, CLASSICAL_TOKEN_KIND, TOKEN_KIND,
};
use hdfs_proto::vendor::hadoop::common::{
    CancelDelegationTokenRequestProto, GetDelegationTokenRequestProto,
    GetDelegationTokenResponseProto, GetServiceStatusResponseProto,
    RenewDelegationTokenRequestProto, RenewDelegationTokenResponseProto, TokenProto,
};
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
                [PeerRole::Admin, PeerRole::Zkfc],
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
        "hdfs-nn-dt-{}-{}",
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
    let quorum = Quorum::open(&dirs, "ns1", &JournalFormat::hadoop_3_5(7, "CID-dt")).unwrap();
    quorum.new_epoch(Epoch::new(1), "ns1").unwrap();
    quorum.start_segment(Epoch::new(1), 1).unwrap();
    quorum
        .journal(Epoch::new(1), 1, 1, &encode_marker(SegmentMarker::Start, 1))
        .unwrap();
    (scratch, dirs)
}

fn start_nn(server_sec: RpcSecurity) -> u16 {
    set_rpc_security(server_sec);
    let (_scratch, dirs) = journals();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        let stop = AtomicBool::new(false);
        let _ = serve_ha(
            listener,
            dirs,
            "ns1".into(),
            JournalFormat::hadoop_3_5(7, "CID-dt"),
            0,
            FailoverLease::held(),
            &stop,
        );
    });
    thread::sleep(Duration::from_millis(80));
    port
}

fn connect(port: u16, client_sec: &RpcSecurity) -> RpcClient<TcpStream> {
    let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    RpcClient::handshake_with_security(
        stream,
        &process_user(),
        [9; 16],
        "org.apache.hadoop.hdfs.protocol.ClientProtocol",
        1,
        client_sec,
    )
    .unwrap()
}

fn install_promotion_proof() {
    use std::sync::atomic::{AtomicU32, Ordering};
    static GEN: AtomicU32 = AtomicU32::new(1);
    let generation = GEN.fetch_add(1, Ordering::SeqCst);
    let path = std::env::temp_dir().join(format!(
        "hdfs-nn-promotion-{}-{generation}",
        std::process::id()
    ));
    std::fs::write(&path, format!("{generation} 42\n")).unwrap();
    std::env::set_var("HDFS_NN_PROMOTION_TOKEN", &path);
}

fn promote(port: u16, client_sec: &RpcSecurity) {
    install_promotion_proof();
    let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut rpc = RpcClient::handshake_with_security(
        stream,
        &process_user(),
        [4; 16],
        "org.apache.hadoop.ha.HAServiceProtocol",
        1,
        client_sec,
    )
    .unwrap();
    rpc.call("transitionToActive", &[]).unwrap();
}

#[test]
fn pqe_issue_renew_cancel_and_present_token() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|err| err.into_inner());
    install_presented_token(None);
    let (client_sec, server_sec) = pair();
    let port = start_nn(server_sec);
    promote(port, &client_sec);
    let mut rpc = connect(port, &client_sec);
    let user = process_user();
    let body = rpc
        .call(
            "getDelegationToken",
            &GetDelegationTokenRequestProto {
                renewer: user.clone(),
            }
            .encode_to_vec(),
        )
        .unwrap();
    let token = GetDelegationTokenResponseProto::decode(body.as_slice())
        .unwrap()
        .token
        .expect("token");
    assert_eq!(token.kind, TOKEN_KIND);
    assert!(token.password.len() > 64);

    let renew = rpc
        .call(
            "renewDelegationToken",
            &RenewDelegationTokenRequestProto {
                token: token.clone(),
            }
            .encode_to_vec(),
        )
        .unwrap();
    let expiry = RenewDelegationTokenResponseProto::decode(renew.as_slice())
        .unwrap()
        .new_expiry_time;
    assert!(expiry > 0);

    install_presented_token(Some(present_token(&token)));
    let mut presented = connect(port, &client_sec);
    presented.call("getServiceStatus", &[]).ok();
    let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut ha = RpcClient::handshake_with_security(
        stream,
        &user,
        [5; 16],
        "org.apache.hadoop.ha.HAServiceProtocol",
        1,
        &client_sec,
    )
    .unwrap();
    let status =
        GetServiceStatusResponseProto::decode(ha.call("getServiceStatus", &[]).unwrap().as_slice())
            .unwrap();
    assert_eq!(
        status.state,
        hdfs_proto::vendor::hadoop::common::HaServiceStateProto::Active as i32
    );

    rpc.call(
        "cancelDelegationToken",
        &CancelDelegationTokenRequestProto {
            token: token.clone(),
        }
        .encode_to_vec(),
    )
    .unwrap();
    let mut after = connect(port, &client_sec);
    assert!(after
        .call(
            "renewDelegationToken",
            &RenewDelegationTokenRequestProto { token }.encode_to_vec(),
        )
        .is_err());
    install_presented_token(None);
}

#[test]
fn classical_token_is_rejected_on_renew() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|err| err.into_inner());
    install_presented_token(None);
    let (client_sec, server_sec) = pair();
    let port = start_nn(server_sec);
    promote(port, &client_sec);
    let mut rpc = connect(port, &client_sec);
    let classical = TokenProto {
        identifier: vec![0, 0],
        password: vec![1u8; 20],
        kind: CLASSICAL_TOKEN_KIND.into(),
        service: "nn".into(),
    };
    assert!(rpc
        .call(
            "renewDelegationToken",
            &RenewDelegationTokenRequestProto { token: classical }.encode_to_vec(),
        )
        .is_err());
}

#[test]
fn simple_auth_does_not_issue_delegation_tokens() {
    let _guard = TEST_LOCK.lock().unwrap_or_else(|err| err.into_inner());
    set_rpc_security(RpcSecurity::simple());
    let (_scratch, dirs) = journals();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let stop = AtomicBool::new(false);
    thread::spawn(move || {
        let _ = serve_ha(
            listener,
            dirs,
            "ns1".into(),
            JournalFormat::hadoop_3_5(7, "CID-dt"),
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
    let mut ha = RpcClient::handshake(
        stream,
        &process_user(),
        [1; 16],
        "org.apache.hadoop.ha.HAServiceProtocol",
        1,
    )
    .unwrap();
    ha.call("transitionToActive", &[]).unwrap();
    let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut rpc = RpcClient::handshake(
        stream,
        &process_user(),
        [2; 16],
        "org.apache.hadoop.hdfs.protocol.ClientProtocol",
        1,
    )
    .unwrap();
    assert!(rpc
        .call(
            "getDelegationToken",
            &GetDelegationTokenRequestProto {
                renewer: process_user(),
            }
            .encode_to_vec(),
        )
        .is_err());
}
