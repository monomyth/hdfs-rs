use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

use hdfs_pqe::{
    client_handshake, server_handshake, write_pqe_preamble, PqeCipher, PqeIdentityKeypair,
    PqeTrustStore, RpcSecurity,
};

fn security_pair() -> (RpcSecurity, RpcSecurity) {
    let client = PqeIdentityKeypair::generate();
    let server = PqeIdentityKeypair::generate();
    let mut client_trust = PqeTrustStore::new();
    client_trust.pin(server.public_key().clone());
    let mut server_trust = PqeTrustStore::new();
    server_trust.pin(client.public_key().clone());
    (
        RpcSecurity::pqe(client, client_trust, PqeCipher::Aes256Gcm).unwrap(),
        RpcSecurity::pqe(server, server_trust, PqeCipher::Aes256Gcm).unwrap(),
    )
}

#[test]
fn pqe_rpc_handshake_encrypts_frames() {
    let (client_sec, server_sec) = security_pair();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut preamble = [0u8; 7];
        stream.read_exact(&mut preamble).unwrap();
        let mut wrapped = server_handshake(stream, &server_sec).unwrap();
        let mut len = [0u8; 4];
        wrapped.read_exact(&mut len).unwrap();
        let n = u32::from_be_bytes(len) as usize;
        let mut body = vec![0u8; n];
        wrapped.read_exact(&mut body).unwrap();
        assert_eq!(body, b"hello-pqe");
        let reply = b"ack-pqe";
        wrapped
            .write_all(&(reply.len() as u32).to_be_bytes())
            .unwrap();
        wrapped.write_all(reply).unwrap();
        wrapped.flush().unwrap();
    });
    let mut stream = TcpStream::connect(addr).unwrap();
    write_pqe_preamble(&mut stream).unwrap();
    let mut wrapped = client_handshake(stream, &client_sec).unwrap();
    let msg = b"hello-pqe";
    wrapped
        .write_all(&(msg.len() as u32).to_be_bytes())
        .unwrap();
    wrapped.write_all(msg).unwrap();
    wrapped.flush().unwrap();
    let mut len = [0u8; 4];
    wrapped.read_exact(&mut len).unwrap();
    let n = u32::from_be_bytes(len) as usize;
    let mut body = vec![0u8; n];
    wrapped.read_exact(&mut body).unwrap();
    assert_eq!(body, b"ack-pqe");
    server.join().unwrap();
}

#[test]
fn wrong_key_is_rejected() {
    let (client_sec, _) = security_pair();
    let (_, server_sec) = security_pair();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut preamble = [0u8; 7];
        stream.read_exact(&mut preamble).unwrap();
        assert!(server_handshake(stream, &server_sec).is_err());
    });
    let mut stream = TcpStream::connect(addr).unwrap();
    write_pqe_preamble(&mut stream).unwrap();
    assert!(client_handshake(stream, &client_sec).is_err());
    server.join().unwrap();
}
