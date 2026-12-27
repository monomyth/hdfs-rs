//! PQE DataTransfer handshake and byte-stream wrapping.
//!
//! After TCP connect, peers exchange length-prefixed `PqeSessionHandshake`
//! messages. Later DataTransfer bytes travel as length-prefixed AEAD frames.
//! Plaintext version 28 on a required-encryption socket is a downgrade.

use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

use crate::channel::{PqeChannel, PqeReceiver, PqeSender};
use crate::error::PqeError;
use crate::handshake::PqeSessionHandshake;
use crate::policy::{AlgorithmValidator, PqeCipher};
use crate::security::RpcSecurity;

const MAX_FRAME: usize = 64 * 1024 * 1024;
const DATA_TRANSFER_VERSION: u16 = 28;

/// Process-wide DataTransfer security. Defaults keep tokens and encryption off.
#[derive(Clone)]
pub struct TransferSecurity {
    pub tokens_enabled: bool,
    pub encrypt: bool,
    pub cipher: PqeCipher,
    pub identity: Option<std::sync::Arc<crate::identity::PqeIdentityKeypair>>,
    pub trust: Option<std::sync::Arc<crate::trust::PqeTrustStore>>,
}

impl Default for TransferSecurity {
    fn default() -> Self {
        Self {
            tokens_enabled: false,
            encrypt: false,
            cipher: PqeCipher::Aes256Gcm,
            identity: None,
            trust: None,
        }
    }
}

impl TransferSecurity {
    #[must_use]
    pub fn from_rpc(
        tokens_enabled: bool,
        encrypt: bool,
        cipher: PqeCipher,
        rpc: &RpcSecurity,
    ) -> Self {
        Self {
            tokens_enabled,
            encrypt,
            cipher,
            identity: rpc.identity.clone(),
            trust: rpc.trust.clone(),
        }
    }

    fn handshake(&self) -> Result<PqeSessionHandshake<'_>, PqeError> {
        let identity = self
            .identity
            .as_deref()
            .ok_or_else(|| PqeError::config("PQE DataTransfer identity is not loaded"))?;
        let trust = self
            .trust
            .as_deref()
            .ok_or_else(|| PqeError::config("PQE DataTransfer trust store is not loaded"))?;
        Ok(PqeSessionHandshake::new(identity, trust, self.cipher))
    }
}

static TRANSFER: std::sync::RwLock<Option<TransferSecurity>> = std::sync::RwLock::new(None);

/// Install process-wide DataTransfer security.
pub fn install_transfer_security(security: TransferSecurity) {
    *TRANSFER.write().unwrap_or_else(|err| err.into_inner()) = Some(security);
}

/// Current DataTransfer security. Uninstalled processes stay unencrypted.
#[must_use]
pub fn current_transfer_security() -> TransferSecurity {
    TRANSFER
        .read()
        .unwrap_or_else(|err| err.into_inner())
        .clone()
        .unwrap_or_default()
}

/// Accept only AES-256-GCM or ChaCha20-Poly1305 cipher-suite lists.
pub fn parse_cipher_suites(raw: &str) -> Result<PqeCipher, PqeError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(PqeCipher::Aes256Gcm);
    }
    let mut chosen = None;
    for part in trimmed.split(',') {
        let name = part.trim();
        if name.is_empty() {
            continue;
        }
        AlgorithmValidator::reject_weak(name)?;
        let cipher = AlgorithmValidator::cipher(name)?;
        chosen = Some(cipher);
    }
    chosen.ok_or_else(|| {
        PqeError::policy("dfs.encrypt.data.transfer.cipher.suites is empty after parsing")
    })
}

/// Client handshake. Returns the encrypted channel.
pub fn client_transfer_handshake<S: Read + Write>(
    stream: &mut S,
    security: &TransferSecurity,
) -> Result<PqeChannel, PqeError> {
    let handshake = security.handshake()?;
    let hello = handshake.client_hello()?;
    write_frame(stream, &hello.bytes).map_err(|err| PqeError::io(err.to_string()))?;
    let server_hello = read_frame(stream).map_err(|err| PqeError::io(err.to_string()))?;
    let (finish, result) = handshake.client_finish(hello, &server_hello)?;
    write_frame(stream, &finish).map_err(|err| PqeError::io(err.to_string()))?;
    Ok(result.channel)
}

/// Server handshake. Rejects a plaintext DataTransfer version preface.
pub fn server_transfer_handshake<S: Read + Write>(
    stream: &mut S,
    security: &TransferSecurity,
) -> Result<PqeChannel, PqeError> {
    let handshake = security.handshake()?;
    let mut prefix = [0u8; 2];
    stream
        .read_exact(&mut prefix)
        .map_err(|err| PqeError::io(err.to_string()))?;
    if u16::from_be_bytes(prefix) == DATA_TRANSFER_VERSION {
        return Err(PqeError::handshake(
            "plaintext DataTransfer downgrade is rejected while dfs.encrypt.data.transfer=true",
        ));
    }
    let mut len_tail = [0u8; 2];
    stream
        .read_exact(&mut len_tail)
        .map_err(|err| PqeError::io(err.to_string()))?;
    let len = u32::from_be_bytes([prefix[0], prefix[1], len_tail[0], len_tail[1]]) as usize;
    if len == 0 || len > MAX_FRAME {
        return Err(PqeError::handshake(
            "PQE DataTransfer ClientHello length is invalid",
        ));
    }
    let mut first = vec![0u8; len];
    stream
        .read_exact(&mut first)
        .map_err(|err| PqeError::io(err.to_string()))?;
    if looks_like_weak_encryptor(&first) {
        return Err(PqeError::policy(
            "classical DataTransfer encryption handshake is rejected",
        ));
    }
    let (server_hello, pending) = handshake.server_respond(&first)?;
    write_frame(stream, &server_hello).map_err(|err| PqeError::io(err.to_string()))?;
    let finish = read_frame(stream).map_err(|err| PqeError::io(err.to_string()))?;
    let done = handshake.server_finish(&first, &server_hello, &finish, pending)?;
    Ok(done.channel)
}

/// Wrap an encrypted TCP socket so existing plaintext DataTransfer code can run.
pub fn wrap_encrypted_tcp(real: TcpStream, channel: PqeChannel) -> io::Result<TcpStream> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let local = TcpStream::connect(addr)?;
    let (peer, _) = listener.accept()?;
    local.set_nodelay(true)?;
    peer.set_nodelay(true)?;
    let (sender, receiver) = channel.split();
    let real_read = real.try_clone()?;
    let peer_read = peer.try_clone()?;
    thread::Builder::new()
        .name("pqe-xfer-out".into())
        .spawn(move || pump_plain_to_sealed(peer_read, real, sender))?;
    thread::Builder::new()
        .name("pqe-xfer-in".into())
        .spawn(move || pump_sealed_to_plain(real_read, peer, receiver))?;
    Ok(local)
}

thread_local! {
    static CLIENT_TRANSFER: std::cell::RefCell<Option<TransferSecurity>> =
        const { std::cell::RefCell::new(None) };
}

/// Override DataTransfer security for client ops on this thread.
pub fn set_client_transfer_security(security: Option<TransferSecurity>) {
    CLIENT_TRANSFER.with(|slot| *slot.borrow_mut() = security);
}

fn client_security() -> TransferSecurity {
    CLIENT_TRANSFER
        .with(|slot| slot.borrow().clone())
        .unwrap_or_else(current_transfer_security)
}

/// Client connect helper: handshake and wrap when encryption is required.
pub fn maybe_encrypt_client(stream: TcpStream) -> Result<TcpStream, PqeError> {
    maybe_encrypt_client_with(stream, &client_security())
}

/// Server accept helper: handshake and wrap when encryption is required.
pub fn maybe_encrypt_server(stream: TcpStream) -> Result<TcpStream, PqeError> {
    maybe_encrypt_server_with(stream, &current_transfer_security())
}

pub fn maybe_encrypt_client_with(
    stream: TcpStream,
    security: &TransferSecurity,
) -> Result<TcpStream, PqeError> {
    if !security.encrypt {
        return Ok(stream);
    }
    let mut stream = stream;
    let channel = client_transfer_handshake(&mut stream, security)?;
    wrap_encrypted_tcp(stream, channel).map_err(|err| PqeError::io(err.to_string()))
}

pub fn maybe_encrypt_server_with(
    stream: TcpStream,
    security: &TransferSecurity,
) -> Result<TcpStream, PqeError> {
    if !security.encrypt {
        return Ok(stream);
    }
    let mut stream = stream;
    let channel = server_transfer_handshake(&mut stream, security)?;
    wrap_encrypted_tcp(stream, channel).map_err(|err| PqeError::io(err.to_string()))
}

fn pump_plain_to_sealed(mut plain: TcpStream, mut sealed: TcpStream, mut sender: PqeSender) {
    let mut buf = [0u8; 64 * 1024];
    loop {
        match plain.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let Ok(frame) = sender.seal(&buf[..n]) else {
                    break;
                };
                if write_frame(&mut sealed, &frame).is_err() {
                    break;
                }
            }
        }
    }
}

fn pump_sealed_to_plain(mut sealed: TcpStream, mut plain: TcpStream, mut receiver: PqeReceiver) {
    while let Ok(frame) = read_frame(&mut sealed) {
        let Ok(bytes) = receiver.open(&frame) else {
            break;
        };
        if plain.write_all(&bytes).is_err() {
            break;
        }
    }
}

fn write_frame(output: &mut impl Write, payload: &[u8]) -> io::Result<()> {
    let len = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "PQE frame is too large"))?;
    output.write_all(&len.to_be_bytes())?;
    output.write_all(payload)?;
    output.flush()
}

fn read_frame(input: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    input.read_exact(&mut len_buf)?;
    // A plaintext client writes version 28 as two bytes, not a 4-byte length.
    // Callers that already consumed those bytes are handled by the server path
    // that peeks; here a short length that equals the version is still a frame
    // length, so the server handshake inspects the payload.
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "PQE DataTransfer frame length is invalid",
        ));
    }
    let mut body = vec![0u8; len];
    input.read_exact(&mut body)?;
    Ok(body)
}

fn looks_like_weak_encryptor(bytes: &[u8]) -> bool {
    let text = String::from_utf8_lossy(bytes).to_ascii_lowercase();
    text.contains("aes/ctr")
        || text.contains("aes-128")
        || text.contains("3des")
        || text.contains("rc4")
        || text.contains("aes_ctr_nopadding")
}

/// Reject a cipher name used on DataTransfer.
pub fn reject_transfer_cipher(name: &str) -> Result<PqeCipher, PqeError> {
    AlgorithmValidator::reject_weak(name)?;
    AlgorithmValidator::cipher(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::PqeIdentityKeypair;
    use crate::trust::PqeTrustStore;
    use std::net::TcpListener;

    fn security(cipher: PqeCipher) -> (TransferSecurity, TransferSecurity) {
        let client = PqeIdentityKeypair::generate();
        let server = PqeIdentityKeypair::generate();
        let mut client_trust = PqeTrustStore::new();
        client_trust.pin(server.public_key().clone());
        let mut server_trust = PqeTrustStore::new();
        server_trust.pin(client.public_key().clone());
        let client_rpc = RpcSecurity::pqe(client, client_trust, cipher).unwrap();
        let server_rpc = RpcSecurity::pqe(server, server_trust, cipher).unwrap();
        (
            TransferSecurity::from_rpc(false, true, cipher, &client_rpc),
            TransferSecurity::from_rpc(false, true, cipher, &server_rpc),
        )
    }

    fn round_trip(cipher: PqeCipher) {
        let (client_sec, server_sec) = security(cipher);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut stream = stream;
            let channel = server_transfer_handshake(&mut stream, &server_sec).unwrap();
            let mut wrapped = wrap_encrypted_tcp(stream, channel).unwrap();
            let mut buf = [0u8; 4];
            wrapped.read_exact(&mut buf).unwrap();
            wrapped.write_all(&buf).unwrap();
        });
        let stream = TcpStream::connect(addr).unwrap();
        let mut stream = stream;
        let channel = client_transfer_handshake(&mut stream, &client_sec).unwrap();
        let mut wrapped = wrap_encrypted_tcp(stream, channel).unwrap();
        wrapped.write_all(b"ping").unwrap();
        let mut buf = [0u8; 4];
        wrapped.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"ping");
        server.join().unwrap();
    }

    #[test]
    fn aes_and_chacha_transfer_round_trip() {
        round_trip(PqeCipher::Aes256Gcm);
        round_trip(PqeCipher::ChaCha20Poly1305);
    }

    #[test]
    fn cipher_suites_reject_classical_names() {
        assert!(parse_cipher_suites("AES/CTR/NoPadding").is_err());
        assert!(parse_cipher_suites("AES-128-GCM").is_err());
        assert!(parse_cipher_suites("3DES").is_err());
        assert!(parse_cipher_suites("RC4").is_err());
        assert_eq!(
            parse_cipher_suites("AES-256-GCM").unwrap(),
            PqeCipher::Aes256Gcm
        );
        assert_eq!(
            parse_cipher_suites("CHACHA20-POLY1305").unwrap(),
            PqeCipher::ChaCha20Poly1305
        );
    }
}
