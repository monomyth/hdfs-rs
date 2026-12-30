use ml_kem::{
    kem::{Decapsulate, Encapsulate},
    Ciphertext, EncapsulationKey1024, Kem, KeyExport, MlKem1024,
};
use zeroize::Zeroize;

use crate::channel::{PqeChannel, SessionKeys};
use crate::error::PqeError;
use crate::identity::{PqeIdentityKeypair, PqePublicKey};
use crate::kdf::{hkdf_sha512, hmac_sha512, transcript_hash};
use crate::policy::{PqeCipher, PQE_MECHANISM};
use crate::trust::PqeTrustStore;

const CLIENT_HELLO_MAGIC: &[u8; 4] = b"PQEH";
const SERVER_HELLO_MAGIC: &[u8; 4] = b"PQES";
const CLIENT_FINISH_MAGIC: &[u8; 4] = b"PQEF";
const VERSION: u8 = 1;
const NONCE_LEN: usize = 32;
const KEM_EK_LEN: usize = 1568;
const KEM_CT_LEN: usize = 1568;
const MLDSA_PK_LEN: usize = 2592;
const MLDSA_SIG_LEN: usize = 4627;
const SERVER_SIGN_DOMAIN: &[u8] = b"hdfs-pqe-v1-server-hello";
const CLIENT_SIGN_DOMAIN: &[u8] = b"hdfs-pqe-v1-client-finish";
const TRANSCRIPT_DOMAIN: &[u8] = b"hdfs-pqe-v1-transcript";

/// Mutual ML-DSA-87 authentication plus ephemeral ML-KEM-1024.
pub struct PqeSessionHandshake<'a> {
    identity: &'a PqeIdentityKeypair,
    trust: &'a PqeTrustStore,
    cipher: PqeCipher,
}

/// ClientHello bytes and the ephemeral KEM secret needed to finish.
pub struct ClientHelloState {
    pub bytes: Vec<u8>,
    dk: ml_kem::DecapsulationKey1024,
    nonce: [u8; NONCE_LEN],
}

/// Result of a completed handshake.
pub struct HandshakeResult {
    pub channel: PqeChannel,
    pub peer: PqePublicKey,
}

#[cfg(test)]
impl ClientHelloState {
    pub(crate) fn set_nonce_prefix(&mut self, prefix: &[u8]) {
        self.nonce[..prefix.len()].copy_from_slice(prefix);
        self.bytes[6..6 + prefix.len()].copy_from_slice(prefix);
    }
}

impl<'a> PqeSessionHandshake<'a> {
    #[must_use]
    pub fn new(
        identity: &'a PqeIdentityKeypair,
        trust: &'a PqeTrustStore,
        cipher: PqeCipher,
    ) -> Self {
        Self {
            identity,
            trust,
            cipher,
        }
    }

    pub fn client_hello(&self) -> Result<ClientHelloState, PqeError> {
        let (dk, ek) = MlKem1024::generate_keypair();
        let mut nonce = [0u8; NONCE_LEN];
        fill_random(&mut nonce)?;
        let mut bytes = Vec::with_capacity(4 + 1 + 1 + NONCE_LEN + MLDSA_PK_LEN + KEM_EK_LEN);
        bytes.extend_from_slice(CLIENT_HELLO_MAGIC);
        bytes.push(VERSION);
        bytes.push(self.cipher.wire_id());
        bytes.extend_from_slice(&nonce);
        bytes.extend_from_slice(self.identity.public_key().as_bytes());
        bytes.extend_from_slice(ek.to_bytes().as_slice());
        Ok(ClientHelloState { bytes, dk, nonce })
    }

    pub fn server_respond(
        &self,
        client_hello: &[u8],
    ) -> Result<(Vec<u8>, HandshakeResult), PqeError> {
        let parsed = parse_client_hello(client_hello)?;
        if parsed.cipher != self.cipher {
            return Err(PqeError::handshake(format!(
                "client offered cipher {} but this peer requires {}",
                parsed.cipher.as_str(),
                self.cipher.as_str()
            )));
        }
        if !self.trust.contains(&parsed.identity) {
            return Err(PqeError::trust(
                "client ML-DSA-87 public key is not in the PQE trust store",
            ));
        }
        let ek_bytes = ml_kem::Key::<EncapsulationKey1024>::try_from(parsed.kem_ek.as_slice())
            .map_err(|_| PqeError::handshake("ML-KEM-1024 encapsulation key length"))?;
        let ek = EncapsulationKey1024::new(&ek_bytes)
            .map_err(|_| PqeError::handshake("ML-KEM-1024 encapsulation key is invalid"))?;
        let (ct, shared) = ek.encapsulate();
        let mut nonce = [0u8; NONCE_LEN];
        fill_random(&mut nonce)?;
        let mut unsigned = Vec::new();
        unsigned.extend_from_slice(SERVER_HELLO_MAGIC);
        unsigned.push(VERSION);
        unsigned.push(self.cipher.wire_id());
        unsigned.extend_from_slice(&nonce);
        unsigned.extend_from_slice(self.identity.public_key().as_bytes());
        unsigned.extend_from_slice(ct.as_slice());
        let to_sign = transcript_hash(SERVER_SIGN_DOMAIN, &[client_hello, &unsigned]);
        let signature = self.identity.sign(&to_sign)?;
        let mut hello = unsigned;
        hello.extend_from_slice(&signature);
        // Server waits for ClientFinished before opening the channel; stash
        // the shared secret with the hello so `server_finish` can derive keys.
        let mut shared_bytes = shared.to_vec();
        let transcript = transcript_hash(
            TRANSCRIPT_DOMAIN,
            &[
                client_hello,
                &hello,
                parsed.nonce.as_slice(),
                nonce.as_slice(),
            ],
        );
        let keys = derive_keys(&shared_bytes, &transcript)?;
        shared_bytes.zeroize();
        let channel = PqeChannel::new(self.cipher, keys, false)?;
        Ok((
            hello,
            HandshakeResult {
                channel,
                peer: parsed.identity,
            },
        ))
    }

    pub fn client_finish(
        &self,
        state: ClientHelloState,
        server_hello: &[u8],
    ) -> Result<(Vec<u8>, HandshakeResult), PqeError> {
        let parsed = parse_server_hello(server_hello)?;
        if parsed.cipher != self.cipher {
            return Err(PqeError::handshake(
                "server cipher does not match the configured PQE cipher",
            ));
        }
        let server_unsigned = &server_hello[..server_hello.len() - MLDSA_SIG_LEN];
        let to_verify = transcript_hash(SERVER_SIGN_DOMAIN, &[&state.bytes, server_unsigned]);
        self.trust
            .verify_peer(&parsed.identity, &to_verify, &parsed.signature)?;
        let ct = Ciphertext::<MlKem1024>::try_from(parsed.kem_ct.as_slice())
            .map_err(|_| PqeError::handshake("ML-KEM-1024 ciphertext length"))?;
        let shared = state.dk.decapsulate(&ct);
        let mut finish = Vec::new();
        finish.extend_from_slice(CLIENT_FINISH_MAGIC);
        finish.push(VERSION);
        let to_sign = transcript_hash(
            CLIENT_SIGN_DOMAIN,
            &[&state.bytes, server_hello, finish.as_slice()],
        );
        let signature = self.identity.sign(&to_sign)?;
        finish.extend_from_slice(&signature);
        let transcript = transcript_hash(
            TRANSCRIPT_DOMAIN,
            &[
                &state.bytes,
                server_hello,
                state.nonce.as_slice(),
                parsed.nonce.as_slice(),
            ],
        );
        let mut shared_bytes = shared.to_vec();
        let keys = derive_keys(&shared_bytes, &transcript)?;
        shared_bytes.zeroize();
        let confirm = hmac_sha512(&keys.client_to_server, &transcript)?;
        finish.extend_from_slice(&confirm);
        let channel = PqeChannel::new(self.cipher, keys, true)?;
        Ok((
            finish,
            HandshakeResult {
                channel,
                peer: parsed.identity,
            },
        ))
    }

    pub fn server_finish(
        &self,
        client_hello: &[u8],
        server_hello: &[u8],
        client_finish: &[u8],
        pending: HandshakeResult,
    ) -> Result<HandshakeResult, PqeError> {
        let parsed_client = parse_client_hello(client_hello)?;
        let parsed_server = parse_server_hello(server_hello)?;
        if client_finish.len() != 4 + 1 + MLDSA_SIG_LEN + 64 {
            return Err(PqeError::handshake("ClientFinished length is invalid"));
        }
        if &client_finish[..4] != CLIENT_FINISH_MAGIC || client_finish[4] != VERSION {
            return Err(PqeError::handshake(
                "ClientFinished magic/version is invalid",
            ));
        }
        let signature = &client_finish[5..5 + MLDSA_SIG_LEN];
        let confirm = &client_finish[5 + MLDSA_SIG_LEN..];
        let prefix = &client_finish[..5];
        let to_verify = transcript_hash(CLIENT_SIGN_DOMAIN, &[client_hello, server_hello, prefix]);
        self.trust
            .verify_peer(&parsed_client.identity, &to_verify, signature)?;
        let transcript = transcript_hash(
            TRANSCRIPT_DOMAIN,
            &[
                client_hello,
                server_hello,
                parsed_client.nonce.as_slice(),
                parsed_server.nonce.as_slice(),
            ],
        );
        pending
            .channel
            .verify_client_confirm(&transcript, confirm)?;
        Ok(pending)
    }
}

struct ParsedClientHello {
    cipher: PqeCipher,
    nonce: [u8; NONCE_LEN],
    identity: PqePublicKey,
    kem_ek: Vec<u8>,
}

struct ParsedServerHello {
    cipher: PqeCipher,
    nonce: [u8; NONCE_LEN],
    identity: PqePublicKey,
    kem_ct: Vec<u8>,
    signature: Vec<u8>,
}

pub(crate) fn is_pqe_client_hello(bytes: &[u8]) -> bool {
    let expect = 4 + 1 + 1 + NONCE_LEN + MLDSA_PK_LEN + KEM_EK_LEN;
    bytes.len() == expect
        && &bytes[..4] == CLIENT_HELLO_MAGIC
        && bytes[4] == VERSION
        && PqeCipher::from_wire_id(bytes[5]).is_ok()
}

fn parse_client_hello(bytes: &[u8]) -> Result<ParsedClientHello, PqeError> {
    let expect = 4 + 1 + 1 + NONCE_LEN + MLDSA_PK_LEN + KEM_EK_LEN;
    if bytes.len() != expect {
        return Err(PqeError::handshake("ClientHello length is invalid"));
    }
    if &bytes[..4] != CLIENT_HELLO_MAGIC || bytes[4] != VERSION {
        return Err(PqeError::handshake("ClientHello magic/version is invalid"));
    }
    let cipher = PqeCipher::from_wire_id(bytes[5])?;
    let mut nonce = [0u8; NONCE_LEN];
    nonce.copy_from_slice(&bytes[6..6 + NONCE_LEN]);
    let pk_start = 6 + NONCE_LEN;
    let identity = PqePublicKey::from_bytes(&bytes[pk_start..pk_start + MLDSA_PK_LEN])?;
    let kem_ek = bytes[pk_start + MLDSA_PK_LEN..].to_vec();
    Ok(ParsedClientHello {
        cipher,
        nonce,
        identity,
        kem_ek,
    })
}

fn parse_server_hello(bytes: &[u8]) -> Result<ParsedServerHello, PqeError> {
    let expect = 4 + 1 + 1 + NONCE_LEN + MLDSA_PK_LEN + KEM_CT_LEN + MLDSA_SIG_LEN;
    if bytes.len() != expect {
        return Err(PqeError::handshake("ServerHello length is invalid"));
    }
    if &bytes[..4] != SERVER_HELLO_MAGIC || bytes[4] != VERSION {
        return Err(PqeError::handshake("ServerHello magic/version is invalid"));
    }
    let cipher = PqeCipher::from_wire_id(bytes[5])?;
    let mut nonce = [0u8; NONCE_LEN];
    nonce.copy_from_slice(&bytes[6..6 + NONCE_LEN]);
    let pk_start = 6 + NONCE_LEN;
    let identity = PqePublicKey::from_bytes(&bytes[pk_start..pk_start + MLDSA_PK_LEN])?;
    let ct_start = pk_start + MLDSA_PK_LEN;
    let kem_ct = bytes[ct_start..ct_start + KEM_CT_LEN].to_vec();
    let signature = bytes[ct_start + KEM_CT_LEN..].to_vec();
    Ok(ParsedServerHello {
        cipher,
        nonce,
        identity,
        kem_ct,
        signature,
    })
}

fn derive_keys(shared: &[u8], transcript: &[u8; 64]) -> Result<SessionKeys, PqeError> {
    let mut client_to_server = [0u8; 32];
    let mut server_to_client = [0u8; 32];
    hkdf_sha512(
        transcript,
        shared,
        b"hdfs-pqe-v1 client-to-server",
        &mut client_to_server,
    )?;
    hkdf_sha512(
        transcript,
        shared,
        b"hdfs-pqe-v1 server-to-client",
        &mut server_to_client,
    )?;
    Ok(SessionKeys {
        client_to_server,
        server_to_client,
    })
}

fn fill_random(buf: &mut [u8]) -> Result<(), PqeError> {
    getrandom::fill(buf).map_err(|err| PqeError::handshake(format!("CSPRNG failed: {err}")))
}

/// Mechanism name advertised in SASL.
#[must_use]
pub const fn mechanism_name() -> &'static str {
    PQE_MECHANISM
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trust::PqeTrustStore;

    fn pair() -> (
        PqeIdentityKeypair,
        PqeIdentityKeypair,
        PqeTrustStore,
        PqeTrustStore,
    ) {
        let client = PqeIdentityKeypair::generate();
        let server = PqeIdentityKeypair::generate();
        let mut client_trust = PqeTrustStore::new();
        client_trust.pin(server.public_key().clone());
        let mut server_trust = PqeTrustStore::new();
        server_trust.pin(client.public_key().clone());
        (client, server, client_trust, server_trust)
    }

    #[test]
    fn handshake_and_bidirectional_aead() {
        let (client, server, client_trust, server_trust) = pair();
        let client_hs = PqeSessionHandshake::new(&client, &client_trust, PqeCipher::Aes256Gcm);
        let server_hs = PqeSessionHandshake::new(&server, &server_trust, PqeCipher::Aes256Gcm);
        let hello = client_hs.client_hello().unwrap();
        let hello_bytes = hello.bytes.clone();
        let (server_hello, pending) = server_hs.server_respond(&hello_bytes).unwrap();
        let (finish, mut client_channel) = client_hs.client_finish(hello, &server_hello).unwrap();
        let mut server_done = server_hs
            .server_finish(&hello_bytes, &server_hello, &finish, pending)
            .unwrap();
        let sealed = client_channel.channel.seal(b"ping").unwrap();
        assert_eq!(server_done.channel.open(&sealed).unwrap(), b"ping");
        let reply = server_done.channel.seal(b"pong").unwrap();
        assert_eq!(client_channel.channel.open(&reply).unwrap(), b"pong");
    }

    #[test]
    fn untrusted_client_is_rejected() {
        let client = PqeIdentityKeypair::generate();
        let server = PqeIdentityKeypair::generate();
        let mut client_trust = PqeTrustStore::new();
        client_trust.pin(server.public_key().clone());
        let server_trust = PqeTrustStore::new();
        let client_hs = PqeSessionHandshake::new(&client, &client_trust, PqeCipher::Aes256Gcm);
        let server_hs = PqeSessionHandshake::new(&server, &server_trust, PqeCipher::Aes256Gcm);
        let hello = client_hs.client_hello().unwrap();
        assert!(server_hs.server_respond(&hello.bytes).is_err());
    }
}
