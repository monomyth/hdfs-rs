use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::Aes256Gcm;
use chacha20poly1305::ChaCha20Poly1305;
use zeroize::Zeroize;

use crate::error::PqeError;
use crate::kdf::hmac_sha512_verify;
use crate::policy::PqeCipher;

const NONCE_LEN: usize = 12;
const TAG_LEN: usize = 16;
const MAX_FRAME: usize = 64 * 1024 * 1024;

/// Directional session keys derived by HKDF-SHA-512.
#[derive(Clone)]
pub struct SessionKeys {
    pub client_to_server: [u8; 32],
    pub server_to_client: [u8; 32],
}

impl Drop for SessionKeys {
    fn drop(&mut self) {
        self.client_to_server.zeroize();
        self.server_to_client.zeroize();
    }
}

/// AEAD session with monotonic nonces and replay/truncation protection.
pub struct PqeChannel {
    cipher: PqeCipher,
    send_key: [u8; 32],
    recv_key: [u8; 32],
    send_seq: u64,
    recv_seq: u64,
}

impl PqeChannel {
    pub fn new(cipher: PqeCipher, keys: SessionKeys, client: bool) -> Result<Self, PqeError> {
        let (send_key, recv_key) = if client {
            (keys.client_to_server, keys.server_to_client)
        } else {
            (keys.server_to_client, keys.client_to_server)
        };
        Ok(Self {
            cipher,
            send_key,
            recv_key,
            send_seq: 0,
            recv_seq: 0,
        })
    }

    pub(crate) fn verify_client_confirm(
        &self,
        transcript: &[u8; 64],
        confirm: &[u8],
    ) -> Result<(), PqeError> {
        hmac_sha512_verify(&self.recv_key, transcript, confirm)
    }

    /// Seal one RPC payload. Output is `nonce || ciphertext || tag`.
    pub fn seal(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, PqeError> {
        if plaintext.len() > MAX_FRAME {
            return Err(PqeError::channel("PQE frame exceeds the maximum length"));
        }
        let nonce_bytes = nonce_from_seq(self.send_seq);
        let mut sealed = Vec::with_capacity(NONCE_LEN + plaintext.len() + TAG_LEN);
        sealed.extend_from_slice(&nonce_bytes);
        let ciphertext = aead_encrypt(self.cipher, &self.send_key, &nonce_bytes, plaintext)?;
        sealed.extend_from_slice(&ciphertext);
        self.send_seq = self
            .send_seq
            .checked_add(1)
            .ok_or_else(|| PqeError::channel("PQE send sequence exhausted"))?;
        Ok(sealed)
    }

    /// Open one sealed payload. Rejects truncation, tamper, and replay.
    pub fn open(&mut self, sealed: &[u8]) -> Result<Vec<u8>, PqeError> {
        if sealed.len() < NONCE_LEN + TAG_LEN {
            return Err(PqeError::channel("PQE frame is truncated"));
        }
        let nonce_bytes: [u8; NONCE_LEN] = sealed[..NONCE_LEN]
            .try_into()
            .map_err(|_| PqeError::channel("PQE nonce is truncated"))?;
        let expected = nonce_from_seq(self.recv_seq);
        if nonce_bytes != expected {
            return Err(PqeError::channel(
                "PQE nonce is not the next monotonic sequence value",
            ));
        }
        let plaintext = aead_decrypt(
            self.cipher,
            &self.recv_key,
            &nonce_bytes,
            &sealed[NONCE_LEN..],
        )?;
        self.recv_seq = self
            .recv_seq
            .checked_add(1)
            .ok_or_else(|| PqeError::channel("PQE receive sequence exhausted"))?;
        Ok(plaintext)
    }

    /// Split into independent send and receive halves for cloned sockets.
    #[must_use]
    pub fn split(self) -> (PqeSender, PqeReceiver) {
        (
            PqeSender {
                cipher: self.cipher,
                key: self.send_key,
                seq: self.send_seq,
            },
            PqeReceiver {
                cipher: self.cipher,
                key: self.recv_key,
                seq: self.recv_seq,
            },
        )
    }
}

impl Drop for PqeChannel {
    fn drop(&mut self) {
        self.send_key.zeroize();
        self.recv_key.zeroize();
    }
}

/// Encrypting half of a [`PqeChannel`].
pub struct PqeSender {
    cipher: PqeCipher,
    key: [u8; 32],
    seq: u64,
}

impl PqeSender {
    pub fn seal(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, PqeError> {
        if plaintext.len() > MAX_FRAME {
            return Err(PqeError::channel("PQE frame exceeds the maximum length"));
        }
        let nonce_bytes = nonce_from_seq(self.seq);
        let mut sealed = Vec::with_capacity(NONCE_LEN + plaintext.len() + TAG_LEN);
        sealed.extend_from_slice(&nonce_bytes);
        sealed.extend_from_slice(&aead_encrypt(
            self.cipher,
            &self.key,
            &nonce_bytes,
            plaintext,
        )?);
        self.seq = self
            .seq
            .checked_add(1)
            .ok_or_else(|| PqeError::channel("PQE send sequence exhausted"))?;
        Ok(sealed)
    }
}

impl Drop for PqeSender {
    fn drop(&mut self) {
        self.key.zeroize();
    }
}

/// Decrypting half of a [`PqeChannel`].
pub struct PqeReceiver {
    cipher: PqeCipher,
    key: [u8; 32],
    seq: u64,
}

impl PqeReceiver {
    pub fn open(&mut self, sealed: &[u8]) -> Result<Vec<u8>, PqeError> {
        if sealed.len() < NONCE_LEN + TAG_LEN {
            return Err(PqeError::channel("PQE frame is truncated"));
        }
        let nonce_bytes: [u8; NONCE_LEN] = sealed[..NONCE_LEN]
            .try_into()
            .map_err(|_| PqeError::channel("PQE nonce is truncated"))?;
        if nonce_bytes != nonce_from_seq(self.seq) {
            return Err(PqeError::channel(
                "PQE nonce is not the next monotonic sequence value",
            ));
        }
        let plaintext = aead_decrypt(self.cipher, &self.key, &nonce_bytes, &sealed[NONCE_LEN..])?;
        self.seq = self
            .seq
            .checked_add(1)
            .ok_or_else(|| PqeError::channel("PQE receive sequence exhausted"))?;
        Ok(plaintext)
    }
}

impl Drop for PqeReceiver {
    fn drop(&mut self) {
        self.key.zeroize();
    }
}

fn nonce_from_seq(seq: u64) -> [u8; NONCE_LEN] {
    let mut nonce = [0u8; NONCE_LEN];
    nonce[4..].copy_from_slice(&seq.to_be_bytes());
    nonce
}

fn aead_encrypt(
    cipher: PqeCipher,
    key: &[u8; 32],
    nonce: &[u8; NONCE_LEN],
    plaintext: &[u8],
) -> Result<Vec<u8>, PqeError> {
    match cipher {
        PqeCipher::Aes256Gcm => {
            let cipher = Aes256Gcm::new_from_slice(key)
                .map_err(|_| PqeError::channel("AES-256-GCM key is invalid"))?;
            let nonce = aes_gcm::Nonce::<aes_gcm::aead::consts::U12>::try_from(nonce.as_slice())
                .map_err(|_| PqeError::channel("AES-256-GCM nonce is invalid"))?;
            cipher
                .encrypt(&nonce, plaintext)
                .map_err(|_| PqeError::channel("AES-256-GCM seal failed"))
        }
        PqeCipher::ChaCha20Poly1305 => {
            let cipher = ChaCha20Poly1305::new_from_slice(key)
                .map_err(|_| PqeError::channel("ChaCha20-Poly1305 key is invalid"))?;
            let nonce = chacha20poly1305::Nonce::try_from(nonce.as_slice())
                .map_err(|_| PqeError::channel("ChaCha20-Poly1305 nonce is invalid"))?;
            cipher
                .encrypt(&nonce, plaintext)
                .map_err(|_| PqeError::channel("ChaCha20-Poly1305 seal failed"))
        }
    }
}

fn aead_decrypt(
    cipher: PqeCipher,
    key: &[u8; 32],
    nonce: &[u8; NONCE_LEN],
    ciphertext: &[u8],
) -> Result<Vec<u8>, PqeError> {
    match cipher {
        PqeCipher::Aes256Gcm => {
            let cipher = Aes256Gcm::new_from_slice(key)
                .map_err(|_| PqeError::channel("AES-256-GCM key is invalid"))?;
            let nonce = aes_gcm::Nonce::<aes_gcm::aead::consts::U12>::try_from(nonce.as_slice())
                .map_err(|_| PqeError::channel("AES-256-GCM nonce is invalid"))?;
            cipher
                .decrypt(&nonce, ciphertext)
                .map_err(|_| PqeError::channel("AES-256-GCM open failed"))
        }
        PqeCipher::ChaCha20Poly1305 => {
            let cipher = ChaCha20Poly1305::new_from_slice(key)
                .map_err(|_| PqeError::channel("ChaCha20-Poly1305 key is invalid"))?;
            let nonce = chacha20poly1305::Nonce::try_from(nonce.as_slice())
                .map_err(|_| PqeError::channel("ChaCha20-Poly1305 nonce is invalid"))?;
            cipher
                .decrypt(&nonce, ciphertext)
                .map_err(|_| PqeError::channel("ChaCha20-Poly1305 open failed"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn channels(cipher: PqeCipher) -> (PqeChannel, PqeChannel) {
        let keys = SessionKeys {
            client_to_server: [7u8; 32],
            server_to_client: [9u8; 32],
        };
        (
            PqeChannel::new(cipher, keys.clone(), true).unwrap(),
            PqeChannel::new(cipher, keys, false).unwrap(),
        )
    }

    #[test]
    fn aes_round_trip_and_tamper_replay() {
        round_trip_and_reject(PqeCipher::Aes256Gcm);
    }

    #[test]
    fn chacha_round_trip_and_tamper_replay() {
        round_trip_and_reject(PqeCipher::ChaCha20Poly1305);
    }

    fn round_trip_and_reject(cipher: PqeCipher) {
        let (mut client, mut server) = channels(cipher);
        let sealed = client.seal(b"rpc-frame").unwrap();
        assert_eq!(server.open(&sealed).unwrap(), b"rpc-frame");
        let next = client.seal(b"second").unwrap();
        let mut tampered = next.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 0x01;
        assert!(server.open(&tampered).is_err());
        assert_eq!(server.open(&next).unwrap(), b"second");
        assert!(server.open(&next).is_err());
        assert!(server.open(&next[..8]).is_err());
    }
}
