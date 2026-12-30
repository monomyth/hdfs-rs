use std::io::IoSlice;

#[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
use aes_gcm::aead::{AeadInOut, KeyInit};
#[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
use aes_gcm::Aes256Gcm;
#[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
use chacha20poly1305::ChaCha20Poly1305;
#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
use ring::aead::{
    Aad, LessSafeKey, Nonce as RingNonce, Tag as RingTag, UnboundKey, AES_256_GCM,
    CHACHA20_POLY1305,
};
use zeroize::Zeroize;

use crate::error::PqeError;
use crate::kdf::hmac_sha512_verify;
use crate::policy::PqeCipher;

pub(crate) const NONCE_LEN: usize = 12;
pub(crate) const TAG_LEN: usize = 16;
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

/// Pre-expanded AEAD cipher state.
///
/// On x86_64 and aarch64, uses `ring` (stitched AES-NI+PCLMULQDQ / VAES /
/// ARMv8-CE assembly) for standard NIST AES-256-GCM and RFC 8439
/// ChaCha20-Poly1305. On other architectures (such as armv7 boards), uses
/// pure-Rust `aes-gcm` / `chacha20poly1305` with zeroize-on-drop.
#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
struct AeadState {
    key: Box<LessSafeKey>,
}

#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
impl AeadState {
    fn new(cipher: PqeCipher, key: &[u8; 32]) -> Result<Self, PqeError> {
        let alg = match cipher {
            PqeCipher::Aes256Gcm => &AES_256_GCM,
            PqeCipher::ChaCha20Poly1305 => &CHACHA20_POLY1305,
        };
        let unbound =
            UnboundKey::new(alg, key).map_err(|_| PqeError::channel("PQE AEAD key is invalid"))?;
        Ok(Self {
            key: Box::new(LessSafeKey::new(unbound)),
        })
    }

    fn encrypt_in_place_detached(
        &self,
        nonce: &[u8; NONCE_LEN],
        buf: &mut [u8],
    ) -> Result<[u8; TAG_LEN], PqeError> {
        let tag = self
            .key
            .seal_in_place_separate_tag(RingNonce::assume_unique_for_key(*nonce), Aad::empty(), buf)
            .map_err(|_| PqeError::channel("PQE AEAD seal failed"))?;
        let mut out = [0u8; TAG_LEN];
        out.copy_from_slice(tag.as_ref());
        Ok(out)
    }

    fn decrypt_in_place_detached(
        &self,
        nonce: &[u8; NONCE_LEN],
        buf: &mut [u8],
        tag: &[u8; TAG_LEN],
    ) -> Result<(), PqeError> {
        self.key
            .open_in_place_separate_tag(
                RingNonce::assume_unique_for_key(*nonce),
                Aad::empty(),
                RingTag::from(*tag),
                buf,
                0..,
            )
            .map(|_| ())
            .map_err(|_| PqeError::channel("PQE AEAD authentication failed"))
    }
}

#[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
enum AeadState {
    Aes256Gcm(Box<Aes256Gcm>),
    ChaCha20Poly1305(Box<ChaCha20Poly1305>),
}

#[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
impl AeadState {
    fn new(cipher: PqeCipher, key: &[u8; 32]) -> Result<Self, PqeError> {
        match cipher {
            PqeCipher::Aes256Gcm => {
                let state = Aes256Gcm::new_from_slice(key)
                    .map_err(|_| PqeError::channel("AES-256-GCM key is invalid"))?;
                Ok(Self::Aes256Gcm(Box::new(state)))
            }
            PqeCipher::ChaCha20Poly1305 => {
                let state = ChaCha20Poly1305::new_from_slice(key)
                    .map_err(|_| PqeError::channel("ChaCha20-Poly1305 key is invalid"))?;
                Ok(Self::ChaCha20Poly1305(Box::new(state)))
            }
        }
    }

    fn encrypt_in_place_detached(
        &self,
        nonce: &[u8; NONCE_LEN],
        buf: &mut [u8],
    ) -> Result<[u8; TAG_LEN], PqeError> {
        match self {
            Self::Aes256Gcm(cipher) => {
                let nonce =
                    aes_gcm::Nonce::<aes_gcm::aead::consts::U12>::try_from(nonce.as_slice())
                        .map_err(|_| PqeError::channel("AES-256-GCM nonce is invalid"))?;
                let tag = cipher
                    .encrypt_inout_detached(&nonce, &[], buf.into())
                    .map_err(|_| PqeError::channel("AES-256-GCM seal failed"))?;
                let mut out = [0u8; TAG_LEN];
                out.copy_from_slice(tag.as_slice());
                Ok(out)
            }
            Self::ChaCha20Poly1305(cipher) => {
                let nonce = chacha20poly1305::Nonce::try_from(nonce.as_slice())
                    .map_err(|_| PqeError::channel("ChaCha20-Poly1305 nonce is invalid"))?;
                let tag = cipher
                    .encrypt_inout_detached(&nonce, &[], buf.into())
                    .map_err(|_| PqeError::channel("ChaCha20-Poly1305 seal failed"))?;
                let mut out = [0u8; TAG_LEN];
                out.copy_from_slice(tag.as_slice());
                Ok(out)
            }
        }
    }

    fn decrypt_in_place_detached(
        &self,
        nonce: &[u8; NONCE_LEN],
        buf: &mut [u8],
        tag: &[u8; TAG_LEN],
    ) -> Result<(), PqeError> {
        match self {
            Self::Aes256Gcm(cipher) => {
                let nonce =
                    aes_gcm::Nonce::<aes_gcm::aead::consts::U12>::try_from(nonce.as_slice())
                        .map_err(|_| PqeError::channel("AES-256-GCM nonce is invalid"))?;
                let tag = aes_gcm::Tag::<aes_gcm::aead::consts::U16>::try_from(tag.as_slice())
                    .map_err(|_| PqeError::channel("AES-256-GCM tag is invalid"))?;
                cipher
                    .decrypt_inout_detached(&nonce, &[], buf.into(), &tag)
                    .map_err(|_| PqeError::channel("AES-256-GCM authentication failed"))
            }
            Self::ChaCha20Poly1305(cipher) => {
                let nonce = chacha20poly1305::Nonce::try_from(nonce.as_slice())
                    .map_err(|_| PqeError::channel("ChaCha20-Poly1305 nonce is invalid"))?;
                let tag = chacha20poly1305::Tag::try_from(tag.as_slice())
                    .map_err(|_| PqeError::channel("ChaCha20-Poly1305 tag is invalid"))?;
                cipher
                    .decrypt_inout_detached(&nonce, &[], buf.into(), &tag)
                    .map_err(|_| PqeError::channel("ChaCha20-Poly1305 authentication failed"))
            }
        }
    }
}

/// AEAD session with monotonic nonces and replay/truncation protection.
pub struct PqeChannel {
    send: PqeSender,
    recv: PqeReceiver,
    recv_confirm_key: [u8; 32],
}

impl PqeChannel {
    pub fn new(cipher: PqeCipher, keys: SessionKeys, client: bool) -> Result<Self, PqeError> {
        let (mut send_key, recv_key) = if client {
            (keys.client_to_server, keys.server_to_client)
        } else {
            (keys.server_to_client, keys.client_to_server)
        };
        let send_state = AeadState::new(cipher, &send_key);
        send_key.zeroize();
        let send = PqeSender {
            state: send_state?,
            seq: 0,
        };
        let recv = PqeReceiver {
            state: AeadState::new(cipher, &recv_key)?,
            seq: 0,
        };
        Ok(Self {
            send,
            recv,
            recv_confirm_key: recv_key,
        })
    }

    pub(crate) fn verify_client_confirm(
        &self,
        transcript: &[u8; 64],
        confirm: &[u8],
    ) -> Result<(), PqeError> {
        hmac_sha512_verify(&self.recv_confirm_key, transcript, confirm)
    }

    /// Seal one RPC payload. Output is `nonce || ciphertext || tag`.
    pub fn seal(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, PqeError> {
        self.send.seal(plaintext)
    }

    /// Seal `plaintext` directly into `out` with a 4-byte big-endian length prefix:
    /// `u32_be(12 + plaintext.len() + 16) || nonce || ciphertext || tag`.
    pub(crate) fn seal_len_prefixed_into(
        &mut self,
        plaintext: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), PqeError> {
        self.send.seal_len_prefixed_into(plaintext, out)
    }

    /// Open one sealed payload. Rejects truncation, tamper, and replay.
    pub fn open(&mut self, sealed: &[u8]) -> Result<Vec<u8>, PqeError> {
        self.recv.open(sealed)
    }

    /// Open one sealed payload (`nonce || ciphertext || tag`) in place.
    /// On success, the plaintext occupies `sealed[NONCE_LEN..NONCE_LEN + plain_len]`.
    pub(crate) fn open_in_place(&mut self, sealed: &mut [u8]) -> Result<usize, PqeError> {
        self.recv.open_in_place(sealed)
    }

    /// Split into independent send and receive halves for cloned sockets.
    #[must_use]
    pub fn split(self) -> (PqeSender, PqeReceiver) {
        let mut this = self;
        let send = std::mem::replace(
            &mut this.send,
            PqeSender {
                state: AeadState::new(PqeCipher::ChaCha20Poly1305, &[0u8; 32]).unwrap(),
                seq: u64::MAX,
            },
        );
        let recv = std::mem::replace(
            &mut this.recv,
            PqeReceiver {
                state: AeadState::new(PqeCipher::ChaCha20Poly1305, &[0u8; 32]).unwrap(),
                seq: u64::MAX,
            },
        );
        (send, recv)
    }
}

impl Drop for PqeChannel {
    fn drop(&mut self) {
        self.recv_confirm_key.zeroize();
    }
}

/// Encrypting half of a [`PqeChannel`].
pub struct PqeSender {
    state: AeadState,
    seq: u64,
}

impl PqeSender {
    pub fn seal(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, PqeError> {
        if plaintext.len() > MAX_FRAME {
            return Err(PqeError::channel("PQE frame exceeds the maximum length"));
        }
        let next_seq = self
            .seq
            .checked_add(1)
            .ok_or_else(|| PqeError::channel("PQE send sequence exhausted"))?;
        let nonce_bytes = nonce_from_seq(self.seq);
        let mut sealed = Vec::with_capacity(NONCE_LEN + plaintext.len() + TAG_LEN);
        sealed.extend_from_slice(&nonce_bytes);
        sealed.extend_from_slice(plaintext);
        let tag = self
            .state
            .encrypt_in_place_detached(&nonce_bytes, &mut sealed[NONCE_LEN..])?;
        sealed.extend_from_slice(&tag);
        self.seq = next_seq;
        Ok(sealed)
    }

    pub(crate) fn seal_len_prefixed_into(
        &mut self,
        plaintext: &[u8],
        out: &mut Vec<u8>,
    ) -> Result<(), PqeError> {
        if plaintext.len() > MAX_FRAME {
            return Err(PqeError::channel("PQE frame exceeds the maximum length"));
        }
        let next_seq = self
            .seq
            .checked_add(1)
            .ok_or_else(|| PqeError::channel("PQE send sequence exhausted"))?;
        let frame_len = NONCE_LEN + plaintext.len() + TAG_LEN;
        let frame_len_u32 = u32::try_from(frame_len)
            .map_err(|_| PqeError::channel("PQE frame exceeds the maximum length"))?;
        let nonce_bytes = nonce_from_seq(self.seq);
        out.clear();
        out.reserve(4 + frame_len);
        out.extend_from_slice(&frame_len_u32.to_be_bytes());
        out.extend_from_slice(&nonce_bytes);
        let ct_start = out.len();
        out.extend_from_slice(plaintext);
        let tag = self
            .state
            .encrypt_in_place_detached(&nonce_bytes, &mut out[ct_start..])?;
        out.extend_from_slice(&tag);
        self.seq = next_seq;
        Ok(())
    }

    pub(crate) fn seal_vectored_len_prefixed_into(
        &mut self,
        bufs: &[IoSlice<'_>],
        out: &mut Vec<u8>,
    ) -> Result<usize, PqeError> {
        let mut total = 0usize;
        for b in bufs {
            total = total
                .checked_add(b.len())
                .ok_or_else(|| PqeError::channel("PQE frame exceeds the maximum length"))?;
        }
        if total > MAX_FRAME {
            return Err(PqeError::channel("PQE frame exceeds the maximum length"));
        }
        if total == 0 {
            return Ok(0);
        }
        let next_seq = self
            .seq
            .checked_add(1)
            .ok_or_else(|| PqeError::channel("PQE send sequence exhausted"))?;
        let frame_len = NONCE_LEN + total + TAG_LEN;
        let frame_len_u32 = u32::try_from(frame_len)
            .map_err(|_| PqeError::channel("PQE frame exceeds the maximum length"))?;
        let nonce_bytes = nonce_from_seq(self.seq);
        out.clear();
        out.reserve(4 + frame_len);
        out.extend_from_slice(&frame_len_u32.to_be_bytes());
        out.extend_from_slice(&nonce_bytes);
        let ct_start = out.len();
        for b in bufs {
            if !b.is_empty() {
                out.extend_from_slice(b);
            }
        }
        let tag = self
            .state
            .encrypt_in_place_detached(&nonce_bytes, &mut out[ct_start..])?;
        out.extend_from_slice(&tag);
        self.seq = next_seq;
        Ok(total)
    }
}

/// Decrypting half of a [`PqeChannel`].
pub struct PqeReceiver {
    state: AeadState,
    seq: u64,
}

impl PqeReceiver {
    pub fn open(&mut self, sealed: &[u8]) -> Result<Vec<u8>, PqeError> {
        if sealed.len() < NONCE_LEN + TAG_LEN {
            return Err(PqeError::channel("PQE frame is truncated"));
        }
        if sealed.len() > MAX_FRAME + NONCE_LEN + TAG_LEN {
            return Err(PqeError::channel("PQE frame exceeds the maximum length"));
        }
        let next_seq = self
            .seq
            .checked_add(1)
            .ok_or_else(|| PqeError::channel("PQE receive sequence exhausted"))?;
        let nonce_bytes: [u8; NONCE_LEN] = sealed[..NONCE_LEN]
            .try_into()
            .map_err(|_| PqeError::channel("PQE nonce is truncated"))?;
        if nonce_bytes != nonce_from_seq(self.seq) {
            return Err(PqeError::channel(
                "PQE nonce is not the next monotonic sequence value",
            ));
        }
        let ct_end = sealed.len() - TAG_LEN;
        let tag: [u8; TAG_LEN] = sealed[ct_end..]
            .try_into()
            .map_err(|_| PqeError::channel("PQE tag is truncated"))?;
        let mut plaintext = sealed[NONCE_LEN..ct_end].to_vec();
        self.state
            .decrypt_in_place_detached(&nonce_bytes, &mut plaintext, &tag)?;
        self.seq = next_seq;
        Ok(plaintext)
    }

    /// Decrypts `sealed` (`nonce || ciphertext || tag`) in place.
    /// Returns `plain_len`; plaintext sits at `sealed[NONCE_LEN..NONCE_LEN + plain_len]`.
    pub(crate) fn open_in_place(&mut self, sealed: &mut [u8]) -> Result<usize, PqeError> {
        if sealed.len() < NONCE_LEN + TAG_LEN {
            return Err(PqeError::channel("PQE frame is truncated"));
        }
        if sealed.len() > MAX_FRAME + NONCE_LEN + TAG_LEN {
            return Err(PqeError::channel("PQE frame exceeds the maximum length"));
        }
        let next_seq = self
            .seq
            .checked_add(1)
            .ok_or_else(|| PqeError::channel("PQE receive sequence exhausted"))?;
        let nonce_bytes: [u8; NONCE_LEN] = sealed[..NONCE_LEN]
            .try_into()
            .map_err(|_| PqeError::channel("PQE nonce is truncated"))?;
        if nonce_bytes != nonce_from_seq(self.seq) {
            return Err(PqeError::channel(
                "PQE nonce is not the next monotonic sequence value",
            ));
        }
        let ct_end = sealed.len() - TAG_LEN;
        let tag: [u8; TAG_LEN] = sealed[ct_end..]
            .try_into()
            .map_err(|_| PqeError::channel("PQE tag is truncated"))?;
        self.state
            .decrypt_in_place_detached(&nonce_bytes, &mut sealed[NONCE_LEN..ct_end], &tag)?;
        self.seq = next_seq;
        Ok(ct_end - NONCE_LEN)
    }
}

fn nonce_from_seq(seq: u64) -> [u8; NONCE_LEN] {
    let mut nonce = [0u8; NONCE_LEN];
    nonce[4..].copy_from_slice(&seq.to_be_bytes());
    nonce
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(cipher: PqeCipher) -> (PqeChannel, PqeChannel) {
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
    fn round_trip_and_tamper_detection() {
        for cipher in [PqeCipher::Aes256Gcm, PqeCipher::ChaCha20Poly1305] {
            let (mut client, mut server) = pair(cipher);
            let sealed = client.seal(b"namenode rpc payload").unwrap();
            assert_eq!(server.open(&sealed).unwrap(), b"namenode rpc payload");

            let mut tampered = client.seal(b"second frame").unwrap();
            let last = tampered.len() - 1;
            tampered[last] ^= 0x01;
            assert!(server.open(&tampered).is_err());
        }
    }

    #[test]
    fn replay_and_truncation_are_rejected() {
        let (mut client, mut server) = pair(PqeCipher::Aes256Gcm);
        let first = client.seal(b"one").unwrap();
        assert_eq!(server.open(&first).unwrap(), b"one");
        assert!(server.open(&first).is_err());
        assert!(server.open(&first[..10]).is_err());
    }

    #[test]
    fn len_prefixed_and_in_place_match_seal_open() {
        for cipher in [PqeCipher::Aes256Gcm, PqeCipher::ChaCha20Poly1305] {
            let (mut client, mut server) = pair(cipher);
            let mut wire = Vec::new();
            client
                .seal_len_prefixed_into(b"hello in-place", &mut wire)
                .unwrap();
            let wire_len = u32::from_be_bytes(wire[..4].try_into().unwrap()) as usize;
            assert_eq!(wire_len, wire.len() - 4);
            let plain_len = server.open_in_place(&mut wire[4..]).unwrap();
            assert_eq!(
                &wire[4 + NONCE_LEN..4 + NONCE_LEN + plain_len],
                b"hello in-place"
            );
        }
    }

    #[test]
    fn sequence_exhaustion_rejects_before_encrypting_or_reusing_nonce() {
        for cipher in [PqeCipher::Aes256Gcm, PqeCipher::ChaCha20Poly1305] {
            let (mut client, mut server) = pair(cipher);
            client.send.seq = u64::MAX;
            let mut out = vec![0xAA; 8];
            assert!(client.seal(b"secret").is_err());
            assert!(client.seal_len_prefixed_into(b"secret", &mut out).is_err());
            assert_eq!(out, vec![0xAA; 8]);
            assert!(client
                .send
                .seal_vectored_len_prefixed_into(&[IoSlice::new(b"secret")], &mut out)
                .is_err());
            assert_eq!(out, vec![0xAA; 8]);

            server.recv.seq = u64::MAX;
            let mut fake = vec![0u8; NONCE_LEN + 4 + TAG_LEN];
            fake[..NONCE_LEN].copy_from_slice(&nonce_from_seq(u64::MAX));
            assert!(server.open(&fake).is_err());
            assert!(server.open_in_place(&mut fake).is_err());
        }
    }

    #[test]
    fn open_in_place_leaves_buffer_untouched_on_tag_mismatch() {
        for cipher in [PqeCipher::Aes256Gcm, PqeCipher::ChaCha20Poly1305] {
            let (mut client, mut server) = pair(cipher);
            let mut sealed = client.seal(b"sensitive payload data").unwrap();
            let last = sealed.len() - 1;
            sealed[last] ^= 0x80;
            let snapshot = sealed.clone();
            assert!(server.open_in_place(&mut sealed).is_err());
            // RustCrypto leaves ciphertext untouched; ring zeroes the plaintext slice on tag failure.
            // Neither ever leaves unauthenticated plaintext in the buffer.
            let body = &sealed[NONCE_LEN..sealed.len() - TAG_LEN];
            assert!(
                sealed == snapshot || body.iter().all(|&b| b == 0),
                "tampered open_in_place must not leave unauthenticated plaintext in buffer"
            );
            assert_ne!(body, b"sensitive payload data");
            assert_eq!(server.recv.seq, 0);
        }
    }
    #[test]
    fn aead_matches_rustcrypto_wire_bytes_for_rolling_deploys() {
        use aes_gcm::aead::{AeadInOut, KeyInit};
        let keys = SessionKeys {
            client_to_server: [0x3Au8; 32],
            server_to_client: [0x5Cu8; 32],
        };
        let payload = b"rolling-deploy wire compatibility check 03fc4fb <-> perf/pqe-2";
        {
            let mut ch = PqeChannel::new(PqeCipher::Aes256Gcm, keys.clone(), true).unwrap();
            let sealed = ch.seal(payload).unwrap();
            let rc = aes_gcm::Aes256Gcm::new_from_slice(&keys.client_to_server).unwrap();
            let nonce =
                aes_gcm::Nonce::<aes_gcm::aead::consts::U12>::try_from(&sealed[..NONCE_LEN])
                    .unwrap();
            let mut expected = payload.to_vec();
            let tag = rc
                .encrypt_inout_detached(&nonce, &[], expected.as_mut_slice().into())
                .unwrap();
            assert_eq!(
                &sealed[NONCE_LEN..sealed.len() - TAG_LEN],
                expected.as_slice()
            );
            assert_eq!(&sealed[sealed.len() - TAG_LEN..], tag.as_slice());
            let mut srv = PqeChannel::new(PqeCipher::Aes256Gcm, keys.clone(), false).unwrap();
            assert_eq!(srv.open(&sealed).unwrap(), payload);
        }
        {
            let mut ch = PqeChannel::new(PqeCipher::ChaCha20Poly1305, keys.clone(), true).unwrap();
            let sealed = ch.seal(payload).unwrap();
            let rc =
                chacha20poly1305::ChaCha20Poly1305::new_from_slice(&keys.client_to_server).unwrap();
            let nonce = chacha20poly1305::Nonce::try_from(&sealed[..NONCE_LEN]).unwrap();
            let mut expected = payload.to_vec();
            let tag = rc
                .encrypt_inout_detached(&nonce, &[], expected.as_mut_slice().into())
                .unwrap();
            assert_eq!(
                &sealed[NONCE_LEN..sealed.len() - TAG_LEN],
                expected.as_slice()
            );
            assert_eq!(&sealed[sealed.len() - TAG_LEN..], tag.as_slice());
            let mut srv = PqeChannel::new(PqeCipher::ChaCha20Poly1305, keys, false).unwrap();
            assert_eq!(srv.open(&sealed).unwrap(), payload);
        }
    }
}
