use hmac::{KeyInit, Mac};
use sha2::{Digest, Sha384, Sha512};

use crate::error::PqeError;

/// Cryptographically strong random bytes from the OS CSPRNG.
pub fn random_bytes(len: usize) -> Result<Vec<u8>, PqeError> {
    let mut out = vec![0u8; len];
    getrandom::fill(&mut out).map_err(|err| PqeError::identity(format!("CSPRNG failed: {err}")))?;
    Ok(out)
}

/// SHA-384 digest.
#[must_use]
pub fn sha384(data: &[u8]) -> [u8; 48] {
    Sha384::digest(data).into()
}

/// SHA-512 digest.
#[must_use]
pub fn sha512(data: &[u8]) -> [u8; 64] {
    Sha512::digest(data).into()
}

/// HMAC-SHA-512.
pub fn hmac_sha512(key: &[u8], data: &[u8]) -> Result<[u8; 64], PqeError> {
    let mut mac = <hmac::Hmac<Sha512> as KeyInit>::new_from_slice(key)
        .map_err(|_| PqeError::identity("HMAC-SHA-512 key is invalid"))?;
    mac.update(data);
    Ok(mac.finalize().into_bytes().into())
}

/// Verify HMAC-SHA-512 in constant time.
pub fn hmac_sha512_verify(key: &[u8], data: &[u8], tag: &[u8]) -> Result<(), PqeError> {
    let mut mac = <hmac::Hmac<Sha512> as KeyInit>::new_from_slice(key)
        .map_err(|_| PqeError::identity("HMAC-SHA-512 key is invalid"))?;
    mac.update(data);
    mac.verify_slice(tag)
        .map_err(|_| PqeError::handshake("HMAC-SHA-512 verification failed"))
}

/// HKDF-SHA-512 expand to `out.len()` bytes.
pub fn hkdf_sha512(salt: &[u8], ikm: &[u8], info: &[u8], out: &mut [u8]) -> Result<(), PqeError> {
    let hk = hkdf::Hkdf::<Sha512>::new(Some(salt), ikm);
    hk.expand(info, out)
        .map_err(|_| PqeError::handshake("HKDF-SHA-512 expand failed"))
}

/// Domain-separated SHA-512 used for handshake transcripts and signatures.
#[must_use]
pub fn transcript_hash(domain: &[u8], parts: &[&[u8]]) -> [u8; 64] {
    let mut hasher = Sha512::new();
    hasher.update(domain);
    for part in parts {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    hasher.finalize().into()
}
