use std::fs;
use std::path::Path;

use ml_dsa::{
    signature::{Keypair, Signer, Verifier},
    EncodedSignature, EncodedVerifyingKey, Generate, KeyExport, MlDsa87, Signature, SigningKey,
    VerifyingKey,
};
use zeroize::Zeroize;

use crate::error::PqeError;
use crate::kdf::transcript_hash;

const PRIVATE_PEM: &str = "HDFS PQE ML-DSA-87 PRIVATE KEY";
const PUBLIC_PEM: &str = "HDFS PQE ML-DSA-87 PUBLIC KEY";
const SIGN_DOMAIN: &[u8] = b"hdfs-pqe-v1-mldsa87";

/// ML-DSA-87 public identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PqePublicKey {
    bytes: Vec<u8>,
}

impl PqePublicKey {
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, PqeError> {
        let encoded = EncodedVerifyingKey::<MlDsa87>::try_from(bytes)
            .map_err(|_| PqeError::identity("ML-DSA-87 public key length is invalid"))?;
        let _ = VerifyingKey::<MlDsa87>::decode(&encoded);
        Ok(Self {
            bytes: bytes.to_vec(),
        })
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// SHA-512 fingerprint of the ML-DSA-87 public key bytes.
    #[must_use]
    pub fn fingerprint(&self) -> [u8; 64] {
        crate::kdf::sha512(&self.bytes)
    }

    /// Lowercase hex encoding of the SHA-512 fingerprint.
    #[must_use]
    pub fn fingerprint_hex(&self) -> String {
        let digest = self.fingerprint();
        let mut out = String::with_capacity(digest.len() * 2);
        for byte in digest {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "{byte:02x}");
        }
        out
    }

    pub fn to_pem(&self) -> String {
        pem_encode(PUBLIC_PEM, &self.bytes)
    }

    pub fn from_pem(text: &str) -> Result<Self, PqeError> {
        Self::from_bytes(&pem_decode(text, PUBLIC_PEM)?)
    }

    pub fn load(path: &Path) -> Result<Self, PqeError> {
        let bytes = fs::read(path).map_err(|err| {
            PqeError::identity(format!("cannot read public key {}: {err}", path.display()))
        })?;
        if looks_like_pem(&bytes) {
            let text = String::from_utf8(bytes)
                .map_err(|_| PqeError::identity("public key PEM is not UTF-8"))?;
            Self::from_pem(&text)
        } else {
            Self::from_bytes(&bytes)
        }
    }

    pub fn save(&self, path: &Path) -> Result<(), PqeError> {
        fs::write(path, self.to_pem()).map_err(|err| {
            PqeError::identity(format!("cannot write public key {}: {err}", path.display()))
        })
    }

    /// Verify a domain-separated ML-DSA-87 signature.
    pub fn verify(&self, message: &[u8], signature: &[u8]) -> Result<(), PqeError> {
        let encoded = EncodedVerifyingKey::<MlDsa87>::try_from(self.bytes.as_slice())
            .map_err(|_| PqeError::identity("ML-DSA-87 public key length is invalid"))?;
        let key = VerifyingKey::<MlDsa87>::decode(&encoded);
        let sig_bytes = EncodedSignature::<MlDsa87>::try_from(signature)
            .map_err(|_| PqeError::identity("ML-DSA-87 signature length is invalid"))?;
        let sig = Signature::<MlDsa87>::decode(&sig_bytes)
            .ok_or_else(|| PqeError::identity("ML-DSA-87 signature is malformed"))?;
        let digest = transcript_hash(SIGN_DOMAIN, &[message]);
        key.verify(&digest, &sig)
            .map_err(|_| PqeError::identity("ML-DSA-87 signature verification failed"))
    }
}

/// ML-DSA-87 identity keypair.
pub struct PqeIdentityKeypair {
    signing: SigningKey<MlDsa87>,
    public: PqePublicKey,
}

impl PqeIdentityKeypair {
    #[must_use]
    pub fn generate() -> Self {
        let signing = SigningKey::<MlDsa87>::generate();
        let public = PqePublicKey {
            bytes: signing.verifying_key().encode().to_vec(),
        };
        Self { signing, public }
    }

    #[must_use]
    pub fn public_key(&self) -> &PqePublicKey {
        &self.public
    }

    /// Sign `message` with domain separation.
    pub fn sign(&self, message: &[u8]) -> Result<Vec<u8>, PqeError> {
        let digest = transcript_hash(SIGN_DOMAIN, &[message]);
        Ok(self.signing.sign(&digest).encode().to_vec())
    }

    pub fn verify(&self, message: &[u8], signature: &[u8]) -> Result<(), PqeError> {
        self.public.verify(message, signature)
    }

    #[must_use]
    pub fn seed_bytes(&self) -> [u8; 32] {
        self.signing.to_bytes().into()
        // Seed is 32 bytes for ML-DSA-87.
    }

    pub fn from_seed(seed: &[u8]) -> Result<Self, PqeError> {
        let seed: [u8; 32] = seed
            .try_into()
            .map_err(|_| PqeError::identity("ML-DSA-87 seed must be 32 bytes"))?;
        let signing = SigningKey::<MlDsa87>::from_seed(&seed.into());
        let public = PqePublicKey {
            bytes: signing.verifying_key().encode().to_vec(),
        };
        Ok(Self { signing, public })
    }

    pub fn to_pem(&self) -> String {
        pem_encode(PRIVATE_PEM, &self.seed_bytes())
    }

    pub fn from_pem(text: &str) -> Result<Self, PqeError> {
        Self::from_seed(&pem_decode(text, PRIVATE_PEM)?)
    }

    pub fn load(path: &Path) -> Result<Self, PqeError> {
        let bytes = fs::read(path).map_err(|err| {
            PqeError::identity(format!(
                "cannot read identity key {}: {err}",
                path.display()
            ))
        })?;
        if looks_like_pem(&bytes) {
            let text = String::from_utf8(bytes)
                .map_err(|_| PqeError::identity("identity PEM is not UTF-8"))?;
            Self::from_pem(&text)
        } else {
            Self::from_seed(&bytes)
        }
    }

    pub fn save(&self, path: &Path) -> Result<(), PqeError> {
        fs::write(path, self.to_pem()).map_err(|err| {
            PqeError::identity(format!(
                "cannot write identity key {}: {err}",
                path.display()
            ))
        })
    }
}

impl Drop for PqeIdentityKeypair {
    fn drop(&mut self) {
        // SigningKey does not expose a mutable seed; drop is still the end of use.
        let mut marker = [0u8; 1];
        marker.zeroize();
    }
}

fn looks_like_pem(bytes: &[u8]) -> bool {
    bytes.starts_with(b"-----BEGIN ")
}

fn pem_encode(label: &str, bytes: &[u8]) -> String {
    let body = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, bytes);
    let mut out = format!("-----BEGIN {label}-----\n");
    for chunk in body.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(chunk).unwrap_or(""));
        out.push('\n');
    }
    out.push_str(&format!("-----END {label}-----\n"));
    out
}

fn pem_decode(text: &str, label: &str) -> Result<Vec<u8>, PqeError> {
    let begin = format!("-----BEGIN {label}-----");
    let end = format!("-----END {label}-----");
    let start = text
        .find(&begin)
        .ok_or_else(|| PqeError::identity(format!("PEM is missing {begin}")))?;
    let rest = &text[start + begin.len()..];
    let stop = rest
        .find(&end)
        .ok_or_else(|| PqeError::identity(format!("PEM is missing {end}")))?;
    let body: String = rest[..stop]
        .chars()
        .filter(|ch| !ch.is_whitespace())
        .collect();
    base64::Engine::decode(&base64::engine::general_purpose::STANDARD, body)
        .map_err(|_| PqeError::identity("PEM body is not valid base64"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sign_verify_and_pem_round_trip() {
        let key = PqeIdentityKeypair::generate();
        let sig = key.sign(b"identity").unwrap();
        key.verify(b"identity", &sig).unwrap();
        assert!(key.verify(b"other", &sig).is_err());
        let restored = PqeIdentityKeypair::from_pem(&key.to_pem()).unwrap();
        restored.public_key().verify(b"identity", &sig).unwrap();
        let public = PqePublicKey::from_pem(&key.public_key().to_pem()).unwrap();
        public.verify(b"identity", &sig).unwrap();
    }
}
