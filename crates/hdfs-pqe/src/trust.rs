use std::fs;
use std::path::Path;

use crate::error::PqeError;
use crate::identity::PqePublicKey;

/// Pinned ML-DSA-87 public keys for cluster peers.
#[derive(Clone, Debug, Default)]
pub struct PqeTrustStore {
    keys: Vec<PqePublicKey>,
}

impl PqeTrustStore {
    #[must_use]
    pub fn new() -> Self {
        Self { keys: Vec::new() }
    }

    pub fn pin(&mut self, key: PqePublicKey) {
        if !self.keys.iter().any(|known| known == &key) {
            self.keys.push(key);
        }
    }

    #[must_use]
    pub fn contains(&self, key: &PqePublicKey) -> bool {
        self.keys.iter().any(|known| known == key)
    }

    /// Verify that `peer` is pinned and that `signature` is valid for `message`.
    pub fn verify_peer(
        &self,
        peer: &PqePublicKey,
        message: &[u8],
        signature: &[u8],
    ) -> Result<(), PqeError> {
        if !self.contains(peer) {
            return Err(PqeError::trust(
                "peer ML-DSA-87 public key is not in the PQE trust store",
            ));
        }
        peer.verify(message, signature)
            .map_err(|_| PqeError::trust("peer ML-DSA-87 signature is not trusted"))
    }

    pub fn load(path: &Path) -> Result<Self, PqeError> {
        let text = fs::read_to_string(path).map_err(|err| {
            PqeError::trust(format!("cannot read trust store {}: {err}", path.display()))
        })?;
        Self::from_pem_bundle(&text)
    }

    pub fn from_pem_bundle(text: &str) -> Result<Self, PqeError> {
        let mut store = Self::new();
        let mut rest = text;
        let begin = "-----BEGIN HDFS PQE ML-DSA-87 PUBLIC KEY-----";
        while let Some(start) = rest.find(begin) {
            rest = &rest[start..];
            let end_label = "-----END HDFS PQE ML-DSA-87 PUBLIC KEY-----";
            let end = rest.find(end_label).ok_or_else(|| {
                PqeError::trust("trust store PEM is truncated before the public key end marker")
            })?;
            let block = &rest[..end + end_label.len()];
            store.pin(PqePublicKey::from_pem(block)?);
            rest = &rest[end + end_label.len()..];
        }
        if store.keys.is_empty() {
            return Err(PqeError::trust(
                "trust store contains no ML-DSA-87 public keys",
            ));
        }
        Ok(store)
    }

    pub fn save(&self, path: &Path) -> Result<(), PqeError> {
        let mut text = String::new();
        for key in &self.keys {
            text.push_str(&key.to_pem());
        }
        fs::write(path, text).map_err(|err| {
            PqeError::trust(format!(
                "cannot write trust store {}: {err}",
                path.display()
            ))
        })
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.keys.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::PqeIdentityKeypair;

    #[test]
    fn untrusted_peer_is_rejected() {
        let trusted = PqeIdentityKeypair::generate();
        let stranger = PqeIdentityKeypair::generate();
        let mut store = PqeTrustStore::new();
        store.pin(trusted.public_key().clone());
        let sig = stranger.sign(b"hello").unwrap();
        assert!(store
            .verify_peer(stranger.public_key(), b"hello", &sig)
            .is_err());
        let good = trusted.sign(b"hello").unwrap();
        store
            .verify_peer(trusted.public_key(), b"hello", &good)
            .unwrap();
    }
}
