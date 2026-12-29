//! PQE block access tokens.
//!
//! Identifiers carry expiry, key id, user, pool, block id, and access modes.
//! The password is HMAC-SHA-512 of the identifier. When an ML-DSA-87 identity
//! is installed, the password also carries that signature.

use hdfs_proto::vendor::hadoop::common::TokenProto;

use crate::error::PqeError;
use crate::identity::{PqeIdentityKeypair, PqePublicKey};
use crate::kdf::{hkdf_sha512, hmac_sha512, hmac_sha512_verify};

/// Hadoop token kind used on `LocatedBlockProto.blockToken`.
pub const BLOCK_TOKEN_KIND: &str = "HDFS_BLOCK_TOKEN";

const MAGIC: &[u8; 4] = b"PQBT";
const VERSION: u8 = 1;
const HMAC_LEN: usize = 64;
const KEY_LEN: usize = 64;

/// Access modes carried in a block token.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AccessMode(u8);

impl AccessMode {
    pub const READ: Self = Self(1);
    pub const WRITE: Self = Self(2);
    pub const COPY: Self = Self(4);
    pub const REPLACE: Self = Self(8);
    pub const ALL: Self = Self(1 | 2 | 4 | 8);

    #[must_use]
    pub const fn bits(self) -> u8 {
        self.0
    }

    #[must_use]
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    #[must_use]
    pub const fn from_bits(bits: u8) -> Self {
        Self(bits)
    }

    #[must_use]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }
}

/// Decoded block-token identifier.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockTokenId {
    pub expiry_ms: u64,
    pub key_id: u32,
    pub user: String,
    pub pool_id: String,
    pub block_id: u64,
    pub modes: AccessMode,
}

impl BlockTokenId {
    pub fn encode(&self) -> Result<Vec<u8>, PqeError> {
        let user = self.user.as_bytes();
        let pool = self.pool_id.as_bytes();
        if user.len() > u16::MAX as usize || pool.len() > u16::MAX as usize {
            return Err(PqeError::identity("block token identifier is too long"));
        }
        let mut out = Vec::with_capacity(4 + 1 + 8 + 4 + 2 + user.len() + 2 + pool.len() + 8 + 1);
        out.extend_from_slice(MAGIC);
        out.push(VERSION);
        out.extend_from_slice(&self.expiry_ms.to_be_bytes());
        out.extend_from_slice(&self.key_id.to_be_bytes());
        out.extend_from_slice(&(user.len() as u16).to_be_bytes());
        out.extend_from_slice(user);
        out.extend_from_slice(&(pool.len() as u16).to_be_bytes());
        out.extend_from_slice(pool);
        out.extend_from_slice(&self.block_id.to_be_bytes());
        out.push(self.modes.bits());
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, PqeError> {
        if bytes.len() < 4 + 1 + 8 + 4 + 2 {
            return Err(PqeError::identity("block token identifier is truncated"));
        }
        if &bytes[..4] != MAGIC || bytes[4] != VERSION {
            return Err(PqeError::identity(
                "block token identifier is not a PQE HMAC-SHA-512 token",
            ));
        }
        let mut at = 5;
        let expiry_ms = read_u64(bytes, &mut at)?;
        let key_id = read_u32(bytes, &mut at)?;
        let user = read_str(bytes, &mut at)?;
        let pool_id = read_str(bytes, &mut at)?;
        let block_id = read_u64(bytes, &mut at)?;
        if at >= bytes.len() {
            return Err(PqeError::identity("block token identifier is truncated"));
        }
        let modes = AccessMode::from_bits(bytes[at]);
        Ok(Self {
            expiry_ms,
            key_id,
            user,
            pool_id,
            block_id,
            modes,
        })
    }
}

/// One HMAC-SHA-512 block key, optionally followed by the NameNode ML-DSA-87 public key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockKey {
    pub key_id: u32,
    pub expiry_ms: u64,
    pub hmac_key: [u8; KEY_LEN],
    pub namenode_public: Option<PqePublicKey>,
}

impl BlockKey {
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = self.hmac_key.to_vec();
        if let Some(public) = &self.namenode_public {
            out.extend_from_slice(public.as_bytes());
        }
        out
    }

    pub fn from_bytes(key_id: u32, expiry_ms: u64, bytes: &[u8]) -> Result<Self, PqeError> {
        if bytes.len() < KEY_LEN {
            return Err(PqeError::identity(
                "block key is shorter than an HMAC-SHA-512 key",
            ));
        }
        let mut hmac_key = [0u8; KEY_LEN];
        hmac_key.copy_from_slice(&bytes[..KEY_LEN]);
        let namenode_public = if bytes.len() == KEY_LEN {
            None
        } else {
            Some(PqePublicKey::from_bytes(&bytes[KEY_LEN..])?)
        };
        Ok(Self {
            key_id,
            expiry_ms,
            hmac_key,
            namenode_public,
        })
    }
}

/// Derive a 64-byte HMAC-SHA-512 block key from a master secret.
pub fn derive_block_key(master: &[u8], key_id: u32) -> Result<[u8; KEY_LEN], PqeError> {
    let mut out = [0u8; KEY_LEN];
    let mut info = b"hdfs-pqe-v1-block-token-key".to_vec();
    info.extend_from_slice(&key_id.to_be_bytes());
    hkdf_sha512(b"hdfs-pqe-block-keys", master, &info, &mut out)?;
    Ok(out)
}

/// Issue a PQE block access token.
pub fn issue_block_token(
    key: &BlockKey,
    id: &BlockTokenId,
    signer: Option<&PqeIdentityKeypair>,
) -> Result<TokenProto, PqeError> {
    let identifier = id.encode()?;
    let mac = hmac_sha512(&key.hmac_key, &identifier)?;
    let mut password = mac.to_vec();
    if let Some(signer) = signer {
        password.extend_from_slice(&signer.sign(&identifier)?);
    }
    Ok(TokenProto {
        identifier,
        password,
        kind: BLOCK_TOKEN_KIND.into(),
        service: id.pool_id.clone(),
    })
}

/// Verify a PQE block access token against exported keys.
pub fn verify_block_token(
    token: &TokenProto,
    keys: &[BlockKey],
    pool_id: &str,
    block_id: u64,
    mode: AccessMode,
    now_ms: u64,
) -> Result<BlockTokenId, PqeError> {
    if token.identifier.is_empty() || token.password.is_empty() {
        return Err(PqeError::identity("block access token is missing"));
    }
    if !token.kind.is_empty() && token.kind != BLOCK_TOKEN_KIND {
        return Err(PqeError::identity("block access token kind is not PQE"));
    }
    let id = BlockTokenId::decode(&token.identifier)?;
    if id.expiry_ms < now_ms {
        return Err(PqeError::identity("block access token is expired"));
    }
    if id.pool_id != pool_id {
        return Err(PqeError::identity(
            "block access token pool id does not match",
        ));
    }
    if id.block_id != block_id {
        return Err(PqeError::identity(
            "block access token block id does not match",
        ));
    }
    if !id.modes.contains(mode) {
        return Err(PqeError::identity(
            "block access token does not allow this access mode",
        ));
    }
    let key = keys
        .iter()
        .find(|key| key.key_id == id.key_id)
        .ok_or_else(|| PqeError::identity("block access token key id is unknown"))?;
    if token.password.len() < HMAC_LEN {
        return Err(PqeError::identity(
            "block access token password is shorter than HMAC-SHA-512",
        ));
    }
    hmac_sha512_verify(
        &key.hmac_key,
        &token.identifier,
        &token.password[..HMAC_LEN],
    )?;
    if token.password.len() > HMAC_LEN {
        let public = key.namenode_public.as_ref().ok_or_else(|| {
            PqeError::identity("block access token has an ML-DSA-87 signature but no public key")
        })?;
        public.verify(&token.identifier, &token.password[HMAC_LEN..])?;
    }
    Ok(id)
}

fn read_u64(bytes: &[u8], at: &mut usize) -> Result<u64, PqeError> {
    let end = at.saturating_add(8);
    let slice = bytes
        .get(*at..end)
        .ok_or_else(|| PqeError::identity("block token identifier is truncated"))?;
    *at = end;
    Ok(u64::from_be_bytes(slice.try_into().unwrap_or([0; 8])))
}

fn read_u32(bytes: &[u8], at: &mut usize) -> Result<u32, PqeError> {
    let end = at.saturating_add(4);
    let slice = bytes
        .get(*at..end)
        .ok_or_else(|| PqeError::identity("block token identifier is truncated"))?;
    *at = end;
    Ok(u32::from_be_bytes(slice.try_into().unwrap_or([0; 4])))
}

fn read_str(bytes: &[u8], at: &mut usize) -> Result<String, PqeError> {
    let end = at.saturating_add(2);
    let len_bytes = bytes
        .get(*at..end)
        .ok_or_else(|| PqeError::identity("block token identifier is truncated"))?;
    *at = end;
    let len = u16::from_be_bytes(len_bytes.try_into().unwrap_or([0; 2])) as usize;
    let stop = at.saturating_add(len);
    let slice = bytes
        .get(*at..stop)
        .ok_or_else(|| PqeError::identity("block token identifier is truncated"))?;
    *at = stop;
    String::from_utf8(slice.to_vec())
        .map_err(|_| PqeError::identity("block token identifier is not UTF-8"))
}

/// Per-block-pool key store that always selects the authenticated pool before key_id lookup.
#[derive(Clone, Debug, Default)]
pub struct PoolBlockKeyStore {
    pools: std::collections::BTreeMap<String, Vec<BlockKey>>,
}

impl PoolBlockKeyStore {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Replace the keys for one authenticated block pool.
    pub fn set_pool_keys(&mut self, pool_id: impl Into<String>, keys: Vec<BlockKey>) {
        let pool_id = pool_id.into();
        if pool_id.is_empty() {
            return;
        }
        self.pools.insert(pool_id, keys);
    }

    #[must_use]
    pub fn keys_for_pool(&self, pool_id: &str) -> Option<&[BlockKey]> {
        self.pools.get(pool_id).map(Vec::as_slice)
    }

    /// Verify a block access token strictly against keys installed for `pool_id`.
    pub fn verify(
        &self,
        token: &TokenProto,
        pool_id: &str,
        block_id: u64,
        mode: AccessMode,
        now_ms: u64,
    ) -> Result<BlockTokenId, PqeError> {
        let keys = self
            .pools
            .get(pool_id)
            .ok_or_else(|| PqeError::identity("no block keys installed for this block pool"))?;
        verify_block_token(token, keys, pool_id, block_id, mode, now_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> BlockKey {
        BlockKey {
            key_id: 7,
            expiry_ms: u64::MAX,
            hmac_key: derive_block_key(&[9u8; 32], 7).unwrap(),
            namenode_public: None,
        }
    }

    fn id(modes: AccessMode) -> BlockTokenId {
        BlockTokenId {
            expiry_ms: 10_000,
            key_id: 7,
            user: "ada".into(),
            pool_id: "BP-1".into(),
            block_id: 42,
            modes,
        }
    }

    #[test]
    fn hmac_token_round_trip_and_rejects_wrong_mode_block_and_expiry() {
        let key = key();
        let token = issue_block_token(&key, &id(AccessMode::READ), None).unwrap();
        verify_block_token(
            &token,
            std::slice::from_ref(&key),
            "BP-1",
            42,
            AccessMode::READ,
            1,
        )
        .unwrap();
        assert!(verify_block_token(
            &token,
            std::slice::from_ref(&key),
            "BP-1",
            42,
            AccessMode::WRITE,
            1
        )
        .is_err());
        assert!(verify_block_token(
            &token,
            std::slice::from_ref(&key),
            "BP-1",
            99,
            AccessMode::READ,
            1
        )
        .is_err());
        assert!(verify_block_token(
            &token,
            std::slice::from_ref(&key),
            "BP-1",
            42,
            AccessMode::READ,
            10_001
        )
        .is_err());
        let mut forged = token.clone();
        forged.password[0] ^= 0xff;
        assert!(verify_block_token(
            &forged,
            std::slice::from_ref(&key),
            "BP-1",
            42,
            AccessMode::READ,
            1
        )
        .is_err());
    }

    #[test]
    fn pool_key_store_blocks_cross_pool_forgery() {
        let key_a = BlockKey {
            key_id: 7,
            expiry_ms: 10_000,
            hmac_key: derive_block_key(b"pool-a-secret", 7).unwrap(),
            namenode_public: None,
        };
        let key_b = BlockKey {
            key_id: 7,
            expiry_ms: 10_000,
            hmac_key: derive_block_key(b"pool-b-secret", 7).unwrap(),
            namenode_public: None,
        };
        let mut store = PoolBlockKeyStore::new();
        store.set_pool_keys("BP-A", vec![key_a.clone()]);
        store.set_pool_keys("BP-B", vec![key_b]);
        // Token signed with BP-A's key_id=7 claiming pool BP-B must fail!
        let forged_id = BlockTokenId {
            expiry_ms: 10_000,
            key_id: 7,
            user: "alice".into(),
            pool_id: "BP-B".into(),
            block_id: 42,
            modes: AccessMode::READ,
        };
        let forged = issue_block_token(&key_a, &forged_id, None).unwrap();
        assert!(store
            .verify(&forged, "BP-B", 42, AccessMode::READ, 1)
            .is_err());
        assert!(store
            .verify(&forged, "BP-A", 42, AccessMode::READ, 1)
            .is_err());
        // Legitimate token for BP-A passes for BP-A only.
        let valid_id = BlockTokenId {
            pool_id: "BP-A".into(),
            ..forged_id
        };
        let valid = issue_block_token(&key_a, &valid_id, None).unwrap();
        store
            .verify(&valid, "BP-A", 42, AccessMode::READ, 1)
            .unwrap();
        assert!(store
            .verify(&valid, "BP-B", 42, AccessMode::READ, 1)
            .is_err());
    }

    #[test]
    fn mldsa_token_requires_the_namenode_signature() {
        let signer = PqeIdentityKeypair::generate();
        let mut key = key();
        key.namenode_public = Some(signer.public_key().clone());
        let token = issue_block_token(&key, &id(AccessMode::WRITE), Some(&signer)).unwrap();
        verify_block_token(
            &token,
            std::slice::from_ref(&key),
            "BP-1",
            42,
            AccessMode::WRITE,
            1,
        )
        .unwrap();
        let hmac_only = issue_block_token(&key, &id(AccessMode::WRITE), None).unwrap();
        verify_block_token(
            &hmac_only,
            std::slice::from_ref(&key),
            "BP-1",
            42,
            AccessMode::WRITE,
            1,
        )
        .unwrap();
    }
}
