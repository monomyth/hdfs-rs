//! NameNode PQE block-token and data-encryption key manager.

use std::sync::{Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use hdfs_pqe::{
    derive_block_key, issue_block_token, AccessMode, BlockKey, BlockTokenId, PqeIdentityKeypair,
};
use hdfs_proto::vendor::hadoop::common::TokenProto;
use hdfs_proto::vendor::hadoop::hdfs::{
    BlockKeyProto, DataEncryptionKeyProto, ExportedBlockKeysProto,
};
use hdfs_proto::HdfsError;

/// Runtime policy for tokens and data-transfer encryption.
#[derive(Clone)]
pub struct TokenPolicy {
    pub tokens_enabled: bool,
    pub encrypt: bool,
    pub cipher: String,
    pub key_update_interval_ms: u64,
    pub token_lifetime_ms: u64,
    pub identity: Option<std::sync::Arc<PqeIdentityKeypair>>,
}

impl Default for TokenPolicy {
    fn default() -> Self {
        Self {
            tokens_enabled: false,
            encrypt: false,
            cipher: "AES-256-GCM".into(),
            key_update_interval_ms: 600 * 60 * 1000,
            token_lifetime_ms: 600 * 60 * 1000,
            identity: None,
        }
    }
}

struct Manager {
    policy: TokenPolicy,
    master: [u8; 32],
    current_id: u32,
    keys: Vec<BlockKey>,
    encryption_key_id: u32,
    encryption_key: [u8; 32],
    encryption_nonce: [u8; 32],
    encryption_expiry_ms: u64,
}

static MANAGER: OnceLock<Mutex<Manager>> = OnceLock::new();

fn manager() -> &'static Mutex<Manager> {
    MANAGER.get_or_init(|| Mutex::new(Manager::fresh(TokenPolicy::default())))
}

impl Manager {
    fn fresh(policy: TokenPolicy) -> Self {
        let mut master = [0u8; 32];
        fill_random(&mut master);
        let mut mgr = Self {
            policy,
            master,
            current_id: 1,
            keys: Vec::new(),
            encryption_key_id: 1,
            encryption_key: [0u8; 32],
            encryption_nonce: [0u8; 32],
            encryption_expiry_ms: 0,
        };
        mgr.rotate_if_needed(now_ms());
        mgr.rotate_encryption(now_ms());
        mgr
    }

    fn rotate_if_needed(&mut self, now: u64) {
        let expired = self
            .keys
            .iter()
            .find(|key| key.key_id == self.current_id)
            .is_none_or(|key| key.expiry_ms <= now);
        if self.keys.is_empty() || expired {
            self.current_id = self.current_id.saturating_add(1).max(1);
            let hmac = derive_block_key(&self.master, self.current_id).unwrap_or([0u8; 64]);
            self.keys.push(BlockKey {
                key_id: self.current_id,
                expiry_ms: now.saturating_add(self.policy.key_update_interval_ms.saturating_mul(2)),
                hmac_key: hmac,
                namenode_public: self
                    .policy
                    .identity
                    .as_ref()
                    .map(|identity| identity.public_key().clone()),
            });
        }
        self.keys
            .retain(|key| key.expiry_ms > now || key.key_id == self.current_id);
    }

    fn rotate_encryption(&mut self, now: u64) {
        if self.encryption_expiry_ms > now && self.encryption_key != [0u8; 32] {
            return;
        }
        self.encryption_key_id = self.encryption_key_id.saturating_add(1).max(1);
        fill_random(&mut self.encryption_key);
        fill_random(&mut self.encryption_nonce);
        self.encryption_expiry_ms = now.saturating_add(self.policy.token_lifetime_ms);
    }

    fn current_key(&mut self) -> BlockKey {
        self.rotate_if_needed(now_ms());
        self.keys
            .iter()
            .find(|key| key.key_id == self.current_id)
            .cloned()
            .unwrap_or(BlockKey {
                key_id: 0,
                expiry_ms: 0,
                hmac_key: [0u8; 64],
                namenode_public: None,
            })
    }
}

/// Serialize tests that install the process-wide token policy.
#[cfg(test)]
pub(crate) fn lock_policy_tests() -> std::sync::MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    LOCK.lock().unwrap_or_else(|err| err.into_inner())
}

/// Install token and encryption policy from configuration.
pub fn install_policy(policy: TokenPolicy) {
    let mut guard = manager().lock().unwrap_or_else(|err| err.into_inner());
    *guard = Manager::fresh(policy);
}

#[must_use]
pub fn tokens_enabled() -> bool {
    manager()
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .policy
        .tokens_enabled
}

#[must_use]
pub fn encrypt_enabled() -> bool {
    manager()
        .lock()
        .unwrap_or_else(|err| err.into_inner())
        .policy
        .encrypt
}

/// Hadoop `ExportedBlockKeys` for registration, heartbeat, and `getBlockKeys`.
#[must_use]
pub fn exported_keys() -> ExportedBlockKeysProto {
    let mut guard = manager().lock().unwrap_or_else(|err| err.into_inner());
    if !guard.policy.tokens_enabled {
        return disabled_keys();
    }
    let current = guard.current_key();
    let interval = guard.policy.key_update_interval_ms;
    let lifetime = guard.policy.token_lifetime_ms;
    let all = guard.keys.iter().map(block_key_proto).collect();
    ExportedBlockKeysProto {
        is_block_token_enabled: true,
        key_update_interval: interval,
        token_life_time: lifetime,
        current_key: block_key_proto(&current),
        all_keys: all,
    }
}

/// Issue a block token, or an empty token when tokens are disabled.
#[must_use]
pub fn block_token(pool_id: &str, block_id: u64, modes: AccessMode, user: &str) -> TokenProto {
    let mut guard = manager().lock().unwrap_or_else(|err| err.into_inner());
    if !guard.policy.tokens_enabled {
        return empty_token();
    }
    let key = guard.current_key();
    let lifetime = guard.policy.token_lifetime_ms;
    let id = BlockTokenId {
        expiry_ms: now_ms().saturating_add(lifetime),
        key_id: key.key_id,
        user: user.to_string(),
        pool_id: pool_id.to_string(),
        block_id,
        modes,
    };
    let signer = guard.policy.identity.as_deref();
    issue_block_token(&key, &id, signer).unwrap_or_else(|_| empty_token())
}

/// `getDataEncryptionKey`. Empty when encryption is off.
pub fn data_encryption_key(pool_id: &str) -> Result<Option<DataEncryptionKeyProto>, HdfsError> {
    let mut guard = manager().lock().unwrap_or_else(|err| err.into_inner());
    if !guard.policy.encrypt {
        return Ok(None);
    }
    guard.rotate_encryption(now_ms());
    Ok(Some(DataEncryptionKeyProto {
        key_id: guard.encryption_key_id,
        block_pool_id: pool_id.to_string(),
        nonce: guard.encryption_nonce.to_vec(),
        encryption_key: guard.encryption_key.to_vec(),
        expiry_date: guard.encryption_expiry_ms,
        encryption_algorithm: Some(guard.policy.cipher.clone()),
    }))
}

fn block_key_proto(key: &BlockKey) -> BlockKeyProto {
    BlockKeyProto {
        key_id: key.key_id,
        expiry_date: key.expiry_ms,
        key_bytes: Some(key.to_bytes()),
    }
}

/// Empty export used when the caller is not allowed to see secret block keys.
#[must_use]
pub fn disabled_exported_keys() -> ExportedBlockKeysProto {
    disabled_keys()
}

fn disabled_keys() -> ExportedBlockKeysProto {
    ExportedBlockKeysProto {
        is_block_token_enabled: false,
        key_update_interval: 0,
        token_life_time: 0,
        current_key: BlockKeyProto {
            key_id: 0,
            expiry_date: 0,
            key_bytes: None,
        },
        all_keys: Vec::new(),
    }
}

fn empty_token() -> TokenProto {
    TokenProto {
        identifier: Vec::new(),
        password: Vec::new(),
        kind: String::new(),
        service: String::new(),
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn fill_random(buf: &mut [u8]) {
    getrandom::fill(buf).expect("OS CSPRNG");
}

#[cfg(test)]
mod tests {
    use super::*;
    use hdfs_pqe::verify_block_token;

    #[test]
    fn disabled_tokens_stay_empty() {
        let _policy = lock_policy_tests();
        install_policy(TokenPolicy::default());
        let token = block_token("BP-1", 7, AccessMode::READ, "ada");
        assert!(token.identifier.is_empty());
        assert!(!exported_keys().is_block_token_enabled);
        assert!(data_encryption_key("BP-1").unwrap().is_none());
    }

    #[test]
    fn enabled_tokens_verify_and_encryption_key_is_pqe() {
        let _policy = lock_policy_tests();
        install_policy(TokenPolicy {
            tokens_enabled: true,
            encrypt: true,
            cipher: "CHACHA20-POLY1305".into(),
            key_update_interval_ms: 600_000,
            token_lifetime_ms: 600_000,
            identity: None,
        });
        let token = block_token("BP-1", 7, AccessMode::ALL, "ada");
        let exported = exported_keys();
        assert!(exported.is_block_token_enabled);
        let keys: Vec<_> = exported
            .all_keys
            .iter()
            .map(|key| {
                BlockKey::from_bytes(
                    key.key_id,
                    key.expiry_date,
                    key.key_bytes.as_deref().unwrap_or(&[]),
                )
                .unwrap()
            })
            .collect();
        verify_block_token(&token, &keys, "BP-1", 7, AccessMode::READ, 0).unwrap();
        let dek = data_encryption_key("BP-1").unwrap().unwrap();
        assert_eq!(
            dek.encryption_algorithm.as_deref(),
            Some("CHACHA20-POLY1305")
        );
        assert_eq!(dek.encryption_key.len(), 32);
        install_policy(TokenPolicy::default());
    }
}
