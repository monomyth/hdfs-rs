//! DataNode PQE block-token verification and per-block-pool exported key cache.

use std::collections::BTreeMap;
use std::sync::{OnceLock, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use hdfs_pqe::{verify_block_token, AccessMode, BlockKey, PoolBlockKeyStore, TransferSecurity};
use hdfs_proto::vendor::hadoop::common::TokenProto;
use hdfs_proto::vendor::hadoop::hdfs::ExportedBlockKeysProto;

/// Per-DataNode encryption and token state, storing block keys per authenticated block pool.
#[derive(Clone, Default)]
pub struct DataSecurity {
    pub transfer: TransferSecurity,
    pub tokens_enabled: bool,
    pool_keys: PoolBlockKeyStore,
    pool_exported: BTreeMap<String, ExportedBlockKeysProto>,
    /// Legacy unscoped keys used only when a caller does not specify a pool_id on install.
    fallback_keys: Vec<BlockKey>,
    exported: Option<ExportedBlockKeysProto>,
}

impl DataSecurity {
    pub fn install_keys(&mut self, keys: &ExportedBlockKeysProto) {
        self.tokens_enabled = keys.is_block_token_enabled;
        self.exported = Some(keys.clone());
        self.fallback_keys = decode_keys(keys);
    }

    /// Install block keys scoped strictly to one authenticated `pool_id`.
    pub fn install_keys_for_pool(&mut self, pool_id: &str, keys: &ExportedBlockKeysProto) {
        self.tokens_enabled = self.tokens_enabled || keys.is_block_token_enabled;
        self.exported = Some(keys.clone());
        let decoded = decode_keys(keys);
        if pool_id.is_empty() {
            self.fallback_keys = decoded;
        } else {
            self.pool_keys.set_pool_keys(pool_id, decoded);
            self.pool_exported.insert(pool_id.to_string(), keys.clone());
        }
    }

    #[must_use]
    pub fn issue_token(
        &self,
        pool_id: &str,
        block_id: u64,
        mode: AccessMode,
    ) -> Option<TokenProto> {
        if !self.tokens_enabled && !self.transfer.tokens_enabled {
            return None;
        }
        let key = self
            .pool_keys
            .keys_for_pool(pool_id)
            .and_then(|k| k.last())
            .or_else(|| self.fallback_keys.last())?;
        let lifetime = self
            .pool_exported
            .get(pool_id)
            .or(self.exported.as_ref())
            .map(|keys| keys.token_life_time)
            .unwrap_or(600_000)
            .max(1);
        let id = hdfs_pqe::BlockTokenId {
            expiry_ms: now_ms().saturating_add(lifetime),
            key_id: key.key_id,
            user: "datanode".into(),
            pool_id: pool_id.to_string(),
            block_id,
            modes: mode,
        };
        hdfs_pqe::issue_block_token(key, &id, None).ok()
    }

    pub fn check_token(
        &self,
        token: Option<&TokenProto>,
        pool_id: &str,
        block_id: u64,
        mode: AccessMode,
    ) -> Result<(), String> {
        if !self.tokens_enabled
            && !self.transfer.tokens_enabled
            && !hdfs_pqe::current_rpc_security().requires_pqe()
        {
            return Ok(());
        }
        let Some(token) = token else {
            return Err("block access token is required".into());
        };
        // Always select the authenticated pool FIRST before looking up key_id.
        if let Some(keys) = self.pool_keys.keys_for_pool(pool_id) {
            return verify_block_token(token, keys, pool_id, block_id, mode, now_ms())
                .map(|_| ())
                .map_err(|err| err.to_string());
        }
        if !self.pool_exported.is_empty() {
            return Err(format!(
                "no block token keys installed for block pool {pool_id}"
            ));
        }
        verify_block_token(
            token,
            &self.fallback_keys,
            pool_id,
            block_id,
            mode,
            now_ms(),
        )
        .map(|_| ())
        .map_err(|err| err.to_string())
    }
}

fn decode_keys(keys: &ExportedBlockKeysProto) -> Vec<BlockKey> {
    keys.all_keys
        .iter()
        .chain(std::iter::once(&keys.current_key))
        .filter_map(|key| {
            BlockKey::from_bytes(
                key.key_id,
                key.expiry_date,
                key.key_bytes.as_deref().unwrap_or(&[]),
            )
            .ok()
        })
        .collect()
}

static CACHE: OnceLock<RwLock<DataSecurity>> = OnceLock::new();

fn cache() -> &'static RwLock<DataSecurity> {
    CACHE.get_or_init(|| RwLock::new(DataSecurity::default()))
}

/// Install keys from `registerDatanode` or `KeyUpdateCommand`.
pub fn install_exported_keys(keys: &ExportedBlockKeysProto) {
    cache()
        .write()
        .unwrap_or_else(|err| err.into_inner())
        .install_keys(keys);
}

/// Install keys scoped strictly to one authenticated block pool.
pub fn install_exported_keys_for_pool(pool_id: &str, keys: &ExportedBlockKeysProto) {
    cache()
        .write()
        .unwrap_or_else(|err| err.into_inner())
        .install_keys_for_pool(pool_id, keys);
}

/// Last exported keys installed by registration or `KeyUpdateCommand`.
#[must_use]
pub fn current_exported_keys() -> Option<ExportedBlockKeysProto> {
    cache()
        .read()
        .unwrap_or_else(|err| err.into_inner())
        .exported
        .clone()
}

/// True when this DataNode must verify tokens.
#[must_use]
pub fn tokens_required() -> bool {
    let guard = cache().read().unwrap_or_else(|err| err.into_inner());
    guard.tokens_enabled
        || guard.transfer.tokens_enabled
        || hdfs_pqe::current_transfer_security().tokens_enabled
        || hdfs_pqe::current_rpc_security().requires_pqe()
}

/// Verify a DataTransfer token for one block and access mode.
pub fn check_token(
    token: Option<&TokenProto>,
    pool_id: &str,
    block_id: u64,
    mode: AccessMode,
) -> Result<(), String> {
    if !tokens_required() {
        return Ok(());
    }
    let guard = cache().read().unwrap_or_else(|err| err.into_inner());
    guard.check_token(token, pool_id, block_id, mode)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}
