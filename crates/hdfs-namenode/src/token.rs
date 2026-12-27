//! PQE-only delegation token secret manager.
//!
//! Hadoop 3.5.0 persists master keys and token identifiers in the edit log
//! (`OP_UPDATE_MASTER_KEY`, `OP_GET_DELEGATION_TOKEN`,
//! `OP_RENEW_DELEGATION_TOKEN`, `OP_CANCEL_DELEGATION_TOKEN`) and in the
//! fsimage `SECRET_MANAGER` section. Authenticators are ML-DSA-87 plus
//! HMAC-SHA-512 from `hdfs-pqe`. Classical HMAC-SHA1 tokens are rejected.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use hdfs_pqe::{
    reject_presented_token, seal_password, verify_password, DelegationTokenIdentifier,
    PqeIdentityKeypair, PqePublicKey, TOKEN_KIND,
};
use hdfs_proto::vendor::hadoop::common::TokenProto;
use hdfs_proto::HdfsError;

use crate::namespace::{DelegKey, DelegToken, Namespace};
use crate::process::PendingEdit;
use crate::wire::Cursor;

pub(crate) const OP_GET_DELEGATION_TOKEN: u8 = 18;
pub(crate) const OP_RENEW_DELEGATION_TOKEN: u8 = 19;
pub(crate) const OP_CANCEL_DELEGATION_TOKEN: u8 = 20;
pub(crate) const OP_UPDATE_MASTER_KEY: u8 = 21;

/// Hadoop `dfs.namenode.delegation.key.update-interval` default: 1 day.
pub(crate) const KEY_UPDATE_MS: u64 = 86_400_000;
/// Hadoop `dfs.namenode.delegation.token.max-lifetime` default: 7 days.
pub(crate) const MAX_LIFETIME_MS: u64 = 604_800_000;
/// Hadoop `dfs.namenode.delegation.token.renew-interval` default: 1 day.
pub(crate) const RENEW_INTERVAL_MS: u64 = 86_400_000;
const MASTER_KEY_LEN: usize = 64;

/// Runtime PQE identity and token lifetimes for one NameNode.
#[derive(Clone)]
pub(crate) struct TokenRuntime {
    pub identity: Option<Arc<PqeIdentityKeypair>>,
    pub enabled: bool,
    pub key_update_ms: u64,
    pub max_lifetime_ms: u64,
    pub renew_interval_ms: u64,
    pub now_ms: Option<u64>,
    pub caller: Option<String>,
    pub real_user: Option<String>,
    pub service: String,
}

impl Default for TokenRuntime {
    fn default() -> Self {
        Self {
            identity: None,
            enabled: false,
            key_update_ms: KEY_UPDATE_MS,
            max_lifetime_ms: MAX_LIFETIME_MS,
            renew_interval_ms: RENEW_INTERVAL_MS,
            now_ms: None,
            caller: None,
            real_user: None,
            service: "hdfs-namenode".into(),
        }
    }
}

impl TokenRuntime {
    pub(crate) fn now(&self) -> u64 {
        self.now_ms.unwrap_or_else(wall_ms)
    }

    pub(crate) fn public_key(&self) -> Result<PqePublicKey, HdfsError> {
        self.identity
            .as_ref()
            .map(|identity| identity.public_key().clone())
            .ok_or_else(|| token_error("PQE NameNode identity is not loaded"))
    }

    fn require_enabled(&self) -> Result<&PqeIdentityKeypair, HdfsError> {
        if !self.enabled {
            return Err(HdfsError::Remote {
                class: "java.io.IOException".into(),
                message: "Delegation Token can be issued only with PQE authentication".into(),
            });
        }
        self.identity.as_deref().ok_or_else(|| {
            token_error("PQE delegation tokens require a loaded ML-DSA-87 NameNode identity")
        })
    }
}

pub(crate) fn wall_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// Ensure a current master key exists. Returns the edit when a new key is stored.
pub(crate) fn ensure_master_key(
    namespace: &mut Namespace,
    runtime: &TokenRuntime,
) -> Result<Vec<PendingEdit>, HdfsError> {
    runtime.require_enabled()?;
    let now = runtime.now();
    expire_tokens(namespace, now);
    if let Some(current) = current_key(namespace) {
        if current.expiry > now + runtime.max_lifetime_ms {
            return Ok(Vec::new());
        }
        return rotate_master_key(namespace, runtime);
    }
    rotate_master_key(namespace, runtime)
}

pub(crate) fn rotate_master_key(
    namespace: &mut Namespace,
    runtime: &TokenRuntime,
) -> Result<Vec<PendingEdit>, HdfsError> {
    runtime.require_enabled()?;
    let now = runtime.now();
    if let Some(current) = namespace
        .delegation_keys
        .iter_mut()
        .find(|key| key.id == namespace.delegation_key_id)
    {
        current.expiry = now.saturating_add(runtime.max_lifetime_ms);
    }
    namespace
        .delegation_keys
        .retain(|key| key.expiry >= now || key.id == namespace.delegation_key_id);
    let key_bytes = hdfs_pqe::random_bytes(MASTER_KEY_LEN).map_err(pqe_err)?;
    namespace.delegation_key_id = namespace.delegation_key_id.saturating_add(1);
    let key = DelegKey {
        id: namespace.delegation_key_id,
        expiry: now
            .saturating_add(runtime.key_update_ms)
            .saturating_add(runtime.max_lifetime_ms),
        key: key_bytes,
    };
    let body = encode_master_key(&key);
    namespace.delegation_keys.push(key);
    Ok(vec![PendingEdit {
        code: OP_UPDATE_MASTER_KEY,
        body,
    }])
}

pub(crate) fn issue_token(
    namespace: &mut Namespace,
    runtime: &TokenRuntime,
    renewer: &str,
) -> Result<(TokenProto, Vec<PendingEdit>), HdfsError> {
    let identity = runtime.require_enabled()?;
    let mut edits = ensure_master_key(namespace, runtime)?;
    let now = runtime.now();
    expire_tokens(namespace, now);
    let owner = runtime
        .caller
        .clone()
        .filter(|name| !name.is_empty())
        .unwrap_or_else(crate::ha::process_user);
    let real_user = runtime.real_user.clone().unwrap_or_default();
    namespace.delegation_sequence = namespace.delegation_sequence.saturating_add(1);
    let ident = DelegationTokenIdentifier {
        owner: owner.clone(),
        renewer: renewer.to_string(),
        real_user: real_user.clone(),
        issue_date: now,
        max_date: now.saturating_add(runtime.max_lifetime_ms),
        sequence: namespace.delegation_sequence,
        master_key_id: namespace.delegation_key_id,
    };
    let identifier = ident.encode();
    let master = current_key(namespace)
        .ok_or_else(|| token_error("PQE delegation master key is missing"))?;
    let password = seal_password(
        identity,
        &master.key,
        &identifier,
        TOKEN_KIND,
        &runtime.service,
    )
    .map_err(pqe_err)?;
    let expiry = now.saturating_add(runtime.renew_interval_ms);
    namespace.delegation_tokens.push(DelegToken {
        owner,
        renewer: renewer.to_string(),
        real_user,
        issue_date: ident.issue_date,
        max_date: ident.max_date,
        sequence: ident.sequence,
        master_key_id: ident.master_key_id,
        expiry,
    });
    edits.push(PendingEdit {
        code: OP_GET_DELEGATION_TOKEN,
        body: encode_token_edit(&ident, Some(expiry)),
    });
    Ok((
        TokenProto {
            identifier,
            password,
            kind: TOKEN_KIND.into(),
            service: runtime.service.clone(),
        },
        edits,
    ))
}

pub(crate) fn renew_token(
    namespace: &mut Namespace,
    runtime: &TokenRuntime,
    token: &TokenProto,
) -> Result<(u64, Vec<PendingEdit>), HdfsError> {
    runtime.require_enabled()?;
    verify_token(namespace, runtime, token)?;
    let ident = DelegationTokenIdentifier::decode(&token.identifier).map_err(pqe_err)?;
    let renewer = runtime
        .caller
        .clone()
        .filter(|name| !name.is_empty())
        .unwrap_or_else(crate::ha::process_user);
    if ident.renewer.is_empty() {
        return Err(access_denied(format!(
            "{renewer} tried to renew a token without a renewer"
        )));
    }
    if ident.renewer != renewer {
        return Err(access_denied(format!(
            "{renewer} tries to renew a token with non-matching renewer {}",
            ident.renewer
        )));
    }
    let now = runtime.now();
    if ident.max_date < now {
        return Err(invalid_token(format!(
            "{renewer} tried to renew an expired token max expiration date: {} currentTime: {now}",
            ident.max_date
        )));
    }
    let renew_time = ident
        .max_date
        .min(now.saturating_add(runtime.renew_interval_ms));
    let stored = namespace
        .delegation_tokens
        .iter_mut()
        .find(|item| item.sequence == ident.sequence)
        .ok_or_else(|| invalid_token("Renewal request for unknown token"))?;
    stored.expiry = renew_time;
    Ok((
        renew_time,
        vec![PendingEdit {
            code: OP_RENEW_DELEGATION_TOKEN,
            body: encode_token_edit(&ident, Some(renew_time)),
        }],
    ))
}

pub(crate) fn cancel_token(
    namespace: &mut Namespace,
    runtime: &TokenRuntime,
    token: &TokenProto,
) -> Result<Vec<PendingEdit>, HdfsError> {
    runtime.require_enabled()?;
    verify_token(namespace, runtime, token)?;
    let ident = DelegationTokenIdentifier::decode(&token.identifier).map_err(pqe_err)?;
    let canceller = runtime
        .caller
        .clone()
        .filter(|name| !name.is_empty())
        .unwrap_or_else(crate::ha::process_user);
    let owner_ok = canceller == ident.owner;
    let renewer_ok = !ident.renewer.is_empty() && canceller == ident.renewer;
    if !owner_ok && !renewer_ok {
        return Err(access_denied(format!(
            "{canceller} is not authorized to cancel the token"
        )));
    }
    let before = namespace.delegation_tokens.len();
    namespace
        .delegation_tokens
        .retain(|item| item.sequence != ident.sequence);
    if namespace.delegation_tokens.len() == before {
        return Err(invalid_token("Token not found"));
    }
    Ok(vec![PendingEdit {
        code: OP_CANCEL_DELEGATION_TOKEN,
        body: encode_token_edit(&ident, None),
    }])
}

/// Verify a presented token against stored state, expiry, HMAC-SHA-512, and ML-DSA-87.
pub(crate) fn verify_token(
    namespace: &mut Namespace,
    runtime: &TokenRuntime,
    token: &TokenProto,
) -> Result<DelegationTokenIdentifier, HdfsError> {
    runtime.require_enabled()?;
    reject_presented_token(&token.kind, &token.identifier, &token.password).map_err(pqe_err)?;
    let ident = DelegationTokenIdentifier::decode(&token.identifier).map_err(pqe_err)?;
    let now = runtime.now();
    expire_tokens(namespace, now);
    let stored = namespace
        .delegation_tokens
        .iter()
        .find(|item| item.sequence == ident.sequence)
        .ok_or_else(|| {
            invalid_token(format!(
                "Token for real user: {}, can't be found in cache",
                ident.real_user
            ))
        })?;
    if stored.expiry < now {
        return Err(invalid_token(format!(
            "Token {} has expired, current time: {now} expected renewal time: {}",
            ident.real_user, stored.expiry
        )));
    }
    if stored.owner != ident.owner
        || stored.renewer != ident.renewer
        || stored.issue_date != ident.issue_date
        || stored.max_date != ident.max_date
        || stored.master_key_id != ident.master_key_id
    {
        return Err(invalid_token(
            "delegation token identifier does not match stored state",
        ));
    }
    let key = namespace
        .delegation_keys
        .iter()
        .find(|item| item.id == ident.master_key_id)
        .ok_or_else(|| {
            invalid_token(format!(
                "Unable to find master key for keyId={}",
                ident.master_key_id
            ))
        })?;
    let public = runtime.public_key()?;
    verify_password(
        &public,
        &key.key,
        &token.identifier,
        &token.kind,
        &token.service,
        &token.password,
    )
    .map_err(|_| invalid_token("delegation token password doesn't match"))?;
    Ok(ident)
}

pub(crate) fn expire_tokens(namespace: &mut Namespace, now: u64) {
    namespace
        .delegation_tokens
        .retain(|token| token.expiry >= now && token.max_date >= now);
    let current = namespace.delegation_key_id;
    namespace
        .delegation_keys
        .retain(|key| key.expiry >= now || key.id == current);
}

pub(crate) fn apply_get(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let (ident, expiry) = decode_token_edit(body, true)?;
    if namespace
        .delegation_tokens
        .iter()
        .any(|token| token.sequence == ident.sequence)
    {
        return Err(HdfsError::Protocol(
            "same delegation token being added twice".into(),
        ));
    }
    if ident.sequence > namespace.delegation_sequence {
        namespace.delegation_sequence = ident.sequence;
    }
    namespace.delegation_tokens.push(DelegToken {
        owner: ident.owner,
        renewer: ident.renewer,
        real_user: ident.real_user,
        issue_date: ident.issue_date,
        max_date: ident.max_date,
        sequence: ident.sequence,
        master_key_id: ident.master_key_id,
        expiry: expiry.unwrap_or(0),
    });
    Ok(())
}

pub(crate) fn apply_renew(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let (ident, expiry) = decode_token_edit(body, true)?;
    let expiry = expiry.unwrap_or(0);
    let stored = namespace
        .delegation_tokens
        .iter_mut()
        .find(|token| token.sequence == ident.sequence)
        .ok_or_else(|| HdfsError::Protocol("renew of unknown delegation token".into()))?;
    stored.expiry = expiry;
    Ok(())
}

pub(crate) fn apply_cancel(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let (ident, _) = decode_token_edit(body, false)?;
    namespace
        .delegation_tokens
        .retain(|token| token.sequence != ident.sequence);
    Ok(())
}

pub(crate) fn apply_master_key(namespace: &mut Namespace, body: &[u8]) -> Result<(), HdfsError> {
    let key = decode_master_key(body)?;
    if key.id > namespace.delegation_key_id {
        namespace.delegation_key_id = key.id;
    }
    if let Some(existing) = namespace
        .delegation_keys
        .iter_mut()
        .find(|item| item.id == key.id)
    {
        *existing = key;
    } else {
        namespace.delegation_keys.push(key);
    }
    Ok(())
}

fn current_key(namespace: &Namespace) -> Option<&DelegKey> {
    namespace
        .delegation_keys
        .iter()
        .find(|key| key.id == namespace.delegation_key_id)
}

fn encode_token_edit(ident: &DelegationTokenIdentifier, expiry: Option<u64>) -> Vec<u8> {
    let mut body = ident.encode();
    if let Some(expiry) = expiry {
        body.extend_from_slice(&expiry.to_be_bytes());
    }
    body
}

fn decode_token_edit(
    body: &[u8],
    with_expiry: bool,
) -> Result<(DelegationTokenIdentifier, Option<u64>), HdfsError> {
    if with_expiry {
        if body.len() < 8 {
            return Err(HdfsError::Protocol(
                "delegation token edit is missing expiry".into(),
            ));
        }
        let split = body.len() - 8;
        let ident = DelegationTokenIdentifier::decode(&body[..split]).map_err(pqe_err)?;
        let mut raw = [0u8; 8];
        raw.copy_from_slice(&body[split..]);
        Ok((ident, Some(u64::from_be_bytes(raw))))
    } else {
        let ident = DelegationTokenIdentifier::decode(body).map_err(pqe_err)?;
        Ok((ident, None))
    }
}

fn encode_master_key(key: &DelegKey) -> Vec<u8> {
    let mut body = Vec::new();
    write_vlong(&mut body, i64::from(key.id));
    write_vlong(&mut body, key.expiry as i64);
    write_vlong(&mut body, key.key.len() as i64);
    body.extend_from_slice(&key.key);
    body
}

fn decode_master_key(body: &[u8]) -> Result<DelegKey, HdfsError> {
    let mut cursor = Cursor::new(body);
    let id = u32::try_from(cursor.vint()?)
        .map_err(|_| HdfsError::Protocol("delegation key id does not fit".into()))?;
    let expiry = cursor.vint()? as u64;
    let len = cursor.vint()?;
    if len < 0 {
        return Ok(DelegKey {
            id,
            expiry,
            key: Vec::new(),
        });
    }
    let len = usize::try_from(len)
        .map_err(|_| HdfsError::Protocol("delegation key length does not fit".into()))?;
    if len > 1024 * 1024 {
        return Err(HdfsError::Protocol("delegation key is too long".into()));
    }
    // Cursor has no raw take of arbitrary length besides utf8/text. Read bytes
    // through a dummy by reconstructing from remaining via successive u8.
    let mut key = Vec::with_capacity(len);
    for _ in 0..len {
        key.push(cursor.u8()?);
    }
    cursor.finish()?;
    Ok(DelegKey { id, expiry, key })
}

fn write_vlong(out: &mut Vec<u8>, value: i64) {
    if (-112..=127).contains(&value) {
        out.push(value as u8);
        return;
    }
    let mut len = -112i64;
    let mut tmp = if value < 0 { !value } else { value };
    while tmp != 0 {
        tmp >>= 8;
        len -= 1;
    }
    out.push(len as u8);
    let nbytes = if len < -120 {
        -(len + 120)
    } else {
        -(len + 112)
    };
    let raw = if value < 0 { !value } else { value };
    for idx in (1..=nbytes).rev() {
        let shift = ((idx - 1) * 8) as u32;
        out.push(((raw >> shift) & 0xff) as u8);
    }
}

fn pqe_err(err: hdfs_pqe::PqeError) -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.security.token.SecretManager$InvalidToken".into(),
        message: err.to_string(),
    }
}

fn token_error(message: impl Into<String>) -> HdfsError {
    HdfsError::Remote {
        class: "java.io.IOException".into(),
        message: message.into(),
    }
}

fn invalid_token(message: impl Into<String>) -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.security.token.SecretManager$InvalidToken".into(),
        message: message.into(),
    }
}

fn access_denied(message: impl Into<String>) -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.security.AccessControlException".into(),
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::namespace::Namespace;
    use hdfs_pqe::{
        reject_presented_token, PqeIdentityKeypair, CLASSICAL_TOKEN_KIND, HMAC_SHA1_LEN, TOKEN_KIND,
    };

    fn runtime(identity: PqeIdentityKeypair, caller: &str) -> TokenRuntime {
        TokenRuntime {
            identity: Some(Arc::new(identity)),
            enabled: true,
            now_ms: Some(1_700_000_000_000),
            caller: Some(caller.into()),
            service: "nn:8020".into(),
            ..TokenRuntime::default()
        }
    }

    #[test]
    fn issue_renew_cancel_and_reject_classical() {
        let identity = PqeIdentityKeypair::generate();
        let mut ns = Namespace::new();
        let mut rt = runtime(identity, "alice");
        let (token, edits) = issue_token(&mut ns, &rt, "yarn").unwrap();
        assert_eq!(token.kind, TOKEN_KIND);
        assert!(edits.iter().any(|edit| edit.code == OP_UPDATE_MASTER_KEY));
        assert!(edits
            .iter()
            .any(|edit| edit.code == OP_GET_DELEGATION_TOKEN));
        verify_token(&mut ns, &rt, &token).unwrap();

        rt.caller = Some("mallory".into());
        assert!(renew_token(&mut ns, &rt, &token).is_err());
        rt.caller = Some("yarn".into());
        let (expiry, renew_edits) = renew_token(&mut ns, &rt, &token).unwrap();
        assert!(expiry > 1_700_000_000_000);
        assert_eq!(renew_edits[0].code, OP_RENEW_DELEGATION_TOKEN);

        rt.caller = Some("alice".into());
        cancel_token(&mut ns, &rt, &token).unwrap();
        assert!(verify_token(&mut ns, &rt, &token).is_err());

        let ident = DelegationTokenIdentifier {
            owner: "alice".into(),
            renewer: "yarn".into(),
            real_user: String::new(),
            issue_date: 1,
            max_date: 2,
            sequence: 1,
            master_key_id: 1,
        };
        let classical = TokenProto {
            identifier: ident.encode(),
            password: vec![0u8; HMAC_SHA1_LEN],
            kind: CLASSICAL_TOKEN_KIND.into(),
            service: "nn:8020".into(),
        };
        assert!(reject_presented_token(
            &classical.kind,
            &classical.identifier,
            &classical.password
        )
        .is_err());
        assert!(verify_token(&mut ns, &rt, &classical).is_err());
        let unsigned = TokenProto {
            identifier: ident.encode(),
            password: Vec::new(),
            kind: TOKEN_KIND.into(),
            service: "nn:8020".into(),
        };
        assert!(verify_token(&mut ns, &rt, &unsigned).is_err());
    }

    #[test]
    fn expired_token_is_removed() {
        let identity = PqeIdentityKeypair::generate();
        let mut ns = Namespace::new();
        let mut rt = runtime(identity, "alice");
        rt.renew_interval_ms = 10;
        rt.max_lifetime_ms = 20;
        let (token, _) = issue_token(&mut ns, &rt, "alice").unwrap();
        rt.now_ms = Some(1_700_000_000_000 + 50);
        assert!(verify_token(&mut ns, &rt, &token).is_err());
        assert!(ns.delegation_tokens.is_empty());
    }

    #[test]
    fn edit_replay_restores_issued_token() {
        let identity = PqeIdentityKeypair::generate();
        let mut ns = Namespace::new();
        let rt = runtime(identity, "alice");
        let (token, edits) = issue_token(&mut ns, &rt, "yarn").unwrap();
        let mut replayed = Namespace::new();
        for edit in &edits {
            crate::edits::apply(&mut replayed, edit.code, &edit.body).unwrap();
        }
        verify_token(&mut replayed, &rt, &token).unwrap();
    }

    #[test]
    fn fsimage_round_trip_keeps_pqe_tokens() {
        let identity = PqeIdentityKeypair::generate();
        let mut ns = Namespace::new();
        let rt = runtime(identity, "alice");
        let (token, _) = issue_token(&mut ns, &rt, "yarn").unwrap();
        let dir = std::env::temp_dir().join(format!(
            "hdfs-pqe-dt-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("fsimage");
        let mut file = std::fs::File::create(&path).unwrap();
        crate::fsimage::write_image(&ns, &mut file).unwrap();
        drop(file);
        let mut loaded = crate::fsimage::read_image(&path).unwrap();
        assert_eq!(loaded.delegation_tokens.len(), 1);
        assert_eq!(loaded.delegation_keys.len(), 1);
        verify_token(&mut loaded, &rt, &token).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn tampered_and_forged_tokens_are_rejected() {
        let identity = PqeIdentityKeypair::generate();
        let mut ns = Namespace::new();
        let rt = runtime(identity, "alice");
        let (mut token, _) = issue_token(&mut ns, &rt, "alice").unwrap();
        token.password[10] ^= 0xff;
        assert!(verify_token(&mut ns, &rt, &token).is_err());
        let stranger = PqeIdentityKeypair::generate();
        let mut forged_ns = Namespace::new();
        let forged_rt = runtime(stranger, "alice");
        let (forged, _) = issue_token(&mut forged_ns, &forged_rt, "alice").unwrap();
        assert!(verify_token(&mut ns, &rt, &forged).is_err());
    }
}
