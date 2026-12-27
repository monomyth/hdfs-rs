use std::path::Path;
use std::sync::{Arc, RwLock};

use crate::error::PqeError;
use crate::identity::PqeIdentityKeypair;
use crate::policy::{AlgorithmValidator, AuthMode, PqeCipher, PqePolicy};
use crate::trust::PqeTrustStore;

/// Loaded PQE credentials and policy for one process.
#[derive(Clone)]
pub struct RpcSecurity {
    pub policy: PqePolicy,
    pub identity: Option<Arc<PqeIdentityKeypair>>,
    pub trust: Option<Arc<PqeTrustStore>>,
}

impl Default for RpcSecurity {
    fn default() -> Self {
        Self::simple()
    }
}

impl RpcSecurity {
    #[must_use]
    pub fn simple() -> Self {
        Self {
            policy: PqePolicy::default(),
            identity: None,
            trust: None,
        }
    }

    pub fn pqe(
        identity: PqeIdentityKeypair,
        trust: PqeTrustStore,
        cipher: PqeCipher,
    ) -> Result<Self, PqeError> {
        if trust.is_empty() {
            return Err(PqeError::config(
                "PQE trust store must pin at least one ML-DSA-87 public key",
            ));
        }
        Ok(Self {
            policy: PqePolicy {
                authentication: AuthMode::Pqe,
                cipher,
            },
            identity: Some(Arc::new(identity)),
            trust: Some(Arc::new(trust)),
        })
    }

    pub fn from_files(
        authentication: &str,
        cipher: &str,
        key_file: &str,
        trust_file: &str,
    ) -> Result<Self, PqeError> {
        let policy = PqePolicy::parse(authentication, cipher)?;
        if !policy.authentication.requires_pqe() {
            return Ok(Self {
                policy,
                identity: None,
                trust: None,
            });
        }
        if key_file.is_empty() {
            return Err(PqeError::config(
                "dfs.pqe.key.file is required when hadoop.security.authentication=pqe",
            ));
        }
        if trust_file.is_empty() {
            return Err(PqeError::config(
                "dfs.pqe.truststore.file is required when hadoop.security.authentication=pqe",
            ));
        }
        let identity = PqeIdentityKeypair::load(Path::new(key_file))?;
        let trust = PqeTrustStore::load(Path::new(trust_file))?;
        Self::pqe(identity, trust, policy.cipher)
    }

    #[must_use]
    pub fn requires_pqe(&self) -> bool {
        self.policy.authentication.requires_pqe()
    }
}

static INSTALLED: RwLock<Option<RpcSecurity>> = RwLock::new(None);

thread_local! {
    static PRESENTED_TOKEN: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

/// Install a PQE delegation token for later RPC connection contexts on this thread.
pub fn install_presented_token(token: Option<String>) {
    PRESENTED_TOKEN.with(|slot| *slot.borrow_mut() = token);
}

/// Presented PQE delegation token for the next RPC handshake, if any.
#[must_use]
pub fn current_presented_token() -> Option<String> {
    PRESENTED_TOKEN.with(|slot| slot.borrow().clone())
}

/// Install process-wide RPC security. Production binaries call this after load.
pub fn install_rpc_security(security: RpcSecurity) {
    *INSTALLED.write().unwrap_or_else(|err| err.into_inner()) = Some(security);
}

/// Process-wide RPC security. Tests that never install stay on SIMPLE.
#[must_use]
pub fn current_rpc_security() -> RpcSecurity {
    INSTALLED
        .read()
        .unwrap_or_else(|err| err.into_inner())
        .clone()
        .unwrap_or_else(RpcSecurity::simple)
}

/// Validate Hadoop security properties without loading key files.
pub fn validate_security_config(authentication: &str, cipher: &str) -> Result<PqePolicy, PqeError> {
    AlgorithmValidator::reject_weak(authentication).ok();
    PqePolicy::parse(authentication, cipher)
}
