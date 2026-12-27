use crate::error::PqeError;

/// SASL / RPC mechanism name for this suite.
pub const PQE_MECHANISM: &str = "PQE-MLKEM1024-MLDSA87";
/// Hadoop `hadoop.security.authentication` value that enables this suite.
pub const AUTH_PQE: &str = "pqe";
/// Hadoop `hadoop.security.authentication` value that keeps unauthenticated RPC.
pub const AUTH_SIMPLE: &str = "simple";
/// Default AEAD name.
pub const CIPHER_AES_256_GCM: &str = "AES-256-GCM";
/// Alternate AEAD name.
pub const CIPHER_CHACHA20_POLY1305: &str = "CHACHA20-POLY1305";

/// AEAD selected for a PQE session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PqeCipher {
    Aes256Gcm,
    ChaCha20Poly1305,
}

impl PqeCipher {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Aes256Gcm => CIPHER_AES_256_GCM,
            Self::ChaCha20Poly1305 => CIPHER_CHACHA20_POLY1305,
        }
    }

    #[must_use]
    pub const fn wire_id(self) -> u8 {
        match self {
            Self::Aes256Gcm => 1,
            Self::ChaCha20Poly1305 => 2,
        }
    }

    pub fn from_wire_id(id: u8) -> Result<Self, PqeError> {
        match id {
            1 => Ok(Self::Aes256Gcm),
            2 => Ok(Self::ChaCha20Poly1305),
            other => Err(PqeError::policy(format!(
                "PQE cipher id {other} is not AES-256-GCM or ChaCha20-Poly1305"
            ))),
        }
    }
}

/// Cluster authentication mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AuthMode {
    #[default]
    Simple,
    Pqe,
}

impl AuthMode {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Simple => AUTH_SIMPLE,
            Self::Pqe => AUTH_PQE,
        }
    }

    #[must_use]
    pub const fn requires_pqe(self) -> bool {
        matches!(self, Self::Pqe)
    }
}

/// Validates algorithm and mechanism names. Classical and weak names are rejected.
#[derive(Debug, Clone, Copy, Default)]
pub struct AlgorithmValidator;

impl AlgorithmValidator {
    /// Accept only `simple` or `pqe`. `kerberos` and every other value fail.
    pub fn authentication(name: &str) -> Result<AuthMode, PqeError> {
        let normalized = normalize(name);
        match normalized.as_str() {
            "simple" => Ok(AuthMode::Simple),
            "pqe" => Ok(AuthMode::Pqe),
            other => Err(PqeError::policy(format!(
                "hadoop.security.authentication={other} is rejected; only simple or pqe are allowed"
            ))),
        }
    }

    /// Accept only AES-256-GCM or ChaCha20-Poly1305.
    pub fn cipher(name: &str) -> Result<PqeCipher, PqeError> {
        let normalized = normalize(name);
        match normalized.as_str() {
            "aes-256-gcm" | "aes256gcm" | "aes-256gcm" => Ok(PqeCipher::Aes256Gcm),
            "chacha20-poly1305" | "chacha20poly1305" => Ok(PqeCipher::ChaCha20Poly1305),
            other => Err(PqeError::policy(format!(
                "cipher {other} is rejected; only AES-256-GCM or CHACHA20-POLY1305 are allowed"
            ))),
        }
    }

    /// Accept only the PQE SASL mechanism. SIMPLE is allowed only when PQE is off.
    pub fn mechanism(name: &str, pqe_required: bool) -> Result<(), PqeError> {
        let normalized = normalize(name);
        if normalized == "pqe-mlkem1024-mldsa87" {
            return Ok(());
        }
        if !pqe_required && (normalized == "simple" || normalized.is_empty()) {
            return Ok(());
        }
        Err(PqeError::policy(format!(
            "mechanism {name} is rejected; PQE requires {PQE_MECHANISM}"
        )))
    }

    /// Reject any classical, weak, or downgrade algorithm name.
    pub fn reject_weak(name: &str) -> Result<(), PqeError> {
        let normalized = normalize(name);
        if is_weak(&normalized) {
            return Err(PqeError::policy(format!(
                "algorithm {name} is rejected; only ML-KEM-1024, ML-DSA-87, AES-256-GCM, ChaCha20-Poly1305, SHA-384, SHA-512, HKDF-SHA-512, and HMAC-SHA-512 are allowed"
            )));
        }
        Ok(())
    }

    /// Hash names accepted by this crate.
    pub fn hash(name: &str) -> Result<(), PqeError> {
        match normalize(name).as_str() {
            "sha-384" | "sha384" | "sha-512" | "sha512" => Ok(()),
            other => Err(PqeError::policy(format!(
                "hash {other} is rejected; only SHA-384 or SHA-512 are allowed"
            ))),
        }
    }
}

/// Runtime policy loaded from Hadoop configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PqePolicy {
    pub authentication: AuthMode,
    pub cipher: PqeCipher,
}

impl Default for PqePolicy {
    fn default() -> Self {
        Self {
            authentication: AuthMode::Simple,
            cipher: PqeCipher::Aes256Gcm,
        }
    }
}

impl PqePolicy {
    pub fn parse(authentication: &str, cipher: &str) -> Result<Self, PqeError> {
        Ok(Self {
            authentication: AlgorithmValidator::authentication(authentication)?,
            cipher: AlgorithmValidator::cipher(cipher)?,
        })
    }

    /// When PQE is required, SIMPLE / TOKEN / KERBEROS are downgrades.
    pub fn reject_downgrade(&self, offered: &str) -> Result<(), PqeError> {
        if !self.authentication.requires_pqe() {
            return AlgorithmValidator::mechanism(offered, false);
        }
        AlgorithmValidator::mechanism(offered, true)?;
        let normalized = normalize(offered);
        if normalized == "simple" || normalized == "token" || normalized == "kerberos" {
            return Err(PqeError::policy(format!(
                "downgrade to {offered} is rejected while hadoop.security.authentication=pqe"
            )));
        }
        Ok(())
    }
}

fn normalize(name: &str) -> String {
    name.trim().to_ascii_lowercase().replace('_', "-")
}

fn is_weak(normalized: &str) -> bool {
    const WEAK: &[&str] = &[
        "rsa",
        "ecdsa",
        "ecdh",
        "x25519",
        "ed25519",
        "kerberos",
        "gssapi",
        "digest-md5",
        "digestmd5",
        "aes-128",
        "aes128",
        "aes-128-gcm",
        "aes128gcm",
        "3des",
        "des",
        "desede",
        "rc4",
        "sha1",
        "sha-1",
        "md5",
        "hmac-md5",
        "hmac-sha1",
        "hmac-sha-1",
        "aes/ctr",
        "aes-ctr",
        "nopadding",
        "sm4",
    ];
    WEAK.iter().any(|weak| {
        normalized == *weak
            || normalized.starts_with(&format!("{weak}-"))
            || normalized.contains(&format!("-{weak}"))
            || normalized.contains(weak)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_simple_or_pqe() {
        assert_eq!(
            AlgorithmValidator::authentication("simple").unwrap(),
            AuthMode::Simple
        );
        assert_eq!(
            AlgorithmValidator::authentication("PQE").unwrap(),
            AuthMode::Pqe
        );
    }

    #[test]
    fn rejects_every_listed_weak_algorithm() {
        for name in [
            "kerberos",
            "digest-md5",
            "rsa",
            "ecdsa",
            "aes-128",
            "3des",
            "rc4",
            "sha1",
            "md5",
            "gssapi",
            "ecdh",
            "x25519",
            "ed25519",
        ] {
            assert!(
                AlgorithmValidator::reject_weak(name).is_err(),
                "{name} must be rejected"
            );
            assert!(
                AlgorithmValidator::authentication(name).is_err()
                    || name == "simple"
                    || name == "pqe",
                "{name} must not be accepted as authentication"
            );
        }
        assert!(AlgorithmValidator::cipher("aes-128").is_err());
        assert!(AlgorithmValidator::cipher("AES-128-GCM").is_err());
        assert!(AlgorithmValidator::hash("sha1").is_err());
        assert!(AlgorithmValidator::hash("md5").is_err());
    }

    #[test]
    fn pqe_policy_rejects_simple_downgrade() {
        let policy = PqePolicy::parse("pqe", "AES-256-GCM").unwrap();
        assert!(policy.reject_downgrade("SIMPLE").is_err());
        assert!(policy.reject_downgrade("KERBEROS").is_err());
        assert!(policy.reject_downgrade("TOKEN").is_err());
        policy.reject_downgrade(PQE_MECHANISM).unwrap();
    }
}
