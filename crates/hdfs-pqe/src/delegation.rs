//! PQE-only HDFS delegation tokens.
//!
//! Tokens are authenticated with HMAC-SHA-512 binding to a NameNode master
//! key and an ML-DSA-87 signature from the NameNode identity. Classical
//! Hadoop token authenticators (HMAC-SHA1, MD5, RSA, ECDSA, unsigned) are
//! rejected.

use hdfs_proto::vendor::hadoop::common::TokenProto;
use prost::Message;

use crate::error::PqeError;
use crate::identity::{PqeIdentityKeypair, PqePublicKey};
use crate::kdf::{hmac_sha512, hmac_sha512_verify, sha512};
use crate::policy::AlgorithmValidator;

/// Token kind issued and accepted by this implementation.
pub const TOKEN_KIND: &str = "HDFS_PQE_DELEGATION_TOKEN";
/// Classical Hadoop HDFS delegation token kind. Always rejected.
pub const CLASSICAL_TOKEN_KIND: &str = "HDFS_DELEGATION_TOKEN";
/// Algorithm suite bound into every PQE token password.
pub const TOKEN_ALGORITHM: &str = "ML-DSA-87+HMAC-SHA-512";
/// Password magic. Distinguishes PQE authenticators from HMAC-SHA1 (20 bytes).
pub const TOKEN_MAGIC: &[u8; 4] = b"PQE1";
/// Connection-context prefix that presents a PQE token as `realUser`.
pub const TOKEN_PRESENT_PREFIX: &str = "pqe-dt:";
/// Hadoop `AbstractDelegationTokenIdentifier` version used for field layout.
pub const IDENTIFIER_VERSION: u8 = 0;
/// HMAC-SHA-512 tag length.
pub const HMAC_SHA512_LEN: usize = 64;
/// Hadoop HMAC-SHA1 password length. Always rejected.
pub const HMAC_SHA1_LEN: usize = 20;
/// MD5 digest length. Always rejected.
pub const MD5_LEN: usize = 16;

const MAX_TEXT: usize = 8 * 1024;

/// Hadoop 3.5.0 `DelegationTokenIdentifier` fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DelegationTokenIdentifier {
    pub owner: String,
    pub renewer: String,
    pub real_user: String,
    pub issue_date: u64,
    pub max_date: u64,
    pub sequence: u32,
    pub master_key_id: u32,
}

impl DelegationTokenIdentifier {
    /// Hadoop writable encoding: version, Text fields, vlong dates, vint ids.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.push(IDENTIFIER_VERSION);
        write_text(&mut out, &self.owner);
        write_text(&mut out, &self.renewer);
        write_text(&mut out, &self.real_user);
        write_vlong(&mut out, self.issue_date as i64);
        write_vlong(&mut out, self.max_date as i64);
        write_vlong(&mut out, i64::from(self.sequence));
        write_vlong(&mut out, i64::from(self.master_key_id));
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, PqeError> {
        let mut cursor = Cursor::new(bytes);
        let version = cursor.u8()?;
        if version != IDENTIFIER_VERSION {
            return Err(PqeError::policy(format!(
                "delegation token identifier version {version} is rejected"
            )));
        }
        let ident = Self {
            owner: cursor.text()?,
            renewer: cursor.text()?,
            real_user: cursor.text()?,
            issue_date: cursor.vlong()? as u64,
            max_date: cursor.vlong()? as u64,
            sequence: u32::try_from(cursor.vlong()?).map_err(|_| {
                PqeError::policy("delegation token sequence does not fit in 32 bits")
            })?,
            master_key_id: u32::try_from(cursor.vlong()?).map_err(|_| {
                PqeError::policy("delegation token master key id does not fit in 32 bits")
            })?,
        };
        cursor.finish()?;
        Ok(ident)
    }
}

/// Issue a PQE password: magic, HMAC-SHA-512, ML-DSA-87 signature.
pub fn seal_password(
    identity: &PqeIdentityKeypair,
    master_key: &[u8],
    identifier: &[u8],
    kind: &str,
    service: &str,
) -> Result<Vec<u8>, PqeError> {
    reject_classical_kind(kind)?;
    AlgorithmValidator::reject_weak(TOKEN_ALGORITHM)?;
    if master_key.len() < 32 {
        return Err(PqeError::identity(
            "PQE delegation master key must be at least 32 bytes",
        ));
    }
    let binding = token_binding(identifier, kind, service);
    let mac = hmac_sha512(master_key, &binding)?;
    let digest = sha512(&binding);
    let mut signed = Vec::with_capacity(digest.len() + mac.len());
    signed.extend_from_slice(&digest);
    signed.extend_from_slice(&mac);
    let signature = identity.sign(&signed)?;
    let mut password = Vec::with_capacity(TOKEN_MAGIC.len() + mac.len() + signature.len());
    password.extend_from_slice(TOKEN_MAGIC);
    password.extend_from_slice(&mac);
    password.extend_from_slice(&signature);
    Ok(password)
}

/// Verify a presented PQE password. Classical lengths and kinds fail first.
pub fn verify_password(
    public: &PqePublicKey,
    master_key: &[u8],
    identifier: &[u8],
    kind: &str,
    service: &str,
    password: &[u8],
) -> Result<(), PqeError> {
    reject_presented_token(kind, identifier, password)?;
    let binding = token_binding(identifier, kind, service);
    let mac = &password[TOKEN_MAGIC.len()..TOKEN_MAGIC.len() + HMAC_SHA512_LEN];
    hmac_sha512_verify(master_key, &binding, mac)?;
    let digest = sha512(&binding);
    let mut signed = Vec::with_capacity(digest.len() + mac.len());
    signed.extend_from_slice(&digest);
    signed.extend_from_slice(mac);
    public.verify(&signed, &password[TOKEN_MAGIC.len() + HMAC_SHA512_LEN..])
}

/// Hard-reject classical, weak, unsigned, or truncated authenticators.
pub fn reject_presented_token(
    kind: &str,
    identifier: &[u8],
    password: &[u8],
) -> Result<(), PqeError> {
    reject_classical_kind(kind)?;
    if identifier.is_empty() {
        return Err(PqeError::policy(
            "unsigned delegation token identifier is rejected",
        ));
    }
    if password.is_empty() {
        return Err(PqeError::policy("unsigned delegation token is rejected"));
    }
    if password.len() == MD5_LEN {
        return Err(PqeError::policy(
            "MD5 delegation token authenticator is rejected",
        ));
    }
    if password.len() == HMAC_SHA1_LEN {
        return Err(PqeError::policy(
            "HMAC-SHA1 delegation token authenticator is rejected",
        ));
    }
    if password.len() < TOKEN_MAGIC.len() + HMAC_SHA512_LEN + 64 {
        return Err(PqeError::policy(
            "delegation token password is too short for ML-DSA-87 + HMAC-SHA-512",
        ));
    }
    if &password[..TOKEN_MAGIC.len()] != TOKEN_MAGIC {
        return Err(PqeError::policy(
            "delegation token password is not a PQE ML-DSA-87 + HMAC-SHA-512 authenticator",
        ));
    }
    let _ = DelegationTokenIdentifier::decode(identifier)?;
    Ok(())
}

/// Reject Hadoop `HDFS_DELEGATION_TOKEN` and any weak algorithm name.
pub fn reject_classical_kind(kind: &str) -> Result<(), PqeError> {
    let normalized = kind.trim();
    if normalized.is_empty() {
        return Err(PqeError::policy("delegation token kind is missing"));
    }
    if normalized.eq_ignore_ascii_case(CLASSICAL_TOKEN_KIND) {
        return Err(PqeError::policy(
            "classical HDFS_DELEGATION_TOKEN is rejected; only HDFS_PQE_DELEGATION_TOKEN is allowed",
        ));
    }
    AlgorithmValidator::reject_weak(normalized)?;
    if !normalized.eq_ignore_ascii_case(TOKEN_KIND) {
        return Err(PqeError::policy(format!(
            "delegation token kind {kind} is rejected; only {TOKEN_KIND} is allowed"
        )));
    }
    Ok(())
}

/// Encode a token for connection-context presentation.
#[must_use]
pub fn present_token(token: &TokenProto) -> String {
    let bytes = token.encode_to_vec();
    format!(
        "{TOKEN_PRESENT_PREFIX}{}",
        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, bytes)
    )
}

/// Decode a presented connection-context token, if the prefix is present.
pub fn parse_presented_token(real_user: &str) -> Result<Option<TokenProto>, PqeError> {
    let Some(encoded) = real_user.strip_prefix(TOKEN_PRESENT_PREFIX) else {
        return Ok(None);
    };
    let bytes = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded)
        .map_err(|_| PqeError::policy("presented PQE delegation token is not valid base64"))?;
    let token = TokenProto::decode(bytes.as_slice())
        .map_err(|_| PqeError::policy("presented PQE delegation token is not a TokenProto"))?;
    reject_presented_token(&token.kind, &token.identifier, &token.password)?;
    Ok(Some(token))
}

fn token_binding(identifier: &[u8], kind: &str, service: &str) -> Vec<u8> {
    let mut binding = Vec::new();
    binding.extend_from_slice(TOKEN_ALGORITHM.as_bytes());
    binding.extend_from_slice(&(identifier.len() as u64).to_be_bytes());
    binding.extend_from_slice(identifier);
    binding.extend_from_slice(&(kind.len() as u64).to_be_bytes());
    binding.extend_from_slice(kind.as_bytes());
    binding.extend_from_slice(&(service.len() as u64).to_be_bytes());
    binding.extend_from_slice(service.as_bytes());
    binding
}

fn write_text(out: &mut Vec<u8>, value: &str) {
    let bytes = value.as_bytes();
    write_vlong(out, bytes.len() as i64);
    out.extend_from_slice(bytes);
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

struct Cursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn finish(self) -> Result<(), PqeError> {
        if self.pos == self.data.len() {
            Ok(())
        } else {
            Err(PqeError::policy(
                "delegation token identifier has trailing bytes",
            ))
        }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], PqeError> {
        if self.pos + len > self.data.len() {
            return Err(PqeError::policy("delegation token identifier ended early"));
        }
        let start = self.pos;
        self.pos += len;
        Ok(&self.data[start..self.pos])
    }

    fn u8(&mut self) -> Result<u8, PqeError> {
        Ok(self.take(1)?[0])
    }

    fn text(&mut self) -> Result<String, PqeError> {
        let len = self.vlong()?;
        if len < 0 {
            return Err(PqeError::policy("delegation token text length is negative"));
        }
        let len = usize::try_from(len)
            .map_err(|_| PqeError::policy("delegation token text length does not fit"))?;
        if len > MAX_TEXT {
            return Err(PqeError::policy(format!(
                "delegation token text is {len} bytes"
            )));
        }
        String::from_utf8(self.take(len)?.to_vec())
            .map_err(|_| PqeError::policy("delegation token text is not UTF-8"))
    }

    fn vlong(&mut self) -> Result<i64, PqeError> {
        let first = self.u8()? as i8;
        let len = vint_size(first);
        if len == 1 {
            return Ok(i64::from(first));
        }
        let mut value = 0i64;
        for _ in 0..(len - 1) {
            value = (value << 8) | i64::from(self.u8()?);
        }
        if is_negative_vint(first) {
            Ok(!value)
        } else {
            Ok(value)
        }
    }
}

fn vint_size(value: i8) -> usize {
    if value >= -112 {
        1
    } else if value < -120 {
        (-119 - i32::from(value)) as usize
    } else {
        (-111 - i32::from(value)) as usize
    }
}

fn is_negative_vint(value: i8) -> bool {
    value < -120 || (-112..0).contains(&value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::PqeIdentityKeypair;

    fn sample_ident() -> DelegationTokenIdentifier {
        DelegationTokenIdentifier {
            owner: "alice".into(),
            renewer: "yarn".into(),
            real_user: String::new(),
            issue_date: 1_700_000_000_000,
            max_date: 1_700_000_100_000,
            sequence: 7,
            master_key_id: 1,
        }
    }

    #[test]
    fn identifier_round_trip_matches_hadoop_writable_layout() {
        let ident = sample_ident();
        let bytes = ident.encode();
        assert_eq!(bytes[0], IDENTIFIER_VERSION);
        assert_eq!(DelegationTokenIdentifier::decode(&bytes).unwrap(), ident);
    }

    #[test]
    fn pqe_password_verifies_and_tamper_fails() {
        let nn = PqeIdentityKeypair::generate();
        let key = crate::kdf::random_bytes(64).unwrap();
        let ident = sample_ident().encode();
        let password = seal_password(&nn, &key, &ident, TOKEN_KIND, "nn:8020").unwrap();
        verify_password(
            nn.public_key(),
            &key,
            &ident,
            TOKEN_KIND,
            "nn:8020",
            &password,
        )
        .unwrap();
        let mut tampered = password.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 0x01;
        assert!(verify_password(
            nn.public_key(),
            &key,
            &ident,
            TOKEN_KIND,
            "nn:8020",
            &tampered,
        )
        .is_err());
        let stranger = PqeIdentityKeypair::generate();
        assert!(verify_password(
            stranger.public_key(),
            &key,
            &ident,
            TOKEN_KIND,
            "nn:8020",
            &password,
        )
        .is_err());
    }

    #[test]
    fn classical_authenticators_are_rejected() {
        let ident = sample_ident().encode();
        assert!(reject_presented_token(CLASSICAL_TOKEN_KIND, &ident, &[0u8; 20]).is_err());
        assert!(reject_presented_token(TOKEN_KIND, &ident, &[]).is_err());
        assert!(reject_presented_token(TOKEN_KIND, &ident, &[0u8; 16]).is_err());
        assert!(reject_presented_token(TOKEN_KIND, &ident, &[0u8; 20]).is_err());
        assert!(reject_classical_kind("HMAC-SHA1").is_err());
        assert!(reject_classical_kind("RSA").is_err());
        assert!(reject_classical_kind("ECDSA").is_err());
        assert!(reject_classical_kind("MD5").is_err());
        AlgorithmValidator::reject_weak("hmac-sha1").unwrap_err();
    }
}
