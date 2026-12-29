//! PQE HTTP request authentication using ML-DSA-87 signatures over request metadata + SHA-512 body digest.

use std::fmt::Write as _;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::error::PqeError;
use crate::identity::PqeIdentityKeypair;
use crate::kdf::sha512;
use crate::trust::{PeerBinding, PqeTrustStore};

/// HTTP header carrying PQE ML-DSA-87 request authentication.
pub const PQE_AUTH_HEADER: &str = "X-Hdfs-Pqe-Auth";

const SIGN_DOMAIN: &[u8] = b"hdfs-pqe-http-v1";
const MAX_CLOCK_SKEW_MS: u64 = 300_000;

/// Lowercase hex SHA-512 digest of an HTTP request body.
#[must_use]
pub fn body_sha512_hex(body: &[u8]) -> String {
    hex_encode(&sha512(body))
}

/// Sign an HTTP request with identity and return the X-Hdfs-Pqe-Auth header value.
pub fn sign_http_request(
    identity: &PqeIdentityKeypair,
    method: &str,
    path_and_query: &str,
    body_digest_hex: &str,
) -> Result<String, PqeError> {
    sign_http_request_at(identity, method, path_and_query, body_digest_hex, now_ms())
}

pub fn sign_http_request_at(
    identity: &PqeIdentityKeypair,
    method: &str,
    path_and_query: &str,
    body_digest_hex: &str,
    timestamp_ms: u64,
) -> Result<String, PqeError> {
    let payload = signing_payload(method, path_and_query, timestamp_ms, body_digest_hex);
    let sig = identity.sign(&payload)?;
    Ok(format!(
        "{}:{}:{}",
        identity.public_key().fingerprint_hex(),
        timestamp_ms,
        hex_encode(&sig)
    ))
}

/// Verify an X-Hdfs-Pqe-Auth header value against trust and return the bound peer.
pub fn verify_http_request(
    trust: &PqeTrustStore,
    header_value: &str,
    method: &str,
    path_and_query: &str,
    body_digest_hex: &str,
) -> Result<PeerBinding, PqeError> {
    verify_http_request_at(
        trust,
        header_value,
        method,
        path_and_query,
        body_digest_hex,
        now_ms(),
    )
}

pub fn verify_http_request_at(
    trust: &PqeTrustStore,
    header_value: &str,
    method: &str,
    path_and_query: &str,
    body_digest_hex: &str,
    now: u64,
) -> Result<PeerBinding, PqeError> {
    let mut parts = header_value.trim().splitn(3, ':');
    let fp = parts
        .next()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| PqeError::trust("missing PQE HTTP auth fingerprint"))?;
    let ts_str = parts
        .next()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| PqeError::trust("missing PQE HTTP auth timestamp"))?;
    let sig_hex = parts
        .next()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| PqeError::trust("missing PQE HTTP auth signature"))?;
    let ts: u64 = ts_str
        .parse()
        .map_err(|_| PqeError::trust("invalid PQE HTTP auth timestamp"))?;
    if now.abs_diff(ts) > MAX_CLOCK_SKEW_MS {
        return Err(PqeError::trust(
            "PQE HTTP auth timestamp outside skew window",
        ));
    }
    let (key, binding) = trust
        .find_by_fingerprint_hex(fp)
        .ok_or_else(|| PqeError::trust("PQE HTTP peer key is not in trust store"))?;
    let sig = hex_decode(sig_hex)?;
    let payload = signing_payload(method, path_and_query, ts, body_digest_hex);
    key.verify(&payload, &sig)?;
    Ok(binding.clone())
}

fn signing_payload(
    method: &str,
    path_and_query: &str,
    timestamp_ms: u64,
    body_digest_hex: &str,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(
        SIGN_DOMAIN.len() + method.len() + path_and_query.len() + body_digest_hex.len() + 32,
    );
    out.extend_from_slice(SIGN_DOMAIN);
    out.push(b'\n');
    out.extend_from_slice(method.to_ascii_uppercase().as_bytes());
    out.push(b'\n');
    out.extend_from_slice(path_and_query.as_bytes());
    out.push(b'\n');
    out.extend_from_slice(timestamp_ms.to_string().as_bytes());
    out.push(b'\n');
    out.extend_from_slice(body_digest_hex.as_bytes());
    out
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn hex_decode(hex: &str) -> Result<Vec<u8>, PqeError> {
    if !hex.len().is_multiple_of(2) {
        return Err(PqeError::trust("odd-length hex in PQE HTTP auth"));
    }
    let bytes = hex.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Result<u8, PqeError> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(PqeError::trust("invalid hex character in PQE HTTP auth")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trust::{PeerRole, TrustDomain};

    #[test]
    fn http_auth_sign_and_verify() {
        let nn = PqeIdentityKeypair::generate();
        let stranger = PqeIdentityKeypair::generate();
        let mut trust = PqeTrustStore::new();
        trust
            .pin_bound(
                nn.public_key().clone(),
                PeerBinding::new("hdfs", TrustDomain::Daemon, [PeerRole::NameNode]).unwrap(),
            )
            .unwrap();
        let digest = body_sha512_hex(b"hello");
        let hdr =
            sign_http_request_at(&nn, "PUT", "/imagetransfer?txid=5", &digest, 10_000).unwrap();
        let binding = verify_http_request_at(
            &trust,
            &hdr,
            "PUT",
            "/imagetransfer?txid=5",
            &digest,
            10_500,
        )
        .unwrap();
        assert_eq!(binding.principal, "hdfs");
        assert!(binding.has_role(PeerRole::NameNode));

        assert!(verify_http_request_at(
            &trust,
            &hdr,
            "PUT",
            "/imagetransfer?txid=6",
            &digest,
            10_500
        )
        .is_err());

        assert!(verify_http_request_at(
            &trust,
            &hdr,
            "PUT",
            "/imagetransfer?txid=5",
            &digest,
            1_000_000
        )
        .is_err());

        let bad_hdr =
            sign_http_request_at(&stranger, "PUT", "/imagetransfer?txid=5", &digest, 10_000)
                .unwrap();
        assert!(verify_http_request_at(
            &trust,
            &bad_hdr,
            "PUT",
            "/imagetransfer?txid=5",
            &digest,
            10_500
        )
        .is_err());
    }
}
