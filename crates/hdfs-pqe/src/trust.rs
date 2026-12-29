use std::collections::{BTreeSet, HashMap};
use std::fs;
use std::path::Path;

use crate::error::PqeError;
use crate::identity::PqePublicKey;

const BINDING_PREFIX: &str = "# pqe-binding:";

/// Trust domain separating user/client keys from cluster daemon keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TrustDomain {
    Client,
    Daemon,
}

impl TrustDomain {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Daemon => "daemon",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, PqeError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "client" => Ok(Self::Client),
            "daemon" => Ok(Self::Daemon),
            other => Err(PqeError::trust(format!(
                "unknown PQE trust domain {other:?}"
            ))),
        }
    }
}

/// Authorized HDFS role bound to a pinned ML-DSA-87 public key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PeerRole {
    Client,
    Admin,
    NameNode,
    DataNode,
    JournalNode,
    Zkfc,
}

impl PeerRole {
    #[must_use]
    pub const fn is_daemon(self) -> bool {
        matches!(
            self,
            Self::NameNode | Self::DataNode | Self::JournalNode | Self::Zkfc
        )
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Admin => "admin",
            Self::NameNode => "namenode",
            Self::DataNode => "datanode",
            Self::JournalNode => "journalnode",
            Self::Zkfc => "zkfc",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, PqeError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "client" => Ok(Self::Client),
            "admin" | "superuser" => Ok(Self::Admin),
            "namenode" | "nn" => Ok(Self::NameNode),
            "datanode" | "dn" => Ok(Self::DataNode),
            "journalnode" | "jn" => Ok(Self::JournalNode),
            "zkfc" => Ok(Self::Zkfc),
            other => Err(PqeError::trust(format!("unknown PQE peer role {other:?}"))),
        }
    }
}

/// Immutable principal and role mapping for a pinned ML-DSA-87 key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerBinding {
    pub principal: String,
    pub roles: BTreeSet<PeerRole>,
    pub domain: TrustDomain,
    pub node_id: Option<String>,
    pub namespace: Option<String>,
}

impl PeerBinding {
    pub fn new(
        principal: impl Into<String>,
        domain: TrustDomain,
        roles: impl IntoIterator<Item = PeerRole>,
    ) -> Result<Self, PqeError> {
        let principal = principal.into().trim().to_string();
        if principal.is_empty() {
            return Err(PqeError::trust(
                "PQE peer binding principal must not be empty",
            ));
        }
        let roles: BTreeSet<PeerRole> = roles.into_iter().collect();
        if roles.is_empty() {
            return Err(PqeError::trust(
                "PQE peer binding must include at least one role",
            ));
        }
        if domain == TrustDomain::Client && roles.iter().any(|r| r.is_daemon()) {
            return Err(PqeError::trust(
                "client trust domain key cannot hold daemon roles",
            ));
        }
        Ok(Self {
            principal,
            roles,
            domain,
            node_id: None,
            namespace: None,
        })
    }

    #[must_use]
    pub fn with_node_id(mut self, node_id: impl Into<String>) -> Self {
        let trimmed = node_id.into().trim().to_string();
        self.node_id = if trimmed.is_empty() {
            None
        } else {
            Some(trimmed)
        };
        self
    }

    #[must_use]
    pub fn with_namespace(mut self, namespace: impl Into<String>) -> Self {
        let trimmed = namespace.into().trim().to_string();
        self.namespace = if trimmed.is_empty() {
            None
        } else {
            Some(trimmed)
        };
        self
    }

    /// Least-privilege default binding for an unannotated pinned key.
    #[must_use]
    pub fn default_for_key(key: &PqePublicKey) -> Self {
        let fp = key.fingerprint_hex();
        let short = &fp[..16.min(fp.len())];
        let mut roles = BTreeSet::new();
        roles.insert(PeerRole::Client);
        Self {
            principal: format!("pqe:{short}"),
            roles,
            domain: TrustDomain::Client,
            node_id: None,
            namespace: None,
        }
    }

    #[must_use]
    pub fn has_role(&self, role: PeerRole) -> bool {
        if role.is_daemon() && self.domain != TrustDomain::Daemon {
            return false;
        }
        self.roles.contains(&role)
    }

    #[must_use]
    pub fn is_admin(&self) -> bool {
        self.roles.contains(&PeerRole::Admin)
    }

    #[must_use]
    pub fn is_daemon(&self) -> bool {
        self.domain == TrustDomain::Daemon && self.roles.iter().any(|r| r.is_daemon())
    }

    #[must_use]
    pub fn matches_node_id(&self, expected: &str) -> bool {
        match &self.node_id {
            Some(bound) => bound == expected,
            None => true,
        }
    }

    #[must_use]
    pub fn matches_namespace(&self, expected: &str) -> bool {
        match &self.namespace {
            Some(bound) => bound == expected,
            None => true,
        }
    }

    fn format_header(&self) -> String {
        let roles: Vec<&str> = self.roles.iter().map(|r| r.as_str()).collect();
        let mut line = format!(
            "{BINDING_PREFIX} principal={} domain={} roles={}",
            self.principal,
            self.domain.as_str(),
            roles.join(",")
        );
        if let Some(node_id) = &self.node_id {
            line.push_str(&format!(" node_id={node_id}"));
        }
        if let Some(ns) = &self.namespace {
            line.push_str(&format!(" namespace={ns}"));
        }
        line.push('\n');
        line
    }

    fn parse_header(line: &str) -> Result<Self, PqeError> {
        let body = line
            .trim()
            .strip_prefix(BINDING_PREFIX)
            .ok_or_else(|| PqeError::trust("malformed pqe-binding header"))?;
        let mut principal: Option<String> = None;
        let mut domain = TrustDomain::Client;
        let mut roles: Vec<PeerRole> = Vec::new();
        let mut node_id: Option<String> = None;
        let mut namespace: Option<String> = None;
        for token in body.split_whitespace() {
            let Some((k, v)) = token.split_once('=') else {
                return Err(PqeError::trust(format!(
                    "malformed pqe-binding field {token:?}"
                )));
            };
            match k {
                "principal" => principal = Some(v.to_string()),
                "domain" => domain = TrustDomain::parse(v)?,
                "roles" => {
                    for part in v.split(',').filter(|p| !p.trim().is_empty()) {
                        roles.push(PeerRole::parse(part)?);
                    }
                }
                "node_id" => node_id = Some(v.to_string()),
                "namespace" => namespace = Some(v.to_string()),
                other => {
                    return Err(PqeError::trust(format!(
                        "unknown pqe-binding field {other:?}"
                    )));
                }
            }
        }
        let principal =
            principal.ok_or_else(|| PqeError::trust("pqe-binding header is missing principal="))?;
        let mut binding = Self::new(principal, domain, roles)?;
        if let Some(id) = node_id {
            binding = binding.with_node_id(id);
        }
        if let Some(ns) = namespace {
            binding = binding.with_namespace(ns);
        }
        Ok(binding)
    }
}

/// Pinned ML-DSA-87 public keys for cluster peers with fingerprint -> binding map.
#[derive(Clone, Debug, Default)]
pub struct PqeTrustStore {
    keys: Vec<PqePublicKey>,
    bindings: HashMap<[u8; 64], PeerBinding>,
    by_hex: HashMap<String, usize>,
}

impl PqeTrustStore {
    #[must_use]
    pub fn new() -> Self {
        Self {
            keys: Vec::new(),
            bindings: HashMap::new(),
            by_hex: HashMap::new(),
        }
    }

    /// Pin a key with least-privilege default client binding.
    pub fn pin(&mut self, key: PqePublicKey) {
        let binding = PeerBinding::default_for_key(&key);
        let _ = self.pin_bound(key, binding);
    }

    /// Pin a key with an explicit principal, trust domain, and role binding.
    pub fn pin_bound(&mut self, key: PqePublicKey, binding: PeerBinding) -> Result<(), PqeError> {
        if binding.domain == TrustDomain::Client && binding.roles.iter().any(|r| r.is_daemon()) {
            return Err(PqeError::trust(
                "client trust domain key cannot hold daemon roles",
            ));
        }
        let fp = key.fingerprint();
        let hex = key.fingerprint_hex();
        if let Some(&idx) = self.by_hex.get(&hex) {
            self.keys[idx] = key;
        } else {
            let idx = self.keys.len();
            self.keys.push(key);
            self.by_hex.insert(hex, idx);
        }
        self.bindings.insert(fp, binding);
        Ok(())
    }

    #[must_use]
    pub fn contains(&self, key: &PqePublicKey) -> bool {
        self.bindings.contains_key(&key.fingerprint())
    }

    /// O(1) lookup of the bound principal and roles for a verified peer key.
    #[must_use]
    pub fn binding_for(&self, key: &PqePublicKey) -> Option<&PeerBinding> {
        self.bindings.get(&key.fingerprint())
    }

    /// O(1) lookup of key and binding by lowercase hex SHA-512 fingerprint.
    #[must_use]
    pub fn find_by_fingerprint_hex(&self, hex: &str) -> Option<(&PqePublicKey, &PeerBinding)> {
        let &idx = self.by_hex.get(hex)?;
        let key = self.keys.get(idx)?;
        let binding = self.bindings.get(&key.fingerprint())?;
        Some((key, binding))
    }

    /// Verify that peer is pinned and that signature is valid for message.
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
        let end_label = "-----END HDFS PQE ML-DSA-87 PUBLIC KEY-----";
        while let Some(start) = rest.find(begin) {
            let prefix = &rest[..start];
            let pending_binding = prefix
                .lines()
                .rev()
                .map(str::trim)
                .find(|line| !line.is_empty())
                .filter(|line| line.starts_with(BINDING_PREFIX))
                .map(PeerBinding::parse_header)
                .transpose()?;
            rest = &rest[start..];
            let end = rest.find(end_label).ok_or_else(|| {
                PqeError::trust("trust store PEM is truncated before the public key end marker")
            })?;
            let block = &rest[..end + end_label.len()];
            let key = PqePublicKey::from_pem(block)?;
            if let Some(binding) = pending_binding {
                store.pin_bound(key, binding)?;
            } else {
                store.pin(key);
            }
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
            if let Some(binding) = self.binding_for(key) {
                text.push_str(&binding.format_header());
            }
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

    #[test]
    fn client_domain_cannot_hold_daemon_roles() {
        let err = PeerBinding::new("alice", TrustDomain::Client, [PeerRole::DataNode]);
        assert!(err.is_err());
        let ok = PeerBinding::new("dn1", TrustDomain::Daemon, [PeerRole::DataNode])
            .unwrap()
            .with_node_id("uuid-1")
            .with_namespace("ns1");
        assert!(ok.has_role(PeerRole::DataNode));
        assert!(!ok.is_admin());
        assert!(ok.matches_node_id("uuid-1"));
        assert!(!ok.matches_node_id("uuid-2"));
    }

    #[test]
    fn pem_bundle_round_trips_bindings() {
        let nn = PqeIdentityKeypair::generate();
        let client = PqeIdentityKeypair::generate();
        let mut store = PqeTrustStore::new();
        store
            .pin_bound(
                nn.public_key().clone(),
                PeerBinding::new(
                    "hdfs",
                    TrustDomain::Daemon,
                    [PeerRole::NameNode, PeerRole::Admin],
                )
                .unwrap()
                .with_node_id("nn1")
                .with_namespace("chip-hdfs"),
            )
            .unwrap();
        store.pin(client.public_key().clone());

        let mut pem = String::new();
        for k in [nn.public_key(), client.public_key()] {
            pem.push_str(&store.binding_for(k).unwrap().format_header());
            pem.push_str(&k.to_pem());
        }
        let reloaded = PqeTrustStore::from_pem_bundle(&pem).unwrap();
        let b_nn = reloaded.binding_for(nn.public_key()).unwrap();
        assert_eq!(b_nn.principal, "hdfs");
        assert_eq!(b_nn.domain, TrustDomain::Daemon);
        assert!(b_nn.has_role(PeerRole::NameNode));
        assert!(b_nn.is_admin());
        assert_eq!(b_nn.node_id.as_deref(), Some("nn1"));
        assert_eq!(b_nn.namespace.as_deref(), Some("chip-hdfs"));

        let b_client = reloaded.binding_for(client.public_key()).unwrap();
        assert_eq!(b_client.domain, TrustDomain::Client);
        assert!(!b_client.is_admin());
        assert!(!b_client.has_role(PeerRole::NameNode));
    }
}
