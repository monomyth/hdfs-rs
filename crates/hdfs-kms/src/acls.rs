//! Hadoop KMS ACL model (`kms-acls.xml` + key ACLs + blacklists + proxyuser).
//!
//! Mirrors `org.apache.hadoop.crypto.key.kms.server.KMSACLs` and
//! `KeyAuthorizationKeyProvider`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::RwLock;
use std::time::SystemTime;

/// Operation-level KMS ACL types (`KMSACLs.Type`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum KmsAclType {
    Create,
    Delete,
    Rollover,
    Get,
    GetKeys,
    GetMetadata,
    SetKeyMaterial,
    GenerateEek,
    DecryptEek,
}

impl KmsAclType {
    pub const ALL: [KmsAclType; 9] = [
        Self::Create,
        Self::Delete,
        Self::Rollover,
        Self::Get,
        Self::GetKeys,
        Self::GetMetadata,
        Self::SetKeyMaterial,
        Self::GenerateEek,
        Self::DecryptEek,
    ];

    pub fn suffix(self) -> &'static str {
        match self {
            Self::Create => "CREATE",
            Self::Delete => "DELETE",
            Self::Rollover => "ROLLOVER",
            Self::Get => "GET",
            Self::GetKeys => "GET_KEYS",
            Self::GetMetadata => "GET_METADATA",
            Self::SetKeyMaterial => "SET_KEY_MATERIAL",
            Self::GenerateEek => "GENERATE_EEK",
            Self::DecryptEek => "DECRYPT_EEK",
        }
    }

    pub fn acl_key(self) -> String {
        format!("hadoop.kms.acl.{}", self.suffix())
    }

    pub fn blacklist_key(self) -> String {
        format!("hadoop.kms.blacklist.{}", self.suffix())
    }
}

/// Key-level ACL operations (`KeyAuthorizationKeyProvider.KeyOpType`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum KeyOpType {
    All,
    Read,
    Management,
    GenerateEek,
    DecryptEek,
}

impl KeyOpType {
    pub fn suffix(self) -> &'static str {
        match self {
            Self::All => "ALL",
            Self::Read => "READ",
            Self::Management => "MANAGEMENT",
            Self::GenerateEek => "GENERATE_EEK",
            Self::DecryptEek => "DECRYPT_EEK",
        }
    }
}

/// Hadoop `AccessControlList`: `"*"`, `""` (nobody), or `"u1,u2 g1,g2"`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccessControlList {
    pub all_allowed: bool,
    pub users: HashSet<String>,
    pub groups: HashSet<String>,
}

impl AccessControlList {
    pub fn allow_all() -> Self {
        Self {
            all_allowed: true,
            users: HashSet::new(),
            groups: HashSet::new(),
        }
    }

    pub fn deny_all() -> Self {
        Self {
            all_allowed: false,
            users: HashSet::new(),
            groups: HashSet::new(),
        }
    }

    pub fn parse(raw: &str) -> Self {
        let trimmed = raw.trim();
        if trimmed == "*" {
            return Self::allow_all();
        }
        if trimmed.is_empty() {
            return Self::deny_all();
        }
        let mut parts = trimmed.splitn(2, char::is_whitespace);
        let users_part = parts.next().unwrap_or("");
        let groups_part = parts.next().unwrap_or("").trim();
        let users = users_part
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect();
        let groups = groups_part
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect();
        Self {
            all_allowed: false,
            users,
            groups,
        }
    }

    pub fn is_user_allowed(&self, user: &str, user_groups: &[String]) -> bool {
        if self.all_allowed {
            return true;
        }
        if self.users.contains(user) {
            return true;
        }
        user_groups.iter().any(|g| self.groups.contains(g))
    }
}

#[derive(Clone, Debug)]
struct AclSnapshot {
    op_acls: HashMap<KmsAclType, AccessControlList>,
    op_blacklists: HashMap<KmsAclType, AccessControlList>,
    key_acls: HashMap<String, HashMap<KeyOpType, AccessControlList>>,
    default_key_acls: HashMap<KeyOpType, AccessControlList>,
    whitelist_key_acls: HashMap<KeyOpType, AccessControlList>,
    key_auth_enabled: bool,
    proxyusers: HashMap<String, ProxyUserRule>,
    mtime: Option<SystemTime>,
}

#[derive(Clone, Debug, Default)]
struct ProxyUserRule {
    users: AccessControlList,
    hosts: AccessControlList,
}

impl Default for AccessControlList {
    fn default() -> Self {
        Self::deny_all()
    }
}

impl AclSnapshot {
    fn from_props(
        acls_props: &BTreeMap<String, String>,
        site_props: &BTreeMap<String, String>,
        mtime: Option<SystemTime>,
    ) -> Self {
        let mut op_acls = HashMap::new();
        let mut op_blacklists = HashMap::new();
        for ty in KmsAclType::ALL {
            // Hadoop KMSACLs default is "*" when not explicitly set.
            let acl_val = acls_props
                .get(&ty.acl_key())
                .map(String::as_str)
                .unwrap_or("*");
            op_acls.insert(ty, AccessControlList::parse(acl_val));
            let bl_val = acls_props
                .get(&ty.blacklist_key())
                .map(String::as_str)
                .unwrap_or("");
            op_blacklists.insert(ty, AccessControlList::parse(bl_val));
        }

        let mut key_acls: HashMap<String, HashMap<KeyOpType, AccessControlList>> = HashMap::new();
        let mut default_key_acls: HashMap<KeyOpType, AccessControlList> = HashMap::new();
        let mut whitelist_key_acls: HashMap<KeyOpType, AccessControlList> = HashMap::new();

        for (k, v) in acls_props {
            if let Some(rest) = k.strip_prefix("key.acl.") {
                if let Some((key_name, op_str)) = rest.rsplit_once('.') {
                    if let Some(op) = parse_key_op(op_str) {
                        key_acls
                            .entry(key_name.to_string())
                            .or_default()
                            .insert(op, AccessControlList::parse(v));
                    }
                }
            } else if let Some(op_str) = k.strip_prefix("default.key.acl.") {
                if let Some(op) = parse_key_op(op_str) {
                    default_key_acls.insert(op, AccessControlList::parse(v));
                }
            } else if let Some(op_str) = k.strip_prefix("whitelist.key.acl.") {
                if let Some(op) = parse_key_op(op_str) {
                    whitelist_key_acls.insert(op, AccessControlList::parse(v));
                }
            }
        }

        // Stock Hadoop kms-acls.xml defaults when no kms-acls.xml file is provided.
        if acls_props.is_empty() {
            for op in [
                KeyOpType::Management,
                KeyOpType::GenerateEek,
                KeyOpType::DecryptEek,
                KeyOpType::Read,
            ] {
                default_key_acls.insert(op, AccessControlList::allow_all());
            }
        }

        let key_auth_enabled = site_props
            .get("hadoop.kms.key.authorization.enable")
            .map(|v| !v.trim().eq_ignore_ascii_case("false"))
            .unwrap_or(true);

        let mut proxyusers: HashMap<String, ProxyUserRule> = HashMap::new();
        for (k, v) in site_props {
            if let Some(rest) = k.strip_prefix("hadoop.kms.proxyuser.") {
                if let Some((user, attr)) = rest.rsplit_once('.') {
                    let rule = proxyusers.entry(user.to_string()).or_default();
                    match attr {
                        "users" => rule.users = AccessControlList::parse(v),
                        "hosts" => rule.hosts = AccessControlList::parse(v),
                        _ => {}
                    }
                }
            }
        }

        Self {
            op_acls,
            op_blacklists,
            key_acls,
            default_key_acls,
            whitelist_key_acls,
            key_auth_enabled,
            proxyusers,
            mtime,
        }
    }
}

fn parse_key_op(s: &str) -> Option<KeyOpType> {
    match s.trim() {
        "ALL" => Some(KeyOpType::All),
        "READ" => Some(KeyOpType::Read),
        "MANAGEMENT" => Some(KeyOpType::Management),
        "GENERATE_EEK" => Some(KeyOpType::GenerateEek),
        "DECRYPT_EEK" => Some(KeyOpType::DecryptEek),
        _ => None,
    }
}

/// Live KMS ACL manager with optional mtime-based hot-reload of `kms-acls.xml`.
pub struct KmsAcls {
    acls_path: Option<PathBuf>,
    site_props: BTreeMap<String, String>,
    state: RwLock<AclSnapshot>,
}

impl KmsAcls {
    pub fn load(acls_path: Option<PathBuf>, site_props: BTreeMap<String, String>) -> Self {
        let (acls_props, mtime) = match &acls_path {
            Some(p) if p.is_file() => (read_xml_props(p), file_mtime(p)),
            _ => (BTreeMap::new(), None),
        };
        let snap = AclSnapshot::from_props(&acls_props, &site_props, mtime);
        Self {
            acls_path,
            site_props,
            state: RwLock::new(snap),
        }
    }

    pub fn from_props(
        acls_props: BTreeMap<String, String>,
        site_props: BTreeMap<String, String>,
    ) -> Self {
        let snap = AclSnapshot::from_props(&acls_props, &site_props, None);
        Self {
            acls_path: None,
            site_props,
            state: RwLock::new(snap),
        }
    }

    fn maybe_reload(&self) {
        let Some(path) = &self.acls_path else {
            return;
        };
        let current_mtime = file_mtime(path);
        let needs_reload = {
            let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
            guard.mtime != current_mtime
        };
        if needs_reload {
            let acls_props = read_xml_props(path);
            let snap = AclSnapshot::from_props(&acls_props, &self.site_props, current_mtime);
            *self.state.write().unwrap_or_else(|e| e.into_inner()) = snap;
        }
    }

    /// Check operation-level ACL and blacklist.
    pub fn has_access(&self, op: KmsAclType, user: &str) -> bool {
        self.maybe_reload();
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        let groups: Vec<String> = Vec::new();
        if let Some(bl) = guard.op_blacklists.get(&op) {
            if bl.is_user_allowed(user, &groups) {
                return false;
            }
        }
        guard
            .op_acls
            .get(&op)
            .map(|acl| acl.is_user_allowed(user, &groups))
            .unwrap_or(false)
    }

    /// Assert operation-level access, returning an error message on denial.
    pub fn assert_access(
        &self,
        op: KmsAclType,
        user: &str,
        key_name: Option<&str>,
    ) -> Result<(), String> {
        if self.has_access(op, user) {
            return Ok(());
        }
        match key_name {
            Some(k) => Err(format!(
                "User [{user}] is not authorized to perform [{}] on key with ACL name [{k}]!!",
                op.suffix()
            )),
            None => Err(format!(
                "User [{user}] is not authorized to perform [{}]!!",
                op.suffix()
            )),
        }
    }

    /// Check key-level ACL (`KeyAuthorizationKeyProvider`).
    pub fn assert_key_access(
        &self,
        acl_name: &str,
        user: &str,
        op: KeyOpType,
    ) -> Result<(), String> {
        self.maybe_reload();
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        if !guard.key_auth_enabled {
            return Ok(());
        }
        let groups: Vec<String> = Vec::new();

        // Whitelist grants access regardless of key-specific ACLs.
        if let Some(wl) = guard.whitelist_key_acls.get(&op) {
            if wl.is_user_allowed(user, &groups) {
                return Ok(());
            }
        }
        if let Some(wl_all) = guard.whitelist_key_acls.get(&KeyOpType::All) {
            if wl_all.is_user_allowed(user, &groups) {
                return Ok(());
            }
        }

        // If key-specific ACLs exist for this key, check them; otherwise fall back to default.key.acl.*
        if let Some(per_key) = guard.key_acls.get(acl_name) {
            if per_key
                .get(&KeyOpType::All)
                .is_some_and(|a| a.is_user_allowed(user, &groups))
            {
                return Ok(());
            }
            if per_key
                .get(&op)
                .is_some_and(|a| a.is_user_allowed(user, &groups))
            {
                return Ok(());
            }
            return Err(format!(
                "User [{user}] is not authorized to perform [{}] on key with ACL name [{acl_name}]!!",
                op.suffix()
            ));
        }

        if guard
            .default_key_acls
            .get(&KeyOpType::All)
            .is_some_and(|a| a.is_user_allowed(user, &groups))
            || guard
                .default_key_acls
                .get(&op)
                .is_some_and(|a| a.is_user_allowed(user, &groups))
        {
            return Ok(());
        }

        Err(format!(
            "User [{user}] is not authorized to perform [{}] on key with ACL name [{acl_name}]!!",
            op.suffix()
        ))
    }

    /// Authorize proxyuser `doAs` impersonation.
    pub fn authorize_proxy(
        &self,
        real_user: &str,
        do_as: &str,
        remote_host: &str,
    ) -> Result<(), String> {
        self.maybe_reload();
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        let Some(rule) = guard.proxyusers.get(real_user) else {
            return Err(format!(
                "User: {real_user} is not allowed to impersonate {do_as}"
            ));
        };
        let empty: Vec<String> = Vec::new();
        if !rule.users.is_user_allowed(do_as, &empty) {
            return Err(format!(
                "User: {real_user} is not allowed to impersonate {do_as}"
            ));
        }
        if !rule.hosts.is_user_allowed(remote_host, &empty) {
            return Err(format!(
                "Unauthorized connection for super-user: {real_user} from IP {remote_host}"
            ));
        }
        Ok(())
    }
}

fn file_mtime(path: &Path) -> Option<SystemTime> {
    std::fs::metadata(path).ok()?.modified().ok()
}

/// Parse Hadoop `<configuration><property><name>...</name><value>...</value></property></configuration>`.
pub fn read_xml_props(path: &Path) -> BTreeMap<String, String> {
    let Ok(text) = std::fs::read_to_string(path) else {
        return BTreeMap::new();
    };
    parse_xml_props(&text)
}

pub fn parse_xml_props(text: &str) -> BTreeMap<String, String> {
    let cleaned = strip_xml_comments(text);
    let mut out = BTreeMap::new();
    let mut rest = cleaned.as_str();
    while let Some(start) = rest.find("<property") {
        let Some(end_rel) = rest[start..].find("</property>") else {
            break;
        };
        let end = start + end_rel;
        let block = &rest[start..end];
        if let (Some(name), Some(val)) = (
            between(block, "<name>", "</name>"),
            between(block, "<value>", "</value>"),
        ) {
            let n = name.trim();
            if !n.is_empty() {
                out.insert(n.to_string(), val.trim().to_string());
            }
        }
        rest = &rest[end + "</property>".len()..];
    }
    out
}

fn strip_xml_comments(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("<!--") {
        out.push_str(&rest[..start]);
        match rest[start + 4..].find("-->") {
            Some(end) => rest = &rest[start + 4 + end + 3..],
            None => return out,
        }
    }
    out.push_str(rest);
    out
}

fn between<'a>(s: &'a str, a: &str, b: &str) -> Option<&'a str> {
    let i = s.find(a)? + a.len();
    let j = s[i..].find(b)? + i;
    Some(&s[i..j])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blacklist_overrides_wildcard_acl() {
        let mut props = BTreeMap::new();
        props.insert("hadoop.kms.acl.DECRYPT_EEK".into(), "*".into());
        props.insert(
            "hadoop.kms.blacklist.DECRYPT_EEK".into(),
            "hdfs,mallory".into(),
        );
        let acls = KmsAcls::from_props(props, BTreeMap::new());
        assert!(acls.has_access(KmsAclType::DecryptEek, "alice"));
        assert!(!acls.has_access(KmsAclType::DecryptEek, "hdfs"));
        assert!(!acls.has_access(KmsAclType::DecryptEek, "mallory"));
    }

    #[test]
    fn key_acl_overrides_default_and_respects_whitelist() {
        let mut props = BTreeMap::new();
        props.insert("default.key.acl.DECRYPT_EEK".into(), "*".into());
        props.insert("key.acl.secretkey.DECRYPT_EEK".into(), "alice".into());
        props.insert("whitelist.key.acl.DECRYPT_EEK".into(), "admin".into());
        let acls = KmsAcls::from_props(props, BTreeMap::new());
        assert!(acls
            .assert_key_access("secretkey", "alice", KeyOpType::DecryptEek)
            .is_ok());
        assert!(acls
            .assert_key_access("secretkey", "admin", KeyOpType::DecryptEek)
            .is_ok());
        assert!(acls
            .assert_key_access("secretkey", "bob", KeyOpType::DecryptEek)
            .is_err());
        assert!(acls
            .assert_key_access("otherkey", "bob", KeyOpType::DecryptEek)
            .is_ok());
    }
}
