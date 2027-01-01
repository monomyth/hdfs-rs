//! HTTP/1.1 + HTTPS (rustls) Hadoop KMS REST API v1 server.

use std::collections::BTreeMap;
use std::io::{BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{ServerConfig, ServerConnection, Stream};
use serde_json::{json, Value};

use crate::acls::{KeyOpType, KmsAclType, KmsAcls};
use crate::keystore::{
    decode_b64_any, encode_b64_url, KeyMetadataView, KeyStore, KeyVersionView, KeystoreError,
};

const IO_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;

pub struct KmsServer {
    pub keystore: Arc<KeyStore>,
    pub acls: Arc<KmsAcls>,
    pub tls_config: Option<Arc<ServerConfig>>,
}

struct HttpRequest {
    method: String,
    path: String,
    query: Vec<(String, String)>,
    cookie_user: Option<String>,
    body: Vec<u8>,
}

struct HttpResponse {
    status: u16,
    reason: &'static str,
    content_type: &'static str,
    location: Option<String>,
    set_cookie: Option<String>,
    body: Vec<u8>,
}

impl HttpResponse {
    fn json(status: u16, reason: &'static str, val: &Value) -> Self {
        Self {
            status,
            reason,
            content_type: "application/json",
            location: None,
            set_cookie: None,
            body: serde_json::to_vec(val).unwrap_or_else(|_| b"{}".to_vec()),
        }
    }

    fn empty(status: u16, reason: &'static str) -> Self {
        Self {
            status,
            reason,
            content_type: "application/json",
            location: None,
            set_cookie: None,
            body: Vec::new(),
        }
    }

    fn remote_exception(
        status: u16,
        reason: &'static str,
        exc: &str,
        java_class: &str,
        msg: &str,
    ) -> Self {
        Self::json(
            status,
            reason,
            &json!({
                "RemoteException": {
                    "message": msg,
                    "exception": exc,
                    "javaClassName": java_class,
                }
            }),
        )
    }

    fn bad_request(msg: &str) -> Self {
        Self::remote_exception(
            400,
            "Bad Request",
            "IllegalArgumentException",
            "java.lang.IllegalArgumentException",
            msg,
        )
    }

    fn forbidden(msg: &str) -> Self {
        Self::remote_exception(
            403,
            "Forbidden",
            "AuthorizationException",
            "org.apache.hadoop.security.authorize.AuthorizationException",
            msg,
        )
    }

    fn io_error(msg: &str) -> Self {
        Self::remote_exception(
            500,
            "Internal Server Error",
            "IOException",
            "java.io.IOException",
            msg,
        )
    }

    fn unauthorized() -> Self {
        Self {
            status: 401,
            reason: "Unauthorized",
            content_type: "text/plain",
            location: None,
            set_cookie: None,
            body: b"Authentication required\n".to_vec(),
        }
    }

    fn from_ks_err(err: KeystoreError) -> Self {
        match err {
            KeystoreError::BadRequest(m) => Self::bad_request(&m),
            KeystoreError::Io(m) => Self::io_error(&m),
        }
    }

    fn to_bytes(&self) -> Vec<u8> {
        let mut head = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n",
            self.status,
            self.reason,
            self.content_type,
            self.body.len()
        );
        if let Some(loc) = &self.location {
            head.push_str(&format!("Location: {loc}\r\n"));
        }
        if let Some(cookie) = &self.set_cookie {
            head.push_str(&format!("Set-Cookie: {cookie}\r\n"));
        }
        head.push_str("\r\n");
        let mut out = head.into_bytes();
        out.extend_from_slice(&self.body);
        out
    }
}

/// Build a rustls `ServerConfig` from PEM certificate chain and PEM private key files.
pub fn build_tls_server_config(
    cert_path: &Path,
    key_path: &Path,
) -> Result<Arc<ServerConfig>, String> {
    let cert_bytes = std::fs::read(cert_path)
        .map_err(|e| format!("Failed to read TLS cert {}: {e}", cert_path.display()))?;
    let mut cert_reader = BufReader::new(cert_bytes.as_slice());
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("Failed to parse TLS cert PEM: {e}"))?;
    if certs.is_empty() {
        return Err(format!("No certificates found in {}", cert_path.display()));
    }

    let key_bytes = std::fs::read(key_path)
        .map_err(|e| format!("Failed to read TLS key {}: {e}", key_path.display()))?;
    let mut key_reader = BufReader::new(key_bytes.as_slice());
    let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut key_reader)
        .map_err(|e| format!("Failed to parse TLS private key PEM: {e}"))?
        .ok_or_else(|| format!("No private key found in {}", key_path.display()))?;

    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS protocol config error: {e}"))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| format!("TLS cert/key mismatch: {e}"))?;
    Ok(Arc::new(cfg))
}

impl KmsServer {
    pub fn serve(self: Arc<Self>, listener: TcpListener) -> std::io::Result<()> {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            let srv = Arc::clone(&self);
            thread::spawn(move || {
                let _ = srv.handle_connection(stream);
            });
        }
        Ok(())
    }

    fn handle_connection(&self, mut stream: TcpStream) -> std::io::Result<()> {
        let _ = stream.set_read_timeout(Some(IO_TIMEOUT));
        let _ = stream.set_write_timeout(Some(IO_TIMEOUT));
        let remote_ip = stream
            .peer_addr()
            .map(|a| a.ip().to_string())
            .unwrap_or_else(|_| "127.0.0.1".to_string());

        if let Some(tls_cfg) = &self.tls_config {
            let mut conn = ServerConnection::new(Arc::clone(tls_cfg))
                .map_err(|e| std::io::Error::other(e.to_string()))?;
            let mut tls = Stream::new(&mut conn, &mut stream);
            self.handle_stream(&mut tls, &remote_ip)
        } else {
            self.handle_stream(&mut stream, &remote_ip)
        }
    }

    fn handle_stream<S: Read + Write>(&self, io: &mut S, remote_ip: &str) -> std::io::Result<()> {
        let req = match read_http_request(io) {
            Ok(Some(r)) => r,
            Ok(None) => return Ok(()),
            Err(msg) => {
                let resp = HttpResponse::bad_request(&msg);
                let _ = io.write_all(&resp.to_bytes());
                let _ = io.flush();
                return Ok(());
            }
        };
        let mut resp = self.dispatch(&req, remote_ip);
        if resp.set_cookie.is_none() {
            if let Some(u) = query_first(&req.query, "user.name")
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                resp.set_cookie = Some(format!(
                    "hadoop.auth=\"u={u}&p={u}&t=simple\"; Path=/; HttpOnly"
                ));
            }
        }
        io.write_all(&resp.to_bytes())?;
        io.flush()
    }

    fn dispatch(&self, req: &HttpRequest, remote_ip: &str) -> HttpResponse {
        // Simple authentication: accept user.name query param or hadoop.auth cookie
        // (matching Hadoop AuthenticationFilter / PseudoAuthenticator).
        let query_user = query_first(&req.query, "user.name")
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let auth_user = query_user.or(req.cookie_user.as_deref());
        let cookie_to_set =
            query_user.map(|u| format!("hadoop.auth=\"u={u}&p={u}&t=simple\"; Path=/; HttpOnly"));

        if req.method == "OPTIONS" {
            let mut resp = HttpResponse::empty(200, "OK");
            resp.set_cookie = cookie_to_set;
            return resp;
        }

        let Some(real_user) = auth_user else {
            return HttpResponse::unauthorized();
        };

        let effective_user = if let Some(do_as) = query_first(&req.query, "doAs")
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if do_as != real_user {
                if let Err(msg) = self.acls.authorize_proxy(real_user, do_as, remote_ip) {
                    return HttpResponse::forbidden(&msg);
                }
            }
            do_as
        } else {
            real_user
        };

        let path = req.path.trim_end_matches('/');
        let Some(sub) = path.strip_prefix("/kms/v1/") else {
            return HttpResponse::bad_request(&format!("Unknown KMS path: {}", req.path));
        };

        // Route matching for Hadoop KMS REST API v1.
        match (req.method.as_str(), sub) {
            ("GET", "keys/names") => self.handle_get_key_names(effective_user),
            ("GET", "keys/metadata") => self.handle_get_keys_metadata(effective_user, &req.query),
            ("POST", "keys") => self.handle_create_key(effective_user, &req.body),
            _ => {
                if let Some(rest) = sub.strip_prefix("key/") {
                    self.dispatch_key_route(
                        &req.method,
                        rest,
                        effective_user,
                        &req.query,
                        &req.body,
                    )
                } else if let Some(rest) = sub.strip_prefix("keyversion/") {
                    self.dispatch_keyversion_route(
                        &req.method,
                        rest,
                        effective_user,
                        &req.query,
                        &req.body,
                    )
                } else {
                    HttpResponse::bad_request(&format!(
                        "Unknown KMS endpoint: {} {}",
                        req.method, req.path
                    ))
                }
            }
        }
    }

    fn dispatch_key_route(
        &self,
        method: &str,
        rest: &str,
        user: &str,
        query: &[(String, String)],
        body: &[u8],
    ) -> HttpResponse {
        let segs: Vec<&str> = rest.split('/').collect();
        match (method, segs.as_slice()) {
            ("DELETE", [raw_name]) => {
                let name = url_decode(raw_name);
                self.handle_delete_key(user, &name)
            }
            ("POST", [raw_name]) => {
                let name = url_decode(raw_name);
                self.handle_rollover_key(user, &name, body)
            }
            ("GET", [raw_name]) => {
                let name = url_decode(raw_name);
                self.handle_get_metadata(user, &name)
            }
            ("GET", [raw_name, "_metadata"]) => {
                let name = url_decode(raw_name);
                self.handle_get_metadata(user, &name)
            }
            ("GET", [raw_name, "_currentversion"]) => {
                let name = url_decode(raw_name);
                self.handle_get_current_version(user, &name)
            }
            ("GET", [raw_name, "_versions"]) => {
                let name = url_decode(raw_name);
                self.handle_get_versions(user, &name)
            }
            ("GET", [raw_name, "_eek"]) => {
                let name = url_decode(raw_name);
                self.handle_generate_eeks(user, &name, query)
            }
            ("POST", [raw_name, "_invalidatecache"]) => {
                let name = url_decode(raw_name);
                self.handle_invalidate_cache(user, &name)
            }
            ("POST", [raw_name, "_reencryptbatch"]) => {
                let name = url_decode(raw_name);
                self.handle_reencrypt_batch(user, &name, body)
            }
            _ => HttpResponse::bad_request(&format!(
                "Unknown KMS key route: {method} /kms/v1/key/{rest}"
            )),
        }
    }

    fn dispatch_keyversion_route(
        &self,
        method: &str,
        rest: &str,
        user: &str,
        query: &[(String, String)],
        body: &[u8],
    ) -> HttpResponse {
        let segs: Vec<&str> = rest.split('/').collect();
        match (method, segs.as_slice()) {
            ("GET", [raw_ver]) => {
                let ver = url_decode(raw_ver);
                self.handle_get_key_version(user, &ver)
            }
            ("POST", [raw_ver, "_eek"]) => {
                let ver = url_decode(raw_ver);
                self.handle_eek_op(user, &ver, query, body)
            }
            _ => HttpResponse::bad_request(&format!(
                "Unknown KMS keyversion route: {method} /kms/v1/keyversion/{rest}"
            )),
        }
    }

    fn handle_get_key_names(&self, user: &str) -> HttpResponse {
        if let Err(msg) = self.acls.assert_access(KmsAclType::GetKeys, user, None) {
            return HttpResponse::forbidden(&msg);
        }
        let names = self.keystore.get_key_names();
        HttpResponse::json(200, "OK", &json!(names))
    }

    fn handle_get_metadata(&self, user: &str, name: &str) -> HttpResponse {
        let acl_name = self.keystore.get_key_acl_name(name);
        if let Err(msg) = self
            .acls
            .assert_access(KmsAclType::GetMetadata, user, Some(&acl_name))
        {
            return HttpResponse::forbidden(&msg);
        }
        if let Err(msg) = self
            .acls
            .assert_key_access(&acl_name, user, KeyOpType::Read)
        {
            return HttpResponse::forbidden(&msg);
        }
        match self.keystore.get_metadata(name) {
            Some(meta) => HttpResponse::json(200, "OK", &metadata_to_json(&meta)),
            None => HttpResponse::json(200, "OK", &json!({})),
        }
    }

    fn handle_get_keys_metadata(&self, user: &str, query: &[(String, String)]) -> HttpResponse {
        if let Err(msg) = self.acls.assert_access(KmsAclType::GetMetadata, user, None) {
            return HttpResponse::forbidden(&msg);
        }
        let mut out = Vec::new();
        for (k, v) in query {
            if k == "key" {
                let acl_name = self.keystore.get_key_acl_name(v);
                if let Err(msg) = self
                    .acls
                    .assert_key_access(&acl_name, user, KeyOpType::Read)
                {
                    return HttpResponse::forbidden(&msg);
                }
                match self.keystore.get_metadata(v) {
                    Some(meta) => out.push(metadata_to_json(&meta)),
                    None => out.push(json!({})),
                }
            }
        }
        HttpResponse::json(200, "OK", &Value::Array(out))
    }

    fn handle_create_key(&self, user: &str, body: &[u8]) -> HttpResponse {
        let val: Value = match serde_json::from_slice(body) {
            Ok(v) => v,
            Err(e) => return HttpResponse::bad_request(&format!("Invalid JSON body: {e}")),
        };
        let Some(name) = val
            .get("name")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
        else {
            return HttpResponse::bad_request("Missing required field 'name'");
        };
        let mut attributes = BTreeMap::new();
        if let Some(obj) = val.get("attributes").and_then(|v| v.as_object()) {
            for (k, v) in obj {
                if let Some(s) = v.as_str() {
                    attributes.insert(k.clone(), s.to_string());
                }
            }
        }
        let acl_name = attributes
            .get("key.acl.name")
            .cloned()
            .unwrap_or_else(|| name.to_string());
        if let Err(msg) = self
            .acls
            .assert_access(KmsAclType::Create, user, Some(&acl_name))
        {
            return HttpResponse::forbidden(&msg);
        }
        if let Err(msg) = self
            .acls
            .assert_key_access(&acl_name, user, KeyOpType::Management)
        {
            return HttpResponse::forbidden(&msg);
        }
        let material = if let Some(mat_b64) = val.get("material").and_then(|v| v.as_str()) {
            if let Err(msg) =
                self.acls
                    .assert_access(KmsAclType::SetKeyMaterial, user, Some(&acl_name))
            {
                return HttpResponse::forbidden(&msg);
            }
            match decode_b64_any(mat_b64) {
                Ok(m) => Some(m),
                Err(e) => return HttpResponse::from_ks_err(e),
            }
        } else {
            None
        };
        let cipher = val
            .get("cipher")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        let length = val.get("length").and_then(|v| v.as_u64()).map(|n| n as u32);
        let description = val
            .get("description")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);

        let ver =
            match self
                .keystore
                .create_key(name, cipher, length, description, attributes, material)
            {
                Ok(v) => v,
                Err(e) => return HttpResponse::from_ks_err(e),
            };
        let include_mat = self.acls.has_access(KmsAclType::Get, user);
        let mut resp = HttpResponse::json(201, "Created", &key_version_to_json(&ver, include_mat));
        resp.location = Some(format!("/kms/v1/keyversion/{}", ver.version_name));
        resp
    }

    fn handle_rollover_key(&self, user: &str, name: &str, body: &[u8]) -> HttpResponse {
        let acl_name = self.keystore.get_key_acl_name(name);
        if let Err(msg) = self
            .acls
            .assert_access(KmsAclType::Rollover, user, Some(&acl_name))
        {
            return HttpResponse::forbidden(&msg);
        }
        if let Err(msg) = self
            .acls
            .assert_key_access(&acl_name, user, KeyOpType::Management)
        {
            return HttpResponse::forbidden(&msg);
        }
        let material = if body.is_empty() {
            None
        } else {
            let val: Value = match serde_json::from_slice(body) {
                Ok(v) => v,
                Err(e) => return HttpResponse::bad_request(&format!("Invalid JSON body: {e}")),
            };
            if let Some(mat_b64) = val.get("material").and_then(|v| v.as_str()) {
                if let Err(msg) =
                    self.acls
                        .assert_access(KmsAclType::SetKeyMaterial, user, Some(&acl_name))
                {
                    return HttpResponse::forbidden(&msg);
                }
                match decode_b64_any(mat_b64) {
                    Ok(m) => Some(m),
                    Err(e) => return HttpResponse::from_ks_err(e),
                }
            } else {
                None
            }
        };

        let ver = match self.keystore.rollover_key(name, material) {
            Ok(v) => v,
            Err(e) => return HttpResponse::from_ks_err(e),
        };
        let include_mat = self.acls.has_access(KmsAclType::Get, user);
        HttpResponse::json(200, "OK", &key_version_to_json(&ver, include_mat))
    }

    fn handle_delete_key(&self, user: &str, name: &str) -> HttpResponse {
        let acl_name = self.keystore.get_key_acl_name(name);
        if let Err(msg) = self
            .acls
            .assert_access(KmsAclType::Delete, user, Some(&acl_name))
        {
            return HttpResponse::forbidden(&msg);
        }
        if let Err(msg) = self
            .acls
            .assert_key_access(&acl_name, user, KeyOpType::Management)
        {
            return HttpResponse::forbidden(&msg);
        }
        match self.keystore.delete_key(name) {
            Ok(()) => HttpResponse::empty(200, "OK"),
            Err(e) => HttpResponse::from_ks_err(e),
        }
    }

    fn handle_invalidate_cache(&self, user: &str, name: &str) -> HttpResponse {
        let acl_name = self.keystore.get_key_acl_name(name);
        if !self.acls.has_access(KmsAclType::Rollover, user)
            && !self.acls.has_access(KmsAclType::Delete, user)
        {
            return HttpResponse::forbidden(&format!(
                "User [{user}] is not authorized to perform [INVALIDATE_CACHE] on key with ACL name [{acl_name}]!!"
            ));
        }
        if let Err(msg) = self
            .acls
            .assert_key_access(&acl_name, user, KeyOpType::Management)
        {
            return HttpResponse::forbidden(&msg);
        }
        HttpResponse::empty(200, "OK")
    }

    fn handle_get_current_version(&self, user: &str, name: &str) -> HttpResponse {
        let acl_name = self.keystore.get_key_acl_name(name);
        if let Err(msg) = self
            .acls
            .assert_access(KmsAclType::Get, user, Some(&acl_name))
        {
            return HttpResponse::forbidden(&msg);
        }
        if let Err(msg) = self
            .acls
            .assert_key_access(&acl_name, user, KeyOpType::Read)
        {
            return HttpResponse::forbidden(&msg);
        }
        match self.keystore.get_current_version(name) {
            Ok(Some(v)) => HttpResponse::json(200, "OK", &key_version_to_json(&v, true)),
            Ok(None) => HttpResponse::json(200, "OK", &json!({})),
            Err(e) => HttpResponse::from_ks_err(e),
        }
    }

    fn handle_get_versions(&self, user: &str, name: &str) -> HttpResponse {
        let acl_name = self.keystore.get_key_acl_name(name);
        if let Err(msg) = self
            .acls
            .assert_access(KmsAclType::Get, user, Some(&acl_name))
        {
            return HttpResponse::forbidden(&msg);
        }
        if let Err(msg) = self
            .acls
            .assert_key_access(&acl_name, user, KeyOpType::Read)
        {
            return HttpResponse::forbidden(&msg);
        }
        match self.keystore.get_key_versions(name) {
            Ok(Some(vs)) => {
                let arr: Vec<Value> = vs.iter().map(|v| key_version_to_json(v, true)).collect();
                HttpResponse::json(200, "OK", &Value::Array(arr))
            }
            Ok(None) => HttpResponse::json(200, "OK", &json!([])),
            Err(e) => HttpResponse::from_ks_err(e),
        }
    }

    fn handle_get_key_version(&self, user: &str, version_name: &str) -> HttpResponse {
        let base_name = version_name
            .rsplit_once('@')
            .map(|(k, _)| k)
            .unwrap_or(version_name);
        let acl_name = self.keystore.get_key_acl_name(base_name);
        if let Err(msg) = self
            .acls
            .assert_access(KmsAclType::Get, user, Some(&acl_name))
        {
            return HttpResponse::forbidden(&msg);
        }
        if let Err(msg) = self
            .acls
            .assert_key_access(&acl_name, user, KeyOpType::Read)
        {
            return HttpResponse::forbidden(&msg);
        }
        match self.keystore.get_key_version(version_name) {
            Ok(Some(v)) => HttpResponse::json(200, "OK", &key_version_to_json(&v, true)),
            Ok(None) => HttpResponse::json(200, "OK", &json!({})),
            Err(e) => HttpResponse::from_ks_err(e),
        }
    }

    fn handle_generate_eeks(
        &self,
        user: &str,
        name: &str,
        query: &[(String, String)],
    ) -> HttpResponse {
        let op = query_first(query, "eek_op").unwrap_or("");
        if op != "generate" {
            return HttpResponse::bad_request(&format!("Invalid eek_op for GET: '{op}'"));
        }
        let num_keys: usize = match query_first(query, "num_keys") {
            Some(raw) => match raw.parse::<usize>() {
                Ok(n) if n > 0 && n <= 1024 => n,
                _ => return HttpResponse::bad_request(&format!("Invalid num_keys: '{raw}'")),
            },
            None => 1,
        };
        let acl_name = self.keystore.get_key_acl_name(name);
        if let Err(msg) = self
            .acls
            .assert_access(KmsAclType::GenerateEek, user, Some(&acl_name))
        {
            return HttpResponse::forbidden(&msg);
        }
        if let Err(msg) = self
            .acls
            .assert_key_access(&acl_name, user, KeyOpType::GenerateEek)
        {
            return HttpResponse::forbidden(&msg);
        }
        match self.keystore.generate_eeks(name, num_keys) {
            Ok(eeks) => {
                let arr: Vec<Value> = eeks.iter().map(eek_to_json).collect();
                HttpResponse::json(200, "OK", &Value::Array(arr))
            }
            Err(e) => HttpResponse::from_ks_err(e),
        }
    }

    fn handle_eek_op(
        &self,
        user: &str,
        version_name: &str,
        query: &[(String, String)],
        body: &[u8],
    ) -> HttpResponse {
        let op = query_first(query, "eek_op").unwrap_or("");
        let val: Value = match serde_json::from_slice(body) {
            Ok(v) => v,
            Err(e) => return HttpResponse::bad_request(&format!("Invalid JSON body: {e}")),
        };
        let Some(iv_b64) = val.get("iv").and_then(|v| v.as_str()) else {
            return HttpResponse::bad_request("Missing required field 'iv'");
        };
        let Some(mat_b64) = val.get("material").and_then(|v| v.as_str()) else {
            return HttpResponse::bad_request("Missing required field 'material'");
        };
        let iv = match decode_b64_any(iv_b64) {
            Ok(v) => v,
            Err(e) => return HttpResponse::from_ks_err(e),
        };
        let mat = match decode_b64_any(mat_b64) {
            Ok(v) => v,
            Err(e) => return HttpResponse::from_ks_err(e),
        };

        let base_name = val
            .get("name")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| {
                version_name
                    .rsplit_once('@')
                    .map(|(k, _)| k)
                    .unwrap_or(version_name)
            });
        let acl_name = self.keystore.get_key_acl_name(base_name);

        match op {
            "decrypt" => {
                if let Err(msg) =
                    self.acls
                        .assert_access(KmsAclType::DecryptEek, user, Some(&acl_name))
                {
                    return HttpResponse::forbidden(&msg);
                }
                if let Err(msg) =
                    self.acls
                        .assert_key_access(&acl_name, user, KeyOpType::DecryptEek)
                {
                    return HttpResponse::forbidden(&msg);
                }
                match self.keystore.decrypt_eek(version_name, &iv, &mat) {
                    Ok(ek) => HttpResponse::json(200, "OK", &key_version_to_json(&ek, true)),
                    Err(e) => HttpResponse::from_ks_err(e),
                }
            }
            "reencrypt" => {
                if let Err(msg) =
                    self.acls
                        .assert_access(KmsAclType::GenerateEek, user, Some(&acl_name))
                {
                    return HttpResponse::forbidden(&msg);
                }
                if let Err(msg) =
                    self.acls
                        .assert_key_access(&acl_name, user, KeyOpType::GenerateEek)
                {
                    return HttpResponse::forbidden(&msg);
                }
                match self.keystore.reencrypt_eek(version_name, &iv, &mat) {
                    Ok(eek) => HttpResponse::json(200, "OK", &eek_to_json(&eek)),
                    Err(e) => HttpResponse::from_ks_err(e),
                }
            }
            other => HttpResponse::bad_request(&format!("Unknown eek_op: '{other}'")),
        }
    }

    fn handle_reencrypt_batch(&self, user: &str, name: &str, body: &[u8]) -> HttpResponse {
        let acl_name = self.keystore.get_key_acl_name(name);
        if let Err(msg) = self
            .acls
            .assert_access(KmsAclType::GenerateEek, user, Some(&acl_name))
        {
            return HttpResponse::forbidden(&msg);
        }
        if let Err(msg) = self
            .acls
            .assert_key_access(&acl_name, user, KeyOpType::GenerateEek)
        {
            return HttpResponse::forbidden(&msg);
        }
        let arr: Vec<Value> = match serde_json::from_slice(body) {
            Ok(v) => v,
            Err(e) => return HttpResponse::bad_request(&format!("Invalid JSON array: {e}")),
        };
        let mut out = Vec::with_capacity(arr.len());
        for item in &arr {
            let Some(ver) = item.get("versionName").and_then(|v| v.as_str()) else {
                return HttpResponse::bad_request("Batch item missing versionName");
            };
            let Some(iv_b64) = item.get("iv").and_then(|v| v.as_str()) else {
                return HttpResponse::bad_request("Batch item missing iv");
            };
            let Some(mat_b64) = item
                .get("encryptedKeyVersion")
                .and_then(|v| v.get("material"))
                .and_then(|v| v.as_str())
            else {
                return HttpResponse::bad_request(
                    "Batch item missing encryptedKeyVersion.material",
                );
            };
            let iv = match decode_b64_any(iv_b64) {
                Ok(v) => v,
                Err(e) => return HttpResponse::from_ks_err(e),
            };
            let mat = match decode_b64_any(mat_b64) {
                Ok(v) => v,
                Err(e) => return HttpResponse::from_ks_err(e),
            };
            match self.keystore.reencrypt_eek(ver, &iv, &mat) {
                Ok(eek) => out.push(eek_to_json(&eek)),
                Err(e) => return HttpResponse::from_ks_err(e),
            }
        }
        HttpResponse::json(200, "OK", &Value::Array(out))
    }
}

fn metadata_to_json(m: &KeyMetadataView) -> Value {
    json!({
        "name": m.name,
        "cipher": m.cipher,
        "length": m.length,
        "description": m.description,
        "attributes": m.attributes,
        "created": m.created,
        "versions": m.versions,
    })
}

fn key_version_to_json(v: &KeyVersionView, include_material: bool) -> Value {
    if include_material {
        json!({
            "name": v.name,
            "versionName": v.version_name,
            "material": encode_b64_url(&v.material),
        })
    } else {
        json!({
            "name": v.name,
            "versionName": v.version_name,
        })
    }
}

fn eek_to_json(e: &crate::keystore::EncryptedKeyVersionView) -> Value {
    json!({
        "versionName": e.version_name,
        "iv": encode_b64_url(&e.iv),
        "encryptedKeyVersion": {
            "name": e.key_name,
            "versionName": "EEK",
            "material": encode_b64_url(&e.encrypted_material),
        }
    })
}

fn query_first<'a>(query: &'a [(String, String)], key: &str) -> Option<&'a str> {
    query
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
}

fn url_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex, 16) {
                    out.push(val);
                    i += 3;
                    continue;
                }
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_query(q: &str) -> Vec<(String, String)> {
    if q.is_empty() {
        return Vec::new();
    }
    q.split('&')
        .filter(|p| !p.is_empty())
        .map(|pair| match pair.split_once('=') {
            Some((k, v)) => (url_decode(k), url_decode(v)),
            None => (url_decode(pair), String::new()),
        })
        .collect()
}

fn read_http_request<R: Read>(reader: &mut R) -> Result<Option<HttpRequest>, String> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if buf.len() > 64 * 1024 {
            return Err("HTTP headers too large".into());
        }
        match reader.read(&mut tmp) {
            Ok(0) if buf.is_empty() => return Ok(None),
            Ok(0) => return Err("Unexpected EOF reading HTTP headers".into()),
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(e) => return Err(format!("Read error: {e}")),
        }
    };

    let head_str = std::str::from_utf8(&buf[..header_end]).map_err(|_| "Non-UTF8 headers")?;
    let mut lines = head_str.split("\r\n");
    let req_line = lines.next().ok_or("Empty request line")?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next().ok_or("Missing HTTP method")?.to_string();
    let target = parts.next().ok_or("Missing HTTP target")?;

    let (raw_path, raw_query) = match target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (target, ""),
    };

    let mut content_length: usize = 0;
    let mut is_chunked = false;
    let mut cookie_user: Option<String> = None;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                content_length = v
                    .trim()
                    .parse::<usize>()
                    .map_err(|_| "Invalid Content-Length")?;
            } else if k.trim().eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
            {
                is_chunked = true;
            } else if k.trim().eq_ignore_ascii_case("cookie") {
                if let Some(u) = extract_hadoop_auth_user(v) {
                    cookie_user = Some(u);
                }
            }
        }
    }
    if content_length > MAX_REQUEST_BYTES {
        return Err("Request body too large".into());
    }

    let mut body = buf[header_end + 4..].to_vec();
    if is_chunked {
        while !body.windows(5).any(|w| w == b"0\r\n\r\n") {
            if body.len() > MAX_REQUEST_BYTES {
                return Err("Chunked request body too large".into());
            }
            match reader.read(&mut tmp) {
                Ok(0) => break,
                Ok(n) => body.extend_from_slice(&tmp[..n]),
                Err(e) => return Err(format!("Read error: {e}")),
            }
        }
        body = decode_chunked_req(&body)?;
    } else {
        while body.len() < content_length {
            match reader.read(&mut tmp) {
                Ok(0) => return Err("Truncated request body".into()),
                Ok(n) => body.extend_from_slice(&tmp[..n]),
                Err(e) => return Err(format!("Read error: {e}")),
            }
        }
        body.truncate(content_length);
    }

    Ok(Some(HttpRequest {
        method,
        path: raw_path.to_string(),
        query: parse_query(raw_query),
        cookie_user,
        body,
    }))
}

fn decode_chunked_req(mut data: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    while let Some(pos) = data.windows(2).position(|w| w == b"\r\n") {
        let size_str = std::str::from_utf8(&data[..pos])
            .map_err(|_| "Invalid chunk size")?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let size = usize::from_str_radix(size_str, 16).map_err(|_| "Invalid hex chunk size")?;
        data = &data[pos + 2..];
        if size == 0 {
            return Ok(out);
        }
        if data.len() < size {
            return Err("Truncated chunk".into());
        }
        out.extend_from_slice(&data[..size]);
        data = &data[size..];
        if data.starts_with(b"\r\n") {
            data = &data[2..];
        }
    }
    Err("Missing chunked terminator".into())
}

fn extract_hadoop_auth_user(cookie_header: &str) -> Option<String> {
    for part in cookie_header.split(';') {
        let trimmed = part.trim();
        if let Some(val) = trimmed.strip_prefix("hadoop.auth=") {
            let unquoted = val.trim().trim_matches('"');
            for kv in unquoted.split('&') {
                if let Some(u) = kv.strip_prefix("u=") {
                    let u = url_decode(u);
                    if !u.trim().is_empty() {
                        return Some(u);
                    }
                }
            }
        }
    }
    None
}
