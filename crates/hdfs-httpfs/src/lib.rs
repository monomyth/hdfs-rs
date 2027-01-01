#![forbid(unsafe_code)]

//! Hadoop 3.5.0 compatible HttpFS HTTP gateway for HDFS (`hdfs-httpfs`).

pub mod auth;
pub mod backend;
pub mod config;
pub mod json;
pub mod metrics;
pub mod server;

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::net::{IpAddr, Ipv4Addr};

    use hdfs_config::{load_paths, LoadOptions, LoadPaths};
    use hdfs_proto::HdfsError;

    use crate::auth::{
        authenticate_and_authorize, normalize_decoded_path, normalize_webhdfs_path, AuthError,
    };
    use crate::config::{AccessMode, HttpFsConfig, ProxyUserRule};
    use crate::json::{
        decode_xattr_value, map_hdfs_error, parse_acl_spec, parse_fs_action, parse_xattr_name,
    };

    fn test_config() -> HttpFsConfig {
        let mut proxyusers = BTreeMap::new();
        proxyusers.insert(
            "hdfs".to_string(),
            ProxyUserRule {
                hosts: vec!["*".to_string()],
                groups: vec!["*".to_string()],
                users: vec![],
            },
        );
        proxyusers.insert(
            "alice".to_string(),
            ProxyUserRule {
                hosts: vec!["127.0.0.1".to_string(), "192.168.1.0/24".to_string()],
                groups: vec![],
                users: vec!["bob".to_string()],
            },
        );
        HttpFsConfig {
            bind_host: "127.0.0.1".to_string(),
            bind_port: 14000,
            access_mode: AccessMode::ReadWrite,
            ssl_enabled: false,
            tls_cert: None,
            tls_key: None,
            anonymous_allowed: false,
            buffer_size: 4096,
            max_upload_bytes: 1024 * 1024,
            signature_secret: b"unit-test-secret-key".to_vec(),
            proxyusers,
            administrators: BTreeSet::new(),
            hdfs: load_paths(&LoadPaths {
                json: None,
                xml_files: Vec::new(),
                options: LoadOptions::for_user("test"),
            })
            .expect("default loaded config"),
        }
    }

    #[test]
    fn simple_auth_and_cookie_roundtrip() {
        let cfg = test_config();
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);

        assert_eq!(
            authenticate_and_authorize(&cfg, "op=GETFILESTATUS", None, ip),
            Err(AuthError::Unauthenticated)
        );

        let ctx = authenticate_and_authorize(&cfg, "op=GETFILESTATUS&user.name=bob", None, ip)
            .expect("user.name auth succeeds");
        assert_eq!(ctx.real_user, "bob");
        assert_eq!(ctx.effective_user, "bob");
        let cookie = ctx.set_cookie.expect("cookie issued");

        // Subsequent request using only Cookie header (no user.name) succeeds.
        let ctx2 = authenticate_and_authorize(&cfg, "op=GETFILESTATUS", Some(&cookie), ip)
            .expect("cookie auth succeeds");
        assert_eq!(ctx2.real_user, "bob");
        assert_eq!(ctx2.effective_user, "bob");

        // Tampered cookie is rejected.
        let bad_cookie = cookie.replace("u=bob", "u=hdfs");
        assert_eq!(
            authenticate_and_authorize(&cfg, "op=GETFILESTATUS", Some(&bad_cookie), ip),
            Err(AuthError::Unauthenticated)
        );
    }

    #[test]
    fn doas_proxyuser_enforcement() {
        let cfg = test_config();
        let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let lan = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 55));
        let outside = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5));

        // hdfs can impersonate anyone from anywhere
        let ctx = authenticate_and_authorize(&cfg, "user.name=hdfs&doas=bob", None, outside)
            .expect("hdfs proxyuser allowed");
        assert_eq!(ctx.effective_user, "bob");

        // alice can impersonate bob from 127.0.0.1 and 192.168.1.0/24
        assert!(authenticate_and_authorize(&cfg, "user.name=alice&doas=bob", None, lo).is_ok());
        assert!(authenticate_and_authorize(&cfg, "user.name=alice&doas=bob", None, lan).is_ok());

        // alice cannot impersonate bob from outside CIDR
        assert!(matches!(
            authenticate_and_authorize(&cfg, "user.name=alice&doas=bob", None, outside),
            Err(AuthError::UnauthorizedImpersonation { .. })
        ));

        // alice cannot impersonate charlie
        assert!(matches!(
            authenticate_and_authorize(&cfg, "user.name=alice&doas=charlie", None, lo),
            Err(AuthError::UnauthorizedImpersonation { .. })
        ));

        // bob is not a configured proxyuser
        assert!(matches!(
            authenticate_and_authorize(&cfg, "user.name=bob&doas=hdfs", None, lo),
            Err(AuthError::UnauthorizedImpersonation { .. })
        ));

        // self-doas is always allowed
        let self_ctx = authenticate_and_authorize(&cfg, "user.name=bob&doas=bob", None, outside)
            .expect("self doas allowed");
        assert_eq!(self_ctx.effective_user, "bob");
    }

    #[test]
    fn path_normalization_blocks_traversal_and_control_chars() {
        assert_eq!(normalize_webhdfs_path("/webhdfs/v1").unwrap(), "/");
        assert_eq!(normalize_webhdfs_path("/webhdfs/v1/").unwrap(), "/");
        assert_eq!(
            normalize_webhdfs_path("/webhdfs/v1/a/b/c").unwrap(),
            "/a/b/c"
        );
        assert_eq!(
            normalize_webhdfs_path("/webhdfs/v1/a//b/./c").unwrap(),
            "/a/b/c"
        );
        assert_eq!(
            normalize_webhdfs_path("/webhdfs/v1/a/b/../c").unwrap(),
            "/a/c"
        );
        assert_eq!(
            normalize_webhdfs_path("/webhdfs/v1/hello%20world.txt").unwrap(),
            "/hello world.txt"
        );
        assert!(normalize_webhdfs_path("/webhdfs/v1/..").is_err());
        assert!(normalize_webhdfs_path("/webhdfs/v1/a/../../b").is_err());
        assert!(normalize_webhdfs_path("/webhdfs/v1/%2e%2e/etc/passwd").is_err());
        assert!(normalize_webhdfs_path("/webhdfs/v1/bad%00path").is_err());
        assert!(normalize_webhdfs_path("/webhdfs/v1/bad%0d%0apath").is_err());
        // Already-decoded destination must not double-decode %2e%2e or %20
        assert_eq!(
            normalize_decoded_path("/dir/%2e%2e/file%20name").unwrap(),
            "/dir/%2e%2e/file%20name"
        );
        // Cookie-delimiter characters rejected in username
        let cfg = test_config();
        let ip = IpAddr::V4(Ipv4Addr::LOCALHOST);
        assert!(matches!(
            authenticate_and_authorize(&cfg, "user.name=bad\"user", None, ip),
            Err(AuthError::BadRequest(_))
        ));
        assert!(matches!(
            authenticate_and_authorize(&cfg, "user.name=bad%20user", None, ip),
            Err(AuthError::BadRequest(_))
        ));
    }

    #[test]
    fn error_mapping_matches_httpfs_exception_provider() {
        let (code, body) = map_hdfs_error(&HdfsError::NotFound("no file".into()));
        assert_eq!(code, 404);
        assert!(body.contains("FileNotFoundException"));

        let (code, _) = map_hdfs_error(&HdfsError::InvalidArgument("bad".into()));
        assert_eq!(code, 400);

        let (code, _) = map_hdfs_error(&HdfsError::Unimplemented("ec"));
        assert_eq!(code, 400);

        let (code, _) = map_hdfs_error(&HdfsError::Remote {
            class: "org.apache.hadoop.security.AccessControlException".into(),
            message: "denied".into(),
        });
        assert_eq!(code, 500);

        let (code, _) = map_hdfs_error(&HdfsError::Remote {
            class: "java.lang.SecurityException".into(),
            message: "sec".into(),
        });
        assert_eq!(code, 401);
    }

    #[test]
    fn acl_xattr_and_fsaction_parsing() {
        let acl = parse_acl_spec("user:alice:rwx,default:group::r-x", true).unwrap();
        assert_eq!(acl.len(), 2);
        assert_eq!(acl[0].permissions, 7);
        assert_eq!(acl[1].permissions, 5);

        assert_eq!(parse_fs_action("r-x").unwrap(), 5);
        assert_eq!(parse_fs_action("READ_WRITE").unwrap(), 6);
        assert!(parse_fs_action("bogus").is_err());

        let xa = parse_xattr_name("user.mykey").unwrap();
        assert_eq!(xa.name, "mykey");
        assert_eq!(decode_xattr_value("0x6869").unwrap(), b"hi");
        assert_eq!(decode_xattr_value("0saGk=").unwrap(), b"hi");
        assert_eq!(decode_xattr_value("hello").unwrap(), b"hello");
    }
}
