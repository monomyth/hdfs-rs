use hdfs_pqe::{AlgorithmValidator, PqePolicy, PQE_MECHANISM};

#[test]
fn every_classical_or_weak_name_is_rejected() {
    for name in [
        "kerberos",
        "KERBEROS",
        "digest-md5",
        "DIGEST-MD5",
        "rsa",
        "ecdsa",
        "aes-128",
        "3des",
        "rc4",
        "sha1",
        "md5",
        "gssapi",
        "ecdh",
    ] {
        assert!(
            AlgorithmValidator::reject_weak(name).is_err(),
            "{name} must be rejected"
        );
    }
    assert!(AlgorithmValidator::authentication("kerberos").is_err());
    assert!(AlgorithmValidator::cipher("aes-128").is_err());
    assert!(AlgorithmValidator::hash("sha-1").is_err());
    let policy = PqePolicy::parse("pqe", "AES-256-GCM").unwrap();
    assert!(policy.reject_downgrade("simple").is_err());
    policy.reject_downgrade(PQE_MECHANISM).unwrap();
}
