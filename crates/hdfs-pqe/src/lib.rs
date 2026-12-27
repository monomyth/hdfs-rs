#![forbid(unsafe_code)]

//! Post-quantum-only cryptography for hdfs-rs.
//!
//! The only algorithms this crate will use or accept are ML-KEM-1024,
//! ML-DSA-87, AES-256-GCM or ChaCha20-Poly1305, SHA-384, SHA-512,
//! HKDF-SHA-512, and HMAC-SHA-512. Classical and weak names are rejected.

mod channel;
mod error;
mod handshake;
mod identity;
mod kdf;
mod policy;
mod rpc;
mod security;
mod stream;
mod trust;

pub use channel::{PqeChannel, PqeReceiver, PqeSender, SessionKeys};
pub use error::PqeError;
pub use handshake::{mechanism_name, ClientHelloState, HandshakeResult, PqeSessionHandshake};
pub use identity::{PqeIdentityKeypair, PqePublicKey};
pub use kdf::{hkdf_sha512, hmac_sha512, hmac_sha512_verify, sha384, sha512, transcript_hash};
pub use policy::{
    AlgorithmValidator, AuthMode, PqeCipher, PqePolicy, AUTH_PQE, AUTH_SIMPLE, CIPHER_AES_256_GCM,
    CIPHER_CHACHA20_POLY1305, PQE_MECHANISM,
};
pub use rpc::{
    accept_server_stream, client_handshake, client_handshake_channel, server_handshake,
    server_handshake_channel, write_pqe_preamble, AUTH_SASL, SASL_CALL_ID,
};
pub use security::{
    current_rpc_security, install_rpc_security, validate_security_config, RpcSecurity,
};
pub use stream::{PqeRead, PqeStream, PqeWrite, RpcIo};
pub use trust::PqeTrustStore;
