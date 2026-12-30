#![forbid(unsafe_code)]

//! Post-quantum-only cryptography for hdfs-rs.
//!
//! The only algorithms this crate will use or accept are ML-KEM-1024,
//! ML-DSA-87, AES-256-GCM or ChaCha20-Poly1305, SHA-384, SHA-512,
//! HKDF-SHA-512, and HMAC-SHA-512. Classical and weak names are rejected.
//! Delegation tokens are sealed with ML-DSA-87 and HMAC-SHA-512 only.

mod block_token;
mod channel;
mod delegation;
mod error;
mod handshake;
mod http_auth;
mod identity;
mod kdf;
mod policy;
mod rpc;
mod security;
mod stream;
mod transfer;
mod trust;

pub use block_token::{
    derive_block_key, issue_block_token, verify_block_token, AccessMode, BlockKey, BlockTokenId,
    PoolBlockKeyStore, BLOCK_TOKEN_KIND,
};
pub use channel::{PqeChannel, PqeReceiver, PqeSender, SessionKeys};
pub use delegation::{
    parse_presented_token, present_token, reject_classical_kind, reject_presented_token,
    seal_password, verify_password, DelegationTokenIdentifier, CLASSICAL_TOKEN_KIND, HMAC_SHA1_LEN,
    IDENTIFIER_VERSION, MD5_LEN, TOKEN_ALGORITHM, TOKEN_KIND, TOKEN_MAGIC, TOKEN_PRESENT_PREFIX,
};
pub use error::PqeError;
pub use handshake::{mechanism_name, ClientHelloState, HandshakeResult, PqeSessionHandshake};
pub use http_auth::{
    body_sha512_hex, sign_http_request, sign_http_request_at, verify_http_request,
    verify_http_request_at, PQE_AUTH_HEADER,
};
pub use identity::{PqeIdentityKeypair, PqePublicKey};
pub use kdf::{
    hkdf_sha512, hmac_sha512, hmac_sha512_verify, random_bytes, sha384, sha512, transcript_hash,
};
pub use policy::{
    AlgorithmValidator, AuthMode, PqeCipher, PqePolicy, AUTH_PQE, AUTH_SIMPLE, CIPHER_AES_256_GCM,
    CIPHER_CHACHA20_POLY1305, PQE_MECHANISM,
};
pub use rpc::{
    accept_server_stream, accept_server_stream_bound, client_handshake, client_handshake_channel,
    server_handshake, server_handshake_bound, server_handshake_channel, write_pqe_preamble,
    AUTH_SASL, SASL_CALL_ID,
};
pub use security::{
    current_presented_token, current_rpc_security, install_presented_token, install_rpc_security,
    validate_security_config, RpcSecurity,
};
pub use stream::{PqeRead, PqeStream, PqeWrite, RpcIo};
pub use transfer::{
    client_transfer_handshake, current_transfer_security, install_transfer_security,
    maybe_encrypt_client, maybe_encrypt_client_stream, maybe_encrypt_client_stream_with,
    maybe_encrypt_client_with, maybe_encrypt_server, maybe_encrypt_server_stream,
    maybe_encrypt_server_stream_with, maybe_encrypt_server_with, parse_cipher_suites,
    reject_transfer_cipher, server_transfer_handshake, set_client_transfer_security,
    wrap_encrypted_tcp, PqeTransferStream, TransferSecurity, TransferStream,
};
pub use trust::{PeerBinding, PeerRole, PqeTrustStore, TrustDomain};
