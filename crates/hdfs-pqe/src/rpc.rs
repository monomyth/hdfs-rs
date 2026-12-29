//! Hadoop RPC SASL framing for `PQE-MLKEM1024-MLDSA87`.
//!
//! Handshake frames stay in the clear. After SASL `SUCCESS`, callers wrap the
//! socket in [`crate::PqeStream`] so later RPC frames are AEAD-protected.

use std::io::{Read, Write};

use hdfs_proto::vendor::hadoop::common::{
    rpc_request_header_proto, rpc_response_header_proto, rpc_sasl_proto, RpcKindProto,
    RpcRequestHeaderProto, RpcResponseHeaderProto, RpcSaslProto,
};
use prost::Message;

use crate::channel::PqeChannel;
use crate::error::PqeError;
use crate::handshake::PqeSessionHandshake;
use crate::policy::PQE_MECHANISM;
use crate::security::RpcSecurity;
use crate::stream::PqeStream;

/// `AuthProtocol.SASL`.
pub const AUTH_SASL: u8 = 0xdf;
/// Hadoop SASL call id.
pub const SASL_CALL_ID: i32 = -33;
const RPC_VERSION: u8 = 9;
const MAX_FRAME: usize = 64 * 1024 * 1024;

/// Run the client side of the PQE SASL handshake and return an encrypted stream.
pub fn client_handshake<S: Read + Write>(
    mut stream: S,
    security: &RpcSecurity,
) -> Result<PqeStream<S>, PqeError> {
    let identity = security
        .identity
        .as_ref()
        .ok_or_else(|| PqeError::config("PQE client identity is not loaded"))?;
    let trust = security
        .trust
        .as_ref()
        .ok_or_else(|| PqeError::config("PQE client trust store is not loaded"))?;
    write_sasl_request(
        &mut stream,
        RpcSaslProto {
            version: Some(1),
            state: rpc_sasl_proto::SaslState::Negotiate as i32,
            token: None,
            auths: Vec::new(),
        },
    )?;
    let offered = read_sasl(&mut stream)?;
    if offered.state != rpc_sasl_proto::SaslState::Negotiate as i32
        && offered.state != rpc_sasl_proto::SaslState::Challenge as i32
    {
        return Err(PqeError::handshake(
            "server did not offer PQE SASL mechanisms",
        ));
    }
    let mechanism_ok = offered
        .auths
        .iter()
        .any(|auth| auth.mechanism == PQE_MECHANISM);
    if !mechanism_ok {
        return Err(PqeError::handshake(
            "server did not advertise PQE-MLKEM1024-MLDSA87",
        ));
    }
    let handshake = PqeSessionHandshake::new(identity, trust, security.policy.cipher);
    let hello = handshake.client_hello()?;
    write_sasl_request(
        &mut stream,
        RpcSaslProto {
            version: Some(1),
            state: rpc_sasl_proto::SaslState::Initiate as i32,
            token: Some(hello.bytes.clone()),
            auths: vec![rpc_sasl_proto::SaslAuth {
                method: "PQE".into(),
                mechanism: PQE_MECHANISM.into(),
                protocol: Some("hdfs".into()),
                server_id: Some("namenode".into()),
                challenge: None,
            }],
        },
    )?;
    let challenge = read_sasl(&mut stream)?;
    if challenge.state != rpc_sasl_proto::SaslState::Challenge as i32 {
        return Err(PqeError::handshake("server did not return a PQE challenge"));
    }
    let server_hello = challenge
        .token
        .ok_or_else(|| PqeError::handshake("server PQE challenge is empty"))?;
    let (finish, result) = handshake.client_finish(hello, &server_hello)?;
    write_sasl_request(
        &mut stream,
        RpcSaslProto {
            version: Some(1),
            state: rpc_sasl_proto::SaslState::Response as i32,
            token: Some(finish),
            auths: Vec::new(),
        },
    )?;
    let success = read_sasl(&mut stream)?;
    if success.state != rpc_sasl_proto::SaslState::Success as i32 {
        return Err(PqeError::handshake("server did not finish PQE SASL"));
    }
    Ok(PqeStream::new(stream, result.channel))
}

/// Client handshake that returns the raw stream and channel for split sockets.
pub fn client_handshake_channel<S: Read + Write>(
    stream: S,
    security: &RpcSecurity,
) -> Result<(S, PqeChannel), PqeError> {
    let wrapped = client_handshake(stream, security)?;
    let (inner, channel) = wrapped.into_parts();
    Ok((inner, channel))
}

/// Run the server side of the PQE SASL handshake and return the bound peer identity.
///
/// The caller has already read the 7-byte `hrpc` preamble with auth SASL.
pub fn server_handshake_bound<S: Read + Write>(
    mut stream: S,
    security: &RpcSecurity,
) -> Result<(PqeStream<S>, crate::trust::PeerBinding), PqeError> {
    let identity = security
        .identity
        .as_ref()
        .ok_or_else(|| PqeError::config("PQE server identity is not loaded"))?;
    let trust = security
        .trust
        .as_ref()
        .ok_or_else(|| PqeError::config("PQE server trust store is not loaded"))?;
    let negotiate = read_sasl(&mut stream)?;
    if negotiate.state != rpc_sasl_proto::SaslState::Negotiate as i32 {
        return Err(PqeError::handshake("client did not start SASL NEGOTIATE"));
    }
    write_sasl_response(
        &mut stream,
        RpcSaslProto {
            version: Some(1),
            state: rpc_sasl_proto::SaslState::Negotiate as i32,
            token: None,
            auths: vec![rpc_sasl_proto::SaslAuth {
                method: "PQE".into(),
                mechanism: PQE_MECHANISM.into(),
                protocol: Some("hdfs".into()),
                server_id: Some("hdfs".into()),
                challenge: None,
            }],
        },
    )?;
    let initiate = read_sasl(&mut stream)?;
    if initiate.state != rpc_sasl_proto::SaslState::Initiate as i32 {
        return Err(PqeError::handshake("client did not send SASL INITIATE"));
    }
    let mechanism = initiate
        .auths
        .first()
        .map(|auth| auth.mechanism.as_str())
        .unwrap_or("");
    security.policy.reject_downgrade(mechanism)?;
    let client_hello = initiate
        .token
        .ok_or_else(|| PqeError::handshake("client PQE INITIATE token is empty"))?;
    let handshake = PqeSessionHandshake::new(identity, trust, security.policy.cipher);
    let (server_hello, pending) = handshake.server_respond(&client_hello)?;
    write_sasl_response(
        &mut stream,
        RpcSaslProto {
            version: Some(1),
            state: rpc_sasl_proto::SaslState::Challenge as i32,
            token: Some(server_hello.clone()),
            auths: Vec::new(),
        },
    )?;
    let response = read_sasl(&mut stream)?;
    if response.state != rpc_sasl_proto::SaslState::Response as i32 {
        return Err(PqeError::handshake("client did not send SASL RESPONSE"));
    }
    let finish = response
        .token
        .ok_or_else(|| PqeError::handshake("client PQE RESPONSE token is empty"))?;
    let done = handshake.server_finish(&client_hello, &server_hello, &finish, pending)?;
    write_sasl_response(
        &mut stream,
        RpcSaslProto {
            version: Some(1),
            state: rpc_sasl_proto::SaslState::Success as i32,
            token: None,
            auths: Vec::new(),
        },
    )?;
    let binding = trust
        .binding_for(&done.peer)
        .cloned()
        .ok_or_else(|| PqeError::trust("verified peer key has no trust store binding"))?;
    Ok((PqeStream::new(stream, done.channel), binding))
}

/// Run the server side of the PQE SASL handshake.
///
/// The caller has already read the 7-byte `hrpc` preamble with auth SASL.
pub fn server_handshake<S: Read + Write>(
    stream: S,
    security: &RpcSecurity,
) -> Result<PqeStream<S>, PqeError> {
    server_handshake_bound(stream, security).map(|(stream, _)| stream)
}

/// Server handshake that returns the raw stream and channel for split sockets.
pub fn server_handshake_channel<S: Read + Write>(
    stream: S,
    security: &RpcSecurity,
) -> Result<(S, crate::channel::PqeChannel), PqeError> {
    let wrapped = server_handshake(stream, security)?;
    Ok(wrapped.into_parts())
}

/// After the 7-byte preamble, finish auth and return the stream plus bound peer identity (when PQE).
pub fn accept_server_stream_bound<S: Read + Write>(
    stream: S,
    auth_byte: u8,
    security: &RpcSecurity,
) -> Result<(crate::stream::RpcIo<S>, Option<crate::trust::PeerBinding>), PqeError> {
    if security.requires_pqe() {
        if auth_byte != AUTH_SASL {
            return Err(PqeError::handshake(
                "PQE is required; SIMPLE, KERBEROS, TOKEN, and other mechanisms are rejected",
            ));
        }
        let (wrapped, binding) = server_handshake_bound(stream, security)?;
        return Ok((crate::stream::RpcIo::Pqe(wrapped), Some(binding)));
    }
    Ok((crate::stream::RpcIo::Plain(stream), None))
}

/// After the 7-byte preamble, finish auth and return a stream for RPC frames.
pub fn accept_server_stream<S: Read + Write>(
    stream: S,
    auth_byte: u8,
    security: &RpcSecurity,
) -> Result<crate::stream::RpcIo<S>, PqeError> {
    if security.requires_pqe() {
        if auth_byte != AUTH_SASL {
            return Err(PqeError::handshake(
                "PQE is required; SIMPLE, KERBEROS, TOKEN, and other mechanisms are rejected",
            ));
        }
        let wrapped = server_handshake(stream, security)?;
        return Ok(crate::stream::RpcIo::Pqe(wrapped));
    }
    Ok(crate::stream::RpcIo::Plain(stream))
}

/// Write the 7-byte Hadoop RPC preamble for PQE (SASL).
pub fn write_pqe_preamble(stream: &mut impl Write) -> Result<(), PqeError> {
    stream
        .write_all(&[b'h', b'r', b'p', b'c', RPC_VERSION, 0, AUTH_SASL])
        .map_err(|err| PqeError::io(err.to_string()))
}

fn write_sasl_request(stream: &mut impl Write, message: RpcSaslProto) -> Result<(), PqeError> {
    let mut payload = Vec::new();
    RpcRequestHeaderProto {
        rpc_kind: Some(RpcKindProto::RpcProtocolBuffer as i32),
        rpc_op: Some(rpc_request_header_proto::OperationProto::RpcFinalPacket as i32),
        call_id: SASL_CALL_ID,
        client_id: vec![0; 16],
        retry_count: Some(-1),
        trace_info: None,
        caller_context: None,
        state_id: None,
        router_federated_state: None,
        authorization_header: None,
    }
    .encode_length_delimited(&mut payload)
    .map_err(|err| PqeError::handshake(err.to_string()))?;
    message
        .encode_length_delimited(&mut payload)
        .map_err(|err| PqeError::handshake(err.to_string()))?;
    write_frame(stream, &payload)
}

fn write_sasl_response(stream: &mut impl Write, message: RpcSaslProto) -> Result<(), PqeError> {
    let mut payload = Vec::new();
    RpcResponseHeaderProto {
        call_id: SASL_CALL_ID as u32,
        status: rpc_response_header_proto::RpcStatusProto::Success as i32,
        server_ipc_version_num: Some(u32::from(RPC_VERSION)),
        exception_class_name: None,
        error_msg: None,
        error_detail: None,
        client_id: None,
        retry_count: None,
        state_id: None,
        router_federated_state: None,
    }
    .encode_length_delimited(&mut payload)
    .map_err(|err| PqeError::handshake(err.to_string()))?;
    message
        .encode_length_delimited(&mut payload)
        .map_err(|err| PqeError::handshake(err.to_string()))?;
    write_frame(stream, &payload)
}

fn read_sasl(stream: &mut impl Read) -> Result<RpcSaslProto, PqeError> {
    let frame = read_frame(stream)?;
    let (_header, header_end) = split_delimited(&frame)?;
    let rest = frame.get(header_end..).unwrap_or_default();
    let (body, _) = split_delimited(rest)?;
    // Server replies use RpcResponseHeaderProto; client requests use RpcRequestHeaderProto.
    // Both are length-delimited protobuf, so skip the first message and decode SASL.
    if let Ok(response) = RpcResponseHeaderProto::decode(_header.as_slice()) {
        if response.status != rpc_response_header_proto::RpcStatusProto::Success as i32
            && response.call_id == SASL_CALL_ID as u32
        {
            return Err(PqeError::handshake(
                response
                    .error_msg
                    .unwrap_or_else(|| "PQE SASL failed".into()),
            ));
        }
    }
    RpcSaslProto::decode(body.as_slice()).map_err(|err| PqeError::handshake(err.to_string()))
}

fn write_frame(stream: &mut impl Write, payload: &[u8]) -> Result<(), PqeError> {
    let len =
        u32::try_from(payload.len()).map_err(|_| PqeError::handshake("SASL frame is too large"))?;
    stream
        .write_all(&len.to_be_bytes())
        .and_then(|()| stream.write_all(payload))
        .and_then(|()| stream.flush())
        .map_err(|err| PqeError::io(err.to_string()))
}

fn read_frame(stream: &mut impl Read) -> Result<Vec<u8>, PqeError> {
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .map_err(|err| PqeError::io(err.to_string()))?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME {
        return Err(PqeError::handshake("SASL frame length is invalid"));
    }
    let mut body = vec![0u8; len];
    stream
        .read_exact(&mut body)
        .map_err(|err| PqeError::io(err.to_string()))?;
    Ok(body)
}

fn split_delimited(buf: &[u8]) -> Result<(Vec<u8>, usize), PqeError> {
    if buf.is_empty() {
        return Err(PqeError::handshake("delimited SASL message is empty"));
    }
    let (len, varint_len) = read_varint(buf)?;
    let end = varint_len
        .checked_add(len)
        .ok_or_else(|| PqeError::handshake("delimited SASL length overflow"))?;
    if end > buf.len() {
        return Err(PqeError::handshake("delimited SASL message is truncated"));
    }
    Ok((buf[varint_len..end].to_vec(), end))
}

fn read_varint(buf: &[u8]) -> Result<(usize, usize), PqeError> {
    let mut value = 0usize;
    for (index, byte) in buf.iter().copied().enumerate().take(10) {
        value |= usize::from(byte & 0x7f) << (index * 7);
        if byte & 0x80 == 0 {
            return Ok((value, index + 1));
        }
    }
    Err(PqeError::handshake("SASL varint is truncated"))
}
