//! Hadoop RPC v9 server for `QJournalProtocol`.
//!
//! The connection header is `hrpc` version 9. Auth byte 0 is SIMPLE. Auth
//! byte -33 is the SASL negotiate a stock client sends; a simple-only server
//! answers it with SASL `SUCCESS` and the client continues with ordinary RPC.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;

use hdfs_proto::vendor::hadoop::common::{
    rpc_response_header_proto, rpc_sasl_proto, RequestHeaderProto, RpcRequestHeaderProto,
    RpcResponseHeaderProto, RpcSaslProto,
};
use hdfs_proto::HdfsError;
use prost::Message;
use tracing::debug;

use crate::service::{Node, RpcError};

const RPC_VERSION: u8 = 9;
/// `AuthProtocol.NONE`.
const AUTH_NONE: u8 = 0;
/// `AuthProtocol.SASL`, Java byte -33.
const AUTH_SASL: u8 = -33i8 as u8;
/// `AuthProtocol.SASL.callId`.
const SASL_CALL_ID: i32 = -33;
/// `RpcConstants.CONNECTION_CONTEXT_CALL_ID`.
const CONNECTION_CONTEXT_CALL_ID: i32 = -3;
/// `RpcConstants.PING_CALL_ID`.
const PING_CALL_ID: i32 = -4;
/// Largest frame we accept. Hadoop's default `ipc.maximum.data.length` is 64 MiB.
const MAX_RPC_FRAME: usize = 64 * 1024 * 1024;

pub(crate) const PROTOCOL: &str = "org.apache.hadoop.hdfs.qjournal.protocol.QJournalProtocol";
pub(crate) const INTER_PROTOCOL: &str =
    "org.apache.hadoop.hdfs.qjournal.protocolPB.InterQJournalProtocolPB";
pub(crate) const INTER_PROTOCOL_ALIAS: &str =
    "org.apache.hadoop.hdfs.qjournal.protocol.InterQJournalProtocol";
pub(crate) const PROTOCOL_VERSION: u64 = 1;

fn protocol_allowed(name: &str) -> bool {
    name == PROTOCOL || name == INTER_PROTOCOL || name == INTER_PROTOCOL_ALIAS
}

pub(crate) fn serve(listener: TcpListener, node: Arc<Node>) -> Result<(), HdfsError> {
    loop {
        let stream = match listener.accept() {
            Ok((stream, _)) => stream,
            Err(err) => {
                debug!(%err, "journal rpc accept");
                continue;
            }
        };
        let node = Arc::clone(&node);
        let _ = std::thread::Builder::new()
            .name("jn-rpc".into())
            .spawn(move || {
                if let Err(err) = serve_connection(stream, &node) {
                    debug!(%err, "journal rpc closed");
                }
            });
    }
}

fn serve_connection(mut stream: std::net::TcpStream, node: &Node) -> Result<(), HdfsError> {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(60)));
    let mut preamble = [0u8; 7];
    stream
        .read_exact(&mut preamble)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if &preamble[0..4] != b"hrpc" || preamble[4] != RPC_VERSION {
        return Err(HdfsError::Protocol(
            "journal rpc preamble is not hrpc version 9".into(),
        ));
    }
    if node.security.requires_pqe() {
        if preamble[6] != AUTH_SASL {
            return Err(HdfsError::Protocol(
                "journal rpc requires PQE SASL; SIMPLE and other mechanisms are rejected".into(),
            ));
        }
        let mut wrapped = hdfs_pqe::server_handshake(stream, &node.security)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        loop {
            let frame = match read_frame(&mut wrapped) {
                Ok(frame) => frame,
                Err(_) => return Ok(()),
            };
            handle_frame(&mut wrapped, &frame, node)?;
        }
    }
    if preamble[6] != AUTH_NONE && preamble[6] != AUTH_SASL {
        return Err(HdfsError::Protocol(format!(
            "journal rpc auth protocol {} is not simple",
            preamble[6] as i8
        )));
    }
    loop {
        let frame = match read_frame(&mut stream) {
            Ok(frame) => frame,
            Err(_) => return Ok(()),
        };
        handle_frame(&mut stream, &frame, node)?;
    }
}

fn handle_frame(stream: &mut impl Write, frame: &[u8], node: &Node) -> Result<(), HdfsError> {
    let (header_bytes, header_end) = split_delimited(frame)?;
    let header = RpcRequestHeaderProto::decode(header_bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(format!("RPC request header: {err}")))?;
    if header.call_id == SASL_CALL_ID {
        let sasl_buf = frame.get(header_end..).unwrap_or_default();
        return handle_sasl(stream, sasl_buf);
    }
    if header.call_id == PING_CALL_ID {
        return Ok(());
    }
    if header.call_id < 0 || header.call_id == CONNECTION_CONTEXT_CALL_ID {
        return Ok(());
    }
    let rest = frame.get(header_end..).unwrap_or_default();
    let (request_bytes, request_end) = split_delimited(rest)?;
    let request = RequestHeaderProto::decode(request_bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(format!("RPC request: {err}")))?;
    if !protocol_allowed(&request.declaring_class_protocol_name)
        || request.client_protocol_version != PROTOCOL_VERSION
    {
        write_failure(
            stream,
            header.call_id,
            &RpcError::Io(format!(
                "protocol {} version {} is not {PROTOCOL} version {PROTOCOL_VERSION}",
                request.declaring_class_protocol_name, request.client_protocol_version
            )),
        )?;
        return Ok(());
    }
    let body_buf = rest.get(request_end..).unwrap_or_default();
    let (body, _) = split_delimited(body_buf)?;
    match node.dispatch(&request.method_name, &body) {
        Ok(bytes) => write_success(stream, header.call_id, &bytes),
        Err(failure) => write_failure(stream, header.call_id, &failure),
    }
}

fn handle_sasl(stream: &mut impl Write, buf: &[u8]) -> Result<(), HdfsError> {
    let (bytes, _) = split_delimited(buf)?;
    let message = match RpcSaslProto::decode(bytes.as_slice()) {
        Ok(message) => message,
        Err(err) => {
            return write_failure(stream, SASL_CALL_ID, &RpcError::Io(err.to_string()));
        }
    };
    match rpc_sasl_proto::SaslState::try_from(message.state) {
        Ok(rpc_sasl_proto::SaslState::Negotiate) => {
            write_sasl(stream, rpc_sasl_proto::SaslState::Success)
        }
        Ok(rpc_sasl_proto::SaslState::Initiate) => {
            let method = message
                .auths
                .first()
                .map(|auth| auth.method.as_str())
                .unwrap_or("");
            if method == "SIMPLE" {
                Ok(())
            } else {
                write_failure(
                    stream,
                    SASL_CALL_ID,
                    &RpcError::Io(format!("{method} authentication is not enabled")),
                )
            }
        }
        Ok(rpc_sasl_proto::SaslState::Success)
        | Ok(rpc_sasl_proto::SaslState::Challenge)
        | Ok(rpc_sasl_proto::SaslState::Response)
        | Ok(rpc_sasl_proto::SaslState::Wrap)
        | Err(_) => write_failure(
            stream,
            SASL_CALL_ID,
            &RpcError::Io("unsupported SASL state".into()),
        ),
    }
}

fn write_sasl(stream: &mut impl Write, state: rpc_sasl_proto::SaslState) -> Result<(), HdfsError> {
    let message = RpcSaslProto {
        version: None,
        state: state as i32,
        token: None,
        auths: Vec::new(),
    };
    write_success(stream, SASL_CALL_ID, &message.encode_to_vec())
}

fn write_success(stream: &mut impl Write, call_id: i32, body: &[u8]) -> Result<(), HdfsError> {
    write_rpc(
        stream,
        call_id,
        rpc_response_header_proto::RpcStatusProto::Success as i32,
        None,
        None,
        None,
        Some(body),
    )
}

fn write_failure(
    stream: &mut impl Write,
    call_id: i32,
    failure: &RpcError,
) -> Result<(), HdfsError> {
    let (class, message, detail) = match failure {
        RpcError::NoSuchMethod => (
            None,
            Some("no such method".to_string()),
            Some(rpc_response_header_proto::RpcErrorCodeProto::ErrorNoSuchMethod as i32),
        ),
        RpcError::Io(message)
        | RpcError::OutOfSync(message)
        | RpcError::NotFormatted(message)
        | RpcError::IllegalState(message)
        | RpcError::IllegalArgument(message)
        | RpcError::Assertion(message) => (
            Some(failure.class().to_string()),
            Some(message.clone()),
            Some(rpc_response_header_proto::RpcErrorCodeProto::ErrorApplication as i32),
        ),
    };
    write_rpc(
        stream,
        call_id,
        rpc_response_header_proto::RpcStatusProto::Error as i32,
        class,
        message,
        detail,
        None,
    )
}

fn write_rpc(
    stream: &mut impl Write,
    call_id: i32,
    status: i32,
    class: Option<String>,
    message: Option<String>,
    detail: Option<i32>,
    body: Option<&[u8]>,
) -> Result<(), HdfsError> {
    let mut payload = Vec::new();
    RpcResponseHeaderProto {
        call_id: call_id as u32,
        status,
        server_ipc_version_num: Some(u32::from(RPC_VERSION)),
        exception_class_name: class,
        error_msg: message,
        error_detail: detail,
        client_id: None,
        retry_count: None,
        state_id: None,
        router_federated_state: None,
    }
    .encode_length_delimited(&mut payload)
    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    if let Some(body) = body {
        write_delimited_bytes(&mut payload, body);
    }
    write_frame(stream, &payload)?;
    stream
        .flush()
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(())
}

fn write_frame(out: &mut impl Write, payload: &[u8]) -> Result<(), HdfsError> {
    let len = u32::try_from(payload.len())
        .map_err(|_| HdfsError::Protocol(format!("RPC frame is {} bytes", payload.len())))?;
    out.write_all(&len.to_be_bytes())
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    out.write_all(payload)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(())
}

fn read_frame(input: &mut impl Read) -> Result<Vec<u8>, HdfsError> {
    let mut len_buf = [0u8; 4];
    input
        .read_exact(&mut len_buf)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    let len = i32::from_be_bytes(len_buf);
    if len <= 0 {
        return Err(HdfsError::Protocol(format!("RPC frame length {len}")));
    }
    let len = usize::try_from(len).map_err(|_| HdfsError::Protocol("frame length".into()))?;
    if len > MAX_RPC_FRAME {
        return Err(HdfsError::Protocol(format!(
            "RPC frame is {len} bytes; max is {MAX_RPC_FRAME}"
        )));
    }
    let mut body = vec![0u8; len];
    input
        .read_exact(&mut body)
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    Ok(body)
}

fn split_delimited(buf: &[u8]) -> Result<(Vec<u8>, usize), HdfsError> {
    if buf.is_empty() {
        return Ok((Vec::new(), 0));
    }
    let (len, varint_len) = read_varint(buf)?;
    let len = usize::try_from(len).map_err(|_| HdfsError::Protocol("delimited length".into()))?;
    let end = varint_len
        .checked_add(len)
        .ok_or_else(|| HdfsError::Protocol("delimited length overflow".into()))?;
    if end > buf.len() {
        return Err(HdfsError::Protocol(
            "delimited protobuf extends past the frame".into(),
        ));
    }
    Ok((buf[varint_len..end].to_vec(), end))
}

fn read_varint(buf: &[u8]) -> Result<(u64, usize), HdfsError> {
    let mut value = 0u64;
    let mut shift = 0;
    for (index, byte) in buf.iter().copied().enumerate() {
        if index >= 10 {
            return Err(HdfsError::Protocol("varint is too long".into()));
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok((value, index + 1));
        }
        shift += 7;
    }
    Err(HdfsError::Protocol("truncated varint".into()))
}

fn write_delimited_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let mut value = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
    out.extend_from_slice(bytes);
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::net::SocketAddr;

    use hdfs_proto::vendor::hadoop::common::{
        rpc_request_header_proto, rpc_response_header_proto, rpc_sasl_proto, RpcKindProto,
        RpcRequestHeaderProto, RpcResponseHeaderProto, RpcSaslProto,
    };
    use prost::Message;

    use super::*;
    use crate::service::Node;

    fn header(call_id: i32) -> Vec<u8> {
        let mut frame = Vec::new();
        RpcRequestHeaderProto {
            rpc_kind: Some(RpcKindProto::RpcProtocolBuffer as i32),
            rpc_op: Some(rpc_request_header_proto::OperationProto::RpcFinalPacket as i32),
            call_id,
            client_id: vec![0; 16],
            retry_count: Some(-1),
            trace_info: None,
            caller_context: None,
            state_id: None,
            router_federated_state: None,
            authorization_header: None,
        }
        .encode_length_delimited(&mut frame)
        .unwrap();
        frame
    }

    fn node() -> Node {
        Node::new(
            std::env::temp_dir(),
            BTreeMap::new(),
            "127.0.0.1:1".parse::<SocketAddr>().unwrap(),
        )
    }

    #[test]
    fn a_ping_is_not_answered() {
        let mut frame = header(-4);
        let mut out = Vec::new();
        handle_frame(&mut out, &frame, &node()).unwrap();
        assert!(out.is_empty(), "ping wrote {} bytes", out.len());
        frame.clear();
    }

    #[test]
    fn sasl_success_keeps_call_id_minus_33() {
        let mut frame = header(-33);
        RpcSaslProto {
            version: None,
            state: rpc_sasl_proto::SaslState::Negotiate as i32,
            token: None,
            auths: Vec::new(),
        }
        .encode_length_delimited(&mut frame)
        .unwrap();
        let mut out = Vec::new();
        handle_frame(&mut out, &frame, &node()).unwrap();
        let payload = &out[4..];
        let header = RpcResponseHeaderProto::decode_length_delimited(payload).unwrap();
        assert_eq!(header.call_id, (-33i32) as u32);
    }

    #[test]
    fn an_error_response_has_no_trailing_delimiter() {
        let mut out = Vec::new();
        write_failure(
            &mut out,
            7,
            &crate::service::RpcError::Io("stale epoch".into()),
        )
        .unwrap();
        let payload = &out[4..];
        let header = RpcResponseHeaderProto::decode_length_delimited(payload).unwrap();
        assert_eq!(
            header.status,
            rpc_response_header_proto::RpcStatusProto::Error as i32
        );
        assert_eq!(payload, header.encode_length_delimited_to_vec().as_slice());
    }
}
