//! Hadoop RPC v9 client framing.
//!
//! The bytes match `Client` / `RpcConstants` on the Hadoop 3.5.0 tag:
//! `hrpc`, version 9, service class, auth protocol, then a 4-byte length
//! and delimited protobuf. SIMPLE with security off is auth protocol `NONE`
//! (byte 0); the user is `IpcConnectionContextProto.userInfo.effectiveUser`.
//! Kerberos is not implemented.
//!
//! Call ids start at 0 and stay non-negative (`nextCallId` masks the sign
//! bit). The connection context uses call id -3.

use std::io::{Read, Write};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use hdfs_proto::vendor::hadoop::common::{
    rpc_request_header_proto, rpc_response_header_proto, IpcConnectionContextProto,
    RequestHeaderProto, RpcKindProto, RpcRequestHeaderProto, RpcResponseHeaderProto,
    UserInformationProto,
};
use hdfs_proto::HdfsError;
use prost::Message;

use crate::auth::AuthMode;
use crate::messages::{DATANODE_PROTOCOL, DATANODE_PROTOCOL_VERSION};

pub const RPC_VERSION: u8 = 9;
pub const CLIENT_ID_LEN: usize = 16;
/// `RpcConstants.CONNECTION_CONTEXT_CALL_ID`.
pub const CONNECTION_CONTEXT_CALL_ID: i32 = -3;
/// `RpcConstants.PING_CALL_ID`. A ping gets an empty success and no request body.
pub const PING_CALL_ID: i32 = -4;
/// `RpcConstants.INVALID_RETRY_COUNT`, sent with the connection context.
pub const INVALID_RETRY_COUNT: i32 = -1;
/// Largest RPC frame we will write or accept (16 MiB).
pub const MAX_RPC_FRAME: usize = 16 * 1024 * 1024;

const PROTOCOL_BUFFER: i32 = RpcKindProto::RpcProtocolBuffer as i32;
const FINAL_PACKET: i32 = rpc_request_header_proto::OperationProto::RpcFinalPacket as i32;

enum ClientStream<S> {
    Plain(S),
    Pqe(hdfs_pqe::PqeStream<S>),
}

impl<S: Read + Write> Read for ClientStream<S> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.read(buf),
            Self::Pqe(stream) => stream.read(buf),
        }
    }
}

impl<S: Read + Write> Write for ClientStream<S> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(stream) => stream.write(buf),
            Self::Pqe(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Self::Plain(stream) => stream.flush(),
            Self::Pqe(stream) => stream.flush(),
        }
    }
}

impl<S> ClientStream<S> {
    fn get_ref(&self) -> &S {
        match self {
            Self::Plain(stream) => stream,
            Self::Pqe(stream) => stream.get_ref(),
        }
    }

    fn get_mut(&mut self) -> &mut S {
        match self {
            Self::Plain(stream) => stream,
            Self::Pqe(stream) => stream.get_mut(),
        }
    }

    fn into_inner(self) -> S {
        match self {
            Self::Plain(stream) => stream,
            Self::Pqe(stream) => stream.into_inner(),
        }
    }
}

/// Client-side Global State ID alignment context, matching Hadoop 3.5.0
/// `ClientGSIContext`. Starts at `i64::MIN` (unset) and monotonically advances
/// to the highest `RpcResponseHeaderProto.state_id` received from any NameNode.
#[derive(Debug)]
pub struct ClientStateId(AtomicI64);

impl Default for ClientStateId {
    fn default() -> Self {
        Self::new()
    }
}

impl ClientStateId {
    #[must_use]
    pub fn new() -> Self {
        Self(AtomicI64::new(i64::MIN))
    }

    #[must_use]
    pub fn get(&self) -> Option<i64> {
        let v = self.0.load(Ordering::Acquire);
        if v == i64::MIN {
            None
        } else {
            Some(v)
        }
    }

    pub fn advance(&self, state_id: i64) {
        self.0.fetch_max(state_id, Ordering::AcqRel);
    }
}

/// One NameNode RPC over a byte stream. The stream is not opened here.
pub struct RpcClient<S> {
    stream: ClientStream<S>,
    client_id: [u8; CLIENT_ID_LEN],
    next_call_id: i32,
    protocol_name: String,
    protocol_version: u64,
    state_id: Option<Arc<ClientStateId>>,
}

impl<S> RpcClient<S> {
    /// Borrow the underlying transport stream (e.g. for poll(2) EOF detection).
    #[must_use]
    pub fn inner_stream(&self) -> &S {
        self.stream.get_ref()
    }
}

impl RpcClient<std::net::TcpStream> {
    /// Returns true if an idle pooled TCP RPC socket has no pending EOF, error,
    /// or unexpected unread bytes.
    pub(crate) fn is_socket_healthy(&self) -> bool {
        let ClientStream::Plain(stream) = &self.stream else {
            return false;
        };
        #[cfg(unix)]
        {
            use rustix::event::{poll, PollFd, PollFlags, Timespec};
            let mut fds = [PollFd::new(
                stream,
                PollFlags::IN | PollFlags::HUP | PollFlags::ERR,
            )];
            let zero = Timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            matches!(poll(&mut fds, Some(&zero)), Ok(0))
        }
        #[cfg(not(unix))]
        {
            let _ = stream;
            true
        }
    }
}

impl<S: Read + Write> RpcClient<S> {
    /// Write the connection header and the SIMPLE connection context.
    ///
    /// Does not read. Hadoop writes the context and the first call before it
    /// reads, and a SIMPLE (security off) server does not answer the context
    /// on its own.
    /// Handshake for `DatanodeProtocol` (Hadoop 3.5.0, SIMPLE auth).
    pub fn handshake_datanode(
        stream: S,
        user: &str,
        client_id: [u8; CLIENT_ID_LEN],
    ) -> Result<Self, HdfsError> {
        Self::handshake(
            stream,
            user,
            client_id,
            DATANODE_PROTOCOL,
            DATANODE_PROTOCOL_VERSION,
        )
    }

    pub fn handshake(
        stream: S,
        user: &str,
        client_id: [u8; CLIENT_ID_LEN],
        protocol_name: impl Into<String>,
        protocol_version: u64,
    ) -> Result<Self, HdfsError> {
        Self::handshake_with_security(
            stream,
            user,
            client_id,
            protocol_name,
            protocol_version,
            &hdfs_pqe::current_rpc_security(),
        )
    }

    pub fn handshake_with_security(
        mut stream: S,
        user: &str,
        client_id: [u8; CLIENT_ID_LEN],
        protocol_name: impl Into<String>,
        protocol_version: u64,
        security: &hdfs_pqe::RpcSecurity,
    ) -> Result<Self, HdfsError> {
        let protocol_name = protocol_name.into();
        let context = connection_context_frame(user, &protocol_name, &client_id)?;
        let mut stream = if security.requires_pqe() {
            hdfs_pqe::write_pqe_preamble(&mut stream)
                .map_err(|err| HdfsError::Protocol(err.to_string()))?;
            let wrapped = hdfs_pqe::client_handshake(stream, security)
                .map_err(|err| HdfsError::Protocol(err.to_string()))?;
            let mut s = ClientStream::Pqe(wrapped);
            write_frame(&mut s, &context)?;
            s
        } else {
            let len = u32::try_from(context.len()).map_err(|_| {
                HdfsError::Protocol(format!("RPC frame is {} bytes", context.len()))
            })?;
            let preamble = connection_preamble(AuthMode::Simple);
            let mut combined = Vec::with_capacity(preamble.len() + 4 + context.len());
            combined.extend_from_slice(&preamble);
            combined.extend_from_slice(&len.to_be_bytes());
            combined.extend_from_slice(&context);
            stream.write_all(&combined).map_err(io_err)?;
            ClientStream::Plain(stream)
        };
        stream.flush().map_err(io_err)?;
        Ok(Self {
            stream,
            client_id,
            next_call_id: 0,
            protocol_name,
            protocol_version,
            state_id: None,
        })
    }

    /// Attach a shared `ClientStateId` alignment context (used by
    /// `ObserverReadProxyProvider`).
    pub fn set_state_id(&mut self, state_id: Option<Arc<ClientStateId>>) {
        self.state_id = state_id;
    }

    /// Send one protobuf RPC and return the response message bytes.
    pub fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
        let call_id = self.next_call_id;
        self.next_call_id = self.next_call_id.wrapping_add(1) & 0x7fff_ffff;
        let req_state_id = self.state_id.as_deref().and_then(ClientStateId::get);
        let frame = call_frame(
            call_id,
            &self.client_id,
            0,
            method,
            &self.protocol_name,
            self.protocol_version,
            request,
            req_state_id,
        )?;
        write_frame(&mut self.stream, &frame)?;
        self.stream.flush().map_err(io_err)?;
        let response = read_frame(&mut self.stream)?;
        decode_success(call_id, &response, self.state_id.as_deref())
    }

    #[must_use]
    pub fn client_id(&self) -> &[u8; CLIENT_ID_LEN] {
        &self.client_id
    }

    pub fn into_inner(self) -> S {
        self.stream.into_inner()
    }

    pub fn get_mut(&mut self) -> &mut S {
        self.stream.get_mut()
    }
}

/// `NamenodeRpc` for in-memory tests and for [`RpcClient`].
pub trait NamenodeRpc {
    fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError>;
}

impl<S: Read + Write> NamenodeRpc for RpcClient<S> {
    fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
        RpcClient::call(self, method, request)
    }
}

pub fn connection_preamble(auth: AuthMode) -> [u8; 7] {
    [b'h', b'r', b'p', b'c', RPC_VERSION, 0, auth.wire_byte()]
}

fn connection_context_frame(
    user: &str,
    protocol: &str,
    client_id: &[u8; CLIENT_ID_LEN],
) -> Result<Vec<u8>, HdfsError> {
    let mut payload = Vec::new();
    request_header(
        CONNECTION_CONTEXT_CALL_ID,
        client_id,
        INVALID_RETRY_COUNT,
        None,
    )
    .encode_length_delimited(&mut payload)
    .map_err(encode_err)?;
    IpcConnectionContextProto {
        user_info: Some(UserInformationProto {
            effective_user: Some(user.to_string()),
            real_user: hdfs_pqe::current_presented_token(),
        }),
        protocol: Some(protocol.to_string()),
    }
    .encode_length_delimited(&mut payload)
    .map_err(encode_err)?;
    Ok(payload)
}

#[allow(clippy::too_many_arguments)]
fn call_frame(
    call_id: i32,
    client_id: &[u8; CLIENT_ID_LEN],
    retry_count: i32,
    method: &str,
    protocol: &str,
    protocol_version: u64,
    request: &[u8],
    state_id: Option<i64>,
) -> Result<Vec<u8>, HdfsError> {
    let mut payload = Vec::new();
    request_header(call_id, client_id, retry_count, state_id)
        .encode_length_delimited(&mut payload)
        .map_err(encode_err)?;
    RequestHeaderProto {
        method_name: method.to_string(),
        declaring_class_protocol_name: protocol.to_string(),
        client_protocol_version: protocol_version,
    }
    .encode_length_delimited(&mut payload)
    .map_err(encode_err)?;
    write_delimited_bytes(&mut payload, request);
    Ok(payload)
}

fn request_header(
    call_id: i32,
    client_id: &[u8],
    retry_count: i32,
    state_id: Option<i64>,
) -> RpcRequestHeaderProto {
    RpcRequestHeaderProto {
        rpc_kind: Some(PROTOCOL_BUFFER),
        rpc_op: Some(FINAL_PACKET),
        call_id,
        client_id: client_id.to_vec(),
        retry_count: Some(retry_count),
        trace_info: None,
        caller_context: None,
        state_id,
        router_federated_state: None,
        authorization_header: None,
    }
}

pub(crate) fn write_delimited_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    let mut value = len;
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

pub(crate) fn write_frame(out: &mut impl Write, payload: &[u8]) -> Result<(), HdfsError> {
    let len = u32::try_from(payload.len())
        .map_err(|_| HdfsError::Protocol(format!("RPC frame is {} bytes", payload.len())))?;
    if payload.len() > MAX_RPC_FRAME {
        return Err(HdfsError::Protocol(format!(
            "RPC frame is {} bytes; max is {MAX_RPC_FRAME}",
            payload.len()
        )));
    }
    let mut combined = Vec::with_capacity(4 + payload.len());
    combined.extend_from_slice(&len.to_be_bytes());
    combined.extend_from_slice(payload);
    out.write_all(&combined).map_err(io_err)?;
    Ok(())
}

pub(crate) fn read_frame(input: &mut impl Read) -> Result<Vec<u8>, HdfsError> {
    let mut len_buf = [0u8; 4];
    input.read_exact(&mut len_buf).map_err(io_err)?;
    let len = i32::from_be_bytes(len_buf);
    if len <= 0 {
        return Err(HdfsError::Protocol(format!("RPC response length {len}")));
    }
    let len = usize::try_from(len).map_err(|_| HdfsError::Protocol("response length".into()))?;
    if len > MAX_RPC_FRAME {
        return Err(HdfsError::Protocol(format!(
            "RPC response is {len} bytes; max is {MAX_RPC_FRAME}"
        )));
    }
    let mut body = vec![0u8; len];
    input.read_exact(&mut body).map_err(io_err)?;
    Ok(body)
}

fn decode_success(
    call_id: i32,
    frame: &[u8],
    state_id: Option<&ClientStateId>,
) -> Result<Vec<u8>, HdfsError> {
    let (header_bytes, header_end) = split_delimited(frame)?;
    let header = RpcResponseHeaderProto::decode(header_bytes.as_slice())
        .map_err(|err| HdfsError::Protocol(format!("RPC response header: {err}")))?;
    let rest = frame.get(header_end..).unwrap_or_default();
    if header.call_id != u32::try_from(call_id).unwrap_or(u32::MAX) {
        return Err(HdfsError::Protocol(format!(
            "RPC response call id {} does not match {call_id}",
            header.call_id
        )));
    }
    if let (Some(ctx), Some(s)) = (state_id, header.state_id) {
        ctx.advance(s);
    }
    let status = rpc_response_header_proto::RpcStatusProto::try_from(header.status)
        .unwrap_or(rpc_response_header_proto::RpcStatusProto::Fatal);
    if status != rpc_response_header_proto::RpcStatusProto::Success {
        let class = header.exception_class_name.unwrap_or_default();
        let message = header.error_msg.unwrap_or_default();
        return Err(HdfsError::Remote { class, message });
    }
    let (body, consumed) = split_delimited(rest)?;
    if consumed != rest.len() {
        return Err(HdfsError::Protocol("RPC response length mismatch".into()));
    }
    Ok(body)
}

pub(crate) fn split_delimited(buf: &[u8]) -> Result<(Vec<u8>, usize), HdfsError> {
    if buf.is_empty() {
        return Ok((Vec::new(), 0));
    }
    let (len, varint_len) = read_varint(buf)?;
    let len = usize::try_from(len).map_err(|_| HdfsError::Protocol("delimited length".into()))?;
    let end = varint_len
        .checked_add(len)
        .ok_or_else(|| HdfsError::Protocol("delimited length overflow".into()))?;
    if end > buf.len() {
        return Err(HdfsError::Protocol("delimited RPC message is short".into()));
    }
    Ok((buf[varint_len..end].to_vec(), end))
}

fn read_varint(buf: &[u8]) -> Result<(u64, usize), HdfsError> {
    let mut value = 0u64;
    for (index, byte) in buf.iter().enumerate().take(10) {
        value |= u64::from(byte & 0x7f) << (index * 7);
        if byte & 0x80 == 0 {
            return Ok((value, index + 1));
        }
    }
    Err(HdfsError::Protocol("RPC varint is truncated".into()))
}

fn io_err(err: std::io::Error) -> HdfsError {
    HdfsError::from_io(&err)
}

fn encode_err(err: prost::EncodeError) -> HdfsError {
    HdfsError::Protocol(err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Mem {
        inbound: std::io::Cursor<Vec<u8>>,
        outbound: Vec<u8>,
    }

    impl Read for Mem {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.inbound.read(buf)
        }
    }

    impl Write for Mem {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.outbound.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Reads and writes one byte at a time.
    struct Short<T>(T);

    impl<T: Read> Read for Short<T> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if buf.is_empty() {
                return Ok(0);
            }
            self.0.read(&mut buf[..1])
        }
    }

    impl<T: Write> Write for Short<T> {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if buf.is_empty() {
                return Ok(0);
            }
            self.0.write(&buf[..1])
        }

        fn flush(&mut self) -> std::io::Result<()> {
            self.0.flush()
        }
    }

    fn success_frame(call_id: u32, message: &[u8]) -> Vec<u8> {
        let header = RpcResponseHeaderProto {
            call_id,
            status: rpc_response_header_proto::RpcStatusProto::Success as i32,
            server_ipc_version_num: Some(9),
            exception_class_name: None,
            error_msg: None,
            error_detail: None,
            client_id: None,
            retry_count: None,
            state_id: None,
            router_federated_state: None,
        };
        let mut payload = Vec::new();
        header.encode_length_delimited(&mut payload).unwrap();
        write_delimited_bytes(&mut payload, message);
        let mut frame = Vec::new();
        write_frame(&mut frame, &payload).unwrap();
        frame
    }

    #[test]
    fn preamble_is_hrpc_v9_simple() {
        assert_eq!(connection_preamble(AuthMode::Simple), *b"hrpc\x09\x00\x00");
        assert_eq!(AuthMode::Simple.wire_byte(), 0);
    }

    #[test]
    fn connection_context_matches_a_hand_built_fixture() {
        let client_id = [0xab; CLIENT_ID_LEN];
        let frame = connection_context_frame("dn", "p", &client_id).unwrap();
        let header = RpcRequestHeaderProto {
            rpc_kind: Some(PROTOCOL_BUFFER),
            rpc_op: Some(FINAL_PACKET),
            call_id: CONNECTION_CONTEXT_CALL_ID,
            client_id: client_id.to_vec(),
            retry_count: Some(INVALID_RETRY_COUNT),
            trace_info: None,
            caller_context: None,
            state_id: None,
            router_federated_state: None,
            authorization_header: None,
        };
        let mut expected = Vec::new();
        header.encode_length_delimited(&mut expected).unwrap();
        // Field tags locked independently of the encoder's struct order.
        let header_bytes = header.encode_to_vec();
        assert_eq!(&header_bytes[..6], &[0x08, 0x02, 0x10, 0x00, 0x18, 0x05]);
        assert_eq!(header_bytes[6], 0x22);
        assert_eq!(header_bytes[7], 16);
        assert_eq!(&header_bytes[8..24], &[0xab; 16]);
        assert_eq!(&header_bytes[24..], &[0x28, 0x01]);
        IpcConnectionContextProto {
            user_info: Some(UserInformationProto {
                effective_user: Some("dn".into()),
                real_user: None,
            }),
            protocol: Some("p".into()),
        }
        .encode_length_delimited(&mut expected)
        .unwrap();
        assert_eq!(frame, expected);
        let context = IpcConnectionContextProto {
            user_info: Some(UserInformationProto {
                effective_user: Some("dn".into()),
                real_user: None,
            }),
            protocol: Some("p".into()),
        };
        let context_bytes = context.encode_to_vec();
        assert_eq!(
            context_bytes,
            [0x12, 0x04, 0x0a, 0x02, b'd', b'n', 0x1a, 0x01, b'p']
        );
    }

    #[test]
    fn call_roundtrip_survives_one_byte_reads() {
        let response = success_frame(0, b"\x08\x01");
        let stream = Short(Mem {
            inbound: std::io::Cursor::new(response),
            outbound: Vec::new(),
        });
        let mut client = RpcClient::handshake(stream, "hdfs", [7; 16], "proto.Name", 1).unwrap();
        let body = client.call("versionRequest", b"").unwrap();
        assert_eq!(body, b"\x08\x01");
        let mem = client.into_inner().0;
        assert_eq!(&mem.outbound[..7], b"hrpc\x09\x00\x00");
        let mut rest = &mem.outbound[7..];
        let context = take_frame(&mut rest);
        let call = take_frame(&mut rest);
        assert!(rest.is_empty());
        let (header_bytes, header_end) = split_delimited(call.as_slice()).unwrap();
        let header = RpcRequestHeaderProto::decode(header_bytes.as_slice()).unwrap();
        assert_eq!(header.call_id, 0);
        assert_eq!(header.client_id, vec![7; 16]);
        assert_eq!(header.retry_count, Some(0));
        let request_header =
            RequestHeaderProto::decode(split_delimited(&call[header_end..]).unwrap().0.as_slice())
                .unwrap();
        assert_eq!(request_header.method_name, "versionRequest");
        assert_eq!(request_header.client_protocol_version, 1);
        let (ctx_header_bytes, ctx_header_end) = split_delimited(context.as_slice()).unwrap();
        let ctx_header = RpcRequestHeaderProto::decode(ctx_header_bytes.as_slice()).unwrap();
        assert_eq!(ctx_header.call_id, CONNECTION_CONTEXT_CALL_ID);
        let ctx = IpcConnectionContextProto::decode(
            split_delimited(&context[ctx_header_end..])
                .unwrap()
                .0
                .as_slice(),
        )
        .unwrap();
        assert_eq!(
            ctx.user_info.unwrap().effective_user.as_deref(),
            Some("hdfs")
        );
        assert_eq!(ctx.protocol.as_deref(), Some("proto.Name"));
    }

    #[test]
    fn error_status_is_not_a_successful_body() {
        let header = RpcResponseHeaderProto {
            call_id: 0,
            status: rpc_response_header_proto::RpcStatusProto::Error as i32,
            server_ipc_version_num: None,
            exception_class_name: Some("java.io.IOException".into()),
            error_msg: Some("denied".into()),
            error_detail: Some(1),
            client_id: None,
            retry_count: None,
            state_id: None,
            router_federated_state: None,
        };
        let mut payload = Vec::new();
        header.encode_length_delimited(&mut payload).unwrap();
        let mut frame = Vec::new();
        write_frame(&mut frame, &payload).unwrap();
        let stream = Mem {
            inbound: std::io::Cursor::new(frame),
            outbound: Vec::new(),
        };
        let mut client = RpcClient::handshake(stream, "hdfs", [1; 16], "p", 1).unwrap();
        let err = client.call("sendHeartbeat", b"\x00").unwrap_err();
        let text = err.to_string();
        assert!(text.contains("denied"), "{text}");
        assert!(text.contains("IOException"), "{text}");
    }

    fn take_frame(input: &mut &[u8]) -> Vec<u8> {
        let len = u32::from_be_bytes(input[..4].try_into().unwrap()) as usize;
        let frame = input[4..4 + len].to_vec();
        *input = &input[4 + len..];
        frame
    }
}
