//! Hadoop 3.5.0 `ZKFCProtocol` (`org.apache.hadoop.ha.ZKFCProtocol`, version 1).
//!
//! `haadmin -failover` and the peer controller call `gracefulFailover` and
//! `cedeActive` on `dfs.ha.zkfc.port`. The protobuf messages are the ones in
//! `ZKFCProtocol.proto` on tag `rel/release-3.5.0`.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use hdfs_proto::vendor::hadoop::common::{
    rpc_response_header_proto, RequestHeaderProto, RpcRequestHeaderProto, RpcResponseHeaderProto,
};
use prost::Message;

use crate::service::dial_protocol;
use crate::ZkfcError;

pub const ZKFC_PROTOCOL: &str = "org.apache.hadoop.ha.ZKFCProtocol";
pub const ZKFC_PROTOCOL_VERSION: u64 = 1;

const RPC_VERSION: u8 = 9;
const PING_CALL_ID: i32 = -4;
const CONNECTION_CONTEXT_CALL_ID: i32 = -3;

/// One RPC the controller must run on its own thread.
pub enum ZkfcCall {
    CedeActive {
        millis: u32,
        reply: Sender<Result<(), String>>,
    },
    GracefulFailover {
        reply: Sender<Result<(), String>>,
    },
}

pub struct ZkfcRpc {
    rx: Receiver<ZkfcCall>,
}

impl ZkfcRpc {
    /// Bind `dfs.ha.zkfc.port` and serve until the process exits.
    pub fn start(bind: &str, port: u16) -> Result<Self, ZkfcError> {
        let listener = TcpListener::bind((bind, port))
            .map_err(|err| ZkfcError::msg(format!("zkfc rpc bind {bind}:{port}: {err}")))?;
        let bound = listener
            .local_addr()
            .map_err(|err| ZkfcError::msg(err.to_string()))?;
        tracing::info!(%bound, "ZKFC RPC listening");
        let (tx, rx) = mpsc::channel();
        thread::Builder::new()
            .name("zkfc-rpc".into())
            .spawn(move || accept_loop(listener, tx))
            .map_err(|err| ZkfcError::msg(err.to_string()))?;
        Ok(Self { rx })
    }

    pub fn try_recv(&self) -> Option<ZkfcCall> {
        self.rx.try_recv().ok()
    }
}

fn accept_loop(listener: TcpListener, tx: Sender<ZkfcCall>) {
    let tx = Arc::new(Mutex::new(tx));
    for incoming in listener.incoming() {
        let Ok(stream) = incoming else {
            continue;
        };
        let tx = Arc::clone(&tx);
        let _ = thread::Builder::new()
            .name("zkfc-rpc-conn".into())
            .spawn(move || {
                let _ = serve_connection(stream, &tx);
            });
    }
}

fn serve_connection(mut stream: TcpStream, tx: &Mutex<Sender<ZkfcCall>>) -> Result<(), ZkfcError> {
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(120)));
    let mut preamble = [0u8; 7];
    stream
        .read_exact(&mut preamble)
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
    if &preamble[0..4] != b"hrpc" || preamble[4] != RPC_VERSION {
        return Err(ZkfcError::msg("zkfc rpc preamble is not hrpc version 9"));
    }
    loop {
        let frame = match read_frame(&mut stream) {
            Ok(frame) => frame,
            Err(_) => return Ok(()),
        };
        handle_frame(&mut stream, &frame, tx)?;
    }
}

fn handle_frame(
    stream: &mut impl Write,
    frame: &[u8],
    tx: &Mutex<Sender<ZkfcCall>>,
) -> Result<(), ZkfcError> {
    let (header_bytes, header_end) = split_delimited(frame)?;
    let header = RpcRequestHeaderProto::decode(header_bytes)
        .map_err(|err| ZkfcError::msg(format!("RPC request header: {err}")))?;
    if header.call_id == PING_CALL_ID {
        return write_success(stream, header.call_id, &[]);
    }
    if header.call_id == CONNECTION_CONTEXT_CALL_ID {
        return Ok(());
    }
    if header.call_id < 0 {
        return Ok(());
    }
    let rest = frame.get(header_end..).unwrap_or_default();
    let (request_bytes, request_end) = split_delimited(rest)?;
    let request = RequestHeaderProto::decode(request_bytes)
        .map_err(|err| ZkfcError::msg(format!("RPC request: {err}")))?;
    let body = take_delimited(rest.get(request_end..).unwrap_or_default()).unwrap_or_default();
    match dispatch(&request.method_name, &body, tx) {
        Ok(bytes) => write_success(stream, header.call_id, &bytes),
        Err(err) => write_failure(
            stream,
            header.call_id,
            Some("org.apache.hadoop.ha.ServiceFailedException".into()),
            &err,
        ),
    }
}

fn dispatch(method: &str, body: &[u8], tx: &Mutex<Sender<ZkfcCall>>) -> Result<Vec<u8>, String> {
    match method {
        "cedeActive" => {
            let millis = decode_cede_millis(body)?;
            let (reply, wait) = mpsc::channel();
            tx.lock()
                .unwrap_or_else(|err| err.into_inner())
                .send(ZkfcCall::CedeActive { millis, reply })
                .map_err(|_| "zkfc is stopping".to_string())?;
            wait.recv()
                .map_err(|_| "zkfc did not answer cedeActive".to_string())??;
            Ok(Vec::new())
        }
        "gracefulFailover" => {
            let (reply, wait) = mpsc::channel();
            tx.lock()
                .unwrap_or_else(|err| err.into_inner())
                .send(ZkfcCall::GracefulFailover { reply })
                .map_err(|_| "zkfc is stopping".to_string())?;
            wait.recv()
                .map_err(|_| "zkfc did not answer gracefulFailover".to_string())??;
            Ok(Vec::new())
        }
        other => Err(format!("unknown ZKFC method {other}")),
    }
}

pub fn cede_active(
    address: &str,
    user: &str,
    timeout: Duration,
    millis: u32,
) -> Result<(), ZkfcError> {
    let mut rpc = dial_protocol(address, user, timeout, ZKFC_PROTOCOL, ZKFC_PROTOCOL_VERSION)?;
    rpc.call("cedeActive", &encode_cede_millis(millis))
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
    Ok(())
}

pub fn encode_cede_millis(millis: u32) -> Vec<u8> {
    let mut out = Vec::new();
    write_varint_field(&mut out, 1, u64::from(millis));
    out
}

pub fn decode_cede_millis(bytes: &[u8]) -> Result<u32, String> {
    let mut rest = bytes;
    let mut millis = None;
    while !rest.is_empty() {
        let (key, next) = read_varint(rest).map_err(|err| err.to_string())?;
        rest = next;
        let field = key >> 3;
        let wire = key & 0x7;
        if field == 1 && wire == 0 {
            let (value, next) = read_varint(rest).map_err(|err| err.to_string())?;
            millis = Some(u32::try_from(value).unwrap_or(u32::MAX));
            rest = next;
        } else {
            return Err("cedeActive request is not CedeActiveRequestProto".into());
        }
    }
    millis.ok_or_else(|| "cedeActive request has no millisToCede".into())
}

fn write_varint_field(out: &mut Vec<u8>, field: u32, value: u64) {
    write_varint(out, u64::from(field << 3));
    write_varint(out, value);
}

fn write_varint(out: &mut Vec<u8>, mut value: u64) {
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
}

fn read_varint(data: &[u8]) -> Result<(u64, &[u8]), ZkfcError> {
    let mut value = 0u64;
    for (index, byte) in data.iter().enumerate().take(10) {
        value |= u64::from(byte & 0x7f) << (index * 7);
        if byte & 0x80 == 0 {
            return Ok((value, &data[index + 1..]));
        }
    }
    Err(ZkfcError::msg("varint is truncated"))
}

fn write_success(stream: &mut impl Write, call_id: i32, body: &[u8]) -> Result<(), ZkfcError> {
    write_rpc(
        stream,
        call_id,
        rpc_response_header_proto::RpcStatusProto::Success as i32,
        None,
        None,
        body,
    )
}

fn write_failure(
    stream: &mut impl Write,
    call_id: i32,
    class_name: Option<String>,
    message: &str,
) -> Result<(), ZkfcError> {
    write_rpc(
        stream,
        call_id,
        rpc_response_header_proto::RpcStatusProto::Error as i32,
        class_name,
        Some(message.to_string()),
        &[],
    )
}

fn write_rpc(
    stream: &mut impl Write,
    call_id: i32,
    status: i32,
    class_name: Option<String>,
    error_msg: Option<String>,
    body: &[u8],
) -> Result<(), ZkfcError> {
    let mut payload = Vec::new();
    RpcResponseHeaderProto {
        call_id: u32::try_from(call_id).unwrap_or(0),
        status,
        server_ipc_version_num: Some(u32::from(RPC_VERSION)),
        exception_class_name: class_name,
        error_msg,
        error_detail: None,
        client_id: None,
        retry_count: None,
        state_id: None,
        router_federated_state: None,
    }
    .encode_length_delimited(&mut payload)
    .map_err(|err| ZkfcError::msg(err.to_string()))?;
    if status == rpc_response_header_proto::RpcStatusProto::Success as i32 {
        write_delimited(&mut payload, body);
    }
    write_frame(stream, &payload)
}

fn write_delimited(out: &mut Vec<u8>, bytes: &[u8]) {
    let mut value = bytes.len();
    loop {
        let mut byte = u8::try_from(value & 0x7f).unwrap_or(0x7f);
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

fn write_frame(stream: &mut impl Write, bytes: &[u8]) -> Result<(), ZkfcError> {
    let len = u32::try_from(bytes.len()).map_err(|_| ZkfcError::msg("rpc frame is too large"))?;
    stream
        .write_all(&len.to_be_bytes())
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
    stream
        .write_all(bytes)
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
    stream
        .flush()
        .map_err(|err| ZkfcError::msg(err.to_string()))
}

fn read_frame(stream: &mut impl Read) -> Result<Vec<u8>, ZkfcError> {
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
    let len = usize::try_from(u32::from_be_bytes(len_buf)).unwrap_or(usize::MAX);
    if len > 16 * 1024 * 1024 {
        return Err(ZkfcError::msg("rpc frame is too large"));
    }
    let mut buf = vec![0u8; len];
    stream
        .read_exact(&mut buf)
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
    Ok(buf)
}

fn split_delimited(data: &[u8]) -> Result<(&[u8], usize), ZkfcError> {
    let (len, header) = {
        let mut value = 0usize;
        let mut consumed = 0usize;
        for (index, byte) in data.iter().enumerate().take(10) {
            value |= usize::from(byte & 0x7f) << (index * 7);
            consumed = index + 1;
            if byte & 0x80 == 0 {
                break;
            }
        }
        (value, consumed)
    };
    let end = header
        .checked_add(len)
        .filter(|end| *end <= data.len())
        .ok_or_else(|| ZkfcError::msg("rpc message is truncated"))?;
    Ok((&data[header..end], end))
}

fn take_delimited(data: &[u8]) -> Result<Vec<u8>, ZkfcError> {
    if data.is_empty() {
        return Ok(Vec::new());
    }
    let (bytes, _) = split_delimited(data)?;
    Ok(bytes.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cede_active_request_roundtrips_millis() {
        let bytes = encode_cede_millis(5000);
        assert_eq!(decode_cede_millis(&bytes).unwrap(), 5000);
        let resign = encode_cede_millis(u32::MAX); // cedeActive(-1) arrives as unsigned
        assert_eq!(decode_cede_millis(&resign).unwrap(), u32::MAX);
    }
}
