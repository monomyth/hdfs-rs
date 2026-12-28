//! HAServiceProtocol calls. Transitions use `REQUEST_BY_ZKFC` (enum value 2),
//! which is what Hadoop 3.5.0's ZKFC sends.

use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use hdfs_datanode::{RpcClient, CLIENT_ID_LEN};
use hdfs_proto::vendor::hadoop::common::{
    GetServiceStatusRequestProto, GetServiceStatusResponseProto, HaRequestSource,
    HaServiceStateProto, HaStateChangeRequestInfoProto, MonitorHealthRequestProto,
    TransitionToActiveRequestProto, TransitionToStandbyRequestProto,
};
use prost::Message;

use crate::ZkfcError;

pub const HA_PROTOCOL: &str = "org.apache.hadoop.ha.HAServiceProtocol";
pub const HA_PROTOCOL_VERSION: u64 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reported {
    Active,
    Standby,
    Observer,
    Other,
}

pub fn encode_transition(active: bool) -> Vec<u8> {
    let info = HaStateChangeRequestInfoProto {
        req_source: HaRequestSource::RequestByZkfc as i32,
    };
    if active {
        TransitionToActiveRequestProto { req_info: info }.encode_to_vec()
    } else {
        TransitionToStandbyRequestProto { req_info: info }.encode_to_vec()
    }
}

pub fn reported_state(bytes: &[u8]) -> Result<Reported, ZkfcError> {
    let response = GetServiceStatusResponseProto::decode(bytes)
        .map_err(|err| ZkfcError::msg(format!("ha status: {err}")))?;
    match HaServiceStateProto::try_from(response.state) {
        Ok(HaServiceStateProto::Active) => Ok(Reported::Active),
        Ok(HaServiceStateProto::Standby) => Ok(Reported::Standby),
        Ok(HaServiceStateProto::Observer) => Ok(Reported::Observer),
        _ => Ok(Reported::Other),
    }
}

pub struct RpcNn {
    address: String,
    user: String,
    timeout: Duration,
    client: Option<RpcClient<TcpStream>>,
    active: bool,
}

impl RpcNn {
    pub fn new(address: impl Into<String>, user: impl Into<String>, timeout: Duration) -> Self {
        Self {
            address: address.into(),
            user: user.into(),
            timeout,
            client: None,
            active: false,
        }
    }

    /// Hadoop 3.5.0 `HealthMonitor.doHealthChecks`: `getServiceStatus`, then
    /// `monitorHealth`. The reported HA state is recorded even when the health
    /// RPC later fails.
    pub fn probe(&mut self) -> crate::health::Probe {
        let status = match self.call(
            "getServiceStatus",
            &GetServiceStatusRequestProto {}.encode_to_vec(),
        ) {
            Ok(status) => status,
            Err(err) => {
                tracing::warn!(error = %err, "getServiceStatus failed");
                return crate::health::classify_ha_error(&err);
            }
        };
        let reported = match reported_state(&status) {
            Ok(reported) => reported,
            Err(err) => return crate::health::Probe::Unreachable(err.to_string()),
        };
        self.active = reported == Reported::Active;
        let request = MonitorHealthRequestProto {}.encode_to_vec();
        match self.call("monitorHealth", &request) {
            Ok(_) => crate::health::Probe::Healthy(reported),
            Err(err) => {
                tracing::warn!(error = %err, "monitorHealth failed");
                crate::health::classify_ha_error(&err)
            }
        }
    }

    pub fn transition(&mut self, active: bool) -> Result<(), ZkfcError> {
        // Fencing and the journal epoch can outlast the NameNode HA idle
        // timeout (30s). Health probes cache `self.client`; drop it so the
        // state change always uses a fresh TCP connection.
        self.client = None;
        let method = if active {
            "transitionToActive"
        } else {
            "transitionToStandby"
        };
        self.call(method, &encode_transition(active))?;
        self.active = active;
        Ok(())
    }

    #[must_use]
    pub fn is_active(&self) -> bool {
        self.active
    }

    /// Borrow the cached local NameNode TCP socket fd so the main loop can
    /// wake immediately on EOF/RST if the local NameNode crashes (`kill -9`).
    #[cfg(unix)]
    #[must_use]
    pub fn stream_fd(&self) -> Option<std::os::unix::io::BorrowedFd<'_>> {
        use std::os::unix::io::AsFd;
        self.client
            .as_ref()
            .map(|client| client.inner_stream().as_fd())
    }

    fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, ZkfcError> {
        let reused = self.client.is_some();
        if self.client.is_none() {
            self.client = Some(dial(&self.address, &self.user, self.timeout)?);
        }
        match self.client.as_mut().unwrap().call(method, request) {
            Ok(body) => Ok(body),
            Err(err) if reused && stale_connection(&err) => {
                // Hadoop 3.5.0 `Client.getConnection` drops a closed cached
                // connection and opens another. One retry is enough for an
                // idle socket the NameNode already closed.
                self.client = None;
                self.client = Some(dial(&self.address, &self.user, self.timeout)?);
                match self.client.as_mut().unwrap().call(method, request) {
                    Ok(body) => Ok(body),
                    Err(err) => {
                        self.client = None;
                        Err(rpc_error(err))
                    }
                }
            }
            Err(err) => {
                self.client = None;
                Err(rpc_error(err))
            }
        }
    }
}

fn rpc_error(err: hdfs_proto::HdfsError) -> ZkfcError {
    ZkfcError::msg(match err {
        hdfs_proto::HdfsError::Remote { class, message } => {
            format!("{class}: {message}")
        }
        other => other.to_string(),
    })
}

/// True when a cached RPC socket was closed by the peer. `HdfsError::from_io`
/// keeps the I/O text: Broken pipe, Connection reset, and the UnexpectedEof
/// message `failed to fill whole buffer`.
fn stale_connection(err: &hdfs_proto::HdfsError) -> bool {
    let hdfs_proto::HdfsError::Protocol(message) = err else {
        return false;
    };
    let text = message.to_ascii_lowercase();
    text.contains("broken pipe")
        || text.contains("connection reset")
        || text.contains("connection aborted")
        || text.contains("failed to fill whole buffer")
        || text.contains("unexpected eof")
}

pub fn dial(
    address: &str,
    user: &str,
    timeout: Duration,
) -> Result<RpcClient<TcpStream>, ZkfcError> {
    dial_protocol(address, user, timeout, HA_PROTOCOL, HA_PROTOCOL_VERSION)
}

pub fn dial_protocol(
    address: &str,
    user: &str,
    timeout: Duration,
    protocol: &str,
    version: u64,
) -> Result<RpcClient<TcpStream>, ZkfcError> {
    let socket = address
        .to_socket_addrs()
        .map_err(|err| ZkfcError::msg(format!("{address}: {err}")))?
        .next()
        .ok_or_else(|| ZkfcError::msg(format!("{address} did not resolve")))?;
    let stream = TcpStream::connect_timeout(&socket, timeout)
        .map_err(|err| ZkfcError::msg(format!("{address}: {err}")))?;
    stream
        .set_nodelay(true)
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
    let timeout = if timeout.is_zero() {
        Duration::from_secs(1)
    } else {
        timeout
    };
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
    RpcClient::handshake(stream, user, client_id(), protocol, version)
        .map_err(|err| ZkfcError::msg(err.to_string()))
}

pub(crate) fn client_id() -> [u8; CLIENT_ID_LEN] {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let mut id = nanos.to_le_bytes();
    let pid = std::process::id().to_le_bytes();
    id[12..16].copy_from_slice(&pid);
    id
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::thread;
    use std::time::Instant;

    use hdfs_proto::vendor::hadoop::common::{
        rpc_response_header_proto, GetServiceStatusResponseProto, MonitorHealthResponseProto,
        RequestHeaderProto, RpcRequestHeaderProto, RpcResponseHeaderProto,
        TransitionToActiveResponseProto,
    };

    const RPC_VERSION: u8 = 9;
    const PING_CALL_ID: i32 = -4;
    const CONNECTION_CONTEXT_CALL_ID: i32 = -3;

    #[test]
    fn transition_requests_are_from_the_zkfc() {
        let bytes = encode_transition(true);
        let message = TransitionToActiveRequestProto::decode(bytes.as_slice()).unwrap();
        assert_eq!(
            message.req_info.req_source,
            HaRequestSource::RequestByZkfc as i32
        );
        assert_eq!(HaRequestSource::RequestByZkfc as i32, 2);
        let standby = encode_transition(false);
        let message = TransitionToStandbyRequestProto::decode(standby.as_slice()).unwrap();
        assert_eq!(
            message.req_info.req_source,
            HaRequestSource::RequestByZkfc as i32
        );
    }

    /// The NameNode HA server closes an idle RPC socket after 30 seconds
    /// (`ha.rs` read timeout). Fencing can take longer than that, so the
    /// socket cached by `probe` is already gone when `transition(true)` runs.
    #[test]
    fn transition_to_active_succeeds_after_the_idle_rpc_connection_closes() {
        let server = IdleCloseHa::start();
        let mut nn = RpcNn::new(
            format!("127.0.0.1:{}", server.port),
            "hdfs",
            Duration::from_secs(2),
        );
        assert_eq!(nn.probe(), crate::health::Probe::Healthy(Reported::Standby));
        server.close_idle();
        nn.transition(true)
            .expect("transitionToActive after the idle RPC connection closed");
        assert!(nn.is_active());
        assert!(
            server.connections.load(Ordering::SeqCst) >= 2,
            "transition should open a new RPC connection"
        );
    }

    /// `getServiceStatus` and `monitorHealth` reuse the same cached socket.
    /// After the NameNode closes it, one reconnect lets the next probe succeed.
    #[test]
    fn probe_reconnects_once_after_the_idle_rpc_connection_closes() {
        let server = IdleCloseHa::start();
        let mut nn = RpcNn::new(
            format!("127.0.0.1:{}", server.port),
            "hdfs",
            Duration::from_secs(2),
        );
        assert_eq!(nn.probe(), crate::health::Probe::Healthy(Reported::Standby));
        server.close_idle();
        assert_eq!(nn.probe(), crate::health::Probe::Healthy(Reported::Standby));
        assert!(
            server.connections.load(Ordering::SeqCst) >= 2,
            "probe should open a new RPC connection"
        );
    }

    struct IdleCloseHa {
        port: u16,
        connections: Arc<AtomicUsize>,
        close_idle: Arc<AtomicBool>,
        idle_closed: Arc<AtomicBool>,
    }

    impl IdleCloseHa {
        fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let connections = Arc::new(AtomicUsize::new(0));
            let close_idle = Arc::new(AtomicBool::new(false));
            let idle_closed = Arc::new(AtomicBool::new(false));
            let connections_flag = Arc::clone(&connections);
            let close_flag = Arc::clone(&close_idle);
            let closed_flag = Arc::clone(&idle_closed);
            thread::spawn(move || {
                for incoming in listener.incoming() {
                    let Ok(stream) = incoming else {
                        continue;
                    };
                    connections_flag.fetch_add(1, Ordering::SeqCst);
                    let close_idle = Arc::clone(&close_flag);
                    let idle_closed = Arc::clone(&closed_flag);
                    thread::spawn(move || {
                        let _ = serve_ha(stream, &close_idle, &idle_closed);
                    });
                }
            });
            Self {
                port,
                connections,
                close_idle,
                idle_closed,
            }
        }

        fn close_idle(&self) {
            self.close_idle.store(true, Ordering::SeqCst);
            let deadline = Instant::now() + Duration::from_secs(2);
            while Instant::now() < deadline {
                if self.idle_closed.load(Ordering::SeqCst) {
                    // Leave later connections open so the reconnect can land.
                    self.close_idle.store(false, Ordering::SeqCst);
                    return;
                }
                thread::sleep(Duration::from_millis(5));
            }
            panic!("idle HA RPC connection did not close");
        }
    }

    fn serve_ha(
        mut stream: TcpStream,
        close_idle: &AtomicBool,
        idle_closed: &AtomicBool,
    ) -> Result<(), String> {
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(Duration::from_millis(20)));
        let mut preamble = [0u8; 7];
        stream
            .read_exact(&mut preamble)
            .map_err(|err| err.to_string())?;
        if &preamble[0..4] != b"hrpc" || preamble[4] != RPC_VERSION {
            return Err("ha rpc preamble is not hrpc version 9".into());
        }
        loop {
            if close_idle.load(Ordering::SeqCst) {
                idle_closed.store(true, Ordering::SeqCst);
                return Ok(());
            }
            let frame = match read_frame(&mut stream) {
                Ok(frame) => frame,
                Err(err)
                    if err.kind() == std::io::ErrorKind::TimedOut
                        || err.kind() == std::io::ErrorKind::WouldBlock =>
                {
                    continue;
                }
                Err(_) => return Ok(()),
            };
            handle_ha_frame(&mut stream, &frame)?;
        }
    }

    fn handle_ha_frame(stream: &mut TcpStream, frame: &[u8]) -> Result<(), String> {
        let (header_bytes, header_end) = split_delimited(frame)?;
        let header = RpcRequestHeaderProto::decode(header_bytes).map_err(|err| err.to_string())?;
        if header.call_id == PING_CALL_ID {
            return write_success(stream, header.call_id, &[]);
        }
        if header.call_id == CONNECTION_CONTEXT_CALL_ID || header.call_id < 0 {
            return Ok(());
        }
        let rest = frame.get(header_end..).unwrap_or_default();
        let (request_bytes, _) = split_delimited(rest)?;
        let request = RequestHeaderProto::decode(request_bytes).map_err(|err| err.to_string())?;
        let body = match request.method_name.as_str() {
            "getServiceStatus" => GetServiceStatusResponseProto {
                state: HaServiceStateProto::Standby as i32,
                ready_to_become_active: Some(true),
                not_ready_reason: None,
            }
            .encode_to_vec(),
            "monitorHealth" => MonitorHealthResponseProto {}.encode_to_vec(),
            "transitionToActive" => TransitionToActiveResponseProto {}.encode_to_vec(),
            other => return Err(format!("unexpected HA method {other}")),
        };
        write_success(stream, header.call_id, &body)
    }

    fn write_success(stream: &mut TcpStream, call_id: i32, body: &[u8]) -> Result<(), String> {
        let mut payload = Vec::new();
        RpcResponseHeaderProto {
            call_id: u32::try_from(call_id).unwrap_or(0),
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
        .map_err(|err| err.to_string())?;
        write_delimited(&mut payload, body);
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

    fn write_frame(stream: &mut TcpStream, bytes: &[u8]) -> Result<(), String> {
        let len = u32::try_from(bytes.len()).map_err(|_| "rpc frame is too large".to_string())?;
        stream
            .write_all(&len.to_be_bytes())
            .map_err(|err| err.to_string())?;
        stream.write_all(bytes).map_err(|err| err.to_string())?;
        stream.flush().map_err(|err| err.to_string())
    }

    fn read_frame(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf)?;
        let len = usize::try_from(u32::from_be_bytes(len_buf)).unwrap_or(usize::MAX);
        if len > 16 * 1024 * 1024 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "rpc frame is too large",
            ));
        }
        let mut buf = vec![0u8; len];
        stream.read_exact(&mut buf)?;
        Ok(buf)
    }

    fn split_delimited(data: &[u8]) -> Result<(&[u8], usize), String> {
        let mut value = 0usize;
        let mut consumed = 0usize;
        for (index, byte) in data.iter().enumerate().take(10) {
            value |= usize::from(byte & 0x7f) << (index * 7);
            consumed = index + 1;
            if byte & 0x80 == 0 {
                break;
            }
        }
        let end = consumed
            .checked_add(value)
            .filter(|end| *end <= data.len())
            .ok_or_else(|| "rpc message is truncated".to_string())?;
        Ok((&data[consumed..end], end))
    }
}
