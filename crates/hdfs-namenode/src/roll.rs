//! Ask the active NameNode to roll its edit log.
//!
//! `EditLogTailer.triggerActiveLogRoll` (`EditLogTailer.java` 431-447) submits
//! `NamenodeProtocol.rollEditLog` and waits `dfs.ha.tail-edits.rolledits.timeout`.
//! The call is tried across the other NameNodes, `dfs.ha.tail-edits.namenode-retries`
//! times (`EditLogTailer.java` 585-649). Each attempt uses
//! `dfs.ha.log-roll.rpc.timeout` (`EditLogTailer.java` 631-636).
//!
//! This is an RPC to the active NameNode. It does not send `newEpoch`,
//! `startLogSegment`, `journal`, or `finalizeLogSegment`.

use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

use hdfs_datanode::RpcClient;
use hdfs_proto::HdfsError;

/// `NamenodeProtocolPB` (`NamenodeProtocolPB.java` at the pin).
const PROTOCOL: &str = "org.apache.hadoop.hdfs.server.protocol.NamenodeProtocol";
const PROTOCOL_VERSION: u64 = 1;
const METHOD: &str = "rollEditLog";

/// `EditLogTailer.tooLongSinceLastLoad` and the txid guard
/// (`EditLogTailer.java` 405-407, 507-515).
///
/// A negative period disables rolls. The elapsed time must be strictly
/// greater than the period. `last_trigger` is `None` until a roll has
/// succeeded, which is Java's initial `lastRollTriggerTxId` of -1.
#[must_use]
pub fn should_trigger_roll(
    period_ms: i64,
    elapsed_ms: u64,
    last_trigger: Option<u64>,
    loaded: u64,
) -> bool {
    if period_ms < 0 {
        return false;
    }
    let period = u64::try_from(period_ms).unwrap_or(u64::MAX);
    if elapsed_ms <= period {
        return false;
    }
    match last_trigger {
        Some(txid) => txid < loaded,
        None => true,
    }
}

/// Roll the active's log. A failure is returned so the tail loop can log it
/// and keep running (`EditLogTailer.java` 438-445).
pub fn trigger_active_log_roll(
    targets: &[String],
    rpc_timeout: Duration,
    roll_timeout: Duration,
    retries: u32,
) -> Result<(), HdfsError> {
    if targets.is_empty() || retries == 0 {
        return Err(HdfsError::Protocol(
            "Cannot find any valid remote NN to service request!".into(),
        ));
    }
    let started = Instant::now();
    let mut last =
        HdfsError::Protocol("Cannot find any valid remote NN to service request!".into());
    for _ in 0..retries {
        for target in targets {
            if started.elapsed() >= roll_timeout {
                return Err(HdfsError::Protocol(format!(
                    "Unable to finish rolling edits in {} ms",
                    roll_timeout.as_millis()
                )));
            }
            match roll_one(target, rpc_timeout) {
                Ok(()) => return Ok(()),
                Err(err) => last = err,
            }
        }
    }
    Err(last)
}

fn roll_one(addr: &str, timeout: Duration) -> Result<(), HdfsError> {
    let sock = addr
        .to_socket_addrs()
        .map_err(|err| HdfsError::Protocol(format!("roll target {addr}: {err}")))?
        .next()
        .ok_or_else(|| HdfsError::Protocol(format!("roll target {addr} did not resolve")))?;
    let stream = TcpStream::connect_timeout(&sock, timeout)
        .map_err(|err| HdfsError::Protocol(format!("roll target {addr}: {err}")))?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|err| HdfsError::Protocol(format!("roll target {addr}: {err}")))?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(|err| HdfsError::Protocol(format!("roll target {addr}: {err}")))?;
    let mut client = RpcClient::handshake(
        stream,
        &login_user(),
        [0; hdfs_datanode::CLIENT_ID_LEN],
        PROTOCOL,
        PROTOCOL_VERSION,
    )?;
    let _body = client.call(METHOD, &[])?;
    Ok(())
}

fn login_user() -> String {
    if let Ok(user) = std::env::var("HADOOP_USER_NAME") {
        if !user.is_empty() {
            return user;
        }
    }
    // The NameNode unit runs as `hdfs`. Prefer the process account so a
    // missing `USER` still sends the superuser Java `rollEditLog` checks.
    if let Ok(output) = std::process::Command::new("id").arg("-un").output() {
        if output.status.success() {
            let name = String::from_utf8_lossy(&output.stdout).trim().to_string();
            if !name.is_empty() {
                return name;
            }
        }
    }
    std::env::var("USER")
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "hdfs".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hdfs_proto::vendor::hadoop::common::{rpc_response_header_proto, RpcResponseHeaderProto};
    use prost::Message;
    use std::io::Write;
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};
    use std::thread;

    #[test]
    fn roll_decision_matches_the_tailer_guard() {
        assert!(!should_trigger_roll(-1_000, 10_000, None, 5));
        assert!(!should_trigger_roll(120_000, 120_000, None, 5));
        assert!(should_trigger_roll(120_000, 120_001, None, 0));
        assert!(!should_trigger_roll(120_000, 120_001, Some(5), 5));
        assert!(should_trigger_roll(120_000, 120_001, Some(4), 5));
        assert!(should_trigger_roll(0, 1, None, 0));
    }

    #[test]
    fn a_refused_roll_is_an_error() {
        let err = trigger_active_log_roll(
            &["127.0.0.1:1".into()],
            Duration::from_millis(200),
            Duration::from_secs(1),
            1,
        )
        .unwrap_err();
        let text = err.to_string();
        assert!(text.contains("127.0.0.1:1"), "{text}");
    }

    #[test]
    fn zero_retries_does_not_call() {
        let err = trigger_active_log_roll(
            &["127.0.0.1:1".into()],
            Duration::from_secs(30),
            Duration::from_secs(30),
            0,
        )
        .unwrap_err();
        assert!(err.to_string().contains("valid remote NN"), "{err}");
    }

    #[test]
    fn roll_edit_log_is_the_only_rpc() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&captured);
        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let _ = sock.set_read_timeout(Some(Duration::from_secs(2)));
            let mut got = Vec::new();
            read_n(&mut sock, &mut got, 7);
            let context = read_frame(&mut sock);
            got.extend_from_slice(&context);
            let call = read_frame(&mut sock);
            got.extend_from_slice(&call);
            seen.lock().unwrap().extend_from_slice(&got);
            let frame = success_frame(0);
            sock.write_all(&frame).unwrap();
            sock.flush().unwrap();
        });
        trigger_active_log_roll(
            &[format!("127.0.0.1:{port}")],
            Duration::from_secs(2),
            Duration::from_secs(2),
            3,
        )
        .unwrap();
        server.join().unwrap();
        let bytes = captured.lock().unwrap().clone();
        let text = String::from_utf8_lossy(&bytes);
        assert!(text.contains("rollEditLog"), "{text}");
        assert!(text.contains(PROTOCOL), "{text}");
        for method in [
            "newEpoch",
            "startLogSegment",
            "finalizeLogSegment",
            "journal",
        ] {
            assert!(
                !text.contains(method),
                "roll request contained {method}: {text}"
            );
        }
    }

    fn read_n(sock: &mut TcpStream, into: &mut Vec<u8>, n: usize) {
        let mut buf = vec![0u8; n];
        std::io::Read::read_exact(sock, &mut buf).unwrap();
        into.extend_from_slice(&buf);
    }

    fn read_frame(sock: &mut TcpStream) -> Vec<u8> {
        let mut len_buf = [0u8; 4];
        std::io::Read::read_exact(sock, &mut len_buf).unwrap();
        let len = usize::try_from(u32::from_be_bytes(len_buf)).unwrap();
        let mut body = vec![0u8; len];
        std::io::Read::read_exact(sock, &mut body).unwrap();
        body
    }

    fn success_frame(call_id: u32) -> Vec<u8> {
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
        payload.push(0);
        let mut frame = (u32::try_from(payload.len()).unwrap())
            .to_be_bytes()
            .to_vec();
        frame.extend(payload);
        frame
    }
}
