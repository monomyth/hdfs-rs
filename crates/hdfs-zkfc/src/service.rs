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

    fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, ZkfcError> {
        if self.client.is_none() {
            self.client = Some(dial(&self.address, &self.user, self.timeout)?);
        }
        match self.client.as_mut().unwrap().call(method, request) {
            Ok(body) => Ok(body),
            Err(err) => {
                self.client = None;
                Err(ZkfcError::msg(match err {
                    hdfs_proto::HdfsError::Remote { class, message } => {
                        format!("{class}: {message}")
                    }
                    other => other.to_string(),
                }))
            }
        }
    }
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
}
