use hdfs_proto::vendor::hadoop::common::{
    GetServiceStatusRequestProto, GetServiceStatusResponseProto, HaRequestSource,
    HaServiceStateProto, HaStateChangeRequestInfoProto, MonitorHealthRequestProto,
    MonitorHealthResponseProto, TransitionToActiveRequestProto, TransitionToActiveResponseProto,
    TransitionToStandbyRequestProto, TransitionToStandbyResponseProto,
};
use hdfs_proto::HdfsError;
use prost::Message;

use crate::rpc::{Peer, Rpc};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HaAction {
    ServiceState { id: Option<String> },
    CheckHealth { id: String },
    Transition { id: String, active: bool },
}

pub fn ha_text<R: Rpc>(peers: &mut [Peer<R>], action: &HaAction) -> Result<String, HdfsError> {
    if peers.is_empty() {
        return Err(HdfsError::InvalidArgument("no namenode address".into()));
    }
    match action {
        HaAction::ServiceState { id: None } => {
            let mut text = String::new();
            for peer in peers.iter_mut() {
                let state = service_state(peer)?;
                text.push_str(&format!("{} : {state}\n", peer.id));
            }
            Ok(text)
        }
        HaAction::ServiceState { id: Some(id) } => {
            let index = find(peers, id)?;
            let state = service_state(&mut peers[index])?;
            Ok(format!("{state}\n"))
        }
        HaAction::CheckHealth { id } => {
            let index = find(peers, id)?;
            let _: MonitorHealthResponseProto = call(
                &mut peers[index],
                "monitorHealth",
                &MonitorHealthRequestProto {},
            )?;
            Ok(String::new())
        }
        HaAction::Transition { id, active } => {
            let index = find(peers, id)?;
            let info = HaStateChangeRequestInfoProto {
                req_source: HaRequestSource::RequestByUser as i32,
            };
            if *active {
                let _: TransitionToActiveResponseProto = call(
                    &mut peers[index],
                    "transitionToActive",
                    &TransitionToActiveRequestProto { req_info: info },
                )?;
            } else {
                let _: TransitionToStandbyResponseProto = call(
                    &mut peers[index],
                    "transitionToStandby",
                    &TransitionToStandbyRequestProto { req_info: info },
                )?;
            }
            Ok(String::new())
        }
    }
}

fn service_state<R: Rpc>(peer: &mut Peer<R>) -> Result<&'static str, HdfsError> {
    let response: GetServiceStatusResponseProto =
        call(peer, "getServiceStatus", &GetServiceStatusRequestProto {})?;
    match HaServiceStateProto::try_from(response.state) {
        Ok(HaServiceStateProto::Active) => Ok("active"),
        Ok(HaServiceStateProto::Standby) => Ok("standby"),
        Ok(HaServiceStateProto::Observer) => Ok("observer"),
        Ok(HaServiceStateProto::Initializing) => Ok("initializing"),
        Err(_) => Err(HdfsError::Protocol(format!("ha state {}", response.state))),
    }
}

fn find<R>(peers: &[Peer<R>], id: &str) -> Result<usize, HdfsError> {
    peers
        .iter()
        .position(|peer| peer.id == id)
        .ok_or_else(|| HdfsError::InvalidArgument(format!("unknown namenode {id}")))
}

fn call<R: Rpc, M: Message + Default>(
    peer: &mut Peer<R>,
    method: &str,
    message: &impl Message,
) -> Result<M, HdfsError> {
    let body = peer.rpc.call(method, &message.encode_to_vec())?;
    M::decode(body.as_slice()).map_err(|err| HdfsError::Protocol(err.to_string()))
}
