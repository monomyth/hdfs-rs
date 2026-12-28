use hdfs_proto::vendor::hadoop::common::{
    GetServiceStatusRequestProto, GetServiceStatusResponseProto, HaRequestSource,
    HaServiceStateProto, HaStateChangeRequestInfoProto, MonitorHealthRequestProto,
    MonitorHealthResponseProto, TransitionToActiveRequestProto, TransitionToActiveResponseProto,
    TransitionToObserverRequestProto, TransitionToObserverResponseProto,
    TransitionToStandbyRequestProto, TransitionToStandbyResponseProto,
};
use hdfs_proto::HdfsError;
use prost::Message;

use crate::rpc::{Peer, Rpc};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HaAction {
    ServiceState {
        id: Option<String>,
    },
    CheckHealth {
        id: String,
    },
    Transition {
        id: String,
        active: bool,
        observer: bool,
        force: bool,
    },
    Failover {
        from: String,
        to: String,
        force_fence: bool,
        force_active: bool,
    },
    Help,
}

pub fn ha_text<R: Rpc>(peers: &mut [Peer<R>], action: &HaAction) -> Result<String, HdfsError> {
    if matches!(action, HaAction::Help) {
        return Ok(
            "usage: hdfs haadmin [-ns <nameserviceId>] -getServiceState <id> | -getAllServiceState | -checkHealth <id> | -transitionToActive [--forceactive] [--forcemanual] <id> | -transitionToStandby [--forcemanual] <id> | -transitionToObserver [--forcemanual] <id> | -failover [--forcefence] [--forceactive] <from> <to>\n"
                .into(),
        );
    }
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
        HaAction::Transition {
            id,
            active,
            observer,
            force,
        } => {
            if *active && !force {
                let mut blocker = None;
                for peer in peers.iter_mut() {
                    if &peer.id == id {
                        continue;
                    }
                    if service_state(peer)? == "active" {
                        blocker = Some(peer.id.clone());
                        break;
                    }
                }
                if let Some(other) = blocker {
                    return Err(HdfsError::InvalidArgument(format!(
                        "{other} is already active; pass -forceactive to activate {id}"
                    )));
                }
            }
            let index = find(peers, id)?;
            let info = HaStateChangeRequestInfoProto {
                req_source: HaRequestSource::RequestByUser as i32,
            };
            if *observer {
                let _: TransitionToObserverResponseProto = call(
                    &mut peers[index],
                    "transitionToObserver",
                    &TransitionToObserverRequestProto { req_info: info },
                )?;
            } else if *active {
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
        HaAction::Failover {
            from,
            to,
            force_fence,
            force_active,
        } => {
            if from == to {
                return Err(HdfsError::InvalidArgument(format!(
                    "cannot failover {from} to itself"
                )));
            }
            let from_idx = find(peers, from)?;
            let to_idx = find(peers, to)?;
            if !force_active {
                let _: MonitorHealthResponseProto = call(
                    &mut peers[to_idx],
                    "monitorHealth",
                    &MonitorHealthRequestProto {},
                )?;
            }
            let info = HaStateChangeRequestInfoProto {
                req_source: HaRequestSource::RequestByUser as i32,
            };
            let standby: Result<TransitionToStandbyResponseProto, HdfsError> = call(
                &mut peers[from_idx],
                "transitionToStandby",
                &TransitionToStandbyRequestProto { req_info: info },
            );
            if let Err(err) = standby {
                if !*force_fence {
                    return Err(err);
                }
            }
            let activate: Result<TransitionToActiveResponseProto, HdfsError> = call(
                &mut peers[to_idx],
                "transitionToActive",
                &TransitionToActiveRequestProto { req_info: info },
            );
            if let Err(err) = activate {
                let _: Result<TransitionToActiveResponseProto, HdfsError> = call(
                    &mut peers[from_idx],
                    "transitionToActive",
                    &TransitionToActiveRequestProto { req_info: info },
                );
                return Err(err);
            }
            Ok(format!("Failover from {from} to {to} successful\n"))
        }
        HaAction::Help => unreachable!("help is handled before peer checks"),
    }
}

/// Request a graceful failover to `to` via its ZKFC (`ZKFCProtocol.gracefulFailover`).
pub fn zkfc_graceful_failover<R: Rpc>(zkfc: &mut R, to: &str) -> Result<String, HdfsError> {
    let _ = zkfc.call("gracefulFailover", &[])?;
    Ok(format!("Failover to {to} successful\n"))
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

#[cfg(test)]
mod failover_tests {
    use super::*;

    struct MockHa {
        calls: Vec<String>,
        fail_activate: bool,
    }

    impl Rpc for MockHa {
        fn call(&mut self, method: &str, _request: &[u8]) -> Result<Vec<u8>, HdfsError> {
            self.calls.push(method.to_string());
            if method == "transitionToActive" && self.fail_activate {
                return Err(HdfsError::Protocol("activate failed".into()));
            }
            Ok(Vec::new())
        }
    }

    #[test]
    fn manual_failover_checks_health_and_transitions_both_peers() {
        let mut peers = vec![
            Peer {
                id: "nn1".into(),
                nameservice: "ns".into(),
                rpc: MockHa {
                    calls: Vec::new(),
                    fail_activate: false,
                },
            },
            Peer {
                id: "nn2".into(),
                nameservice: "ns".into(),
                rpc: MockHa {
                    calls: Vec::new(),
                    fail_activate: false,
                },
            },
        ];
        let out = ha_text(
            &mut peers,
            &HaAction::Failover {
                from: "nn1".into(),
                to: "nn2".into(),
                force_fence: false,
                force_active: false,
            },
        )
        .unwrap();
        assert_eq!(out, "Failover from nn1 to nn2 successful\n");
        assert_eq!(peers[0].rpc.calls, vec!["transitionToStandby"]);
        assert_eq!(
            peers[1].rpc.calls,
            vec!["monitorHealth", "transitionToActive"]
        );
    }

    #[test]
    fn manual_failover_rolls_back_source_if_target_activation_fails() {
        let mut peers = vec![
            Peer {
                id: "nn1".into(),
                nameservice: "ns".into(),
                rpc: MockHa {
                    calls: Vec::new(),
                    fail_activate: false,
                },
            },
            Peer {
                id: "nn2".into(),
                nameservice: "ns".into(),
                rpc: MockHa {
                    calls: Vec::new(),
                    fail_activate: true,
                },
            },
        ];
        let err = ha_text(
            &mut peers,
            &HaAction::Failover {
                from: "nn1".into(),
                to: "nn2".into(),
                force_fence: false,
                force_active: true,
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("activate failed"), "{err}");
        assert_eq!(
            peers[0].rpc.calls,
            vec!["transitionToStandby", "transitionToActive"]
        );
        assert_eq!(peers[1].rpc.calls, vec!["transitionToActive"]);
    }

    #[test]
    fn forcefence_activates_the_target_when_standby_transition_fails() {
        struct FenceMock {
            calls: Vec<String>,
            fail_standby: bool,
        }
        impl Rpc for FenceMock {
            fn call(&mut self, method: &str, _request: &[u8]) -> Result<Vec<u8>, HdfsError> {
                self.calls.push(method.to_string());
                if method == "transitionToStandby" && self.fail_standby {
                    return Err(HdfsError::Protocol("standby failed".into()));
                }
                Ok(Vec::new())
            }
        }
        let mut peers = vec![
            Peer {
                id: "nn1".into(),
                nameservice: "ns".into(),
                rpc: FenceMock {
                    calls: Vec::new(),
                    fail_standby: true,
                },
            },
            Peer {
                id: "nn2".into(),
                nameservice: "ns".into(),
                rpc: FenceMock {
                    calls: Vec::new(),
                    fail_standby: false,
                },
            },
        ];
        let err = ha_text(
            &mut peers,
            &HaAction::Failover {
                from: "nn1".into(),
                to: "nn2".into(),
                force_fence: false,
                force_active: true,
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("standby failed"), "{err}");

        peers[0].rpc.calls.clear();
        peers[1].rpc.calls.clear();
        let out = ha_text(
            &mut peers,
            &HaAction::Failover {
                from: "nn1".into(),
                to: "nn2".into(),
                force_fence: true,
                force_active: true,
            },
        )
        .unwrap();
        assert_eq!(out, "Failover from nn1 to nn2 successful\n");
        assert_eq!(peers[0].rpc.calls, vec!["transitionToStandby"]);
        assert_eq!(peers[1].rpc.calls, vec!["transitionToActive"]);
    }

    #[test]
    fn zkfc_graceful_failover_calls_zkfc_protocol_method() {
        let mut mock = MockHa {
            calls: Vec::new(),
            fail_activate: false,
        };
        let out = zkfc_graceful_failover(&mut mock, "nn2").unwrap();
        assert_eq!(out, "Failover to nn2 successful\n");
        assert_eq!(mock.calls, vec!["gracefulFailover"]);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use prost::Message;

    use super::*;
    use crate::rpc::Seq;

    fn peer(state: HaServiceStateProto, log: Arc<Mutex<Vec<String>>>) -> Seq {
        Seq::new(move |method, _| {
            log.lock().unwrap().push(method.to_string());
            match method {
                "getServiceStatus" => Ok(GetServiceStatusResponseProto {
                    state: state as i32,
                    ready_to_become_active: None,
                    not_ready_reason: None,
                }
                .encode_to_vec()),
                "transitionToActive" => Ok(TransitionToActiveResponseProto {}.encode_to_vec()),
                other => Err(HdfsError::Protocol(other.into())),
            }
        })
    }

    #[test]
    fn transition_to_active_stops_when_another_namenode_is_active() {
        let nn1_calls = Arc::new(Mutex::new(Vec::new()));
        let nn2_calls = Arc::new(Mutex::new(Vec::new()));
        let mut nn1 = peer(HaServiceStateProto::Active, Arc::clone(&nn1_calls));
        let mut nn2 = peer(HaServiceStateProto::Standby, Arc::clone(&nn2_calls));
        let err = ha_text(
            &mut [
                Peer {
                    id: "nn1".into(),
                    nameservice: String::new(),
                    rpc: &mut nn1,
                },
                Peer {
                    id: "nn2".into(),
                    nameservice: String::new(),
                    rpc: &mut nn2,
                },
            ],
            &HaAction::Transition {
                id: "nn2".into(),
                active: true,
                observer: false,
                force: false,
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("already active"), "{err}");
        assert_eq!(nn1_calls.lock().unwrap().as_slice(), ["getServiceStatus"]);
        assert!(nn2_calls.lock().unwrap().is_empty());
    }

    #[test]
    fn forceactive_transitions_while_another_namenode_is_active() {
        let nn2_calls = Arc::new(Mutex::new(Vec::new()));
        let mut nn1 = peer(
            HaServiceStateProto::Active,
            Arc::new(Mutex::new(Vec::new())),
        );
        let mut nn2 = peer(HaServiceStateProto::Standby, Arc::clone(&nn2_calls));
        ha_text(
            &mut [
                Peer {
                    id: "nn1".into(),
                    nameservice: String::new(),
                    rpc: &mut nn1,
                },
                Peer {
                    id: "nn2".into(),
                    nameservice: String::new(),
                    rpc: &mut nn2,
                },
            ],
            &HaAction::Transition {
                id: "nn2".into(),
                active: true,
                observer: false,
                force: true,
            },
        )
        .unwrap();
        assert_eq!(nn2_calls.lock().unwrap().as_slice(), ["transitionToActive"]);
    }
}
