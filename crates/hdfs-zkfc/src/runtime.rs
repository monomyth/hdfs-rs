//! Health loop. The local NameNode is asked to become active only by the
//! elector, and only after a fencing method has succeeded.

use std::cell::RefCell;
use std::rc::Rc;
use std::thread;
use std::time::Duration;

use crate::config::ZkfcConfig;
use crate::elector::{Elector, LocalNn};
use crate::fence::{HadoopFencer, PeerNn, ProcessRunner};
use crate::service::{dial, encode_transition, Reported, RpcNn};
use crate::zk::ZkSession;
use crate::ZkfcError;

struct Local {
    nn: Rc<RefCell<RpcNn>>,
}

impl LocalNn for Local {
    fn transition_to_active(&mut self) -> Result<(), ZkfcError> {
        self.nn.borrow_mut().transition(true)
    }

    fn transition_to_standby(&mut self) -> Result<(), ZkfcError> {
        self.nn.borrow_mut().transition(false)
    }

    fn is_active(&self) -> bool {
        self.nn.borrow().is_active()
    }
}

pub fn serve(config: &ZkfcConfig) -> Result<(), ZkfcError> {
    tracing::info!(
        nameservice = %config.nameservice,
        namenode = %config.namenode_id,
        quorum = %config.quorum,
        dir = %config.working_dir,
        "starting failover controller"
    );
    let session = ZkSession::connect(config)?;
    let nn = Rc::new(RefCell::new(RpcNn::new(
        config.rpc_address.clone(),
        config.user.clone(),
        config.health_timeout,
    )));
    let fencer = fencer(config);
    let mut elector = Elector::new(
        session,
        fencer,
        Local { nn: Rc::clone(&nn) },
        config.data.clone(),
    );
    loop {
        match nn.borrow_mut().health() {
            Ok(reported) => {
                let result = if !elector.in_election() || !elector.session_alive() {
                    elector.join()
                } else {
                    elector.poll()
                };
                if let Err(err) = result {
                    tracing::warn!(error = %err, "election step failed");
                }
                if reported == Reported::Active && !elector.holds_lock() {
                    tracing::warn!(
                        namenode = %config.namenode_id,
                        "local namenode is active without the election lock; standing down"
                    );
                    let _ = nn.borrow_mut().transition(false);
                }
                thread::sleep(config.check_interval);
            }
            Err(err) => {
                tracing::warn!(error = %err, "local namenode health check failed");
                if elector.in_election() {
                    elector.quit(true);
                }
                thread::sleep(config.retry_interval);
            }
        }
    }
}

fn fencer(config: &ZkfcConfig) -> HadoopFencer<ProcessRunner> {
    let user = config.user.clone();
    let timeout = config.graceful_timeout;
    HadoopFencer {
        methods: config.methods.clone(),
        runner: ProcessRunner,
        nameservice: config.nameservice.clone(),
        local_id: config.namenode_id.clone(),
        peers: config
            .peers
            .iter()
            .map(|peer| PeerNn {
                id: peer.id.clone(),
                host: peer.host.clone(),
                port: peer.port,
            })
            .collect(),
        graceful: Box::new(move |peer| {
            let address = format!("{}:{}", peer.host, peer.port);
            graceful_standby(&address, &user, timeout)
        }),
        ssh_timeout: config.ssh_timeout,
        ssh_user: config.ssh_user.clone(),
        ssh_keys: config.ssh_keys.clone(),
    }
}

fn graceful_standby(address: &str, user: &str, timeout: Duration) -> bool {
    let Ok(mut rpc) = dial(address, user, timeout) else {
        return false;
    };
    rpc.call("transitionToStandby", &encode_transition(false))
        .is_ok()
}
