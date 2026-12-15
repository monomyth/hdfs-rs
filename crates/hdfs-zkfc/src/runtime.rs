//! Health loop. The local NameNode is asked to become active only by the
//! elector, and only after a fencing method has succeeded.

use std::cell::RefCell;
use std::rc::Rc;
use std::thread;
use std::time::Duration;

use crate::config::ZkfcConfig;
use crate::coordination::Coordination;
use crate::elector::{Elector, Fencer, LocalNn};
use crate::fence::{HadoopFencer, PeerNn, ProcessRunner};
use crate::service::{dial, encode_transition, Reported, RpcNn};
use crate::zk::ZkSession;
use crate::ZkfcError;

pub(crate) trait NnOps {
    fn health(&mut self) -> Result<Reported, ZkfcError>;
    fn transition(&mut self, active: bool) -> Result<(), ZkfcError>;
    fn is_active(&self) -> bool;
}

impl NnOps for RpcNn {
    fn health(&mut self) -> Result<Reported, ZkfcError> {
        RpcNn::health(self)
    }

    fn transition(&mut self, active: bool) -> Result<(), ZkfcError> {
        RpcNn::transition(self, active)
    }

    fn is_active(&self) -> bool {
        RpcNn::is_active(self)
    }
}

pub(crate) struct Local<N> {
    nn: Rc<RefCell<N>>,
}

impl<N: NnOps> LocalNn for Local<N> {
    fn transition_to_active(
        &mut self,
        session_generation: &dyn Fn() -> u32,
        session_alive: &dyn Fn() -> bool,
    ) -> Result<(), ZkfcError> {
        let nn = Rc::clone(&self.nn);
        crate::elector::send_transition_to_active(
            session_generation,
            session_alive,
            || nn.borrow_mut().transition(true),
            &mut || nn.borrow_mut().transition(false),
            &mut || nn.borrow().is_active(),
        )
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
    for peer in &config.peers {
        if peer.id == config.namenode_id {
            continue;
        }
        let methods = peer
            .methods
            .iter()
            .map(crate::fence::FenceMethod::describe)
            .collect::<Vec<_>>()
            .join(", ");
        tracing::info!(
            namenode = %peer.id,
            fencing_methods = %methods,
            "configured fencing methods"
        );
    }
    let version = crate::epoch::read_name_version(&config.name_dirs)?;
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
    elector.set_promotion_token_path(config.promotion_token_path.clone());
    let streams = config.shared_edits.clone();
    let nameservice = config.nameservice.clone();
    let user = config.user.clone();
    let timeout = config.health_timeout;
    elector.set_epoch_fence(move || {
        crate::epoch::fence_streams(&streams, &nameservice, &version, &user, timeout)
    });
    loop {
        let pause = match drive(&nn, &mut elector) {
            Drive::Healthy => config.check_interval,
            Drive::Unhealthy => config.retry_interval,
        };
        thread::sleep(pause);
    }
}

pub(crate) enum Drive {
    Healthy,
    Unhealthy,
}

/// One health sample and at most one election step.
///
/// The health borrow ends before `join` or `poll`. Those call back into
/// `Local`, which needs the same `RefCell`.
pub(crate) fn drive<C, F, N>(nn: &Rc<RefCell<N>>, elector: &mut Elector<C, F, Local<N>>) -> Drive
where
    C: Coordination,
    F: Fencer,
    N: NnOps,
{
    let health = nn.borrow_mut().health();
    match health {
        Ok(Reported::Observer) => {
            tracing::info!("local namenode is an observer; leaving the election");
            if elector.in_election() {
                elector.quit(true);
            }
            Drive::Healthy
        }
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
                tracing::warn!("local namenode is active without the election lock; standing down");
                let _ = nn.borrow_mut().transition(false);
            }
            Drive::Healthy
        }
        Err(err) => {
            tracing::warn!(error = %err, "local namenode health check failed");
            if elector.in_election() {
                elector.quit(true);
            }
            Drive::Unhealthy
        }
    }
}

fn fencer(config: &ZkfcConfig) -> HadoopFencer<ProcessRunner> {
    let user = config.user.clone();
    let timeout = config.graceful_timeout;
    HadoopFencer {
        runner: ProcessRunner,
        nameservice: config.nameservice.clone(),
        local_id: config.namenode_id.clone(),
        peers: config.peers.clone(),
        graceful: Box::new(move |peer: &PeerNn| {
            let address = format!("{}:{}", peer.host, peer.port);
            graceful_standby(&address, &user, timeout)
        }),
        ssh_user: config.ssh_user.clone(),
        shell_env: config.shell_env.clone(),
    }
}

fn graceful_standby(address: &str, user: &str, timeout: Duration) -> bool {
    if let Ok(mut rpc) = dial(address, user, timeout) {
        let _ = rpc.call("transitionToStandby", &encode_transition(false));
    }
    // The RPC returning does not show the process dead or permanently standby.
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::active_info::ActiveNodeInfo;
    use crate::coordination::ZkErr;
    use crate::elector::Fencer;
    use crate::memory::MemInner;
    use std::cell::Cell;

    struct FakeNn {
        reported: Reported,
        active: bool,
        transitions: Vec<bool>,
        /// When set, `transition(true)` expires the lock owner before it returns.
        drop_mid_call: Option<Rc<RefCell<MemInner>>>,
    }

    impl NnOps for FakeNn {
        fn health(&mut self) -> Result<Reported, ZkfcError> {
            Ok(self.reported)
        }

        fn transition(&mut self, active: bool) -> Result<(), ZkfcError> {
            self.transitions.push(active);
            self.active = active;
            if active {
                if let Some(mem) = &self.drop_mid_call {
                    let owner = mem.borrow().lock_owner_raw();
                    if let Some(owner) = owner {
                        mem.borrow_mut().expire(owner);
                    }
                }
            }
            Ok(())
        }

        fn is_active(&self) -> bool {
            self.active
        }
    }

    struct MemZk {
        mem: Rc<RefCell<MemInner>>,
        session: Cell<i64>,
    }

    impl Coordination for MemZk {
        fn session_id(&self) -> i64 {
            self.session.get()
        }

        fn session_alive(&self) -> bool {
            !self.mem.borrow().is_dead(self.session.get())
        }

        fn session_generation(&self) -> u32 {
            self.mem.borrow().generation()
        }

        fn ensure_session(&mut self) -> Result<i64, ZkErr> {
            if !self.mem.borrow().is_dead(self.session.get()) {
                return Ok(self.session.get());
            }
            let id = self.mem.borrow_mut().open_session();
            self.session.set(id);
            Ok(id)
        }

        fn create_ephemeral_lock(&mut self, data: &[u8]) -> Result<(), ZkErr> {
            self.mem.borrow_mut().create_lock(self.session.get(), data)
        }

        fn lock_owner(&self) -> Result<Option<i64>, ZkErr> {
            self.mem.borrow().lock_owner(self.session.get())
        }

        fn read_breadcrumb(&self) -> Result<Option<(i32, Vec<u8>)>, ZkErr> {
            self.mem.borrow().read_breadcrumb(self.session.get())
        }

        fn create_breadcrumb(&mut self, data: &[u8]) -> Result<(), ZkErr> {
            self.mem
                .borrow_mut()
                .create_breadcrumb(self.session.get(), data)
        }

        fn set_breadcrumb(&mut self, data: &[u8], version: i32) -> Result<(), ZkErr> {
            self.mem
                .borrow_mut()
                .set_breadcrumb(self.session.get(), data, version)
        }

        fn delete_breadcrumb(&mut self, version: i32) -> Result<(), ZkErr> {
            self.mem
                .borrow_mut()
                .delete_breadcrumb(self.session.get(), version)
        }

        fn close_session(&mut self) {
            self.mem.borrow_mut().expire(self.session.get());
        }
    }

    struct NoFence {
        calls: Rc<Cell<usize>>,
    }

    impl Fencer for NoFence {
        fn fence(&mut self, _: &ActiveNodeInfo) -> Result<(), ZkfcError> {
            self.calls.set(self.calls.get() + 1);
            Ok(())
        }
    }

    type LocalElector = Elector<MemZk, NoFence, Local<FakeNn>>;

    fn local_elector(
        reported: Reported,
        mem: Rc<RefCell<MemInner>>,
    ) -> (Rc<RefCell<FakeNn>>, LocalElector, Rc<Cell<usize>>) {
        let nn = Rc::new(RefCell::new(FakeNn {
            reported,
            active: false,
            transitions: Vec::new(),
            drop_mid_call: None,
        }));
        let fences = Rc::new(Cell::new(0));
        let info = ActiveNodeInfo::try_new("chip-hdfs", "nn1", "chip001", 8020, 8019).unwrap();
        let elector = Elector::new(
            MemZk {
                mem,
                session: Cell::new(0),
            },
            NoFence {
                calls: Rc::clone(&fences),
            },
            Local { nn: Rc::clone(&nn) },
            info.encode(),
        );
        (nn, elector, fences)
    }

    #[test]
    fn the_local_adapter_can_win_and_lose_without_reborrowing() {
        let mem = Rc::new(RefCell::new(MemInner::new()));
        let (nn, mut elector, _) = local_elector(Reported::Standby, Rc::clone(&mem));
        drive(&nn, &mut elector);
        assert_eq!(nn.borrow().transitions, vec![true]);
        assert!(nn.borrow().active);

        let held = Rc::new(RefCell::new(MemInner::new()));
        let holder = held.borrow_mut().open_session();
        held.borrow_mut().create_lock(holder, b"other").unwrap();
        let (nn, mut elector, _) = local_elector(Reported::Standby, held);
        drive(&nn, &mut elector);
        assert_eq!(nn.borrow().transitions, vec![false]);
        assert!(!nn.borrow().active);
    }

    #[test]
    fn an_observer_does_not_fence_or_transition() {
        let mem = Rc::new(RefCell::new(MemInner::new()));
        let session = mem.borrow_mut().open_session();
        let foreign = ActiveNodeInfo::try_new("chip-hdfs", "nn2", "chip002", 8020, 8019).unwrap();
        mem.borrow_mut()
            .create_breadcrumb(session, &foreign.encode())
            .unwrap();
        let (nn, mut elector, fences) = local_elector(Reported::Observer, mem);
        drive(&nn, &mut elector);
        assert!(nn.borrow().transitions.is_empty());
        assert_eq!(fences.get(), 0);
        assert!(!elector.in_election());
    }

    #[test]
    fn a_session_dropped_mid_call_does_not_stay_active() {
        use crate::elector::Role;

        let mem = Rc::new(RefCell::new(MemInner::new()));
        let nn = Rc::new(RefCell::new(FakeNn {
            reported: Reported::Standby,
            active: false,
            transitions: Vec::new(),
            drop_mid_call: Some(Rc::clone(&mem)),
        }));
        let info = ActiveNodeInfo::try_new("chip-hdfs", "nn1", "chip001", 8020, 8019).unwrap();
        let mut elector = Elector::new(
            MemZk {
                mem: Rc::clone(&mem),
                session: Cell::new(0),
            },
            NoFence {
                calls: Rc::new(Cell::new(0)),
            },
            Local { nn: Rc::clone(&nn) },
            info.encode(),
        );
        drive(&nn, &mut elector);
        assert_eq!(
            nn.borrow().transitions,
            vec![true, false],
            "the call ran and demotion ran before it was reported"
        );
        assert!(
            !nn.borrow().active,
            "this namenode stayed active after the session dropped mid-call"
        );
        assert_ne!(elector.role(), Role::Active);
    }
}
