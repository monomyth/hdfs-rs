//! Health loop. The local NameNode is asked to become active only by the
//! elector, and only after a fencing method has succeeded.

use std::cell::RefCell;
use std::rc::Rc;
use std::thread;
use std::time::{Duration, Instant};

use crate::active_info::ActiveNodeInfo;
use crate::config::ZkfcConfig;
use crate::coordination::Coordination;
#[cfg(test)]
use crate::elector::Fencer;
use crate::elector::{Elector, LocalNn, Role};
use crate::fence::{HadoopFencer, PeerNn, ProcessRunner};
use crate::health::{HealthMonitor, HealthState, HealthTarget, Probe};
use crate::service::{dial, encode_transition, Reported, RpcNn};
use crate::zk::ZkSession;
#[cfg(test)]
use crate::zkfc_rpc::AdminAcl;
use crate::zkfc_rpc::{cede_active, ZkfcCall, ZkfcRpc};
use crate::ZkfcError;

/// Poll interval while waiting to acquire the election lock after a peer cedes.
const FAILOVER_POLL: Duration = Duration::from_millis(25);

pub(crate) trait NnOps {
    fn transition(&mut self, active: bool) -> Result<(), ZkfcError>;
    fn is_active(&self) -> bool;
}

impl HealthTarget for RpcNn {
    fn probe(&mut self) -> Probe {
        RpcNn::probe(self)
    }
}

impl NnOps for RpcNn {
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
    let mut session = ZkSession::connect(config)?;
    if !session
        .parent_exists()
        .map_err(|err| ZkfcError::msg(err.to_string()))?
    {
        return Err(ZkfcError::msg(format!(
            "parent znode {} does not exist; run hdfs zkfc -formatZK",
            config.working_dir
        )));
    }
    #[cfg(unix)]
    let (wake_read, wake_cb) = {
        let (r, w) = rustix::pipe::pipe_with(
            rustix::pipe::PipeFlags::NONBLOCK | rustix::pipe::PipeFlags::CLOEXEC,
        )
        .map_err(|err| ZkfcError::msg(format!("zkfc wake pipe: {err}")))?;
        let w = std::sync::Arc::new(w);
        let cb: std::sync::Arc<dyn Fn() + Send + Sync> = std::sync::Arc::new(move || {
            let _ = rustix::io::write(&*w, &[1u8]);
        });
        session.set_wake_callback(std::sync::Arc::clone(&cb));
        (r, Some(cb))
    };
    #[cfg(not(unix))]
    let wake_cb: Option<std::sync::Arc<dyn Fn() + Send + Sync>> = None;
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
    let rpc = ZkfcRpc::start_with_wake(
        &config.zkfc_bind,
        config.zkfc_port,
        crate::zkfc_rpc::AdminAcl::parse(&config.admin_acl),
        config.user.clone(),
        wake_cb,
    )?;
    let mut monitor = HealthMonitor::new();
    let mut delay_until: Option<Instant> = None;
    let mut last_attempt: Option<(Instant, bool, String)> = None;
    let mut mismatch = 0u8;
    loop {
        while let Some(call) = rpc.try_recv() {
            handle_rpc(
                call,
                config,
                &nn,
                &mut elector,
                &monitor,
                &mut delay_until,
                &mut last_attempt,
            );
        }
        let pause =
            match drive_monitored(&nn, &mut elector, &mut monitor, delay_until, &mut mismatch) {
                Drive::Healthy => config.check_interval,
                Drive::Unhealthy => config.retry_interval,
            };
        if elector.role() == Role::Active {
            last_attempt = Some((Instant::now(), true, "active".into()));
        }
        // Block until the next health-check deadline, an incoming ZKFC RPC,
        // a ZooKeeper lock watch event, or EOF/RST on the local NameNode socket.
        #[cfg(unix)]
        let maybe_call = wait_for_event(&rpc, &wake_read, &nn, pause);
        #[cfg(not(unix))]
        let maybe_call = wait_for_rpc(&rpc, pause);
        if let Some(call) = maybe_call {
            handle_rpc(
                call,
                config,
                &nn,
                &mut elector,
                &monitor,
                &mut delay_until,
                &mut last_attempt,
            );
        }
    }
}

/// Wait up to `pause` for the next ZKFC RPC.
#[cfg(any(not(unix), test))]
fn wait_for_rpc(rpc: &ZkfcRpc, pause: Duration) -> Option<ZkfcCall> {
    rpc.recv_timeout(pause)
}

/// Wait up to `pause` for a ZKFC RPC, ZooKeeper lock watch, or local NameNode
/// socket EOF/RST (which fires within <1 ms on `kill -9`).
#[cfg(unix)]
fn wait_for_event(
    rpc: &ZkfcRpc,
    wake_read: &std::os::unix::io::OwnedFd,
    nn: &Rc<RefCell<RpcNn>>,
    pause: Duration,
) -> Option<ZkfcCall> {
    use rustix::event::{poll, PollFd, PollFlags, Timespec};

    if let Some(call) = rpc.try_recv() {
        return Some(call);
    }
    let nn_ref = nn.borrow();
    let timeout = Timespec {
        tv_sec: i64::try_from(pause.as_secs()).unwrap_or(i64::MAX),
        tv_nsec: i64::from(pause.subsec_nanos()),
    };
    let nn_fd = nn_ref.stream_fd();
    let mut fds = [
        PollFd::new(wake_read, PollFlags::IN),
        PollFd::new(wake_read, PollFlags::empty()),
    ];
    let slice = if let Some(ref fd) = nn_fd {
        fds[1] = PollFd::new(fd, PollFlags::IN | PollFlags::HUP | PollFlags::ERR);
        &mut fds[..2]
    } else {
        &mut fds[..1]
    };
    let _ = poll(slice, Some(&timeout));
    drop(nn_ref);
    let mut buf = [0u8; 64];
    while rustix::io::read(wake_read, &mut buf).is_ok_and(|n| n > 0) {}
    rpc.try_recv()
}

pub(crate) enum Drive {
    Healthy,
    Unhealthy,
}

/// One health sample and at most one election step.
///
/// The health borrow ends before `join` or `poll`. Those call back into
/// `Local`, which needs the same `RefCell`.
#[cfg(test)]
pub(crate) fn drive<C, F, N>(nn: &Rc<RefCell<N>>, elector: &mut Elector<C, F, Local<N>>) -> Drive
where
    C: Coordination,
    F: Fencer,
    N: NnOps + HealthTarget,
{
    let health = match nn.borrow_mut().probe() {
        Probe::Healthy(reported) => Ok(reported),
        Probe::Unhealthy(text) | Probe::Unreachable(text) => Err(ZkfcError::msg(text)),
    };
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

fn drive_monitored<N>(
    nn: &Rc<RefCell<N>>,
    elector: &mut Elector<ZkSession, HadoopFencer<ProcessRunner>, Local<N>>,
    monitor: &mut HealthMonitor,
    delay_until: Option<Instant>,
    mismatch: &mut u8,
) -> Drive
where
    N: NnOps + HealthTarget,
{
    let state = monitor.check(&mut *nn.borrow_mut());
    match state {
        HealthState::HealthMonitorFailed => {
            tracing::error!("health monitor failed");
            Drive::Unhealthy
        }
        HealthState::Initializing => Drive::Healthy,
        HealthState::ServiceUnhealthy | HealthState::ServiceNotResponding => {
            tracing::warn!(
                ?state,
                reported = ?monitor.last_reported(),
                "local namenode is not healthy; quitting the election"
            );
            if elector.in_election() {
                elector.quit(true);
            }
            Drive::Unhealthy
        }
        HealthState::ServiceHealthy => {
            let reported = monitor.last_reported();
            if reported == Reported::Observer {
                tracing::info!("local namenode is an observer; leaving the election");
                if elector.in_election() {
                    elector.quit(true);
                }
                return Drive::Healthy;
            }
            if delay_until.is_some_and(|until| Instant::now() < until) {
                tracing::info!("healthy, but this node is prohibited from joining the election");
                return Drive::Healthy;
            }
            let result = if !elector.in_election() || !elector.session_alive() {
                elector.join()
            } else {
                elector.poll()
            };
            if let Err(err) = result {
                tracing::warn!(error = %err, "election step failed");
            }
            verify_service_state(nn, elector, reported, mismatch);
            if reported == Reported::Active && !elector.holds_lock() {
                tracing::warn!("local namenode is active without the election lock; standing down");
                let _ = nn.borrow_mut().transition(false);
            }
            Drive::Healthy
        }
    }
}

/// Hadoop 3.5.0 `verifyChangedServiceState`: one mismatch is ignored, the
/// second quits the election and marks fencing necessary.
fn verify_service_state<N: NnOps>(
    nn: &Rc<RefCell<N>>,
    elector: &mut Elector<ZkSession, HadoopFencer<ProcessRunner>, Local<N>>,
    reported: Reported,
    mismatch: &mut u8,
) {
    let expected_active = elector.role() == Role::Active;
    let actual_active = reported == Reported::Active;
    if expected_active == actual_active || elector.role() == Role::Init {
        *mismatch = 0;
        return;
    }
    if *mismatch == 0 {
        *mismatch = 1;
        return;
    }
    tracing::error!(
        expected_active,
        ?reported,
        "local service state does not match the election; quitting and marking fencing necessary"
    );
    if elector.in_election() {
        elector.quit(true);
    }
    let _ = nn;
    *mismatch = 0;
}

fn handle_rpc<N: NnOps + HealthTarget>(
    call: ZkfcCall,
    config: &ZkfcConfig,
    nn: &Rc<RefCell<N>>,
    elector: &mut Elector<ZkSession, HadoopFencer<ProcessRunner>, Local<N>>,
    monitor: &HealthMonitor,
    delay_until: &mut Option<Instant>,
    last_attempt: &mut Option<(Instant, bool, String)>,
) {
    match call {
        ZkfcCall::CedeActive { millis, reply } => {
            let result = do_cede(millis, nn, elector, delay_until).map_err(|err| err.to_string());
            let _ = reply.send(result);
        }
        ZkfcCall::GracefulFailover { reply } => {
            let result = do_graceful(config, nn, elector, monitor, delay_until, last_attempt)
                .map_err(|err| err.to_string());
            let _ = reply.send(result);
        }
    }
}

fn do_cede<N: NnOps>(
    millis: u32,
    nn: &Rc<RefCell<N>>,
    elector: &mut Elector<ZkSession, HadoopFencer<ProcessRunner>, Local<N>>,
    delay_until: &mut Option<Instant>,
) -> Result<(), ZkfcError> {
    // Java `cedeActive(-1)` clears the delay. The proto field is uint32, so -1
    // arrives as `u32::MAX`. Zero is the same rejoin request.
    if millis == 0 || millis == u32::MAX {
        *delay_until = None;
        return Ok(());
    }
    let mut need_fence = false;
    if nn.borrow_mut().transition(false).is_err() {
        tracing::warn!("unable to transition local node to standby; fencing will be necessary");
        need_fence = true;
    }
    *delay_until = Some(Instant::now() + Duration::from_millis(u64::from(millis)));
    if elector.in_election() {
        elector.quit(need_fence);
    }
    Ok(())
}

fn do_graceful<N: NnOps + HealthTarget>(
    config: &ZkfcConfig,
    nn: &Rc<RefCell<N>>,
    elector: &mut Elector<ZkSession, HadoopFencer<ProcessRunner>, Local<N>>,
    monitor: &HealthMonitor,
    delay_until: &mut Option<Instant>,
    last_attempt: &mut Option<(Instant, bool, String)>,
) -> Result<(), ZkfcError> {
    if monitor.state() != HealthState::ServiceHealthy {
        return Err(ZkfcError::msg(
            "local node is not currently healthy; cannot be failover target",
        ));
    }
    if monitor.last_reported() == Reported::Observer {
        return Err(ZkfcError::msg(
            "local node is in observer state; cannot be failover target",
        ));
    }
    let timeout = config.graceful_timeout.saturating_mul(2);
    let started = Instant::now();
    let active = elector
        .active_data()
        .map_err(|err| ZkfcError::msg(err.to_string()))?;
    let Some(bytes) = active else {
        return Err(ZkfcError::msg("No other node is currently active."));
    };
    let info = ActiveNodeInfo::decode(&bytes)?;
    if info.namenode_id == config.namenode_id {
        tracing::info!("local node is already active; graceful failover is a no-op");
        return Ok(());
    }
    let mut others = Vec::new();
    for peer in &config.peers {
        if peer.id == config.namenode_id {
            continue;
        }
        others.push(peer);
    }
    // Ask every other ZKFC to cede, active last, matching `doGracefulFailover`.
    others.sort_by_key(|peer| peer.id == info.namenode_id);
    let millis = u32::try_from(timeout.as_millis()).unwrap_or(u32::MAX);
    for peer in &others {
        let address = format!("{}:{}", peer.host, peer.zkfc_port);
        tracing::info!(%address, millis, "asking peer zkfc to cede");
        cede_active(&address, &config.user, timeout, millis)?;
    }
    *delay_until = None;
    let wait_until = Instant::now() + timeout + Duration::from_secs(60);
    let mut became = false;
    let mut wait_monitor = HealthMonitor::new();
    let mut mismatch = 0u8;
    while Instant::now() < wait_until {
        match drive_monitored(nn, elector, &mut wait_monitor, None, &mut mismatch) {
            Drive::Unhealthy => {
                return Err(ZkfcError::msg(
                    "Unable to become active. Service became unhealthy while trying to failover.",
                ));
            }
            Drive::Healthy => {}
        }
        if elector.role() == Role::Active && elector.holds_lock() {
            became = true;
            *last_attempt = Some((Instant::now(), true, "active".into()));
            break;
        }
        let remaining = wait_until.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        thread::sleep(FAILOVER_POLL.min(remaining));
    }
    for peer in &others {
        let address = format!("{}:{}", peer.host, peer.zkfc_port);
        let _ = cede_active(&address, &config.user, timeout, u32::MAX);
    }
    if became {
        tracing::info!("successfully became active after graceful failover");
        let _ = started;
        Ok(())
    } else {
        Err(ZkfcError::msg(
            "Unable to become active. Local node did not get an opportunity to do so from ZooKeeper, or the local node took too long to transition to active.",
        ))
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

/// Hadoop 3.5.0 `FailoverController.tryGracefulFence`: a successful
/// `transitionToStandby` is a fence. If the peer is unreachable the call
/// fails and the hard method runs.
fn graceful_standby(address: &str, user: &str, timeout: Duration) -> bool {
    let Ok(mut rpc) = dial(address, user, timeout) else {
        tracing::warn!(%address, "unable to gracefully make the peer standby (unable to connect)");
        return false;
    };
    match rpc.call("transitionToStandby", &encode_transition(false)) {
        Ok(_) => true,
        Err(err) => {
            tracing::warn!(%address, error = %err, "unable to gracefully make the peer standby");
            false
        }
    }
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

    impl HealthTarget for FakeNn {
        fn probe(&mut self) -> Probe {
            Probe::Healthy(self.reported)
        }
    }

    impl NnOps for FakeNn {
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

        fn lock_data(&self) -> Result<Option<Vec<u8>>, ZkErr> {
            self.mem.borrow().lock_data(self.session.get())
        }

        fn parent_exists(&self) -> Result<bool, ZkErr> {
            Ok(true)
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

    #[cfg(unix)]
    #[test]
    fn wait_for_event_wakes_immediately_on_wake_pipe() {
        let (wake_r, wake_w) = rustix::pipe::pipe_with(
            rustix::pipe::PipeFlags::NONBLOCK | rustix::pipe::PipeFlags::CLOEXEC,
        )
        .unwrap();
        let rpc = ZkfcRpc::start("127.0.0.1", 0, AdminAcl::parse("*"), "hdfs".into()).unwrap();
        let nn = Rc::new(RefCell::new(RpcNn::new(
            "127.0.0.1:1",
            "hdfs",
            Duration::from_millis(50),
        )));
        let writer = thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            let _ = rustix::io::write(&wake_w, &[1u8]);
        });
        let started = Instant::now();
        let got = wait_for_event(&rpc, &wake_r, &nn, Duration::from_secs(5));
        writer.join().unwrap();
        assert!(got.is_none());
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "wait_for_event did not wake on wake pipe: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn cede_active_wakes_before_the_health_check_interval() {
        let port = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().port()
        };
        let rpc = ZkfcRpc::start("127.0.0.1", port, AdminAcl::parse("*"), "hdfs".into()).unwrap();
        let check_interval = Duration::from_millis(1000);
        let waiter = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                match wait_for_rpc(&rpc, check_interval) {
                    Some(ZkfcCall::CedeActive { reply, .. }) => {
                        let _ = reply.send(Ok(()));
                        return;
                    }
                    Some(ZkfcCall::GracefulFailover { reply }) => {
                        let _ = reply.send(Ok(()));
                    }
                    None => {}
                }
            }
            panic!("cedeActive did not arrive");
        });

        let ready = Instant::now() + Duration::from_secs(5);
        while Instant::now() < ready {
            if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        // Let the waiter enter `recv_timeout` with the 1000 ms health interval.
        thread::sleep(Duration::from_millis(20));

        let started = Instant::now();
        cede_active(
            &format!("127.0.0.1:{port}"),
            "hdfs",
            Duration::from_secs(2),
            u32::MAX, // cedeActive(-1)
        )
        .expect("cedeActive");
        let elapsed = started.elapsed();
        waiter.join().unwrap();
        assert!(
            elapsed < Duration::from_millis(200),
            "cedeActive took {elapsed:?} with a 1000 ms check interval"
        );
    }
}
