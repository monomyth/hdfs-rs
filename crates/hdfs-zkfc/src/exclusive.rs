//! Exhaustive check: two electors sharing one lock never both have an active
//! NameNode. The search applies every ordering of join, expiry, poll, quit,
//! and a fence that fails, up to a fixed depth.

use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::rc::Rc;

use crate::active_info::ActiveNodeInfo;
use crate::coordination::{Coordination, ZkErr};
use crate::elector::{Elector, ElectorSave, Fencer, LocalNn, Role};
use crate::memory::MemInner;
use crate::ZkfcError;

const DEPTH: u8 = 5;

#[derive(Clone, Copy, Debug)]
enum Act {
    Join(usize),
    Expire(usize),
    Poll(usize),
    QuitFence(usize),
    QuitGraceful(usize),
    ArmFenceFailure(usize),
}

struct SharedMem {
    mem: Rc<RefCell<MemInner>>,
    session: Cell<i64>,
}

impl Coordination for SharedMem {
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

type Hook = Rc<RefCell<Option<Box<dyn FnOnce()>>>>;

struct Cluster {
    active: [bool; 2],
    generation: [u64; 2],
    fail_fence: [bool; 2],
    /// Java's graceful fence leaves the process alive, so an in-flight
    /// transitionToActive still commits. Demotion has to clear it.
    preserve_process: bool,
}

struct SharedNn {
    cluster: Rc<RefCell<Cluster>>,
    index: usize,
    hook: Hook,
}

impl LocalNn for SharedNn {
    fn transition_to_active(
        &mut self,
        session_generation: &dyn Fn() -> u32,
        session_alive: &dyn Fn() -> bool,
    ) -> Result<(), ZkfcError> {
        let generation = self.cluster.borrow().generation[self.index];
        let index = self.index;
        if let Some(hook) = self.hook.borrow_mut().take() {
            hook();
        }
        if self.cluster.borrow().generation[index] != generation {
            return Err(ZkfcError::msg("fenced during transition"));
        }
        let apply_cluster = Rc::clone(&self.cluster);
        let demote_cluster = Rc::clone(&self.cluster);
        let active_cluster = Rc::clone(&self.cluster);
        crate::elector::send_transition_to_active(
            session_generation,
            session_alive,
            || {
                let mut cluster = apply_cluster.borrow_mut();
                let other = cluster
                    .active
                    .iter()
                    .enumerate()
                    .any(|(i, active)| i != index && *active);
                if other {
                    return Err(ZkfcError::msg(
                        "refusing promotion while the other namenode is active",
                    ));
                }
                cluster.active[index] = true;
                Ok(())
            },
            &mut || {
                demote_cluster.borrow_mut().active[index] = false;
                Ok(())
            },
            &mut || active_cluster.borrow().active[index],
        )
    }

    fn transition_to_standby(&mut self) -> Result<(), ZkfcError> {
        self.cluster.borrow_mut().active[self.index] = false;
        Ok(())
    }

    fn is_active(&self) -> bool {
        self.cluster.borrow().active[self.index]
    }
}

struct SharedFence {
    cluster: Rc<RefCell<Cluster>>,
    index: usize,
    info: [ActiveNodeInfo; 2],
}

impl Fencer for SharedFence {
    fn fence(&mut self, target: &ActiveNodeInfo) -> Result<(), ZkfcError> {
        let mut cluster = self.cluster.borrow_mut();
        if cluster.fail_fence[self.index] {
            cluster.fail_fence[self.index] = false;
            return Err(ZkfcError::msg("fence failed"));
        }
        let target_index = self
            .info
            .iter()
            .position(|info| {
                info.namenode_id == target.namenode_id && info.encode() == target.encode()
            })
            .ok_or_else(|| ZkfcError::msg("fence target is not one of the two namenodes"))?;
        if target_index == self.index {
            return Err(ZkfcError::msg("refusing to fence self"));
        }
        cluster.active[target_index] = false;
        if !cluster.preserve_process {
            cluster.generation[target_index] = cluster.generation[target_index].wrapping_add(1);
        }
        Ok(())
    }
}

type NodeElector = Elector<SharedMem, SharedFence, SharedNn>;

struct Live {
    mem: Rc<RefCell<MemInner>>,
    cluster: Rc<RefCell<Cluster>>,
    hook: Hook,
    electors: [Option<NodeElector>; 2],
    info: [ActiveNodeInfo; 2],
}

#[derive(Clone)]
struct Snap {
    mem: MemInner,
    active: [bool; 2],
    generation: [u64; 2],
    fail_fence: [bool; 2],
    preserve_process: bool,
    saves: [ElectorSave; 2],
}

impl Live {
    fn new() -> Self {
        let info = [
            ActiveNodeInfo::try_new("chip-hdfs", "nn1", "chip001", 8020, 8019).unwrap(),
            ActiveNodeInfo::try_new("chip-hdfs", "nn2", "chip002", 8020, 8019).unwrap(),
        ];
        let mem = Rc::new(RefCell::new(MemInner::new()));
        let cluster = Rc::new(RefCell::new(Cluster {
            active: [false, false],
            generation: [0, 0],
            fail_fence: [false, false],
            preserve_process: false,
        }));
        let hook = Rc::new(RefCell::new(None));
        let electors = [0, 1].map(|index| {
            Some(Elector::new(
                SharedMem {
                    mem: Rc::clone(&mem),
                    session: Cell::new(0),
                },
                SharedFence {
                    cluster: Rc::clone(&cluster),
                    index,
                    info: info.clone(),
                },
                SharedNn {
                    cluster: Rc::clone(&cluster),
                    index,
                    hook: Rc::clone(&hook),
                },
                info[index].encode(),
            ))
        });
        Self {
            mem,
            cluster,
            hook,
            electors,
            info,
        }
    }

    fn from_snap(snap: &Snap, info: &[ActiveNodeInfo; 2]) -> Self {
        let mem = Rc::new(RefCell::new(snap.mem.clone()));
        let cluster = Rc::new(RefCell::new(Cluster {
            active: snap.active,
            generation: snap.generation,
            fail_fence: snap.fail_fence,
            preserve_process: snap.preserve_process,
        }));
        let hook = Rc::new(RefCell::new(None));
        let electors = [0, 1].map(|index| {
            Some(Elector::restore(
                SharedMem {
                    mem: Rc::clone(&mem),
                    session: Cell::new(snap.saves[index].session),
                },
                SharedFence {
                    cluster: Rc::clone(&cluster),
                    index,
                    info: info.clone(),
                },
                SharedNn {
                    cluster: Rc::clone(&cluster),
                    index,
                    hook: Rc::clone(&hook),
                },
                snap.saves[index].clone(),
            ))
        });
        Self {
            mem,
            cluster,
            hook,
            electors,
            info: info.clone(),
        }
    }

    fn snap(&self) -> Snap {
        Snap {
            mem: self.mem.borrow().clone(),
            active: self.cluster.borrow().active,
            generation: self.cluster.borrow().generation,
            fail_fence: self.cluster.borrow().fail_fence,
            preserve_process: self.cluster.borrow().preserve_process,
            saves: [0, 1].map(|index| self.electors[index].as_ref().unwrap().save()),
        }
    }

    fn act(&mut self, action: Act) {
        match action {
            Act::Join(index) => {
                let mut elector = self.electors[index].take().unwrap();
                let _ = elector.join();
                self.electors[index] = Some(elector);
            }
            Act::Expire(index) => {
                let mut elector = self.electors[index].take().unwrap();
                elector.session_expired();
                self.electors[index] = Some(elector);
            }
            Act::Poll(index) => {
                let mut elector = self.electors[index].take().unwrap();
                let _ = elector.poll();
                self.electors[index] = Some(elector);
            }
            Act::QuitFence(index) => {
                let mut elector = self.electors[index].take().unwrap();
                elector.quit(true);
                self.electors[index] = Some(elector);
            }
            Act::QuitGraceful(index) => {
                let mut elector = self.electors[index].take().unwrap();
                elector.quit(false);
                self.electors[index] = Some(elector);
            }
            Act::ArmFenceFailure(index) => {
                self.cluster.borrow_mut().fail_fence[index] = true;
            }
        }
    }

    fn assert_invariant(&self) {
        let active = self.cluster.borrow().active;
        let count = active.iter().filter(|flag| **flag).count();
        assert!(
            count <= 1,
            "two active namenodes: nn1={} nn2={}",
            active[0],
            active[1]
        );
        for index in 0..2 {
            let elector = self.electors[index].as_ref().unwrap();
            if elector.role() == Role::Active {
                assert!(
                    active[index],
                    "elector {index} is active but its namenode is not"
                );
                assert!(
                    elector.holds_lock(),
                    "elector {index} is active without the lock"
                );
            }
        }
    }
}

fn key(snap: &Snap) -> (u64, u64, u64) {
    let lock = snap
        .mem
        .lock_owner_raw()
        .map(|owner| {
            snap.saves
                .iter()
                .position(|save| save.session == owner)
                .map(|index| index as u64 + 1)
                .unwrap_or(9)
        })
        .unwrap_or(0);
    let crumb = snap
        .mem
        .breadcrumb_raw()
        .map(|bytes| {
            snap.saves
                .iter()
                .position(|save| save.data == bytes)
                .map(|index| index as u64 + 1)
                .unwrap_or(9)
        })
        .unwrap_or(0);
    let mut packed = lock << 4 | crumb;
    for (index, save) in snap.saves.iter().enumerate() {
        let shift = 8 + index * 16;
        let role = match save.role {
            Role::Init => 0,
            Role::Neutral => 1,
            Role::Standby => 2,
            Role::Active => 3,
        };
        packed |= role << shift;
        if snap.active[index] {
            packed |= 1 << (shift + 3);
        }
        if save.in_election {
            packed |= 1 << (shift + 4);
        }
        if !snap.mem.is_dead(save.session) && save.session != 0 {
            packed |= 1 << (shift + 5);
        }
        if snap.fail_fence[index] {
            packed |= 1 << (shift + 6);
        }
    }
    (
        packed,
        snap.saves[0].session as u64,
        snap.saves[1].session as u64,
    )
}

#[test]
fn two_actives_cannot_both_win() {
    let info = Live::new().info;
    let start = Live::new().snap();
    let actions = [
        Act::Join(0),
        Act::Join(1),
        Act::Expire(0),
        Act::Expire(1),
        Act::Poll(0),
        Act::Poll(1),
        Act::QuitFence(0),
        Act::QuitFence(1),
        Act::QuitGraceful(0),
        Act::QuitGraceful(1),
        Act::ArmFenceFailure(0),
        Act::ArmFenceFailure(1),
    ];
    let mut seen = HashSet::new();
    let mut stack = vec![(start, 0u8)];
    while let Some((snap, depth)) = stack.pop() {
        if !seen.insert(key(&snap)) {
            continue;
        }
        let live = Live::from_snap(&snap, &info);
        live.assert_invariant();
        if depth == DEPTH {
            continue;
        }
        for action in actions {
            let mut live = Live::from_snap(&snap, &info);
            live.act(action);
            live.assert_invariant();
            stack.push((live.snap(), depth + 1));
        }
    }
    assert!(
        seen.len() > 20,
        "the search did not explore the election, saw {}",
        seen.len()
    );
}

#[test]
fn fence_failure_does_not_activate_the_contender() {
    let mut live = Live::new();
    live.act(Act::Join(0));
    assert!(live.cluster.borrow().active[0]);
    assert!(!live.cluster.borrow().active[1]);
    live.act(Act::Expire(0));
    assert!(live.cluster.borrow().active[0], "expiry is not a fence");
    live.act(Act::ArmFenceFailure(1));
    live.act(Act::Join(1));
    assert!(live.cluster.borrow().active[0]);
    assert!(!live.cluster.borrow().active[1]);
    assert_ne!(live.electors[1].as_ref().unwrap().role(), Role::Active);
    let crumb = live.mem.borrow().breadcrumb_raw().unwrap();
    assert_eq!(crumb, live.info[0].encode());
}

#[test]
fn the_winner_fences_the_expired_active_before_becoming_active() {
    let mut live = Live::new();
    live.act(Act::Join(0));
    live.act(Act::Expire(0));
    live.act(Act::Join(1));
    assert!(!live.cluster.borrow().active[0]);
    assert!(live.cluster.borrow().active[1]);
    assert_eq!(
        live.mem.borrow().breadcrumb_raw().unwrap(),
        live.info[1].encode()
    );
}

#[test]
fn java_hostname_breadcrumb_for_this_namenode_is_not_a_self_fence() {
    let local = ActiveNodeInfo::try_new("chip-hdfs", "nn1", "127.0.0.1", 8020, 8019).unwrap();
    let java = ActiveNodeInfo::try_new("chip-hdfs", "nn1", "localhost", 8020, 8019).unwrap();
    assert_ne!(local.encode(), java.encode());
    let mem = Rc::new(RefCell::new(MemInner::new()));
    let session = mem.borrow_mut().open_session();
    mem.borrow_mut()
        .create_breadcrumb(session, &java.encode())
        .unwrap();
    let cluster = Rc::new(RefCell::new(Cluster {
        active: [false, false],
        generation: [0, 0],
        fail_fence: [false, false],
        preserve_process: false,
    }));
    let peer = ActiveNodeInfo::try_new("chip-hdfs", "nn2", "chip002", 8020, 8019).unwrap();
    let mut elector = Elector::new(
        SharedMem {
            mem: Rc::clone(&mem),
            session: Cell::new(0),
        },
        SharedFence {
            cluster: Rc::clone(&cluster),
            index: 0,
            info: [local.clone(), peer],
        },
        SharedNn {
            cluster: Rc::clone(&cluster),
            index: 0,
            hook: Rc::new(RefCell::new(None)),
        },
        local.encode(),
    );
    elector.join().unwrap();
    assert_eq!(elector.role(), Role::Active);
    assert!(cluster.borrow().active[0]);
    assert_eq!(cluster.borrow().generation[0], 0);
    assert_eq!(mem.borrow().breadcrumb_raw().unwrap(), local.encode());
}

#[test]
fn our_own_breadcrumb_is_not_a_self_fence() {
    let mut live = Live::new();
    live.act(Act::Join(0));
    live.act(Act::Expire(0));
    let result = {
        let mut elector = live.electors[0].take().unwrap();
        let joined = elector.join();
        live.electors[0] = Some(elector);
        joined
    };
    assert!(result.is_ok(), "{result:?}");
    assert!(live.cluster.borrow().active[0]);
    assert!(!live.cluster.borrow().active[1]);
    assert_eq!(live.cluster.borrow().generation[0], 0);
}

#[test]
fn an_in_flight_transition_cannot_land_after_the_other_wins() {
    let mut live = Live::new();
    let mem = Rc::clone(&live.mem);
    let cluster = Rc::clone(&live.cluster);
    let info = live.info.clone();
    let slot = Rc::clone(&live.hook);
    // During nn1's transitionToActive, nn1's session dies and nn2 fences it
    // and becomes active. nn1's transition must not commit after that.
    *slot.borrow_mut() = Some(Box::new(move || {
        let owner = mem.borrow().lock_owner_raw();
        if let Some(owner) = owner {
            mem.borrow_mut().expire(owner);
        }
        let mut other = Elector::new(
            SharedMem {
                mem: Rc::clone(&mem),
                session: Cell::new(0),
            },
            SharedFence {
                cluster: Rc::clone(&cluster),
                index: 1,
                info: info.clone(),
            },
            SharedNn {
                cluster: Rc::clone(&cluster),
                index: 1,
                hook: Rc::new(RefCell::new(None)),
            },
            info[1].encode(),
        );
        let _ = other.join();
        assert_eq!(other.role(), Role::Active);
    }));
    live.act(Act::Join(0));
    assert!(
        !live.cluster.borrow().active[0],
        "nn1's in-flight transition must not commit"
    );
    assert!(live.cluster.borrow().active[1]);
    assert_ne!(live.electors[0].as_ref().unwrap().role(), Role::Active);
}

#[test]
fn a_graceful_fence_that_leaves_the_process_alive_still_demotes() {
    let mut live = Live::new();
    live.cluster.borrow_mut().preserve_process = true;
    let mem = Rc::clone(&live.mem);
    let cluster = Rc::clone(&live.cluster);
    let info = live.info.clone();
    let slot = Rc::clone(&live.hook);
    *slot.borrow_mut() = Some(Box::new(move || {
        let owner = mem.borrow().lock_owner_raw();
        if let Some(owner) = owner {
            mem.borrow_mut().expire(owner);
        }
        let mut other = Elector::new(
            SharedMem {
                mem: Rc::clone(&mem),
                session: Cell::new(0),
            },
            SharedFence {
                cluster: Rc::clone(&cluster),
                index: 1,
                info: info.clone(),
            },
            SharedNn {
                cluster: Rc::clone(&cluster),
                index: 1,
                hook: Rc::new(RefCell::new(None)),
            },
            info[1].encode(),
        );
        let _ = other.join();
        assert_eq!(other.role(), Role::Active);
    }));
    live.act(Act::Join(0));
    let active = live.cluster.borrow().active;
    assert!(
        !active[0] && active[1],
        "nn1 stayed active after losing the lock: {active:?}"
    );
    assert_ne!(live.electors[0].as_ref().unwrap().role(), Role::Active);
}
