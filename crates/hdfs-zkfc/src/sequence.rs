//! Codex's epoch-3 sequence. A's promotion pauses after the breadcrumb and
//! the generation sample. B wins, and a graceful fence would leave A's
//! process alive long enough for A to take journal epoch 3. A hard fence
//! kills that process. The Rust NameNode also re-checks the lock before
//! `recoverUnclosedStreams`.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::io;
use std::rc::Rc;
use std::time::Duration;

use hdfs_journalnode::{Epoch, Journal, JournalFormat};

use crate::active_info::ActiveNodeInfo;
use crate::config::{ZkfcConfig, AUTO_FAILOVER, FENCING_METHODS, NAMESERVICES, ZK_QUORUM};
use crate::coordination::{Coordination, ZkErr};
use crate::elector::{
    promotion_allowed, read_promotion_token, Elector, Fencer, LocalNn, PromotionToken, Role,
};
use crate::fence::{CommandRunner, CommandSpec, FenceMethod, HadoopFencer, PeerNn};
use crate::memory::MemInner;
use crate::ZkfcError;

struct MemCoord {
    mem: Rc<RefCell<MemInner>>,
    session: Cell<i64>,
}

impl Coordination for MemCoord {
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

struct NoFence;

impl Fencer for NoFence {
    fn fence(&mut self, _: &ActiveNodeInfo) -> Result<(), ZkfcError> {
        Err(ZkfcError::msg("A has no previous active to fence"))
    }
}

struct SeqNn {
    alive: Rc<Cell<bool>>,
    active: Rc<Cell<bool>>,
}

impl LocalNn for SeqNn {
    fn transition_to_active(
        &mut self,
        _: &dyn Fn() -> u32,
        _: &dyn Fn() -> bool,
    ) -> Result<(), ZkfcError> {
        if !self.alive.get() {
            return Err(ZkfcError::msg("namenode process is dead"));
        }
        self.active.set(true);
        Ok(())
    }

    fn transition_to_standby(&mut self) -> Result<(), ZkfcError> {
        self.active.set(false);
        Ok(())
    }

    fn is_active(&self) -> bool {
        self.active.get()
    }
}

struct KillRunner {
    alive: Rc<Cell<bool>>,
}

impl CommandRunner for KillRunner {
    fn run(&mut self, _: &CommandSpec) -> io::Result<i32> {
        self.alive.set(false);
        Ok(0)
    }
}

fn graceful_only_site() -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    map.insert(NAMESERVICES.into(), "chip-hdfs".into());
    map.insert("dfs.ha.namenodes.chip-hdfs".into(), "nn1,nn2".into());
    map.insert(
        "dfs.namenode.rpc-address.chip-hdfs.nn1".into(),
        "chip001:8020".into(),
    );
    map.insert(
        "dfs.namenode.rpc-address.chip-hdfs.nn2".into(),
        "chip002:8020".into(),
    );
    map.insert(
        ZK_QUORUM.into(),
        "chip001:2181,chip002:2181,chip003:2181".into(),
    );
    map.insert(AUTO_FAILOVER.into(), "true".into());
    map.insert(FENCING_METHODS.into(), "powershell(Stop-Service)".into());
    map
}

#[test]
fn codex_epoch3_sequence_with_a_hard_fence_and_a_graceful_only_start() {
    let graceful_only = ZkfcConfig::parse(&graceful_only_site(), Some("nn1"), "hdfs").unwrap_err();
    assert!(
        graceful_only.to_string().contains("refusing to start"),
        "{graceful_only}"
    );
    assert!(
        graceful_only.to_string().contains("hard"),
        "{graceful_only}"
    );

    let scratch = std::env::temp_dir().join(format!("hdfs-zkfc-epoch3-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&scratch);
    let journal = Journal::open(
        &scratch.join("edits"),
        "ns1",
        &JournalFormat::hadoop_3_5(7, "CID-ns1"),
    )
    .unwrap();
    journal.new_epoch(Epoch::new(1), "ns1").unwrap();
    journal.start_segment(Epoch::new(1), 1).unwrap();
    let highest = journal
        .journal(Epoch::new(1), 1, 1, &writer_batch())
        .unwrap();
    let mem = Rc::new(RefCell::new(MemInner::new()));
    let alive = Rc::new(Cell::new(true));
    let active = Rc::new(Cell::new(false));
    let token_path = scratch.join("a.promotion");
    let a_info = ActiveNodeInfo::try_new("chip-hdfs", "nn1", "chip001", 8020, 8019).unwrap();

    let mut elector = Elector::new(
        MemCoord {
            mem: Rc::clone(&mem),
            session: Cell::new(0),
        },
        NoFence,
        SeqNn {
            alive: Rc::clone(&alive),
            active: Rc::clone(&active),
        },
        a_info.encode(),
    );
    elector.set_promotion_token_path(token_path.clone());
    let hook_mem = Rc::clone(&mem);
    let hook_alive = Rc::clone(&alive);
    let hook_journal = std::sync::Arc::clone(&journal);
    let hook_info = a_info.clone();
    elector.pause_before_transition(move || {
        let owner = hook_mem
            .borrow()
            .lock_owner_raw()
            .expect("A still holds the lock when the pause starts");
        hook_mem.borrow_mut().expire(owner);
        let mut b = HadoopFencer {
            runner: KillRunner {
                alive: Rc::clone(&hook_alive),
            },
            nameservice: "chip-hdfs".to_string(),
            local_id: "nn2".to_string(),
            peers: vec![PeerNn {
                id: "nn1".to_string(),
                host: "chip001".to_string(),
                port: 8020,
                zkfc_port: 8019,
                methods: vec![FenceMethod::Shell {
                    active: "kill".to_string(),
                    standby: None,
                }],
                ssh_timeout: Duration::from_secs(1),
                ssh_keys: Vec::new(),
            }],
            graceful: Box::new(|_| false),
            ssh_user: "hdfs".to_string(),
            shell_env: Vec::new(),
        };
        b.fence(&hook_info).unwrap();
        let mut members = [crate::epoch::DiskJournal {
            journal: std::sync::Arc::clone(&hook_journal),
        }];
        crate::epoch::fence_epoch(&mut members).unwrap();
    });

    let joined = elector.join();
    assert!(joined.is_err(), "{joined:?}");
    assert_ne!(elector.role(), Role::Active);
    assert!(!active.get(), "A's delayed transition became active");
    assert!(!alive.get(), "hard fence left A's process alive");
    let token = read_promotion_token(&token_path).unwrap();
    let allowed = promotion_allowed(
        &MemCoord {
            mem: Rc::clone(&mem),
            session: Cell::new(token.session_id),
        },
        &token,
    );
    assert!(
        allowed.is_err(),
        "Rust NameNode would still be allowed to take an epoch"
    );
    assert!(elector.allow_new_epoch().is_err());
    let took_epoch3 = take_epoch_if_allowed(alive.get(), allowed.is_ok(), &journal);
    assert!(!took_epoch3, "A took epoch 3");
    assert_eq!(journal.last_promised_epoch(), 2);
    let stale = journal.journal(Epoch::new(1), 1, highest + 1, &edit_body(highest + 1));
    assert!(
        matches!(
            stale,
            Err(hdfs_proto::HdfsError::StaleEpoch {
                offered: 1,
                current: 2
            })
        ),
        "{stale:?}"
    );
    assert_eq!(journal.highest_txid(), highest);
    let _ = std::fs::remove_dir_all(&scratch);
}

fn take_epoch_if_allowed(alive: bool, allowed: bool, journal: &Journal) -> bool {
    if !alive || !allowed {
        return false;
    }
    journal.new_epoch(Epoch::new(3), "ns1").unwrap();
    true
}

fn edit_body(txid: u64) -> Vec<u8> {
    let mut body = Vec::new();
    let src = "/a";
    body.extend(u16::try_from(src.len()).unwrap().to_be_bytes());
    body.extend(src.as_bytes());
    body.extend(0o755u16.to_be_bytes());
    hdfs_journalnode::encode_edit(7, txid, &body).unwrap()
}

fn writer_batch() -> Vec<u8> {
    let mut records = hdfs_journalnode::encode_marker(hdfs_journalnode::SegmentMarker::Start, 1);
    records.extend(edit_body(2));
    records
}

#[test]
fn epoch_fence_failure_does_not_become_active() {
    let mem = Rc::new(RefCell::new(MemInner::new()));
    let alive = Rc::new(Cell::new(true));
    let active = Rc::new(Cell::new(false));
    let info = ActiveNodeInfo::try_new("chip-hdfs", "nn1", "chip001", 8020, 8019).unwrap();
    let mut elector = Elector::new(
        MemCoord {
            mem,
            session: Cell::new(0),
        },
        NoFence,
        SeqNn {
            alive,
            active: Rc::clone(&active),
        },
        info.encode(),
    );
    elector.set_epoch_fence(|| Err(ZkfcError::msg("journals did not promise a higher epoch")));
    let joined = elector.join();
    assert!(joined.is_err(), "{joined:?}");
    assert_ne!(elector.role(), Role::Active);
    assert!(
        !active.get(),
        "namenode became active without an epoch fence"
    );
}

#[test]
fn promotion_token_records_generation_and_session() {
    let path =
        std::env::temp_dir().join(format!("hdfs-zkfc-token-{}.promotion", std::process::id()));
    let token = PromotionToken {
        generation: 4,
        session_id: 9,
    };
    crate::elector::write_promotion_token(&path, &token).unwrap();
    assert_eq!(read_promotion_token(&path).unwrap(), token);
    let _ = std::fs::remove_file(&path);
}
