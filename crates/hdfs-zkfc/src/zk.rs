//! Live ZooKeeper session. The parent znode is not created and not deleted:
//! `hdfs zkfc -formatZK` already created it, and formatting would erase the
//! breadcrumb Java uses to fence.

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use zookeeper_client as zk;

use crate::active_info::{breadcrumb_path, lock_path};
use crate::config::{ZkAclSetting, ZkAuth, ZkfcConfig};
use crate::coordination::{Coordination, ZkErr};
use crate::ZkfcError;

pub struct ZkSession {
    rt: tokio::runtime::Runtime,
    client: Option<zk::Client>,
    session: i64,
    /// Bumped once when this session is lost. Sampled around transitionToActive.
    generation: Arc<AtomicU32>,
    loss_noted: Arc<AtomicBool>,
    lock_path: String,
    crumb_path: String,
    parent_path: String,
    quorum: String,
    session_timeout: Duration,
    auth: Option<ZkAuth>,
    acl: AclMode,
    wake: Option<Arc<dyn Fn() + Send + Sync>>,
    lock_watch_armed: Arc<AtomicBool>,
}

enum AclMode {
    World,
    Creator,
    Custom(Vec<zk::Acl>),
}

impl ZkSession {
    pub fn connect(config: &ZkfcConfig) -> Result<Self, ZkfcError> {
        // Two worker threads: ZooKeeper I/O and the session-loss watcher.
        // A current-thread runtime would not run the watcher while the
        // controller is blocked in `transitionToActive`.
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        let acl = parse_acl(&config.zk_acl)?;
        let mut session = Self {
            rt,
            client: None,
            session: 0,
            generation: Arc::new(AtomicU32::new(0)),
            loss_noted: Arc::new(AtomicBool::new(false)),
            lock_path: lock_path(&config.working_dir),
            crumb_path: breadcrumb_path(&config.working_dir),
            parent_path: config.working_dir.clone(),
            quorum: config.quorum.clone(),
            session_timeout: config.session_timeout,
            auth: config.zk_auth.as_ref().map(|auth| ZkAuth {
                scheme: auth.scheme.clone(),
                auth: auth.auth.clone(),
            }),
            acl,
            wake: None,
            lock_watch_armed: Arc::new(AtomicBool::new(false)),
        };
        session.reconnect()?;
        tracing::info!(
            quorum = %session.quorum,
            dir = %config.working_dir,
            session = session.session,
            "connected to ZooKeeper"
        );
        Ok(session)
    }

    /// Register a callback invoked when the active lock znode changes or
    /// the ZooKeeper session terminates, so standby failover wakes immediately.
    pub fn set_wake_callback(&mut self, wake: Arc<dyn Fn() + Send + Sync>) {
        self.wake = Some(wake);
    }

    fn arm_lock_watch(&self) {
        let Some(wake) = self.wake.as_ref() else {
            return;
        };
        let Some(client) = self.client.clone() else {
            return;
        };
        if self.lock_watch_armed.swap(true, Ordering::AcqRel) {
            return;
        }
        let path = self.lock_path.clone();
        let armed = Arc::clone(&self.lock_watch_armed);
        let wake = Arc::clone(wake);
        self.rt.spawn(async move {
            if let Ok((Some(_), watcher)) = client.check_and_watch_stat(&path).await {
                let _ = watcher.changed().await;
            }
            armed.store(false, Ordering::Release);
            wake();
        });
    }

    fn reconnect(&mut self) -> Result<(), ZkfcError> {
        if self.client.is_some() {
            note_session_loss(&self.generation, &self.loss_noted);
        }
        self.client = None;
        let quorum = self.quorum.clone();
        let timeout = self.session_timeout;
        let auth = self
            .auth
            .as_ref()
            .map(|auth| (auth.scheme.clone(), auth.auth.clone()));
        let client = self
            .rt
            .block_on(async move {
                let mut connector = zk::Client::connector();
                connector.session_timeout(timeout);
                if let Some((scheme, bytes)) = auth {
                    connector.auth(scheme, bytes);
                }
                connector.connect(&quorum).await
            })
            .map_err(|err| ZkfcError::msg(format!("ZooKeeper connect failed: {err}")))?;
        self.session = client.session_id().0;
        self.loss_noted = Arc::new(AtomicBool::new(false));
        self.lock_watch_armed.store(false, Ordering::Release);
        self.watch_session_loss(&client);
        self.client = Some(client);
        Ok(())
    }

    /// The watcher bumps the generation when ZooKeeper reports the session lost.
    fn watch_session_loss(&self, client: &zk::Client) {
        let mut watcher = client.state_watcher();
        let generation = Arc::clone(&self.generation);
        let noted = Arc::clone(&self.loss_noted);
        let wake = self.wake.clone();
        self.rt.spawn(async move {
            loop {
                let state = watcher.changed().await;
                if state.is_terminated() {
                    note_session_loss(&generation, &noted);
                    if let Some(wake) = wake {
                        wake();
                    }
                    break;
                }
            }
        });
    }

    fn client(&self) -> Result<zk::Client, ZkErr> {
        self.client.clone().ok_or(ZkErr::SessionExpired)
    }

    fn run<T>(
        &self,
        future: impl std::future::Future<Output = Result<T, zk::Error>>,
    ) -> Result<T, ZkErr> {
        match self.rt.block_on(future) {
            Ok(value) => Ok(value),
            Err(zk::Error::NodeExists) => Err(ZkErr::NodeExists),
            Err(zk::Error::NoNode) => Err(ZkErr::NoNode),
            Err(zk::Error::BadVersion) => Err(ZkErr::BadVersion),
            Err(zk::Error::SessionExpired | zk::Error::ClientClosed | zk::Error::AuthFailed) => {
                Err(ZkErr::SessionExpired)
            }
            Err(err) => Err(ZkErr::Other(err.to_string())),
        }
    }

    fn acl_parts(&self) -> (AclKind, Vec<zk::Acl>) {
        match &self.acl {
            AclMode::World => (AclKind::World, Vec::new()),
            AclMode::Creator => (AclKind::Creator, Vec::new()),
            AclMode::Custom(acls) => (AclKind::Custom, acls.clone()),
        }
    }
}

impl Coordination for ZkSession {
    fn session_id(&self) -> i64 {
        self.session
    }

    fn session_alive(&self) -> bool {
        self.client
            .as_ref()
            .is_some_and(|client| !client.state().is_terminated())
    }

    fn session_generation(&self) -> u32 {
        self.generation.load(Ordering::Acquire)
    }

    fn ensure_session(&mut self) -> Result<i64, ZkErr> {
        if self.session_alive() {
            self.session = self
                .client
                .as_ref()
                .map(|client| client.session_id().0)
                .unwrap_or(0);
            return Ok(self.session);
        }
        self.reconnect()
            .map_err(|err| ZkErr::Other(err.to_string()))?;
        Ok(self.session)
    }

    fn create_ephemeral_lock(&mut self, data: &[u8]) -> Result<(), ZkErr> {
        let client = self.client()?;
        let path = self.lock_path.clone();
        let data = data.to_vec();
        let (kind, owned) = self.acl_parts();
        self.run(async move {
            let options = create_options(zk::CreateMode::Ephemeral, kind, &owned);
            client.create(&path, &data, &options).await.map(|_| ())
        })
    }

    fn lock_owner(&self) -> Result<Option<i64>, ZkErr> {
        let client = self.client()?;
        let path = self.lock_path.clone();
        match self.run(async move { client.get_data(&path).await }) {
            Ok((_, stat)) => {
                if stat.ephemeral_owner == 0 {
                    Ok(None)
                } else {
                    if stat.ephemeral_owner != self.session {
                        self.arm_lock_watch();
                    }
                    Ok(Some(stat.ephemeral_owner))
                }
            }
            Err(ZkErr::NoNode) => Ok(None),
            Err(err) => Err(err),
        }
    }

    fn lock_data(&self) -> Result<Option<Vec<u8>>, ZkErr> {
        let client = self.client()?;
        let path = self.lock_path.clone();
        match self.run(async move { client.get_data(&path).await }) {
            Ok((bytes, _)) => Ok(Some(bytes)),
            Err(ZkErr::NoNode) => Ok(None),
            Err(err) => Err(err),
        }
    }

    fn parent_exists(&self) -> Result<bool, ZkErr> {
        let client = self.client()?;
        let path = self.parent_path.clone();
        match self.run(async move { client.check_stat(&path).await }) {
            Ok(Some(_)) => {
                if !matches!(self.acl, AclMode::World) {
                    let client2 = self.client()?;
                    let path2 = self.parent_path.clone();
                    let (acls, _) = self.run(async move { client2.get_acl(&path2).await })?;
                    if acls_have_world_write(&acls) {
                        return Err(ZkErr::Other(format!(
                            "refusing world-writable ZooKeeper HA parent znode {}",
                            self.parent_path
                        )));
                    }
                }
                Ok(true)
            }
            Ok(None) => Ok(false),
            Err(ZkErr::NoNode) => Ok(false),
            Err(err) => Err(err),
        }
    }

    fn read_breadcrumb(&self) -> Result<Option<(i32, Vec<u8>)>, ZkErr> {
        let client = self.client()?;
        let path = self.crumb_path.clone();
        match self.run(async move { client.get_data(&path).await }) {
            Ok((bytes, stat)) => Ok(Some((stat.version, bytes))),
            Err(ZkErr::NoNode) => Ok(None),
            Err(err) => Err(err),
        }
    }

    fn create_breadcrumb(&mut self, data: &[u8]) -> Result<(), ZkErr> {
        let client = self.client()?;
        let path = self.crumb_path.clone();
        let data = data.to_vec();
        let (kind, owned) = self.acl_parts();
        self.run(async move {
            let options = create_options(zk::CreateMode::Persistent, kind, &owned);
            client.create(&path, &data, &options).await.map(|_| ())
        })
    }

    fn set_breadcrumb(&mut self, data: &[u8], version: i32) -> Result<(), ZkErr> {
        let client = self.client()?;
        let path = self.crumb_path.clone();
        let data = data.to_vec();
        self.run(async move {
            client
                .set_data(&path, &data, Some(version))
                .await
                .map(|_| ())
        })
    }

    fn delete_breadcrumb(&mut self, version: i32) -> Result<(), ZkErr> {
        let client = self.client()?;
        let path = self.crumb_path.clone();
        self.run(async move { client.delete(&path, Some(version)).await })
    }

    fn close_session(&mut self) {
        note_session_loss(&self.generation, &self.loss_noted);
        self.client = None;
        self.session = 0;
    }
}

fn note_session_loss(generation: &AtomicU32, noted: &AtomicBool) {
    if noted.swap(true, Ordering::AcqRel) {
        return;
    }
    generation.fetch_add(1, Ordering::AcqRel);
}

enum AclKind {
    World,
    Creator,
    Custom,
}

fn create_options<'a>(
    mode: zk::CreateMode,
    kind: AclKind,
    owned: &'a [zk::Acl],
) -> zk::CreateOptions<'a> {
    match kind {
        AclKind::World => mode.with_acls(zk::Acls::anyone_all()),
        AclKind::Creator => mode.with_acls(zk::Acls::creator_all()),
        AclKind::Custom => mode.with_acls(zk::Acls::new(owned)),
    }
}

fn parse_acl(setting: &ZkAclSetting) -> Result<AclMode, ZkfcError> {
    let spec = match setting {
        ZkAclSetting::World => return Ok(AclMode::World),
        ZkAclSetting::Creator => return Ok(AclMode::Creator),
        ZkAclSetting::Literal(value) => value.as_str(),
    };
    let mut acls = Vec::new();
    for entry in spec.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let mut parts = entry.splitn(3, ':');
        let scheme = parts.next().unwrap_or("");
        let id = parts.next().unwrap_or("");
        let perms = parts.next().unwrap_or("");
        if scheme.is_empty() || perms.is_empty() {
            return Err(ZkfcError::msg(format!(
                "ha.zookeeper.acl entry {entry} is not scheme:id:perms"
            )));
        }
        let mut permission = zk::Permission::NONE;
        for byte in perms.bytes() {
            permission = permission
                | match byte {
                    b'r' | b'R' => zk::Permission::READ,
                    b'w' | b'W' => zk::Permission::WRITE,
                    b'c' | b'C' => zk::Permission::CREATE,
                    b'd' | b'D' => zk::Permission::DELETE,
                    b'a' | b'A' => zk::Permission::ADMIN,
                    _ => {
                        return Err(ZkfcError::msg(format!(
                            "ha.zookeeper.acl permission {perms} is not rwcda"
                        )));
                    }
                };
        }
        acls.push(zk::Acl::new(permission, zk::AuthId::new(scheme, id)));
    }
    if acls.is_empty() {
        return Ok(AclMode::Creator);
    }
    Ok(AclMode::Custom(acls))
}

fn acls_have_world_write(acls: &[zk::Acl]) -> bool {
    let write_mask = zk::Permission::WRITE
        | zk::Permission::CREATE
        | zk::Permission::DELETE
        | zk::Permission::ADMIN;
    acls.iter().any(|acl| {
        acl.auth_id().scheme().eq_ignore_ascii_case("world")
            && acl.auth_id().id().eq_ignore_ascii_case("anyone")
            && (acl.permission() & write_mask) != zk::Permission::NONE
    })
}
