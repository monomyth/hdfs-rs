//! Live ZooKeeper session. The parent znode is not created and not deleted:
//! `hdfs zkfc -formatZK` already created it, and formatting would erase the
//! breadcrumb Java uses to fence.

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
    lock_path: String,
    crumb_path: String,
    quorum: String,
    session_timeout: Duration,
    auth: Option<ZkAuth>,
    acl: AclMode,
}

enum AclMode {
    World,
    Creator,
    Custom(Vec<zk::Acl>),
}

impl ZkSession {
    pub fn connect(config: &ZkfcConfig) -> Result<Self, ZkfcError> {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        let acl = parse_acl(&config.zk_acl)?;
        let mut session = Self {
            rt,
            client: None,
            session: 0,
            lock_path: lock_path(&config.working_dir),
            crumb_path: breadcrumb_path(&config.working_dir),
            quorum: config.quorum.clone(),
            session_timeout: config.session_timeout,
            auth: config.zk_auth.as_ref().map(|auth| ZkAuth {
                scheme: auth.scheme.clone(),
                auth: auth.auth.clone(),
            }),
            acl,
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

    fn reconnect(&mut self) -> Result<(), ZkfcError> {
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
        self.client = Some(client);
        Ok(())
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
                    Ok(Some(stat.ephemeral_owner))
                }
            }
            Err(ZkErr::NoNode) => Ok(None),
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
        self.client = None;
        self.session = 0;
    }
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
