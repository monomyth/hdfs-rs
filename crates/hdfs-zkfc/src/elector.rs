//! ActiveStandbyElector, with the fence completed before the local service
//! is allowed to become active.
//!
//! Hadoop 3.5.0, after the ephemeral lock is created, reads
//! `ActiveBreadCrumb`, fences when those bytes are not ours, writes our
//! bytes, then calls `becomeActive`. This controller uses that order.
//! The session generation is sampled immediately before `transitionToActive`.
//! A session-loss watcher bumps it. If it changed when the call returns, the
//! NameNode is demoted and the call is not success. A failed fence does not
//! write the breadcrumb and does not transition.

use std::path::{Path, PathBuf};

use crate::active_info::ActiveNodeInfo;
use crate::coordination::{Coordination, ZkErr};
use crate::ZkfcError;

/// Generation and session id sampled before `transitionToActive`.
///
/// The Rust NameNode reads this back through the controller and refuses to
/// call `recoverUnclosedStreams` or take a new journal epoch when the lock
/// is no longer this session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PromotionToken {
    pub generation: u32,
    pub session_id: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Init,
    Neutral,
    Standby,
    Active,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ElectorError {
    #[error("fence failed")]
    FenceFailed,
    #[error("lost the election lock")]
    LostLock,
    #[error("breadcrumb is not an ActiveNodeInfo Java 3.5.0 can use")]
    Breadcrumb,
    #[error("local namenode did not accept the transition")]
    Service,
    #[error("ZooKeeper session expired")]
    Session,
    #[error("{0}")]
    Zk(String),
}

pub trait Fencer {
    fn fence(&mut self, target: &ActiveNodeInfo) -> Result<(), ZkfcError>;
}

pub trait LocalNn {
    /// Call `transitionToActive` after the breadcrumb has been written.
    ///
    /// `session_generation` is sampled immediately before that call. The
    /// session-loss watcher bumps the generation. If it changed when the call
    /// returns, demote and do not report active.
    fn transition_to_active(
        &mut self,
        session_generation: &dyn Fn() -> u32,
        session_alive: &dyn Fn() -> bool,
    ) -> Result<(), ZkfcError>;
    fn transition_to_standby(&mut self) -> Result<(), ZkfcError>;
    fn is_active(&self) -> bool;
}

/// Call `transitionToActive`, then demote if the session generation moved.
///
/// The sample is the step immediately before the call. Java's ZKFC does not
/// re-read the lock between the breadcrumb write and `becomeActive`. If the
/// session-loss watcher bumps the generation while the call is in flight,
/// demotion runs before this returns and the result is not active.
pub(crate) fn send_transition_to_active(
    session_generation: &dyn Fn() -> u32,
    session_alive: &dyn Fn() -> bool,
    send: impl FnOnce() -> Result<(), ZkfcError>,
    demote: &mut dyn FnMut() -> Result<(), ZkfcError>,
    is_active: &mut dyn FnMut() -> bool,
) -> Result<(), ZkfcError> {
    let generation_at_call = session_generation();
    send()?;
    if session_generation() == generation_at_call && session_alive() {
        return Ok(());
    }
    demote()?;
    if is_active() {
        return Err(ZkfcError::msg("demotion failed after lost election lock"));
    }
    Err(ZkfcError::msg("lost election lock during promotion"))
}

pub struct Elector<C, F, S> {
    zk: C,
    fencer: F,
    nn: S,
    data: Vec<u8>,
    role: Role,
    in_election: bool,
    session: i64,
    token_path: Option<PathBuf>,
    promotion: Option<PromotionToken>,
    epoch_fence: Option<Box<dyn FnMut() -> Result<u64, ZkfcError>>>,
    #[cfg(test)]
    before_send: Option<Box<dyn FnOnce()>>,
}

impl<C, F, S> Elector<C, F, S>
where
    C: Coordination,
    F: Fencer,
    S: LocalNn,
{
    pub fn new(zk: C, fencer: F, nn: S, data: Vec<u8>) -> Self {
        Self {
            zk,
            fencer,
            nn,
            data,
            role: Role::Init,
            in_election: false,
            session: 0,
            token_path: None,
            promotion: None,
            epoch_fence: None,
            #[cfg(test)]
            before_send: None,
        }
    }

    /// QJM epoch fence. `Ok` is the epoch a quorum promised. The local
    /// NameNode is not asked to become active when this returns an error.
    pub fn set_epoch_fence(&mut self, fence: impl FnMut() -> Result<u64, ZkfcError> + 'static) {
        self.epoch_fence = Some(Box::new(fence));
    }

    pub fn set_promotion_token_path(&mut self, path: PathBuf) {
        self.token_path = Some(path);
    }

    #[cfg(test)]
    pub(crate) fn pause_before_transition(&mut self, hook: impl FnOnce() + 'static) {
        self.before_send = Some(Box::new(hook));
    }

    /// Re-check the lock for the token written before `transitionToActive`.
    ///
    /// The Rust NameNode calls this before `recoverUnclosedStreams` and before
    /// it takes a new journal epoch.
    pub fn allow_new_epoch(&self) -> Result<(), ElectorError> {
        let Some(token) = self.promotion else {
            return Err(ElectorError::LostLock);
        };
        promotion_allowed(&self.zk, &token).map_err(|_| ElectorError::LostLock)
    }

    #[must_use]
    pub fn role(&self) -> Role {
        self.role
    }

    #[must_use]
    pub fn in_election(&self) -> bool {
        self.in_election
    }

    #[must_use]
    pub fn session_alive(&self) -> bool {
        self.zk.session_alive()
    }

    #[must_use]
    pub fn holds_lock(&self) -> bool {
        self.zk.session_alive() && self.zk.lock_owner().ok().flatten() == Some(self.session)
    }

    /// Bytes of the current lock holder. Java `getActiveData` reads this znode.
    pub fn active_data(&self) -> Result<Option<Vec<u8>>, ElectorError> {
        self.zk.lock_data().map_err(map_zk)
    }

    pub fn join(&mut self) -> Result<Role, ElectorError> {
        self.in_election = true;
        self.session = self.zk.ensure_session().map_err(map_zk)?;
        self.follow_lock()
    }

    pub fn poll(&mut self) -> Result<Role, ElectorError> {
        if !self.in_election {
            return Ok(self.role);
        }
        if !self.zk.session_alive() {
            self.role = Role::Neutral;
            return Err(ElectorError::Session);
        }
        self.session = self.zk.session_id();
        match self.zk.lock_owner().map_err(map_zk)? {
            Some(owner) if owner == self.session => {
                if self.role == Role::Active && self.nn.is_active() {
                    Ok(self.role)
                } else {
                    self.after_win()
                }
            }
            Some(_) => {
                self.become_standby();
                Ok(self.role)
            }
            None => {
                if self.role == Role::Active {
                    self.role = Role::Neutral;
                }
                self.follow_lock()
            }
        }
    }

    /// Leave the election.
    ///
    /// `need_fence` keeps the breadcrumb so the next active fences this
    /// NameNode. The breadcrumb is removed only after a standby transition
    /// has stuck, which is the graceful path. The running controller uses
    /// `need_fence = true` on health failure so a still-active NameNode is
    /// not forgotten.
    pub fn quit(&mut self, need_fence: bool) {
        if !need_fence && self.role == Role::Active && self.standby_stuck() {
            self.delete_own_breadcrumb();
        }
        self.zk.close_session();
        self.in_election = false;
        self.role = Role::Init;
    }

    /// The session is gone. The local NameNode stays as it is until a winner
    /// fences it or a later health check stands it down.
    pub fn session_expired(&mut self) {
        self.zk.close_session();
        if self.role != Role::Init {
            self.role = Role::Neutral;
        }
    }

    fn standby_stuck(&mut self) -> bool {
        self.nn.transition_to_standby().is_ok() && !self.nn.is_active()
    }

    fn follow_lock(&mut self) -> Result<Role, ElectorError> {
        for _ in 0..3 {
            if !self.in_election {
                return Ok(self.role);
            }
            self.session = self.zk.ensure_session().map_err(map_zk)?;
            match self.zk.create_ephemeral_lock(&self.data) {
                Ok(()) => return self.after_win(),
                Err(ZkErr::NodeExists) => match self.zk.lock_owner() {
                    Ok(Some(owner)) if owner == self.session => return self.after_win(),
                    Ok(Some(_)) => {
                        self.become_standby();
                        return Ok(self.role);
                    }
                    Ok(None) => continue,
                    Err(ZkErr::SessionExpired) => {
                        self.role = Role::Neutral;
                        return Err(ElectorError::Session);
                    }
                    Err(err) => return Err(map_zk(err)),
                },
                Err(ZkErr::SessionExpired) => {
                    self.role = Role::Neutral;
                    return Err(ElectorError::Session);
                }
                Err(err) => return Err(map_zk(err)),
            }
        }
        self.zk.close_session();
        self.role = Role::Neutral;
        Err(ElectorError::LostLock)
    }

    fn after_win(&mut self) -> Result<Role, ElectorError> {
        match self.claim_active() {
            Ok(()) => Ok(Role::Active),
            Err(err) => {
                self.zk.close_session();
                self.role = Role::Neutral;
                Err(err)
            }
        }
    }

    fn claim_active(&mut self) -> Result<(), ElectorError> {
        // Java's ActiveStandbyElector, after the lock create succeeds: read
        // ActiveBreadCrumb, fence when it names someone else, write our
        // breadcrumb, then becomeActive.
        match self.zk.read_breadcrumb().map_err(map_zk)? {
            Some((version, bytes)) => {
                if bytes != self.data {
                    let info =
                        ActiveNodeInfo::decode(&bytes).map_err(|_| ElectorError::Breadcrumb)?;
                    // Java skips the fence when the breadcrumb bytes are ours.
                    // A Java writer stores `InetSocketAddress.getHostName()`,
                    // which can be a hostname while this process records the
                    // configured IP. Same NameNode and resolved address is
                    // still our record; fencing it would refuse the local node.
                    if !own_breadcrumb(&self.data, &info) {
                        self.fencer
                            .fence(&info)
                            .map_err(|_| ElectorError::FenceFailed)?;
                    }
                }
                self.zk
                    .set_breadcrumb(&self.data, version)
                    .map_err(map_zk)?;
            }
            None => {
                self.zk.create_breadcrumb(&self.data).map_err(map_zk)?;
            }
        }
        let token = PromotionToken {
            generation: self.zk.session_generation(),
            session_id: self.session,
        };
        if let Some(path) = &self.token_path {
            write_promotion_token(path, &token).map_err(|_| ElectorError::Service)?;
        }
        self.promotion = Some(token);
        #[cfg(test)]
        if let Some(hook) = self.before_send.take() {
            hook();
        }
        if let Some(fence) = self.epoch_fence.as_mut() {
            if let Err(err) = fence() {
                tracing::warn!(error = %err, "journal epoch fence failed");
                return Err(ElectorError::FenceFailed);
            }
        }
        let promoted = {
            let zk = &self.zk;
            self.nn
                .transition_to_active(&|| zk.session_generation(), &|| zk.session_alive())
        };
        match promoted {
            Ok(()) => {
                self.role = Role::Active;
                Ok(())
            }
            Err(err) => {
                if self.nn.is_active() {
                    self.nn
                        .transition_to_standby()
                        .map_err(|_| ElectorError::Service)?;
                    if self.nn.is_active() {
                        return Err(ElectorError::Service);
                    }
                }
                if err.to_string().contains("lost election lock") {
                    Err(ElectorError::LostLock)
                } else {
                    tracing::warn!(error = %err, "local transition to active failed");
                    Err(ElectorError::Service)
                }
            }
        }
    }

    fn become_standby(&mut self) {
        if self.role == Role::Standby {
            return;
        }
        let _ = self.nn.transition_to_standby();
        self.role = Role::Standby;
    }

    fn delete_own_breadcrumb(&mut self) {
        let Ok(Some((version, bytes))) = self.zk.read_breadcrumb() else {
            return;
        };
        if bytes == self.data
            || ActiveNodeInfo::decode(&bytes)
                .ok()
                .is_some_and(|info| own_breadcrumb(&self.data, &info))
        {
            let _ = self.zk.delete_breadcrumb(version);
        }
    }

    #[cfg(test)]
    pub(crate) fn save(&self) -> ElectorSave {
        ElectorSave {
            data: self.data.clone(),
            role: self.role,
            in_election: self.in_election,
            session: self.session,
        }
    }

    #[cfg(test)]
    pub(crate) fn restore(zk: C, fencer: F, nn: S, save: ElectorSave) -> Self {
        Self {
            zk,
            fencer,
            nn,
            data: save.data,
            role: save.role,
            in_election: save.in_election,
            session: save.session,
            token_path: None,
            promotion: None,
            epoch_fence: None,
            #[cfg(test)]
            before_send: None,
        }
    }
}

#[cfg(all(target_os = "linux", any(target_arch = "arm", target_arch = "aarch64")))]
const PROMO_O_NOFOLLOW: i32 = 0o100000;
#[cfg(all(
    target_os = "linux",
    not(any(target_arch = "arm", target_arch = "aarch64"))
))]
const PROMO_O_NOFOLLOW: i32 = 0o400000;
#[cfg(target_os = "macos")]
const PROMO_O_NOFOLLOW: i32 = 0x0100;
#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
const PROMO_O_NOFOLLOW: i32 = 0;

pub fn write_promotion_token(path: &Path, token: &PromotionToken) -> Result<(), ZkfcError> {
    use std::io::Write as _;

    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
            let parent_meta = std::fs::symlink_metadata(parent)?;
            if parent_meta.file_type().is_symlink() || !parent_meta.is_dir() {
                return Err(ZkfcError::msg(format!(
                    "promotion token parent {} is not a real directory",
                    parent.display()
                )));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
            }
        }
    }
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() {
            return Err(ZkfcError::msg(format!(
                "refusing to write promotion token through symlink {}",
                path.display()
            )));
        }
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let fname = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("promotion");
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp = parent.join(format!(".{fname}.tmp.{}.{nanos}", std::process::id()));
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600).custom_flags(PROMO_O_NOFOLLOW);
    }
    let mut file = opts.open(&tmp)?;
    let content = format!("{} {}\n", token.generation, token.session_id);
    if let Err(err) = file
        .write_all(content.as_bytes())
        .and_then(|()| file.sync_all())
    {
        drop(file);
        let _ = std::fs::remove_file(&tmp);
        return Err(err.into());
    }
    drop(file);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    if let Ok(meta) = std::fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() {
            let _ = std::fs::remove_file(&tmp);
            return Err(ZkfcError::msg(format!(
                "refusing to replace symlink {}",
                path.display()
            )));
        }
    }
    if let Err(err) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(err.into());
    }
    Ok(())
}

pub fn read_promotion_token(path: &Path) -> Result<PromotionToken, ZkfcError> {
    let text = std::fs::read_to_string(path)?;
    let mut parts = text.split_whitespace();
    let generation = parts
        .next()
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| {
            ZkfcError::msg(format!(
                "promotion token in {} is unreadable",
                path.display()
            ))
        })?;
    let session_id = parts
        .next()
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| {
            ZkfcError::msg(format!(
                "promotion token in {} is unreadable",
                path.display()
            ))
        })?;
    Ok(PromotionToken {
        generation,
        session_id,
    })
}

/// Lock re-check the Rust NameNode must pass before `recoverUnclosedStreams`.
pub fn promotion_allowed(zk: &impl Coordination, token: &PromotionToken) -> Result<(), ZkfcError> {
    if !zk.session_alive()
        || zk.session_id() != token.session_id
        || zk.session_generation() != token.generation
    {
        return Err(ZkfcError::msg(
            "refusing to promote without the election lock",
        ));
    }
    match zk.lock_owner() {
        Ok(Some(owner)) if owner == token.session_id => Ok(()),
        Ok(_) => Err(ZkfcError::msg(
            "refusing to promote without the election lock",
        )),
        Err(err) => Err(ZkfcError::msg(err.to_string())),
    }
}

#[cfg(test)]
#[derive(Clone, Debug)]
pub(crate) struct ElectorSave {
    pub data: Vec<u8>,
    pub role: Role,
    pub in_election: bool,
    pub session: i64,
}

fn own_breadcrumb(local: &[u8], recorded: &ActiveNodeInfo) -> bool {
    let Ok(ours) = ActiveNodeInfo::decode(local) else {
        return false;
    };
    ours.nameservice_id == recorded.nameservice_id
        && ours.namenode_id == recorded.namenode_id
        && ours.port == recorded.port
        && ours.zkfc_port == recorded.zkfc_port
        && crate::fence::hosts_equivalent(&ours.hostname, &recorded.hostname)
}

fn map_zk(err: ZkErr) -> ElectorError {
    match err {
        ZkErr::SessionExpired => ElectorError::Session,
        other => ElectorError::Zk(other.to_string()),
    }
}

#[cfg(test)]
mod promotion_tests {
    use super::*;

    #[test]
    fn a_failed_demotion_is_returned() {
        let generation = std::cell::Cell::new(0_u32);
        let active = std::cell::Cell::new(false);
        let err = send_transition_to_active(
            &|| generation.get(),
            &|| true,
            || {
                active.set(true);
                generation.set(1);
                Ok(())
            },
            &mut || Err(ZkfcError::msg("standby rpc failed")),
            &mut || active.get(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("standby rpc failed"), "{err}");
        assert!(active.get());
    }

    #[test]
    fn demotion_after_a_lost_lock_clears_active() {
        let generation = std::cell::Cell::new(0_u32);
        let active = std::cell::Cell::new(false);
        let err = send_transition_to_active(
            &|| generation.get(),
            &|| generation.get() == 0,
            || {
                active.set(true);
                generation.set(1);
                Ok(())
            },
            &mut || {
                active.set(false);
                Ok(())
            },
            &mut || active.get(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("during promotion"), "{err}");
        assert!(!active.get());
    }
}
