//! ActiveStandbyElector, with the fence completed before the local service
//! is allowed to become active.
//!
//! Hadoop 3.5.0 reads the breadcrumb, fences when those bytes are not ours,
//! writes our bytes, then calls `becomeActive`. This controller also checks
//! that this session still owns `ActiveStandbyElectorLock` after the fence.
//! The session generation is sampled immediately after that read and the
//! transition call is next, with no await between them. A session-loss
//! watcher bumps the generation. If it changed when the call returns, the
//! NameNode is demoted and the call is not success. A failed fence releases
//! the lock and does not transition.

use crate::active_info::ActiveNodeInfo;
use crate::coordination::{Coordination, ZkErr};
use crate::ZkfcError;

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
    /// Call `transitionToActive` only after `still_owner` returns held.
    ///
    /// `session_generation` is sampled immediately after that read, with no
    /// await before the call. The session-loss watcher bumps the generation.
    /// If it changed when the call returns, demote and do not report active.
    fn transition_to_active(
        &mut self,
        still_owner: &mut dyn FnMut() -> Result<bool, ZkfcError>,
        session_generation: &dyn Fn() -> u32,
        session_alive: &dyn Fn() -> bool,
    ) -> Result<(), ZkfcError>;
    fn transition_to_standby(&mut self) -> Result<(), ZkfcError>;
    fn is_active(&self) -> bool;
}

/// Send `transitionToActive` only when `still_owner` returns held.
///
/// The generation sample is the next step after that read, then the call.
/// There is no await between the read and the call. If the session-loss
/// watcher bumps the generation while the call is in flight, demotion runs
/// before this returns and the result is not active.
pub(crate) fn send_transition_to_active(
    still_owner: &mut dyn FnMut() -> Result<bool, ZkfcError>,
    session_generation: &dyn Fn() -> u32,
    session_alive: &dyn Fn() -> bool,
    send: impl FnOnce() -> Result<(), ZkfcError>,
    demote: &mut dyn FnMut() -> Result<(), ZkfcError>,
    is_active: &mut dyn FnMut() -> bool,
) -> Result<(), ZkfcError> {
    if !still_owner()? {
        return Err(ZkfcError::msg("lost election lock before promotion"));
    }
    if !session_alive() {
        return Err(ZkfcError::msg("lost election lock before promotion"));
    }
    // No await between the ownership read and the call. The sample is the
    // last step before the call; the session-loss watcher bumps it.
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
        }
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
        if self.zk.lock_owner().map_err(map_zk)? != Some(self.session) {
            return Err(ElectorError::LostLock);
        }
        match self.zk.read_breadcrumb().map_err(map_zk)? {
            Some((version, bytes)) => {
                if bytes != self.data {
                    let info =
                        ActiveNodeInfo::decode(&bytes).map_err(|_| ElectorError::Breadcrumb)?;
                    self.fencer
                        .fence(&info)
                        .map_err(|_| ElectorError::FenceFailed)?;
                }
                self.zk
                    .set_breadcrumb(&self.data, version)
                    .map_err(map_zk)?;
            }
            None => {
                self.zk.create_breadcrumb(&self.data).map_err(map_zk)?;
            }
        }
        let session = self.session;
        let promoted = {
            let zk = &self.zk;
            self.nn.transition_to_active(
                &mut || lock_held(zk, session),
                &|| zk.session_generation(),
                &|| zk.session_alive(),
            )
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
        if bytes == self.data {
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
        }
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

fn lock_held(zk: &impl Coordination, session: i64) -> Result<bool, ZkfcError> {
    let held = match zk.lock_owner() {
        Ok(Some(owner)) => owner == session,
        Ok(None) => false,
        Err(ZkErr::SessionExpired) => false,
        Err(err) => return Err(ZkfcError::msg(err.to_string())),
    };
    // The read returned. If the session died before this function returns,
    // do not tell the caller the lock is held, and do not send transitionToActive.
    Ok(held && zk.session_alive())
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
    fn a_lost_lock_before_commit_does_not_promote() {
        let active = std::cell::Cell::new(false);
        let err = send_transition_to_active(
            &mut || Ok(false),
            &|| 0,
            &|| true,
            || {
                active.set(true);
                Ok(())
            },
            &mut || Ok(()),
            &mut || active.get(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("before promotion"), "{err}");
        assert!(!active.get());
    }

    #[test]
    fn a_failed_demotion_is_returned() {
        let generation = std::cell::Cell::new(0_u32);
        let active = std::cell::Cell::new(false);
        let err = send_transition_to_active(
            &mut || Ok(true),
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
            &mut || Ok(true),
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
