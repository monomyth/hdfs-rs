//! In-memory ZooKeeper. One ephemeral lock, deleted when its session dies.
//! The breadcrumb is persistent and versioned the way `setData` is.

use std::collections::BTreeSet;

use crate::coordination::ZkErr;

#[derive(Clone, Debug)]
pub(crate) struct MemInner {
    next_session: i64,
    lock: Option<(i64, Vec<u8>)>,
    breadcrumb: Option<(i32, Vec<u8>)>,
    dead: BTreeSet<i64>,
    /// Incremented when a session is lost. The promotion path samples this
    /// around `transitionToActive`.
    generation: u32,
}

impl MemInner {
    pub(crate) fn new() -> Self {
        Self {
            next_session: 1,
            lock: None,
            breadcrumb: None,
            dead: BTreeSet::new(),
            generation: 0,
        }
    }

    pub(crate) fn generation(&self) -> u32 {
        self.generation
    }

    pub(crate) fn open_session(&mut self) -> i64 {
        let id = self.next_session;
        self.next_session += 1;
        id
    }

    pub(crate) fn expire(&mut self, session: i64) {
        if session == 0 {
            return;
        }
        self.generation = self.generation.wrapping_add(1);
        self.dead.insert(session);
        if self
            .lock
            .as_ref()
            .is_some_and(|(owner, _)| *owner == session)
        {
            self.lock = None;
        }
    }

    pub(crate) fn is_dead(&self, session: i64) -> bool {
        session == 0 || self.dead.contains(&session)
    }

    fn live(&self, session: i64) -> Result<(), ZkErr> {
        if self.is_dead(session) {
            Err(ZkErr::SessionExpired)
        } else {
            Ok(())
        }
    }

    pub(crate) fn create_lock(&mut self, session: i64, data: &[u8]) -> Result<(), ZkErr> {
        self.live(session)?;
        if self.lock.is_some() {
            return Err(ZkErr::NodeExists);
        }
        self.lock = Some((session, data.to_vec()));
        Ok(())
    }

    pub(crate) fn lock_owner(&self, session: i64) -> Result<Option<i64>, ZkErr> {
        self.live(session)?;
        Ok(self.lock.as_ref().map(|(owner, _)| *owner))
    }

    pub(crate) fn lock_data(&self, session: i64) -> Result<Option<Vec<u8>>, ZkErr> {
        self.live(session)?;
        Ok(self.lock.as_ref().map(|(_, data)| data.clone()))
    }

    pub(crate) fn read_breadcrumb(&self, session: i64) -> Result<Option<(i32, Vec<u8>)>, ZkErr> {
        self.live(session)?;
        Ok(self.breadcrumb.clone())
    }

    pub(crate) fn create_breadcrumb(&mut self, session: i64, data: &[u8]) -> Result<(), ZkErr> {
        self.live(session)?;
        if self.breadcrumb.is_some() {
            return Err(ZkErr::NodeExists);
        }
        self.breadcrumb = Some((0, data.to_vec()));
        Ok(())
    }

    pub(crate) fn set_breadcrumb(
        &mut self,
        session: i64,
        data: &[u8],
        version: i32,
    ) -> Result<(), ZkErr> {
        self.live(session)?;
        match self.breadcrumb.as_mut() {
            Some((current, bytes)) if *current == version => {
                *current = current.saturating_add(1);
                *bytes = data.to_vec();
                Ok(())
            }
            Some(_) => Err(ZkErr::BadVersion),
            None => Err(ZkErr::NoNode),
        }
    }

    pub(crate) fn lock_owner_raw(&self) -> Option<i64> {
        self.lock.as_ref().map(|(owner, _)| *owner)
    }

    pub(crate) fn breadcrumb_raw(&self) -> Option<Vec<u8>> {
        self.breadcrumb.as_ref().map(|(_, bytes)| bytes.clone())
    }

    pub(crate) fn delete_breadcrumb(&mut self, session: i64, version: i32) -> Result<(), ZkErr> {
        self.live(session)?;
        match self.breadcrumb.as_ref() {
            Some((current, _)) if *current == version => {
                self.breadcrumb = None;
                Ok(())
            }
            Some(_) => Err(ZkErr::BadVersion),
            None => Err(ZkErr::NoNode),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_sessions_cannot_hold_the_lock() {
        let mut zk = MemInner::new();
        let a = zk.open_session();
        let b = zk.open_session();
        zk.create_lock(a, b"a").unwrap();
        assert_eq!(zk.create_lock(b, b"b"), Err(ZkErr::NodeExists));
        zk.expire(a);
        assert_eq!(zk.lock_owner(b).unwrap(), None);
        zk.create_lock(b, b"b").unwrap();
        assert_eq!(zk.lock_owner(b).unwrap(), Some(b));
    }
}
