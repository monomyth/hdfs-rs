//! File leases. A holder may have several open files. Recovery is allowed
//! after the soft limit, and the monitor uses the hard limit.

use std::collections::{BTreeMap, BTreeSet};

use hdfs_proto::HdfsError;

#[derive(Debug)]
struct Lease {
    last: u64,
    paths: BTreeSet<String>,
}

#[derive(Debug)]
pub struct LeaseManager {
    soft_limit_ms: u64,
    hard_limit_ms: u64,
    by_holder: BTreeMap<String, Lease>,
    path_holder: BTreeMap<String, String>,
}

impl Default for LeaseManager {
    fn default() -> Self {
        Self::new()
    }
}

impl LeaseManager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            soft_limit_ms: 60_000,
            hard_limit_ms: 3_600_000,
            by_holder: BTreeMap::new(),
            path_holder: BTreeMap::new(),
        }
    }

    #[must_use]
    pub fn with_limits(soft_limit_ms: u64, hard_limit_ms: u64) -> Self {
        Self {
            soft_limit_ms,
            hard_limit_ms,
            ..Self::new()
        }
    }

    #[must_use]
    pub fn hard_limit_ms(&self) -> u64 {
        self.hard_limit_ms
    }

    #[must_use]
    pub fn soft_limit_ms(&self) -> u64 {
        self.soft_limit_ms
    }

    pub fn set_hard_limit_ms(&mut self, hard_ms: u64) {
        self.hard_limit_ms = hard_ms;
    }

    /// Return all active `(path, holder)` leases.
    #[must_use]
    pub fn all_leases(&self) -> Vec<(String, String)> {
        self.path_holder
            .iter()
            .map(|(path, holder)| (path.clone(), holder.clone()))
            .collect()
    }

    pub fn grant(&mut self, holder: &str, path: &str, now: u64) -> Result<(), HdfsError> {
        if let Some(current) = self.path_holder.get(path) {
            if current != holder {
                return Err(HdfsError::Protocol(format!(
                    "{path} lease is held by {current}"
                )));
            }
        }
        self.path_holder
            .insert(path.to_string(), holder.to_string());
        let lease = self.by_holder.entry(holder.to_string()).or_insert(Lease {
            last: now,
            paths: BTreeSet::new(),
        });
        lease.last = now;
        lease.paths.insert(path.to_string());
        Ok(())
    }

    /// `LeaseManager.renewAllLeases` (`FSNamesystem.java` 1464-1469).
    /// Becoming active gives every open lease a fresh `lastUpdate`.
    pub fn renew_all(&mut self, now: u64) {
        for lease in self.by_holder.values_mut() {
            lease.last = now;
        }
    }

    #[must_use]
    pub fn last(&self, holder: &str) -> Option<u64> {
        self.by_holder.get(holder).map(|lease| lease.last)
    }

    /// `LeaseManager.renewLease` (`LeaseManager.java` 421-428). An unknown
    /// holder is a no-op: Hadoop looks the lease up and renews it only when
    /// the holder is present.
    pub fn renew(&mut self, holder: &str, now: u64) -> Result<(), HdfsError> {
        if let Some(lease) = self.by_holder.get_mut(holder) {
            lease.last = now;
        }
        Ok(())
    }

    pub fn release(&mut self, path: &str) {
        let Some(holder) = self.path_holder.remove(path) else {
            return;
        };
        if let Some(lease) = self.by_holder.get_mut(&holder) {
            lease.paths.remove(path);
            if lease.paths.is_empty() {
                self.by_holder.remove(&holder);
            }
        }
    }

    #[must_use]
    pub fn holder(&self, path: &str) -> Option<&str> {
        self.path_holder.get(path).map(String::as_str)
    }

    #[must_use]
    pub fn path_count(&self) -> usize {
        self.path_holder.len()
    }

    #[must_use]
    pub fn paths(&self, holder: &str) -> Vec<String> {
        self.by_holder
            .get(holder)
            .map(|lease| lease.paths.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Soft limit has passed for this path's holder.
    #[must_use]
    pub fn soft_expired(&self, path: &str, now: u64) -> bool {
        let Some(holder) = self.path_holder.get(path) else {
            return false;
        };
        let Some(lease) = self.by_holder.get(holder) else {
            return false;
        };
        // `Lease.expiredSoftLimit` is `now - lastUpdate > softLimit`
        // (`LeaseManager.java` 472).
        now.saturating_sub(lease.last) > self.soft_limit_ms
    }

    #[must_use]
    pub fn hard_expired(&self, now: u64) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for (holder, lease) in &self.by_holder {
            // `Lease.expiredHardLimit` is `now - lastUpdate > hardLimit`
            // (`LeaseManager.java` 467).
            if now.saturating_sub(lease.last) > self.hard_limit_ms {
                for path in &lease.paths {
                    out.push((holder.clone(), path.clone()));
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `TestLeaseManager.testCountPath` (`TestLeaseManager.java` 118).
    /// A duplicate grant does not add a path. Reassign keeps the count.
    /// Removing a path that is not leased does not change the count.
    #[test]
    fn count_path_matches_the_lease_manager_test() {
        let mut leases = LeaseManager::new();
        leases.grant("holder1", "/a", 0).unwrap();
        assert_eq!(leases.path_count(), 1);
        leases.grant("holder2", "/b", 0).unwrap();
        assert_eq!(leases.path_count(), 2);
        leases.grant("holder2", "/b", 1).unwrap();
        assert_eq!(leases.path_count(), 2);
        leases.release("/missing");
        assert_eq!(leases.path_count(), 2);
        leases.release("/a");
        leases.grant("holder2", "/a", 2).unwrap();
        assert_eq!(leases.path_count(), 2);
        leases.release("/b");
        assert_eq!(leases.path_count(), 1);
    }

    /// `FSNamesystem.startActiveServices` renews every lease (`FSNamesystem.java` 1464-1469).
    #[test]
    fn renew_all_moves_the_lease_clock_forward() {
        let mut leases = LeaseManager::new();
        leases.grant("ha-client", "/clock", 10).unwrap();
        leases.renew_all(25);
        assert_eq!(leases.last("ha-client"), Some(25));
    }

    /// Hadoop 3.5.0 `LeaseManager.renewLease` ignores an unknown holder.
    #[test]
    fn renew_unknown_holder_is_a_noop() {
        let mut leases = LeaseManager::new();
        leases.grant("holder", "/a", 10).unwrap();
        leases.renew("missing", 40).unwrap();
        assert_eq!(leases.last("holder"), Some(10));
        assert_eq!(leases.last("missing"), None);
        leases.renew("holder", 40).unwrap();
        assert_eq!(leases.last("holder"), Some(40));
    }
}
