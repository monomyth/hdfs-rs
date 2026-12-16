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

    pub fn renew(&mut self, holder: &str, now: u64) -> Result<(), HdfsError> {
        let lease = self
            .by_holder
            .get_mut(holder)
            .ok_or_else(|| HdfsError::NotFound(holder.to_string()))?;
        lease.last = now;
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
        now.saturating_sub(lease.last) >= self.soft_limit_ms
    }

    #[must_use]
    pub fn hard_expired(&self, now: u64) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for (holder, lease) in &self.by_holder {
            if now.saturating_sub(lease.last) >= self.hard_limit_ms {
                for path in &lease.paths {
                    out.push((holder.clone(), path.clone()));
                }
            }
        }
        out
    }
}
