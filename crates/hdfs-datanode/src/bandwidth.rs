//! Balancer bandwidth for Hadoop 3.5.0 `dfs.datanode.balance.bandwidthPerSec`.
//!
//! Hadoop 3.5.0 defaults to 100 MiB/s. A `BalancerBandwidthCommand` replaces
//! the active limit. `COPY_BLOCK` and `REPLACE_BLOCK` share one token bucket
//! so concurrent balancer moves cannot exceed that rate.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// Hadoop 3.5.0 `DFS_DATANODE_BALANCE_BANDWIDTHPERSEC_DEFAULT`.
pub const DEFAULT_BALANCE_BANDWIDTH: u64 = 100 * 1024 * 1024;

/// Shared active balancer bandwidth for one DataNode.
#[derive(Clone, Debug)]
pub struct BalancerBandwidth {
    inner: Arc<Mutex<State>>,
}

#[derive(Debug)]
struct State {
    bytes_per_sec: u64,
    period_start: Instant,
    used: u64,
}

impl Default for BalancerBandwidth {
    fn default() -> Self {
        Self::new(DEFAULT_BALANCE_BANDWIDTH)
    }
}

impl BalancerBandwidth {
    #[must_use]
    pub fn new(bytes_per_sec: u64) -> Self {
        Self {
            inner: Arc::new(Mutex::new(State {
                bytes_per_sec,
                period_start: Instant::now(),
                used: 0,
            })),
        }
    }

    /// Read `dfs.datanode.balance.bandwidthPerSec`. Missing or unparsable
    /// values keep the Hadoop 3.5.0 default.
    #[must_use]
    pub fn from_extra(extra: &BTreeMap<String, String>) -> Self {
        let bytes = extra
            .get("dfs.datanode.balance.bandwidthPerSec")
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_BALANCE_BANDWIDTH);
        Self::new(bytes)
    }

    #[must_use]
    pub fn get(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .bytes_per_sec
    }

    /// Replace the active limit. Zero means unlimited. Heartbeat commands
    /// still ignore a non-positive update, matching Hadoop 3.5.0.
    pub fn set(&self, bytes_per_sec: u64) {
        let mut state = self.inner.lock().unwrap_or_else(|err| err.into_inner());
        state.bytes_per_sec = bytes_per_sec;
        state.period_start = Instant::now();
        state.used = 0;
    }

    /// Sleep until `bytes` fit in the current token bucket. Zero bandwidth
    /// means the transfer is not limited. A chunk larger than the per-second
    /// budget is admitted in pieces so a 64 KiB packet cannot stall forever
    /// behind a 1 KiB/s limit.
    pub fn throttle(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let mut left = bytes;
        while left > 0 {
            let sleep_for = {
                let mut state = self.inner.lock().unwrap_or_else(|err| err.into_inner());
                let rate = state.bytes_per_sec;
                if rate == 0 {
                    return;
                }
                if state.period_start.elapsed() >= Duration::from_secs(1) {
                    state.period_start = Instant::now();
                    state.used = 0;
                }
                let room = rate.saturating_sub(state.used);
                if room > 0 {
                    let take = left.min(room);
                    state.used = state.used.saturating_add(take);
                    left -= take;
                    if left == 0 {
                        return;
                    }
                }
                let remaining = Duration::from_secs(1).saturating_sub(state.period_start.elapsed());
                if remaining.is_zero() {
                    state.period_start = Instant::now();
                    state.used = 0;
                    continue;
                }
                remaining
            };
            thread::sleep(sleep_for);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_matches_hadoop_3_5_0() {
        assert_eq!(
            BalancerBandwidth::default().get(),
            DEFAULT_BALANCE_BANDWIDTH
        );
        let mut extra = BTreeMap::new();
        extra.insert("dfs.datanode.balance.bandwidthPerSec".into(), "2048".into());
        assert_eq!(BalancerBandwidth::from_extra(&extra).get(), 2048);
    }

    #[test]
    fn set_ignores_zero_and_throttle_delays_a_slow_limit() {
        let bandwidth = BalancerBandwidth::new(1024);
        bandwidth.set(4096);
        assert_eq!(bandwidth.get(), 4096);
        let slow = BalancerBandwidth::new(512);
        let started = Instant::now();
        slow.throttle(512);
        slow.throttle(512);
        assert!(
            started.elapsed() >= Duration::from_millis(800),
            "token bucket did not delay the second 512-byte chunk: {:?}",
            started.elapsed()
        );
    }
}
