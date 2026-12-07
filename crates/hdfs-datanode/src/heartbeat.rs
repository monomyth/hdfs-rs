//! Heartbeats on `DatanodeProtocol`.
//!
//! TODO(phase 1): sendHeartbeat on the Hadoop interval and read commands from
//! the response. Capacity fields are byte counts (`u64`).

#[derive(Debug)]
pub struct Heartbeat {
    interval_sec: u64,
}

impl Heartbeat {
    #[must_use]
    pub fn new(interval_sec: u64) -> Self {
        Self { interval_sec }
    }

    #[must_use]
    pub fn interval_sec(&self) -> u64 {
        self.interval_sec
    }

    pub const fn note() -> &'static str {
        "heartbeats are not sent yet"
    }
}
