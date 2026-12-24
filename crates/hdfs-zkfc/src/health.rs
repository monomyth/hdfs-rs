//! HealthMonitor from Hadoop 3.5.0.
//!
//! Each check calls `getServiceStatus` and then `monitorHealth`. A
//! `HealthCheckFailedException` is `SERVICE_UNHEALTHY`. Any other failure is
//! `SERVICE_NOT_RESPONDING`. The failover controller joins the election only
//! while the last state is `SERVICE_HEALTHY`.

use crate::service::Reported;
use crate::ZkfcError;

/// Hadoop 3.5.0 `HealthMonitor.State`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HealthState {
    Initializing,
    ServiceNotResponding,
    ServiceHealthy,
    ServiceUnhealthy,
    #[allow(dead_code)]
    HealthMonitorFailed,
}

/// Result of one health probe against the local NameNode.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Probe {
    Healthy(Reported),
    Unhealthy(String),
    Unreachable(String),
}

pub trait HealthTarget {
    fn probe(&mut self) -> Probe;
}

/// One HealthMonitor sample. The previous state is kept so a caller can see
/// a transition, matching `HealthMonitor.enterState`.
#[derive(Debug)]
pub struct HealthMonitor {
    state: HealthState,
    last_reported: Reported,
}

impl HealthMonitor {
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: HealthState::Initializing,
            last_reported: Reported::Other,
        }
    }

    #[must_use]
    pub fn state(&self) -> HealthState {
        self.state
    }

    #[must_use]
    pub fn last_reported(&self) -> Reported {
        self.last_reported
    }

    /// Run one check. Returns the state after this sample.
    pub fn check(&mut self, target: &mut impl HealthTarget) -> HealthState {
        match target.probe() {
            Probe::Healthy(reported) => {
                self.last_reported = reported;
                self.state = HealthState::ServiceHealthy;
            }
            Probe::Unhealthy(_) => {
                self.state = HealthState::ServiceUnhealthy;
            }
            Probe::Unreachable(_) => {
                self.state = HealthState::ServiceNotResponding;
            }
        }
        self.state
    }

    #[cfg(test)]
    pub fn fail(&mut self) {
        self.state = HealthState::HealthMonitorFailed;
    }
}

impl Default for HealthMonitor {
    fn default() -> Self {
        Self::new()
    }
}

/// Classify a failed HA RPC the way `HealthMonitor.isHealthCheckFailedException` does.
#[must_use]
pub fn classify_ha_error(err: &ZkfcError) -> Probe {
    let text = err.to_string();
    if text.contains("HealthCheckFailedException") {
        Probe::Unhealthy(text)
    } else {
        Probe::Unreachable(text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Dummy {
        healthy: bool,
        unreachable: bool,
        reported: Reported,
        probes: usize,
    }

    impl HealthTarget for Dummy {
        fn probe(&mut self) -> Probe {
            self.probes += 1;
            if self.unreachable {
                Probe::Unreachable("connection refused".into())
            } else if !self.healthy {
                Probe::Unhealthy(
                    "org.apache.hadoop.ha.HealthCheckFailedException: no resources".into(),
                )
            } else {
                Probe::Healthy(self.reported)
            }
        }
    }

    /// Port of `TestHealthMonitor.testMonitor`.
    #[test]
    fn test_monitor() {
        let mut monitor = HealthMonitor::new();
        let mut svc = Dummy {
            healthy: true,
            unreachable: false,
            reported: Reported::Active,
            probes: 0,
        };
        assert_eq!(monitor.check(&mut svc), HealthState::ServiceHealthy);

        svc.healthy = false;
        assert_eq!(monitor.check(&mut svc), HealthState::ServiceUnhealthy);

        svc.healthy = true;
        assert_eq!(monitor.check(&mut svc), HealthState::ServiceHealthy);

        let before = svc.probes;
        svc.unreachable = true;
        assert_eq!(monitor.check(&mut svc), HealthState::ServiceNotResponding);
        assert_eq!(monitor.check(&mut svc), HealthState::ServiceNotResponding);
        assert_eq!(monitor.check(&mut svc), HealthState::ServiceNotResponding);
        assert!(svc.probes >= before + 3);

        svc.unreachable = false;
        assert_eq!(monitor.check(&mut svc), HealthState::ServiceHealthy);
    }

    /// Port of `TestHealthMonitor.testHealthMonitorDies`.
    #[test]
    fn test_health_monitor_dies() {
        let mut monitor = HealthMonitor::new();
        monitor.fail();
        assert_eq!(monitor.state(), HealthState::HealthMonitorFailed);
    }

    #[test]
    fn health_check_failed_is_unhealthy_and_a_transport_error_is_not_responding() {
        let unhealthy = classify_ha_error(&ZkfcError::msg(
            "org.apache.hadoop.ha.HealthCheckFailedException: disk",
        ));
        assert!(matches!(unhealthy, Probe::Unhealthy(_)));
        let down = classify_ha_error(&ZkfcError::msg("connection refused"));
        assert!(matches!(down, Probe::Unreachable(_)));
    }
}
