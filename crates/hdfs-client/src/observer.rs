//! Client-side `ObserverReadProxyProvider` matching Hadoop 3.5.0.
//!
//! Routes `@ReadOnly(activeOnly = false)` calls to an Observer NameNode and
//! writes / `activeOnly = true` calls (`msync`, `getQuotaUsage`) to the Active
//! NameNode. Sends `msync` to Active before the first read (and periodically
//! when `dfs.client.failover.observer.auto-msync-period` is non-negative) so
//! the client's shared `ClientStateId` reflects Active's committed txid.
//! Falls back to Active on `ObserverRetryOnActiveException`, `StandbyException`,
//! `RetriableException`, or when no Observer is available.

use std::time::{Duration, Instant};

use hdfs_proto::vendor::hadoop::common::HaServiceStateProto;
use hdfs_proto::vendor::hadoop::hdfs::{
    HaServiceStateRequestProto, HaServiceStateResponseProto, MsyncRequestProto,
};
use hdfs_proto::HdfsError;
use prost::Message;

use crate::rpc::{in_nameservice, Peer, Rpc};

/// `ObserverReadProxyProvider.AUTO_MSYNC_PERIOD_DEFAULT = -1L`.
pub const AUTO_MSYNC_PERIOD_DEFAULT_MS: i64 = -1;
/// `ObserverReadProxyProvider.OBSERVER_PROBE_RETRY_PERIOD_DEFAULT = 600_000L` (10 min).
pub const OBSERVER_PROBE_RETRY_PERIOD_DEFAULT_MS: u64 = 600_000;

#[derive(Clone, Debug)]
pub struct ObserverConfig {
    /// `dfs.client.failover.observer.auto-msync-period` in milliseconds.
    /// Negative disables periodic auto-msync; 0 msyncs before every read.
    pub auto_msync_period_ms: i64,
    /// `dfs.client.failover.observer.probe.retry.period` in milliseconds.
    pub probe_retry_period_ms: u64,
}

impl Default for ObserverConfig {
    fn default() -> Self {
        Self {
            auto_msync_period_ms: AUTO_MSYNC_PERIOD_DEFAULT_MS,
            probe_retry_period_ms: OBSERVER_PROBE_RETRY_PERIOD_DEFAULT_MS,
        }
    }
}

/// `ClientProtocol` methods annotated `@ReadOnly(activeOnly = false)` in
/// Hadoop 3.5.0. `msync` and `getQuotaUsage` have `activeOnly = true` and
/// are intentionally excluded so they always route to Active.
#[must_use]
pub fn is_observer_read_method(method: &str) -> bool {
    matches!(
        method,
        "checkAccess"
            | "getAclStatus"
            | "getBatchedListing"
            | "getBlockLocations"
            | "getContentSummary"
            | "getCurrentEditLogTxid"
            | "getDataEncryptionKey"
            | "getDatanodeReport"
            | "getDatanodeStorageReport"
            | "getECBlockGroupStats"
            | "getECTopologyResultForPolicies"
            | "getEZForPath"
            | "getEditsFromTxid"
            | "getEnclosingRoot"
            | "getErasureCodingCodecs"
            | "getErasureCodingPolicies"
            | "getErasureCodingPolicy"
            | "getFileInfo"
            | "getFileLinkInfo"
            | "getFsReplicatedBlockStats"
            | "getFsStats"
            | "getHAServiceState"
            | "getLinkTarget"
            | "getListing"
            | "getLocatedFileInfo"
            | "getPreferredBlockSize"
            | "getServerDefaults"
            | "getSlowDatanodeReport"
            | "getSnapshotDiffReport"
            | "getSnapshotDiffReportListing"
            | "getSnapshotListing"
            | "getSnapshottableDirListing"
            | "getStoragePolicies"
            | "getStoragePolicy"
            | "getXAttrs"
            | "isFileClosed"
            | "listCacheDirectives"
            | "listCachePools"
            | "listCorruptFileBlocks"
            | "listEncryptionZones"
            | "listOpenFiles"
            | "listReencryptionStatus"
            | "listXAttrs"
    )
}

#[must_use]
pub fn is_observer_retry_on_active(err: &HdfsError) -> bool {
    matches!(
        err,
        HdfsError::Remote { class, .. } if class.ends_with("ObserverRetryOnActiveException")
    )
}

fn is_failover_err(err: &HdfsError) -> bool {
    match err {
        HdfsError::Remote { class, .. } => {
            class.ends_with("StandbyException")
                || class.ends_with("ObserverRetryOnActiveException")
                || class.ends_with("RetriableException")
        }
        HdfsError::Unanswered(_) | HdfsError::Protocol(_) => true,
        _ => false,
    }
}

/// Failover proxy that routes reads to an Observer NameNode and writes to the
/// Active NameNode, matching Hadoop 3.5.0 `ObserverReadProxyProvider`.
pub struct ObserverReadProxy<R> {
    peers: Vec<Peer<R>>,
    nameservice: String,
    config: ObserverConfig,
    msynced: bool,
    last_msync: Option<Instant>,
    observer_idx: Option<usize>,
    active_idx: Option<usize>,
    last_probe: Option<Instant>,
}

impl<R: Rpc> ObserverReadProxy<R> {
    #[must_use]
    pub fn new(peers: Vec<Peer<R>>, nameservice: String, config: ObserverConfig) -> Self {
        Self {
            peers,
            nameservice,
            config,
            msynced: false,
            last_msync: None,
            observer_idx: None,
            active_idx: None,
            last_probe: None,
        }
    }

    /// Explicitly synchronize the client's state ID with the Active NameNode.
    pub fn msync(&mut self) -> Result<(), HdfsError> {
        let req = MsyncRequestProto {}.encode_to_vec();
        let _ = self.call_active("msync", &req)?;
        self.msynced = true;
        self.last_msync = Some(Instant::now());
        Ok(())
    }

    fn auto_msync_if_necessary(&mut self) -> Result<(), HdfsError> {
        if !self.msynced {
            return self.msync();
        }
        if self.config.auto_msync_period_ms >= 0 {
            let period = Duration::from_millis(self.config.auto_msync_period_ms as u64);
            let due = self.last_msync.is_none_or(|t| t.elapsed() >= period);
            if due {
                self.msync()?;
            }
        }
        Ok(())
    }

    fn probe_peers(&mut self) {
        self.last_probe = Some(Instant::now());
        self.observer_idx = None;
        let req = HaServiceStateRequestProto {}.encode_to_vec();
        for (idx, peer) in self.peers.iter_mut().enumerate() {
            if !in_nameservice(&peer.nameservice, &self.nameservice) {
                continue;
            }
            if let Ok(resp) = peer.rpc.call("getHAServiceState", &req) {
                if let Ok(parsed) = HaServiceStateResponseProto::decode(resp.as_slice()) {
                    match HaServiceStateProto::try_from(parsed.state) {
                        Ok(HaServiceStateProto::Observer) => {
                            if self.observer_idx.is_none() {
                                self.observer_idx = Some(idx);
                            }
                        }
                        Ok(HaServiceStateProto::Active) => {
                            self.active_idx = Some(idx);
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    fn ensure_observer_probed(&mut self) {
        let should_probe = match self.last_probe {
            None => true,
            Some(t) => {
                self.observer_idx.is_none()
                    && t.elapsed() >= Duration::from_millis(self.config.probe_retry_period_ms)
            }
        };
        if should_probe {
            self.probe_peers();
        }
    }

    fn call_active(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
        if self.peers.is_empty() {
            return Err(HdfsError::InvalidArgument("no namenode address".into()));
        }
        // Try cached active peer first.
        if let Some(idx) = self.active_idx {
            if let Some(peer) = self.peers.get_mut(idx) {
                if in_nameservice(&peer.nameservice, &self.nameservice) {
                    match peer.rpc.call(method, request) {
                        Ok(body) => return Ok(body),
                        Err(err) if is_failover_err(&err) => {
                            self.active_idx = None;
                        }
                        Err(err) => return Err(err),
                    }
                }
            }
        }
        let mut last_err = None;
        let mut saw_peer = false;
        for (idx, peer) in self.peers.iter_mut().enumerate() {
            if !in_nameservice(&peer.nameservice, &self.nameservice) {
                continue;
            }
            saw_peer = true;
            match peer.rpc.call(method, request) {
                Ok(body) => {
                    self.active_idx = Some(idx);
                    return Ok(body);
                }
                Err(err) if is_failover_err(&err) => last_err = Some(err),
                Err(err) => return Err(err),
            }
        }
        if !saw_peer {
            return Err(HdfsError::InvalidArgument("no namenode address".into()));
        }
        Err(last_err.unwrap_or_else(|| HdfsError::Protocol("no active namenode".into())))
    }

    fn call_observer_or_active(
        &mut self,
        method: &str,
        request: &[u8],
    ) -> Result<Vec<u8>, HdfsError> {
        self.auto_msync_if_necessary()?;
        self.ensure_observer_probed();
        if let Some(obs_idx) = self.observer_idx {
            match self.peers[obs_idx].rpc.call(method, request) {
                Ok(body) => return Ok(body),
                Err(err) if is_observer_retry_on_active(&err) => {
                    // Keep observer_idx for future reads; retry this call on Active.
                    return self.call_active(method, request);
                }
                Err(err) if is_failover_err(&err) => {
                    // Observer failed or became standby/lagged; clear and fall back to Active.
                    self.observer_idx = None;
                    return self.call_active(method, request);
                }
                Err(err) => return Err(err),
            }
        }
        self.call_active(method, request)
    }
}

impl<R: Rpc> Rpc for ObserverReadProxy<R> {
    fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
        if method == "msync" {
            let body = self.call_active(method, request)?;
            self.msynced = true;
            self.last_msync = Some(Instant::now());
            return Ok(body);
        }
        if is_observer_read_method(method) {
            self.call_observer_or_active(method, request)
        } else {
            self.call_active(method, request)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::rc::Rc;

    struct MockNn {
        role: HaServiceStateProto,
        calls: Rc<RefCell<Vec<(String, String)>>>,
        id: String,
        retry_on_active_methods: Vec<String>,
    }

    impl Rpc for MockNn {
        fn call(&mut self, method: &str, _request: &[u8]) -> Result<Vec<u8>, HdfsError> {
            self.calls
                .borrow_mut()
                .push((self.id.clone(), method.to_string()));
            if method == "getHAServiceState" {
                return Ok(HaServiceStateResponseProto {
                    state: self.role as i32,
                }
                .encode_to_vec());
            }
            if self.role == HaServiceStateProto::Standby {
                return Err(HdfsError::Remote {
                    class: "org.apache.hadoop.ipc.StandbyException".into(),
                    message: "standby".into(),
                });
            }
            if self.role == HaServiceStateProto::Observer {
                if !is_observer_read_method(method)
                    || self.retry_on_active_methods.iter().any(|m| m == method)
                {
                    return Err(HdfsError::Remote {
                        class: "org.apache.hadoop.ipc.ObserverRetryOnActiveException".into(),
                        message: "retry on active".into(),
                    });
                }
                return Ok(b"from-observer".to_vec());
            }
            Ok(b"from-active".to_vec())
        }
    }

    fn make_proxy(
        calls: Rc<RefCell<Vec<(String, String)>>>,
        retry_methods: Vec<String>,
    ) -> ObserverReadProxy<MockNn> {
        let peers = vec![
            Peer {
                id: "nn1".into(),
                nameservice: "ns".into(),
                rpc: MockNn {
                    role: HaServiceStateProto::Standby,
                    calls: Rc::clone(&calls),
                    id: "nn1".into(),
                    retry_on_active_methods: Vec::new(),
                },
            },
            Peer {
                id: "nn2".into(),
                nameservice: "ns".into(),
                rpc: MockNn {
                    role: HaServiceStateProto::Active,
                    calls: Rc::clone(&calls),
                    id: "nn2".into(),
                    retry_on_active_methods: Vec::new(),
                },
            },
            Peer {
                id: "nn3".into(),
                nameservice: "ns".into(),
                rpc: MockNn {
                    role: HaServiceStateProto::Observer,
                    calls: Rc::clone(&calls),
                    id: "nn3".into(),
                    retry_on_active_methods: retry_methods,
                },
            },
        ];
        ObserverReadProxy::new(peers, "ns".into(), ObserverConfig::default())
    }

    #[test]
    fn reads_go_to_observer_after_initial_msync_and_writes_go_to_active() {
        let calls = Rc::new(RefCell::new(Vec::new()));
        let mut proxy = make_proxy(Rc::clone(&calls), Vec::new());

        let r1 = proxy.call("getFileInfo", &[]).unwrap();
        assert_eq!(r1, b"from-observer");
        let w1 = proxy.call("mkdirs", &[]).unwrap();
        assert_eq!(w1, b"from-active");
        // Second read should NOT re-msync when auto_msync_period_ms == -1.
        let r2 = proxy.call("getListing", &[]).unwrap();
        assert_eq!(r2, b"from-observer");
        // getQuotaUsage is @ReadOnly(activeOnly = true), so it routes to Active.
        let q = proxy.call("getQuotaUsage", &[]).unwrap();
        assert_eq!(q, b"from-active");

        let log = calls.borrow();
        let msync_count = log
            .iter()
            .filter(|(id, m)| id == "nn2" && m == "msync")
            .count();
        assert_eq!(msync_count, 1);
        assert!(log.iter().any(|(id, m)| id == "nn3" && m == "getFileInfo"));
        assert!(log.iter().any(|(id, m)| id == "nn3" && m == "getListing"));
        assert!(log.iter().any(|(id, m)| id == "nn2" && m == "mkdirs"));
        assert!(log
            .iter()
            .any(|(id, m)| id == "nn2" && m == "getQuotaUsage"));
    }

    #[test]
    fn observer_retry_on_active_retries_single_call_on_active_and_keeps_observer() {
        let calls = Rc::new(RefCell::new(Vec::new()));
        let mut proxy = make_proxy(Rc::clone(&calls), vec!["getBlockLocations".into()]);

        let blk = proxy.call("getBlockLocations", &[]).unwrap();
        assert_eq!(blk, b"from-active");
        let info = proxy.call("getFileInfo", &[]).unwrap();
        assert_eq!(info, b"from-observer");
    }
}
