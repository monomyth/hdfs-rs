//! Atomic metrics for HttpFS `/jmx` and `op=INSTRUMENTATION`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use serde_json::json;

pub struct HttpFsMetrics {
    started: Instant,
    pub total_requests: AtomicU64,
    pub total_errors: AtomicU64,
    pub bytes_read: AtomicU64,
    pub bytes_written: AtomicU64,
    pub ops_get: AtomicU64,
    pub ops_put: AtomicU64,
    pub ops_post: AtomicU64,
    pub ops_delete: AtomicU64,
}

impl HttpFsMetrics {
    #[must_use]
    pub fn new() -> Self {
        Self {
            started: Instant::now(),
            total_requests: AtomicU64::new(0),
            total_errors: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
            bytes_written: AtomicU64::new(0),
            ops_get: AtomicU64::new(0),
            ops_put: AtomicU64::new(0),
            ops_post: AtomicU64::new(0),
            ops_delete: AtomicU64::new(0),
        }
    }

    pub fn jmx_json(&self, qry: Option<&str>) -> String {
        let uptime_ms = self.started.elapsed().as_millis() as u64;
        let httpfs_bean = json!({
            "name": "Hadoop:service=HttpFS,name=HttpFSServerMetrics",
            "modelerType": "HttpFSServerMetrics",
            "BytesRead": self.bytes_read.load(Ordering::Relaxed),
            "BytesWritten": self.bytes_written.load(Ordering::Relaxed),
            "TotalRequests": self.total_requests.load(Ordering::Relaxed),
            "TotalErrors": self.total_errors.load(Ordering::Relaxed),
            "OpsGet": self.ops_get.load(Ordering::Relaxed),
            "OpsPut": self.ops_put.load(Ordering::Relaxed),
            "OpsPost": self.ops_post.load(Ordering::Relaxed),
            "OpsDelete": self.ops_delete.load(Ordering::Relaxed),
        });
        let runtime_bean = json!({
            "name": "java.lang:type=Runtime",
            "modelerType": "sun.management.RuntimeImpl",
            "Uptime": uptime_ms,
        });
        let beans: Vec<_> = [httpfs_bean, runtime_bean]
            .into_iter()
            .filter(|b| match qry {
                Some(q) if !q.is_empty() => {
                    let name = b.get("name").and_then(|v| v.as_str()).unwrap_or("");
                    name == q || name.contains(q)
                }
                _ => true,
            })
            .collect();
        serde_json::to_string_pretty(&json!({ "beans": beans }))
            .unwrap_or_else(|_| "{\"beans\":[]}".to_string())
    }

    pub fn instrumentation_json(&self) -> String {
        let uptime_ms = self.started.elapsed().as_millis() as u64;
        serde_json::to_string(&json!({
            "counters": {
                "httpfs": {
                    "requests": self.total_requests.load(Ordering::Relaxed),
                    "errors": self.total_errors.load(Ordering::Relaxed),
                    "get": self.ops_get.load(Ordering::Relaxed),
                    "put": self.ops_put.load(Ordering::Relaxed),
                    "post": self.ops_post.load(Ordering::Relaxed),
                    "delete": self.ops_delete.load(Ordering::Relaxed),
                }
            },
            "variables": {
                "httpfs": {
                    "bytes_read": self.bytes_read.load(Ordering::Relaxed),
                    "bytes_written": self.bytes_written.load(Ordering::Relaxed),
                    "uptime_ms": uptime_ms,
                }
            },
            "timers": {},
            "samplers": {}
        }))
        .unwrap_or_else(|_| "{}".to_string())
    }
}

impl Default for HttpFsMetrics {
    fn default() -> Self {
        Self::new()
    }
}
