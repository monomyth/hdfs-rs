//! Lock-free per-call-site wait and hold histograms for the NameNode
//! namesystem `RwLock`. Fixed memory (~4 KiB), zero lock overhead, exposed
//! at `GET /lockstats` (with optional `?reset=1`).

use std::sync::atomic::{AtomicU64, Ordering};

/// Number of log2 microsecond histogram buckets:
/// bucket 0: < 1 us, bucket 1: 1..2 us, ..., bucket 15: >= 16384 us.
const BUCKETS: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum LockOp {
    Create = 0,
    AddBlock = 1,
    Complete = 2,
    Append = 3,
    Delete = 4,
    Rename = 5,
    Mkdirs = 6,
    UpdatePipeline = 7,
    Ibr = 8,
    Heartbeat = 9,
    BlockReport = 10,
    RenewLease = 11,
    OtherRpc = 12,
    Readonly = 13,
    LeaseMonitor = 14,
    Jmx = 15,
}

impl LockOp {
    const COUNT: usize = 16;

    const ALL: [Self; Self::COUNT] = [
        Self::Create,
        Self::AddBlock,
        Self::Complete,
        Self::Append,
        Self::Delete,
        Self::Rename,
        Self::Mkdirs,
        Self::UpdatePipeline,
        Self::Ibr,
        Self::Heartbeat,
        Self::BlockReport,
        Self::RenewLease,
        Self::OtherRpc,
        Self::Readonly,
        Self::LeaseMonitor,
        Self::Jmx,
    ];

    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::AddBlock => "addBlock",
            Self::Complete => "complete",
            Self::Append => "append",
            Self::Delete => "delete",
            Self::Rename => "rename",
            Self::Mkdirs => "mkdirs",
            Self::UpdatePipeline => "updatePipeline",
            Self::Ibr => "blockReceivedAndDeleted",
            Self::Heartbeat => "sendHeartbeat",
            Self::BlockReport => "blockReport",
            Self::RenewLease => "renewLease",
            Self::OtherRpc => "otherRpc",
            Self::Readonly => "readonlyRpc",
            Self::LeaseMonitor => "leaseMonitor",
            Self::Jmx => "jmx",
        }
    }

    #[must_use]
    pub fn from_rpc_method(method: &str) -> Self {
        match method {
            "create" => Self::Create,
            "addBlock" => Self::AddBlock,
            "complete" => Self::Complete,
            "append" => Self::Append,
            "delete" => Self::Delete,
            "rename" | "rename2" => Self::Rename,
            "mkdirs" => Self::Mkdirs,
            "updateBlockForPipeline" | "updatePipeline" => Self::UpdatePipeline,
            "blockReceivedAndDeleted" => Self::Ibr,
            "sendHeartbeat" => Self::Heartbeat,
            "blockReport" => Self::BlockReport,
            "renewLease" => Self::RenewLease,
            _ => Self::OtherRpc,
        }
    }
}

struct OpSlot {
    count: AtomicU64,
    wait_sum_us: AtomicU64,
    wait_max_us: AtomicU64,
    hold_sum_us: AtomicU64,
    hold_max_us: AtomicU64,
    wait_hist: [AtomicU64; BUCKETS],
    hold_hist: [AtomicU64; BUCKETS],
}

impl OpSlot {
    const fn new() -> Self {
        #[allow(clippy::declare_interior_mutable_const)]
        const ZERO: AtomicU64 = AtomicU64::new(0);
        Self {
            count: ZERO,
            wait_sum_us: ZERO,
            wait_max_us: ZERO,
            hold_sum_us: ZERO,
            hold_max_us: ZERO,
            wait_hist: [ZERO; BUCKETS],
            hold_hist: [ZERO; BUCKETS],
        }
    }

    fn record(&self, wait_us: u64, hold_us: u64) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.wait_sum_us.fetch_add(wait_us, Ordering::Relaxed);
        self.wait_max_us.fetch_max(wait_us, Ordering::Relaxed);
        self.hold_sum_us.fetch_add(hold_us, Ordering::Relaxed);
        self.hold_max_us.fetch_max(hold_us, Ordering::Relaxed);
        self.wait_hist[bucket(wait_us)].fetch_add(1, Ordering::Relaxed);
        self.hold_hist[bucket(hold_us)].fetch_add(1, Ordering::Relaxed);
    }

    fn reset(&self) {
        self.count.store(0, Ordering::Relaxed);
        self.wait_sum_us.store(0, Ordering::Relaxed);
        self.wait_max_us.store(0, Ordering::Relaxed);
        self.hold_sum_us.store(0, Ordering::Relaxed);
        self.hold_max_us.store(0, Ordering::Relaxed);
        for b in &self.wait_hist {
            b.store(0, Ordering::Relaxed);
        }
        for b in &self.hold_hist {
            b.store(0, Ordering::Relaxed);
        }
    }
}

static SLOTS: [OpSlot; LockOp::COUNT] = [
    OpSlot::new(),
    OpSlot::new(),
    OpSlot::new(),
    OpSlot::new(),
    OpSlot::new(),
    OpSlot::new(),
    OpSlot::new(),
    OpSlot::new(),
    OpSlot::new(),
    OpSlot::new(),
    OpSlot::new(),
    OpSlot::new(),
    OpSlot::new(),
    OpSlot::new(),
    OpSlot::new(),
    OpSlot::new(),
];

#[inline]
fn bucket(us: u64) -> usize {
    if us == 0 {
        0
    } else {
        let bit = (64 - us.leading_zeros()) as usize;
        bit.min(BUCKETS - 1)
    }
}

fn bucket_upper_us(idx: usize) -> u64 {
    if idx == 0 {
        0
    } else {
        1u64 << (idx - 1)
    }
}

fn percentile(hist: &[u64; BUCKETS], total: u64, pct: u64) -> u64 {
    if total == 0 {
        return 0;
    }
    let target = (total.saturating_mul(pct)).div_ceil(100);
    let mut acc = 0u64;
    for (idx, &n) in hist.iter().enumerate() {
        acc = acc.saturating_add(n);
        if acc >= target {
            return bucket_upper_us(idx);
        }
    }
    bucket_upper_us(BUCKETS - 1)
}

#[inline]
pub fn record(op: LockOp, wait_us: u64, hold_us: u64) {
    SLOTS[op as usize].record(wait_us, hold_us);
}

pub fn reset() {
    for slot in &SLOTS {
        slot.reset();
    }
}

#[must_use]
pub fn to_json() -> String {
    let mut out = String::from("{\n");
    for (i, &op) in LockOp::ALL.iter().enumerate() {
        let slot = &SLOTS[op as usize];
        let count = slot.count.load(Ordering::Relaxed);
        let wait_sum = slot.wait_sum_us.load(Ordering::Relaxed);
        let wait_max = slot.wait_max_us.load(Ordering::Relaxed);
        let hold_sum = slot.hold_sum_us.load(Ordering::Relaxed);
        let hold_max = slot.hold_max_us.load(Ordering::Relaxed);
        let mut wh = [0u64; BUCKETS];
        let mut hh = [0u64; BUCKETS];
        for b in 0..BUCKETS {
            wh[b] = slot.wait_hist[b].load(Ordering::Relaxed);
            hh[b] = slot.hold_hist[b].load(Ordering::Relaxed);
        }
        let wait_avg = wait_sum.checked_div(count).unwrap_or(0);
        let hold_avg = hold_sum.checked_div(count).unwrap_or(0);
        let comma = if i + 1 < LockOp::COUNT { "," } else { "" };
        out.push_str(&format!(
            "  \"{}\": {{\"count\":{},\"wait_sum_us\":{},\"wait_avg_us\":{},\"wait_p50_us\":{},\"wait_p95_us\":{},\"wait_p99_us\":{},\"wait_max_us\":{},\"hold_sum_us\":{},\"hold_avg_us\":{},\"hold_p50_us\":{},\"hold_p95_us\":{},\"hold_p99_us\":{},\"hold_max_us\":{}}}{}\n",
            op.name(),
            count,
            wait_sum,
            wait_avg,
            percentile(&wh, count, 50),
            percentile(&wh, count, 95),
            percentile(&wh, count, 99),
            wait_max,
            hold_sum,
            hold_avg,
            percentile(&hh, count, 50),
            percentile(&hh, count, 95),
            percentile(&hh, count, 99),
            hold_max,
            comma,
        ));
    }
    out.push_str("}\n");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lockstats_records_and_formats_json() {
        reset();
        record(LockOp::Ibr, 12, 34);
        record(LockOp::Ibr, 20, 50);
        let json = to_json();
        assert!(json.contains("\"blockReceivedAndDeleted\""), "{json}");
        assert!(json.contains("\"count\":2"), "{json}");
        assert!(json.contains("\"hold_max_us\":50"), "{json}");
    }
}
