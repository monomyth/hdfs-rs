//! NameNode block map and the DataNode protocol that fills it.
//!
//! Replica targets are the file's replication, which edits store from
//! `dfs.replication`. This module does not change that setting. Safe mode
//! follows `BlockManagerSafeMode` at Hadoop 3.5.0: the threshold is a
//! `float`, startup does not re-enter after it has left, and a positive
//! extension holds safe mode after the block count is met.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use hdfs_proto::{BlockId, HdfsError};

/// `DatanodeProtocol.NOTIFY`.
pub const ERROR_NOTIFY: u32 = 0;
/// `DatanodeProtocol.DISK_ERROR`. The node still has a volume.
pub const ERROR_DISK: u32 = 1;
/// `DatanodeProtocol.INVALID_BLOCK`.
pub const ERROR_INVALID_BLOCK: u32 = 2;
/// `DatanodeProtocol.FATAL_DISK_ERROR`. No volume left. Replicas are removed.
pub const ERROR_FATAL_DISK: u32 = 3;

/// `DNA_TRANSFER`.
#[cfg(test)]
const ACTION_TRANSFER: u32 = 1;
/// `DNA_INVALIDATE`.
#[cfg(test)]
const ACTION_INVALIDATE: u32 = 2;
/// `DNA_REGISTER`.
#[cfg(test)]
const ACTION_REGISTER: u32 = 4;

/// Default `dfs.namenode.replication.max-streams`.
const MAX_STREAMS: usize = 2;
/// Default `dfs.block.invalidate.limit`.
const INVALIDATE_LIMIT: usize = 1000;
/// Default `dfs.namenode.safemode.threshold-pct` (`0.999f`).
const DEFAULT_THRESHOLD: f32 = 0.999;
/// Default `dfs.namenode.replication.min`.
const DEFAULT_MIN_REPLICAS: u32 = 1;
/// Default `dfs.namenode.safemode.extension`, in milliseconds.
const DEFAULT_EXTENSION_MS: u64 = 30_000;
/// Default `dfs.namenode.reconstruction.pending.timeout-sec`, in milliseconds.
const DEFAULT_PENDING_MS: u64 = 300_000;
/// Default `dfs.namenode.heartbeat.recheck-interval`, in milliseconds.
const DEFAULT_RECHECK_MS: u64 = 300_000;
/// Default `dfs.heartbeat.interval`, in seconds.
const DEFAULT_HEARTBEAT_SEC: u64 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockChange {
    Receiving,
    Received,
    Deleted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DatanodeCommand {
    Transfer { block: u64, target: String },
    Invalidate { block: u64 },
    Register,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatanodeError {
    pub uuid: String,
    pub code: u32,
    pub message: String,
}

/// One replica in a block report: id, length, generation stamp.
pub type ReportedBlock = (u64, u64, u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Unset,
    Pending,
    Extension(u64),
    Off,
}

#[derive(Debug)]
struct Replica {
    storage: String,
    corrupt: bool,
}

#[derive(Debug)]
struct Pending {
    target: String,
    at: u64,
}

#[derive(Debug)]
struct Tracked {
    replication: u32,
    bytes: u64,
    stamp: u64,
    replicas: BTreeMap<String, Replica>,
    excess: BTreeSet<String>,
    pending: Vec<Pending>,
}

#[derive(Debug)]
struct Node {
    alive: bool,
    last: u64,
    reported: BTreeSet<String>,
    transfers: VecDeque<DatanodeCommand>,
    invalidates: VecDeque<u64>,
}

/// Block map, replica queues, and the DataNode protocol handlers.
#[derive(Debug)]
pub struct BlockManager {
    /// `dfs.replication` as loaded. Never written back.
    default_replication: u32,
    threshold: f32,
    min_replicas: u32,
    extension_ms: u64,
    pending_ms: u64,
    recheck_ms: u64,
    heartbeat_sec: u64,
    now_ms: u64,
    mode: Mode,
    queues_ready: bool,
    blocks: BTreeMap<u64, Tracked>,
    nodes: BTreeMap<String, Node>,
    errors: Vec<DatanodeError>,
}

/// The name `lib` already exports.
pub type BlockMap = BlockManager;

impl BlockManager {
    #[must_use]
    pub fn new(default_replication: u32) -> Self {
        Self {
            default_replication,
            threshold: DEFAULT_THRESHOLD,
            min_replicas: DEFAULT_MIN_REPLICAS,
            extension_ms: DEFAULT_EXTENSION_MS,
            pending_ms: DEFAULT_PENDING_MS,
            recheck_ms: DEFAULT_RECHECK_MS,
            heartbeat_sec: DEFAULT_HEARTBEAT_SEC,
            now_ms: 0,
            mode: Mode::Unset,
            queues_ready: false,
            blocks: BTreeMap::new(),
            nodes: BTreeMap::new(),
            errors: Vec::new(),
        }
    }

    /// Safe-mode threshold and the minimum live replicas that make a block safe.
    #[must_use]
    pub fn with_safemode(mut self, threshold: f32, min_replicas: u32) -> Self {
        self.threshold = threshold;
        self.min_replicas = min_replicas;
        self
    }

    /// `dfs.namenode.safemode.extension`. Zero leaves as soon as the count is met.
    #[must_use]
    pub fn with_extension_ms(mut self, extension_ms: u64) -> Self {
        self.extension_ms = extension_ms;
        self
    }

    /// Pending-transfer timeout. The default is 300 seconds.
    #[must_use]
    pub fn with_pending_timeout_ms(mut self, pending_ms: u64) -> Self {
        self.pending_ms = pending_ms;
        self
    }

    /// Heartbeat recheck and `dfs.heartbeat.interval`.
    /// Expire is `2 * recheck + 10s * interval`, the same formula as
    /// `DatanodeManager`.
    #[must_use]
    pub fn with_heartbeat(mut self, recheck_ms: u64, heartbeat_sec: u64) -> Self {
        self.recheck_ms = recheck_ms;
        self.heartbeat_sec = heartbeat_sec;
        self
    }

    /// Move the manual clock. The side-by-side sleeps the same amounts in Java.
    pub fn advance_ms(&mut self, ms: u64) {
        self.now_ms = self.now_ms.saturating_add(ms);
        self.tick();
    }

    #[must_use]
    pub fn default_replication(&self) -> u32 {
        self.default_replication
    }

    /// `(long)(total * threshold)` with Java's `float` multiply.
    #[must_use]
    pub fn blocks_needed(total: u64, threshold: f32) -> u64 {
        (total as f32 * threshold) as u64
    }

    pub const fn note() -> &'static str {
        "block map tracks replicas from the datanode protocol"
    }

    /// A block the namespace already owns. `replication` is the file's factor.
    /// Zero uses `dfs.replication`. Length and stamp of 0 accept any report.
    pub fn expect(&mut self, block: u64, replication: u32) {
        self.expect_meta(block, replication, 0, 0);
    }

    /// Same as [`expect`](Self::expect), with the length and generation stamp
    /// a live replica must match.
    pub fn expect_meta(&mut self, block: u64, replication: u32, bytes: u64, stamp: u64) {
        let replication = if replication == 0 {
            self.default_replication
        } else {
            replication
        };
        self.blocks.entry(block).or_insert(Tracked {
            replication,
            bytes,
            stamp,
            replicas: BTreeMap::new(),
            excess: BTreeSet::new(),
            pending: Vec::new(),
        });
    }

    /// `registerDatanode`. A dead node is registered again and can report.
    pub fn register_datanode(&mut self, uuid: &str) {
        if let Some(node) = self.nodes.get_mut(uuid) {
            node.alive = true;
            node.last = self.now_ms;
            return;
        }
        self.nodes.insert(
            uuid.to_string(),
            Node {
                alive: true,
                last: self.now_ms,
                reported: BTreeSet::new(),
                transfers: VecDeque::new(),
                invalidates: VecDeque::new(),
            },
        );
    }

    /// `sendHeartbeat`. An unknown or dead node is told to register.
    /// Safe mode returns no replication or invalidate commands and does not
    /// drain queues that were already built.
    pub fn send_heartbeat(&mut self, uuid: &str) -> Result<Vec<DatanodeCommand>, HdfsError> {
        self.tick();
        let safemode = self.in_safemode();
        let Some(node) = self.nodes.get_mut(uuid) else {
            return Ok(vec![DatanodeCommand::Register]);
        };
        if !node.alive {
            return Ok(vec![DatanodeCommand::Register]);
        }
        node.last = self.now_ms;
        if safemode {
            return Ok(Vec::new());
        }
        let mut commands = Vec::new();
        for _ in 0..MAX_STREAMS {
            if let Some(command) = node.transfers.pop_front() {
                commands.push(command);
            }
        }
        for _ in 0..INVALIDATE_LIMIT {
            if let Some(block) = node.invalidates.pop_front() {
                commands.push(DatanodeCommand::Invalidate { block });
            }
        }
        Ok(commands)
    }

    /// `blockReport`. The first report from a storage drops blocks the
    /// namespace does not own. A later report while safe mode is still on
    /// is discarded. After safe mode, an unknown block is invalidated.
    pub fn block_report(
        &mut self,
        uuid: &str,
        storage: &str,
        blocks: &[ReportedBlock],
    ) -> Result<(), HdfsError> {
        self.tick();
        self.require_alive(uuid)?;
        let first = !self
            .nodes
            .get(uuid)
            .is_some_and(|node| node.reported.contains(storage));
        if !first && self.in_safemode() {
            return Ok(());
        }
        if let Some(node) = self.nodes.get_mut(uuid) {
            node.reported.insert(storage.to_string());
        }
        if first {
            for &(id, bytes, stamp) in blocks {
                self.add_replica(uuid, storage, id, bytes, stamp, false);
            }
        } else {
            let reported: BTreeSet<u64> = blocks.iter().map(|item| item.0).collect();
            let known: Vec<u64> = self.blocks.keys().copied().collect();
            for id in known {
                let Some(block) = self.blocks.get_mut(&id) else {
                    continue;
                };
                let on_storage = block
                    .replicas
                    .get(uuid)
                    .is_some_and(|replica| replica.storage == storage);
                if on_storage && !reported.contains(&id) {
                    block.replicas.remove(uuid);
                    block.excess.remove(uuid);
                }
            }
            for &(id, bytes, stamp) in blocks {
                self.add_replica(uuid, storage, id, bytes, stamp, true);
            }
        }
        self.drop_satisfied_corrupt();
        self.tick();
        Ok(())
    }

    /// `blockReceivedAndDeleted`.
    pub fn block_received_and_deleted(
        &mut self,
        uuid: &str,
        storage: &str,
        block: u64,
        bytes: u64,
        stamp: u64,
        change: BlockChange,
    ) -> Result<(), HdfsError> {
        self.tick();
        self.require_alive(uuid)?;
        match change {
            BlockChange::Receiving => Ok(()),
            BlockChange::Received => {
                self.add_replica(uuid, storage, block, bytes, stamp, true);
                self.drop_satisfied_corrupt();
                self.tick();
                Ok(())
            }
            BlockChange::Deleted => {
                if let Some(tracked) = self.blocks.get_mut(&block) {
                    tracked.replicas.remove(uuid);
                    tracked.excess.remove(uuid);
                }
                Ok(())
            }
        }
    }

    /// `errorReport`. `FATAL_DISK_ERROR` removes the node's replicas so the
    /// block can be reconstructed.
    pub fn error_report(&mut self, uuid: &str, code: u32, message: &str) {
        self.errors.push(DatanodeError {
            uuid: uuid.to_string(),
            code,
            message: message.to_string(),
        });
        match code {
            ERROR_NOTIFY | ERROR_DISK | ERROR_INVALID_BLOCK => {}
            ERROR_FATAL_DISK => self.kill_node(uuid),
            _ => {}
        }
    }

    /// Drop pending transfers that have waited out the timeout, then queue
    /// under- and over-replicated work. Safe mode does not hand commands to
    /// datanodes; the under count is still recorded once queues are live.
    pub fn schedule(&mut self) {
        self.tick();
        self.expire_pending();
        if self.in_safemode() {
            return;
        }
        let ids: Vec<u64> = self.blocks.keys().copied().collect();
        for id in ids {
            self.schedule_one(id);
        }
    }

    /// Remove nodes that missed the heartbeat expire interval, and their replicas.
    pub fn expire_dead(&mut self) {
        self.tick();
        let expire = self.expire_ms();
        let now = self.now_ms;
        let dead: Vec<String> = self
            .nodes
            .iter()
            .filter(|(_, node)| node.alive && now.saturating_sub(node.last) >= expire)
            .map(|(uuid, _)| uuid.clone())
            .collect();
        for uuid in dead {
            self.kill_node(&uuid);
        }
    }

    #[must_use]
    pub fn in_safemode(&self) -> bool {
        match self.mode {
            Mode::Off => false,
            Mode::Extension(until) => self.now_ms < until,
            Mode::Pending | Mode::Unset => !self.thresholds_met(),
        }
    }

    /// Blocks still short of the file's replication after pending transfers.
    /// Zero until safe mode has initialized the queues.
    #[must_use]
    pub fn under_replicated(&self) -> usize {
        if !self.queues_ready {
            return 0;
        }
        self.blocks
            .values()
            .filter(|block| block.live_count() + block.pending.len() < block.replication as usize)
            .count()
    }

    /// Blocks with at least one excess replica.
    #[must_use]
    pub fn excess_blocks(&self) -> usize {
        self.blocks
            .values()
            .filter(|block| !block.excess.is_empty())
            .count()
    }

    /// Live replicas. Excess and corrupt replicas are stored but are not live.
    #[must_use]
    pub fn live_replicas(&self, block: u64) -> usize {
        self.blocks
            .get(&block)
            .map(Tracked::live_count)
            .unwrap_or(0)
    }

    /// Every node that still holds the block, excess and corrupt included.
    #[must_use]
    pub fn holders(&self, block: u64) -> Vec<String> {
        self.blocks
            .get(&block)
            .map(|tracked| tracked.replicas.keys().cloned().collect())
            .unwrap_or_default()
    }

    #[must_use]
    pub fn node_alive(&self, uuid: &str) -> Option<bool> {
        self.nodes.get(uuid).map(|node| node.alive)
    }

    #[must_use]
    pub fn errors(&self) -> &[DatanodeError] {
        &self.errors
    }

    pub fn locations(&self, block: BlockId) -> Result<(), HdfsError> {
        if self.blocks.contains_key(&block.get()) {
            Ok(())
        } else {
            Err(HdfsError::Protocol(format!(
                "block {} is not in the block map",
                block.get()
            )))
        }
    }

    fn expire_ms(&self) -> u64 {
        self.recheck_ms.saturating_mul(2) + 10 * 1000 * self.heartbeat_sec
    }

    fn thresholds_met(&self) -> bool {
        let total = self.blocks.len() as u64;
        let needed = Self::blocks_needed(total, self.threshold);
        let safe = self
            .blocks
            .values()
            .filter(|block| block.live_count() >= self.min_replicas as usize)
            .count() as u64;
        safe >= needed
    }

    fn tick(&mut self) {
        if self.mode == Mode::Unset {
            self.mode = if self.thresholds_met() {
                Mode::Off
            } else {
                Mode::Pending
            };
            if self.mode == Mode::Off {
                self.queues_ready = true;
            }
        }
        if self.mode == Mode::Pending && self.thresholds_met() {
            let total = self.blocks.len() as u64;
            if total > 0 && self.extension_ms > 0 {
                self.mode = Mode::Extension(self.now_ms.saturating_add(self.extension_ms));
            } else {
                self.mode = Mode::Off;
            }
            self.queues_ready = true;
        }
        if let Mode::Extension(until) = self.mode {
            if self.now_ms >= until {
                self.mode = Mode::Off;
            }
        }
    }

    fn add_replica(
        &mut self,
        uuid: &str,
        storage: &str,
        id: u64,
        bytes: u64,
        stamp: u64,
        invalidate_unknown: bool,
    ) {
        let Some(block) = self.blocks.get_mut(&id) else {
            if invalidate_unknown && !self.in_safemode() {
                self.queue_invalidate(uuid, id);
            }
            return;
        };
        let corrupt = block.bytes != 0 && (block.bytes != bytes || block.stamp != stamp);
        block.replicas.insert(
            uuid.to_string(),
            Replica {
                storage: storage.to_string(),
                corrupt,
            },
        );
    }

    fn drop_satisfied_corrupt(&mut self) {
        for block in self.blocks.values_mut() {
            if block.live_count() < block.replication as usize {
                continue;
            }
            block.replicas.retain(|_, replica| !replica.corrupt);
        }
    }

    fn kill_node(&mut self, uuid: &str) {
        let ids: Vec<u64> = self.blocks.keys().copied().collect();
        for id in ids {
            if let Some(block) = self.blocks.get_mut(&id) {
                block.replicas.remove(uuid);
                block.excess.remove(uuid);
            }
        }
        if let Some(node) = self.nodes.get_mut(uuid) {
            node.alive = false;
            node.transfers.clear();
            node.invalidates.clear();
        }
    }

    fn expire_pending(&mut self) {
        let now = self.now_ms;
        let timeout = self.pending_ms;
        for block in self.blocks.values_mut() {
            block
                .pending
                .retain(|pending| now.saturating_sub(pending.at) < timeout);
        }
    }

    fn schedule_one(&mut self, id: u64) {
        let Some(block) = self.blocks.get(&id) else {
            return;
        };
        let live = block.live_count();
        let pending = block.pending.len();
        let replication = block.replication;
        if live + pending < replication as usize {
            if let Some(target) = self.transfer_target(id) {
                if let Some(source) = self.transfer_source(id) {
                    self.enqueue_transfer(&source, id, &target);
                }
            }
        }
        while self.live_replicas(id) > replication as usize {
            let Some(victim) = self.excess_victim(id) else {
                break;
            };
            if let Some(block) = self.blocks.get_mut(&id) {
                block.excess.insert(victim.clone());
            }
            self.queue_invalidate(&victim, id);
        }
    }

    fn transfer_source(&self, id: u64) -> Option<String> {
        let block = self.blocks.get(&id)?;
        block
            .replicas
            .iter()
            .find(|(uuid, replica)| {
                !replica.corrupt && !block.excess.contains(*uuid) && self.is_alive(uuid)
            })
            .map(|(uuid, _)| uuid.clone())
    }

    fn transfer_target(&self, id: u64) -> Option<String> {
        let block = self.blocks.get(&id)?;
        let pending: BTreeSet<&str> = block
            .pending
            .iter()
            .map(|item| item.target.as_str())
            .collect();
        self.nodes
            .iter()
            .find(|(uuid, node)| {
                node.alive
                    && !block.replicas.contains_key(*uuid)
                    && !pending.contains(uuid.as_str())
            })
            .map(|(uuid, _)| uuid.clone())
    }

    fn excess_victim(&self, id: u64) -> Option<String> {
        let block = self.blocks.get(&id)?;
        block
            .replicas
            .iter()
            .find(|(uuid, replica)| {
                !replica.corrupt && !block.excess.contains(*uuid) && self.is_alive(uuid)
            })
            .map(|(uuid, _)| uuid.clone())
    }

    fn enqueue_transfer(&mut self, source: &str, block: u64, target: &str) {
        let now = self.now_ms;
        let Some(node) = self.nodes.get_mut(source) else {
            return;
        };
        if node.transfers.len() >= MAX_STREAMS {
            return;
        }
        if node.transfers.iter().any(|command| match command {
            DatanodeCommand::Transfer { block: queued, .. } => *queued == block,
            DatanodeCommand::Invalidate { .. } | DatanodeCommand::Register => false,
        }) {
            return;
        }
        node.transfers.push_back(DatanodeCommand::Transfer {
            block,
            target: target.to_string(),
        });
        if let Some(tracked) = self.blocks.get_mut(&block) {
            tracked.pending.push(Pending {
                target: target.to_string(),
                at: now,
            });
        }
    }

    fn queue_invalidate(&mut self, uuid: &str, block: u64) {
        if self.in_safemode() {
            return;
        }
        let Some(node) = self.nodes.get_mut(uuid) else {
            return;
        };
        if node.invalidates.contains(&block) {
            return;
        }
        node.invalidates.push_back(block);
    }

    fn require_alive(&self, uuid: &str) -> Result<(), HdfsError> {
        match self.nodes.get(uuid) {
            Some(node) if node.alive => Ok(()),
            Some(_) => Err(HdfsError::Protocol(format!("{uuid} is not alive"))),
            None => Err(HdfsError::Protocol(format!("{uuid} is not registered"))),
        }
    }

    fn is_alive(&self, uuid: &str) -> bool {
        self.nodes.get(uuid).is_some_and(|node| node.alive)
    }
}

impl Tracked {
    fn live_count(&self) -> usize {
        self.replicas
            .iter()
            .filter(|(uuid, replica)| !replica.corrupt && !self.excess.contains(*uuid))
            .count()
    }
}

/// The same calls `DnState` makes against a local NameNode, as text lines.
#[cfg(test)]
fn datanode_protocol_trace() -> String {
    let mut lines = Vec::new();
    opening(&mut lines);
    lifecycle(&mut lines);
    lines.join("\n") + "\n"
}

#[cfg(test)]
fn opening(lines: &mut Vec<String>) {
    const A: u64 = 1_073_741_825;
    const B: u64 = 1_073_741_826;
    const STRAY: u64 = 1_073_741_999;
    let mut blocks = BlockManager::new(3)
        .with_safemode(1.0, 1)
        .with_extension_ms(0);
    blocks.expect(A, 2);
    blocks.expect(B, 2);
    dump(
        &blocks,
        "startup",
        &[A, B],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks.register_datanode("dn-a");
    blocks.register_datanode("dn-b");
    blocks.register_datanode("dn-c");
    dump(
        &blocks,
        "registered",
        &[A, B],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks
        .block_report("dn-a", "stor-a", &[(A, 10, 1001), (B, 4, 1002)])
        .unwrap();
    blocks.schedule();
    dump(
        &blocks,
        "one-replica",
        &[A, B],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    commands(&mut blocks, "one-replica", &["dn-a"], lines);
    blocks
        .block_report("dn-b", "stor-b", &[(A, 10, 1001), (B, 4, 1002)])
        .unwrap();
    blocks.schedule();
    dump(
        &blocks,
        "replicated",
        &[A, B],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    commands(&mut blocks, "replicated", &["dn-a", "dn-b"], lines);
    blocks
        .block_report("dn-c", "stor-c", &[(A, 10, 1001)])
        .unwrap();
    blocks.schedule();
    dump(&blocks, "over", &[A, B], &["dn-a", "dn-b", "dn-c"], lines);
    commands(&mut blocks, "over", &["dn-a", "dn-b", "dn-c"], lines);
    blocks
        .block_received_and_deleted("dn-c", "stor-c", A, 10, 1001, BlockChange::Deleted)
        .unwrap();
    blocks.schedule();
    dump(
        &blocks,
        "deleted",
        &[A, B],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    commands(&mut blocks, "deleted", &["dn-c"], lines);
    blocks
        .block_report(
            "dn-a",
            "stor-a",
            &[(A, 10, 1001), (B, 4, 1002), (STRAY, 1, 1001)],
        )
        .unwrap();
    blocks.schedule();
    dump(&blocks, "stray", &[A, B], &["dn-a", "dn-b", "dn-c"], lines);
    commands(&mut blocks, "stray", &["dn-a"], lines);
    blocks.error_report("dn-a", ERROR_NOTIFY, "notify-a");
    blocks.error_report("dn-b", ERROR_DISK, "disk-b");
    blocks.error_report("dn-c", ERROR_FATAL_DISK, "fatal-c");
    dump(&blocks, "errors", &[A, B], &["dn-a", "dn-b", "dn-c"], lines);
}

#[cfg(test)]
fn lifecycle(lines: &mut Vec<String>) {
    const C: u64 = 1_073_741_830;
    const D: u64 = 1_073_741_831;
    const STRAY: u64 = 1_073_741_990;
    let mut blocks = BlockManager::new(3)
        .with_safemode(1.0, 1)
        .with_extension_ms(200)
        .with_pending_timeout_ms(1000)
        .with_heartbeat(200, 0);
    blocks.expect_meta(C, 1, 10, 1001);
    blocks.expect_meta(D, 2, 8, 2000);
    lines.push(format!(
        "STATE float-threshold total=17001 needed={}",
        BlockManager::blocks_needed(17001, 0.999)
    ));
    commands(&mut blocks, "unregistered", &["dn-z"], lines);
    blocks.register_datanode("dn-a");
    blocks.register_datanode("dn-b");
    blocks.register_datanode("dn-c");
    dump(
        &blocks,
        "life-registered",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks
        .block_report(
            "dn-a",
            "stor-a",
            &[(C, 10, 1001), (D, 8, 2000), (STRAY, 1, 1)],
        )
        .unwrap();
    blocks.schedule();
    dump(
        &blocks,
        "life-extension",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    commands(&mut blocks, "life-extension", &["dn-a"], lines);
    blocks
        .block_report("dn-a", "stor-a", &[(C, 10, 1001)])
        .unwrap();
    dump(
        &blocks,
        "life-discarded",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    commands(&mut blocks, "life-discarded", &["dn-a"], lines);
    blocks.advance_ms(800);
    blocks.schedule();
    dump(
        &blocks,
        "life-left",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks
        .block_report(
            "dn-a",
            "stor-a",
            &[(C, 10, 1001), (D, 8, 2000), (STRAY, 1, 1)],
        )
        .unwrap();
    blocks.schedule();
    dump(
        &blocks,
        "life-invalidate",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    commands(&mut blocks, "life-invalidate", &["dn-a"], lines);
    blocks.schedule();
    commands(&mut blocks, "life-pending", &["dn-a"], lines);
    blocks.advance_ms(1500);
    blocks.schedule();
    commands(&mut blocks, "life-retry", &["dn-a"], lines);
    blocks
        .block_report("dn-c", "stor-c", &[(D, 1, 2000)])
        .unwrap();
    dump(
        &blocks,
        "life-mismatch",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks
        .block_report("dn-b", "stor-b", &[(D, 8, 2000)])
        .unwrap();
    dump(
        &blocks,
        "life-held",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks.error_report("dn-b", ERROR_FATAL_DISK, "fatal-b");
    blocks.schedule();
    dump(
        &blocks,
        "life-fatal",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    commands(&mut blocks, "life-fatal", &["dn-a"], lines);
    blocks.register_datanode("dn-b");
    dump(
        &blocks,
        "life-revive",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks
        .block_report("dn-b", "stor-b", &[(D, 8, 2000)])
        .unwrap();
    dump(
        &blocks,
        "life-reregister",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks
        .block_received_and_deleted("dn-a", "stor-a", C, 10, 1001, BlockChange::Deleted)
        .unwrap();
    blocks.schedule();
    dump(
        &blocks,
        "life-stays-off",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    blocks.register_datanode("dn-x");
    blocks
        .block_report("dn-x", "stor-x", &[(C, 10, 1001)])
        .unwrap();
    blocks.advance_ms(600);
    let _ = blocks.send_heartbeat("dn-a");
    let _ = blocks.send_heartbeat("dn-b");
    let _ = blocks.send_heartbeat("dn-c");
    blocks.expire_dead();
    dump(
        &blocks,
        "life-expire",
        &[C, D],
        &["dn-a", "dn-b", "dn-c"],
        lines,
    );
    let alive = match blocks.node_alive("dn-x") {
        None => "absent",
        Some(true) => "true",
        Some(false) => "false",
    };
    lines.push(format!("STATE life-expire node dn-x alive={alive}"));
}

/// Placement among equally good nodes is random in
/// `BlockPlacementPolicyDefault`. A transfer target of `dn-b` or `dn-c` is
/// a node that does not already store the block.
#[cfg(test)]
fn normalize_targets(text: &str) -> String {
    let mut lines = Vec::new();
    for line in text.lines() {
        let mut parts: Vec<&str> = line.split(' ').collect();
        if parts.len() == 7
            && parts[0] == "STATE"
            && parts[2] == "cmd"
            && parts[4] == "1"
            && (parts[6] == "dn-b" || parts[6] == "dn-c")
        {
            parts[6] = "TARGET";
            lines.push(parts.join(" "));
        } else {
            lines.push(line.to_string());
        }
    }
    lines.join("\n") + "\n"
}

#[cfg(test)]
fn dump(blocks: &BlockManager, step: &str, ids: &[u64], nodes: &[&str], lines: &mut Vec<String>) {
    lines.push(format!(
        "STATE {step} safemode={} under={} excess={}",
        blocks.in_safemode(),
        blocks.under_replicated(),
        blocks.excess_blocks()
    ));
    for id in ids {
        lines.push(format!(
            "STATE {step} block {id} replicas={} dns={}",
            blocks.live_replicas(*id),
            blocks.holders(*id).join(",")
        ));
    }
    for uuid in nodes {
        let alive = match blocks.node_alive(uuid) {
            None => "absent".to_string(),
            Some(value) => value.to_string(),
        };
        lines.push(format!("STATE {step} node {uuid} alive={alive}"));
    }
}

#[cfg(test)]
fn commands(blocks: &mut BlockManager, step: &str, nodes: &[&str], lines: &mut Vec<String>) {
    for uuid in nodes {
        let mut any = false;
        for _ in 0..4 {
            let queued = blocks.send_heartbeat(uuid).unwrap_or_default();
            if queued.is_empty() {
                break;
            }
            any = true;
            let mut registered = false;
            for command in queued {
                if matches!(command, DatanodeCommand::Register) {
                    registered = true;
                }
                lines.push(match command {
                    DatanodeCommand::Transfer { block, target } => {
                        format!("STATE {step} cmd {uuid} {ACTION_TRANSFER} {block} {target}")
                    }
                    DatanodeCommand::Invalidate { block } => {
                        format!("STATE {step} cmd {uuid} {ACTION_INVALIDATE} {block} ")
                    }
                    DatanodeCommand::Register => {
                        format!("STATE {step} cmd {uuid} {ACTION_REGISTER} register")
                    }
                });
            }
            if registered {
                break;
            }
        }
        if !any {
            lines.push(format!("STATE {step} cmd {uuid} none"));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn datanode_protocol_matches_java() {
        let trace = normalize_targets(&datanode_protocol_trace());
        let fixture = normalize_targets(include_str!("../harness/dn-state.txt"));
        assert_eq!(trace, fixture);
        if let Ok(path) = std::env::var("HDFS_DN_JAVA") {
            let java = std::fs::read_to_string(&path).unwrap();
            assert_eq!(trace, normalize_targets(&java), "java state in {path}");
        }
    }

    #[test]
    fn replication_setting_is_only_read() {
        let blocks = BlockManager::new(3);
        assert_eq!(blocks.default_replication(), 3);
        assert!(!blocks.in_safemode());
    }

    #[test]
    fn one_block_at_the_default_threshold_is_already_met() {
        // (long)(1 * 0.999f) == 0, so the block threshold is already met.
        let mut blocks = BlockManager::new(3);
        blocks.expect(1, 3);
        assert!(!blocks.in_safemode());
        assert_eq!(BlockManager::blocks_needed(17001, 0.999), 16984);
    }

    #[test]
    fn safe_mode_does_not_return_after_the_threshold() {
        let mut blocks = BlockManager::new(3)
            .with_safemode(1.0, 1)
            .with_extension_ms(0);
        blocks.expect(7, 1);
        assert!(blocks.in_safemode());
        blocks.register_datanode("dn-a");
        blocks
            .block_received_and_deleted("dn-a", "stor", 7, 1, 1, BlockChange::Received)
            .unwrap();
        assert_eq!(blocks.live_replicas(7), 1);
        assert!(!blocks.in_safemode());
        blocks
            .block_received_and_deleted("dn-a", "stor", 7, 1, 1, BlockChange::Deleted)
            .unwrap();
        assert_eq!(blocks.live_replicas(7), 0);
        assert!(!blocks.in_safemode());
        assert_eq!(blocks.under_replicated(), 1);
    }

    #[test]
    fn heartbeat_returns_at_most_two_transfers() {
        let mut blocks = BlockManager::new(3)
            .with_safemode(1.0, 1)
            .with_extension_ms(0);
        for id in 1..=3 {
            blocks.expect(id, 2);
        }
        blocks.register_datanode("dn-a");
        blocks.register_datanode("dn-b");
        blocks
            .block_report("dn-a", "stor", &[(1, 1, 1), (2, 1, 1), (3, 1, 1)])
            .unwrap();
        assert!(!blocks.in_safemode());
        blocks.schedule();
        let first = blocks.send_heartbeat("dn-a").unwrap();
        assert_eq!(first.len(), 2);
        assert!(matches!(first[0], DatanodeCommand::Transfer { .. }));
        blocks.schedule();
        let second = blocks.send_heartbeat("dn-a").unwrap();
        assert_eq!(second.len(), 1);
    }

    #[test]
    fn fatal_disk_removes_replicas_and_register_revives_the_node() {
        let mut blocks = BlockManager::new(3)
            .with_safemode(1.0, 1)
            .with_extension_ms(0);
        blocks.expect_meta(9, 2, 4, 3);
        blocks.register_datanode("dn-a");
        blocks.register_datanode("dn-b");
        blocks.block_report("dn-a", "stor-a", &[(9, 4, 3)]).unwrap();
        blocks.block_report("dn-b", "stor-b", &[(9, 4, 3)]).unwrap();
        assert_eq!(blocks.live_replicas(9), 2);
        blocks.error_report("dn-b", ERROR_FATAL_DISK, "gone");
        assert_eq!(blocks.node_alive("dn-b"), Some(false));
        assert_eq!(blocks.live_replicas(9), 1);
        assert_eq!(blocks.holders(9), vec!["dn-a".to_string()]);
        let again = blocks.send_heartbeat("dn-b").unwrap();
        assert_eq!(again, vec![DatanodeCommand::Register]);
        blocks.register_datanode("dn-b");
        assert_eq!(blocks.node_alive("dn-b"), Some(true));
        blocks.block_report("dn-b", "stor-b", &[(9, 4, 3)]).unwrap();
        assert_eq!(blocks.live_replicas(9), 2);
    }
}
