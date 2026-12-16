//! NameNode block map and the DataNode protocol that fills it.
//!
//! Replica targets are the file's replication, which edits store from
//! `dfs.replication`. This module does not change that setting. Safe mode
//! follows `BlockManagerSafeMode`: a block is safe once it has
//! `dfs.namenode.replication.min` live replicas (default 1), and the
//! threshold count is `(total as f64 * threshold) as u64`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use hdfs_proto::{BlockId, HdfsError};

/// `DatanodeProtocol.NOTIFY`.
pub const ERROR_NOTIFY: u32 = 0;
/// `DatanodeProtocol.DISK_ERROR`. The node still has a volume.
pub const ERROR_DISK: u32 = 1;
/// `DatanodeProtocol.INVALID_BLOCK`.
pub const ERROR_INVALID_BLOCK: u32 = 2;
/// `DatanodeProtocol.FATAL_DISK_ERROR`. No volume left; the node is not alive.
pub const ERROR_FATAL_DISK: u32 = 3;

/// `DNA_TRANSFER`.
#[cfg(test)]
const ACTION_TRANSFER: u32 = 1;
/// `DNA_INVALIDATE`.
#[cfg(test)]
const ACTION_INVALIDATE: u32 = 2;

/// Default `dfs.namenode.replication.max-streams`.
const MAX_STREAMS: usize = 2;
/// Default `dfs.block.invalidate.limit`.
const INVALIDATE_LIMIT: usize = 1000;
/// Default `dfs.namenode.safemode.threshold-pct`.
const DEFAULT_THRESHOLD: f64 = 0.999;
/// Default `dfs.namenode.replication.min`.
const DEFAULT_MIN_REPLICAS: u32 = 1;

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
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatanodeError {
    pub uuid: String,
    pub code: u32,
    pub message: String,
}

#[derive(Debug)]
struct Replica {
    storage: String,
}

#[derive(Debug)]
struct Tracked {
    replication: u32,
    replicas: BTreeMap<String, Replica>,
    excess: BTreeSet<String>,
    /// Transfers already handed to a source. They count toward replication
    /// until a live replica arrives, matching `pendingReconstruction`.
    pending: usize,
}

#[derive(Debug)]
struct Node {
    alive: bool,
    transfers: VecDeque<DatanodeCommand>,
    invalidates: VecDeque<u64>,
}

/// Block map, replica queues, and the DataNode protocol handlers.
#[derive(Debug)]
pub struct BlockManager {
    /// `dfs.replication` as loaded. Never written back.
    default_replication: u32,
    threshold: f64,
    min_replicas: u32,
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
            blocks: BTreeMap::new(),
            nodes: BTreeMap::new(),
            errors: Vec::new(),
        }
    }

    /// Safe-mode threshold and the minimum live replicas that make a block safe.
    #[must_use]
    pub fn with_safemode(mut self, threshold: f64, min_replicas: u32) -> Self {
        self.threshold = threshold;
        self.min_replicas = min_replicas;
        self
    }

    #[must_use]
    pub fn default_replication(&self) -> u32 {
        self.default_replication
    }

    pub const fn note() -> &'static str {
        "block map tracks replicas from the datanode protocol"
    }

    /// A block the namespace already owns. `replication` is the file's factor.
    /// Zero uses `dfs.replication`.
    pub fn expect(&mut self, block: u64, replication: u32) {
        let replication = if replication == 0 {
            self.default_replication
        } else {
            replication
        };
        self.blocks.entry(block).or_insert(Tracked {
            replication,
            replicas: BTreeMap::new(),
            excess: BTreeSet::new(),
            pending: 0,
        });
    }

    /// `registerDatanode`. A second call keeps the node registered.
    pub fn register_datanode(&mut self, uuid: &str) {
        self.nodes.entry(uuid.to_string()).or_insert(Node {
            alive: true,
            transfers: VecDeque::new(),
            invalidates: VecDeque::new(),
        });
    }

    /// `sendHeartbeat`. Transfers come first, then invalidations.
    /// One heartbeat returns at most `MAX_STREAMS` transfers and
    /// `INVALIDATE_LIMIT` invalidations, which is what `TestHeartbeatHandling`
    /// drains.
    pub fn send_heartbeat(&mut self, uuid: &str) -> Result<Vec<DatanodeCommand>, HdfsError> {
        let node = self
            .nodes
            .get_mut(uuid)
            .ok_or_else(|| HdfsError::Protocol(format!("{uuid} is not registered")))?;
        if !node.alive {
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

    /// `blockReport`. A full report replaces this storage's replicas.
    /// A block the namespace does not own is invalidated.
    pub fn block_report(
        &mut self,
        uuid: &str,
        storage: &str,
        blocks: &[u64],
    ) -> Result<(), HdfsError> {
        self.require_alive(uuid)?;
        let reported: BTreeSet<u64> = blocks.iter().copied().collect();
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
        for id in blocks {
            if let Some(block) = self.blocks.get_mut(id) {
                block.replicas.insert(
                    uuid.to_string(),
                    Replica {
                        storage: storage.to_string(),
                    },
                );
            } else {
                self.queue_invalidate(uuid, *id);
            }
        }
        self.settle_pending();
        Ok(())
    }

    /// `blockReceivedAndDeleted`.
    pub fn block_received_and_deleted(
        &mut self,
        uuid: &str,
        storage: &str,
        block: u64,
        change: BlockChange,
    ) -> Result<(), HdfsError> {
        self.require_alive(uuid)?;
        match change {
            BlockChange::Receiving => Ok(()),
            BlockChange::Received => {
                if let Some(tracked) = self.blocks.get_mut(&block) {
                    tracked.replicas.insert(
                        uuid.to_string(),
                        Replica {
                            storage: storage.to_string(),
                        },
                    );
                } else {
                    self.queue_invalidate(uuid, block);
                }
                self.settle_pending();
                Ok(())
            }
            BlockChange::Deleted => {
                if let Some(tracked) = self.blocks.get_mut(&block) {
                    tracked.replicas.remove(uuid);
                    tracked.excess.remove(uuid);
                }
                self.settle_pending();
                Ok(())
            }
        }
    }

    /// `errorReport`. `FATAL_DISK_ERROR` takes the node out of the live set.
    pub fn error_report(&mut self, uuid: &str, code: u32, message: &str) {
        self.errors.push(DatanodeError {
            uuid: uuid.to_string(),
            code,
            message: message.to_string(),
        });
        match code {
            ERROR_NOTIFY | ERROR_DISK | ERROR_INVALID_BLOCK => {}
            ERROR_FATAL_DISK => {
                if let Some(node) = self.nodes.get_mut(uuid) {
                    node.alive = false;
                    node.transfers.clear();
                    node.invalidates.clear();
                }
            }
            _ => {}
        }
    }

    /// Move under-replicated blocks onto transfer queues and over-replicated
    /// blocks onto invalidate queues. Safe mode leaves both queues empty,
    /// matching a NameNode that has not initialized replication queues.
    pub fn schedule(&mut self) {
        if self.in_safemode() {
            return;
        }
        let ids: Vec<u64> = self.blocks.keys().copied().collect();
        for id in ids {
            self.schedule_one(id);
        }
    }

    #[must_use]
    pub fn in_safemode(&self) -> bool {
        let total = self.blocks.len();
        if total == 0 {
            return false;
        }
        let safe = self
            .blocks
            .values()
            .filter(|block| block.live_count() >= self.min_replicas as usize)
            .count();
        let needed = (total as f64 * self.threshold) as u64;
        (safe as u64) < needed
    }

    /// Blocks still short of the file's replication after pending transfers.
    /// Zero while safe mode is on.
    #[must_use]
    pub fn under_replicated(&self) -> usize {
        if self.in_safemode() {
            return 0;
        }
        self.blocks
            .values()
            .filter(|block| block.live_count() + block.pending < block.replication as usize)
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

    /// Live replicas. Excess replicas are stored but are not live.
    #[must_use]
    pub fn live_replicas(&self, block: u64) -> usize {
        self.blocks
            .get(&block)
            .map(Tracked::live_count)
            .unwrap_or(0)
    }

    /// Every node that still holds the block, excess included, in uuid order.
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

    fn schedule_one(&mut self, id: u64) {
        let Some(block) = self.blocks.get(&id) else {
            return;
        };
        let live = block.live_count();
        let pending = block.pending;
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
            .keys()
            .find(|uuid| !block.excess.contains(*uuid) && self.is_alive(uuid))
            .cloned()
    }

    fn transfer_target(&self, id: u64) -> Option<String> {
        let block = self.blocks.get(&id)?;
        self.nodes
            .iter()
            .find(|(uuid, node)| node.alive && !block.replicas.contains_key(*uuid))
            .map(|(uuid, _)| uuid.clone())
    }

    fn excess_victim(&self, id: u64) -> Option<String> {
        let block = self.blocks.get(&id)?;
        block
            .replicas
            .keys()
            .find(|uuid| !block.excess.contains(*uuid) && self.is_alive(uuid))
            .cloned()
    }

    fn enqueue_transfer(&mut self, source: &str, block: u64, target: &str) {
        let Some(node) = self.nodes.get_mut(source) else {
            return;
        };
        if node.transfers.len() >= MAX_STREAMS {
            return;
        }
        if node.transfers.iter().any(|command| match command {
            DatanodeCommand::Transfer { block: queued, .. } => *queued == block,
            DatanodeCommand::Invalidate { .. } => false,
        }) {
            return;
        }
        node.transfers.push_back(DatanodeCommand::Transfer {
            block,
            target: target.to_string(),
        });
        if let Some(tracked) = self.blocks.get_mut(&block) {
            tracked.pending += 1;
        }
    }

    fn queue_invalidate(&mut self, uuid: &str, block: u64) {
        let Some(node) = self.nodes.get_mut(uuid) else {
            return;
        };
        if node.invalidates.contains(&block) {
            return;
        }
        node.invalidates.push_back(block);
    }

    fn settle_pending(&mut self) {
        for block in self.blocks.values_mut() {
            if block.live_count() >= block.replication as usize {
                block.pending = 0;
            }
        }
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
            .keys()
            .filter(|uuid| !self.excess.contains(*uuid))
            .count()
    }
}

/// The same calls `DnState` makes against a local NameNode, as text lines.
#[cfg(test)]
fn datanode_protocol_trace() -> String {
    const A: u64 = 1_073_741_825;
    const B: u64 = 1_073_741_826;
    const STRAY: u64 = 1_073_741_999;
    let mut blocks = BlockManager::new(3).with_safemode(1.0, 1);
    blocks.expect(A, 2);
    blocks.expect(B, 2);
    let mut lines = Vec::new();
    dump(&blocks, "startup", &mut lines);
    blocks.register_datanode("dn-a");
    blocks.register_datanode("dn-b");
    blocks.register_datanode("dn-c");
    dump(&blocks, "registered", &mut lines);
    blocks.block_report("dn-a", "stor-a", &[A, B]).unwrap();
    blocks.schedule();
    dump(&blocks, "one-replica", &mut lines);
    commands(&mut blocks, "one-replica", &["dn-a"], &mut lines);
    blocks.block_report("dn-b", "stor-b", &[A, B]).unwrap();
    blocks.schedule();
    dump(&blocks, "replicated", &mut lines);
    commands(&mut blocks, "replicated", &["dn-a", "dn-b"], &mut lines);
    blocks.block_report("dn-c", "stor-c", &[A]).unwrap();
    blocks.schedule();
    dump(&blocks, "over", &mut lines);
    commands(&mut blocks, "over", &["dn-a", "dn-b", "dn-c"], &mut lines);
    blocks
        .block_received_and_deleted("dn-c", "stor-c", A, BlockChange::Deleted)
        .unwrap();
    blocks.schedule();
    dump(&blocks, "deleted", &mut lines);
    commands(&mut blocks, "deleted", &["dn-c"], &mut lines);
    blocks
        .block_report("dn-a", "stor-a", &[A, B, STRAY])
        .unwrap();
    blocks.schedule();
    dump(&blocks, "stray", &mut lines);
    commands(&mut blocks, "stray", &["dn-a"], &mut lines);
    blocks.error_report("dn-a", ERROR_NOTIFY, "notify-a");
    blocks.error_report("dn-b", ERROR_DISK, "disk-b");
    blocks.error_report("dn-c", ERROR_FATAL_DISK, "fatal-c");
    dump(&blocks, "errors", &mut lines);
    lines.join("\n") + "\n"
}

#[cfg(test)]
/// Placement among equally good nodes is random in
/// `BlockPlacementPolicyDefault`. The command's target is checked as "a node
/// that does not already store the block" (`dn-b` or `dn-c` here).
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
fn dump(blocks: &BlockManager, step: &str, lines: &mut Vec<String>) {
    lines.push(format!(
        "STATE {step} safemode={} under={} excess={}",
        blocks.in_safemode(),
        blocks.under_replicated(),
        blocks.excess_blocks()
    ));
    for id in [1_073_741_825_u64, 1_073_741_826] {
        lines.push(format!(
            "STATE {step} block {id} replicas={} dns={}",
            blocks.live_replicas(id),
            blocks.holders(id).join(",")
        ));
    }
    for uuid in ["dn-a", "dn-b", "dn-c"] {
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
        // Java's heartbeat returned the queued transfers one block at a time
        // in this placement. Drain until the node is idle so the lines match
        // a loop of sendHeartbeat calls.
        let mut any = false;
        for _ in 0..4 {
            let queued = blocks.send_heartbeat(uuid).unwrap_or_default();
            if queued.is_empty() {
                break;
            }
            any = true;
            for command in queued {
                lines.push(match command {
                    DatanodeCommand::Transfer { block, target } => {
                        format!("STATE {step} cmd {uuid} {ACTION_TRANSFER} {block} {target}")
                    }
                    DatanodeCommand::Invalidate { block } => {
                        format!("STATE {step} cmd {uuid} {ACTION_INVALIDATE} {block} ")
                    }
                });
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
        // (1 * 0.999) as u64 == 0, so the block threshold is already met.
        let mut blocks = BlockManager::new(3);
        blocks.expect(1, 3);
        assert!(!blocks.in_safemode());
    }

    #[test]
    fn a_received_replica_counts_and_a_deleted_one_does_not() {
        let mut blocks = BlockManager::new(3).with_safemode(1.0, 1);
        blocks.expect(7, 1);
        assert!(blocks.in_safemode());
        blocks.register_datanode("dn-a");
        blocks
            .block_received_and_deleted("dn-a", "stor", 7, BlockChange::Received)
            .unwrap();
        assert_eq!(blocks.live_replicas(7), 1);
        assert!(!blocks.in_safemode());
        blocks
            .block_received_and_deleted("dn-a", "stor", 7, BlockChange::Deleted)
            .unwrap();
        assert_eq!(blocks.live_replicas(7), 0);
        assert!(blocks.in_safemode());
    }

    #[test]
    fn heartbeat_returns_at_most_two_transfers() {
        let mut blocks = BlockManager::new(3).with_safemode(1.0, 1);
        for id in 1..=3 {
            blocks.expect(id, 2);
        }
        blocks.register_datanode("dn-a");
        blocks.register_datanode("dn-b");
        blocks.block_report("dn-a", "stor", &[1, 2, 3]).unwrap();
        // One replica of each, min replicas 1, threshold 1.0 of 3 is 3.
        // All three are safe, so scheduling may run. A source takes at most
        // two transfers; the third waits for the next schedule.
        assert!(!blocks.in_safemode());
        blocks.schedule();
        let first = blocks.send_heartbeat("dn-a").unwrap();
        assert_eq!(first.len(), 2);
        assert!(matches!(first[0], DatanodeCommand::Transfer { .. }));
        blocks.schedule();
        let second = blocks.send_heartbeat("dn-a").unwrap();
        assert_eq!(second.len(), 1);
    }
}
