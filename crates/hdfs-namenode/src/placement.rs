//! NameNode placement checks based on DataNode storage reports.
//! Hadoop DatanodeDescriptor.chooseStorage4Block.

use std::collections::{BTreeMap, BTreeSet};

pub(crate) const ROLL_MS: u64 = 600_000;

#[derive(Debug, Default)]
struct NodeSpace {
    remaining: Option<Vec<u64>>,
    /// Per-storage remaining bytes keyed by storage UUID, matching Hadoop
    /// `DatanodeStorageInfo.getRemaining()`.
    by_storage: BTreeMap<String, u64>,
    current: u64,
    previous: u64,
    last_roll: Option<u64>,
    generation: u64,
}

#[derive(Debug)]
pub(crate) struct Placement {
    nodes: BTreeMap<String, NodeSpace>,
    scheduled: BTreeMap<u64, BTreeMap<String, u64>>,
    pub(crate) min_blocks: u64,
}

impl Default for Placement {
    fn default() -> Self {
        Self {
            nodes: BTreeMap::new(),
            scheduled: BTreeMap::new(),
            min_blocks: 1,
        }
    }
}

impl NodeSpace {
    fn decrement(&mut self, generation: u64) {
        match self.generation.saturating_sub(generation) {
            0 => self.current = self.current.saturating_sub(1),
            1 => self.previous = self.previous.saturating_sub(1),
            _ => {}
        }
    }
}

impl Placement {
    /// Record the remaining bytes of each writable storage.
    pub(crate) fn note(&mut self, uuid: &str, remaining: Vec<u64>, now: u64) {
        let node = self.nodes.entry(uuid.to_string()).or_default();
        node.remaining = Some(remaining);
        match node.last_roll {
            None => node.last_roll = Some(now),
            Some(last) if now.saturating_sub(last) > ROLL_MS => {
                node.previous = node.current;
                node.current = 0;
                node.generation = node.generation.saturating_add(1);
                node.last_roll = Some(now);
            }
            Some(_) => {}
        }
    }

    #[cfg(test)]
    pub(crate) fn set_storages(&mut self, uuid: &str, remaining: Vec<u64>) {
        self.nodes.entry(uuid.to_string()).or_default().remaining = Some(remaining);
    }

    pub(crate) fn set_storage_reports(
        &mut self,
        uuid: &str,
        writable: Vec<u64>,
        by_storage: BTreeMap<String, u64>,
    ) {
        let node = self.nodes.entry(uuid.to_string()).or_default();
        node.remaining = Some(writable);
        node.by_storage = by_storage;
    }

    #[cfg(test)]
    pub(crate) fn set_storage_remaining(&mut self, uuid: &str, storage: &str, remaining: u64) {
        self.nodes
            .entry(uuid.to_string())
            .or_default()
            .by_storage
            .insert(storage.to_string(), remaining);
    }

    pub(crate) fn remaining_bytes(&self, uuid: &str) -> u64 {
        self.nodes
            .get(uuid)
            .and_then(|node| node.remaining.as_ref())
            .map(|storages| storages.iter().copied().fold(0u64, u64::saturating_add))
            .unwrap_or(u64::MAX)
    }

    /// Remaining bytes on the replica's own storage, matching Hadoop
    /// `BlockPlacementPolicyDefault.chooseReplicaToDelete` (`storage.getRemaining()`).
    /// Falls back to node-level remaining bytes when per-storage reports are absent.
    pub(crate) fn storage_remaining_bytes(&self, uuid: &str, storage: &str) -> u64 {
        self.nodes
            .get(uuid)
            .and_then(|node| node.by_storage.get(storage).copied())
            .unwrap_or_else(|| self.remaining_bytes(uuid))
    }

    pub(crate) fn fits(&self, uuid: &str, block_size: u64) -> bool {
        let Some(node) = self.nodes.get(uuid) else {
            return true;
        };
        // Nodes registered before their first storage report keep the old
        // behavior until a heartbeat supplies their remaining space.
        let Some(storages) = node.remaining.as_ref() else {
            return true;
        };
        let required = block_size.saturating_mul(self.min_blocks);
        let remaining = storages
            .iter()
            .copied()
            .filter(|r| *r >= required)
            .fold(0u64, u64::saturating_add);
        let scheduled = block_size.saturating_mul(node.current.saturating_add(node.previous));
        let available = remaining.saturating_sub(scheduled);
        let fits = required <= available && (!storages.is_empty());
        if !fits {
            tracing::debug!(
                datanode = uuid,
                required,
                scheduled,
                remaining,
                "datanode has not enough storage space"
            );
        }
        fits
    }

    pub(crate) fn schedule(&mut self, block: u64, uuid: &str) {
        let node = self.nodes.entry(uuid.to_string()).or_default();
        let entries = self.scheduled.entry(block).or_default();
        if let Some(old) = entries.insert(uuid.to_string(), node.generation) {
            node.decrement(old);
        }
        node.current = node.current.saturating_add(1);
    }

    /// Replace the scheduled pipeline of an under-construction block.
    pub(crate) fn update(
        &mut self,
        block: u64,
        previous: &[String],
        targets: &[String],
        received: &[String],
    ) {
        let removed: BTreeSet<&String> = previous
            .iter()
            .filter(|uuid| !targets.contains(uuid))
            .collect();
        for uuid in removed {
            self.release(block, uuid);
        }
        for uuid in targets {
            if !previous.contains(uuid) && !received.contains(uuid) {
                self.schedule(block, uuid);
            }
        }
    }

    pub(crate) fn release(&mut self, block: u64, uuid: &str) {
        let Some(entries) = self.scheduled.get_mut(&block) else {
            return;
        };
        if let Some(generation) = entries.remove(uuid) {
            if let Some(node) = self.nodes.get_mut(uuid) {
                node.decrement(generation);
            }
        }
        if entries.is_empty() {
            self.scheduled.remove(&block);
        }
    }

    pub(crate) fn forget(&mut self, block: u64) {
        if let Some(entries) = self.scheduled.remove(&block) {
            for (uuid, generation) in entries {
                if let Some(node) = self.nodes.get_mut(&uuid) {
                    node.decrement(generation);
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn count(&self, uuid: &str) -> u64 {
        self.nodes
            .get(uuid)
            .map_or(0, |node| node.current + node.previous)
    }
}
