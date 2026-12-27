//! Hadoop 3.5.0 balancer planning: utilization, replica placement, and racks.
//!
//! The CLI supplies live NameNode reports and moves blocks. This module
//! decides which DataNodes are over- or under-utilized and which replica
//! move is legal.

use std::collections::{BTreeMap, BTreeSet};

/// One live DataNode as `getDatanodeReport` describes it.
#[derive(Clone, Debug, PartialEq)]
pub struct BalancerNode {
    pub uuid: String,
    pub ip: String,
    pub host: String,
    pub xfer_port: u32,
    pub ipc_port: u32,
    pub rack: String,
    pub capacity: u64,
    pub used: u64,
}

impl BalancerNode {
    #[must_use]
    pub fn utilization(&self) -> f64 {
        if self.capacity == 0 {
            0.0
        } else {
            (self.used as f64) * 100.0 / (self.capacity as f64)
        }
    }

    #[must_use]
    pub fn matches_name(&self, name: &str) -> bool {
        name == self.uuid
            || name == self.host
            || name == self.ip
            || name == format!("{}:{}", self.ip, self.xfer_port)
            || name == format!("{}:{}", self.host, self.xfer_port)
            || name == format!("{}:{}", self.ip, self.ipc_port)
            || name == format!("{}:{}", self.host, self.ipc_port)
    }
}

/// Parsed `hdfs balancer` flags.
#[derive(Clone, Debug, PartialEq)]
pub struct BalancerOptions {
    pub threshold: f64,
    pub policy: BalancerPolicy,
    pub idle_iterations: i32,
    pub run_during_upgrade: bool,
    pub exclude: BTreeSet<String>,
    pub include: BTreeSet<String>,
    pub source: BTreeSet<String>,
}

impl Default for BalancerOptions {
    fn default() -> Self {
        Self {
            threshold: 10.0,
            policy: BalancerPolicy::Datanode,
            idle_iterations: 5,
            run_during_upgrade: false,
            exclude: BTreeSet::new(),
            include: BTreeSet::new(),
            source: BTreeSet::new(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BalancerPolicy {
    Datanode,
    Blockpool,
}

/// Cluster-average utilization and the over/under sets.
#[derive(Clone, Debug, PartialEq)]
pub struct UtilizationPlan {
    pub average: f64,
    pub over: Vec<String>,
    pub under: Vec<String>,
}

/// Classify live nodes against the cluster average ± `threshold`.
#[must_use]
pub fn plan_utilization(nodes: &[BalancerNode], options: &BalancerOptions) -> UtilizationPlan {
    let considered: Vec<&BalancerNode> = nodes
        .iter()
        .filter(|node| included(node, options))
        .collect();
    let capacity: u64 = considered.iter().map(|node| node.capacity).sum();
    let used: u64 = considered.iter().map(|node| node.used).sum();
    let average = if capacity == 0 {
        0.0
    } else {
        (used as f64) * 100.0 / (capacity as f64)
    };
    let mut over = Vec::new();
    let mut under = Vec::new();
    for node in considered {
        if !options.source.is_empty() && !options.source.iter().any(|name| node.matches_name(name))
        {
            // Source filter only restricts movers; under-utilized targets stay.
        }
        let util = node.utilization();
        if util > average + options.threshold {
            if options.source.is_empty()
                || options.source.iter().any(|name| node.matches_name(name))
            {
                over.push(node.uuid.clone());
            }
        } else if util < average - options.threshold {
            under.push(node.uuid.clone());
        }
    }
    UtilizationPlan {
        average,
        over,
        under,
    }
}

fn included(node: &BalancerNode, options: &BalancerOptions) -> bool {
    if options.exclude.iter().any(|name| node.matches_name(name)) {
        return false;
    }
    if options.include.is_empty() {
        return true;
    }
    options.include.iter().any(|name| node.matches_name(name))
}

/// Pick a target that does not already hold the block and keeps rack diversity
/// when another replica lives on a different rack.
#[must_use]
pub fn choose_target<'a>(
    holders: &[String],
    nodes: &'a [BalancerNode],
    under: &[String],
) -> Option<&'a BalancerNode> {
    let holder_racks: BTreeSet<&str> = holders
        .iter()
        .filter_map(|uuid| nodes.iter().find(|node| node.uuid == *uuid))
        .map(|node| node.rack.as_str())
        .collect();
    let candidates: Vec<&BalancerNode> = under
        .iter()
        .filter_map(|uuid| nodes.iter().find(|node| node.uuid == *uuid))
        .filter(|node| !holders.iter().any(|holder| holder == &node.uuid))
        .collect();
    if candidates.is_empty() {
        return None;
    }
    if holder_racks.len() > 1 {
        if let Some(same) = candidates
            .iter()
            .copied()
            .find(|node| holder_racks.contains(node.rack.as_str()))
        {
            return Some(same);
        }
    } else if holder_racks.len() == 1 {
        if let Some(remote) = candidates
            .iter()
            .copied()
            .find(|node| !holder_racks.contains(node.rack.as_str()))
        {
            return Some(remote);
        }
    }
    candidates.into_iter().next()
}

/// Bytes an over-utilized node should shed to reach `average + threshold`.
#[must_use]
pub fn bytes_to_shed(node: &BalancerNode, average: f64, threshold: f64) -> u64 {
    let target = ((average + threshold) / 100.0) * (node.capacity as f64);
    if (node.used as f64) <= target {
        0
    } else {
        (node.used as f64 - target) as u64
    }
}

/// Map uuid to node for the move loop.
#[must_use]
pub fn nodes_by_uuid(nodes: &[BalancerNode]) -> BTreeMap<String, BalancerNode> {
    nodes
        .iter()
        .map(|node| (node.uuid.clone(), node.clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(uuid: &str, used: u64, rack: &str) -> BalancerNode {
        BalancerNode {
            uuid: uuid.into(),
            ip: "127.0.0.1".into(),
            host: uuid.into(),
            xfer_port: 9866,
            ipc_port: 9867,
            rack: rack.into(),
            capacity: 1000,
            used,
        }
    }

    #[test]
    fn over_and_under_follow_average_plus_threshold() {
        let nodes = vec![node("a", 800, "/r1"), node("b", 200, "/r2")];
        let plan = plan_utilization(&nodes, &BalancerOptions::default());
        assert!((plan.average - 50.0).abs() < f64::EPSILON);
        assert_eq!(plan.over, vec!["a".to_string()]);
        assert_eq!(plan.under, vec!["b".to_string()]);
    }

    #[test]
    fn target_skips_an_existing_holder_and_prefers_another_rack() {
        let nodes = vec![
            node("a", 800, "/r1"),
            node("b", 200, "/r1"),
            node("c", 100, "/r2"),
        ];
        let target = choose_target(&["a".into()], &nodes, &["b".into(), "c".into()]).unwrap();
        assert_eq!(target.uuid, "c");
        assert!(choose_target(&["a".into(), "c".into()], &nodes, &["a".into()]).is_none());
    }
}
