//! Hadoop 3.5.0 rack awareness: table and script mapping, cached rack
//! paths, default block placement, and read-locality distance.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::process::Command;
use std::sync::Mutex;

/// Hadoop `NetworkTopology.DEFAULT_RACK`.
pub const DEFAULT_RACK: &str = "/default-rack";

/// `net.topology.script.number.args` default.
const DEFAULT_SCRIPT_ARGS: usize = 100;

/// One DataNode's identity and resolved rack path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodePlace {
    pub uuid: String,
    pub ip: String,
    pub host: String,
    pub rack: String,
}

/// Topology mapping settings from Hadoop configuration.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TopologyConfig {
    pub mapping_impl: String,
    pub table_file: String,
    pub script_file: String,
    pub script_args: usize,
}

impl TopologyConfig {
    /// Read Hadoop topology keys from the untyped extra map.
    #[must_use]
    pub fn from_extra(extra: &BTreeMap<String, String>) -> Self {
        let script_args = extra
            .get("net.topology.script.number.args")
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|count| *count > 0)
            .unwrap_or(DEFAULT_SCRIPT_ARGS);
        Self {
            mapping_impl: extra
                .get("net.topology.node.switch.mapping.impl")
                .cloned()
                .unwrap_or_default(),
            table_file: extra
                .get("net.topology.table.file.name")
                .cloned()
                .unwrap_or_default(),
            script_file: extra
                .get("net.topology.script.file.name")
                .cloned()
                .unwrap_or_default(),
            script_args,
        }
    }

    fn use_table(&self) -> bool {
        if self.table_file.trim().is_empty() {
            return false;
        }
        let impl_name = self.mapping_impl.trim();
        impl_name.ends_with("TableMapping")
            || (impl_name.is_empty() && self.script_file.trim().is_empty())
            || (!impl_name.ends_with("ScriptBasedMapping")
                && !impl_name.is_empty()
                && self.script_file.trim().is_empty())
    }

    fn use_script(&self) -> bool {
        !self.use_table() && !self.script_file.trim().is_empty()
    }
}

/// Cached host/IP to rack resolver.
pub struct TopologyResolver {
    config: TopologyConfig,
    cache: Mutex<HashMap<String, String>>,
    table: Mutex<Option<HashMap<String, String>>>,
}

impl TopologyResolver {
    #[must_use]
    pub fn new(config: TopologyConfig) -> Self {
        Self {
            config,
            cache: Mutex::new(HashMap::new()),
            table: Mutex::new(None),
        }
    }

    #[must_use]
    pub fn unconfigured() -> Self {
        Self::new(TopologyConfig::default())
    }

    pub fn configure(&mut self, config: TopologyConfig) {
        self.config = config;
        self.cache
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clear();
        *self.table.lock().unwrap_or_else(|err| err.into_inner()) = None;
    }

    /// Resolve one host or IP. Unconfigured or unresolved names map to
    /// [`DEFAULT_RACK`]. Results are cached per name.
    #[must_use]
    pub fn resolve(&self, name: &str) -> String {
        let name = name.trim();
        if name.is_empty() {
            return DEFAULT_RACK.to_string();
        }
        if let Some(cached) = self
            .cache
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .get(name)
            .cloned()
        {
            return cached;
        }
        let rack = self.resolve_uncached(name);
        self.cache
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .insert(name.to_string(), rack.clone());
        rack
    }

    /// Resolve a DataNode by IP, then hostname. Both names are cached.
    #[must_use]
    pub fn resolve_node(&self, ip: &str, host: &str) -> String {
        let by_ip = self.resolve(ip);
        if by_ip != DEFAULT_RACK {
            if !host.trim().is_empty() {
                self.cache
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .insert(host.trim().to_string(), by_ip.clone());
            }
            return by_ip;
        }
        let by_host = self.resolve(host);
        if by_host != DEFAULT_RACK && !ip.trim().is_empty() {
            self.cache
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .insert(ip.trim().to_string(), by_host.clone());
        }
        by_host
    }

    fn resolve_uncached(&self, name: &str) -> String {
        if self.config.use_table() {
            return self.resolve_table(name);
        }
        if self.config.use_script() {
            return self.resolve_script(name);
        }
        DEFAULT_RACK.to_string()
    }

    fn resolve_table(&self, name: &str) -> String {
        let mut table = self.table.lock().unwrap_or_else(|err| err.into_inner());
        if table.is_none() {
            *table = Some(load_table(&self.config.table_file));
        }
        table
            .as_ref()
            .and_then(|map| map.get(name).cloned())
            .map(|rack| normalize_rack(&rack))
            .unwrap_or_else(|| DEFAULT_RACK.to_string())
    }

    fn resolve_script(&self, name: &str) -> String {
        let racks = run_script(
            &self.config.script_file,
            &[name.to_string()],
            self.config.script_args,
        );
        racks
            .into_iter()
            .next()
            .map(|rack| normalize_rack(&rack))
            .filter(|rack| rack != "/")
            .unwrap_or_else(|| DEFAULT_RACK.to_string())
    }
}

fn load_table(path: &str) -> HashMap<String, String> {
    let Ok(text) = fs::read_to_string(path) else {
        return HashMap::new();
    };
    let mut map = HashMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let columns: Vec<&str> = line.split_whitespace().collect();
        if columns.len() == 2 {
            map.insert(columns[0].to_string(), columns[1].to_string());
        }
    }
    map
}

fn run_script(script: &str, names: &[String], max_args: usize) -> Vec<String> {
    if names.is_empty() || script.trim().is_empty() {
        return Vec::new();
    }
    let max_args = max_args.max(1);
    let mut racks = Vec::new();
    for chunk in names.chunks(max_args) {
        let output = Command::new(script)
            .args(chunk)
            .output()
            .or_else(|_| Command::new("sh").arg(script).args(chunk).output());
        let Ok(output) = output else {
            return Vec::new();
        };
        if !output.status.success() {
            return Vec::new();
        }
        let text = String::from_utf8_lossy(&output.stdout);
        racks.extend(text.split_whitespace().map(ToOwned::to_owned));
    }
    if racks.len() != names.len() {
        return Vec::new();
    }
    racks
}

/// Ensure a rack path starts with `/` and has no trailing slash.
#[must_use]
pub fn normalize_rack(rack: &str) -> String {
    let rack = rack.trim();
    if rack.is_empty() {
        return DEFAULT_RACK.to_string();
    }
    let mut path = if rack.starts_with('/') {
        rack.to_string()
    } else {
        format!("/{rack}")
    };
    while path.len() > 1 && path.ends_with('/') {
        path.pop();
    }
    path
}

/// Network path of a node: `{rack}/{host-or-ip}`.
#[must_use]
pub fn node_path(rack: &str, leaf: &str) -> String {
    format!("{}/{}", normalize_rack(rack), leaf.trim())
}

/// Hadoop `NetworkTopology.getDistanceByPath` for two node paths.
#[must_use]
pub fn distance_by_path(left: &str, right: &str) -> u32 {
    if left == right {
        return 0;
    }
    let left_parts = path_components(left);
    let right_parts = path_components(right);
    let min_level = left_parts.len().min(right_parts.len());
    let mut distance = 0u32;
    let mut index = 0usize;
    while index < min_level {
        if left_parts[index] != right_parts[index] {
            distance += 2 * (min_level - index) as u32;
            break;
        }
        index += 1;
    }
    distance + left_parts.len().abs_diff(right_parts.len()) as u32
}

fn path_components(path: &str) -> Vec<&str> {
    path.split('/').filter(|part| !part.is_empty()).collect()
}

/// Distance from a reader to a DataNode. Local node is 0, same rack is 2,
/// a different rack is 4 for the default two-level topology.
#[must_use]
pub fn reader_distance(reader: Option<&str>, reader_rack: &str, node: &NodePlace) -> u32 {
    let Some(reader) = reader.map(str::trim).filter(|value| !value.is_empty()) else {
        return 2;
    };
    if reader == node.ip || reader == node.host || reader == node.uuid {
        return 0;
    }
    let reader_path = node_path(reader_rack, reader);
    let node_leaf = if node.host.is_empty() {
        node.ip.as_str()
    } else {
        node.host.as_str()
    };
    distance_by_path(&reader_path, &node_path(&node.rack, node_leaf))
}

/// Sort replica holders by network distance to the reader. Equal-distance
/// holders rotate by block id so `locs[0]` is not pinned to UUID order.
pub fn sort_holders_by_distance(
    holders: &mut [String],
    places: &BTreeMap<String, NodePlace>,
    reader: Option<&str>,
    reader_rack: &str,
    block_id: u64,
) {
    if holders.len() < 2 {
        return;
    }
    holders.sort_by(|left, right| {
        let left_place = places.get(left);
        let right_place = places.get(right);
        let left_distance = left_place
            .map(|place| reader_distance(reader, reader_rack, place))
            .unwrap_or(4);
        let right_distance = right_place
            .map(|place| reader_distance(reader, reader_rack, place))
            .unwrap_or(4);
        left_distance
            .cmp(&right_distance)
            .then_with(|| left.cmp(right))
    });
    rotate_equal_distance_runs(holders, places, reader, reader_rack, block_id);
}

fn rotate_equal_distance_runs(
    holders: &mut [String],
    places: &BTreeMap<String, NodePlace>,
    reader: Option<&str>,
    reader_rack: &str,
    block_id: u64,
) {
    let mut start = 0usize;
    while start < holders.len() {
        let distance = holder_distance(&holders[start], places, reader, reader_rack);
        let mut end = start + 1;
        while end < holders.len()
            && holder_distance(&holders[end], places, reader, reader_rack) == distance
        {
            end += 1;
        }
        let run = &mut holders[start..end];
        if run.len() > 1 {
            let offset = (block_id % run.len() as u64) as usize;
            run.rotate_left(offset);
        }
        start = end;
    }
}

fn holder_distance(
    uuid: &str,
    places: &BTreeMap<String, NodePlace>,
    reader: Option<&str>,
    reader_rack: &str,
) -> u32 {
    places
        .get(uuid)
        .map(|place| reader_distance(reader, reader_rack, place))
        .unwrap_or(4)
}

/// Hadoop `BlockPlacementPolicyDefault` for replicated blocks.
///
/// 1. First replica on the local DataNode when the writer is a DataNode,
///    otherwise on the writer's rack when that rack is known, otherwise on a
///    round-robin node.
/// 2. Second replica on a different rack when two or more racks exist.
/// 3. Third replica on the same rack as the second replica.
///
/// Remaining replicas fill unused nodes. A single-rack cluster falls back to
/// distinct nodes on that rack. Client-excluded nodes are skipped. When at
/// least `replication` non-excluded live DataNodes exist, an excluded node is
/// never returned; otherwise every remaining non-excluded live DataNode is
/// returned.
#[must_use]
pub fn choose_targets(
    live: &[NodePlace],
    writer: Option<&str>,
    writer_rack: Option<&str>,
    replication: usize,
    cursor: usize,
    excluded: &[String],
) -> Vec<String> {
    if live.is_empty() || replication == 0 {
        return Vec::new();
    }
    let available = live
        .iter()
        .filter(|node| !is_client_excluded(node, excluded))
        .count();
    if available == 0 {
        return Vec::new();
    }
    let count = replication.min(available);
    let mut chosen: Vec<NodePlace> = Vec::with_capacity(count);
    let mut taken = BTreeSet::new();

    if let Some(local) = writer.and_then(|writer| find_writer(live, writer, excluded)) {
        chosen.push(local.clone());
        taken.insert(local.uuid.clone());
    } else if let Some(rack) = writer_rack.filter(|rack| {
        live.iter()
            .any(|node| node.rack == *rack && !is_client_excluded(node, excluded))
    }) {
        if let Some(node) = pick_from_rack(live, rack, excluded, &taken, cursor) {
            chosen.push(node.clone());
            taken.insert(node.uuid.clone());
        }
    }
    if chosen.is_empty() {
        if let Some(node) = pick_any(live, excluded, &taken, cursor) {
            chosen.push(node.clone());
            taken.insert(node.uuid.clone());
        }
    }

    if chosen.len() < count {
        let first_rack = chosen[0].rack.clone();
        if let Some(node) =
            pick_other_rack(live, &first_rack, excluded, &taken, cursor.wrapping_add(1))
                .or_else(|| pick_any(live, excluded, &taken, cursor.wrapping_add(1)))
        {
            chosen.push(node.clone());
            taken.insert(node.uuid.clone());
        }
    }

    if chosen.len() < count {
        let second_rack = chosen
            .get(1)
            .map(|node| node.rack.clone())
            .unwrap_or_else(|| chosen[0].rack.clone());
        if let Some(node) =
            pick_from_rack(live, &second_rack, excluded, &taken, cursor.wrapping_add(2))
                .or_else(|| pick_any(live, excluded, &taken, cursor.wrapping_add(2)))
        {
            chosen.push(node.clone());
            taken.insert(node.uuid.clone());
        }
    }

    let mut offset = 3usize;
    while chosen.len() < count {
        let Some(node) = pick_any(live, excluded, &taken, cursor.wrapping_add(offset)) else {
            break;
        };
        chosen.push(node.clone());
        taken.insert(node.uuid.clone());
        offset += 1;
    }

    chosen.into_iter().map(|node| node.uuid).collect()
}

fn is_client_excluded(node: &NodePlace, excluded: &[String]) -> bool {
    excluded
        .iter()
        .any(|item| item == &node.uuid || item == &node.ip || item == &node.host)
}

fn find_writer<'a>(
    live: &'a [NodePlace],
    writer: &str,
    excluded: &[String],
) -> Option<&'a NodePlace> {
    let writer = writer.trim();
    live.iter().find(|node| {
        !is_client_excluded(node, excluded)
            && (node.ip == writer || node.host == writer || node.uuid == writer)
    })
}

fn pick_from_rack<'a>(
    live: &'a [NodePlace],
    rack: &str,
    excluded: &[String],
    taken: &BTreeSet<String>,
    cursor: usize,
) -> Option<&'a NodePlace> {
    pick_circular(live, cursor, |node| {
        node.rack != rack || taken.contains(&node.uuid) || is_client_excluded(node, excluded)
    })
}

fn pick_other_rack<'a>(
    live: &'a [NodePlace],
    rack: &str,
    excluded: &[String],
    taken: &BTreeSet<String>,
    cursor: usize,
) -> Option<&'a NodePlace> {
    pick_circular(live, cursor, |node| {
        node.rack == rack || taken.contains(&node.uuid) || is_client_excluded(node, excluded)
    })
}

fn pick_any<'a>(
    live: &'a [NodePlace],
    excluded: &[String],
    taken: &BTreeSet<String>,
    cursor: usize,
) -> Option<&'a NodePlace> {
    pick_circular(live, cursor, |node| {
        taken.contains(&node.uuid) || is_client_excluded(node, excluded)
    })
}

/// Walk `live` in circular order from `cursor % live.len()`, skipping nodes
/// that fail `skip`. Indexing the original slice keeps round-robin uniform
/// when candidates shrink after each replica is chosen.
fn pick_circular(
    live: &[NodePlace],
    cursor: usize,
    skip: impl Fn(&NodePlace) -> bool,
) -> Option<&NodePlace> {
    if live.is_empty() {
        return None;
    }
    let start = cursor % live.len();
    for i in 0..live.len() {
        let node = &live[(start + i) % live.len()];
        if skip(node) {
            continue;
        }
        return Some(node);
    }
    None
}

/// Distinct rack paths among the given nodes.
#[must_use]
pub fn rack_count(places: impl IntoIterator<Item = impl AsRef<str>>) -> usize {
    places
        .into_iter()
        .map(|rack| normalize_rack(rack.as_ref()))
        .collect::<BTreeSet<_>>()
        .len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn scratch(name: &str) -> std::path::PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("hdfs-rs-topology-{name}-{nanos}"));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn place(uuid: &str, ip: &str, rack: &str) -> NodePlace {
        NodePlace {
            uuid: uuid.into(),
            ip: ip.into(),
            host: uuid.into(),
            rack: rack.into(),
        }
    }

    #[test]
    fn unconfigured_mapping_uses_default_rack() {
        let resolver = TopologyResolver::unconfigured();
        assert_eq!(resolver.resolve("10.0.0.1"), DEFAULT_RACK);
        assert_eq!(resolver.resolve_node("10.0.0.1", "dn1"), DEFAULT_RACK);
    }

    #[test]
    fn table_mapping_resolves_host_and_ip_and_falls_back() {
        let dir = scratch("table");
        let table = dir.join("topology.map");
        fs::write(
            &table,
            "# comment\n\n10.0.0.1 /rack1\ndn2.example /rack2\nbad-line\n",
        )
        .unwrap();
        let resolver = TopologyResolver::new(TopologyConfig {
            mapping_impl: "org.apache.hadoop.net.TableMapping".into(),
            table_file: table.to_string_lossy().into_owned(),
            ..TopologyConfig::default()
        });
        assert_eq!(resolver.resolve("10.0.0.1"), "/rack1");
        assert_eq!(resolver.resolve_node("10.0.0.2", "dn2.example"), "/rack2");
        assert_eq!(resolver.resolve("10.0.0.9"), DEFAULT_RACK);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn table_mapping_caches_resolved_rack_per_host() {
        let dir = scratch("cache");
        let table = dir.join("topology.map");
        fs::write(&table, "10.0.0.1 /rack1\n").unwrap();
        let resolver = TopologyResolver::new(TopologyConfig {
            table_file: table.to_string_lossy().into_owned(),
            ..TopologyConfig::default()
        });
        assert_eq!(resolver.resolve("10.0.0.1"), "/rack1");
        fs::write(&table, "10.0.0.1 /rack9\n").unwrap();
        assert_eq!(
            resolver.resolve("10.0.0.1"),
            "/rack1",
            "cached rack must survive a table rewrite"
        );
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn script_mapping_resolves_and_falls_back_on_failure() {
        let dir = scratch("script");
        let script = dir.join("rack.sh");
        {
            let mut file = fs::File::create(&script).unwrap();
            writeln!(
                file,
                "#!/bin/sh\nfor host in \"$@\"; do\n  case \"$host\" in\n    10.0.0.1|dn1) echo /rack1 ;;\n    10.0.0.2|dn2) echo /rack2 ;;\n    *) echo /default-rack ;;\n  esac\ndone\n"
            )
            .unwrap();
        }
        let mut perms = fs::metadata(&script).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&script, perms).unwrap();
        let resolver = TopologyResolver::new(TopologyConfig {
            script_file: script.to_string_lossy().into_owned(),
            script_args: 100,
            ..TopologyConfig::default()
        });
        assert_eq!(resolver.resolve("10.0.0.1"), "/rack1");
        assert_eq!(resolver.resolve_node("10.0.0.2", "dn2"), "/rack2");
        assert_eq!(resolver.resolve("missing"), DEFAULT_RACK);

        let bad = TopologyResolver::new(TopologyConfig {
            script_file: dir.join("missing.sh").to_string_lossy().into_owned(),
            ..TopologyConfig::default()
        });
        assert_eq!(bad.resolve("10.0.0.1"), DEFAULT_RACK);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn multi_rack_placement_puts_second_replica_off_rack() {
        let live = vec![
            place("dn-a", "10.0.0.1", "/rack1"),
            place("dn-b", "10.0.0.2", "/rack1"),
            place("dn-c", "10.0.0.3", "/rack2"),
            place("dn-d", "10.0.0.4", "/rack2"),
        ];
        let chosen = choose_targets(&live, Some("10.0.0.1"), Some("/rack1"), 3, 0, &[]);
        assert_eq!(chosen.len(), 3);
        assert_eq!(chosen[0], "dn-a");
        let racks: Vec<&str> = chosen
            .iter()
            .map(|uuid| {
                live.iter()
                    .find(|node| node.uuid == *uuid)
                    .unwrap()
                    .rack
                    .as_str()
            })
            .collect();
        assert_ne!(
            racks[0], racks[1],
            "second replica must leave the first rack"
        );
        assert_eq!(
            racks[1], racks[2],
            "third replica stays on the second replica's rack"
        );
        let unique: BTreeSet<_> = chosen.iter().cloned().collect();
        assert_eq!(unique.len(), 3);
    }

    #[test]
    fn single_rack_placement_falls_back_to_distinct_nodes() {
        let live = vec![
            place("dn-a", "10.0.0.1", DEFAULT_RACK),
            place("dn-b", "10.0.0.2", DEFAULT_RACK),
            place("dn-c", "10.0.0.3", DEFAULT_RACK),
            place("dn-d", "10.0.0.4", DEFAULT_RACK),
        ];
        let chosen = choose_targets(&live, Some("client.example"), None, 3, 1, &[]);
        assert_eq!(chosen.len(), 3);
        let unique: BTreeSet<_> = chosen.iter().cloned().collect();
        assert_eq!(unique.len(), 3);
    }

    #[test]
    fn read_locality_sorts_local_then_same_rack_then_remote() {
        let mut places = BTreeMap::new();
        places.insert("dn-a".into(), place("dn-a", "10.0.0.1", "/rack1"));
        places.insert("dn-b".into(), place("dn-b", "10.0.0.2", "/rack1"));
        places.insert("dn-c".into(), place("dn-c", "10.0.0.3", "/rack2"));
        let mut holders = vec!["dn-c".into(), "dn-b".into(), "dn-a".into()];
        sort_holders_by_distance(&mut holders, &places, Some("10.0.0.1"), "/rack1", 0);
        assert_eq!(holders, vec!["dn-a", "dn-b", "dn-c"]);
        assert_eq!(
            reader_distance(Some("10.0.0.1"), "/rack1", places.get("dn-a").unwrap()),
            0
        );
        assert_eq!(
            reader_distance(Some("10.0.0.1"), "/rack1", places.get("dn-b").unwrap()),
            2
        );
        assert_eq!(
            reader_distance(Some("10.0.0.1"), "/rack1", places.get("dn-c").unwrap()),
            4
        );
    }

    fn four_single_rack() -> Vec<NodePlace> {
        vec![
            place("dn0", "10.0.0.1", DEFAULT_RACK),
            place("dn1", "10.0.0.2", DEFAULT_RACK),
            place("dn2", "10.0.0.3", DEFAULT_RACK),
            place("dn3", "10.0.0.4", DEFAULT_RACK),
        ]
    }

    fn two_racks_two_nodes() -> Vec<NodePlace> {
        vec![
            place("dn0", "10.0.1.1", "/rack1"),
            place("dn1", "10.0.1.2", "/rack1"),
            place("dn2", "10.0.2.1", "/rack2"),
            place("dn3", "10.0.2.2", "/rack2"),
        ]
    }

    fn rack_of<'a>(live: &'a [NodePlace], uuid: &str) -> &'a str {
        live.iter()
            .find(|node| node.uuid == uuid)
            .unwrap()
            .rack
            .as_str()
    }

    #[test]
    fn choose_targets_is_uniform_on_single_rack() {
        let live = four_single_rack();
        let mut counts = BTreeMap::<String, usize>::new();
        for uuid in ["dn0", "dn1", "dn2", "dn3"] {
            counts.insert(uuid.into(), 0);
        }
        for cursor in 0..120 {
            let chosen = choose_targets(&live, None, None, 3, cursor, &[]);
            assert_eq!(chosen.len(), 3, "cursor {cursor} chose {chosen:?}");
            let unique: BTreeSet<_> = chosen.iter().cloned().collect();
            assert_eq!(unique.len(), 3, "cursor {cursor} reused a node: {chosen:?}");
            for uuid in chosen {
                *counts.get_mut(&uuid).unwrap() += 1;
            }
        }
        for uuid in ["dn0", "dn1", "dn2", "dn3"] {
            assert_eq!(
                counts[uuid], 90,
                "{uuid} was chosen {} times, expected 90",
                counts[uuid]
            );
        }
    }

    #[test]
    fn choose_targets_is_uniform_and_rack_aware_on_two_racks() {
        let live = two_racks_two_nodes();
        let mut counts = BTreeMap::<String, usize>::new();
        for uuid in ["dn0", "dn1", "dn2", "dn3"] {
            counts.insert(uuid.into(), 0);
        }
        for cursor in 0..120 {
            let chosen = choose_targets(&live, None, None, 3, cursor, &[]);
            assert_eq!(chosen.len(), 3, "cursor {cursor} chose {chosen:?}");
            let unique: BTreeSet<_> = chosen.iter().cloned().collect();
            assert_eq!(unique.len(), 3, "cursor {cursor} reused a node: {chosen:?}");
            assert_ne!(
                rack_of(&live, &chosen[0]),
                rack_of(&live, &chosen[1]),
                "cursor {cursor} kept the second replica on the first rack: {chosen:?}"
            );
            assert_eq!(
                rack_of(&live, &chosen[1]),
                rack_of(&live, &chosen[2]),
                "cursor {cursor} moved the third replica off the second rack: {chosen:?}"
            );
            for uuid in chosen {
                *counts.get_mut(&uuid).unwrap() += 1;
            }
        }
        for uuid in ["dn0", "dn1", "dn2", "dn3"] {
            assert_eq!(
                counts[uuid], 90,
                "{uuid} was chosen {} times, expected 90",
                counts[uuid]
            );
        }
    }

    #[test]
    fn choose_targets_honors_excluded_nodes() {
        let live = four_single_rack();
        for cursor in 0..12 {
            for index in 0..4 {
                let excluded = vec![live[index].uuid.clone()];
                let chosen = choose_targets(&live, None, None, 3, cursor, &excluded);
                assert_eq!(
                    chosen.len(),
                    3,
                    "cursor {cursor} exclude {} chose {chosen:?}",
                    live[index].uuid
                );
                assert!(
                    !chosen.iter().any(|uuid| uuid == &live[index].uuid),
                    "cursor {cursor} returned excluded {}: {chosen:?}",
                    live[index].uuid
                );
            }
        }

        let excluded = vec![live[0].uuid.clone(), live[1].uuid.clone()];
        let chosen = choose_targets(&live, None, None, 3, 0, &excluded);
        assert_eq!(chosen.len(), 2, "{chosen:?}");
        assert!(!chosen.iter().any(|uuid| uuid == "dn0" || uuid == "dn1"));
        let unique: BTreeSet<_> = chosen.iter().cloned().collect();
        assert_eq!(unique, BTreeSet::from(["dn2".into(), "dn3".into()]));
    }
}
