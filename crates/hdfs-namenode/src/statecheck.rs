#![allow(dead_code)]

//! Side-by-side namespace check.
//!
//! Java loads one edit log into a formatted image and saves an fsimage. Rust
//! loads that same formatted image, replays the same log, and saves its own
//! image. The two loaded namespaces are compared field by field, then the
//! Rust image is saved and loaded again.

use std::fs::File;
use std::path::Path;

use hdfs_proto::HdfsError;

use crate::edits;
use crate::fsimage::{read_image, write_image};
use crate::namespace::{CacheDirective, CachePool, Namespace, Node};

/// Opcodes this checkpoint applies. Delegation tokens, snapshots, ACL, xattr,
/// and erasure coding stay refused and are not in the log.
const IMPLEMENTED: &[u8] = &[
    0, 1, 2, 3, 4, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 22, 23, 24, 25, 31, 32, 33, 34, 35, 36,
    37, 38, 39, 41, 42, 45, 46, 47, 48,
];

pub(crate) fn replay(namespace: &mut Namespace, edits: &[u8]) -> Result<u64, HdfsError> {
    let frames = hdfs_journalnode::read_frames(edits)?;
    let mut last = namespace.txid;
    for frame in &frames {
        edits::apply(namespace, frame.code, &frame.body)?;
        last = frame.txid;
    }
    namespace.txid = last;
    Ok(last)
}

pub(crate) fn field_count(left: &Namespace, right: &Namespace) -> Result<u64, String> {
    let mut compared = 0u64;
    let mut mismatches = Vec::new();
    same(
        &mut compared,
        &mut mismatches,
        "namespace_id",
        &left.namespace_id,
        &right.namespace_id,
    );
    same(
        &mut compared,
        &mut mismatches,
        "txid",
        &left.txid,
        &right.txid,
    );
    same(
        &mut compared,
        &mut mismatches,
        "genstamp_v1",
        &left.genstamp_v1,
        &right.genstamp_v1,
    );
    same(
        &mut compared,
        &mut mismatches,
        "genstamp_v2",
        &left.genstamp_v2,
        &right.genstamp_v2,
    );
    same(
        &mut compared,
        &mut mismatches,
        "genstamp_v1_limit",
        &left.genstamp_v1_limit,
        &right.genstamp_v1_limit,
    );
    same(
        &mut compared,
        &mut mismatches,
        "last_block_id",
        &left.last_block_id,
        &right.last_block_id,
    );
    same(
        &mut compared,
        &mut mismatches,
        "last_striped_block_id",
        &left.last_striped_block_id,
        &right.last_striped_block_id,
    );
    same(
        &mut compared,
        &mut mismatches,
        "last_inode_id",
        &left.last_inode_id,
        &right.last_inode_id,
    );
    same(
        &mut compared,
        &mut mismatches,
        "rolling_upgrade_start",
        &left.rolling_upgrade_start,
        &right.rolling_upgrade_start,
    );
    same(
        &mut compared,
        &mut mismatches,
        "next_directive_id",
        &left.next_directive_id,
        &right.next_directive_id,
    );
    same(
        &mut compared,
        &mut mismatches,
        "erasure_policy_count",
        &left.erasure_policies.len(),
        &right.erasure_policies.len(),
    );
    let policies = left
        .erasure_policies
        .len()
        .max(right.erasure_policies.len());
    for index in 0..policies {
        let l = left.erasure_policies.get(index);
        let r = right.erasure_policies.get(index);
        same(
            &mut compared,
            &mut mismatches,
            &format!("erasure[{index}].id"),
            &l.map(|policy| policy.id),
            &r.map(|policy| policy.id),
        );
        same(
            &mut compared,
            &mut mismatches,
            &format!("erasure[{index}].state"),
            &l.and_then(|policy| policy.state),
            &r.and_then(|policy| policy.state),
        );
    }
    same(
        &mut compared,
        &mut mismatches,
        "inode_count",
        &left.nodes.len(),
        &right.nodes.len(),
    );
    let mut ids: Vec<u64> = left.nodes.keys().copied().collect();
    for id in right.nodes.keys() {
        if !ids.contains(id) {
            ids.push(*id);
        }
    }
    ids.sort_unstable();
    for id in ids {
        compare_node(
            &mut compared,
            &mut mismatches,
            id,
            left.nodes.get(&id),
            right.nodes.get(&id),
            left,
            right,
        );
    }
    same(
        &mut compared,
        &mut mismatches,
        "cache_pool_count",
        &left.cache_pools.len(),
        &right.cache_pools.len(),
    );
    let mut pools: Vec<&str> = left.cache_pools.keys().map(String::as_str).collect();
    for name in right.cache_pools.keys() {
        if !pools.contains(&name.as_str()) {
            pools.push(name);
        }
    }
    pools.sort_unstable();
    for name in pools {
        compare_pool(
            &mut compared,
            &mut mismatches,
            name,
            left.cache_pools.get(name),
            right.cache_pools.get(name),
        );
    }
    same(
        &mut compared,
        &mut mismatches,
        "cache_directive_count",
        &left.cache_directives.len(),
        &right.cache_directives.len(),
    );
    let mut directives: Vec<i64> = left.cache_directives.keys().copied().collect();
    for id in right.cache_directives.keys() {
        if !directives.contains(id) {
            directives.push(*id);
        }
    }
    directives.sort_unstable();
    for id in directives {
        compare_directive(
            &mut compared,
            &mut mismatches,
            id,
            left.cache_directives.get(&id),
            right.cache_directives.get(&id),
        );
    }
    if mismatches.is_empty() {
        Ok(compared)
    } else {
        Err(format!(
            "{} fields compared, {} mismatches: {}",
            compared,
            mismatches.len(),
            mismatches.join("; ")
        ))
    }
}

fn compare_node(
    compared: &mut u64,
    mismatches: &mut Vec<String>,
    id: u64,
    left: Option<&Node>,
    right: Option<&Node>,
    left_ns: &Namespace,
    right_ns: &Namespace,
) {
    let (Some(left), Some(right)) = (left, right) else {
        same(
            compared,
            mismatches,
            &format!("inode.{id}"),
            &left.is_some(),
            &right.is_some(),
        );
        return;
    };
    let path = format!("inode.{id}");
    same(
        compared,
        mismatches,
        &format!("{path}.name"),
        &left.name,
        &right.name,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.parent"),
        &left.parent,
        &right.parent,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.kind"),
        &left.kind,
        &right.kind,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.user"),
        &left.user,
        &right.user,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.group"),
        &left.group,
        &right.group,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.mode"),
        &left.mode,
        &right.mode,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.mtime"),
        &left.mtime,
        &right.mtime,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.atime"),
        &left.atime,
        &right.atime,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.replication"),
        &left.replication,
        &right.replication,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.block_size"),
        &left.block_size,
        &right.block_size,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.storage_policy"),
        &left.storage_policy,
        &right.storage_policy,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.ns_quota"),
        &left.ns_quota,
        &right.ns_quota,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.ds_quota"),
        &left.ds_quota,
        &right.ds_quota,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.target"),
        &left.target,
        &right.target,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.lease"),
        &left.client_name,
        &right.client_name,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.lease_machine"),
        &left.client_machine,
        &right.client_machine,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.block_count"),
        &left.blocks.len(),
        &right.blocks.len(),
    );
    let blocks = left.blocks.len().max(right.blocks.len());
    for index in 0..blocks {
        let l = left.blocks.get(index);
        let r = right.blocks.get(index);
        same(
            compared,
            mismatches,
            &format!("{path}.block[{index}].id"),
            &l.map(|block| block.id),
            &r.map(|block| block.id),
        );
        same(
            compared,
            mismatches,
            &format!("{path}.block[{index}].bytes"),
            &l.map(|block| block.num_bytes),
            &r.map(|block| block.num_bytes),
        );
        same(
            compared,
            mismatches,
            &format!("{path}.block[{index}].genstamp"),
            &l.map(|block| block.gen_stamp),
            &r.map(|block| block.gen_stamp),
        );
    }
    same(
        compared,
        mismatches,
        &format!("{path}.type_quotas"),
        &left.type_quotas,
        &right.type_quotas,
    );
    let left_children = child_names(left_ns, left);
    let right_children = child_names(right_ns, right);
    same(
        compared,
        mismatches,
        &format!("{path}.children"),
        &left_children,
        &right_children,
    );
}

fn child_names(namespace: &Namespace, node: &Node) -> Vec<String> {
    let mut names = Vec::new();
    for id in &node.child_ids {
        if let Some(child) = namespace.nodes.get(id) {
            names.push(child.name.clone());
        }
    }
    names.sort();
    names
}

fn compare_pool(
    compared: &mut u64,
    mismatches: &mut Vec<String>,
    name: &str,
    left: Option<&CachePool>,
    right: Option<&CachePool>,
) {
    let (Some(left), Some(right)) = (left, right) else {
        same(
            compared,
            mismatches,
            &format!("pool.{name}"),
            &left.is_some(),
            &right.is_some(),
        );
        return;
    };
    let path = format!("pool.{name}");
    same(
        compared,
        mismatches,
        &format!("{path}.owner"),
        &left.owner,
        &right.owner,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.group"),
        &left.group,
        &right.group,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.mode"),
        &left.mode,
        &right.mode,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.limit"),
        &left.limit,
        &right.limit,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.max_relative_expiry"),
        &left.max_relative_expiry_ms,
        &right.max_relative_expiry_ms,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.default_replication"),
        &left.default_replication,
        &right.default_replication,
    );
}

fn compare_directive(
    compared: &mut u64,
    mismatches: &mut Vec<String>,
    id: i64,
    left: Option<&CacheDirective>,
    right: Option<&CacheDirective>,
) {
    let (Some(left), Some(right)) = (left, right) else {
        same(
            compared,
            mismatches,
            &format!("directive.{id}"),
            &left.is_some(),
            &right.is_some(),
        );
        return;
    };
    let path = format!("directive.{id}");
    same(
        compared,
        mismatches,
        &format!("{path}.path"),
        &left.path,
        &right.path,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.replication"),
        &left.replication,
        &right.replication,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.pool"),
        &left.pool,
        &right.pool,
    );
    same(
        compared,
        mismatches,
        &format!("{path}.expiration"),
        &left.expiration,
        &right.expiration,
    );
}

fn same<T: PartialEq + std::fmt::Debug>(
    compared: &mut u64,
    mismatches: &mut Vec<String>,
    name: &str,
    left: &T,
    right: &T,
) {
    *compared += 1;
    if left != right {
        mismatches.push(format!("{name}: java={left:?} rust={right:?}"));
    }
}

/// Load `base`, replay `edits`, and return the namespace that `write_image` would publish.
pub(crate) fn rust_image(base: &Path, edits: &[u8], out: &Path) -> Result<Namespace, HdfsError> {
    let mut namespace = read_image(base)?;
    replay(&mut namespace, edits)?;
    let mut file = File::create(out).map_err(|err| HdfsError::Protocol(err.to_string()))?;
    write_image(&namespace, &mut file)?;
    drop(file);
    read_image(out)
}

pub(crate) fn edits_cover_implemented(edits: &[u8]) -> Result<(), String> {
    let frames = hdfs_journalnode::read_frames(edits).map_err(|err| err.to_string())?;
    let mut seen = Vec::new();
    for frame in &frames {
        if !seen.contains(&frame.code) {
            seen.push(frame.code);
        }
    }
    seen.sort_unstable();
    let mut want = IMPLEMENTED.to_vec();
    want.sort_unstable();
    if seen != want {
        return Err(format!(
            "edit opcodes {seen:?} are not the implemented set {want:?}"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;

    #[test]
    fn namespace_state_gate() {
        let Ok(edits_path) = env::var("HDFS_STATE_EDITS") else {
            return;
        };
        let java_image = env::var("HDFS_STATE_JAVA").expect("HDFS_STATE_JAVA");
        let base = env::var("HDFS_STATE_BASE").expect("HDFS_STATE_BASE");
        let report = env::var("HDFS_STATE_REPORT").expect("HDFS_STATE_REPORT");
        let edits = std::fs::read(&edits_path).unwrap();
        edits_cover_implemented(&edits).unwrap();
        let dir = std::env::temp_dir().join(format!("hdfs-state-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let rust_path = dir.join("rust.fsimage");
        let rust = rust_image(Path::new(&base), &edits, &rust_path).unwrap();
        let java = read_image(Path::new(&java_image)).unwrap();
        let java_rust = field_count(&java, &rust).unwrap_or_else(|err| panic!("{err}"));
        let round_path = dir.join("round.fsimage");
        let mut file = File::create(&round_path).unwrap();
        write_image(&rust, &mut file).unwrap();
        drop(file);
        let round = read_image(&round_path).unwrap();
        let round_trip = field_count(&rust, &round).unwrap_or_else(|err| panic!("{err}"));
        let fields = java_rust + round_trip;
        std::fs::write(
            report,
            format!("namespace fields={fields} java_rust={java_rust} round_trip={round_trip}\n"),
        )
        .unwrap();
        println!("namespace fields={fields} java_rust={java_rust} round_trip={round_trip}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
