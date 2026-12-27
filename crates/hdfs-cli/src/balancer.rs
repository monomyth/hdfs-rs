//! `hdfs balancer` for Hadoop 3.5.0.
//!
//! The process reads live DataNode utilization, asks the NameNode for
//! candidate blocks, and moves them with `REPLACE_BLOCK`.

use std::collections::BTreeSet;
use std::thread;
use std::time::Duration;

use hdfs_client::{
    block_pool_id, bytes_to_shed, choose_target, get_blocks, live_balancer_nodes, nodes_by_uuid,
    plan_utilization, upgrade_finalized, BalancerOptions, BalancerPolicy, Names, Rpc,
};
use hdfs_datanode::{client_replace_block, TransferNode};
use hdfs_proto::vendor::hadoop::hdfs::DatanodeIdProto;
use hdfs_proto::HdfsError;

use crate::CliError;

pub fn parse_balancer(args: &[String]) -> Result<BalancerOptions, String> {
    let mut options = BalancerOptions::default();
    let mut i = 0usize;
    while i < args.len() {
        match args[i].as_str() {
            "-threshold" => {
                i += 1;
                let Some(raw) = args.get(i) else {
                    return Err("Threshold value is missing".into());
                };
                let threshold: f64 = raw.parse().map_err(|_| {
                    format!("Expecting a number in the range of [1.0, 100.0]: {raw}")
                })?;
                if !(1.0..=100.0).contains(&threshold) {
                    return Err(format!(
                        "Expecting a number in the range of [1.0, 100.0]: {raw}"
                    ));
                }
                options.threshold = threshold;
            }
            "-policy" => {
                i += 1;
                let Some(raw) = args.get(i) else {
                    return Err("Policy value is missing".into());
                };
                options.policy = match raw.to_ascii_lowercase().as_str() {
                    "datanode" => BalancerPolicy::Datanode,
                    "blockpool" => BalancerPolicy::Blockpool,
                    other => return Err(format!("Illegal policy name: {other}")),
                };
            }
            "-idleiterations" => {
                i += 1;
                let Some(raw) = args.get(i) else {
                    return Err("idleiterations value is missing".into());
                };
                options.idle_iterations = raw
                    .parse()
                    .map_err(|_| format!("idleiterations is not an integer: {raw}"))?;
            }
            "-runDuringUpgrade" => options.run_during_upgrade = true,
            "-exclude" => {
                i = take_hosts(args, i, &mut options.exclude)?;
            }
            "-include" => {
                i = take_hosts(args, i, &mut options.include)?;
            }
            "-source" => {
                i = take_hosts(args, i, &mut options.source)?;
            }
            other => return Err(format!("unknown balancer option {other}")),
        }
        i += 1;
    }
    if !options.exclude.is_empty() && !options.include.is_empty() {
        return Err("-exclude and -include options cannot be specified together.".into());
    }
    Ok(options)
}

fn take_hosts(
    args: &[String],
    mut index: usize,
    into: &mut BTreeSet<String>,
) -> Result<usize, String> {
    index += 1;
    let Some(raw) = args.get(index) else {
        return Err("host list is missing".into());
    };
    if raw == "-f" {
        index += 1;
        let Some(path) = args.get(index) else {
            return Err("host list file is missing".into());
        };
        let text = std::fs::read_to_string(path).map_err(|err| format!("{path}: {err}"))?;
        for line in text.lines() {
            let host = line.trim();
            if !host.is_empty() && !host.starts_with('#') {
                into.insert(host.to_string());
            }
        }
    } else {
        for host in raw.split(',') {
            let host = host.trim();
            if !host.is_empty() {
                into.insert(host.to_string());
            }
        }
    }
    Ok(index)
}

pub fn run_balancer<R: Rpc>(
    names: &mut Names<'_, R>,
    options: &BalancerOptions,
    min_block_size: u64,
) -> Result<String, CliError> {
    if !options.run_during_upgrade && !upgrade_finalized(names)? {
        return Err(CliError::Hdfs(HdfsError::Protocol(
            "Balancer exiting as upgrade is not finalized, please finalize the HDFS upgrade before running the balancer.".into(),
        )));
    }
    let pool = block_pool_id(names)?;
    let mut moved = 0u64;
    let mut idle = 0i32;
    let mut out = String::new();
    loop {
        let nodes = live_balancer_nodes(names)?;
        let plan = plan_utilization(&nodes, options);
        if plan.over.is_empty() || plan.under.is_empty() {
            out.push_str("The cluster is balanced. Exiting\n");
            return Ok(out);
        }
        let by_uuid = nodes_by_uuid(&nodes);
        let mut iteration_moved = 0u64;
        for source_id in &plan.over {
            let Some(source) = by_uuid.get(source_id) else {
                continue;
            };
            let shed = bytes_to_shed(source, plan.average, options.threshold).max(1);
            let candidates = get_blocks(
                names,
                &DatanodeIdProto {
                    ip_addr: source.ip.clone(),
                    host_name: source.host.clone(),
                    datanode_uuid: source.uuid.clone(),
                    xfer_port: source.xfer_port,
                    info_port: 0,
                    ipc_port: source.ipc_port,
                    info_secure_port: None,
                },
                shed,
                min_block_size,
            )?;
            for block in candidates {
                let Some(target) = choose_target(&block.holders, &nodes, &plan.under) else {
                    continue;
                };
                let source_node = TransferNode {
                    ip: source.ip.clone(),
                    host: source.host.clone(),
                    uuid: source.uuid.clone(),
                    xfer_port: source.xfer_port,
                    info_port: 0,
                    ipc_port: source.ipc_port,
                };
                let target_node = TransferNode {
                    ip: target.ip.clone(),
                    host: target.host.clone(),
                    uuid: target.uuid.clone(),
                    xfer_port: target.xfer_port,
                    info_port: 0,
                    ipc_port: target.ipc_port,
                };
                match client_replace_block(
                    &pool,
                    block.block_id,
                    block.generation,
                    &source_node,
                    &target_node,
                    &source.uuid,
                ) {
                    Ok(()) => {
                        iteration_moved = iteration_moved.saturating_add(block.bytes);
                        moved = moved.saturating_add(block.bytes);
                    }
                    Err(err) => {
                        eprintln!("hdfs: move block {} failed: {err}", block.block_id);
                    }
                }
            }
        }
        out.push_str(&format!(
            "Bytes Already Moved: {moved}\nBytes Moved In Iteration: {iteration_moved}\n"
        ));
        if iteration_moved == 0 {
            idle += 1;
            if options.idle_iterations >= 0 && idle >= options.idle_iterations {
                out.push_str(&format!(
                    "No block has been moved for {} iterations. Exiting...\n",
                    options.idle_iterations
                ));
                return Ok(out);
            }
            thread::sleep(Duration::from_secs(1));
        } else {
            idle = 0;
            // Give the NameNode a heartbeat to record the new replica and
            // invalidate the source copy when the block is over-replicated.
            thread::sleep(Duration::from_secs(2));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn parses_hadoop_balancer_flags() {
        let options = parse_balancer(&args(&[
            "-threshold",
            "5",
            "-policy",
            "blockpool",
            "-idleiterations",
            "2",
            "-runDuringUpgrade",
            "-source",
            "dn-a,dn-b",
        ]))
        .unwrap();
        assert_eq!(options.threshold, 5.0);
        assert_eq!(options.policy, BalancerPolicy::Blockpool);
        assert_eq!(options.idle_iterations, 2);
        assert!(options.run_during_upgrade);
        assert!(options.source.contains("dn-a"));
        assert!(parse_balancer(&args(&["-threshold", "0"])).is_err());
        assert!(parse_balancer(&args(&["-exclude", "a", "-include", "b"])).is_err());
    }
}
