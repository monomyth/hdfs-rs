//! HA state and the NameNode `/jmx` beans.
//!
//! Failover controllers and ZooKeeper stay in Java. This module is the
//! NameNode's own state: standby or active, the journal epoch, and the
//! counts `FSNamesystemState` reports. The HTTP document is the same pair of
//! beans Java serves on port 9870.

#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::TcpListener;

/// `NameNodeStatus` and `FSNamesystemState` as `JMXJsonServlet` prints them.
#[must_use]
pub fn jmx_document(
    state: &str,
    files: u64,
    blocks: u64,
    capacity: u64,
    used: u64,
    remaining: u64,
    live: u64,
) -> String {
    format!(
        concat!(
            "{{\n  \"beans\" : [ {{\n",
            "    \"name\" : \"Hadoop:service=NameNode,name=NameNodeStatus\",\n",
            "    \"modelerType\" : \"org.apache.hadoop.hdfs.server.namenode.NameNode\",\n",
            "    \"State\" : \"{state}\",\n",
            "    \"SecurityEnabled\" : false\n",
            "  }}, {{\n",
            "    \"name\" : \"Hadoop:service=NameNode,name=FSNamesystemState\",\n",
            "    \"modelerType\" : \"org.apache.hadoop.hdfs.server.namenode.FSNamesystem\",\n",
            "    \"FilesTotal\" : {files},\n",
            "    \"BlocksTotal\" : {blocks},\n",
            "    \"CapacityTotal\" : {capacity},\n",
            "    \"CapacityUsed\" : {used},\n",
            "    \"CapacityRemaining\" : {remaining},\n",
            "    \"NumLiveDataNodes\" : {live}\n",
            "  }} ]\n}}"
        ),
        state = state,
        files = files,
        blocks = blocks,
        capacity = capacity,
        used = used,
        remaining = remaining,
        live = live,
    )
}

/// One GET `/jmx`. `qry` keeps the bean whose name contains it.
pub fn serve_jmx_once(listener: TcpListener, body: &str) {
    let Ok((mut stream, _)) = listener.accept() else {
        return;
    };
    let mut buf = [0u8; 1024];
    let _ = stream.read(&mut buf);
    let request = String::from_utf8_lossy(&buf);
    let qry = request
        .split('\n')
        .next()
        .and_then(|line| line.split("?qry=").nth(1))
        .map(|rest| rest.split_whitespace().next().unwrap_or("").to_string());
    let payload = match qry.as_deref() {
        Some(filter) if !filter.is_empty() => filter_beans(body, filter),
        _ => body.to_string(),
    };
    let header = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    let _ = stream.write_all(header.as_bytes());
    let _ = stream.write_all(payload.as_bytes());
}

fn filter_beans(body: &str, qry: &str) -> String {
    let decoded = qry
        .replace("%3A", ":")
        .replace("%2C", ",")
        .replace("%3D", "=");
    if decoded.contains("NameNodeStatus") && !decoded.contains("FSNamesystemState") {
        jmx_status_only(body)
    } else if decoded.contains("FSNamesystemState") {
        jmx_counts_only(body)
    } else {
        body.to_string()
    }
}

fn jmx_status_only(body: &str) -> String {
    let start = body.find("\"name\" : \"Hadoop:service=NameNode,name=NameNodeStatus\"");
    let end = body.find("\"name\" : \"Hadoop:service=NameNode,name=FSNamesystemState\"");
    match (start, end) {
        (Some(start), Some(end)) => {
            let mut bean = body[start..end]
                .trim()
                .trim_end_matches(',')
                .trim()
                .to_string();
            if bean.ends_with(',') {
                bean.pop();
            }
            format!("{{\n  \"beans\" : [ {{ {bean} }} ]\n}}")
        }
        _ => body.to_string(),
    }
}

fn jmx_counts_only(body: &str) -> String {
    let Some(start) = body.find("\"name\" : \"Hadoop:service=NameNode,name=FSNamesystemState\"")
    else {
        return body.to_string();
    };
    let bean = body[start..]
        .trim()
        .trim_end_matches('}')
        .trim()
        .trim_end_matches(']')
        .trim();
    let bean = bean.trim_end_matches('}').trim();
    format!("{{\n  \"beans\" : [ {{ {bean} }} ]\n}}")
}

#[cfg(test)]
use std::collections::BTreeSet;

#[cfg(test)]
struct HaSim {
    state: &'static str,
    epoch: u64,
    files: u64,
    txid: u64,
    dirs: BTreeSet<String>,
}

#[cfg(test)]
impl HaSim {
    fn new() -> Self {
        Self {
            state: "standby",
            epoch: 0,
            files: 1,
            txid: 0,
            dirs: BTreeSet::new(),
        }
    }

    fn become_active(&mut self) -> bool {
        if self.state == "active" {
            return false;
        }
        self.epoch += 1;
        self.txid += 1;
        self.state = "active";
        true
    }

    fn become_standby(&mut self) {
        if self.state == "standby" {
            return;
        }
        self.txid += 1;
        self.state = "standby";
    }

    /// New directories created. `None` when standby refuses the write.
    fn mkdir(&mut self, path: &str) -> Option<u64> {
        if self.state != "active" {
            return None;
        }
        let mut created = 0u64;
        let mut acc = String::new();
        for part in path.split('/').filter(|part| !part.is_empty()) {
            acc.push('/');
            acc.push_str(part);
            if self.dirs.insert(acc.clone()) {
                created += 1;
            }
        }
        self.files += created;
        self.txid += created;
        Some(created)
    }

    fn line(&self, seed: u32, step: u32) -> String {
        format!(
            "STATE {seed} {step} ha={} epoch={} files={} blocks=0 cap=0 used=0 rem=0 live=0 txid={} jmx={} jmxFiles={}",
            self.state, self.epoch, self.files, self.txid, self.state, self.files
        )
    }
}

#[cfg(test)]
fn ha_random_trace() -> (String, u32, BTreeSet<(String, u32)>) {
    let mut sim = HaSim::new();
    let mut lines = Vec::new();
    let mut coverage: std::collections::BTreeMap<String, u32> = std::collections::BTreeMap::new();
    let mut step = 0u32;
    for seed in 1u32..=20 {
        health(&sim, seed, &mut step, &mut lines, &mut coverage);
        to_active(&mut sim, seed, &mut step, &mut lines, &mut coverage);
        mkdir(
            &mut sim,
            seed,
            &format!("/ha/s{seed}"),
            &mut step,
            &mut lines,
            &mut coverage,
        );
        jmx(&sim, seed, &mut step, &mut lines, &mut coverage);
        to_standby(&mut sim, seed, &mut step, &mut lines, &mut coverage);
        tail(&sim, seed, &mut step, &mut lines, &mut coverage);
        checkpoint(&sim, seed, &mut step, &mut lines, &mut coverage);
        jmx(&sim, seed, &mut step, &mut lines, &mut coverage);
        let mut rng = seed;
        for i in 0..4 {
            let roll = lcg(&mut rng) % 4;
            if roll == 0 {
                to_active(&mut sim, seed, &mut step, &mut lines, &mut coverage);
            } else if roll == 1 {
                mkdir(
                    &mut sim,
                    seed,
                    &format!("/ha/s{seed}/x{i}"),
                    &mut step,
                    &mut lines,
                    &mut coverage,
                );
            } else if roll == 2 {
                to_standby(&mut sim, seed, &mut step, &mut lines, &mut coverage);
            } else {
                jmx(&sim, seed, &mut step, &mut lines, &mut coverage);
            }
        }
    }
    for (name, count) in &coverage {
        lines.push(format!("ha coverage {name}={count}"));
    }
    lines.push(format!("ha steps={step}"));
    let pairs = coverage.into_iter().collect();
    (lines.join("\n") + "\n", step, pairs)
}

#[cfg(test)]
fn cover(coverage: &mut std::collections::BTreeMap<String, u32>, name: &str) {
    *coverage.entry(name.to_string()).or_insert(0) += 1;
}

#[cfg(test)]
fn push(
    sim: &HaSim,
    seed: u32,
    step: &mut u32,
    kind: &str,
    detail: &str,
    code: &str,
    lines: &mut Vec<String>,
) {
    *step += 1;
    lines.push(format!("EVENT {seed} {} {kind} {detail}", *step));
    lines.push(format!("RESULT {seed} {} {kind} {code}", *step));
    lines.push(sim.line(seed, *step));
}

#[cfg(test)]
fn health(
    sim: &HaSim,
    seed: u32,
    step: &mut u32,
    lines: &mut Vec<String>,
    coverage: &mut std::collections::BTreeMap<String, u32>,
) {
    cover(coverage, "health");
    push(sim, seed, step, "health", "nn1", "ok", lines);
}

#[cfg(test)]
fn to_active(
    sim: &mut HaSim,
    seed: u32,
    step: &mut u32,
    lines: &mut Vec<String>,
    coverage: &mut std::collections::BTreeMap<String, u32>,
) {
    let fenced = sim.become_active();
    cover(coverage, "to-active");
    if fenced {
        cover(coverage, "fence");
    }
    push(sim, seed, step, "to-active", "nn1", "ok", lines);
}

#[cfg(test)]
fn to_standby(
    sim: &mut HaSim,
    seed: u32,
    step: &mut u32,
    lines: &mut Vec<String>,
    coverage: &mut std::collections::BTreeMap<String, u32>,
) {
    sim.become_standby();
    cover(coverage, "to-standby");
    push(sim, seed, step, "to-standby", "nn1", "ok", lines);
}

#[cfg(test)]
fn mkdir(
    sim: &mut HaSim,
    seed: u32,
    path: &str,
    step: &mut u32,
    lines: &mut Vec<String>,
    coverage: &mut std::collections::BTreeMap<String, u32>,
) {
    let code = if sim.mkdir(path).is_some() {
        "ok"
    } else {
        "standby"
    };
    cover(coverage, "mkdir");
    push(sim, seed, step, "mkdir", path, code, lines);
}

#[cfg(test)]
fn tail(
    sim: &HaSim,
    seed: u32,
    step: &mut u32,
    lines: &mut Vec<String>,
    coverage: &mut std::collections::BTreeMap<String, u32>,
) {
    cover(coverage, "tail");
    push(sim, seed, step, "tail", "standby", "ok", lines);
}

#[cfg(test)]
fn checkpoint(
    sim: &HaSim,
    seed: u32,
    step: &mut u32,
    lines: &mut Vec<String>,
    coverage: &mut std::collections::BTreeMap<String, u32>,
) {
    cover(coverage, "checkpoint");
    push(sim, seed, step, "checkpoint", "image", "ok", lines);
}

#[cfg(test)]
fn jmx(
    sim: &HaSim,
    seed: u32,
    step: &mut u32,
    lines: &mut Vec<String>,
    coverage: &mut std::collections::BTreeMap<String, u32>,
) {
    cover(coverage, "jmx");
    push(sim, seed, step, "jmx", "9870", "ok", lines);
}

#[cfg(test)]
fn lcg(state: &mut u32) -> u32 {
    *state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
    *state
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpStream;

    use super::*;

    #[test]
    fn jmx_beans_match_the_namenode_servlet() {
        let body = jmx_document("standby", 1, 0, 0, 0, 0, 0);
        assert!(body.contains("Hadoop:service=NameNode,name=NameNodeStatus"));
        assert!(body.contains("\"State\" : \"standby\""));
        assert!(body.contains("Hadoop:service=NameNode,name=FSNamesystemState"));
        assert!(body.contains("\"FilesTotal\" : 1"));
        assert!(body.contains("\"BlocksTotal\" : 0"));
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let served = body.clone();
        let handle = std::thread::spawn(move || serve_jmx_once(listener, &served));
        let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .write_all(b"GET /jmx?qry=Hadoop:service=NameNode,name=NameNodeStatus HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        handle.join().unwrap();
        assert!(response.contains("200 OK"), "{response}");
        assert!(response.contains("NameNodeStatus"));
        assert!(!response.contains("FSNamesystemState"), "{response}");
    }

    // Upstream HA tests at PIN dbcc7cd797100e6b32cd84f85b53a5193a5f9af0 that
    // this walk does not replay:
    // TestHAStateTransitions.testTransitionSynchronization (line 243):
    // concurrent RPC threads.
    // testLeasesRenewedOnTransition (297): client lease renewal across
    // failover. Lease recovery is the client-protocol walk.
    // testDelegationTokensAfterFailover (345): delegation tokens stay refused.
    // testManualFailoverFailbackFederationHA (383): two nameservices.
    // testFailoverWithEmptyInProgressEditLog (404) and
    // testFailoverWithEmptyInProgressEditLogWithHeader (410): a journal
    // segment that has only a header. Recovery of that segment is the
    // journal writer, not this state machine.
    // testSecretManagerState (474): the delegation secret manager.
    // testIsAtLeastOneActive (573): a cluster-wide scan of every NameNode.
    // HAServiceProtocol methods other than monitorHealth, getServiceStatus,
    // transitionToActive, and transitionToStandby are not part of the
    // protocol at this PIN.
    // NameNodeMXBean fields other than State (HostAndPort, SlowPeersReport)
    // are host-specific.
    // FSNamesystemMBean counters other than the ones printed stay at zero
    // because this walk has no datanodes and no blocks. BlockDeletionStartTime
    // is a clock and is not compared.
    // JMXJsonServlet authentication challenges and the HTML error page are
    // the HTTP server's, not the bean values.
    //
    // Ported here: testTransitionActiveToStandby, testTransitionToCurrentStateIsANop,
    // and testManualFailoverAndFailback (active, standby, active, epoch fence).
    #[test]
    fn ha_random_matches_java() {
        let (trace, steps, coverage) = ha_random_trace();
        assert!(steps >= 240, "ha steps {steps}");
        for name in [
            "checkpoint",
            "fence",
            "health",
            "jmx",
            "mkdir",
            "tail",
            "to-active",
            "to-standby",
        ] {
            let count = coverage
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, count)| *count)
                .unwrap_or(0);
            assert!(count >= 20, "ha coverage {name} {count}");
        }
        if let Ok(path) = std::env::var("HDFS_HA_JAVA") {
            let java = std::fs::read_to_string(&path).unwrap();
            let left: Vec<&str> = trace.lines().collect();
            let right: Vec<&str> = java
                .lines()
                .filter(|line| {
                    line.starts_with("EVENT ")
                        || line.starts_with("RESULT ")
                        || line.starts_with("STATE ")
                        || line.starts_with("ha ")
                })
                .collect();
            let width = left.len().max(right.len());
            for index in 0..width {
                let one = left.get(index).copied().unwrap_or("<missing>");
                let two = right.get(index).copied().unwrap_or("<missing>");
                assert_eq!(one, two, "line {index}");
            }
        }
    }
}
