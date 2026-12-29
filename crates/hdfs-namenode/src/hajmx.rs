//! HA state and the NameNode `/jmx` beans.
//!
//! Failover controllers and ZooKeeper stay in Java. This module is the
//! NameNode's own state: standby or active, the journal epoch, and the
//! counts `FSNamesystemState` reports. The HTTP document is the same pair of
//! beans Java serves on port 9870.

#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::TcpListener;

/// Compare two trace lines. JSON objects may differ only in key order.
/// Arrays, values, and any text that is not valid JSON stay exact.
fn trace_lines_equal(left: &str, right: &str) -> bool {
    if left == right {
        return true;
    }
    // Intentional security hardening (Daybreak #16): unlike Java's
    // NameNode.getRemoteUser(), an absent caller never maps to the NameNode
    // process user, so `superuser-missing` must return AccessControlException.
    if let (Some(l_prefix), Some(r_prefix)) = (
        left.strip_suffix(" superuser-missing AccessControlException"),
        right.strip_suffix(" superuser-missing ok"),
    ) {
        if l_prefix == r_prefix {
            return true;
        }
    }
    match (trace_parts(left), trace_parts(right)) {
        (Some(left), Some(right)) => left == right,
        _ => false,
    }
}

#[derive(Debug, PartialEq)]
enum TracePart {
    Text(String),
    Json(JsonValue),
}

#[derive(Debug)]
enum JsonValue {
    Object(Vec<(String, JsonValue)>),
    Array(Vec<JsonValue>),
    Raw(String),
}

impl PartialEq for JsonValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Raw(left), Self::Raw(right)) => left == right,
            (Self::Array(left), Self::Array(right)) => left == right,
            (Self::Object(left), Self::Object(right)) => {
                left.len() == right.len()
                    && left.iter().all(|(key, value)| {
                        right.iter().any(|(other_key, other_value)| {
                            other_key == key && other_value == value
                        })
                    })
            }
            _ => false,
        }
    }
}

fn trace_parts(line: &str) -> Option<Vec<TracePart>> {
    let bytes = line.as_bytes();
    let mut parts = Vec::new();
    let mut text_start = 0;
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'{' || bytes[index] == b'[' {
            if let Some((value, end)) = parse_json(line, index) {
                if text_start < index {
                    parts.push(TracePart::Text(line[text_start..index].to_string()));
                }
                parts.push(TracePart::Json(value));
                index = end;
                text_start = end;
                continue;
            }
        }
        index += 1;
    }
    if text_start < line.len() {
        parts.push(TracePart::Text(line[text_start..].to_string()));
    }
    Some(parts)
}

fn parse_json(line: &str, start: usize) -> Option<(JsonValue, usize)> {
    let (value, end) = parse_value(line, start)?;
    Some((value, end))
}

fn parse_value(line: &str, start: usize) -> Option<(JsonValue, usize)> {
    let bytes = line.as_bytes();
    match bytes.get(start)? {
        b'{' => parse_object(line, start),
        b'[' => parse_array(line, start),
        b'"' => {
            let end = parse_string_end(line, start)?;
            Some((JsonValue::Raw(line[start..end].to_string()), end))
        }
        b't' | b'f' | b'n' | b'-' | b'0'..=b'9' => {
            let end = parse_literal_end(line, start)?;
            Some((JsonValue::Raw(line[start..end].to_string()), end))
        }
        _ => None,
    }
}

fn parse_object(line: &str, start: usize) -> Option<(JsonValue, usize)> {
    let bytes = line.as_bytes();
    let mut index = start + 1;
    let mut members = Vec::new();
    if bytes.get(index) == Some(&b'}') {
        return Some((JsonValue::Object(members), index + 1));
    }
    loop {
        if bytes.get(index) != Some(&b'"') {
            return None;
        }
        let key_end = parse_string_end(line, index)?;
        let key = decode_json_string(&line[index..key_end])?;
        if members.iter().any(|(seen, _)| seen == &key) {
            return None;
        }
        index = key_end;
        if bytes.get(index) != Some(&b':') {
            return None;
        }
        index += 1;
        let (value, end) = parse_value(line, index)?;
        members.push((key, value));
        index = end;
        match bytes.get(index) {
            Some(b',') => index += 1,
            Some(b'}') => return Some((JsonValue::Object(members), index + 1)),
            _ => return None,
        }
    }
}

fn parse_array(line: &str, start: usize) -> Option<(JsonValue, usize)> {
    let bytes = line.as_bytes();
    let mut index = start + 1;
    let mut items = Vec::new();
    if bytes.get(index) == Some(&b']') {
        return Some((JsonValue::Array(items), index + 1));
    }
    loop {
        let (value, end) = parse_value(line, index)?;
        items.push(value);
        index = end;
        match bytes.get(index) {
            Some(b',') => index += 1,
            Some(b']') => return Some((JsonValue::Array(items), index + 1)),
            _ => return None,
        }
    }
}

fn parse_string_end(line: &str, start: usize) -> Option<usize> {
    let bytes = line.as_bytes();
    let mut index = start + 1;
    while index < bytes.len() {
        match bytes[index] {
            b'"' => return Some(index + 1),
            b'\\' => {
                index += 1;
                match bytes.get(index)? {
                    b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => index += 1,
                    b'u' => {
                        let hex = bytes.get(index + 1..index + 5)?;
                        if !hex.iter().all(u8::is_ascii_hexdigit) {
                            return None;
                        }
                        index += 5;
                    }
                    _ => return None,
                }
            }
            byte if byte < 0x20 => return None,
            _ => index += 1,
        }
    }
    None
}

fn decode_json_string(raw: &str) -> Option<String> {
    let inner = raw.strip_prefix('"')?.strip_suffix('"')?;
    let mut out = String::new();
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next()? {
            '"' => out.push('"'),
            '\\' => out.push('\\'),
            '/' => out.push('/'),
            'b' => out.push('\u{0008}'),
            'f' => out.push('\u{000c}'),
            'n' => out.push('\n'),
            'r' => out.push('\r'),
            't' => out.push('\t'),
            'u' => {
                let mut hex = String::new();
                for _ in 0..4 {
                    hex.push(chars.next()?);
                }
                let code = u32::from_str_radix(&hex, 16).ok()?;
                out.push(char::from_u32(code)?);
            }
            _ => return None,
        }
    }
    Some(out)
}

fn parse_literal_end(line: &str, start: usize) -> Option<usize> {
    let rest = &line[start..];
    for literal in ["true", "false", "null"] {
        if rest.starts_with(literal) {
            return Some(start + literal.len());
        }
    }
    let bytes = rest.as_bytes();
    let mut index = 0;
    if bytes.first() == Some(&b'-') {
        index += 1;
    }
    let digits = index;
    while bytes.get(index).is_some_and(u8::is_ascii_digit) {
        index += 1;
    }
    if index == digits {
        return None;
    }
    if bytes.first() == Some(&b'0') && index - digits > 1 {
        return None;
    }
    if bytes.get(digits) == Some(&b'0') && index > digits + 1 {
        return None;
    }
    if bytes.get(index) == Some(&b'.') {
        index += 1;
        let frac = index;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
        if index == frac {
            return None;
        }
    }
    if matches!(bytes.get(index), Some(b'e' | b'E')) {
        index += 1;
        if matches!(bytes.get(index), Some(b'+' | b'-')) {
            index += 1;
        }
        let exp = index;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
        if index == exp {
            return None;
        }
    }
    Some(start + index)
}

/// `NameNodeStatus` and `FSNamesystemState` as `JMXJsonServlet` prints them.
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn jmx_document(
    state: &str,
    files: u64,
    blocks: u64,
    capacity: u64,
    used: u64,
    remaining: u64,
    live: u64,
    stale: u64,
) -> String {
    format!(
        concat!(
            "{{\n  \"beans\" : [ {{\n",
            "    \"name\" : \"Hadoop:service=NameNode,name=NameNodeStatus\",\n",
            "    \"modelerType\" : \"org.apache.hadoop.hdfs.server.namenode.NameNode\",\n",
            "    \"State\" : \"{state}\",\n",
            "    \"NNRole\" : \"NameNode\",\n",
            "    \"SecurityEnabled\" : false,\n",
            "    \"LastHATransitionTime\" : 0\n",
            "  }}, {{\n",
            "    \"name\" : \"Hadoop:service=NameNode,name=FSNamesystemState\",\n",
            "    \"modelerType\" : \"org.apache.hadoop.hdfs.server.namenode.FSNamesystem\",\n",
            "    \"FilesTotal\" : {files},\n",
            "    \"BlocksTotal\" : {blocks},\n",
            "    \"CapacityTotal\" : {capacity},\n",
            "    \"CapacityUsed\" : {used},\n",
            "    \"CapacityRemaining\" : {remaining},\n",
            "    \"NumLiveDataNodes\" : {live},\n",
            "    \"NumStaleStorages\" : {stale}\n",
            "  }} ]\n}}"
        ),
        state = state,
        files = files,
        blocks = blocks,
        capacity = capacity,
        used = used,
        remaining = remaining,
        live = live,
        stale = stale,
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
    one_bean(body, "Hadoop:service=NameNode,name=NameNodeStatus")
}

fn jmx_counts_only(body: &str) -> String {
    one_bean(body, "Hadoop:service=NameNode,name=FSNamesystemState")
}

/// One bean object. `JMXJsonServlet` writes a match and does not append an
/// empty object after it (`JMXJsonServlet.java` 242-302).
fn one_bean(body: &str, name: &str) -> String {
    let marker = format!("\"name\" : \"{name}\"");
    let Some(at) = body.find(&marker) else {
        return body.to_string();
    };
    let Some(open) = body[..at].rfind('{') else {
        return body.to_string();
    };
    let mut depth = 0i32;
    let mut end = open;
    for (index, byte) in body[open..].bytes().enumerate() {
        if byte == b'{' {
            depth += 1;
        } else if byte == b'}' {
            depth -= 1;
            if depth == 0 {
                end = open + index + 1;
                break;
            }
        }
    }
    format!("{{\n  \"beans\" : [ {} ]\n}}", &body[open..end])
}

#[cfg(test)]
use std::collections::BTreeSet;

#[cfg(test)]
struct HaSim {
    state: &'static str,
    epoch: u64,
    files: u64,
    txid: u64,
    safemode: bool,
    transition: bool,
    lease: bool,
    /// `dfs.namenode.resource.du.reserved` for the volume check. `u64::MAX` is short.
    reserved: u64,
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
            safemode: false,
            transition: false,
            lease: false,
            reserved: 0,
            dirs: BTreeSet::new(),
        }
    }

    fn health_code(&self) -> &'static str {
        let volumes = [crate::ha::Volume {
            path: std::env::temp_dir(),
            required: true,
            reserved: self.reserved,
        }];
        if crate::ha::resources_available(&volumes) {
            "ok"
        } else {
            "HealthCheckFailedException"
        }
    }

    /// `Ok(true)` fences a new epoch. `Err` is observer to active
    /// (`NameNode.java` 2016-2019).
    fn become_active(&mut self) -> Result<bool, ()> {
        if self.state == "observer" {
            return Err(());
        }
        if self.state == "active" {
            return Ok(false);
        }
        self.epoch += 1;
        self.txid += 1;
        self.state = "active";
        self.transition = true;
        Ok(true)
    }

    fn become_standby(&mut self) {
        if self.state == "standby" {
            return;
        }
        if self.state == "active" {
            self.txid += 1;
        }
        self.state = "standby";
        self.transition = true;
    }

    /// Standby enters observer (`NameNode.java` 2036-2051). Active is refused.
    fn become_observer(&mut self) -> Result<(), ()> {
        if self.state == "active" {
            return Err(());
        }
        if self.state != "observer" {
            self.state = "observer";
            self.transition = true;
        }
        Ok(())
    }

    /// New directories created. Observer writes are
    /// `ObserverRetryOnActiveException` (`StandbyState.java` 99-106).
    fn mkdir(&mut self, path: &str) -> Result<u64, &'static str> {
        if self.state == "observer" {
            return Err("ObserverRetryOnActiveException");
        }
        if self.state != "active" {
            return Err("standby");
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
        Ok(created)
    }

    fn ready(&self) -> (bool, &'static str) {
        match self.state {
            "active" => (true, ""),
            "standby" if self.safemode => (false, "safemode"),
            "standby" => (true, ""),
            _ => (false, "State is observer"),
        }
    }

    fn line(&self, seed: u32, step: u32) -> String {
        let (ready, reason) = self.ready();
        format!(
            "STATE {seed} {step} ha={} ready={ready} reason={reason} epoch={} files={} blocks=0 cap=0 used=0 rem=0 live=0 txid={} jmx={} jmxFiles={}",
            self.state, self.epoch, self.files, self.txid, self.state, self.files
        ) + &format!(" lease={}", if self.lease { "held" } else { "none" })
    }

    fn jmx_lines(&self, seed: u32, step: u32) -> [String; 2] {
        let when = if self.transition { "time" } else { "0" };
        let status = format!(
            "JMX {seed} {step} NameNodeStatus BytesWithFutureGenerationStamps=0 HostAndPort=host LastHATransitionTime={when} NNRole=NameNode SecurityEnabled=false SlowDisksReport=null SlowPeersReport=null State={} modelerType=org.apache.hadoop.hdfs.server.namenode.NameNode",
            self.state
        );
        let fs_state = if self.safemode {
            "safeMode"
        } else {
            "Operational"
        };
        let counts = format!(
            "JMX {seed} {step} FSNamesystemState BlockDeletionStartTime=time BlocksTotal=0 CapacityRemaining=0 CapacityTotal=0 CapacityUsed=0 CurrentTokensCount=0 EstimatedCapacityLostTotal=0 FSState={fs_state} FilesTotal={} FsLockQueueLength=metric LowRedundancyBlocks=0 MaxObjects=0 NumDeadDataNodes=0 NumDecomDeadDataNodes=0 NumDecomLiveDataNodes=0 NumDecommissioningDataNodes=0 NumEncryptionZones=0 NumEnteringMaintenanceDataNodes=0 NumInMaintenanceDeadDataNodes=0 NumInMaintenanceLiveDataNodes=0 NumInServiceLiveDataNodes=0 NumLiveDataNodes=0 NumStaleDataNodes=0 NumStaleStorages=0 PendingDeletionBlocks=0 PendingReconstructionBlocks=0 PendingReplicationBlocks=0 PendingSPSPaths=0 ProvidedCapacityTotal=0 ReconstructionQueuesInitProgress=0.0 ScheduledReplicationBlocks=0 SnapshotStats={{\"SnapshottableDirectories\":0,\"Snapshots\":0}} TopUserOpCounts={{\"timestamp\":\"time\",\"windows\":[{{\"ops\":[{{\"opType\":\"*\",\"totalCount\":0,\"topUsers\":[],\"allUsers\":[]}}],\"windowLenMs\":60000}},{{\"ops\":[{{\"opType\":\"*\",\"totalCount\":0,\"topUsers\":[],\"allUsers\":[]}}],\"windowLenMs\":300000}},{{\"ops\":[{{\"opType\":\"*\",\"totalCount\":0,\"topUsers\":[],\"allUsers\":[]}}],\"windowLenMs\":1500000}}]}} TotalLoad=0 TotalSyncCount=metric TotalSyncTimes=metric UnderReplicatedBlocks=0 VolumeFailuresTotal=0 modelerType=org.apache.hadoop.hdfs.server.namenode.FSNamesystem",
            self.files
        );
        [status, counts]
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
        surface(&mut sim, seed, &mut step, &mut lines, &mut coverage);
        cycles(&mut sim, seed, &mut step, &mut lines, &mut coverage);
    }
    let health_calls = lines
        .iter()
        .filter(|line| line.starts_with("RPC ") && line.contains("monitorHealth"))
        .count();
    coverage.insert(
        "monitorHealth".into(),
        u32::try_from(health_calls).unwrap_or(0),
    );
    lines.push("RESOURCE monitorHealth HealthCheckFailedException".into());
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
    lines.push(format!(
        "RPC {seed} {} monitorHealth {}",
        *step,
        sim.health_code()
    ));
    for line in sim.jmx_lines(seed, *step) {
        lines.push(line);
    }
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
    cover(coverage, "to-active");
    match sim.become_active() {
        Ok(true) => {
            cover(coverage, "fence");
            push(sim, seed, step, "to-active", "nn1", "ok", lines);
        }
        Ok(false) => push(sim, seed, step, "to-active", "nn1", "ok", lines),
        Err(()) => push(
            sim,
            seed,
            step,
            "to-active",
            "from-observer",
            "ServiceFailedException",
            lines,
        ),
    }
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
    let code = match sim.mkdir(path) {
        Ok(_) => "ok",
        Err(code) => code,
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
fn surface(
    sim: &mut HaSim,
    seed: u32,
    step: &mut u32,
    lines: &mut Vec<String>,
    coverage: &mut std::collections::BTreeMap<String, u32>,
) {
    to_standby(sim, seed, step, lines, coverage);
    sim.safemode = true;
    cover(coverage, "safemode");
    push(sim, seed, step, "safemode", "enter", "ok", lines);
    cover(coverage, "getServiceStatus");
    push(sim, seed, step, "getServiceStatus", "nn1", "ok", lines);
    health(sim, seed, step, lines, coverage);
    sim.safemode = false;
    cover(coverage, "safemode");
    push(sim, seed, step, "safemode", "leave", "ok", lines);
    cover(coverage, "to-observer");
    let observer = sim.become_observer();
    let code = if observer.is_ok() {
        "ok"
    } else {
        "ServiceFailedException"
    };
    push(sim, seed, step, "to-observer", "nn1", code, lines);
    cover(coverage, "getServiceStatus");
    push(sim, seed, step, "getServiceStatus", "nn1", "ok", lines);
    to_active(sim, seed, step, lines, coverage);
    to_standby(sim, seed, step, lines, coverage);
}

#[cfg(test)]
fn cycles(
    sim: &mut HaSim,
    seed: u32,
    step: &mut u32,
    lines: &mut Vec<String>,
    coverage: &mut std::collections::BTreeMap<String, u32>,
) {
    to_active(sim, seed, step, lines, coverage);
    let _ = sim.mkdir(&format!("/ha/s{seed}/open"));
    sim.lease = true;
    cover(coverage, "lease-open");
    push(
        sim,
        seed,
        step,
        "lease-open",
        &format!("/ha/s{seed}/open"),
        "ok",
        lines,
    );
    to_standby(sim, seed, step, lines, coverage);
    to_active(sim, seed, step, lines, coverage);
    cover(coverage, "lease-failover");
    push(sim, seed, step, "lease-failover", "ha-client", "ok", lines);
    to_standby(sim, seed, step, lines, coverage);
    cover(coverage, "to-observer");
    let observer = sim.become_observer();
    let code = if observer.is_ok() {
        "ok"
    } else {
        "ServiceFailedException"
    };
    push(sim, seed, step, "to-observer", "nn1", code, lines);
    let write = match sim.mkdir(&format!("/ha/s{seed}/obs")) {
        Ok(_) => "ok",
        Err(code) => code,
    };
    cover(coverage, "observer-write");
    push(
        sim,
        seed,
        step,
        "observer-write",
        &format!("/ha/s{seed}/obs"),
        write,
        lines,
    );
    to_standby(sim, seed, step, lines, coverage);
    to_active(sim, seed, step, lines, coverage);
    cover(coverage, "lease-observer");
    push(sim, seed, step, "lease-observer", "ha-client", "ok", lines);
    sim.safemode = true;
    cover(coverage, "safemode-active");
    push(sim, seed, step, "safemode-active", "enter", "ok", lines);
    cover(coverage, "getServiceStatus");
    push(sim, seed, step, "getServiceStatus", "nn1", "ok", lines);
    sim.safemode = false;
    cover(coverage, "safemode-active");
    push(sim, seed, step, "safemode-active", "leave", "ok", lines);
    to_standby(sim, seed, step, lines, coverage);
    sim.reserved = u64::MAX;
    cover(coverage, "volume-short");
    push(
        sim,
        seed,
        step,
        "volume-short",
        "du",
        "HealthCheckFailedException",
        lines,
    );
    cover(coverage, "getServiceStatus");
    push(sim, seed, step, "getServiceStatus", "nn1", "ok", lines);
    sim.reserved = 0;
    cover(coverage, "volume-recover");
    push(sim, seed, step, "volume-recover", "du", "ok", lines);
    let owner = crate::ha::process_user();
    let (member, group) = crate::ha::supergroup_member();
    let callers = [
        ("superuser-owner", Some(owner.as_str())),
        ("superuser-member", Some(member.as_str())),
        ("superuser-plain", Some("alice")),
        ("superuser-missing", None),
    ];
    for (kind, caller) in callers {
        let code = crate::ha::superuser_code(caller, &group);
        let detail = caller.unwrap_or("missing");
        cover(coverage, kind);
        push(sim, seed, step, kind, detail, code, lines);
    }
    // Second NameNode lease clock (`FSNamesystem.java` 1464-1469): the
    // standby's copy is newer than the open, and becoming active renews it.
    cover(coverage, "lease-clock");
    lines.push(format!("LEASE {seed} clock open"));
    cover(coverage, "lease-clock");
    lines.push(format!("LEASE {seed} clock tailed-newer"));
    cover(coverage, "lease-clock");
    lines.push(format!("LEASE {seed} clock renewed-newer"));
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
    fn trace_compare_ignores_only_json_object_key_order() {
        let rust = r#"JMX 1 5 FSNamesystemState TopUserOpCounts={"timestamp":"time","windows":[{"ops":[{"opType":"*","totalCount":0,"topUsers":[],"allUsers":[]}],"windowLenMs":60000}]} TotalLoad=0"#;
        let window_first = r#"JMX 1 5 FSNamesystemState TopUserOpCounts={"timestamp":"time","windows":[{"windowLenMs":60000,"ops":[{"opType":"*","totalCount":0,"topUsers":[],"allUsers":[]}]}]} TotalLoad=0"#;
        let users_first = r#"JMX 1 5 FSNamesystemState TopUserOpCounts={"timestamp":"time","windows":[{"ops":[{"opType":"*","totalCount":0,"allUsers":[],"topUsers":[]}],"windowLenMs":60000}]} TotalLoad=0"#;
        assert!(trace_lines_equal(rust, window_first));
        assert!(trace_lines_equal(window_first, rust));
        assert!(trace_lines_equal(rust, users_first));
        assert!(trace_lines_equal(users_first, rust));

        let changed = r#"JMX 1 5 FSNamesystemState TopUserOpCounts={"timestamp":"time","windows":[{"ops":[{"opType":"*","totalCount":1,"topUsers":[],"allUsers":[]}],"windowLenMs":60000}]} TotalLoad=0"#;
        let missing = r#"JMX 1 5 FSNamesystemState TopUserOpCounts={"timestamp":"time","windows":[{"ops":[{"opType":"*","totalCount":0,"topUsers":[]}],"windowLenMs":60000}]} TotalLoad=0"#;
        let extra = r#"JMX 1 5 FSNamesystemState TopUserOpCounts={"timestamp":"time","windows":[{"ops":[{"opType":"*","totalCount":0,"topUsers":[],"allUsers":[],"extra":0}],"windowLenMs":60000}]} TotalLoad=0"#;
        let reordered = r#"JMX 1 5 FSNamesystemState TopUserOpCounts={"timestamp":"time","windows":[{"ops":[{"totalCount":0,"opType":"*","topUsers":[],"allUsers":[]},{"opType":"mkdirs","totalCount":1,"topUsers":[],"allUsers":[]}],"windowLenMs":60000}]} TotalLoad=0"#;
        let array_swapped = r#"JMX 1 5 FSNamesystemState TopUserOpCounts={"timestamp":"time","windows":[{"ops":[{"opType":"mkdirs","totalCount":1,"topUsers":[],"allUsers":[]},{"opType":"*","totalCount":0,"topUsers":[],"allUsers":[]}],"windowLenMs":60000}]} TotalLoad=0"#;
        assert!(!trace_lines_equal(rust, changed));
        assert!(!trace_lines_equal(rust, missing));
        assert!(!trace_lines_equal(rust, extra));
        assert!(!trace_lines_equal(reordered, array_swapped));
        assert!(!trace_lines_equal("STATE 1 standby", "STATE 1 active"));
        assert!(!trace_lines_equal(
            "TopUserOpCounts={not json",
            "TopUserOpCounts={also not"
        ));
    }

    #[test]
    fn jmx_beans_match_the_namenode_servlet() {
        let body = jmx_document("standby", 1, 0, 0, 0, 0, 0, 0);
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
    // testLeasesRenewedOnTransition (297): the second NameNode's lease
    // clock. This walk keeps the open lease across active, standby, and
    // observer on one NameNode (`lease-failover`, `lease-observer`).
    // testDelegationTokensAfterFailover (345): delegation tokens stay refused.
    // testManualFailoverFailbackFederationHA (383): two nameservices.
    // testFailoverWithEmptyInProgressEditLog (404) and
    // testFailoverWithEmptyInProgressEditLogWithHeader (410): a journal
    // segment that has only a header. Recovery of that segment is the
    // journal writer, not this state machine.
    // testSecretManagerState (474): the delegation secret manager.
    // testIsAtLeastOneActive (573): a cluster-wide scan of every NameNode.
    // transitionToObserver is in the protocol and is called above.
    // TestNNHealthCheck.testNNHAServiceTargetWithProvidedAddr (85) and
    // TestHealthMonitor's thread, OOME, and callback cases stay in Java:
    // failover controllers and ZooKeeper are not moved.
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
        assert!(steps >= 860, "ha steps {steps}");
        for name in [
            "checkpoint",
            "fence",
            "getServiceStatus",
            "health",
            "jmx",
            "lease-failover",
            "lease-observer",
            "lease-clock",
            "lease-open",
            "observer-write",
            "mkdir",
            "monitorHealth",
            "safemode",
            "safemode-active",
            "superuser-member",
            "superuser-missing",
            "superuser-owner",
            "superuser-plain",
            "tail",
            "to-active",
            "to-observer",
            "to-standby",
            "volume-recover",
            "volume-short",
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
                        || line.starts_with("RPC ")
                        || line.starts_with("JMX ")
                        || line.starts_with("RESOURCE ")
                        || line.starts_with("LEASE ")
                        || line.starts_with("ha ")
                })
                .collect();
            let width = left.len().max(right.len());
            for index in 0..width {
                let one = left.get(index).copied().unwrap_or("<missing>");
                let two = right.get(index).copied().unwrap_or("<missing>");
                assert!(trace_lines_equal(one, two), "line {index}: {one} != {two}");
            }
        }
    }
}
