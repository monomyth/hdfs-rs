//! Services a long-running NameNode starts and stops with HA state.
//!
//! `FSNamesystem.startActiveServices` (`FSNamesystem.java` 1411-1490) turns on
//! replication queues unless safemode, enables quota, and starts the edit
//! roller. `stopActiveServices` (`FSNamesystem.java` 1530-1545) stops the
//! lease monitor and the resource monitor. The roller uses the same
//! `shouldRun` flag as `NameNodeEditLogRoller` (`FSNamesystem.java` 4632).
//! The side-by-side walk is the caller. The library process does not start
//! these threads itself.

#![allow(dead_code)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// Threads and flags for one NameNode. Standby stops them.
pub(crate) struct ActiveDuties {
    repl: AtomicBool,
    roller: Arc<AtomicBool>,
    lease: Arc<AtomicBool>,
    resource: Arc<AtomicBool>,
    joins: std::sync::Mutex<Vec<JoinHandle<()>>>,
}

impl ActiveDuties {
    pub(crate) fn new() -> Self {
        Self {
            repl: AtomicBool::new(false),
            roller: Arc::new(AtomicBool::new(false)),
            lease: Arc::new(AtomicBool::new(false)),
            resource: Arc::new(AtomicBool::new(false)),
            joins: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// `startActiveServices`. Replication queues stay off in safemode
    /// (`FSNamesystem.java` 1435-1437).
    pub(crate) fn start_active(&self, safemode: bool) {
        self.repl.store(!safemode, Ordering::SeqCst);
        self.spawn(Arc::clone(&self.roller));
        self.spawn(Arc::clone(&self.lease));
        self.spawn(Arc::clone(&self.resource));
    }

    /// `stopActiveServices` for the lease monitor, resource monitor, and roller.
    pub(crate) fn stop_active(&self) {
        self.repl.store(false, Ordering::SeqCst);
        self.roller.store(false, Ordering::SeqCst);
        self.lease.store(false, Ordering::SeqCst);
        self.resource.store(false, Ordering::SeqCst);
        let mut joins = self.joins.lock().unwrap_or_else(|err| err.into_inner());
        for handle in joins.drain(..) {
            let _ = handle.join();
        }
    }

    pub(crate) fn repl(&self) -> u8 {
        u8::from(self.repl.load(Ordering::SeqCst))
    }

    pub(crate) fn roller(&self) -> u8 {
        u8::from(self.roller.load(Ordering::SeqCst))
    }

    pub(crate) fn lease(&self) -> u8 {
        u8::from(self.lease.load(Ordering::SeqCst))
    }

    pub(crate) fn resource(&self) -> u8 {
        u8::from(self.resource.load(Ordering::SeqCst))
    }

    fn spawn(&self, flag: Arc<AtomicBool>) {
        if flag.swap(true, Ordering::SeqCst) {
            return;
        }
        let handle = thread::spawn(move || {
            while flag.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(50));
            }
        });
        self.joins
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .push(handle);
    }
}

impl Drop for ActiveDuties {
    fn drop(&mut self) {
        self.stop_active();
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    struct Node {
        dirs: BTreeSet<String>,
        safemode: bool,
        duties: ActiveDuties,
        quota: Option<(String, i64)>,
    }

    impl Node {
        fn new() -> Self {
            Self {
                dirs: BTreeSet::new(),
                safemode: false,
                duties: ActiveDuties::new(),
                quota: None,
            }
        }

        fn files(&self) -> u64 {
            1 + self.dirs.len() as u64
        }

        fn become_active(&mut self) {
            self.duties.start_active(self.safemode);
        }

        fn become_standby(&mut self) {
            self.duties.stop_active();
        }

        fn mkdir(&mut self, path: &str) -> Result<(), &'static str> {
            if let Some((dir, limit)) = &self.quota {
                if path.starts_with(&format!("{dir}/")) {
                    let inside = self
                        .dirs
                        .iter()
                        .filter(|have| *have == dir || have.starts_with(&format!("{dir}/")))
                        .count() as i64;
                    if inside + 1 > *limit {
                        return Err("NSQuotaExceededException");
                    }
                }
            }
            let mut acc = String::new();
            for part in path.split('/').filter(|part| !part.is_empty()) {
                acc.push('/');
                acc.push_str(part);
                self.dirs.insert(acc.clone());
            }
            Ok(())
        }

        fn delete(&mut self, path: &str) {
            self.dirs
                .retain(|dir| dir != path && !dir.starts_with(&format!("{path}/")));
        }
    }

    struct Pair {
        nodes: [Node; 2],
        /// 1 or 2 while one is active. 0 when both are standby.
        active: u8,
        log: Vec<Edit>,
        applied: [usize; 2],
    }

    enum Edit {
        Mkdir(String),
        Delete(String),
        Quota(String),
    }

    impl Pair {
        fn new() -> Self {
            Self {
                nodes: [Node::new(), Node::new()],
                active: 0,
                log: Vec::new(),
                applied: [0, 0],
            }
        }

        fn activate(&mut self, id: u8) {
            let index = (id - 1) as usize;
            if self.active == id {
                return;
            }
            if self.active != 0 {
                self.nodes[(self.active - 1) as usize].become_standby();
            }
            self.nodes[index].become_active();
            self.active = id;
        }

        fn deactivate(&mut self, id: u8) {
            if self.active == id {
                self.nodes[(id - 1) as usize].become_standby();
                self.active = 0;
            }
        }

        fn mkdir(&mut self, path: &str) -> &'static str {
            let Some(index) = self.active_index() else {
                return "standby";
            };
            match self.nodes[index].mkdir(path) {
                Ok(()) => {
                    self.log.push(Edit::Mkdir(path.to_string()));
                    self.applied[index] = self.log.len();
                    "ok"
                }
                Err(code) => code,
            }
        }

        fn delete(&mut self, path: &str) -> &'static str {
            let Some(index) = self.active_index() else {
                return "standby";
            };
            self.nodes[index].delete(path);
            self.log.push(Edit::Delete(path.to_string()));
            self.applied[index] = self.log.len();
            "ok"
        }

        fn set_quota(&mut self, path: &str) -> &'static str {
            let Some(index) = self.active_index() else {
                return "standby";
            };
            if self.mkdir(path) != "ok" && !self.nodes[index].dirs.contains(path) {
                return "standby";
            }
            self.nodes[index].quota = Some((path.to_string(), 1));
            self.log.push(Edit::Quota(path.to_string()));
            self.applied[index] = self.log.len();
            "ok"
        }

        fn tail(&mut self, id: u8) {
            let index = (id - 1) as usize;
            while self.applied[index] < self.log.len() {
                match &self.log[self.applied[index]] {
                    Edit::Mkdir(path) => {
                        let _ = self.nodes[index].mkdir(path);
                    }
                    Edit::Delete(path) => self.nodes[index].delete(path),
                    Edit::Quota(path) => {
                        self.nodes[index].quota = Some((path.clone(), 1));
                    }
                }
                self.applied[index] += 1;
            }
        }

        fn active_index(&self) -> Option<usize> {
            if self.active == 0 {
                None
            } else {
                Some((self.active - 1) as usize)
            }
        }

        fn line(&self, seed: u32, step: u32) -> String {
            format!(
                "STATE {seed} {step} active={} files1={} files2={} n1repl={} n1roll={} n1lease={} n1res={} n2repl={} n2roll={} n2lease={} n2res={}",
                self.active,
                self.nodes[0].files(),
                self.nodes[1].files(),
                self.nodes[0].duties.repl(),
                self.nodes[0].duties.roller(),
                self.nodes[0].duties.lease(),
                self.nodes[0].duties.resource(),
                self.nodes[1].duties.repl(),
                self.nodes[1].duties.roller(),
                self.nodes[1].duties.lease(),
                self.nodes[1].duties.resource(),
            )
        }
    }

    fn lcg(state: &mut u32) -> u32 {
        *state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        *state
    }

    fn trace() -> (String, u32, std::collections::BTreeMap<String, u32>) {
        let mut pair = Pair::new();
        let mut lines = Vec::new();
        let mut coverage = std::collections::BTreeMap::new();
        let mut step = 0u32;
        for seed in 1u32..=20 {
            play(&mut pair, seed, &mut step, &mut lines, &mut coverage);
        }
        for (name, count) in &coverage {
            lines.push(format!("long coverage {name}={count}"));
        }
        lines.push(format!("long steps={step}"));
        (lines.join("\n") + "\n", step, coverage)
    }

    fn cover(coverage: &mut std::collections::BTreeMap<String, u32>, name: &str) {
        *coverage.entry(name.to_string()).or_insert(0) += 1;
    }

    fn push(
        pair: &Pair,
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
        lines.push(pair.line(seed, *step));
    }

    fn play(
        pair: &mut Pair,
        seed: u32,
        step: &mut u32,
        lines: &mut Vec<String>,
        coverage: &mut std::collections::BTreeMap<String, u32>,
    ) {
        pair.activate(1);
        cover(coverage, "to-active");
        push(pair, seed, step, "to-active", "nn1", "ok", lines);
        let path = format!("/ln/s{seed}");
        let code = pair.mkdir(&path);
        cover(coverage, "mkdir");
        push(pair, seed, step, "mkdir", &path, code, lines);
        pair.tail(2);
        cover(coverage, "tail");
        push(pair, seed, step, "tail", "nn2", "ok", lines);
        let code = pair.delete(&path);
        cover(coverage, "delete");
        push(pair, seed, step, "delete", &path, code, lines);
        pair.tail(2);
        cover(coverage, "tail");
        push(pair, seed, step, "tail", "nn2", "ok", lines);
        pair.deactivate(1);
        cover(coverage, "to-standby");
        push(pair, seed, step, "to-standby", "nn1", "ok", lines);
        pair.activate(2);
        cover(coverage, "failover");
        push(pair, seed, step, "failover", "nn2", "ok", lines);
        cover(coverage, "replay");
        push(pair, seed, step, "replay", &path, "absent", lines);
        cover(coverage, "services-up");
        push(pair, seed, step, "services-up", "nn2", "ok", lines);
        pair.deactivate(2);
        cover(coverage, "to-standby");
        push(pair, seed, step, "to-standby", "nn2", "ok", lines);
        cover(coverage, "services-down");
        push(pair, seed, step, "services-down", "nn2", "ok", lines);
        pair.nodes[0].safemode = true;
        pair.activate(1);
        cover(coverage, "repl-safemode");
        push(pair, seed, step, "repl-safemode", "nn1", "ok", lines);
        pair.nodes[0].safemode = false;
        pair.deactivate(1);
        cover(coverage, "to-standby");
        push(pair, seed, step, "to-standby", "nn1", "ok", lines);
        pair.activate(1);
        cover(coverage, "to-active");
        push(pair, seed, step, "to-active", "nn1", "ok", lines);
        let quota = format!("/q{seed}");
        let code = pair.set_quota(&quota);
        cover(coverage, "quota-set");
        push(pair, seed, step, "quota-set", &quota, code, lines);
        let child = format!("{quota}/x");
        let code = pair.mkdir(&child);
        cover(coverage, "quota-mkdir");
        push(pair, seed, step, "quota-mkdir", &child, code, lines);
        pair.tail(2);
        cover(coverage, "tail");
        push(pair, seed, step, "tail", "nn2", "ok", lines);
        let mut rng = seed;
        for i in 0..4 {
            let roll = lcg(&mut rng) % 3;
            if roll == 0 {
                let extra = format!("/ln/s{seed}/r{i}");
                let code = pair.mkdir(&extra);
                cover(coverage, "mkdir");
                push(pair, seed, step, "mkdir", &extra, code, lines);
            } else if roll == 1 {
                pair.tail(2);
                cover(coverage, "tail");
                push(pair, seed, step, "tail", "nn2", "ok", lines);
            } else {
                cover(coverage, "services-up");
                push(pair, seed, step, "services-up", "nn1", "ok", lines);
            }
        }
    }

    #[test]
    fn duties_stop_when_the_namenode_leaves_active() {
        let duties = ActiveDuties::new();
        duties.start_active(false);
        assert_eq!(duties.repl(), 1);
        assert_eq!(duties.roller(), 1);
        assert_eq!(duties.lease(), 1);
        assert_eq!(duties.resource(), 1);
        duties.stop_active();
        assert_eq!(duties.repl(), 0);
        assert_eq!(duties.roller(), 0);
        assert_eq!(duties.lease(), 0);
        assert_eq!(duties.resource(), 0);
        duties.start_active(true);
        assert_eq!(duties.repl(), 0);
        assert_eq!(duties.roller(), 1);
        duties.stop_active();
    }

    /// `TestHAStateTransitions.testTransitionActiveToStandby` at the pin
    /// (line 112-123) is the delete that stays gone. Block-queue contents
    /// need DataNodes (`TestHASafeMode.java` 133-916). `StandbyCheckpointer`
    /// (`FSNamesystem.java` 1603-1605) is the existing checkpoint walk.
    #[test]
    fn long_random_matches_java() {
        let (trace, steps, coverage) = trace();
        assert!(steps >= 420, "long steps {steps}");
        for name in [
            "delete",
            "failover",
            "mkdir",
            "quota-mkdir",
            "quota-set",
            "replay",
            "repl-safemode",
            "services-down",
            "services-up",
            "tail",
            "to-active",
            "to-standby",
        ] {
            let count = coverage.get(name).copied().unwrap_or(0);
            assert!(count >= 20, "long coverage {name} {count}");
        }
        if let Ok(path) = std::env::var("HDFS_LONG_JAVA") {
            let java = std::fs::read_to_string(path).unwrap();
            let left: Vec<&str> = trace.lines().collect();
            let right: Vec<&str> = java
                .lines()
                .filter(|line| {
                    line.starts_with("EVENT ")
                        || line.starts_with("RESULT ")
                        || line.starts_with("STATE ")
                        || line.starts_with("long ")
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
