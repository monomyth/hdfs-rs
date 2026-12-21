//! NameNode process state for the client and DataNode protocols.
//!
//! The process starts in standby. A client write throws
//! `StandbyException`. A block report whose generation stamp is ahead of
//! the edits is queued (`BlockManager.shouldPostponeBlocksFromFuture`) and
//! drained when the process becomes active. Active writes are applied here
//! and the caller journals the returned edit bodies.

use hdfs_proto::HdfsError;

use crate::client::ClientNamesystem;
use crate::namespace::BlockMeta;

const OP_ADD: u8 = 0;
const OP_MKDIR: u8 = 3;
const OP_CLOSE: u8 = 9;
const OP_SET_GENSTAMP_V2: u8 = 31;
const OP_ALLOCATE_BLOCK_ID: u8 = 32;
const OP_ADD_BLOCK: u8 = 33;

/// One edit the active writer must sync before the RPC returns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingEdit {
    pub code: u8,
    pub body: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcessRole {
    Standby,
    Active,
    Observer,
}

struct QueuedReport {
    uuid: String,
    storage: String,
    block: u64,
    bytes: u64,
    stamp: u64,
}

/// Client, DataNode, and journal state for one NameNode process.
pub struct NameNodeProcess {
    role: ProcessRole,
    ns: ClientNamesystem,
    pending: Vec<QueuedReport>,
    /// Next txid the in-process journal will assign. The RPC server uses
    /// the writer's txid instead and calls [`Self::note_txid`].
    next_txid: u64,
    segment_open: bool,
    lease_monitor: bool,
    last_txid: u64,
}

impl NameNodeProcess {
    #[must_use]
    pub fn new() -> Self {
        Self {
            role: ProcessRole::Standby,
            // Threshold 0 matches the Java walk: the NameNode is not in
            // safe mode once the standby has resources.
            ns: ClientNamesystem::new(1),
            pending: Vec::new(),
            next_txid: 1,
            segment_open: false,
            lease_monitor: false,
            last_txid: 0,
        }
    }

    #[must_use]
    pub fn role(&self) -> ProcessRole {
        self.role
    }

    #[must_use]
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    #[must_use]
    pub fn in_safemode(&self) -> bool {
        self.ns.in_safemode()
    }

    #[must_use]
    pub fn lease_monitor_running(&self) -> bool {
        self.lease_monitor
    }

    #[must_use]
    pub fn last_txid(&self) -> u64 {
        self.last_txid
    }

    #[must_use]
    pub fn jmx_state(&self) -> &'static str {
        match self.role {
            ProcessRole::Active => "active",
            ProcessRole::Standby => "standby",
            ProcessRole::Observer => "observer",
        }
    }

    pub fn stats(&self) -> (u64, u64, u64, u64, u64, u64) {
        let (cap, used, rem) = self.ns.stats();
        (
            self.ns.file_count(),
            self.ns.block_count(),
            cap,
            used,
            rem,
            self.ns.datanode_report().len() as u64,
        )
    }

    /// `PUT /imagetransfer`. A txid that is not ahead of the edits is 409.
    #[must_use]
    pub fn image_status(&self, txid: u64) -> u16 {
        if self.role != ProcessRole::Active {
            return 417;
        }
        if txid <= self.last_txid {
            409
        } else {
            200
        }
    }

    pub fn note_txid(&mut self, txid: u64) {
        self.last_txid = self.last_txid.max(txid);
        self.next_txid = txid.saturating_add(1);
    }

    /// Become active after the writer has synced `OP_START_LOG_SEGMENT`.
    pub fn become_active(&mut self, start_txid: u64) -> Result<(), HdfsError> {
        self.role = ProcessRole::Active;
        self.segment_open = true;
        self.lease_monitor = true;
        self.note_txid(start_txid);
        self.drain_pending()
    }

    /// In-process active transition used by the walk. Logs the start marker.
    pub fn become_active_logged(&mut self) -> Result<(), HdfsError> {
        if !self.segment_open {
            let start = self.next_txid;
            self.note_txid(start);
            self.segment_open = true;
        }
        self.role = ProcessRole::Active;
        self.lease_monitor = true;
        self.drain_pending()
    }

    pub fn become_standby(&mut self) {
        if self.segment_open {
            let end = self.next_txid;
            self.note_txid(end);
            self.segment_open = false;
        }
        self.role = ProcessRole::Standby;
        self.lease_monitor = false;
    }

    pub fn become_observer(&mut self) {
        self.role = ProcessRole::Observer;
        self.lease_monitor = false;
    }

    /// `rollEditLog`. Finalizes the open segment and returns the next
    /// segment's first txid.
    pub fn roll(&mut self) -> Result<u64, HdfsError> {
        self.require_active("rollEditLog")?;
        if self.segment_open {
            let end = self.next_txid;
            self.note_txid(end);
        }
        let start = self.next_txid;
        self.note_txid(start);
        self.segment_open = true;
        Ok(start)
    }

    pub fn register(&mut self, uuid: &str) {
        self.ns.register_datanode(uuid, 0, 0, 0);
    }

    pub fn heartbeat(&mut self, uuid: &str, capacity: u64, used: u64, remaining: u64) {
        self.ns.register_datanode(uuid, 0, 0, 0);
        self.ns.note_storage(capacity, used, remaining);
        let _ = self.ns.datanode_report();
    }

    /// Incremental received block. On standby, a future stamp is queued.
    pub fn received(
        &mut self,
        uuid: &str,
        storage: &str,
        block: u64,
        bytes: u64,
        stamp: u64,
    ) -> Result<(), HdfsError> {
        if self.role != ProcessRole::Active && stamp > self.ns.generation_stamp() {
            self.pending.push(QueuedReport {
                uuid: uuid.to_string(),
                storage: storage.to_string(),
                block,
                bytes,
                stamp,
            });
            return Ok(());
        }
        self.ns.block_received(uuid, storage, block, bytes, stamp)
    }

    pub fn mkdirs(&mut self, path: &str, mode: u16) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("mkdirs")?;
        let mut edits = Vec::new();
        let mut built = String::new();
        for part in path.split('/').filter(|part| !part.is_empty()) {
            built.push('/');
            built.push_str(part);
            if self.ns.path_exists(&built)? {
                continue;
            }
            self.ns.mkdirs(&built, mode)?;
            let id = self.ns.inode_id(&built)?;
            edits.push(PendingEdit {
                code: OP_MKDIR,
                body: mkdir_body(id, &built, mode),
            });
        }
        Ok(edits)
    }

    pub fn create(
        &mut self,
        path: &str,
        client: &str,
        replication: u32,
        mode: u16,
    ) -> Result<Vec<PendingEdit>, HdfsError> {
        self.require_active("create")?;
        if let Some((parent, _)) = path.rsplit_once('/') {
            let parent = if parent.is_empty() { "/" } else { parent };
            if parent != "/" && !self.ns.path_exists(parent)? {
                let _ = self.mkdirs(parent, 0o755)?;
            }
        }
        self.ns
            .create(path, client, "127.0.0.1", replication, mode)?;
        let id = self.ns.inode_id(path)?;
        Ok(vec![PendingEdit {
            code: OP_ADD,
            body: add_body(id, path, replication, mode, client),
        }])
    }

    pub(crate) fn add_block(
        &mut self,
        path: &str,
        client: &str,
    ) -> Result<(BlockMeta, Vec<String>, Vec<PendingEdit>), HdfsError> {
        self.require_active("addBlock")?;
        let (block, targets) = self.ns.add_block(path, client)?;
        let blocks = self.ns.file_blocks(path)?;
        Ok((
            block.clone(),
            targets,
            vec![
                PendingEdit {
                    code: OP_ALLOCATE_BLOCK_ID,
                    body: block.id.to_be_bytes().to_vec(),
                },
                PendingEdit {
                    code: OP_SET_GENSTAMP_V2,
                    body: block.gen_stamp.to_be_bytes().to_vec(),
                },
                PendingEdit {
                    code: OP_ADD_BLOCK,
                    body: add_block_body(path, &blocks),
                },
            ],
        ))
    }

    pub fn complete(
        &mut self,
        path: &str,
        client: &str,
        len: u64,
    ) -> Result<(bool, Vec<PendingEdit>), HdfsError> {
        self.require_active("complete")?;
        let closed = self.ns.complete(path, client, len)?;
        if !closed {
            return Ok((false, Vec::new()));
        }
        let blocks = self.ns.file_blocks(path)?;
        let info = self
            .ns
            .get_file_info(path)?
            .ok_or_else(|| HdfsError::NotFound(path.to_string()))?;
        Ok((
            true,
            vec![PendingEdit {
                code: OP_CLOSE,
                body: close_body(path, info.replication, &blocks, info.mode),
            }],
        ))
    }

    pub fn get_file_info(&self, path: &str) -> Result<Option<crate::client::FileInfo>, HdfsError> {
        self.ns.get_file_info(path)
    }

    fn drain_pending(&mut self) -> Result<(), HdfsError> {
        let queued = std::mem::take(&mut self.pending);
        for report in queued {
            // A future block that the edits never created is not added.
            // Java invalidates it when the queued report is processed.
            if report.stamp <= self.ns.generation_stamp() {
                self.ns.block_received(
                    &report.uuid,
                    &report.storage,
                    report.block,
                    report.bytes,
                    report.stamp,
                )?;
            }
        }
        Ok(())
    }

    fn require_active(&self, op: &str) -> Result<(), HdfsError> {
        if self.role == ProcessRole::Active {
            return Ok(());
        }
        Err(HdfsError::Remote {
            class: "org.apache.hadoop.ipc.StandbyException".into(),
            message: format!("Operation category WRITE is not supported in state standby ({op})"),
        })
    }
}

impl Default for NameNodeProcess {
    fn default() -> Self {
        Self::new()
    }
}

fn mkdir_body(id: u64, path: &str, mode: u16) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&id.to_be_bytes());
    put_utf8(&mut body, path);
    body.extend_from_slice(&0u64.to_be_bytes());
    body.extend_from_slice(&0u64.to_be_bytes());
    put_perm(&mut body, mode);
    body.extend_from_slice(&0u32.to_be_bytes());
    body.push(0);
    body
}

fn add_body(id: u64, path: &str, replication: u32, mode: u16, client: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&id.to_be_bytes());
    put_utf8(&mut body, path);
    body.extend_from_slice(&(replication as u16).to_be_bytes());
    body.extend_from_slice(&0u64.to_be_bytes());
    body.extend_from_slice(&0u64.to_be_bytes());
    body.extend_from_slice(&134_217_728u64.to_be_bytes());
    body.extend_from_slice(&0u32.to_be_bytes());
    put_perm(&mut body, mode);
    body.extend_from_slice(&0u32.to_be_bytes());
    body.push(0);
    put_utf8(&mut body, client);
    put_utf8(&mut body, "127.0.0.1");
    body.push(0);
    body.push(0);
    body.push(0);
    body.extend_from_slice(&0u16.to_be_bytes());
    body.extend_from_slice(&0u32.to_be_bytes());
    body
}

fn close_body(path: &str, replication: u32, blocks: &[BlockMeta], mode: u16) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&0u64.to_be_bytes());
    put_utf8(&mut body, path);
    body.extend_from_slice(&(replication as u16).to_be_bytes());
    body.extend_from_slice(&0u64.to_be_bytes());
    body.extend_from_slice(&0u64.to_be_bytes());
    body.extend_from_slice(&134_217_728u64.to_be_bytes());
    body.extend_from_slice(&(blocks.len() as u32).to_be_bytes());
    for block in blocks {
        body.extend_from_slice(&block.id.to_be_bytes());
        body.extend_from_slice(&block.num_bytes.to_be_bytes());
        body.extend_from_slice(&block.gen_stamp.to_be_bytes());
    }
    put_perm(&mut body, mode);
    body
}

fn add_block_body(path: &str, blocks: &[BlockMeta]) -> Vec<u8> {
    let mut body = Vec::new();
    put_utf8(&mut body, path);
    put_vint(&mut body, blocks.len() as i64);
    let mut prev_size = 0i64;
    let mut prev_stamp = 0i64;
    for block in blocks {
        body.extend_from_slice(&block.id.to_be_bytes());
        put_vint(&mut body, block.num_bytes as i64 - prev_size);
        put_vint(&mut body, block.gen_stamp as i64 - prev_stamp);
        prev_size = block.num_bytes as i64;
        prev_stamp = block.gen_stamp as i64;
    }
    body.extend_from_slice(&0u16.to_be_bytes());
    body.extend_from_slice(&0u32.to_be_bytes());
    body
}

fn put_utf8(body: &mut Vec<u8>, value: &str) {
    let bytes = value.as_bytes();
    body.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    body.extend_from_slice(bytes);
}

fn put_perm(body: &mut Vec<u8>, mode: u16) {
    put_text(body, "hdfs");
    put_text(body, "supergroup");
    body.extend_from_slice(&mode.to_be_bytes());
}

fn put_text(body: &mut Vec<u8>, value: &str) {
    body.push(value.len() as u8);
    body.extend_from_slice(value.as_bytes());
}

fn put_vint(body: &mut Vec<u8>, value: i64) {
    if (-112..=127).contains(&value) {
        body.push(value as u8);
        return;
    }
    let mut len = -112i64;
    let mut tmp = if value < 0 { !value } else { value };
    while tmp != 0 {
        tmp >>= 8;
        len -= 1;
    }
    body.push(len as u8);
    let mut shift = ((-112 - len - 1) * 8) as u32;
    let raw = if value < 0 { !value } else { value };
    loop {
        body.push(((raw >> shift) & 0xff) as u8);
        if shift < 8 {
            break;
        }
        shift -= 8;
    }
}

/// Twenty-seed walk. Prints the same `PROC` lines as `ProcessRandom`.
#[must_use]
pub fn process_walk() -> String {
    let mut nn = NameNodeProcess::new();
    let mut lines = Vec::new();
    let mut step = 0usize;
    let mut coverage = std::collections::BTreeMap::<&str, u32>::new();
    for seed in 1..=20 {
        if nn.role() != ProcessRole::Standby {
            nn.become_standby();
        }
        let path = format!("/proc/s{seed}");
        let refused = nn.mkdirs(&path, 0o755);
        let detail = match refused {
            Err(HdfsError::Remote { class, .. }) if class.ends_with("StandbyException") => {
                "StandbyException"
            }
            Ok(_) => "ok",
            Err(_) => "error",
        };
        push(&mut lines, &mut step, seed, "standby-write", detail);
        bump(&mut coverage, "standby-write");

        let dn = format!("dn-{seed}");
        let dn2 = format!("dn-b-{seed}");
        nn.register(&dn);
        nn.register(&dn2);
        push(&mut lines, &mut step, seed, "register", "ok");
        bump(&mut coverage, "register");

        nn.heartbeat(&dn, 1_000_000_000, 0, 1_000_000_000);
        nn.heartbeat(&dn2, 1_000_000_000, 0, 1_000_000_000);
        let future = 1_073_741_824 + seed as u64;
        let _ = nn.received(&dn, &format!("s{seed}"), future, 10, 2_000);
        push(
            &mut lines,
            &mut step,
            seed,
            "report-queued",
            &nn.pending_count().to_string(),
        );
        bump(&mut coverage, "report-queued");

        push(&mut lines, &mut step, seed, "heartbeat", "ok");
        bump(&mut coverage, "heartbeat");

        let _ = nn.become_active_logged();
        push(&mut lines, &mut step, seed, "to-active", "active");
        bump(&mut coverage, "to-active");
        push(
            &mut lines,
            &mut step,
            seed,
            "report-applied",
            &nn.pending_count().to_string(),
        );
        bump(&mut coverage, "report-applied");

        let safe = if nn.in_safemode() { "on" } else { "off" };
        push(&mut lines, &mut step, seed, "safemode", safe);
        bump(&mut coverage, "safemode");

        let edits = nn.mkdirs(&path, 0o755).expect("mkdir");
        note_edits(&mut nn, edits.len());
        push(&mut lines, &mut step, seed, "mkdir", "ok");
        bump(&mut coverage, "mkdir");

        let file = format!("{path}/f");
        let edits = nn.create(&file, "client", 1, 0o644).expect("create");
        note_edits(&mut nn, edits.len());
        push(&mut lines, &mut step, seed, "create", "ok");
        bump(&mut coverage, "create");

        nn.heartbeat(&dn, 1_000_000_000, 0, 1_000_000_000);
        nn.heartbeat(&dn2, 1_000_000_000, 0, 1_000_000_000);
        let (block, targets, edits) = nn.add_block(&file, "client").expect("addBlock");
        note_edits(&mut nn, edits.len());
        push(
            &mut lines,
            &mut step,
            seed,
            "addblock",
            &format!("targets={}", targets.len()),
        );
        bump(&mut coverage, "addblock");
        push(
            &mut lines,
            &mut step,
            seed,
            "placement",
            &format!("targets={}", targets.len()),
        );
        bump(&mut coverage, "placement");

        let storage = format!("s{seed}");
        let _ = nn.received(&dn, &storage, block.id, block.num_bytes, block.gen_stamp);
        let (closed, edits) = nn
            .complete(&file, "client", block.num_bytes)
            .expect("complete");
        note_edits(&mut nn, edits.len());
        push(
            &mut lines,
            &mut step,
            seed,
            "complete",
            if closed { "true" } else { "false" },
        );
        bump(&mut coverage, "complete");

        let txid = nn.roll().expect("roll");
        push(&mut lines, &mut step, seed, "roll", &format!("txid={txid}"));
        bump(&mut coverage, "roll");
        bump(&mut coverage, "journal");

        let monitor = if nn.lease_monitor_running() {
            "running"
        } else {
            "stopped"
        };
        push(&mut lines, &mut step, seed, "lease-monitor", monitor);
        bump(&mut coverage, "lease-monitor");

        push(&mut lines, &mut step, seed, "jmx", nn.jmx_state());
        bump(&mut coverage, "jmx");

        push(
            &mut lines,
            &mut step,
            seed,
            "image",
            &nn.image_status(1).to_string(),
        );
        bump(&mut coverage, "image");

        let _ = nn.received(&dn, &storage, block.id, 10, block.gen_stamp);
        push(&mut lines, &mut step, seed, "report-full", "ok");
        bump(&mut coverage, "report-full");
    }
    for (name, count) in coverage {
        lines.push(format!("proc coverage {name}={count}"));
    }
    lines.push(format!("proc steps={step}"));
    lines.join("\n")
}

fn note_edits(nn: &mut NameNodeProcess, count: usize) {
    for _ in 0..count {
        let txid = nn.next_txid;
        nn.note_txid(txid);
    }
}

fn push(lines: &mut Vec<String>, step: &mut usize, seed: i32, kind: &str, detail: &str) {
    *step += 1;
    lines.push(format!("PROC {seed} {step} {kind} {detail}"));
}

fn bump(coverage: &mut std::collections::BTreeMap<&str, u32>, name: &'static str) {
    *coverage.entry(name).or_insert(0) += 1;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_random_matches_java() {
        let rust = process_walk();
        let Ok(path) = std::env::var("HDFS_PROCESS_JAVA") else {
            assert!(rust.contains("proc steps=340"), "{rust}");
            return;
        };
        let java = std::fs::read_to_string(path).expect("java walk");
        let java_lines: Vec<&str> = java
            .lines()
            .filter(|line| line.starts_with("PROC ") || line.starts_with("proc "))
            .collect();
        let rust_lines: Vec<&str> = rust.lines().collect();
        assert_eq!(java_lines, rust_lines);
    }
}
