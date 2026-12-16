//! Client protocol operations on the in-memory namespace.
//!
//! This is not a socket server. `dfs.replication` is read as the server
//! default and is never written. ACL, xattr, snapshot, delegation-token, and
//! erasure-coding edits stay refused. The side-by-side test is what calls
//! these operations until RPC serving is wired.

#![allow(dead_code)]

use std::collections::BTreeMap;

use hdfs_proto::HdfsError;

use crate::blockmap::BlockManager;
use crate::lease::LeaseManager;
use crate::namespace::{BlockMeta, Kind, Namespace, NewFile};

const DEFAULT_BLOCK: u64 = 134_217_728;
const DEFAULT_CHECKSUM: u32 = 512;
const OWNER: &str = "hdfs";
const GROUP: &str = "supergroup";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileInfo {
    pub path: String,
    pub kind: &'static str,
    pub len: u64,
    pub replication: u32,
    pub mode: u16,
    pub owner: String,
    pub group: String,
    pub under_construction: bool,
    pub lease: String,
    pub blocks: Vec<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Located {
    pub id: u64,
    pub offset: u64,
    pub len: u64,
    pub stamp: u64,
    pub dns: Vec<String>,
}

pub struct ClientNamesystem {
    namespace: Namespace,
    leases: LeaseManager,
    blocks: BlockManager,
    now: u64,
    default_replication: u32,
    manual_safe: bool,
    pipeline: BTreeMap<u64, Vec<String>>,
    capacity: u64,
    used: u64,
    remaining: u64,
}

impl ClientNamesystem {
    #[must_use]
    pub fn new(default_replication: u32) -> Self {
        Self::with_leases(default_replication, 60_000, 3_600_000)
    }

    #[must_use]
    pub fn with_leases(default_replication: u32, soft_ms: u64, hard_ms: u64) -> Self {
        Self {
            namespace: Namespace::new(),
            leases: LeaseManager::with_limits(soft_ms, hard_ms),
            blocks: BlockManager::new(default_replication),
            now: 0,
            default_replication,
            manual_safe: false,
            pipeline: BTreeMap::new(),
            capacity: 0,
            used: 0,
            remaining: 0,
        }
    }

    pub fn advance_ms(&mut self, ms: u64) {
        self.now = self.now.saturating_add(ms);
        self.blocks.advance_ms(ms);
    }

    pub fn register_datanode(&mut self, uuid: &str, capacity: u64, used: u64, remaining: u64) {
        self.blocks.register_datanode(uuid);
        self.capacity = self.capacity.saturating_add(capacity);
        self.used = self.used.saturating_add(used);
        self.remaining = self.remaining.saturating_add(remaining);
    }

    #[must_use]
    pub fn server_defaults(&self) -> (u32, u64, u32) {
        (self.default_replication, DEFAULT_BLOCK, DEFAULT_CHECKSUM)
    }

    #[must_use]
    pub fn in_safemode(&self) -> bool {
        self.manual_safe || self.blocks.in_safemode()
    }

    pub fn set_safe_mode(&mut self, action: &str) -> Result<bool, HdfsError> {
        match action {
            "enter" => self.manual_safe = true,
            "leave" => self.manual_safe = false,
            "get" => {}
            _ => {
                return Err(HdfsError::InvalidArgument(action.to_string()));
            }
        }
        Ok(self.in_safemode())
    }

    #[must_use]
    pub fn lease_paths(&self, holder: &str) -> Vec<String> {
        self.leases.paths(holder)
    }

    #[must_use]
    pub fn stats(&self) -> (u64, u64, u64) {
        (self.capacity, self.used, self.remaining)
    }

    #[must_use]
    pub fn datanode_report(&self) -> Vec<String> {
        self.blocks.live_nodes()
    }

    pub fn mkdirs(&mut self, path: &str, mode: u16) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        let id = self.namespace.alloc_inode();
        self.namespace.mkdir(id, path, self.now, OWNER, GROUP, mode)
    }

    pub fn create(
        &mut self,
        path: &str,
        client: &str,
        machine: &str,
        replication: u32,
        mode: u16,
    ) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        let replication = if replication == 0 {
            self.default_replication
        } else {
            replication
        };
        let id = self.namespace.alloc_inode();
        self.namespace.add_file(NewFile {
            inode_id: id,
            path: path.to_string(),
            replication,
            mtime: self.now,
            atime: self.now,
            block_size: DEFAULT_BLOCK,
            blocks: Vec::new(),
            user: OWNER.to_string(),
            group: GROUP.to_string(),
            mode,
            client_name: client.to_string(),
            client_machine: machine.to_string(),
            overwrite: false,
            storage_policy: 0,
            under_construction: true,
        })?;
        self.leases.grant(client, path, self.now)
    }

    pub fn add_block(
        &mut self,
        path: &str,
        client: &str,
    ) -> Result<(BlockMeta, Vec<String>), HdfsError> {
        self.write_allowed(path)?;
        self.require_holder(path, client)?;
        let replication = self.file_replication(path)?;
        let targets = self.choose_targets(replication)?;
        let block = self.namespace.alloc_block();
        self.namespace.add_block(path, None, block.clone())?;
        self.blocks.expect_meta(block.id, replication, 0, 0);
        self.pipeline.insert(block.id, targets.clone());
        Ok((block, targets))
    }

    pub fn complete(&mut self, path: &str, client: &str, len: u64) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.require_holder(path, client)?;
        let id = self.namespace.file_id_of(path)?;
        let node = self.namespace.node(id)?;
        let mut blocks = node.blocks.clone();
        if let Some(last) = blocks.last_mut() {
            last.num_bytes = len;
        }
        let replication = node.replication;
        let mode = node.mode;
        self.namespace.close_file(NewFile {
            inode_id: id,
            path: path.to_string(),
            replication,
            mtime: self.now,
            atime: self.now,
            block_size: DEFAULT_BLOCK,
            blocks,
            user: OWNER.to_string(),
            group: GROUP.to_string(),
            mode,
            client_name: String::new(),
            client_machine: String::new(),
            overwrite: false,
            storage_policy: 0,
            under_construction: false,
        })?;
        self.leases.release(path);
        Ok(())
    }

    pub fn renew_lease(&mut self, client: &str) -> Result<(), HdfsError> {
        self.leases.renew(client, self.now)
    }

    pub fn fsync(&mut self, path: &str, client: &str, len: u64) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.require_holder(path, client)?;
        let id = self.namespace.file_id_of(path)?;
        let node = self.namespace.node_mut_of(id)?;
        if let Some(last) = node.blocks.last_mut() {
            last.num_bytes = len;
        }
        node.mtime = self.now;
        Ok(())
    }

    pub fn update_block_for_pipeline(
        &mut self,
        path: &str,
        client: &str,
    ) -> Result<BlockMeta, HdfsError> {
        self.write_allowed(path)?;
        self.require_holder(path, client)?;
        let id = self.namespace.file_id_of(path)?;
        let stamp = self.namespace.next_stamp();
        let node = self.namespace.node_mut_of(id)?;
        let last = node.blocks.last_mut().ok_or_else(|| {
            HdfsError::Protocol(format!("{path} has no block for a pipeline update"))
        })?;
        last.gen_stamp = stamp;
        Ok(last.clone())
    }

    pub fn update_pipeline(
        &mut self,
        path: &str,
        client: &str,
        stamp: u64,
        targets: &[String],
    ) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.require_holder(path, client)?;
        let id = self.namespace.file_id_of(path)?;
        let node = self.namespace.node_mut_of(id)?;
        let last = node.blocks.last_mut().ok_or_else(|| {
            HdfsError::Protocol(format!("{path} has no block for a pipeline update"))
        })?;
        last.gen_stamp = stamp;
        let block_id = last.id;
        self.pipeline.insert(block_id, targets.to_vec());
        Ok(())
    }

    pub fn abandon_block(&mut self, path: &str, client: &str, block: u64) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.require_holder(path, client)?;
        let id = self.namespace.file_id_of(path)?;
        let node = self.namespace.node_mut_of(id)?;
        let Some(pos) = node.blocks.iter().position(|item| item.id == block) else {
            return Err(HdfsError::NotFound(block.to_string()));
        };
        node.blocks.remove(pos);
        self.pipeline.remove(&block);
        Ok(())
    }

    pub fn delete(&mut self, path: &str) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.leases.release(path);
        self.namespace.delete(path, self.now)
    }

    pub fn rename(&mut self, src: &str, dst: &str, overwrite: bool) -> Result<(), HdfsError> {
        self.write_allowed(src)?;
        if let Some(holder) = self.leases.holder(src).map(str::to_string) {
            self.leases.release(src);
            self.namespace.rename(src, dst, self.now, overwrite)?;
            self.leases.grant(&holder, dst, self.now)?;
            return Ok(());
        }
        self.namespace.rename(src, dst, self.now, overwrite)
    }

    pub fn set_permission(&mut self, path: &str, mode: u16) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.namespace.set_permission(path, mode)
    }

    pub fn set_owner(&mut self, path: &str, user: &str, group: &str) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.namespace.set_owner(path, Some(user), Some(group))
    }

    pub fn set_times(&mut self, path: &str, mtime: i64, atime: i64) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        self.namespace.set_times(path, mtime, atime)
    }

    pub fn get_file_info(&self, path: &str) -> Result<Option<FileInfo>, HdfsError> {
        let Some(id) = self.namespace.lookup(path)? else {
            return Ok(None);
        };
        Ok(Some(self.describe(id)?))
    }

    pub fn get_listing(&self, path: &str) -> Result<Vec<String>, HdfsError> {
        self.namespace.list_names(path)
    }

    pub fn get_block_locations(&self, path: &str) -> Result<Vec<Located>, HdfsError> {
        let id = self.namespace.file_id_of(path)?;
        let node = self.namespace.node(id)?;
        let mut offset = 0u64;
        let mut out = Vec::new();
        for block in &node.blocks {
            let stored = self.blocks.holders(block.id);
            let dns = if stored.is_empty() {
                self.pipeline.get(&block.id).cloned().unwrap_or_default()
            } else {
                stored
            };
            out.push(Located {
                id: block.id,
                offset,
                len: block.num_bytes,
                stamp: block.gen_stamp,
                dns,
            });
            offset = offset.saturating_add(block.num_bytes);
        }
        Ok(out)
    }

    /// Another client takes the lease after the soft limit. The file stays
    /// under construction; the new holder finishes it.
    pub fn recover_lease(&mut self, path: &str, holder: &str) -> Result<(), HdfsError> {
        self.write_allowed(path)?;
        let current = self
            .leases
            .holder(path)
            .ok_or_else(|| HdfsError::Protocol(format!("{path} has no lease")))?
            .to_string();
        if current == holder {
            return Ok(());
        }
        if !self.leases.soft_expired(path, self.now) {
            return Err(HdfsError::Protocol(format!(
                "{path} lease has not reached the soft limit"
            )));
        }
        self.leases.release(path);
        self.leases.grant(holder, path, self.now)?;
        let id = self.namespace.file_id_of(path)?;
        let node = self.namespace.node_mut_of(id)?;
        node.client_name = Some(holder.to_string());
        Ok(())
    }

    pub fn block_received(
        &mut self,
        uuid: &str,
        storage: &str,
        block: u64,
        len: u64,
        stamp: u64,
    ) -> Result<(), HdfsError> {
        self.blocks.block_received_and_deleted(
            uuid,
            storage,
            block,
            len,
            stamp,
            crate::blockmap::BlockChange::Received,
        )
    }

    fn describe(&self, id: u64) -> Result<FileInfo, HdfsError> {
        let node = self.namespace.node(id)?;
        let path = self.namespace.full_path(id)?;
        let kind = match node.kind {
            Kind::Directory => "dir",
            Kind::File => "file",
            Kind::Symlink => "symlink",
        };
        let len = node.blocks.iter().map(|block| block.num_bytes).sum();
        Ok(FileInfo {
            path,
            kind,
            len,
            replication: node.replication,
            mode: node.mode,
            owner: node.user.clone(),
            group: node.group.clone(),
            under_construction: node.client_name.is_some(),
            lease: node.client_name.clone().unwrap_or_default(),
            blocks: node.blocks.iter().map(|block| block.id).collect(),
        })
    }

    fn write_allowed(&self, path: &str) -> Result<(), HdfsError> {
        if self.in_safemode() {
            return Err(HdfsError::Protocol(format!(
                "safe mode: refusing to change {path}"
            )));
        }
        Ok(())
    }

    fn require_holder(&self, path: &str, client: &str) -> Result<(), HdfsError> {
        match self.leases.holder(path) {
            Some(holder) if holder == client => Ok(()),
            Some(holder) => Err(HdfsError::Protocol(format!(
                "{path} lease is held by {holder}"
            ))),
            None => Err(HdfsError::Protocol(format!("{path} has no lease"))),
        }
    }

    fn file_replication(&self, path: &str) -> Result<u32, HdfsError> {
        let id = self.namespace.file_id_of(path)?;
        Ok(self.namespace.node(id)?.replication)
    }

    fn choose_targets(&self, replication: u32) -> Result<Vec<String>, HdfsError> {
        let live = self.blocks.live_nodes();
        if live.is_empty() {
            return Err(HdfsError::Protocol("no live datanode for addBlock".into()));
        }
        let count = (replication as usize).min(live.len());
        Ok(live.into_iter().take(count).collect())
    }
}

#[cfg(test)]
fn client_protocol_trace() -> String {
    let mut ns = ClientNamesystem::with_leases(3, 500, 1_000);
    let mut lines = Vec::new();
    let (repl, block, checksum) = ns.server_defaults();
    lines.push(format!(
        "STATE defaults repl={repl} block={block} checksum={checksum}"
    ));
    ns.register_datanode("dn-a", 1_000_000_000, 10, 999_999_990);
    lines.push(format!("STATE dns {}", ns.datanode_report().join(",")));
    let (cap, used, rem) = ns.stats();
    lines.push(format!("STATE stats cap={cap} used={used} rem={rem}"));
    lines.push(format!("STATE fsstats cap={cap} used={used} rem={rem}"));
    let mode = ns.set_safe_mode("get").unwrap();
    lines.push(format!("STATE safemode {mode}"));
    let mode = ns.set_safe_mode("enter").unwrap();
    lines.push(format!("STATE safemode-enter {mode}"));
    let mode = ns.set_safe_mode("leave").unwrap();
    lines.push(format!("STATE safemode-leave {mode}"));
    ns.mkdirs("/data", 0o755).unwrap();
    push_info(&ns, "/data", &mut lines);
    lines.push(format!(
        "STATE list / {}",
        ns.get_listing("/").unwrap().join(",")
    ));
    ns.create("/data/a", "client", "chip", 1, 0o644).unwrap();
    let (block, targets) = ns.add_block("/data/a", "client").unwrap();
    lines.push(format!(
        "STATE add /data/a id={} stamp={} targets={}",
        block.id,
        block.gen_stamp,
        targets.join(",")
    ));
    push_locs(&ns, "/data/a", &mut lines);
    ns.renew_lease("client").unwrap();
    lines.push(format!(
        "STATE renew client {}",
        ns.lease_paths("client").join(",")
    ));
    ns.fsync("/data/a", "client", 4).unwrap();
    let updated = ns.update_block_for_pipeline("/data/a", "client").unwrap();
    lines.push(format!(
        "STATE pipeline /data/a id={} stamp={}",
        updated.id, updated.gen_stamp
    ));
    ns.update_pipeline("/data/a", "client", updated.gen_stamp, &targets)
        .unwrap();
    ns.block_received("dn-a", "stor-a", updated.id, 5, updated.gen_stamp)
        .unwrap();
    ns.complete("/data/a", "client", 5).unwrap();
    push_info(&ns, "/data/a", &mut lines);
    ns.set_permission("/data/a", 0o777).unwrap();
    ns.set_owner("/data/a", "alice", "staff").unwrap();
    ns.set_times("/data/a", 10, 11).unwrap();
    push_info(&ns, "/data/a", &mut lines);
    ns.create("/data/b", "client", "chip", 1, 0o644).unwrap();
    let (abandoned, _) = ns.add_block("/data/b", "client").unwrap();
    ns.abandon_block("/data/b", "client", abandoned.id).unwrap();
    push_info(&ns, "/data/b", &mut lines);
    ns.rename("/data/b", "/data/c", false).unwrap();
    push_info(&ns, "/data/c", &mut lines);
    ns.create("/data/keep", "client", "chip", 1, 0o644).unwrap();
    ns.complete("/data/keep", "client", 0).unwrap();
    ns.rename("/data/c", "/data/keep", true).unwrap();
    push_info(&ns, "/data/keep", &mut lines);
    ns.delete("/data/keep").unwrap();
    lines.push(match ns.get_file_info("/data/keep").unwrap() {
        None => "STATE info /data/keep missing".into(),
        Some(_) => "STATE info /data/keep present".into(),
    });
    ns.create("/data/e", "client", "chip", 1, 0o644).unwrap();
    let _ = ns.add_block("/data/e", "client").unwrap();
    ns.advance_ms(600);
    ns.recover_lease("/data/e", "other").unwrap();
    push_info(&ns, "/data/e", &mut lines);
    lines.join("\n") + "\n"
}

#[cfg(test)]
fn push_info(ns: &ClientNamesystem, path: &str, lines: &mut Vec<String>) {
    match ns.get_file_info(path).unwrap() {
        None => lines.push(format!("STATE info {path} missing")),
        Some(info) => lines.push(format!(
            "STATE info {path} kind={} len={} repl={} mode={} owner={} group={} uc={} lease={} blocks={}",
            info.kind,
            info.len,
            info.replication,
            info.mode,
            info.owner,
            info.group,
            info.under_construction,
            info.lease,
            info.blocks
                .iter()
                .map(|id| id.to_string())
                .collect::<Vec<_>>()
                .join(",")
        )),
    }
}

#[cfg(test)]
fn push_locs(ns: &ClientNamesystem, path: &str, lines: &mut Vec<String>) {
    for loc in ns.get_block_locations(path).unwrap() {
        lines.push(format!(
            "STATE locs {path} id={} off={} len={} stamp={} dns={}",
            loc.id,
            loc.offset,
            loc.len,
            loc.stamp,
            loc.dns.join(",")
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_protocol_matches_java() {
        let trace = client_protocol_trace();
        let fixture = include_str!("../harness/client-state.txt");
        assert_eq!(trace, fixture);
        if let Ok(path) = std::env::var("HDFS_CLIENT_JAVA") {
            let java = std::fs::read_to_string(&path).unwrap();
            assert_eq!(trace, java, "java client state in {path}");
        }
    }

    #[test]
    fn replication_default_is_only_read() {
        let ns = ClientNamesystem::new(3);
        assert_eq!(ns.server_defaults().0, 3);
    }
}
