//! Finalized replicas and the per-NameNode incremental-report queue.
//!
//! A block is reported as finalized after it is renamed from `rbw/` into
//! `blocks/`. Replicas already in `rbw/` stay on disk across a restart and
//! are loaded into the block report. An adopted Java volume does the same
//! for the `blk_*` files it found. Startup does not delete or move block
//! files, meta files, `rbw`, `tmp`, `current/VERSION`, or block-pool
//! directories. Each actor keeps its own queue until `blockReceivedAndDeleted`
//! succeeds.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};

use std::os::unix::fs::MetadataExt;

use crate::checksum::ChecksumKind;
use crate::java_layout::{self, MetaHeader, ReplicaState, META_VERSION};
use crate::messages::{BlockChange, BlockEvent, ReportedBlock};
use crate::storage::BlockStorage;

#[derive(Clone)]
pub struct ReplicaSet {
    storage: BlockStorage,
    inner: Arc<Mutex<Queues>>,
}

struct Queues {
    by_actor: BTreeMap<String, Vec<BlockEvent>>,
    wake: Vec<Sender<()>>,
}

impl ReplicaSet {
    #[must_use]
    pub fn new(storage: BlockStorage) -> Self {
        if !storage.is_java() {
            let root = storage.root();
            // Leave an existing `rbw` directory in place. Hadoop loads it.
            let _ = fs::create_dir_all(root.join("blocks"));
            let _ = fs::create_dir_all(root.join("rbw"));
        }
        Self {
            storage,
            inner: Arc::new(Mutex::new(Queues {
                by_actor: BTreeMap::new(),
                wake: Vec::new(),
            })),
        }
    }

    #[must_use]
    pub fn storage(&self) -> &BlockStorage {
        &self.storage
    }

    pub fn register_actor(&self, actor: &str) -> Receiver<()> {
        let (tx, rx) = mpsc::channel();
        let mut queues = self.lock();
        queues.by_actor.entry(actor.to_string()).or_default();
        queues.wake.push(tx);
        rx
    }

    pub fn finalized(&self) -> Vec<ReportedBlock> {
        self.report(false)
    }

    /// Finalized replicas plus `rbw` replicas still on disk. Startup loads
    /// both and does not delete `rbw`.
    pub fn block_report(&self) -> Vec<ReportedBlock> {
        self.report(true)
    }

    fn report(&self, include_rbw: bool) -> Vec<ReportedBlock> {
        if let Some(replicas) = self.storage.java_replicas() {
            let finalized_ids: BTreeSet<u64> = replicas
                .iter()
                .filter(|replica| replica.state == ReplicaState::Finalized)
                .map(|replica| replica.block_id)
                .collect();
            return replicas
                .into_iter()
                .filter(|replica| match replica.state {
                    ReplicaState::Finalized => true,
                    ReplicaState::Rbw => include_rbw && !finalized_ids.contains(&replica.block_id),
                })
                .map(|replica| ReportedBlock {
                    block_id: replica.block_id,
                    len: replica.length,
                    generation: replica.generation,
                    state: replica.state as u64,
                    block_pool_id: replica.block_pool_id,
                })
                .collect();
        }
        let mut out = self.native_reports("blocks", ReplicaState::Finalized);
        if include_rbw {
            let finalized_ids: BTreeSet<u64> = out.iter().map(|block| block.block_id).collect();
            for block in self.native_reports("rbw", ReplicaState::Rbw) {
                if !finalized_ids.contains(&block.block_id) {
                    out.push(block);
                }
            }
        }
        out
    }

    fn native_reports(&self, dir_name: &str, state: ReplicaState) -> Vec<ReportedBlock> {
        let dir = self.storage.root().join(dir_name);
        let Ok(entries) = fs::read_dir(&dir) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if name.ends_with(".chk") {
                continue;
            }
            let Ok(id) = name.parse::<u64>() else {
                continue;
            };
            if id == 0 {
                continue;
            }
            let sidecar = match state {
                ReplicaState::Finalized => self.storage.sidecar_file(id),
                ReplicaState::Rbw => self.storage.rbw_sidecar(id),
            };
            let Ok(sidecar) = sidecar else {
                continue;
            };
            if let Some(meta) = read_sidecar(&sidecar) {
                out.push(ReportedBlock {
                    block_id: id,
                    len: meta.len,
                    generation: meta.generation,
                    state: state as u64,
                    block_pool_id: String::new(),
                });
            }
        }
        out
    }

    /// Bytes actually allocated, not the sparse logical size.
    #[must_use]
    pub fn allocated_bytes(&self) -> u64 {
        if let Some(files) = self.storage.java_data_files() {
            return files
                .iter()
                .filter_map(|path| fs::metadata(path).ok())
                .map(|meta| meta.blocks().saturating_mul(512))
                .fold(0u64, u64::saturating_add);
        }
        let mut total = 0u64;
        for sub in ["blocks", "rbw"] {
            let dir = self.storage.root().join(sub);
            let Ok(entries) = fs::read_dir(dir) else {
                continue;
            };
            for entry in entries.flatten() {
                if entry.path().extension().and_then(|ext| ext.to_str()) == Some("chk") {
                    continue;
                }
                if let Ok(meta) = entry.metadata() {
                    total = total.saturating_add(meta.blocks().saturating_mul(512));
                }
            }
        }
        total
    }

    pub fn publish(&self, event: BlockEvent) {
        let mut queues = self.lock();
        for pending in queues.by_actor.values_mut() {
            pending.push(event.clone());
        }
        queues.wake.retain(|tx| tx.send(()).is_ok());
    }

    pub fn take(&self, actor: &str) -> Vec<BlockEvent> {
        self.lock()
            .by_actor
            .get_mut(actor)
            .map(std::mem::take)
            .unwrap_or_default()
    }

    pub fn requeue(&self, actor: &str, events: Vec<BlockEvent>) {
        if events.is_empty() {
            return;
        }
        let mut queues = self.lock();
        let pending = queues.by_actor.entry(actor.to_string()).or_default();
        let mut merged = events;
        merged.append(pending);
        *pending = merged;
    }

    pub fn invalidate(&self, block_id: u64) -> bool {
        if self.storage.is_protected(block_id) {
            tracing::warn!(block_id, "leaving an adopted Java block file in place");
            return false;
        }
        let data = self.storage.block_file(block_id).unwrap_or_default();
        let side = self.storage.sidecar_file(block_id).unwrap_or_default();
        let rbw = self.storage.rbw_file(block_id).unwrap_or_default();
        let rbw_side = self.storage.rbw_sidecar(block_id).unwrap_or_default();
        let meta = read_sidecar(&side).or_else(|| read_sidecar(&rbw_side));
        let existed = data.exists() || side.exists() || rbw.exists() || rbw_side.exists();
        let _ = fs::remove_file(&data);
        let _ = fs::remove_file(&side);
        let _ = fs::remove_file(&rbw);
        let _ = fs::remove_file(&rbw_side);
        self.storage.forget(block_id);
        if existed {
            self.publish(BlockEvent {
                block_id,
                generation: meta.as_ref().map(|item| item.generation).unwrap_or(0),
                num_bytes: meta.as_ref().map(|item| item.len).unwrap_or(0),
                change: BlockChange::Deleted,
            });
        }
        existed
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Queues> {
        self.inner.lock().unwrap_or_else(|err| err.into_inner())
    }
}

#[derive(Clone, Debug)]
pub struct Sidecar {
    pub generation: u64,
    pub kind: ChecksumKind,
    pub bpc: u32,
    pub len: u64,
    pub crcs: Vec<u8>,
}

pub fn write_sidecar(path: &Path, meta: &Sidecar) -> std::io::Result<()> {
    if path.extension().and_then(|ext| ext.to_str()) == Some("meta") {
        return write_meta_sidecar(path, meta);
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let text = format!(
        "gen={}\nchecksum={}\nbpc={}\nlen={}\ncrcs={}\n",
        meta.generation,
        checksum_name(meta.kind),
        meta.bpc,
        meta.len,
        hex_encode(&meta.crcs),
    );
    let tmp = path.with_extension("chk.tmp");
    fs::write(&tmp, text)?;
    fs::rename(tmp, path)
}

pub fn read_sidecar(path: &Path) -> Option<Sidecar> {
    if path.extension().and_then(|ext| ext.to_str()) == Some("meta") {
        return read_meta_sidecar(path);
    }
    let text = fs::read_to_string(path).ok()?;
    let mut generation = 0u64;
    let mut kind = ChecksumKind::Crc32c;
    let mut bpc = 512u32;
    let mut len = 0u64;
    let mut crcs = Vec::new();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("gen=") {
            generation = rest.trim().parse().ok()?;
        } else if let Some(rest) = line.strip_prefix("checksum=") {
            kind = match rest.trim() {
                "CRC32" => ChecksumKind::Crc32,
                "NULL" => ChecksumKind::Null,
                _ => ChecksumKind::Crc32c,
            };
        } else if let Some(rest) = line.strip_prefix("bpc=") {
            bpc = rest.trim().parse().unwrap_or(512).max(1);
        } else if let Some(rest) = line.strip_prefix("len=") {
            len = rest.trim().parse().ok()?;
        } else if let Some(rest) = line.strip_prefix("crcs=") {
            crcs = hex_decode(rest.trim());
        }
    }
    Some(Sidecar {
        generation,
        kind,
        bpc,
        len,
        crcs,
    })
}

fn write_meta_sidecar(path: &Path, meta: &Sidecar) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let bytes = java_layout::encode_meta(&MetaHeader {
        version: META_VERSION,
        kind: meta.kind,
        bytes_per_checksum: meta.bpc,
        crcs: meta.crcs.clone(),
    })
    .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string()))?;
    let tmp = path.with_extension("meta.tmp");
    {
        let mut file = fs::File::create(&tmp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
    }
    fs::rename(tmp, path)
}

fn read_meta_sidecar(path: &Path) -> Option<Sidecar> {
    let header = java_layout::read_meta(path).ok()?;
    let generation = path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(java_layout::generation_from_meta_name)?;
    let data = data_path_for_meta(path, generation)?;
    let len = fs::metadata(data).map(|meta| meta.len()).unwrap_or(0);
    Some(Sidecar {
        generation,
        kind: header.kind,
        bpc: header.bytes_per_checksum,
        len,
        crcs: header.crcs,
    })
}

fn data_path_for_meta(path: &Path, generation: u64) -> Option<PathBuf> {
    let name = path.file_name()?.to_str()?;
    let marker = format!("_{generation}.meta");
    let block = name.strip_suffix(&marker)?;
    Some(path.parent()?.join(block))
}

fn checksum_name(kind: ChecksumKind) -> &'static str {
    match kind {
        ChecksumKind::Crc32 => "CRC32",
        ChecksumKind::Crc32c => "CRC32C",
        ChecksumKind::Null => "NULL",
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0xf) as usize] as char);
    }
    out
}

fn hex_decode(text: &str) -> Vec<u8> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    let mut index = 0;
    while index + 1 < bytes.len() {
        let hi = hex_val(bytes[index]);
        let lo = hex_val(bytes[index + 1]);
        if let (Some(hi), Some(lo)) = (hi, lo) {
            out.push((hi << 4) | lo);
        }
        index += 2;
    }
    out
}

fn hex_val(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{write_sidecar, ReplicaSet, Sidecar};
    use crate::checksum::{checksum_bytes, ChecksumKind};
    use crate::java_layout::ReplicaState;
    use crate::storage::BlockStorage;

    /// Same startup `runtime::serve` uses: prepare the data directory, then
    /// build the replica set that the block report is taken from.
    fn start_datanode(dir: &std::path::Path) -> ReplicaSet {
        let storage = BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
            .prepare()
            .unwrap();
        ReplicaSet::new(storage)
    }

    fn write_native(dir: &std::path::Path, folder: &str, id: u64, generation: u64, bytes: &[u8]) {
        let data = dir.join(folder).join(id.to_string());
        fs_create(&data, bytes);
        write_sidecar(
            &dir.join(folder).join(format!("{id}.chk")),
            &Sidecar {
                generation,
                kind: ChecksumKind::Crc32c,
                bpc: 512,
                len: bytes.len() as u64,
                crcs: checksum_bytes(ChecksumKind::Crc32c, 512, bytes),
            },
        )
        .unwrap();
    }

    fn fs_create(path: &std::path::Path, bytes: &[u8]) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        std::fs::write(path, bytes).unwrap();
    }

    fn file_bytes(root: &std::path::Path) -> BTreeMap<String, Vec<u8>> {
        let mut out = BTreeMap::new();
        walk(root, root, &mut out);
        out
    }

    fn walk(root: &std::path::Path, dir: &std::path::Path, out: &mut BTreeMap<String, Vec<u8>>) {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(root, &path, out);
                continue;
            }
            let rel = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .to_string();
            out.insert(rel, std::fs::read(&path).unwrap());
        }
    }

    #[test]
    fn rbw_replicas_survive_datanode_restart() {
        let dir = std::env::temp_dir().join(format!("hdfs-rs-rbw-restart-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let replicas = [
            (11u64, 1001u64, &b"rbw-alpha"[..]),
            (12, 1002, &b"rbw-bravo-bytes"[..]),
            (13, 1003, &b"rbw-charlie"[..]),
        ];
        for (id, generation, bytes) in replicas {
            write_native(&dir, "rbw", id, generation, bytes);
        }
        write_native(&dir, "blocks", 21, 2001, b"finalized-keep");
        fs_create(&dir.join("rbw").join("not-a-block"), b"leave-this");
        let before = file_bytes(&dir);

        let first = start_datanode(&dir);
        assert_reported(&first, &replicas);
        assert_eq!(file_bytes(&dir), before);
        drop(first);

        let second = start_datanode(&dir);
        assert_reported(&second, &replicas);
        assert_eq!(file_bytes(&dir), before);
        drop(second);
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn assert_reported(replicas: &ReplicaSet, rbw: &[(u64, u64, &[u8])]) {
        let report = replicas.block_report();
        assert_eq!(report.len(), rbw.len() + 1);
        for (id, generation, bytes) in rbw {
            let found = report.iter().find(|block| block.block_id == *id).unwrap();
            assert_eq!(found.len, bytes.len() as u64);
            assert_eq!(found.generation, *generation);
            assert_eq!(found.state, ReplicaState::Rbw as u64);
            let data = replicas.storage().rbw_file(*id).unwrap();
            assert_eq!(std::fs::read(&data).unwrap(), *bytes);
            assert!(replicas.storage().rbw_sidecar(*id).unwrap().is_file());
        }
        let finalized = report.iter().find(|block| block.block_id == 21).unwrap();
        assert_eq!(finalized.len, b"finalized-keep".len() as u64);
        assert_eq!(finalized.generation, 2001);
        assert_eq!(finalized.state, ReplicaState::Finalized as u64);
        assert_eq!(
            std::fs::read(replicas.storage().block_file(21).unwrap()).unwrap(),
            b"finalized-keep"
        );
    }
}
