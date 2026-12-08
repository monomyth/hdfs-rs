//! Finalized replicas and the per-NameNode incremental-report queue.
//!
//! A block is reported only after it is renamed from `rbw/` into `blocks/`.
//! Each actor keeps its own queue until `blockReceivedAndDeleted` succeeds.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};

use std::os::unix::fs::MetadataExt;

use crate::checksum::ChecksumKind;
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
        let root = storage.root();
        let _ = fs::remove_dir_all(root.join("rbw"));
        let _ = fs::create_dir_all(root.join("blocks"));
        let _ = fs::create_dir_all(root.join("rbw"));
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
        let dir = self.storage.root().join("blocks");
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
            if let Some(meta) = read_sidecar(&self.storage.sidecar_file(id)) {
                out.push(ReportedBlock {
                    block_id: id,
                    len: meta.len,
                    generation: meta.generation,
                });
            }
        }
        out
    }

    /// Bytes actually allocated, not the sparse logical size.
    #[must_use]
    pub fn allocated_bytes(&self) -> u64 {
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
        let data = self.storage.block_file(block_id);
        let side = self.storage.sidecar_file(block_id);
        let meta = read_sidecar(&side);
        let existed = data.exists() || side.exists();
        let _ = fs::remove_file(&data);
        let _ = fs::remove_file(&side);
        let _ = fs::remove_file(self.storage.rbw_file(block_id));
        let _ = fs::remove_file(self.storage.rbw_sidecar(block_id));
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
