//! Hadoop 3.5.0 short-circuit local reads.
//!
//! Shared-memory segments are 8192-byte files with 64-byte slots. The client
//! marks a slot valid, then asks for block and meta file descriptors over the
//! Unix domain socket. Slot flags follow `ShortCircuitShm`: bit 63 is valid
//! and bit 62 is anchorable.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{self, Seek, SeekFrom, Write};
use std::sync::{Arc, Mutex};

use crate::java_layout::StoredReplica;
use crate::replica::{self, ReplicaSet};

/// Hadoop `DataNode.CURRENT_BLOCK_FORMAT_VERSION`.
pub const CURRENT_BLOCK_FORMAT_VERSION: u32 = 1;
/// Hadoop `ShortCircuitRegistry.SHM_LENGTH`.
pub const SHM_LENGTH: u64 = 8192;
/// Hadoop `ShortCircuitShm.BYTES_PER_SLOT`.
pub const BYTES_PER_SLOT: u64 = 64;
/// Hadoop `ShortCircuitShm.Slot.VALID_FLAG`.
pub const VALID_FLAG: u64 = 1 << 63;
/// Hadoop `ShortCircuitShm.Slot.ANCHORABLE_FLAG`.
pub const ANCHORABLE_FLAG: u64 = 1 << 62;

const SLOT_COUNT: i32 = (SHM_LENGTH / BYTES_PER_SLOT) as i32;

/// Keys and defaults from Hadoop 3.5.0 `hdfs-default.xml` / client keys.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShortCircuitConfig {
    /// `dfs.client.read.shortcircuit`. Hadoop 3.5.0 defaults to `false`.
    pub enabled: bool,
    /// `dfs.domain.socket.path`. Empty disables the domain socket listener.
    pub domain_socket_path: String,
    /// `dfs.block.local-path-access.user`, comma-separated.
    pub local_path_users: Vec<String>,
    /// `dfs.client.use.legacy.blockreader.local`.
    pub legacy_block_reader: bool,
}

impl ShortCircuitConfig {
    /// Read short-circuit keys from Hadoop extra config.
    #[must_use]
    pub fn from_extra(extra: &std::collections::BTreeMap<String, String>) -> Self {
        Self {
            enabled: extra_bool(extra, "dfs.client.read.shortcircuit", false),
            domain_socket_path: extra
                .get("dfs.domain.socket.path")
                .map(|value| value.trim().to_string())
                .unwrap_or_default(),
            local_path_users: extra
                .get("dfs.block.local-path-access.user")
                .map(|value| {
                    value
                        .split(',')
                        .map(str::trim)
                        .filter(|part| !part.is_empty())
                        .map(ToOwned::to_owned)
                        .collect()
                })
                .unwrap_or_default(),
            legacy_block_reader: extra_bool(
                extra,
                "dfs.client.use.legacy.blockreader.local",
                false,
            ),
        }
    }

    /// Domain socket path after Hadoop `_PORT` substitution.
    #[must_use]
    pub fn effective_socket_path(&self, port: u16) -> Option<String> {
        if self.domain_socket_path.is_empty() {
            None
        } else {
            Some(self.domain_socket_path.replace("_PORT", &port.to_string()))
        }
    }

    /// Whether `getBlockLocalPathInfo` may return paths to `user`.
    #[must_use]
    pub fn allows_local_path(&self, user: &str) -> bool {
        if !(self.enabled || self.legacy_block_reader) {
            return false;
        }
        if self.local_path_users.is_empty() {
            return true;
        }
        self.local_path_users.iter().any(|allowed| allowed == user)
    }
}

fn extra_bool(
    extra: &std::collections::BTreeMap<String, String>,
    key: &str,
    default: bool,
) -> bool {
    extra
        .get(key)
        .map_or(default, |raw| raw.trim().eq_ignore_ascii_case("true"))
}

/// 128-bit shared-memory id from `ShortCircuitShmIdProto`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ShmId {
    pub hi: i64,
    pub lo: i64,
}

/// Slot inside one shared-memory segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SlotId {
    pub shm: ShmId,
    pub slot_idx: i32,
}

struct Segment {
    file: File,
    slots: BTreeSet<i32>,
}

struct Inner {
    enabled: bool,
    segments: BTreeMap<ShmId, Segment>,
}

/// Shared-memory registry for one DataNode.
#[derive(Clone)]
pub struct ShortCircuitRegistry {
    inner: Arc<Mutex<Inner>>,
}

impl Default for ShortCircuitRegistry {
    fn default() -> Self {
        Self::disabled()
    }
}

impl ShortCircuitRegistry {
    #[must_use]
    pub fn disabled() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                enabled: false,
                segments: BTreeMap::new(),
            })),
        }
    }

    #[must_use]
    pub fn enabled() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                enabled: true,
                segments: BTreeMap::new(),
            })),
        }
    }

    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.lock().enabled
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|err| err.into_inner())
    }

    /// Create a new 8192-byte segment and return its id plus a cloned FD.
    pub fn create_segment(&self) -> io::Result<(ShmId, File)> {
        let mut inner = self.lock();
        if !inner.enabled {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "short-circuit shared memory is not enabled",
            ));
        }
        let shm_id = loop {
            let candidate = random_shm_id()?;
            if !inner.segments.contains_key(&candidate) {
                break candidate;
            }
        };
        let file = create_shm_file()?;
        let client = file.try_clone()?;
        inner.segments.insert(
            shm_id,
            Segment {
                file,
                slots: BTreeSet::new(),
            },
        );
        Ok((shm_id, client))
    }

    /// Register a client-allocated slot. The slot word must already be valid.
    pub fn register_slot(&self, slot: SlotId) -> io::Result<()> {
        let mut inner = self.lock();
        if !inner.enabled {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "short-circuit shared memory is not enabled",
            ));
        }
        if slot.slot_idx < 0 || slot.slot_idx >= SLOT_COUNT {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid slot index {}", slot.slot_idx),
            ));
        }
        let Some(segment) = inner.segments.get_mut(&slot.shm) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "there is no shared memory segment registered with that shmId",
            ));
        };
        if segment.slots.contains(&slot.slot_idx) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("slot {} is already in use", slot.slot_idx),
            ));
        }
        let word = read_slot_word(&segment.file, slot.slot_idx)?;
        if word & VALID_FLAG == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("slot {} is not marked as valid", slot.slot_idx),
            ));
        }
        write_slot_word(&mut segment.file, slot.slot_idx, word & !ANCHORABLE_FLAG)?;
        segment.slots.insert(slot.slot_idx);
        Ok(())
    }

    /// Drop a previously registered slot and clear its flags.
    pub fn unregister_slot(&self, slot: SlotId) -> io::Result<()> {
        let mut inner = self.lock();
        if !inner.enabled {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "short-circuit shared memory is not enabled",
            ));
        }
        let Some(segment) = inner.segments.get_mut(&slot.shm) else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "there is no shared memory segment registered with that shmId",
            ));
        };
        if !segment.slots.remove(&slot.slot_idx) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("slot {} is not registered", slot.slot_idx),
            ));
        }
        write_slot_word(&mut segment.file, slot.slot_idx, 0)?;
        Ok(())
    }

    /// Forget a segment after its domain socket closes.
    pub fn drop_segment(&self, shm_id: ShmId) {
        let mut inner = self.lock();
        inner.segments.remove(&shm_id);
    }

    /// Number of shared-memory segments currently registered.
    #[must_use]
    pub fn segment_count(&self) -> usize {
        self.lock().segments.len()
    }
}

fn random_shm_id() -> io::Result<ShmId> {
    let mut bytes = [0u8; 16];
    getrandom_bytes(&mut bytes)?;
    Ok(ShmId {
        hi: i64::from_be_bytes(bytes[0..8].try_into().unwrap_or([0; 8])),
        lo: i64::from_be_bytes(bytes[8..16].try_into().unwrap_or([0; 8])),
    })
}

fn getrandom_bytes(buf: &mut [u8]) -> io::Result<()> {
    use std::io::Read;
    File::open("/dev/urandom")?.read_exact(buf)
}

fn create_shm_file() -> io::Result<File> {
    let dir = shm_dir();
    let path = dir.join(format!(
        "HadoopShortCircuitShm_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let mut file = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&path)?;
    let _ = std::fs::remove_file(&path);
    file.set_len(SHM_LENGTH)?;
    file.write_all(&vec![0u8; SHM_LENGTH as usize])?;
    file.seek(SeekFrom::Start(0))?;
    Ok(file)
}

fn shm_dir() -> std::path::PathBuf {
    let shm = std::path::PathBuf::from("/dev/shm");
    if shm.is_dir() {
        shm
    } else {
        std::env::temp_dir()
    }
}

fn slot_offset(slot_idx: i32) -> u64 {
    u64::try_from(slot_idx)
        .unwrap_or(0)
        .saturating_mul(BYTES_PER_SLOT)
}

fn read_slot_word(file: &File, slot_idx: i32) -> io::Result<u64> {
    let mut buf = [0u8; 8];
    read_exact_at(file, &mut buf, slot_offset(slot_idx))?;
    Ok(u64::from_ne_bytes(buf))
}

fn write_slot_word(file: &mut File, slot_idx: i32, word: u64) -> io::Result<()> {
    write_all_at(file, &word.to_ne_bytes(), slot_offset(slot_idx))
}

#[cfg(unix)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(unix)]
fn write_all_at(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.write_all_at(buf, offset)
}

#[cfg(not(unix))]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    let mut clone = file.try_clone()?;
    clone.seek(SeekFrom::Start(offset))?;
    std::io::Read::read_exact(&mut clone, buf)
}

#[cfg(not(unix))]
fn write_all_at(file: &File, buf: &[u8], offset: u64) -> io::Result<()> {
    let mut clone = file.try_clone()?;
    clone.seek(SeekFrom::Start(offset))?;
    clone.write_all(buf)
}

/// Client-side helper used by tests: mark a slot valid.
pub fn mark_slot_valid(file: &File, slot_idx: i32) -> io::Result<()> {
    write_all_at(file, &VALID_FLAG.to_ne_bytes(), slot_offset(slot_idx))
}

/// Locate a replica whose pool and generation match a short-circuit request.
pub fn locate_for_short_circuit(
    replicas: &ReplicaSet,
    pool_id: &str,
    block_id: u64,
    generation: u64,
) -> Option<StoredReplica> {
    let replica = replicas.locate(block_id)?;
    if !replica.block_pool_id.is_empty() && replica.block_pool_id != pool_id {
        return None;
    }
    if replica.generation < generation {
        return None;
    }
    if replica::open_read_nofollow(&replica.data).is_err()
        || replica::open_read_nofollow(&replica.meta).is_err()
    {
        return None;
    }
    Some(replica)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extra_config_reads_hadoop_short_circuit_keys() {
        let mut extra = std::collections::BTreeMap::new();
        extra.insert("dfs.client.read.shortcircuit".into(), "true".into());
        extra.insert("dfs.domain.socket.path".into(), "/tmp/dn._PORT".into());
        extra.insert(
            "dfs.block.local-path-access.user".into(),
            "alice, bob".into(),
        );
        let config = ShortCircuitConfig::from_extra(&extra);
        assert!(config.enabled);
        assert_eq!(
            config.effective_socket_path(9866).as_deref(),
            Some("/tmp/dn.9866")
        );
        assert!(config.allows_local_path("alice"));
        assert!(!config.allows_local_path("carol"));
        let denied = ShortCircuitConfig::default();
        assert!(!denied.allows_local_path("alice"));
    }

    #[test]
    fn registry_creates_segment_and_tracks_slots() {
        let registry = ShortCircuitRegistry::enabled();
        let (id, file) = registry.create_segment().unwrap();
        mark_slot_valid(&file, 0).unwrap();
        registry
            .register_slot(SlotId {
                shm: id,
                slot_idx: 0,
            })
            .unwrap();
        registry
            .unregister_slot(SlotId {
                shm: id,
                slot_idx: 0,
            })
            .unwrap();
        registry.drop_segment(id);
    }
}
