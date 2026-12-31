//! Hadoop 3.5.0 block storage policies (`BlockStoragePolicySuite`,
//! `BlockStoragePolicy`, and `StorageType`).
//!
//! Reference sources (Apache Hadoop 3.5.0):
//! - `BlockStoragePolicySuite.java`
//! - `BlockStoragePolicy.java`
//! - `StorageType.java`

use std::collections::BTreeMap;
use std::sync::RwLock;

use hdfs_proto::vendor::hadoop::hdfs::{
    BlockStoragePolicyProto, StorageTypeProto, StorageTypesProto,
};
use hdfs_proto::HdfsError;

/// Unspecified storage policy ID (`HdfsConstants.BLOCK_STORAGE_POLICY_ID_UNSPECIFIED`).
pub const POLICY_ID_UNSPECIFIED: u8 = 0;

/// Default storage policy ID (`HdfsConstants.StoragePolicy.HOT`).
pub const POLICY_ID_HOT: u8 = 7;

/// Storage types matching `org.apache.hadoop.fs.StorageType` and `StorageTypeProto`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(i32)]
pub enum StorageType {
    Disk = 1,
    Ssd = 2,
    Archive = 3,
    RamDisk = 4,
    Provided = 5,
    Nvdimm = 6,
}

impl StorageType {
    /// Transient storage types (`StorageType.isTransient()`).
    #[must_use]
    pub const fn is_transient(self) -> bool {
        matches!(self, Self::RamDisk)
    }

    #[must_use]
    pub const fn as_proto(self) -> StorageTypeProto {
        match self {
            Self::Disk => StorageTypeProto::Disk,
            Self::Ssd => StorageTypeProto::Ssd,
            Self::Archive => StorageTypeProto::Archive,
            Self::RamDisk => StorageTypeProto::RamDisk,
            Self::Provided => StorageTypeProto::Provided,
            Self::Nvdimm => StorageTypeProto::Nvdimm,
        }
    }

    #[must_use]
    pub const fn from_proto_i32(raw: i32) -> Self {
        match raw {
            2 => Self::Ssd,
            3 => Self::Archive,
            4 => Self::RamDisk,
            5 => Self::Provided,
            6 => Self::Nvdimm,
            _ => Self::Disk,
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Disk => "DISK",
            Self::Ssd => "SSD",
            Self::Archive => "ARCHIVE",
            Self::RamDisk => "RAM_DISK",
            Self::Provided => "PROVIDED",
            Self::Nvdimm => "NVDIMM",
        }
    }
}

/// Port of `org.apache.hadoop.hdfs.protocol.BlockStoragePolicy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockStoragePolicy {
    pub id: u8,
    pub name: &'static str,
    pub storage_types: &'static [StorageType],
    pub creation_fallbacks: &'static [StorageType],
    pub replication_fallbacks: &'static [StorageType],
    pub copy_on_create_file: bool,
}

impl BlockStoragePolicy {
    /// Exact port of `BlockStoragePolicy.chooseStorageTypes(short replication)`.
    #[must_use]
    pub fn choose_storage_types(&self, replication: usize) -> Vec<StorageType> {
        let mut types = Vec::with_capacity(replication);
        let mut i = 0usize;
        let mut j = 0usize;
        while i < replication && j < self.storage_types.len() {
            if !self.storage_types[j].is_transient() {
                types.push(self.storage_types[j]);
                i += 1;
            }
            j += 1;
        }
        if let Some(&last) = self.storage_types.last() {
            if !last.is_transient() {
                while i < replication {
                    types.push(last);
                    i += 1;
                }
            }
        }
        types
    }

    /// Exact port of `BlockStoragePolicy.chooseStorageTypes(replication, chosen, unavailables, isNewBlock)`.
    #[must_use]
    pub fn choose_storage_types_with_fallback(
        &self,
        replication: usize,
        chosen: &[StorageType],
        unavailables: &[StorageType],
        is_new_block: bool,
    ) -> Vec<StorageType> {
        let mut excess = Vec::new();
        let mut types = self.choose_storage_types(replication);
        diff(&mut types, chosen, Some(&mut excess));
        for i in (0..types.len()).rev() {
            let t = types[i];
            if unavailables.contains(&t) {
                let fallback = if is_new_block {
                    self.creation_fallback(unavailables)
                } else {
                    self.replication_fallback(unavailables)
                };
                match fallback {
                    None => {
                        types.remove(i);
                    }
                    Some(fb) => {
                        types[i] = fb;
                    }
                }
            }
        }
        diff(&mut types, &excess, None);
        types
    }

    #[must_use]
    pub fn creation_fallback(&self, unavailables: &[StorageType]) -> Option<StorageType> {
        first_available(self.creation_fallbacks, unavailables)
    }

    #[must_use]
    pub fn replication_fallback(&self, unavailables: &[StorageType]) -> Option<StorageType> {
        first_available(self.replication_fallbacks, unavailables)
    }

    /// Exact port of `BlockStoragePolicy.toString()`.
    #[must_use]
    pub fn java_to_string(&self) -> String {
        format!(
            "BlockStoragePolicy{{{}:{}, storageTypes=[{}], creationFallbacks=[{}], replicationFallbacks=[{}]}}",
            self.name,
            self.id,
            join_types(self.storage_types),
            join_types(self.creation_fallbacks),
            join_types(self.replication_fallbacks),
        )
    }

    #[must_use]
    pub fn to_proto(self) -> BlockStoragePolicyProto {
        let st = |types: &[StorageType]| StorageTypesProto {
            storage_types: types.iter().map(|t| t.as_proto() as i32).collect(),
        };
        BlockStoragePolicyProto {
            policy_id: u32::from(self.id),
            name: self.name.to_string(),
            creation_policy: st(self.storage_types),
            creation_fallback_policy: Some(st(self.creation_fallbacks)),
            replication_fallback_policy: Some(st(self.replication_fallbacks)),
        }
    }

    #[must_use]
    pub fn to_json(self) -> String {
        let fmt_arr = |types: &[StorageType]| -> String {
            let parts: Vec<String> = types
                .iter()
                .map(|t| format!("\"{}\"", t.as_str()))
                .collect();
            format!("[{}]", parts.join(","))
        };
        format!(
            "{{\"copyOnCreateFile\":{},\"creationFallbacks\":{},\"id\":{},\"name\":\"{}\",\"replicationFallbacks\":{},\"storageTypes\":{}}}",
            self.copy_on_create_file,
            fmt_arr(self.creation_fallbacks),
            self.id,
            self.name,
            fmt_arr(self.replication_fallbacks),
            fmt_arr(self.storage_types),
        )
    }
}

fn join_types(types: &[StorageType]) -> String {
    types
        .iter()
        .map(|t| t.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

fn first_available(fallbacks: &[StorageType], unavailables: &[StorageType]) -> Option<StorageType> {
    fallbacks
        .iter()
        .copied()
        .find(|fb| !unavailables.contains(fb))
}

fn diff(t: &mut Vec<StorageType>, c: &[StorageType], mut excess: Option<&mut Vec<StorageType>>) {
    for &st in c {
        if let Some(pos) = t.iter().position(|x| *x == st) {
            t.remove(pos);
        } else if let Some(ref mut e) = excess {
            e.push(st);
        }
    }
}

/// Default suite policies in ID order, matching `BlockStoragePolicySuite.createDefaultSuite`.
pub const DEFAULT_POLICIES: &[BlockStoragePolicy] = &[
    BlockStoragePolicy {
        id: 1,
        name: "PROVIDED",
        storage_types: &[StorageType::Provided, StorageType::Disk],
        creation_fallbacks: &[StorageType::Provided, StorageType::Disk],
        replication_fallbacks: &[StorageType::Provided, StorageType::Disk],
        copy_on_create_file: false,
    },
    BlockStoragePolicy {
        id: 2,
        name: "COLD",
        storage_types: &[StorageType::Archive],
        creation_fallbacks: &[],
        replication_fallbacks: &[],
        copy_on_create_file: false,
    },
    BlockStoragePolicy {
        id: 5,
        name: "WARM",
        storage_types: &[StorageType::Disk, StorageType::Archive],
        creation_fallbacks: &[StorageType::Disk, StorageType::Archive],
        replication_fallbacks: &[StorageType::Disk, StorageType::Archive],
        copy_on_create_file: false,
    },
    BlockStoragePolicy {
        id: 7,
        name: "HOT",
        storage_types: &[StorageType::Disk],
        creation_fallbacks: &[],
        replication_fallbacks: &[StorageType::Archive],
        copy_on_create_file: false,
    },
    BlockStoragePolicy {
        id: 10,
        name: "ONE_SSD",
        storage_types: &[StorageType::Ssd, StorageType::Disk],
        creation_fallbacks: &[StorageType::Ssd, StorageType::Disk],
        replication_fallbacks: &[StorageType::Ssd, StorageType::Disk],
        copy_on_create_file: false,
    },
    BlockStoragePolicy {
        id: 12,
        name: "ALL_SSD",
        storage_types: &[StorageType::Ssd],
        creation_fallbacks: &[StorageType::Disk],
        replication_fallbacks: &[StorageType::Disk],
        copy_on_create_file: false,
    },
    BlockStoragePolicy {
        id: 14,
        name: "ALL_NVDIMM",
        storage_types: &[StorageType::Nvdimm],
        creation_fallbacks: &[StorageType::Disk],
        replication_fallbacks: &[StorageType::Disk],
        copy_on_create_file: false,
    },
    BlockStoragePolicy {
        id: 15,
        name: "LAZY_PERSIST",
        storage_types: &[StorageType::RamDisk, StorageType::Disk],
        creation_fallbacks: &[StorageType::Disk],
        replication_fallbacks: &[StorageType::Disk],
        copy_on_create_file: true,
    },
];

/// NameNode storage policy configuration (`FSNamesystem` / `BlockStoragePolicySuite`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoragePolicyConfig {
    /// `dfs.storage.policy.enabled` (default `true`).
    pub enabled: bool,
    /// `dfs.storage.policy.permissions.superuser.only` (default `false`).
    pub superuser_only: bool,
    /// `dfs.storage.default.policy` (default `HOT` = 7).
    pub default_policy_id: u8,
}

impl Default for StoragePolicyConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            superuser_only: false,
            default_policy_id: POLICY_ID_HOT,
        }
    }
}

static CONFIG: RwLock<StoragePolicyConfig> = RwLock::new(StoragePolicyConfig {
    enabled: true,
    superuser_only: false,
    default_policy_id: POLICY_ID_HOT,
});

/// Configure storage policy settings from Hadoop XML extra properties.
#[must_use]
pub fn parse_config(extra: &BTreeMap<String, String>) -> StoragePolicyConfig {
    let mut cfg = StoragePolicyConfig::default();
    if let Some(raw) = extra.get("dfs.storage.policy.enabled") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            cfg.enabled = trimmed.eq_ignore_ascii_case("true");
        }
    }
    if let Some(raw) = extra.get("dfs.storage.policy.permissions.superuser.only") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            cfg.superuser_only = trimmed.eq_ignore_ascii_case("true");
        }
    }
    if let Some(raw) = extra.get("dfs.storage.default.policy") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            if let Some(p) = policy_by_name(trimmed) {
                cfg.default_policy_id = p.id;
            }
        }
    }
    cfg
}

/// Configure storage policy settings from Hadoop XML extra properties.
pub fn configure(extra: &BTreeMap<String, String>) -> Result<(), HdfsError> {
    *CONFIG.write().unwrap_or_else(|e| e.into_inner()) = parse_config(extra);
    Ok(())
}

#[must_use]
pub fn config() -> StoragePolicyConfig {
    *CONFIG.read().unwrap_or_else(|e| e.into_inner())
}

#[must_use]
pub fn default_policy_id() -> u8 {
    config().default_policy_id
}

#[must_use]
pub fn is_superuser_only() -> bool {
    config().superuser_only
}

/// Look up a policy by ID. ID 0 (`UNSPECIFIED`) resolves to the configured default policy.
#[must_use]
pub fn policy_by_id(id: u8) -> &'static BlockStoragePolicy {
    let effective = if id == POLICY_ID_UNSPECIFIED {
        default_policy_id()
    } else {
        id
    };
    DEFAULT_POLICIES
        .iter()
        .find(|p| p.id == effective)
        .unwrap_or_else(|| {
            DEFAULT_POLICIES
                .iter()
                .find(|p| p.id == POLICY_ID_HOT)
                .expect("HOT policy exists")
        })
}

/// Look up a policy by exact ID without resolving 0 to default.
#[must_use]
pub fn exact_policy_by_id(id: u8) -> Option<&'static BlockStoragePolicy> {
    DEFAULT_POLICIES.iter().find(|p| p.id == id)
}

/// Look up a policy by case-insensitive name.
#[must_use]
pub fn policy_by_name(name: &str) -> Option<&'static BlockStoragePolicy> {
    DEFAULT_POLICIES
        .iter()
        .find(|p| p.name.eq_ignore_ascii_case(name))
}

/// Check `dfs.storage.policy.enabled` for a mutating operation.
/// Matches `FSNamesystem.checkStoragePolicyEnabled`.
pub fn check_enabled_with(
    cfg: StoragePolicyConfig,
    operation_readable: &str,
) -> Result<(), HdfsError> {
    if !cfg.enabled {
        return Err(HdfsError::Remote {
            class: "java.io.IOException".into(),
            message: format!(
                "Failed to {operation_readable} since dfs.storage.policy.enabled is set to false."
            ),
        });
    }
    Ok(())
}

/// Check `dfs.storage.policy.enabled` for a mutating operation.
/// Matches `FSNamesystem.checkStoragePolicyEnabled`.
pub fn check_enabled(operation_readable: &str) -> Result<(), HdfsError> {
    check_enabled_with(config(), operation_readable)
}

/// Error returned when `satisfyStoragePolicy` is called with SPS disabled (Hadoop 3.5.0 default).
#[must_use]
pub fn sps_disabled_error() -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.hdfs.server.namenode.UnsupportedActionException".into(),
        message: "Cannot request to satisfy storage policy when storage policy satisfier feature has been disabled by admin. Seek for an admin help to enable it or use Mover tool.".into(),
    }
}

#[must_use]
pub fn all_policies_proto() -> Vec<BlockStoragePolicyProto> {
    DEFAULT_POLICIES
        .iter()
        .copied()
        .map(BlockStoragePolicy::to_proto)
        .collect()
}

#[must_use]
pub fn all_policies_json() -> String {
    let items: Vec<String> = DEFAULT_POLICIES
        .iter()
        .copied()
        .map(BlockStoragePolicy::to_json)
        .collect();
    format!(
        "{{\"BlockStoragePolicies\":{{\"BlockStoragePolicy\":[{}]}}}}",
        items.join(",")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn choose_storage_types_matches_java() {
        let hot = policy_by_name("HOT").unwrap();
        assert_eq!(
            hot.choose_storage_types(3),
            vec![StorageType::Disk, StorageType::Disk, StorageType::Disk]
        );
        // HOT has no creation fallback, replication fallback ARCHIVE
        assert_eq!(
            hot.choose_storage_types_with_fallback(2, &[], &[StorageType::Disk], true),
            vec![]
        );
        assert_eq!(
            hot.choose_storage_types_with_fallback(2, &[], &[StorageType::Disk], false),
            vec![StorageType::Archive, StorageType::Archive]
        );

        let warm = policy_by_name("WARM").unwrap();
        assert_eq!(
            warm.choose_storage_types(3),
            vec![
                StorageType::Disk,
                StorageType::Archive,
                StorageType::Archive
            ]
        );
        // If ARCHIVE unavailable, WARM falls back to DISK
        assert_eq!(
            warm.choose_storage_types_with_fallback(3, &[], &[StorageType::Archive], true),
            vec![StorageType::Disk, StorageType::Disk, StorageType::Disk]
        );

        let cold = policy_by_name("COLD").unwrap();
        assert_eq!(
            cold.choose_storage_types(2),
            vec![StorageType::Archive, StorageType::Archive]
        );
        assert_eq!(
            cold.choose_storage_types_with_fallback(2, &[], &[StorageType::Archive], true),
            vec![]
        );

        let all_ssd = policy_by_name("ALL_SSD").unwrap();
        assert_eq!(
            all_ssd.choose_storage_types_with_fallback(2, &[], &[StorageType::Ssd], true),
            vec![StorageType::Disk, StorageType::Disk]
        );

        let lazy = policy_by_name("LAZY_PERSIST").unwrap();
        // RAM_DISK is transient so skipped by chooseStorageTypes
        assert_eq!(
            lazy.choose_storage_types(2),
            vec![StorageType::Disk, StorageType::Disk]
        );
        assert!(lazy.copy_on_create_file);
    }

    #[test]
    fn configure_enabled_and_default_policy() {
        let mut extra = BTreeMap::new();
        extra.insert("dfs.storage.policy.enabled".into(), "false".into());
        extra.insert(
            "dfs.storage.policy.permissions.superuser.only".into(),
            "true".into(),
        );
        extra.insert("dfs.storage.default.policy".into(), "WARM".into());
        let cfg = parse_config(&extra);
        assert!(!cfg.enabled);
        assert!(cfg.superuser_only);
        assert_eq!(cfg.default_policy_id, 5);
        let err = check_enabled_with(cfg, "set storage policy").unwrap_err();
        assert!(err.to_string().contains(
            "Failed to set storage policy since dfs.storage.policy.enabled is set to false."
        ));
    }

    #[test]
    fn java_to_string_matches_format() {
        let hot = policy_by_name("HOT").unwrap();
        assert_eq!(
            hot.java_to_string(),
            "BlockStoragePolicy{HOT:7, storageTypes=[DISK], creationFallbacks=[], replicationFallbacks=[ARCHIVE]}"
        );
        let warm = policy_by_name("WARM").unwrap();
        assert_eq!(
            warm.java_to_string(),
            "BlockStoragePolicy{WARM:5, storageTypes=[DISK, ARCHIVE], creationFallbacks=[DISK, ARCHIVE], replicationFallbacks=[DISK, ARCHIVE]}"
        );
    }
}
