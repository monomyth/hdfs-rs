//! Hadoop 3.5.0 namespace and storage-space quotas.
//!
//! `HdfsConstants.QUOTA_DONT_SET` leaves a quota unchanged.
//! `HdfsConstants.QUOTA_RESET` clears it. Unset quotas are stored as `-1`.

use hdfs_proto::HdfsError;

/// `HdfsConstants.QUOTA_DONT_SET`.
pub(crate) const QUOTA_DONT_SET: i64 = i64::MAX;
/// `HdfsConstants.QUOTA_RESET`.
pub(crate) const QUOTA_RESET: i64 = -1;

/// True when `quota` is a finite enforced limit. Java `hdfs namenode -format`
/// writes `QUOTA_DONT_SET` (`i64::MAX`) on `/`, which is not an active quota.
#[must_use]
pub(crate) fn is_finite(quota: i64) -> bool {
    quota >= 0 && quota != QUOTA_DONT_SET
}

/// Protobuf `uint64` quota fields carry Java `long` bits, so `-1` is `u64::MAX`.
#[must_use]
pub(crate) fn quota_from_wire(value: u64) -> i64 {
    value as i64
}

/// Counts `FSDirectory` stores on a directory with a quota.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct QuotaCounts {
    pub ns: i64,
    pub ss: i64,
}

impl QuotaCounts {
    #[must_use]
    pub(crate) fn saturating_add(self, other: Self) -> Self {
        Self {
            ns: self.ns.saturating_add(other.ns),
            ss: self.ss.saturating_add(other.ss),
        }
    }

    #[must_use]
    pub(crate) fn saturating_sub(self, other: Self) -> Self {
        Self {
            ns: self.ns.saturating_sub(other.ns),
            ss: self.ss.saturating_sub(other.ss),
        }
    }
}

/// `Quota.isViolated(quota, usage, delta)`.
#[must_use]
pub(crate) fn is_violated(quota: i64, usage: i64, delta: i64) -> bool {
    quota >= 0 && delta > 0 && usage > quota.saturating_sub(delta)
}

pub(crate) fn ns_exceeded(path: &str, quota: i64, count: i64) -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.hdfs.protocol.NSQuotaExceededException".into(),
        message: format!(
            "The NameSpace quota (directories and files) of directory {path} is exceeded: quota={quota} file count={count}"
        ),
    }
}

pub(crate) fn ds_exceeded(path: &str, quota: i64, count: i64) -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.hdfs.protocol.DSQuotaExceededException".into(),
        message: format!(
            "The DiskSpace quota of {path} is exceeded: quota = {quota} B = {} but diskspace consumed = {count} B = {}",
            long2string(quota),
            long2string(count)
        ),
    }
}

pub(crate) fn illegal_quota(ns_quota: i64, ss_quota: i64) -> HdfsError {
    HdfsError::Remote {
        class: "java.lang.IllegalArgumentException".into(),
        message: format!("Illegal value for nsQuota or ssQuota : {ns_quota} and {ss_quota}"),
    }
}

pub(crate) fn valid_quota_value(value: i64) -> bool {
    value >= 0 || value == QUOTA_DONT_SET || value == QUOTA_RESET
}

/// Java `StorageType` ordinal written by `OP_SET_QUOTA_BY_STORAGETYPE`:
/// RAM_DISK=0, SSD=1, DISK=2, ARCHIVE=3, PROVIDED=4, NVDIMM=5.
pub(crate) fn storage_type_ordinal(proto: i32) -> Result<u32, HdfsError> {
    match proto {
        1 => Ok(2), // DISK
        2 => Ok(1), // SSD
        3 => Ok(3), // ARCHIVE
        4 => Err(HdfsError::Remote {
            class: "java.lang.UnsupportedOperationException".into(),
            message: "RAM_DISK does not support a storage-type quota".into(),
        }),
        5 => Ok(4), // PROVIDED
        6 => Ok(5), // NVDIMM
        other => Err(HdfsError::Protocol(format!(
            "storage type proto {other} is not a Hadoop type"
        ))),
    }
}

/// Inverse of `storage_type_ordinal`: maps Java `StorageType` ordinal back to
/// `StorageTypeProto` wire enum value.
#[must_use]
pub(crate) fn storage_type_to_proto(ordinal: u32) -> Option<i32> {
    match ordinal {
        0 => Some(4), // RAM_DISK
        1 => Some(2), // SSD
        2 => Some(1), // DISK
        3 => Some(3), // ARCHIVE
        4 => Some(5), // PROVIDED
        5 => Some(6), // NVDIMM
        _ => None,
    }
}

/// Hadoop `TraditionalBinaryPrefix.long2String` with two fraction digits.
fn long2string(value: i64) -> String {
    const UNITS: [&str; 7] = ["B", "KB", "MB", "GB", "TB", "PB", "EB"];
    if value < 0 {
        return format!("{value} B");
    }
    let mut unit = 0usize;
    let mut current = value as f64;
    while current >= 1024.0 && unit + 1 < UNITS.len() {
        current /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{value} B")
    } else {
        format!("{current:.2} {}", UNITS[unit])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_bits_keep_reset_and_dont_set() {
        assert_eq!(quota_from_wire(u64::MAX), QUOTA_RESET);
        assert_eq!(quota_from_wire(i64::MAX as u64), QUOTA_DONT_SET);
        assert_eq!(quota_from_wire(10), 10);
    }

    #[test]
    fn violation_matches_hadoop_quota_is_violated() {
        assert!(!is_violated(-1, 100, 1));
        assert!(!is_violated(10, 9, 1));
        assert!(is_violated(10, 10, 1));
        assert!(!is_violated(10, 11, 0));
        assert!(!is_violated(10, 11, -1));
    }
}
