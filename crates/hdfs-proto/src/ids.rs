use serde::de::{self, Deserializer, Visitor};
use serde::{Deserialize, Serialize, Serializer};

use crate::HdfsError;

/// Last generation stamp Hadoop reserves. Verified against
/// `GenerationStamp.LAST_RESERVED_STAMP` on the Hadoop 3.5.0 tag.
pub const LAST_RESERVED_STAMP: u64 = 1000;

/// A block id. Zero is never a valid id.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct BlockId(u64);

impl BlockId {
    pub fn new(id: u64) -> Result<Self, HdfsError> {
        if id == 0 {
            Err(HdfsError::id("block id must be non-zero"))
        } else {
            Ok(Self(id))
        }
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    /// DataNode block file name: `blk_<id>`, with Java's signed decimal id.
    #[must_use]
    pub fn block_file_name(self) -> String {
        format!("blk_{}", self.0 as i64)
    }

    /// DataNode metadata file name: `blk_<id>_<generationStamp>.meta`.
    #[must_use]
    pub fn meta_file_name(self, generation: GenerationStamp) -> String {
        format!("blk_{}_{}.meta", self.0 as i64, generation.get())
    }
}

impl TryFrom<u64> for BlockId {
    type Error = HdfsError;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl Serialize for BlockId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(self.0)
    }
}

impl<'de> Deserialize<'de> for BlockId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = u64::deserialize(deserializer)?;
        BlockId::try_from(value).map_err(de::Error::custom)
    }
}

/// Monotonic stamp that distinguishes replicas of one block id.
///
/// A greater stamp is newer. Stamps at or below [`LAST_RESERVED_STAMP`] are
/// the values Hadoop keeps for legacy blocks.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
#[serde(transparent)]
pub struct GenerationStamp(u64);

impl GenerationStamp {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    pub const fn is_reserved(self) -> bool {
        self.0 <= LAST_RESERVED_STAMP
    }

    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

/// Identity of one DataNode, as it appears in block locations.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct DatanodeId(String);

impl DatanodeId {
    pub fn new(id: impl Into<String>) -> Result<Self, HdfsError> {
        let id = id.into();
        if id.is_empty() {
            Err(HdfsError::id("datanode id must be non-empty"))
        } else {
            Ok(Self(id))
        }
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Serialize for DatanodeId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for DatanodeId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_string(DatanodeIdVisitor)
    }
}

struct DatanodeIdVisitor;

impl Visitor<'_> for DatanodeIdVisitor {
    type Value = DatanodeId;

    fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        formatter.write_str("a non-empty datanode id")
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        DatanodeId::new(value).map_err(E::custom)
    }

    fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        DatanodeId::new(value).map_err(E::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_id_rejects_zero_and_names_files_like_hdfs() {
        assert!(BlockId::new(0).is_err());
        assert!(serde_json::from_str::<BlockId>("0").is_err());

        let id = BlockId::new(42).unwrap();
        assert_eq!(id.get(), 42);
        assert_eq!(serde_json::to_string(&id).unwrap(), "42");
        assert_eq!(serde_json::from_str::<BlockId>("42").unwrap(), id);
        assert_eq!(id.block_file_name(), "blk_42");

        let stamp = GenerationStamp::new(1001);
        assert_eq!(id.meta_file_name(stamp), "blk_42_1001.meta");
        let striped = BlockId::new((-9_223_372_036_854_775_792i64) as u64).unwrap();
        assert_eq!(striped.block_file_name(), "blk_-9223372036854775792");
        assert_eq!(
            striped.meta_file_name(stamp),
            "blk_-9223372036854775792_1001.meta"
        );
    }

    #[test]
    fn generation_stamp_matches_the_hadoop_reserved_range() {
        assert_eq!(LAST_RESERVED_STAMP, 1000);
        assert!(GenerationStamp::new(0).is_reserved());
        assert!(GenerationStamp::new(LAST_RESERVED_STAMP).is_reserved());
        let first = GenerationStamp::new(LAST_RESERVED_STAMP).next();
        assert!(!first.is_reserved());
        assert_eq!(first.get(), 1001);
        assert!(first.next() > first);
    }

    #[test]
    fn datanode_id_rejects_empty() {
        assert!(DatanodeId::new("").is_err());
        let id = DatanodeId::new("dn-1").unwrap();
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(json, "\"dn-1\"");
        assert_eq!(serde_json::from_str::<DatanodeId>(&json).unwrap(), id);
        assert!(serde_json::from_str::<DatanodeId>("\"\"").is_err());
    }
}
