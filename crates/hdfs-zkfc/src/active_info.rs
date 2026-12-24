//! `ActiveNodeInfo` from Hadoop 3.5.0 `HAZKInfo.proto`.
//!
//! Field numbers are the ones on tag `rel/release-3.5.0`:
//! `nameserviceId = 1`, `namenodeId = 2`, `hostname = 3`, `port = 4`,
//! `zkfcPort = 5`. All five are required. Java parses this with
//! `ActiveNodeInfo.parseFrom` and rejects a record whose resolved address
//! does not match the configured NameNode address.

use crate::ZkfcError;

pub const LOCK_NAME: &str = "ActiveStandbyElectorLock";
pub const BREADCRUMB_NAME: &str = "ActiveBreadCrumb";
pub const DEFAULT_PARENT: &str = "/hadoop-ha";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActiveNodeInfo {
    pub nameservice_id: String,
    pub namenode_id: String,
    pub hostname: String,
    pub port: i32,
    pub zkfc_port: i32,
}

impl ActiveNodeInfo {
    pub fn try_new(
        nameservice_id: impl Into<String>,
        namenode_id: impl Into<String>,
        hostname: impl Into<String>,
        port: i32,
        zkfc_port: i32,
    ) -> Result<Self, ZkfcError> {
        let info = Self {
            nameservice_id: nameservice_id.into(),
            namenode_id: namenode_id.into(),
            hostname: hostname.into(),
            port,
            zkfc_port,
        };
        info.check()?;
        Ok(info)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        write_string(&mut out, 1, &self.nameservice_id);
        write_string(&mut out, 2, &self.namenode_id);
        write_string(&mut out, 3, &self.hostname);
        write_varint_field(&mut out, 4, u64::try_from(self.port).unwrap_or(0));
        write_varint_field(&mut out, 5, u64::try_from(self.zkfc_port).unwrap_or(0));
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ZkfcError> {
        let mut nameservice_id = None;
        let mut namenode_id = None;
        let mut hostname = None;
        let mut port = None;
        let mut zkfc_port = None;
        let mut rest = bytes;
        while !rest.is_empty() {
            let (key, next) = read_varint(rest)?;
            rest = next;
            let field = key >> 3;
            let wire = key & 0x7;
            match (field, wire) {
                (1, 2) => {
                    let (value, next) = read_string(rest)?;
                    nameservice_id = Some(value);
                    rest = next;
                }
                (2, 2) => {
                    let (value, next) = read_string(rest)?;
                    namenode_id = Some(value);
                    rest = next;
                }
                (3, 2) => {
                    let (value, next) = read_string(rest)?;
                    hostname = Some(value);
                    rest = next;
                }
                (4, 0) => {
                    let (value, next) = read_varint(rest)?;
                    port = Some(i32_from_varint(value)?);
                    rest = next;
                }
                (5, 0) => {
                    let (value, next) = read_varint(rest)?;
                    zkfc_port = Some(i32_from_varint(value)?);
                    rest = next;
                }
                (_, 0) => {
                    let (_, next) = read_varint(rest)?;
                    rest = next;
                }
                (_, 2) => {
                    let (_, next) = read_bytes(rest)?;
                    rest = next;
                }
                (_, 5) => rest = skip(rest, 4)?,
                (_, 1) => rest = skip(rest, 8)?,
                _ => {
                    return Err(ZkfcError::msg(format!(
                        "ActiveNodeInfo has an unsupported protobuf wire type {wire}"
                    )));
                }
            }
        }
        let info = Self {
            nameservice_id: nameservice_id
                .ok_or_else(|| ZkfcError::msg("ActiveNodeInfo is missing nameserviceId"))?,
            namenode_id: namenode_id
                .ok_or_else(|| ZkfcError::msg("ActiveNodeInfo is missing namenodeId"))?,
            hostname: hostname
                .ok_or_else(|| ZkfcError::msg("ActiveNodeInfo is missing hostname"))?,
            port: port.ok_or_else(|| ZkfcError::msg("ActiveNodeInfo is missing port"))?,
            zkfc_port: zkfc_port
                .ok_or_else(|| ZkfcError::msg("ActiveNodeInfo is missing zkfcPort"))?,
        };
        info.check()?;
        Ok(info)
    }

    fn check(&self) -> Result<(), ZkfcError> {
        if self.nameservice_id.is_empty() || self.namenode_id.is_empty() || self.hostname.is_empty()
        {
            return Err(ZkfcError::msg(
                "ActiveNodeInfo needs a nameservice, a namenode id, and a hostname",
            ));
        }
        if !(1..=65535).contains(&self.port) || !(1..=65535).contains(&self.zkfc_port) {
            return Err(ZkfcError::msg(
                "ActiveNodeInfo port and zkfcPort must be between 1 and 65535",
            ));
        }
        Ok(())
    }
}

pub fn working_dir(parent: &str, nameservice: &str) -> String {
    format!(
        "{}/{}",
        parent.trim_end_matches('/'),
        nameservice.trim_matches('/')
    )
}

pub fn lock_path(dir: &str) -> String {
    format!("{dir}/{LOCK_NAME}")
}

pub fn breadcrumb_path(dir: &str) -> String {
    format!("{dir}/{BREADCRUMB_NAME}")
}

fn write_string(out: &mut Vec<u8>, field: u32, value: &str) {
    write_key(out, field, 2);
    write_varint(out, value.len() as u64);
    out.extend_from_slice(value.as_bytes());
}

fn write_varint_field(out: &mut Vec<u8>, field: u32, value: u64) {
    write_key(out, field, 0);
    write_varint(out, value);
}

fn write_key(out: &mut Vec<u8>, field: u32, wire: u32) {
    write_varint(out, u64::from((field << 3) | wire));
}

fn write_varint(out: &mut Vec<u8>, mut value: u64) {
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
}

fn read_varint(input: &[u8]) -> Result<(u64, &[u8]), ZkfcError> {
    let mut value = 0u64;
    let mut shift = 0;
    for (index, byte) in input.iter().enumerate() {
        if shift >= 64 {
            return Err(ZkfcError::msg("protobuf varint is too long"));
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok((value, &input[index + 1..]));
        }
        shift += 7;
    }
    Err(ZkfcError::msg("truncated ActiveNodeInfo"))
}

fn read_bytes(input: &[u8]) -> Result<(Vec<u8>, &[u8]), ZkfcError> {
    let (len, rest) = read_varint(input)?;
    let len = usize::try_from(len).map_err(|_| ZkfcError::msg("truncated ActiveNodeInfo"))?;
    if rest.len() < len {
        return Err(ZkfcError::msg("truncated ActiveNodeInfo"));
    }
    Ok((rest[..len].to_vec(), &rest[len..]))
}

fn read_string(input: &[u8]) -> Result<(String, &[u8]), ZkfcError> {
    let (bytes, rest) = read_bytes(input)?;
    let text = String::from_utf8(bytes)
        .map_err(|_| ZkfcError::msg("ActiveNodeInfo string is not utf-8"))?;
    Ok((text, rest))
}

fn skip(input: &[u8], len: usize) -> Result<&[u8], ZkfcError> {
    if input.len() < len {
        return Err(ZkfcError::msg("truncated ActiveNodeInfo"));
    }
    Ok(&input[len..])
}

fn i32_from_varint(value: u64) -> Result<i32, ZkfcError> {
    i32::try_from(value).map_err(|_| ZkfcError::msg("ActiveNodeInfo integer does not fit"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_the_3_5_0_field_numbers() {
        let info = ActiveNodeInfo::try_new("chip-hdfs", "nn1", "chip001", 8020, 8019).unwrap();
        let bytes = info.encode();
        let mut expected = Vec::new();
        expected.extend_from_slice(&[0x0a, 0x09]);
        expected.extend_from_slice(b"chip-hdfs");
        expected.extend_from_slice(&[0x12, 0x03]);
        expected.extend_from_slice(b"nn1");
        expected.extend_from_slice(&[0x1a, 0x07]);
        expected.extend_from_slice(b"chip001");
        // 8020 and 8019 as protobuf int32 varints.
        expected.extend_from_slice(&[0x20, 0xd4, 0x3e, 0x28, 0xd3, 0x3e]);
        assert_eq!(bytes, expected);
        assert_eq!(ActiveNodeInfo::decode(&bytes).unwrap(), info);
    }

    #[test]
    fn rejects_a_record_java_could_not_use() {
        assert!(ActiveNodeInfo::decode(&[]).is_err());
        assert!(ActiveNodeInfo::try_new("ns", "nn1", "host", 0, 8019).is_err());
        let info = ActiveNodeInfo::try_new("ns", "nn1", "host", 8020, 8019).unwrap();
        let mut bytes = info.encode();
        bytes.pop();
        assert!(ActiveNodeInfo::decode(&bytes).is_err());
    }

    #[test]
    fn znode_names_match_java() {
        assert_eq!(
            working_dir("/hadoop-ha/", "chip-hdfs"),
            "/hadoop-ha/chip-hdfs"
        );
        assert_eq!(
            lock_path("/hadoop-ha/chip-hdfs"),
            "/hadoop-ha/chip-hdfs/ActiveStandbyElectorLock"
        );
        assert_eq!(
            breadcrumb_path("/hadoop-ha/chip-hdfs"),
            "/hadoop-ha/chip-hdfs/ActiveBreadCrumb"
        );
    }
}
