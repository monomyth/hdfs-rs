//! Hadoop edit-log body encoding.
//!
//! Paths use `DeprecatedUTF8` (a big-endian unsigned short length and modified
//! UTF-8). `PermissionStatus` uses `Text.writeString` (a Hadoop vint length).
//! Longs, ints, and shorts are big-endian. Compact block arrays are
//! `FSImageSerialization.writeCompactBlockArray`.

use hdfs_proto::HdfsError;

use crate::namespace::{AclRecord, BlockMeta, XAttrRecord};

const MAX_TEXT: usize = 8 * 1024;
const MAX_BLOCKS: usize = 1_048_576;

pub(crate) struct Cursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    pub(crate) fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    pub(crate) fn finish(self) -> Result<(), HdfsError> {
        self.ensure_finished()
    }

    pub(crate) fn ensure_finished(&self) -> Result<(), HdfsError> {
        if self.pos == self.data.len() {
            Ok(())
        } else {
            Err(HdfsError::Protocol(format!(
                "edit body has {} trailing bytes",
                self.data.len() - self.pos
            )))
        }
    }

    fn rest(&self) -> usize {
        self.data.len().saturating_sub(self.pos)
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], HdfsError> {
        if len > self.rest() {
            return Err(HdfsError::Protocol("edit body ended early".into()));
        }
        let start = self.pos;
        self.pos += len;
        Ok(&self.data[start..self.pos])
    }

    pub(crate) fn u8(&mut self) -> Result<u8, HdfsError> {
        Ok(self.take(1)?[0])
    }

    pub(crate) fn u16(&mut self) -> Result<u16, HdfsError> {
        let bytes = self.take(2)?;
        Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
    }

    pub(crate) fn u32(&mut self) -> Result<u32, HdfsError> {
        let bytes = self.take(4)?;
        Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    pub(crate) fn u64(&mut self) -> Result<u64, HdfsError> {
        let bytes = self.take(8)?;
        let mut raw = [0u8; 8];
        raw.copy_from_slice(bytes);
        Ok(u64::from_be_bytes(raw))
    }

    pub(crate) fn bool(&mut self) -> Result<bool, HdfsError> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(HdfsError::Protocol(format!("edit boolean is {other}"))),
        }
    }

    /// `org.apache.hadoop.io.UTF8`, the path encoding in `FSImageSerialization`.
    pub(crate) fn utf8(&mut self) -> Result<String, HdfsError> {
        let len = usize::from(self.u16()?);
        if len > MAX_TEXT {
            return Err(HdfsError::Protocol(format!("edit string is {len} bytes")));
        }
        decode_modified_utf8(self.take(len)?)
    }

    /// `org.apache.hadoop.io.Text.writeString`.
    pub(crate) fn text(&mut self) -> Result<String, HdfsError> {
        let len = self.vint()?;
        if len < 0 {
            return Err(HdfsError::Protocol("edit text length is negative".into()));
        }
        let len = usize::try_from(len)
            .map_err(|_| HdfsError::Protocol("edit text length does not fit".into()))?;
        if len > MAX_TEXT {
            return Err(HdfsError::Protocol(format!("edit text is {len} bytes")));
        }
        decode_modified_utf8(self.take(len)?)
    }

    pub(crate) fn vint(&mut self) -> Result<i64, HdfsError> {
        let first = self.u8()? as i8;
        let len = vint_size(first);
        if len == 1 {
            return Ok(i64::from(first));
        }
        let mut value = 0i64;
        for _ in 0..(len - 1) {
            let byte = i64::from(self.u8()?);
            value = value
                .checked_shl(8)
                .ok_or_else(|| HdfsError::Protocol("edit vint overflows".into()))?;
            value |= byte;
        }
        if is_negative_vint(first) {
            Ok(!value)
        } else {
            Ok(value)
        }
    }

    pub(crate) fn permission(&mut self) -> Result<(String, String, u16), HdfsError> {
        let user = self.text()?;
        let group = self.text()?;
        let mode = self.u16()?;
        Ok((user, group, mode))
    }

    /// `FSEditLogOp.AclEditLogUtil.read`
    pub(crate) fn acl_entries(&mut self) -> Result<Vec<AclRecord>, HdfsError> {
        let count = self.u32()? as usize;
        if count > 1024 {
            return Err(HdfsError::Protocol(format!(
                "edit carries {count} ACL entries, exceeding limit"
            )));
        }
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            let bits = self.u8()?;
            let perm = bits & 7;
            let kind = (bits >> 3) & 3;
            let scope = (bits >> 5) & 1;
            let has_name = ((bits >> 6) & 1) == 1;
            let name = if has_name {
                self.utf8()?
            } else {
                String::new()
            };
            out.push(AclRecord {
                scope,
                kind,
                perm,
                name,
            });
        }
        Ok(out)
    }

    /// `EditLogProtos.XAttrEditLogProto` (delimited) in `OP_ADD` / `OP_MKDIR`.
    pub(crate) fn xattr_entries(&mut self) -> Result<Vec<XAttrRecord>, HdfsError> {
        let (_src, xattrs, consumed) =
            crate::xattr::decode_xattr_edit_proto(&self.data[self.pos..])?;
        self.pos += consumed;
        Ok(xattrs)
    }

    fn varint32(&mut self) -> Result<u32, HdfsError> {
        let mut value = 0u32;
        let mut shift = 0;
        for _ in 0..5 {
            let byte = self.u8()?;
            value |= u32::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
            shift += 7;
        }
        Err(HdfsError::Protocol(
            "edit protobuf length is corrupt".into(),
        ))
    }

    pub(crate) fn skip_rpc(&mut self) -> Result<(), HdfsError> {
        let _ = self.rpc_ids()?;
        Ok(())
    }

    /// RPC client id bytes and call id that follow many namespace edits.
    pub(crate) fn rpc_ids(&mut self) -> Result<(Vec<u8>, i32), HdfsError> {
        let len = usize::from(self.u16()?);
        if len > 1024 {
            return Err(HdfsError::Protocol(format!(
                "edit rpc client id is {len} bytes"
            )));
        }
        let id = self.take(len)?.to_vec();
        let call = self.u32()? as i32;
        Ok((id, call))
    }

    pub(crate) fn acl_count(&mut self) -> Result<u32, HdfsError> {
        self.u32()
    }

    pub(crate) fn xattr_blob_len(&mut self) -> Result<u32, HdfsError> {
        self.varint32()
    }

    pub(crate) fn take_bytes(&mut self, len: usize) -> Result<&'a [u8], HdfsError> {
        self.take(len)
    }

    pub(crate) fn raw_blocks(&mut self) -> Result<Vec<BlockMeta>, HdfsError> {
        let count = self.u32()?;
        self.collect_blocks(count, true)
    }

    pub(crate) fn compact_blocks(&mut self) -> Result<Vec<BlockMeta>, HdfsError> {
        let count = self.vint()?;
        if count < 0 {
            return Err(HdfsError::Protocol(
                "compact block array length is negative".into(),
            ));
        }
        let count = u32::try_from(count)
            .map_err(|_| HdfsError::Protocol("compact block array length does not fit".into()))?;
        self.collect_blocks(count, false)
    }

    fn collect_blocks(&mut self, count: u32, raw: bool) -> Result<Vec<BlockMeta>, HdfsError> {
        let count = usize::try_from(count).unwrap_or(usize::MAX);
        if count > MAX_BLOCKS || count > self.rest() {
            return Err(HdfsError::Protocol(format!("edit lists {count} blocks")));
        }
        let mut blocks = Vec::with_capacity(count);
        let mut prev_size = 0i64;
        let mut prev_stamp = 0i64;
        for _ in 0..count {
            let id = block_id_long(self.u64()?)?;
            let (num_bytes, gen_stamp) = if raw {
                let num_bytes = non_negative_long(self.u64()?, "block length")?;
                let gen_stamp = non_negative_long(self.u64()?, "generation stamp")?;
                (num_bytes, gen_stamp)
            } else {
                let size = prev_size
                    .checked_add(self.vint()?)
                    .ok_or_else(|| HdfsError::Protocol("block length overflows".into()))?;
                let stamp = prev_stamp
                    .checked_add(self.vint()?)
                    .ok_or_else(|| HdfsError::Protocol("generation stamp overflows".into()))?;
                if size < 0 || stamp < 0 {
                    return Err(HdfsError::Protocol(
                        "compact block length or stamp is negative".into(),
                    ));
                }
                prev_size = size;
                prev_stamp = stamp;
                (size as u64, stamp as u64)
            };
            blocks.push(BlockMeta {
                id,
                num_bytes,
                gen_stamp,
            });
        }
        Ok(blocks)
    }
}

pub(crate) fn block_id_long(raw: u64) -> Result<u64, HdfsError> {
    if raw == 0 {
        Err(HdfsError::Protocol("block id 0 is invalid".into()))
    } else {
        Ok(raw)
    }
}

pub(crate) fn positive_long(raw: u64, what: &str) -> Result<u64, HdfsError> {
    if raw == 0 || raw > i64::MAX as u64 {
        Err(HdfsError::Protocol(format!(
            "{what} {raw} is outside Java's positive long range"
        )))
    } else {
        Ok(raw)
    }
}

pub(crate) fn non_negative_long(raw: u64, what: &str) -> Result<u64, HdfsError> {
    if raw > i64::MAX as u64 {
        Err(HdfsError::Protocol(format!("{what} {raw} is negative")))
    } else {
        Ok(raw)
    }
}

fn vint_size(value: i8) -> usize {
    if value >= -112 {
        1
    } else if value < -120 {
        (-119 - i32::from(value)) as usize
    } else {
        (-111 - i32::from(value)) as usize
    }
}

fn is_negative_vint(value: i8) -> bool {
    value < -120 || (-112..0).contains(&value)
}

fn decode_modified_utf8(bytes: &[u8]) -> Result<String, HdfsError> {
    // BMP characters other than U+0000 match UTF-8. Reject a 0x00 byte and
    // the two-byte encoding of U+0000 so a name cannot hide a terminator.
    if bytes.contains(&0) || bytes.windows(2).any(|pair| pair == [0xc0, 0x80]) {
        return Err(HdfsError::Protocol(
            "edit string uses Java's modified UTF-8 null".into(),
        ));
    }
    String::from_utf8(bytes.to_vec())
        .map_err(|_| HdfsError::Protocol("edit string is not UTF-8".into()))
}

#[allow(dead_code)]
pub(crate) struct Writer {
    buf: Vec<u8>,
}

#[allow(dead_code)]
impl Writer {
    pub(crate) fn new() -> Self {
        Self { buf: Vec::new() }
    }

    pub(crate) fn finish(self) -> Vec<u8> {
        self.buf
    }

    pub(crate) fn u8(&mut self, value: u8) {
        self.buf.push(value);
    }

    pub(crate) fn u16(&mut self, value: u16) {
        self.buf.extend_from_slice(&value.to_be_bytes());
    }

    pub(crate) fn u32(&mut self, value: u32) {
        self.buf.extend_from_slice(&value.to_be_bytes());
    }

    pub(crate) fn u64(&mut self, value: u64) {
        self.buf.extend_from_slice(&value.to_be_bytes());
    }

    pub(crate) fn utf8(&mut self, value: &str) {
        let bytes = value.as_bytes();
        self.u16(u16::try_from(bytes.len()).unwrap_or(u16::MAX));
        self.buf.extend_from_slice(bytes);
    }

    pub(crate) fn text(&mut self, value: &str) {
        let bytes = value.as_bytes();
        self.buf.push(u8::try_from(bytes.len()).unwrap_or(u8::MAX));
        self.buf.extend_from_slice(bytes);
    }

    pub(crate) fn bool(&mut self, value: bool) {
        self.u8(u8::from(value));
    }

    pub(crate) fn raw_blocks(&mut self, blocks: &[BlockMeta]) {
        self.u32(u32::try_from(blocks.len()).unwrap_or(u32::MAX));
        for block in blocks {
            self.u64(block.id);
            self.u64(block.num_bytes);
            self.u64(block.gen_stamp);
        }
    }

    pub(crate) fn permission(&mut self, user: &str, group: &str, mode: u16) {
        self.text(user);
        self.text(group);
        self.u16(mode);
    }

    pub(crate) fn empty_acl_and_xattr(&mut self) {
        self.u32(0);
        self.u8(0);
    }

    pub(crate) fn skip_rpc_empty(&mut self) {
        // Hadoop 3.5.0 writes `RpcConstants.DUMMY_CLIENT_ID` and
        // `RpcConstants.INVALID_CALL_ID` (-2) when the edit has no RPC ids.
        self.u16(0);
        self.buf.extend_from_slice(&(-2i32).to_be_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vint_matches_hadoop_writable_utils() {
        let mut cursor = Cursor::new(&[0x05]);
        assert_eq!(cursor.vint().unwrap(), 5);
        let mut cursor = Cursor::new(&[0xff]);
        assert_eq!(cursor.vint().unwrap(), -1);
        // 128 is written as length byte -111-2 = -113 (0x8f) and payload 0x80.
        let mut cursor = Cursor::new(&[0x8f, 0x80]);
        assert_eq!(cursor.vint().unwrap(), 128);
    }

    #[test]
    fn a_long_block_length_stays_a_u64() {
        let block = BlockMeta {
            id: 1,
            num_bytes: 5_000_000_000,
            gen_stamp: 1001,
        };
        let mut writer = Writer::new();
        writer.raw_blocks(std::slice::from_ref(&block));
        let body = writer.finish();
        let mut cursor = Cursor::new(&body);
        let parsed = cursor.raw_blocks().unwrap();
        cursor.finish().unwrap();
        assert_eq!(parsed, vec![block]);
    }
}
