//! Chunk checksums for `DataTransferProtocol` packets.
//!
//! Hadoop writes each chunk's checksum as a big-endian `i32`. CRC32 is
//! ISO-HDLC. CRC32C is Castagnoli, which is `dfs.checksum.type`'s default.
//! Both are pure software so the armv7 build does not need a CRC instruction.

use hdfs_proto::HdfsError;

/// Checksum of one packet's payload chunks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChecksumKind {
    Crc32,
    Crc32c,
    Null,
}

impl ChecksumKind {
    pub fn parse(name: &str) -> Result<Self, HdfsError> {
        match name.trim().to_ascii_uppercase().as_str() {
            "CRC32" => Ok(Self::Crc32),
            "CRC32C" => Ok(Self::Crc32c),
            "NULL" => Ok(Self::Null),
            other => Err(HdfsError::Protocol(format!(
                "unsupported checksum type {other}"
            ))),
        }
    }

    pub const fn width(self) -> usize {
        match self {
            Self::Crc32 | Self::Crc32c => 4,
            Self::Null => 0,
        }
    }

    pub fn of_chunk(self, chunk: &[u8]) -> u32 {
        match self {
            Self::Crc32 => crc(&CRC32_TABLE, chunk),
            Self::Crc32c => crc(&CRC32C_TABLE, chunk),
            Self::Null => 0,
        }
    }
}

const CRC32_POLY: u32 = 0xEDB8_8320;
const CRC32C_POLY: u32 = 0x82F6_3B78;

const CRC32_TABLE: [u32; 256] = crc_table(CRC32_POLY);
const CRC32C_TABLE: [u32; 256] = crc_table(CRC32C_POLY);

const fn crc_table(poly: u32) -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut index = 0;
    while index < 256 {
        let mut value = index as u32;
        let mut bit = 0;
        while bit < 8 {
            if value & 1 == 1 {
                value = (value >> 1) ^ poly;
            } else {
                value >>= 1;
            }
            bit += 1;
        }
        table[index] = value;
        index += 1;
    }
    table
}

fn crc(table: &[u32; 256], data: &[u8]) -> u32 {
    let mut sum = 0xffff_ffff;
    for byte in data {
        let index = ((sum ^ u32::from(*byte)) & 0xff) as usize;
        sum = table[index] ^ (sum >> 8);
    }
    !sum
}

/// Checksums for `data`, one big-endian word per chunk. The last chunk may be short.
///
/// `bytes_per_checksum` is the Hadoop chunk size (`dfs.bytes-per-checksum`,
/// default 512). An empty payload has no checksum bytes, matching the empty
/// last packet of a block.
pub fn checksum_bytes(kind: ChecksumKind, bytes_per_checksum: u32, data: &[u8]) -> Vec<u8> {
    if kind == ChecksumKind::Null || data.is_empty() {
        return Vec::new();
    }
    let chunk = usize::try_from(bytes_per_checksum)
        .unwrap_or(usize::MAX)
        .max(1);
    let mut out = Vec::with_capacity(data.len().div_ceil(chunk) * 4);
    let mut offset = 0;
    while offset < data.len() {
        let end = (offset + chunk).min(data.len());
        out.extend_from_slice(&kind.of_chunk(&data[offset..end]).to_be_bytes());
        offset = end;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_vectors() {
        let data = b"123456789";
        assert_eq!(ChecksumKind::Crc32.of_chunk(data), 0xCBF4_3926);
        assert_eq!(ChecksumKind::Crc32c.of_chunk(data), 0xE306_9283);
        assert_eq!(ChecksumKind::Null.of_chunk(data), 0);
    }

    #[test]
    fn chunks_and_a_short_tail() {
        let bytes = checksum_bytes(ChecksumKind::Crc32c, 4, b"123456789");
        assert_eq!(bytes.len(), 12);
        assert_eq!(
            &bytes[0..4],
            &ChecksumKind::Crc32c.of_chunk(b"1234").to_be_bytes()
        );
        assert_eq!(
            &bytes[4..8],
            &ChecksumKind::Crc32c.of_chunk(b"5678").to_be_bytes()
        );
        assert_eq!(
            &bytes[8..12],
            &ChecksumKind::Crc32c.of_chunk(b"9").to_be_bytes()
        );
        assert!(checksum_bytes(ChecksumKind::Crc32c, 512, b"").is_empty());
        assert!(checksum_bytes(ChecksumKind::Null, 512, b"123456789").is_empty());
    }
}
