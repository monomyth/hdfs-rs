//! Hadoop 3.5.0 file checksums shared by the CLI, WebHDFS and HttpFS.
//! Port of org.apache.hadoop.hdfs.FileChecksumHelper.

use crate::vendor::hadoop::hdfs::{
    ErasureCodingPolicyProto, LocatedBlockProto, LocatedBlocksProto,
};
use crate::HdfsError;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ChecksumCombineMode {
    #[default]
    Md5Md5Crc,
    CompositeCrc,
}

impl ChecksumCombineMode {
    /// DfsClientConf.getChecksumCombineModeFromConf: an unknown value falls back to the default.
    pub fn from_config(value: Option<&str>) -> Self {
        match value {
            Some("COMPOSITE_CRC") => Self::CompositeCrc,
            _ => Self::Md5Md5Crc,
        }
    }

    pub fn wire_type(self) -> i32 {
        match self {
            Self::Md5Md5Crc => 1,
            Self::CompositeCrc => 2,
        }
    }
}

pub fn crc_type_name(kind: i32) -> &'static str {
    match kind {
        1 => "CRC32",
        2 => "CRC32C",
        4 => "MIXED",
        _ => "NULL",
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockDigest {
    pub bytes_per_crc: u32,
    pub crc_per_block: u64,
    pub digest: Vec<u8>,
    pub crc_type: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ComputedFileChecksum {
    pub algorithm: String,
    pub bytes: Vec<u8>,
}

fn protocol(message: impl Into<String>) -> HdfsError {
    HdfsError::Protocol(message.into())
}

/// FileChecksum.getLength(): logical length, excluding serialization padding.
pub fn logical_length(bytes: &[u8]) -> usize {
    if bytes.len() == 32 {
        28
    } else {
        bytes.len()
    }
}

/// DataOutputBuffer wraps a default ByteArrayOutputStream: 32 bytes, doubled.
pub fn padded_buffer(data: &[u8]) -> Vec<u8> {
    let mut capacity = 32usize;
    while capacity < data.len() {
        capacity *= 2;
    }
    let mut out = data.to_vec();
    out.resize(capacity, 0);
    out
}

fn md5_result(
    bytes_per_crc: u32,
    crc_per_block: u64,
    data: &[u8],
    kind: &str,
) -> Result<ComputedFileChecksum, HdfsError> {
    if kind != "CRC32" && kind != "CRC32C" {
        return Err(protocol(format!(
            "no file checksum is available for checksum type {kind}"
        )));
    }
    let mut bytes = Vec::with_capacity(32);
    bytes.extend_from_slice(&(bytes_per_crc as i32).to_be_bytes());
    bytes.extend_from_slice(&crc_per_block.to_be_bytes());
    bytes.extend_from_slice(&md5(&padded_buffer(data)));
    // MD5MD5CRC32FileChecksum.getBytes uses WritableUtils.toByteArray,
    // which also returns the entire DataOutputBuffer backing array.
    bytes.resize(32, 0);
    Ok(ComputedFileChecksum {
        algorithm: format!(
            "MD5-of-{crc_per_block}MD5-of-{}{kind}",
            bytes_per_crc as i32
        ),
        bytes,
    })
}

/// Combine two CRCs where the second covers `length` bytes.
pub fn crc_combine(kind: &str, first: u32, second: u32, length: u64) -> Result<u32, HdfsError> {
    let poly = match kind {
        "CRC32" => 0xedb8_8320u32,
        "CRC32C" => 0x82f6_3b78u32,
        _ => return Err(protocol(format!("Unexpected type: {kind}"))),
    };
    if first == 0 {
        return Ok(second);
    }
    fn apply(matrix: &[u32; 32], mut value: u32) -> u32 {
        let mut out = 0;
        let mut i = 0;
        while value != 0 {
            if value & 1 != 0 {
                out ^= matrix[i];
            }
            value >>= 1;
            i += 1;
        }
        out
    }
    let mut operator = [0u32; 32];
    for (i, entry) in operator.iter_mut().enumerate() {
        let mut x = 1u32 << i;
        for _ in 0..8 {
            x = if x & 1 != 0 { (x >> 1) ^ poly } else { x >> 1 };
        }
        *entry = x;
    }
    let mut value = first;
    let mut len = length;
    while len > 0 {
        if len & 1 != 0 {
            value = apply(&operator, value);
        }
        len >>= 1;
        if len > 0 {
            let previous = operator;
            for (i, entry) in operator.iter_mut().enumerate() {
                *entry = apply(&previous, previous[i]);
            }
        }
    }
    Ok(value ^ second)
}

pub fn read_crc(data: &[u8], index: usize) -> Result<u32, HdfsError> {
    let start = index
        .checked_mul(4)
        .ok_or_else(|| protocol("composite CRC offset overflow"))?;
    let end = start
        .checked_add(4)
        .ok_or_else(|| protocol("composite CRC offset overflow"))?;
    let bytes = data
        .get(start..end)
        .ok_or_else(|| protocol("composite CRC response is too short"))?;
    Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

pub fn compute_file_checksum(
    path: &str,
    locations: Option<&LocatedBlocksProto>,
    mode: ChecksumCombineMode,
    mut fetch: impl FnMut(
        &LocatedBlockProto,
        u64,
        Option<&ErasureCodingPolicyProto>,
        ChecksumCombineMode,
    ) -> Result<BlockDigest, HdfsError>,
) -> Result<ComputedFileChecksum, HdfsError> {
    let Some(locations) = locations.filter(|l| !l.blocks.is_empty()) else {
        // Same empty-file checksum in both combine modes.
        return md5_result(0, 0, &[0u8; 32], "CRC32");
    };
    if locations.under_construction {
        return Err(protocol(format!(
            "Fail to get checksum, since file {path} is under construction."
        )));
    }
    let length = i64::MAX as u64;
    let mut remaining = length;
    if path.contains(".snapshot/") {
        remaining = remaining.min(locations.file_length);
    }
    let ec = locations.ec_policy.as_ref();
    let mut combined = Vec::new();
    let mut bytes_per_crc = 0u32;
    let mut crc_per_block = 0u64;
    let mut crc_type = String::new();
    for (index, block) in locations.blocks.iter().enumerate() {
        let block_len = block.b.num_bytes.unwrap_or(0);
        let requested = block_len.min(remaining);
        remaining -= requested;
        let digest = fetch(block, requested, ec, mode)?;
        if index == 0 {
            bytes_per_crc = digest.bytes_per_crc;
            crc_type = digest.crc_type.clone();
            if locations.blocks.len() > 1 {
                crc_per_block = digest.crc_per_block;
            }
        } else {
            if digest.bytes_per_crc != bytes_per_crc && mode != ChecksumCombineMode::CompositeCrc {
                return Err(protocol(format!(
                    "Byte-per-checksum not matched: bpc={} but bytesPerCRC={bytes_per_crc}",
                    digest.bytes_per_crc as i32
                )));
            }
            if crc_type != "MIXED" && crc_type != digest.crc_type {
                if mode == ChecksumCombineMode::CompositeCrc {
                    return Err(protocol(
                        "DataChecksum.Type.MIXED is not supported for COMPOSITE_CRC",
                    ));
                }
                crc_type = "MIXED".into();
            }
        }
        match mode {
            ChecksumCombineMode::Md5Md5Crc => {
                if digest.digest.len() != 16 {
                    return Err(protocol(format!("Wrong length: {}", digest.digest.len())));
                }
            }
            ChecksumCombineMode::CompositeCrc => {
                if digest.digest.len() != 4 {
                    return Err(protocol("composite block CRC must contain 4 bytes"));
                }
            }
        }
        combined.extend_from_slice(&digest.digest);
    }

    match mode {
        ChecksumCombineMode::Md5Md5Crc => {
            md5_result(bytes_per_crc, crc_per_block, &combined, &crc_type)
        }
        ChecksumCombineMode::CompositeCrc => {
            let padded = padded_buffer(&combined);
            let mut crc = 0u32;
            let mut sum = 0u64;
            let last = locations.blocks.len() - 1;
            for (i, block) in locations.blocks.iter().enumerate() {
                let block_len = block.b.num_bytes.unwrap_or(0);
                let len = if i == last {
                    length.saturating_sub(sum).min(block_len)
                } else {
                    sum = sum.saturating_add(block_len);
                    block_len
                };
                crc = crc_combine(&crc_type, crc, read_crc(&padded, i)?, len)?;
            }
            Ok(ComputedFileChecksum {
                algorithm: format!("COMPOSITE-{crc_type}"),
                bytes: crc.to_be_bytes().to_vec(),
            })
        }
    }
}

/// StripedBlockUtil.getInternalBlockLength.
pub fn internal_block_length(data_size: u64, cell_size: u64, data_units: u64, index: u64) -> u64 {
    let stripe = cell_size * data_units;
    let last = data_size % stripe;
    let stripes = data_size / stripe;
    if last == 0 {
        return data_size / data_units;
    }
    let tail = if index < data_units {
        last.saturating_sub(index * cell_size).min(cell_size)
    } else {
        last.min(cell_size)
    };
    stripes * cell_size + tail
}

/// MD5 of `data`. Hadoop's `MD5CRC` block checksum is this digest of the
/// big-endian chunk CRCs.
#[must_use]
pub fn md5(data: &[u8]) -> [u8; 16] {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76a_a478,
        0xe8c7_b756,
        0x2420_70db,
        0xc1bd_ceee,
        0xf57c_0faf,
        0x4787_c62a,
        0xa830_4613,
        0xfd46_9501,
        0x6980_98d8,
        0x8b44_f7af,
        0xffff_5bb1,
        0x895c_d7be,
        0x6b90_1122,
        0xfd98_7193,
        0xa679_438e,
        0x49b4_0821,
        0xf61e_2562,
        0xc040_b340,
        0x265e_5a51,
        0xe9b6_c7aa,
        0xd62f_105d,
        0x0244_1453,
        0xd8a1_e681,
        0xe7d3_fbc8,
        0x21e1_cde6,
        0xc337_07d6,
        0xf4d5_0d87,
        0x455a_14ed,
        0xa9e3_e905,
        0xfcef_a3f8,
        0x676f_02d9,
        0x8d2a_4c8a,
        0xfffa_3942,
        0x8771_f681,
        0x6d9d_6122,
        0xfde5_380c,
        0xa4be_ea44,
        0x4bde_cfa9,
        0xf6bb_4b60,
        0xbebf_bc70,
        0x289b_7ec6,
        0xeaa1_27fa,
        0xd4ef_3085,
        0x0488_1d05,
        0xd9d4_d039,
        0xe6db_99e5,
        0x1fa2_7cf8,
        0xc4ac_5665,
        0xf429_2244,
        0x432a_ff97,
        0xab94_23a7,
        0xfc93_a039,
        0x655b_59c3,
        0x8f0c_cc92,
        0xffef_f47d,
        0x8584_5dd1,
        0x6fa8_7e4f,
        0xfe2c_e6e0,
        0xa301_4314,
        0x4e08_11a1,
        0xf753_7e82,
        0xbd3a_f235,
        0x2ad7_d2bb,
        0xeb86_d391,
    ];
    let mut state = [0x6745_2301_u32, 0xefcd_ab89, 0x98ba_dcfe, 0x1032_5476];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_le_bytes());
    for chunk in padded.as_chunks::<64>().0 {
        let mut words = [0u32; 16];
        for (index, word) in words.iter_mut().enumerate() {
            let start = index * 4;
            *word = u32::from_le_bytes(chunk[start..start + 4].try_into().unwrap());
        }
        let (mut a, mut b, mut c, mut d) = (state[0], state[1], state[2], state[3]);
        for i in 0..64 {
            let (f, g) = match i {
                0..=15 => ((b & c) | (!b & d), i),
                16..=31 => ((d & b) | (!d & c), (5 * i + 1) % 16),
                32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | !d), (7 * i) % 16),
            };
            let next = b.wrapping_add(
                f.wrapping_add(a)
                    .wrapping_add(K[i])
                    .wrapping_add(words[g])
                    .rotate_left(S[i]),
            );
            a = d;
            d = c;
            c = b;
            b = next;
        }
        state[0] = state[0].wrapping_add(a);
        state[1] = state[1].wrapping_add(b);
        state[2] = state[2].wrapping_add(c);
        state[3] = state[3].wrapping_add(d);
    }
    let mut out = [0u8; 16];
    for (index, word) in state.iter().enumerate() {
        out[index * 4..index * 4 + 4].copy_from_slice(&word.to_le_bytes());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vendor::hadoop::common::TokenProto;
    use crate::vendor::hadoop::hdfs::ExtendedBlockProto;

    fn locations(lengths: &[u64]) -> LocatedBlocksProto {
        let mut offset = 0;
        let blocks = lengths
            .iter()
            .enumerate()
            .map(|(i, len)| {
                let b = LocatedBlockProto {
                    b: ExtendedBlockProto {
                        pool_id: "BP".into(),
                        block_id: i as u64 + 1,
                        generation_stamp: 1,
                        num_bytes: Some(*len),
                    },
                    offset,
                    block_token: TokenProto::default(),
                    ..Default::default()
                };
                offset += len;
                b
            })
            .collect();
        LocatedBlocksProto {
            file_length: offset,
            blocks,
            ..Default::default()
        }
    }

    #[test]
    fn empty_file_checksum_is_the_same_in_both_modes() {
        let empty = locations(&[]);
        for mode in [
            ChecksumCombineMode::Md5Md5Crc,
            ChecksumCombineMode::CompositeCrc,
        ] {
            let c =
                compute_file_checksum("/empty", Some(&empty), mode, |_, _, _, _| unreachable!())
                    .unwrap();
            assert_eq!(c.algorithm, "MD5-of-0MD5-of-0CRC32");
            assert_eq!(&c.bytes[..12], &[0; 12]);
            assert_eq!(&c.bytes[12..28], &md5(&[0; 32]));
            assert_eq!(&c.bytes[28..], &[0; 4]);
        }
    }

    #[test]
    fn md5_hashes_the_padded_block_buffer() {
        for count in [1usize, 2, 3, 4, 5, 8, 9] {
            let locs = locations(&vec![512; count]);
            let c = compute_file_checksum(
                "/f",
                Some(&locs),
                ChecksumCombineMode::Md5Md5Crc,
                |block, _, _, _| {
                    Ok(BlockDigest {
                        bytes_per_crc: 512,
                        crc_per_block: 1,
                        digest: vec![block.b.block_id as u8; 16],
                        crc_type: "CRC32C".into(),
                    })
                },
            )
            .unwrap();
            let mut input = Vec::new();
            for i in 0..count {
                input.extend_from_slice(&[i as u8 + 1; 16]);
            }
            input.resize((count * 16).max(32).next_power_of_two(), 0);
            assert_eq!(&c.bytes[12..28], &md5(&input));
            assert_eq!(c.bytes.len(), 32);
            assert_eq!(logical_length(&c.bytes), 28);
            let per = if count > 1 { 1 } else { 0 };
            assert_eq!(c.algorithm, format!("MD5-of-{per}MD5-of-512CRC32C"));
        }
    }

    #[test]
    fn composite_crc_matches_crc_of_concatenated_data() {
        let first = 0x3524_41c2u32; // CRC32("abc")
        let second = 0xcbf4_3926u32; // CRC32("123456789")
        assert_eq!(crc_combine("CRC32", first, second, 9).unwrap(), 0xd7b7_5b0a);
        assert_eq!(
            crc_combine("CRC32C", 0x364b_3fb7, 0xe306_9283, 9).unwrap(),
            0x8c18_be96
        );
        let locs = locations(&[3, 9]);
        let c = compute_file_checksum(
            "/f",
            Some(&locs),
            ChecksumCombineMode::CompositeCrc,
            |block, _, _, _| {
                Ok(BlockDigest {
                    bytes_per_crc: 512,
                    crc_per_block: 1,
                    digest: if block.b.block_id == 1 {
                        first.to_be_bytes().to_vec()
                    } else {
                        second.to_be_bytes().to_vec()
                    },
                    crc_type: "CRC32".into(),
                })
            },
        )
        .unwrap();
        assert_eq!(c.algorithm, "COMPOSITE-CRC32");
        assert_eq!(c.bytes, 0xd7b7_5b0au32.to_be_bytes());
        assert_eq!(crc_combine("CRC32", first, 0, 0).unwrap(), first);
        assert_eq!(crc_combine("CRC32C", first, 0, 0).unwrap(), first);
        assert!(crc_combine("NULL", 1, 1, 1).is_err());
    }

    #[test]
    fn combine_mode_and_striped_lengths() {
        assert_eq!(
            ChecksumCombineMode::from_config(Some("COMPOSITE_CRC")),
            ChecksumCombineMode::CompositeCrc
        );
        assert_eq!(
            ChecksumCombineMode::from_config(Some("composite_crc")),
            ChecksumCombineMode::Md5Md5Crc
        );
        assert_eq!(
            ChecksumCombineMode::from_config(None),
            ChecksumCombineMode::Md5Md5Crc
        );
        assert_eq!(internal_block_length(2500, 1000, 2, 0), 1500);
        assert_eq!(internal_block_length(2500, 1000, 2, 1), 1000);
        assert_eq!(internal_block_length(4000, 1000, 2, 1), 2000);
        assert_eq!(internal_block_length(10, 1000, 2, 1), 0);
    }

    #[test]
    fn under_construction_files_have_no_checksum() {
        let mut locs = locations(&[10]);
        locs.under_construction = true;
        let e = compute_file_checksum(
            "/open",
            Some(&locs),
            ChecksumCombineMode::Md5Md5Crc,
            |_, _, _, _| unreachable!(),
        )
        .unwrap_err();
        assert!(e.to_string().contains("under construction"));
    }
}
