//! Chunk checksums used when verifying a short-circuit meta FD, and MD5 for
//! `hdfs dfs -checksum`.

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChecksumKind {
    Crc32,
    Crc32c,
    Null,
}

impl ChecksumKind {
    pub const fn width(self) -> usize {
        match self {
            Self::Crc32 | Self::Crc32c => 4,
            Self::Null => 0,
        }
    }

    pub fn of_chunk(self, chunk: &[u8]) -> u32 {
        match self {
            Self::Crc32 => crc32fast::hash(chunk),
            Self::Crc32c => crc32c::crc32c(chunk),
            Self::Null => 0,
        }
    }

    pub fn from_java_id(id: u8) -> Self {
        match id {
            1 => Self::Crc32,
            2 => Self::Crc32c,
            _ => Self::Null,
        }
    }

    pub fn from_name(name: &str) -> Self {
        match name.trim().to_ascii_uppercase().as_str() {
            "CRC32" => Self::Crc32,
            "CRC32C" => Self::Crc32c,
            _ => Self::Null,
        }
    }
}

/// Parsed replica metadata from a Java `.meta` file or a native `.chk` sidecar.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaMeta {
    pub kind: ChecksumKind,
    pub bytes_per_checksum: u32,
    pub crcs: Vec<u8>,
    pub generation: Option<u64>,
    pub length: Option<u64>,
}

const META_HEADER_LEN: usize = 7;

pub fn parse_meta(bytes: &[u8]) -> Result<ReplicaMeta, String> {
    if bytes.len() >= META_HEADER_LEN && bytes[0] == 0 && bytes[1] == 1 {
        let kind = ChecksumKind::from_java_id(bytes[2]);
        let bytes_per_checksum = u32::from_be_bytes([bytes[3], bytes[4], bytes[5], bytes[6]]);
        return Ok(ReplicaMeta {
            kind,
            bytes_per_checksum: bytes_per_checksum.max(1),
            crcs: bytes[META_HEADER_LEN..].to_vec(),
            generation: None,
            length: None,
        });
    }
    parse_native_sidecar(bytes)
}

fn parse_native_sidecar(bytes: &[u8]) -> Result<ReplicaMeta, String> {
    let text = std::str::from_utf8(bytes).map_err(|err| err.to_string())?;
    let mut generation = None;
    let mut kind = ChecksumKind::Crc32c;
    let mut bpc = 512u32;
    let mut len = None;
    let mut crcs = Vec::new();
    for line in text.lines() {
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        match key {
            "gen" => generation = value.parse().ok(),
            "checksum" => kind = ChecksumKind::from_name(value),
            "bpc" => bpc = value.parse().unwrap_or(512),
            "len" => len = value.parse().ok(),
            "crcs" => crcs = decode_hex(value)?,
            _ => {}
        }
    }
    Ok(ReplicaMeta {
        kind,
        bytes_per_checksum: bpc.max(1),
        crcs,
        generation,
        length: len,
    })
}

fn decode_hex(text: &str) -> Result<Vec<u8>, String> {
    if !text.len().is_multiple_of(2) {
        return Err("checksum hex is truncated".into());
    }
    let mut out = Vec::with_capacity(text.len() / 2);
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let hi = hex_nibble(bytes[i])?;
        let lo = hex_nibble(bytes[i + 1])?;
        out.push((hi << 4) | lo);
        i += 2;
    }
    Ok(out)
}

fn hex_nibble(byte: u8) -> Result<u8, String> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err("checksum hex is invalid".into()),
    }
}

/// Verify `data` against stored chunk checksums. `offset` is the block offset
/// of `data[0]` and must sit on a chunk boundary. Full chunks are hashed as
/// stored; a trailing partial chunk is accepted only when it reaches
/// `block_len`, matching Hadoop `DataChecksum.verifyChunkedSums`.
pub fn verify_range(
    meta: &ReplicaMeta,
    data: &[u8],
    offset: u64,
    block_len: u64,
) -> Result<(), String> {
    if meta.kind == ChecksumKind::Null || data.is_empty() {
        return Ok(());
    }
    let chunk = u64::from(meta.bytes_per_checksum.max(1));
    if !offset.is_multiple_of(chunk) {
        return Err(format!(
            "checksum window at offset {offset} is not aligned to {chunk}-byte chunks"
        ));
    }
    let width = meta.kind.width();
    let mut at = 0usize;
    while at < data.len() {
        let abs = offset.saturating_add(at as u64);
        let chunk_index = abs / chunk;
        let remaining = data.len() - at;
        let chunk_bytes = usize::try_from(chunk).unwrap_or(usize::MAX);
        let take = remaining.min(chunk_bytes);
        if take == 0 {
            break;
        }
        let window_end = abs.saturating_add(take as u64);
        if take < chunk_bytes && window_end != block_len {
            return Err(format!(
                "checksum chunk at offset {abs} is partial before end of block"
            ));
        }
        let start = usize::try_from(chunk_index.saturating_mul(width as u64)).unwrap_or(usize::MAX);
        let end = start.saturating_add(width);
        let Some(stored) = meta.crcs.get(start..end) else {
            return Err("meta checksums are shorter than the requested range".into());
        };
        let expect = u32::from_be_bytes(stored.try_into().unwrap_or([0; 4]));
        let actual = meta.kind.of_chunk(&data[at..at + take]);
        if actual != expect {
            return Err(format!("checksum mismatch at offset {abs}"));
        }
        at = at.saturating_add(take);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn crc32c_meta(bytes: &[u8], bpc: u32) -> ReplicaMeta {
        let mut crcs = Vec::new();
        let chunk = bpc as usize;
        let mut at = 0usize;
        while at < bytes.len() {
            let take = (bytes.len() - at).min(chunk);
            crcs.extend_from_slice(&crc32c::crc32c(&bytes[at..at + take]).to_be_bytes());
            at += take;
        }
        ReplicaMeta {
            kind: ChecksumKind::Crc32c,
            bytes_per_checksum: bpc,
            crcs,
            generation: None,
            length: Some(bytes.len() as u64),
        }
    }

    #[test]
    fn verify_range_accepts_full_chunks_and_a_final_partial_chunk() {
        let bytes: Vec<u8> = (0..1500).map(|i| (i % 251) as u8).collect();
        let meta = crc32c_meta(&bytes, 512);
        verify_range(&meta, &bytes, 0, bytes.len() as u64).unwrap();
        verify_range(&meta, &bytes[512..1500], 512, bytes.len() as u64).unwrap();
        verify_range(&meta, &bytes[1024..1500], 1024, bytes.len() as u64).unwrap();
    }

    #[test]
    fn verify_range_rejects_a_partial_chunk_before_eof() {
        let bytes: Vec<u8> = (0..1500).map(|i| (i % 251) as u8).collect();
        let meta = crc32c_meta(&bytes, 512);
        let err = verify_range(&meta, &bytes[0..100], 0, bytes.len() as u64).unwrap_err();
        assert!(err.contains("partial"), "{err}");
        let err = verify_range(&meta, &bytes[100..150], 100, bytes.len() as u64).unwrap_err();
        assert!(err.contains("not aligned"), "{err}");
    }
}
