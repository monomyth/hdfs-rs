//! Chunk checksums used when verifying a short-circuit meta FD, and MD5 for
//! `hdfs dfs -checksum`.

/// MD5 of the input.
#[must_use]
pub fn md5(data: &[u8]) -> [u8; 16] {
    hdfs_proto::file_checksum::md5(data)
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
