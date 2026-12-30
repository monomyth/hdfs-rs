//! Chunk checksums for `DataTransferProtocol` packets.
//!
//! Hadoop writes each chunk's checksum as a big-endian `i32`. CRC32 is
//! ISO-HDLC. CRC32C is Castagnoli, which is `dfs.checksum.type`'s default.
//! CRC32C uses the `crc32c` crate (SSE4.2/PCLMULQDQ on x86_64, the CRC32
//! instruction on aarch64, software on armv7). CRC32 uses `crc32fast`.

use std::io::Read;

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
            Self::Crc32 => crc32fast::hash(chunk),
            Self::Crc32c => crc32c::crc32c(chunk),
            Self::Null => 0,
        }
    }
}

#[derive(Clone)]
/// Incremental CRC32 or CRC32C, same bytes as [`ChecksumKind::of_chunk`].
pub struct RunningCrc {
    kind: ChecksumKind,
    crc32: crc32fast::Hasher,
    crc32c: u32,
}

impl RunningCrc {
    #[must_use]
    pub fn new(kind: ChecksumKind) -> Option<Self> {
        match kind {
            ChecksumKind::Crc32 | ChecksumKind::Crc32c => Some(Self {
                kind,
                crc32: crc32fast::Hasher::new(),
                crc32c: 0,
            }),
            ChecksumKind::Null => None,
        }
    }

    pub fn update(&mut self, data: &[u8]) {
        match self.kind {
            ChecksumKind::Crc32 => self.crc32.update(data),
            ChecksumKind::Crc32c => self.crc32c = crc32c::crc32c_append(self.crc32c, data),
            ChecksumKind::Null => {}
        }
    }

    #[must_use]
    pub fn finish(self) -> u32 {
        match self.kind {
            ChecksumKind::Crc32 => self.crc32.finalize(),
            ChecksumKind::Crc32c => self.crc32c,
            ChecksumKind::Null => 0,
        }
    }
}

/// MD5 of `data`. Hadoop's `MD5CRC` block checksum is this digest of the
/// big-endian chunk CRCs, not of the block bytes.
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

/// True when `crcs` is exactly the chunk checksums of `data`.
///
/// Hashes each chunk in place. Unlike [`checksum_bytes`], this does not
/// allocate a checksum vector.
#[must_use]
pub fn checksums_match(
    kind: ChecksumKind,
    bytes_per_checksum: u32,
    data: &[u8],
    crcs: &[u8],
) -> bool {
    if kind == ChecksumKind::Null || data.is_empty() {
        return crcs.is_empty();
    }
    let chunk = usize::try_from(bytes_per_checksum)
        .unwrap_or(usize::MAX)
        .max(1);
    let expect = data.len().div_ceil(chunk).saturating_mul(4);
    if crcs.len() != expect {
        return false;
    }
    let mut offset = 0usize;
    let mut crc_at = 0usize;
    while offset < data.len() {
        let end = (offset + chunk).min(data.len());
        let got = kind.of_chunk(&data[offset..end]).to_be_bytes();
        if crcs.get(crc_at..crc_at + 4) != Some(got.as_slice()) {
            return false;
        }
        offset = end;
        crc_at += 4;
    }
    true
}

/// Compare `crcs` with the chunk checksums of `data`.
///
/// A short read is filled before the chunk is hashed, so a checksum covers
/// `bytes_per_checksum` bytes except for the last chunk. `NULL` matches only
/// when `crcs` is empty.
pub fn stored_checksums_match(
    mut data: impl Read,
    kind: ChecksumKind,
    bytes_per_checksum: u32,
    crcs: &[u8],
) -> bool {
    if kind == ChecksumKind::Null {
        return crcs.is_empty();
    }
    let chunk = usize::try_from(bytes_per_checksum)
        .unwrap_or(usize::MAX)
        .max(1);
    let mut buf = vec![0u8; chunk];
    let mut at = 0usize;
    loop {
        let Ok(n) = read_chunk(&mut data, &mut buf) else {
            return false;
        };
        if n == 0 {
            break;
        }
        let got = checksum_bytes(kind, bytes_per_checksum, &buf[..n]);
        let end = at.saturating_add(got.len());
        if crcs.get(at..end) != Some(got.as_slice()) {
            return false;
        }
        at = end;
    }
    at == crcs.len()
}

/// Chunk checksums of `data`, read one chunk at a time.
///
/// The buffer is `bytes_per_checksum` bytes, not the whole replica. The last
/// chunk may be short. `NULL` produces no checksum bytes.
pub fn checksum_reader(
    mut data: impl Read,
    kind: ChecksumKind,
    bytes_per_checksum: u32,
) -> std::io::Result<Vec<u8>> {
    if kind == ChecksumKind::Null {
        return Ok(Vec::new());
    }
    let chunk = usize::try_from(bytes_per_checksum)
        .unwrap_or(usize::MAX)
        .max(1);
    let mut buf = vec![0u8; chunk];
    let mut out = Vec::new();
    loop {
        let n = read_chunk(&mut data, &mut buf)?;
        if n == 0 {
            break;
        }
        out.extend_from_slice(&checksum_bytes(kind, bytes_per_checksum, &buf[..n]));
    }
    Ok(out)
}

/// Checksum bytes a writer keeps in each in-memory buffer before streaming
/// completed checksums to disk. 1 MiB covers a 128 MiB block at 512 bytes.
pub const MAX_WRITE_CHECKSUM_MEMORY: usize = 1024 * 1024;

/// Chunks larger than this are checksummed incrementally instead of keeping
/// the whole unfinished chunk in memory.
const MAX_PARTIAL_CHUNK_BUFFER: u32 = 64 * 1024;

#[derive(Clone)]
struct LargePartial {
    len: usize,
    crc: RunningCrc,
}

/// Running chunk checksums for one replica.
///
/// Completed chunks are stored as big-endian words. A short tail is included
/// when the checksums are snapshotted, and it stays open for more bytes.
#[derive(Clone, Debug)]
pub struct ChunkChecksum {
    kind: ChecksumKind,
    bytes_per_checksum: u32,
    partial: Vec<u8>,
    large_partial: Option<Box<LargePartial>>,
    crcs: Vec<u8>,
    /// Completed checksum bytes already streamed to disk and dropped from memory.
    base: usize,
    /// Bumped on truncation, rewrite, or [`Self::reset`]. Callers that
    /// append from [`Self::completed`] can treat an unchanged epoch as
    /// proof that `completed` only grew.
    reset_epoch: u64,
}

impl ChunkChecksum {
    #[must_use]
    pub fn new(kind: ChecksumKind, bytes_per_checksum: u32) -> Self {
        Self {
            kind,
            bytes_per_checksum: bytes_per_checksum.max(1),
            partial: Vec::new(),
            large_partial: None,
            crcs: Vec::new(),
            base: 0,
            reset_epoch: 0,
        }
    }

    /// Initialize from already-verified full-chunk CRCs and any trailing
    /// partial chunk bytes read from disk.
    #[must_use]
    pub fn from_existing(
        kind: ChecksumKind,
        bytes_per_checksum: u32,
        completed_crcs: Vec<u8>,
        partial_tail: &[u8],
    ) -> Self {
        let mut sums = Self {
            kind,
            bytes_per_checksum: bytes_per_checksum.max(1),
            partial: Vec::new(),
            large_partial: None,
            crcs: if kind == ChecksumKind::Null {
                Vec::new()
            } else {
                completed_crcs
            },
            base: 0,
            reset_epoch: 0,
        };
        if !partial_tail.is_empty() {
            sums.push(partial_tail);
        }
        sums
    }

    /// Reserve space for checksums covering `data_len` bytes.
    pub fn reserve_data_len(&mut self, data_len: u64) {
        if self.kind == ChecksumKind::Null {
            return;
        }
        let chunk = u64::from(self.bytes_per_checksum.max(1));
        let crc_bytes = usize::try_from(data_len.div_ceil(chunk).saturating_mul(4)).unwrap_or(0);
        let crc_bytes = crc_bytes.min(MAX_WRITE_CHECKSUM_MEMORY);
        self.crcs.reserve(crc_bytes.saturating_sub(self.crcs.len()));
        let partial = usize::try_from(chunk).unwrap_or(usize::MAX).min(64 * 1024);
        self.partial
            .reserve(partial.saturating_sub(self.partial.len()));
    }

    /// Byte offset of the first checksum still held in memory.
    #[must_use]
    pub fn base(&self) -> usize {
        self.base
    }

    /// Drop completed checksums after they have been written to disk.
    /// The partial chunk and its checksum state are retained.
    pub fn discard_completed(&mut self) {
        self.base = self.base.saturating_add(self.crcs.len());
        self.crcs.clear();
        if self.crcs.capacity() > MAX_WRITE_CHECKSUM_MEMORY * 2 {
            self.crcs.shrink_to(MAX_WRITE_CHECKSUM_MEMORY);
        }
    }

    /// Epoch of the last truncation, rewrite, or reset.
    #[must_use]
    pub fn reset_epoch(&self) -> u64 {
        self.reset_epoch
    }

    /// Drop every checksum and bump [`Self::reset_epoch`].
    pub fn reset(&mut self) {
        self.partial.clear();
        self.large_partial = None;
        self.crcs.clear();
        self.base = 0;
        self.reset_epoch = self.reset_epoch.saturating_add(1);
    }

    /// Keep only the first `completed_len` checksum bytes and drop the open
    /// tail. A shrink or a dropped tail bumps [`Self::reset_epoch`].
    pub fn truncate_completed(&mut self, completed_len: usize) {
        let keep = completed_len.min(self.crcs.len());
        let keep = keep - (keep % 4);
        if keep < self.crcs.len() || self.has_partial() {
            self.crcs.truncate(keep);
            self.partial.clear();
            self.large_partial = None;
            self.reset_epoch = self.reset_epoch.saturating_add(1);
        }
    }

    fn has_partial(&self) -> bool {
        !self.partial.is_empty() || self.large_partial.as_ref().is_some_and(|p| p.len > 0)
    }

    pub fn push(&mut self, mut data: &[u8]) {
        if self.kind == ChecksumKind::Null || data.is_empty() {
            return;
        }
        if self.bytes_per_checksum > MAX_PARTIAL_CHUNK_BUFFER {
            let chunk = self.bytes_per_checksum as usize;
            let kind = self.kind;
            let state = self.large_partial.get_or_insert_with(|| {
                Box::new(LargePartial {
                    len: 0,
                    crc: RunningCrc::new(kind).expect("CRC checksum"),
                })
            });
            while !data.is_empty() {
                let take = (chunk - state.len).min(data.len());
                state.crc.update(&data[..take]);
                state.len += take;
                data = &data[take..];
                if state.len == chunk {
                    self.crcs
                        .extend_from_slice(&state.crc.clone().finish().to_be_bytes());
                    state.len = 0;
                    state.crc = RunningCrc::new(kind).expect("CRC checksum");
                }
            }
            return;
        }
        let chunk = self.bytes_per_checksum as usize;
        while !data.is_empty() {
            let room = chunk - self.partial.len();
            let take = room.min(data.len());
            self.partial.extend_from_slice(&data[..take]);
            data = &data[take..];
            if self.partial.len() == chunk {
                self.crcs
                    .extend_from_slice(&self.kind.of_chunk(&self.partial).to_be_bytes());
                self.partial.clear();
            }
        }
    }

    /// Append `data` using packet checksums that were already verified.
    ///
    /// Returns `false` when this packet is not chunk-aligned, so the caller
    /// should hash with [`Self::push`]. Full chunks copy the verified CRCs.
    /// A short tail is kept so the next packet can finish that chunk.
    pub fn push_verified(&mut self, data: &[u8], checksums: &[u8]) -> bool {
        if self.kind == ChecksumKind::Null {
            return checksums.is_empty();
        }
        if self.has_partial() || self.bytes_per_checksum > MAX_PARTIAL_CHUNK_BUFFER {
            return false;
        }
        let chunk = self.bytes_per_checksum as usize;
        let expect = if data.is_empty() {
            0
        } else {
            data.len().div_ceil(chunk).saturating_mul(4)
        };
        if checksums.len() != expect {
            return false;
        }
        let mut offset = 0usize;
        let mut crc_at = 0usize;
        while offset < data.len() {
            let end = (offset + chunk).min(data.len());
            let crc = &checksums[crc_at..crc_at + 4];
            if end - offset == chunk {
                self.crcs.extend_from_slice(crc);
            } else {
                self.partial.extend_from_slice(&data[offset..end]);
            }
            offset = end;
            crc_at += 4;
        }
        true
    }

    /// Checksums of every byte pushed so far, including a short final chunk.
    #[must_use]
    pub fn snapshot(&self) -> Vec<u8> {
        if self.kind == ChecksumKind::Null {
            return Vec::new();
        }
        let mut out = self.crcs.clone();
        if let Some(partial) = self.partial_checksum() {
            out.extend_from_slice(&partial);
        }
        out
    }

    /// Completed chunk checksums only. The open tail is not included.
    #[must_use]
    pub fn completed(&self) -> &[u8] {
        &self.crcs
    }

    /// Checksum of the short tail, when the last chunk is still open.
    #[must_use]
    pub fn partial_checksum(&self) -> Option<[u8; 4]> {
        if let Some(large) = self.large_partial.as_ref() {
            return (large.len > 0).then(|| large.crc.clone().finish().to_be_bytes());
        }
        if self.kind == ChecksumKind::Null || self.partial.is_empty() {
            None
        } else {
            Some(self.kind.of_chunk(&self.partial).to_be_bytes())
        }
    }
}

fn read_chunk(data: &mut impl Read, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match data.read(&mut buf[filled..])? {
            0 => break,
            n => filled += n,
        }
    }
    Ok(filled)
}

impl std::fmt::Debug for RunningCrc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunningCrc")
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for LargePartial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LargePartial")
            .field("len", &self.len)
            .field("crc", &self.crc)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn large_checksum_chunks_use_bounded_incremental_state() {
        for kind in [super::ChecksumKind::Crc32, super::ChecksumKind::Crc32c] {
            let bpc = 200_003u32;
            let data: Vec<u8> = (0..450_000usize).map(|i| (i % 239) as u8).collect();
            let mut sums = super::ChunkChecksum::new(kind, bpc);
            for part in data.chunks(17_777) {
                sums.push(part);
                assert!(sums.partial.len() <= 64 * 1024);
            }
            assert_eq!(sums.snapshot(), super::checksum_bytes(kind, bpc, &data));
        }
    }

    use super::*;

    #[test]
    fn md5_known_vectors() {
        assert_eq!(
            md5(b""),
            [
                0xd4, 0x1d, 0x8c, 0xd9, 0x8f, 0x00, 0xb2, 0x04, 0xe9, 0x80, 0x09, 0x98, 0xec, 0xf8,
                0x42, 0x7e
            ]
        );
        assert_eq!(
            md5(b"abc"),
            [
                0x90, 0x01, 0x50, 0x98, 0x3c, 0xd2, 0x4f, 0xb0, 0xd6, 0x96, 0x3f, 0x7d, 0x28, 0xe1,
                0x7f, 0x72
            ]
        );
    }

    #[test]
    fn running_crc_matches_one_shot() {
        let mut running = RunningCrc::new(ChecksumKind::Crc32c).unwrap();
        running.update(b"1234");
        running.update(b"56789");
        assert_eq!(
            running.finish(),
            ChecksumKind::Crc32c.of_chunk(b"123456789")
        );
    }

    #[test]
    fn known_vectors() {
        let data = b"123456789";
        assert_eq!(ChecksumKind::Crc32.of_chunk(data), 0xCBF4_3926);
        assert_eq!(ChecksumKind::Crc32c.of_chunk(data), 0xE306_9283);
        assert_eq!(ChecksumKind::Null.of_chunk(data), 0);
    }

    #[test]
    fn hardware_crc32c_matches_the_table_including_short_chunks() {
        for len in [
            0usize, 1, 2, 3, 4, 7, 15, 16, 31, 63, 64, 127, 255, 256, 511, 512, 513, 4096,
        ] {
            let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            assert_eq!(
                ChecksumKind::Crc32c.of_chunk(&data),
                table_crc(&CRC32C_TABLE, &data),
                "CRC32C length {len}"
            );
            assert_eq!(
                ChecksumKind::Crc32.of_chunk(&data),
                table_crc(&CRC32_TABLE, &data),
                "CRC32 length {len}"
            );
        }
        let packet = vec![0x5au8; 64 * 1024];
        assert_eq!(
            checksum_bytes(ChecksumKind::Crc32c, 512, &packet),
            packet
                .chunks(512)
                .flat_map(|chunk| table_crc(&CRC32C_TABLE, chunk).to_be_bytes())
                .collect::<Vec<_>>()
        );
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

    fn table_crc(table: &[u32; 256], data: &[u8]) -> u32 {
        let mut sum = 0xffff_ffff;
        for byte in data {
            let index = ((sum ^ u32::from(*byte)) & 0xff) as usize;
            sum = table[index] ^ (sum >> 8);
        }
        !sum
    }

    #[test]
    fn chunk_checksum_snapshot_includes_a_short_tail() {
        let mut sums = ChunkChecksum::new(ChecksumKind::Crc32c, 4);
        sums.push(b"123456");
        assert_eq!(sums.completed().len(), 4);
        assert_eq!(
            sums.partial_checksum(),
            Some(ChecksumKind::Crc32c.of_chunk(b"56").to_be_bytes())
        );
        assert_eq!(
            sums.snapshot(),
            checksum_bytes(ChecksumKind::Crc32c, 4, b"123456")
        );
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

    #[test]
    fn checksum_reader_matches_one_shot_including_a_short_tail() {
        let streamed =
            checksum_reader(std::io::Cursor::new(b"123456789"), ChecksumKind::Crc32c, 4).unwrap();
        assert_eq!(
            streamed,
            checksum_bytes(ChecksumKind::Crc32c, 4, b"123456789")
        );
        assert!(
            checksum_reader(std::io::Cursor::new(b"123456789"), ChecksumKind::Null, 512)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn verified_packet_checksums_match_hashed_chunks() {
        let data: Vec<u8> = (0..1000).map(|i| (i % 251) as u8).collect();
        let crcs = checksum_bytes(ChecksumKind::Crc32c, 512, &data);
        let mut verified = ChunkChecksum::new(ChecksumKind::Crc32c, 512);
        assert!(verified.push_verified(&data, &crcs));
        let mut hashed = ChunkChecksum::new(ChecksumKind::Crc32c, 512);
        hashed.push(&data);
        assert_eq!(verified.snapshot(), hashed.snapshot());
        let mut unaligned = ChunkChecksum::new(ChecksumKind::Crc32c, 512);
        unaligned.push(&data[..10]);
        assert!(!unaligned.push_verified(&data[10..], &crcs));
    }

    #[test]
    fn chunk_checksum_matches_a_file_read_across_packet_boundaries() {
        let mut running = ChunkChecksum::new(ChecksumKind::Crc32c, 4);
        running.push(b"123");
        running.push(b"45");
        running.push(b"6789");
        assert_eq!(
            running.snapshot(),
            checksum_bytes(ChecksumKind::Crc32c, 4, b"123456789")
        );
    }

    #[test]
    fn reset_epoch_bumps_only_on_reset_or_truncate() {
        let mut sums = ChunkChecksum::new(ChecksumKind::Crc32c, 4);
        assert_eq!(sums.reset_epoch(), 0);
        sums.push(b"12345678");
        assert_eq!(sums.reset_epoch(), 0);
        assert_eq!(sums.completed().len(), 8);
        sums.truncate_completed(4);
        assert_eq!(sums.reset_epoch(), 1);
        assert_eq!(sums.completed().len(), 4);
        assert!(sums.partial_checksum().is_none());
        sums.push(b"abcd");
        assert_eq!(sums.reset_epoch(), 1);
        sums.reset();
        assert_eq!(sums.reset_epoch(), 2);
        assert!(sums.completed().is_empty());
    }

    #[test]
    fn checksums_match_in_place_without_building_a_vector() {
        let data: Vec<u8> = (0..1000).map(|i| (i % 251) as u8).collect();
        let crcs = checksum_bytes(ChecksumKind::Crc32c, 512, &data);
        assert!(checksums_match(ChecksumKind::Crc32c, 512, &data, &crcs));
        let mut bad = crcs.clone();
        bad[0] ^= 0xff;
        assert!(!checksums_match(ChecksumKind::Crc32c, 512, &data, &bad));
        assert!(checksums_match(ChecksumKind::Null, 512, &data, &[]));
        assert!(checksums_match(ChecksumKind::Crc32c, 512, b"", &[]));
        assert!(!checksums_match(
            ChecksumKind::Crc32c,
            512,
            &data,
            &crcs[..4]
        ));
    }
}
