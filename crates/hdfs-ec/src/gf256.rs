//! GF(2^8) arithmetic and Reed-Solomon / RS-Legacy / XOR raw coders matching
//! Apache Hadoop 3.5.0 (`GF256`, `RSUtil`, `RSRawEncoder`, `RSRawDecoder`,
//! `RSLegacyRawEncoder`, `RSLegacyRawDecoder`, `XORRawEncoder`, `XORRawDecoder`).

use std::sync::OnceLock;
use thiserror::Error;

/// Primitive polynomial x^8 + x^4 + x^3 + x^2 + 1 = 0x11d (285), matching
/// Hadoop's `GF256` (Intel ISA-L compatible) and `GaloisField`.
const PRIMITIVE_POLY: u16 = 0x11d;

struct GfTables {
    exp: [u8; 255],
    log: [u8; 256],
    mul: [[u8; 256]; 256],
}

fn tables() -> &'static GfTables {
    static TABLES: OnceLock<GfTables> = OnceLock::new();
    TABLES.get_or_init(|| {
        let mut exp = [0u8; 255];
        let mut log = [0u8; 256];
        let mut v: u16 = 1;
        for (pow, slot) in exp.iter_mut().enumerate() {
            *slot = v as u8;
            log[v as usize] = pow as u8;
            v <<= 1;
            if v >= 256 {
                v ^= PRIMITIVE_POLY;
            }
        }
        let mut mul = [[0u8; 256]; 256];
        #[allow(clippy::needless_range_loop)]
        for i in 1..256 {
            for j in 1..256 {
                let mut z = log[i] as usize + log[j] as usize;
                if z >= 255 {
                    z -= 255;
                }
                mul[i][j] = exp[z];
            }
        }
        GfTables { exp, log, mul }
    })
}

#[inline]
pub fn gf_mul(a: u8, b: u8) -> u8 {
    tables().mul[a as usize][b as usize]
}

#[inline]
pub fn gf_inv(a: u8) -> u8 {
    if a == 0 {
        return 0;
    }
    let t = tables();
    let idx = (255 - t.log[a as usize] as usize) % 255;
    t.exp[idx]
}

#[inline]
pub fn gf_div(a: u8, b: u8) -> u8 {
    assert!(b != 0, "GF(2^8) division by zero");
    if a == 0 {
        return 0;
    }
    let t = tables();
    let idx = (t.log[a as usize] as usize + 255 - t.log[b as usize] as usize) % 255;
    t.exp[idx]
}

/// Invert an `n x n` matrix over GF(2^8) using Gauss-Jordan elimination,
/// ported from Hadoop `GF256.gfInvertMatrix`.
pub fn gf_invert_matrix(in_matrix: &[u8], n: usize) -> Result<Vec<u8>, CoderError> {
    if in_matrix.len() != n * n {
        return Err(CoderError::InvalidMatrix);
    }
    let mut a = in_matrix.to_vec();
    let mut out = vec![0u8; n * n];
    #[allow(clippy::needless_range_loop)]
    for i in 0..n {
        out[i * n + i] = 1;
    }
    for i in 0..n {
        if a[i * n + i] == 0 {
            let mut pivot_row = None;
            for j in (i + 1)..n {
                if a[j * n + i] != 0 {
                    pivot_row = Some(j);
                    break;
                }
            }
            let j = pivot_row.ok_or(CoderError::SingularMatrix)?;
            for k in 0..n {
                a.swap(i * n + k, j * n + k);
                out.swap(i * n + k, j * n + k);
            }
        }
        let inv = gf_inv(a[i * n + i]);
        for j in 0..n {
            a[i * n + j] = gf_mul(a[i * n + j], inv);
            out[i * n + j] = gf_mul(out[i * n + j], inv);
        }
        for j in 0..n {
            if j == i {
                continue;
            }
            let factor = a[j * n + i];
            if factor == 0 {
                continue;
            }
            for k in 0..n {
                out[j * n + k] ^= gf_mul(factor, out[i * n + k]);
                a[j * n + k] ^= gf_mul(factor, a[i * n + k]);
            }
        }
    }
    Ok(out)
}

/// Generate the `(k + p) x k` Cauchy encoding matrix matching Hadoop
/// `RSUtil.genCauchyMatrix(a, m = k + p, k)` (ISA-L compatible).
pub fn gen_cauchy_matrix(k: usize, p: usize) -> Vec<u8> {
    let m = k + p;
    let mut a = vec![0u8; m * k];
    for i in 0..k {
        a[k * i + i] = 1;
    }
    let mut pos = k * k;
    for i in k..m {
        for j in 0..k {
            a[pos] = gf_inv((i ^ j) as u8);
            pos += 1;
        }
    }
    a
}

/// Generate the `(k + p) x k` encoding matrix for Hadoop `rs-legacy`
/// (`RSLegacyRawEncoder`), where parity is the polynomial remainder of
/// `[0..0 (p), d_0, ..., d_{k-1}]` divided by `prod_{i=0}^{p-1} (x + 2^i)`.
pub fn gen_rs_legacy_matrix(k: usize, p: usize) -> Vec<u8> {
    let m = k + p;
    let t = tables();
    // Compute generating polynomial gen(x) = prod_{i=0}^{p-1} (x + 2^i)
    let mut gen = vec![1u8];
    for i in 0..p {
        let root = t.exp[i % 255]; // 2^i in GF(2^8)
        let mut next = vec![0u8; gen.len() + 1];
        for (idx, &coeff) in gen.iter().enumerate() {
            next[idx] ^= gf_mul(coeff, root);
            next[idx + 1] ^= coeff;
        }
        gen = next;
    }
    let mut a = vec![0u8; m * k];
    for i in 0..k {
        a[k * i + i] = 1;
    }
    // For each basis data unit j in 0..k, compute remainder of [0..0(p), e_j] / gen
    let div_len = gen.len(); // p + 1
    let lead = gen[div_len - 1];
    for j in 0..k {
        let mut dividend = vec![0u8; p + k];
        dividend[p + j] = 1;
        for i in (0..=(dividend.len() - div_len)).rev() {
            let ratio = gf_div(dividend[i + div_len - 1], lead);
            if ratio == 0 {
                continue;
            }
            for idx in 0..div_len {
                dividend[i + idx] ^= gf_mul(ratio, gen[idx]);
            }
        }
        // Parity unit l (0..p) is dividend[l]
        for l in 0..p {
            a[(k + l) * k + j] = dividend[l];
        }
    }
    a
}

/// Generate the `(k + p) x k` encoding matrix for Hadoop `xor` (`XORRawEncoder`).
/// For XOR, p must be 1, and the single parity row is all 1s.
pub fn gen_xor_matrix(k: usize, p: usize) -> Result<Vec<u8>, CoderError> {
    if p != 1 {
        return Err(CoderError::UnsupportedSchema(format!(
            "XOR codec requires parity units == 1, got {p}"
        )));
    }
    let m = k + p;
    let mut a = vec![0u8; m * k];
    for i in 0..k {
        a[k * i + i] = 1;
    }
    for j in 0..k {
        a[k * k + j] = 1;
    }
    Ok(a)
}

#[derive(Debug, Error)]
pub enum CoderError {
    #[error("unsupported EC codec: {0}")]
    UnsupportedCodec(String),
    #[error("unsupported EC schema: {0}")]
    UnsupportedSchema(String),
    #[error("invalid buffer count: expected {expected}, got {got}")]
    InvalidBufferCount { expected: usize, got: usize },
    #[error("mismatched buffer lengths")]
    MismatchedLengths,
    #[error("too many erasures ({erased}) for {parity} parity units")]
    TooManyErasures { erased: usize, parity: usize },
    #[error("insufficient valid inputs ({valid}) for {data} data units")]
    InsufficientInputs { valid: usize, data: usize },
    #[error("invalid erased index {0}")]
    InvalidErasedIndex(usize),
    #[error("invalid matrix dimensions")]
    InvalidMatrix,
    #[error("decoding matrix is singular")]
    SingularMatrix,
}

/// Unified raw erasure coder supporting Hadoop's `rs`, `rs-legacy`, and `xor` codecs.
#[derive(Debug, Clone)]
pub struct RawErasureCoder {
    codec: String,
    num_data: usize,
    num_parity: usize,
    /// Full `(num_data + num_parity) x num_data` encoding matrix.
    /// Top `num_data` rows are the identity matrix; bottom `num_parity` rows are parity coefficients.
    encode_matrix: Vec<u8>,
}

impl RawErasureCoder {
    pub fn new(codec: &str, num_data: usize, num_parity: usize) -> Result<Self, CoderError> {
        if num_data == 0 || num_parity == 0 || num_data + num_parity >= 256 {
            return Err(CoderError::UnsupportedSchema(format!(
                "invalid units: data={num_data}, parity={num_parity}"
            )));
        }
        let encode_matrix = match codec {
            "rs" => gen_cauchy_matrix(num_data, num_parity),
            "rs-legacy" => gen_rs_legacy_matrix(num_data, num_parity),
            "xor" => gen_xor_matrix(num_data, num_parity)?,
            other => return Err(CoderError::UnsupportedCodec(other.to_string())),
        };
        Ok(Self {
            codec: codec.to_string(),
            num_data,
            num_parity,
            encode_matrix,
        })
    }

    pub fn codec(&self) -> &str {
        &self.codec
    }

    pub fn num_data_units(&self) -> usize {
        self.num_data
    }

    pub fn num_parity_units(&self) -> usize {
        self.num_parity
    }

    pub fn num_all_units(&self) -> usize {
        self.num_data + self.num_parity
    }

    /// Encode `num_data` equal-length slices into `num_parity` equal-length output slices.
    pub fn encode(&self, inputs: &[&[u8]], outputs: &mut [&mut [u8]]) -> Result<(), CoderError> {
        if inputs.len() != self.num_data {
            return Err(CoderError::InvalidBufferCount {
                expected: self.num_data,
                got: inputs.len(),
            });
        }
        if outputs.len() != self.num_parity {
            return Err(CoderError::InvalidBufferCount {
                expected: self.num_parity,
                got: outputs.len(),
            });
        }
        let len = inputs[0].len();
        if inputs.iter().any(|b| b.len() != len) || outputs.iter().any(|b| b.len() != len) {
            return Err(CoderError::MismatchedLengths);
        }
        for out in outputs.iter_mut() {
            out.fill(0);
        }
        if len == 0 {
            return Ok(());
        }
        let mul = &tables().mul;
        for (l, out) in outputs.iter_mut().enumerate() {
            let row_off = (self.num_data + l) * self.num_data;
            for (j, inp) in inputs.iter().enumerate() {
                let coeff = self.encode_matrix[row_off + j];
                if coeff == 0 {
                    continue;
                }
                if coeff == 1 {
                    xor_slice(out, inp);
                } else {
                    let row = &mul[coeff as usize];
                    mul_xor_slice(out, inp, row);
                }
            }
        }
        Ok(())
    }

    /// Decode `erased_indexes` from `inputs` (length `num_data + num_parity`, with `Some` for
    /// available surviving units and `None` for erased/unavailable units).
    /// `outputs` must have length `erased_indexes.len()`, each of equal length to the inputs.
    pub fn decode(
        &self,
        inputs: &[Option<&[u8]>],
        erased_indexes: &[usize],
        outputs: &mut [&mut [u8]],
    ) -> Result<(), CoderError> {
        let total = self.num_all_units();
        if inputs.len() != total {
            return Err(CoderError::InvalidBufferCount {
                expected: total,
                got: inputs.len(),
            });
        }
        if erased_indexes.len() != outputs.len() {
            return Err(CoderError::InvalidBufferCount {
                expected: erased_indexes.len(),
                got: outputs.len(),
            });
        }
        if erased_indexes.len() > self.num_parity {
            return Err(CoderError::TooManyErasures {
                erased: erased_indexes.len(),
                parity: self.num_parity,
            });
        }
        for &idx in erased_indexes {
            if idx >= total {
                return Err(CoderError::InvalidErasedIndex(idx));
            }
        }
        let mut valid_indexes = Vec::with_capacity(self.num_data);
        let mut data_len: Option<usize> = None;
        for (idx, slot) in inputs.iter().enumerate() {
            if let Some(buf) = slot {
                if erased_indexes.contains(&idx) {
                    continue;
                }
                match data_len {
                    None => data_len = Some(buf.len()),
                    Some(l) if l != buf.len() => return Err(CoderError::MismatchedLengths),
                    _ => {}
                }
                valid_indexes.push(idx);
                if valid_indexes.len() == self.num_data {
                    break;
                }
            }
        }
        if valid_indexes.len() < self.num_data {
            return Err(CoderError::InsufficientInputs {
                valid: valid_indexes.len(),
                data: self.num_data,
            });
        }
        let len = data_len.unwrap_or(0);
        if outputs.iter().any(|o| o.len() != len) {
            return Err(CoderError::MismatchedLengths);
        }
        for out in outputs.iter_mut() {
            out.fill(0);
        }
        if len == 0 || erased_indexes.is_empty() {
            return Ok(());
        }

        // Build k x k submatrix of encode_matrix from valid_indexes
        let k = self.num_data;
        let mut sub = vec![0u8; k * k];
        for (i, &r) in valid_indexes.iter().enumerate() {
            sub[i * k..(i + 1) * k].copy_from_slice(&self.encode_matrix[r * k..(r + 1) * k]);
        }
        let inv = gf_invert_matrix(&sub, k)?;

        // Build decode matrix rows for each erased index (matching RSRawDecoder.generateDecodeMatrix)
        let mut decode_matrix = vec![0u8; erased_indexes.len() * k];
        for (p, &erased_idx) in erased_indexes.iter().enumerate() {
            if erased_idx < k {
                decode_matrix[p * k..(p + 1) * k]
                    .copy_from_slice(&inv[erased_idx * k..(erased_idx + 1) * k]);
            } else {
                for i in 0..k {
                    let mut s = 0u8;
                    for j in 0..k {
                        s ^= gf_mul(inv[j * k + i], self.encode_matrix[erased_idx * k + j]);
                    }
                    decode_matrix[p * k + i] = s;
                }
            }
        }

        let mul = &tables().mul;
        for (p, out) in outputs.iter_mut().enumerate() {
            let row_off = p * k;
            for (j, &vidx) in valid_indexes.iter().enumerate() {
                let coeff = decode_matrix[row_off + j];
                if coeff == 0 {
                    continue;
                }
                let inp = inputs[vidx].expect("valid index checked");
                if coeff == 1 {
                    xor_slice(out, inp);
                } else {
                    let row = &mul[coeff as usize];
                    mul_xor_slice(out, inp, row);
                }
            }
        }
        Ok(())
    }
}

#[inline]
fn xor_slice(out: &mut [u8], inp: &[u8]) {
    let chunks = out.len() / 8;
    for i in 0..chunks {
        let base = i * 8;
        out[base] ^= inp[base];
        out[base + 1] ^= inp[base + 1];
        out[base + 2] ^= inp[base + 2];
        out[base + 3] ^= inp[base + 3];
        out[base + 4] ^= inp[base + 4];
        out[base + 5] ^= inp[base + 5];
        out[base + 6] ^= inp[base + 6];
        out[base + 7] ^= inp[base + 7];
    }
    #[allow(clippy::needless_range_loop)]
    for i in (chunks * 8)..out.len() {
        out[i] ^= inp[i];
    }
}

#[inline]
fn mul_xor_slice(out: &mut [u8], inp: &[u8], table_row: &[u8; 256]) {
    let chunks = out.len() / 8;
    for i in 0..chunks {
        let base = i * 8;
        out[base] ^= table_row[inp[base] as usize];
        out[base + 1] ^= table_row[inp[base + 1] as usize];
        out[base + 2] ^= table_row[inp[base + 2] as usize];
        out[base + 3] ^= table_row[inp[base + 3] as usize];
        out[base + 4] ^= table_row[inp[base + 4] as usize];
        out[base + 5] ^= table_row[inp[base + 5] as usize];
        out[base + 6] ^= table_row[inp[base + 6] as usize];
        out[base + 7] ^= table_row[inp[base + 7] as usize];
    }
    for i in (chunks * 8)..out.len() {
        out[i] ^= table_row[inp[i] as usize];
    }
}
