//! Java Hadoop 3.5.0 compatible EEK (Encrypted Encryption Key) algorithm.
//!
//! Ported from `org.apache.hadoop.crypto.key.KeyProviderCryptoExtension`:
//! - `EncryptedKeyVersion.deriveIV(iv)`: bitwise NOT of every byte (`b ^ 0xFF`)
//! - `DefaultCryptoExtension`: encrypts/decrypts DEK with EZ key material using
//!   `AES/CTR/NoPadding` (AES-128 or AES-256) and `deriveIV(iv)`.

use aes::{Aes128, Aes256};
use cipher::{KeyIvInit, StreamCipher};
use zeroize::Zeroizing;

type Aes128Ctr = ctr::Ctr128BE<Aes128>;
type Aes256Ctr = ctr::Ctr128BE<Aes256>;

/// `EncryptedKeyVersion.deriveIV(byte[] encryptedKeyIV)`: bitwise NOT of every byte.
pub fn derive_iv(iv: &[u8]) -> Vec<u8> {
    iv.iter().map(|b| b ^ 0xFF).collect()
}

/// Apply AES-CTR (128-bit or 256-bit) with `key` and `iv` in place.
/// Because CTR mode is symmetric, encryption and decryption are identical.
pub fn aes_ctr_transform(key: &[u8], iv: &[u8], data: &mut [u8]) -> Result<(), String> {
    if iv.len() != 16 {
        return Err(format!("IV must be 16 bytes, got {}", iv.len()));
    }
    let iv_arr: &[u8; 16] = iv.try_into().map_err(|_| "Invalid IV length".to_string())?;
    match key.len() {
        16 => {
            let k: &[u8; 16] = key
                .try_into()
                .map_err(|_| "Invalid AES-128 key".to_string())?;
            let mut cipher = Aes128Ctr::new(k.into(), iv_arr.into());
            cipher.apply_keystream(data);
            Ok(())
        }
        32 => {
            let k: &[u8; 32] = key
                .try_into()
                .map_err(|_| "Invalid AES-256 key".to_string())?;
            let mut cipher = Aes256Ctr::new(k.into(), iv_arr.into());
            cipher.apply_keystream(data);
            Ok(())
        }
        n => Err(format!("Unsupported AES key length: {} bits", n * 8)),
    }
}

/// Generate a random DEK and random 16-byte IV, and encrypt the DEK under `ez_key_material`
/// using `derive_iv(iv)`. Returns `(iv, encrypted_dek)`.
pub fn generate_eek(ez_key_material: &[u8]) -> Result<(Vec<u8>, Vec<u8>), String> {
    let mut dek = Zeroizing::new(vec![0u8; ez_key_material.len()]);
    getrandom::fill(&mut dek).map_err(|e| format!("CSPRNG failed: {e}"))?;
    let mut iv = vec![0u8; 16];
    getrandom::fill(&mut iv).map_err(|e| format!("CSPRNG failed: {e}"))?;
    let edek = encrypt_dek(ez_key_material, &iv, &dek)?;
    Ok((iv, edek))
}

/// Encrypt plaintext `dek` under `ez_key_material` with `derive_iv(iv)`.
pub fn encrypt_dek(ez_key_material: &[u8], iv: &[u8], dek: &[u8]) -> Result<Vec<u8>, String> {
    let flipped = derive_iv(iv);
    let mut buf = dek.to_vec();
    aes_ctr_transform(ez_key_material, &flipped, &mut buf)?;
    Ok(buf)
}

/// Decrypt `encrypted_dek` under `ez_key_material` with `derive_iv(iv)`.
pub fn decrypt_eek(
    ez_key_material: &[u8],
    iv: &[u8],
    encrypted_dek: &[u8],
) -> Result<Zeroizing<Vec<u8>>, String> {
    let flipped = derive_iv(iv);
    let mut dek = Zeroizing::new(encrypted_dek.to_vec());
    aes_ctr_transform(ez_key_material, &flipped, &mut dek)?;
    Ok(dek)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn eek_roundtrip_aes128_and_aes256() {
        for key_len in [16usize, 32usize] {
            let ez_key = vec![0x42u8; key_len];
            let dek = vec![0xABu8; key_len];
            let iv = vec![0x11u8; 16];
            let edek = encrypt_dek(&ez_key, &iv, &dek).unwrap();
            assert_ne!(edek, dek);
            let recovered = decrypt_eek(&ez_key, &iv, &edek).unwrap();
            assert_eq!(&*recovered, &dek);
        }
    }

    #[test]
    fn derive_iv_flips_all_bits() {
        assert_eq!(
            derive_iv(&[0x00, 0xFF, 0xAA, 0x55]),
            vec![0xFF, 0x00, 0x55, 0xAA]
        );
    }
}
