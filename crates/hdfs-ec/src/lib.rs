pub mod gf256;
pub mod policy;

pub use gf256::{CoderError, RawErasureCoder};
pub use policy::{
    block_group_id, block_index, internal_block_id, internal_block_length, is_striped_block_id,
    offset_in_blk_to_offset_in_bg, real_data_block_num, real_total_block_num, replication_policy,
    system_policies, system_policy_by_id, EcPolicy, EcPolicyState, BLOCK_GROUP_INDEX_MASK,
    DEFAULT_CELL_SIZE, MAX_BLOCKS_IN_GROUP, MAX_POLICY_ID, REPLICATION_POLICY_ID,
    REPLICATION_POLICY_NAME, RS_10_4_POLICY_ID, RS_3_2_POLICY_ID, RS_6_3_LEGACY_POLICY_ID,
    RS_6_3_POLICY_ID, STRIPED_BLOCK_ID_BIT, USER_DEFINED_POLICY_START_ID,
    XATTR_ERASURECODING_POLICY, XOR_2_1_POLICY_ID,
};

#[cfg(test)]
mod tests {
    use super::*;

    fn test_roundtrip(codec: &str, k: usize, p: usize, len: usize) {
        let coder = RawErasureCoder::new(codec, k, p).unwrap();
        let data: Vec<Vec<u8>> = (0..k)
            .map(|i| {
                (0..len)
                    .map(|j| ((i * 37 + j * 13 + 7) & 0xff) as u8)
                    .collect()
            })
            .collect();
        let input_refs: Vec<&[u8]> = data.iter().map(|v| v.as_slice()).collect();
        let mut parity: Vec<Vec<u8>> = (0..p).map(|_| vec![0u8; len]).collect();
        let mut parity_refs: Vec<&mut [u8]> = parity.iter_mut().map(|v| v.as_mut_slice()).collect();
        coder.encode(&input_refs, &mut parity_refs).unwrap();

        // Erase up to p units (mix of data and parity) and verify exact recovery
        let erased: Vec<usize> = (0..p).map(|i| (i * 2) % (k + p)).collect();
        let mut all: Vec<Option<&[u8]>> = Vec::with_capacity(k + p);
        for d in &data {
            all.push(Some(d.as_slice()));
        }
        for par in &parity {
            all.push(Some(par.as_slice()));
        }
        for &e in &erased {
            all[e] = None;
        }
        let mut recovered: Vec<Vec<u8>> = erased.iter().map(|_| vec![0u8; len]).collect();
        let mut rec_refs: Vec<&mut [u8]> = recovered.iter_mut().map(|v| v.as_mut_slice()).collect();
        coder.decode(&all, &erased, &mut rec_refs).unwrap();

        for (out_i, &unit_idx) in erased.iter().enumerate() {
            let expected = if unit_idx < k {
                &data[unit_idx]
            } else {
                &parity[unit_idx - k]
            };
            assert_eq!(
                &recovered[out_i], expected,
                "{codec}({k},{p}) unit {unit_idx}"
            );
        }
    }

    #[test]
    fn roundtrip_all_system_codecs() {
        test_roundtrip("rs", 6, 3, 4099);
        test_roundtrip("rs", 3, 2, 1025);
        test_roundtrip("rs", 10, 4, 257);
        test_roundtrip("rs-legacy", 6, 3, 4099);
        test_roundtrip("xor", 2, 1, 4099);
    }

    #[test]
    fn internal_block_lengths_match_hadoop() {
        // RS-6-3-1024k with 1.5 cells (1_572_864 bytes):
        // idx 0: 1 MiB, idx 1: 512 KiB, idx 2..5: 0, parity 6..8: 1 MiB
        let cell = 1024 * 1024;
        let len = cell as u64 + 512 * 1024;
        assert_eq!(internal_block_length(len, cell, 6, 0), cell as u64);
        assert_eq!(internal_block_length(len, cell, 6, 1), 512 * 1024);
        assert_eq!(internal_block_length(len, cell, 6, 2), 0);
        assert_eq!(internal_block_length(len, cell, 6, 6), cell as u64);
        assert_eq!(internal_block_length(len, cell, 6, 8), cell as u64);
    }

    fn to_hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn assert_java_parity(codec: &str, k: usize, p: usize, expected_hex: &[&str]) {
        let coder = RawErasureCoder::new(codec, k, p).unwrap();
        let data: Vec<Vec<u8>> = (0..k)
            .map(|i| {
                (0..32)
                    .map(|j| ((i * 37 + j * 13 + 7) & 0xff) as u8)
                    .collect()
            })
            .collect();
        let input_refs: Vec<&[u8]> = data.iter().map(|v| v.as_slice()).collect();
        let mut parity: Vec<Vec<u8>> = (0..p).map(|_| vec![0u8; 32]).collect();
        let mut parity_refs: Vec<&mut [u8]> = parity.iter_mut().map(|v| v.as_mut_slice()).collect();
        coder.encode(&input_refs, &mut parity_refs).unwrap();
        for (l, exp) in expected_hex.iter().enumerate() {
            assert_eq!(
                to_hex(&parity[l]),
                *exp,
                "mismatch for {codec}({k},{p}) parity unit {l}"
            );
        }
    }

    #[test]
    fn parity_matches_hadoop_3_5_0_java_byte_for_byte() {
        assert_java_parity(
            "rs",
            6,
            3,
            &[
                "a244fab90452df2d4d49e75fd52eeb164ff0005ea7c032918cbc0ae32f125884",
                "3e1e117a282d04d3d29313a105c8b63a41b79cd7f47460d300bd6c5188458163",
                "c40ccfdac36fd0f66788cccd41db7c4fdca4f2ba67bc0964f13cd4c77ca72b9c",
            ],
        );
        assert_java_parity(
            "rs",
            3,
            2,
            &[
                "b1c057c5571291b4d6c70841e8851dab12f89476bffaa23caeefab592b9df543",
                "04e661756865ad8fe1b9bc57d86fd22bbac25d00a7496221cdc40288e4221d07",
            ],
        );
        assert_java_parity(
            "rs",
            10,
            4,
            &[
                "83c5f813268321e09ccc050944878718962d2cf223611f84a38d60e5532fdcfa",
                "f3fc5102595e1b00d22eaf088641e39433cd06a1d55c56ff1da2c473674e5096",
                "2b863aaa7e778d93fee3b0dbe1d833f89fb634b1a367f8a4d20b3c844d20c9e8",
                "3b006eb75691a89dd1fa8c2d5c424c1a611c606d94e1c96a25074406e61e3f6a",
            ],
        );
        assert_java_parity(
            "rs-legacy",
            6,
            3,
            &[
                "c080763f31a3d58515e70f1059813b5bbafd3e7487c5131dbc44756f11990d3d",
                "9bb7a315492aa08ecf1a289f1de319e367e7d0838c2aea66cc64d4116e5c8fe3",
                "0ca226973754e67e6d287422bbcf716d6a6f7d2a44520aee27d51213e0e8f16b",
            ],
        );
        assert_java_parity(
            "xor",
            2,
            1,
            &["2b2d677d5b252fe5fbdd272d6b655f252bede7dd3b256f655b3d27edeb253f25"],
        );
    }
}
