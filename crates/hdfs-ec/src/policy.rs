//! HDFS Erasure Coding policy definitions and striped block geometry, matching
//! Hadoop 3.5.0 (`SystemErasureCodingPolicies`, `ErasureCodeConstants`,
//! `BlockIdManager`, `StripedBlockUtil`).

pub const REPLICATION_POLICY_ID: u8 = 0;
pub const REPLICATION_POLICY_NAME: &str = "replication";

pub const RS_6_3_POLICY_ID: u8 = 1;
pub const RS_3_2_POLICY_ID: u8 = 2;
pub const RS_6_3_LEGACY_POLICY_ID: u8 = 3;
pub const XOR_2_1_POLICY_ID: u8 = 4;
pub const RS_10_4_POLICY_ID: u8 = 5;

pub const USER_DEFINED_POLICY_START_ID: u8 = 64;
pub const MAX_POLICY_ID: u8 = 127;

pub const DEFAULT_CELL_SIZE: u32 = 1024 * 1024;
pub const XATTR_ERASURECODING_POLICY: &str = "system.hdfs.erasurecoding.policy";

/// Low 4 bits of a striped internal block ID encode the block index (0..15).
pub const BLOCK_GROUP_INDEX_MASK: u64 = 0x0F;
/// Bit 63 set (`Long.MIN_VALUE`) identifies striped block IDs.
pub const STRIPED_BLOCK_ID_BIT: u64 = 1u64 << 63;
/// Block group IDs step by 16 (`MAX_BLOCKS_IN_GROUP`).
pub const MAX_BLOCKS_IN_GROUP: u64 = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EcPolicyState {
    Disabled = 1,
    Enabled = 2,
    Removed = 3,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EcPolicy {
    pub id: u8,
    pub name: String,
    pub codec_name: String,
    pub num_data_units: u32,
    pub num_parity_units: u32,
    pub cell_size: u32,
    pub state: EcPolicyState,
}

impl EcPolicy {
    pub fn num_all_units(&self) -> u32 {
        self.num_data_units + self.num_parity_units
    }

    pub fn is_system_policy(&self) -> bool {
        self.id < USER_DEFINED_POLICY_START_ID
    }

    pub fn is_replication(&self) -> bool {
        self.id == REPLICATION_POLICY_ID
    }

    pub fn compose_name(codec: &str, data: u32, parity: u32, cell_size: u32) -> String {
        format!(
            "{}-{}-{}-{}k",
            codec.to_uppercase(),
            data,
            parity,
            cell_size / 1024
        )
    }
}

/// Built-in system EC policies matching Hadoop 3.5.0 `SystemErasureCodingPolicies`.
/// Stock Hadoop enables only `RS-6-3-1024k` by default.
pub fn system_policies() -> Vec<EcPolicy> {
    vec![
        EcPolicy {
            id: RS_6_3_POLICY_ID,
            name: "RS-6-3-1024k".into(),
            codec_name: "rs".into(),
            num_data_units: 6,
            num_parity_units: 3,
            cell_size: DEFAULT_CELL_SIZE,
            state: EcPolicyState::Enabled,
        },
        EcPolicy {
            id: RS_3_2_POLICY_ID,
            name: "RS-3-2-1024k".into(),
            codec_name: "rs".into(),
            num_data_units: 3,
            num_parity_units: 2,
            cell_size: DEFAULT_CELL_SIZE,
            state: EcPolicyState::Disabled,
        },
        EcPolicy {
            id: RS_6_3_LEGACY_POLICY_ID,
            name: "RS-LEGACY-6-3-1024k".into(),
            codec_name: "rs-legacy".into(),
            num_data_units: 6,
            num_parity_units: 3,
            cell_size: DEFAULT_CELL_SIZE,
            state: EcPolicyState::Disabled,
        },
        EcPolicy {
            id: XOR_2_1_POLICY_ID,
            name: "XOR-2-1-1024k".into(),
            codec_name: "xor".into(),
            num_data_units: 2,
            num_parity_units: 1,
            cell_size: DEFAULT_CELL_SIZE,
            state: EcPolicyState::Disabled,
        },
        EcPolicy {
            id: RS_10_4_POLICY_ID,
            name: "RS-10-4-1024k".into(),
            codec_name: "rs".into(),
            num_data_units: 10,
            num_parity_units: 4,
            cell_size: DEFAULT_CELL_SIZE,
            state: EcPolicyState::Disabled,
        },
    ]
}

/// Look up a built-in system EC policy (or `REPLICATION` for id 0) by id.
pub fn system_policy_by_id(id: u8) -> Option<EcPolicy> {
    if id == REPLICATION_POLICY_ID {
        return Some(replication_policy());
    }
    system_policies().into_iter().find(|p| p.id == id)
}

pub fn replication_policy() -> EcPolicy {
    EcPolicy {
        id: REPLICATION_POLICY_ID,
        name: REPLICATION_POLICY_NAME.into(),
        codec_name: REPLICATION_POLICY_NAME.into(),
        num_data_units: 1,
        num_parity_units: 2,
        cell_size: DEFAULT_CELL_SIZE,
        state: EcPolicyState::Enabled,
    }
}

#[inline]
pub fn is_striped_block_id(block_id: u64) -> bool {
    (block_id & STRIPED_BLOCK_ID_BIT) != 0
}

#[inline]
pub fn block_group_id(block_id: u64) -> u64 {
    block_id & !BLOCK_GROUP_INDEX_MASK
}

#[inline]
pub fn block_index(block_id: u64) -> u8 {
    (block_id & BLOCK_GROUP_INDEX_MASK) as u8
}

#[inline]
pub fn internal_block_id(group_id: u64, index: u8) -> u64 {
    debug_assert!((index as u64) < MAX_BLOCKS_IN_GROUP);
    (group_id & !BLOCK_GROUP_INDEX_MASK) | (index as u64)
}

/// Ported from Hadoop `StripedBlockUtil.getInternalBlockLength`.
/// Returns the byte length of the internal block at `idx_in_block_group`
/// for a striped block group with logical data length `data_size`.
pub fn internal_block_length(
    data_size: u64,
    cell_size: u32,
    num_data_blocks: u32,
    idx_in_block_group: u32,
) -> u64 {
    let cell = cell_size as u64;
    let num_data = num_data_blocks as u64;
    let stripe_size = cell * num_data;
    let last_stripe_data_len = data_size % stripe_size;
    if last_stripe_data_len == 0 {
        return data_size / num_data;
    }
    let num_stripes = (data_size - 1) / stripe_size + 1;
    (num_stripes - 1) * cell
        + last_cell_size(
            last_stripe_data_len,
            cell,
            num_data,
            idx_in_block_group as u64,
        )
}

fn last_cell_size(size: u64, cell_size: u64, num_data_blocks: u64, idx: u64) -> u64 {
    let rem = if idx < num_data_blocks {
        size.saturating_sub(idx * cell_size)
    } else {
        // Parity block size in the last stripe equals the first data block's last cell size.
        size
    };
    rem.min(cell_size)
}

/// Ported from Hadoop `StripedBlockUtil.offsetInBlkToOffsetInBG`.
pub fn offset_in_blk_to_offset_in_bg(
    cell_size: u32,
    num_data_blocks: u32,
    offset_in_blk: u64,
    idx_in_block_group: u32,
) -> u64 {
    let cell = cell_size as u64;
    let cell_idx = offset_in_blk / cell;
    cell_idx * cell * num_data_blocks as u64
        + idx_in_block_group as u64 * cell
        + (offset_in_blk % cell)
}

/// Ported from Hadoop `BlockInfoStriped.getRealDataBlockNum`.
pub fn real_data_block_num(data_size: u64, cell_size: u32, num_data_blocks: u32) -> u32 {
    if data_size == 0 {
        return 0;
    }
    let cell = u64::from(cell_size.max(1));
    let needed = ((data_size - 1) / cell + 1) as u32;
    needed.min(num_data_blocks)
}

/// Ported from Hadoop `BlockInfoStriped.getRealTotalBlockNum`.
pub fn real_total_block_num(
    data_size: u64,
    cell_size: u32,
    num_data_blocks: u32,
    num_parity_blocks: u32,
) -> u32 {
    real_data_block_num(data_size, cell_size, num_data_blocks) + num_parity_blocks
}
