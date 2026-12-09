//! Commands inside a heartbeat or block-report response.
//!
//! `DatanodeCommandProto.Type` is the 3.5.0 enum, not the older `DNA_*`
//! integers. Transfer and invalidate do nothing while the directory has no
//! blocks. They also do not fail the heartbeat when blocks exist: the
//! pipeline that would carry them out is not started in this process yet.

use hdfs_proto::vendor::hadoop::hdfs::datanode::{
    block_command_proto, datanode_command_proto, DatanodeCommandProto,
};

#[derive(Debug, Default)]
pub struct CommandHandler;

impl CommandHandler {
    #[must_use]
    pub fn new() -> Self {
        Self
    }

    pub const fn note() -> &'static str {
        "transfer and invalidate no-op while the data directory is empty"
    }

    #[must_use]
    pub fn dispatch(&self, cmd: &DatanodeCommandProto, block_count: u64) -> CommandEffect {
        let Ok(kind) = datanode_command_proto::Type::try_from(cmd.cmd_type) else {
            return CommandEffect::Noted { action: "unknown" };
        };
        match kind {
            datanode_command_proto::Type::BlockCommand => self.block_command(cmd, block_count),
            datanode_command_proto::Type::RegisterCommand => CommandEffect::Reregister,
            datanode_command_proto::Type::BlockRecoveryCommand => self.recovery_command(cmd),
            datanode_command_proto::Type::BalancerBandwidthCommand
            | datanode_command_proto::Type::FinalizeCommand
            | datanode_command_proto::Type::KeyUpdateCommand
            | datanode_command_proto::Type::UnusedUpgradeCommand
            | datanode_command_proto::Type::NullDatanodeCommand
            | datanode_command_proto::Type::BlockIdCommand
            | datanode_command_proto::Type::BlockEcReconstructionCommand => CommandEffect::Noted {
                action: kind.as_str_name(),
            },
        }
    }

    fn recovery_command(&self, cmd: &DatanodeCommandProto) -> CommandEffect {
        let Some(recovery) = cmd.recovery_cmd.as_ref() else {
            return CommandEffect::Noted {
                action: "BlockRecoveryCommand",
            };
        };
        let blocks = recovery
            .blocks
            .iter()
            .filter_map(|block| {
                let extended = &block.block.b;
                if extended.block_id == 0 {
                    return None;
                }
                Some(RecoveryRequest {
                    block_id: extended.block_id,
                    pool_id: extended.pool_id.clone(),
                    generation: extended.generation_stamp,
                    new_generation: block.new_gen_stamp,
                })
            })
            .collect::<Vec<_>>();
        if blocks.is_empty() {
            CommandEffect::Noted {
                action: "BlockRecoveryCommand",
            }
        } else {
            CommandEffect::Recover { blocks }
        }
    }

    fn block_command(&self, cmd: &DatanodeCommandProto, block_count: u64) -> CommandEffect {
        let Some(block) = cmd.blk_cmd.as_ref() else {
            return CommandEffect::Noted {
                action: "BlockCommand",
            };
        };
        let Ok(action) = block_command_proto::Action::try_from(block.action) else {
            return CommandEffect::Noted {
                action: "BlockCommand",
            };
        };
        match action {
            block_command_proto::Action::Shutdown => CommandEffect::Shutdown,
            block_command_proto::Action::Transfer => {
                let name = action.as_str_name();
                if block_count == 0 {
                    CommandEffect::NoopEmptyDisk { action: name }
                } else {
                    CommandEffect::Deferred { action: name }
                }
            }
            block_command_proto::Action::Invalidate => {
                let block_ids = block
                    .blocks
                    .iter()
                    .map(|block| block.block_id)
                    .filter(|id| *id != 0)
                    .collect::<Vec<_>>();
                if block_ids.is_empty() {
                    CommandEffect::NoopEmptyDisk {
                        action: action.as_str_name(),
                    }
                } else {
                    CommandEffect::Invalidate { block_ids }
                }
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandEffect {
    NoopEmptyDisk { action: &'static str },
    Deferred { action: &'static str },
    Invalidate { block_ids: Vec<u64> },
    Reregister,
    Shutdown,
    Recover { blocks: Vec<RecoveryRequest> },
    Noted { action: &'static str },
}

/// One block from a NameNode `BlockRecoveryCommand`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryRequest {
    pub block_id: u64,
    pub pool_id: String,
    pub generation: u64,
    pub new_generation: u64,
}
