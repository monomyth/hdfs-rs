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
        self.dispatch_for_pool(cmd, block_count, "")
    }

    /// Apply a command that arrived on the heartbeat or block report for pool_id.
    /// KeyUpdateCommand carries no pool id, so the pool is the one that sent the response.
    pub fn dispatch_for_pool(
        &self,
        cmd: &DatanodeCommandProto,
        block_count: u64,
        pool_id: &str,
    ) -> CommandEffect {
        let Ok(kind) = datanode_command_proto::Type::try_from(cmd.cmd_type) else {
            return CommandEffect::Noted { action: "unknown" };
        };
        match kind {
            datanode_command_proto::Type::BlockCommand => self.block_command(cmd, block_count),
            datanode_command_proto::Type::RegisterCommand => CommandEffect::Reregister,
            datanode_command_proto::Type::BlockRecoveryCommand => self.recovery_command(cmd),
            datanode_command_proto::Type::BalancerBandwidthCommand => {
                match cmd.balancer_cmd.as_ref() {
                    Some(update) if update.bandwidth > 0 => CommandEffect::SetBalancerBandwidth {
                        bytes_per_sec: update.bandwidth,
                    },
                    _ => CommandEffect::Noted {
                        action: "BalancerBandwidthCommand",
                    },
                }
            }
            datanode_command_proto::Type::KeyUpdateCommand => {
                if let Some(update) = cmd.key_update_cmd.as_ref() {
                    if pool_id.is_empty() {
                        crate::block_tokens::install_exported_keys(&update.keys);
                    } else {
                        crate::block_tokens::install_exported_keys_for_pool(pool_id, &update.keys);
                    }
                }
                CommandEffect::Noted {
                    action: "KeyUpdateCommand",
                }
            }
            datanode_command_proto::Type::FinalizeCommand
            | datanode_command_proto::Type::UnusedUpgradeCommand
            | datanode_command_proto::Type::NullDatanodeCommand
            | datanode_command_proto::Type::BlockIdCommand => CommandEffect::Noted {
                action: kind.as_str_name(),
            },
            datanode_command_proto::Type::BlockEcReconstructionCommand => {
                self.ec_reconstruction_command(cmd)
            }
        }
    }

    fn ec_reconstruction_command(&self, cmd: &DatanodeCommandProto) -> CommandEffect {
        let Some(rec) = cmd.blk_ec_reconstruction_cmd.as_ref() else {
            return CommandEffect::Noted {
                action: "BlockEcReconstructionCommand",
            };
        };
        let mut jobs = Vec::new();
        for info in &rec.block_ec_reconstructioninfo {
            let ec_proto = &info.ec_policy;
            let policy = if let Some(schema) = ec_proto.schema.as_ref() {
                hdfs_ec::EcPolicy {
                    id: ec_proto.id as u8,
                    name: ec_proto.name.clone().unwrap_or_default(),
                    codec_name: schema.codec_name.clone(),
                    num_data_units: schema.data_units,
                    num_parity_units: schema.parity_units,
                    cell_size: ec_proto.cell_size.unwrap_or(1_048_576),
                    state: hdfs_ec::EcPolicyState::Enabled,
                }
            } else if let Some(sys) = hdfs_ec::system_policy_by_id(ec_proto.id as u8) {
                sys
            } else {
                continue;
            };
            let live_indices = &info.live_block_indices;
            let mut sources = Vec::new();
            for (i, dn) in info.source_dn_infos.datanodes.iter().enumerate() {
                if let Some(&idx) = live_indices.get(i) {
                    let id = &dn.id;
                    sources.push((
                        crate::data_xceiver::TransferNode {
                            ip: id.ip_addr.clone(),
                            host: id.host_name.clone(),
                            uuid: id.datanode_uuid.clone(),
                            xfer_port: id.xfer_port,
                            info_port: id.info_port,
                            ipc_port: id.ipc_port,
                        },
                        idx,
                    ));
                }
            }
            let targets: Vec<crate::data_xceiver::TransferNode> = info
                .target_dn_infos
                .datanodes
                .iter()
                .map(|dn| {
                    let id = &dn.id;
                    crate::data_xceiver::TransferNode {
                        ip: id.ip_addr.clone(),
                        host: id.host_name.clone(),
                        uuid: id.datanode_uuid.clone(),
                        xfer_port: id.xfer_port,
                        info_port: id.info_port,
                        ipc_port: id.ipc_port,
                    }
                })
                .collect();
            jobs.push(EcReconstructJob {
                pool_id: info.block.pool_id.clone(),
                block_group_id: info.block.block_id,
                num_bytes: info.block.num_bytes.unwrap_or(0),
                generation: info.block.generation_stamp,
                policy,
                sources,
                targets,
            });
        }
        if jobs.is_empty() {
            CommandEffect::Noted {
                action: "BlockEcReconstructionCommand",
            }
        } else {
            CommandEffect::EcReconstruct { jobs }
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
                let locations = block
                    .block
                    .locs
                    .iter()
                    .enumerate()
                    .map(|(idx, loc)| RecoveryTarget {
                        ip_addr: loc.id.ip_addr.clone(),
                        hostname: loc.id.host_name.clone(),
                        uuid: loc.id.datanode_uuid.clone(),
                        xfer_port: loc.id.xfer_port,
                        info_port: loc.id.info_port,
                        ipc_port: loc.id.ipc_port,
                        storage_id: block
                            .block
                            .storage_i_ds
                            .get(idx)
                            .cloned()
                            .unwrap_or_default(),
                    })
                    .collect();
                let truncate_block = block.truncate_block.as_ref().map(|tb| TruncateBlockTarget {
                    block_id: tb.block_id,
                    generation: tb.gen_stamp,
                    num_bytes: tb.num_bytes.unwrap_or(0),
                });
                Some(RecoveryRequest {
                    block_id: extended.block_id,
                    pool_id: extended.pool_id.clone(),
                    generation: extended.generation_stamp,
                    num_bytes: extended.num_bytes.unwrap_or(0),
                    new_generation: block.new_gen_stamp,
                    locations,
                    truncate_block,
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
                if block_count == 0 && block.targets.is_empty() {
                    CommandEffect::NoopEmptyDisk { action: name }
                } else {
                    let jobs = block
                        .blocks
                        .iter()
                        .enumerate()
                        .filter_map(|(index, item)| {
                            if item.block_id == 0 {
                                return None;
                            }
                            let targets = block
                                .targets
                                .get(index)
                                .map(|group| {
                                    group
                                        .datanodes
                                        .iter()
                                        .map(|info| crate::data_xceiver::TransferNode {
                                            ip: info.id.ip_addr.clone(),
                                            host: info.id.host_name.clone(),
                                            uuid: info.id.datanode_uuid.clone(),
                                            xfer_port: info.id.xfer_port,
                                            info_port: info.id.info_port,
                                            ipc_port: info.id.ipc_port,
                                        })
                                        .collect::<Vec<_>>()
                                })
                                .unwrap_or_default();
                            if targets.is_empty() {
                                return None;
                            }
                            Some(TransferJob {
                                block_id: item.block_id,
                                generation: item.gen_stamp,
                                pool_id: block.block_pool_id.clone(),
                                targets,
                            })
                        })
                        .collect::<Vec<_>>();
                    if jobs.is_empty() {
                        CommandEffect::Deferred { action: name }
                    } else {
                        CommandEffect::Transfer { jobs }
                    }
                }
            }
            block_command_proto::Action::Invalidate => {
                let blocks = block
                    .blocks
                    .iter()
                    .filter(|block| block.block_id != 0)
                    .map(|block| (block.block_id, block.gen_stamp))
                    .collect::<Vec<_>>();
                if blocks.is_empty() {
                    CommandEffect::NoopEmptyDisk {
                        action: action.as_str_name(),
                    }
                } else {
                    CommandEffect::Invalidate {
                        pool_id: block.block_pool_id.clone(),
                        blocks,
                    }
                }
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandEffect {
    NoopEmptyDisk {
        action: &'static str,
    },
    Deferred {
        action: &'static str,
    },
    Transfer {
        jobs: Vec<TransferJob>,
    },
    EcReconstruct {
        jobs: Vec<EcReconstructJob>,
    },
    Invalidate {
        pool_id: String,
        /// `(block_id, generation)` pairs. The generation lets the delete
        /// skip a replica that recovery or an append restamped meanwhile,
        /// as Hadoop `FsDatasetImpl.invalidate` does.
        blocks: Vec<(u64, u64)>,
    },
    Reregister,
    Shutdown,
    Recover {
        blocks: Vec<RecoveryRequest>,
    },
    SetBalancerBandwidth {
        bytes_per_sec: u64,
    },
    Noted {
        action: &'static str,
    },
}

/// One striped block group reconstruction task from a NameNode `BlockECReconstructionCommand`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EcReconstructJob {
    pub pool_id: String,
    pub block_group_id: u64,
    pub num_bytes: u64,
    pub generation: u64,
    pub policy: hdfs_ec::EcPolicy,
    pub sources: Vec<(crate::data_xceiver::TransferNode, u8)>,
    pub targets: Vec<crate::data_xceiver::TransferNode>,
}

/// One block the NameNode asked this DataNode to copy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransferJob {
    pub block_id: u64,
    pub generation: u64,
    pub pool_id: String,
    pub targets: Vec<crate::data_xceiver::TransferNode>,
}

/// Target DataNode participating in block recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryTarget {
    pub ip_addr: String,
    pub hostname: String,
    pub uuid: String,
    pub xfer_port: u32,
    pub info_port: u32,
    pub ipc_port: u32,
    pub storage_id: String,
}

/// Optional truncate target carried by `RecoveringBlockProto.truncate_block`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TruncateBlockTarget {
    pub block_id: u64,
    pub generation: u64,
    pub num_bytes: u64,
}

/// One block from a NameNode `BlockRecoveryCommand`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryRequest {
    pub block_id: u64,
    pub pool_id: String,
    pub generation: u64,
    pub num_bytes: u64,
    pub new_generation: u64,
    pub locations: Vec<RecoveryTarget>,
    pub truncate_block: Option<TruncateBlockTarget>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use hdfs_proto::vendor::hadoop::hdfs::datanode::BalancerBandwidthCommandProto;

    #[test]
    fn balancer_bandwidth_command_sets_the_active_limit() {
        let cmd = DatanodeCommandProto {
            cmd_type: datanode_command_proto::Type::BalancerBandwidthCommand as i32,
            balancer_cmd: Some(BalancerBandwidthCommandProto { bandwidth: 8192 }),
            blk_cmd: None,
            recovery_cmd: None,
            finalize_cmd: None,
            key_update_cmd: None,
            register_cmd: None,
            blk_id_cmd: None,
            blk_ec_reconstruction_cmd: None,
        };
        assert_eq!(
            CommandHandler::new().dispatch(&cmd, 0),
            CommandEffect::SetBalancerBandwidth {
                bytes_per_sec: 8192
            }
        );
    }
}
