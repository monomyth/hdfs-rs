//! One `BPServiceActor` per NameNode address.
//!
//! An HA nameservice may list more than one NameNode and use manual failover.
//! Each actor registers, sends an empty
//! block report, heartbeats, and sends incremental reports to its own
//! NameNode. The heartbeat response's `haStatus` is Active, Standby, or
//! Observer. Reports go out either way. Commands are dispatched after the
//! heartbeat; a register command sends `registerDatanode` again.

use std::time::Instant;

use hdfs_proto::HdfsError;
use tracing::info;

use crate::commands::{CommandEffect, CommandHandler};
use crate::endpoints::NamenodeEndpoint;
use crate::java_layout::JavaIdentity;
use crate::messages::{
    apply_namespace, apply_register_response, decode_block_report, decode_commit_ack,
    decode_heartbeat, decode_incremental_ack, decode_register, decode_version, encode_block_report,
    encode_commit_block_synchronization, encode_heartbeat, encode_incremental, encode_register,
    ha_role, version_request, BlockEvent, HaRole, Registration, ReportedBlock, StorageStats,
};
use crate::metrics::DnMetrics;
use crate::rpc::NamenodeRpc;
use crate::status::DnStatus;

#[derive(Debug)]
pub struct BpServiceActor<C> {
    endpoint: NamenodeEndpoint,
    rpc: C,
    registration: Registration,
    role: HaRole,
    txid: u64,
    report_id: i64,
    started: bool,
    announced_heartbeat: bool,
    metrics: DnMetrics,
    status: DnStatus,
    adopted_cluster_id: String,
    adopted_pools: Vec<String>,
    /// When set, registration checks this list instead of asking the NameNode.
    live_stub: Option<Vec<crate::nn_blocks::LiveNode>>,
    guard_uuid: bool,
}

impl<C: NamenodeRpc> BpServiceActor<C> {
    #[must_use]
    pub fn new(endpoint: NamenodeEndpoint, rpc: C, registration: Registration) -> Self {
        Self {
            endpoint,
            rpc,
            registration,
            role: HaRole::Unknown,
            txid: 0,
            report_id: 1,
            started: false,
            announced_heartbeat: false,
            metrics: DnMetrics::new(),
            status: DnStatus::new(),
            adopted_cluster_id: String::new(),
            adopted_pools: Vec::new(),
            live_stub: None,
            guard_uuid: false,
        }
    }

    /// Production startup refuses a UUID that is already live at another address.
    pub fn guard_copied_uuid(&mut self) {
        self.guard_uuid = true;
    }

    /// Skip the NameNode datanode report and use this list instead.
    pub fn stub_live_nodes(&mut self, nodes: Vec<crate::nn_blocks::LiveNode>) {
        self.live_stub = Some(nodes);
    }

    /// Identity read from an adopted `current/VERSION`. Registration must use
    /// it; `HDFS_RS_NEW_DATANODE` does not apply.
    pub fn expect_java_volume(&mut self, identity: &JavaIdentity) {
        self.adopted_cluster_id.clone_from(&identity.cluster_id);
        self.adopted_pools = identity
            .block_pools
            .iter()
            .map(|pool| pool.block_pool_id.clone())
            .collect();
    }

    /// Use the process-wide counters the HTTP `/jmx` page renders.
    pub fn share_metrics(&mut self, metrics: DnMetrics) {
        self.metrics = metrics;
    }

    /// Use the process-wide DataNodeInfo state the HTTP pages render.
    pub fn share_status(&mut self, status: DnStatus) {
        self.status = status;
        self.status
            .note_actor(&self.endpoint.rpc_address, "CONNECTING");
    }

    #[must_use]
    pub fn endpoint(&self) -> &NamenodeEndpoint {
        &self.endpoint
    }

    #[must_use]
    pub fn role(&self) -> HaRole {
        self.role
    }

    /// Pool and address captured after `versionRequest`, for the later adoption pass.
    pub fn adoption_context(
        &self,
    ) -> (
        crate::replica::NativeAdoption,
        crate::nn_blocks::SelfDataNode,
    ) {
        (
            crate::replica::NativeAdoption {
                handshake_pool: self.registration.block_pool_id.clone(),
                cluster_id: self.registration.cluster_id.clone(),
                namespace_id: self.registration.namespace_id,
                ctime: self.registration.ctime,
            },
            crate::nn_blocks::SelfDataNode {
                ip: self.registration.ip_addr.clone(),
                xfer_port: self.registration.xfer_port,
                uuid: self.registration.uuid.clone(),
            },
        )
    }

    #[must_use]
    pub fn txid(&self) -> u64 {
        self.txid
    }

    /// `versionRequest`, `registerDatanode`, then a full block report.
    pub fn startup(&mut self) -> Result<ActorBeat, HdfsError> {
        self.startup_reporting(None)
    }

    /// `versionRequest`, then `registerDatanode`, then the block report.
    ///
    /// Untagged replicas are not read or adopted here. That pass starts
    /// after the first heartbeat.
    pub fn startup_reporting(
        &mut self,
        replicas: Option<&crate::replica::ReplicaSet>,
    ) -> Result<ActorBeat, HdfsError> {
        let started = Instant::now();
        let info = decode_version(&self.rpc.call("versionRequest", &version_request())?)?;
        apply_namespace(&mut self.registration, &info);
        self.status.set_cluster_id(&self.registration.cluster_id);
        self.ensure_adopted_volume()?;
        self.refuse_copied_uuid()?;
        if let Some(replicas) = replicas {
            if replicas.storage().is_java() {
                replicas.storage().format_java(
                    &self.registration.uuid,
                    &self.registration.storage_uuid,
                    &self.registration.cluster_id,
                    self.registration.namespace_id as i32,
                    &self.registration.block_pool_id,
                    self.registration.ctime as i64,
                )?;
            }
        }
        // Register before any peer read. The NameNode's expiry clock starts
        // at registration, and untagged adoption waits until after the first
        // heartbeat so this call cannot walk the cluster.
        let blocks = if let Some(replicas) = replicas {
            replicas.namenode_block_report()
        } else {
            Vec::new()
        };
        self.register()?;
        let register_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        info!(
            namenode = %self.endpoint.rpc_address,
            register_ms,
            "datanode registered"
        );
        let report_started = Instant::now();
        let reported = self.blocks_for_report(&blocks);
        let report = encode_block_report(&self.registration, self.report_id, &reported)?;
        let report_bytes = u64::try_from(report.len()).unwrap_or(u64::MAX);
        self.report_id = self.report_id.saturating_add(1);
        let response = decode_block_report(&self.rpc.call("blockReport", &report)?)?;
        if let Some(replicas) = replicas {
            replicas.note_block_report_sent();
        }
        self.status.note_registration(
            &self.endpoint.rpc_address,
            &self.registration.block_pool_id,
            &self.registration.cluster_id,
        );
        self.status
            .note_block_report(&self.endpoint.rpc_address, report_bytes);
        let block_report_ms =
            u64::try_from(report_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        info!(
            namenode = %self.endpoint.rpc_address,
            block_report_ms,
            blocks = reported.len(),
            "block report sent"
        );
        self.metrics
            .record_block_report(&rpc_suffix(&self.endpoint), report_started.elapsed());
        self.started = true;
        let mut effects = Vec::new();
        if let Some(cmd) = response.cmd {
            effects.push(CommandHandler::new().dispatch_for_pool(
                &cmd,
                0,
                &self.registration.block_pool_id,
            ));
            if effects.last() == Some(&CommandEffect::Reregister) {
                self.register()?;
            }
        }
        Ok(self.beat(effects))
    }

    /// A later full block report. The first report after registration is the
    /// startup report; this one lets the NameNode invalidate unknown blocks.
    pub fn send_full_report(
        &mut self,
        replicas: &crate::replica::ReplicaSet,
    ) -> Result<ActorBeat, HdfsError> {
        let report_started = Instant::now();
        let reported = self.blocks_for_report(&replicas.block_report());
        let report = encode_block_report(&self.registration, self.report_id, &reported)?;
        let report_bytes = u64::try_from(report.len()).unwrap_or(u64::MAX);
        self.report_id = self.report_id.saturating_add(1);
        let response = decode_block_report(&self.rpc.call("blockReport", &report)?)?;
        replicas.note_block_report_sent();
        self.status
            .note_block_report(&self.endpoint.rpc_address, report_bytes);
        self.metrics
            .record_block_report(&rpc_suffix(&self.endpoint), report_started.elapsed());
        tracing::info!(blocks = reported.len(), "full block report sent");
        let mut effects = Vec::new();
        if let Some(cmd) = response.cmd {
            effects.push(CommandHandler::new().dispatch_for_pool(
                &cmd,
                reported.len() as u64,
                &self.registration.block_pool_id,
            ));
        }
        Ok(self.beat(effects))
    }

    fn refuse_copied_uuid(&self) -> Result<(), HdfsError> {
        if !self.guard_uuid || self.registration.uuid.is_empty() {
            return Ok(());
        }
        let live = if let Some(stub) = &self.live_stub {
            stub.clone()
        } else {
            crate::nn_blocks::fetch_live_nodes(&self.endpoint.rpc_address)?
        };
        if let Some(other) = crate::nn_blocks::uuid_conflict(
            &self.registration.uuid,
            &self.registration.ip_addr,
            self.registration.xfer_port,
            &live,
        ) {
            return Err(HdfsError::Protocol(format!(
                "refusing to register datanode uuid {} from {}:{} because it is live at {}:{}; a copied dnid would replace that node",
                self.registration.uuid,
                self.registration.ip_addr,
                self.registration.xfer_port,
                other.ip,
                other.xfer_port
            )));
        }
        Ok(())
    }

    fn ensure_adopted_volume(&self) -> Result<(), HdfsError> {
        if self.adopted_cluster_id.is_empty() && self.adopted_pools.is_empty() {
            return Ok(());
        }
        if self.registration.cluster_id != self.adopted_cluster_id {
            return Err(HdfsError::Protocol(format!(
                "adopted clusterID {} does not match the NameNode clusterID {}",
                self.adopted_cluster_id, self.registration.cluster_id
            )));
        }
        if !self
            .adopted_pools
            .iter()
            .any(|id| id == &self.registration.block_pool_id)
        {
            return Err(HdfsError::Protocol(format!(
                "adopted block pools do not include the NameNode block pool {}",
                self.registration.block_pool_id
            )));
        }
        Ok(())
    }

    fn blocks_for_report(&self, blocks: &[ReportedBlock]) -> Vec<ReportedBlock> {
        let pool = &self.registration.block_pool_id;
        if pool.is_empty() {
            return Vec::new();
        }
        blocks
            .iter()
            .filter(|block| block.block_pool_id == *pool)
            .cloned()
            .collect()
    }

    /// Incremental report, if any, then `sendHeartbeat`.
    ///
    /// Hadoop 3.5.0 `BPServiceActor.offerService` updates the actor state
    /// when the heartbeat reports a new HA role. Registration schedules a
    /// full block report (`scheduleBlockReport`), and the offer loop sends
    /// a heartbeat before a due report so `heartbeatedSinceFailover` is
    /// set first (HDFS-6772). After this NameNode becomes active, the
    /// caller sends that report on the same heartbeat so stale storages
    /// clear without waiting for `dfs.blockreport.intervalMsec`.
    pub fn heartbeat(
        &mut self,
        stats: &StorageStats,
        events: &[BlockEvent],
    ) -> Result<ActorBeat, HdfsError> {
        if !self.started {
            return Err(HdfsError::Protocol(format!(
                "{} has not registered",
                self.endpoint.rpc_address
            )));
        }
        if !events.is_empty() {
            self.send_incremental(events)?;
        }
        let previous = self.role;
        let request = encode_heartbeat(&self.registration, stats);
        self.status.note_heartbeat_sent(&self.endpoint.rpc_address);
        let response = decode_heartbeat(&self.rpc.call("sendHeartbeat", &request)?)?;
        let (role, txid) = ha_role(&response.ha_status);
        self.role = role;
        self.txid = txid;
        self.status
            .note_heartbeat_response(&self.endpoint.rpc_address, role);
        let became_active = role == HaRole::Active && previous != HaRole::Active;
        if !self.announced_heartbeat {
            self.announced_heartbeat = true;
            info!(
                namenode = %self.endpoint.rpc_address,
                role = ?self.role,
                "first heartbeat sent"
            );
        }
        let handler = CommandHandler::new();
        let mut effects = Vec::with_capacity(response.cmds.len());
        let mut reregister = false;
        for cmd in &response.cmds {
            let effect =
                handler.dispatch_for_pool(cmd, stats.blocks, &self.registration.block_pool_id);
            if effect == CommandEffect::Reregister {
                reregister = true;
            }
            effects.push(effect);
        }
        if reregister {
            self.register()?;
        }
        let mut beat = self.beat(effects);
        // First heartbeat to an active NameNode, or the heartbeat that sees
        // standby become active: send a full report after this heartbeat.
        beat.report_after_active = became_active || reregister;
        Ok(beat)
    }

    #[must_use]
    pub fn registration(&self) -> &Registration {
        &self.registration
    }

    /// Tell the NameNode that lease recovery finished at `new_length`.
    pub fn commit_block_synchronization(
        &mut self,
        pool_id: &str,
        block_id: u64,
        generation: u64,
        new_generation: u64,
        new_length: u64,
    ) -> Result<(), HdfsError> {
        let request = encode_commit_block_synchronization(
            &self.registration,
            pool_id,
            block_id,
            generation,
            new_generation,
            new_length,
        );
        decode_commit_ack(&self.rpc.call("commitBlockSynchronization", &request)?)
    }

    /// Tell the NameNode that multi-replica recovery or truncate finished.
    #[allow(clippy::too_many_arguments)]
    pub fn commit_block_synchronization_targets(
        &mut self,
        pool_id: &str,
        block_id: u64,
        generation: u64,
        new_generation: u64,
        new_length: u64,
        targets: &[hdfs_proto::vendor::hadoop::hdfs::DatanodeIdProto],
        storages: &[String],
    ) -> Result<(), HdfsError> {
        let request = crate::messages::encode_commit_block_synchronization_targets(
            pool_id,
            block_id,
            generation,
            new_generation,
            new_length,
            targets,
            storages,
        );
        decode_commit_ack(&self.rpc.call("commitBlockSynchronization", &request)?)
    }

    /// Tell the NameNode that all DataNodes lacked a non-empty replica so
    /// the recovering block can be deleted (`BlockRecoveryWorker.java:207`).
    pub fn commit_block_synchronization_delete(
        &mut self,
        pool_id: &str,
        block_id: u64,
        generation: u64,
        new_generation: u64,
    ) -> Result<(), HdfsError> {
        let request = crate::messages::encode_commit_block_synchronization_delete(
            pool_id,
            block_id,
            generation,
            new_generation,
        );
        decode_commit_ack(&self.rpc.call("commitBlockSynchronization", &request)?)
    }

    pub fn report_bad_blocks(
        &mut self,
        bad_blocks: &[crate::replica::BadBlockReport],
    ) -> Result<(), HdfsError> {
        if bad_blocks.is_empty() {
            return Ok(());
        }
        let request = crate::messages::encode_report_bad_blocks(&self.registration, bad_blocks);
        crate::messages::decode_report_bad_blocks_ack(&self.rpc.call("reportBadBlocks", &request)?)
    }

    pub fn error_report(&mut self, error_code: u32, msg: &str) -> Result<(), HdfsError> {
        let request = crate::messages::encode_error_report(&self.registration, error_code, msg);
        crate::messages::decode_error_report_ack(&self.rpc.call("errorReport", &request)?)
    }

    pub fn send_incremental(&mut self, events: &[BlockEvent]) -> Result<(), HdfsError> {
        let mine: Vec<BlockEvent> = events
            .iter()
            .filter(|event| event.block_pool_id == self.registration.block_pool_id)
            .cloned()
            .collect();
        if mine.is_empty() {
            return Ok(());
        }
        let ibr_started = Instant::now();
        let request = encode_incremental(&self.registration, &mine)?;
        decode_incremental_ack(&self.rpc.call("blockReceivedAndDeleted", &request)?)?;
        self.metrics
            .record_incremental_block_report(&rpc_suffix(&self.endpoint), ibr_started.elapsed());
        Ok(())
    }

    fn register(&mut self) -> Result<(), HdfsError> {
        let response = decode_register(
            &self
                .rpc
                .call("registerDatanode", &encode_register(&self.registration))?,
        )?;
        apply_register_response(&mut self.registration, &response);
        self.status.note_registration(
            &self.endpoint.rpc_address,
            &self.registration.block_pool_id,
            &self.registration.cluster_id,
        );
        Ok(())
    }

    fn beat(&self, effects: Vec<CommandEffect>) -> ActorBeat {
        ActorBeat {
            nameservice: self.endpoint.nameservice.clone(),
            namenode_id: self.endpoint.namenode_id.clone(),
            rpc_address: self.endpoint.rpc_address.clone(),
            role: self.role,
            txid: self.txid,
            effects,
            report_after_active: false,
        }
    }
}

/// Both NameNodes. Actors run one after another; each has its own RPC client.
#[derive(Debug)]
pub struct BpOfferService<C> {
    actors: Vec<BpServiceActor<C>>,
}

impl<C: NamenodeRpc> BpOfferService<C> {
    #[must_use]
    pub fn new(actors: Vec<BpServiceActor<C>>) -> Self {
        Self { actors }
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.actors.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.actors.is_empty()
    }

    pub fn startup(&mut self) -> Result<Vec<ActorBeat>, HdfsError> {
        let mut beats = Vec::with_capacity(self.actors.len());
        for actor in &mut self.actors {
            beats.push(actor.startup()?);
        }
        Ok(beats)
    }

    /// The same storage stats and block events are sent to every NameNode.
    pub fn heartbeat_round(
        &mut self,
        stats: &StorageStats,
        events: &[BlockEvent],
    ) -> Result<Vec<ActorBeat>, HdfsError> {
        let mut beats = Vec::with_capacity(self.actors.len());
        for actor in &mut self.actors {
            beats.push(actor.heartbeat(stats, events)?);
        }
        Ok(beats)
    }
}

/// `BPServiceActor.getRpcMetricSuffix`: `nameservice-nnid` when both are set.
#[must_use]
pub fn rpc_suffix(endpoint: &NamenodeEndpoint) -> String {
    match (
        endpoint.nameservice.is_empty(),
        endpoint.namenode_id.is_empty(),
    ) {
        (true, true) => String::new(),
        (true, false) => endpoint.namenode_id.clone(),
        (false, true) => endpoint.nameservice.clone(),
        (false, false) => format!("{}-{}", endpoint.nameservice, endpoint.namenode_id),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorBeat {
    pub nameservice: String,
    pub namenode_id: String,
    pub rpc_address: String,
    pub role: HaRole,
    pub txid: u64,
    pub effects: Vec<CommandEffect>,
    /// Send a full block report after this heartbeat. Set when this
    /// NameNode became active, or when a register command ran.
    pub report_after_active: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use hdfs_proto::vendor::hadoop::hdfs::datanode::{
        block_command_proto, datanode_command_proto, BlockCommandProto, BlockReportResponseProto,
        DatanodeCommandProto, HeartbeatResponseProto, RegisterDatanodeRequestProto,
        RegisterDatanodeResponseProto,
    };
    use hdfs_proto::vendor::hadoop::hdfs::{
        nnha_status_heartbeat_proto, NamespaceInfoProto, NnhaStatusHeartbeatProto,
        StorageInfoProto, VersionResponseProto,
    };
    use prost::Message;

    use crate::messages::{BlockChange, BlockEvent, StorageStats};

    struct FakeNn {
        role: i32,
        txid: u64,
        cmds: Vec<DatanodeCommandProto>,
        calls: Vec<(String, Vec<u8>)>,
    }

    impl crate::rpc::NamenodeRpc for FakeNn {
        fn call(&mut self, method: &str, request: &[u8]) -> Result<Vec<u8>, HdfsError> {
            self.calls.push((method.to_string(), request.to_vec()));
            match method {
                "versionRequest" => Ok(VersionResponseProto {
                    info: NamespaceInfoProto {
                        build_version: "3.5.0".into(),
                        unused: 1,
                        block_pool_id: "BP-example".into(),
                        storage_info: StorageInfoProto {
                            layout_version: 0xffff_ff80,
                            namespce_id: 42,
                            cluster_id: "CID-example".into(),
                            c_time: 9,
                        },
                        software_version: "3.5.0".into(),
                        capabilities: None,
                        state: None,
                    },
                }
                .encode_to_vec()),
                "registerDatanode" => {
                    let req = RegisterDatanodeRequestProto::decode(request).unwrap();
                    Ok(RegisterDatanodeResponseProto {
                        registration: req.registration,
                    }
                    .encode_to_vec())
                }
                "blockReport" => Ok(BlockReportResponseProto { cmd: None }.encode_to_vec()),
                "blockReceivedAndDeleted" => Ok(
                    hdfs_proto::vendor::hadoop::hdfs::datanode::BlockReceivedAndDeletedResponseProto {}
                        .encode_to_vec(),
                ),
                "commitBlockSynchronization" => Ok(
                    hdfs_proto::vendor::hadoop::hdfs::datanode::CommitBlockSynchronizationResponseProto {}
                        .encode_to_vec(),
                ),
                "sendHeartbeat" => Ok(HeartbeatResponseProto {
                    cmds: self.cmds.clone(),
                    ha_status: NnhaStatusHeartbeatProto {
                        state: self.role,
                        txid: self.txid,
                    },
                    rolling_upgrade_status: None,
                    rolling_upgrade_status_v2: None,
                    full_block_report_lease_id: None,
                    is_slownode: None,
                }
                .encode_to_vec()),
                other => Err(HdfsError::Protocol(format!("unexpected method {other}"))),
            }
        }
    }

    fn actor(
        id: &str,
        addr: &str,
        role: i32,
        cmds: Vec<DatanodeCommandProto>,
    ) -> BpServiceActor<FakeNn> {
        let endpoint = NamenodeEndpoint {
            nameservice: "ns1".into(),
            namenode_id: id.into(),
            rpc_address: addr.into(),
        };
        let registration = Registration {
            ip_addr: "192.0.2.50".into(),
            hostname: "nodea.example".into(),
            uuid: "dn-nodea".into(),
            xfer_port: 9866,
            info_port: 9864,
            ipc_port: 9867,
            layout_version: 0,
            namespace_id: 0,
            cluster_id: String::new(),
            ctime: 0,
            block_pool_id: String::new(),
            storage_uuid: "ds-usb".into(),
            storage_type: 1,
        };
        BpServiceActor::new(
            endpoint,
            FakeNn {
                role,
                txid: 100,
                cmds,
                calls: Vec::new(),
            },
            registration,
        )
    }

    fn invalidate() -> DatanodeCommandProto {
        DatanodeCommandProto {
            cmd_type: datanode_command_proto::Type::BlockCommand as i32,
            balancer_cmd: None,
            blk_cmd: Some(BlockCommandProto {
                action: block_command_proto::Action::Invalidate as i32,
                block_pool_id: "BP-example".into(),
                blocks: Vec::new(),
                targets: Vec::new(),
                target_storage_uuids: Vec::new(),
                target_storage_types: Vec::new(),
            }),
            recovery_cmd: None,
            finalize_cmd: None,
            key_update_cmd: None,
            register_cmd: None,
            blk_id_cmd: None,
            blk_ec_reconstruction_cmd: None,
        }
    }

    #[test]
    fn both_namenodes_get_register_heartbeat_and_an_empty_report() {
        let mut offer = BpOfferService::new(vec![
            actor(
                "nn1",
                "192.0.2.41:8020",
                nnha_status_heartbeat_proto::State::Active as i32,
                Vec::new(),
            ),
            actor(
                "nn2",
                "192.0.2.42:8020",
                nnha_status_heartbeat_proto::State::Standby as i32,
                vec![invalidate()],
            ),
        ]);
        offer.startup().unwrap();
        let stats = StorageStats {
            capacity: 1_000,
            dfs_used: 0,
            remaining: 1_000,
            block_pool_used: 0,
            blocks: 0,
            xmits_in_progress: 0,
            xceiver_count: 0,
            ..StorageStats::default()
        };
        let event = BlockEvent {
            block_id: 7,
            generation: 1001,
            num_bytes: 4,
            change: BlockChange::Received,
            block_pool_id: "BP-example".into(),
        };
        let beats = offer.heartbeat_round(&stats, &[event]).unwrap();
        assert_eq!(beats[0].role, HaRole::Active);
        assert_eq!(beats[0].rpc_address, "192.0.2.41:8020");
        assert_eq!(beats[0].txid, 100);
        assert!(beats[0].effects.is_empty());
        assert_eq!(beats[1].role, HaRole::Standby);
        assert_eq!(
            beats[1].effects,
            vec![CommandEffect::NoopEmptyDisk {
                action: "INVALIDATE"
            }]
        );

        for actor in &offer.actors {
            let methods: Vec<&str> = actor.rpc.calls.iter().map(|(m, _)| m.as_str()).collect();
            assert_eq!(
                methods,
                [
                    "versionRequest",
                    "registerDatanode",
                    "blockReport",
                    "blockReceivedAndDeleted",
                    "sendHeartbeat",
                ]
            );
            let report =
                hdfs_proto::vendor::hadoop::hdfs::datanode::BlockReportRequestProto::decode(
                    actor.rpc.calls[2].1.as_slice(),
                )
                .unwrap();
            assert_eq!(report.block_pool_id, "BP-example");
            assert!(report.reports[0].blocks.is_empty());
            assert_eq!(report.context.as_ref().unwrap().cur_rpc, 0);
            let heartbeat =
                hdfs_proto::vendor::hadoop::hdfs::datanode::HeartbeatRequestProto::decode(
                    actor.rpc.calls[4].1.as_slice(),
                )
                .unwrap();
            assert_eq!(heartbeat.registration.datanode_id.xfer_port, 9866);
            assert_eq!(heartbeat.registration.storage_info.namespce_id, 42);
            assert_eq!(heartbeat.reports[0].capacity, Some(1_000));
            let incremental = hdfs_proto::vendor::hadoop::hdfs::datanode::BlockReceivedAndDeletedRequestProto::decode(
                actor.rpc.calls[3].1.as_slice(),
            )
            .unwrap();
            assert_eq!(incremental.blocks[0].blocks[0].block.block_id, 7);
            assert_eq!(incremental.blocks[0].blocks[0].block.num_bytes, Some(4));
        }
    }

    #[test]
    fn incremental_report_is_not_sent_to_another_pool() {
        let mut actor = actor(
            "nn1",
            "192.0.2.41:8020",
            nnha_status_heartbeat_proto::State::Active as i32,
            Vec::new(),
        );
        actor.startup().unwrap();
        let foreign = BlockEvent {
            block_id: 9,
            generation: 3,
            num_bytes: 4,
            change: BlockChange::Received,
            block_pool_id: "BP-other".into(),
        };
        let stats = StorageStats::default();
        actor.heartbeat(&stats, &[foreign]).unwrap();
        assert!(actor
            .rpc
            .calls
            .iter()
            .all(|(method, _)| method != "blockReceivedAndDeleted"));
        let owned = BlockEvent {
            block_id: 9,
            generation: 3,
            num_bytes: 4,
            change: BlockChange::Received,
            block_pool_id: "BP-example".into(),
        };
        actor.heartbeat(&stats, &[owned]).unwrap();
        let incremental = actor
            .rpc
            .calls
            .iter()
            .rfind(|(method, _)| method == "blockReceivedAndDeleted")
            .unwrap();
        let decoded = hdfs_proto::vendor::hadoop::hdfs::datanode::BlockReceivedAndDeletedRequestProto::decode(
            incremental.1.as_slice(),
        )
        .unwrap();
        assert_eq!(decoded.block_pool_id, "BP-example");
        assert_eq!(decoded.blocks[0].blocks[0].block.block_id, 9);
    }

    #[test]
    fn startup_with_many_peer_replicas_does_not_read_them_before_register() {
        use std::sync::atomic::Ordering;

        let dir =
            std::env::temp_dir().join(format!("hdfs-rs-startup-peers-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("blocks")).unwrap();
        for id in 1..=40 {
            let name = format!("107374{id:04}");
            std::fs::write(dir.join("blocks").join(&name), b"AAAA").unwrap();
            std::fs::write(
                dir.join("blocks").join(format!("{name}.chk")),
                "gen=1001\nchecksum=CRC32\nbpc=512\nlen=4\ncrcs=9b0d08f1\n",
            )
            .unwrap();
        }
        let storage =
            crate::storage::BlockStorage::open(dir.to_string_lossy().to_string(), "CRC32C")
                .prepare()
                .unwrap();
        let replicas = crate::replica::ReplicaSet::new(storage);
        assert_eq!(replicas.untagged_ids().len(), 40);
        crate::data_xceiver::PEER_CONTENT_READS.store(0, Ordering::Relaxed);
        crate::nn_blocks::LISTING_WALKS.store(0, Ordering::Relaxed);
        let mut actor = actor(
            "nn1",
            "192.0.2.41:8020",
            nnha_status_heartbeat_proto::State::Active as i32,
            Vec::new(),
        );
        actor.startup_reporting(Some(&replicas)).unwrap();
        assert_eq!(
            crate::data_xceiver::PEER_CONTENT_READS.load(Ordering::Relaxed),
            0
        );
        assert_eq!(crate::nn_blocks::LISTING_WALKS.load(Ordering::Relaxed), 0);
        let methods: Vec<_> = actor
            .rpc
            .calls
            .iter()
            .map(|(method, _)| method.as_str())
            .collect();
        assert_eq!(
            methods,
            ["versionRequest", "registerDatanode", "blockReport"]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn heartbeat_that_sees_standby_become_active_asks_for_a_full_report() {
        let mut actor = actor(
            "nn2",
            "192.0.2.42:8020",
            nnha_status_heartbeat_proto::State::Standby as i32,
            Vec::new(),
        );
        actor.startup().unwrap();
        let stats = StorageStats::default();
        let standby = actor.heartbeat(&stats, &[]).unwrap();
        assert_eq!(standby.role, HaRole::Standby);
        assert!(
            !standby.report_after_active,
            "standby heartbeat asked for a full report"
        );
        actor.rpc.role = nnha_status_heartbeat_proto::State::Active as i32;
        let active = actor.heartbeat(&stats, &[]).unwrap();
        assert_eq!(active.role, HaRole::Active);
        assert!(
            active.report_after_active,
            "standby-to-active heartbeat did not ask for a full report"
        );
        let reports = actor
            .rpc
            .calls
            .iter()
            .filter(|(method, _)| method == "blockReport")
            .count();
        assert_eq!(reports, 1, "startup already sent the first report");
    }

    #[test]
    fn a_copied_uuid_that_is_live_elsewhere_is_not_registered() {
        let mut actor = actor(
            "nn1",
            "192.0.2.42:9866",
            nnha_status_heartbeat_proto::State::Active as i32,
            Vec::new(),
        );
        actor.guard_copied_uuid();
        actor.stub_live_nodes(vec![crate::nn_blocks::LiveNode {
            uuid: "dn-nodea".into(),
            ip: "192.0.2.43".into(),
            xfer_port: 9866,
        }]);
        let err = actor.startup().unwrap_err();
        let message = err.to_string();
        assert!(message.contains("copied dnid"), "{message}");
        assert!(actor
            .rpc
            .calls
            .iter()
            .all(|(method, _)| method != "registerDatanode"));
    }
}
