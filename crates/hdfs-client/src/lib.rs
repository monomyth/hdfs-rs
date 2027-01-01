#![forbid(unsafe_code)]

//! Hadoop 3.5.0 client for `hdfs dfs`, `dfsadmin`, `fsck`, and `haadmin`.
//!
//! Filesystem and admin calls use `ClientProtocol`. HA calls use
//! `HAServiceProtocol`. Block bytes go through [`Blocks`]. Short-circuit
//! reads open a local Unix domain socket when it is configured.

mod admin;
mod balancer;
mod blocks;
pub mod cache;
mod checksum;
pub mod crypto;
mod dfs;
pub mod ec;
mod fsck;
mod fsops;
mod ha;
mod kms_tls;
mod observer;
mod rpc;
mod short_circuit;
#[cfg(test)]
mod short_circuit_tests;
mod token;
mod transfer;
mod trash;
mod trash_time;

use hdfs_proto::{FileStatus, INodeKind};

pub use admin::{
    admin_text, block_pool_id, dfsadmin_usage, get_blocks, live_balancer_nodes, parse_bandwidth,
    parse_quota_value, parse_storage_type, roll_edits_report, roll_edits_targets,
    set_balancer_bandwidth, upgrade_finalized, AdminAction, BlockCandidate, ReportFilter,
    RollFailure, RollReport, RollTarget, SafeMode, QUOTA_DONT_SET, QUOTA_RESET,
};
pub use balancer::{
    bytes_to_shed, choose_target, nodes_by_uuid, plan_utilization, BalancerNode, BalancerOptions,
    BalancerPolicy, UtilizationPlan,
};
pub use blocks::{BlockChecksum, BlockLoc, Blocks, DataNode, MemoryBlocks};
pub use cache::{
    add_cache_directive, add_cache_pool, list_cache_directives, list_cache_pools,
    modify_cache_directive, modify_cache_pool, remove_cache_directive, remove_cache_pool,
    CacheDirectiveInfo, CacheDirectiveStats, CachePoolInfo, CachePoolStats,
};
pub use dfs::{
    cat, format_entry, get, list_status, mkdir, put, put_with, read_locations, remove,
    set_replication, visible_file_length, Entry, Listing,
};
pub use ec::{
    add_ec_policies, disable_ec_policy, enable_ec_policy, get_ec_codecs, get_ec_policies,
    get_ec_policy, remove_ec_policy, set_ec_policy, unset_ec_policy, verify_cluster_setup,
};
pub use fsck::{
    fsck_exit_code, fsck_http, fsck_query, fsck_text, namenode_http_is_active, FsckOptions,
};
pub use fsops::{
    allow_snapshot, append_bytes, check_access, concat_files, content_summary, create_empty,
    create_snapshot, delete_snapshot, disallow_snapshot, file_checksum, file_checksum_with_mode,
    file_stat, fs_stats, get_acl_status, get_file_storage_policy_id, get_snapshot_diff_report,
    get_snapshot_diff_report_listing, get_snapshot_listing, get_snapshottable_dir_listing,
    get_storage_policies, get_storage_policy, get_xattrs, list_xattrs, modify_acl_entries,
    put_bytes, quota_usage, read_local, read_range, remove_acl, remove_acl_entries,
    remove_default_acl, remove_xattr, rename, rename_snapshot, resolved_file_checksum,
    satisfy_storage_policy, set_acl, set_owner, set_permission, set_storage_policy, set_times,
    set_xattr, truncate_file, unset_storage_policy, write_local, ContentSummary, FileChecksum,
    FsStats, QuotaUsage,
};
pub use ha::{ha_text, zkfc_graceful_failover, HaAction};
pub use observer::{
    is_observer_read_method, is_observer_retry_on_active, ObserverConfig, ObserverReadProxy,
    AUTO_MSYNC_PERIOD_DEFAULT_MS, OBSERVER_PROBE_RETRY_PERIOD_DEFAULT_MS,
};
pub use rpc::{
    call_active, AuthorityDial, Names, Peer, Rpc, CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION,
    HA_PROTOCOL, HA_PROTOCOL_VERSION, ZKFC_PROTOCOL, ZKFC_PROTOCOL_VERSION,
};
pub use short_circuit::{
    read_prefer_short_circuit, short_circuit_read_block, ShortCircuitClientConfig,
};
pub use token::{
    cancel_delegation_token, clear_delegation_token, get_delegation_token,
    install_delegation_token, renew_delegation_token, SerializedPqeToken,
};
pub use transfer::tcp_read_block;
pub use trash::{expunge, move_to_trash, trash_enabled};

#[must_use]
pub fn format_status_line(status: &FileStatus) -> String {
    match status.kind {
        INodeKind::Directory => format!("DIR\t{}", status.path),
        INodeKind::File => format!(
            "FILE\t{} bytes\trep={}\tblock={}\t{}",
            status.length, status.replication, status.block_size, status.path
        ),
        INodeKind::Symlink => format!("LINK\t{}", status.path),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hdfs_proto::vendor::hadoop::common::{GetServiceStatusResponseProto, HaServiceStateProto};
    use hdfs_proto::vendor::hadoop::hdfs::{
        datanode_info_proto, DatanodeReportTypeProto, GetDatanodeReportResponseProto,
        GetFsStatsResponseProto, SetSafeModeResponseProto,
    };
    use prost::Message;

    use crate::dfs::data_node;
    use crate::rpc::Seq;

    #[test]
    fn listing_line_covers_every_inode_kind() {
        let dir = FileStatus {
            path: "/a".into(),
            kind: INodeKind::Directory,
            length: 0,
            replication: 0,
            block_size: 0,
        };
        assert_eq!(format_status_line(&dir), "DIR\t/a");
        let file = FileStatus {
            path: "/a/f".into(),
            kind: INodeKind::File,
            length: 0,
            replication: 1,
            block_size: 134_217_728,
        };
        assert_eq!(
            format_status_line(&file),
            "FILE\t0 bytes\trep=1\tblock=134217728\t/a/f"
        );
        let link = FileStatus {
            path: "/a/l".into(),
            kind: INodeKind::Symlink,
            length: 0,
            replication: 0,
            block_size: 0,
        };
        assert_eq!(format_status_line(&link), "LINK\t/a/l");
    }

    #[test]
    fn dfsadmin_report_and_safemode_use_client_protocol() {
        let mut seq = Seq::new(|method, request| match method {
            "getFsStats" => Ok(GetFsStatsResponseProto {
                capacity: 100,
                used: 40,
                remaining: 60,
                under_replicated: 0,
                corrupt_blocks: 0,
                missing_blocks: 0,
                missing_repl_one_blocks: None,
                blocks_in_future: None,
                pending_deletion_blocks: None,
            }
            .encode_to_vec()),
            "getDatanodeReport" => {
                let req = hdfs_proto::vendor::hadoop::hdfs::GetDatanodeReportRequestProto::decode(
                    request,
                )
                .unwrap();
                let di = if req.r#type == DatanodeReportTypeProto::Live as i32 {
                    let mut node = data_node("192.0.2.50", 9866);
                    node.id.host_name = "nodea".into();
                    node.capacity = Some(100);
                    node.dfs_used = Some(40);
                    node.remaining = Some(60);
                    node.admin_state = Some(datanode_info_proto::AdminState::Normal as i32);
                    vec![node]
                } else {
                    Vec::new()
                };
                Ok(GetDatanodeReportResponseProto { di }.encode_to_vec())
            }
            "setSafeMode" => Ok(SetSafeModeResponseProto { result: false }.encode_to_vec()),
            "setReplication" => Err(hdfs_proto::HdfsError::Protocol("setReplication".into())),
            other => Err(hdfs_proto::HdfsError::Protocol(other.into())),
        });
        let client = "hdfs-rs";
        let mut names = Names {
            client_name: client,
            user: "hdfs",
            nameservice: "ns1",
            open_authority: None,
            direct: None,
            peers: &mut [Peer {
                id: "nn1".into(),
                nameservice: String::new(),
                rpc: &mut seq,
            }],
        };
        let report = admin_text(&mut names, AdminAction::Report(ReportFilter::default())).unwrap();
        assert!(report.contains("Under replicated blocks: 0"));
        assert!(report.contains("Missing blocks: 0"));
        assert!(report.contains("Blocks with corrupt replicas: 0"));
        assert!(report.contains("Name: 192.0.2.50:9866 (nodea)"));
        assert!(report.contains("Decommission Status : Normal"));
        assert!(report.contains("Configured Capacity: 100 (100 B)"));
        assert!(report.contains("DFS Used%: 40.00%"));
        let mode = admin_text(&mut names, AdminAction::Safemode(SafeMode::Get)).unwrap();
        assert_eq!(mode, "Safe mode is OFF\n");
        assert!(!seq.calls.iter().any(|call| call == "setReplication"));
    }

    #[test]
    fn dfsadmin_refresh_save_topology_and_safemode_force_exit() {
        let mut seq = Seq::new(|method, request| match method {
            "refreshNodes" => {
                Ok(hdfs_proto::vendor::hadoop::hdfs::RefreshNodesResponseProto {}.encode_to_vec())
            }
            "saveNamespace" => {
                let req =
                    hdfs_proto::vendor::hadoop::hdfs::SaveNamespaceRequestProto::decode(request)
                        .unwrap();
                assert_eq!(req.time_window, Some(30));
                assert_eq!(req.tx_gap, Some(10));
                Ok(
                    hdfs_proto::vendor::hadoop::hdfs::SaveNamespaceResponseProto {
                        saved: Some(true),
                    }
                    .encode_to_vec(),
                )
            }
            "getDatanodeReport" => {
                let mut node = data_node("192.0.2.50", 9866);
                node.id.host_name = "nodea".into();
                node.location = Some("/rack1".into());
                node.admin_state = Some(datanode_info_proto::AdminState::Normal as i32);
                Ok(GetDatanodeReportResponseProto { di: vec![node] }.encode_to_vec())
            }
            "setSafeMode" => {
                let req =
                    hdfs_proto::vendor::hadoop::hdfs::SetSafeModeRequestProto::decode(request)
                        .unwrap();
                assert!(
                    req.action
                        == hdfs_proto::vendor::hadoop::hdfs::SafeModeActionProto::SafemodeForceExit
                            as i32
                        || req.action
                            == hdfs_proto::vendor::hadoop::hdfs::SafeModeActionProto::SafemodeGet
                                as i32,
                    "action {}",
                    req.action
                );
                Ok(SetSafeModeResponseProto { result: false }.encode_to_vec())
            }
            other => Err(hdfs_proto::HdfsError::Protocol(other.into())),
        });
        let mut names = Names {
            client_name: "hdfs-rs",
            user: "hdfs",
            nameservice: "ns1",
            open_authority: None,
            direct: None,
            peers: &mut [Peer {
                id: "nn1".into(),
                nameservice: String::new(),
                rpc: &mut seq,
            }],
        };
        assert_eq!(
            admin_text(&mut names, AdminAction::RefreshNodes).unwrap(),
            "Refresh nodes successful\n"
        );
        assert_eq!(
            admin_text(
                &mut names,
                AdminAction::SaveNamespace {
                    time_window: 30,
                    tx_gap: 10,
                    before_shutdown: false,
                },
            )
            .unwrap(),
            "Save namespace successful\n"
        );
        let topology = admin_text(&mut names, AdminAction::PrintTopology).unwrap();
        assert!(topology.contains("Rack: /rack1"), "{topology}");
        assert!(
            topology.contains("192.0.2.50:9866 (nodea) Normal"),
            "{topology}"
        );
        assert_eq!(
            admin_text(&mut names, AdminAction::Safemode(SafeMode::ForceExit)).unwrap(),
            "Safe mode is OFF\n"
        );
        assert_eq!(
            admin_text(&mut names, AdminAction::Safemode(SafeMode::Wait)).unwrap(),
            "Safe mode is OFF\n"
        );
    }

    #[test]
    fn dfsadmin_quota_commands_call_set_quota() {
        let mut seq = Seq::new(|method, request| match method {
            "setQuota" => {
                let req = hdfs_proto::vendor::hadoop::hdfs::SetQuotaRequestProto::decode(request)
                    .unwrap();
                assert_eq!(req.path, "/data");
                Ok(hdfs_proto::vendor::hadoop::hdfs::SetQuotaResponseProto {}.encode_to_vec())
            }
            other => Err(hdfs_proto::HdfsError::Protocol(other.into())),
        });
        let mut names = Names {
            client_name: "hdfs-rs",
            user: "hdfs",
            nameservice: "ns1",
            open_authority: None,
            direct: None,
            peers: &mut [Peer {
                id: "nn1".into(),
                nameservice: String::new(),
                rpc: &mut seq,
            }],
        };
        admin_text(
            &mut names,
            AdminAction::SetQuota {
                quota: 100,
                paths: vec!["/data".into()],
            },
        )
        .unwrap();
        admin_text(
            &mut names,
            AdminAction::ClrQuota {
                paths: vec!["/data".into()],
            },
        )
        .unwrap();
        admin_text(
            &mut names,
            AdminAction::SetSpaceQuota {
                quota: 2 * 1024 * 1024 * 1024,
                storage_type: None,
                paths: vec!["/data".into()],
            },
        )
        .unwrap();
        admin_text(
            &mut names,
            AdminAction::ClrSpaceQuota {
                storage_type: None,
                paths: vec!["/data".into()],
            },
        )
        .unwrap();
        assert_eq!(
            seq.calls.iter().filter(|call| *call == "setQuota").count(),
            4
        );
    }

    #[test]
    fn roll_edits_calls_the_active_roll_rpc_and_prints_the_txid() {
        let mut standby = Seq::new(|method, _| {
            assert_eq!(method, "getHAServiceState");
            Ok(service_status(HaServiceStateProto::Standby))
        });
        let mut active = Seq::new(|method, request| match method {
            "getHAServiceState" => Ok(service_status(HaServiceStateProto::Active)),
            "rollEdits" => {
                let _request =
                    hdfs_proto::vendor::hadoop::hdfs::RollEditsRequestProto::decode(request)
                        .unwrap();
                Ok(roll_response(9001))
            }
            other => Err(hdfs_proto::HdfsError::Protocol(other.into())),
        });
        let client = "hdfs-rs";
        let mut names = Names {
            client_name: client,
            user: "hdfs",
            nameservice: "ns1",
            open_authority: None,
            direct: None,
            peers: &mut [
                Peer {
                    id: "nn2".into(),
                    nameservice: String::new(),
                    rpc: &mut standby,
                },
                Peer {
                    id: "nn1".into(),
                    nameservice: String::new(),
                    rpc: &mut active,
                },
            ],
        };
        let report = roll_edits_report(&mut names).unwrap();
        assert_eq!(
            report.text,
            "Successfully rolled edit logs.\nNew segment starts at txid 9001\n"
        );
        assert!(report.warnings.is_empty());
        assert_eq!(standby.calls, vec!["getHAServiceState".to_string()]);
        assert_eq!(
            active.calls,
            vec!["getHAServiceState".to_string(), "rollEdits".to_string()]
        );
    }

    #[test]
    fn roll_edits_rolls_only_the_named_nameservice() {
        let extra = two_nameservices();
        let targets = roll_edits_targets("hdfs://green", "", &extra).unwrap();
        assert!(targets.iter().all(|target| target.nameservice == "green"));
        assert_eq!(
            targets
                .iter()
                .map(|target| target.address.as_str())
                .collect::<Vec<_>>(),
            vec!["192.0.2.2:8020", "192.0.2.3:8020"]
        );
        let targets = roll_edits_targets("hdfs://green/user", "", &extra).unwrap();
        assert_eq!(targets[0].address, "192.0.2.2:8020");

        let mut blue = Seq::new(|_, _| Ok(roll_response(111)));
        let mut green_standby = Seq::new(|method, _| {
            assert_eq!(method, "getHAServiceState");
            Ok(service_status(HaServiceStateProto::Standby))
        });
        let mut green_active = Seq::new(|method, _| match method {
            "getHAServiceState" => Ok(service_status(HaServiceStateProto::Active)),
            "rollEdits" => Ok(roll_response(9001)),
            other => Err(hdfs_proto::HdfsError::Protocol(other.into())),
        });
        let client = "hdfs-rs";
        let mut names = Names {
            client_name: client,
            user: "hdfs",
            nameservice: "green",
            open_authority: None,
            direct: None,
            peers: &mut [
                Peer {
                    id: "nn1".into(),
                    nameservice: "blue".into(),
                    rpc: &mut blue,
                },
                Peer {
                    id: "nn1".into(),
                    nameservice: "green".into(),
                    rpc: &mut green_standby,
                },
                Peer {
                    id: "nn2".into(),
                    nameservice: "green".into(),
                    rpc: &mut green_active,
                },
            ],
        };
        let report = roll_edits_report(&mut names).unwrap();
        assert_eq!(
            report.text,
            "Successfully rolled edit logs.\nNew segment starts at txid 9001\n"
        );
        assert!(blue.calls.is_empty());
        assert_eq!(green_standby.calls, vec!["getHAServiceState".to_string()]);
        assert_eq!(
            green_active.calls,
            vec!["getHAServiceState".to_string(), "rollEdits".to_string()]
        );
    }

    #[test]
    fn roll_edits_refuses_when_no_nameservice_is_named() {
        let extra = two_nameservices();
        let err = roll_edits_targets("file:///", "", &extra).unwrap_err();
        assert!(err.to_string().contains("does not name"), "{err}");
        let physical = roll_edits_targets("hdfs://other:8020", "", &extra).unwrap();
        assert_eq!(physical[0].address, "other:8020");
        assert!(physical[0].nameservice.is_empty());
        let mut one = extra.clone();
        one.insert("dfs.nameservices".into(), "green".into());
        let err = roll_edits_targets("file:///", "", &one).unwrap_err();
        assert!(err.to_string().contains("does not name"), "{err}");
        let targets = roll_edits_targets("hdfs://blue-nn:8020", "", &one).unwrap();
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[0].address, "blue-nn:8020");
        assert!(targets[0].nameservice.is_empty());
        assert_ne!(targets[0].address, "192.0.2.2:8020");
    }

    #[test]
    fn roll_edits_rolls_a_standalone_namenode_when_ha_is_disabled() {
        let mut nn = Seq::new(|method, _| match method {
            "getHAServiceState" => Err(hdfs_proto::HdfsError::Remote {
                class: "org.apache.hadoop.ha.ServiceFailedException".into(),
                message: "HA for namenode is not enabled".into(),
            }),
            "rollEdits" => Ok(roll_response(5)),
            other => Err(hdfs_proto::HdfsError::Protocol(other.into())),
        });
        let client = "hdfs-rs";
        let mut names = Names {
            client_name: client,
            user: "hdfs",
            nameservice: "",
            open_authority: None,
            direct: None,
            peers: &mut [Peer {
                id: "nn".into(),
                nameservice: String::new(),
                rpc: &mut nn,
            }],
        };
        let report = roll_edits_report(&mut names).unwrap();
        assert_eq!(
            report.text,
            "Successfully rolled edit logs.\nNew segment starts at txid 5\n"
        );
        assert_eq!(
            nn.calls,
            vec!["getHAServiceState".to_string(), "rollEdits".to_string()]
        );
    }

    #[test]
    fn roll_edits_uses_a_host_in_fs_default_fs_when_no_nameservice_is_configured() {
        let targets =
            roll_edits_targets("hdfs://nn:9000", "", &std::collections::BTreeMap::new()).unwrap();
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[0].address, "nn:9000");
        assert!(targets[0].nameservice.is_empty());
    }

    #[test]
    fn roll_edits_fails_over_a_restarting_peer_and_rejects_a_missing_txid() {
        let mut restarting = Seq::new(|method, _| {
            assert_eq!(method, "getHAServiceState");
            Err(hdfs_proto::HdfsError::Remote {
                class: "org.apache.hadoop.ipc.RetriableException".into(),
                message: "Namenode is in startup mode".into(),
            })
        });
        let mut active = Seq::new(|method, _| match method {
            "getHAServiceState" => Ok(service_status(HaServiceStateProto::Active)),
            "rollEdits" => Ok(roll_response(9001)),
            other => Err(hdfs_proto::HdfsError::Protocol(other.into())),
        });
        let client = "hdfs-rs";
        let mut names = Names {
            client_name: client,
            user: "hdfs",
            nameservice: "green",
            open_authority: None,
            direct: None,
            peers: &mut [
                Peer {
                    id: "nn1".into(),
                    nameservice: "green".into(),
                    rpc: &mut restarting,
                },
                Peer {
                    id: "nn2".into(),
                    nameservice: "green".into(),
                    rpc: &mut active,
                },
            ],
        };
        let report = roll_edits_report(&mut names).unwrap();
        assert_eq!(
            report.text,
            "Successfully rolled edit logs.\nNew segment starts at txid 9001\n"
        );
        assert_eq!(restarting.calls, vec!["getHAServiceState".to_string()]);
        assert_eq!(
            active.calls,
            vec!["getHAServiceState".to_string(), "rollEdits".to_string()]
        );

        let mut lost = Seq::new(|method, _| match method {
            "getHAServiceState" => Ok(service_status(HaServiceStateProto::Active)),
            "rollEdits" => Err(hdfs_proto::HdfsError::Protocol("connection reset".into())),
            other => Err(hdfs_proto::HdfsError::Protocol(other.into())),
        });
        let mut other = Seq::new(|method, _| match method {
            "getHAServiceState" => Ok(service_status(HaServiceStateProto::Active)),
            "rollEdits" => Ok(roll_response(42)),
            other => Err(hdfs_proto::HdfsError::Protocol(other.into())),
        });
        let mut names = Names {
            client_name: client,
            user: "hdfs",
            nameservice: "green",
            open_authority: None,
            direct: None,
            peers: &mut [
                Peer {
                    id: "nn1".into(),
                    nameservice: "green".into(),
                    rpc: &mut lost,
                },
                Peer {
                    id: "nn2".into(),
                    nameservice: "green".into(),
                    rpc: &mut other,
                },
            ],
        };
        let err = roll_edits_report(&mut names).unwrap_err();
        assert!(err.to_string().contains("connection reset"), "{err}");
        assert!(!other.calls.iter().any(|call| call == "rollEdits"));

        let mut empty = Seq::new(|method, _| match method {
            "getHAServiceState" => Ok(service_status(HaServiceStateProto::Active)),
            "rollEdits" => Ok(Vec::new()),
            other => Err(hdfs_proto::HdfsError::Protocol(other.into())),
        });
        let mut names = Names {
            client_name: client,
            user: "hdfs",
            nameservice: "green",
            open_authority: None,
            direct: None,
            peers: &mut [Peer {
                id: "nn1".into(),
                nameservice: "green".into(),
                rpc: &mut empty,
            }],
        };
        let err = roll_edits_report(&mut names).unwrap_err();
        assert!(err.to_string().contains("segment txid"), "{err}");
        assert!(!err.to_string().contains("txid 0"), "{err}");
    }

    #[test]
    fn roll_edits_succeeds_when_a_standby_probe_times_out() {
        let mut silent = Seq::new(|method, _| {
            assert_eq!(method, "getHAServiceState");
            Err(hdfs_proto::HdfsError::from_io(&std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "Resource temporarily unavailable (os error 11)",
            )))
        });
        let mut active = Seq::new(|method, _| match method {
            "getHAServiceState" => Ok(service_status(HaServiceStateProto::Active)),
            "rollEdits" => Ok(roll_response(77)),
            other => Err(hdfs_proto::HdfsError::Protocol(other.into())),
        });
        let client = "hdfs-rs";
        let mut names = Names {
            client_name: client,
            user: "hdfs",
            nameservice: "ns1",
            open_authority: None,
            direct: None,
            peers: &mut [
                Peer {
                    id: "nn2".into(),
                    nameservice: "ns1".into(),
                    rpc: &mut silent,
                },
                Peer {
                    id: "nn1".into(),
                    nameservice: "ns1".into(),
                    rpc: &mut active,
                },
            ],
        };
        let report = roll_edits_report(&mut names).unwrap();
        assert_eq!(
            report.text,
            "Successfully rolled edit logs.\nNew segment starts at txid 77\n"
        );
        assert!(
            report
                .warnings
                .iter()
                .any(|warning| warning.contains("standby")),
            "{:?}",
            report.warnings
        );
        assert_eq!(silent.calls, vec!["getHAServiceState".to_string()]);
        assert_eq!(
            active.calls,
            vec!["getHAServiceState".to_string(), "rollEdits".to_string()]
        );
    }

    #[test]
    fn roll_edits_keeps_the_standby_warning_when_the_roll_fails() {
        let mut silent = Seq::new(|method, _| {
            assert_eq!(method, "getHAServiceState");
            Err(hdfs_proto::HdfsError::from_io(&std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "Resource temporarily unavailable (os error 11)",
            )))
        });
        let mut active = Seq::new(|method, _| match method {
            "getHAServiceState" => Ok(service_status(HaServiceStateProto::Active)),
            "rollEdits" => Err(hdfs_proto::HdfsError::Protocol("roll failed".into())),
            other => Err(hdfs_proto::HdfsError::Protocol(other.into())),
        });
        let client = "hdfs-rs";
        let mut names = Names {
            client_name: client,
            user: "hdfs",
            nameservice: "ns1",
            open_authority: None,
            direct: None,
            peers: &mut [
                Peer {
                    id: "nn2".into(),
                    nameservice: "ns1".into(),
                    rpc: &mut silent,
                },
                Peer {
                    id: "nn1".into(),
                    nameservice: "ns1".into(),
                    rpc: &mut active,
                },
            ],
        };
        let err = roll_edits_report(&mut names).unwrap_err();
        assert!(err.to_string().contains("roll failed"), "{err}");
        assert!(
            err.warnings
                .iter()
                .any(|warning| warning.contains("standby")),
            "{:?}",
            err.warnings
        );
        assert!(err.warnings.iter().any(|warning| warning.contains("nn2")));
        assert_eq!(
            active.calls,
            vec!["getHAServiceState".to_string(), "rollEdits".to_string()]
        );
    }

    #[test]
    fn roll_edits_does_not_roll_when_nobody_is_active() {
        let mut nn1 = Seq::new(|method, _| {
            assert_eq!(method, "getHAServiceState");
            Ok(service_status(HaServiceStateProto::Standby))
        });
        let mut nn2 = Seq::new(|method, _| {
            assert_eq!(method, "getHAServiceState");
            Err(hdfs_proto::HdfsError::from_io(&std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "Resource temporarily unavailable (os error 11)",
            )))
        });
        let client = "hdfs-rs";
        let mut names = Names {
            client_name: client,
            user: "hdfs",
            nameservice: "ns1",
            open_authority: None,
            direct: None,
            peers: &mut [
                Peer {
                    id: "nn1".into(),
                    nameservice: "ns1".into(),
                    rpc: &mut nn1,
                },
                Peer {
                    id: "nn2".into(),
                    nameservice: "ns1".into(),
                    rpc: &mut nn2,
                },
            ],
        };
        let err = roll_edits_report(&mut names).unwrap_err();
        assert!(err.to_string().contains("no active namenode"), "{err}");
        assert!(!nn1.calls.iter().any(|call| call == "rollEdits"));
        assert!(!nn2.calls.iter().any(|call| call == "rollEdits"));
    }

    fn service_status(state: HaServiceStateProto) -> Vec<u8> {
        hdfs_proto::vendor::hadoop::hdfs::HaServiceStateResponseProto {
            state: state as i32,
        }
        .encode_to_vec()
    }

    fn roll_response(txid: u64) -> Vec<u8> {
        hdfs_proto::vendor::hadoop::hdfs::RollEditsResponseProto {
            new_segment_tx_id: txid,
        }
        .encode_to_vec()
    }

    fn two_nameservices() -> std::collections::BTreeMap<String, String> {
        let mut extra = std::collections::BTreeMap::new();
        extra.insert("dfs.nameservices".into(), "blue,green".into());
        extra.insert("dfs.ha.namenodes.blue".into(), "nn1".into());
        extra.insert(
            "dfs.namenode.rpc-address.blue.nn1".into(),
            "192.0.2.10:8020".into(),
        );
        extra.insert("dfs.ha.namenodes.green".into(), "nn1,nn2".into());
        extra.insert(
            "dfs.namenode.rpc-address.green.nn1".into(),
            "192.0.2.2:8020".into(),
        );
        extra.insert(
            "dfs.namenode.rpc-address.green.nn2".into(),
            "192.0.2.3:8020".into(),
        );
        extra
    }

    #[test]
    fn fsck_status_follows_missing_and_corrupt_counts() {
        let mut healthy = stats_peer(0, 3, 0);
        let mut names = Names {
            client_name: "hdfs-rs",
            user: "hdfs",
            nameservice: "ns1",
            open_authority: None,
            direct: None,
            peers: &mut [Peer {
                id: "nn1".into(),
                nameservice: String::new(),
                rpc: &mut healthy,
            }],
        };
        let text = fsck_text(
            &mut names,
            &FsckOptions {
                path: "/".into(),
                ..FsckOptions::default()
            },
        )
        .unwrap();
        assert!(text.contains("Status: HEALTHY"));
        assert!(text.contains("Under-replicated blocks:\t3"));
        assert!(text.contains("Missing blocks:\t0"));
    }

    #[test]
    fn fsck_is_corrupt_when_blocks_are_missing() {
        let mut corrupt = stats_peer(2, 0, 1);
        let mut names = Names {
            client_name: "hdfs-rs",
            user: "hdfs",
            nameservice: "ns1",
            open_authority: None,
            direct: None,
            peers: &mut [Peer {
                id: "nn1".into(),
                nameservice: String::new(),
                rpc: &mut corrupt,
            }],
        };
        let text = fsck_text(
            &mut names,
            &FsckOptions {
                path: "/".into(),
                ..FsckOptions::default()
            },
        )
        .unwrap();
        assert!(text.contains("Status: CORRUPT"));
        assert!(text.contains("Missing blocks:\t2"));
        assert!(text.contains("Corrupt blocks:\t1"));
        assert!(text.contains("/bad"));
    }

    fn stats_peer(missing: u64, under: u64, corrupt: u64) -> Seq {
        Seq::new(move |method, _| match method {
            "getContentSummary" => Ok(
                hdfs_proto::vendor::hadoop::hdfs::GetContentSummaryResponseProto {
                    summary: hdfs_proto::vendor::hadoop::hdfs::ContentSummaryProto {
                        length: 0,
                        file_count: 4,
                        directory_count: 2,
                        quota: u64::MAX,
                        space_consumed: 0,
                        space_quota: u64::MAX,
                        type_quota_infos: None,
                        snapshot_length: None,
                        snapshot_file_count: None,
                        snapshot_directory_count: None,
                        snapshot_space_consumed: None,
                        erasure_coding_policy: None,
                    },
                }
                .encode_to_vec(),
            ),
            "getFsStats" => Ok(GetFsStatsResponseProto {
                capacity: 1,
                used: 1,
                remaining: 0,
                under_replicated: under,
                corrupt_blocks: corrupt,
                missing_blocks: missing,
                missing_repl_one_blocks: None,
                blocks_in_future: None,
                pending_deletion_blocks: None,
            }
            .encode_to_vec()),
            "listCorruptFileBlocks" => {
                let files = if corrupt > 0 {
                    vec!["/bad".into()]
                } else {
                    Vec::new()
                };
                Ok(
                    hdfs_proto::vendor::hadoop::hdfs::ListCorruptFileBlocksResponseProto {
                        corrupt: hdfs_proto::vendor::hadoop::hdfs::CorruptFileBlocksProto {
                            files,
                            cookie: String::new(),
                        },
                    }
                    .encode_to_vec(),
                )
            }
            other => Err(hdfs_proto::HdfsError::Protocol(other.into())),
        })
    }

    #[test]
    fn haadmin_prints_each_namenode_and_skips_a_standby_for_client_calls() {
        let mut nn1 = ha_peer(HaServiceStateProto::Active);
        let mut nn2 = ha_peer(HaServiceStateProto::Standby);
        let text = ha_text(
            &mut [
                Peer {
                    id: "nn1".into(),
                    nameservice: String::new(),
                    rpc: &mut nn1,
                },
                Peer {
                    id: "nn2".into(),
                    nameservice: String::new(),
                    rpc: &mut nn2,
                },
            ],
            &HaAction::ServiceState { id: None },
        )
        .unwrap();
        assert_eq!(text, "nn1 : active\nnn2 : standby\n");

        let one = ha_text(
            &mut [Peer {
                id: "nn2".into(),
                nameservice: String::new(),
                rpc: &mut nn2,
            }],
            &HaAction::ServiceState {
                id: Some("nn2".into()),
            },
        )
        .unwrap();
        assert_eq!(one, "standby\n");

        let mut standby = Seq::new(|_, _| {
            Err(hdfs_proto::HdfsError::Remote {
                class: "org.apache.hadoop.ipc.StandbyException".into(),
                message: "standby".into(),
            })
        });
        let mut active = Seq::new(|method, _| match method {
            "getListing" => Ok(hdfs_proto::vendor::hadoop::hdfs::GetListingResponseProto {
                dir_list: Some(hdfs_proto::vendor::hadoop::hdfs::DirectoryListingProto {
                    partial_listing: Vec::new(),
                    remaining_entries: 0,
                }),
            }
            .encode_to_vec()),
            other => Err(hdfs_proto::HdfsError::Protocol(other.into())),
        });
        let listing = list_status(
            &mut Names {
                client_name: "hdfs-rs",
                user: "hdfs",
                nameservice: "ns1",
                open_authority: None,
                direct: None,
                peers: &mut [
                    Peer {
                        id: "nn2".into(),
                        nameservice: String::new(),
                        rpc: &mut standby,
                    },
                    Peer {
                        id: "nn1".into(),
                        nameservice: String::new(),
                        rpc: &mut active,
                    },
                ],
            },
            "/",
        )
        .unwrap();
        assert!(listing.entries.is_empty());
        assert_eq!(standby.calls, vec!["getListing".to_string()]);
        assert_eq!(active.calls, vec!["getListing".to_string()]);
    }

    fn ha_peer(state: HaServiceStateProto) -> Seq {
        Seq::new(move |method, _| match method {
            "getServiceStatus" => Ok(GetServiceStatusResponseProto {
                state: state as i32,
                ready_to_become_active: None,
                not_ready_reason: None,
            }
            .encode_to_vec()),
            other => Err(hdfs_proto::HdfsError::Protocol(other.into())),
        })
    }
}
