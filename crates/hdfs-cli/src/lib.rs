#![forbid(unsafe_code)]

//! `hdfs` command line. The binary name is `hdfs` so it can sit on `PATH` in
//! place of Hadoop's command.

mod acl_cli;
mod balancer;
mod cacheadmin;
mod connect;
mod crypto;
mod dfs;
mod dfs_fmt;
mod dfs_help;
mod dfsadmin;
mod ec;
mod fetchdt;
mod fsck;
mod getconf;
mod glob;
mod groups;
mod haadmin;
mod jmxget;
mod namenode_cmd;
mod oev;
mod oiv;
mod storagepolicies;
mod version;
mod webhdfs_cli;
mod xattr_cli;

use std::fs;
use std::io::{self, Write};
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};
use connect::{connect_client_peers, connect_peers, observer_config_from_extra, TcpBlocks};
use hdfs_client::{
    admin_text, cancel_delegation_token, fsck_exit_code, fsck_http, fsck_text,
    get_delegation_token, ha_text, namenode_http_is_active, renew_delegation_token,
    roll_edits_report, roll_edits_targets, zkfc_graceful_failover, AdminAction, AuthorityDial,
    HaAction, Names, Peer, Rpc, SerializedPqeToken, CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION,
    HA_PROTOCOL, HA_PROTOCOL_VERSION, ZKFC_PROTOCOL, ZKFC_PROTOCOL_VERSION,
};
use hdfs_config::{
    current_user_name, init_tracing, load_from_flags, report_warnings, to_json_pretty, ConfigFlags,
};
use hdfs_datanode::{namenode_endpoints, NamenodeEndpoint};
use hdfs_proto::HdfsError;
use prost::Message;

use dfs_help::help_text as hdfs_help;

pub use dfs::{dfs_needs_cluster, execute_dfs, follow_tail, parse_dfs, DfsOp, DfsOutput};

#[derive(Parser)]
#[command(
    name = "hdfs",
    version,
    about = "hdfs-rs filesystem and server commands"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Filesystem commands: -ls, -put, -get, -mkdir, -rm, -cat, -setrep, and the other Hadoop 3.5.0 verbs this client implements.
    Dfs {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 1..)]
        args: Vec<String>,
    },
    /// Format or initialize a NameNode (`-format [-force] [-nonInteractive] [-clusterid <id>]`).
    Namenode {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// Initialize a DataNode and return. Does not register with a NameNode.
    Datanode(ServerArgs),
    /// Initialize a JournalNode and return. Does not accept journal writes.
    Journalnode(ServerArgs),
    /// Administrator commands: -report, -safemode, -rollEdits, and quota commands.
    Dfsadmin {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// Transparent encryption zone commands (-createZone, -listZones, -getFileEncryptionInfo, -provisionTrash, -reencryptZone).
    Crypto {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// Erasure coding commands (-listPolicies, -listCodecs, -enablePolicy, -disablePolicy, -setPolicy, -getPolicy, -unsetPolicy, -verifyClusterSetup).
    Ec {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// Cache pool and cache directive commands (hdfs cacheadmin).
    #[command(disable_help_flag = true)]
    Cacheadmin {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    Storagepolicies {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// Filesystem check against the active NameNode HTTP `/fsck` endpoint.
    Fsck {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// Balance DataNode utilization. Hadoop 3.5.0 flags.
    Balancer {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// HA admin: service state, health, and manual transition.
    Haadmin {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// Fetch, renew, cancel, or print a PQE delegation token.
    Fetchdt {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// ZooKeeper failover controller. Does not format ZooKeeper.
    Zkfc {
        #[command(flatten)]
        server: ServerArgs,
        /// NameNode id of this host (`dfs.ha.namenode.id` when omitted).
        #[arg(long = "namenode-id", value_name = "ID")]
        namenode_id: Option<String>,
    },
    /// Configuration tools.
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
    /// Print version, git revision, and rustc target.
    Version,
    /// Read cluster configuration (`-namenodes`, `-nnRpcAddresses`, `-confKey`, ...).
    Getconf {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// Print Unix groups for one or more users.
    Groups {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// Dump Hadoop `/jmx` beans from a daemon HTTP port.
    Jmxget {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// Offline fsimage viewer (`-p XML|Delimited|FileDistribution`).
    Oiv {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// Offline edits viewer (`-p xml|stats`).
    Oev {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// List snapshottable directories.
    #[command(name = "lsSnapshottableDir")]
    LsSnapshottableDir,
    /// Print differences between two snapshots of a snapshottable directory.
    #[command(name = "snapshotDiff")]
    SnapshotDiff {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
}

#[derive(Args, Clone, Debug, PartialEq, Eq)]
pub(crate) struct ServerArgs {
    #[arg(long, value_name = "FILE")]
    config: Option<PathBuf>,
    #[arg(long = "core-site", value_name = "FILE")]
    core_site: Option<PathBuf>,
    #[arg(long = "hdfs-site", value_name = "FILE")]
    hdfs_site: Option<PathBuf>,
    #[arg(long = "no-drop-in")]
    no_drop_in: bool,
    #[arg(long = "allow-xml")]
    allow_xml: bool,
}

#[derive(Subcommand)]
enum ConfigCommand {
    /// Convert Hadoop XML configuration to JSON.
    Convert {
        #[arg(long, value_name = "FILE")]
        config: Option<PathBuf>,
        #[arg(long = "core-site", value_name = "FILE")]
        core_site: Option<PathBuf>,
        #[arg(long = "hdfs-site", value_name = "FILE")]
        hdfs_site: Option<PathBuf>,
        #[arg(long = "xml", value_name = "FILE")]
        xml: Vec<PathBuf>,
        #[arg(long, value_name = "FILE")]
        out: PathBuf,
        #[arg(long = "no-drop-in")]
        no_drop_in: bool,
        #[arg(long = "allow-xml")]
        allow_xml: bool,
    },
}

#[derive(Debug, thiserror::Error)]
pub enum CliError {
    #[error("{0}")]
    Usage(String),
    #[error(transparent)]
    Config(#[from] hdfs_config::ConfigError),
    #[error(transparent)]
    Hdfs(#[from] hdfs_proto::HdfsError),
    #[error(transparent)]
    Zkfc(#[from] hdfs_zkfc::ZkfcError),
    #[error("{0}")]
    Io(String),
    #[error("test failed")]
    TestFailed,
    #[error("fsck found a corrupt filesystem")]
    FsckCorrupt,
}

pub fn run() -> Result<(), CliError> {
    init_tracing();
    match Cli::parse().command {
        Command::Dfs { args } => {
            let op = parse_dfs(&args).map_err(CliError::Usage)?;
            if !dfs_needs_cluster(&op) {
                let text = match &op {
                    DfsOp::Help { commands } => {
                        hdfs_help(commands, true).map_err(CliError::Usage)?
                    }
                    DfsOp::Usage { commands } => {
                        hdfs_help(commands, false).map_err(CliError::Usage)?
                    }
                    _ => String::new(),
                };
                io::stdout()
                    .write_all(text.as_bytes())
                    .map_err(|err| CliError::Io(err.to_string()))?;
                return Ok(());
            }
            let webhdfs_auth = webhdfs_cli::detect_webhdfs_authority(&args).or_else(|| {
                load_from_flags(&ConfigFlags {
                    config: None,
                    core_site: None,
                    hdfs_site: None,
                    extra_xml: Vec::new(),
                    drop_in: true,
                    allow_xml: false,
                })
                .ok()
                .and_then(|l| {
                    webhdfs_cli::parse_webhdfs_uri(&l.settings.fs_default_fs).map(|(a, _)| a)
                })
            });
            if let Some(authority) = webhdfs_auth {
                let user = ha_login_user();
                let output = webhdfs_cli::execute_webhdfs(&op, &authority, &user)?;
                io::stdout()
                    .write_all(&output.stdout)
                    .map_err(|err| CliError::Io(err.to_string()))?;
                if output.code != 0 {
                    return Err(CliError::TestFailed);
                }
                return Ok(());
            }
            let (nameservice, endpoints, observer) = client_config_with_observer()?;
            let user = ha_login_user();
            let mut peers =
                connect_client_peers(&endpoints, &user, &nameservice, observer.as_ref())?;
            let client_name = format!("hdfs-rs-{}", std::process::id());
            let loaded = load_from_flags(&ConfigFlags {
                config: None,
                core_site: None,
                hdfs_site: None,
                extra_xml: Vec::new(),
                drop_in: true,
                allow_xml: false,
            })?;
            let mut blocks = TcpBlocks {
                checksum_mode: hdfs_proto::file_checksum::ChecksumCombineMode::from_config(
                    loaded
                        .extra
                        .get("dfs.checksum.combine.mode")
                        .map(String::as_str),
                ),
                client_name: client_name.clone(),
                short_circuit: hdfs_client::ShortCircuitClientConfig::from_extra(
                    &loaded.extra,
                    client_name.clone(),
                ),
            };
            let mut dial = authority_dial(user.clone());
            let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
            let output = execute_dfs(&op, &mut names, &mut blocks)?;
            io::stdout()
                .write_all(&output.stdout)
                .map_err(|err| CliError::Io(err.to_string()))?;
            if output.code != 0 {
                return Err(CliError::TestFailed);
            }
            if let DfsOp::Tail {
                path,
                follow: true,
                sleep_ms,
            } = &op
            {
                follow_tail(&mut names, &mut blocks, path, *sleep_ms, |chunk| {
                    io::stdout()
                        .write_all(chunk)
                        .map_err(|err| hdfs_proto::HdfsError::Protocol(err.to_string()))
                })?;
            }
            Ok(())
        }
        Command::Namenode { args } => namenode_cmd::run_namenode_command(&args),
        Command::Datanode(args) => run_datanode(&args),
        Command::Journalnode(args) => run_journalnode(&args),
        Command::Crypto { args } => {
            let (nameservice, endpoints, observer) = client_config_with_observer()?;
            let user = ha_login_user();
            let mut peers =
                connect_client_peers(&endpoints, &user, &nameservice, observer.as_ref())?;
            let client_name = format!("hdfs-rs-{}", std::process::id());
            let mut dial = authority_dial(user.clone());
            let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
            let out = crypto::execute(&mut names, &args)?;
            print!("{out}");
            Ok(())
        }
        Command::Cacheadmin { args } => {
            if let Some((out, err, code)) = cacheadmin::local_response(&args) {
                print!("{out}");
                eprint!("{err}");
                if code != 0 {
                    std::process::exit(code);
                }
                return Ok(());
            }
            let (nameservice, endpoints, observer) = client_config_with_observer()?;
            let user = ha_login_user();
            let mut peers =
                connect_client_peers(&endpoints, &user, &nameservice, observer.as_ref())?;
            let client_name = format!("hdfs-rs-{}", std::process::id());
            let mut dial = authority_dial(user.clone());
            let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
            let (out, err, code) = cacheadmin::execute(&mut names, &args);
            print!("{out}");
            eprint!("{err}");
            if code != 0 {
                std::process::exit(code);
            }
            Ok(())
        }
        Command::Ec { args } => {
            let (nameservice, endpoints, observer) = client_config_with_observer()?;
            let user = ha_login_user();
            let mut peers =
                connect_client_peers(&endpoints, &user, &nameservice, observer.as_ref())?;
            let client_name = format!("hdfs-rs-{}", std::process::id());
            let mut dial = authority_dial(user.clone());
            let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
            ec::run_ec(&mut names, &args)?;
            Ok(())
        }
        Command::Storagepolicies { args } => {
            let (nameservice, endpoints, observer) = client_config_with_observer()?;
            let user = ha_login_user();
            let mut peers =
                connect_client_peers(&endpoints, &user, &nameservice, observer.as_ref())?;
            let client_name = format!("hdfs-rs-{}", std::process::id());
            let mut dial = authority_dial(user.clone());
            let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
            let out = storagepolicies::execute(&mut names, &args)?;
            print!("{out}");
            Ok(())
        }
        Command::Dfsadmin { args } => {
            if maybe_direct_dfsadmin_command(&args)?.is_some() {
                return Ok(());
            }
            if args.first().map(String::as_str) == Some("-fetchImage") {
                return Err(CliError::Usage(
                    "-fetchImage requires NameNode HTTP GET /imagetransfer?getimage=1, which this NameNode does not serve"
                        .into(),
                ));
            }
            let mut action = dfsadmin::parse_dfsadmin(&args).map_err(CliError::Usage)?;
            if matches!(action, AdminAction::Help) {
                return print_text(&hdfs_client::dfsadmin_usage());
            }
            if matches!(action, AdminAction::RollEdits) {
                return roll_edits_command();
            }
            if let AdminAction::SaveNamespace {
                before_shutdown: true,
                time_window,
                tx_gap,
            } = &mut action
            {
                if *time_window == 0 && *tx_gap == 0 {
                    let (window, gap) = before_shutdown_checkpoint_limits()?;
                    *time_window = window;
                    *tx_gap = gap;
                }
            }
            let (nameservice, endpoints, observer) = client_config_with_observer()?;
            let user = ha_login_user();
            let mut peers =
                connect_client_peers(&endpoints, &user, &nameservice, observer.as_ref())?;
            let client_name = format!("hdfs-rs-{}", std::process::id());
            let mut dial = authority_dial(user.clone());
            let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
            let text = admin_text(&mut names, action)?;
            print_text(&text)
        }
        Command::Fsck { args } => run_fsck(&args),
        Command::Zkfc {
            server,
            namenode_id,
        } => run_zkfc(&server, namenode_id.as_deref()),
        Command::Balancer { args } => run_balancer_command(&args),
        Command::Haadmin { args } => run_haadmin(&args),
        Command::Fetchdt { args } => run_fetchdt(&args),
        Command::Version => print_text(&version::version_text()),
        Command::Getconf { args } => run_getconf(&args),
        Command::Groups { args } => run_groups(&args),
        Command::Jmxget { args } => run_jmxget(&args),
        Command::Oiv { args } => run_oiv(&args),
        Command::Oev { args } => run_oev(&args),
        Command::LsSnapshottableDir => run_ls_snapshottable_dir(),
        Command::SnapshotDiff { args } => run_snapshot_diff(&args),
        Command::Config {
            command:
                ConfigCommand::Convert {
                    config,
                    core_site,
                    hdfs_site,
                    xml,
                    out,
                    no_drop_in,
                    allow_xml,
                },
        } => {
            let loaded = load_from_flags(&ConfigFlags {
                config,
                core_site,
                hdfs_site,
                extra_xml: xml,
                drop_in: !no_drop_in,
                allow_xml,
            })?;
            report_warnings(&loaded.warnings);
            let text = to_json_pretty(&loaded)?;
            fs::write(&out, text)
                .map_err(|err| CliError::Io(format!("cannot write {}: {err}", out.display())))?;
            Ok(())
        }
    }
}

fn run_fsck(args: &[String]) -> Result<(), CliError> {
    let options = fsck::parse_fsck(args).map_err(CliError::Usage)?;
    let loaded = load_from_flags(&ConfigFlags {
        config: None,
        core_site: None,
        hdfs_site: None,
        extra_xml: Vec::new(),
        drop_in: true,
        allow_xml: false,
    })?;
    report_warnings(&loaded.warnings);
    let (nameservice, endpoints) = client_config()?;
    let user = ha_login_user();
    let default_http = loaded.extra.get("dfs.namenode.http-address").cloned();
    let targets = fsck::namenode_http_targets(&endpoints, &loaded.extra, default_http.as_deref());
    let mut http_error = None;
    for addr in &targets {
        if !namenode_http_is_active(addr) && targets.len() > 1 {
            continue;
        }
        match fsck_http(addr, &options, &user) {
            Ok(text) => {
                eprintln!("Connecting to namenode via http://{addr}/fsck");
                print_text(&text)?;
                return match fsck_exit_code(&text, options.list_corrupt) {
                    0 => Ok(()),
                    _ => Err(CliError::FsckCorrupt),
                };
            }
            Err(err) => http_error = Some(err),
        }
    }
    if options.delete || options.move_lost || options.list_corrupt || options.block_id.is_some() {
        let detail = http_error
            .map(|err| err.to_string())
            .unwrap_or_else(|| "no NameNode HTTP address responded".into());
        return Err(CliError::Hdfs(hdfs_proto::HdfsError::Protocol(format!(
            "hdfs fsck needs the active NameNode HTTP /fsck endpoint ({detail})"
        ))));
    }
    let mut peers = connect_peers(&endpoints, &user, CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION)?;
    let client_name = format!("hdfs-rs-{}", std::process::id());
    let mut dial = authority_dial(user.clone());
    let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
    let text = fsck_text(&mut names, &options)?;
    print_text(&text)?;
    match fsck_exit_code(&text, false) {
        0 => Ok(()),
        _ => Err(CliError::FsckCorrupt),
    }
}

fn maybe_direct_dfsadmin_command(args: &[String]) -> Result<Option<()>, CliError> {
    let Some(cmd) = args.first().map(String::as_str) else {
        return Ok(None);
    };
    match cmd {
        "-getBalancerBandwidth" => {
            get_balancer_bandwidth_command(args)?;
            Ok(Some(()))
        }
        "-refreshNamenodes" => {
            let target = args.get(1).ok_or_else(|| {
                CliError::Usage(
                    "usage: hdfs dfsadmin -refreshNamenodes <datanode_host:ipc_port>".into(),
                )
            })?;
            let mut rpc = dial_datanode(target)?;
            let _ = hdfs_client::Rpc::call(
                &mut rpc,
                "refreshNamenodes",
                &hdfs_proto::vendor::hadoop::hdfs::RefreshNamenodesRequestProto {}.encode_to_vec(),
            )?;
            print_text(&format!("Refresh namenodes successful for {target}\n"))?;
            Ok(Some(()))
        }
        "-deleteBlockPool" => {
            let (Some(target), Some(bpid)) = (args.get(1), args.get(2)) else {
                return Err(CliError::Usage(
                    "usage: hdfs dfsadmin -deleteBlockPool <datanode_host:ipc_port> <blockpool_id> [force]".into(),
                ));
            };
            let force = args.get(3).map(String::as_str) == Some("force");
            let mut rpc = dial_datanode(target)?;
            let _ = hdfs_client::Rpc::call(
                &mut rpc,
                "deleteBlockPool",
                &hdfs_proto::vendor::hadoop::hdfs::DeleteBlockPoolRequestProto {
                    block_pool: bpid.clone(),
                    force,
                }
                .encode_to_vec(),
            )?;
            print_text(&format!("Deleted block pool {bpid} on {target}\n"))?;
            Ok(Some(()))
        }
        "-shutdownDatanode" => {
            let target = args.get(1).ok_or_else(|| {
                CliError::Usage(
                    "usage: hdfs dfsadmin -shutdownDatanode <datanode_host:ipc_port> [upgrade]"
                        .into(),
                )
            })?;
            let for_upgrade = args.get(2).map(String::as_str) == Some("upgrade");
            let mut rpc = dial_datanode(target)?;
            let _ = hdfs_client::Rpc::call(
                &mut rpc,
                "shutdownDatanode",
                &hdfs_proto::vendor::hadoop::hdfs::ShutdownDatanodeRequestProto { for_upgrade }
                    .encode_to_vec(),
            )?;
            print_text(&format!(
                "Submitted a shutdown request for datanode {target}\n"
            ))?;
            Ok(Some(()))
        }
        "-evictWriters" => {
            let target = args.get(1).ok_or_else(|| {
                CliError::Usage(
                    "usage: hdfs dfsadmin -evictWriters <datanode_host:ipc_port>".into(),
                )
            })?;
            let mut rpc = dial_datanode(target)?;
            let _ = hdfs_client::Rpc::call(
                &mut rpc,
                "evictWriters",
                &hdfs_proto::vendor::hadoop::hdfs::EvictWritersRequestProto {}.encode_to_vec(),
            )?;
            print_text(&format!("Evict writers request sent to {target}\n"))?;
            Ok(Some(()))
        }
        "-getDatanodeInfo" => {
            let target = args.get(1).ok_or_else(|| {
                CliError::Usage(
                    "usage: hdfs dfsadmin -getDatanodeInfo <datanode_host:ipc_port>".into(),
                )
            })?;
            let mut rpc = dial_datanode(target)?;
            let body = hdfs_client::Rpc::call(
                &mut rpc,
                "getDatanodeInfo",
                &hdfs_proto::vendor::hadoop::hdfs::GetDatanodeInfoRequestProto {}.encode_to_vec(),
            )?;
            let resp = hdfs_proto::vendor::hadoop::hdfs::GetDatanodeInfoResponseProto::decode(
                body.as_slice(),
            )
            .map_err(|err| CliError::Hdfs(HdfsError::Protocol(err.to_string())))?;
            let info = resp.local_info;
            print_text(&format!(
                "Datanode reachable.\nSoftware version: {}\nConfig version: {}\nUptime: {} s\n",
                info.software_version, info.config_version, info.uptime
            ))?;
            Ok(Some(()))
        }
        "-triggerBlockReport" => {
            let mut incremental = false;
            let mut target: Option<String> = None;
            let mut nn_address: Option<String> = None;
            let mut i = 1usize;
            while i < args.len() {
                match args[i].as_str() {
                    "-incremental" => {
                        incremental = true;
                        i += 1;
                    }
                    "-namenode" => {
                        let Some(addr) = args.get(i + 1) else {
                            return Err(CliError::Usage("-namenode requires <host:port>".into()));
                        };
                        nn_address = Some(addr.clone());
                        i += 2;
                    }
                    other if !other.starts_with('-') && target.is_none() => {
                        target = Some(other.to_string());
                        i += 1;
                    }
                    other => {
                        return Err(CliError::Usage(format!(
                            "unexpected -triggerBlockReport argument {other}"
                        )));
                    }
                }
            }
            let target = target.ok_or_else(|| {
                CliError::Usage(
                    "usage: hdfs dfsadmin -triggerBlockReport [-incremental] <datanode_host:ipc_port> [-namenode <nn_host:port>]".into(),
                )
            })?;
            let mut rpc = dial_datanode(&target)?;
            let _ = hdfs_client::Rpc::call(
                &mut rpc,
                "triggerBlockReport",
                &hdfs_proto::vendor::hadoop::hdfs::TriggerBlockReportRequestProto {
                    incremental,
                    nn_address,
                }
                .encode_to_vec(),
            )?;
            print_text(&format!(
                "Triggering a {} block report on {target}\n",
                if incremental { "incremental" } else { "full" }
            ))?;
            Ok(Some(()))
        }
        "-reconfig" => {
            reconfig_command(args)?;
            Ok(Some(()))
        }
        "-refreshServiceAcl" => {
            run_namenode_refresh(
                "org.apache.hadoop.security.authorize.RefreshAuthorizationPolicyProtocol",
                "refreshServiceAcl",
                &hdfs_proto::vendor::hadoop::common::RefreshServiceAclRequestProto {}
                    .encode_to_vec(),
                "Refresh service ACL",
            )?;
            Ok(Some(()))
        }
        "-refreshUserToGroupsMappings" => {
            run_namenode_refresh(
                "org.apache.hadoop.security.RefreshUserMappingsProtocol",
                "refreshUserToGroupsMappings",
                &hdfs_proto::vendor::hadoop::common::RefreshUserToGroupsMappingsRequestProto {}
                    .encode_to_vec(),
                "Refresh user to groups mappings",
            )?;
            Ok(Some(()))
        }
        "-refreshSuperUserGroupsConfiguration" => {
            run_namenode_refresh(
                "org.apache.hadoop.security.RefreshUserMappingsProtocol",
                "refreshSuperUserGroupsConfiguration",
                &hdfs_proto::vendor::hadoop::common::RefreshSuperUserGroupsConfigurationRequestProto {}
                    .encode_to_vec(),
                "Refresh super user groups configuration",
            )?;
            Ok(Some(()))
        }
        "-refreshCallQueue" => {
            run_namenode_refresh(
                "org.apache.hadoop.ipc.RefreshCallQueueProtocol",
                "refreshCallQueue",
                &hdfs_proto::vendor::hadoop::common::RefreshCallQueueRequestProto {}
                    .encode_to_vec(),
                "Refresh call queue",
            )?;
            Ok(Some(()))
        }
        "-fetchImage" => {
            let Some(local_dir) = args.get(1) else {
                return Err(CliError::Usage(
                    "usage: hdfs dfsadmin -fetchImage <local directory>".into(),
                ));
            };
            fetch_image_command(local_dir)?;
            Ok(Some(()))
        }
        "-refresh" => {
            let (Some(target), Some(identifier)) = (args.get(1), args.get(2)) else {
                return Err(CliError::Usage(
                    "usage: hdfs dfsadmin -refresh <host:ipc_port> <resource_identifier> [arg1..argn]"
                        .into(),
                ));
            };
            let refresh_args = args[3..].to_vec();
            let user = ha_login_user();
            let mut rpc = connect::dial(
                target,
                &user,
                "org.apache.hadoop.ipc.GenericRefreshProtocol",
                1,
            )?;
            let body = hdfs_client::Rpc::call(
                &mut rpc,
                "refresh",
                &hdfs_proto::vendor::hadoop::common::GenericRefreshRequestProto {
                    identifier: Some(identifier.clone()),
                    args: refresh_args,
                }
                .encode_to_vec(),
            )?;
            let resp =
                hdfs_proto::vendor::hadoop::common::GenericRefreshResponseCollectionProto::decode(
                    body.as_slice(),
                )
                .map_err(|err| CliError::Hdfs(HdfsError::Protocol(err.to_string())))?;
            let mut failed = false;
            let mut out = String::new();
            for item in &resp.responses {
                let status = item.exit_status.unwrap_or(0);
                if status != 0 {
                    failed = true;
                }
                out.push_str(&format!(
                    "Refresh on {}: {} (exit {}: {})
",
                    target,
                    item.sender_name.as_deref().unwrap_or("daemon"),
                    status,
                    item.user_message.as_deref().unwrap_or("")
                ));
            }
            print_text(&out)?;
            if failed {
                return Err(CliError::Hdfs(HdfsError::Protocol(format!(
                    "Generic refresh '{identifier}' on {target} returned non-zero exit status"
                ))));
            }
            Ok(Some(()))
        }
        _ => Ok(None),
    }
}

fn fetch_image_command(local_dir: &str) -> Result<(), CliError> {
    let dir = std::path::Path::new(local_dir);
    if !dir.is_dir() {
        return Err(CliError::Usage(format!(
            "fetchImage destination {local_dir} is not an existing directory"
        )));
    }
    let loaded = load_from_flags(&ConfigFlags {
        config: None,
        core_site: None,
        hdfs_site: None,
        extra_xml: Vec::new(),
        drop_in: true,
        allow_xml: false,
    })?;
    let (_ns, endpoints) = client_config()?;
    let default_http = loaded.extra.get("dfs.namenode.http-address").cloned();
    let targets = fsck::namenode_http_targets(&endpoints, &loaded.extra, default_http.as_deref());
    if targets.is_empty() {
        return Err(CliError::Usage(
            "no NameNode HTTP address configured for -fetchImage".into(),
        ));
    }
    let mut last_err = None;
    for target in targets {
        match http_get_raw(&target, "/imagetransfer?getimage=1&txid=latest") {
            Ok((200, headers, body)) => {
                let txid = headers
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("x-image-txid"))
                    .and_then(|(_, v)| v.trim().parse::<u64>().ok())
                    .unwrap_or(0);
                let out_path = dir.join(format!("fsimage_{txid:019}"));
                std::fs::write(&out_path, &body)
                    .map_err(|err| CliError::Hdfs(HdfsError::Protocol(err.to_string())))?;
                print_text(&format!(
                    "Downloaded fsimage ({} bytes) to {}\n",
                    body.len(),
                    out_path.display()
                ))?;
                return Ok(());
            }
            Ok((status, _, _)) => {
                last_err = Some(CliError::Hdfs(HdfsError::Protocol(format!(
                    "NameNode HTTP {target} returned status {status} for /imagetransfer"
                ))));
            }
            Err(err) => last_err = Some(err),
        }
    }
    Err(last_err
        .unwrap_or_else(|| CliError::Hdfs(HdfsError::Protocol("failed to fetch fsimage".into()))))
}

#[allow(clippy::type_complexity)]
fn http_get_raw(addr: &str, path: &str) -> Result<(u16, Vec<(String, String)>, Vec<u8>), CliError> {
    use std::io::{Read, Write};
    let mut stream = std::net::TcpStream::connect(addr)
        .map_err(|err| CliError::Hdfs(HdfsError::Protocol(format!("{addr}: {err}"))))?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(req.as_bytes())
        .map_err(|err| CliError::Hdfs(HdfsError::Protocol(err.to_string())))?;
    let mut buf = Vec::new();
    stream
        .read_to_end(&mut buf)
        .map_err(|err| CliError::Hdfs(HdfsError::Protocol(err.to_string())))?;
    let sep = buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| CliError::Hdfs(HdfsError::Protocol("malformed HTTP response".into())))?;
    let head = String::from_utf8_lossy(&buf[..sep]);
    let mut lines = head.lines();
    let status = lines
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(500);
    let headers = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .collect();
    Ok((status, headers, buf[sep + 4..].to_vec()))
}

fn dial_datanode(target: &str) -> Result<impl hdfs_client::Rpc, CliError> {
    let user = ha_login_user();
    connect::dial(
        target,
        &user,
        "org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol",
        1,
    )
}

fn run_namenode_refresh(
    protocol: &str,
    method: &str,
    body: &[u8],
    label: &str,
) -> Result<(), CliError> {
    let (_nameservice, endpoints) = client_config()?;
    let user = ha_login_user();
    let mut last_err = None;
    let mut succeeded = 0usize;
    for ep in &endpoints {
        match connect::dial(&ep.rpc_address, &user, protocol, 1).and_then(|mut rpc| {
            hdfs_client::Rpc::call(&mut rpc, method, body).map_err(CliError::Hdfs)
        }) {
            Ok(_) => {
                print_text(&format!(
                    "{label} successful for {}
",
                    ep.rpc_address
                ))?;
                succeeded += 1;
            }
            Err(err) => {
                last_err = Some(err);
            }
        }
    }
    if succeeded == 0 {
        return Err(
            last_err.unwrap_or_else(|| CliError::Usage("no NameNode endpoints configured".into()))
        );
    }
    Ok(())
}

fn reconfig_command(args: &[String]) -> Result<(), CliError> {
    let (Some(node_type), Some(target), Some(op)) = (args.get(1), args.get(2), args.get(3)) else {
        return Err(CliError::Usage(
            "usage: hdfs dfsadmin -reconfig datanode|namenode <host:port> start|status|properties"
                .into(),
        ));
    };
    let protocol = match node_type.as_str() {
        "datanode" => "org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol",
        "namenode" => "org.apache.hadoop.hdfs.protocol.ReconfigurationProtocol",
        other => {
            return Err(CliError::Usage(format!(
                "unknown -reconfig node type {other}; expected datanode or namenode"
            )));
        }
    };
    let user = ha_login_user();
    let mut rpc = connect::dial(target, &user, protocol, 1)?;
    match op.as_str() {
        "start" => {
            let _ = hdfs_client::Rpc::call(
                &mut rpc,
                "startReconfiguration",
                &hdfs_proto::vendor::hadoop::hdfs::StartReconfigurationRequestProto {}
                    .encode_to_vec(),
            )?;
            print_text(&format!(
                "Started reconfiguration task on node [{target}]\n"
            ))
        }
        "status" => {
            let body = hdfs_client::Rpc::call(
                &mut rpc,
                "getReconfigurationStatus",
                &hdfs_proto::vendor::hadoop::hdfs::GetReconfigurationStatusRequestProto {}
                    .encode_to_vec(),
            )?;
            let resp =
                hdfs_proto::vendor::hadoop::hdfs::GetReconfigurationStatusResponseProto::decode(
                    body.as_slice(),
                )
                .map_err(|err| CliError::Hdfs(HdfsError::Protocol(err.to_string())))?;
            let mut out = format!(
                "Reconfiguring status for node [{target}]: started at {} ms",
                resp.start_time
            );
            if let Some(end) = resp.end_time {
                out.push_str(&format!(" and finished at {end} ms.\n"));
            } else {
                out.push_str(" (in progress).\n");
            }
            for change in &resp.changes {
                if let Some(err) = &change.error_message {
                    out.push_str(&format!("FAILED: {} ({err})\n", change.name));
                } else {
                    out.push_str(&format!(
                        "SUCCESS: Changed property {} from '{}' to '{}'\n",
                        change.name,
                        change.old_value,
                        change.new_value.as_deref().unwrap_or("")
                    ));
                }
            }
            print_text(&out)
        }
        "properties" => {
            let body = hdfs_client::Rpc::call(
                &mut rpc,
                "listReconfigurableProperties",
                &hdfs_proto::vendor::hadoop::hdfs::ListReconfigurablePropertiesRequestProto {}
                    .encode_to_vec(),
            )?;
            let resp =
                hdfs_proto::vendor::hadoop::hdfs::ListReconfigurablePropertiesResponseProto::decode(
                    body.as_slice(),
                )
                .map_err(|err| CliError::Hdfs(HdfsError::Protocol(err.to_string())))?;
            let mut out = format!("Node [{target}] Reconfigurable properties:\n");
            for prop in &resp.name {
                out.push_str(prop);
                out.push('\n');
            }
            print_text(&out)
        }
        other => Err(CliError::Usage(format!(
            "unknown -reconfig operation {other}; expected start, status, or properties"
        ))),
    }
}

fn get_balancer_bandwidth_command(args: &[String]) -> Result<(), CliError> {
    let Some(target) = args.get(1) else {
        return Err(CliError::Usage(
            "usage: hdfs dfsadmin -getBalancerBandwidth <datanode_host:ipc_port>".into(),
        ));
    };
    let user = ha_login_user();
    let mut rpc = connect::dial(
        target,
        &user,
        "org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol",
        1,
    )?;
    let body = hdfs_client::Rpc::call(
        &mut rpc,
        "getBalancerBandwidth",
        &hdfs_proto::vendor::hadoop::hdfs::GetBalancerBandwidthRequestProto {}.encode_to_vec(),
    )?;
    let response = hdfs_proto::vendor::hadoop::hdfs::GetBalancerBandwidthResponseProto::decode(
        body.as_slice(),
    )
    .map_err(|err| CliError::Hdfs(hdfs_proto::HdfsError::Protocol(err.to_string())))?;
    print_text(&format!(
        "Balancer bandwidth is {} bytes per second.\n",
        response.bandwidth
    ))
}

#[cfg(all(target_os = "linux", any(target_arch = "arm", target_arch = "aarch64")))]
const UNIX_O_NOFOLLOW: i32 = 0o100000;
#[cfg(all(
    target_os = "linux",
    not(any(target_arch = "arm", target_arch = "aarch64"))
))]
const UNIX_O_NOFOLLOW: i32 = 0o400000;
#[cfg(target_os = "macos")]
const UNIX_O_NOFOLLOW: i32 = 0x0100;
#[cfg(all(unix, not(any(target_os = "linux", target_os = "macos"))))]
const UNIX_O_NOFOLLOW: i32 = 0;

/// Atomically write sensitive token material with mode 0600, O_NOFOLLOW|O_CREAT|O_EXCL,
/// and post-write permission verification so secrets never inherit ambient umask or follow symlinks.
fn write_secret_file_0600(path: &std::path::Path, contents: &[u8]) -> Result<(), std::io::Error> {
    use std::io::Write as _;

    if let Ok(meta) = fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "refusing to write secret token through a symlink",
            ));
        }
        if !meta.file_type().is_file() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "refusing to write secret token to a non-regular file",
            ));
        }
    }

    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."));
    let file_name = path.file_name().and_then(|n| n.to_str()).unwrap_or("token");
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp_path = parent.join(format!(".{file_name}.tmp.{pid}.{nanos}"));

    let mut opts = fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600).custom_flags(UNIX_O_NOFOLLOW);
    }
    let mut file = opts.open(&tmp_path)?;
    let write_res = (|| -> std::io::Result<()> {
        file.write_all(contents)?;
        file.sync_all()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = file.metadata()?.permissions().mode() & 0o777;
            if mode != 0o600 {
                fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600))?;
            }
            let verified = file.metadata()?.permissions().mode() & 0o777;
            if verified != 0o600 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    format!("token file mode {verified:o} is not 0600"),
                ));
            }
        }
        Ok(())
    })();
    drop(file);
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }

    if let Ok(meta) = fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() {
            let _ = fs::remove_file(&tmp_path);
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "refusing to replace a symlink with a secret token",
            ));
        }
    }
    if let Err(err) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let meta = fs::symlink_metadata(path)?;
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "token file is not a regular file after rename",
            ));
        }
        let mode = meta.permissions().mode() & 0o777;
        if mode != 0o600 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!("final token file mode {mode:o} is not 0600"),
            ));
        }
    }
    Ok(())
}

fn run_fetchdt(args: &[String]) -> Result<(), CliError> {
    let op = fetchdt::parse_fetchdt(args).map_err(CliError::Usage)?;
    match op {
        fetchdt::FetchDtOp::Print { file, verbose } => {
            let text = fs::read_to_string(&file)
                .map_err(|err| CliError::Io(format!("cannot read {file}: {err}")))?;
            let serialized = SerializedPqeToken::from_json(&text)?;
            serialized.to_token()?;
            print_text(&fetchdt::print_token(&serialized, verbose))
        }
        fetchdt::FetchDtOp::Fetch { renewer, file } => {
            let (nameservice, endpoints) = client_config()?;
            let user = ha_login_user();
            let renewer = renewer.unwrap_or_else(|| user.clone());
            let mut peers =
                connect_peers(&endpoints, &user, CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION)?;
            let client_name = format!("hdfs-rs-{}", std::process::id());
            let mut dial = authority_dial(user.clone());
            let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
            let token = get_delegation_token(&mut names, &renewer)?;
            let serialized = SerializedPqeToken::from_token(&token)?;
            write_secret_file_0600(
                std::path::Path::new(&file),
                serialized.to_json()?.as_bytes(),
            )
            .map_err(|err| CliError::Io(format!("cannot write {file}: {err}")))?;
            print_text(&format!(
                "Fetched PQE delegation token ({}) for {}\n",
                serialized.algorithm, serialized.service
            ))
        }
        fetchdt::FetchDtOp::Renew { file } => {
            let text = fs::read_to_string(&file)
                .map_err(|err| CliError::Io(format!("cannot read {file}: {err}")))?;
            let serialized = SerializedPqeToken::from_json(&text)?;
            let token = serialized.to_token()?;
            let (nameservice, endpoints) = client_config()?;
            let user = ha_login_user();
            let mut peers =
                connect_peers(&endpoints, &user, CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION)?;
            let client_name = format!("hdfs-rs-{}", std::process::id());
            let mut dial = authority_dial(user.clone());
            let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
            let expiry = renew_delegation_token(&mut names, &token)?;
            print_text(&format!("Renewed PQE delegation token until {expiry}\n"))
        }
        fetchdt::FetchDtOp::Cancel { file } => {
            let text = fs::read_to_string(&file)
                .map_err(|err| CliError::Io(format!("cannot read {file}: {err}")))?;
            let serialized = SerializedPqeToken::from_json(&text)?;
            let token = serialized.to_token()?;
            let (nameservice, endpoints) = client_config()?;
            let user = ha_login_user();
            let mut peers =
                connect_peers(&endpoints, &user, CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION)?;
            let client_name = format!("hdfs-rs-{}", std::process::id());
            let mut dial = authority_dial(user.clone());
            let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
            cancel_delegation_token(&mut names, &token)?;
            print_text("Canceled PQE delegation token\n")
        }
    }
}

fn run_balancer_command(args: &[String]) -> Result<(), CliError> {
    let options = balancer::parse_balancer(args).map_err(CliError::Usage)?;
    let loaded = load_from_flags(&ConfigFlags {
        config: None,
        core_site: None,
        hdfs_site: None,
        extra_xml: Vec::new(),
        drop_in: true,
        allow_xml: false,
    })?;
    report_warnings(&loaded.warnings);
    let min_block_size = loaded
        .extra
        .get("dfs.balancer.getBlocks.min-block-size")
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .unwrap_or(10 * 1024 * 1024);
    let (nameservice, endpoints) = client_config()?;
    let user = ha_login_user();
    let mut peers = connect_peers(&endpoints, &user, CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION)?;
    let client_name = format!("hdfs-rs-{}", std::process::id());
    let mut dial = authority_dial(user.clone());
    let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
    let text = balancer::run_balancer(&mut names, &options, min_block_size)?;
    print_text(&text)
}

fn roll_edits_command() -> Result<(), CliError> {
    let (nameservice, endpoints) = roll_edits_config()?;
    let user = current_user_name();
    let mut peers = Vec::with_capacity(endpoints.len());
    for endpoint in &endpoints {
        let id = if endpoint.namenode_id.is_empty() {
            endpoint.rpc_address.clone()
        } else {
            endpoint.namenode_id.clone()
        };
        peers.push(Peer {
            id,
            nameservice: endpoint.nameservice.clone(),
            rpc: connect::NamenodeLink::new(endpoint.rpc_address.clone(), user.clone()),
        });
    }
    let client_name = format!("hdfs-rs-{}", std::process::id());
    let mut dial = authority_dial(user.clone());
    let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
    match roll_edits_report(&mut names) {
        Ok(report) => {
            write_roll_warnings(&report.warnings);
            print_text(&report.text)
        }
        Err(failure) => {
            write_roll_warnings(&failure.warnings);
            Err(CliError::Hdfs(failure.error))
        }
    }
}

fn write_roll_warnings(warnings: &[String]) {
    for warning in warnings {
        eprintln!("hdfs: {warning}");
    }
}

fn roll_edits_config() -> Result<(String, Vec<NamenodeEndpoint>), CliError> {
    let loaded = load_from_flags(&ConfigFlags {
        config: None,
        core_site: None,
        hdfs_site: None,
        extra_xml: Vec::new(),
        drop_in: true,
        allow_xml: false,
    })?;
    report_warnings(&loaded.warnings);
    install_client_security(&loaded.settings)?;
    let targets = roll_edits_targets(
        &loaded.settings.fs_default_fs,
        &loaded.settings.dfs_namenode_rpc_address,
        &loaded.extra,
    )
    .map_err(|err| match err {
        HdfsError::InvalidArgument(message) => CliError::Usage(message),
        other => CliError::Hdfs(other),
    })?;
    let nameservice = targets
        .first()
        .map(|target| target.nameservice.clone())
        .ok_or_else(|| CliError::Usage("no namenode address".into()))?;
    let endpoints = targets
        .into_iter()
        .map(|target| NamenodeEndpoint {
            nameservice: target.nameservice,
            namenode_id: target.namenode_id,
            rpc_address: target.address,
        })
        .collect();
    Ok((nameservice, endpoints))
}

fn install_client_security(settings: &hdfs_config::HdfsSettings) -> Result<(), CliError> {
    let security = hdfs_config::rpc_security(settings)?;
    hdfs_datanode::install_rpc_security(security);
    let transfer = hdfs_config::transfer_security(settings)?;
    hdfs_pqe::install_transfer_security(transfer);
    Ok(())
}

fn client_config() -> Result<(String, Vec<NamenodeEndpoint>), CliError> {
    let (nameservice, endpoints, _) = client_config_with_observer()?;
    Ok((nameservice, endpoints))
}

fn client_config_with_observer() -> Result<
    (
        String,
        Vec<NamenodeEndpoint>,
        Option<hdfs_client::ObserverConfig>,
    ),
    CliError,
> {
    let loaded = load_from_flags(&ConfigFlags {
        config: None,
        core_site: None,
        hdfs_site: None,
        extra_xml: Vec::new(),
        drop_in: true,
        allow_xml: false,
    })?;
    report_warnings(&loaded.warnings);
    install_client_security(&loaded.settings)?;
    let endpoints = namenode_endpoints(&loaded.settings, &loaded.extra);
    if endpoints.is_empty() {
        return Err(CliError::Usage("no namenode address".into()));
    }
    let nameservice = loaded
        .settings
        .fs_default_fs
        .strip_prefix("hdfs://")
        .map(|rest| rest.split('/').next().unwrap_or("").to_string())
        .unwrap_or_default();
    let observer = observer_config_from_extra(&loaded.extra, &nameservice);
    Ok((nameservice, endpoints, observer))
}

fn authority_dial(user: String) -> impl FnMut(&str) -> Result<Box<dyn Rpc>, HdfsError> {
    move |address: &str| {
        let wire = connect::dial(address, &user, CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION)
            .map_err(|err| HdfsError::Protocol(err.to_string()))?;
        Ok(Box::new(wire))
    }
}

fn filesystem<'a, R>(
    client_name: &'a str,
    user: &'a str,
    nameservice: &'a str,
    peers: &'a mut [Peer<R>],
    open_authority: &'a mut AuthorityDial,
) -> Names<'a, R> {
    Names {
        client_name,
        user,
        nameservice,
        peers,
        open_authority: Some(open_authority),
        direct: None,
    }
}

pub(crate) fn print_text(text: &str) -> Result<(), CliError> {
    io::stdout()
        .write_all(text.as_bytes())
        .map_err(|err| CliError::Io(err.to_string()))
}

fn run_getconf(args: &[String]) -> Result<(), CliError> {
    let op = getconf::parse_getconf(args).map_err(CliError::Usage)?;
    let loaded = load_from_flags(&ConfigFlags {
        config: None,
        core_site: None,
        hdfs_site: None,
        extra_xml: Vec::new(),
        drop_in: true,
        allow_xml: false,
    })?;
    report_warnings(&loaded.warnings);
    let text = getconf::getconf_text(&loaded, &op).map_err(CliError::Usage)?;
    print_text(&text)
}

fn run_groups(args: &[String]) -> Result<(), CliError> {
    let users = groups::parse_groups(args).map_err(CliError::Usage)?;
    print_text(&groups::groups_text(&users))
}

fn run_jmxget(args: &[String]) -> Result<(), CliError> {
    let options = jmxget::parse_jmxget(args).map_err(CliError::Usage)?;
    let text = jmxget::jmxget_text(&options).map_err(CliError::Usage)?;
    print_text(&text)
}

fn run_oiv(args: &[String]) -> Result<(), CliError> {
    let options = oiv::parse_oiv(args).map_err(CliError::Usage)?;
    let text = oiv::oiv_text(&options).map_err(CliError::Usage)?;
    oiv::write_oiv(&options, &text).map_err(CliError::Io)?;
    if options.output.is_none() {
        print_text(&text)?;
    }
    Ok(())
}

fn run_oev(args: &[String]) -> Result<(), CliError> {
    let options = oev::parse_oev(args).map_err(CliError::Usage)?;
    let bytes = oev::oev_bytes(&options).map_err(CliError::Usage)?;
    oev::write_oev(&options, &bytes).map_err(CliError::Io)?;
    if options.output.is_none() {
        io::stdout()
            .write_all(&bytes)
            .map_err(|err| CliError::Io(err.to_string()))?;
    }
    Ok(())
}

fn run_ls_snapshottable_dir() -> Result<(), CliError> {
    let (nameservice, endpoints) = client_config()?;
    let user = ha_login_user();
    let mut peers = connect_peers(&endpoints, &user, CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION)?;
    let client_name = format!("hdfs-rs-{}", std::process::id());
    let mut dial = authority_dial(user.clone());
    let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
    let listing = hdfs_client::get_snapshottable_dir_listing(&mut names)?;
    let mut out = String::new();
    for dir in &listing.snapshottable_dir_listing {
        let parent = String::from_utf8_lossy(&dir.parent_fullpath);
        let name = String::from_utf8_lossy(&dir.dir_status.path);
        let full = if parent == "/" && name.is_empty() {
            "/".to_string()
        } else if parent == "/" {
            format!("/{name}")
        } else if name.is_empty() {
            parent.into_owned()
        } else {
            format!("{parent}/{name}")
        };
        let perm = dir.dir_status.permission.perm;
        let owner = &dir.dir_status.owner;
        let group = &dir.dir_status.group;
        out.push_str(&format!(
            "d{:03o} 0 {owner} {group} 0 0 {} {} {full}\n",
            perm & 0o777,
            dir.snapshot_number,
            dir.snapshot_quota,
        ));
    }
    print_text(&out)
}

/// Hadoop 3.5.0 SnapshotDiff.getSnapshotName: "." is the current state
/// (sent as the empty name), and a .snapshot/ or /.snapshot/ prefix is dropped.
fn snapshot_diff_label(name: &str) -> String {
    if name.is_empty() {
        "current directory".to_string()
    } else {
        format!("snapshot {name}")
    }
}

fn snapshot_diff_name(name: &str) -> String {
    if name == "." {
        return String::new();
    }
    if let Some(rest) = name.strip_prefix(".snapshot/") {
        return rest.to_string();
    }
    if let Some(rest) = name.strip_prefix("/.snapshot/") {
        return rest.to_string();
    }
    name.to_string()
}

fn run_snapshot_diff(args: &[String]) -> Result<(), CliError> {
    let [dir, from, to] = args else {
        return Err(CliError::Usage(
            "usage: hdfs snapshotDiff <snapshotDir> <from> <to>".into(),
        ));
    };
    let (nameservice, endpoints) = client_config()?;
    let user = ha_login_user();
    let mut peers = connect_peers(&endpoints, &user, CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION)?;
    let client_name = format!("hdfs-rs-{}", std::process::id());
    let mut dial = authority_dial(user.clone());
    let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
    let from = snapshot_diff_name(from);
    let to = snapshot_diff_name(to);
    let report = hdfs_client::get_snapshot_diff_report(&mut names, dir, &from, &to)?;
    let mut out = format!(
        "Difference between {} and {} under directory {}:
",
        // Hadoop 3.5.0 SnapshotDiffReport.toString: "snapshot <name>", or
        // "current directory" when the name is empty.
        snapshot_diff_label(&report.from_snapshot),
        snapshot_diff_label(&report.to_snapshot),
        report.snapshot_root
    );
    for entry in &report.diff_report_entries {
        let path = String::from_utf8_lossy(&entry.fullpath);
        let rel = if path.is_empty() {
            ".".to_string()
        } else {
            format!("./{path}")
        };
        if let Some(target) = &entry.target_path {
            let t = String::from_utf8_lossy(target);
            out.push_str(&format!("{}\t{rel} -> ./{t}\n", entry.modification_label));
        } else {
            out.push_str(&format!("{}\t{rel}\n", entry.modification_label));
        }
    }
    print_text(&out)
}

fn run_zkfc(args: &ServerArgs, namenode_id: Option<&str>) -> Result<(), CliError> {
    let loaded = load_from_flags(&ConfigFlags {
        config: args.config.clone(),
        core_site: args.core_site.clone(),
        hdfs_site: args.hdfs_site.clone(),
        extra_xml: Vec::new(),
        drop_in: !args.no_drop_in,
        allow_xml: args.allow_xml,
    })?;
    report_warnings(&loaded.warnings);
    hdfs_zkfc::run(&loaded, namenode_id)?;
    Ok(())
}

fn run_datanode(args: &ServerArgs) -> Result<(), CliError> {
    let loaded = load_from_flags(&ConfigFlags {
        config: args.config.clone(),
        core_site: args.core_site.clone(),
        hdfs_site: args.hdfs_site.clone(),
        extra_xml: Vec::new(),
        drop_in: !args.no_drop_in,
        allow_xml: args.allow_xml,
    })?;
    report_warnings(&loaded.warnings);
    hdfs_datanode::serve(&loaded)?;
    Ok(())
}

fn run_journalnode(args: &ServerArgs) -> Result<(), CliError> {
    let loaded = load_from_flags(&ConfigFlags {
        config: args.config.clone(),
        core_site: args.core_site.clone(),
        hdfs_site: args.hdfs_site.clone(),
        extra_xml: Vec::new(),
        drop_in: !args.no_drop_in,
        allow_xml: args.allow_xml,
    })?;
    report_warnings(&loaded.warnings);
    hdfs_journalnode::run_with(&loaded.settings, &loaded.extra)?;
    Ok(())
}

/// Hadoop SIMPLE identity for HA admin calls, matching the NameNode's own
/// process user: HADOOP_USER_NAME wins, otherwise the OS account. The gate
/// container leaves USER unset, so falling back to USER alone sent
/// "unknown" and transitionToActive was rejected as non-superuser.
fn ha_login_user() -> String {
    if let Ok(user) = std::env::var("HADOOP_USER_NAME") {
        if !user.is_empty() {
            return user;
        }
    }
    if let Ok(output) = std::process::Command::new("id").arg("-un").output() {
        if output.status.success() {
            let name = String::from_utf8_lossy(&output.stdout).trim().to_string();
            if !name.is_empty() {
                return name;
            }
        }
    }
    current_user_name()
}

fn run_haadmin(args: &[String]) -> Result<(), CliError> {
    let parsed = haadmin::parse_haadmin(args).map_err(CliError::Usage)?;
    if matches!(parsed.action, HaAction::Help) {
        return print_text(
            "usage: hdfs haadmin [-ns <nameserviceId>] -getServiceState <id> | -getAllServiceState | -checkHealth <id> | -transitionToActive [--forceactive] [--forcemanual] <id> | -transitionToStandby [--forcemanual] <id> | -transitionToObserver [--forcemanual] <id> | -failover [--forcefence] [--forceactive] <from> <to>\n",
        );
    }
    let loaded = load_from_flags(&ConfigFlags {
        config: None,
        core_site: None,
        hdfs_site: None,
        extra_xml: Vec::new(),
        drop_in: true,
        allow_xml: false,
    })?;
    report_warnings(&loaded.warnings);
    install_client_security(&loaded.settings)?;
    let mut endpoints = namenode_endpoints(&loaded.settings, &loaded.extra);
    if let Some(ns) = parsed.nameservice.as_deref() {
        endpoints.retain(|endpoint| endpoint.nameservice == ns);
        if endpoints.is_empty() {
            return Err(CliError::Usage(format!(
                "no namenode address for nameservice {ns}"
            )));
        }
    }
    if endpoints.is_empty() {
        return Err(CliError::Usage("no namenode address".into()));
    }
    let user = ha_login_user();
    let ns = parsed
        .nameservice
        .clone()
        .or_else(|| {
            endpoints
                .iter()
                .find(|endpoint| !endpoint.nameservice.is_empty())
                .map(|endpoint| endpoint.nameservice.clone())
        })
        .unwrap_or_default();
    let auto_enabled = auto_failover_enabled(&loaded.extra, &ns);
    if auto_enabled && !parsed.force_manual {
        match &parsed.action {
            HaAction::Transition { .. } => {
                return Err(CliError::Usage(format!(
                    "Automatic failover is enabled for {ns}\nRefusing to manually manage HA state, since it may cause\na split-brain scenario or other incorrect state.\nIf you are very sure you know what you are doing, please \nspecify the --forcemanual flag."
                )));
            }
            HaAction::Failover { .. } => {}
            HaAction::ServiceState { .. } | HaAction::CheckHealth { .. } | HaAction::Help => {}
        }
    }
    if parsed.force_manual {
        eprintln!(
            "hdfs: proceeding with manual HA state management even though automatic failover may be enabled"
        );
    }
    if let HaAction::Failover {
        ref from,
        ref to,
        force_fence,
        force_active,
    } = parsed.action
    {
        if auto_enabled {
            if force_fence || force_active {
                return Err(CliError::Usage(
                    "forcefence and forceactive flags not supported with auto-failover enabled."
                        .into(),
                ));
            }
            let target = endpoints
                .iter()
                .find(|e| e.namenode_id == *to)
                .ok_or_else(|| {
                    CliError::Hdfs(HdfsError::InvalidArgument(format!("unknown namenode {to}")))
                })?;
            if !endpoints.iter().any(|e| e.namenode_id == *from) {
                return Err(CliError::Hdfs(HdfsError::InvalidArgument(format!(
                    "unknown namenode {from}"
                ))));
            }
            let host = target
                .rpc_address
                .rsplit_once(':')
                .map(|(h, _)| h)
                .unwrap_or(&target.rpc_address);
            let port = zkfc_port(&loaded.extra, &ns, to);
            let zkfc_addr = format!("{host}:{port}");
            let mut zkfc = connect::dial(&zkfc_addr, &user, ZKFC_PROTOCOL, ZKFC_PROTOCOL_VERSION)?;
            let text = zkfc_graceful_failover(&mut zkfc, to)?;
            return print_text(&text);
        }
    }
    let mut peers = connect_peers(&endpoints, &user, HA_PROTOCOL, HA_PROTOCOL_VERSION)?;
    let text = ha_text(&mut peers, &parsed.action)?;
    print_text(&text)
}

fn before_shutdown_checkpoint_limits() -> Result<(u64, u64), CliError> {
    let loaded = load_from_flags(&ConfigFlags {
        config: None,
        core_site: None,
        hdfs_site: None,
        extra_xml: Vec::new(),
        drop_in: true,
        allow_xml: false,
    })?;
    let period = extra_u64(&loaded.extra, "dfs.namenode.checkpoint.period", 3600);
    let txns = extra_u64(&loaded.extra, "dfs.namenode.checkpoint.txns", 1_000_000);
    let periods = extra_u64(&loaded.extra, "dfs.namenode.missing.checkpoint.periods", 1);
    Ok((period.saturating_mul(periods), txns.saturating_mul(periods)))
}

fn extra_u64(extra: &std::collections::BTreeMap<String, String>, key: &str, default: u64) -> u64 {
    extra
        .get(key)
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

fn auto_failover_enabled(extra: &std::collections::BTreeMap<String, String>, ns: &str) -> bool {
    let candidates = [
        if ns.is_empty() {
            String::new()
        } else {
            format!("dfs.ha.automatic-failover.enabled.{ns}")
        },
        "dfs.ha.automatic-failover.enabled".to_string(),
    ];
    for key in candidates {
        if key.is_empty() {
            continue;
        }
        if let Some(val) = extra.get(&key) {
            return val.trim().eq_ignore_ascii_case("true");
        }
    }
    false
}

fn zkfc_port(extra: &std::collections::BTreeMap<String, String>, ns: &str, nn_id: &str) -> u16 {
    let candidates = [
        if ns.is_empty() {
            String::new()
        } else {
            format!("dfs.ha.zkfc.port.{ns}.{nn_id}")
        },
        if ns.is_empty() {
            String::new()
        } else {
            format!("dfs.ha.zkfc.port.{ns}")
        },
        "dfs.ha.zkfc.port".to_string(),
    ];
    for key in candidates {
        if key.is_empty() {
            continue;
        }
        if let Some(val) = extra.get(&key) {
            if let Ok(port) = val.trim().parse::<u16>() {
                return port;
            }
        }
    }
    8019
}

pub(crate) fn run_server(
    args: &ServerArgs,
    start: fn(&hdfs_config::HdfsSettings) -> Result<(), hdfs_proto::HdfsError>,
) -> Result<(), CliError> {
    let loaded = load_from_flags(&ConfigFlags {
        config: args.config.clone(),
        core_site: args.core_site.clone(),
        hdfs_site: args.hdfs_site.clone(),
        extra_xml: Vec::new(),
        drop_in: !args.no_drop_in,
        allow_xml: args.allow_xml,
    })?;
    report_warnings(&loaded.warnings);
    start(&loaded.settings)?;
    Ok(())
}

#[cfg(all(test, unix))]
mod secret_file_tests {
    use super::write_secret_file_0600;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn write_secret_file_0600_refuses_symlinks_and_sets_0600() {
        let dir = std::env::temp_dir().join(format!("hdfs-cli-dt-sec-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let target = dir.join("token.dt");
        write_secret_file_0600(&target, b"secret-token-bytes").unwrap();
        let meta = std::fs::symlink_metadata(&target).unwrap();
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);
        assert_eq!(std::fs::read(&target).unwrap(), b"secret-token-bytes");

        let link = dir.join("link.dt");
        std::os::unix::fs::symlink(&target, &link).unwrap();
        assert!(write_secret_file_0600(&link, b"overwrite").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn install_client_security_loads_default_simple_settings() {
        let settings = hdfs_config::HdfsSettings::default();
        super::install_client_security(&settings).unwrap();
        assert!(!hdfs_pqe::current_transfer_security().encrypt);
    }
}

#[cfg(test)]
mod se138_snapshot_diff_name_tests {
    #[test]
    fn dot_means_current_state_and_snapshot_prefix_is_dropped() {
        assert_eq!(super::snapshot_diff_name("."), "");
        assert_eq!(super::snapshot_diff_name(".snapshot/s1"), "s1");
        assert_eq!(super::snapshot_diff_name("/.snapshot/s1"), "s1");
        assert_eq!(super::snapshot_diff_name("s1"), "s1");
    }
}
