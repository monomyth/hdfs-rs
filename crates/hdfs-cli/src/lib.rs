#![forbid(unsafe_code)]

//! `hdfs` command line. The binary name is `hdfs` so it can sit on `PATH` in
//! place of Hadoop's command.

mod connect;
mod dfs;
mod dfsadmin;
mod fsck;
mod haadmin;

use std::fs;
use std::io::{self, Write};
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};
use connect::{connect_peers, TcpBlocks};
use hdfs_client::{
    admin_text, fsck_text, ha_text, roll_edits_report, roll_edits_targets, AdminAction,
    AuthorityDial, Names, Peer, Rpc, CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION, HA_PROTOCOL,
    HA_PROTOCOL_VERSION,
};
use hdfs_config::{
    current_user_name, init_tracing, load_from_flags, report_warnings, to_json_pretty, ConfigFlags,
};
use hdfs_datanode::{namenode_endpoints, NamenodeEndpoint};
use hdfs_proto::HdfsError;

pub use dfs::{execute_dfs, parse_dfs, DfsOp};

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
    /// Filesystem commands: -ls, -put, -get, -mkdir, -rm, -cat.
    Dfs {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 1..)]
        args: Vec<String>,
    },
    /// Initialize a NameNode and return. Does not serve RPC.
    Namenode(ServerArgs),
    /// Initialize a DataNode and return. Does not register with a NameNode.
    Datanode(ServerArgs),
    /// Initialize a JournalNode and return. Does not accept journal writes.
    Journalnode(ServerArgs),
    /// Administrator commands: -report, -safemode, -rollEdits.
    Dfsadmin {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// Filesystem check. Read-only. -delete and -move are refused.
    Fsck {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
    },
    /// HA admin: service state, health, and manual transition.
    Haadmin {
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
}

#[derive(Args, Debug)]
struct ServerArgs {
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
}

pub fn run() -> Result<(), CliError> {
    init_tracing();
    match Cli::parse().command {
        Command::Dfs { args } => {
            let op = parse_dfs(&args).map_err(CliError::Usage)?;
            let (nameservice, endpoints) = client_config()?;
            let user = current_user_name();
            let mut peers =
                connect_peers(&endpoints, &user, CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION)?;
            let client_name = format!("hdfs-rs-{}", std::process::id());
            let mut blocks = TcpBlocks {
                client_name: client_name.clone(),
            };
            let mut dial = authority_dial(user.clone());
            let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
            let bytes = execute_dfs(&op, &mut names, &mut blocks)?;
            io::stdout()
                .write_all(&bytes)
                .map_err(|err| CliError::Io(err.to_string()))?;
            Ok(())
        }
        Command::Namenode(args) => run_server(&args, hdfs_namenode::run),
        Command::Datanode(args) => run_datanode(&args),
        Command::Journalnode(args) => run_journalnode(&args),
        Command::Dfsadmin { args } => {
            let action = dfsadmin::parse_dfsadmin(&args).map_err(CliError::Usage)?;
            if matches!(action, AdminAction::RollEdits) {
                return roll_edits_command();
            }
            let (nameservice, endpoints) = client_config()?;
            let user = current_user_name();
            let mut peers =
                connect_peers(&endpoints, &user, CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION)?;
            let client_name = format!("hdfs-rs-{}", std::process::id());
            let mut dial = authority_dial(user.clone());
            let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
            let text = admin_text(&mut names, action)?;
            print_text(&text)
        }
        Command::Fsck { args } => {
            let options = fsck::parse_fsck(&args).map_err(CliError::Usage)?;
            let (nameservice, endpoints) = client_config()?;
            let user = current_user_name();
            let mut peers =
                connect_peers(&endpoints, &user, CLIENT_PROTOCOL, CLIENT_PROTOCOL_VERSION)?;
            let client_name = format!("hdfs-rs-{}", std::process::id());
            let mut dial = authority_dial(user.clone());
            let mut names = filesystem(&client_name, &user, &nameservice, &mut peers, &mut dial);
            let text = fsck_text(&mut names, &options)?;
            print_text(&text)
        }
        Command::Zkfc {
            server,
            namenode_id,
        } => run_zkfc(&server, namenode_id.as_deref()),
        Command::Haadmin { args } => {
            let action = haadmin::parse_haadmin(&args).map_err(CliError::Usage)?;
            let (_nameservice, endpoints) = client_config()?;
            let user = current_user_name();
            let mut peers = connect_peers(&endpoints, &user, HA_PROTOCOL, HA_PROTOCOL_VERSION)?;
            let text = ha_text(&mut peers, &action)?;
            print_text(&text)
        }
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

fn client_config() -> Result<(String, Vec<NamenodeEndpoint>), CliError> {
    let loaded = load_from_flags(&ConfigFlags {
        config: None,
        core_site: None,
        hdfs_site: None,
        extra_xml: Vec::new(),
        drop_in: true,
        allow_xml: false,
    })?;
    report_warnings(&loaded.warnings);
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
    Ok((nameservice, endpoints))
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

fn print_text(text: &str) -> Result<(), CliError> {
    io::stdout()
        .write_all(text.as_bytes())
        .map_err(|err| CliError::Io(err.to_string()))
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

fn run_server(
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
