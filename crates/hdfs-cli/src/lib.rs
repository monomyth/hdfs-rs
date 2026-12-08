#![forbid(unsafe_code)]

//! `hdfs` command line. The binary name is `hdfs` so it can sit on `PATH` in
//! place of Hadoop's command. Filesystem operations are not implemented yet.

mod dfs;

use std::fs;
use std::io::{self, Write};
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};
use hdfs_config::{init_tracing, load_from_flags, report_warnings, to_json_pretty, ConfigFlags};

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
    /// Administrator commands. Not implemented.
    Dfsadmin {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, num_args = 0..)]
        args: Vec<String>,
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
    #[error("{0}")]
    Io(String),
}

pub fn run() -> Result<(), CliError> {
    init_tracing();
    match Cli::parse().command {
        Command::Dfs { args } => {
            let op = parse_dfs(&args).map_err(CliError::Usage)?;
            let loaded = load_from_flags(&ConfigFlags {
                config: None,
                core_site: None,
                hdfs_site: None,
                extra_xml: Vec::new(),
                drop_in: true,
                allow_xml: false,
            })?;
            report_warnings(&loaded.warnings);
            let bytes = execute_dfs(&op, &loaded.settings)?;
            io::stdout()
                .write_all(&bytes)
                .map_err(|err| CliError::Io(err.to_string()))?;
            Ok(())
        }
        Command::Namenode(args) => run_server(&args, hdfs_namenode::run),
        Command::Datanode(args) => run_datanode(&args),
        Command::Journalnode(args) => run_server(&args, hdfs_journalnode::run),
        Command::Dfsadmin { args } => {
            let _ = args;
            Err(CliError::Hdfs(hdfs_proto::HdfsError::Unimplemented(
                "dfsadmin",
            )))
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
