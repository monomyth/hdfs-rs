#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use hdfs_config::{init_tracing, load_from_flags, report_warnings, ConfigFlags};

#[derive(Parser)]
#[command(
    name = "hdfs-namenode",
    about = "hdfs-rs NameNode. --standby tails a journal quorum and writes a checkpoint. It does not fail over."
)]
struct Args {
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
    /// Tail the journal quorum and write one fsimage. Does not become active.
    #[arg(long)]
    standby: bool,
    /// Journal directory, repeated once per quorum member. The directory that
    /// contains `current/`, or `current` itself.
    #[arg(long = "journal", value_name = "DIR")]
    journal: Vec<PathBuf>,
}

#[tokio::main]
async fn main() -> ExitCode {
    init_tracing();
    let args = Args::parse();
    match start(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("hdfs-namenode: {err}");
            ExitCode::from(2)
        }
    }
}

fn start(args: &Args) -> Result<(), Box<dyn std::error::Error>> {
    let loaded = load_from_flags(&ConfigFlags {
        config: args.config.clone(),
        core_site: args.core_site.clone(),
        hdfs_site: args.hdfs_site.clone(),
        extra_xml: Vec::new(),
        drop_in: !args.no_drop_in,
        allow_xml: args.allow_xml,
    })?;
    report_warnings(&loaded.warnings);
    if args.standby {
        let name_dir = hdfs_namenode::local_name_dir(&loaded.settings.dfs_namenode_name_dir)?;
        let checkpoint = hdfs_namenode::checkpoint(&args.journal, &name_dir)?;
        tracing::info!(
            txid = checkpoint.txid,
            wrote = checkpoint.wrote,
            image = checkpoint
                .image
                .as_ref()
                .map(|path| path.display().to_string()),
            "standby checkpoint"
        );
        return Ok(());
    }
    hdfs_namenode::run(&loaded.settings)?;
    Ok(())
}
