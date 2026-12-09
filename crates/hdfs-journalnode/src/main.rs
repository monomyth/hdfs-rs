#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use hdfs_config::{init_tracing, load_from_flags, report_warnings, ConfigFlags};

#[derive(Parser)]
#[command(
    name = "hdfs-journalnode",
    about = "hdfs-rs JournalNode. Serves QJournalProtocol on dfs.journalnode.rpc-address."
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
}

fn main() -> ExitCode {
    init_tracing();
    let args = Args::parse();
    match start(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("hdfs-journalnode: {err}");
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
    hdfs_journalnode::run_with(&loaded.settings, &loaded.extra)?;
    Ok(())
}
