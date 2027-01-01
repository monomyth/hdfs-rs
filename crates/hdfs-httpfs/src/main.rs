#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use hdfs_httpfs::config::{AccessMode, HttpFsConfig};
use hdfs_httpfs::server::HttpFsServer;

#[derive(Parser, Debug)]
#[command(
    name = "hdfs-httpfs",
    about = "Hadoop 3.5.0 compatible HttpFS HTTP gateway for HDFS"
)]
struct Args {
    /// Directory containing core-site.xml, hdfs-site.xml, and httpfs-site.xml
    #[arg(long)]
    config_dir: Option<PathBuf>,

    /// Bind host override (default: httpfs.http.hostname or 0.0.0.0)
    #[arg(long)]
    host: Option<String>,

    /// Bind port override (default: httpfs.http.port or 14000)
    #[arg(long)]
    port: Option<u16>,

    /// Override single NameNode RPC address (e.g. 127.0.0.1:8020)
    #[arg(long)]
    namenode: Option<String>,

    /// Access mode override: read-write or read-only
    #[arg(long)]
    access_mode: Option<String>,

    /// Allow anonymous requests without user.name
    #[arg(long)]
    anonymous_allowed: Option<bool>,

    /// Enable HTTPS with PEM certificate and private key
    #[arg(long)]
    tls_cert: Option<PathBuf>,

    /// PEM private key for HTTPS
    #[arg(long)]
    tls_key: Option<PathBuf>,
}

fn main() -> ExitCode {
    hdfs_config::init_tracing();
    let args = Args::parse();

    let conf_dir = args
        .config_dir
        .or_else(|| std::env::var_os("HTTPFS_CONFIG").map(PathBuf::from))
        .or_else(|| std::env::var_os("HADOOP_CONF_DIR").map(PathBuf::from));

    let mut cfg = match HttpFsConfig::load(conf_dir.as_deref(), args.namenode.as_deref()) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("hdfs-httpfs: {e}");
            return ExitCode::from(2);
        }
    };

    if let Some(host) = args.host {
        cfg.bind_host = host;
    }
    if let Some(port) = args.port {
        cfg.bind_port = port;
    }
    if let Some(mode) = args.access_mode {
        match AccessMode::parse(&mode) {
            Ok(m) => cfg.access_mode = m,
            Err(e) => {
                eprintln!("hdfs-httpfs: {e}");
                return ExitCode::from(2);
            }
        }
    }
    if let Some(anon) = args.anonymous_allowed {
        cfg.anonymous_allowed = anon;
    }
    if args.tls_cert.is_some() || args.tls_key.is_some() {
        cfg.ssl_enabled = true;
        cfg.tls_cert = args.tls_cert.or(cfg.tls_cert);
        cfg.tls_key = args.tls_key.or(cfg.tls_key);
    }

    let server = match HttpFsServer::bind(cfg) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("hdfs-httpfs: {e}");
            return ExitCode::from(1);
        }
    };

    server.serve();
    ExitCode::SUCCESS
}
