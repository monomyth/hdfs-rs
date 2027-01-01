#![forbid(unsafe_code)]

use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;

use clap::Parser;
use hdfs_config::{init_tracing, load_from_flags, report_warnings, ConfigFlags};

#[derive(Parser)]
#[command(
    name = "hdfs-namenode",
    about = "hdfs-rs NameNode. --standby writes one checkpoint and exits. --standby --follow keeps tailing JournalNodes and never becomes active. Without --standby, --journal serves HA and becomes active on transitionToActive."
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
    /// With --standby, stay up and keep tailing. SIGTERM stops the process.
    /// This does not serve HA and does not fence an active NameNode.
    #[arg(long)]
    follow: bool,
    /// Journal directory, repeated once per quorum member. The directory that
    /// contains `current/`, or `current` itself.
    #[arg(long = "journal", value_name = "DIR")]
    journal: Vec<PathBuf>,
    /// Print each applied edit and the checkpoint txid on stdout.
    #[arg(long)]
    dump_tail: bool,
    /// PUT the new image to this active NameNode, `http://host:port`.
    #[arg(long = "upload-to", value_name = "URL")]
    upload_to: Option<String>,
    /// Listen for HA RPCs with disk resources available. Prints `ha-health-port`.
    #[arg(long)]
    health: bool,
    /// Listen for HA RPCs that fail `monitorHealth` with no resources.
    #[arg(long)]
    health_unhealthy: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    init_tracing();
    let args = Args::parse();
    let result = if args.follow {
        follow_main(&args).await
    } else {
        start(&args)
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("hdfs-namenode: {err}");
            ExitCode::from(2)
        }
    }
}

async fn follow_main(args: &Args) -> Result<(), Box<dyn std::error::Error>> {
    if !args.standby {
        return Err("--follow is only the long-lived standby; pass --standby --follow".into());
    }
    let loaded = load_from_flags(&ConfigFlags {
        config: args.config.clone(),
        core_site: args.core_site.clone(),
        hdfs_site: args.hdfs_site.clone(),
        extra_xml: Vec::new(),
        drop_in: !args.no_drop_in,
        allow_xml: args.allow_xml,
    })?;
    report_warnings(&loaded.warnings);
    install_pqe(&loaded)?;
    let shared = loaded
        .extra
        .get("dfs.namenode.shared.edits.dir")
        .cloned()
        .unwrap_or_default();
    if !shared.starts_with("qjournal://") {
        return Err(
            "a long-lived standby tails dfs.namenode.shared.edits.dir as qjournal://".into(),
        );
    }
    let name_dir = hdfs_namenode::local_name_dir(&loaded.settings.dfs_namenode_name_dir)?;
    let config = hdfs_namenode::config_from_extra(&loaded.extra)?;
    let stop = Arc::new(AtomicBool::new(false));
    let rpc_addr = if loaded.settings.dfs_namenode_rpc_address.is_empty() {
        "0.0.0.0:0".to_string()
    } else {
        loaded.settings.dfs_namenode_rpc_address.clone()
    };
    // `follow_qjournal` binds this HTTP port itself. The HA accept loop must
    // not bind it again: the second bind fails and the standby exits.
    hdfs_namenode::prepare_served(&name_dir, &[])?;
    hdfs_namenode::set_served_settings(&loaded.settings);
    hdfs_namenode::set_encryption_config_dirs(config_dirs_from_args(args));
    hdfs_namenode::set_served_topology(&loaded.extra);
    let listener = TcpListener::bind(&rpc_addr)?;
    let ha_port = listener.local_addr()?.port();
    println!("ha-rpc-port {ha_port}");
    let _ = std::io::Write::flush(&mut std::io::stdout());
    let stop_ha = Arc::clone(&stop);
    let ha_dir = name_dir.clone();
    let supergroup = configured_supergroup(&loaded.extra).to_string();
    let ha_thread = thread::spawn(move || {
        hdfs_namenode::serve_ha_tail_only(listener, ha_dir, &supergroup, &stop_ha)
    });
    let stop_task = Arc::clone(&stop);
    let task = tokio::task::spawn_blocking(move || {
        hdfs_namenode::follow_qjournal(&shared, &name_dir, &config, &stop_task)
    });
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    tokio::pin!(task);
    let outcome = tokio::select! {
        result = &mut task => result,
        _ = terminate.recv() => {
            stop.store(true, Ordering::SeqCst);
            task.await
        }
        _ = interrupt.recv() => {
            stop.store(true, Ordering::SeqCst);
            task.await
        }
    };
    stop.store(true, Ordering::SeqCst);
    outcome??;
    let _ = ha_thread.join();
    Ok(())
}

fn start(args: &Args) -> Result<(), Box<dyn std::error::Error>> {
    if args.health || args.health_unhealthy {
        return health_listen(args.health_unhealthy);
    }
    let loaded = load_from_flags(&ConfigFlags {
        config: args.config.clone(),
        core_site: args.core_site.clone(),
        hdfs_site: args.hdfs_site.clone(),
        extra_xml: Vec::new(),
        drop_in: !args.no_drop_in,
        allow_xml: args.allow_xml,
    })?;
    report_warnings(&loaded.warnings);
    install_pqe(&loaded)?;
    if args.standby {
        let name_dir = hdfs_namenode::local_name_dir(&loaded.settings.dfs_namenode_name_dir)?;
        let opts = hdfs_namenode::CheckpointOptions {
            dump_tail: args.dump_tail,
            upload_to: args.upload_to.clone(),
            transfer_timeout: hdfs_namenode::image_transfer_timeout(&loaded.extra)?,
        };
        let shared = loaded
            .extra
            .get("dfs.namenode.shared.edits.dir")
            .map(String::as_str)
            .unwrap_or("");
        let checkpoint = if args.journal.is_empty() && shared.starts_with("qjournal://") {
            // chip007 has the journal URI and no local journal disks. Java's
            // standby tails that URI. Local --journal directories remain for a
            // process that can read the journal disks.
            let in_progress = loaded
                .extra
                .get("dfs.ha.tail-edits.in-progress")
                .is_some_and(|value| value.eq_ignore_ascii_case("true"));
            hdfs_namenode::checkpoint_qjournal(shared, &name_dir, in_progress, &opts)?
        } else {
            hdfs_namenode::checkpoint_with(&args.journal, &name_dir, &opts)?
        };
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
    let shared = loaded
        .extra
        .get("dfs.namenode.shared.edits.dir")
        .map(String::as_str)
        .unwrap_or("");
    if shared.starts_with("qjournal://") {
        let name_dir = hdfs_namenode::local_name_dir(&loaded.settings.dfs_namenode_name_dir)?;
        let format = format_from_name_dir(&name_dir)?;
        let last_applied =
            hdfs_namenode::reachable_applied_txid(&loaded.settings.dfs_namenode_name_dir);
        hdfs_namenode::prepare_served(&name_dir, &[])?;
        hdfs_namenode::set_served_settings(&loaded.settings);
        hdfs_namenode::set_encryption_config_dirs(config_dirs_from_args(args));
        hdfs_namenode::set_served_topology(&loaded.extra);
        if let Some(seconds) = loaded.extra.get("dfs.namenode.lease-hard-limit-sec") {
            if let Ok(seconds) = seconds.trim().parse::<u64>() {
                hdfs_namenode::set_served_hard_limit_ms(seconds.saturating_mul(1000));
            }
        }
        apply_replication_config(&loaded.extra, loaded.settings.dfs_heartbeat_interval_sec)?;
        let addr = if loaded.settings.dfs_namenode_rpc_address.is_empty() {
            "0.0.0.0:8020"
        } else {
            loaded.settings.dfs_namenode_rpc_address.as_str()
        };
        let listener = TcpListener::bind(addr)?;
        let http = loaded
            .extra
            .get("dfs.namenode.http-address")
            .cloned()
            .unwrap_or_else(|| "0.0.0.0:9870".into());
        hdfs_namenode::set_http_address(&http);
        hdfs_namenode::set_http_meta(
            loaded.extra.clone(),
            addr,
            &std::env::var("HADOOP_LOG_DIR").unwrap_or_default(),
        );
        let follow = hdfs_namenode::config_from_extra(&loaded.extra)?;
        let state_context_enabled = loaded
            .extra
            .get("dfs.namenode.state.context.enabled")
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("true"));
        hdfs_namenode::set_ha_tail(hdfs_namenode::HaTailSettings {
            period: follow.period,
            in_progress: follow.in_progress,
            state_context_enabled,
            select_timeout: follow.select_timeout,
            http_open: follow.http_open,
            http_read: follow.http_read,
            log_roll_period_ms: follow.log_roll_period_ms,
            roll_rpc_timeout: follow.roll_rpc_timeout,
            roll_timeout: follow.roll_timeout,
            roll_retries: follow.roll_retries,
            roll_targets: hdfs_namenode::ha_roll_targets(&loaded.extra),
            checkpoint_period: follow.checkpoint_period,
            checkpoint_check: follow.checkpoint_check,
            checkpoint_txns: follow.checkpoint_txns,
            upload_targets: hdfs_namenode::ha_upload_targets(&loaded.extra),
            transfer_timeout: follow.transfer_timeout,
            safemode_min_datanodes: follow.safemode_min_datanodes,
            retention_purge: follow.purge,
            retention_checkpoints: follow.retain,
            extra_edits_retained: follow.extra_edits_retained,
            max_extra_edits_segments: follow.max_extra_edits_segments,
        });
        warn_standalone_ha();
        tracing::info!(%addr, uri = shared, last_applied, "namenode ha service");
        let reload_flags = ConfigFlags {
            config: args.config.clone(),
            core_site: args.core_site.clone(),
            hdfs_site: args.hdfs_site.clone(),
            extra_xml: Vec::new(),
            drop_in: !args.no_drop_in,
            allow_xml: args.allow_xml,
        };
        hdfs_namenode::set_supergroup_reloader(move || {
            let reloaded = load_from_flags(&reload_flags)
                .map_err(|err| hdfs_proto::HdfsError::Protocol(format!("reload config: {err}")))?;
            Ok(Some(configured_supergroup(&reloaded.extra).to_string()))
        });
        install_ha_shutdown_signals()?;
        let stop = AtomicBool::new(false);
        hdfs_namenode::serve_ha_qjournal_with_supergroup(
            listener,
            shared.to_string(),
            format,
            last_applied,
            hdfs_namenode::FailoverLease::held(),
            &stop,
            configured_supergroup(&loaded.extra),
        )?;
        return Ok(());
    }
    if !args.journal.is_empty() {
        let tail = hdfs_journalnode::inspect_journal(&args.journal[0])?;
        let format = hdfs_journalnode::JournalFormat {
            namespace_id: tail.namespace_id,
            cluster_id: tail.cluster_id,
            ctime: tail.ctime,
            layout_version: tail.layout_version,
        };
        let journal_id = journal_id_of(&args.journal[0]);
        let last_applied =
            hdfs_namenode::reachable_applied_txid(&loaded.settings.dfs_namenode_name_dir);
        let name_dir = hdfs_namenode::local_name_dir(&loaded.settings.dfs_namenode_name_dir)?;
        hdfs_namenode::prepare_served(&name_dir, &args.journal)?;
        hdfs_namenode::set_served_settings(&loaded.settings);
        hdfs_namenode::set_encryption_config_dirs(config_dirs_from_args(args));
        hdfs_namenode::set_served_topology(&loaded.extra);
        if let Some(seconds) = loaded.extra.get("dfs.namenode.lease-hard-limit-sec") {
            if let Ok(seconds) = seconds.trim().parse::<u64>() {
                hdfs_namenode::set_served_hard_limit_ms(seconds.saturating_mul(1000));
            }
        }
        apply_replication_config(&loaded.extra, loaded.settings.dfs_heartbeat_interval_sec)?;
        let addr = if loaded.settings.dfs_namenode_rpc_address.is_empty() {
            "0.0.0.0:8020"
        } else {
            loaded.settings.dfs_namenode_rpc_address.as_str()
        };
        let listener = TcpListener::bind(addr)?;
        let http = loaded
            .extra
            .get("dfs.namenode.http-address")
            .cloned()
            .unwrap_or_else(|| "0.0.0.0:9870".into());
        hdfs_namenode::set_http_address(&http);
        hdfs_namenode::set_http_meta(
            loaded.extra.clone(),
            addr,
            &std::env::var("HADOOP_LOG_DIR").unwrap_or_default(),
        );
        warn_standalone_ha();
        tracing::info!(%addr, %journal_id, last_applied, "namenode ha service");
        install_ha_shutdown_signals()?;
        let stop = AtomicBool::new(false);
        hdfs_namenode::serve_ha_with_supergroup(
            listener,
            args.journal.clone(),
            journal_id,
            format,
            last_applied,
            hdfs_namenode::FailoverLease::held(),
            &stop,
            configured_supergroup(&loaded.extra),
        )?;
        return Ok(());
    }
    hdfs_namenode::run(&loaded.settings)?;
    Ok(())
}

fn install_ha_shutdown_signals() -> std::io::Result<()> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::spawn(async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        tracing::info!("namenode received a stop signal");
        hdfs_namenode::request_daemon_shutdown();
        thread::spawn(|| {
            thread::sleep(std::time::Duration::from_secs(10));
            eprintln!("hdfs-namenode: shutdown did not finish within 10 s");
            std::process::exit(2);
        });
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
        eprintln!("hdfs-namenode: second stop signal, exiting now");
        std::process::exit(2);
    });
    Ok(())
}

fn warn_standalone_ha() {
    eprintln!(
        "warning: this standalone HA service can take over the journals (newEpoch, fencing, startLogSegment, journal, finalize). A read-only standby is --standby --follow."
    );
    tracing::warn!(
        "standalone HA service can take over the journals; use --standby --follow to stay read-only"
    );
}

fn format_from_name_dir(
    name_dir: &Path,
) -> Result<hdfs_journalnode::JournalFormat, hdfs_proto::HdfsError> {
    let path = name_dir.join("current").join("VERSION");
    let text = fs::read_to_string(&path).map_err(|err| {
        hdfs_proto::HdfsError::Protocol(format!(
            "name directory {} has no VERSION ({err})",
            path.display()
        ))
    })?;
    let field = |key: &str| -> Result<String, hdfs_proto::HdfsError> {
        text.lines()
            .find_map(|line| {
                let line = line.trim();
                let rest = line.strip_prefix(key)?;
                rest.strip_prefix('=').map(|value| value.trim().to_string())
            })
            .ok_or_else(|| {
                hdfs_proto::HdfsError::Protocol(format!("{} has no {key}", path.display()))
            })
    };
    let layout_version = field("layoutVersion")?.parse::<i32>().map_err(|_| {
        hdfs_proto::HdfsError::Protocol(format!("{} layoutVersion is not an int", path.display()))
    })?;
    let namespace_id = field("namespaceID")?.parse::<i32>().map_err(|_| {
        hdfs_proto::HdfsError::Protocol(format!("{} namespaceID is not an int", path.display()))
    })?;
    let ctime = field("cTime")
        .unwrap_or_else(|_| "0".into())
        .parse::<i64>()
        .map_err(|_| {
            hdfs_proto::HdfsError::Protocol(format!("{} cTime is not an int", path.display()))
        })?;
    Ok(hdfs_journalnode::JournalFormat {
        namespace_id,
        cluster_id: field("clusterID")?,
        ctime,
        layout_version,
    })
}

fn health_listen(unhealthy: bool) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    println!("ha-health-port {port}");
    let _ = std::io::Write::flush(&mut std::io::stdout());
    let stop = AtomicBool::new(false);
    let format = hdfs_journalnode::JournalFormat::hadoop_3_5(0, "CID-health");
    let lease = hdfs_namenode::FailoverLease::held();
    if unhealthy {
        hdfs_namenode::serve_ha_without_resources(
            listener,
            Vec::new(),
            "ns1".into(),
            format,
            0,
            lease,
            &stop,
        )?;
    } else {
        hdfs_namenode::serve_ha(listener, Vec::new(), "ns1".into(), format, 0, lease, &stop)?;
    }
    Ok(())
}

fn apply_replication_config(
    extra: &std::collections::BTreeMap<String, String>,
    heartbeat: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let heartbeat = if heartbeat == 0 { 3 } else { heartbeat };
    let recheck = extra
        .get("dfs.namenode.heartbeat.recheck-interval")
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(300_000);
    let pending = extra
        .get("dfs.namenode.reconstruction.pending.timeout-sec")
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(300)
        .saturating_mul(1000);
    let invalidate_limit = extra
        .get("dfs.block.invalidate.limit")
        .and_then(|value| value.trim().parse::<usize>().ok())
        .unwrap_or(1000);
    hdfs_namenode::set_served_replication_timing(recheck, heartbeat, pending);
    hdfs_namenode::set_served_invalidate_limit(invalidate_limit);
    tracing::info!(
        recheck,
        heartbeat,
        pending,
        invalidate_limit,
        "replication timing"
    );
    if let Some(path) = extra.get("dfs.hosts.exclude") {
        if !path.trim().is_empty() {
            hdfs_namenode::set_served_exclude_file(PathBuf::from(path.trim()));
        }
    }
    if let Some(provider) = extra.get("dfs.namenode.hosts.provider.classname") {
        if !provider.trim().is_empty() {
            hdfs_namenode::set_served_hosts_provider(provider.trim().to_string());
        }
    }
    if let Some(raw) = extra.get("dfs.namenode.block-placement.min-blocks-for.write") {
        let min = raw
            .trim()
            .parse::<u32>()
            .ok()
            .filter(|v| *v <= i32::MAX as u32)
            .ok_or_else(|| {
                format!(
                    "dfs.namenode.block-placement.min-blocks-for.write is not a nonnegative integer: {raw}"
                )
            })?;
        hdfs_namenode::set_served_min_blocks_for_write(u64::from(min));
    }
    if let Some(min_maint) = extra
        .get("dfs.namenode.maintenance.replication.min")
        .and_then(|value| value.trim().parse::<u32>().ok())
    {
        hdfs_namenode::set_served_min_maintenance_replication(min_maint);
    }
    if let Some(path) = extra.get("dfs.hosts") {
        if !path.trim().is_empty() {
            hdfs_namenode::set_served_include_file(PathBuf::from(path.trim()));
        }
    }
    Ok(())
}

fn install_pqe(loaded: &hdfs_config::LoadedConfig) -> Result<(), Box<dyn std::error::Error>> {
    let security = hdfs_config::rpc_security(&loaded.settings)?;
    hdfs_pqe::install_rpc_security(security.clone());
    hdfs_namenode::set_rpc_security(security.clone());
    let transfer = hdfs_config::transfer_security(&loaded.settings)?;
    hdfs_pqe::install_transfer_security(transfer);
    hdfs_namenode::install_policy(hdfs_namenode::TokenPolicy {
        tokens_enabled: loaded.settings.dfs_block_access_token_enable,
        encrypt: loaded.settings.dfs_encrypt_data_transfer,
        cipher: loaded
            .settings
            .dfs_encrypt_data_transfer_cipher_suites
            .clone(),
        key_update_interval_ms: loaded
            .settings
            .dfs_block_access_key_update_interval_min
            .saturating_mul(60_000),
        token_lifetime_ms: loaded
            .settings
            .dfs_block_access_token_lifetime_min
            .saturating_mul(60_000),
        identity: security.identity.clone(),
    });
    Ok(())
}

fn configured_supergroup(extra: &std::collections::BTreeMap<String, String>) -> &str {
    extra
        .get("dfs.permissions.superusergroup")
        .map(String::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or("supergroup")
}

fn journal_id_of(path: &Path) -> String {
    let name = path.file_name().and_then(|name| name.to_str());
    if name == Some("current") {
        path.parent()
            .and_then(|parent| parent.file_name())
            .and_then(|name| name.to_str())
            .unwrap_or("ns1")
            .to_string()
    } else {
        name.unwrap_or("ns1").to_string()
    }
}

fn config_dirs_from_args(args: &Args) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    for p in [&args.core_site, &args.hdfs_site, &args.config] {
        if let Some(parent) = p.as_ref().and_then(|f| f.parent()) {
            let pb = parent.to_path_buf();
            if !pb.as_os_str().is_empty() && !dirs.contains(&pb) {
                dirs.push(pb);
            }
        }
    }
    dirs
}
