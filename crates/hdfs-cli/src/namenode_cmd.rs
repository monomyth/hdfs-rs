use std::fs;
use std::path::PathBuf;

use hdfs_config::{load_from_flags, report_warnings, ConfigFlags};
use hdfs_journalnode::LAYOUT_VERSION;
use hdfs_proto::HdfsError;

use crate::{print_text, run_server, CliError, ServerArgs};

/// Parsed `hdfs namenode` flags this binary implements.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NamenodeCommand {
    Serve(ServerArgs),
    Format {
        server: ServerArgs,
        force: bool,
        non_interactive: bool,
        cluster_id: Option<String>,
    },
    MetadataVersion {
        server: ServerArgs,
    },
    Help,
}

pub fn parse_namenode(args: &[String]) -> Result<NamenodeCommand, String> {
    let mut server = ServerArgs {
        config: None,
        core_site: None,
        hdfs_site: None,
        no_drop_in: false,
        allow_xml: false,
    };
    let mut format = false;
    let mut metadata_version = false;
    let mut force = false;
    let mut non_interactive = false;
    let mut cluster_id: Option<String> = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-format" | "--format" => format = true,
            "-metadataVersion" | "--metadataVersion" | "-metadata-version" => {
                metadata_version = true;
            }
            "-force" | "--force" => force = true,
            "-nonInteractive" | "--non-interactive" | "-non-interactive" => {
                non_interactive = true;
            }
            "-clusterid" | "--clusterid" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err("missing value for -clusterid".into());
                };
                cluster_id = Some(val.clone());
            }
            "--config" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err("missing value for --config".into());
                };
                server.config = Some(PathBuf::from(val));
            }
            "--core-site" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err("missing value for --core-site".into());
                };
                server.core_site = Some(PathBuf::from(val));
            }
            "--hdfs-site" => {
                i += 1;
                let Some(val) = args.get(i) else {
                    return Err("missing value for --hdfs-site".into());
                };
                server.hdfs_site = Some(PathBuf::from(val));
            }
            "--no-drop-in" => server.no_drop_in = true,
            "--allow-xml" => server.allow_xml = true,
            "-help" | "--help" | "help" => return Ok(NamenodeCommand::Help),
            other => {
                return Err(format!(
                    "unknown namenode option {other}; expected -format [-clusterid <id>] [-force] [-nonInteractive], -metadataVersion, or config flags"
                ));
            }
        }
        i += 1;
    }
    if format && metadata_version {
        return Err("cannot combine -format and -metadataVersion".into());
    }
    if metadata_version {
        return Ok(NamenodeCommand::MetadataVersion { server });
    }
    if format {
        return Ok(NamenodeCommand::Format {
            server,
            force,
            non_interactive,
            cluster_id,
        });
    }
    Ok(NamenodeCommand::Serve(server))
}

pub fn run_namenode_command(args: &[String]) -> Result<(), CliError> {
    match parse_namenode(args).map_err(CliError::Usage)? {
        NamenodeCommand::Help => print_text(
            "usage: hdfs namenode [-format [-clusterid <id>] [-force] [-nonInteractive]] | [-metadataVersion] | config flags\n",
        ),
        NamenodeCommand::Serve(server) => run_server(&server, hdfs_namenode::run),
        NamenodeCommand::Format {
            server,
            force,
            non_interactive,
            cluster_id,
        } => {
            let loaded = load_server(&server)?;
            let dirs = hdfs_namenode::local_name_dirs(&loaded.settings.dfs_namenode_name_dir)?;
            let report = hdfs_namenode::format_name_dirs(
                &dirs,
                &hdfs_namenode::FormatOptions {
                    cluster_id,
                    force,
                    non_interactive,
                },
            )?;
            for dir in &report.directories {
                print_text(&format!(
                    "Formatted {} (namespaceID={}, clusterID={}, blockpoolID={}, layoutVersion={})\n",
                    dir.display(),
                    report.namespace_id,
                    report.cluster_id,
                    report.blockpool_id,
                    report.layout_version,
                ))?;
            }
            Ok(())
        }
        NamenodeCommand::MetadataVersion { server } => {
            let loaded = load_server(&server)?;
            let dirs = hdfs_namenode::local_name_dirs(&loaded.settings.dfs_namenode_name_dir)?;
            print_text(&metadata_version_text(&dirs)?)
        }
    }
}

fn load_server(server: &ServerArgs) -> Result<hdfs_config::LoadedConfig, CliError> {
    let loaded = load_from_flags(&ConfigFlags {
        config: server.config.clone(),
        core_site: server.core_site.clone(),
        hdfs_site: server.hdfs_site.clone(),
        extra_xml: Vec::new(),
        drop_in: !server.no_drop_in,
        allow_xml: server.allow_xml,
    })?;
    report_warnings(&loaded.warnings);
    Ok(loaded)
}

/// Hadoop `FSImage.recoverTransitionRead` for `StartupOption.METADATAVERSION`.
pub fn metadata_version_text(dirs: &[PathBuf]) -> Result<String, HdfsError> {
    if dirs.is_empty() {
        return Err(HdfsError::InvalidArgument(
            "no name directory configured".into(),
        ));
    }
    let mut layout = None;
    for dir in dirs {
        if !dir.exists() {
            return Err(HdfsError::Protocol(format!(
                "storage directory {} does not exist or is not accessible.",
                dir.display()
            )));
        }
        let version = dir.join("current").join("VERSION");
        if !version.is_file() {
            return Err(HdfsError::Protocol("NameNode is not formatted.".into()));
        }
        let text = fs::read_to_string(&version)
            .map_err(|err| HdfsError::Protocol(format!("{}: {err}", version.display())))?;
        let value = version_field(&text, "layoutVersion").ok_or_else(|| {
            HdfsError::Protocol(format!("{} has no layoutVersion", version.display()))
        })?;
        let parsed = value.parse::<i32>().map_err(|_| {
            HdfsError::Protocol(format!("{} layoutVersion is not an int", version.display()))
        })?;
        match layout {
            None => layout = Some(parsed),
            Some(seen) if seen != parsed => {
                return Err(HdfsError::Protocol(format!(
                    "layoutVersion mismatch: {seen} vs {parsed} in {}",
                    dir.display()
                )));
            }
            Some(_) => {}
        }
    }
    let image = layout.unwrap_or(LAYOUT_VERSION);
    Ok(format!(
        "HDFS Image Version: {image}\nSoftware format version: {LAYOUT_VERSION}\n"
    ))
}

fn version_field(text: &str, key: &str) -> Option<String> {
    text.lines().find_map(|line| {
        let line = line.trim();
        let rest = line.strip_prefix(key)?;
        rest.strip_prefix('=').map(|value| value.trim().to_string())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn parses_format_and_metadata_version() {
        match parse_namenode(&args(&["-format", "-force", "-nonInteractive"])).unwrap() {
            NamenodeCommand::Format {
                force,
                non_interactive,
                ..
            } => {
                assert!(force);
                assert!(non_interactive);
            }
            other => panic!("{other:?}"),
        }
        match parse_namenode(&args(&["-metadataVersion"])).unwrap() {
            NamenodeCommand::MetadataVersion { .. } => {}
            other => panic!("{other:?}"),
        }
        assert!(parse_namenode(&args(&["-bootstrapStandby"])).is_err());
        assert!(parse_namenode(&args(&["-initializeSharedEdits"])).is_err());
    }

    #[test]
    fn metadata_version_reads_formatted_storage() {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-rs-mdv-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        hdfs_namenode::format_name_dirs(
            std::slice::from_ref(&dir),
            &hdfs_namenode::FormatOptions {
                cluster_id: Some("CID-mdv".into()),
                force: true,
                non_interactive: true,
            },
        )
        .unwrap();
        let text = metadata_version_text(std::slice::from_ref(&dir)).unwrap();
        assert_eq!(
            text,
            "HDFS Image Version: -67\nSoftware format version: -67\n"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
