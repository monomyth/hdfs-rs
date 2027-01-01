//! `hdfs crypto` command, ported from Hadoop 3.5.0 `CryptoAdmin.java`.

use hdfs_client::crypto::{
    create_encryption_zone, format_file_encryption_info, get_file_encryption_info,
    list_encryption_zones, provision_ez_trash, reencrypt_encryption_zone,
};
use hdfs_client::{Names, Rpc};
use hdfs_proto::HdfsError;

fn usage() -> &'static str {
    concat!(
        "Usage: hdfs crypto [COMMAND]\n",
        "\t[-createZone -keyName <keyName> -path <path>]\n",
        "\t[-listZones]\n",
        "\t[-provisionTrash -path <path>]\n",
        "\t[-getFileEncryptionInfo -path <path>]\n",
        "\t[-reencryptZone <action> -path <zone>]"
    )
}

fn pop_opt(args: &[String], flag: &str) -> Option<String> {
    args.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone())
}

pub fn execute<R: Rpc>(rpc: &mut Names<'_, R>, args: &[String]) -> Result<String, HdfsError> {
    let Some(cmd) = args.first().map(String::as_str) else {
        return Err(HdfsError::InvalidArgument(usage().to_string()));
    };
    let rest = &args[1..];
    match cmd {
        "-createZone" => {
            let path = pop_opt(rest, "-path").ok_or_else(|| {
                HdfsError::InvalidArgument("You must specify a path with -path.".into())
            })?;
            let key_name = pop_opt(rest, "-keyName").ok_or_else(|| {
                HdfsError::InvalidArgument("You must specify a key name with -keyName.".into())
            })?;
            create_encryption_zone(rpc, &path, &key_name, true)?;
            Ok(format!("Added encryption zone {path}\n"))
        }
        "-listZones" => {
            if !rest.is_empty() {
                return Err(HdfsError::InvalidArgument(format!(
                    "Can't understand argument: {}",
                    rest[0]
                )));
            }
            let zones = list_encryption_zones(rpc)?;
            let mut out = String::new();
            let width = zones.iter().map(|z| z.path.len()).max().unwrap_or(0);
            for z in zones {
                out.push_str(&format!("{:<width$}  {}\n", z.path, z.key_name));
            }
            Ok(out)
        }
        "-getFileEncryptionInfo" => {
            let path = pop_opt(rest, "-path").ok_or_else(|| {
                HdfsError::InvalidArgument("You must specify a path with -path.".into())
            })?;
            let fei = get_file_encryption_info(rpc, &path)?;
            match fei {
                Some(info) => Ok(format!("{}\n", format_file_encryption_info(&info))),
                None => Err(HdfsError::InvalidArgument(format!(
                    "No FileEncryptionInfo found for path {path}"
                ))),
            }
        }
        "-provisionTrash" => {
            let path = pop_opt(rest, "-path").ok_or_else(|| {
                HdfsError::InvalidArgument("You must specify a path with -path.".into())
            })?;
            provision_ez_trash(rpc, &path)?;
            Ok(format!("Created a trash directory for {path}\n"))
        }
        "-reencryptZone" => {
            let path = pop_opt(rest, "-path").ok_or_else(|| {
                HdfsError::InvalidArgument("You must specify a path with -path.".into())
            })?;
            let start = rest.iter().any(|a| a == "-start");
            let cancel = rest.iter().any(|a| a == "-cancel");
            if start == cancel {
                return Err(HdfsError::InvalidArgument(
                    "You must specify either -start or -cancel.".into(),
                ));
            }
            reencrypt_encryption_zone(rpc, &path, start)?;
            Ok(format!("Queued zone {path} for re-encryption.\n"))
        }
        "-help" | "--help" => Ok(format!("{}\n", usage())),
        other => Err(HdfsError::InvalidArgument(format!(
            "Can't understand command '{other}'\n{}",
            usage()
        ))),
    }
}
