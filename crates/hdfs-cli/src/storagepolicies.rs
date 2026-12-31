//! `hdfs storagepolicies` — port of Hadoop 3.5.0 `StoragePolicyAdmin`.

use hdfs_client::{
    get_file_storage_policy_id, get_storage_policies, satisfy_storage_policy, set_storage_policy,
    unset_storage_policy, Names, Rpc,
};
use hdfs_proto::vendor::hadoop::hdfs::{BlockStoragePolicyProto, StorageTypeProto};
use hdfs_proto::HdfsError;

fn format_storage_type(raw: i32) -> &'static str {
    match StorageTypeProto::try_from(raw) {
        Ok(StorageTypeProto::Disk) => "DISK",
        Ok(StorageTypeProto::Ssd) => "SSD",
        Ok(StorageTypeProto::Archive) => "ARCHIVE",
        Ok(StorageTypeProto::RamDisk) => "RAM_DISK",
        Ok(StorageTypeProto::Provided) => "PROVIDED",
        Ok(StorageTypeProto::Nvdimm) => "NVDIMM",
        Err(_) => "DISK",
    }
}

fn format_type_list(types: Option<&hdfs_proto::vendor::hadoop::hdfs::StorageTypesProto>) -> String {
    match types {
        Some(list) => list
            .storage_types
            .iter()
            .map(|t| format_storage_type(*t))
            .collect::<Vec<_>>()
            .join(", "),
        None => String::new(),
    }
}

/// Exact port of `BlockStoragePolicy.toString()`.
pub fn format_policy(p: &BlockStoragePolicyProto) -> String {
    format!(
        "BlockStoragePolicy{{{}:{}, storageTypes=[{}], creationFallbacks=[{}], replicationFallbacks=[{}]}}",
        p.name,
        p.policy_id,
        format_type_list(Some(&p.creation_policy)),
        format_type_list(p.creation_fallback_policy.as_ref()),
        format_type_list(p.replication_fallback_policy.as_ref()),
    )
}

fn pop_opt(args: &[String], flag: &str) -> Option<String> {
    args.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone())
}

fn usage() -> &'static str {
    concat!(
        "Usage: hdfs storagepolicies [COMMAND]\n",
        "\t[-listPolicies]\n",
        "\t[-setStoragePolicy -path <path> -policy <policy>]\n",
        "\t[-getStoragePolicy -path <path>]\n",
        "\t[-unsetStoragePolicy -path <path>]\n",
        "\t[-satisfyStoragePolicy -path <path>]"
    )
}

pub fn execute<R: Rpc>(rpc: &mut Names<'_, R>, args: &[String]) -> Result<String, HdfsError> {
    let Some(cmd) = args.first().map(String::as_str) else {
        return Err(HdfsError::InvalidArgument(usage().to_string()));
    };
    let rest = &args[1..];
    match cmd {
        "-listPolicies" => {
            let policies = get_storage_policies(rpc)?;
            let mut out = String::from(
                "Block Storage Policies:
",
            );
            for p in &policies {
                out.push('\t');
                out.push_str(&format_policy(p));
                out.push('\n');
            }
            Ok(out)
        }
        "-getStoragePolicy" => {
            let Some(path) = pop_opt(rest, "-path") else {
                return Err(HdfsError::InvalidArgument(
                    "Please specify the path with -path.".into(),
                ));
            };
            let id = get_file_storage_policy_id(rpc, &path)?;
            if id == 0 {
                return Ok(format!(
                    "The storage policy of {path} is unspecified
"
                ));
            }
            let policies = get_storage_policies(rpc)?;
            if let Some(found) = policies.iter().find(|p| p.policy_id == u32::from(id)) {
                Ok(format!(
                    "The storage policy of {path}:
{}
",
                    format_policy(found)
                ))
            } else {
                Ok(format!(
                    "The storage policy of {path} is unspecified
"
                ))
            }
        }
        "-setStoragePolicy" => {
            let Some(path) = pop_opt(rest, "-path") else {
                return Err(HdfsError::InvalidArgument(
                    "Please specify the path for setting the storage policy.".into(),
                ));
            };
            let Some(policy) = pop_opt(rest, "-policy") else {
                return Err(HdfsError::InvalidArgument(
                    "Please specify the policy name.".into(),
                ));
            };
            set_storage_policy(rpc, &path, &policy)?;
            Ok(format!(
                "Set storage policy {policy} on {path}
"
            ))
        }
        "-unsetStoragePolicy" => {
            let Some(path) = pop_opt(rest, "-path") else {
                return Err(HdfsError::InvalidArgument(
                    "Please specify the path from which the storage policy will be unset.".into(),
                ));
            };
            unset_storage_policy(rpc, &path)?;
            Ok(format!(
                "Unset storage policy from {path}
"
            ))
        }
        "-satisfyStoragePolicy" => {
            let Some(path) = pop_opt(rest, "-path") else {
                return Err(HdfsError::InvalidArgument(
                    "Please specify the path for setting the storage policy.".into(),
                ));
            };
            satisfy_storage_policy(rpc, &path)?;
            Ok(format!(
                "Scheduled blocks to move based on the current storage policy on {path}
"
            ))
        }
        other => Err(HdfsError::InvalidArgument(format!(
            "Can't understand command '{other}'
{}",
            usage()
        ))),
    }
}
