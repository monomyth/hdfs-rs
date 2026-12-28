//! `hdfs getconf` — Hadoop 3.5.0 `GetConf` flags over `hdfs-config`.

use hdfs_config::LoadedConfig;
use hdfs_datanode::namenode_endpoints;

#[derive(Debug, PartialEq, Eq)]
pub enum GetConfOp {
    NameNodes,
    SecondaryNameNodes,
    BackupNodes,
    JournalNodes,
    IncludeFile,
    ExcludeFile,
    NnRpcAddresses,
    ConfKey(String),
}

pub fn parse_getconf(args: &[String]) -> Result<GetConfOp, String> {
    match args {
        [flag] if eq_flag(flag, "-namenodes") => Ok(GetConfOp::NameNodes),
        [flag] if eq_flag(flag, "-secondaryNameNodes") => Ok(GetConfOp::SecondaryNameNodes),
        [flag] if eq_flag(flag, "-backupNodes") => Ok(GetConfOp::BackupNodes),
        [flag] if eq_flag(flag, "-journalNodes") => Ok(GetConfOp::JournalNodes),
        [flag] if eq_flag(flag, "-includeFile") => Ok(GetConfOp::IncludeFile),
        [flag] if eq_flag(flag, "-excludeFile") => Ok(GetConfOp::ExcludeFile),
        [flag] if eq_flag(flag, "-nnRpcAddresses") => Ok(GetConfOp::NnRpcAddresses),
        [flag, key] if eq_flag(flag, "-confKey") => Ok(GetConfOp::ConfKey(key.clone())),
        [flag] if eq_flag(flag, "-confKey") => {
            Err("usage: hdfs getconf -confKey [key]".into())
        }
        [flag] if eq_flag(flag, "-storagePolicies") => Err(
            "hdfs getconf -storagePolicies is not a Hadoop 3.5.0 GetConf flag; use hdfs storagepolicies -listPolicies"
                .into(),
        ),
        [] | [..] if args.iter().any(|arg| arg == "-help" || arg == "help") => Err(usage()),
        [] => Err(usage()),
        [flag, ..] => Err(format!("unknown getconf option {flag}; {}", usage())),
    }
}

pub fn getconf_text(loaded: &LoadedConfig, op: &GetConfOp) -> Result<String, String> {
    match op {
        GetConfOp::NameNodes => Ok(format!("{}\n", host_list(&nn_rpc_addresses(loaded)))),
        GetConfOp::SecondaryNameNodes => Ok(format!(
            "{}\n",
            host_list(&addresses_for_prefix(
                loaded,
                "dfs.namenode.secondary.http-address"
            ))
        )),
        GetConfOp::BackupNodes => Ok(format!(
            "{}\n",
            host_list(&addresses_for_prefix(loaded, "dfs.namenode.backup.address"))
        )),
        GetConfOp::JournalNodes => {
            let mut nodes = journal_nodes(loaded);
            nodes.sort();
            nodes.dedup();
            Ok(format!("{}\n", nodes.join(" ")))
        }
        GetConfOp::IncludeFile => required_key(loaded, "dfs.hosts"),
        GetConfOp::ExcludeFile => required_key(loaded, "dfs.hosts.exclude"),
        GetConfOp::NnRpcAddresses => {
            let addresses = nn_rpc_addresses(loaded);
            if addresses.is_empty() {
                return Err("Did not get namenode service rpc addresses.".into());
            }
            let mut out = String::new();
            for address in addresses {
                out.push_str(&address);
                out.push('\n');
            }
            Ok(out)
        }
        GetConfOp::ConfKey(key) => match config_value(loaded, key) {
            Some(value) => Ok(format!("{value}\n")),
            None => Err(format!("Configuration {key} is missing.")),
        },
    }
}

fn usage() -> String {
    "usage: hdfs getconf [-namenodes] [-secondaryNameNodes] [-backupNodes] [-journalNodes] [-includeFile] [-excludeFile] [-nnRpcAddresses] [-confKey <key>]".into()
}

fn eq_flag(flag: &str, expected: &str) -> bool {
    flag.eq_ignore_ascii_case(expected)
}

fn required_key(loaded: &LoadedConfig, key: &str) -> Result<String, String> {
    match config_value(loaded, key) {
        Some(value) if !value.is_empty() => Ok(format!("{value}\n")),
        _ => Err(format!("Configuration {key} is missing.")),
    }
}

fn nn_rpc_addresses(loaded: &LoadedConfig) -> Vec<String> {
    let endpoints = namenode_endpoints(&loaded.settings, &loaded.extra);
    if !endpoints.is_empty() {
        return endpoints
            .into_iter()
            .map(|endpoint| endpoint.rpc_address)
            .collect();
    }
    if let Some(host) = loaded.settings.fs_default_fs.strip_prefix("hdfs://") {
        let authority = host.split('/').next().unwrap_or("");
        if authority.contains(':') {
            return vec![authority.to_string()];
        }
        if !authority.is_empty() && authority != loaded.settings.fs_default_fs {
            return vec![format!("{authority}:8020")];
        }
    }
    Vec::new()
}

fn addresses_for_prefix(loaded: &LoadedConfig, prefix: &str) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(value) = config_value(loaded, prefix) {
        if !value.is_empty() {
            out.push(value);
        }
    }
    for (key, value) in &loaded.extra {
        if key.starts_with(&format!("{prefix}.")) && !value.is_empty() {
            out.push(value.clone());
        }
    }
    out
}

fn journal_nodes(loaded: &LoadedConfig) -> Vec<String> {
    let mut out = Vec::new();
    for value in loaded.extra.values() {
        collect_qjournal(value, &mut out);
    }
    if let Some(shared) = loaded.extra.get("dfs.namenode.shared.edits.dir") {
        collect_qjournal(shared, &mut out);
    }
    out
}

fn collect_qjournal(value: &str, out: &mut Vec<String>) {
    for part in value.split(|ch: char| ch == ',' || ch.is_whitespace()) {
        let Some(rest) = part.strip_prefix("qjournal://") else {
            continue;
        };
        let hosts = rest.split('/').next().unwrap_or("");
        for host in hosts.split(';') {
            if !host.is_empty() {
                out.push(host.to_string());
            }
        }
    }
}

fn host_list(addresses: &[String]) -> String {
    addresses
        .iter()
        .map(|address| host_of(address))
        .collect::<Vec<_>>()
        .join(" ")
}

fn host_of(address: &str) -> String {
    if let Some(stripped) = address.strip_prefix('[') {
        return stripped.split(']').next().unwrap_or(address).to_string();
    }
    address
        .rsplit_once(':')
        .map(|(host, _)| host.to_string())
        .unwrap_or_else(|| address.to_string())
}

fn config_value(loaded: &LoadedConfig, key: &str) -> Option<String> {
    if let Some(value) = loaded.extra.get(key) {
        return Some(value.clone());
    }
    let json = serde_json::to_value(&loaded.settings).ok()?;
    json.get(key).map(json_to_string)
}

fn json_to_string(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Number(number) => number.to_string(),
        serde_json::Value::Bool(flag) => flag.to_string(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hdfs_config::{load, JsonSource, LoadOptions};

    fn loaded(json: &str) -> LoadedConfig {
        load(
            &[],
            Some(&JsonSource {
                source: "test".into(),
                text: json.into(),
            }),
            &LoadOptions::for_user("test"),
        )
        .unwrap()
    }

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn parses_java_getconf_flags() {
        assert_eq!(
            parse_getconf(&args(&["-namenodes"])).unwrap(),
            GetConfOp::NameNodes
        );
        assert_eq!(
            parse_getconf(&args(&["-confKey", "dfs.replication"])).unwrap(),
            GetConfOp::ConfKey("dfs.replication".into())
        );
        assert!(parse_getconf(&args(&["-storagePolicies"]))
            .unwrap_err()
            .contains("storagepolicies"));
        assert!(parse_getconf(&[]).is_err());
    }

    #[test]
    fn namenodes_and_rpc_addresses_from_ha_keys() {
        let mut loaded = loaded(r#"{"fs.defaultFS":"hdfs://testns","dfs.replication":1}"#);
        loaded
            .extra
            .insert("dfs.nameservices".into(), "testns".into());
        loaded
            .extra
            .insert("dfs.ha.namenodes.testns".into(), "nn1,nn2".into());
        loaded.extra.insert(
            "dfs.namenode.rpc-address.testns.nn1".into(),
            "nn-a:8020".into(),
        );
        loaded.extra.insert(
            "dfs.namenode.rpc-address.testns.nn2".into(),
            "nn-b:8020".into(),
        );
        let hosts = getconf_text(&loaded, &GetConfOp::NameNodes).unwrap();
        assert_eq!(hosts, "nn-a nn-b\n");
        let rpc = getconf_text(&loaded, &GetConfOp::NnRpcAddresses).unwrap();
        assert_eq!(rpc, "nn-a:8020\nnn-b:8020\n");
        let repl = getconf_text(&loaded, &GetConfOp::ConfKey("dfs.replication".into())).unwrap();
        assert_eq!(repl, "1\n");
    }

    #[test]
    fn include_file_missing_is_an_error() {
        let loaded = loaded("{}");
        let err = getconf_text(&loaded, &GetConfOp::IncludeFile).unwrap_err();
        assert!(err.contains("dfs.hosts"), "{err}");
        let mut with_hosts = loaded;
        with_hosts
            .extra
            .insert("dfs.hosts".into(), "/etc/hadoop/hosts".into());
        assert_eq!(
            getconf_text(&with_hosts, &GetConfOp::IncludeFile).unwrap(),
            "/etc/hadoop/hosts\n"
        );
    }
}
