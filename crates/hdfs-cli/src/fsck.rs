use std::collections::BTreeMap;

use hdfs_client::FsckOptions;
use hdfs_datanode::NamenodeEndpoint;

const UNIMPLEMENTED: &[(&str, &str)] = &[
    (
        "-storagepolicies",
        "block storage policy summary on the NameNode",
    ),
    ("-ec", "erasure-coded files and striped block groups"),
    (
        "-upgradedomains",
        "DataNode upgrade-domain replica locations",
    ),
    (
        "-replicate",
        "NameNode mis-replicated block reconstruction from fsck",
    ),
];

pub fn parse_fsck(args: &[String]) -> Result<FsckOptions, String> {
    let mut options = FsckOptions::default();
    let mut path = None;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-files" => options.files = true,
            "-blocks" => options.blocks = true,
            "-locations" => options.locations = true,
            "-racks" => options.racks = true,
            "-replicaDetails" => options.replica_details = true,
            "-maintenance" => options.maintenance = true,
            "-includeSnapshots" => options.include_snapshots = true,
            "-openforwrite" => options.open_for_write = true,
            "-list-corruptfileblocks" => options.list_corrupt = true,
            "-showprogress" => options.show_progress = true,
            "-delete" => options.delete = true,
            "-move" => options.move_lost = true,
            "-blockId" => {
                i += 1;
                let Some(id) = args.get(i) else {
                    return Err("missing value for -blockId".into());
                };
                options.block_id = Some(id.clone());
            }
            "-help" | "help" => return Err(usage()),
            flag if UNIMPLEMENTED.iter().any(|(name, _)| *name == flag) => {
                let feature = UNIMPLEMENTED
                    .iter()
                    .find(|(name, _)| *name == flag)
                    .map(|(_, feature)| *feature)
                    .unwrap_or("a missing NameNode feature");
                return Err(format!(
                    "hdfs fsck {flag} is not implemented: needs {feature}"
                ));
            }
            flag if flag.starts_with('-') => {
                return Err(format!("unknown fsck flag {flag}"));
            }
            other => {
                if path.is_some() {
                    return Err(usage());
                }
                path = Some(other.to_string());
            }
        }
        i += 1;
    }
    options.path = path.unwrap_or_else(|| "/".into());
    Ok(options)
}

/// HTTP addresses for each NameNode, matching Hadoop `DFSUtil.getInfoServer`.
pub fn namenode_http_targets(
    endpoints: &[NamenodeEndpoint],
    extra: &BTreeMap<String, String>,
    default_http: Option<&str>,
) -> Vec<String> {
    let mut out = Vec::new();
    for endpoint in endpoints {
        if let Some(addr) = http_for_endpoint(endpoint, extra, default_http) {
            if !out.iter().any(|seen| seen == &addr) {
                out.push(addr);
            }
        }
    }
    if out.is_empty() {
        if let Some(addr) = default_http.filter(|value| !value.is_empty()) {
            out.push(addr.to_string());
        }
    }
    out
}

fn http_for_endpoint(
    endpoint: &NamenodeEndpoint,
    extra: &BTreeMap<String, String>,
    default_http: Option<&str>,
) -> Option<String> {
    if !endpoint.nameservice.is_empty() && !endpoint.namenode_id.is_empty() {
        let key = format!(
            "dfs.namenode.http-address.{}.{}",
            endpoint.nameservice, endpoint.namenode_id
        );
        if let Some(addr) = extra
            .get(&key)
            .map(|value| value.trim())
            .filter(|v| !v.is_empty())
        {
            return Some(addr.to_string());
        }
    }
    if let Some(addr) = extra
        .get("dfs.namenode.http-address")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    {
        return Some(rewrite_unspecified(addr, &endpoint.rpc_address));
    }
    if let Some(addr) = default_http
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        return Some(rewrite_unspecified(addr, &endpoint.rpc_address));
    }
    if let Some(addr) = extra
        .get("dfs.http.address")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    {
        return Some(rewrite_unspecified(addr, &endpoint.rpc_address));
    }
    let host = endpoint
        .rpc_address
        .rsplit_once(':')
        .map(|(host, _)| host)
        .unwrap_or(endpoint.rpc_address.as_str());
    if host.is_empty() {
        None
    } else {
        Some(format!("{host}:9870"))
    }
}

fn rewrite_unspecified(http: &str, rpc: &str) -> String {
    let (host, port) = http.rsplit_once(':').unwrap_or((http, "9870"));
    if host == "0.0.0.0" || host == "::" || host == "[::]" {
        let rpc_host = rpc.rsplit_once(':').map(|(h, _)| h).unwrap_or(rpc);
        format!("{rpc_host}:{port}")
    } else {
        http.to_string()
    }
}

fn usage() -> String {
    "usage: hdfs fsck [path] [-files] [-blocks] [-locations] [-racks] [-replicaDetails] [-openforwrite] [-list-corruptfileblocks] [-blockId <id>] [-showprogress] [-delete] [-move]".into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn parses_java_fsck_flags() {
        let opts = parse_fsck(&args(&[
            "/data",
            "-files",
            "-blocks",
            "-locations",
            "-racks",
            "-replicaDetails",
            "-openforwrite",
            "-showprogress",
            "-delete",
            "-move",
            "-blockId",
            "blk_7",
        ]))
        .unwrap();
        assert_eq!(opts.path, "/data");
        assert!(opts.files && opts.blocks && opts.locations && opts.racks);
        assert!(opts.replica_details && opts.open_for_write && opts.show_progress);
        assert!(opts.delete && opts.move_lost);
        assert_eq!(opts.block_id.as_deref(), Some("blk_7"));
        let listed = parse_fsck(&args(&["/", "-list-corruptfileblocks"])).unwrap();
        assert!(listed.list_corrupt);
        let maint = parse_fsck(&args(&["/", "-maintenance"])).unwrap();
        assert!(maint.maintenance);
        let snaps = parse_fsck(&args(&["/", "-includeSnapshots"])).unwrap();
        assert!(snaps.include_snapshots);
    }

    #[test]
    fn unimplemented_flags_name_the_missing_feature() {
        for flag in ["-storagepolicies", "-ec", "-upgradedomains", "-replicate"] {
            let err = parse_fsck(&args(&["/", flag])).unwrap_err();
            assert!(err.contains("not implemented"), "{flag} {err}");
            assert!(err.contains("needs"), "{flag} {err}");
        }
    }

    #[test]
    fn http_targets_prefer_ha_keys_then_rpc_host() {
        let endpoints = vec![NamenodeEndpoint {
            nameservice: "ns".into(),
            namenode_id: "nn1".into(),
            rpc_address: "127.0.0.1:8020".into(),
        }];
        let mut extra = BTreeMap::new();
        extra.insert(
            "dfs.namenode.http-address.ns.nn1".into(),
            "127.0.0.1:9871".into(),
        );
        assert_eq!(
            namenode_http_targets(&endpoints, &extra, None),
            vec!["127.0.0.1:9871".to_string()]
        );
        extra.clear();
        assert_eq!(
            namenode_http_targets(&endpoints, &extra, None),
            vec!["127.0.0.1:9870".to_string()]
        );
    }
}
