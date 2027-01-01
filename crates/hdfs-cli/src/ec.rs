//! `hdfs ec` CLI matching Hadoop 3.5.0 `ECAdmin`.

use hdfs_client::{
    disable_ec_policy, enable_ec_policy, get_ec_codecs, get_ec_policies, get_ec_policy,
    remove_ec_policy, set_ec_policy, unset_ec_policy, verify_cluster_setup, Names, Rpc,
};
use hdfs_proto::vendor::hadoop::hdfs::ErasureCodingPolicyState;
use hdfs_proto::HdfsError;

pub fn run_ec<R: Rpc>(names: &mut Names<'_, R>, args: &[String]) -> Result<(), HdfsError> {
    if args.is_empty() || matches!(args[0].as_str(), "-help" | "--help" | "-h") {
        print_usage();
        return Ok(());
    }
    let sub = args[0].as_str();
    let rest = &args[1..];
    match sub {
        "-listPolicies" => {
            let policies = get_ec_policies(names)?;
            if policies.is_empty() {
                println!("There is no erasure coding policies in the cluster.");
            } else {
                println!("Erasure Coding Policies:");
                for p in &policies {
                    let sys = hdfs_ec::system_policy_by_id(p.id as u8);
                    let name = p
                        .name
                        .as_deref()
                        .filter(|s| !s.is_empty())
                        .or_else(|| sys.as_ref().map(|s| s.name.as_str()))
                        .unwrap_or("");
                    let schema = p.schema.as_ref();
                    let codec = schema
                        .map(|s| s.codec_name.as_str())
                        .or_else(|| sys.as_ref().map(|s| s.codec_name.as_str()))
                        .unwrap_or("");
                    let data = schema
                        .map(|s| s.data_units)
                        .or_else(|| sys.as_ref().map(|s| s.num_data_units))
                        .unwrap_or(0);
                    let parity = schema
                        .map(|s| s.parity_units)
                        .or_else(|| sys.as_ref().map(|s| s.num_parity_units))
                        .unwrap_or(0);
                    let cell = p
                        .cell_size
                        .or_else(|| sys.as_ref().map(|s| s.cell_size))
                        .unwrap_or(0);
                    let state = match p.state.unwrap_or(2) {
                        x if x == ErasureCodingPolicyState::Disabled as i32 => "DISABLED",
                        x if x == ErasureCodingPolicyState::Removed as i32 => "REMOVED",
                        _ => "ENABLED",
                    };
                    println!(
                        "ErasureCodingPolicy=[Name={name}, Schema=[ECSchema=[Codec={codec}, numDataUnits={data}, numParityUnits={parity}]], CellSize={cell}, Id={}], State={state}",
                        p.id
                    );
                }
            }
            Ok(())
        }
        "-listCodecs" => {
            let codecs = get_ec_codecs(names)?;
            if codecs.is_empty() {
                println!("No erasure coding codecs are supported on the cluster.");
            } else {
                println!("Erasure Coding Codecs: Codec [Coder List]");
                for c in &codecs {
                    println!("\t{} [{}]", c.codec.to_uppercase(), c.coders.to_uppercase());
                }
            }
            Ok(())
        }
        "-enablePolicy" => {
            let policy = parse_flag(rest, "-policy").ok_or_else(|| {
                HdfsError::Protocol(
                    "Please specify the policy name.\nUsage: hdfs ec -enablePolicy -policy <policyName>"
                        .into(),
                )
            })?;
            enable_ec_policy(names, &policy)?;
            println!("Erasure coding policy {policy} is enabled");
            Ok(())
        }
        "-disablePolicy" => {
            let policy = parse_flag(rest, "-policy").ok_or_else(|| {
                HdfsError::Protocol(
                    "Please specify the policy name.\nUsage: hdfs ec -disablePolicy -policy <policyName>"
                        .into(),
                )
            })?;
            disable_ec_policy(names, &policy)?;
            println!("Erasure coding policy {policy} is disabled");
            Ok(())
        }
        "-removePolicy" => {
            let policy = parse_flag(rest, "-policy").ok_or_else(|| {
                HdfsError::Protocol(
                    "Please specify the policy name.\nUsage: hdfs ec -removePolicy -policy <policyName>"
                        .into(),
                )
            })?;
            remove_ec_policy(names, &policy)?;
            println!("Erasure coding policy {policy} is removed");
            Ok(())
        }
        "-setPolicy" => {
            let path = parse_flag(rest, "-path").ok_or_else(|| {
                HdfsError::Protocol(
                    "Please specify the path for setting the EC policy.\nUsage: hdfs ec -setPolicy -path <path> [-policy <policyName>] [-replicate]"
                        .into(),
                )
            })?;
            let replicate = rest.iter().any(|a| a == "-replicate");
            let policy = parse_flag(rest, "-policy");
            if replicate && policy.is_some() {
                return Err(HdfsError::Protocol(
                    "-setPolicy: -replicate and -policy cannot be used together".into(),
                ));
            }
            let target = if replicate {
                Some("REPLICATION".to_string())
            } else {
                policy
            };
            set_ec_policy(names, &path, target.as_deref())?;
            let label = target.as_deref().unwrap_or("RS-6-3-1024k");
            println!("Set {label} erasure coding policy on {path}");
            Ok(())
        }
        "-getPolicy" => {
            let path = parse_flag(rest, "-path").ok_or_else(|| {
                HdfsError::Protocol(
                    "Please specify the path with -path.\nUsage: hdfs ec -getPolicy -path <path>"
                        .into(),
                )
            })?;
            match get_ec_policy(names, &path)? {
                Some(p) => {
                    let sys = hdfs_ec::system_policy_by_id(p.id as u8);
                    let name = p
                        .name
                        .as_deref()
                        .filter(|s| !s.is_empty())
                        .or_else(|| sys.as_ref().map(|s| s.name.as_str()))
                        .unwrap_or("");
                    println!("{name}");
                }
                None => println!("The erasure coding policy of {path} is unspecified"),
            }
            Ok(())
        }
        "-unsetPolicy" => {
            let path = parse_flag(rest, "-path").ok_or_else(|| {
                HdfsError::Protocol(
                    "Please specify a path.\nUsage: hdfs ec -unsetPolicy -path <path>".into(),
                )
            })?;
            unset_ec_policy(names, &path)?;
            println!("Unset erasure coding policy from {path}");
            Ok(())
        }
        "-verifyClusterSetup" => {
            let mut policies = Vec::new();
            let mut i = 0;
            while i < rest.len() {
                if rest[i] == "-policy" {
                    i += 1;
                    while i < rest.len() && !rest[i].starts_with('-') {
                        policies.push(rest[i].clone());
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            let res = verify_cluster_setup(names, policies)?;
            if res.is_supported {
                println!("{}", res.result_message);
                Ok(())
            } else {
                Err(HdfsError::Protocol(res.result_message))
            }
        }
        other => Err(HdfsError::Protocol(format!(
            "Can't understand command '{other}'"
        ))),
    }
}

fn parse_flag(args: &[String], flag: &str) -> Option<String> {
    args.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone())
}

fn print_usage() {
    eprintln!("Usage: hdfs ec [COMMAND]");
    eprintln!("  -listPolicies");
    eprintln!("  -listCodecs");
    eprintln!("  -enablePolicy -policy <policyName>");
    eprintln!("  -disablePolicy -policy <policyName>");
    eprintln!("  -removePolicy -policy <policyName>");
    eprintln!("  -setPolicy -path <path> [-policy <policyName>] [-replicate]");
    eprintln!("  -getPolicy -path <path>");
    eprintln!("  -unsetPolicy -path <path>");
    eprintln!("  -verifyClusterSetup [-policy <policyName>...]");
}
