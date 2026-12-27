//! `hdfs fetchdt` — fetch, renew, cancel, or print a PQE delegation token.

use hdfs_client::SerializedPqeToken;

#[derive(Debug, PartialEq, Eq)]
pub enum FetchDtOp {
    Fetch {
        renewer: Option<String>,
        file: String,
    },
    Renew {
        file: String,
    },
    Cancel {
        file: String,
    },
    Print {
        file: String,
        verbose: bool,
    },
}

pub fn parse_fetchdt(args: &[String]) -> Result<FetchDtOp, String> {
    let mut renewer = None;
    let mut cancel = false;
    let mut renew = false;
    let mut print = false;
    let mut verbose = false;
    let mut rest = Vec::new();
    let mut index = 0usize;
    while index < args.len() {
        match args[index].as_str() {
            "--renewer" | "-renewer" => {
                let Some(value) = args.get(index + 1) else {
                    return Err("--renewer requires a name".into());
                };
                renewer = Some(value.clone());
                index += 2;
            }
            "--cancel" | "-cancel" => {
                cancel = true;
                index += 1;
            }
            "--renew" | "-renew" => {
                renew = true;
                index += 1;
            }
            "--print" | "-print" => {
                print = true;
                index += 1;
            }
            "--verbose" | "-verbose" => {
                verbose = true;
                index += 1;
            }
            "--help" | "-help" | "-h" => return Err(usage()),
            other if other.starts_with('-') => {
                return Err(format!("unknown fetchdt option {other}; {}", usage()));
            }
            other => {
                rest.push(other.to_string());
                index += 1;
            }
        }
    }
    let command_count = u8::from(cancel) + u8::from(renew) + u8::from(print);
    if command_count > 1 {
        return Err("specify only one of --cancel, --renew, or --print".into());
    }
    let [file] = rest.as_slice() else {
        return Err(usage());
    };
    if print {
        return Ok(FetchDtOp::Print {
            file: file.clone(),
            verbose,
        });
    }
    if cancel {
        return Ok(FetchDtOp::Cancel { file: file.clone() });
    }
    if renew {
        return Ok(FetchDtOp::Renew { file: file.clone() });
    }
    Ok(FetchDtOp::Fetch {
        renewer,
        file: file.clone(),
    })
}

pub fn usage() -> String {
    "usage: hdfs fetchdt [--renewer <name>] [--cancel|--renew|--print [--verbose]] <tokenfile>"
        .into()
}

pub fn print_token(serialized: &SerializedPqeToken, verbose: bool) -> String {
    if verbose {
        format!(
            "Token (kind={} owner={} renewer={} realUser={} issueDate={} maxDate={} sequenceNumber={} masterKeyId={} algorithm={}) for {}\n",
            serialized.kind,
            serialized.owner,
            serialized.renewer,
            serialized.real_user,
            serialized.issue_date,
            serialized.max_date,
            serialized.sequence,
            serialized.master_key_id,
            serialized.algorithm,
            serialized.service
        )
    } else {
        format!(
            "Token (owner={} renewer={} realUser={} issueDate={} maxDate={} sequenceNumber={} masterKeyId={}) for {}\n",
            serialized.owner,
            serialized.renewer,
            serialized.real_user,
            serialized.issue_date,
            serialized.max_date,
            serialized.sequence,
            serialized.master_key_id,
            serialized.service
        )
    }
}
