//! Hadoop 3.5.0 JsonUtil serialization of erasure-coding policies and codecs,
//! shared by the NameNode WebHDFS endpoint and HttpFS.

use serde_json::{json, Map, Value};

use crate::vendor::hadoop::hdfs::{CodecProto, ErasureCodingPolicyProto};

/// Built-in system policies are sent by id only: (id, name, codec, data, parity).
fn system(id: u32) -> Option<(&'static str, &'static str, u32, u32)> {
    match id {
        0 => Some(("replication", "replication", 1, 2)),
        1 => Some(("RS-6-3-1024k", "rs", 6, 3)),
        2 => Some(("RS-3-2-1024k", "rs", 3, 2)),
        3 => Some(("RS-LEGACY-6-3-1024k", "rs-legacy", 6, 3)),
        4 => Some(("XOR-2-1-1024k", "xor", 2, 1)),
        5 => Some(("RS-10-4-1024k", "rs", 10, 4)),
        _ => None,
    }
}

pub fn policy(p: &ErasureCodingPolicyProto) -> Value {
    let mut p = p.clone();
    if p.schema.is_none() || !p.name.as_deref().is_some_and(|n| !n.is_empty()) {
        if let Some((name, codec, data, parity)) = system(p.id) {
            p.name = Some(name.to_string());
            p.schema = Some(crate::vendor::hadoop::hdfs::EcSchemaProto {
                codec_name: codec.to_string(),
                data_units: data,
                parity_units: parity,
                options: Vec::new(),
            });
        }
    }
    let schema = p.schema.unwrap_or_default();
    let mut options = Map::new();
    for o in schema.options {
        options.insert(o.key, Value::String(o.value));
    }
    json!({
        "name": p.name.unwrap_or_default(),
        "schema": {
            "codecName": schema.codec_name,
            "numDataUnits": schema.data_units,
            "numParityUnits": schema.parity_units,
            "extraOptions": options,
        },
        "cellSize": p.cell_size.unwrap_or(1024 * 1024),
        "id": p.id as u8 as i8,
        "replicationPolicy": p.id == 0,
        "numDataUnits": schema.data_units,
        "numParityUnits": schema.parity_units,
        "codecName": schema.codec_name,
        "systemPolicy": p.id < 64,
    })
}

pub fn policies(list: &[ErasureCodingPolicyProto]) -> Value {
    let infos = if list.is_empty() {
        Value::Null
    } else {
        Value::Array(
            list.iter()
                .map(|p| {
                    let state = match p.state.unwrap_or(2) {
                        1 => "DISABLED",
                        3 => "REMOVED",
                        _ => "ENABLED",
                    };
                    json!({"state": state, "policy": policy(p)})
                })
                .collect(),
        )
    };
    json!({"ErasureCodingPolicies": {"ErasureCodingPolicyInfo": infos}})
}

pub fn codecs(list: &[CodecProto]) -> Value {
    let mut m = Map::new();
    for c in list {
        m.insert(c.codec.clone(), Value::String(c.coders.clone()));
    }
    json!({"ErasureCodingCodecs": m})
}
