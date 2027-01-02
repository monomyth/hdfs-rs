//! Hadoop 3.5.0 Erasure Coding policy management, xattr encoding, topology
//! verification, and edit-log serialization (`ErasureCodingPolicyManager`,
//! `FSDirErasureCodingOp`, `ECTopologyVerifier`).

use hdfs_ec::{
    EcPolicy, EcPolicyState, MAX_POLICY_ID, REPLICATION_POLICY_ID, REPLICATION_POLICY_NAME,
    USER_DEFINED_POLICY_START_ID,
};
use hdfs_proto::vendor::hadoop::hdfs::{
    AddErasureCodingPolicyResponseProto, CodecProto, EcSchemaOptionEntryProto, EcSchemaProto,
    EcTopologyVerifierResultProto, ErasureCodingPolicyProto, ErasureCodingPolicyState,
};
use hdfs_proto::HdfsError;

use crate::namespace::{Namespace, XAttrRecord};
use crate::wire::{Cursor, Writer};
use crate::xattr::NS_SYSTEM;

/// XAttr local name under the `system` namespace (`HdfsServerConstants.XATTR_ERASURECODING_POLICY`).
pub const EC_POLICY_XATTR_NAME: &str = "hdfs.erasurecoding.policy";

pub fn io_error(message: impl Into<String>) -> HdfsError {
    HdfsError::Remote {
        class: "java.io.IOException".into(),
        message: message.into(),
    }
}

pub fn invalid_policy_error(message: impl Into<String>) -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.HadoopIllegalArgumentException".into(),
        message: message.into(),
    }
}

pub fn no_ec_policy_set_error(path: &str) -> HdfsError {
    HdfsError::Remote {
        class: "org.apache.hadoop.hdfs.protocol.NoECPolicySetException".into(),
        message: format!("No erasure coding policy explicitly set on {path}"),
    }
}

pub fn policy_to_proto(p: &EcPolicy) -> ErasureCodingPolicyProto {
    let state = match p.state {
        EcPolicyState::Disabled => ErasureCodingPolicyState::Disabled as i32,
        EcPolicyState::Enabled => ErasureCodingPolicyState::Enabled as i32,
        EcPolicyState::Removed => ErasureCodingPolicyState::Removed as i32,
    };
    ErasureCodingPolicyProto {
        name: Some(p.name.clone()),
        schema: Some(EcSchemaProto {
            codec_name: p.codec_name.clone(),
            data_units: p.num_data_units,
            parity_units: p.num_parity_units,
            options: Vec::new(),
        }),
        cell_size: Some(p.cell_size),
        id: u32::from(p.id),
        state: Some(state),
    }
}

/// Hydrate a system policy proto whose `name`/`schema`/`cell_size` were omitted on the wire
/// or in `fsimage` (Hadoop omits those fields for built-in system policies IDs 1..=5).
pub fn hydrate_policy_proto(p: &ErasureCodingPolicyProto) -> ErasureCodingPolicyProto {
    if p.schema.is_some() && p.name.as_deref().is_some_and(|n| !n.is_empty()) {
        return p.clone();
    }
    if let Some(sys) = hdfs_ec::system_policy_by_id(p.id as u8) {
        let mut full = policy_to_proto(&sys);
        if p.state.is_some() {
            full.state = p.state;
        }
        return full;
    }
    p.clone()
}

pub fn proto_to_policy(p: &ErasureCodingPolicyProto) -> Option<EcPolicy> {
    let hydrated = hydrate_policy_proto(p);
    let p = &hydrated;
    let schema = p.schema.as_ref()?;
    let cell_size = p.cell_size.unwrap_or(hdfs_ec::DEFAULT_CELL_SIZE);
    let name = p.name.clone().unwrap_or_else(|| {
        EcPolicy::compose_name(
            &schema.codec_name,
            schema.data_units,
            schema.parity_units,
            cell_size,
        )
    });
    let state = match p.state.unwrap_or(ErasureCodingPolicyState::Enabled as i32) {
        x if x == ErasureCodingPolicyState::Disabled as i32 => EcPolicyState::Disabled,
        x if x == ErasureCodingPolicyState::Removed as i32 => EcPolicyState::Removed,
        _ => EcPolicyState::Enabled,
    };
    Some(EcPolicy {
        id: p.id as u8,
        name,
        codec_name: schema.codec_name.clone(),
        num_data_units: schema.data_units,
        num_parity_units: schema.parity_units,
        cell_size,
        state,
    })
}

pub fn replication_policy_proto() -> ErasureCodingPolicyProto {
    policy_to_proto(&hdfs_ec::replication_policy())
}

pub fn default_system_policy_protos() -> Vec<ErasureCodingPolicyProto> {
    hdfs_ec::system_policies()
        .iter()
        .map(policy_to_proto)
        .collect()
}

/// Ensure `namespace.erasure_policies` is populated with the 5 built-in system policies
/// before mutating policy state.
/// Policies as Hadoop persists them: built-in system policies carry only id and state.
pub fn persisted_policies(namespace: &Namespace) -> Vec<ErasureCodingPolicyProto> {
    let source = if namespace.erasure_policies.is_empty() {
        (1..=5u32)
            .map(|id| ErasureCodingPolicyProto {
                name: None,
                schema: None,
                cell_size: None,
                id,
                state: Some(ErasureCodingPolicyState::Disabled as i32),
            })
            .collect()
    } else {
        namespace.erasure_policies.clone()
    };
    source
        .into_iter()
        .map(|mut p| {
            if (1..=5).contains(&p.id) {
                p.name = None;
                p.schema = None;
                p.cell_size = None;
            }
            p
        })
        .collect()
}

fn apply_default_overlay(namespace: &Namespace, list: &mut [ErasureCodingPolicyProto]) {
    if !namespace.ec_default_overlay {
        return;
    }
    for p in list.iter_mut() {
        if p.id == u32::from(hdfs_ec::RS_6_3_POLICY_ID)
            && p.state != Some(ErasureCodingPolicyState::Removed as i32)
        {
            p.state = Some(ErasureCodingPolicyState::Enabled as i32);
        }
    }
}

pub fn ensure_initialized(namespace: &mut Namespace) {
    if namespace.erasure_policies.is_empty() {
        namespace.erasure_policies = default_system_policy_protos();
    } else {
        for p in &mut namespace.erasure_policies {
            *p = hydrate_policy_proto(p);
        }
        // Ensure all 5 system policies are present (e.g., if an image only stored a subset)
        for sys in default_system_policy_protos() {
            if !namespace.erasure_policies.iter().any(|p| p.id == sys.id) {
                namespace.erasure_policies.push(sys);
            }
        }
    }
}

/// Return all non-removed policies (system + user-defined), matching `getErasureCodingPolicies`.
pub fn all_policies(namespace: &Namespace) -> Vec<ErasureCodingPolicyProto> {
    let base = if namespace.erasure_policies.is_empty() {
        default_system_policy_protos()
    } else {
        let mut list: Vec<ErasureCodingPolicyProto> = namespace
            .erasure_policies
            .iter()
            .map(hydrate_policy_proto)
            .collect();
        for sys in default_system_policy_protos() {
            if !list.iter().any(|p| p.id == sys.id) {
                list.push(sys);
            }
        }
        list
    };
    let mut out: Vec<ErasureCodingPolicyProto> = base
        .into_iter()
        .filter(|p| p.state != Some(ErasureCodingPolicyState::Removed as i32))
        .collect();
    apply_default_overlay(namespace, &mut out);
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

/// Return all policies including removed ones (for lookup by ID on existing files).
pub fn all_policies_including_removed(namespace: &Namespace) -> Vec<ErasureCodingPolicyProto> {
    if namespace.erasure_policies.is_empty() {
        default_system_policy_protos()
    } else {
        let mut list: Vec<ErasureCodingPolicyProto> = namespace
            .erasure_policies
            .iter()
            .map(hydrate_policy_proto)
            .collect();
        for sys in default_system_policy_protos() {
            if !list.iter().any(|p| p.id == sys.id) {
                list.push(sys);
            }
        }
        list
    }
}

pub fn enabled_policies(namespace: &Namespace) -> Vec<ErasureCodingPolicyProto> {
    all_policies(namespace)
        .into_iter()
        .filter(|p| p.state == Some(ErasureCodingPolicyState::Enabled as i32))
        .collect()
}

pub fn get_by_name(namespace: &Namespace, name: &str) -> Option<ErasureCodingPolicyProto> {
    if name.eq_ignore_ascii_case(REPLICATION_POLICY_NAME) {
        return Some(replication_policy_proto());
    }
    all_policies_including_removed(namespace)
        .into_iter()
        .find(|p| p.name.as_deref() == Some(name))
}

pub fn get_by_id(namespace: &Namespace, id: u8) -> Option<ErasureCodingPolicyProto> {
    if id == REPLICATION_POLICY_ID {
        return Some(replication_policy_proto());
    }
    all_policies_including_removed(namespace)
        .into_iter()
        .find(|p| p.id == u32::from(id))
}

pub fn get_enabled_by_name(
    namespace: &Namespace,
    name: &str,
) -> Result<ErasureCodingPolicyProto, HdfsError> {
    if name.eq_ignore_ascii_case(REPLICATION_POLICY_NAME) {
        return Ok(replication_policy_proto());
    }
    let enabled = enabled_policies(namespace);
    if let Some(p) = enabled.iter().find(|p| p.name.as_deref() == Some(name)) {
        return Ok(p.clone());
    }
    let names: Vec<&str> = enabled.iter().filter_map(|p| p.name.as_deref()).collect();
    Err(invalid_policy_error(format!(
        "Policy '{}' does not match any enabled erasure coding policies: [{}]. An erasure coding policy can be enabled by enableErasureCodingPolicy API.",
        name,
        names.join(", ")
    )))
}

pub fn supported_codecs() -> Vec<CodecProto> {
    vec![
        CodecProto {
            codec: "rs".into(),
            coders: "rs_native, rs_java".into(),
        },
        CodecProto {
            codec: "rs-legacy".into(),
            coders: "rs-legacy_java".into(),
        },
        CodecProto {
            codec: "xor".into(),
            coders: "xor_native, xor_java".into(),
        },
    ]
}

/// Encode policy name as Hadoop `WritableUtils.writeString` (4-byte big-endian i32 length + UTF-8),
/// matching `FSDirErasureCodingOp.unprotectedSetErasureCodingPolicy`.
pub fn encode_policy_xattr(policy_name: &str) -> Vec<u8> {
    let bytes = policy_name.as_bytes();
    let mut out = Vec::with_capacity(4 + bytes.len());
    out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
    out.extend_from_slice(bytes);
    out
}

/// Decode policy name from Hadoop `WritableUtils.readString` format.
pub fn decode_policy_xattr(raw: &[u8]) -> Option<String> {
    if raw.len() < 4 {
        return None;
    }
    let len = i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
    if len < 0 || raw.len() < 4 + len as usize {
        return None;
    }
    String::from_utf8(raw[4..4 + len as usize].to_vec()).ok()
}

pub fn ec_xattr_record(policy_name: &str) -> XAttrRecord {
    XAttrRecord {
        namespace: NS_SYSTEM,
        name: EC_POLICY_XATTR_NAME.into(),
        value: encode_policy_xattr(policy_name),
    }
}

pub fn is_ec_xattr(x: &XAttrRecord) -> bool {
    x.namespace == NS_SYSTEM && x.name == EC_POLICY_XATTR_NAME
}

/// Validate a user-defined policy before adding, matching `ErasureCodingPolicyManager.addPolicy`.
pub fn validate_new_policy(
    namespace: &Namespace,
    policy: &ErasureCodingPolicyProto,
) -> Result<ErasureCodingPolicyProto, String> {
    let schema = policy
        .schema
        .as_ref()
        .ok_or_else(|| "EC schema is required".to_string())?;
    let codec = schema.codec_name.as_str();
    if !matches!(codec, "rs" | "rs-legacy" | "xor") {
        return Err(format!("Codec name {codec} is not supported"));
    }
    if schema.data_units == 0 || schema.parity_units == 0 {
        return Err("numDataUnits and numParityUnits must be positive".to_string());
    }
    if codec == "xor" && schema.parity_units != 1 {
        return Err("XOR codec only supports 1 parity unit".to_string());
    }
    let cell_size = policy.cell_size.unwrap_or(0);
    if cell_size == 0 || !cell_size.is_multiple_of(1024) {
        return Err(format!(
            "cellSize {cell_size} must be a positive multiple of 1024"
        ));
    }
    let name = EcPolicy::compose_name(codec, schema.data_units, schema.parity_units, cell_size);
    let existing = all_policies_including_removed(namespace);
    if existing
        .iter()
        .any(|p| p.name.as_deref() == Some(name.as_str()))
    {
        return Err(format!("The policy name {name} already exists"));
    }
    let max_user_id = existing
        .iter()
        .filter(|p| p.id >= u32::from(USER_DEFINED_POLICY_START_ID))
        .map(|p| p.id)
        .max();
    let next_id = match max_user_id {
        Some(m) => m + 1,
        None => u32::from(USER_DEFINED_POLICY_START_ID),
    };
    if next_id > u32::from(MAX_POLICY_ID) {
        return Err("Adding erasure coding policy failed because the number of policies has exceeded the limit".to_string());
    }
    Ok(ErasureCodingPolicyProto {
        name: Some(name),
        schema: Some(schema.clone()),
        cell_size: Some(cell_size),
        id: next_id,
        state: Some(ErasureCodingPolicyState::Disabled as i32),
    })
}

pub fn add_policy_response_ok(
    policy: ErasureCodingPolicyProto,
) -> AddErasureCodingPolicyResponseProto {
    AddErasureCodingPolicyResponseProto {
        policy,
        succeed: true,
        error_msg: None,
    }
}

pub fn add_policy_response_err(
    policy: ErasureCodingPolicyProto,
    msg: String,
) -> AddErasureCodingPolicyResponseProto {
    AddErasureCodingPolicyResponseProto {
        policy,
        succeed: false,
        error_msg: Some(msg),
    }
}

/// Port of Hadoop 3.5.0 `ECTopologyVerifier.getECTopologyVerifierResult`.
pub fn verify_topology(
    num_racks: usize,
    num_datanodes: usize,
    policies: &[ErasureCodingPolicyProto],
) -> EcTopologyVerifierResultProto {
    let mut min_dn: usize = 0;
    let mut min_rack: usize = 0;
    for policy in policies {
        if let Some(schema) = &policy.schema {
            let policy_dn = (schema.data_units + schema.parity_units) as usize;
            min_dn = min_dn.max(policy_dn);
            if schema.parity_units > 0 {
                let policy_rack = (policy_dn as f64 / schema.parity_units as f64).ceil() as usize;
                min_rack = min_rack.max(policy_rack);
            }
        }
    }
    if min_dn == 0 || min_rack == 0 {
        return EcTopologyVerifierResultProto {
            result_message: "No erasure coding policy is given.".into(),
            is_supported: true,
        };
    }
    let readable: Vec<&str> = policies.iter().filter_map(|p| p.name.as_deref()).collect();
    let readable_str = readable.join(", ");

    if num_datanodes < min_dn {
        return EcTopologyVerifierResultProto {
            result_message: format!(
                "{min_dn} DataNodes are required for the erasure coding policies: {readable_str}. The number of DataNodes is only {num_datanodes}."
            ),
            is_supported: false,
        };
    }
    if num_racks < min_rack {
        return EcTopologyVerifierResultProto {
            result_message: format!(
                "{min_rack} racks are required for the erasure coding policies: {readable_str}. The number of racks is only {num_racks}."
            ),
            is_supported: false,
        };
    }
    EcTopologyVerifierResultProto {
        result_message: format!("The cluster setup can support EC policies: {readable_str}"),
        is_supported: true,
    }
}

/// Encode `OP_ADD_ERASURE_CODING_POLICY` (opcode 49) body, matching
/// `FSImageSerialization.writeErasureCodingPolicy` + RPC IDs.
pub fn encode_add_policy_edit(policy: &ErasureCodingPolicyProto) -> Vec<u8> {
    let mut w = Writer::new();
    let schema = policy.schema.as_ref().expect("ec policy schema");
    w.utf8(&schema.codec_name);
    w.u32(schema.data_units);
    w.u32(schema.parity_units);
    w.u32(policy.cell_size.unwrap_or(hdfs_ec::DEFAULT_CELL_SIZE));
    w.u32(schema.options.len() as u32);
    for opt in &schema.options {
        w.utf8(&opt.key);
        w.utf8(&opt.value);
    }
    w.skip_rpc_empty();
    w.finish()
}

/// Decode `OP_ADD_ERASURE_CODING_POLICY` (opcode 49) body.
pub fn decode_add_policy_edit(body: &[u8]) -> Result<ErasureCodingPolicyProto, HdfsError> {
    let mut c = Cursor::new(body);
    let codec_name = c.utf8()?;
    let data_units = c.u32()?;
    let parity_units = c.u32()?;
    let cell_size = c.u32()?;
    let opt_count = c.u32()? as usize;
    let mut options = Vec::with_capacity(opt_count.min(64));
    for _ in 0..opt_count {
        let key = c.utf8()?;
        let value = c.utf8()?;
        options.push(EcSchemaOptionEntryProto { key, value });
    }
    c.skip_rpc()?;
    c.finish()?;
    let name = EcPolicy::compose_name(&codec_name, data_units, parity_units, cell_size);
    Ok(ErasureCodingPolicyProto {
        name: Some(name),
        schema: Some(EcSchemaProto {
            codec_name,
            data_units,
            parity_units,
            options,
        }),
        cell_size: Some(cell_size),
        id: 0,
        state: Some(ErasureCodingPolicyState::Disabled as i32),
    })
}

/// Encode `OP_ENABLE/DISABLE/REMOVE_ERASURE_CODING_POLICY` (opcodes 50/51/52) body.
pub fn encode_policy_name_edit(policy_name: &str) -> Vec<u8> {
    let mut w = Writer::new();
    w.utf8(policy_name);
    w.skip_rpc_empty();
    w.finish()
}

/// Decode `OP_ENABLE/DISABLE/REMOVE_ERASURE_CODING_POLICY` (opcodes 50/51/52) body.
pub fn decode_policy_name_edit(body: &[u8]) -> Result<String, HdfsError> {
    let mut c = Cursor::new(body);
    let name = c.utf8()?;
    c.skip_rpc()?;
    c.finish()?;
    Ok(name)
}
