use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::keys;

/// Typed view of the Hadoop properties this process understands.
///
/// JSON objects use these property names. Missing keys keep their defaults
/// when a file is decoded on its own; layered loads apply only the keys that
/// are present. See `docs/CONFIG.md`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct HdfsSettings {
    #[serde(rename = "fs.defaultFS", default = "defaults::fs_default_fs")]
    pub fs_default_fs: String,
    #[serde(rename = "dfs.replication", default = "defaults::dfs_replication")]
    pub dfs_replication: u32,
    #[serde(rename = "dfs.blocksize", default = "defaults::dfs_blocksize")]
    pub dfs_blocksize: u64,
    #[serde(
        rename = "dfs.bytes-per-checksum",
        default = "defaults::dfs_bytes_per_checksum"
    )]
    pub dfs_bytes_per_checksum: u32,
    #[serde(
        rename = "dfs.namenode.rpc-address",
        default = "defaults::dfs_namenode_rpc_address"
    )]
    pub dfs_namenode_rpc_address: String,
    #[serde(
        rename = "dfs.namenode.name.dir",
        default = "defaults::dfs_namenode_name_dir"
    )]
    pub dfs_namenode_name_dir: String,
    #[serde(
        rename = "dfs.datanode.data.dir",
        default = "defaults::dfs_datanode_data_dir"
    )]
    pub dfs_datanode_data_dir: String,
    #[serde(
        rename = "dfs.datanode.address",
        default = "defaults::dfs_datanode_address"
    )]
    pub dfs_datanode_address: String,
    #[serde(
        rename = "dfs.datanode.ipc.address",
        default = "defaults::dfs_datanode_ipc_address"
    )]
    pub dfs_datanode_ipc_address: String,
    #[serde(
        rename = "dfs.datanode.http.address",
        default = "defaults::dfs_datanode_http_address"
    )]
    pub dfs_datanode_http_address: String,
    #[serde(
        rename = "dfs.datanode.hostname",
        default = "defaults::dfs_datanode_hostname"
    )]
    pub dfs_datanode_hostname: String,
    #[serde(
        rename = "dfs.journalnode.rpc-address",
        default = "defaults::dfs_journalnode_rpc_address"
    )]
    pub dfs_journalnode_rpc_address: String,
    #[serde(
        rename = "dfs.journalnode.http-address",
        default = "defaults::dfs_journalnode_http_address"
    )]
    pub dfs_journalnode_http_address: String,
    #[serde(
        rename = "dfs.journalnode.edits.dir",
        default = "defaults::dfs_journalnode_edits_dir"
    )]
    pub dfs_journalnode_edits_dir: String,
    #[serde(
        rename = "dfs.heartbeat.interval",
        default = "defaults::dfs_heartbeat_interval"
    )]
    pub dfs_heartbeat_interval_sec: u64,
    #[serde(rename = "dfs.checksum.type", default = "defaults::dfs_checksum_type")]
    pub dfs_checksum_type: String,
    #[serde(
        rename = "hadoop.security.authentication",
        default = "defaults::hadoop_security_authentication"
    )]
    pub hadoop_security_authentication: String,
    #[serde(rename = "dfs.pqe.key.file", default = "defaults::empty_string")]
    pub dfs_pqe_key_file: String,
    #[serde(rename = "dfs.pqe.truststore.file", default = "defaults::empty_string")]
    pub dfs_pqe_truststore_file: String,
    #[serde(rename = "dfs.pqe.cipher", default = "defaults::dfs_pqe_cipher")]
    pub dfs_pqe_cipher: String,
    #[serde(
        rename = "dfs.block.access.token.enable",
        default = "defaults::dfs_block_access_token_enable"
    )]
    pub dfs_block_access_token_enable: bool,
    #[serde(
        rename = "dfs.encrypt.data.transfer",
        default = "defaults::dfs_encrypt_data_transfer"
    )]
    pub dfs_encrypt_data_transfer: bool,
    #[serde(
        rename = "dfs.encrypt.data.transfer.cipher.suites",
        default = "defaults::dfs_encrypt_data_transfer_cipher_suites"
    )]
    pub dfs_encrypt_data_transfer_cipher_suites: String,
    #[serde(
        rename = "dfs.block.access.key.update.interval",
        default = "defaults::dfs_block_access_key_update_interval"
    )]
    pub dfs_block_access_key_update_interval_min: u64,
    #[serde(
        rename = "dfs.block.access.token.lifetime",
        default = "defaults::dfs_block_access_token_lifetime"
    )]
    pub dfs_block_access_token_lifetime_min: u64,
}

mod defaults {
    pub fn fs_default_fs() -> String {
        "file:///".to_string()
    }
    pub fn dfs_replication() -> u32 {
        3
    }
    pub fn dfs_blocksize() -> u64 {
        134_217_728
    }
    pub fn dfs_bytes_per_checksum() -> u32 {
        512
    }
    pub fn dfs_namenode_rpc_address() -> String {
        String::new()
    }
    pub fn dfs_namenode_name_dir() -> String {
        format!(
            "file://${{{tmp}}}/dfs/name",
            tmp = crate::keys::HADOOP_TMP_DIR
        )
    }
    pub fn dfs_datanode_data_dir() -> String {
        format!(
            "file://${{{tmp}}}/dfs/data",
            tmp = crate::keys::HADOOP_TMP_DIR
        )
    }
    pub fn dfs_datanode_address() -> String {
        "0.0.0.0:9866".to_string()
    }
    pub fn dfs_datanode_ipc_address() -> String {
        "0.0.0.0:9867".to_string()
    }
    pub fn dfs_datanode_http_address() -> String {
        "0.0.0.0:9864".to_string()
    }
    pub fn dfs_datanode_hostname() -> String {
        String::new()
    }
    pub fn dfs_journalnode_rpc_address() -> String {
        "0.0.0.0:8485".to_string()
    }
    pub fn dfs_journalnode_http_address() -> String {
        "0.0.0.0:8480".to_string()
    }
    pub fn dfs_journalnode_edits_dir() -> String {
        "/tmp/hadoop/dfs/journalnode/".to_string()
    }
    pub fn dfs_heartbeat_interval() -> u64 {
        3
    }
    pub fn dfs_checksum_type() -> String {
        "CRC32C".to_string()
    }
    pub fn hadoop_security_authentication() -> String {
        "simple".to_string()
    }
    pub fn empty_string() -> String {
        String::new()
    }
    pub fn dfs_pqe_cipher() -> String {
        "AES-256-GCM".to_string()
    }
    pub fn dfs_block_access_token_enable() -> bool {
        false
    }
    pub fn dfs_encrypt_data_transfer() -> bool {
        false
    }
    pub fn dfs_encrypt_data_transfer_cipher_suites() -> String {
        "AES-256-GCM".to_string()
    }
    pub fn dfs_block_access_key_update_interval() -> u64 {
        600
    }
    pub fn dfs_block_access_token_lifetime() -> u64 {
        600
    }
}

impl Default for HdfsSettings {
    fn default() -> Self {
        Self {
            fs_default_fs: defaults::fs_default_fs(),
            dfs_replication: defaults::dfs_replication(),
            dfs_blocksize: defaults::dfs_blocksize(),
            dfs_bytes_per_checksum: defaults::dfs_bytes_per_checksum(),
            dfs_namenode_rpc_address: defaults::dfs_namenode_rpc_address(),
            dfs_namenode_name_dir: defaults::dfs_namenode_name_dir(),
            dfs_datanode_data_dir: defaults::dfs_datanode_data_dir(),
            dfs_datanode_address: defaults::dfs_datanode_address(),
            dfs_datanode_ipc_address: defaults::dfs_datanode_ipc_address(),
            dfs_datanode_http_address: defaults::dfs_datanode_http_address(),
            dfs_datanode_hostname: defaults::dfs_datanode_hostname(),
            dfs_journalnode_rpc_address: defaults::dfs_journalnode_rpc_address(),
            dfs_journalnode_http_address: defaults::dfs_journalnode_http_address(),
            dfs_journalnode_edits_dir: defaults::dfs_journalnode_edits_dir(),
            dfs_heartbeat_interval_sec: defaults::dfs_heartbeat_interval(),
            dfs_checksum_type: defaults::dfs_checksum_type(),
            hadoop_security_authentication: defaults::hadoop_security_authentication(),
            dfs_pqe_key_file: defaults::empty_string(),
            dfs_pqe_truststore_file: defaults::empty_string(),
            dfs_pqe_cipher: defaults::dfs_pqe_cipher(),
            dfs_block_access_token_enable: defaults::dfs_block_access_token_enable(),
            dfs_encrypt_data_transfer: defaults::dfs_encrypt_data_transfer(),
            dfs_encrypt_data_transfer_cipher_suites:
                defaults::dfs_encrypt_data_transfer_cipher_suites(),
            dfs_block_access_key_update_interval_min:
                defaults::dfs_block_access_key_update_interval(),
            dfs_block_access_token_lifetime_min: defaults::dfs_block_access_token_lifetime(),
        }
    }
}

impl HdfsSettings {
    /// String defaults before `${...}` expansion. `hadoop.tmp.dir` is included
    /// so directory defaults can expand, and it is not a field of this struct.
    pub(crate) fn raw_defaults() -> Vec<(&'static str, &'static str)> {
        vec![
            (keys::FS_DEFAULT_FS, "file:///"),
            (keys::DFS_REPLICATION, "3"),
            (keys::DFS_BLOCKSIZE, "134217728"),
            (keys::DFS_BYTES_PER_CHECKSUM, "512"),
            (keys::DFS_NAMENODE_RPC_ADDRESS, ""),
            (
                keys::DFS_NAMENODE_NAME_DIR,
                "file://${hadoop.tmp.dir}/dfs/name",
            ),
            (
                keys::DFS_DATANODE_DATA_DIR,
                "file://${hadoop.tmp.dir}/dfs/data",
            ),
            (keys::DFS_DATANODE_ADDRESS, "0.0.0.0:9866"),
            (keys::DFS_DATANODE_IPC_ADDRESS, "0.0.0.0:9867"),
            (keys::DFS_DATANODE_HTTP_ADDRESS, "0.0.0.0:9864"),
            (keys::DFS_DATANODE_HOSTNAME, ""),
            (keys::DFS_JOURNALNODE_RPC_ADDRESS, "0.0.0.0:8485"),
            (keys::DFS_JOURNALNODE_HTTP_ADDRESS, "0.0.0.0:8480"),
            (
                keys::DFS_JOURNALNODE_EDITS_DIR,
                "/tmp/hadoop/dfs/journalnode/",
            ),
            (keys::DFS_HEARTBEAT_INTERVAL, "3"),
            (keys::DFS_CHECKSUM_TYPE, "CRC32C"),
            (keys::HADOOP_SECURITY_AUTHENTICATION, "simple"),
            (keys::DFS_PQE_KEY_FILE, ""),
            (keys::DFS_PQE_TRUSTSTORE_FILE, ""),
            (keys::DFS_PQE_CIPHER, "AES-256-GCM"),
            (keys::DFS_BLOCK_ACCESS_TOKEN_ENABLE, "false"),
            (keys::DFS_ENCRYPT_DATA_TRANSFER, "false"),
            (keys::DFS_ENCRYPT_DATA_TRANSFER_CIPHER_SUITES, "AES-256-GCM"),
            (keys::DFS_BLOCK_ACCESS_KEY_UPDATE_INTERVAL, "600"),
            (keys::DFS_BLOCK_ACCESS_TOKEN_LIFETIME, "600"),
            (keys::HADOOP_TMP_DIR, "/tmp/hadoop-${user.name}"),
        ]
    }
}

/// JSON Schema for [`HdfsSettings`]. Unknown keys are strings so extra Hadoop
/// properties survive a convert.
#[must_use]
pub fn config_schema() -> serde_json::Value {
    let schema = schemars::schema_for!(HdfsSettings);
    let mut value = serde_json::to_value(&schema).expect("config schema serializes to JSON");
    if let Some(object) = value.as_object_mut() {
        object.insert(
            "additionalProperties".to_string(),
            serde_json::json!({ "type": "string" }),
        );
    }
    value
}
