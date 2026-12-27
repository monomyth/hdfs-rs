pub const FS_DEFAULT_FS: &str = "fs.defaultFS";
pub const DFS_REPLICATION: &str = "dfs.replication";
pub const DFS_BLOCKSIZE: &str = "dfs.blocksize";
pub const DFS_BYTES_PER_CHECKSUM: &str = "dfs.bytes-per-checksum";
pub const DFS_NAMENODE_RPC_ADDRESS: &str = "dfs.namenode.rpc-address";
pub const DFS_NAMENODE_NAME_DIR: &str = "dfs.namenode.name.dir";
pub const DFS_DATANODE_DATA_DIR: &str = "dfs.datanode.data.dir";
pub const DFS_DATANODE_ADDRESS: &str = "dfs.datanode.address";
pub const DFS_DATANODE_IPC_ADDRESS: &str = "dfs.datanode.ipc.address";
pub const DFS_DATANODE_HTTP_ADDRESS: &str = "dfs.datanode.http.address";
pub const DFS_DATANODE_HOSTNAME: &str = "dfs.datanode.hostname";
pub const DFS_JOURNALNODE_RPC_ADDRESS: &str = "dfs.journalnode.rpc-address";
pub const DFS_JOURNALNODE_HTTP_ADDRESS: &str = "dfs.journalnode.http-address";
pub const DFS_JOURNALNODE_EDITS_DIR: &str = "dfs.journalnode.edits.dir";
pub const DFS_HEARTBEAT_INTERVAL: &str = "dfs.heartbeat.interval";
pub const DFS_CHECKSUM_TYPE: &str = "dfs.checksum.type";
pub const HADOOP_TMP_DIR: &str = "hadoop.tmp.dir";
pub const HADOOP_SECURITY_AUTHENTICATION: &str = "hadoop.security.authentication";
pub const DFS_PQE_KEY_FILE: &str = "dfs.pqe.key.file";
pub const DFS_PQE_TRUSTSTORE_FILE: &str = "dfs.pqe.truststore.file";
pub const DFS_PQE_CIPHER: &str = "dfs.pqe.cipher";
pub const DFS_BLOCK_ACCESS_TOKEN_ENABLE: &str = "dfs.block.access.token.enable";
pub const DFS_ENCRYPT_DATA_TRANSFER: &str = "dfs.encrypt.data.transfer";
pub const DFS_ENCRYPT_DATA_TRANSFER_CIPHER_SUITES: &str = "dfs.encrypt.data.transfer.cipher.suites";
pub const DFS_BLOCK_ACCESS_KEY_UPDATE_INTERVAL: &str = "dfs.block.access.key.update.interval";
pub const DFS_BLOCK_ACCESS_TOKEN_LIFETIME: &str = "dfs.block.access.token.lifetime";

pub fn is_numeric(key: &str) -> bool {
    matches!(
        key,
        DFS_REPLICATION
            | DFS_BLOCKSIZE
            | DFS_BYTES_PER_CHECKSUM
            | DFS_HEARTBEAT_INTERVAL
            | DFS_BLOCK_ACCESS_KEY_UPDATE_INTERVAL
            | DFS_BLOCK_ACCESS_TOKEN_LIFETIME
    )
}

pub fn is_typed(key: &str) -> bool {
    matches!(
        key,
        FS_DEFAULT_FS
            | DFS_REPLICATION
            | DFS_BLOCKSIZE
            | DFS_BYTES_PER_CHECKSUM
            | DFS_NAMENODE_RPC_ADDRESS
            | DFS_NAMENODE_NAME_DIR
            | DFS_DATANODE_DATA_DIR
            | DFS_DATANODE_ADDRESS
            | DFS_DATANODE_IPC_ADDRESS
            | DFS_DATANODE_HTTP_ADDRESS
            | DFS_DATANODE_HOSTNAME
            | DFS_JOURNALNODE_RPC_ADDRESS
            | DFS_JOURNALNODE_HTTP_ADDRESS
            | DFS_JOURNALNODE_EDITS_DIR
            | DFS_HEARTBEAT_INTERVAL
            | DFS_CHECKSUM_TYPE
            | HADOOP_SECURITY_AUTHENTICATION
            | DFS_PQE_KEY_FILE
            | DFS_PQE_TRUSTSTORE_FILE
            | DFS_PQE_CIPHER
            | DFS_BLOCK_ACCESS_TOKEN_ENABLE
            | DFS_ENCRYPT_DATA_TRANSFER
            | DFS_ENCRYPT_DATA_TRANSFER_CIPHER_SUITES
            | DFS_BLOCK_ACCESS_KEY_UPDATE_INTERVAL
            | DFS_BLOCK_ACCESS_TOKEN_LIFETIME
    )
}
