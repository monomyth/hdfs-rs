//! Types shared by every hdfs-rs crate, plus the native messages used until a
//! NameNode exists.
//!
//! This crate allows unsafe code because prost's `Message` derive expands to
//! it. Hand-written modules do not use unsafe.
//!
//! The DataNode's wire protocol is Hadoop's, generated with prost from a
//! vendored proto bundle. [`hadoop::HADOOP_PROTO_VERSION`] is `unset` until
//! that bundle is selected. See `docs/PROTOCOL.md`.

mod error;
mod ids;
mod inode;
pub mod protocol;

pub mod hadoop {
    include!(concat!(env!("OUT_DIR"), "/hadoop_bundle_meta.rs"));

    pub mod bundle {
        include!(concat!(env!("OUT_DIR"), "/hdfs_rs.rs"));
    }
}

pub use error::HdfsError;
pub use ids::{BlockId, DatanodeId, GenerationStamp, LAST_RESERVED_STAMP};
pub use inode::{FileStatus, INodeKind};
pub use protocol::{
    decode_frame, decode_json, encode_frame, encode_json, Ack, BlockOp, ClientRequest,
    ClientResponse, DatanodeRequest, JournalRequest, LocatedBlock, MAX_FRAME_BYTES,
};

#[cfg(test)]
mod bundle_tests {
    use prost::Message;

    #[test]
    fn proto_bundle_roundtrips_and_defaults_to_unset() {
        assert_eq!(crate::hadoop::HADOOP_PROTO_VERSION, "unset");
        let vendored = crate::hadoop::HADOOP_PROTOS_VENDORED;
        assert!(!vendored);
        let msg = crate::hadoop::bundle::ProtoBundle {
            hadoop_version: crate::hadoop::HADOOP_PROTO_VERSION.to_string(),
            vendored: false,
        };
        let bytes = msg.encode_to_vec();
        let decoded = crate::hadoop::bundle::ProtoBundle::decode(bytes.as_slice()).unwrap();
        assert_eq!(decoded, msg);
    }
}
