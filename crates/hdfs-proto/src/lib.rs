//! Types shared by every hdfs-rs crate, plus the native messages used until a
//! NameNode exists.
//!
//! This crate allows unsafe code because prost's `Message` derive expands to
//! it. Hand-written modules do not use unsafe.
//!
//! The DataNode's wire protocol is Hadoop's, generated with prost from a
//! vendored proto bundle. [`hadoop::HADOOP_PROTO_VERSION`] is the release in
//! `vendor/VERSION` (Hadoop 3.5.0). See `docs/PROTOCOL.md`.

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

include!(concat!(env!("OUT_DIR"), "/hadoop_vendor_mod.rs"));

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
    fn proto_bundle_roundtrips_for_the_vendored_release() {
        assert_eq!(crate::hadoop::HADOOP_PROTO_VERSION, "3.5.0");
        let vendored = crate::hadoop::HADOOP_PROTOS_VENDORED;
        assert_eq!(vendored.to_string(), "true");
        let msg = crate::hadoop::bundle::ProtoBundle {
            hadoop_version: crate::hadoop::HADOOP_PROTO_VERSION.to_string(),
            vendored: true,
        };
        let bytes = msg.encode_to_vec();
        let decoded = crate::hadoop::bundle::ProtoBundle::decode(bytes.as_slice()).unwrap();
        assert_eq!(decoded, msg);
    }

    #[test]
    fn packet_header_encodes_a_zero_offset() {
        let header = crate::vendor::hadoop::hdfs::PacketHeaderProto {
            offset_in_block: 0,
            seqno: 0,
            last_packet_in_block: false,
            data_len: 0,
            sync_block: None,
        };
        let bytes = header.encode_to_vec();
        // Field 1 is required sfixed64. Zero must still be present.
        assert_eq!(bytes[0], 0x09);
        assert_eq!(&bytes[1..9], &[0; 8]);
        let decoded =
            crate::vendor::hadoop::hdfs::PacketHeaderProto::decode(bytes.as_slice()).unwrap();
        assert_eq!(decoded, header);
    }

    #[test]
    fn get_block_local_path_info_roundtrips() {
        let request = crate::vendor::hadoop::hdfs::GetBlockLocalPathInfoRequestProto {
            block: crate::vendor::hadoop::hdfs::ExtendedBlockProto {
                pool_id: "BP-1".into(),
                block_id: 7,
                generation_stamp: 1001,
                num_bytes: Some(9),
            },
            token: crate::vendor::hadoop::common::TokenProto {
                identifier: Vec::new(),
                password: Vec::new(),
                kind: String::new(),
                service: String::new(),
            },
        };
        let decoded = crate::vendor::hadoop::hdfs::GetBlockLocalPathInfoRequestProto::decode(
            request.encode_to_vec().as_slice(),
        )
        .unwrap();
        assert_eq!(decoded, request);
        let response = crate::vendor::hadoop::hdfs::GetBlockLocalPathInfoResponseProto {
            block: request.block.clone(),
            local_path: "/data/blk_7".into(),
            local_meta_path: "/data/blk_7_1001.meta".into(),
        };
        let decoded = crate::vendor::hadoop::hdfs::GetBlockLocalPathInfoResponseProto::decode(
            response.encode_to_vec().as_slice(),
        )
        .unwrap();
        assert_eq!(decoded.local_path, "/data/blk_7");
        assert_eq!(decoded.local_meta_path, "/data/blk_7_1001.meta");
    }
}
