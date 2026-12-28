//! Offline image and edit-log viewers.
//!
//! `hdfs oiv` and `hdfs oev` reuse [`crate::fsimage::read_image`] and
//! [`hdfs_journalnode::read_frames`]. The XML shapes follow Hadoop 3.5.0
//! `PBImageXmlWriter` and `FSEditLogOp.outputToXml`.

use std::fmt::Write as _;
use std::path::Path;

use hdfs_proto::HdfsError;

use crate::fsimage::read_image;
use crate::namespace::{Kind, Namespace};
use crate::wire::Cursor;

/// Load a Hadoop 3.5.0 fsimage for an offline viewer.
pub fn load_fsimage(path: &Path) -> Result<Namespace, HdfsError> {
    read_image(path)
}

/// Hadoop 3.5.0 `hdfs oiv -p XML` document for a loaded image.
#[must_use]
pub fn oiv_xml(namespace: &Namespace, revision: &str) -> String {
    let mut out = String::from("<?xml version=\"1.0\"?>\n<fsimage>\n");
    out.push_str("<version>\n");
    xml_tag(&mut out, "layoutVersion", "-67");
    xml_tag(&mut out, "onDiskVersion", "1");
    xml_tag(&mut out, "oivRevision", revision);
    out.push_str("</version>\n");
    dump_name_section(namespace, &mut out);
    dump_erasure_coding(namespace, &mut out);
    dump_inode_section(namespace, &mut out);
    dump_inode_dir_section(namespace, &mut out);
    dump_under_construction(namespace, &mut out);
    dump_snapshot_section(namespace, &mut out);
    dump_secret_manager(namespace, &mut out);
    dump_cache_manager(namespace, &mut out);
    out.push_str("</fsimage>\n");
    out
}

/// Hadoop 3.5.0 `hdfs oiv -p Delimited` rows.
#[must_use]
pub fn oiv_delimited(namespace: &Namespace, delimiter: &str, storage_policy: bool) -> String {
    let mut out = String::new();
    let mut ids: Vec<u64> = namespace.nodes.keys().copied().collect();
    ids.sort_unstable();
    for id in ids {
        let Ok(node) = namespace.node(id) else {
            continue;
        };
        let path = namespace.full_path(id).unwrap_or_else(|_| "/".into());
        let path = if path.is_empty() { "/".into() } else { path };
        let size: u64 = node.blocks.iter().map(|block| block.num_bytes).sum();
        let mut cols = vec![
            path,
            node.replication.to_string(),
            node.mtime.to_string(),
            node.atime.to_string(),
            node.block_size.to_string(),
            node.blocks.len().to_string(),
            size.to_string(),
            node.ns_quota.to_string(),
            node.ds_quota.to_string(),
            permission_rwx(node.mode),
            node.user.clone(),
            node.group.clone(),
        ];
        if storage_policy {
            cols.push(node.storage_policy.to_string());
        }
        out.push_str(&cols.join(delimiter));
        out.push('\n');
    }
    out
}

/// Options for `hdfs oiv -p FileDistribution`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileDistributionOptions {
    pub max_size: u64,
    pub step: u64,
    pub format: bool,
}

impl Default for FileDistributionOptions {
    fn default() -> Self {
        Self {
            max_size: 0x20_0000_0000,
            step: 0x20_0000,
            format: false,
        }
    }
}

/// Hadoop 3.5.0 `hdfs oiv -p FileDistribution` table plus totals.
pub fn oiv_file_distribution(
    namespace: &Namespace,
    options: &FileDistributionOptions,
) -> Result<String, HdfsError> {
    let max_size = if options.max_size == 0 {
        0x20_0000_0000
    } else {
        options.max_size
    };
    let step = if options.step == 0 {
        0x20_0000
    } else {
        options.step
    };
    let intervals = max_size / step;
    if intervals >= i32::MAX as u64 {
        return Err(HdfsError::Protocol(format!(
            "Too many distribution intervals {intervals}"
        )));
    }
    let mut distribution = vec![0u32; 1 + intervals as usize];
    let mut total_files = 0u64;
    let mut total_directories = 0u64;
    let mut total_blocks = 0u64;
    let mut total_space = 0u64;
    let mut max_file_size = 0u64;
    for node in namespace.nodes.values() {
        if node.kind != Kind::File {
            total_directories += 1;
            continue;
        }
        total_files += 1;
        total_blocks += node.blocks.len() as u64;
        let size: u64 = node.blocks.iter().map(|block| block.num_bytes).sum();
        total_space += size.saturating_mul(u64::from(node.replication));
        if size > max_file_size {
            max_file_size = size;
        }
        let high = if size > max_size {
            distribution.len() - 1
        } else {
            let ceil = size.div_ceil(step) as usize;
            ceil.min(distribution.len() - 1)
        };
        distribution[high] += 1;
    }
    let mut out = String::new();
    if options.format {
        out.push_str("Size Range\tNumFiles\n");
    } else {
        out.push_str("Size\tNumFiles\n");
    }
    for (index, count) in distribution.iter().enumerate() {
        if *count == 0 {
            continue;
        }
        if options.format {
            let start = if index == 0 {
                0
            } else {
                (index as u64 - 1) * step
            };
            let end = if index == distribution.len() - 1 {
                max_file_size
            } else {
                index as u64 * step
            };
            let open = if index == 0 { "[" } else { "(" };
            let _ = writeln!(out, "{open}{start}, {end}]\t{count}");
        } else {
            let _ = writeln!(out, "{}\t{count}", index as u64 * step);
        }
    }
    let _ = writeln!(out, "totalFiles = {total_files}");
    let _ = writeln!(out, "totalDirectories = {total_directories}");
    let _ = writeln!(out, "totalBlocks = {total_blocks}");
    let _ = writeln!(out, "totalSpace = {total_space}");
    let _ = writeln!(out, "maxFileSize = {max_file_size}");
    Ok(out)
}

/// Hadoop 3.5.0 `hdfs oev -p xml` document.
pub fn oev_xml(bytes: &[u8]) -> Result<String, HdfsError> {
    let layout = edit_layout(bytes)?;
    let frames = hdfs_journalnode::read_frames(bytes)?;
    let mut out =
        String::from("<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"yes\"?>\n<EDITS>\n");
    let _ = writeln!(out, "  <EDITS_VERSION>{layout}</EDITS_VERSION>");
    for frame in &frames {
        out.push_str("  <RECORD>\n");
        let _ = writeln!(out, "    <OPCODE>{}</OPCODE>", opcode_name(frame.code));
        out.push_str("    <DATA>\n");
        let _ = writeln!(out, "      <TXID>{}</TXID>", frame.txid);
        dump_edit_body(frame.code, &frame.body, &mut out)?;
        out.push_str("    </DATA>\n");
        out.push_str("  </RECORD>\n");
    }
    out.push_str("</EDITS>\n");
    Ok(out)
}

/// Hadoop 3.5.0 `hdfs oev -p stats` opcode counts.
pub fn oev_stats(bytes: &[u8]) -> Result<String, HdfsError> {
    let layout = edit_layout(bytes)?;
    let frames = hdfs_journalnode::read_frames(bytes)?;
    let mut counts = [0u64; 53];
    for frame in &frames {
        if (frame.code as usize) < counts.len() {
            counts[frame.code as usize] += 1;
        }
    }
    let mut out = String::new();
    let _ = writeln!(out, " {:<30.30} : {layout}", "VERSION");
    for code in 0..=52u8 {
        let _ = writeln!(
            out,
            " {:<30.30} ({:3}): {}",
            opcode_name(code),
            code,
            counts[code as usize]
        );
    }
    let _ = writeln!(out, " {:<30.30} ({:3}): 0", "OP_INVALID", -1);
    Ok(out)
}

fn edit_layout(bytes: &[u8]) -> Result<i32, HdfsError> {
    if bytes.len() < 4 {
        return Err(HdfsError::Protocol("edit segment has no header".into()));
    }
    Ok(i32::from_be_bytes(
        bytes[0..4].try_into().expect("layout int"),
    ))
}

fn dump_name_section(namespace: &Namespace, out: &mut String) {
    out.push_str("<NameSection>");
    xml_inline(out, "namespaceId", &namespace.namespace_id.to_string());
    xml_inline(out, "genstampV1", &namespace.genstamp_v1.to_string());
    xml_inline(out, "genstampV2", &namespace.genstamp_v2.to_string());
    xml_inline(
        out,
        "genstampV1Limit",
        &namespace.genstamp_v1_limit.to_string(),
    );
    xml_inline(
        out,
        "lastAllocatedBlockId",
        &namespace.last_block_id.to_string(),
    );
    xml_inline(out, "txid", &namespace.txid.to_string());
    out.push_str("</NameSection>\n");
}

fn dump_erasure_coding(namespace: &Namespace, out: &mut String) {
    if namespace.erasure_policies.is_empty() {
        return;
    }
    out.push_str("<ErasureCodingSection>\n");
    for policy in &namespace.erasure_policies {
        out.push_str("<erasureCodingPolicy>\n");
        xml_tag(out, "policyId", &policy.id.to_string());
        xml_tag(out, "policyName", policy.name.as_deref().unwrap_or(""));
        xml_tag(out, "cellSize", &policy.cell_size.unwrap_or(0).to_string());
        xml_tag(out, "policyState", &policy.state.unwrap_or(0).to_string());
        out.push_str("</erasureCodingPolicy>\n");
    }
    out.push_str("</ErasureCodingSection>\n");
}

fn dump_inode_section(namespace: &Namespace, out: &mut String) {
    out.push_str("<INodeSection>");
    xml_inline(out, "lastInodeId", &namespace.last_inode_id.to_string());
    xml_inline(out, "numInodes", &namespace.nodes.len().to_string());
    for node in namespace.nodes.values() {
        out.push_str("<inode>");
        xml_inline(out, "id", &node.id.to_string());
        xml_inline(out, "type", inode_type(node.kind));
        xml_inline(out, "name", &node.name);
        match node.kind {
            Kind::File => {
                xml_inline(out, "replication", &node.replication.to_string());
                xml_inline(out, "mtime", &node.mtime.to_string());
                xml_inline(out, "atime", &node.atime.to_string());
                xml_inline(out, "preferredBlockSize", &node.block_size.to_string());
                xml_inline(
                    out,
                    "permission",
                    &format!("{}:{}:{:04o}", node.user, node.group, node.mode),
                );
                if !node.blocks.is_empty() {
                    out.push_str("<blocks>");
                    for block in &node.blocks {
                        out.push_str("<block>");
                        xml_inline(out, "id", &block.id.to_string());
                        xml_inline(out, "genstamp", &block.gen_stamp.to_string());
                        xml_inline(out, "numBytes", &block.num_bytes.to_string());
                        out.push_str("</block>\n");
                    }
                    out.push_str("</blocks>\n");
                }
                if node.storage_policy != 0 {
                    xml_inline(out, "storagePolicyId", &node.storage_policy.to_string());
                }
                if node
                    .client_name
                    .as_ref()
                    .is_some_and(|name| !name.is_empty())
                {
                    out.push_str("<file-under-construction>");
                    xml_inline(out, "clientName", node.client_name.as_deref().unwrap_or(""));
                    xml_inline(
                        out,
                        "clientMachine",
                        node.client_machine.as_deref().unwrap_or(""),
                    );
                    out.push_str("</file-under-construction>\n");
                }
            }
            Kind::Directory => {
                xml_inline(out, "mtime", &node.mtime.to_string());
                xml_inline(
                    out,
                    "permission",
                    &format!("{}:{}:{:04o}", node.user, node.group, node.mode),
                );
                if node.ns_quota >= 0 && node.ds_quota >= 0 {
                    xml_inline(out, "nsquota", &node.ns_quota.to_string());
                    xml_inline(out, "dsquota", &node.ds_quota.to_string());
                }
            }
            Kind::Symlink => {
                xml_inline(
                    out,
                    "permission",
                    &format!("{}:{}:{:04o}", node.user, node.group, node.mode),
                );
                xml_inline(out, "target", &node.target);
                xml_inline(out, "mtime", &node.mtime.to_string());
                xml_inline(out, "atime", &node.atime.to_string());
            }
        }
        out.push_str("</inode>\n");
    }
    out.push_str("</INodeSection>\n");
}

fn dump_inode_dir_section(namespace: &Namespace, out: &mut String) {
    out.push_str("<INodeDirectorySection>");
    for node in namespace.nodes.values() {
        if node.kind != Kind::Directory || node.child_ids.is_empty() {
            continue;
        }
        out.push_str("<directory>");
        xml_inline(out, "parent", &node.id.to_string());
        for child in &node.child_ids {
            xml_inline(out, "child", &child.to_string());
        }
        out.push_str("</directory>\n");
    }
    out.push_str("</INodeDirectorySection>\n");
}

fn dump_under_construction(namespace: &Namespace, out: &mut String) {
    out.push_str("<FileUnderConstructionSection>");
    for (path, _) in namespace.open_files() {
        if let Ok(Some(id)) = namespace.lookup(&path) {
            out.push_str("<inode>");
            xml_inline(out, "id", &id.to_string());
            xml_inline(out, "path", &path);
            out.push_str("</inode>\n");
        }
    }
    out.push_str("</FileUnderConstructionSection>\n");
}

fn dump_snapshot_section(namespace: &Namespace, out: &mut String) {
    let snapshottable: Vec<_> = namespace
        .nodes
        .values()
        .filter(|node| node.snapshottable)
        .collect();
    let snapshots: usize = snapshottable.iter().map(|node| node.snapshots.len()).sum();
    out.push_str("<SnapshotSection>");
    xml_inline(
        out,
        "snapshotCounter",
        &namespace.snapshot_counter.to_string(),
    );
    xml_inline(out, "numSnapshots", &snapshots.to_string());
    for node in snapshottable {
        xml_inline(out, "snapshottableDir", &node.id.to_string());
    }
    out.push_str("</SnapshotSection>\n");
}

fn dump_secret_manager(namespace: &Namespace, out: &mut String) {
    out.push_str("<SecretManagerSection>");
    xml_inline(out, "currentId", &namespace.delegation_key_id.to_string());
    xml_inline(
        out,
        "tokenSequenceNumber",
        &namespace.delegation_sequence.to_string(),
    );
    xml_inline(
        out,
        "numDelegationKeys",
        &namespace.delegation_keys.len().to_string(),
    );
    xml_inline(
        out,
        "numTokens",
        &namespace.delegation_tokens.len().to_string(),
    );
    out.push_str("</SecretManagerSection>");
}

fn dump_cache_manager(namespace: &Namespace, out: &mut String) {
    if !namespace.cache_image_present
        && namespace.cache_pools.is_empty()
        && namespace.cache_directives.is_empty()
    {
        return;
    }
    out.push_str("<CacheManagerSection>");
    xml_inline(
        out,
        "nextDirectiveId",
        &namespace.next_directive_id.to_string(),
    );
    xml_inline(
        out,
        "numDirectives",
        &namespace.cache_directives.len().to_string(),
    );
    xml_inline(out, "numPools", &namespace.cache_pools.len().to_string());
    out.push_str("</CacheManagerSection>\n");
}

fn dump_edit_body(code: u8, body: &[u8], out: &mut String) -> Result<(), HdfsError> {
    let mut cursor = Cursor::new(body);
    match code {
        23 | 24 => cursor.finish()?,
        0 | 9 => dump_add_like(&mut cursor, code == 9, out)?,
        3 => {
            xml_data(out, "LENGTH", "0");
            xml_data(out, "INODEID", &cursor.u64()?.to_string());
            xml_data(out, "PATH", &cursor.utf8()?);
            xml_data(out, "TIMESTAMP", &cursor.u64()?.to_string());
            let _atime = cursor.u64()?;
            dump_permission(&mut cursor, out)?;
            skip_acl_xattr(&mut cursor)?;
            cursor.finish()?;
        }
        1 => {
            xml_data(out, "LENGTH", "0");
            xml_data(out, "SRC", &cursor.utf8()?);
            xml_data(out, "DST", &cursor.utf8()?);
            xml_data(out, "TIMESTAMP", &cursor.u64()?.to_string());
            dump_rpc(&mut cursor, out)?;
            cursor.finish()?;
        }
        2 => {
            xml_data(out, "LENGTH", "0");
            xml_data(out, "PATH", &cursor.utf8()?);
            xml_data(out, "TIMESTAMP", &cursor.u64()?.to_string());
            dump_rpc(&mut cursor, out)?;
            cursor.finish()?;
        }
        4 => {
            xml_data(out, "PATH", &cursor.utf8()?);
            xml_data(out, "REPLICATION", &cursor.u16()?.to_string());
            cursor.finish()?;
        }
        7 => {
            xml_data(out, "SRC", &cursor.utf8()?);
            xml_data(out, "MODE", &cursor.u16()?.to_string());
            cursor.finish()?;
        }
        8 => {
            xml_data(out, "SRC", &cursor.utf8()?);
            xml_data(out, "USERNAME", &cursor.utf8()?);
            xml_data(out, "GROUPNAME", &cursor.utf8()?);
            cursor.finish()?;
        }
        10 => {
            xml_data(out, "GENSTAMP", &cursor.u64()?.to_string());
            cursor.finish()?;
        }
        11 => {
            xml_data(out, "SRC", &cursor.utf8()?);
            xml_data(out, "NSQUOTA", &(cursor.u64()? as i64).to_string());
            cursor.finish()?;
        }
        12 => {
            xml_data(out, "SRC", &cursor.utf8()?);
            cursor.finish()?;
        }
        13 => {
            xml_data(out, "LENGTH", "0");
            xml_data(out, "PATH", &cursor.utf8()?);
            xml_data(out, "MTIME", &(cursor.u64()? as i64).to_string());
            xml_data(out, "ATIME", &(cursor.u64()? as i64).to_string());
            cursor.finish()?;
        }
        14 => {
            xml_data(out, "SRC", &cursor.utf8()?);
            xml_data(out, "NSQUOTA", &(cursor.u64()? as i64).to_string());
            xml_data(out, "DSQUOTA", &(cursor.u64()? as i64).to_string());
            cursor.finish()?;
        }
        15 => {
            xml_data(out, "LENGTH", "0");
            xml_data(out, "SRC", &cursor.utf8()?);
            xml_data(out, "DST", &cursor.utf8()?);
            xml_data(out, "TIMESTAMP", &cursor.u64()?.to_string());
            let options = cursor.u32()?;
            let mut overwrite = false;
            for _ in 0..options {
                if cursor.u8()? == 1 {
                    overwrite = true;
                }
            }
            if overwrite {
                xml_data(out, "OPTIONS", "OVERWRITE");
            }
            dump_rpc(&mut cursor, out)?;
            cursor.finish()?;
        }
        16 => {
            xml_data(out, "LENGTH", "0");
            xml_data(out, "TRG", &cursor.utf8()?);
            let count = cursor.u32()?;
            xml_data(out, "TIMESTAMP_PENDING", "");
            let mut sources = Vec::new();
            for _ in 0..count {
                sources.push(cursor.utf8()?);
            }
            let timestamp = cursor.u64()?;
            // TIMESTAMP is written after sources in the binary; XML puts it before SOURCES.
            // Rebuild: we already wrote TIMESTAMP_PENDING placeholder. Replace by rewriting.
            let _ = timestamp;
            // The placeholder approach is messy. Write TIMESTAMP now by reconstructing last lines.
            rewrite_concat_timestamp(out, timestamp);
            out.push_str("      <SOURCES>\n");
            for (index, source) in sources.iter().enumerate() {
                let _ = writeln!(
                    out,
                    "        <SOURCE{}>{}</SOURCE{}>",
                    index + 1,
                    xml_escape(source),
                    index + 1
                );
            }
            out.push_str("      </SOURCES>\n");
            dump_rpc(&mut cursor, out)?;
            cursor.finish()?;
        }
        17 => {
            xml_data(out, "LENGTH", "0");
            xml_data(out, "INODEID", &cursor.u64()?.to_string());
            xml_data(out, "PATH", &cursor.utf8()?);
            xml_data(out, "VALUE", &cursor.utf8()?);
            xml_data(out, "MTIME", &cursor.u64()?.to_string());
            xml_data(out, "ATIME", &cursor.u64()?.to_string());
            dump_permission(&mut cursor, out)?;
            dump_rpc(&mut cursor, out)?;
            cursor.finish()?;
        }
        22 => {
            xml_data(out, "LEASEHOLDER", &cursor.utf8()?);
            xml_data(out, "PATH", &cursor.utf8()?);
            xml_data(out, "NEWHOLDER", &cursor.utf8()?);
            cursor.finish()?;
        }
        25 | 33 => {
            xml_data(out, "PATH", &cursor.utf8()?);
            dump_compact_blocks(&mut cursor, out)?;
            dump_rpc(&mut cursor, out)?;
            cursor.finish()?;
        }
        31 => {
            xml_data(out, "GENSTAMPV2", &cursor.u64()?.to_string());
            cursor.finish()?;
        }
        32 => {
            xml_data(out, "BLOCK_ID", &cursor.u64()?.to_string());
            cursor.finish()?;
        }
        34 | 39 => {
            dump_cache_directive(&mut cursor, out)?;
            dump_rpc(&mut cursor, out)?;
            cursor.finish()?;
        }
        35 => {
            xml_data(out, "ID", &(cursor.u64()? as i64).to_string());
            dump_rpc(&mut cursor, out)?;
            cursor.finish()?;
        }
        36 | 37 => {
            dump_cache_pool(&mut cursor, out)?;
            dump_rpc(&mut cursor, out)?;
            cursor.finish()?;
        }
        38 => {
            xml_data(out, "POOLNAME", &cursor.utf8()?);
            dump_rpc(&mut cursor, out)?;
            cursor.finish()?;
        }
        41 => {
            xml_data(out, "STARTTIME", &cursor.u64()?.to_string());
            cursor.finish()?;
        }
        42 => {
            xml_data(out, "FINALIZETIME", &cursor.u64()?.to_string());
            cursor.finish()?;
        }
        45 => {
            xml_data(out, "PATH", &cursor.utf8()?);
            xml_data(out, "POLICYID", &cursor.u8()?.to_string());
            cursor.finish()?;
        }
        46 => {
            xml_data(out, "SRC", &cursor.utf8()?);
            xml_data(out, "CLIENTNAME", &cursor.utf8()?);
            xml_data(out, "CLIENTMACHINE", &cursor.utf8()?);
            xml_data(out, "NEWLENGTH", &cursor.u64()?.to_string());
            xml_data(out, "TIMESTAMP", &cursor.u64()?.to_string());
            dump_compact_blocks(&mut cursor, out)?;
            cursor.finish()?;
        }
        47 => {
            xml_data(out, "PATH", &cursor.utf8()?);
            xml_data(out, "CLIENT_NAME", &cursor.utf8()?);
            xml_data(out, "CLIENT_MACHINE", &cursor.utf8()?);
            xml_data(
                out,
                "NEWBLOCK",
                if cursor.bool()? { "true" } else { "false" },
            );
            dump_rpc(&mut cursor, out)?;
            cursor.finish()?;
        }
        48 => {
            xml_data(out, "SRC", &cursor.utf8()?);
            xml_data(out, "STORAGETYPE", &cursor.u32()?.to_string());
            xml_data(out, "DSQUOTA", &(cursor.u64()? as i64).to_string());
            cursor.finish()?;
        }
        _ => {
            xml_data(out, "BODY_HEX", &hex(body));
        }
    }
    Ok(())
}

fn rewrite_concat_timestamp(out: &mut String, timestamp: u64) {
    if let Some(index) = out.rfind("      <TIMESTAMP_PENDING></TIMESTAMP_PENDING>\n") {
        let replacement = format!("      <TIMESTAMP>{timestamp}</TIMESTAMP>\n");
        out.replace_range(
            index..index + "      <TIMESTAMP_PENDING></TIMESTAMP_PENDING>\n".len(),
            &replacement,
        );
    }
}

fn dump_add_like(cursor: &mut Cursor<'_>, close: bool, out: &mut String) -> Result<(), HdfsError> {
    xml_data(out, "LENGTH", "0");
    xml_data(out, "INODEID", &cursor.u64()?.to_string());
    xml_data(out, "PATH", &cursor.utf8()?);
    xml_data(out, "REPLICATION", &cursor.u16()?.to_string());
    xml_data(out, "MTIME", &cursor.u64()?.to_string());
    xml_data(out, "ATIME", &cursor.u64()?.to_string());
    xml_data(out, "BLOCKSIZE", &cursor.u64()?.to_string());
    if close {
        xml_data(out, "CLIENT_NAME", "");
        xml_data(out, "CLIENT_MACHINE", "");
        xml_data(out, "OVERWRITE", "false");
        dump_raw_blocks(cursor, out)?;
        dump_permission(cursor, out)?;
        cursor.ensure_finished()?;
        return Ok(());
    }
    dump_raw_blocks(cursor, out)?;
    dump_permission(cursor, out)?;
    skip_acl_xattr(cursor)?;
    xml_data(out, "CLIENT_NAME", &cursor.utf8()?);
    xml_data(out, "CLIENT_MACHINE", &cursor.utf8()?);
    xml_data(
        out,
        "OVERWRITE",
        if cursor.bool()? { "true" } else { "false" },
    );
    let _policy = cursor.u8()?;
    xml_data(out, "ERASURE_CODING_POLICY_ID", &cursor.u8()?.to_string());
    dump_rpc(cursor, out)?;
    cursor.ensure_finished()
}

fn dump_permission(cursor: &mut Cursor<'_>, out: &mut String) -> Result<(), HdfsError> {
    let (user, group, mode) = cursor.permission()?;
    out.push_str("      <PERMISSION_STATUS>\n");
    let _ = writeln!(out, "        <USERNAME>{}</USERNAME>", xml_escape(&user));
    let _ = writeln!(out, "        <GROUPNAME>{}</GROUPNAME>", xml_escape(&group));
    let _ = writeln!(out, "        <MODE>{mode}</MODE>");
    out.push_str("      </PERMISSION_STATUS>\n");
    Ok(())
}

fn dump_raw_blocks(cursor: &mut Cursor<'_>, out: &mut String) -> Result<(), HdfsError> {
    for block in cursor.raw_blocks()? {
        dump_block(out, block.id, block.num_bytes, block.gen_stamp);
    }
    Ok(())
}

fn dump_compact_blocks(cursor: &mut Cursor<'_>, out: &mut String) -> Result<(), HdfsError> {
    for block in cursor.compact_blocks()? {
        dump_block(out, block.id, block.num_bytes, block.gen_stamp);
    }
    Ok(())
}

fn dump_block(out: &mut String, id: u64, num_bytes: u64, gen_stamp: u64) {
    out.push_str("      <BLOCK>\n");
    let _ = writeln!(out, "        <BLOCK_ID>{id}</BLOCK_ID>");
    let _ = writeln!(out, "        <NUM_BYTES>{num_bytes}</NUM_BYTES>");
    let _ = writeln!(out, "        <GENSTAMP>{gen_stamp}</GENSTAMP>");
    out.push_str("      </BLOCK>\n");
}

fn dump_rpc(cursor: &mut Cursor<'_>, out: &mut String) -> Result<(), HdfsError> {
    let (id, call) = cursor.rpc_ids()?;
    let text = String::from_utf8_lossy(&id);
    xml_data(out, "RPC_CLIENTID", &text);
    xml_data(out, "RPC_CALLID", &call.to_string());
    Ok(())
}

fn skip_acl_xattr(cursor: &mut Cursor<'_>) -> Result<(), HdfsError> {
    let acls = cursor.acl_count()?;
    if acls != 0 {
        return Err(HdfsError::Protocol(format!(
            "edit carries {acls} ACL entries"
        )));
    }
    let xattrs = cursor.xattr_blob_len()?;
    if xattrs != 0 {
        let _ = cursor.take_bytes(xattrs as usize)?;
    }
    Ok(())
}

fn dump_cache_directive(cursor: &mut Cursor<'_>, out: &mut String) -> Result<(), HdfsError> {
    xml_data(out, "ID", &(cursor.u64()? as i64).to_string());
    let flags = cursor.u32()?;
    if flags & 0x1 != 0 {
        xml_data(out, "PATH", &cursor.utf8()?);
    }
    if flags & 0x2 != 0 {
        xml_data(out, "REPLICATION", &cursor.u16()?.to_string());
    }
    if flags & 0x4 != 0 {
        xml_data(out, "POOL", &cursor.utf8()?);
    }
    if flags & 0x8 != 0 {
        xml_data(out, "EXPIRATION", &(cursor.u64()? as i64).to_string());
    }
    Ok(())
}

fn dump_cache_pool(cursor: &mut Cursor<'_>, out: &mut String) -> Result<(), HdfsError> {
    xml_data(out, "POOLNAME", &cursor.utf8()?);
    let flags = cursor.u32()?;
    if flags & 0x1 != 0 {
        xml_data(out, "OWNERNAME", &cursor.utf8()?);
    }
    if flags & 0x2 != 0 {
        xml_data(out, "GROUPNAME", &cursor.utf8()?);
    }
    if flags & 0x4 != 0 {
        xml_data(out, "MODE", &cursor.u16()?.to_string());
    }
    if flags & 0x8 != 0 {
        xml_data(out, "LIMIT", &(cursor.u64()? as i64).to_string());
    }
    if flags & 0x10 != 0 {
        xml_data(
            out,
            "MAXRELATIVEEXPIRY",
            &(cursor.u64()? as i64).to_string(),
        );
    }
    if flags & 0x20 != 0 {
        xml_data(out, "REPLICATION", &cursor.u16()?.to_string());
    }
    Ok(())
}

fn xml_tag(out: &mut String, name: &str, value: &str) {
    let _ = writeln!(out, "<{name}>{}</{name}>", xml_escape(value));
}

fn xml_inline(out: &mut String, name: &str, value: &str) {
    let _ = write!(out, "<{name}>{}</{name}>", xml_escape(value));
}

fn xml_data(out: &mut String, name: &str, value: &str) {
    let _ = writeln!(out, "      <{name}>{}</{name}>", xml_escape(value));
}

fn xml_escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn inode_type(kind: Kind) -> &'static str {
    match kind {
        Kind::File => "FILE",
        Kind::Directory => "DIRECTORY",
        Kind::Symlink => "SYMLINK",
    }
}

fn permission_rwx(mode: u16) -> String {
    let bit = |shift: u16, ch: char| {
        if mode & (1 << shift) != 0 {
            ch
        } else {
            '-'
        }
    };
    format!(
        "{}{}{}{}{}{}{}{}{}",
        bit(8, 'r'),
        bit(7, 'w'),
        bit(6, 'x'),
        bit(5, 'r'),
        bit(4, 'w'),
        bit(3, 'x'),
        bit(2, 'r'),
        bit(1, 'w'),
        bit(0, 'x')
    )
}

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

fn opcode_name(code: u8) -> &'static str {
    match code {
        0 => "OP_ADD",
        1 => "OP_RENAME_OLD",
        2 => "OP_DELETE",
        3 => "OP_MKDIR",
        4 => "OP_SET_REPLICATION",
        5 => "OP_DATANODE_ADD",
        6 => "OP_DATANODE_REMOVE",
        7 => "OP_SET_PERMISSIONS",
        8 => "OP_SET_OWNER",
        9 => "OP_CLOSE",
        10 => "OP_SET_GENSTAMP_V1",
        11 => "OP_SET_NS_QUOTA",
        12 => "OP_CLEAR_NS_QUOTA",
        13 => "OP_TIMES",
        14 => "OP_SET_QUOTA",
        15 => "OP_RENAME",
        16 => "OP_CONCAT_DELETE",
        17 => "OP_SYMLINK",
        18 => "OP_GET_DELEGATION_TOKEN",
        19 => "OP_RENEW_DELEGATION_TOKEN",
        20 => "OP_CANCEL_DELEGATION_TOKEN",
        21 => "OP_UPDATE_MASTER_KEY",
        22 => "OP_REASSIGN_LEASE",
        23 => "OP_END_LOG_SEGMENT",
        24 => "OP_START_LOG_SEGMENT",
        25 => "OP_UPDATE_BLOCKS",
        26 => "OP_CREATE_SNAPSHOT",
        27 => "OP_DELETE_SNAPSHOT",
        28 => "OP_RENAME_SNAPSHOT",
        29 => "OP_ALLOW_SNAPSHOT",
        30 => "OP_DISALLOW_SNAPSHOT",
        31 => "OP_SET_GENSTAMP_V2",
        32 => "OP_ALLOCATE_BLOCK_ID",
        33 => "OP_ADD_BLOCK",
        34 => "OP_ADD_CACHE_DIRECTIVE",
        35 => "OP_REMOVE_CACHE_DIRECTIVE",
        36 => "OP_ADD_CACHE_POOL",
        37 => "OP_MODIFY_CACHE_POOL",
        38 => "OP_REMOVE_CACHE_POOL",
        39 => "OP_MODIFY_CACHE_DIRECTIVE",
        40 => "OP_SET_ACL",
        41 => "OP_ROLLING_UPGRADE_START",
        42 => "OP_ROLLING_UPGRADE_FINALIZE",
        43 => "OP_SET_XATTR",
        44 => "OP_REMOVE_XATTR",
        45 => "OP_SET_STORAGE_POLICY",
        46 => "OP_TRUNCATE",
        47 => "OP_APPEND",
        48 => "OP_SET_QUOTA_BY_STORAGETYPE",
        49 => "OP_ADD_ERASURE_CODING_POLICY",
        50 => "OP_ENABLE_ERASURE_CODING_POLICY",
        51 => "OP_DISABLE_ERASURE_CODING_POLICY",
        52 => "OP_REMOVE_ERASURE_CODING_POLICY",
        0xff => "OP_INVALID",
        _ => "OP_UNKNOWN",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn oiv_xml_and_delimited_from_java_image() {
        let dir = std::env::temp_dir().join(format!("hdfs-oiv-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("fsimage");
        fs::write(&path, include_bytes!("../fixtures/java-fsimage-txid0")).unwrap();
        let namespace = load_fsimage(&path).unwrap();
        let xml = oiv_xml(&namespace, "testhash");
        assert!(xml.contains("<fsimage>"), "{xml}");
        assert!(xml.contains("<NameSection>"), "{xml}");
        assert!(xml.contains("<INodeSection>"), "{xml}");
        assert!(xml.contains("testhash"), "{xml}");
        let delimited = oiv_delimited(&namespace, "\t", false);
        assert!(delimited.contains('/'), "{delimited}");
        let dist = oiv_file_distribution(&namespace, &FileDistributionOptions::default()).unwrap();
        assert!(dist.contains("totalFiles"), "{dist}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn oev_xml_and_stats_match_java_fixture_opcodes() {
        let xml = oev_xml(include_bytes!("../fixtures/client-ops.edits")).unwrap();
        assert!(xml.contains("<OPCODE>OP_MKDIR</OPCODE>"), "{xml}");
        assert!(xml.contains("<PATH>/work</PATH>"), "{xml}");
        assert!(xml.contains("<OPCODE>OP_CONCAT_DELETE</OPCODE>"), "{xml}");
        assert!(xml.contains("<TRG>/work/a</TRG>"), "{xml}");
        let stats = oev_stats(include_bytes!("../fixtures/client-ops.edits")).unwrap();
        assert!(stats.contains("VERSION"), "{stats}");
        assert!(stats.contains("OP_MKDIR"), "{stats}");
        let live = oev_xml(include_bytes!("../fixtures/live-ops.edits")).unwrap();
        assert!(live.contains("OP_ADD_BLOCK"), "{live}");
        let rest = oev_xml(include_bytes!("../fixtures/rest-ops.edits")).unwrap();
        assert!(rest.contains("OP_ADD_CACHE_POOL"), "{rest}");
    }

    #[test]
    fn formatted_image_dumps_root() {
        let dir = std::env::temp_dir().join(format!("hdfs-oiv-fmt-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        crate::write_fresh_name_dir(&dir).unwrap();
        let image = dir.join("current/fsimage_0000000000000000000");
        let namespace = load_fsimage(&image).unwrap();
        assert!(namespace
            .nodes
            .contains_key(&crate::namespace::ROOT_INODE_ID));
        let xml = oiv_xml(&namespace, "x");
        assert!(xml.contains("DIRECTORY"), "{xml}");
        let _ = fs::remove_dir_all(&dir);
    }
}
