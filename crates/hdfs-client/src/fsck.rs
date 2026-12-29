use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use hdfs_proto::vendor::hadoop::hdfs::{
    CorruptFileBlocksProto, GetContentSummaryRequestProto, GetContentSummaryResponseProto,
    GetFsStatsResponseProto, GetFsStatusRequestProto, ListCorruptFileBlocksRequestProto,
    ListCorruptFileBlocksResponseProto,
};
use hdfs_proto::{HdfsError, INodeKind};

use crate::dfs::{list_status, Entry};
use crate::rpc::{hdfs_path, request, Names, Rpc};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FsckOptions {
    pub path: String,
    pub files: bool,
    pub blocks: bool,
    pub locations: bool,
    pub racks: bool,
    pub replica_details: bool,
    pub maintenance: bool,
    pub include_snapshots: bool,
    pub open_for_write: bool,
    pub list_corrupt: bool,
    pub show_progress: bool,
    pub delete: bool,
    pub move_lost: bool,
    pub block_id: Option<String>,
}

impl Default for FsckOptions {
    fn default() -> Self {
        Self {
            path: "/".into(),
            files: false,
            blocks: false,
            locations: false,
            racks: false,
            replica_details: false,
            maintenance: false,
            include_snapshots: false,
            open_for_write: false,
            list_corrupt: false,
            show_progress: false,
            delete: false,
            move_lost: false,
            block_id: None,
        }
    }
}

/// Hadoop `DFSck` query string for `/fsck`.
#[must_use]
pub fn fsck_query(options: &FsckOptions, user: &str) -> String {
    let mut query = format!("ugi={}", url_encode(user));
    if options.move_lost {
        query.push_str("&move=1");
    }
    if options.delete {
        query.push_str("&delete=1");
    }
    if options.files {
        query.push_str("&files=1");
    }
    if options.open_for_write {
        query.push_str("&openforwrite=1");
    }
    if options.blocks {
        query.push_str("&blocks=1");
    }
    if options.locations {
        query.push_str("&locations=1");
    }
    if options.racks {
        query.push_str("&racks=1");
    }
    if options.replica_details {
        query.push_str("&replicadetails=1");
    }
    if options.include_snapshots {
        query.push_str("&includeSnapshots=1");
    }
    if options.maintenance {
        query.push_str("&maintenance=1");
    }
    if options.show_progress {
        query.push_str("&showprogress=1");
    }
    if options.list_corrupt {
        query.push_str("&listcorruptfileblocks=1");
    }
    if let Some(block_id) = &options.block_id {
        query.push_str("&blockId=");
        query.push_str(&url_encode(block_id));
    }
    query.push_str("&path=");
    query.push_str(&url_encode(&options.path));
    query
}

/// Exit code Hadoop `DFSck` returns for a finished `/fsck` body.
#[must_use]
pub fn fsck_exit_code(body: &str, list_corrupt: bool) -> i32 {
    let last = body
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .unwrap_or("");
    if list_corrupt {
        if last.contains("has no CORRUPT files") || last.contains("has no more CORRUPT files") {
            return 0;
        }
        if last.contains("CORRUPT files") {
            return 1;
        }
        if last.ends_with("does not exist") {
            return 0;
        }
        return 1;
    }
    if last.ends_with("is HEALTHY") || last.ends_with("does not exist") {
        0
    } else if last.ends_with("is CORRUPT") || last.contains("FAILED") {
        1
    } else if last.contains("Incorrect blockId format:") {
        0
    } else {
        1
    }
}

/// `GET /fsck` against one NameNode HTTP address.
pub fn fsck_http(http_addr: &str, options: &FsckOptions, user: &str) -> Result<String, HdfsError> {
    let query = fsck_query(options, user);
    let path = format!("/fsck?{query}");
    let (status, body) = http_get(http_addr, &path)?;
    if status != 200 {
        return Err(HdfsError::Protocol(format!(
            "NameNode HTTP /fsck returned {status} from {http_addr}"
        )));
    }
    Ok(body)
}

/// True when `GET /isActive` reports the Hadoop active banner.
pub fn namenode_http_is_active(http_addr: &str) -> bool {
    matches!(http_get(http_addr, "/isActive"), Ok((200, body)) if body.contains("I am Active!"))
}

/// RPC fallback used only when NameNode HTTP is unreachable.
pub fn fsck_text<R: Rpc>(
    names: &mut Names<'_, R>,
    options: &FsckOptions,
) -> Result<String, HdfsError> {
    if options.delete || options.move_lost {
        return Err(HdfsError::Protocol(
            "hdfs fsck -delete and -move require the active NameNode HTTP /fsck endpoint".into(),
        ));
    }
    let path = hdfs_path(names.user, &options.path)?;
    let summary: GetContentSummaryResponseProto = request(
        names,
        "getContentSummary",
        &GetContentSummaryRequestProto { path: path.clone() },
    )?;
    let stats: GetFsStatsResponseProto = request(names, "getFsStats", &GetFsStatusRequestProto {})?;
    let corrupt = corrupt_files(names, &path)?;
    let status = if stats.missing_blocks == 0 && stats.corrupt_blocks == 0 {
        "HEALTHY"
    } else {
        "CORRUPT"
    };
    let mut text = format!(
        "Total files:\t{files}\nTotal directories:\t{dirs}\nStatus: {status}\nUnder-replicated blocks:\t{under}\nMissing blocks:\t{missing}\nCorrupt blocks:\t{corrupt}\n",
        files = summary.summary.file_count,
        dirs = summary.summary.directory_count,
        under = stats.under_replicated,
        missing = stats.missing_blocks,
        corrupt = stats.corrupt_blocks,
    );
    if !corrupt.is_empty() {
        text.push_str(&format!("Corrupt files: {}\n", corrupt.len()));
        for file in &corrupt {
            text.push_str(file);
            text.push('\n');
        }
    }
    if options.files || options.blocks || options.locations {
        let mut lines = Vec::new();
        walk(names, &path, options, &mut lines)?;
        for line in lines {
            text.push_str(&line);
            text.push('\n');
        }
    }
    text.push_str(&format!(
        "\nThe filesystem under path '{path}' is {status}\n"
    ));
    Ok(text)
}

fn corrupt_files<R: Rpc>(names: &mut Names<'_, R>, path: &str) -> Result<Vec<String>, HdfsError> {
    let mut cookie = None;
    let mut files = Vec::new();
    loop {
        let response: ListCorruptFileBlocksResponseProto = request(
            names,
            "listCorruptFileBlocks",
            &ListCorruptFileBlocksRequestProto {
                path: path.to_string(),
                cookie: cookie.clone(),
            },
        )?;
        let CorruptFileBlocksProto {
            files: batch,
            cookie: next,
        } = response.corrupt;
        let empty = batch.is_empty();
        files.extend(batch);
        if empty || next.is_empty() || Some(&next) == cookie.as_ref() {
            break;
        }
        cookie = Some(next);
        if files.len() > 1_000_000 {
            return Err(HdfsError::Protocol("corrupt file list did not end".into()));
        }
    }
    Ok(files)
}

fn walk<R: Rpc>(
    names: &mut Names<'_, R>,
    path: &str,
    options: &FsckOptions,
    out: &mut Vec<String>,
) -> Result<(), HdfsError> {
    let listing = list_status(names, path)?;
    if !listing.directory {
        push_file(names, &listing.entries[0], options, out)?;
        return Ok(());
    }
    for entry in listing.entries {
        match entry.kind {
            INodeKind::Directory => walk(names, &entry.path, options, out)?,
            INodeKind::File => push_file(names, &entry, options, out)?,
            INodeKind::Symlink => {
                if options.files {
                    out.push(entry.path);
                }
            }
        }
    }
    Ok(())
}

fn push_file<R: Rpc>(
    names: &mut Names<'_, R>,
    entry: &Entry,
    options: &FsckOptions,
    out: &mut Vec<String>,
) -> Result<(), HdfsError> {
    if options.files {
        out.push(entry.path.clone());
    }
    if options.blocks || options.locations {
        let located = crate::dfs::read_locations(names, &entry.path, entry.length)?;
        for block in located {
            if options.blocks {
                out.push(format!(
                    "{} {} {} {}",
                    entry.path, block.block_id, block.offset, block.length
                ));
            }
            if options.locations {
                for node in &block.locations {
                    out.push(format!("{} {}:{}", entry.path, node.ip, node.xfer_port));
                }
            }
        }
    }
    Ok(())
}

fn http_get(addr: &str, path: &str) -> Result<(u16, String), HdfsError> {
    let mut last = HdfsError::Protocol(format!("cannot resolve {addr}"));
    let targets = addr
        .to_socket_addrs()
        .map_err(|err| HdfsError::Protocol(err.to_string()))?;
    for target in targets {
        match TcpStream::connect_timeout(&target, Duration::from_secs(5)) {
            Ok(mut stream) => {
                stream
                    .set_read_timeout(Some(Duration::from_secs(60)))
                    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
                stream
                    .set_write_timeout(Some(Duration::from_secs(10)))
                    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
                let req =
                    format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
                stream
                    .write_all(req.as_bytes())
                    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
                let mut raw = Vec::new();
                stream
                    .read_to_end(&mut raw)
                    .map_err(|err| HdfsError::Protocol(err.to_string()))?;
                return parse_http(&raw);
            }
            Err(err) => last = HdfsError::Protocol(err.to_string()),
        }
    }
    Err(last)
}

fn parse_http(raw: &[u8]) -> Result<(u16, String), HdfsError> {
    let text = String::from_utf8_lossy(raw);
    let (head, body) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| HdfsError::Protocol("truncated HTTP response".into()))?;
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| HdfsError::Protocol("missing HTTP status".into()))?;
    Ok((status, body.to_string()))
}

fn url_encode(input: &str) -> String {
    let mut out = String::new();
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_string_matches_dfsck_flags() {
        let options = FsckOptions {
            path: "/data".into(),
            files: true,
            blocks: true,
            locations: true,
            racks: true,
            replica_details: true,
            maintenance: true,
            include_snapshots: true,
            open_for_write: true,
            list_corrupt: true,
            show_progress: true,
            delete: true,
            move_lost: true,
            block_id: Some("blk_9".into()),
        };
        let query = fsck_query(&options, "hdfs");
        for flag in [
            "files=1",
            "blocks=1",
            "locations=1",
            "racks=1",
            "replicadetails=1",
            "openforwrite=1",
            "listcorruptfileblocks=1",
            "showprogress=1",
            "delete=1",
            "move=1",
            "blockId=blk_9",
            "path=/data",
        ] {
            assert!(query.contains(flag), "{query}");
        }
    }

    #[test]
    fn exit_codes_follow_dfsck() {
        assert_eq!(
            fsck_exit_code("\n\nThe filesystem under path '/' is HEALTHY\n", false),
            0
        );
        assert_eq!(
            fsck_exit_code("\n\nThe filesystem under path '/' is CORRUPT\n", false),
            1
        );
        assert_eq!(fsck_exit_code("\n\nPath '/x' does not exist", false), 0);
        assert_eq!(
            fsck_exit_code(
                "Cookie:\t0\n\n\nThe filesystem under path '/' has no CORRUPT files\n",
                true
            ),
            0
        );
        assert_eq!(
            fsck_exit_code(
                "Cookie:\t1\n/bad\n\n\nThe filesystem under path '/' has 1 CORRUPT files\n",
                true
            ),
            1
        );
    }
}
