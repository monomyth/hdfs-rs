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
}

pub fn fsck_text<R: Rpc>(
    names: &mut Names<'_, R>,
    options: &FsckOptions,
) -> Result<String, HdfsError> {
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
