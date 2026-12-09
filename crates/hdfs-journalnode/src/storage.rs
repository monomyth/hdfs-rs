//! Journal storage directory Java's JournalNode can open again.
//!
//! `current/VERSION` is a Java `Properties` file (`storageType=JOURNAL`).
//! `last-promised-epoch`, `last-writer-epoch`, and `committed-txid` are the
//! decimal files `PersistentLongFile` writes: UTF-8 digits and a newline,
//! replaced by a rename after `fsync`.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use hdfs_proto::HdfsError;

use crate::segment::LAYOUT_VERSION;

pub(crate) struct StoragePaths {
    pub current: PathBuf,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalFormat {
    pub namespace_id: i32,
    pub cluster_id: String,
    pub ctime: i64,
    pub layout_version: i32,
}

impl JournalFormat {
    #[must_use]
    pub fn hadoop_3_5(namespace_id: i32, cluster_id: impl Into<String>) -> Self {
        Self {
            namespace_id,
            cluster_id: cluster_id.into(),
            ctime: 0,
            layout_version: LAYOUT_VERSION,
        }
    }
}

pub(crate) fn open_storage(
    edits_dir: &Path,
    journal_id: &str,
    format: &JournalFormat,
) -> Result<(StoragePaths, JournalFormat), HdfsError> {
    check_name("journal id", journal_id)?;
    check_cluster_id(&format.cluster_id)?;
    let current = edits_dir.join(journal_id).join("current");
    fs::create_dir_all(&current).map_err(|err| io_err(&current, &err))?;
    fs::create_dir_all(current.join("paxos")).map_err(|err| io_err(&current, &err))?;
    let version_path = current.join("VERSION");
    let on_disk = if version_path.is_file() {
        read_format(&version_path, format)?
    } else {
        write_version(&version_path, format)?;
        format.clone()
    };
    for (name, default) in [
        ("last-promised-epoch", 0u64),
        ("last-writer-epoch", 0),
        ("committed-txid", 0),
    ] {
        let path = current.join(name);
        if !path.exists() {
            store_long(&path, default)?;
        }
    }
    sync_dir(&current)?;
    Ok((StoragePaths { current }, on_disk))
}

pub(crate) fn store_long(path: &Path, value: u64) -> Result<(), HdfsError> {
    let tmp = temp_path(path)?;
    {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)
            .map_err(|err| io_err(&tmp, &err))?;
        writeln!(file, "{value}").map_err(|err| io_err(&tmp, &err))?;
        file.sync_all().map_err(|err| io_err(&tmp, &err))?;
    }
    fs::rename(&tmp, path).map_err(|err| io_err(path, &err))?;
    if let Some(parent) = path.parent() {
        sync_dir(parent)?;
    }
    Ok(())
}

pub(crate) fn load_long(path: &Path) -> Result<u64, HdfsError> {
    if !path.exists() {
        return Ok(0);
    }
    let text = fs::read_to_string(path).map_err(|err| io_err(path, &err))?;
    let line = text.lines().next().unwrap_or("").trim();
    line.parse::<u64>()
        .map_err(|_| HdfsError::Protocol(format!("{} is not a decimal long", path.display())))
}

fn write_version(path: &Path, format: &JournalFormat) -> Result<(), HdfsError> {
    let body = format!(
        "# hdfs-rs journal storage\n\
         layoutVersion={}\n\
         storageType=JOURNAL\n\
         namespaceID={}\n\
         clusterID={}\n\
         cTime={}\n",
        format.layout_version, format.namespace_id, format.cluster_id, format.ctime
    );
    let tmp = temp_path(path)?;
    {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)
            .map_err(|err| io_err(&tmp, &err))?;
        file.write_all(body.as_bytes())
            .map_err(|err| io_err(&tmp, &err))?;
        file.sync_all().map_err(|err| io_err(&tmp, &err))?;
    }
    fs::rename(&tmp, path).map_err(|err| io_err(path, &err))?;
    Ok(())
}

fn read_format(path: &Path, expected: &JournalFormat) -> Result<JournalFormat, HdfsError> {
    let text = fs::read_to_string(path).map_err(|err| io_err(path, &err))?;
    let fields = parse_properties(&text);
    let storage_type = require(&fields, "storageType", path)?;
    if storage_type != "JOURNAL" {
        return Err(HdfsError::Protocol(format!(
            "{} storageType is {storage_type}",
            path.display()
        )));
    }
    let namespace_id = require(&fields, "namespaceID", path)?
        .parse::<i32>()
        .map_err(|_| {
            HdfsError::Protocol(format!("{} namespaceID is not an int", path.display()))
        })?;
    let cluster_id = require(&fields, "clusterID", path)?.to_string();
    let layout_version = require(&fields, "layoutVersion", path)?
        .parse::<i32>()
        .map_err(|_| {
            HdfsError::Protocol(format!("{} layoutVersion is not an int", path.display()))
        })?;
    let ctime = require(&fields, "cTime", path)?
        .parse::<i64>()
        .map_err(|_| HdfsError::Protocol(format!("{} cTime is not a long", path.display())))?;
    if namespace_id != expected.namespace_id || cluster_id != expected.cluster_id {
        return Err(HdfsError::Protocol(format!(
            "{} is namespace {namespace_id} cluster {cluster_id}",
            path.display()
        )));
    }
    Ok(JournalFormat {
        namespace_id,
        cluster_id,
        ctime,
        layout_version,
    })
}

fn require<'a>(
    fields: &'a BTreeMap<String, String>,
    key: &str,
    path: &Path,
) -> Result<&'a str, HdfsError> {
    match fields.get(key).map(String::as_str) {
        Some(value) if !value.is_empty() => Ok(value),
        _ => Err(HdfsError::Protocol(format!(
            "{} is missing {key}",
            path.display()
        ))),
    }
}

fn check_name(what: &str, name: &str) -> Result<(), HdfsError> {
    let ok = !name.is_empty()
        && name != "."
        && name != ".."
        && name.len() <= 128
        && name.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_' || byte == b'.'
        });
    if ok {
        Ok(())
    } else {
        Err(HdfsError::InvalidArgument(format!(
            "{what} {name} is not a single path segment"
        )))
    }
}

fn check_cluster_id(cluster_id: &str) -> Result<(), HdfsError> {
    check_name("cluster id", cluster_id)
}

fn temp_path(path: &Path) -> Result<PathBuf, HdfsError> {
    let name = path.file_name().ok_or_else(|| {
        HdfsError::InvalidArgument(format!("{} has no file name", path.display()))
    })?;
    let mut tmp = name.to_os_string();
    tmp.push(".tmp");
    Ok(path.with_file_name(tmp))
}

fn sync_dir(path: &Path) -> Result<(), HdfsError> {
    let dir = File::open(path).map_err(|err| io_err(path, &err))?;
    dir.sync_all().map_err(|err| io_err(path, &err))?;
    Ok(())
}

pub(crate) fn io_err(path: &Path, err: &std::io::Error) -> HdfsError {
    HdfsError::Protocol(format!("{}: {err}", path.display()))
}

fn parse_properties(text: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for line in logical_lines(text) {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.starts_with('!') {
            continue;
        }
        if let Some((key, value)) = split_property(trimmed) {
            map.insert(key, value);
        }
    }
    map
}

fn logical_lines(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut continuing = false;
    for raw in text.split('\n') {
        let raw = raw.trim_end_matches('\r');
        let piece = if continuing {
            raw.trim_start_matches([' ', '\t'])
        } else {
            raw
        };
        let (body, continues) = split_continuation(piece);
        current.push_str(body);
        if continues {
            continuing = true;
            continue;
        }
        out.push(std::mem::take(&mut current));
        continuing = false;
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

fn split_continuation(line: &str) -> (&str, bool) {
    let mut count = 0usize;
    for byte in line.bytes().rev() {
        if byte != b'\\' {
            break;
        }
        count += 1;
    }
    if count % 2 == 1 {
        (&line[..line.len() - 1], true)
    } else {
        (line, false)
    }
}

fn split_property(line: &str) -> Option<(String, String)> {
    let mut index = 0;
    let mut escaped = false;
    for ch in line.chars() {
        let width = ch.len_utf8();
        if escaped {
            escaped = false;
            index += width;
            continue;
        }
        if ch == '\\' {
            escaped = true;
            index += width;
            continue;
        }
        if ch == '=' || ch == ':' || ch == ' ' || ch == '\t' || ch == '\u{c}' {
            let key = unescape(&line[..index]);
            if key.is_empty() {
                return None;
            }
            let mut rest = &line[index + width..];
            if ch == ' ' || ch == '\t' || ch == '\u{c}' {
                rest = rest.trim_start_matches([' ', '\t', '\u{c}']);
                if rest.starts_with(['=', ':']) {
                    rest = &rest[1..];
                }
            }
            rest = rest.trim_start_matches([' ', '\t', '\u{c}']);
            return Some((key, unescape(rest)));
        }
        index += width;
    }
    let key = unescape(line);
    if key.is_empty() {
        None
    } else {
        Some((key, String::new()))
    }
}

fn unescape(raw: &str) -> String {
    let mut out = String::new();
    let mut chars = raw.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                let code = u32::from_str_radix(&hex, 16).unwrap_or(0);
                out.push(char::from_u32(code).unwrap_or('\u{fffd}'));
            }
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('t') => out.push('\t'),
            Some('f') => out.push('\u{c}'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn properties_reader_accepts_a_java_version_file() {
        let text = "#Mon Dec 08 06:12:00 UTC 2026\nstorageType=JOURNAL\nclusterID=CID-ab\nnamespaceID=7\nlayoutVersion=-67\ncTime=0\n";
        let map = parse_properties(text);
        assert_eq!(map.get("storageType").map(String::as_str), Some("JOURNAL"));
        assert_eq!(map.get("namespaceID").map(String::as_str), Some("7"));
        assert_eq!(map.get("clusterID").map(String::as_str), Some("CID-ab"));
    }
}
