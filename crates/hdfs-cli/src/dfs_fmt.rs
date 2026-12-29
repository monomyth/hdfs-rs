use hdfs_client::{ContentSummary, Entry};
use hdfs_proto::INodeKind;

const UNLIMITED: u64 = u64::MAX;

#[must_use]
pub fn human_size(n: u64) -> String {
    const KILO: u64 = 1024;
    if n < KILO {
        return n.to_string();
    }
    const PREFIX: [(u64, char); 6] = [
        (1 << 10, 'K'),
        (1 << 20, 'M'),
        (1 << 30, 'G'),
        (1 << 40, 'T'),
        (1 << 50, 'P'),
        (1 << 60, 'E'),
    ];
    let mut chosen = PREFIX[0];
    for prefix in PREFIX {
        if n >= prefix.0 {
            chosen = prefix;
        }
    }
    if n & (chosen.0 - 1) == 0 {
        return format!("{} {}", n / chosen.0, chosen.1);
    }
    let mut text = format!("{:.1}", n as f64 / chosen.0 as f64);
    if text.starts_with("1024") {
        let next = PREFIX
            .iter()
            .copied()
            .find(|prefix| prefix.0 > chosen.0)
            .unwrap_or(chosen);
        text = format!("{:.1}", n as f64 / next.0 as f64);
        return format!("{text} {}", next.1);
    }
    format!("{text} {}", chosen.1)
}

#[must_use]
pub fn format_size(n: u64, human: bool) -> String {
    if human {
        human_size(n)
    } else {
        n.to_string()
    }
}

#[must_use]
pub fn format_entry_sized(entry: &Entry, human: bool) -> String {
    format_ls_line(entry, human, false, false)
}

#[must_use]
pub fn format_ls_line(
    entry: &Entry,
    human: bool,
    use_atime: bool,
    hide_non_printable: bool,
) -> String {
    let kind = match entry.kind {
        INodeKind::Directory => 'd',
        INodeKind::File => '-',
        INodeKind::Symlink => 'l',
    };
    let mut mode = String::new();
    mode.push(kind);
    for shift in [6u32, 3, 0] {
        let bits = (entry.permission >> shift) & 7;
        mode.push(if bits & 4 != 0 { 'r' } else { '-' });
        mode.push(if bits & 2 != 0 { 'w' } else { '-' });
        mode.push(if bits & 1 != 0 { 'x' } else { '-' });
    }
    let replication = match entry.kind {
        INodeKind::Directory => "-".to_string(),
        INodeKind::File | INodeKind::Symlink => entry.replication.to_string(),
    };
    let stamp = if use_atime {
        entry.atime_ms
    } else {
        entry.mtime_ms
    };
    let path = if hide_non_printable {
        printable_path(&entry.path)
    } else {
        entry.path.clone()
    };
    format!(
        "{mode} {replication} {} {} {} {} {}",
        entry.owner,
        entry.group,
        format_size(entry.length, human),
        utc_minute(stamp),
        path
    )
}

#[must_use]
pub fn printable_path(path: &str) -> String {
    path.chars()
        .map(|ch| {
            if ch.is_ascii_graphic() || ch == ' ' {
                ch
            } else {
                '?'
            }
        })
        .collect()
}

#[must_use]
pub fn format_df(filesystem: &str, stats: &hdfs_client::FsStats, human: bool) -> String {
    let percent = match stats.used.saturating_mul(100).checked_div(stats.capacity) {
        Some(value) => format!("{value}%"),
        None => "0%".to_string(),
    };
    format!(
        "{:<16} {:>14} {:>14} {:>14} {:>5}\n{:<16} {:>14} {:>14} {:>14} {:>5}\n",
        "Filesystem",
        "Size",
        "Used",
        "Available",
        "Use%",
        filesystem,
        format_size(stats.capacity, human),
        format_size(stats.used, human),
        format_size(stats.remaining, human),
        percent
    )
}

#[must_use]
pub fn format_quota_usage(usage: &hdfs_client::QuotaUsage, human: bool) -> String {
    let (quota, rem) = if usage.quota > 0 && usage.quota != UNLIMITED {
        (
            format_size(usage.quota, human),
            format_size(
                usage.quota.saturating_sub(usage.file_and_directory_count),
                human,
            ),
        )
    } else {
        ("none".into(), "inf".into())
    };
    let (space, space_rem) = if usage.space_quota != UNLIMITED {
        (
            format_size(usage.space_quota, human),
            format_size(
                usage.space_quota.saturating_sub(usage.space_consumed),
                human,
            ),
        )
    } else {
        ("none".into(), "inf".into())
    };
    format!("{quota:>12} {rem:>15} {space:>15} {space_rem:>15} ")
}

#[must_use]
pub fn quota_usage_header() -> String {
    format!(
        "{:>12} {:>15} {:>15} {:>15} ",
        "QUOTA", "REM_QUOTA", "SPACE_QUOTA", "REM_SPACE_QUOTA"
    )
}

#[must_use]
pub fn hex_bytes(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

#[must_use]
pub fn symbolic_perm(mode: u32) -> String {
    let mut out = String::new();
    for shift in [6u32, 3, 0] {
        let bits = (mode >> shift) & 7;
        out.push(if bits & 4 != 0 { 'r' } else { '-' });
        out.push(if bits & 2 != 0 { 'w' } else { '-' });
        out.push(if bits & 1 != 0 { 'x' } else { '-' });
    }
    out
}

#[must_use]
pub fn octal_perm(mode: u32) -> String {
    format!("{:o}", mode & 0o1777)
}

pub fn parse_mode(spec: &str, current: u32) -> Result<u32, String> {
    if spec.chars().all(|ch| ch.is_ascii_digit()) {
        let value = u32::from_str_radix(spec, 8).map_err(|_| format!("invalid mode {spec}"))?;
        if value > 0o1777 {
            return Err(format!("invalid mode {spec}"));
        }
        return Ok(value);
    }
    let mut mode = current & 0o1777;
    for clause in spec.split(',') {
        mode = apply_clause(clause, mode)?;
    }
    Ok(mode)
}

fn apply_clause(clause: &str, mut mode: u32) -> Result<u32, String> {
    let chars: Vec<char> = clause.chars().collect();
    if chars.is_empty() {
        return Err("invalid mode".into());
    }
    let mut i = 0;
    let mut who = 0u32;
    while i < chars.len() && matches!(chars[i], 'u' | 'g' | 'o' | 'a') {
        who |= match chars[i] {
            'u' => 0o700,
            'g' => 0o070,
            'o' => 0o007,
            'a' => 0o777,
            _ => 0,
        };
        i += 1;
    }
    if who == 0 {
        who = 0o777;
    }
    if i >= chars.len() {
        return Err(format!("invalid mode {clause}"));
    }
    let op = chars[i];
    i += 1;
    let mut bits = 0u32;
    while i < chars.len() {
        bits |= match chars[i] {
            'r' => 0o444,
            'w' => 0o222,
            'x' => 0o111,
            'X' => {
                if mode & 0o111 != 0 {
                    0o111
                } else {
                    0
                }
            }
            's' | 't' => 0,
            other => return Err(format!("invalid mode character {other}")),
        };
        i += 1;
    }
    bits &= who;
    match op {
        '+' => mode |= bits,
        '-' => mode &= !bits,
        '=' => mode = (mode & !who) | bits,
        _ => return Err(format!("invalid mode {clause}")),
    }
    Ok(mode)
}

pub fn parse_owner_group(spec: &str) -> Result<(Option<String>, Option<String>), String> {
    if spec.is_empty() {
        return Err("missing owner or group".into());
    }
    if let Some((owner, group)) = spec.split_once(':') {
        let owner = if owner.is_empty() {
            None
        } else {
            Some(owner.to_string())
        };
        let group = if group.is_empty() {
            None
        } else {
            Some(group.to_string())
        };
        if owner.is_none() && group.is_none() {
            return Err("missing owner or group".into());
        }
        Ok((owner, group))
    } else {
        Ok((Some(spec.to_string()), None))
    }
}

#[must_use]
pub fn count_header(quota: bool) -> String {
    if quota {
        format!("{}{}PATHNAME", quota_header(), summary_header())
    } else {
        format!("{}PATHNAME", summary_header())
    }
}

#[must_use]
pub fn format_count(summary: &ContentSummary, quota: bool, human: bool) -> String {
    format_count_opts(summary, quota, human, false)
}

#[must_use]
pub fn format_count_opts(
    summary: &ContentSummary,
    quota: bool,
    human: bool,
    exclude_snapshots: bool,
) -> String {
    let mut out = String::new();
    if quota {
        out.push_str(&format_quota(summary, human));
    }
    let dirs = if exclude_snapshots {
        summary
            .directory_count
            .saturating_sub(summary.snapshot_directory_count)
    } else {
        summary.directory_count
    };
    let files = if exclude_snapshots {
        summary
            .file_count
            .saturating_sub(summary.snapshot_file_count)
    } else {
        summary.file_count
    };
    let length = if exclude_snapshots {
        summary.length.saturating_sub(summary.snapshot_length)
    } else {
        summary.length
    };
    out.push_str(&format!(
        "{:>12} {:>12} {:>18} ",
        format_size(dirs, human),
        format_size(files, human),
        format_size(length, human)
    ));
    out
}

fn format_quota(summary: &ContentSummary, human: bool) -> String {
    let (quota, rem) = if summary.quota > 0 && summary.quota != UNLIMITED {
        (
            format_size(summary.quota, human),
            format_size(
                summary
                    .quota
                    .saturating_sub(summary.directory_count + summary.file_count),
                human,
            ),
        )
    } else {
        ("none".into(), "inf".into())
    };
    let (space, space_rem) = if summary.space_quota != UNLIMITED {
        (
            format_size(summary.space_quota, human),
            format_size(
                summary.space_quota.saturating_sub(summary.space_consumed),
                human,
            ),
        )
    } else {
        ("none".into(), "inf".into())
    };
    format!("{quota:>12} {rem:>15} {space:>15} {space_rem:>15} ")
}

fn quota_header() -> String {
    format!(
        "{:>12} {:>15} {:>15} {:>15} ",
        "QUOTA", "REM_QUOTA", "SPACE_QUOTA", "REM_SPACE_QUOTA"
    )
}

fn summary_header() -> String {
    format!(
        "{:>12} {:>12} {:>18} ",
        "DIR_COUNT", "FILE_COUNT", "CONTENT_SIZE"
    )
}

#[must_use]
pub fn format_du_table(rows: &[(String, String, String)], header: bool) -> String {
    let mut all = Vec::new();
    if header {
        all.push((
            "SIZE".to_string(),
            "DISK_SPACE_CONSUMED_WITH_ALL_REPLICAS".to_string(),
            "FULL_PATH_NAME".to_string(),
        ));
    }
    all.extend(rows.iter().cloned());
    if all.is_empty() {
        return String::new();
    }
    let w0 = all.iter().map(|row| row.0.len()).max().unwrap_or(0);
    let w1 = all.iter().map(|row| row.1.len()).max().unwrap_or(0);
    let mut out = String::new();
    for row in all {
        out.push_str(&format!("{:<w0$} {:<w1$} {}\n", row.0, row.1, row.2));
    }
    out
}

pub fn format_stat(entry: &Entry, format: &str) -> Result<String, String> {
    let mut out = String::new();
    let chars: Vec<char> = format.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        if chars[i] != '%' {
            out.push(chars[i]);
            i += 1;
            continue;
        }
        i += 1;
        if i >= chars.len() {
            break;
        }
        match chars[i] {
            'a' => out.push_str(&octal_perm(entry.permission)),
            'A' => out.push_str(&symbolic_perm(entry.permission)),
            'b' => out.push_str(&entry.length.to_string()),
            'F' => out.push_str(match entry.kind {
                INodeKind::Directory => "directory",
                INodeKind::File => "regular file",
                INodeKind::Symlink => "symlink",
            }),
            'g' => out.push_str(&entry.group),
            'n' => out.push_str(basename(&entry.path)),
            'o' => out.push_str(&entry.block_size.to_string()),
            'r' => out.push_str(&entry.replication.to_string()),
            'u' => out.push_str(&entry.owner),
            'x' => out.push_str(&utc_second(entry.atime_ms)),
            'X' => out.push_str(&entry.atime_ms.to_string()),
            'y' => out.push_str(&utc_second(entry.mtime_ms)),
            'Y' => out.push_str(&entry.mtime_ms.to_string()),
            other => out.push(other),
        }
        i += 1;
    }
    Ok(out)
}

#[must_use]
pub fn basename(path: &str) -> &str {
    path.rsplit('/')
        .find(|part| !part.is_empty())
        .unwrap_or(path)
}

#[must_use]
pub fn join_path(parent: &str, name: &str) -> String {
    if parent == "/" {
        format!("/{name}")
    } else {
        format!("{}/{name}", parent.trim_end_matches('/'))
    }
}

fn utc_minute(ms: u64) -> String {
    let (year, month, day, hour, minute, _) = civil(ms);
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}")
}

fn utc_second(ms: u64) -> String {
    let (year, month, day, hour, minute, second) = civil(ms);
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}")
}

fn civil(ms: u64) -> (i32, u32, u32, u64, u64, u64) {
    let secs = ms / 1000;
    let days = i64::try_from(secs / 86_400).unwrap_or(i64::MAX);
    let tod = secs % 86_400;
    let (year, month, day) = civil_from_days(days);
    (year, month, day, tod / 3_600, (tod % 3_600) / 60, tod % 60)
}

fn civil_from_days(days: i64) -> (i32, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if month <= 2 { y + 1 } else { y };
    (year as i32, month as u32, day as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn human_size_matches_hadoop_binary_prefixes() {
        assert_eq!(human_size(0), "0");
        assert_eq!(human_size(1023), "1023");
        assert_eq!(human_size(1024), "1 K");
        assert_eq!(human_size(1536), "1.5 K");
        assert_eq!(human_size(1_048_576), "1 M");
    }

    #[test]
    fn chmod_octal_and_symbolic() {
        assert_eq!(parse_mode("755", 0o644).unwrap(), 0o755);
        assert_eq!(parse_mode("u+x", 0o644).unwrap(), 0o744);
        assert_eq!(parse_mode("go-w", 0o666).unwrap(), 0o644);
        assert_eq!(parse_mode("a=r", 0o777).unwrap(), 0o444);
    }

    #[test]
    fn stat_format_covers_the_standard_specifiers() {
        let entry = hdfs_client::Entry {
            path: "/dir/file".into(),
            kind: hdfs_proto::INodeKind::File,
            length: 12,
            replication: 3,
            block_size: 1024,
            owner: "alice".into(),
            group: "staff".into(),
            permission: 0o644,
            mtime_ms: 0,
            atime_ms: 0,
        };
        assert_eq!(
            format_stat(&entry, "%F %n %b %a %A %g %u %o %r %Y %X").unwrap(),
            "regular file file 12 644 rw-r--r-- staff alice 1024 3 0 0"
        );
        assert_eq!(format_stat(&entry, "%y").unwrap(), "1970-01-01 00:00:00");
    }

    #[test]
    fn count_header_and_row_match_hadoop_widths() {
        let summary = hdfs_client::ContentSummary {
            length: 12,
            file_count: 1,
            directory_count: 2,
            quota: u64::MAX,
            space_consumed: 36,
            space_quota: u64::MAX,
            snapshot_length: 0,
            snapshot_file_count: 0,
            snapshot_directory_count: 0,
            snapshot_space_consumed: 0,
        };
        let header = count_header(true);
        assert!(header.contains("QUOTA"));
        assert!(header.contains("DIR_COUNT"));
        let row = format_count(&summary, true, false);
        assert!(row.contains("none"));
        assert!(row.contains("inf"));
        assert!(row.contains("12"));
    }

    #[test]
    fn chown_spec_splits_owner_and_group() {
        assert_eq!(
            parse_owner_group("alice:staff").unwrap(),
            (Some("alice".into()), Some("staff".into()))
        );
        assert_eq!(
            parse_owner_group(":staff").unwrap(),
            (None, Some("staff".into()))
        );
        assert_eq!(
            parse_owner_group("alice").unwrap(),
            (Some("alice".into()), None)
        );
    }
}
