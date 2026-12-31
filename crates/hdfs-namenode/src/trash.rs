//! Hadoop 3.5.0 trash emptier and trash configuration on the NameNode.
//!
//! Port of \`NameNode.startTrashEmptier\` and \`TrashPolicyDefault.Emptier\`.
//! The emptier runs only while this NameNode is active and only when
//! \`fs.trash.interval\` is positive. It acts as the NameNode's own user
//! (superuser), like the Java DistributedFileSystem the emptier opens.

use std::sync::RwLock;

use hdfs_proto::HdfsError;

/// Trash settings read from the Hadoop configuration.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct TrashConfig {
    /// \`fs.trash.interval\` as the server reports it (whole minutes, getLong).
    pub server_interval_minutes: i64,
    /// Deletion interval in milliseconds (\`getFloat(fs.trash.interval) * 60000\`).
    pub deletion_interval_ms: i64,
    /// Emptier checkpoint interval in milliseconds, after the Java fallback.
    pub emptier_interval_ms: i64,
    /// \`fs.trash.clean.trashroot.enable\`.
    pub clean_non_checkpoint: bool,
    /// \`dfs.namenode.snapshot.trashroot.enabled\`.
    pub snapshot_trash_root_enabled: bool,
}

static CONFIG: RwLock<TrashConfig> = RwLock::new(TrashConfig {
    server_interval_minutes: 0,
    deletion_interval_ms: 0,
    emptier_interval_ms: 0,
    clean_non_checkpoint: false,
    snapshot_trash_root_enabled: false,
});

pub(crate) fn config() -> TrashConfig {
    CONFIG.read().unwrap_or_else(|e| e.into_inner()).clone()
}

fn parse_bool(raw: &str) -> bool {
    raw.trim().eq_ignore_ascii_case("true")
}

/// Hadoop \`Configuration.getLong\`: trimmed decimal integer.
fn parse_long(key: &str, raw: &str) -> Result<i64, HdfsError> {
    raw.trim().parse::<i64>().map_err(|_| {
        HdfsError::InvalidArgument(format!(
            "java.lang.NumberFormatException: For input string: \"{raw}\" ({key})"
        ))
    })
}

/// Hadoop \`Configuration.getFloat\`.
fn parse_float(key: &str, raw: &str) -> Result<f64, HdfsError> {
    raw.trim().parse::<f64>().map_err(|_| {
        HdfsError::InvalidArgument(format!(
            "java.lang.NumberFormatException: For input string: \"{raw}\" ({key})"
        ))
    })
}

/// Read trash settings. Errors match Java NameNode startup failures:
/// \`FSNamesystem\` reads \`fs.trash.interval\` with getLong, and
/// \`startTrashEmptier\` refuses a negative interval.
pub(crate) fn parse_config(
    extra: &std::collections::BTreeMap<String, String>,
) -> Result<TrashConfig, HdfsError> {
    let mut cfg = TrashConfig::default();
    if let Some(raw) = extra.get("fs.trash.interval") {
        cfg.server_interval_minutes = parse_long("fs.trash.interval", raw)?;
    }
    if cfg.server_interval_minutes < 0 {
        return Err(HdfsError::InvalidArgument(
            "Cannot start trash emptier with negative interval. Set fs.trash.interval to a positive value."
                .into(),
        ));
    }
    let mut deletion = match extra.get("fs.trash.interval") {
        Some(raw) => parse_float("fs.trash.interval", raw)?,
        None => 0.0,
    };
    if deletion < 0.0 {
        deletion = 0.0;
    }
    let checkpoint = match extra.get("fs.trash.checkpoint.interval") {
        Some(raw) => parse_float("fs.trash.checkpoint.interval", raw)?,
        None => 0.0,
    };
    cfg.deletion_interval_ms = (deletion * 60_000.0) as i64;
    let mut emptier = (checkpoint * 60_000.0) as i64;
    if emptier > cfg.deletion_interval_ms || emptier <= 0 {
        emptier = cfg.deletion_interval_ms;
    }
    cfg.emptier_interval_ms = emptier;
    cfg.clean_non_checkpoint = extra
        .get("fs.trash.clean.trashroot.enable")
        .map(|v| parse_bool(v))
        .unwrap_or(false);
    cfg.snapshot_trash_root_enabled = extra
        .get("dfs.namenode.snapshot.trashroot.enabled")
        .map(|v| parse_bool(v))
        .unwrap_or(false);
    Ok(cfg)
}

/// Install trash settings from the loaded configuration.
pub fn configure(extra: &std::collections::BTreeMap<String, String>) -> Result<(), HdfsError> {
    let cfg = parse_config(extra)?;
    *CONFIG.write().unwrap_or_else(|e| e.into_inner()) = cfg;
    Ok(())
}

/// Local-time conversion from the system TZif file (/etc/localtime), so
/// checkpoint names use the same default time zone as the Java NameNode.
struct Zone {
    transitions: Vec<(i64, usize)>,
    offsets: Vec<i32>,
    default_index: usize,
}

fn be32(b: &[u8], at: usize) -> i32 {
    i32::from_be_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]])
}

fn be64(b: &[u8], at: usize) -> i64 {
    let mut a = [0u8; 8];
    a.copy_from_slice(&b[at..at + 8]);
    i64::from_be_bytes(a)
}

fn parse_tzif(b: &[u8]) -> Option<Zone> {
    if b.len() < 44 || &b[..4] != b"TZif" {
        return None;
    }
    let version = b[4];
    let read_block = |start: usize, wide: bool| -> Option<(Zone, usize)> {
        let head = b.get(start + 20..start + 44)?;
        let isutcnt = be32(head, 0).max(0) as usize;
        let isstdcnt = be32(head, 4).max(0) as usize;
        let leapcnt = be32(head, 8).max(0) as usize;
        let timecnt = be32(head, 12).max(0) as usize;
        let typecnt = be32(head, 16).max(0) as usize;
        let charcnt = be32(head, 20).max(0) as usize;
        let tsize = if wide { 8 } else { 4 };
        let mut pos = start + 44;
        let mut times = Vec::with_capacity(timecnt);
        for i in 0..timecnt {
            times.push(if wide {
                be64(b, pos + i * 8)
            } else {
                i64::from(be32(b, pos + i * 4))
            });
        }
        pos += timecnt * tsize;
        let idx = b.get(pos..pos + timecnt)?.to_vec();
        pos += timecnt;
        let mut offsets = Vec::with_capacity(typecnt);
        let mut isdst = Vec::with_capacity(typecnt);
        for i in 0..typecnt {
            offsets.push(be32(b, pos + i * 6));
            isdst.push(b[pos + i * 6 + 4] != 0);
        }
        pos += typecnt * 6 + charcnt + leapcnt * (tsize + 4) + isstdcnt + isutcnt;
        let default_index = (0..typecnt).find(|&i| !isdst[i]).unwrap_or(0);
        let transitions = times
            .into_iter()
            .zip(idx.into_iter().map(usize::from))
            .collect();
        Some((
            Zone {
                transitions,
                offsets,
                default_index,
            },
            pos,
        ))
    };
    if version == 0 {
        return read_block(0, false).map(|(z, _)| z);
    }
    let (_, end1) = read_block(0, false)?;
    read_block(end1, true).map(|(z, _)| z)
}

fn zone() -> &'static Zone {
    static ZONE: std::sync::OnceLock<Zone> = std::sync::OnceLock::new();
    ZONE.get_or_init(|| {
        let path = std::env::var("TZ").ok().filter(|t| !t.is_empty()).map(|t| {
            let t = t.trim_start_matches(':').to_string();
            if t.starts_with('/') {
                t
            } else {
                format!("/usr/share/zoneinfo/{t}")
            }
        });
        let bytes = path
            .and_then(|p| std::fs::read(p).ok())
            .or_else(|| std::fs::read("/etc/localtime").ok());
        let parsed = bytes.and_then(|b| parse_tzif(&b));
        parsed.unwrap_or(Zone {
            transitions: Vec::new(),
            offsets: vec![0],
            default_index: 0,
        })
    })
}

/// Seconds east of UTC at the given Unix time.
fn utc_offset(secs: i64) -> i64 {
    let z = zone();
    let mut index = z.default_index;
    for (t, i) in &z.transitions {
        if *t <= secs {
            index = *i;
        } else {
            break;
        }
    }
    i64::from(z.offsets.get(index).copied().unwrap_or(0))
}

struct Local {
    year: i64,
    month: i64,
    day: i64,
    hour: i64,
    min: i64,
    sec: i64,
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn local_tm(ms: i64) -> Local {
    let secs = ms.div_euclid(1000);
    let local = secs + utc_offset(secs);
    let (year, month, day) = civil_from_days(local.div_euclid(86_400));
    let tod = local.rem_euclid(86_400);
    Local {
        year,
        month,
        day,
        hour: tod / 3600,
        min: (tod % 3600) / 60,
        sec: tod % 60,
    }
}

/// Local wall time to Unix milliseconds (second resolution).
fn local_to_ms(l: &Local) -> i64 {
    let wall =
        days_from_civil(l.year, l.month, l.day) * 86_400 + l.hour * 3600 + l.min * 60 + l.sec;
    // Offset depends on UTC time; iterate twice for DST boundaries.
    let mut utc = wall - utc_offset(wall);
    utc = wall - utc_offset(utc);
    utc * 1000
}

/// Checkpoint directory name, Java SimpleDateFormat yyMMddHHmmss.
pub(crate) fn checkpoint_name(ms: i64) -> String {
    let tm = local_tm(ms);
    format!(
        "{:02}{:02}{:02}{:02}{:02}{:02}",
        tm.year.rem_euclid(100),
        tm.month,
        tm.day,
        tm.hour,
        tm.min,
        tm.sec
    )
}

fn digits(s: &str, at: usize, n: usize) -> Option<i64> {
    let part = s.get(at..at + n)?;
    if !part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    part.parse().ok()
}

/// Parse a checkpoint directory name. SimpleDateFormat.parse consumes a
/// prefix, so collision suffixes such as -1 are ignored, and it is lenient.
fn parse_pattern(name: &str, with_seconds: bool) -> Option<i64> {
    let yy = digits(name, 0, 2)?;
    let mon = digits(name, 2, 2)?;
    let day = digits(name, 4, 2)?;
    let hour = digits(name, 6, 2)?;
    let min = digits(name, 8, 2)?;
    let sec = if with_seconds {
        digits(name, 10, 2)?
    } else {
        0
    };
    // Two-digit years: SimpleDateFormat maps into a window starting 80 years ago.
    let now_year = local_tm(now_ms()).year;
    let start = now_year - 80;
    let mut year = start.div_euclid(100) * 100 + yy;
    if year < start {
        year += 100;
    }
    Some(local_to_ms(&Local {
        year,
        month: mon,
        day,
        hour,
        min,
        sec,
    }))
}

pub(crate) fn checkpoint_time(name: &str) -> Option<i64> {
    parse_pattern(name, true).or_else(|| parse_pattern(name, false))
}

pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn join(parent: &str, child: &str) -> String {
    if parent == "/" {
        format!("/{child}")
    } else {
        format!("{parent}/{child}")
    }
}

fn is_dir(nn: &crate::process::NameNodeProcess, path: &str) -> bool {
    matches!(nn.ui_status(path), Ok(Some(st)) if st.kind == "DIRECTORY")
}

/// Trash roots for all users, as \`DistributedFileSystem.getTrashRoots(true)\`.
/// Encryption zones are not supported, so only home and snapshottable roots exist.
fn all_trash_roots(nn: &crate::process::NameNodeProcess, cfg: &TrashConfig) -> Vec<String> {
    let mut roots = Vec::new();
    if let Ok(users) = nn.ui_listing("/user") {
        for u in users {
            let tp = format!("/user/{}/.Trash", u.path_suffix);
            if matches!(nn.ui_status(&tp), Ok(Some(_))) {
                roots.push(tp);
            }
        }
    }
    for dir in nn.encryption_zone_paths() {
        let base = join(&dir, ".Trash");
        if !matches!(nn.ui_status(&base), Ok(Some(_))) {
            continue;
        }
        if let Ok(children) = nn.ui_listing(&base) {
            for c in children {
                let p = join(&base, &c.path_suffix);
                if matches!(nn.ui_status(&p), Ok(Some(_))) && !roots.contains(&p) {
                    roots.push(p);
                }
            }
        }
    }
    if cfg.snapshot_trash_root_enabled {
        for dir in nn.snapshottable_dirs() {
            let base = join(&dir, ".Trash");
            if !matches!(nn.ui_status(&base), Ok(Some(_))) {
                continue;
            }
            if let Ok(children) = nn.ui_listing(&base) {
                for c in children {
                    let p = join(&base, &c.path_suffix);
                    if matches!(nn.ui_status(&p), Ok(Some(_))) {
                        roots.push(p);
                    }
                }
            }
        }
    }
    roots
}

/// One emptier pass over one trash root: delete expired checkpoints, then
/// checkpoint \`Current\`. Returns the edits to journal.
fn empty_root(
    nn: &mut crate::process::NameNodeProcess,
    root: &str,
    now: i64,
    cfg: &TrashConfig,
    edits: &mut Vec<crate::process::PendingEdit>,
) -> Result<(), HdfsError> {
    if let Ok(children) = nn.ui_listing(root) {
        for child in children {
            let name = child.path_suffix.clone();
            if name == "Current" {
                continue;
            }
            let path = join(root, &name);
            match checkpoint_time(&name) {
                None => {
                    if cfg.clean_non_checkpoint {
                        let (_, e) = nn.delete(&path, true)?;
                        edits.extend(e);
                    }
                }
                Some(time) => {
                    if now - cfg.deletion_interval_ms > time {
                        let (_, e) = nn.delete(&path, true)?;
                        edits.extend(e);
                    }
                }
            }
        }
    }
    if !matches!(nn.ui_status(&join(root, "Current")), Ok(Some(_))) {
        return Ok(());
    }
    let base = join(root, &checkpoint_name(now));
    let mut checkpoint = base.clone();
    let mut attempt = 0;
    loop {
        // Java rename(current, checkpoint, NONE) fails when the destination exists.
        if matches!(nn.ui_status(&checkpoint), Ok(Some(_))) {
            attempt += 1;
            if attempt > 1000 {
                return Err(HdfsError::Protocol(format!(
                    "Failed to checkpoint trash: {checkpoint}"
                )));
            }
            checkpoint = format!("{base}-{attempt}");
            continue;
        }
        let e = nn.rename(&join(root, "Current"), &checkpoint, false, true)?;
        edits.extend(e);
        break;
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct EmptierState {
    last_end: i64,
    was_active: bool,
}

/// Called about once a second from the NameNode service loop. Runs the
/// emptier cycle when a checkpoint boundary has passed, and provisions
/// snapshot trash roots when the node becomes active.
pub(crate) fn tick(
    nn: &mut crate::process::NameNodeProcess,
    state: &mut EmptierState,
) -> Vec<crate::process::PendingEdit> {
    let mut edits = Vec::new();
    let active = nn.lease_monitor_running();
    let cfg = config();
    if active && !state.was_active {
        state.last_end = 0;
        if cfg.snapshot_trash_root_enabled && !nn.in_safemode() {
            for dir in nn.snapshottable_dirs() {
                let trash = join(&dir, ".Trash");
                if !matches!(nn.ui_status(&trash), Ok(Some(_))) {
                    if let Ok(e) = nn.mkdirs(&trash, 0o1777) {
                        edits.extend(e);
                    }
                }
            }
        }
    }
    state.was_active = active;
    if !active || cfg.emptier_interval_ms <= 0 || cfg.server_interval_minutes == 0 {
        return edits;
    }
    let now = now_ms();
    let interval = cfg.emptier_interval_ms;
    let end = (now / interval) * interval + interval;
    if state.last_end == 0 {
        // First observation: wait for the next boundary, as the thread sleeps first.
        state.last_end = end;
        return edits;
    }
    if now < state.last_end {
        return edits;
    }
    state.last_end = end;
    let roots = all_trash_roots(nn, &cfg);
    for root in roots {
        if !is_dir(nn, &root) {
            continue;
        }
        if let Err(err) = empty_root(nn, &root, now, &cfg, &mut edits) {
            tracing::warn!(%err, root, "Trash caught error. Skipping trash root.");
        }
    }
    edits
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_names_round_trip_to_the_same_second() {
        let ms = 1_798_000_000_000;
        let name = checkpoint_name(ms);
        assert_eq!(name.len(), 12);
        let parsed = checkpoint_time(&name).unwrap();
        assert_eq!(parsed, ms - ms.rem_euclid(1000));
        assert_eq!(checkpoint_time(&format!("{name}-1")), Some(parsed));
        assert_eq!(checkpoint_time("Current"), None);
    }

    #[test]
    fn fractional_checkpoint_interval_shortens_emptier_cycle() {
        let mut extra = std::collections::BTreeMap::new();
        extra.insert("fs.trash.interval".to_string(), "1".to_string());
        extra.insert(
            "fs.trash.checkpoint.interval".to_string(),
            "0.05".to_string(),
        );
        let cfg = parse_config(&extra).unwrap();
        assert_eq!(cfg.server_interval_minutes, 1);
        assert_eq!(cfg.deletion_interval_ms, 60_000);
        assert_eq!(cfg.emptier_interval_ms, 3_000);
        extra.insert("fs.trash.interval".to_string(), "0.5".to_string());
        assert!(parse_config(&extra).is_err());
    }
}
