//! Local-time checkpoint names (Java SimpleDateFormat yyMMddHHmmss).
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
    let now_year = local_tm(crate::trash::now_ms() as i64).year;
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
