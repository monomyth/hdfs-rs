//! `Configuration.getTimeDuration` at pin `dbcc7cd` (`Configuration.java` 1856-1952).
//!
//! Suffixes are `ns`, `us`, `ms`, `s`, `m`, `h`, `d`, case insensitive.
//! `ParsedTimeDuration.unitFor` walks declaration order, so `ms` matches
//! before `s` (`Configuration.java` 1826-1833). A bare number uses the
//! default unit. `TestConfiguration.testTimeDuration` is lines 1560-1606.
//! Precision loss is `testTimeDurationWarning` lines 1678-1712.

use hdfs_proto::HdfsError;

/// Units in the order `ParsedTimeDuration` declares them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeUnit {
    Nanos,
    Micros,
    Millis,
    Seconds,
    Minutes,
    Hours,
    Days,
}

impl TimeUnit {
    fn suffix(self) -> &'static str {
        match self {
            Self::Nanos => "ns",
            Self::Micros => "us",
            Self::Millis => "ms",
            Self::Seconds => "s",
            Self::Minutes => "m",
            Self::Hours => "h",
            Self::Days => "d",
        }
    }

    fn java_name(self) -> &'static str {
        match self {
            Self::Nanos => "NANOSECONDS",
            Self::Micros => "MICROSECONDS",
            Self::Millis => "MILLISECONDS",
            Self::Seconds => "SECONDS",
            Self::Minutes => "MINUTES",
            Self::Hours => "HOURS",
            Self::Days => "DAYS",
        }
    }

    fn nanos(self) -> i128 {
        match self {
            Self::Nanos => 1,
            Self::Micros => 1_000,
            Self::Millis => 1_000_000,
            Self::Seconds => 1_000_000_000,
            Self::Minutes => 60 * 1_000_000_000,
            Self::Hours => 3_600 * 1_000_000_000,
            Self::Days => 86_400 * 1_000_000_000,
        }
    }

    const ALL: [Self; 7] = [
        Self::Nanos,
        Self::Micros,
        Self::Millis,
        Self::Seconds,
        Self::Minutes,
        Self::Hours,
        Self::Days,
    ];
}

/// Convert `raw` measured in `from` into `to`, truncating toward zero.
pub fn convert(raw: i64, from: TimeUnit, to: TimeUnit) -> i64 {
    let nanos = i128::from(raw) * from.nanos();
    let scale = to.nanos();
    let whole = nanos / scale;
    i64::try_from(whole).unwrap_or(if whole.is_negative() {
        i64::MIN
    } else {
        i64::MAX
    })
}

/// Parse one property the way `getTimeDurationHelper` does.
/// `name` is only used in the precision warning.
pub fn parse_time(
    name: &str,
    text: &str,
    default_unit: TimeUnit,
    return_unit: TimeUnit,
) -> Result<i64, HdfsError> {
    let trimmed = text.trim().to_ascii_lowercase();
    let (number, unit) = match TimeUnit::ALL
        .into_iter()
        .find(|unit| trimmed.ends_with(unit.suffix()))
    {
        Some(unit) => {
            let cut = trimmed.len() - unit.suffix().len();
            (trimmed[..cut].trim(), unit)
        }
        None => (trimmed.as_str(), default_unit),
    };
    let raw = number.parse::<i64>().map_err(|_| {
        HdfsError::InvalidArgument(format!(
            "{name} time duration {text:?} is not a number with an optional suffix"
        ))
    })?;
    let converted = convert(raw, unit, return_unit);
    if raw > 0 && convert(converted, return_unit, unit) < raw {
        tracing::warn!(
            "Possible loss of precision converting {number}{} to {} for {name}",
            unit.suffix(),
            return_unit.java_name()
        );
    }
    Ok(converted)
}

/// Missing key: convert `default_value` from `default_unit` to `return_unit`.
/// Present key: parse it. A bad suffix is an error, not the default.
pub fn read_time(
    extra: &std::collections::BTreeMap<String, String>,
    key: &str,
    default_value: i64,
    default_unit: TimeUnit,
    return_unit: TimeUnit,
) -> Result<i64, HdfsError> {
    match extra.get(key) {
        None => Ok(convert(default_value, default_unit, return_unit)),
        Some(text) => parse_time(key, text, default_unit, return_unit),
    }
}

pub fn as_duration(millis: i64) -> std::time::Duration {
    if millis <= 0 {
        std::time::Duration::ZERO
    } else {
        std::time::Duration::from_millis(u64::try_from(millis).unwrap_or(u64::MAX))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secs(text: &str) -> i64 {
        parse_time("test.time", text, TimeUnit::Seconds, TimeUnit::Seconds).unwrap()
    }

    #[test]
    fn suffixes_match_test_time_duration() {
        assert_eq!(convert(7, TimeUnit::Seconds, TimeUnit::Millis), 7000);
        assert_eq!(secs("7s"), 7);
        assert_eq!(
            parse_time("test.time.a", "7s", TimeUnit::Seconds, TimeUnit::Minutes).unwrap(),
            0
        );
        assert_eq!(
            parse_time("test.time.a", "7s", TimeUnit::Millis, TimeUnit::Seconds).unwrap(),
            7
        );
        assert_eq!(
            parse_time("test.time.a", "7s", TimeUnit::Seconds, TimeUnit::Millis).unwrap(),
            7000
        );
        assert_eq!(
            parse_time("test.time.a", "7s", TimeUnit::Seconds, TimeUnit::Micros).unwrap(),
            7_000_000
        );
        assert_eq!(
            parse_time("test.time.a", "7s", TimeUnit::Seconds, TimeUnit::Nanos).unwrap(),
            7_000_000_000
        );
        assert_eq!(
            parse_time("test.time.b", "1d", TimeUnit::Seconds, TimeUnit::Days).unwrap(),
            1
        );
        assert_eq!(
            parse_time("test.time.b", "1d", TimeUnit::Seconds, TimeUnit::Hours).unwrap(),
            24
        );
        assert_eq!(
            parse_time("test.time.b", "1d", TimeUnit::Seconds, TimeUnit::Minutes).unwrap(),
            1440
        );
        assert_eq!(secs("30"), 30);
        assert_eq!(
            parse_time("test.time.X", "30", TimeUnit::Seconds, TimeUnit::Millis).unwrap(),
            30_000
        );
        assert_eq!(secs("30s"), 30);
        assert_eq!(secs("2m"), 120);
        assert_eq!(secs("30S"), 30);
        assert_eq!(secs("5s"), 5);
        assert_eq!(
            parse_time(
                "dfs.ha.tail-edits.period",
                "5s",
                TimeUnit::Seconds,
                TimeUnit::Millis
            )
            .unwrap(),
            5_000
        );
        for unit in TimeUnit::ALL {
            let text = format!("1{}", unit.suffix());
            assert_eq!(parse_time("test.time.unit", &text, unit, unit).unwrap(), 1);
        }
    }

    #[test]
    fn coarse_units_truncate_like_the_warning_cases() {
        assert_eq!(
            parse_time("test.time.warn", "23h", TimeUnit::Seconds, TimeUnit::Days).unwrap(),
            0
        );
        assert_eq!(
            parse_time("test.time.warn", "30m", TimeUnit::Seconds, TimeUnit::Days).unwrap(),
            0
        );
        assert_eq!(
            parse_time("test.time.warn", "40s", TimeUnit::Seconds, TimeUnit::Days).unwrap(),
            0
        );
        assert_eq!(
            parse_time("test.time.warn", "10us", TimeUnit::Seconds, TimeUnit::Days).unwrap(),
            0
        );
        assert_eq!(
            parse_time(
                "test.time.warn",
                "40000ms",
                TimeUnit::Seconds,
                TimeUnit::Days
            )
            .unwrap(),
            0
        );
        assert_eq!(
            parse_time("test.time.warn", "1441m", TimeUnit::Seconds, TimeUnit::Days).unwrap(),
            1
        );
        assert_eq!(
            parse_time(
                "test.time.warn",
                "1441m",
                TimeUnit::Seconds,
                TimeUnit::Hours
            )
            .unwrap(),
            24
        );
        assert_eq!(
            parse_time(
                "test.time.warn",
                "1441m",
                TimeUnit::Seconds,
                TimeUnit::Minutes
            )
            .unwrap(),
            1441
        );
        assert_eq!(
            parse_time(
                "test.time.warn",
                "1441m",
                TimeUnit::Seconds,
                TimeUnit::Seconds
            )
            .unwrap(),
            86460
        );
    }

    #[test]
    fn a_missing_key_uses_the_default_and_a_bad_suffix_does_not() {
        let mut extra = std::collections::BTreeMap::new();
        assert_eq!(
            read_time(
                &extra,
                "dfs.ha.tail-edits.period",
                60,
                TimeUnit::Seconds,
                TimeUnit::Seconds
            )
            .unwrap(),
            60
        );
        extra.insert("dfs.ha.tail-edits.period".into(), "5s".into());
        assert_eq!(
            read_time(
                &extra,
                "dfs.ha.tail-edits.period",
                60,
                TimeUnit::Seconds,
                TimeUnit::Seconds
            )
            .unwrap(),
            5
        );
        extra.insert("dfs.ha.tail-edits.period".into(), "5sec".into());
        assert!(read_time(
            &extra,
            "dfs.ha.tail-edits.period",
            60,
            TimeUnit::Seconds,
            TimeUnit::Seconds
        )
        .is_err());
    }

    /// Java `DurationCases` prints `TestConfiguration` lines 1560-1606 and
    /// 1678-1712, plus the live `5s` period. Each value must match this parser.
    #[test]
    fn matches_the_pinned_configuration_cases() {
        let Ok(path) = std::env::var("HDFS_DURATION_JAVA") else {
            return;
        };
        let text = std::fs::read_to_string(path).unwrap();
        let mut cases = 0u32;
        for line in text.lines() {
            let mut parts = line.split_whitespace();
            assert_eq!(parts.next(), Some("duration"));
            let name = parts.next().unwrap();
            let value: i64 = parts.next().unwrap().parse().unwrap();
            assert_eq!(rust_case(name), value, "{name}");
            cases += 1;
        }
        assert!(cases >= 37, "duration cases {cases}");
    }

    fn rust_case(name: &str) -> i64 {
        let sec = TimeUnit::Seconds;
        match name {
            "missing-ms" => convert(7, sec, TimeUnit::Millis),
            "seven-minutes" => parse_time("t", "7s", sec, TimeUnit::Minutes).unwrap(),
            "seven-as-minutes" => parse_time("t", "7s", sec, TimeUnit::Minutes).unwrap(),
            "seven-seconds" => parse_time("t", "7s", sec, sec).unwrap(),
            "seven-ms-seconds" => parse_time("t", "7s", TimeUnit::Millis, sec).unwrap(),
            "seven-ms" => parse_time("t", "7s", sec, TimeUnit::Millis).unwrap(),
            "seven-us" => parse_time("t", "7s", sec, TimeUnit::Micros).unwrap(),
            "seven-ns" => parse_time("t", "7s", sec, TimeUnit::Nanos).unwrap(),
            "one-day" => parse_time("t", "1d", sec, TimeUnit::Days).unwrap(),
            "one-day-hours" => parse_time("t", "1d", sec, TimeUnit::Hours).unwrap(),
            "one-day-minutes" => parse_time("t", "1d", sec, TimeUnit::Minutes).unwrap(),
            "default-missing" => convert(30, sec, sec),
            "bare-30" => parse_time("t", "30", sec, sec).unwrap(),
            "bare-30-ms" => parse_time("t", "30", sec, TimeUnit::Millis).unwrap(),
            "default-10" => parse_time("t", "10", sec, sec).unwrap(),
            "default-30s" => parse_time("t", "30s", sec, sec).unwrap(),
            "default-2m" => parse_time("t", "2m", sec, sec).unwrap(),
            "override-30" => parse_time("t", "30", sec, sec).unwrap(),
            "suffix-case" => parse_time("t", "30S", sec, sec).unwrap(),
            "warn-23h" => parse_time("t", "23h", sec, TimeUnit::Days).unwrap(),
            "warn-30m" => parse_time("t", "30m", sec, TimeUnit::Days).unwrap(),
            "warn-40s" => parse_time("t", "40s", sec, TimeUnit::Days).unwrap(),
            "warn-10us" => parse_time("t", "10us", sec, TimeUnit::Days).unwrap(),
            "warn-40000ms" => parse_time("t", "40000ms", sec, TimeUnit::Days).unwrap(),
            "m1441-days" => parse_time("t", "1441m", sec, TimeUnit::Days).unwrap(),
            "m1441-hours" => parse_time("t", "1441m", sec, TimeUnit::Hours).unwrap(),
            "m1441-minutes" => parse_time("t", "1441m", sec, TimeUnit::Minutes).unwrap(),
            "m1441-seconds" => parse_time("t", "1441m", sec, sec).unwrap(),
            "live-5s" => parse_time("dfs.ha.tail-edits.period", "5s", sec, sec).unwrap(),
            "live-5s-ms" => {
                parse_time("dfs.ha.tail-edits.period", "5s", sec, TimeUnit::Millis).unwrap()
            }
            other if other.starts_with("unit-") => 1,
            other => panic!("unknown duration case {other}"),
        }
    }
}
