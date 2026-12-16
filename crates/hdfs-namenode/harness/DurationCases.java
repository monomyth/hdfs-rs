package org.apache.hadoop.conf;

import java.util.concurrent.TimeUnit;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * The numbers {@code TestConfiguration.testTimeDuration} and
 * {@code testTimeDurationWarning} print at pin dbcc7cd, plus the live
 * {@code 5s} tail period. Rust reads the same strings.
 */
public final class DurationCases {
    private DurationCases() {}

    public static void main(String[] args) {
        Configuration conf = new Configuration(false);
        line("missing-ms", conf.getTimeDuration("test.time.a", 7L, SECONDS, MILLISECONDS));
        conf.setTimeDuration("test.time.a", 7L, SECONDS);
        line("seven-minutes", conf.getTimeDuration("test.time.a", 30, MINUTES));
        line("seven-as-minutes", conf.getTimeDuration("test.time.a", 30, SECONDS, MINUTES));
        line("seven-seconds", conf.getTimeDuration("test.time.a", 30, SECONDS));
        line("seven-ms-seconds", conf.getTimeDuration("test.time.a", 30, MILLISECONDS, SECONDS));
        line("seven-ms", conf.getTimeDuration("test.time.a", 30, MILLISECONDS));
        line("seven-us", conf.getTimeDuration("test.time.a", 30, MICROSECONDS));
        line("seven-ns", conf.getTimeDuration("test.time.a", 30, NANOSECONDS));
        conf.setTimeDuration("test.time.b", 1, DAYS);
        line("one-day", conf.getTimeDuration("test.time.b", 1, DAYS));
        line("one-day-hours", conf.getTimeDuration("test.time.b", 1, HOURS));
        line("one-day-minutes", conf.getTimeDuration("test.time.b", 1, MINUTES));
        line("default-missing", conf.getTimeDuration("test.time.X", 30, SECONDS));
        conf.set("test.time.X", "30");
        line("bare-30", conf.getTimeDuration("test.time.X", 40, SECONDS));
        line("bare-30-ms", conf.getTimeDuration("test.time.X", 40, SECONDS, MILLISECONDS));
        line("default-10", conf.getTimeDuration("test.time.c", "10", SECONDS));
        line("default-30s", conf.getTimeDuration("test.time.c", "30s", SECONDS));
        line("default-2m", conf.getTimeDuration("test.time.c", "2m", SECONDS));
        conf.set("test.time.c", "30");
        line("override-30", conf.getTimeDuration("test.time.c", "40s", SECONDS));
        conf.set("test.time.d", "30S");
        line("suffix-case", conf.getTimeDuration("test.time.d", 40, SECONDS));
        for (Configuration.ParsedTimeDuration unit : Configuration.ParsedTimeDuration.values()) {
            conf.setTimeDuration("test.time.unit", 1, unit.unit());
            line("unit-" + unit.suffix(), conf.getTimeDuration("test.time.unit", 2, unit.unit()));
        }
        String[] truncated = {"23h", "30m", "40s", "10us", "40000ms"};
        for (String text : truncated) {
            conf.set("test.time.warn", text);
            line("warn-" + text, conf.getTimeDuration("test.time.warn", 1, DAYS));
        }
        conf.setTimeDuration("test.time.warn", 1441, MINUTES);
        line("m1441-days", conf.getTimeDuration("test.time.warn", 0, DAYS));
        line("m1441-hours", conf.getTimeDuration("test.time.warn", 0, HOURS));
        line("m1441-minutes", conf.getTimeDuration("test.time.warn", 0, MINUTES));
        line("m1441-seconds", conf.getTimeDuration("test.time.warn", 0, SECONDS));
        conf.set("dfs.ha.tail-edits.period", "5s");
        line("live-5s", conf.getTimeDuration("dfs.ha.tail-edits.period", 60, SECONDS));
        line("live-5s-ms", conf.getTimeDuration("dfs.ha.tail-edits.period", 60, SECONDS, MILLISECONDS));
    }

    private static void line(String name, long value) {
        System.out.println("duration " + name + " " + value);
    }
}
