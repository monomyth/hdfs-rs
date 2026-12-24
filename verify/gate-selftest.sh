#!/usr/bin/env bash
# Plant one failing count per gate and require a nonzero exit.
# Nothing here is committed. run-gates.sh --all runs this.
set -u
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
CHECK="$ROOT/verify/gate-check.py"
GATES="$ROOT/GATES.md"
fail=0

expect_fail() {
  local name="$1"
  shift
  if python3 "$CHECK" "$@" >/tmp/gate-selftest-out 2>&1; then
    echo "selftest $name FAIL planted command exited 0"
    fail=1
  else
    echo "selftest $name PASS"
  fi
}

for token in \
  "fmt files 71" \
  "clippy crates 7" \
  "build packages 7" \
  "unit tests 200" \
  "cross targets 4" \
  "portcheck methods 199" \
  "portcheck mutations 31" \
  "java images 36" \
  "rust images 42" \
  "kill-at-2 images 7" \
  "kill-at-5 images 13" \
  "kill-at-8 images 19" \
  "differential checks 7" \
  "differential bytes 104857600" \
  "qjm tests 32" \
  "namespace fields 282" \
  "datanode lines 156" \
  "random steps 4320" \
  "coverage advance-before 20" \
  "coverage advance-inside 20" \
  "coverage advance-past 20" \
  "coverage fatal 20" \
  "client lines 20" \
  "client steps 1027" \
  "client coverage create 20" \
  "client coverage complete-early 20" \
  "client coverage client-death 20" \
  "client coverage soft-before 20" \
  "client coverage soft-inside 20" \
  "client coverage soft-past 20" \
  "client coverage hard-before 20" \
  "client coverage hard-inside 20" \
  "client coverage hard-past 20" \
  "client coverage second-writer 20" \
  "ha steps 860" \
  "ha coverage to-active 20" \
  "ha coverage to-standby 20" \
  "ha coverage to-observer 20" \
  "ha coverage fence 20" \
  "ha coverage tail 20" \
  "ha coverage checkpoint 20" \
  "ha coverage jmx 20" \
  "ha coverage monitorHealth 20" \
  "ha coverage getServiceStatus 20" \
  "ha coverage safemode 20" \
  "ha coverage safemode-active 20" \
  "ha coverage lease-open 20" \
  "ha coverage lease-clock 20" \
  "ha coverage observer-write 20" \
  "ha coverage superuser-owner 20" \
  "ha coverage superuser-member 20" \
  "ha coverage superuser-plain 20" \
  "ha coverage superuser-missing 20" \
  "ha coverage lease-failover 20" \
  "ha coverage lease-observer 20" \
  "ha coverage volume-short 20" \
  "ha coverage volume-recover 20" \
  "long steps 420" \
  "long coverage delete 20" \
  "long coverage failover 20" \
  "long coverage mkdir 20" \
  "long coverage quota-mkdir 20" \
  "long coverage quota-set 20" \
  "long coverage replay 20" \
  "long coverage repl-safemode 20" \
  "long coverage services-down 20" \
  "long coverage services-up 20" \
  "long coverage tail 20" \
  "long coverage to-active 20" \
  "long coverage to-standby 20" \
  "standby steps 140" \
  "standby coverage checkpoint 20" \
  "standby coverage delete 20" \
  "standby coverage in-progress 20" \
  "standby coverage mkdir 20" \
  "standby coverage roll 20" \
  "standby coverage tail 20" \
  "duration cases 37" \
  "merge steps 120" \
  "merge coverage epoch 20" \
  "merge coverage health 20" \
  "merge coverage status 20" \
  "merge coverage to-active 20" \
  "merge coverage to-standby 20" \
  "merge coverage zkfc 20" \
  "proc steps 340" \
  "proc coverage register 20" \
  "promo steps 20" \
  "promo coverage write 20" \
  "promo coverage catchup 20" \
  "promo coverage stale 20" \
  "promo coverage lease 20" \
  "promo coverage recover 20" \
  "live steps 100" \
  "live coverage standby-report 20" \
  "live coverage standby-dead 20" \
  "live coverage stale-marked 20" \
  "live coverage stale-cleared 20" \
  "live coverage dead-stale 20" \
  "last-line-of-each-pause;strace-follows-threads;rust-fsyncs-directories"
do
  if ! grep -q -F "$token" "$GATES"; then
    echo "selftest gates-md FAIL missing $token"
    fail=1
  fi
done

expect_fail fmt fmt --files 0
expect_fail clippy clippy --crates 0
expect_fail build build --packages 0
expect_fail unit unit --tests 0 --full
expect_fail cross cross --targets 3
expect_fail portcheck portcheck --methods 0 --mutations 0

zero="$(mktemp)"
unequal="$(mktemp)"
good="$(mktemp)"
kills='
java kill9-at-2 images 7
java kill9-at-5 images 13
java kill9-at-8 images 19
rust kill9-at-2 images 7
rust kill9-at-5 images 13
rust kill9-at-8 images 19'
printf 'java images 36\nrust images 0\n%s\n' "$kills" >"$zero"
printf 'java images 36\nrust images 44\n%s\n' "$kills" >"$unequal"
printf 'java images 36\nrust images 42\n%s\nstop-count-diff reason=last-line-of-each-pause;strace-follows-threads;rust-fsyncs-directories\n' "$kills" >"$good"
crash_bad=0
for line in \
  'mkdirat(9, "current", 0700) = 0' \
  '[pid 157] mkdirat(9, "current", 0700) = 0' \
  '[pid   157] mkdirat(9, "current", 0700) = 0' \
  '157 mkdirat(9, "current", 0700) = 0' \
  '157   mkdirat(9, "current", 0700) = 0'
do
  if ! python3 "$CHECK" classify --line "$line" >/tmp/gate-selftest-out 2>&1; then
    echo "selftest crash-images FAIL parser missed: $line"
    crash_bad=1
  fi
done
if python3 "$CHECK" crash --report "$zero" >/tmp/gate-selftest-out 2>&1; then
  echo "selftest crash-images FAIL zero rust images was accepted"
  crash_bad=1
fi
if python3 "$CHECK" crash --report "$unequal" >/tmp/gate-selftest-out 2>&1; then
  echo "selftest crash-images FAIL unequal stops without a reason were accepted"
  crash_bad=1
fi
if ! python3 "$CHECK" crash --report "$good" >/tmp/gate-selftest-out 2>&1; then
  echo "selftest crash-images FAIL a report at the floor was rejected"
  crash_bad=1
fi
if [[ "$crash_bad" == "0" ]]; then
  echo "selftest crash-images PASS"
else
  fail=1
fi
rm -f "$zero" "$unequal" "$good"

expect_fail differential differential --checks 7 --bytes 0 --epoch-absent 0
expect_fail qjm qjm --mode armed --tests 31 --failed 0 --status 0
expect_fail namespace namespace --fields 0
expect_fail datanode datanode --lines 0 --steps 0
expect_fail datanode-steps datanode --lines 156 --steps 0
expect_fail datanode-coverage datanode --lines 156 --steps 4320
expect_fail client client --lines 0
expect_fail client-steps client --lines 20 --steps 0
expect_fail client-coverage client --lines 20 --steps 1027
expect_fail ha ha --steps 0
expect_fail ha-coverage ha --steps 860
expect_fail long long --steps 0
expect_fail long-coverage long --steps 420
expect_fail standby standby --steps 0
expect_fail standby-coverage standby --steps 140
expect_fail duration duration --tests 0
expect_fail merge merge --steps 0
expect_fail merge-coverage merge --steps 120
expect_fail process process --steps 0
expect_fail process-coverage process --steps 340
expect_fail promotion promotion --steps 0
expect_fail promotion-coverage promotion --steps 20
expect_fail liveness liveness --steps 0
expect_fail liveness-coverage liveness --steps 100
expect_fail parity parity --checks 0
expect_fail ui ui --checks 0

exit "$fail"
