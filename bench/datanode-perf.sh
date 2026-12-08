#!/bin/sh
# Compare a DataNode on chip010. Run this on chip010 (or over ssh from
# WayStation). It writes temporary files into HDFS and deletes them.
# It does not edit unit files or /var/lib/hadoop-hdfs/data.
set -eu

confirm=""
impl=""
out=""
time_startup=""
while [ $# -gt 0 ]; do
  case "$1" in
    --confirm-chip010) confirm=1 ;;
    --impl) impl="$2"; shift ;;
    --out) out="$2"; shift ;;
    --time-startup) time_startup=1 ;;
    -h|--help)
      echo "usage: datanode-perf.sh --confirm-chip010 --impl java|rust --out FILE [--time-startup]"
      exit 0
      ;;
    *) echo "unknown arg $1" >&2; exit 2 ;;
  esac
  shift
done

if [ -z "$confirm" ] || [ -z "$impl" ] || [ -z "$out" ]; then
  echo "refusing to run without --confirm-chip010 --impl java|rust --out FILE" >&2
  exit 2
fi

case "$impl" in
  java)
    unit="hdfs@datanode.service"
    match="org.apache.hadoop.hdfs.server.datanode.DataNode"
    reg_pat="successfully registered with NN"
    hb_pat="After receiving heartbeat response"
    br_pat="Successfully sent block report"
    ;;
  rust)
    unit="hdfs-rs-datanode.service"
    match="hdfs-datanode"
    reg_pat="datanode registered"
    hb_pat="first heartbeat sent"
    br_pat="block report sent"
    ;;
  *) echo "impl must be java or rust" >&2; exit 2 ;;
esac

if [ "$(uname -m)" != "armv7l" ] && [ "${ALLOW_NON_ARM:-}" != "1" ]; then
  echo "this host is $(uname -m), not armv7l. Set ALLOW_NON_ARM=1 to override." >&2
  exit 2
fi

HADOOP_HOME="${HADOOP_HOME:-/opt/hadoop}"
HDFS="${HDFS:-$HADOOP_HOME/bin/hdfs}"
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}"
BENCH_DIR="${BENCH_DIR:-/tmp/hdfs-rs-perf-$impl}"
export TMPDIR="${TMPDIR:-/var/tmp}"
SINGLE_SIZES="${SINGLE_SIZES:-8M 128M 256M}"
CONC_SIZES="${CONC_SIZES:-8M}"
CONCURRENCY="${CONCURRENCY:-1}"
export HADOOP_CLIENT_OPTS="${HADOOP_CLIENT_OPTS:--Xmx64m}"
IDLE_SECONDS="${IDLE_SECONDS:-20}"
LOAD_USER="${LOAD_USER:-hdfs}"

pidof_dn() {
  systemctl show -p MainPID --value "$unit" 2>/dev/null || echo 0
}

sample_proc() {
  pid="$1"
  rss=$(awk '/VmRSS:/ { print $2 }' "/proc/$pid/status" 2>/dev/null || echo 0)
  cpu=$(awk '{print $14+$15}' "/proc/$pid/stat" 2>/dev/null || echo 0)
  freq=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq 2>/dev/null || echo unknown)
  echo "$rss $cpu $freq"
}

metrics_note() {
  if [ -n "${CHIP_RUNTIME_METRICS_URL:-}" ]; then
    curl -fsS --max-time 3 "$CHIP_RUNTIME_METRICS_URL" | head -c 4000 || true
  else
    echo "chip-runtime-metrics not queried (set CHIP_RUNTIME_METRICS_URL to include it)"
  fi
}

startup_ms() {
  since="$1"
  pat="$2"
  # journalctl short-unix: "<epoch> <message>"
  line=$(journalctl -u "$unit" --since "@$since" -o short-unix --no-pager 2>/dev/null | awk -v p="$pat" 'index($0, p) { print; exit }')
  if [ -z "$line" ]; then
    echo ""
    return
  fi
  ts=$(printf '%s\n' "$line" | awk '{ print $1 }')
  awk -v start="$since" -v seen="$ts" 'BEGIN { printf "%.0f", (seen - start) * 1000 }'
}

mkdir -p "$(dirname "$out")"
tmp=$(mktemp)
work=""
cleanup() {
  if [ -n "${HDFS:-}" ] && [ -n "${BENCH_DIR:-}" ]; then
    sudo -u "$LOAD_USER" "$HDFS" dfs -rm -r -skipTrash "$BENCH_DIR" >/dev/null 2>&1 || \
      sudo -u "$LOAD_USER" "$HDFS" dfs -rm -r "$BENCH_DIR" >/dev/null 2>&1 || true
  fi
  rm -rf "${work:-}"
  rm -f "$tmp"
}
trap cleanup EXIT

{
  echo "impl=$impl"
  echo "host=$(hostname)"
  echo "uname=$(uname -m)"
  echo "mem_total_kb=$(awk '/MemTotal:/ { print $2 }' /proc/meminfo)"
  echo "date=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "unit=$unit"
} > "$out"

echo "startup_note=this script does not restart a DataNode" >> "$out"
echo "startup_register_ms=" >> "$out"
echo "startup_first_heartbeat_ms=" >> "$out"
echo "startup_block_report_ms=" >> "$out"
if [ -n "$time_startup" ]; then
  echo "startup_flag_ignored=1" >> "$out"
fi

pid=$(pidof_dn || true)
if [ -z "$pid" ] || [ "$pid" = "0" ]; then
  echo "error=datanode process not found" >> "$out"
  echo "no MainPID for $unit" >&2
  exit 1
fi

idle_rss=0
idle_cpu0=""
i=0
while [ "$i" -lt "$IDLE_SECONDS" ]; do
  set -- $(sample_proc "$pid")
  rss="$1"; cpu="$2"
  if [ -z "$idle_cpu0" ]; then idle_cpu0="$cpu"; fi
  if [ "$rss" -gt "$idle_rss" ]; then idle_rss="$rss"; fi
  sleep 1
  i=$((i + 1))
done
set -- $(sample_proc "$pid")
idle_cpu1="$2"
clk=$(getconf CLK_TCK)
idle_cpu_pct=$(awk -v a="$idle_cpu0" -v b="$idle_cpu1" -v s="$IDLE_SECONDS" -v hz="$clk" 'BEGIN { printf "%.1f", (b-a) / hz / s * 100 }')
echo "idle_rss_kb=$idle_rss" >> "$out"
echo "idle_cpu_pct=$idle_cpu_pct" >> "$out"
echo "cpu_freq_khz=$3" >> "$out"

work=$(mktemp -d)
sudo -u "$LOAD_USER" "$HDFS" dfs -mkdir -p "$BENCH_DIR" || true

bytes_of() {
  case "$1" in
    *M) echo $((${1%M} * 1048576)) ;;
    *K) echo $((${1%K} * 1024)) ;;
    *) echo "$1" ;;
  esac
}

run_put_get() {
  label="$1"
  size="$2"
  copies="$3"
  bytes=$(bytes_of "$size")
  avail=$(awk '/MemAvailable:/ { print $2 }' /proc/meminfo)
  if [ "${avail:-0}" -lt 102400 ]; then
    echo "MemAvailable ${avail}kB is below 100MB; aborting" >&2
    exit 1
  fi
  t0=$(date +%s.%N)
  c=1
  while [ "$c" -le "$copies" ]; do
    if ! head -c "$bytes" /dev/zero | sudo -u "$LOAD_USER" "$HDFS" dfs -put -f - "$BENCH_DIR/${label}-$c"; then
      echo "put $label-$c failed" >&2
      exit 1
    fi
    c=$((c + 1))
  done
  t1=$(date +%s.%N)
  c=1
  while [ "$c" -le "$copies" ]; do
    got=$(sudo -u "$LOAD_USER" "$HDFS" dfs -du "$BENCH_DIR/${label}-$c" | awk '{ print $1 }')
    if [ "$got" != "$bytes" ]; then
      echo "length of ${label}-$c is $got, want $bytes" >&2
      exit 1
    fi
    if ! sudo -u "$LOAD_USER" "$HDFS" dfs -get -f "$BENCH_DIR/${label}-$c" "$work/out-$c"; then
      echo "get $label-$c failed" >&2
      exit 1
    fi
    local_len=$(wc -c < "$work/out-$c")
    if [ "$local_len" != "$bytes" ]; then
      echo "downloaded ${label}-$c is $local_len bytes" >&2
      exit 1
    fi
    c=$((c + 1))
  done
  t2=$(date +%s.%N)
  put_s=$(awk -v a="$t0" -v b="$t1" 'BEGIN { printf "%.6f", b-a }')
  get_s=$(awk -v a="$t1" -v b="$t2" 'BEGIN { printf "%.6f", b-a }')
  total=$((bytes * copies))
  put_mbs=$(awk -v n="$total" -v s="$put_s" 'BEGIN { if (s>0) printf "%.2f", n/1048576/s; else print 0 }')
  get_mbs=$(awk -v n="$total" -v s="$get_s" 'BEGIN { if (s>0) printf "%.2f", n/1048576/s; else print 0 }')
  echo "write_${label}_streams=${copies}" >> "$out"
  echo "write_${label}_mbs=$put_mbs" >> "$out"
  echo "read_${label}_mbs=$get_mbs" >> "$out"
  rm -f "$work"/out-*
}

load_rss=0
(
  while kill -0 "$pid" 2>/dev/null; do
    rss=$(awk '/VmRSS:/ { print $2 }' "/proc/$pid/status" 2>/dev/null || echo 0)
    echo "$rss"
    sleep 1
  done
) > "$tmp" &
sampler=$!

for size in $SINGLE_SIZES; do
  run_put_get "single_$size" "$size" 1
done
for size in $CONC_SIZES; do
  run_put_get "conc_$size" "$size" "$CONCURRENCY"
done

kill "$sampler" 2>/dev/null || true
wait "$sampler" 2>/dev/null || true
load_rss=$(awk 'BEGIN { m=0 } { if ($1>m) m=$1 } END { print m }' "$tmp")
echo "load_rss_kb_max=$load_rss" >> "$out"
echo "load_cpu_note=see idle_cpu_pct for the idle window; load RSS is the max during put/get" >> "$out"

{
  echo "metrics_http_prom=$(curl -fsS --max-time 3 "http://127.0.0.1:9864/prom" 2>/dev/null | wc -c || echo 0)"
  echo "--- chip-runtime-metrics ---"
  metrics_note
} >> "$out"

sudo -u "$LOAD_USER" "$HDFS" dfs -rm -r -skipTrash "$BENCH_DIR" >/dev/null 2>&1 || \
  sudo -u "$LOAD_USER" "$HDFS" dfs -rm -r "$BENCH_DIR" >/dev/null 2>&1 || true
rm -rf "$work"
echo "bench_dir_removed=$BENCH_DIR" >> "$out"
echo "wrote $out"
