#!/usr/bin/env bash
# Measures what the agent costs. Three disks in turn: the machine's own disk (native), a
# ublk disk served by the agent without its journal (plain), and one served with it
# (journal). On each: fio on the raw disk, then PostgreSQL under pgbench on ext4. With
# the journal, its growth and the agent's CPU time are measured too. The order of the
# three changes from one round to the next, so that a slow spell of the machine does
# not land on one of them only.
#
# Runs on Linux with ublk_drv loaded, fio, PostgreSQL 16 and the agent built, as a user
# allowed to sudo. Usage: bench.sh [seconds of pgbench] [rounds]
# The raw results go to $WORK/results.tsv; a summary is printed at the end. CONFIGS
# picks some of the disks only, as in CONFIGS=journal bench.sh 60 2.
set -euo pipefail

DURATION=${1:-60}
ROUNDS=${2:-3}
FIO_TIME=${FIO_TIME:-20}
BIN=${BIN:-$HOME/agent-src/target/release}
WORK=${WORK:-$HOME/bench}
# PostgreSQL's data on the native disk: outside the home directory, which the postgres
# user cannot read.
NATIVE=/var/lib/backreel-bench
PG=/usr/lib/postgresql/16/bin
PORT=5436

stop_agent() {
  if [ -n "${AGENT_PID:-}" ]; then
    sudo kill -TERM "$AGENT_PID" 2>/dev/null || true
    for _ in $(seq 100); do sudo kill -0 "$AGENT_PID" 2>/dev/null || break; sleep 0.1; done
    AGENT_PID=
  fi
}

cleanup() {
  sudo pg_dropcluster --stop 16 bench 2>/dev/null || true
  mountpoint -q /mnt/bench && sudo umount /mnt/bench
  stop_agent
  sudo rm -rf "$NATIVE" "${LOGS:-/nonexistent}"
}
trap cleanup EXIT

# Serves $WORK/disk.img with the agent and the extra arguments given. Sets DEV and
# AGENT_PID.
start_agent() {
  sudo setsid "$BIN/backreel-agent" --backing "$WORK/disk.img" --journal-dir "$WORK/journal" \
    --snapshot-every 0 "$@" </dev/null >"$WORK/agent.log" 2>&1 &
  disown
  for _ in $(seq 100); do grep -q 'dev id' "$WORK/agent.log" && break; sleep 0.1; done
  grep -q 'dev id' "$WORK/agent.log" || { echo "the agent did not start:"; cat "$WORK/agent.log"; exit 1; }
  AGENT_PID=$(pgrep -nf "^$BIN/backreel-agent --backing $WORK/disk.img")
  DEV=/dev/ublkb$(grep -o 'dev id [0-9]*' "$WORK/agent.log" | head -1 | awk '{print $3}')
}

# One fio job on a file or a disk, at most 1 GiB or FIO_TIME seconds. Prints IOPS,
# MiB/s, write latency p50 and p99, and fdatasync latency p50 and p99, in µs (0 when
# the job syncs nothing).
fio_job() {
  local target=$1
  shift
  sudo fio --name=job --filename="$target" --size=1G --io_size=1G --direct=1 --ioengine=libaio \
    --runtime="$FIO_TIME" --output-format=json "$@" >"$WORK/fio.json"
  python3 - "$WORK/fio.json" <<'EOF'
import json, sys
job = json.load(open(sys.argv[1]))["jobs"][0]
w, s = job["write"], job.get("sync", {}).get("lat_ns", {}).get("percentile", {})
p = w["clat_ns"]["percentile"]
us = lambda d, k: d.get(k, 0) / 1000
print(f'{w["iops"]:.0f} {w["bw"] / 1024:.1f} {us(p, "50.000000"):.0f} {us(p, "99.000000"):.0f} '
      f'{us(s, "50.000000"):.0f} {us(s, "99.000000"):.0f}')
EOF
}

# The size of the journal, all its segments.
journal_bytes() {
  sudo find "$WORK/journal" -name 'seg-*' -printf '%s\n' | awk '{n += $1} END {print n + 0}'
}

# The agent's CPU time so far, in seconds.
cpu() {
  awk -v hz="$(getconf CLK_TCK)" '{print ($14 + $15) / hz}' "/proc/$AGENT_PID/stat"
}

mkdir -p "$WORK"
echo -e "round\tconfig\tcommit_iops\tcommit_write_p50\tcommit_write_p99\tcommit_sync_p50\tcommit_sync_p99\trandwrite_iops\tseqwrite_mibs\ttps\tlat_p50_ms\tlat_p99_ms\ttransactions\tjournal_bytes\tdevice_bytes\tagent_cpu_s" \
  >"$WORK/results.tsv"
read -r -a CONFIGS <<<"${CONFIGS:-native plain journal}"
N=${#CONFIGS[@]}
for round in $(seq "$ROUNDS"); do
  for k in $(seq 0 $((N - 1))); do
    config=${CONFIGS[$(((k + round - 1) % N))]}
    echo "round $round: $config"
    sudo rm -rf "$WORK/journal" "$WORK/disk.img" "$NATIVE"
    sync && echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null
    case $config in
      native)
        sudo install -d -o postgres -g postgres "$NATIVE"
        TARGET=$NATIVE/fio.img MOUNT=$NATIVE
        ;;
      plain | journal)
        fallocate -l 4G "$WORK/disk.img"
        if [ "$config" = plain ]; then start_agent --no-journal; else start_agent; fi
        TARGET=$DEV MOUNT=/mnt/bench
        ;;
    esac

    # A database commit: a 4 KiB write, then fdatasync, one at a time.
    read -r COMMIT_IOPS _ CW50 CW99 CS50 CS99 < <(fio_job "$TARGET" --rw=randwrite --bs=4k --iodepth=1 --fdatasync=1)
    read -r RAND_IOPS _ _ _ _ _ < <(fio_job "$TARGET" --rw=randwrite --bs=4k --iodepth=32)
    read -r _ SEQ_MIBS _ _ _ _ < <(fio_job "$TARGET" --rw=write --bs=1M --iodepth=8)
    sudo rm -f "$NATIVE/fio.img"

    if [ "$config" != native ]; then
      sudo mkfs.ext4 -q -F "$DEV"
      sudo mkdir -p /mnt/bench
      sudo mount "$DEV" /mnt/bench
      sudo install -d -o postgres -g postgres /mnt/bench/pg
    else
      sudo install -d -o postgres -g postgres "$NATIVE/pg"
    fi
    sudo pg_createcluster 16 bench -d "$MOUNT/pg/data" -p $PORT --start -- --data-checksums >/dev/null
    sudo -u postgres "$PG/pgbench" -i -q -s 10 -p $PORT postgres >/dev/null 2>&1
    sudo -u postgres psql -p $PORT -qc checkpoint
    LOGS=$(mktemp -d /tmp/bench-XXXXXX)
    chmod 777 "$LOGS"

    JOURNAL_0=0 DEVICE_0=0 CPU_0=0
    if [ "$config" != native ]; then
      DEVICE_0=$(awk '{print $7 * 512}' "/sys/block/${DEV#/dev/}/stat")
      CPU_0=$(cpu)
      [ "$config" = journal ] && JOURNAL_0=$(journal_bytes)
    fi
    sudo -u postgres "$PG/pgbench" -c 4 -j 2 -T "$DURATION" -l --log-prefix="$LOGS/tx" -p $PORT postgres \
      >"$WORK/pgbench-$round-$config.log" 2>&1
    JOURNAL=0 DEVICE=0 CPU=0
    if [ "$config" != native ]; then
      DEVICE=$(($(awk '{print $7 * 512}' "/sys/block/${DEV#/dev/}/stat") - DEVICE_0))
      CPU=$(python3 -c "print(round($(cpu) - $CPU_0, 2))")
      [ "$config" = journal ] && JOURNAL=$(($(journal_bytes) - JOURNAL_0))
    fi
    TPS=$(grep -oP '^tps = \K[0-9.]+' "$WORK/pgbench-$round-$config.log")
    TX=$(grep -oP 'actually processed: \K[0-9]+' "$WORK/pgbench-$round-$config.log")
    # The third column of pgbench's transaction log is the latency, in µs.
    read -r LAT50 LAT99 < <(cat "$LOGS"/tx* | python3 -c "
import sys
v = sorted(int(l.split()[2]) for l in sys.stdin)
print(f'{v[len(v) // 2] / 1000:.2f} {v[int(len(v) * .99)] / 1000:.2f}')")

    sudo pg_dropcluster --stop 16 bench
    sudo rm -rf "$LOGS"
    LOGS=
    mountpoint -q /mnt/bench && sudo umount /mnt/bench
    stop_agent
    echo -e "$round\t$config\t$COMMIT_IOPS\t$CW50\t$CW99\t$CS50\t$CS99\t$RAND_IOPS\t$SEQ_MIBS\t$TPS\t$LAT50\t$LAT99\t$TX\t$JOURNAL\t$DEVICE\t$CPU" \
      | tee -a "$WORK/results.tsv"
  done
done

python3 - "$WORK/results.tsv" "$DURATION" <<'EOF'
import csv, statistics, sys
rows = list(csv.DictReader(open(sys.argv[1]), delimiter="\t"))
duration = float(sys.argv[2])
configs = [c for c in ("native", "plain", "journal") if any(r["config"] == c for r in rows)]
med = lambda config, k: statistics.median(float(r[k]) for r in rows if r["config"] == config)
span = lambda config, k: [float(r[k]) for r in rows if r["config"] == config]
print("\nmedian over the rounds (min-max): " + ", ".join(configs))
for k, label in [("commit_iops", "commits/s (4 KiB + fdatasync)"), ("commit_sync_p50", "fdatasync p50 µs"),
                 ("commit_sync_p99", "fdatasync p99 µs"), ("commit_write_p50", "commit write p50 µs"),
                 ("randwrite_iops", "random 4 KiB writes/s"), ("seqwrite_mibs", "sequential MiB/s"),
                 ("tps", "pgbench tps"), ("lat_p50_ms", "pgbench p50 ms"), ("lat_p99_ms", "pgbench p99 ms")]:
    cells = [f"{med(c, k):,.1f} ({min(span(c, k)):,.1f}-{max(span(c, k)):,.1f})" for c in configs]
    print(f"{label:32} " + "  ".join(f"{x:28}" for x in cells))
j = [r for r in rows if r["config"] == "journal"]
if not j:
    sys.exit()
per_tx = statistics.median(float(r["journal_bytes"]) / float(r["transactions"]) for r in j)
rate = statistics.median(float(r["journal_bytes"]) / duration for r in j)
ratio = statistics.median(float(r["journal_bytes"]) / float(r["device_bytes"]) for r in j)
cores = {c: statistics.median(float(r["agent_cpu_s"]) / duration for r in rows if r["config"] == c) for c in ("plain", "journal") if c in configs}
print(f"\njournal: {per_tx / 1024:.1f} KiB per transaction, {rate / 2**20:.1f} MiB/s = {rate * 3600 / 2**30:.1f} GiB/h "
      f"at {med('journal', 'tps'):.0f} tps; {ratio:.3f} journal bytes per byte written to the disk")
print("agent CPU: " + ", ".join(f"{v:.2f} core ({c})" for c, v in cores.items()))
EOF
