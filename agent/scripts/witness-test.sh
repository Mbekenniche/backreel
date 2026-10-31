#!/usr/bin/env bash
# Witness test of the block journal. PostgreSQL runs on a journaled ublk disk under a
# pgbench load, while a witness client inserts a stamped row about every 100 ms and
# writes each one down once its commit has returned. With kills, the agent is killed
# with -9 that many times during the load, and each time a new agent takes the disk
# over: the load must go on without a single error.
#
# Then the disk is rebuilt at random instants, and just before and after each kill.
# Each rebuilt disk must hold every row whose commit returned before its instant, no
# row stamped after it, and pass pg_amcheck. The instants go in order: each rebuild
# brings the last one forward (--update), and PostgreSQL checks it through a
# copy-on-write layer that leaves it as it was. Every 50th rebuild is compared with a
# rebuild from scratch.
#
# Runs on Linux with ublk_drv loaded, PostgreSQL 16 and the agent built, as a user
# allowed to sudo. Usage: witness-test.sh [seconds of load] [random instants] [kills]
# With ON=loop, the agent serves the disk from a loop device rather than from its file.
set -euo pipefail

DURATION=${1:-120}
INSTANTS=${2:-10}
KILLS=${3:-0}
BIN=${BIN:-$HOME/agent-src/target/release}
WORK=${WORK:-$HOME/witness}
PG=/usr/lib/postgresql/16/bin
PORT=5434
REPLAY_PORT=5435

cleanup() {
  sudo -u postgres "$PG/pg_ctl" -D /mnt/replay/pg/data stop -m immediate >/dev/null 2>&1 || true
  mountpoint -q /mnt/replay && sudo umount /mnt/replay
  sudo dmsetup remove witness-replay 2>/dev/null || true
  [ -n "${COW:-}" ] && sudo losetup -d "$COW" 2>/dev/null || true
  [ -n "${BASE:-}" ] && sudo losetup -d "$BASE" 2>/dev/null || true
  sudo pg_dropcluster --stop 16 witness 2>/dev/null || true
  mountpoint -q /mnt/witness && sudo umount /mnt/witness
  if [ -n "${AGENT_PID:-}" ]; then
    sudo kill -TERM "$AGENT_PID" 2>/dev/null || true
    for _ in $(seq 50); do sudo kill -0 "$AGENT_PID" 2>/dev/null || break; sleep 0.2; done
  fi
  rm -f "${WITNESS_SH:-}"
  [ "${BACKING:-}" != "$WORK/disk.img" ] && [ -n "${BACKING:-}" ] && sudo losetup -d "$BACKING" 2>/dev/null || true
}
trap cleanup EXIT

# Starts an agent on the disk with the extra arguments given, logging to
# $WORK/agent-<name>.log, and waits until it serves the disk. Sets AGENT_PID and ID.
start_agent() {
  local log="$WORK/agent-$1.log"
  shift
  sudo setsid "$BIN/backreel-agent" --backing "$BACKING" --journal-dir "$WORK/journal" \
    --snapshot-every 45s "$@" </dev/null >"$log" 2>&1 &
  # Not a job of this shell: the kills below are not news to report.
  disown
  for _ in $(seq 300); do grep -q 'dev id' "$log" && break; sleep 0.1; done
  grep -q 'dev id' "$log" || { echo "the agent did not start:"; cat "$log"; exit 1; }
  # The agent itself, not the sudo that started it.
  AGENT_PID=$(pgrep -nf "^$BIN/backreel-agent --backing $BACKING")
  ID=$(grep -o 'dev id [0-9]*' "$log" | head -1 | awk '{print $3}')
}

# Counts the witness rows whose commit returned at or before an instant, and that a
# dump of the table lacks.
missing() {
  python3 - "$WORK/acks" "$1" "$2" <<'EOF'
import sys
acks, dump, cut = sys.argv[1], sys.argv[2], float(sys.argv[3])
rows = {l.strip() for l in open(dump)}
print(sum(1 for f in map(str.split, open(acks)) if f[0] != "error" and float(f[1]) <= cut and f[0] not in rows))
EOF
}

sudo rm -rf "$WORK" && mkdir -p "$WORK"
fallocate -l 2G "$WORK/disk.img"
BACKING=$WORK/disk.img
[ "${ON:-file}" = loop ] && BACKING=$(sudo losetup -f --show "$WORK/disk.img")
start_agent 0
DEV=/dev/ublkb$ID
echo "agent pid $AGENT_PID serves $DEV"

sudo mkfs.ext4 -q "$DEV"
sudo mkdir -p /mnt/witness /mnt/replay
sudo mount "$DEV" /mnt/witness
sudo install -d -o postgres -g postgres /mnt/witness/pg
sudo pg_createcluster 16 witness -d /mnt/witness/pg/data -p $PORT --start -- --data-checksums >/dev/null
sudo -u postgres psql -p $PORT -qc "create table witness (t timestamptz not null default clock_timestamp())"
sudo -u postgres "$PG/pgbench" -i -q -s 10 -p $PORT postgres >/dev/null 2>&1

# The witness client, outside the home directory, which the postgres user cannot read.
WITNESS_SH=$(mktemp /tmp/witness-XXXXXX.sh)
cat >"$WITNESS_SH" <<EOF
end=\$((SECONDS + $DURATION))
while [ \$SECONDS -lt \$end ]; do
  if t=\$(psql -p $PORT -Atqc "insert into witness default values returning extract(epoch from t)"); then
    echo "\$t \$(date +%s.%N)"
  else
    echo "error \$(date +%s.%N)"
  fi
  sleep 0.1
done
EOF
chmod a+r "$WITNESS_SH"

echo "load for $DURATION s, $KILLS kills"
START=$(date +%s.%N)
sudo -u postgres "$PG/pgbench" -c 4 -j 2 -T "$DURATION" -p $PORT postgres >"$WORK/pgbench.log" 2>&1 &
BENCH=$!
sudo -u postgres bash "$WITNESS_SH" >"$WORK/acks" 2>"$WORK/witness.log" &
WITNESS=$!
EDGES=()
for k in $(seq "$KILLS"); do
  sleep "$(python3 -c "import random; print(round($DURATION / ($KILLS + 1) * random.uniform(0.8, 1.2), 1))")"
  sudo kill -9 "$AGENT_PID"
  KILLED=$(date +%s.%N)
  start_agent "$k" --recover --id "$ID"
  BACK=$(date +%s.%N)
  echo "kill $k: agent $AGENT_PID took the disk over $(python3 -c "print(f'{$BACK - $KILLED:.1f}')") s later"
  EDGES+=("$(python3 -c "print(f'{$KILLED - 0.5:.3f}')")" "$(python3 -c "print(f'{$BACK + 0.5:.3f}')")")
done
wait "$BENCH" || { echo "pgbench failed:"; cat "$WORK/pgbench.log"; exit 1; }
wait "$WITNESS" || true
END=$(date +%s.%N)

ERRORS=$(grep -c '^error' "$WORK/acks" || true)
ACKED=$(grep -vc '^error' "$WORK/acks" || true)
[ "$ERRORS" -eq 0 ] || { echo "$ERRORS witness commits failed:"; cat "$WORK/witness.log"; exit 1; }
[ "$ACKED" -gt 0 ] || { echo "no witness row was written"; cat "$WORK/witness.log"; exit 1; }
sudo -u postgres psql -p $PORT -Atc "select extract(epoch from t) from witness" >"$WORK/rows"
LIVE_LOST=$(missing "$WORK/rows" inf)
echo "$ACKED witness rows acknowledged, $LIVE_LOST missing on the live disk; $(grep -E '^tps' "$WORK/pgbench.log" | head -1)"
[ "$LIVE_LOST" -eq 0 ] || exit 1
echo "journal: $(sudo du -ch "$WORK"/journal/seg-* | tail -1 | cut -f1) in $(sudo ls "$WORK/journal" | grep -c '^seg-') segments, snapshots: $(sudo ls "$WORK/journal" | grep -c '\.meta$')"

RANDOM_INSTANTS=$(python3 -c "import random; print(' '.join(f'{$START + 10 + random.random() * ($END - $START - 15):.3f}' for _ in range($INSTANTS)))")
SECTORS=$(($(stat -c %s "$WORK/disk.img") / 512))
printf '%-26s %-8s %-8s %-5s %-8s %-8s %s\n' INSTANT FLUSH LAST LOST CHECK SCRATCH RESULT >"$WORK/results"
FAIL=0 N=0 STARTED=$(date +%s)
ALL=$(printf '%s\n' $RANDOM_INSTANTS "${EDGES[@]}" | sort -n)
COUNT=$(echo "$ALL" | wc -l)
echo "checking $COUNT instants"
for T in $ALL; do
  N=$((N + 1))
  T_ISO=$(date -u -d "@$T" +%Y-%m-%dT%H:%M:%S.%3NZ)
  sudo "$BIN/backreel-replay" --journal-dir "$WORK/journal" --at "$T_ISO" --out "$WORK/replay.img" --update >"$WORK/replay.log"
  FLUSH=$(grep -o '[0-9.]* s before' "$WORK/replay.log" | cut -d' ' -f1)
  SCRATCH=-
  if [ $((N % 50)) -eq 0 ]; then
    sudo "$BIN/backreel-replay" --journal-dir "$WORK/journal" --at "$T_ISO" --out "$WORK/scratch.img" >/dev/null
    if sudo cmp -s "$WORK/replay.img" "$WORK/scratch.img"; then SCRATCH=same; else SCRATCH=DIFFERS; fi
    sudo rm -f "$WORK/scratch.img" "$WORK/scratch.img.replay"
  fi
  # PostgreSQL's recovery writes to the copy-on-write layer, not to the rebuilt disk.
  BASE=$(sudo losetup -r -f --show "$WORK/replay.img")
  truncate -s 0 "$WORK/cow.img" && truncate -s 2G "$WORK/cow.img"
  COW=$(sudo losetup -f --show "$WORK/cow.img")
  echo "0 $SECTORS snapshot $BASE $COW N 8" | sudo dmsetup create witness-replay
  sudo mount /dev/mapper/witness-replay /mnt/replay
  # The copy holds the pid file of the live cluster: drop it, the copy is not that cluster.
  sudo rm -f /mnt/replay/pg/data/postmaster.pid
  sudo -u postgres "$PG/pg_ctl" -D /mnt/replay/pg/data -l /tmp/witness-replay-pg.log -w -s start -o \
    "-c config_file=/etc/postgresql/16/witness/postgresql.conf -c data_directory=/mnt/replay/pg/data -c port=$REPLAY_PORT -c external_pid_file=/tmp/replay.pid -c unix_socket_directories=/tmp"
  sudo -u postgres psql -h /tmp -p $REPLAY_PORT -Atc "select extract(epoch from t) from witness" >"$WORK/rows"
  if sudo -u postgres "$PG/pg_amcheck" -h /tmp -p $REPLAY_PORT --install-missing postgres >"$WORK/amcheck.log" 2>&1; then CHECK=ok; else CHECK=CORRUPT; fi
  sudo -u postgres "$PG/pg_ctl" -D /mnt/replay/pg/data -w -s stop -m immediate
  sudo umount /mnt/replay
  sudo dmsetup remove witness-replay
  sudo losetup -d "$COW" "$BASE" && COW= BASE=
  LAST=$(python3 -c "import sys; print(max((float(l) for l in open(sys.argv[1]) if l.strip()), default=0))" "$WORK/rows")
  LOST=$(missing "$WORK/rows" "$T")
  RESULT=pass
  [ "$LOST" -eq 0 ] || RESULT="FAIL: acknowledged rows lost"
  if python3 -c "import sys; sys.exit(0 if $LAST <= $T else 1)"; then :; else RESULT="FAIL: a row after the instant"; fi
  [ "$CHECK" = ok ] || RESULT="FAIL: pg_amcheck"
  [ "$SCRATCH" != DIFFERS ] || RESULT="FAIL: differs from a rebuild from scratch"
  ROW=$(printf '%-26s %-8s %-8s %-5s %-8s %-8s %s' "$T_ISO" "${FLUSH}s" "$(python3 -c "print(f'{$T - $LAST:.3f}')")s" "$LOST" "$CHECK" "$SCRATCH" "$RESULT")
  echo "$ROW" >>"$WORK/results"
  [ "$RESULT" = pass ] || { FAIL=1; echo "$ROW"; }
  if [ $((N % 50)) -eq 0 ]; then echo "$N/$COUNT checked, $(grep -c FAIL "$WORK/results" || true) failed"; fi
done
ELAPSED=$(($(date +%s) - STARTED))
python3 - "$WORK/results" "$ELAPSED" <<'EOF'
import sys
rows = [l.split() for l in open(sys.argv[1]).readlines()[1:]]
flush = sorted(float(r[1][:-1]) for r in rows)
last = sorted(float(r[2][:-1]) for r in rows)
fails = sum(1 for r in rows if r[6] != "pass")
same = sum(1 for r in rows if r[5] == "same")
pct = lambda v, q: v[min(len(v) - 1, int(q * len(v)))]
print(f"{len(rows)} instants, {fails} failed, {same} compared with a rebuild from scratch; "
      f"{int(sys.argv[2]) / len(rows):.1f} s per instant")
print(f"instant to its consistent point: p50 {pct(flush, .5) * 1000:.1f} ms, p99 {pct(flush, .99) * 1000:.1f} ms, max {flush[-1] * 1000:.1f} ms")
print(f"instant to the last witness row: p50 {pct(last, .5):.3f} s, p99 {pct(last, .99):.3f} s, max {last[-1]:.3f} s")
EOF
exit $FAIL
