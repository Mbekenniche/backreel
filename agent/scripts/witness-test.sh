#!/usr/bin/env bash
# Witness test of the block journal. PostgreSQL runs on a journaled ublk disk under a
# pgbench load, while a witness table gets a stamped row about every 100 ms. Then the
# disk is rebuilt at random instants. Each rebuilt disk must hold no row stamped after
# its instant, a last row close to it, and pass pg_amcheck.
#
# Runs on Linux with ublk_drv loaded, PostgreSQL 16 and the agent built, as a user
# allowed to sudo. Usage: witness-test.sh [seconds of load] [number of instants]
set -euo pipefail

DURATION=${1:-120}
INSTANTS=${2:-10}
BIN=${BIN:-$HOME/agent-src/target/release}
WORK=${WORK:-$HOME/witness}
PG=/usr/lib/postgresql/16/bin
PORT=5434
REPLAY_PORT=5435

cleanup() {
  sudo -u postgres "$PG/pg_ctl" -D /mnt/replay/pg/data stop -m immediate >/dev/null 2>&1 || true
  mountpoint -q /mnt/replay && sudo umount /mnt/replay
  [ -n "${LOOP:-}" ] && sudo losetup -d "$LOOP" 2>/dev/null || true
  sudo pg_dropcluster --stop 16 witness 2>/dev/null || true
  mountpoint -q /mnt/witness && sudo umount /mnt/witness
  if [ -n "${AGENT_PID:-}" ]; then
    sudo kill -TERM "$AGENT_PID" 2>/dev/null || true
    for _ in $(seq 50); do sudo kill -0 "$AGENT_PID" 2>/dev/null || break; sleep 0.2; done
  fi
  rm -f "${SQL:-}"
}
trap cleanup EXIT

sudo rm -rf "$WORK" && mkdir -p "$WORK"
fallocate -l 2G "$WORK/disk.img"
sudo setsid unshare --mount "$BIN/backreel-agent" --backing "$WORK/disk.img" --journal-dir "$WORK/journal" \
  --snapshot-every 45s </dev/null >"$WORK/agent.log" 2>&1 &
for _ in $(seq 50); do grep -q 'dev id' "$WORK/agent.log" && break; sleep 0.2; done
ID=$(grep -o 'dev id [0-9]*' "$WORK/agent.log" | head -1 | awk '{print $3}')
# The agent itself, not the sudo that started it.
AGENT_PID=$(pgrep -f "^$BIN/backreel-agent --backing $WORK/disk.img" | head -1)
DEV=/dev/ublkb$ID
echo "agent pid $AGENT_PID serves $DEV"

sudo mkfs.ext4 -q "$DEV"
sudo mkdir -p /mnt/witness /mnt/replay
sudo mount "$DEV" /mnt/witness
sudo install -d -o postgres -g postgres /mnt/witness/pg
sudo pg_createcluster 16 witness -d /mnt/witness/pg/data -p $PORT --start -- --data-checksums >/dev/null
sudo -u postgres psql -p $PORT -qc "create table witness (t timestamptz not null default clock_timestamp())"
sudo -u postgres "$PG/pgbench" -i -q -s 10 -p $PORT postgres >/dev/null 2>&1
# Outside the home directory, which the postgres user cannot read.
SQL=$(mktemp /tmp/witness-XXXXXX.sql)
echo 'insert into witness default values;' >"$SQL"
chmod a+r "$SQL"

echo "load for $DURATION s"
START=$(date +%s.%N)
sudo -u postgres "$PG/pgbench" -c 4 -j 2 -T "$DURATION" -p $PORT postgres >"$WORK/pgbench.log" 2>&1 &
BENCH=$!
sudo -u postgres "$PG/pgbench" -n -f "$SQL" -R 10 -c 1 -T "$DURATION" -p $PORT postgres >"$WORK/witness.log" 2>&1 &
WITNESS=$!
wait "$BENCH" || { cat "$WORK/pgbench.log"; exit 1; }
wait "$WITNESS" || { cat "$WORK/witness.log"; exit 1; }
END=$(date +%s.%N)
ROWS=$(sudo -u postgres psql -p $PORT -Atc "select count(*) from witness")
[ "$ROWS" -gt 0 ] || { echo "no witness row was written"; cat "$WORK/witness.log"; exit 1; }
echo "$ROWS witness rows; $(grep -E '^tps' "$WORK/pgbench.log" | head -1)"
echo "journal: $(sudo du -h "$WORK/journal/journal.bin" | cut -f1), snapshots: $(sudo ls "$WORK/journal" | grep -c '\.meta$')"

printf '%-26s %-10s %-9s %s\n' INSTANT LAG CHECK RESULT
FAIL=0
for i in $(seq "$INSTANTS"); do
  T=$(python3 -c "import random; print(f'{$START + 10 + random.random() * ($END - $START - 15):.3f}')")
  T_ISO=$(date -u -d "@$T" +%Y-%m-%dT%H:%M:%S.%3NZ)
  sudo "$BIN/backreel-replay" --journal-dir "$WORK/journal" --at "$T_ISO" --out "$WORK/replay.img" >"$WORK/replay.log"
  LOOP=$(sudo losetup -f --show "$WORK/replay.img")
  sudo mount "$LOOP" /mnt/replay
  # The copy holds the pid file of the live cluster: drop it, the copy is not that cluster.
  sudo rm -f /mnt/replay/pg/data/postmaster.pid
  sudo -u postgres "$PG/pg_ctl" -D /mnt/replay/pg/data -l /tmp/witness-replay-pg.log -w -s start -o \
    "-c config_file=/etc/postgresql/16/witness/postgresql.conf -c data_directory=/mnt/replay/pg/data -c port=$REPLAY_PORT -c external_pid_file=/tmp/replay.pid -c unix_socket_directories=/tmp"
  LAST=$(sudo -u postgres psql -h /tmp -p $REPLAY_PORT -Atc "select coalesce(extract(epoch from max(t)), 0) from witness")
  if sudo -u postgres "$PG/pg_amcheck" -h /tmp -p $REPLAY_PORT --install-missing postgres >"$WORK/amcheck.log" 2>&1; then CHECK=ok; else CHECK=CORRUPT; fi
  sudo -u postgres "$PG/pg_ctl" -D /mnt/replay/pg/data -w -s stop -m fast
  sudo umount /mnt/replay && sudo losetup -d "$LOOP" && LOOP=
  LAG=$(python3 -c "print(f'{$T - $LAST:.3f}')")
  RESULT=pass
  # A row commits about every 100 ms, and every commit is flushed: the last one must be
  # recent, or acknowledged commits were lost.
  if python3 -c "import sys; sys.exit(0 if $T - $LAST <= 1 else 1)"; then :; else RESULT="FAIL: last row too old"; fi
  if python3 -c "import sys; sys.exit(0 if $LAST <= $T else 1)"; then :; else RESULT="FAIL: a row after the instant"; fi
  [ "$CHECK" = ok ] || RESULT="FAIL: pg_amcheck"
  [ "$RESULT" = pass ] || FAIL=1
  printf '%-26s %-10s %-9s %s\n' "$T_ISO" "${LAG}s" "$CHECK" "$RESULT"
done
exit $FAIL
