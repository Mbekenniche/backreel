#!/usr/bin/env bash
# Restores a volume at instants drawn at random and checks each restore against a witness.
# PostgreSQL runs on a backreel volume under pgbench, with a witness table that gets a row
# every 100 ms, its acknowledgement time noted once its commit came back. A VolumeSnapshot
# taken under load is the keyframe. The volume is then unstaged, which ends its journal
# past every instant. For each instant T after the keyframe, a claim made from the
# snapshot with restore-at T, and PostgreSQL started on it: every row acknowledged before
# T must be there, none written after T, and pg_amcheck must find the database sound.
# Runs on the node: restore.sh [seconds of load] [instants]
set -euo pipefail
export KUBECONFIG=${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}
NS=backreel-restore
LOAD=${1:-60}
INSTANTS=${2:-5}
work=$(mktemp -d)
trap 'kubectl delete namespace "$NS" --ignore-not-found --wait=false >/dev/null; rm -rf "$work"' EXIT

# A claim of 1 GiB on backreel, with what follows its spec's first lines.
claim() {
  cat <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: $1
  annotations: {$2}
spec:
  storageClassName: backreel
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
  $3
EOF
}

# PostgreSQL on a claim; over TCP, it is ready once the server that initializes the
# database, which listens on its socket only, is gone.
pod() {
  cat <<EOF
apiVersion: v1
kind: Pod
metadata: {name: $1}
spec:
  containers:
    - name: pg
      image: postgres:16
      env:
        - {name: POSTGRES_HOST_AUTH_METHOD, value: trust}
        - {name: PGDATA, value: /data/pg}
      volumeMounts: [{name: data, mountPath: /data}]
      readinessProbe: {exec: {command: [pg_isready, -h, 127.0.0.1, -U, postgres]}, periodSeconds: 1}
  volumes: [{name: data, persistentVolumeClaim: {claimName: $2}}]
EOF
}

sql() { kubectl -n "$NS" exec "$1" -- psql -U postgres -h 127.0.0.1 -qAtc "$2"; }

kubectl create namespace "$NS" >/dev/null
{ claim data "" ""; echo ---; pod pg data; } | kubectl -n "$NS" apply -f - >/dev/null
kubectl -n "$NS" wait pod/pg --for=condition=Ready --timeout=300s >/dev/null
kubectl -n "$NS" exec pg -- pgbench -U postgres -h 127.0.0.1 -i -s 10 -q postgres >/dev/null 2>&1
sql pg "create table witness (n int primary key, at timestamptz not null default clock_timestamp())"
pv=$(kubectl -n "$NS" get pvc data -o jsonpath='{.spec.volumeName}')
echo "volume $(kubectl get pv "$pv" -o jsonpath='{.spec.csi.volumeHandle}'), $LOAD s of load"

kubectl -n "$NS" exec pg -- pgbench -U postgres -h 127.0.0.1 -c 4 -j 2 -T "$LOAD" postgres >"$work/pgbench" 2>&1 &
bench=$!
# Each row noted with the time its commit came back, in seconds.
kubectl -n "$NS" exec pg -- bash -c "end=\$((SECONDS + $LOAD)); n=0
  while [ \$SECONDS -lt \$end ]; do
    n=\$((n + 1))
    psql -U postgres -h 127.0.0.1 -qAtc 'insert into witness (n) values ('\$n')' >/dev/null && echo \$n \$(date +%s.%N)
    sleep 0.1
  done" >"$work/acked" &
witness=$!

sleep $((LOAD / 4))
kubectl -n "$NS" apply -f - >/dev/null <<EOF
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata: {name: keyframe}
spec:
  volumeSnapshotClassName: backreel
  source: {persistentVolumeClaimName: data}
EOF
kubectl -n "$NS" wait volumesnapshot/keyframe --for=jsonpath='{.status.readyToUse}'=true --timeout=120s >/dev/null
from=$(date +%s.%N)
echo "$(date -u +%T) keyframe ready"
wait "$bench"
wait "$witness"
until=$(date +%s.%N)
grep -E "^(tps|number of failed)" "$work/pgbench" || true
# Unstaged, the volume ends its journal with a STOP marker, past every instant.
kubectl -n "$NS" delete pod pg --wait=true >/dev/null

failed=0
for i in $(seq 1 "$INSTANTS"); do
  t=$(awk -v a="$from" -v b="$until" -v s="$RANDOM$i" 'BEGIN { srand(s); printf "%.6f", a + 1 + rand() * (b - a - 2) }')
  at=$(date -u -d "@$t" +%Y-%m-%dT%H:%M:%S.%6NZ)
  started=$(date +%s.%N)
  { claim "at-$i" "backreel.dev/restore-at: \"$at\"" \
      "dataSource: {apiGroup: snapshot.storage.k8s.io, kind: VolumeSnapshot, name: keyframe}"
    echo ---; pod "pg-$i" "at-$i"; } | kubectl -n "$NS" apply -f - >/dev/null
  if ! kubectl -n "$NS" wait "pod/pg-$i" --for=condition=Ready --timeout=300s >/dev/null; then
    echo "#$i at $at: PostgreSQL did not start"
    failed=$((failed + 1))
    continue
  fi
  took=$(awk -v a="$started" -v b="$(date +%s.%N)" 'BEGIN { printf "%.1f", b - a }')
  acked=$(awk -v t="$t" '$2 < t { print $1 }' "$work/acked" | paste -sd,)
  missing=$(sql "pg-$i" "select count(*) from unnest(array[${acked:-0}]::int[]) a(n)
    where n > 0 and not exists (select from witness w where w.n = a.n)")
  after=$(sql "pg-$i" "select count(*) from witness where at > '$at'")
  lag=$(sql "pg-$i" "select round(extract(epoch from '$at'::timestamptz - max(at))::numeric, 3) from witness")
  sound=no
  kubectl -n "$NS" exec "pg-$i" -- pg_amcheck -U postgres -h 127.0.0.1 --install-missing --heapallindexed postgres \
    >/dev/null 2>&1 && sound=yes
  echo "#$i at $at: ready in $took s; acknowledged before: $(tr , '\n' <<<"$acked" | grep -c .), missing $missing;" \
    "written after: $after; last row $lag s before; amcheck sound: $sound"
  [ "$missing" -eq 0 ] && [ "$after" -eq 0 ] && [ "$sound" = yes ] || failed=$((failed + 1))
  kubectl -n "$NS" delete pod "pg-$i" --wait=true >/dev/null
  kubectl -n "$NS" delete pvc "at-$i" --wait=true >/dev/null
done
echo "$INSTANTS instants, $failed failed"
[ "$failed" -eq 0 ] && echo "restore at any instant: ok"
