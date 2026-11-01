#!/usr/bin/env bash
# Restores a volume at instants drawn at random and checks each restore against a witness.
# PostgreSQL runs on a backreel volume under pgbench, with a witness table that gets a row
# every 100 ms, its acknowledgement time noted once its commit came back. Two
# VolumeSnapshots taken under load, at 1/4 and 1/2 of it, are keyframes. The volume is then
# unstaged, which ends its journal past every instant. An instant before the first keyframe
# must be refused, by backreel restore-volume and, for a claim made by hand, when its
# volume is created. A claim made from the second keyframe without restore-at must hold the
# first consistent point it serves, and so must a clone of the volume made under load, at
# 5/8 of it, from the copy of the disk. For each instant T after the first keyframe, backreel
# restore-volume makes the claim, from the latest keyframe that restores T. PostgreSQL
# starts on each claim: every row acknowledged before its instant must be there, none
# written after it, and pg_amcheck must find the database sound.
# Runs on the node, with the backreel command of build-csi.sh: restore.sh [seconds of load] [instants]
set -euo pipefail
export KUBECONFIG=${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}
BACKREEL=${BACKREEL:-$HOME/bin/backreel}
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

# Takes the VolumeSnapshot $1 of the claim data and, once it is ready, prints the earliest
# instant it restores, in seconds.
keyframe() {
  kubectl -n "$NS" apply -f - >/dev/null <<EOF
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata: {name: $1}
spec:
  volumeSnapshotClassName: backreel
  source: {persistentVolumeClaimName: data}
EOF
  kubectl -n "$NS" wait "volumesnapshot/$1" --for=jsonpath='{.status.readyToUse}'=true --timeout=120s >/dev/null || return
  local earliest
  earliest=$(kubectl -n "$NS" get volumesnapshot "$1" -o jsonpath='{.metadata.annotations.backreel\.dev/earliest-instant}')
  [ -n "$earliest" ] || { echo "$1 is not a keyframe" >&2; return 1; }
  date +%s.%N -d "$earliest"
}

# An instant in seconds, as RFC 3339.
rfc3339() { date -u -d "@$1" +%Y-%m-%dT%H:%M:%S.%6NZ; }

# Checks claim $1, brought to the first consistent point of its keyframe, with its pod $2,
# asked for at the instant $3, its keyframe copied at about $4: the node notes the point
# when it restores the volume.
first_point() {
  local vol point t took result ok=0
  kubectl -n "$NS" wait "pod/$2" --for=condition=Ready --timeout=300s >/dev/null || { echo "PostgreSQL did not start"; return 1; }
  took=$(awk -v a="$3" -v b="$(date +%s.%N)" 'BEGIN { printf "%.1f", b - a }')
  vol=$(kubectl get pv "$(kubectl -n "$NS" get pvc "$1" -o jsonpath='{.spec.volumeName}')" -o jsonpath='{.spec.csi.volumeHandle}')
  point=$(sudo cat "/var/lib/backreel/volumes/$vol/restored.json" | sed -n 's/.*FLUSH #[0-9]* (\([^)]*\)).*/\1/p')
  t=$(date +%s.%N -d "$point")
  result=$(check "$2" "$t") && ok=1
  echo "at $point, $(awk -v a="$4" -v t="$t" 'BEGIN { printf "%.3f", t - a }') s after the copy, ready in $took s; $result"
  [ "$ok" = 1 ]
}

# Checks the database of pod $1 against the witness at the instant $2, in seconds, and
# prints what it found: every row acknowledged before it there, none written after it,
# the database sound.
check() {
  local at acked missing after lag sound=no
  at=$(rfc3339 "$2")
  acked=$(awk -v t="$2" '$2 < t { print $1 }' "$work/acked" | paste -sd,)
  missing=$(sql "$1" "select count(*) from unnest(array[${acked:-0}]::int[]) a(n)
    where n > 0 and not exists (select from witness w where w.n = a.n)")
  after=$(sql "$1" "select count(*) from witness where at > '$at'")
  lag=$(sql "$1" "select round(extract(epoch from '$at'::timestamptz - max(at))::numeric, 3) from witness")
  kubectl -n "$NS" exec "$1" -- pg_amcheck -U postgres -h 127.0.0.1 --install-missing --heapallindexed postgres \
    >/dev/null 2>&1 && sound=yes
  echo "acknowledged before: $(tr , '\n' <<<"$acked" | grep -c .), missing $missing; written after: $after;" \
    "last row $lag s before; amcheck sound: $sound"
  [ "$missing" -eq 0 ] && [ "$after" -eq 0 ] && [ "$sound" = yes ]
}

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
first=$(keyframe kf-1)
echo "$(date -u +%T) keyframe kf-1 ready, restores from $(rfc3339 "$first")"
sleep $((LOAD / 4))
second=$(keyframe kf-2)
echo "$(date -u +%T) keyframe kf-2 ready, restores from $(rfc3339 "$second")"
sleep $((LOAD / 8))
cloned=$(date +%s.%N)
{ claim copy "" "dataSource: {kind: PersistentVolumeClaim, name: data}"; echo ---; pod pg-copy copy; } |
  kubectl -n "$NS" apply -f - >/dev/null
echo "$(date -u +%T) clone asked for"
wait "$bench"
wait "$witness"
until=$(date +%s.%N)
grep -E "^(tps|number of failed)" "$work/pgbench" || true
# Unstaged, the volume ends its journal with a STOP marker, past every instant.
kubectl -n "$NS" delete pod pg --wait=true >/dev/null

failed=0
early=$(rfc3339 "$(awk -v a="$first" 'BEGIN { printf "%.6f", a - 2 }')")
if "$BACKREEL" restore-volume data -n "$NS" --at "$early" --kubeconfig "$KUBECONFIG" >"$work/cli" 2>&1; then
  echo "before the first keyframe, the command: not refused"
  failed=$((failed + 1))
else
  echo "before the first keyframe, the command: $(tail -1 "$work/cli")"
fi
{ claim early "backreel.dev/restore-at: \"$early\"" \
    "dataSource: {apiGroup: snapshot.storage.k8s.io, kind: VolumeSnapshot, name: kf-1}"
  echo ---; pod pg-early early; } | kubectl -n "$NS" apply -f - >/dev/null
why=
for _ in $(seq 60); do
  why=$(kubectl -n "$NS" get events -o jsonpath='{.items[0].message}' \
    --field-selector involvedObject.name=early,reason=ProvisioningFailed)
  [ -n "$why" ] && break
  sleep 1
done
if grep -q "restores from" <<<"$why"; then
  echo "before the first keyframe, a claim made by hand: refused at creation: ${why##*desc = }"
else
  echo "before the first keyframe, a claim made by hand: not refused at creation (${why:-no event})"
  failed=$((failed + 1))
fi
kubectl -n "$NS" delete pod pg-early --wait=true >/dev/null
kubectl -n "$NS" delete pvc early --wait=true >/dev/null

if result=$(first_point copy pg-copy "$cloned" "$cloned"); then echo "clone under load: $result"; else
  echo "clone under load: $result"
  failed=$((failed + 1))
fi
kubectl -n "$NS" delete pod pg-copy --wait=true >/dev/null
kubectl -n "$NS" delete pvc copy --wait=true >/dev/null

started=$(date +%s.%N)
{ claim plain "" "dataSource: {apiGroup: snapshot.storage.k8s.io, kind: VolumeSnapshot, name: kf-2}"
  echo ---; pod pg-plain plain; } | kubectl -n "$NS" apply -f - >/dev/null
if result=$(first_point plain pg-plain "$started" "$second"); then echo "kf-2 without restore-at: $result"; else
  echo "kf-2 without restore-at: $result"
  failed=$((failed + 1))
fi
kubectl -n "$NS" delete pod pg-plain --wait=true >/dev/null
kubectl -n "$NS" delete pvc plain --wait=true >/dev/null

for i in $(seq 1 "$INSTANTS"); do
  t=$(awk -v a="$first" -v b="$until" -v s="$RANDOM$i" 'BEGIN { srand(s); printf "%.6f", a + 1 + rand() * (b - a - 2) }')
  at=$(rfc3339 "$t")
  want=kf-1
  awk -v t="$t" -v b="$second" 'BEGIN { exit !(t >= b) }' && want=kf-2
  started=$(date +%s.%N)
  if ! "$BACKREEL" restore-volume data -n "$NS" --at "$at" --name "at-$i" --kubeconfig "$KUBECONFIG" --apply >"$work/cli" 2>&1; then
    echo "#$i at $at: restore-volume failed: $(tail -1 "$work/cli")"
    failed=$((failed + 1))
    continue
  fi
  chose=$(sed -n 's/^Keyframe: VolumeSnapshot \([^,]*\),.*/\1/p' "$work/cli")
  pod "pg-$i" "at-$i" | kubectl -n "$NS" apply -f - >/dev/null
  if ! kubectl -n "$NS" wait "pod/pg-$i" --for=condition=Ready --timeout=300s >/dev/null; then
    echo "#$i at $at: PostgreSQL did not start"
    failed=$((failed + 1))
    continue
  fi
  took=$(awk -v a="$started" -v b="$(date +%s.%N)" 'BEGIN { printf "%.1f", b - a }')
  if result=$(check "pg-$i" "$t"); then ok=1; else ok=0; fi
  echo "#$i at $at: from $chose (want $want), ready in $took s; $result"
  [ "$ok" = 1 ] && [ "$chose" = "$want" ] || failed=$((failed + 1))
  kubectl -n "$NS" delete pod "pg-$i" --wait=true >/dev/null
  kubectl -n "$NS" delete pvc "at-$i" --wait=true >/dev/null
done
echo "$INSTANTS instants, $failed failed"
[ "$failed" -eq 0 ] && echo "restore at any instant: ok"
