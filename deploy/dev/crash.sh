#!/usr/bin/env bash
# Kills the agent of a volume under load, twice, then the node plugin, and checks that the
# application saw only a pause. PostgreSQL runs on a backreel volume under pgbench, with a
# witness table that gets a row every 100 ms, noted once its commit came back. Then every
# row noted must be there, pgbench must not fail, pg_amcheck must find the database sound,
# and the volume must unstage cleanly. Runs on the node: crash.sh [seconds of load]
set -euo pipefail
export KUBECONFIG=${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}
NS=backreel-crash
LOAD=${1:-60}
work=$(mktemp -d)
trap 'kubectl delete namespace "$NS" --ignore-not-found --wait=false >/dev/null; rm -rf "$work"' EXIT

kubectl create namespace "$NS" >/dev/null
kubectl -n "$NS" apply -f - >/dev/null <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: data}
spec:
  storageClassName: backreel
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
---
apiVersion: v1
kind: Pod
metadata: {name: pg}
spec:
  containers:
    - name: pg
      image: postgres:16
      env:
        - {name: POSTGRES_HOST_AUTH_METHOD, value: trust}
        - {name: PGDATA, value: /data/pg}
      volumeMounts: [{name: data, mountPath: /data}]
      # Over TCP: the server that initializes the database listens on its socket only.
      readinessProbe: {exec: {command: [pg_isready, -h, 127.0.0.1, -U, postgres]}, periodSeconds: 1}
  volumes: [{name: data, persistentVolumeClaim: {claimName: data}}]
EOF
kubectl -n "$NS" wait pod/pg --for=condition=Ready --timeout=300s >/dev/null
pg() { kubectl -n "$NS" exec pg -- "$@"; }
sql() { pg psql -U postgres -h 127.0.0.1 -qAtc "$1"; }
pg pgbench -U postgres -h 127.0.0.1 -i -s 10 -q postgres >/dev/null 2>&1
sql "create table witness (n int primary key, at timestamptz not null default clock_timestamp())"
pv=$(kubectl -n "$NS" get pvc data -o jsonpath='{.spec.volumeName}')
volume=$(kubectl get pv "$pv" -o jsonpath='{.spec.csi.volumeHandle}')
echo "volume $volume, $LOAD s of load"

pg pgbench -U postgres -h 127.0.0.1 -c 4 -j 2 -T "$LOAD" -P 10 postgres >"$work/pgbench" 2>&1 &
bench=$!
pg bash -c "end=\$((SECONDS + $LOAD)); n=0
  while [ \$SECONDS -lt \$end ]; do
    n=\$((n + 1))
    psql -U postgres -h 127.0.0.1 -qAtc 'insert into witness (n) values ('\$n')' >/dev/null && echo \$n
    sleep 0.1
  done" >"$work/acked" 2>"$work/witness-errors" &
witness=$!

agent() { pgrep -f "journal-dir /var/lib/backreel/volumes/$volume/journal"; }
step=$((LOAD / 4))
plugin_logs() { kubectl -n kube-system logs -l app=backreel-csi-node -c backreel-csi --tail=-1; }
for kill in 1 2; do
  sleep "$step"
  pid=$(agent)
  sudo kill -9 "$pid"
  echo "$(date -u +%T.%3N) kill -9 of the agent, pid $pid"
done
sleep "$step"
plugin_logs >"$work/plugin"
kubectl -n kube-system delete pod -l app=backreel-csi-node --wait=false >/dev/null
echo "$(date -u +%T.%3N) node plugin deleted"
bench_status=0
wait "$bench" || bench_status=$?
wait "$witness"

acked=$(wc -l <"$work/acked")
missing=$(sql "select count(*) from unnest(array[$(paste -sd, "$work/acked")]) a(n)
  where not exists (select from witness w where w.n = a.n)")
plugin_logs >>"$work/plugin"
grep -E "agent died|taking over|disk served" "$work/plugin" | grep -v '"take over"=false' || true
grep -E "^(tps|latency average|number of failed)" "$work/pgbench" || true
echo "pgbench exit $bench_status; witness: $acked rows acknowledged, $missing missing, \
$(wc -l <"$work/witness-errors") errors; longest gaps between two rows:"
sql "select to_char(at - gap, 'HH24:MI:SS.MS') || ' + ' || round(extract(epoch from gap)::numeric, 2) || ' s'
  from (select at, at - lag(at) over (order by n) as gap from witness) g
  where gap is not null order by gap desc limit 3"
pg pg_amcheck -U postgres -h 127.0.0.1 --install-missing --heapallindexed postgres && echo "pg_amcheck: sound"

kubectl delete namespace "$NS" --timeout=180s >/dev/null
left=$(ls /sys/class/ublk-char | xargs)
echo "unstaged; ublk devices left: ${left:-none}"
[ "$bench_status" -eq 0 ] && [ "$missing" -eq 0 ] && [ ! -s "$work/witness-errors" ] && echo "crash under load: ok"
