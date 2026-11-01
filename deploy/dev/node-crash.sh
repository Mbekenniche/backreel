#!/usr/bin/env bash
# Loses the node under a volume, and restores the volume across the loss. A raw block
# volume gets 64 MiB of A, made durable, then a keyframe, then 64 MiB of B over them,
# written direct and never flushed: within seconds the journal holds them, sealed and
# shipped, while the backing device keeps them in the page cache of the node. The node is
# then killed, from the host, between the two halves of this script, and started again:
# what the disk holds then is what it holds. A durable write after the restart gives a
# consistent point past the loss. The volume restored there must be the disk itself, byte
# for byte: B where the disk has A are writes it never had.
# With FRESH=1, the second half first removes everything the node kept of the volume: lost
# with its node, the volume comes back on one that never served it, and its journal goes
# on from the bucket's.
# Runs on the node: node-crash.sh before; kill the node and start it; [FRESH=1] node-crash.sh after.
# On a failure, everything is left for a look: kubectl delete namespace backreel-crash.
set -euo pipefail
export KUBECONFIG=${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}
BACKREEL=${BACKREEL:-$HOME/bin/backreel}
NS=backreel-crash
STATE=$HOME/.node-crash
REGION=64 # MiB at the start of the disk

# A raw block claim of 1 GiB on backreel, with what follows its spec's first lines.
claim() {
  cat <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: $1}
spec:
  storageClassName: backreel
  volumeMode: Block
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 1Gi}}
  $2
EOF
}

# A pod that holds a claim as /dev/xvda; the image has coreutils.
pod() {
  cat <<EOF
apiVersion: v1
kind: Pod
metadata: {name: $1}
spec:
  containers:
    - name: c
      image: postgres:16
      command: [sleep, infinity]
      volumeDevices: [{name: disk, devicePath: /dev/xvda}]
  volumes: [{name: disk, persistentVolumeClaim: {claimName: $2}}]
EOF
}

on() { kubectl -n "$NS" exec "$1" -- bash -c "$2"; }

# The bytes of the region that are not A, read past every cache.
not_a() { on "$1" "dd if=/dev/xvda bs=1M count=$REGION iflag=direct status=none | tr -d A | wc -c"; }

rfc3339() { date -u -d "@$1" +%Y-%m-%dT%H:%M:%S.%6NZ; }

# Waits until the node plugin has shipped a segment of the volume after the instant $2.
shipped() {
  for _ in $(seq 30); do
    kubectl -n kube-system logs ds/backreel-csi-node -c backreel-csi --since-time="$(rfc3339 "$2")" |
      grep "journal shipped" | grep -q "volume=$1" && return 0
    sleep 1
  done
  echo "nothing of $1 shipped after $(rfc3339 "$2")" >&2
  return 1
}

case ${1:-} in
before)
  kubectl create namespace "$NS" >/dev/null
  { claim raw ""; echo ---; pod writer raw; } | kubectl -n "$NS" apply -f - >/dev/null
  kubectl -n "$NS" wait pod/writer --for=condition=Ready --timeout=300s >/dev/null
  vol=$(kubectl get pv "$(kubectl -n "$NS" get pvc raw -o jsonpath='{.spec.volumeName}')" -o jsonpath='{.spec.csi.volumeHandle}')
  on writer "tr '\\0' A </dev/zero | head -c ${REGION}M | dd of=/dev/xvda bs=1M iflag=fullblock oflag=direct conv=fsync status=none"
  kubectl -n "$NS" apply -f - >/dev/null <<EOF
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata: {name: kf}
spec:
  volumeSnapshotClassName: backreel
  source: {persistentVolumeClaimName: raw}
EOF
  kubectl -n "$NS" wait volumesnapshot/kf --for=jsonpath='{.status.readyToUse}'=true --timeout=120s >/dev/null
  on writer "tr '\\0' B </dev/zero | head -c ${REGION}M | dd of=/dev/xvda bs=1M iflag=fullblock oflag=direct status=none"
  written=$(date +%s.%N)
  # The last segment is sealed within 1 s, and shipped at the next round, 5 s apart.
  sleep 7
  shipped "$vol" "$written"
  echo "volume $vol: $REGION MiB of A made durable, keyframe kf, then $REGION MiB of B, never flushed, shipped"
  echo "dirty in the page cache of the node: $(awk '/^Dirty:/ { print int($2 / 1024) }' /proc/meminfo) MiB"
  # Synced, or it would go the way of the B.
  echo "vol=$vol" >"$STATE" && sync "$STATE"
  echo "kill the node now"
  ;;
after)
  # shellcheck source=/dev/null
  . "$STATE"
  # Before the volume can be staged again: hostpath serves it only once attached below.
  if [ "${FRESH:-}" = 1 ]; then
    sudo rm -rf "/var/lib/backreel/volumes/$vol"
    echo "all the node kept of $vol removed"
  fi
  # What a driver made for it does at boot, and hostpath does not: attach the files of
  # its block volumes to loop devices again. It finds the device of a volume by the path
  # of its file in its own container. The node plugin of backreel loads ublk itself.
  hostpath="kubectl -n default exec csi-hostpathplugin-0 -c hostpath --"
  kubectl -n default wait pod/csi-hostpathplugin-0 --for=condition=Ready --timeout=300s >/dev/null
  for id in $($hostpath ls /csi-data-dir | grep -v '\.'); do
    $hostpath sh -c "[ -n \"\$(losetup -j /csi-data-dir/$id)\" ] || losetup -f /csi-data-dir/$id"
  done
  endpoint=$(kubectl -n kube-system get ds backreel-csi-node -o jsonpath='{..env[?(@.name=="AWS_ENDPOINT_URL_S3")].value}')
  until curl -s -m 2 -o /dev/null "$endpoint"; do sleep 1; done
  kubectl -n "$NS" wait pod/writer --for=condition=Ready --timeout=600s >/dev/null
  echo "after the restart, not A on the disk: $(($(not_a writer) >> 20)) MiB of $REGION"
  # A consistent point past the loss, then the disk as it is there.
  on writer "head -c 4096 /dev/urandom | dd of=/dev/xvda bs=4096 seek=$((512 * 256)) oflag=direct conv=fsync status=none"
  t=$(date +%s.%N)
  disk=$(on writer "dd if=/dev/xvda bs=4M iflag=direct status=none | sha256sum | cut -c1-16")
  # Unstaged, the volume ends its journal with a STOP marker, past the instant.
  kubectl -n "$NS" delete pod writer --wait=true >/dev/null
  shipped "$vol" "$t"
  "$BACKREEL" restore-volume raw -n "$NS" --at "$(rfc3339 "$t")" --name restored --kubeconfig "$KUBECONFIG" --apply |
    grep -E '^(Keyframe|Journal)'
  pod reader restored | kubectl -n "$NS" apply -f - >/dev/null
  kubectl -n "$NS" wait pod/reader --for=condition=Ready --timeout=300s >/dev/null
  echo "restored at $(rfc3339 "$t"), not A: $(($(not_a reader) >> 20)) MiB of $REGION"
  restored=$(on reader "dd if=/dev/xvda bs=4M iflag=direct status=none | sha256sum | cut -c1-16")
  echo "sha256 of the disk $disk, of the volume restored $restored"
  if [ "$disk" != "$restored" ]; then
    echo "restore across the loss of the node: NOT the disk"
    exit 1
  fi
  echo "restore across the loss of the node: the disk itself"
  kubectl delete namespace "$NS" --wait=false >/dev/null
  ;;
*)
  echo "usage: node-crash.sh before|after" >&2
  exit 2
  ;;
esac
