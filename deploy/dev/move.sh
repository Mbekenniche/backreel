#!/usr/bin/env bash
# Moves a volume to a node that never served it, and restores it across the move. On a
# raw volume src, 64 MiB of A, then a keyframe while S is written over them. The volume
# vol is made from that keyframe, so restored when first served, then gets 64 MiB of B.
# Its pod gone, everything the node keeps of vol is removed, as on a node that never saw
# it, and a pod uses vol again: B must be there, not S, which a restore done again would
# bring back. Then C, durable, elsewhere on vol, and vol restored at that instant from a
# keyframe taken before the move must be vol itself: its journal went on across the move.
# Runs on the node, with the backreel command of build-csi.sh: move.sh
set -euo pipefail
export KUBECONFIG=${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}
BACKREEL=${BACKREEL:-$HOME/bin/backreel}
NS=backreel-move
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

keyframe() {
  kubectl -n "$NS" apply -f - >/dev/null <<EOF
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata: {name: $1}
spec:
  volumeSnapshotClassName: backreel
  source: {persistentVolumeClaimName: $2}
EOF
  kubectl -n "$NS" wait "volumesnapshot/$1" --for=jsonpath='{.status.readyToUse}'=true --timeout=120s >/dev/null
}

on() { kubectl -n "$NS" exec "$1" -- bash -c "$2"; }
up() { pod "$1" "$2" | kubectl -n "$NS" apply -f - >/dev/null && kubectl -n "$NS" wait "pod/$1" --for=condition=Ready --timeout=300s >/dev/null; }
down() { kubectl -n "$NS" delete pod "$1" --wait=true >/dev/null; }
fill() { on "$1" "tr '\\0' $2 </dev/zero | head -c ${REGION}M | dd of=/dev/xvda bs=1M iflag=fullblock oflag=direct conv=fsync status=none"; }
# The bytes of the region that are not $2, read past every cache.
not() { on "$1" "dd if=/dev/xvda bs=1M count=$REGION iflag=direct status=none | tr -d $2 | wc -c"; }
sha() { on "$1" "dd if=/dev/xvda bs=4M iflag=direct status=none | sha256sum | cut -c1-16"; }
handle() { kubectl get pv "$(kubectl -n "$NS" get pvc "$1" -o jsonpath='{.spec.volumeName}')" -o jsonpath='{.spec.csi.volumeHandle}'; }

kubectl create namespace "$NS" >/dev/null
claim src "" | kubectl -n "$NS" apply -f - >/dev/null
up w0 src
fill w0 A
# S written over A all along the keyframe: restored from it, vol gets some of it.
on w0 "while [ ! -e /tmp/stop ]; do tr '\\0' S </dev/zero | head -c 4M | dd of=/dev/xvda bs=1M seek=\$((RANDOM % $REGION / 4 * 4)) iflag=fullblock oflag=direct conv=fsync status=none; done" &
writer=$!
keyframe kf-src src
on w0 "touch /tmp/stop"
wait "$writer"

claim vol "dataSource: {apiGroup: snapshot.storage.k8s.io, kind: VolumeSnapshot, name: kf-src}" | kubectl -n "$NS" apply -f - >/dev/null
up w1 vol
echo "vol restored from kf-src: not A $(($(not w1 A) >> 10)) KiB of the region (S from the source)"
fill w1 B
keyframe kf-vol vol
down w1
vol=$(handle vol)
sudo rm -rf "/var/lib/backreel/volumes/$vol"
echo "vol $vol: B written, keyframe kf-vol, pod gone, all the node kept of it removed"

up w2 vol
moved=$(not w2 B)
echo "after the move, not B: $((moved >> 10)) KiB of the region"
on w2 "head -c 4096 /dev/urandom | dd of=/dev/xvda bs=4096 seek=$((512 * 256)) oflag=direct conv=fsync status=none"
t=$(date +%s.%N)
disk=$(sha w2)
down w2
at=$(date -u -d "@$t" +%Y-%m-%dT%H:%M:%S.%6NZ)
# The journal of vol past the instant, in the bucket: the STOP of its unstage.
sleep 8
"$BACKREEL" restore-volume vol -n "$NS" --at "$at" --name back --kubeconfig "$KUBECONFIG" --apply | grep -E '^Keyframe'
up reader back
restored=$(sha reader)
echo "sha256 of vol $disk, of vol restored at $at $restored"
if [ "$moved" -ne 0 ] || [ "$disk" != "$restored" ]; then
  echo "move: failed (left for a look: kubectl delete namespace $NS)"
  exit 1
fi
echo "move: ok"
kubectl delete namespace "$NS" --wait=false >/dev/null
