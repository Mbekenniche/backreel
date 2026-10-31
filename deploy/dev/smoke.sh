#!/usr/bin/env bash
# Checks that the cluster has what the block journal needs: a volume in block mode, a
# VolumeSnapshot of it, and a new volume made from that snapshot that holds the same data.
# Writes 16 MiB of random data, snapshots, restores, compares the checksums, cleans up.
set -euo pipefail
export KUBECONFIG=${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}
NS=backreel-smoke
CLASS=${CLASS:-csi-hostpath-sc}
SNAPCLASS=${SNAPCLASS:-csi-hostpath-snapclass}

trap 'kubectl delete namespace "$NS" --ignore-not-found --wait=false >/dev/null' EXIT

# A pod that runs a shell command against the block volume of a claim.
pod() {
  cat <<EOF
apiVersion: v1
kind: Pod
metadata: {name: $1, namespace: $NS}
spec:
  restartPolicy: Never
  containers:
    - name: c
      image: busybox:1.37
      command: [sh, -c, "$3"]
      volumeDevices: [{name: d, devicePath: /dev/xvda}]
  volumes: [{name: d, persistentVolumeClaim: {claimName: $2}}]
EOF
}

claim() {
  cat <<EOF
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: $1, namespace: $NS}
spec:
  storageClassName: $CLASS
  volumeMode: Block
  accessModes: [ReadWriteOnce]
  resources: {requests: {storage: 256Mi}}
$2
EOF
}

finished() {
  kubectl -n "$NS" wait "pod/$1" --for=jsonpath='{.status.phase}'=Succeeded --timeout=180s >/dev/null
  kubectl -n "$NS" logs "$1"
}

kubectl create namespace "$NS" >/dev/null
{
  claim original ""
  echo ---
  pod writer original "dd if=/dev/urandom of=/dev/xvda bs=1M count=16 conv=fsync 2>/dev/null && head -c 16777216 /dev/xvda | md5sum"
} | kubectl apply -f - >/dev/null
WRITTEN=$(finished writer)

kubectl apply -f - >/dev/null <<EOF
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshot
metadata: {name: snap, namespace: $NS}
spec:
  volumeSnapshotClassName: $SNAPCLASS
  source: {persistentVolumeClaimName: original}
EOF
kubectl -n "$NS" wait volumesnapshot/snap --for=jsonpath='{.status.readyToUse}'=true --timeout=120s >/dev/null

{
  claim restored "  dataSource: {apiGroup: snapshot.storage.k8s.io, kind: VolumeSnapshot, name: snap}"
  echo ---
  pod reader restored "head -c 16777216 /dev/xvda | md5sum"
} | kubectl apply -f - >/dev/null
RESTORED=$(finished reader)

echo "written:  $WRITTEN"
echo "restored: $RESTORED"
[ "$WRITTEN" = "$RESTORED" ] && echo "block volume, snapshot and restore: ok"
