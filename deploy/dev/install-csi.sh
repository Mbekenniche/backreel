#!/usr/bin/env bash
# Installs in a k3s cluster what the block journal builds on: the VolumeSnapshot CRDs and
# controller, the hostpath CSI driver (the test driver that backreel wraps) and its
# storage class. Versions pinned.
#
# Runs on the node, after k3s itself:
#   curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION="v1.36.5+k3s1" sh -s - --disable traefik --write-kubeconfig-mode 644
set -euo pipefail
export KUBECONFIG=${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}
SNAPSHOTTER=v8.7.0
HOSTPATH=v1.19.0

kubectl kustomize "https://github.com/kubernetes-csi/external-snapshotter/client/config/crd?ref=$SNAPSHOTTER" | kubectl apply -f -
kubectl kustomize "https://github.com/kubernetes-csi/external-snapshotter/deploy/kubernetes/snapshot-controller?ref=$SNAPSHOTTER" |
  kubectl -n kube-system apply -f -
kubectl -n kube-system rollout status deploy/snapshot-controller --timeout=180s

rm -rf /tmp/csi-driver-host-path
git clone -q --depth 1 --branch "$HOSTPATH" https://github.com/kubernetes-csi/csi-driver-host-path /tmp/csi-driver-host-path
/tmp/csi-driver-host-path/deploy/kubernetes-latest/deploy.sh
kubectl apply -f "$(dirname "$0")/csi-hostpath-sc.yaml"
