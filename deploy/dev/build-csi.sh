#!/usr/bin/env bash
# Builds the image of the CSI driver and loads it into the k3s of the Lima VM: backreel-csi
# cross-compiled on the Mac, backreel-agent built in the VM (ublk is Linux only), the image
# built by the docker of the Mac, then imported into the containerd of k3s. The backreel
# command goes to ~/bin of the VM, for the scripts that run there.
set -euo pipefail
cd "$(dirname "$0")/../.."
VM=${VM:-backreel}
ARCH=${ARCH:-arm64}
IMAGE=${IMAGE:-backreel-csi:dev}
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT

GOOS=linux GOARCH=$ARCH CGO_ENABLED=0 go build -trimpath \
  -ldflags "-X main.version=$(git describe --always --dirty)" -o "$out/backreel-csi" ./cmd/backreel-csi
GOOS=linux GOARCH=$ARCH CGO_ENABLED=0 go build -trimpath -o "$out/backreel" ./cmd/backreel
limactl shell --workdir / "$VM" -- bash -lc 'mkdir -p ~/bin'
limactl copy "$out/backreel" "$VM:bin/backreel"
rsync -a --delete --exclude target -e "ssh -F $HOME/.lima/$VM/ssh.config" agent/ "lima-$VM:agent-src/"
limactl shell --workdir / "$VM" -- bash -lc 'cd ~/agent-src && cargo build --release --locked --bin backreel-agent --bin backreel-replay'
for bin in backreel-agent backreel-replay; do
  limactl copy "$VM:agent-src/target/release/$bin" "$out/$bin"
done
cp deploy/dev/Dockerfile "$out/"
docker build -q --platform "linux/$ARCH" -t "$IMAGE" "$out"
docker save --platform "linux/$ARCH" "$IMAGE" | limactl shell --workdir / "$VM" -- sudo k3s ctr images import -
