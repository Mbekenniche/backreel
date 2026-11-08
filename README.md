# backreel

[![checks](https://github.com/Mbekenniche/backreel/actions/workflows/checks.yaml/badge.svg)](https://github.com/Mbekenniche/backreel/actions/workflows/checks.yaml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

Point-in-time recovery for Kubernetes. backreel records every change to a cluster, its objects and
the blocks of its volumes, and restores them as they were at any second. No scheduled backups, and
no access to etcd.

> backreel is pre-release: the history formats and the command line may still change.

## Why

Backup tools restore to the moments of their scheduled backups. History tools see every change but
restore nothing. Cloud providers cap how often a disk can be snapshotted, so snapshots alone cannot
reach the second.

backreel keeps the history the way a video does: a complete state at intervals, a *keyframe*, then
every change in between.

| | Keyframe | Changes | Restored to |
|---|---|---|---|
| Objects | The full state of every resource, every 10 minutes | Every watch event | The second |
| Volumes | A `VolumeSnapshot` of the real disk | Every block write, journaled | The last flush before T |

The history leaves the cluster as it is written, for an S3 bucket under Object Lock: deleting the
cluster does not delete its past.

## How it works

```mermaid
flowchart LR
  api[API server] -- watch --> rec[backreel record]
  pod[Pod] --> ublk["/dev/ublkbN"] --> agent[backreel-agent] --> disk[(Real disk)]
  rec -- segments --> s3[(S3, Object Lock)]
  agent -- journal segments --> s3
  s3 --> rst[backreel restore<br/>backreel restore-volume] --> api
```

- **Object recorder** (Go). Watches every resource type, CRDs included, through the Kubernetes API,
  and writes the events to compressed segments. When the API server has compacted past it
  (`410 Gone`), it lists again and marks a gap: a gap is never shown as a quiet period.
- **Block journal agent** (Rust). Serves each volume to its pod as a
  [ublk](https://docs.kernel.org/block/ublk.html) device stacked on the real disk, and journals
  every write. Each flush marks a consistent point. If the agent dies, the kernel holds the disk
  and a new agent takes it over, with no acknowledged write lost.
- **CSI driver** (Go). Wraps the cluster's own CSI driver: provisioning, attachment and snapshots
  are relayed to it, and the node plugin runs an agent on each volume. Snapshots become keyframes
  without freezing writes.
- **Restorer**. Rebuilds the state at T from the last keyframe and the changes after it. A volume
  is restored into a new claim; the source is left as is.

## Requirements

- Go 1.27 and a stable Rust toolchain to build.
- Objects: any cluster reachable through its API.
- Volumes: Linux nodes with kernel 6.0 or later and the `ublk_drv` module
  (`linux-modules-extra-$(uname -r)` on Ubuntu), and a CSI driver with block volumes and snapshots.
- An S3-compatible bucket, with Object Lock and a default retention.

## Objects

```sh
go build -o bin/backreel ./cmd/backreel
bin/backreel keygen -o backreel.key     # prints the public key that encrypts the Secrets
bin/backreel record --context my-cluster --age-recipient age1... --to s3://bucket/prefix
```

`record` runs until stopped. Read the history without a cluster:

```sh
bin/backreel history deploy/api -n prod --since 1h --from s3://bucket/prefix
bin/backreel at 14:32:07 -n prod --from s3://bucket/prefix
bin/backreel diff 14:30:00 14:32:07 -n prod --from s3://bucket/prefix
```

Restore a namespace:

```sh
bin/backreel restore -n prod --at 10s --context my-cluster           # plan, diff and dry run
bin/backreel restore -n prod --at 10s --context my-cluster --apply   # writes, after a typed yes
```

- Instants are written `2026-10-27T14:32:07Z`, `14:32:07` (today, local time) or `10s` (ago).
- `restore` never falls back to the current context: it takes `--context` or `--kubeconfig`.
- Only top-level objects are recreated (a Deployment, not its ReplicaSets or Pods), in dependency
  order and without their system fields. Objects created after T are kept, or deleted with `--prune`.
- Secrets are encrypted with [age](https://age-encryption.org) before they are written, and not
  recorded at all without a public key. Reading or restoring them takes the private key:
  `--age-identity backreel.key` or `$BACKREEL_AGE_IDENTITY`.
- Without `--to`, the history stays in `./backreel-history`. `record` warns when the bucket has no
  Object Lock or no default retention.

## Volumes

Claims of the `backreel` storage class are journaled. A `VolumeSnapshot` of such a claim is a
keyframe. To restore the claim `data` as it was at 14:32:07:

```sh
bin/backreel restore-volume data -n prod --at 14:32:07 --context my-cluster          # plan and dry run
bin/backreel restore-volume data -n prod --at 14:32:07 --context my-cluster --apply  # makes data-at-…-143207
```

The command picks the latest keyframe that restores T and makes a new claim from it. An instant
that no keyframe restores is refused.

A claim can also be made by hand, from a keyframe, with the annotation
`backreel.dev/restore-at: "2026-11-08T14:32:07Z"`. Without the annotation, and for a clone of a
volume in use, the new volume holds the first consistent point after the copy, never a copy cut
while the disk was being written.

There is no release image yet: [`deploy/dev`](deploy/dev) builds the driver and deploys it on k3s,
over csi-driver-host-path.

## Guarantees

- **Precision.** Objects: the second. Volumes: the last flush before T.
- **Consistency.** A restored volume is crash-consistent: what the application would find after a
  power cut at T.
- **Data loss.** At most what had not yet reached the bucket: a few seconds.
- **No silent approximation.** A volume with no data source is flagged before the restore, and an
  instant the history cannot serve is refused.

These are tested end to end with PostgreSQL under `pgbench` and a witness table written every
100 ms. Across 510 restores at random instants and 5 kills of the agent, every acknowledged row
was there, none written after T, and `pg_amcheck` found nothing. After a node lost power with
unflushed writes, the restored volume was the disk, byte for byte. The scripts are in
[`agent/scripts`](agent/scripts) and [`deploy/dev`](deploy/dev).

## Performance

The journal doubles every write. On a laptop VM, with the journal on the same disk as the data,
PostgreSQL ran at 1,992 transactions per second on a journaled disk, 3,708 on the same ublk disk
without the journal, and 5,474 on the VM's own disk. Setup, method and where the time goes:
[`agent/MEASURES.md`](agent/MEASURES.md).

## Limitations

- Developed and tested on k3s; not yet run on a managed cloud cluster.
- Objects and volumes are restored by separate commands.
- No retention: journals and keyframes stay in the bucket until removed.
- A volume is served from one node at a time: multi-node access modes are refused, and volumes
  cannot be expanded.

## Repository

| Path | |
|---|---|
| [`cmd/backreel`](cmd/backreel) | The command line: record, read, restore |
| [`cmd/backreel-csi`](cmd/backreel-csi) | The CSI driver: controller and node plugin |
| [`agent`](agent) | The block journal agent and the replay tool (Rust) |
| [`internal`](internal) | Go packages: recorder, history, restore, S3, encryption, driver |
| [`deploy/dev`](deploy/dev) | Development manifests and end-to-end tests |

## License

Apache-2.0. See [LICENSE](LICENSE).
