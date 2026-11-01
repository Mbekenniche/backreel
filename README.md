# backreel

Restore a Kubernetes cluster, objects and volumes, as it was at any second. No scheduled backups,
no access to etcd, and it works on EKS, GKE and AKS.

## Why

- Backup tools restore only to the moments of their scheduled backups.
- History tools see every change, but restore nothing.
- Cloud providers cap how often a disk can be snapshotted, so their APIs cannot reach the second.

Two rules hold the project together:

- **No access to etcd.** Everything goes through the Kubernetes API, so managed clusters work too.
- **Every restore states its real precision.** A volume with no data is flagged before the restore,
  and a gap in the history is never shown as a quiet period.

## Try it

```sh
go build -o bin/backreel ./cmd/backreel
bin/backreel keygen -o backreel.key            # prints the public key that encrypts the Secrets
bin/backreel record --context my-dev-cluster --age-recipient age1...   # until Ctrl-C
bin/backreel history deploy/api -n prod
bin/backreel at 14:32:07 -n prod
bin/backreel diff 14:30:00 14:32:07 -n prod
bin/backreel restore -n prod --at 10s --context my-dev-cluster   # plan and dry run; --apply writes
bin/backreel restore-volume data -n prod --at 14:32:07 --context my-dev-cluster   # CSI driver: a new claim, data left as is
```

Secrets are encrypted with [age](https://age-encryption.org) before they are written, and are not
recorded at all without a public key. Reading or restoring them takes the private key:
`--age-identity backreel.key`.

With `--to s3://bucket/prefix`, `record` sends each closed segment to an S3-compatible bucket and
keeps no copy; the other commands read it back with `--from s3://bucket/prefix`. Give the bucket
Object Lock and a default retention, so that deleting the cluster, or the history, is not possible:
`record` warns when it has neither.

## Status

**Phase 0 — foundations**

- [x] Repository, license, guardrails against secrets, CI
- [x] A ublk prototype: PostgreSQL on a userspace block device, recovered after its daemon was killed

**Phase 1 — the object recorder**

- [x] Every resource recorded through the API: keyframes, events, gaps
- [x] `history`, `at` and `diff` read the history without a cluster
- [x] A namespace restored as it was, after a dry run and a diff
- [x] Secrets encrypted before they are written
- [x] The history sent to S3, under Object Lock

**Phase 2 — the block journal, outside Kubernetes**

- [x] An agent that serves a ublk disk and journals every write, with a consistent point at each flush
- [x] A replay tool that rebuilds the disk at an instant, from snapshots taken under load and the journal
- [x] A witness test: PostgreSQL under load, rebuilt at random instants, with no row after the instant
      and no corruption
- [x] The agent killed with `-9` under load: a new agent takes the disk over in under a second, and no
      acknowledged write is lost
- [x] Hundreds of restores at random instants: 510 across 5 kills, and not one acknowledged write lost
- [x] Measures: latency, throughput, journal size per hour ([report](agent/MEASURES.md)). With its
      journal, a disk keeps 54% of the throughput it has without; the report says where the rest goes

**Phase 3 — the block journal in Kubernetes**

- [x] The agent on a real disk, its journal cut into segments
- [x] A CSI driver that wraps the real one and stacks the agent on each volume. Under pgbench, the agent
      killed twice and the node plugin restarted are pauses under a second: no failed transaction, no
      acknowledged row lost
- [x] The segments sent to S3, with a `VolumeSnapshot` as keyframe. A disk rebuilt from a snapshot taken
      under load and the segments of the bucket is the same, byte for byte, as the disk itself
- [x] A volume restored as it was at any instant, from a claim made from a keyframe with the annotation
      `backreel.dev/restore-at`. Twelve instants drawn at random under pgbench: every acknowledged row
      there, none written after, every database sound
- [x] `backreel restore-volume CLAIM --at T`: the latest keyframe that restores T is picked, and the new
      claim made from it. An instant no keyframe restores is refused, by the command and, for a claim
      made by hand, when its volume is created
- [x] A claim made from a keyframe without an instant, or a clone of a volume in use, holds the first
      consistent point after the copy, not the copy cut while the disk was written
- [x] The node lost under writes that were never flushed: the volume restored past the loss is the disk,
      byte for byte, and not what the journal had shipped of those writes
- [ ] The demo on a real cloud cluster

## License

Apache-2.0. See [LICENSE](LICENSE).
