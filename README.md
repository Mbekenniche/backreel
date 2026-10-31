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

## Status

**Phase 0 — foundations**

- [x] Repository, license, guardrails against secrets, CI
- [x] A ublk prototype: PostgreSQL on a userspace block device, recovered after its daemon was killed

Next: the object recorder, then the block journal.

## License

Apache-2.0. See [LICENSE](LICENSE).
