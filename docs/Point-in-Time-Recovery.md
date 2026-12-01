# Point-in-Time Recovery (PITR)

- [Overview](#overview)
- [Prerequisites](#prerequisites)
- [Cassandra `archive_command` setup](#cassandra-archive_command-setup)
- [Operator contract: `RESTORE_MAPPING` and the `pitr` block](#operator-contract-restore_mapping-and-the-pitr-block)
- [`snapshot_time` as a PITR-capable flag](#snapshot_time-as-a-pitr-capable-flag)
- [Point-in-time semantics](#point-in-time-semantics)
- [`target_timestamp` format](#target_timestamp-format)
- [Object storage layout](#object-storage-layout)
- [Volume requirement](#volume-requirement)
- [Monitoring](#monitoring)
- [Capacity sizing](#capacity-sizing)
- [Go client regeneration](#go-client-regeneration)
- [Rollout steps](#rollout-steps)
- [Open questions](#open-questions)
- [Runbook: PITR Replay Failure](#runbook-pitr-replay-failure)

## Overview

Point-in-time recovery (PITR) restores a Cassandra cluster to an arbitrary point in time, not only to the moment a
snapshot was taken. It combines the SSTables of a regular Medusa backup with the commitlog segments that Medusa
archived continuously after that backup.

Use PITR when the snapshot cadence is too coarse for your recovery point objective, for example to recover from
logical data corruption or an accidental bulk delete at a known time.

PITR is available only when Medusa runs as the gRPC service (for example in Kubernetes). CLI-invoked Medusa commands
do not support it. It has two components:

- **Archiver thread:** runs inside the Medusa gRPC server when `pitr.enabled = true`. It uploads the commitlog
  segments that Cassandra finalizes to object storage.
- **Restore entrypoint:** runs in the `medusa-restore` initContainer after the SSTables are restored. It downloads the
  archived segments and writes the `commitlog_archiving.properties` that makes Cassandra replay them up to the target
  time on startup.

PITR is disabled by default. With `pitr.enabled = false` the existing backup, restore and purge commands behave as
before. The `[pitr]` settings and their defaults are documented in [`medusa-example.ini`](../medusa-example.ini).

The full design is in the [PITR design document](superpowers/specs/pitr-design-doc.md).

## Prerequisites

Before enabling PITR in Medusa:

- Run Medusa in gRPC mode (sidecar plus restore initContainer in Kubernetes).
- Make sure the Cassandra commitlog directory, `commitlog_spool_dir` and `commitlog_staging_dir` are all on the same
  persistent Cassandra data volume, shared by the Cassandra container and the Medusa sidecar. See
  [Volume requirement](#volume-requirement).
- Make sure Cassandra uses an `archive_command` that links finalized segments into `commitlog_spool_dir`. See the next
  section.
- Size object storage for the commitlog volume. See [Capacity sizing](#capacity-sizing).
- Run `medusa purge` regularly. Archived commitlogs are only removed by purge.
- Regenerate the Go client of the k8ssandra-operator. See [Go client regeneration](#go-client-regeneration).

## Cassandra `archive_command` setup

Cassandra must run `archive_command` for every finalized commitlog segment. The entry in
`commitlog_archiving.properties` must create a hardlink in `commitlog_spool_dir`:

```properties
archive_command=/bin/ln %path /var/lib/cassandra/commitlog_spool_dir/%name
```

When `pitr.enabled = true`, the Medusa restore initContainer generates this file in the Cassandra config directory on
every pod startup, with `archive_command` derived from `commitlog_spool_dir`. Make sure Cassandra's `archive_command`
points to the configured `commitlog_spool_dir`.

Hardlinks cannot cross filesystem boundaries, so the spool directory and the Cassandra commitlog directory must be on
the same filesystem (same volume). If they are not, Medusa crashes at startup with a `RuntimeError` that names both
directories and asks to mount them on the same volume. A commitlog directory that does not exist yet is not an error.

## Operator contract: `RESTORE_MAPPING` and the `pitr` block

PITR restores are driven by the operator (k8ssandra-operator). This section describes only what is needed to
understand the contract.

- `PreparePitrRestore` is a Medusa gRPC RPC. The operator sends the `targetTimestamp` and the `datacenter` to
  restore. The RPC returns `nodeBaseBackups`, a map of `{fqdn: backup_name}` with the base backup of every node, and
  `targetTimestamp`, the request value unchanged. It fails if any node has no eligible base backup. It does not start
  any restore and is safe to retry.
- `GetHostMap` is an operator-side Go function in the k8ssandra-operator. It is not a Medusa gRPC RPC. It computes
  `in_place` and `host_map` from the Kubernetes StatefulSet topology and the backup node list.
- The operator assembles the final `RESTORE_MAPPING` JSON by combining the `host_map` from `GetHostMap` with the `pitr`
  block built from the `PreparePitrRestore` response. `pitr.target_timestamp` is the original job timestamp string.
- The same `RESTORE_MAPPING` JSON is set on every pod's `medusa-restore` initContainer.
- Each pod reads its own entry using its `fqdn`. `pitr.node_backups[fqdn]` selects the correct base backup for the
  node.

```json
{
  "in_place": true,
  "host_map": {
    "node1.fqdn": {"source": ["node1.fqdn"], "seed": false},
    "node2.fqdn": {"source": ["node2.fqdn"], "seed": false},
    "node3.fqdn": {"source": ["node3.fqdn"], "seed": false}
  },
  "pitr": {
    "target_timestamp": "1721000000.0",
    "node_backups": {
      "node1.fqdn": "backup-20240715-node1",
      "node2.fqdn": "backup-20240715-node2",
      "node3.fqdn": "backup-20240715-node3"
    }
  }
}
```

A regular (non-PITR) restore has no `pitr` key and is unchanged.

A mapping with a `pitr` block works whether or not `pitr.enabled` is set. With `pitr.enabled = false` (or no `[pitr]`
section), the initContainer writes only the replay settings and no `archive_command`. This includes out-of-place
restores, where the target replays the segments of the mapped source node.

## `snapshot_time` as a PITR-capable flag

`node_backup.snapshot_time is not None` is the storage-readable signal that a backup is PITR-capable. The operator
can read it from object storage metadata to gate PITR restores, without access to the control-plane PITR
configuration (`k8ssandraCluster.spec.medusa.pitr.enabled`), which is not available to data-plane DCs and out-of-place
disaster restores.

Backups taken while `pitr.enabled = false` carry no `snapshot_time` and cannot be PITR bases. There is no fallback to
the backup start time.

## Point-in-time semantics

`restore_point_in_time` is a mutation-timestamp cutoff (the CQL write timestamp), not a wall-clock receive-time
cutoff. Cassandra filters replayed mutations by the timestamp embedded in each mutation: the client-supplied CQL
`USING TIMESTAMP` value, or the coordinator's clock when the write was processed.

- A write with a backdated CQL `USING TIMESTAMP` before the cutoff is replayed.
- A write with a future-dated CQL timestamp after the cutoff is suppressed, even if it was acknowledged before the
  target time.

Take this into account when your application sets custom CQL timestamps.

**TTL caveat:** replaying a commitlog does not resurrect cells whose TTL has expired. A cell that was live at the
target timestamp may have since expired and will appear dead when the restored cluster is queried. This is a known
limitation, not a Medusa-specific issue (see [Open questions](#open-questions)).

## `target_timestamp` format

The target time is a string. Use either:

- Unix epoch seconds as a decimal string, for example `1721046600.5`.
- An ISO-8601 / RFC3339 datetime, for example `2024-07-15T12:30:00.500Z`.

A value without a timezone offset is interpreted as UTC. Both examples above produce the same cutoff. Fractions of a
second are truncated (never rounded) to milliseconds, and the cutoff is written to Cassandra as
`restore_point_in_time=2024:07:15 12:30:00.500` (UTC).

The operator sends the `targetTimestamp` to `PreparePitrRestore`, which echoes it back unchanged, and puts the original
job string in `RESTORE_MAPPING.pitr.target_timestamp`. A value that cannot be parsed makes the restore fail before any
data is touched.

## Object storage layout

Archived commitlog segments are stored next to the backups, in the same bucket and under the same prefix, so no new
bucket or credential is needed:

```text
<prefix>/<fqdn>/commitlogs/CommitLog-6-1234567890123.log
<prefix>/<fqdn>/commitlogs/CommitLog-6-1234567890456.log
```

Segment filenames are the ones Cassandra gave them.

## Volume requirement

`commitlog_spool_dir` and `commitlog_staging_dir` must be on the Cassandra persistent data volume
(`/var/lib/cassandra` by default). That volume is shared by the Cassandra container and the Medusa sidecar. The
spool needs to be on the same filesystem as the Cassandra commitlog directory because of the hardlinks.

**Spool exhaustion:** a segment is removed from the spool right after it is uploaded, so the spool only accumulates
segments whose upload failed. The disk can only fill up if upload failures persist long enough for Cassandra to archive
faster than Medusa can drain. Medusa logs the upload errors at `ERROR` on each tick and `pendingCount` keeps rising.
The spool drains by itself once the storage problem is resolved.

## Monitoring

Use the `GetCommitLogArchiveStatus` RPC on each pod. It returns:

| Field | Meaning |
| --- | --- |
| `running` | `true` while the archiver thread is running; `false` when PITR is disabled |
| `lastUploadTime` | Unix epoch seconds of the last upload; `0` if never uploaded |
| `pendingCount` | Segments in the spool not yet uploaded |
| `intervalSeconds` | Archiver drain interval |
| `status` | `IN_PROGRESS` while the archiver is running, `FAILED` if it stopped unexpectedly |
| `lastError` | Non-empty when the last archiver tick ended with an error |

Alert on:

- `pendingCount` above your threshold for a sustained period (uploads are failing).
- `running = false`.
- `status = FAILED` (the archiver stopped unexpectedly).

## Capacity sizing

Commitlog segments are typically 32 to 256 MB. At a 1 GB/s aggregate write rate across all nodes, approximately 86 TB
of raw commitlog data accumulates in object storage per day. Size object storage accordingly and set a purge window
that matches the recovery points you need to keep. See section 6.1 of the
[design document](superpowers/specs/pitr-design-doc.md).

## Go client regeneration

The new RPCs, `GetCommitLogArchiveStatus` and `PreparePitrRestore`, are additive and do not change existing messages.
The k8ssandra-operator must regenerate its Go stubs from the updated `medusa.proto` (using `protoc` with the `grpc-go`
plugin) to be able to call them. See section 4.10 of the [design document](superpowers/specs/pitr-design-doc.md).

## Rollout steps

1. Deploy with the default `pitr.enabled = false`. Verify there is no behaviour change in production.
2. Enable PITR in a non-production environment. Confirm that the archiver uploads segments with
   `GetCommitLogArchiveStatus`.
3. Test a PITR restore on a non-production cluster.
4. Enable PITR in production with a purge window large enough to retain all desired recovery points.

### Go/no-go checklist for enabling PITR in production

- [ ] Merged with `pitr.enabled = false` default. No behaviour change seen.
- [ ] Enabled in non-production. Archiver uploads confirmed with `GetCommitLogArchiveStatus`.
- [ ] PITR restore tested on a non-production cluster.
- [ ] Open questions 2 and 3 resolved ([PITR-15](https://github.com/thelastpickle/cassandra-medusa/issues/1034)).
- [ ] Purge window large enough to keep all wanted recovery points.
- [ ] Operator side (`k8ssandra-operator`) work done. Tracked in the separate operator design doc. Out of scope here.

## Open questions

1. **Commitlog segments and TTL data:** replaying a commitlog does not resurrect cells whose TTL has expired.
   Cassandra evaluates liveness against the current clock at query time, so a cell that was live at the target
   timestamp may have expired and appear dead in the restored cluster. This is a known limitation and remains open.
2. **Time resolution for restores:** which resolution does Cassandra support for `restore_point_in_time`?
   Resolved by [PITR-15](https://github.com/thelastpickle/cassandra-medusa/issues/1034): Cassandra compares in
   microseconds and the cutoff is inclusive (a write exactly at the restore point is kept). The `.SSS` form
   (`yyyy:MM:dd HH:mm:ss.SSS`) is accepted by Apache Cassandra, DSE 6.8.44+ and HCD 2.0+, so Medusa writes
   millisecond precision.
3. **Are timestamps stored in UTC in commit logs?** Resolved by
   [PITR-15](https://github.com/thelastpickle/cassandra-medusa/issues/1034): `restore_point_in_time` is always parsed
   as GMT/UTC, regardless of the JVM timezone.

PITR-15 also found that `restore_command` is required whenever `restore_directories` is set (Cassandra otherwise fails
to start with a `NullPointerException`). Medusa always writes it.

## Runbook: PITR Replay Failure

Use this runbook when Cassandra fails to start after commitlog replay: the pod readiness probe fails, or the Cassandra
logs show replay errors.

A single Cassandra crash during replay is not one of these cases. The segments already moved into the commitlog
directory stay there until the replay has been applied and flushed, and the restarted container replays them on its
own. Intervene only when Cassandra fails repeatedly or its logs name a replay error.

### Path (a): Rollback to base snapshot

Use it when segments are corrupted, missing, or unrecoverable.

1. Inspect the Cassandra logs on the failing pod to confirm the replay error, for example a `CommitLogReplayer`
   exception, a missing segment file, or a checksum mismatch.
2. Trigger a standard (non-PITR) restore of the base snapshot with a fresh `RESTORE_KEY`, or update `RESTORE_MAPPING`
   without the `pitr` block.
3. The rolling restart proceeds and the base snapshot is restored. With archiving enabled, the initContainer resets the
   staging directory and writes archiving-only `commitlog_archiving.properties`.
4. With archiving disabled or unset, the initContainer blanks any stale replay settings and clears the staging
   directory when those settings are present.
5. The cluster is operational at the base snapshot point in time. Plan a later PITR attempt once the segment gap is
   resolved (re-archive, or accept the data loss window).

### Path (b): Retry with an adjusted target timestamp

Use it when the target fell in a gap where archiving was not yet active, or segments were not yet uploaded.

1. Inspect `GetCommitLogArchiveStatus` on each pod and compare `lastUploadTime` against the original
   `target_timestamp` to identify nodes with no segments in that window.
2. Choose an earlier `target_timestamp` that falls within the verified archiving coverage window.
3. Call `PreparePitrRestore` with the adjusted timestamp. The RPC returns updated per-node base backup names.
4. Assemble a new `RESTORE_MAPPING` JSON (from `GetHostMap` and the new `PreparePitrRestore` response) and update the
   `CassandraDatacenter` spec accordingly, with a new `RESTORE_KEY`.
5. The rolling restart proceeds as normal. The restore entrypoint is idempotent and downloads the segments again into
   the staging directory.

### Decision guide

| Symptom | Recommended path |
| --- | --- |
| Cassandra logs show a missing or unreadable segment file, or a `CommitLogReplayer` exception | (a) Rollback: the segment cannot be recovered by retrying |
| Cassandra logs show a `restore_point_in_time` parsing error | (b) Retry: make sure `restore_point_in_time` in `commitlog_archiving.properties` matches `yyyy:MM:dd HH:mm:ss.SSS` in UTC (for example `2024:07:15 12:30:00.500`) |
| `GetCommitLogArchiveStatus` shows `lastUploadTime` after `target_timestamp` on all nodes | (b) Retry with an earlier timestamp |
| Segment gap confirmed (archiver was not running at snapshot time) | (a) Rollback, then enable the archiver before the next snapshot |
