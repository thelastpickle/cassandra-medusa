# Point-in-Time Recovery (PITR)

- [Overview](#overview)
- [How it works](#how-it-works)
- [Prerequisites](#prerequisites)
- [Configuration reference](#configuration-reference)
- [Cassandra `archive_command` setup](#cassandra-archive_command-setup)
- [Volume requirement](#volume-requirement)
- [How a backup is marked as PITR-capable](#how-a-backup-is-marked-as-pitr-capable)
- [Performing a PITR restore](#performing-a-pitr-restore)
- [What the k8ssandra-operator does: `RESTORE_MAPPING` and the `pitr` block](#what-the-k8ssandra-operator-does-restore_mapping-and-the-pitr-block)
- [`target_timestamp` format](#target_timestamp-format)
- [Point-in-time semantics](#point-in-time-semantics)
- [Object storage layout](#object-storage-layout)
- [Purging commitlogs](#purging-commitlogs)
- [Monitoring](#monitoring)
- [Capacity sizing](#capacity-sizing)
- [Go client regeneration](#go-client-regeneration)
- [Rollout steps](#rollout-steps)
- [Known limitations](#known-limitations)
- [Open questions](#open-questions)
- [Runbook: PITR Replay Failure](#runbook-pitr-replay-failure)

## Overview

Point-in-time recovery (PITR) restores a Cassandra cluster to an arbitrary point in time, not only to the moment a
snapshot was taken. It combines the SSTables of a regular Medusa backup with the commitlog segments that Medusa
archived continuously after that backup.

Use PITR when the snapshot cadence is too coarse for your recovery point objective, for example to recover from
logical data corruption or an accidental bulk delete at a known time.

PITR is available only when Medusa runs as the gRPC service (for example in Kubernetes). CLI-invoked Medusa commands
do not support it, and `[pitr] enabled` cannot be set from a command line option. It has two components:

- **Archiver thread:** runs inside the Medusa gRPC server (the sidecar) when `pitr.enabled = true`. It uploads the
  commitlog segments that Cassandra finalizes to object storage.
- **Restore entrypoint:** runs in the `medusa-restore` initContainer after the SSTables are restored. It downloads the
  archived segments and writes the `commitlog_archiving.properties` that makes Cassandra replay them up to the target
  time on startup.

PITR is disabled by default. With `pitr.enabled = false` the existing backup, restore and purge commands behave as
before. The `[pitr]` settings and their defaults are documented in [`medusa-example.ini`](../medusa-example.ini).

PITR restore is inherently not efficient. High-write workloads result in too many commit log files, which are then
clunky to download, load and replay. The higher the write rate, and the longer the time since a proper backup, the worse
PITR performs.

The design and the reasons behind its decisions are in the
[PITR design document](superpowers/specs/pitr-design-doc.md).

## How it works

```text
 Normal operation (pitr.enabled = true)
   Cassandra finalizes a commitlog segment
     -> archive_command hardlinks it into commitlog_spool_dir
     -> the archiver thread uploads it to <prefix>/<fqdn>/commitlogs/ and removes the hardlink
   medusa backup
     -> also records the snapshot time of the backup (marks it PITR-capable)

 PITR restore (triggered by a MedusaRestoreJob with spec.targetTimestamp)
   1. operator                 -> calls the PreparePitrRestore RPC: picks one base backup per node (read-only)
   2. operator                 -> builds RESTORE_MAPPING (with a "pitr" block) and a restore key, restarts the pods
   3. medusa-restore init      -> restores the base backup SSTables
                               -> downloads the archived segments into commitlog_staging_dir
                               -> writes commitlog_archiving.properties (restore_point_in_time = target)
   4. Cassandra starts         -> replays the staged segments up to the target time
```

The target time is therefore always reached as: base backup (SSTables) + replay of archived commitlogs up to the
target.

## Prerequisites

Before enabling PITR in Medusa:

- Run Medusa in gRPC mode (sidecar plus restore initContainer in Kubernetes).
- Make sure the Cassandra commitlog directory, `commitlog_spool_dir` and `commitlog_staging_dir` are all on the same
  persistent Cassandra data volume, shared by the Cassandra container and the Medusa sidecar. See
  [Volume requirement](#volume-requirement).
- Make sure Cassandra uses an `archive_command` that links finalized segments into `commitlog_spool_dir`. See
  [Cassandra `archive_command` setup](#cassandra-archive_command-setup).
- Size object storage for the commitlog volume. See [Capacity sizing](#capacity-sizing).
- Run `medusa purge` regularly (in Kubernetes, the `PurgeBackups` RPC). Archived commitlogs are only removed by purge.
  See [Purging commitlogs](#purging-commitlogs).
- Use a k8ssandra-operator version that supports PITR restores (`MedusaRestoreJob.spec.targetTimestamp`). It needs the
  Go client regenerated from the updated `medusa.proto`. See [Go client regeneration](#go-client-regeneration).

Also keep in mind that **only backups taken after `pitr.enabled = true` can be used as a PITR starting point**. After
enabling PITR, take a new backup before you rely on it. See
[How a backup is marked as PITR-capable](#how-a-backup-is-marked-as-pitr-capable).

## Configuration reference

All settings live in the `[pitr]` section of `medusa.ini`.

| Setting | Default | Meaning |
| --- | --- | --- |
| `enabled` | `false` | Enables commitlog archiving, snapshot time recording and commitlog purging. |
| `commitlog_archive_interval_seconds` | `60` | Seconds the archiver waits between two upload runs. Must be at least 1. |
| `commitlog_spool_dir` | `/var/lib/cassandra/commitlog_spool_dir` | Directory where Cassandra hardlinks finalized segments, holding segments pending upload. |
| `commitlog_staging_dir` | `/var/lib/cassandra/medusa_commitlog_staging` | Directory where segments are downloaded during a restore. Cleared every time the restore entrypoint runs. |
| `commitlog_restore_grace_period_seconds` | `3600` | Extra time added to the next backup's snapshot time when choosing which segments to download. Covers upload lag. |

`commitlog_spool_dir` has two naming restrictions: its last path component must not start with `.` and must not end
with `nodes`. Medusa refuses to start otherwise.

## Cassandra `archive_command` setup

Cassandra must run `archive_command` for every finalized commitlog segment. The entry in
`commitlog_archiving.properties` must create a hardlink in `commitlog_spool_dir`:

```properties
archive_command=/bin/ln %path /var/lib/cassandra/commitlog_spool_dir/%name
```

When `pitr.enabled = true`, the Medusa restore initContainer generates this file on every pod startup, in the
directory that contains `cassandra.yaml`, with `archive_command` derived from `commitlog_spool_dir`. It also creates
the spool directory (world-writable) so Cassandra can archive its first segment before the sidecar starts. If you
manage `commitlog_archiving.properties` yourself, make sure its `archive_command` points to the configured
`commitlog_spool_dir`.

Hardlinks cannot cross filesystem boundaries, so the spool directory and the Cassandra commitlog directory must be on
the same filesystem (same volume). If they are not, Medusa crashes at startup with a `RuntimeError` that names both
directories and asks to mount them on the same volume. A commitlog directory that does not exist yet is not an error:
Medusa checks the nearest existing parent directory instead.

## Volume requirement

`commitlog_spool_dir` and `commitlog_staging_dir` must be on the Cassandra persistent data volume
(`/var/lib/cassandra` by default). That volume is shared by the Cassandra container and the Medusa sidecar. The
spool needs to be on the same filesystem as the Cassandra commitlog directory because of the hardlinks. Medusa checks
this for the spool directory at startup. It does not check the staging directory, so mount it on the data volume
yourself.

During a restore the staged segments are moved (`/bin/mv`) into the Cassandra commitlog directory, so they do not
take a second copy of disk space on the volume. Make sure the volume still has room for the downloaded segments.

**Spool exhaustion:** a segment is removed from the spool right after it is uploaded, so the spool only accumulates
segments whose upload failed. The disk can only fill up if upload failures persist long enough for Cassandra to archive
faster than Medusa can drain. Medusa logs the upload errors at `ERROR` on each tick and `pendingCount` keeps rising.
The spool drains by itself once the storage problem is resolved.

## How a backup is marked as PITR-capable

When PITR is enabled, Medusa records the time at which each backup's snapshot was taken (the snapshot time) in the
backup's metadata in object storage. The snapshot time is the latest modification time of the snapshot directories on
the node, in whole seconds. A backup that has a snapshot time can be used as the starting point of a PITR restore.

This lets the k8ssandra-operator tell, just by looking at the backup in object storage, whether a backup can be used
for PITR. It does not need the PITR settings of the cluster, which are not available in other datacenters or when
restoring a backup into a different cluster for disaster recovery.

Backups taken while `pitr.enabled = false` have no snapshot time and cannot be used as a PITR starting point. Medusa
does not guess a snapshot time from the time the backup started, because that could pick a backup that already holds
writes made after your target time. A backup that is still in progress or that failed has no snapshot time either.

The base backup chosen for each node is the one with the latest snapshot time such that `snapshot time + 1 second` is
not after the target time. The one second margin exists because the snapshot time is truncated to whole seconds.

## Performing a PITR restore

PITR restores run through the k8ssandra-operator, not from the Medusa command line.

A restore is requested with a `MedusaRestoreJob` that sets `spec.targetTimestamp` (see
[`target_timestamp` format](#target_timestamp-format)) and `spec.cassandraDatacenter`. `spec.targetTimestamp` is
mutually exclusive with `spec.backup`. The target time must be later than the snapshot time (plus one second) of a
PITR-capable backup of every node in the datacenter, and it should be covered by archived segments. If a node has no
eligible base backup, `PreparePitrRestore` returns `FAILED` before any pod is restarted or any data is wiped (see
below).

The restore then runs in these steps:

1. **The operator calls `PreparePitrRestore`** on a Medusa sidecar. It is read-only and safe to retry. The response
   either lists the base backup of every node or has status `FAILED` (see the next section).
2. **The operator builds `RESTORE_MAPPING` and the restore key.** It adds a `pitr` block to the node mapping, generates
   a unique restore key for the job (`MedusaRestoreJob.status.restoreKey`), sets both on the `medusa-restore`
   initContainer of every pod of the datacenter and restarts the pods.
3. **Each initContainer** restores the base backup, stages the commitlog segments and writes the replay settings. The
   restore only runs when the restore key (`RESTORE_KEY`) is non-empty and different from the key stored in
   `/var/lib/cassandra/.last-restore`. The key is stored only after every step succeeded, so a failed init is retried
   from scratch on the next pod start, and a pod that restarts after a completed restore does not restore again.
4. **Cassandra starts** and replays the staged segments up to `restore_point_in_time`.

The restore job reports its progress in its status (in progress, finished and failed pods, and a message when it
fails).

What the restore does to a node:

- **Wipes the commitlog and hints directories.** Hints that peers stored for a stopped node would otherwise be
  delivered after startup and bring back writes made after the target time (Cassandra does not apply the restore
  point to hints).
- **Selects segments** by their last modification time in object storage: from 30 seconds before the start of the base
  backup, up to the snapshot time of the next backup of the same node plus `commitlog_restore_grace_period_seconds`.
  If there is no later backup, the upper bound is the current time. Replaying more segments than strictly needed is
  safe, because Cassandra skips mutations that are already persisted in SSTables.
- **Writes the replay settings** into `commitlog_archiving.properties`:

  ```properties
  restore_directories=/var/lib/cassandra/medusa_commitlog_staging
  restore_command=/bin/mv -f %from %to
  restore_point_in_time=2024:07:15 12:30:00.500
  ```

  `restore_command` is mandatory whenever `restore_directories` is set: without it Cassandra fails to start with a
  `NullPointerException`. Medusa always writes it. With `pitr.enabled = true` the file also contains the
  `archive_command`.

When no PITR restore is pending and `pitr.enabled = false`, the initContainer blanks any replay settings left by a
previous PITR restore and clears the staging directory.

## What the k8ssandra-operator does: `RESTORE_MAPPING` and the `pitr` block

This section describes what the k8ssandra-operator and Medusa exchange. It helps when you read the logs or debug a
restore, or when you build another integration on top of Medusa.

- `PreparePitrRestore` is a Medusa gRPC RPC. The operator sends the `targetTimestamp` (from
  `MedusaRestoreJob.spec.targetTimestamp`) and the `datacenter` to restore. The RPC returns `nodeBaseBackups`, a map of
  `{fqdn: backup_name}` with the base backup of every node, and `targetTimestamp`, the request value unchanged. It does
  not start any restore and is safe to retry.
- The set of nodes is taken from the most recent complete cluster backup, limited to the given datacenter when one is
  set. Nodes that only appear in older backups (for example decommissioned nodes) are ignored.
- The RPC fails if there is no complete cluster backup, if the timestamp cannot be parsed, or if any node has no
  eligible base backup. A failure is reported as `status = FAILED` in the response; the reason is in the Medusa server
  log. No node is touched, so nothing needs to be rolled back.
- The operator works out which backed-up node each pod restores from. It derives this from the Kubernetes topology
  (`GetHostMap`, an operator-side function, not a Medusa RPC) and the nodes found in the backup, and it records the
  result as `in_place` and `host_map` in the mapping.
- The operator builds the final `RESTORE_MAPPING` JSON by adding a `pitr` block, filled from the `PreparePitrRestore`
  response, to that node mapping. `pitr.target_timestamp` is the original job timestamp string. The mapping is stored
  in `MedusaRestoreJob.status.restoreMapping`.
- The same `RESTORE_MAPPING` JSON, together with the job's restore key (`RESTORE_KEY`), is set on every pod's
  `medusa-restore` initContainer.
- Each pod reads its own entry. It uses the first `source` of its `host_map` entry (looked up by `POD_NAME`) as the
  name of the node to restore from. Without such an entry it uses `POD_IP`, and then the node name configured in
  Medusa (`[storage] fqdn`). `pitr.node_backups[<that name>]` selects the correct base backup. The restore fails if
  that key is missing or if the backup does not exist.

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

An invalid mapping (`pitr` is not a JSON object, `target_timestamp` is missing or cannot be parsed) makes the
initContainer fail before any Cassandra data is touched.

## `target_timestamp` format

The target time is the string in `MedusaRestoreJob.spec.targetTimestamp`. It is either:

- Unix epoch seconds as a decimal string, for example `1721046600.5`.
- An RFC3339 datetime with a timezone, for example `2024-07-15T12:30:00.500Z`.

A datetime needs a timezone, which the operator requires. Medusa itself interprets a value without a timezone
offset as UTC. Both examples above produce the same cutoff. Fractions of a second are truncated (never
rounded) to milliseconds, and the cutoff is written to Cassandra as `restore_point_in_time=2024:07:15 12:30:00.500`
(UTC).

The operator passes the value unchanged to `PreparePitrRestore`, which echoes it back, and puts the same string in
`RESTORE_MAPPING.pitr.target_timestamp`. A value that cannot be parsed makes the restore fail before any data is
touched.

## Point-in-time semantics

`restore_point_in_time` is a mutation-timestamp cutoff (the CQL write timestamp), not a wall-clock receive-time
cutoff. Cassandra filters replayed mutations by the timestamp embedded in each mutation: the client-supplied CQL
`USING TIMESTAMP` value, or the coordinator's clock when the write was processed.

- A write with a backdated CQL `USING TIMESTAMP` before the cutoff is replayed.
- A write with a future-dated CQL timestamp after the cutoff is suppressed, even if it was acknowledged before the
  target time.

Take this into account when your application sets custom CQL timestamps.

Only finalized commitlog segments are archived. The recovery point you can reach is therefore bounded by how often
Cassandra finalizes segments, not by `commitlog_archive_interval_seconds`.

**TTL caveat:** replaying a commitlog does not resurrect cells whose TTL has expired. A cell that was live at the
target timestamp may have since expired and will appear dead when the restored cluster is queried. This is a known
limitation, not a Medusa-specific issue (see [Open questions](#open-questions)).

## Object storage layout

Archived commitlog segments are stored next to the backups, in the same bucket and under the same prefix, so no new
bucket or credential is needed:

```text
<prefix>/<fqdn>/commitlogs/CommitLog-6-1234567890123.log
<prefix>/<fqdn>/commitlogs/CommitLog-6-1234567890456.log
```

Segment filenames are the ones Cassandra gave them. Medusa uses the filename only as the object key and for ordering.
Segment selection at restore time and retention at purge time both use the last modification time of the object. A
segment that is already in storage with the same content is not uploaded again, so restarting Medusa does not create
duplicates.

Commitlog segments contain raw mutation data. Apply the same access control and encryption settings to them as to the
backups.

## Purging commitlogs

Snapshot backups are removed by `delete_backup` and `purge`, but archived commitlogs are only removed by
`medusa purge` (in Kubernetes the `PurgeBackups` RPC, run on every pod). Purge only touches the commitlogs of the node
it runs on.

When `pitr.enabled = true`, after purging old backups, purge deletes every archived segment of the node that is older
than the start of the oldest remaining PITR-capable backup, minus `commitlog_archive_interval_seconds` and a 30 second
margin for clock skew. This keeps every segment a restore from the oldest remaining backup may need. If no remaining
backup is PITR-capable, nothing is purged.

Set the purge window (backup age or count) to the oldest recovery point you need to keep. Note the following gaps:

- `delete_backup` does not purge commitlogs, and nothing purges the `commitlogs/` folder of a decommissioned node.
- If you disable PITR after enabling it, `medusa purge` no longer touches `<fqdn>/commitlogs/`. Remove the segments by
  hand if you do not need them.
- The number of purged segments is only logged, it is not part of the `PurgeBackups` response.

## Monitoring

Use the `GetCommitLogArchiveStatus` RPC on each pod. The k8ssandra-operator does not call it and no custom resource
status carries its fields, so call it yourself. The gRPC server does not register the reflection service, so
`grpcurl` needs the proto file:

```bash
grpcurl -plaintext -import-path medusa/service/grpc -proto medusa.proto \
  <pod-ip>:50051 Medusa/GetCommitLogArchiveStatus
```

Use the port from `[grpc] port` if you changed it. When `[grpc] tls_cert` is set, the server requires a client
certificate. Replace `-plaintext` with `-cacert <ca.crt> -cert <client.crt> -key <client.key>`. Instead of the RPC, you
can base the checks on the Prometheus metrics below, which expose the same values.

The RPC returns:

| Field | Meaning |
| --- | --- |
| `running` | `true` while the archiver thread is running; `false` when PITR is disabled |
| `lastUploadTime` | Unix epoch seconds of the last upload; `0` if never uploaded |
| `pendingCount` | Segments in the spool not yet uploaded |
| `intervalSeconds` | Archiver drain interval |
| `status` | `IN_PROGRESS` while the archiver is running, `FAILED` if it stopped unexpectedly, `SUCCESS` if it was stopped on purpose (shutdown), `UNKNOWN` when PITR is disabled or the archiver has not started |
| `lastError` | Non-empty when the last archiver tick ended with an error (it could not read the spool, open storage or upload a segment); cleared by the next tick that succeeds |

Alert on:

- `pendingCount` above your threshold for a sustained period (uploads are failing).
- `running = false` on pods where PITR is enabled.
- `status = FAILED` (the archiver stopped unexpectedly).

If `[monitoring] prometheus_port` is set, the gRPC server also serves Prometheus metrics at `/metrics`. This is off by
default; it can be served over HTTPS and with client certificate authentication (see
[`medusa-example.ini`](../medusa-example.ini)). When PITR is enabled it exposes the following archiver metrics, next
to the process metrics of `prometheus_client`:

| Metric | Meaning |
| --- | --- |
| `medusa_commitlog_archiver_running` | `1` if the archiver thread is alive |
| `medusa_commitlog_archiver_interval_seconds` | Seconds the archiver waits between two ticks |
| `medusa_commitlog_archiver_pending_segments` | Segments waiting in the spool |
| `medusa_commitlog_archiver_oldest_pending_segment_age_seconds` | Age of the oldest segment waiting in the spool |
| `medusa_commitlog_archiver_last_progress_timestamp_seconds` | Last time the archiver started a tick or archived a segment |
| `medusa_commitlog_archiver_last_success_timestamp_seconds` | End of the last tick that archived everything it listed |
| `medusa_commitlog_archiver_last_upload_timestamp_seconds` | End of the last tick that uploaded at least one segment |
| `medusa_commitlog_archiver_ticks_total{result="success\|error"}` | Archiver ticks by outcome |
| `medusa_commitlog_archiver_segments_uploaded_total` | Segments uploaded |
| `medusa_commitlog_archiver_segments_skipped_total` | Segments skipped because storage already had them |
| `medusa_commitlog_archiver_uploaded_bytes_total` | Bytes uploaded |

A timestamp metric that was never set is not exported, so `time() - x` alerts cannot fire on a fresh start.

Useful alerts are a stalled archiver (no progress for more than twice the interval), `running == 0`, an oldest pending
segment older than your recovery point objective, and any increase of `ticks_total{result="error"}`:

```yaml
- alert: MedusaCommitLogArchiverStalled
  expr: time() - medusa_commitlog_archiver_last_progress_timestamp_seconds > 2 * medusa_commitlog_archiver_interval_seconds
  for: 2m
  annotations:
    summary: "CommitLogArchiver has made no progress for more than 2x the configured interval"

- alert: MedusaCommitLogArchiverNotRunning
  expr: medusa_commitlog_archiver_running == 0
  for: 2m
  annotations:
    summary: "CommitLogArchiver thread is not running"

- alert: MedusaCommitLogArchivingBehind
  expr: medusa_commitlog_archiver_oldest_pending_segment_age_seconds > 900  # pick a threshold matching the RPO
  for: 5m
  annotations:
    summary: "The oldest commitlog segment in the spool has waited for archiving longer than the threshold"

- alert: MedusaCommitLogArchiverTickErrors
  expr: increase(medusa_commitlog_archiver_ticks_total{result="error"}[10m]) > 0
  annotations:
    summary: "CommitLogArchiver ticks are failing (details: GetCommitLogArchiveStatus lastError)"
```

## Capacity sizing

Commitlog segments are typically 32 to 256 MB, and every segment Cassandra finalizes is uploaded to object storage.
The storage used grows with the write rate of your cluster. As an illustration, a cluster writing 1 GB/s in total
across all nodes accumulates about 86 TB of raw commitlog data per day (1 GB/s x 86,400 s). Estimate this from your own
write rate, size object storage accordingly and set a purge window that matches the recovery points you need to keep.

## Go client regeneration

The new RPCs, `GetCommitLogArchiveStatus` and `PreparePitrRestore`, are additive and do not change existing messages.
The k8ssandra-operator must regenerate its Go stubs from the updated `medusa.proto` (using `protoc` with the `grpc-go`
plugin) to be able to call them, so the Medusa image and the k8ssandra-operator version in use must both support PITR.

## Rollout steps

1. Deploy with the default `pitr.enabled = false`. Verify there is no behaviour change in production.
2. Enable PITR in a non-production environment. Confirm that the archiver uploads segments with
   `GetCommitLogArchiveStatus`.
3. Test a PITR restore on a non-production cluster.
4. Enable PITR in production with a purge window large enough to retain all desired recovery points.

Before relying on PITR in production, check that:

- [ ] Medusa runs in gRPC mode and `medusa purge` is scheduled on every node.
- [ ] The Cassandra commitlog directory, `commitlog_spool_dir` and `commitlog_staging_dir` are on the same persistent
      volume, and Medusa starts without the `RuntimeError` about different devices.
- [ ] The `archive_command` in `commitlog_archiving.properties` points to `commitlog_spool_dir`.
- [ ] `GetCommitLogArchiveStatus` reports `running = true`, `pendingCount` close to 0 and a recent `lastUploadTime` on
      every pod, and segments appear under `<prefix>/<fqdn>/commitlogs/`.
- [ ] At least one backup was taken after PITR was enabled, so every node has a PITR-capable base backup.
- [ ] A PITR restore was tested successfully on a non-production cluster.
- [ ] Alerts on `pendingCount`, `running` and `status` are in place.
- [ ] Object storage is sized for the commitlog volume and the purge window matches the recovery points you need.
- [ ] The k8ssandra-operator version in use supports PITR restores (`MedusaRestoreJob.spec.targetTimestamp`) and matches
      the Medusa version.

## Known limitations

- PITR needs the gRPC service. It is not available for CLI-driven backups and restores.
- Only backups taken with `pitr.enabled = true` are usable as a base, so the earliest recoverable time is the snapshot
  time of the first such backup.
- Segments are only archived once Cassandra finalizes them.
- Replay does not resurrect expired TTL data (see [Open questions](#open-questions)).
- Archived commitlogs are not removed by `delete_backup`, for decommissioned nodes, or after PITR is disabled (see
  [Purging commitlogs](#purging-commitlogs)).
- After a PITR restore, `restore_point_in_time` stays in `commitlog_archiving.properties` for the life of the pod. Only
  the next run of the initContainer rewrites it. If Cassandra restarts in place (for example through the management API
  lifecycle stop and start), it replays the live commitlog with the old cutoff. It then drops every unflushed write that
  is newer than the target. To restart a node after a PITR restore, delete its pod. Never restart it in place. See
  [#1080](https://github.com/thelastpickle/cassandra-medusa/issues/1080).

## Open questions

1. **Commitlog segments and TTL data:** replaying a commitlog does not resurrect cells whose TTL has expired.
   Cassandra evaluates liveness against the current clock at query time, so a cell that was live at the target
   timestamp may have expired and appear dead in the restored cluster. This is a known limitation and remains open.
2. **Time resolution for restores:** Apache Cassandra compares the restore point with write timestamps in
   microseconds, while DSE 6.9 compares in milliseconds and DSE and HCD 1.2 reject the microsecond form
   (`.SSSSSS`). The `yyyy:MM:dd HH:mm:ss.SSS` form works everywhere, so Medusa writes the restore point with
   millisecond precision. This is resolved.
3. **Are timestamps stored in UTC in commit logs?** Cassandra always reads `restore_point_in_time` as GMT/UTC and
   ignores the timezone of the JVM, so no timezone conversion is needed. This is resolved.

Testing also showed that `restore_command` is required whenever `restore_directories` is set. Without it Cassandra
fails to start with a `NullPointerException`. Medusa always writes it.

## Runbook: PITR Replay Failure

Use this runbook when Cassandra fails to start after commitlog replay: the pod readiness probe fails, or the Cassandra
logs show replay errors. Also use it when the restore finished but a Cassandra container crashed or restarted during
replay (see the check below).

### Check after every PITR restore

Before you accept a PITR restore as correct, check that the `cassandra` container did not restart during replay.

Under cass-operator, a Cassandra container that terminates does not restart in place. The operator deletes the pod
and creates it again. The new pod runs the initContainer again. `.last-restore` already holds the `RESTORE_KEY`, so the
initContainer sees no pending restore. It writes archiving-only `commitlog_archiving.properties` without
`restore_point_in_time`. Cassandra then replays the segments that `restore_command` already moved into the commitlog
directory with no cutoff. The node becomes Ready and the job finishes, but the data can be newer than the target.
Nothing in the job status shows this.

For example, an OOM kill halfway through replay recreates the pod. The cluster then becomes Ready with writes up to the
snapshot time of the next backup plus `commitlog_restore_grace_period_seconds`.

For every node, check whether one of these happened before the restore job finished:

- The `cassandra` container restarted or terminated (see the pod `restartCount` and the pod events).
- The cass-operator logs contain `Pod got stuck after Cassandra container terminated`.

If yes, treat the restore as wrong. Create a new `MedusaRestoreJob` with the same `spec.targetTimestamp`. The new job
gets a new restore key, so the initContainer clears staging, downloads the segments again and writes
`restore_point_in_time`.

Both paths below are done by creating a **new `MedusaRestoreJob`**. Each job gets its own restore key from the
k8ssandra-operator, and the initContainer ignores a restore whose key it already completed, so editing or re-applying
a finished job does not repeat the restore.

### Path (a): Rollback to base snapshot

Use it when segments are corrupted, missing, or unrecoverable.

1. Inspect the Cassandra logs on the failing pod to confirm the replay error, for example a `CommitLogReplayer`
   exception, a missing segment file, or a checksum mismatch.
2. Create a standard (non-PITR) `MedusaRestoreJob` for the base backup (`spec.backup`, no `spec.targetTimestamp`).
3. The operator restarts the pods and the base snapshot is restored. With archiving enabled, the initContainer resets the
   staging directory and writes archiving-only `commitlog_archiving.properties`.
4. With archiving disabled or unset, the initContainer blanks any stale replay settings and clears the staging
   directory when those settings are present.
5. The cluster is operational at the base snapshot point in time. Plan a later PITR attempt once the segment gap is
   resolved (re-archive, or accept the data loss window).

### Path (b): Retry with an adjusted target timestamp

Use it when the target fell in a gap where archiving was not yet active, or segments were not yet uploaded.

1. On each node, list `<prefix>/<fqdn>/commitlogs/` in object storage. Find the segments modified between the start of
   the base backup of that node and the original `target_timestamp`. A node with no such segment has no archiving
   coverage at the target. Do not use `lastUploadTime` for this check: it is held in memory and every restore resets
   it, so after a restore it is `0` or a time after the target on every node.
2. Choose an earlier target time that falls within the verified archiving coverage window.
3. Create a new `MedusaRestoreJob` with that `spec.targetTimestamp`. The operator calls `PreparePitrRestore` again, gets
   the updated per-node base backup names, builds a new `RESTORE_MAPPING` and a new restore key, and restarts the pods.
4. The restore entrypoint is idempotent: it empties the staging directory and downloads the segments again.

### Decision guide

| Symptom | Recommended path |
| --- | --- |
| Cassandra logs show a missing or unreadable segment file, or a `CommitLogReplayer` exception | (a) Rollback: the segment cannot be recovered by retrying |
| Cassandra logs show a `restore_point_in_time` parsing error | (b) Retry: make sure `restore_point_in_time` in `commitlog_archiving.properties` matches `yyyy:MM:dd HH:mm:ss.SSS` in UTC (for example `2024:07:15 12:30:00.500`) |
| A node has no archived segment modified between its base backup start and `target_timestamp` | (b) Retry with an earlier timestamp |
| The `cassandra` container restarted or terminated during replay, or cass-operator logged `Pod got stuck after Cassandra container terminated` | Create a new `MedusaRestoreJob` with the same `spec.targetTimestamp` |
| Segment gap confirmed (archiver was not running at snapshot time) | (a) Rollback, then enable the archiver before the next snapshot |
