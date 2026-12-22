# Point-in-Time Recovery (PITR) for Cassandra Medusa

- **Author(s):** Alexander Dejanovski
- **Status:** Implemented, released in 0.32.0

This document keeps the design of PITR and the reasons behind its decisions. It does not describe the implementation.
The code is the source of truth for what Medusa does, and [Point-in-Time-Recovery.md](../../Point-in-Time-Recovery.md)
is the guide for operating the feature (configuration, restore procedure, monitoring, runbook). If this document and
the code disagree, the code is right.

The full pre-implementation design (file map, signatures, code listings, test plan) is this file as of tag `v0.32.0`.

## Context

Medusa backs up Cassandra with snapshots (full or differential) and could only restore to the exact moment of a
backup. Everything written after that moment was lost. Operators need to restore to an arbitrary time: just before a
bad deployment wrote garbage, just before an accidental bulk delete or truncate, or to meet a recovery point objective
finer than the backup cadence.

Cassandra already has the mechanism. Every mutation goes to a commitlog segment first, and a sealed segment is
immutable and can be replayed. `commitlog_archiving.properties` offers two hooks: `archive_command` runs when a segment
is finalized, and `restore_command` runs at startup for every archived segment, which Cassandra then replays up to
`restore_point_in_time`. PITR is Medusa archiving the segments continuously and feeding them back on restore.

PITR is built on the gRPC server because archiving needs a long-lived process, and the server is one. This is also why
PITR exists only where Medusa runs as the gRPC service.

## Goals and non-goals

Goals:

- Restore a full cluster to any timestamp covered by the commitlog segments archived since a base backup.
- Archive from a background thread of the existing gRPC server. No new process, CronJob or sidecar.
- Off by default. With `pitr.enabled = false`, backup, restore and purge behave as before, and an upgrade opens no new
  listener (the metrics endpoint is opt-in too).
- Use the existing storage abstraction only: no backend-specific code, no new bucket, no new credentials.
- A failed segment upload never crashes the gRPC server.
- Medusa never reads segments from Cassandra's live commitlog directory. It only handles segments that Cassandra has
  handed over through `archive_command`.

Non-goals:

- Cross-topology restore (a different node count). Commitlog streams are per node and cannot be safely split or
  merged.
- A CLI path. PITR is driven through the gRPC API, by the k8ssandra-operator.
- The k8ssandra-operator side (CRD, controller, Go client). It has its own design document,
  `dev-docs/designs/pitr-k8ssandra-operator-design.md` in the k8ssandra-operator repository. This document covers
  Medusa's side of the contract.
- Anything DSE-specific in commitlog archiving. The replay settings are nevertheless written in a form that DSE and
  HCD accept (see [Restore](#restore)).
- Custom `restore_command` scripts, and Medusa-side encryption of segments. Segments get the same object-storage
  access control and encryption at rest as the backups.

## Overview

PITR adds three things, all optional and additive:

1. **Archiver thread** in the gRPC server (the sidecar). Cassandra's `archive_command` hardlinks every finalized
   segment into a spool directory. The archiver uploads the spooled segments to object storage and removes the
   hardlinks.
2. **`PreparePitrRestore` RPC**, a read-only pre-flight. For a target timestamp it picks a base backup for every node,
   or fails before anything is touched.
3. **Restore entrypoint** in the `medusa-restore` initContainer. After the base backup's SSTables are restored, it
   downloads the node's archived segments and writes the `commitlog_archiving.properties` that makes Cassandra replay
   them up to the target on startup.

```mermaid
graph TD
    subgraph Normal operation - every pod
        C[Cassandra] -->|archive_command hardlinks each sealed segment| SP[spool directory]
        SP -->|archiver thread in the Medusa sidecar uploads| CL[archived segments in object storage]
        B[medusa backup] -->|SSTables and snapshot_time| BK[backups in object storage]
    end

    subgraph PITR restore
        K8S[k8ssandra-operator] -->|PreparePitrRestore with the target timestamp| RPC[any Medusa sidecar]
        BK -->|snapshot_time of every backup| RPC
        RPC -->|base backup per node or FAILED| K8S
        K8S -->|RESTORE_MAPPING with a pitr block and a pod restart| INIT[medusa-restore initContainer - every pod]
        BK -->|base SSTables| INIT
        CL -->|segments of the restore window| INIT
        INIT -->|properties with restore_point_in_time| CS[Cassandra starts and replays up to the target]
    end
```

## Decisions

### Archiving

**Cassandra hands segments over with a hardlink; the archiver uploads from a spool directory.** Cassandra runs
`archive_command` after the final sync of a segment and does not delete the segment until the command has succeeded.
The hook is therefore the only reliable signal that a segment is complete (see alternative C). `ln` is atomic, copies
no data and returns at once, so handing a segment over never waits for object storage. The slow part, the upload,
happens asynchronously in Medusa, with its existing credentials, retries and observability (see alternative B).

**The spool and the commitlog directory must be on one filesystem, and a violation stops the sidecar at startup.**
Hardlinks cannot cross filesystems. The check is fatal on purpose: otherwise the server would run while every
`archive_command` fails in Cassandra, which is PITR silently not archiving. A commitlog directory that does not exist
yet is not a violation. On a fresh volume the sidecar starts before Cassandra creates it, so the check uses the
nearest existing ancestor, whose device the directory will be created on. Medusa never creates the commitlog directory:
Cassandra owns it.

**`archive_command` is derived from `commitlog_spool_dir`, it is not a setting.** Two settings could contradict each
other. The restore initContainer writes the command on every pod start and creates the spool directory, so Cassandra
can archive from its first segment, before the sidecar is up.

**A tick drains the whole spool, then waits for the interval.** A slow batch delays the next tick and never overlaps
with it, so one thread is enough. Only finalized segments are archived, so the recovery point that can be reached is
bounded first by how often Cassandra finalizes segments. The interval only adds upload delay on top.

**Uploads are idempotent, and a segment leaves the spool only once storage has it.** Before an upload the archiver
checks whether storage already holds a matching object (by size, or by MD5 with `[checks] enable_md5_checks`). A match
is skipped; a mismatch, left by an upload that was cut short, is uploaded again. The hardlink is removed only after
the upload or the match is confirmed. A sidecar restart therefore neither loses nor duplicates segments.

**The first segment that fails ends the tick, and nothing crashes.** That segment and all later ones stay in the spool
for the next tick. Carrying on would not help: failures are nearly always storage-wide, and a restore cannot replay
past a missing segment anyway. The price is that the spool grows on the data volume for as long as uploads keep
failing.

**Segments are stored as `<prefix>/<fqdn>/commitlogs/<segment file name>`, next to the backups, without a manifest**
(see alternative D). The file name is only the object key. Every time-based decision (restore window, purge) uses the
last-modified time of the object, never the id inside the name.

### PITR-capable backups and base selection

**A backup taken with PITR enabled records `snapshot_time`: the latest mtime across the node's snapshot directories.**
Snapshot directories are created table by table. The backup holds no data written after the latest of them, so that
is the earliest target the backup is a valid base for.

**A backup is PITR-capable if and only if it has a `snapshot_time`. This is the flag the operator reads.** It can be
read from object storage alone. The operator cannot use `pitr.enabled` for this: that setting lives in the control
plane and is not available to data-plane datacenters, or when a backup is restored into another cluster. Backups taken
with PITR disabled, and backups that are in progress or failed, have no `snapshot_time`.

**A missing `snapshot_time` never falls back to `started`.** This was considered and rejected as unsafe. `started` is
earlier than the snapshot, so `started <= target` can hold for a backup whose snapshot finished after the target. Its
SSTables would already contain writes past the target, which commitlog replay cannot remove. The restore would
silently end at the wrong time.

**The base backup is chosen per node: the latest one with `snapshot_time + 1 s <= target`.** Per node, because nodes
take their snapshots at slightly different times, so one cluster-wide choice can be wrong for some of them. The extra
second is there because `snapshot_time` is truncated to whole seconds, so the snapshot may really be up to a second
later.

### Restore

**There is no SSH. Every node restores itself in its `medusa-restore` initContainer.** This is the existing Kubernetes
restore model: the operator computes a node mapping, sets it as `RESTORE_MAPPING` on the initContainer of every pod
and restarts the pods. PITR extends that model and stays away from the SSH orchestration of the non-Kubernetes path.
Medusa does not start or stop Cassandra here. Cassandra finds `commitlog_archiving.properties` at startup and replays
by itself.

**`PreparePitrRestore` is a read-only pre-flight, served by any sidecar.** It takes the node set from the newest
complete cluster backup, limited to the requested datacenter. Nodes that appear only in older backups (decommissioned
ones) are ignored. It picks a base backup for every node and fails if any node has none. It runs before the operator
restarts or wipes anything, so a cluster that cannot be restored completely is never touched. It does not list
commitlog segments: every node finds its own at restore time, which keeps the call fast for any cluster size. Being
read-only, it is safe to retry and needs no election of a coordinator.

**One `RESTORE_MAPPING`, identical on every pod, with an optional `pitr` block.** The block carries the target
timestamp and the whole `{fqdn: backup name}` map. Each pod looks up its own entry by the name of the node it restores
from. A mapping without a `pitr` block is a regular restore and takes the unchanged path. The format is described in
the [guide](../../Point-in-Time-Recovery.md#what-the-k8ssandra-operator-does-restore_mapping-and-the-pitr-block).

**The two new RPCs are additive.** No existing message or field number changes, so older clients keep working. The
operator has to regenerate its Go stubs to call them.

**The target timestamp is a string end to end, parsed by one function and truncated to milliseconds.** The operator
passes the string of the restore job unchanged, to the RPC (which echoes it) and into the mapping. It is RFC 3339 with
a timezone, or epoch seconds as a decimal string. Base selection in the RPC and the replay cutoff in the initContainer
parse it with the same function, which truncates downwards and never rounds. Both therefore use the same cutoff, and
the restore point is never later than requested. The cutoff is written as `yyyy:MM:dd HH:mm:ss.SSS` in UTC. Cassandra
always reads `restore_point_in_time` as GMT, whatever the timezone of the JVM. Milliseconds are the precision that
works everywhere: Apache Cassandra compares in microseconds, DSE 6.9 in milliseconds, and DSE and HCD 1.2 reject the
microsecond form.

**`restore_point_in_time` cuts by mutation timestamp, not by the time a write was received.** A write with a backdated
`USING TIMESTAMP` is replayed, a future-dated one is dropped. See the
[guide](../../Point-in-Time-Recovery.md#point-in-time-semantics).

**Segments are selected by their last-modified time, with a generous window.**

- Lower bound: `started` of the base backup, minus a 30 second margin. It is `started` and not `snapshot_time`
  because tables are snapshotted one by one: a write made after its table was snapshotted, but before
  `snapshot_time`, exists only in the commitlog.
- Upper bound: `snapshot_time` of the node's next backup plus `commitlog_restore_grace_period_seconds`, or the current
  time when there is no later backup. A target beyond the next backup would have that backup as its base, so the
  window can end there. The grace period is for upload lag: a segment holding writes from before the target can still
  be in flight when the next snapshot is taken.
- Selecting too many segments is safe. Cassandra skips mutations that are already in the SSTables, and
  `restore_point_in_time` alone decides which mutations are applied.

**Segments are downloaded into a staging directory and moved into place with `restore_command=/bin/mv -f %from %to`.**
Cassandra runs the command once per staged file and skips files that are already in the commitlog directory. The
staged files are throwaway downloads, so moving them is enough. `cp`, Cassandra's documented example, would keep a
second copy of every segment on the data volume for the whole replay. `ln` would add a second same-filesystem
constraint, between the staging and the commitlog directory, that no startup check enforces. A crash during replay
does not lose the moved segments: Cassandra deletes a replayed segment only after the whole replay has been applied
and flushed. What such a crash does break is listed under [known limitations](#known-limitations-and-open-items).
`restore_command` is always written together with `restore_directories`, because without it Cassandra fails to start
with a `NullPointerException`.

**The initContainer validates first and records the restore key last.** The mapping and the target timestamp are
validated before any Cassandra data is touched. Then the SSTables are restored, then the segments are staged and the
properties written. Only after both steps succeed is `RESTORE_KEY` written to `.last-restore`. A crash at any earlier
point therefore repeats everything from a clean state on the next start (staging is emptied first), and a pod that
restarts after a completed restore does not restore again.

**Medusa owns `commitlog_archiving.properties` and maintains it on every pod start**, also when the pod has nothing to
restore:

- With archiving enabled, `archive_command` is always written.
- With a PITR restore pending, the replay settings are written, also when `pitr.enabled` is false or the `[pitr]`
  section is missing. A restore target does not have to archive anything itself to replay the segments of its source
  node, which is what an out-of-place restore does.
- With neither, replay settings left by an earlier restore are blanked and staging is cleared. The keys are blanked and
  not removed, because Cassandra rejects a properties file without entries when assertions are enabled. Other
  properties are left alone.

**Every restore wipes the hints directory, PITR or not.** While a datacenter is stopped for a restore, the nodes that
are still up store hints for the writes their stopped peers miss. A hint is a regular mutation with its original
timestamp, and Cassandra does not apply `restore_point_in_time` to hints. Hints that survive the restore would be
delivered after startup and bring back writes made after the target.

### Purge

**Archived segments are removed only by `medusa purge`, each node purging its own, and only while PITR is enabled.**
This fits the model of one sidecar per pod and needs no coordination between nodes.

**The retention anchor is the earliest `started` among the PITR-capable backups that purge keeps.** This mirrors the
lower bound of restore, so purge keeps every segment that a restore from the oldest kept backup would select.
Anchoring on `snapshot_time` would not: with a 5 minute snapshot spread and a 60 second interval, a segment uploaded
3.5 minutes before `snapshot_time` would be deleted although a restore needs it. This does not break the rule against
falling back to `started`. Only backups that have a `snapshot_time` are candidates, and `started` is used as a segment
bound, not as a replacement for a missing `snapshot_time`. When no kept backup is PITR-capable, nothing is purged.

**The threshold is the anchor minus the archive interval minus 30 seconds, compared with the last-modified time.**
The margin is for clock skew between the node, whose clock stamps `started`, and the storage backend, whose clock
stamps last-modified. It is not for upload lag: a late upload only makes last-modified later, which is the safe side.
For that reason there is no separate setting for it. Deletes run concurrently, because at commitlog volumes one
request per segment would not keep up.

### Observability

**Archiver health is exposed twice: through the `GetCommitLogArchiveStatus` RPC and through an opt-in Prometheus
`/metrics` endpoint.** The metrics allow dashboards and alerts without polling gRPC.

**The endpoint has no default port, and a port that cannot be bound stops the server at startup.** The usual exporter
ports are taken on Cassandra hosts and collide when k8ssandra runs with `hostNetwork` (9100 node_exporter, 9000
management-api, 9103 MCAC). An operator who asked for metrics must never run without them unnoticed, so a bind
failure, incomplete TLS settings and unreadable TLS files are all fatal. The endpoint works with PITR on or off. Its
TLS settings are separate from those of `[grpc]`, so each endpoint can be secured on its own.

**`prometheus_client` serves the exposition format, on a small thread-per-connection server that Medusa owns.** The
library handles content negotiation, escaping and formatting, so Medusa does not own the format. Its
`start_http_server` helper is not used. With TLS it wraps the listening socket, so the handshake runs inside
`accept()`, and one client that connects and sends nothing blocks every scrape and makes shutdown hang. The endpoint
has its own thread, so a busy gRPC event loop cannot stall scrapes. Only the gRPC server imports the library, never
the CLI.

**Metrics are pulled.** A collector reads one status snapshot of the archiver per scrape. The archiver does not know
that metrics exist, and the dependency goes one way.

**Details that keep the signals honest:**

- Only ticks write the archiver's last error. Reading the status never does, so a scrape can neither replace a real
  error with a spool listing error nor report an error for a healthy archiver.
- A timestamp that was never set is omitted, not exported as `0`, so `time() - x` alerts cannot fire on a fresh start.
- The error text is never exported, and never becomes a label. It is available from the RPC.
- The progress timestamp advances at the start of a tick and after every archived segment, so draining a long backlog
  does not look like a stall.
- The age of the oldest pending segment is the main health signal: it measures how far behind archiving is. There is
  no per-segment error counter, because a tick stops at its first failure. Failing ticks are the error signal.

## Alternatives considered

**A. The archiver as a separate process or sidecar.** It would isolate archiver failures from the gRPC server. It
would also need a new image or deployment and its own access to Cassandra's commitlog directory. Rejected: the gRPC
server already has the local filesystem, the storage credentials and a lifecycle, and the work is one polling loop.

**B. `archive_command` uploads straight to object storage.** No spool and no shared volume. Rejected: the script would
have to find credentials, retry and report failures, duplicating what Medusa has. Its failures would be invisible to
Medusa. Cassandra waits for `archive_command`, so a slow or failing upload would block segment rotation and could
stall writes.

**C. Poll the live commitlog directory, without `archive_command`.** No Cassandra-side configuration. Rejected:
without a finalization handshake an active segment cannot be reliably told from a finished one by mtime or name, and
Cassandra can delete a segment between Medusa's scan and its upload, which loses data undetectably.

**D. A segment manifest in storage** (time range, checksum per segment). Rejected: manifest updates would have to be
atomic, a manifest rebuilt from file names knows nothing more than the names do, and purge would have two objects to
delete per segment. The spool already guarantees finalization, and last-modified is enough for selection.

## Known limitations and open items

- **A Cassandra crash during replay can produce a wrong restore without any error.** `.last-restore` records that
  Medusa prepared the restore, not that Cassandra finished replaying. Under cass-operator a terminated Cassandra
  container is not restarted in place: the pod is deleted and created again. Its initContainer then sees a completed
  restore and writes properties without `restore_point_in_time`, and Cassandra replays the segments already moved into
  the commitlog directory with no cutoff. The node becomes ready with data past the target, and Medusa cannot detect
  it. The guide's runbook has the check to do after every PITR restore.
- **Such a replay also archives the moved segments again.** At startup Cassandra runs `archive_command` for every
  segment already in its commitlog directory (CASSANDRA-6904), so they land in the spool. After an in-place restore
  the archiver finds them in storage and skips them. After an out-of-place restore it uploads them under the restored
  node's own name, where they are redundant and leave with a later purge.
- **`restore_point_in_time` stays in the properties file until the next run of the initContainer.** A Cassandra
  restart in place then replays the live commitlog with the old cutoff and drops newer unflushed writes
  ([#1080](https://github.com/thelastpickle/cassandra-medusa/issues/1080)).
- **Retention depends on `medusa purge` running regularly.** `delete_backup` does not purge commitlogs, nothing purges
  the segments of a decommissioned node, and once PITR is disabled again purge no longer touches them
  ([#1061](https://github.com/thelastpickle/cassandra-medusa/issues/1061)). At 1 GB/s of writes across a cluster this
  is about 86 TB of segments per day.
- **The number of purged segments is only logged.** It is neither in the `PurgeBackups` response nor in the metrics
  ([#1062](https://github.com/thelastpickle/cassandra-medusa/issues/1062)).
- **Purging a backup whose name is a prefix of `commitlogs` also deletes the node's archived segments** on drivers that
  list by prefix. This is an older bug that PITR made worse
  ([#1063](https://github.com/thelastpickle/cassandra-medusa/issues/1063)).
- **Replay does not bring back expired TTL data.** Cassandra evaluates liveness against the current clock, so a cell
  that was live at the target can be dead in the restored cluster. This is a property of Cassandra, not of Medusa.
