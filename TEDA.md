# TeDa Tech fork of mariadb-operator

This fork started for one reason: **on upstream `26.3.0`, automatic primary
failover does not happen.** Not "happens slowly", not "happens with a warning" —
the node hosting the primary dies, `autoFailover` is enabled, the delay elapses,
and nothing at all occurs. No promotion, no event, no non-verbose log line.

It now carries two further fixes, both in point-in-time recovery and both
unrelated to failover:

- **`spec.archiveTimeout` does not bound anything**, so the RPO is unbounded.
  See commit 7.
- **Enabling PITR breaks primary switchover**, and the failure strands writes on
  a read-only ex-primary. See commit 8.

And three more, found in production on 2026-08-18 when a failover left the new
primary `read_only=1`, the demoted ex-primary unwedged and writable, and a
replica permanently stuck `Init`ing. See commits 9–13:

- **A failover can commit a `read_only=1` primary.** Upstream tolerates error
  1948 by *returning early*, skipping the very step that makes the node
  writable. See commit 9.
- **A retried backup object is double-compressed** and becomes unrestorable
  (`wrong chunk magic at offset 0x0`). See commit 12; fixed upstream in `26.10.2`.
- **A failed `pb-init` job wedges replica recovery forever** — no re-fire, no
  event, just `Ready=False` and a pod whose init container waits on a field that
  is only cleared after the job completes. See commit 13.

And one more, found in production on 2026-10-06: **binary logs whose numbering
restarted are never archived**, while the archiver reports success. See commit
15.

Base: upstream tag `v26.10.2`. Release line: `teda/26.10.2`.
Image: `ghcr.io/tedatech/mariadb-operator:26.10.2-teda.N`.

Everything here is a bug fix against upstream behaviour, except commits 25, 38 and 39.
There is no new configuration, except commit 27's
`k8s.mariadb.com/replica-recovery-force` annotation. There are two CRD changes,
both status-only; apply the CRDs from this release's `deploy/crds/crds.yaml`, or
the API server prunes the fields. Commit 25's `status.selector` on MariaDB and
MaxScale is what the scale subresource reads as its `labelSelectorPath`; pruned,
VPA keeps reporting `ConfigUnsupported`. Commit 35's `stalledSince` and
`stalledMessage` on each `status.replication.replicas` entry record a stalled
replica; pruned, the stall restarts on every observation and a stalled replica
is never rebuilt. The only other new persisted field is
`objectName` in the PITR archive's own `index.yaml` (commit 15), which makes
that release forward-only: an older build cannot find archives written by it.

## The one cause

A replica's readiness probe is **replication-aware**. It fails on a nil
`Seconds_Behind_Master` (`pkg/agent/handler/replication/probe.go`), and
`pkg/sql/sql.go` sets that nil whenever a replication thread is not running:

> `Seconds_Behind_Master` may be empty when any of the replication threads are
> not running. Do not treat nil as 0!

Kill the primary and every replica goes NotReady within seconds. Every code path
that gates on `PodReady` therefore fails at exactly the moment it is needed.

Commits 1–6 below look like six unrelated bugs. They are one mistake, repeated.
That is also why raising `maxLagSeconds` does not help at any value: the nil
check returns before the threshold is ever compared.

Commits 7 and 8 have a different cause — see their sections. Commits 9–11 are
the aftermath of a failover that *completes* (the commit-1–6 path); 12 and 13
are recovery machinery failures, independent of the rest. 14 is a regression
in this fork's own commit 4, shipped with `26.6.0-teda.2` but never exercised
in CI until 2026-08-21 — see its section.

## What we carry

| # | Commit | Upstream |
|---|---|---|
| 1 | `fix(failover): select a promotion candidate when the primary is down` | [#1846](https://github.com/mariadb-operator/mariadb-operator/issues/1846) (open, filed against 26.6.0), [#1628](https://github.com/mariadb-operator/mariadb-operator/issues/1628) (open), [PR #1658](https://github.com/mariadb-operator/mariadb-operator/pull/1658) (open, unmerged) |
| 2 | `fix(switchover): make waitForNewPrimarySync re-entrant` | [#1654](https://github.com/mariadb-operator/mariadb-operator/issues/1654) — closed `not_planned` by the stale bot |
| 3 | `fix(switchover): reconnect replicas whose primary is gone` | not filed |
| 4 | `fix(status): infer Primary from currentPrimaryPodIndex` | not filed |
| 5 | `fix(replication): repair a replica following a dead primary` | not filed |
| 6 | ~~`fix(replication): re-assert read_only on replicas every reconcile`~~ | **dropped in 26.10.1**: the maintenance phase converges `read_only` on every Pod on every reconcile |
| 7 | `fix(binlog): rotate the active binary log when archival is overdue` | not filed |
| 8 | `fix(switchover): survive a switchover with point-in-time recovery enabled` — **reduced in 26.10.1** to the 1947 tolerance and the re-entrant replica sync; the early status commit and the `ResetMaster` guard are gone, see the 26.10.1 table | [#1669](https://github.com/mariadb-operator/mariadb-operator/issues/1669) is the mirror image (open, stale-botted); the 1947 case is not filed |
| 9 | ~~`fix(switchover): fall through a tolerated 1948 instead of skipping read_only reset`~~ | **dropped in 26.10.1**: fixed upstream by `cd51735f` |
| 10 | ~~`fix(switchover): fail the promotion phase when the new primary is still read_only`~~ | **dropped in 26.10.1**: contradicts upstream, which keeps a promoted node `read_only` until semi-sync is armed (`16cca7ce`) |
| 11 | ~~`fix(replication): re-assert read_only=OFF on the primary every reconcile`~~ | **dropped in 26.10.1**: the maintenance phase owns `read_only` |
| 12 | ~~`fix(backup): make compression idempotent to stop double-compressed backups`~~ | **dropped in 26.10.2**: fixed upstream by `cdc262fd` ([#1850](https://github.com/mariadb-operator/mariadb-operator/issues/1850)) |
| 13 | `fix(init): re-fire a failed PhysicalBackup init job instead of waiting forever` | not filed |
| 14 | `fix(replication): configure the primary at least once on a fresh cluster` | matches upstream [#1692](https://github.com/mariadb-operator/mariadb-operator/issues/1692) and [#1730](https://github.com/mariadb-operator/mariadb-operator/issues/1730) (both open); a regression in this fork's own commit 4, caught by CI on 2026-08-21 |
| 15 | `fix(binlog): archive binary logs whose numbering restarted` | [#1815](https://github.com/mariadb-operator/mariadb-operator/issues/1815) (open, no fix); upstream [PR #1883](https://github.com/mariadb-operator/mariadb-operator/pull/1883), in 26.10.1, removes the `RESET MASTER` that triggered it on replica configuration, not every restart |
| 16 | ~~`fix(replication): set MASTER_USE_GTID=slave_pos when demoting`~~ | **dropped in 26.10.2**: upstream [PR #1941](https://github.com/mariadb-operator/mariadb-operator/pull/1941) merged as `e071201b` |
| 17 | `fix(replication): restore an empty replica from a PhysicalBackup instead of replicating from GTID ''` | not filed |
| 18 | `fix(builder): mount the S3 CA whenever one is referenced, not only with TLS` | not filed |
| 19 | `fix(pitr): read the start GTID of a standalone restore from its data directory` | not filed |
| 20 | `fix(pitr): finish a replay with nothing to apply instead of failing it` | not filed |
| 21 | `fix(pitr): warn when a non-strict restore skips the binlog replay` | not filed |
| 22 | `fix(pitr): read a standalone restore's start GTID from gtid_current_pos`, then `fix(pitr): prefer the restored PhysicalBackup's GTID for a standalone restore` — correct 19 | not filed |
| 23 | `fix(pitr): continue the binlog timeline across a switchover` — **needs the data-plane image** | not filed |
| 24 | `fix(pitr): archive the outgoing primary's last binary log on switchover` — **needs the data-plane image** | not filed |
| 25 | `feat(api): expose the Pod selector on the MariaDB and MaxScale scale subresource` — **a CRD change** | not filed |
| 26 | `fix(mariadb): stop the reconcile storm while a cluster is not ready` | not filed |
| 27 | `fix(replication): refuse to rebuild a replica that is ahead of the primary` | not filed |
| 28 | `fix(replication): boot every non-primary node read-only` — **needs the init image** | not filed |
| 29 | `fix(sql): write SQL resources only to a writable current primary` | not filed |
| 30 | `fix(physicalbackup): never take a backup from an unhealthy replica` | not filed |
| 31 | `fix(replication): never mistake a deleted replica Pod for a scale out` | trigger introduced by upstream [PR #1997](https://github.com/mariadb-operator/mariadb-operator/pull/1997); closest issue [#1880](https://github.com/mariadb-operator/mariadb-operator/issues/1880) |
| 32 | `fix(replication): never boot a replica on an empty datadir` — **needs the init image** | not filed |
| 33 | `fix(replication): refuse to force-configure a replica with an empty datadir` | not filed |
| 34 | `fix(replication): hand a Pod the scale out never restored to replica recovery` | not filed |
| 35 | `fix(replication): rebuild a replica that stalled behind the primary` — **a CRD change** | not filed |
| 36 | `fix(switchover): refuse a switchover whose replicas cannot sync, before locking the primary` | not filed |
| 37 | `fix(switchover): release the primary when the replica sync fails` | not filed |
| 38 | `feat(pitr): archive binary logs of a standalone MariaDB` — **the second exception to "bug fixes only"** | upstream lists standalone PITR as planned in `docs/pitr.md` |
| 39 | `feat(webhook): let a MariaDB's storage class follow its StatefulSet` — **the third exception to "bug fixes only"; the webhook needs `get` on StatefulSets** | not filed |
| 40 | `feat(multicluster): move a MariaDB to a new generation through multi-cluster` — **the fourth exception to "bug fixes only"** | not filed |

Commits 1 and 3 are the two that make failover complete at all. 5 and 6 are the
ones that act in steady state on a healthy cluster — check those first if a
rebase misbehaves. 7 and 8 are independent of the other six, and of each other.
9–11 are one incident (the new primary stays `read_only`), 12 and 13 are the
recovery-machinery defects that made the same incident worse.

### 7 — `archiveTimeout` does not bound the RPO

Separate defect, separate subsystem, same shape: a knob whose name promises
something the code never delivers.

`archiveBinaryLogs` deliberately drops the active binary log from the list it
ships (`pkg/binlog/archiver.go`, `binlogs = binlogs[:len(binlogs)-1]`), and
**nothing in the operator or the agent ever issues `FLUSH BINARY LOGS`**.
`spec.archiveTimeout` is only a `context.WithTimeout` on the upload. So binary
logs reach object storage only when MariaDB rotates on its own — at
`max_binlog_size` (1 GiB by default) or on restart. Everything written since the
last rotation is unrecoverable, for an unbounded period.

It is worse than a plain outage because it looks healthy. A no-op cycle still
logs `Archiving binary logs` and `Binlog archival done`; the "already archived"
and "object exists" skips are both at `V(1)`. Observed in production 2026-08-03:
`BinlogsArchived=True`, a successful cycle logged every 10 minutes, and
`lastArchivedTime` two days old on `…-bin.000001` at position 374 — a binary log
containing no transactions at all.

The fix rotates the active binary log when the time since `lastArchivedTime`
exceeds `archiveTimeout`, which makes the field mean what it says. Rotation is
guarded on `@@gtid_binlog_pos` having moved since this archiver last rotated:
MariaDB rotates unconditionally, so an idle primary would otherwise accumulate
one empty binary log per interval forever.

Only the primary runs the archiver (`shouldArchiveBinlogs` returns early on
replicas), so this issues no SQL anywhere else.

**Config-only fallback if this is ever dropped:** a small `max_binlog_size` in
`spec.myCnf`. That ties the RPO to write volume instead of time, which is
strictly worse — a quiet database gets the worst coverage — but it needs no
patched image.

### 8 — enabling PITR breaks switchover

Turning point-in-time recovery on makes every primary switchover fail, and the
failure takes writes down until a human intervenes. Four parts, one incident.

**The trigger.** `configureReplicaOpts` adds `WithResetMaster(false)` when PITR
is enabled, so the demoted primary keeps its binary logs — correct, archival
must not lose them. `ConfigureReplica` then reaches `SET GLOBAL gtid_slave_pos`
without the `RESET MASTER` that normally clears the binlog first, and assigns
the *new* primary's `gtid_binlog_pos`, which is **behind** the demoted primary's
own binlog:

```
Error 1947 (HY000): Specified GTID 0-10-1291069 conflicts with the binary log
which contains a more recent GTID 0-11-1294159. If MASTER_GTID_POS=CURRENT_POS
is used, the binlog position will override the new value of @@gtid_slave_pos
```

It is behind because `log_slave_updates` is **off** in single-cluster topology
(`internal/controller/mariadb_controller.go`, enabled only for multi-cluster).
A replicating node records what it applied in `gtid_slave_pos` and none of it
reaches its own binary log — so the new primary's `gtid_binlog_pos`, read at the
moment of promotion, holds only its local writes. The fix reads
`gtid_current_pos` instead, the union of the two, and tolerates 1947 when
`ResetMaster` is suppressed **and** the effective `MASTER_USE_GTID` is
`current_pos`, where the server merges the binlog position in and the error is
advisory. Under `slave_pos` it still fails: there the assignment decides where
replication resumes. `getReplicaOpts` forces `slave_pos` on the recovery path,
so the mode is resolved exactly as `changeMaster` resolves it, overrides
included.

Upstream fixed the mirror image and stopped there. `e3e07c62` swallows **1948**
in `ConfigurePrimary`, naming *"(multi-cluster, PITR)"* as the trigger and
noting it *"will completely block switchover/failover operations"*. 1947, in
`ConfigureReplica`, was left alone — `grep -rn 1947` across upstream finds
nothing. `c37902db` (26.3.0) introduced the `ResetMaster(false)` suppression
that creates the situation in the first place.

**Why one error became a 25-minute outage.** The switchover used to commit
`status.currentPrimaryPodIndex` only after *all six* phases succeeded. The
primary Service selector is built from that field
(`reconcilePrimaryService`), so until it moved, traffic kept going to the old
primary — which phase 2 sets `read_only` on and only phase 6 would ever unset.
Observed in production 2026-08-03: `mdb-0` was promoted and writable at
17:23:20 and stayed unused for 25 minutes while the Service pointed at a
read-only `mdb-1`, because phase 6 failed with 1947.

The promotion is now committed as soon as the new primary is writable. The
phases after it reattach replicas and demote the old primary; they are
convergence work the steady-state reconcile retries, and none of them makes the
promotion any more or less true. They read a pinned `switchoverFromPodIndex`,
since the status no longer names the node they act on.

**The convergence path had to be fixed for that to be safe.** `getReplicaOpts`
returned early on `!forceReplicaConfiguration` *before* applying the PITR guard,
so steady-state reconciliation passed `ConfigureReplica` no options and fell
back to `ResetMaster: true` — deleting binary logs the archiver had not shipped
yet. That is exactly the path that converges a demoted primary, so it is the one
that must keep them. The guard now sits above the early return.

**Also re-entrancy.** `waitForReplicaSync` waits for replicas to reach the old
primary's GTID. Once a later phase has repointed them at the new primary they
can never receive it, so `MASTER_GTID_WAIT` burns the whole `syncTimeout` and
the routine restarts — unbounded. It now skips a replica observed to be
following someone else. This mirrors patch 2, which covers only
`waitForNewPrimarySync`, the failover branch; the wedge above went through the
sibling function, which patch 2 never touched.

### 9 — a failover can commit a `read_only=1` primary (commits 9–11)

The 2026-08-18 incident: the switchover *completed* — `Primary switched`, the
-​primary Service moved, the cluster reported ready — and writes still failed
with `ERROR 1290 (HY000): server is running with the --read-only option`,
because the **new** primary was `read_only=1`. A replica's `read_only` is only
ever cleared by `ConfigurePrimary` (patch 6 keeps replicas read-only), and
this one never cleared it.

Three independent reasons no code path fixed it:

**Commit 9 — upstream's 1948 tolerance skips `DisableReadOnly`.**
`singleClusterTopology.ConfigurePrimary` handles the tolerated error 1948
(`gtid_slave_pos` has no value for the replication domain, see the quote in
defect 8) with an early `return nil` *inside the `isReplica` block* —
swallowing the error and skipping the `DisableReadOnly` that comes after it.
So a promoted node that was a replica (and therefore `read_only=1`) stays
read-only, while promotion carries on as if nothing happened: the 1948
tolerance itself is what defeats the failover. The comment upstream shipped
with the tolerance says it must not block switchover operations — it just
chose the wrong way to not block them. The fix logs and falls through;
`DisableReadOnly` and the replication-user SQL always run.

Upstream also shipped the other half of this story: `26.6.0` introduced a
maintenance `read_only` reconciler that *would* re-assert `read_only=0` on the
current primary — but it is gated on the cluster being `Ready`, which it is
not while a recovery is wedged, and its reconcile is skipped entirely while
replicas are being recovered. The steady-state replication path that could
also fix it is skipped for a node whose role already reads `Primary`.

**Commit 10 — the promotion is committed even when the new primary is still
read-only.** `configureNewPrimary` now reads `@@global.read_only` back after
`ConfigurePrimary` and fails the phase if it is still ON. The promotion is
committed only after that phase succeeds (see defect 8), so a wedge here
re-tries the configuration instead of blessing it. Events carry
`PrimaryStillReadOnly`.

**Commit 11 — nothing ever re-asserts `read_only=0` on the primary.** After
the incident the cluster converges *only* if some path turns the new primary
writable again. `assertPrimaryWritable` mirrors the replica assertion from
patch 6: one cheap read of `@@global.read_only` per reconcile, `DisableReadOnly`
only when it is ON, non-fatal on an unreachable pod. It runs on the primary
path even when `ConfigurePrimary` is skipped, and stays off during maintenance
read-only and while a switchover (which manages the primary's `read_only`
itself) is pending.

The same commit guards the mirror: the replica-path assertion (patch 6) never
runs against a pod the spec designates as primary, because role status lags a
promotion and could otherwise force the promoted node back to read-only.

**What the incident was not.** The ex-primary was never reattached — but not
because the operator lacks the machinery. The switchover skips demoting an
unreachable old primary, and the wedged replica recovery (commit 13)
short-circuited the reconcile before the steady-state path that would have
reconfigured the returning pod ever ran. That path falls through to a full
`ConfigureReplica` for any non-primary pod without replication — verified in
source; it was starved, not broken. No `Error 1236` was ever observed, and the
suspicion that GTID is seeded from the new primary's binlog is contradicted by
the code (`getReplicaOpts` seeds from the replica's own agent GTID, or clears
and learns from the primary). **No fix was needed and none was made.** What
remains is untested in a live drill with a returning ex-primary — see the
Known gap below.

### 10 — a retried backup is double-compressed (commit 12)

Fixed upstream in `26.10.2` by `cdc262fd`; kept here as the record of the incident.

`compressFile` replaces the plain file in place (`file.tmp` → `file`), and the
backup command re-runs `Compress` over the same path whenever its container is
restarted (`RestartPolicy: OnFailure`). The second pass compresses the stream
the first pass produced: `gzip(gzip(xbstream))` reaches object storage.
Restore unwraps exactly one layer, so `mariadb-backup`'s `mbstream` reads a
gzip header where it expects an xbstream chunk and dies with:

```
xb_stream_read_chunk(): wrong chunk magic at offset 0x0
```

That is what made the 2026-08-18 recovery backup permanently corrupt, which in
turn made the `pb-init` job fail, which wedged the recovery (commit 13). Any
backup — scheduled or recovery — could hit it; nothing else flagged it,
because the archive looked fine and only restore noticed.

The fix, now upstream's, skips compressing a file that already starts with the
target format's magic: gzip (`1f 8b`), bzip2 (`BZh`) or zstd (`28 b5 2f fd`). A plain mariadb-backup stream starts with the xbstream
header, never either magic, so a genuine plain backup is never skipped. The
also-obvious fix, `RestartPolicy: Never`, is applied by users, not by us; the
sniff protects whatever the policy is.

### 11 — a failed `pb-init` job wedges replica recovery (commit 13)

Replica recovery pins the pod's init container on
`status.replication.replicaToRecover`, which is cleared only after the
recovery's `pb-init` restore job completes. `reconcileAndWaitForInitJob`
treated a **Failed** job (e.g. `BackoffLimitExceeded`) exactly like a running
one: "not complete, requeue in 1s" — forever. Nothing deleted or re-fired the
job, the field was never cleared, the pod stayed `Init:0/1` ("Waiting for
replica recovery"), and the cluster reported `Ready=False, ReplicaRecovering`,
which in turn froze binlog archival (a quiet PITR gap) and short-circuited the
reconciles that would have repaired the rest of the topology. The only way out
was a human deleting the stale PhysicalBackup.

Now a failed init job is deleted and re-created, up to 5 per-pod retries
recorded in a `k8s.mariadb.com/pb-init-retry-<pod>` annotation on the MariaDB
resource. A transient failure (bad network to object storage, a just-now
corrupt object that a re-taken backup fixes) converges unattended. Above the
cap the job is left in place as evidence and a `InitJobFailed` warning event
is emitted — re-firing a job that fails for a deterministic reason would only
churn.

### 12 — a fresh replication cluster never becomes Ready (commit 14)

The `a9e4cf1f` role inference (defect 4) classifies a pod as
`ReplicationRolePrimary` whenever its index equals
`Status.CurrentPrimaryPodIndex` and it has no connected replicas. That is the
desired post-failover signal — but `CurrentPrimaryPodIndex` is defaulted from
`spec.replication.primary.podIndex` on the **first status pass**, before
`ConfigurePrimary` has ever run. A brand-new cluster therefore reports its
spec-primary as `Primary` immediately, and `shouldSkipPrimaryReconciliation`
skipped primary configuration forever: no replication user, no `read_only`
assertion. Replicas configured against that unset-up primary, replication
never established, `Seconds_Behind_Master` stayed NULL, and the agent
readiness probe (the "one cause" above) kept every pod NotReady. The operator
logged `Configuring replica` for pods -1/-2 every reconcile and never
`Configuring primary` — production never saw this because new clusters are
bootstrapped with a `PhysicalBackup` init (a different path); the integration
suite saw it on the first CI run of `teda/26.6.0` (2026-08-21): 7 specs timed
out waiting for `mariadb-repl` to become Ready. Upstream is unaffected (no
such fallback) and its CI at `26.6.0` is green; the same fresh-replication
symptom is tracked upstream in #1692 and #1730, both still open.

The fix gates the role-based skip on `HasConfiguredReplication()`, the
condition `reconcileReplication` sets only after the first full, successful
pod pass. A fresh cluster always runs `ConfigurePrimary` at least once;
a converged cluster — and the post-failover case commit 4 was written for —
behave exactly as before. The multi-cluster branch is untouched.

### 13 — reused binary log names are never archived (commit 15)

The archiver keyed archived binary logs by filename: object
`server-<id>/<filename>`, index entry deduplicated on `binlogFilename`. A
server whose numbering restarts — `RESET MASTER` on a re-initialised replica
that later becomes primary — writes `…bin.000001` again. The upload is skipped
because the object exists, the index entry is skipped because the filename
exists, and the agent still logs `Binary log … archived` and advances
`status.pointInTimeRecovery.lastArchived*`. Every archival alert stays green;
only `lastRecoverableTime` freezes, because no base backup can anchor in a
binary log that never reached the archive.

tdconnect-production, 2026-09-30 → 2026-10-06: last real upload `000272`,
then five primary flips and a re-clone; six days of binary logs were never
archived. The tell is `Binary log … archived` with no `Uploading binary log`
before it.

New archives are keyed `server-<id>/<filename>.<first event unix time>` and
the key is recorded as `objectName` in the index; entries without it keep the
old key, so existing archives still restore. The archiver indexes exactly the
binary logs it uploaded, deduplicated on filename plus first event time, so a
binary log indexed under its old key is not indexed again under the new one. A
restart is detected when the local file named `lastArchivedBinaryLog` no longer
matches the archived one (end position, last event time), or is gone while
newer numbers are lower. Either resets the archival status, the same as a
`server_id` change, so a restarted sequence is not skipped by number.

### 14 — a rebuilt replica replays the whole binary log (commit 17)

Deleting a replica's PVC and Pod to rebuild it brings the Pod back on an empty
datadir. Nothing runs `pb-init` for it: that happens on initial bootstrap, on
scale-out, and in replica recovery, and recovery only starts once a replication
error has outlived `errorDurationThreshold`. The steady-state replication path
configures the empty Pod at GTID `''`, so it replays the primary's binary log
from the start and stops on Error 1133 at the first `GRANT` to a user that only
exists in the primary's base data. Liveness fails, the Pod crash-loops, and
only after five minutes does recovery restore it.

With `replica.bootstrapFrom` and `replica.recovery.enabled` set on a cluster
whose replication is already configured, a non-primary Pod that has no replica
connection and an empty `gtid_current_pos` is now restored by replica recovery
straight away, and the replication path no longer configures it. Without
either field the behaviour is unchanged.

### 15 — switching S3 TLS off rolls every MariaDB Pod (commit 18)

The `pki-s3` volume and `MARIADB_OPERATOR_S3_CA_PATH` used to be rendered only
when the S3 `tls.enabled` was true. They sit in the MariaDB StatefulSet's Pod
template whenever a PointInTimeRecovery is attached, so moving binlog archival
from a TLS endpoint to a plain-HTTP one changed the template, rolled every Pod
and switched the primary. Seen on gruntjes-production on 2026-12-08 when its
backups moved from SeaweedFS to a Versity gateway.

Both are now rendered whenever `tls.caSecretKeyRef` is set. Whether the client
speaks TLS, and whether a backup Job is handed `--s3-ca-cert-path`, still
follows `tls.enabled`; with TLS off the S3 transport ignores the CA. A spec
with TLS on and a CA renders the same Pod template as before
(`pkg/builder/testdata/statefulset-pod-template-pitr-s3-tls-ca.json`), and so
does the same spec with TLS off.

### 16 — a standalone MariaDB never replays binlogs (commit 19)

A PITR restore (`bootstrapFrom` with `pointInTimeRecoveryRef`) took its start
GTID from the replication agent, which only HA clusters run. On a standalone
MariaDB every reconcile failed with `error getting agent: high availability
must be enabled`, no binlog was replayed, and the MariaDB still reported
`Ready=True` because the failure came before any condition was set. Seen on
2026-12-08 restoring gruntjes-production backups into a single instance.

A standalone restore now reads its start GTID through SQL; commit 22 changed
how (section 19). HA clusters still ask the agent.
Any error while replaying is recorded as `BinlogsReplayed=False` with reason
`ReplayBinlogsError`, which turns `Ready` false.

### 17 — a replay with nothing to apply fails (commit 20)

When the restored backup's GTID was the last archived GTID, the timeline held
one binary log ending at that GTID, and `mariadb-binlog --start-position`
failed with `Binary logs never reached expected GTID state`. The replay Job
restarted until its backoff ran out and the MariaDB stayed `Ready=False`
(restore test, 2026-12-08, `0-11-1779`). `BuildTimeline` now returns
`ErrNothingToReplay` for that shape. The controller marks the binlogs
replayed without a Job, the `pitr` command writes an empty target file, and
the replay script exits 0 on an empty target file.

### 18 — a non-strict restore that skips the replay looks healthy (commit 21)

With `strictMode: false` and no archived binary logs for the backup's server
(`binlogs for server server-10 not found`), the replay is skipped and
`BinlogsReplayed=True` with reason `ReplayBinlogsSkipped`: the MariaDB is
`Ready` with no sign that transactions after the backup may be missing. The
skip stays, but it now emits a `BinlogReplaySkipped` Warning event and sets
`BinlogReplayIncomplete=True` with the cause.

### 19 — `LOAD_FILE` is disabled on our image (commit 22)

Commit 19 read `mariadb-operator.info` with
`LOAD_FILE(CONCAT(@@global.datadir, …))`. `mariadb:11.8.5` runs with
`@@secure_file_priv` NULL, which disables `LOAD_FILE`, so every reconcile of a
standalone restore failed with `LOAD_FILE returned NULL` (258 times in 2
minutes, `BinlogsReplayed=False`, 2026-12-08) while `SELECT
@@gtid_current_pos` on the same instance returned the right start GTID,
`0-11-1779`.

The physical restore copies `mariadb_backup_binlog_info` to
`mariadb-operator.info` and sets no GTID variable, so the restored server has
no binary logs, an empty `gtid_binlog_pos`, and `gtid_current_pos` equal to
the restored `mysql.gtid_slave_pos`. That matches the backup only when it was
taken on a replica; a standalone source backs up its primary, whose
`gtid_slave_pos` is empty or stale. The standalone path therefore takes, in
order:

1. the PhysicalBackup's `k8s.mariadb.com/last-gtid` annotation, which the
   backup Job writes from that same file, when it provably belongs to the
   restored backup: the last scheduled backup completed (`Complete=True`,
   reason `JobComplete`, transition not before `lastScheduleTime`) before the
   MariaDB was created, and no earlier `targetRecoveryTime` selected an older
   backup;
2. otherwise `@@gtid_current_pos`, which is right for a replica-taken backup
   (`0-11-1779` on 2026-12-08).

A primary-taken backup that fails the check fails with `GTID not found`, or
starts from a stale `gtid_slave_pos` if one survives. Only the controller
changed; Pod templates and data-plane images did not.

### 20 — the restorable point freezes at a switchover (commits 23–24)

Two defects, found read-only on production on 2026-12-08. Each one alone stops
`lastRecoverableTime` at the switchover until the next daily PhysicalBackup.

**The timeline walk stopped at a rotate-ended binary log** (commit 23).
`BuildTimeline` only crossed to another server when the last binary log of
the current one ended with a stop event, and only when that server had a later
binary log after a GTID gap. tdconnect-production: server-11 `bin.000016` ends
at `0-11-39266` with a rotate event, `000017` holds a stop event and no
transactions, and the next server-11 GTID is `39280`; `39267`–`39279` sit in
server-10 `000001`–`000003`. The walk ended at 11:58:03. A binary log closed by
a rotate event now counts as closed; only a crash-truncated one still ends the
walk. When a server runs out of binary logs, or its next one lies past the
target after a GTID gap, the walk looks for a GTID-continuous binary log in
another server. A real GTID gap still ends it.

**The outgoing primary's open binary log was never archived** (commit 24).
Only the primary archives, only closed binary logs, and never during a
switchover. Once demoted, the old primary is a replica and never archives
again, and with `log_slave_updates` off the new primary's binary log has none
of those transactions. edunorm-productionv2 lost `0-11-14970599`..`14973143`
(~2,545 GTIDs) from the archive this way, tdconnect-production
`0-10-41253`..`41255`.

The controller now closes the outgoing primary's binary log right after
unlocking it and before pointing it at the new primary, and, as the last
switchover phase, asks that Pod's agent (`POST /api/binlog/archive`) to archive
its closed binary logs. Status still names the old primary at that point, so
the agent's own primary check passes, and the new primary's archiver is still
held off by the switchover condition, so only one writer touches `index.yaml`.
Both steps are best effort and bounded (10 s rotate, 30 s archive), skipped in
a failover where the old primary is gone, and logged plus a
`BinlogArchivalError` event on failure; the switchover never waits on them
beyond that.

**Both commits need `MARIADB_OPERATOR_IMAGE` from this release, not only the
controller image.** The timeline is built in three places: the controller's
pre-restore validation (controller image), and the binlog replay Job and the
agent's `lastRecoverableTime` (both `MARIADB_OPERATOR_IMAGE`). With only the
controller bumped, validation passes but a `26.10.2-teda.2` replay Job still
stops at the switchover and `lastRecoverableTime` stays frozen. A teda.2 agent
answers the archive request with 404; the controller logs, raises the warning
event and carries on, so the switchover itself is unaffected.

### 21 — VPA cannot target a MariaDB (commit 25)

A VerticalPodAutoscaler whose `targetRef` is a MariaDB reports
`ConfigUnsupported`: VPA resolves a custom resource's Pods through its scale
subresource, and the CRD declared no `labelSelectorPath`. The MariaDB and
MaxScale scale subresources now read `.status.selector`, which the status phase
fills with the StatefulSet's Pod selector (`app.kubernetes.io/name`,
`app.kubernetes.io/instance`). The StatefulSet behind it is untouched, so
nothing rolls.

### 22 — a not-ready cluster reconciles itself every second (commit 26)

Found on 2026-12-09, when the edunorm productionv2 primary crashed on ENOSPC: the
operator wrote ~568 requests/min instead of ~45, 5,465 MariaDB writes and each
of its three ConfigMaps patched ~1,800 times in 30 minutes, none of them
changing anything. Three things fed it. The status phase writes every replica's
GTID positions and lag, which change with every transaction, and the MariaDB
watch reacted to that write, so the controller triggered itself. The SQL and
Connection phases requeue every second while the cluster is not Ready. And every
ConfigMap and status patch was sent even when it was empty. The watch now drops
updates whose only change is replica positions or lag, the not-ready requeue is
10s, no-op patches are skipped, and a replica error below
`errorDurationThreshold` requeues at the threshold, which the self-trigger used
to cover. An automatic failover with no promotion candidate retries after half
the time the primary has been failing, between 5s and 1m, and a delayed
failover requeues when the delay ends instead of every second.

### 23 — replica recovery wipes the only copy of lost commits (commit 27)

Same incident: crash recovery on the primary lost its last commits, which the
replicas already held, and both replicas stopped on 1236 "bogus data in log
event" reading the primary's torn binary log. Replica recovery rebuilds a replica
from the primary once that error outlasts `errorDurationThreshold`, which would
have destroyed the only copy of those commits. Before rebuilding a replica that
reported an error, the operator now compares its `gtid_current_pos` and
`gtid_io_pos` with the primary's `gtid_binlog_pos`, and refuses when the
replica is ahead in any domain, or stopped on 1062/1032. A replica that only
cannot stream from the primary (1236 on a torn binary log tail) is still
rebuilt when it is not ahead. A refusal sets `ReplicaRecovered=False` with
reason `ReplicaRecoveryBlocked`; `k8s.mariadb.com/replica-recovery-force`,
listing the replica Pods, overrides it and is removed once they recover.

### 24 — a restarted replica is writable without the operator (commit 28)

Same incident: replicas restarted while the operator was scaled to zero ran
`read_only=OFF`, because only the operator's maintenance phase set it. The init
container now renders `read_only=ON` for every Pod that is not
`status.currentPrimaryPodIndex`, and the maintenance phase disables it on the
primary as before. MariaDB has no `super_read_only`; since 10.11 `read_only`
binds `SUPER` too. Only the init image changes; the Pod template does not, so
nothing rolls.

### 25 — SQL resources write to a demoted primary (commit 29)

Found on 2026-12-09, after planned switchovers on `26.10.2-teda.7`: a `User`
and two `Grant` reconciles landed on the demoted primaries of two clusters as
local GTIDs the new primaries never received. One of those replicas then
stopped on 1236 and was correctly refused a rebuild by commit 27. User, Grant
and Database connected through the primary Service, which the switchover only
repoints on the reconcile after it commits status, as root, which holds
`READ ONLY ADMIN` and so ignores the `read_only` that commit 28 boots replicas
with. They, their finalizers and root password changes now connect to the Pod
in `status.currentPrimaryPodIndex`, and refuse to write while a switchover is
in progress or while that Pod is `read_only`. A replication cluster in
maintenance with `readOnly: true` therefore holds SQL resources back until it
leaves maintenance.

### 26 — replica recovery can clone a broken replica (commit 30)

Found on 2026-12-10: a replica restarting on 1236 kept a Ready Pod, and the
replica recovery PhysicalBackup (`PreferReplica`) only required five seconds of
zero error codes, which an IO thread reconnecting in a loop reports between
attempts. Such a replica would be cloned into the replica being rebuilt. A
replica is now a backup source only when it is not being recovered, neither
`SHOW REPLICA STATUS` nor the MariaDB status records an IO or SQL error, both
threads run, the lag is within `maxLagSeconds`, and its `gtid_current_pos` and
`gtid_io_pos` lie inside the primary's GTID history (commit 27's check). With
`PreferReplica` the backup falls back to the primary when no replica qualifies;
with `Replica` it waits.

### 27 — a rebuilt replica is taken for a scale out and boots empty (commits 31–34)

Found on 2026-12-10 on `26.10.2-teda.9`: deleting replica `-2`'s PVC and then
its Pod, on a 3-replica cluster with `podManagementPolicy: Parallel` and S3
PhysicalBackups, briefly dropped the StatefulSet's `status.replicas` to 2.
`isScalingOut` compared that with `spec.replicas` and started a scale out from
index 2, which took a `pb-scaleout` backup. One reconcile later the status
caught up, which reads as a rollback, so the PVC and `pb-init` phases never ran.
`-2` booted on an empty datadir, because its init container only waits when
`replicaToRecover` names it, went Ready and joined the Service. Forced
replication configuration failed only because the agent's
`mariadb-operator.info` restore marker was missing; with a VolumeSnapshot it
would have trusted the snapshot's GTID and configured the empty replica as
healthy. `ScaledOut=False` then stayed stuck, and blocked replica recovery for
good.

Commit 31 starts, indexes and rolls back a scale out from the StatefulSet's
`spec.replicas`, never its status. Commit 32 makes a replica's init container
exit with a dedicated termination message on an empty datadir, when the
cluster can restore it (`replica.bootstrapFrom` and `replica.recovery.enabled`
on a configured cluster); replica recovery reads it from the Pod status and
restores the replica, which therefore never runs empty. Commit 33 refuses to
force a replication position on a replica with an empty `gtid_current_pos` and
no user tables, in both the agent and the VolumeSnapshot branch, since the
VolumeSnapshot path writes no restore marker. Commit 34 ends a scale out
without configuring a Pod it never restored, one without a `pb-init` Job or a
PVC provisioned from the VolumeSnapshot, and leaves it to replica recovery;
this is what releases a cluster already stuck in `ScaledOut=False`.

### 28 — a stalled replica looks healthy and wedges the primary in a switchover loop (commits 35–37)

Found on 2026-12-10 on edunorm `productionv2`: a thin-pool ENOSPC on 2026-12-09
had torn the primary's binary log at `.000214:2964821`. Both replicas sat at
`0-10-15117498`, about 98k transactions behind the primary's `0-10-15215xxx`,
while `SHOW REPLICA STATUS` reported both threads running, no IO or SQL error
and `Seconds_Behind_Master: 0`: the IO thread waited at the torn position and
received nothing. Replica recovery never triggered, as it only acts on error
codes. The data-plane update rolled both replicas and then switched the primary
over: every attempt locked the primary, set `read_only`, timed out in
`MASTER_GTID_WAIT` after `syncTimeout` and restarted from the lock, so the
primary stayed fenced, a write outage, until the MariaDB was suspended.

Commit 35 compares each replica's `gtid_current_pos` with the primary's
`gtid_binlog_pos` per domain on every status reconcile, reading the primary
first. A replica whose threads run without error, with `Seconds_Behind_Master`
0, its relay log applied, its `gtid_io_pos` and `gtid_current_pos` unchanged
since the previous observation and the primary ahead, gets `stalledSince` and
`stalledMessage` with its gap, and a `ReplicaStalled` event. A replica applying
what it received is never stalled. Replica recovery rebuilds it once the stall
outlasts `recovery.errorDurationThreshold` (default 5m), with the usual safety
checks, also while an update is in progress, which an update waiting on that
replica otherwise never ends; a stalled replica is no `PhysicalBackup` source.
Commit 36 runs a check before the switchover locks anything: every replica
following the primary that is behind its `gtid_binlog_pos` must reach it within
`syncTimeout`, waited for with `MASTER_GTID_WAIT` on an unlocked primary. A
replica that does not is reported with its gap in a `SwitchoverBlocked` event
and the `PrimarySwitched` condition, and the switchover is retried every 30
seconds without fencing the primary; an update checks the same before it
triggers the switchover, and waits. Commit 37 unlocks the primary and disables
`read_only` in the same reconcile when the "Wait sync" phase still fails, with
a `PrimaryUnlocked` event, through the same helper the stale-switchover reset
uses.

### 29 — a standalone MariaDB cannot have point-in-time recovery (commit 38)

Every MariaDB gets point-in-time recovery, HA or not. Upstream gated
`IsPointInTimeRecoveryEnabled` on `spec.replication.enabled`, so a
`pointInTimeRecoveryRef` on a single-replica MariaDB did nothing, and enabling
replication on it was not an option: the webhook rejects replication with fewer
than two replicas. Commit 38 enables it for any non-Galera MariaDB. A
standalone with the reference gets `log_bin` and `log_basename=<name>` in
`0-default.cnf`, the agent sidecar with `--binary-log-archival` (its
`--config-dir` is the mounted `conf.d`, as the replication init container and
its `mariadb.conf.d` volume are not there), the agent's RBAC, ServiceAccount
token and basic-auth Secret, and the root password push. The agent lives in
`spec.replication.agent` with `enabled` unset, and `autoUpdateDataPlane` bumps
its image. A new agent image alone never restarts the only Pod:
`holdBackStandaloneAgentImage` keeps the running agent image while it is the
only difference from the existing Pod template (semantic derivative, so API
server defaults do not count), and the new image goes out in the next restart
that happens anyway, a server image bump for one. A removed field is not seen
as a difference, which only delays the agent image, never adds a restart. The
entrypoint initializes a server with binary logging off, so an idle standalone
has an empty `gtid_binlog_pos` and its PhysicalBackup has no GTID to start a
replay from: the backup Job's metadata step crash-looped on it in CI. A
standalone's backup now first runs `FLUSH PRIVILEGES`, which is binary logged,
when `gtid_binlog_pos` is empty. Everything else is gated by `HasDataPlaneAgent`, which equals
`IsHAEnabled` for every MariaDB without the reference, so no existing MariaDB
rolls on upgrade. Adding the reference restarts the standalone once.

### 30 — a MariaDB cannot record a storage class move (commit 39)

platformop moves an HA MariaDB to a new storage class itself: it rebuilds each
member on a claim of the new class, switches the primary, and recreates the
StatefulSet with the new claim template class while the MariaDB is suspended.
`spec.storage.storageClassName` was immutable, so the MariaDB kept the old
class; on 2026-12-17 edunorm `productionv2`, gruntjes `production` and tdconnect
`production` said `local-encrypted` while their StatefulSets and PVCs were on
`local`, and a StatefulSet recreated from the MariaDB would have brought the old
class back. Commit 39 lets the class change only once it is done: the webhook
compares the effective class (`storageClassName`, else
`volumeClaimTemplate.storageClassName`) of the old and new MariaDB, and a
change is accepted only when the `storage` claim template of the existing
StatefulSet already has the new class. A change with no move behind it, a
missing StatefulSet or a StatefulSet the webhook cannot read is rejected, so the
class never becomes a setting that does nothing. Galera uses the same field and
the same rule. A `volumeClaimTemplate` class change without `storageClassName`
was accepted before and silently ignored; it now follows the same rule. The
operator itself never acts on the class: nothing restarts and the StatefulSet
is not touched. The webhook reads the StatefulSet with an uncached `get`, which
its ServiceAccount needs: the chart's `templates/webhook/rbac.yaml` grants it;
a deployment from the upstream chart must grant it separately, or every class
change stays rejected.

### 31 — a MariaDB cannot move to a new topology or class without downtime (commit 40)

platformop changes the HA mode, the storage class or the VM cluster of a
MariaDB by creating generation N+1 beside generation N, replicating into it
and promoting it. Multi-cluster carried the replication, but only between two
HA clusters, and a cluster restored from a PhysicalBackup started replicating
from an empty `gtid_slave_pos` and replayed what the backup already held.
Commit 40:

- admits a multi-cluster member with `replicas: 1` and no HA. It writes binary
  logs with `log_slave_updates`, and takes `server_id` and `gtid_domain_id`
  from `spec.replication` (left `enabled: false`) when set. The operator
  configures its `multi-cluster` connection itself, since the replication
  controller does not run for it. The settings live in the default config
  file, so a running MariaDB that joins multi-cluster picks them up at its next
  Pod start.
- records the GTID of every PhysicalBackup of a multi-cluster primary, as for
  point-in-time recovery, and seeds `gtid_slave_pos` from it before the first
  `CHANGE MASTER` of a member bootstrapped from that PhysicalBackup. When the
  annotation cannot be proven to belong to the restored backup, the member
  refuses to replicate.
- lets the promoted member leave: removing `spec.multiCluster` resets the
  `multi-cluster` connection and clears `currentMultiClusterPrimary`. The
  webhook refuses it while another member is the primary.
- refuses a replica decrease that would remove the current primary Pod, and
  disabling replication while the primary is not Pod 0.

`internal/controller/mariadb_controller_multicluster_move_test.go` writes
during the catch-up and compares `CHECKSUM TABLE` on every Pod for 1→3, 3→1
and both class changes. CI runs it on PRs into and pushes to `teda/*`.

## Evidence

kind, 5 nodes, k8s v1.35, 3-replica MariaDB with `autoFailover: true`, then
`docker stop` on the node hosting the primary:

| | `podIndex` moves | failover log lines | writes return |
|---|---|---|---|
| upstream `26.3.0`, after 7 min | no | **0** | no — both survivors `read_only=1` |
| this fork | yes, in **17s** | yes | yes |

Upgrading is not a fix. Every one of the defects was re-verified against
`26.6.0` when this branch was rebased onto it on 2026-08-03:

| Defect | Status in `26.6.0` |
|---|---|
| 1 failover candidate selection | `pkg/controller/replication/failover.go` is **byte-identical** to `26.3.0` |
| 2 `waitForNewPrimarySync` re-entrancy | unchanged logic; #1654 still closed `not_planned` |
| 3 reconnect replicas whose primary is gone | still gated on Pod readiness |
| 4 role inference | still reports `Unknown` for a primary with no connected replicas; `26.6.0` only added the multi-cluster `PrimaryReplica` case |
| 5 replica following a dead primary | the early return on `role == Replica` is **verbatim** |
| 6 `read_only` re-assertion | same early return, same gap |
| 7 `archiveTimeout` | `pkg/binlog/archiver.go` is **byte-identical** to `26.3.0` |
| 8 PITR breaks switchover | `26.6.0` fixed the **1948** half (`e3e07c62`) and left 1947 unhandled; the end-of-loop status commit and the `getReplicaOpts` early return are both unchanged |
| 9–13 post-failover wedges | all introduced after this fork's rebase; defects 9 (1948 fall-through) and 11 (maintenance `read_only` reconciler gated on `Ready`) exist upstream but the others are not fixed there — the forked code paths are fork-only |

Defect 8 was found *after* that rebase, in production, on this fork. `26.6.0`
made it visible rather than causing it: picking up the 1948 tolerance is what
let the promotion phase succeed, so the failure moved to the phase after it.

Rebased onto `26.10.1` on 2026-10-06. 161 upstream commits, most of them in
replication; the verdicts:

| Patch | Status in `26.10.1` |
|---|---|
| 1–5 | applied cleanly; upstream code on those paths unchanged |
| 6 | dropped — `pkg/controller/maintenance/read_only.go` converges `read_only` on every Pod every reconcile, unconditionally without MaxScale |
| 7 | carried — upstream has no rotation on `archiveTimeout` |
| 8 | reduced — upstream `bef96546` removed `RESET MASTER` from replica configuration, so the `ResetMaster` guard has nothing to guard; `16cca7ce` keeps the new primary `read_only` until its last phase, so committing status earlier would point the Service at a read-only node. Kept: the 1947 tolerance in `ConfigureReplica` and the re-entrant replica sync |
| 9 | dropped — `cd51735f` |
| 10 | dropped — contradicts `16cca7ce` |
| 11 | dropped — see 6 |
| 12 | carried, and extended to zstd, which upstream added |
| 13, 14 | carried |
| — | the 3s replication-client connect deadline that rode along with 12/13 is dropped: CI on 26.10.1 lost a different "becomes Ready" spec on every run with it and none without it; the driver's 5s dial timeout already bounds a connect to a dead primary |
| 15 | new — upstream #1815 open |
| 16 | upstream [PR #1941](https://github.com/mariadb-operator/mariadb-operator/pull/1941) cherry-picked (open upstream): 26.10.1 sends `MASTER_DEMOTE_TO_SLAVE` to `Current_Pos` replicas, Error 4191 ([#1936](https://github.com/mariadb-operator/mariadb-operator/issues/1936)); it looped edunorm-productionv2's switchover on the 26.10.1-teda.1 rollout and blocked writes for ~5 min. Drop once upstream merges it |

Rebased onto `26.10.2` on 2026-10-26. 87 upstream commits; the verdicts:

| Patch | Status in `26.10.2` |
|---|---|
| 1–5, 7, 8 | carried; applied cleanly except 8, whose `ReconcileRequest` now sits beside upstream's MaxScale-inferred `currentPrimaryPodIndex` (`d84f72c5`). The switchover phases still read `status.currentPrimaryPodIndex`, so `fromPrimaryPodIndex` keeps falling back to the status |
| 12 | dropped — `cdc262fd` skips compression when the file already starts with the target format's magic, for gzip, bzip2 and zstd; upstream's `TestBackupCompressors` compresses twice and round-trips |
| 13 | carried — `58ddf0d1` stops re-creating the init Job of a Pod that is already running ([#1629](https://github.com/mariadb-operator/mariadb-operator/issues/1629)); a *failed* job is still waited on forever |
| 14 | carried — `e6ea056f` requeues while the primary has *no* role on a fresh cluster; commit 4 gives it role `Primary` early, which upstream's `shouldSkipPrimaryReconciliation` still skips on |
| 15 | carried — `16287bf0` changed `BuildTimeline` around it without conflict |
| 16 | dropped — `e071201b` is the merged form of PR #1941 |

What `26.6.0` did change in this area is a refactor: `replConfigClient` became
`topologyManager.TopologyForMariaDB(...)`. Patches 2–6 were re-applied against
it; 4 moved into the extracted `getReplicationRole` helper, which now takes
`podIndex` directly.

**Known gap.** Unattended post-failover recovery is still not drilled end to
end. The original drill fixture had no `PhysicalBackup`, so after reattachment
the replicas hit `Error 1236 ... GTID not in the master's binlog` — the
promotion `RESET MASTER` trap. Upstream's designed answer is
`spec.replication.replica.recovery` + `bootstrapFrom`, which our production
clusters do configure, but the full reattachment of a *returning ex-primary*
after a failover has **not** been proven in a drill. Commit 13 and upstream's
`cdc262fd` (formerly commit 12) make the recovery path reachable and self-healing; 9–11 make the promoted primary
writable. What remains unproven is the last half hour of a failover: the old
primary coming back and re-joining as a replica. Until the drill covers it,
treat a real failover as something to watch rather than something to trust.

**Latent watch items, deliberately not code:** the steady-state reattach of a
pod whose `CHANGE MASTER` keeps failing error-loops with `Ready=False` and
does not escalate to replica recovery (the recovery trigger needs a
`LastIOErrno` in status, which a never-configured pod does not have); and the
switchover phases that silently skip fencing a non-ready old primary keep no
record that they did. Both are covered by the same drill gap above.

## Releasing

Push a tag matching `[0-9]+.[0-9]+.[0-9]+-teda.[0-9]+`.
`.github/workflows/teda-release.yml` builds `linux/amd64` and pushes to ghcr;
nothing else in the repo triggers on that pattern. The ghcr package must stay
**public**: the operator writes its own image reference into every new HA
cluster's `spec.replication.agent.image` and `initContainer.image`, and those
Pods run in tenant namespaces that hold no pull secret.

## Branch naming

- `teda/<upstream-version>` is a release line: a long-lived base that
  `<upstream-version>-teda.N` tags are cut from. Only release lines use `teda/`.
- Feature and fix branches use the conventional-commit type as prefix:
  `fix/<slug>`, `feat/<slug>`, `chore/<slug>`. They open PRs into the release
  line. `docs/<slug>` cannot be used while the upstream-inherited `docs` branch
  exists; use `chore/` for documentation changes.

## Rebasing onto a newer upstream release

1. Check each row above first — a fixed defect should be dropped, not carried.
   Verify against the new tag's source, not the issue's state; #1654 is closed
   and still broken.
2. Branch the release line `teda/<new-version>` from the new tag and cherry-pick the commits
   from the table above, in order. They are deliberately one-per-defect so a
   partial rebase is meaningful.
3. Re-run the kind drill. A rebase that compiles proves nothing here — every one
   of these defects is invisible until a node dies.
4. Tag `<new-version>-teda.1` and repin in the infra repo
   (`kubernetes/platform-services/cozystack-service-packages/cozystack-mariadb-operator-package.yaml`).
   There is no image automation on this pin, on purpose: a new operator build
   must never reach production without a drill.

Consumer-side notes, rollout gates and rollback live in `docs/mariadb-operator-fork.md`
in the infra repo.
