# pagestore — ingest & materialization abstraction

How changes *enter* the store (ingest) and how a logical "page as of an LSN" is
*produced* (materialize) are abstracted behind narrow interfaces, so that the
**same logical pipeline runs unchanged on POSIX, SPDK and cloud** — only the
backend bindings (and *where* materialization runs) differ.

This doc sits above [`LSM_ARCHITECTURE.md`](LSM_ARCHITECTURE.md) (the layer
model, read planner, compaction/GC), [`WAL_REDO.md`](WAL_REDO.md) (the redo
mechanics) and [`LSM_OBJECT_STORAGE_PLAN.md`](LSM_OBJECT_STORAGE_PLAN.md)
(tiering). It defines the *deployment-agnostic* contract those pieces plug into.

Current MVP progress and the remaining operational gates are tracked in
[`MVP_STATUS.md`](MVP_STATUS.md).

## First principle: WAL is truth, page is a materialized view

A page is never the unit that *must* be durable — the change is. The durable
record can be either the **page** (page-ingest) or the **WAL** (wal-ingest); a
page at a given LSN is then a *view* derived from the nearest base image plus the
WAL deltas after it. Two corollaries drive the whole design:

1. **Redo (WAL→page) is a materialization step, never on the hot read path.**
   Reads return an already-materialized versioned page (from a cache or an image
   layer). Materialization happens at *ingest time*, in the *background*, or for
   *cold* pages — but a hot read pays no redo. (This is the Aurora placement, not
   Neon's read-time redo; it keeps local-NVMe reads fast.)
2. **Pages are cached at multiple tiers; only one tier is authoritative.** The
   compute-local cache (RAM buffer pool + local-NVMe page cache, à la Neon LFC /
   Aurora Optimized Reads) accelerates reads and is *non-authoritative* (rebuilt
   on miss). The store's sealed image layers are the durable authority.

## The two abstract operations

### `ship` — get a change into the store durably

Ingest is a *policy*, expressed over the existing IPC opcodes:

| policy | what crosses to the store | lands in | seals to |
|--------|---------------------------|----------|----------|
| **page-ingest** | full page (`WRITEV`/`EXTEND`) | memtable | image layer |
| **wal-ingest**  | WAL records (`WAL_APPEND`)   | delta staging | delta layer |

Both go through the *same* shape: `ship → mutable staging → sealed immutable
layer → manifest`. page-ingest seals **image** layers (already materialized);
wal-ingest seals **delta** layers (need materialization to become pages).

The choice is per-deployment policy, not a code fork (see the binding table).

### `materialize` — turn (base image + delta chain) into an image-layer page

```
materialize(timeline, key, block, target_lsn)
   = read plan (LSM_ARCHITECTURE read path):
       base = newest image layer version <= target_lsn
       deltas = delta layers covering (base_lsn, target_lsn]   (ascending)
   -> apply deltas onto base via PG rm_redo
   -> new image-layer page version  -> manifest ADD_LAYER
```

This is the **only** place redo runs. It is pluggable in *where* it runs — the
`PsMaterializer` binding:

| binding | runs where | redo engine | writes result to | use |
|---------|-----------|-------------|------------------|-----|
| **inline-none** | n/a | none | — | page-ingest: pages already materialized |
| **local-worker** | same host (sidecar / recovery-worker-style PG in recovery) | `rm_redo` in an isolated context | local image layer + manifest | POSIX / SPDK wal-ingest |
| **serverless** | cloud (Lambda/fn) | `rm_redo` reading layer objects from S3 | new image-layer **object** in S3 + manifest | cloud wal-ingest |

Crucially the *input* (a read plan: base image object + ordered delta payloads)
and the *output* (an image-layer page version, recorded in the manifest) are
identical across bindings. On cloud, S3 only stores immutable layer **bytes**;
the Lambda is the compute that reads base+deltas and produces the page — "S3
materializes" is shorthand for "a serverless function materializes from S3".

## One pipeline, three deployments

```text
              ┌─────────── ship (page | wal) ───────────┐
 PG backend ─►│  staging (memtable | delta staging)     │
              │      │ seal                              │
              │      ▼                                   │
              │  immutable layer (image | delta) ──► manifest
              └──────────────────┬──────────────────────┘
                                 │ (wal-ingest only)
                    materialize (inline | local-worker | serverless)
                                 │  rm_redo: base + deltas -> image layer
                                 ▼
                          image layer ──► manifest
   read: getPage@LSN ─► page cache (compute-local ─► storage) ─► versioned image layer
                         (no redo on this path)
```

The boxes are deployment-invariant. Only the bindings below change.

### Backend binding table

| concern | abstraction | POSIX | SPDK | Cloud |
|---------|-------------|-------|------|-------|
| byte log (seg/wal/meta) | `PsStorage` | posix files | spdk nvme | posix on instance disk |
| layer files (local/hot) | `PsLayerStore` | posix files | spdk/posix | local cache of objects |
| layer object tier (cold) | `PsLayerStore` object ops | none | none | **S3** |
| ingest policy | `ship` | page (now) → wal | page → wal | **wal** |
| materializer | `PsMaterializer` | inline / local-worker | local-worker | **serverless (Lambda)** |
| compute page cache | materialized-page cache | RAM + local NVMe | RAM + local NVMe | RAM + local NVMe (LFC) |
| read | read planner + cache | uniform — versioned image layers | uniform | uniform |

Reading down a column gives a complete, consistent deployment. Reading across a
row shows the *only* thing that varies is the binding — the pipeline is the same.

## Invariants (must hold in every binding)

- **No redo on the hot read path.** Reads resolve to a cached or sealed image
  page; redo is confined to `materialize`.
- **Materialize is off the foreground ack path.** `ship` acks once the change is
  durable (page in staging+seg, or WAL durably appended). Materialization is
  asynchronous/background/on-demand-for-cold, never blocking commit.
- **Install-new-before-delete-old / idempotent GC** carry over unchanged from
  `LSM_ARCHITECTURE.md` regardless of where materialize ran.
- **The materializer's output is a normal image layer.** Whether produced by a
  local worker or a Lambda, it is an ordinary sealed image layer recorded in the
  manifest — the read path cannot tell the difference.
- **Compute-local pages are a cache, the store is authority.** Losing the local
  cache is always recoverable from the store.

## Mapping to current code & status

- `PsStorage` (posix / spdk) — **done** (byte-log backend).
- `PsLayerStore` local (posix) — **done**.  The filesystem-backed object provider
  and durable upload/verification are done for local testing.  Download,
  eviction, and remote deletion mechanisms exist, while cache residency policy
  and remote-orphan reconciliation keep phases 5–6 partial.  A real S3 provider
  is planned.
- `ship` page-ingest → memtable → image layer (+manifest, compaction, GC,
  restart-from-layers) — **functional path done**.  LSM phases 2–3 remain
  partial because image indexes are dense and layer-block cache invalidation is
  not implemented.
- `ship` wal-ingest: WAL shipping (`archive_library`) + per-page WAL index +
  delta-layer format + read plan — **partial** (7a/7b and continuous auto-index
  done; the continuous recovery-worker topology is proven, while its managed
  production lifecycle remains).
- `materialize`:
  - inline-none (page-ingest) — **done** (the page is the image-layer version).
  - local-worker — **continuous topology proven**: `wal_only_redo_demo.sh` runs
    a recovery worker that replays shipped WAL into image layers via smgr, and
    `continuous_redo_demo.sh` keeps a WAL-only writer and a distinct recovery
    worker online together while later archived segments are materialized.
    Restartpoints publish a durable `pagestore_materialized_wal_lsn()` only
    after their buffer flush completes.  The pre-control publication order is
    relation-page store sync, the after-relation-sync probe, marker write,
    marker store sync, and the after-marker-sync probe.  PostgreSQL then makes
    the local restartpoint durable in `pg_control`; only after that does the
    post-control hook advance retention.  Both H1 probes are therefore before
    `pg_control` durability, and a failed pre-control publication leaves the
    old local restartpoint authoritative so recovery can retry.  This covers
    process crashes within the materializer; it does not claim recovery from
    store loss or any failure outside that boundary.
    named H1 fault points pause after relation-page sync/before marker write or
    after marker sync/before retention advance; they are pause-only test
    controls and add no durability edge when disabled.  Because the hook runs
    in PostgreSQL's checkpointer child, the harness records the exact child
    report, stops the complete materializer postmaster, safely removes the
    release/control markers, and lets the supervisor recover without assuming
    that its worker generation changed at the probe.  Supervisors compare that watermark
    with `pagestore_shipped_wal_lsn()`, or read
    `pagestore_materializer_lag_bytes()` directly; the lag API fails closed
    outside recovery so a writer cannot masquerade as a
    caught-up materializer.  Writer-side control planes use the read-only
    `pagestore_materializer_status()` row instead: it reports the store-observed
    marker, lag, and latched release checkpoint without asserting that the
    caller is the worker, and returns NULL progress fields until a valid
    timeline-local marker exists.  A worker must explicitly set
    `pagestore.materializer = on`; startup then requires the localsvc backend,
    full relation routing, and an unpinned read horizon.  Installing the
    `pagestore` extension provisions these declarations persistently in each
    monitored database.  After the first durable marker is established,
    writers may set `pagestore.materializer_max_lag_mb` to pause WAL archiving
    when that marker falls too far behind.  The
    limiter stops only at complete segment boundaries and always includes the
    first writer-owned checkpoint completion observed for the current marker
    (plus room for a crossing record). This makes that checkpoint readable,
    but it may not be a usable restartpoint: resolving invalid-page references
    can require later WAL and a later checkpoint beyond the limit. The limit
    supports configuration reload, so an operator can temporarily raise it
    without restarting the writer and restore it after the durable marker
    advances. This is a manual intervention, not an automatic escape. Writer
    checkpoint state is separate from recovery's pg_control updates. The release
    checkpoint is durably latched: later checkpoints cannot move the bound
    until materialization advances.  Any already-started segment is allowed to
    finish, including an interrupted bootstrap or a prefix left before the
    limit was enabled.  All progress records carry the logical timeline, so a
    branch cannot inherit its parent's marker or latch.  PostgreSQL's archive
    retry loop resumes shipping when the marker selects the next release
    checkpoint.

    Ordinary materializer backpressure logs its onset at LOG. While retries
    remain blocked for the same reason the archiver warns once per minute.
    Missing watermarks and exhausted recovery allowances warn immediately.
    After a successful append crosses the blocked WAL position the archiver
    logs elapsed milliseconds, deferrals and peak observed lag. Resending
    earlier WAL bytes leaves the pause active. This accounting is local to
    the archiver process and does not change archive limits or retry timing.

    `pagestore_materializer_supervisor` now continuously drives
    checkpoint-to-marker progress for one provisioned worker, records owner and
    worker generations, fences duplicate owners, applies bounded retry, and
    replaces a crashed worker.  `materializer_smoke` provisions the pair and
    acts as its acceptance client.
  - serverless (Lambda) — **planned**; same read-plan input, writes an image
    layer object to S3.
- `PsMaterializer` is not yet a named vtable in code — today materialization is
  the recovery worker. Promoting it to an explicit interface (inline /
  local-worker / serverless) is the abstraction this doc commits to.

## Local materializer supervisor

Meson installs the POSIX foreground service as
`pagestore_materializer_supervisor`.  It accepts `--config PATH`; the strict
schema-4 JSON object requires absolute `pg_ctl`, `psql`, `data_dir`,
`socket_dir`, `log_file`, `state_dir`, and controller-owned
`retention_authority_dir` paths, a PostgreSQL `port`, and a
controller-assigned nonzero `retention_owner_id` that remains stable across
replacement workers and is globally unique across every timeline managed by
the authority directory (owner IDs are not merely timeline-local).  It also requires a globally unique
`controller_instance_id`; generation authority records bind the consumer to
that identity, and takeover from another identity fails closed until the old
controller has explicitly quiesced and handed off its worker.
Optional fields select `database`, `user`, polling/replay-idle/progress timeout
intervals, command timeout, exponential retry bounds, and the maximum
consecutive failure count.  Before starting a replacement worker the supervisor
durably increments `retention_generation` and passes both retention values as
postmaster settings.  `--check-config` validates and prepares the runtime
directories without taking ownership.

The supervisor holds exclusive `.instance` locks in both PGDATA and the
retention authority directory for its lifetime. Changing `state_dir` cannot
create a second owner for the same worker. Lock contention exits with
status 75 and invalid configuration exits with 78. Lock contents are
diagnostic. The held `flock` is authoritative.

The supervisor and online controller hold shared locks on the original
`.lock` files. Older controllers and the serialized flow still require
exclusive access. In both directories the matching `.maintenance` locks
serialize supervisor polls with online operations. The controller waits up
to `progress_timeout_ms` for an active poll. The supervisor skips busy polls
and defers its progress checks while the controller owns the window. During
that time the last published status can be stale. After a controller crash,
a healthy paused worker reports `replay_paused`. Retry the controller with
its original arguments to resolve the pause. The supervisor never resumes
replay on the controller's behalf.

Generation allocation and its lock are stored by owner ID in
`retention_authority_dir`.  The controller must supply one shared durable
namespace for every incarnation of an owner; it must not be a per-PGDATA or
per-supervisor status directory.  Consequently replacement PGDATA instances
with different `state_dir` values serialize on the same generation authority.

`state_dir/status.json` is replaced atomically after fsync and reports schema,
state, owner PID/epoch, worker generation, retention owner ID/generation,
consecutive failures, last error, timestamps, and the last
replay/shipped/materialized LSNs and lag.  Normal
service-manager termination releases ownership but deliberately leaves a
healthy PostgreSQL worker running; the next owner increments its epoch and
adopts that worker.  Startup, health, missing progress API, restartpoint, and
replacement failures share bounded exponential retry.  Exhaustion publishes
`failed` and exits nonzero for the outer service manager to handle.

The recovery startup process registers its WAL and WAL-index floor before the
first redo record is applied.  A stale generation or registration failure is a
fatal startup error.  After a restartpoint marker becomes durable, the worker
advances the same pin; a transient failure leaves the older conservative floor,
while a stale response stops the fenced worker.  Supervisor handoff does not
drop the pin because the healthy worker remains live, and crashes retain it
until a higher controller generation takes over.

## Online branch preparation

Use the installed controller with the same schema-2 configuration as the
serialized flow below. Install the matching library and controller, upgrade
the writer extension with `ALTER EXTENSION pagestore UPDATE TO '1.13'`, and
let the materializer replay the upgrade before invoking the controller.

```sh
pagestore_branch_prepare --online --config branch.json
```

This mode supports a WAL-only writer and one continuous recovery materializer.
The writer keeps serving existing sessions, including transactions that span
the fork. Checkpoints, WAL switches and archive backlog can still affect
latency. Only materializer replay pauses. A matching supervisor can stay
running. Use a fresh prepared directory
and child incarnation. The existing private-writer fields are required by the
configuration schema but the controller never starts a private writer.

The writer must have both `route_all` and `route_user_tablespaces` off. Both
processes must use the same localsvc store, cluster identity and parent
timeline, default tablespaces and `max_prepared_transactions = 0`. Keep the
materializer as the **only publisher of parent relation pages** throughout
the operation. Do not attach another routed writer, promote the materializer
or change roles during preparation. The controller checks the configured
pair. The current IPC protocol does not fence additional independent clients.
Other topologies must use the serialized flow. Online mode never falls back
to stopping the writer.

1. Capture and pin an SLRU base as in the serialized flow. Request a public
   checkpoint and verify its exact mirrored control image and admission
   fence. Switch WAL and wait for archive and replay.
2. Pause recovery and flush a restartpoint. If replay has advanced into
   another segment, resume it and retry with a new checkpoint before creating
   the timeline. Attempts are bounded. This establishes the physical snapshot
   at a verified switch boundary.
3. Run `pagestore_prepare_branch_online` on the paused materializer. It checks
   the exact replay and durable marker, verifies the WAL chain through the
   switch, extends the checkpoint's SLRU ranges through replay and captures
   the worker's catalog maps. The worker has seen no later commits. The
   daemon samples the same finite admission cap used in serialized branching.
   The worker rechecks the pause and position around bootstrap publication.
4. Publish the receipt, release temporary retention and resume recovery.
   After an interruption retry with the same mode and configuration. Only
   consume a `complete` receipt. The two modes reject each other's journals.

For portable boot, restore control with `--archive-bootstrap` at
`checkpoint_redo_lsn`. Pass **`recovery_lsn`** as the sixth argument to
`pagestore_install_prepared_branch_bootstrap` and as the inclusive
`recovery_target_lsn`. This is the **start** of the final switch record.
PostgreSQL compares record starts. Using `checkpoint_end_lsn` here could stop
replay before concurrent commits. The seventh argument is `fork_lsn`, the
segment boundary immediately after the switch. The serialized receipt
continues to use `checkpoint_end_lsn` for recovery.

`mvp_golden_test.sh BUILD --online` exercises concurrent commits, an open
transaction, a controller crash, exact retry, SLRU comparison, promotion,
isolated child writes and child restart. A distributed vendor must enforce
exclusive publication and an exact replay frontier at the owner before it
can support this operation through the same local interface.

### Start a writable online child

Use the same PostgreSQL build for both sides, with `initdb`,
`pagestore_control_restore` and `pagestore_walrestore` beside the configured
`pg_ctl`. Run as the PostgreSQL OS user. The example uses the database and
role `postgres`. Choose a short, unused absolute path under an existing
directory, separate from the parent, authority and preparation directories.
Use letters, digits, periods, underscores and hyphens in path components.

```sh
root=/var/tmp/branch-42
pagestore_branch_prepare --online --config branch.json --start-branch "$root"
psql -h "$root/socket" -p 5432 -U postgres -d postgres
pg_ctl -D "$root/data" -m fast -w stop
pagestore_branch_prepare --config branch.json --start-branch "$root"
```

The first command prepares, installs and promotes a child at the new switch
boundary. To choose a later point, reserve the child **without** starting it
and add `--start-branch` to the final `--at-lsn` command below. The same
option works with `--from-base` or with a retained snapshot, for example

```sh
pagestore_branch_prepare --history history.json --config other-child.json \
    --at-time 2026-01-15T12:00:00Z --start-branch /var/tmp/branch-43
```

The controller prints a JSON endpoint after verifying the system identifier,
data directory, routed timeline and writable state. The original receipt
stays in `prepared_dir`. Each child has its own private Unix socket directory
and no TCP listener. The root also holds `data`, redo `scratch` and
`postgres.log`. The first install needs the running parent and pagestored.
Later starts use the installed cluster and pagestored. Keep the controller
configuration, directories and bindings intact.

The controller stages a fresh cluster, records a `publishing` claim in
`pagestore_branch.compute.json`, renames the staged directory into place,
syncs its parent and marks it `published` before starting PostgreSQL.
After interruption retry with the same arguments. For a completed receipt
use the last command in the first example to start or reconnect. It checks
the installed `compute.json` against the claim and receipt. A missing
published compute, a new destination or a different target fails closed.
History pool entries cannot run as writable children. These checks cover
one controller directory. Keep other computes off the child timeline.

### Recover an online branch to a later record end

Reserve a fresh child with `--online` before the desired point in history.
Leave it offline and keep the original configuration and prepared directory.
With synchronous commit enabled, record a flushed position in a separate
query after `COMMIT`. Concurrent transactions flushed by that point are
included too.

```sh
pagestore_branch_prepare --online --config branch.json
# Run the workload on the parent.
target=$(psql "$WRITER_DSN" -XAtc 'SELECT pg_current_wal_flush_lsn()')
# The parent can keep writing before and during staging.
pagestore_branch_prepare --config branch.json --at-lsn "$target"
```

The target is the **exclusive byte end** of the last WAL record to replay,
strictly after the original fork. A future position, a position inside a
record, or missing WAL fails preparation. For a switch record the end is
the next segment boundary. The controller switches WAL if needed, verifies
the chain from the original switch, records the target in the crash journal
and copies the suffix to the child via local WAL reads and appends. Storage
and preparation cost grow with the WAL interval. The materializer can run
past the target. Its later pages stay outside the frozen snapshot.

Use one target per child. Keep other clients off that child until staging
finishes. After interruption retry the same command, including `--at-lsn`.
The store compares already copied bytes on retry. Only boot from the latest
`complete` receipt with both target fields present. The controller locks
coordinate preparation but cannot prevent an independent compute from
starting. Keep parent WAL available until staging completes and retain the
original checkpoint, bootstrap and inherited WAL through boot.

Use the online control restore and installer above **unchanged** with the
original `checkpoint_redo_lsn`, `recovery_lsn` and `fork_lsn`. For recovery
on the child, use both extra fields from the new receipt.

* Add `--end-lsn <target_lsn>` to the child's `pagestore_walrestore`
  command. It requires every requested byte up to that bound and fills the
  unused end of the last file with zeros.
* Set `recovery_target_lsn` to **`target_record_lsn`**, the last record's
  start, with `recovery_target_inclusive = on` and
  `recovery_target_action = 'promote'`. PostgreSQL replays through its end.

All online topology restrictions still apply. The suffix must stay on the
same PostgreSQL timeline and exclude database and tablespace lifecycle
changes, WAL parameter changes and two-phase prepare. This mode cannot
rewind an existing child.
`mvp_golden_test.sh BUILD --at-lsn` covers the complete sequence including
multi-segment WAL, concurrent transactions, crash retry and child restart.

### Reuse one online snapshot for multiple targets

With the 1.9 extension and a daemon advertising `PS_FRONTEND_CAP_REUSE_BASE`,
keep the completed online preparation as a base. The following example
assumes `branch.json` prepared timeline 1 and timelines 2 and 3 are unused.
Pick two flushed WAL record ends on the **original parent** after the
physical `fork_lsn`. Each child needs a fresh identity and an empty prepared
directory outside PostgreSQL data directories and the source bundle.

```sh
jq '.new_timeline=2 | .new_incarnation=1 | .prepared_dir="/var/tmp/branch-2"' branch.json >child2.json
jq '.new_timeline=3 | .new_incarnation=1 | .prepared_dir="/var/tmp/branch-3"' branch.json >child3.json
pagestore_branch_prepare --from-base branch.json --config child2.json --at-lsn "$early"
pagestore_branch_prepare --from-base branch.json --config child3.json --at-lsn "$late"
```

The source timeline must still be live when creating a sibling. It can
already be serving writes. Its own recovery target may be earlier or later
than either requested end. The daemon gives each sibling the original
parent, fork LSN and admission sequence. The controller copies the original
SLRUs and relation maps, binds the bootstrap to the new child and stages
that child's WAL interval. No new base checkpoint or replay pause is needed.
Only the frozen page history is shared. Each child stores its own bootstrap
and WAL suffix, including any overlapping WAL.

Keep the base's configuration, prepared directory, parent control image
and WAL history available for as long as you want to create siblings.
Retry an interrupted clone with the same three arguments. The destination
journal records the source identity and requested end before creation.
Boot each child using its own completed receipt, timeline and incarnation
as in the previous section. The children have independent parent edges and
can run without the source compute. The controller still serializes preparation
for one writer.

### Managed snapshot history

Use the 1.10 or later controller and extension with a POSIX daemon advertising
`PS_FRONTEND_CAP_REUSE_BASE` and `PS_FRONTEND_CAP_SHARED_WAL`. Upgrade
the daemon first. **Once a shared interval has been recorded, older daemons
will refuse to open the store**, even after the timeline is retired.
The online topology and WAL replay restrictions above still apply.

Start with a working schema-2 online configuration. Give the pool a dedicated
directory, reserve unused timeline IDs and keep them separate from compute
timelines. The controller replaces the template's `new_timeline` for each
snapshot and uses its `new_incarnation` for the first use of each slot. The template path
is relative to the history file.

```sh
jq '.prepared_dir="/var/tmp/branch-history"' branch.json >template.json
cat >history.json <<'JSON'
{"schema":1,"template":"template.json","interval_seconds":3600,"timelines":[10,11,12]}
JSON
pagestore_branch_prepare --history history.json --snapshot
pagestore_branch_prepare --history history.json --watch
```

`--snapshot` takes one snapshot immediately. `--watch` runs in the foreground
and starts immediately on an empty pool. Subsequent captures wait for the
configured interval after the last completion. The process releases the
controller locks while sleeping and retries busy locks. The continuous
materializer can run under the matching supervisor during captures. Both
commands try to finish an interrupted slot first. If recovery cannot prove
the original cut, resolve that journal before continuing. By default, when full, the
watcher reports exhaustion and exits successfully. A one-shot capture
fails. Add fresh IDs to the configuration and restart to extend the pool.

On busy writers, set the optional `wal_interval_bytes` to capture a newer
replay base before the timer expires. For example, adding
`"wal_interval_bytes": 268435456` requests a new snapshot when the flushed
WAL position has advanced 256 MiB from the newest physical fork. The
watcher polls the writer once per second while a slot is available. The
first trigger wins. WAL segment padding counts towards this distance.
Size the pool for peak capture frequency with the chosen retention window.
This is a scheduling threshold. Replay still starts from checkpoint redo,
and delays, concurrent writes or a full pool can increase the actual span.
Previously bound requests keep their original snapshot.

In another shell, select a flushed record end on the same writer. Use a
fresh child timeline and a prepared directory outside the pool.

```sh
target=$(psql "$WRITER_DSN" -XAtc 'SELECT pg_current_wal_flush_lsn()')
jq '.new_timeline=4 | .new_incarnation=1 | .prepared_dir="/var/tmp/branch-4"' branch.json >child.json
pagestore_branch_prepare --history history.json --config child.json --at-lsn "$target"
```

Each `snapshot-<timeline>/pagestore_branch.prepare.json` becomes eligible
only after the daemon has protected its WAL and the controller has written
`history_ready_at`. The controller chooses the greatest live `fork_lsn` at
or before the target, checking the recorded incarnation. An older target
requires an older retained snapshot. A retry stays bound to the original
source and target. Keep the source in the configuration through retries.
Boot the child from its own complete receipt using `--end-lsn` and
`target_record_lsn` as described above, including when the target equals
the snapshot's fork.

Each snapshot and child independently protects parent WAL from the segment
containing checkpoint redo. The daemon reads the shared prefix through the
child's target. Promotion can archive an overlapping segment only if its
prefix matches. The controller still copies the small bootstrap files.
Retained history can grow even after the pool fills. Monitor capacity and
retire unused timelines explicitly with `pagestore_delete_branch` and the
correct incarnation after outstanding preparations finish. Deleting a
snapshot leaves completed siblings' retention in place. Automatic retirement
and reuse require an explicit retention policy.

### Branch at a timestamp

Install the matching daemon, controller and 1.13 extension. On the original
writer, update the extension and let the materializer replay the change.
Use a managed history pool and an unused child configuration.

```sh
pagestore_branch_prepare --history history.json --config child.json \
  --at-time '2026-12-12T14:30:00.123456+01:00'
```

Supply a calendar date, time with seconds and explicit `Z` or `±HH:MM`
offset. Fractions can contain up to six digits. The receipt normalizes
`target_time` to UTC. The controller rejects future targets and times
before the first eligible snapshot. Use `--at-time` or `--at-lsn` per
request. Boot the child with the same `target_record_lsn` and `target_lsn`
settings used for exact LSN recovery above.

The controller chooses the greatest live fork confirmed by the writer
at or before the requested time. It records `history_writer_time` after
the snapshot's WAL is protected. Older local receipts use their completion
second rounded up. This conservative bound can leave a short interval
between a physical fork and its eligibility. Keep the writer and controller
clocks synchronized.

The writer scans archived WAL in order from that fork. As in inclusive
PostgreSQL time recovery, it stops immediately before the first transaction
commit or abort with a local timestamp strictly later than the request.
The preceding record end becomes the exact LSN target. Concurrent
transactions can finish out of timestamp order, so this selects a WAL
prefix. It requires no commit timestamp tracking.

With `pagestore.wal_time_index` enabled (the default), online preparation
registers the verified switch with pagestored. A dedicated PostgreSQL
background worker on the WAL-only writer polls the owner every 500 ms
when idle. It catches up from the active snapshot through complete archive
segments, including WAL shipped while the worker was offline. The archive
callback can acknowledge shipment immediately. Branch queries can scan
the unindexed suffix while the worker is paused or behind.

Allow one additional `max_worker_processes` slot on an unpinned localsvc
writer with archiving enabled and both routing options off. Restart the
writer after installing the library to register the worker. It runs after
recovery and is independent of `pagestore.auto_wal_index`.

The worker, timestamp resolver and exact LSN staging code use the same
decoder. They publish verified record boundaries roughly every MiB and
at the scan tail. Each boundary stores the greatest local commit or abort
time seen since the snapshot switch. The transaction that stops a time scan is
excluded. For example, after transaction times 10, 30 and 20 the running
maxima are 10, 30 and 30. A request for 25 can only skip the first of
these transactions.

The daemon searches for the latest point within both the time and LSN
bounds. The writer verifies the snapshot switch, rereads the selected
record and checks its end before continuing. Exact LSN staging uses
the same verified prefix with only an LSN bound. A hit never supplies
the later transaction required to prove a time cut.

The POSIX owner keeps up to 512 points (about 24 KiB) per index and
widens the spacing for long intervals. It checkpoints the active snapshot
per parent timeline and keeps a second, volatile index for older queries.
A historical query cannot move the worker back to an older snapshot.
The index creates no retention pin.

At registration and after a scan changes the active index, pagestored
writes `wal_time_<timeline>.tmp`, syncs it, atomically replaces
`wal_time_<timeline>` and syncs the store directory. The version 1 file
contains a 64-byte little-endian header and up to 512 24-byte entries.
The header identifies the parent incarnation, system, snapshot switch and
fork. CRC32C covers the header with its checksum zeroed and every entry.
Startup checks the checksum, format, monotonic bounds and retained WAL
coverage. It ignores incomplete, stale or corrupt checkpoints. A crash
can lose uncheckpointed points. A miss falls back to scanning retained
WAL and can rebuild the index. If the registration itself is lost, the
next online snapshot or verified branch scan can establish it again.

To compare the paths, run the same lookup with
`SET client_min_messages = debug1` and toggle `pagestore.wal_time_index`
as a superuser. The messages report the resume LSN on a hit and the
number of archived WAL page reads.

#### Monitor and throttle background time indexing

On the writer, query the extension in its installed schema. The following
example uses the default search path.

```sql
SELECT * FROM pagestore_wal_time_index_status();
ALTER SYSTEM SET pagestore.wal_time_index_rate_mb = 16;
SELECT pg_reload_conf();
```

The default limit is 64 MiB/s of background WAL reads. Set the rate to
zero and reload to pause. Restore a positive rate and reload to resume.
The worker charges the actual read-ahead bytes, including resume checks.
Switch padding contributes to LSN distance but may require very little
I/O. The worker finishes a complete record after roughly 16 MiB per batch.
It waits for another complete segment when the last record is incomplete.
Foreground scans and WAL shipping have independent throughput.

| Field | Meaning |
|---|---|
| `supported` | The owner advertises time index status reporting. |
| `fork_lsn` | Physical fork of the active retained snapshot. |
| `archived_lsn` | Shipped WAL end rounded down to a complete segment. |
| `indexed_lsn` | Last verified record end, initially the fork. |
| `persisted_lsn` | Last successfully checkpointed index end. A restart can lose newer points. |
| `lag_bytes` | Distance from the indexed end to the complete archive end. A partial record can leave a nonzero lag. |
| `rate_limit_mb` | Configured background read limit in MiB/s. |

Missing horizons and their dependent lag are NULL. An idle writer without
a registered snapshot still reports the archive boundary when supported.
Progress includes foreground scans. A configured rate does not certify
worker liveness. Check the PostgreSQL log for deferred scans or worker
registration failures. The function is revoked from PUBLIC by default.

If the archive lacks a later transaction, the controller allocates one XID
in an empty transaction on the writer, switches WAL and waits for archival.
This can add archive traffic on an idle writer. Without a verified stop
record the request fails. An interrupted clone retains the resolved LSN
alongside the requested time. Retry with the same instant, including an
equivalent offset if desired. A retry never moves to a later WAL end.

### Rolling retention for point-in-time recovery

Upgrade the POSIX daemon, library and controller together, then update the
writer extension to 1.11 or later and wait for materializer replay. Finish any
interrupted clones created by older controllers before enabling retention.
They have no durable registration in their source receipts. Keep snapshot
slots exclusively for the controller. Never boot a compute on a pool slot.

For a 24-hour recovery window with hourly snapshots, this example reserves
26 timelines. Adjust the IDs to avoid existing timelines. When enabling the
policy on an existing pool, keep the same template, IDs and directories.

```sh
jq '.retention_seconds=86400 | .timelines=[range(10;36)]' history.json >rolling.json
pagestore_branch_prepare --history rolling.json --watch
```

`retention_seconds` is a positive integer and requires at least two slots.
Allow one slot per capture interval within the window, one for the preceding
snapshot and spare slots for delayed deletion or pinned clones. Both
`--snapshot` and `--watch` apply the policy before capture. A full pool
causes the watcher to wait and retry. A one-shot capture reports exhaustion.
To run a single collection without capturing, use
`pagestore_branch_prepare --history rolling.json --prune`. It returns
the retired timeline IDs as JSON. This command deletes eligible snapshots.

The cutoff uses the controller's wall clock and completed snapshot times.
Keep clocks synchronized. The controller retains all snapshots newer than
the cutoff and the highest fork LSN completed at or before it. It verifies
that boundary snapshot and its WAL before retiring older bases. The window
is a retention policy. Both timestamp and LSN requests require a snapshot
and continuous WAL coverage. Enabling or extending the policy cannot
recover history already removed.

An unfinished clone holds a source reference until its own complete receipt
is durable. Retry with the same configuration and target to release it.
The daemon also defers deletion for registered owners and descendants.
Completed siblings keep their independent parent WAL floors. Actual storage
can therefore exceed the configured time window, and physical WAL reclamation
runs separately in the daemon.

The controller journals retirement, waits for `deleted` at the exact
incarnation and removes only recognized bootstrap and SLRU artifacts. It
renames the receipt to `pagestore_branch.retired.json` in the same slot.
Leave this file in place. It supplies the preceding incarnation for the
next capture. After an interrupted retirement rerun `--prune` or resume
`--watch`. The controller checks the exact incarnation before resolving the
intent. A still-live snapshot is reconsidered under the current policy and
becomes selectable again if retained. An in-progress deletion finishes even
if the window has widened. With retention disabled, the next capture still
resolves outstanding intents. Avoid manual deletion or replacement of slots.

## Local serialized branch prepare

Meson also installs the one-shot `pagestore_branch_prepare --config PATH`
controller.  Its strict schema-2 JSON names absolute `pg_ctl`, `psql`, writer
and materializer PGDATA, writer log, private socket, and prepared-artifact
paths; public writer/materializer hosts and ports; a private writer port;
logical parent/child timelines; and optional database, user, polling, progress,
and command timeouts.  `--check-config` validates the topology and prepares the
owner-only socket/artifact directories.

The H1 branch-crash slice adds a CRC-protected operation journal around the
prepared receipt and service restoration. It covers only the controller's
prepared-receipt, materializer-resume, and normal-writer-restore transitions;
bootstrap installation, page-store layer recovery, and GC are outside this
slice.

The default serialized mode controls the complete branch boundary.

1. Take a writer-PGDATA operation lock and the materializer supervisor's own
   PGDATA lock.  A live supervisor or another branch operation fails with exit
   status 75; an externally owned replay pause also fails closed.
2. Pause the materializer, capture a restartpoint-proven SLRU base `C`, and
   resume it.  Then fast-stop the public writer so existing clients drain.
3. Restart that writer with TCP disabled on a mode-0700 private Unix socket;
   disable autovacuum, WAL senders, logical workers, and optional pagestore
   artifact/index workers.  `pagestore_branch_checkpoint()` verifies the clean
   shutdown checkpoint's exact mirrored control image and admission fence and
   returns its real WAL-record boundary `R/E`.
4. Switch/archive WAL, wait for durable shipping and materializer replay through
   `E`, pause again, and capture restartpoint/materialized fork `L >= E`.
   Prepare the store branch, catalog maps, and SLRUs while both sides remain
   fenced.
5. Atomically publish `pagestore_branch.prepare.json`, resume materialization,
   stop the private writer, restore its normal configuration, and update the
   receipt from `prepared` to `complete`.

Handled failures and termination signals make a best-effort service restore;
the intermediate receipt makes a branch already prepared before a cleanup
failure visible.  A hard process kill may still require manually resuming the
materializer or starting the writer.  The deployment must suspend an external
writer service manager for the command's duration; the materializer side is
mechanically fenced by the shared supervisor lock.  The portable artifact
continues to reject user tablespaces rather than guessing their topology.

## Why this shape (vs Neon read-time redo)

On **local NVMe**, reading a stored page is ~tens of µs; doing redo on the read
path (Neon's lazy model, tuned for S3 cold storage + scale-to-zero) is slower and
pointless. By keeping redo in `materialize` (background/cold) and serving reads
from versioned image layers + a compute-local page cache, local deployments stay
fast **and** the cloud deployment still gets WAL's wins (cheap durable commit,
cheap replication, S3-economical immutable layers) — without changing the
pipeline. The deployment that benefits from WAL-ingest most is "stateless
compute + remote commit durability" and/or "object-storage backing"; everything
else may stay on page-ingest. The abstraction lets both coexist.
