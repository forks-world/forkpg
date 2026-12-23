# pagestored deployment model

## Architecture decision

**Every forkpg compute talks to a local pagestored over shared memory.**
The daemon chooses how to serve each request. Changing where data lives or
how many replicas persist it must leave the PostgreSQL client and its request
semantics unchanged. Design each feature for both local and distributed
operation, even when the first implementation ships with one vendor.

`pagestored` names the service in this design. The existing executables are
`pagestore_daemon` and `pagestore_daemon_spdk`. This decision preserves the
existing process boundary and does not rename either binary. The distributed
roles and guarantees below are targets. [MVP status](MVP_STATUS.md) tracks
what runs today, and [CLOUD_RPC_OBJECT_STORAGE_PLAN.md](CLOUD_RPC_OBJECT_STORAGE_PLAN.md)
specifies the engine-agnostic remote RPC contract, object-storage data model,
and PostgreSQL/MySQL multi-engine evolution plan behind this boundary.

```text
  compute host
  +-----------------------------------------------------------+
  | forkpg                                                    |
  |   PostgreSQL hooks and localsvc client                    |
  |                  |                                        |
  |                  | shared-memory IPC                      |
  |                  v                                        |
  | local pagestored                                          |
  |   standalone: serve through the local core and vendors    |
  |   distributed: cache, route and forward to the owner      |
  +----------+------------------------------+-----------------+
             |                              | network
             v                              v
        local storage             WAL and storage services
                                            |
                                            v
                                   durable storage vendors
```

In this document a *vendor* is a daemon-side implementation of a capability,
such as persisting WAL or accessing immutable layers. A deployment selects
compatible implementations. It can combine local and remote capabilities.

## Who owns each decision?

| Component | Responsibility |
|---|---|
| forkpg | Execute SQL, enforce MVCC, generate WAL, supply PostgreSQL state and invoke the local client at the required read, flush and recovery boundaries. |
| Local pagestored | Own the IPC endpoint, handle request lifetime and backpressure, and serve locally or route to the authoritative service. Keep discovery, network retries and replica placement here or in downstream services. |
| Pagestore core at the owner | Resolve timeline ancestry and page visibility, validate recovery coverage, publish branches, plan compaction and decide when history is safe to reclaim. |
| Vendors | Implement the requested persistence, publication, ownership and I/O guarantees. Report completion, failure or an uncertain outcome. |

PostgreSQL-specific work such as decoding WAL and running `rm_redo` can stay
in a PostgreSQL worker. The daemon controls where storage requests go. A
worker uses the same local interface wherever it runs. The client never
selects a remote shard, votes on a WAL quorum or opens an object-store URI.

## Deployment examples

| Deployment | Compute-host daemon | Authoritative state and failure boundary |
|---|---|---|
| Local | Runs the core directly against local storage. POSIX is the reference path. SPDK supports a subset of functionality. | The local store owns the history it has persisted. Local sync relies on the device surviving. The current writer can still hold unarchived WAL. |
| Local with an object tier | Keeps local ownership and caches or evicts verified immutable layers. | A remote layer protects those bytes. Recovering a lost host also requires the metadata, bootstrap state and WAL covering the recovery point. |
| Distributed | Acts as a local proxy and cache. It routes requests to the current storage or WAL owner. | The WAL service protects the acknowledged prefix. The storage owner publishes recoverable history. Losing the compute cache must leave both intact. |

Today the object tier uses a filesystem directory. A cloud object provider
and replicated WAL are independent capabilities. Enabling one must never
implicitly advertise the guarantees of the other.

Standalone, compute proxy, storage owner and WAL service are logical roles.
They can be colocated or run separately. A standalone request calls the
core directly without a loopback RPC or a consensus round. In a distributed
deployment many compute proxies can share one timeline. Only its designated
authority may publish changes to a given resource. A proxy cache cannot
advance a durable frontier or independently authorize GC.

## Keep the local IPC boundary

[`backend_localsvc.c`](backend_localsvc.c) uses a private channel in the
daemon's [shared-memory protocol](pagestore_ipc.h). The read path can hand
PostgreSQL a shared-memory file descriptor and offset so its usual read
completion and page verification still run. Keep this path for every
deployment. A network protocol belongs behind the daemon. A channel number,
file descriptor or process ID has meaning only on the local host.

Adding a vendor should require no IPC change. If a feature needs a new
semantic operation, version it once for all deployments. For longer remote
waits, preserve the short local fast path and provide bounded polling followed
by interruptible waiting. Bound outstanding work and propagate backpressure.
Cancellation stops a wait but cannot prove a remote mutation was rolled back.
On reconnect, validate the daemon generation and the requested timeline
incarnation before accepting a reply or reusing cached state.

## Contracts shared by vendors

Start with [`PsStorage`](pagestore_storage.h) for byte logs and
[`PsLayerStore`](pagestore_layer_store.h) for immutable layers. Add a
capability where a feature needs a stronger guarantee than those interfaces
provide. The daemon validates required capabilities at configuration or
attachment time and rejects unsupported operations before mutation. For
example, a request requiring replicated durability cannot fall back to a
local flush when a peer is unavailable.

### WAL durability

For a future synchronous WAL flush, forkpg supplies the timeline and target
LSN at the PostgreSQL durability boundary. The local daemon returns success
only when the entire prefix through that LSN is durable under the configured
policy. A local vendor can sync the log. A replicated vendor must obtain
durable quorum acknowledgement under the current writer epoch. Both permit
grouping several waiters behind the same flush.

Keep the acknowledged WAL prefix, materialization progress and remotely
recoverable history distinct. A commit need not wait for image construction
or object upload. WAL reclamation must still respect every consumer and
recovery dependency. Today's [archive path](WAL_REDO.md) ships completed
segments asynchronously. A synchronous guarantee requires integration with
PostgreSQL WAL flush and recovery, including the open segment.

### Publication, retries and ownership

The core defines the preconditions for publication. A local vendor can use
exclusive ownership and a durable manifest update. A distributed vendor
must reject stale owners at the authority that applies the mutation, even
if an old process resumes after a lease expires. Keep the writer or storage
ownership epoch separate from the timeline incarnation and IPC channel
generation. Each protects a different lifetime.

For example, consider branch creation when the reply is lost.

1. Protect the parent history needed at the selected fork point and validate
   the page, WAL and PostgreSQL bootstrap state against that same view.
2. Publish the child identity, ancestry, visibility limits and retention
   dependencies together from the reader's perspective. A crash before
   publication must leave the child unavailable.
3. If the reply is lost, resolve the original operation at the authority.
   An exact retry returns the existing result. A conflicting request fails.
   A timeout alone cannot justify deleting the child or releasing its pins.
4. Apply the same retention and ancestry rules during GC on either topology.
   The vendor performs physical deletion only after the core authorizes it.

The [local controller](MATERIALIZATION.md#online-branch-preparation) can
derive a consistent cut from a WAL-only writer and a paused recovery
materializer. A later request can reuse that snapshot for another child.
The owner validates both timeline incarnations and the common parent,
then publishes a sibling with the original fork LSN and admission sequence.
Sampling a new sequence could expose a same-LSN rewrite. Following the source
child's current timeline could expose its private writes.

The [local compute launcher](MATERIALIZATION.md#start-a-writable-online-child)
binds a completed receipt to one private PostgreSQL installation. Control
restore and WAL recovery go through pagestored. The local directory lock
and publication markers coordinate retries on that host. A distributed
vendor must fence concurrent writers at the storage authority across hosts,
including during recovery and after a compute is replaced.

The local daemon serializes this operation against timeline changes and
reclamation. A distributed vendor must enforce the same checks at the
metadata authority, protect the original history through publication and
reject stale owners. A daemon can advertise `PS_FRONTEND_CAP_REUSE_BASE`
only when its vendor provides those guarantees. Explicit `--from-base`
requests copy each child's WAL suffix over existing local IPC.

[Managed history](MATERIALIZATION.md#managed-snapshot-history) also requires
`PS_FRONTEND_CAP_SHARED_WAL`. The POSIX daemon persists a checksummed V3
timeline event with a retained WAL floor and an exclusive WAL end. The
page fork LSN and admission sequence remain fixed. A child can replay a
later parent commit without seeing the parent's later page versions.
The controller publishes a usable receipt only after the daemon confirms
the immutable interval. A lost reply permits an exact retry.

A distributed vendor advertising this capability must verify continuous
coverage, fence the parent and child incarnations, and durably protect the
interval against concurrent reclamation before acknowledging it. Bound
parent reads at the recorded end, verify any overlap on child archive, and
keep each dependency through deletion until the timeline reaches DELETED.
The authority must restore these bounds and dependencies before serving
reads or starting GC after failover. Scheduling and selecting a snapshot
do not require a separate forkpg transport.

[Rolling retention](MATERIALIZATION.md#rolling-retention-for-point-in-time-recovery)
requires `PS_FRONTEND_CAP_RETIRE_HISTORY`. The controller selects expired
snapshots, preserves the predecessor covering the window boundary and
records unfinished clones in their source receipts. The POSIX vendor
checks the exact parent and child incarnations, sealed fork, absence of
private writes, descendants and retention owners while holding the lifecycle
and admission locks. The controller waits for durable deletion before
recycling the timeline ID with a higher incarnation.

A distributed implementation must serialize source references and
retirement at the metadata authority across controllers. Fence stale
owners through deletion and slot reuse, preserve independent sibling
dependencies, and resolve lost replies by incarnation. A local file lock
only coordinates controllers sharing that lock. A vendor lacking these
guarantees must leave the capability clear. The client never falls back
to an unrestricted branch delete.

[Time-based branching](MATERIALIZATION.md#branch-at-a-timestamp) uses the
same local IPC operations for WAL reads and branch creation. PostgreSQL
decodes transaction timestamps in WAL order. The controller saves the
requested UTC time and resolved record end. Both preflight and creation
must validate the original live snapshot and its finite admission sequence
before relying on its preserved page versions after compaction.

The optional `PS_FRONTEND_CAP_WAL_TIME_INDEX` lets the PostgreSQL decoder
publish verified prefixes with `WAL_TIME_ADD` and request a resume point
with `WAL_TIME_LOOKUP`. These operations also work with a memory-only owner.
The key includes the system identifier, parent timeline and incarnation,
switch record start and physical fork. Each point covers a continuous
prefix that passed the online branch record checks. Its time bound is the
running maximum of local transaction end times in WAL order. Both time
and LSN bounds are inclusive. The index grants no access to reclaimed WAL.

`PS_FRONTEND_CAP_WAL_TIME_ARCHIVE` adds three operations for owners that
also support incremental indexing and checkpoint recovery.

| Request | Owner responsibility |
|---|---|
| `WAL_TIME_TRACK` | Register the verified physical fork and switch. A retry of an older snapshot cannot rewind the active fork. |
| `WAL_TIME_SOURCE` | Return the active switch only for the matching system and live incarnation with a newer completed segment to index. |
| `WAL_TIME_FLUSH` | Checkpoint the matching active index. Ignore stale publications for a different snapshot. |

Online snapshot preparation registers the switch. A dedicated PostgreSQL
worker polls the owner for completed segments and checkpoints progress.
The archive callback only ships WAL. The worker can restart or catch up
without requiring an additional archive event. Its read rate is controlled
by the writer and applies independently of the optional page index worker.
The POSIX owner publishes a checksummed file by atomic replacement.
On restart it validates the surviving WAL prefix before serving a hit.

`PS_FRONTEND_CAP_WAL_TIME_STATUS` adds `WAL_TIME_STATUS`. The current
owner must return a consistent snapshot of the shipped end, active fork,
verified end and saved end for one parent incarnation. A missing or
reclaimed snapshot exposes only the shipped end. PostgreSQL rounds it
down to a completed segment before computing lag. The worker retries a
pending checkpoint even when WAL shipment is idle. Owners with only the
archive capability can continue to serve `WAL_TIME_SOURCE`; SQL reports
`supported = false` for status in that configuration. The controller
requires no changes.

A distributed owner advertising this capability must accept summaries
only from a trusted decoder of its immutable WAL. Fence publication and
lookup against the live parent incarnation, coverage and retained range.
On ownership change the new owner can start cold. Before reusing a
checkpoint it must validate the source generation and durable WAL coverage
against the current authority. A proxy that cannot establish these
guarantees leaves the capability off and forwards WAL
reads for sequential verification. The local POSIX path is the only
implementation currently advertising the capability.

For a distributed vendor, the snapshot time must bound the cut on the
writer's clock. Archive upload timestamps or a proxy's local clock cannot
establish that bound. Read a continuous, durable prefix of the same parent
incarnation. If the archive lacks the stopping transaction, the writer can
produce a later commit and wait for the owner to acknowledge coverage.
The owner must retain the selected snapshot until the exact child interval
is protected, including through failover and lost replies.

## Review checklist for a new feature

- What does forkpg request over local IPC, and what does success mean?
- Which state is authoritative, which is disposable, and which failures
  must an acknowledged operation survive?
- How do local and distributed vendors meet the same preconditions? Which
  unsupported configurations must the daemon reject?
- What happens if an owner changes, a reply is lost after publication, or
  the caller retries while recovery or GC runs?
- Can the same assertions run against the local implementation and a
  fault-injecting vendor? Include a stale-owner case and a lost-reply case
  for mutations. Verify that local execution adds no network dependency.

Run the same behavioral tests against real distributed services as they
become available. Fault injection can exercise the core's decisions early.
Quorum durability and host-loss recovery require independent failure domains.
