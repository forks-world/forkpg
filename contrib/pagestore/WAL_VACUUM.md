# WAL vacuum

The POSIX daemon supports an explicit online WAL vacuum pass through
`pagestore_vacuum`. The client and daemon must use the same shared-memory
protocol version (59). The command requires access to the daemon's private
shared-memory object.

```sh
pagestore_vacuum --shm /my-pagestore --wait-seconds 60
pagestore_vacuum --shm /my-pagestore --status
pagestore_inspect --shm /my-pagestore control-retirement 0
```

A request asks the daemon's sole maintenance thread to attempt one finite
WAL/control-retirement pass. It cancels the existing scheduling backoff for
that attempt, while preserving the 20 ms admission-drain rate limit.
Concurrent requests can share a pass. A ticket is complete once
its pass has been attempted, including when a dependency prevents reclamation.
The command returns zero for a completed attempt and one for an unavailable
daemon, poisoned manifest, or wait timeout. A timed-out client leaves its
request queued. Use `--status` to observe subsequent completion.

The wait timeout bounds the client's wait. Lock acquisition, durable publication
and filesystem operations in the daemon retain their existing behavior and
can outlive that wait. Stopping the client does not cancel durable reclamation.

## Safety and ordering

Automatic and explicit passes call the same WAL reclaim and control-retirement
functions. A pass rechecks durable WAL-index progress, raw index dependencies,
retention pins, live branch ancestry, control-image redo requirements, timeline
incarnation and mutation epochs. It publishes the durable reclaim frontier
before unlinking complete segments and retains existing directory-sync retry
and restart recovery. Metadata poisoning refuses the pass.

When WAL cannot advance, the pass attempts the queued blocking control group.
The control planner still proves which image/note pairs and artifact groups are
obsolete. An old LSN alone cannot authorize their deletion. Explicit requests
cannot override a pin, branch or an incomplete proof.

## Automatic execution

The daemon runs the same pass during normal background maintenance, before
ordinary layer compaction and tier cleanup. No SQL connection or table VACUUM is
needed. Eligible work consists of a complete retained WAL segment or a pending
physical-prefix cleanup. Durable progress and changes to retention, branches or
index proofs invalidate the normal no-progress backoff. Unchanged failures
retry after the existing one-second delay, with the existing minimum spacing
for proof-driven wakeups. Blocking control groups enter the control-retirement
queue and are retried under the existing conflict and fence checks.

A successful prefix reclaim yields to the next maintenance turn. A blocked WAL
pass gives control retirement a turn, then allows other maintenance classes to
advance its prerequisites. An explicit request is serviced between maintenance
turns, including when another maintenance class would otherwise be selected
first.

## Observations

Status fields are independently sampled process-lifetime counters. A daemon
restart resets them and invalidates outstanding tickets.

| Field | Meaning |
| --- | --- |
| `ticket` | Ticket submitted by this invocation, or zero for status |
| `requested`, `completed` | Latest submitted ticket and latest attempted ticket |
| `passes`, `manual_passes` | All vacuum passes and explicit passes |
| `prefix_reclaims` | Successful logical WAL-prefix reclaim operations |
| `frontier_advance_bytes` | Sum of logical WAL-prefix advances from successful operations |
| `control_turns` | Control-retirement turns reporting work or deferral |
| `no_progress_passes` | Passes where neither operation reported work |
| `last_result` | Latest explicit pass, zero for attempted and one for unavailable |
| `control_blockers` | Best-effort sampled control blocker reasons by WAL timeline |

`frontier_advance_bytes` measures LSN distance. Filesystem allocated bytes and
partial failed unlink progress require storage measurements. An empty blocker
list does not establish that all remaining WAL is reclaimable. Other constraints,
including durable progress and raw index dependencies, can prevent deletion.
A `deferred` control blocker records an unfinished eligibility/proof attempt.
The command supplies a way to request and observe that attempt.

The current endurance run uses an earlier protocol. Testing this command against
that run requires a coordinated binary upgrade with every attached compute
stopped first.
