# Cloud RPC interface, object-storage data model, and multi-engine plan

This document defines the architectural plan for evolving `pagestore` from a
single-host PostgreSQL page store into a cloud-native, Neon-style disaggregated
storage and branching platform with two additional requirements:

1. **Remote synchronization, object-storage durability, and fast stateless
   instance spin-up** behind a network RPC boundary.
2. **Engine-agnostic reuse of the storage services, RPC protocol, object layout,
   and control plane** across both **PostgreSQL forks** (8 KiB pages + WAL) and
   **MySQL / InnoDB forks** (16 KiB pages + InnoDB redo / binlog).

It extends [the pagestored deployment model](PAGESTORED_DEPLOYMENT.md),
[the LSM object-storage plan](LSM_OBJECT_STORAGE_PLAN.md), and
[the ingest & materialization contract](MATERIALIZATION.md).  For the
consolidated R&D execution plan (4-repository topology, C++23 + `safecpp`
implementation strategy, GPLv2 isolation boundaries, and M0–M4 milestone/PR
breakdown), see [RD_PLAN.md](RD_PLAN.md).  It is a design
and phased-delivery plan, not a statement of currently implemented features
(see [MVP_STATUS.md](MVP_STATUS.md) for what runs today).

---

## 1. Architectural boundary & design principles

Every compute node continues to talk to a local `pagestored` proxy over local
IPC, while all network transport, remote replication, object-storage I/O, and
cross-host coordination live behind `pagestored`.

```text
+-------------------------------------------------------------------------+
| Shared Cloud Control Plane & CLI / API (engine-agnostic)                |
|   Tenants, Timelines/Branches, PITR, Backup Policy, Compute Scheduling  |
+-------------------+---------------------------------+-------------------+
                    | Engine Driver plugin contract   |
        +-----------v-----------+         +-----------v-----------+
        | PG Driver             |         | MySQL Driver          |
        | (control/SLRU/relmap) |         | (InnoDB/binlog/GTID)  |
        +-----------+-----------+         +-----------+-----------+
                    |                                 |
+-------------------v---------------------------------v-------------------+
| Compute Host (stateless compute + local NVMe LFC cache)                 |
|   forkpg (smgr + WAL)              |  forkmysql (InnoDB fil0fil + redo) |
|         \                          |           /                        |
|          +-----> local pagestored proxy <-----+                         |
|                  (multiplexed local IPC + LFC)                          |
+------------------------------------+------------------------------------+
                                     | Remote Storage RPC (mTLS / framed)
+------------------------------------v------------------------------------+
| Engine-Agnostic Cloud Storage Services (100% shared: PG + MySQL)        |
|  1. LogService      : synchronous streaming WAL/Redo + PITR time index  |
|  2. PageService     : multi-version LSM page store + CoW timeline tree  |
|  3. BlobService     : versioned atomic opaque metadata/bootstrap blobs  |
|  4. TimelineService : leases/fencing, O(1) branches, retention, boot    |
+------------------------------------+------------------------------------+
                                     |
+------------------------------------v------------------------------------+
| Object Storage (S3 / OSS / GCS) — Authoritative Durable Source of Truth |
|   Immutable image/delta layers, log segments, CAS blobs, atomic index   |
+-------------------------------------------------------------------------+
```

### Key principles

1. **Zero engine semantics in the storage core.** The remote storage services
   and object-storage formats must not embed PostgreSQL-specific enums
   (`PS_KLASS_SLRU_*`, `PS_KLASS_CONTROL`, `PS_OP_READV_FSM`,
   `PS_OP_ARCHIVE_PROGRESS_*`) or MySQL-specific structures (InnoDB data
   dictionary, undo headers, binlog event formats). Engine-specific control
   state is stored as versioned opaque blobs via `BlobService`.
2. **Object storage is the durable authority; local disk is disposable cache.**
   Every byte needed to reconstruct a timeline on a brand-new host — immutable
   layers, sealed log segments, bootstrap/control blobs, space-size history,
   and timeline ancestry — is published durably to object storage behind an
   atomic versioned index.
3. **Preserve `pagestore`'s proven snapshot invariants.** Same-LSN and
   WAL-less page rewrites (e.g., PG FSM/VM/hint updates or page-ingest flushes)
   remain totally ordered by a dual version coordinate `(lsn, seq)`.
4. **Fencing lives at the storage authority, not in host-local `flock`.** Every
   mutating RPC carries a server-issued `FenceToken`; stale writers from a
   partitioned or replaced compute are rejected at persistence boundaries.
5. **Follow ScyllaDB-style lean specialization.** Keep the storage core narrow
   (versioned pages, append-only logs, versioned blobs, timeline tree,
   compaction, retention GC) rather than importing general-purpose KV breadth.

---

## 2. Unified data and addressing model

### 2.1 Multi-tenant identities

Replace the current single-store numeric limits (`MAX_TIMELINES = 1024`,
manual timeline IDs and incarnation reuse) with opaque globally unique IDs:

- **`tenant_id`**: 128-bit UUID (isolation, billing/quota, object-store prefix).
- **`timeline_id`**: 128-bit UUID (globally unique branch identity; eliminates
  incarnation-reuse hazards while retaining monotonic `generation` for metadata
  CAS).

Each tenant/timeline records an immutable `EngineProfile` at creation time:

```protobuf
enum EngineType {
  ENGINE_UNSPECIFIED = 0;
  ENGINE_POSTGRES    = 1;
  ENGINE_MYSQL       = 2;
}

enum IngestMode {
  INGEST_UNSPECIFIED = 0;
  INGEST_PAGE        = 1; // Compute ships dirty pages + sync redo log
  INGEST_LOG         = 2; // Compute ships redo log only; materializer builds pages
}

message EngineProfile {
  EngineType engine       = 1;
  uint32     engine_major = 2; // e.g. 18, 19 for PG; 804 for MySQL 8.4
  uint32     page_size    = 3; // Power of 2 in [4096, 65536]; PG=8192, InnoDB=16384
  IngestMode ingest_mode  = 4;
}
```

### 2.2 Fixed 16-byte `SpaceKey`

All relation/tablespace page data is addressed by `(timeline_id, space_key,
page_no)` where `space_key` is an opaque, lexicographically ordered 16-byte
identifier:

```text
Byte offset:   0         1..15
              +---------+---------------------------------------+
              | kind(1B)| engine_space_id (15 bytes, big-endian)|
              +---------+---------------------------------------+
```

| Engine | `kind` | Bytes `1..15` encoding (big-endian) | Notes |
|---|---|---|---|
| **PostgreSQL** | `0x01` | `spc_oid(4B) \|\| db_oid(4B) \|\| rel_filenode(4B) \|\| fork_num(1B) \|\| 0x0000(2B)` | Preserves relation/fork locality for LSM range scans |
| **MySQL / InnoDB** | `0x01` | `space_id(4B) \|\| sub_flags(1B) \|\| 0x00...(10B)` | Covers `ibdata1` (`space_id=0`), `mysql.ibd`, `undo_*`, and all user `.ibd` tablespaces uniformly |

Non-page control and bootstrap state does **not** overload `SpaceKey`; it lives
in `BlobService` (§3.4).

### 2.3 Dual version coordinate `(lsn, seq)` and finite branch cuts

Every page write, space-size mutation, and blob commit is stamped with
`(lsn: uint64, seq: uint64)`:

- `lsn` is the engine's monotonic log position (PG WAL `XLogRecPtr` or InnoDB
  `lsn_t`).
- `seq` is a per-timeline (for unsharded `BlobService`, §3.4) or per-shard
  (for `PageService` when `shard_count > 1`, §6.1) strictly monotonic admission
  sequence assigned by the storage owner.
- A WAL-less or non-logged page rewrite passes `page_lsn = 0` plus a causal
  `floor_lsn`; the owner stamps it at `(max(floor_lsn, current_lsn), ++seq)`
  once per unique request (after deduplication, §3.2).

A pure lexicographic cutoff `(v.lsn, v.seq) <= (fork_lsn, fork_seq)` is **not**
safe: a delayed post-fork rewrite at an already-occupied position below
`fork_lsn` — e.g. `(900, 101)` against `(1000, 100)` — would satisfy the tuple
inequality and mutate an existing child snapshot.  Instead, this plan preserves
the exact three-part `ViewCap { lsn: L, seq: S, strict_seq: X }` admissibility
and composition model from [`BRANCH_SNAPSHOT_SEQ_CAP.md`](BRANCH_SNAPSHOT_SEQ_CAP.md):

- **Branch edge** carries `(L_e = fork_lsn, S_e = fork_seq, X = ∞)` — recorded
  per shard `s` (`shard_fork_seqs[s]`, single-shard tenants use shard `0`) for
  `PageService` (§6.1) and at timeline level (`blob_fork_seq`, §3.5) for
  unsharded `BlobService` (§3.4).
- **Exact-position reader / retention pin** carries `(R, S_r, X = S_r)` — per
  shard (`(R, S_{r,s}, X_{r,s})`, single-shard tenants use shard `0`, §6.1) for
  `PageService` and per timeline `(R, blob_read_seq, blob_strict_seq)` for
  unsharded `BlobService` (§3.4, §3.5).
- **Composition across ancestor edge `(L_e, S_e)`**:
  ```text
  L' = min(L, L_e)
  S' = min(S, S_e)
  X' = (L_e < L) ? ∞ : X
  ```
- **Admissibility at timeline level `k`** (with level branch LSN `B_k`, `-∞`
  for the root, and `s_min_k(p)` the minimum admission sequence among versions
  at position `p` on level `k`):
  ```text
  admissible(v) ⟺ v.lsn <= L
                ∧ (v.lsn < L ∨ v.seq <= X)
                ∧ (v.seq <= S ∨ (v.lsn > B_k ∧ v.seq == s_min_k(v.lsn)))
  ```
  Reads select the admissible version with the greatest `(lsn, seq)`.  This
  hides post-fork same-position rewrites at *every* position `p <= L`
  (including `p < L`) while keeping honest late first admissions
  (`v.lsn > B_k ∧ v.seq == s_min_k(v.lsn)`) visible, and carries the invariant
  identically across PostgreSQL and MySQL/InnoDB.

### 2.4 Cross-host fencing

```protobuf
message FenceToken {
  uint64 writer_epoch = 1; // Monotonic per timeline; incremented on every lease grant
  uint64 lease_id     = 2; // Unique lease handle
}
```

Every mutating RPC (`PutPages`, `ApplySpaceOps`, `StreamAppend`, `PutBlobs`)
carries `FenceToken`. Both `LogService` and `PageService` reject requests whose
`writer_epoch` is strictly less than the timeline's persisted fence epoch with
`FAILED_PRECONDITION (STALE_WRITER)`.

---

## 3. Engine-agnostic RPC interface specification

### 3.1 Transport, multi-engine co-tenancy, and concurrency requirements

- **Local boundary (compute ↔ `pagestored`)**: Replace the fixed
  `PS_MAX_CHANNELS = 128` one-channel-per-backend SHM model with a multiplexed
  local IPC transport (UDS or per-connection framed ring pool) that supports
  both PostgreSQL's multi-process backends and MySQL/InnoDB's single-process
  multi-threaded I/O pool without PG-specific SHM fd handoffs in the shared
  protocol.
- **Concurrent multi-engine hosting in one `pagestored` process**: Remove the
  daemon-global `--page-size` / `PsShmHeader.page_size` assumption.  Each
  attached `(tenant_id, timeline_id)` session negotiates and validates its
  `page_size` against `EngineProfile.page_size` (e.g., 8 KiB for PostgreSQL,
  16 KiB for MySQL/InnoDB).  Local memory and NVMe LFC materialized-page
  caches key entries by the **resolved authoritative version coordinates**
  `(tenant_id, timeline_id, space_key, page_no, page_lsn, page_seq)` (matching
  `pagestore_pgcache.h`'s `(timeline, key, block, version_lsn, admission_seq)`
  and `PageReadResult` in §3.2, rather than the requested `ViewCap` or bare
  `(tenant_id, timeline_id, space_key, page_no)`), using variable-size blocks
  or per-timeline cache pools so PG and MySQL instances can share a single
  `pagestored` daemon concurrently without page-size conflicts or cross-tenant
  leakage.  Keying by resolved `(page_lsn, page_seq)` lets one cached entry
  serve every read whose `ViewCap` resolves to that version while preventing
  aliasing across different historical `ViewCap` reads or same-LSN rewrites
  (e.g., hint-bit, FSM/VM, or WAL-less `page_lsn = 0` writes).
- **Remote boundary (`pagestored` ↔ cloud services)**: Multiplexed mTLS gRPC
  (HTTP/2) or length-prefixed framed TCP with request pipelining, per-tenant
  rate limiting, and end-to-end CRC32C payload checksums.
- **Idempotency**: Every mutating control and batch RPC (`PutPages`,
  `ApplySpaceOps`, `PutBlobs`, `CreateBranch`) carries a stable client
  `idempotency_key` (or `atomic_group_id`), while `StreamAppend` is naturally
  idempotent by contiguous `(start_lsn, end_lsn)` byte range and payload CRC.
  Within `(timeline_id, fence.writer_epoch)`, the storage owner deduplicates
  using **split-invariant** retry keys **before** assigning `(lsn, seq)` or
  applying mutations: `(idempotency_key, space_key, stripe_id)` per stripe
  (`stripe_id = page_no / stripe_size`, with payload digest covering that
  stripe's items and `floor_lsn`) for `PutPages`, unsharded `idempotency_key`
  (with payload digest covering `ops`) on every shard for `ApplySpaceOps`, and
  `atomic_group_id` / `idempotency_key` for `PutBlobs` / `CreateBranch`.
  `shard_map_gen` is validated separately (`FAILED_PRECONDITION
  (SHARD_MAP_STALE)`) and excluded from payload digests so a retry after an
  online `N -> 2N` split (§6.1) matches the persisted active-epoch ledger entry
  without allocating a new sequence or re-stamping WAL-less pages at a newer
  `current_lsn`.  Retrying an existing key with a mismatched payload digest fails
  closed with `INVALID_ARGUMENT`.

### 3.2 `PageService` — versioned page and space plane

```protobuf
service PageService {
  // Batch read of pages under per-shard ViewCap (read_lsn, shard_read_seqs[s], shard_strict_seqs[s]).
  // read_lsn=0 means latest; traverses ancestor edges with exact cap composition (§2.3).
  rpc GetPages(GetPagesRequest) returns (GetPagesResponse);

  // Batch write of pages (PAGE_INGEST writers or LOG_INGEST materializers).
  // Returns the highest admitted (lsn, seq) pair.
  rpc PutPages(PutPagesRequest) returns (PutPagesResponse);

  // Ordered space lifecycle mutations (replaces PG-specific forkmeta ops).
  rpc ApplySpaceOps(ApplySpaceOpsRequest) returns (ApplySpaceOpsResponse);

  // As-of existence, block count, and optional newest block-death LSN for redo.
  rpc GetSpaceSize(GetSpaceSizeRequest) returns (GetSpaceSizeResponse);
}

message PageReadKey {
  bytes  space_key = 1; // 16 bytes
  uint32 page_no   = 2;
}

message GetPagesRequest {
  string tenant_id                      = 1;
  string timeline_id                    = 2;
  uint64 read_lsn                       = 3; // L; 0 = latest (∞)
  // Per-shard caps (shard 0 for single-shard). An empty map means unbounded (∞) for all shards.
  // If non-empty, omitting any queried target shard fails closed with INVALID_ARGUMENT; explicit 0 = unbounded (∞) for that shard.
  map<uint32, uint64> shard_read_seqs   = 4; // S_s per shard
  map<uint32, uint64> shard_strict_seqs = 5; // X_s per shard at read_lsn
  repeated PageReadKey keys             = 6;
  uint64 shard_map_gen                  = 7; // active ShardMap.generation; stale gen fails closed with SHARD_MAP_STALE
}

message PageReadResult {
  enum Status {
    FOUND       = 0; // payload populated
    ZERO_PAGE   = 1; // exists logically within space size, all zeros (sparse)
    NOT_FOUND   = 2; // space dropped or page_no >= space size at read view
    PRUNED      = 3; // requested view is below timeline's gc_cutoff_lsn
  }
  Status status   = 1;
  uint64 page_lsn = 2;
  uint64 page_seq = 3;
  bytes  payload  = 4; // empty unless FOUND; length == page_size
  uint32 crc32c   = 5;
}

message GetPagesResponse {
  repeated PageReadResult results = 1;
}

message PageWriteItem {
  bytes  space_key = 1; // 16 bytes
  uint32 page_no   = 2;
  uint64 page_lsn  = 3; // 0 for WAL-less/non-logged writes
  bytes  payload   = 4; // length == EngineProfile.page_size
  uint32 crc32c    = 5;
}

message PutPagesRequest {
  string     tenant_id       = 1;
  string     timeline_id     = 2;
  FenceToken fence           = 3;
  string     idempotency_key = 4; // stable per logical batch within (timeline_id, writer_epoch); deduplicated per (idempotency_key, space_key, stripe_id)
  uint64     floor_lsn       = 5; // lower bound for page_lsn=0 items
  repeated PageWriteItem pages = 6;
  uint64     shard_map_gen   = 7; // active ShardMap.generation; mismatch fails closed with SHARD_MAP_STALE
}

message PutPagesResponse {
  uint64 admitted_lsn = 1;
  uint64 admitted_seq = 2;
}

enum SpaceOpKind {
  SPACE_CREATE      = 1;
  SPACE_EXTEND      = 2;
  SPACE_ZERO_EXTEND = 3;
  SPACE_TRUNCATE    = 4;
  SPACE_DROP        = 5;
}

message SpaceOp {
  SpaceOpKind kind      = 1;
  bytes       space_key = 2;
  uint32      nblocks   = 3;
  uint64      op_lsn    = 4;
}

message ApplySpaceOpsRequest {
  string     tenant_id       = 1;
  string     timeline_id     = 2;
  FenceToken fence           = 3;
  string     idempotency_key = 4; // stable per logical batch within (timeline_id, writer_epoch); deduplicated per unsharded idempotency_key on each shard
  repeated SpaceOp ops       = 5;
  uint64     shard_map_gen   = 6; // active ShardMap.generation; mismatch fails closed with SHARD_MAP_STALE
}

message ApplySpaceOpsResponse {
  uint64 admitted_lsn = 1;
  uint64 admitted_seq = 2;
}

message GetSpaceSizeRequest {
  string tenant_id                      = 1;
  string timeline_id                    = 2;
  bytes  space_key                      = 3;
  uint64 read_lsn                       = 4; // L; 0 = latest (∞)
  // Per-shard caps (shard 0 for single-shard). Empty map = unbounded (∞); non-empty map missing queried target shard fails closed with INVALID_ARGUMENT (explicit 0 = unbounded).
  map<uint32, uint64> shard_read_seqs   = 5; // S_s per shard
  map<uint32, uint64> shard_strict_seqs = 6; // X_s per shard at read_lsn
  optional uint32 check_block_death_no  = 7; // optional: newest truncate/drop <= view (routed to block's stripe shard)
  uint64 shard_map_gen                  = 8; // active ShardMap.generation; stale gen fails closed with SHARD_MAP_STALE
}

message GetSpaceSizeResponse {
  bool   exists          = 1;
  uint32 nblocks         = 2;
  uint64 block_death_lsn = 3; // 0 if block was never invalidated at/below view
  uint64 block_death_seq = 4;
}
```

### 3.3 `LogService` — synchronous log stream, ancestry read, and PITR time index

`LogService` plays the Neon Safekeeper role for both PostgreSQL WAL and MySQL
InnoDB Redo (plus optional MySQL Binlog for logical replication / GTID PITR):

```protobuf
enum LogKind {
  LOG_UNSPECIFIED = 0;
  LOG_REDO        = 1; // PG WAL or InnoDB redo log
  LOG_BINLOG      = 2; // Optional MySQL binary log stream
}

service LogService {
  // Bidirectional stream for low-latency durable log replication including
  // the currently open segment. Server acks only after quorum durability.
  rpc StreamAppend(stream LogAppendChunk) returns (stream LogAppendAck);

  // Stream log bytes across [start_lsn, end_lsn). Automatically traverses
  // parent timelines up to each branch's fork boundary.
  rpc ReadLog(ReadLogRequest) returns (stream LogDataChunk);

  // Inspect durability, object-tier archival, materialization, and GC floors.
  rpc GetLogHorizon(GetLogHorizonRequest) returns (LogHorizonResponse);

  // Engine-agnostic PITR time index: decoders publish monotonic checkpoints
  // mapping verified LSN boundaries to running max UTC commit timestamp.
  rpc PublishTimeIndex(PublishTimeIndexRequest) returns (Empty);
  rpc ResolveTimeToLsn(ResolveTimeToLsnRequest) returns (ResolveTimeToLsnResponse);
}

message LogAppendChunk {
  string     tenant_id   = 1;
  string     timeline_id = 2;
  LogKind    kind        = 3;
  FenceToken fence       = 4;
  uint64     start_lsn   = 5;
  uint64     end_lsn     = 6;
  bytes      payload     = 7;
  uint32     crc32c      = 8;
  bool       sync_flush  = 9; // true on commit flush boundary
}

message LogAppendAck {
  uint64 durable_lsn  = 1; // quorum-durable contiguous prefix end
  uint64 writer_epoch = 2;
}

message TimeIndexPoint {
  uint64 lsn               = 1; // verified record/transaction boundary end
  int64  max_commit_ts_us  = 2; // running max UTC micros since base
  uint64 anchor_start_lsn  = 3; // record start for decoder resume verification
}
```

**Why `PublishTimeIndex` / `ResolveTimeToLsn` stays engine-agnostic:**
`LogService` never parses WAL or binlog bytes. Each engine runs its own
lightweight decoder (PG decoding `xl_xact_commit/abort.xact_time`; MySQL
decoding binlog `Query/Xid/Gtid` timestamps or InnoDB commit timestamps) and
publishes verified `(lsn, max_commit_ts_us)` checkpoints. On a `--at-time`
branch request, `ResolveTimeToLsn` returns the nearest resume anchor within
retention, and the engine driver finishes the short tail scan.

### 3.4 `BlobService` — versioned atomic metadata/bootstrap plane

`BlobService` replaces every engine-specific control class in `pagestore`.
`BlobService` is **unsharded**: it maintains a single timeline-level `seq`
space unaffected by `PageService` shard splits (§6.1), so `GetBlob` and
`ListBlobs` use scalar `(read_lsn, read_seq, read_strict_seq)`.  Accordingly,
branch edges carry an independent `blob_fork_seq` alongside `shard_fork_seqs`
and exact-position retention pins carry `(blob_read_seq, blob_strict_seq)`
alongside `PageService` per-shard caps (§3.5), preserving exact
bootstrap/control blob versions across ancestry traversal and GC/compaction
independently of `PageService` shard sequences (and unchanged across `N -> 2N`
page-shard splits):

```protobuf
service BlobService {
  // Atomically publish one or more named blobs at (lsn, assigned_seq).
  // All blobs in one request share atomic_group_id and become visible together.
  rpc PutBlobs(PutBlobsRequest) returns (PutBlobsResponse);

  // Read newest admissible version of a blob under ViewCap (read_lsn, read_seq, read_strict_seq).
  rpc GetBlob(GetBlobRequest) returns (GetBlobResponse);

  // List blobs under a namespace/prefix visible under ViewCap (read_lsn, read_seq, read_strict_seq).
  rpc ListBlobs(ListBlobsRequest) returns (ListBlobsResponse);
}

message BlobWriteItem {
  string namespace = 1; // e.g. "pg/control", "pg/slru", "mysql/innodb", "mysql/gtid"
  string key       = 2; // e.g. "pg_control", "clog/0000", "checkpoint_meta"
  bytes  payload   = 3; // empty + tombstone=true marks logical deletion at lsn
  bool   tombstone = 4;
  uint32 crc32c    = 5;
}

message PutBlobsRequest {
  string     tenant_id       = 1;
  string     timeline_id     = 2;
  FenceToken fence           = 3;
  uint64     lsn             = 4;
  string     atomic_group_id = 5; // idempotency & all-or-nothing publication key
  repeated BlobWriteItem items = 6;
}
```

### 3.5 `TimelineService` — leases, branching, retention, and bootstrap

```protobuf
service TimelineService {
  // Exclusive cross-host write ownership for one timeline.
  rpc AcquireWriterLease(AcquireLeaseRequest) returns (FenceToken);
  rpc RenewWriterLease(RenewLeaseRequest) returns (Empty);
  // Voluntary release after graceful drain (never decrements or reuses writer_epoch).
  rpc ReleaseWriterLease(ReleaseLeaseRequest) returns (Empty);

  // O(1) metadata-only CoW branch creation. Supports arbitrary nesting
  // (branch-of-branch) because every timeline uses the same Page/Log/Blob planes.
  rpc CreateBranch(CreateBranchRequest) returns (TimelineInfo);
  rpc DeleteBranch(DeleteBranchRequest) returns (Empty);
  rpc GetTimeline(GetTimelineRequest) returns (TimelineInfo);
  rpc ListTimelines(ListTimelinesRequest) returns (ListTimelinesResponse);

  // Durable retention horizons (reader pins, PITR windows, backup holds).
  rpc SetRetentionPin(RetentionPinRequest) returns (Empty);
  rpc DropRetentionPin(RetentionPinDropRequest) returns (Empty);

  // One-shot bundle for fast stateless compute boot on any host.
  rpc GetBootstrapBundle(BootstrapRequest) returns (BootstrapBundle);
}

message ShardMap {
  uint32 shard_count = 1; // 1 for single-shard tenants; power of 2 when split
  uint32 stripe_size = 2; // contiguous pages per stripe (e.g. 128 pages = 1-2 MiB)
  repeated string shard_endpoints = 3;
  uint64 generation  = 4; // monotonic shard-map generation; incremented on every online split
}

message CreateBranchRequest {
  string tenant_id          = 1;
  string parent_timeline_id = 2;
  uint64 fork_lsn           = 3; // 0 = current consistent tip
  map<uint32, uint64> shard_fork_seqs = 4; // empty = sample finite page seq per shard atomically
  string idempotency_key    = 5;
  map<string, string> labels = 6; // branch name, creator, metadata
  uint64 blob_fork_seq      = 7; // 0 = sample finite blob seq at fork_lsn atomically (§3.4)
}

message RetentionPinRequest {
  string tenant_id                      = 1;
  string timeline_id                    = 2;
  string pin_id                         = 3;
  uint64 read_lsn                       = 4; // R; exact-position / floor view LSN
  // Per-shard PageService caps (shard 0 for single-shard). Empty map = unbounded (∞); non-empty map missing any active shard s in [0, shard_count) fails closed with INVALID_ARGUMENT (explicit 0 = unbounded).
  map<uint32, uint64> shard_read_seqs   = 5; // S_{r,s} per shard
  map<uint32, uint64> shard_strict_seqs = 6; // X_{r,s} per shard (X_{r,s} = S_{r,s} for exact-position pins)
  uint64 shard_map_gen                  = 7; // active ShardMap.generation; stale gen fails closed with SHARD_MAP_STALE
  uint64 blob_read_seq                  = 8; // timeline-level BlobService cap (§3.4); 0 = unbounded (∞)
  uint64 blob_strict_seq                = 9; // timeline-level BlobService endpoint cap at read_lsn; 0 = unbounded (∞)
}

message BootstrapBundle {
  TimelineInfo        timeline        = 1;
  ShardMap            shard_map       = 2;
  map<uint32, uint64> shard_index_gen = 3; // per-shard authoritative S3 index generation
  uint64              recovery_lsn    = 4;
  repeated BlobRecord bootstrap_blobs = 5; // control/relmap/SLRU or InnoDB/GTID state
}
```

### 3.6 Error and retry contract

| gRPC / RPC Status | Meaning | Caller behavior |
|---|---|---|
| `OK` | Operation durably committed under the advertised durability policy | Advance local watermark |
| `FAILED_PRECONDITION (STALE_WRITER)` | `FenceToken.writer_epoch` superseded by a newer owner | Abort write path / step down immediately; never retry with old token |
| `FAILED_PRECONDITION (SHARD_MAP_STALE)` | `shard_map_gen` on `PutPagesRequest`, `ApplySpaceOpsRequest`, `GetPagesRequest`, `GetSpaceSizeRequest`, or `RetentionPinRequest` is older than the active `ShardMap.generation` (including requests hitting a retired parent shard after `ShardMap` CAS) | Refresh `ShardMap` from `TimelineService`, re-partition keys/ops and remap per-shard `(S_s, X_s)` caps (`c` inherits `c % old_shard_count`, or re-read remapped pins from `TimelineService`), and safely retry (preserving original `idempotency_key` for writes) |
| `FAILED_PRECONDITION (PRUNED)` | Requested `ViewCap` (`read_lsn`) is below `gc_cutoff_lsn` | Fail closed; do not fall back to newer bytes |
| `FAILED_PRECONDITION (HAS_DESCENDANTS \| PINNED)` | `DeleteBranch` blocked by live child or retention pin | Surface to control plane / operator |
| `UNAVAILABLE` / `DEADLINE_EXCEEDED` | Uncertain outcome (network drop, lost reply) or transient pre-CAS `SPLITTING` admission/control barrier (§6.1) | Back off briefly and retry with the same `idempotency_key` / `(lsn, offset)` / `FenceToken` (never assume failure implies unapplied state); if a retry returns `SHARD_MAP_STALE`, refresh `ShardMap` first |

---

## 4. Object-storage data model (S3 / OSS / GCS)

Object storage is the **authoritative durable tier**, not a sidecar copy of
host-local files.  A new host must be able to mount any timeline solely from
object storage (plus the current quorum tail in `LogService` if the timeline is
hot).

### 4.1 Object key layout

```text
s3://<bucket>/tenants/<tenant_id>/timelines/<timeline_id>/
  ├── index/
  │   └── shard_<shard_id:04x>/
  │       ├── index_<generation:016x>.json # Immutable per-shard timeline manifest (shard_0000 for single-shard)
  │       └── current.json                 # Optional pointer (authoritative CAS in Control DB or S3 conditional put)
  ├── layers/
  │   ├── img_<key_lo>_<key_hi>_<lsn_end:016x>_<layer_id>.layer
  │   └── dlt_<key_lo>_<key_hi>_<lsn_lo:016x>_<lsn_hi:016x>_<layer_id>.layer
  ├── logs/
  │   ├── redo/<start_lsn:016x>_<end_lsn:016x>.logseg
  │   └── binlog/<seq:012d>_<start_lsn:016x>.binseg
  ├── blobs/
  │   └── sha256/<h0..1>/<sha256>.blob     # Content-addressed deduplicated blobs
  └── meta/
      ├── spacemeta_<shard_id:04x>_<generation:016x>.snap # Compacted space size / truncation history
      └── timeidx_<generation:016x>.bin    # Checkpointed PITR time index
```

### 4.2 Immutable layer file format (Range-GET friendly)

Layers are sized at 64–256 MiB (configurable) to keep S3 request costs low while
enabling single-page cold reads via small HTTP `Range GET` requests:

```text
+-----------------------------------------------------------------------+
| LayerHeader (64B)                                                     |
|   magic("PSLY"), format_ver, kind(IMG|DLT), page_size, codec(ZSTD/LZ4)|
|   key_lo(16B), key_hi(16B), lsn_lo(8B), lsn_hi(8B)                    |
+-----------------------------------------------------------------------+
| Compressed Data Blocks (8–16 adjacent pages per block for range read) |
|   [Block 0 | CRC32C] [Block 1 | CRC32C] ... [Block N-1 | CRC32C]      |
+-----------------------------------------------------------------------+
| Sparse Key Index                                                      |
|   Sorted entries: (space_key, page_no, lsn, seq) -> (block_off, len)  |
+-----------------------------------------------------------------------+
| Bloom Filter (per (space_key, page_no) to skip negative layers)       |
+-----------------------------------------------------------------------+
| LayerFooter (64B)                                                     |
|   index_off, index_len, bloom_off, bloom_len, footer_crc32c, magic    |
+-----------------------------------------------------------------------+
```

- **Cold read latency**: On mount, `PageService` (or compute LFC) downloads
  only each layer's footer + sparse index + bloom filter (tens of KiB per
  layer). A cold `GetPages` resolves the covering layer in memory and issues a
  single S3 `Range GET` for one compressed block (typically 32–128 KiB), caching
  the decoded pages on local NVMe LFC.
- **No `LIST` on the read path**: Reads consult only the active `index`
  manifest, never object-store directory listings.

### 4.3 Atomic index publication (`index_<generation>.json`)

Every state transition that adds layers, compacts old layers, archives sealed
log segments, commits bootstrap blobs, or advances `gc_cutoff_lsn` follows one
strict ordering invariant:

1. **Upload all new immutable objects** (`layers/*`, `logs/*`, `blobs/*`,
   `meta/*`) and verify their ETags / checksums.
2. **Publish `index_<gen+1>.json`** using object-store conditional creation
   (`If-None-Match: *`) and atomically advance the timeline's authoritative
   `current_generation` in the Control Plane metadata store (fenced by
   `writer_epoch` / storage owner epoch).
3. **Never delete replaced remote objects inline.** Record retired object keys
   in a durable GC queue; execute `DeleteObjects` only after a grace window
   exceeding the maximum active reader/download lease.
4. **Orphan reconciliation**: A periodic background scrubber compares object
   prefixes older than the upload TTL against all live `index` generations and
   deletes unreferenced partial/abandoned uploads.

Schema summary of `index/shard_<shard_id:04x>/index_<generation:016x>.json`:

```json
{
  "schema": 1,
  "tenant_id": "0194b1e0-...",
  "timeline_id": "0194b1e1-...",
  "shard": {
    "shard_id": 0,
    "shard_count": 1,
    "stripe_size": 128
  },
  "generation": 42,
  "engine": {
    "type": "ENGINE_MYSQL",
    "engine_major": 804,
    "page_size": 16384,
    "ingest_mode": "INGEST_PAGE"
  },
  "ancestry": {
    "parent_timeline_id": "0194b1e0-0000-...",
    "fork_lsn": 104857600,
    "fork_seq": 918273,
    "blob_fork_seq": 412
  },
  "horizons": {
    "durable_lsn": 105120000,
    "materialized_lsn": 105120000,
    "gc_cutoff_lsn": 96000000
  },
  "spacemeta_ref": "meta/spacemeta_0000_000000000000002a.snap",
  "timeidx_ref": "meta/timeidx_000000000000002a.bin",
  "layers": [
    {
      "id": "L-0091",
      "kind": "IMG",
      "key_lo": "01000000000000000000000000000000",
      "key_hi": "01000000000000ff0000000000000000",
      "lsn_lo": 96000000,
      "lsn_hi": 105120000,
      "size_bytes": 134217728,
      "sha256": "..."
    }
  ],
  "blobs": [
    {
      "namespace": "mysql/innodb",
      "key": "checkpoint_meta",
      "lsn": 105120000,
      "seq": 920001,
      "group_id": "ckpt-105120000",
      "ref": "blobs/sha256/ab/abcdef...blob"
    }
  ],
  "log_segments": [
    {
      "kind": "LOG_REDO",
      "start_lsn": 104857600,
      "end_lsn": 105120000,
      "ref": "logs/redo/0000000006400000_0000000006440000.logseg"
    }
  ]
}
```

In `ancestry`, `fork_seq` records this shard's `PageService` fork sequence
(`shard_fork_seqs[shard_id]`), while `blob_fork_seq` (carried in timeline
ancestry metadata) records the independent timeline-level `BlobService` fork cap
(§3.4, §3.5).

### 4.4 Fast stateless compute spin-up flow

To eliminate the current multi-second `initdb` + full-WAL-copy boot bottleneck:

1. **Pre-warmed empty engine template**: Compute hosts maintain read-only empty
   filesystem skeletons per `(engine, engine_major)` (no `initdb` or
   `mysqld --initialize` on the hot branch-start path).
2. **Lease & bootstrap fetch (1–2 RPCs)**: Control plane calls
   `AcquireWriterLease` (for writable computes) and `GetBootstrapBundle`,
   writing only the small engine-specific bootstrap blobs (typically < 1 MiB)
   into an ephemeral scratch data directory cloned/linked from the template.
3. **Instant attach with lazy page loading**: The compute starts with local
   `pagestored` attached to the timeline's `(timeline_id, shard_map,
   shard_index_gen, FenceToken)`. Only the tiny recovery tail
   `(checkpoint_lsn, recovery_lsn]` is replayed from `LogService`; all data
   pages load on demand via `GetPages` through the local NVMe LFC cache.

---

## 5. Dual-engine adapter mapping (PostgreSQL & MySQL/InnoDB)

| Concern | PostgreSQL Fork Adapter | MySQL / InnoDB Fork Adapter | Shared Storage Layer |
|---|---|---|---|
| **Page I/O seam** | `smgr` switch (`C1` patch series) | InnoDB `fil0fil.cc` / `os0file.cc` virtual I/O hooks | `PageService` (`GetPages` / `PutPages` / `ApplySpaceOps`) |
| **Page size** | 8 KiB | 16 KiB (or tablespace-configured) | `EngineProfile.page_size` |
| **Doublewrite / FPI** | Standard PG `full_page_writes` (or off in `INGEST_PAGE` with atomic storage) | **InnoDB doublewrite buffer bypassed/disabled** (storage provides atomic page durability, halving write amplification) | Atomic layer/WAL persistence |
| **Consistent branch cut** | Publish `pg_control`, `relmap`, and proven `SLRU` snapshots via `BlobService`; stream WAL via `LogService` | **Structurally simpler**: InnoDB undo logs, `TRX_SYS`, and data dictionary (`mysql.ibd`) all live in tablespace pages. Publish `checkpoint_meta` + `auto.cnf` + `gtid_state` via `BlobService`; replay InnoDB redo tail on boot so InnoDB crash recovery establishes full ACID consistency | `BlobService` + `LogService` + `(fork_lsn, fork_seq)` |
| **Branch-of-branch (nested branching)** | Every child compute uses the exact same `PageService` + `LogService` + `BlobService` path as main — no "WAL-only parent vs direct-write child" split | Identical: any writable child branch can be forked immediately | Arbitrary timeline DAG depth |
| **PITR (`--at-time`)** | PG WAL decoder publishes `(lsn, max_xact_time)` | MySQL binlog / TRX timestamp decoder publishes `(lsn, max_commit_time)` | `LogService.PublishTimeIndex` / `ResolveTimeToLsn` |
| **DDL (`CREATE DATABASE`, tablespaces)** | Versioned `relmap` blobs + `ApplySpaceOps` | Data dictionary lives inside versioned `mysql.ibd` pages + `ApplySpaceOps` for `.ibd` files | Uniform versioned space + blob model |
| **2PC / XA** | Tracked via `pg_twophase` blobs in `BlobService` (removes `max_prepared_transactions = 0` limitation once wired) | InnoDB prepare state lives in undo pages + binlog coordinator blob | `BlobService` |

### 5.1 Out-of-process (pluggable) Redo Workers

In `INGEST_PAGE` mode (Phases 1–2), computes ship materialized pages directly,
so neither `pagestored` nor `PageService` executes any database redo logic.

In `INGEST_LOG` mode (Phase 3), materializing a page from a base image plus
ordered log deltas requires engine-specific redo logic.  To keep `pagestored`
and `PageService` **100% engine-agnostic**, redo is never linked into the
storage binaries.  Instead, redo runs in **out-of-process, versioned,
sandboxed Redo Workers** behind one narrow byte-level contract:

```text
pagestored / PageService (engine-agnostic; never parses WAL or InnoDB redo)
    │
    │  Input : (EngineProfile, target = (space_key, page_no),
    │           base = (base_page_bytes | absent/zero + base_end_lsn),
    │           ordered_log_records[(start_lsn, end_lsn, record_bytes)...])
    │  Output: (materialized_page_bytes, crc32c)  // length == EngineProfile.page_size
    ├──► pg18-walredo        (reuses PG 18 rm_redo via walredo helper)
    ├──► pg19-walredo        (reuses PG 19 rm_redo via walredo helper)
    └──► mysql84-innodb-redo (headless InnoDB redo applier, no SQL/net layer)
```

Why target `(space_key, page_no)` is required in the input: multi-block and
multi-relation log records (such as PostgreSQL `rm_redo`, matching
`walredo_client.h`'s `walredo_begin(rlocator, forknum, blkno)` alongside
`walredo_pushbase(..., base_end_lsn, page)` / `walredo_apply(..., start_lsn,
end_lsn, record, len)` and `MATERIALIZATION.md`) require the target block
identity because raw page bytes (or an absent/zero base seeded at
`base_end_lsn`) do not carry relation, fork, tablespace, or block identity.
`pagestored` and `PageService` remain **100% engine-agnostic**: storage forwards
the opaque 16-byte `space_key` (§2.2) and `page_no` without parsing PostgreSQL
`RelFileLocator`/`ForkNumber` or InnoDB `space_id`; only the engine-specific
redo worker decodes `(space_key, page_no)` into native identifiers and returns
verified `(materialized_page_bytes, crc32c)` matching `EngineProfile.page_size`.

This boundary provides four operational guarantees:

1. **Zero engine coupling**: `pagestored` and `PageService` build without
   PostgreSQL or MySQL headers/libraries and serve both engines from one binary.
2. **Concurrent multi-version support**: Upgrading or running PG 18, PG 19,
   MySQL 8.0, and MySQL 8.4 side by side only deploys the corresponding redo
   worker binaries; storage code does not change.
3. **Fault and security isolation**: Workers run with bounded memory and no
   network/filesystem authority (e.g., seccomp/cgroup sandbox); a malformed
   record or OOM crashes only the disposable worker, never `pagestored` or
   neighboring tenants.
4. **Deployment flexibility**: The same worker contract runs co-located beside
   `PageService` for low-latency local NVMe deployments or scales out in an
   elastic/serverless remote worker pool (matching `MATERIALIZATION.md`'s
   `PsMaterializer` abstraction).

### 5.2 Shared Control Plane — Engine Driver plugin interface

All management tools (branch creation, listing, PITR, deletion, backup policy,
compute lifecycle, connection proxy) are written once against a minimal
`EngineDriver` interface:

```text
EngineDriver {
  prepare_consistent_cut(compute, target_lsn?) -> (cut_lsn, bootstrap_blobs)
  materialize_boot_dir(template_dir, target_dir, bootstrap_bundle, proxy_endpoint)
  start_compute(target_dir) / stop_compute(target_dir) / health_check(target_dir)
  decode_time_index(log_stream, anchor) -> []TimeIndexPoint
  redact_or_rotate_identity(target_dir, branch_id)  // e.g. fresh MySQL server_uuid
}
```

---

## 6. Serverless Cloud DB & horizontal storage sharding

### 6.1 Data loading & horizontal storage sharding (Neon-style vs TiDB)

In this architecture, **neither compute nodes nor storage nodes are required to
hold an entire database on one machine**:

- **Compute nodes (PG / MySQL)** are stateless and cache only the active
  working set in their Buffer Pool + local NVMe LFC.  A 10 TiB database can
  boot on a compute node with 20 GiB of local cache; cold pages load lazily
  over RPC and evict via LRU.
- **Storage nodes (`PageService`)** support horizontal **Tenant Sharding**
  (analogous to Neon Pageserver sharding) while keeping cold history in S3:
  - Each tenant carries a `ShardMap { shard_count, stripe_size, generation }` (e.g.,
    `stripe_size = 128` pages = 1–2 MiB per stripe).
  - Local `pagestored` transparently routes page RPCs via
    `shard_id = hash(space_key, page_no / stripe_size) % shard_count`.
  - Small and medium tenants default to `shard_count = 1` (zero cross-shard
    routing overhead); multi-terabyte tenants split online into `4 / 8 / 16`
    shards so each `PageService` node owns only its stripe slice's layer map,
    hot cache, and compaction load.
  - Unlike TiDB/TiKV (where Range-partitioned Regions require Raft groups and
    cross-Region 2PC distributed transactions), ACID transactions, MVCC, and
    row/table locks remain strictly inside the single-writer PG/MySQL compute.
    Storage shards never coordinate distributed transactions, preserving native
    single-node SQL semantics and O(1) CoW branching.

#### Multi-shard correctness invariants

1. **Per-shard sequence and manifest authority**: Each shard `s` maintains its
   own monotonic `seq`, its active `ShardMap.generation` check (rejecting stale
   `shard_map_gen` with `FAILED_PRECONDITION (SHARD_MAP_STALE)`), its own
   per-epoch durable idempotency ledger (keyed per stripe
   `(idempotency_key, space_key, stripe_id)` for `PutPages` and by unsharded
   `idempotency_key` for `ApplySpaceOps`), and its own S3 manifest
   `index/shard_<s:04x>/index_<gen:016x>.json`.
2. **Per-shard finite branch cuts and exact-position caps**: Multi-shard
   `CreateBranch` atomically records `(parent_timeline_id, fork_lsn,
   shard_fork_seqs, blob_fork_seq)` (`shard_fork_seqs[s]` for every shard `s`,
   using shard `0` for single-shard tenants), and exact-position views /
   retention pins (`SetRetentionPin`) record `(read_lsn, shard_read_seqs,
   shard_strict_seqs, blob_read_seq, blob_strict_seq)`.  In both read requests
   and `RetentionPinRequest`, an **empty** per-shard cap map means unbounded
   (`∞`) for all shards, whereas a **non-empty** map is fail-closed: omitting
   any queried target shard (or any active shard `s ∈ [0, shard_count)` on
   `RetentionPinRequest`) fails closed with `INVALID_ARGUMENT` rather than
   silently defaulting to `∞` (use an explicit `0` value only when intentionally
   marking a specific shard unbounded within a mixed map).  Each shard enforces
   `ViewCap (L, S_s, X_s)` (§2.3) independently without requiring a global
   cross-shard sequencer on the hot write path, while unsharded `BlobService`
   enforces `(L, blob_read_seq, blob_strict_seq)` against `blob_fork_seq`
   ancestry edges so bootstrap/control blob versions remain exact across
   ancestry traversal and GC/compaction independently of `PageService` shard
   sequences (and unchanged across `N -> 2N` page-shard splits).
3. **Split-invariant batch partitioning, read fan-out, and space-op fan-out**:
   Because `stripe_size` is immutable across `N -> 2N` splits, stripe membership
   `(space_key, stripe_id)` (`stripe_id = page_no / stripe_size`) never splits
   across shards.  For `GetPages`, `pagestored` fans out multi-shard read
   batches to each target shard `s` carrying `shard_map_gen` and that shard's
   exact `(read_lsn, S_s, X_s)` (`shard_read_seqs[s]`, `shard_strict_seqs[s]`;
   single-shard tenants use shard `0`, empty map = unbounded `∞`, non-empty
   map missing `s` fails closed with `INVALID_ARGUMENT`).  `GetSpaceSize`
   similarly carries `(read_lsn, shard_read_seqs, shard_strict_seqs,
   shard_map_gen)`, querying the canonical shard (`hash(space_key) %
   shard_count`), while `check_block_death_no` queries the shard owning that
   block's stripe with that shard's `(read_lsn, S_s, X_s)`.
   When `shard_count > 1`, `pagestored` partitions a multi-shard `PutPages`
   batch by shard under the active `shard_map_gen` and original
   `idempotency_key`, and each shard deduplicates per stripe using the
   split-invariant key `(idempotency_key, space_key, stripe_id)` with the
   payload digest covering that stripe's items and `floor_lsn` (excluding
   `shard_map_gen`).  If one shard times out, fails transiently, or rejects
   with `UNAVAILABLE` during a pre-CAS `SPLITTING` barrier, `pagestored` backs
   off briefly and retries; if a shard rejects with `SHARD_MAP_STALE`,
   `pagestored` refreshes `ShardMap`, re-partitions keys/ops and remaps
   per-shard `(S_s, X_s)` caps (`c` inherits `c % old_shard_count` across
   power-of-2 splits `old_shard_count -> new_shard_count`, or re-reads remapped
   pins from `TimelineService`), and retries the original request (preserving
   `idempotency_key` for writes): already-admitted stripes match their durable
   ledger entries without re-stamping `page_lsn = 0` writes, while unapplied
   stripes complete (transaction commit durability remains owned by
   `LogService`, not individual dirty-page flushes).  All space lifecycle
   mutations (`ApplySpaceOps`: `SPACE_CREATE`, `SPACE_EXTEND`,
   `SPACE_ZERO_EXTEND`, `SPACE_TRUNCATE`, `SPACE_DROP`) fan out the identical
   `ops` list, unsharded `idempotency_key`, and `shard_map_gen` to every shard
   of the tenant; each shard deduplicates directly by unsharded
   `idempotency_key` (with payload digest covering `ops`, excluding
   `shard_map_gen`) so every shard maintains consistent space-size history.
4. **Online shard split (`N -> 2N`, power-of-2 doubling) with quiesced admission
   barrier**: Because `shard_count` doubles from `N` to `2N`, every stripe
   previously routed to parent shard `s` maps strictly to child shard `s` or
   `s + N` under `hash % (2N)` (never to an unrelated shard).  To close any
   split-cutover race where parent shard `s` could admit a write after child
   shards snapshot its state and before `ShardMap` advances, each split
   executes a four-step quiesced admission-barrier protocol:
   - **a. Online pre-copy**: Child shards `c ∈ {s, s + N}` pre-stage
     references to parent shard `s`'s existing immutable S3 layers (with a
     stripe-filter predicate so foreign stripes are discarded during routine
     compaction) while parent `s` continues serving normal traffic.
   - **b. Parent admission barrier (`SPLITTING`)**: Parent shard `s` enters
     `SPLITTING`, freezes new mutations (`PutPages`, `ApplySpaceOps`), drains
     all in-flight admissions to one verified final frontier `(final_lsn,
     final_seq)`, flushes any dirty tail into immutable S3 layers plus final
     `spacemeta` and final active-epoch idempotency ledger, and rejects any
     late write arriving during the pre-CAS barrier with retryable
     `UNAVAILABLE` (not `SHARD_MAP_STALE`, so clients back off briefly rather
     than spin-refreshing an unchanged `ShardMap.generation`).  The Control
     Plane simultaneously serializes `CreateBranch` and `SetRetentionPin`
     targeting the splitting tenant across the `SPLITTING` barrier through the
     `ShardMap` CAS (rejecting concurrent requests during the barrier with
     retryable `UNAVAILABLE`) so child shards' published `shard_fork_seqs[c]`
     and retention pins match Control Plane state identically at cutover.
   - **c. Child publication**: Child shards `s` and `s + N` publish their
     initial `index/shard_<c:04x>/index_<gen:016x>.json` bound to that exact
     verified final frontier `(final_lsn, final_seq)` — covering parent `s`'s
     page layers (stripe-filtered), final `spacemeta`, stripe-filtered
     active-epoch durable idempotency ledger preserving `(key, payload_digest,
     admitted_lsn, admitted_seq)` (each child `c` retains every `PutPages` entry
     whose `(space_key, stripe_id)` maps to `c` under `2N` plus **all**
     `ApplySpaceOps` entries keyed by unsharded `idempotency_key`), inherited
     `shard_fork_seqs[c] = shard_fork_seqs[s]` for every pre-split branch edge,
     inherited per-shard caps `(S_c, X_c) = (S_s, X_s)` for every pre-split
     pinned view and retention pin (`SetRetentionPin`), and strictly monotonic
     allocation counters initialized at `>= final_seq + 1` so every post-split
     admission satisfies `seq > final_seq` (while timeline-level
     `blob_fork_seq` and `(blob_read_seq, blob_strict_seq)` remain unchanged
     across `N -> 2N` page-shard splits).
   - **d. Atomic `ShardMap` CAS & abort/fence rule**: The Control Plane
     atomically advances `ShardMap` to `2N` and `generation + 1` (remapping
     active retention-pin and exact-position view caps deterministically via
     `(S_c, X_c) = (S_{c % old_shard_count}, X_{c % old_shard_count})`).  If
     the split fails or crashes *before* the CAS succeeds, parent shard `s`
     lifts the `SPLITTING` barrier (and Control Plane resumes `CreateBranch` /
     `SetRetentionPin`) with zero lost admissions under the old `generation`
     while abandoned child objects are reclaimed by orphan scrubbing.  Once the
     CAS succeeds, parent shard `s` stays permanently fenced at the old
     `generation` and rejects stale `shard_map_gen` requests with
     `FAILED_PRECONDITION (SHARD_MAP_STALE)`, guaranteeing that no post-cutover
     write can land on the retired parent and every pre-cutover acknowledged
     write is present in the child shards.
   Thus, when an in-flight write retry or read hits `SHARD_MAP_STALE` post-CAS,
   `pagestored` refreshes `ShardMap`, re-partitions under `new_shard_count` and
   remaps `(S_c, X_c) = (S_{c % old_shard_count}, X_{c % old_shard_count})`
   (surviving multi-split jumps such as `2 -> 4 -> 8`, or re-reading remapped
   pins from `TimelineService`), and retries safely against the child shards'
   inherited ledger without false `INVALID_ARGUMENT` digest mismatches or
   silent re-admission / re-stamping of `page_lsn = 0` WAL-less writes,
   preserving `(lsn, seq)` monotonicity and `ViewCap` admissibility across
   pre-split branches without rewriting cold data.

### 6.2 Serverless lifecycle extensions in `pagestored` & `PageService`

Running a high-density Neon-style Serverless DB (scale-to-zero, sub-second
wake, warm compute pools) requires four incremental extensions on top of the
core RPC protocol rather than redesigning the storage plane:

1. **Graceful Drain & Quiesce**: Before scale-to-zero shuts down a compute, the
   engine stops accepting new writes and flushes its final checkpoint;
   `pagestored` drains all in-flight `PutPages` / `ApplySpaceOps` /
   `StreamAppend` / `PutBlobs` RPCs, verifies remote durability, and calls
   `ReleaseWriterLease`.  Releasing a lease **never** decrements or reuses
   `writer_epoch`; the next wake always acquires `writer_epoch + 1`.
2. **Dynamic Attach / Detach (Warm Pool support)**: To support sub-second wake
   from pre-warmed compute containers or MicroVM snapshots, `pagestored`
   supports runtime `Attach(tenant_id, timeline_id, engine_profile,
   fence_token, shard_map)` and `Detach()` control calls without process
   restart.  `Detach` fails closed if unacked dirty buffers remain unless the
   caller explicitly aborts/fences the session; `Attach` resets session state
   and enforces strict `(tenant_id, timeline_id)` namespace isolation across
   the version-keyed `(tenant_id, timeline_id, space_key, page_no, page_lsn,
   page_seq)` local memory and NVMe LFC caches (§3.1).
3. **LFC Working-Set Warming**: Before sleep, `pagestored` may record a bounded
   Top-K hot `(space_key, page_no)` hint list in `BlobService`.  On wake,
   background prefetching resolves each `(space_key, page_no)` hint against the
   active `ViewCap` and validates `EngineProfile.page_size` before fetching from
   `PageService` / S3 and populating version-keyed `(tenant_id, timeline_id,
   space_key, page_no, page_lsn, page_seq)` NVMe LFC entries, silently ignoring
   stale, pruned, or truncated pages.  Hints are strictly advisory and never
   authoritative.
4. **Idle Timeline Index Eviction & Multi-Tenant QoS**: `PageService` evicts
   in-memory layer maps and bloom filters for dormant timelines (reloading
   lazily from `index_<gen>.json` on wake) and enforces per-tenant IOPS,
   network bandwidth, and cache/memory quotas to prevent noisy-neighbor
   interference.

### 6.3 Surrounding Serverless Control & Access Plane

Outside `pagestored` itself, a complete Cloud Serverless DB wraps the storage
platform with three control/edge components (shared across PG and MySQL):

- **Protocol-aware Wake-on-Connect Proxy**: Terminates PostgreSQL (`5432`) and
  MySQL (`3306`) wire protocols, identifies `(tenant_id, timeline_id)` via
  SNI/credentials, holds the client handshake while waking a suspended compute,
  and triggers scale-to-zero after configurable idle timeouts.
- **Warm Pool / MicroVM Scheduler & Autoscaler**: Achieves sub-second wake via
  pre-warmed pods or MicroVM snapshots (Firecracker/Kata) and dynamically
  resizes CPU/memory limits (coordinated with PG `shared_buffers` / MySQL
  `innodb_buffer_pool_size` and LFC budgets).
- **Metering & Tenant Isolation**: Accounts for compute CU-seconds, S3 storage,
  retention history, and I/O volume alongside per-tenant KMS encryption and
  network isolation.

---

## 7. Correctness invariants & failure matrix

### Core invariants

1. **Upload-before-publish**: An `index_<gen>.json` may never reference a layer,
   log segment, or blob that has not been durably persisted and checksum-verified
   in object storage.
2. **Retire-before-delete**: No object-storage key may be deleted until a newer
   durable `index` no longer references it, no live descendant timeline inherits
   it, no active retention pin covers its LSN range, and the active-read grace
   window has elapsed.
3. **Strict epoch fencing**: A write with `fence.writer_epoch < timeline.epoch`
   is unconditionally rejected by both `LogService` and `PageService` even
   across host partitions and slow network deliveries.
4. **Finite branch visibility**: Every child branch and pinned view enforces
   the `ViewCap` admissibility rule (§2.3, §6.1) — per-shard `(L, S_s, X_s)` on
   `PageService` (via branch edges `(parent_timeline_id, fork_lsn,
   shard_fork_seqs, blob_fork_seq)` and retention pins `(read_lsn,
   shard_read_seqs, shard_strict_seqs, blob_read_seq, blob_strict_seq)`) and
   timeline-level `(L, S, X)` on unsharded `BlobService` (§3.4, preserved
   independently of `PageService` shard sequences and `N -> 2N` splits) —
   including admission caps at `v.lsn < L`, strict endpoint bounds at
   `v.lsn == L`, and the first-admission escape
   `v.lsn > B_k ∧ v.seq == s_min_k(v.lsn)` with exact composition across
   ancestor edges for page reads, space-size queries, blob reads, and
   compaction/GC planning.
5. **End-to-end integrity**: Every RPC payload and layer block carries CRC32C;
   local LFC cache corruption triggers transparent re-fetch from object storage
   (`refresh_layer_cache`) rather than serving corrupt bytes.

### Failure-mode matrix

| Failure scenario | Expected behavior |
|---|---|
| Compute host crashes mid-transaction | Uncommitted pages/log stay behind committed LSN; new compute acquires higher `writer_epoch`, replays from `LogService` quorum tail, rolls back uncommitted work via PG/InnoDB recovery. |
| Network partition leaves old compute alive | New compute acquires `writer_epoch + 1`; old compute's next `StreamAppend` / `PutPages` / `PutBlobs` fails with `STALE_WRITER` and steps down immediately. |
| Lost RPC reply on `PutPages`, `ApplySpaceOps`, `PutBlobs`, or `CreateBranch` | Client retries with the same `idempotency_key` / `atomic_group_id` and `FenceToken`; the owner deduplicates against its durable per-epoch ledger (split-invariant `(idempotency_key, space_key, stripe_id)` for `PutPages`, unsharded `idempotency_key` for `ApplySpaceOps`) before assigning `(lsn, seq)` and returns the original durable result without re-stamping WAL-less pages or creating duplicate state. |
| Retry of `PutPages` / `ApplySpaceOps` / `GetPages` / `GetSpaceSize` / `CreateBranch` / `SetRetentionPin` races with `N -> 2N` online shard split | Pre-CAS `SPLITTING` barrier returns retryable `UNAVAILABLE` (client backs off briefly without spinning on `ShardMap`); post-CAS retired parent or stale `shard_map_gen` rejects with `FAILED_PRECONDITION (SHARD_MAP_STALE)`, causing client to refresh `ShardMap`, re-partition under `new_shard_count` and remap `(S_c, X_c) = (S_{c % old_shard_count}, X_{c % old_shard_count})` (or re-read remapped pins from `TimelineService`), and retry safely (preserving `idempotency_key` for writes) against child shards' inherited ledger without `INVALID_ARGUMENT` digest mismatches or duplicate writes. |
| Storage service crashes after S3 upload, before `index` CAS | New index is never published; old `index` remains authoritative; uploaded objects are cleaned up by orphan reconciliation after TTL. |
| Local NVMe LFC lost or corrupted | Compute/proxy invalidates the version-keyed cache entry and re-fetches verified compressed block from S3 via `Range GET`. |
| Parent branch deleted while children exist | `TimelineService.DeleteBranch` either rejects with `HAS_DESCENDANTS` (strict mode) or marks parent logically deleted while preserving inherited layers in S3 until all descendants drop them (reparent/GC mode). |
| Scale-to-zero drain races with late client write | Compute stops accepting writes before drain; if drain fails or times out, lease is not cleanly retired and the next wake acquires `writer_epoch + 1`, fencing any straggling write from the old compute. |
| Warm-pool `Detach` attempted with unacked dirty state | `pagestored` fails `Detach` closed unless explicitly aborted/fenced; next `Attach` clears prior session state and namespaces version-keyed LFC entries `(tenant_id, timeline_id, space_key, page_no, page_lsn, page_seq)` (§3.1) by `(tenant_id, timeline_id)`. |
| Stale LFC warming hint after truncate/drop/compaction | Background prefetcher resolves each `(space_key, page_no)` hint against the active `ViewCap` and validates `EngineProfile.page_size` before populating version-keyed LFC entries, silently skipping `NOT_FOUND` / `PRUNED` entries without affecting query correctness. |
| Online shard split crashes mid-cutover | Parent shard `index` remains authoritative; if failure occurs before Control Plane CAS advances `ShardMap` (`2N`, `generation + 1`), parent shard `s` lifts the `SPLITTING` barrier with zero lost admissions and resumes under the old `generation` while abandoned child objects are reclaimed by orphan scrubbing. Once CAS succeeds, parent shard `s` stays permanently fenced at the old `generation` (`SHARD_MAP_STALE`) and every pre-cutover acknowledged write is durably present in child shards `s` and `s + N` at the verified final frontier. |

---

## 8. Phased implementation & migration plan

To avoid blocking multi-engine cloud delivery behind two simultaneous remote
redo engines, delivery is split into five explicit phases:

### Phase 0 — Protocol extraction & local proxy decoupling
- Freeze the versioned Protobuf schema for `PageService`, `LogService`,
  `BlobService`, and `TimelineService`.
- Move PostgreSQL-specific `PS_KLASS_*` / `control_checkpoint_cutoff` rules out
  of the storage core into the PG adapter using `BlobService` semantics.
- Replace `PS_MAX_CHANNELS = 128` and the daemon-global `page_size` assumption
  in `pagestored` with multiplexed local IPC and per-timeline `page_size` /
  variable-block cache isolation.
- **Exit gate**: Existing `pagestore` standalone, crash-harness, and PG
  integration suites pass against the decoupled local engine core.

### Phase 1 — Remote `INGEST_PAGE` + authoritative S3 object tier + fast PG boot
- Implement network RPC server/client behind `pagestored` (mTLS, batching,
  `FenceToken` enforcement, UUID `tenant_id` / `timeline_id`, single-shard
  `ShardMap` with `shard_count = 1`).
- Implement real S3/OSS `PsLayerStore` with range-readable layer format
  (sparse index + bloom filter + compressed blocks), atomic
  `index/shard_0000/index_<gen>.json` publication, remote GC grace window, and
  orphan reconciliation.
- Implement pre-warmed PG template boot + `GetBootstrapBundle` + local NVMe LFC.
- Enable **branch-of-branch** (arbitrary nesting) for PG computes.
- **Exit gate**: Spin up a PG branch on a **different host with an empty local
  disk** directly from S3 in seconds, verify cross-host stale-writer fencing,
  multi-level branching, and 72-hour S3 compaction/GC soak.

### Phase 2 — Shared Control Plane & MySQL / InnoDB Fork adapter
- Build the engine-agnostic Control Plane & CLI using the `EngineDriver`
  interface (tenant/branch tree, PITR, backup retention, compute orchestration).
- Implement the MySQL/InnoDB Fork storage adapter (`fil0fil` / `os0file` page
  I/O routing to `pagestored`, doublewrite bypass, InnoDB redo/binlog shipping,
  `checkpoint_meta` + `gtid_state` via `BlobService`, pre-warmed MySQL template
  boot).
- **Exit gate**: Run PostgreSQL (8 KiB) and MySQL/InnoDB (16 KiB) side-by-side
  against the **same** `pagestored` binary/process, `PageService`,
  `BlobService`, `TimelineService`, S3 bucket layout, and management CLI —
  passing branch, branch-of-branch, PITR, cross-host restore, and
  crash-recovery conformance tests for both engines.

### Phase 3 — Synchronous `LogService` (Safekeeper) & out-of-process `INGEST_LOG` materializers
- Implement quorum-replicated streaming `LogService` covering open WAL / InnoDB
  redo segments for RPO=0 durability and sub-second failover.
- Add sandboxed out-of-process redo workers (`pg<major>-walredo` and
  `mysql<major>-innodb-redo`) behind the narrow byte-level redo contract,
  producing immutable Delta Layers and compacting them to Image Layers in
  object storage.
- **Exit gate**: Zero committed-transaction loss across compute and single
  storage-node kills, bounded replay lag under sustained load, isolated
  redo-worker crash recovery, and cold-read SLO verification from object
  storage.

### Phase 4 — Serverless Scale-to-Zero, Wake-on-Connect Proxy & Online Tenant Sharding
- Add `pagestored` graceful Drain & Quiesce, dynamic Warm-Pool `Attach`/`Detach`,
  advisory LFC working-set warming, idle timeline index eviction, and
  per-tenant QoS quotas.
- Deploy the dual-protocol Wake-on-Connect Proxy (PG `5432` + MySQL `3306`),
  Warm Pool / MicroVM scheduler, online autoscaling, and usage metering.
- Enable multi-shard `PageService` routing (`shard_count > 1`) and online shard
  splitting (`N -> 2N`) with per-shard `ViewCap` branch cuts for TB-scale
  tenants.
- **Exit gate**: Sub-second wake from scale-to-zero for both PG and MySQL
  without dropped client connections, verified cross-tenant isolation across
  warm-pool reuse, and online shard split under active load with intact
  branch snapshots.
