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
[the ingest & materialization contract](MATERIALIZATION.md).  It is a design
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
- `seq` is a per-timeline strictly monotonic admission sequence assigned by the
  storage owner.
- A WAL-less or non-logged page rewrite passes `page_lsn = 0` plus a causal
  `floor_lsn`; the owner stamps it at `(max(floor_lsn, current_lsn), ++seq)`
  once per unique request (after deduplication, §3.2).

A pure lexicographic cutoff `(v.lsn, v.seq) <= (fork_lsn, fork_seq)` is **not**
safe: a delayed post-fork rewrite at an already-occupied position below
`fork_lsn` — e.g. `(900, 101)` against `(1000, 100)` — would satisfy the tuple
inequality and mutate an existing child snapshot.  Instead, this plan preserves
the exact three-part `ViewCap { lsn: L, seq: S, strict_seq: X }` admissibility
and composition model from [`BRANCH_SNAPSHOT_SEQ_CAP.md`](BRANCH_SNAPSHOT_SEQ_CAP.md):

- **Branch edge** carries `(L_e = fork_lsn, S_e = fork_seq, X = ∞)`.
- **Exact-position reader / retention pin** carries `(R, S_r, X = S_r)`.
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

### 3.1 Transport and concurrency requirements

- **Local boundary (compute ↔ `pagestored`)**: Replace the fixed
  `PS_MAX_CHANNELS = 128` one-channel-per-backend model with a multiplexed
  local IPC transport (UDS or lock-free SHM ring pool) so one host can run
  many branches and hundreds/thousands of SQL backends concurrently.
- **Remote boundary (`pagestored` ↔ cloud services)**: Multiplexed mTLS gRPC
  (HTTP/2) or length-prefixed framed TCP with request pipelining, per-tenant
  rate limiting, and end-to-end CRC32C payload checksums.
- **Idempotency**: Every mutating control and batch RPC (`PutPages`,
  `ApplySpaceOps`, `PutBlobs`, `CreateBranch`) carries a stable client
  `idempotency_key` (or `atomic_group_id`), while `StreamAppend` is naturally
  idempotent by contiguous `(start_lsn, end_lsn)` byte range and payload CRC.
  The storage owner deduplicates `idempotency_key` (scoped to
  `(timeline_id, fence.writer_epoch)`) **before** assigning `(lsn, seq)` or
  applying mutations, persisting the mapping durably for the active epoch so a
  lost reply can be retried safely without allocating a new sequence or
  re-stamping WAL-less pages at a newer `current_lsn`.  Retrying an existing
  `idempotency_key` with a mismatched payload digest fails closed with
  `INVALID_ARGUMENT`.

### 3.2 `PageService` — versioned page and space plane

```protobuf
service PageService {
  // Batch read of pages under ViewCap (read_lsn, read_seq, read_strict_seq).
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
  string tenant_id       = 1;
  string timeline_id     = 2;
  uint64 read_lsn        = 3; // L; 0 = latest (∞)
  uint64 read_seq        = 4; // S (admission cap); 0 = unbounded (∞)
  uint64 read_strict_seq = 5; // X (endpoint bound at read_lsn); 0 = unbounded (∞)
  repeated PageReadKey keys = 6;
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
  string     idempotency_key = 4; // stable per logical batch within (timeline_id, writer_epoch)
  uint64     floor_lsn       = 5; // lower bound for page_lsn=0 items
  repeated PageWriteItem pages = 6;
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
  string     idempotency_key = 4; // stable per logical batch within (timeline_id, writer_epoch)
  repeated SpaceOp ops       = 5;
}

message ApplySpaceOpsResponse {
  uint64 admitted_lsn = 1;
  uint64 admitted_seq = 2;
}

message GetSpaceSizeRequest {
  string tenant_id       = 1;
  string timeline_id     = 2;
  bytes  space_key       = 3;
  uint64 read_lsn        = 4; // L; 0 = latest (∞)
  uint64 read_seq        = 5; // S (admission cap); 0 = unbounded (∞)
  uint64 read_strict_seq = 6; // X (endpoint bound at read_lsn); 0 = unbounded (∞)
  optional uint32 check_block_death_no = 7; // optional: newest truncate/drop <= view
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

`BlobService` replaces every engine-specific control class in `pagestore`:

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

message CreateBranchRequest {
  string tenant_id          = 1;
  string parent_timeline_id = 2;
  uint64 fork_lsn           = 3; // 0 = current consistent tip
  uint64 fork_seq           = 4; // 0 = sample finite seq at fork_lsn atomically
  string idempotency_key    = 5;
  map<string, string> labels = 6; // branch name, creator, metadata
}

message BootstrapBundle {
  TimelineInfo        timeline        = 1;
  uint64              index_gen       = 2;
  uint64              recovery_lsn    = 3;
  repeated BlobRecord bootstrap_blobs = 4; // control/relmap/SLRU or InnoDB/GTID state
}
```

### 3.6 Error and retry contract

| gRPC / RPC Status | Meaning | Caller behavior |
|---|---|---|
| `OK` | Operation durably committed under the advertised durability policy | Advance local watermark |
| `FAILED_PRECONDITION (STALE_WRITER)` | `FenceToken.writer_epoch` superseded by a newer owner | Abort write path / step down immediately; never retry with old token |
| `FAILED_PRECONDITION (PRUNED)` | Requested `ViewCap` (`read_lsn`) is below `gc_cutoff_lsn` | Fail closed; do not fall back to newer bytes |
| `FAILED_PRECONDITION (HAS_DESCENDANTS \| PINNED)` | `DeleteBranch` blocked by live child or retention pin | Surface to control plane / operator |
| `UNAVAILABLE` / `DEADLINE_EXCEEDED` | Uncertain outcome (network drop or lost reply) | Retry with the same `idempotency_key` / `(lsn, offset)` / `FenceToken`; never assume failure implies unapplied state |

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
  │   ├── index_<generation:016x>.json     # Immutable timeline manifest snapshot
  │   └── current.json                     # Optional pointer (authoritative CAS in Control DB or S3 conditional put)
  ├── layers/
  │   ├── img_<key_lo>_<key_hi>_<lsn_end:016x>_<layer_id>.layer
  │   └── dlt_<key_lo>_<key_hi>_<lsn_lo:016x>_<lsn_hi:016x>_<layer_id>.layer
  ├── logs/
  │   ├── redo/<start_lsn:016x>_<end_lsn:016x>.logseg
  │   └── binlog/<seq:012d>_<start_lsn:016x>.binseg
  ├── blobs/
  │   └── sha256/<h0..1>/<sha256>.blob     # Content-addressed deduplicated blobs
  └── meta/
      ├── spacemeta_<generation:016x>.snap # Compacted space size / truncation history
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

Schema summary of `index_<generation>.json`:

```json
{
  "schema": 1,
  "tenant_id": "0194b1e0-...",
  "timeline_id": "0194b1e1-...",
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
    "fork_seq": 918273
  },
  "horizons": {
    "durable_lsn": 105120000,
    "materialized_lsn": 105120000,
    "gc_cutoff_lsn": 96000000
  },
  "spacemeta_ref": "meta/spacemeta_000000000000002a.snap",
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
   `pagestored` attached to the timeline's `(timeline_id, index_gen,
   FenceToken)`. Only the tiny recovery tail `(checkpoint_lsn, recovery_lsn]`
   is replayed from `LogService`; all data pages load on demand via `GetPages`
   through the local NVMe LFC cache.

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

### Shared Control Plane — Engine Driver plugin interface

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

## 6. Correctness invariants & failure matrix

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
   the `ViewCap (L, S, X)` admissibility rule (§2.3, including admission caps
   at `v.lsn < L`, strict endpoint bounds at `v.lsn == L`, and the
   first-admission escape `v.lsn > B_k ∧ v.seq == s_min_k(v.lsn)`) with exact
   composition across ancestor edges for page reads, space-size queries, blob
   reads, and compaction/GC planning.
5. **End-to-end integrity**: Every RPC payload and layer block carries CRC32C;
   local LFC cache corruption triggers transparent re-fetch from object storage
   (`refresh_layer_cache`) rather than serving corrupt bytes.

### Failure-mode matrix

| Failure scenario | Expected behavior |
|---|---|
| Compute host crashes mid-transaction | Uncommitted pages/log stay behind committed LSN; new compute acquires higher `writer_epoch`, replays from `LogService` quorum tail, rolls back uncommitted work via PG/InnoDB recovery. |
| Network partition leaves old compute alive | New compute acquires `writer_epoch + 1`; old compute's next `StreamAppend` / `PutPages` / `PutBlobs` fails with `STALE_WRITER` and steps down immediately. |
| Lost RPC reply on `PutPages`, `ApplySpaceOps`, `PutBlobs`, or `CreateBranch` | Client retries with the same `idempotency_key` / `atomic_group_id` and `FenceToken`; the owner deduplicates against its durable per-epoch ledger before assigning `(lsn, seq)` and returns the original durable result without re-stamping WAL-less pages or creating duplicate state. |
| Storage service crashes after S3 upload, before `index` CAS | New index is never published; old `index` remains authoritative; uploaded objects are cleaned up by orphan reconciliation after TTL. |
| Local NVMe LFC lost or corrupted | Compute/proxy invalidates cache entry and re-fetches verified compressed block from S3 via `Range GET`. |
| Parent branch deleted while children exist | `TimelineService.DeleteBranch` either rejects with `HAS_DESCENDANTS` (strict mode) or marks parent logically deleted while preserving inherited layers in S3 until all descendants drop them (reparent/GC mode). |

---

## 7. Phased implementation & migration plan

To avoid blocking multi-engine cloud delivery behind two simultaneous remote
redo engines, delivery is split into four explicit phases:

### Phase 0 — Protocol extraction & local proxy decoupling
- Freeze the versioned Protobuf schema for `PageService`, `LogService`,
  `BlobService`, and `TimelineService`.
- Move PostgreSQL-specific `PS_KLASS_*` / `control_checkpoint_cutoff` rules out
  of the storage core into the PG adapter using `BlobService` semantics.
- Replace `PS_MAX_CHANNELS = 128` in `pagestored` with multiplexed local IPC.
- **Exit gate**: Existing `pagestore` standalone, crash-harness, and PG
  integration suites pass against the decoupled local engine core.

### Phase 1 — Remote `INGEST_PAGE` + authoritative S3 object tier + fast PG boot
- Implement network RPC server/client behind `pagestored` (mTLS, batching,
  `FenceToken` enforcement, UUID `tenant_id` / `timeline_id`).
- Implement real S3/OSS `PsLayerStore` with range-readable layer format
  (sparse index + bloom filter + compressed blocks), atomic `index_<gen>.json`
  publication, remote GC grace window, and orphan reconciliation.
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
  against the **same** `PageService`, `BlobService`, `TimelineService`, S3
  bucket layout, and management CLI — passing branch, branch-of-branch, PITR,
  cross-host restore, and crash-recovery conformance tests for both engines.

### Phase 3 — Synchronous `LogService` (Safekeeper) & `INGEST_LOG` materializers
- Implement quorum-replicated streaming `LogService` covering open WAL / InnoDB
  redo segments for RPO=0 durability and sub-second failover.
- Add pluggable remote/background materializers (`INGEST_LOG` mode) for PG
  (`walredo`) and MySQL (InnoDB redo applier), producing immutable Delta Layers
  and compacting them to Image Layers in object storage.
- **Exit gate**: Zero committed-transaction loss across compute and single
  storage-node kills, bounded replay lag under sustained load, and cold-read
  SLO verification from object storage.
