# Cloud-native multi-engine (PostgreSQL + MySQL) R&D plan

> **Baseline revision**: `origin/pagestore` @ `98395d2fe45`
> **Consolidates**: [CLOUD_RPC_OBJECT_STORAGE_PLAN.md](CLOUD_RPC_OBJECT_STORAGE_PLAN.md),
> [PAGESTORED_DEPLOYMENT.md](PAGESTORED_DEPLOYMENT.md),
> [LSM_OBJECT_STORAGE_PLAN.md](LSM_OBJECT_STORAGE_PLAN.md),
> [SHARDING.md](SHARDING.md),
> [MATERIALIZATION.md](MATERIALIZATION.md),
> [MVP_COMPLETION_PLAN.md](MVP_COMPLETION_PLAN.md),
> [RELEASE_VALIDATION.md](RELEASE_VALIDATION.md), and
> [PG_MAJOR_PORTABILITY.md](PG_MAJOR_PORTABILITY.md).

This document is the actionable engineering execution plan (milestones M0–M4,
repository boundaries, licensing isolation, and M0 stacked-PR breakdown) for
delivering both a lightweight standalone `pagestored` (single binary with
built-in management API) and a Neon-style cloud serverless multi-engine
platform supporting **PostgreSQL forks** and **MySQL 8.4 LTS / InnoDB forks**.
It is a planning and execution document, not a statement of currently
implemented features (see [MVP_STATUS.md](MVP_STATUS.md) for what runs today).

---

## 1. Locked-in architectural decisions

| ID | Topic | Decision |
|---|---|---|
| **D1** | **Repository & open-core strategy (Strategy I)** | **Dual implementation with strict OSS freeze**: extract the existing freestanding C `pagestore` core into an open-source reference repository (`pagestore-oss`), wrap it with a thin public `.proto` / UDS adapter shell, and **freeze it in maintenance mode** (no S3 authoritative tier, multi-tenant sharding, or serverless features). Build the closed-source / commercial **C++23 + `safecpp`** repository (`pagestored`) as the **sole active engineering line**. |
| **D2** | **Implementation language & safety tooling** | Independent `pagestored` repository uses **C++23** with [`rutlang-ai/safecpp`](https://github.com/rutlang-ai/safecpp) (freestanding safety primitives, Clang AST/CFG `borrow/cfg`, `pointer`, `heap`, and `allocator` policy gates with SARIF CI, UBSan/TSan, and **TLA+ formal verification** for core state machines). Object storage uses a minimal `libcurl + SigV4` client covering the 5 required S3 primitives (`PUT` with `If-None-Match`, `Range GET`, `HEAD`, `DeleteObjects`, `LIST`) rather than pulling in `aws-sdk-cpp`. Standalone deployments ship as one lightweight `pagestored` binary embedding the management HTTP/gRPC API and local storage engine. |
| **D3** | **Storage core shape & code reuse** | **Do not build a general-purpose Leveled LSM-Tree or embed RocksDB.** The durable storage core (used by standalone `pagestored` and remote `PageService`) is a lean **2-layer immutable layer store**: hot in-memory + sequential staging log flushing into flat 64–256 MiB immutable Layer V2 files (compressed blocks + sparse index + Bloom filter), paired with background small-layer merge and `ViewCap`/retention pruning. In cloud proxy mode, host-local `pagestored` embeds no persistent layer engine — only multiplexing, routing, and a version-keyed NVMe LFC cache. **Do not lift-and-shift the 33.5k-line monolithic `pagestore_core.c`**; instead port the ~2,100 lines of engine-agnostic core algorithms 1:1 (`pagestore_admissible.h`, `pagestore_compaction_prune.c`, `pagestore_forkmeta_prune.c`, `pagestore_pgcache.c`) into C++23 + `safecpp` and inherit the H1 fault-injection, format-fixture, and soak verification methodology. |
| **D4** | **PG 18 standalone freeze priority (2A)** | Defer freezing `branchdb_18` and running 72-hour endurance on the legacy single-host SHM-128 / Python-controller architecture. Keep `origin/pagestore` green as the correctness baseline and differential oracle, and port/freeze `branchdb_18` once `forkpg` slims down to the thin UDS client. |
| **D5** | **MySQL baseline, Binlog scope & GPLv2 isolation (3B)** | Target **MySQL 8.4 LTS**, including **InnoDB Redo + `LOG_BINLOG` + exact `--at-time` / `--at-gtid` PITR** in M2. Enforce strict OS-process and public-protocol isolation (`forkmysql` and out-of-process `mysql84-innodb-redo` live in an independent GPLv2 repository distributed separately; `pagestored` contains zero MySQL headers/libraries and never links `libbinlogevents` or `libmysqlclient`). |

---

## 2. Four-repository topology & licensing boundary

```mermaid
flowchart TB
    Proto["1. pagestore-proto (Open Source · Apache 2.0)<br/>4-plane .proto contracts · UDS framing spec · Conformance suite · TLA+ specs"]

    subgraph Engines["2. Engine Forks (Separate OS Processes · Thin UDS Clients)"]
        PG["forkpg (Open Source · PostgreSQL License)<br/>C1-C7 core seams · walredo · thin C UDS client"]
        MySQL["forkmysql (Open Source · GPLv2 · MySQL 8.4 LTS)<br/>InnoDB fil0fil/log/binlog hooks · thin C++ UDS client · mysql84-innodb-redo"]
    end

    OSS["3. pagestore-oss (Open Source · Frozen Maintenance Mode)<br/>Extracted C core + thin .proto/UDS shell<br/>Standalone reference server · GPLv2 substitutability · Differential Oracle"]

    Pro["4. pagestored (Closed Source / Commercial · C++23 + safecpp)<br/>Sole active engineering line<br/>• Standalone: single binary (built-in API + 2-layer store, PG+MySQL co-tenancy)<br/>• Cloud: proxy/LFC · Page/Log/Blob/TimelineService · S3 · Proxy · Control Plane"]

    PG -- "UDS / public .proto" --> OSS
    MySQL -- "UDS / public .proto" --> OSS
    PG -- "UDS / public .proto" --> Pro
    MySQL -- "UDS / public .proto" --> Pro
    Proto -.-> PG
    Proto -.-> MySQL
    Proto -.-> OSS
    Proto -.-> Pro
```

### Engineering & licensing guardrails (CI-enforced)

1. **Zero engine / GPL contamination in `pagestored`**: CI rejects any
   PostgreSQL or MySQL header include and any linkage to `libpq`,
   `libmysqlclient`, or `libbinlogevents` inside `pagestored`.
2. **Clean-room wire & binlog handling**:
   - The dual-protocol Wake-on-Connect Proxy (`5432` / `3306`) implements the
     public PostgreSQL and MySQL wire protocols cleanly without linking
     `libmysqlclient`.
   - MySQL Binlog timestamp and GTID indexing (`PublishTimeIndex`) is emitted
     from `forkmysql` at group-commit flush; any offline archive scan inside
     `pagestored` either delegates to a separate GPLv2 helper process or parses
     only the documented 19-byte generic Binlog Event Header in clean-room C++.
3. **Separate distribution packages & substitutability**: `forkmysql` (including
   its thin UDS client and M3 `mysql84-innodb-redo` worker) is distributed as a
   separate GPLv2 package speaking the public Apache-2.0 `pagestore-proto`
   contract, interoperable with both `pagestore-oss` and `pagestored`.  *(This
   section documents the engineering isolation architecture and is not formal
   legal advice; perform a dedicated legal review of packaging and license
   notices prior to commercial distribution.)*
4. **Strict freeze on `pagestore-oss`**: `pagestore-oss` serves a single
   configured `--page-size` per process as a local standalone reference server
   and differential testing oracle.  No cloud, S3 authoritative index,
   multi-engine co-tenancy, or sharding features are added to it.
5. **Mandatory safety & verification gates on `pagestored`**: Every PR must pass
   `safecpp check` (`cfg/borrow`, `pointer`, `heap`, `allocator`), UBSan/TSan,
   fault-injection tests, and persisted-format fixture mutation tests.

---

## 3. Master milestone roadmap (M0–M4)

```mermaid
flowchart LR
    M0["M0: Protocol freeze · 4-repo setup ·<br/>pagestore-oss freeze · C++23 standalone MVP<br/>(3-4 weeks)"]
    M1["M1: 2-layer Layer V2 · S3 authority ·<br/>remote INGEST_PAGE · fast PG cross-host boot<br/>(4-6 weeks)"]
    M2["M2: Shared Control Plane · MySQL 8.4 Fork<br/>(InnoDB + Binlog + PITR/GTID)<br/>(5-7 weeks)"]
    M3["M3: Quorum LogService · Delta Layers ·<br/>sandboxed out-of-process Redo<br/>(5-7 weeks)"]
    M4["M4: Serverless Scale-to-Zero ·<br/>dual-protocol Proxy · online split N→2N<br/>(5-7 weeks)"]

    M0 --> M1
    M1 --> M2
    M1 --> M3
    M2 --> M4
    M3 --> M4
```

**Delivery strategy**: Deliver value incrementally by proving **S3 authority +
cross-host fast boot + PG & MySQL dual-engine reuse under `INGEST_PAGE` first
(M1 → M2)** before adding quorum `LogService` and out-of-process `INGEST_LOG`
materializers (M3) and full Serverless Scale-to-Zero + online tenant sharding
(M4).  M2 and M3 can proceed in parallel once M1 closes.

---

## 4. M0 detailed execution plan: stacked PR breakdown (3–4 weeks)

**M0 goal**: Stand up the four-repository boundary, freeze `pagestore-proto` v1,
freeze `pagestore-oss` as a standalone reference oracle, deliver the first
working single-binary C++23 + `safecpp` `pagestored --mode=standalone` (with
built-in management API), connect `forkpg` over the new thin UDS client, and
prove equivalence via differential testing against `pagestore-oss`.

### Repository 1: `pagestore-proto` (Public · Apache 2.0)

| PR | Scope | Deliverables & verification |
|---|---|---|
| **P0-1** | Freeze 4-plane Protobuf v1 contracts | `common.proto`, `page.proto`, `log.proto`, `blob.proto`, `timeline.proto` encoding the exact contracts from `CLOUD_RPC_OBJECT_STORAGE_PLAN.md` §2–§3 (`EngineProfile`, 16B `SpaceKey`, per-shard `ViewCap (L, S_s, X_s)` + unsharded `BlobService` caps `blob_fork_seq`/`blob_read_seq`/`blob_strict_seq`, `FenceToken`, `ShardMap.generation`, split-invariant `(idempotency_key, space_key, stripe_id)` + unsharded `ApplySpaceOps` `idempotency_key`, `SHARD_MAP_STALE`, `INVALID_ARGUMENT` fail-closed cap maps); `buf lint` + codegen for C/C++/Python |
| **P0-2** | Local multiplexed UDS framing spec & conformance driver | Fixed frame envelope (`magic`, `version`, `req_id`, `op`, `len`, `crc32c`) supporting concurrent PG multi-process and MySQL multi-threaded clients; language-agnostic conformance test runner able to target both `pagestore-oss` and `pagestored` |
| **P0-3** | TLA+ protocol model v1 | Formal specs using `safecpp` TLA+ tooling verifying `ViewCap` ancestor composition & `s_min_k(p)` first-admission escape, independent `BlobService` caps, and `FenceToken` stale-writer rejection |

### Repository 2: `pagestore-oss` (Open Source · Frozen Maintenance Mode)

| PR | Scope | Deliverables & verification |
|---|---|---|
| **O0-1** | Extract freestanding C core from `origin/pagestore` | Standalone build of existing C storage core (`pagestore_core.c`, layer/manifest/wal/retention/forkmeta modules) with standalone, H1 crash, format-fixture, and soak suites passing |
| **O0-2** | Add thin UDS / `.proto` adapter shell & freeze policy | Thin UDS front-end mapping the local single-shard, single-tenant subset of `pagestore-proto` onto the existing C core (one configured `--page-size` per process) plus minimal local CLI; add `MAINTENANCE_POLICY.md` formally freezing new feature work |

### Repository 3: `pagestored` (Closed Source · C++23 + `safecpp`)

| PR | Scope | Deliverables & verification |
|---|---|---|
| **C0-1** | C++23 + `safecpp` scaffold & CI gates | CMake + Clang + `safecpp check` (`cfg/borrow`, `pointer`, `heap`, `allocator`, SARIF) + UBSan/TSan + fault-injection macros + persisted-format fixture & mutation harness + GPL/engine-header ban check |
| **C0-2** | 1:1 port of core pure algorithms (~2,100 LOC) | Port into C++23 + `safecpp` primitives: `ViewCap (L, S, X)` admissibility & composition (from `pagestore_admissible.h`), version-keyed page cache keyed by `(tenant_id, timeline_id, space_key, page_no, page_lsn, page_seq)` (from `pagestore_pgcache.c`), and page/`spacemeta` compaction pruners (from `pagestore_compaction_prune.c`, `pagestore_forkmeta_prune.c`); full parity unit tests |
| **C0-3** | 2-layer immutable local store, `BlobService` & retry ledger | Multi-tenant, multi-instance store supporting concurrent 8 KiB and 16 KiB timelines in one process: in-memory staging + sequential staging log -> flat immutable Layer V2 files (compressed blocks, sparse index, Bloom filter, CRC32C) + atomic local manifest + independent unsharded `BlobService` + per-epoch split-invariant idempotency ledger (`(idempotency_key, space_key, stripe_id)` for `PutPages`, unsharded `idempotency_key` for `ApplySpaceOps`) |
| **C0-4** | Multiplexed UDS server + embedded Management API | Single lightweight binary `pagestored --mode=standalone` serving local UDS data plane (eliminating `PS_MAX_CHANNELS = 128`) and built-in HTTP/JSON + gRPC management API (branch create/list/delete, PITR lookup, health, space inspection) |
| **C0-5** | Differential oracle & H1 crash matrix | Run randomized conformance workloads simultaneously against `pagestored` and `pagestore-oss` asserting bit-exact page, `spacemeta`, blob, and branch visibility; H1 process-abort crash tests across staging, layer seal, manifest swap, and pruning |

### Repository 4: `forkpg` (Thin UDS Client Migration)

| PR | Scope | Deliverables & verification |
|---|---|---|
| **G0-1** | Add thin C UDS client speaking `pagestore-proto` | New ~1,000-line UDS backend in `contrib/pagestore` routing relation pages to `PageService`, WAL to `LogService`, and `pg_control` / `relmap` / `SLRU` to `BlobService` (retaining legacy `backend_localsvc.c` temporarily during M0 transition) |
| **G0-2** | Standalone `forkpg` + C++23 `pagestored` E2E suite | End-to-end PostgreSQL tests exercising branch creation, PITR, restarts, and deletion through `pagestored`'s built-in API |

**M0 exit gate**:
- One standalone `pagestored` binary concurrently serves real 8 KiB `forkpg` and simulated 16 KiB MySQL clients with 500+ concurrent connections and zero channel exhaustion.
- 10,000-step randomized differential test against `pagestore-oss` reports zero mismatches.
- `safecpp check`, UBSan/TSan, TLA+ v1 model, and H1 crash matrix are all green.

---

## 5. Subsequent milestones (M1–M4)

### M1 — Remote `INGEST_PAGE`, authoritative S3 tier & fast PG cross-host boot (4–6 weeks)

- **Proxy vs Storage split**: Add `pagestored --mode=proxy` (stateless router + version-keyed NVMe LFC cache; no persistent layer engine) communicating over mTLS RPC with remote `PageService` / `BlobService` / `TimelineService` enforcing `FenceToken`.
- **Lightweight S3 authority (`libcurl + SigV4`)**: Implement the 5-op S3 provider, Range-GET Layer V2 (8–16 page compressed blocks + sparse index + Bloom filter), upload-before-publish atomic `index/shard_0000/index_<gen>.json` (S3 `If-None-Match` + Control DB CAS), per-shard manifest/layer maps (completing `SHARDING.md`), grace-windowed remote GC, orphan scrubber, and bounded LFC eviction.
- **Fast PG boot, nested branching & DDL/2PC support**: Pre-warmed empty PG data-directory templates (no hot-path `initdb`) + `GetBootstrapBundle` + LFC lazy loading; arbitrary-depth **branch-of-branch**; unblock online-branch `CREATE/DROP DATABASE` and 2PC via versioned `relmap` and `pg_twophase` blobs in `BlobService`.
- **Exit gate**: Boot a 100 GiB+ logical PG branch on an **empty-disk second host** directly from S3 in < 3 s; verify 100% `STALE_WRITER` rejection on split-brain; pass 3-level nested branching + DDL/2PC + 72-hour S3 compaction/GC soak with zero remote orphans.

### M2 — Shared Control Plane & MySQL 8.4 LTS Fork with Binlog PITR/GTID (5–7 weeks)

- **Engine-agnostic Control Plane & CLI**: Implement the shared management plane via the `EngineDriver` plugin interface (tenant/branch DAG, PITR, retention policy, compute lifecycle), retiring host-local Python orchestration scripts.
- **`forkmysql` (independent GPLv2 repository on MySQL 8.4 LTS)**:
  - **InnoDB storage hooks**: Route tablespace pages (`ibdata1`, `mysql.ibd`, `undo_*`, user `.ibd`) through thin UDS client to `PageService` (16 KiB pages, 16B `SpaceKey` encoding `space_id`, lazy virtual tablespace handles via `GetSpaceSize` + FSP Header page 0 so cold hosts need no local `.ibd` files; keep `ibtmp1` local); bypass `buf0dblwr.cc`; hook `log0write.cc` / `log0recv.cc` to `LogService(LOG_REDO)` for bounded LSN crash recovery.
  - **Binlog & XA branch-cut alignment (Decision D5 / 3B)**: Hook `sql/binlog.cc` group-commit flush to stream `LOG_BINLOG` to `LogService` and emit `(innodb_lsn, binlog_pos, gtid, commit_ts_us)` to `PublishTimeIndex`; align Binlog truncation and InnoDB internal XA recovery at arbitrary branch cuts for exact `--at-time` and `--at-gtid` branching plus downstream replication/CDC.
  - **Bootstrap & fast spin-up**: Publish `checkpoint_meta`, `auto.cnf`, and `gtid_executed` via `BlobService`; boot from pre-warmed MySQL 8.4 template with automatic `server_uuid` rotation.
- **GPLv2 isolation audit**: Confirm independent packaging, zero MySQL headers/libs in `pagestored`, and conformance interoperability against `pagestore-oss`.
- **Exit gate**: Run PostgreSQL (8 KiB) and MySQL 8.4 (16 KiB) concurrently against the **same `pagestored` binary/process, remote storage cluster, S3 bucket, and CLI** — passing nested branching, exact `--at-time` / `--at-gtid` PITR, XA crash rollback, and empty-disk cross-host S3 restore for both engines.

### M3 — Quorum `LogService`, Delta Layers & sandboxed out-of-process Redo (5–7 weeks)

- **Synchronous `LogService` (Safekeeper)**: Multi-replica quorum `StreamAppend` covering open WAL / InnoDB redo segments (`sync_flush` at commit for RPO=0), ancestry-aware `ReadLog`, automatic S3 segment sealing, and retention-safe log reclamation.
- **Delta Layers & cost-aware caching**: Seal immutable Delta Layers, implement Image+Delta read plans and compaction, separate Layer-Block Cache, and redo-chain-length cache admission (`LSM_OBJECT_STORAGE_PLAN.md` Phases 7–8).
- **Out-of-process Redo Workers**: Implement the narrow byte-level contract `(EngineProfile, target=(space_key, page_no), base, ordered_log_records[]) -> (materialized_page_bytes, crc32c)` in seccomp/cgroup sandboxes — `pg<major>-walredo` (in `forkpg`) and headless `mysql84-innodb-redo` (in `forkmysql`, GPLv2 separate process) — pluggable as either co-located sidecars or remote elastic worker pools (`MATERIALIZATION.md`).
- **Exit gate**: Zero committed-transaction loss (RPO=0) under compute and single-replica `LogService` kills; Redo Worker crash/OOM causes zero impact to `pagestored` or neighboring tenants; bounded materialization lag and cold-read P99 SLO under load.

### M4 — Serverless Scale-to-Zero, dual-protocol Proxy, online sharding & PG 18 freeze (5–7 weeks)

- **`pagestored` Serverless lifecycle & QoS**: Graceful Drain & Quiesce (`ReleaseWriterLease` never reuses `writer_epoch`), Warm Pool dynamic `Attach`/`Detach` with strict `(tenant_id, timeline_id)` cache isolation, advisory LFC working-set warming, idle timeline index eviction, and per-tenant IOPS/bandwidth/memory quotas.
- **Horizontal Tenant Sharding & online `N -> 2N` split**: Model and verify with **TLA+** before implementing the 4-step quiesced `SPLITTING` barrier (`CLOUD_RPC_OBJECT_STORAGE_PLAN.md` §6.1 #4): online pre-copy -> freeze `PutPages`/`ApplySpaceOps` and serialize `CreateBranch`/`SetRetentionPin` (rejecting with retryable `UNAVAILABLE`) while draining to verified `(final_lsn, final_seq)` -> publish child shard indexes with inherited layers, final `spacemeta`, stripe-filtered active-epoch idempotency ledgers, branch/pin caps, and `seq >= final_seq + 1` -> atomic `ShardMap` CAS with permanent `SHARD_MAP_STALE` fencing on retired parents and deterministic `c % old_shard_count` cap remapping.
- **Dual-protocol Wake-on-Connect Proxy & scheduling**: Clean-room PG (`5432`) + MySQL (`3306`) wire proxy holding client handshakes through wake and triggering idle scale-to-zero, integrated with Warm Pool / MicroVM snapshots, online autoscaling, KMS encryption, and usage metering.
- **PG 18 release freeze (closing D4)**: Sync the slimmed-down `forkpg` thin client onto `branchdb_18` and freeze the PG 18 release candidate with 72-hour endurance evidence.
- **Exit gate**: Sub-second wake from scale-to-zero for both PG and MySQL without dropped connections; zero cross-tenant leakage across Warm Pool reuse; live `1 -> 2 -> 4` online shard splits and mid-cutover crash aborts under load with zero lost writes, zero duplicate admissions, and intact branch snapshots.

---

## 6. Key technical risks & mitigations

| Risk | Mitigation |
|---|---|
| Dual-engine + `INGEST_LOG` scope explosion | Deliver `INGEST_PAGE` + S3 + PG & MySQL first (M1–M2); defer `INGEST_LOG` and out-of-process redo to M3. |
| Maintenance drag across `pagestore-oss` and `pagestored` | Enforce strict feature freeze on `pagestore-oss` immediately after `O0-2`; all new features land exclusively in C++23 `pagestored`. |
| State-machine / split-cutover / deadlock bugs | Pair `safecpp` Clang static gates with mandatory **TLA+ verification** for `ViewCap`, `FenceToken`, and `SPLITTING` cutover + H1 fault-injection matrices + differential testing against `pagestore-oss`. |
| GPLv2 boundary erosion during MySQL Binlog / Proxy work | Enforce CI header/linkage bans in `pagestored`; keep `forkmysql` and `mysql84-innodb-redo` in a separate GPLv2 repo with separate distribution packages communicating exclusively over public Apache-2.0 `.proto` / UDS. |
