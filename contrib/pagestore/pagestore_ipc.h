/*-------------------------------------------------------------------------
 *
 * pagestore_ipc.h
 *	  Shared-memory IPC protocol between the PostgreSQL backend (localsvc
 *	  backend) and the standalone pagestore daemon.
 *
 * Included by BOTH the PG-side module (with PG headers) and the standalone
 * daemon (without them), so it uses only plain fixed-width C types and defines
 * an identical layout on both sides. Synchronization uses __atomic builtins on
 * fixed-width integer fields.
 *
 * Page-size independence: nothing here hardcodes the engine page size.  The
 * channel data buffer is sized in terms of PS_IO_UNIT -- the transfer/IO unit,
 * deliberately decoupled from the logical page size so that small engine pages
 * (PostgreSQL 8K, InnoDB 16K, ...) never become small network/SPDK transfers.
 * The actual page_size is carried in the shm header and validated at attach.
 *
 * Concurrency: the smgr shim is synchronous (one I/O per backend at a time), so
 * each backend owns one channel with a single request/response mailbox.
 *
 * src/../contrib/pagestore/pagestore_ipc.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PAGESTORE_IPC_H
#define PAGESTORE_IPC_H

#include <stddef.h>
#include <stdint.h>

#define PS_SHM_MAGIC		0x50414753	/* "PAGS" */

#define PS_SHM_VERSION		59	/* 59: explicit WAL vacuum requests and progress.
								 * 58: WAL control-retirement diagnostics.
								 * 57: generation-fenced channel ownership.
								 * 56: archive progress PREPARE/ACTIVATE split.
								 * 55: archive progress FREEZE request payload.
								 * 53: compaction conflict and fallback metrics.
								 * 52: recovery writes carry the active replay
								 * position in req_lsn, enabling safe stale-page
								 * suppression; mixed versions must not attach.
								 * 51: finite index views can depend on retained
								 * bases/lifecycle via WAL_BASE_STATE after FPI
								 * retirement; old readers must fail the handshake.
								 * 50: PS_WRITE_REPLAY_FLOOR semantics for relation
								 * EXTEND/WRITEV; mixed old daemons would ignore the
								 * floor and silently restore the historical-growth
								 * refusal, so they must fail the handshake.
								 * 49: atomic pins and capped artifact producers;
								 * CREATE_BRANCH result bit 0 reports a new create
								 * (no layout change; old daemons return zero).
								 * 48: unstamped metadata request floor;
								 * 47: artifact publication and drop operations;
								 * (no bump for the additional PsArtifactRefuseReason
								 * values or the EXTEND/WRITEV ch->result use added
								 * after 47: that value set is append-only for the
								 * lifetime of one running (daemon, backend) pair,
								 * same as #266's handling -- an old client talking
								 * to a new daemon prints "unknown" for a value it
								 * does not recognise instead of failing a version
								 * check);
								 * 46: block death as-of query (PS_OP_BLOCK_DEATH);
								 * 45: relation inspection incarnation fence;
								 * 44: isolated relation inspection request;
							 * relation inspection uses an fd lock and
							 * publishes directly IDLE -> REQUEST;
								 * 43: explicit unavailable PAGE-debt diagnostics;
								 * 42: per-timeline inspection snapshots;
								 * 41: bounded runtime inspection snapshots;
							 * 40: forkmeta reclaim backpressure metrics;
								 * 39: WAL-index reclaim backpressure metrics;
								 * 38: request generations and daemon-owned
								 * shutdown cancellation state;
								 * 37: page/WAL reclaim backpressure controller metrics;
								 * 36: exact-token timeline info returns parent incarnation;
								 * 34: timeline deletion lifecycle/state query;
								 * 33: WAL-index known/FPI + record-end metadata;
								 * 32: coherent page-pruning metrics;
								 * 31: page-pruning metrics;
								 * 30: keyed retention lookup;
								 * 29: retention GET epoch/result payload;
								 * 28: exact retention admission sequences;
								 * 27: retention owner generations + stale status;
								 * 26: durable retention registry opcodes;
								 * 25: WAL_INDEX_GET cursor pagination;
								 * 24: WAL-index lag metrics added;
								 * 23: WAL_INDEX_ADD_BATCH opcode added;
								 * 22: TIMELINE_INFO opcode added;
								 * 21: READER_SNAPSHOT object class added;
								 * 20: WAL_INDEX_PROGRESS opcode added;
							 * 19: checkpoint admission gate + barrier;
								 * 18: req_seq caps same-LSN admission order;
								 *     writes return their admission sequence
								 *     -- except a mutation that turned out to be a
								 *     durability no-op (e.g. a ZEROEXTEND whose target
								 *     size was already reached), which returns req_seq
								 *     == 0: its allocated sequence was never persisted,
								 *     so it must not surface as a barrier the caller can
								 *     rely on surviving a restart;
								 * 17: NBLOCKS/EXISTS honour req_lsn as an
								 *     as-of horizon; fork-mutating ops carry
								 *     their WAL position in req_lsn;
								 * 16: PS_OP_READV honours req_lsn as a
								 *     read cap (pinned readers);
								 * 15: PS_KLASS_SLRU_WM watermark object;
								 * 14: PS_KLASS_SLRU_TOMB truncation
								 *     tombstones;
								 * 13: PS_KLASS_SLRU_LIVE (caller-versioned
								 *     live SLRU mirror images);
								 * 12: WAL_RETAIN_FLOOR opcode added;
								 * 11: PS_KLASS_CONTROL writes versioned by the
								 *     caller-supplied update LSN (was a daemon
								 *     max+1 counter); mixed binaries must fail
								 *     the shm handshake, not store wrong versions;
								 * 10: REQUIRE_BRANCH opcode added;
								 * 9: CHECK_BRANCH opcode added;
								 * 8: READ_AT reports found-ness in ch->result;
								 * 7: walidx_get returns timeline-tagged PsWalRec */

/* Default logical page size (overridable via the daemon's --page-size). */
#define PS_DEFAULT_PAGE_SIZE	8192

/*
 * Transfer / I/O unit: the size of each channel's data buffer and the largest
 * amount of page data moved in one request.  Must be >= any supported page
 * size and a multiple of it.  This is the unit the transport/SPDK layer cares
 * about, independent of the engine's logical page size.
 */
#define PS_IO_UNIT			(256 * 1024)

/* Geometry */
#define PS_MAX_CHANNELS		128

/* Mailbox state (atomic uint32) */
#define PS_STATE_IDLE		0
#define PS_STATE_REQUEST	1
#define PS_STATE_DONE		2
#define PS_STATE_CANCELLING	3	/* daemon owns a deferred request during shutdown */

/* Shared-memory lifecycle.  The daemon keeps the magic invalid until the
 * store has recovered and all request workers exist, so a restart cannot be
 * mistaken for a ready daemon by a stale-header health check. */
#define PS_SHM_STARTING		0
#define PS_SHM_READY		1
#define PS_SHM_STOPPING		2

/* Frontend capabilities published in PsShmHeader.  The POSIX frontend owns
 * the fcntl-backed relation mailbox; the optional SPDK frontend deliberately
 * leaves this bit clear until it has an equivalent control path. */
#define PS_FRONTEND_CAP_RELATION_INSPECTION	(UINT32_C(1) << 0)
#define PS_FRONTEND_CAP_WAL_VACUUM (UINT32_C(1) << 9)

/* Operation codes */
typedef enum PsOpcode
{
	PS_OP_NONE = 0,
	PS_OP_CREATE,
	PS_OP_EXISTS,
	PS_OP_UNLINK,
	PS_OP_NBLOCKS,
	PS_OP_TRUNCATE,
	PS_OP_EXTEND,				/* write one page at blocknum (grow) */
	PS_OP_ZEROEXTEND,			/* grow by nblocks zero pages at blocknum */
	PS_OP_WRITEV,				/* write nblocks pages at blocknum from data */
	PS_OP_READV,				/* read nblocks pages at blocknum into data */
	PS_OP_IMMEDSYNC,
	PS_OP_READ_AT,				/* read 1 page at blocknum as-of req_lsn (COW) */
	PS_OP_CHECK_BRANCH,			/* validate timeline creation request, no mutation */
	PS_OP_REQUIRE_BRANCH,		/* require existing timeline ancestry metadata */
	PS_OP_CREATE_BRANCH,		/* create timeline from parent_timeline @ req_lsn */
	PS_OP_TIMELINE_INFO,		/* parent/fork metadata; result says has-parent;
								 * capable daemons return branch S in req_floor_lsn */
	PS_OP_WAL_APPEND,			/* append datalen WAL bytes at LSN req_lsn (timeline) */
	PS_OP_WAL_SIZE,				/* return end LSN of the timeline's WAL in req_lsn */
	PS_OP_WAL_READ,				/* read datalen WAL bytes from LSN req_lsn into data */
	PS_OP_WAL_INDEX_ADD,		/* record: WAL at req_lsn modifies (key, blocknum) */
	PS_OP_WAL_INDEX_ADD_BATCH,	/* nblocks PsWalIndexEntry records in data[] */
	PS_OP_WAL_INDEX_GET,		/* list record LSNs <= req_lsn for (key, blocknum) */
	PS_OP_WAL_INDEX_PROGRESS,	/* req_lsn=start, req_seq=end; 0/0 reads end */
	PS_OP_WAL_RETAIN_FLOOR,		/* out req_lsn: durable WAL retention floor (timeline) */
	PS_OP_ADMISSION_BARRIER,	/* out req_seq: sequence after prior mutations */
	PS_OP_RETENTION_PIN_RESERVE, /* allocate fence and atomically install pin */
	PS_OP_RETENTION_PIN_SET,	/* durable set/update; fields described below */
	PS_OP_RETENTION_PIN_DROP,	/* durable idempotent drop by owner key */
	PS_OP_RETENTION_PIN_GET,	/* enumerate by blocknum; nblocks = total count */
	PS_OP_RETENTION_PIN_LOOKUP,	/* atomic lookup by timeline/kind/owner id */
	PS_OP_RETENTION_FLOOR,		/* effective floor for parent_timeline resource */
	PS_OP_BEGIN_DELETE,			/* durable LIVE -> DELETING transition */
	PS_OP_TIMELINE_STATE,		/* return lifecycle state/incarnation */
	PS_OP_BLOCK_DEATH,			/* newest death of (key, blocknum) at/below req_lsn -> req_lsn */
	PS_OP_ARTIFACT_BEGIN,
	PS_OP_ARTIFACT_COMMIT,
	PS_OP_ARTIFACT_DROP,
	/* Optional, capability-negotiated current FSM read; never a data-page read. */
	PS_OP_READV_FSM,
	PS_OP_WAL_BASE_READ,		/* retained index-view base; no PAGE read grant */
	PS_OP_WAL_BASE_STATE,		/* base and lifecycle at the same index view */
	PS_OP_ARCHIVE_PROGRESS_SNAPSHOT, /* read-only; capability negotiated */
	PS_OP_ARCHIVE_PROGRESS_START, /* fenced, durable materializer attempt */
	PS_OP_ARCHIVE_PROGRESS_SAFE, /* consistency-checked replay feedback */
	PS_OP_ARCHIVE_PROGRESS_PREPARE, /* persist one fixed, not-yet-active candidate */
	PS_OP_ARCHIVE_PROGRESS_AUTHORIZED_SNAPSHOT, /* marker-checked current state */
	PS_OP_ARCHIVE_PROGRESS_FREEZE, /* writer-frozen original bound and cap */
	PS_OP_ARCHIVE_PROGRESS_ACTIVATE, /* activate only after segment flush proof */
	PS_OP_WAL_TIME_LOOKUP,		/* optional, verified branch WAL prefix */
	PS_OP_WAL_TIME_ADD,
	PS_OP_WAL_TIME_TRACK,		/* register a verified online snapshot */
	PS_OP_WAL_TIME_SOURCE,		/* active switch for the segment archiver */
	PS_OP_WAL_TIME_FLUSH,		/* checkpoint the sparse index after a scan */
	PS_OP_WAL_TIME_STATUS,		/* active prefix and checkpoint horizons */
} PsOpcode;

typedef enum PsTimelineState
{
	PS_TIMELINE_LIVE = 1,
	PS_TIMELINE_DELETING = 2,
	PS_TIMELINE_DELETED = 3,
} PsTimelineState;

/*
 * PS_OP_TIMELINE_STATE fails for a timeline the store has never defined and
 * when it cannot tell (poisoned timeline metadata, a refused request).  On
 * PS_STATUS_ERROR 'result' separates the two: a caller that reports absence
 * to an operator must not read an unhealthy store as "no such timeline".
 * Zero is what a daemon predating the distinction leaves there.
 */
#define PS_TIMELINE_STATE_UNDEFINED		0
#define PS_TIMELINE_STATE_UNAVAILABLE	UINT32_MAX

/*
 * PS_OP_BEGIN_DELETE on PS_STATUS_ERROR: 'result' says why, so a caller can
 * tell an ownership veto the operator can act on from a store that needs
 * repair.  Zero is what a daemon predating the distinction leaves there.
 */
typedef enum PsDeleteRefuseReason
{
	PS_DELETE_REFUSE_UNKNOWN = 0,
	PS_DELETE_REFUSE_INVALID,		/* undefined timeline, timeline 0, bad token */
	PS_DELETE_REFUSE_INCARNATION,	/* token names another incarnation, or DELETED */
	PS_DELETE_REFUSE_DESCENDANT,	/* a live or deleting descendant exists */
	PS_DELETE_REFUSE_OWNER,			/* a retention owner is registered */
	PS_DELETE_REFUSE_STORAGE,		/* the transition could not be made durable */
	PS_DELETE_REFUSE_UNAVAILABLE,	/* poisoned timeline metadata */
} PsDeleteRefuseReason;

/* Status codes */
#define PS_STATUS_OK		0
#define PS_STATUS_ERROR		1
#define PS_STATUS_STALE		2	/* fenced by a newer owner generation */

/*
 * Object class of a stored key.  Almost everything is a relation fork page
 * (PS_KLASS_RELATION); the discriminator lets non-relation cluster state -- SLRU
 * banks (clog/multixact/...), the control file, etc. -- share the same key space,
 * indexes, segments, layers and cache, distinguished only by klass.  Relation
 * keys carry PS_KLASS_RELATION (0), so existing behavior is unchanged.  Future
 * classes reinterpret the spc/db/rel/fork fields as that class needs (e.g. an
 * SLRU encodes its bank/segment there).
 */
typedef enum PsObjClass
{
	PS_KLASS_RELATION = 0,		/* a relation fork's page (spc/db/rel/fork) */
	PS_KLASS_SLRU = 1,			/* an SLRU seed-snapshot page (clean as-of a
								 * proven cutoff; branch seeding reads these) */
	PS_KLASS_CONTROL = 2,		/* pg_control / cluster control state */
	PS_KLASS_SLRU_LIVE = 3,		/* a live-mirrored SLRU page image (newest
								 * flushed bytes, contents bounded by the
								 * version LSN; never a seed base) */
	PS_KLASS_SLRU_TOMB = 4,		/* an SLRU truncation tombstone: block 0
								 * carries the cutoff page number (int64),
								 * versioned by the truncation LSN; pages
								 * below the cutoff are dead at/after it */
	PS_KLASS_SLRU_WM = 5,		/* the SLRU mirror visibility watermark:
								 * block 0 of object 0, versioned by (and
								 * carrying) the watermark LSN; readers on
								 * other computes trust the live mirror up
								 * to the newest one and no further */
	PS_KLASS_READER_SNAPSHOT = 6, /* exact-R running-XID snapshot artifacts */
	PS_KLASS_ARTIFACT = 7, /* lifecycle records; forkNum names the data class */
} PsObjClass;

/* Version-neutral object identity (relation forks: mirrors PageStoreRelKey). */
typedef struct PsKey
{
	uint32_t	spcOid;
	uint32_t	dbOid;
	uint32_t	relNumber;
	int32_t		forkNum;
	uint32_t	klass;			/* PsObjClass; 0 = relation (default) */
} PsKey;

/* The inspection mailbox is deliberately not a PsChannel.  It is a private,
 * one-request-at-a-time control slot and can never consume or contend for an
 * ordinary PostgreSQL I/O channel. */
#define PS_INSPECTION_RELATION_MAX_FORKS	4
#define PS_INSPECTION_STATE_IDLE		0
#define PS_INSPECTION_STATE_REQUEST	1
#define PS_INSPECTION_STATE_BUSY		2
#define PS_INSPECTION_STATE_DONE		3

/* Byte zero serializes initialization and the complete inspector
 * transaction; byte one is the daemon's process-lifetime lease. */
#define PS_INSPECTION_CLIENT_LOCK_BYTE	0
#define PS_INSPECTION_DAEMON_LOCK_BYTE	1

typedef enum PsInspectionOpcode
{
	PS_INSPECT_NONE = 0,
	PS_INSPECT_RELATION = 1
} PsInspectionOpcode;

typedef struct PsInspectionFork
{
	int32_t		fork_num;
	uint32_t	nblocks;
} PsInspectionFork;

/* selected_version is intentionally unavailable.  A relation consists of
 * multiple independently versioned forks and the current core has no single
 * durable version identity that covers the aggregate.  The explicit
 * availability bit prevents clients from treating the numeric field as real. */
typedef struct PsInspectionRelationResult
{
	uint32_t	exists;
	uint32_t	fork_count;
	uint32_t	selected_version_available;
	uint32_t	reserved;
	uint64_t	selected_version;
	PsInspectionFork forks[PS_INSPECTION_RELATION_MAX_FORKS];
} PsInspectionRelationResult;

typedef struct PsInspectionRequest
{
	uint32_t	state;			/* atomic: PS_INSPECTION_STATE_* */
	uint32_t	protocol_version;
	uint32_t	opcode;
	uint32_t	status;
	uint64_t	request_generation;
	uint64_t	daemon_instance;
	uint64_t	deadline_ns;
	uint32_t	timeline;
	uint32_t	reserved;
	uint64_t	expected_incarnation;
	uint64_t	lsn;
	PsKey		key;
	PsInspectionRelationResult relation;
} PsInspectionRequest;

/*
 * A per-page WAL-index record: one WAL record that touched the page, tagged with
 * the timeline it lives on.  walidx_get returns these in ascending LSN order,
 * merging a branch's records with its ancestors' (the timeline tag tells a reader
 * which timeline's shipped WAL to fetch each record from -- the cross-branch
 * store-served read path).
 */
typedef struct PsWalRec
{
	uint64_t	lsn;			/* record start LSN (ReadRecPtr) */
	uint64_t	end_lsn;		/* record end LSN; zero for legacy unknown */
	uint32_t	timeline;		/* source timeline the record lives on */
	uint32_t	flags;			/* PS_WAL_INDEX_FLAG_* */
} PsWalRec;

#define PS_WAL_INDEX_FLAG_KNOWN	(1u << 0)
#define PS_WAL_INDEX_FLAG_FPI	(1u << 1)
#define PS_WAL_INDEX_FLAG_MASK	(PS_WAL_INDEX_FLAG_KNOWN | PS_WAL_INDEX_FLAG_FPI)

typedef struct PsWalIndexEntry
{
	PsKey		key;
	uint32_t	block;
	uint32_t	flags;			/* PS_WAL_INDEX_FLAG_* */
	uint64_t	lsn;
	uint64_t	end_lsn;		/* record EndRecPtr; zero for legacy unknown */
} PsWalIndexEntry;

#define PS_BRANCH_RESULT_NEW (1u << 0)
#define PS_BRANCH_RESULT_FINITE (1u << 1)
#define PS_BRANCH_REFUSE_UNPROVEN_RETRY (1u << 2)
/* Exact magic, never a reused boolean is_redo value. */
#define PS_BRANCH_R2_PROVEN UINT32_C(0x52325042)
/* CHECK_BRANCH or CREATE_BRANCH with a live sibling edge. blocknum names
 * the sibling and req_floor_lsn supplies its exact incarnation. */
#define PS_BRANCH_REUSE_BASE UINT32_C(0x52425553)
/* Seal an existing finite branch to an immutable parent WAL interval.
 * req_lsn is the physical fork, req_floor_lsn the retained segment start,
 * and data contains the exclusive uint64_t end. */
#define PS_BRANCH_SHARE_WAL UINT32_C(0x5348574c)
#define PS_FRONTEND_CAP_SHARED_WAL (UINT32_C(1) << 11)
/* BEGIN_DELETE for an unused history snapshot only. req_seq fences the
 * child, req_floor_lsn the parent, req_lsn the sealed page and WAL cut. */
#define PS_RETIRE_HISTORY UINT32_C(0x48524554)
#define PS_FRONTEND_CAP_RETIRE_HISTORY (UINT32_C(1) << 12)
#define PS_FRONTEND_CAP_WAL_TIME_INDEX (UINT32_C(1) << 13)
#define PS_FRONTEND_CAP_WAL_TIME_ARCHIVE (UINT32_C(1) << 14)
#define PS_FRONTEND_CAP_WAL_TIME_STATUS (UINT32_C(1) << 15)
#define PS_FRONTEND_CAP_REUSE_BASE (UINT32_C(1) << 10)
#define PS_FRONTEND_CAP_BRANCH_SEQ (UINT32_C(1) << 1)
#define PS_FRONTEND_CAP_ATOMIC_PINS (UINT32_C(1) << 2)
#define PS_FRONTEND_CAP_FSM_RESET (UINT32_C(1) << 3)
#define PS_FRONTEND_CAP_WAL_BASE (UINT32_C(1) << 4)
#define PS_FRONTEND_CAP_WAL_BASE_STATE (UINT32_C(1) << 5)
#define PS_FRONTEND_CAP_BRANCH_REDO_READ (UINT32_C(1) << 6)
#define PS_FRONTEND_CAP_ARCHIVE_PROGRESS_SNAPSHOT (UINT32_C(1) << 7)
#define PS_FRONTEND_CAP_ARCHIVE_PROGRESS_COORDINATION (UINT32_C(1) << 8)

/*
 * Optional branch WAL index. Both operations name a live timeline and
 * incarnation in the channel. ADD is sent by the trusted PostgreSQL WAL
 * decoder after verifying the entire prefix from the snapshot switch.
 * LOOKUP sets end_lsn and max_time to inclusive upper bounds (INT64_MAX
 * for an exact LSN scan). result = 1 returns a matching point in data.
 * TRACK and FLUSH use only system_id, switch_lsn and fork_lsn. SOURCE
 * supplies system_id and the completed segment end and returns the
 * tracked switch and fork if there is work. All three are optional under
 * WAL_TIME_ARCHIVE. STATUS takes system_id and returns the raw shipped end in
 * req_lsn and the saved end in req_seq (zero if unsaved). If result is 1,
 * data names the retained base and its indexed end, initially the fork.
 * Times are signed microseconds since the PostgreSQL epoch.
 */
typedef struct PsWalTimePoint
{
	uint64_t	system_id;
	uint64_t	switch_lsn;
	uint64_t	fork_lsn;
	uint64_t	start_lsn;
	uint64_t	end_lsn;
	int64_t		max_time;		/* running maximum, INT64_MIN before first xact */
} PsWalTimePoint;

/* Fixed payloads for the optional archive-progress mutation operations. */
typedef struct PsArchiveProgressStartRequest
{
	uint64_t expected_attempt;
	uint64_t nonce_hi;
	uint64_t nonce_lo;
	uint64_t marker;
	uint64_t incarnation;
} PsArchiveProgressStartRequest;

typedef struct PsArchiveProgressSafeRequest
{
	uint64_t incarnation;
	uint64_t attempt;
	uint64_t marker;
	uint64_t safe_lsn;
} PsArchiveProgressSafeRequest;

typedef struct PsArchiveProgressFreezeRequest
{
	uint64_t incarnation;
	uint64_t attempt;
	uint64_t marker;
	uint64_t original_limit;
	uint64_t max_extra;
} PsArchiveProgressFreezeRequest;

typedef struct PsArchiveProgressPrepareRequest
{
	uint64_t incarnation;
	uint64_t attempt;
	uint64_t marker;
	uint64_t target;
	uint64_t target_end;
	uint32_t candidate_wal_tli;
	uint32_t reserved;
} PsArchiveProgressPrepareRequest;

#define PS_ARCHIVE_PROGRESS_START_REPLAYED 1u
/* READV only: a startup-process page read during branch crash recovery. */
#define PS_READ_BRANCH_REDO UINT32_C(0x42525244)
#define PS_WAL_BASE_VIEW_UNREGISTERED 1u
#define PS_BARRIER_REGISTER UINT32_C(0x50494e35)
/* PS_OP_ADMISSION_BARRIER error: checkpoint WAL-index history is gone. */
#define PS_BARRIER_RECLAIMED UINT32_C(1)
#define PS_ARTIFACT_BEGIN_CAPPED_READ UINT32_C(0x43415035)
/* WRITEV/EXTEND: the materializer marks recovery-floor writes with this value.
 * For relation pages req_lsn is the current replay position while recovery is
 * active, or zero after promotion; it is not the page version. */
#define PS_WRITE_REPLAY_FLOOR UINT32_C(0x52464c52)

/* Retention owners are intentionally few: structural branch pins are derived
 * from timeline metadata instead of duplicated in this mutable registry. */
typedef enum PsRetentionOwnerKind
{
	PS_RETENTION_OWNER_READER = 1,
	PS_RETENTION_OWNER_MATERIALIZER = 2,
	PS_RETENTION_OWNER_CONFIGURED = 3,
	/* Daemon-owned checkpoint artifacts; never mutable through client IPC. */
	PS_RETENTION_OWNER_CHECKPOINT_FENCE = 4,
} PsRetentionOwnerKind;

typedef enum PsRetentionResource
{
	PS_RETENTION_RESOURCE_PAGE_HISTORY = 1u << 0,
	PS_RETENTION_RESOURCE_WAL = 1u << 1,
	PS_RETENTION_RESOURCE_WAL_INDEX = 1u << 2,
	PS_RETENTION_RESOURCE_ALL = (1u << 3) - 1,
} PsRetentionResource;

/* Stable owner key = (timeline, owner_kind, owner_id); SET replaces its value
 * only at the current or a newer generation.  Controllers allocate owner_id
 * durably and increment generation on logical-owner takeover.  Generation 0
 * is reserved for records written by the version-26 protocol.
 *
 * IPC uses timeline/req_seq as the key, blocknum as owner_kind,
 * parent_timeline as resources, old_nblocks as generation, req_lsn as lsn,
 * and nblocks/pad1 as the low/high halves of admission_seq.  GET keeps
 * nblocks for the result count and returns admission_seq in data[0..7].
 */
typedef struct PsRetentionPin
{
	uint32_t	timeline;
	uint32_t	owner_kind;
	uint32_t	resources;
	uint32_t	generation;
	uint64_t	owner_id;
	uint64_t	lsn;
	uint64_t	admission_seq;
} PsRetentionPin;

/* RETENTION_PIN_GET returns the pin's fence and the registry mutation epoch.
 * A caller sends its prior epoch in req_lsn; PS_STATUS_STALE means it must
 * restart enumeration from index zero. */
typedef struct PsRetentionGetResult
{
	uint64_t	admission_seq;
	uint64_t	mutation_epoch;
} PsRetentionGetResult;

/* Shared hash helper for key routing.  FNV-1a over bytes keeps this cheap and
 * stable enough for shard selection, and it is reused for client+daemon key->shard.
 */
static inline uint32_t
ps_fnv1a32(const void *data, size_t n)
{
	const unsigned char *p = (const unsigned char *) data;
	uint32_t		h = 2166136261u;

	for (size_t i = 0; i < n; i++)
	{
		h ^= p[i];
		h *= 16777619u;
	}
	return h;
}

/* Shard this key belongs to; timeline/block must not be involved in routing so
 * READV/WRITEV stay on one shard for a single relation.  nshards=0 means 1.
 */
static inline uint32_t
ps_key_shard(const PsKey *key, uint32_t nshards)
{
	if (nshards <= 1)
		return 0;
	if (key->klass == PS_KLASS_ARTIFACT)
	{
		PsKey data = *key;

		data.klass = (uint32_t) key->forkNum;
		data.forkNum = 0;
		return ps_fnv1a32(&data, sizeof(data)) % nshards;
	}
	return ps_fnv1a32(key, sizeof(*key)) % nshards;
}

/* PS_OP_WAL_BASE_STATE response: this header followed by page_size bytes.
 * The lifecycle answers and durable base use one registered finite index cap.
 * A successful request may have found == 0 while nblocks still proves a
 * zero-extended block live. Unknown views are errors, never empty answers. */
typedef struct PsWalBaseState
{
	uint64_t version_lsn;
	uint64_t version_seq;
	uint64_t death_lsn;
	uint64_t death_seq;
	uint32_t nblocks;
	uint32_t found;
} PsWalBaseState;

/* One channel = one backend's mailbox. */
typedef struct PsChannel
{
	uint64_t	claimed;		/* 0 free, 1 legacy, 2 abandoned; else generation/PID */
	uint32_t	state;			/* atomic: PS_STATE_* */

	/* request */
	uint32_t	opcode;
	uint32_t	is_redo;
	uint32_t	skip_fsync;
	uint32_t	blocknum;
	uint32_t	nblocks;		/* WAL_INDEX_GET: optional result-page limit */
	uint32_t	old_nblocks;		/* RETENTION_PIN_{SET,DROP}: generation;
								 * recovery proof refusal: failed WRITEV index */
	uint32_t	timeline;		/* timeline this op targets (0 = main) */
	uint32_t	parent_timeline;	/* CREATE_BRANCH parent; WAL_INDEX_GET cursor
								 * timeline; artifact BEGIN/COMMIT/DROP/WRITE:
								 * PS_ARTIFACT_REQ_SUPERSEDABLE or 0 */
	uint32_t	datalen;		/* WAL_APPEND: number of WAL bytes in data[] */
	uint32_t	pad1;			/* WAL_INDEX_GET: cursor is present */
	uint64_t	req_lsn;		/* READ_AT/WAL_APPEND: LSN; WAL_SIZE: out end LSN */
	uint64_t	req_floor_lsn; /* unstamped metadata placement lower bound */
	uint64_t	req_seq;		/* admission sequence; WAL_INDEX_GET cursor LSN */
	uint64_t	incarnation;	/* expected timeline incarnation; 0 = legacy inc-1 */
	uint64_t	request_generation;	/* monotonically advances for every published request */
	PsKey		key;

	/* result */
	uint32_t	status;
	uint32_t	result;			/* NBLOCKS -> count; EXISTS -> 0/1;
								 * ARTIFACT_BEGIN/COMMIT/DROP error -> the
								 * refusal reason (PsArtifactRefuseReason,
								 * pagestore_artifact_format.h; append-only);
								 * EXTEND/WRITEV error on an SLRU/reader-
								 * artifact klass -> the same refusal reason;
								 * relation recovery proof refusal -> its reason */
	uint32_t	shard;			/* key-owner shard for this request */

	/* payload: up to PS_IO_UNIT bytes (io_unit / page_size pages) */
	unsigned char data[PS_IO_UNIT];
} PsChannel;

/*
 * An automatic generation (the checkpoint-driven reader snapshot) marks its
 * artifact requests with this value in parent_timeline.  A refusal because
 * the generation's LSN is below the page-reclaimed frontier and unfenced then
 * means a newer checkpoint already superseded it -- no reader can pin that
 * generation any more -- so the daemon logs it as superseded rather than as
 * a refused artifact operation.  The client still receives the refusal and
 * its reason; every other refusal and every unmarked request is unchanged.
 */
#define PS_ARTIFACT_REQ_SUPERSEDABLE	0x53555044u	/* "SUPD" */

/* The generation is written before the release that publishes REQUEST and is
 * never reset when a channel is reclaimed.  A zero value is the initial
 * generation; wrapping skips zero so a stale zero-initialized channel cannot
 * alias a later request. */
static inline uint64_t
ps_request_generation_next(PsChannel *ch)
{
	uint64_t generation = ch->request_generation + 1;

	if (generation == 0)
		generation = 1;
	ch->request_generation = generation;
	return generation;
}

/* Block 2 of the mirrored control object maps checkpoint redo to the global
 * store-admission sequence that freezes same-LSN page/fork history. */
#define PS_ADMISSION_FENCE_MAGIC	0x434e4641 /* "AFNC" */
#define PS_ADMISSION_FENCE_VERSION	1

typedef struct PsAdmissionFence
{
	uint32_t	magic;
	uint32_t	version;
	uint64_t	redo_lsn;
	uint64_t	admission_seq;
} PsAdmissionFence;

/* A controller snapshot is copied under backpressure_metrics_seq.  The
 * fields themselves are deliberately plain integers: inspectors use the
 * surrounding seqlock and daemon writers use the acquire/release helpers. */
typedef struct PsBackpressureMetrics
{
	uint64_t	lag_bytes;
	uint64_t	high_water_bytes;
	uint64_t	catchup_bytes;
	uint32_t	throttled;
	uint32_t	reserved;
	uint64_t	throttle_enters;
	uint64_t	throttle_exits;
	uint64_t	foreground_wait_ns;
} PsBackpressureMetrics;

#define PS_INSPECTION_MAX_TIMELINES	1024

/* One immutable timeline entry in the diagnostic publication.  `defined` is
 * an internal presence bit; inspectors expose only the three contract fields.
 * The signed parent makes the root's -1 unambiguous. */
typedef struct PsInspectionTimeline
{
	int64_t		parent_timeline;
	uint64_t	fork_lsn;
	uint64_t	retained_horizon;
	uint32_t	defined;
	uint32_t	reserved;
} PsInspectionTimeline;

/* A bounded runtime diagnostic snapshot.  Writers publish the complete
 * structure under inspection_metrics_seq; readers never inspect live core
 * state or claim a channel.  Plain fields are intentional: the sequence is
 * the coherence mechanism for this private protocol object. */
typedef struct PsInspectionMetrics
{
	uint64_t	timeline_count;
	uint64_t	live_timelines;
	uint64_t	deleting_timelines;
	uint64_t	deleted_timelines;
	uint32_t	metadata_poisoned;
	uint32_t	reserved1;

	uint64_t	layer_count;
	uint64_t	deleting_layers;
	uint64_t	local_layers;
	uint64_t	remote_durable_layers;
	uint32_t	manifest_poisoned;
	uint32_t	reserved2;

	uint64_t	page_debt_segments;
	uint64_t	gc_deleting_layers;
	uint64_t	remote_cleanup_pending;
	uint32_t	forkmeta_pending;
	uint32_t	page_debt_unavailable;

	uint64_t	owner_count;
	uint64_t	page_history_owners;
	uint64_t	wal_owners;
	uint64_t	wal_index_owners;
	uint64_t	max_generation;
	uint32_t	retention_poisoned;
	uint32_t	reserved4;
	uint32_t	forkmeta_poisoned;
	uint32_t	reserved5;

	PsInspectionTimeline timeline_entries[PS_INSPECTION_MAX_TIMELINES];
} PsInspectionMetrics;

/* Independent, process-lifetime diagnostic counters. A conflict may change
 * more than one field; readers must not add the reasons as exclusive events. */
typedef struct PsCompactionMetrics
{
	uint64_t prune_snapshot_conflicts;
	uint64_t prune_admission_changed;
	uint64_t prune_relation_page_admission_observed;
	uint64_t prune_relation_page_same_shard_observed;
	uint64_t prune_relation_page_other_shard_observed;
	uint64_t prune_retention_changed;
	uint64_t prune_timeline_changed;
	uint64_t prune_floor_changed;
	uint64_t prune_layer_count_changed;
	uint64_t prune_manifest_poisoned;
	uint64_t prune_state_unavailable;
	uint64_t prune_descriptor_rejected;
	uint64_t bounded_merge_conflicts;
	uint64_t legacy_gather_conflicts;
	uint64_t legacy_output_conflicts;
	uint64_t locked_fallback_attempts;
	uint64_t locked_fallback_ns;
	uint64_t locked_fallback_max_ns;
	uint64_t locked_fallback_clock_errors;
	uint64_t locked_fallback_active_since_ns;
	uint64_t locked_fallback_active_timeline;
	uint64_t locked_fallback_active_shard;
} PsCompactionMetrics;

typedef enum PsControlRetirementReason
{
	PS_CONTROL_RETIRE_NONE = 0,
	PS_CONTROL_RETIRE_QUEUED,
	PS_CONTROL_RETIRE_DEFERRED,
	PS_CONTROL_RETIRE_INCOMPLETE,
	PS_CONTROL_RETIRE_CHECKPOINT,
	PS_CONTROL_RETIRE_EXACT_REDO,
	PS_CONTROL_RETIRE_PIN,
	PS_CONTROL_RETIRE_BRANCH,
	PS_CONTROL_RETIRE_ARTIFACT,
	PS_CONTROL_RETIRE_RETIRED
} PsControlRetirementReason;

/* A sampled, verified blocker for one WAL timeline.  A short-circuited
 * proof identifies one blocking note; it does not compute the full floor. */
typedef struct PsControlRetirementStatus
{
	uint64_t	seq;
	uint64_t	note_lsn;
	uint64_t	note_admission_seq;
	uint64_t	redo_lsn;
	uint64_t	dependency_lsn;
	uint64_t	owner_id;
	uint32_t	note_timeline;
	uint32_t	dependency_timeline;
	uint32_t	owner_kind;
	uint32_t	reason;
} PsControlRetirementStatus;

/* requested is a client-written monotonic ticket. All other fields belong
 * to the single maintenance thread. DONE acknowledges an attempted pass,
 * including no-progress passes. It never certifies that all WAL is obsolete. */
typedef struct PsWalVacuum
{
	uint64_t requested;
	uint64_t completed;
	uint64_t passes;
	uint64_t manual_passes;
	uint64_t prefix_reclaims;
	uint64_t frontier_advance_bytes;
	uint64_t control_turns;
	uint64_t no_progress_passes;
	uint64_t last_result; /* 0: attempted; 1: unavailable/poisoned */
} PsWalVacuum;

typedef struct PsShmHeader
{
	uint32_t	magic;
	uint32_t	version;
	uint32_t	page_size;		/* logical page size negotiated with engine */
	uint32_t	io_unit;		/* == PS_IO_UNIT */
	uint32_t	nchannels;
	uint32_t	nshards;		/* channel pools = channel index mod nshards */
	uint32_t	admission_fence_owner; /* PID owning the pending checkpoint gate */
	uint64_t	channel_stride;
	uint64_t	channels_off;
	uint64_t	admission_fence_epoch; /* monotonically identifies gate attempts */
	uint64_t	admission_pending_epoch; /* 0, or the currently active gate */
	uint64_t	admission_pending_lsn; /* relation mutations <= this LSN defer */
	uint64_t	wal_index_pending_bytes; /* shipped WAL not durably indexed */
	uint32_t	wal_index_lagging_timelines;
	uint32_t	startup_state; /* atomic: PS_SHM_{STARTING,READY,STOPPING} */
	uint32_t	frontend_capabilities; /* PS_FRONTEND_CAP_* */
	uint32_t	reserved_frontend;
	uint64_t	page_prune_metrics_seq;
	uint64_t	page_prune_compactions;
	uint64_t	page_prune_versions_scanned;
	uint64_t	page_prune_versions_kept;
	uint64_t	page_prune_versions_deleted;
	uint64_t	backpressure_metrics_seq;
	PsBackpressureMetrics page_backpressure;
	PsBackpressureMetrics wal_backpressure;
	PsBackpressureMetrics walidx_backpressure;
	PsBackpressureMetrics forkmeta_backpressure;
	uint64_t	daemon_instance;	/* nonzero generation for this daemon boot */
	uint64_t	inspection_metrics_seq;
	PsInspectionMetrics inspection;
	PsInspectionRequest inspection_request;
	PsCompactionMetrics compaction;
	PsWalVacuum wal_vacuum;
	uint32_t	channel_owner_generation;
	uint64_t	channel_pidns_dev;
	uint64_t	channel_pidns_ino;
	PsControlRetirementStatus control_retirement[PS_INSPECTION_MAX_TIMELINES];
} PsShmHeader;

#define PS_CHANNELS_OFF		(((sizeof(PsShmHeader) + 63) / 64) * 64)
#define PS_CHANNEL_STRIDE	(((sizeof(PsChannel) + 63) / 64) * 64)
#define PS_SHM_SIZE			\
	(PS_CHANNELS_OFF + (uint64_t) PS_MAX_CHANNELS * PS_CHANNEL_STRIDE)

static inline PsChannel *
ps_channel(void *shm_base, uint32_t idx)
{
	return (PsChannel *) ((unsigned char *) shm_base + PS_CHANNELS_OFF +
						  (uint64_t) idx * PS_CHANNEL_STRIDE);
}

/* Byte offset of a channel's data[] region within the shm object. */
static inline uint64_t
ps_channel_data_offset(uint32_t idx)
{
	return PS_CHANNELS_OFF + (uint64_t) idx * PS_CHANNEL_STRIDE +
		offsetof(PsChannel, data);
}

/* --- atomic helpers (acquire/release) ---------------------------------- */

static inline uint32_t
ps_load_acquire(volatile uint32_t *p)
{
	return __atomic_load_n(p, __ATOMIC_ACQUIRE);
}

static inline void
ps_store_release(volatile uint32_t *p, uint32_t v)
{
	__atomic_store_n(p, v, __ATOMIC_RELEASE);
}

static inline int
ps_cas(volatile uint32_t *p, uint32_t expected, uint32_t desired)
{
	return __atomic_compare_exchange_n(p, &expected, desired, 0,
									   __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE);
}

static inline uint64_t
ps_load_acquire_u64(volatile uint64_t *p)
{
	return __atomic_load_n(p, __ATOMIC_ACQUIRE);
}

static inline void
ps_store_release_u64(volatile uint64_t *p, uint64_t v)
{
	__atomic_store_n(p, v, __ATOMIC_RELEASE);
}

static inline uint64_t
ps_fetch_add_u64(volatile uint64_t *p, uint64_t v)
{
	return __atomic_fetch_add(p, v, __ATOMIC_ACQ_REL);
}

static inline uint64_t
ps_saturating_add_u64(uint64_t a, uint64_t b)
{
	return UINT64_MAX - a < b ? UINT64_MAX : a + b;
}

static inline int
ps_cas_u64(volatile uint64_t *p, uint64_t expected, uint64_t desired)
{
	return __atomic_compare_exchange_n(p, &expected, desired, 0,
									   __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE);
}

#endif							/* PAGESTORE_IPC_H */
