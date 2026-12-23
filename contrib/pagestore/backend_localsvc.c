/*-------------------------------------------------------------------------
 *
 * backend_localsvc.c
 *	  "localsvc" storage backend: forwards every operation to a separate
 *	  pagestore daemon over a shared-memory mailbox.
 *
 * This is the first backend that takes I/O out of the PostgreSQL process: the
 * backend never opens the data files.  It attaches the daemon's shared-memory
 * segment, claims a private channel, and for each operation posts a request
 * into the channel and busy-waits for the daemon to complete it.  The daemon
 * performs the real storage I/O.
 *
 * Page data crosses the boundary through the channel's data buffer (one copy
 * each way).  For reads on the AIO path, fetch_to_fd() has the daemon place
 * the pages into that buffer and hands the shared-memory fd + offset back to
 * the shim, which issues a normal AIO readv from it -- so PostgreSQL's
 * read-completion machinery runs unmodified.
 *
 * Requires io_method=sync (the AIO read is performed inline by the issuing
 * backend; IO workers would not share this backend's shm fd).
 *
 * src/../contrib/pagestore/backend_localsvc.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "pagestore_artifact_format.h"
#include "pagestore_archive_progress_format.h"

#include "storage/bufpage.h"

#include <fcntl.h>
#include <sys/mman.h>
#include <time.h>
#include <unistd.h>

#include "access/xact.h"
#include "access/xlog.h"
#include "access/xlogrecovery.h"
#include "executor/executor.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "pagestore_backend.h"
#include "tcop/utility.h"
#include "cpgd_client.h"
#include "storage/bufmgr.h"
#include "storage/ipc.h"
#include "utils/guc.h"

/* GUC: endpoint of the cpgd daemon (unix:///path, /path, tcp://host:port) */
static char *localsvc_endpoint = NULL;

/* Legacy GUC alias kept for backwards compatibility; mapped to UDS socket */
static char *localsvc_shm_name = NULL;

static const char *
ls_effective_endpoint(void)
{
	if (localsvc_endpoint != NULL && localsvc_endpoint[0] != '\0')
		return localsvc_endpoint;
	return localsvc_shm_name;
}

/* GUC: timeline this backend reads/writes on (0 = main; >0 = a branch) */
static int	localsvc_timeline = 0;

/*
 * GUC: pin every store relation read at this LSN and refuse store writes --
 * the compute becomes a PINNED READER of its timeline's history
 * (READ_CONSISTENCY_DESIGN.md increment 1).  Empty/unset = a normal writer.
 * The horizon of choice is the redo pointer of a durably mirrored checkpoint;
 * its control fence supplies the matching admission sequence that excludes
 * writes accepted later at the same LSN.
 */
static char *localsvc_read_lsn_str = NULL;
static uint64 localsvc_read_lsn = 0;
static uint64 localsvc_recovery_read_floor;
/* Automatic-generation artifact mode; see pagestore_localsvc_artifact_supersedable(). */
static bool localsvc_artifact_supersedable = false;
static bool localsvc_artifact_superseded = false;
static uint64 localsvc_read_seq = 0;
static bool localsvc_read_seq_loaded = false;
static uint32 localsvc_read_epoch = 0;

static bool
ls_check_read_lsn(char **newval, void **extra, GucSource source)
{
	uint32		hi,
				lo;

	int			consumed = 0;

	if (*newval == NULL || **newval == '\0')
		return true;
	/* require the whole string to parse: a trailing typo must not silently
	 * pin the reader at a different horizon than configured */
	if (sscanf(*newval, "%X/%X%n", &hi, &lo, &consumed) != 2 ||
		(*newval)[consumed] != '\0')
	{
		GUC_check_errdetail("Expected a WAL LSN like \"0/1A2B3C4D\".");
		return false;
	}
	return true;
}

static void
ls_assign_read_lsn(const char *newval, void *extra)
{
	uint32		hi = 0,
				lo = 0;
	int			consumed = 0;

	if (newval && *newval &&
		sscanf(newval, "%X/%X%n", &hi, &lo, &consumed) == 2 &&
		newval[consumed] == '\0')
		localsvc_read_lsn = ((uint64) hi << 32) | lo;
	else
		localsvc_read_lsn = 0;
	localsvc_read_seq = 0;
	localsvc_read_seq_loaded = false;
	localsvc_read_epoch = localsvc_read_lsn != 0 ? 1 : 0;
}

/* Refuse a store mutation on a pinned reader. */
static void
ls_reject_pinned_write(const char *op)
{
	ereport(ERROR,
			(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
			 errmsg("pagestore: %s refused: this compute is a pinned reader (pagestore.read_lsn)", op)));
}

/* per-backend connection & private AIO read buffer state (zero daemon SHM) */
static CpgdClient ls_client = { .fd = -1, .use_crc32c = 1 };
static PsChannel *ls_rpc_ch = NULL;
static int	ls_readbuf_fd = -1;
static unsigned char *ls_readbuf = NULL;
static pid_t ls_attach_pid = 0;
static bool ls_exit_registered = false;
static uint32 ls_nshards = 1;
/* Bound once by the postmaster from the durable branch/reader manifest. */
#define LS_MAX_TIMELINES	1024
static uint64	localsvc_bound_incarnation[LS_MAX_TIMELINES];
static bool	localsvc_incarnation_bound[LS_MAX_TIMELINES];
/* Validated branch cut, inherited by children with the immutable binding. */
static uint64	localsvc_checkpoint_floor[LS_MAX_TIMELINES];

/* max logical pages that fit in one transfer (io_unit) for this engine */
#define LS_MAX_PAGES_PER_OP		(PS_IO_UNIT / BLCKSZ)

static int
ls_interrupt_check(void *arg)
{
	(void) arg;
	return (InterruptHoldoffCount == 0 && CritSectionCount == 0 &&
			(ProcDiePending || QueryCancelPending)) ? 1 : 0;
}

static void
ls_detach(int code, Datum arg)
{
	cpgd_client_close(&ls_client);
	if (ls_readbuf != NULL && ls_readbuf != MAP_FAILED)
	{
		munmap(ls_readbuf, PS_IO_UNIT);
		ls_readbuf = NULL;
	}
	if (ls_readbuf_fd >= 0)
	{
		close(ls_readbuf_fd);
		ls_readbuf_fd = -1;
	}
	ls_attach_pid = 0;
}

void
pagestore_localsvc_detach(void)
{
	ls_detach(0, (Datum) 0);
}

static void
ls_ensure_readbuf(void)
{
	int			fd = -1;
	void	   *mem;

	if (ls_readbuf_fd >= 0 && ls_readbuf != NULL)
		return;

#ifdef __linux__
	fd = memfd_create("pagestore_readbuf", MFD_CLOEXEC);
#endif
	if (fd < 0)
	{
		char		tmpl[] = "/tmp/pg-pagestore-readbuf-XXXXXX";

		fd = mkstemp(tmpl);
		if (fd >= 0)
		{
			(void) unlink(tmpl);
			(void) fcntl(fd, F_SETFD, FD_CLOEXEC);
		}
	}
	if (fd < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("pagestore localsvc could not create private read buffer: %m")));
	if (ftruncate(fd, PS_IO_UNIT) != 0)
	{
		int			saved = errno;

		close(fd);
		errno = saved;
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("pagestore localsvc could not size private read buffer: %m")));
	}
	mem = mmap(NULL, PS_IO_UNIT, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
	if (mem == MAP_FAILED)
	{
		int			saved = errno;

		close(fd);
		errno = saved;
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("pagestore localsvc could not mmap private read buffer: %m")));
	}
	ls_readbuf_fd = fd;
	ls_readbuf = (unsigned char *) mem;
}

static void
ls_attach(void)
{
	const char *endpoint;
	char		errbuf[256];

	if (ls_attach_pid != 0 && ls_attach_pid != getpid())
	{
		ls_detach(0, (Datum) 0);
		ls_exit_registered = false;
	}
	if (ls_client.fd >= 0)
		return;

	endpoint = ls_effective_endpoint();
	cpgd_client_init(&ls_client);
	if (cpgd_client_connect(&ls_client, endpoint, BLCKSZ, 0,
							60000, ls_interrupt_check, NULL,
							errbuf, sizeof(errbuf)) != 0)
	{
		if (errno == EINTR)
			CHECK_FOR_INTERRUPTS();
		ereport(ERROR,
				(errmsg("pagestore localsvc could not connect to cpgd endpoint \"%s\"",
						endpoint ? endpoint : ""),
				 errdetail("%s", errbuf),
				 errhint("Is the cpgd daemon running?")));
	}
	if ((ls_client.frontend_capabilities & PS_FRONTEND_CAP_ATOMIC_PINS) == 0)
	{
		cpgd_client_close(&ls_client);
		ereport(ERROR,
				(errmsg("pagestore localsvc: daemon lacks atomic pin capability")));
	}

	if (ls_rpc_ch == NULL)
	{
		ls_rpc_ch = (PsChannel *) calloc(1, sizeof(PsChannel));
		if (ls_rpc_ch == NULL)
		{
			cpgd_client_close(&ls_client);
			ereport(ERROR,
					(errcode(ERRCODE_OUT_OF_MEMORY),
					 errmsg("pagestore localsvc: out of memory allocating RPC buffer")));
		}
	}
	else
		memset(ls_rpc_ch, 0, sizeof(PsChannel));

	ls_attach_pid = getpid();
	ls_nshards = ls_client.nshards ? ls_client.nshards : 1;
	if (!ls_exit_registered)
	{
		on_proc_exit(ls_detach, 0);
		ls_exit_registered = true;
	}
}

static PsChannel *
ls_chan_for_key(const PageStoreRelKey *key)
{
	(void) key;
	ls_attach();
	memset(ls_rpc_ch, 0, offsetof(PsChannel, data));
	return ls_rpc_ch;
}

static PsChannel *
ls_chan_for_key_klass(const PageStoreRelKey *key, uint32 klass)
{
	(void) key;
	(void) klass;
	ls_attach();
	memset(ls_rpc_ch, 0, offsetof(PsChannel, data));
	return ls_rpc_ch;
}

static PsChannel *
ls_chan(void)
{
	ls_attach();
	memset(ls_rpc_ch, 0, offsetof(PsChannel, data));
	return ls_rpc_ch;
}

static uint8
ls_exec_wait(PsChannel *ch, int timeout_ms)
{
	int			rc;

	ls_attach();
	rc = cpgd_client_rpc(&ls_client, ch, timeout_ms, ls_interrupt_check, NULL);
	if (rc != 0)
	{
		int			saved = errno;

		/* Tear down the connection so no partial frame remains on the wire. */
		cpgd_client_close(&ls_client);
		if (saved == EINTR)
			CHECK_FOR_INTERRUPTS();
		if (saved == ETIMEDOUT)
			ereport(ERROR,
					(errmsg("pagestore localsvc: timed out waiting for daemon op %u",
							ch->opcode)));
		ereport(ERROR,
				(errmsg("pagestore localsvc: transport error on daemon op %u: %s",
						ch->opcode, strerror(saved)),
				 errhint("Is the cpgd daemon running?")));
	}
	return ch->status;
}

static void
ls_exec_timeout(PsChannel *ch, int timeout_ms)
{
	uint8		status = ls_exec_wait(ch, timeout_ms);

	if (status == PS_STATUS_OK)
		return;
	/* An automatic generation refused because its LSN is already below the
	 * page-reclaimed frontier was superseded by a newer checkpoint; say so,
	 * and remember it for pagestore_localsvc_artifact_supersedable(). */
	if (status == PS_STATUS_ERROR &&
		ch->parent_timeline == PS_ARTIFACT_REQ_SUPERSEDABLE &&
		ch->result == PS_ARTIFACT_REFUSE_UNFENCED &&
		(ch->opcode == PS_OP_ARTIFACT_BEGIN || ch->opcode == PS_OP_ARTIFACT_COMMIT ||
		 ch->opcode == PS_OP_ARTIFACT_DROP ||
		 ((ch->opcode == PS_OP_EXTEND || ch->opcode == PS_OP_WRITEV) &&
		  (ch->key.klass == PS_KLASS_SLRU || ch->key.klass == PS_KLASS_READER_SNAPSHOT))))
	{
		localsvc_artifact_superseded = true;
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("pagestore localsvc: artifact generation %X/%08X was superseded: its page history is already reclaimed",
						LSN_FORMAT_ARGS(ch->req_lsn))));
	}
	/* An artifact BEGIN/COMMIT/DROP refusal, or a WRITE (EXTEND/WRITEV)
	 * refusal on an SLRU/reader-artifact key, carries its reason in
	 * ch->result (pagestore_daemon.c logs the same reason plus the
	 * key/lsn/horizon context).  The message embeds enough of the key that a caller
	 * that only sees edata->message (the automatic reader-snapshot worker's
	 * WARNING sites) can still tell which generation was refused and why. */
	if (status == PS_STATUS_ERROR &&
		(ch->opcode == PS_OP_ARTIFACT_BEGIN || ch->opcode == PS_OP_ARTIFACT_COMMIT ||
		 ch->opcode == PS_OP_ARTIFACT_DROP))
		ereport(ERROR,
				(errmsg("pagestore localsvc: daemon reported error for op %u (artifact %s: %s)",
						ch->opcode,
						ch->opcode == PS_OP_ARTIFACT_BEGIN ? "begin" :
						ch->opcode == PS_OP_ARTIFACT_COMMIT ? "commit" : "drop",
						pagestore_artifact_refuse_reason_name((PsArtifactRefuseReason) ch->result))));
	if (status == PS_STATUS_ERROR &&
		(ch->opcode == PS_OP_EXTEND || ch->opcode == PS_OP_WRITEV) &&
		(ch->key.klass == PS_KLASS_SLRU || ch->key.klass == PS_KLASS_READER_SNAPSHOT))
		ereport(ERROR,
				(errmsg("pagestore localsvc: artifact write refused (klass=%u db=%u object=%u block=%u lsn=%X/%08X): %s",
						ch->key.klass, ch->key.dbOid, ch->key.relNumber, ch->blocknum,
						LSN_FORMAT_ARGS(ch->req_lsn),
						pagestore_artifact_refuse_reason_name((PsArtifactRefuseReason) ch->result))));
	if (status == PS_STATUS_ERROR && ch->key.klass == PS_KLASS_RELATION &&
		(ch->opcode == PS_OP_EXTEND || ch->opcode == PS_OP_WRITEV) &&
		ch->is_redo == PS_WRITE_REPLAY_FLOOR &&
		ch->result == PS_ARTIFACT_REFUSE_RECOVERY_WAL_PROOF &&
		ch->old_nblocks < (ch->opcode == PS_OP_EXTEND ? 1 : ch->nblocks))
	{
		uint32		failed = ch->old_nblocks;
		XLogRecPtr	page_lsn = PageGetLSN((Page) (ch->data + (size_t) failed * BLCKSZ));

		ereport(ERROR,
				(errmsg("pagestore localsvc: daemon reported error for op %u", ch->opcode),
				 errdetail("Recovery WAL proof unavailable for timeline %u, key %u/%u/%u fork %u, block %u, page LSN %X/%08X; %u earlier pages in this request were accepted.",
						   ch->timeline, ch->key.spcOid, ch->key.dbOid,
						   ch->key.relNumber, ch->key.forkNum, ch->blocknum + failed,
						   LSN_FORMAT_ARGS(page_lsn), failed)));
	}
	ereport(ERROR,
			(errmsg("pagestore localsvc: daemon reported error for op %u",
					ch->opcode),
			 errdetail("Timeline %u, key %u/%u/%u fork %u class %u, block %u count %u, LSN %X/%08X, admission %llu, result %u.",
					   ch->timeline, ch->key.spcOid, ch->key.dbOid,
					   ch->key.relNumber, ch->key.forkNum, ch->key.klass,
					   ch->blocknum, ch->nblocks, LSN_FORMAT_ARGS(ch->req_lsn),
					   (unsigned long long) ch->req_seq, ch->result)));
}

static void
ls_exec(PsChannel *ch)
{
	ls_exec_timeout(ch, 0);
}

static uint64
ls_expected_incarnation(uint32 timeline)
{
	/* The daemon's root timeline is permanent and has generation one. */
	if (timeline == 0)
		return 1;
	if (timeline >= LS_MAX_TIMELINES ||
		!localsvc_incarnation_bound[timeline])
		ereport(ERROR,
				(errmsg("pagestore localsvc: timeline %u has no immutable incarnation binding",
					timeline),
				errhint("Boot the compute with a matching pagestore branch or reader manifest.")));
	return localsvc_bound_incarnation[timeline];
}

void
pagestore_localsvc_bind_incarnation(uint32 timeline, uint64 incarnation)
{
	if (timeline >= LS_MAX_TIMELINES || incarnation == 0)
		ereport(ERROR,
				(errmsg("pagestore localsvc: invalid timeline incarnation binding")));
	if (localsvc_incarnation_bound[timeline] &&
		localsvc_bound_incarnation[timeline] != incarnation)
		ereport(ERROR,
				(errmsg("pagestore localsvc: conflicting timeline incarnation binding"),
				 errdetail("Timeline %u is already bound to %llu, requested %llu.",
						   timeline,
						   (unsigned long long) localsvc_bound_incarnation[timeline],
						   (unsigned long long) incarnation)));
	localsvc_bound_incarnation[timeline] = incarnation;
	localsvc_incarnation_bound[timeline] = true;
}

uint64
pagestore_localsvc_expected_incarnation(void)
{
	return ls_expected_incarnation((uint32) localsvc_timeline);
}

static void
ls_fill_key(PsChannel *ch, const PageStoreRelKey *key)
{
	ch->shard = 0;
	ch->key.spcOid = key->spcOid;
	ch->key.dbOid = key->dbOid;
	ch->key.relNumber = key->relNumber;
	ch->key.forkNum = key->forkNum;
	ch->key.klass = PS_KLASS_RELATION;	/* the smgr shim only stores relation pages */
	ch->timeline = (uint32) localsvc_timeline;	/* this backend's timeline */

	/*
	 * Channels are reused across op kinds and req_lsn now has meaning for
	 * every metadata op (an event LSN for mutations, an as-of horizon for
	 * queries).  Clear it here so no sender inherits a stale value; ops
	 * that need one assign it after this call.  The incarnation is assigned by
	 * the stamped channel constructor and is intentionally preserved when this
	 * helper is reused for a split-phase request.
	 */
	ch->req_lsn = 0;
	ch->req_floor_lsn = 0;
	ch->req_seq = 0;
}

static void
ls_fill_key_stamped(PsChannel *ch, const PageStoreRelKey *key, uint32 timeline)
{
	ls_fill_key(ch, key);
	ch->timeline = timeline;
	ch->incarnation = ls_expected_incarnation(timeline);
}

/* Stamp the request from the startup-bound identity.  Normal operations must
 * not query mutable daemon state: a query followed by an operation would
 * permit a delete/reuse between the two messages. */
static PsChannel *
ls_chan_for_key_stamped(const PageStoreRelKey *key)
{
	PsChannel *ch = ls_chan_for_key(key);

	ls_fill_key_stamped(ch, key, (uint32) localsvc_timeline);
	return ch;
}

static PsChannel *
ls_chan_for_key_klass_stamped(const PageStoreRelKey *key, uint32 klass,
							 uint32 timeline)
{
	PsChannel *ch = ls_chan_for_key_klass(key, klass);

	ls_fill_key_stamped(ch, key, timeline);
	return ch;
}

/* Resolve the configured checkpoint redo to the control mirror's durable
 * admission fence.  Block 2 is versioned by redo itself, so requiring an exact
 * hit prevents an older checkpoint's fence from being used for a newer R. */
bool
pagestore_localsvc_read_fence_for_timeline_timeout(uint32 timeline,
											  uint64 read_lsn, uint64 *read_seq,
											  int timeout_ms)
{
	PageStoreRelKey key = {0};
	PsAdmissionFence fence;
	PsChannel  *ch;

	Assert(read_lsn != 0);

	ch = ls_chan_for_key_klass(&key, PS_KLASS_CONTROL);
	ls_fill_key(ch, &key);
	ch->key.klass = PS_KLASS_CONTROL;
	ch->timeline = timeline;
	ch->opcode = PS_OP_READ_AT;
	ch->blocknum = PS_ADMISSION_FENCE_BLOCK;
	ch->req_lsn = read_lsn;
	ch->incarnation = ls_expected_incarnation(timeline);
	ls_exec_timeout(ch, timeout_ms);
	if (ch->result == 0 || ch->req_lsn != read_lsn)
		return false;
	memcpy(&fence, ch->data, sizeof(fence));
	if (fence.magic != PS_ADMISSION_FENCE_MAGIC ||
		fence.version != PS_ADMISSION_FENCE_VERSION ||
		fence.redo_lsn != read_lsn || fence.admission_seq == 0)
		return false;
	*read_seq = fence.admission_seq;
	return true;
}

bool
pagestore_localsvc_read_fence_timeout(uint64 read_lsn, uint64 *read_seq,
									 int timeout_ms)
{
	return pagestore_localsvc_read_fence_for_timeline_timeout(
		pagestore_localsvc_timeline(), read_lsn, read_seq, timeout_ms);
}

static uint64
ls_pinned_read_seq(void)
{
	if (localsvc_read_lsn == 0)
		return 0;
	if (localsvc_read_seq_loaded)
		return localsvc_read_seq;
	if (!pagestore_localsvc_read_fence_timeout(localsvc_read_lsn,
											  &localsvc_read_seq, 0))
		ereport(ERROR,
				(errmsg("pagestore: no valid admission fence for pinned read LSN %X/%08X",
						(uint32) (localsvc_read_lsn >> 32),
						(uint32) localsvc_read_lsn)));
	localsvc_read_seq_loaded = true;
	return localsvc_read_seq;
}

/*
 * --- vtable ops ---------------------------------------------------------
 *
 * Each op fills the claimed channel's request fields and calls ls_exec(),
 * which posts it to the daemon and waits for the result.  See the
 * PageStoreBackend interface in pagestore_backend.h for the exact contract of
 * each operation.
 */

/*
 * WAL-position stamp for a fork-mutating op (create/truncate/unlink).  The
 * daemon keys the fork's size history by it, so as-of NBLOCKS/EXISTS answers
 * resolve against these events like page reads resolve against pd_lsns.
 *
 * Normal operation stamps XactLastRecEnd: the end of the WAL record THIS
 * backend just inserted, which for every caller is the record of the
 * mutation itself -- log_smgrcreate before smgrcreate (core orders WAL
 * before action), SMGR_TRUNCATE just before smgr_truncate, the commit
 * record just before post-commit unlinks.  The global insert pointer would
 * over-stamp: unrelated concurrent inserts push it past the mutation
 * record, and a horizon between the two would miss the mutation.  During
 * replay the honest position is the END of the record being replayed
 * (GetCurrentReplayRecPtr; the last-REPLAYED pointer only advances after
 * rm_redo returns, i.e. it names the PREVIOUS record).
 *
 * XactLastRecEnd == 0 falls back to one of two answers, and the two
 * fallback callers are NOT interchangeable (Codex review finding
 * 4097536209 on PR #294):
 *
 * - CREATE and TRUNCATE reach this fallback when they have no fresh WAL
 *   record of their own for THIS operation yet (e.g. a route_all compute
 *   issuing the op with no preceding log_smgrcreate/SMGR_TRUNCATE record in
 *   this backend since its last commit/abort).  For them, the old
 *   unconditional Max(XactLastCommitEnd, XactLastAbortEnd) fallback could
 *   hand back a stale position -- possibly this session's last, unrelated
 *   commit, or even 0 -- left over from long before some branch was forked
 *   off the same timeline since.  Stamping that stale, too-low position let
 *   the mutation sort at or below the branch's cap and leak into it
 *   (pagestore Bug B: a branch observing parent post-fork metadata
 *   changes).  GetXLogInsertRecPtr() is the honest fix: it can only be >=
 *   anything this backend has produced, so it cannot sort a related
 *   mutation before a record it must follow, and it cannot understate "now"
 *   the way a leftover session value can.  A non-startup backend in
 *   recovery (hot standby) never inserts WAL itself, so it uses the last
 *   replayed position instead -- the same horizon ls_read_lsn() uses for
 *   its own recovery case, just below.
 *
 * - UNLINK's non-redo path runs from smgrDoPendingDeletes() at
 *   end-of-transaction cleanup, AFTER RecordTransactionCommit()/
 *   RecordTransactionAbort() have already reset XactLastRecEnd -- that IS
 *   the documented XactLastCommitEnd/XactLastAbortEnd case above, not a
 *   caller with no WAL record of its own: the commit/abort record it must
 *   sort after already happened, and whichever this backend produced LAST
 *   is the record that decided the cleanup (a commit for a DROP, an abort
 *   for a created-then-rolled-back relation; stamping the older one would
 *   sort the unlink below the relation's own CREATE and resurrect it).
 *   GetXLogInsertRecPtr() is NOT a safe stand-in here: unrelated concurrent
 *   WAL insertion can push the global pointer arbitrarily far past that
 *   commit/abort record, and a branch cut between the real transaction end
 *   and that inflated position would then miss the unlink -- exposing a
 *   dropped relation, or a relation created by an aborted transaction, to
 *   the branch.  UNLINK therefore keeps the original
 *   Max(XactLastCommitEnd, XactLastAbortEnd) fallback.
 *
 * WAL-less mutations (unlogged relations) can leave all of these at older
 * records; their content is not LSN-ordered to begin with.
 */
/* A WAL-less mutation has no record identity. Keep its real-time lower
 * bound separate so the daemon persists UNSTAMPED and orders finite branch
 * views by admission sequence instead of treating a synthetic label as WAL. */
static void
ls_unstamped_lsn(PsChannel *ch)
{
	uint64 now;

	if (AmStartupProcess())
		now = (uint64) GetCurrentReplayRecPtr(NULL);
	else if (RecoveryInProgress())
		now = (uint64) GetXLogReplayRecPtr(NULL);
	else
		now = (uint64) GetXLogInsertRecPtr();
	if (now >= UINT64_MAX - 1)
		ereport(ERROR, (errmsg("pagestore metadata time floor exhausted")));
	ch->req_lsn = 0;
	ch->req_floor_lsn = now + 1;
}

/*
 * A materializer's checkpointer flushes pages replayed from WAL, so their
 * pd_lsn can be older than the store's forkmeta cutoff even though the flush
 * is a real-time operation.  Give the daemon that floor so growing flushes are
 * ordered at "now" instead of being refused as historical growth.  Ordinary
 * writers (not in recovery) leave it zero: their page LSN already is the
 * operation's position.
 */
static void
ls_recovery_floor(PsChannel *ch)
{
	/*
	 * Only mark the request; the daemon orders recovery growth at the durable
	 * forkmeta cutoff (or the page's own pd_lsn when that is newer), never at
	 * the live replay head.  A checkpointer can flush a page dirtied at P long
	 * after replay advanced to F; stamping F would put checkpoint state beyond
	 * the redo horizon that may need it.  The flag survives promotion, so the
	 * rest of an in-progress restartpoint and the first post-promotion
	 * checkpoint keep recovery semantics too.
	 */
	ch->req_floor_lsn = 0;
	ch->is_redo = pagestore_materializer_enabled() ? PS_WRITE_REPLAY_FLOOR : 0;
	/* req_lsn is not a version for relation writes.  Convey whether this
	 * flush belongs to active recovery, without using it as the page LSN.
	 * In particular, post-promotion writes must retain copy/regrowth semantics. */
	ch->req_lsn = ch->is_redo && RecoveryInProgress() ?
		(uint64) GetXLogReplayRecPtr(NULL) : 0;
}

static void
ls_op_lsn(PsChannel *ch, bool is_unlink)
{
	ch->req_floor_lsn = 0;
	if (AmStartupProcess())
		ch->req_lsn = (uint64) GetCurrentReplayRecPtr(NULL);
	else if (XactLastRecEnd != 0)
		ch->req_lsn = (uint64) XactLastRecEnd;
	else if (is_unlink)
		ch->req_lsn = (uint64) Max(XactLastCommitEnd, XactLastAbortEnd);
	else
		ch->req_lsn = 0;
	if (ch->req_lsn == 0)
		ls_unstamped_lsn(ch);
}

/* A materializer is writable, not a pinned reader, but during recovery it
 * must not resolve relation metadata beyond the WAL record it
 * is currently replaying.  Doing so exposes a future CREATE/TRUNCATE and can
 * make redo attempt an extension against the wrong fork generation. */
static uint64
ls_read_lsn(void)
{
	if (localsvc_read_lsn != 0)
		return localsvc_read_lsn;
	if (RecoveryInProgress())
	{
		XLogRecPtr replay;

		/* Only startup is inside rm_redo and may use the in-progress record.
		 * A hot-standby backend must observe the last completed replay record. */
		if (!AmStartupProcess())
			return (uint64) GetXLogReplayRecPtr(NULL);
		replay = GetCurrentReplayRecPtr(NULL);

		/* Between records the current pointer is invalid, but read-only
		 * backends can still touch catalogs.  Bound those reads at the last
		 * completed replay position rather than accidentally using newest. */
		if (replay == InvalidXLogRecPtr)
			replay = GetXLogReplayRecPtr(NULL);
		return (uint64) replay;
	}
	return 0;
}

/* Recovery can resume before the control file's consistency boundary. Keep
 * page reads at least at that durable startup image, not at an earlier WAL
 * record whose eligible COW image can miss pre-checkpoint changes. Once replay
 * passes the boundary, retain ordinary finite ordering. Metadata always keeps
 * the current-record cap; pinned readers and standby backends are unchanged. */
void
pagestore_localsvc_set_recovery_read_floor(uint64 lsn)
{
	localsvc_recovery_read_floor = lsn;
}

static uint64
ls_page_read_lsn(void)
{
	uint64 cap = ls_read_lsn();

	if (localsvc_read_lsn == 0 && RecoveryInProgress() && AmStartupProcess())
		cap = Max(cap, localsvc_recovery_read_floor);
	return cap;
}

/*
 * Make the fork exist in the store (with zero blocks).  isRedo is set during
 * WAL replay, where re-creating an existing fork must be tolerated.
 */
static void
ls_create(const PageStoreRelKey *key, void *localreln, bool isRedo,
		  bool isRedoEnsure)
{
	PsChannel  *ch = ls_chan_for_key_stamped(key);


	if (localsvc_read_lsn != 0)
		ls_reject_pinned_write("relation create");

	ch->opcode = PS_OP_CREATE;
	ch->is_redo = isRedoEnsure ? 2 : (isRedo ? 1 : 0);
	ls_op_lsn(ch, false);
	ls_exec(ch);
}

/* Does the fork exist in the store? */
static bool
ls_fork_exists(const PageStoreRelKey *key, void *localreln)
{
	uint64		read_seq = ls_pinned_read_seq();
	PsChannel  *ch = ls_chan_for_key_stamped(key);

	ch->opcode = PS_OP_EXISTS;
	ch->req_lsn = ls_read_lsn();
	ch->req_seq = read_seq;
	ls_exec(ch);
	return ch->result != 0;
}

/* Remove the fork entirely. */
static void
ls_unlink(const PageStoreRelKey *key, bool isRedo)
{
	PsChannel  *ch = ls_chan_for_key_stamped(key);


	if (localsvc_read_lsn != 0)
		ls_reject_pinned_write("relation unlink");

	ch->opcode = PS_OP_UNLINK;
	ch->is_redo = isRedo ? 1 : 0;
	ls_op_lsn(ch, true);

	/* WAL redo must fail if its durable DEAD event cannot be recorded. */
	if (isRedo)
	{
		ls_exec(ch);
		return;
	}

	/*
	 * Non-redo unlinks run from end-of-transaction cleanup, after the
	 * transaction's outcome is decided and its buffers are dropped.  A failed
	 * durable DEAD event means the fork lingers; warn rather than throwing from
	 * cleanup after commit/abort.
	 */
	if (ls_exec_wait(ch, 0) != PS_STATUS_OK)
		ereport(WARNING,
				(errmsg("pagestore: store unlink failed; the fork remains recorded in the store")));
}

/* Current size of the fork, in blocks. */
static BlockNumber
ls_nblocks(const PageStoreRelKey *key, void *localreln)
{
	uint64		read_seq = ls_pinned_read_seq();
	PsChannel  *ch = ls_chan_for_key_stamped(key);

	ch->opcode = PS_OP_NBLOCKS;
	ch->req_lsn = ls_read_lsn();
	ch->is_redo = AmStartupProcess() ? 1 : 0;
	ch->req_seq = read_seq;
	ls_exec(ch);
	return (BlockNumber) ch->result;
}

/*
 * Shrink the fork from old_blocks down to nblocks blocks (e.g. VACUUM trimming
 * trailing empty pages).  In this COW store the daemon only lowers the fork's
 * recorded size; historical versions of the trimmed blocks stay in the log.
 */
static void
ls_truncate(const PageStoreRelKey *key, void *localreln,
			BlockNumber old_blocks, BlockNumber nblocks)
{
	PsChannel  *ch = ls_chan_for_key_stamped(key);


	if (localsvc_read_lsn != 0)
		ls_reject_pinned_write("relation truncate");

	ch->opcode = PS_OP_TRUNCATE;
	ch->old_nblocks = old_blocks;
	ch->nblocks = nblocks;
	ls_op_lsn(ch, false);
	ls_exec(ch);
}

static void
ls_read_opcode(PsChannel *ch, const PageStoreRelKey *key)
{
	ch->opcode = PS_OP_READV;
	/* Channels are reused: never let this recovery-only authority leak into a
	 * subsequent ordinary or explicitly pinned read. */
	ch->is_redo = 0;
	if (localsvc_read_lsn == 0 && ch->req_seq == 0 && RecoveryInProgress() &&
		AmStartupProcess() &&
		(ls_client.frontend_capabilities & PS_FRONTEND_CAP_BRANCH_REDO_READ))
		ch->is_redo = PS_READ_BRANCH_REDO;
	if (key->forkNum == FSM_FORKNUM && ch->req_lsn == 0 && ch->req_seq == 0 &&
		!RecoveryInProgress() &&
		(ls_client.frontend_capabilities & PS_FRONTEND_CAP_FSM_RESET))
		ch->opcode = PS_OP_READV_FSM;
}

/*
 * Read nblocks pages starting at blocknum into buffers[].  A request carries at
 * most one io_unit of page data, so larger reads are split into io_unit-sized
 * chunks; the daemon's page bytes are copied out of the channel buffer.
 */
static void
ls_readv(const PageStoreRelKey *key, void *localreln,
		 BlockNumber blocknum, void **buffers, BlockNumber nblocks)
{
	uint64		read_seq = ls_pinned_read_seq();
	PsChannel  *ch = ls_chan_for_key_stamped(key);
	BlockNumber done = 0;

	while (done < nblocks)
	{
		BlockNumber chunk = Min(nblocks - done, LS_MAX_PAGES_PER_OP);

		ls_fill_key_stamped(ch, key, (uint32) localsvc_timeline);
		ch->opcode = PS_OP_READV;
		ch->blocknum = blocknum + done;
		ch->nblocks = chunk;
		ch->req_lsn = ls_page_read_lsn();
		ch->req_seq = read_seq;
		ls_read_opcode(ch, key);
		ls_exec(ch);

		for (BlockNumber i = 0; i < chunk; i++)
			memcpy(buffers[done + i], ch->data + (size_t) i * BLCKSZ, BLCKSZ);
		done += chunk;
	}
}

/*
 * Overwrite nblocks existing pages starting at blocknum from buffers[] (the
 * dirty-page flush path); unlike extend() this does not grow the fork.  Pages
 * are copied into the channel buffer and sent in io_unit-sized chunks.
 */
static void
ls_writev(const PageStoreRelKey *key, void *localreln,
		  BlockNumber blocknum, const void **buffers, BlockNumber nblocks,
		  bool skipFsync)
{
	PsChannel  *ch = ls_chan_for_key_stamped(key);
	BlockNumber done = 0;


	/*
	 * A pinned reader has no legitimate page writes at all: hint-bit
	 * dirtying and on-access pruning are suppressed at the source
	 * (page_maintenance_suppressed), so nothing hint-only can reach this
	 * path.  Anything that does arrive is a real mutation that escaped the
	 * read-only default -- including WAL-less writes (unlogged relations,
	 * fake-LSN index pages) whose pd_lsn never advances past the pin.
	 * Fail closed instead of inferring intent from pd_lsn.
	 */
	if (localsvc_read_lsn != 0)
		ls_reject_pinned_write("page write");

	while (done < nblocks)
	{
		BlockNumber chunk = Min(nblocks - done, LS_MAX_PAGES_PER_OP);

		ls_fill_key_stamped(ch, key, (uint32) localsvc_timeline);
		ch->opcode = PS_OP_WRITEV;
		ch->blocknum = blocknum + done;
		ch->nblocks = chunk;
		ch->skip_fsync = skipFsync ? 1 : 0;
		ls_recovery_floor(ch);
		for (BlockNumber i = 0; i < chunk; i++)
			memcpy(ch->data + (size_t) i * BLCKSZ, buffers[done + i], BLCKSZ);
		ls_exec(ch);
		done += chunk;
	}
}

/*
 * Grow the fork by exactly one block at blocknum, written from buffer -- the
 * single-page grow path.  Contrast: zeroextend() bulk-adds many empty blocks,
 * and writev() overwrites existing blocks instead of growing the fork.
 */
static void
ls_extend(const PageStoreRelKey *key, void *localreln,
		  BlockNumber blocknum, const void *buffer, bool skipFsync)
{
	PsChannel  *ch = ls_chan_for_key_stamped(key);


	if (localsvc_read_lsn != 0)
		ls_reject_pinned_write("relation extend");

	ch->opcode = PS_OP_EXTEND;
	ch->blocknum = blocknum;
	ch->nblocks = 1;
	ch->skip_fsync = skipFsync ? 1 : 0;
	ls_recovery_floor(ch);
	memcpy(ch->data, buffer, BLCKSZ);
	ls_exec(ch);
}

/*
 * Bulk-extend the fork by nblocks zero-filled blocks starting at blocknum.
 *
 * Unlike extend() (which adds one block written from a buffer), zeroextend()
 * pre-allocates many empty blocks in one call and sends no page data at all --
 * only the block count.  The engine uses it to grow a relation by several
 * pages at once (e.g. under concurrent insertion).  In this backend the daemon
 * just advances the fork's recorded size; the new blocks have no stored
 * version yet, so they read back as zeros until written.
 */
static void
ls_zeroextend(const PageStoreRelKey *key, void *localreln,
			  BlockNumber blocknum, int nblocks, bool skipFsync)
{
	PsChannel  *ch = ls_chan_for_key_stamped(key);


	if (localsvc_read_lsn != 0)
		ls_reject_pinned_write("relation extend");

	ch->opcode = PS_OP_ZEROEXTEND;
	ch->blocknum = blocknum;
	ch->nblocks = nblocks;
	ch->skip_fsync = skipFsync ? 1 : 0;
	/* ZEROEXTEND has no WAL record of its own, including during replay. */
	ls_unstamped_lsn(ch);
	ls_exec(ch);
}

/*
 * Force the fork's data durable in the daemon immediately (fsync now), versus
 * the normal path where writev() lets durability be deferred to a checkpoint.
 */
static void
ls_immedsync(const PageStoreRelKey *key, void *localreln)
{
	PsChannel  *ch = ls_chan_for_key_stamped(key);

	ch->opcode = PS_OP_IMMEDSYNC;
	ls_exec(ch);
}

static bool
ls_fetch_to_fd(const PageStoreRelKey *key, BlockNumber blocknum,
			   BlockNumber nblocks, int *out_fd, uint64 *out_offset)
{
	uint64		read_seq = ls_pinned_read_seq();
	PsChannel  *ch = ls_chan_for_key_stamped(key);

	if (nblocks > LS_MAX_PAGES_PER_OP)
		ereport(ERROR,
				(errmsg("pagestore localsvc: read of %u blocks exceeds channel capacity %d",
						nblocks, LS_MAX_PAGES_PER_OP),
				 errhint("Lower io_combine_limit.")));

	ch->opcode = PS_OP_READV;
	ch->blocknum = blocknum;
	ch->nblocks = nblocks;
	ch->req_lsn = ls_page_read_lsn();
	ch->req_seq = read_seq;
	ls_read_opcode(ch, key);
	ls_exec(ch);

	/* Expose the fetched pages through this backend's private memfd buffer so
	 * PG's pgaio_io_start_readv() completion machinery runs verbatim with zero
	 * cross-process shared memory. */
	ls_ensure_readbuf();
	memcpy(ls_readbuf, ch->data, (size_t) nblocks * BLCKSZ);
	*out_fd = ls_readbuf_fd;
	*out_offset = 0;
	return true;
}

const PageStoreBackend PageStoreBackendLocalSvc = {
	.name = "localsvc",
	.uses_local_files = false,
	.max_combine_pages = LS_MAX_PAGES_PER_OP,
	.init = NULL,
	.create = ls_create,
	.fork_exists = ls_fork_exists,
	.unlink = ls_unlink,
	.nblocks = ls_nblocks,
	.truncate = ls_truncate,
	.readv = ls_readv,
	.writev = ls_writev,
	.extend = ls_extend,
	.zeroextend = ls_zeroextend,
	.immedsync = ls_immedsync,
	.fetch_to_fd = ls_fetch_to_fd,
};

/*
 * Read a single page as-of a snapshot LSN from the daemon's COW version log.
 * Exposed for the pagestore_read_at() SQL function; copies BLCKSZ bytes into
 * 'out'.
 */
void
pagestore_localsvc_read_at(const PageStoreRelKey *key, BlockNumber blocknum,
						   uint64 lsn, void *out)
{
	PsChannel  *ch = ls_chan_for_key_stamped(key);

	ch->opcode = PS_OP_READ_AT;
	ch->blocknum = blocknum;
	ch->nblocks = 1;
	ch->req_lsn = lsn;
	ls_exec(ch);
	memcpy(out, ch->data, BLCKSZ);
}

/*
 * Like pagestore_localsvc_read_at, but reports whether the store holds a
 * version of the page at or below lsn.  Single-page redo uses it to start
 * from the stored replacement base once WAL-index compaction has retired the
 * page's full-page image.
 */
int
pagestore_localsvc_read_at_found(const PageStoreRelKey *key,
								 BlockNumber blocknum, uint64 lsn, void *out,
								 uint64 *version_out, uint64 *version_seq_out)
{
	PsChannel  *ch = ls_chan_for_key_stamped(key);

	ch->opcode = PS_OP_READ_AT;
	ch->blocknum = blocknum;
	ch->nblocks = 1;
	ch->req_lsn = lsn;
	ls_exec(ch);
	if (ch->status != PS_STATUS_OK)
		return -1;
	if (ch->result == 0)
		return 0;
	memcpy(out, ch->data, BLCKSZ);
	/* the store's version of the page: its admission position, which a
	 * clamped copy carries above the pd_lsn its bytes retain */
	if (version_out != NULL)
		*version_out = ch->req_lsn;
	if (version_seq_out != NULL)
		*version_seq_out = ch->req_seq;
	return 1;
}

int
pagestore_localsvc_wal_base_read(const PageStoreRelKey *key,
								BlockNumber blocknum, uint64 lsn,
								uint64 read_seq, void *out,
								uint64 *version_out, uint64 *seq_out)
{
	PsChannel *ch = ls_chan_for_key_stamped(key);
	uint8 status;

	if ((ls_client.frontend_capabilities & PS_FRONTEND_CAP_WAL_BASE) == 0)
		return -2;
	ch->opcode = PS_OP_WAL_BASE_READ;
	ch->blocknum = blocknum;
	ch->nblocks = 1;
	ch->req_lsn = lsn;
	ch->req_seq = read_seq;
	ch->result = 0;
	status = ls_exec_wait(ch, 0);
	if (status != PS_STATUS_OK)
		return status == PS_STATUS_ERROR && ch->result == PS_WAL_BASE_VIEW_UNREGISTERED ? -2 : -1;
	if (ch->result == 0)
		return 0;
	memcpy(out, ch->data, BLCKSZ);
	if (version_out != NULL)
		*version_out = ch->req_lsn;
	if (seq_out != NULL)
		*seq_out = ch->req_seq;
	return 1;
}

int
pagestore_localsvc_wal_base_state(const PageStoreRelKey *key,
								 BlockNumber blocknum, uint64 lsn,
								 void *out, PsWalBaseState *state)
{
	uint64 seq = localsvc_read_lsn == lsn ? ls_pinned_read_seq() : 0;
	PsChannel *ch = ls_chan_for_key_stamped(key);
	uint8 status;

	if ((ls_client.frontend_capabilities & PS_FRONTEND_CAP_WAL_BASE_STATE) == 0)
		return -2;
	ch->opcode = PS_OP_WAL_BASE_STATE;
	ch->blocknum = blocknum;
	ch->nblocks = 1;
	ch->req_lsn = lsn;
	ch->req_seq = seq;
	ch->result = 0;
	ch->datalen = 0;
	status = ls_exec_wait(ch, 0);
	if (status != PS_STATUS_OK)
		return status == PS_STATUS_ERROR && ch->result == PS_WAL_BASE_VIEW_UNREGISTERED ? -2 : -1;
	if (ch->datalen != sizeof(*state) + BLCKSZ)
		return -1;
	memcpy(state, ch->data, sizeof(*state));
	if (state->found > 1 || state->found != ch->result)
		return -1;
	if (state->found) memcpy(out, ch->data + sizeof(*state), BLCKSZ);
	return state->found ? 1 : 0;
}

/* Read-only compatibility preflight for safe preparation and creation. */
void
pagestore_localsvc_require_branch_seq(void)
{
	(void) ls_chan();
	if ((ls_client.frontend_capabilities &
		 PS_FRONTEND_CAP_BRANCH_SEQ) == 0)
		ereport(ERROR, (errmsg("pagestore daemon does not support safe branch sequence caps")));
}

/*
 * Create a branch (new timeline) forking from parent_tl at branch_lsn.  This is
 * an O(1) metadata operation in the daemon -- no page data is copied.  Exposed
 * for the pagestore_create_branch() SQL function.
 */
void
pagestore_localsvc_check_branch(uint32 new_tl, uint32 parent_tl,
								uint64 branch_lsn, uint64 target_incarnation,
								uint64 parent_incarnation,
								uint32 source, uint64 source_incarnation)
{
	PsChannel  *ch = ls_chan();

	ch->opcode = PS_OP_CHECK_BRANCH;
	ch->is_redo = source ? PS_BRANCH_REUSE_BASE : 0;
	ch->blocknum = source;
	ch->req_floor_lsn = source_incarnation;
	ch->timeline = new_tl;
	ch->parent_timeline = parent_tl;
	ch->req_lsn = branch_lsn;
	ch->incarnation = target_incarnation;
	ch->req_seq = parent_incarnation;
	ls_exec(ch);
}

void
pagestore_localsvc_require_branch(uint32 new_tl, uint32 parent_tl,
								  uint64 branch_lsn, uint64 target_incarnation,
								  uint64 parent_incarnation)
{
	pagestore_localsvc_require_branch_timeout(new_tl, parent_tl, branch_lsn,
												 target_incarnation, parent_incarnation, 0);
}

void
pagestore_localsvc_require_branch_timeout(uint32 new_tl, uint32 parent_tl,
										  uint64 branch_lsn, uint64 target_incarnation,
										  uint64 parent_incarnation, int timeout_ms)
{
	PsChannel  *ch = ls_chan();

	ch->opcode = PS_OP_REQUIRE_BRANCH;
	ch->timeline = new_tl;
	ch->parent_timeline = parent_tl;
	ch->req_lsn = branch_lsn;
	ch->incarnation = target_incarnation;
	ch->req_seq = parent_incarnation;
	ls_exec_timeout(ch, timeout_ms);
	if (new_tl < LS_MAX_TIMELINES &&
		localsvc_incarnation_bound[new_tl] &&
		localsvc_bound_incarnation[new_tl] == target_incarnation)
		localsvc_checkpoint_floor[new_tl] = branch_lsn;
}

/*
 * Make everything the daemon has accepted durable (ps_storage->sync()).
 * Used by the control mirror after draining queued pg_control images: the
 * design's durability contract is local file first, then store mirror +
 * store sync.
 */
void
pagestore_localsvc_store_sync(void)
{
	pagestore_localsvc_store_sync_timeout(0);
}

/* Bounded-wait variant; see pagestore_localsvc_obj_write_timeout. */
void
pagestore_localsvc_store_sync_timeout(int timeout_ms)
{
	PageStoreRelKey key = {0};
	PsChannel  *ch = ls_chan_for_key_klass_stamped(&key, PS_KLASS_CONTROL,
													(uint32) localsvc_timeline);

	ch->key.klass = PS_KLASS_CONTROL;
	ch->opcode = PS_OP_IMMEDSYNC;
	ls_exec_timeout(ch, timeout_ms);
}

/* Publish the nonblocking side of a checkpoint admission gate over the
 * connection-scoped cpgd protocol (stack-only POSIX socket I/O, no palloc or
 * ereport, safe inside START_CRIT_SECTION). */
bool
pagestore_localsvc_admission_fence_begin(uint64 redo_lsn, uint64 *token)
{
	int			acquired = 0;
	uint64_t	epoch = 0;

	*token = 0;
	if (localsvc_timeline > 0 && localsvc_timeline < LS_MAX_TIMELINES &&
		redo_lsn < localsvc_checkpoint_floor[localsvc_timeline])
		return false;
	if (ls_client.fd < 0 || ls_attach_pid != getpid())
		return false;
	if (cpgd_client_fence_begin(&ls_client, redo_lsn, &acquired, &epoch,
								500, NULL, NULL) != 0)
	{
		cpgd_client_close(&ls_client);
		return false;
	}
	if (!acquired || epoch == 0)
		return false;
	*token = epoch;
	return true;
}

bool
pagestore_localsvc_admission_fence_active(uint64 token)
{
	int			active = 0;

	if (token == 0 || ls_client.fd < 0 || ls_attach_pid != getpid())
		return false;
	if (cpgd_client_fence_active(&ls_client, token, &active,
								 500, NULL, NULL) != 0)
	{
		cpgd_client_close(&ls_client);
		return false;
	}
	return active != 0;
}

uint64
pagestore_localsvc_admission_barrier_timeout(uint64 lsn, int timeout_ms,
											 bool *reclaimed)
{
	PageStoreRelKey key = {0};
	PsChannel  *ch = ls_chan_for_key_klass_stamped(&key, PS_KLASS_CONTROL,
												   (uint32) localsvc_timeline);

	ch->key.klass = PS_KLASS_CONTROL;
	if ((ls_client.frontend_capabilities & PS_FRONTEND_CAP_ATOMIC_PINS) == 0)
		ereport(ERROR, (errmsg("pagestore daemon lacks atomic pin capability")));
	ch->opcode = PS_OP_ADMISSION_BARRIER;
	ch->req_lsn = lsn;
	ch->is_redo = PS_BARRIER_REGISTER;
	*reclaimed = false;
	if (ls_exec_wait(ch, timeout_ms) != PS_STATUS_OK)
	{
		if (ch->status == PS_STATUS_ERROR && ch->result == PS_BARRIER_RECLAIMED)
		{
			*reclaimed = true;
			return 0;
		}
		ereport(ERROR,
				(errmsg("pagestore localsvc: daemon reported error for op %u",
						ch->opcode),
				 errdetail("Timeline %u, LSN %X/%08X, result %u.",
						   ch->timeline, LSN_FORMAT_ARGS(ch->req_lsn), ch->result)));
	}
	return ch->req_seq;
}

void
pagestore_localsvc_admission_fence_end(uint64 token)
{
	int			released = 0;

	if (token == 0 || ls_client.fd < 0 || ls_attach_pid != getpid())
		return;
	if (cpgd_client_fence_end(&ls_client, token, &released,
							  500, NULL, NULL) != 0)
		cpgd_client_close(&ls_client);
}

/*
 * Durable WAL retention floor of this compute's timeline ancestry: the store
 * must keep shipped WAL at/above it for the mirrored pg_control images to
 * stay restorable.  0 = no control image constrains WAL yet.
 */
uint64
pagestore_localsvc_wal_retain_floor(void)
{
	PsChannel  *ch;
	PageStoreRelKey key = {0};

	/* route by the control key so the query lands on its owner shard */
	ch = ls_chan_for_key_klass_stamped(&key, PS_KLASS_CONTROL,
													(uint32) localsvc_timeline);
	ch->key.klass = PS_KLASS_CONTROL;
	ch->opcode = PS_OP_WAL_RETAIN_FLOOR;
	ch->timeline = (uint32) localsvc_timeline;
	ls_exec(ch);
	return ch->req_lsn;
}

/*
 * Publish or replace one controller-owned retention horizon.  Keep the daemon
 * status visible: PS_STATUS_STALE is an ownership-fencing result, not a
 * transport failure and not a successful retry.
 */
uint8
pagestore_localsvc_retention_set(uint32 timeline, uint32 owner_kind,
								 uint64 owner_id, uint32 generation,
								 uint32 resources, uint64 lsn,
								 uint64 admission_seq)
{
	return pagestore_localsvc_retention_set_timeout(timeline, owner_kind,
												 owner_id, generation, resources,
												 lsn, admission_seq, 0);
}

uint8
pagestore_localsvc_retention_set_timeout(uint32 timeline, uint32 owner_kind,
										 uint64 owner_id, uint32 generation,
										 uint32 resources, uint64 lsn,
										 uint64 admission_seq,
										 int timeout_ms)
{
	PageStoreRelKey key = {0};
	PsChannel  *ch;

	/* Zero is reserved for replaying retention records predating protocol v28. */
	if (generation == 0 || admission_seq == 0 ||
		admission_seq >= UINT64_MAX - 1)
		return PS_STATUS_ERROR;
	ch = ls_chan_for_key_klass_stamped(&key, PS_KLASS_CONTROL, timeline);
	ch->key.klass = PS_KLASS_CONTROL;
	if ((ls_client.frontend_capabilities & PS_FRONTEND_CAP_ATOMIC_PINS) == 0)
		return PS_STATUS_ERROR;
	ch->opcode = PS_OP_RETENTION_PIN_SET;
	ch->timeline = timeline;
	ch->blocknum = owner_kind;
	ch->old_nblocks = generation;
	ch->parent_timeline = resources;
	ch->req_seq = owner_id;
	ch->req_lsn = lsn;
	ch->nblocks = (uint32) admission_seq;
	ch->pad1 = (uint32) (admission_seq >> 32);
	return ls_exec_wait(ch, timeout_ms);
}

uint8
pagestore_localsvc_retention_reserve_timeout(uint32 timeline,
									 uint32 owner_kind, uint64 owner_id,
									 uint32 generation, uint32 resources,
									 uint64 lsn, uint64 *admission_seq,
									 int timeout_ms)
{
	PageStoreRelKey key = {0};
	PsChannel  *ch;
	uint8		status;

	*admission_seq = 0;
	if (generation == 0)
		return PS_STATUS_ERROR;
	ch = ls_chan_for_key_klass_stamped(&key, PS_KLASS_CONTROL, timeline);
	ch->key.klass = PS_KLASS_CONTROL;
	if ((ls_client.frontend_capabilities & PS_FRONTEND_CAP_ATOMIC_PINS) == 0)
		return PS_STATUS_ERROR;
	ch->opcode = PS_OP_RETENTION_PIN_RESERVE;
	ch->timeline = timeline;
	ch->blocknum = owner_kind;
	ch->old_nblocks = generation;
	ch->parent_timeline = resources;
	ch->req_seq = owner_id;
	ch->req_lsn = lsn;
	status = ls_exec_wait(ch, timeout_ms);
	if (status == PS_STATUS_OK && ch->datalen == sizeof(*admission_seq))
		memcpy(admission_seq, ch->data, sizeof(*admission_seq));
	else if (status == PS_STATUS_OK)
		status = PS_STATUS_ERROR;
	return status;
}

/* A successful DROP leaves the store-side generation tombstone in place. */
uint8
pagestore_localsvc_retention_drop(uint32 timeline, uint32 owner_kind,
								  uint64 owner_id, uint32 generation)
{
	return pagestore_localsvc_retention_drop_timeout(timeline, owner_kind,
												  owner_id, generation, 0);
}

uint8
pagestore_localsvc_retention_drop_timeout(uint32 timeline, uint32 owner_kind,
										  uint64 owner_id, uint32 generation,
										  int timeout_ms)
{
	PageStoreRelKey key = {0};
	PsChannel  *ch;

	if (generation == 0)
		return PS_STATUS_ERROR;
	ch = ls_chan_for_key_klass_stamped(&key, PS_KLASS_CONTROL, timeline);
	ch->key.klass = PS_KLASS_CONTROL;
	ch->opcode = PS_OP_RETENTION_PIN_DROP;
	ch->timeline = timeline;
	ch->blocknum = owner_kind;
	ch->old_nblocks = generation;
	ch->req_seq = owner_id;
	return ls_exec_wait(ch, timeout_ms);
}

/*
 * Drop a retention owner while explicitly naming the timeline incarnation.
 * This is used by the controller, which may be managing a timeline that is
 * not locally bound in the current backend.  In particular, do not use the
 * stamped channel helper here: doing so would silently replace the supplied
 * immutable token with the local timeline binding.
 */
uint8
pagestore_localsvc_retention_drop_with_incarnation(uint32 timeline,
										   uint32 owner_kind,
										   uint64 owner_id,
										   uint32 generation,
										   uint64 incarnation)
{
	PageStoreRelKey key = {0};
	PsChannel  *ch;

	if (owner_id == 0 || generation == 0 || incarnation == 0)
		return PS_STATUS_ERROR;
	ch = ls_chan_for_key_klass(&key, PS_KLASS_CONTROL);
	ls_fill_key(ch, &key);
	ch->key.klass = PS_KLASS_CONTROL;
	ch->timeline = timeline;
	ch->incarnation = incarnation;
	ch->opcode = PS_OP_RETENTION_PIN_DROP;
	ch->blocknum = owner_kind;
	ch->old_nblocks = generation;
	ch->req_seq = owner_id;
	return ls_exec_wait(ch, 0);
}

uint8
pagestore_localsvc_retention_lookup(uint32 timeline, uint32 owner_kind,
									uint64 owner_id, PsRetentionPin *pin,
									bool *found, int timeout_ms)
{
	PageStoreRelKey key = {0};
	PsChannel  *ch = ls_chan_for_key_klass_stamped(&key, PS_KLASS_CONTROL,
													timeline);
	uint8		status;

	ch->key.klass = PS_KLASS_CONTROL;
	ch->opcode = PS_OP_RETENTION_PIN_LOOKUP;
	ch->timeline = timeline;
	ch->blocknum = owner_kind;
	ch->req_seq = owner_id;
	status = ls_exec_wait(ch, timeout_ms);
	if (found != NULL)
		*found = status == PS_STATUS_OK && ch->result != 0;
	if (pin != NULL && status == PS_STATUS_OK && ch->result != 0)
	{
		memset(pin, 0, sizeof(*pin));
		pin->timeline = ch->timeline;
		pin->owner_kind = ch->blocknum;
		pin->resources = ch->parent_timeline;
		pin->generation = ch->old_nblocks;
		pin->owner_id = ch->req_seq;
		pin->lsn = ch->req_lsn;
		if (ch->datalen != sizeof(pin->admission_seq))
			return PS_STATUS_ERROR;
		memcpy(&pin->admission_seq, ch->data, sizeof(pin->admission_seq));
	}
	return status;
}

/*
 * Enumerate the durable retention registry.  Keep a missing index distinct
 * from an IPC/daemon failure so a restarting controller can reconcile the
 * complete owner set without treating an error as end-of-enumeration.
 */
uint8
pagestore_localsvc_retention_get(uint32 index, PsRetentionPin *pin,
								 uint32 *count, uint64 *epoch, bool *found)
{
	PageStoreRelKey key = {0};
	PsChannel  *ch;
	PsRetentionGetResult result;
	uint8		status;

	if (pin != NULL)
		memset(pin, 0, sizeof(*pin));
	if (count != NULL)
		*count = 0;
	if (found != NULL)
		*found = false;
	if (epoch == NULL)
		return PS_STATUS_ERROR;

	ch = ls_chan_for_key_klass_stamped(&key, PS_KLASS_CONTROL,
													(uint32) localsvc_timeline);
	ch->key.klass = PS_KLASS_CONTROL;
	ch->opcode = PS_OP_RETENTION_PIN_GET;
	ch->blocknum = index;
	ch->req_lsn = *epoch;
	status = ls_exec_wait(ch, 0);
	if (status != PS_STATUS_OK)
	{
		if (status == PS_STATUS_STALE)
			*epoch = 0;
		return status;
	}
	if (ch->datalen != sizeof(result))
		return PS_STATUS_ERROR;
	memcpy(&result, ch->data, sizeof(result));
	*epoch = result.mutation_epoch;
	if (count != NULL)
		*count = ch->nblocks;
	if (ch->result == 0)
		return PS_STATUS_OK;
	if (pin != NULL)
	{
		pin->timeline = ch->timeline;
		pin->owner_kind = ch->blocknum;
		pin->resources = ch->parent_timeline;
		pin->generation = ch->old_nblocks;
		pin->owner_id = ch->req_seq;
		pin->lsn = ch->req_lsn;
		pin->admission_seq = result.admission_seq;
	}
	if (found != NULL)
		*found = true;
	return PS_STATUS_OK;
}

/*
 * Create a branch (new timeline) forking from parent_tl at branch_lsn.  This is
 * an O(1) metadata operation in the daemon -- no page data is copied.  Exposed
 * for the pagestore_create_branch() SQL function.
 */
static bool
pagestore_localsvc_create_branch_impl(uint32 new_tl, uint32 parent_tl,
									  uint64 branch_lsn, uint64 target_incarnation,
									  uint64 parent_incarnation, bool proven,
									  uint32 source, uint64 source_incarnation)
{
	PsChannel  *ch = ls_chan();

	if (localsvc_read_lsn != 0)
		ls_reject_pinned_write("branch creation");

	if (proven)
		pagestore_localsvc_require_branch_seq();
	ch->is_redo = proven ? PS_BRANCH_R2_PROVEN : 0;
	if (source != 0)
	{
		pagestore_localsvc_require_reusable_base();
		ch->is_redo = PS_BRANCH_REUSE_BASE;
		ch->blocknum = source;
		ch->req_floor_lsn = source_incarnation;
	}
	ch->opcode = PS_OP_CREATE_BRANCH;
	ch->timeline = new_tl;
	ch->parent_timeline = parent_tl;
	ch->req_lsn = branch_lsn;
	ch->incarnation = target_incarnation;
	ch->req_seq = parent_incarnation;
	ch->result = 0;
	ls_exec(ch);
	if (proven && (ch->result & PS_BRANCH_RESULT_FINITE) == 0)
		ereport(ERROR, (errmsg("safe branch preparation refused an unbounded legacy branch"),
						errhint("Use a fresh timeline and receipt path.")));
	return (ch->result & PS_BRANCH_RESULT_NEW) != 0;
}

bool
pagestore_localsvc_create_branch(uint32 new_tl, uint32 parent_tl,
								 uint64 branch_lsn, uint64 target_incarnation,
								 uint64 parent_incarnation)
{
	return pagestore_localsvc_create_branch_impl(new_tl, parent_tl, branch_lsn,
												 target_incarnation, parent_incarnation, false, 0, 0);
}

bool
pagestore_localsvc_create_branch_proven(uint32 new_tl, uint32 parent_tl,
										uint64 branch_lsn, uint64 target_incarnation,
										uint64 parent_incarnation)
{
	return pagestore_localsvc_create_branch_impl(new_tl, parent_tl, branch_lsn,
												 target_incarnation, parent_incarnation, true, 0, 0);
}

void
pagestore_localsvc_require_reusable_base(void)
{
	pagestore_localsvc_require_branch_seq();
	if (!(ls_client.frontend_capabilities & PS_FRONTEND_CAP_REUSE_BASE))
		ereport(ERROR, (errmsg("pagestore daemon does not support reusable branch bases")));
}

void
pagestore_localsvc_share_wal(uint32 child, uint32 parent, uint64 fork,
							 uint64 incarnation, uint64 parent_incarnation,
							 uint64 floor, uint64 end)
{
	PsChannel  *ch = ls_chan();

	if (localsvc_read_lsn != 0)
		ls_reject_pinned_write("branch WAL sharing");
	if (!(ls_client.frontend_capabilities & PS_FRONTEND_CAP_SHARED_WAL))
		ereport(ERROR, (errmsg("pagestore daemon does not support shared branch WAL")));
	ch->opcode = PS_OP_CREATE_BRANCH;
	ch->is_redo = PS_BRANCH_SHARE_WAL;
	ch->timeline = child;
	ch->parent_timeline = parent;
	ch->req_lsn = fork;
	ch->req_floor_lsn = floor;
	ch->incarnation = incarnation;
	ch->req_seq = parent_incarnation;
	ch->datalen = sizeof(end);
	memcpy(ch->data, &end, sizeof(end));
	ls_exec(ch);
	if (ch->result != PS_BRANCH_RESULT_FINITE)
		ereport(ERROR, (errmsg("pagestore refused the shared WAL interval")));
}

void
pagestore_localsvc_reuse_base(uint32 child, uint32 parent, uint64 fork,
							   uint64 incarnation, uint64 parent_incarnation,
							   uint32 source, uint64 source_incarnation)
{
	if (source == 0 || source_incarnation == 0)
		elog(ERROR, "invalid source for reusable branch base");
	(void) pagestore_localsvc_create_branch_impl(child, parent, fork, incarnation,
												parent_incarnation, true, source, source_incarnation);
}

/*
 * Ship a chunk of WAL (len bytes starting at WAL position start_lsn) to the
 * daemon, tagged with this process's timeline.  Used by the archive module to
 * stream completed WAL segments into the store.  len must be <= PS_IO_UNIT.
 */
void
pagestore_localsvc_wal_append(uint64 start_lsn, const void *data, uint32 len)
{
	pagestore_localsvc_wal_append_for(localsvc_timeline,
									  ls_expected_incarnation(localsvc_timeline),
									  start_lsn, data, len);
}

void
pagestore_localsvc_wal_append_for(uint32 timeline, uint64 incarnation,
								  uint64 start_lsn, const void *data, uint32 len)
{
	PsChannel  *ch = ls_chan();

	if (localsvc_read_lsn != 0)
		ls_reject_pinned_write("WAL append");
	if (len > PS_IO_UNIT)
		elog(ERROR, "oversized pagestore WAL append");

	ch->timeline = timeline;
	ch->opcode = PS_OP_WAL_APPEND;
	ch->incarnation = incarnation;
	ch->req_lsn = start_lsn;
	ch->datalen = len;
	memcpy(ch->data, data, len);
	ls_exec(ch);
}

/* End of the WAL prefix durably shipped for this compute's timeline. */
uint64
pagestore_localsvc_wal_end(void)
{
	return pagestore_localsvc_wal_end_timeout(0);
}

uint64
pagestore_localsvc_wal_end_timeout(int timeout_ms)
{
	return pagestore_localsvc_wal_end_for(localsvc_timeline,
										   ls_expected_incarnation(localsvc_timeline),
										   timeout_ms);
}

uint64
pagestore_localsvc_wal_end_for(uint32 timeline, uint64 incarnation, int timeout_ms)
{
	PsChannel  *ch = ls_chan();

	ch->timeline = timeline;
	ch->opcode = PS_OP_WAL_SIZE;
	ch->incarnation = incarnation;
	ls_exec_timeout(ch, timeout_ms);
	return ch->req_lsn;
}

/*
 * Read up to 'len' bytes of shipped WAL starting at 'start_lsn' from a SPECIFIC
 * timeline's log on the store (not necessarily this backend's).  Used to serve a
 * branch's ancestor WAL records for cross-branch redo.  Returns the byte count.
 */
int
pagestore_localsvc_wal_read(uint32 timeline, uint64 start_lsn, uint32 len,
							void *out)
{
	uint64		incarnation = ls_expected_incarnation(timeline);
	PsChannel  *ch = ls_chan();
	int			n;

	ch->timeline = timeline;
	ch->opcode = PS_OP_WAL_READ;
	ch->incarnation = incarnation;
	ch->req_lsn = start_lsn;
	ch->datalen = len;
	ls_exec(ch);
	n = (int) ch->result;
	if (n > (int) len)
		n = (int) len;
	memcpy(out, ch->data, (size_t) n);
	return n;
}

/* This backend's current timeline (0 = main, >0 = a branch). */
uint32
pagestore_localsvc_timeline(void)
{
	return (uint32) localsvc_timeline;
}

/* The pinned read horizon (pagestore.read_lsn), 0 when this is a writer. */
/*
 * As-of size/existence queries for SQL-level tests: NBLOCKS/EXISTS with an
 * explicit horizon instead of this backend's own pin.
 */
uint64
pagestore_localsvc_nblocks_asof(const PageStoreRelKey *key, uint64 lsn)
{
	PsChannel  *ch = ls_chan_for_key_stamped(key);

	ch->opcode = PS_OP_NBLOCKS;
	ch->req_lsn = lsn;
	ls_exec(ch);
	return ch->result;
}

/*
 * Newest position at or below lsn at which the block was definitively outside
 * its relation (creation, truncate, unlink), or zero when none is retained.
 */
bool
pagestore_localsvc_block_death_asof(const PageStoreRelKey *key,
									BlockNumber blocknum, uint64 lsn,
									uint64 *death_out, uint64 *seq_out)
{
	PsChannel  *ch = ls_chan_for_key_stamped(key);

	ch->opcode = PS_OP_BLOCK_DEATH;
	ch->blocknum = blocknum;
	ch->req_lsn = lsn;
	ls_exec(ch);
	*death_out = 0;
	*seq_out = 0;
	if (ch->status != PS_STATUS_OK)
		return false;
	*death_out = ch->req_lsn;
	*seq_out = ch->req_seq;
	return true;
}

/* Relation size as of lsn, or false when the daemon refuses the horizon:
 * redo must not read a refused answer as "the block does not exist". */
bool
pagestore_localsvc_nblocks_asof_checked(const PageStoreRelKey *key, uint64 lsn,
										uint64 *nblocks_out)
{
	PsChannel  *ch = ls_chan_for_key_stamped(key);

	ch->opcode = PS_OP_NBLOCKS;
	ch->req_lsn = lsn;
	ls_exec(ch);
	*nblocks_out = ch->result;
	return ch->status == PS_STATUS_OK;
}

int
pagestore_localsvc_exists_asof(const PageStoreRelKey *key, uint64 lsn)
{
	PsChannel  *ch = ls_chan_for_key_stamped(key);

	ch->opcode = PS_OP_EXISTS;
	ch->req_lsn = lsn;
	ls_exec(ch);
	return ch->result != 0;
}

uint64
pagestore_localsvc_read_lsn(void)
{
	return localsvc_read_lsn;
}

uint32
pagestore_localsvc_read_epoch(void)
{
	return localsvc_read_epoch;
}

void
pagestore_localsvc_adopt_read_view(uint64 read_lsn, uint64 read_seq,
								   uint32 read_epoch)
{
	Assert(localsvc_read_lsn != 0);
	Assert(read_lsn >= localsvc_read_lsn);
	Assert(read_seq != 0);
	Assert(read_epoch != 0);

	localsvc_read_lsn = read_lsn;
	localsvc_read_seq = read_seq;
	localsvc_read_seq_loaded = true;
	localsvc_read_epoch = read_epoch;
}

/* Record in the store that the WAL record at 'lsn' modifies (key, block). */
void
pagestore_localsvc_walidx_add(const PageStoreRelKey *key, BlockNumber block,
							  uint64 lsn)
{
	PsChannel  *ch = ls_chan_for_key_stamped(key);

	if (localsvc_read_lsn != 0)
		ls_reject_pinned_write("WAL index append");

	ch->opcode = PS_OP_WAL_INDEX_ADD;
	ch->blocknum = block;
	ch->req_lsn = lsn;
	/* The stamped channel carries the local timeline token. */
	ls_exec(ch);
}

void
pagestore_localsvc_walidx_add_batch(const PageStoreWalIndexEntry *entries,
									int nentries)
{
	PsWalIndexEntry *wire;
	uint32		nshards;
	uint64		incarnation;

	if (nentries <= 0)
		return;
	if (localsvc_read_lsn != 0)
		ls_reject_pinned_write("WAL index append");
	incarnation = ls_expected_incarnation((uint32) localsvc_timeline);
	ls_attach();
	nshards = ls_nshards;
	wire = palloc(PS_IO_UNIT);
	for (uint32 shard = 0; shard < nshards; shard++)
	{
		int			count = 0;
		PsChannel  *ch;

		for (int i = 0; i < nentries; i++)
		{
			PsKey		key;

			key.spcOid = entries[i].key.spcOid;
			key.dbOid = entries[i].key.dbOid;
			key.relNumber = entries[i].key.relNumber;
			key.forkNum = entries[i].key.forkNum;
			key.klass = PS_KLASS_RELATION;
			if (ps_key_shard(&key, nshards) != shard)
				continue;
			if ((count + 1) * sizeof(PsWalIndexEntry) > PS_IO_UNIT)
				elog(ERROR, "pagestore WAL index batch is too large");
			wire[count].key = key;
			wire[count].block = entries[i].block;
			wire[count].flags = entries[i].flags;
			wire[count].lsn = entries[i].lsn;
			wire[count].end_lsn = entries[i].end_lsn;
			count++;
		}
		if (count == 0)
			continue;
		ch = ls_chan();
		ch->key = wire[0].key;
		ch->timeline = (uint32) localsvc_timeline;
		ch->opcode = PS_OP_WAL_INDEX_ADD_BATCH;
		ch->incarnation = incarnation;
		ch->nblocks = count;
		ch->datalen = count * sizeof(PsWalIndexEntry);
		memcpy(ch->data, wire, ch->datalen);
		ls_exec(ch);
	}
	pfree(wire);
}

/* Number of indexed WAL records that modify (key, block) on this timeline. */
int
pagestore_localsvc_walidx_count(const PageStoreRelKey *key, BlockNumber block)
{
	PsWalRec  *recs;
	int			n = pagestore_localsvc_walidx_get(key, block, PG_UINT64_MAX, &recs);

	pfree(recs);
	return n;
}

/* Fetch every record LSN <= lsn_max in ascending (LSN,timeline) order. */
int
pagestore_localsvc_walidx_get(const PageStoreRelKey *key, BlockNumber block,
							  uint64 lsn_max, PsWalRec **out)
{
	const int	batch_max = PS_IO_UNIT / sizeof(PsWalRec);
	PsWalRec  *result = palloc(sizeof(*result));
	int			nresult = 0;
	int			capacity = 1;

	for (;;)
	{
		PsChannel  *ch = ls_chan_for_key_stamped(key);
		int			n;

		ch->opcode = PS_OP_WAL_INDEX_GET;
		ch->blocknum = block;
		ch->nblocks = batch_max;
		ch->req_lsn = lsn_max;
		ch->pad1 = 0;
		ch->req_seq = 0;
		ch->parent_timeline = 0;
		if (nresult > 0)
		{
			ch->pad1 = 1;
			ch->req_seq = result[nresult - 1].lsn;
			ch->parent_timeline = result[nresult - 1].timeline;
		}
		ls_exec(ch);
		n = (int) ch->result;
		if (n > 0)
		{
			int			required;

			if (nresult > PG_INT32_MAX - n)
				elog(ERROR, "pagestore WAL index result is too large");
			required = nresult + n;
			if (required > capacity)
			{
				while (capacity < required)
				{
					if (capacity > PG_INT32_MAX / 2)
					{
						capacity = required;
						break;
					}
					capacity *= 2;
				}
				result = repalloc_array(result, PsWalRec, capacity);
			}
			memcpy(&result[nresult], ch->data, (size_t) n * sizeof(*result));
			nresult = required;
		}
		if (n < batch_max)
			break;
	}
	*out = result;
	return nresult;
}

uint64
pagestore_localsvc_walidx_progress(void)
{
	uint64		incarnation = ls_expected_incarnation((uint32) localsvc_timeline);
	PsChannel  *ch = ls_chan();

	ch->opcode = PS_OP_WAL_INDEX_PROGRESS;
	ch->timeline = (uint32) localsvc_timeline;
	ch->req_lsn = 0;
	ch->req_floor_lsn = 0;
	ch->req_seq = 0;
	ch->incarnation = incarnation;
	ls_exec(ch);
	return ch->req_lsn;
}

void
pagestore_localsvc_walidx_commit(uint64 start_lsn, uint64 end_lsn)
{
	uint64		incarnation = ls_expected_incarnation((uint32) localsvc_timeline);
	PsChannel  *ch = ls_chan();

	if (localsvc_read_lsn != 0)
		ls_reject_pinned_write("WAL index progress");
	ch->opcode = PS_OP_WAL_INDEX_PROGRESS;
	ch->timeline = (uint32) localsvc_timeline;
	ch->req_lsn = start_lsn;
	ch->req_seq = end_lsn;
	ch->incarnation = incarnation;
	ls_exec(ch);
}

/* One owner snapshot. A zero fork means there is no retained active base.
 * A false return identifies an older owner without progress reporting. */
bool
pagestore_localsvc_wal_time_status(PsWalTimePoint *point, uint64 *shipped, uint64 *saved)
{
	PsChannel  *ch = ls_chan();
	uint64		system_id = point->system_id;

	if (!(ls_client.frontend_capabilities & PS_FRONTEND_CAP_WAL_TIME_STATUS))
		return false;
	ch->opcode = PS_OP_WAL_TIME_STATUS;
	ch->timeline = (uint32) localsvc_timeline;
	ch->incarnation = ls_expected_incarnation(ch->timeline);
	ch->datalen = sizeof(*point);
	memcpy(ch->data, point, sizeof(*point));
	ls_exec(ch);
	*shipped = ch->req_lsn;
	*saved = ch->req_seq;
	if (ch->result == 0)
	{
		memset(point, 0, sizeof(*point));
		return true;
	}
	if (ch->result != 1 || ch->datalen != sizeof(*point))
		elog(ERROR, "invalid WAL time index status response");
	memcpy(point, ch->data, sizeof(*point));
	if (point->system_id != system_id || !point->switch_lsn ||
		point->switch_lsn >= point->fork_lsn || point->fork_lsn > point->end_lsn ||
		point->end_lsn > *shipped ||
		(*saved && (*saved < point->fork_lsn || *saved > point->end_lsn)))
		elog(ERROR, "invalid WAL time index horizons");
	return true;
}

/* An older owner or an unavailable cache just costs a sequential scan. */
bool
pagestore_localsvc_wal_time_point(PsWalTimePoint *point, PsOpcode op)
{
	PsChannel  *ch = ls_chan();
	PsWalTimePoint reply;
	uint32		cap = op == PS_OP_WAL_TIME_LOOKUP || op == PS_OP_WAL_TIME_ADD ?
		PS_FRONTEND_CAP_WAL_TIME_INDEX : PS_FRONTEND_CAP_WAL_TIME_ARCHIVE;

	if (!(ls_client.frontend_capabilities & cap))
		return false;
	ch->opcode = op;
	ch->timeline = (uint32) localsvc_timeline;
	ch->incarnation = ls_expected_incarnation(ch->timeline);
	ch->datalen = sizeof(*point);
	memcpy(ch->data, point, sizeof(*point));
	if (ls_exec_wait(ch, 0) != PS_STATUS_OK || ch->result != 1)
		return false;
	if (op != PS_OP_WAL_TIME_LOOKUP && op != PS_OP_WAL_TIME_SOURCE)
		return true;
	if (ch->datalen != sizeof(reply))
		return false;
	memcpy(&reply, ch->data, sizeof(reply));
	if (op == PS_OP_WAL_TIME_SOURCE)
	{
		if (reply.system_id != point->system_id || !reply.switch_lsn ||
			reply.switch_lsn >= reply.fork_lsn || reply.fork_lsn >= point->end_lsn)
			return false;
		*point = reply;
		return true;
	}
	if (reply.system_id != point->system_id || reply.switch_lsn != point->switch_lsn ||
		reply.fork_lsn != point->fork_lsn || reply.start_lsn < point->fork_lsn ||
		reply.end_lsn <= reply.start_lsn || reply.end_lsn > point->end_lsn ||
		reply.max_time > point->max_time)
		return false;
	*point = reply;
	return true;
}

static bool
pagestore_localsvc_archive_progress_call(uint32 timeline, uint64 incarnation,
										 PsOpcode opcode, uint32 capability,
										 const void *request, uint32 request_len,
										 PsArchiveProgress *result,
										 uint32 *result_flags,
										 int timeout_ms)
{
	PageStoreRelKey key = {0};
	PsChannel  *ch;
	uint32		status;
	volatile bool ok = false;
	MemoryContext callercontext = CurrentMemoryContext;

	if (result == NULL || (request_len != 0 && request == NULL) ||
		request_len > PS_IO_UNIT)
		return false;
	PG_TRY();
	{
		/* Background workers may make this their first localsvc operation. */
		ls_attach();
		if ((ls_client.frontend_capabilities & capability) != 0)
		{
			ch = ls_chan_for_key_klass_stamped(&key, PS_KLASS_CONTROL, timeline);
			ch->key.klass = PS_KLASS_CONTROL;
			ch->timeline = timeline;
			ch->incarnation = incarnation;
			ch->opcode = opcode;
			ch->result = 0;
			ch->datalen = request_len;
			if (request_len != 0)
				memcpy(ch->data, request, request_len);
			status = ls_exec_wait(ch, timeout_ms);
			if (status == PS_STATUS_OK &&
				ch->datalen == PS_ARCHIVE_PROGRESS_FORMAT_BYTES &&
				ps_archive_progress_decode(result, ch->data, ch->datalen) == 0)
			{
				if (result_flags != NULL)
					*result_flags = ch->result;
				ok = true;
			}
		}
	}
	PG_CATCH();
	{
		ErrorData  *edata;

		MemoryContextSwitchTo(callercontext);
		edata = CopyErrorData();

		if (edata->sqlerrcode == ERRCODE_QUERY_CANCELED ||
			edata->sqlerrcode == ERRCODE_ADMIN_SHUTDOWN)
		{
			FreeErrorData(edata);
			PG_RE_THROW();
		}
		FlushErrorState();
		FreeErrorData(edata);
	}
	PG_END_TRY();
	return ok;
}

bool
pagestore_localsvc_archive_progress_snapshot(uint32 timeline, uint64 incarnation,
												 PsArchiveProgress *result,
												 int timeout_ms)
{
	return pagestore_localsvc_archive_progress_call(timeline, incarnation,
		PS_OP_ARCHIVE_PROGRESS_SNAPSHOT,
		PS_FRONTEND_CAP_ARCHIVE_PROGRESS_SNAPSHOT, NULL, 0, result, NULL,
		timeout_ms);
}

bool
pagestore_localsvc_archive_progress_authorized_snapshot(uint32 timeline,
												 uint64 incarnation,
															 PsArchiveProgress *result,
															 int timeout_ms)
{
	return pagestore_localsvc_archive_progress_call(timeline, incarnation,
		PS_OP_ARCHIVE_PROGRESS_AUTHORIZED_SNAPSHOT,
		PS_FRONTEND_CAP_ARCHIVE_PROGRESS_COORDINATION, NULL, 0, result, NULL,
		timeout_ms);
}

bool
pagestore_localsvc_archive_progress_start(uint32 timeline, uint64 incarnation,
											  uint64 expected_attempt,
											  uint64 nonce_hi, uint64 nonce_lo,
											  uint64 marker, uint64 original_limit,
											  uint64 max_extra,
											  PsArchiveProgress *result,
											  bool *replayed, int timeout_ms)
{
	PsArchiveProgressStartRequest request = {expected_attempt, nonce_hi, nonce_lo,
		marker, incarnation};
	uint32 flags = 0;
	bool ok;

	(void) original_limit;
	(void) max_extra;
	ok = pagestore_localsvc_archive_progress_call(timeline, incarnation,
		PS_OP_ARCHIVE_PROGRESS_START, PS_FRONTEND_CAP_ARCHIVE_PROGRESS_COORDINATION,
		&request, sizeof(request), result, &flags, timeout_ms);
	if (replayed != NULL)
		*replayed = ok && (flags & PS_ARCHIVE_PROGRESS_START_REPLAYED) != 0;
	return ok;
}

bool
pagestore_localsvc_archive_progress_safe(uint32 timeline, uint64 incarnation,
										 uint64 attempt, uint64 marker,
										 uint64 safe_lsn,
										 PsArchiveProgress *result,
										 int timeout_ms)
{
	PsArchiveProgressSafeRequest request = {incarnation, attempt, marker, safe_lsn};
	return pagestore_localsvc_archive_progress_call(timeline, incarnation,
		PS_OP_ARCHIVE_PROGRESS_SAFE, PS_FRONTEND_CAP_ARCHIVE_PROGRESS_COORDINATION,
		&request, sizeof(request), result, NULL, timeout_ms);
}

bool
pagestore_localsvc_archive_progress_freeze(uint32 timeline,
											  uint64 incarnation,
											  uint64 attempt, uint64 marker,
											  uint64 original_limit,
											  uint64 max_extra,
											  PsArchiveProgress *result,
											  int timeout_ms)
{
	PsArchiveProgressFreezeRequest request = {incarnation, attempt, marker,
		original_limit, max_extra};
	return pagestore_localsvc_archive_progress_call(timeline, incarnation,
		PS_OP_ARCHIVE_PROGRESS_FREEZE,
		PS_FRONTEND_CAP_ARCHIVE_PROGRESS_COORDINATION,
		&request, sizeof(request), result, NULL, timeout_ms);
}

bool
pagestore_localsvc_archive_progress_prepare(uint32 timeline, uint64 incarnation,
										uint64 attempt, uint64 marker,
										uint64 target, uint64 target_end,
										uint32 candidate_wal_tli,
										PsArchiveProgress *result,
										int timeout_ms)
{
	PsArchiveProgressPrepareRequest request = {incarnation, attempt, marker,
		target, target_end, candidate_wal_tli, 0};
	return pagestore_localsvc_archive_progress_call(timeline, incarnation,
		PS_OP_ARCHIVE_PROGRESS_PREPARE, PS_FRONTEND_CAP_ARCHIVE_PROGRESS_COORDINATION,
		&request, sizeof(request), result, NULL, timeout_ms);
}

bool
pagestore_localsvc_archive_progress_activate(uint32 timeline,
											 uint64 incarnation, uint64 attempt,
											 uint64 marker, uint64 target,
											 uint64 target_end,
											 uint32 candidate_wal_tli,
											 PsArchiveProgress *result,
											 int timeout_ms)
{
	PsArchiveProgressPrepareRequest request = {incarnation, attempt, marker,
		target, target_end, candidate_wal_tli, 0};
	return pagestore_localsvc_archive_progress_call(timeline, incarnation,
		PS_OP_ARCHIVE_PROGRESS_ACTIVATE,
		PS_FRONTEND_CAP_ARCHIVE_PROGRESS_COORDINATION,
		&request, sizeof(request), result, NULL, timeout_ms);
}

/* Return this timeline's parent and fork point, or false for the root. */
bool
pagestore_localsvc_timeline_parent(uint32 timeline, uint32 *parent_timeline,
								   uint64 *branch_lsn)
{
	return pagestore_localsvc_timeline_parent_timeout(timeline,
													 parent_timeline, branch_lsn, 0);
}

bool
pagestore_localsvc_timeline_parent_timeout(uint32 timeline,
										  uint32 *parent_timeline,
										  uint64 *branch_lsn,
										  int timeout_ms)
{
	uint64		parent_incarnation;

	return pagestore_localsvc_timeline_info(timeline, parent_timeline,
												branch_lsn, &parent_incarnation,
												timeout_ms);
}

/* Return parent/fork metadata using the exact token already bound for the
 * queried timeline.  The daemon returns the parent's immutable token in
 * req_seq; a missing token is not a usable ancestry response. */
bool
pagestore_localsvc_timeline_info(uint32 timeline, uint32 *parent_timeline,
								 uint64 *branch_lsn,
								 uint64 *parent_incarnation,
								 int timeout_ms)
{
	PsChannel  *ch;

	if (timeline >= LS_MAX_TIMELINES || parent_timeline == NULL ||
		branch_lsn == NULL || parent_incarnation == NULL)
		return false;
	ch = ls_chan();
	ch->opcode = PS_OP_TIMELINE_INFO;
	ch->timeline = timeline;
	ch->incarnation = ls_expected_incarnation(timeline);
	ch->req_lsn = 0;
	ch->req_floor_lsn = 0;
	ch->req_seq = 0;
	ch->parent_timeline = 0;
	ch->result = 0;
	ls_exec_timeout(ch, timeout_ms);
	if (ch->result == 0 || ch->req_seq == 0 ||
		ch->parent_timeline >= LS_MAX_TIMELINES)
		return false;
	*parent_timeline = ch->parent_timeline;
	*branch_lsn = ch->req_lsn;
	*parent_incarnation = ch->req_seq;
	return true;
}

bool
pagestore_localsvc_branch_is_finite(uint32 timeline, uint64 incarnation)
{
	PsChannel  *ch = ls_chan();

	if ((ls_client.frontend_capabilities & PS_FRONTEND_CAP_BRANCH_SEQ) == 0)
		return false;
	ch->opcode = PS_OP_TIMELINE_INFO;
	ch->timeline = timeline;
	ch->incarnation = incarnation;
	ch->req_lsn = 0;
	ch->req_seq = 0;
	ch->req_floor_lsn = 0;
	ch->result = 0;
	ls_exec(ch);
	return ch->result != 0 && ch->req_floor_lsn != 0 &&
		ch->req_floor_lsn != UINT64_MAX;
}

uint8
pagestore_localsvc_begin_delete(uint32 timeline, uint64 expected_incarnation)
{
	return pagestore_localsvc_begin_delete_reason(timeline,
												  expected_incarnation, NULL);
}

/* As above; on failure *reason is the daemon's PsDeleteRefuseReason. */
uint8
pagestore_localsvc_begin_delete_reason(uint32 timeline,
									   uint64 expected_incarnation,
									   uint32 *reason)
{
	PsChannel  *ch = ls_chan();
	uint8		status;

	ch->opcode = PS_OP_BEGIN_DELETE;
	ch->is_redo = 0;
	ch->timeline = timeline;
	ch->req_seq = expected_incarnation;
	ch->result = PS_DELETE_REFUSE_UNAVAILABLE;
	status = ls_exec_wait(ch, 0);
	if (reason != NULL)
		*reason = status == PS_STATUS_OK ? 0 : ch->result;
	return status;
}

bool
pagestore_localsvc_retire_history(uint32 timeline, uint64 incarnation,
								 uint64 parent_incarnation, uint64 fork)
{
	PsChannel  *ch = ls_chan();

	if (!(ls_client.frontend_capabilities & PS_FRONTEND_CAP_RETIRE_HISTORY))
		ereport(ERROR, (errmsg("pagestore daemon does not support history retirement")));
	ch->opcode = PS_OP_BEGIN_DELETE;
	ch->is_redo = PS_RETIRE_HISTORY;
	ch->timeline = timeline;
	ch->parent_timeline = pagestore_localsvc_timeline();
	ch->req_floor_lsn = parent_incarnation;
	ch->req_seq = incarnation;
	ch->req_lsn = fork;
	ch->result = PS_DELETE_REFUSE_UNAVAILABLE;
	if (ls_exec_wait(ch, 0) == PS_STATUS_OK)
		return true;
	if (ch->result == PS_DELETE_REFUSE_OWNER || ch->result == PS_DELETE_REFUSE_DESCENDANT)
		return false;
	ereport(ERROR, (errmsg("pagestore refused history retirement for timeline %u (reason %u)",
						   timeline, ch->result)));
	return false;
}

bool
pagestore_localsvc_timeline_state(uint32 timeline, uint32 *state,
								  uint64 *incarnation)
{
	return pagestore_localsvc_timeline_state_known(timeline, state,
												   incarnation, NULL);
}

/*
 * As above; on failure *undefined says whether the store positively has no
 * such timeline, as opposed to being unable to tell.
 */
bool
pagestore_localsvc_timeline_state_known(uint32 timeline, uint32 *state,
										uint64 *incarnation, bool *undefined)
{
	PsChannel  *ch = ls_chan();

	ch->opcode = PS_OP_TIMELINE_STATE;
	ch->timeline = timeline;
	ch->result = PS_TIMELINE_STATE_UNAVAILABLE;
	if (ls_exec_wait(ch, 0) != PS_STATUS_OK)
	{
		if (undefined != NULL)
			*undefined = ch->result == PS_TIMELINE_STATE_UNDEFINED;
		return false;
	}
	if (state != NULL)
		*state = ch->result;
	if (incarnation != NULL)
		*incarnation = ch->req_seq;
	return true;
}

/*
 * Non-relation object I/O.  The store is keyed by the full PsKey including klass,
 * so a non-relation object (SLRU page, control state, ...) goes through the same
 * CREATE/EXTEND/WRITEV/READV path as a relation page -- only key.klass differs.
 * These take the four identity fields in a PageStoreRelKey (reinterpreted per the
 * class) plus the class explicitly.  ls_fill_key sets klass = RELATION, so we
 * override it after.
 */
void
pagestore_localsvc_obj_write(uint32 klass, const PageStoreRelKey *key,
							 BlockNumber block, const void *page, uint64 version)
{
	pagestore_localsvc_obj_write_timeout(klass, key, block, page, version, 0);
}

/*
 * Like pagestore_localsvc_obj_write, but each mailbox wait is bounded by
 * timeout_ms (0 = wait forever): callers on paths that must not hang on a
 * wedged daemon -- the control-mirror ship points -- turn a stall into an
 * error they can defer and retry.
 */
void
pagestore_localsvc_obj_write_timeout(uint32 klass, const PageStoreRelKey *key,
									 BlockNumber block, const void *page,
									 uint64 version, int timeout_ms)
{
	BlockNumber nb;

	nb = pagestore_localsvc_obj_write_prepare_timeout(klass, key, timeout_ms);
	pagestore_localsvc_obj_write_post_timeout(klass, key, block, page,
											  version, nb, timeout_ms);
}

/*
 * Split-phase variant of obj_write for callers that must know exactly when
 * their bytes can be in flight to the daemon: the preliminary CREATE and
 * NBLOCKS carry no caller data, so a timeout there cannot result in the
 * image being applied late.  Only the WRITEV/EXTEND issued by _post puts
 * the page bytes in flight.  The control mirror freezes its queued image
 * between the two phases.  Returns the object's current block count, to be
 * passed to _post.
 */
static BlockNumber
ls_obj_write_prepare_legacy(uint32 klass,
											 const PageStoreRelKey *key,
											 int timeout_ms)
{
	PsChannel *ch;

	if (localsvc_read_lsn != 0)
		ls_reject_pinned_write("object write");

	ch = ls_chan_for_key_klass_stamped(key, klass, (uint32) localsvc_timeline);

	/* ensure the object's fork exists (tolerate an existing one) */
	ch->key.klass = klass;
	ch->opcode = PS_OP_CREATE;
	ch->is_redo = 1;
	ls_exec_timeout(ch, timeout_ms);

	ls_fill_key(ch, key);
	ch->key.klass = klass;
	ch->opcode = PS_OP_NBLOCKS;
	ls_exec_timeout(ch, timeout_ms);
	return (BlockNumber) ch->result;
}

BlockNumber
pagestore_localsvc_obj_write_prepare_timeout(uint32 klass,
											 const PageStoreRelKey *key,
											 int timeout_ms)
{
	if (localsvc_read_lsn != 0)
		ls_reject_pinned_write("object write");
	/* BEGIN owns creation. Defer legacy diagnostics until post supplies
	 * version zero, so a failed first publication cannot expose an empty fork. */
	if (klass == PS_KLASS_SLRU || klass == PS_KLASS_READER_SNAPSHOT)
		return 0;
	return ls_obj_write_prepare_legacy(klass, key, timeout_ms);
}

static PsChannel *
ls_artifact_channel(uint32 klass, const PageStoreRelKey *key, uint64 version)
{
	PsChannel *ch;

	if (localsvc_read_lsn != 0)
		ls_reject_pinned_write("artifact mutation");
	ch = ls_chan_for_key_klass_stamped(key, klass, (uint32) localsvc_timeline);
	ch->key.klass = klass;
	ch->req_lsn = version;
	ch->req_seq = 0;
	ch->parent_timeline = localsvc_artifact_supersedable ?
		PS_ARTIFACT_REQ_SUPERSEDABLE : 0;
	return ch;
}

/*
 * Enter (on = true) or leave (on = false) automatic-generation mode for this
 * process's artifact requests.  In it, a refusal because the generation is
 * below the page-reclaimed frontier and unfenced is reported by the daemon
 * and by the raised ERROR as superseded (PS_ARTIFACT_REQ_SUPERSEDABLE).
 * Returns whether such a refusal happened since the mode was entered; the
 * caller leaves the mode on both its success and its error path.
 */
bool
pagestore_localsvc_artifact_supersedable(bool on)
{
	bool		superseded = localsvc_artifact_superseded;

	localsvc_artifact_supersedable = on;
	localsvc_artifact_superseded = false;
	return superseded;
}

uint64
pagestore_localsvc_artifact_begin(uint32 klass, const PageStoreRelKey *key,
								  uint64 version, int timeout_ms)
{
	PsChannel  *ch = ls_artifact_channel(klass, key, version);

	if ((ls_client.frontend_capabilities & PS_FRONTEND_CAP_ATOMIC_PINS) == 0)
		ereport(ERROR, (errmsg("pagestore daemon lacks capped artifact capability")));
	ch->opcode = PS_OP_ARTIFACT_BEGIN;
	ch->is_redo = PS_ARTIFACT_BEGIN_CAPPED_READ;
	ls_exec_timeout(ch, timeout_ms);
	{
		uint64		token = ch->req_seq;
		PageStoreRelKey control_key = {0};
		char		control_page[BLCKSZ];

		if (!pagestore_localsvc_obj_read_capped_timeout(PS_KLASS_CONTROL, &control_key,
														PS_CONTROL_IMAGE_BLOCK, version, token, control_page, NULL, timeout_ms))
			ereport(ERROR, (errmsg("pagestore artifact has no retained control era at its publication cap")));
		return token;
	}
}

void
pagestore_localsvc_artifact_commit(uint32 klass, const PageStoreRelKey *key,
	uint64 version, uint64 token, uint32 count, int timeout_ms)
{
	PsChannel *ch = ls_artifact_channel(klass, key, version);
	ch->opcode = PS_OP_ARTIFACT_COMMIT;
	ch->req_seq = token;
	ch->nblocks = count;
	ls_exec_timeout(ch, timeout_ms);
}

void
pagestore_localsvc_artifact_drop(uint32 klass, const PageStoreRelKey *key,
	uint64 version, int timeout_ms)
{
	PsChannel *ch = ls_artifact_channel(klass, key, version);
	ch->opcode = PS_OP_ARTIFACT_DROP;
	ls_exec_timeout(ch, timeout_ms);
}

uint64
pagestore_localsvc_artifact_write(uint32 klass, const PageStoreRelKey *key,
	BlockNumber block, const void *page, uint64 version, uint64 token, int timeout_ms)
{
	PsChannel *ch = ls_artifact_channel(klass, key, version);
	ch->opcode = PS_OP_EXTEND;
	ch->blocknum = block;
	ch->nblocks = 1;
	ch->skip_fsync = 0;
	ch->req_seq = token;
	memcpy(ch->data, page, BLCKSZ);
	ls_exec_timeout(ch, timeout_ms);
	return ch->req_seq;
}

uint64
pagestore_localsvc_obj_write_post_timeout(uint32 klass,
										  const PageStoreRelKey *key,
										  BlockNumber block, const void *page,
										  uint64 version, BlockNumber nb,
										  int timeout_ms)
{
	PsChannel *ch;

	/* Single-page artifacts publish atomically. Multi-page producers use the
	 * explicit begin/write/commit API around the whole object. */
	if (version != 0 && (klass == PS_KLASS_SLRU || klass == PS_KLASS_READER_SNAPSHOT))
	{
		uint64 token = pagestore_localsvc_artifact_begin(klass, key, version, timeout_ms);
		uint64 seq = pagestore_localsvc_artifact_write(klass, key, block, page,
			version, token, timeout_ms);
		pagestore_localsvc_artifact_commit(klass, key, version, token, 1, timeout_ms);
		return seq;
	}
	/* Only unversioned diagnostic writes retain the legacy fork protocol. */
	if (klass == PS_KLASS_SLRU || klass == PS_KLASS_READER_SNAPSHOT)
		nb = ls_obj_write_prepare_legacy(klass, key, timeout_ms);
	ch = ls_chan_for_key_klass_stamped(key, klass,
													(uint32) localsvc_timeline);

	if (localsvc_read_lsn != 0)
		ls_reject_pinned_write("object write");

	ch->key.klass = klass;
	/* overwrite if the block already exists, else append */
	ch->opcode = (block < nb) ? PS_OP_WRITEV : PS_OP_EXTEND;
	ch->blocknum = block;
	ch->nblocks = 1;
	ch->skip_fsync = 0;
	/*
	 * For an SLRU- or control-class object the daemon versions the write by
	 * req_lsn (the caller's cutoff/dirtying/update LSN), so it reads back
	 * as-of an LSN >= that version; ignored for relations (pd_lsn).
	 */
	/* A promoted branch may still emit CONTROL updates below its store cut.
	 * Order those local mutations at the cut, like copied relation pages,
	 * so a new control block can grow after forkmeta has reclaimed the
	 * pre-cut prefix.  The payload retains the actual checkpoint/redo LSN. */
	if (klass == PS_KLASS_CONTROL && localsvc_timeline > 0 &&
		localsvc_timeline < LS_MAX_TIMELINES &&
		version < localsvc_checkpoint_floor[localsvc_timeline])
		version = localsvc_checkpoint_floor[localsvc_timeline];
	ch->req_lsn = version;
	ch->req_seq = 0;
	ch->parent_timeline = 0;	/* never an automatic generation */
	memcpy(ch->data, page, BLCKSZ);
	ls_exec_timeout(ch, timeout_ms);
	return ch->req_seq;
}

void
pagestore_localsvc_obj_read(uint32 klass, const PageStoreRelKey *key,
							BlockNumber block, void *page)
{
	PsChannel  *ch = ls_chan_for_key_klass_stamped(key, klass,
													(uint32) localsvc_timeline);

	ch->key.klass = klass;
	ch->opcode = PS_OP_READV;
	ch->blocknum = block;
	ch->nblocks = 1;
	ch->req_lsn = 0;
	ch->req_floor_lsn = 0;			/* explicit: channels are reused across op kinds */
	ls_exec(ch);
	memcpy(page, ch->data, BLCKSZ);
}

/*
 * As-of read of a non-relation object block (honours branch ancestry).  Returns
 * true if a version <= 'version' was found; on a miss returns false and leaves
 * 'page' zero-filled (so callers can fail closed rather than read a phantom page).
 * If 'resolved' is non-NULL, it receives the version actually resolved (the newest
 * <= 'version'), so a caller wanting an exact-cutoff hit can compare it.
 */
bool
pagestore_localsvc_obj_read_at(uint32 klass, const PageStoreRelKey *key,
							   BlockNumber block, uint64 version, void *page,
							   uint64 *resolved)
{
	return pagestore_localsvc_obj_read_at_timeout(klass, key, block, version,
												 page, resolved, 0);
}

/* Bounded-wait variant; see pagestore_localsvc_obj_write_timeout. */
bool
pagestore_localsvc_obj_read_at_timeout(uint32 klass, const PageStoreRelKey *key,
									   BlockNumber block, uint64 version,
									   void *page, uint64 *resolved,
									   int timeout_ms)
{
	return pagestore_localsvc_obj_read_capped_timeout(klass, key, block, version,
													  klass == PS_KLASS_CONTROL && version == localsvc_read_lsn ? ls_pinned_read_seq() : 0,
													  page, resolved, timeout_ms);
}

bool
pagestore_localsvc_obj_read_capped_timeout(uint32 klass, const PageStoreRelKey *key,
										   BlockNumber block, uint64 version, uint64 seq, void *page, uint64 *resolved,
										   int timeout_ms)
{
	PsChannel  *ch = ls_chan_for_key_klass_stamped(key, klass, (uint32) localsvc_timeline);
	bool		found;

	ch->key.klass = klass;
	ch->opcode = PS_OP_READ_AT;
	ch->blocknum = block;
	ch->req_lsn = version;
	ch->req_seq = seq;
	ls_exec_timeout(ch, timeout_ms);
	memcpy(page, ch->data, BLCKSZ);
	found = ch->result != 0;
	if (resolved)
		*resolved = found ? ch->req_lsn : 0;		/* daemon wrote the resolved ver */
	return found;
}

/* Called from _PG_init to register the GUCs owned by this backend. */
void
pagestore_localsvc_init(void)
{
	DefineCustomStringVariable("pagestore.endpoint",
							   "Endpoint of the cpgd daemon (unix:///path, /path, or tcp://host:port).",
							   NULL,
							   &localsvc_endpoint,
							   "",
							   PGC_POSTMASTER,
							   0,
							   NULL, NULL, NULL);

	DefineCustomStringVariable("pagestore.localsvc_shm",
							   "Deprecated alias for pagestore.endpoint (mapped to a local cpgd UDS socket).",
							   NULL,
							   &localsvc_shm_name,
							   "/pagestore",
							   PGC_POSTMASTER,
							   0,
							   NULL, NULL, NULL);

	DefineCustomStringVariable("pagestore.read_lsn",
							   "Cap every store relation page read at this LSN and refuse store writes.",
							   "The pinned-reader MECHANISM increment (READ_CONSISTENCY_DESIGN.md): "
							   "page reads freeze at R, mutations are refused.  A fully R-consistent "
							   "query compute additionally needs as-of local artifacts (catalogs, "
							   "control, SLRUs -- the prepared-branch flow), as-of size/existence "
							   "metadata, and the running-xacts snapshot; see the design doc's "
							   "increments.  Use the redo pointer of a durably mirrored checkpoint.  "
							   "Empty = a normal writer compute.",
							   &localsvc_read_lsn_str,
							   "",
							   PGC_POSTMASTER,
							   0,
							   ls_check_read_lsn, ls_assign_read_lsn, NULL);

	DefineCustomIntVariable("pagestore.timeline",
							"Timeline (branch) this backend reads and writes on; 0 is the main timeline.",
							NULL,
							&localsvc_timeline,
							0,
							0, 1023,
							PGC_POSTMASTER,
							0,
							NULL, NULL, NULL);
}

/*
 * Pinned-reader command gates.  The read-only transaction default is
 * advisory (any session can SET TRANSACTION READ WRITE), and read-only
 * transactions legitimately admit VACUUM and REINDEX -- both of which
 * generate page-content WAL from paths the page-maintenance suppression
 * does not cover.  Refuse at the executor and utility entry points, before
 * any buffer is dirtied or WAL inserted.
 */
static ExecutorStart_hook_type prev_ExecutorStart = NULL;
static ProcessUtility_hook_type prev_ProcessUtility = NULL;

static void
ls_pinned_executor_start(QueryDesc *queryDesc, int eflags)
{
	PlannedStmt *ps = queryDesc->plannedstmt;

	/* plan-only runs (plain EXPLAIN) execute nothing; upstream skips its
	 * read-only checks for them too */
	if ((eflags & EXEC_FLAG_EXPLAIN_ONLY) == 0)
	{
		if (queryDesc->operation != CMD_SELECT || ps->hasModifyingCTE)
			ereport(ERROR,
					(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
					 errmsg("data modification is not allowed on a pinned reader (pagestore.read_lsn)")));
		if (ps->rowMarks != NIL)
			ereport(ERROR,
					(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
					 errmsg("row locking is not allowed on a pinned reader (pagestore.read_lsn)")));

		/*
		 * A CMD_SELECT feeding an into-rel receiver is CREATE TABLE AS /
		 * SELECT INTO in disguise (e.g. under EXPLAIN ANALYZE, where the
		 * utility gate sees only T_ExplainStmt): it creates and fills a
		 * table.  Refuse by destination, whatever the wrapping.
		 */
		if (queryDesc->dest && queryDesc->dest->mydest == DestIntoRel)
			ereport(ERROR,
					(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
					 errmsg("CREATE TABLE AS is not allowed on a pinned reader (pagestore.read_lsn)")));
	}

	if (prev_ExecutorStart)
		prev_ExecutorStart(queryDesc, eflags);
	else
		standard_ExecutorStart(queryDesc, eflags);
}

static void
ls_pinned_process_utility(PlannedStmt *pstmt, const char *queryString,
						  bool readOnlyTree, ProcessUtilityContext context,
						  ParamListInfo params, QueryEnvironment *queryEnv,
						  DestReceiver *dest, QueryCompletion *qc)
{
	const char *deny = NULL;

	switch (nodeTag(pstmt->utilityStmt))
	{
		case T_VacuumStmt:		/* VACUUM and ANALYZE */
			deny = "VACUUM/ANALYZE";
			break;
		case T_ReindexStmt:
			deny = "REINDEX";
			break;
#if PG_VERSION_NUM >= 190000
		case T_RepackStmt:		/* REPACK (and its CLUSTER/VACUUM FULL legacy forms) */
			deny = "REPACK";
			break;
#else
		/*
		 * Before 19, CLUSTER is its own statement (T_ClusterStmt), not one
		 * of RepackStmt's legacy forms -- deny it explicitly the same way
		 * T_RepackStmt does on 19+.  VACUUM FULL needs no separate case
		 * here: on 18 it is still a plain T_VacuumStmt (VACOPT_FULL is just
		 * a flag on it), and the T_VacuumStmt case above already denies
		 * VACUUM/ANALYZE unconditionally, FULL or not.
		 */
		case T_ClusterStmt:
			deny = "CLUSTER";
			break;
#endif
		case T_CopyStmt:
			if (((CopyStmt *) pstmt->utilityStmt)->is_from)
				deny = "COPY FROM";
			break;
		case T_TransactionStmt:
			/*
			 * PREPARE TRANSACTION / COMMIT PREPARED / ROLLBACK PREPARED are
			 * read-only-legal but write XACT WAL inside critical sections
			 * (twophase.c); refuse them before that becomes a PANIC at the
			 * wal_insert_restricted backstop.  Plain BEGIN/COMMIT/etc. pass.
			 */
			switch (((TransactionStmt *) pstmt->utilityStmt)->kind)
			{
				case TRANS_STMT_PREPARE:
					deny = "PREPARE TRANSACTION";
					break;
				case TRANS_STMT_COMMIT_PREPARED:
					deny = "COMMIT PREPARED";
					break;
				case TRANS_STMT_ROLLBACK_PREPARED:
					deny = "ROLLBACK PREPARED";
					break;
				default:
					break;
			}
			break;
		case T_CheckPointStmt:
			/*
			 * ExecCheckpoint would wake the checkpointer with
			 * CHECKPOINT_FORCE -- and the checkpointer is exactly the
			 * process wal_insert_restricted must exempt, so a manual
			 * CHECKPOINT would insert private WAL the pin exists to avoid.
			 */
			deny = "CHECKPOINT";
			break;
		case T_ExplainStmt:
			/*
			 * EXPLAIN ANALYZE of CREATE TABLE AS / SELECT INTO executes the
			 * creation; the executor gate also refuses the into-rel
			 * destination, but refuse the statement up front too.
			 */
			{
				Query	   *q = castNode(Query,
										 ((ExplainStmt *) pstmt->utilityStmt)->query);

				if (q->commandType == CMD_UTILITY && q->utilityStmt &&
					IsA(q->utilityStmt, CreateTableAsStmt))
					deny = "EXPLAIN of CREATE TABLE AS / SELECT INTO";
			}
			break;
		case T_NotifyStmt:
			/*
			 * Read-only-legal but XID-assigning and pg_notify-SLRU-writing;
			 * the GetNewTransactionId refusal would catch it at pre-commit,
			 * but refuse it up front with the clearer error.
			 */
			deny = "NOTIFY";
			break;
		default:
			break;
	}
	if (deny)
		ereport(ERROR,
				(errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
				 errmsg("%s is not allowed on a pinned reader (pagestore.read_lsn)", deny)));

	if (prev_ProcessUtility)
		prev_ProcessUtility(pstmt, queryString, readOnlyTree, context,
							params, queryEnv, dest, qc);
	else
		standard_ProcessUtility(pstmt, queryString, readOnlyTree, context,
								params, queryEnv, dest, qc);
}

/*
 * Apply the pinned-reader (pagestore.read_lsn) instance-wide side effects.
 * Called from _PG_init AFTER pagestore.backend is final: a pin without the
 * localsvc backend would force the server read-only while capping nothing
 * (passthrough/md reads ignore the horizon), so that combination is refused
 * outright.
 */
void
pagestore_localsvc_pinned_init(bool localsvc_active)
{
	if (localsvc_read_lsn == 0)
		return;
	if (!localsvc_active)
		ereport(ERROR,
				(errmsg("pagestore.read_lsn requires pagestore.backend = 'localsvc'")));

	/*
	 * A pinned reader must not archive WAL, full stop.  Its local WAL
	 * diverges from the timeline writer's, and no archiver-side heuristic
	 * can tell, after the pin is lifted, which retained bytes were private
	 * (a floor recorded at first archive call starts too late after
	 * archiver lag; a mixed segment's private suffix ships as gap-fill
	 * that the store's overlap check has no coverage to refuse).  Refuse
	 * the combination at startup: the operator disables archive_mode for
	 * the pinned run, and on an unpinned restart of the SAME cluster the
	 * completed segments ship as one true chain, gapless.
	 */
	if (XLogArchiveMode != ARCHIVE_MODE_OFF)
		ereport(ERROR,
				(errmsg("a pinned reader (pagestore.read_lsn) must not archive WAL; set archive_mode = off")));

	/*
	 * A pinned reader serves history and must not generate page-content
	 * WAL: replaying that WAL after the pin is lifted would republish stale
	 * as-of-R page images above the writer's shipped versions.  The layers,
	 * outermost first:
	 *
	 * - transaction_read_only_forced makes XactReadOnly non-overridable
	 *   (SET TRANSACTION READ WRITE is refused the way it is during
	 *   recovery), so every PreventCommandIfReadOnly-guarded path -- DML,
	 *   DDL, TRUNCATE, nextval(), COPY FROM -- holds, exactly the hot
	 *   standby enforcement model;
	 * - executor/utility gates additionally refuse DML, row locking,
	 *   VACUUM/ANALYZE, REINDEX, REPACK and COPY FROM at the entry points
	 *   -- VACUUM and REINDEX are legal in read-only transactions, and the
	 *   rest get a clearer pinned-reader error before the generic
	 *   read-only one;
	 * - page-maintenance suppression stops the WAL a plain SELECT emits
	 *   (hint-bit FPIs, on-access pruning) and shuts down autovacuum
	 *   entirely, including the wraparound-defense launcher that ignores
	 *   autovacuum = off;
	 * - wal_insert_restricted refuses WAL insertion from anything but the
	 *   WAL-essential auxiliary processes, so even a direct C-level bypass
	 *   of the gates above cannot plant replayable page-content WAL;
	 * - the localsvc store-write refusals remain underneath as the final
	 *   fail-closed backstop.
	 */
	transaction_read_only_forced = true;
	prev_ExecutorStart = ExecutorStart_hook;
	ExecutorStart_hook = ls_pinned_executor_start;
	prev_ProcessUtility = ProcessUtility_hook;
	ProcessUtility_hook = ls_pinned_process_utility;
	page_maintenance_suppressed = true;
	wal_insert_restricted = true;
	SetConfigOption("autovacuum", "off", PGC_POSTMASTER, PGC_S_OVERRIDE);
	SetConfigOption("default_transaction_read_only", "on",
					PGC_POSTMASTER, PGC_S_OVERRIDE);
}
