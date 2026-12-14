/* Per-postmaster checkpoint snapshot queue, shared by the checkpointer,
 * the snapshot worker and the reader artifact launcher. */
#ifndef PAGESTORE_SNAPSHOT_JOB_H
#define PAGESTORE_SNAPSHOT_JOB_H

#include "access/xlog_internal.h"
#include "catalog/pg_control.h"
#include "storage/spin.h"

typedef struct PagestoreReaderSnapshotJobShmem
{
	slock_t		mutex;
	ControlFileData control;
	ControlFileData pending_control;
	uint64		generation;
	uint64		completed_generation;
	uint64		failed_generation;
	uint64		reserved_generation;
	XLogRecPtr	reserved_lsn;
	int			reservation_owner_pid;
	bool		pending;

	/* Local observations since postmaster startup, never used for adoption. */
	XLogRecPtr	last_ready;
	XLogRecPtr	last_barrier;
	uint64		failures;
	uint64		recycled;
	uint64		skipped_fences;
	uint64		skips_since_ready;
} PagestoreReaderSnapshotJobShmem;

/* Caller holds job->mutex. The worker is the sole consumer. */
static inline void
pagestore_finish_snapshot_job(PagestoreReaderSnapshotJobShmem *job)
{
	job->completed_generation = job->generation;
	if (job->pending)
	{
		job->control = job->pending_control;
		job->pending = false;
		job->generation++;
	}
}

/*
 * Caller holds job->mutex through the decision and promotion. Only coalesce
 * local scans whose starting segment PostgreSQL has retired. A newer
 * checkpoint alone is insufficient: wal_keep_size or a slot may have
 * preserved the original window. A reservation must fail visibly instead.
 */
static inline bool
pagestore_snapshot_wal_obsolete(const PagestoreReaderSnapshotJobShmem *job,
								bool from_store, XLogSegNo removed, int segsize)
{
	const CheckPoint *current = &job->control.checkPointCopy;
	const CheckPoint *next = &job->pending_control.checkPointCopy;
	XLogSegNo	startseg;
	XLogSegNo	nextseg;

	if (from_store || !job->pending || job->reserved_generation == job->generation ||
		current->ThisTimeLineID != next->ThisTimeLineID)
		return false;
	XLByteToSeg(current->redo, startseg, segsize);
	XLByteToSeg(next->redo, nextseg, segsize);
	return startseg > 0 && startseg <= removed && nextseg > startseg;
}

#endif
