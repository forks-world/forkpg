/* Validation of advisory materializer feedback.  A valid hint can increase
 * shipping only; it is never evidence that replayed data is durable. */
#ifndef PAGESTORE_ARCHIVE_POLICY_H
#define PAGESTORE_ARCHIVE_POLICY_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include "pagestore_artifact_format.h"

/* One archiver-local episode. Retries resending an already shipped prefix
 * are not progress. Use monotonic milliseconds, independent of wall time. */
typedef enum PsArchivePauseReason
{
	PS_PAUSE_NONE,
	PS_PAUSE_LAG,
	PS_PAUSE_NO_WATERMARK,
	PS_PAUSE_REJECTED
} PsArchivePauseReason;

typedef struct PsArchivePause
{
	PsArchivePauseReason reason;
	uint64_t	blocked_lsn;
	uint64_t	start_ms;
	uint64_t	report_ms;
	uint64_t	deferrals;
	uint64_t	peak_lag;
} PsArchivePause;

/* Report entry and changed causes immediately, then at most once a minute. */
static inline bool
ps_archive_pause_note(PsArchivePause *pause, PsArchivePauseReason reason,
					  uint64_t lsn, uint64_t lag, uint64_t now_ms)
{
	bool		report = pause->reason != reason ||
		now_ms - pause->report_ms >= 60000;

	if (pause->reason == PS_PAUSE_NONE)
	{
		pause->blocked_lsn = lsn;
		pause->start_ms = now_ms;
	}
	pause->reason = reason;
	pause->deferrals++;
	if (lag > pause->peak_lag)
		pause->peak_lag = lag;
	if (report)
		pause->report_ms = now_ms;
	return report;
}

static inline bool
ps_archive_pause_passed(const PsArchivePause *pause, uint64_t appended_end)
{
	return pause->reason != PS_PAUSE_NONE && appended_end > pause->blocked_lsn;
}

static inline bool
ps_materializer_rejection_matches(const PsMaterializerRejectedFormat *hint,
								  uint32_t timeline, uint64_t marker,
								  uint64_t checkpoint)
{
	return marker != 0 && checkpoint != 0 &&
		hint->magic == PS_MATERIALIZER_REJECTED_MAGIC &&
		hint->version == PS_MATERIALIZER_REJECTED_VERSION &&
		hint->timeline == timeline &&
		hint->materialized_lsn_complement == ~hint->materialized_lsn &&
		hint->checkpoint_lsn_complement == ~hint->checkpoint_lsn &&
		hint->materialized_lsn == marker && hint->checkpoint_lsn >= checkpoint;
}

static inline uint64_t
ps_materializer_rejection_limit(uint64_t original_limit, uint64_t segment_size,
								uint64_t segments)
{
	uint64_t allowance = segments != 0 && segment_size > UINT64_MAX / segments ?
		UINT64_MAX : segment_size * segments;

	return original_limit > UINT64_MAX - allowance ?
		UINT64_MAX : original_limit + allowance;
}

/*
 * A completed checkpoint can lie beyond the frozen per-marker cap when the
 * writer advanced faster than the cap's fixed extra allowance.  The cap is
 * still the already-authorized shipping bound, so use it as the grant
 * boundary and let recovery replay toward an earlier safe checkpoint.  This
 * never raises the cap; it only consumes what FREEZE already reserved.
 *
 * The target is deliberately just past the materializer's SAFE replay point:
 * it only gates the independent switch worker, while grant_end remains the
 * segment-aligned cap.  The grant is not a restartpoint, so reaching it is
 * not evidence that the durable materializer marker advanced.
 */
static inline int
ps_materializer_progress_clamp(uint64_t cap, uint64_t safe_lsn,
							   uint64_t marker, uint64_t *target,
							   uint64_t *target_end)
{
	if (target == NULL || target_end == NULL || safe_lsn <= marker ||
		safe_lsn > UINT64_MAX - 2 || cap < safe_lsn + 2)
		return -1;
	*target = safe_lsn + 1;
	*target_end = cap;
	return 0;
}

/*
 * Select the PREPARE boundary for a completed checkpoint under the frozen
 * cap.  Returns 1 when the checkpoint itself fits, 2 when the cap fallback is
 * used, 0 when neither boundary can advance past SAFE (the caller keeps the
 * blocked diagnostic), and -1 for impossible inputs.
 */
static inline int
ps_materializer_progress_boundary(uint64_t cap, uint64_t safe_lsn,
								  uint64_t marker, uint64_t checkpoint_end,
								  uint64_t segment_end, uint64_t *target,
								  uint64_t *target_end)
{
	if (target == NULL || target_end == NULL || checkpoint_end == 0 ||
		segment_end < checkpoint_end)
		return -1;
	if (segment_end <= cap)
	{
		uint64_t target_lsn = checkpoint_end;

		/*
		 * A record end exactly on a segment boundary is valid and leaves no
		 * byte between the target and the containing segment's end.  Keep
		 * grant_end at the boundary and put the strict target just below it.
		 */
		if (target_lsn == segment_end)
			target_lsn = segment_end - 1;
		if (target_lsn <= safe_lsn || target_lsn >= segment_end)
			return -1;
		*target = target_lsn;
		*target_end = segment_end;
		return 1;
	}
	if (ps_materializer_progress_clamp(cap, safe_lsn, marker,
									   target, target_end) != 0)
		return 0;
	return 2;
}
#endif
