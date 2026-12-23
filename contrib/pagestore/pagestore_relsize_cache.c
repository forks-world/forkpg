/*-------------------------------------------------------------------------
 *
 * pagestore_relsize_cache.c
 *	  Shared-memory relation fork size and existence cache for pagestore.
 *
 * contrib/pagestore/pagestore_relsize_cache.c
 *
 *-------------------------------------------------------------------------
 */
#include "pagestore_relsize_cache.h"

#include <string.h>

#ifdef PAGESTORE_RELSIZE_CACHE_STANDALONE
#include <stdlib.h>
#include <assert.h>
#define PS_ASSERT(cond) assert(cond)
#else
#include "miscadmin.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/guc.h"
#define PS_ASSERT(cond) Assert(cond)
#endif

#define PAGESTORE_RELSIZE_MAX_INFLIGHT_STACK 8

/*
 * One 32-byte cache slot.  8 contiguous slots form a 256-byte set (4 cache
 * lines) scanned linearly under the partition lock.
 */
typedef struct PagestoreRelsizeSlot
{
	Oid			spcOid;
	Oid			dbOid;
	RelFileNumber relNumber;
	int32_t		forkNum;
	BlockNumber nblocks;
	uint8_t		state;			/* PagestoreRelsizeState */
	uint8_t		referenced;		/* CLOCK second-chance bit (0/1) */
	uint16_t	pad;
	uint32_t	pad2[2];
} PagestoreRelsizeSlot;

#if defined(__STDC_VERSION__) && __STDC_VERSION__ >= 201112L
_Static_assert(sizeof(PagestoreRelsizeSlot) == 32,
			   "PagestoreRelsizeSlot must stay 32 bytes");
#endif

typedef struct PagestoreRelsizePartition
{
	uint64_t	mutation_gen;
	uint32_t	in_flight_mutations;
	uint32_t	pad[13];		/* pad to 64 bytes to avoid false sharing */
} PagestoreRelsizePartition;

#if defined(__STDC_VERSION__) && __STDC_VERSION__ >= 201112L
_Static_assert(sizeof(PagestoreRelsizePartition) == 64,
			   "PagestoreRelsizePartition must stay 64 bytes");
#endif

typedef struct PagestoreRelsizeShmem
{
	uint32_t	sets_per_part;
	uint32_t	sets_mask;
	uint32_t	total_sets;
	uint32_t	pad[13];		/* align parts[] to 64 bytes */
	PagestoreRelsizePartition parts[PAGESTORE_RELSIZE_PARTITIONS];
	/* Followed by:
	 *   PagestoreRelsizeSlot slots[total_sets * PAGESTORE_RELSIZE_WAYS];
	 *   uint8_t clock_hands[total_sets];
	 */
} PagestoreRelsizeShmem;

static PagestoreRelsizeShmem *relsize_shm = NULL;

#ifdef PAGESTORE_RELSIZE_CACHE_STANDALONE
static pthread_rwlock_t relsize_rwlocks[PAGESTORE_RELSIZE_PARTITIONS];
static bool relsize_rwlocks_inited = false;
#else
int			pagestore_relsize_cache_size = PAGESTORE_RELSIZE_DEFAULT_SIZE;

static LWLockPadded *relsize_locks = NULL;
static uint32_t relsize_inflight_stack[PAGESTORE_RELSIZE_MAX_INFLIGHT_STACK];
static int	relsize_inflight_depth = 0;
static bool relsize_exit_hook_registered = false;
#endif

static inline PagestoreRelsizeSlot *
relsize_slots_base(PagestoreRelsizeShmem *shm)
{
	return (PagestoreRelsizeSlot *) ((char *) shm + sizeof(PagestoreRelsizeShmem));
}

static inline uint8_t *
relsize_hands_base(PagestoreRelsizeShmem *shm)
{
	return (uint8_t *) (relsize_slots_base(shm) +
						(size_t) shm->total_sets * PAGESTORE_RELSIZE_WAYS);
}

static inline PagestoreRelsizeSlot *
relsize_set_slots(PagestoreRelsizeShmem *shm, uint32_t part_idx, uint32_t set_idx)
{
	size_t		global_set = (size_t) part_idx * shm->sets_per_part + set_idx;

	return relsize_slots_base(shm) + global_set * PAGESTORE_RELSIZE_WAYS;
}

static inline uint8_t *
relsize_set_hand(PagestoreRelsizeShmem *shm, uint32_t part_idx, uint32_t set_idx)
{
	size_t		global_set = (size_t) part_idx * shm->sets_per_part + set_idx;

	return relsize_hands_base(shm) + global_set;
}

static uint32_t
relsize_compute_sets_per_part(int configured_entries)
{
	uint64_t	min_sets;
	uint32_t	sets = 1;

	if (configured_entries <= 0)
		return 0;

	min_sets = ((uint64_t) configured_entries +
				(uint64_t) PAGESTORE_RELSIZE_PARTITIONS * PAGESTORE_RELSIZE_WAYS - 1) /
		((uint64_t) PAGESTORE_RELSIZE_PARTITIONS * PAGESTORE_RELSIZE_WAYS);
	if (min_sets < 1)
		min_sets = 1;

	while ((uint64_t) sets < min_sets && sets < (1u << 20))
		sets <<= 1;

	return sets;
}

static Size
relsize_bytes_for_sets(uint32_t sets_per_part)
{
	size_t		total_sets;
	size_t		bytes;

	if (sets_per_part == 0)
		return 0;

	total_sets = (size_t) PAGESTORE_RELSIZE_PARTITIONS * sets_per_part;
	bytes = sizeof(PagestoreRelsizeShmem) +
		total_sets * PAGESTORE_RELSIZE_WAYS * sizeof(PagestoreRelsizeSlot) +
		total_sets * sizeof(uint8_t);
#ifdef PAGESTORE_RELSIZE_CACHE_STANDALONE
	return (bytes + 63u) & ~(size_t) 63u;
#else
	return MAXALIGN(bytes);
#endif
}

static inline uint64_t
relsize_mix64(uint64_t x)
{
	x ^= x >> 30;
	x *= UINT64_C(0xbf58476d1ce4e5b9);
	x ^= x >> 27;
	x *= UINT64_C(0x94d049bb133111eb);
	x ^= x >> 31;
	return x;
}

static inline void
relsize_locate(const PageStoreRelKey *key, uint32_t *part_idx, uint32_t *set_idx)
{
	uint64_t	hi = ((uint64_t) key->spcOid << 32) | (uint64_t) key->dbOid;
	uint64_t	lo = ((uint64_t) key->relNumber << 32) | (uint64_t) (uint32_t) key->forkNum;
	uint64_t	h = relsize_mix64(hi ^ relsize_mix64(lo + UINT64_C(0x9e3779b97f4a7c15)));

	*part_idx = (uint32_t) (h & (PAGESTORE_RELSIZE_PARTITIONS - 1u));
	*set_idx = (uint32_t) ((h >> 6) & relsize_shm->sets_mask);
}

static inline bool
relsize_key_eq(const PagestoreRelsizeSlot *slot, const PageStoreRelKey *key)
{
	return slot->relNumber == key->relNumber &&
		slot->forkNum == key->forkNum &&
		slot->dbOid == key->dbOid &&
		slot->spcOid == key->spcOid;
}

static inline void
relsize_lock_shared(uint32_t part_idx)
{
#ifdef PAGESTORE_RELSIZE_CACHE_STANDALONE
	pthread_rwlock_rdlock(&relsize_rwlocks[part_idx]);
#else
	LWLockAcquire(&relsize_locks[part_idx].lock, LW_SHARED);
#endif
}

static inline void
relsize_lock_exclusive(uint32_t part_idx)
{
#ifdef PAGESTORE_RELSIZE_CACHE_STANDALONE
	pthread_rwlock_wrlock(&relsize_rwlocks[part_idx]);
#else
	LWLockAcquire(&relsize_locks[part_idx].lock, LW_EXCLUSIVE);
#endif
}

static inline void
relsize_unlock(uint32_t part_idx)
{
#ifdef PAGESTORE_RELSIZE_CACHE_STANDALONE
	pthread_rwlock_unlock(&relsize_rwlocks[part_idx]);
#else
	LWLockRelease(&relsize_locks[part_idx].lock);
#endif
}

static inline void
relsize_mark_referenced(PagestoreRelsizeSlot *slot)
{
	/*
	 * Avoid dirtying the cache line on every hot shared read once referenced
	 * is already set.  Use atomic relaxed access so concurrent shared readers
	 * have no C11 data race.
	 */
	if (__atomic_load_n(&slot->referenced, __ATOMIC_RELAXED) == 0)
		__atomic_store_n(&slot->referenced, 1, __ATOMIC_RELAXED);
}

/*
 * Caller must hold exclusive lock on part_idx.
 */
static void
relsize_insert_locked(uint32_t part_idx, uint32_t set_idx,
					  const PageStoreRelKey *key,
					  PagestoreRelsizeState state,
					  BlockNumber nblocks,
					  bool keep_known_size)
{
	PagestoreRelsizeSlot *ways = relsize_set_slots(relsize_shm, part_idx, set_idx);
	uint8_t    *handp = relsize_set_hand(relsize_shm, part_idx, set_idx);
	int			empty_idx = -1;
	uint8_t		hand;

	for (uint32_t i = 0; i < PAGESTORE_RELSIZE_WAYS; i++)
	{
		if (ways[i].state == PS_RELSIZE_EMPTY)
		{
			if (empty_idx < 0)
				empty_idx = (int) i;
		}
		else if (relsize_key_eq(&ways[i], key))
		{
			if (keep_known_size &&
				ways[i].state == PS_RELSIZE_EXISTS_KNOWN_SIZE)
			{
				ways[i].referenced = 1;
				return;
			}
			ways[i].state = (uint8_t) state;
			ways[i].nblocks = nblocks;
			ways[i].referenced = 1;
			return;
		}
	}

	if (empty_idx >= 0)
	{
		PagestoreRelsizeSlot *s = &ways[empty_idx];

		s->spcOid = key->spcOid;
		s->dbOid = key->dbOid;
		s->relNumber = key->relNumber;
		s->forkNum = key->forkNum;
		s->nblocks = nblocks;
		s->state = (uint8_t) state;
		s->referenced = 1;
		return;
	}

	/* Set is full: CLOCK second-chance eviction within the 8 ways. */
	hand = *handp & (PAGESTORE_RELSIZE_WAYS - 1u);
	for (;;)
	{
		PagestoreRelsizeSlot *s = &ways[hand];

		if (s->referenced == 0)
		{
			s->spcOid = key->spcOid;
			s->dbOid = key->dbOid;
			s->relNumber = key->relNumber;
			s->forkNum = key->forkNum;
			s->nblocks = nblocks;
			s->state = (uint8_t) state;
			s->referenced = 1;
			*handp = (uint8_t) ((hand + 1u) & (PAGESTORE_RELSIZE_WAYS - 1u));
			return;
		}
		s->referenced = 0;
		hand = (uint8_t) ((hand + 1u) & (PAGESTORE_RELSIZE_WAYS - 1u));
	}
}

#ifndef PAGESTORE_RELSIZE_CACHE_STANDALONE
static void
pagestore_relsize_shmem_exit(int code, Datum arg)
{
	if (relsize_shm == NULL || relsize_locks == NULL)
	{
		relsize_inflight_depth = 0;
		return;
	}

	while (relsize_inflight_depth > 0)
	{
		uint32_t	part_idx = relsize_inflight_stack[--relsize_inflight_depth];
		PagestoreRelsizePartition *part = &relsize_shm->parts[part_idx];

		relsize_lock_exclusive(part_idx);
		if (part->in_flight_mutations > 0)
			part->in_flight_mutations--;
		part->mutation_gen++;
		relsize_unlock(part_idx);
	}
}

void
pagestore_relsize_cache_init_guc(void)
{
	DefineCustomIntVariable("pagestore.relsize_cache_size",
							"Maximum number of relation forks cached in pagestore shared memory.",
							"Caches relation fork sizes (nblocks) and existence in shared memory "
							"for live-head writers so planner and executor metadata checks avoid "
							"synchronous cpgd RPCs.  Zero disables the cache.",
							&pagestore_relsize_cache_size,
							PAGESTORE_RELSIZE_DEFAULT_SIZE,
							0, PAGESTORE_RELSIZE_MAX_SIZE,
							PGC_POSTMASTER,
							0,
							NULL, NULL, NULL);
}

Size
pagestore_relsize_cache_shmem_size(void)
{
	uint32_t	sets_per_part = relsize_compute_sets_per_part(pagestore_relsize_cache_size);

	return relsize_bytes_for_sets(sets_per_part);
}

void
pagestore_relsize_cache_shmem_request(void)
{
	Size		sz = pagestore_relsize_cache_shmem_size();

	if (sz == 0)
		return;

	RequestAddinShmemSpace(sz);
	RequestNamedLWLockTranche("pagestore_relsize_cache",
							  PAGESTORE_RELSIZE_PARTITIONS);
}

void
pagestore_relsize_cache_shmem_startup(void)
{
	uint32_t	sets_per_part = relsize_compute_sets_per_part(pagestore_relsize_cache_size);
	Size		sz = relsize_bytes_for_sets(sets_per_part);
	bool		found;

	if (sz == 0)
	{
		relsize_shm = NULL;
		relsize_locks = NULL;
		return;
	}

	relsize_shm = ShmemInitStruct("pagestore relsize cache", sz, &found);
	if (!found)
	{
		memset(relsize_shm, 0, sz);
		relsize_shm->sets_per_part = sets_per_part;
		relsize_shm->sets_mask = sets_per_part - 1u;
		relsize_shm->total_sets = PAGESTORE_RELSIZE_PARTITIONS * sets_per_part;
	}
	relsize_locks = GetNamedLWLockTranche("pagestore_relsize_cache");
}
#else
int
pagestore_relsize_cache_standalone_init(int num_entries)
{
	uint32_t	sets_per_part = relsize_compute_sets_per_part(num_entries);
	Size		sz = relsize_bytes_for_sets(sets_per_part);

	pagestore_relsize_cache_standalone_destroy();
	if (sz == 0)
		return 0;

	relsize_shm = (PagestoreRelsizeShmem *) calloc(1, sz);
	if (relsize_shm == NULL)
		return -1;

	relsize_shm->sets_per_part = sets_per_part;
	relsize_shm->sets_mask = sets_per_part - 1u;
	relsize_shm->total_sets = PAGESTORE_RELSIZE_PARTITIONS * sets_per_part;

	/*
	 * glibc defaults pthread_rwlock_t to PTHREAD_RWLOCK_PREFER_READER_NP, which
	 * allows overlapping shared readers to starve concurrent writers under
	 * tight contention.  Note that glibc declares
	 * PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP as an enum (not a macro),
	 * so check both the macro and glibc's POSIX/XOpen feature gate.
	 */
#if defined(PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP) || \
	(defined(__GLIBC__) && !defined(__UCLIBC__) && \
	 ((defined(_POSIX_C_SOURCE) && (_POSIX_C_SOURCE - 0) >= 200112L) || \
	  (defined(_XOPEN_SOURCE) && (_XOPEN_SOURCE - 0) >= 500)))
	{
		pthread_rwlockattr_t attr;
		bool		have_attr = (pthread_rwlockattr_init(&attr) == 0);

		if (have_attr)
			pthread_rwlockattr_setkind_np(&attr,
										  PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
		for (uint32_t i = 0; i < PAGESTORE_RELSIZE_PARTITIONS; i++)
			pthread_rwlock_init(&relsize_rwlocks[i], have_attr ? &attr : NULL);
		if (have_attr)
			pthread_rwlockattr_destroy(&attr);
	}
#else
	for (uint32_t i = 0; i < PAGESTORE_RELSIZE_PARTITIONS; i++)
		pthread_rwlock_init(&relsize_rwlocks[i], NULL);
#endif
	relsize_rwlocks_inited = true;
	return 0;
}

void
pagestore_relsize_cache_standalone_destroy(void)
{
	if (relsize_rwlocks_inited)
	{
		for (uint32_t i = 0; i < PAGESTORE_RELSIZE_PARTITIONS; i++)
			pthread_rwlock_destroy(&relsize_rwlocks[i]);
		relsize_rwlocks_inited = false;
	}
	free(relsize_shm);
	relsize_shm = NULL;
}
#endif

bool
pagestore_relsize_cache_is_initialized(void)
{
#ifdef PAGESTORE_RELSIZE_CACHE_STANDALONE
	return relsize_shm != NULL && relsize_rwlocks_inited;
#else
	return relsize_shm != NULL && relsize_locks != NULL;
#endif
}

bool
pagestore_relsize_lookup_nblocks(const PageStoreRelKey *key,
								 BlockNumber *nblocks_out,
								 PagestoreRelsizeReadToken *token_out)
{
	uint32_t	part_idx;
	uint32_t	set_idx;
	PagestoreRelsizeSlot *ways;
	PagestoreRelsizePartition *part;

	relsize_locate(key, &part_idx, &set_idx);
	relsize_lock_shared(part_idx);

	ways = relsize_set_slots(relsize_shm, part_idx, set_idx);
	for (uint32_t i = 0; i < PAGESTORE_RELSIZE_WAYS; i++)
	{
		if (ways[i].state == PS_RELSIZE_EXISTS_KNOWN_SIZE &&
			relsize_key_eq(&ways[i], key))
		{
			*nblocks_out = ways[i].nblocks;
			relsize_mark_referenced(&ways[i]);
			relsize_unlock(part_idx);
			return true;
		}
	}

	part = &relsize_shm->parts[part_idx];
	token_out->part_idx = part_idx;
	token_out->set_idx = set_idx;
	token_out->gen_before = part->mutation_gen;
	token_out->may_populate = (part->in_flight_mutations == 0);

	relsize_unlock(part_idx);
	return false;
}

void
pagestore_relsize_store_nblocks(const PageStoreRelKey *key,
								BlockNumber nblocks,
								const PagestoreRelsizeReadToken *token)
{
	PagestoreRelsizePartition *part;

	if (!token->may_populate)
		return;

	relsize_lock_exclusive(token->part_idx);
	part = &relsize_shm->parts[token->part_idx];
	if (part->in_flight_mutations == 0 &&
		part->mutation_gen == token->gen_before)
	{
		relsize_insert_locked(token->part_idx, token->set_idx, key,
							  PS_RELSIZE_EXISTS_KNOWN_SIZE, nblocks, false);
	}
	relsize_unlock(token->part_idx);
}

bool
pagestore_relsize_lookup_exists(const PageStoreRelKey *key,
								bool *exists_out,
								PagestoreRelsizeReadToken *token_out)
{
	uint32_t	part_idx;
	uint32_t	set_idx;
	PagestoreRelsizeSlot *ways;
	PagestoreRelsizePartition *part;

	relsize_locate(key, &part_idx, &set_idx);
	relsize_lock_shared(part_idx);

	ways = relsize_set_slots(relsize_shm, part_idx, set_idx);
	for (uint32_t i = 0; i < PAGESTORE_RELSIZE_WAYS; i++)
	{
		if (ways[i].state != PS_RELSIZE_EMPTY &&
			relsize_key_eq(&ways[i], key))
		{
			*exists_out = (ways[i].state != PS_RELSIZE_NOT_EXISTS);
			relsize_mark_referenced(&ways[i]);
			relsize_unlock(part_idx);
			return true;
		}
	}

	part = &relsize_shm->parts[part_idx];
	token_out->part_idx = part_idx;
	token_out->set_idx = set_idx;
	token_out->gen_before = part->mutation_gen;
	token_out->may_populate = (part->in_flight_mutations == 0);

	relsize_unlock(part_idx);
	return false;
}

void
pagestore_relsize_store_exists(const PageStoreRelKey *key,
							   bool exists,
							   const PagestoreRelsizeReadToken *token)
{
	PagestoreRelsizePartition *part;

	if (!token->may_populate)
		return;

	relsize_lock_exclusive(token->part_idx);
	part = &relsize_shm->parts[token->part_idx];
	if (part->in_flight_mutations == 0 &&
		part->mutation_gen == token->gen_before)
	{
		if (exists)
			relsize_insert_locked(token->part_idx, token->set_idx, key,
								  PS_RELSIZE_EXISTS_UNKNOWN_SIZE, 0, true);
		else
			relsize_insert_locked(token->part_idx, token->set_idx, key,
								  PS_RELSIZE_NOT_EXISTS, 0, false);
	}
	relsize_unlock(token->part_idx);
}

bool
pagestore_relsize_writev_needs_guard(const PageStoreRelKey *key,
									 uint64_t end_block)
{
	uint32_t	part_idx;
	uint32_t	set_idx;
	PagestoreRelsizeSlot *ways;
	bool		needs_guard = true;

	relsize_locate(key, &part_idx, &set_idx);
	relsize_lock_shared(part_idx);

	ways = relsize_set_slots(relsize_shm, part_idx, set_idx);
	for (uint32_t i = 0; i < PAGESTORE_RELSIZE_WAYS; i++)
	{
		if (ways[i].state == PS_RELSIZE_EXISTS_KNOWN_SIZE &&
			relsize_key_eq(&ways[i], key))
		{
			if ((uint64_t) ways[i].nblocks >= end_block)
				needs_guard = false;
			break;
		}
	}

	relsize_unlock(part_idx);
	return needs_guard;
}

void
pagestore_relsize_mutation_begin(const PageStoreRelKey *key,
								 PagestoreRelsizeMutGuard *guard)
{
	uint32_t	part_idx;
	uint32_t	set_idx;
	PagestoreRelsizeSlot *ways;
	PagestoreRelsizePartition *part;

	memset(guard, 0, sizeof(*guard));
	guard->key = *key;

#ifndef PAGESTORE_RELSIZE_CACHE_STANDALONE
	if (!relsize_exit_hook_registered)
	{
		before_shmem_exit(pagestore_relsize_shmem_exit, 0);
		relsize_exit_hook_registered = true;
	}
#endif

	relsize_locate(key, &part_idx, &set_idx);
	relsize_lock_exclusive(part_idx);

	ways = relsize_set_slots(relsize_shm, part_idx, set_idx);
	for (uint32_t i = 0; i < PAGESTORE_RELSIZE_WAYS; i++)
	{
		if (ways[i].state != PS_RELSIZE_EMPTY &&
			relsize_key_eq(&ways[i], key))
		{
			if (ways[i].state == PS_RELSIZE_EXISTS_KNOWN_SIZE)
			{
				guard->had_prev_known = true;
				guard->prev_nblocks = ways[i].nblocks;
			}
			ways[i].state = PS_RELSIZE_EMPTY;
			ways[i].referenced = 0;
			break;
		}
	}

	part = &relsize_shm->parts[part_idx];
	part->in_flight_mutations++;
	part->mutation_gen++;

	guard->part_idx = part_idx;
	guard->set_idx = set_idx;
	guard->gen_at_begin = part->mutation_gen;
	guard->active = true;

#ifndef PAGESTORE_RELSIZE_CACHE_STANDALONE
	PS_ASSERT(relsize_inflight_depth < PAGESTORE_RELSIZE_MAX_INFLIGHT_STACK);
	if (relsize_inflight_depth < PAGESTORE_RELSIZE_MAX_INFLIGHT_STACK)
		relsize_inflight_stack[relsize_inflight_depth++] = part_idx;
#endif

	relsize_unlock(part_idx);
}

void
pagestore_relsize_mutation_end(PagestoreRelsizeMutGuard *guard,
							   bool populate,
							   PagestoreRelsizeState new_state,
							   BlockNumber new_nblocks)
{
	PagestoreRelsizePartition *part;

	if (!guard->active)
		return;

	relsize_lock_exclusive(guard->part_idx);
	part = &relsize_shm->parts[guard->part_idx];

#ifndef PAGESTORE_RELSIZE_CACHE_STANDALONE
	if (relsize_inflight_depth > 0)
	{
		PS_ASSERT(relsize_inflight_stack[relsize_inflight_depth - 1] == guard->part_idx);
		relsize_inflight_depth--;
	}
#endif

	PS_ASSERT(part->in_flight_mutations > 0);
	if (part->in_flight_mutations > 0)
		part->in_flight_mutations--;

	/*
	 * Only populate when no other mutation ran on this partition while our
	 * RPC was in flight (in_flight_mutations is now 0 and mutation_gen is
	 * unchanged since our begin).  Otherwise leave the slot invalidated so
	 * the next lookup fetches exact truth from the store.
	 */
	if (populate &&
		part->in_flight_mutations == 0 &&
		part->mutation_gen == guard->gen_at_begin)
	{
		relsize_insert_locked(guard->part_idx, guard->set_idx, &guard->key,
							  new_state, new_nblocks, false);
	}

	part->mutation_gen++;
	guard->active = false;

	relsize_unlock(guard->part_idx);
}
