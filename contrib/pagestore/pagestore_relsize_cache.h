/*-------------------------------------------------------------------------
 *
 * pagestore_relsize_cache.h
 *	  Shared-memory relation fork size and existence cache for pagestore.
 *
 * PostgreSQL's smgrnblocks_cached() only caches relation sizes during
 * recovery because local magnetic-disk storage relies on the OS kernel VFS
 * inode for cross-backend coherent lseek(SEEK_END) calls (~0.3 us).  When
 * routed to an external cpgd daemon, every uncached smgrnblocks()/smgrexists()
 * call pays a synchronous RPC round-trip even when all data pages are hot in
 * shared_buffers.
 *
 * This module provides a lock-partitioned, 8-way set-associative CLOCK cache
 * in PostgreSQL shared memory for live-head (non-pinned, non-recovery)
 * relation forks:
 *   - 64 independent LWLock partitions to avoid cross-backend contention;
 *   - Fixed shared-memory footprint with O(1) CLOCK eviction (never OOMs);
 *   - Per-partition mutation_gen + in_flight_mutations guard so concurrent
 *     read misses can never overwrite newer mutations, even across RPC errors
 *     or abnormal backend exits (PG_FINALLY + before_shmem_exit).
 *
 * contrib/pagestore/pagestore_relsize_cache.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PAGESTORE_RELSIZE_CACHE_H
#define PAGESTORE_RELSIZE_CACHE_H

#ifdef PAGESTORE_RELSIZE_CACHE_STANDALONE
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <pthread.h>

typedef uint32_t Oid;
typedef uint32_t RelFileNumber;
typedef uint32_t BlockNumber;
typedef size_t Size;

#ifndef InvalidBlockNumber
#define InvalidBlockNumber ((BlockNumber) 0xFFFFFFFFu)
#endif

typedef struct PageStoreRelKey
{
	Oid			spcOid;
	Oid			dbOid;
	RelFileNumber relNumber;
	int32_t		forkNum;
} PageStoreRelKey;
#else
#include "postgres.h"
#include "pagestore_backend.h"
#endif

#define PAGESTORE_RELSIZE_PARTITIONS	64u
#define PAGESTORE_RELSIZE_WAYS			8u
#define PAGESTORE_RELSIZE_DEFAULT_SIZE	16384
#define PAGESTORE_RELSIZE_MAX_SIZE		1048576

typedef enum PagestoreRelsizeState
{
	PS_RELSIZE_EMPTY = 0,
	PS_RELSIZE_NOT_EXISTS = 1,
	PS_RELSIZE_EXISTS_UNKNOWN_SIZE = 2,
	PS_RELSIZE_EXISTS_KNOWN_SIZE = 3
} PagestoreRelsizeState;

typedef struct PagestoreRelsizeReadToken
{
	uint32_t	part_idx;
	uint32_t	set_idx;
	uint64_t	gen_before;
	bool		may_populate;
} PagestoreRelsizeReadToken;

typedef struct PagestoreRelsizeMutGuard
{
	uint32_t	part_idx;
	uint32_t	set_idx;
	uint64_t	gen_at_begin;
	BlockNumber prev_nblocks;
	bool		had_prev_known;
	bool		active;
	PageStoreRelKey key;
} PagestoreRelsizeMutGuard;

#ifndef PAGESTORE_RELSIZE_CACHE_STANDALONE
extern int	pagestore_relsize_cache_size;

extern void pagestore_relsize_cache_init_guc(void);
extern Size pagestore_relsize_cache_shmem_size(void);
extern void pagestore_relsize_cache_shmem_request(void);
extern void pagestore_relsize_cache_shmem_startup(void);
#else
extern int	pagestore_relsize_cache_standalone_init(int num_entries);
extern void pagestore_relsize_cache_standalone_destroy(void);
#endif

extern bool pagestore_relsize_cache_is_initialized(void);

extern bool pagestore_relsize_lookup_nblocks(const PageStoreRelKey *key,
											 BlockNumber *nblocks_out,
											 PagestoreRelsizeReadToken *token_out);
extern void pagestore_relsize_store_nblocks(const PageStoreRelKey *key,
											BlockNumber nblocks,
											const PagestoreRelsizeReadToken *token);

extern bool pagestore_relsize_lookup_exists(const PageStoreRelKey *key,
											bool *exists_out,
											PagestoreRelsizeReadToken *token_out);
extern void pagestore_relsize_store_exists(const PageStoreRelKey *key,
										   bool exists,
										   const PagestoreRelsizeReadToken *token);

extern bool pagestore_relsize_writev_needs_guard(const PageStoreRelKey *key,
												 uint64_t end_block);

extern void pagestore_relsize_mutation_begin(const PageStoreRelKey *key,
											 PagestoreRelsizeMutGuard *guard);
extern void pagestore_relsize_mutation_end(PagestoreRelsizeMutGuard *guard,
										   bool populate,
										   PagestoreRelsizeState new_state,
										   BlockNumber new_nblocks);

#endif							/* PAGESTORE_RELSIZE_CACHE_H */
