/*-------------------------------------------------------------------------
 *
 * pagestore_relsize_cache_test.c
 *	  Standalone unit and multithreaded concurrency test for
 *	  pagestore_relsize_cache.
 *
 *-------------------------------------------------------------------------
 */
#define PAGESTORE_RELSIZE_CACHE_STANDALONE 1

#include "pagestore_relsize_cache.h"

#include <pthread.h>
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int	failures = 0;

#define CHECK(cond, msg) \
	do { \
		if (!(cond)) { \
			fprintf(stderr, "FAIL [%s:%d]: %s\n", __FILE__, __LINE__, msg); \
			failures++; \
		} \
	} while (0)

static PageStoreRelKey
make_key(Oid spc, Oid db, RelFileNumber rel, int32_t fork)
{
	PageStoreRelKey k;

	k.spcOid = spc;
	k.dbOid = db;
	k.relNumber = rel;
	k.forkNum = fork;
	return k;
}

static void
test_basic_states(void)
{
	PageStoreRelKey k = make_key(1663, 5, 16384, 0);
	PagestoreRelsizeReadToken tok;
	PagestoreRelsizeMutGuard g;
	BlockNumber nb = 999;
	bool		ex = true;

	CHECK(pagestore_relsize_cache_standalone_init(1024) == 0, "init 1024");
	CHECK(pagestore_relsize_cache_is_initialized(), "is_initialized");

	/* Empty miss */
	CHECK(!pagestore_relsize_lookup_exists(&k, &ex, &tok), "empty exists miss");
	CHECK(tok.may_populate, "may_populate on empty");

	/* Store negative existence */
	pagestore_relsize_store_exists(&k, false, &tok);
	CHECK(pagestore_relsize_lookup_exists(&k, &ex, &tok) && !ex, "hit NOT_EXISTS");
	/* nblocks must miss on NOT_EXISTS (never fabricate 0) */
	CHECK(!pagestore_relsize_lookup_nblocks(&k, &nb, &tok), "nblocks misses on NOT_EXISTS");

	/* Store positive existence (unknown size) */
	CHECK(!pagestore_relsize_lookup_nblocks(&k, &nb, &tok), "nblocks miss before exists=true");
	pagestore_relsize_store_exists(&k, true, &tok);
	CHECK(pagestore_relsize_lookup_exists(&k, &ex, &tok) && ex, "hit EXISTS_UNKNOWN_SIZE");
	CHECK(!pagestore_relsize_lookup_nblocks(&k, &nb, &tok), "nblocks still misses on UNKNOWN_SIZE");

	/* Upgrade to known size */
	pagestore_relsize_store_nblocks(&k, 42, &tok);
	CHECK(pagestore_relsize_lookup_nblocks(&k, &nb, &tok) && nb == 42, "hit KNOWN_SIZE 42");
	CHECK(pagestore_relsize_lookup_exists(&k, &ex, &tok) && ex, "exists hit on KNOWN_SIZE");

	/* store_exists(true) must NOT downgrade KNOWN_SIZE */
	pagestore_relsize_store_exists(&k, true, &tok);
	CHECK(pagestore_relsize_lookup_nblocks(&k, &nb, &tok) && nb == 42, "KNOWN_SIZE preserved");

	/* writev fast path vs guard */
	CHECK(!pagestore_relsize_writev_needs_guard(&k, 42), "writev within 42 needs no guard");
	CHECK(!pagestore_relsize_writev_needs_guard(&k, 10), "writev within 10 needs no guard");
	CHECK(pagestore_relsize_writev_needs_guard(&k, 43), "writev past 42 needs guard");

	/* extend preserves known size when uncontended */
	pagestore_relsize_mutation_begin(&k, &g);
	CHECK(g.had_prev_known && g.prev_nblocks == 42, "begin captured prev 42");
	/* While in flight, readers miss and cannot populate */
	CHECK(!pagestore_relsize_lookup_nblocks(&k, &nb, &tok), "miss during inflight");
	CHECK(!tok.may_populate, "may_populate=false during inflight");
	pagestore_relsize_store_nblocks(&k, 42, &tok);
	CHECK(!pagestore_relsize_lookup_nblocks(&k, &nb, &tok), "store ignored while inflight");
	pagestore_relsize_mutation_end(&g, true, PS_RELSIZE_EXISTS_KNOWN_SIZE, 43);
	CHECK(pagestore_relsize_lookup_nblocks(&k, &nb, &tok) && nb == 43, "post-extend 43");

	/* truncate updates exact size */
	pagestore_relsize_mutation_begin(&k, &g);
	pagestore_relsize_mutation_end(&g, true, PS_RELSIZE_EXISTS_KNOWN_SIZE, 10);
	CHECK(pagestore_relsize_lookup_nblocks(&k, &nb, &tok) && nb == 10, "post-truncate 10");

	/* failed mutation leaves slot invalidated */
	pagestore_relsize_mutation_begin(&k, &g);
	pagestore_relsize_mutation_end(&g, false, PS_RELSIZE_EMPTY, 0);
	CHECK(!pagestore_relsize_lookup_nblocks(&k, &nb, &tok), "failed mut stays invalidated");
	CHECK(!pagestore_relsize_lookup_exists(&k, &ex, &tok), "failed mut exists invalidated");

	pagestore_relsize_cache_standalone_destroy();
}

static void
test_stale_read_and_concurrent_mutations(void)
{
	PageStoreRelKey k = make_key(1663, 5, 20001, 0);
	PagestoreRelsizeReadToken stale_tok;
	PagestoreRelsizeMutGuard g1, g2;
	BlockNumber nb = 0;

	CHECK(pagestore_relsize_cache_standalone_init(512) == 0, "init 512");

	/* Reader starts miss before mutation */
	CHECK(!pagestore_relsize_lookup_nblocks(&k, &nb, &stale_tok), "miss before mut");
	CHECK(stale_tok.may_populate, "may_populate before mut");

	/* Mutation runs and commits size 100 */
	pagestore_relsize_mutation_begin(&k, &g1);
	pagestore_relsize_mutation_end(&g1, true, PS_RELSIZE_EXISTS_KNOWN_SIZE, 100);
	CHECK(pagestore_relsize_lookup_nblocks(&k, &nb, &stale_tok) && nb == 100, "mut committed 100");

	/* Reset stale_tok to old generation before mut: store MUST be rejected */
	stale_tok.gen_before = g1.gen_at_begin - 1;
	stale_tok.may_populate = true;
	pagestore_relsize_store_nblocks(&k, 50, &stale_tok);
	CHECK(pagestore_relsize_lookup_nblocks(&k, &nb, &stale_tok) && nb == 100,
		  "stale reader cannot regress 100 -> 50");

	/* Overlapping concurrent mutations on same partition must both invalidate */
	pagestore_relsize_mutation_begin(&k, &g1);
	pagestore_relsize_mutation_begin(&k, &g2);
	pagestore_relsize_mutation_end(&g1, true, PS_RELSIZE_EXISTS_KNOWN_SIZE, 101);
	pagestore_relsize_mutation_end(&g2, true, PS_RELSIZE_EXISTS_KNOWN_SIZE, 102);
	CHECK(!pagestore_relsize_lookup_nblocks(&k, &nb, &stale_tok),
		  "overlapping mutations leave slot invalidated");

	pagestore_relsize_cache_standalone_destroy();
}

static void
test_clock_eviction(void)
{
	PagestoreRelsizeReadToken tok;
	BlockNumber nb;
	int			hits = 0;

	/* Minimum size: 64 partitions * 1 set * 8 ways = 512 total slots */
	CHECK(pagestore_relsize_cache_standalone_init(512) == 0, "init min 512");

	/* Insert 4096 distinct keys -> heavy eviction, must never crash or corrupt */
	for (uint32_t i = 0; i < 4096; i++)
	{
		PageStoreRelKey k = make_key(1663, 5, 30000 + i, 0);

		if (!pagestore_relsize_lookup_nblocks(&k, &nb, &tok))
			pagestore_relsize_store_nblocks(&k, i + 1, &tok);
	}

	/* Recent keys should hit with exact matching size */
	for (uint32_t i = 4096 - 128; i < 4096; i++)
	{
		PageStoreRelKey k = make_key(1663, 5, 30000 + i, 0);

		if (pagestore_relsize_lookup_nblocks(&k, &nb, &tok))
		{
			CHECK(nb == i + 1, "eviction preserves exact value for surviving key");
			hits++;
		}
	}
	CHECK(hits > 64, "recent keys retained under CLOCK eviction");

	pagestore_relsize_cache_standalone_destroy();
}

/* Multithreaded stress: readers + writers sharing ground-truth oracle */
#define STRESS_NKEYS 32
typedef struct StressState
{
	pthread_mutex_t oracle_mu[STRESS_NKEYS];
	BlockNumber oracle_nblocks[STRESS_NKEYS];
	bool		oracle_exists[STRESS_NKEYS];
	volatile int stop;
	volatile int bad;
} StressState;

static void *
stress_writer(void *arg)
{
	StressState *st = (StressState *) arg;
	unsigned int seed = (unsigned int) (uintptr_t) pthread_self();

	for (int iter = 0; iter < 5000; iter++)
	{
		int			idx = rand_r(&seed) % STRESS_NKEYS;
		int			op = rand_r(&seed) % 4;
		PageStoreRelKey k = make_key(1663, 5, 50000 + (uint32_t) idx, 0);
		PagestoreRelsizeMutGuard g;

		pthread_mutex_lock(&st->oracle_mu[idx]);
		pagestore_relsize_mutation_begin(&k, &g);

		if (op == 0)
		{
			/* create */
			st->oracle_exists[idx] = true;
			st->oracle_nblocks[idx] = 0;
			pagestore_relsize_mutation_end(&g, true, PS_RELSIZE_EXISTS_KNOWN_SIZE, 0);
		}
		else if (op == 1 && st->oracle_exists[idx])
		{
			/* extend */
			BlockNumber old = st->oracle_nblocks[idx];

			st->oracle_nblocks[idx] = old + 1;
			pagestore_relsize_mutation_end(&g,
										   g.had_prev_known && g.prev_nblocks <= old,
										   PS_RELSIZE_EXISTS_KNOWN_SIZE,
										   old + 1);
		}
		else if (op == 2 && st->oracle_exists[idx] && st->oracle_nblocks[idx] > 0)
		{
			/* truncate */
			BlockNumber nb = st->oracle_nblocks[idx] / 2;

			st->oracle_nblocks[idx] = nb;
			pagestore_relsize_mutation_end(&g, true, PS_RELSIZE_EXISTS_KNOWN_SIZE, nb);
		}
		else
		{
			/* unlink */
			st->oracle_exists[idx] = false;
			st->oracle_nblocks[idx] = 0;
			pagestore_relsize_mutation_end(&g, false, PS_RELSIZE_EMPTY, 0);
		}
		pthread_mutex_unlock(&st->oracle_mu[idx]);
	}
	return NULL;
}

static void *
stress_reader(void *arg)
{
	StressState *st = (StressState *) arg;
	unsigned int seed = (unsigned int) (uintptr_t) pthread_self() ^ 0x55aa55aaU;
	uint64_t	iters = 0;

	while (!__atomic_load_n(&st->stop, __ATOMIC_ACQUIRE))
	{
		int			idx = rand_r(&seed) % STRESS_NKEYS;
		PageStoreRelKey k = make_key(1663, 5, 50000 + (uint32_t) idx, 0);
		PagestoreRelsizeReadToken tok;
		BlockNumber nb;
		bool		ex;

		/* Lock oracle only to verify consistency against a quiescent snapshot */
		pthread_mutex_lock(&st->oracle_mu[idx]);
		if (pagestore_relsize_lookup_exists(&k, &ex, &tok))
		{
			if (ex != st->oracle_exists[idx])
				__atomic_store_n(&st->bad, 1, __ATOMIC_RELEASE);
		}
		else
		{
			ex = st->oracle_exists[idx];
			pagestore_relsize_store_exists(&k, ex, &tok);
		}

		if (st->oracle_exists[idx])
		{
			if (pagestore_relsize_lookup_nblocks(&k, &nb, &tok))
			{
				if (nb != st->oracle_nblocks[idx])
					__atomic_store_n(&st->bad, 2, __ATOMIC_RELEASE);
			}
			else
			{
				nb = st->oracle_nblocks[idx];
				pagestore_relsize_store_nblocks(&k, nb, &tok);
			}
		}
		pthread_mutex_unlock(&st->oracle_mu[idx]);

		iters++;
		if ((iters & 63u) == 0)
			sched_yield();
	}
	return NULL;
}

static void
test_multithreaded_stress(void)
{
	StressState st;
	pthread_t	writers[4];
	pthread_t	readers[4];

	memset(&st, 0, sizeof(st));
	for (int i = 0; i < STRESS_NKEYS; i++)
	{
		pthread_mutex_init(&st.oracle_mu[i], NULL);
		st.oracle_exists[i] = true;
		st.oracle_nblocks[i] = 1;
	}

	CHECK(pagestore_relsize_cache_standalone_init(512) == 0, "stress init");

	for (int i = 0; i < 4; i++)
		pthread_create(&readers[i], NULL, stress_reader, &st);
	for (int i = 0; i < 4; i++)
		pthread_create(&writers[i], NULL, stress_writer, &st);

	for (int i = 0; i < 4; i++)
		pthread_join(writers[i], NULL);
	__atomic_store_n(&st.stop, 1, __ATOMIC_RELEASE);
	for (int i = 0; i < 4; i++)
		pthread_join(readers[i], NULL);

	CHECK(st.bad == 0, "multithreaded stress zero stale reads");

	for (int i = 0; i < STRESS_NKEYS; i++)
		pthread_mutex_destroy(&st.oracle_mu[i]);
	pagestore_relsize_cache_standalone_destroy();
}

/*
 * Unlocked same-key race: writer monotonically grows a single relation fork
 * while 4 readers concurrently execute lookup -> (miss) simulated RPC -> store
 * with NO shared lock between lookup/store and writer's cache updates.
 * Every reader must observe monotonically non-decreasing sizes and the final
 * quiescent cache value must equal the exact final oracle size.
 */
typedef struct RaceState
{
	PageStoreRelKey key;
	BlockNumber oracle_size;
	uint64_t	reads;
	int			started;
	volatile int stop;
	volatile int regressed;
} RaceState;

static void *
race_reader(void *arg)
{
	RaceState  *rs = (RaceState *) arg;
	BlockNumber last_seen = 0;
	uint64_t	iters = 0;

	while (!__atomic_load_n(&rs->stop, __ATOMIC_ACQUIRE))
	{
		PagestoreRelsizeReadToken tok;
		BlockNumber nb;

		if (!pagestore_relsize_lookup_nblocks(&rs->key, &nb, &tok))
		{
			/* Simulated RPC reading current daemon state */
			nb = __atomic_load_n(&rs->oracle_size, __ATOMIC_ACQUIRE);
			pagestore_relsize_store_nblocks(&rs->key, nb, &tok);
		}
		if (nb < last_seen)
			__atomic_store_n(&rs->regressed, 1, __ATOMIC_RELEASE);
		last_seen = nb;
		iters++;
		if (iters == 1)
			__atomic_fetch_add(&rs->started, 1, __ATOMIC_RELEASE);
		if ((iters & 31u) == 0)
			sched_yield();
	}
	__atomic_fetch_add(&rs->reads, iters, __ATOMIC_RELAXED);
	return NULL;
}

static void
test_unlocked_same_key_race(void)
{
	RaceState	rs;
	pthread_t	readers[4];
	PagestoreRelsizeReadToken tok;
	BlockNumber final_nb = 0;

	memset(&rs, 0, sizeof(rs));
	rs.key = make_key(1663, 5, 60001, 0);
	rs.oracle_size = 1;

	CHECK(pagestore_relsize_cache_standalone_init(512) == 0, "race init");
	for (int i = 0; i < 4; i++)
		pthread_create(&readers[i], NULL, race_reader, &rs);

	/* Ensure readers are actively running before mutations begin. */
	while (__atomic_load_n(&rs.started, __ATOMIC_ACQUIRE) < 4)
		sched_yield();

	for (BlockNumber sz = 1; sz <= 25000; sz++)
	{
		PagestoreRelsizeMutGuard g;

		pagestore_relsize_mutation_begin(&rs.key, &g);
		__atomic_store_n(&rs.oracle_size, sz + 1, __ATOMIC_RELEASE);
		pagestore_relsize_mutation_end(&g,
									   g.had_prev_known && g.prev_nblocks <= sz,
									   PS_RELSIZE_EXISTS_KNOWN_SIZE,
									   sz + 1);
	}

	__atomic_store_n(&rs.stop, 1, __ATOMIC_RELEASE);
	for (int i = 0; i < 4; i++)
		pthread_join(readers[i], NULL);

	CHECK(rs.reads > 0, "unlocked same-key race readers executed");
	CHECK(rs.regressed == 0, "unlocked same-key race had zero size regressions");
	if (pagestore_relsize_lookup_nblocks(&rs.key, &final_nb, &tok))
		CHECK(final_nb == 25001, "quiescent cached size equals exact final oracle size");

	pagestore_relsize_cache_standalone_destroy();
}

int
main(void)
{
	test_basic_states();
	test_stale_read_and_concurrent_mutations();
	test_clock_eviction();
	test_multithreaded_stress();
	test_unlocked_same_key_race();

	if (failures != 0)
	{
		fprintf(stderr, "pagestore_relsize_cache_test: %d failure(s)\n", failures);
		return 1;
	}
	printf("pagestore_relsize_cache_test: all tests passed\n");
	return 0;
}
