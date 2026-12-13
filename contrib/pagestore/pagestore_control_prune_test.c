/*
 * Focused core test for control-object retention during image compaction.
 *
 * pg_control images (block 0) and their same-version redo-floor notes (block
 * 1) are pruned by the operational page floor like relation pages, but they
 * are fenced by every retained WAL boundary: the newest image/note pair at or
 * below each owner pin and each live branch cap survives, and the WAL
 * retention floor derived from the surviving notes advances accordingly.  The
 * pair is planned over the complete version chain so a flush boundary between
 * the note and its image can never leave an unnoted image behind.
 *
 * Uses the shared core directly; no daemon, no PostgreSQL.
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <dirent.h>
#include <fcntl.h>
#include <stdint.h>
#include <sys/stat.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/wait.h>

#include "pagestore_artifact_format.h"
#include "pagestore_core.h"
#include "pagestore_fault.h"
#include "pagestore_layer.h"
#include "pagestore_layer_store.h"
#include "pagestore_manifest.h"

#define TEST_TEMP_PATH_MAX 192

/* Failure must stop the test: callers may otherwise use or remove a partial
 * path. Resolve the root because fault injection requires an absolute path. */
static void
test_tmp_template(char *path, size_t capacity)
{
	const char *root = getenv("TMPDIR");
	char name[256];
	char *absolute;
	int n;

	if (root == NULL || *root == '\0')
		root = "/tmp";
	if (strlen(path) >= sizeof(name))
	{
		fprintf(stderr, "temporary fixture name is too long\n");
		exit(2);
	}
	strcpy(name, path);
	absolute = realpath(root, NULL);
	if (absolute == NULL)
	{
		perror("resolve TMPDIR");
		exit(2);
	}
	n = snprintf(path, capacity, "%s/%s", absolute, name);
	free(absolute);
	if (n < 0 || (size_t) n >= capacity)
	{
		fprintf(stderr, "temporary fixture path is too long\n");
		exit(2);
	}
}

static char *
test_mkdtemp(char *path, size_t capacity)
{
	test_tmp_template(path, capacity);
	if (mkdtemp(path) == NULL)
	{
		perror("create temporary fixture directory");
		exit(2);
	}
	return path;
}

static int checks;
static int failed;

static void
check(int ok, const char *name)
{
	checks++;
	if (!ok)
	{
		fprintf(stderr, "FAIL: %s\n", name);
		failed++;
	}
}

static void
remove_tree(const char *path)
{
	DIR *dir = opendir(path);
	struct dirent *entry;

	if (dir == NULL)
	{
		(void) unlink(path);
		return;
	}
	while ((entry = readdir(dir)) != NULL)
	{
		char child[1024];
		struct stat st;
		int n;

		if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0)
			continue;
		n = snprintf(child, sizeof(child), "%s/%s", path, entry->d_name);
		if (n < 0 || (size_t) n >= sizeof(child) || lstat(child, &st) != 0)
			continue;
		if (S_ISDIR(st.st_mode))
			remove_tree(child);
		else
			(void) unlink(child);
	}
	closedir(dir);
	if (rmdir(path) != 0)
		fprintf(stderr, "note: could not remove %s\n", path);
}


static void
configure_core(int flush_every_page)
{
	page_size = 8192;
	segment_size = 65536;
	flush_pages = flush_every_page ? 1 : 64;
	compact_layers = 0;
	segment_gc_enabled = 1;
	cache_pages = 0;
	use_layers = 1;
	ps_nshards = 1;
	ps_storage = &PsStoragePosix;
}

static PsKey
control_key(void)
{
	PsKey key;

	memset(&key, 0, sizeof(key));
	key.klass = PS_KLASS_CONTROL;
	return key;
}

static int
write_control(uint32_t timeline, uint64_t version, uint64_t redo)
{
	PsKey key = control_key();
	unsigned char page[8192];

	ps_lock_shard_wr(ps_shard_of(&key));
	memset(page, 0, sizeof(page));
	memcpy(page, &redo, sizeof(redo));
	ps_artifact_trailer_set(page, PS_REDO_NOTE_MAGIC, PS_REDO_NOTE_VERSION);
	if (append_page(timeline, &key, PS_REDO_NOTE_BLOCK, page, version, NULL) != 0)
	{
		ps_unlock_shard(ps_shard_of(&key));
		return 0;
	}
	memset(page, 0xC3, sizeof(page));
	memcpy(page, &version, sizeof(version));
	if (append_page(timeline, &key, PS_CONTROL_IMAGE_BLOCK, page, version, NULL) != 0)
	{
		ps_unlock_shard(ps_shard_of(&key));
		return 0;
	}
	ps_unlock_shard(ps_shard_of(&key));
	return ps_storage->sync() == 0;
}

/* The redo-floor note alone: a mirror that timed out before its image.
 * Written without the identity trailer, as every note was before one
 * existed, so the tests keep covering the legacy note. */
static int
write_note(uint32_t timeline, uint64_t version, uint64_t redo)
{
	PsKey key = control_key();
	unsigned char page[8192];
	int rc;

	ps_lock_shard_wr(ps_shard_of(&key));
	memset(page, 0, sizeof(page));
	memcpy(page, &redo, sizeof(redo));
	rc = append_page(timeline, &key, PS_REDO_NOTE_BLOCK, page, version, NULL);
	ps_unlock_shard(ps_shard_of(&key));
	return rc == 0 && ps_storage->sync() == 0;
}

/* A note whose trailer names another format: the floor cannot be derived. */
static int
write_foreign_note(uint32_t timeline, uint64_t version, uint64_t redo)
{
	PsKey key = control_key();
	unsigned char page[8192];
	int rc;

	ps_lock_shard_wr(ps_shard_of(&key));
	memset(page, 0, sizeof(page));
	memcpy(page, &redo, sizeof(redo));
	ps_artifact_trailer_set(page, 0x41424344u, 7u);
	rc = append_page(timeline, &key, PS_REDO_NOTE_BLOCK, page, version, NULL);
	ps_unlock_shard(ps_shard_of(&key));
	return rc == 0 && ps_storage->sync() == 0;
}

/* One checkpoint-completing control publication as the compute mirrors it:
 * the exact-redo pair (note, image) at the checkpoint redo, the admission
 * fence at the redo, then the pair and the fence again at the update LSN. */
static int
write_checkpoint(uint32_t timeline, uint64_t redo, uint64_t update)
{
	PsKey key = control_key();
	unsigned char page[8192];
	PsAdmissionFence fence;
	int rc = 0;

	memset(&fence, 0, sizeof(fence));
	fence.magic = 0x50534146;
	fence.version = 1;
	fence.redo_lsn = redo;
	fence.admission_seq = 1;
	ps_lock_shard_wr(ps_shard_of(&key));
	memset(page, 0, sizeof(page));
	memcpy(page, &redo, sizeof(redo));
	rc |= append_page(timeline, &key, PS_REDO_NOTE_BLOCK, page, redo, NULL);
	memset(page, 0xC3, sizeof(page));
	memcpy(page, &redo, sizeof(redo));
	rc |= append_page(timeline, &key, PS_CONTROL_IMAGE_BLOCK, page, redo, NULL);
	memset(page, 0, sizeof(page));
	memcpy(page, &fence, sizeof(fence));
	rc |= append_page(timeline, &key, PS_ADMISSION_FENCE_BLOCK, page, redo, NULL);
	memset(page, 0, sizeof(page));
	memcpy(page, &redo, sizeof(redo));
	rc |= append_page(timeline, &key, PS_REDO_NOTE_BLOCK, page, update, NULL);
	memset(page, 0xC3, sizeof(page));
	memcpy(page, &update, sizeof(update));
	rc |= append_page(timeline, &key, PS_CONTROL_IMAGE_BLOCK, page, update, NULL);
	memset(page, 0, sizeof(page));
	memcpy(page, &fence, sizeof(fence));
	rc |= append_page(timeline, &key, PS_ADMISSION_FENCE_BLOCK, page, update, NULL);
	ps_unlock_shard(ps_shard_of(&key));
	return rc == 0 && ps_storage->sync() == 0;
}

/* The materializer's durable progress marker (control block 3). */
static int
write_marker(uint32_t timeline, uint64_t lsn)
{
	PsKey key = control_key();
	unsigned char page[8192];
	int rc;

	memset(page, 0x3d, sizeof(page));
	memcpy(page, &lsn, sizeof(lsn));
	ps_lock_shard_wr(ps_shard_of(&key));
	rc = append_page(timeline, &key, 3, page, lsn, NULL);
	ps_unlock_shard(ps_shard_of(&key));
	return rc == 0 && ps_storage->sync() == 0;
}

static int
write_relation(uint32_t timeline, uint32_t block, uint64_t lsn)
{
	PsKey key = {1, 1, 1, 0, PS_KLASS_RELATION};
	unsigned char page[8192];
	uint32_t hi = (uint32_t) (lsn >> 32);
	uint32_t lo = (uint32_t) lsn;
	int rc;

	memset(page, 0x5A, sizeof(page));
	memcpy(page, &hi, sizeof(hi));
	memcpy(page + sizeof(hi), &lo, sizeof(lo));
	ps_lock_shard_wr(ps_shard_of(&key));
	rc = append_page(timeline, &key, block, page, lsn, NULL);
	ps_unlock_shard(ps_shard_of(&key));
	return rc == 0;
}

static uint64_t
wal_floor(uint32_t timeline)
{
	PsChannel ch;

	memset(&ch, 0, sizeof(ch));
	ch.opcode = PS_OP_WAL_RETAIN_FLOOR;
	ch.timeline = timeline;
	ch.key = control_key();
	ch.status = PS_STATUS_OK;
	ps_lifecycle_read_lock();
	(void) ps_handle_meta(&ch);
	ps_lifecycle_read_unlock();
	return ch.status == PS_STATUS_OK ? ch.req_lsn : UINT64_MAX;
}

static int
reserve_pin(uint32_t timeline, uint32_t kind, uint64_t owner_id,
			uint32_t generation, uint32_t resources, uint64_t lsn)
{
	PsChannel ch;

	memset(&ch, 0, sizeof(ch));
	ch.opcode = PS_OP_RETENTION_PIN_RESERVE;
	ch.timeline = timeline;
	ch.blocknum = kind;
	ch.parent_timeline = resources;
	ch.old_nblocks = generation;
	ch.req_seq = owner_id;
	ch.req_lsn = lsn;
	ch.status = PS_STATUS_OK;
	ps_lifecycle_read_lock();
	(void) ps_handle_meta(&ch);
	ps_lifecycle_read_unlock();
	return ch.status == PS_STATUS_OK;
}

static int
drop_pin(uint32_t timeline, uint32_t kind, uint64_t owner_id, uint32_t generation)
{
	PsChannel ch;

	memset(&ch, 0, sizeof(ch));
	ch.opcode = PS_OP_RETENTION_PIN_DROP;
	ch.timeline = timeline;
	ch.blocknum = kind;
	ch.old_nblocks = generation;
	ch.req_seq = owner_id;
	ch.status = PS_STATUS_OK;
	ps_lifecycle_read_lock();
	(void) ps_handle_meta(&ch);
	ps_lifecycle_read_unlock();
	return ch.status == PS_STATUS_OK;
}

static int
create_branch(uint32_t timeline, uint32_t parent, uint64_t lsn)
{
	PsChannel ch;

	memset(&ch, 0, sizeof(ch));
	ch.opcode = PS_OP_CREATE_BRANCH;
	ch.timeline = timeline;
	ch.parent_timeline = parent;
	ch.req_lsn = lsn;
	ch.status = PS_STATUS_OK;
	ps_lifecycle_read_lock();
	ps_admission_read_lock();
	ps_lock_shard_wr(0);
	ps_lock_map_wr();
	(void) ps_handle_meta(&ch);
	ps_unlock_map();
	ps_unlock_shard(0);
	ps_admission_read_unlock();
	ps_lifecycle_read_unlock();
	return ch.status == PS_STATUS_OK;
}

static int
read_control_at(uint32_t timeline, uint32_t block, uint64_t lsn,
				uint64_t *version_out)
{
	PsKey key = control_key();
	unsigned char page[8192];
	int rc;

	ps_lifecycle_read_lock();
	ps_lock_shard_rd(ps_shard_of(&key));
	rc = read_resolve(timeline, &key, block, lsn, 0, page, NULL);
	ps_unlock_shard(ps_shard_of(&key));
	ps_lifecycle_read_unlock();
	if (rc != 1)
		return 0;
	memcpy(version_out, page, sizeof(*version_out));
	return 1;
}

static void
run_maintenance(int rounds)
{
	for (int i = 0; i < rounds; i++)
		(void) ps_core_maintenance();
}

static void
close_store(void)
{
	ps_core_close();
	if (ps_storage->close != NULL)
		ps_storage->close();
}

static int read_relation_at(uint32_t block, uint64_t lsn);

/* Recovery verifies every covered local layer even when checksums are computed
 * concurrently; corrupting one must still fail startup before any page serves. */
static void
test_parallel_recovery_rejects_corrupt_layer(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-recovery-verify-XXXXXX";
	char layer_path[4096] = {0};
	unsigned char original = 0, damaged;
	int fd;
	uint32_t layers = 0;

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open multi-layer recovery verification fixture");
	for (uint32_t i = 0; i < 12; i++)
		check(write_relation(0, i, 1000 + i), "write recovery verification layer");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
	{
		PsLayerDesc *d = &ps_layer_map.layers[i];

		if (d->kind != PS_LAYER_IMAGE || d->deleting || d->location_count == 0)
			continue;
		layers++;
		if (layer_path[0] == '\0')
			snprintf(layer_path, sizeof(layer_path), "%s", d->locations[0].uri);
	}
	ps_unlock_map();
	check(layers >= 4 && layer_path[0] != '\0', "fixture has multiple covered layers");
	close_store();
	fd = open(layer_path, O_RDWR);
	check(fd >= 0 && pread(fd, &original, 1, 0) == 1,
		  "read recovery layer byte before corruption");
	if (fd >= 0)
	{
		damaged = original ^ 0x80;
		check(pwrite(fd, &damaged, 1, 0) == 1 && fsync(fd) == 0,
			  "corrupt one layer without changing its size");
		close(fd);
	}
	check(ps_core_open(store) != 0, "recovery rejects a corrupt covered layer");
	fd = open(layer_path, O_WRONLY);
	check(fd >= 0 && pwrite(fd, &original, 1, 0) == 1 && fsync(fd) == 0,
		  "restore the corrupted layer byte");
	if (fd >= 0)
		close(fd);
	check(ps_core_open(store) == 0, "recovery accepts restored layers");
	for (uint32_t i = 0; i < 12; i++)
		check(read_relation_at(i, 1000 + i), "restored layer page is readable");
	close_store();
	remove_tree(store);
}

static int
read_relation_asof(uint32_t block, uint64_t lsn, uint64_t expected)
{
	PsKey key = {1, 1, 1, 0, PS_KLASS_RELATION};
	unsigned char page[8192];
	uint32_t hi, lo;
	int rc;

	ps_lifecycle_read_lock();
	ps_lock_shard_rd(ps_shard_of(&key));
	rc = read_resolve(0, &key, block, lsn, 0, page, NULL);
	ps_unlock_shard(ps_shard_of(&key));
	ps_lifecycle_read_unlock();
	if (rc != 1)
		return 0;
	memcpy(&hi, page, sizeof(hi));
	memcpy(&lo, page + sizeof(hi), sizeof(lo));
	return (((uint64_t) hi << 32) | lo) == expected;
}

static int
read_relation_at(uint32_t block, uint64_t lsn)
{
	return read_relation_asof(block, lsn, lsn);
}

static int
read_relation_byte(uint32_t block, uint64_t lsn, unsigned char expected)
{
	PsKey key = {1, 1, 1, 0, PS_KLASS_RELATION};
	unsigned char page[8192];
	int rc;

	ps_lifecycle_read_lock();
	ps_lock_shard_rd(ps_shard_of(&key));
	rc = read_resolve(0, &key, block, lsn, 0, page, NULL);
	ps_unlock_shard(ps_shard_of(&key));
	ps_lifecycle_read_unlock();
	return rc == 1 && page[8] == expected;
}

static void
test_segment_gc_does_not_starve_compaction(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-gc-compaction-fairness-XXXXXX";
	uint64_t before;
	int wrote = 1;

	configure_core(1);
	compact_layers = 1;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open segment GC and compaction fairness store");
	for (uint32_t block = 0; block < 24; block++)
		wrote &= write_relation(0, block, 1000 + block);
	check(wrote && ps_storage->seg_size(0, 0) > 0,
		  "create closed segments and excess image layers");
	before = ps_test_compaction_count();
	(void) ps_core_maintenance();
	check(ps_storage->seg_size(0, 0) < 0,
		  "the maintenance turn reclaims a closed segment");
	(void) ps_core_maintenance();
	check(ps_test_compaction_count() > before,
		  "a reclaimed segment does not prevent compaction on the next turn");
	run_maintenance(64);
	check(read_relation_at(0, 1000) && read_relation_at(23, 1023),
		  "fair segment reclamation and compaction preserve pages");
	close_store();
	remove_tree(store);
}

static void
test_segment_gc_batch_compaction_turns(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-gc-batch-fairness-XXXXXX";
	uint64_t before;
	int wrote = 1;

	configure_core(1);
	compact_layers = 1;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open batch compaction fairness store");
	for (uint32_t block = 0; block < 40; block++)
		wrote &= write_relation(0, block, 1000 + block);
	check(wrote && ps_storage->seg_size(0, 4) > 0,
		  "create at least five closed segments with excess layers");
	(void) ps_core_maintenance();
	check(ps_storage->seg_size(0, 4) < 0, "one turn reclaims at least five segments");

	/* Refill before every opportunity. Use the synchronous merge so
	 * cleanup of retired inputs does not consume separate ticks. */
	before = ps_test_compaction_count();
	for (uint32_t turn = 0; turn < 4; turn++)
	{
		for (uint32_t i = 0; i < 8; i++)
		{
			uint32_t block = 40 + turn * 8 + i;

			wrote &= write_relation(0, block, 1000 + block);
		}
		ps_test_force_legacy_compaction(0);
		(void) ps_core_maintenance();
	}
	check(wrote && ps_test_compaction_count() == before + 4 &&
		  ps_storage->seg_size(0, 6) > 0,
		  "one GC batch gives refilled layers four compaction turns");
	check(write_relation(0, 72, 1072), "keep compaction due on the fifth turn");
	(void) ps_core_maintenance();
	check(ps_storage->seg_size(0, 6) < 0,
		  "segment GC resumes after four turns even with fresh layers");
	run_maintenance(64);
	check(read_relation_at(0, 1000) && read_relation_at(39, 1039) &&
		  read_relation_at(72, 1072), "batch scheduling preserves old and new pages");
	close_store();
	remove_tree(store);
}

static void
test_nonzero_floor_bounded_plan(int prune_needed)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-bounded-floor-XXXXXX";
	uint64_t before, prune_before;

	configure_core(1);
	segment_gc_enabled = 0;
	compact_layers = 100;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open nonzero-floor compaction store");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000),
		  "set nonzero page-history floor");
	check(write_relation(0, 0, 1000) &&
		  write_relation(0, prune_needed ? 0 : 1, 2000) &&
		  write_relation(0, 2, 3000),
		  "write relation-only input layers");
	before = ps_test_bounded_nonzero_plan_count();
	prune_before = ps_test_bounded_prune_published_count();
	compact_layers = 1;
	/* Count is process-global, so compare with the value before this store. */
	for (int i = 0; i < 64 && !prune_needed &&
		 ps_test_bounded_nonzero_plan_count() == before; i++)
		(void) ps_core_maintenance();
	if (!prune_needed)
	{
		check(ps_test_bounded_nonzero_plan_count() > before &&
			  ps_test_page_prune_due(0, 0),
			  "nonzero bounded merge preserves a later pruning request");
		check(read_relation_at(0, 1000) && read_relation_at(1, 2000) &&
			  read_relation_at(2, 3000),
			  "bounded nonzero-floor merge preserves every page");
	}
	run_maintenance(64);
	if (prune_needed)
	{
		uint32_t old_versions = 0;

		ps_lock_map_rd();
		for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		{
			PsImgIndexEnt *idx = NULL;
			uint32_t n = 0;

			if (ps_layer_map.layers[i].kind != PS_LAYER_IMAGE ||
				ps_layer_map.layers[i].deleting)
				continue;
			if (ps_image_layer_read_index(&ps_layer_map.layers[i], &idx, &n) == 0)
				for (uint32_t j = 0; j < n; j++)
					if (idx[j].key.klass == PS_KLASS_RELATION &&
						idx[j].block == 0 && idx[j].lsn == 1000)
						old_versions++;
			free(idx);
		}
		ps_unlock_map();
		check(ps_test_bounded_nonzero_plan_count() == before,
			  "prunable history falls back from the bounded merge");
		check(ps_test_bounded_prune_published_count() > prune_before,
			  "prunable history publishes through the bounded pruning path");
		check(old_versions == 0 && read_relation_asof(0, 5000, 2000),
			  "bounded pruning removes obsolete layer history and preserves its successor");
	}
	else
		check(!ps_test_page_prune_due(0, 0),
			  "deferred pruning eventually completes");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_asof(0, 5000,
											prune_needed ? 2000 : 1000) &&
		  read_relation_asof(2, 5000, 3000),
		  "nonzero-floor result survives restart");
	close_store();
	remove_tree(store);
}

static void
test_bounded_compaction_maintenance(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-bounded-core-XXXXXX";
	uint64_t before, zero_before;
	uint32_t live = 0;
	int shared = 0;

	configure_core(1);
	compact_layers = 100;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open bounded compaction store");
	check(write_relation(0, 0, 1000), "seed bounded compaction store");
	run_maintenance(32); /* consume startup pruning request */
	check(!ps_test_page_prune_due(0, 0), "startup pruning has converged");
	check(write_relation(0, 1, 2000) && write_relation(0, 1, 2000) &&
		  write_relation(0, 2, 3000),
		  "add bounded compaction inputs");
	before = ps_test_bounded_compaction_count();
	zero_before = ps_test_bounded_zero_floor_count();
	compact_layers = 1;
	run_maintenance(64);
	check(ps_test_bounded_compaction_count() > before,
		  "maintenance invokes bounded local compaction");
	check(ps_test_bounded_zero_floor_count() > zero_before,
		  "zero-floor maintenance bypasses the unbounded planner");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
			!ps_layer_map.layers[i].deleting && ps_layer_map.layers[i].timeline == 0)
		{
			PsImgIndexEnt *index = NULL;
			uint32_t count = 0;

			live++;
			if (ps_image_layer_read_index(&ps_layer_map.layers[i], &index, &count) == 0)
				for (uint32_t j = 1; j < count; j++)
					if (index[j - 1].key.klass == PS_KLASS_RELATION &&
						index[j - 1].block == 1 && index[j].block == 1 &&
						index[j - 1].lsn == 2000 && index[j].lsn == 2000 &&
						index[j - 1].admission_seq != index[j].admission_seq &&
						index[j - 1].data_off == index[j].data_off)
						shared = 1;
			free(index);
		}
	ps_unlock_map();
	check(live == 1, "bounded compaction reduces live layers");
	check(shared, "real compaction shares identical pages with distinct sequences");
	check(read_relation_at(0, 1000) &&
		  read_relation_at(1, 2000) && read_relation_at(2, 3000),
		  "bounded compaction preserves source versions");
	close_store();
	check(ps_core_open(store) == 0 &&
		  read_relation_at(0, 1000) &&
		  read_relation_at(1, 2000) && read_relation_at(2, 3000),
		  "bounded compaction survives restart");
	close_store();
	remove_tree(store);
}

static void
isolated_compaction_write(void *arg)
{
	int *wrote = arg;

	ps_test_set_compaction_unlocked_hook(NULL, NULL);
	*wrote = write_relation(0, 0, 3000);
}

static void
test_bounded_isolated_compaction(int nonzero_floor)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-isolated-merge-XXXXXX";
	uint64_t before, nonzero_before, materialize_before, max_before = 0, replacement_bytes = 0;
	uint32_t live_before = 0, live_after = 0;
	int concurrent_write = 0;

	configure_core(1);
	compact_layers = 1000;
	segment_gc_enabled = 0;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open isolated compaction fixture");
	if (nonzero_floor)
		check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
						  PS_RETENTION_RESOURCE_PAGE_HISTORY, 1000),
			  "pin the historical view for isolated compaction");
	check(write_relation(0, 0, 1000), "seed isolated compaction fixture");
	run_maintenance(32);
	check(write_relation(0, 0, 1500) && write_relation(0, 0, 2000),
		  "write overlapping range");
	for (uint32_t block = 1; block <= 65; block++)
		check(write_relation(0, block, 2000 + block), "write isolated range");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
		{
			live_before++;
			if (ps_layer_map.layers[i].layer_id > max_before)
				max_before = ps_layer_map.layers[i].layer_id;
		}
	ps_unlock_map();
	before = ps_test_bounded_compaction_count();
	nonzero_before = ps_test_bounded_nonzero_plan_count();
	materialize_before = ps_test_compaction_materialize_count();
	compact_layers = 1;
	ps_test_set_compaction_unlocked_hook(isolated_compaction_write, &concurrent_write);
	(void) ps_core_maintenance();
	ps_test_set_compaction_unlocked_hook(NULL, NULL);
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
		{
			live_after++;
			if (ps_layer_map.layers[i].layer_id > max_before &&
				ps_layer_map.layers[i].lsn_end <= 2000)
				replacement_bytes += ps_layer_map.layers[i].locations[0].size;
		}
	ps_unlock_map();
	check(concurrent_write && live_before > PS_IMAGE_MERGE_MAX_INPUTS &&
		  live_after >= 65 && live_after < live_before &&
		  ps_test_bounded_compaction_count() > before &&
		  (!nonzero_floor || ps_test_bounded_nonzero_plan_count() > nonzero_before),
		  "isolated component compacts across a concurrent write");
	check(ps_test_compaction_materialize_count() == materialize_before,
		  "bounded selection does not materialize every unrelated layer");
	check(replacement_bytes > 0 && replacement_bytes <=
		  (uint64_t) 2 * PS_IMAGE_BATCH_MAX_RECORDS * page_size,
		  "isolated replacement stays within its reserved output budget");
	check(read_relation_at(0, 3000) && read_relation_at(65, 2065),
		  "concurrent write and excluded range remain readable");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_at(0, 3000) &&
		  read_relation_at(65, 2065), "isolated merge survives recovery");
	close_store();
	remove_tree(store);
}

static void
test_isolated_compaction_crash(const char *fault)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-isolated-crash-XXXXXX";
	char control[TEST_TEMP_PATH_MAX] = "pagestore-isolated-fault-XXXXXX";
	char arm[512];
	FILE *file;
	int status = 0, ok;
	pid_t child;

	configure_core(1);
	segment_gc_enabled = 0;
	compact_layers = 1000;
	if (!test_mkdtemp(store, sizeof(store)) || !test_mkdtemp(control, sizeof(control)) ||
		snprintf(arm, sizeof(arm), "%s/arm", control) >= (int) sizeof(arm) ||
		(file = fopen(arm, "w")) == NULL)
	{
		check(0, "prepare isolated compaction crash fixture");
		return;
	}
	fclose(file);
	ok = ps_core_open(store) == 0 && write_relation(0, 0, 1000);
	run_maintenance(32);
	ok = ok && write_relation(0, 0, 2000);
	for (uint32_t block = 1; block <= 65 && ok; block++)
		ok = write_relation(0, block, 2000 + block);
	close_store();
	child = fork();
	if (child == 0)
	{
		if (!ok || setenv("PAGESTORE_TEST_FAULT_NAME", fault, 1) != 0 ||
			setenv("PAGESTORE_TEST_FAULT_ACTION", "crash", 1) != 0 ||
			setenv("PAGESTORE_TEST_FAULT_HIT", "1", 1) != 0 ||
			setenv("PAGESTORE_TEST_FAULT_DIR", control, 1) != 0 ||
			ps_fault_init(store) != 0 || ps_core_open(store) != 0)
			_exit(91);
		compact_layers = 1;
		run_maintenance(64);
		_exit(92);
	}
	check(child > 0 && waitpid(child, &status, 0) == child &&
		  WIFEXITED(status) && WEXITSTATUS(status) == PS_FAULT_CRASH_EXIT,
		  "isolated compaction reaches requested crash point");
	check(ps_core_open(store) == 0 && read_relation_at(0, 2000) &&
		  read_relation_at(65, 2065), "isolated crash preserves selected and excluded pages");
	close_store();
	remove_tree(store);
	remove_tree(control);
}

static void
test_isolated_compaction_late_candidate(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-isolated-late-XXXXXX";
	uint64_t before;
	uint32_t live_before = 0, live_after = 0;

	configure_core(1);
	compact_layers = 1000;
	segment_gc_enabled = 0;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open late isolated candidate fixture");
	check(write_relation(0, 0, 1000), "seed late candidate fixture");
	run_maintenance(32);
	for (uint32_t block = 1; block <= 65; block++)
		check(write_relation(0, block, 2000 + block), "write early isolated singleton");
	check(write_relation(0, 65, 3000), "write late overlapping candidate");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			live_before++;
	ps_unlock_map();
	before = ps_test_bounded_compaction_count();
	compact_layers = 1;
	(void) ps_core_maintenance();
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			live_after++;
	ps_unlock_map();
	check(live_before > PS_IMAGE_MERGE_MAX_INPUTS && live_after >= 65 &&
		  live_after < live_before && ps_test_bounded_compaction_count() > before,
		  "late isolated component is selected without a full rewrite");
	check(read_relation_at(0, 1000) && read_relation_at(65, 3000),
		  "early and late ranges stay readable");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_at(0, 1000) &&
		  read_relation_at(65, 3000), "late component survives recovery");
	close_store();
	remove_tree(store);
}

static void
test_isolated_compaction_resumes_search(int nonzero_floor, int restart_before_resume)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-isolated-resume-XXXXXX";
	uint64_t before;
	uint32_t live_before = 0, live_after_first = 0, live_after = 0;

	configure_core(1);
	compact_layers = 1000;
	segment_gc_enabled = 0;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open resumable isolated search fixture");
	if (nonzero_floor)
		check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
						  PS_RETENTION_RESOURCE_PAGE_HISTORY, 1000),
			  "retain a historical view across deferred search");
	check(write_relation(0, 0, 1000), "seed resumable search fixture");
	run_maintenance(32);
	for (uint32_t block = 1; block <= 250; block++)
		check(write_relation(0, block, 2000 + block), "write resumable-search singleton");
	check(write_relation(0, 250, 4000), "write resumable-search late component");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			live_before++;
	ps_unlock_map();
	before = ps_test_bounded_compaction_count();
	compact_layers = 1;
	(void) ps_core_maintenance();
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			live_after_first++;
	ps_unlock_map();
	check(live_after_first == live_before && ps_test_bounded_compaction_count() == before,
		  "search budget exhaustion defers instead of rewriting all sources");
	if (restart_before_resume)
	{
		close_store();
		check(ps_core_open(store) == 0 && read_relation_at(0, 1000) &&
			  read_relation_at(250, 4000), "restart during deferred search preserves pages");
	}
	for (int i = 0; i < 8 && ps_test_bounded_compaction_count() == before; i++)
		(void) ps_core_maintenance();
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			live_after++;
	ps_unlock_map();
	check(ps_test_bounded_compaction_count() > before && live_after >= 250 &&
		  live_after < live_before,
		  "a later maintenance turn selects the late component");
	check(read_relation_at(0, 1000) && read_relation_at(250, 4000),
		  "resumed search preserves selected and excluded pages");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_at(0, 1000) &&
		  read_relation_at(250, 4000), "resumed search survives restart");
	close_store();
	remove_tree(store);
}

static void
test_isolated_search_exhausted_progress(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-isolated-exhausted-XXXXXX";
	uint32_t live_before = 0, live_after = 0;

	configure_core(1);
	compact_layers = 1000;
	segment_gc_enabled = 0;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		  reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_PAGE_HISTORY, 1000) &&
		  write_relation(0, 0, 1000), "open exhausted isolated search fixture");
	run_maintenance(32);
	for (uint32_t block = 1; block <= 250; block++)
		check(write_relation(0, block, 2000 + block), "write singleton without a merge partner");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			live_before++;
	ps_unlock_map();
	compact_layers = 1;
	run_maintenance(8);
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			live_after++;
	ps_unlock_map();
	check(live_after < live_before && read_relation_at(0, 1000) &&
		  read_relation_at(250, 2250), "exhausted search does not repeat forever");
	close_store();
	remove_tree(store);
}

static int
legacy_budget_pin_root(int pin)
{
	int found = 0;

	ps_lock_map_wr();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
	{
		PsLayerDesc *d = &ps_layer_map.layers[i];

		if (d->kind == PS_LAYER_IMAGE && !d->deleting && d->timeline == 0)
		{
			if (pin)
				__atomic_add_fetch(&d->cache_readers, 1, __ATOMIC_ACQ_REL);
			else
				__atomic_sub_fetch(&d->cache_readers, 1, __ATOMIC_ACQ_REL);
			found = 1;
			break;
		}
	}
	ps_unlock_map();
	return found;
}

static void
legacy_budget_add_after_preflight(void *arg)
{
	int *wrote = arg;

	ps_test_set_legacy_preflight_hook(NULL, NULL);
	*wrote = write_relation(0, 2, 1200);
	/* Exercise the legacy writer after the concurrent layer arrives. */
	ps_test_force_legacy_compaction(0);
}

static void
test_legacy_budget_rechecks_new_layer(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-legacy-budget-race-XXXXXX";
	uint64_t rejects;
	uint32_t live = 0;
	int wrote = 0;

	configure_core(1);
	compact_layers = 100;
	segment_gc_enabled = 0;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		  write_relation(0, 0, 1000) && write_relation(0, 1, 1100),
		  "prepare preflight budget race");
	ps_test_set_legacy_record_limit(2);
	rejects = ps_test_legacy_budget_rejections();
	ps_test_set_legacy_preflight_hook(legacy_budget_add_after_preflight, &wrote);
	compact_layers = 1;
	for (int i = 0; i < 32 && !wrote; i++)
		(void) ps_core_maintenance();
	ps_test_set_legacy_preflight_hook(NULL, NULL);
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			live++;
	ps_unlock_map();
	check(wrote && ps_test_legacy_budget_rejections() > rejects && live <= 3 &&
		  read_relation_at(0, 1000) && read_relation_at(2, 1200),
		  "new layer after preflight cannot bypass output budget");
	ps_test_set_legacy_record_limit(0);
	close_store();
	check(ps_core_open(store) == 0 && read_relation_at(0, 1000) && read_relation_at(2, 1200),
		  "budget race preserves source data after restart");
	close_store();
	remove_tree(store);
}

static void
legacy_budget_preflight_mark(void *arg)
{
	int *called = arg;

	*called = 1;
}

static void
test_legacy_budget_retries_small_bounded(int conflicted)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-legacy-budget-small-XXXXXX";
	uint64_t rejected, bounded, largest = 0;
	uint32_t before = 0, after = 0;

	configure_core(0);
	segment_size = 64 * 1024 * 1024;
	flush_pages = 2100;
	compact_layers = 100;
	segment_gc_enabled = 0;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open small over-budget timeline");
	for (uint32_t i = 0; i < 2100; i++)
		check(write_relation(0, i, 1000 + i), "write large isolated source");
	check(ps_test_resize_empty_memtable(0, 1) == 0 &&
		  write_relation(0, 3000, 5000) && write_relation(0, 3000, 5100),
		  "prepare two small sources disjoint from the oversized layer");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
		{
			before++;
			if (ps_layer_map.layers[i].location_count != 0 &&
				ps_layer_map.layers[i].locations[0].size > largest)
				largest = ps_layer_map.layers[i].locations[0].size;
		}
	ps_unlock_map();
	ps_test_set_legacy_record_limit(2);
	if (conflicted)
		ps_test_force_legacy_compaction(0);
	rejected = ps_test_legacy_budget_rejections();
	bounded = ps_test_bounded_compaction_count();
	compact_layers = 1;
	for (int i = 0; i < 32 && ps_test_legacy_budget_rejections() == rejected; i++)
		(void) ps_core_maintenance();
	check(before == 3 && largest > (uint64_t) 2 * PS_IMAGE_BATCH_MAX_RECORDS * page_size &&
		  ps_test_legacy_budget_rejections() > rejected,
		  "small timeline contains an oversized layer and encounters the budget");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			after++;
	ps_unlock_map();
	check(ps_test_bounded_compaction_count() > bounded && after < before &&
		  read_relation_at(0, 1000) && read_relation_at(2099, 3099) &&
		  read_relation_at(3000, 5000) && read_relation_at(3000, 5100),
		  conflicted ? "budget retry clears stale conflict and compacts bounded inputs" :
		  "budget retry compacts bounded inputs on a small layer set");
	ps_test_set_legacy_record_limit(0);
	close_store();
	check(ps_core_open(store) == 0 && read_relation_at(0, 1000) &&
		  read_relation_at(2099, 3099) && read_relation_at(3000, 5000) &&
		  read_relation_at(3000, 5100),
		  "bounded budget retry preserves pages after restart");
	close_store();
	remove_tree(store);
}

static void
test_legacy_output_budget_fairness(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-legacy-budget-XXXXXX";
	uint64_t rejects, after;
	uint32_t root_before = 0, root_after = 0, child_before = 0, child_after = 0;
	int preflight_passed = 0;

	configure_core(1);
	compact_layers = 100;
	segment_gc_enabled = 0;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		  write_relation(0, 0, 1000) && write_relation(0, 1, 1100) &&
		  write_relation(0, 2, 1200) && create_branch(1, 0, 1500) &&
		  write_relation(1, 0, 2100) && write_relation(1, 1, 2200),
		  "prepare over-budget parent and small child timelines");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
	{
		PsLayerDesc *d = &ps_layer_map.layers[i];
		if (d->kind == PS_LAYER_IMAGE && !d->deleting)
		{
			root_before += d->timeline == 0;
			child_before += d->timeline == 1;
		}
	}
	ps_unlock_map();
	check(legacy_budget_pin_root(1), "pin blocked parent input");
	ps_test_set_legacy_record_limit(2);
	rejects = ps_test_legacy_budget_rejections();
	ps_test_set_legacy_preflight_hook(legacy_budget_preflight_mark, &preflight_passed);
	compact_layers = 1;
	for (int i = 0; i < 32 && ps_test_legacy_budget_rejections() == rejects; i++)
		(void) ps_core_maintenance();
	after = ps_test_legacy_budget_rejections();
	ps_test_set_legacy_preflight_hook(NULL, NULL);
	check(root_before >= 3 && child_before >= 2 && after > rejects && !preflight_passed,
		  "oversized legacy fallback is refused before output");
	for (int i = 0; i < 16; i++)
		(void) ps_core_maintenance();
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
	{
		PsLayerDesc *d = &ps_layer_map.layers[i];
		if (d->kind == PS_LAYER_IMAGE && !d->deleting)
		{
			root_after += d->timeline == 0;
			child_after += d->timeline == 1;
		}
	}
	ps_unlock_map();
	check(root_after == root_before && child_after < child_before &&
		  read_relation_at(0, 1000) && read_relation_at(2, 1200),
		  "budget rejection backs off while another timeline compacts");
	check(legacy_budget_pin_root(0), "release blocked parent input");
	ps_test_set_legacy_record_limit(0);
	close_store();
	check(ps_core_open(store) == 0 && read_relation_at(0, 1000) && read_relation_at(2, 1200),
		  "rejected fallback preserves source data after restart");
	close_store();
	remove_tree(store);
}

static void
test_busy_parent_does_not_starve_branch_compaction(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-compaction-fairness-XXXXXX";
	uint32_t child_layers = 0;
	int wrote = 1;

	configure_core(1);
	segment_gc_enabled = 0;
	compact_layers = 100;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		  write_relation(0, 0, 1000) && write_relation(0, 1, 1100) &&
		  create_branch(1, 0, 1500) && write_relation(1, 0, 2100) &&
		  write_relation(1, 1, 2200), "create due parent and branch compactions");
	compact_layers = 1;
	for (uint32_t i = 0; i < 8; i++)
	{
		/* Refill the parent before every turn, even after a successful merge. */
		wrote &= write_relation(0, i + 2, 3000 + i);
		(void) ps_core_maintenance();
	}
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
	{
		const PsLayerDesc *d = &ps_layer_map.layers[i];

		child_layers += d->kind == PS_LAYER_IMAGE && !d->deleting && d->timeline == 1;
	}
	ps_unlock_map();
	check(wrote && child_layers == 1 && read_relation_at(9, 3007),
		  "a busy parent does not starve eligible branch compaction");
	close_store();
	remove_tree(store);
}

static void
test_large_newest_suffix_selection(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-large-suffix-XXXXXX";
	PsLayerMap map;
	uint64_t ids[PS_IMAGE_MERGE_MAX_INPUTS];
	uint32_t n;

	configure_core(0);
	if (test_mkdtemp(store, sizeof(store)) == NULL || ps_core_open(store) != 0)
	{
		check(0, "open large suffix fixture");
		return;
	}
	ps_layer_map_init(&map);
	for (uint32_t i = 1; i <= 4000; i++)
	{
		PsLayerDesc d = {0};

		d.layer_id = i;
		d.kind = PS_LAYER_IMAGE;
		d.location_count = 1;
		d.locations[0].tier = PS_LAYER_TIER_LOCAL_HOT;
		d.locations[0].available = true;
		d.locations[0].size = 8192;
		if (ps_layer_map_add(&map, &d) != 0)
		{
			check(0, "allocate large suffix fixture");
			ps_layer_map_free(&map);
			close_store();
			remove_tree(store);
			return;
		}
	}
	n = ps_test_bounded_newest_suffix(&map, ids);
	check(n == PS_IMAGE_MERGE_MAX_INPUTS && ids[0] == 4000 &&
		  ids[n - 1] == 4000 - PS_IMAGE_MERGE_MAX_INPUTS + 1,
		  "newest suffix remains selectable beyond the forward-search budget");
	/* A changed physical order must still select by layer ID. */
	{
		PsLayerDesc tmp = map.layers[0];
		map.layers[0] = map.layers[map.nlayers - 1];
		map.layers[map.nlayers - 1] = tmp;
	}
	n = ps_test_bounded_newest_suffix(&map, ids);
	check(n == PS_IMAGE_MERGE_MAX_INPUTS && ids[0] == 4000 &&
		  ids[n - 1] == 4000 - PS_IMAGE_MERGE_MAX_INPUTS + 1,
		  "suffix selection uses layer IDs instead of map order");
	ps_layer_map_free(&map);
	close_store();
	remove_tree(store);
}

static void
test_bounded_overlapping_suffix(int nonzero_floor)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-overlap-suffix-XXXXXX";
	uint64_t before;
	uint32_t live_before = 0, live_after = 0;

	configure_core(1);
	compact_layers = 1000;
	segment_gc_enabled = 0;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		  write_relation(0, 0, 1000), "open overlapping suffix fixture");
	run_maintenance(32);
	if (nonzero_floor)
		check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
						  PS_RETENTION_RESOURCE_PAGE_HISTORY, 1000),
			  "pin history for overlapping suffix compaction");
	for (uint32_t i = 1; i < 70; i++)
		check(write_relation(0, 0, 1000 + i), "write overlapping suffix version");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			live_before++;
	ps_unlock_map();
	before = ps_test_bounded_compaction_count();
	compact_layers = 1;
	for (int i = 0; i < 32 && ps_test_bounded_compaction_count() == before; i++)
		(void) ps_core_maintenance();
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			live_after++;
	ps_unlock_map();
	check(live_before > PS_IMAGE_MERGE_MAX_INPUTS && live_after > 1 &&
		  live_after < live_before && ps_test_bounded_compaction_count() > before,
		  "overlapping newest suffix merges without rewriting older layers");
	check(read_relation_at(0, 1000) && read_relation_at(0, 1069),
		  "suffix merge preserves old and latest versions");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_at(0, 1000) &&
		  read_relation_at(0, 1069), "suffix merge survives restart");
	close_store();
	remove_tree(store);
}

static void
test_large_overlap_suffix_gets_early_turn(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-large-overlap-turn-XXXXXX";
	uint64_t before;
	uint64_t bytes_before = 0, bytes_after = 0;
	uint32_t live_before = 0, live_after = 0;
	int wrote = 1;

	configure_core(1);
	compact_layers = 2000;
	segment_gc_enabled = 0;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open large overlap scheduling fixture");
	for (uint32_t i = 0; i < 1100; i++)
		wrote &= write_relation(0, 0, 1000 + i);
	check(wrote, "build more than a thousand overlapping layers");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
		{
			live_before++;
			bytes_before += ps_layer_map.layers[i].locations[0].size;
		}
	ps_unlock_map();
	before = ps_test_bounded_compaction_count();
	compact_layers = 1;
	for (int i = 0; i < 4 && ps_test_bounded_compaction_count() == before; i++)
		(void) ps_core_maintenance();
	check(ps_test_bounded_compaction_count() > before,
		  "large overlapping map attempts a newest suffix promptly");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
		{
			live_after++;
			bytes_after += ps_layer_map.layers[i].locations[0].size;
		}
	ps_unlock_map();
	fprintf(stderr, "large overlapping map: %u -> %u live layers, %llu -> %llu bytes\n",
			live_before, live_after, (unsigned long long) bytes_before,
			(unsigned long long) bytes_after);
	check(live_before >= 1024 && live_after < live_before,
		  "early suffix merge reduces the live layer count");
	check(read_relation_at(0, 1000) && read_relation_at(0, 2099),
		  "early suffix scheduling preserves old and new versions");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_at(0, 1000) &&
		  read_relation_at(0, 2099), "early suffix data survives restart");
	close_store();
	remove_tree(store);
}

static void
test_large_suffix_merges_when_pruning_cannot_progress(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-large-retained-suffix-XXXXXX";
	uint64_t before, materialized;
	uint32_t live_before = 0, live_after = 0;

	configure_core(1);
	compact_layers = 2000;
	segment_gc_enabled = 0;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		  write_relation(0, 0, 1000), "open rejected large suffix fixture");
	run_maintenance(32);
	for (uint32_t i = 1; i <= 1600; i++)
		check(write_relation(0, 0, 1000 + i), "write overlapping obsolete suffix version");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_PAGE_HISTORY, 10000),
		  "set a floor that makes pruning desirable");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			live_before++;
	ps_unlock_map();
	before = ps_test_bounded_compaction_count();
	materialized = ps_test_compaction_materialize_count();
	compact_layers = 1;
	for (int i = 0; i < 256 && ps_test_bounded_compaction_count() == before; i++)
		(void) ps_core_maintenance();
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			live_after++;
	ps_unlock_map();
	check(ps_test_bounded_compaction_count() > before &&
		  ps_test_compaction_materialize_count() == materialized &&
		  live_after + PS_IMAGE_MERGE_MAX_INPUTS / 2 <= live_before,
		  "overlapping suffix reduces layer count even when safe pruning cannot proceed");
	check(ps_test_page_prune_due(0, 0) && read_relation_at(0, 1000) &&
		  read_relation_at(0, 2590) && read_relation_at(0, 2600),
		  "suffix keeps selected and older versions available for later pruning");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_at(0, 1000) &&
		  read_relation_at(0, 2590) && read_relation_at(0, 2600),
		  "all suffix versions remain readable after restart");
	close_store();
	remove_tree(store);
}

static void
test_mixed_control_suffix_merge(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-mixed-suffix-XXXXXX";
	uint64_t before, version = 0;
	uint32_t live_before = 0, live_after = 0;

	configure_core(1);
	compact_layers = 1000;
	segment_gc_enabled = 0;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		  reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_PAGE_HISTORY, 1000) &&
		  write_relation(0, 0, 1000), "open mixed suffix fixture");
	run_maintenance(32);
	for (uint32_t i = 1; i < 70; i++)
		check(write_relation(0, 0, 1000 + i), "write mixed suffix history");
	check(write_control(0, 2000, 900), "append control records to suffix");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			live_before++;
	ps_unlock_map();
	before = ps_test_bounded_nonzero_plan_count();
	compact_layers = 1;
	for (int i = 0; i < 32 && ps_test_bounded_nonzero_plan_count() == before; i++)
		(void) ps_core_maintenance();
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			live_after++;
	ps_unlock_map();
	check(live_before > PS_IMAGE_MERGE_MAX_INPUTS && live_after < live_before &&
		  ps_test_bounded_nonzero_plan_count() > before,
		  "bounded merge accepts control data while preserving all versions");
	check(read_relation_at(0, 1000) && read_relation_at(0, 1069) &&
		  read_control_at(0, PS_CONTROL_IMAGE_BLOCK, 2000, &version) && version == 2000,
		  "mixed merge preserves historical relation and control pages");
	close_store();
	version = 0;
	check(ps_core_open(store) == 0 && read_relation_at(0, 1000) &&
		  read_relation_at(0, 1069) &&
		  read_control_at(0, PS_CONTROL_IMAGE_BLOCK, 2000, &version) && version == 2000,
		  "mixed merge preserves pages after restart");
	close_store();
	remove_tree(store);
}

static void
test_isolated_bounded_pruning(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-isolated-prune-XXXXXX";
	uint64_t before;
	uint32_t live_before = 0, live_after = 0, old_versions = 0;

	configure_core(1);
	segment_gc_enabled = 0;
	compact_layers = 1000;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		  write_relation(0, 0, 1000), "open isolated pruning fixture");
	run_maintenance(32);
	check(write_relation(0, 0, 2000), "write obsolete isolated version");
	for (uint32_t block = 1; block <= 65; block++)
		check(write_relation(0, block, 3000 + block), "write excluded isolated range");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000), "pin pruning horizon");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			live_before++;
	ps_unlock_map();
	before = ps_test_bounded_prune_published_count();
	compact_layers = 1;
	for (int i = 0; i < 16 && ps_test_bounded_prune_published_count() == before; i++)
		(void) ps_core_maintenance();
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
	{
		PsLayerDesc *d = &ps_layer_map.layers[i];
		PsImgIndexEnt *idx = NULL;
		uint32_t count = 0;

		if (d->kind != PS_LAYER_IMAGE || d->deleting)
			continue;
		live_after++;
		if (ps_image_layer_read_index(d, &idx, &count) == 0)
			for (uint32_t j = 0; j < count; j++)
				if (idx[j].key.klass == PS_KLASS_RELATION && idx[j].block == 0 && idx[j].lsn == 1000)
					old_versions++;
		free(idx);
	}
	ps_unlock_map();
	check(live_before > PS_IMAGE_MERGE_MAX_INPUTS && live_after >= 65 &&
		  live_after < live_before && old_versions == 0 &&
		  ps_test_bounded_prune_published_count() > before,
		  "isolated pruning removes obsolete history without rewriting other ranges");
	check(read_relation_asof(0, 5000, 2000) && read_relation_asof(65, 5000, 3065),
		  "pruned and excluded pages remain readable at the retained horizon");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_asof(0, 5000, 2000) &&
		  read_relation_asof(65, 5000, 3065), "isolated pruning survives restart");
	close_store();
	remove_tree(store);
}

static int
read_isolated_branch_page(uint32_t timeline, uint64_t lsn, uint64_t expected)
{
	PsKey key = {1, 1, 1, 0, PS_KLASS_RELATION};
	unsigned char page[8192];
	uint32_t hi = 0, lo = 0;
	int rc;

	ps_lifecycle_read_lock();
	ps_lock_shard_rd(ps_shard_of(&key));
	rc = read_resolve(timeline, &key, 0, lsn, 0, page, NULL);
	ps_unlock_shard(ps_shard_of(&key));
	ps_lifecycle_read_unlock();
	if (rc != 1)
		return 0;
	memcpy(&hi, page, sizeof(hi));
	memcpy(&lo, page + sizeof(hi), sizeof(lo));
	return (((uint64_t) hi << 32) | lo) == expected;
}

static void
test_bounded_control_group_branch_and_twins(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-group-branch-XXXXXX";
	uint64_t before, value = 0;
	PsStorage no_concurrent_reads = PsStoragePosix;
	const uint64_t branch_redo = 10000 + 15 * 2000;
	const uint64_t latest_redo = 10000 + 29 * 2000;
	int ok;

	configure_core(1);
	segment_gc_enabled = 0;
	compact_layers = 1000;
	ok = test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0;
	for (uint32_t i = 0; i < 30 && ok; i++)
	{
		uint64_t redo = 10000 + (uint64_t) i * 2000;

		ok = write_checkpoint(0, redo, redo + 1000);
		if (i == 15 && ok)
			ok = create_branch(1, 0, branch_redo);
	}
	ok = ok && reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
		PS_RETENTION_RESOURCE_WAL | PS_RETENTION_RESOURCE_WAL_INDEX, latest_redo + 2000);
	check(ok, "prepare many exact-redo checkpoints with a branch horizon");
	before = ps_test_bounded_prune_published_count();
	ps_test_set_legacy_record_limit(2);
	compact_layers = 1;
	no_concurrent_reads.concurrent_seg_read = 0;
	ps_storage = &no_concurrent_reads;
	for (int i = 0; i < 3; i++)
		(void) ps_core_maintenance();
	check(ps_test_bounded_prune_published_count() == before,
		  "provider without concurrent segment reads defers control pruning");
	ps_storage = &PsStoragePosix;
	for (int i = 0; i < 100 && ps_test_bounded_prune_published_count() == before; i++)
	{
		(void) ps_core_maintenance();
		usleep(100000); /* allow the normal legacy-budget retry window */
	}
	check(ps_test_bounded_prune_published_count() > before,
		  "bounded control-group compaction publishes with a branch");
	check(read_control_at(1, PS_CONTROL_IMAGE_BLOCK, UINT64_MAX, &value) && value == branch_redo &&
		  read_control_at(0, PS_CONTROL_IMAGE_BLOCK, latest_redo, &value) && value == latest_redo &&
		  read_control_at(0, PS_CONTROL_IMAGE_BLOCK, latest_redo + 1000, &value) &&
		  value == latest_redo + 1000,
		  "branch checkpoint and newest exact-redo twin remain readable");
	ps_test_set_legacy_record_limit(0);
	close_store();
	check(ps_core_open(store) == 0 &&
		  read_control_at(1, PS_CONTROL_IMAGE_BLOCK, UINT64_MAX, &value) && value == branch_redo &&
		  read_control_at(0, PS_CONTROL_IMAGE_BLOCK, latest_redo, &value) && value == latest_redo &&
		  read_control_at(0, PS_CONTROL_IMAGE_BLOCK, latest_redo + 1000, &value) &&
		  value == latest_redo + 1000,
		  "branch checkpoint and exact-redo twin survive restart");
	close_store();
	remove_tree(store);
}

static void
test_isolated_pruning_branch_view(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-isolated-prune-branch-XXXXXX";
	uint64_t before;
	uint32_t old_versions = 0, branch_versions = 0, live = 0;
	int ok;

	configure_core(1);
	segment_gc_enabled = 0;
	compact_layers = 1000;
	ok = test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		write_relation(0, 0, 1000);
	run_maintenance(32);
	ok = ok && write_relation(0, 0, 1200) && create_branch(1, 0, 1500) &&
		write_relation(0, 0, 2000) && write_relation(0, 0, 3000);
	for (uint32_t block = 1; block <= 65 && ok; block++)
		ok = write_relation(0, block, 3000 + block);
	ok = ok && reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
							 PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000);
	check(ok, "prepare isolated pruning with a branch view");
	before = ps_test_bounded_prune_published_count();
	compact_layers = 1;
	for (int i = 0; i < 16 && ps_test_bounded_prune_published_count() == before; i++)
		(void) ps_core_maintenance();
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
	{
		PsLayerDesc *d = &ps_layer_map.layers[i];
		PsImgIndexEnt *idx = NULL;
		uint32_t count = 0;

		if (d->deleting || d->kind != PS_LAYER_IMAGE)
			continue;
		live++;
		if (ps_image_layer_read_index(d, &idx, &count) == 0)
			for (uint32_t j = 0; j < count; j++)
				if (idx[j].key.klass == PS_KLASS_RELATION && idx[j].block == 0)
				{
					old_versions += idx[j].lsn == 1000;
					branch_versions += idx[j].lsn == 1200;
				}
		free(idx);
	}
	ps_unlock_map();
	check(ps_test_bounded_prune_published_count() > before && old_versions == 0 &&
		  branch_versions > 0 && live >= 65,
		  "isolated pruning removes old history and retains branch and excluded ranges");
	check(read_isolated_branch_page(1, UINT64_MAX, 1200) &&
		  read_relation_asof(0, 5000, 3000), "branch and parent views remain readable");
	close_store();
	check(ps_core_open(store) == 0 && read_isolated_branch_page(1, UINT64_MAX, 1200) &&
		  read_relation_asof(0, 5000, 3000), "branch and parent views survive restart");
	close_store();
	remove_tree(store);
}

static void
isolated_pruning_add_pin(void *arg)
{
	int *added = arg;

	ps_test_set_compaction_unlocked_hook(NULL, NULL);
	*added = reserve_pin(0, PS_RETENTION_OWNER_READER, 77, 1,
						 PS_RETENTION_RESOURCE_PAGE_HISTORY, 1500);
}

static void
test_isolated_pruning_concurrent_change(int retention_change)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-isolated-prune-conflict-XXXXXX";
	uint64_t before;
	int wrote = 0;

	configure_core(1);
	segment_gc_enabled = 0;
	compact_layers = 1000;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		  write_relation(0, 0, 1000), "open isolated pruning conflict fixture");
	run_maintenance(32);
	check(write_relation(0, 0, 2000), "write conflict fixture history");
	for (uint32_t block = 1; block <= 65; block++)
		check(write_relation(0, block, 3000 + block), "write conflict fixture excluded range");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000), "pin conflict fixture horizon");
	before = ps_test_bounded_prune_published_count();
	compact_layers = 1;
	ps_test_set_compaction_unlocked_hook(retention_change ? isolated_pruning_add_pin :
		isolated_compaction_write, &wrote);
	(void) ps_core_maintenance();
	ps_test_set_compaction_unlocked_hook(NULL, NULL);
	check(wrote && ps_test_bounded_prune_published_count() == before &&
		  read_relation_asof(0, 5000, retention_change ? 2000 : 3000) &&
		  (!retention_change || read_relation_asof(0, 1500, 1000)) &&
		  read_relation_asof(65, 5000, 3065),
		  "concurrent write or retention change invalidates partial pruning before publication");
	close_store();
	check(ps_core_open(store) == 0 &&
		  read_relation_asof(0, 5000, retention_change ? 2000 : 3000) &&
		  (!retention_change || read_relation_asof(0, 1500, 1000)) &&
		  read_relation_asof(65, 5000, 3065), "pruning conflict survives restart");
	close_store();
	remove_tree(store);
}

static void
test_isolated_pruning_crash(const char *fault)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-isolated-prune-crash-XXXXXX";
	char control[TEST_TEMP_PATH_MAX] = "pagestore-isolated-prune-fault-XXXXXX";
	char arm[512];
	FILE *file;
	int status = 0, ok;
	pid_t child;

	configure_core(1);
	segment_gc_enabled = 0;
	compact_layers = 1000;
	if (!test_mkdtemp(store, sizeof(store)) || !test_mkdtemp(control, sizeof(control)) ||
		snprintf(arm, sizeof(arm), "%s/arm", control) >= (int) sizeof(arm) ||
		(file = fopen(arm, "w")) == NULL)
	{
		check(0, "prepare isolated pruning crash fixture");
		return;
	}
	fclose(file);
	ok = ps_core_open(store) == 0 && write_relation(0, 0, 1000);
	run_maintenance(32);
	ok = ok && write_relation(0, 0, 2000);
	for (uint32_t block = 1; block <= 65 && ok; block++)
		ok = write_relation(0, block, 3000 + block);
	ok = ok && reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
							 PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000);
	close_store();
	child = fork();
	if (child == 0)
	{
		if (!ok || setenv("PAGESTORE_TEST_FAULT_NAME", fault, 1) != 0 ||
			setenv("PAGESTORE_TEST_FAULT_ACTION", "crash", 1) != 0 ||
			setenv("PAGESTORE_TEST_FAULT_HIT", "1", 1) != 0 ||
			setenv("PAGESTORE_TEST_FAULT_DIR", control, 1) != 0 ||
			ps_fault_init(store) != 0 || ps_core_open(store) != 0)
			_exit(91);
		compact_layers = 1;
		run_maintenance(64);
		_exit(92);
	}
	check(child > 0 && waitpid(child, &status, 0) == child && WIFEXITED(status) &&
		  WEXITSTATUS(status) == PS_FAULT_CRASH_EXIT, "isolated pruning reaches crash point");
	check(ps_core_open(store) == 0 && read_relation_asof(0, 5000, 2000) &&
		  read_relation_asof(65, 5000, 3065), "isolated pruning crash preserves both ranges");
	close_store();
	remove_tree(store);
	remove_tree(control);
}

static int
read_fixture_page(const PsImgRec *rec, void *out, void *arg)
{
	(void) arg;
	memcpy(out, rec->page, 8192);
	return 0;
}

static void
test_bounded_shared_payload_capacity_fallback(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-bounded-capacity-XXXXXX";
	PsKey key = {1, 1, 1, 0, PS_KLASS_RELATION};
	PsImgRec *recs = calloc(1100, sizeof(*recs));
	PsLayerDesc first, second;
	unsigned char page[8192] = {0};
	uint64_t before;
	uint32_t live = 0, nentries = 0;
	int ok = recs != NULL;

	configure_core(1);
	compact_layers = 1;
	check(ok && test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open shared-payload capacity store");
	if (!ok)
		return;
	for (uint32_t i = 0; i < 1100; i++)
	{
		recs[i].key = key;
		recs[i].lsn = 100;
		recs[i].admission_seq = i + 1;
		recs[i].page = page;
	}
	ok = ps_image_layer_write_compaction_stream(1, 0, recs, 1100, 8192,
			read_fixture_page, NULL, &first) == 0;
	recs[0].block = 1;
	recs[0].admission_seq = 1101;
	ok = ok && ps_image_layer_write_compaction_stream(2, 0, recs, 1, 8192,
			read_fixture_page, NULL, &second) == 0;
	ps_lock_map_wr();
	ok = ok && ps_manifest_add_layer(&first) == 0 && ps_manifest_add_layer(&second) == 0;
	ps_unlock_map();
	check(ok && first.locations[0].size < 2 * 1024 * 1024,
		  "seed more than one batch of logical versions in small shared-payload inputs");
	close_store();
	check(ok && ps_core_open(store) == 0, "recover shared-payload capacity store");
	before = ps_test_bounded_compaction_count();
	run_maintenance(64);
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
		{
			PsImgIndexEnt *index = NULL;
			uint32_t n = 0;

			live++;
			if (ps_image_layer_read_index(&ps_layer_map.layers[i], &index, &n) == 0)
				nentries += n;
			free(index);
		}
	ps_unlock_map();
	check(ps_test_bounded_compaction_count() > before && live == 1 && nentries == 1101,
		  "capacity exhaustion falls back and preserves all logical versions");
	close_store();
	free(recs);
	remove_tree(store);
}

typedef struct MultiOutputConflict
{
	int mode;
	int called;
	int wrote;
} MultiOutputConflict;

static void
multi_output_conflict(void *arg)
{
	MultiOutputConflict *probe = arg;

	probe->called++;
	ps_test_set_prune_batch_hook(NULL, NULL);
	if (probe->mode == 2)
		_exit(86);
	probe->wrote = write_relation(0, 1090, 4000);
}

static void
test_bounded_prune_multiple_outputs(int mode)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-bounded-prune-multi-XXXXXX";
	uint64_t before;
	uint32_t live = 0, entries = 0;
	int ok = 1;
	MultiOutputConflict probe = {.mode = mode};

	configure_core(0);
	segment_gc_enabled = 0;
	compact_layers = 100;
	if (test_mkdtemp(store, sizeof(store)) == NULL || ps_core_open(store) != 0)
	{
		check(0, "open multi-output pruning fixture");
		return;
	}
	ok = write_relation(0, 0, 1000) && write_relation(0, 0, 2000);
	for (uint32_t i = 1; i <= 1087 && ok; i++)
		ok = write_relation(0, i, 3000);
	check(ok && reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
						 PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000),
		  "write multi-output inputs and set retention floor");
	before = ps_test_bounded_prune_published_count();
	compact_layers = 1;
	if (mode == 2)
	{
		pid_t child;
		int status = 0;

		close_store();
		child = fork();
		if (child == 0)
		{
			if (ps_core_open(store) != 0)
				_exit(87);
			ps_test_set_prune_batch_hook(multi_output_conflict, &probe);
			run_maintenance(64);
			_exit(88);
		}
		check(child > 0 && waitpid(child, &status, 0) == child &&
			  WIFEXITED(status) && WEXITSTATUS(status) == 86,
			  "crash occurs after the first bounded output is published");
		check(ps_core_open(store) == 0 && read_relation_asof(0, 5000, 2000) &&
			  read_relation_asof(1086, 5000, 3000),
			  "partial output publication survives a crash");
	}
	else
	{
		if (mode == 1)
			ps_test_set_prune_batch_hook(multi_output_conflict, &probe);
		for (int i = 0; i < 64 && ps_test_bounded_prune_published_count() == before &&
			 !probe.called; i++)
			(void) ps_core_maintenance();
		ps_test_set_prune_batch_hook(NULL, NULL);
		if (mode == 1)
			check(probe.called && probe.wrote &&
				  ps_test_bounded_prune_published_count() == before &&
				  ps_test_page_prune_due(0, 0) && read_relation_asof(1090, 5000, 4000),
				  "concurrent writer stops partial publication and leaves pruning due");
	}
	if (mode != 0)
	{
		uint32_t before_retry = 0;

		ps_lock_map_rd();
		for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
			if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
				!ps_layer_map.layers[i].deleting)
				before_retry++;
		ps_unlock_map();
		check(before_retry >= (mode == 1 ? 17U : 18U),
			  "partial publication leaves every source layer live before retry");
		run_maintenance(64);
	}
	compact_layers = 100;
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
		{
			PsImgIndexEnt *index = NULL;
			uint32_t n = 0;

			live++;
			if (ps_image_layer_read_index(&ps_layer_map.layers[i], &index, &n) == 0)
				entries += n;
			free(index);
		}
	ps_unlock_map();
	if (mode == 0)
		check(ps_test_bounded_prune_published_count() > before && live == 2 && entries == 1087,
			  "bounded pruning publishes multiple outputs and drops the obsolete identity");
	check(read_relation_asof(0, 5000, 2000) && read_relation_asof(1086, 5000, 3000) &&
		  (mode != 1 || read_relation_asof(1090, 5000, 4000)),
		  "multi-output pruning preserves pages across batch boundary");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_asof(0, 5000, 2000) &&
		  read_relation_asof(1086, 5000, 3000) &&
		  (mode != 1 || read_relation_asof(1090, 5000, 4000)),
		  "multi-output pruning survives restart");
	close_store();
	remove_tree(store);
}

typedef struct PruneIndexProbe
{
	int mode, called, wrote;
} PruneIndexProbe;

static void
prune_index_conflict(void *arg)
{
	PruneIndexProbe *probe = arg;

	probe->called++;
	ps_test_set_prune_index_hook(NULL, NULL);
	if (probe->mode == 2)
		_exit(86);
	if (probe->mode == 1)
		probe->wrote = write_relation(0, 1200, 4000);
}

static void
test_bounded_prune_index_batches(int mode)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-prune-index-batches-XXXXXX";
	PruneIndexProbe probe = {.mode = mode};
	uint64_t before;
	uint32_t live = 0;
	int ok = 1;

	configure_core(0);
	segment_gc_enabled = 0;
	compact_layers = 100;
	if (test_mkdtemp(store, sizeof(store)) == NULL || ps_core_open(store) != 0)
	{
		check(0, "open batched index pruning store");
		return;
	}
	for (uint32_t i = 0; i < 1152 && ok; i++)
		ok = write_relation(0, i, 1000) && write_relation(0, i, 2000);
	check(ok && reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
						 PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000),
		  "prepare more than 1024 obsolete page identities");
	before = ps_test_bounded_prune_published_count();
	compact_layers = 1;
	if (mode == 2)
	{
		pid_t child;
		int status = 0;

		close_store();
		child = fork();
		if (child == 0)
		{
			if (ps_core_open(store) != 0)
				_exit(87);
			ps_test_set_prune_index_hook(prune_index_conflict, &probe);
			run_maintenance(64);
			_exit(88);
		}
		check(child > 0 && waitpid(child, &status, 0) == child &&
			  WIFEXITED(status) && WEXITSTATUS(status) == 86,
			  "crash after the first bounded page-index update");
		check(ps_core_open(store) == 0 && read_relation_asof(0, 5000, 2000) &&
			  read_relation_asof(1151, 5000, 2000),
			  "partial page-index update recovers after crash");
	}
	else
	{
		ps_test_set_prune_index_hook(prune_index_conflict, &probe);
		for (int i = 0; i < 64 && !probe.called; i++)
			(void) ps_core_maintenance();
		ps_test_set_prune_index_hook(NULL, NULL);
		check(probe.called && ps_test_bounded_prune_published_count() > before &&
			  (mode != 1 || (probe.wrote && ps_test_page_prune_due(0, 0))),
			  "bounded pruning splits index updates and fences concurrent writes");
	}
	if (mode != 0)
	{
		ps_lock_map_rd();
		for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
			if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
				live++;
		ps_unlock_map();
		check(live >= 38, "partial index update retains all source layers");
	}
	run_maintenance(64);
	compact_layers = 100;
	if (mode == 0)
	{
		uint32_t obsolete = 0;

		ps_lock_map_rd();
		for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
			if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE && !ps_layer_map.layers[i].deleting)
			{
				PsImgIndexEnt *index = NULL;
				uint32_t count = 0;

				if (ps_image_layer_read_index(&ps_layer_map.layers[i], &index, &count) == 0)
					for (uint32_t j = 0; j < count; j++)
						if (index[j].key.klass == PS_KLASS_RELATION && index[j].lsn == 1000)
							obsolete++;
				free(index);
			}
		ps_unlock_map();
		check(obsolete == 0, "all 1152 obsolete identities are absent from live layers");
	}
	check(read_relation_asof(0, 5000, 2000) && read_relation_asof(1151, 5000, 2000) &&
		  (mode != 1 || read_relation_asof(1200, 5000, 4000)),
		  "index pruning and retries preserve retained pages");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_asof(0, 5000, 2000) &&
		  read_relation_asof(1151, 5000, 2000) &&
		  (mode != 1 || read_relation_asof(1200, 5000, 4000)),
		  "index pruning survives a subsequent restart");
	close_store();
	remove_tree(store);
}

typedef struct HotPagePruneProbe
{
	int mode, called, midpoint_ok, wrote;
} HotPagePruneProbe;

static void
hot_page_prune_hook(void *arg)
{
	HotPagePruneProbe *probe = arg;
	PsKey key = {1, 1, 1, 0, PS_KLASS_RELATION};

	probe->called++;
	probe->midpoint_ok = ps_test_page_version_count(0, &key, 0) == 128 &&
		read_relation_asof(0, 5000, 1255);
	ps_test_set_prune_index_hook(NULL, NULL);
	if (probe->mode == 2)
		_exit(probe->midpoint_ok ? 86 : 87);
	if (probe->mode == 1)
		probe->wrote = write_relation(0, 0, 2000);
}

static void
test_hot_page_prune_batches(int mode)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-prune-hot-page-XXXXXX";
	PsKey key = {1, 1, 1, 0, PS_KLASS_RELATION};
	HotPagePruneProbe probe = {.mode = mode};
	uint64_t before;
	int ok = 1;

	configure_core(0);
	segment_gc_enabled = 0;
	compact_layers = 100;
	if (test_mkdtemp(store, sizeof(store)) == NULL || ps_core_open(store) != 0)
	{
		check(0, "open hot-page pruning store");
		return;
	}
	for (uint32_t i = 0; i < 256 && ok; i++)
		ok = write_relation(0, 0, 1000 + i);
	check(ok && ps_test_page_version_count(0, &key, 0) == 256 &&
		  reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000),
		  "prepare one page with 256 durable versions");
	before = ps_test_bounded_prune_published_count();
	compact_layers = 1;
	if (mode == 2)
	{
		pid_t child;
		int status = 0;

		close_store();
		child = fork();
		if (child == 0)
		{
			if (ps_core_open(store) != 0)
				_exit(88);
			ps_test_set_prune_index_hook(hot_page_prune_hook, &probe);
			run_maintenance(64);
			_exit(89);
		}
		check(child > 0 && waitpid(child, &status, 0) == child &&
			  WIFEXITED(status) && WEXITSTATUS(status) == 86,
			  "crash after the first hot-page index batch remains readable");
		check(ps_core_open(store) == 0 && read_relation_asof(0, 5000, 1255),
			  "hot-page pruning recovers after the partial index update");
	}
	else
	{
		ps_test_set_prune_index_hook(hot_page_prune_hook, &probe);
		for (int i = 0; i < 64 && !probe.called; i++)
			(void) ps_core_maintenance();
		ps_test_set_prune_index_hook(NULL, NULL);
		check(probe.called && probe.midpoint_ok &&
			  ps_test_bounded_prune_published_count() > before &&
			  (mode != 1 || (probe.wrote && ps_test_page_prune_due(0, 0))),
			  "hot-page versions remain readable between index batches");
	}
	run_maintenance(64);
	compact_layers = 100;
	check(read_relation_asof(0, 5000, mode == 1 ? 2000 : 1255),
		  "hot-page pruning and retry preserve the newest version");
	if (mode == 0)
		check(ps_test_page_version_count(0, &key, 0) == 1,
			  "all obsolete hot-page versions are removed");
	close_store();
	check(ps_core_open(store) == 0 &&
		  read_relation_asof(0, 5000, mode == 1 ? 2000 : 1255),
		  "hot-page pruning preserves the newest version across restart");
	close_store();
	remove_tree(store);
}

typedef struct LongChainProbe
{
	int mode, called, midpoint_ok, wrote, reclaimed, worker_started;
	uint32_t block;
	pthread_t worker;
} LongChainProbe;

static void *
long_chain_gc_worker(void *arg)
{
	(void) arg;
	(void) ps_core_maintenance();
	return NULL;
}

static void
long_chain_snapshot_hook(void *arg)
{
	LongChainProbe *probe = arg;
	PsKey key = {1, 1, 1, 0, PS_KLASS_RELATION};

	probe->called++;
	probe->midpoint_ok = ps_test_page_version_count(0, &key, probe->block) ==
		(probe->mode == 5 ? 1537U : 2048U) &&
		read_relation_asof(probe->block, 5000, 1511) &&
		read_relation_asof(probe->block, 10000, 7535);
	ps_test_set_prune_snapshot_hook(NULL, NULL);
	ps_test_set_prune_snapshot_swap_hook(NULL, NULL);
	if (probe->mode == 2)
		_exit(probe->midpoint_ok ? 86 : 87);
	if (probe->mode == 1 || probe->mode == 5)
		probe->wrote = write_relation(0, probe->block, 9000);
	if (probe->mode == 3)
	{
		segment_gc_enabled = 1;
		probe->worker_started = pthread_create(&probe->worker, NULL, long_chain_gc_worker, NULL) == 0;
		/* Wait for the actual unlink; this is a test watchdog, not a
		 * production lock or reclamation deadline. */
		for (int i = 0; probe->worker_started && i < 30000 &&
			 ps_storage->seg_size(0, 0) >= 0; i++)
			usleep(1000);
		probe->reclaimed = ps_storage->seg_size(0, 0) < 0;
	}
}

static int
long_chain_finish_setup(const char *store, uint32_t block)
{
	PsKey key = {1, 1, 1, 0, PS_KLASS_RELATION};
	int ok = ps_core_open(store) == 0;

	for (uint32_t i = 0; i < 1536 && ok; i++)
		ok = write_relation(0, block, 6000 + i);
	return ok && ps_test_page_version_count(0, &key, block) == 2048 &&
		reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000);
}

static void
test_long_chain_prune_snapshot(int mode)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-prune-long-chain-XXXXXX";
	PsKey key = {1, 1, 1, 0, PS_KLASS_RELATION};
	LongChainProbe probe = {.mode = mode, .block = mode == 4 ? 1 : 0};
	uint32_t block = probe.block;
	uint64_t before;
	int ok = 1;

	configure_core(0);
	if (mode == 3)
		flush_pages = 512;
	segment_size = (mode == 3 ? 4 : 32) * 1024 * 1024;
	segment_gc_enabled = 0;
	compact_layers = 100;
	if (test_mkdtemp(store, sizeof(store)) == NULL || ps_core_open(store) != 0)
	{
		check(0, "open long-page-chain pruning store");
		return;
	}
	if (mode == 4)
		ok = write_relation(0, 0, 1000) && write_relation(0, 0, 2000);
	for (uint32_t i = 0; i < 512 && ok; i++)
		ok = write_relation(0, block, 1000 + i);
	if (mode == 3)
	{
		ok = ok && ps_test_resize_empty_memtable(0, 100000) == 0;
		for (uint32_t i = 0; i < 1536 && ok; i++)
			ok = write_relation(0, 0, 6000 + i);
		ok = ok && reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
							 PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000);
	}
	else
		close_store();
	flush_pages = 100000;
	compact_layers = 1;
	if (mode == 2)
	{
		pid_t child = fork();
		int status = 0;

		if (child == 0)
		{
			if (!ok || !long_chain_finish_setup(store, block))
				_exit(88);
			ps_test_set_prune_snapshot_hook(long_chain_snapshot_hook, &probe);
			run_maintenance(64);
			_exit(89);
		}
		check(child > 0 && waitpid(child, &status, 0) == child &&
			  WIFEXITED(status) && WEXITSTATUS(status) == 86,
			  "crash while copying a long chain after publication");
		check(ps_core_open(store) == 0 && read_relation_asof(block, 5000, 1511) &&
			  read_relation_asof(block, 10000, 7535),
			  "long-chain snapshot crash recovers both retained views");
	}
	else
	{
		check(ok && (mode == 3 || long_chain_finish_setup(store, block)),
			  "prepare a long page chain with a prunable durable prefix");
		before = ps_test_bounded_prune_published_count();
		if (mode == 5)
			ps_test_set_prune_snapshot_swap_hook(long_chain_snapshot_hook, &probe);
		else
			ps_test_set_prune_snapshot_hook(long_chain_snapshot_hook, &probe);
		for (int i = 0; i < 64 && !probe.called; i++)
			(void) ps_core_maintenance();
		ps_test_set_prune_snapshot_hook(NULL, NULL);
		ps_test_set_prune_snapshot_swap_hook(NULL, NULL);
		if (probe.worker_started)
			(void) pthread_join(probe.worker, NULL);
		segment_gc_enabled = 0;
		check(probe.called && probe.midpoint_ok &&
			  ps_test_bounded_prune_published_count() > before &&
			  (mode != 1 || (probe.wrote && ps_test_page_prune_due(0, 0) &&
						 ps_test_page_version_count(0, &key, block) == 2049)) &&
			  (mode != 5 || (probe.wrote && ps_test_page_prune_due(0, 0) &&
						 ps_test_page_version_count(0, &key, block) == 1538)) &&
			  (mode != 3 || (probe.reclaimed && ps_test_page_prune_due(0, 0) &&
						 ps_test_page_version_count(0, &key, block) == 2048)),
			  "long chain is copied in chunks and rejects a concurrent mutation");
		if (mode == 0 || mode == 4)
			check(ps_test_page_version_count(0, &key, block) == 1537,
				  "snapshot replacement removes the complete obsolete prefix");
		if (mode == 1 || mode == 3 || mode == 5)
		{
			uint32_t live = 0;

			ps_lock_map_rd();
			for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
				if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
					!ps_layer_map.layers[i].deleting && ps_layer_map.layers[i].timeline == 0)
					live++;
			ps_unlock_map();
			check(live >= (uint32_t) (mode == 3 ? 1 : 8),
				  "snapshot conflict retains every source layer before retry");
		}
	}
	run_maintenance(64);
	compact_layers = 100;
	check(read_relation_asof(block, 5000, 1511) &&
		  read_relation_asof(block, 10000, (mode == 1 || mode == 5) ? 9000 : 7535) &&
		  (mode != 4 || read_relation_asof(0, 5000, 2000)),
		  "long-chain snapshot and retry preserve old and newest views");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_asof(block, 5000, 1511) &&
		  read_relation_asof(block, 10000, (mode == 1 || mode == 5) ? 9000 : 7535),
		  "long-chain snapshot survives a later restart");
	close_store();
	remove_tree(store);
}

static void
isolated_long_chain_hook(void *arg)
{
	int *called = arg;

	(*called)++;
	ps_test_set_prune_snapshot_hook(NULL, NULL);
}

static void
test_isolated_pruning_long_chain(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-isolated-prune-chain-XXXXXX";
	PsKey key = {1, 1, 1, 0, PS_KLASS_RELATION};
	unsigned char page[8192];
	uint64_t before;
	int ok = 1, called = 0, excluded_readable = 0;

	configure_core(0);
	segment_gc_enabled = 0;
	compact_layers = 1000;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open isolated long-chain pruning fixture");
	for (uint32_t i = 0; i < 512 && ok; i++)
		ok = write_relation(0, 0, 1000 + i);
	ok = ok && ps_test_resize_empty_memtable(0, 100000) == 0;
	flush_pages = 100000;
	for (uint32_t i = 0; i < 1536 && ok; i++)
		ok = write_relation(0, 0, 6000 + i);
	/* Establish normal fork-growth metadata for the furthest test block. */
	ok = ok && write_relation(0, 65, 4065);
	/* Install independent on-disk ranges without flushing the long-chain
	 * memtable. They exercise subset selection, not page-index admission. */
	for (uint32_t block = 1; block <= 65 && ok; block++)
	{
		uint32_t lsn = 4000 + block;
		PsImgRec rec = {.key = key, .block = block, .lsn = lsn, .page = page};
		PsLayerDesc desc;

		memset(page, 0x5A, sizeof(page));
		memset(page, 0, sizeof(uint32_t));
		memcpy(page + sizeof(uint32_t), &lsn, sizeof(lsn));
		ok = ps_image_layer_write(100000 + block, 0, &rec, 1, page_size, &desc) == 0;
		if (ok)
		{
			ps_lock_map_wr();
			ok = ps_manifest_add_new_layer(&desc) == 0;
			ps_unlock_map();
		}
	}
	ok = ok && reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
							 PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000);
	check(ok && ps_test_page_version_count(0, &key, 0) == 2048,
		  "prepare isolated long-chain and excluded ranges");
	before = ps_test_bounded_prune_published_count();
	compact_layers = 1;
	ps_test_set_prune_snapshot_hook(isolated_long_chain_hook, &called);
	for (int i = 0; i < 64 && !called; i++)
		(void) ps_core_maintenance();
	ps_test_set_prune_snapshot_hook(NULL, NULL);
	check(called && ps_test_bounded_prune_published_count() > before &&
		  ps_test_page_version_count(0, &key, 0) == 1537 &&
		  read_relation_asof(0, 5000, 1511) && read_relation_asof(0, 10000, 7535),
		  "isolated pruning snapshots a long chain and preserves other ranges");
	close_store();
	check(ps_core_open(store) == 0, "reopen isolated long-chain store");
	check(read_relation_asof(0, 5000, 1511), "isolated long-chain old view survives restart");
	check(read_relation_asof(0, 10000, 7535), "isolated long-chain new view survives restart");
	check(read_relation_asof(65, 5000, 4065), "excluded page view survives long-chain restart");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].layer_id == 100065 && !ps_layer_map.layers[i].deleting)
		{
			uint32_t observed_lsn = 0;

			excluded_readable = ps_image_layer_lookup_exact(&ps_layer_map.layers[i], &key,
				65, 4065, 0, page, page_size, NULL, NULL) == 1;
			memcpy(&observed_lsn, page + sizeof(uint32_t), sizeof(observed_lsn));
			excluded_readable &= observed_lsn == 4065;
			break;
		}
	ps_unlock_map();
	check(excluded_readable, "excluded layer survives long-chain restart");
	close_store();
	remove_tree(store);
}

typedef struct PruneChurnProbe
{
	int called, wrote, pin_output, mutate_source;
	uint64_t pinned_layer, changed_source;
} PruneChurnProbe;

static void
prune_churn_hook(void *arg)
{
	PruneChurnProbe *probe = arg;

	probe->called++;
	ps_test_set_prune_snapshot_hook(NULL, NULL);
	if (probe->pin_output)
	{
		PsLayerDesc *latest = NULL;

		ps_lock_map_wr();
		for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
			if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
				!ps_layer_map.layers[i].deleting &&
				(!latest || ps_layer_map.layers[i].layer_id > latest->layer_id))
				latest = &ps_layer_map.layers[i];
		if (latest != NULL)
		{
			probe->pinned_layer = latest->layer_id;
			__atomic_add_fetch(&latest->cache_readers, 1, __ATOMIC_ACQ_REL);
		}
		ps_unlock_map();
	}
	if (probe->mutate_source)
	{
		PsLayerDesc *earliest = NULL;

		ps_lock_map_wr();
		for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
			if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
				!ps_layer_map.layers[i].deleting &&
				(!earliest || ps_layer_map.layers[i].layer_id < earliest->layer_id))
				earliest = &ps_layer_map.layers[i];
		if (earliest != NULL)
		{
			probe->changed_source = earliest->layer_id;
			earliest->remote_durable = true;
		}
		ps_unlock_map();
	}
	probe->wrote = write_relation(0, 1, 9000 + probe->called);
}

static uint32_t
count_live_image_layers(void)
{
	uint32_t live = 0;

	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
			!ps_layer_map.layers[i].deleting && ps_layer_map.layers[i].timeline == 0)
			live++;
	ps_unlock_map();
	return live;
}

static uint32_t
count_deleting_image_layers(void)
{
	uint32_t deleting = 0;

	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
			ps_layer_map.layers[i].deleting && ps_layer_map.layers[i].timeline == 0)
			deleting++;
	ps_unlock_map();
	return deleting;
}

static void
test_prune_snapshot_conflict_churn(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-prune-conflict-churn-XXXXXX";
	PruneChurnProbe probe = {0};
	uint32_t initial, maximum = 0, maximum_deleting = 0;
	int ok = 1;

	configure_core(0);
	segment_size = 32 * 1024 * 1024;
	segment_gc_enabled = 0;
	compact_layers = 100;
	if (test_mkdtemp(store, sizeof(store)) == NULL || ps_core_open(store) != 0)
	{
		check(0, "open pruning-conflict churn store");
		return;
	}
	for (uint32_t i = 0; i < 512 && ok; i++)
		ok = write_relation(0, 0, 1000 + i);
	close_store();
	flush_pages = 100000;
	check(ok && long_chain_finish_setup(store, 0),
		  "prepare prunable long chain for repeated conflicts");
	initial = count_live_image_layers();
	compact_layers = 1;
	for (int attempt = 0; attempt < 5; attempt++)
	{
		int old_called = probe.called;
		uint32_t live;

		ps_test_set_prune_snapshot_hook(prune_churn_hook, &probe);
		for (int i = 0; i < 128 && probe.called == old_called; i++)
			(void) ps_core_maintenance();
		ps_test_set_prune_snapshot_hook(NULL, NULL);
		check(probe.called == old_called + 1 && probe.wrote &&
			  ps_test_page_prune_due(0, 0),
			  "foreground mutation interrupts each published pruning attempt");
		live = count_live_image_layers();
		if (live > maximum)
			maximum = live;
		live = count_deleting_image_layers();
		if (live > maximum_deleting)
			maximum_deleting = live;
	}
	if (maximum > initial)
		fprintf(stderr, "pruning churn live layers: initial=%u maximum=%u\n", initial, maximum);
	check(maximum <= initial,
		  "repeated failed pruning does not accumulate live output layers");
	check(maximum_deleting <= 1,
		  "normal GC drains abandoned outputs before the next conflict");
	run_maintenance(64);
	compact_layers = 100;
	check(read_relation_asof(0, 5000, 1511) && read_relation_asof(0, 10000, 7535) &&
		  read_relation_asof(1, 10000, 9005),
		  "churn cleanup and retry preserve old and foreground versions");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_asof(0, 5000, 1511) &&
		  read_relation_asof(1, 10000, 9005),
		  "churn cleanup remains readable after restart");
	close_store();
	remove_tree(store);
}

static void
prune_abandon_crash(void *arg)
{
	(void) arg;
	_exit(86);
}

static void
test_prune_abandon_conflict(int mode)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-prune-abandon-XXXXXX";
	PruneChurnProbe probe = {.pin_output = mode == 0, .mutate_source = mode == 2};
	uint32_t initial;
	int ok = 1;

	configure_core(0);
	segment_size = 32 * 1024 * 1024;
	segment_gc_enabled = 0;
	compact_layers = 100;
	if (test_mkdtemp(store, sizeof(store)) == NULL || ps_core_open(store) != 0)
	{
		check(0, "open pruning abandonment boundary store");
		return;
	}
	for (uint32_t i = 0; i < 512 && ok; i++)
		ok = write_relation(0, 0, 1000 + i);
	initial = count_live_image_layers();
	close_store();
	flush_pages = 100000;
	compact_layers = 1;
	if (mode == 1)
	{
		pid_t child = fork();
		int status = 0;

		if (child == 0)
		{
			if (!ok || !long_chain_finish_setup(store, 0))
				_exit(88);
			ps_test_set_prune_snapshot_hook(prune_churn_hook, &probe);
			ps_test_set_prune_abandon_hook(prune_abandon_crash, NULL);
			run_maintenance(64);
			_exit(89);
		}
		check(child > 0 && waitpid(child, &status, 0) == child &&
			  WIFEXITED(status) && WEXITSTATUS(status) == 86,
			  "process exits after the abandoned-output tombstone");
		check(ps_core_open(store) == 0 && count_live_image_layers() <= initial + 1 &&
			  read_relation_asof(0, 5000, 1511) && read_relation_asof(0, 10000, 7535) &&
			  read_relation_asof(1, 10000, 9001),
			  "abandoned-output tombstone recovers sources and foreground data");
	}
	else
	{
		check(ok && long_chain_finish_setup(store, 0),
			  "prepare a pinned replacement during a pruning conflict");
		ps_test_set_prune_snapshot_hook(prune_churn_hook, &probe);
		for (int i = 0; i < 128 && !probe.called; i++)
			(void) ps_core_maintenance();
		ps_test_set_prune_snapshot_hook(NULL, NULL);
		check(probe.called && probe.wrote &&
			  (mode == 0 ? probe.pinned_layer != 0 : probe.changed_source != 0) &&
			  count_live_image_layers() == initial + 1 && ps_test_page_prune_due(0, 0),
			  "a pinned output or changed source prevents abandonment");
		ps_lock_map_wr();
		for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		{
			if (ps_layer_map.layers[i].layer_id == probe.pinned_layer)
				__atomic_sub_fetch(&ps_layer_map.layers[i].cache_readers, 1, __ATOMIC_ACQ_REL);
			if (ps_layer_map.layers[i].layer_id == probe.changed_source)
				ps_layer_map.layers[i].remote_durable = false;
		}
		ps_unlock_map();
	}
	run_maintenance(64);
	compact_layers = 100;
	check(read_relation_asof(0, 5000, 1511) && read_relation_asof(0, 10000, 7535) &&
		  read_relation_asof(1, 10000, 9001),
		  "abandonment boundary preserves required pages after retry");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_asof(0, 5000, 1511) &&
		  read_relation_asof(0, 10000, 7535) && read_relation_asof(1, 10000, 9001),
		  "abandonment boundary preserves pages after another restart");
	close_store();
	remove_tree(store);
}

static void
test_prune_abandon_provider_gate(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-prune-provider-XXXXXX";
	char objects[TEST_TEMP_PATH_MAX] = "pagestore-prune-objects-XXXXXX";
	const char *old_env = getenv("PAGESTORE_OBJECT_DIR");
	char *saved = old_env != NULL ? strdup(old_env) : NULL;
	PsLayerStore unknown;

	configure_core(1);
	if ((old_env != NULL && saved == NULL) || test_mkdtemp(store, sizeof(store)) == NULL ||
		test_mkdtemp(objects, sizeof(objects)) == NULL || setenv("PAGESTORE_OBJECT_DIR", objects, 1) != 0 ||
		ps_core_open(store) != 0)
	{
		check(0, "open pruning provider-gate fixture");
		if (saved != NULL)
			setenv("PAGESTORE_OBJECT_DIR", saved, 1);
		else if (old_env == NULL)
			unsetenv("PAGESTORE_OBJECT_DIR");
		free(saved);
		if (strstr(store, "XXXXXX") == NULL)
			remove_tree(store);
		if (strstr(objects, "XXXXXX") == NULL)
			remove_tree(objects);
		return;
	}
	check(!ps_test_prune_abandon_local_only(),
		  "configured object tier disables output abandonment");
	close_store();
	check(!ps_test_prune_abandon_local_only(),
		  "closed local provider cannot establish the cleanup gate");
	unsetenv("PAGESTORE_OBJECT_DIR");
	check(ps_core_open(store) == 0 && ps_test_prune_abandon_local_only(),
		  "local-only provider permits guarded output abandonment");
	check(setenv("PAGESTORE_OBJECT_DIR", objects, 1) == 0 &&
		  ps_test_prune_abandon_local_only(),
		  "gate reflects the open provider rather than a later environment change");
	unknown = *ps_layer_store;
	ps_layer_store = &unknown;
	check(!ps_test_prune_abandon_local_only(),
		  "unknown layer providers fail closed");
	ps_layer_store = &PsLayerStoreLocal;
	close_store();
	if (saved != NULL)
	{
		setenv("PAGESTORE_OBJECT_DIR", saved, 1);
		free(saved);
	}
	else
		unsetenv("PAGESTORE_OBJECT_DIR");
	remove_tree(store);
	remove_tree(objects);
}

typedef struct PartialOutputChurnProbe
{
	int called, wrote;
} PartialOutputChurnProbe;

static void
partial_output_churn_hook(void *arg)
{
	PartialOutputChurnProbe *probe = arg;

	probe->called++;
	ps_test_set_prune_batch_hook(NULL, NULL);
	probe->wrote = write_relation(0, 1090, 4000 + probe->called);
}

static void
test_partial_output_conflict_churn(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-prune-partial-churn-XXXXXX";
	PartialOutputChurnProbe probe = {0};
	uint32_t initial, maximum = 0, maximum_deleting = 0;
	int ok = 1;

	configure_core(0);
	segment_gc_enabled = 0;
	compact_layers = 100;
	if (test_mkdtemp(store, sizeof(store)) == NULL || ps_core_open(store) != 0)
	{
		check(0, "open partial-output conflict churn store");
		return;
	}
	ok = write_relation(0, 0, 1000) && write_relation(0, 0, 2000);
	for (uint32_t i = 1; i <= 1087 && ok; i++)
		ok = write_relation(0, i, 3000);
	check(ok && reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
						 PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000),
		  "prepare multiple output batches for repeated conflicts");
	initial = count_live_image_layers();
	compact_layers = 1;
	for (int attempt = 0; attempt < 5; attempt++)
	{
		int before = probe.called;
		uint32_t live;

		ps_test_set_prune_batch_hook(partial_output_churn_hook, &probe);
		for (int i = 0; i < 128 && probe.called == before; i++)
			(void) ps_core_maintenance();
		ps_test_set_prune_batch_hook(NULL, NULL);
		check(probe.called == before + 1 && probe.wrote && ps_test_page_prune_due(0, 0),
			  "writer interrupts each partially published multi-output pass");
		live = count_live_image_layers();
		if (live > maximum)
			maximum = live;
		live = count_deleting_image_layers();
		if (live > maximum_deleting)
			maximum_deleting = live;
	}
	if (maximum > initial)
		fprintf(stderr, "partial-output churn live layers: initial=%u maximum=%u\n", initial, maximum);
	check(maximum <= initial,
		  "repeated partial publication does not accumulate live outputs");
	check(maximum_deleting <= 1,
		  "normal GC drains each abandoned published batch");
	run_maintenance(64);
	compact_layers = 100;
	check(read_relation_asof(0, 5000, 2000) && read_relation_asof(1086, 5000, 3000) &&
		  read_relation_asof(1090, 5000, 4005),
		  "partial-output cleanup and retry preserve all required pages");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_asof(0, 5000, 2000) &&
		  read_relation_asof(1090, 5000, 4005),
		  "partial-output cleanup survives restart");
	close_store();
	remove_tree(store);
}

static void
test_partial_output_abandon_crash(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-prune-partial-crash-XXXXXX";
	PartialOutputChurnProbe probe = {0};
	int ok = 1;
	int status = 0;
	pid_t child;

	configure_core(0);
	segment_gc_enabled = 0;
	compact_layers = 100;
	if (test_mkdtemp(store, sizeof(store)) == NULL || ps_core_open(store) != 0)
	{
		check(0, "open partial-output crash store");
		return;
	}
	ok = write_relation(0, 0, 1000) && write_relation(0, 0, 2000);
	for (uint32_t i = 1; i <= 1087 && ok; i++)
		ok = write_relation(0, i, 3000);
	ok = ok && reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
							PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000);
	close_store();
	compact_layers = 1;
	child = fork();
	if (child == 0)
	{
		if (!ok || ps_core_open(store) != 0)
			_exit(88);
		ps_test_set_prune_batch_hook(partial_output_churn_hook, &probe);
		ps_test_set_prune_abandon_hook(prune_abandon_crash, NULL);
		run_maintenance(128);
		_exit(89);
	}
	check(child > 0 && waitpid(child, &status, 0) == child &&
		  WIFEXITED(status) && WEXITSTATUS(status) == 86,
		  "process exits after partially published output tombstone");
	check(ps_core_open(store) == 0 && read_relation_asof(0, 5000, 2000) &&
		  read_relation_asof(1086, 5000, 3000) && read_relation_asof(1090, 5000, 4001),
		  "partial-output tombstone recovers sources and foreground data");
	run_maintenance(64);
	compact_layers = 100;
	close_store();
	check(ps_core_open(store) == 0 && read_relation_asof(0, 5000, 2000) &&
		  read_relation_asof(1090, 5000, 4001),
		  "partial-output crash recovery survives another restart");
	close_store();
	remove_tree(store);
}

typedef struct BoundedConflictProbe
{
	int called;
	int wrote;
	int same_lsn;
	uint32_t live_after_write;
} BoundedConflictProbe;

static void *
bounded_conflict_writer(void *arg)
{
	BoundedConflictProbe *probe = arg;

	if (probe->same_lsn)
	{
		PsKey key = {1, 1, 1, 0, PS_KLASS_RELATION};
		unsigned char page[8192] = {0};
		uint32_t lo = 2000;

		memcpy(page + sizeof(uint32_t), &lo, sizeof(lo));
		page[8] = 0xA7;
		ps_lock_shard_wr(ps_shard_of(&key));
		probe->wrote = append_page(0, &key, 1, page, 2000, NULL) == 0;
		ps_unlock_shard(ps_shard_of(&key));
	}
	else
		probe->wrote = write_relation(0, 3, 4000);
	return NULL;
}

static void
bounded_conflict_hook(void *arg)
{
	BoundedConflictProbe *probe = arg;
	pthread_t thread;

	probe->called++;
	ps_test_set_compaction_unlocked_hook(NULL, NULL);
	if (pthread_create(&thread, NULL, bounded_conflict_writer, probe) == 0)
		(void) pthread_join(thread, NULL);
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
			!ps_layer_map.layers[i].deleting && ps_layer_map.layers[i].timeline == 0)
			probe->live_after_write++;
	ps_unlock_map();
}

static void
test_bounded_compaction_concurrent_write(int same_lsn)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-bounded-conflict-XXXXXX";
	BoundedConflictProbe probe = {.same_lsn = same_lsn};
	uint64_t before;
	uint32_t live = 0;

	configure_core(1);
	compact_layers = 100;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		  write_control(0, 1000, 800), "open bounded conflict store");
	run_maintenance(32);
	check(write_relation(0, 1, 2000) && write_relation(0, 2, 3000),
		  "prepare bounded conflict inputs");
	before = ps_test_bounded_compaction_count();
	ps_test_set_compaction_unlocked_hook(bounded_conflict_hook, &probe);
	compact_layers = 1;
	for (int i = 0; i < 64 && !probe.called; i++)
		(void) ps_core_maintenance();
	ps_test_set_compaction_unlocked_hook(NULL, NULL);
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
			!ps_layer_map.layers[i].deleting && ps_layer_map.layers[i].timeline == 0)
			live++;
	ps_unlock_map();
	check(probe.called && probe.wrote && ps_test_bounded_compaction_count() > before,
		  "writer runs while bounded compaction prepares");
	check(live < probe.live_after_write && read_relation_at(1, 2000) &&
		  read_relation_at(2, 3000) && (same_lsn || read_relation_at(3, 4000)),
		  "bounded merge retires inputs while preserving the newer layer");
	if (same_lsn)
		check(read_relation_byte(1, 2000, 0xA7),
			  "newer layer wins a concurrent same-LSN write");
	run_maintenance(64);
	check(read_relation_at(1, 2000) && read_relation_at(2, 3000) &&
		  (same_lsn || read_relation_at(3, 4000)), "later maintenance preserves concurrent write");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_at(1, 2000) &&
		  read_relation_at(2, 3000) && (same_lsn || read_relation_at(3, 4000)) &&
		  (!same_lsn || read_relation_byte(1, 2000, 0xA7)),
		  "newer layer and bounded merge survive restart");
	close_store();
	remove_tree(store);
}

/* A foreground write that remains in the memtable changes the admission
 * sequence but not the immutable inputs. An all-versions merge can publish
 * safely without falling back to a locked full rewrite. */
static void
test_bounded_compaction_concurrent_memtable_write(int same_lsn)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-bounded-memtable-XXXXXX";
	BoundedConflictProbe probe = {.same_lsn = same_lsn};
	uint32_t before = 0, after = 0;

	configure_core(1);
	compact_layers = 100;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		  write_control(0, 1000, 800), "open bounded memtable conflict store");
	run_maintenance(32);
	check(write_relation(0, 1, 2000) && write_relation(0, 2, 3000),
		  "prepare bounded memtable conflict inputs");
	close_store();
	flush_pages = 100;
	check(ps_core_open(store) == 0, "reopen with a larger memtable");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
			!ps_layer_map.layers[i].deleting)
			before++;
	ps_unlock_map();
	ps_test_set_compaction_unlocked_hook(bounded_conflict_hook, &probe);
	compact_layers = 1;
	for (int i = 0; i < 64 && !probe.called; i++)
		(void) ps_core_maintenance();
	ps_test_set_compaction_unlocked_hook(NULL, NULL);
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
			!ps_layer_map.layers[i].deleting)
			after++;
	ps_unlock_map();
	check(probe.called && probe.wrote && after < before,
		  "bounded merge publishes despite an unrelated memtable write");
	check(read_relation_at(1, 2000) && read_relation_at(2, 3000) &&
		  (same_lsn || read_relation_at(3, 4000)),
		  "merge preserves inputs and concurrent write");
	if (same_lsn)
		check(read_relation_byte(1, 2000, 0xA7),
			  "same-LSN concurrent write remains newest");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_at(1, 2000) &&
		  read_relation_at(2, 3000) && (same_lsn || read_relation_at(3, 4000)),
		  "bounded merge and concurrent write survive restart");
	if (same_lsn)
		check(read_relation_byte(1, 2000, 0xA7),
			  "same-LSN write remains newest after restart");
	close_store();
	remove_tree(store);
}

typedef struct NewerLayerCrashProbe
{
	BoundedConflictProbe conflict;
	int marker_fd;
} NewerLayerCrashProbe;

static void
newer_layer_crash_hook(void *arg)
{
	NewerLayerCrashProbe *probe = arg;
	char marker = 'N';

	bounded_conflict_hook(&probe->conflict);
	if (!probe->conflict.wrote || write(probe->marker_fd, &marker, 1) != 1)
		_exit(90);
}

/* A newer same-LSN layer must win even if the process crashes after the
 * bounded outputs are durable but before their old inputs are retired. */
static void
test_bounded_newer_layer_crash(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-newer-layer-crash-XXXXXX";
	char control[TEST_TEMP_PATH_MAX] = "pagestore-newer-layer-fault-XXXXXX";
	char arm[512], marker = 0;
	FILE *arm_file;
	int pipefd[2], status = 0;
	pid_t child;
	ssize_t marker_bytes;

	configure_core(1);
	segment_gc_enabled = 0;
	compact_layers = 100;
	if (!test_mkdtemp(store, sizeof(store)) || !test_mkdtemp(control, sizeof(control)) ||
		snprintf(arm, sizeof(arm), "%s/arm", control) >= (int) sizeof(arm) ||
		(arm_file = fopen(arm, "w")) == NULL)
	{
		check(0, "prepare newer-layer crash fixture");
		return;
	}
	fclose(arm_file);
	check(ps_core_open(store) == 0 && write_control(0, 1000, 800) &&
		  write_relation(0, 1, 2000) && write_relation(0, 2, 3000),
		  "seed newer-layer crash fixture");
	close_store();
	if (pipe(pipefd) != 0)
	{
		check(0, "create newer-layer crash marker pipe");
		return;
	}
	child = fork();
	if (child == 0)
	{
		NewerLayerCrashProbe probe = {.conflict = {.same_lsn = 1}, .marker_fd = pipefd[1]};

		close(pipefd[0]);
		if (setenv("PAGESTORE_TEST_FAULT_NAME", "page_compaction.after_publish", 1) != 0 ||
			setenv("PAGESTORE_TEST_FAULT_ACTION", "crash", 1) != 0 ||
			setenv("PAGESTORE_TEST_FAULT_HIT", "1", 1) != 0 ||
			setenv("PAGESTORE_TEST_FAULT_DIR", control, 1) != 0 ||
			ps_fault_init(store) != 0 || ps_core_open(store) != 0)
			_exit(91);
		ps_test_set_compaction_unlocked_hook(newer_layer_crash_hook, &probe);
		compact_layers = 1;
		run_maintenance(64);
		_exit(92);
	}
	close(pipefd[1]);
	if (child < 0 || waitpid(child, &status, 0) != child)
	{
		check(0, "wait for newer-layer crash");
		close(pipefd[0]);
		return;
	}
	marker_bytes = read(pipefd[0], &marker, 1);
	close(pipefd[0]);
	check(WIFEXITED(status) && WEXITSTATUS(status) == PS_FAULT_CRASH_EXIT &&
		  marker_bytes == 1 && marker == 'N', "crash after output with a newer layer");
	check(ps_core_open(store) == 0 && read_relation_byte(1, 2000, 0xA7) &&
		  read_relation_at(2, 3000), "newer write and old input survive publication crash");
	run_maintenance(64);
	close_store();
	check(ps_core_open(store) == 0 && read_relation_byte(1, 2000, 0xA7) &&
		  read_relation_at(2, 3000), "crash recovery and retry preserve layer priority");
	close_store();
	remove_tree(store);
	remove_tree(control);
}

typedef struct FloorPlanConflict
{
	int called;
	int changed;
	int pin_only;
	int remote_transition;
	int other_shard;
	uint64_t layer_id;
} FloorPlanConflict;

static void *
floor_plan_foreground(void *arg)
{
	FloorPlanConflict *probe = arg;

	if (probe->remote_transition)
	{
		ps_lock_map_wr();
		for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
			if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
				!ps_layer_map.layers[i].deleting)
			{
				probe->layer_id = ps_layer_map.layers[i].layer_id;
				ps_layer_map.layers[i].remote_durable = true;
				probe->changed = 1;
				break;
			}
		ps_unlock_map();
		return NULL;
	}
	if (probe->other_shard)
	{
		PsKey original = {1, 1, 1, 0, PS_KLASS_RELATION};
		PsKey key = original;
		unsigned char page[8192] = {0};
		uint32_t lo = 4000;

		while (ps_shard_of(&key) == ps_shard_of(&original))
			key.relNumber++;
		memcpy(page + sizeof(uint32_t), &lo, sizeof(lo));
		ps_lock_shard_wr(ps_shard_of(&key));
		probe->changed = append_page(0, &key, 3, page, 4000, NULL) == 0;
		ps_unlock_shard(ps_shard_of(&key));
	}
	else
		probe->changed = probe->pin_only ?
			reserve_pin(0, PS_RETENTION_OWNER_READER, 77, 1,
						PS_RETENTION_RESOURCE_PAGE_HISTORY, 4500) :
			write_relation(0, 3, 4000);
	return NULL;
}

static void
floor_plan_conflict_hook(void *arg)
{
	FloorPlanConflict *probe = arg;
	pthread_t thread;

	probe->called++;
	ps_test_set_compaction_unlocked_hook(NULL, NULL);
	if (pthread_create(&thread, NULL, floor_plan_foreground, arg) == 0)
		(void) pthread_join(thread, NULL);
}

static void
prune_retired_conflict_hook(void *arg)
{
	FloorPlanConflict *probe = arg;
	pthread_t thread;

	probe->called++;
	ps_test_set_prune_retired_hook(NULL, NULL);
	if (pthread_create(&thread, NULL, floor_plan_foreground, arg) == 0)
		(void) pthread_join(thread, NULL);
}

/* The hook runs only after the bounded plan and replacement are verified. */
static void
bounded_prune_crash_marker(void *arg)
{
	int fd = *(int *) arg;
	char marker = 'B';

	if (write(fd, &marker, 1) != 1)
		_exit(90);
	ps_test_set_compaction_unlocked_hook(NULL, NULL);
}

static void
test_bounded_prune_crash(const char *fault_name)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-bounded-prune-crash-XXXXXX";
	char control[TEST_TEMP_PATH_MAX] = "pagestore-bounded-prune-fault-XXXXXX";
	char arm[512], marker = 0;
	FILE *arm_file;
	int pipefd[2], status = 0;
	pid_t child;
	ssize_t marker_bytes;

	configure_core(1);
	segment_gc_enabled = 0;
	compact_layers = 100;
	if (!test_mkdtemp(store, sizeof(store)) || !test_mkdtemp(control, sizeof(control)) ||
		snprintf(arm, sizeof(arm), "%s/arm", control) >= (int) sizeof(arm) ||
		(arm_file = fopen(arm, "w")) == NULL)
	{
		check(0, "prepare bounded-pruning crash fixture");
		return;
	}
	fclose(arm_file);
	if (ps_core_open(store) != 0)
	{
		check(0, "open bounded-pruning crash store");
		return;
	}
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000) &&
		  write_relation(0, 0, 1000) && write_relation(0, 0, 2000) &&
		  write_relation(0, 2, 3000), "prepare bounded-pruning crash inputs");
	close_store();
	if (pipe(pipefd) != 0)
	{
		check(0, "create bounded-pruning crash marker pipe");
		return;
	}
	child = fork();
	if (child == 0)
	{
		close(pipefd[0]);
		if (setenv("PAGESTORE_TEST_FAULT_NAME", fault_name, 1) != 0 ||
			setenv("PAGESTORE_TEST_FAULT_ACTION", "crash", 1) != 0 ||
			setenv("PAGESTORE_TEST_FAULT_HIT", "1", 1) != 0 ||
			setenv("PAGESTORE_TEST_FAULT_DIR", control, 1) != 0 ||
			ps_fault_init(store) != 0 || ps_core_open(store) != 0)
			_exit(91);
		ps_test_set_compaction_unlocked_hook(bounded_prune_crash_marker, &pipefd[1]);
		compact_layers = 1;
		run_maintenance(64);
		_exit(92);
	}
	close(pipefd[1]);
	if (child < 0 || waitpid(child, &status, 0) != child)
	{
		check(0, "wait for bounded-pruning crash");
		close(pipefd[0]);
		return;
	}
	marker_bytes = read(pipefd[0], &marker, 1);
	close(pipefd[0]);
	check(WIFEXITED(status) && WEXITSTATUS(status) == PS_FAULT_CRASH_EXIT &&
		  marker_bytes == 1 && marker == 'B',
		  "fault crashes after the bounded pruning plan was verified");
	check(ps_core_open(store) == 0 && read_relation_asof(0, 5000, 2000) &&
		  read_relation_asof(2, 5000, 3000),
		  "bounded pruning crash recovers all required pages");
	compact_layers = 1;
	run_maintenance(64);
	check(read_relation_asof(0, 5000, 2000) && read_relation_asof(2, 5000, 3000),
		  "bounded pruning crash remains readable after reclamation retries");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_asof(0, 5000, 2000) &&
		  read_relation_asof(2, 5000, 3000),
		  "bounded pruning recovery and retries survive a second restart");
	close_store();
	remove_tree(store);
	remove_tree(control);
}

static void
test_bounded_prune_interrupted_retirement(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-bounded-prune-retirement-XXXXXX";
	FloorPlanConflict probe = {0};
	uint64_t before;
	uint32_t live = 0;

	configure_core(1);
	segment_gc_enabled = 0;
	compact_layers = 100;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		  reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000) &&
		  write_relation(0, 0, 1000) && write_relation(0, 0, 2000) &&
		  write_relation(0, 2, 3000), "prepare bounded-pruning retirement conflict");
	before = ps_test_bounded_prune_published_count();
	ps_test_set_prune_retired_hook(prune_retired_conflict_hook, &probe);
	compact_layers = 1;
	for (int i = 0; i < 64 && !probe.called; i++)
		(void) ps_core_maintenance();
	ps_test_set_prune_retired_hook(NULL, NULL);
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
			!ps_layer_map.layers[i].deleting && ps_layer_map.layers[i].timeline == 0)
			live++;
	ps_unlock_map();
	check(probe.called && probe.changed &&
		  ps_test_bounded_prune_published_count() > before && live >= 4 &&
		  ps_test_page_prune_due(0, 0),
		  "writer between source retirements stops the stale retirement prefix");
	run_maintenance(64);
	check(read_relation_asof(0, 5000, 2000) &&
		  read_relation_asof(2, 5000, 3000) && read_relation_asof(3, 5000, 4000),
		  "replanning after partial retirement preserves foreground data");
	close_store();
	check(ps_core_open(store) == 0 && read_relation_asof(0, 5000, 2000) &&
		  read_relation_asof(3, 5000, 4000),
		  "partial retirement recovery preserves pages after restart");
	close_store();
	remove_tree(store);
}

typedef struct FallbackMetricProbe
{
	PsShmHeader *metrics;
	int observed;
} FallbackMetricProbe;

static void
observe_active_fallback(void *arg)
{
	FallbackMetricProbe *probe = arg;

	probe->observed = ps_load_acquire_u64(
		&probe->metrics->compaction.locked_fallback_active_since_ns) != 0 &&
		ps_load_acquire_u64(&probe->metrics->compaction.locked_fallback_active_timeline) == 0 &&
		ps_load_acquire_u64(&probe->metrics->compaction.locked_fallback_active_shard) == 0;
	ps_test_set_compaction_fallback_hook(NULL, NULL);
}

static void
reserve_root_pin_during_branch_gather(void *arg)
{
	int *reserved = arg;

	ps_test_set_compaction_gather_hook(NULL, NULL);
	*reserved = reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 55, 1,
						   PS_RETENTION_RESOURCE_WAL, 5000);
}

static void
test_large_branch_fallback_allows_retention(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-large-branch-fallback-XXXXXX";
	const uint32_t records = 2 * (PS_IMAGE_BATCH_MAX_RECORDS + 1);
	PsShmHeader *metrics = calloc(1, sizeof(*metrics));
	int reserved = 0, ok;

	if (metrics == NULL)
	{
		check(0, "allocate fallback inspection metrics");
		return;
	}
	configure_core(0);
	segment_size = 64 * 1024 * 1024;
	flush_pages = PS_IMAGE_BATCH_MAX_RECORDS + 1;
	compact_layers = 1000;
	segment_gc_enabled = 0;
	ok = test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		create_branch(1, 0, 2000);
	for (uint32_t i = 0; i < records && ok; i++)
		ok = write_relation(1, i, 6000 + i);
	check(ok, "create two large branch layers below the legacy space budget");
	if (ok)
	{
		uint32_t live = 0;

		ps_core_set_metrics_header(metrics);
		ps_test_force_legacy_compaction(0);
		ps_test_set_compaction_gather_hook(reserve_root_pin_during_branch_gather, &reserved);
		compact_layers = 1;
		for (int i = 0; i < 16 && !reserved; i++)
			(void) ps_core_maintenance();
		ps_test_set_compaction_gather_hook(NULL, NULL);
		check(reserved && metrics->compaction.locked_fallback_attempts == 0 &&
			  metrics->compaction.legacy_gather_conflicts > 0,
			  "root retention reserve succeeds during the unlocked branch retry");
		run_maintenance(16);
		ps_lock_map_rd();
		for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
			if (ps_layer_map.layers[i].timeline == 1 &&
				ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
				!ps_layer_map.layers[i].deleting)
				live++;
		ps_unlock_map();
		check(metrics->compaction.locked_fallback_attempts == 0 &&
			  live == 1 &&
			  read_isolated_branch_page(1, UINT64_MAX, 6000) &&
			  ps_test_page_version_count(1, &(PsKey) {1, 1, 1, 0, PS_KLASS_RELATION},
										 records - 1) == 1,
			  "repeated large retries preserve branch data without a locked fallback");
		ps_core_set_metrics_header(NULL);
	}
	free(metrics);
	close_store();
	if (ok)
	{
		check(ps_core_open(store) == 0 &&
			  read_isolated_branch_page(1, UINT64_MAX, 6000),
			  "the retried branch remains readable after recovery");
		close_store();
	}
	remove_tree(store);
}

static void
test_bounded_prune_conflict(int mode)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-bounded-prune-conflict-XXXXXX";
	FloorPlanConflict probe = {.pin_only = mode == 1, .remote_transition = mode == 2,
		.other_shard = mode >= 3};
	uint64_t before;
	uint32_t live = 0;
	PsShmHeader *metrics = calloc(1, sizeof(*metrics));
	FallbackMetricProbe fallback_probe = {.metrics = metrics};

	if (metrics == NULL)
	{
		check(0, "allocate compaction metrics");
		return;
	}

	configure_core(1);
	if (mode >= 3)
		ps_nshards = 2;
	segment_gc_enabled = 0;
	compact_layers = 100;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		  reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000) &&
		  write_relation(0, 0, 1000) && write_relation(0, 0, 2000) &&
		  write_relation(0, 2, 3000), "prepare bounded-pruning conflict");
	ps_core_set_metrics_header(metrics);
	before = ps_test_bounded_prune_published_count();
	ps_test_set_compaction_unlocked_hook(floor_plan_conflict_hook, &probe);
	compact_layers = 1;
	for (int i = 0; i < 64 && !probe.called; i++)
		(void) ps_core_maintenance();
	ps_test_set_compaction_unlocked_hook(NULL, NULL);
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
			!ps_layer_map.layers[i].deleting && ps_layer_map.layers[i].timeline == 0)
			live++;
	ps_unlock_map();
	check(probe.called && probe.changed &&
		  ps_test_bounded_prune_published_count() == before &&
		  live >= (uint32_t) (mode ? 3 : 4),
		  "concurrent mutation rejects a staged pruning replacement");
	if (mode == 0)
		check(metrics->compaction.prune_snapshot_conflicts == 1 &&
			  metrics->compaction.prune_admission_changed == 1 &&
			  metrics->compaction.prune_relation_page_admission_observed == 1 &&
			  metrics->compaction.prune_relation_page_same_shard_observed == 1 &&
			  metrics->compaction.prune_relation_page_other_shard_observed == 0 &&
			  metrics->compaction.prune_layer_count_changed == 1,
			  "pruning metrics report admission and added-layer conflict");
	else if (mode == 1)
		check(metrics->compaction.prune_snapshot_conflicts == 1 &&
			  metrics->compaction.prune_retention_changed == 1 &&
			  metrics->compaction.prune_relation_page_admission_observed == 0,
			  "pruning metrics report retention conflict");
	else if (mode == 2)
		check(metrics->compaction.prune_descriptor_rejected == 1,
			  "pruning metrics report changed source descriptor");
	else
		check(metrics->compaction.prune_snapshot_conflicts == 1 &&
			  metrics->compaction.prune_admission_changed == 1 &&
			  metrics->compaction.prune_relation_page_admission_observed == 1 &&
			  metrics->compaction.prune_relation_page_same_shard_observed == 0 &&
			  metrics->compaction.prune_relation_page_other_shard_observed == 1 &&
			  metrics->compaction.prune_layer_count_changed == 0,
			  "pruning metrics distinguish an other-shard page admission");
	if (probe.remote_transition)
	{
		ps_lock_map_wr();
		for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
			if (ps_layer_map.layers[i].layer_id == probe.layer_id)
				ps_layer_map.layers[i].remote_durable = false;
		ps_unlock_map();
	}
	if (mode == 4)
	{
		ps_test_set_compaction_unlocked_hook(floor_plan_conflict_hook, &probe);
		for (int i = 0; i < 64 && probe.called < 2; i++)
			(void) ps_core_maintenance();
		ps_test_set_compaction_unlocked_hook(NULL, NULL);
		check(probe.called == 2 && probe.changed &&
			  metrics->compaction.prune_admission_changed == 2,
			  "repeated admission conflicts exhaust the unlocked retry");
	}
	if (mode == 0 || mode == 4)
		ps_test_set_compaction_fallback_hook(observe_active_fallback, &fallback_probe);
	run_maintenance(64);
	ps_test_set_compaction_fallback_hook(NULL, NULL);
	if (mode == 0 || mode == 4)
		check(fallback_probe.observed &&
			  metrics->compaction.locked_fallback_active_since_ns == 0 &&
			  metrics->compaction.locked_fallback_attempts > 0 &&
			  metrics->compaction.locked_fallback_ns >= metrics->compaction.locked_fallback_max_ns &&
			  metrics->compaction.locked_fallback_max_ns > 0 &&
			  metrics->compaction.locked_fallback_clock_errors == 0,
			  "locked fallback attempts and duration are measured");
	if (mode == 3)
		check(ps_test_bounded_prune_published_count() > before &&
			  metrics->compaction.locked_fallback_attempts == 0,
			  "a transient admission conflict retries pruning without locked fallback");
	check(read_relation_asof(0, 5000, 2000) &&
		  read_relation_asof(2, 5000, 3000) &&
		  (mode != 0 || read_relation_asof(3, 5000, 4000)),
		  "bounded-pruning retry preserves required foreground data");
	ps_core_set_metrics_header(NULL);
	free(metrics);
	close_store();
	remove_tree(store);
}

static void
test_nonzero_bounded_plan_conflict(int mode)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-bounded-floor-conflict-XXXXXX";
	FloorPlanConflict probe = {.pin_only = mode == 1, .remote_transition = mode == 2};
	uint32_t live = 0;

	configure_core(1);
	segment_gc_enabled = 0;
	compact_layers = 100;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		  reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_PAGE_HISTORY, 5000) &&
		  write_relation(0, 0, 1000) && write_relation(0, 1, 2000) &&
		  write_relation(0, 2, 3000),
		  "prepare nonzero-floor conflict sources");
	ps_test_set_compaction_unlocked_hook(floor_plan_conflict_hook, &probe);
	compact_layers = 1;
	for (int i = 0; i < 64 && !probe.called; i++)
		(void) ps_core_maintenance();
	ps_test_set_compaction_unlocked_hook(NULL, NULL);
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
			!ps_layer_map.layers[i].deleting && ps_layer_map.layers[i].timeline == 0)
			live++;
	ps_unlock_map();
	if (mode == 0)
		check(probe.called && probe.changed && live < 4,
			  "nonzero-floor all-versions merge permits a newer layer");
	else
		check(probe.called && probe.changed && live >= 3,
			  "pin or remote transition rejects the nonzero-floor staged plan");
	if (probe.remote_transition)
	{
		ps_lock_map_wr();
		for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
			if (ps_layer_map.layers[i].layer_id == probe.layer_id)
				ps_layer_map.layers[i].remote_durable = false;
		ps_unlock_map();
	}
	run_maintenance(64);
	check(read_relation_asof(0, 5000, 1000) &&
		  read_relation_asof(1, 5000, 2000) &&
		  read_relation_asof(2, 5000, 3000) &&
		  (mode != 0 || read_relation_asof(3, 5000, 4000)),
		  "nonzero-floor retry preserves foreground data");
	close_store();
	remove_tree(store);
}

typedef struct StagedCompactionProbe
{
	int called;
	int read_ok;
	int write_ok;
	int pin_only;
	int remote_transition;
	int hold_reader;
	int max_calls;
	uint64_t remote_layer_id;
	PsLayerDesc pinned_layer;
	uint32_t layers_after_write;
} StagedCompactionProbe;

static void staged_compaction_concurrent_write(void *arg);

static void *
staged_compaction_foreground(void *arg)
{
	StagedCompactionProbe *probe = arg;
	uint64_t version = 0;

	probe->read_ok = read_control_at(0, PS_CONTROL_IMAGE_BLOCK, 2000, &version) &&
		version == 2000;
	if (probe->hold_reader)
	{
		/* Keep a concurrent reader's layer pin until validation finishes. */
		ps_lock_map_rd();
		for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
			if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
				!ps_layer_map.layers[i].deleting)
			{
				probe->remote_layer_id = ps_layer_map.layers[i].layer_id;
				probe->pinned_layer = ps_layer_map.layers[i];
				__atomic_add_fetch(&ps_layer_map.layers[i].cache_readers, 1,
								   __ATOMIC_ACQ_REL);
				probe->write_ok = 1;
				break;
			}
		ps_unlock_map();
	}
	else if (probe->remote_transition)
	{
		/* Model the in-memory publication performed by the upload worker.
		 * The test restores the flag before closing the fixture. */
		ps_lock_map_wr();
		for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
			if (ps_layer_map.layers[i].kind == PS_LAYER_IMAGE &&
				!ps_layer_map.layers[i].deleting)
			{
				probe->remote_layer_id = ps_layer_map.layers[i].layer_id;
				ps_layer_map.layers[i].remote_durable = true;
				probe->write_ok = 1;
				break;
			}
		ps_unlock_map();
	}
	else if (probe->pin_only)
		probe->write_ok = reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
									 PS_RETENTION_RESOURCE_ALL, 2000);
	else
		probe->write_ok = write_relation(0, 1, 3000);
	ps_lock_map_rd();
	probe->layers_after_write = ps_layer_map_count(&ps_layer_map);
	ps_unlock_map();
	return NULL;
}

static void
test_staged_compaction_rejects_remote_transition(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-staged-remote-XXXXXX";
	StagedCompactionProbe probe = {.remote_transition = 1};
	int restored = 0;

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open staged remote transition store");
	check(write_control(0, 1000, 800) && write_control(0, 2000, 1800),
		  "prepare staged remote transition sources");
	ps_test_set_compaction_unlocked_hook(staged_compaction_concurrent_write, &probe);
	for (int i = 0; i < 64 && !probe.called; i++)
		(void) ps_core_maintenance();
	ps_test_set_compaction_unlocked_hook(NULL, NULL);
	ps_lock_map_wr();
	check(probe.called == 1 && probe.write_ok &&
		  ps_layer_map_count(&ps_layer_map) == probe.layers_after_write,
		  "remote durability transition invalidates staged replacement");
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].layer_id == probe.remote_layer_id)
		{
			ps_layer_map.layers[i].remote_durable = false;
			restored = 1;
			break;
		}
	ps_unlock_map();
	check(restored, "remote transition leaves the original layer live");
	run_maintenance(64);
	close_store();
	remove_tree(store);
}

static void
test_staged_compaction_preserves_pinned_reader(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-staged-reader-XXXXXX";
	StagedCompactionProbe probe = {.hold_reader = 1};
	int released = 0;
	int marked = 0;
	PsKey key = control_key();
	unsigned char page[8192];
	uint64_t found_lsn = 0, found_seq = 0;

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open staged reader store");
	check(write_control(0, 1000, 800) && write_control(0, 2000, 1800),
		  "prepare staged reader sources");
	ps_test_set_compaction_unlocked_hook(staged_compaction_concurrent_write, &probe);
	for (int i = 0; i < 64 && !probe.called; i++)
		(void) ps_core_maintenance();
	ps_test_set_compaction_unlocked_hook(NULL, NULL);
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].layer_id == probe.remote_layer_id)
			marked = ps_layer_map.layers[i].deleting;
	ps_unlock_map();
	check(probe.called == 1 && probe.write_ok && marked,
		  "compaction publishes while retaining a pinned source");
	run_maintenance(32);
	check(ps_layer_store->layer_exists_local(probe.remote_layer_id) == 1,
		  "background GC leaves the pinned source on disk");
	check(ps_image_layer_lookup(&probe.pinned_layer, &key,
			PS_REDO_NOTE_BLOCK, UINT64_MAX, 0, page, page_size,
			&found_lsn, &found_seq) == 1,
		  "pinned source remains readable during GC");
	ps_lock_map_rd();
	for (uint32_t i = 0; i < ps_layer_map.nlayers; i++)
		if (ps_layer_map.layers[i].layer_id == probe.remote_layer_id)
		{
			__atomic_sub_fetch(&ps_layer_map.layers[i].cache_readers, 1,
								   __ATOMIC_ACQ_REL);
			released = 1;
			break;
		}
	ps_unlock_map();
	check(released, "concurrent reader can release the original layer");
	run_maintenance(64);
	check(ps_layer_store->layer_exists_local(probe.remote_layer_id) == 0,
		  "background GC reclaims the source after the reader releases it");
	close_store();
	remove_tree(store);
}

static void
staged_compaction_concurrent_write(void *arg)
{
	StagedCompactionProbe *probe = arg;
	pthread_t thread;

	probe->called++;
	if (probe->called >= (probe->max_calls ? probe->max_calls : 1))
		ps_test_set_compaction_unlocked_hook(NULL, NULL);
	if (pthread_create(&thread, NULL, staged_compaction_foreground, arg) == 0)
		(void) pthread_join(thread, NULL);
}

static void
gather_compaction_concurrent_change(void *arg)
{
	StagedCompactionProbe *probe = arg;
	pthread_t thread;

	probe->called++;
	ps_test_set_compaction_gather_hook(NULL, NULL);
	if (pthread_create(&thread, NULL, staged_compaction_foreground, arg) == 0)
		(void) pthread_join(thread, NULL);
}

static void
test_compaction_gather_rejects_concurrent_change(int pin_only)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-gather-conflict-XXXXXX";
	StagedCompactionProbe probe = {.pin_only = pin_only};
	uint64_t version = 0;

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open compaction gather conflict store");
	check(write_control(0, 1000, 800) && write_control(0, 2000, 1800),
		  "prepare compaction gather sources");
	ps_test_set_compaction_gather_hook(gather_compaction_concurrent_change, &probe);
	for (int i = 0; i < 64 && !probe.called; i++)
		(void) ps_core_maintenance();
	ps_test_set_compaction_gather_hook(NULL, NULL);
	check(probe.called == 1 && probe.read_ok && probe.write_ok,
		  "foreground operation proceeds after unlocked gathering and sorting");
	ps_lock_map_rd();
	check(ps_layer_map_count(&ps_layer_map) == probe.layers_after_write,
		  "changed snapshot rejects gathered compaction inputs");
	ps_unlock_map();
	run_maintenance(64);
	check(read_control_at(0, PS_CONTROL_IMAGE_BLOCK, 2000, &version) && version == 2000,
		  "gather retry preserves the control image");
	if (!pin_only)
		check(read_relation_at(1, 3000), "gather retry preserves the concurrent write");
	close_store();
	remove_tree(store);
}

static void
test_staged_compaction_makes_progress_after_conflicts(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-staged-retry-XXXXXX";
	StagedCompactionProbe probe = {.max_calls = 1};
	uint64_t version = 0;
	uint32_t layers;

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open staged compaction retry store");
	check(write_control(0, 1000, 800) && write_control(0, 2000, 1800),
		  "prepare sources for staged retry");
	ps_test_set_compaction_unlocked_hook(staged_compaction_concurrent_write, &probe);
	run_maintenance(64);
	ps_test_set_compaction_unlocked_hook(NULL, NULL);
	ps_lock_map_rd();
	layers = ps_layer_map_count(&ps_layer_map);
	ps_unlock_map();
	check(probe.called == 1 && probe.write_ok && layers < probe.layers_after_write,
		  "compaction makes progress after repeated conflicts");
	check(read_control_at(0, PS_CONTROL_IMAGE_BLOCK, 2000, &version) && version == 2000,
		  "fallback preserves control image after conflicts");
	close_store();
	remove_tree(store);
}

static void
test_staged_compaction_rejects_concurrent_write(uint32_t nshards)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-staged-compaction-XXXXXX";
	StagedCompactionProbe probe = {0};
	uint64_t version = 0;

	configure_core(1);
	ps_nshards = nshards;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open staged compaction store");
	check(write_control(0, 1000, 800) && write_control(0, 2000, 1800),
		  "prepare staged compaction sources");
	ps_test_set_compaction_unlocked_hook(staged_compaction_concurrent_write, &probe);
	for (int i = 0; i < 64 && !probe.called; i++)
		(void) ps_core_maintenance();
	ps_test_set_compaction_unlocked_hook(NULL, NULL);
	check(probe.called == 1 && probe.read_ok && probe.write_ok,
		  "foreground reads and writes proceed during staged output");
	ps_lock_map_rd();
	check(ps_layer_map_count(&ps_layer_map) > probe.layers_after_write,
		  "concurrent newer layer does not invalidate the bounded merge");
	ps_unlock_map();
	run_maintenance(64);
	check(read_control_at(0, PS_CONTROL_IMAGE_BLOCK, 2000, &version) && version == 2000,
		  "retry preserves control image after concurrent write");
	check(read_relation_at(1, 3000), "concurrent relation write remains visible");
	close_store();
	remove_tree(store);
}

static void
test_staged_compaction_rejects_new_retention_pin(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-staged-pin-XXXXXX";
	StagedCompactionProbe probe = {.pin_only = 1};
	uint64_t version = 0;

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open staged retention store");
	check(write_control(0, 1000, 800) && write_control(0, 2000, 1800),
		  "prepare staged retention sources");
	ps_test_set_compaction_unlocked_hook(staged_compaction_concurrent_write, &probe);
	for (int i = 0; i < 64 && !probe.called; i++)
		(void) ps_core_maintenance();
	ps_test_set_compaction_unlocked_hook(NULL, NULL);
	check(probe.called == 1 && probe.read_ok && probe.write_ok,
		  "retention pin can be installed during staged output");
	ps_lock_map_rd();
	check(ps_layer_map_count(&ps_layer_map) == probe.layers_after_write,
		  "new retention pin invalidates staged replacement");
	ps_unlock_map();
	run_maintenance(64);
	check(read_control_at(0, PS_CONTROL_IMAGE_BLOCK, 2000, &version) && version == 2000,
		  "retry preserves the pinned control image");
	close_store();
	remove_tree(store);
}

/* Three checkpoints; the materializer floor above all of them keeps only the
 * newest pair, and the WAL floor follows its redo. */
static void
test_floor_retires_older_checkpoints(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-floor-XXXXXX";

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for floor test");
	check(write_relation(0, 0, 900) && write_control(0, 1000, 800) &&
		  write_relation(0, 0, 1900) && write_control(0, 2000, 1800) &&
		  write_relation(0, 0, 2900) && write_control(0, 3000, 2800),
		  "write three checkpoints with relation churn between them");
	check(wal_floor(0) == 800, "WAL floor is the oldest checkpoint redo before pruning");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_ALL, 3500),
		  "materializer publishes a cutoff above every checkpoint");
	run_maintenance(64);
	check(wal_floor(0) == 2800,
		  "WAL floor advances to the newest checkpoint at or below the cutoff");
	{
		uint64_t version = 0;

		check(read_control_at(0, 0, 3500, &version) && version == 3000,
			  "newest control image still restores at the cutoff");
		check(read_control_at(0, 1, 3500, &version) && version == 2800,
			  "its same-version note still resolves");
	}
	close_store();

	/* The surviving pair must be exactly what recovery rebuilds. */
	configure_core(1);
	check(ps_core_open(store) == 0, "reopen store after pruning");
	check(wal_floor(0) == 2800, "WAL floor survives restart after pruning");
	close_store();
	remove_tree(store);
}

/*
 * The redo note carries the backend's identity trailer after its value; a
 * legacy note has none and still counts, a note naming another format or
 * version makes the floor unknown -- fail closed -- whatever its first eight
 * bytes say.
 */
static void
test_note_identity_trailer(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-trailer-XXXXXX";

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for the note trailer test");
	check(write_relation(0, 0, 900) && write_note(0, 1000, 800),
		  "a legacy note without a trailer");
	check(wal_floor(0) == 800, "a legacy note is a floor source");
	check(write_relation(0, 0, 1900) && write_control(0, 2000, 1800),
		  "a checkpoint pair with a stamped note");
	check(wal_floor(0) == 800, "the stamped note joins the legacy one; the floor is the oldest");
	close_store();

	configure_core(1);
	check(ps_core_open(store) == 0, "reopen store");
	check(wal_floor(0) == 800, "both notes survive a restart");
	check(write_relation(0, 0, 2900) && write_foreign_note(0, 3000, 100),
		  "a note whose trailer names another format, at a lower redo");
	check(wal_floor(0) == UINT64_MAX,
		  "a note naming another format makes the floor unknown, so nothing is reclaimed on its word");
	close_store();
	remove_tree(store);
}

/* A reader pinned between two checkpoints keeps the older pair it restores. */
static void
test_reader_pin_retains_its_checkpoint(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-reader-XXXXXX";

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for reader test");
	check(write_relation(0, 0, 900) && write_control(0, 1000, 800) &&
		  write_relation(0, 0, 1900) && write_control(0, 2000, 1800) &&
		  write_relation(0, 0, 2900) && write_control(0, 3000, 2800),
		  "write three checkpoints for the reader test");
	check(reserve_pin(0, PS_RETENTION_OWNER_READER, 7, 1,
					  PS_RETENTION_RESOURCE_ALL, 2500),
		  "reader pins between the second and third checkpoint");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_ALL, 3500),
		  "materializer cutoff above every checkpoint");
	run_maintenance(64);
	check(wal_floor(0) == 1800,
		  "WAL floor stops at the checkpoint the pinned reader restores");
	{
		uint64_t version = 0;

		check(read_control_at(0, 0, 2500, &version) && version == 2000,
			  "reader still restores the second control image");
		check(read_control_at(0, 1, 2500, &version) && version == 1800,
			  "reader still resolves the second note");
	}
	check(drop_pin(0, PS_RETENTION_OWNER_READER, 7, 1), "reader drops its pin");
	run_maintenance(64);
	check(wal_floor(0) == 2800, "WAL floor advances once the reader leaves");
	close_store();
	remove_tree(store);
}

/* A live branch cap is a structural fence for the pair it forked from. */
static void
test_branch_cap_retains_its_checkpoint(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-branch-XXXXXX";

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for branch test");
	check(write_relation(0, 0, 900) && write_control(0, 1000, 800) &&
		  write_relation(0, 0, 1900) && write_control(0, 2000, 1800) &&
		  create_branch(1, 0, 2200) &&
		  write_relation(0, 0, 2900) && write_control(0, 3000, 2800),
		  "branch between the second and third checkpoint");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_ALL, 3500),
		  "materializer cutoff above every checkpoint");
	run_maintenance(64);
	check(wal_floor(0) == 1800,
		  "WAL floor stops at the checkpoint the live branch restores");
	check(wal_floor(1) == 1800, "the branch itself reports the same floor");
	{
		uint64_t version = 0;

		check(read_control_at(1, 0, 2200, &version) && version == 2000,
			  "branch restores its fork-point control image through read-through");
	}
	close_store();
	remove_tree(store);
}

/* A flush boundary between the note and its image must not strand an
 * unnoted image: both blocks are planned over their complete chains. */
static void
test_split_pair_is_never_unnoted(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-split-XXXXXX";
	PsKey key = control_key();
	unsigned char page[8192];

	/* flush_pages=2: the note of checkpoint 3 completes a flush window while
	 * its image stays in the page log. */
	configure_core(0);
	flush_pages = 2;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for split-pair test");
	check(write_control(0, 1000, 800) && write_control(0, 2000, 1800),
		  "two complete checkpoints flushed into layers");
	ps_lock_shard_wr(ps_shard_of(&key));
	memset(page, 0, sizeof(page));
	{
		uint64_t redo = 2800;

		memcpy(page, &redo, sizeof(redo));
	}
	check(append_page(0, &key, 1, page, 3000, NULL) == 0,
		  "third note lands in the flushed window");
	ps_unlock_shard(ps_shard_of(&key));
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_ALL, 3500),
		  "materializer cutoff above the split checkpoint");
	run_maintenance(64);
	/* Note 3000 exists without image 3000 yet; the newest complete pair at or
	 * below the cutoff for the image block is 2000, so its note must survive
	 * and the floor must stay provable. */
	check(wal_floor(0) == 1800,
		  "floor stays provable while the third image is still pending");
	ps_lock_shard_wr(ps_shard_of(&key));
	memset(page, 0xC3, sizeof(page));
	check(append_page(0, &key, 0, page, 3000, NULL) == 0,
		  "third image completes the pair");
	ps_unlock_shard(ps_shard_of(&key));
	check(ps_storage->sync() == 0, "sync the completed pair");
	run_maintenance(64);
	check(wal_floor(0) == 2800, "floor advances once the pair is complete");
	close_store();
	remove_tree(store);
}

/* A mirror retry appends the same control bytes again under a new admission
 * sequence.  Only the newest copy of a retained version survives. */
static void
test_retry_copies_collapse(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-retry-XXXXXX";
	PsKey key = control_key();

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for retry test");
	check(write_relation(0, 0, 900) && write_control(0, 1000, 800) &&
		  write_control(0, 1000, 800) && write_control(0, 1000, 800) &&
		  write_relation(0, 0, 1900) && write_control(0, 2000, 1800) &&
		  write_control(0, 2000, 1800),
		  "write checkpoints with retried control appends");
	check(ps_test_page_version_count(0, &key, 0) == 5 &&
		  ps_test_page_version_count(0, &key, 1) == 5,
		  "retries leave one physical copy per append before compaction");
	check(reserve_pin(0, PS_RETENTION_OWNER_READER, 9, 1,
					  PS_RETENTION_RESOURCE_ALL, 1500) &&
		  reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_ALL, 2500),
		  "reader below and materializer above the second checkpoint");
	run_maintenance(64);
	check(ps_test_page_version_count(0, &key, 0) == 4 &&
		  ps_test_page_version_count(0, &key, 1) == 4,
		  "finite views keep the first and selected copy per retained position");
	check(wal_floor(0) == 800, "the reader's checkpoint keeps its floor");
	{
		uint64_t	version = 0;

		check(read_control_at(0, 0, 1500, &version) && version == 1000 &&
			  read_control_at(0, 1, 1500, &version) && version == 800,
			  "the reader still restores its pair after collapsing retries");
	}
	close_store();
	remove_tree(store);
}

/* A mirror that keeps timing out after its note but before its image
 * appends the same note again under a new sequence each time.  Compaction
 * keeps exactly one copy of that in-flight note while waiting for the image,
 * so repeated failures cannot grow the control layers without bound. */
static void
test_in_flight_note_retries_collapse(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-inflight-XXXXXX";
	PsKey key = control_key();

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for the in-flight note test");
	check(write_relation(0, 0, 900) && write_control(0, 1000, 800) &&
		  write_relation(0, 0, 1900) && write_control(0, 2000, 1800) &&
		  write_note(0, 3000, 2800) && write_note(0, 3000, 2800) &&
		  write_note(0, 3000, 2800),
		  "two checkpoints, then a note retried three times without its image");
	check(ps_test_page_version_count(0, &key, 0) == 2 &&
		  ps_test_page_version_count(0, &key, 1) == 5,
		  "every retried note copy exists before compaction");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_ALL, 2500),
		  "materializer cutoff above the second checkpoint");
	run_maintenance(64);
	check(ps_test_page_version_count(0, &key, 1) == 2,
		  "one copy of the in-flight note survives with the retained pair's note");
	{
		uint64_t version = 0;

		check(read_control_at(0, 1, 3000, &version) && version == 2800,
			  "the surviving in-flight note is still readable");
	}
	check(write_control(0, 3000, 2800) &&
		  reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_ALL, 3500),
		  "the image finally arrives and the cutoff moves past it");
	run_maintenance(64);
	{
		uint64_t version = 0;

		check(read_control_at(0, 0, 3000, &version) && version == 3000 &&
			  read_control_at(0, 1, 3000, &version) && version == 2800,
			  "the completed pair restores at its checkpoint");
		check(wal_floor(0) == 2800, "the WAL floor follows the completed pair");
	}
	close_store();
	remove_tree(store);
}

/* A WAL-only pin fences control images.  Dropping it must schedule the
 * control layers for pruning even when no layer-count threshold is crossed. */
static void
test_wal_only_pin_release_reschedules(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-walpin-XXXXXX";

	configure_core(1);
	compact_layers = 1;
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for WAL-only pin test");
	check(write_relation(0, 0, 900) && write_control(0, 1000, 800) &&
		  write_relation(0, 0, 1900) && write_control(0, 2000, 1800) &&
		  write_relation(0, 0, 2900) && write_control(0, 3000, 2800),
		  "write three checkpoints for the WAL-only pin test");
	check(reserve_pin(0, PS_RETENTION_OWNER_READER, 11, 1,
					  PS_RETENTION_RESOURCE_WAL, 2500) &&
		  reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_ALL, 3500),
		  "WAL-only reader below the third checkpoint");
	run_maintenance(64);
	check(wal_floor(0) == 1800,
		  "WAL-only pin keeps the checkpoint it restores");
	check(drop_pin(0, PS_RETENTION_OWNER_READER, 11, 1),
		  "WAL-only reader drops its pin");
	run_maintenance(64);
	check(wal_floor(0) == 2800,
		  "dropping the WAL-only pin reschedules control pruning");
	close_store();
	remove_tree(store);
}

/* An SLRU seed shipped at an older cutoff keeps the control image it
 * resolves its era from, across compaction and restart, while newer
 * unreferenced checkpoints are still retired. */
static void
test_slru_seed_keeps_its_control_image(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-seed-XXXXXX";
	PsKey seed = {0, 0, 7, 0, PS_KLASS_SLRU};
	unsigned char page[8192];

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for the SLRU seed test");
	check(write_relation(0, 0, 900) && write_control(0, 1000, 800) &&
		  write_relation(0, 0, 1900) && write_control(0, 2000, 1800) &&
		  write_relation(0, 0, 2900) && write_control(0, 3000, 2800),
		  "write three checkpoints before the seed");
	/* The consumer that captures a seed pins its cutoff first; the seed
	 * itself is retained by that pin and fences the control image. */
	check(reserve_pin(0, PS_RETENTION_OWNER_READER, 7, 1,
					  PS_RETENTION_RESOURCE_ALL, 2000),
		  "the seed's consumer pins the second checkpoint");
	memset(page, 0x77, sizeof(page));
	ps_lock_shard_wr(ps_shard_of(&seed));
	check(append_page(0, &seed, 0, page, 2000, NULL) == 0,
		  "ship an SLRU seed snapshot at the second checkpoint");
	ps_unlock_shard(ps_shard_of(&seed));
	check(ps_storage->sync() == 0, "sync the seed");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_ALL, 3500),
		  "materializer cutoff above every checkpoint");
	run_maintenance(64);
	{
		uint64_t version = 0;

		check(read_control_at(0, 0, 2000, &version) && version == 2000,
			  "the seed's control image survives compaction");
		check(wal_floor(0) == 1800,
			  "the WAL floor is bounded by the seed's checkpoint, not older ones");
	}
	close_store();
	configure_core(1);
	check(ps_core_open(store) == 0, "reopen the seeded store");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_ALL, 3600),
		  "advance the cutoff after restart");
	run_maintenance(64);
	{
		uint64_t version = 0;

		check(read_control_at(0, 0, 2000, &version) && version == 2000,
			  "recovery rebuilds the seed fence before pruning again");
	}
	close_store();
	remove_tree(store);
}

/* An artifact shipped at a cutoff that page compaction already passed, with
 * no fence at that cutoff, is refused: the control image it would resolve its
 * era from is gone, so registering it would only pin a dead era.  At or above
 * the frontier it is accepted as before. */
static void
test_late_artifact_below_frontier_is_refused(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-late-XXXXXX";
	PsKey seed = {0, 0, 7, 0, PS_KLASS_SLRU};
	PsKey snapshot = {0, 0, 9, 0, PS_KLASS_READER_SNAPSHOT};
	unsigned char page[8192];
	int rc_below, rc_snapshot_below, rc_at;

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for the late artifact test");
	check(write_relation(0, 0, 900) && write_control(0, 1000, 800) &&
		  write_relation(0, 0, 1900) && write_control(0, 2000, 1800) &&
		  write_relation(0, 0, 2900) && write_control(0, 3000, 2800),
		  "write three checkpoints");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_ALL, 3500),
		  "materializer cutoff above every checkpoint");
	run_maintenance(64);
	{
		uint64_t version = 0;

		check(!read_control_at(0, 0, 2000, &version),
			  "the second checkpoint's control image was retired");
	}
	memset(page, 0x77, sizeof(page));
	ps_lock_shard_wr(ps_shard_of(&seed));
	rc_below = append_page(0, &seed, 0, page, 2000, NULL);
	ps_unlock_shard(ps_shard_of(&seed));
	ps_lock_shard_wr(ps_shard_of(&snapshot));
	rc_snapshot_below = append_page(0, &snapshot, 0, page, 2000, NULL);
	ps_unlock_shard(ps_shard_of(&snapshot));
	check(rc_below != 0 && rc_snapshot_below != 0,
		  "an SLRU seed or reader snapshot at the retired cutoff is refused");
	check(ps_test_artifact_fence_count(0) == 0,
		  "a refused artifact registers no fence");
	ps_lock_shard_wr(ps_shard_of(&seed));
	rc_at = append_page(0, &seed, 0, page, 3500, NULL);
	ps_unlock_shard(ps_shard_of(&seed));
	check(rc_at == 0 && ps_storage->sync() == 0,
		  "an SLRU seed at the cutoff itself is accepted");
	close_store();
	remove_tree(store);
}

/* An artifact admitted below the frontier reserves its fence before the
 * bytes are written.  If the append then fails, the reservation is released
 * and no fence remains, so an abandoned cutoff does not pin a control era
 * until restart; a later successful append at the same cutoff fences it. */
static void
test_failed_artifact_append_releases_its_fence(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-release-XXXXXX";
	PsKey seed = {0, 0, 7, 0, PS_KLASS_SLRU};
	unsigned char page[8192];
	int rc;

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for the released fence test");
	check(write_relation(0, 0, 900) && write_control(0, 1000, 800) &&
		  write_relation(0, 0, 1900) && write_control(0, 2000, 1800) &&
		  write_relation(0, 0, 2900) && write_control(0, 3000, 2800),
		  "write three checkpoints for the released fence test");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_ALL, 3500),
		  "materializer cutoff above every checkpoint for the released fence test");
	run_maintenance(64);
	close_store();
	/* the next segment write fails: the seed is admitted but never lands */
	check(setenv("PAGESTORE_TEST_FAIL_SEG_WRITES", "1", 1) == 0,
		  "arm one failing segment write");
	configure_core(1);
	check(ps_core_open(store) == 0, "reopen with the failing write armed");
	memset(page, 0x77, sizeof(page));
	ps_lock_shard_wr(ps_shard_of(&seed));
	rc = append_page(0, &seed, 0, page, 3500, NULL);
	ps_unlock_shard(ps_shard_of(&seed));
	check(rc != 0, "the admitted seed append fails at the segment write");
	check(ps_test_artifact_fence_count(0) == 0,
		  "a failed artifact append leaves no fence behind");
	check(unsetenv("PAGESTORE_TEST_FAIL_SEG_WRITES") == 0,
		  "disarm the failing segment write");
	ps_lock_shard_wr(ps_shard_of(&seed));
	rc = append_page(0, &seed, 0, page, 3500, NULL);
	ps_unlock_shard(ps_shard_of(&seed));
	check(rc == 0 && ps_storage->sync() == 0 &&
		  ps_test_artifact_fence_count(0) == 1,
		  "the retried seed append lands and fences its cutoff");
	close_store();
	remove_tree(store);
}

/* A materializer pins WAL and the WAL index but no page history, at the redo
 * of its last durable restartpoint.  That pin is the operational page-history
 * cutoff: relation history and control checkpoints below it are retired with
 * no page-history owner at all, the newest checkpoint keeps its exact-redo
 * twin, later pins are refused below the frontier, and the cutoff survives a
 * restart. */
static void
test_materializer_pin_is_the_page_cutoff(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-marker-XXXXXX";
	PsKey rel = {1, 1, 1, 0, PS_KLASS_RELATION};
	uint64_t version = 0;

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for the materializer cutoff test");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_WAL |
					  PS_RETENTION_RESOURCE_WAL_INDEX, 500),
		  "the materializer registers at its first restart redo");
	check(write_relation(0, 0, 900) && write_checkpoint(0, 800, 1000) &&
		  write_relation(0, 0, 1900) && write_checkpoint(0, 1800, 2000) &&
		  write_relation(0, 0, 2900) && write_checkpoint(0, 2800, 3000),
		  "three checkpoints with exact-redo twins and relation history");
	run_maintenance(16);
	check(ps_test_page_version_count(0, &rel, 0) == 3 &&
		  read_control_at(0, 0, 1000, &version) && version == 1000,
		  "nothing is pruned while the materializer's restart redo is below it");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_WAL |
					  PS_RETENTION_RESOURCE_WAL_INDEX, 3400) &&
		  write_marker(0, 3450),
		  "the materializer advances its pin to a newer restart redo");
	run_maintenance(64);
	check(ps_test_page_version_count(0, &rel, 0) == 1,
		  "relation history below the pin is retired without a page owner");
	check(read_control_at(0, 0, 3000, &version) && version == 3000 &&
		  read_control_at(0, 0, 2800, &version) && version == 2800,
		  "the newest checkpoint keeps both its update image and its exact-redo twin");
	check(!read_control_at(0, 0, 2000, &version),
		  "older checkpoints are retired");
	check(wal_floor(0) == 2800, "the WAL floor follows the retained checkpoint");
	check(!reserve_pin(0, PS_RETENTION_OWNER_READER, 9, 1,
					   PS_RETENTION_RESOURCE_ALL, 1500),
		  "a page-history pin below the derived frontier is refused");
	check(reserve_pin(0, PS_RETENTION_OWNER_READER, 9, 2,
					  PS_RETENTION_RESOURCE_ALL, 3450),
		  "a page-history pin above the derived frontier is admitted");
	close_store();
	configure_core(1);
	check(ps_core_open(store) == 0, "reopen the store");
	run_maintenance(16);
	check(read_control_at(0, 0, 2800, &version) && version == 2800 &&
		  !read_control_at(0, 0, 2000, &version) && wal_floor(0) == 2800,
		  "the derived cutoff and the retained twin survive restart");
	close_store();
	remove_tree(store);
}

/* A direct-write compute pins nothing: the redo of its newest durable
 * checkpoint note is the cutoff, and a writer's notes are ignored while a
 * materializer owns the timeline. */
static void
test_checkpoint_note_is_the_page_cutoff(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-note-XXXXXX";
	PsKey rel = {1, 1, 1, 0, PS_KLASS_RELATION};
	uint64_t version = 0;

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for the note cutoff test");
	check(write_relation(0, 0, 900) && write_checkpoint(0, 800, 1000) &&
		  write_relation(0, 0, 1900) && write_checkpoint(0, 1800, 2000) &&
		  write_relation(0, 0, 2900) && write_checkpoint(0, 2800, 3000),
		  "three checkpoints from a direct-write compute");
	run_maintenance(64);
	check(ps_test_page_version_count(0, &rel, 0) == 2,
		  "history below the newest checkpoint redo is retired, the rest kept");
	check(read_control_at(0, 0, 2800, &version) && version == 2800 &&
		  read_control_at(0, 0, 3000, &version) && version == 3000 &&
		  !read_control_at(0, 0, 2000, &version),
		  "the newest checkpoint and its twin survive, older ones are retired");
	check(wal_floor(0) == 2800, "the WAL floor follows the newest checkpoint");
	close_store();
	remove_tree(store);

	/* With a materializer owner present, the writer's newer checkpoint notes
	 * do not move the cutoff ahead of materialization. */
	configure_core(1);
	strcpy(store, "pagestore-control-prune-note-XXXXXX");
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for the materializer-owned note test");
	check(write_relation(0, 0, 900) && write_checkpoint(0, 800, 1000) &&
		  write_relation(0, 0, 1900) && write_checkpoint(0, 1800, 2000) &&
		  reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_WAL |
					  PS_RETENTION_RESOURCE_WAL_INDEX, 1500),
		  "a materializer owns the timeline while the writer checkpoints ahead");
	run_maintenance(64);
	check(ps_test_page_version_count(0, &rel, 0) == 2 &&
		  read_control_at(0, 0, 1000, &version) && version == 1000,
		  "writer checkpoint notes establish no cutoff on a materializer-fed timeline");
	close_store();
	remove_tree(store);
}

/* An object of any class, written as the backend's obj_write would. */
static int
write_object(uint32_t timeline, uint32_t klass, uint32_t object,
			 uint32_t block, uint64_t version, unsigned char tag)
{
	PsKey key = {0, 0, object, 0, klass};
	unsigned char page[8192];
	int rc;

	memset(page, tag, sizeof(page));
	memcpy(page, &version, sizeof(version));
	ps_lock_shard_wr(ps_shard_of(&key));
	rc = append_page(timeline, &key, block, page, version, NULL);
	ps_unlock_shard(ps_shard_of(&key));
	return rc == 0 && ps_storage->sync() == 0;
}

/* Resolved version of an object at or below lsn, or 0 when none is left. */
static uint64_t
object_version_at(uint32_t timeline, uint32_t klass, uint32_t object,
				  uint32_t block, uint64_t lsn)
{
	PsKey key = {0, 0, object, 0, klass};
	unsigned char page[8192];
	uint64_t version = 0;
	int rc;

	ps_lifecycle_read_lock();
	ps_lock_shard_rd(ps_shard_of(&key));
	rc = read_resolve(timeline, &key, block, lsn, 0, page, NULL);
	ps_unlock_shard(ps_shard_of(&key));
	ps_lifecycle_read_unlock();
	if (rc != 1)
		return 0;
	memcpy(&version, page, sizeof(version));
	return version;
}

/* SLRU seeds are replay bases and reader snapshots exact-horizon artifacts,
 * consumed as-of a horizon their consumer pinned or a branch forked at.  Below
 * the floor they survive as the newest version at or below such a fence; a
 * retired artifact also releases the control era it fenced, and a dropped pin
 * retires the artifacts only it protected. */
static void
test_bounded_reader_artifact_reclaim(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-reader-artifact-bounded-XXXXXX";
	uint64_t before;
	int ok;

	configure_core(1);
	segment_gc_enabled = 0;
	compact_layers = 1000;
	ok = test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
			PS_RETENTION_RESOURCE_WAL | PS_RETENTION_RESOURCE_WAL_INDEX, 500) &&
		write_checkpoint(0, 800, 1000) && write_checkpoint(0, 1800, 2000) &&
		write_checkpoint(0, 2800, 3000) &&
		reserve_pin(0, PS_RETENTION_OWNER_READER, 9, 1, PS_RETENTION_RESOURCE_ALL, 1500) &&
		write_object(0, PS_KLASS_SLRU, 7, 0, 1500, 0x71) &&
		write_object(0, PS_KLASS_SLRU, 7, 1, 1500, 0x72) &&
		write_object(0, PS_KLASS_SLRU, 7, 0, 2500, 0x74) &&
		write_object(0, PS_KLASS_READER_SNAPSHOT, 9, 0, 1500, 0x73) &&
		write_object(0, PS_KLASS_READER_SNAPSHOT, 10, 0, 1500, 0x77) &&
		write_object(0, PS_KLASS_READER_SNAPSHOT, 9, 0, 2500, 0x76) &&
		create_branch(1, 0, 2500) &&
		reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
			PS_RETENTION_RESOURCE_WAL | PS_RETENTION_RESOURCE_WAL_INDEX, 3400);
	for (uint32_t block = 1; block <= 70 && ok; block++)
		ok = write_relation(0, block, 3500 + block);
	check(ok, "prepare old reader artifacts and a retained branch");
	before = ps_test_bounded_prune_published_count();
	ps_test_set_legacy_record_limit(2);
	compact_layers = 1;
	for (int i = 0; i < 8; i++)
		(void) ps_core_maintenance();
	check(object_version_at(0, PS_KLASS_READER_SNAPSHOT, 9, 0, 1500) == 1500 &&
		  object_version_at(0, PS_KLASS_SLRU, 7, 0, 1500) == 1500 &&
		  ps_test_artifact_fence_count(0) == 2,
		  "bounded maintenance retains an artifact protected by a reader pin");
	check(drop_pin(0, PS_RETENTION_OWNER_READER, 9, 1), "release old reader pin");
	for (int i = 0; i < 50 && ps_test_artifact_fence_count(0) > 1; i++)
		(void) ps_core_maintenance();
	check(ps_test_bounded_prune_published_count() > before &&
		  object_version_at(0, PS_KLASS_READER_SNAPSHOT, 9, 0, 1500) == 0 &&
		  object_version_at(0, PS_KLASS_READER_SNAPSHOT, 10, 0, 1500) == 0 &&
		  object_version_at(0, PS_KLASS_READER_SNAPSHOT, 9, 0, 2500) == 2500 &&
		  object_version_at(0, PS_KLASS_SLRU, 7, 0, 1500) == 0 &&
		  object_version_at(0, PS_KLASS_SLRU, 7, 1, 1500) == 0 &&
		  object_version_at(0, PS_KLASS_SLRU, 7, 0, 2500) == 2500 &&
		  ps_test_artifact_fence_count(0) == 1,
		  "bounded maintenance releases the oldest reader-artifact fence");
	ps_test_set_legacy_record_limit(0);
	close_store();
	check(ps_core_open(store) == 0 &&
		  object_version_at(0, PS_KLASS_READER_SNAPSHOT, 9, 0, 1500) == 0 &&
		  object_version_at(0, PS_KLASS_READER_SNAPSHOT, 9, 0, 2500) == 2500 &&
		  object_version_at(0, PS_KLASS_SLRU, 7, 1, 1500) == 0 &&
		  object_version_at(0, PS_KLASS_SLRU, 7, 0, 2500) == 2500 &&
		  ps_test_artifact_fence_count(0) == 1,
		  "reader-artifact pruning and branch retention survive restart");
	close_store();
	remove_tree(store);
}

static void
test_bounded_artifact_crash(const char *fault)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-artifact-crash-XXXXXX";
	char control[TEST_TEMP_PATH_MAX] = "pagestore-artifact-fault-XXXXXX";
	char arm[TEST_TEMP_PATH_MAX + 16];
	FILE *file;
	pid_t child;
	int status = 0, ok;
	int retired = strcmp(fault, "page_gc.after_mark_delete") == 0;

	configure_core(1);
	segment_gc_enabled = 0;
	compact_layers = 1000;
	ok = test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0 &&
		reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
			PS_RETENTION_RESOURCE_WAL | PS_RETENTION_RESOURCE_WAL_INDEX, 500) &&
		write_checkpoint(0, 800, 1000) && write_checkpoint(0, 1800, 2000) &&
		write_checkpoint(0, 2800, 3000) &&
		reserve_pin(0, PS_RETENTION_OWNER_READER, 9, 1, PS_RETENTION_RESOURCE_ALL, 1500) &&
		write_object(0, PS_KLASS_READER_SNAPSHOT, 9, 0, 1500, 0x73) &&
		write_object(0, PS_KLASS_READER_SNAPSHOT, 9, 0, 2500, 0x76) &&
		create_branch(1, 0, 2500) &&
		reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
			PS_RETENTION_RESOURCE_WAL | PS_RETENTION_RESOURCE_WAL_INDEX, 3400) &&
		drop_pin(0, PS_RETENTION_OWNER_READER, 9, 1);
	for (uint32_t block = 1; block <= 70 && ok; block++)
		ok = write_relation(0, block, 3500 + block);
	close_store();
	if (!test_mkdtemp(control, sizeof(control)) ||
		snprintf(arm, sizeof(arm), "%s/arm", control) >= (int) sizeof(arm) ||
		(file = fopen(arm, "w")) == NULL)
	{
		check(0, "prepare artifact crash fault");
		remove_tree(store);
		return;
	}
	fclose(file);
	child = fork();
	if (child == 0)
	{
		if (!ok || setenv("PAGESTORE_TEST_FAULT_NAME", fault, 1) != 0 ||
			setenv("PAGESTORE_TEST_FAULT_ACTION", "crash", 1) != 0 ||
			setenv("PAGESTORE_TEST_FAULT_HIT", "1", 1) != 0 ||
			setenv("PAGESTORE_TEST_FAULT_DIR", control, 1) != 0 ||
			ps_fault_init(store) != 0 || ps_core_open(store) != 0)
			_exit(91);
		ps_test_set_legacy_record_limit(2);
		compact_layers = 1;
		run_maintenance(100);
		_exit(92);
	}
	check(child > 0 && waitpid(child, &status, 0) == child &&
		  WIFEXITED(status) && WEXITSTATUS(status) == PS_FAULT_CRASH_EXIT,
		  "artifact pruning reaches the requested crash boundary");
	check(ps_core_open(store) == 0 &&
		  object_version_at(0, PS_KLASS_READER_SNAPSHOT, 9, 0, 2500) == 2500 &&
		  object_version_at(1, PS_KLASS_READER_SNAPSHOT, 9, 0, UINT64_MAX) == 2500 &&
		  ps_test_artifact_fence_count(0) == (retired ? 1u : 2u),
		  "artifact crash replays a complete source set and keeps the branch view");
	close_store();
	remove_tree(store);
	remove_tree(control);
}

static void
test_stale_artifacts_are_retired(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-artifact-XXXXXX";
	PsKey rel = {1, 1, 1, 0, PS_KLASS_RELATION};
	PsKey seed7 = {0, 0, 7, 0, PS_KLASS_SLRU};

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for the artifact retention test");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_WAL |
					  PS_RETENTION_RESOURCE_WAL_INDEX, 500),
		  "a materializer owns the timeline");
	check(write_relation(0, 0, 900) && write_checkpoint(0, 800, 1000) &&
		  write_relation(0, 0, 1900) && write_checkpoint(0, 1800, 2000) &&
		  write_relation(0, 0, 2900) && write_checkpoint(0, 2800, 3000),
		  "three checkpoints for the artifact retention test");
	check(reserve_pin(0, PS_RETENTION_OWNER_READER, 9, 1,
					  PS_RETENTION_RESOURCE_ALL, 1500),
		  "a reader pins the cutoff it captures its artifacts at");
	check(reserve_pin(0, PS_RETENTION_OWNER_READER, 10, 1,
					  PS_RETENTION_RESOURCE_ALL, 1500),
		  "a second reader pins the same cutoff and captures nothing later");
	check(write_object(0, PS_KLASS_SLRU, 7, 0, 1500, 0x71) &&
		  write_object(0, PS_KLASS_SLRU, 7, 1, 1500, 0x72) &&
		  write_object(0, PS_KLASS_READER_SNAPSHOT, 9, 0, 1500, 0x73) &&
		  write_object(0, PS_KLASS_SLRU, 7, 0, 2500, 0x74) &&
		  write_object(0, PS_KLASS_SLRU, 7, 0, 2500, 0x75) &&
		  write_object(0, PS_KLASS_READER_SNAPSHOT, 9, 0, 2500, 0x76) &&
		  write_object(0, PS_KLASS_READER_SNAPSHOT, 10, 0, 1500, 0x77),
		  "artifacts at the reader's cutoff and at a branch base (with a retry)");
	check(create_branch(1, 0, 2500), "a branch forks at the second cutoff");
	check(ps_test_artifact_fence_count(0) == 2,
		  "both artifact cutoffs fence control images before compaction");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_WAL |
					  PS_RETENTION_RESOURCE_WAL_INDEX, 3400),
		  "the materializer moves its restart redo above every artifact");
	run_maintenance(64);
	/* The reader's pin is the floor, so everything at or above it stays,
	 * retried copies included. */
	check(object_version_at(0, PS_KLASS_SLRU, 7, 0, 1500) == 1500 &&
		  object_version_at(0, PS_KLASS_READER_SNAPSHOT, 9, 0, 1500) == 1500 &&
		  object_version_at(0, PS_KLASS_READER_SNAPSHOT, 10, 0, 1500) == 1500 &&
		  object_version_at(0, PS_KLASS_SLRU, 7, 0, 2500) == 2500 &&
		  ps_test_page_version_count(0, &seed7, 0) == 3 &&
		  ps_test_artifact_fence_count(0) == 2,
		  "artifacts at and above the reader's pin survive");
	check(drop_pin(0, PS_RETENTION_OWNER_READER, 9, 1) &&
		  drop_pin(0, PS_RETENTION_OWNER_READER, 10, 1),
		  "the readers release their pins");
	run_maintenance(64);
	/* Only the branch's fork point remains below the floor.  A consumer at
	 * that fork reads the seed at exactly the newest generation at or below
	 * it, 2500; the object's 1500 generation serves nobody any more, so both
	 * pages of it are retired, including the page that has no 2500 copy (it
	 * is absent at 2500, and its 1500 copy cannot stand in), and only the
	 * 2500 cutoff still fences control images. */
	check(object_version_at(0, PS_KLASS_SLRU, 7, 0, 1500) == 0 &&
		  object_version_at(0, PS_KLASS_READER_SNAPSHOT, 9, 0, 1500) == 0,
		  "a dropped pin retires the artifacts it protected below the floor");
	check(object_version_at(0, PS_KLASS_SLRU, 7, 1, 1500) == 0,
		  "a seed page missing from the newer generation at the fork is not kept");
	/* The second reader's snapshot has no later generation, so the branch's
	 * fork point is the newest horizon above it.  A snapshot is read at
	 * exactly the horizon it was captured for, and no fence names 1500 any
	 * more, so the fork above it must not keep it the way it keeps a seed. */
	check(object_version_at(0, PS_KLASS_READER_SNAPSHOT, 10, 0, 1500) == 0,
		  "a snapshot with no fence at its own horizon is retired, not held by a fence above it");
	check(object_version_at(0, PS_KLASS_SLRU, 7, 0, 2500) == 2500 &&
		  object_version_at(0, PS_KLASS_READER_SNAPSHOT, 9, 0, 2500) == 2500 &&
		  ps_test_page_version_count(0, &seed7, 0) == 1,
		  "artifacts at a live branch's fork point survive, one copy per cutoff");
	check(ps_test_artifact_fence_count(0) == 1,
		  "only the cutoff with a surviving generation still fences control images");
	check(ps_test_page_version_count(0, &rel, 0) == 2,
		  "relation history keeps the branch's base and the newest version");
	close_store();
	configure_core(1);
	check(ps_core_open(store) == 0, "reopen the store after artifact pruning");
	check(object_version_at(0, PS_KLASS_SLRU, 7, 0, 1500) == 0 &&
		  object_version_at(0, PS_KLASS_SLRU, 7, 0, 2500) == 2500 &&
		  object_version_at(0, PS_KLASS_SLRU, 7, 1, 1500) == 0 &&
		  ps_test_artifact_fence_count(0) == 1,
		  "retired artifacts stay retired and the surviving bases persist across restart");
	close_store();
	remove_tree(store);
}

/* The live SLRU mirror, its truncation tombstones, and the visibility
 * watermark are read as-of a horizon like relation pages, so they keep the
 * newest version at or below every fence and the floor, and everything above
 * the floor. */
static void
test_live_slru_mirror_follows_page_history(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-slrulive-XXXXXX";
	PsKey live = {0, 0, 7, 0, PS_KLASS_SLRU_LIVE};
	PsKey tomb = {0, 0, 7, 0, PS_KLASS_SLRU_TOMB};
	PsKey wm = {0, 0, 0, 0, PS_KLASS_SLRU_WM};

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for the live SLRU retention test");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_WAL |
					  PS_RETENTION_RESOURCE_WAL_INDEX, 500),
		  "a materializer owns the live-mirror timeline");
	check(write_object(0, PS_KLASS_SLRU_LIVE, 7, 0, 1000, 0x11) &&
		  write_object(0, PS_KLASS_SLRU_WM, 0, 0, 1100, 0x12) &&
		  write_object(0, PS_KLASS_SLRU_TOMB, 7, 0, 1200, 0x13) &&
		  write_object(0, PS_KLASS_SLRU_LIVE, 7, 0, 2000, 0x14) &&
		  write_object(0, PS_KLASS_SLRU_WM, 0, 0, 2100, 0x15) &&
		  write_object(0, PS_KLASS_SLRU_TOMB, 7, 0, 2200, 0x16) &&
		  write_object(0, PS_KLASS_SLRU_LIVE, 7, 0, 3000, 0x17) &&
		  write_object(0, PS_KLASS_SLRU_WM, 0, 0, 3100, 0x18),
		  "three generations of live mirror, tombstone, and watermark");
	check(create_branch(1, 0, 1500), "a branch forks inside the history");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_WAL |
					  PS_RETENTION_RESOURCE_WAL_INDEX, 3500),
		  "the materializer's restart redo passes the whole history");
	run_maintenance(64);
	check(ps_test_page_version_count(0, &live, 0) == 2 &&
		  object_version_at(0, PS_KLASS_SLRU_LIVE, 7, 0, 1500) == 1000 &&
		  object_version_at(0, PS_KLASS_SLRU_LIVE, 7, 0, 3500) == 3000,
		  "the live mirror keeps the branch's version and the newest one");
	check(ps_test_page_version_count(0, &tomb, 0) == 2 &&
		  object_version_at(0, PS_KLASS_SLRU_TOMB, 7, 0, 1500) == 1200 &&
		  object_version_at(0, PS_KLASS_SLRU_TOMB, 7, 0, 3500) == 2200,
		  "tombstones keep the branch's version and the newest one");
	check(ps_test_page_version_count(0, &wm, 0) == 2 &&
		  object_version_at(0, PS_KLASS_SLRU_WM, 0, 0, 1500) == 1100 &&
		  object_version_at(0, PS_KLASS_SLRU_WM, 0, 0, 3500) == 3100,
		  "the watermark keeps the branch's version and the newest one");
	close_store();
	remove_tree(store);
}

/*
 * A shutdown checkpoint writes a record-less DB_SHUTDOWNING state image at
 * the future checkpoint record's start LSN, then the completed checkpoint
 * publishes its exact-redo twin at that same LSN under a later admission
 * sequence.  Compaction must keep the twin: the two images share a version,
 * and only the exact (lsn, admission_seq) tuple is authoritative.  A stale
 * pre-checkpoint image surviving as the sole version makes
 * pagestore_branch_checkpoint() reject the writer's checkpoint.
 */
static void
test_same_version_twin_supersedes_pre_checkpoint_image(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-twin-XXXXXX";
	PsKey key = control_key();
	unsigned char page[8192];
	uint64_t version = 0;
	const uint64_t redo = 3000;
	const uint64_t update = 3200;
	const uint64_t prev_redo = 2800;

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for the exact-redo twin test");

	/* The pre-checkpoint state image: its note names the previous
	 * checkpoint's redo and its image carries that identity. */
	ps_lock_shard_wr(ps_shard_of(&key));
	memset(page, 0, sizeof(page));
	memcpy(page, &prev_redo, sizeof(prev_redo));
	check(append_page(0, &key, PS_REDO_NOTE_BLOCK, page, redo, NULL) == 0,
		  "pre-checkpoint note at the future redo");
	memset(page, 0, sizeof(page));
	memcpy(page, &prev_redo, sizeof(prev_redo));
	check(append_page(0, &key, PS_CONTROL_IMAGE_BLOCK, page, redo, NULL) == 0,
		  "pre-checkpoint image at the future redo");
	ps_unlock_shard(ps_shard_of(&key));
	check(ps_storage->sync() == 0, "sync the pre-checkpoint image");

	/* The completed checkpoint then publishes its exact-redo twin at the
	 * same version, under a later admission sequence. */
	check(write_checkpoint(0, redo, update),
		  "checkpoint with an exact-redo twin at the same redo");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_ALL, redo - 1),
		  "materializer cutoff below the checkpoint");
	run_maintenance(64);
	check(read_control_at(0, PS_CONTROL_IMAGE_BLOCK, redo, &version) &&
		  version == redo,
		  "the exact-redo twin, not the pre-checkpoint image, is restorable");
	check(read_control_at(0, PS_REDO_NOTE_BLOCK, redo, &version) &&
		  version == redo,
		  "the twin's redo note is the one retained");
	close_store();
	remove_tree(store);
}

/* Independently versioned control blocks (materializer marker, checkpoints)
 * keep their own newest visible version, whether or not their LSNs coincide
 * with image versions the pair plan drops. */
static void
test_independent_blocks_keep_their_newest(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-control-prune-marker-XXXXXX";
	PsKey key = control_key();
	unsigned char page[8192];

	configure_core(1);
	check(test_mkdtemp(store, sizeof(store)) != NULL && ps_core_open(store) == 0,
		  "open store for the marker test");
	check(write_relation(0, 0, 900) && write_control(0, 1000, 800) &&
		  write_relation(0, 0, 1900) && write_control(0, 2000, 1800) &&
		  write_relation(0, 0, 2900) && write_control(0, 3000, 2800),
		  "write three checkpoints for the marker test");
	ps_lock_shard_wr(ps_shard_of(&key));
	for (uint64_t version = 1000; version <= 3000; version += 500)
	{
		memset(page, 0, sizeof(page));
		memcpy(page, &version, sizeof(version));
		check(append_page(0, &key, 3, page, version, NULL) == 0,
			  "write a materializer marker version");
	}
	ps_unlock_shard(ps_shard_of(&key));
	check(ps_storage->sync() == 0, "sync the markers");
	check(ps_test_page_version_count(0, &key, 3) == 5,
		  "five marker versions before compaction");
	check(reserve_pin(0, PS_RETENTION_OWNER_MATERIALIZER, 1, 1,
					  PS_RETENTION_RESOURCE_ALL, 3500),
		  "materializer cutoff above every marker");
	run_maintenance(64);
	check(ps_test_page_version_count(0, &key, 3) == 1,
		  "only the newest marker survives the cutoff");
	{
		uint64_t version = 0;

		check(read_control_at(0, 3, 3500, &version) && version == 3000,
			  "the newest marker is the one retained");
		check(read_control_at(0, 0, 3500, &version) && version == 3000,
			  "the image plan is unaffected by the marker block");
	}
	close_store();
	remove_tree(store);
}

static uint32_t compact_test_reads;
static bool compact_test_fail_bulk;
static bool compact_test_admit;
static int compact_test_admit_ok;

static int
compact_counted_read(const PsLayerDesc *layer, uint64_t off, void *buf, uint32_t len)
{
	compact_test_reads++;
	if (compact_test_admit)
	{
		compact_test_admit = false;
		compact_test_admit_ok = write_relation(0, 2, 3000);
	}
	if (compact_test_fail_bulk && len > page_size)
		return -1;
	return PsLayerStoreLocal.read_layer_block(layer, off, buf, len);
}

static void
test_compaction_source_read_batch(void)
{
	char store[TEST_TEMP_PATH_MAX] = "pagestore-compact-read-XXXXXX";
	PsLayerStore counted = PsLayerStoreLocal;
	PsImgRec recs[32] = {0};
	unsigned char pages[32][8192];
	unsigned char *out = malloc(sizeof(pages));
	PsLayerDesc layer;
	PsKey key = {1, 1, 31000, 0, PS_KLASS_RELATION};
	int rc;

	configure_core(0);
	if (out == NULL || test_mkdtemp(store, sizeof(store)) == NULL || ps_core_open(store) != 0)
	{
		check(0, "open compaction source-read fixture");
		free(out);
		return;
	}
	for (uint32_t i = 0; i < 32; i++)
	{
		memset(pages[i], (int) i, sizeof(pages[i]));
		recs[i] = (PsImgRec) {.key = key, .block = i, .lsn = 100, .page = pages[i]};
	}
	rc = ps_image_layer_write(31000, 0, recs, 32, page_size, &layer);
	check(rc == 0, "create contiguous compaction source layer");
	if (rc != 0)
	{
		close_store();
		remove_tree(store);
		free(out);
		return;
	}
	counted.read_layer_block = compact_counted_read;
	ps_layer_store = &counted;
	compact_test_reads = 0;
	compact_test_fail_bulk = false;
	rc = ps_test_compact_read_batch(&layer, 32, out, 0);
	check(rc == 0 && memcmp(out, pages, sizeof(pages)) == 0 && compact_test_reads == 1,
		  "adjacent compaction pages share a verified source read");
	compact_test_reads = 0;
	compact_test_fail_bulk = true;
	rc = ps_test_compact_read_batch(&layer, 32, out, 0);
	check(rc == 0 && memcmp(out, pages, sizeof(pages)) == 0 && compact_test_reads >= 32,
		  "failed bulk reads fall back to individual source reads");
	compact_test_reads = 0;
	compact_test_fail_bulk = false;
	compact_test_admit = true;
	compact_test_admit_ok = 0;
	memset(out, 0xff, sizeof(pages));
	rc = ps_test_compact_read_batch(&layer, 32, out, 1);
	check(rc == -1 && compact_test_admit_ok && compact_test_reads == 1 &&
		  memcmp(out, pages[0], page_size) == 0 && out[page_size] == 0xff,
		  "stale compaction stops before reading the next cached page");
	ps_layer_store = &PsLayerStoreLocal;
	close_store();
	remove_tree(store);
	free(out);
}

int
main(int argc, char **argv)
{
	if (argc == 2 && strcmp(argv[1], "--retention-timeout") == 0)
	{
		test_large_branch_fallback_allows_retention();
		fprintf(stderr, "%d checks, %d failures\n", checks, failed);
		return failed != 0;
	}
	if (argc == 2 && strcmp(argv[1], "--artifact-crash") == 0)
	{
		test_bounded_artifact_crash("page_prune.after_frontier");
		test_bounded_artifact_crash("page_compaction.after_publish");
		test_bounded_artifact_crash("page_gc.after_mark_delete");
		fprintf(stderr, "%d checks, %d failures\n", checks, failed);
		return failed != 0;
	}
	test_parallel_recovery_rejects_corrupt_layer();
	test_nonzero_floor_bounded_plan(0);
	test_nonzero_floor_bounded_plan(1);
	test_nonzero_bounded_plan_conflict(0);
	test_nonzero_bounded_plan_conflict(1);
	test_nonzero_bounded_plan_conflict(2);
	test_bounded_prune_conflict(0);
	test_bounded_prune_conflict(1);
	test_bounded_prune_conflict(2);
	test_bounded_prune_conflict(3);
	test_bounded_prune_conflict(4);
	test_bounded_prune_interrupted_retirement();
	test_bounded_prune_crash("page_prune.after_frontier");
	test_bounded_prune_crash("page_compaction.after_publish");
	test_bounded_prune_crash("page_gc.after_mark_delete");
	test_segment_gc_does_not_starve_compaction();
	test_segment_gc_batch_compaction_turns();
	test_bounded_compaction_maintenance();
	test_bounded_isolated_compaction(0);
	test_bounded_isolated_compaction(1);
	test_isolated_compaction_crash("page_compaction.after_publish");
	test_isolated_compaction_crash("page_gc.after_mark_delete");
	test_isolated_compaction_late_candidate();
	test_isolated_compaction_resumes_search(0, 0);
	test_isolated_compaction_resumes_search(1, 0);
	test_isolated_compaction_resumes_search(0, 1);
	test_isolated_search_exhausted_progress();
	test_legacy_budget_rechecks_new_layer();
	test_legacy_output_budget_fairness();
	test_busy_parent_does_not_starve_branch_compaction();
	test_legacy_budget_retries_small_bounded(0);
	test_legacy_budget_retries_small_bounded(1);
	test_large_newest_suffix_selection();
	test_bounded_overlapping_suffix(0);
	test_bounded_overlapping_suffix(1);
	test_mixed_control_suffix_merge();
	test_large_overlap_suffix_gets_early_turn();
	test_large_suffix_merges_when_pruning_cannot_progress();
	test_isolated_bounded_pruning();
	test_bounded_control_group_branch_and_twins();
	test_isolated_pruning_branch_view();
	test_isolated_pruning_concurrent_change(0);
	test_isolated_pruning_concurrent_change(1);
	test_isolated_pruning_crash("page_prune.after_frontier");
	test_isolated_pruning_crash("page_compaction.after_publish");
	test_isolated_pruning_crash("page_gc.after_mark_delete");
	test_bounded_shared_payload_capacity_fallback();
	test_bounded_prune_multiple_outputs(0);
	test_bounded_prune_multiple_outputs(1);
	test_bounded_prune_multiple_outputs(2);
	test_bounded_prune_index_batches(0);
	test_bounded_prune_index_batches(1);
	test_bounded_prune_index_batches(2);
	test_hot_page_prune_batches(0);
	test_hot_page_prune_batches(1);
	test_hot_page_prune_batches(2);
	test_long_chain_prune_snapshot(0);
	test_long_chain_prune_snapshot(1);
	test_long_chain_prune_snapshot(2);
	test_long_chain_prune_snapshot(3);
	test_long_chain_prune_snapshot(4);
	test_long_chain_prune_snapshot(5);
	test_isolated_pruning_long_chain();
	test_prune_snapshot_conflict_churn();
	test_prune_abandon_conflict(0);
	test_prune_abandon_conflict(1);
	test_prune_abandon_conflict(2);
	test_prune_abandon_provider_gate();
	test_partial_output_conflict_churn();
	test_partial_output_abandon_crash();
	test_bounded_compaction_concurrent_write(0);
	test_bounded_compaction_concurrent_write(1);
	test_bounded_newer_layer_crash();
	test_bounded_compaction_concurrent_memtable_write(0);
	test_bounded_compaction_concurrent_memtable_write(1);
	test_compaction_gather_rejects_concurrent_change(0);
	test_compaction_gather_rejects_concurrent_change(1);
	test_staged_compaction_rejects_concurrent_write(1);
	test_staged_compaction_rejects_concurrent_write(2);
	test_staged_compaction_rejects_new_retention_pin();
	test_staged_compaction_rejects_remote_transition();
	test_staged_compaction_preserves_pinned_reader();
	test_staged_compaction_makes_progress_after_conflicts();
	test_compaction_source_read_batch();
	check(ps_test_control_fence_selections() == 0, "cached control fence selections match the original planner");
	check(ps_test_control_note_decisions(28209) == 0,
		  "large control-note snapshot matches global retention decisions and retains unknown versions");
	test_floor_retires_older_checkpoints();
	test_note_identity_trailer();
	test_reader_pin_retains_its_checkpoint();
	test_branch_cap_retains_its_checkpoint();
	test_split_pair_is_never_unnoted();
	test_retry_copies_collapse();
	test_in_flight_note_retries_collapse();
	test_wal_only_pin_release_reschedules();
	test_slru_seed_keeps_its_control_image();
	test_late_artifact_below_frontier_is_refused();
	test_failed_artifact_append_releases_its_fence();
	test_materializer_pin_is_the_page_cutoff();
	test_checkpoint_note_is_the_page_cutoff();
	test_stale_artifacts_are_retired();
	test_bounded_reader_artifact_reclaim();
	test_live_slru_mirror_follows_page_history();
	test_same_version_twin_supersedes_pre_checkpoint_image();
	test_independent_blocks_keep_their_newest();
	fprintf(stderr, "%d checks, %d failures\n", checks, failed);
	return failed != 0;
}
