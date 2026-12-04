/* Explicit, finite WAL vacuum requests to the daemon's maintenance owner. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "pagestore_ipc.h"
#include "pagestore_shm.h"

static uint64_t
now_ns(void)
{
	struct timespec now;

	if (clock_gettime(CLOCK_MONOTONIC, &now) != 0)
	{
		perror("pagestore_vacuum: clock_gettime");
		exit(1);
	}
	return (uint64_t) now.tv_sec * UINT64_C(1000000000) + now.tv_nsec;
}

static void
print_blockers(PsShmHeader *hdr)
{
	static const char *names[] = {
		"none", "queued", "deferred", "incomplete", "checkpoint",
		"exact_redo", "pin", "branch", "artifact", "retired"
	};
	int first = 1;

	printf(",\"control_blockers\":[");
	for (uint32_t tl = 0; tl < PS_INSPECTION_MAX_TIMELINES; tl++)
	{
		PsControlRetirementStatus *b = &hdr->control_retirement[tl];
		uint64_t seq = ps_load_acquire_u64(&b->seq);
		uint64_t note = ps_load_acquire_u64(&b->note_lsn);
		uint32_t reason = ps_load_acquire(&b->reason);

		if ((seq & 1) != 0 || seq != ps_load_acquire_u64(&b->seq) ||
			reason == PS_CONTROL_RETIRE_NONE || reason == PS_CONTROL_RETIRE_RETIRED)
			continue;
		printf("%s{\"wal_timeline\":%u,\"note_lsn\":%" PRIu64
			   ",\"reason\":\"%s\"}", first ? "" : ",", tl, note,
			   reason < sizeof(names) / sizeof(names[0]) ? names[reason] : "unknown");
		first = 0;
	}
	printf("]");
}

/* Counters are independent process-lifetime observations. */
static void
print_status(PsShmHeader *hdr, uint64_t ticket)
{
	PsWalVacuum *v = &hdr->wal_vacuum;

	printf("{\"ticket\":%" PRIu64 ",\"requested\":%" PRIu64
		   ",\"completed\":%" PRIu64 ",\"passes\":%" PRIu64
		   ",\"manual_passes\":%" PRIu64 ",\"prefix_reclaims\":%" PRIu64
		   ",\"frontier_advance_bytes\":%" PRIu64 ",\"control_turns\":%" PRIu64
		   ",\"no_progress_passes\":%" PRIu64 ",\"last_result\":%" PRIu64,
		   ticket, ps_load_acquire_u64(&v->requested),
		   ps_load_acquire_u64(&v->completed), ps_load_acquire_u64(&v->passes),
		   ps_load_acquire_u64(&v->manual_passes),
		   ps_load_acquire_u64(&v->prefix_reclaims),
		   ps_load_acquire_u64(&v->frontier_advance_bytes),
		   ps_load_acquire_u64(&v->control_turns),
		   ps_load_acquire_u64(&v->no_progress_passes),
		   ps_load_acquire_u64(&v->last_result));
	print_blockers(hdr);
	printf("}\n");
}

int
main(int argc, char **argv)
{
	const char *name = NULL;
	int status_only = 0;
	unsigned long wait_seconds = 60;
	int fd;
	void *shm;
	PsShmHeader *hdr;
	struct stat st;
	uint64_t instance, ticket = 0, deadline;
	int rc = 1;

	if (argc == 3 || argc == 4 || argc == 5)
	{
		if (strcmp(argv[1], "--shm") == 0)
			name = argv[2];
		if (argc == 4)
		{
			if (strcmp(argv[3], "--status") != 0)
				name = NULL;
			status_only = 1;
		}
		if (argc == 5)
		{
			char *end;

			errno = 0;
			wait_seconds = strtoul(argv[4], &end, 10);
			if (strcmp(argv[3], "--wait-seconds") != 0 ||
				argv[4][0] < '0' || argv[4][0] > '9' || *end != '\0' ||
				errno != 0 || wait_seconds == 0 || wait_seconds > 3600)
				name = NULL;
		}
	}
	if (name == NULL)
	{
		fprintf(stderr, "usage: %s --shm NAME [--status | --wait-seconds 1..3600]\n", argv[0]);
		return 2;
	}
	fd = ps_shm_open(name, status_only ? O_RDONLY : O_RDWR, 0);
	if (fd < 0)
	{
		perror("pagestore_vacuum: shm_open");
		return 1;
	}
	if (fstat(fd, &st) != 0 || st.st_size < (off_t) PS_SHM_SIZE)
	{
		fprintf(stderr, "pagestore_vacuum: shared memory is not sized or compatible\n");
		close(fd);
		return 1;
	}
	if (ps_shm_hold_init_shared_wait(fd, PS_INSPECTION_CLIENT_LOCK_BYTE,
								   PS_INIT_LOCK_WAIT_MS) != 1)
	{
		fprintf(stderr, "pagestore_vacuum: could not validate daemon initialization\n");
		close(fd);
		return 1;
	}
	shm = mmap(NULL, PS_SHM_SIZE, status_only ? PROT_READ : PROT_READ | PROT_WRITE,
			   MAP_SHARED, fd, 0);
	if (shm == MAP_FAILED)
	{
		perror("pagestore_vacuum: mmap");
		close(fd);
		return 1;
	}
	hdr = shm;
	if (hdr->magic != PS_SHM_MAGIC || hdr->version != PS_SHM_VERSION ||
		ps_load_acquire(&hdr->startup_state) != PS_SHM_READY ||
		(hdr->frontend_capabilities & PS_FRONTEND_CAP_WAL_VACUUM) == 0 ||
		ps_shm_lease_held(fd, PS_INSPECTION_DAEMON_LOCK_BYTE) != 1)
	{
		fprintf(stderr, "pagestore_vacuum: live daemon with WAL vacuum support required\n");
		goto unlock;
	}
	instance = ps_load_acquire_u64(&hdr->daemon_instance);
	if (!status_only)
	{
		do
		{
			ticket = ps_load_acquire_u64(&hdr->wal_vacuum.requested);
			if (ticket == UINT64_MAX)
			{
				fprintf(stderr, "pagestore_vacuum: request counter exhausted\n");
				goto unlock;
			}
		} while (!ps_cas_u64(&hdr->wal_vacuum.requested, ticket, ticket + 1));
		ticket++;
	}
	ps_shm_release_init_shared(fd, PS_INSPECTION_CLIENT_LOCK_BYTE);
	if (status_only)
	{
		print_status(hdr, 0);
		rc = 0;
		goto done;
	}
	deadline = now_ns() + wait_seconds * UINT64_C(1000000000);
	for (;;)
	{
		if (ps_load_acquire_u64(&hdr->daemon_instance) != instance ||
			ps_load_acquire(&hdr->startup_state) != PS_SHM_READY ||
			ps_shm_lease_held(fd, PS_INSPECTION_DAEMON_LOCK_BYTE) != 1)
		{
			fprintf(stderr, "pagestore_vacuum: daemon exited or restarted\n");
			break;
		}
		if (ps_load_acquire_u64(&hdr->wal_vacuum.completed) >= ticket)
		{
			print_status(hdr, ticket);
			rc = ps_load_acquire_u64(&hdr->wal_vacuum.last_result) != 0;
			break;
		}
		if (now_ns() >= deadline)
		{
			print_status(hdr, ticket);
			fprintf(stderr, "pagestore_vacuum: wait timed out; request remains queued\n");
			break;
		}
		usleep(10000);
	}
	goto done;
unlock:
	ps_shm_release_init_shared(fd, PS_INSPECTION_CLIENT_LOCK_BYTE);
done:
	munmap(shm, PS_SHM_SIZE);
	close(fd);
	return rc;
}
