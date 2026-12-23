/*-------------------------------------------------------------------------
 *
 * cpgd_wire_test.c
 *	  Regression tests for nonblocking cpgd wire framing and client connect.
 *
 *-------------------------------------------------------------------------
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "cpgd_client.h"
#include "cpgd_wire.h"

#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

static uint64_t
now_ms(void)
{
	struct timespec ts;

	if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0)
	{
		perror("clock_gettime");
		exit(1);
	}
	return (uint64_t) ts.tv_sec * 1000ull + (uint64_t) ts.tv_nsec / 1000000ull;
}

static void
fill_pattern(unsigned char *buf, size_t len, uint32_t seed)
{
	for (size_t i = 0; i < len; i++)
		buf[i] = (unsigned char) (((i * 131u) + seed) ^ (i >> 8));
}

static void
shrink_socket_buffers(int fds[2])
{
	int			sz = 16384;

	(void) setsockopt(fds[0], SOL_SOCKET, SO_SNDBUF, &sz, sizeof(sz));
	(void) setsockopt(fds[1], SOL_SOCKET, SO_RCVBUF, &sz, sizeof(sz));
}

static size_t
fill_send_buffer(int fd)
{
	unsigned char chunk[4096];
	size_t		total = 0;

	memset(chunk, 0xA5, sizeof(chunk));
	for (;;)
	{
		ssize_t		n = send(fd, chunk, sizeof(chunk), MSG_DONTWAIT);

		if (n > 0)
		{
			total += (size_t) n;
			continue;
		}
		if (n < 0 && errno == EINTR)
			continue;
		assert(n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK));
		break;
	}
	/* Top off any remaining tail bytes so the send buffer has zero space. */
	for (;;)
	{
		unsigned char b = 0x5A;
		ssize_t		n = send(fd, &b, 1, MSG_DONTWAIT);

		if (n == 1)
		{
			total += 1;
			continue;
		}
		if (n < 0 && errno == EINTR)
			continue;
		assert(n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK));
		break;
	}
	assert(total > 0);
	return total;
}

static int
intr_always(void *arg)
{
	int		   *calls = (int *) arg;

	(*calls)++;
	return 1;
}

static int
intr_after_n(void *arg)
{
	int		   *remaining = (int *) arg;

	if (*remaining <= 0)
		return 1;
	(*remaining)--;
	return 0;
}

static void
test_send_timeout_on_blocking_socket(void)
{
	int			fds[2];
	int			fl;
	unsigned char body[256];
	uint64_t	t0,
				elapsed;
	int			rc;
	int			saved_errno;

	assert(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
	fl = fcntl(fds[0], F_GETFL, 0);
	assert(fl >= 0 && (fl & O_NONBLOCK) == 0);

	shrink_socket_buffers(fds);
	(void) fill_send_buffer(fds[0]);
	fill_pattern(body, sizeof(body), 1);

	t0 = now_ms();
	rc = cpgd_send_frame(fds[0], CPGD_FLAG_CRC32C, CPGD_MSG_PING, 42,
						 body, (uint32_t) sizeof(body), NULL, 0,
						 100, NULL, NULL);
	saved_errno = errno;
	elapsed = now_ms() - t0;

	assert(rc == -1);
	assert(saved_errno == ETIMEDOUT);
	assert(elapsed < 1000);

	/* Also verify cpgd_recv_exact() honors timeout on an empty blocking fd. */
	t0 = now_ms();
	rc = cpgd_recv_exact(fds[0], body, 16, 100, NULL, NULL);
	saved_errno = errno;
	elapsed = now_ms() - t0;

	assert(rc == -1);
	assert(saved_errno == ETIMEDOUT);
	assert(elapsed < 1000);

	close(fds[0]);
	close(fds[1]);
}

static void
test_send_interrupt_on_full_buffer(void)
{
	int			fds[2];
	unsigned char body[256];
	uint64_t	t0,
				elapsed;
	int			rc;
	int			saved_errno;
	int			calls = 0;
	int			remaining = 2;

	assert(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
	shrink_socket_buffers(fds);
	(void) fill_send_buffer(fds[0]);
	fill_pattern(body, sizeof(body), 2);

	/* Immediate interrupt before/at send. */
	t0 = now_ms();
	rc = cpgd_send_frame(fds[0], CPGD_FLAG_CRC32C, CPGD_MSG_PING, 100,
						 body, (uint32_t) sizeof(body), NULL, 0,
						 5000, intr_always, &calls);
	saved_errno = errno;
	elapsed = now_ms() - t0;

	assert(rc == -1);
	assert(saved_errno == EINTR);
	assert(calls >= 1);
	assert(elapsed < 500);

	/* Deferred interrupt after sendmsg() returns EAGAIN and enters poll(). */
	t0 = now_ms();
	rc = cpgd_send_frame(fds[0], CPGD_FLAG_CRC32C, CPGD_MSG_PING, 101,
						 body, (uint32_t) sizeof(body), NULL, 0,
						 5000, intr_after_n, &remaining);
	saved_errno = errno;
	elapsed = now_ms() - t0;

	assert(rc == -1);
	assert(saved_errno == EINTR);
	assert(remaining == 0);
	assert(elapsed < 1000);

	close(fds[0]);
	close(fds[1]);
}

typedef struct RoundtripFrame
{
	uint64_t	req_id;
	uint32_t	msg_type;
	unsigned char *body;
	uint32_t	body_len;
	unsigned char *extra;
	uint32_t	extra_len;
	int			recv_timeout_ms;
} RoundtripFrame;

typedef struct ReaderArgs
{
	int			fd;
	const RoundtripFrame *frames;
	size_t		nframes;
} ReaderArgs;

static void *
roundtrip_reader_thread(void *arg)
{
	ReaderArgs *ra = (ReaderArgs *) arg;
	struct timespec delay = {0, 20000000};	/* 20ms so sender hits partial write / EAGAIN */

	nanosleep(&delay, NULL);

	for (size_t i = 0; i < ra->nframes; i++)
	{
		const RoundtripFrame *f = &ra->frames[i];
		CpgdFrameHeader hdr;
		uint32_t	expected_len = f->body_len + f->extra_len;
		unsigned char *buf = NULL;
		uint32_t	expected_crc = 0;

		assert(cpgd_recv_frame_header(ra->fd, &hdr, f->recv_timeout_ms, NULL, NULL) == 0);
		assert(hdr.magic == CPGD_WIRE_MAGIC);
		assert(hdr.version == CPGD_WIRE_VERSION);
		assert(hdr.flags == CPGD_FLAG_CRC32C);
		assert(hdr.msg_type == f->msg_type);
		assert(hdr.req_id == f->req_id);
		assert(hdr.body_len == expected_len);

		if (expected_len > 0)
		{
			buf = (unsigned char *) malloc(expected_len);
			assert(buf != NULL);
			assert(cpgd_recv_exact(ra->fd, buf, expected_len,
								   f->recv_timeout_ms, NULL, NULL) == 0);
			if (f->body_len > 0)
			{
				assert(memcmp(buf, f->body, f->body_len) == 0);
				expected_crc = cpgd_crc32c(expected_crc, f->body, f->body_len);
			}
			if (f->extra_len > 0)
			{
				assert(memcmp(buf + f->body_len, f->extra, f->extra_len) == 0);
				expected_crc = cpgd_crc32c(expected_crc, f->extra, f->extra_len);
			}
			assert(hdr.body_crc == expected_crc);
			free(buf);
		}
		else
		{
			assert(hdr.body_crc == 0);
		}
	}
	return NULL;
}

static void
test_partial_write_and_drain_roundtrip(void)
{
	int			fds[2];
	unsigned char *body1;
	unsigned char *extra1;
	unsigned char *body2;
	RoundtripFrame frames[3];
	ReaderArgs	ra;
	pthread_t	thr;

	assert(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
	for (int i = 0; i < 2; i++)
	{
		int			fl = fcntl(fds[i], F_GETFL, 0);

		assert(fl >= 0);
		assert(fcntl(fds[i], F_SETFL, fl | O_NONBLOCK) == 0);
	}
	shrink_socket_buffers(fds);

	body1 = (unsigned char *) malloc(16384);
	extra1 = (unsigned char *) malloc(262144);
	body2 = (unsigned char *) malloc(65536);
	assert(body1 != NULL && extra1 != NULL && body2 != NULL);
	fill_pattern(body1, 16384, 11);
	fill_pattern(extra1, 262144, 22);
	fill_pattern(body2, 65536, 33);

	/* Frame 0: large 3-part frame (header + body + extra), reader uses timeout_ms=0, intr_fn=NULL */
	frames[0].req_id = 1001;
	frames[0].msg_type = CPGD_MSG_RPC;
	frames[0].body = body1;
	frames[0].body_len = 16384;
	frames[0].extra = extra1;
	frames[0].extra_len = 262144;
	frames[0].recv_timeout_ms = 0;

	/* Frame 1: 2-part frame (header + body), reader uses explicit timeout */
	frames[1].req_id = 1002;
	frames[1].msg_type = CPGD_MSG_RPC;
	frames[1].body = body2;
	frames[1].body_len = 65536;
	frames[1].extra = NULL;
	frames[1].extra_len = 0;
	frames[1].recv_timeout_ms = 5000;

	/* Frame 2: header-only frame, reader uses timeout_ms=0, intr_fn=NULL */
	frames[2].req_id = 1003;
	frames[2].msg_type = CPGD_MSG_PING;
	frames[2].body = NULL;
	frames[2].body_len = 0;
	frames[2].extra = NULL;
	frames[2].extra_len = 0;
	frames[2].recv_timeout_ms = 0;

	ra.fd = fds[1];
	ra.frames = frames;
	ra.nframes = 3;
	assert(pthread_create(&thr, NULL, roundtrip_reader_thread, &ra) == 0);

	for (size_t i = 0; i < 3; i++)
	{
		assert(cpgd_send_frame(fds[0], CPGD_FLAG_CRC32C,
							   frames[i].msg_type, frames[i].req_id,
							   frames[i].body, frames[i].body_len,
							   frames[i].extra, frames[i].extra_len,
							   5000, NULL, NULL) == 0);
	}

	assert(pthread_join(thr, NULL) == 0);
	free(body1);
	free(extra1);
	free(body2);
	close(fds[0]);
	close(fds[1]);
}

static void *
hello_server_thread(void *arg)
{
	int			listen_fd = *(int *) arg;
	int			conn_fd;
	CpgdFrameHeader hdr;
	CpgdHelloReq hreq;
	CpgdHelloResp hresp;

	conn_fd = accept(listen_fd, NULL, NULL);
	assert(conn_fd >= 0);

	assert(cpgd_recv_frame_header(conn_fd, &hdr, 5000, NULL, NULL) == 0);
	assert(hdr.msg_type == CPGD_MSG_HELLO);
	assert(hdr.body_len == sizeof(hreq));
	assert(cpgd_recv_exact(conn_fd, &hreq, sizeof(hreq), 5000, NULL, NULL) == 0);

	memset(&hresp, 0, sizeof(hresp));
	hresp.status = PS_STATUS_OK;
	hresp.wire_version = CPGD_WIRE_VERSION;
	hresp.protocol_version = PS_SHM_VERSION;
	hresp.page_size = 8192;
	hresp.io_unit = PS_IO_UNIT;
	hresp.nshards = 1;
	hresp.frontend_capabilities = hreq.required_caps;
	hresp.daemon_instance = 12345;

	assert(cpgd_send_frame(conn_fd, CPGD_FLAG_RESPONSE | CPGD_FLAG_CRC32C,
						   CPGD_MSG_HELLO, hdr.req_id,
						   &hresp, (uint32_t) sizeof(hresp), NULL, 0,
						   5000, NULL, NULL) == 0);

	close(conn_fd);
	return NULL;
}

static void
test_client_connect_stays_nonblocking(void)
{
	char		tmpdir[] = "/tmp/cpgd-wire-test-XXXXXX";
	char		sockpath[108];
	char		endpoint[128];
	char		errbuf[256];
	struct sockaddr_un addr;
	int			listen_fd;
	pthread_t	thr;
	CpgdClient	cl;
	int			fl;

	assert(mkdtemp(tmpdir) != NULL);
	assert(snprintf(sockpath, sizeof(sockpath), "%s/cpgd.sock", tmpdir) < (int) sizeof(sockpath));
	assert(snprintf(endpoint, sizeof(endpoint), "unix://%s", sockpath) < (int) sizeof(endpoint));

	listen_fd = socket(AF_UNIX, SOCK_STREAM, 0);
	assert(listen_fd >= 0);
	memset(&addr, 0, sizeof(addr));
	addr.sun_family = AF_UNIX;
	snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", sockpath);
	assert(bind(listen_fd, (struct sockaddr *) &addr, sizeof(addr)) == 0);
	assert(listen(listen_fd, 4) == 0);

	assert(pthread_create(&thr, NULL, hello_server_thread, &listen_fd) == 0);

	cpgd_client_init(&cl);
	assert(cpgd_client_connect(&cl, endpoint, 8192, 0, 5000, NULL, NULL,
							   errbuf, sizeof(errbuf)) == 0);
	fl = fcntl(cl.fd, F_GETFL, 0);
	assert(fl >= 0 && (fl & O_NONBLOCK) != 0);

	cpgd_client_close(&cl);
	assert(pthread_join(thr, NULL) == 0);
	close(listen_fd);
	(void) unlink(sockpath);
	(void) rmdir(tmpdir);
}

int
main(void)
{
	test_send_timeout_on_blocking_socket();
	test_send_interrupt_on_full_buffer();
	test_partial_write_and_drain_roundtrip();
	test_client_connect_stays_nonblocking();
	printf("cpgd_wire_test: PASS\n");
	return 0;
}
