/*-------------------------------------------------------------------------
 *
 * cpgd_wire.c
 *	  Multiplexed UDS/TCP framed wire protocol codec and socket I/O helpers.
 *
 * Pure C11 + POSIX sockets, zero PostgreSQL headers, zero shared memory.
 *
 *-------------------------------------------------------------------------
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "cpgd_wire.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

/* Castagnoli CRC32C (0x82F63B78 reflected polynomial) */
static uint32_t cpgd_crc32c_table[256];
static int cpgd_crc32c_ready = 0;

static void
cpgd_crc32c_init_table(void)
{
	if (__atomic_load_n(&cpgd_crc32c_ready, __ATOMIC_ACQUIRE))
		return;
	for (uint32_t i = 0; i < 256; i++)
	{
		uint32_t crc = i;

		for (int bit = 0; bit < 8; bit++)
			crc = (crc & 1u) ? ((crc >> 1) ^ UINT32_C(0x82F63B78)) : (crc >> 1);
		cpgd_crc32c_table[i] = crc;
	}
	__atomic_store_n(&cpgd_crc32c_ready, 1, __ATOMIC_RELEASE);
}

static uint32_t
cpgd_crc32c_sw(uint32_t init, const void *data, size_t len)
{
	const unsigned char *p = (const unsigned char *) data;
	uint32_t	crc = ~init;

	if (!__atomic_load_n(&cpgd_crc32c_ready, __ATOMIC_ACQUIRE))
		cpgd_crc32c_init_table();
	for (size_t i = 0; i < len; i++)
		crc = (crc >> 8) ^ cpgd_crc32c_table[(crc ^ p[i]) & 0xFFu];
	return ~crc;
}

#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
static int cpgd_crc32c_hw_state = 0;	/* 0=unknown, 1=sw, 2=sse4.2 */

__attribute__((target("sse4.2")))
static uint32_t
cpgd_crc32c_sse42(uint32_t init, const void *data, size_t len)
{
	const unsigned char *p = (const unsigned char *) data;
	uint64_t	crc = (uint32_t) (~init);

	while (len >= 8)
	{
		uint64_t	v;

		memcpy(&v, p, 8);
		crc = __builtin_ia32_crc32di(crc, v);
		p += 8;
		len -= 8;
	}
	while (len > 0)
	{
		crc = __builtin_ia32_crc32qi((uint32_t) crc, *p++);
		len--;
	}
	return ~((uint32_t) crc);
}
#endif

uint32_t
cpgd_crc32c(uint32_t init, const void *data, size_t len)
{
#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
	int			st = __atomic_load_n(&cpgd_crc32c_hw_state, __ATOMIC_RELAXED);

	if (st == 0)
	{
		st = __builtin_cpu_supports("sse4.2") ? 2 : 1;
		__atomic_store_n(&cpgd_crc32c_hw_state, st, __ATOMIC_RELAXED);
	}
	if (st == 2)
		return cpgd_crc32c_sse42(init, data, len);
#elif defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
	const unsigned char *p = (const unsigned char *) data;
	uint32_t	crc = ~init;

	while (len >= 8)
	{
		uint64_t	v;

		memcpy(&v, p, 8);
		crc = __builtin_arm_crc32cd(crc, v);
		p += 8;
		len -= 8;
	}
	while (len > 0)
	{
		crc = __builtin_arm_crc32cb(crc, *p++);
		len--;
	}
	return ~crc;
#endif
	return cpgd_crc32c_sw(init, data, len);
}

void
cpgd_tune_socket(int fd, int is_tcp)
{
	int			bufsz = 1024 * 1024;	/* 1 MiB fits full 256 KiB RPC frames in 1 sendmsg */

	if (fd < 0)
		return;
	(void) setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &bufsz, sizeof(bufsz));
	(void) setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &bufsz, sizeof(bufsz));
	if (is_tcp)
	{
		int			one = 1;

		(void) setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
	}
}

static inline void
put_le16(unsigned char *p, uint16_t v)
{
	p[0] = (unsigned char) (v & 0xFFu);
	p[1] = (unsigned char) ((v >> 8) & 0xFFu);
}

static inline void
put_le32(unsigned char *p, uint32_t v)
{
	p[0] = (unsigned char) (v & 0xFFu);
	p[1] = (unsigned char) ((v >> 8) & 0xFFu);
	p[2] = (unsigned char) ((v >> 16) & 0xFFu);
	p[3] = (unsigned char) ((v >> 24) & 0xFFu);
}

static inline void
put_le64(unsigned char *p, uint64_t v)
{
	put_le32(p, (uint32_t) (v & UINT32_MAX));
	put_le32(p + 4, (uint32_t) (v >> 32));
}

static inline uint16_t
get_le16(const unsigned char *p)
{
	return (uint16_t) ((uint16_t) p[0] | ((uint16_t) p[1] << 8));
}

static inline uint32_t
get_le32(const unsigned char *p)
{
	return ((uint32_t) p[0]) |
		((uint32_t) p[1] << 8) |
		((uint32_t) p[2] << 16) |
		((uint32_t) p[3] << 24);
}

static inline uint64_t
get_le64(const unsigned char *p)
{
	return ((uint64_t) get_le32(p)) | ((uint64_t) get_le32(p + 4) << 32);
}

void
cpgd_encode_frame_header(const CpgdFrameHeader *hdr,
						 unsigned char out[CPGD_FRAME_HEADER_SIZE])
{
	uint32_t	hcrc;

	put_le32(out + 0, hdr->magic);
	put_le16(out + 4, hdr->version);
	put_le16(out + 6, hdr->flags);
	put_le32(out + 8, hdr->msg_type);
	put_le32(out + 12, hdr->body_len);
	put_le64(out + 16, hdr->req_id);
	hcrc = cpgd_crc32c(0, out, 24);
	put_le32(out + 24, hcrc);
	put_le32(out + 28, hdr->body_crc);
}

int
cpgd_decode_frame_header(const unsigned char in[CPGD_FRAME_HEADER_SIZE],
						 CpgdFrameHeader *out)
{
	uint32_t	expected_crc;

	out->magic = get_le32(in + 0);
	out->version = get_le16(in + 4);
	out->flags = get_le16(in + 6);
	out->msg_type = get_le32(in + 8);
	out->body_len = get_le32(in + 12);
	out->req_id = get_le64(in + 16);
	out->header_crc = get_le32(in + 24);
	out->body_crc = get_le32(in + 28);

	if (out->magic != CPGD_WIRE_MAGIC)
		return -1;
	if (out->version != CPGD_WIRE_VERSION)
		return -1;
	if (out->body_len > CPGD_MAX_FRAME_BODY)
		return -1;
	expected_crc = cpgd_crc32c(0, in, 24);
	if (expected_crc != out->header_crc)
		return -1;
	return 0;
}

static uint64_t
wire_now_ms(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (uint64_t) ts.tv_sec * 1000ull + (uint64_t) ts.tv_nsec / 1000000ull;
}

static int
wait_fd_event(int fd, short events, int timeout_ms, uint64_t deadline_ms,
			  CpgdInterruptFn intr_fn, void *intr_arg)
{
	for (;;)
	{
		struct pollfd pfd;
		int			wait_ms = 50;
		int			rc;

		if (intr_fn && intr_fn(intr_arg))
		{
			errno = EINTR;
			return -1;
		}
		if (timeout_ms > 0)
		{
			uint64_t	now = wire_now_ms();

			if (now >= deadline_ms)
			{
				errno = ETIMEDOUT;
				return -1;
			}
			if (deadline_ms - now < (uint64_t) wait_ms)
				wait_ms = (int) (deadline_ms - now);
		}
		else if (intr_fn == NULL)
			wait_ms = -1;

		pfd.fd = fd;
		pfd.events = events;
		pfd.revents = 0;
		rc = poll(&pfd, 1, wait_ms);
		if (rc > 0)
		{
			if (pfd.revents & (POLLERR | POLLNVAL))
			{
				errno = EPIPE;
				return -1;
			}
			return 0;
		}
		if (rc < 0 && errno != EINTR)
			return -1;
	}
}

static int
write_all_fd(int fd, const unsigned char *buf, size_t len,
			 int timeout_ms, uint64_t deadline_ms,
			 CpgdInterruptFn intr_fn, void *intr_arg)
{
	size_t		off = 0;

	while (off < len)
	{
		ssize_t		n;

		if (intr_fn && intr_fn(intr_arg))
		{
			errno = EINTR;
			return -1;
		}
#if defined(MSG_NOSIGNAL) || defined(MSG_DONTWAIT)
		{
			int			send_flags = 0;

#ifdef MSG_NOSIGNAL
			send_flags |= MSG_NOSIGNAL;
#endif
#ifdef MSG_DONTWAIT
			send_flags |= MSG_DONTWAIT;
#endif
			n = send(fd, buf + off, len - off, send_flags);
		}
#else
		n = write(fd, buf + off, len - off);
#endif
		if (n > 0)
		{
			off += (size_t) n;
			continue;
		}
		if (n == 0)
		{
			errno = EPIPE;
			return -1;
		}
		if (errno == EINTR)
			continue;
		if (errno == EAGAIN || errno == EWOULDBLOCK)
		{
			if (wait_fd_event(fd, POLLOUT, timeout_ms, deadline_ms,
							  intr_fn, intr_arg) != 0)
				return -1;
			continue;
		}
		return -1;
	}
	return 0;
}

int
cpgd_send_frame(int fd, uint16_t flags, uint32_t msg_type, uint64_t req_id,
				const void *body, uint32_t body_len,
				const void *extra, uint32_t extra_len,
				int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg)
{
	CpgdFrameHeader hdr;
	unsigned char raw_hdr[CPGD_FRAME_HEADER_SIZE];
	uint64_t	total_len = (uint64_t) body_len + (uint64_t) extra_len;
	uint64_t	deadline_ms = 0;

	if ((body_len > 0 && body == NULL) || (extra_len > 0 && extra == NULL))
	{
		errno = EINVAL;
		return -1;
	}
	if (total_len > CPGD_MAX_FRAME_BODY)
	{
		errno = EMSGSIZE;
		return -1;
	}
	if (intr_fn && intr_fn(intr_arg))
	{
		errno = EINTR;
		return -1;
	}

	memset(&hdr, 0, sizeof(hdr));
	hdr.magic = CPGD_WIRE_MAGIC;
	hdr.version = CPGD_WIRE_VERSION;
	hdr.flags = flags;
	hdr.msg_type = msg_type;
	hdr.body_len = (uint32_t) total_len;
	hdr.req_id = req_id;
	if (flags & CPGD_FLAG_CRC32C)
	{
		uint32_t	crc = 0;

		if (body_len > 0 && body != NULL)
			crc = cpgd_crc32c(crc, body, body_len);
		if (extra_len > 0 && extra != NULL)
			crc = cpgd_crc32c(crc, extra, extra_len);
		hdr.body_crc = crc;
	}
	cpgd_encode_frame_header(&hdr, raw_hdr);

	/* Fast path: gather header + body + extra in one sendmsg() when possible. */
	{
		struct iovec iov[3];
		int			iovcnt = 0;
		size_t		total_bytes = CPGD_FRAME_HEADER_SIZE + (size_t) total_len;
		struct msghdr msg;
		ssize_t		n;

		iov[iovcnt].iov_base = raw_hdr;
		iov[iovcnt].iov_len = CPGD_FRAME_HEADER_SIZE;
		iovcnt++;
		if (body_len > 0 && body != NULL)
		{
			iov[iovcnt].iov_base = (void *) (uintptr_t) body;
			iov[iovcnt].iov_len = body_len;
			iovcnt++;
		}
		if (extra_len > 0 && extra != NULL)
		{
			iov[iovcnt].iov_base = (void *) (uintptr_t) extra;
			iov[iovcnt].iov_len = extra_len;
			iovcnt++;
		}
		memset(&msg, 0, sizeof(msg));
		msg.msg_iov = iov;
		msg.msg_iovlen = (size_t) iovcnt;

		{
			int			send_flags = 0;

#ifdef MSG_NOSIGNAL
			send_flags |= MSG_NOSIGNAL;
#endif
#ifdef MSG_DONTWAIT
			send_flags |= MSG_DONTWAIT;
#endif
			n = sendmsg(fd, &msg, send_flags);
		}
		if (n == (ssize_t) total_bytes)
			return 0;
		if (timeout_ms > 0)
			deadline_ms = wire_now_ms() + (uint64_t) timeout_ms;
		if (n > 0)
		{
			/* Complete any remaining bytes cleanly across the 3 buffers. */
			size_t		sent = (size_t) n;

			if (sent < CPGD_FRAME_HEADER_SIZE)
			{
				if (write_all_fd(fd, raw_hdr + sent,
								 CPGD_FRAME_HEADER_SIZE - sent,
								 timeout_ms, deadline_ms, intr_fn, intr_arg) != 0)
					return -1;
				sent = CPGD_FRAME_HEADER_SIZE;
			}
			sent -= CPGD_FRAME_HEADER_SIZE;
			if (sent < body_len)
			{
				if (write_all_fd(fd, (const unsigned char *) body + sent,
								 body_len - sent,
								 timeout_ms, deadline_ms, intr_fn, intr_arg) != 0)
					return -1;
				sent = body_len;
			}
			sent -= body_len;
			if (sent < extra_len)
			{
				if (write_all_fd(fd, (const unsigned char *) extra + sent,
								 extra_len - sent,
								 timeout_ms, deadline_ms, intr_fn, intr_arg) != 0)
					return -1;
			}
			return 0;
		}
		if (n == 0)
		{
			errno = EPIPE;
			return -1;
		}
		if (errno == EAGAIN || errno == EWOULDBLOCK)
		{
			if (wait_fd_event(fd, POLLOUT, timeout_ms, deadline_ms,
							  intr_fn, intr_arg) != 0)
				return -1;
		}
		else if (errno != EINTR)
			return -1;
	}

	/* Slow path (after EINTR/EAGAIN): write each piece with poll/timeout. */
	if (write_all_fd(fd, raw_hdr, CPGD_FRAME_HEADER_SIZE,
					 timeout_ms, deadline_ms, intr_fn, intr_arg) != 0)
		return -1;
	if (body_len > 0 && body != NULL &&
		write_all_fd(fd, (const unsigned char *) body, body_len,
					 timeout_ms, deadline_ms, intr_fn, intr_arg) != 0)
		return -1;
	if (extra_len > 0 && extra != NULL &&
		write_all_fd(fd, (const unsigned char *) extra, extra_len,
					 timeout_ms, deadline_ms, intr_fn, intr_arg) != 0)
		return -1;
	return 0;
}

static int
recv_exact_deadline(int fd, void *buf, size_t len,
					int timeout_ms, uint64_t *deadline_ms_ptr,
					CpgdInterruptFn intr_fn, void *intr_arg)
{
	unsigned char *p = (unsigned char *) buf;
	size_t		off = 0;

	while (off < len)
	{
		ssize_t		n;

		if (intr_fn && intr_fn(intr_arg))
		{
			errno = EINTR;
			return -1;
		}
#ifdef MSG_DONTWAIT
		n = recv(fd, p + off, len - off, MSG_DONTWAIT);
#else
		if (timeout_ms > 0 || intr_fn != NULL)
		{
			if (timeout_ms > 0 && *deadline_ms_ptr == 0)
				*deadline_ms_ptr = wire_now_ms() + (uint64_t) timeout_ms;
			if (wait_fd_event(fd, POLLIN, timeout_ms, *deadline_ms_ptr,
							  intr_fn, intr_arg) != 0)
				return -1;
		}
		n = recv(fd, p + off, len - off, 0);
#endif
		if (n > 0)
		{
			off += (size_t) n;
			continue;
		}
		if (n == 0)
		{
			errno = ECONNRESET;
			return -1;
		}
		if (errno == EINTR)
			continue;
		if (errno == EAGAIN || errno == EWOULDBLOCK)
		{
			if (timeout_ms > 0 && *deadline_ms_ptr == 0)
				*deadline_ms_ptr = wire_now_ms() + (uint64_t) timeout_ms;
			if (wait_fd_event(fd, POLLIN, timeout_ms, *deadline_ms_ptr,
							  intr_fn, intr_arg) != 0)
				return -1;
			continue;
		}
		return -1;
	}
	return 0;
}

int
cpgd_recv_exact(int fd, void *buf, size_t len,
				int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg)
{
	uint64_t	deadline_ms = 0;

	return recv_exact_deadline(fd, buf, len, timeout_ms, &deadline_ms,
							   intr_fn, intr_arg);
}

int
cpgd_recv_frame_header(int fd, CpgdFrameHeader *hdr,
					   int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg)
{
	unsigned char raw[CPGD_FRAME_HEADER_SIZE];

	if (cpgd_recv_exact(fd, raw, sizeof(raw), timeout_ms, intr_fn, intr_arg) != 0)
		return -1;
	if (cpgd_decode_frame_header(raw, hdr) != 0)
	{
		errno = EPROTO;
		return -1;
	}
	return 0;
}

int
cpgd_recv_frame_gather(int fd, CpgdFrameHeader *hdr,
					   void *meta, uint32_t meta_len,
					   void *extra, uint32_t extra_max,
					   int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg)
{
	unsigned char raw_hdr[CPGD_FRAME_HEADER_SIZE];
	struct iovec iov[3];
	struct msghdr msg;
	int			iovcnt = 0;
	uint64_t	deadline_ms = 0;
	ssize_t		n;
	size_t		got;

	if ((meta_len > 0 && meta == NULL) || (extra_max > 0 && extra == NULL))
	{
		errno = EINVAL;
		return -1;
	}

	iov[iovcnt].iov_base = raw_hdr;
	iov[iovcnt].iov_len = CPGD_FRAME_HEADER_SIZE;
	iovcnt++;
	if (meta_len > 0)
	{
		iov[iovcnt].iov_base = meta;
		iov[iovcnt].iov_len = meta_len;
		iovcnt++;
	}
	if (extra_max > 0)
	{
		iov[iovcnt].iov_base = extra;
		iov[iovcnt].iov_len = extra_max;
		iovcnt++;
	}
	memset(&msg, 0, sizeof(msg));
	msg.msg_iov = iov;
	msg.msg_iovlen = (size_t) iovcnt;

	for (;;)
	{
		if (intr_fn && intr_fn(intr_arg))
		{
			errno = EINTR;
			return -1;
		}
#ifdef MSG_DONTWAIT
		n = recvmsg(fd, &msg, MSG_DONTWAIT);
#else
		if (timeout_ms > 0 || intr_fn != NULL)
		{
			if (timeout_ms > 0 && deadline_ms == 0)
				deadline_ms = wire_now_ms() + (uint64_t) timeout_ms;
			if (wait_fd_event(fd, POLLIN, timeout_ms, deadline_ms,
							  intr_fn, intr_arg) != 0)
				return -1;
		}
		n = recvmsg(fd, &msg, 0);
#endif
		if (n > 0)
			break;
		if (n == 0)
		{
			errno = ECONNRESET;
			return -1;
		}
		if (errno == EINTR)
			continue;
		if (errno == EAGAIN || errno == EWOULDBLOCK)
		{
			if (timeout_ms > 0 && deadline_ms == 0)
				deadline_ms = wire_now_ms() + (uint64_t) timeout_ms;
			if (wait_fd_event(fd, POLLIN, timeout_ms, deadline_ms,
							  intr_fn, intr_arg) != 0)
				return -1;
			continue;
		}
		return -1;
	}

	got = (size_t) n;
	if (got < CPGD_FRAME_HEADER_SIZE)
	{
		if (recv_exact_deadline(fd, raw_hdr + got, CPGD_FRAME_HEADER_SIZE - got,
								timeout_ms, &deadline_ms, intr_fn, intr_arg) != 0)
			return -1;
		got = CPGD_FRAME_HEADER_SIZE;
	}
	if (cpgd_decode_frame_header(raw_hdr, hdr) != 0)
	{
		errno = EPROTO;
		return -1;
	}
	if (hdr->body_len < meta_len ||
		(uint64_t) hdr->body_len > (uint64_t) meta_len + (uint64_t) extra_max)
	{
		errno = EPROTO;
		return -1;
	}

	got -= CPGD_FRAME_HEADER_SIZE;
	if (got < meta_len)
	{
		if (recv_exact_deadline(fd, (unsigned char *) meta + got, meta_len - got,
								timeout_ms, &deadline_ms, intr_fn, intr_arg) != 0)
			return -1;
		got = meta_len;
	}

	{
		uint32_t	need_extra = hdr->body_len - meta_len;
		size_t		have_extra = got - meta_len;

		if (have_extra > need_extra)
		{
			errno = EPROTO;
			return -1;
		}
		if (have_extra < need_extra)
		{
			if (recv_exact_deadline(fd, (unsigned char *) extra + have_extra,
									need_extra - have_extra,
									timeout_ms, &deadline_ms, intr_fn, intr_arg) != 0)
				return -1;
		}
	}
	return 0;
}

int
cpgd_rxbuf_init(CpgdRxBuf *rb, size_t cap)
{
	if (!rb || cap == 0)
		return -1;
	rb->buf = (unsigned char *) malloc(cap);
	if (!rb->buf)
		return -1;
	rb->cap = cap;
	rb->off = 0;
	rb->len = 0;
	return 0;
}

void
cpgd_rxbuf_free(CpgdRxBuf *rb)
{
	if (!rb)
		return;
	free(rb->buf);
	rb->buf = NULL;
	rb->cap = 0;
	rb->off = 0;
	rb->len = 0;
}

int
cpgd_rxbuf_recv_exact(int fd, CpgdRxBuf *rb, void *dst, size_t len,
					  int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg)
{
	unsigned char *out = (unsigned char *) dst;
	size_t		copied = 0;
	uint64_t	deadline_ms = 0;

	while (copied < len)
	{
		size_t		avail = rb->len - rb->off;

		if (avail > 0)
		{
			size_t		take = len - copied;

			if (take > avail)
				take = avail;
			memcpy(out + copied, rb->buf + rb->off, take);
			rb->off += take;
			copied += take;
			if (rb->off == rb->len)
				rb->off = rb->len = 0;
			continue;
		}

		rb->off = rb->len = 0;
		for (;;)
		{
			ssize_t		n;

			if (intr_fn && intr_fn(intr_arg))
			{
				errno = EINTR;
				return -1;
			}
#ifdef MSG_DONTWAIT
			n = recv(fd, rb->buf, rb->cap, MSG_DONTWAIT);
#else
			if (timeout_ms > 0 || intr_fn != NULL)
			{
				if (timeout_ms > 0 && deadline_ms == 0)
					deadline_ms = wire_now_ms() + (uint64_t) timeout_ms;
				if (wait_fd_event(fd, POLLIN, timeout_ms, deadline_ms,
								  intr_fn, intr_arg) != 0)
					return -1;
			}
			n = recv(fd, rb->buf, rb->cap, 0);
#endif
			if (n > 0)
			{
				rb->len = (size_t) n;
				break;
			}
			if (n == 0)
			{
				errno = ECONNRESET;
				return -1;
			}
			if (errno == EINTR)
				continue;
			if (errno == EAGAIN || errno == EWOULDBLOCK)
			{
				if (timeout_ms > 0 && deadline_ms == 0)
					deadline_ms = wire_now_ms() + (uint64_t) timeout_ms;
				if (wait_fd_event(fd, POLLIN, timeout_ms, deadline_ms,
								  intr_fn, intr_arg) != 0)
					return -1;
				continue;
			}
			return -1;
		}
	}
	return 0;
}

int
cpgd_rxbuf_recv_frame_header(int fd, CpgdRxBuf *rb, CpgdFrameHeader *hdr,
							 int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg)
{
	unsigned char raw[CPGD_FRAME_HEADER_SIZE];

	if (cpgd_rxbuf_recv_exact(fd, rb, raw, sizeof(raw), timeout_ms, intr_fn, intr_arg) != 0)
		return -1;
	if (cpgd_decode_frame_header(raw, hdr) != 0)
	{
		errno = EPROTO;
		return -1;
	}
	return 0;
}

static int
ensure_private_sock_dir(char *dirbuf, size_t dirlen, int create,
						char *errbuf, size_t errlen)
{
	struct stat st;
	int			n;

	n = snprintf(dirbuf, dirlen, "/tmp/cpgd-sock-%lu", (unsigned long) getuid());
	if (n < 0 || (size_t) n >= dirlen)
	{
		if (errbuf && errlen)
			snprintf(errbuf, errlen, "socket directory path too long");
		errno = ENAMETOOLONG;
		return -1;
	}
	if (create)
	{
		if (mkdir(dirbuf, 0700) != 0 && errno != EEXIST)
		{
			if (errbuf && errlen)
				snprintf(errbuf, errlen, "cannot create %s: %s", dirbuf, strerror(errno));
			return -1;
		}
	}
	if (lstat(dirbuf, &st) == 0)
	{
		if (!S_ISDIR(st.st_mode) || st.st_uid != getuid() ||
			(st.st_mode & (S_IRWXG | S_IRWXO)) != 0)
		{
			if (errbuf && errlen)
				snprintf(errbuf, errlen, "%s is not a private user-owned directory", dirbuf);
			errno = EPERM;
			return -1;
		}
	}
	else if (create)
	{
		if (errbuf && errlen)
			snprintf(errbuf, errlen, "cannot stat %s: %s", dirbuf, strerror(errno));
		return -1;
	}
	return 0;
}

int
cpgd_parse_endpoint(const char *spec, CpgdEndpoint *out,
					int create_parent_dir, char *errbuf, size_t errlen)
{
	memset(out, 0, sizeof(*out));
	if (spec == NULL || spec[0] == '\0')
	{
		if (errbuf && errlen)
			snprintf(errbuf, errlen, "empty endpoint specification");
		errno = EINVAL;
		return -1;
	}

	if (strncmp(spec, "tcp://", 6) == 0)
	{
		const char *hp = spec + 6;
		const char *colon;
		const char *port_str;
		char	   *endp = NULL;
		unsigned long port;

		if (hp[0] == '[')
		{
			const char *rb = strchr(hp + 1, ']');

			if (!rb || rb[1] != ':')
			{
				if (errbuf && errlen)
					snprintf(errbuf, errlen, "invalid IPv6 TCP endpoint: %s", spec);
				errno = EINVAL;
				return -1;
			}
			if ((size_t) (rb - (hp + 1)) >= sizeof(out->host))
			{
				errno = ENAMETOOLONG;
				return -1;
			}
			memcpy(out->host, hp + 1, (size_t) (rb - (hp + 1)));
			out->host[rb - (hp + 1)] = '\0';
			port_str = rb + 2;
		}
		else
		{
			colon = strrchr(hp, ':');
			if (!colon || colon == hp)
			{
				if (errbuf && errlen)
					snprintf(errbuf, errlen, "TCP endpoint must be tcp://host:port: %s", spec);
				errno = EINVAL;
				return -1;
			}
			if ((size_t) (colon - hp) >= sizeof(out->host))
			{
				errno = ENAMETOOLONG;
				return -1;
			}
			memcpy(out->host, hp, (size_t) (colon - hp));
			out->host[colon - hp] = '\0';
			port_str = colon + 1;
		}

		errno = 0;
		port = strtoul(port_str, &endp, 10);
		if (errno != 0 || endp == port_str || *endp != '\0' || port == 0 || port > 65535)
		{
			if (errbuf && errlen)
				snprintf(errbuf, errlen, "invalid TCP port in endpoint: %s", spec);
			errno = EINVAL;
			return -1;
		}
		out->kind = CPGD_ENDPOINT_TCP;
		out->port = (uint16_t) port;
		return 0;
	}

	out->kind = CPGD_ENDPOINT_UNIX;
	if (strncmp(spec, "unix://", 7) == 0)
	{
		const char *path = spec + 7;

		if (path[0] == '\0' || strlen(path) >= sizeof(out->unix_path))
		{
			if (errbuf && errlen)
				snprintf(errbuf, errlen, "invalid or too-long unix socket path: %s", spec);
			errno = EINVAL;
			return -1;
		}
		snprintf(out->unix_path, sizeof(out->unix_path), "%s", path);
		snprintf(out->lock_path, sizeof(out->lock_path), "%s.lock", out->unix_path);
		return 0;
	}

	/* Bare path or short name ("/ps_test" -> "/tmp/cpgd-sock-<uid>/ps_test.sock") */
	if (spec[0] == '/' && strchr(spec + 1, '/') == NULL)
	{
		char		dir[96];
		const char *name = spec + 1;
		int			n;

		if (name[0] == '\0' || strstr(name, "..") != NULL)
		{
			if (errbuf && errlen)
				snprintf(errbuf, errlen, "invalid short endpoint name: %s", spec);
			errno = EINVAL;
			return -1;
		}
		if (ensure_private_sock_dir(dir, sizeof(dir), create_parent_dir,
									errbuf, errlen) != 0)
			return -1;
		n = snprintf(out->unix_path, sizeof(out->unix_path), "%s/%s.sock", dir, name);
		if (n < 0 || (size_t) n >= sizeof(out->unix_path))
		{
			if (errbuf && errlen)
				snprintf(errbuf, errlen, "derived socket path too long for %s", spec);
			errno = ENAMETOOLONG;
			return -1;
		}
		snprintf(out->lock_path, sizeof(out->lock_path), "%s.lock", out->unix_path);
		out->is_short_name = 1;
		return 0;
	}

	if (strlen(spec) >= sizeof(out->unix_path))
	{
		if (errbuf && errlen)
			snprintf(errbuf, errlen, "unix socket path too long: %s", spec);
		errno = ENAMETOOLONG;
		return -1;
	}
	snprintf(out->unix_path, sizeof(out->unix_path), "%s", spec);
	snprintf(out->lock_path, sizeof(out->lock_path), "%s.lock", out->unix_path);
	return 0;
}

int
cpgd_remove_endpoint_files(const char *spec)
{
	CpgdEndpoint ep;

	if (cpgd_parse_endpoint(spec, &ep, 0, NULL, 0) != 0)
		return -1;
	if (ep.kind == CPGD_ENDPOINT_UNIX)
	{
		(void) unlink(ep.unix_path);
		(void) unlink(ep.lock_path);
	}
	return 0;
}

uint32_t
cpgd_rpc_req_payload_len(const PsChannel *ch, uint32_t page_size)
{
	uint32_t	max_pages;

	if (page_size == 0 || page_size > PS_IO_UNIT)
		return 0;
	max_pages = PS_IO_UNIT / page_size;

	switch ((PsOpcode) ch->opcode)
	{
		case PS_OP_EXTEND:
			return page_size;
		case PS_OP_WRITEV:
			if (ch->nblocks > max_pages)
				return 0;
			return ch->nblocks * page_size;
		case PS_OP_WAL_APPEND:
		case PS_OP_WAL_INDEX_ADD_BATCH:
		case PS_OP_CREATE_BRANCH:
		case PS_OP_ARCHIVE_PROGRESS_START:
		case PS_OP_ARCHIVE_PROGRESS_SAFE:
		case PS_OP_ARCHIVE_PROGRESS_FREEZE:
		case PS_OP_ARCHIVE_PROGRESS_PREPARE:
		case PS_OP_ARCHIVE_PROGRESS_ACTIVATE:
		case PS_OP_WAL_TIME_LOOKUP:
		case PS_OP_WAL_TIME_ADD:
		case PS_OP_WAL_TIME_TRACK:
		case PS_OP_WAL_TIME_SOURCE:
		case PS_OP_WAL_TIME_FLUSH:
		case PS_OP_WAL_TIME_STATUS:
			return ch->datalen <= PS_IO_UNIT ? ch->datalen : 0;
		default:
			return 0;
	}
}

uint32_t
cpgd_rpc_resp_payload_len(const PsChannel *ch, uint32_t page_size)
{
	uint32_t	max_pages;

	if (page_size == 0 || page_size > PS_IO_UNIT)
		return 0;
	max_pages = PS_IO_UNIT / page_size;

	switch ((PsOpcode) ch->opcode)
	{
		case PS_OP_READV:
		case PS_OP_READV_FSM:
			if (ch->status == PS_STATUS_OK && ch->nblocks <= max_pages)
				return ch->nblocks * page_size;
			return 0;
		case PS_OP_READ_AT:
		case PS_OP_WAL_BASE_READ:
			return page_size;
		case PS_OP_WAL_BASE_STATE:
			return ch->datalen <= PS_IO_UNIT ? ch->datalen : 0;
		case PS_OP_WAL_READ:
			if (ch->status == PS_STATUS_OK && ch->result <= PS_IO_UNIT)
				return ch->result;
			return 0;
		case PS_OP_WAL_INDEX_GET:
			if (ch->status == PS_STATUS_OK)
			{
				uint64_t bytes = (uint64_t) ch->result * sizeof(PsWalRec);

				if (bytes <= PS_IO_UNIT)
					return (uint32_t) bytes;
			}
			return 0;
		case PS_OP_RETENTION_PIN_GET:
		case PS_OP_RETENTION_PIN_LOOKUP:
		case PS_OP_RETENTION_PIN_RESERVE:
		case PS_OP_ARCHIVE_PROGRESS_SNAPSHOT:
		case PS_OP_ARCHIVE_PROGRESS_AUTHORIZED_SNAPSHOT:
		case PS_OP_ARCHIVE_PROGRESS_START:
		case PS_OP_ARCHIVE_PROGRESS_SAFE:
		case PS_OP_ARCHIVE_PROGRESS_FREEZE:
		case PS_OP_ARCHIVE_PROGRESS_PREPARE:
		case PS_OP_ARCHIVE_PROGRESS_ACTIVATE:
			return ch->datalen <= PS_IO_UNIT ? ch->datalen : 0;
		case PS_OP_WAL_TIME_LOOKUP:
		case PS_OP_WAL_TIME_SOURCE:
		case PS_OP_WAL_TIME_STATUS:
			if (ch->status == PS_STATUS_OK && ch->result == 1)
				return (uint32_t) sizeof(PsWalTimePoint);
			return 0;
		default:
			return 0;
	}
}

void
cpgd_rpc_meta_from_channel(const PsChannel *ch, uint32_t payload_len,
						   CpgdRpcMeta *meta)
{
	memset(meta, 0, sizeof(*meta));
	meta->opcode = ch->opcode;
	meta->is_redo = ch->is_redo;
	meta->skip_fsync = ch->skip_fsync;
	meta->blocknum = ch->blocknum;
	meta->nblocks = ch->nblocks;
	meta->old_nblocks = ch->old_nblocks;
	meta->timeline = ch->timeline;
	meta->parent_timeline = ch->parent_timeline;
	meta->datalen = ch->datalen;
	meta->pad1 = ch->pad1;
	meta->status = ch->status;
	meta->result = ch->result;
	meta->spcOid = ch->key.spcOid;
	meta->dbOid = ch->key.dbOid;
	meta->relNumber = ch->key.relNumber;
	meta->forkNum = ch->key.forkNum;
	meta->klass = ch->key.klass;
	meta->payload_len = payload_len;
	meta->req_lsn = ch->req_lsn;
	meta->req_floor_lsn = ch->req_floor_lsn;
	meta->req_seq = ch->req_seq;
	meta->incarnation = ch->incarnation;
}

void
cpgd_channel_from_rpc_meta(const CpgdRpcMeta *meta, PsChannel *ch)
{
	ch->opcode = meta->opcode;
	ch->is_redo = meta->is_redo;
	ch->skip_fsync = meta->skip_fsync;
	ch->blocknum = meta->blocknum;
	ch->nblocks = meta->nblocks;
	ch->old_nblocks = meta->old_nblocks;
	ch->timeline = meta->timeline;
	ch->parent_timeline = meta->parent_timeline;
	ch->datalen = meta->datalen;
	ch->pad1 = meta->pad1;
	ch->status = meta->status;
	ch->result = meta->result;
	ch->key.spcOid = meta->spcOid;
	ch->key.dbOid = meta->dbOid;
	ch->key.relNumber = meta->relNumber;
	ch->key.forkNum = meta->forkNum;
	ch->key.klass = meta->klass;
	ch->req_lsn = meta->req_lsn;
	ch->req_floor_lsn = meta->req_floor_lsn;
	ch->req_seq = meta->req_seq;
	ch->incarnation = meta->incarnation;
}
