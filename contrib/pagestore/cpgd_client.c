/*-------------------------------------------------------------------------
 *
 * cpgd_client.c
 *	  Freestanding C11 client library for the cpgd multiplexed UDS/TCP protocol.
 *
 *-------------------------------------------------------------------------
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include "cpgd_client.h"

#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

void
cpgd_client_init(CpgdClient *cl)
{
	memset(cl, 0, sizeof(*cl));
	cl->fd = -1;
	cl->use_crc32c = 1;
}

void
cpgd_client_close(CpgdClient *cl)
{
	if (!cl)
		return;
	if (cl->fd >= 0)
	{
		close(cl->fd);
		cl->fd = -1;
	}
}

static uint64_t
client_next_req_id(CpgdClient *cl)
{
	cl->next_req_id++;
	if (cl->next_req_id == 0)
		cl->next_req_id = 1;
	return cl->next_req_id;
}

static int
connect_with_timeout(int fd, const struct sockaddr *sa, socklen_t salen,
					 int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg)
{
	int			flags = fcntl(fd, F_GETFL, 0);
	int			rc;
	struct timespec ts;
	uint64_t	deadline_ms = 0;

	/* Keep connected sockets nonblocking so cpgd_send_frame()/cpgd_recv_exact()
	 * never block unboundedly inside sendmsg()/send()/write()/recv(). */
	if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) != 0)
		return -1;

	if (timeout_ms > 0)
	{
		clock_gettime(CLOCK_MONOTONIC, &ts);
		deadline_ms = (uint64_t) ts.tv_sec * 1000ull +
			(uint64_t) ts.tv_nsec / 1000000ull + (uint64_t) timeout_ms;
	}

	for (;;)
	{
		rc = connect(fd, sa, salen);
		if (rc == 0)
			return 0;
		if (errno == EINTR)
			continue;
		/* On Linux AF_UNIX, EAGAIN means the listen backlog is momentarily full
		 * (not async EINPROGRESS); sleep briefly and retry connect(). */
		if (errno == EAGAIN && sa->sa_family == AF_UNIX)
		{
			struct timespec pause = {0, 2000000};	/* 2ms */

			if (intr_fn && intr_fn(intr_arg))
			{
				errno = EINTR;
				return -1;
			}
			if (timeout_ms > 0)
			{
				uint64_t	now_ms;

				clock_gettime(CLOCK_MONOTONIC, &ts);
				now_ms = (uint64_t) ts.tv_sec * 1000ull +
					(uint64_t) ts.tv_nsec / 1000000ull;
				if (now_ms >= deadline_ms)
				{
					errno = ETIMEDOUT;
					return -1;
				}
			}
			nanosleep(&pause, NULL);
			continue;
		}
		if (errno != EINPROGRESS)
			return -1;
		break;
	}

	for (;;)
	{
		struct pollfd pfd;
		int			wait_ms = 50;
		int			so_err = 0;
		socklen_t	so_len = sizeof(so_err);

		if (intr_fn && intr_fn(intr_arg))
		{
			errno = EINTR;
			return -1;
		}
		if (timeout_ms > 0)
		{
			uint64_t	now_ms;

			clock_gettime(CLOCK_MONOTONIC, &ts);
			now_ms = (uint64_t) ts.tv_sec * 1000ull +
				(uint64_t) ts.tv_nsec / 1000000ull;
			if (now_ms >= deadline_ms)
			{
				errno = ETIMEDOUT;
				return -1;
			}
			if (deadline_ms - now_ms < (uint64_t) wait_ms)
				wait_ms = (int) (deadline_ms - now_ms);
		}

		pfd.fd = fd;
		pfd.events = POLLOUT;
		pfd.revents = 0;
		rc = poll(&pfd, 1, wait_ms);
		if (rc < 0)
		{
			if (errno == EINTR)
				continue;
			return -1;
		}
		if (rc == 0)
			continue;
		if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &so_len) != 0)
			return -1;
		if (so_err != 0)
		{
			errno = so_err;
			return -1;
		}
		return 0;
	}
}

static int
dial_endpoint(const CpgdEndpoint *ep, int timeout_ms,
			  CpgdInterruptFn intr_fn, void *intr_arg,
			  char *errbuf, size_t errlen)
{
	if (ep->kind == CPGD_ENDPOINT_UNIX)
	{
		struct sockaddr_un addr;
		int			fd;

#ifdef SOCK_CLOEXEC
		fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
#else
		fd = socket(AF_UNIX, SOCK_STREAM, 0);
		if (fd >= 0)
			(void) fcntl(fd, F_SETFD, FD_CLOEXEC);
#endif
		if (fd < 0)
		{
			if (errbuf && errlen)
				snprintf(errbuf, errlen, "socket(AF_UNIX): %s", strerror(errno));
			return -1;
		}
		memset(&addr, 0, sizeof(addr));
		addr.sun_family = AF_UNIX;
		snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", ep->unix_path);
		if (connect_with_timeout(fd, (struct sockaddr *) &addr, sizeof(addr),
								 timeout_ms, intr_fn, intr_arg) != 0)
		{
			int			saved = errno;

			if (errbuf && errlen)
				snprintf(errbuf, errlen, "connect(%s): %s", ep->unix_path, strerror(saved));
			close(fd);
			errno = saved;
			return -1;
		}
		return fd;
	}
	else
	{
		struct addrinfo hints, *res = NULL, *ai;
		char		portbuf[16];
		int			gai;
		int			fd = -1;
		int			last_err = ECONNREFUSED;

		memset(&hints, 0, sizeof(hints));
		hints.ai_family = AF_UNSPEC;
		hints.ai_socktype = SOCK_STREAM;
		snprintf(portbuf, sizeof(portbuf), "%u", (unsigned) ep->port);
		gai = getaddrinfo(ep->host, portbuf, &hints, &res);
		if (gai != 0)
		{
			if (errbuf && errlen)
				snprintf(errbuf, errlen, "resolve %s:%u: %s",
						 ep->host, (unsigned) ep->port, gai_strerror(gai));
			errno = EHOSTUNREACH;
			return -1;
		}
		for (ai = res; ai != NULL; ai = ai->ai_next)
		{
			int			one = 1;

#ifdef SOCK_CLOEXEC
			fd = socket(ai->ai_family, ai->ai_socktype | SOCK_CLOEXEC, ai->ai_protocol);
#else
			fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
			if (fd >= 0)
				(void) fcntl(fd, F_SETFD, FD_CLOEXEC);
#endif
			if (fd < 0)
			{
				last_err = errno;
				continue;
			}
			(void) setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
			if (connect_with_timeout(fd, ai->ai_addr, ai->ai_addrlen,
									 timeout_ms, intr_fn, intr_arg) == 0)
				break;
			last_err = errno;
			close(fd);
			fd = -1;
		}
		freeaddrinfo(res);
		if (fd < 0)
		{
			if (errbuf && errlen)
				snprintf(errbuf, errlen, "connect(%s:%u): %s",
						 ep->host, (unsigned) ep->port, strerror(last_err));
			errno = last_err;
			return -1;
		}
		return fd;
	}
}

static int
recv_fixed_response(CpgdClient *cl, uint32_t expected_type, uint64_t expected_req_id,
					void *body, uint32_t expected_len,
					int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg)
{
	CpgdFrameHeader hdr;

	if (cpgd_recv_frame_header(cl->fd, &hdr, timeout_ms, intr_fn, intr_arg) != 0)
		return -1;
	if ((hdr.flags & CPGD_FLAG_RESPONSE) == 0 ||
		hdr.msg_type != expected_type ||
		hdr.req_id != expected_req_id ||
		hdr.body_len != expected_len)
	{
		errno = EPROTO;
		return -1;
	}
	if (expected_len > 0)
	{
		if (cpgd_recv_exact(cl->fd, body, expected_len, timeout_ms, intr_fn, intr_arg) != 0)
			return -1;
		if ((hdr.flags & CPGD_FLAG_CRC32C) != 0 &&
			cpgd_crc32c(0, body, expected_len) != hdr.body_crc)
		{
			errno = EPROTO;
			return -1;
		}
	}
	return 0;
}

int
cpgd_client_connect(CpgdClient *cl, const char *endpoint,
					uint32_t expected_page_size, uint32_t required_caps,
					int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg,
					char *errbuf, size_t errlen)
{
	CpgdEndpoint ep;
	CpgdHelloReq hreq;
	CpgdHelloResp hresp;
	uint64_t	req_id;
	uint16_t	flags;
	int			fd;

	cpgd_client_close(cl);
	cpgd_client_init(cl);

	if (cpgd_parse_endpoint(endpoint, &ep, 0, errbuf, errlen) != 0)
		return -1;

	fd = dial_endpoint(&ep, timeout_ms, intr_fn, intr_arg, errbuf, errlen);
	if (fd < 0)
		return -1;
	cl->fd = fd;

	memset(&hreq, 0, sizeof(hreq));
	hreq.wire_version = CPGD_WIRE_VERSION;
	hreq.expected_page_size = expected_page_size;
	hreq.required_caps = required_caps;
	hreq.client_pid = (uint32_t) getpid();

	req_id = client_next_req_id(cl);
	flags = cl->use_crc32c ? CPGD_FLAG_CRC32C : 0;
	if (cpgd_send_frame(cl->fd, flags, CPGD_MSG_HELLO, req_id,
						&hreq, (uint32_t) sizeof(hreq), NULL, 0,
						timeout_ms, intr_fn, intr_arg) != 0)
	{
		int			saved = errno;

		if (errbuf && errlen)
			snprintf(errbuf, errlen, "HELLO send failed: %s", strerror(saved));
		cpgd_client_close(cl);
		errno = saved;
		return -1;
	}
	if (recv_fixed_response(cl, CPGD_MSG_HELLO, req_id,
							&hresp, (uint32_t) sizeof(hresp),
							timeout_ms, intr_fn, intr_arg) != 0)
	{
		int			saved = errno;

		if (errbuf && errlen)
			snprintf(errbuf, errlen, "HELLO recv failed: %s", strerror(saved));
		cpgd_client_close(cl);
		errno = saved;
		return -1;
	}
	if (hresp.status != PS_STATUS_OK || hresp.wire_version != CPGD_WIRE_VERSION ||
		hresp.protocol_version != PS_SHM_VERSION ||
		hresp.page_size == 0 || hresp.page_size > PS_IO_UNIT ||
		hresp.io_unit != PS_IO_UNIT || hresp.nshards == 0 ||
		(expected_page_size != 0 && hresp.page_size != expected_page_size) ||
		(hresp.frontend_capabilities & required_caps) != required_caps)
	{
		if (errbuf && errlen)
			snprintf(errbuf, errlen,
					 "incompatible cpgd daemon (status=%u wire=%u proto=%u page_size=%u expected=%u caps=0x%x required=0x%x)",
					 hresp.status, hresp.wire_version, hresp.protocol_version,
					 hresp.page_size, expected_page_size,
					 hresp.frontend_capabilities, required_caps);
		cpgd_client_close(cl);
		errno = EPROTO;
		return -1;
	}

	cl->daemon_instance = hresp.daemon_instance;
	cl->protocol_version = hresp.protocol_version;
	cl->page_size = hresp.page_size;
	cl->io_unit = hresp.io_unit;
	cl->nshards = hresp.nshards;
	cl->frontend_capabilities = hresp.frontend_capabilities;
	return 0;
}

int
cpgd_client_rpc(CpgdClient *cl, PsChannel *ch,
				int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg)
{
	CpgdRpcMeta req_meta;
	CpgdRpcMeta resp_meta;
	CpgdFrameHeader hdr;
	uint32_t	req_plen;
	uint64_t	req_id;
	uint16_t	flags;

	if (cl == NULL || cl->fd < 0 || ch == NULL)
	{
		errno = ENOTCONN;
		return -1;
	}

	req_plen = cpgd_rpc_req_payload_len(ch, cl->page_size);
	cpgd_rpc_meta_from_channel(ch, req_plen, &req_meta);

	req_id = client_next_req_id(cl);
	flags = cl->use_crc32c ? CPGD_FLAG_CRC32C : 0;
	if (cpgd_send_frame(cl->fd, flags, CPGD_MSG_RPC, req_id,
						&req_meta, (uint32_t) sizeof(req_meta),
						req_plen > 0 ? ch->data : NULL, req_plen,
						timeout_ms, intr_fn, intr_arg) != 0)
		return -1;

	if (cpgd_recv_frame_header(cl->fd, &hdr, timeout_ms, intr_fn, intr_arg) != 0)
		return -1;
	if ((hdr.flags & CPGD_FLAG_RESPONSE) == 0 ||
		hdr.msg_type != CPGD_MSG_RPC ||
		hdr.req_id != req_id ||
		hdr.body_len < sizeof(resp_meta))
	{
		errno = EPROTO;
		return -1;
	}
	if (cpgd_recv_exact(cl->fd, &resp_meta, sizeof(resp_meta),
						timeout_ms, intr_fn, intr_arg) != 0)
		return -1;
	if (resp_meta.payload_len > PS_IO_UNIT ||
		hdr.body_len != sizeof(resp_meta) + resp_meta.payload_len)
	{
		errno = EPROTO;
		return -1;
	}
	if (resp_meta.payload_len > 0)
	{
		if (cpgd_recv_exact(cl->fd, ch->data, resp_meta.payload_len,
							timeout_ms, intr_fn, intr_arg) != 0)
			return -1;
	}
	if ((hdr.flags & CPGD_FLAG_CRC32C) != 0)
	{
		uint32_t	crc = cpgd_crc32c(0, &resp_meta, sizeof(resp_meta));

		if (resp_meta.payload_len > 0)
			crc = cpgd_crc32c(crc, ch->data, resp_meta.payload_len);
		if (crc != hdr.body_crc)
		{
			errno = EPROTO;
			return -1;
		}
	}
	cpgd_channel_from_rpc_meta(&resp_meta, ch);
	return 0;
}

int
cpgd_client_fence_begin(CpgdClient *cl, uint64_t redo_lsn,
						int *acquired, uint64_t *token,
						int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg)
{
	CpgdFenceBeginReq req;
	CpgdFenceBeginResp resp;
	uint64_t	req_id = client_next_req_id(cl);
	uint16_t	flags = cl->use_crc32c ? CPGD_FLAG_CRC32C : 0;

	if (cl == NULL || cl->fd < 0)
	{
		errno = ENOTCONN;
		return -1;
	}
	req.redo_lsn = redo_lsn;
	if (cpgd_send_frame(cl->fd, flags, CPGD_MSG_FENCE_BEGIN, req_id,
						&req, (uint32_t) sizeof(req), NULL, 0,
						timeout_ms, intr_fn, intr_arg) != 0)
		return -1;
	if (recv_fixed_response(cl, CPGD_MSG_FENCE_BEGIN, req_id,
							&resp, (uint32_t) sizeof(resp),
							timeout_ms, intr_fn, intr_arg) != 0)
		return -1;
	if (acquired)
		*acquired = resp.acquired != 0;
	if (token)
		*token = resp.token;
	return 0;
}

int
cpgd_client_fence_active(CpgdClient *cl, uint64_t token, int *active,
						 int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg)
{
	CpgdFenceTokenReq req;
	CpgdFenceStatusResp resp;
	uint64_t	req_id = client_next_req_id(cl);
	uint16_t	flags = cl->use_crc32c ? CPGD_FLAG_CRC32C : 0;

	if (cl == NULL || cl->fd < 0)
	{
		errno = ENOTCONN;
		return -1;
	}
	req.token = token;
	if (cpgd_send_frame(cl->fd, flags, CPGD_MSG_FENCE_ACTIVE, req_id,
						&req, (uint32_t) sizeof(req), NULL, 0,
						timeout_ms, intr_fn, intr_arg) != 0)
		return -1;
	if (recv_fixed_response(cl, CPGD_MSG_FENCE_ACTIVE, req_id,
							&resp, (uint32_t) sizeof(resp),
							timeout_ms, intr_fn, intr_arg) != 0)
		return -1;
	if (active)
		*active = resp.ok != 0;
	return 0;
}

int
cpgd_client_fence_end(CpgdClient *cl, uint64_t token, int *released,
					  int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg)
{
	CpgdFenceTokenReq req;
	CpgdFenceStatusResp resp;
	uint64_t	req_id = client_next_req_id(cl);
	uint16_t	flags = cl->use_crc32c ? CPGD_FLAG_CRC32C : 0;

	if (cl == NULL || cl->fd < 0)
	{
		errno = ENOTCONN;
		return -1;
	}
	req.token = token;
	if (cpgd_send_frame(cl->fd, flags, CPGD_MSG_FENCE_END, req_id,
						&req, (uint32_t) sizeof(req), NULL, 0,
						timeout_ms, intr_fn, intr_arg) != 0)
		return -1;
	if (recv_fixed_response(cl, CPGD_MSG_FENCE_END, req_id,
							&resp, (uint32_t) sizeof(resp),
							timeout_ms, intr_fn, intr_arg) != 0)
		return -1;
	if (released)
		*released = resp.ok != 0;
	return 0;
}

int
cpgd_client_inspect_snapshot(CpgdClient *cl, CpgdInspectSnapshot *out,
							 int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg)
{
	uint64_t	req_id = client_next_req_id(cl);
	uint16_t	flags = cl->use_crc32c ? CPGD_FLAG_CRC32C : 0;

	if (cl == NULL || cl->fd < 0 || out == NULL)
	{
		errno = EINVAL;
		return -1;
	}
	if (cpgd_send_frame(cl->fd, flags, CPGD_MSG_INSPECT_SNAPSHOT, req_id,
						NULL, 0, NULL, 0,
						timeout_ms, intr_fn, intr_arg) != 0)
		return -1;
	return recv_fixed_response(cl, CPGD_MSG_INSPECT_SNAPSHOT, req_id,
							   out, (uint32_t) sizeof(*out),
							   timeout_ms, intr_fn, intr_arg);
}

int
cpgd_client_inspect_relation(CpgdClient *cl,
							 uint32_t timeline, uint64_t expected_incarnation,
							 const PsKey *key, uint64_t lsn,
							 CpgdInspectRelationResp *out,
							 int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg)
{
	CpgdInspectRelationReq req;
	uint64_t	req_id = client_next_req_id(cl);
	uint16_t	flags = cl->use_crc32c ? CPGD_FLAG_CRC32C : 0;

	if (cl == NULL || cl->fd < 0 || key == NULL || out == NULL)
	{
		errno = EINVAL;
		return -1;
	}
	memset(&req, 0, sizeof(req));
	req.timeline = timeline;
	req.expected_incarnation = expected_incarnation;
	req.lsn = lsn;
	req.key = *key;
	if (cpgd_send_frame(cl->fd, flags, CPGD_MSG_INSPECT_RELATION, req_id,
						&req, (uint32_t) sizeof(req), NULL, 0,
						timeout_ms, intr_fn, intr_arg) != 0)
		return -1;
	return recv_fixed_response(cl, CPGD_MSG_INSPECT_RELATION, req_id,
							   out, (uint32_t) sizeof(*out),
							   timeout_ms, intr_fn, intr_arg);
}

int
cpgd_client_wal_vacuum(CpgdClient *cl, int status_only, uint32_t wait_seconds,
					   CpgdWalVacuumResp *out,
					   int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg)
{
	CpgdWalVacuumReq req;
	uint64_t	req_id = client_next_req_id(cl);
	uint16_t	flags = cl->use_crc32c ? CPGD_FLAG_CRC32C : 0;

	if (cl == NULL || cl->fd < 0 || out == NULL)
	{
		errno = EINVAL;
		return -1;
	}
	req.status_only = status_only ? 1u : 0u;
	req.wait_seconds = wait_seconds;
	if (cpgd_send_frame(cl->fd, flags, CPGD_MSG_WAL_VACUUM, req_id,
						&req, (uint32_t) sizeof(req), NULL, 0,
						timeout_ms, intr_fn, intr_arg) != 0)
		return -1;
	return recv_fixed_response(cl, CPGD_MSG_WAL_VACUUM, req_id,
							   out, (uint32_t) sizeof(*out),
							   timeout_ms, intr_fn, intr_arg);
}

int
cpgd_client_ping(CpgdClient *cl, int timeout_ms,
				 CpgdInterruptFn intr_fn, void *intr_arg)
{
	uint64_t	req_id = client_next_req_id(cl);
	uint16_t	flags = cl->use_crc32c ? CPGD_FLAG_CRC32C : 0;

	if (cl == NULL || cl->fd < 0)
	{
		errno = ENOTCONN;
		return -1;
	}
	if (cpgd_send_frame(cl->fd, flags, CPGD_MSG_PING, req_id,
						NULL, 0, NULL, 0,
						timeout_ms, intr_fn, intr_arg) != 0)
		return -1;
	return recv_fixed_response(cl, CPGD_MSG_PING, req_id,
							   NULL, 0,
							   timeout_ms, intr_fn, intr_arg);
}
