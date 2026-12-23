/*-------------------------------------------------------------------------
 *
 * cpgd_client.h
 *	  Freestanding C11 client library for the cpgd multiplexed UDS/TCP protocol.
 *
 * Pure C11 + POSIX sockets, zero PostgreSQL headers, zero shared memory.
 * Shared verbatim between forks-world/cpgd tools/tests and
 * forks-world/forkpg (backend_localsvc, pagestore_walrestore,
 * pagestore_control_restore).
 *
 *-------------------------------------------------------------------------
 */
#ifndef CPGD_CLIENT_H
#define CPGD_CLIENT_H

#include <stddef.h>
#include <stdint.h>

#include "cpgd_wire.h"

typedef struct CpgdClient
{
	int			fd;
	uint64_t	next_req_id;
	uint64_t	daemon_instance;
	uint32_t	protocol_version;
	uint32_t	page_size;
	uint32_t	io_unit;
	uint32_t	nshards;
	uint32_t	frontend_capabilities;
	int			use_crc32c;
} CpgdClient;

/* Initialize struct to disconnected state */
void		cpgd_client_init(CpgdClient *cl);

/* Connect to endpoint (unix:///..., /..., tcp://host:port) and perform HELLO.
 * expected_page_size == 0 accepts whatever page_size the daemon advertises.
 * Returns 0 on success, -1 on error (with errno set and optional errbuf filled). */
int			cpgd_client_connect(CpgdClient *cl, const char *endpoint,
								uint32_t expected_page_size, uint32_t required_caps,
								int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg,
								char *errbuf, size_t errlen);

/* Close the client connection (safe on already-closed or zeroed client). */
void		cpgd_client_close(CpgdClient *cl);

/* Execute a standard PsChannel RPC over the connected socket.
 * Fills ch->status, ch->result, metadata outputs, and ch->data response bytes.
 * Returns 0 on transport success (inspect ch->status for daemon result),
 * or -1 on transport/protocol/timeout/interrupt error (caller should close). */
int			cpgd_client_rpc(CpgdClient *cl, PsChannel *ch,
							int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg);

/* Connection-scoped checkpoint admission fence operations.
 * Returns 0 on transport success, -1 on transport error. */
int			cpgd_client_fence_begin(CpgdClient *cl, uint64_t redo_lsn,
									int *acquired, uint64_t *token,
									int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg);
int			cpgd_client_fence_active(CpgdClient *cl, uint64_t token, int *active,
									 int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg);
int			cpgd_client_fence_end(CpgdClient *cl, uint64_t token, int *released,
								  int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg);

/* Inspection & WAL vacuum control-plane RPCs */
int			cpgd_client_inspect_snapshot(CpgdClient *cl, CpgdInspectSnapshot *out,
										 int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg);
int			cpgd_client_inspect_relation(CpgdClient *cl,
										 uint32_t timeline, uint64_t expected_incarnation,
										 const PsKey *key, uint64_t lsn,
										 CpgdInspectRelationResp *out,
										 int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg);
int			cpgd_client_wal_vacuum(CpgdClient *cl, int status_only, uint32_t wait_seconds,
								   CpgdWalVacuumResp *out,
								   int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg);

/* Lightweight ping */
int			cpgd_client_ping(CpgdClient *cl, int timeout_ms,
							 CpgdInterruptFn intr_fn, void *intr_arg);

#endif							/* CPGD_CLIENT_H */
