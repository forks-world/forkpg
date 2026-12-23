/*-------------------------------------------------------------------------
 *
 * cpgd_wire.h
 *	  Multiplexed UDS/TCP framed wire protocol codec for cpgd.
 *
 * Pure C11 + POSIX sockets, zero PostgreSQL headers, zero shared memory.
 * Shared verbatim between forks-world/cpgd (server + tools) and
 * forks-world/forkpg (backend_localsvc + restore tools).
 *
 *-------------------------------------------------------------------------
 */
#ifndef CPGD_WIRE_H
#define CPGD_WIRE_H

#include <stddef.h>
#include <stdint.h>

#include "pagestore_ipc.h"

#define CPGD_WIRE_MAGIC			UINT32_C(0x44475043)	/* "CPGD" */
#define CPGD_WIRE_VERSION		1u
#define CPGD_FRAME_HEADER_SIZE	32u
#define CPGD_MAX_FRAME_BODY		(4u * 1024u * 1024u)

/* Frame header flags */
#define CPGD_FLAG_RESPONSE		(1u << 0)
#define CPGD_FLAG_CRC32C		(1u << 1)

/* Message types */
typedef enum CpgdMsgType
{
	CPGD_MSG_HELLO            = 1,
	CPGD_MSG_RPC              = 2,
	CPGD_MSG_FENCE_BEGIN      = 3,
	CPGD_MSG_FENCE_ACTIVE     = 4,
	CPGD_MSG_FENCE_END        = 5,
	CPGD_MSG_INSPECT_SNAPSHOT = 6,
	CPGD_MSG_INSPECT_RELATION = 7,
	CPGD_MSG_WAL_VACUUM       = 8,
	CPGD_MSG_PING             = 9,
} CpgdMsgType;

/* Decoded 32-byte frame header */
typedef struct CpgdFrameHeader
{
	uint32_t	magic;
	uint16_t	version;
	uint16_t	flags;
	uint32_t	msg_type;
	uint32_t	body_len;
	uint64_t	req_id;
	uint32_t	header_crc;
	uint32_t	body_crc;
} CpgdFrameHeader;

/* Handshake payloads (little-endian wire structs) */
typedef struct CpgdHelloReq
{
	uint32_t	wire_version;
	uint32_t	expected_page_size;	/* 0 = accept daemon's configured page_size */
	uint32_t	required_caps;		/* PS_FRONTEND_CAP_* */
	uint32_t	client_pid;			/* diagnostic only */
} CpgdHelloReq;

typedef struct CpgdHelloResp
{
	uint32_t	status;				/* PS_STATUS_OK or PS_STATUS_ERROR */
	uint32_t	wire_version;
	uint32_t	protocol_version;	/* PS_SHM_VERSION */
	uint32_t	page_size;
	uint32_t	io_unit;
	uint32_t	nshards;
	uint32_t	frontend_capabilities;
	uint32_t	reserved;
	uint64_t	daemon_instance;
} CpgdHelloResp;

/* Compact fixed metadata envelope for CPGD_MSG_RPC (112 bytes), followed on
 * the wire by only the exact variable-length payload bytes (0..PS_IO_UNIT). */
typedef struct CpgdRpcMeta
{
	uint32_t	opcode;
	uint32_t	is_redo;
	uint32_t	skip_fsync;
	uint32_t	blocknum;
	uint32_t	nblocks;
	uint32_t	old_nblocks;
	uint32_t	timeline;
	uint32_t	parent_timeline;
	uint32_t	datalen;
	uint32_t	pad1;
	uint32_t	status;
	uint32_t	result;
	uint32_t	spcOid;
	uint32_t	dbOid;
	uint32_t	relNumber;
	int32_t		forkNum;
	uint32_t	klass;
	uint32_t	payload_len;
	uint64_t	req_lsn;
	uint64_t	req_floor_lsn;
	uint64_t	req_seq;
	uint64_t	incarnation;
} CpgdRpcMeta;

/* Admission fence RPC payloads */
typedef struct CpgdFenceBeginReq
{
	uint64_t	redo_lsn;
} CpgdFenceBeginReq;

typedef struct CpgdFenceBeginResp
{
	uint32_t	acquired;
	uint32_t	reserved;
	uint64_t	token;
} CpgdFenceBeginResp;

typedef struct CpgdFenceTokenReq
{
	uint64_t	token;
} CpgdFenceTokenReq;

typedef struct CpgdFenceStatusResp
{
	uint32_t	ok;
	uint32_t	reserved;
} CpgdFenceStatusResp;

/* Relation inspection RPC payloads */
typedef struct CpgdInspectRelationReq
{
	uint32_t	timeline;
	uint32_t	reserved;
	uint64_t	expected_incarnation;
	uint64_t	lsn;
	PsKey		key;
} CpgdInspectRelationReq;

typedef struct CpgdInspectRelationResp
{
	uint32_t	status;
	uint32_t	reserved;
	PsInspectionRelationResult relation;
} CpgdInspectRelationResp;

/* Consistent snapshot of daemon health/inspection/backpressure/vacuum state */
typedef struct CpgdInspectSnapshot
{
	uint32_t	protocol_version;
	uint32_t	page_size;
	uint32_t	io_unit;
	uint32_t	nchannels;			/* max/active concurrency hint */
	uint32_t	nshards;
	uint32_t	frontend_capabilities;
	uint64_t	daemon_instance;
	uint64_t	admission_fence_epoch;
	uint64_t	admission_pending_epoch;
	uint64_t	admission_pending_lsn;
	uint64_t	wal_index_pending_bytes;
	uint32_t	wal_index_lagging_timelines;
	uint32_t	active_connections;
	uint64_t	page_prune_compactions;
	uint64_t	page_prune_versions_scanned;
	uint64_t	page_prune_versions_kept;
	uint64_t	page_prune_versions_deleted;
	PsBackpressureMetrics page_backpressure;
	PsBackpressureMetrics wal_backpressure;
	PsBackpressureMetrics walidx_backpressure;
	PsBackpressureMetrics forkmeta_backpressure;
	PsInspectionMetrics inspection;
	PsCompactionMetrics compaction;
	PsWalVacuum wal_vacuum;
	PsControlRetirementStatus control_retirement[PS_INSPECTION_MAX_TIMELINES];
} CpgdInspectSnapshot;

/* WAL vacuum RPC payloads */
typedef struct CpgdWalVacuumReq
{
	uint32_t	status_only;
	uint32_t	wait_seconds;
} CpgdWalVacuumReq;

typedef struct CpgdWalVacuumResp
{
	uint32_t	status;
	uint32_t	reserved;
	uint64_t	ticket;
	PsWalVacuum wal_vacuum;
	PsControlRetirementStatus control_retirement[PS_INSPECTION_MAX_TIMELINES];
} CpgdWalVacuumResp;

/* Parsed endpoint address */
typedef enum CpgdEndpointKind
{
	CPGD_ENDPOINT_UNIX = 1,
	CPGD_ENDPOINT_TCP  = 2,
} CpgdEndpointKind;

typedef struct CpgdEndpoint
{
	CpgdEndpointKind kind;
	char		unix_path[108];		/* matches struct sockaddr_un.sun_path */
	char		lock_path[160];		/* UDS exclusive daemon lock path */
	char		host[256];
	uint16_t	port;
	int			is_short_name;		/* 1 if mapped from short "/name" */
} CpgdEndpoint;

/* Interrupt callback: return non-zero to abort blocking socket I/O */
typedef int (*CpgdInterruptFn)(void *arg);

/* CRC32C (Castagnoli) */
uint32_t	cpgd_crc32c(uint32_t init, const void *data, size_t len);

/* Endpoint parsing & private UDS directory creation */
int			cpgd_parse_endpoint(const char *spec, CpgdEndpoint *out,
								int create_parent_dir, char *errbuf, size_t errlen);
int			cpgd_remove_endpoint_files(const char *spec);

/* Frame header encode/decode */
void		cpgd_encode_frame_header(const CpgdFrameHeader *hdr, unsigned char out[CPGD_FRAME_HEADER_SIZE]);
int			cpgd_decode_frame_header(const unsigned char in[CPGD_FRAME_HEADER_SIZE], CpgdFrameHeader *out);

/* Socket performance tuning (1 MiB send/recv buffers + TCP_NODELAY) */
void		cpgd_tune_socket(int fd, int is_tcp);

/* Framed socket I/O (handles EINTR, partial reads/writes, timeout, interrupt cb) */
int			cpgd_send_frame(int fd, uint16_t flags, uint32_t msg_type, uint64_t req_id,
							const void *body, uint32_t body_len,
							const void *extra, uint32_t extra_len,
							int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg);

int			cpgd_recv_frame_header(int fd, CpgdFrameHeader *hdr,
								   int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg);
int			cpgd_recv_exact(int fd, void *buf, size_t len,
							int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg);

/* Lockstep single-syscall recvmsg() gather for client responses (header + meta + extra) */
int			cpgd_recv_frame_gather(int fd, CpgdFrameHeader *hdr,
								   void *meta, uint32_t meta_len,
								   void *extra, uint32_t extra_max,
								   int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg);

/* Per-connection buffered reader for server threads (reduces 3 recv() to 1) */
typedef struct CpgdRxBuf
{
	unsigned char *buf;
	size_t		cap;
	size_t		off;
	size_t		len;
} CpgdRxBuf;

int			cpgd_rxbuf_init(CpgdRxBuf *rb, size_t cap);
void		cpgd_rxbuf_free(CpgdRxBuf *rb);
int			cpgd_rxbuf_recv_exact(int fd, CpgdRxBuf *rb, void *dst, size_t len,
								  int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg);
int			cpgd_rxbuf_recv_frame_header(int fd, CpgdRxBuf *rb, CpgdFrameHeader *hdr,
										 int timeout_ms, CpgdInterruptFn intr_fn, void *intr_arg);

/* PsChannel <-> CpgdRpcMeta helpers & exact payload sizing */
uint32_t	cpgd_rpc_req_payload_len(const PsChannel *ch, uint32_t page_size);
uint32_t	cpgd_rpc_resp_payload_len(const PsChannel *ch, uint32_t page_size);
void		cpgd_rpc_meta_from_channel(const PsChannel *ch, uint32_t payload_len, CpgdRpcMeta *meta);
void		cpgd_channel_from_rpc_meta(const CpgdRpcMeta *meta, PsChannel *ch);

#endif							/* CPGD_WIRE_H */
