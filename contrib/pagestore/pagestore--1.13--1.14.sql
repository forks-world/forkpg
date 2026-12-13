/* contrib/pagestore/pagestore--1.13--1.14.sql */
CREATE FUNCTION pagestore_reader_snapshot_status(
    OUT active_lsn pg_lsn, OUT pending_lsn pg_lsn, OUT reserved_lsn pg_lsn,
    OUT last_ready_lsn pg_lsn, OUT last_barrier_lsn pg_lsn,
    OUT failures_since_ready bigint, OUT recycled_jobs bigint,
    OUT skipped_fences bigint)
RETURNS record
AS 'MODULE_PATHNAME', 'pagestore_reader_snapshot_status'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION pagestore_reader_snapshot_status() FROM PUBLIC;
COMMENT ON FUNCTION pagestore_reader_snapshot_status() IS
'Local checkpoint reader job and publication progress since startup. Missing positions are NULL. READY alone does not establish a reader barrier.';
