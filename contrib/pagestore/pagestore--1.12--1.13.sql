/* contrib/pagestore/pagestore--1.12--1.13.sql */
CREATE FUNCTION pagestore_wal_time_index_status(
    OUT supported boolean, OUT fork_lsn pg_lsn, OUT archived_lsn pg_lsn,
    OUT indexed_lsn pg_lsn, OUT persisted_lsn pg_lsn, OUT lag_bytes bigint,
    OUT rate_limit_mb integer)
RETURNS record
AS 'MODULE_PATHNAME', 'pagestore_wal_time_index_status'
LANGUAGE C VOLATILE PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION pagestore_wal_time_index_status() FROM PUBLIC;
COMMENT ON FUNCTION pagestore_wal_time_index_status() IS
'Show complete archived WAL, the active branch time index and its checkpoint. Missing horizons are NULL. Rate is in MiB/s, zero pauses the worker.';
