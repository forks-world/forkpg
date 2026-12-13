/* contrib/pagestore/pagestore--1.11--1.12.sql */
CREATE FUNCTION pagestore_branch_lsn_at_time(
    recovery_lsn pg_lsn, fork_lsn pg_lsn, target_time timestamptz)
RETURNS pg_lsn
AS 'MODULE_PATHNAME', 'pagestore_branch_lsn_at_time'
LANGUAGE C STRICT PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION pagestore_branch_lsn_at_time(pg_lsn, pg_lsn, timestamptz) FROM PUBLIC;
COMMENT ON FUNCTION pagestore_branch_lsn_at_time(pg_lsn, pg_lsn, timestamptz) IS
'Scan archived parent WAL from an eligible online snapshot. Return the record end before the first later commit or abort, or NULL without a proven cut.';
