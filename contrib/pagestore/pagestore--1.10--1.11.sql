/* contrib/pagestore/pagestore--1.10--1.11.sql */
CREATE FUNCTION pagestore_retire_history_snapshot(
    prepared_dir text, new_timeline integer, parent_timeline integer,
    incarnation bigint, checkpoint_redo pg_lsn, recovery_lsn pg_lsn, fork_lsn pg_lsn)
RETURNS boolean
AS 'MODULE_PATHNAME', 'pagestore_retire_history_snapshot'
LANGUAGE C STRICT PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION pagestore_retire_history_snapshot(text, integer, integer, bigint, pg_lsn, pg_lsn, pg_lsn) FROM PUBLIC;
COMMENT ON FUNCTION pagestore_retire_history_snapshot(text, integer, integer, bigint, pg_lsn, pg_lsn, pg_lsn) IS
'Begin deleting an unused sealed history snapshot. Returns false when a retention owner or descendant requires it.';
