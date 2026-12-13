/* contrib/pagestore/pagestore--1.6--1.7.sql */

CREATE FUNCTION pagestore_prepare_branch_online(
    target_dir text, new_timeline integer, parent_timeline integer,
    base_lsn pg_lsn, checkpoint_redo pg_lsn, fork_lsn pg_lsn,
    incarnation bigint, OUT seeded_slru_pages bigint, OUT recovery_lsn pg_lsn)
RETURNS record
AS 'MODULE_PATHNAME', 'pagestore_prepare_branch_online'
LANGUAGE C STRICT PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION pagestore_prepare_branch_online(text, integer, integer, pg_lsn, pg_lsn, pg_lsn, bigint) FROM PUBLIC;
COMMENT ON FUNCTION pagestore_prepare_branch_online(text, integer, integer, pg_lsn, pg_lsn, pg_lsn, bigint) IS
'Online branch controller only. Prepare on the paused materializer of a WAL-only writer and return the inclusive recovery target.';
