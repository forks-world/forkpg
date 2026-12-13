/* contrib/pagestore/pagestore--1.7--1.8.sql */

CREATE FUNCTION pagestore_stage_branch_wal(
    prepared_dir text, new_timeline integer, parent_timeline integer,
    incarnation bigint, checkpoint_redo pg_lsn, recovery_lsn pg_lsn,
    fork_lsn pg_lsn, target_lsn pg_lsn, expected_record pg_lsn)
RETURNS pg_lsn
AS 'MODULE_PATHNAME', 'pagestore_stage_branch_wal'
LANGUAGE C STRICT PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION pagestore_stage_branch_wal(text, integer, integer, bigint, pg_lsn, pg_lsn, pg_lsn, pg_lsn, pg_lsn) FROM PUBLIC;
COMMENT ON FUNCTION pagestore_stage_branch_wal(text, integer, integer, bigint, pg_lsn, pg_lsn, pg_lsn, pg_lsn, pg_lsn) IS
'Controller only. Pass 0/0 to check an unused online branch, then the returned record start to stage the exact WAL prefix before first boot.';
