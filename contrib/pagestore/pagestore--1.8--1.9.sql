/* contrib/pagestore/pagestore--1.8--1.9.sql */

CREATE FUNCTION pagestore_clone_branch_base(
    source_dir text, source_timeline integer, parent_timeline integer,
    source_incarnation bigint, checkpoint_redo pg_lsn, recovery_lsn pg_lsn,
    fork_lsn pg_lsn, target_lsn pg_lsn, expected_record pg_lsn,
    child_dir text, child_timeline integer, child_incarnation bigint)
RETURNS pg_lsn
AS 'MODULE_PATHNAME', 'pagestore_clone_branch_base'
LANGUAGE C STRICT PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION pagestore_clone_branch_base(text, integer, integer, bigint, pg_lsn, pg_lsn, pg_lsn, pg_lsn, pg_lsn, text, integer, bigint) FROM PUBLIC;
COMMENT ON FUNCTION pagestore_clone_branch_base(text, integer, integer, bigint, pg_lsn, pg_lsn, pg_lsn, pg_lsn, pg_lsn, text, integer, bigint) IS
'Controller only. Check a target with expected_record 0/0, then reuse the original frozen parent edge and bootstrap for an independent sibling.';
