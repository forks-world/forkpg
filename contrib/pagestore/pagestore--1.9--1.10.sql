/* contrib/pagestore/pagestore--1.9--1.10.sql */
CREATE FUNCTION pagestore_share_branch_wal(
    prepared_dir text, new_timeline integer, parent_timeline integer,
    incarnation bigint, checkpoint_redo pg_lsn, recovery_lsn pg_lsn,
    fork_lsn pg_lsn, target_lsn pg_lsn, expected_record pg_lsn)
RETURNS pg_lsn
AS 'MODULE_PATHNAME', 'pagestore_share_branch_wal'
LANGUAGE C STRICT PARALLEL UNSAFE;

REVOKE ALL ON FUNCTION pagestore_share_branch_wal(text, integer, integer, bigint, pg_lsn, pg_lsn, pg_lsn, pg_lsn, pg_lsn) FROM PUBLIC;
COMMENT ON FUNCTION pagestore_share_branch_wal(text, integer, integer, bigint, pg_lsn, pg_lsn, pg_lsn, pg_lsn, pg_lsn) IS
'Bind a finite branch to a retained, bounded interval of its parent WAL. The page fork remains unchanged.';
