#!/usr/bin/env bash
#
# mvp_golden_test.sh -- compose the pagestore MVP data path in one topology.
#
# The test deliberately starts with a WAL-only writer: its relation pages stay
# local while a separate recovery worker replays archived WAL with route_all=on.
# Once the worker has published a durable materialized horizon past the chosen
# workload checkpoint, the test forks at that horizon, restarts the store and
# both parent processes, and boots an independent branch compute.  The parent then advances
# and is materialized past the fork, proving that the branch's ancestry cutoff
# -- rather than timing or a missing parent page -- provides isolation.
#
# Pass the meson build dir as $1. With --online, hold a writer transaction
# open across preparation, crash the controller, and boot through the switch
# record while the original postmaster keeps serving clients. With --at-lsn,
# additionally stage mixed writes up to a later record inside a WAL segment.
#
set -uo pipefail

BUILD=${1:?usage: mvp_golden_test.sh <meson-build-dir>}
BUILD=$(CDPATH= cd -- "$BUILD" && pwd) || {
	echo "FAIL - cannot resolve build directory: $BUILD"
	exit 1
}
ONLINE=${2:-}
AT_LSN=
HISTORY=
if [ "$ONLINE" = --history ]; then
	HISTORY=yes
	ONLINE=--at-lsn
fi
if [ "$ONLINE" = --at-lsn ]; then
	AT_LSN=yes
	ONLINE=--online
fi
if [ -n "$ONLINE" ] && [ "$ONLINE" != --online ]; then
	echo "usage: $0 BUILD [--online|--at-lsn|--history]" >&2
	exit 2
fi
PGCTL=$(find "$BUILD/tmp_install" -path '*/bin/pg_ctl' -type f 2>/dev/null | head -1)
[ -z "$PGCTL" ] && { echo "FAIL - no tmp_install"; exit 1; }
BIN=$(dirname "$PGCTL")
ROOT=$(dirname "$BIN")
export LD_LIBRARY_PATH="$ROOT/lib:$ROOT/lib64"
SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=cpgd_env.sh
. "$SCRIPT_DIR/cpgd_env.sh"
DAEMON=$(cpgd_find_bin cpgd)
IMPORT=$(cpgd_find_bin cpgd_import)
INSPECT=$(cpgd_find_bin cpgd_inspect)
WALRESTORE="$BUILD/contrib/pagestore/pagestore_walrestore"
CONTROLRESTORE="$BUILD/contrib/pagestore/pagestore_control_restore"
BRANCHPREP="$BIN/pagestore_branch_prepare"

TMPROOT=$(mktemp -d)
WRITER="$TMPROOT/writer"
MATERIALIZER="$TMPROOT/materializer"
BRANCH="$TMPROOT/branch"
PREPARED="$TMPROOT/prepared"
STORE="$TMPROOT/store"
BRANCH_SCRATCH="$TMPROOT/branch-walredo"
PRIVATE_SOCKET="$TMPROOT/private-writer-socket"
BRANCH_CONFIG="$TMPROOT/branch-prepare.json"
BRANCH_FAULT_CONTROL="$TMPROOT/branch-prepare-fault-control"
SHM=/psmvpgolden_$$
WPORT=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')
MPORT=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')
BPORT=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')
PRIVATE_PORT=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')
WP=("$BIN/psql" -h 127.0.0.1 -p "$WPORT" -U postgres -tA -v ON_ERROR_STOP=1)
MP=("$BIN/psql" -h 127.0.0.1 -p "$MPORT" -U postgres -tA -v ON_ERROR_STOP=1)
BP=("$BIN/psql" -h 127.0.0.1 -p "$BPORT" -U postgres -tA -v ON_ERROR_STOP=1)
RWP=("$BIN/psql" -h "$PRIVATE_SOCKET" -p "$PRIVATE_PORT" -U postgres -tA -v ON_ERROR_STOP=1)

cleanup()
{
	if [ -n "${supervisor_pid:-}" ]; then
		kill "$supervisor_pid" 2>/dev/null || true
		wait "$supervisor_pid" 2>/dev/null || true
	fi
	for sibling in "$TMPROOT"/sibling-*/data/postmaster.pid "$TMPROOT"/compute/data/postmaster.pid; do
		[ ! -f "$sibling" ] || "$BIN/pg_ctl" -D "${sibling%/*}" -m immediate -w stop >/dev/null 2>&1 || true
	done
	"$BIN/pg_ctl" -D "$BRANCH" -m immediate -w stop >/dev/null 2>&1 || true
	"$BIN/pg_ctl" -D "$MATERIALIZER" -m immediate -w stop >/dev/null 2>&1 || true
	"$BIN/pg_ctl" -D "$WRITER" -m immediate -w stop >/dev/null 2>&1 || true
	if [ -n "${DPID:-}" ]; then
		kill "$DPID" 2>/dev/null || true
		wait "$DPID" 2>/dev/null || true
	fi
	rm -rf "$TMPROOT"
	cpgd_cleanup_endpoint "$SHM"
}
trap cleanup EXIT

fail()
{
	echo "FAIL - $1"
	echo "writer log:"
	tail -30 "$WRITER/writer.log" 2>/dev/null || true
	echo "materializer log:"
	tail -40 "$MATERIALIZER/materializer.log" 2>/dev/null || true
	echo "branch log:"
	tail -40 "$BRANCH/branch.log" 2>/dev/null || true
	tail -30 "$TMPROOT"/compute/postgres.log "$TMPROOT"/sibling-*/postgres.log 2>/dev/null || true
	echo "daemon/import log:"
	tail -40 "$TMPROOT/daemon.log" "$TMPROOT/import.log" 2>/dev/null || true
	exit 1
}

assert_eq()
{
	local actual=$1 expected=$2 message=$3

	[ "$actual" = "$expected" ] ||
		fail "$message (got '$actual', expected '$expected')"
	echo "ok   - $message"
}

wal_segment_size()
{
	local data_dir=$1 size=

	size=$("$BIN/pg_controldata" "$data_dir" |
		awk -F': *' '$1 == "Bytes per WAL segment" { print $2; exit }') || return 1
	case "$size" in
		''|*[!0-9]*) return 1 ;;
	esac
	printf '%s\n' "$size"
}

start_daemon()
{
	"$DAEMON" --endpoint "$SHM" --store "$STORE" >>"$TMPROOT/daemon.log" 2>&1 &
	DPID=$!
	for _ in $(seq 1 200); do
		kill -0 "$DPID" 2>/dev/null || return 1
		if "$INSPECT" --endpoint "$SHM" health >/dev/null 2>&1; then
			return 0
		fi
		sleep 0.05
	done
	return 1
}

stop_daemon()
{
	[ -n "${DPID:-}" ] || return 0
	kill "$DPID" 2>/dev/null || return 1
	wait "$DPID" || return 1
	DPID=
}

# Finish the segment containing the writer's current durable position and wait
# for archive_library to append it to the store.
archive_current_wal()
{
	local switch_lsn target

	switch_lsn=$("${WP[@]}" -c "SELECT pg_switch_wal();") || return 1
	target=$("${WP[@]}" -c "SELECT pg_walfile_name('$switch_lsn'::pg_lsn - 1);") || return 1
	for _ in $(seq 1 300); do
		[ -f "$WRITER/pg_wal/archive_status/$target.done" ] && return 0
		sleep 0.1
	done
	echo "archive did not mark $target done" >&2
	"${WP[@]}" -c "SELECT archived_count, failed_count, last_archived_wal,
		last_failed_wal FROM pg_stat_archiver;" >&2 || true
	return 1
}

wait_materializer_note()
{
	local id=$1 expected=$2 value=

	for _ in $(seq 1 400); do
		value=$("${MP[@]}" -c "SELECT note FROM mvp_golden WHERE id=$id;" \
			2>/dev/null || true)
		[ "$value" = "$expected" ] && return 0
		sleep 0.1
	done
	echo "materializer returned '${value:-}', expected '$expected' for row $id" >&2
	return 1
}

wait_replay_lsn()
{
	local target=$1 reached=

	for _ in $(seq 1 400); do
		reached=$("${MP[@]}" -c \
			"SELECT pg_last_wal_replay_lsn() >= '$target'::pg_lsn;" \
			2>/dev/null || true)
		[ "$reached" = "t" ] && return 0
		sleep 0.1
	done
	echo "materializer did not replay through $target" >&2
	return 1
}

wait_recovery_paused()
{
	local state=

	for _ in $(seq 1 400); do
		state=$("${MP[@]}" -c "SELECT pg_get_wal_replay_pause_state();" \
			2>/dev/null || true)
		[ "$state" = "paused" ] && return 0
		sleep 0.1
	done
	echo "materializer recovery pause state is '${state:-unknown}'" >&2
	return 1
}

wait_branch_promotion()
{
	local recovering=

	for _ in $(seq 1 400); do
		recovering=$("${BP[@]}" -c "SELECT pg_is_in_recovery();" \
			2>/dev/null || true)
		[ "$recovering" = "f" ] && return 0
		sleep 0.1
	done
	echo "branch recovery state is '${recovering:-unknown}'" >&2
	return 1
}

wait_materialized_lsn()
{
	local target=$1 reached=

	for _ in $(seq 1 400); do
		reached=$("${MP[@]}" -c \
			"SELECT pagestore_ext.pagestore_materialized_wal_lsn() >= '$target'::pg_lsn;" \
			2>/dev/null || true)
		[ "$reached" = "t" ] && return 0
		sleep 0.1
	done
	echo "durable materialized horizon did not reach $target" >&2
	return 1
}

wait_branch_promoted()
{
	local in_recovery=

	for _ in $(seq 1 400); do
		in_recovery=$("${BP[@]}" -c "SELECT pg_is_in_recovery();" \
			2>/dev/null || true)
		[ "$in_recovery" = "f" ] && return 0
		sleep 0.1
	done
	echo "branch recovery state is '${in_recovery:-unknown}'" >&2
	return 1
}

mkdir -p "$STORE" "$PREPARED"
"$BIN/initdb" -D "$WRITER" -U postgres -A trust >/dev/null 2>&1 ||
	fail "writer initdb failed"
start_daemon || fail "pagestore daemon did not become ready"
"$IMPORT" --endpoint "$SHM" --pgdata "$WRITER" >"$TMPROOT/import.log" 2>&1 ||
	fail "could not import the base cluster"

cat >> "$WRITER/postgresql.conf" <<EOF
shared_preload_libraries = 'pagestore'
pagestore.backend = 'localsvc'
pagestore.endpoint = '$SHM'
pagestore.route_all = off
pagestore.timeline = 0
io_method = sync
recovery_prefetch = try
archive_mode = on
archive_library = 'pagestore'
listen_addresses = '127.0.0.1'
port = $WPORT
track_commit_timestamp = on
EOF
if [ -n "$HISTORY" ]; then
	echo 'pagestore.wal_time_index_rate_mb = 0' >>"$WRITER/postgresql.conf"
fi

"$BIN/pg_ctl" -D "$WRITER" -l "$WRITER/writer.log" -w start >/dev/null 2>&1 ||
	fail "WAL-only writer did not start"
"${WP[@]}" -c "SELECT 1;" >/dev/null || fail "writer is not accepting connections"

# The worker gets only a physical base.  All later relation contents must come
# from archive recovery and must be written into pagestore by route_all.
"$BIN/pg_basebackup" -h 127.0.0.1 -p "$WPORT" -U postgres \
	-D "$MATERIALIZER" --wal-method=none --checkpoint=fast >/dev/null 2>&1 ||
	fail "could not create the materializer base backup"
materializer_wal_segment_size=$(wal_segment_size "$MATERIALIZER") ||
	fail "could not read materializer WAL segment size"
archive_current_wal || fail "base-backup WAL did not reach pagestore"

cat >> "$MATERIALIZER/postgresql.conf" <<EOF
pagestore.route_all = on
pagestore.materializer = on
pagestore.retention_owner_id = '1'
pagestore.retention_owner_generation = '1'
unix_socket_directories = '$TMPROOT'
archive_mode = off
listen_addresses = '127.0.0.1'
port = $MPORT
hot_standby = on
track_commit_timestamp = on
restore_command = '$WALRESTORE --shm $SHM --timeline 0 --incarnation 1 --segsize $materializer_wal_segment_size %f %p'
EOF
touch "$MATERIALIZER/standby.signal"
find "$MATERIALIZER/pg_wal" -maxdepth 1 -type f -name '0000000*' -delete ||
	fail "could not remove copied materializer WAL"

"$BIN/pg_ctl" -D "$MATERIALIZER" -l "$MATERIALIZER/materializer.log" \
	-w start >/dev/null 2>&1 || fail "continuous materializer did not start"
assert_eq "$("${MP[@]}" -c "SELECT pg_is_in_recovery();")" "t" \
	"materializer is a distinct recovery compute"

"${WP[@]}" -c "CREATE SCHEMA pagestore_ext;
	CREATE EXTENSION pagestore WITH SCHEMA pagestore_ext VERSION '1.0';
	ALTER EXTENSION pagestore UPDATE TO '1.1';
	ALTER EXTENSION pagestore UPDATE TO '1.2';
	ALTER EXTENSION pagestore UPDATE TO '1.3';
	ALTER EXTENSION pagestore UPDATE TO '1.4';
	ALTER EXTENSION pagestore UPDATE TO '1.5';
    ALTER EXTENSION pagestore UPDATE TO '1.6';" >/dev/null ||
fail "could not install the extension upgrade chain"
assert_eq "$("${WP[@]}" -c "SELECT extversion FROM pg_extension WHERE extname = 'pagestore';")" "1.6" \
	"extension upgrades from 1.0 through 1.1 and 1.2 to 1.6"
api_count=$("${WP[@]}" -c "SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'pagestore_ext' AND p.oid IN ('pagestore_ext.pagestore_create_branch_with_incarnation(integer,integer,bigint,pg_lsn)'::regprocedure, 'pagestore_ext.pagestore_prepare_branch_from_control(text,integer,integer,pg_lsn,pg_lsn,pg_lsn,bigint)'::regprocedure, 'pagestore_ext.pagestore_retention_drop_with_incarnation(integer,integer,bigint,bigint,bigint)'::regprocedure, 'pagestore_ext.pagestore_timeline_state(integer)'::regprocedure, 'pagestore_ext.pagestore_delete_branch(integer,bigint)'::regprocedure, 'pagestore_ext.pagestore_prepare_branch_from_control(text,integer,integer,pg_lsn,pg_lsn,pg_lsn,bigint,boolean)'::regprocedure, 'pagestore_ext.pagestore_branch_window_open()'::regprocedure, 'pagestore_ext.pagestore_prepare_branch_from_window(text,integer,integer,pg_lsn,pg_lsn,pg_lsn,bigint,xid8,integer)'::regprocedure, 'pagestore_ext.pagestore_branch_snapshot_is_safe(integer,bigint)'::regprocedure);")
assert_eq "$api_count" "9" "1.6 exposes the branch, retention and timeline lifecycle control APIs after upgrade"
"${WP[@]}" -c "DROP EXTENSION pagestore; CREATE EXTENSION pagestore WITH SCHEMA pagestore_ext VERSION '1.6';" >/dev/null ||
	fail "could not install a fresh 1.6 extension"
assert_eq "$("${WP[@]}" -c "SELECT extversion FROM pg_extension WHERE extname = 'pagestore';")" "1.6" \
	"fresh extension install uses version 1.6"
if [ "$ONLINE" = --online ]; then
	"${WP[@]}" -c "ALTER EXTENSION pagestore UPDATE TO '1.13';
		CREATE TABLE online_stream(id int PRIMARY KEY, before_lsn pg_lsn);" >/dev/null ||
		fail "could not upgrade to the online branch API"
	assert_eq "$("${WP[@]}" -c "SELECT supported AND fork_lsn IS NULL AND lag_bytes IS NULL
		FROM pagestore_ext.pagestore_wal_time_index_status()")" t "time index status before first snapshot"
fi
"${WP[@]}" -c "CREATE FUNCTION pagestore_read_at(regclass, int, int, pg_lsn) RETURNS bytea
 AS 'pagestore','pagestore_read_at' LANGUAGE C STRICT;
CREATE TABLE mvp_golden(id int primary key, note text);" >/dev/null ||
	fail "could not create the golden test relation"
ddl_checkpoint_lsn=$("${WP[@]}" -c "CHECKPOINT;
	SELECT pg_current_wal_lsn();" | tail -1) ||
	fail "could not checkpoint the committed test DDL"
relfile=$("${WP[@]}" -c "SELECT pg_relation_filepath('mvp_golden');")
[ -f "$WRITER/$relfile" ] || fail "WAL-only writer did not keep its heap local"
echo "ok   - writer keeps relation pages local and ships WAL only"
ddl_xid=$("${WP[@]}" -c "SELECT xmin::text FROM pg_attribute
	WHERE attrelid='mvp_golden'::regclass AND attname='note';") ||
	fail "could not capture the relation-creation xid"
attblock=$("${WP[@]}" -c "SELECT split_part(trim(both '()' from ctid::text), ',', 1)
	FROM pg_attribute WHERE attrelid='mvp_golden'::regclass AND attname='note';") ||
	fail "could not locate the relation's pg_attribute page"

# The installed controller owns both process lifecycles across the correctness
# window.  First retain the direct API's fail-closed assertion, then let the
# controller select C, stop the public writer, establish exact R/E on a private
# socket, archive and materialize through E, pause at L, and capture maps plus
# the prepared branch while no horizon-changing client can interleave.
archive_current_wal || fail "DDL checkpoint WAL did not reach pagestore"
wait_replay_lsn "$ddl_checkpoint_lsn" ||
	fail "materializer did not reach the DDL checkpoint"
if "${MP[@]}" -c "SELECT pagestore_ext.pagestore_capture_slru_snapshot();" \
	>/dev/null 2>&1; then
	fail "SLRU capture accepted an unpaused recovery worker"
fi
echo "ok   - SLRU capture fails closed before recovery is paused"

"${WP[@]}" -c "INSERT INTO mvp_golden VALUES (1, 'before_fork');" >/dev/null ||
	fail "could not commit the fork-visible row"
# Give every SLRU the seeders reconstruct real content before the fork, so the
# seed-versus-recovery comparison covers pg_xact, pg_commit_ts (the writer
# tracks commit timestamps) and both pg_multixact halves: two sessions holding
# key-share locks on the same row at once create a multixact with two members.
"${WP[@]}" -c "BEGIN; SELECT id FROM mvp_golden WHERE id = 1 FOR KEY SHARE; SELECT pg_sleep(30); COMMIT;" \
	>/dev/null 2>&1 &
golden_locker=$!
# wait until the first session observably holds its lock and is sleeping,
# rather than trusting elapsed time on a loaded host
for _ in $(seq 1 100); do
	if [ "$("${WP[@]}" -c "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND query LIKE '%pg_sleep(30)%' AND wait_event = 'PgSleep';")" = "1" ]; then
		break
	fi
	sleep 0.1
done
assert_eq "$("${WP[@]}" -c "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid WHERE l.locktype = 'transactionid' AND a.query LIKE '%pg_sleep(30)%';")" "1" \
	"the first key-share holder is in its transaction"
"${WP[@]}" -c "SELECT id FROM mvp_golden WHERE id = 1 FOR KEY SHARE;" >/dev/null ||
	fail "could not take the second key-share lock"
"${WP[@]}" -c "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE query LIKE '%pg_sleep(30)%' AND wait_event = 'PgSleep';" >/dev/null
wait "$golden_locker" 2>/dev/null
# the multixact exists once both lockers overlapped; cancelling the sleep
# aborted the first transaction, which is fine -- the multixact was created
# when the second locker joined, and it is what the SLRUs carry
assert_eq "$("${WP[@]}" -c "SELECT count(*) FROM pg_get_multixact_members((SELECT xmax FROM mvp_golden WHERE id = 1));" 2>/dev/null)" "2" \
	"the overlapping lockers created a two-member multixact on the row"
assert_eq "$("${WP[@]}" -c "SELECT (SELECT count(*) FROM mvp_golden) = 1 AND pg_xact_commit_timestamp((SELECT xmin FROM mvp_golden WHERE id = 1)) IS NOT NULL;")" "t" \
	"multixact and commit-timestamp workload committed before the fork"

mkdir -m 700 "$TMPROOT/controller-authority" ||
	fail "could not create materializer authority directory"
materializer_dev=$(stat -c %d "$MATERIALIZER") ||
	fail "could not inspect materializer device identity"
materializer_ino=$(stat -c %i "$MATERIALIZER") ||
	fail "could not inspect materializer inode identity"
authority_dev=$(stat -c %d "$TMPROOT/controller-authority") ||
	fail "could not inspect authority namespace device identity"
authority_ino=$(stat -c %i "$TMPROOT/controller-authority") ||
	fail "could not inspect authority namespace inode identity"
cat > "$TMPROOT/controller-authority/retention-owner-1.json" <<EOF
{"retention_generation":1,"consumer_data_dir":"$MATERIALIZER","consumer_instance_id":"mvp-golden","consumer_data_dev":$materializer_dev,"consumer_data_ino":$materializer_ino,"authority_namespace_dev":$authority_dev,"authority_namespace_ino":$authority_ino}
EOF

cat > "$BRANCH_CONFIG" <<EOF
{
  "schema": 2,
  "pg_ctl": "$BIN/pg_ctl",
  "psql": "$BIN/psql",
  "writer_data_dir": "$WRITER",
  "writer_host": "127.0.0.1",
  "writer_port": $WPORT,
  "writer_log_file": "$WRITER/writer.log",
  "private_socket_dir": "$PRIVATE_SOCKET",
  "private_port": $PRIVATE_PORT,
  "materializer_data_dir": "$MATERIALIZER",
  "materializer_host": "127.0.0.1",
  "materializer_port": $MPORT,
  "retention_authority_dir": "$TMPROOT/controller-authority",
  "retention_owner_id": 1,
  "prepared_dir": "$PREPARED",
  "new_timeline": 1,
  "parent_timeline": 0,
  "database": "postgres",
  "user": "postgres",
  "poll_interval_ms": 50,
  "progress_timeout_ms": 40000,
  "command_timeout_seconds": 60
}
EOF
wait_supervisor()
{
	python3 - "$TMPROOT/supervisor/status.json" "$supervisor_pid" "$1" <<'PY'
import json, os, sys, time
path, pid, expected = sys.argv[1:]
for _ in range(200):
    os.kill(int(pid), 0)
    try:
        with open(path) as f:
            status = json.load(f)
    except FileNotFoundError:
        status = {}
    if (status.get("owner_pid") == int(pid) and status.get("progress")
            and status["worker_generation"] == status["retention_generation"] == 1
            and (status["state"] == "replay_paused") == (expected == "paused")):
        break
    time.sleep(0.05)
else:
    sys.exit(f"supervisor did not report {expected}: {status}")
PY
}

stop_supervisor()
{
	kill "$supervisor_pid" && wait "$supervisor_pid" || fail "materializer supervisor exited early"
	unset supervisor_pid
}

if [ "$ONLINE" = --online ]; then
	cat >"$TMPROOT/supervisor.json" <<EOF
{
  "schema": 4,
  "pg_ctl": "$BIN/pg_ctl",
  "psql": "$BIN/psql",
  "data_dir": "$MATERIALIZER",
  "socket_dir": "$TMPROOT",
  "port": $MPORT,
  "log_file": "$MATERIALIZER/materializer.log",
  "state_dir": "$TMPROOT/supervisor",
  "retention_authority_dir": "$TMPROOT/controller-authority",
  "retention_owner_id": 1,
  "controller_instance_id": "mvp-golden",
  "poll_interval_ms": 100
}
EOF
	"$BIN/pagestore_materializer_supervisor" --config "$TMPROOT/supervisor.json" &
	supervisor_pid=$!
	wait_supervisor active || fail "supervisor could not adopt the materializer"
	# Keep a transaction with an assigned XID open across the cut, and a
	# separate connection committing rows throughout the entire preparation.
	mkfifo "$TMPROOT/session"
	"${WP[@]}" <"$TMPROOT/session" >"$TMPROOT/txn.log" &
	session_pid=$!
	exec 4>"$TMPROOT/session"
	echo "BEGIN; INSERT INTO mvp_golden VALUES (5, 'in_progress'); SELECT 'ready';" >&4
	for _ in $(seq 1 100); do
		grep -q ready "$TMPROOT/txn.log" && break
		sleep 0.05
	done
	grep -q ready "$TMPROOT/txn.log" || fail "long transaction did not start"
	(
		i=0
		while [ ! -e "$TMPROOT/stop-stream" ]; do
			i=$((i + 1))
			echo "INSERT INTO online_stream VALUES ($i, pg_current_wal_insert_lsn());"
			echo "SELECT $i, pg_current_wal_flush_lsn();"
			sleep 0.02
		done
	) | "${WP[@]}" -q >"$TMPROOT/stream.log" &
	stream_pid=$!
	online_args=(--online)
else
	online_args=()
fi
# Crash the installed controller after it has published the prepared receipt.
# The real writer, materializer, retention registry, and branch-preparation SQL
# are active here; only the process-abort point is injected by the canonical
# fault-control protocol.
mkdir -m 700 "$BRANCH_FAULT_CONTROL" ||
	fail "could not create branch fault control directory"
printf 'arm\n' > "$BRANCH_FAULT_CONTROL/arm" ||
	fail "could not arm branch fault control"
env \
	-u PAGESTORE_TEST_FAULT_OPERATION_ID \
	-u PAGESTORE_TEST_FAULT_WATCHDOG_MS \
	PAGESTORE_TEST_FAULT_NAME=branch_prepare.after_prepared_receipt \
	PAGESTORE_TEST_FAULT_ACTION=crash \
	PAGESTORE_TEST_FAULT_HIT=1 \
	PAGESTORE_TEST_FAULT_DIR="$BRANCH_FAULT_CONTROL" \
	PAGESTORE_TEST_FAULT_SCENARIO=mvp-golden \
	PAGESTORE_TEST_FAULT_SEED=1 \
	PAGESTORE_TEST_FAULT_OPERATION=branch-prepare-crash \
	"$BRANCHPREP" "${online_args[@]}" --config "$BRANCH_CONFIG" --verify-seed-against-materializer \
	> "$TMPROOT/branch-crash.stdout" 2> "$TMPROOT/branch-crash.stderr"
branch_crash_status=$?
[ "$branch_crash_status" = 88 ] || cat "$TMPROOT/branch-crash.stderr" >&2
assert_eq "$branch_crash_status" "88" \
	"installed branch controller aborts with the canonical crash status"
if [ "$ONLINE" = --online ]; then
	wait_supervisor paused || fail "supervisor lost the crashed controller's replay pause"
	echo "ok   - live supervisor preserves the interrupted online cut"
fi
# The seeders' replay of (C, L] onto the base snapshot is compared, page by
# page, with the SLRUs PostgreSQL recovery itself produced through L in the
# paused materializer -- the independent oracle for appliers that mirror
# clog_redo, CommitTsRedo and multixact_redo rather than calling them.
seed_compare=$(grep -o "seeded SLRU pages compared with recovery's at .*" "$TMPROOT/branch-crash.stderr" | tail -1)
[ -n "$seed_compare" ] || fail "branch preparation did not compare its seeded SLRUs with recovery's"
seed_compared=$(printf '%s\n' "$seed_compare" | sed -n 's/.*: \([0-9]*\) reconstructed pages equal.*/\1/p')
[ "${seed_compared:-0}" -gt 0 ] ||
	fail "no reconstructed SLRU page was compared with recovery's: $seed_compare"
# every class the seeders reconstruct must have been compared, not just one
for slru in pg_xact pg_commit_ts pg_multixact/offsets pg_multixact/members; do
	n=$(printf '%s\n' "$seed_compare" | sed -n "s|.*$slru \([0-9]*\).*|\1|p")
	[ "${n:-0}" -gt 0 ] || fail "no reconstructed $slru page was compared with recovery's: $seed_compare"
done
echo "ok   - every reconstructed SLRU page equals the page PostgreSQL recovery produced ($seed_compared pages across pg_xact, pg_commit_ts and both pg_multixact halves)"
python3 - "$BRANCH_FAULT_CONTROL/report.jsonl" <<'PY' || fail "branch crash report is not authentic"
import json
import sys
from pathlib import Path

report = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
assert report["schema"] == 1
assert report["name"] == "branch_prepare.after_prepared_receipt"
assert report["action"] == "crash"
assert report["hit"] == 1
assert report["scenario"] == "mvp-golden"
assert report["operation"] == "branch-prepare-crash"
assert isinstance(report["pid"], int) and report["pid"] > 0
PY
echo "ok   - installed controller published an authenticated crash report"
if [ "$ONLINE" = --online ]; then
	assert_eq "$("${MP[@]}" -c "SELECT pg_get_wal_replay_pause_state()")" paused "only replay paused at controller crash"
	proof_marker=$("${MP[@]}" -c "SELECT pg_last_wal_replay_lsn()")
	mkdir "$TMPROOT/bad-cut"
	if "${MP[@]}" -c "SET pagestore.redo_wal_from_store = on;
		SELECT * FROM pagestore_ext.pagestore_prepare_branch_online(
			'$TMPROOT/bad-cut', 2, 0, '0/1', '0/2', '$proof_marker'::pg_lsn - 1, 1)" \
			>"$TMPROOT/bad-cut.log" 2>&1; then
		fail "online prepare accepted a cut that disagrees with paused replay"
	fi
	grep -q 'exact durable WAL segment boundary' "$TMPROOT/bad-cut.log" ||
		fail "online cut failed for the wrong reason"
	assert_eq "$("${WP[@]}" -c "SELECT incarnation IS NULL FROM pagestore_ext.pagestore_timeline_state(2)")" t "invalid cut creates no timeline"
	"${WP[@]}" -c "INSERT INTO mvp_golden VALUES (6, 'during_crash')" >/dev/null ||
		fail "writer unavailable during online controller failure"
	if "$BRANCHPREP" --config "$BRANCH_CONFIG" >/dev/null 2>&1; then
		fail "serialized controller accepted an online receipt"
	fi
	"$BRANCHPREP" --online --config "$BRANCH_CONFIG" >"$TMPROOT/online.json" ||
		fail "online prepare failed"
	touch "$TMPROOT/stop-stream"
	wait "$stream_pid" || fail "writer connection interrupted during online preparation"
	echo "COMMIT;" >&4
	exec 4>&-
	wait "$session_pid" || fail "parent transaction interrupted during online preparation"
	assert_eq "$("${WP[@]}" -c "SELECT count(*) FROM mvp_golden WHERE id=5")" 1 "long transaction committed on parent"
	"$BRANCHPREP" --online --config "$BRANCH_CONFIG" >"$TMPROOT/retry.json" ||
		fail "online receipt retry failed"
	cmp "$TMPROOT/online.json" "$TMPROOT/retry.json" || fail "online retry changed the cut"
	read -r checkpoint_redo checkpoint_lsn fork_lsn seeded < <(
		python3 -c 'import json,sys; j=json.load(sys.stdin); print(j["checkpoint_redo_lsn"],j["recovery_lsn"],j["fork_lsn"],j["seeded_slru_pages"])' <"$TMPROOT/online.json")
	assert_eq "$("${MP[@]}" -c "SELECT pg_get_wal_replay_pause_state()")" "not paused" "online retry resumed replay"
	wait_supervisor active || fail "supervisor did not resume progress checks"
	echo "ok   - supervision continues on the same worker and generation"
	[ -n "$HISTORY" ] || stop_supervisor
	parent_rows=$("${WP[@]}" -c "SELECT count(*) FROM online_stream")
	# The switch may race one insert. Bound the exact prefix independently
	# using a WAL position before each insert and a flush after its commit.
	lower=$(python3 - "$fork_lsn" "$TMPROOT/stream.log" <<'PY'
import sys
def lsn(value):
    return tuple(int(part, 16) for part in value.split("/"))
with open(sys.argv[2]) as stream:
    print(max(int(row) for row, end in (line.split("|") for line in stream)
              if lsn(end) <= lsn(sys.argv[1])))
PY
	) || fail "no observed parent commits before fork"
	upper=$("${WP[@]}" -c "SELECT max(id) FROM online_stream WHERE before_lsn < '$fork_lsn'")
	echo "ok   - online writer committed $parent_rows rows across fork $fork_lsn"
else
python3 - "$PREPARED/pagestore_branch.prepare.json" <<'PY' || fail "crashed branch controller did not leave a prepared journal"
import json
import sys
from pathlib import Path

journal = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
assert journal["schema"] == 3
assert journal["state"] == "prepared"
window = journal["window_snapshot"]
assert window["checkpoint_redo_lsn"] == journal["checkpoint_redo_lsn"]
assert int(window["next_xid"]) >= 3 and window["prepared_count"] == 0
assert journal["retention_owned"] is True
assert journal["retention_set_attempted"] is True
assert journal["pause_owned"] is True
assert journal["materializer_resumed"] is False
assert journal["writer_owned"] is True
assert journal["restricted_writer_running"] is True
assert journal["writer_restored"] is False
PY
retention_generation=$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["retention_generation"])' \
	"$PREPARED/pagestore_branch.prepare.json") ||
	fail "could not read the crashed retention generation"
assert_eq "$("${MP[@]}" -c "SELECT pg_get_wal_replay_pause_state();")" "paused" \
	"crashed controller leaves the materializer paused and fenced"
if "${WP[@]}" -c "SELECT 1;" >/dev/null 2>&1; then
	fail "crashed controller left the public writer reachable"
fi
assert_eq "$("${RWP[@]}" -c "SELECT current_setting('listen_addresses') = ''; ")" "t" \
	"crashed controller leaves only the restricted writer reachable"
assert_eq "$("${MP[@]}" -c "SELECT pagestore_ext.pagestore_retention_owner_lsn(0, 3, 1, $retention_generation) IS NOT NULL;")" "t" \
	"crashed controller leaves the exact branch retention pin installed"

# The controller's wait is not the server's R2-m proof.  With the materializer
# paused, request a fork one byte beyond its durable marker.  Refuse before
# publishing artifacts or creating another timeline, including directory reuse.
IFS='|' read -r proof_base proof_redo proof_marker proof_xid <<EOF
$(python3 -c 'import json, sys
r = json.load(open(sys.argv[1]))
print("|".join(r[k] for k in ("base_lsn", "checkpoint_redo_lsn", "fork_lsn"))
      + "|" + r["window_snapshot"]["next_xid"])' \
    "$PREPARED/pagestore_branch.prepare.json")
EOF
assert_eq "$("${RWP[@]}" -c "SELECT materialized_wal_lsn = '$proof_marker'::pg_lsn
    FROM pagestore_ext.pagestore_materializer_status();")" "t" \
    "writer observes the paused materializer's durable marker"
LAGGING_PREPARED="$TMPROOT/lagging-prepared"
mkdir "$LAGGING_PREPARED" || fail "could not create lagging-materializer test directory"
materializer_rejected=$("${MP[@]}" -v VERBOSITY=verbose -c \
    "SELECT pagestore_ext.pagestore_prepare_branch_from_window(
    '$LAGGING_PREPARED', 2, 0, '$proof_base', '$proof_redo', '$proof_marker', 1, '$proof_xid', 0);" 2>&1) &&
    fail "checked window preparation accepted a recovery materializer"
case "$materializer_rejected" in
    *"55000: branch transaction window requires an unpinned writer"*) ;;
    *) fail "checked window preparation did not reject the recovery role: $materializer_rejected" ;;
esac
echo "ok   - checked window preparation rejects a recovery role before touching branch state"
for proof_dir in "$LAGGING_PREPARED" "$PREPARED"; do
    lag_rejected=$("${RWP[@]}" -v VERBOSITY=verbose -c \
        "SELECT pagestore_ext.pagestore_prepare_branch_from_control(
        '$proof_dir', 2, 0, '$proof_base', '$proof_redo',
        '$proof_marker'::pg_lsn + 1, 1, true);" 2>&1) &&
        fail "branch preparation accepted a fork beyond the materializer marker"
    case "$lag_rejected" in
        *"55000: branch fork LSN exceeds the durable materialized horizon"*) ;;
        *) fail "lagging-materializer rejection did not report the R2-m error: $lag_rejected" ;;
    esac
done
assert_eq "$(find "$LAGGING_PREPARED" -type f | wc -l | tr -d ' ')" "0" \
    "lagging-materializer rejection creates no prepared artifacts"
assert_eq "$("${RWP[@]}" -c "SELECT state IS NULL AND incarnation IS NULL
    FROM pagestore_ext.pagestore_timeline_state(2);")" "t" \
    "lagging-materializer rejection creates no store timeline"
echo "ok   - server validates the materializer marker before preparing a controller branch"

# Remove the one-shot report control before the recovery process.  The second
# controller has no fault environment and therefore cannot consume stale arm
# or report state.
rm -f "$BRANCH_FAULT_CONTROL/arm" \
	"$BRANCH_FAULT_CONTROL/report.jsonl" \
	"$BRANCH_FAULT_CONTROL/report.tmp" ||
	fail "could not clear branch fault control"
rmdir "$BRANCH_FAULT_CONTROL" || fail "branch fault control remained active"

branch_receipt=$(env \
	-u PAGESTORE_TEST_FAULT_NAME \
	-u PAGESTORE_TEST_FAULT_ACTION \
	-u PAGESTORE_TEST_FAULT_HIT \
	-u PAGESTORE_TEST_FAULT_DIR \
	-u PAGESTORE_TEST_FAULT_SCENARIO \
	-u PAGESTORE_TEST_FAULT_SEED \
	-u PAGESTORE_TEST_FAULT_OPERATION \
	-u PAGESTORE_TEST_FAULT_OPERATION_ID \
	-u PAGESTORE_TEST_FAULT_WATCHDOG_MS \
	"$BRANCHPREP" --config "$BRANCH_CONFIG" --verify-seed-against-materializer) ||
	fail "installed branch controller recovery failed"
IFS='|' read -r receipt_state base_lsn checkpoint_redo checkpoint_lsn \
	fork_lsn seeded <<EOF
$(python3 -c 'import json, sys
r = json.loads(sys.argv[1])
print("|".join(str(r[k]) for k in (
    "state", "base_lsn", "checkpoint_redo_lsn", "checkpoint_end_lsn",
    "fork_lsn", "seeded_slru_pages")))' "$branch_receipt")
EOF
assert_eq "$receipt_state" "complete" \
	"second installed controller completed the prepared branch"
[ "${seeded:-0}" -gt 0 ] || fail "branch preparation seeded no SLRU pages"
assert_eq "$("${MP[@]}" -c "SELECT pagestore_ext.pagestore_retention_owner_lsn(0, 3, 1, $retention_generation) IS NULL;")" "t" \
	"recovery controller released the exact temporary retention pin"
assert_eq "$("${MP[@]}" -c "SELECT pg_get_wal_replay_pause_state();")" "not paused" \
	"recovery controller resumed the materializer"
assert_eq "$("${WP[@]}" -c "SELECT NOT pg_is_in_recovery() AND current_setting('listen_addresses') <> ''; ")" "t" \
	"recovery controller restored the normal public writer"
echo "ok   - serialized branch window selected C=$base_lsn R=$checkpoint_redo E=$checkpoint_lsn L=$fork_lsn"
# An older controller can leave either post-resume state without the checked
# prepare API.  Revalidate through the normal writer, with no SLRU reseeding.
cp "$PREPARED/pagestore_branch.prepare.json" "$TMPROOT/completed-journal.json" ||
    fail "could not preserve the completed journal for recovery tests"
for recovered_state in materializer_resumed writer_restored complete; do
    for marker_ok in false true; do
        python3 - "$TMPROOT/completed-journal.json" "$PREPARED/pagestore_branch.prepare.json" \
            "$BIN" "$recovered_state" "$marker_ok" "$(wal_segment_size "$WRITER")" <<'PYRECOVER' || fail "could not construct the post-resume recovery journal"
import json
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[3])
import pagestore_artifact_schema as schema
journal = json.loads(Path(sys.argv[1]).read_text())
journal["state"] = sys.argv[4]
if sys.argv[5] == "false":
    high, low = journal["fork_lsn"].split("/")
    fork = (int(high, 16) << 32) + int(low, 16) + int(sys.argv[6])
    journal["fork_lsn"] = f"{fork >> 32:X}/{fork & 0xffffffff:08X}"
Path(sys.argv[2]).write_text(json.dumps(schema.stamp("branch_journal", journal)) + "\n")
PYRECOVER
        if [ "$marker_ok" = false ]; then
            cp "$PREPARED/pagestore_branch.prepare.json" "$TMPROOT/unvalidated-journal.json"
            recovered_output=$("$BRANCHPREP" --config "$BRANCH_CONFIG" 2>&1) &&
                fail "post-resume recovery accepted a fork beyond the materializer marker"
            case "$recovered_output" in
                *"durable materializer marker covering its fork"*) ;;
                *) fail "post-resume recovery failed without checking the marker: $recovered_output" ;;
            esac
            cmp "$PREPARED/pagestore_branch.prepare.json" "$TMPROOT/unvalidated-journal.json" ||
                fail "failed post-resume validation advanced the journal"
        else
            "$BRANCHPREP" --config "$BRANCH_CONFIG" >/dev/null ||
                fail "post-resume recovery refused a covered fork"
        fi
    done
done
cp "$TMPROOT/completed-journal.json" "$PREPARED/pagestore_branch.prepare.json" ||
    fail "could not restore the completed journal"
echo "ok   - post-resume and completed journals validate the marker through the normal writer"
assert_eq "$("${WP[@]}" -c "SELECT pagestore_ext.pagestore_branch_snapshot_is_safe(1, 1);")" "t" \
    "completed controller receipt names a durable finite branch"
"${WP[@]}" -q -c "SET pagestore.allow_unsafe_branch_cut = on;
    SELECT pagestore_ext.pagestore_create_branch_with_incarnation(98, 0, 1, '$proof_marker');" >/dev/null ||
    fail "could not create the explicit legacy test branch"
assert_eq "$("${WP[@]}" -c "SELECT pagestore_ext.pagestore_branch_snapshot_is_safe(98, 1);")" "f" \
    "unsafe legacy branch cannot be certified by the controller"
"${WP[@]}" -c "SELECT pagestore_ext.pagestore_delete_branch(98, 1);" >/dev/null ||
    fail "could not delete the explicit legacy test branch"

# The persisted-format fixture for the controller's JSON artifacts
# (harness/pagestore_controller_fixture.py --capture) takes what this real
# controller run left behind: its configuration, the completed journal and
# its retention generation authority.
if [ -n "${PAGESTORE_CONTROLLER_FIXTURE_CAPTURE:-}" ]; then
	mkdir -p "$PAGESTORE_CONTROLLER_FIXTURE_CAPTURE/controller" ||
		fail "could not create the controller fixture capture directory"
	cp "$BRANCH_CONFIG" "$PREPARED/pagestore_branch.prepare.json" \
		"$TMPROOT/controller-authority/branch-retention-generation-1.json" \
		"$PAGESTORE_CONTROLLER_FIXTURE_CAPTURE/controller/" ||
		fail "could not capture the controller artifacts"
	echo "ok   - captured the controller artifacts for the fixture"
fi

wait_materializer_note 1 before_fork ||
	fail "materializer did not produce the fork-visible page"

# The restartpoint flushes dirty routed pages before publishing the marker; the
# subsequent read runs with an empty buffer cache and is therefore store-backed.
"$BIN/pg_ctl" -D "$MATERIALIZER" -m fast -w restart >/dev/null 2>&1 ||
	fail "materializer restartpoint/restart failed"
wait_materialized_lsn "$checkpoint_lsn" ||
	fail "workload checkpoint is not covered by durable materialization"
wait_materializer_note 1 before_fork ||
	fail "fork-visible page was not store-visible after materializer restart"
materialized_lsn=$("${MP[@]}" -c "SELECT pagestore_ext.pagestore_materialized_wal_lsn();")
assert_eq "$materialized_lsn" "$fork_lsn" \
	"controller receipt matches the durable materialized fork"
echo "ok   - durable materialized fork $fork_lsn covers workload checkpoint $checkpoint_lsn"
assert_eq "$("${WP[@]}" -c "SELECT position('note'::bytea in
	pagestore_read_at('pg_attribute', 0, '$attblock', '$fork_lsn')) > 0;")" \
	"t" "materialized catalog page is visible at the fork LSN"

echo "ok   - branch prepared at the materialized fork ($seeded SLRU page(s))"

# Both attached processes must be down while the daemon reinitializes its shm.
"$BIN/pg_ctl" -D "$MATERIALIZER" -m fast -w stop >/dev/null 2>&1 ||
	fail "could not stop the materializer for store restart"
"$BIN/pg_ctl" -D "$WRITER" -m fast -w stop >/dev/null 2>&1 ||
	fail "could not stop the writer at the fork"
stop_daemon || fail "pagestore daemon did not stop cleanly"
start_daemon || fail "pagestore daemon did not recover its durable store"
"$BIN/pg_ctl" -D "$WRITER" -l "$WRITER/writer.log" -w start >/dev/null 2>&1 ||
	fail "writer did not recover after store restart"
"$BIN/pg_ctl" -D "$MATERIALIZER" -l "$MATERIALIZER/materializer.log" \
	-w start >/dev/null 2>&1 || fail "materializer did not recover after store restart"
assert_eq "$("${MP[@]}" -c "SELECT pg_is_in_recovery();")" "t" \
	"store, writer, and materializer restart without losing the prepared branch"

fi

if [ -n "$AT_LSN" ]; then
	if [ -n "$HISTORY" ]; then
		history="$TMPROOT/history.json"
		sed "s|$PREPARED|$TMPROOT/history|" "$BRANCH_CONFIG" >"$TMPROOT/template.json"
		echo '{"schema":1,"interval_seconds":3600,"wal_interval_bytes":1024,"timelines":[10,11],"template":"template.json"}' >"$history"
		"$BRANCHPREP" --history "$history" --snapshot >"$TMPROOT/first.json" ||
			fail "initial history snapshot failed"
	fi
	# Roll back a subtransaction and an entire transaction. Keep a second
	# backend's uncommitted changes in the WAL prefix through the target.
	"${WP[@]}" >/dev/null <<'SQL' || fail "mixed branch workload failed"
CREATE TABLE bulk_cut(id int PRIMARY KEY, note text);
INSERT INTO bulk_cut VALUES (3,'old');
TRUNCATE bulk_cut;
COPY bulk_cut FROM stdin;
1	first
2	second
\.
INSERT INTO bulk_cut VALUES (2,'replacement'), (3,'third')
ON CONFLICT (id) DO UPDATE SET note = excluded.note;
SQL
	early_lsn=$("${WP[@]}" -c "SELECT pg_current_wal_flush_lsn()")
	if [ -n "$HISTORY" ]; then
		timeout 120 "$BRANCHPREP" --history "$history" --watch >"$TMPROOT/second.json" ||
			fail "WAL-triggered history capture failed"
		if "$BRANCHPREP" --history "$history" --snapshot >/dev/null 2>&1; then
			fail "history overwrote a reserved base"
		fi
		echo "ok   - history scheduler captured two independent snapshots"
		# Model a crash after the durable retirement intent and before
		# the delete request. The earlier LSN sibling below needs this slot.
		first_receipt="$TMPROOT/history/snapshot-10/pagestore_branch.prepare.json"
		python3 - "$BIN" "$first_receipt" <<'PY' || fail "could not stage retirement intent"
import json, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
import pagestore_artifact_schema as schema
path = Path(sys.argv[2])
receipt = schema.load("branch_journal", path)
receipt["intent"] = "retire_history"
path.write_text(json.dumps(schema.stamp("branch_journal", receipt)))
PY
		sed 's/"schema":1/"schema":1,"retention_seconds":86400/' "$history" >"$TMPROOT/widened.json"
		assert_eq "$("$BRANCHPREP" --history "$TMPROOT/widened.json" --prune)" '{"retired": []}' \
			"widened history window retains the live snapshot"
		assert_eq "$(python3 -c 'import json,sys; print(json.load(sys.stdin)["intent"])' <"$first_receipt")" \
			None "retained snapshot is selectable after interrupted retirement"
	fi
	"${WP[@]}" >/dev/null <<'SQL' || fail "second segment workload failed"
SELECT pg_switch_wal();
CREATE TABLE cut_data(id int PRIMARY KEY, payload text);
ALTER TABLE cut_data ALTER COLUMN payload SET STORAGE EXTERNAL;
INSERT INTO cut_data SELECT i, 'v' || i FROM generate_series(1,1000) i;
BEGIN;
UPDATE cut_data SET payload = 'updated' WHERE id <= 100;
SAVEPOINT s;
DELETE FROM cut_data WHERE id <= 50;
ROLLBACK TO s;
DELETE FROM cut_data WHERE id > 900;
COMMIT;
BEGIN;
UPDATE cut_data SET payload = 'aborted';
ROLLBACK;
CREATE INDEX cut_idx ON cut_data(payload) WHERE id < 1000;
SQL
	if [ -n "$HISTORY" ]; then
		# Archive real payload while background indexing is paused. The
		# archiver must acknowledge the switch without building the index.
		"${WP[@]}" -c "BEGIN; INSERT INTO cut_data VALUES (2000, repeat('x', 1700000)); ROLLBACK;" >/dev/null ||
			fail "time index backlog workload"
		archive_current_wal || fail "time index prefix did not reach pagestore"
		index_status=pagestore_ext.pagestore_wal_time_index_status
		assert_eq "$("${WP[@]}" -c "SELECT rate_limit_mb = 0 AND indexed_lsn = fork_lsn
			AND persisted_lsn = fork_lsn AND archived_lsn > indexed_lsn
			AND lag_bytes = archived_lsn - indexed_lsn FROM $index_status()")" t \
			"archival succeeds while the background time index is paused"
		"${WP[@]}" -c "ALTER SYSTEM SET pagestore.wal_time_index_rate_mb = 2" >/dev/null ||
			fail "configure background time index rate"
		rate_started=$(python3 -c 'import time; print(time.monotonic())')
		"${WP[@]}" -c 'SELECT pg_reload_conf()' >/dev/null || fail "reload time index rate"
		for _ in $(seq 1 300); do
			caught_up=$("${WP[@]}" -c "SELECT rate_limit_mb = 2 AND lag_bytes = 0
				AND persisted_lsn = archived_lsn FROM $index_status()") || fail "query time index progress"
			[ "$caught_up" = t ] && break
			sleep 0.1
		done
		assert_eq "$caught_up" t "worker catches up and checkpoints without another archive event"
		# The uncompressed payload alone takes over 800 ms at 2 MiB/s.
		python3 -c 'import sys,time; sys.exit(time.monotonic() - float(sys.argv[1]) < 0.65)' "$rate_started" ||
			fail "worker exceeded the configured read rate"
		abort_time=$("${WP[@]}" -q -c "BEGIN; UPDATE cut_data SET payload='discard' WHERE id=1;
			SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"');
			ROLLBACK;") || fail "could not capture time before abort"
		abort_end=$("${WP[@]}" -c "SELECT pg_current_wal_insert_lsn()")
	fi
	"${WP[@]}" <"$TMPROOT/session" >"$TMPROOT/across.log" &
	session_pid=$!
	exec 4>"$TMPROOT/session"
	echo "BEGIN; UPDATE cut_data SET payload='late' WHERE id=2; SELECT 'ready';" >&4
	for _ in $(seq 1 100); do
		grep -q ready "$TMPROOT/across.log" && break
		sleep 0.05
	done
	grep -q ready "$TMPROOT/across.log" || fail "cross-target transaction did not start"
	"${WP[@]}" -c "INSERT INTO cut_data VALUES (1001, repeat('toast',12000));" >/dev/null ||
		fail "last pre-target commit failed"
	target_lsn=$("${WP[@]}" -c 'SELECT pg_current_wal_flush_lsn()')
	if [ -n "$HISTORY" ]; then
		# Use the actual commit time to test inclusive equality. The
		# controller reads WAL directly and does not consult pg_commit_ts.
		target_time=$("${WP[@]}" -c "SELECT to_char(pg_xact_commit_timestamp(xmin) AT TIME ZONE 'UTC',
			'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') FROM cut_data WHERE id=1001")
		[ -n "$target_time" ] || fail "missing exact commit timestamp"
	fi
	echo "COMMIT;" >&4
	exec 4>&-
	wait "$session_pid" || fail "commit after target failed"
	"${WP[@]}" -c "UPDATE cut_data SET payload='after' WHERE id=1; DELETE FROM cut_data WHERE id=1001" >/dev/null ||
		fail "post-target writes failed"
	# A mid-record target forces archiving but must not bind the child.
	stage_target()
	{
		"$BRANCHPREP" --config "$BRANCH_CONFIG" --at-lsn "$1"
	}
	mid=$("${WP[@]}" -c "SELECT '$target_lsn'::pg_lsn - 1")
	for bad in "$fork_lsn" FFFFFFFF/FFFFFFFF "$mid"; do
		if stage_target "$bad" >"$TMPROOT/bad.log" 2>&1; then
			fail "controller accepted invalid LSN $bad"
		fi
	done
	grep -q "exact target record end" "$TMPROOT/bad.log" || { cat "$TMPROOT/bad.log"; fail "wrong target error"; }
fi

# Advance and materialize the parent after timeline 1 already exists.  The
# child must still fall back to timeline 0 only at or before fork_lsn.
"${WP[@]}" -c "INSERT INTO mvp_golden VALUES (2, 'after_fork');" >/dev/null ||
	fail "could not advance the parent"
if [ -n "$AT_LSN" ]; then
	late_lsn=$("${WP[@]}" -c "SELECT pg_current_wal_flush_lsn()")
fi
"${WP[@]}" -c "CHECKPOINT;" >/dev/null || fail "could not checkpoint the parent"
archive_current_wal || fail "post-fork parent WAL did not reach pagestore"
if [ -n "$HISTORY" ]; then
	read -r switch_record snapshot_lsn < <(
		python3 -c 'import json,sys; j=json.load(sys.stdin); print(j["recovery_lsn"],j["fork_lsn"])' <"$TMPROOT/second.json")
	resolve_time()
	{
		"${WP[@]}" -q -c "SET pagestore.wal_time_index = $1;
			SET client_min_messages = debug1;
			SELECT pagestore_ext.pagestore_branch_lsn_at_time(
				'$switch_record', '$snapshot_lsn', '$2')"
	}
	abort_cut=$(resolve_time off "$abort_time") || fail "sequential abort scan"
	assert_eq "$("${WP[@]}" -c "SELECT '$abort_cut'::pg_lsn < '$abort_end'::pg_lsn")" t \
		"time scan stops before a later abort even when the next commit is further ahead"
	commit_cut=$(resolve_time off "$target_time" 2>"$TMPROOT/sequential.log") || fail "sequential commit scan"
	[ -n "$commit_cut" ] || fail "missing sequential commit cut"
	assert_eq "$(resolve_time on "$target_time" 2>"$TMPROOT/first-time.log")" "$commit_cut" "first indexed inclusive commit matches sequential scan"
	grep -q 'WAL time index resume at' "$TMPROOT/first-time.log" || fail "archiver did not build the first time point"
	assert_eq "$(resolve_time on "$abort_time")" "$abort_cut" "indexed abort cut matches sequential scan"
	assert_eq "$(resolve_time on "$target_time" 2>"$TMPROOT/warm.log")" "$commit_cut" "repeat time lookup from a new backend"
	grep -q 'WAL time index resume at' "$TMPROOT/warm.log" || fail "no shared WAL time index hit"
	sequential_reads=$(awk '/pagestore branch WAL page reads/ {print $NF}' "$TMPROOT/sequential.log")
	first_reads=$(awk '/pagestore branch WAL page reads/ {print $NF}' "$TMPROOT/first-time.log")
	warm_reads=$(awk '/pagestore branch WAL page reads/ {print $NF}' "$TMPROOT/warm.log")
	[ "$first_reads" -lt "$sequential_reads" ] || fail "archive indexing did not reduce first lookup reads"
	[ "$warm_reads" -lt "$sequential_reads" ] || fail "time index did not reduce WAL page reads"
	echo "ok   - time lookup read $warm_reads WAL pages with the index and $sequential_reads sequentially"
	assert_eq "$(resolve_time on "$abort_time")" "$abort_cut" "earlier time ignores later indexed commits"
	wait_supervisor active || fail "supervisor did not survive history capture"
	stop_supervisor
	"$BIN/pg_ctl" -D "$MATERIALIZER" -m fast -w stop >/dev/null 2>&1 || fail "stop materializer for index restart"
	"$BIN/pg_ctl" -D "$WRITER" -m fast -w stop >/dev/null 2>&1 || fail "stop writer for index restart"
	stop_daemon && start_daemon || fail "restart daemon with saved time index"
	"$BIN/pg_ctl" -D "$WRITER" -l "$WRITER/writer.log" -w start >/dev/null 2>&1 || fail "restart indexed writer"
	"$BIN/pg_ctl" -D "$MATERIALIZER" -l "$MATERIALIZER/materializer.log" -w start >/dev/null 2>&1 || fail "restart indexed materializer"
	assert_eq "$(resolve_time on "$target_time" 2>"$TMPROOT/reopen.log")" "$commit_cut" "reopened index preserves exact cut"
	grep -q 'WAL time index resume at' "$TMPROOT/reopen.log" || fail "restart lost the archive time index"
	reopen_reads=$(awk '/pagestore branch WAL page reads/ {print $NF}' "$TMPROOT/reopen.log")
	[ "$reopen_reads" -lt "$sequential_reads" ] || fail "reopened index did not reduce reads"
	echo "ok   - first lookup read $first_reads WAL pages, after restart $reopen_reads, sequentially $sequential_reads"
fi
wait_materializer_note 2 after_fork || fail "post-fork parent page was not materialized"
"$BIN/pg_ctl" -D "$MATERIALIZER" -m fast -w restart >/dev/null 2>&1 ||
	fail "post-fork materializer restart failed"
wait_materializer_note 2 after_fork ||
	fail "post-fork parent page was not store-visible after restart"
echo "ok   - parent advanced and was durably materialized beyond the child fork"

if [ -n "$AT_LSN" ]; then
	mkdir -m 700 "$TMPROOT/stage-fault" || fail "staging fault setup"
	printf 'arm\n' >"$TMPROOT/stage-fault/arm"
	env -u PAGESTORE_TEST_FAULT_OPERATION_ID -u PAGESTORE_TEST_FAULT_WATCHDOG_MS \
		PAGESTORE_TEST_FAULT_NAME=branch_prepare.before_prepared_receipt \
		PAGESTORE_TEST_FAULT_ACTION=crash PAGESTORE_TEST_FAULT_HIT=1 \
		PAGESTORE_TEST_FAULT_DIR="$TMPROOT/stage-fault" \
		PAGESTORE_TEST_FAULT_SCENARIO=mvp-golden PAGESTORE_TEST_FAULT_SEED=1 \
		PAGESTORE_TEST_FAULT_OPERATION=stage-wal-crash \
		"$BRANCHPREP" --config "$BRANCH_CONFIG" --at-lsn "$target_lsn"
	assert_eq "$?" 88 "controller crashed after staging and before receipt publication"
	if stage_target "$mid" >"$TMPROOT/bad.log" 2>&1; then
		fail "staging allowed retargeting after crash"
	fi
	stage_target "$target_lsn" >"$TMPROOT/staged.json" || fail "could not stage WAL"
	stage_target "$target_lsn" >"$TMPROOT/retry.json" || fail "could not retry WAL staging"
	cmp "$TMPROOT/staged.json" "$TMPROOT/retry.json" || fail "staging retry changed the receipt"
	if stage_target "$mid" >"$TMPROOT/bad.log" 2>&1; then
		fail "staging allowed retargeting the child"
	fi
	target_record=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["target_record_lsn"])' <"$TMPROOT/staged.json")
	beyond=$("${WP[@]}" -c "SELECT '$target_lsn'::pg_lsn + 1")
	segment=$("${WP[@]}" -c "SELECT pg_walfile_name('$target_lsn')")
	"$WALRESTORE" --shm "$SHM" --timeline 1 --incarnation 1 \
		--segsize "$(wal_segment_size "$WRITER")" --end-lsn "$beyond" "$segment" \
		"$TMPROOT/short-wal" >"$TMPROOT/short.log" 2>&1
	assert_eq "$?" 126 "restore refuses to zero-fill a missing WAL byte before the bound"
	[ ! -e "$TMPROOT/short-wal" ] || fail "restore left a short WAL file"
	echo "ok   - staged exact WAL end $target_lsn from $fork_lsn (last record $target_record)"
fi

# Portable boot path from a fresh same-build cluster skeleton.  Relation files
# belong to pagestore; the CRC-bound bootstrap artifact installs the source
# cluster's complete default-tablespace relation-map topology and SLRUs after
# exact checkpoint control is restored.  Archive recovery consumes the real
# checkpoint record and promotes at its record end; the store branch itself
# remains cut at the later durable materialized fork.
prepare_branch_cluster()
{
	local timeline=$1
"$BIN/initdb" -D "$BRANCH" -U postgres -A trust >/dev/null 2>&1 ||
	fail "branch bootstrap initdb failed"
# Make the control read wait behind a live, paused daemon. Resume it even
# if the restore exits early so cleanup and the remaining clients can run.
if [ "$ONLINE" != --online ]; then
	kill -STOP "$DPID" || fail "could not pause daemon for control restore"
	(sleep 15 && kill -CONT "$DPID") &
	resume_pid=$!
fi
"$CONTROLRESTORE" --shm "$SHM" --timeline $timeline --incarnation 1 --lsn "$checkpoint_redo" \
	--archive-bootstrap \
	"$BRANCH" >/dev/null
restore_rc=$?
if [ "$ONLINE" != --online ]; then
	wait "$resume_pid" || fail "could not resume daemon for control restore"
fi
[ "$restore_rc" -eq 0 ] || fail "could not restore branch checkpoint control after daemon delay"
branch_wal_segment_size=$(wal_segment_size "$BRANCH") ||
	fail "could not read branch WAL segment size"
# Remove the unrelated WAL segment created by the fresh initdb.  The restored
# cluster identity must fetch its checkpoint and all subsequent WAL from store.
find "$BRANCH/pg_wal" -maxdepth 1 -type f -name '0000000*' -delete ||
	fail "could not remove unrelated branch initdb WAL"
"$BIN/initdb" -D "$BRANCH_SCRATCH" -U postgres -A trust >/dev/null 2>&1 ||
	fail "branch WAL-redo scratch initdb failed"
cat >> "$BRANCH/postgresql.conf" <<EOF
shared_preload_libraries = 'pagestore'
pagestore.backend = 'localsvc'
pagestore.endpoint = '$SHM'
pagestore.route_all = on
pagestore.timeline = $timeline
pagestore.walredo_datadir = '$BRANCH_SCRATCH'
io_method = sync
archive_mode = off
listen_addresses = '127.0.0.1'
port = $BPORT
track_commit_timestamp = on
restore_command = '$WALRESTORE --shm $SHM --timeline $timeline --incarnation 1 --segsize $branch_wal_segment_size %f %p'
recovery_target_lsn = '$checkpoint_lsn'
recovery_target_inclusive = on
recovery_target_action = 'promote'
EOF
touch "$BRANCH/recovery.signal"

}
if [ "$ONLINE" != --online ]; then
	prepare_branch_cluster 1
fi

# Exercise the portable installer in a real writer backend.  Its process exits
# at the named boundary; the target remains offline until an unarmed retry.
# Each iteration also covers reinstalling an already completed target.
INSTALL_ORACLE="$(dirname "$0")/harness/tests/bootstrap_install_oracle.py"
install_branch_bootstrap()
{
	"${WP[@]}" -c "SELECT pagestore_ext.pagestore_install_prepared_branch_bootstrap(
		'$PREPARED', '$BRANCH', ${1:-1}, 0, '$checkpoint_redo', '$checkpoint_lsn',
		'$fork_lsn');"
}
if [ "$ONLINE" = --online ]; then
	BRANCH="$TMPROOT/compute/data"
	BP=("$BIN/psql" -h "$TMPROOT/compute/socket" -p 5432 -U postgres -tA -v ON_ERROR_STOP=1)
	start_child=("$BRANCHPREP" --config "$BRANCH_CONFIG" --start-branch "$TMPROOT/compute")
	"${start_child[@]}" >"$TMPROOT/endpoint.json" || fail "online compute launch failed"
	"${start_child[@]}" >"$TMPROOT/again.json" || fail "live compute retry failed"
	cmp "$TMPROOT/endpoint.json" "$TMPROOT/again.json" || fail "compute retry changed its endpoint"
	if "$BRANCHPREP" --config "$BRANCH_CONFIG" --start-branch "$TMPROOT/duplicate" >/dev/null 2>&1; then
		fail "controller started a second writer on the same timeline"
	fi
	[ ! -e "$TMPROOT/duplicate" ] || fail "second compute created a directory"
else
for install_phase in after_maps after_slru_remove before_manifest after_manifest; do
	install_control="$TMPROOT/install-$install_phase"
	mkdir -m 700 "$install_control" || fail "could not create install fault control"
	printf 'arm\n' > "$install_control/arm" || fail "could not arm install fault"
	python3 "$INSTALL_ORACLE" snapshot "$PREPARED" "$BRANCH" \
		"$install_control/before.json" || fail "could not snapshot install inputs"
	"$BIN/pg_ctl" -D "$WRITER" -m fast -w stop >/dev/null 2>&1 ||
		fail "could not stop writer before install crash"
	env -u PAGESTORE_TEST_FAULT_OPERATION_ID -u PAGESTORE_TEST_FAULT_WATCHDOG_MS \
		PAGESTORE_TEST_FAULT_NAME="branch_install.$install_phase" \
		PAGESTORE_TEST_FAULT_ACTION=crash PAGESTORE_TEST_FAULT_HIT=1 \
		PAGESTORE_TEST_FAULT_DIR="$install_control" \
		PAGESTORE_TEST_FAULT_SCENARIO=mvp-golden PAGESTORE_TEST_FAULT_SEED=1 \
		PAGESTORE_TEST_FAULT_OPERATION="install-$install_phase" \
		"$BIN/pg_ctl" -D "$WRITER" -l "$WRITER/writer.log" -w start \
		>/dev/null 2>&1 || fail "could not start fault-enabled installer host"
	if install_branch_bootstrap > "$install_control/sql.log" 2>&1; then
		fail "install fault was not reached: $install_phase"
	fi
	install_pid=$(python3 "$INSTALL_ORACLE" report "$install_control/report.jsonl" \
		"branch_install.$install_phase" "install-$install_phase") ||
		fail "install crash report does not match the requested boundary"
	# psql's connection failure is insufficient proof: require the backend's
	# exact PID and the canonical process-abort exit code in the server log.
	for ((attempt=0; attempt<100; attempt++)); do
		if grep -E "(client backend|server process) \(PID $install_pid\) exited with exit code 88" \
			"$WRITER/writer.log" >/dev/null; then
			break
		fi
		sleep 0.1
	done
	[ "$attempt" -lt 100 ] || fail "installer did not exit with fault status 88"
	"$BIN/pg_ctl" -D "$WRITER" -m immediate -w stop >/dev/null 2>&1 ||
		fail "could not stop fault-enabled writer"
	env -u PAGESTORE_TEST_FAULT_NAME -u PAGESTORE_TEST_FAULT_ACTION \
		-u PAGESTORE_TEST_FAULT_HIT -u PAGESTORE_TEST_FAULT_DIR \
		-u PAGESTORE_TEST_FAULT_SCENARIO -u PAGESTORE_TEST_FAULT_SEED \
		-u PAGESTORE_TEST_FAULT_OPERATION -u PAGESTORE_TEST_FAULT_OPERATION_ID \
		-u PAGESTORE_TEST_FAULT_WATCHDOG_MS \
		"$BIN/pg_ctl" -D "$WRITER" -l "$WRITER/writer.log" -w start \
		>/dev/null 2>&1 || fail "could not restart unarmed writer"
	python3 "$INSTALL_ORACLE" unchanged "$PREPARED" "$BRANCH" \
		"$install_control/before.json" || fail "install crash changed its source or control"
	if [ "$install_phase" != after_manifest ]; then
		[ ! -e "$BRANCH/pagestore_branch.manifest" ] ||
			fail "incomplete install published a branch manifest"
		if "$BIN/pg_ctl" -D "$BRANCH" -l "$install_control/startup.log" -w start \
			>/dev/null 2>&1; then
			fail "partially installed branch was admitted"
		fi
		grep -F 'pagestore.timeline requires pagestore_branch.manifest' \
			"$install_control/startup.log" >/dev/null ||
			fail "partial branch failed for a reason other than the manifest fence"
		[ ! -e "$BRANCH/postmaster.pid" ] || fail "failed branch startup remains live"
	else
		python3 "$INSTALL_ORACLE" installed "$PREPARED" "$BRANCH" ||
			fail "post-publication crash left an incomplete installation"
	fi
	install_branch_bootstrap >/dev/null || fail "portable install retry failed"
	python3 "$INSTALL_ORACLE" installed "$PREPARED" "$BRANCH" ||
		fail "retried installation differs from prepared artifacts"
	python3 "$INSTALL_ORACLE" snapshot-installed "$BRANCH" \
		"$install_control/installed.json" || fail "could not snapshot completed install"
	install_branch_bootstrap >/dev/null || fail "repeated portable install failed"
	python3 "$INSTALL_ORACLE" equal-installed "$BRANCH" \
		"$install_control/installed.json" || fail "repeated portable install is not idempotent"
	python3 "$INSTALL_ORACLE" unchanged "$PREPARED" "$BRANCH" \
		"$install_control/before.json" || fail "install retry changed its source or control"
	echo "ok   - portable bootstrap crash/retry: $install_phase"
done
"$BIN/pg_ctl" -D "$BRANCH" -l "$BRANCH/branch.log" -w start >/dev/null 2>&1 ||
	fail "independent branch compute did not boot"
fi
wait_branch_promotion || fail "portable branch recovery did not promote"
assert_eq "$("${BP[@]}" -c "SELECT pg_is_in_recovery();")" "f" \
	"portable branch recovery promoted from the prepared checkpoint"
assert_eq "$("${BP[@]}" -c "SELECT current_setting('pagestore.route_all');")" "on" \
	"branch compute uses page-store routing, not its copied local heap"
assert_eq "$("${BP[@]}" -c "SELECT pg_xact_status('$ddl_xid'::text::xid8);")" \
	"committed" "branch SLRU marks the relation-creation transaction committed"
assert_eq "$("${BP[@]}" -c "SELECT position('note'::bytea in
	pagestore_read_at('pg_attribute', 0, '$attblock', '$fork_lsn')) > 0;")" \
	"t" "branch can read the materialized pg_attribute page at its fork"
assert_eq "$("${BP[@]}" -c "SELECT note FROM mvp_golden WHERE id=1;")" \
	"before_fork" "branch sees the materialized pre-fork row"
assert_eq "$("${BP[@]}" -c "SELECT count(*) FROM mvp_golden WHERE id=2;")" \
	"0" "branch excludes the materialized post-fork parent row"
assert_eq "$("${BP[@]}" -c "SELECT pagestore_ext.pagestore_shipped_wal_lsn();")" \
	"${target_lsn:-$fork_lsn}" "branch sees the exact durable WAL boundary"

"${BP[@]}" -c "INSERT INTO mvp_golden VALUES (3, 'branch_local'); CHECKPOINT;" \
	>/dev/null || fail "branch could not write on its own timeline"
echo "pagestore.startup_ancestry_timeout = '90s'" >> "$BRANCH/postgresql.conf"
if [ "$ONLINE" = --online ]; then
	"$BIN/pg_ctl" -D "$BRANCH" -m immediate -w stop >/dev/null 2>&1 || fail "stop child before crash recovery"
	"${start_child[@]}" >"$TMPROOT/restarted.json" || fail "branch compute crash recovery failed"
	cmp "$TMPROOT/endpoint.json" "$TMPROOT/restarted.json" || fail "restart changed branch identity"
else
	"$BIN/pg_ctl" -D "$BRANCH" -m fast -w restart >/dev/null 2>&1 ||
		fail "branch compute restart failed"
fi
assert_eq "$("${BP[@]}" -c "SELECT current_setting('pagestore.startup_ancestry_timeout');")" \
	"90s" "branch startup ancestry timeout is configurable"
assert_eq "$("${BP[@]}" -c "SELECT note FROM mvp_golden WHERE id=3;")" \
	"branch_local" "branch write survives compute restart on timeline 1"
assert_eq "$("${BP[@]}" -c "SELECT count(*) FROM mvp_golden WHERE id=2;")" \
	"0" "branch ancestry cutoff survives compute restart"

if [ -n "$AT_LSN" ]; then
	assert_eq "$("${BP[@]}" -c "SELECT count(*) FROM mvp_golden WHERE id IN (5,6)")" 2 "commits after online base included"
	assert_eq "$("${BP[@]}" -c "SELECT string_agg(note, ',' ORDER BY id) FROM bulk_cut")" 'first,replacement,third' "truncate, COPY and UPSERT across a segment switch"
	assert_eq "$("${BP[@]}" -c "SELECT count(*) FROM online_stream")" "$parent_rows" "all commits before target included"
	assert_eq "$("${BP[@]}" -c "SELECT count(*), count(*) FILTER (WHERE payload='updated'), count(*) FILTER (WHERE payload='v'||id AND id BETWEEN 101 AND 900) FROM cut_data")" '901|100|800' "updates, deletes, rollback and transaction spanning target"
	assert_eq "$("${BP[@]}" -c "SELECT payload=repeat('toast',12000) FROM cut_data WHERE id=1001")" t "last transaction includes TOAST data"
	assert_eq "$("${WP[@]}" -c "SELECT payload FROM cut_data WHERE id=2")" late "post-target commit stays on parent"
	# Reuse the same base twice, first before and then after the active
	# source branch's own recovery target. No source-local writes belong
	# to either child. Reuse the portable boot path with independent PGDATA.
	exercise_sibling()
	{
		local timeline=$1 target=$2
		local root="$TMPROOT/sibling-$timeline"
		local BRANCH="$root/data"
		local PREPARED="$TMPROOT/prepared-$timeline" config="$TMPROOT/child-$timeline.json"
		local -a BP cmd
		BP=("$BIN/psql" -h "$root/socket" -p 5432 -U postgres -tA -v ON_ERROR_STOP=1)
		python3 - "$BRANCH_CONFIG" "$PREPARED" "$timeline" >"$config" <<'PYCFG'
import json, sys
with open(sys.argv[1]) as f:
    print(json.dumps(dict(json.load(f), prepared_dir=sys.argv[2], new_timeline=int(sys.argv[3]))))
PYCFG
		if [ "$timeline" = 5 ] || [ "$timeline" = 6 ]; then
			cmd=("$BRANCHPREP" --history "$history" --config "$config" --at-time "$target")
			for bad in 1970-01-01T00:00:00Z 9999-12-31T23:59:59Z; do
				if "$BRANCHPREP" --history "$history" --config "$config" --at-time "$bad" >"$config.bad" 2>&1; then
					fail "accepted timestamp outside history bounds"
				fi
				[ ! -e "$PREPARED/pagestore_branch.prepare.json" ] || fail "invalid timestamp bound the child"
			done
		elif [ -n "$HISTORY" ]; then
			cmd=("$BRANCHPREP" --history "$history" --config "$config" --at-lsn "$target")
		else
			cmd=("$BRANCHPREP" --from-base "$BRANCH_CONFIG" --config "$config" --at-lsn "$target")
		fi
		if [ "$timeline" = 2 ] || [ "$timeline" = 5 ] || { [ -n "$HISTORY" ] && [ "$timeline" = 3 ]; }; then
			local fault=branch_prepare.after_prepared_receipt
			if [ "$timeline" = 3 ]; then
				fault=branch_prepare.before_prepared_receipt
			fi
			mkdir -m 700 "$TMPROOT/clone-fault-$timeline" || fail "clone fault setup"
			printf 'arm\n' >"$TMPROOT/clone-fault-$timeline/arm"
			env -u PAGESTORE_TEST_FAULT_OPERATION_ID -u PAGESTORE_TEST_FAULT_WATCHDOG_MS \
				PAGESTORE_TEST_FAULT_NAME="$fault" \
				PAGESTORE_TEST_FAULT_ACTION=crash PAGESTORE_TEST_FAULT_HIT=1 \
				PAGESTORE_TEST_FAULT_DIR="$TMPROOT/clone-fault-$timeline" \
				PAGESTORE_TEST_FAULT_SCENARIO=mvp-golden PAGESTORE_TEST_FAULT_SEED=1 \
				PAGESTORE_TEST_FAULT_OPERATION=clone-crash "${cmd[@]}"
			assert_eq "$?" 88 "controller crashed preparing sibling $timeline at $fault"
			if [ -n "$HISTORY" ] && [ "$timeline" = 2 ]; then
				sed 's/"schema":1/"schema":1,"retention_seconds":1/' "$history" >"$TMPROOT/rolling.json"
				rolling="$TMPROOT/rolling.json"
				sleep 2
				assert_eq "$("$BRANCHPREP" --history "$rolling" --prune)" '{"retired": []}' \
					"interrupted clone protects an expired snapshot"
			fi
		fi
		"${cmd[@]}" >"$config.out" || fail "could not reuse base on timeline $timeline"
		if [ "$timeline" = 5 ] || [ "$timeline" = 6 ]; then
			assert_eq "$(python3 -c 'import json,sys; print(json.load(sys.stdin)["target_time"])' <"$config.out")" \
				"$target" "receipt preserves the requested UTC timestamp"
			target=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["target_lsn"])' <"$config.out")
		fi
		if [ -n "$HISTORY" ] && [ "$timeline" = 2 ]; then
			assert_eq "$("$BRANCHPREP" --history "$rolling" --prune)" '{"retired": [10]}' \
				"retire the expired base and preserve the window boundary"
			assert_eq "$("${WP[@]}" -c "SELECT state FROM pagestore_ext.pagestore_timeline_state(10)")" \
				deleted "expired snapshot is deleted before reuse"
			"$BRANCHPREP" --history "$rolling" --snapshot >"$TMPROOT/recycled.json" ||
				fail "could not recycle expired history slot"
			assert_eq "$("${WP[@]}" -c "SELECT state || ':' || incarnation FROM pagestore_ext.pagestore_timeline_state(10)")" \
				live:2 "recycled snapshot uses the next incarnation"
		elif [ -n "$HISTORY" ] && [ "$timeline" = 4 ]; then
			"$BRANCHPREP" --history "$rolling" --snapshot >"$TMPROOT/automatic.json" ||
				fail "automatic retirement before capture failed"
			assert_eq "$("${WP[@]}" -c "SELECT state || ':' || incarnation FROM pagestore_ext.pagestore_timeline_state(11)")" \
				live:2 "automatic retention rotates the other slot"
		fi
		"${cmd[@]}" >"$config.retry" || fail "sibling retry failed"
		cmp "$config.out" "$config.retry" || fail "retry changed the sibling receipt"
		if [ -n "$HISTORY" ]; then
			local checkpoint_redo checkpoint_lsn fork_lsn chosen
			read -r checkpoint_redo checkpoint_lsn fork_lsn chosen < <(
				python3 -c 'import json,sys; j=json.load(sys.stdin); assert j["shared_wal"]; print(j["checkpoint_redo_lsn"],j["recovery_lsn"],j["fork_lsn"],j["source_identity"]["new_timeline"])' <"$config.out")
			assert_eq "$chosen" "$((timeline == 2 ? 10 : 11))" "newest history snapshot at or before target $target"
		fi
		"${cmd[@]}" --start-branch "$root" >"$config.endpoint" || fail "sibling $timeline did not boot"
		wait_branch_promotion || fail "sibling failed to promote"
		assert_eq "$("${BP[@]}" -c "SELECT pagestore_ext.pagestore_shipped_wal_lsn()")" "$target" "sibling has an exact WAL boundary"
		assert_eq "$("${BP[@]}" -c "SELECT count(*) FROM mvp_golden WHERE id=3")" 0 "sibling excludes source-local writes"
		assert_eq "$("${BP[@]}" -c "SELECT count(*) FROM bulk_cut")" 3 "sibling replays the common WAL prefix"
		if [ "$timeline" = 5 ]; then
			assert_eq "$("${BP[@]}" -c "SELECT length(payload) FROM cut_data WHERE id=1001")" 60000 "include commit at exact timestamp"
			assert_eq "$("${BP[@]}" -c "SELECT payload FROM cut_data WHERE id=2")" updated "exclude transaction committing after timestamp"
			assert_eq "$("${BP[@]}" -c "SELECT payload FROM cut_data WHERE id=1")" updated "exclude rollback and later update"
		elif [ "$timeline" = 2 ] || [ "$timeline" = 4 ]; then
			assert_eq "$("${BP[@]}" -c "SELECT to_regclass('cut_data') IS NULL")" t "earlier sibling excludes later DDL"
		else
			assert_eq "$("${BP[@]}" -c "SELECT payload FROM cut_data WHERE id=2")" late "later sibling includes the parent commit"
			assert_eq "$("${BP[@]}" -c "SELECT count(*) FROM cut_data WHERE id=1001")" 0 "later sibling includes the parent delete"
			assert_eq "$("${BP[@]}" -c "SELECT note FROM mvp_golden WHERE id=2")" after_fork "later sibling sees its final commit"
		fi
		"${BP[@]}" -c "INSERT INTO mvp_golden VALUES (3, 'sibling_$timeline');" >/dev/null || fail "sibling write failed"
		"$BIN/pg_ctl" -D "$BRANCH" -m fast -w stop >/dev/null 2>&1 || fail "sibling stop failed"
	}
	exercise_sibling 2 "$early_lsn"
	exercise_sibling 3 "$late_lsn"
	if [ -n "$HISTORY" ]; then
		exercise_sibling 5 "$target_time"
		exact=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["fork_lsn"])' <"$TMPROOT/second.json")
		exercise_sibling 4 "$exact"
		idle_time=$("${WP[@]}" -c "SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')")
		exercise_sibling 6 "$idle_time"
	fi
	cmp "$TMPROOT/staged.json" <("$BRANCHPREP" --config "$BRANCH_CONFIG" --at-lsn "$target_lsn") ||
		fail "base receipt changed during sibling preparation"
	assert_eq "$("${BP[@]}" -c "SELECT note FROM mvp_golden WHERE id=3")" branch_local "active source stays independent"
	assert_eq "$("${WP[@]}" -c "SELECT count(*) FROM mvp_golden WHERE id=3")" 0 "sibling writes stay private"
	echo "pagestore exact LSN branch scenario: PASS"
	exit 0
fi
if [ "$ONLINE" = --online ]; then
	assert_eq "$("${BP[@]}" -c "SELECT count(*) FROM mvp_golden WHERE id IN (5,6)")" 0 "branch excludes in-flight and post-cut parent transactions"
	assert_eq "$("${BP[@]}" -c "SELECT count(*) = max(id) AND count(*) BETWEEN $lower AND $upper AND count(*) < $parent_rows FROM online_stream")" t "child sees a strict committed prefix"
	assert_eq "$("${WP[@]}" -c "SELECT count(*) FROM mvp_golden WHERE id=3")" 0 "branch writes stay private"
	echo "pagestore online branch scenario: PASS"
	exit 0
fi

# A branch can still be generating WAL at positions numerically below the
# store fork after bootstrap.  Crash after a checkpoint in that interval so
# startup must query fork sizes while replaying the branch's own WAL.
"${BP[@]}" -c "CHECKPOINT;" >/dev/null || fail "branch checkpoint before crash failed"
assert_eq "$("${BP[@]}" -c "SELECT redo_lsn < '$fork_lsn'::pg_lsn FROM pg_control_checkpoint();")" \
	"t" "branch crash checkpoint redo precedes its store fork"
"${BP[@]}" -c "INSERT INTO mvp_golden VALUES (4, 'branch_crash_replay');" >/dev/null ||
	fail "branch write before crash failed"
"$BIN/pg_ctl" -D "$BRANCH" -l "$BRANCH/branch.log" -m immediate -w restart >/dev/null 2>&1 ||
	fail "branch crash recovery before its store fork failed"
assert_eq "$("${BP[@]}" -c "SELECT note FROM mvp_golden WHERE id=4;")" \
	"branch_crash_replay" "branch crash recovery replays writes below the store fork"
assert_eq "$("${BP[@]}" -c "SELECT count(*) FROM mvp_golden WHERE id=2;")" \
	"0" "branch crash recovery keeps post-fork parent data hidden"

# Exercise redo that must load an existing page rather than restore a full-page
# image. The branch checkpoint still precedes the store's finite fork point.
"${BP[@]}" -c "ALTER SYSTEM SET full_page_writes = off;" >/dev/null ||
	fail "could not configure branch WAL without full-page writes"
"${BP[@]}" -c "SELECT pg_reload_conf();" >/dev/null || fail "branch WAL reload failed"
for _ in $(seq 1 50); do
	[ "$("${BP[@]}" -c "SHOW full_page_writes;")" = "off" ] && break
	sleep 0.1
done
assert_eq "$("${BP[@]}" -c "SHOW full_page_writes;")" "off" \
	"branch WAL uses incremental page records"
"${BP[@]}" -c "CHECKPOINT;" >/dev/null || fail "branch incremental redo checkpoint failed"
assert_eq "$("${BP[@]}" -c "SELECT redo_lsn < '$fork_lsn'::pg_lsn FROM pg_control_checkpoint();")" \
	"t" "incremental redo checkpoint precedes the store fork"
"${BP[@]}" -c "UPDATE mvp_golden SET note = 'branch_delta_replay' WHERE id=4;" >/dev/null ||
	fail "branch incremental write before crash failed"
"${BP[@]}" -c "UPDATE mvp_golden SET note = 'branch_delta_replay_twice' WHERE id=4;" >/dev/null ||
	fail "second branch incremental write before crash failed"
"$BIN/pg_ctl" -D "$BRANCH" -l "$BRANCH/branch.log" -m immediate -w restart >/dev/null 2>&1 ||
	fail "branch incremental crash recovery failed"
assert_eq "$("${BP[@]}" -c "SELECT note FROM mvp_golden WHERE id=4;")" \
	"branch_delta_replay_twice" "branch recovers multiple incremental WAL records below the store fork"
assert_eq "$("${BP[@]}" -c "SELECT count(*) FROM mvp_golden WHERE id=2;")" \
	"0" "incremental crash recovery keeps the parent snapshot isolated"
"$BIN/pg_ctl" -D "$BRANCH" -l "$BRANCH/branch.log" -m immediate -w restart >/dev/null 2>&1 ||
	fail "second branch crash recovery failed"
assert_eq "$("${BP[@]}" -c "SELECT note FROM mvp_golden WHERE id=4;")" \
	"branch_delta_replay_twice" "incremental recovery remains correct after a second crash"
if grep -q 'pg_control mirror ship failed' "$BRANCH/branch.log"; then
	fail "branch checkpoints failed to publish their CONTROL mirrors"
fi
echo "ok   - pre-fork-redo branch checkpoints mirror CONTROL without reader admission"
assert_eq "$("${WP[@]}" -c "SELECT count(*) FROM mvp_golden WHERE id=3;")" \
	"0" "parent remains isolated from the branch write"

# Operator-facing branch deletion.  The store already vetoes a timeline with
# descendants or retention owners; the SQL entry point adds the refusals only
# a compute can name, and the incarnation fence.
assert_eq "$("${WP[@]}" -c "SELECT state || ':' || incarnation FROM pagestore_ext.pagestore_timeline_state(1);")" \
	"live:1" "the writer reports the branch timeline live at its incarnation"
assert_eq "$("${WP[@]}" -c "SELECT state IS NULL AND incarnation IS NULL FROM pagestore_ext.pagestore_timeline_state(99);")" \
	"t" "an undefined timeline has no lifecycle state"
assert_eq "$("${WP[@]}" -c "SELECT state IS NULL AND incarnation IS NULL FROM pagestore_ext.pagestore_timeline_state(500000);")" \
	"t" "a timeline id beyond the store's range is undefined, not an error"
expect_delete_error()
{
	local port_array=$1 args=$2 pattern=$3 message=$4 output

	if [ "$port_array" = branch ]; then
		output=$("${BP[@]}" -c "SELECT pagestore_ext.pagestore_delete_branch($args);" 2>&1) && fail "$message (accepted)"
	else
		output=$("${WP[@]}" -c "SELECT pagestore_ext.pagestore_delete_branch($args);" 2>&1) && fail "$message (accepted)"
	fi
	printf '%s\n' "$output" | grep -F "$pattern" >/dev/null ||
		fail "$message (got: $output)"
	echo "ok   - $message"
}
expect_delete_error branch "1, 1" "this server's own timeline" \
	"a branch compute cannot delete its own timeline"
expect_delete_error writer "0, 1" "main timeline" "the main timeline cannot be deleted"
expect_delete_error writer "1, 2" "is at incarnation 1, not 2" \
	"a stale or wrong incarnation does not delete the branch"
expect_delete_error writer "99, 1" "does not exist" "an undefined timeline cannot be deleted"
assert_eq "$("${BP[@]}" -c "SELECT note FROM mvp_golden WHERE id=3;")" \
	"branch_local" "refused deletions leave the branch usable"

"$BIN/pg_ctl" -D "$BRANCH" -m fast -w stop >/dev/null 2>&1 ||
	fail "could not stop the branch compute before deleting its timeline"
assert_eq "$("${WP[@]}" -c "SELECT pagestore_ext.pagestore_delete_branch(1, 1);")" \
	"deleting" "the writer durably begins deleting the stopped branch"
case "$("${WP[@]}" -c "SELECT pagestore_ext.pagestore_delete_branch(1, 1);")" in
	deleting|deleted) echo "ok   - repeating an accepted deletion succeeds" ;;
	*) fail "repeating an accepted deletion was refused" ;;
esac
timeline_deleted=no
for _ in $(seq 1 600); do
	if [ "$("${WP[@]}" -c "SELECT state FROM pagestore_ext.pagestore_timeline_state(1);")" = "deleted" ]; then
		timeline_deleted=yes
		break
	fi
	sleep 0.1
done
assert_eq "$timeline_deleted" "yes" "store maintenance finishes the deletion"
assert_eq "$("${WP[@]}" -c "SELECT pagestore_ext.pagestore_delete_branch(1, 1);")" \
	"deleted" "deleting an already deleted incarnation reports deleted"
if "$BIN/pg_ctl" -D "$BRANCH" -l "$BRANCH/branch.log" -w start >/dev/null 2>&1; then
	fail "a compute booted on a deleted timeline"
fi
echo "ok   - the deleted branch's compute no longer starts"
assert_eq "$("${WP[@]}" -c "SELECT string_agg(note, ',' ORDER BY id) FROM mvp_golden;")" \
	"before_fork,after_fork" "the parent is untouched by the branch's deletion"
assert_eq "$("${MP[@]}" -c "SELECT string_agg(note, ',' ORDER BY id) FROM mvp_golden;")" \
	"before_fork,after_fork" "the materializer still serves the parent from the store"

echo "----"
echo "pagestore MVP golden scenario: PASS"
