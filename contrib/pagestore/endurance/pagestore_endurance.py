#!/usr/bin/env python3
"""Continuously run a real-PostgreSQL pagestore topology and look for bugs.

See ENDURANCE.md next to this file for the design, the oracles and the known
gaps.  Standard library only; pass the meson build directory (with a
tmp_install) as --build.
"""

from __future__ import annotations

import argparse
from collections import deque
import contextlib
import json
import math
import os
import random
import re
import select
import shlex
import shutil
import signal
import socket
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any


import pagestore_resources


DEFAULT_DAEMON_START_TIMEOUT = 600


def compute_resources_alive(pg, handle) -> bool:
    # stop() clears expected_up before closing its pidfd. Check on both sides
    # of select so a reused/closed descriptor cannot be sampled as the old root.
    if not pg.expected_up or pg.postmaster is not handle:
        return False
    try:
        alive = not handle.exited()
    except (OSError, ValueError):
        if not pg.expected_up or pg.postmaster is not handle:
            return False
        raise
    return alive and pg.expected_up and pg.postmaster is handle


class Failure(Exception):
    """A product-level finding: the run stops and its root is preserved."""

    def __init__(self, kind: str, detail: str):
        super().__init__(f"{kind}: {detail}")
        self.kind = kind
        self.detail = detail


class ArchiveRestartpointPolicy:
    """Bounded equivalent of the materializer supervisor's idle policy."""

    def __init__(self, idle_seconds: float = 30):
        self.idle_seconds = idle_seconds
        self.last_replay = None
        self.changed_at = None
        self.retry_after = 0.0
        self.last_restart = None

    def should_restart(self, now: float, replay: str, marker: str) -> bool:
        def lsn(value: str) -> int:
            hi, lo = value.split("/", 1)
            return (int(hi, 16) << 32) | int(lo, 16)

        replay_value, marker_value = lsn(replay), lsn(marker)
        if self.last_replay != replay_value:
            self.last_replay = replay_value
            self.changed_at = now
        if replay_value <= marker_value or self.changed_at is None:
            return False
        if self.last_restart == (replay_value, marker_value):
            return False
        if now < self.retry_after or now - self.changed_at < self.idle_seconds:
            return False
        self.retry_after = now + self.idle_seconds
        self.changed_at = now
        self.last_restart = (replay_value, marker_value)
        return True


def preserve_success_logs(root: Path, keep: Path) -> None:
    """Keep bounded context and recent warnings before removing a passed run."""
    # Reusing a seed replaces its prior successful evidence; do not leave
    # warnings or branch logs from an earlier run under the same seed.
    for old in keep.glob("*.log.tail"):
        old.unlink()
    for old in keep.glob("*.log.warnings"):
        old.unlink()
    # A long run may create many branch logs. Bound both their count and the
    # evidence kept per log so a passing 72-hour run does not retain bulk data.
    branches = sorted(root.glob("branch*.log"), key=lambda p: p.stat().st_mtime,
                      reverse=True)[:4]
    for src in [root / "daemon.log", root / "writer.log", root / "materializer.log", *branches]:
        if not src.is_file():
            continue
        warnings = deque(maxlen=1024)
        with src.open("rb") as stream:
            for line in stream:
                if any(word in line for word in (b"WARNING:", b"ERROR:", b"FATAL:",
                                                  b"PANIC:", b"refused historical recovery")):
                    warnings.append(line[:1024].rstrip(b"\r\n") + b"\n")
            stream.seek(0, os.SEEK_END)
            stream.seek(max(0, stream.tell() - 512 * 1024))
            (keep / (src.name + ".tail")).write_bytes(stream.read())
        if warnings:
            (keep / (src.name + ".warnings")).write_bytes(b"".join(warnings))


def reclaimed_store_files(path: Path, store: Path, before: tuple, lines: list[str]) -> bool:
    """Accept only vanished PageStore files under the same measured directories."""
    pattern = re.compile(r"^du: cannot access '" + re.escape(str(store)) +
                         r"/(layer_[0-9]+_[0-9a-f]{16}|seg_[0-9]{8,10})': No such file or directory$")
    matches = [pattern.fullmatch(line) for line in lines]
    if not all(matches):
        return False
    try:
        after = (path.lstat(), store.lstat())
        if any(not stat.S_ISDIR(old.st_mode) or not stat.S_ISDIR(new.st_mode) or
               (old.st_dev, old.st_ino) != (new.st_dev, new.st_ino)
               for old, new in zip(before, after)):
            return False
        for match in matches:
            try:
                (store / match.group(1)).lstat()
            except FileNotFoundError:
                continue
            return False
    except OSError:
        return False
    return True


def directory_kb(path: Path) -> int:
    """Allocated bytes, including hidden files; never follow external symlinks."""
    # Prefer an error-free scan. Under sustained reclamation, accept the
    # last total only when the reported PageStore files are still absent.
    env = os.environ.copy()
    env["LC_ALL"] = "C"
    store = path if path.name == "store" else path / "store"
    before = None
    for attempt in range(3):
        if attempt == 2:
            try:
                before = (path.lstat(), store.lstat())
            except OSError:
                pass
        result = subprocess.run(["du", "-sk", "--", str(path)],
                                capture_output=True, text=True, timeout=120, env=env)
        if result.returncode == 0:
            return int(result.stdout.split("\t", 1)[0])
        lines = result.stderr.strip().splitlines()
        vanished = lines and all(line.startswith("du: cannot access ") and
                                 line.endswith(": No such file or directory")
                                 for line in lines)
        if attempt == 2 and vanished and before and reclaimed_store_files(path, store, before, lines):
            output = result.stdout.splitlines()
            if len(output) == 1:
                count, separator, target = output[0].partition("\t")
                if separator and count.isascii() and count.isdecimal() and target == str(path):
                    return int(count)
        if not vanished or attempt == 2:
            raise ValueError(f"du {path.name}: {result.stderr.strip()[:200]}")
    raise AssertionError("unreachable")


def store_category_kb(store: Path) -> dict[str, int]:
    """Collect optional per-entry allocated sizes without a large argv."""
    categories = {}
    with os.scandir(store) as entries:
        for entry in entries:
            info = entry.stat(follow_symlinks=False)
            categories[entry.name] = (directory_kb(Path(entry.path))
                                      if stat.S_ISDIR(info.st_mode)
                                      else (info.st_blocks + 1) // 2)
    return categories


def space_snapshot(root: Path, store: Path, args: argparse.Namespace) -> dict[str, Any]:
    # Read filesystem headroom first, so other users' consumption is visible
    # even if an allocated-size scan subsequently fails.
    free = shutil.disk_usage(root).free
    if free < args.min_free_gb * 2**30:
        raise Failure("disk_free", f"filesystem has {free / 2**30:.2f} GiB free "
                      f"< --min-free-gb={args.min_free_gb:g}")
    total = directory_kb(root)
    if total > args.max_run_gb * 1048576:
        raise Failure("run_size", f"whole run is {total / 1048576:.2f} GiB "
                      f"> --max-run-gb={args.max_run_gb:g}")
    # A missing store is expected during provisioning, before import starts.
    store_size = directory_kb(store) if store.exists() else 0
    if store_size > args.max_store_gb * 1048576:
        raise Failure("store_size", f"store is {store_size / 1048576:.2f} GiB "
                      f"> --max-store-gb={args.max_store_gb:g}")
    return {"run_kb": total, "store_total_kb": store_size,
            "filesystem_free_bytes": free}


# Log lines that are never legitimate, whatever event the driver injected --
# except "terminated by signal 9" for a backend the driver killed itself
# (Run.killed_pids).  A postmaster logs no child exits during an immediate
# shutdown or after the first crash, so no other signal-9 line is expected.
BAD_LOG = re.compile(
    r"PANIC:|TRAP:|invalid page in block|could not read block|"
    r"unexpected data beyond EOF|terminated by signal (6|7|9|11)\b|"
    r"AddressSanitizer|stack smashing|"
    r"ERROR:\s+pagestore localsvc: daemon reported error for op 8\b|"
    r"pagestore materializer retention advance (was rejected|failed)"
)
INJECTED_KILL = re.compile(r"\(PID (\d+)\) was terminated by signal 9\b")

# Errors a client may see while the writer crashes or restarts under it.
# Anything else during a writer fault is still a finding.
FAULT_ERROR = re.compile(
    r"server closed the connection unexpectedly|terminating connection|"
    r"connection to server .* failed|connection to server was lost|could not connect|"
    r"could not create connection|aborted while establishing connection|no connection to the server|"
    r"the database system is (in recovery mode|shutting down|starting up|not yet accepting connections)|"
    r"could not (send|receive) data|perhaps the backend died|Run was aborted|"
    r"This probably means the server terminated abnormally|before or while processing the request"
)
ERROR_LINE = re.compile(r"\b(ERROR|FATAL|PANIC):|error:")


def unexpected_errors(output: str) -> list[str]:
    return [l for l in output.splitlines() if ERROR_LINE.search(l) and not FAULT_ERROR.search(l)]


def quoted(value: Any) -> str:
    """A single-quoted postgresql.conf value or SQL literal."""
    return "'" + str(value).replace("'", "''") + "'"


NACCTS_PER_SCALE = 20000
NDOCS_PER_SCALE = 200
INITIAL_BALANCE = 1000
PROBE_TIMEOUT = 30          # the longest single poll inside wait_for()

WORKLOAD = {
    # weight, script
    "transfer": (10, """\
\\set a random(1, :naccts)
\\set b random(1, :naccts)
\\set lo least(:a, :b)
\\set hi greatest(:a, :b)
\\set amt random(1, 100)
BEGIN;
UPDATE acct SET bal = bal - :amt WHERE id = :lo;
UPDATE acct SET bal = bal + :amt WHERE id = :hi;
END;
"""),
    "ev_insert": (8, """\
\\set k random(1, :naccts)
INSERT INTO ev(k, payload) VALUES (:k, repeat(md5(random()::text), (random() * 20)::int + 1));
"""),
    "ev_delete": (2, """\
\\set k random(1, :naccts)
DELETE FROM ev WHERE k BETWEEN :k AND :k + 5;
"""),
    "doc_update": (2, """\
\\set id random(1, :ndocs)
\\set n random(1, 3000)
UPDATE doc SET ver = ver + 1,
  body = (SELECT string_agg(md5(random()::text), '') FROM generate_series(1, :n))
  WHERE id = :id;
"""),
    "abort": (2, """\
\\set a random(1, :naccts)
BEGIN;
UPDATE acct SET bal = bal + 12345 WHERE id = :a;
INSERT INTO ev(k, payload) VALUES (:a, 'aborted');
ROLLBACK;
"""),
    "savepoint": (2, """\
\\set a random(1, :naccts)
BEGIN;
SAVEPOINT s;
UPDATE acct SET bal = bal + 777 WHERE id = :a;
ROLLBACK TO s;
INSERT INTO ev(k, payload) VALUES (:a, 'after-subabort');
COMMIT;
"""),
    "twophase": (1, """\
\\set a random(1, :naccts)
\\set b random(1, :naccts)
\\set lo least(:a, :b)
\\set hi greatest(:a, :b)
\\set r random(1, 1000000000)
BEGIN;
UPDATE acct SET bal = bal - 1 WHERE id = :lo;
UPDATE acct SET bal = bal + 1 WHERE id = :hi;
PREPARE TRANSACTION 'e:client_id-:r';
COMMIT PREPARED 'e:client_id-:r';
"""),
    "lock_share": (1, """\
\\set a random(1, :naccts)
BEGIN;
SELECT id FROM acct WHERE id BETWEEN :a AND :a + 3 FOR KEY SHARE;
SELECT pg_sleep(0.01);
COMMIT;
"""),
}


def pid_alive(pid: int | None) -> bool:
    if pid is None:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def unlink_shm(name: str) -> None:
    if name.startswith("tcp://"):
        return
    if name.startswith("unix://"):
        sock = name[len("unix://"):]
    elif name.startswith("/") and "/" not in name[1:]:
        sock = f"/tmp/cpgd-sock-{os.geteuid()}/{name[1:]}.sock"
    else:
        sock = name
    for path in (sock, f"{sock}.lock"):
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
    try:
        import _posixshmem                       # legacy shm cleanup if any
        _posixshmem.shm_unlink(name)
    except (ImportError, FileNotFoundError, OSError):
        pass


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class PostmasterHandle:
    """Keep the kernel process identity, including across numeric PID reuse."""

    def __init__(self, fd: int, pid: int):
        self.fd = fd
        self.pid = pid
        self.children: dict[int, PostmasterHandle] = {}

    @classmethod
    def open(cls, pid: int, datadir: Path, postgres: Path) -> "PostmasterHandle":
        if not hasattr(os, "pidfd_open") or not hasattr(signal, "pidfd_send_signal"):
            raise Failure("cleanup_identity", "endurance requires Linux pidfd support (Python 3.9+)")
        fd = os.pidfd_open(pid)
        try:
            # A stale PID file is not ownership evidence. Pin first, then check
            # the executable and -D argument while that pinned process is live.
            proc = Path(f"/proc/{pid}")
            argv = (proc / "cmdline").read_bytes().split(b"\0")
            directory = os.fsencode(str(datadir.resolve()))
            owns_directory = any(argv[i] == b"-D" and argv[i + 1] == directory
                                 for i in range(len(argv) - 1))
            if not (proc / "exe").samefile(postgres) or not owns_directory:
                raise Failure("cleanup_identity", f"PID {pid} is not this compute's postmaster")
            if select.select([fd], [], [], 0)[0]:
                raise ProcessLookupError(f"postmaster {pid} exited while its identity was checked")
            return cls(fd, pid)
        except FileNotFoundError as error:
            # Linux tears down /proc/<pid>/exe before the exiting task
            # necessarily makes its pidfd readable. Wait on the pinned kernel
            # identity briefly; never infer exit from missing procfs alone.
            exited = bool(select.select([fd], [], [], 1)[0])
            os.close(fd)
            if exited:
                raise ProcessLookupError(f"postmaster {pid} exited") from error
            raise Failure("cleanup_identity", f"cannot verify live PID {pid}: {error}") from error
        except BaseException:
            os.close(fd)
            raise

    def exited(self) -> bool:
        return bool(select.select([self.fd], [], [], 0)[0])

    def pin_children(self) -> None:
        if self.exited():
            return
        try:
            pids = Path(f"/proc/{self.pid}/task/{self.pid}/children").read_text().split()
        except FileNotFoundError:
            if self.exited():
                return
            # The children file depends on CONFIG_CHECKPOINT_RESTORE; pidfds
            # and ordinary procfs parentage work without that kernel option.
            pids = []
            for proc in Path("/proc").iterdir():
                if not proc.name.isdecimal():
                    continue
                try:
                    stat = (proc / "stat").read_text().rsplit(") ", 1)[1].split()
                    if int(stat[1]) == self.pid:
                        pids.append(proc.name)
                except (FileNotFoundError, ProcessLookupError, PermissionError):
                    continue
        for value in pids:
            pid = int(value)
            child = next((child for child in self.children.values()
                          if child.pid == pid and not child.exited()), None)
            if child is not None:
                child.pin_children()
                continue
            try:
                fd = os.pidfd_open(pid)
            except ProcessLookupError:
                continue
            adopted = False
            try:
                stat = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
                # Pin before checking parentage; reject a recycled PID, and
                # never infer ownership merely from a numeric process group.
                if int(stat[1]) != self.pid or self.exited() or select.select([fd], [], [], 0)[0]:
                    continue
                child = PostmasterHandle(fd, pid)
                self.children[fd] = child
                adopted = True
                child.pin_children()
            except (FileNotFoundError, ProcessLookupError):
                # Linux procfs may report ESRCH after opening stat but before
                # reading it. Ignore disappearance only if this pinned child
                # has actually exited; retain fail-closed ownership checks.
                if not select.select([fd], [], [], 0)[0]:
                    raise
            finally:
                if not adopted:
                    os.close(fd)

    def wait_children(self, deadline: float | None = None) -> None:
        if deadline is None:
            deadline = time.monotonic() + 60
        for child in self.children.values():
            remaining = max(0, deadline - time.monotonic())
            if not select.select([child.fd], [], [], remaining)[0]:
                raise Failure("cleanup_timeout", "an owned postmaster child did not exit")
            child.wait_children(deadline)

    def wait_exit(self) -> None:
        if not select.select([self.fd], [], [], 60)[0]:
            raise Failure("cleanup_timeout", "the pinned postmaster did not exit")

    def kill(self) -> None:
        try:
            signal.pidfd_send_signal(self.fd, signal.SIGKILL)
        except ProcessLookupError:
            pass                                # the pinned process already exited
        self.wait_exit()

    def close(self) -> None:
        for child in self.children.values():
            child.close()
        self.children.clear()
        os.close(self.fd)


class Pg:
    """One PostgreSQL compute owned by the driver."""

    def __init__(self, run: "Run", name: str, datadir: Path):
        self.run = run
        self.name = name
        self.datadir = datadir
        self.port = free_port()
        self.log = run.root / f"{name}.log"
        self.expected_up = False
        self.log_scanned = 0
        self.postmaster: PostmasterHandle | None = None

    def ctl(self, *args: str, env: dict[str, str] | None = None, timeout: int = 300) -> subprocess.CompletedProcess:
        return subprocess.run(
            [str(self.run.bin / "pg_ctl"), "-D", str(self.datadir), *args],
            env=env or self.run.env, capture_output=True, text=True, timeout=timeout)

    def start(self) -> None:
        if not hasattr(os, "pidfd_open") or not hasattr(signal, "pidfd_send_signal"):
            raise Failure("cleanup_identity", "endurance requires Linux pidfd support (Python 3.9+)")
        if self.postmaster is not None:
            if not self.postmaster.exited():
                raise Failure("start_failed", f"{self.name} still has a live postmaster")
            self.postmaster.wait_children()
            self.postmaster.close()
            self.postmaster = None
        r = self.ctl("-l", str(self.log), "-w", "-t", "300", "start")
        if r.returncode == 0:
            self.pin_postmaster()
            self.expected_up = True
            return
        raise Failure("start_failed", f"{self.name} did not start: {r.stdout[-400:]} {r.stderr[-400:]}")

    def stop(self, mode: str = "fast", check: bool = True) -> None:
        self.expected_up = False
        if check and self.postmaster is not None:
            self.postmaster.pin_children()
        r = self.ctl("-m", mode, "-w", "-t", "300", "stop")
        # halt uses stop(check=False), retaining the handle for escalation;
        # ordinary stops release it, including permanently retired branches.
        if check and self.postmaster is not None and (r.returncode == 0 or self.postmaster.exited()):
            self.postmaster.wait_exit()
            self.postmaster.wait_children()
            self.postmaster.close()
            self.postmaster = None
        if check and r.returncode != 0:
            raise Failure("stop_failed", f"{self.name} ({mode}): {r.stdout[-300:]} {r.stderr[-300:]}")

    def pin_postmaster(self) -> None:
        pid = self.pid()
        if pid is None or pid <= 0:
            raise Failure("cleanup_identity", f"{self.name} has no valid postmaster PID")
        self.postmaster = PostmasterHandle.open(pid, self.datadir, self.run.bin / "postgres")

    def refresh_postmaster(self) -> None:
        """Re-acquire ownership after an external controller's writer restart."""
        if self.postmaster is not None:
            if not self.postmaster.exited():
                return
            self.postmaster.wait_children()
            self.postmaster.close()
            self.postmaster = None
        self.pin_postmaster()

    def crash(self) -> None:
        """Crash only the owned postmaster; wait for its pinned children.

        PostgreSQL children may have their own process groups. Numeric group
        disappearance cannot prove that they released the compute's shared memory.
        Keep handles on failure so ordinary cleanup can still wait for them.
        """
        self.expected_up = False
        if self.postmaster is None:
            raise Failure("cleanup_identity", f"{self.name} has no pinned postmaster for crash")
        self.postmaster.pin_children()
        self.postmaster.kill()
        self.postmaster.wait_children()
        self.postmaster.close()
        self.postmaster = None

    def halt(self) -> None:
        """Immediate shutdown, escalating only through a pinned process handle.

        PostgreSQL children observe postmaster death; never signal a numeric
        process group that could have been reused after pg_ctl timed out.
        """
        if self.postmaster is None:
            # Also handle a partially successful pg_ctl start. Validate its
            # executable/data directory before adopting a process from the PID file.
            if self.pid() is None:
                return
            try:
                self.pin_postmaster()
            except ProcessLookupError:
                return
        cleanup_complete = False
        try:
            # Do not call pg_ctl against a stale PID file after this generation
            # exited: even its numeric PID may now refer to an unrelated process.
            if self.postmaster.exited():
                self.postmaster.wait_children()
                cleanup_complete = True
                return
            self.postmaster.pin_children()
            try:
                self.stop("immediate", check=False)
            except subprocess.TimeoutExpired:
                pass
            if not self.postmaster.exited():
                self.postmaster.pin_children()
                self.postmaster.kill()
            self.postmaster.wait_children()
            cleanup_complete = True
        finally:
            self.expected_up = False
            if cleanup_complete:
                self.postmaster.close()
                self.postmaster = None

    def pid(self) -> int | None:
        try:
            return int((self.datadir / "postmaster.pid").read_text().splitlines()[0])
        except (OSError, ValueError, IndexError):
            return None

    def sql(self, sql: str, timeout: int = 600, check: bool = True) -> str:
        r = subprocess.run(
            [str(self.run.bin / "psql"), "-X", "-h", "127.0.0.1", "-p", str(self.port),
             "-U", "postgres", "-d", "postgres", "-qtA", "-v", "ON_ERROR_STOP=1", "-c", sql],
            env=self.run.env, capture_output=True, text=True, timeout=timeout)
        if r.returncode != 0:
            if check:
                raise SqlError(self.name, sql, r.stderr.strip())
            return ""
        return r.stdout.strip()

    def scan_log(self) -> None:
        try:
            with open(self.log, "r", errors="replace") as f:
                f.seek(self.log_scanned)
                chunk = f.read()
                self.log_scanned = f.tell()
        except OSError:
            return
        for line in chunk.splitlines():
            m = INJECTED_KILL.search(line)
            if m and int(m.group(1)) in self.run.killed_pids:
                self.run.killed_pids.discard(int(m.group(1)))   # once: PIDs are reused
                continue
            if BAD_LOG.search(line):
                raise Failure("bad_log", f"{self.name}: {line[:400]}")


class SqlError(Exception):
    def __init__(self, target: str, sql: str, stderr: str):
        super().__init__(f"{target}: {stderr[:400]} [{sql[:120]}]")
        self.stderr = stderr


class Run:
    def __init__(self, args: argparse.Namespace, seed: int, root: Path):
        self.args = args
        self.seed = seed
        self.rng = random.Random(seed)
        self.root = root
        build = Path(args.build).resolve()
        pgctl = next(build.glob("tmp_install/**/bin/pg_ctl"), None)
        if pgctl is None:
            sys.exit(f"no tmp_install under {build} (run: meson test -C {build} --suite setup)")
        self.bin = pgctl.parent
        prefix = self.bin.parent
        # LC_ALL=C: the driver parses tool output and matches English messages
        self.env = dict(os.environ, LD_LIBRARY_PATH=f"{prefix}/lib:{prefix}/lib64", PGCONNECT_TIMEOUT="20",
                        LC_ALL="C", LANGUAGE="C")
        for k in [k for k in self.env if k.startswith("PAGESTORE_TEST_FAULT")]:
            del self.env[k]
        cb = build / "contrib/pagestore"
        cpgd_dir = Path(os.environ["CPGD_BIN_DIR"]) if os.environ.get("CPGD_BIN_DIR") else cb
        self.daemon_bin = cpgd_dir / "cpgd" if (cpgd_dir / "cpgd").is_file() else cb / "pagestore_daemon"
        self.import_bin = cpgd_dir / "cpgd_import" if (cpgd_dir / "cpgd_import").is_file() else cb / "pagestore_import"
        self.inspect_bin = cpgd_dir / "cpgd_inspect" if (cpgd_dir / "cpgd_inspect").is_file() else cb / "pagestore_inspect"
        self.walrestore = cb / "pagestore_walrestore"
        self.control_restore = cb / "pagestore_control_restore"
        self.branch_prepare = self.bin / "pagestore_branch_prepare"
        self.store = root / "store"
        self.shm = f"/psendur_{os.getpid()}_{seed % 100000}"
        self.daemon: subprocess.Popen | None = None
        self.daemon_expected_up = False
        self.writer = Pg(self, "writer", root / "writer")
        self.mat = Pg(self, "materializer", root / "materializer")
        self.branches: list[tuple[int, Pg, Path]] = []   # (timeline, compute, scratch)
        self.branch_sums: dict[int, dict[str, str]] = {}  # last verified contents of each branch
        self.killed_pids: set[int] = set()                 # backends the driver SIGKILLed
        self.next_timeline = 1
        self.round = 0
        self.naccts = NACCTS_PER_SCALE * args.scale
        self.ndocs = NDOCS_PER_SCALE * args.scale
        self.events = open(root / "events.jsonl", "a", buffering=1)
        self.stop_sampler = threading.Event()
        self.sampler_thread: threading.Thread | None = None
        self.async_failure: Failure | None = None
        self.wait_deadline = 0.0
        self.stats = {"rounds": 0, "verifies": 0, "branches": 0, "events": {}}

    # ---- bookkeeping ----------------------------------------------------

    def event(self, kind: str, **fields: Any) -> None:
        rec = {"t": round(time.time(), 3), "round": self.round, "event": kind, **fields}
        self.events.write(json.dumps(rec) + "\n")
        if kind not in ("sample",):
            print(f"[{time.strftime('%H:%M:%S')}] seed={self.seed} r={self.round} {kind} "
                  + " ".join(f"{k}={v}" for k, v in fields.items())[:300], flush=True)
        self.stats["events"][kind] = self.stats["events"].get(kind, 0) + 1

    def computes(self) -> list[Pg]:
        return [self.writer, self.mat] + [b[1] for b in self.branches]

    def check_health(self) -> None:
        if self.async_failure:
            raise self.async_failure
        if self.daemon_expected_up and self.daemon and self.daemon.poll() is not None:
            raise Failure("daemon_died", f"pagestore_daemon exited with {self.daemon.returncode}")
        for pg in self.computes():
            pg.scan_log()
            if pg.expected_up:
                pid = pg.pid()
                if not pid_alive(pid):
                    raise Failure("compute_died", f"{pg.name} postmaster is gone")

    # ---- daemon ---------------------------------------------------------

    def start_daemon(self) -> None:
        # A SIGKILLed daemon leaves its segment READY, and "pagestore_inspect
        # health" does not check the daemon lease, so the probe below would
        # pass before the new daemon re-initializes it (finding E-8).  The
        # previous daemon has exited, so the stale object can go.
        unlink_shm(self.shm)
        log_path = self.root / "daemon.log"
        started = time.monotonic()
        deadline = started + self.args.daemon_start_timeout
        with log_path.open("a") as log:
            log_start = log.tell()
            self.daemon = subprocess.Popen(
                [str(self.daemon_bin), "--shm", self.shm, "--store", str(self.store), *self.args.daemon_arg],
                stdout=log, stderr=subprocess.STDOUT, env=self.env)
        detail = f"daemon did not become ready in {self.args.daemon_start_timeout:g} s"
        while (remaining := deadline - time.monotonic()) > 0:
            rc = self.daemon.poll()
            if rc is not None:
                detail = f"daemon exited with {rc} during recovery"
                break
            try:
                if subprocess.run([str(self.inspect_bin), "--shm", self.shm, "health"],
                                  capture_output=True, env=self.env, timeout=min(10, remaining)).returncode == 0:
                    self.daemon_expected_up = True
                    self.event("daemon_ready", seconds=round(time.monotonic() - started, 3))
                    return
            except subprocess.TimeoutExpired:
                pass
            time.sleep(min(0.1, max(0, deadline - time.monotonic())))
        with log_path.open("rb") as log:
            log.seek(0, os.SEEK_END)
            log.seek(max(log_start, log.tell() - 2048))
            last_line = next((line for line in reversed(log.read(2048).decode(errors="replace").splitlines())
                              if line.strip()), "")
        if last_line:
            detail += f"; last daemon message: {last_line}"
        raise Failure("daemon_start", detail)

    def stop_daemon(self, sig: int = signal.SIGTERM) -> None:
        self.daemon_expected_up = False
        if not self.daemon:
            return
        self.daemon.send_signal(sig)
        try:
            rc = self.daemon.wait(timeout=600)
        except subprocess.TimeoutExpired:
            raise Failure("daemon_hang", f"daemon ignored signal {sig} for 600 s")
        if sig == signal.SIGTERM and rc != 0:
            raise Failure("daemon_exit", f"clean daemon shutdown returned {rc}")
        if sig == signal.SIGKILL and rc != -signal.SIGKILL:
            raise Failure("daemon_exit", f"the daemon exited with {rc} before the injected SIGKILL")
        self.daemon = None

    def inspect(self, *what: str) -> str:
        r = subprocess.run([str(self.inspect_bin), "--shm", self.shm, *what],
                           capture_output=True, text=True, env=self.env, timeout=60)
        out = r.stdout.strip()
        if r.returncode != 0 or r.stderr.strip():
            out += f"\n[pagestore_inspect exited {r.returncode}] {r.stderr.strip()}"
        return out

    # ---- provisioning (mirrors mvp_golden_test.sh) ------------------------

    def run_tool(self, argv: list[str], what: str, timeout: int = 900) -> str:
        self.check_health()
        r = subprocess.run(argv, env=self.env, capture_output=True, text=True, timeout=timeout)
        self.check_health()
        if r.returncode != 0:
            raise Failure("tool_failed", f"{what}: rc={r.returncode} {r.stderr[-1500:]}")
        return r.stdout

    def restore_command(self, tl: int, segsize: int) -> str:
        def arg(v: Any) -> str:
            return shlex.quote(str(v)).replace("%", "%%")    # a literal % is %% in restore_command
        return (f"{arg(self.walrestore)} --shm {arg(self.shm)} --timeline {tl} "
                f"--incarnation 1 --segsize {segsize} %f %p")

    def wal_segment_size(self, datadir: Path) -> int:
        out = self.run_tool([str(self.bin / "pg_controldata"), str(datadir)], "pg_controldata")
        return int(re.search(r"Bytes per WAL segment:\s*(\d+)", out).group(1))

    def provision(self) -> None:
        self.store.mkdir(parents=True)
        self.run_tool([str(self.bin / "initdb"), "-D", str(self.writer.datadir), "-U", "postgres",
                       "-A", "trust"], "writer initdb")
        self.start_daemon()
        self.run_tool([str(self.import_bin), "--shm", self.shm, "--pgdata", str(self.writer.datadir)],
                      "pagestore_import")
        with open(self.writer.datadir / "postgresql.conf", "a") as f:
            f.write(f"""
shared_preload_libraries = 'pagestore'
pagestore.backend = 'localsvc'
pagestore.endpoint = {quoted(self.shm)}
pagestore.route_all = off
pagestore.auto_wal_index = on
pagestore.timeline = 0
io_method = sync
recovery_prefetch = try
archive_mode = on
archive_library = 'pagestore'
listen_addresses = '127.0.0.1'
port = {self.writer.port}
track_commit_timestamp = on
max_prepared_transactions = 64
max_connections = 100
checkpoint_timeout = 30s
max_wal_size = 128MB
autovacuum_naptime = 5s
log_line_prefix = '%m [%p] '
""")
        self.writer.start()
        self.run_tool([str(self.bin / "pg_basebackup"), "-h", "127.0.0.1", "-p", str(self.writer.port),
                       "-U", "postgres", "-D", str(self.mat.datadir), "--wal-method=none",
                       "--checkpoint=fast"], "materializer base backup")
        segsize = self.wal_segment_size(self.mat.datadir)
        self.archive_current_wal()
        with open(self.mat.datadir / "postgresql.conf", "a") as f:
            f.write(f"""
pagestore.route_all = on
pagestore.materializer = on
pagestore.auto_wal_index = off
pagestore.retention_owner_id = '1'
pagestore.retention_owner_generation = '1'
archive_mode = off
port = {self.mat.port}
hot_standby = on
shared_buffers = 32MB
max_standby_archive_delay = 60s
restore_command = {quoted(self.restore_command(0, segsize))}
""")
        (self.mat.datadir / "standby.signal").touch()
        for seg in (self.mat.datadir / "pg_wal").glob("0000000*"):
            if seg.is_file():
                seg.unlink()
        self.mat.start()
        self.writer.sql("CREATE SCHEMA pagestore_ext; CREATE EXTENSION pagestore WITH SCHEMA pagestore_ext;"
                        " CREATE EXTENSION amcheck;")
        self.writer.sql(f"""
CREATE TABLE acct(id int PRIMARY KEY, bal bigint NOT NULL, filler text);
INSERT INTO acct SELECT g, {INITIAL_BALANCE}, repeat('x', 80) FROM generate_series(1, {self.naccts}) g;
CREATE TABLE doc(id int PRIMARY KEY, ver int NOT NULL DEFAULT 0, body text);
ALTER TABLE doc ALTER COLUMN body SET STORAGE EXTERNAL;
INSERT INTO doc SELECT g, 0, repeat(md5(g::text), 100) FROM generate_series(1, {self.ndocs}) g;
CREATE TABLE ev(id bigserial PRIMARY KEY, k int NOT NULL REFERENCES acct(id), payload text,
                ts timestamptz DEFAULT now());
CREATE INDEX ev_k ON ev(k);
""", timeout=1800)
        # retention-owner authority for the branch controller
        auth = self.root / "controller-authority"
        auth.mkdir(mode=0o700)
        ms, as_ = self.mat.datadir.stat(), auth.stat()
        (auth / "retention-owner-1.json").write_text(json.dumps({
            "retention_generation": 1, "consumer_data_dir": str(self.mat.datadir),
            "consumer_instance_id": "endurance", "consumer_data_dev": ms.st_dev,
            "consumer_data_ino": ms.st_ino, "authority_namespace_dev": as_.st_dev,
            "authority_namespace_ino": as_.st_ino}) + "\n")
        wl = self.root / "workload"
        wl.mkdir()
        for name, (_, body) in WORKLOAD.items():
            (wl / f"{name}.sql").write_text(body)

    def configure_archive_lag_limits(self) -> None:
        materializer = self.args.materializer_max_lag_mb
        index = self.args.wal_index_max_lag_mb
        if materializer == 0 and index == 0:
            return
        # A limiter enabled before a durable marker exists can strand bootstrap.
        # Publish a replayed writer checkpoint before restarting with the limits.
        self.writer.sql("CHECKPOINT;")
        self.sync_materializer()
        self.mat.sql("CHECKPOINT;")
        self.wait_for("durable materializer marker before enabling archive limits",
                      lambda: self.mat.sql(
                          "SELECT pagestore_ext.pagestore_materialized_wal_lsn() > '0/0'::pg_lsn;",
                          timeout=self.probe_timeout()) == "t", self.args.sync_timeout)
        self.writer.stop("fast")
        with (self.writer.datadir / "postgresql.conf").open("a") as config:
            config.write(f"\npagestore.materializer_max_lag_mb = {materializer}\n"
                         f"pagestore.wal_index_max_lag_mb = {index}\n")
        self.writer.start()
        actual = self.writer.sql("SELECT current_setting('pagestore.materializer_max_lag_mb'), "
                                 "current_setting('pagestore.wal_index_max_lag_mb');")
        if actual != f"{materializer}|{index}":
            raise Failure("archive_lag_config", f"requested {materializer}|{index}, observed {actual}")
        self.event("archive_lag_limits", materializer_mb=materializer, wal_index_mb=index)

    # ---- WAL shipping and materialization waits --------------------------

    def probe_timeout(self) -> float:
        """One poll inside wait_for(): never past the wait's own deadline."""
        return max(1.0, min(PROBE_TIMEOUT, self.wait_deadline - time.time()))

    def wait_for(self, what: str, fn, timeout: float) -> None:
        deadline = self.wait_deadline = time.time() + timeout
        last: Any = None
        while time.time() < deadline:
            self.check_health()
            try:
                last = fn()
                if last is True:
                    return
            except (SqlError, subprocess.TimeoutExpired) as e:
                last = str(e)
            time.sleep(0.2)
        raise Failure("timeout", f"{what} not reached in {timeout:.0f} s (last: {str(last)[:300]})")

    def archive_current_wal(self) -> str:
        switch = self.writer.sql("SELECT pg_switch_wal();")
        seg = self.writer.sql(f"SELECT pg_walfile_name('{switch}'::pg_lsn - 1);")
        done = self.writer.datadir / "pg_wal/archive_status" / f"{seg}.done"
        policy = ArchiveRestartpointPolicy()
        next_probe = 0.0
        next_online_request = 0.0
        last_online_request = None

        def archived() -> bool:
            nonlocal next_probe, next_online_request, last_online_request, policy
            if done.exists() or not (self.writer.datadir / "pg_wal" / seg).exists():
                return True
            now = time.monotonic()
            if (getattr(self.args, "materializer_max_lag_mb", 0) > 0 and
                    self.mat.expected_up and now >= next_probe):
                next_probe = now + 1
                timeout = self.probe_timeout()
                progress = self.mat.sql(
                    "SELECT replay, marker, replay > marker FROM ("
                    "SELECT COALESCE(pg_last_wal_replay_lsn(), '0/0'::pg_lsn) AS replay, "
                    "COALESCE(pagestore_ext.pagestore_materialized_wal_lsn(), '0/0'::pg_lsn) "
                    "AS marker) AS progress;",
                    timeout=timeout)
                replay, marker, replay_ahead = progress.split("|")
                request = (replay, marker)
                if (marker != "0/0" and replay_ahead == "t" and
                        request != last_online_request and now >= next_online_request and
                        self.writer.sql(
                            "SELECT EXISTS (SELECT FROM pg_stat_activity "
                            "WHERE backend_type = 'archiver' "
                            "AND wait_event = 'PageStoreArchiveMaterializer');",
                            timeout=timeout) == "t"):
                    next_online_request = now + 5
                    self.mat.sql("CHECKPOINT;", timeout=timeout)
                    last_online_request = request
                    updated_marker = self.mat.sql(
                        "SELECT pagestore_ext.pagestore_materialized_wal_lsn();",
                        timeout=timeout)
                    self.event("archive_online_restartpoint", replay=replay,
                               marker=marker, updated_marker=updated_marker,
                               segment=seg, seconds=round(time.monotonic() - now, 3))
                    if updated_marker not in ("", "0/0", marker):
                        policy = ArchiveRestartpointPolicy()
                    return False
                # Retain the bounded restart fallback for a persistent stall.
                if marker != "0/0" and policy.should_restart(now, replay, marker):
                    self.event("archive_restartpoint", replay=replay, marker=marker, segment=seg)
                    self.mat.stop("fast")
                    self.mat.start()
            return False

        try:
            self.wait_for(f"archive of {seg}", archived, self.args.sync_timeout)
        except Failure as failure:
            if failure.kind == "timeout":
                # Put the limiter state in the run log before teardown stops
                # the computes and makes their live wait events unavailable.
                try:
                    status = self.writer.sql(
                        "SELECT shipped_wal_lsn, materialized_wal_lsn, release_checkpoint_lsn, "
                        "(SELECT wait_event FROM pg_stat_activity WHERE backend_type = 'archiver') "
                        "FROM pagestore_ext.pagestore_materializer_status();", timeout=5)
                except (SqlError, subprocess.TimeoutExpired) as error:
                    status = str(error)[:180]
                self.event("archive_timeout_status", segment=seg, writer_status=status)
            raise
        return switch

    def sync_materializer(self) -> str:
        t0 = time.time()
        lsn = self.archive_current_wal()
        self.timing = {"archive_s": round(time.time() - t0, 1)}
        t0 = time.time()
        self.wait_for(f"materializer replay through {lsn}", lambda: self.mat.sql(
            f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn;", timeout=self.probe_timeout()) == "t", self.args.sync_timeout)
        self.timing["replay_s"] = round(time.time() - t0, 1)
        return lsn

    # ---- oracles ---------------------------------------------------------

    def tables(self, pg: Pg) -> list[str]:
        out = pg.sql("SELECT relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                     "WHERE n.nspname = 'public' AND c.relkind = 'r' ORDER BY 1;")
        return out.split("\n") if out else []

    def query_retry(self, pg: Pg, sql: str) -> str:
        for attempt in range(5):
            try:
                return pg.sql(sql, timeout=3600)
            except SqlError as e:
                if "conflict with recovery" in e.stderr and attempt < 4:
                    time.sleep(1)
                    continue
                raise Failure("query_failed", str(e))
        raise AssertionError

    def checksums(self, pg: Pg) -> dict[str, str]:
        # the index inventory: a lost or changed index definition hides from the row hashes
        result = {"(indexes)": self.query_retry(pg, """
SELECT count(*)::text || ':' || coalesce(md5(string_agg(
         pg_get_indexdef(i.indexrelid) || ' valid=' || i.indisvalid::text, E'\\n' ORDER BY c.relname)), '')
  FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_namespace n ON n.oid = c.relnamespace
 WHERE n.nspname = 'public';""")}
        for t in self.tables(pg):
            result[t] = self.query_retry(
                pg, f'SELECT count(*)::text || \':\' || coalesce(sum(hashtextextended(t::text, 0)::numeric), 0)::text '
                    f'FROM public."{t}" t;')
        return result

    def check_invariants(self, pg: Pg, amcheck: bool) -> None:
        total = self.query_retry(pg, "SELECT sum(bal) FROM acct;")
        if total != str(self.naccts * INITIAL_BALANCE):
            raise Failure("invariant", f"{pg.name}: sum(bal)={total}, expected {self.naccts * INITIAL_BALANCE}")
        # index path versus heap path for the same predicate
        k = self.rng.randint(1, self.naccts)
        a = self.query_retry(pg, f"SET enable_seqscan = off; SELECT count(*), coalesce(sum(id), 0) FROM ev WHERE k = {k};")
        b = self.query_retry(pg, f"SET enable_indexscan = off; SET enable_bitmapscan = off; "
                                 f"SELECT count(*), coalesce(sum(id), 0) FROM ev WHERE k = {k};")
        if a != b:
            raise Failure("index_heap_mismatch", f"{pg.name}: ev.k={k} index={a} heap={b}")
        if amcheck:
            bad = self.query_retry(pg, """
DO $$ DECLARE r record; BEGIN
  FOR r IN SELECT c.oid::regclass AS idx FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
           JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_am a ON a.oid = c.relam
           WHERE n.nspname = 'public' AND a.amname = 'btree' AND i.indisvalid LOOP
    PERFORM bt_index_check(r.idx, true);
  END LOOP; END $$;""")
            if bad:
                raise Failure("amcheck", f"{pg.name}: {bad[:400]}")

    def verify_materializer(self, why: str, *, amcheck: bool | None = None) -> dict[str, str]:
        """The writer keeps its heap local (route_all=off); the materializer
        serves the same relations from the store after replaying shipped WAL.
        With the writer quiescent they must agree."""
        self.resolve_prepared(self.writer)
        lsn = self.sync_materializer()
        if amcheck is None:
            amcheck = self.rng.random() < 0.34
        t0 = time.time()
        want, got = self.checksums(self.writer), self.checksums(self.mat)
        self.timing["checksum_s"] = round(time.time() - t0, 1)
        if want != got:
            diff = {t: (want.get(t), got.get(t)) for t in set(want) | set(got) if want.get(t) != got.get(t)}
            raise Failure("content_mismatch", f"materializer != writer at {lsn} ({why}): {diff}")
        self.check_invariants(self.writer, amcheck)
        self.check_invariants(self.mat, amcheck)
        self.stats["verifies"] += 1
        self.event("verified", why=why, lsn=lsn, tables=len(want), amcheck=amcheck, **self.timing)
        return want

    def resolve_prepared(self, pg: Pg) -> None:
        gids = pg.sql("SELECT gid FROM pg_prepared_xacts;")
        for gid in filter(None, gids.split("\n")):
            pg.sql(f"ROLLBACK PREPARED {quoted(gid)};")
        if gids:
            self.event("resolved_prepared", target=pg.name, n=len(gids.split("\n")))

    # ---- workload --------------------------------------------------------

    def pgbench(self, pg: Pg, seconds: int, clients: int) -> subprocess.Popen:
        argv = [str(self.bin / "pgbench"), "-n", "-h", "127.0.0.1", "-p", str(pg.port), "-U", "postgres",
                "-c", str(clients), "-j", str(min(clients, 4)), "-T", str(seconds),
                f"--random-seed={self.rng.randint(1, 2**31 - 1)}",
                "-D", f"naccts={self.naccts}", "-D", f"ndocs={self.ndocs}"]
        for name, (weight, _) in WORKLOAD.items():
            argv += ["-f", f"{self.root / 'workload' / (name + '.sql')}@{weight}"]
        argv.append("postgres")
        return subprocess.Popen(argv, env=self.env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

    def ddl_chaos(self, stop: threading.Event, tolerate: threading.Event,
                  rng: random.Random, deadline: float) -> None:
        n = ncol = 0
        while True:
            # Fault injection can wait for recovery/restartpoints much longer
            # than the burst. Do not keep generating DDL/WAL during that wait.
            remaining = deadline - time.monotonic()
            if remaining <= 0 or stop.wait(min(rng.uniform(0.3, 2.0), remaining)):
                return
            if time.monotonic() >= deadline:
                return
            try:
                scratch = [t for t in self.tables(self.writer) if t.startswith("scratch_")]
                ops = ["create", "vacuum", "checkpoint", "analyze"]
                if scratch:
                    ops += ["drop", "truncate", "vacuum_full", "add_column", "reindex", "cluster", "churn", "churn"]
                if len(scratch) >= 6:
                    ops.remove("create")
                op = rng.choice(ops)
                t = rng.choice(scratch) if scratch else None
                if op == "create":
                    n += 1
                    name = f"scratch_{self.round}_{n}"
                    rows = rng.choice([10, 1000, 50000])
                    sql = (f"CREATE TABLE {name} AS SELECT g AS id, md5(g::text) AS v FROM generate_series(1, {rows}) g; "
                           f"ALTER TABLE {name} ADD PRIMARY KEY (id); CREATE INDEX ON {name}(v);")
                elif op == "drop":
                    sql = f"DROP TABLE {t};"
                elif op == "truncate":
                    sql = f"TRUNCATE {t};"
                elif op == "vacuum_full":
                    sql = f"VACUUM FULL {t};"
                elif op == "add_column":
                    ncol += 1                  # unique per round and burst: a repeat would be a false finding
                    sql = f"ALTER TABLE {t} ADD COLUMN c{self.round}_{ncol} int DEFAULT {rng.randint(1, 9)};"
                elif op == "reindex":
                    sql = f"REINDEX TABLE {t};"
                elif op == "cluster":
                    sql = f"CLUSTER {t} USING {t}_pkey;"
                elif op == "churn":
                    base = rng.randint(10**6, 10**8)
                    sql = (f"INSERT INTO {t}(id, v) SELECT g, md5(g::text) FROM generate_series({base}, {base + 5000}) g "
                           f"ON CONFLICT DO NOTHING; DELETE FROM {t} WHERE id % {rng.randint(2, 7)} = 0;")
                elif op == "vacuum":
                    sql = rng.choice(["VACUUM acct;", "VACUUM ev;", "VACUUM doc;", "VACUUM (FREEZE) ev;", "VACUUM;"])
                elif op == "analyze":
                    sql = "ANALYZE;"
                else:
                    sql = "CHECKPOINT;"
                self.writer.sql(sql, timeout=900)
            except Exception as e:
                if not isinstance(e, (SqlError, subprocess.TimeoutExpired)):
                    self.async_failure = Failure("driver_exception", f"DDL worker: {e!r}")
                    return
                # a writer fault excuses only the crash's own errors, never a hang
                if not tolerate.is_set() or not isinstance(e, SqlError) or unexpected_errors(e.stderr):
                    self.async_failure = Failure("ddl_failed", str(e))
                    return
                time.sleep(1)

    def burst(self) -> None:
        """One seeded window of concurrent SQL, DDL and one injected event."""
        seconds = self.rng.randint(self.args.burst_min, self.args.burst_max)
        event = self.rng.choices(
            ["none", "mat_restart", "mat_immediate", "mat_kill9", "mat_checkpoint",
             "writer_immediate", "writer_backend_kill9"],
            [4, 2, 2, 1, 2, 1, 1])[0]
        self.event("burst", seconds=seconds, inject=event)
        stop, tolerate = threading.Event(), threading.Event()
        chaos = threading.Thread(target=self.ddl_chaos,
                                 args=(stop, tolerate, random.Random(self.rng.random()),
                                       time.monotonic() + seconds))
        bench = self.pgbench(self.writer, seconds, self.args.clients)
        chaos.start()
        try:
            time.sleep(seconds * self.rng.uniform(0.2, 0.8))
            self.check_health()
            if event == "mat_restart":
                self.mat.stop("fast"); self.mat.start()
            elif event == "mat_immediate":
                self.mat.stop("immediate"); self.mat.start()
            elif event == "mat_kill9":
                self.mat.crash()
                self.mat.start()
            elif event == "mat_checkpoint":
                self.force_restartpoint()
            elif event == "writer_immediate":
                tolerate.set()
                self.writer.stop("immediate"); self.writer.start()
            elif event == "writer_backend_kill9":
                tolerate.set()
                killed = False
                for _ in range(5):
                    pid = self.writer.sql("SELECT pid FROM pg_stat_activity WHERE backend_type = 'client backend' "
                                          "AND application_name = 'pgbench' ORDER BY random() LIMIT 1;", check=False)
                    try:
                        if pid:
                            self.killed_pids.add(int(pid))
                            os.kill(int(pid), signal.SIGKILL)
                            killed = True
                            break
                    except ProcessLookupError:
                        # that client just finished: no kill, so no log line to excuse; pick another
                        self.killed_pids.discard(int(pid))
                    time.sleep(0.2)
                if not killed:
                    # nothing was injected, so nothing is excused either
                    tolerate.clear()
                    self.event("inject_skipped", inject=event, reason="no pgbench backend left to kill")
            out, _ = bench.communicate(timeout=seconds + 900)
        finally:
            stop.set()
            chaos.join()
            if bench.poll() is None:
                bench.kill()
        if self.async_failure:
            raise self.async_failure
        if bench.returncode != 0:
            (self.root / f"pgbench-writer-r{self.round}.log").write_text(out or "")
        if bench.returncode != 0 and not tolerate.is_set():
            raise Failure("workload_failed", f"pgbench rc={bench.returncode}: {out[:1500]}")
        if bench.returncode != 0 and (bench.returncode != 2 or unexpected_errors(out or "")
                                      or not FAULT_ERROR.search(out or "")):
            # pgbench exits 2 for errors during the run; anything else, or no crash error, is unexplained
            raise Failure("workload_failed", f"pgbench rc={bench.returncode} during a writer fault, without "
                                             f"only the crash's errors: {unexpected_errors(out or '')[:5]} "
                                             f"{(out or '')[-500:]}")
        if tolerate.is_set():
            # crash recovery may still be running after a backend SIGKILL
            self.wait_for("writer accepts connections after the injected crash",
                          lambda: self.writer.sql("SELECT 1;", timeout=self.probe_timeout()) == "1", 600)
        m = re.search(r"number of transactions actually processed: (\d+)", out or "")
        self.event("burst_done", tx=int(m.group(1)) if m else None, rc=bench.returncode)

    def force_restartpoint(self) -> None:
        """CHECKPOINT on a standby is a no-op unless a checkpoint record newer
        than the last restartpoint has been replayed, so give it one and
        require the command itself to advance the restartpoint.  The
        materializer's own timed restartpoint may consume that checkpoint
        first; then try again with a newer one."""
        q = "SELECT checkpoint_lsn FROM pg_control_checkpoint();"
        for attempt in range(3):
            self.writer.sql("CHECKPOINT;", timeout=900)
            target = self.writer.sql(q)
            lsn = self.archive_current_wal()
            self.wait_for(f"materializer replay through {lsn}", lambda: self.mat.sql(
                f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn;", timeout=self.probe_timeout()) == "t", self.args.sync_timeout)
            before = self.query_retry(self.mat, q)
            if self.query_retry(self.mat, f"SELECT '{before}'::pg_lsn >= '{target}'::pg_lsn;") == "t":
                continue                           # already a restartpoint at the new checkpoint
            self.mat.sql("CHECKPOINT;", timeout=900)
            after = self.query_retry(self.mat, q)
            if self.query_retry(self.mat, f"SELECT '{after}'::pg_lsn >= '{target}'::pg_lsn;") != "t":
                raise Failure("restartpoint", f"materializer CHECKPOINT left the restartpoint at {after} after "
                                              f"replaying the writer checkpoint at {target}")
            self.event("restartpoint", before=before, after=after, attempt=attempt + 1)
            return
        self.event("restartpoint_preempted", attempts=3)

    # ---- store restart ---------------------------------------------------

    def restart_store(self, crash: bool) -> None:
        """The MVP contract: every attached client stops before the daemon does."""
        self.event("store_restart", crash=crash)
        # branches are idle between rounds; their writes must survive the store reopening
        before = {tl: self.verify_branch_idle(tl, b) for tl, b, _ in self.branches}
        for _, b, _ in self.branches:
            b.stop("fast")
        self.mat.stop("fast")
        self.writer.stop("fast")
        self.stop_daemon(signal.SIGKILL if crash else signal.SIGTERM)
        self.start_daemon()
        self.writer.start()
        self.mat.start()
        for _, b, _ in self.branches:
            b.start()
        for tl, b, _ in self.branches:
            after = self.checksums(b)
            if after != before[tl]:
                diff = {t: (before[tl].get(t), after.get(t)) for t in set(before[tl]) | set(after)
                        if before[tl].get(t) != after.get(t)}
                raise Failure("branch_store_restart_mismatch",
                              f"timeline {tl} changed across a {'crash' if crash else 'clean'} store restart: {diff}")
            self.check_invariants(b, amcheck=False)
            self.branch_sums[tl] = after

    # ---- branches --------------------------------------------------------

    def retire_branch(self) -> None:
        old_tl, old, old_scratch = self.branches[0]
        old.stop("fast")                           # still tracked if this fails
        old.scan_log()                             # its shutdown is the last thing it logs
        self.branches.pop(0)
        self.branch_sums.pop(old_tl, None)
        shutil.rmtree(old.datadir)
        shutil.rmtree(old_scratch)
        shutil.rmtree(self.root / f"prepared-{old_tl}")    # a full SLRU snapshot per branch
        shutil.rmtree(self.root / f"psock-{old_tl}", ignore_errors=True)
        self.delete_timeline(old_tl)

    def create_branch(self, fork_state: dict[str, str]) -> None:
        # stay within --max-branches computes, the new one included
        while self.branches and len(self.branches) >= self.args.max_branches:
            self.retire_branch()
        tl = self.next_timeline
        self.next_timeline += 1
        prepared = self.root / f"prepared-{tl}"
        prepared.mkdir()
        psock = self.root / f"psock-{tl}"
        config = self.root / f"branch-{tl}.json"
        config.write_text(json.dumps({
            "schema": 2, "pg_ctl": str(self.bin / "pg_ctl"), "psql": str(self.bin / "psql"),
            "writer_data_dir": str(self.writer.datadir), "writer_host": "127.0.0.1",
            "writer_port": self.writer.port, "writer_log_file": str(self.writer.log),
            "private_socket_dir": str(psock), "private_port": free_port(),
            "materializer_data_dir": str(self.mat.datadir), "materializer_host": "127.0.0.1",
            "materializer_port": self.mat.port,
            "retention_authority_dir": str(self.root / "controller-authority"),
            "retention_owner_id": 1, "prepared_dir": str(prepared), "new_timeline": tl,
            "parent_timeline": 0, "database": "postgres", "user": "postgres",
            "poll_interval_ms": 50, "progress_timeout_ms": int(self.args.sync_timeout * 1000),
            "command_timeout_seconds": 600}, indent=1))
        receipt = None
        for attempt in range(4):
            # The controller publishes its own base checkpoint (finding E-1).
            # The fork capture can still lose the same race against the
            # materializer's own restartpoint; count how often it does.
            self.writer.expected_up = False      # the controller owns the writer for the window
            try:
                receipt = json.loads(self.run_tool(
                    [str(self.branch_prepare), "--config", str(config), "--verify-seed-against-materializer"],
                    f"branch controller for timeline {tl}", timeout=3600))
                break
            except Failure as f:
                if "did not durably cover the paused WAL replay position" not in f.detail or attempt == 3:
                    raise
                self.event("branch_prepare_retry", timeline=tl, attempt=attempt + 1)
            finally:
                self.writer.refresh_postmaster()
                self.writer.expected_up = True
        if receipt.get("state") != "complete":
            raise Failure("branch_prepare", f"receipt state {receipt.get('state')}")
        redo, ckpt, fork = receipt["checkpoint_redo_lsn"], receipt["checkpoint_end_lsn"], receipt["fork_lsn"]
        if self.checksums(self.writer) != fork_state:
            raise Failure("branch_window", "the writer's contents changed across the quiescent branch window")

        b = Pg(self, f"branch{tl}", self.root / f"branch-{tl}")
        scratch = self.root / f"branch-{tl}-walredo"
        self.run_tool([str(self.bin / "initdb"), "-D", str(b.datadir), "-U", "postgres", "-A", "trust"], "branch initdb")
        self.run_tool([str(self.control_restore), "--shm", self.shm, "--timeline", str(tl), "--incarnation", "1",
                       "--lsn", redo, "--archive-bootstrap", str(b.datadir)], "branch control restore")
        segsize = self.wal_segment_size(b.datadir)
        for seg in (b.datadir / "pg_wal").glob("0000000*"):
            if seg.is_file():
                seg.unlink()
        self.run_tool([str(self.bin / "initdb"), "-D", str(scratch), "-U", "postgres", "-A", "trust"], "walredo initdb")
        with open(b.datadir / "postgresql.conf", "a") as f:
            f.write(f"""
shared_preload_libraries = 'pagestore'
pagestore.backend = 'localsvc'
pagestore.endpoint = {quoted(self.shm)}
pagestore.route_all = on
pagestore.timeline = {tl}
pagestore.walredo_datadir = {quoted(scratch)}
io_method = sync
archive_mode = off
listen_addresses = '127.0.0.1'
port = {b.port}
track_commit_timestamp = on
max_prepared_transactions = 64
max_connections = 100
shared_buffers = 32MB
checkpoint_timeout = 30s
autovacuum_naptime = 5s
log_line_prefix = '%m [%p] '
restore_command = {quoted(self.restore_command(tl, segsize))}
recovery_target_lsn = '{ckpt}'
recovery_target_inclusive = on
recovery_target_action = 'promote'
""")
        (b.datadir / "recovery.signal").touch()
        self.writer.sql(f"SELECT pagestore_ext.pagestore_install_prepared_branch_bootstrap("
                        f"{quoted(prepared)}, {quoted(b.datadir)}, {tl}, 0, '{redo}', '{ckpt}', '{fork}');")
        # tracked before it starts, so teardown stops it if validation fails
        self.branches.append((tl, b, scratch))
        b.start()
        self.wait_for(f"branch {tl} promotion", lambda: b.sql("SELECT pg_is_in_recovery();", timeout=self.probe_timeout()) == "f", 600)
        got = self.checksums(b)
        if got != fork_state:
            diff = {t: (fork_state.get(t), got.get(t)) for t in set(fork_state) | set(got)
                    if fork_state.get(t) != got.get(t)}
            raise Failure("branch_mismatch", f"timeline {tl} at fork {fork} != writer's fork state: {diff}")
        self.check_invariants(b, amcheck=True)
        self.stats["branches"] += 1
        self.event("branch_created", timeline=tl, fork=fork, redo=redo)
        self.exercise_branch(tl, b)
        if self.checksums(self.writer) != fork_state:
            raise Failure("isolation", f"parent contents changed while only branch {tl} was written")

    def store_kb(self) -> int:
        return directory_kb(self.store)

    def delete_timeline(self, tl: int) -> None:
        """Delete a retired branch through the operator entry point (extension
        1.3) and require the store to finish the deletion."""
        if self.writer.sql("SELECT to_regprocedure('pagestore_ext.pagestore_delete_branch(integer,bigint)') "
                           "IS NOT NULL;") != "t":
            self.event("branch_retired", timeline=tl, deleted=False)
            return
        before = self.store_kb()
        started = time.time()
        state = self.writer.sql(f"SELECT pagestore_ext.pagestore_delete_branch({tl}, 1);")
        if state not in ("deleting", "deleted"):
            raise Failure("delete_branch", f"timeline {tl}: unexpected result {state!r}")
        self.wait_for(f"timeline {tl} deletion", lambda: self.writer.sql(
            f"SELECT state FROM pagestore_ext.pagestore_timeline_state({tl});", timeout=self.probe_timeout()) == "deleted",
            self.args.sync_timeout)
        self.event("branch_deleted", timeline=tl, seconds=round(time.time() - started, 1),
                   store_kb_before=before, store_kb_after=self.store_kb())

    def branch_reclaim_cycles(self) -> None:
        """Fixed-parent churn: one warmup, then bounded residual allocation."""
        cycles = self.args.branch_reclaim_cycles
        if cycles == 0:
            return
        if self.writer.sql("SELECT to_regprocedure('pagestore_ext.pagestore_delete_branch(integer,bigint)') "
                           "IS NOT NULL;") != "t":
            raise Failure("branch_reclaim", "branch cycles require the timeline deletion API")
        parent = self.checksums(self.writer)
        baseline = None
        owner_baseline = None
        owner_fields = ("owner_count", "page_history_owners", "wal_owners", "wal_index_owners")
        for cycle in range(1, cycles + 1):
            self.check_health()
            self.event("branch_reclaim_begin", cycle=cycle, store_kb=self.store_kb())
            self.create_branch(parent)
            timeline = self.branches[0][0]
            pre_retire = self.store_kb()
            self.retire_branch()
            # Advance root operational fences after releasing the child cap.
            self.writer.sql("CHECKPOINT;")
            self.sync_materializer()
            self.mat.sql("CHECKPOINT;")
            settled = {}

            def reclaimed() -> bool:
                owners = json.loads(self.inspect("owners"))
                size = self.store_kb()
                settled.update(store_kb=size, owners=owners)
                if owners.get("retention_poisoned") is not False:
                    raise Failure("branch_reclaim", "retention registry is poisoned")
                if baseline is None:
                    return True
                return (size <= baseline + self.args.branch_reclaim_slack_mb * 1024 and
                        all(owners[field] <= owner_baseline[field] for field in owner_fields))

            self.wait_for(f"branch {timeline} reclaimed within warmup space/owner bounds",
                          reclaimed, self.args.sync_timeout)
            if baseline is None:
                baseline = settled["store_kb"]
                owner_baseline = settled["owners"]
            self.event("branch_reclaim_complete", cycle=cycle, timeline=timeline,
                       warmup=cycle == 1, pre_retire_store_kb=pre_retire,
                       baseline_store_kb=baseline, slack_mb=self.args.branch_reclaim_slack_mb,
                       **settled)
            if self.checksums(self.writer) != parent:
                raise Failure("branch_reclaim", "parent contents changed during branch churn")
            for path in (f"branch-{timeline}", f"branch-{timeline}-walredo", f"prepared-{timeline}"):
                if (self.root / path).exists():
                    raise Failure("branch_reclaim", f"retired branch left {path}")

    def verify_branch_idle(self, tl: int, b: Pg) -> dict[str, str]:
        """An idle branch must still hold what it was last verified to hold:
        compaction or reclamation in between must not change it."""
        cur = self.checksums(b)
        saved = self.branch_sums.get(tl)
        if saved is not None and cur != saved:
            diff = {t: (saved.get(t), cur.get(t)) for t in set(saved) | set(cur) if saved.get(t) != cur.get(t)}
            raise Failure("branch_idle_mismatch", f"timeline {tl} changed while idle: {diff}")
        return cur

    def exercise_branch(self, tl: int, b: Pg) -> None:
        """Diverge the branch, then prove its own writes survive a restart with
        an empty buffer cache (every page comes back from the store)."""
        self.verify_branch_idle(tl, b)
        bench = self.pgbench(b, self.rng.randint(5, 15), max(2, self.args.clients // 2))
        try:
            out, _ = bench.communicate(timeout=900)
        except subprocess.TimeoutExpired:
            bench.kill()
            bench.wait()
            raise Failure("timeout", f"branch {tl} pgbench still running after 900 s")
        if bench.returncode != 0:
            (self.root / f"pgbench-branch-{tl}-r{self.round}.log").write_text(out or "")
            raise Failure("workload_failed", f"branch {tl} pgbench rc={bench.returncode}: {out[:1500]}")
        self.resolve_prepared(b)
        b.sql("CHECKPOINT;")
        before = self.checksums(b)
        mode = self.rng.choice(["fast", "immediate"])
        b.stop(mode)
        b.start()
        after = self.checksums(b)
        if before != after:
            diff = {t: (before.get(t), after.get(t)) for t in set(before) | set(after) if before.get(t) != after.get(t)}
            raise Failure("branch_restart_mismatch", f"timeline {tl} changed across a {mode} restart: {diff}")
        self.check_invariants(b, amcheck=self.rng.random() < 0.5)
        self.branch_sums[tl] = after
        self.event("branch_exercised", timeline=tl, restart=mode)

    # ---- sampling and diagnostics ---------------------------------------

    def sampler(self) -> None:
        try:
            self.sample_loop()
        except Exception as e:                   # sampling stopped: size bounds are no longer enforced
            self.async_failure = self.async_failure or Failure("driver_exception", f"sampler: {e!r}")

    def sample_loop(self) -> None:
        with (self.root / "metrics.jsonl").open("a", buffering=1) as out:
            self.sample_records(out)

    def sample_records(self, out) -> None:
        unmeasured = 0
        resource_unmeasured = 0
        while not self.stop_sampler.wait(self.args.sample_interval):
            rec: dict[str, Any] = {"t": round(time.time(), 1), "round": self.round, "procs": {}}
            try:
                rec["space"] = space_snapshot(self.root, self.store, self.args)
                unmeasured = 0
            except Failure as error:
                self.async_failure = self.async_failure or error
                rec["space_failure"] = {"kind": error.kind, "detail": error.detail}
            except (OSError, subprocess.TimeoutExpired, ValueError) as error:
                unmeasured += 1
                rec["space_error"] = str(error)
                if unmeasured >= 3:
                    self.async_failure = self.async_failure or Failure(
                        "space_unmeasurable", f"space unmeasurable {unmeasured} times: {error!r}")
            if self.async_failure:
                out.write(json.dumps(rec) + "\n")
                return
            # This breakdown is diagnostic only: budget enforcement above
            # remains active even if a concurrent layer removal prevents it.
            if "space" in rec and self.store.exists():
                try:
                    rec["store_kb"] = store_category_kb(self.store)
                except (OSError, subprocess.TimeoutExpired, ValueError) as error:
                    rec["store_kb_error"] = str(error)
            # The whole-run budget also covers local WAL. Expose it separately
            # to show when archive limiting moves backlog out of the page store.
            rec["compute_wal_kb"] = {}
            for pg in self.computes():
                wal = pg.datadir / "pg_wal"
                if wal.exists():
                    try:
                        rec["compute_wal_kb"][pg.name] = directory_kb(wal)
                    except (OSError, ValueError, subprocess.TimeoutExpired) as error:
                        rec.setdefault("compute_wal_errors", {})[pg.name] = str(error)
            roots = {}
            daemon = self.daemon
            if self.daemon_expected_up and daemon is not None:
                roots["daemon"] = (daemon.pid, lambda daemon=daemon: daemon.poll() is None)
            for pg in self.computes():
                handle = pg.postmaster
                if pg.expected_up and handle is not None:
                    roots[pg.name] = (handle.pid, lambda pg=pg, handle=handle:
                                      compute_resources_alive(pg, handle))
            resource_start = time.monotonic()
            resources = pagestore_resources.snapshot(roots)
            rec["resource_sample_ms"] = round((time.monotonic() - resource_start) * 1000, 2)
            rec.update(resources)
            totals = resources["resource_totals"]
            peaks = self.stats.setdefault("resource_peaks", dict(rss_kb=0, fds=0, processes=0))
            for field in peaks:
                peaks[field] = max(peaks[field], totals[field])
            if self.args.max_rss_mb and totals["rss_kb"] > self.args.max_rss_mb * 1024:
                self.async_failure = self.async_failure or Failure(
                    "resource_rss", f"owned process RSS sum {totals['rss_kb']} KiB "
                    f"> --max-rss-mb={self.args.max_rss_mb}")
            if self.args.max_fds and totals["fds"] > self.args.max_fds:
                self.async_failure = self.async_failure or Failure(
                    "resource_fds", f"owned descriptor sum {totals['fds']} > --max-fds={self.args.max_fds}")
            resource_unmeasured = resource_unmeasured + 1 if resources["resource_errors"] else 0
            if resource_unmeasured >= 3 and (self.args.max_rss_mb or self.args.max_fds):
                self.async_failure = self.async_failure or Failure(
                    "resource_unmeasurable", f"resource sampling failed {resource_unmeasured} times: "
                    f"{resources['resource_errors']}")
            if self.async_failure:
                out.write(json.dumps(rec) + "\n")
                return
            if self.daemon_expected_up:
                for operation in ("backpressure", "gc", "pruning", "owners", "compaction"):
                    try:
                        probe = subprocess.run(
                            [str(self.inspect_bin), "--shm", self.shm, operation],
                            capture_output=True, text=True, timeout=10)
                        if probe.returncode == 0:
                            rec[operation] = json.loads(probe.stdout)
                            if operation == "compaction":
                                rec["compaction_sample_monotonic_ns"] = time.monotonic_ns()
                    except (OSError, subprocess.TimeoutExpired, ValueError):
                        # A coordinated restart may invalidate READY during a sample.
                        pass
            out.write(json.dumps(rec) + "\n")

    def dump_diagnostics(self) -> None:
        """At a finding: snapshot the live sessions, stop every compute so the
        preserved root stops changing, then read the store's state."""
        d = self.root / "diagnostics"
        d.mkdir(exist_ok=True)
        stamp = time.strftime("%H%M%S")
        for pg in self.computes():
            try:
                text = pg.sql("SELECT pid, backend_type, state, wait_event_type, wait_event, left(query, 200) "
                              "FROM pg_stat_activity;", timeout=20)
            except SqlError as e:
                text = f"[psql failed] {e}"             # why it could not be read is evidence too
            except subprocess.TimeoutExpired:
                text = "[psql timed out after 20 s]"
            try:
                (d / f"{stamp}-{pg.name}-activity.txt").write_text(text)
            except OSError:
                pass
        # Capture the archive limiter's durable inputs before stopping any
        # process. The replay pointer is not durable, so record it separately
        # from the store-observed marker and release checkpoint.
        for pg, name, query in (
            (self.writer, "writer-wal-status",
             "SELECT pg_current_wal_lsn(), checkpoint_lsn, shipped_wal_lsn, "
             "materialized_wal_lsn, lag_bytes, release_checkpoint_lsn "
             "FROM pg_control_checkpoint(), pagestore_ext.pagestore_materializer_status();"),
            (self.mat, "materializer-wal-status",
             "SELECT pg_last_wal_replay_lsn(), checkpoint_lsn, "
             "pagestore_ext.pagestore_materialized_wal_lsn() FROM pg_control_checkpoint();"),
        ):
            try:
                text = pg.sql(query, timeout=20)
            except (SqlError, subprocess.TimeoutExpired) as e:
                text = f"[status unavailable] {e}"
            try:
                (d / f"{stamp}-{name}.txt").write_text(text)
            except OSError:
                pass
        for pg in self.computes():
            pg.halt()
        timelines = [("timeline", str(tl)) for tl in [0] + [b[0] for b in self.branches]]
        for what in [("health",), ("backpressure",), ("gc",), ("owners",),
                     ("manifest",), ("compaction",)] + timelines:
            try:
                (d / f"{stamp}-inspect-{'-'.join(what)}.txt").write_text(self.inspect(*what))
            except (OSError, subprocess.TimeoutExpired):
                pass

    def stop_sampling(self) -> None:
        self.stop_sampler.set()
        if self.sampler_thread:
            self.sampler_thread.join(timeout=300)

    def teardown(self, preserve_state: bool, interrupted: bool = False) -> None:
        self.stop_sampling()
        cleanup_errors: list[str] = []
        pending: list[Pg] = []
        for pg in self.computes():
            try:
                pg.halt()
            except Exception as error:
                cleanup_errors.append(f"{pg.name}: {error}")
                pending.append(pg)
        still_live: list[str] = []
        for pg in pending:
            try:
                pg.halt()                       # one bounded retry using retained handles
            except Exception as error:
                still_live.append(f"{pg.name}: {error}")
        if still_live:
            self.events.close()
            raise Failure("cleanup_failed", "; ".join(still_live) +
                          "; daemon and shared memory preserved for incomplete compute cleanup")
        if self.daemon and self.daemon.poll() is None:
            # after a finding, SIGKILL keeps the store exactly as it failed
            self.daemon.send_signal(signal.SIGKILL if preserve_state or interrupted or cleanup_errors else signal.SIGTERM)
            try:
                self.daemon.wait(timeout=600)
            except subprocess.TimeoutExpired:
                self.daemon.kill()
        try:
            unlink_shm(self.shm)
        except OSError:
            pass
        self.events.close()
        if cleanup_errors:
            raise Failure("cleanup_failed", "; ".join(cleanup_errors))

    # ---- main loop -------------------------------------------------------

    def execute(self) -> None:
        self.event("space_budget", max_run_gb=self.args.max_run_gb,
                   max_store_gb=self.args.max_store_gb, min_free_gb=self.args.min_free_gb,
                   **space_snapshot(self.root, self.store, self.args))
        self.event("resource_budget", max_rss_mb=self.args.max_rss_mb, max_fds=self.args.max_fds)
        self.sampler_thread = threading.Thread(target=self.sampler, daemon=True)
        self.sampler_thread.start()
        self.provision()
        self.check_health()
        self.verify_materializer("initial load")
        self.configure_archive_lag_limits()
        self.branch_reclaim_cycles()
        # the duration counts rounds, not provisioning, and a run has at least one
        deadline = time.time() + self.args.duration
        while self.round == 0 or time.time() < deadline:
            self.round += 1
            self.burst()
            if self.rng.random() < 0.3:
                # empty the materializer's buffer cache so the comparison is store-backed
                self.mat.stop("fast"); self.mat.start()
            state = self.verify_materializer("after burst")
            roll = self.rng.random()
            if roll < self.args.branch_probability and self.args.max_branches > 0:
                self.create_branch(state)
            elif roll < self.args.branch_probability + 0.15:
                self.restart_store(crash=self.rng.random() < 0.5)
                self.verify_materializer("after store restart")
            for tl, b, _ in list(self.branches):
                if self.rng.random() < 0.3:
                    self.exercise_branch(tl, b)
            self.check_health()
            self.stats["rounds"] = self.round
        # a final coordinated restart proves the store reopens after the whole history
        self.restart_store(crash=False)
        self.verify_materializer("final, after clean store restart")
        # and it shuts down cleanly, clients first
        for pg in reversed(self.computes()):
            pg.stop("fast")
        for pg in self.computes():
            pg.scan_log()                          # shutdown checkpoints log too
        self.stop_daemon(signal.SIGTERM)
        self.event("clean_shutdown")


@contextlib.contextmanager
def deferred_signals():
    """Record SIGINT/SIGTERM instead of raising them inside the block."""
    signalled: list[int] = []
    saved = {sig: signal.signal(sig, lambda signum, _f: signalled.append(signum))
             for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        yield signalled
    finally:
        for sig, handler in saved.items():
            signal.signal(sig, handler)


def one_run(args: argparse.Namespace, seed: int, root: Path) -> bool:
    if root.exists():
        # a preserved failure of the same seed: keep it, replay beside it
        old = root.with_name(f"{root.name}.{time.strftime('%Y%m%d-%H%M%S', time.localtime(root.stat().st_mtime))}")
        root.rename(old)
        print(f"moved the existing {root.name} to {old.name}", flush=True)
    root.mkdir(parents=True)
    run = Run(args, seed, root)
    started = time.time()
    failure: Failure | None = None
    interrupted = False
    try:
        try:
            run.execute()
        except Failure as f:
            failure = f
        except Exception as e:                  # a driver bug is still worth a preserved root
            failure = Failure("driver_exception", repr(e))
            import traceback
            traceback.print_exc()
        # a sample still in flight may yet report a breach
        run.stop_sampling()
        if failure is None and run.async_failure:
            failure = run.async_failure
        if failure:
            try:
                run.dump_diagnostics()
            except Exception:
                pass
            try:
                run.event("FAILURE", failure=failure.kind, detail=failure.detail)
            except OSError:
                pass                            # FAILURE.json below still records it
    except KeyboardInterrupt:
        interrupted = True
    finally:
        # whatever happened above -- a signal, a full disk -- never leave processes behind
        if failure is None and run.async_failure:
            failure = run.async_failure         # a finding the main thread had not picked up yet
        # a signal during cleanup is remembered, not raised half-way through it
        with deferred_signals() as signalled:
            try:
                run.teardown(preserve_state=failure is not None, interrupted=interrupted or bool(signalled))
            except Failure as cleanup_failure:
                if failure is None:
                    failure = cleanup_failure
                else:
                    failure.detail += f"; {cleanup_failure}"
            interrupted = interrupted or bool(signalled)
            if interrupted and failure is None:
                shutil.rmtree(root, ignore_errors=True)
    if interrupted and failure is None:
        raise KeyboardInterrupt
    summary = {"seed": seed, "pass": failure is None, "seconds": round(time.time() - started),
               "stats": run.stats, "root": str(root),
               "git": subprocess.run(["git", "-C", str(Path(__file__).parent), "rev-parse", "HEAD"],
                                     capture_output=True, text=True).stdout.strip()}
    if failure:
        summary.update(kind=failure.kind, detail=failure.detail, round=run.round)
    (root / ("FAILURE.json" if failure else "PASS.json")).write_text(json.dumps(summary, indent=1) + "\n")
    with open(args.root / "history.jsonl", "a") as h:
        h.write(json.dumps(summary) + "\n")
    print(json.dumps(summary), flush=True)
    if interrupted:
        raise KeyboardInterrupt                 # the finding is on disk; now stop
    return failure is None


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--build", required=True, help="meson build directory with a tmp_install")
    p.add_argument("--root", required=True, type=Path,
                   help="working directory; put it on a real filesystem, not tmpfs, so fsync is real")
    p.add_argument("--seed", type=int, default=int(time.time()))
    p.add_argument("--duration", type=int, default=3600, help="seconds per run (one topology lifetime)")
    p.add_argument("--forever", action="store_true", help="run seed, seed+1, ... until --max-failures")
    p.add_argument("--max-failures", type=int, default=5, help="preserved failure roots before stopping")
    p.add_argument("--min-free-gb", type=float, default=50, help="minimum filesystem free GiB before and during every run")
    p.add_argument("--scale", type=int, default=5)
    p.add_argument("--clients", type=int, default=4)
    p.add_argument("--burst-min", type=int, default=5)
    p.add_argument("--burst-max", type=int, default=30)
    p.add_argument("--branch-probability", type=float, default=0.25)
    p.add_argument("--max-branches", type=int, default=2)
    p.add_argument("--sync-timeout", type=float, default=1800)
    p.add_argument("--daemon-start-timeout", type=float, default=DEFAULT_DAEMON_START_TIMEOUT,
                   help="seconds to wait for PageStore startup and recovery")
    p.add_argument("--sample-interval", type=float, default=15)
    p.add_argument("--max-rss-mb", type=int, default=0,
                   help="stop above summed RSS MiB across daemon/compute process trees; zero disables")
    p.add_argument("--max-fds", type=int, default=0,
                   help="stop above summed descriptors across daemon/compute process trees; zero disables")
    p.add_argument("--max-run-gb", type=float, default=100,
                   help="allocated GiB limit for the whole run directory, including computes and WAL")
    p.add_argument("--max-store-gb", type=float, default=100)
    p.add_argument("--branch-reclaim-cycles", type=int, default=0,
                   help="fixed-parent branch create/write/delete cycles before random rounds; "
                        "one warmup plus at least one measured cycle")
    p.add_argument("--branch-reclaim-slack-mb", type=int, default=64,
                   help="allowed store allocation above the first deleted branch's warmup baseline")
    p.add_argument("--materializer-max-lag-mb", type=int, default=0,
                   help="writer archive materialization lag limit, enabled after bootstrap; zero disables")
    p.add_argument("--wal-index-max-lag-mb", type=int, default=0,
                   help="writer archive index lag limit plus maximum-record headroom; zero disables")
    p.add_argument("--daemon-arg", action="append", default=[],
                   help="extra pagestore_daemon argument; repeat for each word (experiments)")
    args = p.parse_args()
    for name in ("max_run_gb", "max_store_gb", "min_free_gb", "sample_interval",
                 "daemon_start_timeout"):
        value = getattr(args, name)
        if not math.isfinite(value) or value <= 0:
            p.error(f"--{name.replace('_', '-')} must be finite and greater than zero")

    if args.max_rss_mb < 0 or args.max_fds < 0:
        p.error("--max-rss-mb and --max-fds must be nonnegative")
    if args.branch_reclaim_cycles < 0 or args.branch_reclaim_cycles == 1:
        p.error("--branch-reclaim-cycles must be zero or at least two")
    if args.branch_reclaim_cycles and args.max_branches < 1:
        p.error("--branch-reclaim-cycles requires --max-branches >= 1")
    if args.branch_reclaim_slack_mb < 0:
        p.error("--branch-reclaim-slack-mb must be nonnegative")
    for name in ("materializer_max_lag_mb", "wal_index_max_lag_mb"):
        if not 0 <= getattr(args, name) <= 2147483647:
            p.error(f"--{name.replace('_', '-')} must be between 0 and 2147483647")

    # A driver started with "&" from a non-interactive shell inherits SIGINT
    # ignored, and SIGTERM would skip the teardown and orphan every compute.
    def interrupt(signum: int, _frame: Any) -> None:
        raise KeyboardInterrupt

    signal.signal(signal.SIGINT, interrupt)
    signal.signal(signal.SIGTERM, interrupt)
    args.root = args.root.resolve()
    args.root.mkdir(parents=True, exist_ok=True)

    # preserved failure roots (including renamed reruns) count toward --max-failures
    seed = args.seed
    failures = sum(1 for d in args.root.glob("run-*") if (d / "FAILURE.json").exists())
    if args.forever and failures >= args.max_failures:
        print(f"stopping: {failures} preserved failure roots under {args.root} already", flush=True)
        return 1
    while True:
        if shutil.disk_usage(args.root).free / 2**30 < args.min_free_gb:
            print("stopping: free space below --min-free-gb", flush=True)
            return 1
        root = args.root / f"run-{seed}"
        ok = one_run(args, seed, root)
        if ok:
            # keep the evidence, drop the bulk
            keep = args.root / "passed" / str(seed)
            keep.mkdir(parents=True, exist_ok=True)
            for name in ("PASS.json", "events.jsonl", "metrics.jsonl"):
                if (root / name).exists():
                    shutil.copy(root / name, keep / name)
            preserve_success_logs(root, keep)
            shutil.rmtree(root, ignore_errors=True)
        else:
            failures += 1
        if not args.forever:
            return 0 if ok else 1
        if failures >= args.max_failures:
            print(f"stopping: {failures} preserved failure roots under {args.root}", flush=True)
            return 1
        seed += 1


if __name__ == "__main__":
    sys.exit(main())
