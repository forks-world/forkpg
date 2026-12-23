#!/usr/bin/env python3
"""Prepare a pagestore branch with a restricted writer or an online WAL-only source."""

from __future__ import annotations

import argparse
import ipaddress
import json
import math
import os
import re
import signal
import stat
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pagestore_artifact_schema as artifact_schema
from pagestore_artifact_schema import ArtifactError
from pagestore_materializer_lock import OwnerLock, OwnershipError, branch_window
from pagestore_branch_fault import BranchFaultProbe


EX_TEMPFAIL = 75
EX_CONFIG = 78
# pagestore_capture_slru_snapshot()'s report that its restartpoint was a no-op
STALE_RESTARTPOINT = "restartpoint did not durably cover the paused WAL replay position"
BASE_CAPTURE_ATTEMPTS = 5
# the persisted layouts -- schema numbers, checksums, key sets -- are
# pagestore_artifact_schema's, shared with the persisted-format fixture
CONFIG_SCHEMA = artifact_schema.ARTIFACTS["branch_config"].schema
RECEIPT_SCHEMA = artifact_schema.ARTIFACTS["branch_journal"].schema
LEGACY_RECEIPT_SCHEMA = 1
JOURNAL_OPERATION = "pagestore_branch_prepare"
ONLINE_OPERATION = "pagestore_branch_prepare_online"
JOURNAL_STATES = {
    "started", "preflight_complete", "base_captured", "writer_stopped",
    "writer_restricted", "window_opened", "checkpoint_selected", "checkpoint_archived",
    "fork_captured", "branch_prepared", "prepared", "materializer_resumed",
    "writer_restored", "complete", "cloning_base", "staging_wal", "r2_cleanup", "r2_failed",
}
JOURNAL_KEYS = set(artifact_schema.BRANCH_JOURNAL_KEYS)
SAFE_POSTGRES_OPTION_PATH = re.compile(r"^[A-Za-z0-9_./-]+$")
WAL_FILE_NAME = re.compile(r"^[0-9A-F]{24}$")
CONFIG_FIELDS = set(artifact_schema.BRANCH_CONFIG_FIELDS)
REQUIRED_CONFIG_FIELDS = set(artifact_schema.BRANCH_CONFIG_REQUIRED)


def is_valid_endpoint(endpoint: Any) -> bool:
    """Validate cpgd endpoint syntax matching cpgd_parse_endpoint() without shell/config metacharacters."""
    if not isinstance(endpoint, str) or not endpoint:
        return False
    if endpoint.startswith("tcp://"):
        rest = endpoint[6:]
        if rest.startswith("["):
            match = re.fullmatch(r"\[([0-9A-Fa-f:.]+)\]:([1-9][0-9]{0,4})", rest)
            if not match:
                return False
            host, port_text = match.groups()
            try:
                ipaddress.IPv6Address(host)
            except ValueError:
                return False
        else:
            match = re.fullmatch(r"([A-Za-z0-9_.-]+):([1-9][0-9]{0,4})", rest)
            if not match:
                return False
            host, port_text = match.groups()
            if not host:
                return False
        return 1 <= int(port_text) <= 65535
    if endpoint.startswith("unix://"):
        path = endpoint[7:]
        return bool(path) and bool(re.fullmatch(r"[A-Za-z0-9_.:/-]+", path))
    if endpoint.startswith("/"):
        if len(endpoint) <= 1 or not re.fullmatch(r"[A-Za-z0-9_.:/-]+", endpoint):
            return False
        if endpoint.count("/") == 1 and ".." in endpoint:
            return False
        return True
    return False


class ConfigError(ValueError):
    pass


def validate_authority_path(authority_dir: Path) -> os.stat_result:
    effective_uid = os.geteuid()
    authority_stat = os.lstat(authority_dir)
    if (
        not stat.S_ISDIR(authority_stat.st_mode)
        or authority_stat.st_uid != effective_uid
        or stat.S_IMODE(authority_stat.st_mode) != 0o700
    ):
        raise ConfigError(
            "retention_authority_dir must be owned by this user and mode 0700"
        )
    pending = [(authority_dir.parent, True)]
    followed_links = 0
    while pending:
        component, immediate = pending.pop()
        component_stat = os.lstat(component)
        if stat.S_ISLNK(component_stat.st_mode) and component_stat.st_uid == 0:
            # Link ownership is insufficient: its source parent must also
            # prevent replacement. Check both lexical and target ancestry,
            # following one hop at a time so no intermediate link is hidden.
            followed_links += 1
            if followed_links > 8:
                raise ConfigError(
                    "retention_authority_dir ancestry follows too many symlinks"
                )
            target = Path(os.readlink(component))
            if ".." in target.parts:
                raise ConfigError(
                    "retention_authority_dir ancestry symlink target must not contain '..'"
                )
            target = target if target.is_absolute() else component.parent / target
            pending.append((target, immediate))
            pending.append((component.parent, False))
            continue
        if not stat.S_ISDIR(component_stat.st_mode):
            raise ConfigError(
                "retention_authority_dir ancestry must contain only directories"
            )
        # A directory owner can replace its entries or chmod it regardless
        # of group/world mode bits, even when the entry is root-owned.
        if component_stat.st_uid not in {0, effective_uid}:
            raise ConfigError(
                "retention_authority_dir ancestry must be owned by root or this user"
            )
        writable = component_stat.st_mode & (stat.S_IWGRP | stat.S_IWOTH)
        sticky = component_stat.st_mode & stat.S_ISVTX
        if immediate and (
            component_stat.st_uid != effective_uid or writable
        ):
            raise ConfigError(
                "retention_authority_dir parent must be owner-controlled and not group/world writable"
            )
        if not immediate and writable and not sticky:
            raise ConfigError(
                "retention_authority_dir ancestry contains a replaceable writable directory"
            )
        if component.parent != component:
            pending.append((component.parent, False))
    return authority_stat


class BranchPrepareError(RuntimeError):
    pass


class CancelledError(BranchPrepareError):
    pass


def canonical_time(value: str) -> str:
    """Keep SQL input, receipt identity and chronological comparisons identical."""
    if not isinstance(value, str) or not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt ][0-9]{2}:[0-9]{2}:[0-9]{2}"
            r"(?:\.[0-9]{1,6})?(?:[Zz]|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])", value):
        raise BranchPrepareError("expected --at-time YYYY-MM-DDTHH:MM:SS[.ffffff]Z or an explicit UTC offset")
    try:
        instant = datetime.fromisoformat(value.upper().replace("Z", "+00:00"))
        return instant.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
    except (ValueError, OverflowError) as error:
        raise BranchPrepareError("invalid branch timestamp") from error


def parse_lsn(value: str) -> int:
    try:
        high, low = value.split("/", 1)
        return (int(high, 16) << 32) | int(low, 16)
    except (ValueError, AttributeError) as error:
        raise ValueError(f"invalid PostgreSQL LSN {value!r}") from error


def sql_literal(value: str) -> str:
    if "\x00" in value:
        raise ValueError("SQL string contains NUL")
    return "'" + value.replace("'", "''") + "'"


def sql_identifier(value: str) -> str:
    if "\x00" in value:
        raise ValueError("SQL identifier contains NUL")
    return '"' + value.replace('"', '""') + '"'


def last_output_line(value: str) -> str:
    lines = [line.strip() for line in value.splitlines() if line.strip()]
    if not lines:
        raise BranchPrepareError("PostgreSQL command returned no result")
    return lines[-1]


def atomic_write_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            fd = -1
            json.dump(value, stream, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        directory_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    finally:
        if fd >= 0:
            os.close(fd)
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


@dataclass(frozen=True)
class Config:
    pg_ctl: Path
    psql: Path
    writer_data_dir: Path
    writer_host: str
    writer_port: int
    writer_log_file: Path
    private_socket_dir: Path
    private_port: int
    materializer_data_dir: Path
    materializer_host: str
    materializer_port: int
    retention_authority_dir: Path
    retention_owner_id: int
    prepared_dir: Path
    new_timeline: int
    parent_timeline: int
    new_incarnation: int = 1
    database: str = "postgres"
    user: str = "postgres"
    poll_interval_ms: int = 100
    progress_timeout_ms: int = 60000
    command_timeout_seconds: int = 60

    @classmethod
    def load(cls, path: Path) -> Config:
        # the layout (schema, key set) is judged by the shared module; what
        # the values name is judged here
        try:
            value = artifact_schema.load("branch_config", path)
        except (OSError, ArtifactError) as error:
            raise ConfigError(f"cannot load branch config {path}: {error}") from error

        paths: dict[str, Path] = {}
        for field in (
            "pg_ctl",
            "psql",
            "writer_data_dir",
            "writer_log_file",
            "private_socket_dir",
            "materializer_data_dir",
            "retention_authority_dir",
            "prepared_dir",
        ):
            item = value[field]
            if not isinstance(item, str) or not item:
                raise ConfigError(f"branch config {field} must be a path string")
            paths[field] = Path(item)
            if not paths[field].is_absolute():
                raise ConfigError(f"branch config {field} must be absolute")

        for field in ("pg_ctl", "psql"):
            program = paths[field]
            if not program.is_file() or not os.access(program, os.X_OK):
                raise ConfigError(f"branch config {field} is not executable: {program}")
        for field in ("writer_data_dir", "materializer_data_dir"):
            if not (paths[field] / "PG_VERSION").is_file():
                raise ConfigError(f"branch config {field} is not provisioned: {paths[field]}")
        writer_data = paths["writer_data_dir"].resolve()
        materializer_data = paths["materializer_data_dir"].resolve()
        prepared = paths["prepared_dir"].resolve()
        if writer_data == materializer_data:
            raise ConfigError("writer and materializer data directories must differ")
        for data_dir in (writer_data, materializer_data):
            if (
                prepared == data_dir
                or data_dir in prepared.parents
                or prepared in data_dir.parents
            ):
                raise ConfigError("prepared_dir must be outside both PostgreSQL data directories")
        if not SAFE_POSTGRES_OPTION_PATH.fullmatch(str(paths["private_socket_dir"])):
            raise ConfigError("private_socket_dir contains characters unsafe for pg_ctl -o")

        integers: dict[str, int] = {}
        defaults = {
            "writer_port": None,
            "private_port": None,
            "materializer_port": None,
            "retention_owner_id": None,
            "new_timeline": None,
            "parent_timeline": None,
            "new_incarnation": 1,
            "poll_interval_ms": 100,
            "progress_timeout_ms": 60000,
            "command_timeout_seconds": 60,
        }
        for field, default in defaults.items():
            item = value.get(field, default)
            minimum = 0 if field == "parent_timeline" else 1
            if (
                not isinstance(item, int)
                or isinstance(item, bool)
                or item < minimum
            ):
                qualifier = "non-negative" if minimum == 0 else "positive"
                raise ConfigError(f"branch config {field} must be a {qualifier} integer")
            integers[field] = item
        for field in ("writer_port", "private_port", "materializer_port"):
            if integers[field] > 65535:
                raise ConfigError(f"branch config {field} exceeds 65535")
        if integers["retention_owner_id"] > (1 << 64) - 1:
            raise ConfigError("branch config retention_owner_id exceeds uint64")
        if integers["new_incarnation"] > (1 << 63) - 1:
            raise ConfigError("branch config new_incarnation exceeds int64")
        if integers["new_timeline"] == integers["parent_timeline"]:
            raise ConfigError("new_timeline must differ from parent_timeline")
        for field in ("new_timeline", "parent_timeline"):
            if integers[field] > 1023:
                raise ConfigError(f"branch config {field} exceeds 1023")

        strings: dict[str, str] = {}
        for field, default in (
            ("writer_host", None),
            ("materializer_host", None),
            ("database", "postgres"),
            ("user", "postgres"),
        ):
            item = value.get(field, default)
            if not isinstance(item, str) or not item or "\x00" in item:
                raise ConfigError(f"branch config {field} must be a non-empty string")
            strings[field] = item

        paths["writer_log_file"].parent.mkdir(parents=True, exist_ok=True)
        try:
            log_fd = os.open(
                paths["writer_log_file"],
                os.O_WRONLY | os.O_APPEND | os.O_CREAT,
                0o600,
            )
            os.close(log_fd)
        except OSError as error:
            raise ConfigError(
                f"writer_log_file is not writable: {paths['writer_log_file']}: {error}"
            ) from error
        paths["prepared_dir"].mkdir(parents=True, exist_ok=True)
        authority_dir = paths["retention_authority_dir"]
        authority_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        validate_authority_path(authority_dir)
        private_socket = paths["private_socket_dir"]
        existed = private_socket.exists()
        private_socket.mkdir(mode=0o700, parents=True, exist_ok=True)
        private_stat = private_socket.stat()
        if not stat.S_ISDIR(private_stat.st_mode):
            raise ConfigError("private_socket_dir is not a directory")
        if (
            private_stat.st_uid != os.geteuid()
            or stat.S_IMODE(private_stat.st_mode) != 0o700
        ):
            if not existed:
                private_socket.chmod(0o700)
            else:
                raise ConfigError("private_socket_dir must be owned by this user and mode 0700")
        return cls(**paths, **strings, **integers)

    @property
    def lock_file(self) -> Path:
        return self.writer_data_dir / ".pagestore-branch-prepare.lock"

    @property
    def materializer_lock_file(self) -> Path:
        # Share the supervisor's ownership fence.  The branch operation itself
        # controls pause/resume and must not race a supervisor restartpoint.
        return self.materializer_data_dir / ".pagestore-materializer-supervisor.lock"

    @property
    def retention_authority_lock_file(self) -> Path:
        return self.retention_authority_dir / f"retention-owner-{self.retention_owner_id}.lock"

    def materializer_window(self, online: bool):
        return branch_window(self.retention_authority_lock_file, self.materializer_lock_file,
                             online=online, timeout=self.progress_timeout_ms / 1000)

    @property
    def retention_authority_file(self) -> Path:
        return self.retention_authority_dir / f"retention-owner-{self.retention_owner_id}.json"

    @property
    def branch_retention_generation_file(self) -> Path:
        return self.retention_authority_dir / (
            f"branch-retention-generation-{self.retention_owner_id}.json"
        )

    @property
    def receipt_file(self) -> Path:
        return self.prepared_dir / "pagestore_branch.prepare.json"

    @property
    def compute_file(self) -> Path:
        return self.prepared_dir / "pagestore_branch.compute.json"

    @property
    def prepared_lock_file(self) -> Path:
        return self.prepared_dir / ".pagestore-branch-prepare.lock"

    @property
    def retired_file(self) -> Path:
        return self.prepared_dir / "pagestore_branch.retired.json"


class BranchPreparer:
    def __init__(self, config: Config, verify_seed_against_materializer: bool = False,
                 *, online: bool = False) -> None:
        self.online = online
        self.operation = ONLINE_OPERATION if online else JOURNAL_OPERATION
        self.config = config
        # Compare every SLRU page the seeders reconstruct with the same page in
        # the materializer's PGDATA, which is paused at the fork LSN right
        # after a restartpoint flushed its SLRUs: PostgreSQL recovery's own
        # result for the same interval, and so an oracle independent of the
        # seeders' replay.  A mismatch fails the preparation.
        self.verify_seed_against_materializer = verify_seed_against_materializer
        self.seed_reference_report: str | None = None
        self.pause_owned = False
        self.writer_owned = False
        self.restricted_writer_running = False
        self.writer_extension_schema: str | None = None
        self.materializer_extension_schema: str | None = None
        self.branch_retention_generation: int | None = None
        self.branch_retention_owned = False
        self.branch_retention_set_attempted = False
        self.journal: dict[str, Any] | None = None
        self.fault_probe = BranchFaultProbe(
            scope_paths=(
                config.writer_data_dir,
                config.materializer_data_dir,
                config.prepared_dir,
                config.retention_authority_dir,
            )
        )

    def config_identity(self) -> dict[str, Any]:
        return {
            "new_timeline": self.config.new_timeline,
            "parent_timeline": self.config.parent_timeline,
            "new_incarnation": self.config.new_incarnation,
            "writer_data_dir": str(self.config.writer_data_dir),
            "materializer_data_dir": str(self.config.materializer_data_dir),
            "prepared_dir": str(self.config.prepared_dir),
            "retention_authority_dir": str(self.config.retention_authority_dir),
            "retention_owner_id": self.config.retention_owner_id,
        }

    def new_journal(self) -> dict[str, Any]:
        return {
            "schema": RECEIPT_SCHEMA,
            "operation": self.operation,
            "identity": self.config_identity(),
            "state": "started",
            "intent": "preflight",
            "base_lsn": None,
            "window_snapshot": None,
            "checkpoint_redo_lsn": None,
            "checkpoint_end_lsn": None,
            "switch_lsn": None,
            "archived_through_lsn": None,
            "fork_lsn": None,
            "seeded_slru_pages": None,
            "retention_generation": None,
            "pause_owned": False,
            "writer_owned": False,
            "retention_owned": False,
            "retention_set_attempted": False,
            "restricted_writer_running": False,
            "materializer_resumed": False,
            "writer_restored": False,
            "prepared_dir": str(self.config.prepared_dir),
        }

    @staticmethod
    def load_journal(path: Path) -> dict[str, Any] | None:
        try:
            file_stat = path.lstat()
            if not stat.S_ISREG(file_stat.st_mode) or path.is_symlink():
                raise BranchPrepareError("branch journal is not a regular file")
            value = json.loads(path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        except (OSError, UnicodeError, json.JSONDecodeError) as error:
            raise BranchPrepareError("branch journal is unreadable or corrupt") from error
        if isinstance(value, dict) and value.get("schema") == LEGACY_RECEIPT_SCHEMA:
            raise BranchPrepareError(
                "legacy branch receipt is unsupported without a full prepared-manifest identity; "
                "refusing recovery"
            )
        try:
            artifact_schema.parse("branch_journal", value)
        except ArtifactError as error:
            raise BranchPrepareError(f"branch journal is invalid: {error}") from error
        return value

    def read_journal(self) -> dict[str, Any] | None:
        value = self.load_journal(self.config.receipt_file)
        if value is None:
            return None
        if value.get("operation") != self.operation:
            raise BranchPrepareError("branch journal operation is invalid")
        if value.get("identity") != self.config_identity():
            raise BranchPrepareError("branch journal config identity mismatch")
        if value.get("state") not in JOURNAL_STATES:
            raise BranchPrepareError("branch journal state is unknown")
        if value.get("intent") is not None and not isinstance(value.get("intent"), str):
            raise BranchPrepareError("branch journal intent is invalid")
        for field in (
            "pause_owned", "writer_owned", "restricted_writer_running",
            "retention_owned", "retention_set_attempted", "materializer_resumed",
            "writer_restored",
        ):
            if not isinstance(value[field], bool):
                raise BranchPrepareError(f"branch journal {field} is invalid")
        if "history_ready_at" in value and (
                not self.online or value["state"] != "complete" or "target_lsn" in value
                or value["intent"] not in (None, "retire_history")
                or type(value["history_ready_at"]) is not int or value["history_ready_at"] <= 0):
            raise BranchPrepareError("invalid history snapshot receipt")
        if "history_pending" in value and (
                "history_ready_at" not in value or value["intent"] is not None
                or not isinstance(value["history_pending"], list)
                or any(not isinstance(item, dict) for item in value["history_pending"])):
            raise BranchPrepareError("invalid pending history clones")
        for pin in value.get("history_pending", []):
            if "target_time" in pin or "target_lsn" in pin:
                if (canonical_time(pin.get("target_time")) != pin["target_time"]
                        or not isinstance(pin.get("target_lsn"), str)
                        or not re.fullmatch(r"[0-9A-F]{1,8}/[0-9A-F]{8}", pin["target_lsn"])
                        or parse_lsn(pin["target_lsn"]) < parse_lsn(value["fork_lsn"])):
                    raise BranchPrepareError("invalid pending timestamp target")
        if "shared_wal" in value and (value["shared_wal"] is not True or "source_identity" not in value):
            raise BranchPrepareError("invalid shared WAL receipt")
        if "history_writer_time" in value and ("history_ready_at" not in value
                or canonical_time(value["history_writer_time"]) != value["history_writer_time"]):
            raise BranchPrepareError("invalid history writer timestamp")
        if "target_time" in value and (not value.get("shared_wal")
                or canonical_time(value["target_time"]) != value["target_time"]):
            raise BranchPrepareError("invalid branch target timestamp")
        if ("target_lsn" in value or "target_record_lsn" in value
                or "source_identity" in value or value["state"] in {"cloning_base", "staging_wal"}):
            if (not self.online or value["state"] not in {"cloning_base", "staging_wal", "complete"}
                    or (value["state"] == "cloning_base" and "source_identity" not in value)
                    or ("source_identity" in value and not isinstance(value["source_identity"], dict))
                    or not self.valid_record(value, value.get("target_record_lsn"),
                                             parse_lsn(value.get("target_lsn")))):
                raise BranchPrepareError("invalid staged branch target")
        snapshot = value["window_snapshot"]
        if self.online:
            if (snapshot is not None or value["writer_owned"] or value["restricted_writer_running"]
                    or value["state"] in {"writer_stopped", "writer_restricted", "window_opened"}):
                raise BranchPrepareError("online journal cannot own the writer")
            if value["state"] in {"branch_prepared", "prepared", "materializer_resumed",
                                  "writer_restored", "cloning_base", "staging_wal", "complete"}:
                if not (parse_lsn(value["checkpoint_end_lsn"]) <= parse_lsn(value.get("recovery_lsn"))
                        < parse_lsn(value["fork_lsn"])):
                    raise BranchPrepareError("invalid online recovery target")
            return value
        if "recovery_lsn" in value:
            raise BranchPrepareError("serialized journal contains an online recovery target")
        if snapshot is not None:
            self.validate_window_snapshot(snapshot)
        if value["state"] in {
            "window_opened", "checkpoint_selected", "checkpoint_archived",
            "fork_captured", "branch_prepared", "prepared",
            "materializer_resumed", "writer_restored", "complete",
        }:
            self.validate_window_snapshot(snapshot)
            redo = value.get("checkpoint_redo_lsn")
            if redo is not None and parse_lsn(redo) != parse_lsn(snapshot["checkpoint_redo_lsn"]):
                raise BranchPrepareError("branch journal checkpoint differs from its window snapshot")
        return value

    def write_journal(self, journal: dict[str, Any] | None = None) -> None:
        value = artifact_schema.stamp(
            "branch_journal", journal or self.journal or self.new_journal())
        atomic_write_json(self.config.receipt_file, value)
        self.journal = value

    def journal_update(self, state: str | None = None, intent: str | None = None, **values: Any) -> None:
        if self.journal is None:
            self.journal = self.new_journal()
        updated = dict(self.journal)
        if state is not None:
            updated["state"] = state
        updated["intent"] = intent
        updated.update(values)
        self.write_journal(updated)

    def fault(self, name: str) -> None:
        self.fault_probe.probe(name)

    def restore_ownership_from_journal(self) -> None:
        if self.journal is None:
            raise BranchPrepareError("branch journal is not loaded")
        self.branch_retention_generation = self.journal["retention_generation"]
        self.branch_retention_owned = self.journal["retention_owned"]
        self.branch_retention_set_attempted = self.journal["retention_set_attempted"]
        self.pause_owned = self.journal["pause_owned"]
        self.writer_owned = self.journal["writer_owned"]
        self.restricted_writer_running = self.journal["restricted_writer_running"]

    def journal_owns_pause(self) -> bool:
        """Infer an in-flight pause from the intent-before-action fence."""
        if self.journal is None:
            return False
        if self.journal["pause_owned"]:
            return True
        return (
            (self.journal["state"] == "preflight_complete"
             and self.journal.get("intent") in {"capture_base", "install_retention"})
            or
            (self.journal["state"] == "checkpoint_archived"
             and self.journal.get("intent") == "capture_fork")
        )

    def journal_owns_writer(self) -> bool:
        """Infer writer ownership when a stop completed before its state write."""
        if self.journal is None:
            return False
        if self.online:
            return False
        if self.journal["writer_owned"]:
            return True
        if (
            self.journal["state"] == "base_captured"
            and self.journal.get("intent") == "stop_writer"
        ):
            return True
        return self.journal["state"] not in {
            "started", "preflight_complete", "base_captured",
        }

    def observe_recovery_ownership(self) -> str:
        """Replace ambiguous journal booleans with observations of live services."""
        if self.journal is None:
            raise BranchPrepareError("branch journal is not loaded")
        pause_state = self.observe_materializer_pause()
        if pause_state not in {"paused", "not paused"}:
            raise BranchPrepareError(f"unknown materializer pause state {pause_state}")
        self.pause_owned = pause_state == "paused" and self.journal_owns_pause()
        mode = self.observe_writer_mode()
        if mode == "unknown":
            raise BranchPrepareError("cannot identify the surviving writer process")
        self.restricted_writer_running = mode == "restricted"
        self.writer_owned = mode in {"restricted", "stopped"} and self.journal_owns_writer()
        # A generation is a scoped, idempotent owner identity.  Treat its
        # presence as a cleanup candidate even when an intent update was lost;
        # do not trust a stale false ownership bit.
        self.branch_retention_generation = self.journal["retention_generation"]
        self.branch_retention_set_attempted = (
            self.branch_retention_generation is not None
            and (
                self.journal["retention_set_attempted"]
                or self.journal["retention_owned"]
            )
        )
        self.branch_retention_owned = self.journal["retention_owned"]
        return mode

    def restore_ambiguous_services(self, mode: str) -> None:
        """Restore observed services before rejecting an unsafe early journal."""
        errors: list[str] = []
        owns_pause = self.journal_owns_pause()
        owns_writer = self.journal_owns_writer()
        if self.branch_retention_set_attempted or self.branch_retention_owned:
            try:
                self.release_branch_retention()
            except Exception as error:
                errors.append(f"could not release branch-base retention: {error}")
        try:
            pause_state = self.observe_materializer_pause()
            if pause_state == "paused":
                if not owns_pause:
                    errors.append(
                        "materializer is externally paused before branch ownership was established"
                    )
                else:
                    self.pause_owned = True
                    self.resume_materializer()
            elif pause_state != "not paused":
                errors.append(f"unknown materializer pause state {pause_state}")
        except Exception as error:
            errors.append(f"could not restore materializer: {error}")
        writer_ownership_established = owns_writer
        if mode == "restricted" and writer_ownership_established:
            self.writer_owned = True
            try:
                self.restore_writer()
            except Exception as error:
                errors.append(f"could not restore normal writer: {error}")
        elif mode == "restricted":
            errors.append(
                "writer is restricted before branch ownership was established"
            )
        elif mode == "stopped" and writer_ownership_established:
            # The journal proves this operation stopped the writer after the
            # initial preflight.  Starting the configured normal writer is the
            # only safe restoration; no checkpoint is selected here.
            self.writer_owned = True
            try:
                self.restore_writer()
            except Exception as error:
                errors.append(f"could not restore stopped writer: {error}")
        if errors:
            raise BranchPrepareError("; ".join(errors))

    def command_with_notices(self, command: list[str]) -> subprocess.CompletedProcess[str]:
        """Run psql and keep the seed-comparison NOTICE, the one server
        message the receipt's reader may want to see."""
        result = self.command(command)
        for line in (result.stderr or "").splitlines():
            if "seeded SLRU pages compared with recovery's" in line:
                self.seed_reference_report = line.split("NOTICE:", 1)[-1].strip()
                print(self.seed_reference_report, file=sys.stderr)
        return result

    def command(self, command: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
        try:
            result = subprocess.run(
                command,
                check=False,
                capture_output=True,
                encoding="utf-8",
                timeout=self.config.command_timeout_seconds,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            raise BranchPrepareError(f"command failed: {command[0]}: {error}") from error
        if check and result.returncode != 0:
            detail = (result.stderr or result.stdout).strip()
            raise BranchPrepareError(
                f"command failed ({result.returncode}): {' '.join(command)}"
                + (f": {detail}" if detail else "")
            )
        return result

    def pg_ctl(
        self, data_dir: Path, *arguments: str, check: bool = True
    ) -> subprocess.CompletedProcess[str]:
        return self.command(
            [str(self.config.pg_ctl), "-D", str(data_dir), *arguments], check=check
        )

    def psql(self, host: str, port: int, sql: str) -> str:
        result = self.command_with_notices(
            [
                str(self.config.psql),
                "-X",
                "-h",
                host,
                "-p",
                str(port),
                "-U",
                self.config.user,
                "-d",
                self.config.database,
                "-tA",
                "-F",
                "|",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                sql,
            ]
        )
        return result.stdout.strip()

    def writer_sql(self, sql: str, private: bool = False) -> str:
        host = str(self.config.private_socket_dir) if private else self.config.writer_host
        port = self.config.private_port if private else self.config.writer_port
        return self.psql(host, port, sql)

    def materializer_sql(self, sql: str) -> str:
        return self.psql(self.config.materializer_host, self.config.materializer_port, sql)

    def server_running(self, data_dir: Path) -> bool:
        return self.pg_ctl(data_dir, "status", check=False).returncode == 0

    def extension_schema(self, query: Any, role: str) -> str:
        try:
            schema = last_output_line(
                query(
                    "SELECT n.nspname FROM pg_extension e "
                    "JOIN pg_namespace n ON n.oid = e.extnamespace "
                    "WHERE e.extname = 'pagestore'"
                )
            )
        except BranchPrepareError as error:
            raise BranchPrepareError(
                f"{role} does not have the pagestore extension installed"
            ) from error
        return sql_identifier(schema)

    def validate_retention_authority_identity(self) -> int:
        try:
            authority = artifact_schema.load(
                "retention_authority", self.config.retention_authority_file
            )
            authority_generation = authority["retention_generation"]
            authority_data_dir = authority["consumer_data_dir"]
            authority_stat = self.config.materializer_data_dir.stat()
            namespace_stat = self.config.retention_authority_dir.stat()
            if (
                not isinstance(authority_generation, int)
                or isinstance(authority_generation, bool)
                or authority_generation <= 0
                or authority_data_dir != str(self.config.materializer_data_dir)
                or authority.get("consumer_data_dev") != authority_stat.st_dev
                or authority.get("consumer_data_ino") != authority_stat.st_ino
                or authority.get("authority_namespace_dev") != namespace_stat.st_dev
                or authority.get("authority_namespace_ino") != namespace_stat.st_ino
            ):
                raise ValueError("authority identity mismatch")
            return authority_generation
        except (OSError, KeyError, TypeError, ValueError) as error:
            raise BranchPrepareError(
                "materializer retention authority does not match the configured consumer"
            ) from error

    def observe_materializer_pause(self) -> str:
        return last_output_line(
            self.materializer_sql("SELECT pg_get_wal_replay_pause_state()")
        )

    def observe_writer_mode(self) -> str:
        if not self.server_running(self.config.writer_data_dir):
            return "stopped"
        try:
            if last_output_line(
                self.writer_sql(
                    "SELECT NOT pg_is_in_recovery()"
                    " AND current_setting('pagestore.backend') = 'localsvc'"
                    " AND current_setting('pagestore.timeline')::integer = "
                    + str(self.config.parent_timeline)
                    + " AND COALESCE(NULLIF(current_setting('pagestore.read_lsn'), ''),"
                    " '0/0')::pg_lsn = '0/0'::pg_lsn"
                    " AND current_setting('data_directory') = "
                    + sql_literal(str(self.config.writer_data_dir))
                )
            ) == "t":
                return "normal"
        except BranchPrepareError:
            pass
        try:
            if last_output_line(
                self.writer_sql(
                    "SELECT NOT pg_is_in_recovery()"
                    " AND current_setting('listen_addresses') = ''"
                    " AND current_setting('unix_socket_directories') = "
                    + sql_literal(str(self.config.private_socket_dir)),
                    private=True,
                )
            ) == "t":
                return "restricted"
        except BranchPrepareError:
            pass
        return "unknown"

    def validate_recovery_materializer(self, authority_generation: int) -> None:
        result = last_output_line(
            self.materializer_sql(
                "SELECT pg_is_in_recovery()"
                " AND current_setting('pagestore.backend') = 'localsvc'"
                " AND current_setting('pagestore.materializer')::boolean"
                " AND current_setting('pagestore.route_all')::boolean"
                " AND current_setting('pagestore.retention_owner_id') = "
                + sql_literal(str(self.config.retention_owner_id))
                + " AND current_setting('pagestore.retention_owner_generation')::bigint = "
                + str(authority_generation)
                + " AND current_setting('data_directory') = "
                + sql_literal(str(self.config.materializer_data_dir))
                + " AND current_setting('pagestore.timeline')::integer = "
                + str(self.config.parent_timeline)
                + " AND COALESCE(NULLIF(current_setting('pagestore.read_lsn'), ''),"
                " '0/0')::pg_lsn = '0/0'::pg_lsn"
            )
        )
        if result != "t":
            raise BranchPrepareError("materializer recovery identity check failed")

    def validate_recovery_writer(self, private: bool) -> None:
        result = last_output_line(
            self.writer_sql(
                "SELECT NOT pg_is_in_recovery()"
                " AND current_setting('pagestore.backend') = 'localsvc'"
                " AND current_setting('pagestore.timeline')::integer = "
                + str(self.config.parent_timeline)
                + " AND COALESCE(NULLIF(current_setting('pagestore.read_lsn'), ''),"
                " '0/0')::pg_lsn = '0/0'::pg_lsn",
                private=private,
            )
        )
        if result != "t":
            raise BranchPrepareError("writer recovery identity check failed")

    def discover_recovery_services(self) -> None:
        """Discover roles from their surviving sockets, not from pre-crash flags."""
        authority_generation = self.validate_retention_authority_identity()
        self.materializer_extension_schema = self.extension_schema(
            self.materializer_sql, "materializer"
        )
        self.validate_recovery_materializer(authority_generation)
        mode = self.observe_writer_mode()
        if (
            mode == "stopped"
            and self.journal is not None
            and self.journal["state"] in {
                "fork_captured", "branch_prepared", "prepared",
                "materializer_resumed", "writer_restored", "r2_cleanup", "r2_failed",
            }
            and self.journal["restricted_writer_running"]
        ):
            # The controller may have died after the intent was recorded but
            # before the restricted postmaster survived.  Recreate exactly
            # that persisted service configuration; never choose a boundary.
            self.writer_owned = True
            self.start_restricted_writer()
            mode = "restricted"
        if mode == "restricted":
            self.writer_extension_schema = self.extension_schema(
                lambda sql: self.writer_sql(sql, private=True), "writer"
            )
            self.validate_recovery_writer(private=True)
        elif mode == "normal":
            self.writer_extension_schema = self.extension_schema(self.writer_sql, "writer")
            self.validate_recovery_writer(private=False)
        elif mode != "stopped":
            raise BranchPrepareError("writer role is neither normal, restricted, nor stopped")

    @staticmethod
    def extension_function(schema: str | None, signature: str) -> str:
        if schema is None:
            raise BranchPrepareError("pagestore extension schema is not initialized")
        return f"{schema}.{signature}"

    def preflight(self) -> None:
        if not self.server_running(self.config.writer_data_dir):
            raise BranchPrepareError("writer is not running")
        if not self.server_running(self.config.materializer_data_dir):
            raise BranchPrepareError("materializer is not running")
        authority_generation = self.validate_retention_authority_identity()
        self.writer_extension_schema = self.extension_schema(self.writer_sql, "writer")
        self.materializer_extension_schema = self.extension_schema(
            self.materializer_sql, "materializer"
        )
        prepare_signature = self.extension_function(
            self.writer_extension_schema,
            "pagestore_prepare_branch_from_window(text,integer,integer,pg_lsn,pg_lsn,pg_lsn,bigint,xid8,integer)",
        )
        window_signature = self.extension_function(
            self.writer_extension_schema, "pagestore_branch_window_open()"
        )
        checkpoint_signature = self.extension_function(
            self.writer_extension_schema, "pagestore_branch_checkpoint()"
        )
        capture_signature = self.extension_function(
            self.materializer_extension_schema, "pagestore_capture_slru_snapshot()"
        )
        retention_set_signature = self.extension_function(
            self.materializer_extension_schema,
            "pagestore_retention_set(integer,integer,bigint,bigint,integer,pg_lsn)",
        )
        retention_drop_signature = self.extension_function(
            self.materializer_extension_schema,
            "pagestore_retention_drop(integer,integer,bigint,bigint)",
        )
        writer_ok = last_output_line(
            self.writer_sql(
                "SELECT NOT pg_is_in_recovery()"
                " AND current_setting('pagestore.backend') = 'localsvc'"
                " AND current_setting('pagestore.timeline')::integer = "
                f"{self.config.parent_timeline}"
                " AND COALESCE(NULLIF(current_setting('pagestore.read_lsn'), ''),"
                " '0/0')::pg_lsn = '0/0'::pg_lsn"
                " AND current_setting('archive_mode') IN ('on', 'always')"
                " AND current_setting('archive_library') = 'pagestore'"
                " AND to_regprocedure("
                + sql_literal(prepare_signature)
                + ") IS NOT NULL"
                " AND to_regprocedure("
                + sql_literal(checkpoint_signature)
                + ") IS NOT NULL"
                " AND to_regprocedure(" + sql_literal(window_signature) + ") IS NOT NULL"
                " AND to_regprocedure("
                + sql_literal(self.extension_function(self.writer_extension_schema,
                    "pagestore_branch_snapshot_is_safe(integer,bigint)")) + ") IS NOT NULL"
                " AND NOT EXISTS (SELECT 1 FROM pg_tablespace"
                " WHERE spcname NOT IN ('pg_default', 'pg_global'))"
            )
        )
        if writer_ok != "t":
            raise BranchPrepareError("writer failed the pagestore branch-source health check")
        materializer_ok = last_output_line(
            self.materializer_sql(
                "SELECT pg_is_in_recovery()"
                " AND current_setting('pagestore.backend') = 'localsvc'"
                " AND current_setting('pagestore.materializer')::boolean"
                " AND current_setting('pagestore.route_all')::boolean"
                " AND current_setting('pagestore.retention_owner_id') = '"
                + str(self.config.retention_owner_id) + "'"
                " AND current_setting('pagestore.retention_owner_generation')::bigint = "
                + str(authority_generation)
                + " AND current_setting('data_directory') = "
                + sql_literal(str(self.config.materializer_data_dir))
                + " AND current_setting('pagestore.timeline')::integer = "
                f"{self.config.parent_timeline}"
                " AND COALESCE(NULLIF(current_setting('pagestore.read_lsn'), ''),"
                " '0/0')::pg_lsn = '0/0'::pg_lsn"
                " AND to_regprocedure("
                + sql_literal(capture_signature)
                + ") IS NOT NULL"
                " AND to_regprocedure("
                + sql_literal(retention_set_signature)
                + ") IS NOT NULL"
                " AND to_regprocedure("
                + sql_literal(retention_drop_signature)
                + ") IS NOT NULL"
            )
        )
        if materializer_ok != "t":
            raise BranchPrepareError("materializer failed the recovery-role health check")
        if self.online:
            self.check_online_source()
            self.require_fresh_timeline()
            if any((self.config.prepared_dir / name).exists() for name in
                   ("pagestore_branch.manifest", "pagestore_branch.bootstrap")):
                raise BranchPrepareError("online branch requires a fresh prepared directory")
        self.reserve_branch_retention_generation()
        pause_state = last_output_line(
            self.materializer_sql("SELECT pg_get_wal_replay_pause_state()")
        )
        if pause_state != "not paused":
            raise BranchPrepareError(
                f"materializer pause is already externally owned ({pause_state})"
            )

    def require_fresh_timeline(self) -> None:
        state = self.extension_function(self.writer_extension_schema, "pagestore_timeline_state(")
        if last_output_line(self.writer_sql(
            f"SELECT incarnation IS NULL OR (state = 'deleted' AND incarnation < "
            f"{self.config.new_incarnation}) FROM {state}{self.config.new_timeline})"
        )) != "t":
            raise BranchPrepareError("online branch requires a fresh timeline incarnation")

    def check_online_source(self) -> None:
        # Only the paused recovery worker may publish relation versions.
        # The writer can advance its private buffers and archive WAL throughout.
        identity = ("COALESCE(NULLIF(current_setting('pagestore.endpoint', true), ''), "
                    "current_setting('pagestore.localsvc_shm')), "
                    "(pg_control_system()).system_identifier")
        writer = self.writer_sql(
            f"SELECT {identity} WHERE NOT pg_is_in_recovery()"
            " AND current_setting('archive_mode') IN ('on', 'always')"
            " AND current_setting('archive_library') = 'pagestore'"
            " AND NOT current_setting('pagestore.route_all')::boolean"
            " AND NOT current_setting('pagestore.route_user_tablespaces')::boolean"
            " AND current_setting('max_prepared_transactions') = '0'"
            " AND current_setting('data_directory') = " + sql_literal(str(self.config.writer_data_dir))
        )
        signature = self.extension_function(self.materializer_extension_schema,
            "pagestore_prepare_branch_online(text,integer,integer,pg_lsn,pg_lsn,pg_lsn,bigint)")
        worker = self.materializer_sql(
            f"SELECT {identity} WHERE pg_is_in_recovery()"
            " AND current_setting('max_prepared_transactions') = '0'"
            " AND to_regprocedure(" + sql_literal(signature) + ") IS NOT NULL"
        )
        if not writer or writer != worker:
            raise BranchPrepareError(
                "online branch requires a WAL-only writer and matching 1.7 materializer "
                "with max_prepared_transactions = 0"
            )

    def wait_until(self, description: str, predicate: Any) -> None:
        deadline = time.monotonic() + self.config.progress_timeout_ms / 1000
        last_error: Exception | None = None
        while time.monotonic() < deadline:
            try:
                if predicate():
                    return
                last_error = None
            except CancelledError:
                raise
            except (BranchPrepareError, ValueError) as error:
                last_error = error
            time.sleep(self.config.poll_interval_ms / 1000)
        detail = f": {last_error}" if last_error is not None else ""
        raise BranchPrepareError(f"timed out waiting for {description}{detail}")

    def resume_materializer(self) -> None:
        if not self.pause_owned:
            return
        self.materializer_sql("SELECT pg_wal_replay_resume()")
        self.wait_until(
            "materializer replay resume",
            lambda: last_output_line(
                self.materializer_sql("SELECT pg_get_wal_replay_pause_state()")
            )
            == "not paused",
        )
        self.pause_owned = False

    def reserve_branch_retention_generation(self) -> None:
        path = self.config.branch_retention_generation_file
        generation = 0
        try:
            value = artifact_schema.load("branch_retention_generation", path)
            if (
                value.get("retention_owner_id")
                != self.config.retention_owner_id
                or not isinstance(value.get("generation"), int)
                or isinstance(value.get("generation"), bool)
                or value["generation"] <= 0
            ):
                raise ValueError("branch retention generation identity mismatch")
            generation = value["generation"]
        except FileNotFoundError:
            pass
        except (OSError, TypeError, ValueError) as error:
            raise BranchPrepareError(
                "branch retention generation authority is unreadable"
            ) from error
        if generation >= (1 << 32) - 1:
            raise BranchPrepareError("branch retention generation exhausted")
        generation += 1
        atomic_write_json(
            path,
            artifact_schema.stamp(
                "branch_retention_generation",
                {
                    "retention_owner_id": self.config.retention_owner_id,
                    "generation": generation,
                },
            ),
        )
        self.branch_retention_generation = generation

    def install_branch_retention(self, base: str) -> None:
        if self.branch_retention_generation is None:
            raise BranchPrepareError("branch retention generation is unavailable")
        owner_id = self.config.retention_owner_id
        if owner_id > (1 << 63) - 1:
            owner_id -= 1 << 64
        # Persist the exact generation before sending the command.  A committed
        # set with a lost response is indistinguishable from a failed set at
        # this boundary, so both cases must remain an idempotent drop
        # candidate.  `retention_owned` is only set after status 0.
        self.branch_retention_set_attempted = True
        if self.journal is not None:
            self.journal_update(
                self.journal["state"], "install_retention",
                retention_generation=self.branch_retention_generation,
                retention_set_attempted=True,
                retention_owned=False,
            )
        status = last_output_line(
            self.materializer_sql(
                "SELECT "
                + self.extension_function(
                    self.materializer_extension_schema,
                    "pagestore_retention_set(",
                )
                # Resources 7 = page history, WAL, and WAL index: the base
                # must be an explicit page-history fence while the branch is
                # prepared, because the materializer's own cutoff can pass it.
                + f"{self.config.parent_timeline}, 3, {owner_id}, "
                + f"{self.branch_retention_generation}, 7, "
                + sql_literal(base)
                + "::pg_lsn)"
            )
        )
        if status != "0":
            raise BranchPrepareError(
                f"could not install branch-base retention pin (status {status})"
            )
        self.branch_retention_owned = True
        if self.journal is not None:
            self.journal_update(
                self.journal["state"], "capture_base",
                retention_generation=self.branch_retention_generation,
                retention_set_attempted=True,
                retention_owned=True,
            )

    def release_branch_retention(self) -> None:
        if not (self.branch_retention_owned or self.branch_retention_set_attempted):
            return
        if self.branch_retention_generation is None:
            raise BranchPrepareError("branch retention generation is unavailable")
        owner_id = self.config.retention_owner_id
        if owner_id > (1 << 63) - 1:
            owner_id -= 1 << 64
        status = last_output_line(
            self.materializer_sql(
                "SELECT "
                + self.extension_function(
                    self.materializer_extension_schema,
                    "pagestore_retention_drop(",
                )
                + f"{self.config.parent_timeline}, 3, {owner_id}, "
                + f"{self.branch_retention_generation})"
            )
        )
        if status != "0":
            raise BranchPrepareError(
                f"could not release branch-base retention pin (status {status})"
            )
        self.branch_retention_owned = False
        self.branch_retention_set_attempted = False
        if self.journal is not None:
            self.journal_update(
                self.journal["state"], self.journal.get("intent"),
                retention_owned=False,
                retention_set_attempted=False,
            )

    def publish_base_checkpoint(self) -> None:
        """Give the materializer a checkpoint record without a restartpoint.

        pagestore_capture_slru_snapshot() makes the paused replay position
        durable through a restartpoint, and PostgreSQL performs one only for
        a replayed checkpoint record newer than the last restartpoint.  On a
        writer that checkpoints normally the newest record usually has its
        restartpoint already, so create the record instead of depending on
        the operator to have left one.
        """
        self.writer_sql("CHECKPOINT")
        self.wait_materializer(self.archive_checkpoint(private=False))

    def capture_and_pin_base(self) -> str:
        for attempt in range(BASE_CAPTURE_ATTEMPTS):
            self.publish_base_checkpoint()
            try:
                base = self.pause_and_capture(keep_paused=True)
                break
            except BranchPrepareError as error:
                # The materializer's own restartpoint can still take the new
                # record between its replay and the pause.  The capture
                # changed nothing; only another checkpoint record helps.
                if (
                    STALE_RESTARTPOINT not in str(error)
                    or attempt == BASE_CAPTURE_ATTEMPTS - 1
                ):
                    raise
                self.resume_materializer()
        try:
            self.install_branch_retention(base)
        except BaseException:
            self.resume_materializer()
            raise
        self.resume_materializer()
        return base

    def pause_and_capture(self, keep_paused: bool) -> str:
        state = last_output_line(
            self.materializer_sql("SELECT pg_get_wal_replay_pause_state()")
        )
        if state != "not paused":
            raise BranchPrepareError(f"cannot own materializer pause from state {state}")
        self.pause_owned = True
        self.materializer_sql("SELECT pg_wal_replay_pause()")
        try:
            self.wait_until(
                "materializer replay pause",
                lambda: last_output_line(
                    self.materializer_sql("SELECT pg_get_wal_replay_pause_state()")
                )
                == "paused",
            )
            cutoff = last_output_line(
                self.materializer_sql(
                    "SELECT "
                    + self.extension_function(
                        self.materializer_extension_schema,
                        "pagestore_capture_slru_snapshot()",
                    )
                )
            )
            parse_lsn(cutoff)
            return cutoff
        finally:
            if not keep_paused:
                self.resume_materializer()

    def stop_writer(self) -> None:
        self.writer_owned = True
        self.pg_ctl(self.config.writer_data_dir, "-m", "fast", "-w", "stop")
        if self.server_running(self.config.writer_data_dir):
            raise BranchPrepareError("writer remained running after fast stop")

    def start_restricted_writer(self) -> None:
        options = " ".join(
            (
                "-c listen_addresses=",
                f"-c unix_socket_directories={self.config.private_socket_dir}",
                "-c unix_socket_permissions=0700",
                f"-c port={self.config.private_port}",
                "-c autovacuum=off",
                "-c max_logical_replication_workers=0",
                "-c max_wal_senders=0",
                "-c pagestore.auto_reader_artifacts=off",
                "-c pagestore.auto_wal_index=off",
            )
        )
        self.pg_ctl(
            self.config.writer_data_dir,
            "-l",
            str(self.config.writer_log_file),
            "-o",
            options,
            "-w",
            "start",
        )
        self.restricted_writer_running = True
        healthy = last_output_line(
            self.writer_sql(
                "SELECT NOT pg_is_in_recovery()"
                " AND current_setting('listen_addresses') = ''"
                " AND current_setting('unix_socket_directories') = "
                + sql_literal(str(self.config.private_socket_dir)),
                private=True,
            )
        )
        if healthy != "t":
            raise BranchPrepareError("restricted writer failed its isolation health check")

    def open_branch_window(self) -> dict[str, Any]:
        output = last_output_line(self.writer_sql(
            "SELECT * FROM " + self.extension_function(
                self.writer_extension_schema, "pagestore_branch_window_open()"
            ), private=True,
        ))
        fields = output.split("|")
        if len(fields) != 3:
            raise BranchPrepareError(f"unexpected branch window result: {output}")
        try:
            prepared = int(fields[2])
        except ValueError as error:
            raise BranchPrepareError(f"unexpected branch window result: {output}") from error
        snapshot = {"checkpoint_redo_lsn": fields[0], "next_xid": fields[1],
                    "prepared_count": prepared}
        self.validate_window_snapshot(snapshot)
        return snapshot

    @staticmethod
    def validate_window_snapshot(snapshot: Any) -> None:
        if (not isinstance(snapshot, dict) or set(snapshot) != {
                "checkpoint_redo_lsn", "next_xid", "prepared_count"}):
            raise BranchPrepareError("branch transaction window snapshot is missing or invalid")
        redo = snapshot["checkpoint_redo_lsn"]
        xid = snapshot["next_xid"]
        prepared = snapshot["prepared_count"]
        if not isinstance(redo, str) or parse_lsn(redo) == 0:
            raise BranchPrepareError("branch window checkpoint redo is invalid")
        if (not isinstance(xid, str) or not xid.isascii() or not xid.isdecimal()
                or not 3 <= int(xid) <= (1 << 64) - 1
                or (int(xid) & 0xffffffff) < 3):
            raise BranchPrepareError("branch window full next XID is invalid")
        if not isinstance(prepared, int) or isinstance(prepared, bool) or prepared != 0:
            raise BranchPrepareError("branch window must have no prepared transactions")

    def branch_window_snapshot(self) -> dict[str, Any]:
        snapshot = self.journal.get("window_snapshot") if self.journal else None
        self.validate_window_snapshot(snapshot)
        return snapshot

    def select_checkpoint(self) -> tuple[str, str]:
        # Both modes need the mirrored checkpoint and its actual record end.
        # Only the serialized mode uses a shutdown checkpoint and private socket.
        output = last_output_line(
            self.writer_sql(
                "SELECT * FROM "
                + self.extension_function(
                    self.writer_extension_schema, "pagestore_branch_checkpoint()"
                ),
                private=not self.online,
            )
        )
        fields = output.split("|")
        if len(fields) != 2:
            raise BranchPrepareError(f"unexpected checkpoint result: {output}")
        redo, end = fields
        if parse_lsn(redo) > parse_lsn(end):
            raise BranchPrepareError("checkpoint redo follows its flushed record end")
        return redo, end

    def archive_checkpoint(self, private: bool = True) -> str:
        output = last_output_line(
            self.writer_sql(
                "SELECT switch_lsn, pg_walfile_name(switch_lsn - 1)"
                " FROM (SELECT pg_switch_wal() AS switch_lsn) switched",
                private=private,
            )
        )
        fields = output.split("|")
        if len(fields) != 2 or not WAL_FILE_NAME.fullmatch(fields[1]):
            raise BranchPrepareError(f"unexpected WAL switch result: {output}")
        switch_lsn, wal_file = fields
        parse_lsn(switch_lsn)
        archive_done = (
            self.config.writer_data_dir
            / "pg_wal"
            / "archive_status"
            / f"{wal_file}.done"
        )
        # a checkpoint on a running public writer may already have recycled it
        wal_segment = self.config.writer_data_dir / "pg_wal" / wal_file
        self.wait_until(
            f"archive completion for {wal_file}",
            lambda: archive_done.is_file() or not wal_segment.exists(),
        )
        self.wait_until(
            f"durable pagestore WAL through {switch_lsn}",
            lambda: last_output_line(
                self.writer_sql(
                    "SELECT "
                    + self.extension_function(
                        self.writer_extension_schema, "pagestore_shipped_wal_lsn()"
                    )
                    + " >= "
                    + sql_literal(switch_lsn)
                    + "::pg_lsn",
                    private=private,
                )
            )
            == "t",
        )
        return switch_lsn

    def wal_segment_size(self) -> int:
        size = int(last_output_line(self.materializer_sql(
            "SELECT pg_size_bytes(current_setting('wal_segment_size'))")))
        if size <= 0 or size & (size - 1):
            raise BranchPrepareError(f"unexpected WAL segment size {size}")
        return size

    @staticmethod
    def segment_boundary_after(lsn: str, segment_size: int) -> str:
        """The first WAL segment boundary at or after lsn."""
        value = parse_lsn(lsn)
        value = (value + segment_size - 1) // segment_size * segment_size
        return f"{value >> 32:X}/{value & 0xFFFFFFFF:08X}"

    def require_fork_on_segment_boundary(self, fork: str) -> None:
        """A branch forked inside a WAL segment cannot restore that segment
        (neither timeline holds a complete copy), so it can never boot."""
        if parse_lsn(fork) % self.wal_segment_size() != 0:
            raise BranchPrepareError(
                f"materialized fork {fork} is not a WAL segment boundary; "
                "a branch forked inside a segment cannot restore that segment")

    def wait_materializer(self, target: str) -> None:
        self.wait_until(
            f"materializer replay through {target}",
            lambda: last_output_line(
                self.materializer_sql(
                    "SELECT COALESCE(pg_last_wal_replay_lsn(), '0/0'::pg_lsn) >= "
                    + sql_literal(target)
                    + "::pg_lsn"
                )
            )
            == "t",
        )

    def select_branch_cut(self, base: str) -> tuple[str, str, str, str]:
        # A busy writer may fill another segment while we request a pause.
        # Never round a mid-segment snapshot or reuse it with a different
        # checkpoint. Before CREATE we can resume and choose a fresh cut.
        attempts = BASE_CAPTURE_ATTEMPTS if self.online else 1
        for attempt in range(attempts):
            if self.online:
                self.journal_update("base_captured", "online_checkpoint")
                self.writer_sql("CHECKPOINT")
                redo, checkpoint_end = self.select_checkpoint()
            else:
                self.journal_update("base_captured", "stop_writer")
                self.stop_writer()
                self.journal_update(
                    "writer_stopped", None, writer_owned=self.writer_owned,
                )
                self.journal_update("writer_stopped", "start_restricted_writer")
                self.start_restricted_writer()
                self.journal_update(
                    "writer_restricted", None,
                    writer_owned=self.writer_owned,
                    restricted_writer_running=self.restricted_writer_running,
                )
                self.journal_update("writer_restricted", "open_branch_window")
                snapshot = self.open_branch_window()
                self.journal_update("window_opened", None, window_snapshot=snapshot)
                self.journal_update("window_opened", "select_checkpoint")
                redo, checkpoint_end = self.select_checkpoint()
                if parse_lsn(redo) != parse_lsn(snapshot["checkpoint_redo_lsn"]):
                    raise BranchPrepareError("writer checkpoint changed since the branch window was opened")
            if parse_lsn(base) > parse_lsn(redo):
                raise BranchPrepareError("proven SLRU base follows the selected checkpoint")
            try:
                switch_lsn, fork = self.capture_branch_cut(redo, checkpoint_end)
            except BranchPrepareError as exc:
                if not self.online or STALE_RESTARTPOINT not in str(exc) or attempt + 1 == attempts:
                    raise
            else:
                if not self.online or attempt + 1 == attempts:
                    self.require_fork_on_segment_boundary(fork)
                elif parse_lsn(fork) % self.wal_segment_size() != 0:
                    self.resume_materializer()
                    continue
                return redo, checkpoint_end, switch_lsn, fork
            self.resume_materializer()
        raise BranchPrepareError("no stable online WAL boundary")

    def capture_branch_cut(self, redo: str, checkpoint_end: str) -> tuple[str, str]:
        self.journal_update(
            "checkpoint_selected", None,
            checkpoint_redo_lsn=redo, checkpoint_end_lsn=checkpoint_end,
        )
        self.journal_update("checkpoint_selected", "archive_checkpoint")
        switch_lsn = self.archive_checkpoint(private=False) if self.online else self.archive_checkpoint()
        if parse_lsn(checkpoint_end) > parse_lsn(switch_lsn):
            raise BranchPrepareError("WAL switch did not cover the selected checkpoint")
        self.journal_update("checkpoint_archived", None, switch_lsn=switch_lsn)
        self.journal_update("checkpoint_archived", "wait_materializer")
        # The branch inherits the parent's WAL up to the fork and owns it
        # from there.  A fork inside a segment leaves that segment with
        # no complete copy on either timeline, so the branch could never
        # restore it and would fail to find its checkpoint.  The WAL
        # switch above ends the parent's segment; the materializer's
        # replay position after replaying the switch record is the next
        # segment boundary, so wait for that, not just the checkpoint.
        segment_size = self.wal_segment_size()
        boundary = self.segment_boundary_after(switch_lsn, segment_size)
        if parse_lsn(boundary) < parse_lsn(checkpoint_end):
            raise BranchPrepareError("WAL switch did not end the checkpoint's segment")
        self.wait_materializer(boundary)
        self.journal_update("checkpoint_archived", None)
        self.journal_update("checkpoint_archived", "capture_fork")
        fork = self.pause_and_capture(keep_paused=True)
        if parse_lsn(fork) < parse_lsn(checkpoint_end):
            raise BranchPrepareError("materialized fork does not cover the checkpoint")
        return switch_lsn, fork

    def prepare_branch(self, base: str, redo: str, fork: str) -> int:
        reference = ""
        if self.verify_seed_against_materializer:
            # the comparison report is a NOTICE; a role or database that
            # raised client_min_messages would otherwise hide a completed
            # comparison and make it look like an unverified fast-path reuse
            reference = (
                "SET client_min_messages = notice; "
                "SET pagestore.seed_reference_slru_dir = "
                + sql_literal(str(self.config.materializer_data_dir))
                + "; "
            )
        prefix = reference + "SET pagestore.redo_wal_from_store = on; "
        args = (
            sql_literal(str(self.config.prepared_dir))
            + f", {self.config.new_timeline}, {self.config.parent_timeline}, "
            + sql_literal(base) + "::pg_lsn, " + sql_literal(redo) + "::pg_lsn, "
            + sql_literal(fork) + "::pg_lsn, " + str(self.config.new_incarnation)
        )
        if self.online:
            self.check_online_source()
            function = self.extension_function(
                self.materializer_extension_schema, "pagestore_prepare_branch_online")
            result = last_output_line(self.materializer_sql(
                f"{prefix}SELECT * FROM {function}({args})"))
            output, target = result.split("|")
            if not (parse_lsn(self.journal["checkpoint_end_lsn"]) <= parse_lsn(target)
                    < parse_lsn(fork)) or self.journal.get("recovery_lsn", target) != target:
                raise BranchPrepareError("online branch returned an inconsistent recovery target")
            self.journal["recovery_lsn"] = target
        else:
            snapshot = self.branch_window_snapshot()
            if parse_lsn(redo) != parse_lsn(snapshot["checkpoint_redo_lsn"]):
                raise BranchPrepareError("branch window checkpoint changed before preparation")
            function = self.extension_function(
                self.writer_extension_schema, "pagestore_prepare_branch_from_window")
            output = last_output_line(self.writer_sql(
                f"{prefix}SELECT {function}({args}, "
                + sql_literal(snapshot["next_xid"]) + "::xid8, "
                + str(snapshot["prepared_count"]) + ")", private=True))
        try:
            seeded = int(output)
        except ValueError as error:
            raise BranchPrepareError(f"unexpected branch prepare result: {output}") from error
        if seeded < 0:
            raise BranchPrepareError("branch prepare returned a negative page count")
        if self.verify_seed_against_materializer and self.seed_reference_report is None:
            # Under verification the server reseeds even a directory whose
            # manifest already matches, so a missing report means the
            # comparison did not run at all; say so rather than report a
            # verified preparation.
            raise BranchPrepareError(
                "branch prepare returned no SLRU comparison report although verification "
                "against the materializer was requested"
            )
        return seeded

    def writer_is_normal(self) -> bool:
        return self.observe_writer_mode() == "normal"

    def restore_writer(self) -> None:
        if not self.writer_owned:
            return
        if self.writer_is_normal():
            self.restricted_writer_running = False
            self.writer_owned = False
            return
        if self.server_running(self.config.writer_data_dir):
            self.pg_ctl(self.config.writer_data_dir, "-m", "fast", "-w", "stop")
        self.restricted_writer_running = False
        self.pg_ctl(
            self.config.writer_data_dir,
            "-l",
            str(self.config.writer_log_file),
            "-w",
            "start",
        )
        self.writer_owned = False

    def success_restore(self, run_faults: bool = True) -> None:
        """Complete the prepared boundary with journaled, ordered transitions."""
        # Keep existing test/subclass cleanup hooks compatible; production uses
        # the finer-grained path below so each crash point has a durable state.
        if type(self).restore_services is not BranchPreparer.restore_services:
            errors = self.restore_services()
            if errors:
                raise BranchPrepareError("; ".join(errors))
            self.journal_update(
                "complete", None, pause_owned=False, retention_owned=False,
                retention_set_attempted=False,
                materializer_resumed=True, writer_restored=True,
                writer_owned=False, restricted_writer_running=False,
            )
            return
        if self.branch_retention_owned or self.branch_retention_set_attempted:
            self.journal_update("prepared", "drop_temporary_pin")
            self.release_branch_retention()
            self.journal_update(
                "prepared", None, retention_owned=False,
                retention_set_attempted=False,
            )
        if not self.journal["materializer_resumed"] or self.pause_owned:
            self.journal_update("prepared", "resume_materializer")
            state = last_output_line(
                self.materializer_sql("SELECT pg_get_wal_replay_pause_state()")
            )
            if state == "paused":
                self.resume_materializer()
            elif state != "not paused":
                raise BranchPrepareError(
                    f"cannot recover materializer from pause state {state}"
                )
            self.pause_owned = False
            self.journal_update(
                "materializer_resumed", None, pause_owned=False,
                materializer_resumed=True,
            )
        if run_faults:
            self.fault("branch_prepare.after_materializer_resume")
        if self.online:
            self.journal_update("complete", None, writer_restored=True)
            return
        self.journal_update("materializer_resumed", "restore_writer")
        self.restore_writer()
        self.journal_update(
            "writer_restored", None, writer_owned=False,
            restricted_writer_running=False, writer_restored=True,
        )
        if run_faults:
            self.fault("branch_prepare.after_writer_restore")
        self.journal_update(
            "complete", None, pause_owned=False, retention_owned=False,
            materializer_resumed=True, writer_restored=True,
            writer_owned=False, restricted_writer_running=False,
        )

    def cleanup_failed_branch(self) -> None:
        """Invalidate our unpublished directory before deleting our incarnation."""
        if self.journal is None or self.journal["state"] != "r2_cleanup":
            raise BranchPrepareError("R2 cleanup requires its durable journal state")
        intent = self.journal.get("intent")
        if intent not in {"remove_readiness", "manifest_removed", "timeline_deleting"}:
            raise BranchPrepareError("R2 cleanup journal has an invalid intent")
        if intent == "remove_readiness":
            for name in ("pagestore_branch.bootstrap", "pagestore_branch.manifest"):
                try:
                    (self.config.prepared_dir / name).unlink()
                except FileNotFoundError:
                    pass
            fd = os.open(self.config.prepared_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            self.journal_update("r2_cleanup", "manifest_removed")
            self.fault("branch_prepare.r2_manifest_removed")
        if self.journal.get("intent") == "manifest_removed":
            delete = self.extension_function(self.writer_extension_schema,
                                             "pagestore_delete_branch(")
            state = self.extension_function(self.writer_extension_schema,
                                            "pagestore_timeline_state(")
            result = last_output_line(self.writer_sql(
                "SELECT CASE WHEN incarnation IS NULL THEN 'absent' ELSE "
                + delete + f"{self.config.new_timeline}, {self.config.new_incarnation}) END "
                + "FROM " + state + f"{self.config.new_timeline})",
                private=self.restricted_writer_running))
            if result not in {"absent", "deleting", "deleted"}:
                raise BranchPrepareError(f"unexpected R2 deletion result: {result}")
            self.journal_update("r2_cleanup", "timeline_deleting")
            self.fault("branch_prepare.r2_timeline_deleting")
        self.journal_update("r2_failed", "restore_services")

    def restore_failed_branch_services(self) -> None:
        self.journal_update("r2_failed", "restore_services")
        errors = self.restore_services()
        if errors:
            raise BranchPrepareError("R2 services restoration failed: " + "; ".join(errors))
        self.journal_update("r2_failed", None, pause_owned=False, writer_owned=False,
                            restricted_writer_running=False, retention_owned=False,
                            retention_set_attempted=False, materializer_resumed=True,
                            writer_restored=True)

    def recover_journal(self) -> dict[str, Any]:
        if self.journal is None:
            raise BranchPrepareError("branch journal is not loaded")
        state = self.journal["state"]
        if state == "complete":
            self.validate_completed_materialization(self.journal["fork_lsn"])
            return dict(self.journal)
        if state == "r2_failed" and self.journal.get("intent") is None:
            raise BranchPrepareError("branch proof failed; rerun with a new incarnation and receipt path")
        self.discover_recovery_services()
        mode = self.observe_recovery_ownership()
        if state == "r2_failed":
            if self.journal.get("intent") != "restore_services":
                raise BranchPrepareError("R2 failed journal has an invalid restoration intent")
            self.restore_failed_branch_services()
            raise BranchPrepareError("branch proof failed; rerun with a new incarnation and receipt path")
        if state == "r2_cleanup" or (state == "fork_captured" and
                                     self.journal.get("intent") == "prepare_branch"):
            if state != "r2_cleanup":
                self.journal_update("r2_cleanup", "remove_readiness")
            self.cleanup_failed_branch()
            self.restore_failed_branch_services()
            raise BranchPrepareError("ambiguous branch preparation cleaned up; rerun with a new incarnation and receipt path")
        # A journal an older controller left with a fork inside a WAL segment
        # describes a branch that can never boot, whether or not its receipt
        # was already published.  Refuse to seed, publish or complete it;
        # restore the services as for any other unrecoverable journal.
        fork_lsn = self.journal.get("fork_lsn")
        if isinstance(fork_lsn, str):
            parse_lsn(fork_lsn)
            try:
                self.require_fork_on_segment_boundary(fork_lsn)
            except BranchPrepareError:
                try:
                    self.restore_ambiguous_services(mode)
                finally:
                    self.journal_update(self.journal["state"], "recovery_failed")
                raise
        if state in {
            "started", "preflight_complete", "base_captured", "writer_stopped",
            "writer_restricted", "window_opened", "checkpoint_selected", "checkpoint_archived",
        }:
            try:
                self.restore_ambiguous_services(mode)
            finally:
                # Keep the journal as the durable proof of the abandoned
                # operation, including when restoration itself is successful.
                self.journal_update(self.journal["state"], "recovery_failed")
            raise BranchPrepareError(
                f"branch journal state {state!r} has no safe exact-boundary continuation; "
                "services were restored without selecting a new checkpoint"
            )
        if state not in {
            "fork_captured", "branch_prepared", "prepared",
            "materializer_resumed", "writer_restored",
        }:
            raise BranchPrepareError(
                f"branch journal state {state!r} has no safe idempotent recovery path"
            )
        entered_state = state
        if state == "fork_captured":
            if self.journal.get("intent") not in (None, "prepare_branch"):
                raise BranchPrepareError("branch journal has a contradictory prepare intent")
            for field in (
                "base_lsn", "checkpoint_redo_lsn", "checkpoint_end_lsn",
                "switch_lsn", "fork_lsn",
            ):
                value = self.journal.get(field)
                if not isinstance(value, str):
                    raise BranchPrepareError(
                        f"branch journal is missing persisted exact boundary {field}"
                    )
                parse_lsn(value)
            archived_through = self.journal.get("archived_through_lsn")
            if archived_through is not None:
                if not isinstance(archived_through, str):
                    raise BranchPrepareError(
                        "branch journal archived coverage is invalid"
                    )
                parse_lsn(archived_through)
                if archived_through != self.journal["switch_lsn"]:
                    raise BranchPrepareError(
                        "branch journal archived coverage differs from switch boundary"
                    )
            if parse_lsn(self.journal["base_lsn"]) > parse_lsn(
                self.journal["checkpoint_redo_lsn"]
            ):
                raise BranchPrepareError("branch journal base follows checkpoint redo")
            if parse_lsn(self.journal["checkpoint_end_lsn"]) > parse_lsn(
                self.journal["switch_lsn"]
            ):
                raise BranchPrepareError("branch journal archive does not cover checkpoint")
            if parse_lsn(self.journal["fork_lsn"]) < parse_lsn(
                self.journal["checkpoint_end_lsn"]
            ):
                raise BranchPrepareError("branch journal fork does not cover checkpoint")
            seeded = self.prepare_branch(
                self.journal["base_lsn"],
                self.journal["checkpoint_redo_lsn"],
                self.journal["fork_lsn"],
            )
            self.journal_update(
                "branch_prepared", None, seeded_slru_pages=seeded,
                pause_owned=self.pause_owned, writer_owned=self.writer_owned,
                restricted_writer_running=self.restricted_writer_running,
                archived_through_lsn=self.journal["switch_lsn"],
            )
            state = "branch_prepared"
        if self.online and entered_state in ("branch_prepared", "prepared") and not self.pause_owned:
            if self.verify_seed_against_materializer:
                raise BranchPrepareError("cannot verify SLRUs after the materializer resumed")
            self.validate_recovered_materialization(self.journal["fork_lsn"], mode)
        elif entered_state in ("branch_prepared", "prepared"):
            # An older controller may have published this state without the
            # writer-side materializer proof.  Always repeat the checked API
            # before publishing or restoring services, even without optional
            # seed verification.  An unavailable upgraded signature fails
            # closed here.  At fork_captured the same call just ran above.
            seeded = self.prepare_branch(
                self.journal["base_lsn"],
                self.journal["checkpoint_redo_lsn"],
                self.journal["fork_lsn"],
            )
            self.journal_update(state, None, seeded_slru_pages=seeded)
        if state in ("materializer_resumed", "writer_restored"):
            self.validate_recovered_materialization(self.journal["fork_lsn"], mode)
        if state in ("materializer_resumed", "writer_restored") and self.verify_seed_against_materializer:
            raise BranchPrepareError(
                f"branch journal state {state!r} has resumed the materializer past the fork "
                "LSN; the seeded SLRUs cannot be verified against it now"
            )
        if state == "branch_prepared":
            if self.journal.get("intent") not in (None, "publish_prepared_receipt"):
                raise BranchPrepareError("branch journal has a contradictory prepared intent")
            self.journal_update("prepared", None)
            state = "prepared"
        self.success_restore(run_faults=False)
        return dict(self.journal or {})

    def validate_completed_materialization(self, fork: str) -> None:
        # A complete receipt can predate the checked prepare API.  Validate
        # through the surviving writer without altering the receipt/services.
        mode = self.observe_writer_mode()
        if mode not in ("normal", "restricted"):
            raise BranchPrepareError("branch materializer proof requires a reachable writer")
        private = mode == "restricted"
        self.writer_extension_schema = self.extension_schema(
            lambda sql: self.writer_sql(sql, private=private), "writer"
        )
        self.validate_recovery_writer(private=private)
        self.validate_recovered_materialization(fork, mode)

    def validate_recovered_materialization(self, fork: str, mode: str) -> None:
        # After services resume, only read the store-observed marker.  Reseeding
        # would race the materializer and the normal writer's transactions.
        parse_lsn(fork)
        if mode not in ("restricted", "normal"):
            raise BranchPrepareError("branch materializer proof requires a reachable writer")
        signature = self.extension_function(
            self.writer_extension_schema,
            "pagestore_prepare_branch_from_window(text,integer,integer,pg_lsn,pg_lsn,pg_lsn,bigint,xid8,integer)",
        )
        result = last_output_line(self.writer_sql(
            "SELECT to_regprocedure(" + sql_literal(signature) + ") IS NOT NULL"
            " AND COALESCE((SELECT materialized_wal_lsn >= "
            + sql_literal(fork) + "::pg_lsn FROM "
            + self.extension_function(self.writer_extension_schema,
                                      "pagestore_materializer_status()")
            + "), false) AND "
            + self.extension_function(self.writer_extension_schema, "pagestore_branch_snapshot_is_safe(")
            + str(self.config.new_timeline) + ", " + str(self.config.new_incarnation) + ")",
            private=mode == "restricted",
        ))
        if result != "t":
            raise BranchPrepareError(
                "recovered branch requires the checked API, a finite snapshot cap and a durable materializer marker covering its fork"
            )

    def restore_services(self) -> list[str]:
        errors: list[str] = []
        if self.branch_retention_owned or self.branch_retention_set_attempted:
            try:
                self.release_branch_retention()
            except Exception as error:
                errors.append(f"could not release branch-base retention: {error}")
        if self.pause_owned:
            try:
                self.resume_materializer()
            except Exception as error:  # continue restoring the writer
                errors.append(f"could not resume materializer: {error}")
        if self.writer_owned:
            try:
                self.restore_writer()
            except Exception as error:
                errors.append(f"could not restore normal writer: {error}")
        return errors

    @staticmethod
    def valid_record(receipt: dict[str, Any], record: str, target: int) -> bool:
        fork = parse_lsn(receipt["fork_lsn"])
        if receipt.get("shared_wal") and fork == target:
            return parse_lsn(record) == parse_lsn(receipt["recovery_lsn"])
        return fork < parse_lsn(record) < target

    def bind_shared_wal(self, receipt: dict[str, Any]) -> None:
        fork = receipt["fork_lsn"]
        end = receipt.get("target_lsn", fork)
        record = receipt.get("target_record_lsn", receipt["recovery_lsn"])
        function = self.extension_function(self.writer_extension_schema, "pagestore_share_branch_wal")
        args = [sql_literal(str(self.config.prepared_dir)), str(self.config.new_timeline),
                str(self.config.parent_timeline), str(self.config.new_incarnation),
                sql_literal(receipt["checkpoint_redo_lsn"]), sql_literal(receipt["recovery_lsn"]),
                sql_literal(fork), sql_literal(end), sql_literal(record)]
        actual = last_output_line(self.writer_sql(
            f"SET pagestore.redo_wal_from_store = on; SELECT {function}({', '.join(args)})"))
        if parse_lsn(actual) != parse_lsn(record):
            raise BranchPrepareError("shared WAL target changed")

    def capture_history(self) -> dict[str, Any]:
        # A lost reply after the seal but before publication is an exact retry.
        if not self.read_journal() and any(
                p not in (self.config.prepared_lock_file, self.config.retired_file)
                for p in self.config.prepared_dir.iterdir()):
            raise BranchPrepareError("a new history slot must be empty")
        receipt = self.execute()
        if receipt["state"] != "complete" or "target_lsn" in receipt:
            raise BranchPrepareError("history requires a completed online base")
        self.bind_shared_wal(receipt)
        self.journal = receipt
        # A writer-clock upper bound on the physical cut. Round only the
        # scheduling clock, never a user's subsecond recovery target.
        observed = last_output_line(self.writer_sql(
            """SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')"""))
        self.journal_update("complete", history_ready_at=math.ceil(time.time()),
                            history_writer_time=canonical_time(observed))
        return dict(self.journal)

    def resolve_time(self, receipt: dict[str, Any], instant: str) -> str:
        """Resolve an inclusive transaction-time cut using verified archive WAL."""
        self.writer_extension_schema = self.extension_schema(self.writer_sql, "writer")
        self.validate_recovery_writer(private=False)
        self.require_fresh_timeline()
        self.materializer_extension_schema = self.extension_schema(self.materializer_sql, "materializer")
        self.check_online_source()
        resolve = self.extension_function(self.writer_extension_schema, "pagestore_branch_lsn_at_time")
        stamp = sql_literal(instant) + "::timestamptz"
        query = (f"SELECT COALESCE({resolve}({sql_literal(receipt['recovery_lsn'])}, "
                 f"{sql_literal(receipt['fork_lsn'])}, {stamp}), '0/0'::pg_lsn)")
        result = last_output_line(self.writer_sql(query))
        if parse_lsn(result) == 0:
            # Assign an XID in its own autocommit transaction. Its COMMIT
            # proves a stop even on a writer with no later application work.
            if not self.writer_sql(f"SELECT pg_current_xact_id() WHERE clock_timestamp() > {stamp}"):
                raise BranchPrepareError("writer clock has not passed the requested timestamp")
            self.archive_checkpoint(private=False)
            result = last_output_line(self.writer_sql(query))
        if parse_lsn(result) < parse_lsn(receipt["fork_lsn"]):
            raise BranchPrepareError("archived WAL does not prove a timestamp boundary")
        return result

    @staticmethod
    def clone_key(child: Config) -> dict[str, Any]:
        return dict(timeline=child.new_timeline, incarnation=child.new_incarnation,
                    directory=str(child.prepared_dir))

    @staticmethod
    def find_clone(receipt: dict[str, Any], child: Config) -> dict[str, Any] | None:
        key = BranchPreparer.clone_key(child)
        return next((pin for pin in receipt.get("history_pending", [])
                     if all(pin.get(k) == v for k, v in key.items())), None)

    def pending_clone(self, child: Config, add: bool, *, target_time: str | None = None,
                      target_lsn: str | None = None) -> None:
        """Caller holds the source directory lock and writer authority."""
        if self.journal is None or "history_ready_at" not in self.journal:
            return
        pending = list(self.journal.get("history_pending", []))
        pin = self.find_clone(self.journal, child)
        if add and pin is None:
            key = self.clone_key(child)
            if target_time:
                key.update(target_time=target_time, target_lsn=target_lsn)
            pending.append(key)
        elif not add and pin is not None:
            pending.remove(pin)
        else:
            return
        if pending:
            self.journal_update(history_pending=pending)
        else:
            updated = dict(self.journal)
            del updated["history_pending"]
            self.write_journal(updated)

    def reuse_base(self, source: Config, existing: dict[str, Any] | None,
                   requested: str | None, *, shared: bool = False,
                   at_time: str | None = None) -> dict[str, Any]:
        """Prepare a sibling from the source's physical fork, even after it has booted."""
        base = BranchPreparer(source, online=True)
        identity = base.config_identity()
        child_fields = {"new_timeline", "new_incarnation", "prepared_dir"}
        if any(value != identity[key] for key, value in self.config_identity().items()
               if key not in child_fields):
            raise BranchPrepareError("base belongs to a different parent or service configuration")
        src, dst = source.prepared_dir.resolve(), self.config.prepared_dir.resolve()
        if (source.new_timeline == self.config.new_timeline or src == dst
                or src in dst.parents or dst in src.parents):
            raise BranchPrepareError("reusing a base requires a distinct child and disjoint directories")
        if existing:
            if existing.get("target_time") != at_time:
                raise BranchPrepareError("branch is bound to another timestamp or target mode")
            if at_time:
                requested = existing["target_lsn"]
            if shared != existing.get("shared_wal", False):
                raise BranchPrepareError("cannot change the WAL mode on retry")
            if existing.get("source_identity") != identity:
                raise BranchPrepareError("branch is bound to another base")
            if existing["state"] in {"complete", "staging_wal"}:
                result = self.stage_target(existing, requested)
                if source.receipt_file.exists():
                    with OwnerLock(source.prepared_lock_file, "source prepared artifact directory"):
                        current = self.load_journal(source.receipt_file)
                        if current and current["identity"] == identity:
                            base.journal = base.read_journal()
                            base.pending_clone(self.config, False)
                return result
        elif any(p != self.config.prepared_lock_file for p in self.config.prepared_dir.iterdir()):
            raise BranchPrepareError("reusing a base requires an empty destination directory")
        with OwnerLock(source.prepared_lock_file, "source prepared artifact directory"):
            receipt = base.read_journal()
            if (not receipt or receipt["state"] != "complete" or receipt["intent"] is not None
                    or (shared and "history_ready_at" not in receipt)):
                raise BranchPrepareError("reusable base requires a completed online receipt")
            base.journal = receipt
            if existing:
                if existing["state"] != "cloning_base" or any(
                        receipt[k] != existing[k] for k in ("checkpoint_redo_lsn", "recovery_lsn", "fork_lsn")):
                    raise BranchPrepareError("original snapshot changed during base reuse")
            else:
                # Carry only physical snapshot metadata. Never inherit a staged
                # target or the source controller's service ownership.
                existing = self.new_journal()
                for key in ("base_lsn", "checkpoint_redo_lsn", "checkpoint_end_lsn",
                            "switch_lsn", "archived_through_lsn", "fork_lsn",
                            "recovery_lsn", "seeded_slru_pages"):
                    existing[key] = receipt[key]
                existing["source_identity"] = identity
                if shared:
                    existing["shared_wal"] = True
                pin = self.find_clone(receipt, self.config)
                if pin and pin.get("target_time") != at_time:
                    raise BranchPrepareError("pending clone is bound to another timestamp or target mode")
                if at_time:
                    existing["target_time"] = at_time
                    requested = pin["target_lsn"] if pin else self.resolve_time(receipt, at_time)
            result = self.stage_target(existing, requested, base)
            base.pending_clone(self.config, False)
            return result

    def stage_target(self, existing: dict[str, Any], requested: str,
                     base: BranchPreparer | None = None) -> dict[str, Any]:
        """Bind one exact WAL record end to a completed online snapshot."""
        source = base.config if base else None
        if not re.fullmatch(r"[a-fA-F0-9]{1,8}/[a-fA-F0-9]{1,8}", requested):
            raise BranchPrepareError("expected --at-lsn X/Y")
        target = parse_lsn(requested)
        requested = f"{target >> 32:X}/{target & 0xFFFFFFFF:08X}"
        if "target_lsn" in existing and existing["target_lsn"] != requested:
            raise BranchPrepareError("branch is already bound to another target LSN")
        fork = existing["fork_lsn"]
        if "history_ready_at" in existing:
            raise BranchPrepareError("a managed history base cannot be restaged")
        if target < parse_lsn(fork) or (target == parse_lsn(fork) and not existing.get("shared_wal")):
            raise BranchPrepareError("target must follow the online fork LSN")
        first_attempt = "target_lsn" not in existing
        if first_attempt and os.path.lexists(self.config.compute_file):
            raise BranchPrepareError("cannot restage a branch bound to a compute")
        self.require_fork_on_segment_boundary(fork)
        if source:
            self.writer_extension_schema = self.extension_schema(self.writer_sql, "writer")
            self.validate_recovery_writer(private=False)
            if first_attempt:
                self.require_fresh_timeline()
        else:
            self.validate_completed_materialization(fork)
        if existing["state"] == "complete" and not first_attempt:
            return existing
        self.materializer_extension_schema = self.extension_schema(
            self.materializer_sql, "materializer")
        self.check_online_source()
        if target > parse_lsn(last_output_line(self.writer_sql(
                "SELECT pg_current_wal_flush_lsn()"))):
            raise BranchPrepareError("target exceeds flushed writer WAL")
        shipped = self.extension_function(self.writer_extension_schema,
                                          "pagestore_shipped_wal_lsn()")
        if target > parse_lsn(last_output_line(self.writer_sql("SELECT " + shipped))):
            self.archive_checkpoint(private=False)

        def stage(record: str, clone: Config | None = None) -> str:
            origin = clone or self.config
            function = self.extension_function(
                self.writer_extension_schema,
                "pagestore_clone_branch_base" if clone else "pagestore_stage_branch_wal")
            args = [sql_literal(str(origin.prepared_dir)), str(origin.new_timeline),
                    str(origin.parent_timeline), str(origin.new_incarnation),
                    sql_literal(existing["checkpoint_redo_lsn"]), sql_literal(existing["recovery_lsn"]),
                    sql_literal(fork), sql_literal(requested), sql_literal(record)]
            if clone:
                args.extend([sql_literal(str(self.config.prepared_dir)), str(self.config.new_timeline),
                             str(self.config.new_incarnation)])
            return last_output_line(self.writer_sql(
                f"SET pagestore.redo_wal_from_store = on; SELECT {function}({', '.join(args)})"))

        self.journal = existing
        if first_attempt:
            record = stage("0/0", source)
            if not self.valid_record(existing, record, target):
                raise BranchPrepareError("unexpected WAL target record")
            # A crash can strand a conservative pin. Retrying the same child
            # finishes the clone and removes it after durable publication.
            if base:
                base.pending_clone(self.config, True, target_time=existing.get("target_time"),
                                   target_lsn=requested)
            self.journal_update("cloning_base" if source else "staging_wal",
                                "clone_base" if source else "stage_wal",
                                target_lsn=requested, target_record_lsn=record)
        else:
            record = existing["target_record_lsn"]
        if source:
            if stage(record, source) != record:
                raise BranchPrepareError("cloned base WAL target changed")
            self.fault("branch_prepare.after_prepared_receipt")
            self.journal_update("staging_wal", "stage_wal")
        if self.journal.get("shared_wal"):
            self.bind_shared_wal(self.journal)
        elif stage(record) != record:
            raise BranchPrepareError("staged WAL target changed")
        self.fault("branch_prepare.before_prepared_receipt")
        self.journal_update("complete")
        return dict(self.journal)

    def execute(self, at_lsn: str | None = None,
                source: Config | None = None) -> dict[str, Any]:
        existing = self.read_journal()
        if source:
            if not self.online or not at_lsn or self.verify_seed_against_materializer:
                raise BranchPrepareError("--from-base requires --at-lsn without seed verification")
            return self.reuse_base(source, existing, at_lsn)
        if existing and "target_time" in existing:
            raise BranchPrepareError("retry with the original --history and --at-time")
        if existing and existing["state"] == "cloning_base":
            raise BranchPrepareError("retry with the original --from-base and --at-lsn")
        if at_lsn is not None:
            if (not self.online or not existing or existing["state"] not in {"complete", "staging_wal"}
                    or self.verify_seed_against_materializer):
                raise BranchPrepareError("--at-lsn requires a completed --online preparation")
            return self.stage_target(existing, at_lsn)
        if existing and "target_lsn" in existing:
            raise BranchPrepareError("retry with the same --at-lsn")
        if existing is not None:
            if existing.get("state") == "complete":
                if self.verify_seed_against_materializer:
                    # nothing left to verify against: the materializer was
                    # resumed past the fork LSN when this journal completed
                    raise BranchPrepareError(
                        "the prepared branch is already complete and its materializer "
                        "resumed; its SLRUs cannot be verified against the materializer now"
                    )
                # a receipt an older controller completed may describe a
                # branch forked inside a WAL segment, which cannot boot
                fork_lsn = existing.get("fork_lsn")
                if not isinstance(fork_lsn, str):
                    raise BranchPrepareError("completed branch receipt has no fork LSN")
                self.require_fork_on_segment_boundary(fork_lsn)
                self.validate_completed_materialization(fork_lsn)
                return existing
            self.journal = existing
            self.restore_ownership_from_journal()
            return self.recover_journal()
        self.journal = self.new_journal()
        self.write_journal()
        failure: BaseException | None = None
        try:
            self.journal_update("started", "preflight")
            self.preflight()
            self.journal_update(
                "preflight_complete", None,
                retention_generation=self.branch_retention_generation,
            )
            self.journal_update("preflight_complete", "capture_base")
            base = self.capture_and_pin_base()
            self.journal_update(
                "base_captured", None, base_lsn=base,
                retention_generation=self.branch_retention_generation,
                retention_owned=self.branch_retention_owned,
                retention_set_attempted=self.branch_retention_set_attempted,
                materializer_resumed=True,
            )
            redo, checkpoint_end, switch_lsn, fork = self.select_branch_cut(base)
            self.journal_update(
                "fork_captured", None, fork_lsn=fork, pause_owned=self.pause_owned,
                archived_through_lsn=switch_lsn, materializer_resumed=False,
            )
            self.journal_update("fork_captured", "prepare_branch")
            seeded = self.prepare_branch(base, redo, fork)
            self.journal_update(
                "branch_prepared", None, base_lsn=base,
                checkpoint_redo_lsn=redo, checkpoint_end_lsn=checkpoint_end,
                switch_lsn=switch_lsn, archived_through_lsn=switch_lsn,
                fork_lsn=fork, seeded_slru_pages=seeded,
                pause_owned=self.pause_owned, writer_owned=self.writer_owned,
                restricted_writer_running=self.restricted_writer_running,
                retention_owned=self.branch_retention_owned,
                retention_set_attempted=self.branch_retention_set_attempted,
            )
            self.fault("branch_prepare.before_prepared_receipt")
            self.journal_update("branch_prepared", "publish_prepared_receipt")
            self.journal_update("prepared", None)
            self.fault("branch_prepare.after_prepared_receipt")
            self.success_restore()
        except BaseException as error:
            failure = error

        if failure is not None and self.journal is not None and (
            self.journal["state"] == "fork_captured" and
            self.journal.get("intent") == "prepare_branch"
        ):
            try:
                self.journal_update("r2_cleanup", "remove_readiness")
                self.cleanup_failed_branch()
                self.restore_failed_branch_services()
            except BaseException as cleanup_error:
                failure = BranchPrepareError(f"{failure}; R2 cleanup failed: {cleanup_error}")

        preserve_prepare_fence = (
            self.journal is not None
            and (self.journal["state"] in {"r2_cleanup", "r2_failed"}
                 or self.journal.get("intent") in {
                     "prepare_branch", "publish_prepared_receipt",
                 })
        )
        cleanup_errors = (
            []
            if (
                self.journal is not None
                and (
                    self.journal.get("state") == "complete"
                    or preserve_prepare_fence
                )
            )
            else self.restore_services()
        )
        if failure is not None:
            detail = f"; cleanup also failed: {'; '.join(cleanup_errors)}" if cleanup_errors else ""
            # Once prepare_branch returned, the journal is the recovery proof
            # and must survive even if best-effort cleanup happened to work.
            # Only an operation that never crossed the prepared boundary may
            # remove its temporary journal.
            prepared_boundary = self.journal is not None and self.journal.get(
                "state"
            ) in {
                "branch_prepared", "prepared", "materializer_resumed",
                "writer_restored", "complete", "r2_failed",
            }
            if not cleanup_errors and not prepared_boundary and not preserve_prepare_fence:
                try:
                    self.config.receipt_file.unlink()
                except FileNotFoundError:
                    pass
            if isinstance(failure, (KeyboardInterrupt, CancelledError)):
                raise failure
            if preserve_prepare_fence:
                if self.journal["state"] == "r2_failed" and self.journal.get("intent") is None:
                    detail += "; failed-operation journal retained; rerun with a new incarnation and receipt path"
                else:
                    detail += "; recovery journal retained and services remain fenced"
            raise BranchPrepareError(f"{failure}{detail}") from failure
        if cleanup_errors:
            raise BranchPrepareError("; ".join(cleanup_errors))
        if self.journal is None or self.journal.get("state") != "complete":
            raise BranchPrepareError("branch journal did not reach complete state")
        return dict(self.journal)


class OnlineCompute:
    """Publish a fresh local compute exactly once under the prepared-directory lock."""

    def __init__(self, base: BranchPreparer, root: Path) -> None:
        self.base = base
        self.config = base.config
        self.bin = self.config.pg_ctl.parent
        if not root.is_absolute() or root.resolve() != root or not root.parent.is_dir():
            raise ConfigError("use an absolute compute path under an existing real directory")
        if not all(SAFE_POSTGRES_OPTION_PATH.fullmatch(str(p)) for p in (root, self.bin)):
            raise ConfigError("unsafe compute or PostgreSQL program path")
        for path in (self.config.prepared_dir, self.config.writer_data_dir,
                     self.config.materializer_data_dir, self.config.retention_authority_dir,
                     self.config.private_socket_dir):
            if root == path.resolve() or root in path.resolve().parents or path.resolve() in root.parents:
                raise ConfigError("compute directory must be disjoint from controller and parent paths")
        self.root = root
        self.data = root / "data"
        self.socket = root / "socket"
        if len(os.fsencode(self.socket / ".s.PGSQL.5432")) >= 104:
            raise ConfigError("compute path is too long for a private Unix socket")
        if os.path.lexists(root) and not os.path.lexists(self.config.compute_file):
            raise ConfigError("a new compute requires an unused destination")

    @staticmethod
    def read_binding(path: Path) -> dict[str, Any]:
        if not stat.S_ISREG(path.lstat().st_mode):
            raise BranchPrepareError("compute binding must be a regular file")
        value = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(value, dict) or value.get("crc32") != artifact_schema.artifact_crc(value):
            raise BranchPrepareError("invalid compute binding checksum")
        if (not isinstance(value.get("system_id"), str)
                or not re.fullmatch(r"[0-9]{1,20}", value["system_id"])):
            raise BranchPrepareError("invalid compute system identifier")
        return value

    @staticmethod
    def bind(path: Path, identity: dict[str, Any], state: str) -> None:
        binding = dict(identity, state=state)
        atomic_write_json(path, dict(binding, crc32=artifact_schema.artifact_crc(binding)))

    def writer_settings(self, receipt: dict[str, Any]) -> dict[str, Any]:
        self.base.validate_completed_materialization(receipt["fork_lsn"])
        settings = json.loads(last_output_line(self.base.writer_sql(
            """SELECT json_build_object(
                'shm', COALESCE(NULLIF(current_setting('pagestore.endpoint', true), ''),
                                current_setting('pagestore.localsvc_shm')),
                'system_id', (pg_control_system()).system_identifier::text,
                'segsize', pg_size_bytes(current_setting('wal_segment_size')),
                'track_commit_timestamp', current_setting('track_commit_timestamp'),
                'max_connections', current_setting('max_connections')::integer,
                'max_worker_processes', current_setting('max_worker_processes')::integer,
                'max_wal_senders', current_setting('max_wal_senders')::integer,
                'max_locks_per_transaction', current_setting('max_locks_per_transaction')::integer)
               WHERE NOT pg_is_in_recovery() AND current_setting('data_directory') = """
            + sql_literal(str(self.config.writer_data_dir)))))
        if (not is_valid_endpoint(settings.get("shm"))
                or not isinstance(settings.get("system_id"), str)
                or not settings["system_id"].isdigit()
                or settings["track_commit_timestamp"] not in ("on", "off")
                or parse_lsn(receipt["fork_lsn"]) % settings["segsize"]):
            raise BranchPrepareError("invalid online bootstrap settings")
        return settings

    def install(self, staging: Path, receipt: dict[str, Any], settings: dict[str, Any]) -> None:
        cfg = self.config
        data = staging / "data"
        (staging / "socket").mkdir(mode=0o700)
        for path in (data, staging / "scratch"):
            self.base.command([str(self.bin / "initdb"), "-D", str(path), "-U", cfg.user,
                               "--auth-local=trust", "--auth-host=reject",
                               f"--wal-segsize={settings['segsize'] // (1024 * 1024)}"])
        common = ["--shm", settings["shm"], "--timeline", str(cfg.new_timeline),
                  "--incarnation", str(cfg.new_incarnation)]
        self.base.command([str(self.bin / "pagestore_control_restore"), *common,
                           "--lsn", receipt["checkpoint_redo_lsn"], "--archive-bootstrap", str(data)])
        # Only the unrelated segments of this fresh, private initdb may be removed.
        for path in (data / "pg_wal").iterdir():
            if WAL_FILE_NAME.fullmatch(path.name):
                path.unlink()
        install = self.base.extension_function(self.base.writer_extension_schema,
                                                "pagestore_install_prepared_branch_bootstrap")
        args = [sql_literal(str(cfg.prepared_dir)), sql_literal(str(data)),
                str(cfg.new_timeline), str(cfg.parent_timeline),
                *(sql_literal(receipt[k]) for k in ("checkpoint_redo_lsn", "recovery_lsn", "fork_lsn"))]
        self.base.writer_sql(f"SELECT {install}({', '.join(args)})")
        restore = [str(self.bin / "pagestore_walrestore"), *common, "--segsize", str(settings["segsize"])]
        if "target_lsn" in receipt:
            restore.extend(["--end-lsn", receipt["target_lsn"]])
        target = receipt.get("target_record_lsn", receipt["recovery_lsn"])
        with (data / "postgresql.conf").open("a", encoding="utf-8") as conf:
            conf.write(f"""
shared_preload_libraries = 'pagestore'
pagestore.backend = 'localsvc'
pagestore.endpoint = '{settings["shm"]}'
pagestore.route_all = on
pagestore.timeline = {cfg.new_timeline}
pagestore.walredo_datadir = '{self.root / "scratch"}'
io_method = sync
archive_mode = off
listen_addresses = ''
port = 5432
unix_socket_directories = '{self.socket}'
unix_socket_permissions = 0700
restore_command = '{' '.join(restore)} %f %p'
recovery_target_lsn = '{target}'
recovery_target_inclusive = on
recovery_target_action = 'promote'
""")
            for name in ("track_commit_timestamp", "max_connections", "max_worker_processes",
                         "max_wal_senders", "max_locks_per_transaction"):
                conf.write(f"{name} = {settings[name]}\n")
        (data / "recovery.signal").touch()
        self.base.command([str(self.bin / "initdb"), "--sync-only", "-D", str(data)])

    def start(self) -> dict[str, Any]:
        receipt = self.base.read_journal()
        if (not self.base.online or not receipt or receipt["state"] != "complete"
                or receipt["intent"] or "history_ready_at" in receipt):
            raise BranchPrepareError("start requires a complete online child outside the history pool")
        for key in ("checkpoint_redo_lsn", "recovery_lsn", "fork_lsn", "target_lsn", "target_record_lsn"):
            if key in receipt and (not isinstance(receipt[key], str) or
                                   not re.fullmatch(r"[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}", receipt[key])):
                raise BranchPrepareError("invalid boot LSN")
        cfg = self.config
        identity = dict(schema=1, root=str(self.root), identity=self.base.config_identity(),
                        receipt_crc32=receipt["crc32"])
        claim = cfg.compute_file
        binding = self.read_binding(claim) if os.path.lexists(claim) else None
        if binding:
            if (any(binding.get(k) != v for k, v in identity.items())
                    or binding.get("state") not in ("publishing", "published")):
                raise BranchPrepareError("branch is bound to another compute or recovery point")
            identity["system_id"] = binding["system_id"]
        if not os.path.lexists(self.root):
            if binding and binding["state"] == "published":
                raise BranchPrepareError("published compute is missing, refusing to recreate a writable branch")
            settings = self.writer_settings(receipt)
            if binding and identity["system_id"] != settings["system_id"]:
                raise BranchPrepareError("writer identity changed during installation")
            identity["system_id"] = settings["system_id"]
            with tempfile.TemporaryDirectory(prefix=".branch-", dir=self.root.parent) as tmp:
                staging = Path(tmp)
                self.install(staging, receipt, settings)
                self.bind(staging / "compute.json", identity, "published")
                self.bind(claim, identity, "publishing")
                if os.path.lexists(self.root):
                    raise BranchPrepareError("compute destination appeared during installation")
                os.rename(staging, self.root)
        elif not binding:
            raise BranchPrepareError("refusing to adopt an existing compute directory")
        for path in (self.root, self.data, self.socket, self.root / "scratch"):
            info = path.lstat()
            if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid()
                    or stat.S_IMODE(info.st_mode) != 0o700):
                raise BranchPrepareError(f"invalid private compute directory {path}")
        installed = self.read_binding(self.root / "compute.json")
        if {k: v for k, v in installed.items() if k != "crc32"} != dict(identity, state="published"):
            raise BranchPrepareError("compute identity differs from branch receipt")
        if not binding or binding["state"] == "publishing":
            parent_fd = os.open(self.root.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(parent_fd)
            finally:
                os.close(parent_fd)
            self.bind(claim, identity, "published")
        if not self.base.server_running(self.data):
            self.base.pg_ctl(self.data, "-l", str(self.root / "postgres.log"), "-w", "start")

        def ready() -> bool:
            return self.base.psql(str(self.socket), 5432,
                "SELECT NOT pg_is_in_recovery() AND NOT current_setting('transaction_read_only')::boolean"
                " AND current_setting('pagestore.route_all')::boolean"
                f" AND current_setting('pagestore.timeline')::integer = {cfg.new_timeline}"
                " AND current_setting('data_directory') = " + sql_literal(str(self.data))
                + " AND (pg_control_system()).system_identifier::text = "
                + sql_literal(identity["system_id"])) == "t"

        self.base.wait_until("writable branch promotion", ready)
        return dict(data_dir=str(self.data), host=str(self.socket), port=5432,
                    database=cfg.database, user=cfg.user, timeline=cfg.new_timeline,
                    incarnation=cfg.new_incarnation, target_lsn=receipt.get("target_lsn", receipt["fork_lsn"]))


@dataclass(frozen=True)
class History:
    """An explicit pool of snapshot timelines. Each receipt is its own catalog entry."""
    template: Config
    interval: int
    timelines: tuple[int, ...]
    retention_seconds: int | None = None
    wal_interval_bytes: int | None = None

    @classmethod
    def load(cls, path: Path) -> History:
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as error:
            raise ConfigError(f"cannot load history configuration: {error}") from error
        if (not isinstance(value, dict)
                or set(value) - {"retention_seconds", "wal_interval_bytes"} !=
                   {"schema", "template", "interval_seconds", "timelines"}
                or ("wal_interval_bytes" in value and
                    (type(value["wal_interval_bytes"]) is not int or
                     not 0 < value["wal_interval_bytes"] < 1 << 64))
                or ("retention_seconds" in value and
                    (type(value["retention_seconds"]) is not int or value["retention_seconds"] < 1
                     or not isinstance(value["timelines"], list) or len(value["timelines"]) < 2))
                or type(value["schema"]) is not int or value["schema"] != 1
                or not isinstance(value["template"], str) or not value["template"]
                or type(value["interval_seconds"]) is not int or value["interval_seconds"] < 1
                or not isinstance(value["timelines"], list) or not value["timelines"]
                or any(type(t) is not int or not 1 <= t <= 1023 for t in value["timelines"])
                or len(set(value["timelines"])) != len(value["timelines"])):
            raise ConfigError("invalid history configuration")
        template = Config.load(path.parent / value["template"])
        if template.parent_timeline in value["timelines"]:
            raise ConfigError("history pool must exclude its parent")
        return cls(template, value["interval_seconds"], tuple(value["timelines"]),
                   value.get("retention_seconds"), value.get("wal_interval_bytes"))

    def bases(self):
        for timeline in self.timelines:
            directory = self.template.prepared_dir / f"snapshot-{timeline}"
            if directory.is_symlink():
                raise ConfigError("history snapshot directory cannot be a symlink")
            config = replace(self.template, new_timeline=timeline, prepared_dir=directory)
            retired = BranchPreparer.load_journal(config.retired_file)
            if retired:
                token = retired["identity"].get("new_incarnation") if isinstance(retired["identity"], dict) else None
                if (type(token) is not int or not config.new_incarnation <= token < (1 << 63) - 1
                        or retired["operation"] != ONLINE_OPERATION or retired["state"] != "complete"
                        or "history_ready_at" not in retired or retired["intent"] != "retire_history"
                        or retired["identity"] != BranchPreparer(
                            replace(config, new_incarnation=token), online=True).config_identity()):
                    raise BranchPrepareError("invalid retired snapshot identity")
                config = replace(config, new_incarnation=token + 1)
            yield config

    def choose(self, child: BranchPreparer, target: str | None, at_time: str | None = None) -> Config:
        # Bind retries to the durable choice even if a newer base was captured.
        prior = child.read_journal()
        if child.config.new_timeline in self.timelines:
            raise BranchPrepareError("child timeline is reserved for history")
        root = self.template.prepared_dir.resolve()
        dest = child.config.prepared_dir.resolve()
        if root == dest or root in dest.parents or dest in root.parents:
            raise BranchPrepareError("child directory must be disjoint from the history pool")
        if not at_time and not re.fullmatch(r"[a-fA-F0-9]{1,8}/[a-fA-F0-9]{1,8}", target or ""):
            raise BranchPrepareError("expected --at-lsn X/Y")
        candidates = []
        for config in self.bases():
            base = BranchPreparer(config, online=True)
            if prior:
                # A published sibling has its own WAL dependency. A receipt
                # retry needs only the identity of the original incarnation.
                if prior["state"] == "complete" and prior.get("shared_wal"):
                    token = prior["source_identity"].get("new_incarnation")
                    if type(token) is int and 0 < token < config.new_incarnation:
                        config = replace(config, new_incarnation=token)
                        base = BranchPreparer(config, online=True)
                if prior.get("source_identity") == base.config_identity():
                    return config
                continue
            receipt = base.read_journal()
            if not receipt or "history_ready_at" not in receipt or receipt["intent"]:
                continue
            # The source pin is published just before the destination
            # journal. A lost write between the two must not strand the pin.
            if child.find_clone(receipt, child.config):
                return config
            fork = parse_lsn(receipt["fork_lsn"])
            if at_time:
                # Legacy receipts have only the local completion second,
                # rounded upward on the same host as the writer.
                observed = receipt.get("history_writer_time")
                if not observed:
                    completed = datetime.fromtimestamp(receipt["history_ready_at"], timezone.utc)
                    observed = completed.isoformat(timespec="microseconds").replace("+00:00", "Z")
                if observed > at_time:
                    continue
            elif fork > parse_lsn(target):
                continue
            candidates.append((fork, config.new_timeline, config))
        if prior:
            raise BranchPrepareError("original snapshot is absent from the history pool")
        if candidates:
            schema = child.extension_schema(child.writer_sql, "writer")
            state = child.extension_function(schema, "pagestore_timeline_state")
            for _, _, config in sorted(candidates, reverse=True):
                if last_output_line(child.writer_sql(
                        f"SELECT COALESCE(state = 'live' AND incarnation = {config.new_incarnation}, false) "
                        f"FROM {state}({config.new_timeline})")) == "t":
                    return config
        kind = "timestamp" if at_time else "LSN"
        raise BranchPrepareError(f"no live history snapshot at or before the requested {kind}")

    @staticmethod
    def bundle_paths(config: Config) -> tuple[list[Path], list[Path]]:
        # Only clean the prepared SLRU layout. Never recursively remove an
        # arbitrary directory, follow links, or touch a compute's PGDATA.
        root = config.prepared_dir
        files = []
        directories = []

        def inspect(directory: Path) -> None:
            for path in directory.iterdir():
                relative = str(path.relative_to(root))
                if path.is_symlink() or path.stat().st_dev != root.stat().st_dev:
                    raise BranchPrepareError(f"unsafe history artifact: {path}")
                if path.is_dir() and relative in {"pg_multixact", "pg_multixact/offsets",
                                                  "pg_multixact/members", "pg_xact", "pg_commit_ts"}:
                    inspect(path)
                    directories.append(path)
                elif path.is_file() and (relative in {"pagestore_branch.manifest", "pagestore_branch.bootstrap"}
                                         or re.fullmatch(r"(pg_xact|pg_commit_ts|pg_multixact/(offsets|members))/[0-9A-F]{4,16}", relative)):
                    files.append(path)
                elif not path.is_file() or path not in (config.receipt_file, config.prepared_lock_file,
                                                         config.retired_file):
                    raise BranchPrepareError(f"unexpected history artifact: {path}")

        inspect(root)
        return files, directories

    @staticmethod
    def remove_bundle(config: Config) -> None:
        root = config.prepared_dir
        files, directories = History.bundle_paths(config)
        for path in files:
            path.unlink()
        for path in directories:
            path.rmdir()
        # Keep one checksummed predecessor per slot. The atomic rename
        # publishes the next incarnation only after the old files are gone.
        fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(fd)
            os.replace(config.receipt_file, config.retired_file)
            os.fsync(fd)
        finally:
            os.close(fd)

    @staticmethod
    def snapshot_state(base: BranchPreparer) -> str:
        state = base.extension_function(base.writer_extension_schema, "pagestore_timeline_state")
        result = last_output_line(base.writer_sql(
            f"SELECT state FROM {state}({base.config.new_timeline}) "
            f"WHERE incarnation = {base.config.new_incarnation}"))
        if result not in ("live", "deleting", "deleted"):
            raise BranchPrepareError("invalid snapshot timeline state")
        return result

    def retire(self, base: BranchPreparer) -> bool:
        config = base.config
        with OwnerLock(config.prepared_lock_file, "history directory"):
            receipt = base.read_journal()
            if not receipt or receipt != base.journal or receipt.get("history_pending"):
                return False
            state = self.snapshot_state(base)
            if state == "live":
                self.bundle_paths(config)
                base.journal_update(intent="retire_history")
                retire = base.extension_function(base.writer_extension_schema,
                                                 "pagestore_retire_history_snapshot")
                args = [sql_literal(str(config.prepared_dir)), str(config.new_timeline),
                        str(config.parent_timeline), str(config.new_incarnation),
                        sql_literal(receipt["checkpoint_redo_lsn"]), sql_literal(receipt["recovery_lsn"]),
                        sql_literal(receipt["fork_lsn"])]
                result = last_output_line(base.writer_sql(f"SELECT {retire}({', '.join(args)})"))
                if result == "f":
                    base.journal_update(intent=None)
                    return False
                if result != "t":
                    raise BranchPrepareError("unexpected snapshot retirement result")
            elif receipt["intent"] != "retire_history":
                raise BranchPrepareError("snapshot was deleted outside history management")
            if state != "deleted":
                base.wait_until("snapshot deletion", lambda: self.snapshot_state(base) == "deleted")
            self.remove_bundle(config)
            return True

    def prune_locked(self) -> list[int]:
        # An interrupted retirement still needs reconciliation when the
        # operator widens or disables the policy before the next capture.
        cutoff = (math.floor(time.time()) - self.retention_seconds
                  if self.retention_seconds is not None else None)
        eligible = []
        retiring = []
        for config in self.bases():
            base = BranchPreparer(config, online=True)
            receipt = base.read_journal()
            if not receipt or "history_ready_at" not in receipt:
                continue
            base.journal = receipt
            if receipt["intent"] == "retire_history":
                retiring.append(base)
            elif cutoff is not None and receipt["history_ready_at"] <= cutoff:
                eligible.append((parse_lsn(receipt["fork_lsn"]), config.new_timeline, base))
        if not retiring and len(eligible) < 2:
            return []
        writer = BranchPreparer(self.template, online=True)
        writer.validate_recovery_writer(private=False)
        if last_output_line(writer.writer_sql("SHOW data_directory")) != str(self.template.writer_data_dir):
            raise BranchPrepareError("history retention requires the configured writer data directory")
        schema = writer.extension_schema(writer.writer_sql, "writer")
        retired = []
        for base in retiring:
            base.writer_extension_schema = schema
            with OwnerLock(base.config.prepared_lock_file, "history directory"):
                if base.read_journal() != base.journal:
                    raise BranchPrepareError("snapshot changed during retirement recovery")
                if self.snapshot_state(base) == "live":
                    # The prior request did not take effect. Reconsider even
                    # the sole remaining anchor under the current policy.
                    base.journal_update(intent=None)
                    if cutoff is not None and base.journal["history_ready_at"] <= cutoff:
                        eligible.append((parse_lsn(base.journal["fork_lsn"]), base.config.new_timeline, base))
                    continue
            if self.retire(base):
                retired.append(base.config.new_timeline)
        if len(eligible) < 2:
            return retired
        # A restore at the start of the window can require a strictly
        # older snapshot. Prove the newest such base before retiring any.
        eligible.sort()
        anchor = eligible[-1][2]
        anchor.writer_extension_schema = schema
        if anchor.journal["intent"] or self.snapshot_state(anchor) != "live":
            raise BranchPrepareError("no live snapshot covering the retention boundary")
        anchor.bind_shared_wal(anchor.journal)
        for _, timeline, base in eligible[:-1]:
            base.writer_extension_schema = schema
            if self.retire(base):
                retired.append(timeline)
        return retired

    def prune(self) -> list[int]:
        with OwnerLock(self.template.lock_file, "branch prepare"), self.template.materializer_window(True):
            return self.prune_locked()

    def next_capture(self) -> tuple[Config | None, int, int]:
        available = None
        latest = 0
        latest_fork = 0
        for config in self.bases():
            receipt = BranchPreparer(config, online=True).read_journal()
            if not receipt:
                available = available or config
            elif "history_ready_at" in receipt:
                latest = max(latest, receipt["history_ready_at"])
                latest_fork = max(latest_fork, parse_lsn(receipt["fork_lsn"]))
            else:
                # Finish the interrupted operation before moving to another slot.
                return config, 0, 0
        return available, latest + self.interval if latest else 0, latest_fork

    def capture_delay(self, due: int, latest_fork: int) -> float:
        # WAL activity can bring a capture forward. Use the physical fork
        # so the WAL switches required to create it do not count again.
        now = time.time()
        delay = min(due, now + 86400) - now
        if delay <= 0 or self.wal_interval_bytes is None:
            return delay
        writer = BranchPreparer(self.template, online=True)
        flush = last_output_line(writer.writer_sql(
            "SELECT pg_current_wal_flush_lsn() WHERE NOT pg_is_in_recovery()"
            " AND current_setting('pagestore.timeline')::integer = "
            + str(self.template.parent_timeline)
            + " AND current_setting('data_directory') = "
            + sql_literal(str(self.template.writer_data_dir))))
        if not re.fullmatch(r"[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}", flush):
            raise BranchPrepareError("invalid writer WAL position for history capture")
        if parse_lsn(flush) - latest_fork >= self.wal_interval_bytes:
            return 0
        return min(delay, 1.0)

    def capture_due(self, watch: bool) -> float | None:
        with OwnerLock(self.template.lock_file, "branch prepare"), self.template.materializer_window(True):
            self.prune_locked()
            config, due, latest_fork = self.next_capture()
            if not config:
                if watch and self.retention_seconds is not None:
                    return min(self.interval, 60)
                if watch:
                    print("history pool exhausted", file=sys.stderr)
                    return None
                raise BranchPrepareError("history pool exhausted")
            delay = self.capture_delay(due, latest_fork) if watch else 0
            if delay > 0:
                return delay
            config.prepared_dir.mkdir(mode=0o700, exist_ok=True)
            with OwnerLock(config.prepared_lock_file, "history directory"):
                receipt = BranchPreparer(config, online=True).capture_history()
                print(json.dumps(receipt, sort_keys=True), flush=True)
            return 0 if watch else None

    def run(self, watch: bool) -> None:
        # Release all service locks between snapshots, including during sleep.
        while True:
            try:
                delay = self.capture_due(watch)
            except OwnershipError as error:
                if not watch:
                    raise
                print(f"history capture deferred: {error}", file=sys.stderr)
                delay = min(self.interval, 30)
            if delay is None:
                return
            if delay > 0:
                time.sleep(delay)


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--history", type=Path, help="select a retained snapshot from this history pool")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--snapshot", action="store_true", help="capture one history snapshot now")
    mode.add_argument("--watch", action="store_true", help="capture periodically and apply configured retention")
    mode.add_argument("--prune", action="store_true", help="retire expired snapshots without capturing")
    parser.add_argument("--check-config", action="store_true")
    parser.add_argument("--from-base", type=Path, metavar="SOURCE_CONFIG",
                        help="reuse a completed online snapshot on a new timeline with --at-lsn")
    target = parser.add_mutually_exclusive_group()
    target.add_argument("--at-time", help="inclusive timestamp with UTC offset, requires --history")
    target.add_argument("--at-lsn",
                        help="stage WAL through a record end on an unused completed online branch")
    parser.add_argument("--online", action="store_true",
                        help="leave the WAL-only writer running and prepare on the paused materializer")
    parser.add_argument("--start-branch", type=Path, metavar="DIR",
                        help="install and start an online child, or resume its existing private compute")
    parser.add_argument(
        "--verify-seed-against-materializer", action="store_true",
        help="compare every seeded SLRU page with the materializer's, which recovery "
             "produced for the same interval; a mismatch fails the preparation",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv or sys.argv[1:])
    try:
        def cancel(signum: int, _frame: object) -> None:
            raise CancelledError(f"received signal {signum}")

        signal.signal(signal.SIGINT, cancel)
        signal.signal(signal.SIGTERM, cancel)
        history = History.load(args.history) if args.history else None
        instant = canonical_time(args.at_time) if args.at_time is not None else None
        if instant and not history:
            raise ConfigError("--at-time requires --history")
        if args.snapshot or args.watch or args.prune:
            if (not history or args.config or args.at_lsn or instant or args.from_base or args.online or args.start_branch
                    or args.verify_seed_against_materializer):
                raise ConfigError("use --history PATH with --snapshot, --watch or --prune alone")
            if args.prune and history.retention_seconds is None:
                raise ConfigError("--prune requires retention_seconds")
            if args.check_config:
                print("ok")
            elif args.prune:
                print(json.dumps({"retired": history.prune()}))
            else:
                history.run(args.watch)
            return 0
        if not args.config or (history and (args.from_base or not (args.at_lsn or instant) or args.online
                                             or args.verify_seed_against_materializer)):
            raise ConfigError("provide --config and use --history with --at-lsn or --at-time")
        config = Config.load(args.config)
        source = Config.load(args.from_base) if args.from_base else None
        if source and not args.at_lsn:
            raise BranchPrepareError("--from-base requires --at-lsn")
        prepare = args.online or args.at_lsn is not None or instant is not None
        preparer = BranchPreparer(config, args.verify_seed_against_materializer,
                                  online=prepare or args.start_branch is not None)
        compute = OnlineCompute(preparer, args.start_branch) if args.start_branch else None
        if compute and not prepare and args.verify_seed_against_materializer:
            raise ConfigError("seed verification requires preparation")
        if args.check_config:
            print("ok")
            return 0
        with OwnerLock(config.prepared_lock_file, "prepared artifact directory"):
            if not compute or prepare:
                with OwnerLock(config.lock_file, "branch prepare"), config.materializer_window(prepare):
                    if history:
                        selected = history.choose(preparer, args.at_lsn, instant)
                        receipt = preparer.reuse_base(selected, preparer.read_journal(),
                                                      args.at_lsn, shared=True, at_time=instant)
                    else:
                        receipt = preparer.execute(args.at_lsn, source)
            # Installation and promotion need only the durable receipt.
            print(json.dumps(compute.start() if compute else receipt, sort_keys=True))
            return 0
    except OwnershipError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return EX_TEMPFAIL
    except ConfigError as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return EX_CONFIG
    except (BranchPrepareError, OSError, ValueError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
