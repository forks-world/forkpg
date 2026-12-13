"""Local exclusion for materializer maintenance and branch preparation."""

from __future__ import annotations

import fcntl
import os
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator


class OwnershipError(RuntimeError):
    pass


class MaintenanceBusy(OwnershipError):
    pass


class OwnerLock:
    def __init__(self, path: Path, owner_name: str | None = None, *, shared: bool = False) -> None:
        self.path = path
        self.owner_name = owner_name
        self.shared = shared
        self.fd = -1

    def acquire(self) -> None:
        self.fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            mode = fcntl.LOCK_SH if self.shared else fcntl.LOCK_EX
            fcntl.flock(self.fd, mode | fcntl.LOCK_NB)
            if self.owner_name and not self.shared:
                self._write(f"pid={os.getpid()}\noperation=branch_prepare\n")
        except BlockingIOError as error:
            self.close()
            name = self.owner_name or "materializer supervisor"
            raise OwnershipError(f"another {name} owns {self.path}") from error
        except BaseException:
            self.close()
            raise

    def _write(self, payload: str) -> None:
        os.ftruncate(self.fd, 0)
        os.lseek(self.fd, 0, os.SEEK_SET)
        os.write(self.fd, payload.encode())
        os.fsync(self.fd)

    def publish_owner(self, pid: int, epoch: int) -> None:
        self._write(f"pid={pid}\nepoch={epoch}\n")

    def close(self) -> None:
        if self.fd >= 0:
            os.close(self.fd)
            self.fd = -1

    def __enter__(self) -> OwnerLock:
        self.acquire()
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


@contextmanager
def supervisor_ownership(authority: Path, worker: Path) -> Iterator[OwnerLock]:
    # Old supervisors and serialized controllers take the original locks
    # exclusively. Keep them out even while the new supervisor sleeps.
    # Separate instance locks fence a second supervisor on either identity.
    with OwnerLock(authority, shared=True), OwnerLock(worker, shared=True) as owner, \
            OwnerLock(authority.with_suffix(".instance")), OwnerLock(worker.with_suffix(".instance")):
        yield owner


@contextmanager
def maintenance(authority: Path, worker: Path, timeout: float = 0) -> Iterator[None]:
    # Always take the authority first. A supervisor skips a busy poll. An
    # online controller can wait for an in-flight poll to finish.
    deadline = time.monotonic() + timeout
    authority_lock = OwnerLock(authority.with_suffix(".maintenance"))
    worker_lock = OwnerLock(worker.with_suffix(".maintenance"))
    try:
        while True:
            try:
                authority_lock.acquire()
                worker_lock.acquire()
                break
            except OwnershipError as error:
                authority_lock.close()
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise MaintenanceBusy("materializer maintenance in progress") from error
                time.sleep(min(0.025, remaining))
        yield
    finally:
        worker_lock.close()
        authority_lock.close()


@contextmanager
def branch_window(authority: Path, worker: Path, *, online: bool, timeout: float) -> Iterator[None]:
    with OwnerLock(authority, "retention owner authority", shared=online), \
            OwnerLock(worker, "materializer supervisor or branch prepare", shared=online):
        if online:
            with maintenance(authority, worker, timeout):
                yield
        else:
            yield
