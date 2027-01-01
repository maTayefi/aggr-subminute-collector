"""Nonblocking, process-owned lock for a collector CLI work directory."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
import errno
import os
from pathlib import Path


class CollectorWorkDirBusyError(RuntimeError):
    """Another collector process holds this work directory."""


@contextmanager
def lock_work_dir(work_dir: Path) -> Iterator[None]:
    root = work_dir.resolve()
    root.mkdir(parents=True, exist_ok=True)
    lock_path = root / ".collector-run.lock"

    with lock_path.open("a+b") as lock_file:
        lock_file.seek(0)
        try:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno not in (errno.EACCES, errno.EAGAIN):
                raise
            raise CollectorWorkDirBusyError(
                f"Collector work directory is busy: {root}. "
                "Wait for the active run or use a different AGGR_COLLECTOR_WORK_DIR."
            ) from exc
        yield