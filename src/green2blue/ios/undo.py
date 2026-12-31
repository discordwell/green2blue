"""Keep what a backup held before green2blue changed it, and put it back.

A backup can be larger than the free disk, so not all of it is copied: only the
files that will be replaced are, and every file that is added is written down
before it exists. That is enough to restore the backup byte for byte, also when
the program was killed half way.

The copies lie outside the MobileSync folder, because Finder would offer a
second backup there as something to restore.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import os
import shutil
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import IO

from green2blue.exceptions import UndoError
from green2blue.user_paths import default_app_state_root

logger = logging.getLogger(__name__)

NEW_SUFFIX = ".green2blue-new"
_JOURNAL = "undo.json"
_ADDED = "added.txt"
_LOCK = "in-use"


@dataclass
class UndoPoint:
    """The state of one backup before one run."""

    folder: Path
    backup_path: Path
    device_name: str
    created: str
    state: str = "writing"
    before: dict[str, str] = field(default_factory=dict)
    after: dict[str, str] = field(default_factory=dict)
    stamps: dict[str, list[int]] = field(default_factory=dict)
    summary: dict[str, object] = field(default_factory=dict)
    _added: IO[str] | None = field(default=None, repr=False)
    _lock: IO[str] | None = field(default=None, repr=False)

    def will_add(self, path: Path) -> None:
        """Write down a new file before it is created."""
        if self._added is None:
            self._added = (self.folder / _ADDED).open("a", encoding="utf-8")
        self._added.write(path.relative_to(self.backup_path).as_posix() + "\n")
        self._added.flush()

    def will_replace(self, after: dict[Path, str]) -> None:
        """Write down what the replaced files are about to become."""
        self.after = {p.relative_to(self.backup_path).as_posix(): h for p, h in after.items()}
        self._save()

    def finish(self, summary: dict[str, object] | None = None) -> None:
        self.state = "done"
        self.stamps = {name: _stamp(self.backup_path / name) for name in self.before}
        self.summary = summary or {}
        self._save()
        self.release()

    def release(self) -> None:
        for handle in (self._added, self._lock):
            if handle is not None:
                handle.close()
        self._added = self._lock = None

    @property
    def can_undo(self) -> bool:
        """Whether the backup is still as this run left it."""
        return self.state != "undone" and not self._renewed()

    def undo(self) -> None:
        """Put the backup back as it was. Safe to repeat after an interruption."""
        if self.state == "undone":
            return
        if self._renewed():
            raise UndoError("This backup was made again since then, so there is nothing to undo.")
        self.release()

        for name in self.before:
            target = self.backup_path / name
            fresh = target.with_name(target.name + NEW_SUFFIX)
            shutil.copy2(self.folder / "files" / name, fresh)
            os.replace(fresh, target)
        for name in self._added_names():
            path = self.backup_path / name
            path.unlink(missing_ok=True)
            with contextlib.suppress(OSError):
                path.parent.rmdir()

        wrong = [n for n, digest in self.before.items() if sha1_of(self.backup_path / n) != digest]
        if wrong:
            raise UndoError(f"These files could not be put back: {', '.join(wrong)}")
        self.state = "undone"
        self._save()
        shutil.rmtree(self.folder / "files", ignore_errors=True)
        logger.info("Put the backup back as it was: %s", self.backup_path)

    def _renewed(self) -> bool:
        for name, digest in self.before.items():
            path = self.backup_path / name
            # Same size and time as when the run ended: no need to read a large file.
            if path.exists() and self.stamps.get(name) == _stamp(path):
                continue
            if not path.exists() or sha1_of(path) not in (digest, self.after.get(name)):
                return True
        return False

    def _added_names(self) -> list[str]:
        path = self.folder / _ADDED
        return path.read_text(encoding="utf-8").splitlines() if path.exists() else []

    def _save(self) -> None:
        content = {
            "backup": str(self.backup_path),
            "device": self.device_name,
            "created": self.created,
            "state": self.state,
            "before": self.before,
            "after": self.after,
            "stamps": self.stamps,
            "summary": self.summary,
        }
        fresh = self.folder / (_JOURNAL + ".new")
        with fresh.open("w", encoding="utf-8") as out:
            json.dump(content, out, indent=1)
            out.flush()
            os.fsync(out.fileno())
        os.replace(fresh, self.folder / _JOURNAL)


def begin(backup_path: Path, device_name: str, files: Iterable[Path]) -> UndoPoint:
    """Copy the files that will be replaced, before the first one is touched."""
    now = datetime.now(timezone.utc)
    folder = undo_root() / f"{backup_path.name}-{now.strftime('%Y%m%dT%H%M%S%f')}"
    (folder / "files").mkdir(parents=True)
    point = UndoPoint(folder, backup_path, device_name, now.isoformat(timespec="seconds"))
    point._lock = (folder / _LOCK).open("w")
    _try_lock(point._lock)
    for path in files:
        name = path.relative_to(backup_path).as_posix()
        copy = folder / "files" / name
        copy.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, copy)
        point.before[name] = sha1_of(copy)
        if point.before[name] != sha1_of(path):
            raise UndoError(f"The copy of {name} does not match. Nothing was changed.")
    point._save()
    return point


def undo_points(backup_path: Path | None = None) -> list[UndoPoint]:
    """All runs that were written down, the newest first."""
    points = []
    root = undo_root()
    for folder in sorted(root.iterdir(), reverse=True) if root.exists() else ():
        try:
            saved = json.loads((folder / _JOURNAL).read_text(encoding="utf-8"))
            point = UndoPoint(
                folder,
                Path(saved["backup"]),
                saved["device"],
                saved["created"],
                saved["state"],
                saved["before"],
                saved["after"],
                saved["stamps"],
                saved["summary"],
            )
        except (OSError, ValueError, KeyError):
            continue
        if backup_path is None or point.backup_path == backup_path:
            points.append(point)
    return points


def last_run(backup_path: Path) -> UndoPoint | None:
    """The finished run this backup still carries, if there is one."""
    for point in undo_points(backup_path):
        if point.state == "done":
            return point if point.can_undo else None
    return None


def recover_interrupted() -> list[UndoPoint]:
    """Undo runs that were killed half way. Runs still going are left alone."""
    recovered = []
    for point in undo_points():
        if point.state != "writing":
            continue
        with (point.folder / _LOCK).open("a") as lock:
            if not _try_lock(lock):
                continue
        if point.can_undo:
            point.undo()
            recovered.append(point)
    return recovered


def undo_root() -> Path:
    return default_app_state_root() / "undo"


def _stamp(path: Path) -> list[int]:
    stat = path.stat()
    return [stat.st_size, stat.st_mtime_ns]


def sha1_of(path: Path) -> str:
    digest = hashlib.sha1()
    with path.open("rb") as src:
        while chunk := src.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def _try_lock(handle: IO[str]) -> bool:
    try:
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return False
    return True
