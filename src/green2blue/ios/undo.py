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
import sys
import tempfile
import time
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import IO

from green2blue.exceptions import BackupInUseError, UndoError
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
        """Write down what the replaced files are about to become.

        Everything written so far reaches the disk first, so that a power cut
        cannot leave a finished backup without its pictures or its way back.
        """
        if self.changed_by_others():
            raise BackupInUseError("Another program has changed this backup in the meantime.")
        write_through(self.folder / _ADDED)
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(write_through, (self.backup_path / n for n in self._added_names())))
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
    def in_use(self) -> bool:
        """Whether another program is writing at this moment."""
        if self.state != "writing" or self._lock is not None:
            return False
        try:
            with (self.folder / _LOCK).open("a") as lock:
                return not _try_lock(lock)
        except OSError:
            return True

    @property
    def can_undo(self) -> bool:
        """Whether the backup is still as this run left it."""
        return self.state != "undone" and not self.in_use and not self.changed_by_others()

    def undo(self) -> None:
        """Put the backup back as it was. Safe to repeat after an interruption."""
        if self.state == "undone":
            return
        if self.in_use:
            raise BackupInUseError("green2blue is still writing into this backup.")
        others = self.changed_by_others()
        if others and self.state == "done":
            raise UndoError(
                "This backup was made again since then, so there is nothing to undo.",
                hint="The new backup was not touched.",
            )
        self.release()

        # First what was added: on a full disk that makes room for the originals.
        folders = []
        for name in self._added_names():
            path = self.backup_path / name
            if path.is_dir():
                folders.append(path)
            else:
                path.unlink(missing_ok=True)
        for folder in folders:
            with contextlib.suppress(OSError):
                folder.rmdir()
        for name, digest in self.before.items():
            target = self.backup_path / name
            if name in others or (target.exists() and sha1_of(target) == digest):
                continue
            original = self.folder / "files" / name
            if not original.exists() or sha1_of(original) != digest:
                raise UndoError(f"The saved copy of {name} is damaged. Make a new backup.")
            fresh = target.with_name(target.name + NEW_SUFFIX)
            shutil.copy2(original, fresh)
            write_through(fresh)
            swap_in(fresh, target)
            write_through(target.parent)

        wrong = [
            name
            for name, digest in self.before.items()
            if name not in others and sha1_of(self.backup_path / name) != digest
        ]
        if wrong:
            raise UndoError(f"These files could not be put back: {', '.join(wrong)}")
        self.state = "undone"
        self._save()
        shutil.rmtree(self.folder / "files", ignore_errors=True)
        logger.info("Put the backup back as it was: %s", self.backup_path)

    def changed_by_others(self) -> list[str]:
        """The files that are neither as before nor as this run wrote them."""
        changed = []
        for name, digest in self.before.items():
            path = self.backup_path / name
            # Same size and time as when the run ended: no need to read a large file.
            if path.exists() and self.stamps.get(name) == _stamp(path):
                continue
            if not path.exists() or sha1_of(path) not in (digest, self.after.get(name)):
                changed.append(name)
        return changed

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
        write_through(fresh)
        swap_in(fresh, self.folder / _JOURNAL)
        write_through(self.folder)


def begin(backup_path: Path, device_name: str, files: Iterable[Path]) -> UndoPoint:
    """Copy the files that will be replaced, before the first one is touched."""
    if any(point.in_use for point in undo_points(backup_path)):
        raise BackupInUseError("green2blue is already writing into this backup.")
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
        write_through(copy)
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
        if backup_path is not None and not _same_folder(backup_path, point.backup_path):
            # Finder's "Archive" renames a backup. It is still the same if its files are.
            if point.backup_path.exists() or point.state != "done":
                continue
            point.backup_path = backup_path
            if point.changed_by_others():
                continue
        points.append(point)
    return points


def _same_folder(a: Path, b: Path) -> bool:
    """Also when one path goes through a link, as with backups kept on another disk."""
    try:
        return a == b or a.samefile(b)
    except OSError:
        return False


def last_run(backup_path: Path) -> UndoPoint | None:
    """The newest finished run that this backup still carries."""
    return next(iter(runs_in(backup_path)), None)


def runs_in(backup_path: Path) -> list[UndoPoint]:
    """The finished runs this backup still carries, the newest first.

    Each run started from what the one before it had left. A backup that was made
    again carries none of them.
    """
    runs: list[UndoPoint] = []
    for point in undo_points(backup_path):
        if point.state != "done":
            continue
        fits = (
            point.can_undo
            if not runs
            else runs[-1].before["Manifest.db"] == point.after.get("Manifest.db")
        )
        if not fits:
            break
        runs.append(point)
    return runs


def recover_interrupted() -> list[UndoPoint]:
    """Undo runs that were killed half way. Runs still going are left alone."""
    _remove_abandoned()
    recovered = []
    for point in undo_points():
        if point.state == "writing" and not point.in_use and point.backup_path.exists():
            point.undo()
            recovered.append(point)
    return recovered


class PrivateFolder:
    """A folder for readable copies of the messages, which nothing may leave behind."""

    def __init__(self) -> None:
        root = _work_root()
        root.mkdir(parents=True, exist_ok=True)
        self.path = Path(tempfile.mkdtemp(dir=root))
        self._lock = (self.path / _LOCK).open("w")
        _try_lock(self._lock)

    def remove(self) -> None:
        self._lock.close()
        shutil.rmtree(self.path, ignore_errors=True)


def _remove_abandoned() -> None:
    """Delete the readable copies of runs that were killed."""
    root = _work_root()
    for folder in root.iterdir() if root.exists() else ():
        with contextlib.suppress(OSError):
            with (folder / _LOCK).open("a") as lock:
                abandoned = _try_lock(lock)
            if abandoned:
                shutil.rmtree(folder, ignore_errors=True)


def _work_root() -> Path:
    return default_app_state_root() / "work"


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


def swap_in(new: Path, target: Path) -> None:
    """Replace a file in one step.

    Windows refuses while anybody has the old one open: a virus scanner, or the window,
    which looks at the journal once a second.
    """
    for attempt in range(100):
        try:
            os.replace(new, target)
            return
        except PermissionError:
            if os.name != "nt" or attempt == 99:
                raise
            time.sleep(0.05)


def write_through(path: Path) -> None:
    """Make sure that a file, or the list of files in a folder, is on the disk itself."""
    if os.name == "nt" and path.is_dir():
        return
    handle = os.open(path, os.O_RDWR if os.name == "nt" else os.O_RDONLY)
    try:
        if sys.platform == "darwin":
            import fcntl

            with contextlib.suppress(OSError):
                fcntl.fcntl(handle, fcntl.F_FULLFSYNC)
                return
        os.fsync(handle)
    finally:
        os.close(handle)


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
