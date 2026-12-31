"""What the window knows and does: files found, the backup chosen, the move."""

from __future__ import annotations

import contextlib
import logging
import platform
import shutil
import threading
import time
import zipfile
import zlib
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

from green2blue.exceptions import (
    ExportError,
    Green2BlueError,
    PassphraseNeededError,
    WrongPassphraseError,
    WrongPasswordError,
)
from green2blue.ios import undo
from green2blue.ios.backup import BackupInfo, get_backup_dirs, scan_backups
from green2blue.ios.crypto import EncryptedBackup
from green2blue.pipeline import PipelineProgressEvent, run_pipeline
from green2blue.user_paths import default_app_state_root
from green2blue.window.preview import ExportFinder, Preview, preview

logger = logging.getLogger(__name__)


class StoppedByUser(Exception):  # noqa: N818
    """The person pressed Stop."""


@dataclass(frozen=True)
class Places:
    """Where to look, and which computer to describe."""

    system: str
    export_folders: list[Path]
    backup_folders: list[Path]
    demo: bool = False

    @classmethod
    def of_this_computer(cls) -> Places:
        system = {"Darwin": "mac", "Windows": "windows"}.get(platform.system(), "other")
        home = Path.home()
        folders = get_backup_dirs() if system != "other" else []
        return cls(system, [home / "Downloads", home / "Desktop"], folders)


@dataclass
class Job:
    """The move while it runs, and its outcome."""

    state: str = "idle"  # idle, running, done, failed, stopped
    step: str = ""
    done: int = 0
    total: int = 0
    pictures: int = 0
    pictures_total: int = 0
    error: str = ""
    hint: str = ""
    account: dict[str, object] = field(default_factory=dict)


class Session:
    """One window. The page asks for ``state()`` and calls the other methods."""

    def __init__(self, places: Places):
        self.places = places
        self.job = Job()
        self._finder = ExportFinder(places.export_folders)
        self._previews: dict[tuple[str, float], Preview] = {}
        self._extra: list[Path] = []
        self._passwords: dict[str, str] = {}
        self._passphrases: dict[str, str] = {}
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self.recovered: list[str] = []
        with contextlib.suppress(OSError, Green2BlueError):
            self.recovered = [p.device_name for p in undo.recover_interrupted()]

    # What the page shows

    def state(self) -> dict[str, object]:
        # Read first: a copy that ends now is then not reported before the backup shows it.
        job = dict(self.job.__dict__)
        backups, access = self._backups()
        return {
            "system": self.places.system,
            "demo": self.places.demo,
            "exports": [self._describe_file(p) for p in self._exports()],
            "access": access,
            "backups": [self._describe_backup(b) for b in backups],
            "job": job,
        }

    def look_into(
        self, path: str, country: str | None = None, passphrase: str | None = None
    ) -> dict[str, object]:
        """Read an export and say what is in it."""
        file = self._known_export(path)
        passphrase = passphrase or self._passphrases.get(path)
        key = (str(file), file.stat().st_mtime)
        if key not in self._previews or (country and self._previews[key].country != country):
            try:
                self._previews[key] = preview(file, country, passphrase)
            except (PassphraseNeededError, WrongPassphraseError):
                raise
            except (ExportError, zipfile.BadZipFile, zlib.error, EOFError, OSError) as e:
                logger.warning("Cannot read %s: %s", file.name, e)
                raise Green2BlueError(
                    "This is not the file from the old phone, or it is incomplete.",
                    hint="Nothing was changed. Save it again on the old phone and bring it here.",
                ) from e
            if passphrase:
                self._passphrases[path] = passphrase
        seen = self._previews[key]
        if not seen.account.messages:
            raise Green2BlueError(
                "There are no messages in this file.",
                hint="Allow messages and contacts in the app on the old phone and export again.",
            )
        return self._describe_file(file) | {
            "account": seen.account.as_dict(),
            "country": seen.country,
            "first": seen.first,
            "last": seen.last,
            "chats": [chat.__dict__ for chat in seen.chats],
            "unanswered": seen.unanswered and seen.unanswered.__dict__,
        }

    def add_export(self, path: Path) -> dict[str, object]:
        """Take a file from outside the usual folders."""
        self._extra.insert(0, path)
        try:
            return self.look_into(str(path))
        except PassphraseNeededError:
            raise
        except Exception:
            self._extra.remove(path)
            raise

    def unlock(self, backup: str, password: str) -> None:
        """Check the backup's password now, not in the middle of the move."""
        info = self._known_backup(backup)
        try:
            EncryptedBackup(info.path, password).unlock()
        except WrongPasswordError as e:
            raise WrongPasswordError(
                "This is not the password of the backup. It is the one you chose when you ticked"
                " Encrypt local backup, not the code of the iPhone."
            ) from e
        self._passwords[backup] = password

    # The move

    def start(self, export: str, backup: str, country: str, leave_out: list[str]) -> None:
        file, info = self._known_export(export), self._known_backup(backup)
        with self._lock:
            if self.job.state == "running":
                return
            self.job = Job(state="running", step="Opening the backup")
        self._stop.clear()

        def work(progress: Callable[[PipelineProgressEvent], None]) -> dict[str, object]:
            return run_pipeline(
                file,
                str(info.path),
                country=country,
                password=self._passwords.get(backup),
                leave_out_chats=frozenset(leave_out),
                export_passphrase=self._passphrases.get(export),
                progress_callback=progress,
            ).account.as_dict()

        self._thread = threading.Thread(target=self._run, args=(work, self.job), daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()

    def close(self) -> None:
        """End with the window: a copy that is still running is stopped and undone."""
        self.stop()
        if self._thread is not None:
            self._thread.join()

    def undo(self, backup: str) -> None:
        """Take out everything that green2blue put into this backup."""
        for point in undo.runs_in(self._known_backup(backup).path):
            point.undo()
        self.job = Job()

    def _run(
        self,
        work: Callable[[Callable[[PipelineProgressEvent], None]], dict[str, object]],
        job: Job,
    ) -> None:
        def progress(event: PipelineProgressEvent) -> None:
            if self._stop.is_set() and event.phase != "pipeline_complete":
                raise StoppedByUser
            job.step = _STEPS.get(event.phase, job.step)
            job.total = event.bytes_total or job.total
            job.done = event.bytes_copied or job.done
            job.pictures = event.attachments_processed or job.pictures
            job.pictures_total = event.attachments_total or job.pictures_total
            if self.places.demo and event.phase != "attachment_processed":
                time.sleep(0.7)

        try:
            job.account = work(progress)
            job.state = "done"
        except StoppedByUser:
            job.state = "stopped"
        except Green2BlueError as e:
            job.error, job.hint = str(e), e.hint
            job.state = "failed"
        except Exception as e:
            logger.exception("The move failed")
            job.error, job.hint = "Something unexpected went wrong.", f"{type(e).__name__}: {e}"
            job.state = "failed"

    # Files and backups

    def _exports(self) -> list[Path]:
        return [p for p in self._extra if p.exists()] + self._finder.find()

    def _known_export(self, path: str) -> Path:
        for known in self._exports():
            if str(known) == path:
                return known
        raise Green2BlueError("This file is no longer there.")

    def _backups(self) -> tuple[list[BackupInfo], str]:
        found: list[BackupInfo] = []
        for folder in self.places.backup_folders:
            try:
                found += scan_backups(folder).backups
            except PermissionError:
                return [], "denied"
        return sorted(found, key=lambda b: b.date or "", reverse=True), "ok"

    def _known_backup(self, backup: str) -> BackupInfo:
        for info in self._backups()[0]:
            if str(info.path) == backup:
                return info
        raise Green2BlueError("This backup is no longer there.")

    @staticmethod
    def _describe_file(path: Path) -> dict[str, object]:
        stat = path.stat()
        return {
            "path": str(path),
            "name": path.name,
            "folder": path.parent.name,
            "size": stat.st_size if path.is_file() else 0,
            "locked": path.suffix.lower() == ".ssef",
            "modified": int(stat.st_mtime),
        }

    def _describe_backup(self, info: BackupInfo) -> dict[str, object]:
        runs = undo.runs_in(info.path)
        moved = None
        if runs:
            total = sum(int(run.summary.get("messages", 0)) for run in runs)
            moved = {"messages": total, "runs": len(runs), "last": runs[0].summary}
        return {
            "path": str(info.path),
            "name": info.device_name,
            "ios": info.product_version,
            "encrypted": info.is_encrypted,
            "finished": info.is_finished,
            "made": info.date,
            "moved": moved,
            "unlocked": str(info.path) in self._passwords,
        }


_STEPS = {
    "backup_found": "Reading the messages",
    "export_parsed": "Preparing the messages",
    "converted": "Copying what will change, so it can be undone",
    "undo_ready": "Writing the messages",
    "messages_written": "Copying the pictures",
    "verification_complete": "Checking",
    "backup_written": "Counting what arrived",
}


def keep_upload(name: str, size: int, read: Callable[[int], bytes]) -> Path:
    """Store a file that was dropped on the page."""
    folder = default_app_state_root() / "dropped"
    shutil.rmtree(folder, ignore_errors=True)
    folder.mkdir(parents=True)
    target = folder / (Path(name).name or "messages.zip")
    with target.open("wb") as out:
        while size > 0 and (chunk := read(min(size, 1 << 20))):
            size -= out.write(chunk)
    return target
