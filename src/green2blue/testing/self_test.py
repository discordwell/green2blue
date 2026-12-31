"""Do a whole move with invented messages on this computer, and undo it."""

from __future__ import annotations

import contextlib
import os
import platform
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path

from green2blue import __version__
from green2blue.exceptions import Green2BlueError
from green2blue.ios.undo import last_run, sha1_of
from green2blue.pipeline import run_pipeline
from green2blue.testing.sample import make_android_export, make_iphone_backup

_PASSWORD = "demo"


def run() -> int:
    """Print one line and return 0, or raise. Nothing of it stays on the computer."""
    started = time.monotonic()
    with (
        tempfile.TemporaryDirectory(
            prefix="green2blue-self-test-", ignore_cleanup_errors=True
        ) as folder,
        _state_in(Path(folder, "state")),
    ):
        export = Path(folder, "export.zip")
        make_android_export(export)
        backup = make_iphone_backup(Path(folder, "backups"), password=_PASSWORD)
        before = _contents(backup)

        account = run_pipeline(export, str(backup), password=_PASSWORD).account
        move = last_run(backup)
        if move is None or not account.messages or _contents(backup) == before:
            raise Green2BlueError("The self-test failed: the messages are not in the backup.")
        move.undo()
        if _contents(backup) != before:
            raise Green2BlueError("The self-test failed: the backup is not as it was before.")

    print(
        f"green2blue {__version__} self-test passed: moved {account.messages} messages and "
        f"{account.photos} pictures and undid it, in {time.monotonic() - started:.1f} seconds "
        f"({platform.system()} {platform.machine()})"
    )
    return 0


def _contents(folder: Path) -> dict[str, str]:
    return {str(p.relative_to(folder)): sha1_of(p) for p in folder.rglob("*") if p.is_file()}


@contextlib.contextmanager
def _state_in(folder: Path) -> Iterator[None]:
    """Keep the notes for the undo away from those of real moves."""
    name = "GREEN2BLUE_HOME"
    before = os.environ.get(name)
    os.environ[name] = str(folder)
    try:
        yield
    finally:
        if before is None:
            del os.environ[name]
        else:
            os.environ[name] = before
