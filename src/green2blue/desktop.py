"""Start of the downloaded program: the window, or with arguments the command line."""

from __future__ import annotations

import functools
import io
import logging
import os
import sys
import threading
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import TextIO

from green2blue.user_paths import default_app_state_root

logger = logging.getLogger("green2blue")


def main() -> int:
    arguments = sys.argv[1:]
    # An export dropped on the program icon arrives like this. The command line would put it
    # into the newest backup without a question, because there is nobody to ask.
    dropped = sys.stdin is None and len(arguments) == 1 and arguments[0].lower().endswith(".zip")
    window = not arguments or dropped
    _replace_missing_streams(use_console=not window)
    try:
        if window:
            _log_file()
            threading.excepthook = _log_thread_error
            from green2blue.window.app import main as open_window

            return open_window()
        from green2blue.cli import main as command_line

        return command_line(arguments)
    except Exception:
        log = _log_file()
        logger.critical("green2blue had to stop.", exc_info=True)
        sentence = "green2blue had to stop because of an error."
        if log:
            sentence = f"green2blue had to stop because of an error, which is written down in {log}"
        if window:
            from green2blue.window.shell import tell

            tell(sentence)
        else:
            print(sentence, file=sys.stderr)
        return 1


def _replace_missing_streams(*, use_console: bool) -> None:
    """A Windows program without a console has no streams, so print() and isatty() would fail."""
    if sys.stdin is None:
        sys.stdin = io.StringIO()
    if sys.stdout is None or sys.stderr is None:
        out = _console() if use_console else open(os.devnull, "w", encoding="utf-8")  # noqa: SIM115
        sys.stdout = sys.stdout or out
        sys.stderr = sys.stderr or out


def _console() -> TextIO:
    """The console the program was started from, if there is one."""
    import ctypes

    parent = -1
    name = "CONOUT$" if ctypes.windll.kernel32.AttachConsole(parent) else os.devnull
    return open(name, "w", encoding="utf-8")


@functools.cache
def _log_file() -> Path | None:
    """Write the log to a file from now on."""
    path = default_app_state_root() / "green2blue.log"
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        handler = RotatingFileHandler(path, maxBytes=1_000_000, backupCount=1, encoding="utf-8")
    except OSError:
        return None
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    logging.getLogger().addHandler(handler)
    logging.getLogger().setLevel(logging.INFO)
    return path


def _log_thread_error(failed: threading.ExceptHookArgs) -> None:
    error = (failed.exc_type, failed.exc_value, failed.exc_traceback)
    logger.error("A thread stopped.", exc_info=error)


if __name__ == "__main__":
    sys.exit(main())
