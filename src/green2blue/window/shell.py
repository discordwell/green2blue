"""Show the local page in a window of its own, or else in the default browser.

Every way either shows the page or raises, and then the next one is tried. So
the person is never left with nothing.
"""

from __future__ import annotations

import contextlib
import logging
import os
import subprocess
import sys
import tempfile
import time
import webbrowser
from collections.abc import Callable, Iterator
from pathlib import Path

logger = logging.getLogger(__name__)

_WIDTH, _HEIGHT = 1100, 800
_LOAD_SECONDS = 20.0
_SETTLE_SECONDS = 3.0


class WindowError(Exception):
    """This way of showing the page did not work."""


def show(url: str) -> bool:
    """Show the page. Has to be called on the main thread, because of the Mac.

    Returns True after a window of ours was open and has been closed. Returns
    False when the default browser has the page. Nobody tells us when that is
    closed.
    """
    for way in _ways():
        try:
            return way(url)
        except Exception:
            logger.exception("Could not show the page: %s", way.__name__)
    tell(f"Please open this address in your browser: {url}")
    return False


def tell(sentence: str) -> None:
    """Say something to a person who has no terminal, and wait until it is read."""
    if sys.platform == "win32":
        import ctypes

        information, in_front = 0x40, 0x10000
        ctypes.windll.user32.MessageBoxW(None, sentence, "green2blue", information | in_front)
    elif sys.platform == "darwin":
        script = (
            "on run argv",
            "activate",
            'display alert "green2blue" message (item 1 of argv)',
            "end run",
        )
        lines = [part for line in script for part in ("-e", line)]
        subprocess.run(["osascript", *lines, sentence], check=False)
    else:
        print(sentence, file=sys.stderr)


def _ways() -> list[Callable[[str], bool]]:
    own = {"darwin": [_mac_window], "win32": [_edge_window]}
    return [*own.get(sys.platform, []), _default_browser]


def _mac_window(url: str) -> bool:
    import webview

    window = webview.create_window(
        "green2blue", url, width=_WIDTH, height=_HEIGHT, text_select=True
    )

    def close() -> bool:
        # Cmd+Q would end the process inside start(). Closing the window lets start() return.
        window.destroy()
        return False

    def give_up_when_blank() -> None:
        if not window.events.loaded.wait(_LOAD_SECONDS):
            window.destroy()

    window.events.closing += close
    webview.start(give_up_when_blank)
    if not window.events.loaded.is_set():
        raise WindowError("The page did not load in the window.")
    logger.info("The window was closed.")
    return True


def _edge_window(url: str) -> bool:
    with tempfile.TemporaryDirectory(
        prefix="green2blue-window-", ignore_cleanup_errors=True
    ) as profile:
        # With a profile of its own Edge does not hand the page to an Edge that is already open.
        command = [
            str(_edge()),
            f"--app={url}",
            f"--user-data-dir={profile}",
            f"--window-size={_WIDTH},{_HEIGHT}",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-sync",
        ]
        nothing = subprocess.DEVNULL
        with _without_our_dll_folder():
            edge = subprocess.Popen(command, stdin=nothing, stdout=nothing, stderr=nothing)
        started = seen = time.monotonic()
        # Edge may go on in another process, for example when it was started as administrator.
        # This file exists for as long as any Edge uses the profile.
        in_use = Path(profile, "lockfile")
        while time.monotonic() - seen < _SETTLE_SECONDS:
            time.sleep(0.2)
            if edge.poll() is None or in_use.exists():
                seen = time.monotonic()
    if seen - started < _SETTLE_SECONDS:
        raise WindowError(f"Edge ended at once with code {edge.returncode}.")
    logger.info("The window was closed.")
    return True


def _edge() -> Path:
    for variable in ("ProgramFiles(x86)", "ProgramFiles", "LOCALAPPDATA"):
        if root := os.environ.get(variable):
            program = Path(root, "Microsoft", "Edge", "Application", "msedge.exe")
            if program.is_file():
                return program
    raise WindowError("Edge is not installed.")


def _default_browser(url: str) -> bool:
    with _without_our_dll_folder():
        if not webbrowser.open(url):
            raise WindowError("There is no default browser.")
    logger.info("The default browser has the page.")
    return False


@contextlib.contextmanager
def _without_our_dll_folder() -> Iterator[None]:
    """A packaged program passes its DLL folder on to what it starts. Edge must not get it."""
    ours = getattr(sys, "_MEIPASS", None)
    if sys.platform != "win32" or ours is None:
        yield
        return
    import ctypes

    set_folder = ctypes.windll.kernel32.SetDllDirectoryW
    set_folder(None)
    try:
        yield
    finally:
        set_folder(ours)
