"""Start the window."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

from green2blue.window import shell
from green2blue.window.server import WindowServer
from green2blue.window.session import Places, Session

DEMO_PASSWORD = "demo"


def main(demo: str | None = None) -> int:
    """Open the window. ``demo`` is "mac" or "windows": an invented phone and export."""
    if demo is None:
        return _run(Places.of_this_computer())
    with tempfile.TemporaryDirectory(prefix="g2b_demo_") as folder:
        os.environ["GREEN2BLUE_HOME"] = str(Path(folder) / "state")
        return _run(demo_places(Path(folder), demo))


def demo_places(folder: Path, system: str) -> Places:
    from green2blue.testing.sample import make_android_export, make_iphone_backup

    downloads, backups = folder / "Downloads", folder / "Backup"
    downloads.mkdir()
    make_android_export(downloads / "messages-2026-12-31.zip", messages=2400, photos=160)
    make_iphone_backup(backups, password=DEMO_PASSWORD)
    return Places(system, [downloads], [backups], demo=True)


def _run(places: Places) -> int:
    server = WindowServer(Session(places))
    server.start()
    if not shell.show(server.url):
        server.wait_until_page_is_gone()
    server.session.close()
    server.shutdown()
    return 0
