"""Show the page. Replaced by the version from the packaging work."""

from __future__ import annotations

import webbrowser


def show(url: str) -> bool:
    print(url, flush=True)
    webbrowser.open(url)
    return False
