"""Open the built program without arguments, photograph the screen and show its log.

    python installer/window_check.py PROGRAM PICTURE.png

Fails when the program ends by itself or stops with an error. When only the window of its
own did not work and the browser stepped in, it gives a warning.
"""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

SECONDS = 25
POWERSHELL_PICTURE = """
Add-Type -AssemblyName System.Windows.Forms, System.Drawing
$screen = [Windows.Forms.Screen]::PrimaryScreen.Bounds
$picture = New-Object Drawing.Bitmap $screen.Width, $screen.Height
[Drawing.Graphics]::FromImage($picture).CopyFromScreen(0, 0, 0, 0, $picture.Size)
$picture.Save($env:PICTURE)
"""


def photograph(picture: Path) -> None:
    command = {
        "darwin": ["screencapture", "-x", str(picture)],
        "win32": ["powershell", "-NoProfile", "-Command", POWERSHELL_PICTURE],
    }.get(sys.platform, ["import", "-window", "root", str(picture)])
    subprocess.run(command, env=os.environ | {"PICTURE": str(picture)}, check=False)


def stop(program: subprocess.Popen[bytes]) -> None:
    if sys.platform == "win32":
        subprocess.run(["taskkill", "/T", "/F", "/PID", str(program.pid)], check=False)
    else:
        program.terminate()
    program.wait(30)


def main() -> int:
    path, picture = sys.argv[1], Path(sys.argv[2]).resolve()
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as home:
        program = subprocess.Popen([path], env=os.environ | {"GREEN2BLUE_HOME": home})
        time.sleep(SECONDS)
        ended = program.poll()
        photograph(picture)
        if ended is None:
            stop(program)
        file = Path(home, "green2blue.log")
        log = file.read_text(encoding="utf-8") if file.exists() else "There is no log."
    print(log)
    if ended is not None or " CRITICAL " in log:
        print(f"::error::green2blue did not stay open (exit code {ended}).")
        return 1
    if " ERROR " in log:
        print("::warning::green2blue is open, but not everything worked. See the log above.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
