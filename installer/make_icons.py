"""Draw green2blue.icns and green2blue.ico from icon.svg.

Needs rsvg-convert and Pillow. Run it after a change to icon.svg and commit the results.
"""

from __future__ import annotations

import io
import subprocess
from pathlib import Path

from PIL import Image

HERE = Path(__file__).parent
MAC_SIZES = (32, 64, 128, 256, 512, 1024)
WINDOWS_SIZES = (16, 20, 24, 32, 40, 48, 64, 128, 256)
MARGIN = 100 / 1024


def draw(size: int, *, margin: bool) -> Image.Image:
    """Draw every size from the SVG, because a shrunken large picture is blurred."""
    whole = size if margin else round(size / (1 - 2 * MARGIN))
    png = subprocess.run(
        ["rsvg-convert", "--width", str(whole), "--height", str(whole), HERE / "icon.svg"],
        check=True,
        capture_output=True,
    ).stdout
    image = Image.open(io.BytesIO(png)).convert("RGBA")
    if margin:
        return image
    edge = (whole - size) // 2
    return image.crop((edge, edge, edge + size, edge + size))


def save(name: str, sizes: tuple[int, ...], *, margin: bool) -> None:
    images = [draw(size, margin=margin) for size in sizes]
    images[-1].save(
        HERE / name,
        sizes=[(size, size) for size in sizes] if name.endswith(".ico") else None,
        append_images=images[:-1],
    )


if __name__ == "__main__":
    save("green2blue.icns", MAC_SIZES, margin=True)
    save("green2blue.ico", WINDOWS_SIZES, margin=False)
