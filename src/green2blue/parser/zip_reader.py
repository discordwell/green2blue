"""Read an SMS Import / Export export where it lies.

Pictures are read straight out of the ZIP, so an export of 20 GB does not need
another 20 GB to be unpacked. Safari unpacks a downloaded ZIP by itself, so the
folder it leaves behind is accepted as well.
"""

from __future__ import annotations

import io
import re
import shutil
import tempfile
import zipfile
import zlib
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from pathlib import Path, PurePosixPath
from typing import IO
from urllib.parse import unquote

from green2blue.exceptions import ExportError, InvalidZipError, MissingNDJSONError
from green2blue.parser.ssef import is_encrypted_export, open_encrypted_export
from green2blue.user_paths import normalize_user_path

EXPECTED_NDJSON = "messages.ndjson"
_MEDIA_FOLDER = "data/"


class MediaStream:
    """One picture. What can still be read of a damaged one is handed on."""

    def __init__(self, source: IO[bytes], checksum: int | None):
        self._source = source
        self._checksum = checksum
        self._found = 0
        self.damaged = False
        if isinstance(source, zipfile.ZipExtFile):
            # It would keep back the last part of a file with a wrong checksum.
            source._expected_crc = None

    def read(self, size: int = -1) -> bytes:
        try:
            data = self._source.read(size)
        except (zipfile.BadZipFile, zlib.error, EOFError, ExportError):
            self.damaged = True
            return b""
        self._found = zlib.crc32(data, self._found)
        if not data and self._checksum not in (None, self._found):
            self.damaged = True
        return data

    def __enter__(self) -> MediaStream:
        return self

    def __exit__(self, *exc: object) -> None:
        self._source.close()


class ExtractedExport:
    """An open export: a ZIP, or the folder a ZIP was unpacked to."""

    def __init__(self, source: zipfile.ZipFile | Path, scratch: Path):
        self._source = source
        self._scratch = scratch
        self._checksums: dict[str, int] = {}
        if isinstance(source, zipfile.ZipFile):
            members = [i for i in source.infolist() if not i.is_dir()]
            sizes = {i.filename: i.file_size for i in members}
            self._checksums = {i.filename: i.CRC for i in members}
        else:
            sizes = {
                p.relative_to(source).as_posix(): p.stat().st_size
                for p in source.rglob("*")
                if p.is_file()
            }
        self._sizes = sizes
        self._by_name = {
            PurePosixPath(name).name: name for name in sizes if name.startswith(_MEDIA_FOLDER)
        }

    def lines(self) -> Iterator[str]:
        """The lines of messages.ndjson."""
        with self._open(EXPECTED_NDJSON) as raw:
            yield from io.TextIOWrapper(raw, encoding="utf-8", errors="replace")

    def has_attachments(self) -> bool:
        """Check if the export contains attachment data files."""
        return bool(self._by_name)

    def find_media(self, data_path: str | None, display_name: str | None = None) -> str | None:
        """The member that holds an attachment, by its Android path or else its name.

        The export app reads the Android path as a web address. It cuts the name at the
        first ``?`` or ``#`` and decodes ``%20``, so the member can be named differently.
        """
        if data_path:
            name = PurePosixPath(data_path).name
            if member := self._by_name.get(name):
                return member
            if data_path in self._sizes:
                return data_path
            as_address = unquote(re.split(r"[?#]", data_path, maxsplit=1)[0].rsplit("/", 1)[-1])
            if (member := f"{_MEDIA_FOLDER}{as_address}") in self._sizes:
                return member
            # A percent sign that stands for itself leaves an odd character in the ZIP.
            start = re.match(r"PART_\d+[^?#%]*(?=%)", name)
            if start:
                alike = [n for n in self._by_name if n.startswith(start[0])]
                if len(alike) == 1:
                    return self._by_name[alike[0]]
        return self._by_name.get(display_name) if display_name else None

    def media_path(self, data_path: str | None, display_name: str | None = None) -> Path | None:
        """An attachment as a file on the disk."""
        member = self.find_media(data_path, display_name)
        return self._extracted(member) if member else None

    def media_size(self, member: str) -> int:
        return self._sizes[member]

    def open_media(self, member: str) -> MediaStream:
        return MediaStream(self._open(member), self._checksums.get(member))

    def _open(self, member: str) -> IO[bytes]:
        if isinstance(self._source, zipfile.ZipFile):
            return self._source.open(member)
        return (self._source / member).open("rb")

    # The tools that edit or archive an export want real files.

    @property
    def temp_dir(self) -> Path:
        return self._source if isinstance(self._source, Path) else self._scratch

    @property
    def ndjson_path(self) -> Path:
        return self._extracted(EXPECTED_NDJSON)

    @property
    def data_dir(self) -> Path | None:
        if not self.has_attachments():
            return None
        for member in self._by_name.values():
            self._extracted(member)
        return self.temp_dir / "data"

    def _extracted(self, member: str) -> Path:
        path = self.temp_dir / member
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            with self._open(member) as src, path.open("wb") as dst:
                shutil.copyfileobj(src, dst, 1 << 20)
        return path


@contextmanager
def open_export_zip(
    zip_path: Path | str, passphrase: str | None = None
) -> Generator[ExtractedExport, None, None]:
    """Open and validate an export.

    Args:
        zip_path: The ZIP, the ZIP that the app encrypted, or an unpacked folder.
        passphrase: Opens an encrypted export.

    Raises:
        InvalidZipError: If the file is not a valid ZIP.
        MissingNDJSONError: If it lacks messages.ndjson.
        PassphraseNeededError: If it is encrypted and there is no passphrase.
        WrongPassphraseError: If the passphrase does not fit.
    """
    path = normalize_user_path(zip_path)
    if path.name == EXPECTED_NDJSON and path.is_file():
        path = path.parent
    if not path.exists():
        raise InvalidZipError(f"File not found: {path}")

    with tempfile.TemporaryDirectory(prefix="g2b_") as tmp:
        scratch = Path(tmp).resolve()
        if path.is_dir():
            if not (path / EXPECTED_NDJSON).is_file():
                raise MissingNDJSONError(f"The folder does not contain '{EXPECTED_NDJSON}'")
            yield ExtractedExport(path, scratch)
            return
        with (
            open_encrypted_export(path, passphrase)
            if is_encrypted_export(path)
            else path.open("rb") as content,
            _open_zip(path, content) as archive,
        ):
            names = archive.namelist()
            if EXPECTED_NDJSON not in names:
                raise MissingNDJSONError(
                    f"ZIP does not contain '{EXPECTED_NDJSON}'. Found: {names[:10]}"
                )
            for member in names:
                if not (scratch / member).resolve().is_relative_to(scratch):
                    raise InvalidZipError(f"ZIP contains path traversal entry: {member}")
            yield ExtractedExport(archive, scratch)


def _open_zip(path: Path, content: IO[bytes]) -> zipfile.ZipFile:
    if not zipfile.is_zipfile(content):
        raise InvalidZipError(f"Not a valid ZIP file: {path}")
    try:
        return zipfile.ZipFile(content)
    except zipfile.BadZipFile as e:
        raise InvalidZipError(f"Corrupted ZIP file: {path}: {e}") from e
