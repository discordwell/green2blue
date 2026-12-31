"""Find exports on this computer and say what is in them, before anything is done."""

from __future__ import annotations

import json
import zipfile
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

from green2blue.accounting import Account, LeftOut
from green2blue.converter.message_converter import APPLE_EPOCH, convert_messages
from green2blue.parser.ndjson_parser import parse_lines
from green2blue.parser.zip_reader import EXPECTED_NDJSON, ExtractedExport, open_export_zip
from green2blue.wizard import detect_country

_NEWEST = 300


@dataclass
class Chat:
    """One conversation of the export, as the person knows it."""

    key: str
    name: str
    messages: int = 0
    pictures: int = 0
    last: int = 0


@dataclass
class Preview:
    """What an export holds."""

    path: Path
    size: int
    account: Account
    country: str
    first: int
    last: int
    chats: list[Chat] = field(default_factory=list)


class ExportFinder:
    """Looks for exports in a few folders. Files that have not changed are not opened again."""

    def __init__(self, folders: list[Path]):
        self.folders = folders
        self._known: dict[tuple[str, int, int], bool] = {}

    def find(self) -> list[Path]:
        """Exports, the newest first."""
        found: list[tuple[float, Path]] = []
        for folder in self.folders:
            try:
                entries = [(e.stat(), e) for e in folder.iterdir() if not e.name.startswith(".")]
            except OSError:
                continue
            entries.sort(key=lambda item: item[0].st_mtime, reverse=True)
            for stat, entry in entries[:_NEWEST]:
                key = (str(entry), stat.st_size, stat.st_mtime_ns)
                if key not in self._known:
                    self._known[key] = looks_like_export(entry)
                if self._known[key]:
                    found.append((stat.st_mtime, entry))
        return [path for _, path in sorted(found, key=lambda item: item[0], reverse=True)]


def looks_like_export(path: Path) -> bool:
    try:
        if path.is_dir():
            return (path / EXPECTED_NDJSON).is_file()
        if path.suffix.lower() == ".ssef":
            return True
        if path.suffix.lower() != ".zip":
            return False
        with zipfile.ZipFile(path) as archive:
            return EXPECTED_NDJSON in archive.namelist()
    except (OSError, zipfile.BadZipFile):
        # A file that is still being copied: looked at again when it has grown.
        return False


def preview(path: Path, country: str | None = None) -> Preview:
    """Read an export the way the move will, without writing anything."""
    with open_export_zip(path) as export:
        account = Account()
        messages = list(
            parse_lines(export.lines(), lambda _line, _why: account.leave_out(LeftOut.UNREADABLE))
        )
        account.lines = len(messages) + account.left_out[LeftOut.UNREADABLE]
        country = country or detect_country(messages)

        def size_of(data_path: str | None, name: str | None) -> int:
            member = export.find_media(data_path, name)
            return export.media_size(member) if member else 0

        result = convert_messages(messages, country, media_size=size_of, account=account)
        names = _names(export)

    chats: dict[str, Chat] = {}
    members = {chat.chat_identifier: chat.participants for chat in result.chats}
    for msg in result.messages:
        key = msg.chat_identifier
        if key not in chats:
            people = members.get(key) or (key,)
            chats[key] = Chat(key, ", ".join(names.get(_tail(p), p) for p in people))
        chat = chats[key]
        chat.messages += 1
        chat.pictures += len(msg.attachments)
        chat.last = max(chat.last, _unix(msg.date))
        for att in msg.attachments:
            account.count_file(att.mime_type)
    account.messages = len(result.messages)
    account.chats = len(result.chats)
    account.groups = sum(1 for chat in result.chats if chat.style == 43)
    dates = [_unix(m.date) for m in result.messages]
    size = path.stat().st_size if path.is_file() else 0
    return Preview(
        path,
        size,
        account,
        country,
        min(dates, default=0),
        max(dates, default=0),
        sorted(chats.values(), key=lambda chat: chat.last, reverse=True),
    )


def _names(export: ExtractedExport) -> dict[str, str]:
    """Contact names by the end of the number, as the export writes them."""
    votes: dict[str, Counter[str]] = {}
    for line in export.lines():
        if '"__display_name"' not in line:
            continue
        try:
            record = json.loads(line)
            people = [
                record,
                record.get("__sender_address"),
                *record.get("__recipient_addresses", []),
            ]
            for person in people:
                if person and person.get("__display_name") and person.get("address"):
                    votes.setdefault(_tail(person["address"]), Counter())[
                        person["__display_name"]
                    ] += 1
        except (ValueError, AttributeError, TypeError):
            continue
    return {tail: names.most_common(1)[0][0] for tail, names in votes.items()}


def _tail(address: str) -> str:
    digits = "".join(ch for ch in address if ch.isdigit())
    return digits[-9:] if len(digits) >= 7 else address.strip().lower()


def _unix(apple_ns: int) -> int:
    return apple_ns // 1_000_000_000 + APPLE_EPOCH
