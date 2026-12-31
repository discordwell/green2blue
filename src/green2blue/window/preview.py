"""Find exports on this computer and say what is in them, before anything is done."""

from __future__ import annotations

import json
import re
import zipfile
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

from green2blue.accounting import Account, LeftOut
from green2blue.converter.message_converter import APPLE_EPOCH, convert_messages, media_finder
from green2blue.parser.ndjson_parser import parse_lines
from green2blue.parser.zip_reader import EXPECTED_NDJSON, ExtractedExport, open_export_zip
from green2blue.wizard import detect_country

_NEWEST = 300
_PHONE = re.compile(r"\+?[\d ()-]{7,}")


@dataclass
class Chat:
    """One conversation of the export, as the person knows it."""

    key: str
    name: str
    last: int = 0
    messages: int = 0
    photos: int = 0
    videos: int = 0
    files: int = 0


@dataclass(frozen=True)
class Unanswered:
    """Chat messages (RCS) that came in while none of the owner's own is in the export.

    Google Messages is reported to keep sent chat messages from other apps since
    about May 2026. An export cannot say what it lacks, but it shows this pattern.
    """

    since: int  # When the last own chat message was sent, 0 for never
    received: int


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
    unanswered: Unanswered | None = None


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


def preview(path: Path, country: str | None = None, passphrase: str | None = None) -> Preview:
    """Read an export the way the move will, without writing anything."""
    with open_export_zip(path, passphrase) as export:
        account = Account()
        messages = list(
            parse_lines(
                export.lines(),
                lambda line, why: account.leave_out(LeftOut.UNREADABLE, f"Line {line}: {why}"),
            )
        )
        account.lines = len(messages) + account.left_out[LeftOut.UNREADABLE]
        country = country or detect_country(messages)
        result = convert_messages(
            messages, country, find_media=media_finder(export), account=account
        )
        names, unanswered = _look_again(export)

    chats: dict[str, Chat] = {}
    members = {chat.chat_identifier: chat.participants for chat in result.chats}
    for msg in result.messages:
        key = msg.chat_identifier
        if key not in chats:
            people = members.get(key) or (key,)
            chats[key] = Chat(key, ", ".join(names.get(_tail(p), p) for p in people))
        chat = chats[key]
        chat.messages += 1
        chat.last = max(chat.last, _unix(msg.date))
        for att in msg.attachments:
            kind = account.count_file(att.mime_type)
            setattr(chat, kind, getattr(chat, kind) + 1)
    account.count_messages(result)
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
        unanswered,
    )


def _look_again(export: ExtractedExport) -> tuple[dict[str, str], Unanswered | None]:
    """What the messages themselves do not keep: contact names, and which were RCS."""
    votes: dict[str, Counter[str]] = {}
    received: list[tuple[int, str]] = []
    last_sent = 0
    for line in export.lines():
        is_rcs = '"proto:' in line
        if not is_rcs and '"__display_name"' not in line:
            continue
        try:
            record = json.loads(line)
            sender = record.get("__sender_address") or {}
            for person in (record, sender, *record.get("__recipient_addresses", [])):
                if person.get("__display_name") and person.get("address"):
                    tail = _tail(person["address"])
                    votes.setdefault(tail, Counter())[person["__display_name"]] += 1
            if is_rcs and record.get("msg_box") == "2":
                last_sent = max(last_sent, int(record["date"]))
            elif is_rcs and _PHONE.fullmatch(sender.get("address", "")):
                received.append((int(record["date"]), sender["address"]))
        except (ValueError, AttributeError, TypeError, KeyError, RecursionError):
            continue
    names = {tail: found.most_common(1)[0][0] for tail, found in votes.items()}
    return names, _unanswered(received, last_sent)


def _unanswered(received: list[tuple[int, str]], last_sent: int) -> Unanswered | None:
    """Only a clear case: several people, many messages, and more than two weeks."""
    since = [(date, sender) for date, sender in received if date > last_sent]
    if len(since) < 20 or len({sender for _, sender in since}) < 2:
        return None
    dates = [date for date, _ in since]
    if max(dates) - min(dates) < 15 * 86400:
        return None
    return Unanswered(last_sent, len(since))


def _tail(address: str) -> str:
    digits = "".join(ch for ch in address if ch.isdigit())
    return digits[-9:] if len(digits) >= 7 else address.strip().lower()


def _unix(apple_ns: int) -> int:
    return apple_ns // 1_000_000_000 + APPLE_EPOCH
