"""Parse SMS Import/Export NDJSON files into Android message models.

The NDJSON format has one JSON object per line. SMS records have `body` and
`address` fields. MMS records have `__parts` and `__sender_address` /
`__recipient_addresses` fields (or the legacy `__addresses` format).
RCS messages appear as either SMS or MMS records with no special type marker.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Generator, Iterable
from pathlib import Path

from green2blue.exceptions import ParseError
from green2blue.models import AndroidMMS, AndroidSMS, MMSAddress, MMSPart

logger = logging.getLogger(__name__)

# Android writes this where the owner's own number belongs in a sent MMS.
_OWNER_PLACEHOLDER = "insert-address-token"
_YEAR_2200 = 7258118400


def parse_ndjson(
    path: Path | str,
) -> Generator[AndroidSMS | AndroidMMS, None, None]:
    """Parse an NDJSON file, yielding Android message models.

    Malformed lines are logged as warnings and skipped.
    """
    path = Path(path)
    if not path.exists():
        raise ParseError(f"NDJSON file not found: {path}")
    with open(path, encoding="utf-8") as f:
        yield from parse_lines(f)


def parse_lines(
    lines: Iterable[str],
    on_unreadable: Callable[[int, str], None] | None = None,
) -> Generator[AndroidSMS | AndroidMMS, None, None]:
    """Parse NDJSON lines. ``on_unreadable`` is told of each line that holds no message."""
    for line_num, line in enumerate(lines, start=1):
        line = line.strip()
        if not line:
            continue
        try:
            record = json.loads(line)
            if not isinstance(record, dict):
                raise TypeError(f"expected object, got {type(record).__name__}")
            msg = _parse_record(record)
        except (KeyError, ValueError, TypeError, AttributeError, RecursionError) as e:
            logger.warning("Line %d: unreadable, skipping: %s", line_num, e)
            if on_unreadable is not None:
                on_unreadable(line_num, str(e))
            continue
        yield msg


def _is_mms_record(record: dict) -> bool:
    """Check if a record is an MMS message.

    ``m_type`` is there in every MMS, also in one without addresses and parts. The
    legacy ``__addresses`` format is accepted as well.
    """
    return any(
        key in record
        for key in (
            "m_type",
            "msg_box",
            "__parts",
            "__addresses",
            "__sender_address",
            "__recipient_addresses",
        )
    )


def _parse_record(record: dict) -> AndroidSMS | AndroidMMS:
    """Classify and parse a single NDJSON record."""
    if _is_mms_record(record):
        return _parse_mms(record)
    if "body" in record or "address" in record:
        return _parse_sms(record)
    raise ValueError("neither SMS fields (body/address) nor MMS fields (m_type/__parts)")


def _number(record: dict, column: str, default: int | None = None) -> int | None:
    """A column that holds a number. An empty or odd one must not cost the message."""
    try:
        return int(record[column])
    except (KeyError, TypeError, ValueError):
        return default


def _date(record: dict, units: int = 1) -> int:
    """When the message was sent, in the units of its table. Later than 2200 is no date."""
    date = int(record["date"])
    if not 0 <= date // units < _YEAR_2200:
        raise ValueError(f"impossible date {date}")
    return date


def _whole(text: object) -> str:
    """Text without half characters, such as one half of an emoji. SQLite refuses them."""
    text = str(text or "")
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return text.encode("utf-16", "surrogatepass").decode("utf-16", "replace")
    return text


def _thread_id(record: dict) -> int | None:
    thread_id = _number(record, "thread_id")
    return thread_id if thread_id and thread_id > 0 else None


def _header_text(value: object) -> str | None:
    """Text from an MMS header, which Android keeps as one Latin-1 letter for each byte."""
    if not value:
        return None
    text = _whole(value)
    try:
        return text.encode("latin-1").decode("utf-8")
    except UnicodeError:
        return text


def _subject(value: object) -> str | None:
    """A subject that somebody wrote. Phones and Google Messages also put marks there."""
    text = (_header_text(value) or "").strip()
    if text.startswith("proto:") or text.strip("()").casefold() in ("no subject", "nosubject"):
        return None
    return text or None


def _parse_sms(record: dict) -> AndroidSMS:
    """Parse an SMS record."""
    return AndroidSMS(
        address=_whole(record.get("address")),
        body=_whole(record.get("body")),
        date=_date(record, units=1000),
        type=_number(record, "type", 1),
        read=_number(record, "read", 1),
        date_sent=_number(record, "date_sent"),
        sub_id=_number(record, "sub_id"),
        thread_id=_thread_id(record),
        row_id=_number(record, "_id"),
        subject=_subject(record.get("subject")),
    )


def _parse_part(part: dict) -> MMSPart:
    content_type = str(part.get("ct") or "application/octet-stream")
    return MMSPart(
        content_type=content_type.split(";", 1)[0].strip().lower(),
        text=_whole(part["text"]) if part.get("text") else None,
        data_path=part.get("_data"),
        filename=_header_text(part.get("cl") or part.get("fn") or part.get("name")),
        charset=part.get("chset"),
    )


def _parse_mms(record: dict) -> AndroidMMS:
    """Parse an MMS record.

    Handles both the real SMS IE format (__sender_address + __recipient_addresses)
    and the legacy format (__addresses array).
    """
    return AndroidMMS(
        date=_date({"date": 0} | record),
        msg_box=_number(record, "msg_box", 1),
        addresses=tuple(a for a in _parse_mms_addresses(record) if a.address != _OWNER_PLACEHOLDER),
        parts=tuple(_parse_part(part) for part in record.get("__parts") or ()),
        read=_number(record, "read", 1),
        sub=_subject(record.get("sub")),
        thread_id=_thread_id(record),
        ct_t=record.get("ct_t"),
        date_sent=_number(record, "date_sent"),
        row_id=_number(record, "_id"),
    )


def _parse_mms_addresses(record: dict) -> list[MMSAddress]:
    """Parse MMS addresses from either real SMS IE or legacy format.

    Real SMS IE format:
        __sender_address: {address, type, charset, ...}
        __recipient_addresses: [{address, type, charset, ...}, ...]

    Legacy/test format:
        __addresses: [{address, type, charset}, ...]
    """
    sender = record.get("__sender_address")
    recipients = record.get("__recipient_addresses")
    raw = [(sender, 137), *((entry, 151) for entry in recipients or ())]
    if not sender and not recipients:
        raw = [(entry, 151) for entry in record.get("__addresses") or ()]
    return [
        MMSAddress(
            address=str(entry["address"]),
            type=_number(entry, "type", default_type),
            charset=_number(entry, "charset", 106),
        )
        for entry, default_type in raw
        if isinstance(entry, dict) and entry.get("address")
    ]


def count_messages(path: Path | str) -> dict[str, int]:
    """Count messages by type without fully parsing them.

    Returns:
        Dict with keys 'sms', 'mms', 'rcs', 'unknown', 'errors', 'total'.
        RCS messages are counted as SMS or MMS too.
    """
    counts = {"sms": 0, "mms": 0, "rcs": 0, "unknown": 0, "errors": 0, "total": 0}
    path = Path(path)

    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            counts["total"] += 1
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                counts["errors"] += 1
                continue

            # Valid JSON that isn't an object (list, string, number) can't be a
            # message record; count it as an error rather than letting the
            # downstream key checks raise. Mirrors parse_ndjson's handling.
            if not isinstance(record, dict):
                counts["errors"] += 1
                continue

            is_rcs = _looks_like_rcs(record)

            if _is_mms_record(record):
                counts["mms"] += 1
            elif "body" in record or "address" in record:
                counts["sms"] += 1
            else:
                counts["unknown"] += 1

            if is_rcs:
                counts["rcs"] += 1

    return counts


def _looks_like_rcs(record: dict) -> bool:
    """RCS has no column of its own. Google Messages marks it in the transaction id."""
    return str(record.get("tr_id") or "").startswith("proto:") or any(
        key.startswith("rcs_") for key in record
    )
