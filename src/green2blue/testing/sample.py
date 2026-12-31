"""Invent an iPhone backup and an Android export, of any size.

Everything here is made up. It drives the demo (``green2blue --demo``) and the
large trial runs, so that both need neither a phone nor anybody's messages.
"""

from __future__ import annotations

import itertools
import json
import os
import plistlib
import random
import sqlite3
import struct
import tempfile
import zipfile
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from importlib.resources import files
from pathlib import Path

from green2blue.accounting import LeftOut
from green2blue.ios.crypto import (
    Keybag,
    aes_key_wrap,
    derive_key_from_password,
    encrypt_file,
    encrypt_file_from_path,
)
from green2blue.ios.manifest import compute_file_id
from green2blue.ios.plist_utils import build_mbfile_blob
from green2blue.parser import ssef

ASSETS = files("green2blue.testing").joinpath("assets")
SMS_SCHEMA = Path(str(ASSETS.joinpath("empty_smsdb.sql")))

OWNER = "+12025550100"
_FRIEND = "+12025550196"
_PARTS = "/data/user_de/0/com.android.providers.telephony/app_parts"
_APPLE_EPOCH = 978307200
_NAMES = (
    "Ada", "Ben", "Chloe", "Dario", "Edda", "Farid", "Greta", "Hugo", "Ines", "Jonas",
    "Kaya", "Levi", "Mira", "Nils", "Orla", "Pablo", "Quinn", "Rosa", "Samir", "Tilda",
)  # fmt: skip
_TEXTS = (
    "On my way, ten minutes",
    "Did you feed the cat?",
    "Happy birthday!! 🎉🎂",
    "The plumber comes at 9 tomorrow, can you let him in?",
    "👨‍👩‍👧‍👦 all here now",
    "תודה רבה, נדבר מחר",
    "شكرا، أراك غدا",
    "Look: https://example.com/recipes/apple-cake",
    "ok",
    "Can we move dinner to Friday?\nI have to work late on Thursday.",
    "Grüße aus Köln, bis später!",
    "🇪🇺 👍🏽",
)


@dataclass
class ExportTally:
    """What went into an invented export, to compare with what comes out."""

    lines: int = 0
    texts: int = 0
    photos: int = 0
    photo_bytes: int = 0
    files: int = 0
    missing_photos: int = 0
    reactions: int = 0  # lines of text that belong on a message
    reactions_gone: int = 0  # lines about a reaction that was changed or taken back
    groups: set[int] = field(default_factory=set)
    left_out: Counter[LeftOut] = field(default_factory=Counter)


def make_android_export(
    path: Path,
    *,
    messages: int = 400,
    photos: int = 24,
    photo_bytes: int | None = None,
    seed: int = 7,
    passphrase: str | None = None,
) -> ExportTally:
    """Write a ZIP as SMS Import / Export does, with ordinary and awkward messages.

    With a passphrase it is encrypted, as the app does it.
    """
    if passphrase is not None:
        with tempfile.TemporaryDirectory(prefix="g2b_sample_") as tmp:
            plain = Path(tmp) / "messages.zip"
            tally = make_android_export(
                plain, messages=messages, photos=photos, photo_bytes=photo_bytes, seed=seed
            )
            _encrypt_export(plain, path, passphrase)
        return tally
    rng = random.Random(seed)
    tally = ExportTally()
    people = [(name, _number(i, rng)) for i, name in enumerate(_NAMES * (1 + messages // 20000))]
    groups = [
        (1000, [people[0], people[1]]),
        (1001, [people[2], people[3], people[4]]),
        (1002, [people[1], people[5], people[6], people[7]]),
    ]
    start = 1546300800
    step = (1798675200 - start) / max(1, messages + photos)
    photo_every = max(1, messages // photos) if photos else 0
    pictures = [ASSETS.joinpath(n).read_bytes() for n in ("fixture_receipt.jpg", "fixture_rcs.jpg")]
    block = os.urandom(min(photo_bytes, 1 << 20)) if photo_bytes else b""

    texts: list[str] = []
    media: list[str] = []
    photo_files: list[str] = []
    for i in range(messages):
        when = int(start + i * step)
        sent = rng.random() < 0.45
        if i % 9 == 4:
            thread, members = groups[i // 9 % len(groups)]
            tally.groups.add(thread)
            media.append(_mms(rng, when, thread, members, sent, text=_text(rng, i)))
        else:
            person = rng.randrange(len(people))
            texts.append(_sms(when, person + 1, people[person], sent, _text(rng, i)))
        tally.texts += 1
        if photo_every and i % photo_every == 0 and len(photo_files) < photos:
            name = f"PART_{when}{len(photo_files):05d}_IMG_{len(photo_files):04d}.jpg"
            person = rng.randrange(len(people))
            media.append(_mms(rng, when + 1, person + 1, [people[person]], sent, photo=name))
            photo_files.append(name)
            tally.photos += 1

    texts.append(texts[0])
    tally.left_out[LeftOut.REPEATED] += 1
    media.append(_mms(rng, 1700000200, 1, [people[0]], False, photo="PART_gone.jpg"))
    tally.missing_photos += 1
    media.append('{"date": "17000003')
    tally.left_out[LeftOut.UNREADABLE] += 1
    _add_awkward(texts, media, photo_files, tally, people)

    lines = texts + media
    tally.lines = len(lines)
    with zipfile.ZipFile(path, "w", zipfile.ZIP_STORED, allowZip64=True) as zf:
        zf.writestr("messages.ndjson", "\n".join(lines) + "\n", zipfile.ZIP_DEFLATED)
        for i, name in enumerate(photo_files):
            if photo_bytes is None:
                data = pictures[i % len(pictures)]
                zf.writestr(_member(name), data)
                tally.photo_bytes += len(data)
                continue
            with zf.open(zipfile.ZipInfo(_member(name)), "w", force_zip64=True) as out:
                left = photo_bytes
                out.write(struct.pack(">Q", i))
                left -= 8
                while left > 0:
                    left -= out.write(block[: min(left, len(block))])
            tally.photo_bytes += photo_bytes
    return tally


def _encrypt_export(plain: Path, target: Path, passphrase: str) -> None:
    salt, start, iterations, kib, chunk_size = os.urandom(16), os.urandom(24), 3, 65536, 65536
    cipher = ssef.StreamCipher(passphrase, salt, iterations, kib, start)
    nonce = cipher.first_nonce
    with plain.open("rb") as source, target.open("wb") as out:
        out.write(ssef.HEADER.pack(ssef.MAGIC, 1, iterations, kib, salt, chunk_size) + start)
        chunk = source.read(chunk_size)
        for index in itertools.count():
            following = source.read(chunk_size)
            tag = ssef.MESSAGE if following else ssef.FINAL
            stored = cipher.encrypt(index, nonce, tag, chunk)
            out.write(stored)
            if not following:
                return
            nonce, chunk = ssef.next_nonce(nonce, stored), following


def _member(name: str) -> str:
    """The app reads a file's path as a web address, and cuts its name there."""
    return f"data/{name.split('#')[0]}"


def _add_awkward(
    texts: list[str],
    media: list[str],
    photo_files: list[str],
    tally: ExportTally,
    people: list[tuple[str, str]],
) -> None:
    """Add one of everything that real exports hold and that is easy to lose."""
    rng = random.Random(1)
    ada, ben = people[0], people[1]
    cake = "PART_1700001000000_cake#1.jpg"
    plain = {"ct": "text/plain; charset=utf-8", "chset": "106"}
    subject = "Café mañana 🎂".encode().decode("latin-1")
    card = {"ct": "text/x-vCard", "cl": "Ada.vcf", "text": "BEGIN:VCARD\nFN:Ada\nEND:VCARD\n"}
    html = {"ct": "text/html", "text": "<p>Tickets &amp; map<br>are here</p>"}
    ok = [plain | {"text": "ok"}]

    texts += [
        _sms(1700000000, 900, ("", "72645"), False, "Your code is 481516"),
        _sms(1700000100, 901, ("", "AD-AXISBK-S"), False, "Your parcel is at the shop"),
        _sms(1700000300, 902, ("", "Köln Bus 24"), False, "Line 7 is late"),
        _sms(1700000400, 903, ("", "shop24@example.com"), False, "Your order has left"),
        _sms(1700000500, 1004, ("", "+12025550197 +12025550198"), True, "Dinner on Sunday?"),
        _sms(1700000600, 1, ada, True, "I never sent this", type="3"),
        _sms(1798675100, 906, ("", "+12025550195"), False, "Not read yet", read="0"),
    ]
    tally.groups.add(1004)
    tally.left_out[LeftOut.DRAFT] += 1

    business = [("", "stays24@rbm.goog")]
    media += [
        _mms(rng, 1700000700, 904, business, False, text="Your room is ready", rcs=True),
        _mms(rng, 1700000800, 1, [ada], False, parts=[plain | {"text": "At eight"}], sub=subject),
        _mms(rng, 1700000900, 1, [ada], False, parts=[html]),
        _mms(rng, 1700001000, 905, [("", _FRIEND)], False, photo=cake),
        _mms(rng, 1700001100, 1, [ada], False, parts=[card]),
        _mms(rng, 1700001200, 1, [ada], True, text="Too big to send", msg_box="5"),
        _mms(rng, 1700001300, 1, [ada], False, parts=[], m_type="130"),
        _mms(rng, 1700001400, 2, [ben], False, parts=ok, rcs=True, _id="41"),
        _mms(rng, 1700001400, 2, [ben], False, parts=ok, rcs=True, _id="42"),
        _mms(rng, 1700001500, 1003, [ada, ben], False, text="The same people again", rcs=True),
        _mms(rng, 1700001560, 1003, [ada, ben], False, text="Liked “The same people again”"),
    ]
    lake, map_ = "Shall we meet at the lake?", "I found the old map"
    talk = [
        (True, lake),
        (False, f"Loved “{lake}”"),
        (True, "Bring a cake"),
        (False, "Liked “Bring a cake”"),
        (False, "Removed a like from “Bring a cake”"),
        (False, map_),
        (True, f"\u200a\u200b👍\u200b to \u200a{map_}\u200a\u200a"),
        (True, "It has a hole in it"),
        (False, "Disliked “It has a hole in it”"),
        (False, "„It has a hole in it“ ein Lachen hinzugefügt"),
        (True, "We are there"),
        (False, "Reacted 🎉 to “We are there”"),
        (False, "Loved an image"),
        (False, "Loved “Dune”"),
    ]
    for i, (sent, line) in enumerate(talk):
        texts.append(_sms(1700002000 + 60 * i, 905, ("", _FRIEND), sent, line))
    tally.reactions += 6
    tally.reactions_gone += 3
    photo_files.append(cake)
    tally.photos += 1
    tally.files += 1
    tally.groups.add(1003)
    tally.left_out[LeftOut.EMPTY] += 1
    tally.texts += 14 + len(talk)


def make_iphone_backup(
    root: Path,
    *,
    password: str | None = "demo",
    messages: int = 60,
    other_files: int = 30,
    device_name: str = "Sample iPhone",
    ios_version: str = "27.3.1",
    iterations: int = 1000,
) -> Path:
    """Create a backup folder with a few chats and files of its own."""
    udid = "00008101-00DE0000DE0000DE"
    backup = root / udid
    backup.mkdir(parents=True)
    now = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)

    class_key = os.urandom(32)
    keys = {3: class_key}
    manifest_key = _wrapped_key(class_key)
    plist: dict[str, object] = {"IsEncrypted": password is not None, "Version": "10.0"}
    if password is not None:
        plist["BackupKeyBag"] = _keybag(password, class_key, iterations)
        plist["ManifestKey"] = manifest_key
    _write_plist(backup / "Manifest.plist", plist | {"Date": now, "WasPasscodeSet": True})
    _write_plist(
        backup / "Info.plist",
        {
            "Device Name": device_name,
            "Product Version": ios_version,
            "Product Name": "iPhone 17",
            "Unique Identifier": udid,
            "Last Backup Date": now,
        },
    )
    _write_plist(
        backup / "Status.plist",
        {"IsFullBackup": False, "Version": "3.3", "Date": now, "SnapshotState": "finished"},
    )

    with tempfile.TemporaryDirectory(prefix="g2b_sample_") as tmp:
        sms = Path(tmp) / "sms.db"
        _write_messages(sms, messages)
        manifest = Path(tmp) / "Manifest.db"
        conn = sqlite3.connect(manifest)
        conn.executescript(
            "CREATE TABLE Files (fileID TEXT PRIMARY KEY, domain TEXT, relativePath TEXT,"
            " flags INTEGER, file BLOB);"
            "CREATE TABLE Properties (key TEXT PRIMARY KEY, value BLOB);"
            "CREATE INDEX FilesDomainIdx ON Files(domain);"
            "CREATE INDEX FilesRelativePathIdx ON Files(relativePath);"
            "CREATE INDEX FilesFlagsIdx ON Files(flags);"
        )

        def add(domain: str, relative: str, content: bytes | Path) -> None:
            file_id = compute_file_id(domain, relative)
            target = backup / file_id[:2] / file_id
            target.parent.mkdir(exist_ok=True)
            size = content.stat().st_size if isinstance(content, Path) else len(content)
            key = _wrapped_key(class_key) if password is not None else None
            if key is None:
                data = content.read_bytes() if isinstance(content, Path) else content
                target.write_bytes(data)
            elif isinstance(content, Path):
                encrypt_file_from_path(content, target, key, 3, keys)
            else:
                target.write_bytes(encrypt_file(content, key, 3, keys))
            blob = build_mbfile_blob(size, encryption_key=key, protection_class=3)
            conn.execute(
                "INSERT INTO Files VALUES (?, ?, ?, 1, ?)", (file_id, domain, relative, blob)
            )

        add("HomeDomain", "Library/SMS/sms.db", sms)
        madrid = plistlib.dumps({"CloudKitSyncingEnabled": True}, fmt=plistlib.FMT_BINARY)
        add("HomeDomain", "Library/Preferences/com.apple.madrid.plist", madrid)
        for i in range(other_files):
            add("CameraRollDomain", f"Media/DCIM/100APPLE/IMG_{i:04d}.HEIC", os.urandom(20000 + i))
        conn.commit()
        conn.close()

        if password is not None:
            encrypt_file_from_path(manifest, backup / "Manifest.db", manifest_key, 3, keys)
        else:
            (backup / "Manifest.db").write_bytes(manifest.read_bytes())
    return backup


def _number(i: int, rng: random.Random) -> str:
    local = f"555{101 + i % 899:04d}"
    area = 202 + i // 899
    styles = (
        f"+1{area}{local}",
        f"({area}) {local[:3]}-{local[3:]}",
        f"{area}{local}",
        f"+49 151 {23000000 + i}",
        f"0044 7911 {120000 + i}",
    )
    return styles[0] if rng.random() < 0.5 else styles[i % len(styles)]


def _text(rng: random.Random, i: int) -> str:
    return f"{rng.choice(_TEXTS)} #{i}"


def _sms(
    when: int, thread: int, person: tuple[str, str], sent: bool, body: str, **columns: str
) -> str:
    name, number = person
    record = {
        "_id": str(when),
        "thread_id": str(thread),
        "address": number,
        "date": str(when * 1000 + 123),
        "date_sent": "0" if sent else str(when * 1000),
        "read": "1",
        "type": "2" if sent else "1",
        "body": body,
        "sub_id": "1",
        "creator": "com.google.android.apps.messaging",
        **columns,
    }
    if name:
        record["__display_name"] = name
    return json.dumps(record, ensure_ascii=False)


def _mms(
    rng: random.Random,
    when: int,
    thread: int,
    people: list[tuple[str, str]],
    sent: bool,
    *,
    text: str | None = None,
    photo: str | None = None,
    parts: list[dict[str, str]] | None = None,
    rcs: bool = False,
    **columns: str,
) -> str:
    others = list(people)
    if sent:
        sender = {"address": "insert-address-token", "type": "137", "charset": "106"}
    else:
        name, number = others.pop(rng.randrange(len(others)))
        sender = {"address": number, "type": "137", "charset": "106", "__display_name": name}
        others.append(("", OWNER))
    recipients = [{"address": number, "type": "151", "charset": "106"} for _, number in others]
    if rcs:
        columns = {
            "creator": "com.google.android.apps.messaging",
            "tr_id": f"proto:{when:x}",
        } | columns
        recipients.insert(0, {"address": sender["address"], "type": "130", "charset": "106"})
    if parts is None:
        parts = [{"seq": "-1", "ct": "application/smil", "cl": "smil.xml", "text": "<smil/>"}]
    if text is not None:
        parts.append({"seq": "0", "ct": "text/plain", "chset": "106", "text": text})
    if photo is not None:
        parts.append(
            {"seq": "0", "ct": "image/jpeg", "cl": "IMG.jpg", "_data": f"{_PARTS}/{photo}"}
        )
    record = {
        "_id": str(when),
        "thread_id": str(thread),
        "date": str(when),
        "date_sent": "0",
        "msg_box": "2" if sent else "1",
        "read": "1",
        "m_type": "128" if sent else "132",
        "ct_t": "application/vnd.wap.multipart.related",
        "__sender_address": sender,
        "__recipient_addresses": recipients,
        "__parts": parts,
        **columns,
    }
    return json.dumps(record, ensure_ascii=False)


def _write_messages(path: Path, count: int) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(SMS_SCHEMA.read_text(encoding="utf-8"))
    conn.execute(
        "INSERT INTO handle (ROWID, id, country, service) VALUES (1, '+12025550101', 'us', 'SMS')"
    )
    conn.execute(
        "INSERT INTO chat (ROWID, guid, style, chat_identifier, service_name, account_login)"
        " VALUES (1, 'any;-;+12025550101', 45, '+12025550101', 'SMS', 'E:')"
    )
    conn.execute("INSERT INTO chat_handle_join VALUES (1, 1)")
    # A group that the export has too: the same people, one week later.
    conn.execute(
        "INSERT INTO handle (ROWID, id, country, service) VALUES (2, '+12025550102', 'us', 'SMS')"
    )
    conn.execute(
        "INSERT INTO chat (ROWID, guid, style, chat_identifier, service_name, account_login)"
        " VALUES (2, 'any;+;chat20251231', 43, 'chat20251231', 'SMS', 'E:')"
    )
    conn.executemany("INSERT INTO chat_handle_join VALUES (2, ?)", [(1,), (2,)])
    start = (1797000000 - _APPLE_EPOCH) * 1_000_000_000
    for i in range(count):
        date = start + i * 3_600_000_000_000
        conn.execute(
            "INSERT INTO message (ROWID, guid, text, handle_id, service, date, is_from_me, is_read)"
            " VALUES (?, ?, ?, 1, 'SMS', ?, ?, 1)",
            (i + 1, f"SAMPLE-{i:08d}", f"Already on the iPhone {i}", date, i % 2),
        )
        chat = 2 if i % 10 == 9 else 1
        conn.execute("INSERT INTO chat_message_join VALUES (?, ?, ?)", (chat, i + 1, date))
    conn.execute("INSERT INTO chat_service (service, chat) SELECT service_name, ROWID FROM chat")
    conn.commit()
    conn.close()


def _wrapped_key(class_key: bytes) -> bytes:
    return struct.pack("<I", 3) + aes_key_wrap(class_key, os.urandom(32))


def _keybag(password: str, class_key: bytes, iterations: int) -> bytes:
    keybag = Keybag()
    keybag.salt, keybag.iterations = os.urandom(20), iterations
    keybag.dpsl, keybag.dpic = os.urandom(20), iterations
    wrapped = aes_key_wrap(derive_key_from_password(password, keybag), class_key)
    fields = (
        (b"VERS", struct.pack(">I", 5)),
        (b"TYPE", struct.pack(">I", 1)),
        (b"UUID", os.urandom(16)),
        (b"SALT", keybag.salt),
        (b"ITER", struct.pack(">I", keybag.iterations)),
        (b"DPWT", struct.pack(">I", 1)),
        (b"DPIC", struct.pack(">I", keybag.dpic)),
        (b"DPSL", keybag.dpsl),
        (b"UUID", os.urandom(16)),
        (b"CLAS", struct.pack(">I", 3)),
        (b"WRAP", struct.pack(">I", 2)),
        (b"KTYP", struct.pack(">I", 0)),
        (b"WPKY", wrapped),
    )
    return b"".join(tag + struct.pack(">I", len(value)) + value for tag, value in fields)


def _write_plist(path: Path, content: dict[str, object]) -> None:
    path.write_bytes(plistlib.dumps(content))
