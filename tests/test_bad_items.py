"""One bad item is named and costs nothing else. A new picture is never taken for an old one."""

from __future__ import annotations

import json
import zipfile

from green2blue.accounting import LeftOut
from green2blue.pipeline import run_pipeline
from green2blue.testing.sample import make_iphone_backup

BOB = "+12025550101"


def _sms(body, date="1700000000000"):
    return json.dumps({"address": BOB, "body": body, "date": date, "type": "1"})


def _photo(name, *, data=True):
    part = {"ct": "image/jpeg", "cl": name}
    if data:
        part["_data"] = f"/data/app_parts/{name}"
    return json.dumps(
        {
            "date": "1700000000",
            "msg_box": "1",
            "m_type": "132",
            "__sender_address": {"address": BOB, "type": "137"},
            "__recipient_addresses": [{"address": "+12025550100", "type": "151"}],
            "__parts": [part],
        }
    )


def _export(path, lines, files=(), damage=None):
    with zipfile.ZipFile(path, "w") as out:
        out.writestr("messages.ndjson", "\n".join(lines))
        for name, content in files:
            out.writestr(f"data/{name}", content)
    if damage:
        path.write_bytes(path.read_bytes().replace(damage, b"X" * len(damage), 1))
    return path


def test_bad_items_are_named_and_the_rest_arrives(tmp_path):
    lines = [
        _sms("good"),
        _sms("impossible date", date="1" + "0" * 20),
        _sms("half an emoji \ud83d"),
        "[" * 100000,
        _photo("broken.jpg"),
        _photo("nowhere.jpg", data=False),
    ]
    files = [("broken.jpg", b"JPEG" + b"a" * 5000 + b"HERE" + b"b" * 5000)]
    export = _export(tmp_path / "messages.zip", lines, files, damage=b"HERE")
    backup = make_iphone_backup(tmp_path / "Backup")

    account = run_pipeline(export, str(backup), password="demo").account

    assert (account.lines, account.messages) == (6, 4)
    assert account.left_out == {LeftOut.UNREADABLE: 2}
    assert (account.photos, account.files_damaged, account.files_missing) == (1, 1, 1)


def test_a_new_picture_of_the_same_second_is_added(tmp_path):
    old, new = ("old.jpg", b"old" * 100), ("new.jpg", b"new picture" * 100)
    backup = make_iphone_backup(tmp_path / "Backup")
    first = _export(tmp_path / "first.zip", [_photo("old.jpg")], [old])
    run_pipeline(first, str(backup), password="demo")

    second = _export(tmp_path / "second.zip", [_photo("new.jpg"), _photo("old.jpg")], [new, old])
    result = run_pipeline(second, str(backup), password="demo")

    assert (result.account.messages, result.account.photos) == (1, 1)
    assert result.account.left_out == {LeftOut.ALREADY_THERE: 1}
    assert result.total_attachments_copied == 1
