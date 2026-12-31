"""Groups stay one conversation, and no picture is taken for a duplicate."""

from __future__ import annotations

import json

from green2blue.converter.message_converter import convert_messages
from green2blue.ios.sms_db import SMSDatabase
from green2blue.parser.ndjson_parser import parse_ndjson

ME, BOB, CAT, DAN = "+12025550100", "+12025550101", "+12025550102", "+12025550103"


def _mms(date, sender, to, *, sent=False, text=None, photo=None, thread=7):
    part = (
        {"ct": "image/jpeg", "_data": f"/data/app_parts/{photo}", "cl": photo}
        if photo
        else {"ct": "text/plain", "text": text}
    )
    return {
        "date": str(date),
        "msg_box": "2" if sent else "1",
        "thread_id": str(thread),
        "__sender_address": {"address": sender, "type": "137"},
        "__recipient_addresses": [{"address": n, "type": "151"} for n in to],
        "__parts": [part],
    }


def _convert(tmp_path, *records):
    path = tmp_path / "messages.ndjson"
    path.write_text("\n".join(json.dumps(r) for r in records), encoding="utf-8")
    return convert_messages(list(parse_ndjson(path)), "US")


def test_sent_and_received_group_messages_share_one_chat(tmp_path):
    result = _convert(
        tmp_path,
        _mms(1700000000, "insert-address-token", [BOB, CAT], sent=True, text="to both"),
        _mms(1700000060, BOB, [ME, CAT], text="from bob"),
        _mms(1700000120, CAT, [ME, BOB], text="from cat"),
    )

    assert {m.group_members for m in result.messages} == {(BOB, CAT)}
    assert len(result.chats) == 1
    assert not any("token" in h.id for h in result.handles)


def test_group_stays_whole_when_a_member_joins(tmp_path):
    result = _convert(
        tmp_path,
        _mms(1700000000, BOB, [ME], text="just us", thread=1),
        _mms(1700000060, BOB, [ME, CAT], text="before"),
        _mms(1700000120, BOB, [ME, CAT, DAN], text="after"),
    )

    by_text = {m.text: m for m in result.messages}
    assert by_text["just us"].group_members == ()
    assert by_text["before"].group_members == by_text["after"].group_members == (BOB, CAT, DAN)


def test_photos_of_one_second_are_all_kept_and_added_once(tmp_path, empty_sms_db):
    photos = [_mms(1700000000, BOB, [ME], photo=f"PART_{i}.jpg", thread=1) for i in range(3)]

    first = _convert(tmp_path, *photos)
    assert len(first.messages) == 3
    with SMSDatabase(empty_sms_db) as db:
        assert db.inject(first).messages_inserted == 3
        again = db.inject(_convert(tmp_path, *photos, _mms(1700000000, BOB, [ME], photo="new.jpg")))
    assert (again.messages_inserted, again.messages_skipped) == (1, 3)


def test_the_same_record_twice_is_added_once(tmp_path):
    photo = _mms(1700000000, BOB, [ME], photo="PART_1.jpg", thread=1)
    assert len(_convert(tmp_path, photo, photo).messages) == 1
