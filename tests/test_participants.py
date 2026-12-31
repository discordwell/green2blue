"""Every message comes into the right conversation, and none is taken for a duplicate."""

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


def _sms(address, body, *, date=1700000000123, sent=False, thread=1, **columns):
    return {
        "address": address,
        "body": body,
        "date": str(date),
        "type": "2" if sent else "1",
        "thread_id": str(thread),
        **columns,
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


def test_a_business_address_keeps_its_own_chat(tmp_path):
    """Regression: the digits in an address were taken for a phone number."""
    result = _convert(
        tmp_path,
        _mms(1700000000, "google24@rbm.goog", [ME], text="Your order", thread=1),
        _mms(1700000060, "x7kq2v", [ME], text="Your code", thread=2),
        _sms("Köln Bus 24", "Line 7 is late", thread=3),
        _sms("Kiosk24@Example.com", "By mail", thread=4),
        _mms(1700000120, BOB, [ME], text="hello", thread=5),
    )

    assert {m.text: m.chat_identifier for m in result.messages} == {
        "Your order": "google24@rbm.goog",
        "Your code": "x7kq2v",
        "Line 7 is late": "Köln Bus 24",
        "By mail": "kiosk24@example.com",
        "hello": BOB,
    }


def test_a_message_without_a_sender_goes_to_its_thread_and_not_to_the_owner(tmp_path):
    result = _convert(
        tmp_path,
        _sms(BOB, "hello"),
        _mms(1700000060, "insert-address-token", [ME], text="who wrote this?", thread=1),
        _sms("", "and this?"),
    )

    assert {m.chat_identifier for m in result.messages} == {BOB}


def test_two_groups_of_the_same_people_stay_apart(tmp_path):
    result = _convert(
        tmp_path,
        _mms(1700000000, BOB, [ME, CAT], text="holiday", thread=7),
        _mms(1700000060, CAT, [ME, BOB], text="work", thread=8),
        _mms(1700000120, BOB, [ME, CAT], text="sun!", thread=7),
    )

    chat = {m.text: m.chat_identifier for m in result.messages}
    assert chat["holiday"] == chat["sun!"] != chat["work"]
    assert len(result.chats) == 2


def test_the_address_of_an_rcs_group_is_not_a_member(tmp_path):
    token = "d4vtcnrrgy2damjzgu4tghztircdqmzqgi3tsnrx"
    result = _convert(
        tmp_path,
        _mms(1700000000, BOB, [ME, CAT, "k9x2" * 12 + "@rcs.google.com"], text="one"),
        _mms(1700000060, token, [ME, BOB, CAT], text="two"),
        _mms(1700000120, CAT, [ME], text="names only its sender"),
    )

    assert {m.group_members for m in result.messages} == {(BOB, CAT)}
    assert len(result.chats) == 1


def test_a_silent_member_does_not_make_the_owner_a_member(tmp_path):
    result = _convert(
        tmp_path,
        _mms(1700000000, BOB, [ME, CAT], text="cat never answers"),
        _sms(CAT, "but texts"),
    )

    assert {m.group_members for m in result.messages} == {(BOB, CAT), ()}


def test_a_photo_sent_to_oneself_does_not_make_the_owner_a_member(tmp_path):
    result = _convert(
        tmp_path,
        _mms(1700000000, "insert-address-token", [ME], sent=True, text="note", thread=1),
        _mms(1700000060, BOB, [ME], text="hello", thread=2),
    )

    assert {m.text: m.chat_identifier for m in result.messages} == {"note": ME, "hello": BOB}


def test_a_text_to_several_numbers_is_a_group(tmp_path):
    result = _convert(
        tmp_path,
        _sms(f"{BOB} {CAT}", "to both", sent=True, thread=3),
        _sms("(202) 555-0101; (202) 555-0102", "to both again", sent=True, thread=3),
        _sms("+49 151 23000000", "one number", thread=4),
    )

    chats = {m.text: m.group_members or m.chat_identifier for m in result.messages}
    assert chats == {
        "to both": (BOB, CAT),
        "to both again": (BOB, CAT),
        "one number": "+4915123000000",
    }


def test_a_foreign_number_written_in_two_ways_is_one_person(tmp_path):
    result = _convert(
        tmp_path,
        _sms("+4915123000000", "with the country"),
        _sms("0151 23000000", "without it", date=1700000100123),
        _mms(1700000200, "015123000000", [ME], text="and a picture message", thread=1),
    )

    assert {m.chat_identifier for m in result.messages} == {"+4915123000000"}


def test_equal_texts_are_repeats_only_when_android_counts_them_once(tmp_path):
    first = _mms(1700000000, BOB, [ME], text="ok", thread=1) | {"_id": "11"}
    second = first | {"_id": "12"}
    texts = [_sms(BOB, "ha", _id="21"), _sms(BOB, "ha", _id="22")]

    result = _convert(tmp_path, first, second, second, *texts, texts[0])

    assert sorted(m.text for m in result.messages) == ["ha", "ha", "ok", "ok"]
    assert result.skipped_count == 2
