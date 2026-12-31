"""Every message comes into the right conversation, and none is taken for a duplicate."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing

import pytest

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
        _mms(1700000120, "insert-address-token", [ME], sent=True, text="my own", thread=2),
        _mms(1700000180, ME, [BOB], text="from my tablet", thread=1),
        _mms(1700000240, ME, [CAT], sent=True, text="hi", thread=3),
    )

    chats = {m.text: m.chat_identifier for m in result.messages}
    assert chats == {
        "hello": BOB,
        "who wrote this?": BOB,
        "and this?": BOB,
        "my own": ME,
        "from my tablet": BOB,
        "hi": CAT,
    }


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


def test_the_owner_is_known_from_received_rcs_alone(tmp_path):
    """Google Messages names the sender of a received RCS message once more as a recipient."""
    result = _convert(
        tmp_path,
        _mms(1700000000, BOB, [BOB, ME], text="one", thread=1),
        _mms(1700000060, CAT, [CAT, ME], text="two", thread=2),
        _mms(1700000120, BOB, [BOB, CAT, ME], text="all", thread=3),
    )

    chats = {m.text: m.group_members or m.chat_identifier for m in result.messages}
    assert chats == {"one": BOB, "two": CAT, "all": (BOB, CAT)}


def _add_iphone_group(path, service, name="chat4711", people=(BOB, CAT)):
    """A group that the person started on the iPhone, with one message in it."""
    with closing(sqlite3.connect(path)) as conn, conn:
        chat = conn.execute(
            "INSERT INTO chat (guid, style, chat_identifier, service_name) VALUES (?, 43, ?, ?)",
            (f"any;+;{name}", name, service),
        ).lastrowid
        for person in people:
            handle = conn.execute(
                "INSERT INTO handle (id, service) VALUES (?, ?)", (person, service)
            ).lastrowid
            conn.execute("INSERT INTO chat_handle_join VALUES (?, ?)", (chat, handle))
        message = conn.execute(
            "INSERT INTO message (guid, text, service, date, ck_chat_id) VALUES (?, ?, ?, 1, ?)",
            (f"iphone-{name}", "Written on the iPhone", service, f"cloud-{name}"),
        ).lastrowid
        conn.execute("INSERT INTO chat_message_join VALUES (?, ?, 1)", (chat, message))


def _chats(path):
    """The texts in each group, by the name of the chat."""
    with closing(sqlite3.connect(path)) as conn:
        found = {}
        for name, text in conn.execute(
            "SELECT c.chat_identifier, m.text FROM chat c JOIN chat_message_join j"
            " ON j.chat_id = c.ROWID JOIN message m ON m.ROWID = j.message_id WHERE c.style = 43"
        ):
            found.setdefault(name, set()).add(text)
        return found


@pytest.mark.parametrize("service", ["SMS", "RCS", "iMessage"])
def test_a_group_that_is_on_the_iphone_goes_on_there(tmp_path, empty_sms_db, service):
    _add_iphone_group(empty_sms_db, service)
    _add_iphone_group(empty_sms_db, "SMS", "chat5", (BOB, CAT, DAN))
    android = [
        _mms(1700000000, BOB, [ME, CAT], text="Written on the Android phone"),
        _mms(1700000000, CAT, [ME], text="to me alone", thread=1),
    ]

    for expected in (2, 0):
        with SMSDatabase(empty_sms_db) as db:
            assert db.inject(_convert(tmp_path, *android)).messages_inserted == expected

    assert _chats(empty_sms_db) == {
        "chat4711": {"Written on the iPhone", "Written on the Android phone"},
        "chat5": {"Written on the iPhone"},
    }
    with closing(sqlite3.connect(empty_sms_db)) as conn:
        assert conn.execute(
            "SELECT COUNT(*) FROM chat_handle_join WHERE chat_id = 1"
        ).fetchone() == (2,)
        assert conn.execute(
            "SELECT ck_chat_id FROM message WHERE text LIKE '% Android phone'"
        ).fetchone() == ("cloud-chat4711",)


def test_of_two_groups_with_the_same_people_the_last_used_goes_on(tmp_path, empty_sms_db):
    _add_iphone_group(empty_sms_db, "iMessage", "blue")
    _add_iphone_group(empty_sms_db, "SMS", "green")
    first = [
        _mms(1700000000, BOB, [ME, CAT], text="old", thread=7),
        _mms(1700000060, CAT, [ME, BOB], text="new", thread=8),
    ]
    later = [
        _mms(1700000120, BOB, [ME, CAT], text="old again", thread=7),
        _mms(1700000180, BOB, [ME, CAT], text="third", thread=9),
    ]

    with SMSDatabase(empty_sms_db) as db:
        db.inject(_convert(tmp_path, *first))
    after_first = _chats(empty_sms_db)
    assert after_first["green"] == {"Written on the iPhone", "new"}
    assert after_first["blue"] == {"Written on the iPhone"}
    assert {"old"} in after_first.values()

    with SMSDatabase(empty_sms_db) as db:
        assert db.inject(_convert(tmp_path, *first, *later)).messages_inserted == 2
    after_second = _chats(empty_sms_db)
    assert after_second["green"] == {"Written on the iPhone", "new"}
    assert {"old", "old again"} in after_second.values()
