"""Reactions that came as text go to the message they quote, and to no other one."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing

import pytest

from green2blue.accounting import Account, LeftOut
from green2blue.converter.message_converter import convert_messages
from green2blue.ios.sms_db import SMSDatabase
from green2blue.parser.ndjson_parser import parse_lines
from green2blue.pipeline import run_pipeline
from green2blue.testing.sample import make_android_export, make_iphone_backup

ME, BOB, CAT = "+12025550100", "+12025550101", "+12025550102"
NOON = 1700000000
DAY = 24 * 3600


def _convert(*lines, account=None):
    """Lines are (text, sent), one minute apart, or (text, sent, seconds after noon)."""
    records = [
        {
            "_id": str(i),
            "thread_id": "1",
            "address": BOB,
            "date": str((NOON + (rest[0] if rest else i * 60)) * 1000),
            "type": "2" if sent else "1",
            "body": text,
        }
        for i, (text, sent, *rest) in enumerate(lines)
    ]
    messages = list(parse_lines(json.dumps(r) for r in reversed(records)))
    return convert_messages(messages, account=account, reactions="tapback").messages


def _reactions(messages):
    texts = {m.guid: m.text for m in messages}
    return [
        (texts[m.tapback.target_guid], m.tapback.kind, m.tapback.emoji)
        for m in messages
        if m.tapback
    ]


@pytest.mark.parametrize(
    ("text", "kind", "emoji"),
    [
        ("Loved “Tea at 5?”", 2000, None),
        ('Laughed at "Tea at 5?"', 2003, None),
        ("Emphasized “Tea at 5?”", 2004, None),
        ("Questioned “Tea at 5?”", 2005, None),
        ("Reacted 🎉 to “Tea at 5?”", 2006, "🎉"),
        ("👍 to “Tea at 5?”", 2001, None),
        ("\u200a\u200b❤️\u200b के लिए \u200aTea at 5?\u200a\u200a", 2000, None),
        ("\u200a\u200b👍🏽\u200b to \u200aTea at 5?\u200a\u200a", 2006, "👍🏽"),
        ("„Tea at 5?“ ein Herz hinzugefügt", 2000, None),
        ("Gefällt nicht: „Tea at 5?“", 2002, None),
        ("Hat mit 🐈 auf „Tea at 5?“ reagiert", 2006, "🐈"),
        ("N’aime pas “Tea at 5?”", 2002, None),
        ("Aimé « Tea at 5? »", 2001, None),
        ("Le encanta “Tea at 5?”", 2000, None),
        ("Satte spørsmålstegn ved “Tea at 5?”", 2005, None),
        ("Zaśmiał się z “Tea at 5?”", 2003, None),
        ("Понравилось «Tea at 5?»", 2001, None),
        ("對「Tea at 5?」按倒讚", 2002, None),
        ("對「Tea at 5?」做出 🐈 反應", 2006, "🐈"),
        ("Líbilo se „Tea at 5?“", 2001, None),
        ("nevetett rajta: „Tea at 5?”", 2003, None),
        ("Đã nhấn mạnh “Tea at 5?”", 2004, None),
        ("Реакция 🐈 към “Tea at 5?”", 2006, "🐈"),
    ],
)
def test_every_language(text, kind, emoji):
    assert _reactions(_convert(("Tea at 5?", True), (text, False))) == [("Tea at 5?", kind, emoji)]


@pytest.mark.parametrize(
    "lines",
    [
        [("I read a book", True), ("Loved “Dune”", False)],
        [("ok", True), ("ok", False), ("Liked “ok”", False)],
        [("Liked “see you”", False), ("see you", True)],
        [("Tea", True), ("Reacted badly to “Tea”", False)],
        [("Tea", True), ("Removed a heart from “Tea”", False)],
        [("It is late", True), ("Liked “It…”", False)],
        [("no picture", True), ("Loved an image", False)],
    ],
    ids=["a book", "two of them", "later", "no emoji", "nothing to remove", "short", "no image"],
)
def test_what_is_not_certain_stays_a_text(lines):
    messages = _convert(*lines)
    assert sorted(m.text for m in messages) == sorted(text for text, *_ in lines)
    assert _reactions(messages) == []


def test_the_message_of_this_week_is_meant_and_not_the_one_of_last_year():
    messages = _convert(
        ("Happy birthday!", True, 0),
        ("Happy birthday!", True, 366 * DAY),
        ("Loved “Happy birthday!”", False, 366 * DAY + 60),
    )
    (reaction,) = [m for m in messages if m.tapback]
    target = next(m for m in messages if m.guid == reaction.tapback.target_guid)
    assert target.date > reaction.date - DAY * 1_000_000_000


def test_an_older_iphone_quotes_only_the_beginning():
    long = "The plumber comes at nine tomorrow morning, can you let him in please?"
    messages = _convert((long, True), (f"Liked “{long[:50]}…”", False))
    assert _reactions(messages) == [(long, 2001, None)]


def test_a_reaction_that_was_taken_back_or_changed_is_gone():
    account = Account()
    messages = _convert(
        ("Tea?", True),
        ("Liked “Tea?”", False),
        ("Removed a like from “Tea?”", False),
        ("Cake?", True),
        ("Liked “Cake?”", False),
        ("Loved “Cake?”", False),
        account=account,
    )
    assert _reactions(messages) == [("Cake?", 2000, None)]
    assert account.left_out == {LeftOut.REACTION_GONE: 3}


def _rows(path):
    with closing(sqlite3.connect(path)) as conn:
        return conn.execute(
            "SELECT t.text, m.associated_message_type, m.associated_message_guid,"
            " m.associated_message_emoji, m.associated_message_range_length FROM message m"
            " JOIN message t ON t.guid ="
            " substr(m.associated_message_guid, instr(m.associated_message_guid, '/') + 1)"
        ).fetchall()


def test_a_reaction_finds_its_message_from_an_earlier_run(tmp_path, empty_sms_db):
    def run(*lines):
        records = [
            {"address": BOB, "date": str((NOON + i) * 1000), "type": "1", "body": line}
            for i, line in enumerate(lines)
        ]
        messages = list(parse_lines(json.dumps(r) for r in records))
        with SMSDatabase(empty_sms_db) as db:
            return db.inject(convert_messages(messages, reactions="tapback"))

    assert run("Tea?").messages_inserted == 1
    assert run("Tea?", "Reacted 🎉 to “Tea?”").messages_inserted == 1
    assert run("Tea?", "Reacted 🎉 to “Tea?”").messages_inserted == 0
    ((text, kind, _, emoji, length),) = _rows(empty_sms_db)
    assert (text, kind, emoji, length) == ("Tea?", 2006, "🎉", 4)


def test_reactions_are_counted_so_that_the_lines_add_up(tmp_path):
    export = tmp_path / "messages.zip"
    tally = make_android_export(export, messages=60, photos=5)
    backup = str(make_iphone_backup(tmp_path / "Backup"))
    account = run_pipeline(export, backup, password="demo", reactions="tapback").account
    assert account.balanced
    assert account.reactions == tally.reactions
    assert account.left_out[LeftOut.REACTION_GONE] == tally.reactions_gone
