"""What a message says and carries arrives whole. All cases are parsed export lines."""

from __future__ import annotations

import json
import zipfile

from green2blue.accounting import Account, LeftOut
from green2blue.converter.message_converter import convert_messages
from green2blue.parser.ndjson_parser import parse_lines
from green2blue.parser.zip_reader import open_export_zip

ME, BOB = "+12025550100", "+12025550101"


def _mms(*parts, **columns):
    return {
        "date": "1700000000",
        "msg_box": "1",
        "m_type": "132",
        "__sender_address": {"address": BOB, "type": "137"},
        "__recipient_addresses": [{"address": ME, "type": "151"}],
        "__parts": list(parts),
        **columns,
    }


def _convert(*records, account=None):
    return convert_messages(list(parse_lines(json.dumps(r) for r in records)), account=account)


def _text(*parts, **columns):
    (message,) = _convert(_mms(*parts, **columns)).messages
    return message.text


def test_text_with_a_charset_or_in_html_is_kept():
    plain = {"ct": "text/plain; charset=utf-8", "text": "Hello"}
    html = {
        "ct": "text/html",
        "text": "<html><head><style>b{}</style></head><p>Hello</p><p>Tom &amp; <b>Mia</b><br>Bye",
    }
    assert _text(plain) == "Hello"
    assert _text(html) == "Hello\nTom & Mia\nBye"
    assert _text(plain, {"ct": "text/html", "text": "<p>Hello</p>"}) == "Hello"


def test_the_subject_is_the_first_line_with_its_accents():
    text = {"ct": "text/plain", "text": "See you at eight"}
    garbled = "Café mañana 🎂".encode().decode("latin-1")
    assert _text(text, sub=garbled, sub_cs="106") == "Café mañana 🎂\nSee you at eight"
    assert _text(sub="Only a subject") == "Only a subject"
    assert _text(text, sub="Café") == "Café\nSee you at eight"
    assert _text(text, sub="NoSubject") == "See you at eight"


def test_a_contact_card_in_the_database_becomes_a_file():
    card = "BEGIN:VCARD\nFN:Ada\nEND:VCARD"
    (message,) = _convert(_mms({"ct": "text/x-vCard", "text": card, "cl": "ada.vcf"})).messages
    (attachment,) = message.attachments
    assert (attachment.transfer_name, attachment.inline_content) == ("ada.vcf", card.encode())
    assert attachment.total_bytes == len(card)


def test_a_message_that_was_never_downloaded_or_sent_has_its_own_reason():
    notice = {"date": "1700000000", "m_type": "130", "msg_box": "1", "_id": "5"}
    draft = {"address": BOB, "body": "I never", "date": "1700000000123", "type": "3"}
    account = Account()
    result = _convert(notice, draft, account=account)
    assert result.messages == []
    assert account.left_out == {LeftOut.EMPTY: 1, LeftOut.DRAFT: 1}


def test_an_odd_column_does_not_cost_the_message():
    (message,) = _convert(
        {"address": BOB, "body": "hi", "date": "1700000000123", "type": "1", "sub_id": ""}
    ).messages
    assert message.text == "hi"


def test_a_failed_picture_message_is_the_owners():
    (message,) = _convert(_mms({"ct": "text/plain", "text": "too big"}, msg_box="5")).messages
    assert message.is_from_me


def test_pictures_that_the_app_renamed_are_found(tmp_path):
    renamed = {
        "PART_1_plain.jpg": "PART_1_plain.jpg",
        "PART_2_x#1.jpg": "PART_2_x",
        "PART_3_what?.jpg": "PART_3_what",
        "PART_4_a%20b.jpg": "PART_4_a b.jpg",
        "PART_5_a%2Fb.jpg": "PART_5_a/b.jpg",
        "PART_6_50% off.jpg": "PART_6_50\ufffd",
    }
    path = tmp_path / "export.zip"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("messages.ndjson", "")
        for name in renamed.values():
            archive.writestr(f"data/{name}", name)
    with open_export_zip(path) as export:
        for android, name in renamed.items():
            member = export.find_media(f"/data/user_de/0/app_parts/{android}")
            assert export.open_media(member).read() == name.encode()
        assert export.find_media("/data/user_de/0/app_parts/PART_7_100%.jpg") is None
