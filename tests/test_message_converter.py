"""Tests for message converter."""

from __future__ import annotations

from green2blue.converter.message_converter import convert_messages
from green2blue.converter.timestamp import unix_ms_to_ios_ns, unix_s_to_ios_ns
from green2blue.models import (
    AndroidMMS,
    AndroidSMS,
    CKStrategy,
    MMSAddress,
    MMSPart,
    compute_chat_guid,
)


def _make_sms(address="+12025551234", body="hello", date=1700000000000, type_=1, read=1):
    return AndroidSMS(
        address=address,
        body=body,
        date=date,
        type=type_,
        read=read,
    )


def _make_mms(
    addresses=None,
    parts=None,
    msg_box=1,
    date=1700000000,
    date_sent=None,
):
    if addresses is None:
        addresses = (
            MMSAddress(address="+12025551234", type=137),
            MMSAddress(address="+12025559876", type=151),
        )
    if parts is None:
        parts = (MMSPart(content_type="text/plain", text="MMS body"),)
    return AndroidMMS(
        date=date,
        msg_box=msg_box,
        addresses=addresses,
        parts=parts,
        date_sent=date_sent,
    )


class TestSMSConversion:
    def test_received_sms(self):
        result = convert_messages([_make_sms(type_=1)])
        assert len(result.messages) == 1
        msg = result.messages[0]
        assert not msg.is_from_me
        assert not msg.is_sent
        assert msg.text == "hello"
        assert msg.service == "SMS"
        assert msg.guid.startswith("green2blue:")

    def test_sent_sms(self):
        result = convert_messages([_make_sms(type_=2)])
        msg = result.messages[0]
        assert msg.is_from_me
        assert msg.is_sent
        assert not msg.is_delivered
        assert not msg.is_read
        assert msg.date_read == 0
        assert msg.date_delivered == 0

    def test_outgoing_sms_types_are_from_me(self):
        """OUTBOX(4)/FAILED(5)/QUEUED(6)/DRAFT(3) are owner-authored, not received.

        Regression: these were previously classified as received (only type==2
        counted as sent), so a user's own un-delivered messages showed up in
        Messages as if the *contact* had sent them.
        """
        for outgoing_type in (2, 3, 4, 5, 6):
            result = convert_messages([_make_sms(type_=outgoing_type)])
            msg = result.messages[0]
            assert msg.is_from_me, f"SMS type {outgoing_type} should be from me"
            assert msg.is_sent, f"SMS type {outgoing_type} should be is_sent"

    def test_inbox_sms_is_received(self):
        result = convert_messages([_make_sms(type_=1)])
        assert not result.messages[0].is_from_me

    def test_unknown_sms_type_defaults_to_received(self):
        """An unrecognized/vendor type stays received rather than guessing sent."""
        result = convert_messages([_make_sms(type_=99)])
        assert not result.messages[0].is_from_me

    def test_handle_created(self):
        result = convert_messages([_make_sms()])
        assert len(result.handles) == 1
        assert result.handles[0].id == "+12025551234"
        assert result.handles[0].service == "SMS"
        assert result.handles[0].country == "us"

    def test_chat_created_1to1(self):
        result = convert_messages([_make_sms()])
        assert len(result.chats) == 1
        chat = result.chats[0]
        assert chat.style == 45
        assert chat.guid == "any;-;+12025551234"

    def test_timestamp_conversion(self):
        sms = _make_sms(date=1700000000000)
        result = convert_messages([sms])
        msg = result.messages[0]
        expected_ns = unix_ms_to_ios_ns(1700000000000)
        assert msg.date == expected_ns

    def test_unread_message(self):
        result = convert_messages([_make_sms(read=0)])
        msg = result.messages[0]
        assert not msg.is_read
        assert msg.date_read == 0

    def test_phone_normalization(self):
        sms = _make_sms(address="(202) 555-1234")
        result = convert_messages([sms], country="US")
        assert result.messages[0].handle_id == "+12025551234"

    def test_multiple_conversations(self):
        sms1 = _make_sms(address="+12025551111")
        sms2 = _make_sms(address="+12025552222")
        result = convert_messages([sms1, sms2])
        assert len(result.handles) == 2
        assert len(result.chats) == 2

    def test_same_contact_dedup_handles(self):
        sms1 = _make_sms(address="+12025551234", date=1700000000000)
        sms2 = _make_sms(address="+12025551234", body="different", date=1700000001000)
        result = convert_messages([sms1, sms2])
        assert len(result.handles) == 1
        assert len(result.chats) == 1
        assert len(result.messages) == 2


class TestMMSConversion:
    def test_basic_mms(self):
        result = convert_messages([_make_mms()])
        assert len(result.messages) == 1
        msg = result.messages[0]
        assert msg.text == "MMS body"

    def test_mms_timestamp(self):
        mms = _make_mms(date=1700000000)
        result = convert_messages([mms])
        msg = result.messages[0]
        expected_ns = unix_s_to_ios_ns(1700000000)
        assert msg.date == expected_ns

    def test_received_mms(self):
        mms = _make_mms(msg_box=1)
        result = convert_messages([mms])
        msg = result.messages[0]
        assert not msg.is_from_me

    def test_sent_mms(self):
        mms = _make_mms(msg_box=2)
        result = convert_messages([mms])
        msg = result.messages[0]
        assert msg.is_from_me
        assert msg.is_sent

    def test_outgoing_mms_boxes_are_from_me(self):
        """SENT(2)/DRAFTS(3)/OUTBOX(4) are owner-authored, not received.

        Regression: only msg_box==2 was treated as sent, so OUTBOX/DRAFT MMS
        flipped direction and appeared to come from the contact.
        """
        for box in (2, 3, 4):
            result = convert_messages([_make_mms(msg_box=box)])
            msg = result.messages[0]
            assert msg.is_from_me, f"MMS box {box} should be from me"
            assert msg.is_sent, f"MMS box {box} should be is_sent"

    def test_unknown_mms_box_defaults_to_received(self):
        result = convert_messages([_make_mms(msg_box=99)])
        assert not result.messages[0].is_from_me

    def test_sent_mms_date_sent_used(self):
        """Sent iMessage-style MMS should use date_sent for date_delivered."""
        mms = _make_mms(msg_box=2, date=1700000000, date_sent=1700000005)
        result = convert_messages([mms], service="iMessage")
        msg = result.messages[0]
        expected_delivered = unix_s_to_ios_ns(1700000005)
        assert msg.date_delivered == expected_delivered
        # date should still use the regular date field
        expected_date = unix_s_to_ios_ns(1700000000)
        assert msg.date == expected_date

    def test_sent_sms_mms_not_marked_delivered(self):
        """Sent SMS/MMS should default to undelivered until iOS updates it."""
        mms = _make_mms(msg_box=2, date=1700000000, date_sent=1700000005)
        result = convert_messages([mms])
        msg = result.messages[0]
        assert msg.date_delivered == 0
        assert not msg.is_delivered
        assert not msg.is_read
        assert msg.date_read == 0

    def test_received_mms_date_sent_ignored(self):
        """Received MMS should not set date_delivered from date_sent."""
        mms = _make_mms(msg_box=1, date=1700000000, date_sent=1700000005)
        result = convert_messages([mms])
        msg = result.messages[0]
        # Received messages have date_delivered=0
        assert msg.date_delivered == 0

    def test_mms_with_attachment(self):
        parts = (
            MMSPart(content_type="text/plain", text="Look at this!"),
            MMSPart(
                content_type="image/jpeg",
                data_path="data/parts/photo.jpg",
                filename="photo.jpg",
            ),
        )
        mms = _make_mms(parts=parts)
        result = convert_messages([mms])
        msg = result.messages[0]
        assert msg.text == "\ufffcLook at this!"
        assert len(msg.attachments) == 1
        att = msg.attachments[0]
        assert att.mime_type == "image/jpeg"
        assert att.uti == "public.jpeg"
        assert att.transfer_name == "image000000.jpg"
        assert att.guid.startswith("at_0_")

    def test_sent_mms_preserves_original_attachment_filename(self):
        parts = (
            MMSPart(content_type="text/plain", text="Look at this!"),
            MMSPart(
                content_type="image/jpeg",
                data_path="data/parts/photo.jpg",
                filename="photo.jpg",
            ),
        )
        mms = _make_mms(parts=parts, msg_box=2)
        result = convert_messages([mms])
        att = result.messages[0].attachments[0]
        assert att.transfer_name == "photo.jpg"

    def test_mms_skips_smil_parts(self):
        parts = (
            MMSPart(content_type="application/smil", text="<smil>...</smil>"),
            MMSPart(content_type="text/plain", text="Body text"),
        )
        mms = _make_mms(parts=parts)
        result = convert_messages([mms])
        assert len(result.messages[0].attachments) == 0
        assert result.messages[0].text == "Body text"


class TestGroupMMS:
    def test_group_chat_detection(self):
        addresses = (
            MMSAddress(address="+12025551111", type=137),
            MMSAddress(address="+12025552222", type=151),
            MMSAddress(address="+12025553333", type=151),
        )
        mms = _make_mms(addresses=addresses)
        result = convert_messages([mms])
        msg = result.messages[0]
        assert len(msg.group_members) == 3

    def test_group_chat_style(self):
        addresses = (
            MMSAddress(address="+12025551111", type=137),
            MMSAddress(address="+12025552222", type=151),
            MMSAddress(address="+12025553333", type=151),
        )
        mms = _make_mms(addresses=addresses)
        result = convert_messages([mms])
        assert len(result.chats) == 1
        assert result.chats[0].style == 43

    def test_group_chat_guid_format(self):
        addresses = (
            MMSAddress(address="+12025551111", type=137),
            MMSAddress(address="+12025552222", type=151),
            MMSAddress(address="+12025553333", type=151),
        )
        mms = _make_mms(addresses=addresses)
        result = convert_messages([mms])
        chat = result.chats[0]
        assert chat.chat_identifier.startswith("chat")
        assert chat.guid.startswith("any;+;chat")
        assert chat.participants == (
            "+12025551111",
            "+12025552222",
            "+12025553333",
        )

    def test_group_handles_created(self):
        addresses = (
            MMSAddress(address="+12025551111", type=137),
            MMSAddress(address="+12025552222", type=151),
            MMSAddress(address="+12025553333", type=151),
        )
        mms = _make_mms(addresses=addresses)
        result = convert_messages([mms])
        handle_ids = {h.id for h in result.handles}
        assert "+12025551111" in handle_ids
        assert "+12025552222" in handle_ids
        assert "+12025553333" in handle_ids


class TestDuplicateDetection:
    def test_exact_duplicate_skipped(self):
        sms = _make_sms()
        result = convert_messages([sms, sms])
        assert len(result.messages) == 1
        assert result.skipped_count == 1

    def test_different_body_not_duplicate(self):
        sms1 = _make_sms(body="hello")
        sms2 = _make_sms(body="world")
        result = convert_messages([sms1, sms2])
        assert len(result.messages) == 2

    def test_different_timestamp_not_duplicate(self):
        sms1 = _make_sms(date=1700000000000)
        sms2 = _make_sms(date=1700000001000)
        result = convert_messages([sms1, sms2])
        assert len(result.messages) == 2

    def test_skip_duplicates_off(self):
        sms = _make_sms()
        result = convert_messages([sms, sms], skip_duplicates=False)
        assert len(result.messages) == 2


class TestEdgeCases:
    def test_bad_phone_skipped(self):
        # Use a genuinely invalid numeric phone number; pure ASCII words like
        # "invalid" are syntactically valid alphanumeric SMS sender IDs.
        sms = _make_sms(address="12345678")
        result = convert_messages([sms], country="XX")
        assert len(result.messages) == 0
        assert result.skipped_count == 1
        assert result.invalid_address_count == 1
        assert result.duplicate_count == 0
        assert result.unsupported_count == 0
        assert len(result.warnings) == 1

    def test_empty_input(self):
        result = convert_messages([])
        assert len(result.messages) == 0
        assert len(result.handles) == 0
        assert len(result.chats) == 0

    def test_mms_no_addresses(self):
        mms = AndroidMMS(date=1700000000, msg_box=1, addresses=(), parts=())
        result = convert_messages([mms])
        assert len(result.messages) == 0
        assert result.skipped_count == 1

    def test_intl_access_prefix_not_dropped(self):
        # A foreign contact stored with the "00" international access prefix
        # used to fail normalization and silently drop the whole message.
        sms = _make_sms(address="00491701234567")
        result = convert_messages([sms], country="GB")
        assert result.skipped_count == 0
        assert len(result.messages) == 1
        assert result.messages[0].handle_id == "+491701234567"


class TestComputeChatGuid:
    def test_1to1_chat(self):
        guid = compute_chat_guid("+12025551234")
        assert guid == "any;-;+12025551234"

    def test_group_chat_deterministic(self):
        members = ("+12025551111", "+12025552222", "+12025553333")
        guid1 = compute_chat_guid("chat123", members)
        guid2 = compute_chat_guid("chat123", members)
        assert guid1 == guid2
        assert guid1.startswith("any;+;chat")

    def test_group_chat_order_independent(self):
        """Members are sorted, so order shouldn't matter."""
        m1 = ("+12025553333", "+12025551111", "+12025552222")
        m2 = ("+12025551111", "+12025552222", "+12025553333")
        assert compute_chat_guid("x", m1) == compute_chat_guid("x", m2)

    def test_group_vs_1to1_different(self):
        """Group and 1:1 with same identifier should produce different GUIDs."""
        guid_1to1 = compute_chat_guid("+12025551234")
        guid_group = compute_chat_guid("+12025551234", ("+12025551234", "+12025559876"))
        assert guid_1to1 != guid_group


class TestCKStrategy:
    def test_default_no_ck_metadata(self):
        """Default (none) strategy leaves CK fields at defaults."""
        result = convert_messages([_make_sms()])
        msg = result.messages[0]
        assert msg.ck_sync_state == 0
        assert msg.ck_record_id == ""
        assert msg.ck_record_change_tag == ""

    def test_none_strategy_explicit(self):
        """Explicit none strategy is same as default."""
        result = convert_messages([_make_sms()], ck_strategy=CKStrategy.NONE)
        msg = result.messages[0]
        assert msg.ck_sync_state == 0
        assert msg.ck_record_id == ""

    def test_fake_synced_sets_state_1(self):
        """Fake-synced strategy sets ck_sync_state=1."""
        result = convert_messages([_make_sms()], ck_strategy=CKStrategy.FAKE_SYNCED)
        msg = result.messages[0]
        assert msg.ck_sync_state == 1

    def test_fake_synced_generates_record_id(self):
        """Fake-synced strategy generates a 64-char hex record ID."""
        result = convert_messages([_make_sms()], ck_strategy=CKStrategy.FAKE_SYNCED)
        msg = result.messages[0]
        assert msg.ck_record_id is not None
        assert len(msg.ck_record_id) == 64
        assert all(c in "0123456789abcdef" for c in msg.ck_record_id)

    def test_fake_synced_sets_change_tag(self):
        """Fake-synced strategy sets a change tag."""
        result = convert_messages([_make_sms()], ck_strategy=CKStrategy.FAKE_SYNCED)
        msg = result.messages[0]
        assert msg.ck_record_change_tag == "1"

    def test_fake_synced_chat_metadata(self):
        """Fake-synced strategy sets CK metadata on chats too."""
        result = convert_messages([_make_sms()], ck_strategy=CKStrategy.FAKE_SYNCED)
        chat = result.chats[0]
        assert chat.ck_sync_state == 1
        assert chat.cloudkit_record_id is not None
        assert len(chat.cloudkit_record_id) == 64

    def test_pending_upload_sets_state_0(self):
        """Pending-upload strategy keeps ck_sync_state=0."""
        result = convert_messages([_make_sms()], ck_strategy=CKStrategy.PENDING_UPLOAD)
        msg = result.messages[0]
        assert msg.ck_sync_state == 0

    def test_pending_upload_generates_record_id(self):
        """Pending-upload strategy generates a record ID."""
        result = convert_messages([_make_sms()], ck_strategy=CKStrategy.PENDING_UPLOAD)
        msg = result.messages[0]
        assert msg.ck_record_id is not None
        assert len(msg.ck_record_id) == 64

    def test_pending_upload_no_change_tag(self):
        """Pending-upload strategy has empty change tag."""
        result = convert_messages([_make_sms()], ck_strategy=CKStrategy.PENDING_UPLOAD)
        msg = result.messages[0]
        assert msg.ck_record_change_tag == ""

    def test_fake_synced_mms(self):
        """Fake-synced strategy works with MMS messages too."""
        result = convert_messages([_make_mms()], ck_strategy=CKStrategy.FAKE_SYNCED)
        msg = result.messages[0]
        assert msg.ck_sync_state == 1
        assert msg.ck_record_id is not None

    def test_unique_record_ids_per_message(self):
        """Each message should get a unique record ID."""
        sms1 = _make_sms(date=1700000000000)
        sms2 = _make_sms(body="different", date=1700000001000)
        result = convert_messages([sms1, sms2], ck_strategy=CKStrategy.FAKE_SYNCED)
        assert len(result.messages) == 2
        assert result.messages[0].ck_record_id != result.messages[1].ck_record_id


class TestIMessageService:
    def test_imessage_service_on_messages(self):
        """Messages should have iMessage service when service='iMessage'."""
        result = convert_messages([_make_sms()], service="iMessage")
        msg = result.messages[0]
        assert msg.service == "iMessage"

    def test_imessage_service_on_handles(self):
        """Handles should have iMessage service."""
        result = convert_messages([_make_sms()], service="iMessage")
        assert result.handles[0].service == "iMessage"

    def test_imessage_service_on_chats(self):
        """Chats should have iMessage service_name."""
        result = convert_messages([_make_sms()], service="iMessage")
        chat = result.chats[0]
        assert chat.service_name == "iMessage"

    def test_imessage_chat_account_login(self):
        """iMessage chats should use lowercase 'e:' for account_login."""
        result = convert_messages([_make_sms()], service="iMessage")
        assert result.chats[0].account_login == "e:"

    def test_sms_chat_account_login(self):
        """SMS chats should use uppercase 'E:' for account_login."""
        result = convert_messages([_make_sms()], service="SMS")
        assert result.chats[0].account_login == "E:"

    def test_default_service_is_sms(self):
        """Default service should still be SMS."""
        result = convert_messages([_make_sms()])
        assert result.messages[0].service == "SMS"
        assert result.handles[0].service == "SMS"
        assert result.chats[0].service_name == "SMS"

    def test_imessage_mms_conversion(self):
        """MMS messages should also get iMessage service."""
        result = convert_messages([_make_mms()], service="iMessage")
        msg = result.messages[0]
        assert msg.service == "iMessage"

    def test_imessage_chat_guid_unchanged(self):
        """Chat GUID should still use 'any;-;' prefix regardless of service."""
        result = convert_messages([_make_sms()], service="iMessage")
        assert result.chats[0].guid.startswith("any;-;")

    def test_imessage_with_ck_strategy(self):
        """iMessage service should work with CK strategies."""
        result = convert_messages(
            [_make_sms()],
            ck_strategy=CKStrategy.FAKE_SYNCED,
            service="iMessage",
        )
        msg = result.messages[0]
        assert msg.service == "iMessage"
        assert msg.ck_sync_state == 1
        assert len(msg.ck_record_id) == 64


class TestAlphanumericSenders:
    def test_indian_bank_and_otp_senders_converted(self):
        senders = [
            ("AD-AXISBK-S", "Your A/c XX1234 debited Rs 500"),
            ("AX-IDFCFB-S", "OTP for login is 482910"),
            ("JD-AXISBK-S", "Statement generated"),
            ("JE-JioPay-S", "Payment of Rs 299 received"),
            ("AD-AIRTEL-S", "Recharge successful"),
            ("JX-Aramex-S", "Shipment out for delivery"),
            ("Google", "G-123456 is your Google verification code."),
            ("AX-611123", "Mixed alphanumeric sender with digits"),
        ]
        sms_list = [
            _make_sms(address=sender, body=body, date=1700000000000 + i * 1000)
            for i, (sender, body) in enumerate(senders)
        ]
        result = convert_messages(sms_list, country="IN")

        assert len(result.messages) == len(senders)
        assert result.skipped_count == 0
        assert result.invalid_address_count == 0
        assert result.alphanumeric_sender_count == len(senders)
        assert result.warnings == []

        for msg, (sender, body) in zip(result.messages, senders, strict=True):
            assert msg.handle_id == sender
            assert msg.chat_identifier == sender
            assert msg.text == body
            assert msg.is_from_me is False

        handles_by_id = {h.id: h for h in result.handles}
        for sender, _ in senders:
            assert sender in handles_by_id
            assert handles_by_id[sender].uncanonicalized_id == sender
            assert handles_by_id[sender].country == ""

        chat_guids = {c.guid for c in result.chats}
        for sender, _ in senders:
            assert f"any;-;{sender}" in chat_guids

    def test_mixed_numeric_and_alphanumeric_conversations(self):
        messages = [
            _make_sms(address="+919876543210", body="From contact (+91)", date=1700000001000),
            _make_sms(
                address="9876543210",
                body="Reply to contact",
                date=1700000002000,
                type_=2,
            ),
            _make_sms(address="AD-AXISBK-S", body="Alert 1", date=1700000003000),
            _make_sms(address="AD-AXISBK-S", body="Alert 2", date=1700000004000),
            _make_sms(address="Google", body="OTP 1", date=1700000005000),
            _make_sms(address="+12025551234", body="US friend", date=1700000006000),
        ]
        result = convert_messages(messages, country="IN")

        assert len(result.messages) == 6
        assert result.skipped_count == 0
        assert result.alphanumeric_sender_count == 3

        # +919876543210 and 9876543210 merge into one handle & chat
        # AD-AXISBK-S messages share one handle & chat (no duplicates)
        assert {h.id for h in result.handles} == {
            "+919876543210",
            "AD-AXISBK-S",
            "Google",
            "+12025551234",
        }
        assert len(result.chats) == 4
        assert result.messages[0].is_from_me is False
        assert result.messages[1].is_from_me is True
        assert result.messages[0].chat_identifier == result.messages[1].chat_identifier
        assert result.messages[2].chat_identifier == result.messages[3].chat_identifier

    def test_alphanumeric_sender_mms(self):
        mms = _make_mms(
            addresses=(
                MMSAddress(address="AD-AXISBK-S", type=137),
                MMSAddress(address="+919876543210", type=151),
            ),
            parts=(MMSPart(content_type="text/plain", text="Your e-statement is ready"),),
            msg_box=1,
        )
        result = convert_messages([mms], country="IN")
        assert len(result.messages) == 1
        assert result.skipped_count == 0
        assert result.messages[0].handle_id == "AD-AXISBK-S"
        assert result.messages[0].chat_identifier == "AD-AXISBK-S"
        assert result.handles[0].id == "AD-AXISBK-S"
        assert result.handles[0].uncanonicalized_id == "AD-AXISBK-S"

    def test_error_and_skip_breakdown(self):
        valid_dup = _make_sms(address="Google", body="Same", date=1700000000000)
        invalid_num = _make_sms(address="+123", body="Bad", date=1700000001000)
        empty_mms = AndroidMMS(date=1700000002, msg_box=1, addresses=(), parts=())
        result = convert_messages(
            [valid_dup, valid_dup, invalid_num, empty_mms, "not-a-message"],  # type: ignore[list-item]
            country="IN",
        )
        assert len(result.messages) == 1
        assert result.alphanumeric_sender_count == 1
        assert result.duplicate_count == 1
        assert result.invalid_address_count == 1
        assert result.unsupported_count == 2
        assert result.skipped_count == 4
        assert len(result.warnings) == 2

    def test_indian_extended_short_codes_grouped_without_skipping(self):
        messages = [
            _make_sms(address="59039518", body="OTP 1", date=1700000001000),
            _make_sms(address="57575701", body="OTP 2", date=1700000002000),
            _make_sms(address="57575711", body="Alert A", date=1700000003000),
            _make_sms(address="57575711", body="Alert B", date=1700000004000),
            _make_sms(address="59029414", body="OTP 3", date=1700000005000),
            _make_sms(address="56161702", body="OTP 4", date=1700000006000),
        ]
        result = convert_messages(messages, country="IN")
        assert len(result.messages) == 6
        assert result.skipped_count == 0
        assert result.invalid_address_count == 0
        assert result.warnings == []
        assert {h.id for h in result.handles} == {
            "59039518",
            "57575701",
            "57575711",
            "59029414",
            "56161702",
        }
        assert len(result.chats) == 5
