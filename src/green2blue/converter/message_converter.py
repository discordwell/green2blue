"""Convert Android message models to iOS message models.

Groups messages into conversations by normalized phone number, generates
UUIDs for message GUIDs, and maps Android type codes to iOS boolean flags.
"""

from __future__ import annotations

import hashlib
import logging
import re
import uuid
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from functools import partial
from pathlib import PurePosixPath

from green2blue.accounting import Account, LeftOut
from green2blue.converter.body_text import is_text, read_text
from green2blue.converter.participants import Conversation, place_messages
from green2blue.converter.phone import is_alphanumeric_sender, normalize_address
from green2blue.converter.reactions import DEFAULT_REACTIONS, Reactions, attach_reactions
from green2blue.converter.timestamp import unix_ms_to_ios_ns, unix_s_to_ios_ns
from green2blue.exceptions import PhoneNormalizationError
from green2blue.models import (
    ANDROID_DRAFT,
    MMS_OUTGOING_BOXES,
    SMS_OUTGOING_TYPES,
    AndroidMMS,
    AndroidSMS,
    CKStrategy,
    ConversionResult,
    MMSPart,
    compose_message_text,
    compute_chat_guid,
    generate_ck_record_id,
    iOSAttachment,
    iOSChat,
    iOSHandle,
    iOSMessage,
    message_content_hash,
)
from green2blue.parser.zip_reader import ExtractedExport

logger = logging.getLogger(__name__)

APPLE_EPOCH = 978307200
# Stands where the export names a picture but does not hold it.
MISSING_FILE_TEXT = "[Picture missing from the Android export]"

# MIME type to UTI mapping for common attachment types
MIME_TO_UTI: dict[str, str] = {
    "image/jpeg": "public.jpeg",
    "image/jpg": "public.jpeg",
    "image/png": "public.png",
    "image/gif": "com.compuserve.gif",
    "image/webp": "public.webp",
    "image/heic": "public.heic",
    "image/heif": "public.heif",
    "image/bmp": "com.microsoft.bmp",
    "image/tiff": "public.tiff",
    "video/mp4": "public.mpeg-4",
    "video/3gpp": "public.3gpp",
    "video/3gpp2": "public.3gpp2",
    "video/quicktime": "com.apple.quicktime-movie",
    "video/webm": "org.webmproject.webm",
    "audio/mpeg": "public.mp3",
    "audio/mp3": "public.mp3",
    "audio/ogg": "org.xiph.ogg",
    "audio/amr": "org.3gpp.adaptive-multi-rate-audio",
    "audio/aac": "public.aac-audio",
    "audio/mp4": "public.mpeg-4-audio",
    "text/plain": "public.plain-text",
    "text/vcard": "public.vcard",
    "text/x-vcard": "public.vcard",
    "application/pdf": "com.adobe.pdf",
    "application/smil": "public.xml",
    "application/octet-stream": "public.data",
}

MIME_TO_EXTENSION: dict[str, str] = {
    "image/jpeg": ".jpg",
    "image/jpg": ".jpg",
    "image/png": ".png",
    "image/gif": ".gif",
    "image/webp": ".webp",
    "image/heic": ".heic",
    "image/heif": ".heif",
    "image/bmp": ".bmp",
    "image/tiff": ".tiff",
    "video/mp4": ".mp4",
    "video/3gpp": ".3gp",
    "video/3gpp2": ".3g2",
    "video/quicktime": ".mov",
    "video/webm": ".webm",
    "audio/mpeg": ".mp3",
    "audio/mp3": ".mp3",
    "audio/ogg": ".ogg",
    "audio/amr": ".amr",
    "audio/aac": ".aac",
    "audio/mp4": ".m4a",
    "application/pdf": ".pdf",
    "text/plain": ".txt",
    "text/vcard": ".vcf",
    "text/x-vcard": ".vcf",
    "text/calendar": ".ics",
    "text/x-vcalendar": ".vcs",
}


@dataclass(frozen=True)
class Media:
    """An attachment that the export really holds."""

    member: str
    size: int


FindMedia = Callable[[MMSPart], Media | None]


def media_finder(export: ExtractedExport) -> FindMedia:
    """Look attachments up in an open export."""
    owner: dict[str, str | None] = {}

    def find(part: MMSPart) -> Media | None:
        member = export.find_media(part.data_path, part.filename)
        size = export.media_size(member) if member else 0
        # When two pictures come to the same name, the export holds only the first.
        if not size or owner.setdefault(member, part.data_path) != part.data_path:
            return None
        return Media(member, size)

    return find


def _native_attachment_filename(
    *,
    original_filename: str | None,
    content_type: str,
    attachment_index: int,
    service: str,
    is_from_me: bool,
    fallback_token: str,
) -> str:
    """Return an iOS-native-looking filename for a copied attachment.

    Real incoming SMS/MMS media rows usually materialize as sequential
    ``image000000.ext`` names rather than preserving the Android export
    filename. Preserve original names elsewhere to avoid gratuitous drift.
    """
    original_name = PurePosixPath(original_filename).name if original_filename else ""
    ext = PurePosixPath(original_name).suffix.lower()
    if not ext:
        ext = MIME_TO_EXTENSION.get(content_type, "")

    if service == "SMS" and not is_from_me:
        if content_type.startswith("image/"):
            return f"image{attachment_index:06d}{ext}"
        if content_type.startswith("video/"):
            return f"video{attachment_index:06d}{ext}"

    if original_name:
        return original_name
    return f"attachment_{fallback_token}{ext}"


def convert_messages(
    messages: list[AndroidSMS | AndroidMMS],
    country: str = "US",
    skip_duplicates: bool = True,
    ck_strategy: CKStrategy = CKStrategy.NONE,
    service: str = "SMS",
    find_media: FindMedia | None = None,
    account: Account | None = None,
    reactions: Reactions = DEFAULT_REACTIONS,
) -> ConversionResult:
    """Convert a list of Android messages to iOS format.

    Args:
        messages: Parsed Android messages.
        country: Default country for phone normalization.
        skip_duplicates: If True, skip duplicate messages based on content hash.
        ck_strategy: CloudKit metadata strategy for iCloud Messages survival.
        service: Message service type ("SMS" or "iMessage").
        find_media: Finds the file of a part in the export. None takes every file
            that a message names for present, with an open size.
        account: Is told of every message that is left out, and why.
        reactions: ``"tapback"`` puts reactions on the messages they belong to,
            ``"text"`` keeps them as lines of text. See ``DEFAULT_REACTIONS``.

    Returns:
        ConversionResult with iOS messages, handles, and chats.
    """
    result = ConversionResult()
    seen: set[tuple[object, ...]] = set()

    # Track handles by (id, service) for dedup (matches sms_db composite key)
    handles_by_id: dict[tuple[str, str], iOSHandle] = {}
    chats_by_id: dict[str, iOSChat] = {}

    # Group messages by conversation for chat creation
    conversations: dict[str, list[iOSMessage]] = defaultdict(list)

    account = account if account is not None else Account()
    read_address = partial(_readable_address, country=country)

    for msg, place in zip(messages, place_messages(messages, read_address), strict=True):
        if isinstance(msg, AndroidSMS):
            ios_msg = _convert_sms(msg, place, service)
            is_draft = msg.type == ANDROID_DRAFT
        else:
            ios_msg = _convert_mms(msg, place, service, find_media, account)
            is_draft = msg.msg_box == ANDROID_DRAFT

        if is_draft or not (ios_msg.text or ios_msg.attachments):
            result.skipped_count += 1
            account.leave_out(LeftOut.DRAFT if is_draft else LeftOut.EMPTY, _describe(ios_msg))
            continue

        # Apply CloudKit metadata strategy
        if ck_strategy != CKStrategy.NONE:
            ios_msg = _apply_ck_strategy(ios_msg, ck_strategy)

        # Duplicate detection
        if skip_duplicates:
            # Two photos of the same second differ only in the file they carry, and
            # two equal texts only in Android's own number for them.
            files = tuple(att.source_data_path or att.inline_content for att in ios_msg.attachments)
            content = message_content_hash(
                ios_msg.chat_identifier,
                service,
                ios_msg.handle_id,
                ios_msg.is_from_me,
                ios_msg.date,
                ios_msg.text,
            )
            identity = (content, files, type(msg), msg.row_id)
            if identity in seen:
                result.skipped_count += 1
                account.leave_out(LeftOut.REPEATED, _describe(ios_msg))
                continue
            seen.add(identity)

        result.messages.append(ios_msg)

        for address in (ios_msg.handle_id, *ios_msg.group_members):
            if (address, service) not in handles_by_id:
                is_name = is_alphanumeric_sender(address)
                handles_by_id[(address, service)] = iOSHandle(
                    id=address,
                    country="" if is_name else country.lower(),
                    service=service,
                    uncanonicalized_id=address if is_name else None,
                )

        conversations[ios_msg.chat_identifier].append(ios_msg)

    if reactions == "tapback":
        result.messages, gone = attach_reactions(result.messages)
        result.skipped_count += len(gone)
        for msg in gone:
            account.leave_out(LeftOut.REACTION_GONE, _describe(msg))

    # Build chats from conversations
    for conv_key, conv_messages in conversations.items():
        if conv_key not in chats_by_id:
            sample = conv_messages[0]
            guid = compute_chat_guid(conv_key, sample.group_members)
            style = 43 if sample.group_members else 45
            # iMessage uses lowercase "e:" for account_login; SMS uses "E:"
            account_login = "e:" if service == "iMessage" else "E:"
            chat = iOSChat(
                guid=guid,
                style=style,
                chat_identifier=conv_key,
                service_name=service,
                participants=sample.group_members,
                account_login=account_login,
            )
            # Apply CK strategy to chat
            if ck_strategy != CKStrategy.NONE:
                chat = _apply_ck_strategy_to_chat(chat, ck_strategy)
            chats_by_id[conv_key] = chat

    result.handles = list(handles_by_id.values())
    result.chats = list(chats_by_id.values())

    return result


def _apply_ck_strategy(msg: iOSMessage, strategy: CKStrategy) -> iOSMessage:
    """Apply CloudKit metadata strategy to a message."""
    if strategy in (CKStrategy.NONE, CKStrategy.ICLOUD_RESET):
        return msg
    record_id = generate_ck_record_id(msg.guid)
    if strategy == CKStrategy.FAKE_SYNCED:
        return replace(msg, ck_sync_state=1, ck_record_id=record_id, ck_record_change_tag="1")
    elif strategy == CKStrategy.PENDING_UPLOAD:
        return replace(msg, ck_sync_state=0, ck_record_id=record_id, ck_record_change_tag="")
    return msg


def _apply_ck_strategy_to_chat(chat: iOSChat, strategy: CKStrategy) -> iOSChat:
    """Apply CloudKit metadata strategy to a chat."""
    if strategy in (CKStrategy.NONE, CKStrategy.ICLOUD_RESET):
        return chat
    record_id = generate_ck_record_id(chat.guid, salt="green2blue-ck-chat")
    if strategy == CKStrategy.FAKE_SYNCED:
        return replace(chat, ck_sync_state=1, cloudkit_record_id=record_id)
    elif strategy == CKStrategy.PENDING_UPLOAD:
        return replace(chat, ck_sync_state=0, cloudkit_record_id=record_id)
    return chat


def _readable_address(address: str, country: str) -> str:
    """The address as Messages stores it. One that is no phone number is kept as it is."""
    address = re.sub(r"^(?:tel|sms|mailto):", "", " ".join(address.split()), flags=re.IGNORECASE)
    if "@" in address:
        return address.lower()
    if any(letter.isalpha() for letter in address):
        return address
    try:
        return normalize_address(address, country)
    except PhoneNormalizationError:
        return address


def _describe(msg: iOSMessage) -> str:
    """Name a message for the account: who and when, never what it says."""
    when = datetime.fromtimestamp(msg.date // 1_000_000_000 + APPLE_EPOCH, tz=timezone.utc)
    return f"{msg.handle_id}, {when:%Y-%m-%d %H:%M}"


def _convert_sms(sms: AndroidSMS, place: Conversation, service: str = "SMS") -> iOSMessage:
    """Convert a single Android SMS to an iOS message."""
    is_from_me = sms.type in SMS_OUTGOING_TYPES  # only INBOX (1) is received
    date_ns = unix_ms_to_ios_ns(sms.date)
    sent_ns = unix_ms_to_ios_ns(sms.date_sent) if (sms.date_sent or 0) > 0 else date_ns
    text = sms.body
    if sms.subject and sms.subject not in text:
        text = f"{sms.subject}\n{text}"
    return _ios_message(
        place, service, text=text, date=date_ns, sent=sent_ns, is_from_me=is_from_me, read=sms.read
    )


def _ios_message(
    place: Conversation,
    service: str,
    *,
    text: str | None,
    date: int,
    sent: int,
    is_from_me: bool,
    read: int,
    attachments: tuple[iOSAttachment, ...] = (),
) -> iOSMessage:
    return iOSMessage(
        guid=f"green2blue:{uuid.uuid4()}",
        text=text,
        handle_id=place.handle,
        date=date,
        date_read=date if read and not is_from_me else 0,
        date_delivered=sent if is_from_me and service != "SMS" else 0,
        is_from_me=is_from_me,
        is_sent=is_from_me,
        is_read=bool(read) and not is_from_me,
        is_delivered=not (is_from_me and service == "SMS"),
        service=service,
        attachments=attachments,
        chat_identifier=place.chat_identifier,
        group_members=place.members,
    )


def _convert_mms(
    mms: AndroidMMS,
    place: Conversation,
    service: str,
    find_media: FindMedia | None,
    account: Account,
) -> iOSMessage:
    """Convert a single Android MMS to an iOS message."""
    is_from_me = mms.msg_box in MMS_OUTGOING_BOXES  # only INBOX (1) is received
    date_ns = unix_s_to_ios_ns(mms.date)
    sent_ns = unix_s_to_ios_ns(mms.date_sent) if (mms.date_sent or 0) > 0 else date_ns
    body = read_text(mms.parts, mms.sub)

    attachments: list[iOSAttachment] = []
    missing = 0
    for part in mms.parts:
        if is_text(part) or part.content_type == "application/smil":
            continue
        if part.data_path:
            media = find_media(part) if find_media else Media(part.data_path, 0)
            if media is None:
                missing += 1
                continue
            source = {"source_data_path": media.member, "total_bytes": media.size}
        elif part.text:
            content = part.text.encode("utf-8")
            source = {"inline_content": content, "total_bytes": len(content)}
        else:
            missing += 1
            continue
        attachments.append(
            _ios_attachment(part, len(attachments), service, is_from_me, date_ns, source)
        )

    if missing:
        account.files_missing += missing
        body = body or MISSING_FILE_TEXT
    return _ios_message(
        place,
        service,
        text=compose_message_text(body, len(attachments)),
        date=date_ns,
        sent=sent_ns,
        is_from_me=is_from_me,
        read=mms.read,
        attachments=tuple(attachments),
    )


def _ios_attachment(
    part: MMSPart,
    index: int,
    service: str,
    is_from_me: bool,
    date_ns: int,
    source: dict[str, object],
) -> iOSAttachment:
    att_uuid = str(uuid.uuid4()).upper()
    att_guid = f"at_{index}_{att_uuid}"
    filename = _native_attachment_filename(
        original_filename=part.filename,
        content_type=part.content_type,
        attachment_index=index,
        service=service,
        is_from_me=is_from_me,
        fallback_token=att_uuid[:8],
    )
    # iOS attachment path: two hex-byte subdirs, then the attachment GUID dir.
    att_hash = hashlib.sha256(att_guid.encode()).hexdigest()
    return iOSAttachment(
        guid=att_guid,
        filename=(
            f"~/Library/SMS/Attachments/{att_hash[:2]}/{att_hash[2:4]}/{att_guid}/{filename}"
        ),
        mime_type=part.content_type,
        uti=MIME_TO_UTI.get(part.content_type, "public.data"),
        transfer_name=filename,
        created_date=date_ns // 1_000_000_000,  # seconds, unlike message.date
        **source,
    )
