"""Data models for Android and iOS messages.

All models are frozen dataclasses for immutability. Android models represent
parsed NDJSON data. iOS models represent rows destined for sms.db.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from dataclasses import dataclass, field
from enum import Enum
from uuid import NAMESPACE_URL, uuid5

ATTACHMENT_PLACEHOLDER = "\ufffc"

# --- Android models (parsed from SMS Import/Export NDJSON) ---


@dataclass(frozen=True)
class MMSPart:
    """A single part of an MMS message (text body or binary attachment)."""

    content_type: str  # e.g., "text/plain", "image/jpeg", without parameters
    text: str | None = None  # What the phone keeps in its database and not in a file
    data_path: str | None = None  # Relative path within ZIP for binary parts
    filename: str | None = None  # Original filename if present
    charset: str | None = None


@dataclass(frozen=True)
class MMSAddress:
    """An address entry in an MMS message."""

    address: str  # Phone number or email
    type: int  # 137=FROM, 151=TO, 130=CC, 129=BCC
    charset: int = 106  # UTF-8 default


@dataclass(frozen=True)
class AndroidSMS:
    """A single SMS message parsed from NDJSON."""

    address: str  # Phone number
    body: str  # Message text
    date: int  # Unix timestamp in milliseconds
    type: int  # 1=received, 2=sent, 3=draft, 4=outbox, 5=failed, 6=queued
    read: int = 1  # 1=read, 0=unread
    date_sent: int | None = None  # Sent timestamp (ms), may differ from date
    sub_id: int | None = None  # Subscription ID for dual-SIM
    thread_id: int | None = None  # Android thread ID
    row_id: int | None = None  # Android's own number for this SMS
    subject: str | None = None


@dataclass(frozen=True)
class AndroidMMS:
    """A single MMS message parsed from NDJSON."""

    date: int  # Unix timestamp in seconds (MMS uses seconds, not ms)
    msg_box: int  # 1=received, 2=sent, 3=draft, 4=outbox, 5=failed
    addresses: tuple[MMSAddress, ...] = ()
    parts: tuple[MMSPart, ...] = ()
    read: int = 1
    sub: str | None = None  # Subject line
    thread_id: int | None = None
    ct_t: str | None = None  # Content-Type header
    date_sent: int | None = None  # Sent timestamp in seconds
    row_id: int | None = None  # Android's own number for this MMS


# Android Telephony buckets that the *device owner* originated. In Android's
# data model only INBOX (1) is incoming; everything else (SENT/DRAFT/OUTBOX/
# FAILED/QUEUED) is outgoing. Misclassifying any of these as received flips a
# user's own messages so they appear to come *from the contact*. Shared by the
# inject converter and the archive importer so both paths agree on direction.
# Unknown/vendor values are intentionally excluded so callers can fall back to
# their own default ("received" for inject, "unknown" for the archive).
#   SMS (Telephony.TextBasedSmsColumns): 2=SENT 3=DRAFT 4=OUTBOX 5=FAILED 6=QUEUED
#   MMS (Telephony.BaseMmsColumns):      2=SENT 3=DRAFTS 4=OUTBOX 5=FAILED
SMS_OUTGOING_TYPES: frozenset[int] = frozenset({2, 3, 4, 5, 6})
MMS_OUTGOING_BOXES: frozenset[int] = frozenset({2, 3, 4, 5})
ANDROID_DRAFT = 3  # in both


def android_sms_direction(msg_type: int) -> str:
    """Classify an Android SMS ``type`` as incoming/outgoing/unknown.

    Canonical 3-state classifier shared by the archive importer and the review
    preview so they never drift from each other or from the inject converter.
    """
    if msg_type == 1:
        return "incoming"
    if msg_type in SMS_OUTGOING_TYPES:
        return "outgoing"
    return "unknown"


def android_mms_direction(msg_box: int) -> str:
    """Classify an Android MMS ``msg_box`` as incoming/outgoing/unknown."""
    if msg_box == 1:
        return "incoming"
    if msg_box in MMS_OUTGOING_BOXES:
        return "outgoing"
    return "unknown"


# --- iOS models (destined for sms.db) ---


@dataclass(frozen=True)
class iOSHandle:
    """A contact handle in sms.db (handle table)."""

    id: str  # E.164 phone number, short code, or alphanumeric sender ID (e.g., "AD-AXISBK-S")
    country: str  # ISO 3166-1 alpha-2 (e.g., "us"), or "" for alphanumeric sender IDs
    service: str  # "SMS" or "iMessage"
    uncanonicalized_id: str | None = None  # Original unsanitized number or sender ID


class InjectionMode(Enum):
    """How messages are written into sms.db."""

    INSERT = "insert"  # Insert new rows (default)
    OVERWRITE = "overwrite"  # UPDATE existing sacrifice messages
    CLONE = "clone"  # Clone last existing message (Hack Patrol approach)


class CKStrategy(Enum):
    """CloudKit sync metadata strategy for injected messages."""

    NONE = "none"  # No CK metadata (current default, ck_sync_state=0)
    FAKE_SYNCED = "fake-synced"  # Pretend already synced (state=1, fake record IDs)
    PENDING_UPLOAD = "pending-upload"  # Signal needs upload (state=0, with record IDs)
    ICLOUD_RESET = "icloud-reset"  # Clean state + prepare-sync for iCloud reset


def generate_ck_record_id(guid: str, salt: str = "green2blue-ck") -> str:
    """Generate a 64-character hex CloudKit record ID.

    Mimics the format of real ck_record_id values in sms.db.

    Args:
        guid: The message or chat GUID to derive from.
        salt: Salt for uniqueness.

    Returns:
        64-character lowercase hex string.
    """
    return hashlib.sha256(f"{guid}:{salt}".encode()).hexdigest()


@dataclass(frozen=True)
class iOSChat:
    """A conversation in sms.db (chat table)."""

    guid: str  # e.g., "any;-;+12025551234" or "any;-;chat<hash>"
    style: int  # 45=1:1, 43=group
    chat_identifier: str  # E.164 / sender ID for 1:1, opaque chat<num> for group
    service_name: str  # "SMS" or "iMessage"
    participants: tuple[str, ...] = ()  # Chat members for group chats
    display_name: str = ""  # User-visible group name, empty for 1:1
    account_id: str = ""  # SMS account UUID (detected from existing chats)
    account_login: str = "E:"  # SMS account login (constant on real iOS)
    ck_sync_state: int = 0  # CloudKit sync state (0=unsynced, 1=synced)
    cloudkit_record_id: str = ""  # CloudKit record ID (empty string on real iOS)


@dataclass(frozen=True)
class iOSAttachment:
    """An attachment in sms.db (attachment table)."""

    guid: str  # Real iOS style, e.g. "at_0_<UUID>"
    filename: str  # iOS-side path: ~/Library/SMS/Attachments/...
    mime_type: str  # e.g., "image/jpeg"
    uti: str  # Uniform Type Identifier, e.g., "public.jpeg"
    transfer_name: str  # Display filename
    total_bytes: int  # File size in bytes
    created_date: int  # Apple epoch seconds (NOT nanoseconds like message.date)
    source_data_path: str | None = None  # Its member in the export
    inline_content: bytes | None = None  # The file itself, when Android kept it as text


@dataclass(frozen=True)
class Tapback:
    """What makes a message row a reaction to another one."""

    kind: int  # associated_message_type: 2000 heart ... 2006 any emoji
    target_guid: str
    part: int  # attachments count first, the text comes after them
    length: int  # of that part, in UTF-16 units
    summary: str  # what that part says
    emoji: str | None = None


@dataclass(frozen=True)
class iOSMessage:
    """A message row in sms.db (message table)."""

    guid: str  # UUID, e.g., "green2blue:<uuid>"
    text: str | None  # Message body, including leading attachment placeholders
    handle_id: str  # E.164 phone, short code, or alphanumeric sender ID of the handle
    date: int  # CoreData timestamp in nanoseconds
    date_read: int  # CoreData timestamp in nanoseconds, 0 if unread
    date_delivered: int  # CoreData timestamp in nanoseconds
    is_from_me: bool  # True if sent by the iPhone owner
    service: str  # "SMS" or "iMessage"
    account: str | None = None  # Account string (NULL on real iOS for SMS)
    account_guid: str | None = None  # SMS account GUID (NULL on real iOS for SMS)
    is_read: bool = True
    is_sent: bool = False
    is_delivered: bool = True  # Real iOS = 1 for both incoming and outgoing
    is_finished: bool = True
    was_downgraded: bool = False
    group_title: str | None = None  # None for 1:1, group name for group chats
    attachments: tuple[iOSAttachment, ...] = ()
    chat_identifier: str = ""  # Set during conversion for grouping
    group_members: tuple[str, ...] = ()  # All E.164 numbers for group chats
    tapback: Tapback | None = None  # Set when this is a reaction
    ck_sync_state: int = 0  # CloudKit sync state
    ck_record_id: str = ""  # CloudKit record ID (empty string when unsynced)
    ck_record_change_tag: str = ""  # CloudKit change tag (empty string when unsynced)


def compute_chat_guid(
    chat_identifier: str,
    group_members: tuple[str, ...] = (),
) -> str:
    """Compute the iOS chat GUID for a conversation.

    1:1 chats: ``any;-;+12025551234``
    Group chats: ``any;+;chat<decimal>``

    Real iOS 26.2.1 uses ``any;-;`` for 1:1 chats and ``any;+;`` for groups.

    Args:
        chat_identifier: Phone number (1:1) or comma-separated phones (group).
        group_members: All E.164 numbers for group chats.

    Returns:
        Chat GUID string.
    """
    if group_members:
        if not chat_identifier.startswith("chat"):
            chat_identifier = compute_group_chat_identifier(group_members)
        return f"any;+;{chat_identifier}"
    return f"any;-;{chat_identifier}"


def compute_group_chat_identifier(
    group_members: tuple[str, ...], thread_id: int | None = None
) -> str:
    """Compute a deterministic opaque chat identifier for a group conversation.

    ``thread_id`` keeps two groups of the same people apart.
    """
    hash_input = ",".join(sorted(group_members))
    if thread_id is not None:
        hash_input += f"|{thread_id}"
    digest = hashlib.sha256(hash_input.encode()).digest()
    # Real iOS uses opaque decimal chat identifiers for groups.
    chat_num = int.from_bytes(digest[:8], "big") % (10**18)
    return f"chat{chat_num}"


def compute_ck_chat_id(
    service: str,
    chat_identifier: str,
    group_members: tuple[str, ...] = (),
) -> str:
    """Compute a best-effort modern ck_chat_id for a conversation."""
    if not group_members:
        return f"{service};-;{chat_identifier}"

    chat_guid = compute_chat_guid(chat_identifier, group_members)
    if service in {"SMS", "RCS"}:
        return hashlib.sha1(chat_guid.encode()).hexdigest().upper()
    return str(uuid5(NAMESPACE_URL, chat_guid)).upper()


def message_content_hash(
    chat: object,
    service: str,
    handle_id: str,
    is_from_me: bool,
    date: int,
    text: str | None,
    file_sizes: Iterable[int] = (),
) -> bytes:
    """What makes two messages the same one.

    ``chat`` is anything that tells the conversations of one place apart: an identifier
    in an export, a row number in sms.db. The sizes tell pictures of the same second apart.
    """
    sizes = ",".join(map(str, sorted(file_sizes)))
    content = f"{chat}|{service}|{handle_id}|{int(is_from_me)}|{date}|{sizes}|{text or ''}"
    return hashlib.sha256(content.encode()).digest()[:16]


def compose_message_text(text: str | None, attachment_count: int) -> str | None:
    """Normalize message text to the shape used by real attachment messages.

    Real iOS prepends one U+FFFC object replacement character per attachment.
    Caption text, if present, follows those placeholders directly.
    """
    if attachment_count <= 0:
        return text

    prefix = ATTACHMENT_PLACEHOLDER * attachment_count
    if text is None:
        return prefix
    if text.startswith(prefix):
        return text
    return prefix + text


@dataclass
class ConversionResult:
    """The full result of converting an Android export to iOS models."""

    messages: list[iOSMessage] = field(default_factory=list)
    handles: list[iOSHandle] = field(default_factory=list)
    chats: list[iOSChat] = field(default_factory=list)
    skipped_count: int = 0
    warnings: list[str] = field(default_factory=list)
