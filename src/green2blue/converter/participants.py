"""Work out which conversation each Android message belongs to.

An MMS or RCS record names a sender and recipients, and the phone's owner is one of
them: a recipient of what was received, a placeholder in what was sent. Messages
keeps the owner out of a group's member list, so the owner's own number has to be
recognised first. Otherwise one group turns into two conversations.
"""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, replace
from functools import lru_cache, partial

from green2blue.models import (
    MMS_OUTGOING_BOXES,
    SMS_OUTGOING_TYPES,
    AndroidMMS,
    AndroidSMS,
    compute_group_chat_identifier,
)

UNKNOWN_SENDER = "Unknown"

_FROM = 137
# Android takes two numbers for the same person when this many last digits agree.
_LOOSE_DIGITS = 7
_LONGEST_NUMBER = 15
# Google and Samsung list an RCS group itself among the addresses of its messages.
_GROUP_TOKEN = re.compile(r"\S+@rcs\.google\.com|(?=\S*[A-Za-z])[\w+/=-]{33,}", re.ASCII)


@dataclass(frozen=True)
class Conversation:
    """Where one message belongs, and whose it is."""

    chat_identifier: str
    handle: str
    members: tuple[str, ...] = ()


@dataclass(frozen=True)
class _Parties:
    """The normalized addresses of one message."""

    is_sent: bool
    sender: str | None = None
    recipients: tuple[str, ...] = ()
    group_token: str | None = None

    @property
    def named(self) -> frozenset[str]:
        return frozenset(filter(None, (self.sender, *self.recipients)))


def place_messages(
    messages: Sequence[AndroidSMS | AndroidMMS], normalize: Callable[[str], str]
) -> list[Conversation]:
    """Name the conversation of each message, in the order of the messages."""
    read = lru_cache(maxsize=None)(partial(_read_field, normalize=normalize))
    parties = [_read_parties(msg, read) for msg in messages]
    aliases = _two_spellings_of_one_number(messages, parties)
    if aliases:
        parties = [_respell(p, aliases) for p in parties]
    own = _find_own_numbers(messages, parties)

    anybody: dict[int, set[str]] = defaultdict(set)
    group: dict[int, set[str]] = defaultdict(set)
    for msg, named in zip(messages, parties, strict=True):
        if msg.thread_id is None:
            continue
        others = named.named - own
        anybody[msg.thread_id] |= others
        # An SMS to a group is stored once for each member. It stays with that member.
        if isinstance(msg, AndroidMMS) or len(others) > 1:
            group[msg.thread_id] |= others

    known: dict[Conversation, Conversation] = {}
    placed = []
    for msg, named in zip(messages, parties, strict=True):
        others = named.named - own
        if not others and (named.is_sent or named.sender):
            others = named.named  # the owner's messages to themselves
        thread = msg.thread_id
        if thread is not None:
            if not others:
                others = frozenset(anybody[thread])
            if len(group[thread]) > 1 and (isinstance(msg, AndroidMMS) or len(others) > 1):
                others = frozenset(group[thread])
        conversation = _conversation(named, others, own, thread)
        placed.append(known.setdefault(conversation, conversation))
    return placed


def _conversation(
    parties: _Parties, others: frozenset[str], own: frozenset[str], thread_id: int | None
) -> Conversation:
    members = tuple(sorted(others)) if len(others) > 1 else ()
    if parties.is_sent:
        handle = next((r for r in parties.recipients if r in others), min(others, default=None))
    else:
        handle = parties.sender
        if handle is None and len(others) == 1:
            (handle,) = others
    if members:
        handle = handle or UNKNOWN_SENDER
        return Conversation(compute_group_chat_identifier(members, thread_id), handle, members)
    handle = handle or parties.group_token or UNKNOWN_SENDER
    return Conversation(handle, handle)


def _read_field(field: str, normalize: Callable[[str], str]) -> tuple[tuple[str, ...], str | None]:
    """The people in an address field, and the RCS group if it names one."""
    people = []
    token = None
    for address in map(str.strip, split_addresses(field)):
        if _GROUP_TOKEN.fullmatch(address):
            token = address
        elif address:
            people.append(normalize(address))
    return tuple(people), token


def _read_parties(
    msg: AndroidSMS | AndroidMMS, read: Callable[[str], tuple[tuple[str, ...], str | None]]
) -> _Parties:
    if isinstance(msg, AndroidSMS):
        people, token = read(msg.address)
        if msg.type in SMS_OUTGOING_TYPES:
            return _Parties(True, None, people, token)
        return _Parties(False, next(iter(people), None), people[1:], token)

    sender = token = None
    recipients: dict[str, None] = {}
    for entry in msg.addresses:
        people, group = read(entry.address)
        token = token or group
        if entry.type == _FROM:
            sender = next(iter(people), None)
        else:
            recipients.update(dict.fromkeys(people))
    return _Parties(msg.msg_box in MMS_OUTGOING_BOXES, sender, tuple(recipients), token)


def split_addresses(field: str) -> list[str]:
    """The addresses in a field, which holds several when a text went to several people."""
    listed = [piece for piece in re.split(r"[,;|]", field) if piece.strip()]
    if len(listed) > 1 and all(_is_whole_address(piece) for piece in listed):
        return listed
    spaced = field.split()
    if (
        len(spaced) > 1
        and all(_is_whole_address(piece) for piece in spaced)
        and (len(_digits(field)) > _LONGEST_NUMBER or all(p.startswith("+") for p in spaced))
    ):
        return spaced
    return [field]


def _is_whole_address(text: str) -> bool:
    if "@" in text:
        return True
    return len(_digits(text)) >= _LOOSE_DIGITS and not any(c.isalpha() for c in text)


def _digits(text: str) -> str:
    return "".join(c for c in text if c.isdigit())


def _two_spellings_of_one_number(
    messages: Sequence[AndroidSMS | AndroidMMS], parties: Sequence[_Parties]
) -> dict[str, str]:
    """Numbers that a thread also has in the international form, with that form.

    A national number of another country than the chosen one cannot be completed.
    The thread it is in often holds the complete number too.
    """
    threads: dict[int, set[str]] = defaultdict(set)
    for msg, named in zip(messages, parties, strict=True):
        if msg.thread_id is not None:
            threads[msg.thread_id] |= named.named
    aliases = {}
    for addresses in threads.values():
        spellings: dict[str, list[str]] = defaultdict(list)
        for address in addresses:
            if _is_whole_address(address) and "@" not in address:
                spellings[_digits(address)[-_LOOSE_DIGITS:]].append(address)
        for same in spellings.values():
            complete = [address for address in same if address.startswith("+")]
            if len(complete) == 1:
                aliases.update({a: complete[0] for a in same if a != complete[0]})
    return aliases


def _respell(parties: _Parties, aliases: dict[str, str]) -> _Parties:
    if not parties.named & aliases.keys():
        return parties
    return replace(
        parties,
        sender=aliases.get(parties.sender, parties.sender),
        recipients=tuple(dict.fromkeys(aliases.get(r, r) for r in parties.recipients)),
    )


def _find_own_numbers(
    messages: Iterable[AndroidSMS | AndroidMMS], parties: Iterable[_Parties]
) -> frozenset[str]:
    signed: set[str] = set()
    alone: set[str] = set()
    wrote: set[str] = set()
    written_to: set[str] = set()
    texted: set[str] = set()
    received: list[frozenset[str]] = []
    for msg, named in zip(messages, parties, strict=True):
        if isinstance(msg, AndroidSMS):
            texted |= named.named
        elif named.is_sent:
            signed.update(filter(None, [named.sender]))
            written_to.update(named.recipients)
        # A received RCS message lists its sender among the recipients as well.
        elif rest := frozenset(named.recipients) - {named.sender}:
            wrote.update(filter(None, [named.sender]))
            received.append(rest)
            if len(rest) == 1:
                alone |= rest

    if own := signed | (alone - wrote - written_to):
        return frozenset(own)
    # The owner may have sent something to their own number.
    if len(own := alone - wrote) == 1:
        return frozenset(own)
    in_every_message = frozenset.intersection(*received) - wrote if received else frozenset()
    for others in (written_to, texted):
        if len(in_every_message) > 1:
            in_every_message -= others
    return in_every_message if len(in_every_message) == 1 else frozenset()
