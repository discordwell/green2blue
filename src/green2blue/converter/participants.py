"""Work out who takes part in each Android conversation.

An MMS record names a sender and recipients, and the phone's owner is one of
them: a recipient of what was received, a placeholder in what was sent. Messages
keeps the owner out of a group's member list, so the owner's own number has to be
recognised first. Otherwise one group turns into two conversations.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field

from green2blue.exceptions import PhoneNormalizationError
from green2blue.models import MMS_OUTGOING_BOXES, AndroidMMS

_FROM = 137


@dataclass(frozen=True)
class Parties:
    """The normalized addresses of one MMS."""

    sender: str | None
    recipients: tuple[str, ...]
    unreadable: tuple[str, ...] = ()


@dataclass(frozen=True)
class Participants:
    """Who the owner is, and who belongs to each group thread."""

    own_numbers: frozenset[str] = frozenset()
    group_threads: dict[int, tuple[frozenset[str], ...]] = field(default_factory=dict)

    def others(self, parties: Parties) -> frozenset[str]:
        """Everybody in this message except the owner."""
        named = set(parties.recipients)
        if parties.sender:
            named.add(parties.sender)
        return frozenset(named - self.own_numbers) or frozenset(named)

    def group_members(self, mms: AndroidMMS, parties: Parties) -> tuple[str, ...]:
        """Members of this message's group, or empty for a one-to-one chat."""
        others = self.others(parties)
        for group in self.group_threads.get(mms.thread_id, ()):
            if others <= group:
                return tuple(sorted(group))
        return tuple(sorted(others)) if len(others) > 1 else ()


def read_parties(mms: AndroidMMS, normalize: Callable[[str], str]) -> Parties:
    """Normalize the addresses of one MMS, keeping apart those that cannot be."""
    sender = None
    recipients: list[str] = []
    unreadable: list[str] = []
    for entry in mms.addresses:
        try:
            address = normalize(entry.address)
        except PhoneNormalizationError:
            unreadable.append(entry.address)
            continue
        if entry.type == _FROM:
            sender = address
        elif address not in recipients:
            recipients.append(address)
    return Parties(sender, tuple(recipients), tuple(unreadable))


def find_participants(
    messages: Iterable[object], normalize: Callable[[str], str]
) -> Participants:
    """Read the owner's number and the group threads from the whole export."""
    read = [
        (mms, read_parties(mms, normalize)) for mms in messages if isinstance(mms, AndroidMMS)
    ]
    own = _find_own_numbers(read)
    known = Participants(own_numbers=own)

    threads: dict[int, list[frozenset[str]]] = defaultdict(list)
    for mms, parties in read:
        others = known.others(parties)
        if mms.thread_id is None or len(others) < 2:
            continue
        # A thread is one conversation, also when its members change.
        groups = threads[mms.thread_id]
        related = [group for group in groups if group & others]
        threads[mms.thread_id] = [group for group in groups if not group & others]
        threads[mms.thread_id].append(others.union(*related))

    return Participants(own, {thread: tuple(groups) for thread, groups in threads.items()})


def _find_own_numbers(read: list[tuple[AndroidMMS, Parties]]) -> frozenset[str]:
    own: set[str] = set()
    alone: set[str] = set()
    contacts: set[str] = set()
    received: list[set[str]] = []
    for mms, parties in read:
        if mms.msg_box in MMS_OUTGOING_BOXES:
            if parties.sender:
                own.add(parties.sender)
            contacts.update(parties.recipients)
            continue
        if parties.sender:
            contacts.add(parties.sender)
        if len(parties.recipients) == 1:
            alone.add(parties.recipients[0])
        if parties.recipients:
            received.append(set(parties.recipients))

    own |= alone - contacts
    if not own and received:
        in_every_message = set.intersection(*received) - contacts
        if len(in_every_message) == 1:
            own = in_every_message
    return frozenset(own)
