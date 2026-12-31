"""Turn texts such as Liked “…” into reactions on the message they quote.

An iPhone sends a reaction to an Android phone as a sentence in its own language, and
Google Messages sends one with hidden characters around the emoji and the quote. A text
becomes a reaction only when exactly one earlier message of the same conversation can be
the quoted one. Loved “Dune” may also be what somebody wrote about a book.
"""

from __future__ import annotations

import re
import unicodedata
from bisect import bisect_left, bisect_right
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from functools import lru_cache
from operator import attrgetter
from typing import Literal

from green2blue.models import ATTACHMENT_PLACEHOLDER, Tapback, iOSMessage

Reactions = Literal["tapback", "text"]

DEFAULT_REACTIONS: Reactions = "text"
"""Whether the reactions of an export arrive on the message they belong to.

``"tapback"`` puts the heart or thumb on the quoted message. ``"text"`` keeps the sentence
as the Android phone received it. The default is ``"text"``, because Apple describes
reactions for iMessage and RCS only, and green2blue writes SMS. Nobody has seen yet what an
iPhone draws for a reaction in an SMS conversation. If it draws nothing, reactions would be
gone without a trace, and a sentence can always be read. Change this one line when a real
phone has shown the heart in its place (docs/PHONE_TEST.md, conversation 11).
"""

HEART, LIKE, DISLIKE, LAUGH, EMPHASIS, QUESTION, EMOJI = range(2000, 2007)

# One line per language, in the order of the numbers above. … is the quote, * the emoji.
# Source: volunteers of the messaging app QUIK, and reports of real texts for English.
_ADDED = """
Loved “…”|Liked “…”|Disliked “…”|Laughed at “…”|Emphasized “…”|Questioned “…”|Reacted * to “…”
||||Emphasised “…”||* to “…”
„…“ ein Herz hinzugefügt|Gefällt: „…“|Gefällt nicht: „…“|„…“ ein Lachen hinzugefügt|\
„…“ ein Ausrufezeichen hinzugefügt|„…“ ein Fragezeichen hinzugefügt|Hat mit * auf „…“ reagiert
Aimé “…”|Aimé “…”|N'aime pas “…”|A ri a “…”|Gras “…”|Interrogation “…”|A réagi avec * à “…”
Le encanta “…”|Le Gusta “…”
Satte et hjerte ved “…”|Likte “…”|Mislikte “…”|Lo av “…”|Satte utropstegn ved “…”|\
Satte spørsmålstegn ved “…”|Reagerte med * på “…”
Pokochał “…”|Polubił “…”|Znielubił “…”|Zaśmiał się z “…”|Podkreślił “…”|Zakwestionował “…”|\
Zareagował * na “…”
Очень понравилось «…»|Понравилось «…»|Не понравилось «…»|Посмеялись над «…»|Отмечено «…»|\
Поставлен вопрос на «…»|Эмодзи * на “…”
對「…」表達喜愛|對「…」按讚|對「…」按倒讚|對「…」大笑|對「…」加上驚嘆標記|對「…」加上問號標記|\
對「…」做出 * 反應
Milovaný „…“|Líbilo se „…“|Nelíbí se „…”|Smál se „…“|Zdůrazněno „…“|Otázka „…”|Reagoval * na „…”
szívecske erre: „…”|kedveli: „…”|nem kedveli: „…”|nevetett rajta: „…”|kiemelte: „…”|\
kérdezte: „…”|* reagált erre: „…”
Đã yêu thích “…”|Đã thích “…”|Đã không thích “…”|Đã cười với “…”|Đã nhấn mạnh “…”|\
Đã đặt dấu hỏi cho “…”|Đã phản ứng * với “…”
Харесано “…”||||||Реакция * към “…”
"""
_REMOVED = """
Removed a heart from “…”|Removed a like from “…”|Removed a dislike from “…”|\
Removed a laugh from “…”|Removed an exclamation from “…”|Removed a question mark from “…”|\
Removed * from “…”
Herz von „…“ entfernt|„Gefällt mir“ von „…“ entfernt|„Gefällt mir nicht“ von „…“ entfernt|\
Lachen von „…“ entfernt|Ausrufezeichen von „…“ entfernt|Fragezeichen von „…“ entfernt|\
* aus „…“ entfernt
A supprimé un cœur depuis “…”|A supprimé un « j'aime » depuis “…”|\
A supprimé un « je n'aime pas » depuis “…”|A supprimé un rire depuis “…”|\
A supprimé un point d'exclamation depuis “…”|A supprimé un point d'interrogation depuis “…”|\
A retiré * de “…”
Fjernet et hjerte fra “…”|Liker ikke lenger “…”|Misliker ikke lenger “…”|\
Fjernet latter fra “…”|Fjernet et utropstegn fra “…”|Fjernet et spørsmålstegn fra “…”|\
Fjernet * fra “…”
Usunął serce z “…”|Usunął polubienie z “…”|Usunął znielubienie z “…”|Usunął śmiech z “…”|\
Usunął okrzyk z “…”|Usunął znak zapytania z “…”|Usunął * z “…”
Сердечко удалено из “…”|Лайк удален из “…”|Дизлайк удален из “…”|Смех удален из “…”|\
Восклицательный знак удален из “…”|Вопросительный знак удален из “…”|Удалено * из “…”
已移除對「…」的愛心||||||已移除對「…」的 * 反應
Odstraněno srdce z „…”|Odebrán lajk z „…“|Odstraněno nelíbí se z „…”|\
Odstranil jsem smích z „…”|Odstranil jsem vykřičník z „…“|Odstraněn otazník z „…”|\
Odstraněno * z „…”
szívecske eltávolítva erről: „…”|kedvelés eltávolítva erről: „…”|\
nem kedvelés eltávolítva erről: „…”|nevetés eltávolítva erről: „…”|\
kiemelés eltávolítva erről: „…”|kérdőjel eltávolítva erről: „…”|* eltávolítva innen: „…”
Đã bỏ tim khỏi “…”|Đã bỏ thích khỏi “…”|Đã bỏ không thích khỏi “…”|\
Đã bỏ phản ứng cười khỏi “…”|Đã bỏ nhấn mạnh khỏi “…”|Đã bỏ dấu hỏi khỏi “…”|Đã xóa * khỏi “…”
||||||Премахнато * от “…”
"""

# What an iPhone names in English when there is no text to quote.
_FILE_KINDS = {
    "an image": "image/",
    "a movie": "video/",
    "an audio message": "audio/",
    "an attachment": "",
}
_OPENING, _CLOSING = '[“„«「"]', '[”“»」"]'
_HIDDEN_MARKS = re.compile(
    r"\u200a[^\u200a-\u200c]*(?P<mark>[\u200b\u200c])(?P<emoji>[^\u200b\u200c]+)(?P=mark)"
    r"[^\u200a-\u200c]*\u200a(?P<quote>.+)\u200a[^\u200a-\u200c]*\u200a",
    re.DOTALL,
)
_WORTH_A_LOOK = re.compile(rf"\u200a|{_OPENING}|(?:{'|'.join(_FILE_KINDS)})$")

# These three look the same as the signs that every version of Messages has.
_CLASSIC = {"❤": HEART, "👍": LIKE, "👎": DISLIKE}

_date = attrgetter("date")
_SECOND = 1_000_000_000
_WEEK = 7 * 24 * 3600 * _SECOND
# Older iPhones quote only the beginning. A shorter one could belong to many messages.
_SHORTEST_BEGINNING = 20


@dataclass(frozen=True)
class Reaction:
    """What a text says about another message."""

    kinds: frozenset[int]  # more than one where a language has the same words for them
    kind: int
    is_removal: bool
    emoji: str | None = None
    quote: str | None = None
    file_kind: str | None = None

    def undoes(self, other: Reaction) -> bool:
        return bool(self.kinds & other.kinds) and self.emoji == other.emoji


def read_reaction(text: str) -> Reaction | None:
    """Read a text as a reaction, in any of the known languages."""
    if not _WORTH_A_LOOK.search(text):
        return None
    if found := _HIDDEN_MARKS.fullmatch(text):
        return _emoji_reaction(found["emoji"], found["mark"] == "\u200c", quote=found["quote"])
    for pattern, kinds, is_removal in _patterns():
        found = pattern.fullmatch(text.strip())
        if not found:
            continue
        parts = found.groupdict()
        file_kind = _FILE_KINDS.get((parts.get("file") or "").lower())
        if EMOJI in kinds:
            reaction = _emoji_reaction(
                parts["emoji"], is_removal, quote=parts["quote"], file_kind=file_kind
            )
            if reaction is None:
                continue
            return reaction
        # French says Aimé for a heart and for a thumb. The thumb claims less.
        return Reaction(kinds, max(kinds), is_removal, quote=parts["quote"], file_kind=file_kind)
    return None


def _emoji_reaction(
    emoji: str, is_removal: bool, *, quote: str | None, file_kind: str | None = None
) -> Reaction | None:
    emoji = emoji.strip()
    if len(emoji) > 20 or emoji.isascii() or any(sign.isalpha() for sign in emoji):
        return None
    if classic := _CLASSIC.get(emoji.replace("\ufe0f", "")):
        return Reaction(frozenset({classic}), classic, is_removal, None, quote, file_kind)
    return Reaction(frozenset({EMOJI}), EMOJI, is_removal, emoji, quote, file_kind)


@lru_cache(maxsize=1)
def _patterns() -> list[tuple[re.Pattern[str], frozenset[int], bool]]:
    kinds: dict[tuple[str, bool], set[int]] = defaultdict(set)
    for table, is_removal in ((_ADDED, False), (_REMOVED, True)):
        for line in table.strip().splitlines():
            for kind, phrase in enumerate(line.split("|"), start=HEART):
                if phrase:
                    kinds[phrase, is_removal].add(kind)
    return [
        (_pattern(phrase), frozenset(which), is_removal)
        for (phrase, is_removal), which in kinds.items()
    ]


def _pattern(phrase: str) -> re.Pattern[str]:
    before, after = re.split("[“„«「]…[”“»」]", phrase)

    def words(text: str) -> str:
        text = re.escape(text).replace(r"\*", "(?P<emoji>.+?)").replace("'", "['’]")
        return re.sub(r"(\\?\s)+", r"\\s*", text)

    files = "|".join(_FILE_KINDS)
    target = rf"(?:{_OPENING}(?P<quote>.+){_CLOSING}|(?P<file>{files}))"
    return re.compile(words(before) + target + words(after), re.DOTALL | re.IGNORECASE)


@dataclass
class _Chat:
    """What somebody can react to in one conversation, all in the order of time."""

    by_text: dict[str, list[iOSMessage]] = field(default_factory=lambda: defaultdict(list))
    by_beginning: dict[str, list[iOSMessage]] = field(default_factory=lambda: defaultdict(list))
    by_file: dict[str, list[iOSMessage]] = field(default_factory=lambda: defaultdict(list))

    def add(self, msg: iOSMessage) -> None:
        if text := _comparable(msg.text or ""):
            self.by_text[text].append(msg)
            self.by_beginning[text[:_SHORTEST_BEGINNING]].append(msg)
        for kind in _FILE_KINDS.values():
            if any(att.mime_type.startswith(kind) for att in msg.attachments):
                self.by_file[kind].append(msg)

    def find(self, reaction: Reaction, date: int) -> tuple[iOSMessage, int] | None:
        """The one message a reaction can mean, and the part of it."""
        if reaction.file_kind is not None:
            msg = _only_one(self.by_file.get(reaction.file_kind, []), date)
            return (msg, 0) if msg and len(msg.attachments) == 1 else None
        quote = _comparable(reaction.quote or "")
        found = self.by_text.get(quote, [])
        beginning = quote.removesuffix("…").rstrip()
        if not found and quote.endswith("…") and len(beginning) >= _SHORTEST_BEGINNING:
            alike = self.by_beginning.get(beginning[:_SHORTEST_BEGINNING], [])
            found = [m for m in alike if _comparable(m.text or "").startswith(beginning)]
        msg = _only_one(found, date)
        return (msg, len(msg.attachments)) if msg else None


def _only_one(messages: list[iOSMessage], date: int) -> iOSMessage | None:
    """The only candidate of the last seven days, or else the only one at all."""
    # An MMS knows its time only to the second.
    end = bisect_left(messages, date + _SECOND, key=_date)
    start = bisect_right(messages, date - _WEEK, hi=end, key=_date)
    return messages[end - 1] if end - start == 1 or start == end == 1 else None


def _comparable(text: str) -> str:
    text = text.replace(ATTACHMENT_PLACEHOLDER, "").replace("\ufe0f", "")
    return " ".join(unicodedata.normalize("NFC", text).split())


def attach_reactions(
    messages: Sequence[iOSMessage],
) -> tuple[list[iOSMessage], list[iOSMessage]]:
    """Make reactions out of the texts that are certainly some.

    Returns:
        All messages with the reactions at the end, so that what they belong to is
        written first; and the texts of reactions that were changed or taken back.
    """
    read = {
        msg.guid: reaction
        for msg in messages
        if msg.text and not msg.attachments and (reaction := read_reaction(msg.text))
    }
    chats: dict[str, _Chat] = {m.chat_identifier: _Chat() for m in messages if m.guid in read}
    if not chats:
        return list(messages), []
    for msg in sorted((m for m in messages if m.chat_identifier in chats), key=_date):
        if msg.guid not in read:
            chats[msg.chat_identifier].add(msg)

    # On an iPhone everybody has one reaction for each message.
    current: dict[tuple[str, str], tuple[iOSMessage, Reaction, Tapback]] = {}
    gone: list[iOSMessage] = []
    in_order = sorted(
        (m for m in messages if m.guid in read), key=lambda m: (m.date, read[m.guid].is_removal)
    )
    for msg in in_order:
        reaction = read[msg.guid]
        found = chats[msg.chat_identifier].find(reaction, msg.date)
        if found is None:
            continue
        target, part = found
        place = (target.guid, "" if msg.is_from_me else msg.handle_id)
        before = current.get(place)
        if reaction.is_removal:
            if before and reaction.undoes(before[1]):
                gone += [before[0], msg]
                del current[place]
            continue
        if before:
            gone.append(before[0])
        current[place] = (msg, reaction, _tapback(reaction, target, part))

    tapbacks = [replace(msg, tapback=tapback) for msg, _, tapback in current.values()]
    moved = {msg.guid for msg in (*tapbacks, *gone)}
    return [m for m in messages if m.guid not in moved] + tapbacks, gone


def _tapback(reaction: Reaction, target: iOSMessage, part: int) -> Tapback:
    files = len(target.attachments)
    words = (target.text or "")[files:] if part == files else ""
    return Tapback(
        kind=reaction.kind,
        emoji=reaction.emoji,
        target_guid=target.guid,
        part=part,
        length=len(words.encode("utf-16-le")) // 2 if words else 1,
        summary=words or ATTACHMENT_PLACEHOLDER,
    )
