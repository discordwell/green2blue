"""Account for every line of an export: taken over, or left out and why."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from enum import Enum

from green2blue.models import ConversionResult

_EXAMPLES = 5


class LeftOut(Enum):
    """Why a message was not taken over. The values are read by the user."""

    ALREADY_THERE = "Already on the iPhone"
    REPEATED = "Twice in the export"
    EMPTY = "Empty, or never downloaded on the Android phone"
    DRAFT = "Draft that was never sent"
    UNREADABLE = "Damaged line in the export"
    CHOSEN = "Left out by you"
    REACTION_GONE = "Reaction that was changed or taken back"


@dataclass
class Account:
    """What became of an export.

    ``messages``, ``reactions``, ``photos``, ``videos`` and ``files`` are counted
    in the finished backup, not while writing it. A reaction that arrives as a line
    of text is one of the messages.
    """

    lines: int = 0
    messages: int = 0
    reactions: int = 0
    photos: int = 0
    videos: int = 0
    files: int = 0
    chats: int = 0
    groups: int = 0
    left_out: Counter[LeftOut] = field(default_factory=Counter)
    files_missing: int = 0
    examples: dict[LeftOut, list[str]] = field(default_factory=dict)

    def leave_out(self, reason: LeftOut, example: str = "") -> None:
        self.left_out[reason] += 1
        examples = self.examples.setdefault(reason, [])
        if example and len(examples) < _EXAMPLES:
            examples.append(example)

    def count_conversion(self, conversion: ConversionResult) -> None:
        """Count what will arrive, before anything is written."""
        self.reactions = sum(1 for msg in conversion.messages if msg.tapback)
        self.messages = len(conversion.messages) - self.reactions
        self.chats = len(conversion.chats)
        self.groups = sum(1 for chat in conversion.chats if chat.style == 43)
        for msg in conversion.messages:
            for att in msg.attachments:
                self.count_file(att.mime_type)

    def count_file(self, mime_type: str | None) -> None:
        kind = (mime_type or "").split("/", 1)[0]
        if kind == "image":
            self.photos += 1
        elif kind == "video":
            self.videos += 1
        else:
            self.files += 1

    @property
    def balanced(self) -> bool:
        """Every line is either in the backup or has a reason."""
        return self.lines == self.messages + self.reactions + sum(self.left_out.values())

    def as_dict(self) -> dict[str, object]:
        """A form for JSON, with the reasons in words."""
        return {
            "lines": self.lines,
            "messages": self.messages,
            "reactions": self.reactions,
            "photos": self.photos,
            "videos": self.videos,
            "files": self.files,
            "chats": self.chats,
            "groups": self.groups,
            "files_missing": self.files_missing,
            "left_out": [
                {"reason": r.value, "count": n, "examples": self.examples.get(r, [])}
                for r, n in self.left_out.most_common()
            ],
        }

    def lines_of_text(self) -> list[str]:
        """The account as a person reads it in a terminal."""
        out = [
            f"Messages:        {self.messages:,} of {self.lines:,}",
            f"Conversations:   {self.chats:,} (groups: {self.groups:,})",
            f"Pictures:        {self.photos:,}",
        ]
        if self.reactions:
            out.append(f"Reactions:       {self.reactions:,}, on the messages they belong to")
        if self.videos:
            out.append(f"Videos:          {self.videos:,}")
        if self.files:
            out.append(f"Other files:     {self.files:,}")
        if self.files_missing:
            out.append(f"Not in the ZIP:  {self.files_missing:,} pictures or files")
        for reason, count in self.left_out.most_common():
            out.append(f"Not taken:       {count:,} - {reason.value}")
        return out
