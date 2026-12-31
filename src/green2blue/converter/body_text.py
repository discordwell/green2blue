"""The text of a message as a person reads it."""

from __future__ import annotations

from collections.abc import Iterable
from html.parser import HTMLParser

from green2blue.models import MMSPart

_HTML_TYPES = frozenset({"text/html", "application/vnd.wap.xhtml+xml", "application/xhtml+xml"})
_TEXT_TYPES = _HTML_TYPES | {"text/plain"}


def is_text(part: MMSPart) -> bool:
    """Whether a part belongs into the bubble. Text that lies in a file is an attachment."""
    return part.content_type in _TEXT_TYPES and (bool(part.text) or not part.data_path)


def read_text(parts: Iterable[MMSPart], subject: str | None) -> str | None:
    """Join a subject and the text parts. The same text in two forms appears once."""
    texts: list[str] = [subject] if subject else []
    for part in parts:
        if not is_text(part) or not part.text:
            continue
        text = _html_to_text(part.text) if part.content_type in _HTML_TYPES else part.text
        if text and text not in texts:
            texts.append(text)
    return "\n".join(texts) or None


def _html_to_text(html: str) -> str:
    reader = _HtmlReader()
    reader.feed(html)
    reader.close()
    lines = (" ".join(line.split()) for line in "".join(reader.pieces).split("\n"))
    return "\n".join(line for line in lines if line)


class _HtmlReader(HTMLParser):
    _BREAKS = frozenset({"br", "p", "div", "li", "tr", "h1", "h2", "h3"})
    _HIDDEN = frozenset({"head", "style", "script"})

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.pieces: list[str] = []
        self._hidden = 0

    def handle_starttag(self, tag: str, attrs: object) -> None:
        self._hidden += tag in self._HIDDEN
        if tag in self._BREAKS:
            self.pieces.append("\n")

    def handle_endtag(self, tag: str) -> None:
        self._hidden = max(0, self._hidden - (tag in self._HIDDEN))
        if tag in self._BREAKS - {"br"}:
            self.pieces.append("\n")

    def handle_data(self, data: str) -> None:
        if not self._hidden:
            self.pieces.append(data)
