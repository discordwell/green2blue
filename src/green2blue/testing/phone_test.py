"""Write the export for the test on a real iPhone (docs/PHONE_TEST.md).

Every message says what the iPhone should show, so the test needs no list of
expected values beside it. All numbers belong to the range kept for fiction.

    python -m green2blue.testing.phone_test phone-test.zip
"""

from __future__ import annotations

import json
import sys
import time
import zipfile
from pathlib import Path

from green2blue.testing.sample import ASSETS, OWNER

_PARTS = "/data/user_de/0/com.android.providers.telephony/app_parts"


def write(path: Path, now: int | None = None) -> int:
    """Write the export. The newest conversation is number 1. Returns the number of messages."""
    now = now or int(time.time())
    book = _Book(now)

    book.sms(1, "1a. This is a plain message from the old phone.")
    book.sms(1, "1b. And this is the answer. It should be on the right side.", sent=True)
    book.sms(2, "2. Not read yet: this conversation should have a blue dot.", read=False)
    book.sms(3, "3. This link should open when you tap it: https://example.com")
    book.sms(4, "4. Four signs in one line, none of them broken: 👨‍👩‍👧‍👦 👍🏽 🇪🇺 שלום")
    book.photo(5, "5a. A picture should be above this line.", ["fixture_receipt.jpg"])
    book.photo(5, "5b. A sent picture should be above this line.", ["fixture_rcs.jpg"], sent=True)
    book.photo(6, None, ["fixture_group.png"])
    book.photo(6, None, ["fixture_rcs.jpg"], at_once=True)
    book.sms(6, "6. Two different pictures should be above. They came in the same second.")
    book.photo(7, "7. A video should be above this line and should play.", ["fixture_clip.mp4"])
    group = [_number(81), _number(82)]
    book.group(8, group, "8a. One group with two people. This came from the first of them.")
    book.group(8, group, "8b. This was sent to both. It belongs in the same group.", sent=True)
    joined = [*group, _number(83)]
    book.group(8, joined, "8c. A third person joined. This should still be the same group.")
    book.sms(9, "9. The sender should read MY-BANK.", address="MY-BANK")
    book.sms(10, "10. The sender should read 72645.", address="72645")
    book.sms(11, "11a. Did the heart arrive?", sent=True)
    book.sms(11, "Loved “11a. Did the heart arrive?”")
    book.sms(11, "11b. Is there a heart on the message above, or a line that says Loved?")
    book.photo(12, None, [], missing="PART_gone.jpg")
    book.sms(12, "12. Above should be a note that a picture is missing.")
    book.sms(13, "13. This message should be from May 2012.", when=1336800000)

    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as out:
        lines = [json.dumps(record, ensure_ascii=False) for record in book.records]
        out.writestr("messages.ndjson", "\n".join(lines) + "\n")
        for name, asset in book.files.items():
            out.writestr(f"data/{name}", ASSETS.joinpath(asset).read_bytes())
    return len(book.records)


def _number(n: int) -> str:
    return f"+120255501{n:02d}"


class _Book:
    def __init__(self, now: int):
        self.now = now
        self.records: list[dict[str, object]] = []
        self.files: dict[str, str] = {}
        self._minute = 0

    def _when(self, conversation: int, *, at_once: bool = False) -> int:
        # Conversation 1 is the newest, and within one the lines go down.
        self._minute += 0 if at_once else 1
        return self.now - conversation * 3600 + self._minute * 20

    def sms(
        self,
        conversation: int,
        body: str,
        *,
        sent: bool = False,
        read: bool = True,
        address: str | None = None,
        when: int | None = None,
    ) -> None:
        when = when or self._when(conversation)
        self.records.append(
            {
                "_id": str(len(self.records) + 1),
                "thread_id": str(conversation),
                "address": address or _number(conversation),
                "date": str(when * 1000),
                "date_sent": "0" if sent else str(when * 1000),
                "read": "1" if read else "0",
                "type": "2" if sent else "1",
                "body": body,
            }
        )

    def photo(
        self,
        conversation: int,
        text: str | None,
        assets: list[str],
        *,
        sent: bool = False,
        at_once: bool = False,
        missing: str | None = None,
    ) -> None:
        parts: list[dict[str, str]] = []
        for asset in assets:
            name = f"PART_{len(self.files) + 1:04d}_{asset}"
            self.files[name] = asset
            kind = {"jpg": "image/jpeg", "png": "image/png", "mp4": "video/mp4"}[asset[-3:]]
            parts.append({"ct": kind, "cl": asset, "_data": f"{_PARTS}/{name}"})
        if missing:
            parts.append({"ct": "image/jpeg", "cl": missing, "_data": f"{_PARTS}/{missing}"})
        if text:
            parts.append({"ct": "text/plain", "chset": "106", "text": text})
        self._mms(conversation, [_number(conversation)], parts, sent, at_once=at_once)

    def group(self, conversation: int, people: list[str], text: str, *, sent: bool = False) -> None:
        part = {"ct": "text/plain", "chset": "106", "text": text}
        self._mms(conversation, people, [part], sent)

    def _mms(
        self,
        conversation: int,
        people: list[str],
        parts: list[dict[str, str]],
        sent: bool,
        *,
        at_once: bool = False,
    ) -> None:
        sender = "insert-address-token" if sent else people[0]
        others = people if sent else [*people[1:], OWNER]
        self.records.append(
            {
                "_id": str(len(self.records) + 1),
                "thread_id": str(conversation),
                "date": str(self._when(conversation, at_once=at_once)),
                "date_sent": "0",
                "msg_box": "2" if sent else "1",
                "m_type": "128" if sent else "132",
                "read": "1",
                "__sender_address": {"address": sender, "type": "137", "charset": "106"},
                "__recipient_addresses": [
                    {"address": number, "type": "151", "charset": "106"} for number in others
                ],
                "__parts": parts,
            }
        )


if __name__ == "__main__":
    target = Path(sys.argv[1] if len(sys.argv) > 1 else "phone-test.zip")
    print(f"{write(target)} messages in {target}")
