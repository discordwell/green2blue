# Support Matrix

This file tracks what green2blue supports. The restore was last seen to work on a real
iPhone in March 2026 with iOS 26.3.1. iOS 27 has not been tried, see
[PHONE_TEST.md](PHONE_TEST.md).

## Fully supported

- SMS text messages (including alphanumeric sender IDs such as Indian DLT headers like `AD-AXISBK-S`, `JE-JioPay-S`, brand names like `Google`, mixed alphanumeric IDs like `AX-611123`, and Indian 7–8 digit extended short codes such as `56161702` and `57575711` with `--country IN`)
- MMS text + image messages
- MMS text + video messages
- Group MMS threads
- Inline media rendering in Messages
- Clickable URLs inside restored message bubbles
- Encrypted local iPhone backups
- Exports that the Android app encrypted (`.ssef`)
- Restored messages surviving Apple ID sign-in and Messages in iCloud

## Supported with current known constraints

- RCS-like Android exports are imported through the existing SMS/MMS pipeline
- Attachment filenames are normalized for iOS realism but are not guaranteed to match the original Android names
- Reactions that the Android phone received as text (Liked “…”, 👍 to “…”) arrive as text. `--reactions tapback` puts them on the message they quote. Nobody has seen yet how an iPhone draws that in an SMS conversation
- Drafts are left out and counted, because they were never sent
- Messages that failed on the Android phone arrive like sent ones
- Imported messages are local-only on first restore and do not pretend to be CloudKit-authored records

## Explicitly unsupported or downgraded

- Message edits
- Stickers
- Links from a reply to the message it answers: the export does not hold them, so a reply arrives as an ordinary message
- Whether and when the other side read a message, and when the owner read one: the export holds only read or unread for received messages, and that arrives
- Names of groups: the export does not hold them
- Rich app-embedded cards or proprietary message extensions

These items should produce warnings instead of silently pretending to be fully preserved.

## Product rule

If a feature is not fully preserved, green2blue should:

1. preserve the message if possible in downgraded form
2. emit a warning in the migration report
3. document the downgrade in this matrix
