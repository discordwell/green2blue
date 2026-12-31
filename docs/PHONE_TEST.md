# Test on a real iPhone

About ten minutes of attention, plus the time the backup and the restore take by themselves. It was last passed on 2026-03-11 with iOS 26.3.1, in an older version and with fewer cases. It has not been done on iOS 27.

Use an iPhone without anything on it that you need. A restore puts the whole phone back to the backup.

## Prepare

1. Write the test messages: `python -m green2blue.testing.phone_test ~/Downloads/phone-test.zip`
2. On the iPhone, turn off Find My. Write one message to somebody, so that the phone has a conversation of its own.
3. Open green2blue and follow it: back up with **Encrypt local backup**, take `phone-test.zip`, move, restore.

## Look at the iPhone

Open Messages. The conversations stand in the order 1 to 12, and 13 is at the bottom. Every message says what should be there. Tick what is right:

- [ ] 1 plain text, left and right
- [ ] 2 blue dot for unread
- [ ] 3 link opens
- [ ] 4 emoji and Hebrew are whole
- [ ] 5 received and sent picture
- [ ] 6 two pictures of the same second
- [ ] 7 video plays
- [ ] 8 one group, with the answer and the third person
- [ ] 9 and 10 named sender and short number
- [ ] 11 the heart: on the message, or as a line of text
- [ ] 12 note about the missing picture
- [ ] 13 message from May 2012
- [ ] the phone's own conversation is still there
- [ ] an answer to conversation 8 goes to the whole group (do not send it, only look at the names on top)

Then sign in to iCloud, turn on Messages in iCloud, wait five minutes and look again. Everything should still be there.

## Once more, for reactions

green2blue leaves reactions as text, because nobody has seen yet what an iPhone does with a real one in a text conversation. To find out, start from a new backup and use the terminal for this one step: `green2blue inject ~/Downloads/phone-test.zip --reactions tapback`. Restore and look at conversation 11. If the heart sits on the message, the default can change (`DEFAULT_REACTIONS` in `converter/reactions.py`).

## Write down

- iOS version, and macOS or Windows version
- the words on every button that green2blue names differently
- what the Mac asked before green2blue could read the backups
- each number above that was not right, with a screenshot

## What only this test can show

- whether iOS 27 takes a changed backup at all: Apple tightened the handling of databases in backups with 27.3.1
- how a reaction looks that was written into an SMS conversation
- whether the messages stay after iCloud has synced
- the exact words in Finder, Apple Devices and System Settings
