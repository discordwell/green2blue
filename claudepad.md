# Proven Runbook

## 2026-03-11 proven wet-test path (secondary iPhone 12, iOS 26.3.1)
- This path is now confirmed end-to-end on-device.
- Preconditions:
  - Phone is at the normal home screen, paired, and unlocked.
  - Do not sign into iCloud or enable Messages in iCloud before the restore test.
  - Local backup encryption must be ON. Unencrypted restores can succeed but Messages content will not appear.
  - Keep the phone connected and do not cancel a restore because the UI looks quiet.
- Proven sequence:
  1. Start from a clean device state and complete minimal local setup to the home screen.
  2. Enable local backup encryption and keep using the same backup password for the whole run.
  3. Create a fresh encrypted baseline backup from the phone.
  4. Copy that backup to a new restore-working directory. Never modify the baseline in place.
  5. Run `green2blue inject ... --password <backup_password>` against the copied backup.
  6. Verify the modified backup before restore:
     - encrypted `Manifest.db` digest for `sms.db` must match SHA1 of the encrypted on-disk file bytes
     - injected chats must have `chat_service` rows
     - `green2blue diagnose --injected-only` should show the expected messages
  7. Restore with `idevicebackup2 restore --system --settings --remove --password <backup_password> <restore_root>`.
  8. If the phone asks for the device passcode during backup/restore authorization, enter the iPhone passcode, not the backup password.
  9. After reboot/setup, open Messages and search for the test marker string (for this session: `CLAUDEUS`).
- Known-good artifact from the successful run:
  - restore root: `.live_restore_roots/20260311_043505/`
  - injected export: `.live_test_exports/20260311_041359/claudeus_encrypted_round2.zip`
  - commit with the fix set: `f03a4018f`

## 2026-03-11 root causes fixed
- Encrypted backup manifest digests must use the SHA1 of the encrypted file bytes, not plaintext bytes. Plaintext digesting caused restore failure `MBErrorDomain/205`.
- Chats also need auxiliary indexing in `chat_service`. Without that, Messages can show unread-badge counts while hiding the actual threads from the conversation list.
- `green2blue` device handling now surfaces real backup/restore readiness errors better, but `idevicebackup2` remains the proven live restore tool for this device/iOS combination.

# Session Summaries

## 2026-12-31T22:10Z - A window instead of a terminal, undo, honest count, two downloads (0.2.0)
- **Window** (`window/`): three steps with drawings, green to blue. `green2blue` opens it, `green2blue --demo` shows it with an invented phone. Local server with a token, page in plain JS. `tests/test_window_page.py` drives it in a real browser: run it after every change in `static/`, the server tests do not see a broken page.
- **Undo** (`ios/undo.py`): copies only what a run replaces and writes down what it adds, outside MobileSync. Any error, stop or kill leads back to the exact backup. The full copy beside the backup is gone.
- **Account** (`accounting.py`): every line of the export is in the backup or has a reason; counted from the finished backup.
- **Losses found and mended:** photos of the same second, groups split by the owner's own number, a text to two people filed under the first, renamed pictures (`#`, `?`, `%`), business and e-mail senders, subjects, HTML text. Pull request 1 from GitHub is taken over.
- **Export app 2.13:** encrypted exports (`.ssef`) are read in place. Android 17 hides encrypted RCS from it, and Google Messages is reported to keep sent RCS back since about May 2026; the window notices the second.
- **Reactions** become tapbacks only with `--reactions tapback`, because nobody has seen one in an SMS chat on a phone. `docs/PHONE_TEST.md` settles it.
- **Downloads:** one universal2 `.dmg`, one Windows installer. The old "Intel" Mac file was an arm64 program. `release.yml` can be started by hand and then publishes nothing. It has never run on GitHub.
- **Speed:** 200,000 messages with 10,000 photos 29 s and 423 MB; with 8 GB of pictures 55 s. Before, the time grew with the square of the number of photos.
- **Windows:** the suite also runs with a Windows Python under Wine. It found a bug that Linux and Mac cannot show: a file that somebody has open cannot be replaced there. Use `undo.swap_in` for every swap.
- **Not proven:** restoring a changed backup on iOS 27.

## 2026-06-19T00:00Z - Fix silent data loss for "00" international-prefix numbers (+9 tests)
- Clean tree, no WIP. Audited the conversion entry points (`converter/phone.py`, `converter/message_converter.py`, `parser/ndjson_parser.py`) — the least-touched-recently consequential path, since direction/overwrite bugs were already handled in the last two passes.
- **Bug (data loss, international users):** `normalize_phone` handled `+` and single trunk-zero prefixes but NOT the ITU-T `00` international access prefix used everywhere outside North America. A foreign contact stored as `0049170...` / `0044...` (extremely common on EU/Asia/Africa phones — it's how those regions dial and store international numbers) failed `PhoneNormalizationError`. For SMS that **silently skips the entire message** (`convert_messages` catches the error and increments `skipped_count`); for MMS it drops that participant. Reproduced: `00491701234567` (GB) → 0 messages, 1 skipped.
- **Fix:** after the `has_plus` branch and before the country-specific logic, `if digits.startswith("00"): return _validate_international(digits[2:], original)`. `00<cc><national>` is the spelled-out form of `+<cc><national>`; no national numbering plan assigns subscriber numbers beginning with `00`, so a leading `00` unambiguously means "international" regardless of `--country`. Reuses `_validate_international` (E.164 7-15 digit check), so too-short residue still raises.
- **Ordering verified safe:** short-code check (≤6 digits) and `has_plus` both run *before* the new branch, so `00`-short things stay short codes and `+`-numbers are untouched; single trunk-zero (`07788...` GB) doesn't match `00` so trunk handling is unaffected. Works for unknown countries too (placed before the `country not in COUNTRY_RULES` gate).
- **Tests (+9):** `TestInternationalAccessPrefix` (8 cases: UK/DE/FR forms, country-independence, formatting, unknown-country, parity with `+` form, single-zero-still-trunk, too-short-raises) + a converter-level regression (`test_intl_access_prefix_not_dropped`) proving the message is no longer dropped. Updated the `phone.py` module docstring.
- **Verification:** 682 tests pass (was 673, +9). ruff clean. Run with `source .venv/bin/activate && python -m pytest` (venv is a proper editable install). Not pushed (orchestrator pushes).

## 2026-06-18T13:07Z - Fix overwrite-mode "message kind" corruption (+2 tests)
- Clean tree, no WIP. Hunted bugs with parallel review agents over the least-audited consequential modules (`archive/`, `ios/sms_db.py`); verified findings myself before acting.
- **Bug (data integrity, overwrite mode):** `SMSDatabase._overwrite_message` UPDATEd only content columns (`text`, dates, direction flags, attributedBody/MSI). A "sacrifice" pool is *arbitrary existing rows* (`_load_sacrifice_messages` does no filtering), so if a sacrifice row was a tapback/reaction (`associated_message_type != 0`), an app/balloon message (`balloon_bundle_id`/`payload_data`), an audio message (`is_audio_message=1`), a system event (`item_type != 0`), or edited/unsent (`date_edited`/`date_retracted`), those markers survived the overwrite. The injected Android text then rendered as the **wrong kind** of message — e.g. a "loved" reaction to a now-missing message — even though text/date were correct. INSERT mode is unaffected (fresh rows default these to 0/NULL).
- **Fix:** added module constant `_OVERWRITE_RESET_COLUMNS` (24 cols → 0 or NULL, matching a fresh INSERT) and a schema-aware reset loop appended to the overwrite UPDATE's dynamic `opt_sets`/`opt_params`. CK metadata, ROWID, and GUID are deliberately excluded — overwrite mode preserves those on purpose. Guarded by `col in self._msg_schema` so older iOS sms.db schemas are unaffected.
- **Tests:** new `TestOverwriteKindNormalization` (2 tests): one seeds all 24 kind-columns with corrupt values and asserts each normalizes; one asserts the reset does NOT disturb preserved `guid`/`ck_*`. Verified the first FAILS without the fix (`associated_message_type 2000 != 0`).
- Other agent findings triaged but NOT acted on: archive group-clustering can drop a distinct same-titled/overlapping-group message that's byte-identical in the same second (MEDIUM, documented heuristic tradeoff — fix needs deeper merge-design work); dedup misses orphan messages lacking a chat_message_join (LOW, doesn't fire on normal workflow).
- Also corrected two stale/incomplete `ARCHITECTURE.md` sections: the Chat GUID format (groups are `any;+;chat<decimal>`, not the old `any;-;chat{sha256[:16]}` — code changed in a8ca10b, doc never updated) and the Overwrite Mode flow (now documents the kind-column reset).
- **Verification:** 673 tests pass (was 671, +2). ruff clean. Run with `source .venv/bin/activate && python -m pytest` (venv is now a proper editable install — the older "STALE non-editable install" note no longer applies). Not pushed (orchestrator pushes).

## 2026-06-17T21:30Z - Fix message-direction bug for OUTBOX/FAILED/QUEUED/DRAFT (+10 tests)
- **Bug (data integrity):** direction was inferred from `sms.type == 2` / `mms.msg_box == 2` (SENT only). Android's Telephony model also has OUTBOX(4)/FAILED(5)/QUEUED(6)/DRAFT(3) — all owner-authored. These were classified as **received**, so a user's own undelivered/queued/failed messages would land in iOS Messages as if the **contact** sent them. Only INBOX(1) is incoming.
- **Root cause was duplication:** the same direction rule was copied across 4 sites and had drifted. Inject converter (`message_converter._convert_sms/_convert_mms`) hardcoded `== 2`; the archive importer (`android_import`) and the review preview (`review.py`) each had their own `_sms_direction`/`_mms_direction` with `== 2` (re-exporting outgoing buckets as received via `unknown`→type 1); corpus bucketing (`corpus._classify_message`) used `type == 2`.
- **Fix — single source of truth in `models.py`:** added `SMS_OUTGOING_TYPES = {2,3,4,5,6}`, `MMS_OUTGOING_BOXES = {2,3,4}`, and canonical `android_sms_direction()`/`android_mms_direction()` (3-state incoming/outgoing/unknown). Unknown/vendor values still fall back to received (inject) / unknown (archive), preserving prior behavior for unrecognized codes. Rewired all 4 consumers; deleted the 3 duplicate helper copies.
- **DRAFT(3) decision:** treated as outgoing (`is_from_me=True`). A draft is owner-authored; the only alternatives were the strictly-wrong "received" or silent data loss. Minor wrinkle: a draft also gets `is_sent=True` (iOS has no draft concept) — acceptable vs. the direction flip.
- **Independent review subagent** verified the constants vs. the real Android Telephony provider and found the 2 missed sites (review.py, corpus.py), which this fix folds in. Confirmed `ios_import`/`render_verify` correctly derive direction from iOS `is_from_me` (out of scope).
- **Verification:** 671 tests pass (was 661, +10). Every new test proven to FAIL on the pre-fix logic (temporarily reverted each call site, watched it fail, restored). ruff clean. Run with `PYTHONPATH=src python -m pytest` (venv has a STALE non-editable install). Not pushed (orchestrator pushes).

## 2026-06-17T20:40Z - Robustness & resource-safety hardening pass (5 fixes, +10 tests)
- Clean tree, no WIP. Hunted bugs across the codebase with parallel review agents, then verified every finding myself (rejected several false positives: `source_path IS ?` in archive/db.py is the CORRECT nullable-match idiom in SQLite, NOT a bug; the prepare_sync `guid LIKE '...'` "injection" is a hardcoded constant; clone() has no attachment loop — SMS-only by Hack Patrol design; archive import/verify attachment counts already agree because verify filters `text_content IS NULL`).
- **Fix 1 — `review.py` `_handle_export`**: now catches `OSError` (→500), mirroring the sibling `_handle_workflow_apply`. A selected attachment can vanish/become unreadable between the `.exists()` check and `zf.write()`; previously that crashed the request thread with a traceback instead of a clean error.
- **Fix 2 — `parser/ndjson_parser.count_messages`**: skips valid-JSON-but-non-dict lines (`[1,2,3]`, `42`, `"str"`) instead of crashing with AttributeError in `_looks_like_rcs`. Now mirrors `parse_ndjson`'s non-dict handling. (`inspect`/wizard pre-scan path.)
- **Fix 3 — `ios/prepare_sync.prepare_sync`**: `conn.close()` now guaranteed via nested try/finally even if `restore_triggers` raises in the cleanup `finally` (its commit can fail). Same leak class as the recent verify.py fix.
- **Fix 4 — `cli._cmd_diagnose`**: closes its sqlite connection in `finally` (init `conn=None`); a query error on an older sms.db missing `ck_sync_state` used to skip the close. Gave `diagnose` its first tests.
- **Fix 5 — `ios/trigger_utils.drop_triggers`**: debug log counts triggers actually dropped, not total found (unsafe-named triggers are skipped).
- Every fix has a regression test (verified each FAILS without its fix). New `tests/test_trigger_utils.py`; connection-hygiene tests reuse the `_TrackingConnection` pattern from test_verify.py.
- Verification: 661 tests pass (was 651), ruff clean. Run with `PYTHONPATH=src python -m pytest` (the `.green2blue` venv has a STALE non-editable install). A focused review subagent found no correctness problems. Not pushed (orchestrator pushes).

## 2026-06-17T14:11Z - Land review-checkpoint WIP + verify connection fix + ARCHITECTURE docs
- Landed the uncommitted browser-review WIP that built on the prior "Add browser review checkpoint" commit. Server hardening in `review.py`: same-origin POST enforcement, Content-Length bounds, thread-safe single-decision `claim_workflow_result` (loser's filtered export is unlinked + 409), streamed filtered-ZIP writes, 500-on-write-failure that keeps serving, KeyboardInterrupt re-raise; plus reviewed-export pruning (keep 5), debounced search, and DRY helpers (`_start_review_server`, `_build_stats`, `hookSelectionButton`). Wizard handles the result by explicit `action`.
- New `tests/test_review_ui.py` + `tests/fixtures/review_ui_smoke.js`: headless **node** smoke test that evals the embedded review UI JS against a real `ReviewSession.payload()` (skips when node absent; node present here so it runs).
- Fixed real sqlite connection leak in `verify.py`: the `_check_*` helpers only closed on the success path, leaking on `sqlite3.Error` and on `_check_chat_indexes`'s early return. Wrapped each in `contextlib.closing`. NOTE: `with sqlite3.connect(...)` does NOT close — it only manages the transaction. Added a connection-tracking regression test (Connection factory subclass counting `close()` calls).
- Updated `ARCHITECTURE.md`: documented previously-missing `review.py`, `corpus.py`, `credentials.py`, `user_paths.py`, and the whole `archive/` subpackage; refreshed the stale CLI subcommand list and `InjectionMode` enum (insert/overwrite/clone).
- Verification: 651 tests pass (was 649), ruff clean. Tests run with `PYTHONPATH=src python -m pytest` — the `.green2blue` venv has a STALE non-editable install of green2blue, so plain `pytest` imports the wrong copy. CI uses `pip install -e .[dev]` so it's fine there.
- Commits (main): 05ffbc0 (review hardening), 6be8ab0 (verify conn fix), 7d7acbf (architecture docs). Not pushed (orchestrator pushes).

## 2026-03-11T12:00Z - Non-technical user experience (wizard + installers + README)
- Added interactive wizard (`wizard.py`) — guided flow: welcome, ZIP drag-and-drop, inspect, country auto-detection, backup selection, encryption handling, confirm, inject, platform-aware next steps
- Updated `cli.py`: no-args launches wizard on TTY, bare .zip arg suggests `inject`, two-tier help groups (Common/Advanced), `wizard` and `quickstart` subcommands
- Created `green2blue.spec` (PyInstaller) for standalone binaries (macOS arm64/x86_64, Windows x64)
- Created `.github/workflows/release.yml` for tag-triggered binary builds + GitHub Releases
- Created `scripts/install.command` (macOS) and `scripts/install.bat` (Windows) one-click installers
- Overhauled README: hero, easy way (binary download), step-by-step, source install, safety, troubleshooting, CLI reference (moved to docs/CLI.md)
- 536 tests (57 new across test_wizard.py and test_cli.py), lint clean

## 2026-03-11T04:45Z - Encrypted restore path proven on-device
- Confirmed the full encrypted backup workflow on the secondary iPhone 12 running iOS 26.3.1
- Root cause of `MBErrorDomain/205` was wrong digest basis in encrypted `Manifest.db`: SHA1 had to be computed over ciphertext, not plaintext
- Root cause of "badge but no visible threads" was missing `chat_service` rows for injected chats
- Added `chat_service` backfill in `sms_db.py` and verification coverage so this fails offline instead of on-device
- `idevicebackup2` clean control restore succeeded first; modified encrypted restore then succeeded with visible `CLAUDEUS` messages
- Device doctor / backup-state handling improved, but live restore proof came from `idevicebackup2`
- 503 tests pass, plus wet-test success on the repaired restore image

## 2026-03-03T19:00Z - CLONE injection mode (Hack Patrol approach)
- Added `InjectionMode.CLONE` — third mode alongside INSERT and OVERWRITE
- Faithfully reproduces Hack Patrol (2022) single-SMS injection technique
- Clones last existing incoming SMS message, inheriting ALL columns including CK metadata
- Key Hack Patrol choices flagged with `# HACK_PATROL_NOTE:` comments:
  - No trigger dropping (will fail on real sms.db with iOS triggers)
  - CK metadata duplicated (same ck_record_id on all cloned messages)
  - message_summary_info inherited, not generated per-message
  - Chat GUID "SMS;-;" prefix (not "any;-;"), is_filtered=1
  - Plain UUID message GUID (no "green2blue:" prefix)
  - Binary template attributedBody (128 UTF-16 limit, fallback for longer)
- New files: `tests/test_clone.py` (48 tests across 12 classes)
- New classes: `CloneStats`, `CloneSourceError`, `_build_hackpatrol_attributed_body()`
- Pipeline + CLI fully integrated (both encrypted/unencrypted paths)
- 479 tests (48 new), lint clean

## 2026-03-01T14:00Z - iCloud sign-in kills restored messages; overwrite POC built
- Root cause confirmed: CK reconciliation during Apple ID sign-in wipes all local messages
- Without Apple ID: 104K messages load fine from pristine backup sms.db
- Unencrypted backups don't restore messages (Apple gates SMS behind encryption flag)
- Built `scripts/wet_test_overwrite.py` — UPDATE existing messages instead of INSERT
- CK metadata analysis: all messages have unique ck_record_id (64-char hex), base-36 change tags
- `CloudKitSyncingEnabled` flag found in `com.apple.madrid.plist` — can disable in backup
- Organized pristine backups in `.pristine_backups/` by date, cleaned up ~160GB of old copies
- IsFullBackup finding: Apple sets False on all backups; True = full wipe (NOT what we want)
- Next: test if `CloudKitSyncingEnabled=False` in backup survives Apple ID sign-in

## 2026-03-01T08:40Z - Fixed Manifest.db digest corruption + missing directory entries
- Two critical bugs found during backup restore investigation:
  1. Digest corruption: _try_raw_patch blind byte search matched Size/LastModified inside SHA1 digest data
  2. Missing flags=2 directory entries for injected attachment parent paths
- Fix: digest patching now always uses plistlib roundtrip; raw patching only for Size/LastModified
- Fix: _ensure_directory_entries creates flags=2 entries for all parent paths
- Extracted shared extract_mbfile_digest() to plist_utils.py (eliminated 3x duplication)
- Removed dead code (_replace_data_value, unused new_digest param in _try_raw_patch)
- Fixed non-atomic commit in _ensure_directory_entries
- 330 tests (11 new), lint clean

## 2026-03-01T08:00Z - Closed all iOS-generated field gaps
- Implemented destination_caller_id, ck_chat_id, account, account_guid auto-detection
- All auto-detect from most frequent values in existing messages (parallels _detect_account_id pattern)
- ck_chat_id derived from chat GUID: replace `any;-;` prefix with `{service};-;`
- Added `ck_chat_id TEXT` column to test schemas
- Final comparison: 85/97 match, 7 inherently different, 3 CK sync (by design), 2 correct-as-is
- 319 tests (8 new), lint clean
- All iOS-generated fields now closed: attributedBody, message_summary_info, destination_caller_id, ck_chat_id, account, account_guid

## 2026-03-01T06:00Z - Reverse-engineered attributedBody typedstream format
- Analyzed 26,891 real iOS 26.2 attributedBody blobs from sms.db backup
- Format is Apple typedstream (NSArchiver), NOT NSKeyedArchiver binary plist
- Two variants: NSAttributedString (36%) and NSMutableAttributedString (64%) - both accepted by iOS
- Built generator using compact NSAttributedString variant - 100% byte-identical match on 7,499 simple messages
- Only 2 mismatches in 7,501 tested (game invite + multi-part attachment - not generated by green2blue)
- Integrated into sms_db.py _insert_message with dynamic schema detection
- 39 new tests (7 int encoding + 26 blob generation + 6 injection), 311 total, lint clean
- Updated ARCHITECTURE.md with attributedBody documentation

## 2026-03-01T00:00Z - Real backup injection + comparison testing
- Injected test messages into real iOS 26.2 backup copy, compared field-by-field
- Fixed dynamic attachment schema detection (sr_ck_sync_state, preview_generation_state, original_guid)
- Fixed pipeline digest ordering: attachment size update BEFORE Manifest.db digest computation
- Fixed group_title: None instead of '' (15,877/15,884 SMS use NULL)
- Fixed date_recovered: set to 0 (all 27,054 real messages have 0)
- Fixed has_dd_results: set to 0 (iOS populates after data detection, majority have 0)
- Fixed import ordering in sms_db.py (E402 lint)
- Final comparison: 83/94 columns match, 7 inherently different, 4 iOS-generated blobs
- 258 tests pass, lint clean

## 2026-02-28T22:30Z - Field-identical iOS data matching from real backup comparison
- Compared real iOS 26.2 sms.db field-by-field against green2blue output
- Fixed 15+ field mismatches to match real iOS behavior:
  - message: version=10, account/account_guid=NULL, ck_record_id/tag='', was_data_detected=1, is_delivered=True always
  - chat: account_login='E:', server_change_token='', group_id=UUID, account_id auto-detected from existing chats
  - attachment: created_date in seconds (not ns), start_date=0, original_guid=guid
  - later real-backup analysis superseded our early preview-generation guess: `preview_generation_state` behaves like a processing-state field, not a simple image/video enum; for materialized image/video rows the common real values are non-zero (`1` or `3`)
- Updated prepare_sync.py: CK field resets use '' not NULL, server_change_token '' not NULL
- Updated ARCHITECTURE.md with field matching documentation
- 258 tests pass, lint clean

## 2026-02-28T20:00Z - CloudKit metadata for iCloud Messages sync survival
- Added CKStrategy enum (none/fake-synced/pending-upload) to models.py
- Added ck_sync_state, ck_record_id, ck_record_change_tag fields to iOSMessage
- Added ck_sync_state, cloudkit_record_id fields to iOSChat
- Updated sms_db.py INSERT SQL for message and chat tables to include CK columns
- Added _apply_ck_strategy() using dataclasses.replace() in message_converter.py
- Added --ck-strategy flag to CLI inject, wired through pipeline
- Added `diagnose` subcommand (CK sync state distribution, --injected-only filter)
- Created scripts/wet_test_sync.py: 6-strategy A/B test matrix for real device testing
- 19 new tests (8 sms_db + 11 converter), 244 total, lint clean
- Code review: refactored manual dataclass reconstruction to dataclasses.replace()
- Updated ARCHITECTURE.md with CloudKit sync metadata section

## 2026-02-28T12:00Z - Smart backup selection + restore checkpoint rename
- `find_backup()` now auto-selects most recent uninjected backup when multiple exist (no more MultipleBackupsError)
- `list_backups()` filters out `.restore_checkpoint_` directories
- Safety copies renamed from `.g2b_backup_` to `.restore_checkpoint_`
- Added `has_restore_checkpoint()` helper
- Interactive confirmation prompt in CLI inject (skip with `-y`, `--backup`, or non-TTY)
- 7 new/updated tests in test_backup.py, 2 assertion updates in test_pipeline.py

## 2026-02-28T00:00Z - Encrypted backup support
- Implemented full encrypted backup pipeline: decrypt → inject → re-encrypt
- Added `generate_file_key()` and `encrypt_new_file()` to `EncryptedBackup` class
- Added `get_file_encryption_info()` to `ManifestDB` with UID dereference for real iOS blobs
- Added encryption-aware attachment copying and Manifest.db entry creation
- Added `_run_encrypted_pipeline()` in pipeline.py with temp-file approach
- Extracted `SMSDatabase.update_attachment_sizes()` to eliminate duplication
- Fixed fd leak: close `mkstemp` fd immediately, don't hold for pipeline duration
- 18 new tests (22 crypto + 7 pipeline encrypted), 207 total, lint clean
- Updated ARCHITECTURE.md with encrypted flow, key hierarchy, pipeline steps

# Key Findings

## iOS sms.db injection critical notes
- SQLite DDL auto-commits in Python's sqlite3 module - can't put trigger DROP in same transaction as DML
- Trigger management uses try/finally pattern for guaranteed restoration
- Chat GUID: 1:1 = `SMS;-;+phone`, group = `SMS;-;chat{sha256(sorted)[:16]}`
- Content-hash dedup: `sha256(handle_id|date|text)`
- Message GUID prefix: `green2blue:<uuid>`

## SMS Import/Export format
- Real format: `__sender_address` (object) + `__recipient_addresses` (array of objects)
- Legacy/test format: `__addresses` (array of objects) - both supported
- `_data` field contains FULL Android paths (e.g., `/data/user/0/.../PART_xxx.jpg`)
- ZIP stores attachments as `data/{basename}` (just the filename under data/)
- RCS has no explicit type marker - detected via `rcs_*` prefixed fields
- MMS `date` is in seconds; SMS `date` is in milliseconds

## Real backup injection comparison results (94 message columns)
- 85 columns match perfectly between injected and real iOS SMS
- 7 inherently different (ROWID, guid, text, handle_id, date, date_read, date_delivered)
- 3 intentionally different: ck_sync_state/ck_record_id/ck_record_change_tag (unsynced by design)
- 2 correct-as-is: ck_chat_id (different conversation, same format), fallback_hash (89.7% NULL)
- All iOS-generated fields now populated: attributedBody, message_summary_info, destination_caller_id, ck_chat_id, account, account_guid
- Real iOS `has_dd_results`: mostly 0 (iOS populates after data detection runs)
- Real iOS `was_data_detected`: mostly 1 (flag that detection should run)
- Real iOS `group_title`: NULL for 1:1, subject string for MMS groups
- Real iOS `date_recovered`: always 0
- Pipeline MUST update attachment sizes BEFORE computing sms.db digest for Manifest.db

## Test architecture
- 311 tests across 14 test files
- conftest.py has both legacy and real-format fixtures
- Pipeline tests create full synthetic iPhone backups with sms.db, Manifest.db, plists
- Encrypted tests build synthetic keybags with low iteration counts for fast PBKDF2

## Encrypted backup notes
- Key hierarchy: password → PBKDF2 → derived key → unwrap class keys → unwrap per-file keys
- ManifestKey prefix and EncryptionKey prefix are little-endian; keybag TLVs are big-endian
- Real iOS NSKeyedArchiver blobs use `plistlib.UID` references for EncryptionKey (not inline bytes)
- iOS stores plaintext file size in MBFile blobs even for encrypted files
- Protection class 3 (`NSFileProtectionCompleteUntilFirstUserAuthentication`) is standard for SMS data

## Backup management gotchas
- Real sms.db has 22 triggers calling iOS internal functions (verify_chat, etc.) - MUST drop before direct SQL injection
- Finder caches backup list via a system service - renaming directories with `.hidden` suffix is NOT enough to hide backups
- Must physically move backup directories out of MobileSync/Backup/ for Finder to stop showing them
- Unplugging and replugging iPhone may be needed to refresh Finder's backup list
- Restore checkpoint + secondary backups all show same timestamp in Finder (from shared Info.plist Date field), making it impossible for users to distinguish — hide extras before restore
- **IsFullBackup: Apple/Finder sets `False` on ALL backups for this device.** `True` = full wipe-and-restore; `False` = partial overlay (no wipe). Previous sessions manually set `True` which likely caused restore failures. Codebase does NOT set this flag. NEVER set to `True` without explicit reason.

## Attachment row semantics from real backups
- Real `attachment` rows come in at least two distinct shapes:
  - materialized local attachment: `filename` set, `transfer_state=5`, matching `MediaDomain/Library/SMS/Attachments/...` payload present in the backup
  - metadata-only attachment: `filename=NULL`, `transfer_state=0`, `transfer_name` still populated, but no matching attachment payload present in the backup manifest
- The `filename=NULL` / `transfer_state=0` rows are common in real SMS image traffic, including multi-attachment messages. They appear to represent attachments that Messages knows about logically but that are not stored as local backup files.
- For imported media, green2blue should prefer the materialized-local shape, because it is physically copying media bytes into the backup and needs a concrete attachment path for restore.
- When cloning a real attachment row as a template, attachment CloudKit metadata must be scrubbed. Imported attachments should not inherit `ck_sync_state=1`, `ck_record_id`, or `ck_server_change_token_blob` from a synced template row.
- `user_info` is usually a binary plist containing transport metadata, not rendering metadata:
  - many real rows decode to MMCS/iCloud transfer keys like `mmcs-url`, `mmcs-owner`, `decryption-key`, `file-size`
  - some real RCS rows decode to `{'service': 'RCS', 'file': {...}}`
  - many ordinary local JPEG rows have `user_info=NULL`
  - many file-backed SMS/MMS image rows that render correctly also have `user_info=NULL`, so `user_info` is not required for inline media display
  - imported local attachments should not inherit stale `user_info` from a cloned template row
- `preview_generation_state` behaves like a processing-state field, not a media-type enum:
  - the actual SMS/MMS rows that rendered correctly in the wet tests overwhelmingly used `preview_generation_state=0`, with some working iMessage rows at `5`
  - the earlier `3` default was a bad inference caused by cloning prior synthetic rows instead of native attachment templates
  - imported attachments should prefer native same-service templates and preserve their preview state
  - if no good template exists, file-backed image/video imports should fall back to `0`
- `transfer_name` is not globally standardized in real backups:
  - many materialized MMS images use `image000000.jpg`, `image000001.jpg`, etc.
  - many metadata-only rows keep original-looking names like `IMG_5180.JPG`, `Resized_IMG_3175.jpg`, `media-1.png`, or hash-like filenames
  - conclusion: sequential `image000000.ext` naming is common, but not universal
  - direction matters somewhat, but not enough to derive a strict rule:
    - incoming image attachments are more often metadata-only (`filename=NULL`, `transfer_state=0`)
    - outgoing image attachments are more often materialized local files (`filename` set, `transfer_state=5`)
    - outgoing image `transfer_name` values skew heavily toward original camera-style names (`IMG_...`)
    - incoming image `transfer_name` values are mixed between `image000000.ext` and original-looking names
  - practical conclusion: for incoming SMS/MMS photo imports, `image000000.ext` style is the safest default; do not overfit beyond that

## message_summary_info plist structure (reverse-engineered from real iOS 26.2)
- Binary plist dict on every message with text (27,033/27,050 messages in real backup)
- Only 17 messages with NULL blob — all system events (item_type != 0) with no text
- Canonical SMS blob: `{'cmmS\x10': 0, 'cmmAO': 0}` — covers 80%+ of SMS messages
- Key meanings decoded from 27K+ message corpus:
  - `cmmS\x10`, `cmmAO` = always 0, universal metadata keys
  - `ust` = "uses shared transport" (True for iMessage, rare on SMS)
  - `amc` = associated message count (0=normal, 1=tapback-target)
  - `oui` = "originating user identifier" (SMS received, sender handle)
  - `ams` = associated message summary (truncated original text in tapbacks)
  - `ampt` = associated message part typed (NSAttributedString blob)
  - `enc` = encrypted (bool, some iMessage threads)
  - `osn` = original service name (e.g., 'iMessage' for SMS-fallback)
  - `ec` = edit corrections, `ep` = edit parts, `otr` = original text range
  - `smm` = spam ML metadata (iOS filter results on shortcodes)
  - `swybid`/`swyan` = Shared With You bundle ID / app name
  - `raa` = RCS authentication assessment
  - `uat` = unknown attachment type? (True for RCS attachment-only)
  - `rfgs` = reply-from GUIDs, `rp` = reply parts
  - `eogcd` = edit or generation count/delta
  - `amsa` = associated message Siri author, `amab` = associated message attributed body
  - `hbr` = has been replied
- plistlib key order differs from iOS but both are valid binary plists
- Schema detection (`message_summary_info in self._msg_schema`) ensures older iOS versions unaffected
- 272 tests (14 new for message_summary), lint clean

## attributedBody typedstream format (reverse-engineered from real iOS 26.2)
- Apple typedstream v4 format (header: `04 0b 'streamtyped' 81 e8 03`), system version 1000
- NOT NSKeyedArchiver — this is the older NSArchiver binary serialization
- Class hierarchy: NSAttributedString > NSObject, with NSString storing text as UTF-8
- Simple messages have single attribute run: `__kIMMessagePartAttributeName = NSNumber(0)`
- Typedstream integer encoding: 0-127 = single byte, 128-32767 = `0x81` + u16 LE, 32768+ = `0x82` + u32 LE
- String length field encodes UTF-8 byte count; iI fields encode (run_count, UTF-16_code_units)
- NSString.length = UTF-16 code units (BMP chars = 1, astral/emoji = 2 per surrogate pair)
- Two variants in real data: NSAttributedString (compact, 177+ bytes) and NSMutableAttributedString (+48 bytes overhead)
- Attachment-bearing messages need multipart attributedBody with explicit `__kIMFileTransferGUIDAttributeName` runs; otherwise Messages may show "Attachment: 1 photo" without rendering inline media
- URL-bearing SMS do not become clickable from the simple single-run form after restore
- Wet test result: clickable restored URLs require a mutable attributed-body variant carrying `__kIMLinkAttributeName` over the URL range, plus `message.has_dd_results = 1`
- Wet test result: `__kIMDataDetectedAttributeName` is not required for clickable links; `LINK1` and `REALCLONE` worked without needing a synthetic DD blob, while `FLAG1` proved that `has_dd_results = 1` alone is insufficient
- Cache indices shift between variants: non-mutable uses 0x94/0x96/0x99 for NSObject/'+'/i refs; mutable uses 0x95/0x98/0x9b
- Schema detection: `attributedBody in self._msg_schema` ensures older iOS versions unaffected
- The 868686 trailer = three nested end-of-object markers (NSDictionary, attribute run, NSAttributedString)

## Wet-test probe rules (proven on the iPhone 12 test device)
- For wet-test probes, make new test messages unread and timestamp them at "now" so they sort to the top of Messages
- Do not bury new probes back in 2023-era threads; front-of-list placement makes pass/fail much easier to read on-device
- Freshly generated external/synthetic images are valid test assets; they do not need to come from an existing iPhone backup to render, as long as the restored message/attachment metadata shape is correct
- When testing restores with modified `sms.db`, erase the test phone first, do minimal local setup to the home screen, keep `Find My iPhone` off, then restore once from the prepared image
- `idevicebackup2 restore` may occasionally fail the first MobileBackup2 protocol exchange with `Could not perform backup protocol version exchange, error code -1`; on this device an immediate retry from the unchanged prepared image often succeeds

## CloudKit sync test in progress
- 6 test messages injected into main backup (<UDID>) with password `<backup password>`
- Restore checkpoint moved to /tmp/ during restore (must move back after)
- Secondary backup (031457) also moved to /tmp/
- Test phones: +15550000001 through +15550000006 (Tests A-F)
- After restore+sync, run: `python scripts/wet_test_sync.py --diagnose <backup_path> --password <backup password>`
