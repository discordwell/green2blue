# CLI Reference

Full reference for all green2blue commands and options.

## Install

With Python 3.10 or newer:

```bash
pip install green2blue
```

The downloaded program is the command line too when it gets arguments. On a Mac it is `/Applications/green2blue.app/Contents/MacOS/green2blue`, on Windows `%LOCALAPPDATA%\Programs\green2blue\green2blue.exe`. The Windows one prints into the terminal, but it cannot ask questions. Give it `--password`, or use pip.

## Quickstart

```bash
green2blue                             # opens the window
green2blue wizard                      # asks for everything in the terminal
green2blue inject export.zip --dry-run  # shows what would happen
green2blue inject export.zip           # writes the messages into the newest backup
green2blue undo                        # puts the backup back as it was
```

Then restore the backup in Finder, Apple Devices or iTunes. The backup has to be encrypted, because an iPhone does not restore messages from an unencrypted one.

Messages in iCloud can remove the new messages when the iPhone signs in. `inject --disable-icloud-sync` prevents that.

## Commands

### `green2blue` (no arguments)

Opens the window. Over SSH or without a screen it launches the wizard in the terminal, and it prints help when piped.

### `green2blue --demo [mac|windows]`

Opens the window with an invented iPhone backup (password `demo`) and an invented export. Nothing real is read or changed.

### `green2blue <export.zip>`

If run from an interactive terminal, launches the wizard with that ZIP preselected.
If run non-interactively, treats it like `green2blue inject <export.zip>`.

### `green2blue wizard`

Launches the wizard in the terminal, which asks for everything it needs.

### `green2blue quickstart`

Prints a numbered step-by-step guide for the full Android-to-iPhone workflow.

### `green2blue inject <export.zip>`

Inject Android messages into an iPhone backup.

**Common options:**

| Flag | Description |
|------|-------------|
| `--backup <path\|udid>` | Specify backup (auto-detect if omitted) |
| `--password <pw>` | Backup encryption password (prompted for automatically in interactive terminals) |
| `--export-passphrase <pw>` | Passphrase of an export that the Android app encrypted (`.ssef`) |
| `--dry-run` | Parse and convert without modifying the backup |
| `-y, --yes` | Skip confirmation prompt |
| `-v, --verbose` | Verbose output |
| `-q, --quiet` | Minimal output |

**Advanced options:**

| Flag | Description |
|------|-------------|
| `--country <code>` | Country code for phone normalization (default: US). Alphanumeric SMS sender IDs (e.g., `AD-AXISBK-S`, `Google`) are preserved verbatim regardless of country; `--country IN` also passes through Indian 7–8 digit extended short codes (e.g., `56161702`, `57575711`). |
| `--ck-strategy <strategy>` | CloudKit metadata strategy: `none`, `fake-synced`, `pending-upload`, `icloud-reset` (default: none) |
| `--mode <mode>` | Injection mode: `insert`, `overwrite`, `clone` (default: insert) |
| `--sacrifice-chat <ROWID>` | Chat ROWID to sacrifice (repeatable, required for `--mode overwrite`) |
| `--service <type>` | Message service: `SMS` or `iMessage` (default: SMS) |
| `--reactions <mode>` | `tapback` puts reactions such as Liked “…” on the message they quote, `text` keeps them as lines of text (default: text, until a real iPhone has shown a reaction in an SMS conversation) |
| `--disable-icloud-sync` | Set CloudKitSyncingEnabled=False in backup |
| `--backup-root <path>` | Override default backup directory |
| `--no-attachments` | Skip copying MMS attachment files |
| `--skip-duplicates` | Skip duplicate messages (default: on) |
| `--no-skip-duplicates` | Do not skip duplicate messages |

A run copies the files it changes and writes down the ones it adds. An error or an interruption puts the backup back as it was.

### `green2blue undo [backup]`

Put a backup back as it was before the last run. Without an argument this is the last run on any backup. It takes a path or a UDID. It is no longer possible after the iPhone has made that backup again.

### `green2blue list-backups`

List all available iPhone backups.

| Flag | Description |
|------|-------------|
| `--backup-root <path>` | Override default backup directory |

### `green2blue inspect <export.zip>`

Show export contents (message counts, attachment info) without modifying anything.

### `green2blue review <export.zip>`

Launch a local browser UI for reviewing an Android export before import.

The review UI lets you:
- sort and filter by phone number / participant
- filter by message text
- filter SMS vs MMS
- select/deselect visible conversations
- select/deselect visible messages
- export a filtered ZIP containing only the selected messages

| Flag | Description |
|------|-------------|
| `--host <addr>` | Host interface for the local review server (default: `127.0.0.1`) |
| `--port <n>` | TCP port for the local review server (default: auto) |
| `--no-open-browser` | Do not automatically open the browser |

### `green2blue archive <subcommand>`

Canonical archive workflows for future merge and re-render support.

| Subcommand | Description |
|------------|-------------|
| `archive import-android <zip> <archive.sqlite>` | Import an Android export into a canonical archive |
| `archive import-ios <backup> <archive.sqlite>` | Import an iPhone backup into a canonical archive |
| `archive inspect <archive.sqlite>` | Inspect a canonical archive |
| `archive merge <archive.sqlite>` | Materialize a merged cross-source view inside the archive |
| `archive report <archive.sqlite>` | Generate a migration-oriented archive report |
| `archive verify <archive.sqlite>` | Run consistency checks against a canonical archive |
| `archive export-android <archive.sqlite> <output.zip>` | Export the merged archive view as an Android-style ZIP |
| `archive stage-ios <archive.sqlite> <output-dir>` | Build and persist a reusable iOS-injection stage bundle |
| `archive prepare-ios <zip> <backup> <workflow-dir>` | Build a durable merged archive + stage workflow directory for large-history runs |
| `archive workflow-status <workflow-dir>` | Inspect the persisted state of a durable iOS workflow directory |
| `archive run-ios <workflow-dir>` | Run a prepared durable iOS workflow through the actual iPhone backup injection path |
| `archive inject-ios <archive.sqlite>` | Export the merged view and inject it into an iPhone backup |

#### `green2blue archive import-ios <backup> <archive.sqlite>`

| Flag | Description |
|------|-------------|
| `--backup-root <path>` | Override the default backup directory when resolving a UDID |
| `--password <pw>` | Backup encryption password for encrypted iPhone backups (prompted for automatically in interactive terminals) |
| `--no-resume` | Force a new import run even if the exact same backup state was already imported |

#### `green2blue archive import-android <zip> <archive.sqlite>`

| Flag | Description |
|------|-------------|
| `--no-resume` | Force a new import run even if the exact same export ZIP was already imported |

### `green2blue corpus <subcommand>`

Privacy-safe representative Android sample capture.

| Subcommand | Description |
|------------|-------------|
| `corpus capture <zip> <output.zip>` | Build a redacted representative Android corpus ZIP |

#### `green2blue corpus capture <zip> <output.zip>`

| Flag | Description |
|------|-------------|
| `--max-per-bucket <n>` | Maximum kept messages per representative bucket |
| `--preserve-text` | Keep original message text instead of redacting it |
| `--preserve-media` | Keep original attachment bytes instead of generic replacement media |

### `green2blue verify <backup_path>`

Verify an iPhone backup's integrity after injection.

### `green2blue diagnose`

Diagnose CloudKit sync state of messages in a backup.

| Flag | Description |
|------|-------------|
| `--backup <path\|udid>` | Specify backup (auto-detect if omitted) |
| `--backup-root <path>` | Override default backup directory |
| `--password <pw>` | Backup encryption password (prompted for automatically in interactive terminals) |
| `--injected-only` | Only show green2blue-injected messages |

### `green2blue prepare-sync`

Prepare an injected backup for iCloud sync reset workflow.

| Flag | Description |
|------|-------------|
| `--backup <path\|udid>` | Specify backup |
| `--backup-root <path>` | Override default backup directory |
| `--password <pw>` | Backup encryption password (prompted for automatically in interactive terminals) |

### `green2blue device <subcommand>`

Direct device operations via USB (requires `pymobiledevice3`).

| Subcommand | Description |
|------------|-------------|
| `device list` | List connected iOS devices |
| `device doctor` | Check device readiness for backup/restore |
| `device run-status <run-dir>` | Inspect a persisted live device run bundle and recovery guidance |
| `device backup` | Create a backup from a connected device |
| `device inject <zip>` | Full pipeline: backup, inject, restore |
| `device restore <path>` | Restore a modified backup to a device |

Every live device command writes a run bundle under the green2blue app-state directory:
- macOS: `~/Library/Application Support/green2blue/live_device_runs/`
- Windows: `%LOCALAPPDATA%\green2blue\live_device_runs\`
- fallback: `~/.green2blue/live_device_runs/`

Each bundle contains:
- `metadata.json`
- `progress.json`
- `green2blue.log`
- `mobiledevice.log`
- `recovery.json` when the run fails during a live backup/restore phase

If a live run fails, use:

```bash
green2blue device run-status ~/Library/Application\ Support/green2blue/live_device_runs/<timestamp>_<command>
```

to inspect the recorded phase, last progress, and recommended recovery steps.

### `green2blue --self-test`

Move invented messages into an invented backup in a temporary folder, undo it, and print one line that says whether it worked.

## Environment

green2blue looks for iPhone backups in the platform-specific default location:

- **macOS**: `~/Library/Application Support/MobileSync/Backup/`
- **Windows**: `%USERPROFILE%\Apple\MobileSync\Backup\` (Apple Devices app / Microsoft Store iTunes) or `%APPDATA%\Apple Computer\MobileSync\Backup\` (legacy desktop iTunes)

Use `--backup-root` to override this on any command that accesses backups.

Archives, workflow directories, staged exports, the backups the wizard makes of a
connected iPhone, the copies for `undo` (in `undo/`) and the log of the window
(`green2blue.log`) are in the app-state directory:

- **macOS**: `~/Library/Application Support/green2blue/`
- **Windows**: `%LOCALAPPDATA%\green2blue\`
- **fallback**: `~/.green2blue/`

## Canonical Archive Workflow

The canonical archive is the new target-neutral storage layer for the future
merge product. Today it already supports collecting both sides of a migration
into one archive:

```bash
green2blue archive import-android android-export.zip merged.g2b.sqlite
green2blue archive import-ios /path/to/iphone-backup merged.g2b.sqlite
green2blue archive merge merged.g2b.sqlite
green2blue archive inspect merged.g2b.sqlite
green2blue archive report merged.g2b.sqlite
green2blue archive export-android merged.g2b.sqlite merged-export.zip
green2blue archive prepare-ios android-export.zip <UDID> ~/Library/Application\ Support/green2blue/workflows/<UDID>
green2blue archive run-ios ~/Library/Application\ Support/green2blue/workflows/<UDID>
```

The archive now stores attachment payloads in a content-addressed sidecar blob
store beside the SQLite file at `<archive>.blobs/`. Large media payloads are
deduped by SHA-256 across imports and streamed from disk during export/render
instead of being kept inline inside SQLite.

You can also pass a backup UDID to `archive import-ios` instead of a full path
and combine it with `--backup-root`.

Exact-source archive imports are resumable by default. If the same Android ZIP
or same iPhone backup state is imported again, green2blue reuses the existing
completed import run instead of creating a second empty/deduped run. Use
`--no-resume` to force a fresh run.

`archive report` now includes:
- per-import-run summaries
- winner-source counts from the latest merge
- unsupported/downgraded feature markers
- metadata-only attachment counts

`archive verify` checks:
- import-run recorded counts vs actual archive rows
- incomplete/running import runs
- message attachment flags vs actual attachment parts
- latest merge counters vs materialized merged rows
- metadata-only attachment warnings
- missing external blob files in the archive sidecar store

`archive stage-ios` writes a durable stage bundle containing:
- `merged_export.zip`
- `stage_metadata.json`

The stage command is resumable by default and will reuse a matching stage
directory when the archive path, merge run, country, and mode all match.
It also re-verifies the existing staged ZIP against the archive render plan and
rebuilds the stage automatically if the bundle drifted or was tampered with.

`archive prepare-ios` adds one level above that: a durable workflow directory
for long-running merged imports. It persists:
- `merged.g2b.sqlite`
- `stage/merged_export.zip`
- `workflow_state.json`

The workflow command is resumable by default. If the Android export, iPhone
backup, and merged stage are unchanged, it reuses the completed archive import
runs, reuses the latest merge run, and reuses the verified stage bundle instead
of recomputing the whole pipeline.

Use `archive workflow-status <workflow-dir>` to inspect the persisted state,
current step, artifact paths, and any recorded error from a large-history run.

`archive run-ios <workflow-dir>` is the durable execution step for that
workflow. It reuses the prepared stage bundle, writes inject progress back into
`workflow_state.json`, and records rendered-target verification after the
backup mutation completes.

`archive inject-ios` now performs two verification layers after a non-dry-run
inject:
- backup integrity verification on the modified backup
- rendered-target verification against the specific `sms.db` rowids written by
  that inject run

The rendered-target check compares the targeted message and attachment rows in
the modified iPhone backup against the staged export re-rendered through the
normal conversion path. If the stage bundle is fine but the modified backup no
longer matches the intended rendered rows, `archive inject-ios` exits non-zero.
