"""Orchestrate the full green2blue injection pipeline.

Everything is done on plain copies of the backup's two databases. The backup
itself changes in two steps: pictures are added as new files, and at the very end
the finished databases are swapped in. Whatever goes wrong before, during or after
that, the backup is put back as it was.
"""

from __future__ import annotations

import io
import logging
import shutil
import sqlite3
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path

from green2blue.accounting import Account, LeftOut
from green2blue.converter.message_converter import convert_messages, media_finder
from green2blue.converter.reactions import DEFAULT_REACTIONS, Reactions
from green2blue.exceptions import (
    BackupInUseError,
    DatabaseError,
    EncryptedBackupError,
    NotEnoughSpaceError,
    VerificationError,
)
from green2blue.ios import undo
from green2blue.ios.backup import BackupInfo, find_backup, validate_backup
from green2blue.ios.manifest import ManifestDB, compute_file_id
from green2blue.ios.sms_db import CloneStats, InjectionStats, OverwriteStats, SMSDatabase
from green2blue.ios.working_copy import WorkingCopy
from green2blue.models import CKStrategy, ConversionResult, InjectionMode
from green2blue.parser.ndjson_parser import parse_lines
from green2blue.parser.zip_reader import ExtractedExport, open_export_zip
from green2blue.verify import VerificationResult, verify_backup

logger = logging.getLogger(__name__)

_SPARE_BYTES = 200_000_000


@dataclass(frozen=True)
class PipelineProgressEvent:
    """Progress event emitted during a pipeline run."""

    phase: str
    message: str
    backup_path: Path | None = None
    undo_folder: Path | None = None
    messages_parsed: int | None = None
    messages_converted: int | None = None
    attachments_total: int | None = None
    attachments_processed: int | None = None
    attachments_copied: int | None = None
    bytes_total: int | None = None
    bytes_copied: int | None = None
    verification_passed: bool | None = None


PipelineProgressCallback = Callable[[PipelineProgressEvent], None]


@dataclass
class PipelineResult:
    """Full result of the injection pipeline."""

    account: Account = field(default_factory=Account)
    injection_stats: InjectionStats | None = None
    overwrite_stats: OverwriteStats | None = None
    clone_stats: CloneStats | None = None
    verification: VerificationResult | None = None
    undo_folder: Path | None = None
    backup_path: Path | None = None
    total_messages_parsed: int = 0
    total_attachments_expected: int = 0
    total_attachments_copied: int = 0
    conversion_warnings: list[str] = field(default_factory=list)
    skipped_count: int = 0

    @property
    def stats(self) -> InjectionStats | OverwriteStats | CloneStats | None:
        return self.injection_stats or self.overwrite_stats or self.clone_stats


def run_pipeline(
    export_path: Path | str,
    backup_path_or_udid: str | None = None,
    backup_root: Path | None = None,
    country: str = "US",
    skip_duplicates: bool = True,
    include_attachments: bool = True,
    dry_run: bool = False,
    password: str | None = None,
    ck_strategy: CKStrategy = CKStrategy.NONE,
    service: str = "SMS",
    injection_mode: InjectionMode = InjectionMode.INSERT,
    sacrifice_chats: list[int] | None = None,
    disable_icloud_sync: bool = False,
    leave_out_chats: frozenset[str] = frozenset(),
    export_passphrase: str | None = None,
    reactions: Reactions = DEFAULT_REACTIONS,
    progress_callback: PipelineProgressCallback | None = None,
) -> PipelineResult:
    """Put the messages of an export into an iPhone backup.

    Args:
        export_path: The export ZIP, plain or encrypted, or the folder it was unpacked to.
        backup_path_or_udid: Explicit backup path or UDID (auto-detect if None).
        backup_root: Override default backup directory.
        country: Default country for phone normalization.
        skip_duplicates: Skip duplicate messages.
        include_attachments: Copy pictures and other files.
        dry_run: Read and convert, but do not touch the backup.
        password: Backup encryption password (if encrypted).
        ck_strategy: CloudKit metadata strategy for iCloud Messages survival.
        service: Message service type ("SMS" or "iMessage").
        injection_mode: INSERT (default) or OVERWRITE existing sacrifice messages.
        sacrifice_chats: Chat ROWIDs to sacrifice (required for OVERWRITE mode).
        disable_icloud_sync: Flip CloudKitSyncingEnabled=False in madrid.plist.
        leave_out_chats: Chat identifiers of conversations that stay behind.
        export_passphrase: Opens an export that the Android app encrypted.
        reactions: ``"tapback"`` puts reactions on the messages they belong to, in
            INSERT mode; ``"text"`` keeps them as lines of text. See
            ``DEFAULT_REACTIONS`` for the choice between them.
        progress_callback: Told of each step. An exception from it stops the
            run, and the backup is put back as it was.
    """
    backup = find_backup(backup_path_or_udid, backup_root)
    validate_backup(backup.path)
    if not backup.is_finished:
        raise BackupInUseError("This backup is not finished yet.")
    undo.recover_interrupted()
    if backup.is_encrypted and not password:
        raise EncryptedBackupError(
            "Encrypted backup requires a password.",
            hint="Provide --password <your-backup-password>.",
        )
    result = PipelineResult(backup_path=backup.path)

    def tell(phase: str, message: str, **details: object) -> None:
        logger.info("%s", message)
        if progress_callback is not None:
            progress_callback(
                PipelineProgressEvent(phase, message, backup_path=backup.path, **details)
            )

    with (
        WorkingCopy(backup, password) as work,
        open_export_zip(export_path, export_passphrase) as export,
    ):
        tell("backup_found", "Opened the iPhone backup.")

        messages = list(
            parse_lines(
                export.lines(),
                lambda line, why: result.account.leave_out(
                    LeftOut.UNREADABLE, f"Line {line}: {why}"
                ),
            )
        )
        result.total_messages_parsed = len(messages)
        result.account.lines = len(messages) + result.account.left_out[LeftOut.UNREADABLE]
        tell("export_parsed", "Read the Android export.", messages_parsed=len(messages))

        conversion = convert_messages(
            messages,
            country,
            skip_duplicates,
            ck_strategy=ck_strategy,
            service=service,
            find_media=media_finder(export) if include_attachments else None,
            account=result.account,
            reactions=reactions if injection_mode == InjectionMode.INSERT else "text",
        )
        del messages
        if leave_out_chats:
            _leave_out(conversion, leave_out_chats, result.account)
        result.conversion_warnings = conversion.warnings
        result.skipped_count = conversion.skipped_count
        copied = [att for msg in conversion.messages for att in msg.attachments]
        bytes_total = sum(att.total_bytes for att in copied)
        result.total_attachments_expected = (
            len(copied) + result.account.files_missing if include_attachments else 0
        )
        tell(
            "converted",
            "Converted the messages.",
            messages_parsed=result.total_messages_parsed,
            messages_converted=len(conversion.messages),
            attachments_total=result.total_attachments_expected,
            bytes_total=bytes_total,
        )

        if dry_run:
            result.injection_stats = InjectionStats()
            result.injection_stats.messages_inserted = len(conversion.messages)
            result.account.count_messages(conversion)
            for att in copied:
                result.account.count_file(att.mime_type)
            return result

        _require_space(backup, work, bytes_total)
        point = undo.begin(
            backup.path,
            backup.device_name,
            work.files_to_replace(icloud_switch=disable_icloud_sync),
        )
        result.undo_folder = point.folder
        try:
            tell(
                "undo_ready",
                "Copied what will be changed, so that it can be undone.",
                undo_folder=point.folder,
            )
            _write_messages(
                work, conversion, result, skip_duplicates, sacrifice_chats, mode=injection_mode
            )
            _run_prepare_sync(work.sms_db, ck_strategy, result)
            tell(
                "messages_written",
                "Wrote the messages.",
                messages_parsed=result.total_messages_parsed,
                messages_converted=len(conversion.messages),
            )
            if include_attachments:
                _add_attachments(work, export, conversion, point, result, bytes_total, tell)

            work.register_sms_db()
            result.verification = verify_backup(backup.path, work.sms_db, work.manifest_db)
            if not result.verification.passed:
                _refuse_new_faults(backup, password, result.verification)
            tell(
                "verification_complete",
                "Checked the changed databases.",
                verification_passed=result.verification.passed,
            )
            work.write_back(point, turn_icloud_sync_off=disable_icloud_sync)
            tell("backup_written", "Wrote the backup.")

            _count_finished(backup, password, result)
            if injection_mode == InjectionMode.INSERT and not result.account.balanced:
                raise VerificationError(
                    f"{result.account.lines} messages were read, but only "
                    f"{result.account.messages + result.account.reactions} are in the backup."
                )
            point.finish(result.account.as_dict())
        except BaseException as e:
            logger.error("Stopped. Putting the backup back as it was.")
            point.undo()
            if isinstance(e, sqlite3.Error):
                raise DatabaseError(
                    f"green2blue does not know the messages of iOS {backup.product_version}.",
                    hint="Nothing was changed. Update the iPhone and make a new backup.",
                ) from e
            raise

        tell(
            "pipeline_complete",
            "Done.",
            verification_passed=result.verification.passed,
            attachments_total=result.total_attachments_expected,
            attachments_processed=result.total_attachments_expected,
            attachments_copied=result.total_attachments_copied,
        )
    return result


def _leave_out(conversion: ConversionResult, chats: frozenset[str], account: Account) -> None:
    kept = [msg for msg in conversion.messages if msg.chat_identifier not in chats]
    account.left_out[LeftOut.CHOSEN] += len(conversion.messages) - len(kept)
    conversion.messages = kept
    conversion.chats = [c for c in conversion.chats if c.chat_identifier not in chats]
    needed = {msg.handle_id for msg in kept} | {p for c in conversion.chats for p in c.participants}
    conversion.handles = [h for h in conversion.handles if h.id in needed]


def _refuse_new_faults(backup: BackupInfo, password: str | None, found: VerificationResult) -> None:
    """A fault that the backup already had is not ours. Any other stops the run."""
    with WorkingCopy(backup, password) as untouched:
        known = verify_backup(backup.path, untouched.sms_db, untouched.manifest_db).errors
    new = [error for error in found.errors if error not in known]
    if new:
        raise VerificationError(f"The changed messages do not pass the check: {new[0]}")
    found.warnings += [f"The backup had this fault before: {error}" for error in found.errors]
    found.errors.clear()
    found.passed = True


def _require_space(backup: BackupInfo, work: WorkingCopy, media: int) -> None:
    databases = work.sms_db.stat().st_size + work.manifest_db.stat().st_size
    needed = media + 3 * databases + _SPARE_BYTES
    free = shutil.disk_usage(backup.path).free
    if free < needed:
        raise NotEnoughSpaceError(
            f"There is not enough space: {_size(needed)} are needed, {_size(free)} are free."
        )


def _size(count: int) -> str:
    return f"{count / 1e9:.1f} GB" if count >= 1e9 else f"{max(1, count // 1_000_000)} MB"


def _write_messages(
    work: WorkingCopy,
    conversion: ConversionResult,
    result: PipelineResult,
    skip_duplicates: bool,
    sacrifice_chats: list[int] | None,
    *,
    mode: InjectionMode,
) -> None:
    with SMSDatabase(work.sms_db) as db:
        if mode == InjectionMode.OVERWRITE:
            result.overwrite_stats = db.overwrite(conversion, sacrifice_chats or [])
        elif mode == InjectionMode.CLONE:
            result.clone_stats = db.clone(conversion)
        else:
            result.injection_stats = db.inject(conversion, skip_duplicates)
            skipped = result.injection_stats.messages_skipped
            if skipped:
                result.account.left_out[LeftOut.ALREADY_THERE] += skipped


def _run_prepare_sync(sms_db: Path, strategy: CKStrategy, result: PipelineResult) -> None:
    if strategy != CKStrategy.ICLOUD_RESET or result.stats is None:
        return
    from green2blue.ios.prepare_sync import prepare_sync

    prepare_sync(
        sms_db,
        message_rowids=result.stats.message_rowids,
        attachment_rowids=result.stats.attachment_rowids,
    )


def _add_attachments(
    work: WorkingCopy,
    export: ExtractedExport,
    conversion: ConversionResult,
    point: undo.UndoPoint,
    result: PipelineResult,
    bytes_total: int,
    tell: Callable[..., None],
) -> None:
    """Stream each picture from the export into the backup."""
    sizes: dict[str, int] = {}
    written = _guids_in(work.sms_db)
    copied_bytes = 0
    with ManifestDB(work.manifest_db) as manifest:
        domain = manifest.detect_attachment_domain()
        for msg in conversion.messages:
            for att in msg.attachments:
                # A message that was already on the iPhone brings no second picture.
                if att.guid not in written:
                    continue
                with (
                    export.open_media(att.source_data_path)
                    if att.inline_content is None
                    else io.BytesIO(att.inline_content)
                ) as content:
                    sizes[att.guid] = work.add_file(
                        domain, att.filename.removeprefix("~/"), content, manifest, point
                    )
                    if getattr(content, "damaged", False):
                        result.account.files_damaged += 1
                copied_bytes += sizes[att.guid]
                result.total_attachments_copied += 1
                tell(
                    "attachment_processed",
                    f"Picture {result.total_attachments_copied}"
                    f" of {result.total_attachments_expected}.",
                    attachments_total=result.total_attachments_expected,
                    attachments_processed=result.total_attachments_copied,
                    attachments_copied=result.total_attachments_copied,
                    bytes_total=bytes_total,
                    bytes_copied=copied_bytes,
                )
    if sizes:
        with SMSDatabase(work.sms_db) as db:
            db.update_attachment_sizes(sizes)


def _guids_in(sms_db: Path) -> set[str]:
    with closing(sqlite3.connect(sms_db)) as conn:
        return {row[0] for row in conn.execute("SELECT guid FROM attachment")}


def _count_finished(backup: BackupInfo, password: str | None, result: PipelineResult) -> None:
    """Open the finished backup once more and count what this run put into it."""
    stats, account = result.stats, result.account
    if stats is None:
        return
    with (
        WorkingCopy(backup, password) as finished,
        closing(sqlite3.connect(finished.sms_db)) as conn,
        ManifestDB(finished.manifest_db) as manifest,
    ):
        conn.execute("CREATE TEMP TABLE ours (kind TEXT, id INTEGER, PRIMARY KEY (kind, id))")
        conn.executemany("INSERT INTO ours VALUES ('m', ?)", ((i,) for i in stats.message_rowids))
        conn.executemany(
            "INSERT INTO ours VALUES ('a', ?)", ((i,) for i in stats.attachment_rowids)
        )
        arrived = (
            "SELECT COUNT(DISTINCT m.ROWID) FROM ours JOIN message m ON m.ROWID = ours.id"
            " JOIN chat_message_join j ON j.message_id = m.ROWID WHERE kind = 'm' AND "
        )
        account.messages = conn.execute(arrived + "m.associated_message_type = 0").fetchone()[0]
        account.reactions = conn.execute(
            arrived + "m.associated_message_type != 0 AND EXISTS (SELECT 1 FROM message t"
            " WHERE t.guid = "
            "substr(m.associated_message_guid, instr(m.associated_message_guid, '/') + 1))"
        ).fetchone()[0]
        account.chats, account.groups = conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(style = 43), 0) FROM chat WHERE ROWID IN"
            " (SELECT chat_id FROM chat_message_join JOIN ours ON kind = 'm' AND id = message_id)"
        ).fetchone()
        for path, mime_type, size in conn.execute(
            "SELECT filename, mime_type, total_bytes FROM ours"
            " JOIN attachment a ON a.ROWID = ours.id WHERE kind = 'a'"
        ):
            if path and size and _file_is_there(backup, manifest, path.removeprefix("~/"), size):
                account.count_file(mime_type)


def _file_is_there(backup: BackupInfo, manifest: ManifestDB, relative: str, size: int) -> bool:
    on_disk = size - size % 16 + 16 if backup.is_encrypted else size
    for domain in ("MediaDomain", "HomeDomain"):
        file_id = compute_file_id(domain, relative)
        path = backup.path / file_id[:2] / file_id
        if path.exists() and path.stat().st_size == on_disk:
            return manifest.get_entry(file_id) is not None
    return False
