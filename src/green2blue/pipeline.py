"""Orchestrate the full green2blue injection pipeline.

Flow:
1. Find and validate iPhone backup
2. Parse Android export ZIP
3. Convert messages to iOS format
4. Create safety copy
5. Inject messages into sms.db
6. Copy attachments into backup
7. Update Manifest.db
8. Verify integrity
"""

from __future__ import annotations

import hashlib
import logging
import os
import tempfile
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

from green2blue.converter.message_converter import convert_messages
from green2blue.exceptions import (
    EncryptedBackupError,
)
from green2blue.ios.attachment import copy_attachment_to_backup
from green2blue.ios.backup import (
    BackupInfo,
    create_safety_copy,
    find_backup,
    get_sms_db_path,
    validate_backup,
)
from green2blue.ios.manifest import ManifestDB, compute_file_id
from green2blue.ios.sms_db import CloneStats, InjectionStats, OverwriteStats, SMSDatabase
from green2blue.models import CKStrategy, InjectionMode, iOSAttachment, iOSMessage
from green2blue.parser.ndjson_parser import parse_ndjson
from green2blue.parser.zip_reader import ExtractedExport, open_export_zip
from green2blue.verify import VerificationResult, verify_backup

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class PipelineProgressEvent:
    """Progress event emitted during a pipeline run."""

    phase: str
    message: str
    backup_path: Path | None = None
    safety_copy_path: Path | None = None
    messages_parsed: int | None = None
    messages_converted: int | None = None
    attachments_total: int | None = None
    attachments_processed: int | None = None
    attachments_copied: int | None = None
    verification_passed: bool | None = None


PipelineProgressCallback = Callable[[PipelineProgressEvent], None]


@dataclass
class PipelineResult:
    """Full result of the injection pipeline."""

    injection_stats: InjectionStats | None = None
    overwrite_stats: OverwriteStats | None = None
    clone_stats: CloneStats | None = None
    verification: VerificationResult | None = None
    safety_copy_path: Path | None = None
    backup_path: Path | None = None
    total_messages_parsed: int = 0
    total_attachments_expected: int = 0
    total_attachments_copied: int = 0
    conversion_warnings: list[str] = field(default_factory=list)
    skipped_count: int = 0
    duplicate_count: int = 0
    invalid_address_count: int = 0
    unsupported_count: int = 0
    alphanumeric_sender_count: int = 0


def _emit_progress(
    callback: PipelineProgressCallback | None,
    *,
    phase: str,
    message: str,
    backup_path: Path | None = None,
    safety_copy_path: Path | None = None,
    messages_parsed: int | None = None,
    messages_converted: int | None = None,
    attachments_total: int | None = None,
    attachments_processed: int | None = None,
    attachments_copied: int | None = None,
    verification_passed: bool | None = None,
) -> None:
    if callback is None:
        return

    callback(
        PipelineProgressEvent(
            phase=phase,
            message=message,
            backup_path=backup_path,
            safety_copy_path=safety_copy_path,
            messages_parsed=messages_parsed,
            messages_converted=messages_converted,
            attachments_total=attachments_total,
            attachments_processed=attachments_processed,
            attachments_copied=attachments_copied,
            verification_passed=verification_passed,
        ),
    )


def _run_prepare_sync_for_result(
    db_path: Path,
    *,
    ck_strategy: CKStrategy,
    injection_mode: InjectionMode,
    result: PipelineResult,
) -> None:
    """Run prepare-sync with the right selectors for the active injection mode."""
    if ck_strategy != CKStrategy.ICLOUD_RESET:
        return

    from green2blue.ios.prepare_sync import prepare_sync

    kwargs = {}
    if injection_mode == InjectionMode.INSERT and result.injection_stats is not None:
        kwargs = {
            "message_rowids": result.injection_stats.message_rowids,
            "attachment_rowids": result.injection_stats.attachment_rowids,
        }
    elif injection_mode == InjectionMode.OVERWRITE and result.overwrite_stats is not None:
        kwargs = {
            "message_rowids": result.overwrite_stats.message_rowids,
            "attachment_rowids": result.overwrite_stats.attachment_rowids,
        }
    elif injection_mode == InjectionMode.CLONE and result.clone_stats is not None:
        kwargs = {
            "message_rowids": result.clone_stats.message_rowids,
            "attachment_rowids": result.clone_stats.attachment_rowids,
        }

    logger.info("Running prepare-sync for icloud-reset strategy...")
    prepare_sync(db_path, **kwargs)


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
    progress_callback: PipelineProgressCallback | None = None,
) -> PipelineResult:
    """Run the full injection pipeline.

    Args:
        export_path: Path to the Android export ZIP file.
        backup_path_or_udid: Explicit backup path or UDID (auto-detect if None).
        backup_root: Override default backup directory.
        country: Default country for phone normalization.
        skip_duplicates: Skip duplicate messages.
        include_attachments: Copy MMS attachment files.
        dry_run: Parse and convert but don't modify the backup.
        password: Backup encryption password (if encrypted).
        ck_strategy: CloudKit metadata strategy for iCloud Messages survival.
        service: Message service type ("SMS" or "iMessage").
        injection_mode: INSERT (default) or OVERWRITE existing sacrifice messages.
        sacrifice_chats: Chat ROWIDs to sacrifice (required for OVERWRITE mode).
        disable_icloud_sync: Flip CloudKitSyncingEnabled=False in madrid.plist.

    Returns:
        PipelineResult with statistics and verification results.
    """
    export_path = Path(export_path)
    result = PipelineResult()

    # Step 1: Find and validate backup
    logger.info("Finding iPhone backup...")
    backup_info = find_backup(backup_path_or_udid, backup_root)
    result.backup_path = backup_info.path
    logger.info(
        "Found backup: %s (%s, iOS %s, %s)",
        backup_info.device_name,
        backup_info.udid,
        backup_info.product_version,
        "encrypted" if backup_info.is_encrypted else "unencrypted",
    )
    _emit_progress(
        progress_callback,
        phase="backup_found",
        message="Resolved target iPhone backup.",
        backup_path=backup_info.path,
    )

    validate_backup(backup_info.path)

    # Step 2: Handle encryption
    if backup_info.is_encrypted:
        if not password:
            raise EncryptedBackupError(
                "Encrypted backup requires a password.",
                hint="Provide --password <your-backup-password>.",
            )
        return _run_encrypted_pipeline(
            export_path,
            backup_info,
            password,
            skip_duplicates=skip_duplicates,
            include_attachments=include_attachments,
            dry_run=dry_run,
            country=country,
            ck_strategy=ck_strategy,
            service=service,
            injection_mode=injection_mode,
            sacrifice_chats=sacrifice_chats,
            disable_icloud_sync=disable_icloud_sync,
            progress_callback=progress_callback,
        )

    # Step 3: Parse export ZIP
    logger.info("Parsing Android export: %s", export_path)
    with open_export_zip(export_path) as export:
        android_messages = list(parse_ndjson(export.ndjson_path))
        result.total_messages_parsed = len(android_messages)
        logger.info("Parsed %d messages from export", len(android_messages))
        _emit_progress(
            progress_callback,
            phase="export_parsed",
            message="Parsed Android export.",
            backup_path=backup_info.path,
            messages_parsed=result.total_messages_parsed,
        )

        # Step 4: Convert to iOS format
        logger.info("Converting messages...")
        conversion = convert_messages(
            android_messages,
            country,
            skip_duplicates,
            ck_strategy=ck_strategy,
            service=service,
        )
        result.conversion_warnings = conversion.warnings
        result.skipped_count = conversion.skipped_count
        result.duplicate_count = conversion.duplicate_count
        result.invalid_address_count = conversion.invalid_address_count
        result.unsupported_count = conversion.unsupported_count
        result.alphanumeric_sender_count = conversion.alphanumeric_sender_count
        logger.info(
            "Converted: %d messages, %d handles, %d chats "
            "(%d skipped: %d duplicates, %d invalid addresses, %d unsupported; "
            "%d alphanumeric sender messages)",
            len(conversion.messages),
            len(conversion.handles),
            len(conversion.chats),
            conversion.skipped_count,
            conversion.duplicate_count,
            conversion.invalid_address_count,
            conversion.unsupported_count,
            conversion.alphanumeric_sender_count,
        )
        result.total_attachments_expected = (
            sum(len(msg.attachments) for msg in conversion.messages)
            if include_attachments and export.has_attachments()
            else 0
        )
        _emit_progress(
            progress_callback,
            phase="converted",
            message="Converted Android messages into iOS rows.",
            backup_path=backup_info.path,
            messages_parsed=result.total_messages_parsed,
            messages_converted=len(conversion.messages),
            attachments_total=result.total_attachments_expected,
        )

        if dry_run:
            logger.info("Dry run — skipping backup modifications")
            result.injection_stats = InjectionStats()
            result.injection_stats.messages_inserted = len(conversion.messages)
            return result

        # Step 5: Create safety copy
        logger.info("Creating safety copy...")
        result.safety_copy_path = create_safety_copy(backup_info.path)
        logger.info("Safety copy at: %s", result.safety_copy_path)
        _emit_progress(
            progress_callback,
            phase="safety_copy_created",
            message="Created rollback safety copy.",
            backup_path=backup_info.path,
            safety_copy_path=result.safety_copy_path,
        )

        # Step 6: Inject into sms.db
        sms_db_file = get_sms_db_path(backup_info.path)

        try:
            if injection_mode == InjectionMode.OVERWRITE:
                logger.info("Overwriting sacrifice messages in sms.db...")
                with SMSDatabase(sms_db_file) as db:
                    result.overwrite_stats = db.overwrite(
                        conversion,
                        sacrifice_chats or [],
                    )
                logger.info("Overwrite complete: %s", result.overwrite_stats)
                _emit_progress(
                    progress_callback,
                    phase="messages_written",
                    message="Overwrote sacrifice rows in sms.db.",
                    backup_path=backup_info.path,
                    messages_parsed=result.total_messages_parsed,
                    messages_converted=len(conversion.messages),
                )
            elif injection_mode == InjectionMode.CLONE:
                logger.info("Cloning messages into sms.db (Hack Patrol)...")
                with SMSDatabase(sms_db_file) as db:
                    result.clone_stats = db.clone(conversion)
                logger.info("Clone complete: %s", result.clone_stats)
                _emit_progress(
                    progress_callback,
                    phase="messages_written",
                    message="Cloned converted rows into sms.db.",
                    backup_path=backup_info.path,
                    messages_parsed=result.total_messages_parsed,
                    messages_converted=len(conversion.messages),
                )
            else:
                logger.info("Injecting messages into sms.db...")
                with SMSDatabase(sms_db_file) as db:
                    result.injection_stats = db.inject(conversion, skip_duplicates)
                logger.info("Injection complete: %s", result.injection_stats)
                _emit_progress(
                    progress_callback,
                    phase="messages_written",
                    message="Inserted converted rows into sms.db.",
                    backup_path=backup_info.path,
                    messages_parsed=result.total_messages_parsed,
                    messages_converted=len(conversion.messages),
                )

            _run_prepare_sync_for_result(
                sms_db_file,
                ck_strategy=ck_strategy,
                injection_mode=injection_mode,
                result=result,
            )

            # Step 7: Copy attachments + Step 8: Update Manifest.db
            logger.info("Updating Manifest.db and copying attachments...")
            manifest_path = backup_info.path / "Manifest.db"
            attachment_sizes: dict[str, int] = {}  # guid → file_size

            with ManifestDB(manifest_path) as manifest:
                if include_attachments and export.has_attachments():
                    domain = manifest.detect_attachment_domain()
                    attachments_processed = 0
                    _emit_progress(
                        progress_callback,
                        phase="attachments_started",
                        message="Copying attachment files into the backup.",
                        backup_path=backup_info.path,
                        attachments_total=result.total_attachments_expected,
                        attachments_processed=0,
                        attachments_copied=0,
                    )
                    for msg in conversion.messages:
                        for att in msg.attachments:
                            file_size = _copy_message_attachment(
                                att, msg, export, backup_info.path, manifest, domain
                            )
                            attachments_processed += 1
                            if file_size > 0:
                                attachment_sizes[att.guid] = file_size
                                result.total_attachments_copied += 1
                            _emit_progress(
                                progress_callback,
                                phase="attachment_processed",
                                message=(
                                    f"Processed attachment {attachments_processed}"
                                    f"/{result.total_attachments_expected}."
                                ),
                                backup_path=backup_info.path,
                                attachments_total=result.total_attachments_expected,
                                attachments_processed=attachments_processed,
                                attachments_copied=result.total_attachments_copied,
                            )

            # Update attachment sizes in sms.db (must happen before digest)
            if attachment_sizes:
                with SMSDatabase(sms_db_file) as db:
                    db.update_attachment_sizes(attachment_sizes)

            # Update Manifest.db with final sms.db size and digest
            # (after all sms.db modifications are complete)
            with ManifestDB(manifest_path) as manifest:
                sms_db_size = sms_db_file.stat().st_size
                sms_db_digest = hashlib.sha1(sms_db_file.read_bytes()).digest()
                manifest.update_sms_db_entry(sms_db_size, new_digest=sms_db_digest)
            _emit_progress(
                progress_callback,
                phase="manifest_updated",
                message="Updated Manifest.db metadata for sms.db and attachments.",
                backup_path=backup_info.path,
                attachments_total=result.total_attachments_expected,
                attachments_processed=result.total_attachments_expected,
                attachments_copied=result.total_attachments_copied,
            )

            # Disable iCloud Messages sync if requested
            if disable_icloud_sync:
                _disable_icloud_sync(backup_info.path, manifest_path)

            # Step 9: Verify
            logger.info("Verifying backup integrity...")
            result.verification = verify_backup(
                backup_info.path,
                sms_db_file,
                manifest_path,
            )

            if result.verification.passed:
                logger.info(
                    "Verification PASSED (%d/%d checks)",
                    result.verification.checks_passed,
                    result.verification.checks_run,
                )
            else:
                logger.warning("Verification FAILED: %s", result.verification.errors)
            _emit_progress(
                progress_callback,
                phase="verification_complete",
                message="Backup verification completed.",
                backup_path=backup_info.path,
                verification_passed=result.verification.passed,
                attachments_total=result.total_attachments_expected,
                attachments_processed=result.total_attachments_expected,
                attachments_copied=result.total_attachments_copied,
            )
            _emit_progress(
                progress_callback,
                phase="pipeline_complete",
                message="Completed backup injection pipeline.",
                backup_path=backup_info.path,
                verification_passed=result.verification.passed,
                attachments_total=result.total_attachments_expected,
                attachments_processed=result.total_attachments_expected,
                attachments_copied=result.total_attachments_copied,
            )

        except Exception:
            logger.error(
                "Pipeline failed after modifying backup. Restore from safety copy: %s",
                result.safety_copy_path,
            )
            raise

    return result


def _copy_message_attachment(
    att: iOSAttachment,
    msg: iOSMessage,
    export: ExtractedExport,
    backup_path: Path,
    manifest: ManifestDB,
    domain: str,
    encrypted_backup: object | None = None,
    protection_class: int = 3,
) -> int:
    """Copy a single attachment from the export to the backup.

    Returns:
        File size in bytes, or 0 if not found.
    """
    if not export.data_dir:
        return 0

    # Try to find the source file in the export
    source = None
    if att.source_data_path and export.data_dir:
        # Real SMS IE stores full Android paths like
        # /data/user/0/com.android.providers.telephony/app_parts/PART_123.jpg
        # The ZIP stores these as data/PART_123.jpg (basename under data/)
        basename = Path(att.source_data_path).name
        candidate = export.data_dir / basename
        if candidate.exists():
            source = candidate

        # Also try as a relative path from temp_dir (legacy test format)
        if source is None:
            candidate = export.temp_dir / att.source_data_path
            if candidate.exists():
                source = candidate

    # Fallback: search by transfer_name (display filename from cl/fn/name)
    if source is None:
        source = _find_attachment_source(att.transfer_name, export.data_dir)

    if source is None:
        logger.debug("Attachment source not found for: %s", att.transfer_name)
        return 0

    ios_relative = att.filename.removeprefix("~/")
    file_size = copy_attachment_to_backup(
        source,
        ios_relative,
        backup_path,
        manifest,
        domain,
        encrypted_backup=encrypted_backup,
        protection_class=protection_class,
    )
    return file_size


def _find_attachment_source(filename: str, data_dir: Path) -> Path | None:
    """Find an attachment file in the export data directory."""
    for path in data_dir.rglob("*"):
        if path.is_file() and path.name == filename:
            return path
    return None


def _disable_icloud_sync(
    backup_path: Path,
    manifest_path: Path,
    encrypted_backup: object | None = None,
    protection_class: int = 3,
) -> None:
    """Flip CloudKitSyncingEnabled=False in com.apple.madrid.plist.

    Args:
        backup_path: Path to the backup directory.
        manifest_path: Path to Manifest.db (may be decrypted temp).
        encrypted_backup: EncryptedBackup instance (if encrypted).
        protection_class: Protection class for re-encryption.
    """
    import plistlib

    domain = "HomeDomain"
    relative_path = "Library/Preferences/com.apple.madrid.plist"
    file_id = compute_file_id(domain, relative_path)

    # Locate the file on disk
    file_on_disk = backup_path / file_id[:2] / file_id
    if not file_on_disk.exists():
        logger.warning(
            "com.apple.madrid.plist not found in backup (fileID=%s) — iCloud sync disable skipped",
            file_id,
        )
        return

    # Read and optionally decrypt
    raw_data = file_on_disk.read_bytes()
    if encrypted_backup is not None:
        # Get encryption info from manifest
        with ManifestDB(manifest_path) as manifest:
            enc_key, prot_class = manifest.get_file_encryption_info(file_id)
        raw_data = encrypted_backup.decrypt_db_file(raw_data, enc_key, prot_class)

    # Parse plist, flip flag, re-serialize
    try:
        plist_data = plistlib.loads(raw_data)
    except Exception:
        logger.warning("Failed to parse com.apple.madrid.plist — iCloud sync disable skipped")
        return

    plist_data["CloudKitSyncingEnabled"] = False
    plain_data = plistlib.dumps(plist_data, fmt=plistlib.FMT_BINARY)

    # Re-encrypt if needed and write back
    write_data = plain_data
    if encrypted_backup is not None:
        write_data = encrypted_backup.encrypt_db_file(plain_data, enc_key, prot_class)
    new_digest = hashlib.sha1(write_data).digest()
    new_size = len(plain_data)

    file_on_disk.write_bytes(write_data)

    with ManifestDB(manifest_path) as manifest:
        cursor = manifest.conn.cursor()
        row = cursor.execute(
            "SELECT file FROM Files WHERE fileID = ?",
            (file_id,),
        ).fetchone()
        if row and row["file"]:
            from green2blue.ios.plist_utils import patch_mbfile_blob

            updated_blob = patch_mbfile_blob(row["file"], new_size, new_digest=new_digest)
            cursor.execute(
                "UPDATE Files SET file = ? WHERE fileID = ?",
                (updated_blob, file_id),
            )
            manifest.conn.commit()

    logger.info("iCloud Messages sync disabled (CloudKitSyncingEnabled=False)")


def _run_encrypted_pipeline(
    export_path: Path,
    backup_info: BackupInfo,
    password: str,
    *,
    skip_duplicates: bool = True,
    include_attachments: bool = True,
    dry_run: bool = False,
    country: str = "US",
    ck_strategy: CKStrategy = CKStrategy.NONE,
    service: str = "SMS",
    injection_mode: InjectionMode = InjectionMode.INSERT,
    sacrifice_chats: list[int] | None = None,
    disable_icloud_sync: bool = False,
    progress_callback: PipelineProgressCallback | None = None,
) -> PipelineResult:
    """Run the injection pipeline for an encrypted backup.

    Decrypts Manifest.db and sms.db to temp files, runs the same inject/
    attachment/manifest logic against those temps, then re-encrypts and
    writes back.
    """
    from green2blue.ios.crypto import EncryptedBackup

    result = PipelineResult()
    result.backup_path = backup_info.path

    # Step 1: Unlock encrypted backup
    logger.info("Unlocking encrypted backup...")
    encrypted_backup = EncryptedBackup(backup_info.path, password)
    encrypted_backup.unlock()
    _emit_progress(
        progress_callback,
        phase="backup_found",
        message="Resolved and unlocked encrypted iPhone backup.",
        backup_path=backup_info.path,
    )

    # Step 2: Decrypt Manifest.db to temp file
    logger.info("Decrypting Manifest.db...")
    temp_manifest_path = encrypted_backup.decrypt_manifest_db()

    # Step 3: Read sms.db encryption info from Manifest.db
    sms_file_id = compute_file_id("HomeDomain", "Library/SMS/sms.db")
    with ManifestDB(temp_manifest_path) as manifest:
        sms_enc_key, sms_prot_class = manifest.get_file_encryption_info(sms_file_id)

    # Step 4: Decrypt sms.db to temp file
    logger.info("Decrypting sms.db...")
    sms_db_on_disk = get_sms_db_path(backup_info.path)
    temp_sms_fd, temp_sms_str = tempfile.mkstemp(suffix=".db")
    os.close(temp_sms_fd)
    temp_sms_path = Path(temp_sms_str)
    encrypted_backup.decrypt_db_file_to_path(
        sms_db_on_disk,
        sms_enc_key,
        sms_prot_class,
        temp_sms_path,
    )

    try:
        # Step 5: Parse export ZIP
        logger.info("Parsing Android export: %s", export_path)
        with open_export_zip(export_path) as export:
            android_messages = list(parse_ndjson(export.ndjson_path))
            result.total_messages_parsed = len(android_messages)
            logger.info("Parsed %d messages from export", len(android_messages))
            _emit_progress(
                progress_callback,
                phase="export_parsed",
                message="Parsed Android export.",
                backup_path=backup_info.path,
                messages_parsed=result.total_messages_parsed,
            )

            # Step 6: Convert to iOS format
            logger.info("Converting messages...")
            conversion = convert_messages(
                android_messages,
                country,
                skip_duplicates,
                ck_strategy=ck_strategy,
                service=service,
            )
            result.conversion_warnings = conversion.warnings
            result.skipped_count = conversion.skipped_count
            result.duplicate_count = conversion.duplicate_count
            result.invalid_address_count = conversion.invalid_address_count
            result.unsupported_count = conversion.unsupported_count
            result.alphanumeric_sender_count = conversion.alphanumeric_sender_count
            logger.info(
                "Converted: %d messages, %d handles, %d chats "
                "(%d skipped: %d duplicates, %d invalid addresses, %d unsupported; "
                "%d alphanumeric sender messages)",
                len(conversion.messages),
                len(conversion.handles),
                len(conversion.chats),
                conversion.skipped_count,
                conversion.duplicate_count,
                conversion.invalid_address_count,
                conversion.unsupported_count,
                conversion.alphanumeric_sender_count,
            )
            result.total_attachments_expected = (
                sum(len(msg.attachments) for msg in conversion.messages)
                if include_attachments and export.has_attachments()
                else 0
            )
            _emit_progress(
                progress_callback,
                phase="converted",
                message="Converted Android messages into iOS rows.",
                backup_path=backup_info.path,
                messages_parsed=result.total_messages_parsed,
                messages_converted=len(conversion.messages),
                attachments_total=result.total_attachments_expected,
            )

            if dry_run:
                logger.info("Dry run — skipping backup modifications")
                result.injection_stats = InjectionStats()
                result.injection_stats.messages_inserted = len(conversion.messages)
                return result

            # Step 7: Create safety copy (of the full backup)
            logger.info("Creating safety copy...")
            result.safety_copy_path = create_safety_copy(backup_info.path)
            logger.info("Safety copy at: %s", result.safety_copy_path)
            _emit_progress(
                progress_callback,
                phase="safety_copy_created",
                message="Created rollback safety copy.",
                backup_path=backup_info.path,
                safety_copy_path=result.safety_copy_path,
            )

            # Step 8: Inject/overwrite/clone into the temp decrypted sms.db
            if injection_mode == InjectionMode.OVERWRITE:
                logger.info("Overwriting sacrifice messages in decrypted sms.db...")
                with SMSDatabase(temp_sms_path) as db:
                    result.overwrite_stats = db.overwrite(
                        conversion,
                        sacrifice_chats or [],
                    )
                logger.info("Overwrite complete: %s", result.overwrite_stats)
                _emit_progress(
                    progress_callback,
                    phase="messages_written",
                    message="Overwrote sacrifice rows in decrypted sms.db.",
                    backup_path=backup_info.path,
                    messages_parsed=result.total_messages_parsed,
                    messages_converted=len(conversion.messages),
                )
            elif injection_mode == InjectionMode.CLONE:
                logger.info("Cloning messages into decrypted sms.db (Hack Patrol)...")
                with SMSDatabase(temp_sms_path) as db:
                    result.clone_stats = db.clone(conversion)
                logger.info("Clone complete: %s", result.clone_stats)
                _emit_progress(
                    progress_callback,
                    phase="messages_written",
                    message="Cloned converted rows into decrypted sms.db.",
                    backup_path=backup_info.path,
                    messages_parsed=result.total_messages_parsed,
                    messages_converted=len(conversion.messages),
                )
            else:
                logger.info("Injecting messages into decrypted sms.db...")
                with SMSDatabase(temp_sms_path) as db:
                    result.injection_stats = db.inject(conversion, skip_duplicates)
                logger.info("Injection complete: %s", result.injection_stats)
                _emit_progress(
                    progress_callback,
                    phase="messages_written",
                    message="Inserted converted rows into decrypted sms.db.",
                    backup_path=backup_info.path,
                    messages_parsed=result.total_messages_parsed,
                    messages_converted=len(conversion.messages),
                )

            _run_prepare_sync_for_result(
                temp_sms_path,
                ck_strategy=ck_strategy,
                injection_mode=injection_mode,
                result=result,
            )

            # Step 9: Copy + encrypt attachments, update temp Manifest.db
            logger.info("Updating Manifest.db and copying attachments...")
            attachment_sizes: dict[str, int] = {}

            with ManifestDB(temp_manifest_path) as manifest:
                if include_attachments and export.has_attachments():
                    domain = manifest.detect_attachment_domain()
                    attachments_processed = 0
                    _emit_progress(
                        progress_callback,
                        phase="attachments_started",
                        message="Copying attachment files into the encrypted backup.",
                        backup_path=backup_info.path,
                        attachments_total=result.total_attachments_expected,
                        attachments_processed=0,
                        attachments_copied=0,
                    )
                    for msg in conversion.messages:
                        for att in msg.attachments:
                            file_size = _copy_message_attachment(
                                att,
                                msg,
                                export,
                                backup_info.path,
                                manifest,
                                domain,
                                encrypted_backup=encrypted_backup,
                                protection_class=sms_prot_class,
                            )
                            attachments_processed += 1
                            if file_size > 0:
                                attachment_sizes[att.guid] = file_size
                                result.total_attachments_copied += 1
                            _emit_progress(
                                progress_callback,
                                phase="attachment_processed",
                                message=(
                                    f"Processed attachment {attachments_processed}"
                                    f"/{result.total_attachments_expected}."
                                ),
                                backup_path=backup_info.path,
                                attachments_total=result.total_attachments_expected,
                                attachments_processed=attachments_processed,
                                attachments_copied=result.total_attachments_copied,
                            )

            # Step 10: Update attachment sizes in temp sms.db
            # (must happen before digest computation)
            if attachment_sizes:
                with SMSDatabase(temp_sms_path) as db:
                    db.update_attachment_sizes(attachment_sizes)

            # Update Manifest.db with the plaintext sms.db size for decrypted verification.
            # (after all sms.db modifications are complete)
            with ManifestDB(temp_manifest_path) as manifest:
                sms_db_size = temp_sms_path.stat().st_size
                sms_db_digest = hashlib.sha1(temp_sms_path.read_bytes()).digest()
                manifest.update_sms_db_entry(sms_db_size, new_digest=sms_db_digest)
            _emit_progress(
                progress_callback,
                phase="manifest_updated",
                message="Updated decrypted Manifest.db metadata for sms.db and attachments.",
                backup_path=backup_info.path,
                attachments_total=result.total_attachments_expected,
                attachments_processed=result.total_attachments_expected,
                attachments_copied=result.total_attachments_copied,
            )

            # Disable iCloud Messages sync if requested
            if disable_icloud_sync:
                _disable_icloud_sync(
                    backup_info.path,
                    temp_manifest_path,
                    encrypted_backup=encrypted_backup,
                    protection_class=sms_prot_class,
                )

            # Step 11: Verify on decrypted data (meaningful integrity checks)
            logger.info("Verifying backup integrity (on decrypted data)...")
            result.verification = verify_backup(
                backup_info.path,
                temp_sms_path,
                temp_manifest_path,
            )

            if result.verification.passed:
                logger.info(
                    "Verification PASSED (%d/%d checks)",
                    result.verification.checks_passed,
                    result.verification.checks_run,
                )
            else:
                logger.warning("Verification FAILED: %s", result.verification.errors)
            _emit_progress(
                progress_callback,
                phase="verification_complete",
                message="Backup verification completed on decrypted backup data.",
                backup_path=backup_info.path,
                verification_passed=result.verification.passed,
                attachments_total=result.total_attachments_expected,
                attachments_processed=result.total_attachments_expected,
                attachments_copied=result.total_attachments_copied,
            )

            # Step 12: Re-encrypt sms.db and write to backup
            logger.info("Re-encrypting sms.db...")
            sms_db_size, sms_db_digest = encrypted_backup.encrypt_db_file_from_path(
                temp_sms_path,
                sms_enc_key,
                sms_prot_class,
                sms_db_on_disk,
            )
            _emit_progress(
                progress_callback,
                phase="reencrypted_sms_db",
                message="Re-encrypted sms.db back into the backup.",
                backup_path=backup_info.path,
            )

            # Step 13: Before writing Manifest.db back, swap the sms.db digest to the
            # ciphertext hash iOS expects for encrypted backups.
            with ManifestDB(temp_manifest_path) as manifest:
                manifest.update_sms_db_entry(sms_db_size, new_digest=sms_db_digest)

            # Step 14: Re-encrypt Manifest.db and write to backup
            logger.info("Re-encrypting Manifest.db...")
            encrypted_backup.re_encrypt_manifest_db(temp_manifest_path)
            _emit_progress(
                progress_callback,
                phase="pipeline_complete",
                message="Completed encrypted backup injection pipeline.",
                backup_path=backup_info.path,
                verification_passed=result.verification.passed if result.verification else None,
                attachments_total=result.total_attachments_expected,
                attachments_processed=result.total_attachments_expected,
                attachments_copied=result.total_attachments_copied,
            )

    finally:
        # Clean up temp files
        temp_sms_path.unlink(missing_ok=True)
        temp_manifest_path.unlink(missing_ok=True)

    return result
