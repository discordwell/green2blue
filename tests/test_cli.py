"""Tests for CLI interactive confirmation and --yes flag."""

from __future__ import annotations

import argparse
import json
import logging
import plistlib
import sqlite3
import zipfile
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from green2blue.cli import (
    _capture_mobiledevice_logs,
    _cmd_device_doctor,
    _cmd_device_restore,
    _cmd_diagnose,
    _confirm_backup,
    _device_run_session,
    _format_progress_heartbeat,
    _ProgressReporter,
    _show_backup_list,
    main,
)
from green2blue.ios.backup import BackupInfo, get_sms_db_hash
from green2blue.ios.device import DeviceCheckResult, DeviceHealthReport, DeviceInfo
from green2blue.ios.manifest import compute_file_id
from green2blue.models import ATTACHMENT_PLACEHOLDER
from green2blue.testing.sample import SMS_SCHEMA


def _create_backup(root: Path, udid: str, device_name: str = "Test iPhone") -> Path:
    """Create a minimal synthetic backup for CLI testing."""
    backup_dir = root / udid
    backup_dir.mkdir(parents=True, exist_ok=True)

    (backup_dir / "Info.plist").write_bytes(
        plistlib.dumps(
            {
                "Device Name": device_name,
                "Product Version": "17.4",
                "Unique Identifier": udid,
            }
        )
    )
    (backup_dir / "Manifest.plist").write_bytes(
        plistlib.dumps(
            {
                "IsEncrypted": False,
                "Version": "3.3",
            }
        )
    )
    (backup_dir / "Status.plist").write_bytes(
        plistlib.dumps(
            {
                "IsFullBackup": True,
                "Version": "3.3",
                "Date": "2026-02-28T00:00:00Z",
            }
        )
    )

    sms_hash = get_sms_db_hash()
    sms_dir = backup_dir / sms_hash[:2]
    sms_dir.mkdir(exist_ok=True)

    # Create Manifest.db
    manifest_db = backup_dir / "Manifest.db"
    conn = sqlite3.connect(manifest_db)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS Files (fileID TEXT PRIMARY KEY, domain TEXT, "
        "relativePath TEXT, flags INTEGER, file BLOB)"
    )
    conn.execute(
        "INSERT OR IGNORE INTO Files VALUES (?, ?, ?, ?, ?)",
        (sms_hash, "HomeDomain", "Library/SMS/sms.db", 1, b""),
    )
    conn.commit()
    conn.close()

    # Create sms.db with full schema
    sms_db_path = sms_dir / sms_hash
    sql_path = SMS_SCHEMA
    conn = sqlite3.connect(sms_db_path)
    conn.executescript(sql_path.read_text())
    conn.close()

    return backup_dir


def _create_export_zip(root: Path) -> Path:
    """Create a minimal export ZIP for CLI testing."""
    import json

    zip_path = root / "export.zip"
    record = {
        "address": "+12025551234",
        "body": "CLI test",
        "date": "1700000000000",
        "type": "1",
        "read": "1",
    }
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("messages.ndjson", json.dumps(record) + "\n")
    return zip_path


def _create_synthetic_backup(root: Path, udid: str) -> Path:
    """Create a minimal synthetic backup directory with Manifest.mbdb."""
    backup_dir = root / udid
    backup_dir.mkdir(parents=True, exist_ok=True)
    (backup_dir / "Manifest.mbdb").write_bytes(b"synthetic-backup")
    return backup_dir


def _populate_backup_with_messages(backup_dir: Path) -> None:
    sms_hash = get_sms_db_hash()
    sms_db_path = backup_dir / sms_hash[:2] / sms_hash
    conn = sqlite3.connect(sms_db_path)
    conn.execute(
        "INSERT INTO handle (ROWID, id, service, uncanonicalized_id) VALUES (1, ?, 'SMS', ?)",
        ("+12025550101", "+12025550101"),
    )
    conn.execute(
        "INSERT INTO chat (ROWID, guid, chat_identifier, service_name, display_name) "
        "VALUES (1, ?, ?, 'SMS', ?)",
        ("any;+;+12025550101", "+12025550101", "+12025550101"),
    )
    conn.execute("INSERT INTO chat_handle_join (chat_id, handle_id) VALUES (1, 1)")
    conn.execute(
        "INSERT INTO message (ROWID, guid, text, handle_id, service, date, date_read, "
        "is_from_me, is_read, is_sent, is_finished, cache_has_attachments, part_count) "
        "VALUES (1, 'msg-1', ?, 1, 'SMS', 1, 1, 0, 1, 0, 1, 0, 1)",
        ("CLI backup message",),
    )
    conn.execute(
        "INSERT INTO message (ROWID, guid, text, handle_id, service, date, date_read, "
        "is_from_me, is_read, is_sent, is_finished, cache_has_attachments, part_count) "
        "VALUES (2, 'msg-2', ?, 1, 'SMS', 2, 0, 0, 0, 0, 1, 1, 2)",
        (ATTACHMENT_PLACEHOLDER + "CLI caption",),
    )
    conn.execute(
        "INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (1, 1, 1)"
    )
    conn.execute(
        "INSERT INTO chat_message_join (chat_id, message_id, message_date) VALUES (1, 2, 2)"
    )
    conn.execute(
        "INSERT INTO attachment (ROWID, guid, filename, mime_type, transfer_name, total_bytes) "
        "VALUES (1, 'att-1', ?, 'image/jpeg', 'image000000.jpg', 9)",
        ("~/Library/SMS/Attachments/aa/bb/TEST/image000000.jpg",),
    )
    conn.execute("INSERT INTO message_attachment_join (message_id, attachment_id) VALUES (2, 1)")
    conn.commit()
    conn.close()

    rel = "Library/SMS/Attachments/aa/bb/TEST/image000000.jpg"
    file_id = compute_file_id("HomeDomain", rel)
    attachment_dir = backup_dir / file_id[:2]
    attachment_dir.mkdir(exist_ok=True)
    (attachment_dir / file_id).write_bytes(b"jpeg-bytes")


def _ready_report(udid: str = "TEST-UDID") -> DeviceHealthReport:
    return DeviceHealthReport(
        udid=udid,
        name="Test iPhone",
        ios_version="18.0",
        product_type="iPhone13,2",
        state="ready",
        ready_for_backup_restore=True,
        hint="ready",
        checks=(DeviceCheckResult("USBMux detection", True, "ok"),),
    )


def _blocked_report(udid: str = "TEST-UDID") -> DeviceHealthReport:
    return DeviceHealthReport(
        udid=udid,
        name="Test iPhone",
        ios_version="18.0",
        product_type="iPhone13,2",
        state="password_protected",
        ready_for_backup_restore=False,
        hint="Unlock device",
        checks=(DeviceCheckResult("MobileBackup2 service", False, "PasswordProtected"),),
    )


@contextmanager
def _fake_device_run_session(*_args, **_kwargs):
    yield MagicMock()


class TestConfirmBackup:
    def test_confirm_yes(self, tmp_dir):
        """User enters 'y' to confirm."""
        root = tmp_dir / "backups"
        root.mkdir()
        path = _create_backup(root, "TEST-UDID")
        info = BackupInfo(
            path=path,
            udid="TEST-UDID",
            device_name="Test iPhone",
            product_version="17.4",
            is_encrypted=False,
            date="2026-02-28",
        )
        with patch("builtins.input", return_value="y"):
            result = _confirm_backup(info)
        assert result == path

    def test_confirm_empty_enters_yes(self, tmp_dir):
        """Pressing Enter (empty input) confirms."""
        root = tmp_dir / "backups"
        root.mkdir()
        path = _create_backup(root, "TEST-UDID")
        info = BackupInfo(
            path=path,
            udid="TEST-UDID",
            device_name="Test iPhone",
            product_version="17.4",
            is_encrypted=False,
        )
        with patch("builtins.input", return_value=""):
            result = _confirm_backup(info)
        assert result == path

    def test_confirm_no(self, tmp_dir):
        """User enters 'n' to abort."""
        root = tmp_dir / "backups"
        root.mkdir()
        path = _create_backup(root, "TEST-UDID")
        info = BackupInfo(
            path=path,
            udid="TEST-UDID",
            device_name="Test iPhone",
            product_version="17.4",
            is_encrypted=False,
        )
        with patch("builtins.input", return_value="n"):
            result = _confirm_backup(info)
        assert result is None

    def test_confirm_eof(self, tmp_dir):
        """EOFError (piped stdin) returns None."""
        root = tmp_dir / "backups"
        root.mkdir()
        path = _create_backup(root, "TEST-UDID")
        info = BackupInfo(
            path=path,
            udid="TEST-UDID",
            device_name="Test iPhone",
            product_version="17.4",
            is_encrypted=False,
        )
        with patch("builtins.input", side_effect=EOFError):
            result = _confirm_backup(info)
        assert result is None


class TestShowBackupList:
    def test_pick_by_number(self, tmp_dir):
        """User picks a backup by number."""
        root = tmp_dir / "backups"
        root.mkdir()
        _create_backup(root, "AAAA", "iPhone A")
        path_b = _create_backup(root, "BBBB", "iPhone B")

        with patch("builtins.input", return_value="1"):
            result = _show_backup_list(root)
        assert result == path_b

    def test_quit(self, tmp_dir):
        """User enters 'q' to quit."""
        root = tmp_dir / "backups"
        root.mkdir()
        _create_backup(root, "AAAA")

        with patch("builtins.input", return_value="q"):
            result = _show_backup_list(root)
        assert result is None

    def test_empty_list(self, tmp_dir):
        """No backups returns None."""
        root = tmp_dir / "backups"
        root.mkdir()
        result = _show_backup_list(root)
        assert result is None


class TestYesFlag:
    def test_yes_flag_skips_prompt(self, tmp_dir):
        """--yes flag should skip confirmation and complete injection."""
        root = tmp_dir / "backups"
        root.mkdir()
        _create_backup(root, "SINGLE")
        zip_path = _create_export_zip(tmp_dir)

        ret = main(
            [
                "inject",
                str(zip_path),
                "--backup-root",
                str(root),
                "--yes",
            ]
        )
        assert ret == 0

    def test_explicit_backup_skips_prompt(self, tmp_dir):
        """--backup flag should skip confirmation."""
        root = tmp_dir / "backups"
        root.mkdir()
        backup_path = _create_backup(root, "EXPLICIT")
        zip_path = _create_export_zip(tmp_dir)

        ret = main(
            [
                "inject",
                str(zip_path),
                "--backup",
                str(backup_path),
            ]
        )
        assert ret == 0

    def test_inject_prompts_for_encrypted_backup_password_when_interactive(self, tmp_dir):
        zip_path = _create_export_zip(tmp_dir)
        backup_info = BackupInfo(
            path=tmp_dir / "encrypted-backup",
            udid="ENC-TEST",
            device_name="Encrypted iPhone",
            product_version="17.4",
            is_encrypted=True,
        )

        mock_result = MagicMock()
        mock_result.clone_stats = None
        mock_result.overwrite_stats = None
        mock_result.injection_stats = MagicMock(
            messages_inserted=1,
            messages_skipped=0,
            handles_inserted=0,
            handles_existing=0,
            chats_inserted=0,
            chats_existing=0,
            attachments_inserted=0,
        )
        mock_result.total_messages_parsed = 1
        mock_result.skipped_count = 0
        mock_result.undo_folder = None
        mock_result.verification = None
        mock_result.conversion_warnings = []

        with (
            patch("sys.stdin") as mock_stdin,
            patch("green2blue.ios.backup.find_backup", return_value=backup_info),
            patch("green2blue.credentials.prompt_for_backup_password", return_value="secret123"),
            patch("green2blue.pipeline.run_pipeline", return_value=mock_result) as mock_pipeline,
        ):
            mock_stdin.isatty.return_value = True
            ret = main(["inject", str(zip_path), "--backup", "ENC-TEST", "--yes"])

        assert ret == 0
        assert mock_pipeline.call_args.kwargs["password"] == "secret123"

    def test_inject_non_interactive_encrypted_backup_still_requires_password(
        self, tmp_dir, capsys
    ):
        zip_path = _create_export_zip(tmp_dir)
        backup_info = BackupInfo(
            path=tmp_dir / "encrypted-backup",
            udid="ENC-TEST",
            device_name="Encrypted iPhone",
            product_version="17.4",
            is_encrypted=True,
        )

        with (
            patch("sys.stdin") as mock_stdin,
            patch("green2blue.ios.backup.find_backup", return_value=backup_info),
            patch("green2blue.pipeline.run_pipeline") as mock_pipeline,
        ):
            mock_stdin.isatty.return_value = False
            ret = main(["inject", str(zip_path), "--backup", "ENC-TEST", "--yes"])

        assert ret == 1
        assert "Encrypted backup requires a password" in capsys.readouterr().err
        mock_pipeline.assert_not_called()


class TestDeviceRestoreRouting:
    def test_device_restore_uses_synthetic_push(self, tmp_dir):
        root = tmp_dir / "synthetic_backups"
        root.mkdir()
        _create_synthetic_backup(root, "SYNTH-UDID")
        args = argparse.Namespace(
            backup_path=root,
            udid="SYNTH-UDID",
            yes=True,
            password=None,
        )
        device = DeviceInfo(
            udid="SYNTH-UDID",
            name="Test iPhone",
            ios_version="18.0",
            is_paired=True,
        )

        with (
            patch("green2blue.ios.device.list_devices", return_value=[device]),
            patch("green2blue.ios.device.doctor_device", return_value=_ready_report("SYNTH-UDID")),
            patch("green2blue.ios.device.push_synthetic_backup") as push_mock,
            patch("green2blue.ios.device.restore_backup") as restore_mock,
            patch("green2blue.cli._device_run_session", _fake_device_run_session),
            patch("green2blue.cli._print_post_restore_instructions"),
        ):
            ret = _cmd_device_restore(args)

        assert ret == 0
        push_mock.assert_called_once()
        restore_mock.assert_not_called()
        assert push_mock.call_args.kwargs["backup_dir"] == root
        assert push_mock.call_args.kwargs["udid"] == "SYNTH-UDID"

    def test_device_restore_uses_full_restore_for_manifest_db(self, tmp_dir):
        root = tmp_dir / "full_backups"
        root.mkdir()
        _create_backup(root, "FULL-UDID")
        args = argparse.Namespace(
            backup_path=root,
            udid="FULL-UDID",
            yes=True,
            password="secret",
        )
        device = DeviceInfo(
            udid="FULL-UDID",
            name="Test iPhone",
            ios_version="18.0",
            is_paired=True,
        )

        with (
            patch("green2blue.ios.device.list_devices", return_value=[device]),
            patch("green2blue.ios.device.doctor_device", return_value=_ready_report("FULL-UDID")),
            patch("green2blue.ios.device.push_synthetic_backup") as push_mock,
            patch("green2blue.ios.device.restore_backup") as restore_mock,
            patch("green2blue.cli._device_run_session", _fake_device_run_session),
            patch("green2blue.cli._print_post_restore_instructions"),
        ):
            ret = _cmd_device_restore(args)

        assert ret == 0
        push_mock.assert_not_called()
        restore_mock.assert_called_once()
        assert restore_mock.call_args.kwargs["backup_dir"] == root
        assert restore_mock.call_args.kwargs["udid"] == "FULL-UDID"
        assert restore_mock.call_args.kwargs["password"] == "secret"

    def test_device_restore_refuses_when_doctor_blocks(self, tmp_dir):
        root = tmp_dir / "full_backups"
        root.mkdir()
        _create_backup(root, "FULL-UDID")
        args = argparse.Namespace(
            backup_path=root,
            udid="FULL-UDID",
            yes=True,
            password="secret",
        )
        device = DeviceInfo(
            udid="FULL-UDID",
            name="Test iPhone",
            ios_version="18.0",
            is_paired=True,
        )

        with (
            patch("green2blue.ios.device.list_devices", return_value=[device]),
            patch("green2blue.ios.device.doctor_device", return_value=_blocked_report("FULL-UDID")),
            patch("green2blue.ios.device.push_synthetic_backup") as push_mock,
            patch("green2blue.ios.device.restore_backup") as restore_mock,
            patch("green2blue.cli._device_run_session", _fake_device_run_session),
            patch("green2blue.cli._print_post_restore_instructions"),
        ):
            ret = _cmd_device_restore(args)

        assert ret == 1
        push_mock.assert_not_called()
        restore_mock.assert_not_called()


class TestDeviceDoctorCommand:
    def test_device_doctor_returns_nonzero_when_not_ready(self):
        args = argparse.Namespace(udid="TEST-UDID")

        with patch("green2blue.ios.device.doctor_device", return_value=_blocked_report()):
            ret = _cmd_device_doctor(args)

        assert ret == 1


class TestDeviceRunArtifacts:
    def test_device_run_session_writes_metadata_and_logs(self, tmp_dir):
        run_root = tmp_dir / "runs"

        def fake_capture(log_path, _started_at):
            log_path.write_text("host logs")

        with (
            patch("green2blue.cli._default_device_run_root", return_value=run_root),
            patch("green2blue.cli._capture_mobiledevice_logs", side_effect=fake_capture),
            _device_run_session("restore", {"device_udid": "abc123"}) as artifacts,
        ):
            logging.getLogger("green2blue.tests").warning("session works")

        assert artifacts.run_dir.exists()
        assert artifacts.metadata_path.exists()
        assert artifacts.mobiledevice_log_path.read_text() == "host logs"
        assert artifacts.progress_path.exists()

    def test_progress_reporter_persists_progress_snapshot(self, tmp_dir):
        run_root = tmp_dir / "runs"

        def fake_capture(log_path, _started_at):
            log_path.write_text("host logs")

        with (
            patch("green2blue.cli._default_device_run_root", return_value=run_root),
            patch("green2blue.cli._capture_mobiledevice_logs", side_effect=fake_capture),
            _device_run_session("restore", {"device_udid": "abc123"}) as artifacts,
        ):
            progress = _ProgressReporter(
                "Restore", heartbeat_seconds=60.0, progress_path=artifacts.progress_path
            )
            progress.start()
            progress.callback(12.5)
            progress.finish()

        payload = json.loads(artifacts.progress_path.read_text())
        assert payload["label"] == "Restore"
        assert payload["status"] == "completed"
        assert payload["last_progress"] == 12.5

    def test_device_run_session_writes_recovery_plan_on_failure(self, tmp_dir):
        run_root = tmp_dir / "runs"

        def fake_capture(log_path, _started_at):
            log_path.write_text("host logs")

        with (
            patch("green2blue.cli._default_device_run_root", return_value=run_root),
            patch("green2blue.cli._capture_mobiledevice_logs", side_effect=fake_capture),
            pytest.raises(RuntimeError, match="restore broke"),
            _device_run_session(
                "device_restore",
                {
                    "device_udid": "abc123",
                    "device_phase": "restore",
                },
            ) as artifacts,
        ):
            progress = _ProgressReporter(
                "Restore", heartbeat_seconds=60.0, progress_path=artifacts.progress_path
            )
            progress.start()
            progress.callback(44.9)
            progress.finish()
            raise RuntimeError("restore broke")

        payload = json.loads(artifacts.recovery_path.read_text())
        assert payload["classification"] == "partial_restore_state"
        assert payload["last_progress"] == 44.9

    def test_device_run_status_prints_recovery_guidance(self, tmp_dir, capsys):
        run_dir = tmp_dir / "run"
        run_dir.mkdir()
        (run_dir / "metadata.json").write_text(
            json.dumps(
                {
                    "command": "device_restore",
                    "status": "failed",
                    "device_udid": "abc123",
                    "device_name": "Test iPhone",
                    "device_phase": "restore",
                    "started_at": "2026-03-12T00:00:00-07:00",
                    "finished_at": "2026-03-12T00:05:00-07:00",
                }
            )
        )
        (run_dir / "progress.json").write_text(
            json.dumps(
                {
                    "event": "progress",
                    "last_progress": 44.9,
                }
            )
        )
        (run_dir / "recovery.json").write_text(
            json.dumps(
                {
                    "classification": "partial_restore_state",
                    "device_phase": "restore",
                    "safe_to_retry": False,
                    "summary": (
                        "The restore started transferring data"
                        " after reaching 44.9% and failed"
                        " during apply/reboot."
                    ),
                    "hint": "Treat the phone as partially restored.",
                    "next_steps": [
                        "Erase the test phone before retrying.",
                    ],
                }
            )
        )

        ret = main(["device", "run-status", str(run_dir)])

        assert ret == 0
        output = capsys.readouterr().out
        assert "Classification:     partial_restore_state" in output
        assert "Safe to retry now:  no" in output


class TestArchiveCLI:
    def test_archive_import_android_reports_reused_existing(self, tmp_dir, capsys):
        zip_path = _create_export_zip(tmp_dir)
        archive_path = tmp_dir / "archive.g2b.sqlite"

        first = main(
            [
                "archive",
                "import-android",
                str(zip_path),
                str(archive_path),
            ]
        )
        assert first == 0
        capsys.readouterr()

        second = main(
            [
                "archive",
                "import-android",
                str(zip_path),
                str(archive_path),
            ]
        )
        assert second == 0
        output = capsys.readouterr().out
        assert "Reused existing:      yes" in output

    def test_archive_report_prints_import_runs_and_unsupported_counts(self, tmp_dir, capsys):
        from green2blue.archive import build_archive_report, import_android_export

        zip_path = _create_export_zip(tmp_dir)
        archive_path = tmp_dir / "archive.g2b.sqlite"

        result = import_android_export(zip_path, archive_path)
        assert result.messages_imported == 1
        report = build_archive_report(archive_path)
        assert report.import_run_summaries

        ret = main(
            [
                "archive",
                "report",
                str(archive_path),
            ]
        )
        assert ret == 0
        output = capsys.readouterr().out
        assert "Import runs:" in output
        assert "Unsupported / downgraded feature markers:" in output

    def test_archive_verify_reports_failure_for_tampered_import(self, tmp_dir, capsys):
        zip_path = _create_export_zip(tmp_dir)
        archive_path = tmp_dir / "archive.g2b.sqlite"

        main(
            [
                "archive",
                "import-android",
                str(zip_path),
                str(archive_path),
            ]
        )
        conn = sqlite3.connect(archive_path)
        conn.execute("UPDATE import_runs SET message_count = 77")
        conn.commit()
        conn.close()

        ret = main(
            [
                "archive",
                "verify",
                str(archive_path),
            ]
        )
        output = capsys.readouterr().out
        assert ret == 1
        assert "Archive verify: FAILED" in output
        assert "records 77 messages" in output

    def test_archive_stage_ios_writes_and_reuses_stage(self, tmp_dir, capsys):
        backup_root = tmp_dir / "backups"
        backup_root.mkdir()
        backup_dir = _create_backup(backup_root, "IOS-UDID")
        _populate_backup_with_messages(backup_dir)
        archive_path = tmp_dir / "stage.g2b.sqlite"
        stage_dir = tmp_dir / "stage_dir"

        main(
            [
                "archive",
                "import-ios",
                str(backup_dir),
                str(archive_path),
            ]
        )

        first = main(
            [
                "archive",
                "stage-ios",
                str(archive_path),
                str(stage_dir),
            ]
        )
        assert first == 0
        first_output = capsys.readouterr().out
        assert "Reused existing:      no" in first_output
        assert "Stage verify:         PASSED" in first_output

        second = main(
            [
                "archive",
                "stage-ios",
                str(archive_path),
                str(stage_dir),
            ]
        )
        assert second == 0
        second_output = capsys.readouterr().out
        assert "Reused existing:      yes" in second_output
        assert (stage_dir / "merged_export.zip").exists()

    def test_capture_mobiledevice_logs_writes_stdout(self, tmp_dir):
        output_path = tmp_dir / "mobiledevice.log"
        completed = MagicMock(returncode=0, stdout="usb log", stderr="")

        with patch("green2blue.cli.subprocess.run", return_value=completed) as run_mock:
            _capture_mobiledevice_logs(output_path, started_at=datetime(2026, 3, 10, 12, 0, 0))

        assert output_path.read_text() == "usb log"
        assert run_mock.called


class TestProgressFormatting:
    def test_format_progress_heartbeat_waiting(self):
        message = _format_progress_heartbeat("Restore", None, None, 30.0)
        assert "waiting for progress callbacks" in message

    def test_format_progress_heartbeat_stalled(self):
        message = _format_progress_heartbeat("Restore", 44.9, 18.0, 30.0)
        assert "44.9%" in message
        assert "18s ago" in message


class TestSmartNoArgs:
    def test_no_args_on_a_desktop_opens_the_window(self):
        with (
            patch("green2blue.cli.has_desktop", return_value=True),
            patch("green2blue.window.app.main", return_value=0) as window,
        ):
            assert main([]) == 0
        window.assert_called_once_with()

    def test_no_args_tty_launches_wizard(self):
        """No args with TTY stdin should launch wizard."""
        with (
            patch("sys.stdin") as mock_stdin,
            patch("green2blue.wizard.run_wizard", return_value=0) as mock_wizard,
        ):
            mock_stdin.isatty.return_value = True
            ret = main([])
        assert ret == 0
        mock_wizard.assert_called_once()

    def test_no_args_non_tty_prints_help(self, capsys):
        """No args without TTY should print help."""
        with patch("sys.stdin") as mock_stdin:
            mock_stdin.isatty.return_value = False
            ret = main([])
        assert ret == 1

    def test_zip_arg_tty_launches_wizard_with_prefilled_export(self, tmp_dir):
        zip_path = _create_export_zip(tmp_dir)
        with (
            patch("sys.stdin") as mock_stdin,
            patch("green2blue.wizard.run_wizard", return_value=0) as mock_wizard,
        ):
            mock_stdin.isatty.return_value = True
            ret = main([str(zip_path)])

        assert ret == 0
        mock_wizard.assert_called_once_with(initial_export_raw=str(zip_path.resolve()))

    def test_zip_arg_non_tty_routes_to_inject(self, tmp_dir):
        zip_path = _create_export_zip(tmp_dir)
        backup_info = BackupInfo(
            path=tmp_dir / "backup",
            udid="TEST-UDID",
            device_name="Test iPhone",
            product_version="17.4",
            is_encrypted=False,
        )

        mock_result = MagicMock()
        mock_result.clone_stats = None
        mock_result.overwrite_stats = None
        mock_result.injection_stats = MagicMock(
            messages_inserted=1,
            messages_skipped=0,
            handles_inserted=0,
            handles_existing=0,
            chats_inserted=0,
            chats_existing=0,
            attachments_inserted=0,
        )
        mock_result.total_messages_parsed = 1
        mock_result.skipped_count = 0
        mock_result.undo_folder = None
        mock_result.verification = None
        mock_result.conversion_warnings = []

        with (
            patch("sys.stdin") as mock_stdin,
            patch("green2blue.ios.backup.find_backup", return_value=backup_info),
            patch("green2blue.pipeline.run_pipeline", return_value=mock_result) as mock_pipeline,
        ):
            mock_stdin.isatty.return_value = False
            ret = main([str(zip_path)])

        assert ret == 0
        assert mock_pipeline.call_args.kwargs["export_path"] == zip_path.resolve()


class TestQuickstartCommand:
    def test_quickstart_prints_guide(self, capsys):
        """quickstart subcommand prints the walkthrough."""
        ret = main(["quickstart"])
        captured = capsys.readouterr()
        assert "Quick Start Guide" in captured.out
        assert "SMS Import/Export" in captured.out
        assert "Restore Backup" in captured.out
        assert ret == 0


class TestArchiveCommands:
    def test_review_command_launches_local_review_ui(self, sample_export_zip):
        with patch("green2blue.review.serve_review_app") as mock_review:
            ret = main(
                [
                    "review",
                    str(sample_export_zip),
                    "--host",
                    "127.0.0.1",
                    "--port",
                    "8080",
                    "--no-open-browser",
                ]
            )

        assert ret == 0
        mock_review.assert_called_once_with(
            sample_export_zip.resolve(),
            host="127.0.0.1",
            port=8080,
            open_browser=False,
        )

    def test_archive_import_android_creates_archive(self, sample_export_zip, tmp_dir):
        archive_path = tmp_dir / "sample.g2b.sqlite"

        ret = main(
            [
                "archive",
                "import-android",
                str(sample_export_zip),
                str(archive_path),
            ]
        )

        assert ret == 0
        assert archive_path.exists()

    def test_archive_inspect_prints_summary(self, sample_export_zip, tmp_dir, capsys):
        archive_path = tmp_dir / "sample.g2b.sqlite"
        main(
            [
                "archive",
                "import-android",
                str(sample_export_zip),
                str(archive_path),
            ]
        )

        ret = main(["archive", "inspect", str(archive_path)])
        captured = capsys.readouterr()

        assert ret == 0
        assert "Messages:" in captured.out
        assert "Blob objects:" in captured.out

    def test_archive_import_ios_creates_archive(self, tmp_dir):
        backup_root = tmp_dir / "backups"
        backup_root.mkdir()
        backup_dir = _create_backup(backup_root, "IOS-UDID")
        _populate_backup_with_messages(backup_dir)
        archive_path = tmp_dir / "ios.g2b.sqlite"

        ret = main(
            [
                "archive",
                "import-ios",
                str(backup_dir),
                str(archive_path),
            ]
        )

        assert ret == 0
        assert archive_path.exists()

    def test_archive_import_ios_prompts_for_encrypted_backup_password(self, tmp_dir):
        archive_path = tmp_dir / "ios.g2b.sqlite"
        backup_info = BackupInfo(
            path=tmp_dir / "encrypted-backup",
            udid="ENC-IOS-UDID",
            device_name="Encrypted iPhone",
            product_version="17.4",
            is_encrypted=True,
        )

        mock_result = MagicMock(
            archive_path=archive_path,
            backup_udid="ENC-IOS-UDID",
            backup_path=backup_info.path,
            import_run_id=1,
            reused_existing=False,
            messages_imported=0,
            messages_deduped=0,
            conversations_touched=0,
            participants_touched=0,
            attachments_imported=0,
            blobs_imported=0,
        )

        with (
            patch("sys.stdin") as mock_stdin,
            patch("green2blue.ios.backup.find_backup", return_value=backup_info),
            patch("green2blue.credentials.prompt_for_backup_password", return_value="secret123"),
            patch("green2blue.archive.import_ios_backup", return_value=mock_result) as mock_import,
        ):
            mock_stdin.isatty.return_value = True
            ret = main(["archive", "import-ios", "ENC-IOS-UDID", str(archive_path)])

        assert ret == 0
        assert mock_import.call_args.kwargs["password"] == "secret123"

    def test_archive_prepare_ios_creates_workflow_dir(self, tmp_dir):
        backup_root = tmp_dir / "backups"
        backup_root.mkdir()
        backup_dir = _create_backup(backup_root, "IOS-UDID")
        export_zip = _create_export_zip(tmp_dir)
        workflow_dir = tmp_dir / "workflow"

        ret = main(
            [
                "archive",
                "prepare-ios",
                str(export_zip),
                str(backup_dir),
                str(workflow_dir),
            ]
        )

        assert ret == 0
        assert (workflow_dir / "workflow_state.json").exists()
        assert (workflow_dir / "merged.g2b.sqlite").exists()
        assert (workflow_dir / "stage" / "merged_export.zip").exists()

    def test_archive_workflow_status_prints_state(self, tmp_dir, capsys):
        backup_root = tmp_dir / "backups"
        backup_root.mkdir()
        backup_dir = _create_backup(backup_root, "IOS-UDID")
        export_zip = _create_export_zip(tmp_dir)
        workflow_dir = tmp_dir / "workflow"

        main(
            [
                "archive",
                "prepare-ios",
                str(export_zip),
                str(backup_dir),
                str(workflow_dir),
            ]
        )

        ret = main(
            [
                "archive",
                "workflow-status",
                str(workflow_dir),
            ]
        )

        assert ret == 0
        captured = capsys.readouterr()
        assert "Status:" in captured.out
        assert "android_import" in captured.out
        assert "stage" in captured.out

    def test_archive_run_ios_executes_prepared_workflow(self, tmp_dir, capsys):
        backup_root = tmp_dir / "backups"
        backup_root.mkdir()
        backup_dir = _create_backup(backup_root, "IOS-UDID")
        export_zip = _create_export_zip(tmp_dir)
        workflow_dir = tmp_dir / "workflow"

        ret = main(
            [
                "archive",
                "prepare-ios",
                str(export_zip),
                str(backup_dir),
                str(workflow_dir),
            ]
        )
        assert ret == 0

        ret = main(
            [
                "archive",
                "run-ios",
                str(workflow_dir),
            ]
        )

        assert ret == 0
        captured = capsys.readouterr()
        assert "Workflow dir:" in captured.out
        assert "Rendered target:   PASSED" in captured.out

    def test_archive_report_prints_warning_for_multi_source(
        self,
        sample_export_zip,
        tmp_dir,
        capsys,
    ):
        backup_root = tmp_dir / "backups"
        backup_root.mkdir()
        backup_dir = _create_backup(backup_root, "IOS-UDID")
        _populate_backup_with_messages(backup_dir)
        archive_path = tmp_dir / "merged.g2b.sqlite"

        main(
            [
                "archive",
                "import-android",
                str(sample_export_zip),
                str(archive_path),
            ]
        )
        main(
            [
                "archive",
                "import-ios",
                str(backup_dir),
                str(archive_path),
            ]
        )

        ret = main(["archive", "report", str(archive_path)])
        captured = capsys.readouterr()

        assert ret == 0
        assert "Warnings:" in captured.out
        assert "no merged view has been materialized yet" in captured.out

    def test_archive_merge_materializes_latest_merge(self, tmp_dir, capsys):
        backup_root = tmp_dir / "backups"
        backup_root.mkdir()
        backup_dir = _create_backup(backup_root, "IOS-UDID")
        _populate_backup_with_messages(backup_dir)
        archive_path = tmp_dir / "merged.g2b.sqlite"
        matching_zip = tmp_dir / "matching_android.zip"
        with zipfile.ZipFile(matching_zip, "w") as zf:
            zf.writestr(
                "messages.ndjson",
                '{"address":"+12025550101","body":"CLI backup message",'
                '"date":"1","type":"1","read":"1"}\n',
            )

        main(
            [
                "archive",
                "import-android",
                str(matching_zip),
                str(archive_path),
            ]
        )
        main(
            [
                "archive",
                "import-ios",
                str(backup_dir),
                str(archive_path),
            ]
        )

        ret = main(["archive", "merge", str(archive_path)])
        captured = capsys.readouterr()

        assert ret == 0
        assert "Merge run ID:" in captured.out
        assert "Duplicate messages:" in captured.out

    def test_archive_export_android_creates_zip(self, tmp_dir):
        backup_root = tmp_dir / "backups"
        backup_root.mkdir()
        backup_dir = _create_backup(backup_root, "IOS-UDID")
        _populate_backup_with_messages(backup_dir)
        archive_path = tmp_dir / "merged.g2b.sqlite"
        output_zip = tmp_dir / "merged_export.zip"

        main(
            [
                "archive",
                "import-ios",
                str(backup_dir),
                str(archive_path),
            ]
        )

        ret = main(
            [
                "archive",
                "export-android",
                str(archive_path),
                str(output_zip),
            ]
        )

        assert ret == 0
        assert output_zip.exists()

    def test_archive_inject_ios_dry_run_uses_merged_archive(self, tmp_dir):
        backup_root = tmp_dir / "backups"
        backup_root.mkdir()
        backup_dir = _create_backup(backup_root, "IOS-UDID")
        _populate_backup_with_messages(backup_dir)
        archive_path = tmp_dir / "merged.g2b.sqlite"

        ret = main(
            [
                "archive",
                "import-ios",
                str(backup_dir),
                str(archive_path),
            ]
        )
        assert ret == 0

        ret = main(
            [
                "archive",
                "inject-ios",
                str(archive_path),
                "--backup",
                str(backup_dir),
                "--dry-run",
                "--yes",
            ]
        )

        assert ret == 0

    def test_archive_inject_ios_runs_rendered_target_verification(self, tmp_dir, capsys):
        backup_root = tmp_dir / "backups"
        backup_root.mkdir()
        backup_dir = _create_backup(backup_root, "IOS-UDID")
        archive_path = tmp_dir / "merged.g2b.sqlite"
        stage_dir = tmp_dir / "stage"

        with (
            patch("green2blue.archive.stage_ios_export") as mock_stage,
            patch("green2blue.pipeline.run_pipeline") as mock_pipeline,
            patch("green2blue.archive.verify_ios_render_target") as mock_render_verify,
        ):
            mock_stage.return_value = MagicMock(
                stage_dir=stage_dir,
                output_zip=stage_dir / "merged_export.zip",
                metadata_path=stage_dir / "stage_metadata.json",
                verification_passed=True,
                verification_errors=(),
            )
            mock_result = MagicMock()
            mock_result.clone_stats = None
            mock_result.overwrite_stats = None
            mock_result.injection_stats = MagicMock(
                messages_inserted=2,
                messages_skipped=0,
            )
            mock_result.total_messages_parsed = 2
            mock_result.skipped_count = 0
            mock_result.undo_folder = None
            mock_result.verification = MagicMock(
                passed=True,
                checks_passed=6,
                checks_run=6,
                errors=(),
                warnings=(),
            )
            mock_result.conversion_warnings = []
            mock_pipeline.return_value = mock_result
            mock_render_verify.return_value = MagicMock(
                passed=True,
                checks_passed=6,
                checks_run=6,
                errors=(),
                warnings=(),
            )

            ret = main(
                [
                    "archive",
                    "inject-ios",
                    str(archive_path),
                    "--backup",
                    str(backup_dir),
                    "--stage-dir",
                    str(stage_dir),
                    "--yes",
                ]
            )

        assert ret == 0
        assert mock_render_verify.called
        assert "Rendered target:   PASSED" in capsys.readouterr().out

    def test_archive_inject_ios_fails_when_rendered_target_verification_fails(
        self,
        tmp_dir,
        capsys,
    ):
        backup_root = tmp_dir / "backups"
        backup_root.mkdir()
        backup_dir = _create_backup(backup_root, "IOS-UDID")
        archive_path = tmp_dir / "merged.g2b.sqlite"
        stage_dir = tmp_dir / "stage"

        with (
            patch("green2blue.archive.stage_ios_export") as mock_stage,
            patch("green2blue.pipeline.run_pipeline") as mock_pipeline,
            patch("green2blue.archive.verify_ios_render_target") as mock_render_verify,
        ):
            mock_stage.return_value = MagicMock(
                stage_dir=stage_dir,
                output_zip=stage_dir / "merged_export.zip",
                metadata_path=stage_dir / "stage_metadata.json",
                verification_passed=True,
                verification_errors=(),
            )
            mock_result = MagicMock()
            mock_result.clone_stats = None
            mock_result.overwrite_stats = None
            mock_result.injection_stats = MagicMock(
                messages_inserted=2,
                messages_skipped=0,
            )
            mock_result.total_messages_parsed = 2
            mock_result.skipped_count = 0
            mock_result.undo_folder = None
            mock_result.verification = MagicMock(
                passed=True,
                checks_passed=6,
                checks_run=6,
                errors=(),
                warnings=(),
            )
            mock_result.conversion_warnings = []
            mock_pipeline.return_value = mock_result
            mock_render_verify.return_value = MagicMock(
                passed=False,
                checks_passed=4,
                checks_run=6,
                errors=("render mismatch",),
                warnings=(),
            )

            ret = main(
                [
                    "archive",
                    "inject-ios",
                    str(archive_path),
                    "--backup",
                    str(backup_dir),
                    "--stage-dir",
                    str(stage_dir),
                    "--yes",
                ]
            )

        assert ret == 3
        captured = capsys.readouterr()
        assert "Rendered target:   FAILED" in captured.out
        assert "render mismatch" in captured.out


class TestCorpusCommands:
    def test_corpus_capture_creates_zip(self, sample_export_zip, tmp_dir):
        output_zip = tmp_dir / "corpus.zip"

        ret = main(
            [
                "corpus",
                "capture",
                str(sample_export_zip),
                str(output_zip),
            ]
        )

        assert ret == 0
        assert output_zip.exists()


class TestWizardSubcommand:
    def test_wizard_subcommand_launches_wizard(self):
        """'green2blue wizard' should launch the wizard."""
        with patch("green2blue.wizard.run_wizard", return_value=0) as mock_wizard:
            ret = main(["wizard"])
        assert ret == 0
        mock_wizard.assert_called_once()


class TestDiagnoseCommand:
    """Tests for the ``diagnose`` subcommand (CK sync-state inspection)."""

    def _backup_info(self, path: Path) -> BackupInfo:
        return BackupInfo(
            path=path,
            udid="TESTUDID",
            device_name="Test iPhone",
            product_version="17.0",
            is_encrypted=False,
        )

    def _args(self) -> argparse.Namespace:
        return argparse.Namespace(
            backup=None, backup_root=None, password=None, injected_only=False
        )

    def test_diagnose_reports_sync_state_distribution(self, empty_sms_db, capsys):
        conn = sqlite3.connect(empty_sms_db)
        conn.execute(
            "INSERT INTO handle (ROWID, id, country, service) "
            "VALUES (1, '+12025550000', 'us', 'SMS')"
        )
        conn.execute(
            "INSERT INTO message (ROWID, guid, text, handle_id, service, date, ck_sync_state) "
            "VALUES (1, 'green2blue:a', 'hi', 1, 'SMS', 1, 0)"
        )
        conn.execute(
            "INSERT INTO message (ROWID, guid, text, handle_id, service, date, ck_sync_state) "
            "VALUES (2, 'native-msg', 'yo', 1, 'SMS', 2, 1)"
        )
        conn.commit()
        conn.close()

        backup_info = self._backup_info(empty_sms_db.parent)
        with (
            patch("green2blue.ios.backup.find_backup", return_value=backup_info),
            patch("green2blue.ios.backup.get_sms_db_path", return_value=empty_sms_db),
        ):
            ret = _cmd_diagnose(self._args())

        assert ret == 0
        out = capsys.readouterr().out
        assert "Total messages: 2" in out
        assert "ck_sync_state=0" in out

    def test_diagnose_closes_connection_on_query_error(self, tmp_dir, monkeypatch):
        """A query failure (e.g. an older sms.db missing ck_sync_state) must not
        leak the sqlite connection — it has to be closed in the ``finally``."""
        import sqlite3 as sqlite3_mod

        junk = tmp_dir / "corrupt-sms.db"
        junk.write_bytes(b"definitely not a sqlite database")

        opened: list = []
        real_connect = sqlite3_mod.connect

        class _TrackingConnection(sqlite3_mod.Connection):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.close_calls = 0
                opened.append(self)

            def close(self):
                self.close_calls += 1
                super().close()

        monkeypatch.setattr(
            sqlite3_mod,
            "connect",
            lambda database, *a, **k: real_connect(database, *a, factory=_TrackingConnection, **k),
        )

        backup_info = self._backup_info(tmp_dir)
        with (
            patch("green2blue.ios.backup.find_backup", return_value=backup_info),
            patch("green2blue.ios.backup.get_sms_db_path", return_value=junk),
            pytest.raises(sqlite3_mod.DatabaseError),
        ):
            _cmd_diagnose(self._args())

        assert opened, "expected diagnose to open a connection"
        assert all(conn.close_calls == 1 for conn in opened), "connection leaked on error path"


class TestInjectHelpGroups:
    def test_inject_help_has_common_and_advanced(self, capsys):
        """inject --help should show 'Common options' and 'Advanced options'."""
        with pytest.raises(SystemExit):
            main(["inject", "--help"])
        captured = capsys.readouterr()
        assert "Common options" in captured.out
        assert "Advanced options" in captured.out
