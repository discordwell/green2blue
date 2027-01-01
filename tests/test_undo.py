"""Whatever happens, the backup can be put back byte for byte."""

from __future__ import annotations

import os
import plistlib
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from green2blue.accounting import LeftOut
from green2blue.cli import main
from green2blue.exceptions import BackupInUseError, NotEnoughSpaceError, UndoError
from green2blue.ios import undo
from green2blue.ios.backup import get_sms_db_path
from green2blue.pipeline import run_pipeline
from green2blue.testing.sample import make_android_export, make_iphone_backup
from green2blue.window.preview import preview


def _contents(folder: Path) -> dict[str, bytes]:
    return {
        p.relative_to(folder).as_posix(): p.read_bytes() for p in folder.rglob("*") if p.is_file()
    }


@pytest.fixture
def export(tmp_path):
    path = tmp_path / "messages.zip"
    return path, make_android_export(path, messages=60, photos=5)


@pytest.fixture(params=["demo", None], ids=["encrypted", "plain"])
def phone(tmp_path, request):
    path = make_iphone_backup(tmp_path / "Backup", password=request.param, messages=5)
    return path, request.param, _contents(path)


def test_undo_after_a_finished_run(export, phone):
    backup, password, before = phone
    result = run_pipeline(export[0], str(backup), password=password, disable_icloud_sync=True)
    assert _contents(backup) != before

    point = undo.last_run(backup)
    assert point.summary["messages"] == result.account.messages
    point.undo()

    assert _contents(backup) == before
    assert undo.last_run(backup) is None


def test_a_backup_folder_behind_a_link_is_known_again(export, tmp_path):
    """Many people keep their backups on another disk, behind a link in the usual place."""
    disk, usual = tmp_path / "other disk", tmp_path / "MobileSync"
    backup = make_iphone_backup(disk, password="demo", messages=5)
    before = _contents(backup)
    try:
        usual.symlink_to(disk, target_is_directory=True)
    except OSError:
        pytest.skip("this computer makes no links")
    run_pipeline(export[0], str(usual / backup.name), password="demo")
    assert _contents(backup) != before

    undo.last_run(usual / backup.name).undo()
    assert _contents(backup) == before


def test_every_line_is_accounted_for(export, phone):
    backup, password, _ = phone
    path, tally = export

    first = run_pipeline(path, str(backup), password=password).account
    assert first.lines == tally.lines
    assert first.photos == tally.photos
    assert first.files_missing == tally.missing_photos
    assert first.groups == len(tally.groups)
    assert first.files == tally.files
    assert first.left_out == tally.left_out
    seen = preview(path, "US").account
    assert replace(seen, examples={}) == replace(first, examples={})

    again = run_pipeline(path, str(backup), password=password).account
    assert (again.messages, again.photos) == (0, 0)
    assert again.left_out[LeftOut.ALREADY_THERE] == first.messages


def test_an_error_puts_the_backup_back(export, phone):
    backup, password, before = phone

    def stop(event):
        if event.phase == "backup_written":
            raise RuntimeError("stop")

    with pytest.raises(RuntimeError, match="stop"):
        run_pipeline(export[0], str(backup), password=password, progress_callback=stop)
    assert _contents(backup) == before


@pytest.mark.parametrize("moment", ["picture", "swap"])
def test_a_killed_run_is_undone_at_the_next_start(tmp_path, export, moment):
    backup = make_iphone_backup(tmp_path / "Backup")
    before = _contents(backup)
    script = f"""
import os
from green2blue.ios import undo
from green2blue.pipeline import run_pipeline
real, swaps = os.replace, []
def replace(a, b):
    real(a, b)
    if str(b).startswith({str(backup)!r}):
        os._exit(9)
if {moment!r} == "swap":
    undo.os.replace = replace
def on(event):
    if {moment!r} == "picture" and event.phase == "attachment_processed":
        os._exit(9)
run_pipeline({str(export[0])!r}, {str(backup)!r}, password="demo", progress_callback=on)
"""
    died = subprocess.run([sys.executable, "-c", script], capture_output=True, env=os.environ)
    assert died.returncode == 9, died.stderr.decode()
    assert _contents(backup) != before

    assert [p.backup_path for p in undo.recover_interrupted()] == [backup]
    assert _contents(backup) == before
    assert undo.recover_interrupted() == []


def test_a_backup_made_again_is_left_alone(export, tmp_path):
    backup = make_iphone_backup(tmp_path / "Backup")
    run_pipeline(export[0], str(backup), password="demo")
    point = undo.last_run(backup)
    get_sms_db_path(backup).write_bytes(b"a newer backup by Finder")
    renewed = _contents(backup)

    assert undo.last_run(backup) is None
    with pytest.raises(UndoError):
        point.undo()
    assert _contents(backup) == renewed


def test_a_full_disk_is_noticed_before_anything_is_written(export, tmp_path, monkeypatch):
    backup = make_iphone_backup(tmp_path / "Backup")
    before = _contents(backup)
    monkeypatch.setattr("shutil.disk_usage", lambda _: type("Usage", (), {"free": 1000}))
    with pytest.raises(NotEnoughSpaceError):
        run_pipeline(export[0], str(backup), password="demo")
    assert _contents(backup) == before
    assert undo.undo_points() == []


def test_nobody_else_can_write_or_undo_during_a_run(export, tmp_path):
    backup = make_iphone_backup(tmp_path / "Backup")
    refused = []

    def meanwhile(event):
        if event.phase == "messages_written":
            for attempt in (
                lambda: run_pipeline(export[0], str(backup), password="demo"),
                undo.undo_points(backup)[0].undo,
            ):
                with pytest.raises(BackupInUseError):
                    attempt()
                refused.append(attempt)

    run_pipeline(export[0], str(backup), password="demo", progress_callback=meanwhile)
    assert len(refused) == 2
    assert undo.last_run(backup).can_undo


def test_a_backup_by_finder_during_the_run_wins(export, tmp_path):
    backup = make_iphone_backup(tmp_path / "Backup")

    def finder(event):
        if event.phase == "messages_written":
            get_sms_db_path(backup).write_bytes(b"written by Finder")

    before = _contents(backup)
    with pytest.raises(BackupInUseError):
        run_pipeline(export[0], str(backup), password="demo", progress_callback=finder)
    left = _contents(backup)
    sms = get_sms_db_path(backup).relative_to(backup).as_posix()
    assert left.pop(sms) == b"written by Finder"
    assert before.pop(sms) and left == before


def test_an_archived_backup_can_be_undone(export, tmp_path):
    backup = make_iphone_backup(tmp_path / "Backup")
    before = _contents(backup)
    run_pipeline(export[0], str(backup), password="demo")
    archived = backup.rename(backup.with_name(backup.name + "-20270101-120000"))
    undo.last_run(archived).undo()
    assert _contents(archived) == before


def test_undo_does_not_go_on_to_another_phone(export, tmp_path, capsys):
    first = make_iphone_backup(tmp_path / "First")
    second = make_iphone_backup(tmp_path / "Second", device_name="Second iPhone")
    for backup in (first, second):
        run_pipeline(export[0], str(backup), password="demo")
    get_sms_db_path(second).write_bytes(b"a newer backup by Finder")
    before = _contents(first)
    assert main(["undo"]) == 1
    assert "made again" in capsys.readouterr().err
    assert _contents(first) == before


def test_a_damaged_copy_is_not_put_back(export, tmp_path):
    """A power cut could leave empty copies, and undo wrote them over the good files."""
    backup = make_iphone_backup(tmp_path / "Backup")
    run_pipeline(export[0], str(backup), password="demo")
    point = undo.last_run(backup)
    for copy in (point.folder / "files").rglob("*"):
        if copy.is_file():
            copy.write_bytes(b"")
    databases = {name: (backup / name).read_bytes() for name in point.before}
    with pytest.raises(UndoError, match="damaged"):
        point.undo()
    assert {name: (backup / name).read_bytes() for name in databases} == databases


def test_an_unfinished_backup_is_refused(export, tmp_path):
    backup = make_iphone_backup(tmp_path / "Backup")
    status = plistlib.loads((backup / "Status.plist").read_bytes())
    (backup / "Status.plist").write_bytes(plistlib.dumps(status | {"SnapshotState": "uploading"}))
    with pytest.raises(BackupInUseError, match="not finished"):
        run_pipeline(export[0], str(backup), password="demo")
