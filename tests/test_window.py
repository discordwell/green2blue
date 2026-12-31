"""The window over its real server, as the page uses it."""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from dataclasses import replace

import pytest

from green2blue.ios.backup import get_backup_dirs
from green2blue.testing.sample import make_android_export, make_iphone_backup
from green2blue.window.preview import preview
from green2blue.window.server import WindowServer
from green2blue.window.session import Places, Session


@pytest.fixture
def window(tmp_path):
    downloads = tmp_path / "Downloads"
    downloads.mkdir()
    make_android_export(downloads / "messages-2026-12-31.zip", messages=80, photos=6)
    make_iphone_backup(tmp_path / "Backup")
    server = WindowServer(Session(Places("mac", [downloads], [tmp_path / "Backup"])))
    server.start()
    yield server
    server.shutdown()


def ask(server, path, body=None, headers=None):
    if body is not None and not isinstance(body, bytes):
        body = json.dumps(body).encode()
    request = urllib.request.Request(
        f"http://127.0.0.1:{server.server_port}/api/{path}",
        data=None
        if body is None
        else body
        if isinstance(body, bytes)
        else json.dumps(body).encode(),
        headers={"X-Token": server.token} if headers is None else headers,
    )
    with urllib.request.urlopen(request) as answer:
        return json.loads(answer.read())


def finish(server):
    for _ in range(20000):
        job = ask(server, "state")["job"]
        if job["state"] != "running":
            return job
        time.sleep(0.001)  # often enough to meet the end of the copy
    raise AssertionError("the move did not end")


def test_the_whole_way(window):
    state = ask(window, "state")
    file = ask(window, "look", {"path": state["exports"][0]["path"]})
    backup = state["backups"][0]["path"]
    left = file["chats"][0]

    with pytest.raises(urllib.error.HTTPError) as wrong:
        ask(window, "unlock", {"backup": backup, "password": "wrong"})
    assert "not the password" in json.loads(wrong.value.read())["error"]

    ask(window, "unlock", {"backup": backup, "password": "demo"})
    move = {"export": file["path"], "backup": backup, "country": file["country"]}
    ask(window, "start", move | {"leave_out": [left["key"]]})
    job = finish(window)

    assert job["state"] == "done"
    assert job["account"]["messages"] == file["account"]["messages"] - left["messages"]
    assert ask(window, "state")["backups"][0]["moved"]["last"] == job["account"]

    ask(window, "start", move | {"leave_out": []})
    again = finish(window)
    moved = ask(window, "state")["backups"][0]["moved"]
    assert again["account"]["messages"] == left["messages"]
    assert (moved["messages"], moved["runs"]) == (file["account"]["messages"], 2)

    ask(window, "undo", {"backup": backup})
    assert ask(window, "state")["backups"][0]["moved"] is None


def test_closing_the_window_in_the_middle_puts_the_backup_back(window):
    state = ask(window, "state")
    backup = state["backups"][0]["path"]
    ask(window, "unlock", {"backup": backup, "password": "demo"})
    window.session.places = replace(window.session.places, demo=True)  # slow enough to interrupt
    move = {"export": state["exports"][0]["path"], "backup": backup}
    ask(window, "start", move | {"country": "US", "leave_out": []})
    window.session.close()
    after = ask(window, "state")
    assert after["job"]["state"] == "stopped"
    assert after["backups"][0]["moved"] is None


def test_a_dropped_file_is_taken(window, tmp_path):
    path = tmp_path / "elsewhere.zip"
    tally = make_android_export(path, messages=20, photos=1)
    seen = ask(window, "drop?name=..%2Felsewhere.zip", path.read_bytes())
    assert seen["name"] == "elsewhere.zip"
    assert seen["account"]["lines"] == tally.lines


def test_a_locked_file_opens_with_its_passphrase(window, tmp_path):
    path = tmp_path / "messages.zip.ssef"
    tally = make_android_export(path, messages=20, photos=1, passphrase="blue horse")
    with pytest.raises(urllib.error.HTTPError) as locked:
        ask(window, "drop?name=messages.zip.ssef", path.read_bytes())
    assert json.loads(locked.value.read())["kind"] == "PassphraseNeededError"

    state = ask(window, "state")
    file = state["exports"][0]["path"]
    seen = ask(window, "look", {"path": file, "passphrase": "blue horse"})
    assert seen["account"]["lines"] == tally.lines

    backup = state["backups"][0]["path"]
    ask(window, "unlock", {"backup": backup, "password": "demo"})
    ask(window, "start", {"export": file, "backup": backup, "country": "US", "leave_out": []})
    assert finish(window)["account"]["messages"] == seen["account"]["messages"]


@pytest.mark.parametrize("headers", [{}, {"X-Token": "guess"}, {"Host": "evil.example"}])
def test_other_pages_get_nothing(window, headers):
    if "Host" in headers:
        headers = headers | {"X-Token": window.token}
    with pytest.raises(urllib.error.HTTPError) as refused:
        ask(window, "state", headers=headers)
    assert refused.value.code == 403


def test_a_mac_that_forbids_reading_the_backups_says_so(tmp_path, monkeypatch):
    def forbidden(_):
        raise PermissionError("Operation not permitted")

    monkeypatch.setattr("green2blue.window.session.scan_backups", forbidden)
    state = Session(Places("mac", [], [tmp_path])).state()
    assert (state["access"], state["backups"]) == ("denied", [])


def test_windows_backups_of_both_programs_are_found(monkeypatch, tmp_path):
    monkeypatch.setattr("platform.system", lambda: "Windows")
    monkeypatch.setattr("pathlib.Path.home", lambda: tmp_path)
    for folder in get_backup_dirs():
        make_iphone_backup(folder, messages=1, other_files=1)
    assert len(Session(Places.of_this_computer()).state()["backups"]) == 2


@pytest.mark.parametrize(("answers", "missing"), [(0, True), (30, False)])
def test_own_chat_messages_that_google_keeps_back_are_noticed(tmp_path, answers, missing):
    def chat(day, person, *, sent=False):
        me, other = "+12025550100", f"+1202555010{person}"
        return {
            "date": str(1782000000 + day * 86400),
            "msg_box": "2" if sent else "1",
            "m_type": "128" if sent else "132",
            "tr_id": "proto:CgA=",
            "thread_id": str(person),
            "__sender_address": {"address": me if sent else other, "type": "137"},
            "__recipient_addresses": [{"address": other if sent else me, "type": "151"}],
            "__parts": [{"ct": "text/plain", "text": f"{day}"}],
        }

    lines = [chat(0, 1, sent=True), *(chat(1 + n, 1 + n % 2) for n in range(30))]
    lines += [chat(1 + n, 1, sent=True) for n in range(answers)]
    (tmp_path / "messages.ndjson").write_text("\n".join(map(json.dumps, lines)))

    unanswered = preview(tmp_path).unanswered
    assert (unanswered is not None) == missing
    if missing:
        assert (unanswered.since, unanswered.received) == (1782000000, 30)
