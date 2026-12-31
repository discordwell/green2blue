"""The downloaded program, which often has no terminal."""

from __future__ import annotations

import logging
import sys
import types

import pytest

from green2blue import cli, desktop
from green2blue.window import shell


@pytest.fixture
def start(monkeypatch, tmp_path):
    """Start the program the way Windows does it without a console."""
    monkeypatch.setenv("GREEN2BLUE_HOME", str(tmp_path))
    monkeypatch.setattr(desktop.threading, "excepthook", desktop.threading.excepthook)
    desktop._log_file.cache_clear()
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level

    def start(open_window, *arguments: str) -> int:
        app = types.SimpleNamespace(main=open_window)
        monkeypatch.setitem(sys.modules, "green2blue.window.app", app)
        monkeypatch.setattr(sys, "argv", ["green2blue", *arguments])
        for stream in ("stdin", "stdout", "stderr"):
            monkeypatch.setattr(sys, stream, None)
        return desktop.main()

    yield start
    for handler in set(root.handlers) - set(handlers):
        root.removeHandler(handler)
        handler.close()
    root.setLevel(level)


def test_window_can_print_and_ask_without_a_console(start):
    def open_window():
        print("to stdout")
        print("to stderr", file=sys.stderr)
        return 7 if sys.stdin.isatty() else 0

    assert start(open_window) == 0


def test_an_error_is_logged_and_told_in_one_sentence(start, monkeypatch, tmp_path):
    said: list[str] = []
    monkeypatch.setattr(shell, "tell", said.append)

    def open_window():
        raise RuntimeError("the reason")

    assert start(open_window) == 1
    log = tmp_path / "green2blue.log"
    assert len(said) == 1 and str(log) in said[0] and "Traceback" not in said[0]
    assert "RuntimeError: the reason" in log.read_text(encoding="utf-8")


def test_an_export_dropped_on_the_icon_opens_the_window(start, monkeypatch):
    monkeypatch.setattr(cli, "main", lambda argv: pytest.fail("changed a backup without asking"))
    assert start(lambda: 0, "C:\\Users\\me\\Downloads\\export.zip") == 0


def test_self_test_prints_one_line(capsys):
    assert cli.main(["--self-test"]) == 0
    out = capsys.readouterr().out.splitlines()
    assert len(out) == 1 and "passed" in out[0]
