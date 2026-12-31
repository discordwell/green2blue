"""The page always reaches the person: in a window of ours, in the browser, or as an address."""

from __future__ import annotations

import os
import sys
import threading
import types

import pytest

from green2blue.window import shell

URL = "http://127.0.0.1:1/token"


@pytest.fixture
def browser(monkeypatch):
    opened: list[str] = []
    monkeypatch.setattr(shell.webbrowser, "open", lambda url: opened.append(url) or True)
    return opened


@pytest.fixture
def windows(monkeypatch, tmp_path):
    """Windows, with a program of the test's choice in the place of Edge."""
    folder = tmp_path / "Microsoft" / "Edge" / "Application"
    folder.mkdir(parents=True)
    monkeypatch.setenv("ProgramFiles(x86)", str(tmp_path))
    monkeypatch.setattr(shell, "_ways", lambda: [shell._edge_window, shell._default_browser])
    monkeypatch.setattr(shell, "_SETTLE_SECONDS", 0.5)

    def install(script: str) -> None:
        (folder / "msedge.exe").write_text(f"#!/bin/sh\n{script}\n")
        (folder / "msedge.exe").chmod(0o755)

    return install


def _mac(monkeypatch, *, loads: bool):
    """A Mac whose window is closed by the person as soon as the page is there."""
    loaded, destroyed = threading.Event(), threading.Event()

    class Closing(list):
        def __iadd__(self, handler):
            self.append(handler)
            return self

    events = types.SimpleNamespace(loaded=loaded, closing=Closing())
    window = types.SimpleNamespace(events=events, destroy=destroyed.set)

    def start(watch):
        if loads:
            loaded.set()
            assert events.closing[0]() is False
        watch()
        assert destroyed.wait(5)

    webview = types.SimpleNamespace(create_window=lambda *a, **k: window, start=start)
    monkeypatch.setitem(sys.modules, "webview", webview)
    monkeypatch.setattr(shell, "_ways", lambda: [shell._mac_window, shell._default_browser])
    monkeypatch.setattr(shell, "_LOAD_SECONDS", 0.1)


def test_mac_window_opened_and_closed(monkeypatch, browser):
    _mac(monkeypatch, loads=True)
    assert shell.show(URL) is True
    assert browser == []


def test_blank_mac_window_gives_way_to_the_browser(monkeypatch, browser):
    _mac(monkeypatch, loads=False)
    assert shell.show(URL) is False
    assert browser == [URL]


@pytest.mark.skipif(os.name == "nt", reason="the stand-in for Edge is a shell script")
def test_edge_window_opened_and_closed(windows, browser):
    windows("sleep 1")
    assert shell.show(URL) is True
    assert browser == []


@pytest.mark.parametrize("script", [None, "exit 0", "exit 1"])
def test_edge_that_does_not_open_gives_way_to_the_browser(windows, browser, script):
    if script:
        windows(script)
    assert shell.show(URL) is False
    assert browser == [URL]


def test_without_a_browser_the_person_gets_the_address(monkeypatch):
    said: list[str] = []
    monkeypatch.setattr(shell, "_ways", lambda: [shell._default_browser])
    monkeypatch.setattr(shell.webbrowser, "open", lambda url: False)
    monkeypatch.setattr(shell, "tell", said.append)
    assert shell.show(URL) is False
    assert URL in said[0]
