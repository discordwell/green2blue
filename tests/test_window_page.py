"""The page in a real browser, where the person presses the buttons."""

from __future__ import annotations

import pytest

from green2blue.ios.backup import get_sms_db_path
from green2blue.testing.sample import make_android_export, make_iphone_backup
from green2blue.window.server import WindowServer
from green2blue.window.session import Places, Session

playwright = pytest.importorskip("playwright.sync_api")


@pytest.fixture(scope="module")
def browser():
    with playwright.sync_playwright() as p:
        try:
            browser = p.chromium.launch()
        except playwright.Error as e:
            pytest.skip(f"no browser: {e}")
        yield browser
        browser.close()


@pytest.fixture
def page(browser, tmp_path):
    (tmp_path / "Downloads").mkdir()
    make_android_export(tmp_path / "Downloads" / "messages.zip", messages=40, photos=3)
    make_iphone_backup(tmp_path / "Backup")
    places = Places("mac", [tmp_path / "Downloads"], [tmp_path / "Backup"])
    server = WindowServer(Session(places))
    server.start()
    page = browser.new_page()
    errors: list[str] = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.set_default_timeout(8000)
    page.goto(server.url)
    yield page
    page.close()
    server.shutdown()
    assert errors == []


def headline(page, words):
    page.locator("h1", has_text=words).wait_for()


def copy_messages(page):
    page.get_by_role("button", name="Use this file").click()
    page.get_by_role("button", name="Go on").click()
    page.get_by_label("Password of the backup").fill("demo")
    page.keyboard.press("Enter")
    page.get_by_role("button", name="Copy the messages").click()
    headline(page, "are in the backup")


def test_to_the_last_screen(page):
    copy_messages(page)
    for button in ("Go on to the iPhone", "Find My is off", "The iPhone has started again"):
        page.get_by_role("button", name=button).click()
    headline(page, "Open Messages on the iPhone")


def test_taking_the_messages_out_after_a_reload(page):
    """The page used to go on saying that the messages were in the backup."""
    copy_messages(page)
    page.reload()
    headline(page, "are in the backup")
    page.get_by_role("button", name="Take the messages out again").click()
    headline(page, "out of the backup again")
    page.get_by_role("button", name="Copy them once more").click()
    headline(page, "go into the backup of")


def test_a_reload_keeps_what_was_chosen(page):
    page.get_by_role("button", name="Use this file").click()
    page.get_by_role("button", name="Go on").click()
    page.get_by_label("Password of the backup").fill("demo")
    page.keyboard.press("Enter")
    page.get_by_text("Leave conversations out").click()
    page.get_by_role("checkbox").first.uncheck()
    chosen = page.locator("h1").inner_text()
    page.reload()
    headline(page, chosen)


def test_a_backup_made_again_after_the_copy_is_noticed(page, tmp_path):
    """The page used to lead on to a restore without the messages."""
    copy_messages(page)
    page.get_by_role("button", name="Go on to the iPhone").click()
    (backup,) = (tmp_path / "Backup").iterdir()
    get_sms_db_path(backup).write_bytes(b"a new backup by Finder")
    headline(page, "does not have your messages yet")


def test_a_wrong_file_is_explained(page, tmp_path):
    photo = tmp_path / "photo.zip"
    photo.write_bytes(b"\xff\xd8 not an export")
    page.locator("input[type=file]").set_input_files(photo)
    page.get_by_role("alert").get_by_text("This is not the file from the old phone").wait_for()
