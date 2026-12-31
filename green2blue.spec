# -*- mode: python ; coding: utf-8 -*-
"""Build the program that people download.

    pyinstaller --noconfirm green2blue.spec

Result: dist/green2blue.app on a Mac, the folder dist/green2blue elsewhere.
.github/workflows/release.yml packs them into the two downloads.
"""

import os
import re
import sys
from pathlib import Path

MAC = sys.platform == "darwin"
WINDOWS = sys.platform == "win32"
ROOT = Path(SPECPATH)
PACKAGE = ROOT / "src" / "green2blue"
VERSION = re.search(r'__version__ = "(.+)"', (PACKAGE / "__init__.py").read_text())[1]


def windows_details():
    """What Windows shows under Properties, in the Task Manager and in its questions."""
    from PyInstaller.utils.win32.versioninfo import (
        FixedFileInfo,
        StringFileInfo,
        StringStruct,
        StringTable,
        VarFileInfo,
        VarStruct,
        VSVersionInfo,
    )

    numbers = tuple(int(n) for n in re.findall(r"\d+", VERSION)[:3]) + (0,)
    texts = {
        "CompanyName": "green2blue",
        "FileDescription": "green2blue",
        "FileVersion": VERSION,
        "ProductName": "green2blue",
        "ProductVersion": VERSION,
        "OriginalFilename": "green2blue.exe",
    }
    english, unicode = 0x0409, 1200
    table = StringTable("040904B0", [StringStruct(*item) for item in texts.items()])
    return VSVersionInfo(
        ffi=FixedFileInfo(filevers=numbers, prodvers=numbers),
        kids=[
            StringFileInfo([table]),
            VarFileInfo([VarStruct("Translation", [english, unicode])]),
        ],
    )


a = Analysis(
    [str(PACKAGE / "desktop.py")],
    pathex=[str(ROOT / "src")],
    datas=[
        (str(PACKAGE / "window" / "static"), "green2blue/window/static"),
        (str(PACKAGE / "testing" / "assets"), "green2blue/testing/assets"),
    ],
    excludes=["pymobiledevice3", "tkinter"],
)
pyz = PYZ(a.pure)
exe = EXE(
    pyz,
    a.scripts,
    # Without this, Windows writes text in the code page of the country and fails on emoji.
    [("X utf8", None, "OPTION")],
    exclude_binaries=True,
    name="green2blue",
    icon=str(ROOT / "installer" / "green2blue.ico") if WINDOWS else None,
    version=windows_details() if WINDOWS else None,
    console=False,
    # Virus scanners distrust packed programs.
    upx=False,
    # Both are set by release.yml. Without an identity the app gets an ad-hoc signature.
    target_arch=os.environ.get("G2B_MAC_ARCH") or None,
    codesign_identity=os.environ.get("G2B_CODESIGN_IDENTITY") or None,
)
folder = COLLECT(exe, a.binaries, a.datas, upx=False, name="green2blue")

if MAC:
    why = "green2blue looks here for the file from your Android phone."
    app = BUNDLE(
        folder,
        name="green2blue.app",
        icon=str(ROOT / "installer" / "green2blue.icns"),
        # Never change this. The Mac ties permissions such as Full Disk Access to it.
        bundle_identifier="com.github.discordwell.green2blue",
        version=VERSION,
        info_plist={
            "CFBundleVersion": VERSION,
            "LSMinimumSystemVersion": "11.0",
            "LSApplicationCategoryType": "public.app-category.utilities",
            "NSHighResolutionCapable": True,
            "NSPrincipalClass": "NSApplication",
            # The window shows a page of this program over http from 127.0.0.1.
            "NSAppTransportSecurity": {"NSAllowsLocalNetworking": True},
            "NSDownloadsFolderUsageDescription": why,
            "NSDesktopFolderUsageDescription": why,
            "NSDocumentsFolderUsageDescription": why,
            "NSRemovableVolumesUsageDescription": why,
        },
    )
