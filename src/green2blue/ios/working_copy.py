"""Change a backup's databases on plain copies, and write them back at the end.

Encrypted and plain backups look the same from here: ``sms_db`` and
``manifest_db`` are ordinary SQLite files, and new files are encrypted on their
way into the backup when the backup is encrypted.
"""

from __future__ import annotations

import hashlib
import plistlib
import shutil
from pathlib import Path
from typing import IO

from green2blue.exceptions import EncryptedBackupError
from green2blue.ios.backup import BackupInfo, get_sms_db_path
from green2blue.ios.crypto import (
    EncryptedBackup,
    decrypt_file_to_path,
    encrypt_file_from_path,
)
from green2blue.ios.manifest import ManifestDB, compute_file_id
from green2blue.ios.plist_utils import patch_mbfile_blob
from green2blue.ios.undo import (
    NEW_SUFFIX,
    PrivateFolder,
    UndoPoint,
    sha1_of,
    swap_in,
    write_through,
)

_MADRID = "Library/Preferences/com.apple.madrid.plist"


class WorkingCopy:
    """Plain copies of sms.db and Manifest.db, and the backup they belong to."""

    def __init__(self, backup: BackupInfo, password: str | None = None):
        self.backup = backup
        self._password = password
        self._crypto: EncryptedBackup | None = None
        self._keys: dict[Path, tuple[bytes, int]] = {}
        self._protection_class = 3

    def __enter__(self) -> WorkingCopy:
        self._folder = PrivateFolder()
        try:
            self._open(self._folder.path)
        except BaseException:
            self._folder.remove()
            raise
        return self

    def __exit__(self, *exc: object) -> None:
        self._folder.remove()

    def _open(self, folder: Path) -> None:
        self.sms_db = folder / "sms.db"
        self.manifest_db = folder / "Manifest.db"
        self._sms_on_disk = get_sms_db_path(self.backup.path)
        self._manifest_on_disk = self.backup.path / "Manifest.db"
        self._madrid_on_disk = self._on_disk("HomeDomain", _MADRID)

        if not self.backup.is_encrypted:
            shutil.copyfile(self._manifest_on_disk, self.manifest_db)
            shutil.copyfile(self._sms_on_disk, self.sms_db)
            return
        if not self._password:
            raise EncryptedBackupError("Encrypted backup requires a password.")
        self._crypto = EncryptedBackup(self.backup.path, self._password)
        self._crypto.unlock()
        self._keys[self._manifest_on_disk] = self._crypto.manifest_key
        self._decrypt(self._manifest_on_disk, self.manifest_db)
        with ManifestDB(self.manifest_db) as manifest:
            self._keys[self._sms_on_disk] = manifest.get_file_encryption_info(
                self._sms_on_disk.name
            )
            if self._madrid_on_disk.exists():
                self._keys[self._madrid_on_disk] = manifest.get_file_encryption_info(
                    self._madrid_on_disk.name
                )
        self._protection_class = self._keys[self._sms_on_disk][1]
        self._decrypt(self._sms_on_disk, self.sms_db)

    def files_to_replace(self, *, icloud_switch: bool) -> list[Path]:
        files = [self._sms_on_disk, self._manifest_on_disk]
        if icloud_switch and self._madrid_on_disk.exists():
            files.append(self._madrid_on_disk)
        return files

    def add_file(
        self,
        domain: str,
        relative_path: str,
        content: IO[bytes],
        manifest: ManifestDB,
        undo: UndoPoint,
    ) -> int:
        """Stream one new file into the backup. Returns its plain size."""
        target = self._on_disk(domain, relative_path)
        if not target.parent.exists():
            undo.will_add(target.parent)
            target.parent.mkdir(parents=True)
        undo.will_add(target)
        key = None
        if self._crypto is not None:
            size, digest, key = self._crypto.encrypt_new_file_to_path(
                content, target, self._protection_class
            )
        else:
            hasher = hashlib.sha1()
            size = 0
            with target.open("wb") as out:
                while chunk := content.read(1 << 20):
                    size += out.write(chunk)
                    hasher.update(chunk)
            digest = hasher.digest()
        manifest.add_attachment_entry(
            relative_path,
            size,
            domain,
            encryption_key=key,
            protection_class=self._protection_class,
            digest=digest,
        )
        return size

    def register_sms_db(self) -> None:
        """Enter the size and digest of the plain sms.db, for the checks before writing."""
        digest = bytes.fromhex(sha1_of(self.sms_db))
        with ManifestDB(self.manifest_db) as manifest:
            manifest.update_sms_db_entry(self.sms_db.stat().st_size, new_digest=digest)

    def write_back(self, undo: UndoPoint, *, turn_icloud_sync_off: bool = False) -> None:
        """Replace the changed files: all are ready on the disk before the first is swapped."""
        fresh: dict[Path, Path] = {}
        after: dict[Path, str] = {}

        def prepare(target: Path, plain: Path) -> tuple[int, bytes]:
            fresh[target] = target.with_name(target.name + NEW_SUFFIX)
            undo.will_add(fresh[target])
            size, digest = self._encrypt(target, plain, fresh[target])
            after[target] = digest.hex()
            return size, digest

        size, digest = prepare(self._sms_on_disk, self.sms_db)
        with ManifestDB(self.manifest_db) as manifest:
            # Encrypted backups list the digest of the encrypted bytes.
            manifest.update_sms_db_entry(size, new_digest=digest)
            if turn_icloud_sync_off and self._madrid_on_disk.exists():
                plain = self.sms_db.with_name("madrid.plist")
                self._decrypt(self._madrid_on_disk, plain)
                settings = plistlib.loads(plain.read_bytes())
                settings["CloudKitSyncingEnabled"] = False
                plain.write_bytes(plistlib.dumps(settings, fmt=plistlib.FMT_BINARY))
                _patch_entry(
                    manifest, self._madrid_on_disk.name, *prepare(self._madrid_on_disk, plain)
                )
        prepare(self._manifest_on_disk, self.manifest_db)

        undo.will_replace(after)
        for target, new in fresh.items():
            swap_in(new, target)
            write_through(target.parent)

    def _on_disk(self, domain: str, relative_path: str) -> Path:
        file_id = compute_file_id(domain, relative_path)
        return self.backup.path / file_id[:2] / file_id

    def _decrypt(self, source: Path, plain: Path) -> None:
        if self._crypto is None:
            shutil.copyfile(source, plain)
            return
        key, protection_class = self._keys[source]
        decrypt_file_to_path(source, plain, key, protection_class, self._crypto.class_keys)

    def _encrypt(self, target: Path, plain: Path, dest: Path) -> tuple[int, bytes]:
        if self._crypto is None:
            shutil.copyfile(plain, dest)
            return dest.stat().st_size, bytes.fromhex(sha1_of(dest))
        key, protection_class = self._keys[target]
        return encrypt_file_from_path(plain, dest, key, protection_class, self._crypto.class_keys)


def _patch_entry(manifest: ManifestDB, file_id: str, size: int, digest: bytes) -> None:
    entry = manifest.get_entry(file_id)
    if entry and entry["file"]:
        blob = patch_mbfile_blob(entry["file"], size, new_digest=digest)
        manifest.conn.execute("UPDATE Files SET file = ? WHERE fileID = ?", (blob, file_id))
