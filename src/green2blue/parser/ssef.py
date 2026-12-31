"""Read an export that the Android app encrypted (``.ssef``), without unpacking it.

The file is a libsodium "secret stream": equal chunks of XChaCha20-Poly1305, each with
a nonce that depends on the authentication codes of all chunks before it. Those codes
stand in the open, so one pass over them is enough to decrypt any chunk by itself. That
makes the export seekable, and pictures come out of it as they do out of a plain ZIP.
"""

from __future__ import annotations

import io
import struct
from array import array
from pathlib import Path

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.ciphers import Cipher, CipherContext, algorithms
from cryptography.hazmat.primitives.kdf.argon2 import Argon2id
from cryptography.hazmat.primitives.poly1305 import Poly1305

from green2blue.exceptions import (
    InvalidZipError,
    PassphraseNeededError,
    WrongPassphraseError,
)

MAGIC = b"SSEF\x00\xff"
HEADER = struct.Struct(">6sHII16sI")  # magic, version, iterations, KiB, salt, chunk size
STREAM_HEADER_BYTES = 24
OVERHEAD = 17  # an encrypted tag before each chunk, its authentication code after it
MESSAGE, FINAL = 0, 3

_BLOCK = 64
_CODE_BYTES = 16
_MAX_ITERATIONS = 1000
_MAX_MEMORY_KIB = 4 << 20
_MAX_CHUNK = 64 << 20


def is_encrypted_export(path: Path) -> bool:
    with path.open("rb") as f:
        return f.read(len(MAGIC)) == MAGIC


def open_encrypted_export(path: Path, passphrase: str | None) -> io.BufferedReader:
    """The plain content of an encrypted export, as a file that can be read at any place.

    Raises:
        PassphraseNeededError: No passphrase was given.
        WrongPassphraseError: The passphrase does not fit.
        InvalidZipError: The file is damaged or was not copied completely.
    """
    if not passphrase:
        raise PassphraseNeededError(f"{path.name} is encrypted.")
    raw = _DecryptedFile(path, passphrase)
    return io.BufferedReader(raw, raw.chunk_size)


class StreamCipher:
    """One secret stream. ``nonce`` is the part of the nonce that changes with each chunk."""

    def __init__(self, passphrase: str, salt: bytes, iterations: int, kib: int, header: bytes):
        key = Argon2id(
            salt=salt, length=32, iterations=iterations, lanes=1, memory_cost=kib
        ).derive(passphrase.encode("utf-8"))
        self._key = _hchacha20(key, header[:16])
        self.first_nonce = int.from_bytes(header[16:], "little")

    def decrypt(self, index: int, nonce: int, stored: bytes) -> tuple[int, bytes]:
        """The tag and the content of a chunk. Raises InvalidSignature if it was changed."""
        sealed_tag, encrypted, code = stored[:1], stored[1:-_CODE_BYTES], stored[-_CODE_BYTES:]
        code_key, mask, stream = self._begin(index, nonce)
        self._authenticate(code_key, sealed_tag + mask[1:], encrypted).verify(code)
        return sealed_tag[0] ^ mask[0], stream.update(encrypted)

    def encrypt(self, index: int, nonce: int, tag: int, plain: bytes) -> bytes:
        code_key, mask, stream = self._begin(index, nonce)
        sealed_tag, encrypted = bytes([tag ^ mask[0]]), stream.update(plain)
        code = self._authenticate(code_key, sealed_tag + mask[1:], encrypted).finalize()
        return sealed_tag + encrypted + code

    def _begin(self, index: int, nonce: int) -> tuple[bytes, bytes, CipherContext]:
        start = struct.pack("<IIQ", 0, index + 1, nonce)
        stream = Cipher(algorithms.ChaCha20(self._key, start), mode=None).encryptor()
        return stream.update(bytes(_BLOCK))[:32], stream.update(bytes(_BLOCK)), stream

    @staticmethod
    def _authenticate(code_key: bytes, tag_block: bytes, encrypted: bytes) -> Poly1305:
        code = Poly1305(code_key)
        code.update(tag_block)
        code.update(encrypted)
        # libsodium pads by the length itself and not up to the next full block.
        code.update(bytes(len(encrypted) % 16))
        code.update(struct.pack("<QQ", 0, _BLOCK + len(encrypted)))
        return code


def next_nonce(nonce: int, stored: bytes) -> int:
    """The nonce of the chunk that follows ``stored``."""
    return nonce ^ int.from_bytes(stored[-_CODE_BYTES:][:8], "little")


def _hchacha20(key: bytes, nonce: bytes) -> bytes:
    """The key step of XChaCha20: a ChaCha20 block without the final addition."""
    block = Cipher(algorithms.ChaCha20(key, nonce), mode=None).encryptor().update(bytes(_BLOCK))
    start = struct.unpack("<16I", b"expand 32-byte k" + key + nonce)
    words = [(a - b) & 0xFFFFFFFF for a, b in zip(struct.unpack("<16I", block), start, strict=True)]
    return struct.pack("<8I", *words[:4], *words[12:])


class _DecryptedFile(io.RawIOBase):
    def __init__(self, path: Path, passphrase: str):
        super().__init__()
        self._path = path
        self._file = path.open("rb", buffering=0)
        try:
            self._open(passphrase)
        except BaseException:
            self._file.close()
            raise

    def _open(self, passphrase: str) -> None:
        start = self._file.read(HEADER.size + STREAM_HEADER_BYTES)
        if len(start) < HEADER.size + STREAM_HEADER_BYTES:
            raise self._damaged()
        _, version, iterations, kib, salt, self.chunk_size = HEADER.unpack_from(start)
        if (
            version != 1
            or not 0 < iterations <= _MAX_ITERATIONS
            or not 8 <= kib <= _MAX_MEMORY_KIB
            or not 0 < self.chunk_size <= _MAX_CHUNK
        ):
            raise self._damaged()
        stream_header = start[HEADER.size :]

        stored = self._file.seek(0, io.SEEK_END) - len(start)
        self._start = len(start)
        self._stored_chunk = self.chunk_size + OVERHEAD
        self._chunks = -(-stored // self._stored_chunk)
        self._size = stored - self._chunks * OVERHEAD
        if self._size < (self._chunks - 1) * self.chunk_size or not self._chunks:
            raise self._damaged()

        self._position = 0
        self._cached = -1
        self._plain = b""
        self._nonces = array("Q", [0])
        # The app cuts spaces off what is typed into it.
        for attempt in dict.fromkeys((passphrase.strip(), passphrase)):
            self._cipher = StreamCipher(attempt, salt, iterations, kib, stream_header)
            self._nonces[0] = self._cipher.first_nonce
            try:
                self._decrypt(0)
                break
            except InvalidSignature:
                continue
        else:
            raise WrongPassphraseError("This is not the passphrase of the export.")

        for index in range(self._chunks - 1):
            self._file.seek(self._start + (index + 1) * self._stored_chunk - _CODE_BYTES)
            self._nonces.append(next_nonce(self._nonces[index], self._file.read(_CODE_BYTES)))
        self._chunk(self._chunks - 1)

    def _damaged(self) -> InvalidZipError:
        return InvalidZipError(
            f"{self._path.name} is damaged or incomplete.",
            hint="Copy the file from the Android phone once more, or export again.",
        )

    def _decrypt(self, index: int) -> bytes:
        self._file.seek(self._start + index * self._stored_chunk)
        stored = b""
        wanted = self._stored_chunk
        while len(stored) < wanted and (more := self._file.read(wanted - len(stored))):
            stored += more
        tag, plain = self._cipher.decrypt(index, self._nonces[index], stored)
        if tag != (FINAL if index == self._chunks - 1 else MESSAGE):
            raise self._damaged()
        return plain

    def _chunk(self, index: int) -> bytes:
        if index != self._cached:
            try:
                self._plain = self._decrypt(index)
            except InvalidSignature as e:
                raise self._damaged() from e
            self._cached = index
        return self._plain

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self._position

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        base = {io.SEEK_SET: 0, io.SEEK_CUR: self._position, io.SEEK_END: self._size}[whence]
        self._position = max(0, base + offset)
        return self._position

    def readinto(self, buffer: memoryview) -> int:
        if self._position >= self._size:
            return 0
        index, offset = divmod(self._position, self.chunk_size)
        piece = self._chunk(index)[offset : offset + len(buffer)]
        buffer[: len(piece)] = piece
        self._position += len(piece)
        return len(piece)

    def close(self) -> None:
        self._file.close()
        super().close()
