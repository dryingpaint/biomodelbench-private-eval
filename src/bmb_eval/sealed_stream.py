"""Versioned envelope for provider bundles. Uses libsodium secretstream, not a new cipher.

Wire: MAGIC | u32 wrapped-key length | KMS-wrapped DEK | sodium header |
repeated (u32 ciphertext length | secretstream record). Task and format are AAD.
A valid stream has exactly one empty authenticated FINAL record and no trailing bytes.
All lengths are bounded before reading. The object contains no plaintext key or labels.
"""

import io
import struct

from nacl import bindings as sodium

MAGIC = b"BMB-SEAL\x02\r\n"
BLOCK = 4 << 20
MAX_WRAPPED = 64 << 10
U32 = struct.Struct(">I")
OVERHEAD = sodium.crypto_secretstream_xchacha20poly1305_ABYTES
FINAL = sodium.crypto_secretstream_xchacha20poly1305_TAG_FINAL
MESSAGE = sodium.crypto_secretstream_xchacha20poly1305_TAG_MESSAGE


def exact(src, n):
    data = bytearray()
    while len(data) < n:
        chunk = src.read(n - len(data))
        if not chunk:
            raise ValueError("incomplete sealed bundle")
        data.extend(chunk)
    return bytes(data)


class Writer:
    def __init__(self, out, task, key, wrapped):
        if not 0 < len(wrapped) <= MAX_WRAPPED:
            raise ValueError("invalid wrapped-key length")
        self.out = out
        self.ad = MAGIC + task.encode()
        self.state = sodium.crypto_secretstream_xchacha20poly1305_state()
        header = sodium.crypto_secretstream_xchacha20poly1305_init_push(self.state, key)
        out.write(MAGIC + U32.pack(len(wrapped)) + wrapped + header)
        self.pending = bytearray()
        self.closed = False

    def _frame(self, data, tag):
        cipher = sodium.crypto_secretstream_xchacha20poly1305_push(self.state, data, self.ad, tag)
        self.out.write(U32.pack(len(cipher)))
        self.out.write(cipher)

    def write(self, data):
        if self.closed:
            raise ValueError("stream is closed")
        view = memoryview(data)
        while view:
            n = min(BLOCK - len(self.pending), len(view))
            self.pending.extend(view[:n])
            view = view[n:]
            if len(self.pending) == BLOCK:
                self._frame(bytes(self.pending), MESSAGE)
                self.pending.clear()
        return len(data)

    def finish(self):
        if self.closed:
            raise ValueError("stream is closed")
        if self.pending:
            self._frame(bytes(self.pending), MESSAGE)
            self.pending.clear()
        self._frame(b"", FINAL)
        self.closed = True


class Reader(io.RawIOBase):
    """src is positioned immediately after MAGIC. Only authenticated records are returned."""

    def __init__(self, src, task, unwrap):
        super().__init__()
        self.src = src
        self.ad = MAGIC + task.encode()
        (n,) = U32.unpack(exact(src, U32.size))
        if not 0 < n <= MAX_WRAPPED:
            raise ValueError("invalid wrapped-key length")
        key = unwrap(exact(src, n))
        header = exact(src, sodium.crypto_secretstream_xchacha20poly1305_HEADERBYTES)
        self.state = sodium.crypto_secretstream_xchacha20poly1305_state()
        sodium.crypto_secretstream_xchacha20poly1305_init_pull(self.state, header, key)
        self.pending = memoryview(b"")
        self.done = False

    def readable(self):
        return True

    def readinto(self, dest):
        if self.done or not len(dest):
            return 0
        if not self.pending:
            (n,) = U32.unpack(exact(self.src, U32.size))
            if not OVERHEAD <= n <= BLOCK + OVERHEAD:
                raise ValueError("invalid sealed record length")
            data, tag = sodium.crypto_secretstream_xchacha20poly1305_pull(
                self.state, exact(self.src, n), self.ad
            )
            if tag == FINAL and not data and not self.src.read(1):
                self.done = True
                return 0
            if tag != MESSAGE or not data:
                raise ValueError("invalid sealed record or terminator")
            self.pending = memoryview(data)
        n = min(len(dest), len(self.pending))
        dest[:n] = self.pending[:n]
        self.pending = self.pending[n:]
        return n
