"""Hub-only GCS staging for an already-authorized same-run finish.

Copy bytes without downloading them. CRC32C checks transfer integrity, not
the SHA in the object name: nodes still verify SHA256 before use.
"""
from __future__ import annotations

import base64
import re
from threading import BoundedSemaphore
from time import monotonic

from .blobs import SHA_RE

MAX_FILES = 128
# Even an interrupted copy must never populate a normal agent's upload cache.
_AGENT_PREFIX = re.compile(r"blobs/[0-9a-f]{16}/")
_FINISH_PREFIX = re.compile(r"blobs/finish/[0-9a-f]{64}/")
_SLOTS = BoundedSemaphore(4)  # process-wide; one outstanding RPC per batch
_BATCH_SECONDS = 90
_RPC_SECONDS = 15
_REWRITE_STEPS = 32


class CopyError(RuntimeError):
    """Staging not confirmed. Never include storage paths or SDK messages."""


def _timeout(deadline: float) -> float:
    left = deadline - monotonic()
    if left <= 0:
        raise CopyError("copy deadline reached")
    return min(_RPC_SECONDS, left)


def _identity(blob, name: str, size: int) -> tuple[int, str]:
    generation, crc = blob.generation, blob.crc32c
    if (blob.name != name or type(blob.size) is not int or blob.size != size
            or type(generation) is not int or generation <= 0
            or not isinstance(crc, str) or len(crc) != 8):
        raise CopyError("invalid object metadata")
    raw = base64.b64decode(crc, validate=True)
    if len(raw) != 4 or base64.b64encode(raw).decode() != crc:
        raise CopyError("invalid checksum")
    return generation, crc


def _copy(bucket, src: str, dst: str, size: int, deadline: float) -> bool:
    source = bucket.get_blob(src, timeout=_timeout(deadline), retry=None)
    if source is None:
        if bucket.get_blob(dst, timeout=_timeout(deadline), retry=None) is not None:
            raise CopyError("unverifiable destination")
        return False
    generation, crc = _identity(source, src, size)
    existing = bucket.get_blob(dst, timeout=_timeout(deadline), retry=None)
    if existing is not None:
        if _identity(existing, dst, size)[1] != crc:
            raise CopyError("destination mismatch")
        return False

    # get_blob populated source.generation (sourceGeneration in the SDK).
    # Repeat both preconditions on *every* continuation; never race a PUT.
    target = bucket.blob(dst)
    token, previous = None, 0
    for _ in range(_REWRITE_STEPS):
        token, written, total = target.rewrite(
            source, token=token, if_source_generation_match=generation,
            if_generation_match=0, timeout=_timeout(deadline), retry=None)
        if (type(total) is not int or total != size or type(written) is not int
                or not previous <= written <= size):
            raise CopyError("invalid copy progress")
        if token is None:  # rewrite populated the target from this write's receipt
            if written != size or _identity(target, dst, size)[1] != crc:
                raise CopyError("copy verification failed")
            return True
        if not isinstance(token, str) or not token:
            raise CopyError("invalid copy continuation")
        previous = written
    raise CopyError("copy continuation limit reached")


def copy_files(bucket, source_prefix: str, target_prefix: str, files: dict[str, int]) -> int:
    """Return newly confirmed writes, excluding matching replays and absent files.

    Abort on errors, including ambiguous writes. No background work, retries,
    overwrites or cleanup; a later call rechecks any completed objects.
    """
    if (not isinstance(source_prefix, str) or not _AGENT_PREFIX.fullmatch(source_prefix)
            or not isinstance(target_prefix, str) or not _FINISH_PREFIX.fullmatch(target_prefix)
            or not isinstance(files, dict) or len(files) > MAX_FILES):
        raise CopyError("invalid copy request")
    items = list(files.items())
    if any(not isinstance(sha, str) or not SHA_RE.fullmatch(sha)
           or type(size) is not int or size < 0 for sha, size in items):
        raise CopyError("invalid copy file")
    deadline = monotonic() + _BATCH_SECONDS  # queueing and every RPC share one budget
    if not _SLOTS.acquire(timeout=_BATCH_SECONDS):
        raise CopyError("copy capacity exhausted")
    try:
        return sum(_copy(bucket, source_prefix + sha, target_prefix + sha, size, deadline)
                   for sha, size in sorted(items, key=lambda pair: -pair[1]))
    except CopyError:
        raise
    except Exception:
        raise CopyError("storage copy failed") from None
    finally:
        _SLOTS.release()
