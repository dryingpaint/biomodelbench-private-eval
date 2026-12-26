"""Append-only, hash-chained audit log (state/audit.jsonl).

Every run, export, alert, approval and stop/resume is recorded. Each line
carries the hash of the previous line, so `bmb-eval audit verify` detects
edits or deletions.
"""
from __future__ import annotations

import contextlib
import fcntl
import hashlib
import json
import threading
import time
from pathlib import Path

_lock = threading.Lock()
GENESIS = "0" * 64


def _digest(prev: str, body: dict) -> str:
    return hashlib.sha256((prev + json.dumps(body, sort_keys=True)).encode()).hexdigest()


def _last_hash(path: Path) -> tuple[str, int]:
    """The last entry's hash, and how many bytes of a cut-off last entry were set aside.

    A write cut off part-way (a full disk on 2026-11-03) left a last line that wasn't JSON,
    and every start then crashed reading it, for hours. That tail is moved to
    audit.jsonl.partial-<time> and the file truncated after the last whole entry, so the
    chain goes on from there (`verify` still checks every kept line)."""
    if not path.exists() or path.stat().st_size == 0:
        return GENESIS, 0
    with path.open("rb+") as f:
        f.seek(0, 2)
        size = f.tell()
        # Read back until the last entry is whole: an entry can be longer than any fixed window
        # (an `approved` fingerprint of ~130 tasks passed 64 KiB on 2026-11-19, and every
        # record() after it then failed as if the line had been edited).
        window = 65536
        while True:
            start = max(0, size - window)
            f.seek(start)
            tail = f.read()
            lines = tail.splitlines(keepends=True)
            if start == 0 or len(lines) > 1:
                break
            window *= 4
        last = lines[-1] if lines else b""
        try:
            return json.loads(last)["hash"], 0
        except (ValueError, KeyError, TypeError):
            pass
        if last.endswith(b"\n"):
            # A whole line that isn't an entry: an edit, not a cut-off write. Leave it to verify.
            raise ValueError(f"{path}: its last line isn't an audit entry")
        (path.parent / f"{path.name}.partial-{int(time.time())}").write_bytes(last)
        f.truncate(size - len(last))
    return _last_hash(path)[0], len(last)


@contextlib.contextmanager
def _only_writer(state_dir: Path):
    """One entry at a time, across this node's processes too (two workers during a reload, or
    a command beside the service): two entries after one `prev` would break the chain."""
    with _lock, (state_dir / "audit.lock").open("a") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        yield


def record(state_dir: Path, event: str, **fields) -> dict:
    path = state_dir / "audit.jsonl"
    with _only_writer(state_dir):
        prev, dropped = _last_hash(path)
        if dropped:
            body = {"ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    "event": "audit_tail_repaired", "bytes_set_aside": dropped}
            with path.open("a") as f:
                f.write(json.dumps({**body, "prev": prev, "hash": _digest(prev, body)}) + "\n")
            prev = _digest(prev, body)
        body = {"ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "event": event, **fields}
        line = {**body, "prev": prev, "hash": _digest(prev, body)}
        with path.open("a") as f:
            f.write(json.dumps(line) + "\n")
    return line


def verify(state_dir: Path) -> tuple[bool, int, str]:
    path = state_dir / "audit.jsonl"
    if not path.exists():
        return True, 0, "empty"
    prev = GENESIS
    n = 0
    for n, raw in enumerate(path.read_text().splitlines(), 1):
        line = json.loads(raw)
        body = {k: v for k, v in line.items() if k not in ("prev", "hash")}
        if line["prev"] != prev or line["hash"] != _digest(prev, body):
            return False, n, f"chain broken at line {n}"
        prev = line["hash"]
    return True, n, "ok"
