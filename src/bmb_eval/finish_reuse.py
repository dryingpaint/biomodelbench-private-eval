"""Operator-only staging for a fresh sibling of a frozen finish candidate.

No aliases, grants or new submission states. The ordinary authenticated upload
and commit still decide what is missing, who owns it and what can be queued.
"""
from __future__ import annotations

import json
import re
import secrets

from .blobs import check_manifest, manifest_id
from .finish_copy import MAX_FILES


class Refused(ValueError):
    pass


def _require(ok):
    if not ok:
        raise Refused("invalid finish transfer")


def _index(manifest, limit):
    files = check_manifest(manifest, limit)
    result = {}
    sizes = {}
    for f in files:
        path, sha, size = f["path"], f["sha256"], f["size"]
        _require(isinstance(path, str) and isinstance(sha, str) and type(size) is int
                 and sizes.setdefault(sha, size) == size and re.fullmatch("[0-9a-f]{64}", sha))
        result[path] = (sha, size, f.get("executable", False))
    return result


def _shared(source, target, limit):
    old, new = _index(source, limit), _index(target, limit)
    common = {}
    for path in old.keys() | new.keys():
        if old.get(path) != new.get(path):
            # Packaging may change the Python ABI, never the executable or weights.
            _require(re.fullmatch(r"wheels/[^/]+\.whl", path))
            continue
        sha, size, _ = old[path]
        if size >= 1 << 20:
            common[sha] = size
    # Small files and the tail of unusually large plans use ordinary PUTs.
    return dict(sorted(common.items(), key=lambda kv: (-kv[1], kv[0]))[:MAX_FILES])


def authorize(db, body: dict) -> tuple[str, str, str, bool]:
    """One SQLite snapshot. Never hold this transaction over storage I/O."""
    _require(isinstance(body, dict) and set(body) == {
        "source_id", "source_key", "target_key", "route", "manifest"})
    sid, route = body["source_id"], body["route"]
    _require(isinstance(sid, str) and re.fullmatch(r"[\w-]{1,128}", sid, re.ASCII)
             and isinstance(route, str) and re.fullmatch(r"[\w-][\w.-]{0,63}", route, re.ASCII))
    for key in ("source_key", "target_key"):
        _require(isinstance(body[key], str) and re.fullmatch("[0-9a-f]{64}", body[key]))
    rows = db.execute("SELECT agent, kind, manifest_id, task, split, status, group_id FROM submissions "
                      "WHERE (id=? AND group_id IS NULL) OR group_id=?", (sid, sid)).fetchall()
    _require(rows)
    _require(len({r[6] for r in rows}) == 1 and len({r[3] for r in rows}) == len(rows))
    source, kind, mid = rows[0][:3]
    _require(re.fullmatch(r"[\w-][\w.-]*/[\w-][\w.-]*:score", source, re.ASCII))
    _require(all(row[:3] == (source, kind, mid) and row[4:6] == ("validation", "registered")
                 for row in rows))
    target = f"{source.removesuffix(':score')}/{route}:score"
    _require(len(target) <= 128 and kind in ("agent", "baseline"))
    for name, key in ((source, "source_key"), (target, "target_key")):
        row = db.execute("SELECT token_sha256, eval_budget, kind FROM agents WHERE name=?",
                         (name,)).fetchone()
        _require(row and row[1:] == (1, kind) and secrets.compare_digest(row[0], body[key]))
    family = db.execute("SELECT tasks FROM families WHERE name=?", (route,)).fetchone()
    tasks = set(json.loads(family[0]) if family else [route])
    enrolled = {r[0] for r in db.execute("SELECT task FROM node_tasks")}
    _require(tasks & enrolled and not tasks.intersection(row[3] for row in rows))
    # An interrupted validation upload may have left a plan but no receipt.
    # Never copy into an account with an existing plan. Permit only an
    # identical, uncommitted validation to continue via ordinary uploads.
    existing = db.execute("SELECT DISTINCT task, status, split, manifest_id, kind "
                          "FROM submissions WHERE agent=?", (target,)).fetchall()
    if existing:
        expected = manifest_id(body["manifest"])
        _require(set(existing) == {(t, "uploading", "validation", expected, kind)
                                   for t in tasks & enrolled})
    return source, target, mid, bool(existing)


def stage(store, blobs, body: dict, limit: int) -> int:
    with store.tx() as db:
        grant = authorize(db, body)
    source, target, mid, has_plan = grant
    original = store.manifest(mid)
    _require(manifest_id(original) == mid)
    files = _shared(original, body["manifest"], limit)
    if has_plan or not files or not hasattr(blobs, "seed"):
        return 0
    copied = blobs.seed(source, target, files)
    # Never report success if an identity changed or a new submission appeared.
    with store.tx() as db:
        _require(authorize(db, body) == grant)
    return copied
