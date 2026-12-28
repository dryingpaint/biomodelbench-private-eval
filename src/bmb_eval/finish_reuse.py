"""Isolated, operator-only staging for siblings of a frozen finish candidate.

Storage is never addressed by a sibling's account name. Only a successful
post-copy transaction publishes an exact binding. Each plan pins its own
submission; an already queued job keeps that storage even after key rotation.
"""
from __future__ import annotations

import hashlib
import json
import re
import secrets
from dataclasses import dataclass

from .blobs import check_manifest, manifest_id
from .finish_copy import MAX_FILES


class Refused(ValueError):
    pass


class Committed(Exception):
    """A concurrent commit of this same pinned submission won."""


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


@dataclass(frozen=True)
class Scope:
    """A typed object owner; no string agent name can select this prefix."""
    digest: str


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _key(target):
    return "finish-scope:" + target


def _enrollments(db, tasks):
    # A retired task ID can be re-used. Its primary enrollment is stable
    # across ordinary upgrades and secondary workers, not across retirement.
    wanted = set(tasks)
    return _digest([(t, code) for t, code in db.execute(
        "SELECT task, code FROM enrollments WHERE extra=0 AND (used_by IS NULL OR used_by<>'revoked') "
        "ORDER BY task, code") if t in wanted])


def eligible(agent):
    return agent.endswith(":score") and agent.count("/") == 2


def _binding(db, target):
    if eligible(target):
        row = db.execute("SELECT value FROM settings WHERE key=?", (_key(target),)).fetchone()
        if row:
            return json.loads(row[0])
    return None


def pin_source(db, sid, agent, key, mid, tasks, family, kind):
    """Bind a new primary candidate at plan time. Older ones never confer access."""
    if key and re.fullmatch(r"[\w-][\w.-]*/[\w-][\w.-]*:score", agent, re.ASCII):
        account = db.execute("SELECT token_sha256, eval_budget, kind FROM agents WHERE name=?",
                             (agent,)).fetchone()
        if account and account[1:] == (1, kind):
            _require(secrets.compare_digest(account[0], key))
            fingerprint = _digest([agent, key, mid, sorted(tasks), family, kind])
            db.execute("INSERT INTO settings VALUES (?,?)",
                       ("finish-source:" + sid, json.dumps(fingerprint)))


def _grant(db, sid, route, target_mid):
    """Derive the complete storage identity inside a single SQLite snapshot."""
    _require(isinstance(sid, str) and re.fullmatch(r"[\w-]{1,128}", sid, re.ASCII)
             and isinstance(route, str) and re.fullmatch(r"[\w-][\w.-]{0,63}", route, re.ASCII))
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
    keys = []
    for name in (source, target):
        row = db.execute("SELECT token_sha256, eval_budget, kind FROM agents WHERE name=?",
                         (name,)).fetchone()
        _require(row and row[1:] == (1, kind))
        keys.append(row[0])
    principals = sorted(r[3] for r in rows)
    proof = db.execute("SELECT value FROM settings WHERE key=?", ("finish-source:" + sid,)).fetchone()
    if proof:
        _require(json.loads(proof[0]) == _digest([source, keys[0], mid, principals, rows[0][6] is not None, kind]))
    family = db.execute("SELECT tasks FROM families WHERE name=?", (route,)).fetchone()
    configured = json.loads(family[0]) if family else [route]
    _require(isinstance(configured, list) and all(isinstance(t, str) and t for t in configured)
             and len(set(configured)) == len(configured))
    enrolled = {r[0] for r in db.execute("SELECT task FROM node_tasks")}
    tasks = sorted(set(configured) & enrolled)
    _require(tasks and not set(configured).intersection(row[3] for row in rows))
    return {"source": source, "source_id": sid, "source_mid": mid, "source_members": principals,
            "source_pinned": bool(proof),
            "enrollments": _enrollments(db, tasks),
            "target": target, "kind": kind, "mid": target_mid, "route": route, "keys": _digest(keys),
            "family": bool(family), "configured": sorted(configured), "tasks": tasks}


def authorize(db, body: dict):
    _require(isinstance(body, dict) and set(body) == {
        "source_id", "source_key", "target_key", "route", "manifest"})
    keys = [body[k] for k in ("source_key", "target_key")]
    _require(all(isinstance(k, str) and re.fullmatch("[0-9a-f]{64}", k) for k in keys))
    grant = _grant(db, body["source_id"], body["route"], manifest_id(body["manifest"]))
    _require(secrets.compare_digest(grant["keys"], _digest(keys)))
    target = grant["target"]
    bound = _binding(db, target)
    _require(bound is None or bound["grant"] == grant)
    # An interrupted validation upload may have left a plan but no receipt.
    # Never copy into an account with an existing plan. Permit only an
    # identical, uncommitted validation to continue via ordinary uploads.
    existing = db.execute("SELECT DISTINCT task, status, split, manifest_id, kind "
                          "FROM submissions WHERE agent=?", (target,)).fetchall()
    if existing:
        _require(set(existing) == {(t, "uploading", "validation", grant["mid"], grant["kind"])
                                   for t in grant["tasks"]})
    return grant, bool(existing)


def stage(store, blobs, body: dict, limit: int, operator_key: str) -> int:
    with store.tx() as db:
        grant, has_plan = authorize(db, body)
    mid = grant["source_mid"]
    original = store.manifest(mid)
    _require(manifest_id(original) == mid)
    files = _shared(original, body["manifest"], limit)
    if has_plan or not files or not grant["source_pinned"] or not hasattr(blobs, "seed"):
        return 0
    copied = blobs.seed(grant["source"], Scope(_digest(grant)), files)
    # An interrupted/invalidated copy has no binding and is invisible even
    # to a legacy Hub. A concurrent ordinary plan wins, never switches owners.
    with store.tx() as db:
        operator = db.execute("SELECT value FROM settings WHERE key='operator'").fetchone()
        _require(operator and secrets.compare_digest(json.loads(operator[0])["token_sha256"], operator_key))
        _require(authorize(db, body) == (grant, False))
        db.execute("INSERT OR IGNORE INTO settings VALUES (?,?)",
                   (_key(grant["target"]), json.dumps({"grant": grant, "plans": {}})))
    return copied


def _check(db, binding, agent, key, mid):
    g = binding["grant"]
    row = db.execute("SELECT token_sha256 FROM agents WHERE name=?", (agent,)).fetchone()
    _require(row and secrets.compare_digest(row[0], key) and g["target"] == agent
             and _grant(db, g["source_id"], g["route"], mid) == g)
    return g


def for_plan(db, agent, key, mid, route, tasks, family, *, pin=None):
    """Check both before signing and atomically with the submission insert."""
    binding = _binding(db, agent)
    if binding is None:
        return agent
    g = _check(db, binding, agent, key, mid)
    _require(route == g["route"] and sorted(tasks) == g["tasks"] and family == g["family"])
    if pin is not None:
        sid, kind, final = pin
        _require(g["kind"] == kind)
        binding["plans"][sid] = final
        db.execute("UPDATE settings SET value=? WHERE key=?", (json.dumps(binding), _key(agent)))
    return Scope(_digest(g))


def for_commit(db, agent, key, sid, mid, status):
    """Only the pinned group, never a same-named account or single child."""
    binding = _binding(db, agent)
    if binding is None:
        return agent
    g = _check(db, binding, agent, key, mid)
    _require(binding["plans"].get(sid) is (status == "uploading_final"))
    rows = db.execute("SELECT id, group_id, task, agent, manifest_id, status, kind, split "
                      "FROM submissions WHERE id=? OR group_id=?", (sid, sid)).fetchall()
    expected = {((f"{sid}-{t}" if g["family"] else sid), (sid if g["family"] else None), t,
                 agent, mid, status, g["kind"], "validation") for t in g["tasks"]}
    if set(rows) != expected:
        # A retry can overlap the first commit, even during a storage listing.
        # Only acknowledge exactly the same job, never another attempt or a subset.
        _require({(*r[:5], status, *r[6:]) for r in rows} == expected and len(rows) == len(expected))
        states = {r[5] for r in rows}
        if status == "uploading_final":
            _require(states == {"registered"})
            raise Committed("registered")
        _require(states <= {"queued", "assigned", "done"})
        raise Committed("done" if states == {"done"} else "pending")
    return Scope(_digest(g))


def check_final(db, agent, sid, task, mid, kind):
    """A completed validation can outlive retirement of its original provider."""
    binding = _binding(db, agent)
    if not binding:
        return
    g = binding["grant"]
    group = sid.removesuffix("-" + task) if g["family"] else sid
    if (g["target"] != agent or task not in g["tasks"] or g["mid"] != mid or g["kind"] != kind
            or group not in binding["plans"] or _enrollments(db, g["tasks"]) != g["enrollments"]
            or not db.execute("SELECT 1 FROM submissions WHERE id=? AND agent=? AND task=? AND manifest_id=? "
                              "AND split='validation' AND status NOT IN ('uploading','uploading_final')",
                              (sid, agent, task, mid)).fetchone()):
        raise KeyError("no current committed finish")


def for_job(store, agent, mid, job=None):
    """Use committed pins even after rotation. Only claim-time signing
    hands out URLs; asynchronous pre-signing can only populate a cache."""
    if not eligible(agent):
        return agent
    binding = store.setting(_key(agent))
    if not binding:
        return agent
    g = binding["grant"]
    if g["target"] != agent or g["mid"] != mid:
        return agent
    if job is not None:
        sid, task, kind, split = job
        if split == "test":
            sid, changed = re.subn(r"-final[1-9][0-9]*$", "", sid)
            if not changed:
                return agent
        elif split != "validation":
            return agent
        if g["family"]:
            if not sid.endswith("-" + task):
                return agent
            sid = sid.removesuffix("-" + task)
        if task not in g["tasks"] or kind != g["kind"] or sid not in binding["plans"]:
            return agent
    return Scope(_digest(g))
