"""Hub fencing for one Enable enrollment. No launch, attestation or quota authority.

A poll reserves one SID. Signing is outside SQLite; exactly one signer can commit
a handout, *before* writing the HTTP response. An uncertain handout stays held.
Only the matching result transaction frees the lane. Retain completed bindings
so that a lost acknowledgement never forces a second evaluation.
"""
from __future__ import annotations

import functools
import hashlib
import json
import re
import sqlite3
from dataclasses import dataclass

from . import enable_once, enable_pool_config, enable_shared as e, scorer_drain
from .contract import Contract, gate_metrics
from .enable_pool_config import SETTING, validate as validate_config
from .errors import EvalError

LANE = "X-BMB-Enable-Lane"
BOOT = "X-BMB-Enable-Boot"
POLL = "X-BMB-Enable-Poll"
CONFIG = "X-BMB-Enable-Config"
BUSY = "X-BMB-Enable-Busy"
HEADERS = (LANE, BOOT, POLL, CONFIG)

SCHEMA = """
CREATE TABLE IF NOT EXISTS enable_lane_claims (
    sid TEXT PRIMARY KEY NOT NULL,
    generation TEXT NOT NULL,
    lane INTEGER NOT NULL CHECK(lane BETWEEN 0 AND 4),
    boot TEXT NOT NULL,
    poll TEXT NOT NULL,
    config_sha256 TEXT NOT NULL,
    job_sha256 TEXT NOT NULL,
    handed INTEGER NOT NULL DEFAULT 0 CHECK(handed IN (0, 1)),
    receipt TEXT CHECK(receipt IS NULL OR handed=1),
    UNIQUE(generation, poll));
CREATE UNIQUE INDEX IF NOT EXISTS enable_live_lane ON enable_lane_claims(lane)
    WHERE receipt IS NULL;
CREATE TABLE IF NOT EXISTS enable_lane_hello (
    lane INTEGER PRIMARY KEY,
    config_sha256 TEXT NOT NULL,
    seen REAL NOT NULL,
    accepting INTEGER NOT NULL);
"""


class Conflict(ValueError):
    """Hold for reconciliation. Never expose the conflicting record."""


class RetryPoll(Exception):
    """The handout did not occur. Keep the poll identity across an intake pause."""


def _require(ok):
    if not ok:
        raise Conflict()


def guarded(fn):
    @functools.wraps(fn)
    def call(handler, *args, **kwargs):
        try:
            return fn(handler, *args, **kwargs)
        except RetryPoll:
            return handler._err(503, "poll_deferred", "Retry the original poll.")
        except Conflict:
            return handler._err(409, "lane_conflict", "Reconcile the original Enable dispatch.")
    return call


def digest(obj):
    try:
        text = json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (ValueError, TypeError, RecursionError):
        raise Conflict() from None
    return hashlib.sha256(text.encode()).hexdigest()


def _loads(data):
    def unique(pairs):
        obj = dict(pairs)
        _require(len(obj) == len(pairs))
        return obj

    try:
        obj = json.loads(data, object_pairs_hook=unique)
        digest(obj)  # JSON's NaN, Infinity and overflowing exponents aren't wire values.
        return obj
    except (ValueError, TypeError, RecursionError):
        raise Conflict() from None


def read_body(handler, cap):
    lengths = handler.headers.get_all("Content-Length", [])
    _require(not handler.headers.get_all("Transfer-Encoding") and len(lengths) == 1)
    _require(re.fullmatch("[1-9][0-9]{0,7}", lengths[0]) and int(lengths[0]) <= cap)
    raw = handler.rfile.read(int(lengths[0]))
    _require(len(raw) == int(lengths[0]))
    body = _loads(raw)
    _require(type(body) is dict)
    return body


def _config(db):
    row = db.execute("SELECT value FROM settings WHERE key=?", (SETTING,)).fetchone()
    if not row:
        return None
    try:
        cfg = validate_config(_loads(row[0]))
    except ValueError:
        raise Conflict() from None
    gen = db.execute("SELECT value FROM settings WHERE key=?",
                     (scorer_drain.GENERATION + e.NODE,)).fetchone()
    _require(gen and _loads(gen[0]) == cfg["generation"])
    return cfg


@dataclass(frozen=True)
class Route:
    generation: str
    lane: int
    boot: str
    poll: str | None
    config_sha256: str


def identify(db, headers, *, poll):
    cfg = _config(db)
    if cfg is None:
        _require(not any(headers.get_all(key) for key in HEADERS))
        # A one-lane rollback still uses a new pool plan. Removing the marker
        # is not a valid way to retire existing dispatch history.
        _require(not scorer_drain._pool_history(db))
        return None
    _require(headers.get_all(scorer_drain.HEADER) == [cfg["generation"]])
    fingerprint = digest(cfg)
    _require(headers.get_all(CONFIG) == [fingerprint])
    lanes = headers.get_all(LANE, [])
    _require(len(lanes) == 1 and re.fullmatch("[0-4]", lanes[0]))
    lane = int(lanes[0])
    _require(lane < cfg["slots"] and headers.get_all(BOOT) == [cfg["boots"][lane]])
    polls = headers.get_all(POLL, [])
    if poll:
        _require(len(polls) == 1 and re.fullmatch("[a-f0-9]{32}", polls[0]))
    else:
        _require(not polls)
    return Route(cfg["generation"], lane, cfg["boots"][lane], polls[0] if poll else None,
                 fingerprint)


def _current(db, route):
    cfg = _config(db)
    _require(cfg and digest(cfg) == route.config_sha256 and route.generation == cfg["generation"]
             and type(route.lane) is int and 0 <= route.lane < cfg["slots"]
             and route.boot == cfg["boots"][route.lane])
    _require(not db.execute(
        "SELECT 1 FROM enable_lane_claims WHERE generation=? AND config_sha256<>? LIMIT 1",
        (route.generation, route.config_sha256)).fetchone())
    owners = db.execute(
        "SELECT node_id,task,contract FROM node_tasks WHERE node_id=? OR task=?",
        (e.NODE, e.TASK)).fetchall()
    _require(len(owners) == 1 and owners[0][:2] == (e.NODE, e.TASK)
             and digest(_loads(owners[0][2])) == enable_once.CONTRACT)
    return cfg


def _roster(db, cfg):
    """Validate retired identities before reserving or signing a new job.

    Do not place this gate on result delivery: a worker already handed a
    job must still be able to settle its exact receipt under the active plan.
    """
    try:
        history = [entry["plan"] for entry in scorer_drain._retired_plans(db)]
        plans = history + ([cfg] if cfg else [])
        if plans:
            _require(cfg)
            enable_pool_config.lineage(plans)
        owners = {plan["generation"]: (digest(plan), plan["boots"]) for plan in plans}
        for generation, fingerprint, lane, boot in db.execute(
            "SELECT DISTINCT generation,config_sha256,lane,boot FROM enable_lane_claims"
        ):
            signed, boots = owners[generation]
            _require(type(lane) is int and 0 <= lane < len(boots)
                     and fingerprint == signed and boot == boots[lane])
    except (KeyError, TypeError, ValueError, RecursionError, sqlite3.Error):
        raise Conflict() from None


def _ready(db, route):
    cfg = _current(db, route)
    _roster(db, cfg)
    _require(scorer_drain._valid_ticket(route.poll))
    if not scorer_drain.renewal_open(db, cfg):
        return False
    if db.execute("SELECT 1 FROM settings WHERE key IN (?,?,?,?,?)",
                  (scorer_drain.NODE + e.NODE, scorer_drain.TASK + e.TASK,
                   enable_once.LEASE, scorer_drain.UPLOAD, scorer_drain.NOTIFIED)).fetchone():
        return False
    mode = db.execute("SELECT value FROM settings WHERE key=?", (e.SETTING,)).fetchone()
    if not mode or digest(_loads(mode[0])) != digest(e.ACTIVE):
        return False
    for key, expected in ((e.HISTORY, e.INTAKE), ("sealed_isolation:" + e.NODE, e.ISOLATION),
                          ("sealed_network", enable_once.NETWORK)):
        row = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        _require(row and digest(_loads(row[0])) == digest(expected))
    enrolled = db.execute(
        "SELECT version, files, task, used_by, extra FROM enrollments WHERE task=? OR used_by=?",
        (e.TASK, e.NODE)).fetchall()
    _require(len(enrolled) == 1 and enrolled[0][0] == 7
             and enrolled[0][2:] == (e.TASK, e.NODE, 0)
             and isinstance(_loads(enrolled[0][1]), dict)
             and e.reviewed_enrollment([enrolled[0][:2]]))
    node = db.execute("SELECT confidential FROM nodes WHERE id=?", (e.NODE,)).fetchone()
    _require(node and _loads(node[0]) == e.POINTERS)
    return cfg


def hello(db, route, body, now, online_s):
    """One shared inventory, never a per-VM signal to requeue or replace the contract."""
    _current(db, route)
    held = body.get("held")
    _require(isinstance(held, list) and all(
        isinstance(sid, str) and re.fullmatch(r"[\w-]{1,128}", sid) for sid in held))
    tasks = body.get("tasks", {})
    _require(tasks == {} or (isinstance(tasks, dict) and set(tasks) == {e.TASK}
                             and digest(tasks[e.TASK]) == enable_once.CONTRACT))
    _require(type(body.get("accepting", False)) is bool)
    accepts = bool(body.get("accepting") and not body.get("blocked") and not body.get("why"))
    db.execute(
        "INSERT INTO enable_lane_hello VALUES (?,?,?,?) ON CONFLICT(lane) DO UPDATE SET "
        "config_sha256=excluded.config_sha256,seen=excluded.seen,accepting=excluded.accepting "
        "WHERE config_sha256<>excluded.config_sha256 OR seen<excluded.seen "
        "OR (seen=excluded.seen AND excluded.accepting=0)",
        (route.lane, route.config_sha256, now, int(accepts)))
    # A delayed request from another lane cannot bring an expired heartbeat
    # back into the accepting set by moving the pool's clock backwards.
    available = db.execute(
        "SELECT 1 FROM enable_lane_hello WHERE config_sha256=? AND accepting=1 AND seen>="
        "(SELECT max(seen) FROM enable_lane_hello WHERE config_sha256=?)-?",
        (route.config_sha256, route.config_sha256, online_s)).fetchone()
    db.execute("UPDATE nodes SET accepting=?,blocked=NULL WHERE id=?", (int(bool(available)), e.NODE))


_JOB = "s.id,s.task,s.agent,s.manifest_id,s.split,s.kind,s.group_id,s.created,s.assigned"
_EXCLUSIVE = "(s.split='test' OR s.kind='baseline' OR substr(s.agent,-6)=':score')"
_ELIGIBLE = """s.task=? AND s.status='queued' AND s.node_id IS NULL AND s.assigned IS NULL
    AND s.result IS NULL AND s.agent NOT GLOB ? AND s.split IN ('validation','test')
    AND instr(s.agent,char(0))=0 AND s.kind IN ('agent','baseline')
    AND NOT EXISTS (SELECT 1 FROM enable_lane_claims prior WHERE prior.sid=s.id)"""


def _job(db, sid):
    row = db.execute("SELECT " + _JOB + ",s.node_id,s.status,s.result "
                     "FROM submissions s WHERE s.id=?", (sid,)).fetchone()
    _require(row and row[1] == e.TASK and row[9] == e.NODE and row[8] is not None
             and re.fullmatch(r"[\w-]{1,128}", row[0], re.ASCII)
             and row[2].strip() and "\x00" not in row[2] and not row[2].startswith(enable_once.PREFIX)
             and re.fullmatch("[a-f0-9]{64}", row[3])
             and row[4] in ("validation", "test") and row[5] in ("agent", "baseline"))
    return row[:9], row[10], row[11]


def _active(db, route, cfg):
    """A missing, unbound or stale reservation never constitutes spare capacity."""
    active = {}
    for sid, config, lane, job_hash, boot, generation in db.execute(
            "SELECT sid,config_sha256,lane,job_sha256,boot,generation FROM enable_lane_claims "
            "WHERE receipt IS NULL"):
        job, status, result = _job(db, sid)
        _require(config == route.config_sha256 and generation == route.generation
                 and type(lane) is int and 0 <= lane < cfg["slots"] and cfg["boots"][lane] == boot
                 and status == "assigned" and result is None
                 and digest(job) == job_hash)
        active[sid] = lane
    assigned = db.execute(
        "SELECT id FROM submissions WHERE (task=? OR node_id=?) AND (status='assigned' "
        "OR (status='queued' AND (assigned IS NOT NULL OR node_id IS NOT NULL)))",
        (e.TASK, e.NODE)).fetchall()
    _require(set(active) == {r[0] for r in assigned})
    return active


def busy(db, route):
    """Idle hint for the authenticated pool only. Never a retirement proof.

    A different VM may be between the Hub commit and provider reservation;
    the provider's inventory alone therefore cannot tell lane zero to exit.
    """
    cfg = _current(db, route)
    if db.execute(
        "SELECT 1 FROM enable_lane_claims WHERE receipt IS NULL UNION ALL "
        "SELECT 1 FROM submissions WHERE (task=? OR node_id=?) "
        "AND (status='assigned' OR (status='queued' AND (assigned IS NOT NULL "
        "OR node_id IS NOT NULL OR result IS NOT NULL))) LIMIT 1", (e.TASK, e.NODE)).fetchone():
        return True
    if not scorer_drain.renewal_open(db, cfg):
        return not scorer_drain.pool_parked(db) and scorer_drain.renewal_waiting(db, cfg)
    # A verified five-to-one drain parks untouched work for its successor.
    # Requiring the old fleet to consume that queue would deadlock the cut.
    queued = db.execute("SELECT 1 FROM submissions WHERE task=? AND status='queued' LIMIT 1",
                        (e.TASK,)).fetchone()
    return bool(queued) and not scorer_drain.pool_parked(db)


def claim(db, route, now, turns):
    """Reserve one job in the Hub's BEGIN IMMEDIATE transaction, before link signing."""
    cfg = _ready(db, route)
    prior = db.execute(
        "SELECT sid,lane,boot,config_sha256,handed FROM enable_lane_claims "
        "WHERE generation=? AND poll=?", (route.generation, route.poll)).fetchone()
    if prior:
        _require(prior[1:4] == (route.lane, route.boot, route.config_sha256))
        if prior[4]:
            return None
        if not cfg:
            raise RetryPoll()
    if not cfg:
        return None
    active = _active(db, route, cfg)
    if prior:
        # A signer that failed before the socket write may retry the SAME
        # reservation. finish_handout() still allows only one response.
        _require(active.get(prior[0]) == route.lane)
        return _job(db, prior[0])[0]
    if route.lane in active.values():
        return None
    if db.execute("SELECT 1 FROM submissions s WHERE s.task=? AND s.status='assigned' AND "
                  + _EXCLUSIVE, (e.TASK,)).fetchone():
        return None
    params = (e.TASK, enable_once.PREFIX + "*")
    exclusive = db.execute("SELECT 1 FROM submissions s WHERE " + _ELIGIBLE
                           + " AND " + _EXCLUSIVE + " LIMIT 1", params).fetchone()
    if exclusive and (route.lane != 0 or active):
        return None  # Drain all previously committed validations before one exclusive handout.
    where = _ELIGIBLE + (" AND " if exclusive else " AND NOT ") + _EXCLUSIVE
    row = db.execute(
        "UPDATE submissions SET status='assigned',node_id=?,assigned=? WHERE id=("
        "SELECT s.id FROM submissions s JOIN node_tasks t ON t.task=s.task "
        "WHERE t.node_id=? AND " + where + turns + ",s.id LIMIT 1) RETURNING id",
        (e.NODE, now, e.NODE, *params)).fetchone()
    if not row:
        return None
    sid = row[0]
    job, status, result = _job(db, sid)
    _require(status == "assigned" and result is None)
    _require(db.execute(
        "INSERT INTO enable_lane_claims "
        "(sid,generation,lane,boot,poll,config_sha256,job_sha256) VALUES (?,?,?,?,?,?,?)",
        (sid, route.generation, route.lane, route.boot, route.poll,
         route.config_sha256, digest(job))).rowcount == 1)
    db.execute("UPDATE nodes SET last_seen=max(coalesce(last_seen,0),?) WHERE id=?", (now, e.NODE))
    return job


def finish_handout(db, route, job):
    """Commit publication once. A disconnected socket must not reopen the SID."""
    if not _ready(db, route):
        raise RetryPoll()
    current, status, result = _job(db, job[0])
    if current != job or status != "assigned" or result is not None:
        return False
    where = ("sid=? AND generation=? AND lane=? AND boot=? AND poll=? AND "
             "config_sha256=? AND job_sha256=? AND receipt IS NULL")
    owner = (job[0], route.generation, route.lane, route.boot, route.poll,
             route.config_sha256, digest(job))
    if db.execute("UPDATE enable_lane_claims SET handed=1 WHERE " + where + " AND handed=0",
                  owner).rowcount != 1:
        return False
    _require(db.execute("SELECT handed FROM enable_lane_claims WHERE " + where,
                        owner).fetchone() == (1,))
    return True


def _valid_result(db, job, body):
    sid, _, _, mid, split = job[:5]
    if split == "validation":
        return scorer_drain._enable_validation(body, sid, mid)
    if split != "test" or not isinstance(body, dict) or body.get("run_id") != sid:
        return False
    # Sealed finals can also be refused before opening the bundle. Preserve
    # that path without admitting a validation payload onto a test SID.
    identity = dict(task=e.TASK, split="test", node="sealed", bundle_sha256=mid, contract_version=7)
    if any(k in body and (type(body[k]) is not type(v) or body[k] != v)
           for k, v in identity.items()):
        return False
    if body.get("status") == "error":
        error = body.get("error")
        if isinstance(error, dict) and error.get("code") in (
                "no_test_split", "final_hardware_missing", "final_quota_exceeded"):
            return body == dict(run_id=sid, task=e.TASK, status="error",
                                error=EvalError(error["code"]).public())
        # Same approved public error codes/details; split was checked above.
        common = {key: value for key, value in body.items() if key != "split"}
        return scorer_drain._enable_validation(common, sid, mid)
    if body.get("status") != "ok" or body.get("split") != "test":
        return False
    # Recheck all declared final-only metrics against the pinned PUBLIC schema.
    # Never project these onto validation, even for another SID of the same model.
    row = db.execute("SELECT contract FROM node_tasks WHERE task=? AND node_id=?",
                     (e.TASK, e.NODE)).fetchone()
    try:
        schema = _loads(row[0])
        _require(digest(schema) == enable_once.CONTRACT)
        contract = Contract.from_dict(schema, public=True)
        metrics = body["metrics"]
        raw = json.dumps(metrics, allow_nan=False).encode()
        if digest(gate_metrics(contract, raw, split="test")) != digest(metrics):
            return False
        # Match the ledger's common envelope checks. Persist only the original
        # complete test body; this projection never leaves this call.
        check = dict(body, split="validation", metrics={k: metrics[k] for k in (
            "cell_rank_r", "cell_mae")})
        return scorer_drain._enable_validation(check, sid, mid)
    except (EvalError, ValueError, KeyError, TypeError, OverflowError):
        return False


def result(db, route, sid, body):
    """Commit result and receipt together. No generic ACK on a missing or changed job."""
    _current(db, route)
    job, status, stored = _job(db, sid)
    lookup = ("SELECT receipt FROM enable_lane_claims WHERE sid=? AND generation=? AND lane=? AND "
              "boot=? AND config_sha256=? AND job_sha256=? AND handed=1")
    owner = (sid, route.generation, route.lane, route.boot, route.config_sha256, digest(job))
    binding = db.execute(lookup, owner).fetchone()
    _require(binding and _valid_result(db, job, body))
    checksum = digest(body)
    if binding[0] is None:
        _require(status == "assigned" and stored is None)
        _require(scorer_drain.record_result(db, sid, e.NODE, body, pool_route=route))
        _require(db.execute(
            "UPDATE enable_lane_claims SET receipt=? WHERE sid=? AND receipt IS NULL",
            (checksum, sid)).rowcount == 1)
    else:
        _require(binding[0] == checksum)
    latest, state, persisted = _job(db, sid)
    _require(latest == job and state == "done" and digest(_loads(persisted)) == checksum)
    _require(db.execute(lookup, owner).fetchone() == (checksum,))
    return dict(ok=True, sid=sid, generation=route.generation, lane=route.lane, boot=route.boot,
                sha256=checksum)


def reconciled(db):
    """Cutover gate: a result without its matching committed dispatch is not a drain."""
    try:
        cfg = _config(db)
        _roster(db, cfg)
        _require(not db.execute(
            "SELECT 1 FROM submissions WHERE (task=? OR node_id=?) AND (status='assigned'"
            " OR (status='queued' AND (assigned IS NOT NULL OR node_id IS NOT NULL))) LIMIT 1",
            (e.TASK, e.NODE)).fetchone())
        for sid, generation, lane, boot, poll, config, job_hash, handed, receipt in db.execute(
            "SELECT sid,generation,lane,boot,poll,config_sha256,job_sha256,handed,receipt "
            "FROM enable_lane_claims"
        ):
            _require(handed == 1 and receipt and cfg)
            _require(all(scorer_drain._valid_ticket(key) for key in (generation, boot, poll)))
            _require(type(lane) is int and 0 <= lane <= 4 and re.fullmatch("[0-9a-f]{64}", config))
            if generation == cfg["generation"]:
                _require(config == digest(cfg) and lane < cfg["slots"] and boot == cfg["boots"][lane])
            job, status, stored = _job(db, sid)
            _require(status == "done" and digest(job) == job_hash)
            body = _loads(stored)
            _require(digest(body) == receipt and _valid_result(db, job, body))
        return True
    except (sqlite3.Error, ValueError, TypeError):
        return False
