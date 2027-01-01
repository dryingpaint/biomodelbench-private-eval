"""Enable v7: one encrypted provider Store shared by isolated single-GPU workers.

The old node object is *only* a drained, pinned seed. Never call SealedState.save
or _dek here: the latter would create a missing key. All new state lives in one
CAS object; a create-only bootstrap latch prevents reseeding and a small
encrypted commit fence binds each assigned GCS generation.
A torn pair, deletion or restore needs reconciliation, not another evaluation.
Trust boundary: authenticated GCS generations, retained version history and the
approved writer identity. Rewinding the entire provider account is out of scope.
"""

from __future__ import annotations

import base64
import hashlib
import json
import math
import os
import re
import secrets
import sqlite3
import threading
import time
from contextlib import closing

from . import confidential, enable_once, enable_pool_config, enable_shared as e, scorer_drain
from .blobs import manifest_id
from .errors import ERRORS, EvalError
from .store import SCHEMA, _day

_PREFIX = f"{confidential.PREFIX}/enable-pool-{e.NODE}/"
STATE = _PREFIX + "ledger.enc"
FENCE = _PREFIX + "commit.enc"
BOOTSTRAP = _PREFIX + "bootstrap.enc"
_KEY = f"{confidential.PREFIX}/state.dek.enc"
_MULTIPART_LIMIT = 8 << 20  # encrypted bytes, google-cloud-storage 3.17.1
_SPLITS = ("validation", "test")
_FINAL_POLICY = ("no_test_split", "final_quota_exceeded", "final_hardware_missing")
_SCHEMA = """
CREATE TABLE pool (
    plan TEXT NOT NULL, key_generation TEXT NOT NULL,
    bootstrap_generation TEXT NOT NULL, initial_plan TEXT NOT NULL
);
CREATE TABLE pool_slots (
    lane INTEGER PRIMARY KEY, session TEXT UNIQUE, sid TEXT UNIQUE
);
CREATE TABLE pool_closed (lane INTEGER PRIMARY KEY);
CREATE TABLE pool_settled (proof TEXT NOT NULL);
CREATE TABLE pool_claims (
    sid TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, bundle TEXT NOT NULL,
    split TEXT NOT NULL, lane INTEGER NOT NULL, session TEXT NOT NULL,
    generation TEXT NOT NULL, denied INTEGER NOT NULL, started INTEGER NOT NULL DEFAULT 0
);
"""


class LedgerError(ValueError):
    """Only fixed, data-independent errors may reach a caller."""

    def __init__(self):
        super().__init__("Enable provider ledger unavailable; hold and reconcile.")


class _Race(Exception):
    pass


def _require(condition):
    if not condition:
        raise LedgerError()


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _storage(call, *args, **kwargs):
    """Bound per-object throttling separately from genuine competing writes.

    Retries always retain the original generation precondition. Never treat
    a 429 as a successful write or retry an ambiguous 5xx unconditionally.
    """
    for attempt in range(7):
        try:
            return call(*args, **kwargs)
        except Exception as exc:
            if getattr(exc, "code", None) != 429 or attempt == 6:
                raise
            time.sleep(min(0.125 * 2**attempt, 1.25) + secrets.randbelow(240) / 1000)


def _sid(value):
    return type(value) is str and re.fullmatch(r"[\w-]{1,128}", value, re.ASCII) is not None


def _job(job):
    """Only stable assignment fields. Never persist a URL or an untrusted model file."""
    _require(type(job) is dict and _sid(job.get("submission_id")) and job.get("task") == e.TASK)
    _require(job.get("split") in _SPLITS and job.get("kind") in ("agent", "baseline"))
    _require(type(job.get("submitter")) is str and job["submitter"].strip()
             and "\x00" not in job["submitter"])
    _require(type(job.get("manifest")) is dict and job.get("bundle_id") == manifest_id(job["manifest"]))
    identity = [job[k] for k in ("submission_id", "task", "submitter", "split", "kind", "bundle_id")]
    return _sha(_json(identity + [job.get("group_id")]).encode())


def _validate_seed(db):
    # Do not synthesize columns or silently migrate pre-split history. Older
    # approved Stores lack the local worker's optional 'owner' column.
    with closing(sqlite3.connect(":memory:")) as reference:
        reference.executescript(SCHEMA)
        for column in ("split TEXT NOT NULL DEFAULT 'validation'",
                       "kind TEXT NOT NULL DEFAULT 'agent'", "owner TEXT"):
            reference.execute("ALTER TABLE submissions ADD COLUMN " + column)
        for table in ("submissions", "counters", "ladder"):
            sql = f"PRAGMA table_info({table})"
            expect = list(reference.execute(sql))
            actual = list(db.execute(sql))
            _require(actual == expect or (table == "submissions" and actual == expect[:-1]))
    _require(set(db.execute("SELECT name FROM sqlite_schema WHERE type='table'")) ==
             {("submissions",), ("counters",), ("ladder",)})
    _require(db.execute("SELECT 1 FROM submissions LIMIT 1").fetchone())
    for row in db.execute(
        "SELECT id,task,submitter,day,status,posted,finished,result,split,kind,created,release_at "
        "FROM submissions"
    ):
        sid, task, user, day, status, posted, end, result, split, kind, start, release = row
        _require(_sid(sid) and task == e.TASK and type(user) is str and user.strip() and "\x00" not in user)
        _require(status == "done" and posted == 1 and type(result) is str)
        _require(split in (*_SPLITS, "validation_refused", "test_refused"))
        _require(kind in ("agent", "baseline") and all(math.isfinite(t) for t in (start, end, release)))
        _require(day == _day(start))
        body = json.loads(result)
        _require(type(body) is dict and body.get("run_id") == sid and body.get("status") in ("ok", "error"))
        original = split.removesuffix("_refused")
        _require(body.get("task", e.TASK) == e.TASK and body.get("split", original) == original)
        _require(body["status"] != "ok" or split in _SPLITS)


def _open(db, raw):
    db.deserialize(raw)
    db.execute("PRAGMA trusted_schema=OFF")
    db.execute("PRAGMA temp_store=MEMORY")
    _require(db.execute("PRAGMA quick_check").fetchall() == [("ok",)])
    _require(not db.execute("SELECT 1 FROM sqlite_schema WHERE type IN ('trigger','view')").fetchone())


def _settled(db):
    """Bind posted charges and receipts (including the pre-pool seed) in order.

    Only the existing authenticated, generation-fenced snapshot is authority.
    This extra invariant catches accidental partial history changes *inside*
    that snapshot. It is not a substitute for independent retirement checks.
    """
    proof = hashlib.sha256()
    for row in db.execute(
        "SELECT s.*, p.* FROM submissions s LEFT JOIN pool_claims p ON p.sid=s.id "
        "WHERE s.posted=1 ORDER BY s.id"
    ):
        proof.update(_json(row).encode())
    return proof.hexdigest()


def _inventory(db, plan):
    """Only one owner per occupied slot, and one slot per undelivered job."""
    rows = db.execute("SELECT lane,session,sid FROM pool_slots ORDER BY lane").fetchall()
    _require([row[0] for row in rows] == list(range(plan["slots"])))
    closed = {lane for lane, in db.execute("SELECT lane FROM pool_closed")}
    _require(closed.issubset(range(plan["slots"])))
    held = {}
    for lane, session, sid in rows:
        if session is None:
            _require(sid is None)
            continue
        _require(lane not in closed and type(session) is str and re.fullmatch("[0-9a-f]{64}", session))
        if sid is not None:
            _require(_sid(sid))
            held[sid] = (lane, session)
    _require(not db.execute(
        "SELECT 1 FROM pool_claims p LEFT JOIN submissions s ON p.sid=s.id "
        "WHERE s.id IS NULL LIMIT 1"
    ).fetchone())
    for sid, lane, session, generation in db.execute(
        "SELECT s.id,p.lane,p.session,p.generation FROM submissions s "
        "LEFT JOIN pool_claims p ON p.sid=s.id WHERE s.posted=0"
    ):
        _require(generation == plan["generation"] and held.pop(sid, None) == (lane, session))
    _require(not held)


class Ledger:
    def __init__(self, sealed: confidential.SealedState, config: dict, lane: int, boot: str):
        self._plan = enable_pool_config.canonical(config)
        self._config = json.loads(self._plan)
        _require(type(lane) is int and 0 <= lane < config["slots"])
        _require(type(boot) is str and config["boots"][lane] == boot)
        _require(sealed.name == f"{confidential.PREFIX}/state-{e.NODE}.enc"
                 and sealed.aad == f"state:{e.NODE}" and sealed.key == e.POINTERS["KEY"]
                 and sealed.bucket.name == e.POINTERS["BUCKET"].removeprefix("gs://"))
        self._lane, self._sealed = lane, sealed
        self._bucket = sealed.bucket
        self._lock = threading.Lock()
        self._session = secrets.token_hex(32)
        self._pid = os.getpid()
        self._key = self._keygen = self._contract = self._marker = None
        self._closed = False
        self.aad = f"{sealed.aad}:pool-v1:{config['seed_generation']}:{config['seed_sha256']}"

    def bound_to(self, config, lane, boot) -> bool:
        """Check exact plan and lane identities without acquiring or mutating a session."""
        try:
            return (type(lane) is int and lane == self._lane and type(boot) is str
                    and boot == self._config["boots"][lane]
                    and enable_pool_config.canonical(config) == self._plan)
        except (ValueError, TypeError):
            return False

    def bind_contract(self, contract):
        """Pin the actual full final export schema (including final-only metrics)."""
        from .contract import Contract

        schema = _json(contract.public())
        _require(_sha(schema.encode()) == enable_once.CONTRACT)
        # Keep only an independent public schema. Later caller-side adjustments
        # must not widen the allowed final-only metric set or its precision.
        self._contract = Contract.from_dict(json.loads(schema), public=True)

    def _generation(self, name):
        blob = _storage(self._bucket.get_blob, name, retry=None)
        if blob is None:
            return 0
        _require(type(blob.generation) is int and blob.generation > 0)
        return blob.generation

    def _download(self, name, gen):
        _require(gen)
        try:
            # Use an unversioned reference: an archived generation must not
            # satisfy the precondition if the live object has moved on.
            return _storage(self._bucket.blob(name).download_as_bytes,
                            if_generation_match=gen, raw_download=True, retry=None)
        except Exception as exc:
            if getattr(exc, "code", None) == 412:
                raise _Race from None
            raise

    def _upload(self, name, data, expected):
        blob = self._bucket.blob(name)
        options = {}
        if len(data) > _MULTIPART_LIMIT:
            # On a resumable checksum disagreement the pinned SDK would
            # issue an unconditional delete. Supply the CRC32C to GCS
            # up front instead and verify every byte at the returned generation
            # before publishing a commit fence. Never delete any object.
            import google_crc32c

            crc = base64.b64encode(google_crc32c.Checksum(data).digest()).decode("ascii")
            options = dict(crc32c_checksum_value=crc, checksum=None)
        try:
            _storage(blob.upload_from_string, data, if_generation_match=expected, retry=None, **options)
        except Exception as exc:
            if getattr(exc, "code", None) == 412:
                raise _Race from None
            # Unknown ACK: only our exact randomized ciphertext can prove the
            # write happened. Never retry a stale write without its precondition.
            gen = self._generation(name)
            _require(gen and gen != expected and self._download(name, gen) == data)
            return gen
        _require(type(blob.generation) is int and blob.generation > 0 and blob.generation != expected)
        if options:
            _require(self._download(name, blob.generation) == data)
        return blob.generation

    def _pins(self):
        if self._marker is not None:
            _require(self._generation(BOOTSTRAP) == self._marker)
        _require(str(self._generation(self._sealed.name)) == self._config["seed_generation"])
        keygen = self._generation(_KEY)
        _require(keygen and self._keygen in (None, keygen))
        if self._key is None:
            _require(_sha(self._download(self._sealed.name, int(self._config["seed_generation"])))
                     == self._config["seed_sha256"])
            wrapped = self._download(_KEY, keygen)
            key = self._sealed.kms.decrypt(name=self._sealed.key, ciphertext=wrapped).plaintext
            _require(type(key) is bytes and len(key) == 32)
            self._key, self._keygen = key, keygen

    def _bootstrap(self, db):
        # A successor is never permission to create a missing ledger.
        enable_pool_config.lineage([self._config])
        # Versioning is enabled on the dedicated bucket. Even deletion of
        # both live objects must never select the old node ledger again.
        _require(not self._generation(BOOTSTRAP))
        _require(not _storage(lambda: any(self._bucket.list_blobs(
            prefix=_PREFIX, versions=True, max_results=1, retry=None))))
        seed = self._download(self._sealed.name, int(self._config["seed_generation"]))
        _require(_sha(seed) == self._config["seed_sha256"])
        _open(db, confidential.decrypt(self._key, seed, self._sealed.aad))
        _validate_seed(db)
        db.executescript(_SCHEMA)
        db.execute("INSERT INTO pool_settled VALUES (?)", (_settled(db),))
        self._pins()
        # Consume permission *before* creating the first mutable snapshot. A
        # crash here permanently blocks automatic bootstrap, including lane 0.
        first = _sha(self._plan.encode())
        marker = confidential.encrypt(self._key, _json([first, str(self._keygen)]).encode(),
                                      self.aad + ":bootstrap")
        self._marker = self._upload(BOOTSTRAP, marker, 0)
        db.execute("INSERT INTO pool VALUES(?,?,?,?)",
                   (self._plan, str(self._keygen), str(self._marker), first))
        self._slots(db)

    def _slots(self, db):
        db.executemany("INSERT INTO pool_slots(lane) VALUES(?)",
                       ((i,) for i in range(self._config["slots"])))

    def _load(self, db, gen, fence, initialize, *, observe=False):
        if not gen and not fence and initialize:
            self._bootstrap(db)
            return
        if not gen or not fence:
            if gen and not fence:
                raise _Race
            raise LedgerError()
        wire = self._download(STATE, gen)
        proof = confidential.decrypt(self._key, self._download(FENCE, fence), self.aad + ":commit")
        if proof != _json([gen, _sha(wire)]).encode():
            raise _Race  # second CAS may still be in flight
        _open(db, confidential.decrypt(self._key, wire, self.aad))
        [(plan, keygen, marker, first)] = db.execute(
            "SELECT plan,key_generation,bootstrap_generation,initial_plan FROM pool")
        _require(keygen == str(self._keygen))
        if self._marker is None:
            g = self._generation(BOOTSTRAP)
            _require(g and str(g) == marker)
            origin = confidential.decrypt(self._key, self._download(BOOTSTRAP, g),
                                          self.aad + ":bootstrap")
            _require(origin == _json([first, keygen]).encode())
            self._marker = g
        _require(str(self._marker) == marker)
        _require(db.execute("SELECT proof FROM pool_settled").fetchall() == [(_settled(db),)])
        old = enable_pool_config.validate(json.loads(plan))
        _require(enable_pool_config.canonical(old) == plan)
        _inventory(db, old)
        history = []
        if db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' "
                      "AND name='pool_retired'").fetchone():
            for index, raw in db.execute("SELECT epoch,plan FROM pool_retired ORDER BY epoch"):
                prior = json.loads(raw)
                _require(index == len(history) and enable_pool_config.canonical(prior) == raw)
                history.append(prior)
        enable_pool_config.lineage(history + [old])
        first_plan = history[0] if history else old
        _require(first == _sha(enable_pool_config.canonical(first_plan).encode()))
        if plan == self._plan and "parent_sha256" in old:
            _require(not db.execute("SELECT 1 FROM pool_closed WHERE lane=?", (self._lane,)).fetchone())
        if plan != self._plan:
            enable_pool_config.lineage(history + [old, self._config])
            _require(not db.execute("SELECT 1 FROM pool_slots WHERE session IS NOT NULL OR sid IS NOT NULL").fetchone())
            _require(not db.execute("SELECT 1 FROM submissions WHERE status!='done' OR posted!=1").fetchone())
            if self._config["slots"] == 5:
                _require(db.execute("SELECT lane FROM pool_closed ORDER BY lane").fetchall()
                         == [(i,) for i in range(5)])
            if observe:
                return False
            _require(initialize and self._lane == 0)
            db.execute("CREATE TABLE IF NOT EXISTS pool_retired "
                       "(epoch INTEGER PRIMARY KEY, plan TEXT NOT NULL UNIQUE)")
            db.execute("INSERT INTO pool_retired VALUES (?, ?)", (len(history), plan))
            db.execute("UPDATE pool SET plan=?", (self._plan,))
            db.execute("DELETE FROM pool_slots")
            db.execute("DELETE FROM pool_closed")
            self._slots(db)
        if observe:
            session, sid = self._slot(db)
            if session is not None or sid is not None:
                # _serve must be able to deliver a finished outbox before
                # check(). This does not transfer ownership of the session.
                _require(session is not None and sid is not None)
                _, owner, split, mid, denied, status, charged, raw, posted = self._record(db, sid)
                _require(owner == session and status == "done" and not posted)
                _require(self._gated(json.loads(raw), sid, mid, split, denied, charged == split) == raw)
        return True

    def _save(self, db, gen, fence):
        db.commit()
        wire = confidential.encrypt(self._key, db.serialize(), self.aad)
        self._pins()
        current = self._upload(STATE, wire, gen)
        # Another writer cannot build upon this snapshot until the fence
        # lands. If interrupted here the whole pool holds for reconciliation.
        proof = confidential.encrypt(self._key, _json([current, _sha(wire)]).encode(),
                                     self.aad + ":commit")
        self._upload(FENCE, proof, fence)
        self._pins()

    def _tx(self, action, *, initialize=False, retire=False, observe=False):
        with self._lock:
            _require(self._pid == os.getpid() and not self._closed)
            for attempt in range(18):
                try:
                    self._pins()
                    fence, gen = self._generation(FENCE), self._generation(STATE)
                    with closing(sqlite3.connect(":memory:")) as db:
                        if observe:
                            _require(not initialize and not retire and action is None)
                            return self._load(db, gen, fence, False, observe=True)
                        self._load(db, gen, fence, initialize)
                        value = action(db)
                        if db.total_changes:
                            self._save(db, gen, fence)
                        if retire:
                            self._closed = True
                        return value
                except _Race:
                    # Re-evaluate *everything* on a fresh snapshot, including
                    # identity, slot ownership, uniqueness, quota and old ACKs.
                    time.sleep(min(0.008 * (2 ** attempt), 0.4))
                except Exception:
                    raise LedgerError() from None
        raise LedgerError()

    def initialize(self):
        """Explicit bootstrap, fallback or parent-bound renewal; never a replay."""
        _require(self._lane == 0)
        self._tx(lambda db: None, initialize=True)

    def renewal_ready(self):
        """Follower-only. False means the exact closed parent is still current."""
        _require(self._lane > 0 and "parent_sha256" in self._config)
        return self._tx(None, observe=True)

    def check(self):
        """Claim a process-unique session under this approved slot's boot identity."""
        def claim(db):
            session, sid = self._slot(db)
            if session != self._session:
                _require(session is None and sid is None)
                db.execute("DELETE FROM pool_closed WHERE lane=?", (self._lane,))
                db.execute("UPDATE pool_slots SET session=? WHERE lane=?", (self._session, self._lane))
        self._tx(claim)

    def _slot(self, db):
        [row] = db.execute("SELECT session,sid FROM pool_slots WHERE lane=?", (self._lane,))
        return row

    def close(self):
        """Only the owner can cleanly release a lane. Silence is never retirement."""
        def retire(db):
            _require(self._slot(db) == (self._session, None))
            db.execute("INSERT INTO pool_closed VALUES (?)", (self._lane,))
            db.execute("UPDATE pool_slots SET session=NULL WHERE lane=?", (self._lane,))
        self._tx(retire, retire=True)

    def reserve(self, job: dict) -> str:
        """Only 'start' grants a single evaluation, only after the durable CAS."""
        def admit(db):
            fingerprint = _job(job)
            sid, split, kind = job["submission_id"], job["split"], job["kind"]
            user = job["submitter"]
            exclusive = split == "test" or kind == "baseline" or user.endswith(":score")
            _require(not user.startswith(enable_once.PREFIX) and (not exclusive or self._lane == 0))
            session, held = self._slot(db)
            _require(session == self._session)
            row = db.execute(
                "SELECT p.fingerprint FROM submissions s LEFT JOIN pool_claims p ON p.sid=s.id "
                "WHERE s.id=?", (sid,)).fetchone()
            if row:
                # Legacy rows have no claim fingerprint and are never replayed.
                _require(row[0] is None or row[0] == fingerprint)
                return "duplicate"
            if held or db.execute(
                "SELECT 1 FROM submissions WHERE posted=0 AND "
                "(? OR split IN ('test','test_refused') OR kind='baseline' OR substr(submitter,-6)=':score')",
                (exclusive,)).fetchone():
                return "busy"
            now = time.time()
            day = _day(now)
            extra = job.get("used_elsewhere", {})
            _require(type(extra) is dict and extra.keys() <= {"today", "total", "finals"}
                     and all(type(n) is int and n >= 0 for n in extra.values()))
            if split == "validation":
                today, total = db.execute(
                    "SELECT COUNT(CASE WHEN day=? THEN 1 END),COUNT(*) FROM submissions "
                    "WHERE task=? AND submitter=? AND split='validation'", (day, e.TASK, user)
                ).fetchone()
                denied = today + extra.get("today", 0) >= 30 or total + extra.get("total", 0) >= 30
            else:
                (used,) = db.execute(
                    "SELECT COUNT(*) FROM submissions WHERE task=? AND kind=? AND split='test'",
                    (e.TASK, kind)).fetchone()
                denied = used + extra.get("finals", 0) >= (5 if kind == "baseline" else 20)
                _require(denied or self._contract is not None)
            db.execute(
                "INSERT INTO submissions(id,task,submitter,day,status,created,release_at,split,kind) "
                "VALUES (?,?,?,?,'running',?,?,?,?)",
                (sid, e.TASK, user, day, now, now, split + "_refused" if denied else split, kind))
            db.execute("INSERT INTO pool_claims VALUES(?,?,?,?,?,?,?,?,0)",
                       (sid, fingerprint, job["bundle_id"], split, self._lane, self._session,
                        self._config["generation"], int(denied)))
            db.execute("UPDATE pool_slots SET sid=? WHERE lane=?", (sid, self._lane))
            return "quota" if denied else "start"

        return self._tx(admit)

    def authorized(self, job: dict) -> bool:
        """Consume the session's one prediction permit, after staging, just before use."""
        def consume(db):
            _require(type(job) is dict)
            sid, session, split, _, denied, status, charged, saved, posted = self._record(db, job)
            if (denied or status != "running" or posted or saved is not None or charged != split
                    or session != self._session or self._slot(db) != (session, sid)):
                return False
            return db.execute(
                "UPDATE pool_claims SET started=1 WHERE sid=? AND started=0", (sid,)
            ).rowcount == 1

        try:
            return self._tx(consume)
        except LedgerError:
            return False

    def _gated(self, result, sid, bundle, split, denied, counted):
        """Defense in depth, not a substitute for the stock scorer and its export gate."""
        _require(type(counted) is bool and type(result) is dict)
        wire = _json(result)
        result = json.loads(wire)
        if split == "validation":
            _require(scorer_drain._enable_validation(result, sid, bundle))
        else:
            _require(result.get("split", "test") == "test")
            code = result.get("error", {}).get("code")
            if code in _FINAL_POLICY:
                _require(result == dict(run_id=sid, task=e.TASK, status="error",
                                        error=EvalError(code).public()))
            else:
                # The public binding/error envelope is the same on both splits.
                # Additional final-only metrics must round-trip through the
                # *actual pinned* test gate; never drop them on the floor.
                check = dict(result, split="validation")
                if result.get("status") == "ok":
                    from .contract import gate_metrics

                    _require(result.get("split") == "test" and self._contract is not None)
                    metrics = result["metrics"]
                    gated = gate_metrics(self._contract, _json(metrics).encode(), split="test")
                    _require(_json(gated) == _json(metrics))
                    check["metrics"] = {k: metrics[k] for k in ("cell_rank_r", "cell_mae")}
                _require(scorer_drain._enable_validation(check, sid, bundle))
        if result["status"] == "ok":
            _require(counted and not denied)
        else:
            code = result["error"]["code"]
            quota = "quota_exceeded" if split == "validation" else "final_quota_exceeded"
            _require(not denied or (not counted and code == quota))
            _require("counted" not in result or result["counted"] is counted)
            _require(not counted or (code != quota and code not in _FINAL_POLICY))
            if not counted:
                _require(ERRORS[code][1] == "policy" or code.startswith("bundle_")
                         or code == "infra_error")
        return wire

    def _record(self, db, job):
        sid = job if type(job) is str else job["submission_id"]
        _require(_sid(sid))
        row = db.execute(
            "SELECT p.fingerprint,p.session,p.split,p.bundle,p.denied,s.status,s.split,s.result,s.posted "
            "FROM pool_claims p JOIN submissions s ON s.id=p.sid "
            "WHERE p.sid=? AND p.lane=? AND p.generation=?",
            (sid, self._lane, self._config["generation"])).fetchone()
        _require(row and (type(job) is str or row[0] == _job(job)))
        return sid, *row[1:]

    def finish(self, job: dict, result: dict, *, counted: bool):
        """Commit an immutable, gated outbox result before attempting the Hub POST."""
        def settle(db):
            _require(type(job) is dict)
            sid, session, split, mid, denied, status, charged, old, posted = self._record(db, job)
            _require(session == self._session)
            wire = self._gated(result, sid, mid, split, denied, counted)
            if json.loads(wire)["status"] == "ok":
                _require(db.execute("SELECT started FROM pool_claims WHERE sid=?",
                                    (sid,)).fetchone() == (1,))
            target = split if counted else split + "_refused"
            if status == "done":
                _require(old == wire and charged == target)
                return
            _require(self._slot(db) == (session, sid))
            _require(status == "running" and not posted and old is None)
            db.execute("UPDATE submissions SET status='done',split=?,result=?,finished=? WHERE id=?",
                       (target, wire, time.time(), sid))
        self._tx(settle)

    def posted(self, job: dict | str, result: dict):
        """Called only after the Hub has acknowledged this exact, durable payload."""
        def ack(db):
            sid, _, _, _, _, status, _, saved, posted = self._record(db, job)
            _require(status == "done" and saved == _json(result))
            if not posted:
                _require(self._slot(db)[1] == sid)
                db.execute("UPDATE submissions SET posted=1 WHERE id=?", (sid,))
                db.execute("UPDATE pool_slots SET sid=NULL WHERE lane=?", (self._lane,))
                _require(db.execute("UPDATE pool_settled SET proof=?", (_settled(db),)).rowcount == 1)
        self._tx(ack)

    def pending(self) -> list[tuple[str, dict]]:
        """Recovery may deliver a committed receipt, never restart a running job."""
        def outbox(db):
            _, sid = self._slot(db)
            if sid is None:
                return []
            _, _, split, mid, denied, status, charged, saved, posted = self._record(db, sid)
            _require(not posted)
            if status == "running":
                return []
            result = json.loads(saved)
            _require(status == "done" and self._gated(
                result, sid, mid, split, denied, charged == split) == saved)
            return [(sid, result)]
        return self._tx(outbox)

    def held(self) -> list[str]:
        """One coherent all-lane inventory including undelivered results."""
        return self._tx(lambda db: [r[0] for r in db.execute(
            "SELECT id FROM submissions WHERE posted=0 ORDER BY id")])
