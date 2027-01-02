"""BioModelBench hub: the one service we run. Providers' nodes connect *out*
to it, so providers open no ports and run no web server.

Holds agent submissions (model bundles, as content-addressed files) and the
gated results nodes send back. Never sees provider data.

    agents   POST /v1/tasks/<task|family>/submissions   {manifest} -> {submission_id, uploads}
             PUT  <upload url>                    each file the hub doesn't have yet
             POST /v1/submissions/<id>/commit     queue it once every file is present
             GET  /v1/submissions/<id>            {status: pending|done, result?, partial?} (validation runs only)
             GET  /v1/tasks                       public contracts + node status
    nodes    POST /v1/node/hello                  report tasks/contracts, recover jobs
             GET  /v1/node/next                   claim a job: manifest + download urls, and how many
                                                  siblings (same bundle, split, agent) are queued for
                                                  this node; ?bundle_id=&split=&submitter=&tasks=
                                                  claims one of them (family batching)
             POST /v1/node/results/<id>           deliver the gated payload
    enroll   GET  /v1/enroll/<code>               task package (contract, scorer, ...)
             POST /v1/enroll/<code>               activate: bind task to a node
    public   GET  /install.sh, /bmb-eval.tar.gz, /sandbox-image.tar,
                  /release, /SHA256SUMS (the release tag, commit and sha256 of each download)
                  /guide (the provider guide as a web page)

Model files live in Google Cloud Storage (`--bucket`), moved with signed URLs
so they never pass through this server; without a bucket the hub stores
them on its own disk (development and tests). Run behind TLS: see
deploy/gcp/ and docs/OPERATOR.md. Admin commands: `bmb-hub --help`.
"""
from __future__ import annotations

import argparse
import base64
import contextlib
import datetime
import gzip
import hashlib
import io
import json
import queue
import re
import secrets
import sqlite3
import tarfile
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from . import enable_arrivals, enable_lanes, enable_once, enable_shared, finish_reuse, release, scorer_drain
from .blobs import BlobCache, check_manifest, manifest_id
from .contract import Contract
from .errors import ERRORS, EvalError
from .sandbox import sandbox_stamp

SCHEMA = """
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS agents (name TEXT PRIMARY KEY, token_sha256 TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS families (name TEXT PRIMARY KEY, tasks TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS task_tags (      -- operator labels (provider, "sample"); not shown to agents
    task TEXT NOT NULL, tag TEXT NOT NULL, PRIMARY KEY (task, tag));
CREATE TABLE IF NOT EXISTS nodes (
    id TEXT PRIMARY KEY, secret_sha256 TEXT NOT NULL, name TEXT NOT NULL,
    created REAL NOT NULL, last_seen REAL, accepting INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS node_tasks (     -- a task may be served by several nodes
    task TEXT NOT NULL, node_id TEXT NOT NULL, contract TEXT, PRIMARY KEY (task, node_id));
CREATE TABLE IF NOT EXISTS enrollments (
    code TEXT PRIMARY KEY, task TEXT NOT NULL, files TEXT NOT NULL,
    created REAL NOT NULL, used_by TEXT);
CREATE TABLE IF NOT EXISTS manifests (     -- each bundle manifest once, by blobs.manifest_id
    id TEXT PRIMARY KEY, manifest TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS submissions (
    id TEXT PRIMARY KEY, task TEXT NOT NULL, agent TEXT NOT NULL, created REAL NOT NULL,
    status TEXT NOT NULL,          -- uploading | queued | assigned | done
    node_id TEXT, result TEXT, manifest_id TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS setup_reports (   -- a provider's connect command that failed
    code TEXT NOT NULL, step TEXT NOT NULL, reason TEXT NOT NULL, detail TEXT NOT NULL,
    at REAL NOT NULL);
""" + enable_lanes.SCHEMA
ONLINE_S = 120          # a node that polled within this window is "online"
DEAD_NODE_S = 900       # after this long without a check-in, a node's jobs may move to another
STALL_S = 3600          # a code used this long ago whose setup never finished is "stalled"
# A submission s the polling node (t: its node_tasks row) may take: queued, or held by a node
# that stopped checking in (last_seen before ?), if this one says it accepts the task's jobs.
# Taken over in one step, so a job counts against its caps on the old node until it does on the
# new one. Never of a task a sealed node serves.
# A pre-upgrade recovery race could leave a result on a queued row. Preserve
# that evidence for reconciliation; never dispatch or replace it automatically.
# An ordinary assignment retains its timestamp on requeue. It is also
# checked after link signing. Don't reuse that claim on a tied or rewound
# clock; let other jobs proceed without inventing a new quota timestamp.
CLAIMABLE = scorer_drain.CAN_CLAIM + """ AND s.result IS NULL AND (s.assigned IS NULL OR s.assigned < ?)
    AND (s.status='queued' OR (s.status='assigned' AND s.node_id <> t.node_id
    AND s.node_id IN (SELECT d.node_id FROM node_tasks d JOIN nodes n ON n.id = d.node_id
                      WHERE d.task = s.task AND n.last_seen < ?)
    AND EXISTS (SELECT 1 FROM nodes n WHERE n.id = t.node_id AND n.accepting
                AND s.task NOT IN (SELECT key FROM json_each(COALESCE(n.blocked, '{}'), '$.tasks')))
    AND NOT EXISTS (SELECT 1 FROM node_tasks d JOIN nodes n ON n.id = d.node_id WHERE d.task = s.task
                    AND (n.confidential IS NOT NULL OR n.name LIKE 'sealed-%'))))"""
# Which job a node takes first. A sealed node runs one at a time, so there the attempt whose last
# turn on the node is longest ago goes first: one run's burst of submissions doesn't hold up the
# others. Then, and on every other node, the oldest job.
_LAST_TURN = """ ORDER BY CASE WHEN EXISTS (SELECT 1 FROM nodes n WHERE n.id = t.node_id AND n.confidential IS NOT NULL)
    THEN (SELECT MAX(b.assigned) FROM submissions b WHERE b.agent = s.agent AND b.node_id = t.node_id) END,"""
TURNS = _LAST_TURN + " s.created"
# Same queue order. When several lanes poll at the exact same wall-clock tick,
# break equal turn timestamps by reservation order, never by advancing quota time.
LANE_TURNS = _LAST_TURN + """ (SELECT MAX(c.rowid) FROM enable_lane_claims c
    JOIN submissions b ON b.id=c.sid WHERE b.agent=s.agent AND b.node_id=t.node_id), s.created"""
# What a failed connect may report: its step and a fixed reason, plus an exception's
# class name for unexpected errors. Never data, paths or error text.
SETUP_STEPS = {"start", "gcloud_check", "fetch_task", "sandbox_image", "data_check",
               "hardware_check", "selftest", "review", "activate", "cloud_setup", "upload",
               "notify", "start_service"}
SETUP_REASONS = {"data_problem", "declined", "machine_not_ready", "selftest_failed",
                 "gcloud_not_ready", "gcloud_refused", "region_blocked", "tls", "hub_error",
                 "interrupted", "stopped", "crashed"}
SETUP_DETAIL_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,39}")
TAG_RE = re.compile(r"[a-z0-9][a-z0-9_.-]{0,39}")
# Release files the provider install needs from GitHub (uv, and the Python uv installs),
# passed through and cached: providers' networks often allow this hub but not GitHub.
# Only these two repositories' release assets; uv checks Python downloads' hashes itself.
DOWNLOADS = {"uv": "https://github.com/astral-sh/uv/releases/download",
             "python": "https://github.com/astral-sh/python-build-standalone/releases/download"}
DOWNLOAD_RE = re.compile(r"/dl/(uv|python)/([A-Za-z0-9._+-]{1,40})/([A-Za-z0-9._+-]{1,160})")
MAX_DOWNLOAD = 512 << 20
MAX_JSON_BYTES = 16 << 20   # manifests of large bundles can be a few MB
MAX_CLAIM_TASKS = 500     # task names in one claim
MAX_HELLO_BYTES = 4 << 20   # a node's hello carries every task's public contract (~2-6 KB each)
MAX_RESULT_BYTES = 64 << 10
MAX_PACKAGE_BYTES = 16 << 20   # a task folder: contract, scorer, labels, small reference files
BUSY_S = 30            # how long a statement waits for another connection's write to finish
MAX_IDLE_CONNECTIONS = 32
ABANDON_S = 24 * 3600   # an upload not committed within this is dropped (HubStore.drop_abandoned)
URL_TTL = datetime.timedelta(hours=24)
URL_REUSE_MIN = datetime.timedelta(hours=12)   # a reused download link has at least this left
RENEW_S = 4 * 3600      # how often Presigner checks a queued job's links
CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"  # no 0/O/1/I
AGENT_KINDS = ("agent", "baseline")
# A final answered with one of these never ran, and its node doesn't count it (node._refuse).
UNCOUNTED_FINALS = [c for c, (_, category) in ERRORS.items() if category == "policy" or c.startswith("bundle_")]


def _h(s: str) -> str:
    return hashlib.sha256(s.encode()).hexdigest()


def new_code() -> str:
    return "-".join("".join(secrets.choice(CODE_ALPHABET) for _ in range(4)) for _ in range(3))


# ------------------------------------------------------------- file storage

class DiskBlobs:
    """Model files on the hub's own disk; the hub serves uploads and downloads
    itself (with the caller's bearer token). Verified by hash on upload."""

    def __init__(self, root: Path, public_url: str):
        self.cache = BlobCache(root)
        self.public_url = public_url

    def has(self, agent: str, sha: str, size: int) -> bool:
        return self.cache.has(sha, size)

    def upload(self, agent: str, sha: str, size: int) -> dict:
        return {"url": f"{self.public_url}/v1/blobs/{sha}?size={size}", "method": "PUT",
                "headers": {}, "auth": True}

    def download(self, agent: str, sha: str, size: int, ahead: float = 0) -> dict:
        return {"url": f"{self.public_url}/v1/blobs/{sha}", "headers": {}, "auth": True}

    def signed(self, agent: str, sha: str) -> dict:
        return self.download(agent, sha, 0)     # nothing to sign: always ready


class GCSBlobs:
    """Model files in a Cloud Storage bucket, moved with signed URLs, so
    multi-GB uploads and downloads never pass through the hub. Stored per
    agent (an agent can't plant a bad file under someone else's hash); nodes
    verify every hash anyway. Needs google-cloud-storage and a service
    account allowed to sign (deploy/gcp/hub-setup.sh grants it)."""

    def __init__(self, bucket: str, credentials=None, project: str | None = None):
        import google.auth
        from google.auth.transport import requests as gauth_requests
        from google.cloud import storage
        if credentials is None:
            credentials, project = google.auth.default()
        self._creds = credentials
        self._request = gauth_requests.Request()
        self._refresh_lock = threading.Lock()
        self._iam_creds = None
        # Download links by (agent, sha): (reuse until, url). See download().
        self._signed: dict[tuple[str, str], tuple[float, str]] = {}
        self._signed_lock = threading.Lock()
        self.bucket = storage.Client(project=project, credentials=self._creds).bucket(bucket)

    def _name(self, agent: str | finish_reuse.Scope, sha: str) -> str:
        if isinstance(agent, finish_reuse.Scope):
            return f"blobs/finish/{agent.digest}/{sha}"
        return f"blobs/{_h(agent)[:16]}/{sha}"

    def seed(self, source: str, target: finish_reuse.Scope, files: dict[str, int]) -> int:
        from .finish_copy import copy_files
        return copy_files(self.bucket, self._name(source, ""), self._name(target, ""), files)

    def _signing_creds(self):
        """Compute Engine credentials sign through the IAM API. Left to google-cloud-storage,
        every signature opens a new HTTPS session; the TLS handshakes alone saturated the
        hub's 8 cores on 2026-10-30 (a 3,063-file bundle). One pooled session instead."""
        if self._iam_creds is None:
            import requests
            from google.auth import iam
            from google.auth.transport import requests as gauth_requests
            from google.oauth2 import service_account
            session = requests.Session()
            session.mount("https://", requests.adapters.HTTPAdapter(pool_maxsize=SIGN_THREADS))
            email = self._creds.service_account_email
            signer = iam.Signer(gauth_requests.Request(session=session), self._creds, email)
            self._iam_creds = service_account.Credentials(
                signer=signer, service_account_email=email,
                token_uri="https://oauth2.googleapis.com/token")
        return self._iam_creds

    def _sign(self, agent: str, sha: str, method: str, **kw) -> str:
        signer = {}
        if hasattr(self._creds, "service_account_email") and not hasattr(self._creds, "signer"):
            # Signing runs in parallel (sign_all): refresh the token under a lock, once.
            with self._refresh_lock:
                if not self._creds.valid:
                    self._creds.refresh(self._request)
                creds = self._signing_creds()
            signer = {"credentials": creds}
        return self.bucket.blob(self._name(agent, sha)).generate_signed_url(
            version="v4", expiration=URL_TTL, method=method, **signer, **kw)

    def has(self, agent: str, sha: str, size: int) -> bool:
        b = self.bucket.get_blob(self._name(agent, sha))
        return b is not None and b.size == size

    def held(self, agent: str) -> dict[str, int]:
        """Every file stored for this agent, {sha256: size}, from one prefix listing (about
        1,000 objects per page): a 10,000-file bundle needs ~10 calls, not 10,000 get_blob."""
        prefix = self._name(agent, "")
        return {b.name[len(prefix):]: b.size for b in self.bucket.list_blobs(prefix=prefix)}

    def upload(self, agent: str, sha: str, size: int) -> dict:
        ct = "application/octet-stream"
        return {"url": self._sign(agent, sha, "PUT", content_type=ct), "method": "PUT",
                "headers": {"Content-Type": ct}, "auth": False}

    def download(self, agent: str, sha: str, size: int, ahead: float = 0) -> dict:
        """A signed GET link, reused while at least URL_REUSE_MIN of it remains (`ahead`
        seconds from now: see Presigner). A family's datasets share one bundle, and a job
        whose hand-out times out is offered again a minute later: without reuse each re-signed
        every file (on 2026-10-30, 3,063 files per poll, never finishing inside the node's
        60 s read timeout)."""
        now = time.time()
        with self._signed_lock:
            hit = self._signed.get((agent, sha))
        if hit and hit[0] > now + ahead:
            return {"url": hit[1], "headers": {}, "auth": False}
        url = self._sign(agent, sha, "GET")
        until = now + (URL_TTL - URL_REUSE_MIN).total_seconds()
        with self._signed_lock:
            if len(self._signed) > 200_000:
                self._signed = {k: v for k, v in self._signed.items() if v[0] > now}
            self._signed[(agent, sha)] = (until, url)
        return {"url": url, "headers": {}, "auth": False}

    def signed(self, agent: str, sha: str) -> dict | None:
        """The download link already signed, if at least URL_REUSE_MIN of it remains."""
        with self._signed_lock:
            hit = self._signed.get((agent, sha))
        return {"url": hit[1], "headers": {}, "auth": False} if hit and hit[0] > time.time() else None


# -------------------------------------------------------------------- state

def _public_status(status: str) -> str:
    """done, registered (a final candidate: kept, not run on validation), or pending."""
    return status if status in ("done", "registered") else "pending"


_BUDGET = ("SELECT eval_budget, (SELECT COUNT(DISTINCT COALESCE(group_id, id)) FROM submissions "
           "WHERE agent=agents.name AND split='validation' AND status IN ('queued','assigned','done',"
           "'once_starting','once_ready','once_claimed')) FROM agents WHERE name=?")

_COMMIT_ROWS = ("SELECT status, manifest_id, group_id, task, id, created, kind, split, "
                "node_id IS NULL AND assigned IS NULL AND result IS NULL FROM submissions "
                "WHERE (id=? OR group_id=?) AND agent=?")


def _check_enable_commit(db, agent, sid, original):
    """After concurrent work, acknowledge only the same, fully committed submission."""
    rows = db.execute(_COMMIT_ROWS, (sid, sid, agent)).fetchall()
    status, mid = original[0][:2]
    if ({r[1:-1] for r in rows} != {r[1:-1] for r in original}
            or any(r[0] != status or r[1] != mid or not r[-1] for r in original)):
        raise finish_reuse.Refused()
    states = {r[0] for r in rows}
    if states == {status} and all(r[-1] for r in rows):
        return
    if status == "uploading_final" and states == {"registered"}:
        raise finish_reuse.Committed("registered")
    if status == "uploading" and states <= {"queued", "assigned", "done"}:
        raise finish_reuse.Committed("done" if states == {"done"} else "pending")
    raise finish_reuse.Refused()


# Said with every predict_runtime_error, whatever the model printed: a fixed text can't carry
# private data. A long run lost 4 evaluations to this and could not tell why (2026-12-30).
RUNTIME_ERROR = ("predict() raised an exception. If it works on your machine, check for torch.compile: "
                 "it needs a C compiler, and the scoring machine has none.")


def _released(result: str) -> dict:
    """A stored result as the agent sees it."""
    out = json.loads(result)
    if (error := out.get("error") or {}).get("code") == "predict_runtime_error":
        error["message"] = RUNTIME_ERROR
    return out


def _combined(datasets: dict) -> tuple[str | None, list[float]]:
    """The headline name and each scored dataset's headline value."""
    ok = [d for d in datasets.values() if d.get("status") == "ok"]
    # Each dataset counts with its own headline metric (a family can mix metrics).
    heads = {d["headline"] for d in ok}
    headline = heads.pop() if len(heads) == 1 else ("mean of headlines" if heads else None)
    return headline, [d["metrics"][d["headline"]] for d in ok if d["metrics"].get(d["headline"]) is not None]


def _mean(vals: list[float]) -> float | None:
    return round(sum(vals) / len(vals), 4) if vals else None


def _summary(sid: str, rows, *, validation: bool = False) -> dict:
    """(task, status, result) rows of one submission -> its status and, once every
    dataset is done, an equal-weight combined headline over the datasets (`result`).
    While some datasets are still out, `partial` has the ones that have reported, so one
    slow node doesn't hide the others' scores. A dataset's result is what its node
    released, exactly as a submission to that dataset alone would show it."""
    status = {_public_status(r[1]) for r in rows}
    out = {"submission_id": sid, "tasks": [r[0] for r in rows],
           "status": status.pop() if len(status) == 1 else "pending"}
    datasets = {t: _released(r) for t, s, r in rows if s == "done"}
    reported = datasets
    if validation:
        # With no previous best the ladder can release metrics=null. Treat that as
        # no headline value for the summary only; return the exact released payload.
        reported = datasets.copy()
        for task, d in datasets.items():
            if d.get("status") == "ok" and d.get("improved") is False and d["metrics"] is None:
                reported[task] = {**d, "metrics": {}}
    headline, vals = _combined(reported)
    if out["status"] == "done":
        out["result"] = {"status": "ok" if vals else "error", "headline": headline, "combined": _mean(vals),
                         "datasets_scored": len(vals), "datasets": datasets}
    elif datasets:
        # Not `combined`: a mean over some of the datasets isn't the submission's score.
        out["partial"] = {"headline": headline, "combined_so_far": _mean(vals), "datasets_scored": len(vals),
                          "datasets_total": len(rows), "datasets": datasets,
                          "pending": [t for t, s, _ in rows if s != "done"]}
    return out


def _columns(db: sqlite3.Connection, table: str) -> set[str]:
    return {r[1] for r in db.execute(f"PRAGMA table_info({table})")}


def _prune_manifests(db: sqlite3.Connection) -> None:
    """Delete manifests no submission refers to any more."""
    db.execute("DELETE FROM manifests WHERE NOT EXISTS "
               "(SELECT 1 FROM submissions s WHERE s.manifest_id = manifests.id)")


def _move_manifests(db: sqlite3.Connection) -> int:
    """Move manifests out of submission rows (an older hub.db) into the manifests table, each
    stored once. Every row carried a full copy, a family submission one per dataset: 5,708 rows
    and 425 MB on 2026-10-30, read on every hand-out. Runs inside the caller's transaction;
    returns how many rows moved."""
    ids, moved = {}, []    # a family's rows hold identical text: parse each distinct text once
    for rid, text in db.execute("SELECT id, manifest FROM submissions"):
        key = hashlib.sha256(text.encode()).digest()
        if key not in ids:
            ids[key] = manifest_id(json.loads(text))
            db.execute("INSERT OR IGNORE INTO manifests VALUES (?,?)", (ids[key], text))
        moved.append((ids[key], rid))
    db.executemany("UPDATE submissions SET manifest_id=? WHERE id=?", moved)
    db.execute("ALTER TABLE submissions DROP COLUMN manifest")
    return len(moved)


def _one_node_only(c: Contract) -> str | None:
    """Why several nodes can't serve this task consistently, or None when they can."""
    if c.split and not c.split.by_column:
        return ("splits its rows at random on each node; a second node would score different "
                "validation rows. Use split.by_column to serve it from several nodes.")
    if c.ladder_step is not None:
        return ("has export.ladder_step: each node knows only the best score it gave itself, so two "
                "would report different improvements. Remove ladder_step to serve it from several nodes.")
    return None


def _package_contract(files: dict) -> Contract:
    """The contract of a task package (HubStore.package_files), loaded with its folder so
    files it names (e.g. a perturbation task's genes.txt labels) resolve."""
    import tempfile
    with tempfile.TemporaryDirectory() as tmp:
        for name, body in files.items():
            path = Path(tmp) / name
            path.parent.mkdir(parents=True, exist_ok=True)
            if isinstance(body, dict):
                path.write_bytes(base64.b64decode(body["base64"]))
            else:
                path.write_text(body)
        return Contract.load(Path(tmp) / "contract.yaml")


def _widen_node_tasks(db: sqlite3.Connection) -> None:
    """An older hub.db keys node_tasks by task alone (one node per task). Rebuild it keyed by
    (task, node), so a busy task can be served by several nodes at once. Runs inside the
    caller's transaction; does nothing on a current database."""
    pk = {r[1]: r[5] for r in db.execute("PRAGMA table_info(node_tasks)")}
    if pk.get("node_id"):
        return
    db.execute("ALTER TABLE node_tasks RENAME TO node_tasks_old")
    db.execute("CREATE TABLE node_tasks (task TEXT NOT NULL, node_id TEXT NOT NULL, contract TEXT, "
               "PRIMARY KEY (task, node_id))")
    db.execute("INSERT INTO node_tasks SELECT task, node_id, contract FROM node_tasks_old")
    db.execute("DROP TABLE node_tasks_old")


LOCAL_BACKUPS = 5            # hub.db.bak-* copies kept next to hub.db
OFFSITE_PREFIX = "hub-backups/"


def local_backup(db: sqlite3.Connection, state: Path, label: str) -> Path:
    """A copy of hub.db next to it, before a change that deletes rows; keeps the newest
    LOCAL_BACKUPS. Nothing pruned them: by 2026-11-04, 55 copies (one per retired task,
    315 MB each) held 16 GB of the hub's 96 GB disk."""
    path = state / f"hub.db.bak-{time.strftime('%Y%m%d-%H%M%S')}-{label}"
    dst = sqlite3.connect(path)
    try:
        db.backup(dst)
    finally:
        dst.close()
    for old in sorted(state.glob("hub.db.bak-*"), key=lambda p: p.stat().st_mtime)[:-LOCAL_BACKUPS]:
        old.unlink(missing_ok=True)
    return path


def offsite_backup(store: "HubStore", bucket: str, client=None) -> str:
    """Copy hub.db to gs://<bucket>/hub-backups/, checked and gzipped; returns its URL.
    Until 2026-11-04 the only copies were on the hub's own disk. The model bucket's
    lifecycle rule (deploy/gcp/lifecycle.json) deletes them after 30 days."""
    tmp = store.state / "hub.db.offsite.tmp"
    try:
        dst = sqlite3.connect(tmp)
        try:
            with store._conn() as db:
                db.backup(dst)
            if (ok := dst.execute("PRAGMA integrity_check").fetchone()[0]) != "ok":
                raise RuntimeError(f"the copy failed its integrity check: {ok}")
        finally:
            dst.close()
        name = f"{OFFSITE_PREFIX}hub-{time.strftime('%Y%m%d-%H%M%S', time.gmtime())}.db.gz"
        with open(tmp, "rb") as f:
            data = gzip.compress(f.read(), mtime=0)
        if client is None:
            from google.cloud import storage
            client = storage.Client()
        client.bucket(bucket).blob(name).upload_from_string(data, content_type="application/gzip")
    finally:
        tmp.unlink(missing_ok=True)
    store.set_setting("last_offsite_backup", {"at": time.time(), "url": f"gs://{bucket}/{name}",
                                              "bytes": len(data)})
    return f"gs://{bucket}/{name}"


class HubStore:
    """hub.db, shared by the HTTP server's request threads (one per request) and its background
    loops. Each call borrows a pooled connection, and WAL lets reads run alongside a write. On
    2026-10-30 one connection behind one lock served everything, so a slow query (a job
    hand-out reading every manifest) stalled every agent's and node's request behind it."""

    def __init__(self, state: Path):
        self.state = state
        state.mkdir(parents=True, exist_ok=True)
        self._idle: queue.SimpleQueue[sqlite3.Connection] = queue.SimpleQueue()
        with self._conn() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)
            if "manifest" in _columns(db, "submissions"):
                # Before moving manifests out: the move rewrites the biggest table in place.
                local_backup(db, state, "manifests")
        moved = 0
        # One transaction, so a `bmb-hub` command started alongside a starting hub waits and
        # then finds the work done, and a failure leaves the database as it was.
        with self.tx() as db:
            # Columns added after the first release; older hub.db files gain them here.
            for table, col, decl in [("enrollments", "version", "INTEGER NOT NULL DEFAULT 1"),
                                     ("enrollments", "activated", "REAL"),
                                     ("submissions", "split", "TEXT NOT NULL DEFAULT 'validation'"),
                                     ("submissions", "group_id", "TEXT"),
                                     ("agents", "eval_budget", "INTEGER"),
                                     ("nodes", "confidential", "TEXT"),
                                     ("nodes", "status", "TEXT"),
                                     # "baseline": BioModelBench's reference models, whose finals
                                     # count against the contract's baseline_final_evaluations.
                                     ("agents", "kind", "TEXT NOT NULL DEFAULT 'agent'"),
                                     ("submissions", "kind", "TEXT NOT NULL DEFAULT 'agent'"),
                                     ("submissions", "manifest_id", "TEXT"),
                                     # when a node last took it: the day it counts for
                                     ("submissions", "assigned", "REAL"),
                                     # 1: a code that adds another node to a task (add_node_code)
                                     ("enrollments", "extra", "INTEGER NOT NULL DEFAULT 0"),
                                     # {"why": why it takes no work, "tasks": {task it won't run: why}}
                                     ("nodes", "blocked", "TEXT")]:
                if col not in _columns(db, table):
                    db.execute(f"ALTER TABLE {table} ADD COLUMN {col} {decl}")
            if "manifest" in _columns(db, "submissions"):
                moved = _move_manifests(db)
            _widen_node_tasks(db)
            # Without indexes every status poll and job hand-out scanned the whole table (5,708
            # rows, 425 MB with the manifests still in it, on 2026-10-30).
            for name, cols in [("group", "group_id, split"), ("agent", "agent, split"),
                               ("queue", "status, created"), ("node", "node_id, status"),
                               ("task", "task, status"), ("manifest", "manifest_id")]:
                db.execute(f"CREATE INDEX IF NOT EXISTS submissions_{name} ON submissions ({cols})")
        if moved:
            with self._conn() as db:
                db.execute("VACUUM")     # give back the space the copies took
            print(f"[bmb-hub] moved the manifests of {moved} submissions into their own table",
                  flush=True)

    @contextlib.contextmanager
    def _conn(self):
        try:
            db = self._idle.get_nowait()
        except queue.Empty:
            # Autocommit: each q() is its own transaction; tx() opens longer ones explicitly.
            db = sqlite3.connect(self.state / "hub.db", isolation_level=None,
                                 check_same_thread=False, timeout=BUSY_S)
        try:
            yield db
        finally:
            if db.in_transaction:          # a failed COMMIT: don't lend out a held write lock
                db.execute("ROLLBACK")
            if self._idle.qsize() < MAX_IDLE_CONNECTIONS:
                self._idle.put(db)
            else:
                db.close()

    @contextlib.contextmanager
    def tx(self):
        """A write transaction. BEGIN IMMEDIATE takes the write lock up front, so what it
        reads can't change before it writes (a job is claimed by one node only)."""
        with self._conn() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
            except BaseException:
                db.execute("ROLLBACK")
                raise
            db.execute("COMMIT")

    def q(self, sql: str, args=(), one=False):
        """One statement, as its own transaction. Rows are always fetched in full: a
        statement left half-read keeps its snapshot (or, for UPDATE ... RETURNING, the write
        lock) until the connection is next used."""
        with self._conn() as db:
            rows = db.execute(sql, args).fetchall()
        return (rows[0] if rows else None) if one else rows

    # ---------------------------------------------------------------- auth

    def setting(self, key: str) -> dict | None:
        row = self.q("SELECT value FROM settings WHERE key=?", (key,), one=True)
        return json.loads(row[0]) if row else None

    def set_setting(self, key: str, value: dict) -> None:
        self.q("INSERT OR REPLACE INTO settings VALUES (?,?)", (key, json.dumps(value)))

    def agent(self, token: str) -> str | None:
        row = self.q("SELECT name FROM agents WHERE token_sha256=?", (_h(token),), one=True)
        return row[0] if row else None

    def operator_status(self, recent: int = 50) -> dict:
        """Nodes, the submission queue by task/split/status, the latest submissions, families
        and connect codes."""
        nodes = []
        for nid, name, seen, acc, b in self.q("SELECT id, name, last_seen, accepting, blocked FROM nodes"):
            b = json.loads(b or "{}")
            nodes.append({"id": nid, "name": name, "last_seen": seen, "accepting": bool(acc),
                          "why": b.get("why"), "blocked": b.get("tasks") or {},
                          "tasks": [r[0] for r in self.q("SELECT task FROM node_tasks WHERE node_id=?", (nid,))]})
        subs = [{"task": t, "split": sp, "status": st, "n": n, "oldest_created": oc}
                for t, sp, st, n, oc in self.q("SELECT task, split, status, COUNT(*), MIN(created) "
                                                "FROM submissions GROUP BY 1, 2, 3")]
        rec = [{"id": i, "task": t, "split": sp, "status": st, "agent": a, "created": c}
               for i, t, sp, st, a, c in self.q("SELECT id, task, split, status, agent, created FROM submissions "
                                                "ORDER BY created DESC LIMIT ?", (recent,))]
        # What's registered: families, and each connect code's task and whether it was used
        # (not the code itself, which still connects a machine while unused).
        fams = [{"name": n, "tasks": t} for n, t in self.families().items()]
        enr = [{"task": t, "created": c, "used": bool(u)}
               for t, c, u in self.q("SELECT task, created, used_by FROM enrollments ORDER BY created")]
        return {"now": time.time(), "nodes": nodes, "submissions": subs, "recent": rec,
                "families": fams, "tags": self.tags(), "enrollments": enr,
                "setup_problems": self.setup_problems()}

    def is_operator(self, token: str) -> bool:
        op = self.setting("operator")
        return bool(token) and op is not None and op["token_sha256"] == _h(token)

    def set_operator(self) -> str:
        """Create or rotate the operator token (bmbo_…): issues agent tokens and requests
        and reads final evaluations over the API, for automated runs."""
        token = "bmbo_" + secrets.token_urlsafe(32)
        self.set_setting("operator", {"token_sha256": _h(token)})
        return token

    def node(self, secret: str) -> str | None:
        row = self.q("SELECT id FROM nodes WHERE secret_sha256=?", (_h(secret),), one=True)
        return row[0] if row else None

    def _finals_of(self, sid: str) -> list[str]:
        """Final evaluations of one submission row (ids "<sid>-final<n>"), oldest first.
        Matched on the exact prefix: LIKE would treat "_" in an id as a wildcard."""
        pre = sid + "-final"
        return [r[0] for r in self.q("SELECT id FROM submissions WHERE split='test' "
                                     "AND substr(id, 1, ?) = ? ORDER BY created", (len(pre), pre))]

    def request_final(self, sid: str, again: bool = True) -> str:
        """Queue a final (test set) evaluation of an existing submission's model.
        Admin only. The provider's node decides whether it may run (its cap). With
        again=False, an existing final is returned instead of spending another, unless
        the node refused it: a refused final never ran and wasn't counted."""
        row = self.q("SELECT task, agent, manifest_id, kind FROM submissions WHERE id=? AND split='validation' "
                     "AND status NOT IN ('uploading', 'uploading_final')", (sid,), one=True)
        if not row or enable_once.reserved(row[1]):
            raise KeyError(f"no committed submission {sid}")
        done = self._finals_of(sid)
        if done and not again and not self._refused(done[-1]):
            return done[-1]
        fid = f"{sid}-final{len(done) + 1}"
        # The final keeps its submission's kind: a baseline's counts against the baseline cap.
        with self.tx() as db:
            finish_reuse.check_final(db, row[1], sid, row[0], row[2], row[3])
            db.execute("INSERT INTO submissions (id, task, agent, created, status, node_id, result, manifest_id, split, "
                       "kind) VALUES (?,?,?,?, 'queued', NULL, NULL, ?, 'test', ?)",
                       (fid, row[0], row[1], time.time(), row[2], row[3]))
        return fid

    def _refused(self, fid: str) -> bool:
        """Refused by the node's policy (e.g. no test split yet, before the provider approved
        one): answered without running, and not counted against the task's finals."""
        row = self.q("SELECT result FROM submissions WHERE id=?", (fid,), one=True)
        code = ((json.loads(row[0]) if row and row[0] else {}).get("error") or {}).get("code")
        return code in ERRORS and ERRORS[code][1] == "policy"

    def request_finals(self, sid: str, again: bool = True) -> list[str]:
        """Final evaluations for a task submission, or for every dataset of a
        family submission."""
        children = [r[0] for r in self.q("SELECT id FROM submissions WHERE group_id=? "
                                         "AND split='validation' ORDER BY task", (sid,))]
        return [self.request_final(c, again) for c in (children or [sid])]

    def add_agent(self, name: str, evaluations: int | None = None, kind: str = "agent") -> str:
        """Token for one attempt. `evaluations` caps its submissions across all
        tasks and families (a family submission counts once); None = no cap.
        kind="baseline" (operator only) is for BioModelBench's own reference
        models: their submissions, and so their finals, are marked as baselines,
        which providers' nodes cap separately (split.baseline_final_evaluations)."""
        if kind not in AGENT_KINDS:
            raise ValueError(f"kind must be one of {AGENT_KINDS}")
        token = "bmba_" + secrets.token_urlsafe(32)
        if (name.startswith(enable_once.PREFIX) and
                (enable_once.reserved(name) or not self.q("SELECT 1 FROM agents WHERE name=?", (name,), one=True))):
            enable_once.require(kind == "baseline" and type(evaluations) is int and evaluations == 1
                                and enable_once.reserved(name))
            row = self.q("INSERT OR IGNORE INTO agents (name,token_sha256,eval_budget,kind) "
                         "VALUES (?,?,?,?) RETURNING name", (name, _h(token), evaluations, kind))
            enable_once.require(row)
            return token
        self.q("INSERT OR REPLACE INTO agents (name, token_sha256, eval_budget, kind) VALUES (?,?,?,?)",
               (name, _h(token), evaluations, kind))
        return token

    def agent_kind(self, agent: str) -> str:
        row = self.q("SELECT kind FROM agents WHERE name=?", (agent,), one=True)
        return row[0] if row else "agent"

    def budget(self, agent: str) -> tuple[int | None, int]:
        """(evaluation budget, evaluations used) for an attempt. Uploads that were never
        committed don't count (nor final candidates, which aren't run on validation)."""
        return self.q(_BUDGET, (agent,), one=True)

    # --------------------------------------------------------- submissions

    def add_submission(self, sid: str, tasks: list[str], agent: str, manifest: dict, family: bool,
                       final: bool, *, key=None, route=None, owner=None, checked_client=False) -> str:
        """Record an upload: its manifest once, and a row per dataset (a family submission is
        one row per dataset, sharing a group id). Returns the manifest's id."""
        mid, kind, now = manifest_id(manifest), self.agent_kind(agent), time.time()
        with self.tx() as db:
            if enable_once.reserved(agent):
                enable_once.check_upload(db, agent, key, mid, tasks, family, final)
            if finish_reuse.eligible(agent):
                checked = finish_reuse.for_plan(db, agent, key, mid, route, tasks, family,
                                                pin=(sid, kind, final))
                if checked != (agent if owner is None else owner):
                    raise finish_reuse.Refused()
            elif final:
                finish_reuse.pin_source(db, sid, agent, key, mid, tasks, family, kind)
            db.execute("INSERT OR IGNORE INTO manifests VALUES (?,?)", (mid, json.dumps(manifest)))
            for task in tasks:
                rid, gid = (f"{sid}-{task}", sid) if family else (sid, None)
                db.execute("INSERT INTO submissions (id, task, agent, created, status, node_id, result, "
                           "manifest_id, group_id, kind) VALUES (?,?,?,?, ?, NULL, NULL, ?, ?, ?)",
                           (rid, task, agent, now, "uploading_final" if final else "uploading", mid, gid, kind))
            if checked_client and kind == "agent" and enable_shared.TASK in tasks:
                # Only after inserting the entire family, before any commit can race it.
                enable_arrivals.remember_client(db, f"{sid}-{enable_shared.TASK}" if family else sid)
        return mid

    @staticmethod
    def used_elsewhere(db: sqlite3.Connection, node: str, task: str, agent: str, kind: str) -> dict[str, int]:
        """What the task's other nodes have used of its caps, for the node taking a job: this
        agent's validation jobs today (UTC) and ever, and finals of this kind. It counts what
        those nodes count themselves (store.py): every validation job, refused ones too, and the
        finals that weren't refused; no job a node says it didn't count. A job counts once, where
        it is now: not on a node that handed it back, or that it was taken over from (if that
        one returns, its own count still has the job, which is only stricter). Inside the claim's
        transaction, so of two nodes taking jobs at once the second sees the first's."""
        now = time.time()
        row = db.execute(
            "SELECT SUM(split='validation' AND agent=? AND COALESCE(assigned, created) >= ?), "
            "SUM(split='validation' AND agent=?), "
            "SUM(split='test' AND (kind='baseline')=? AND COALESCE(json_extract(r, '$.error.code'), '') "
            f"NOT IN ({','.join('?' * len(UNCOUNTED_FINALS))})) "
            "FROM (SELECT *, CASE WHEN json_valid(result) THEN result END AS r FROM submissions "
            "WHERE task=? AND status IN ('assigned', 'done') "
            "AND node_id IN (SELECT node_id FROM node_tasks WHERE task=? AND node_id<>?)) "
            "WHERE COALESCE(json_extract(r, '$.counted'), 1)",
            (agent, now - now % 86400, agent, kind == "baseline", *UNCOUNTED_FINALS, task, task, node)).fetchone()
        return dict(zip(("today", "total", "finals"), (n or 0 for n in row)))

    def manifest(self, mid: str) -> dict:
        return json.loads(self.q("SELECT manifest FROM manifests WHERE id=?", (mid,), one=True)[0])

    def drop_abandoned(self, now: float | None = None) -> int:
        """Delete uploads not committed within ABANDON_S: a client that timed out and retried
        leaves its first try behind (855 of them for one task family on 2026-10-30). They never
        counted against a budget (see budget); a commit for one now finds no such submission."""
        with self.tx() as db:
            n = db.execute("DELETE FROM submissions WHERE status IN ('uploading', 'uploading_final') "
                           "AND created < ?", ((now or time.time()) - ABANDON_S,)).rowcount
            if n:
                _prune_manifests(db)
        return n

    # ----------------------------------------------------------- families

    def set_family(self, name: str, tasks: list[str]) -> None:
        self.q("INSERT OR REPLACE INTO families VALUES (?,?)", (name, json.dumps(tasks)))

    def families(self) -> dict[str, list[str]]:
        return {n: json.loads(t) for n, t in self.q("SELECT name, tasks FROM families ORDER BY name")}

    # --------------------------------------------------------------- tags

    def add_tags(self, task: str, tags: list[str]) -> None:
        bad = [t for t in tags if not TAG_RE.fullmatch(t)]
        if bad:
            raise ValueError(f"tags are lowercase letters, digits, '_', '.', '-' (up to 40): {bad}")
        with self.tx() as db:
            db.executemany("INSERT OR IGNORE INTO task_tags VALUES (?,?)", [(task, t) for t in tags])

    def remove_tags(self, task: str, tags: list[str]) -> None:
        with self.tx() as db:
            db.executemany("DELETE FROM task_tags WHERE task=? AND tag=?", [(task, t) for t in tags])

    def tags(self) -> dict[str, list[str]]:
        """{task: [tags]} for every tagged task."""
        out: dict[str, list[str]] = {}
        for task, tag in self.q("SELECT task, tag FROM task_tags ORDER BY task, tag"):
            out.setdefault(task, []).append(tag)
        return out

    def group_view(self, gid: str, agent: str | None = None) -> dict | None:
        """A family submission: per-dataset results plus an equal-weight combined
        headline. Pending until every dataset has reported, with those that have in `partial`."""
        q = ("SELECT task, status, result FROM submissions WHERE group_id=? AND split='validation'"
             + (" AND agent=?" if agent else "") + " ORDER BY task")
        rows = self.q(q, (gid, agent) if agent else (gid,))
        return _summary(gid, rows, validation=True) if rows else None

    def agent_submissions(self, agent: str) -> list[dict]:
        """Every validation submission of one attempt, oldest first: a family submission once,
        with each dataset's result, in group_view's shape plus `created`. Operator only.
        The optional `manifest_id` identifies the submitted bundle, not a released score.
        Include it only for an unambiguous, committed validation submission."""
        groups = self.q("SELECT COALESCE(group_id, id), MIN(created) FROM submissions WHERE agent=? "
                        "AND split='validation' AND status NOT IN ('uploading', 'uploading_final') "
                        "GROUP BY COALESCE(group_id, id) ORDER BY MIN(created)", (agent,))
        out = []
        for gid, created in groups:
            rows = self.q("SELECT task, status, result, manifest_id, group_id FROM submissions "
                          "WHERE COALESCE(group_id, id)=? "
                          "AND agent=? AND split='validation' ORDER BY task", (gid, agent))
            view = {**_summary(gid, [r[:3] for r in rows], validation=True), "created": created}
            # Read identity and results together. Never pick one child's manifest for
            # mixed groups, duplicate tasks or a standalone id colliding with a group.
            mid = rows[0][3] if rows else None
            if (isinstance(mid, str) and re.fullmatch(r"[0-9a-f]{64}", mid)
                    and len(set(view["tasks"])) == len(rows)
                    and all(r[1] in ("queued", "assigned", "done") and r[3:] == rows[0][3:]
                            for r in rows)):
                view["manifest_id"] = mid
            out.append(view)
        return out

    def all_submissions(self, after: int = 0, limit: int = 2000) -> dict:
        """Every submission row (one per dataset; validation and final), oldest first, a page at
        a time: who submitted it, which node scored it and the headline score or error code.
        `next` is the `after` of the following page, None on the last. Operator only (the ops
        page lists the hub's whole record)."""
        names = dict(self.q("SELECT id, name FROM nodes"))
        rows = self.q("SELECT rowid, id, group_id, task, agent, kind, split, status, created, node_id, result "
                      "FROM submissions WHERE rowid > ? ORDER BY rowid LIMIT ?", (after, limit))
        out = []
        for _, sid, gid, task, agent, kind, split, status, created, nid, res in rows:
            r = json.loads(res) if res else {}
            ok = r.get("status") == "ok"
            out.append({"id": sid, "group": gid, "task": task, "agent": agent, "kind": kind, "split": split,
                        "status": status, "created": created, "node": names.get(nid) or r.get("node") or nid,
                        "headline": r.get("headline") if ok else None,
                        "value": (r.get("metrics") or {}).get(r.get("headline")) if ok else None,
                        "error": (r.get("error") or {}).get("code") if r else None})
        return {"submissions": out, "next": rows[-1][0] if len(rows) == limit else None}

    def final_view(self, sid: str) -> dict | None:
        """The latest final (test set) evaluation of each dataset of a submission, in
        group_view's shape. Operator only."""
        children = [r[0] for r in self.q("SELECT id FROM submissions WHERE group_id=? "
                                         "AND split='validation' ORDER BY task", (sid,))]
        latest = [f[-1] for f in map(self._finals_of, children or [sid]) if f]
        rows = [self.q("SELECT task, status, result FROM submissions WHERE id=?", (f,), one=True) for f in latest]
        return _summary(sid, sorted(rows)) if rows else None

    # ----------------------------------------------------------- enrollment

    def code_for(self, task: str) -> str | None:
        """The task's connect code (one per task, for good), unless revoked. Codes that add
        another node to the task (add_node_code) are not it."""
        row = self.q("SELECT code FROM enrollments WHERE task=? AND extra=0 "
                     "AND (used_by IS NULL OR used_by <> 'revoked') ORDER BY created DESC LIMIT 1",
                     (task,), one=True)
        return row[0] if row else None

    def add_enrollment(self, task_dir: Path) -> tuple[str, Contract]:
        """Package a task folder: contract, scorer, and any other files it uses, in
        subfolders too (e.g. a gene-panel labels file, a reference .npy). Example
        bundles are not shipped.

        A task keeps one code: enrolling an existing task id again updates its
        package (version + 1) behind the same code. A connected provider's node
        then reports an update, which the provider reviews and approves with
        `bmb-eval update`; until then it keeps serving the approved version."""
        c = Contract.load(task_dir / "contract.yaml")
        if (why := _one_node_only(c)) and self.q("SELECT 1 FROM enrollments WHERE task=? AND extra=1 AND "
                                                 "(used_by IS NULL OR used_by <> 'revoked')", (c.id,)):
            raise ValueError(f"task {c.id} has several nodes, and this version {why}")
        files = self.package_files(task_dir)
        code = self.code_for(c.id)
        if code:
            # Every node serving the task gets the update, each behind its own code.
            self.q("UPDATE enrollments SET files=?, version=version+1 WHERE task=? "
                   "AND (used_by IS NULL OR used_by <> 'revoked')", (json.dumps(files), c.id))
        else:
            code = new_code()
            self.q("INSERT INTO enrollments (code, task, files, created, used_by, version) "
                   "VALUES (?,?,?,?,NULL,1)", (code, c.id, json.dumps(files), time.time()))
        return code, c

    @staticmethod
    def package_files(task_dir: Path) -> dict[str, str | dict]:
        """Every file in the task folder, subfolders included, keyed by its path
        relative to the folder. Text files as text; anything else (.npy, .parquet,
        ...) as {"base64": ...}. Hidden files, caches and the example bundle/ are left out."""
        files, total = {}, 0
        for p in sorted(task_dir.rglob("*")):
            rel = p.relative_to(task_dir)
            if (not p.is_file() or rel.parts[0] == "bundle" or "__pycache__" in rel.parts
                    or any(part.startswith(".") for part in rel.parts)):
                continue
            raw = p.read_bytes()
            total += len(raw)
            if total > MAX_PACKAGE_BYTES:
                raise ValueError(f"The task folder {task_dir} holds more than {MAX_PACKAGE_BYTES >> 20} MB "
                                 "of files; task packages are for contracts, scorers and small reference files.")
            try:
                files[rel.as_posix()] = raw.decode()
            except UnicodeDecodeError:
                files[rel.as_posix()] = {"base64": base64.b64encode(raw).decode()}
        return files

    def add_node_code(self, task: str) -> tuple[str, Contract]:
        """A connect code that adds one more node to an enrolled task, with the same package
        and version. Jobs then go to whichever of its nodes asks first, so a busy task isn't
        limited to one machine. Refused for a task its nodes would score differently
        (_one_node_only)."""
        code = self.code_for(task)
        if not code:
            raise KeyError(f"no task {task!r} on this hub")
        _, files, _, version = self.enrollment(code)
        c = _package_contract(files)
        if why := _one_node_only(c):
            raise ValueError(f"task {task} {why}")
        new = new_code()
        self.q("INSERT INTO enrollments (code, task, files, created, used_by, version, extra) "
               "VALUES (?,?,?,?,NULL,?,1)", (new, task, json.dumps(files), time.time(), version))
        return new, c

    def enrollment(self, code: str) -> tuple[str, dict, str | None, int] | None:
        row = self.q("SELECT task, files, used_by, version FROM enrollments WHERE code=?", (code,), one=True)
        return (row[0], json.loads(row[1]), row[2], row[3]) if row else None

    def task_versions(self, node_id: str) -> dict[str, int]:
        """Current package version of each task this node serves."""
        return {t: v for t, v in self.q(
            "SELECT e.task, MAX(e.version) FROM enrollments e JOIN node_tasks n ON n.task = e.task "
            "WHERE n.node_id=? AND e.used_by=? GROUP BY e.task", (node_id, node_id))}

    def activate(self, code: str, node_id: str | None, name: str, *, isolated: bool = False,
                 upload_challenge: str | None = None) -> dict:
        """Bind the code's task to a node, creating the node if needed."""
        e = self.enrollment(code)
        # Reusable by the node it's bound to (re-runs, updates); any other
        # machine is refused once it's been used.
        if e is None or e[2] == "revoked" or (e[2] is not None and e[2] != node_id):
            raise KeyError("code unknown or already used by another machine")
        task = e[0]
        pilot = self.setting("sealed_pilot:"+task)
        if pilot and not isolated:
            raise KeyError("This enrollment requires the isolated uploader; no connection was claimed")
        if isolated and not pilot:
            raise KeyError("No pilot release for this task")
        if node_id:
            pinned = self.setting("sealed_isolation:"+node_id)
            if pinned and (not isolated or pinned["task"]!=task):
                raise KeyError("This node is dedicated to an isolated enrollment")
            if isolated:
                served = {x[0] for x in self.q("SELECT task FROM node_tasks WHERE node_id=?", (node_id,))}
                if served-{task} or (not pinned and served):
                    raise KeyError("Existing node cannot be repurposed; use a dedicated enrollment")
        owners = {r[0] for r in self.q("SELECT node_id FROM node_tasks WHERE task=?", (task,))}
        extra = self.q("SELECT extra FROM enrollments WHERE code=?", (code,), one=True)[0]
        attempt = None
        if task == enable_shared.TASK and (
            enable_shared.NODE in owners or node_id == enable_shared.NODE
            or scorer_drain.reconnect_held(self)
        ):
            if not (isolated and not extra and e[2] == node_id == enable_shared.NODE
                    and owners == {node_id}):
                raise KeyError("Reconcile the original dedicated connection first.")
            if upload_challenge is not None:
                if not scorer_drain._valid_ticket(upload_challenge):
                    raise ValueError("No verified upload request.")
                attempt = scorer_drain.reserve_reconnect(self, node_id, code)
            elif scorer_drain.reconnect_held(self):
                raise ValueError("Upload window unavailable.")
        out = {"task": task}
        if attempt is not None:
            out.update(upload_attempt=attempt,upload_challenge=upload_challenge)
        if node_id is None:
            node_id = "node_" + secrets.token_hex(6)
            secret = "bmbn_" + secrets.token_urlsafe(32)
            self.q("INSERT INTO nodes (id, secret_sha256, name, created, last_seen, accepting) "
                   "VALUES (?,?,?,?,NULL,0)", (node_id, _h(secret), name, time.time()))
            out["secret"] = secret
        # A task's own code binds one node; each further node needs a code made for it.
        # A node that already serves the task may re-run its code (`bmb-eval update`).
        if owners and node_id not in owners and not extra:
            raise KeyError("task is already served by another node")
        # Enable re-approval precedes a large encrypted upload. Keep advertising
        # the last sealed worker's contract until its successor reports the new one.
        if not (isolated and task == enable_shared.TASK and node_id == enable_shared.NODE
                and e[2] == node_id and node_id in owners):
            self.q("INSERT OR REPLACE INTO node_tasks VALUES (?,?,NULL)", (task, node_id))
        if isolated:
            self.set_setting("sealed_isolation:"+node_id,{"task":task,"namespace":_h("bmb-stream:"+code)[:16]})
        # Each activation (a provider re-running their command) restarts the stall clock
        # and re-arms the stall alert, so a second stalled attempt is reported too.
        self.q("UPDATE enrollments SET used_by=?, activated=? WHERE code=?", (node_id, time.time(), code))
        alerted = self.setting("stall_alerted") or {}
        if alerted.pop(code, None) is not None:
            self.set_setting("stall_alerted", alerted)
        out["node_id"] = node_id
        return out

    def retire(self, task: str, apply: bool = False) -> dict[str, int]:
        """Remove a task from the hub: its codes, its node binding, unfinished
        submissions, family membership, tags, setup reports, and any node left serving
        nothing. Finished results stay as history. Dry run unless `apply`; with it,
        hub.db is backed up first. Returns how many of each would go (or went)."""
        codes = [r[0] for r in self.q("SELECT code FROM enrollments WHERE task=?", (task,))]
        nodes = [r[0] for r in self.q("SELECT node_id FROM node_tasks WHERE task=?", (task,))]
        orphans = [n for n in nodes if self.q("SELECT COUNT(*) FROM node_tasks WHERE node_id=? AND task<>?",
                                              (n, task), one=True)[0] == 0]
        marks = ",".join("?" * len(codes)) or "NULL"
        counts = {
            "codes": len(codes),
            "node bindings": len(nodes),
            "unfinished submissions": self.q("SELECT COUNT(*) FROM submissions WHERE task=? AND status<>'done'",
                                             (task,), one=True)[0],
            "families": sum(task in t for t in self.families().values()),
            "tags": len(self.tags().get(task, [])),
            "setup reports": self.q(f"SELECT COUNT(*) FROM setup_reports WHERE code IN ({marks})", codes,
                                    one=True)[0],
            "nodes left serving nothing": len(orphans),
        }
        if not apply:
            return counts
        with self._conn() as db:
            local_backup(db, self.state, f"retire-{task}")
        with self.tx() as db:
            db.execute(f"DELETE FROM setup_reports WHERE code IN ({marks})", codes)
            db.execute("DELETE FROM enrollments WHERE task=?", (task,))
            db.execute("DELETE FROM node_tasks WHERE task=?", (task,))
            db.execute("DELETE FROM task_tags WHERE task=?", (task,))
            db.execute("DELETE FROM submissions WHERE task=? AND status<>'done'", (task,))
            _prune_manifests(db)
        for name, tasks in self.families().items():
            if task in tasks:
                self.set_family(name, [t for t in tasks if t != task])
        alerted = self.setting("stall_alerted") or {}
        if set(alerted) & set(codes):
            self.set_setting("stall_alerted", {c: t for c, t in alerted.items() if c not in codes})
        for n in orphans:
            self.q("DELETE FROM nodes WHERE id=?", (n,))
            self.q("DELETE FROM settings WHERE key=?", (f"sealed_launch:{n}",))
        return counts

    def is_sealed(self, node_id: str) -> bool:
        """A sealed (confidential) node: it has bucket pointers, or was named by
        connect-confidential (which names it sealed-<project>) before uploading."""
        row = self.q("SELECT name, confidential FROM nodes WHERE id=?", (node_id,), one=True)
        return bool(row and (row[1] or row[0].startswith("sealed-")))

    # ------------------------------------------------------- setup problems

    def report_setup(self, code: str, step: str, reason: str, detail: str = "") -> str:
        """Record a provider's failed connect. Returns the task id. Raises KeyError
        for an unknown or revoked code, ValueError for anything off the fixed lists."""
        e = self.enrollment(code)
        if e is None or e[2] == "revoked":
            raise KeyError("code unknown")
        if step not in SETUP_STEPS or reason not in SETUP_REASONS or (
                detail and not SETUP_DETAIL_RE.fullmatch(detail)):
            raise ValueError("step, reason or detail not recognized")
        self.q("INSERT INTO setup_reports VALUES (?,?,?,?,?)", (code, step, reason, detail, time.time()))
        # A code's reports are capped, so a leaked code can't fill the disk.
        self.q("DELETE FROM setup_reports WHERE code=? AND rowid NOT IN (SELECT rowid FROM "
               "setup_reports WHERE code=? ORDER BY at DESC LIMIT 20)", (code, code))
        return e[0]

    def setup_problems(self, now: float | None = None) -> list[dict]:
        """Setups that need a look: each code's latest failure report (last 7 days),
        and codes used over STALL_S ago whose machine never finished connecting
        (no upload for a sealed one, never polled for a provider's own machine)."""
        now = now or time.time()
        out = []
        for code, task, step, reason, detail, at, used, seen, sealed in self.q(
                "SELECT r.code, e.task, r.step, r.reason, r.detail, MAX(r.at), e.used_by, n.last_seen, "
                "n.confidential FROM setup_reports r JOIN enrollments e ON e.code = r.code "
                "LEFT JOIN nodes n ON n.id = e.used_by WHERE r.at > ? GROUP BY r.code", (now - 7 * 86400,)):
            done = bool(seen or sealed)
            out.append({"kind": "failed", "code": code, "task": task, "step": step, "reason": reason,
                        "detail": detail, "at": at, "resolved": done})
        reported = {p["code"] for p in out}
        for code, task, at, name in self.q(
                "SELECT e.code, e.task, COALESCE(e.activated, n.created), n.name FROM enrollments e "
                "JOIN nodes n ON n.id = e.used_by WHERE n.last_seen IS NULL AND n.confidential IS NULL "
                "AND COALESCE(e.activated, n.created) < ?", (now - STALL_S,)):
            if code not in reported:
                out.append({"kind": "stalled", "code": code, "task": task, "at": at,
                            "sealed": (name or "").startswith("sealed-")})
        return out


def cached_download(cache: Path, kind: str, release: str, name: str) -> Path | None:
    """A GitHub release file (see DOWNLOADS), fetched once and kept. None if it doesn't exist."""
    import urllib.error
    import urllib.request
    if ".." in (release, name):
        return None
    path = cache / kind / release / name
    if path.is_file():
        return path
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{name}.{secrets.token_hex(4)}")
    try:
        url = f"{DOWNLOADS[kind]}/{urllib.parse.quote(release)}/{urllib.parse.quote(name)}"
        with urllib.request.urlopen(url, timeout=60) as r, \
                tmp.open("wb") as f:
            n = 0
            while chunk := r.read(1 << 20):
                n += len(chunk)
                if n > MAX_DOWNLOAD:
                    raise ValueError("too large")
                f.write(chunk)
        tmp.replace(path)
        return path
    except (urllib.error.URLError, ValueError, OSError):
        tmp.unlink(missing_ok=True)
        return None


def code_tarball(root: Path, rel: dict | None = None) -> bytes | None:
    """The node code providers install, built from this checkout, with release.json
    saying which release it is. Byte-for-byte the same for the same files (no
    timestamps or owners), so its sha256 identifies the release (GET /release)."""
    if not (root / "setup.sh").is_file():
        return None
    include = ["pyproject.toml", "README.md", "setup.sh", "bmb-eval", "sandbox", "src", "docs",
               "deploy/confidential/verify-image.sh", "deploy/confidential/verify-client.py"]

    def clean(ti: tarfile.TarInfo) -> tarfile.TarInfo | None:
        if "__pycache__" in ti.name or ti.name.endswith(".pyc"):
            return None
        ti.mtime = 0
        ti.uid = ti.gid = 0
        ti.uname = ti.gname = ""
        ti.mode = 0o755 if ti.isdir() or ti.mode & 0o100 else 0o644
        return ti

    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0) as gz, \
            tarfile.open(fileobj=gz, mode="w") as tar:
        for name in include:            # tarfile walks directories in sorted order
            p = root / name
            if p.exists():
                tar.add(p, arcname=name, filter=clean)
        if rel:
            data = (json.dumps(rel) + "\n").encode()
            ti = tarfile.TarInfo("release.json")
            ti.size, ti.mode = len(data), 0o644
            tar.addfile(ti, io.BytesIO(data))
    return buf.getvalue()


def published_image(state: Path, expected_stamp: str | None) -> dict | None:
    """The sandbox image this hub publishes: its sha256 and size, the stamp it was
    built with (deploy/gcp/hub-deploy.sh), and whether that is this code's stamp.
    None until an image has been published."""
    tar = state / "sandbox-image.tar"
    sums = tar.with_suffix(".tar.sha256")
    if not tar.is_file() or not sums.is_file():
        return None
    stamp_file = state / "sandbox-image.stamp"
    stamp = stamp_file.read_text().strip() if stamp_file.is_file() else None
    return {"sha256": sums.read_text().split()[0], "bytes": tar.stat().st_size,
            "stamp": stamp, "current": stamp is not None and stamp == expected_stamp}


def _digest(body: bytes) -> dict:
    return {"sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body)}


# --------------------------------------------------------------------- HTTP

PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title}</title>
<style>
  :root {{ --fg:#1d2330; --muted:#5b6475; --bg:#ffffff; --code:#f4f6f9; --line:#e3e7ee; --link:#1f5fbf; }}
  @media (prefers-color-scheme: dark) {{
    :root {{ --fg:#e6e9ef; --muted:#a3abb9; --bg:#14171c; --code:#1e232b; --line:#2c323c; --link:#7fb0ff; }}
  }}
  body {{ margin:0; background:var(--bg); color:var(--fg);
         font:16px/1.6 -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; }}
  main {{ max-width:760px; margin:0 auto; padding:40px 20px 80px; }}
  h1 {{ font-size:1.9em; line-height:1.25; margin:0 0 .4em; }}
  h2 {{ font-size:1.3em; margin:2em 0 .5em; padding-top:.4em; border-top:1px solid var(--line); }}
  a {{ color:var(--link); }}
  code {{ background:var(--code); padding:.1em .35em; border-radius:4px; font-size:.92em; }}
  pre {{ background:var(--code); padding:14px 16px; border-radius:8px; overflow-x:auto; line-height:1.45; }}
  pre code {{ background:none; padding:0; }}
  blockquote {{ margin:1em 0; padding:.2em 1em; border-left:3px solid var(--line); color:var(--muted); }}
  table {{ border-collapse:collapse; width:100%; margin:1em 0; display:block; overflow-x:auto; }}
  th, td {{ border:1px solid var(--line); padding:6px 10px; text-align:left; vertical-align:top; }}
  th {{ background:var(--code); }}
</style></head>
<body><main>
{body}
</main></body></html>"""


def render_page(md_text: str, public_url: str) -> bytes:
    """A docs/ Markdown file as a web page, with the hub's real address filled in."""
    text = md_text.replace("https://<hub address>", public_url)
    try:
        import markdown
        body = markdown.markdown(text, extensions=["tables", "fenced_code"])
    except ImportError:   # hub installed without the [hub] extra: still readable
        import html
        body = f"<pre>{html.escape(text)}</pre>"
    title = next((ln[2:].strip() for ln in text.splitlines() if ln.startswith("# ")), "BioModelBench")
    return PAGE.format(title=title, body=body).encode()


SIGN_THREADS = 32


def _concurrently(fn, items: list) -> list:
    from concurrent.futures import ThreadPoolExecutor
    if len(items) <= 4:
        return [fn(x) for x in items]
    with ThreadPoolExecutor(min(SIGN_THREADS, len(items))) as ex:
        return list(ex.map(fn, items))


def _held_check(blobs, agent: str, uniq: list[dict]) -> list[bool]:
    """Whether the hub holds each file. A store that can list an agent's files (GCSBlobs.held)
    answers with one listing; otherwise one existence check per file, run concurrently."""
    if hasattr(blobs, "held"):
        held = blobs.held(agent)
        return [held.get(f["sha256"]) == f["size"] for f in uniq]
    return _concurrently(lambda f: blobs.has(agent, f["sha256"], f["size"]), uniq)


def plan_uploads(blobs, agent: str, files: list[dict]) -> list[dict]:
    """An upload URL for each distinct file the hub doesn't hold yet. Existence checks and
    signatures are GCS/IAM calls (~0.1 s each): one by one, a 1,482-file bundle took minutes,
    the client timed out and retried, and each retry left another submission stuck uploading.
    Existence comes from one listing (_held_check); only the missing files are signed."""
    uniq = list({f["sha256"]: f for f in files}.values())
    todo = [f for f, h in zip(uniq, _held_check(blobs, agent, uniq)) if not h]
    return _concurrently(lambda f: {"sha256": f["sha256"], "size": f["size"],
                                    **blobs.upload(agent, f["sha256"], f["size"])}, todo)


def missing_blobs(blobs, agent: str, files: list[dict]) -> list[str]:
    """Distinct files of a submission the hub doesn't hold."""
    uniq = list({f["sha256"]: f for f in files}.values())
    return sorted(f["sha256"] for f, h in zip(uniq, _held_check(blobs, agent, uniq)) if not h)


def sign_all(blobs, agent: str, files: list[dict]) -> dict[str, dict]:
    """A download link per distinct file. Normally a lookup: Presigner signed them when the
    upload was committed. Any that aren't ready are signed here, concurrently: on GCS each
    signature is an IAM API call (~0.1 s), and a 1,482-file bundle took minutes one by one,
    past the node's 60 s read timeout, so the job was handed out, timed out and requeued
    over and over."""
    uniq = {f["sha256"]: f for f in files}
    out = {sha: blobs.signed(agent, sha) for sha in uniq}
    todo = [f for sha, f in uniq.items() if out[sha] is None]
    for f, link in zip(todo, _concurrently(lambda f: blobs.download(agent, f["sha256"], f["size"]), todo)):
        out[f["sha256"]] = link
    return out


class Presigner:
    """Signs a queued job's download links before a node asks for it, so the hand-out
    (/v1/node/next) only looks them up. Signing them in the hand-out (3,063 links for one
    bundle on 2026-10-30) outlasted the node's 60 s read timeout, and the requeued job started
    over at the next poll. Links are signed when an upload is committed, then checked every
    RENEW_S while the job waits and renewed when under 2 * RENEW_S of reuse is left, so one
    handed out still has at least URL_REUSE_MIN to run (2 * RENEW_S stays under the
    URL_TTL - URL_REUSE_MIN a new link has, or every check would re-sign everything)."""

    def __init__(self, store: HubStore, blobs):
        from concurrent.futures import ThreadPoolExecutor
        self.store, self.blobs = store, blobs
        # Bundles one at a time, each with SIGN_THREADS signatures in flight: however many
        # uploads commit at once, the hub's threads and the IAM quota stay bounded.
        self._bundles = ThreadPoolExecutor(1, thread_name_prefix="presign")
        self._files = ThreadPoolExecutor(SIGN_THREADS, thread_name_prefix="presign-file")
        self._checked: dict[tuple[str, str], float] = {}   # (agent, manifest id) -> next check
        self._lock = threading.Lock()

    def warm(self, agent: str, mid: str):
        """Queue the signing of a bundle's links for an agent, unless done within RENEW_S."""
        now = time.time()
        with self._lock:
            if self._checked.get((agent, mid), 0) > now:
                return None
            self._checked[(agent, mid)] = now + RENEW_S   # claimed: a second caller skips it
        return self._bundles.submit(self._warm, agent, mid)

    def _warm(self, agent: str, mid: str) -> None:
        try:
            owner = finish_reuse.for_job(self.store, agent, mid)
            files = list({f["sha256"]: f for f in self.store.manifest(mid)["files"]}.values())
            list(self._files.map(lambda f: self.blobs.download(owner, f["sha256"], f["size"],
                                                               ahead=2 * RENEW_S), files))
        except Exception as e:
            with self._lock:
                self._checked.pop((agent, mid), None)       # the next sweep tries again
            if enable_once.reserved(agent):
                print(f"[bmb-hub] one-shot signing failed: {type(e).__name__}", flush=True)
                return
            print(f"[bmb-hub] signing links for {mid[:12]} failed: {type(e).__name__}: {e}", flush=True)
        else:
            if enable_once.reserved(agent):
                # A later cache eviction must not delay the only claim by RENEW_S.
                # For this bundle deduplicate only in-flight work, not cache misses.
                with self._lock:
                    self._checked.pop((agent, mid), None)

    def ready_once(self, lease: dict) -> tuple[dict, dict] | None:
        """Snapshot usable links before consuming the one-shot claim. Never sign inline."""
        mid = lease["mid"]
        agent = enable_once.PREFIX + mid
        if not lease["started"] <= time.time() < lease["expires"]:
            return None
        row = self.store.q(
            "SELECT m.manifest FROM submissions s JOIN manifests m ON m.id=s.manifest_id "
            "WHERE s.id=? AND s.agent=? AND s.manifest_id=? AND s.task=? AND s.kind='baseline' "
            "AND s.split='validation' AND s.status IN ('once_starting','once_ready')",
            (lease["sid"], agent, mid, enable_shared.TASK), one=True)
        if not row:
            return None
        manifest = json.loads(row[0])
        if manifest_id(manifest) != mid:
            return None
        links = {}
        for sha in dict.fromkeys(f["sha256"] for f in manifest["files"]):
            link = self.blobs.signed(agent, sha)
            if not (isinstance(link, dict) and isinstance(link.get("url"), str) and link["url"]):
                self.warm(agent, mid)
                return None
            links[sha] = link
        return manifest, links

    def sweep(self) -> None:
        """Warm every queued job's bundle: renewals, finals (queued by request_final, not a
        commit), and everything after a restart (signed links are kept in memory)."""
        now = time.time()
        with self._lock:
            self._checked = {k: t for k, t in self._checked.items() if t > now}
        for agent, mid in self.store.q("SELECT DISTINCT agent, manifest_id FROM submissions "
                                       "WHERE result IS NULL AND status IN ('queued','once_starting','once_ready')"):
            if enable_once.reserved(agent):
                lease = self.store.setting(enable_once.LEASE)
                if lease is not None and lease["mid"] == mid:
                    self.ready_once(lease)
            else:
                self.warm(agent, mid)


def flat_package(files: dict) -> bool:
    """True when a task package is only top-level text files (what old clients read)."""
    return all("/" not in name and isinstance(body, str) for name, body in files.items())


# ------------------------------------------------------------ operator alerts

SETUP_STEP_TEXT = {
    "start": "starting", "gcloud_check": "checking the Google Cloud CLI",
    "fetch_task": "fetching the task", "sandbox_image": "getting the sandbox image",
    "data_check": "checking their data", "hardware_check": "checking the machine",
    "selftest": "the security self-test", "review": "the approval screen",
    "activate": "activating the code", "cloud_setup": "setting up their Google Cloud key and storage",
    "upload": "encrypting and uploading", "notify": "telling the hub about the upload",
    "start_service": "starting the background service"}


OPS_HUB_PAGE = "https://biomodelbench.org/ops/hub/"   # the operator page: nodes, datasets, setups


def alert(store: HubStore, text: str) -> None:
    """Post to BioModelBench's alert webhook (`bmb-hub alerts --webhook URL`), if set.
    Slack-compatible ({"text": ...}); Teams and most incident tools accept it too. The webhook
    message ends with the operator page's address, where the node or setup can be looked up."""
    print(f"[bmb-hub alert] {text}", flush=True)
    url = (store.setting("alerts") or {}).get("webhook")
    if not url:
        return
    import urllib.request
    req = urllib.request.Request(url, data=json.dumps({"text": f"[bmb-hub] {text}\n{OPS_HUB_PAGE}"}).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    try:
        urllib.request.urlopen(req, timeout=10).read()
    except Exception as e:
        print(f"[bmb-hub alert] webhook failed: {type(e).__name__}", flush=True)


def alert_setup_failure(store: HubStore, code: str, task: str, step: str, reason: str,
                        detail: str) -> None:
    text = (f"setup failed for task {task} (code {code}) at {SETUP_STEP_TEXT.get(step, step)}: "
            f"{reason}" + (f" ({detail})" if detail else ""))
    threading.Thread(target=alert, args=(store, text), daemon=True).start()


def stalled_hint(prob: dict) -> str:
    """A stalled setup got past the approval screen (the code was activated), so what's
    missing is the step after it: the sealed upload, or the provider's background node."""
    if prob.get("sealed"):
        return ("the provider approved it, but the encrypted upload never completed; ask them to run "
                "the same command again")
    return ("the provider approved it, but their machine's background service never checked in "
            "(not started, or no way out to the hub: proxy, firewall, certificate); ask them for the "
            "output of `~/bmb-eval/bmb-eval status` and `journalctl --user -u bmb-eval -n 30`, or to "
            "run the same command again")


def check_stalled(store: HubStore, now: float | None = None) -> None:
    """Alert once per code whose setup was started but never finished (STALL_S)."""
    now = now or time.time()
    seen = store.setting("stall_alerted") or {}
    for prob in store.setup_problems(now):
        if prob["kind"] == "stalled" and prob["code"] not in seen:
            alert(store, f"setup for task {prob['task']} (code {prob['code']}) was started "
                         f"{int((now - prob['at']) // 60)} min ago and never finished; "
                         f"{stalled_hint(prob)}")
            seen[prob["code"]] = now
    store.set_setting("stall_alerted", seen)


def every(seconds: int, what: str, fn, *, stop=None) -> threading.Thread:
    """Run fn now and then every `seconds` in a background thread, reporting failures."""
    def run():
        while stop is None or not stop.is_set():
            try:
                fn()
            except Exception as e:
                print(f"[bmb-hub] {what} failed: {type(e).__name__}: {e}", flush=True)
            if stop is None:
                time.sleep(seconds)
            elif stop.wait(seconds):
                return
    t = threading.Thread(target=run, daemon=True)
    t.start()
    return t


def watch_stalled(store: HubStore, every_s: int = 300, *, stop=None) -> threading.Thread:
    return every(every_s, "stall check", lambda: check_stalled(store), stop=stop)


def drop_abandoned(store: HubStore) -> None:
    if n := store.drop_abandoned():
        print(f"[bmb-hub] dropped {n} uploads not committed within {ABANDON_S // 3600} h", flush=True)


def make_handler(store: HubStore, blobs, public_url: str, repo_root: Path, max_bundle_gb: int):
    max_bundle = max_bundle_gb << 30
    rel = release.info(repo_root)
    expected_stamp = sandbox_stamp(repo_root)
    tarball = code_tarball(repo_root, rel)
    install_sh = repo_root / "install.sh"
    confidential_sh = repo_root / "confidential.sh"
    # A running Hub serves one matching installer and tarball even if the
    # checkout on disk is updated before this process stops.
    sealed_script = None
    if confidential_sh.is_file() and tarball:
        sealed_script = (confidential_sh.read_text().replace("__BMB_HUB__", public_url)
                         .replace("__BMB_CLIENT_SHA256__", hashlib.sha256(tarball).hexdigest()).encode())
    verify_sh = repo_root / "deploy" / "confidential" / "verify-image.sh"
    pages = {"/guide": repo_root / "docs" / "PROVIDER_SETUP.md"}
    image_tar = store.state / "sandbox-image.tar"
    presigner = Presigner(store, blobs)

    def release_view() -> dict:
        """GET /release: which release this is, and the sha256 of each download. The
        image's entry is None until deploy/gcp/hub-deploy.sh has published one."""
        files = {}
        if install_sh.is_file():
            files["install.sh"] = _digest(install_sh.read_text().replace("__BMB_HUB__", public_url).encode())
        if sealed_script:
            files["confidential.sh"] = _digest(sealed_script)
        if tarball:
            files["bmb-eval.tar.gz"] = _digest(tarball)
        files["sandbox-image.tar"] = published_image(store.state, expected_stamp)
        return {**rel, "sandbox_stamp": expected_stamp, "files": files}

    class Handler(BaseHTTPRequestHandler):
        server_version = "bmb-hub"
        sys_version = ""

        def log_message(self, fmt, *args):
            pass

        # ------------------------------------------------------- plumbing

        _head = False   # HEAD request: send headers only

        def _send(self, code: int, obj=None, body: bytes | None = None,
                  ctype: str = "application/json", *, lane_busy: bool | None = None) -> None:
            if obj is not None:
                body = json.dumps(obj).encode()
            body = body or b""
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            if lane_busy is not None:
                self.send_header(enable_lanes.BUSY, "1" if lane_busy else "0")
            self.end_headers()
            if not self._head:
                self.wfile.write(body)

        def _err(self, status: int, code: str, message: str, **extra) -> None:
            self._send(status, {"error": {"code": code, "message": message, **extra}})

        def _bearer(self) -> str:
            h = self.headers.get("Authorization", "")
            return h[7:] if h.startswith("Bearer ") else ""

        def _json_body(self, cap: int = MAX_JSON_BYTES):
            n = int(self.headers.get("Content-Length", "0") or 0)
            if n > cap:
                raise ValueError("body too large")
            return json.loads(self.rfile.read(n) or b"{}")

        def _send_file(self, path: Path, ctype: str) -> None:
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(path.stat().st_size))
            self.end_headers()
            if self._head:
                return
            with path.open("rb") as f:
                while chunk := f.read(8 << 20):
                    self.wfile.write(chunk)

        def _path(self) -> tuple[str, dict]:
            p, _, qs = self.path.partition("?")
            return p, dict(x.split("=", 1) for x in qs.split("&") if "=" in x)

        # ---------------------------------------------------------- routes

        def do_GET(self):
            p, qs = self._path()
            if p == "/install.sh" and install_sh.is_file():
                body = install_sh.read_text().replace("__BMB_HUB__", public_url).encode()
                return self._send(200, body=body, ctype="text/x-shellscript")
            if p == "/confidential.sh" and sealed_script:
                return self._send(200, body=sealed_script, ctype="text/x-shellscript")
            if p == "/v1/confidential/provenance":
                prov = store.setting("sealed_pilot_provenance:"+qs["task"] if "task" in qs else "confidential_provenance")
                return self._send(200, prov) if prov else self._err(404, "not_found", "No provenance.")
            if p == "/verify-image.sh" and verify_sh.is_file():
                scope = qs.get("task","")
                if scope and not re.fullmatch(r"[A-Za-z0-9_-]{1,100}",scope):
                    return self._err(400,"invalid","Invalid task identifier.")
                body = verify_sh.read_text().replace("__PILOT_QUERY__", "?task="+scope if scope else "").replace(
                    '${BMB_HUB:-https://eval.biomodelbench.org}', f"${{BMB_HUB:-{public_url}}}").encode()
                return self._send(200, body=body, ctype="text/x-shellscript")
            if p == "/v1/confidential":
                # The sealed-node image providers approve (public: its digest is the point).
                conf = store.setting("sealed_pilot:"+qs["task"] if "task" in qs else "confidential")
                return self._send(200, conf) if conf else self._err(
                    404, "not_found", "Confidential mode isn't set up on this hub.")
            if p.startswith("/dl/") and (m := DOWNLOAD_RE.fullmatch(urllib.parse.unquote(p))):
                path = cached_download(store.state / "downloads", *m.groups())
                return (self._send_file(path, "application/octet-stream") if path
                        else self._err(404, "not_found", "No such release file."))
            if p == "/bmb-eval.tar.gz" and tarball:
                return self._send(200, body=tarball, ctype="application/gzip")
            if p in pages and pages[p].is_file():
                return self._send(200, body=render_page(pages[p].read_text(), public_url),
                                  ctype="text/html; charset=utf-8")
            if p.removesuffix(".md") in pages and p.endswith(".md"):
                return self._send(200, body=pages[p.removesuffix(".md")].read_bytes(),
                                  ctype="text/markdown; charset=utf-8")
            if p == "/sandbox-image.tar" and image_tar.is_file():
                return self._send_file(image_tar, "application/x-tar")
            if p == "/sandbox-image.tar.sha256" and image_tar.with_suffix(".tar.sha256").is_file():
                return self._send(200, body=image_tar.with_suffix(".tar.sha256").read_bytes(),
                                  ctype="text/plain")
            if p == "/release":
                return self._send(200, release_view())
            if p == "/SHA256SUMS":           # the same checksums, for `sha256sum -c`
                lines = [f"{v['sha256']}  {k}\n" for k, v in release_view()["files"].items() if v]
                return self._send(200, body="".join(lines).encode(), ctype="text/plain")
            if m := re.fullmatch(r"/v1/enroll/([A-Z0-9-]{14})", p):
                e = store.enrollment(m.group(1))
                me = store.node(self._bearer()) if self._bearer() else None
                if e is None or e[2] == "revoked" or (e[2] is not None and e[2] != me):
                    return self._err(404, "code_invalid",
                                     "This connect code is unknown or already connected from another "
                                     "computer. Run the command on that computer, or ask "
                                     "BioModelBench for a new code.")
                if qs.get("format") != "2" and not flat_package(e[1]):
                    # Clients before task folders write each file as top-level text.
                    return self._err(409, "client_outdated",
                                     "This task needs a newer BioModelBench tool. Run the install "
                                     "command from our email again (it updates the tool), then this "
                                     "command.")
                return self._send(200, {"task": e[0], "files": e[1], "version": e[3]})
            if m := re.fullmatch(r"/v1/blobs/([0-9a-f]{64})", p):
                return self._blob_get(m.group(1))
            if p.startswith("/v1/node/"):
                return self._node_get(p, qs)
            if p.startswith("/v1/operator/"):
                return self._operator("GET", p, qs)
            agent = store.agent(self._bearer())
            if agent is None:
                return self._err(401, "unauthorized", "Missing or invalid token.")
            if p == "/v1/tasks":
                now = time.time()
                rows = store.q("SELECT t.task, t.contract, n.last_seen, n.accepting, n.blocked FROM node_tasks t "
                               "JOIN nodes n ON n.id = t.node_id WHERE t.contract IS NOT NULL")
                rank = {"offline": 0, "paused": 1, "online": 2}
                tasks: dict[str, dict] = {}     # a task served by several nodes is listed once
                blocks = {b: set(json.loads(b).get("tasks") or {}) for *_, b in rows if b}
                for task, c, seen, acc, b in rows:
                    state = ("offline" if not seen or now - seen > ONLINE_S
                             else "online" if acc and task not in blocks.get(b, ()) else "paused")
                    if task not in tasks or rank[state] > rank[tasks[task]["node"]]:
                        tasks[task] = {"contract": json.loads(c), "node": state}
                cap, used = store.budget(agent)
                return self._send(200, {"tasks": list(tasks.values()),
                    "families": [{"name": n, "tasks": t} for n, t in store.families().items()],
                    "budget": {"evaluations": cap, "used": used}})
            if m := re.fullmatch(r"/v1/submissions/([\w-]{1,128})", p):
                if group := store.group_view(m.group(1), agent):
                    return self._send(200, group)
                # Final (test set) results are for BioModelBench only, never the agent.
                row = store.q("SELECT id, task, status, result FROM submissions WHERE id=? AND agent=? "
                              "AND split='validation'", (m.group(1), agent), one=True)
                if not row:
                    return self._err(404, "not_found", "No such submission.")
                out = {"submission_id": row[0], "task": row[1], "status": _public_status(row[2])}
                if row[2] == "done":
                    out["result"] = _released(row[3])
                return self._send(200, out)
            self._err(404, "not_found", "No such endpoint.")

        def do_HEAD(self):
            self._head = True
            self.do_GET()

        def do_PUT(self):
            p, qs = self._path()
            m = re.fullmatch(r"/v1/blobs/([0-9a-f]{64})", p)
            if not m or not isinstance(blobs, DiskBlobs):
                return self._err(404, "not_found", "No such endpoint.")
            if store.agent(self._bearer()) is None:
                return self._err(401, "unauthorized", "Missing or invalid token.")
            try:
                size = int(qs.get("size", "-1"))
                n = int(self.headers.get("Content-Length", "-1"))
            except ValueError:
                size = n = -1
            if size < 0 or n != size or size > max_bundle:
                return self._err(400, "bundle_invalid", "Bad upload size.")
            try:
                blobs.cache.put(m.group(1), size, self.rfile.read)
            except EvalError:
                return self._err(400, "bundle_invalid", "Upload does not match its hash.")
            self._send(200, {"ok": True})

        def do_POST(self):
            p, _ = self._path()
            if m := re.fullmatch(r"/v1/enroll/([A-Z0-9-]{14})/report", p):
                # A provider's connect failed: which step, and a reason from a fixed list.
                try:
                    body = self._json_body(MAX_RESULT_BYTES)
                    task = store.report_setup(m.group(1), str(body.get("step", "")),
                                              str(body.get("reason", "")), str(body.get("detail", "")))
                except KeyError:
                    return self._err(404, "not_found", "Unknown code.")
                except ValueError as e:
                    return self._err(400, "invalid", str(e))
                alert_setup_failure(store, m.group(1), task, body["step"], body["reason"],
                                    str(body.get("detail", "")))
                return self._send(204, None)
            if m := re.fullmatch(r"/v1/enroll/([A-Z0-9-]{14})", p):
                try:
                    body = self._json_body()
                    node_id = store.node(self._bearer()) if self._bearer() else None
                    reconnect = node_id == enable_shared.NODE
                    if reconnect and (body.get("upload_protocol") != "enable-v7-1"
                                      or not scorer_drain._valid_ticket(body.get("upload_challenge"))):
                        raise ValueError("This connection needs a verified upload window.")
                    out = store.activate(m.group(1), node_id, str(body.get("name", ""))[:64],
                                         isolated=body.get("isolated") is True,
                                         upload_challenge=body.get("upload_challenge") if reconnect else None)
                except (KeyError, ValueError) as e:
                    return self._err(409, "code_invalid", str(e).strip("'\""))
                print(f"[bmb-hub] enrollment activated for task {out['task']} "
                      f"by node {out['node_id']}", flush=True)
                return self._send(200, out)
            if p.startswith("/v1/node/"):
                return self._node_post(p)
            if p.startswith("/v1/operator/"):
                return self._operator("POST", p)
            agent = store.agent(self._bearer())
            if agent is None:
                return self._err(401, "unauthorized", "Missing or invalid token.")
            if m := re.fullmatch(r"/v1/tasks/([\w.-]{1,64})/submissions", p):
                return self._submit(agent, m.group(1))
            if m := re.fullmatch(r"/v1/submissions/([\w-]{1,128})/commit", p):
                return self._commit(agent, m.group(1))
            self._err(404, "not_found", "No such endpoint.")

        # ---------------------------------------------------------- operator

        def _operator(self, method: str, p: str, qs: dict | None = None) -> None:
            """Automated runs (BioModelBench's harness): issue an attempt's agent token,
            request final evaluations and read their results."""
            # Read the body first, even to refuse: a reply sent before the client has
            # finished sending resets the connection, and the client sees no reply.
            try:
                body = self._json_body() if method == "POST" else {}
            except ValueError:
                body = None
            if not store.is_operator(self._bearer()):
                return self._err(401, "unauthorized", "Missing or invalid token.")
            if method == "POST" and p == "/v1/operator/finish-reuse":
                try:
                    copied = finish_reuse.stage(store, blobs, body, max_bundle, _h(self._bearer()))
                except (ValueError, EvalError, TypeError, KeyError, IndexError):
                    return self._err(409, "reuse_refused", "Not a fresh matching finish route.")
                except Exception:
                    # Do not expose signed URLs or object names in a storage failure.
                    return self._err(503, "reuse_unavailable", "Could not verify model file staging.")
                return self._send(200, {"copied": copied})
            if method == "POST" and p == "/v1/operator/agent-tokens":
                # Always a budget, and an existing name (a live attempt's token) is only
                # replaced on request: a leaked or buggy caller can't mint unlimited tokens
                # or silently cut off a running attempt.
                try:
                    name, evals = str(body["name"])[:128], body["evaluations"]
                    kind = body.get("kind", "agent")
                    if not name or type(evals) is not int or evals < 0 or kind not in AGENT_KINDS:
                        raise ValueError
                except (ValueError, KeyError, TypeError):
                    return self._err(400, "bad_request",
                                     'Body must be {"name": str, "evaluations": int >= 0, "rotate"?: bool, '
                                     '"kind"?: "agent" | "baseline"}.')
                if store.q("SELECT 1 FROM agents WHERE name=?", (name,), one=True) and not body.get("rotate"):
                    return self._err(409, "name_taken", f"An agent token named {name!r} exists; "
                                     'send "rotate": true to replace it.')
                try:
                    token = store.add_agent(name, evals, kind)
                except ValueError:
                    return self._err(409, "name_taken", "Reserved one-shot identity. No rotation allowed.")
                return self._send(200, {"name": name, "kind": kind, "token": token})
            if method == "GET" and p == "/v1/operator/status":
                # Read-only: what `bmb-hub status` prints, for the ops page.
                return self._send(200, store.operator_status())
            if method == "GET" and p == "/v1/operator/submissions":
                # One attempt's validation submissions with each dataset's result (?agent=<name>).
                agent = urllib.parse.unquote((qs or {}).get("agent", ""))[:200]
                if not agent:
                    return self._err(400, "bad_request", "Give ?agent=<attempt name>.")
                return self._send(200, {"agent": agent, "submissions": store.agent_submissions(agent)})
            if method == "GET" and p == "/v1/operator/submissions/all":
                # The hub's whole record, a page at a time (?after=<next>&limit=<n>), for the ops page.
                try:
                    after, limit = int((qs or {}).get("after", 0)), int((qs or {}).get("limit", 2000))
                    if after < 0 or not 1 <= limit <= 5000:
                        raise ValueError
                except ValueError:
                    return self._err(400, "bad_request", "after must be >= 0 and limit 1 to 5000.")
                return self._send(200, store.all_submissions(after, limit))
            if m := re.fullmatch(r"/v1/operator/submissions/([\w-]{1,128})/final", p):
                if method == "GET":
                    view = store.final_view(m.group(1))
                    return self._send(200, view) if view else self._err(
                        404, "not_found", "No final evaluation for this submission.")
                if not isinstance(body, dict):
                    return self._err(400, "bad_request", 'Body must be {} or {"again": true}.')
                try:
                    return self._send(202, {"finals": store.request_finals(m.group(1), bool(body.get("again")))})
                except KeyError:
                    return self._err(404, "not_found", "No such committed submission.")
            self._err(404, "not_found", "No such endpoint.")

        # ------------------------------------------------------------ agents

        def _budget_left(self, agent: str) -> bool:
            cap, used = store.budget(agent)
            if cap is not None and used >= cap:
                self._err(429, "budget_exhausted",
                          f"This attempt has used all {cap} of its evaluations.")
                return False
            return True

        def _submit(self, agent: str, name: str) -> None:
            """Submit to one task, or to a family (fans out to each dataset)."""
            fam = store.families().get(name)
            enrolled = {r[0] for r in store.q("SELECT task FROM node_tasks")}
            tasks = [t for t in fam if t in enrolled] if fam else ([name] if name in enrolled else [])
            if not tasks:
                return self._err(404, "task_unknown", "Unknown task id.")
            try:
                body = self._json_body()
                manifest, final = body["manifest"], bool(body.get("final_candidate"))
                files = check_manifest(manifest, max_bundle)
            except (ValueError, KeyError, TypeError):
                return self._err(400, "bundle_invalid", "Body must be {\"manifest\": ...}.")
            except EvalError as e:
                return self._err(413 if e.code == "bundle_too_large" else 400, e.code,
                                 e.public()["message"])
            # A final candidate isn't run on validation, so it doesn't spend the budget.
            if not final and not self._budget_left(agent):
                return
            sid = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + "-" + secrets.token_hex(4)
            key, owner = _h(self._bearer()), agent
            try:
                if finish_reuse.eligible(agent):
                    mid = manifest_id(manifest)
                    with store.tx() as db:
                        owner = finish_reuse.for_plan(db, agent, key, mid, name, tasks, bool(fam))
                # Only a published sibling grant can select an isolated prefix.
                # Sign outside the transaction; recheck before returning URLs.
                if owner != agent:
                    uploads = plan_uploads(blobs, owner, files)
                store.add_submission(sid, tasks, agent, manifest, bool(fam), final,
                                     key=key, route=name, owner=owner, checked_client=True)
            except finish_reuse.Refused:
                return self._err(409, "reuse_refused", "Finish binding changed.")
            except ValueError:
                if not enable_once.reserved(agent):
                    raise
                return self._err(409, "validation_only", "Single validation binding refused.")
            if owner == agent:
                uploads = plan_uploads(blobs, agent, files)
            self._send(201, {"submission_id": sid, "tasks": tasks, "uploads": uploads})

        def _commit(self, agent: str, sid: str) -> None:
            if enable_once.reserved(agent):
                return self._err(409, "validation_only", "Requires a bounded operator launch.")
            original = store.q(_COMMIT_ROWS, (sid, sid, agent))
            if not original:
                return self._err(404, "not_found", "No such submission.")
            row = original[0]
            enable = any(r[3] == enable_shared.TASK for r in original)
            group = row[2]
            if group is not None and group != sid:
                siblings = store.q(_COMMIT_ROWS, (group, group, agent))
                if enable or any(r[3] == enable_shared.TASK for r in siblings):
                    if row[0] in ("uploading", "uploading_final"):
                        return self._err(409, "family_commit_required", "Commit the family submission id.")
                    # Progress on a fully accepted child is normal between reads.
                    # Match its immutable identity and acknowledge the newer state.
                    current = [r for r in siblings if r[1:-1] == row[1:-1]]
                    states = {r[0] for r in siblings} | {row[0]}
                    if (len(current) != 1 or
                            not (states == {"registered"} or states <= {"queued", "assigned", "done"})):
                        return self._err(409, "family_incomplete", "Family is only partly committed.")
                    row = current[0]
            if enable and len({r[0] for r in original}) > 1:
                if all(r[0] in ("queued", "assigned", "done") for r in original):
                    return self._send(200, {"submission_id": sid, "status": "pending"})
                return self._err(409, "family_incomplete", "Family is only partly committed.")
            if row[0] not in ("uploading", "uploading_final"):
                return self._send(200, {"submission_id": sid, "status": _public_status(row[0])})
            final = row[0] == "uploading_final"
            scoped = finish_reuse.eligible(agent)
            if not final and not scoped and not enable and not self._budget_left(agent):
                return
            key, owner = _h(self._bearer()), agent
            try:
                if scoped or enable:
                    cap, used = store.budget(agent) if not final else (None, 0)
                    if scoped:
                        with store.tx() as db:
                            owner = finish_reuse.for_commit(db, agent, key, sid, row[1], row[0])
                    if cap is not None and used >= cap:
                        if enable:
                            with store._conn() as db:
                                _check_enable_commit(db, agent, sid, original)
                        return self._err(429, "budget_exhausted", "This attempt has used its evaluation.")
                if enable:
                    # Normal abandonment may prune the manifest between the
                    # initial lookup and this read. Never accept a lost plan.
                    saved = store.q("SELECT manifest FROM manifests WHERE id=?", (row[1],), one=True)
                    if saved is None:
                        if not store.q(_COMMIT_ROWS, (sid, sid, agent)):
                            return self._err(404, "not_found", "No such submission.")
                        raise finish_reuse.Refused()
                    manifest = json.loads(saved[0])
                else:
                    manifest = store.manifest(row[1])
                missing = missing_blobs(blobs, owner, manifest["files"])
                with store.tx() as db:
                    if owner != agent and owner != finish_reuse.for_commit(db, agent, key, sid, row[1], row[0]):
                        raise finish_reuse.Refused()
                    # Overlapping attempts may both pass the pre-listing check.
                    # Only one can claim a staged account's validation slot.
                    exhausted = (owner != agent and not final and db.execute(
                        "SELECT 1 FROM submissions WHERE agent=? AND split='validation' "
                        "AND status IN ('queued', 'assigned', 'done') LIMIT 1", (agent,)).fetchone())
                    # The budget spans tasks. A different task can lose the last slot
                    # to Enable while listing blobs too. Recount under the writer lock.
                    if not enable and enable_arrivals.tracked(db, group or sid):
                        raise finish_reuse.Refused()
                    shared = enable or (not final and db.execute(
                        "SELECT 1 FROM submissions WHERE agent=? AND split='validation' AND task=? LIMIT 1",
                        (agent, enable_shared.TASK)).fetchone())
                    # Only Enable families have the whole-group commit contract.
                    # A legacy route may already have accepted just one child.
                    if enable:
                        _check_enable_commit(db, agent, sid, original)
                        enable_arrivals.check_commit(db, sid)
                    if shared and not final:
                        cap, used = db.execute(_BUDGET, (agent,)).fetchone()
                        exhausted = exhausted or (cap is not None and used >= cap)
                        if exhausted and not enable and all(r[0] == "uploading" for r in original):
                            # A concurrent commit of this same legacy request
                            # may itself account for the last shared slot.
                            _check_enable_commit(db, agent, sid, original)
                    if not missing and not exhausted:
                        target = "registered" if final else "queued"
                        changed = db.execute("UPDATE submissions SET status=? WHERE (id=? OR group_id=?) "
                                             "AND agent=? AND status=?", (target, sid, sid, agent, row[0]))
                        if enable:
                            expected = {(target, *r[1:]) for r in original}
                            if (changed.rowcount != len(expected) or
                                    set(db.execute(_COMMIT_ROWS, (sid, sid, agent))) != expected):
                                raise finish_reuse.Refused()
                            enable_arrivals.committed(db, sid)
            except finish_reuse.Committed as committed:
                return self._send(200, {"submission_id": sid, "status": str(committed)})
            except finish_reuse.Refused:
                return self._err(409, "reuse_refused", "Finish binding changed.")
            if exhausted:
                return self._err(429, "budget_exhausted", "This attempt has used its evaluation.")
            if missing:
                return self._err(409, "files_missing", "Some files were not uploaded.",
                                 missing=missing)
            if not final:
                presigner.warm(agent, row[1])
            self._send(202, {"submission_id": sid, "status": "registered" if final else "pending"})

        def _blob_get(self, sha: str) -> None:
            if not isinstance(blobs, DiskBlobs) or store.node(self._bearer()) is None:
                return self._err(404, "not_found", "No such file.")
            path = blobs.cache.path(sha)
            if not path.is_file():
                return self._err(404, "not_found", "No such file.")
            self._send_file(path, "application/octet-stream")

        # ------------------------------------------------------------- nodes

        def _node(self, *, poll=False) -> str | None:
            self._seen_at = time.time()
            node = store.node(self._bearer())
            self._lane = None
            if node is None:
                self._err(401, "unauthorized", "Missing or invalid node secret.")
            else:
                if node == enable_shared.NODE:
                    with store._conn() as db:
                        self._lane = enable_lanes.identify(db, self.headers, poll=poll)
                elif any(self.headers.get_all(k) for k in enable_lanes.HEADERS):
                    raise enable_lanes.Conflict()
                if store.q("SELECT last_seen FROM nodes WHERE id=?", (node,), one=True)[0] is None:
                    print(f"[bmb-hub] node {node} checked in for the first time", flush=True)
                # Older or simultaneous requests must not restore a stale
                # check-in. On a tie neither request may discard assignments.
                store.q("UPDATE nodes SET last_seen=CASE WHEN last_seen=? THEN last_seen+0.000001 "
                        "ELSE ? END WHERE id=? AND (last_seen IS NULL OR last_seen<=?)",
                        (self._seen_at, self._seen_at, node, self._seen_at))
            return node

        def _lane_empty(self):
            with store.tx() as db:
                busy = enable_lanes.busy(db, self._lane)
            return self._send(204, lane_busy=busy)

        def _lane_hello_reply(self, node, body):
            # Hook for the optional, operator-only intake observer. Called
            # only after authenticating the route and committing its HELLO.
            return self._send(200, {"ok": True, "versions": store.task_versions(node)})

        def _lane_next(self, qs):
            # One enrollment, no sibling batches or cross-task handouts.
            raw = self.path.partition("?")[2]
            if raw and ("&" in raw or set(qs) != {"tasks"}
                        or urllib.parse.unquote_plus(qs["tasks"]) != enable_shared.TASK):
                return self._lane_empty()
            with store.tx() as db:
                job = enable_lanes.claim(db, self._lane, time.time(), LANE_TURNS)
                if job:
                    sid, task, agent, mid, split, kind, gid = job[:7]
                    elsewhere = store.used_elsewhere(db, enable_shared.NODE, task, agent, kind)
            if not job:
                return self._lane_empty()
            # Don't hold a Hub write lock over a signer call or a socket write.
            try:
                manifest = store.manifest(mid)
                if manifest_id(manifest) != mid:
                    raise enable_lanes.Conflict()
                owner = finish_reuse.for_job(store, agent, mid, (sid, task, kind, split))
                downloads = sign_all(blobs, owner, manifest["files"])
            except enable_lanes.Conflict:
                raise
            except Exception:
                return self._err(503, "links_unavailable", "Retry the original poll.")
            with store.tx() as db:
                handed = enable_lanes.finish_handout(db, self._lane, job)
            if not handed:
                return self._lane_empty()
            self._send(200, {"submission_id": sid, "task": task, "submitter": agent,
                             "split": split, "kind": kind, "manifest": manifest, "bundle_id": mid,
                             "group_id": gid, "siblings": 0, "used_elsewhere": elsewhere,
                             "downloads": downloads})

        @scorer_drain.current_worker(store, claim=True)
        @enable_lanes.guarded
        def _node_get(self, p: str, qs: dict) -> None:
            # A HEAD probe cannot receive a handout or prove worker liveness.
            if self._head and p == "/v1/node/next":
                return self._send(204)
            node = self._node(poll=True)
            if node is None:
                return
            if p != "/v1/node/next":
                return self._err(404, "not_found", "No such endpoint.")
            if self._lane is not None:
                return self._lane_next(qs)
            # `tasks`: only jobs of these tasks (a node some of whose tasks are blocked). With
            # bundle_id, split and submitter: a sibling of a job the node holds (family batching).
            only = {k: urllib.parse.unquote_plus(qs[k]) for k in ("bundle_id", "split", "submitter", "tasks")
                    if k in qs}
            where, args = "", []
            if only:
                if set(only) not in ({"tasks"}, {"bundle_id", "split", "submitter", "tasks"}):
                    return self._err(400, "invalid", "A claim names tasks, and for a sibling also "
                                     "bundle_id, split and submitter.")
                tasks = [t for t in only["tasks"].split(",") if t][:MAX_CLAIM_TASKS]
                if not tasks:
                    return self._send(204)
                where = " AND s.task IN (" + ",".join("?" * len(tasks)) + ")"
                args = [*tasks]
                if "bundle_id" in only:
                    where += " AND s.manifest_id=? AND s.split=? AND s.agent=?"
                    args += [only["bundle_id"], only["split"], only["submitter"]]
            # A cold link after hand-out is irrecoverable for a single-use claim.
            # Snapshot outside the write lock and recheck the lease inside it.
            observed = store.setting(enable_once.LEASE) if node == enable_shared.NODE else None
            prepared = presigner.ready_once(observed) if observed is not None else None
            if observed is not None and prepared is None:
                return self._send(204)
            # Claimed in one statement under the write lock: two polls never get one job.
            with store.tx() as db:
                now = time.time()
                # While the hub was down no node could check in: none is dead until it has been up as long.
                dead = now - DEAD_NODE_S if now - Handler.started > DEAD_NODE_S else 0
                if node == enable_shared.NODE:
                    # Serialize normal and sibling claims with activate/pause. Already
                    # assigned work can still report its result through the usual route.
                    row = db.execute("SELECT value FROM settings WHERE key=?",
                                     (enable_shared.SETTING,)).fetchone()
                    where += " AND s.task=? AND ?"
                    args.extend((enable_shared.TASK, bool(row and json.loads(row[0]) == enable_shared.ACTIVE)))
                lease = enable_once._setting(db, enable_once.LEASE) if node == enable_shared.NODE else None
                if db.execute("SELECT 1 FROM settings WHERE key=?", (scorer_drain.NODE+node,)).fetchone():
                    rows = []
                elif lease != observed:
                    rows = []
                elif lease is not None:
                    rows = enable_once.claim(db, lease, only, now)
                else:
                    rows = db.execute(
                        "UPDATE submissions SET status='assigned', node_id=?, assigned=? WHERE id = (SELECT s.id "
                        "FROM submissions s JOIN node_tasks t ON t.task = s.task WHERE t.node_id=? "
                        "AND " + CLAIMABLE + where + TURNS + " LIMIT 1) "
                        "RETURNING id, task, agent, manifest_id, split, kind, group_id",
                        (node, now, node, now, dead, *args)).fetchall()
                if rows:
                    # Authentication may predate a stalled write lock. A new
                    # assignment proves liveness at the claim, not just at
                    # request arrival. If an earlier inventory has a later
                    # wall time, break its equality guard as for a tied
                    # check-in; it cannot describe this just-claimed job.
                    db.execute("UPDATE nodes SET last_seen=CASE WHEN last_seen>? THEN last_seen+0.000001 "
                               "ELSE ? END WHERE id=?", (now, now, node))
                    # What a node that batches families may claim with it, counted now: a
                    # family's jobs are queued together when it is committed.
                    siblings = db.execute(
                        "SELECT COUNT(*) FROM submissions s JOIN node_tasks t ON t.task = s.task "
                        "WHERE t.node_id=? AND " + CLAIMABLE + " AND s.manifest_id=? AND s.split=? "
                        "AND s.agent=?", (node, now, dead, rows[0][3], rows[0][4], rows[0][2])).fetchone()[0]
                    elsewhere = store.used_elsewhere(db, node, rows[0][1], rows[0][2], rows[0][5])
            if not rows:
                return self._send(204)
            sid, task, agent, mid, split, kind, gid = rows[0]
            if prepared is not None:
                manifest, downloads = prepared
            else:
                manifest = store.manifest(mid)
                owner = finish_reuse.for_job(store, agent, mid, (sid, task, kind, split))
                downloads = sign_all(blobs, owner, manifest["files"])
                # Preparing links is deliberately outside the write lock. A
                # late result or a recovery can invalidate this handout.
                if not store.q("SELECT 1 FROM submissions WHERE id=? AND node_id=? AND assigned=? "
                               "AND status='assigned' AND result IS NULL", (sid, node, now), one=True):
                    return self._send(204)
            self._send(200, {"submission_id": sid, "task": task, "submitter": agent,
                             "split": split, "kind": kind, "manifest": manifest, "bundle_id": mid,
                             "group_id": gid, "siblings": siblings, "used_elsewhere": elsewhere,
                             "downloads": downloads})

        @scorer_drain.current_worker(store)
        @enable_lanes.guarded
        def _node_post(self, p: str) -> None:
            node = self._node()
            if node is None:
                return
            if self._lane is not None:
                if p == "/v1/node/hello":
                    body = enable_lanes.read_body(self, MAX_HELLO_BYTES)
                    with store.tx() as db:
                        enable_lanes.hello(db, self._lane, body, self._seen_at, ONLINE_S)
                    return self._lane_hello_reply(node, body)
                if m := re.fullmatch(r"/v1/node/results/([\w-]{1,128})", p):
                    body = enable_lanes.read_body(self, MAX_RESULT_BYTES)
                    with store.tx() as db:
                        ack = enable_lanes.result(db, self._lane, m.group(1), body)
                    return self._send(200, ack)
                raise enable_lanes.Conflict()
            try:
                body = self._json_body(MAX_HELLO_BYTES if p == "/v1/node/hello" else MAX_RESULT_BYTES)
            except ValueError:
                return self._err(413, "too_large", "Body too large.")
            if p == "/v1/node/hello":
                owned = {r[0] for r in store.q("SELECT task FROM node_tasks WHERE node_id=?", (node,))}
                for task, contract in (body.get("tasks") or {}).items():
                    if task in owned:
                        store.q("UPDATE node_tasks SET contract=? WHERE task=? AND node_id=?",
                                (json.dumps(contract), task, node))
                store.q("UPDATE nodes SET accepting=?, blocked=? WHERE id=?",
                        (1 if body.get("accepting") else 0, _blocked(body, owned), node))
                st = body.get("status")
                if isinstance(st, dict) and len(json.dumps(st)) < 8192:
                    store.q("UPDATE nodes SET status=? WHERE id=?", (json.dumps(st), node))
                # A worker may have crashed before saving an assignment. Never
                # turn a malformed or missing inventory into an empty one.
                held = body.get("held")
                if node == enable_shared.NODE:
                    enable_once.hello(store, body)
                if isinstance(held, list) and all(isinstance(sid, str) and re.fullmatch(r"[\w-]{1,128}", sid)
                                                  for sid in held):
                    # Check ownership and state in the write itself. Results,
                    # takeovers and newer claims can arrive during this hello.
                    store.q("UPDATE submissions SET status='queued', node_id=NULL "
                            "WHERE node_id=? AND status='assigned' AND result IS NULL "
                            "AND (assigned IS NULL OR assigned < ?) "
                            "AND id NOT IN (SELECT value FROM json_each(?)) "
                            "AND EXISTS (SELECT 1 FROM nodes WHERE id=? AND last_seen=?) AND "
                            + scorer_drain.CAN_RECOVER,
                            (node, self._seen_at, json.dumps(held), node, self._seen_at))
                return self._send(200, {"ok": True, "versions": store.task_versions(node)})
            if p == "/v1/node/confidential":
                # Where a sealed node's data lives (non-secret pointers), for launching it.
                keys = ("PROVIDER_PROJECT_NUMBER", "POOL", "PROVIDER_ID", "KEY", "BUCKET", "digest")
                if not all(isinstance(body.get(k), str) and len(body[k]) < 256 for k in keys):
                    return self._err(400, "invalid", "Missing pointers.")
                isolation=store.setting("sealed_isolation:"+node)
                if isolation:
                    pilot=store.setting("sealed_pilot:"+isolation["task"])
                    ring="bmb-s-"+isolation["namespace"]
                    pkey=body["KEY"].split("/")
                    if (not pilot or body["digest"]!=pilot["digest"] or len(pkey)!=8 or pkey[0]!="projects" or
                            pkey[4:]!=["keyRings",ring,"cryptoKeys","data"] or body["POOL"]!=ring or
                            body["BUCKET"]!="gs://"+pkey[1]+"-"+ring):
                        return self._err(400,"invalid","Pilot pointers must use the dedicated resources.")
                # The release key the provider's rule also trusts, if any (for picking its image).
                signed = body.get("signing_key")
                signed = ({"signing_key": signed} if isinstance(signed, str) and not isolation
                          and re.fullmatch(r"[A-Z0-9_]{1,40}:[0-9a-f]{64}", signed) else {})
                pointers = {**{k: body[k] for k in keys}, **signed}
                if node == enable_shared.NODE:
                    try:
                        scorer_drain.record_reconnect(store, pointers, body.get("upload_attempt"))
                    except ValueError:
                        return self._err(409,"not_confirmed","Reconcile the original upload before continuing.")
                    return self._send(200, {"ok": True, "upload_attempt":body["upload_attempt"]})
                else:
                    store.q("UPDATE nodes SET confidential=? WHERE id=?", (json.dumps(pointers), node))
                return self._send(200, {"ok": True})
            if m := re.fullmatch(r"/v1/node/results/([\w-]{1,128})", p):
                sid = m.group(1)
                # Accept from a node that serves the task, even if the job was
                # re-queued while its result was in flight.
                binding = store.q("SELECT s.agent,s.task FROM submissions s JOIN node_tasks t ON t.task = s.task "
                                  "WHERE s.id=? AND t.node_id=?", (sid, node), one=True)
                if not binding:
                    return self._err(404, "not_found", "No such job.")
                if binding[1] == enable_shared.TASK:
                    # Neither stale peer bindings nor a missing generation may
                    # divert a pooled SID into a generic or one-shot ACK.
                    with store._conn() as db:
                        if scorer_drain._pool_history(db):
                            raise enable_lanes.Conflict()
                if enable_once.reserved(binding[0]):
                    if not enable_once.complete(store, sid, node, body):
                        # The frozen node drops only this exact permanent error;
                        # a 409 would replay forever ahead of unrelated work.
                        return self._err(404, "not_found", "No such job.")
                    return self._send(200, {"ok": True})
                # The first result stands: a job re-queued to another of the task's nodes
                # while this one's result was in flight may report twice.
                with store.tx() as db:
                    accepted = scorer_drain.record_result(db, sid, node, body)
                if not accepted:
                    return self._err(409, "receipt_conflict", "Preserve the original result for reconciliation.")
                return self._send(200, {"ok": True})
            self._err(404, "not_found", "No such endpoint.")

    Handler.started = time.time()
    Handler.presigner = presigner   # for serve's sweep (main)
    return Handler


def _blocked(hello: dict, owned: set[str]) -> str:
    """What a node's hello says it won't run and why, cut to size for the operator's view."""
    tasks = hello.get("blocked")
    tasks = tasks if isinstance(tasks, dict) else {}
    why = hello.get("why")
    return json.dumps({"why": str(why)[:300] if why else None,
                       "tasks": {t: str(r)[:300] for t, r in tasks.items() if t in owned}})


def make_blobs(state: Path, public_url: str, bucket: str | None):
    return GCSBlobs(bucket) if bucket else DiskBlobs(state / "blobs", public_url)


# ---------------------------------------------------------------- admin CLI

def _repo_root() -> Path:
    for d in [Path.cwd(), *Path(__file__).resolve().parents]:
        try:
            if (d / "setup.sh").is_file() and (d / "src" / "bmb_eval").is_dir():
                return d
        except OSError:      # e.g. run as the hub user from another user's home (deploy/gcp/hub)
            continue
    return Path.cwd()


def provider_message(public_url: str, code: str, c: Contract) -> str:
    """The email we send a provider. The same for everyone except the code and,
    for GPU tasks, the machine line: their data's format was agreed during
    intake, and `connect` itself shows them exactly what the model will and
    won't see before they approve."""
    lim = c.limits_for("test")   # the most any run of this task needs
    gpus = f"two {lim.gpu_memory_gb or 24} GB NVIDIA GPUs" if lim.gpus == 2 else (
        f"{lim.gpus} NVIDIA GPUs ({lim.gpu_memory_gb or 24} GB each)" if lim.gpus > 1 else
        f"an NVIDIA GPU ({lim.gpu_memory_gb or 24} GB or more of GPU memory)")
    machine = (f"a Linux machine that stays on, with {gpus}, "
               f"{max(64, 128 * lim.gpus)} GB RAM and {max(300, lim.max_bundle_gb * 3)} GB free disk"
               if lim.gpus else
               "a Linux machine that stays on (4 CPUs, 16 GB RAM, 150 GB free disk)")
    return f"""\
Subject: Connecting your data to BioModelBench

Hi! Thanks for taking part. Connecting your data takes one command.

You need {machine}. The server your data is already on is ideal.

On that machine, run this, replacing the last part with the location of the
data you described to us (a file or a folder):

    curl -fsSL {public_url}/install.sh | sh -s -- {code} --data /path/to/your/data

It takes about 15 minutes and may ask for your password once. It checks your
data, tests its own security, then shows you exactly what the model will and
won't see and asks you to type y. That's it. Only scores ever leave your
machine.

If you ever need to:
    ~/bmb-eval/bmb-eval status     check it's running
    ~/bmb-eval/bmb-eval stop       stop everything immediately
    ~/bmb-eval/bmb-eval resume     start again

Guide and FAQ for your IT team: {public_url}/guide
"""


def serve(store, *, host, port, public_url, bucket, max_bundle_gb, launch_sealed,
          server_factory=None):
    """One process-lifetime Hub. Let in-flight work finish; never hot-swap it."""
    if type(launch_sealed) is not bool:
        raise ValueError("The sealed launcher setting must be a boolean.")
    if server_factory is None:
        server_factory = ThreadingHTTPServer
    url = public_url.rstrip("/")
    root = _repo_root()
    handler = make_handler(store, make_blobs(store.state, url, bucket), url, root, max_bundle_gb)
    with server_factory((host, port), handler) as httpd:
        stop = threading.Event()
        try:
            if launch_sealed:
                from .sealed_launcher import loop
                loop(store, stop=stop)
            watch_stalled(store, stop=stop)
            every(60, "link signing", handler.presigner.sweep, stop=stop)
            every(3600, "abandoned upload cleanup", lambda: drop_abandoned(store), stop=stop)
            print(f"bmb-hub {release.describe(root)} on http://{host}:{port} (public: {url}; "
                  f"model files: {'gs://' + bucket if bucket else 'hub disk'})")
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            stop.set()


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(prog="bmb-hub", description="BioModelBench hub (operator tool)")
    ap.add_argument("--state", default="hub_state", help="hub data directory")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("serve")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8790)
    p.add_argument("--public-url", required=True, help="https URL providers and agents use")
    p.add_argument("--bucket", help="Cloud Storage bucket for model files (default: hub disk)")
    p.add_argument("--max-bundle-gb", type=int, default=160)
    p.add_argument("--launch-sealed", action="store_true",
                   help="start sealed nodes' VMs when they have queued work (on GCP)")

    p = sub.add_parser("new-task", help="write a contract + scorer from a column list")
    p.add_argument("task")
    p.add_argument("--inputs", required=True, help="e.g. variant_id:string,sequence:string")
    p.add_argument("--target", required=True, help="e.g. fitness:float")
    p.add_argument("--key", required=True, nargs="+")
    p.add_argument("--kind", default="regression", choices=["regression", "classification"])
    p.add_argument("--tasks-dir", default="tasks")
    p.add_argument("--split", type=float, metavar="FRACTION",
                   help="hold out a test set, scoring this fraction of rows during the benchmark "
                        "(e.g. 0.5); off by default")

    p = sub.add_parser("enroll", help="make a connect code for a task; prints the provider email")
    p.add_argument("task_dir")
    p.add_argument("--public-url", required=True)
    p.add_argument("--replace", action="store_true",
                   help="replace an existing task's package even though it differs")

    p = sub.add_parser("add-node", help="a connect code that adds another node to an enrolled task")
    p.add_argument("task")
    p.add_argument("--public-url", required=True)

    p = sub.add_parser("alerts", help="where operator alerts go (failed or stalled provider setups)")
    p.add_argument("--webhook", help="Slack-compatible incoming webhook URL ('' to turn off)")
    p.add_argument("--test", action="store_true", help="send a test alert")

    p = sub.add_parser("retire", help="remove a task from the hub (dry run unless --yes)")
    p.add_argument("task")
    p.add_argument("--yes", action="store_true", help="really remove it (hub.db is backed up first)")

    p = sub.add_parser("backup", help="copy hub.db to Cloud Storage (daily, from a systemd timer)")
    p.add_argument("--bucket", required=True)

    p = sub.add_parser("revoke", help="cancel an unused connect code")
    p.add_argument("code")

    sub.add_parser("operator-token", help="create or rotate the operator token (API for automated runs)")
    p = sub.add_parser("agent-token", help="create or rotate an agent token (one per attempt)")
    p.add_argument("name")
    p.add_argument("--evaluations", type=int, help="evaluation budget for this attempt, across all datasets")
    p.add_argument("--baseline", action="store_true",
                   help="a token for BioModelBench's own reference model: its finals count against "
                        "the task's baseline_final_evaluations, not the agents' final_evaluations")

    p = sub.add_parser("family", help="group tasks so one submission is scored on all of them")
    p.add_argument("action", choices=["set", "list"])
    p.add_argument("name", nargs="?")
    p.add_argument("tasks", nargs="*")

    p = sub.add_parser("tag", help="label tasks (e.g. provider, sample); operator-only, agents never see them")
    p.add_argument("action", choices=["add", "rm", "list"])
    p.add_argument("task", nargs="?", help="for list: show only tasks with this tag")
    p.add_argument("tags", nargs="*")

    sub.add_parser("status", help="nodes, tasks and queue")

    p = sub.add_parser("confidential-image", help="publish the sealed-node image providers approve")
    p.add_argument("image", help="registry/path@sha256:<digest>")
    p.add_argument("--workload-sa", required=True, help="service account the sealed VMs run as")
    p.add_argument("--hardware", default="NVIDIA H100")
    p.add_argument("--gpu-preview", action="store_true",
                   help="ask providers to accept the GPU preview image (H100 in confidential mode)")
    p.add_argument("--source", help="repo@commit the image was built from (deploy/confidential/build.sh)")
    p.add_argument("--provenance", help="Cloud Build SLSA provenance JSON for the image")
    p.add_argument("--signing-key", help="'<algorithm>:<sha256 of the DER public key, hex>': providers' rules "
                   "also accept any image signed with this release key (deploy/confidential/sign.sh)")
    p.add_argument("--signed-repo", help="where the release signatures are (the image's repository)")
    p.add_argument("--stream-bundles", action="store_true",
                   help="advertise the authenticated streaming reader (only after image verification)")
    p.add_argument("--bundle-format", type=int, choices=(2, 3), help="streaming wire format (default 2)")
    p.add_argument("--for-task", help="publish only to this isolated task; never changes the default image")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--pilot-project", help="separate GCP compute project for this task; no shared-quota fallback")
    mode.add_argument("--upload-only", action="store_true",
                      help="register isolated encrypted intake without enabling any evaluation compute")

    p = sub.add_parser("enable-validation-once", help="commit one staged Enable baseline with a bounded Flex VM")
    p.add_argument("submission_id")
    p.add_argument("--manifest", required=True)
    p.add_argument("--bucket", required=True)
    p.add_argument("--zone", required=True)
    p = sub.add_parser("enable-validation-reconcile", help="resolve a lost Enable insert after verified absence")
    p.add_argument("submission_id")
    p = sub.add_parser("confidential-launch", help="start a sealed node's VM now (normally automatic)")
    p.add_argument("node_id")

    p = sub.add_parser("confidential-network",
                       help="the restricted network sealed VMs start on (deploy/confidential/network.sh); "
                            "no argument shows it")
    p.add_argument("name", nargs="?", help="the network's name, or 'default' for the default network "
                                           "with a public address")
    p = sub.add_parser("confidential-env", help="launch settings for a sealed node (KEY=value lines)")
    p.add_argument("node_id")
    p = sub.add_parser("enable-shared-scoring", help="check, enable or pause shared H100 dispatch for the existing Enable v6 connection")
    p.add_argument("mode", choices=["check", "activate", "pause"])

    p = sub.add_parser("final", help="evaluate a submission's model on the held-out test set")
    p.add_argument("submission_id")

    p = sub.add_parser("results", help="scores for a task (validation and final)")
    p.add_argument("task")
    p.add_argument("--agent")
    args = ap.parse_args(argv)
    state = Path(args.state)

    if args.cmd == "new-task":
        from . import scaffold
        inputs = scaffold.parse_columns(args.inputs)
        tname, ttype, tnull = scaffold.parse_columns(args.target)[0]
        keys = [c for c in inputs if c[0] in args.key]
        d = scaffold.write_task(args.task, Path(args.tasks_dir), inputs, keys + [(tname, ttype, tnull)],
                                args.key, args.kind, tname, split=args.split)
        print(f"wrote {d}/contract.yaml and score.py: fill in descriptions, then `bmb-hub enroll {d}`")
        return

    store = HubStore(state)
    if args.cmd == "serve":
        serve(store, host=args.host, port=args.port, public_url=args.public_url,
              bucket=args.bucket, max_bundle_gb=args.max_bundle_gb, launch_sealed=args.launch_sealed)
    elif args.cmd == "enroll":
        task_id = Contract.load(Path(args.task_dir) / "contract.yaml").id
        try:
            new = store.package_files(Path(args.task_dir))
        except ValueError as e:
            raise SystemExit(str(e))
        existing = store.code_for(task_id)
        used = existing and store.enrollment(existing)[2]
        if existing:
            _, old, _, old_version = store.enrollment(existing)
            if new == old:
                print(f"Task {task_id} is already enrolled with this exact package (version "
                      f"{old_version}); nothing changed. The code stays {existing}.")
                return
            if not args.replace:
                changed = sorted(k for k in set(old) | set(new) if old.get(k) != new.get(k))
                raise SystemExit(
                    f"Task {task_id} is already enrolled (version {old_version}"
                    f"{', connected to a provider' if used else ''}) with a different package; "
                    f"these files differ: {', '.join(changed)}.\nIf you mean to replace it, run "
                    f"again with --replace. Use another task id for a separate task.")
        try:
            code, c = store.add_enrollment(Path(args.task_dir))
        except ValueError as e:
            raise SystemExit(str(e))
        version = store.enrollment(code)[3]
        if not existing or not used:
            if existing:
                print(f"(updated task {c.id} to version {version}; same code)\n")
            print(provider_message(args.public_url.rstrip("/"), code, c))
        elif store.is_sealed(used):
            print(f"Updated task {c.id} to version {version}. The code stays {code}.\n"
                  f"This provider uses sealed evaluation: ask them to run their original command again\n"
                  f"(the confidential.sh one from our email). It shows the change for them to approve,\n"
                  f"then re-encrypts and uploads. Until then the sealed machine uses the version they approved.")
        else:
            print(f"Updated task {c.id} to version {version}. The code stays {code}.\n"
                  f"The provider's machine will show an update; they review and approve it with:\n"
                  f"    ~/bmb-eval/bmb-eval update\n"
                  f"Until then it keeps evaluating with the version they approved.")
    elif args.cmd == "add-node":
        try:
            code, c = store.add_node_code(args.task)
        except (KeyError, ValueError) as e:
            raise SystemExit(str(e).strip("'\""))
        print(f"(a code for one more node serving {c.id}; its first node keeps its own code)\n")
        print(provider_message(args.public_url.rstrip("/"), code, c))
    elif args.cmd == "alerts":
        if args.webhook is not None:
            store.set_setting("alerts", {"webhook": args.webhook} if args.webhook else {})
        url = (store.setting("alerts") or {}).get("webhook")
        print(f"alerts go to {url[:40] + '...' if url else 'nowhere (set --webhook URL)'}")
        if args.test:
            alert(store, "test alert from bmb-hub alerts --test")
    elif args.cmd == "backup":
        try:
            url = offsite_backup(store, args.bucket)
        except Exception as e:
            alert(store, f"hub.db backup to gs://{args.bucket} failed: {type(e).__name__}: {str(e)[:200]}")
            raise SystemExit(1)
        print(f"backed up hub.db to {url}")
    elif args.cmd == "retire":
        if not store.q("SELECT 1 FROM enrollments WHERE task=? UNION SELECT 1 FROM node_tasks WHERE task=?",
                       (args.task, args.task)):
            raise SystemExit(f"No task {args.task!r} on this hub.")
        counts = store.retire(args.task, apply=args.yes)
        print(("Removed" if args.yes else "Would remove") + f" task {args.task}: "
              + ", ".join(f"{n} {what}" for what, n in counts.items()))
        if args.yes:
            print("Finished results are kept. The provider's copy of the data is theirs to delete:\n"
                  "  own machine: ~/bmb-eval/bmb-eval stop, then remove ~/bmb-eval\n"
                  "  sealed: disable their key (the command printed when they connected)")
        else:
            print("Run again with --yes to do it.")
    elif args.cmd == "revoke":
        with store.tx() as db:
            n = db.execute("UPDATE enrollments SET used_by='revoked' WHERE code=? AND used_by IS NULL",
                           (args.code,)).rowcount
        print(f"revoked {args.code}" if n else f"{args.code} is unknown or already used")
    elif args.cmd == "operator-token":
        print(store.set_operator())
    elif args.cmd == "agent-token":
        print(store.add_agent(args.name, args.evaluations, "baseline" if args.baseline else "agent"))
    elif args.cmd == "family":
        if args.action == "set":
            if not args.name or not args.tasks:
                raise SystemExit("usage: bmb-hub family set <name> <task> [<task> ...]")
            store.set_family(args.name, args.tasks)
            print(f"family {args.name}: {', '.join(args.tasks)}")
        else:
            for n, t in store.families().items():
                print(f"{n}: {', '.join(t)}")
    elif args.cmd == "tag":
        if args.action == "list":
            for task, tags in store.tags().items():
                if args.task is None or args.task in tags:
                    print(f"{task}: {', '.join(tags)}")
        else:
            if not args.task or not args.tags:
                raise SystemExit(f"usage: bmb-hub tag {args.action} <task> <tag> [<tag> ...]")
            if args.action == "add":
                if not store.q("SELECT 1 FROM enrollments WHERE task=? UNION SELECT 1 FROM node_tasks WHERE task=?",
                               (args.task, args.task)):
                    raise SystemExit(f"No task {args.task!r} on this hub.")
                try:
                    store.add_tags(args.task, args.tags)
                except ValueError as e:
                    raise SystemExit(str(e))
            else:
                store.remove_tags(args.task, args.tags)
            print(f"{args.task}: {', '.join(store.tags().get(args.task, [])) or '(no tags)'}")
    elif args.cmd == "confidential-image":
        if "@sha256:" not in args.image:
            raise SystemExit("give the image by digest: registry/path@sha256:...")
        if args.stream_bundles != bool(args.for_task) or ((args.pilot_project or args.upload_only) and not args.for_task):
            raise SystemExit("Streaming requires an explicit --for-task; global streaming rollout is disabled")
        if args.bundle_format is not None and not args.stream_bundles:
            raise SystemExit("--bundle-format requires --stream-bundles")
        if args.for_task and not (args.pilot_project or args.upload_only):
            raise SystemExit("Pilot requires a dedicated --pilot-project or explicit --upload-only")
        if args.pilot_project and not re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]",args.pilot_project):
            raise SystemExit("Invalid pilot compute project")
        if args.for_task and (not re.fullmatch(r"[A-Za-z0-9_-]{1,100}",args.for_task)
                              or not store.code_for(args.for_task) or not (args.source and args.provenance)):
            raise SystemExit("Pilot requires an enrolled task, source and provenance")
        provenance = json.loads(Path(args.provenance).read_text()) if args.provenance else None
        conf = {
            "image": args.image, "digest": args.image.split("@", 1)[1],
            "workload_sa": args.workload_sa, "hardware": args.hardware,
            "gpu_preview": args.gpu_preview, "source": args.source,
            **({"signing_key": args.signing_key, "signed_repo": args.signed_repo or args.image.split("@", 1)[0]}
               if args.signing_key else {}),
            **({"bundle_format": args.bundle_format or 2, "pilot_task": args.for_task, "pilot_project": args.pilot_project} if args.stream_bundles else {}),
            **({"upload_only": True} if args.upload_only else {})}
        if args.for_task:
            previous = store.setting("sealed_pilot:"+args.for_task) or {}
            for (nid,) in store.q("SELECT node_id FROM node_tasks WHERE task=?", (args.for_task,)):
                isolation = store.setting("sealed_isolation:"+nid)
                if not isolation or isolation.get("task")!=args.for_task:
                    raise SystemExit("Task already has a non-pilot provider. Its binding and data must not be repurposed.")
                if args.upload_only and not previous.get("upload_only"):
                    raise SystemExit("Refusing to turn an active evaluation node into an intake-only connection.")
            store.set_setting("sealed_pilot_provenance:"+args.for_task,provenance)
            store.set_setting("sealed_pilot_digest:"+args.for_task+":"+conf["digest"],conf)
            store.set_setting("sealed_pilot:"+args.for_task,conf)
            print("Published for the named pilot only. Default image, provider bindings and stored data unchanged.")
            return
        if args.signing_key and not re.fullmatch(r"[A-Z0-9_]{1,40}:[0-9a-f]{64}", args.signing_key):
            raise SystemExit("--signing-key is '<algorithm>:<64 hex characters>'")
        store.set_setting("confidential",conf)
        # Every published image stays launchable for the providers who pinned its digest.
        store.set_setting("confidential_image:" + conf["digest"], conf)
        if args.provenance:
            store.set_setting("confidential_provenance", provenance)
        print(f"providers now approve {conf['digest']}"
              + (f" or any image signed with {args.signing_key}. Providers who approved that key "
                 "(--auto-update) run this release with no new approval; the others keep their version "
                 "until they re-run their connect command"
                 if args.signing_key else "; existing sealed tasks need their providers to re-run "
                 "their connect command"))
    elif args.cmd == "enable-shared-scoring":
        from .enable_shared import set_mode
        try:
            print(set_mode(store, args.mode))
        except ValueError as exc:
            raise SystemExit(str(exc)) from None
    elif args.cmd == "enable-validation-reconcile":
        try:
            enable_once.reconcile(store, args.submission_id)
        except ValueError as exc:
            raise SystemExit(str(exc)) from None
        print("Closed the unconfirmed placement without a score. No retry.")
    elif args.cmd == "enable-validation-once":
        try:
            enable_once.require(args.bucket == enable_once.MODEL_BUCKET)
            enable_once.start(store, GCSBlobs(args.bucket), args.submission_id, args.manifest, args.zone)
        except ValueError as exc:
            raise SystemExit(str(exc)) from None
        print("Validation launch recorded. Do not resubmit; check for the result.")
    elif args.cmd == "confidential-launch":
        from .sealed_launcher import launch, approved_image
        with enable_once.placement(store, args.node_id):
            row = store.q("SELECT confidential FROM nodes WHERE id=?", (args.node_id,), one=True)
            if not row or not row[0]:
                raise SystemExit(f"node {args.node_id} has no sealed data")
            pointers = json.loads(row[0])
            selected = approved_image(store, pointers, args.node_id)
            prev = store.setting(f"sealed_launch:{args.node_id}") or {}
            options = {}
            if selected.get("shared_enable_v6"):
                if prev.get("state") == "launching" or prev.get("cleanup_retry_after", 0) > time.time():
                    raise SystemExit("Enable launch or cleanup pending; let the Hub retry.")
                options = {"start_at": prev.get("place", 0) + int(bool(prev.get("error"))),
                           "enable_target": prev.get("enable_target")}
            res = launch(args.node_id, pointers, selected, network=store.setting("sealed_network"),
                         **options, **scorer_drain.generation_options(store,args.node_id))
            store.set_setting(f"sealed_launch:{args.node_id}", {"at": time.time(), **res, "digest": selected["digest"],
                              **({"shared_enable_v6":True} if selected.get("shared_enable_v6") else {}),
                              **({"pilot_project":selected.get("pilot_project")} if selected.get("pilot_task") else {})})
        print(json.dumps(res, indent=2))
        if selected.get("shared_enable_v6") and res.get("error"):
            raise SystemExit("Enable did not launch. Check the operation before retrying.")
    elif args.cmd == "confidential-network":
        if args.name:
            if not re.fullmatch(r"[a-z]([-a-z0-9]{0,61}[a-z0-9])?", args.name):
                raise SystemExit("a network name: lowercase letters, digits and hyphens")
            store.set_setting("sealed_network", None if args.name == "default" else args.name)
        net = store.setting("sealed_network")
        print(f"sealed VMs start on network '{net}': no public address, outbound only to the hub and "
              "Google's APIs" if net else
              "sealed VMs start on the default network with a public address (outbound unrestricted)")
    elif args.cmd == "confidential-env":
        row = store.q("SELECT confidential FROM nodes WHERE id=?", (args.node_id,), one=True)
        if not row or not row[0]:
            raise SystemExit(f"node {args.node_id} has no sealed data")
        for k, v in json.loads(row[0]).items():
            if k not in ("digest", "signing_key"):
                print(f"{k}={v}")
    elif args.cmd == "status":
        now = time.time()
        root = _repo_root()
        img = published_image(state, sandbox_stamp(root))
        print(f"release {release.describe(root)}; sandbox image: " + (
            "not published yet" if img is None else
            f"stamp {img['stamp'] or 'unstamped'}" + (
                " (current)" if img["current"] else
                f" (STALE: this code expects {sandbox_stamp(root)}; run deploy/gcp/hub deploy)")))
        b = store.setting("last_offsite_backup")
        print("hub.db backup: " + (f"{b['url']}, {(now - b['at']) / 3600:.0f} h ago" if b else
                                   "never (the bmb-hub-backup timer runs `bmb-hub backup` daily)"))
        for nid, name, seen, acc, st, b in store.q(
                "SELECT id, name, last_seen, accepting, status, blocked FROM nodes"):
            age = f"{int(now - seen)}s ago" if seen else "never"
            tasks = [r[0] for r in store.q("SELECT task FROM node_tasks WHERE node_id=?", (nid,))]
            print(f"node {nid} ({name}) last seen {age}, {'accepting' if acc else 'NOT accepting'}: {tasks}")
            b = json.loads(b or "{}")
            for what, why in [("every task", b.get("why")), *(b.get("tasks") or {}).items()]:
                if why:
                    print(f"    no work for {what}: {why}")
            for step, kv in sorted((json.loads(st) if st else {}).items(), key=lambda x: x[1].get("at", 0)):
                fields = ", ".join(f"{k}={v}" for k, v in kv.items() if k not in ("step", "at"))
                print(f"    {time.strftime('%m-%d %H:%M', time.gmtime(kv.get('at', 0)))} {step}: {fields}")
        for task, split, status, n in store.q(
                "SELECT task, split, status, COUNT(*) FROM submissions GROUP BY 1, 2, 3"):
            print(f"task {task}: {split} {status} {n}")
        for task, tags in store.tags().items():
            print(f"tags {task}: {', '.join(tags)}")
        for prob in store.setup_problems(now):
            when = time.strftime('%m-%d %H:%M', time.gmtime(prob["at"]))
            if prob["kind"] == "failed":
                print(f"setup {prob['task']} ({prob['code']}): failed {when} at "
                      f"{SETUP_STEP_TEXT.get(prob['step'], prob['step'])}: {prob['reason']}"
                      + (f" ({prob['detail']})" if prob["detail"] else "")
                      + (" [since completed]" if prob["resolved"] else ""))
            else:
                print(f"setup {prob['task']} ({prob['code']}): STALLED, code used {when} "
                      f"but setup never finished; {stalled_hint(prob)}")
    elif args.cmd == "final":
        for fid in store.request_finals(args.submission_id):
            print(f"queued final evaluation {fid}")
        print("see `bmb-hub results <task or family>` when they're done")
    elif args.cmd == "results" and args.task in store.families():
        tasks = store.families()[args.task]
        marks = ",".join("?" * len(tasks))
        groups = store.q(f"SELECT DISTINCT group_id, agent FROM submissions WHERE task IN ({marks}) "
                         "AND group_id IS NOT NULL" + (" AND agent=?" if args.agent else "")
                         + " ORDER BY created", (*tasks, *([args.agent] if args.agent else [])))
        for gid, agent in groups:
            g = store.group_view(gid) or {}
            r = g.get("result") or g.get("partial") or {}
            per = " ".join(f"{t}={(d.get('metrics') or {}).get(r.get('headline'))}"
                           for t, d in (r.get("datasets") or {}).items())
            print(f"{gid:28s} {agent:20s} {g.get('status', ''):8s} combined={r.get('combined')}  {per}")
            for split, sid, res in store.q("SELECT split, id, result FROM submissions WHERE id LIKE ? "
                                           "AND split='test' ORDER BY id", (gid + "-%final%",)):
                d = json.loads(res) if res else {}
                score = (d.get("metrics") or {}).get(d.get("headline")) if d.get("status") == "ok" else None
                print(f"    final {sid}: {d.get('headline')}={score}" if score is not None
                      else f"    final {sid}: {(d.get('error') or {}).get('code', 'pending')}")
    elif args.cmd == "results":
        q = ("SELECT id, agent, split, status, result FROM submissions WHERE task=?"
             + (" AND agent=?" if args.agent else "") + " ORDER BY created")
        for sid, agent, split, status, res in store.q(q, (args.task, args.agent) if args.agent else (args.task,)):
            r = json.loads(res) if res else {}
            score = (r.get("metrics") or {}).get(r.get("headline")) if r.get("status") == "ok" else None
            what = (f"{r.get('headline')}={score}" if r.get("status") == "ok"
                    else (r.get("error") or {}).get("code", status))
            print(f"{split:10s} {sid:40s} {agent:24s} {what}")
        for code, task, used in store.q("SELECT code, task, used_by FROM enrollments"):
            print(f"code {code} for {task}: {'used by ' + used if used else 'unused'}")


if __name__ == "__main__":
    main()
