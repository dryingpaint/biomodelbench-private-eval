"""Agent-side client. Standard library only, so it drops into any training
environment.

A bundle is a directory. Submitting sends its manifest (file hashes), uploads
only the files the hub doesn't already have (a 20 GB base model goes up once),
then commits.

    from bmb_eval.client import Client
    c = Client("https://eval.provider.org", token)
    c.tasks()                                  # public contracts
    res = c.submit("my_task", "bundle_dir/")   # blocks until released
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, wait
from pathlib import Path
from threading import BoundedSemaphore, Lock
from urllib.parse import urlsplit

from .blobs import manifest_for

_FINISH_REUSE = "/v1/operator/finish-reuse"


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def _finish_reply(req: urllib.request.Request, timeout: float) -> dict:
    """Never forward operator auth or mistake an HTTP error for a successful copy."""
    def unique(pairs):
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise ValueError("duplicate Hub reply key")
        return obj

    try:
        response = urllib.request.build_opener(_NoRedirect).open(req, timeout=timeout)
    except urllib.error.HTTPError as exc:
        response = exc
    with response:
        if response.status == 200:
            return json.loads(response.read(), object_pairs_hook=unique)
        if response.status == 404:
            legacy = {"error": {"code": "not_found", "message": "No such endpoint."}}
            if json.loads(response.read(), object_pairs_hook=unique) == legacy:
                return {"copied": 0}  # pre-reuse Hub; use the ordinary upload plan
        raise RuntimeError("Hub refused finish reuse")


def _stamp(s: os.stat_result) -> tuple:
    return s.st_dev, s.st_ino, s.st_mode, s.st_size, s.st_mtime_ns, s.st_ctime_ns


def _snapshot(root: Path) -> dict:
    """Include the directories themselves; never descend through a symlink."""
    pending, snapshot = [root], {}
    while pending:
        path = pending.pop()
        s = path.lstat()
        if stat.S_ISDIR(s.st_mode):
            pending.extend(path.iterdir())
        elif path == root or not stat.S_ISREG(s.st_mode):
            raise ValueError(f"{path}: expected a bundle directory of regular files")
        snapshot[path] = _stamp(s)
    return snapshot


def _check_file(path: Path, f, entry: dict) -> None:
    """The open file f is still the one in the manifest. Its stamp can move without a change (a
    network drive can report a chmod's ctime late), so the content decides. Leaves f at its start."""
    s = os.fstat(f.fileno())
    if not (stat.S_ISREG(path.lstat().st_mode) and s.st_size == entry["size"]
            and bool(s.st_mode & 0o111) == entry.get("executable", False)
            and hashlib.file_digest(f, "sha256").hexdigest() == entry["sha256"]):
        raise ValueError("bundle changed during upload session")
    f.seek(0)


def _check_bundle(root: Path, snapshot: dict, manifest: dict) -> None:
    now = _snapshot(root)
    if now.keys() != snapshot.keys():
        raise ValueError("bundle changed during upload session")
    files = {root / f["path"]: f for f in manifest["files"]}
    for path, stamp in now.items():
        if stamp == snapshot[path]:
            continue
        if stat.S_IFMT(stamp[2]) != stat.S_IFMT(snapshot[path][2]):
            raise ValueError("bundle changed during upload session")
        if path in files:                       # not a directory or __pycache__
            with path.open("rb") as f:
                _check_file(path, f, files[path])
        snapshot[path] = stamp                  # from before the read: a later write shows


def _check_plan(hub: str, r: dict, files: dict) -> None:
    """Validate the entire response before sending any file or token."""
    sid, plan = r.get("submission_id"), r.get("uploads")
    if ("error" in r or not isinstance(sid, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", sid)
            or not isinstance(plan, list)):
        raise ValueError("invalid Hub upload plan")
    origin = urlsplit(hub)
    for up in plan:
        if (not isinstance(up, dict) or not isinstance(up.get("url"), str)
                or not isinstance(up.get("sha256"), str) or not isinstance(up.get("headers", {}), dict)):
            raise ValueError("invalid Hub upload request")
        file = files.get(up["sha256"])
        try:
            url = urlsplit(up["url"])
            local = (url.scheme, url.hostname, url.port) == (origin.scheme, origin.hostname, origin.port)
        except ValueError:
            raise ValueError("invalid Hub upload URL") from None
        if (not file or up.get("path", file["path"]) != file["path"]
                or type(up.get("size")) is not int or up["size"] != file["size"]
                or up.get("method", "PUT") != "PUT" or not url.hostname or url.username is not None
                or url.fragment or re.search(r"[\x00-\x20\x7f]", up["url"])
                or url.scheme not in ("https", "http") or type(up.get("auth", False)) is not bool
                or up.get("headers", {}) not in ({}, {"Content-Type": "application/octet-stream"})
                or (not local and (up.get("auth") or url.scheme != "https"))):
            raise ValueError("invalid Hub upload request")


class UploadSession:
    """Share one manifest per immutable bundle path and one PUT limit per runner finish.

    Use as a context manager, joining all submitting threads before exit. Only for
    trusted, quiescent directories: a file whose metadata moved is hashed again, which
    detects changes, not hostile concurrent writers. No Hub decisions, URLs or credentials are cached.
    """

    def __init__(self, max_workers: int = 4):
        if type(max_workers) is not int or max_workers < 1:
            raise ValueError("max_workers must be a positive integer")
        self._workers = max_workers
        self._pool = None
        self._lock = Lock()
        self._bundles = {}

    def __enter__(self) -> UploadSession:
        if self._pool is not None:
            raise RuntimeError("upload session already active")
        self._slots = BoundedSemaphore(self._workers)
        self._pool = ThreadPoolExecutor(max_workers=self._workers)
        return self

    def __exit__(self, *exc):
        self._pool.shutdown(wait=True)
        self._pool = None
        self._bundles.clear()

    def _prepare(self, bundle: Path) -> tuple[dict, dict]:
        if self._pool is None:
            raise RuntimeError("upload session not active")
        with self._lock:
            if bundle not in self._bundles:
                # Do not let another route select a different tree if hashing fails.
                self._bundles[bundle] = None
                snapshot = _snapshot(bundle)
                self._bundles[bundle] = manifest_for(bundle), snapshot
            if self._bundles[bundle] is None:
                raise ValueError("bundle preparation previously failed")
            manifest, snapshot = self._bundles[bundle]
        _check_bundle(bundle, snapshot, manifest)
        return manifest, snapshot

    def _send(self, send, plan: list) -> None:
        # Reserve a slot before submitting: even several large routes together
        # cannot enqueue more than max_workers unfinished PUTs.
        pending = set()
        try:
            for up in plan:
                self._slots.acquire()
                try:
                    for f in tuple(pending):
                        if f.done():
                            f.result()
                            pending.remove(f)
                    future = self._pool.submit(send, up)
                except BaseException:
                    self._slots.release()
                    raise
                future.add_done_callback(lambda _: self._slots.release())
                pending.add(future)
            for f in pending:
                f.result()
        except BaseException:
            for f in pending:
                f.cancel()
            wait(pending)
            raise


class Client:
    def __init__(self, url: str, token: str, timeout: float = 60):
        self.url = url.rstrip("/")
        self.token = token
        self.timeout = timeout

    def _req(self, method: str, path: str, body: dict | None = None, attempts: int = 6) -> dict:
        """JSON request. Temporary failures (hub restarting, network blips) are
        retried with backoff, so long waits survive a hub update."""
        data = json.dumps(body).encode() if body is not None else None
        for attempt in range(attempts):
            req = urllib.request.Request(self.url + path, data=data, method=method, headers={
                "Authorization": f"Bearer {self.token}", "Content-Type": "application/json"})
            if path == _FINISH_REUSE:
                return _finish_reply(req, self.timeout)
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as r:
                    return json.loads(r.read())
            except urllib.error.HTTPError as e:
                if e.code in (502, 503, 504) and attempt < attempts - 1:
                    time.sleep(2 ** attempt)
                    continue
                try:
                    return json.loads(e.read())
                except Exception:
                    raise e
            except (urllib.error.URLError, OSError):
                if attempt == attempts - 1:
                    raise
                time.sleep(2 ** attempt)
        raise RuntimeError("unreachable")

    def tasks(self) -> dict:
        return self._req("GET", "/v1/tasks")

    def agent_submissions(self, agent: str) -> dict:
        """Operator: an attempt's validation submissions with each dataset's result."""
        import urllib.parse
        return self._req("GET", "/v1/operator/submissions?agent=" + urllib.parse.quote(agent, safe=""))

    def all_submissions(self, page: int = 2000) -> list[dict]:
        """Operator: every submission row on the hub (one per dataset; validation and final),
        oldest first. Raises on a hub error, so a failed page is never a shorter list."""
        out, after = [], 0
        while after is not None:
            r = self._req("GET", f"/v1/operator/submissions/all?after={after}&limit={page}")
            if "submissions" not in r:
                raise RuntimeError(f"hub: {(r.get('error') or {}).get('code', r)}")
            out += r["submissions"]
            after = r["next"]
        return out

    def contract(self, task: str) -> dict:
        for t in self.tasks()["tasks"]:
            if t["contract"]["id"] == task:
                return t["contract"]
        raise KeyError(task)

    def submit_async(self, task: str, bundle: str | Path, retries: int = 3,
                     final_candidate: bool = False, *, uploads: UploadSession | None = None) -> dict:
        """Upload a bundle directory and queue it. Returns {submission_id, status}
        or the hub's {"error": ...}. final_candidate=True registers it for final
        evaluation without a validation run (e.g. too big for validation limits).
        With uploads, the non-idempotent creation POST is never replayed."""
        bundle = Path(bundle)
        if uploads is None:
            manifest = manifest_for(bundle)
            options = {}
        else:
            if type(retries) is not int or retries < 1:
                raise ValueError("at least one PUT attempt required")
            bundle = bundle.absolute()
            manifest, snapshot = uploads._prepare(bundle)
            options = {"attempts": 1}
        r = self._req("POST", f"/v1/tasks/{task}/submissions",
                      {"manifest": manifest, "final_candidate": final_candidate}, **options)
        if "submission_id" not in r and (uploads is None or "error" in r):
            return r
        files = {f["sha256"]: f for f in manifest["files"]}
        if uploads is not None:
            _check_plan(self.url, r, files)

        def send(up):
            path = bundle / files[up["sha256"]]["path"]
            for attempt in range(retries):
                try:
                    if uploads is None:
                        self._put(up, path)
                    else:
                        self._put(up, path, expected=(snapshot[path], files[up["sha256"]]))
                    break
                except (urllib.error.URLError, OSError):
                    if attempt == retries - 1:
                        raise
                    time.sleep(2 ** attempt)

        if uploads is None:
            with UploadSession() as own:
                own._send(send, r["uploads"])
        else:
            uploads._send(send, r["uploads"])
            _check_bundle(bundle, snapshot, manifest)
        sid = r["submission_id"]
        receipt = self._req("POST", f"/v1/submissions/{sid}/commit")
        if uploads is None or ("error" in receipt and "submission_id" not in receipt):
            return receipt
        statuses = ("registered",) if final_candidate else ("pending", "done")
        if ("error" in receipt or receipt.get("submission_id") != sid
                or receipt.get("status") not in statuses):
            raise ValueError("invalid Hub commit receipt")
        return receipt

    def _put(self, up: dict, path: Path, *, expected: tuple | None = None) -> None:
        headers = {**up.get("headers", {}), "Content-Length": str(up["size"])}
        if up.get("auth"):
            headers["Authorization"] = f"Bearer {self.token}"
        with path.open("rb") as f:
            if expected is not None and not (_stamp(path.lstat()) == _stamp(os.fstat(f.fileno())) == expected[0]):
                _check_file(path, f, expected[1])
            req = urllib.request.Request(up["url"], data=f, method=up.get("method", "PUT"),
                                         headers=headers)
            urllib.request.urlopen(req, timeout=max(self.timeout, 3600)).read()

    def register_final(self, task: str, bundle: str | Path, *,
                       uploads: UploadSession | None = None) -> dict:
        """Register a model as a final-evaluation candidate: uploaded and kept,
        never run on validation, no evaluation budget spent. Returns
        {submission_id, status: "registered"}."""
        if uploads is None:
            return self.submit_async(task, bundle, final_candidate=True)
        return self.submit_async(task, bundle, final_candidate=True, uploads=uploads)

    def seed_finish(self, source_id: str, source_token: str, target_token: str, route: str,
                    bundle: Path, *, uploads: UploadSession) -> int:
        """Operator only: seed large files before the target's normal upload and commit.
        Never replay a lost reply or expose the Hub's response in a runner error."""
        bundle = bundle.absolute()
        manifest, snapshot = uploads._prepare(bundle)
        if not any(f["size"] >= 1 << 20 for f in manifest["files"]):
            return 0
        body = {"source_id": source_id,
                "source_key": hashlib.sha256(source_token.encode()).hexdigest(),
                "target_key": hashlib.sha256(target_token.encode()).hexdigest(),
                "route": route, "manifest": manifest}
        op = Client(self.url, self.token, timeout=max(120, self.timeout))
        try:
            result = op._req("POST", _FINISH_REUSE, body, attempts=1)
        except Exception:
            result = None  # Raise outside this handler; never chain a sensitive transport error.
        _check_bundle(bundle, snapshot, manifest)
        if (not isinstance(result, dict) or set(result) != {"copied"}
                or type(result["copied"]) is not int or not 0 <= result["copied"] <= 128):
            raise RuntimeError("Hub finish reuse failed")
        return result["copied"]

    # Operator token (bmbo_…) only, for automated runs. These return the hub's
    # JSON, {"error": ...} included.

    def agent_token(self, name: str, evaluations: int, rotate: bool = False,
                    kind: str = "agent") -> dict:
        """Issue one attempt's agent token with an evaluation budget: {name, kind, token}. An
        existing name is refused unless rotate=True. kind="baseline" is for BioModelBench's
        own reference models: their final evaluations count against the task's
        baseline_final_evaluations instead of the agents' final_evaluations."""
        body = {"name": name, "evaluations": evaluations, "rotate": rotate}
        if kind != "agent":
            body["kind"] = kind     # an agent token's request is the same as before kinds
        return self._req("POST", "/v1/operator/agent-tokens", body)

    def request_final(self, submission_id: str, again: bool = False) -> dict:
        """Final (test set) evaluations of a submission, one per dataset: {finals: [ids]}.
        Idempotent: a dataset that already has one keeps it unless again=True, since each
        dataset allows only a few."""
        return self._req("POST", f"/v1/operator/submissions/{submission_id}/final", {"again": again})

    def final(self, submission_id: str) -> dict:
        """The latest final evaluations of a submission: {status, tasks, result}, where
        result (once every dataset is done) has the per-dataset results and the combined headline."""
        return self._req("GET", f"/v1/operator/submissions/{submission_id}/final")

    def status(self, submission_id: str) -> dict:
        return self._req("GET", f"/v1/submissions/{submission_id}")

    def wait(self, submission_id: str, poll_s: float = 10, max_wait_s: float = 6 * 3600,
             partial_after_s: float | None = None) -> dict:
        """Poll a submission until it is done and return its status response. A family
        submission is done only when every dataset has reported, and one slow node holds
        that up: with partial_after_s, the wait ends there instead (or at max_wait_s if
        sooner) and returns the still-pending response, whose `partial` (if any dataset has
        reported) has those datasets' results and the names of the ones still out. Without
        it, TimeoutError after max_wait_s."""
        start = time.time()
        limit = max_wait_s if partial_after_s is None else min(max_wait_s, partial_after_s)
        while True:
            s = self.status(submission_id)
            if s.get("status") == "done":
                return s
            if time.time() - start >= limit:
                if partial_after_s is not None and s.get("status") == "pending":
                    return s
                raise TimeoutError(f"submission {submission_id} not released after {limit:.0f}s")
            time.sleep(poll_s)

    def submit(self, task: str, bundle: str | Path, poll_s: float = 10,
               max_wait_s: float = 6 * 3600, partial_after_s: float | None = None) -> dict:
        """Submit and wait for the released result. Returns the node's payload,
        or the refusal ({"error": ...}) if the submission was not accepted.
        With partial_after_s, a submission still pending by then returns
        {"status": "partial", "submission_id", "datasets", "pending", ...} instead (see
        wait): never the full result, and status(submission_id) has that once it is done."""
        r = self.submit_async(task, bundle)
        if "submission_id" not in r:
            return r
        s = self.wait(r["submission_id"], poll_s, max_wait_s, partial_after_s)
        if s["status"] == "done":
            return s["result"]
        nothing = {"datasets_scored": 0, "datasets": {}, "pending": s.get("tasks") or [s.get("task")]}
        return {"status": "partial", "submission_id": r["submission_id"], **(s.get("partial") or nothing)}
