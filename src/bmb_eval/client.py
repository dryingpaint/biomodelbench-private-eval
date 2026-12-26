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

import json
import time
import urllib.error
import urllib.request
from pathlib import Path

from .blobs import manifest_for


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
                     final_candidate: bool = False) -> dict:
        """Upload a bundle directory and queue it. Returns {submission_id, status}
        or the hub's {"error": ...}. final_candidate=True registers it for final
        evaluation without a validation run (e.g. too big for validation limits)."""
        bundle = Path(bundle)
        manifest = manifest_for(bundle)
        r = self._req("POST", f"/v1/tasks/{task}/submissions",
                      {"manifest": manifest, "final_candidate": final_candidate})
        if "submission_id" not in r:
            return r
        paths = {f["sha256"]: bundle / f["path"] for f in manifest["files"]}
        for up in r["uploads"]:
            for attempt in range(retries):
                try:
                    self._put(up, paths[up["sha256"]])
                    break
                except (urllib.error.URLError, OSError):
                    if attempt == retries - 1:
                        raise
                    time.sleep(2 ** attempt)
        return self._req("POST", f"/v1/submissions/{r['submission_id']}/commit")

    def _put(self, up: dict, path: Path) -> None:
        headers = {**up.get("headers", {}), "Content-Length": str(up["size"])}
        if up.get("auth"):
            headers["Authorization"] = f"Bearer {self.token}"
        with path.open("rb") as f:
            req = urllib.request.Request(up["url"], data=f, method=up.get("method", "PUT"),
                                         headers=headers)
            urllib.request.urlopen(req, timeout=max(self.timeout, 3600)).read()

    def register_final(self, task: str, bundle: str | Path) -> dict:
        """Register a model as a final-evaluation candidate: uploaded and kept,
        never run on validation, no evaluation budget spent. Returns
        {submission_id, status: "registered"}."""
        return self.submit_async(task, bundle, final_candidate=True)

    # Operator token (bmbo_…) only, for automated runs. Like every call here, these
    # return the hub's JSON, {"error": ...} included.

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
