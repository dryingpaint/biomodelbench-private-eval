"""One single-GPU Enable VM per lane. No second model ever enters its sandbox.

The Hub owns queue order; the provider's encrypted ledger owns permission to
start, charges and durable receipts. The per-VM Store is ephemeral scratch for
the unchanged model runner. It never restores or saves the legacy database.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import time
import urllib.error
import urllib.request
from http.client import HTTPException
from pathlib import Path
from urllib.parse import urlsplit

from . import enable_once, enable_pool_config as policy, enable_shared as e
from . import confidential, node
from .errors import EvalError


def _require(ok):
    if not ok:
        raise ValueError("Enable pool not confirmed. Preserve the assignment for reconciliation.")


def _canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _sha(obj):
    return hashlib.sha256(_canonical(obj).encode()).hexdigest()


def _unique(items):
    obj = dict(items)
    _require(len(obj) == len(items))
    return obj


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


class Client(node.HubAPI):
    """Bind every request to one release, one physical slot and one boot label."""

    _delivery = None  # Installed only by the initial five-slot Lane.

    def __init__(self, url, secret, config, lane):
        super().__init__(url, secret)
        target = urlsplit(self.url)
        _require(target.hostname and not target.username and not target.password
                 and not target.query and not target.fragment
                 and (target.scheme == "https" or (
                     target.scheme == "http" and target.hostname in ("127.0.0.1", "::1"))))
        self.config = json.loads(policy.canonical(config))
        _require(type(lane) is int and 0 <= lane < config["slots"])
        _require(secret and self.scorer_generation in (None, config["generation"]))
        self.lane = lane
        self.boot = config["boots"][lane]
        self.scorer_generation = config["generation"]
        self.poll = None
        self.busy = False
        self._open = urllib.request.build_opener(_NoRedirect).open

    def _req(self, method, path, body=None, *, strict_ack=False):
        _require(path.startswith("/v1/node/"))
        headers = {
            "Content-Type": "application/json",
            "Authorization": "Bearer " + self.secret,
            "X-BMB-Scorer-Generation": self.scorer_generation,
            "X-BMB-Enable-Config": _sha(self.config),
            "X-BMB-Enable-Lane": str(self.lane),
            "X-BMB-Enable-Boot": self.boot,
        }
        if method == "GET":
            _require(path == "/v1/node/next" and self.poll is not None)
            headers["X-BMB-Enable-Poll"] = self.poll
            if self._delivery is not None:
                headers.update(self._delivery.outgoing(self.poll))
        data = _canonical(body).encode() if body is not None else None
        req = urllib.request.Request(self.url + path, data, headers, method=method)
        try:
            with self._open(req, timeout=self.timeout) as response:
                if strict_ack:
                    return node._read_ack(response)
                if response.status == 204 and method == "GET":
                    flags = response.headers.get_all("X-BMB-Enable-Busy")
                    _require(flags in (["0"], ["1"]))
                    self.busy = flags == ["1"]
                    if self._delivery is not None:
                        self._delivery.received(response.headers, self.poll, flags[0])
                    return None
                _require(response.status == 200)
                raw = response.read(32 * 1024 * 1024 + 1)
                _require(len(raw) <= 32 * 1024 * 1024)
                obj = json.loads(raw.decode("utf8"), object_pairs_hook=_unique)
                _require(isinstance(obj, dict))
                return obj
        except urllib.error.HTTPError as exc:
            raise node.HubError("Pool request refused.", exc.code) from None
        except (OSError, HTTPException, ValueError, TypeError, RecursionError):
            raise node.HubError("Pool response not confirmed.") from None

    def next(self):
        # A transport retry is the same poll. A lost handout is NOT permission
        # to assign a different job (or to run this one twice).
        self.poll = self.poll or secrets.token_hex(16)
        job = self._req("GET", "/v1/node/next")
        if job is not None:
            self.busy = True
            if self._delivery is not None:
                self._delivery.retire()
        self.poll = None
        return job

    def result(self, sid, payload):
        _require(type(sid) is str and re.fullmatch(r"[\w-]{1,128}", sid, re.ASCII))
        ack = self._req("POST", "/v1/node/results/" + sid, payload, strict_ack=True)
        expected = dict(ok=True, sid=sid, generation=self.scorer_generation,
                        lane=self.lane, boot=self.boot, sha256=_sha(payload))
        if _canonical(ack) != _canonical(expected):
            raise node.HubError("Pool receipt mismatch.", 409)


class PoolWorker(node.Worker):
    """Only Lane may schedule work; ordinary recovery would bypass the pool ledger."""

    def step(self):
        raise RuntimeError("Use the provider-authorized lane scheduler.")

    def _read_descriptor(self, sid):
        try:
            return json.loads((self.queue_dir / f"{sid}.json").read_text(), object_pairs_hook=_unique)
        except (OSError, ValueError, RecursionError):
            # An unreadable or ambiguous file cannot authorize model access.
            # _bundle will give this reservation an uncharged error.
            return {}

    def _bundle(self, members, job, downloads):
        _require(len(members) == 1)
        try:
            self._check_descriptor(*members[0], job)
        except Exception:
            self._hand_back(members[0][0], members[0][1], None)
            return None
        return super()._bundle(members, job, downloads)

    def _prepare_for_prediction(self, sid, task, submitter, job):
        try:
            self._check_descriptor(sid, task, submitter, job)
            if job["split"] == "test":
                _require(self._may_unseal())
        except Exception:
            self._hand_back(sid, task, None)
            return False
        if not super()._prepare_for_prediction(sid, task, submitter, job):
            return False
        # Downloads may take minutes. Neither the original claim nor the
        # pre-download policy check is authority to start now.
        try:
            _require(self._permit_start(sid, task, submitter, job) is True)
        except Exception:
            self._hand_back(sid, task, None)
            return False
        return True

    def _hand_back(self, sid, task, e, count=True):
        # A transfer failed before prediction. No invisible handback or replay:
        # return a durable uncharged infrastructure receipt for this exact SID.
        self._settle(sid, task, dict(run_id=sid, task=task, status="error", counted=False,
                                    error=EvalError("infra_error").public()), uncount=True)

    def _requeue_lost(self, sid, task, e):
        # The ordinary worker can requeue a vanished sandbox. Its state is
        # ambiguous across machines; the stock terminal error is safer here.
        return False


def _slot_job(job, lane):
    from .blobs import manifest_id
    _require(isinstance(job, dict) and job.get("task") == e.TASK)
    sid = job.get("submission_id")
    _require(type(sid) is str and re.fullmatch(r"[\w-]{1,128}", sid, re.ASCII))
    agent = job.get("submitter")
    _require(type(agent) is str and agent and not agent.startswith(enable_once.PREFIX))
    _require(job.get("split") in ("validation", "test")
             and job.get("kind") in ("agent", "baseline"))
    _require(lane == 0 or (job["split"] == "validation" and job["kind"] == "agent"
                          and not agent.endswith(":score")))
    _require(type(job.get("manifest")) is dict and manifest_id(job["manifest"]) == job.get("bundle_id"))
    return sid


def _deliver(api, ledger):
    pending = ledger.pending()
    for sid, receipt in pending:
        api.result(sid, receipt)  # verifies exact, committed acknowledgement
        ledger.posted(sid, receipt)
    return bool(pending)


class Lane:
    """Serial locally, parallel across VMs. Only the CAS winner can dispatch."""

    def __init__(self, worker, ledger, verify_policy):
        _require(worker._sealed_enable() and worker.parallel == 1 and not worker.cfg.batch_families)
        self.worker = worker
        self.ledger = ledger
        self.verify_policy = verify_policy
        self.api = worker.api
        _require(ledger.bound_to(self.api.config, self.api.lane, self.api.boot))
        worker._permit_start = self._permit_start
        worker._check_descriptor = self._check_descriptor
        worker._may_unseal = self._may_unseal
        self.job = None
        self.waiting = None
        self.next_hello = 0.0
        self.stop = False
        if (isinstance(self.api, Client) and self.api.config["slots"] == 5
                and "parent_sha256" not in self.api.config):
            from .enable_delivery import Delivery
            if self.api._delivery is None:
                self.api._delivery = Delivery(self)
            else:
                # Reusing a client for recovery must not rearm intake or
                # reuse an answer from the previous scheduler.
                self.api._delivery.retire()

    def _check_descriptor(self, sid, task, submitter, descriptor):
        _require(self.job is not None and self.job["submission_id"] == sid
                 and self.job["task"] == task and self.job["submitter"] == submitter)
        split = self.job["split"]
        limits = self.worker.cfg.tasks[task].contract.limits_for(split, sealed=True)
        files = node.check_manifest(self.job["manifest"], limits.max_bundle_gb << 30)
        expected = dict(files=files, bundle_id=self.job["bundle_id"], split=split, kind=self.job["kind"])
        _require(_canonical(descriptor) == _canonical(expected))

    def _may_unseal(self):
        return (not self.stop and self.api.lane == 0 and self.verify_policy() is True
                and self.worker.accepting() and self.worker._validation_gpu_ready() and not self.stop)

    def _permit_start(self, sid, task, submitter, descriptor):
        w = self.worker
        self._check_descriptor(sid, task, submitter, descriptor)
        _require(not self.stop and w.accepting() and w._validation_gpu_ready())
        _require(self.verify_policy() is True and self.ledger.authorized(self.job) is True)
        _require(self.verify_policy() is True)
        self._check_descriptor(sid, task, submitter, descriptor)
        return w.accepting() and w._validation_gpu_ready() and not self.stop

    def _collect(self):
        w = self.worker
        sid = self.job["submission_id"]
        running = w._jobs.get(sid)
        if running and running[0].is_alive():
            return False
        if running:
            running[0].join()
            del w._jobs[sid]
        # No publication before the runner and sandbox teardown have completed.
        # A transfer failure/partial cleanup never authorizes a second execution.
        _require(not w._jobs and not w._assembled)
        for path in (w.queue_dir / f"{sid}.json", w.cfg.blob_dir.parent / "bundles" / sid):
            try:
                path.lstat()
            except FileNotFoundError:
                continue
            raise ValueError("Unconfirmed pool cleanup.")
        rows = w.store.released_unposted()
        if not rows:
            _require(not w.store.unfinished() and list(w.store.unposted()) == [sid])
            return False  # a future release clock must not be shortened
        _require(len(rows) == 1 and rows[0][0] == sid)
        body = rows[0][1]
        with w.store.lock:
            row = w.store.db.execute(
                "SELECT split FROM submissions WHERE id=? AND status='done'", (sid,)
            ).fetchone()
        _require(row is not None)
        counted = row[0] in ("validation", "test") and (
            body.get("error", {}).get("code") not in ("quota_exceeded", "final_quota_exceeded")
        )
        self.ledger.finish(self.job, body, counted=counted)
        # Only local scratch: on every later failure the provider outbox is
        # authoritative, including a lost 200 after a successful POST.
        w.store.mark_posted(sid)
        self.job = None
        _deliver(self.api, self.ledger)
        w._evict()
        return True

    def _admit(self, job):
        w = self.worker
        sid = _slot_job(job, self.api.lane)
        _require(not w.store.has(sid) and not w._jobs and not self.job)
        _require(self.verify_policy() is True and w.accepting() and w._validation_gpu_ready())
        grant = self.ledger.reserve(job)
        if grant == "busy":
            # A Hub receipt can precede the provider's acknowledgment write.
            # Keep this exact handout until the competing exclusive job clears.
            self.waiting = job
            return
        _require(grant in ("start", "quota"))
        self.waiting = None
        self.job = job
        if grant == "quota":
            code = "final_quota_exceeded" if job["split"] == "test" else "quota_exceeded"
            w._refuse(sid, e.TASK, job["submitter"], job["split"], job["kind"], EvalError(code), new=True)
            return
        need = w._take(job)
        if need is None:
            # A malformed bundle may already have produced a gated refusal.
            # No-space without a descriptor is a known pre-execution failure.
            if not w.store.has(sid):
                w.store.refuse_new(sid, e.TASK, job["submitter"], job["split"] + "_refused",
                                   job["kind"], dict(run_id=sid, task=e.TASK, status="error",
                                                      counted=False, error=EvalError("infra_error").public()))
            return
        _require(self.verify_policy() is True and w.accepting() and w._validation_gpu_ready())
        w._dispatch(sid, e.TASK, job["submitter"], need, job.get("downloads") or {})

    def step(self):
        w = self.worker
        # Only a verified 204/0 in THIS step permits idle shutdown. A pause,
        # disk shortage or skipped poll cannot reuse an earlier empty queue.
        self.api.busy = True
        if self.job is not None:
            if self._collect():
                return True
        elif _deliver(self.api, self.ledger):
            return True
        now = time.monotonic()
        ready = not self.stop and w.accepting() and not w._validation_gpu_lost
        if now >= self.next_hello:
            tasks = {e.TASK: w.cfg.tasks[e.TASK].contract.public()} if ready else {}
            reply = self.api.hello(tasks, ready, self.ledger.held(), w.status, w.why_not(), w._blocked)
            _require(reply.get("ok") is True)
            versions = reply.get("versions") or {}
            _require(versions.get(e.TASK, 7) == 7)
            self.next_hello = now + node.HELLO_S
        if self.job is not None:
            return True
        if not ready or not w._validation_gpu_ready() or not w._room_on_disk(w._deferred_need):
            return False
        _require(self.verify_policy() is True)
        job = self.waiting if self.waiting is not None else self.api.next()
        if job is None:
            return False
        self._admit(job)
        return True


def _from_env(env):
    """The untrusted VM launcher may select a reviewed slot, not a provider."""
    _require(all(env.get(k) == v for k, v in e.POINTERS.items() if k != "digest"))
    _require(env.get("BMB_NODE_ID") == e.NODE)
    raw = env.get("BMB_ENABLE_POOL", "")
    _require(0 < len(raw) < 2048)
    config = policy.validate(json.loads(raw, object_pairs_hook=_unique))
    _require(policy.canonical(config) == raw)
    _require(config["generation"] == env.get("BMB_SCORER_GENERATION"))
    label = env.get("BMB_ENABLE_LANE", "")
    _require(label in tuple(str(i) for i in range(config["slots"])))
    return config, int(label)


class Permit:
    """Pin the provider's opt-in and its v7 objects, not just VM metadata."""

    def __init__(self, bucket, config):
        from . import sealed_shards

        _require(bucket.name == e.POINTERS["BUCKET"].removeprefix("gs://"))
        self.bucket = bucket
        self.manifest = f"{confidential.PREFIX}/{e.TASK}{sealed_shards.MANIFEST_SUFFIX}"
        self.path = confidential.PREFIX + "/enable-pool-v1.json"
        raw = policy.canonical(config).encode()
        obj = bucket.get_blob(self.path, retry=None)
        _require(obj is not None and obj.size == len(raw) and obj.generation and obj.metageneration == 1)
        self.version = (obj.generation, obj.metageneration)
        _require(bucket.blob(self.path).download_as_bytes(
            if_generation_match=obj.generation, if_metageneration_match=obj.metageneration,
            raw_download=True, retry=None) == raw)
        self.metadata = dict(obj.metadata or {})
        _require(set(self.metadata) == {"v7-generation", "wrapped-generation"})
        _require(all(type(v) is str and re.fullmatch("[1-9][0-9]{0,18}", v)
                     for v in self.metadata.values()))
        self.pins = {
            self.manifest: self.metadata["v7-generation"],
            confidential.PREFIX + "/state.dek.enc": self.metadata["wrapped-generation"],
            f"{confidential.PREFIX}/state-{e.NODE}.enc": config["seed_generation"],
        }
        self.verify()

    def verify(self):
        obj = self.bucket.get_blob(self.path, retry=None)
        _require(obj and (obj.generation, obj.metageneration) == self.version
                 and obj.metadata == self.metadata)
        for path, version in self.pins.items():
            item = self.bucket.get_blob(path, retry=None)
            _require(item and str(item.generation) == version)
        return True


def _open_task(root, permit, kms, lane):
    """An isolated v7-only reader. No listing, legacy fallback or unrelated tasks."""
    import threading

    from . import sealed_shards
    from .hub import HubStore

    bucket = permit.bucket
    blob = bucket.get_blob(permit.manifest, retry=None)
    _require(blob and str(blob.generation) == permit.pins[permit.manifest])
    manifest, dek = sealed_shards.read_manifest(
        blob, e.TASK, lambda data: kms.decrypt(name=e.POINTERS["KEY"], ciphertext=data).plaintext)
    info = manifest["node"]
    _require(info["node_id"] == e.NODE and info["task"] == e.TASK
             and info["hub"] == "https://eval.biomodelbench.org"
             and type(info["secret"]) is str and info["secret"]
             and type(info["package_version"]) is int and info["package_version"] == 7
             and manifest["has_test_split"] is True)
    for split, filename in (
        ("ans", "data/answers.parquet"),
        ("val", "data/inputs_validation/samples.parquet"),
        ("test", "data/inputs_test/samples.parquet"),
    ):
        _require(sum(entry["path"] == filename for entry in manifest["files"][split]) == 1)
    task = root / "tasks" / e.TASK
    data = root / "private" / e.TASK
    hashes = sealed_shards.extract_splits(
        bucket, manifest, dek, ("meta", "ans", "val"), task, data)
    # HubStore.package_files is the enrollment's canonical text/base64 encoding.
    # Check the complete inventory too: that helper omits hidden and cache files.
    files = HubStore.package_files(task)
    _require({f["path"] for f in manifest["files"]["meta"]} == {"task/" + f for f in files})
    _require(e.reviewed_enrollment([(7, _canonical(files))]))
    lazy = {}
    if lane == 0:
        lazy[e.TASK] = confidential._lazy_unsealer(
            bucket, manifest, dek, root, data, lazy, threading.Lock())

    def prepare_split(task_id, split):
        _require(lane == 0 and task_id == e.TASK and split == "test")
        if task_id in lazy:
            permit.verify()
            lazy[task_id](cfg)

    tasks = {e.TASK: (task, data, dict(info, has_test_split=(lane == 0)))}
    from .config import Config
    path = confidential.write_config(root, tasks, "confidential", Path("/var/bmb/blobs"))
    cfg = Config.load(path)
    _require(_sha(cfg.tasks[e.TASK].contract.public()) == enable_once.CONTRACT)
    _require(cfg.sealed and cfg.node_name == "sealed" and not cfg.retain_bundles)
    return cfg, hashes, prepare_split


MAX_STALLED_S = 8 * 3600


def _serve(worker, ledger, permit):
    # Recover a completed, durable result before trying to obtain a fresh
    # session. Never re-run a lost reservation or reset an ambiguous session.
    permit.verify()
    for attempt in range(5):
        try:
            _deliver(worker.api, ledger)
            break
        except node.HubError:
            if attempt == 4:
                raise
            time.sleep(5)
    ledger.check()
    lane = Lane(worker, ledger, permit.verify)
    idle = time.monotonic()
    failure_since = None
    last_wait = last_hold = None
    waiting_since = held_since = idle
    try:
        while True:
            # A sibling may publish between a no-work response and the next
            # inventory read. Only consider a poll that began after the last
            # outstanding receipt cleared.
            eligible = (lane.job is None and lane.waiting is None and not worker._jobs
                        and time.monotonic() - idle > confidential.IDLE_EXIT_S)
            before = ledger.held() if eligible else None
            try:
                busy = lane.step()
                failure_since = None
            except node.HubError as fault:
                if fault.status in (400, 401, 403, 404, 409):
                    raise
                if failure_since is None:
                    failure_since = time.monotonic()
                if time.monotonic() - failure_since >= min(600, confidential.IDLE_EXIT_S):
                    raise
                # The poll ID and any pending result remain unchanged.
                time.sleep(5)
                continue
            if lane.waiting is not None:
                if last_wait is not lane.waiting:
                    last_wait, waiting_since = lane.waiting, time.monotonic()
                _require(time.monotonic() - waiting_since < MAX_STALLED_S)
            else:
                last_wait = None
            if busy:
                idle = time.monotonic()
                last_hold = None
            elif eligible:
                _require(not ledger.pending() and worker.api.poll is None)
                # A sibling can still be finishing a validation. Deep-queue
                # finals wait exclusively for lane zero, so do not retire it.
                outstanding = ledger.held()
                if before or outstanding or getattr(worker.api, "busy", False):
                    if outstanding != last_hold:
                        last_hold, held_since = outstanding, time.monotonic()
                    _require(time.monotonic() - held_since < MAX_STALLED_S)
                    idle = time.monotonic()
                    time.sleep(5)
                    continue
                ledger.close()
                return
            if worker._jobs:
                # Wake on completion, not a 5-second penalty on every result.
                next(iter(worker._jobs.values()))[0].join(timeout=5)
            elif not busy or lane.waiting is not None or lane.job is not None:
                time.sleep(5)
    finally:
        # A heartbeat or storage failure cannot abort an admitted evaluation.
        # A lost session is intentionally NOT retired on this path.
        lane.stop = True
        if lane.job is not None:
            for thread, *_ in list(worker._jobs.values()):
                thread.join()
            lane._collect()


def _run(env):
    # With no provider metadata, run only the ordinary synthetic image check.
    # Incomplete or malformed production metadata never takes that path.
    markers = set(e.POINTERS) - {"digest"}
    markers.update(("BMB_NODE_ID", "BMB_ENABLE_POOL", "BMB_ENABLE_LANE", "BMB_SCORER_GENERATION"))
    if not markers.intersection(env):
        confidential.cmd_confidential_node(None)
        return
    config, lane = _from_env(env)
    _require(0 < confidential.IDLE_EXIT_S <= 8 * 3600)
    confidential._no_dump()
    root = Path("/run/tmp/bmb")
    root.mkdir(parents=True, exist_ok=False)
    _require(confidential._is_tmpfs(root))
    os.chmod(root, 0o711)

    from google.cloud import kms as kms_mod, storage
    from . import approval, enable_ledger
    from .cli import _selftest

    creds = confidential._attested_credentials(env)
    bucket = storage.Client(project="-", credentials=creds).bucket(env["BUCKET"].removeprefix("gs://"))
    kms = kms_mod.KeyManagementServiceClient(credentials=creds)
    permit = Permit(bucket, config)
    cfg, hashes, prepare = _open_task(root, permit, kms, lane)
    cfg.state_dir.mkdir(exist_ok=True)
    confidential._traversable(root)
    approval.seed_hashes(hashes)
    hashes.clear()
    approval.approve(cfg)
    _require(_selftest(cfg, e.TASK, verbose=False, failures=[]) == 0)
    _require(cfg.validation_gpu_checked and e.validation_gpu_key(cfg) == cfg.validation_gpu_checked)
    api = Client(cfg.hub["url"], cfg.hub["secret"], config, lane)
    worker = PoolWorker(cfg, api=api, prepare_split=prepare)
    worker.status = confidential.STATUS
    _require(worker.accepting() and worker._validation_gpu_ready())
    sealed = confidential.SealedState(bucket, kms, e.POINTERS["KEY"], e.NODE)
    ledger = enable_ledger.Ledger(sealed, config, lane, config["boots"][lane])
    ledger.bind_contract(cfg.tasks[e.TASK].contract)
    permit.verify()
    if lane == 0:
        # An exact provider opt-in permits a single initialization. Original
        # state is read only; no recreation on partial state or lost session.
        ledger.initialize()
    elif "parent_sha256" in config:
        # On renewal, all three storage objects already exist. Only wait for
        # the exact retired parent, never a corrupt or ambiguous snapshot.
        until = time.monotonic() + 1200
        while not ledger.renewal_ready():
            _require(time.monotonic() < until)
            time.sleep(5)
            permit.verify()
        _require(time.monotonic() < until)
        permit.verify()
    else:
        # Account for independent VM start times. Never create a second ledger.
        until = time.monotonic() + 1200
        while not all(bucket.get_blob(path, retry=None)
                      for path in (enable_ledger.BOOTSTRAP, enable_ledger.STATE, enable_ledger.FENCE)):
            _require(time.monotonic() < until)
            time.sleep(5)
            permit.verify()
    _serve(worker, ledger, permit)


def main():
    try:
        _run(dict(os.environ))
    except Exception:
        # Do not expose local errors, model output or details of the enrollment.
        confidential.say(step="refused", reason="Enable pool not confirmed; reconcile before restart")
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
