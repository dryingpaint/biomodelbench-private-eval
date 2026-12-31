"""Explicit, single-placement Enable validation. Never enters the ordinary retry queue.

The operator stages an upload with a fresh reserved baseline name. Starting is a
separate local admin command. The persistent slot is spent BEFORE calling GCE;
a lost response or process restart is not permission to launch or hand out again.
"""
import contextlib
import hashlib
import json
import time

from . import enable_flex, enable_shared as e, scorer_drain
from .blobs import manifest_id

PREFIX = "enable-once-"
# Frozen ROSIE package. Do not turn this into a general-purpose launch credential.
MANIFEST = "07a62bec72dcdbe6560de6eae61b65193004cb6c422fc5d9c6df5aed6328c489"
CONTRACT = "3f18a38ada852a4ae66e2066d1a23442a699709acb1f796603b42d5576555447"
LEASE = "enable_validation_lease"
LAUNCH = "sealed_launch:" + e.NODE
NETWORK = "bmb-sealed"
MODEL_BUCKET = e.PROJECT + "-bmb-models"


def reserved(agent):
    return agent == PREFIX + MANIFEST


def require(condition):
    if not condition:
        raise ValueError("Enable validation refused: verify scope, idle state and existing reservation.")


def _setting(db, key):
    row = db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    return json.loads(row[0]) if row else None


def _put(db, key, value):
    db.execute("INSERT OR REPLACE INTO settings VALUES (?,?)", (key, json.dumps(value)))


@contextlib.contextmanager
def placement(store, node, *, reconciling=False):
    """Serialize the CLI, scheduler and one-shot start, not unrelated nodes or HTTP requests."""
    with scorer_drain.placement_lock(store, node):
        require(not scorer_drain.placement_blocked(store, node))
        with _placement(store, node, reconciling=reconciling):
            yield


@contextlib.contextmanager
def _placement(store, node, *, reconciling=False):
    if node != e.NODE:
        yield
        return
    import fcntl
    with (store.state / "enable-placement.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_NB | fcntl.LOCK_EX)
        except BlockingIOError:
            raise ValueError("Enable placement already in progress.") from None
        if not reconciling:
            require(store.setting(LEASE) is None)
        yield


def check_upload(db, agent, key, mid, tasks, family, final):
    require(agent == PREFIX + mid and tasks == [e.TASK] and not family and not final)
    require(db.execute("SELECT token_sha256,eval_budget,kind FROM agents WHERE name=?",
                       (agent,)).fetchone() == (key, 1, "baseline"))
    require(not db.execute("SELECT 1 FROM submissions WHERE agent=?", (agent,)).fetchone())


def _eligible(db):
    # A one-off pilot is not an approved replacement for a transitioned fleet.
    if db.execute("SELECT 1 FROM settings WHERE key=?", (scorer_drain.GENERATION + e.NODE,)).fetchone():
        return False
    if (_setting(db, e.SETTING) != e.ACTIVE or _setting(db, e.HISTORY) != e.INTAKE
            or _setting(db, "sealed_isolation:" + e.NODE) != e.ISOLATION):
        return False
    rows = db.execute("SELECT version,files FROM enrollments WHERE task=? AND used_by=? AND extra=0",
                      (e.TASK, e.NODE)).fetchall()
    if not e.reviewed_enrollment(rows) or rows[0][0] != 7:
        return False
    bindings = db.execute("SELECT node_id, task, contract FROM node_tasks WHERE node_id=? OR task=?",
                          (e.NODE, e.TASK)).fetchall()
    if len(bindings) != 1 or bindings[0][:2] != (e.NODE, e.TASK):
        return False
    contract = json.dumps(json.loads(bindings[0][2] or "null"), sort_keys=True, separators=(",", ":"))
    if hashlib.sha256(contract.encode()).hexdigest() != CONTRACT:
        return False
    row = db.execute("SELECT accepting,blocked,confidential FROM nodes WHERE id=?", (e.NODE,)).fetchone()
    return bool(row and row[0] == 1 and not json.loads(row[1] or "{}").get("tasks")
                and json.loads(row[2] or "null") == e.POINTERS)


def _account(db, lease):
    return db.execute(
        "SELECT a.kind,a.eval_budget,a.token_sha256,s.task,s.split,s.kind,s.id,s.manifest_id,s.group_id "
        "FROM agents a LEFT JOIN submissions s ON s.agent=a.name WHERE a.name=?",
        (PREFIX + lease["mid"],)).fetchall() == [
            ("baseline", 1, lease["owner"], e.TASK, "validation", "baseline", lease["sid"], lease["mid"], None)]


def _quiet(db, sid):
    return not db.execute(
        "SELECT 1 FROM submissions s JOIN node_tasks t ON t.task=s.task JOIN nodes n ON n.id=t.node_id "
        "WHERE s.id<>? AND s.status IN ('uploading','uploading_final','queued','assigned') "
        "AND n.confidential IS NOT NULL LIMIT 1", (sid,)).fetchone()


def start(store, blobs, sid, mid, zone):
    from . import sealed_launcher as vm
    from .hub import missing_blobs

    require(mid == MANIFEST and (zone, "FLEX_START") in vm.PLACES)
    agent = PREFIX + mid
    require(store.q("SELECT 1 FROM submissions WHERE id=? AND agent=? AND manifest_id=? "
                    "AND status='uploading' AND task=?", (sid, agent, mid, e.TASK), one=True))
    manifest = store.manifest(mid)
    require(manifest_id(manifest) == mid and not missing_blobs(blobs, agent, manifest["files"]))
    with placement(store, e.NODE):
        require(vm.approved_image(store, e.POINTERS, e.NODE) == e.ACTIVE)
        with store.tx() as db:
            now = time.time()
            require(_eligible(db) and _setting(db, LEASE) is None and _setting(db, "confidential"))
            previous = _setting(db, LAUNCH) or {}
            seen, = db.execute("SELECT last_seen FROM nodes WHERE id=?", (e.NODE,)).fetchone()
            require(seen and 0 < seen <= previous.get("removed", 0) <= now - 60
                    and now - seen > vm.OFFLINE_S and previous.get("digest") == e.DIGEST
                    and previous.get("shared_enable_v6") is True and previous.get("pilot_project") == e.PROJECT
                    and not any(k in previous for k in ("state", "error"))
                    and 0 <= previous.get("cleanup_retry_after", 0) <= previous["removed"])
            require(_setting(db, "sealed_network") == NETWORK and _quiet(db, sid))
            owner = db.execute("SELECT token_sha256 FROM agents WHERE name=?", (agent,)).fetchone()
            require(owner)
            lease = dict(sid=sid, mid=mid, owner=owner[0], started=now,
                         expires=now + enable_flex.RUN_SECONDS, zone=zone,
                         prior_removed=previous["removed"])
            require(_account(db, lease))
            require(db.execute("UPDATE submissions SET status='once_starting' WHERE id=? AND status='uploading' "
                               "AND created BETWEEN ? AND ? AND node_id IS NULL AND result IS NULL",
                               (sid, now - 900, now)).rowcount == 1)
            _put(db, LEASE, lease)

        def authorize():
            # Last reversible point after the network probes. Commit a durable
            # single-use latch; no database lock during cloud calls.
            with store.tx() as db:
                require(_setting(db, LEASE) == lease and "authorized" not in lease
                        and _setting(db, LAUNCH) == previous and _setting(db, "confidential")
                        and _setting(db, "sealed_network") == NETWORK and _eligible(db)
                        and _account(db, lease) and _quiet(db, sid)
                        and db.execute("SELECT last_seen FROM nodes WHERE id=?", (e.NODE,)).fetchone() == (seen,)
                        and db.execute("SELECT status FROM submissions WHERE id=?", (sid,)).fetchone()
                        == ("once_starting",))
                at = time.time()
                require(now <= at < now + 300)
                _put(db, LEASE, dict(lease, authorized=at))
            lease["authorized"] = at
            return True

        try:
            result = enable_flex.start_once(NETWORK, zone, authorize)
        except Exception:
            with store.tx() as db:
                current = _setting(db, LEASE)
                if current == lease and "authorized" not in current:
                    close(db, current)
            raise
        target = result["enable_target"]
        with store.tx() as db:
            require("authorized" in lease and _setting(db, LEASE) == lease and _setting(db, LAUNCH) == previous)
            require(target.get("zone") == zone and vm._target(target))
            confirmed = time.time()
            _put(db, LAUNCH, dict(result, at=confirmed, digest=e.DIGEST,
                                  shared_enable_v6=True, pilot_project=e.PROJECT))
            _put(db, LEASE, dict(lease, target=target,
                                 receipt_until=confirmed + enable_flex.RUN_SECONDS))
            require(db.execute("UPDATE submissions SET status='once_ready' WHERE id=? AND status='once_starting'",
                               (sid,)).rowcount == 1)


def _same(lease, live):
    from . import sealed_launcher as vm
    target = lease.get("target")
    return bool(target and vm._target(target) and target == live.get("enable_target")
                and target["zone"] == lease["zone"] == live.get("zone")
                and live.get("name") == vm.instance_name(e.NODE)
                and live.get("model") == "FLEX_START" and live.get("digest") == e.DIGEST
                and live.get("shared_enable_v6") is True and live.get("pilot_project") == e.PROJECT
                and live.get("at", 0) >= lease["started"] and not live.get("error"))


def hello(store, body):
    """Only the frozen worker's current, restored and idle boot can arm a claim."""
    observed = store.setting(LEASE)
    if not observed or not observed.get("target"):
        # A boot racing the insert confirmation must not mutate the pending
        # reservation. The worker will send another hello after confirmation.
        return
    with store.tx() as db:
        lease = _setting(db, LEASE)
        if not lease or (lease["sid"], lease.get("target")) != (observed["sid"], observed["target"]):
            return
        now = time.time()
        live = _setting(db, LAUNCH) or {}
        tasks, status = body.get("tasks"), body.get("status")

        def restored():
            # confidential.say() rounds to whole seconds; the three boot
            # timestamps are repeated unchanged in subsequent heartbeats.
            steps = ("unsealed", "selftest", "running")
            if not isinstance(status, dict) or set(status) != set(steps):
                return False
            if not all(isinstance(status[k], dict) and status[k].get("step") == k
                       and type(status[k].get("at")) is int for k in steps):
                return False
            unsealed, tested, running = (status[k] for k in steps)
            return (round(lease["authorized"]) <= unsealed["at"] <= tested["at"] <= running["at"] <= round(now)
                    and unsealed.get("tasks") == [e.TASK] and unsealed.get("state_restored") is True
                    and tested.get("task") == e.TASK and "attacks" not in tested
                    and all(type(step.get(k)) is int and step[k] == 0 for step, k in (
                        (tested, "failed"), (running, "requeued"), (running, "lost_on_restart"))))

        lease.pop("hello", None)  # An invalid later hello revokes the earlier one.
        if (_same(lease, live) and type(lease.get("authorized")) in (int, float)
                and lease["started"] <= lease["authorized"] <= live["at"] <= now < lease["expires"]
                and body.get("accepting") is True and body.get("held") == []
                and body.get("blocked", {}) == {} and body.get("why") is None
                and isinstance(tasks, dict) and set(tasks) == {e.TASK} and restored()
                and hashlib.sha256(json.dumps(tasks[e.TASK], sort_keys=True,
                                              separators=(",", ":")).encode()).hexdigest() == CONTRACT
                and _eligible(db)):
            lease["hello"] = {"at": now, "target": lease["target"], "launch": live["at"],
                              "authorized": lease["authorized"],
                              "status": hashlib.sha256(json.dumps(status).encode()).hexdigest()}
        _put(db, LEASE, lease)


def _receipt(body, sid, mid):
    # The frozen node can refuse a job without opening its bundle. Persist a
    # generic terminal error, not diagnostic text supplied by the worker.
    if body.get("run_id") != sid:
        return None
    binding = dict(task=e.TASK, split="validation", bundle_sha256=mid, contract_version=7)
    if any(k in body and (type(body[k]) is not type(v) or body[k] != v) for k, v in binding.items()):
        return None
    if body.get("status") == "error" and isinstance(body.get("error"), dict) and "metrics" not in body:
        return dict(task=e.TASK, split="validation", run_id=sid, status="error",
                    error={"code": "infra_error", "message": "Validation did not return a score."})
    metrics = body.get("metrics")
    if (body.get("status") != "ok" or not binding.keys() <= body.keys()
            or body.get("headline") != "cell_rank_r" or body.get("improved", True) is not True
            or body.get("counted", True) is not True
            or set(body) - binding.keys() - {"run_id", "node", "status", "headline", "metrics",
                                            "improved", "counted"}
            or not isinstance(metrics, dict) or set(metrics) != {"cell_rank_r", "cell_mae"}
            or not all(type(v) in (int, float) and -1e308 <= v <= 1e308 for v in metrics.values())
            or abs(metrics["cell_rank_r"]) > 1 or metrics["cell_mae"] < 0):
        return None
    return {k: v for k, v in body.items() if k != "node"}


def complete(store, sid, node, body):
    if node != e.NODE or not isinstance(body, dict):
        return False
    with store.tx() as db:
        row = db.execute("SELECT status,result,manifest_id FROM submissions WHERE id=? AND node_id=? "
                         "AND split='validation' AND task=? AND kind='baseline' AND agent=?||manifest_id",
                         (sid, node, e.TASK, PREFIX)).fetchone()
        if not row or not (receipt := _receipt(body, sid, row[2])):
            return False
        if row[0] == "done":
            return json.dumps(json.loads(row[1]), sort_keys=True) == json.dumps(receipt, sort_keys=True)
        lease = _setting(db, LEASE)
        live = _setting(db, LAUNCH) or {}
        if not (lease and sid == lease["sid"] and row == ("once_claimed", None, lease["mid"])
                and _account(db, lease) and _same(lease, live) and "removed" not in live
                and live["at"] <= time.time() < lease["receipt_until"]):
            return False
        db.execute("UPDATE submissions SET status='done',result=? WHERE id=?", (json.dumps(receipt), sid))
        return True


def claim(db, lease, only, now):
    """Inside the ordinary poll transaction. No sibling claims or normal jobs on this short VM."""
    live = _setting(db, LAUNCH) or {}
    ready = lease.get("hello")
    # last_seen also advances on /next itself. Only the actual hello is
    # evidence that this worker was ready within the last heartbeat interval.
    if (not isinstance(ready, dict) or type(ready.get("at")) not in (int, float)
            or not 0 <= now - ready["at"] < 60 or not _same(lease, live)
            or any(k in live for k in ("removed", "state", "error", "cleanup_retry_after"))
            or ready.get("target") != lease["target"] or ready.get("launch") != live["at"]
            or type(lease.get("authorized")) not in (int, float) or ready.get("authorized") != lease["authorized"]
            or not lease["started"] <= lease["authorized"] <= live["at"] <= ready["at"] <= now < lease["expires"]
            or now > lease["authorized"] + 3600
            or _setting(db, "sealed_network") != NETWORK
            or (only and only != {"tasks": e.TASK}) or not _eligible(db) or not _account(db, lease)):
        return []
    status, blocked = db.execute("SELECT status,blocked FROM nodes WHERE id=?", (e.NODE,)).fetchone()
    if (not status or hashlib.sha256(status.encode()).hexdigest() != ready.get("status")
            or json.loads(blocked or "{}").get("why") is not None):
        return []
    return db.execute(
        "UPDATE submissions SET status='once_claimed', node_id=?, assigned=? "
        "WHERE id=? AND status='once_ready' AND node_id IS NULL AND result IS NULL "
        "RETURNING id,task,agent,manifest_id,split,kind,group_id", (e.NODE, now, lease["sid"])).fetchall()


def close(db, lease):
    """Do not synthesize a score, restart a lost job, or overwrite a winning result."""
    error = {"task": e.TASK, "run_id": lease["sid"], "status": "error", "split": "validation",
             "error": {"code": "infra_error", "message": "Validation worker stopped. No automatic retry."}}
    db.execute("UPDATE submissions SET status='done',result=? WHERE id=? AND agent=? "
               "AND status IN ('once_starting','once_ready','once_claimed') AND result IS NULL",
               (json.dumps(error), lease["sid"], PREFIX + lease["mid"]))
    db.execute("DELETE FROM settings WHERE key=?", (LEASE,))


def retire(store):
    """Release normal Enable service only after the existing exact-ID cleanup has confirmed removal."""
    if store.setting(LEASE) is None:
        return
    with store.tx() as db:
        lease, live = _setting(db, LEASE), _setting(db, LAUNCH) or {}
        if (lease and _same(lease, live)
                and live["at"] <= live.get("removed", 0) <= time.time()):
            close(db, lease)


def reconcile(store, sid):
    """Explicit recovery after a crashed CLI or an ambiguous insert, never an adoption or retry."""
    from . import sealed_launcher as vm

    def check(db, lease):
        now = time.time()
        live = _setting(db, LAUNCH) or {}
        seen = db.execute("SELECT last_seen FROM nodes WHERE id=?", (e.NODE,)).fetchone()
        require(lease and lease.get("sid") == sid and "target" not in lease
                and _setting(db, LEASE) == lease and _account(db, lease)
                and db.execute("SELECT status,node_id,result FROM submissions WHERE id=?", (sid,)).fetchone()
                == ("once_starting", None, None)
                and live.get("removed") == lease["prior_removed"] < lease["started"] <= now
                and live.get("digest") == e.DIGEST and live.get("pilot_project") == e.PROJECT
                and live.get("shared_enable_v6") is True and "state" not in live
                and seen and 0 < seen[0] < now - vm.OFFLINE_S)
        # A committed authorization may have produced a VM, even if we never
        # received its ID. Wait for capacity, the full lifetime and a margin.
        if "authorized" in lease:
            require(lease["started"] <= lease["authorized"] < lease["started"] + 300
                    and now >= lease["authorized"] + vm.FLEX_WAIT_S + enable_flex.RUN_SECONDS + 1800)

    with placement(store, e.NODE, reconciling=True):
        with store.tx() as db:
            lease = _setting(db, LEASE)
            check(db, lease)
        # Only trusted, explicit absence in *every* allowed zone can release
        # this fence. Never infer the identity of a VM or delete it by name.
        require(vm._project() == e.PROJECT)
        for zone in dict.fromkeys(z for z, _ in vm.PLACES):
            url = f"{vm.API}/projects/{e.PROJECT}/zones/{zone}/instances/{vm.instance_name(e.NODE)}"
            probe = vm._enable_probe(url)
            require(probe and probe.get("error", {}).get("code") == 404)
        with store.tx() as db:
            check(db, lease)
            close(db, lease)
