"""One sealed provider ledger, independent callers. No GPU, Hub or model execution."""
import json
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import pytest

from bmb_eval import enable_shared, node, store
from bmb_eval.contract import Limits

TASK = enable_shared.TASK


@pytest.fixture
def workers(tmp_path, monkeypatch):
    # Separate SQLite connections exercise the writer transaction, not one Python lock.
    limits = Limits(submissions_per_day=30, submissions_total=30, gpus=1)
    split = SimpleNamespace(final_evaluations=20, baseline_final_evaluations=5)
    contract = SimpleNamespace(version=7, limits=limits, split=split, limits_for=lambda *a, **kw: limits)
    cfg = SimpleNamespace(hub={}, state_dir=tmp_path, blob_dir=tmp_path / "blobs",
                          image="fake", raw={"tasks": {TASK: {"package_version": 7}}},
                          tasks={TASK: SimpleNamespace(contract=contract, test_inputs_dir=True)},
                          sealed=True, backend="bwrap", retain_bundles=False, min_free_gb=0)
    if hasattr(enable_shared, "validation_gpu_key"):
        cfg.validation_gpu_checked = enable_shared.validation_gpu_key(cfg)
    stub = SimpleNamespace(sandbox=SimpleNamespace(gpus_available=lambda: [80]))
    monkeypatch.setattr(node, "Runner", lambda *a, **kw: stub)
    monkeypatch.setattr(node, "machine_capacity", lambda *a: (8, 80 << 30, 1))
    owners = [node.Worker(cfg, api=object()) for _ in range(5)]
    for i, worker in enumerate(owners):
        worker._instance = SimpleNamespace(id=f"owner-{i}")
        assert worker.parallel == 1  # the real sandbox still must never be shared
    yield owners
    for worker in owners:
        worker.store.db.close()


def job(sid, submitter="agent", **kw):
    return dict(submission_id=sid, submitter=submitter, task=TASK, **kw,
                manifest={"files": [{"path": "predict.py", "sha256": "0" * 64, "size": 1}]})


def race(workers, jobs, monkeypatch):
    ready = threading.Barrier(len(workers), timeout=10)

    def room(*a, **kw):
        ready.wait()
        return True

    with monkeypatch.context() as m, ThreadPoolExecutor(max_workers=len(workers)) as pool:
        for w in workers:
            # All five have seen an unseen SID and a free allowance before any publishes it.
            m.setattr(w, "_room_on_disk", room)
        calls = [pool.submit(w._take, j) for w, j in zip(workers, jobs, strict=True)]
        return [i for i, f in enumerate(calls) if f.result() is not None]


@pytest.mark.parametrize("daily,total", [(30, 30), (30, None), (100, 30)])
def test_last_validation_slot(workers, monkeypatch, daily, total):
    worker = workers[0]
    limits = worker.cfg.tasks[TASK].contract.limits
    limits.submissions_per_day, limits.submissions_total = daily, total
    for i in range(29):
        worker.store.add(f"old-{i}", TASK, "agent", 0)
    jobs = [job(f"new-{i}") for i in range(5)]
    [winner] = race(workers, jobs, monkeypatch)
    sid = jobs[winner]["submission_id"]
    assert sorted(p.stem for p in worker.queue_dir.glob("*.json")) == [sid]
    assert worker.store.db.execute(
        "SELECT id, owner FROM submissions WHERE status='running'").fetchall() == [
            (sid, f"owner-{winner}")]
    denials = dict(worker.store.released_unposted())
    assert denials.keys() == {j["submission_id"] for j in jobs} - {sid}
    assert all(p["error"]["code"] == "quota_exceeded" for p in denials.values())
    # Refusal receipts remain counted under the existing per-validation policy.
    assert worker.store.count_total("agent", TASK) == 34
    assert worker._take(job("other", "another-agent"))


def test_duplicate_validation_has_one_owner_and_one_manifest(workers, monkeypatch):
    jobs = [job("same", bundle_id=str(i)) for i in range(5)]
    [winner] = race(workers, jobs, monkeypatch)
    worker = workers[winner]
    assert worker.store.count_total("agent", TASK) == 1
    path = worker.queue_dir / "same.json"
    assert json.loads(path.read_text())["bundle_id"] == str(winner)
    assert worker.store.db.execute("SELECT id, status, owner FROM submissions").fetchall() == [
        ("same", "running", f"owner-{winner}")]
    assert sum(bool(w._pending_files) for w in workers) == 1


@pytest.mark.parametrize("status", ["queued", "running", "done", "posted"])
@pytest.mark.parametrize("replay_type", ["same", "invalid", "different-split", "quota", "foreign"])
def test_stale_duplicate_never_alters_prior_job(workers, monkeypatch, status, replay_type):
    owner, stale = workers[:2]
    assert owner._take(job("same", bundle_id="first"))
    if status == "queued":
        assert owner.store.requeue("same")
    if status in ("done", "posted"):
        owner._finish("same", TASK, lambda: {"status": "ok"})
        if status == "posted":
            owner.store.mark_posted("same")
    before = owner.store.db.execute("SELECT * FROM submissions").fetchall()
    monkeypatch.setattr(stale.store, "has", lambda sid: False)  # stale precheck
    replay = job("same", bundle_id="other")
    if replay_type == "invalid":
        replay["manifest"] = {}
    elif replay_type == "different-split":
        replay["split"] = "test"
    elif replay_type == "quota":
        replay["used_elsewhere"] = {"total": 30}
    elif replay_type == "foreign":
        replay["task"] = "not-a-bound-task"
    assert stale._take(replay) is None
    assert owner.store.db.execute("SELECT * FROM submissions").fetchall() == before
    path = owner.queue_dir / "same.json"
    if status in ("done", "posted"):
        assert not path.exists()
        assert owner.store.released_unposted() == (
            [] if status == "posted" else [("same", {"status": "ok"})])
    else:
        assert json.loads(path.read_text())["bundle_id"] == "first"
    if status == "queued":
        assert stale.store.next_queued("new-owner") == ("same", TASK, "agent")
        assert owner.store.next_queued() is None
        assert owner.store.count_total("agent", TASK) == 1


@pytest.mark.parametrize("external", ["today", "total"])
def test_peer_count_survives_final_reservation(workers, monkeypatch, external):
    jobs = [job(f"peer-{i}", used_elsewhere={external: 29}) for i in range(5)]
    [winner] = race(workers, jobs, monkeypatch)
    assert workers[0].store.unfinished() == [jobs[winner]["submission_id"]]


def test_release_delay_and_recovery(workers, monkeypatch):
    worker, other = workers[:2]
    worker.cfg.tasks[TASK].contract.limits.release_after_s = 50
    now = 1798675199.0  # one second before UTC midnight
    real_gmtime = store.time.gmtime
    monkeypatch.setattr(store.time, "time", lambda: now)
    monkeypatch.setattr(store.time, "gmtime", lambda t=None: real_gmtime(now if t is None else t))
    assert worker._take(job("delayed"))
    assert worker.store.db.execute("SELECT day, created, release_at FROM submissions").fetchone() == (
        "2026-12-30", now, now + 50)
    now += 1
    assert other.store.count_today("agent", TASK) == 0
    assert other.store.count_total("agent", TASK) == 1
    assert not other.store.requeue_running({"owner-0"})
    assert other.store.requeue_running() == 1
    assert other.store.next_queued("owner-1") == ("delayed", TASK, "agent")
    other._finish("delayed", TASK, lambda: {"status": "ok"})
    now += 48
    assert worker.store.released_unposted() == []
    now += 1
    assert worker.store.released_unposted() == [("delayed", {"status": "ok"})]
    other.store.mark_posted("delayed")
    assert worker._take(job("delayed")) is None
    assert worker.store.released_unposted() == []


@pytest.mark.parametrize("cause", ["full", "write", "publish", "commit"])
def test_no_charge_or_held_job_on_publication_error(workers, monkeypatch, cause):
    w = workers[0]
    with monkeypatch.context() as m:
        def fail(*a, **kw):
            raise OSError("disk error")

        if cause == "full":
            m.setattr(w, "_room_on_disk", lambda *a, **kw: False)
            assert w._take(job("first")) is None
        elif cause == "commit":
            def authorize(action, keyword, *a):
                if action == sqlite3.SQLITE_TRANSACTION and keyword == "COMMIT":
                    return sqlite3.SQLITE_DENY
                return sqlite3.SQLITE_OK

            w.store.db.set_authorizer(authorize)
            try:
                with pytest.raises(sqlite3.DatabaseError):
                    w._take(job("first"))
            finally:
                w.store.db.set_authorizer(None)
        else:
            m.setattr(Path, "write_text" if cause == "write" else "replace", fail)
            with pytest.raises(OSError, match="disk error"):
                w._take(job("first"))
    assert not w.store.has("first") and not w._pending_files
    assert not w._held_jobs() and not w._held_files()
    assert not list(w.queue_dir.glob("*.part"))
    assert w._take(job("first", bundle_id="recovered"))
    assert json.loads((w.queue_dir / "first.json").read_text())["bundle_id"] == "recovered"
    assert w.store.count_total("agent", TASK) == 1


def test_crash_orphan_is_neither_held_nor_a_job(workers):
    w = workers[0]
    orphan = w.queue_dir / "lost.json"
    orphan.write_text(json.dumps(job("lost")["manifest"]))
    orphan.with_suffix(".part").hardlink_to(orphan)
    assert not w._held_jobs() and not w._held_files()
    assert w._take(job("lost", bundle_id="new"))
    assert w._held_jobs() == ["lost"] and w._held_files() == {"0" * 64}
    assert json.loads(orphan.read_text())["bundle_id"] == "new"
    assert not orphan.with_suffix(".part").exists()


def test_immediate_reassignment_keeps_new_descriptor(workers, monkeypatch):
    original, peer = workers[:2]
    assert original._take(job("returned"))
    release = original.store.release_job

    def reassign(sid, path, **kw):
        assert release(sid, path, **kw)
        assert peer._take(job(sid, bundle_id="replacement"))
        return True

    monkeypatch.setattr(original.store, "release_job", reassign)
    original._hand_back("returned", TASK, node.HubError("fake"))
    assert json.loads((peer.queue_dir / "returned.json").read_text())["bundle_id"] == "replacement"
    assert peer._held_jobs() == ["returned"]


def test_rescan_preserves_finished_and_reassigned_jobs(workers, monkeypatch):
    w, peer = workers[:2]
    assert w._take(job("done"))
    assert w._take(job("missing"))
    assert w._take(job("moved"))
    (w.queue_dir / "missing.json").unlink()
    w._finish("done", TASK, lambda: {"status": "ok"})
    assert w.store.requeue("moved")
    assert peer.store.next_queued("owner-1") == ("moved", TASK, "agent")
    w._hand_back("moved", TASK, node.HubError("old caller"))
    monkeypatch.setattr(w.store, "unfinished", lambda: ["missing", "done", "moved"])
    assert w.drop_lost_jobs() == 1
    assert not w.store.has("missing")
    assert peer.store.unfinished() == ["moved"] and (w.queue_dir / "moved.json").exists()
    assert peer.store.released_unposted() == [("done", {"status": "ok"})]


def test_legacy_preemption_scan_needs_no_controller(tmp_path):
    # Older recovery callers only have the restored store and the state root.
    w = node.Worker.__new__(node.Worker)
    w.cfg = SimpleNamespace(state_dir=tmp_path)
    w.queue_dir = tmp_path / "queue"
    w.store = store.Store(tmp_path)
    try:
        w.store.add("lost", "other", "agent", 0, "test")
        w.store.start("lost")
        assert w.drop_lost_jobs() == 1
        assert not w.store.has("lost")
    finally:
        w.store.db.close()


@pytest.mark.parametrize("mode", ["finish", "refuse", "sandbox"])
@pytest.mark.parametrize("state", ["running", "done", "posted"])
def test_stale_owner_cannot_finish_or_uncharge_successor(workers, monkeypatch, mode, state):
    old, new = workers[:2]
    monkeypatch.setattr(node.alerts, "send", lambda *a, **kw: None)
    assert old._take(job("same"))
    assert new.store.requeue_running() == 1
    assert new.store.next_queued(new._owner()) == ("same", TASK, "agent")
    if state != "running":
        new._finish("same", TASK, lambda: {"status": "ok"})
    if state == "posted":
        new.store.mark_posted("same")
    before = new.store.db.execute("SELECT * FROM submissions").fetchall()
    if mode == "refuse":
        old._refuse("same", TASK, "agent", "validation", "agent",
                    node.EvalError("quota_exceeded"), new=False)
    else:
        def late():
            if mode == "sandbox":
                raise node.SandboxRefused("fake")
            return {"status": "error"}

        old._finish("same", TASK, late)
    assert new.store.db.execute("SELECT * FROM submissions").fetchall() == before
    assert (new.queue_dir / "same.json").exists() == (state == "running")
    assert new.store.count_total("agent", TASK) == 1


def test_null_owner_is_single_controller_only(workers, monkeypatch):
    # Two unregistered processes both have NULL owners, not independent leases.
    w = workers[0]
    w._instance = None
    monkeypatch.setattr(node.alerts, "send", lambda *a, **kw: None)
    assert w._take(job("one"))
    assert w.store.db.execute("SELECT owner FROM submissions").fetchone() == (None,)
    assert w.store.requeue_running() == 1
    assert w.store.next_queued() == ("one", TASK, "agent")
    assert w.store.db.execute("SELECT owner FROM submissions").fetchone() == (None,)

    def refused():
        raise node.SandboxRefused("fake")

    w._finish("one", TASK, refused)
    [(sid, result)] = w.store.released_unposted()
    assert sid == "one" and result["counted"] is False
    assert w.store.count_total("agent", TASK) == 0


@pytest.mark.parametrize("split", ["validation", "test"])
def test_current_owner_refusal_is_immediate_and_preserves_charge_policy(workers, split):
    w = workers[0]
    w.cfg.tasks[TASK].contract.limits.release_after_s = 3600
    assert w._take(job("missing", split=split))
    w._refuse("missing", TASK, "agent", split, "agent", node.EvalError("infra_error"), new=False)
    [(sid, result)] = w.store.released_unposted()
    assert sid == "missing" and result["error"]["code"] == "infra_error"
    assert w.store.count_final(TASK) == 0
    assert w.store.count_total("agent", TASK) == int(split == "validation")
    assert not (w.queue_dir / "missing.json").exists()


@pytest.mark.parametrize("kind,cap,other", [("agent", 20, "baseline"), ("baseline", 5, "agent")])
def test_final_and_validation_budgets_remain_separate(workers, monkeypatch, kind, cap, other):
    worker = workers[0]
    jobs = [job(f"final-{i}", split="test", kind=kind, used_elsewhere={"finals": cap - 1})
            for i in range(5)]
    [winner] = race(workers, jobs, monkeypatch)
    assert worker.store.unfinished() == [jobs[winner]["submission_id"]]
    assert worker.store.count_final(TASK, kind) == 1
    assert worker.store.count_total("agent", TASK) == 0
    results = worker.store.released_unposted()
    assert len(results) == 4
    assert all(p["error"]["code"] == "final_quota_exceeded" for _, p in results)
    assert worker._take(job("other-final", split="test", kind=other))
    assert worker._take(job("ordinary"))
    assert worker.store.count_final(TASK, other) == 1
    assert worker.store.count_total("agent", TASK) == 1


def test_unrelated_admissions_do_not_use_sealed_reservation(workers, monkeypatch):
    w = workers[0]
    monkeypatch.setattr(w.store, "reserve_job", lambda *a, **kw: pytest.fail("unexpected reservation"))
    monkeypatch.setattr(w.store, "settle_job", lambda *a, **kw: pytest.fail("unexpected settlement"))
    w.cfg.tasks["other-task"] = w.cfg.tasks.pop(TASK)
    assert w._take(dict(job("other"), task="other-task"))
    w._finish("other", "other-task", lambda: {"status": "ok"})
    assert w.store.count_total("agent", "other-task") == 1
    w.cfg.tasks[TASK] = w.cfg.tasks.pop("other-task")
    w.cfg.sealed = False
    assert w._take(job("unsealed"))
    w._refuse("unsealed", TASK, "agent", "validation", "agent", node.EvalError("infra_error"), new=False)
    assert w.store.count_total("agent", TASK) == 1
    assert dict(w.store.released_unposted()).keys() == {"other", "unsealed"}
