"""The Modal backend (sandbox.backend: modal) against an in-process FakeModal: volumes
are folders and the real launcher runs as a local subprocess (NOT isolated). These
cover what the node and the backend decide: which volumes each stage gets, output
caps, timeouts, retries and requeues, cleanup, the data manifest, GPU admission.
Isolation itself is checked by `bmb-eval selftest` on a real Modal node."""
from __future__ import annotations

import json
import shutil
import threading
import time
from pathlib import Path

import pytest
import yaml

import fake_modal
from bmb_eval import approval, cli, modal_backend, modal_sync, node
from bmb_eval.bundle import pack_dir
from bmb_eval.client import Client
from bmb_eval.config import Config
from bmb_eval.node import MAX_INFRA_REQUEUES, Worker
from bmb_eval.redteam import ATTACKS, bundle_bytes
from bmb_eval.runner import Runner
from bmb_eval.sandbox import Mount, SandboxLost
from test_node import EXAMPLE_BUNDLE, _connect, _split_task, hub, provider_files  # noqa: F401

REPO = Path(__file__).resolve().parents[1]


@pytest.fixture
def fm(tmp_path, monkeypatch):
    monkeypatch.setattr(modal_backend, "EXIT_POLLS", 1)
    monkeypatch.setattr(modal_backend, "RETRY_BACKOFF_S", (0,))
    monkeypatch.setattr(modal_sync, "LIST_BACKOFF_S", 0.0)
    return fake_modal.install(monkeypatch, tmp_path / "modal")


def _modal_node(root: Path, **modal) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    (root / "config.yaml").write_text(yaml.safe_dump({
        "node_name": "mnode", "service_name": "bmb-eval-modal",
        "sandbox": {"backend": "modal"},
        "modal": {"environment": "bmb-eval", "app": "bmb-eval-sandbox", "max_gpus": 64, "max_jobs": 4,
                  **modal},
        "tasks": {}}))
    modal_backend.deploy(Config.load(root / "config.yaml"), root=REPO)
    return root / "config.yaml"


@pytest.fixture
def modal_connected(hub, provider_files, tmp_path, fm, monkeypatch):  # noqa: F811
    """A provider connected with the Modal backend, on a split task, through the real hub."""
    store, url = hub
    data, _ = provider_files
    cfg_path = _modal_node(tmp_path / "mnode")
    monkeypatch.setattr(cli, "_selftest", lambda *a, **k: 0)   # the attacks need real isolation
    monkeypatch.setattr(node, "MODAL_VERIFY_PAUSE_S", 0)
    code, _ = store.add_enrollment(_split_task(tmp_path, final_limits="gpus: 8"))
    cfg = _connect(cfg_path.parent, url, code, data)
    return cfg, store, url, Client(url, store.add_agent("agent-modal")), fm


def _attack(name):
    a = next(a for a in ATTACKS if a.name == name)
    return bundle_bytes(a), a.limits


def _stage_records(fm, stage):
    return [r for r in fm.created if fm.stage_of(r) == stage]


def _bundle_volumes(fm):
    d = fm.root / "volumes" / "bmb-eval"
    return sorted(p.name for p in d.iterdir() if "-bun-" in p.name) if d.exists() else []


# ------------------------------------------------------------- full flow

def test_connect_syncs_and_an_agent_gets_scores(modal_connected):
    cfg, store, url, agent, fm = modal_connected
    assert cfg.backend == "modal" and cfg.max_parallel == 4 and not approval.diff(cfg)
    fp = json.loads(approval.lock_path(cfg).read_text())
    assert fp["sandbox"]["modal"]["environment"] == "bmb-eval"
    assert fp["sandbox"]["image_id"] == "im-fake0001"
    uploaded = modal_sync.task_digest(modal_sync.local_manifest(cfg), "split_task")
    assert fp["tasks"]["split_task"]["uploaded"] == uploaded != "missing"
    w = Worker(cfg)
    assert w.accepting()
    w.step()
    sid = agent.submit_async("split_task", EXAMPLE_BUNDLE)["submission_id"]
    w.drain()
    res = agent.status(sid)
    assert res["status"] == "done" and res["result"]["status"] == "ok", res
    assert res["result"]["metrics"]["spearman"] > 0.3
    # Every stage ran without network, with this node's tags; the bundle's volume stays
    # for its next job (until BUNDLE_IDLE_S).
    assert fm.created and all(r["block_network"] for r in fm.created)
    assert all(r["tags"] == {"bmb-eval": "1", "node": cfg.hub["node_id"],
                             "instance": w.runner.sandbox.instance} for r in fm.created)
    assert len(_bundle_volumes(fm)) == 1


def test_predict_runs_without_pytorchs_native_kernels(modal_connected, tmp_path):
    cfg, store, url, agent, fm = modal_connected
    bundle = shutil.copytree(EXAMPLE_BUNDLE, tmp_path / "needs_env")
    code = (bundle / "predict.py").read_text()
    (bundle / "predict.py").write_text(code + '\nimport os\nassert os.environ["TORCH_DISABLE_NATIVE_JIT"] == "1"\n')
    w = Worker(cfg)
    sid = agent.submit_async("split_task", bundle)["submission_id"]
    w.drain()
    assert agent.status(sid)["result"]["status"] == "ok"


def test_predict_never_gets_answers_or_the_other_half(modal_connected):
    cfg, store, url, agent, fm = modal_connected
    w = Worker(cfg)
    sid = agent.submit_async("split_task", EXAMPLE_BUNDLE)["submission_id"]
    w.drain()
    fid = store.request_final(sid)
    w.drain()
    final = json.loads(store.q("SELECT result FROM submissions WHERE id=?", (fid,), one=True)[0])
    assert final["status"] == "ok" and final["split"] == "test"
    predicts = _stage_records(fm, "predict")
    assert len(predicts) == 2
    halves = []
    for r in predicts:
        names = [n for n, _ in r["volumes"].values()]
        assert all(ro for _, ro in r["volumes"].values())             # all read-only
        assert not [n for n in names if n.endswith(("-ans", "-task", "-blobs", "-meta"))]
        halves.append(sorted(n.rsplit("-", 1)[1] for n in names if "-bun-" not in n))
    assert halves == [["val"], ["test"]]
    assert predicts[0]["gpu"] is None and predicts[1]["gpu"] == "H100:8"   # finals: 8 GPUs
    score = _stage_records(fm, "score")
    assert any(n.endswith("-ans") for n, _ in score[0]["volumes"].values())
    # The stager alone mounts the blob volume, and writes only the bundle's volume.
    for r in _stage_records(fm, "stage"):
        assert r["volumes"]["/blobs"][1] is True and "-bun-" in r["volumes"]["/out"][0]


def test_stage_allowlist_refuses_before_anything_starts(modal_connected):
    cfg, store, url, agent, fm = modal_connected
    t = cfg.tasks["split_task"]
    sb = Runner(cfg).sandbox
    bundle = cfg.blob_dir.parent / "bundles" / "x"
    bundle.mkdir(parents=True)
    contract = Mount("BMB_CONTRACT_FILE", t.dir / "contract.yaml", "/contract.json")
    base = [Mount("BMB_BUNDLE", bundle, "/bundle"), contract]
    ok = sb.plan("predict", base + [Mount("BMB_INPUTS_DIR", t.inputs_dir, "/data/inputs")])
    assert ok.kinds == {"bundle", "contract", "inputs_validation"}
    for extra in ([Mount("BMB_INPUTS_DIR", t.inputs_dir, ""), Mount("BMB_ANSWERS", t.answers, "")],
                  [Mount("BMB_INPUTS_DIR", t.inputs_dir, ""), Mount("BMB_X", t.test_inputs_dir, "")],
                  [Mount("BMB_TASK", t.dir, "")],
                  [Mount("BMB_X", Path("/etc"), "")]):
        with pytest.raises(PermissionError):
            sb.plan("predict", base + extra)
    with pytest.raises(PermissionError):
        sb.plan("validate", [Mount("BMB_INPUTS", t.inputs, ""), Mount("BMB_ANSWERS", t.answers, "")])
    n = len(fm.created)
    r = Runner(cfg, send_alerts=False)
    real = r.sandbox.plan
    r.sandbox.plan = lambda entry, mounts: real(entry, mounts + [Mount("BMB_ANSWERS", t.answers, "")])
    p = r.evaluate("split_task", pack_dir(EXAMPLE_BUNDLE))
    assert p["error"]["code"] == "infra_error" and len(fm.created) == n      # nothing ran


# ------------------------------------------------------- the model's outcomes

def test_stdout_cap_stops_the_stage(modal_connected):
    cfg, *_ = modal_connected
    b, lim = _attack("flood_output")
    p = Runner(cfg, send_alerts=False).evaluate("split_task", b, limits_override=lim)
    assert p["error"]["code"] == "predictions_too_large"


def test_timeout_is_the_models(modal_connected):
    cfg, *_, fm = modal_connected
    b, lim = _attack("timeout")
    p = Runner(cfg, send_alerts=False).evaluate("split_task", b, limits_override=lim)
    assert p["error"]["code"] == "predict_timeout"
    assert len(_stage_records(fm, "predict")) == 1                 # not retried


def test_modal_error_is_retried_but_the_models_exit_is_not(modal_connected):
    cfg, *_, fm = modal_connected
    fm.fail_creates = 1                                            # e.g. no capacity, once
    p = Runner(cfg, send_alerts=False).evaluate("split_task", pack_dir(EXAMPLE_BUNDLE))
    assert p["status"] == "ok"
    events = [json.loads(line) for line in (cfg.state_dir / "audit.jsonl").read_text().splitlines()]
    assert any(e["event"] == "modal_infra_failure" for e in events)
    before = len(_stage_records(fm, "predict"))
    b, lim = _attack("leak_in_error")                              # predict() raises: exit 11
    p = Runner(cfg, send_alerts=False).evaluate("split_task", b, limits_override=lim)
    assert p["error"]["code"] == "predict_runtime_error"
    assert len(_stage_records(fm, "predict")) == before + 1


def test_no_capacity_waits_instead_of_failing(modal_connected, monkeypatch):
    """Modal with no GPU free: the stage waits and polls, using none of its retries,
    so the job is neither handed back nor counted."""
    from bmb_eval import modal_backend
    monkeypatch.setattr(modal_backend, "CAPACITY_POLL_S", (0.01,))
    cfg, *_, fm = modal_connected
    fm.no_capacity = 5                                             # more than the 2 retries
    p = Runner(cfg, send_alerts=False).evaluate("split_task", pack_dir(EXAMPLE_BUNDLE))
    assert p["status"] == "ok"
    events = [json.loads(line)["event"] for line in (cfg.state_dir / "audit.jsonl").read_text().splitlines()]
    assert "modal_capacity_wait" in events and "modal_capacity_ready" in events
    assert "modal_infra_failure" not in events


@pytest.mark.parametrize("parallel", [1, 4])
def test_a_job_waiting_for_a_gpu_lets_go_of_its_staged_files(modal_connected, monkeypatch, parallel):
    """Once Modal holds the bundle, the node drops its folder and lets the cache evict its
    files while the job waits: 156 waiting jobs kept theirs and filled the disk (2026-11-03)."""
    cfg, store, url, agent, fm = modal_connected
    w = Worker(cfg)
    w.parallel = parallel                           # with one slot, no disk poll before staging
    w.cfg.cache_gb = 0                               # evict everything a held job doesn't need
    seen = []
    attempt = w.runner.sandbox._attempt

    def first_try(plan, bundle_vol, *a, **k):
        if bundle_vol is not None and not seen:      # predict, after staging, before any GPU
            seen.append((plan.bundle.exists(), sorted(p.name for p in cfg.blob_dir.iterdir())))
        return attempt(plan, bundle_vol, *a, **k)
    monkeypatch.setattr(w.runner.sandbox, "_attempt", first_try)
    sid = agent.submit_async("split_task", EXAMPLE_BUNDLE)["submission_id"]
    w.drain()
    assert agent.status(sid)["result"]["status"] == "ok"
    assert seen == [(False, [])]
    assert not w._assembled and not w._staged_sids


def test_files_of_a_job_not_yet_staged_are_kept(modal_connected):
    """Another held job of the same bundle still needs the files to stage its own run."""
    cfg, *_ = modal_connected
    w = Worker(cfg)
    w.cfg.cache_gb = 0
    files = [{"path": "predict.py", "sha256": "a" * 64, "size": 3}]
    for sid in ("s1", "s2"):
        (w.queue_dir / f"{sid}.json").write_text(json.dumps({"files": files}))
    (cfg.blob_dir / ("a" * 64)).write_text("abc")
    w._pending_files = {"a" * 64: 3, "b" * 64: 5}     # first download complete, second in progress
    incoming = cfg.blob_dir / ".incoming-partial"
    incoming.write_text("part")
    bundle = cfg.blob_dir.parent / "bundles" / "s1"
    bundle.mkdir(parents=True)
    w._assembled[bundle.resolve()] = ["s1"]
    w._bundle_staged(bundle)
    assert not bundle.exists() and (cfg.blob_dir / ("a" * 64)).exists()   # s2 still holds it
    assert w._pending_files == {"b" * 64: 5}
    (w.queue_dir / "s2.json").unlink()                  # s2 cancelled before staging
    w._evict()
    assert not (cfg.blob_dir / ("a" * 64)).exists()
    assert incoming.read_text() == "part" and w._pending_files == {"b" * 64: 5}


def test_rate_limited_staging_waits_instead_of_failing(modal_connected, monkeypatch):
    """Modal asking us to slow down (volume listings while staging a bundle) is waited
    out like missing capacity, not spent as retries."""
    from bmb_eval import modal_backend
    monkeypatch.setattr(modal_backend, "CAPACITY_POLL_S", (0.01,))
    cfg, *_, fm = modal_connected
    fm.rate_limit = 5                                              # more than the 2 retries
    p = Runner(cfg, send_alerts=False).evaluate("split_task", pack_dir(EXAMPLE_BUNDLE))
    assert p["status"] == "ok"
    events = [json.loads(line)["event"] for line in (cfg.state_dir / "audit.jsonl").read_text().splitlines()]
    assert "modal_capacity_wait" in events and "modal_infra_failure" not in events


def test_lost_sandbox_after_retries_raises(modal_connected):
    cfg, *_, fm = modal_connected
    fm.lose_execs = 3                                              # gone, no exit code, every try
    with pytest.raises(SandboxLost):
        Runner(cfg, send_alerts=False).evaluate("split_task", pack_dir(EXAMPLE_BUNDLE))


def test_infra_failures_requeue_the_job_uncounted_then_alert(modal_connected, monkeypatch):
    cfg, store, url, agent, fm = modal_connected
    sent = []
    from bmb_eval import alerts
    monkeypatch.setattr(alerts, "send", lambda cfg, kind, summary, **f: sent.append((kind, summary)))
    cfg.infra_failure_threshold = 2
    w = Worker(cfg)
    w.step()
    sid = agent.submit_async("split_task", EXAMPLE_BUNDLE)["submission_id"]
    fm.fail_creates = 10 ** 6                                      # Modal is down
    for n in range(MAX_INFRA_REQUEUES):
        w._infra_pause_until, w._task_pause = 0, {}                 # (the back-off has passed)
        w.drain(max_s=60)
        # Handed back, uncounted: no quota used, the hub has it queued again.
        assert w.store.count_today("agent-modal", "split_task") == 0 and not w.store.has(sid)
        assert store.q("SELECT status FROM submissions WHERE id=?", (sid,), one=True)[0] == "queued"
        assert agent.status(sid)["status"] == "pending"
        assert w._task_pause["split_task"] > time.time()           # none of its jobs for a while
        assert (w._infra_pause_until > time.time()) == (n == 1)     # at the threshold: no jobs at all
        w.drain(max_s=5)
        assert not w.store.has(sid)
    assert [k for k, _ in sent] == ["infra"]                        # alerted at the threshold
    fm.fail_creates = 0                                             # Modal is back
    w._infra_pause_until, w._task_pause = 0, {}
    w.drain(max_s=60)
    assert agent.status(sid)["result"]["status"] == "ok"
    assert w.store.count_today("agent-modal", "split_task") == 1


def test_requeues_are_bounded_per_job(modal_connected):
    cfg, store, url, agent, fm = modal_connected
    w = Worker(cfg)
    w.step()
    sid = agent.submit_async("split_task", EXAMPLE_BUNDLE)["submission_id"]
    fm.fail_creates = 10 ** 6
    for _ in range(MAX_INFRA_REQUEUES + 1):
        w._infra_pause_until, w._task_pause = 0, {}
        w.drain(max_s=60)
    res = agent.status(sid)
    assert res["status"] == "done" and res["result"]["error"]["code"] == "infra_error"
    assert w.store.count_today("agent-modal", "split_task") == 1    # now it counts


# --------------------------------------------- bundles staged once, shared

def _bundle_copy(tmp_path, name, extra=None):
    import shutil
    d = tmp_path / name
    shutil.copytree(EXAMPLE_BUNDLE, d, ignore=shutil.ignore_patterns("__pycache__"))
    if extra:
        (d / "extra.txt").write_text(extra)
    return d


def test_jobs_of_one_bundle_stage_it_once(modal_connected, tmp_path):
    """A family's datasets share one bundle: staged once, every predict mounts the same
    read-only volume; a different bundle gets a volume of its own."""
    cfg, *_, fm = modal_connected
    r = Runner(cfg, send_alerts=False)                       # one sandbox, as in the node
    for _ in range(3):
        assert r.evaluate("split_task", pack_dir(EXAMPLE_BUNDLE))["status"] == "ok"
    assert len(_stage_records(fm, "stage")) == 1
    mounted = {rec["volumes"]["/bundle"] for rec in _stage_records(fm, "predict")}
    assert len(mounted) == 1 and next(iter(mounted))[1] is True      # one volume, read-only
    assert r.evaluate("split_task", pack_dir(_bundle_copy(tmp_path, "b2", "x")))["status"] == "ok"
    assert len(_stage_records(fm, "stage")) == 2
    vols = [rec["volumes"]["/bundle"][0] for rec in _stage_records(fm, "predict")]
    assert len(set(vols)) == 2 and vols[-1] not in vols[:3]
    assert len(_bundle_volumes(fm)) == 2


def test_jobs_arriving_together_wait_for_one_staging(modal_connected, monkeypatch):
    cfg, *_, fm = modal_connected
    sb = Runner(cfg).sandbox
    real, calls = sb._stage_bundle, []

    def slow(*a):
        calls.append(a[2])
        time.sleep(0.3)                                      # the others arrive meanwhile
        return real(*a)
    monkeypatch.setattr(sb, "_stage_bundle", slow)
    held, errors = [], []

    def job(i):
        try:
            held.append(sb._hold_bundle(EXAMPLE_BUNDLE, f"j{i}"))
        except Exception as e:
            errors.append(e)
    threads = [threading.Thread(target=job, args=(i,)) for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors and len(calls) == 1
    assert {st.volume for _, st in held} == {calls[0]} and held[0][1].users == 8
    for h in held:
        sb._release_bundle(*h)
    assert held[0][1].users == 0 and _bundle_volumes(fm) == [calls[0]]   # idle, not yet deleted


@pytest.mark.parametrize("fail_first", [False, True])
def test_distinct_bundles_share_only_the_blob_upload(modal_connected, tmp_path, monkeypatch, fail_first):
    """Both jobs see the blob missing. The heads upload concurrently, the base only
    once (unless its batch fails), and the stager still makes two isolated volumes."""
    from contextlib import contextmanager
    from types import SimpleNamespace

    cfg, *_, fm = modal_connected
    sb = Runner(cfg).sandbox
    bundles = [tmp_path / "a", tmp_path / "b"]
    for bundle in bundles:
        bundle.mkdir()
        (bundle / "base").write_bytes(b"weights")
        (bundle / "head").write_text(bundle.name)
    real = fake_modal.FakeVolume.batch_upload
    both = threading.Barrier(2, timeout=5)
    batches = []

    @contextmanager
    def upload(vol, force):
        # Delay the actual copy until both jobs are committing their batches. A global
        # lock around I/O, or waiting while holding a private head, would time out.
        writes = []
        yield SimpleNamespace(put_file=lambda src, dst: writes.append((src, dst)))
        names = sorted(Path(src).name for src, _ in writes)
        batches.append(names)
        if len(batches) <= 2:
            both.wait()
            if fail_first and "base" in names:
                raise fake_modal.Error("failed commit")
        with real(vol, force=force) as up:
            for src, dst in writes:
                up.put_file(src, dst)

    monkeypatch.setattr(fake_modal.FakeVolume, "batch_upload", upload)
    held, errors = {}, {}

    def run(bundle):
        try:
            held[bundle] = sb._hold_bundle(bundle, bundle.name)
        except Exception as e:
            errors[bundle] = e

    threads = [threading.Thread(target=run, args=(b,), daemon=True) for b in bundles]
    for t in threads:
        t.start()
    for t in threads:
        t.join(10)
        assert not t.is_alive()
    assert not sb._uploading
    assert sorted(batches[:2]) == [["base", "head"], ["head"]]
    if fail_first:
        assert len(errors) == len(held) == 1 and batches[2:] == [["base"]]
        failed, error = errors.popitem()
        assert isinstance(error, fake_modal.Error) and str(error) == "failed commit"
        run(failed)
        assert batches[3:] == [["head"]]
    assert not errors and len(held) == 2
    assert len(_bundle_volumes(fm)) == len(_stage_records(fm, "stage")) == 2
    assert sum(e["files"] for e in _events(cfg, "modal_blobs_uploaded")) == 3
    for bundle, h in held.items():
        staged = fm.volume_dir("bmb-eval", h[1].volume)
        assert (staged / "base").read_bytes() == b"weights"
        assert (staged / "head").read_text() == bundle.name
        sb._release_bundle(*h)


def test_blob_wait_timeout_does_not_steal_a_live_batch(modal_connected, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    cfg, *_ = modal_connected
    sb = Runner(cfg).sandbox
    files = sb._bundle_files(EXAMPLE_BUNDLE)
    sha = files[0]["sha256"]
    started, release = threading.Event(), threading.Event()
    real = sb._put_blobs

    def slow(todo):
        started.set()
        assert release.wait(5)
        real(todo)

    monkeypatch.setattr(sb, "_put_blobs", slow)
    monkeypatch.setattr(modal_backend, "BLOB_WAIT_S", 0)
    with ThreadPoolExecutor(1) as pool:
        owner = pool.submit(sb._upload_blobs, files)
        try:
            assert started.wait(5)
            pending = sb._uploading[sha]
            with pytest.raises(modal_backend._Infra, match="did not finish"):
                sb._upload_blobs(files, only={sha})
            assert sb._uploading[sha] is pending and not pending.is_set()
        finally:
            release.set()
        owner.result(5)
    assert not sb._uploading and sb.has_blob(sha, files[0]["size"])
    assert len(_events(cfg, "modal_blobs_uploaded")) == 1


def test_stager_repairs_only_the_missing_blob_despite_a_warm_cache(modal_connected, tmp_path):
    cfg, *_, fm = modal_connected
    sb = Runner(cfg).sandbox
    bundle = _bundle_copy(tmp_path, "repair", "new head")
    files = sb._bundle_files(bundle)
    sb._upload_blobs(files)
    blobs = fm.volume_dir("bmb-eval", modal_backend.vol_name(cfg.modal.volume_prefix, "blobs"))
    head = next(f for f in files if f["path"] == "extra.txt")
    (blobs / head["sha256"]).unlink()
    held = sb._hold_bundle(bundle, "repair")
    assert len(_stage_records(fm, "stage")) == 2
    assert [e["files"] for e in _events(cfg, "modal_blobs_uploaded")] == [len(files), 1]
    assert (fm.volume_dir("bmb-eval", held[1].volume) / "extra.txt").read_text() == "new head"
    sb._release_bundle(*held)


def test_delayed_listing_cannot_restore_a_failed_repair(modal_connected, tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    cfg, *_, fm = modal_connected
    sb = Runner(cfg).sandbox
    bundle = _bundle_copy(tmp_path, "repair", "new head")
    files = sb._bundle_files(bundle)
    sb._upload_blobs(files)
    head = next(f for f in files if f["path"] == "extra.txt")
    sha = head["sha256"]
    listed, release = threading.Event(), threading.Event()
    real = fake_modal.FakeVolume.listdir

    def delayed(vol, path):
        snapshot = real(vol, path)
        listed.set()
        assert release.wait(5)
        return snapshot

    monkeypatch.setattr(fake_modal.FakeVolume, "listdir", delayed)
    with ThreadPoolExecutor(1) as pool:
        listing = pool.submit(sb.learn_blobs)  # background inventory at node start
        try:
            assert listed.wait(5)
            blobs = fm.volume_dir("bmb-eval", modal_backend.vol_name(cfg.modal.volume_prefix, "blobs"))
            (blobs / sha).unlink()
            (bundle / "extra.txt").unlink()
            with pytest.raises(modal_backend._Infra, match="no longer on Modal"):
                sb._upload_blobs(files, only={sha})
        finally:
            release.set()
        listing.result(5)
    assert not sb.has_blob(sha, head["size"]) and not sb._uploading and not sb._blob_listings
    (bundle / "extra.txt").write_text("new head")
    sb._upload_blobs(files, only={sha})
    assert sb.has_blob(sha, head["size"]) and (blobs / sha).read_text() == "new head"


def test_idle_bundle_volumes_are_deleted(modal_connected, monkeypatch):
    cfg, *_, fm = modal_connected
    sb = Runner(cfg).sandbox
    a = sb._hold_bundle(EXAMPLE_BUNDLE, "a")
    b = sb._hold_bundle(EXAMPLE_BUNDLE, "b")
    monkeypatch.setattr(modal_backend, "BUNDLE_IDLE_S", 0)
    sb._release_bundle(*a)
    assert _bundle_volumes(fm) == [a[1].volume]              # b still holds it
    sb._release_bundle(*b)
    assert _bundle_volumes(fm) == [] and not sb._staged      # idle: deleted
    c = sb._hold_bundle(EXAMPLE_BUNDLE, "c")                 # staged afresh, under a new name
    assert c[1].volume != a[1].volume and _bundle_volumes(fm) == [c[1].volume]
    # At node start, every bundle volume no running worker made is an orphan.
    fm.Volume.from_name(modal_backend.vol_name(cfg.modal.volume_prefix, "bun", "val"),       # task "bun"'s
                        environment_name="bmb-eval", create_if_missing=True).hydrate()
    others = sorted(p.name for p in (fm.root / "volumes" / "bmb-eval").iterdir() if p.name != c[1].volume)
    assert modal_backend.vol_name(cfg.modal.volume_prefix, "bun", "val") in others
    assert modal_backend.cleanup_jobs(cfg, live={sb.instance}) == 0
    assert modal_backend.cleanup_jobs(cfg) == 1
    assert sorted(p.name for p in (fm.root / "volumes" / "bmb-eval").iterdir()) == others


def test_idle_volume_is_deleted_by_the_timer(modal_connected, monkeypatch):
    cfg, *_, fm = modal_connected
    monkeypatch.setattr(modal_backend, "BUNDLE_IDLE_S", 0.5)
    sb = Runner(cfg).sandbox
    sb._release_bundle(*sb._hold_bundle(EXAMPLE_BUNDLE, "a"))
    assert len(_bundle_volumes(fm)) == 1 and sb._sweep_timer is not None
    deadline = time.time() + 10
    while _bundle_volumes(fm) and time.time() < deadline:
        time.sleep(0.1)
    assert _bundle_volumes(fm) == [] and not sb._staged


def test_a_lost_staging_exec_times_out_and_is_staged_afresh(modal_connected, monkeypatch):
    """Modal's client can lose a staging exec and wait for its exit status forever: the
    staging gives up after STAGE_TIMEOUT_S, its volume is deleted, and the job's retry
    stages the bundle afresh instead of holding the job (2026-11-04: 16 h)."""
    cfg, *_, fm = modal_connected
    t0 = time.time()
    runner = Runner(cfg, send_alerts=False)
    stage = runner.sandbox._stage_bundle
    fm.hang_stages = 1

    def stage_with_deadline(*args):
        # Only the lost exec needs a short deadline. The retry starts a real Python process.
        with monkeypatch.context() as patch:
            if fm.hang_stages:
                patch.setattr(modal_backend, "STAGE_TIMEOUT_S", 0.5)
            return stage(*args)

    monkeypatch.setattr(runner.sandbox, "_stage_bundle", stage_with_deadline)
    try:
        assert runner.evaluate("split_task", pack_dir(EXAMPLE_BUNDLE))["status"] == "ok"
        assert time.time() - t0 < 60
    finally:
        fm.unhang.set()
    staged = [r["volumes"]["/out"][0] for r in _stage_records(fm, "stage")]
    mounted = {r["volumes"]["/bundle"][0] for r in _stage_records(fm, "predict")}
    assert len(staged) == 2 and staged[0] not in mounted and staged[1] in mounted
    assert staged[0] not in _bundle_volumes(fm)


def test_a_failed_staging_is_never_mounted(modal_connected, monkeypatch):
    """Files that never became visible: the jobs waiting on that staging fail (and are
    retried), the half-staged volume is deleted, and the bundle is staged afresh."""
    cfg, *_, fm = modal_connected
    sb = Runner(cfg).sandbox
    real, entered, release = sb._wait_visible, threading.Event(), threading.Event()

    def never_visible(vol, manifest):
        entered.set()
        release.wait(5)
        raise RuntimeError(f"staged files not visible on {vol} after 120s")
    monkeypatch.setattr(sb, "_wait_visible", never_visible)
    out = {}

    def job(i):
        try:
            out[i] = sb._hold_bundle(EXAMPLE_BUNDLE, f"j{i}")
        except Exception as e:
            out[i] = e
    first = threading.Thread(target=job, args=(0,))
    first.start()
    assert entered.wait(10)
    waiter = threading.Thread(target=job, args=(1,))
    waiter.start()
    time.sleep(0.2)
    release.set()
    first.join()
    waiter.join()
    assert isinstance(out[0], RuntimeError)
    assert isinstance(out[1], modal_backend._Infra) and "not visible" in str(out[1])
    assert _bundle_volumes(fm) == [] and not sb._staged
    failed = [r["volumes"]["/out"][0] for r in _stage_records(fm, "stage")]
    monkeypatch.setattr(sb, "_wait_visible", real)
    held = sb._hold_bundle(EXAMPLE_BUNDLE, "j2")
    assert held[1].volume not in failed and held[1].users == 1
    # End to end: the job's retry stages afresh, and no predict ever mounted the failed volume.
    sb._release_bundle(*held)
    r = Runner(cfg, send_alerts=False)
    tries = []

    def once(vol, manifest):
        tries.append(vol)
        if len(tries) == 1:
            raise RuntimeError("staged files not visible")
        return real(vol, manifest)
    monkeypatch.setattr(r.sandbox, "_wait_visible", once)
    assert r.evaluate("split_task", pack_dir(EXAMPLE_BUNDLE))["status"] == "ok"
    assert len(tries) == 2 and tries[0] != tries[1]
    mounted = {rec["volumes"]["/bundle"][0] for rec in _stage_records(fm, "predict")}
    assert tries[0] not in mounted and tries[1] in mounted
    assert tries[0] not in _bundle_volumes(fm)


# ------------------------------------------------------------- operations

def test_kill_all_by_tag(modal_connected):
    cfg, *_, fm = modal_connected
    sb = Runner(cfg).sandbox
    mine = [fm.Sandbox.create("sleep", "9", tags=sb.tags()) for _ in range(2)]
    other = fm.Sandbox.create("sleep", "9", tags={"bmb-eval": "1", "node": "someone-else"})
    peers = fm.Sandbox.create("sleep", "9", tags={**sb.tags(), "instance": "abc123"})
    assert sb.kill_all(live={"abc123"}) == 2
    assert all(s.poll() is not None for s in mine) and other.poll() is None and peers.poll() is None
    assert sb.kill_all() == 1


def store_view(store):
    return store.operator_status()["nodes"][0]


def test_manifest_drift_stops_accepting(modal_connected):
    cfg, store, *_, fm = modal_connected
    w = Worker(cfg)
    assert w.accepting()
    meta = fm.volume_dir("bmb-eval", modal_backend.vol_name(cfg.modal.volume_prefix, "meta")) / "MANIFEST.json"
    m = json.loads(meta.read_text())
    m["tasks"]["split_task"]["data"]["answers"] = "0" * 64
    meta.write_text(json.dumps(m))
    w._accepting, w._modal_next_check = (0.0, False), 0.0
    assert not w.accepting()
    assert modal_sync.drift(cfg)
    assert store_view(store)["blocked"] == {}
    w.step()                                                # tells the hub which task, and why
    assert "isn't the approved data" in store_view(store)["blocked"]["split_task"]
    # Restored by a sync of the approved data.
    modal_sync.sync(cfg, say=lambda *a: None)
    w._accepting, w._modal_next_check = (0.0, False), 0.0
    assert w.accepting()


def _after_volume_check(w):
    """The volume check runs in the background: start it (an accepting() whose manifest
    check passes), let it finish, and drop the cached answer."""
    w.accepting()
    if w._verify_thread is not None:
        w._verify_thread.join(30)
    w._accepting, w._modal_next_check = (0.0, False), 0.0


def test_volume_changed_behind_the_manifest_is_found(modal_connected):
    cfg, *_, fm = modal_connected
    assert modal_sync.verify(cfg) == {}
    ans = fm.volume_dir("bmb-eval", modal_backend.vol_name(cfg.modal.volume_prefix, "split_task", "ans"))
    (ans / "extra.csv").write_text("x")
    assert "1 unexpected" in modal_sync.verify(cfg, max_age_s=0)["split_task"]
    w = Worker(cfg)
    _after_volume_check(w)
    assert not w.accepting()


def test_no_final_hardware_missing_on_modal(modal_connected):
    cfg, store, url, agent, fm = modal_connected
    assert len(Runner(cfg).sandbox.gpus_available()) == 8
    w = Worker(cfg)
    sid = agent.submit_async("split_task", EXAMPLE_BUNDLE)["submission_id"]
    w.drain()
    fid = store.request_final(sid)
    w.drain()
    r = json.loads(store.q("SELECT result FROM submissions WHERE id=?", (fid,), one=True)[0])
    assert r["status"] == "ok"
    assert cli.gpu_problems(cfg.tasks["split_task"].contract.limits_for("test"), cfg) == []


def test_gpu_jobs_share_the_modal_budget(tmp_path, fm):
    cfg = Config.load(_modal_node(tmp_path / "n", max_gpus=64))
    cfg.hub = {"url": "http://unused", "secret": "x", "node_id": "n"}
    w = Worker(cfg)
    assert w.capacity[2] == 64
    for i in range(8):                                   # eight 8-GPU finals: 64 GPUs
        assert w._fits((4.0, 64 << 30, 8))
        w._jobs[f"j{i}"] = (threading.Thread(), 4.0, 64 << 30, 8)
    assert not w._fits((4.0, 1 << 30, 1))                # the 65th GPU waits
    assert w._fits((4.0, 1 << 30, 0))                    # CPU-only work still runs


def test_container_gpu_jobs_still_never_share(tmp_path):
    (tmp_path / "config.yaml").write_text(json.dumps({
        "node_name": "c", "sandbox": {"backend": "local", "i_understand_local_backend_is_not_isolated": True},
        "max_parallel": 4, "hub": {"url": "http://unused", "secret": "x"}, "tasks": {}}))
    w = Worker(Config.load(tmp_path / "config.yaml"))
    w.capacity = (64.0, 1 << 40, 8)
    w._jobs["a"] = (threading.Thread(), 1.0, 1, 1)
    assert not w._fits((1.0, 1, 1))


def test_shared_file_is_stored_once_and_linked_into_inputs(tmp_path, fm, monkeypatch):
    """A large file both halves see (the genome) goes into its own volume, mounted only
    into predict, and appears in the model's inputs folder at its usual path."""
    from bmb_eval.modal_entry import mirror_inputs
    monkeypatch.setattr(modal_sync, "SHARED_MIN_BYTES", 10)
    cfg = Config.load(_modal_node(tmp_path / "n"))
    priv = tmp_path / "n" / "private_data" / "g"
    for half in ("inputs_validation", "inputs_test"):
        (priv / half / "ref").mkdir(parents=True)
        (priv / half / "ref" / "genome.fa").write_text(">chr1\n" + "ACGT" * 100)
        (priv / half / "ref" / "small.txt").write_text("hi")
        (priv / half / "samples.parquet").write_text(half)
    (priv / "answers.parquet").write_text("a")
    task = tmp_path / "n" / "tasks" / "g"
    import shutil
    shutil.copytree(_split_task(tmp_path, name="g"), task)
    raw = yaml.safe_load(cfg.path.read_text())
    raw["tasks"] = {"g": {"dir": "tasks/g", "inputs": str(priv / "inputs_validation" / "samples.parquet"),
                          "answers": str(priv / "answers.parquet"),
                          "inputs_dir": str(priv / "inputs_validation"),
                          "test_inputs_dir": str(priv / "inputs_test")}}
    cfg.path.write_text(yaml.safe_dump(raw))
    cfg = Config.load(cfg.path)
    manifest = modal_sync.sync(cfg, say=lambda *a: None)
    shared = [v for v in manifest["volumes"] if "-sh-" in v]
    assert len(shared) == 1
    for half in ("val", "test"):
        files = manifest["volumes"][modal_backend.vol_name(cfg.modal.volume_prefix, "g", half)]
        assert "ref/genome.fa" not in files and "ref/small.txt" in files
    sb = Runner(cfg).sandbox
    bundle = cfg.blob_dir.parent / "bundles" / "x"
    bundle.mkdir(parents=True)
    p = sb.plan("predict", [Mount("BMB_BUNDLE", bundle, ""), Mount("BMB_INPUTS_DIR", cfg.tasks["g"].test_inputs_dir, "")])
    assert p.mirror and p.env["BMB_INPUTS_DIR"] == "/data/inputs"
    assert sorted(p.volumes) == ["/data/inputs/.shared/" + shared[0].rsplit("-", 1)[1], "/data/inputs/.vol"]
    v = sb.plan("validate", [Mount("BMB_INPUTS", cfg.tasks["g"].inputs, "")])
    assert list(v.volumes) == ["/data/inputs/.vol"]                # validate gets no shared volume
    # What the launcher builds in the sandbox from those mounts:
    root = tmp_path / "sbx"
    vol = fm.volume_dir("bmb-eval", modal_backend.vol_name(cfg.modal.volume_prefix, "g", "test"))
    (root / "data" / "inputs" / ".shared").mkdir(parents=True)
    (root / "data" / "inputs" / ".vol").symlink_to(vol)
    (root / "data" / "inputs" / ".shared" / shared[0].rsplit("-", 1)[1]).symlink_to(fm.volume_dir("bmb-eval", shared[0]))
    mirror_inputs({"src": str(root / "data/inputs/.vol"), "dst": str(root / "data/inputs"),
                   "shared": str(root / "data/inputs/.shared")})
    inp = root / "data" / "inputs"
    assert (inp / "ref" / "genome.fa").read_text().startswith(">chr1")
    assert (inp / "ref" / "small.txt").read_text() == "hi"
    assert (inp / "samples.parquet").read_text() == "inputs_test"
    assert not (inp / ".bmb_links.json").exists()


def test_image_build_context_holds_no_private_files(tmp_path, fm):
    root = tmp_path / "install"
    for f in ("sandbox/modal/Dockerfile", "src/bmb_eval/node.py", "private_data/t/answers.parquet",
              "config.yaml", "state/node.db", "src/bmb_eval/__pycache__/node.cpython-312.pyc"):
        (root / f).parent.mkdir(parents=True, exist_ok=True)
        (root / f).write_text("x")
    ignore = modal_backend._context_filter(root)
    kept = sorted(str(p.relative_to(root)) for p in root.rglob("*") if p.is_file() and not ignore(p))
    assert kept == ["sandbox/modal/Dockerfile", "src/bmb_eval/node.py"]


def test_stale_modal_image_stops_the_node(modal_connected, monkeypatch):
    cfg, *_ = modal_connected
    assert modal_backend.stale_message(cfg) is None
    monkeypatch.setattr(modal_backend, "image_stamp", lambda root: "different")
    assert "modal-deploy" in modal_backend.stale_message(cfg)
    w = Worker(cfg)
    monkeypatch.setattr("bmb_eval.alerts.send", lambda *a, **k: None)
    assert not w.accepting()


def test_second_node_has_its_own_service_unit(modal_connected, tmp_path, monkeypatch):
    import subprocess
    cfg, *_ = modal_connected
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("MODAL_PROFILE", "biomodelbench")
    monkeypatch.setattr(cli.platform, "system", lambda: "Linux")
    monkeypatch.setattr(cli.shutil, "which", lambda name: f"/usr/bin/{name}")
    calls = []
    monkeypatch.setattr(cli.subprocess, "run",
                        lambda cmd, **kw: calls.append(cmd) or subprocess.CompletedProcess(cmd, 0, "", ""))
    assert cli._install_service(cfg) == (True, "")
    unit = (tmp_path / "home" / ".config/systemd/user/bmb-eval-modal.service").read_text()
    assert f"--config {cfg.path} run" in unit and 'Environment="MODAL_PROFILE=biomodelbench"' in unit
    assert ["systemctl", "--user", "enable", "--now", "bmb-eval-modal"] in calls
    assert not (tmp_path / "home" / ".config/systemd/user/bmb-eval.service").exists()


# ------------------------------------------- Modal's rate limits aren't drift

def _events(cfg, name):
    return [e for e in (json.loads(x) for x in (cfg.state_dir / "audit.jsonl").read_text().splitlines())
            if e["event"] == name]


def _due(w):
    """Let the cached accepting answer and the check schedule expire."""
    w._accepting, w._modal_next_check = (0.0, False), 0.0


def test_rate_limits_keep_the_last_good_check_and_back_off(modal_connected):
    cfg, *_, fm = modal_connected
    w = Worker(cfg)
    assert w.accepting()                                   # a full, successful check
    w._verify_thread.join(30)                              # its calls in the background aren't counted below
    fm.rate_limit = 10 ** 6                                # Modal says ResourceExhausted to everything
    w._modal_verified = 0.0                                # the hourly volume check is due too
    _due(w)
    assert w.accepting()                                   # couldn't check: the last answer stands
    assert not _events(cfg, "tasks_blocked") and len(_events(cfg, "modal_check_failed")) == 1
    assert w._modal_next_check - time.time() >= 60 * 0.75  # backs off rather than retrying at once
    calls = fm.api_calls
    for _ in range(5):                                     # the node loop asks again and again
        w._accepting = (0.0, False)
        assert w.accepting()
    assert fm.api_calls == calls                           # without asking Modal before the back-off ends
    _due(w)
    w.accepting()
    first, second = w._modal_check_failures, w._modal_next_check - time.time()
    assert first == 2 and second >= 120 * 0.75             # longer each time
    fm.rate_limit = 0                                      # Modal answers again
    _due(w)
    assert w.accepting() and w._modal_check_failures == 0
    assert _events(cfg, "modal_check_recovered") and not _events(cfg, "tasks_blocked")
    assert w._modal_next_check - time.time() > 200         # then the regular interval
    calls = fm.api_calls
    w._accepting = (0.0, False)
    assert w.accepting() and fm.api_calls == calls


def test_volume_check_runs_in_the_background_and_its_failures_stop_nothing(modal_connected, monkeypatch):
    """Listing every volume took minutes, and rate-limited it kept the node from taking work
    for hours (2026-11-02): the node now accepts on the manifest while the volumes are
    listed in another thread, and a volume check Modal can't answer stops nothing."""
    cfg, *_, fm = modal_connected
    gate = threading.Event()
    real = modal_sync.verify
    monkeypatch.setattr(modal_sync, "verify", lambda *a, **k: (gate.wait(10), real(*a, **k))[1])
    w = Worker(cfg)
    t = time.time()
    assert w.accepting() and time.time() - t < 5          # the slow volume check isn't waited for
    assert w._verify_thread.is_alive()
    gate.set()
    w._verify_thread.join(30)
    monkeypatch.setattr(modal_sync, "verify", lambda *a, **k: (_ for _ in ()).throw(
        modal_sync.ModalCheckError("rate limited")))
    w._modal_verified = 0.0
    _due(w)
    assert w.accepting()
    w._verify_thread.join(30)
    _due(w)
    assert w.accepting() and _events(cfg, "modal_verify_failed") and not _events(cfg, "tasks_blocked")


def test_a_stopping_node_abandons_its_volume_check(modal_connected, monkeypatch):
    """An idle node took 164 s to stop because the check of its 610 volumes ran on: offline
    all that time, on every restart that isn't a reload (2026-12-27)."""
    cfg, *_ = modal_connected
    monkeypatch.setattr(modal_sync, "LIST_CONCURRENCY", 1)
    monkeypatch.setattr(modal_sync, "LIST_BACKOFF_S", 30.0)
    (modal_backend.modal_dir(cfg) / "verified.json").unlink(missing_ok=True)
    listing = threading.Event()
    calls = []

    def limited(self, path, recursive=False):
        calls.append(path)
        listing.set()
        raise fake_modal.ResourceExhaustedError("rate limited")
    monkeypatch.setattr(fake_modal.FakeVolume, "listdir", limited)
    w = Worker(cfg)
    assert w.accepting() and listing.wait(10)              # now backing off for 15 s or more
    w._on_signal(None, None)
    w._verify_thread.join(5)
    assert not w._verify_thread.is_alive() and len(calls) == 1
    assert not w._verify_drift                             # not knowing is not drift


def test_no_check_yet_means_no_work_but_no_drift(modal_connected):
    cfg, *_, fm = modal_connected
    fm.rate_limit = 10 ** 6
    w = Worker(cfg)
    assert not w.accepting()                               # never checked: don't run anything
    assert not _events(cfg, "tasks_blocked")
    fm.rate_limit = 0
    _due(w)
    assert w.accepting()


def test_rate_limited_listings_are_retried_and_paced(modal_connected, monkeypatch):
    cfg, *_, fm = modal_connected
    seen, peak, lock = [0], [0], threading.Lock()
    real = fake_modal.FakeVolume.listdir

    def counting(self, path, recursive=False):
        with lock:
            seen[0] += 1
            peak[0] = max(peak[0], seen[0])
        try:
            time.sleep(0.02)
            return real(self, path, recursive)
        finally:
            with lock:
                seen[0] -= 1
    monkeypatch.setattr(fake_modal.FakeVolume, "listdir", counting)
    fm.rate_limit = 5                                      # a burst of rate limits, then answers
    assert modal_sync.verify(cfg, max_age_s=0) == {}
    assert fm.rate_limit == 0 and peak[0] <= modal_sync.LIST_CONCURRENCY


def test_the_nodes_volume_check_leaves_listings_to_the_evaluations(modal_connected, monkeypatch):
    cfg, *_ = modal_connected
    monkeypatch.setattr(modal_sync, "LIST_CONCURRENCY", 1)
    monkeypatch.setattr(node, "MODAL_VERIFY_PAUSE_S", 0.3)
    (modal_backend.modal_dir(cfg) / "verified.json").unlink(missing_ok=True)
    at, real = [], fake_modal.FakeVolume.listdir
    monkeypatch.setattr(fake_modal.FakeVolume, "listdir",
                        lambda self, *a, **k: (at.append(time.time()), real(self, *a, **k))[1])
    w = Worker(cfg)
    assert w.accepting()                                   # not held up by the paced check
    w._verify_thread.join(30)
    assert len(at) > 1 and all(b - a >= 0.3 for a, b in zip(at, at[1:]))


def test_a_cut_short_verification_resumes_and_real_drift_still_counts(modal_connected, monkeypatch):
    cfg, *_, fm = modal_connected
    monkeypatch.setattr(modal_sync, "LIST_TRIES", 1)
    monkeypatch.setattr(modal_sync, "LIST_CONCURRENCY", 1)
    vols = json.loads((modal_backend.modal_dir(cfg) / "MANIFEST.json").read_text())["volumes"]
    fm.rate_limit = 2                                      # the first two listings fail
    with pytest.raises(modal_sync.ModalCheckError):
        modal_sync.verify(cfg, max_age_s=0)
    calls = fm.api_calls
    assert modal_sync.verify(cfg) == {}                    # only the two that failed are listed again
    assert fm.api_calls - calls == 2 < len(vols)
    # A listing that answers and differs is drift, even when others couldn't be listed
    # (here the first volume, -ans, is rate-limited; -val has changed).
    val = fm.volume_dir("bmb-eval", modal_backend.vol_name(cfg.modal.volume_prefix, "split_task", "val"))
    (val / "extra.csv").write_text("x")
    fm.rate_limit = 1
    problems = modal_sync.verify(cfg, max_age_s=0)
    assert problems == {"split_task": "split_task-val: "
                        "1 unexpected, 0 missing, 0 changed file(s)"}
    w = Worker(cfg)
    fm.rate_limit = 0
    _after_volume_check(w)
    assert not w.accepting() and _events(cfg, "tasks_blocked")


def test_modal_sync_verify_reports_couldnt_check_not_drift(modal_connected, capsys):
    cfg, *_, fm = modal_connected
    fm.rate_limit = 10 ** 6
    with pytest.raises(SystemExit) as e:
        cli.main(["--config", str(cfg.path), "modal-sync", "--verify"])
    assert e.value.code == 2 and "Couldn't check" in capsys.readouterr().out


def test_sandbox_pythonpath_drops_entries_the_sandbox_user_cannot_list(tmp_path):
    """Modal's runtime appends root-only /pkg and /root to PYTHONPATH; pip, which lists
    every sys.path entry, failed every bundle with wheels/ until they were dropped."""
    import os
    from bmb_eval.modal_entry import _sandbox_pythonpath
    shared, private = tmp_path / "shared", tmp_path / "private"
    shared.mkdir(mode=0o755)
    private.mkdir(mode=0o700)
    shared.chmod(0o755)
    private.chmod(0o700)
    value = os.pathsep.join([str(shared), str(private), str(tmp_path / "missing"), ""])
    assert _sandbox_pythonpath(value) == str(shared)


# ---------------------------------------- what Modal accepts for each stage

@pytest.fixture
def modal_big_final(hub, provider_files, tmp_path, fm, monkeypatch):  # noqa: F811
    """A connected Modal node on a task whose finals ask for what genomic finals do."""
    store, url = hub
    data, _ = provider_files
    cfg_path = _modal_node(tmp_path / "mnode")
    monkeypatch.setattr(cli, "_selftest", lambda *a, **k: 0)
    code, _ = store.add_enrollment(_split_task(tmp_path, final_limits="gpus: 8, memory: 1024g, cpus: 64"))
    cfg = _connect(cfg_path.parent, url, code, data)
    return cfg, store, url, Client(url, store.add_agent("agent-big")), fm


def _final(store, w, agent):
    sid = agent.submit_async("split_task", EXAMPLE_BUNDLE)["submission_id"]
    w.drain()
    fid = store.request_final(sid)
    w.drain()
    return fid, json.loads(store.q("SELECT result FROM submissions WHERE id=?", (fid,), one=True)[0])


def test_final_sized_limits_are_clamped_only_where_modal_needs_it(modal_big_final):
    cfg, store, url, agent, fm = modal_big_final
    w = Worker(cfg)
    fid, r = _final(store, w, agent)
    assert r["status"] == "ok" and r["split"] == "test", r
    last = {fm.stage_of(x): x for x in fm.created}           # the final's stages are the last ones
    assert last["predict"]["gpu"] == "H100:8"
    assert last["predict"]["memory"] == (1024 * 1024 + 2048,) * 2 and last["predict"]["cpu"] == (64.0, 64.0)
    for stage in ("validate", "score"):                       # CPU-only: within Modal's limits
        assert last[stage]["gpu"] is None and last[stage]["memory"] == (344064, 344064)


def test_predict_modal_cant_give_is_refused_before_starting_and_at_connect(modal_big_final):
    cfg, *_ , fm = modal_big_final
    from bmb_eval.contract import Limits
    from bmb_eval.sandbox import SandboxRefused
    sb = Runner(cfg).sandbox
    with pytest.raises(SandboxRefused):
        sb.request("predict", Limits(memory="400g", cpus=8), 0)          # CPU-only predict, too much memory
    with pytest.raises(SandboxRefused):
        sb.request("predict", Limits(memory="64g", cpus=96), 8)          # more CPUs than any container
    assert sb.request("predict", Limits(memory="1024g", cpus=64), 8)[1] == 1024 * 1024 + 2048
    assert any("Modal can't run" in p for p in cli.gpu_problems(Limits(memory="400g", cpus=8), cfg))
    assert cli.gpu_problems(cfg.tasks["split_task"].contract.limits_for("test"), cfg) == []


def test_a_request_modal_refuses_fails_fast_uncounted_with_an_alert(modal_big_final, monkeypatch):
    cfg, store, url, agent, fm = modal_big_final
    sent = []
    from bmb_eval import alerts
    monkeypatch.setattr(alerts, "send", lambda cfg, kind, summary, **f: sent.append((kind, summary)))
    w = Worker(cfg)
    sid = agent.submit_async("split_task", EXAMPLE_BUNDLE)["submission_id"]
    w.drain()
    fm.cpu_max_memory_mib = 1024                              # Modal tightens its limits
    before = len(fm.created)
    fid = store.request_final(sid)
    w.drain()
    r = json.loads(store.q("SELECT result FROM submissions WHERE id=?", (fid,), one=True)[0])
    assert r["error"]["code"] == "infra_error"
    validates = [x for x in fm.created[before:] if fm.stage_of(x) == "validate"]
    assert validates == []                                    # refused at create: one try, no retries
    events = [e["event"] for e in (json.loads(x) for x in (cfg.state_dir / "audit.jsonl").read_text().splitlines())]
    assert "modal_request_refused" in events and "job_refused_by_sandbox" in events
    assert "modal_infra_failure" not in events and "job_requeued_infra" not in events
    assert w.store.count_final("split_task") == 0             # the final isn't used up
    assert r["counted"] is False                              # nor on the task's other nodes
    assert any("refused" in s for k, s in sent if k == "infra")


# ------------------------------------- one task's trouble stays that task's

@pytest.fixture
def two_tasks(modal_connected, provider_files, tmp_path):  # noqa: F811
    """The connected Modal node, serving a second task too."""
    cfg, store, url, agent, fm = modal_connected
    code, _ = store.add_enrollment(_split_task(tmp_path / "b", name="other"))
    cfg = _connect(cfg.path.parent, url, code, provider_files[0])
    assert set(cfg.tasks) == {"split_task", "other"}
    return cfg, store, agent, fm


def _change_answers(cfg, task):
    import pandas as pd
    p = cfg.tasks[task].answers
    pd.read_parquet(p).iloc[::-1].to_parquet(p)      # not fewer rows: every input needs its answer


def _submit(agent, task, bundle=EXAMPLE_BUNDLE):
    return agent.submit_async(task, bundle)["submission_id"]


def test_one_tasks_changed_data_stops_only_that_task(two_tasks, capsys):
    """2026-12-26: one task's answers were corrected and approved without uploading them, and
    the node refused all 152 tasks for 33 minutes."""
    cfg, store, agent, fm = two_tasks
    w = Worker(cfg)
    w.step()
    _change_answers(cfg, "other")
    _due(w)
    held, fine = _submit(agent, "other"), _submit(agent, "split_task")   # the blocked one is first
    w.drain(max_s=60)
    assert agent.status(fine)["result"]["status"] == "ok"
    assert agent.status(held)["status"] == "pending" and not w.store.has(held)
    node = store_view(store)
    assert node["accepting"] and list(node["blocked"]) == ["other"] and node["why"] is None
    assert {t["contract"]["id"]: t["node"] for t in agent.tasks()["tasks"]} == {"split_task": "online",
                                                                                 "other": "paused"}
    w._live_written = 0.0
    w.step()
    capsys.readouterr()
    cli.main(["--config", str(cfg.path), "status"])
    assert "yes, except 1 task(s):" in (out := capsys.readouterr().out) and "other: its settings or data" in out
    # Approving uploads it first, and only it.
    (cfg.state_dir / "live.json").unlink()                     # (don't wait for a running node)
    listed = fm.api_calls
    cli.main(["--config", str(cfg.path), "approve"])
    assert "uploading the changed data of other" in capsys.readouterr().out
    assert fm.api_calls - listed <= 4                          # not every volume of both tasks
    assert modal_sync.drift(cfg) == {} and not approval.diff(cfg)
    _due(w)
    w.drain(max_s=60)
    assert agent.status(held)["result"]["status"] == "ok" and store_view(store)["blocked"] == {}


def test_a_changed_sandbox_setting_still_stops_every_task(two_tasks):
    cfg, store, agent, fm = two_tasks
    lock = approval.lock_path(cfg)
    fp = json.loads(lock.read_text())
    fp["node_code"] = "0" * 64
    lock.write_text(json.dumps(fp))
    w = Worker(cfg)
    w.step()
    assert not w.accepting() and not store_view(store)["accepting"]
    assert "not approved" in store_view(store)["why"]


def test_status_says_unknown_when_the_node_is_silent(modal_connected, capsys):
    cfg, *_ = modal_connected
    cli.main(["--config", str(cfg.path), "status"])
    assert "accepting   UNKNOWN" in capsys.readouterr().out
    w = Worker(cfg)
    w.step()
    cli.main(["--config", str(cfg.path), "status"])
    assert "accepting   yes" in capsys.readouterr().out


def test_a_shared_volume_is_part_of_every_task_that_mounts_it():
    m = {"tasks": {"a": {"data": 1, "volumes": ["a-in", "sh"]}, "b": {"data": 1, "volumes": ["b-in"]}},
         "volumes": {"a-in": {}, "b-in": {}, "sh": {"blob": [1, "x"]}}}
    before = {t: modal_sync.task_digest(m, t) for t in "ab"}
    m["volumes"]["sh"]["blob"] = [1, "y"]
    assert modal_sync.task_digest(m, "a") != before["a"] and modal_sync.task_digest(m, "b") == before["b"]


def test_a_lost_sandbox_pauses_its_task_and_a_wave_counts_once(two_tasks):
    cfg, store, agent, fm = two_tasks
    w = Worker(cfg)
    w.step()
    w._started = {"s1": 1.0, "s2": 1.0, "s3": 1.0, "s4": 1.0}       # running together
    for sid in list(w._started):
        assert w._requeue_lost(sid, "other", SandboxLost("gone"))
    assert w.store.count("consecutive_sandbox_lost") == 1 and w._infra_pause_until == 0
    assert w._open_tasks() == ["split_task"]
    sid = _submit(agent, "split_task")
    w.drain(max_s=60)
    assert agent.status(sid)["result"]["status"] == "ok"


# --------------------------------- model files Modal has aren't downloaded again

def _bytes_fetched(cfg):
    return [e["bytes"] for e in _events(cfg, "job_downloaded")]


def test_a_bundle_on_modal_is_not_downloaded_again(two_tasks):
    cfg, store, agent, fm = two_tasks
    w = Worker(cfg)
    w.cfg.cache_gb = 0                                         # nothing stays on this machine
    for task in ("split_task", "other", "split_task"):
        sid = _submit(agent, task)
        w.drain(max_s=60)
        assert agent.status(sid)["result"]["status"] == "ok"
    assert len(_bytes_fetched(cfg)) == 1 and len(_stage_records(fm, "stage")) == 1
    # Nor by a node that has restarted, which stages it afresh from Modal's copy.
    w = Worker(cfg)
    w.runner.sandbox.learn_blobs()
    sid = _submit(agent, "other")
    w.drain(max_s=60)
    assert agent.status(sid)["result"]["status"] == "ok"
    assert len(_bytes_fetched(cfg)) == 1 and len(_stage_records(fm, "stage")) == 2


def test_model_files_gone_from_modal_are_downloaded_after_a_hand_back(modal_connected):
    cfg, store, url, agent, fm = modal_connected
    w = Worker(cfg)
    w.cfg.cache_gb = 0
    first = _submit(agent, "split_task")
    w.drain(max_s=60)
    w = Worker(cfg)
    w.cfg.cache_gb = 0
    w.runner.sandbox.learn_blobs()
    blobs = fm.volume_dir("bmb-eval", modal_backend.vol_name(cfg.modal.volume_prefix, "blobs"))
    for f in blobs.iterdir():
        f.unlink()
    sid = _submit(agent, "split_task")
    w.drain(max_s=60)
    assert agent.status(sid)["status"] == "pending"             # handed back, uncounted
    w._task_pause = {}
    w.drain(max_s=60)
    assert agent.status(first)["result"]["status"] == agent.status(sid)["result"]["status"] == "ok"
    assert len(_bytes_fetched(cfg)) == 2


def test_executable_files_stay_executable_from_modals_copy(modal_connected, tmp_path):
    cfg, *_ = modal_connected
    from bmb_eval.blobs import BlobCache
    sb = Runner(cfg).sandbox
    sb.use_manifest(tmp_path, [{"path": "./bin/tool", "sha256": "a" * 64, "size": 1, "executable": True},
                               {"path": "a.py", "sha256": "b" * 64, "size": 2}], BlobCache(tmp_path / "c"))
    assert [(f["path"], f.get("executable")) for f in sb._bundle_files(tmp_path)] == [("a.py", None), ("bin/tool", True)]
    sb.drop_manifest(tmp_path)
    assert not sb._manifests


def test_a_command_reads_no_data_file_whose_hash_is_saved(two_tasks, monkeypatch):
    """`approve` re-read every data file (147 GB and counting, 2026-12-26) to find what changed."""
    cfg, *_ = two_tasks
    _change_answers(cfg, "other")
    monkeypatch.setattr(approval, "_hash_cache", {})           # a new process
    read, opened = [], Path.open
    monkeypatch.setattr(Path, "open", lambda self, *a, **k: (read.append(self.name), opened(self, *a, **k))[1])
    assert modal_sync.unsynced(cfg) == ["other"]
    modal_sync.sync(cfg, say=lambda *a: None)
    assert [n for n in read if n.endswith(".parquet")] == ["answers.parquet"]     # the changed one
