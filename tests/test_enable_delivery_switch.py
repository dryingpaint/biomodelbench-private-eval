"""One synthetic owner decision, independent receipts, then real loopback settlement.

No VM, GPU, scheduler, production signing material, external HTTP or submitted code.
The worker that answers the challenge must be the one that takes the queued work.
"""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from contextvars import ContextVar
from queue import Queue
import threading
import time
from types import SimpleNamespace

import pytest

from bmb_eval import approval, enable_delivery as delivery, enable_pool, enable_pool_config as pool
from bmb_eval import enable_shared as e, hub, node, scorer_drain as cut
import test_enable_cutover as cutover
from test_enable_device_proof import _claims, _signed, offline, secret  # noqa: F401
from test_enable_intake import Fixture, _drained, _server, flow, h, intake
from test_enable_intake import event, run_once, standby, switch  # noqa: F401
from test_enable_ledger import lanes, seeded
import test_enable_parallel_flow as parallel
import test_enable_supervised_hub as supervisor
from test_enable_pool_release import insert
from test_enable_process_flow import _schema
from test_hub_store import _bundle, _req, _upload
from test_scorer_drain import KEY, submit
from tools import enable_delivery_review as review

pytest.importorskip("nacl.public")


def _workers(stack, root, url, store, config, sealed, token, monkeypatch):
    """The normal local worker/ledger fixtures, without a second release."""
    books = lanes(sealed, config)
    calls, release = Queue(), threading.Event()
    states = [parallel._config(root / f"lane-{i}", url, h.DIGEST, i) for i in range(5)]
    monkeypatch.setattr(approval, "blocks", lambda *a: ([], {}))
    monkeypatch.setattr(node, "Runner", lambda cfg, **kw: parallel._runner(
        states.index(cfg), calls, release))
    steps = []
    for i, (cfg, book) in enumerate(zip(states, books, strict=True)):
        book.bind_contract(cfg.tasks[e.TASK].contract)
        api = enable_pool.Client(url, KEY, config, i)
        api.timeout = 3
        worker = enable_pool.PoolWorker(cfg, api=api)
        stack.callback(worker.store.db.close)
        stack.callback(worker.wait_jobs, timeout=3)
        worker.status = {}
        steps.append(enable_pool.Lane(worker, book, lambda: True))
    stack.callback(release.set)
    return SimpleNamespace(store=store, url=url, token=token, steps=steps, calls=calls,
                           release=release, books=books)


def _track(client, url, wire, monkeypatch):
    """Pass through the ordinary requests; observe only the public handshake metadata."""
    send = client._open

    def record(request, **kwargs):
        assert request.full_url in (url + "/v1/node/hello", url + "/v1/node/next")
        sealed = any(k.lower().startswith(delivery.PREFIX.lower()) for k in request.headers)
        response = send(request, **kwargs)
        if request.get_method() == "POST":
            assert response.status == 200 and not sealed
            wire.append(("hello", None))
        else:
            assert response.status == 204 and response.headers.get_all("X-BMB-Enable-Busy") == ["1"]
            check = response.headers.get(delivery.CHECK)
            phase = delivery.parse(check)[0] if check else "reply" if sealed else "poll"
            wire.append((phase, client.poll))
        return response

    monkeypatch.setattr(client, "_open", record)


@pytest.mark.parametrize("fault", [None, "duplicate-gpu", "revoked", "supervised",
                                    "supervised-drift", "supervised-missing", "supervised-compute",
                                    "supervised-compute-upload"])
def test_one_approval_five_encrypted_receipts_then_same_workers(
    standby, tmp_path, monkeypatch, offline, secret, fault,  # noqa: F811
):
    f, store = standby, standby.store
    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("no_proxy", "*")
    monkeypatch.delenv("BMB_SCORER_GENERATION", raising=False)
    clock = f.watcher.time
    for mod in (intake, delivery, enable_pool):
        monkeypatch.setattr(mod, "time", clock)
    monkeypatch.setattr(hub, "time", SimpleNamespace(
        time=clock.time, strftime=time.strftime, gmtime=time.gmtime))
    # Exercise the new device behavior only. The selected image predates this
    # protocol and cannot advance in production; never use its pin as proof.
    monkeypatch.setattr(review, "_PRE_DELIVERY", ("synthetic",) * 3)
    placed, revoked = threading.Event(), threading.Event()
    supervised = bool(fault and fault.startswith("supervised"))
    svc = supervisor.setup(f) if supervised else None
    ob = svc._observation if supervised else intake.Observation()
    upload = fault == "supervised-compute-upload"
    success = fault in (None, "supervised", "supervised-compute") or upload
    cloud = None
    if fault == "supervised-compute" or upload:
        from test_enable_compute_wave import compute, transport
        monkeypatch.setattr(compute, "time", clock)
        cloud = transport(f, monkeypatch)
    if upload:
        package, parts = _bundle(tag="twin")

        def during(path, raw):
            if path.endswith("/instances") and raw["kind"] == "compute#operation":
                assert store.q("SELECT 1 FROM sqlite_master WHERE name=?", (h._BARRIER,))
                if len(f.calls) == 1:
                    code, data = _req(url, "/v1/tasks/" + e.TASK + "/submissions", token,
                                      {"manifest": package})
                    assert code == 201
                    ids.append(data["submission_id"])
                elif len(f.calls) == 4:
                    assert store.q("SELECT status FROM submissions WHERE id=?", (ids[-1],)) == [
                        ("uploading",)]
                    _upload(blobs, parts)
                    assert _req(url, "/v1/submissions/" + ids[-1] + "/commit", token, {})[0] == 202
            return raw

        cloud._local_client().hook = during
    seed_state, seed = seeded(tmp_path, "earlier")
    freeze = f.change.frozen_plan
    lane = ContextVar("synthetic_worker")
    signed = {}
    wire = [[] for _ in range(5)]
    active = dict(f.initial)
    del active["removed"]
    store.set_setting(intake.enable_once.LAUNCH, active)

    def retire():
        assert cut.is_held(store, e.NODE) and not f.calls
        if len(f.samples) == 1:
            with store.tx() as db:
                assert cut.record_result(db, "already-started", e.NODE, {"original": True})
            return "draining"
        store.set_setting(intake.enable_once.LAUNCH, dict(f.initial, removed=f.now))
        return "retired"

    def manifest(raw, binding, ticket):
        labels = f.reviewer.boots(ticket)
        freeze(raw, binding, ticket)
        f.config.update(boots=labels, seed_generation=seed["seed_generation"],
                        seed_sha256=seed["seed_sha256"])
        return pool.canonical(f.config)

    def arrival(s, name):
        assert s is store and name == "during" and cut.is_held(s, e.NODE)
        if not upload:
            ids.append(submit(url, blobs, token, "twin", e.TASK))

    def ready(scope, fence, identities):
        assert Fixture.ready(f, scope, fence, identities)
        assert not store.q("SELECT 1 FROM enable_lane_hello")
        placed.set()
        return True

    def statement(challenge, binding):
        i = lane.get()
        assert i not in signed and wire[i][-1][0] == "prove"
        claims = _claims(challenge=challenge, binding=binding, instance=str(200 + i),
                         name=f.plan[i]["body"]["name"], zone=f.zones[i], digest=h.DIGEST)
        claims.update(iat=f.now, nbf=f.now, exp=f.now + 3600)
        config = f.config
        if fault == "supervised-drift" and i == 4:
            config = config | {"seed_generation": "99999"}
        claims["submods"]["container"]["env_override"] = {
            "BMB_ENABLE_POOL": pool.canonical(config)
        }
        gpu = 0 if fault == "duplicate-gpu" and i == 4 else i
        claims["submods"]["nvidia_gpu"]["gpus"][0]["ueid"] = f"{gpu + 1:048x}"
        signed[i] = challenge
        if fault == "revoked" and len(signed) == 5:
            revoked.set()  # The other authority and all Hub data still look healthy.
        if fault == "supervised-missing" and i == 4:
            raise ValueError("Synthetic missing response")
        return _signed(secret, claims)

    def switch_once():
        f.reviewer = review.Reviewer(keys={"synthetic": secret.public_key()},
                                     current=lambda: not revoked.is_set())
        try:
            if supervised:
                return supervisor.watch(svc, f, read_wave=f.reviewer, transport=cloud)
            f.verified = intake.IntakeAuthority(f, ob, read_wave=f.reviewer)
            return flow.wait_once(store, mail=f.mail, window=f.window, control=f.control,
                                  change=f.change, authority=f.verified, transport=f,
                                  retirement=f.retirement, inbox=f.inbox, outbox=f.outbox)
        finally:
            f.reviewer.close()

    server = supervisor.serving(svc, monkeypatch) if supervised else _server(store, ob)
    with server as url, ExitStack() as stack:
        monkeypatch.setattr(delivery, "_HUB", url)
        monkeypatch.setattr(delivery.enable_tee, "statement", statement)
        _schema(store, tmp_path, monkeypatch, url, h.DIGEST)
        insert(store, "already-started", "assigned")
        blobs = hub.DiskBlobs(store.state / "blobs", url)
        token = store.add_agent("agent", evaluations=30)
        ids = [submit(url, blobs, token, "twin", e.TASK) for _ in range(4)]
        monkeypatch.setattr(cutover, "insert", arrival)
        f.state, f.change.frozen_plan, f.ready = retire, manifest, ready
        with ThreadPoolExecutor(max_workers=1) as controller, monkeypatch.context() as traffic:
            done = threading.Event()
            result = controller.submit(switch_once)
            result.add_done_callback(lambda _: (done.set(), placed.set()))
            try:
                assert placed.wait(5)
                if result.done():
                    result.result()
                    pytest.fail("released without worker traffic")
                p = _workers(stack, tmp_path, url, store, f.config, seed_state, token, monkeypatch)
                for i, step in enumerate(p.steps):
                    _track(step.api, url, wire[i], traffic)
                # Stagger the five ordinary 5s worker loops by one simulated
                # second each. Do not feed the reviewer, force a HELLO, supply
                # poll labels, pre-fill receipts or poll past the switch point.
                for _ in range(20):
                    if done.is_set() or all(log and log[-1][0] == "reply" for log in wire):
                        break
                    assert store.q("SELECT 1 FROM sqlite_master WHERE name=?", (h._BARRIER,))
                    assert not store.q("SELECT 1 FROM enable_lane_claims") and p.calls.empty()
                    for i, step in enumerate(p.steps):
                        if done.is_set() or wire[i] and wire[i][-1][0] == "reply":
                            continue
                        clock.sleep(1)
                        local = lane.set(i)
                        try:
                            assert step.step() is False and step.api.busy
                        finally:
                            lane.reset(local)
                    _drained(ob)
                    done.wait(0.02)
                assert done.wait(3), [[phase for phase, _ in log] for log in wire]
                if not success:
                    with pytest.raises(ValueError):
                        result.result()
                else:
                    assert result.result().receipt_sha256 == f.kit.sha(f.receipt)
            finally:
                ob.close()  # Also wake a blocked coordinator on a failed assertion.

        assert len(signed) == len(set(signed.values())) == 5
        assert len(ids) == 5 and {sid for sid, in store.q(
            "SELECT id FROM submissions WHERE status='queued'")} == set(ids)
        assert store.q("SELECT status,json_extract(result,'$.original') FROM submissions "
                       "WHERE id='already-started'") == [("done", 1)]
        assert not store.q("SELECT 1 FROM enable_lane_claims") and not parallel._book(p)
        barrier = store.q("SELECT 1 FROM sqlite_master WHERE name=?", (h._BARRIER,))
        if not success:
            assert barrier and h.status(store, f.r) != "completed" and p.calls.empty()
            return
        assert not barrier and h.status(store, f.r) == "completed"
        for i, log in enumerate(wire):
            phases = [phase for phase, _ in log]
            assert [ph for ph in phases if ph != "poll"] == ["hello", "align", "hello", "prove", "reply"]
            assert phases.index("prove") >= phases.index("align") + 4
            assert log[-2][0] == "prove" and log[-1][1] != log[-2][1]
            if not supervised:
                assert log[-2][1] == f.verified._reviewed[0][i].poll
        assert parallel._step_all(p) == [True] * 5
        owners = parallel._finish(p, 5)
        assert set(owners) == set(ids) and set(owners.values()) == set(range(5))
        assert parallel._step_all(p) == [True] * 5
        parallel._receipts(p, owners)
        assert store.budget("agent") == (30, 5)
