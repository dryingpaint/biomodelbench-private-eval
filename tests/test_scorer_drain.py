"""Synthetic callers only. No real provider APIs, network beyond test loopback or scores."""

from bmb_eval.node import HubAPI
import threading
import time
import hashlib

import pytest
from test_hub_store import (
    NODE_SECRET as ONE,
    _bundle,
    _queue,
    _req,
    _second_node,
    _serve_tasks,
    _upload,
)
from test_enable_shared import install_fixture
from test_hub_store import hub as _hub
from bmb_eval import enable_once, enable_shared as e, hub as engine, sealed_launcher as vm
from bmb_eval import scorer_drain as cut

TWO = "bmbn_2"
hub = _hub
GET = "/v1/node/next"
POST = "/v1/node/results/"
KEY = "enable-test"
ROW = {"status": "ok", "metrics": {"mock": 0.25}, "headline": "mock"}


def verified_fixture(ticket, fingerprint):
    return len(ticket) == 32 and len(fingerprint) == 64


def resume(s, ticket, proof=verified_fixture):
    cut.release(s, ticket, verify_retirement_and_readiness=proof)


def start(s):
    return cut.begin(s, tasks=["t"], nodes=["node_1", "node_2"])


def setup_plain(s):
    _serve_tasks(s, "t")
    _second_node(s)
    return s.add_agent("a1", evaluations=30)


def setup_enable(s, monkeypatch):
    install_fixture(s)
    s.set_setting("sealed_network", enable_once.NETWORK)
    contract = '{"version":7}'
    files = '{"score.py":"fixture"}'
    monkeypatch.setattr(e, "V7_PACKAGE_SHA256", hashlib.sha256(files.encode()).hexdigest())
    monkeypatch.setattr(enable_once, "CONTRACT", hashlib.sha256(contract.encode()).hexdigest())
    s.q("UPDATE node_tasks SET contract=?", (contract,))
    s.q("UPDATE enrollments SET files=?, version=7", (files,))
    s.q("UPDATE nodes SET accepting=1,secret_sha256=? WHERE id=?", (engine._h(KEY), e.NODE))
    e.set_mode(s, "activate")


def submit(url, blobs, token, tag, task="t"):
    manifest, parts = _bundle(tag=tag)
    _upload(blobs, parts)
    status, data = _req(url, "/v1/tasks/" + task + "/submissions", token, {"manifest": manifest})
    assert status == 201
    sid = data["submission_id"]
    assert _req(url, "/v1/submissions/" + sid + "/commit", token, {})[0] == 202
    return sid


def test_vep_continuing_client(hub, monkeypatch):
    s, url, blobs, handler = hub
    token = setup_plain(s)
    handler.started -= 86400
    first = submit(url, blobs, token, "old")
    original = engine.sign_all
    entered, go = threading.Event(), threading.Event()
    result = []

    def delayed(*a, **kw):
        entered.set()
        assert go.wait(6)
        return original(*a, **kw)

    monkeypatch.setattr(engine, "sign_all", delayed)
    worker = threading.Thread(target=lambda: result.append(_req(url, GET, ONE)))
    worker.start()
    try:
        assert entered.wait(3)
        waiting = submit(url, blobs, token, "waiting")
        ticket = start(s)
        with pytest.raises(ValueError):
            resume(s, ticket)
        extra = submit(url, blobs, token, "extra")
        # Reconnect with stale inventory must not requeue a claim already being handed out.
        assert _req(url, "/v1/node/hello", ONE, {"accepting": False, "held": []})[0] == 200
        s.q("UPDATE nodes SET last_seen=0 WHERE id='node_1'")
        mid = s.q("SELECT manifest_id FROM submissions WHERE id=?", (waiting,), one=True)[0]
        sib = f"?bundle_id={mid}&split=validation&submitter=a1&tasks=t"
        for path in (GET, GET + "?tasks=t", GET + sib):
            for key in (TWO, ONE):
                assert _req(url, path, key) == (204, None)
    finally:
        go.set()
        worker.join(5)
    assert result[0][1]["submission_id"] == first
    assert _req(url, POST + waiting, ONE, ROW)[0] == 409
    assert _req(url, POST + first, TWO, ROW)[0] == 409
    assert _req(url, POST + first, ONE, ROW)[0] == 200
    assert _req(url, POST + first, ONE, ROW)[0] == 200
    assert _req(url, POST + first, ONE, {"different": True})[0] == 409
    for bad in (1, None, False, "ok"):
        with pytest.raises(ValueError):
            resume(s, ticket, lambda *a: bad)
    resume(s, ticket)
    with pytest.raises(ValueError):
        resume(s, ticket)
    last = submit(url, blobs, token, "latest")
    monkeypatch.setenv("BMB_SCORER_GENERATION", ticket)
    replacement = HubAPI(url, TWO)
    from bmb_eval.node import HubError

    with pytest.raises(HubError):
        replacement.result(waiting, ROW)
    for sid in (waiting, extra, last):
        assert replacement.next()["submission_id"] == sid
        assert _req(url, GET, TWO)[0] == 409
        assert _req(url, "/v1/node/hello", TWO, {"held": []})[0] == 409
        assert _req(url, POST + sid, TWO, {"wrong": True})[0] == 409
        assert s.q(
            "SELECT status,node_id,result FROM submissions WHERE id=?", (sid,), one=True
        ) == ("assigned", "node_2", None)
        replacement.result(sid, ROW)
        replacement.result(sid, ROW)
        with pytest.raises(HubError):
            replacement.result(sid, {"different": True})
        assert _req(url, "/v1/submissions/" + sid, token)[1]["result"] == ROW
    assert s.budget("a1") == (30, 4)
    assert replacement.next() is None


def test_scope_retry_and_reconciliation(hub):
    s, url, *_ = hub
    setup_plain(s)
    with pytest.raises(ValueError):
        cut.begin(s, tasks=["t"], nodes=["node_1"])
    with enable_once.placement(s, "node_1"), pytest.raises(ValueError):
        start(s)
    _queue(s, "old")
    assert _req(url, GET, ONE)[0] == 200
    assert _req(url, "/v1/node/hello", ONE, {"held": []})[0] == 200
    with pytest.raises(ValueError):
        start(s)
    assert not cut.is_held(s, "node_1")


def test_enable_one_shot_sealed_and_peer(hub, monkeypatch):
    s, url, blobs, _ = hub
    setup_enable(s, monkeypatch)
    agent = s.add_agent("existing")
    _serve_tasks(s, "t")
    first = submit(url, blobs, agent, "before", e.TASK)
    second = submit(url, blobs, agent, "queued", e.TASK)
    assert _req(url, GET, KEY)[1]["submission_id"] == first
    ticket = cut.begin(s, tasks=[e.TASK], nodes=[e.NODE])
    peer = submit(url, blobs, agent, "peer")
    assert _req(url, GET, ONE)[1]["submission_id"] == peer
    assert _req(url, POST + peer, ONE, ROW)[0] == 200
    s.q("UPDATE nodes SET last_seen=0 WHERE id=?", (e.NODE,))
    assert vm.reclaim(s) == 0 and vm.due(s) == []
    with pytest.raises(ValueError), enable_once.placement(s, e.NODE):
        pytest.fail("held sealed placement")
    assert _req(url, POST + first, KEY, ROW)[0] == 200
    s.set_setting(enable_once.LEASE, {"oid": "synthetic"})
    with pytest.raises(ValueError):
        resume(s, ticket)
    s.q("DELETE FROM settings WHERE key=?", (enable_once.LEASE,))
    resume(s, ticket)
    assert _req(url, GET, KEY)[0] == 409
    monkeypatch.setenv("BMB_SCORER_GENERATION", ticket)
    assert HubAPI(url, KEY).next()["submission_id"] == second


@pytest.mark.parametrize(
    "drift",
    [
        "revoke",
        "pointer",
        "version",
        "contract",
        "secret",
        "paused",
        "network",
        "numeric_bool",
        "lease",
        "code",
        "cleanup",
        "drained_change",
        "disappeared",
        "hidden_finish",
    ],
)
def test_never_release_on_drift(hub, monkeypatch, drift):
    s, url, blobs, _ = hub
    setup_enable(s, monkeypatch)
    agent = s.add_agent("existing")
    first = submit(url, blobs, agent, "before", e.TASK)
    assert _req(url, GET, KEY)[0] == 200
    second = submit(url, blobs, agent, "queued", e.TASK)
    ticket = cut.begin(s, tasks=[e.TASK], nodes=[e.NODE])
    assert _req(url, POST + first, KEY, ROW)[0] == 200

    def alter(*args):
        actions = {
            "revoke": lambda: s.q("UPDATE enrollments SET used_by='revoked'"),
            "pointer": lambda: s.q("UPDATE nodes SET confidential='{}'"),
            "version": lambda: s.q("UPDATE enrollments SET version=6"),
            "contract": lambda: s.q("UPDATE node_tasks SET contract=NULL"),
            "secret": lambda: s.q("UPDATE nodes SET secret_sha256='changed'"),
            "paused": lambda: e.set_mode(s, "pause"),
            "network": lambda: s.set_setting("sealed_network", "other"),
            "numeric_bool": lambda: s.set_setting(e.SETTING, dict(e.ACTIVE, gpu_preview=1)),
            "lease": lambda: s.set_setting(enable_once.LEASE, {}),
            "code": lambda: s.q("UPDATE enrollments SET code='changed'"),
            "cleanup": lambda: s.set_setting(
                enable_once.LAUNCH, {"cleanup_retry_after": time.time() + 120}
            ),
            "drained_change": lambda: s.q(
                "UPDATE submissions SET group_id='rebound' WHERE id=?", (first,)
            ),
            "disappeared": lambda: s.q("DELETE FROM submissions WHERE id=?", (second,)),
            "hidden_finish": lambda: s.q(
                "UPDATE submissions SET status='done',result='{}' WHERE id=?", (second,)
            ),
        }
        actions[drift]()
        return True

    with pytest.raises(ValueError):
        resume(s, ticket, alter)
    assert cut.is_held(s, e.NODE)


def test_generation_rolls_without_touching_client_or_resetting_work(hub, monkeypatch):
    from types import SimpleNamespace

    s, url, blobs, _ = hub
    t = setup_plain(s)
    monkeypatch.delenv("BMB_SCORER_GENERATION", raising=False)
    cfg = SimpleNamespace(hub={"url": url, "secret": ONE})
    retired = HubAPI.for_worker(cfg)
    sid = submit(url, blobs, t, "ready")
    ticket = start(s)
    with (
        cut._request_lock(s, "node_1", exclusive=False),
        pytest.raises(ValueError, match="in flight"),
    ):
        resume(s, ticket)
    assert cut.is_held(s, "node_1") and cut.generation(s, "node_1") is None
    resume(s, ticket)
    cfg.hub["scorer_generation"] = ticket
    new = HubAPI.for_worker(cfg)
    assert retired.scorer_generation is None
    assert new.next()["submission_id"] == sid
    old = s.q("SELECT last_seen FROM nodes WHERE id='node_1'")
    for method, body in ((GET, None), ("/v1/node/hello", {"held": []}), (POST + sid, ROW)):
        assert _req(url, method, ONE, body)[0] == 409
    assert old == s.q("SELECT last_seen FROM nodes WHERE id='node_1'")
    assert new.next() is None
    new.result(sid, ROW)
    new_ticket = start(s)
    resume(s, new_ticket)
    assert new_ticket != ticket
    from bmb_eval.node import HubError

    with pytest.raises(HubError):
        new.next()
    cfg.hub["scorer_generation"] = new_ticket
    new2 = HubAPI.for_worker(cfg)
    sid2 = submit(url, blobs, t, "latest")
    assert new2.next()["submission_id"] == sid2
    assert _req(url, "/v1/submissions/" + sid, t)[1]["result"] == ROW
    monkeypatch.setenv("BMB_SCORER_GENERATION", ticket)
    with pytest.raises(ValueError):
        HubAPI.for_worker(cfg)
    cfg.hub["scorer_generation"] = None
    with pytest.raises(ValueError):
        HubAPI.for_worker(cfg)


def test_sealed_placement_metadata_without_real_vm(hub, monkeypatch):
    s, url, blobs, _ = hub
    setup_enable(s, monkeypatch)
    token = s.add_agent("existing", evaluations=30)
    ticket = cut.begin(s, tasks=[e.TASK], nodes=[e.NODE])
    submit(url, blobs, token, "during", e.TASK)
    resume(s, ticket)
    monkeypatch.setattr(vm, "_project", lambda: e.PROJECT)
    posts = []

    def synthetic_transport(method, endpoint, body=None):
        if method == "GET":
            return {"error": {"code": 404}}
        assert method == "POST"
        posts.append(body)
        return {"status": "DONE", "operationType": "insert", "targetId": "17"}

    monkeypatch.setattr(vm, "_call", synthetic_transport)
    monkeypatch.setattr(vm, "_token", lambda: pytest.fail("no auth permitted"))
    with enable_once.placement(s, e.NODE):
        vm._launch_due(s, e.NODE, e.POINTERS)
    assert len(posts) == 1
    assert [
        item["value"]
        for item in posts[0]["metadata"]["items"]
        if item["key"] == "tee-env-BMB_SCORER_GENERATION"
    ] == [ticket]
    assert s.budget("existing") == (30, 1)
    assert not cut.is_held(s, e.NODE)
    assert s.q("SELECT COUNT(*) FROM submissions WHERE status='assigned'") == [(0,)]
