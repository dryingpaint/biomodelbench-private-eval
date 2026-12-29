"""One-shot validation via the real loopback Hub, synthetic package and mock Flex insert."""
import hashlib
import json
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import ANY, Mock

import pytest
from test_enable_once_lease import boot_status
from test_enable_shared import install_fixture
from test_hub_store import NODE_SECRET, _bundle, _req, _serve_tasks, hub

from bmb_eval import enable_flex, enable_once as once, enable_shared as e, sealed_launcher as vm
from bmb_eval.blobs import manifest_id
from bmb_eval.hub import _h


SECRET = "bmbn_enable_fixture"
CONTRACT = {"id": e.TASK, "version": 7, "headline": "cell_rank_r"}
ZONE = vm.PLACES[0][0]
NEXT = "/v1/node/next"
HELLO = "/v1/node/hello"
TOKENS = "/v1/operator/agent-tokens"
SUBMIT = f"/v1/tasks/{e.TASK}/submissions"


def _digest(value):
    canonical = json.dumps(value, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


@pytest.fixture
def case(hub, monkeypatch):
    store, url, blobs, _ = hub
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    install_fixture(store)
    files = {"contract.yaml": "fixture", "score.py": "fixture"}
    monkeypatch.setattr(e, "V7_PACKAGE_SHA256", _digest(files))
    monkeypatch.setattr(once, "CONTRACT", _digest(CONTRACT))
    store.q("UPDATE enrollments SET version=7,files=? WHERE task=?", (json.dumps(files), e.TASK))
    store.q("UPDATE node_tasks SET contract=? WHERE task=?", (json.dumps(CONTRACT), e.TASK))
    removed = time.time() - 600
    store.q("UPDATE nodes SET accepting=1,secret_sha256=?,last_seen=?,status='{}',blocked='{}' "
            "WHERE id=?", (_h(SECRET), removed - 900, e.NODE))
    store.set_setting("sealed_launch:" + e.NODE, {
        "at": removed - 3600, "removed": removed, "zone": ZONE, "place": 0,
        "shared_enable_v6": True, "pilot_project": e.PROJECT, "digest": e.DIGEST,
        "enable_target": {"zone": ZONE, "id": "122"},
    })
    e.set_mode(store, "activate")
    launch = Mock(return_value={"zone": ZONE, "model": "FLEX_START", "place": 0,
                                "name": vm.instance_name(e.NODE),
                                "enable_target": {"zone": ZONE, "id": "123"}})
    monkeypatch.setattr(enable_flex, "start_once", launch)
    store.set_setting("sealed_network", once.NETWORK)
    launch.side_effect = lambda network, zone, authorize: authorize() and launch.return_value
    for key in ("_project", "_token", "_call", "launch"):
        monkeypatch.setattr(vm, key, lambda *a, **kw: pytest.fail("unexpected cloud access"))

    manifest, contents = _bundle()
    mid = manifest_id(manifest)
    monkeypatch.setattr(once, "MANIFEST", mid)
    name = once.PREFIX + mid
    operator = store.set_operator()
    account = {"name": name, "evaluations": 1, "kind": "baseline"}
    code, issued = _req(url, TOKENS, operator, account)
    assert code == 200 and issued["name"] == name and issued["kind"] == "baseline"
    return SimpleNamespace(store=store, url=url, blobs=blobs, operator=operator,
                           manifest=manifest, contents=contents, mid=mid, name=name,
                           token=issued["token"], launch=launch)


def _upload(case, token):
    code, plan = _req(case.url, SUBMIT, token, {"manifest": case.manifest})
    assert code == 201 and plan["tasks"] == [e.TASK]
    assert {u["sha256"] for u in plan["uploads"]} == set(case.contents)
    for upload in plan["uploads"]:
        assert upload["auth"] and upload["url"].startswith(case.url + "/v1/blobs/")
        request = urllib.request.Request(upload["url"], data=case.contents[upload["sha256"]],
                                         method=upload["method"],
                                         headers={"Authorization": f"Bearer {token}"})
        with urllib.request.urlopen(request, timeout=10) as response:
            assert response.status == 200
    return plan["submission_id"]


def _result(case, sid):
    return {"task": e.TASK, "run_id": sid, "split": "validation", "contract_version": 7,
            "bundle_sha256": case.mid, "status": "ok", "headline": "cell_rank_r",
            "metrics": {"cell_rank_r": 0.3, "cell_mae": 1.0}}


@pytest.fixture
def started(case):
    sid = case.sid = _upload(case, case.token)
    case.result = _result(case, sid)
    assert case.store.q("SELECT status,manifest_id FROM submissions") == [("uploading", case.mid)]
    assert case.store.budget(case.name) == (1, 0)
    assert _req(case.url, f"/v1/submissions/{sid}/commit", case.token, {})[0] == 409
    assert case.store.q("SELECT status FROM submissions") == [("uploading",)]
    case.launch.assert_not_called()
    once.start(case.store, case.blobs, sid, case.mid, ZONE)
    case.launch.assert_called_once_with(once.NETWORK, ZONE, ANY)
    assert case.store.budget(case.name) == (1, 1)
    assert case.store.q("SELECT status FROM submissions") == [("once_ready",)]
    assert vm.due(case.store, now=time.time() + 86400) == []
    return case


def _hello(case, contract=CONTRACT, **kw):
    return _req(case.url, HELLO, SECRET,
                {"tasks": {e.TASK: contract}, "accepting": True, "held": [], "status": boot_status(), **kw})


def _poll(case, query=""):
    return _req(case.url, NEXT + query, SECRET)


def test_unsafe_heartbeat_revokes_previous_grant_and_cannot_rearm_from_poll(started):
    c = started
    stamp = round(time.time())
    invalid = [
        {"accepting": 1}, {"held": ["other"]}, {"held": [c.sid]}, {"held": None},
        {"why": "paused"}, {"tasks": {e.TASK: CONTRACT, "other": CONTRACT}},
        {"status": {}}, {"status": None}, {"status": boot_status(stamp - 600)},
        {"status": boot_status(stamp + 600)}, {"status": {**boot_status(), "refused": {}}},
    ]
    for step, delta in [
        ("unsealed", {"state_restored": False}), ("unsealed", {"state_restored": 1}),
        ("unsealed", {"tasks": ["other"]}), ("selftest", {"task": "other"}),
        ("selftest", {"failed": 1}), ("selftest", {"failed": False}),
        ("selftest", {"attacks": ["unexpected"]}), ("running", {"step": "other"}),
        ("running", {"at": stamp - 60}), ("running", {"at": True}),
        ("running", {"requeued": 1}), ("running", {"lost_on_restart": 1}),
    ]:
        status = boot_status()
        status[step].update(delta)
        invalid.append({"status": status})
    for overrides in invalid:
        assert _hello(c)[0] == 200
        assert c.store.setting(once.LEASE).get("hello")
        assert _hello(c, **overrides)[0] == 200
        assert _poll(c) == (204, None), overrides
    assert _hello(c)[0] == 200
    assert _poll(c, "?tasks=" + e.TASK + ",other") == (204, None)
    assert _poll(c)[1]["submission_id"] == c.sid


def test_token_bound_to_one_manifest_route_and_validation_only(case):
    _serve_tasks(case.store, "other")
    case.store.set_family("family", [e.TASK])
    fresh = {"name": once.PREFIX + "0" * 64, "evaluations": 1, "kind": "baseline"}
    assert _req(case.url, TOKENS, case.token, fresh)[0] == 401
    for invalid in ({"name": case.name, "rotate": True}, {"name": case.name[:-1]},
                    {"kind": "agent"}, {"evaluations": 2}):
        assert _req(case.url, TOKENS, case.operator, {**fresh, **invalid})[0] == 409
    assert case.store.q("SELECT name FROM agents") == [(case.name,)]
    assert case.store.agent(case.token) == case.name
    body = {"manifest": case.manifest}
    for route, submission in [
        ("/v1/tasks/family/submissions", body),
        ("/v1/tasks/other/submissions", body),
        (SUBMIT, {**body, "final_candidate": True}),
        (SUBMIT, {"manifest": _bundle(tag="different")[0]}),
    ]:
        assert _req(case.url, route, case.token, submission)[0] == 409
    assert case.store.q("SELECT id FROM submissions") == []
    assert case.store.budget(case.name) == (1, 0)
    case.launch.assert_not_called()


def test_upload_cannot_be_completed_by_a_node(case):
    sid = _upload(case, case.token)
    assert _req(case.url, SUBMIT, case.token, {"manifest": case.manifest})[0] == 409
    result = _result(case, sid)
    assert _req(case.url, f"/v1/node/results/{sid}", SECRET, result)[0] == 404
    assert case.store.q("SELECT status,result FROM submissions") == [("uploading", None)]
    assert _poll(case) == (204, None)
    case.launch.assert_not_called()


@pytest.mark.parametrize("reason", ["no hello", "empty hello", "wrong contract", "paused",
                                    "blocked", "not accepting", "expired"])
def test_only_a_current_matching_hello_can_claim(started, reason):
    c = started
    if reason == "empty hello":
        assert _hello(c, tasks={})[0] == 200
    elif reason == "wrong contract":
        assert _hello(c)[0] == 200  # a subsequent mismatch must invalidate an earlier hello
        assert _hello(c, {**CONTRACT, "headline": "other"})[0] == 200
    elif reason != "no hello":
        blocked = {e.TASK: "fixture"} if reason == "blocked" else {}
        assert _hello(c, accepting=reason != "not accepting", blocked=blocked)[0] == 200
    if reason == "paused":
        e.set_mode(c.store, "pause")
    if reason == "expired":
        lease = c.store.setting(once.LEASE)
        assert lease["expires"] == lease["started"] + 10800
        past = time.time() - 60
        c.store.set_setting(once.LEASE, {**lease, "started": past - 10800, "expires": past})
    for query in ("", "?tasks=" + e.TASK):
        assert _poll(c, query) == (204, None)
    assert c.store.q("SELECT node_id,result FROM submissions") == [(None, None)]
    assert c.store.budget(c.name) == (1, 1)


def test_exact_claim_once_even_with_simultaneous_polls_and_lost_held(started):
    c = started
    post = f"/v1/node/results/{c.sid}"
    path = f"/v1/submissions/{c.sid}"
    final = f"/v1/operator/submissions/{c.sid}/final"
    assert _req(c.url, NEXT, c.token)[0] == 401
    assert _req(c.url, HELLO, c.token, {"tasks": {e.TASK: CONTRACT}})[0] == 401
    assert _req(c.url, final, c.operator, {})[0] == 404
    assert _req(c.url, SUBMIT, c.token, {"manifest": c.manifest})[0] == 429
    assert _req(c.url, post, SECRET, c.result)[0] == 404
    assert _req(c.url, NEXT, NODE_SECRET) == (204, None)
    assert _hello(c)[0] == 200
    assert _poll(c, "?tasks=unrelated") == (204, None)
    sibling = f"?tasks={e.TASK}&bundle_id={c.mid}&split=validation&submitter={c.name}"
    assert _poll(c, sibling) == (204, None)

    ready = threading.Barrier(4, timeout=10)

    def claim(i):
        ready.wait()
        return _poll(c, "?tasks=" + e.TASK if i % 2 else "")

    with ThreadPoolExecutor(max_workers=4) as pool:
        replies = list(pool.map(claim, range(4)))
    assert sorted(code for code, _ in replies) == [200, 204, 204, 204]
    job, = [job for code, job in replies if code == 200]
    assert (job["submission_id"], job["submitter"], job["task"], job["split"], job["kind"]) == (
        c.sid, c.name, e.TASK, "validation", "baseline")
    assert job["bundle_id"] == c.mid and job["manifest"] == c.manifest
    assert job["group_id"] is None and job["siblings"] == 0
    assert set(job["downloads"]) == set(c.contents)
    for sha, link in job["downloads"].items():
        assert link["auth"] and link["url"] == c.url + "/v1/blobs/" + sha
        request = urllib.request.Request(link["url"], headers={"Authorization": f"Bearer {SECRET}"})
        with urllib.request.urlopen(request, timeout=10) as response:
            assert response.read() == c.contents[sha]

    # Neither ordinary sealed-worker recovery path may spend a second attempt.
    assert _hello(c, held=[])[0] == 200
    assert vm.reclaim(c.store, now=time.time() + 86400) == 0
    assert vm.due(c.store, now=time.time() + 86400) == []
    assert _poll(c) == (204, None)
    assert _req(c.url, post, c.token, c.result)[0] == 401
    assert _req(c.url, post, NODE_SECRET, c.result)[0] == 404
    assert _req(c.url, path, c.token)[1]["status"] == "pending"
    assert _req(c.url, post, SECRET, c.result)[0] == 200
    assert _req(c.url, path, c.token) == (200, {
        "submission_id": c.sid, "task": e.TASK, "status": "done", "result": c.result})
    assert _req(c.url, final, c.token, {})[0] == 401
    assert _req(c.url, final, c.operator, {"again": True})[0] == 404
    assert c.store.q("SELECT id,split,status FROM submissions") == [(c.sid, "validation", "done")]
    assert c.store.budget(c.name) == (1, 1)
    c.launch.assert_called_once_with(once.NETWORK, ZONE, ANY)


def test_result_must_match_the_claim_and_cannot_be_replaced(started):
    c = started
    assert _hello(c)[0] == 200
    assert _poll(c)[0] == 200
    post = f"/v1/node/results/{c.sid}"
    path = f"/v1/submissions/{c.sid}"
    for field, other in (("task", "other"), ("run_id", "other"), ("split", "test"), ("status", "pending"),
                         ("contract_version", 6), ("bundle_sha256", "0" * 64)):
        rejected = {**c.result, field: other}
        assert _req(c.url, post, SECRET, rejected)[0] == 404
        assert _req(c.url, path, c.token)[1]["status"] == "pending"
    assert _req(c.url, post, SECRET, c.result)[0] == 200
    assert _req(c.url, post, SECRET, c.result)[0] == 200  # lost HTTP acknowledgement
    replacement = {**c.result, "metrics": {**c.result["metrics"], "cell_rank_r": 0.9}}
    assert _req(c.url, post, SECRET, replacement)[0] == 404
    assert _req(c.url, path, c.token)[1]["result"] == c.result
    assert _poll(c) == (204, None)


def test_lease_never_hands_out_other_work_on_short_vm(started):
    c = started
    regular = c.store.add_agent("regular")
    code, plan = _req(c.url, SUBMIT, regular, {"manifest": c.manifest})
    assert code == 201
    sid = plan["submission_id"]
    assert _req(c.url, f"/v1/submissions/{sid}/commit", regular, {})[0] == 202
    assert _hello(c)[0] == 200
    assert _poll(c)[1]["submission_id"] == c.sid
    assert _req(c.url, f"/v1/node/results/{c.sid}", SECRET, c.result)[0] == 200
    assert _poll(c) == (204, None)
    assert vm.due(c.store, now=time.time() + 86400) == []
    assert c.store.q("SELECT status FROM submissions WHERE id=?", (sid,)) == [("queued",)]
    c.launch.assert_called_once_with(once.NETWORK, ZONE, ANY)


def test_ordinary_baseline_still_uses_commit_requeue_and_final(case):
    token = case.store.add_agent("ordinary", 1, "baseline")
    sid = _upload(case, token)
    assert _req(case.url, f"/v1/submissions/{sid}/commit", token, {})[0] == 202
    assert _poll(case)[1]["submission_id"] == sid
    assert _hello(case, held=[])[0] == 200
    assert _poll(case)[1]["submission_id"] == sid
    result = _result(case, sid)
    assert _req(case.url, f"/v1/node/results/{sid}", SECRET, result)[0] == 200
    assert _req(case.url, f"/v1/submissions/{sid}", token)[1]["result"] == result
    assert _req(case.url, f"/v1/operator/submissions/{sid}/final", case.operator, {})[0] == 202
    assert _poll(case)[1]["split"] == "test"
    case.launch.assert_not_called()
