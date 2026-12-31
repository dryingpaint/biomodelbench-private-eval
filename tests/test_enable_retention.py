"""Enable cutover invariants. Real local Hub API; generated validation rows only."""

import time

import pytest

from bmb_eval import enable_shared as e, scorer_drain as cut, sealed_launcher as vm
from bmb_eval.node import HubAPI, HubError
from test_hub_store import NODE_SECRET, _bundle, _req, _serve_tasks, _upload, hub as _hub
from test_scorer_drain import KEY, POST, ROW, resume, setup_enable, submit

hub = _hub


def _start(store):
    return cut.begin(store, tasks=[e.TASK], nodes=[e.NODE])


@pytest.mark.parametrize("switched", [False, True])
def test_head_has_no_job_body_so_must_not_claim_or_heartbeat(hub, monkeypatch, switched):
    s, url, blobs, _ = hub
    setup_enable(s, monkeypatch)
    if switched:
        ticket = _start(s)
        resume(s, ticket)
        monkeypatch.setenv("BMB_SCORER_GENERATION", ticket)
    sid = submit(url, blobs, s.add_agent("running"), "mine", e.TASK)
    before = s.q("SELECT last_seen FROM nodes WHERE id=?", (e.NODE,))
    api = HubAPI(url, KEY)
    for query in ("", "?tasks=" + e.TASK):
        assert api._req("HEAD", "/v1/node/next" + query, raw=True) is None
    assert s.q("SELECT last_seen FROM nodes WHERE id=?", (e.NODE,)) == before
    assert s.q("SELECT status,assigned FROM submissions WHERE id=?", (sid,)) == [("queued", None)]
    assert api.next()["submission_id"] == sid


def _park(store, url, blobs, token, status, tag):
    if status == "registered":
        manifest, parts = _bundle(tag=tag)
        _upload(blobs, parts)
        code, item = _req(
            url,
            "/v1/tasks/" + e.TASK + "/submissions",
            token,
            {"manifest": manifest, "final_candidate": True},
        )
        assert code == 201
        sid = item["submission_id"]
        response = _req(url, "/v1/submissions/" + sid + "/commit", token, {})
        assert response[0] == 202 and response[1]["status"] == "registered"
    else:
        sid = submit(url, blobs, token, tag, e.TASK)
        store.q("UPDATE submissions SET status='cancelled' WHERE id=?", (sid,))
    return sid


@pytest.mark.parametrize("recovery", ["silence", "empty", "partial"])
def test_switched_enable_cannot_issue_an_assignment_twice(hub, monkeypatch, recovery):
    s, url, blobs, _ = hub
    setup_enable(s, monkeypatch)
    token = s.add_agent("running")
    first = submit(url, blobs, token, "first", e.TASK)
    ticket = _start(s)
    resume(s, ticket)
    monkeypatch.setenv("BMB_SCORER_GENERATION", ticket)
    api = HubAPI(url, KEY)
    assert api.next()["submission_id"] == first
    before = s.q("SELECT * FROM submissions WHERE id=?", (first,))
    if recovery == "silence":
        assert vm.reclaim(s, now=time.time() + 1000) == 0
    else:
        api.hello({}, True, [] if recovery == "empty" else ["another"])
    assert s.q("SELECT * FROM submissions WHERE id=?", (first,)) == before
    assert api.next(tasks=[e.TASK]) is None
    # A distinct submission is unaffected; no extra turn or charge for the original.
    second = submit(url, blobs, token, "second", e.TASK)
    assert api.next()["submission_id"] == second
    api.result(first, ROW)
    api.result(first, dict(reversed(list(ROW.items()))))
    with pytest.raises(HubError) as exc:
        api.result(first, dict(ROW, metrics={"mock": 0.9}))
    assert exc.value.status == 409
    api.result(second, ROW)
    assert s.budget("running")[1] == 2
    assert api.next() is None


def test_enable_never_reissues_an_ambiguous_queued_row(hub, monkeypatch):
    s, url, blobs, _ = hub
    setup_enable(s, monkeypatch)
    token = s.add_agent("running")
    ticket = _start(s)
    resume(s, ticket)
    monkeypatch.setenv("BMB_SCORER_GENERATION", ticket)
    api = HubAPI(url, KEY)
    first = submit(url, blobs, token, "old", e.TASK)
    mid = s.q("SELECT manifest_id FROM submissions WHERE id=?", (first,), one=True)[0]
    s.q("UPDATE submissions SET assigned=? WHERE id=?", (time.time() - 100, first))
    assert api.next(tasks=[e.TASK], submitter="running", bundle_id=mid, split="validation") is None
    assert api.next() is None
    with pytest.raises(ValueError):
        _start(s)


def test_enable_legacy_recovery_unaffected(hub, monkeypatch):
    s, url, blobs, _ = hub
    setup_enable(s, monkeypatch)
    sid = submit(url, blobs, s.add_agent("running"), "legacy", e.TASK)
    api = HubAPI(url, KEY)
    assert api.next()["submission_id"] == sid
    assert vm.reclaim(s, now=time.time() + 1000) == 1
    assert api.next()["submission_id"] == sid
    assert vm.reclaim(s, now=time.time() + 1000) == 1
    api.result(sid, ROW)
    assert s.q("SELECT status FROM submissions WHERE id=?", (sid,)) == [("done",)]


def test_unchanged_legacy_route_can_report_its_own_claim(hub):
    s, url, blobs, _ = hub
    _serve_tasks(s, e.TASK)
    sid = submit(url, blobs, s.add_agent("running"), "legacy", e.TASK)
    api = HubAPI(url, NODE_SECRET)
    assert api.next()["submission_id"] == sid
    api.result(sid, ROW)
    assert s.budget("running")[1] == 1


def test_unexpected_binding_cannot_claim_or_post_after_switch(hub, monkeypatch):
    s, url, blobs, _ = hub
    setup_enable(s, monkeypatch)
    ticket = _start(s)
    resume(s, ticket)
    sid = submit(url, blobs, s.add_agent("running"), "real", e.TASK)
    _serve_tasks(s, e.TASK)
    assert HubAPI(url, NODE_SECRET).next() is None
    monkeypatch.setenv("BMB_SCORER_GENERATION", ticket)
    api = HubAPI(url, KEY)
    assert api.next()["submission_id"] == sid
    assert _req(url, POST + sid, NODE_SECRET, ROW)[0] == 409
    api.result(sid, ROW)


def test_no_replacement_vm_for_unreconciled_enable_work(hub, monkeypatch):
    from bmb_eval import enable_once

    s, url, blobs, _ = hub
    setup_enable(s, monkeypatch)
    token = s.add_agent("running")
    ticket = _start(s)
    resume(s, ticket)
    monkeypatch.setenv("BMB_SCORER_GENERATION", ticket)
    api = HubAPI(url, KEY)
    sid = submit(url, blobs, token, "owned", e.TASK)
    assert api.next()["submission_id"] == sid
    submit(url, blobs, token, "waiting", e.TASK)
    late = time.time() + 86400
    assert vm.due(s, now=late) == []
    with pytest.raises(ValueError), enable_once.placement(s, e.NODE):
        pytest.fail("Must not replace a worker with an outstanding assignment")
    api.result(sid, ROW)
    assert vm.due(s, now=late) == [(e.NODE, e.POINTERS)]


def test_replacement_and_polls_cannot_cross_after_eligibility_check(hub, monkeypatch):
    from bmb_eval import enable_once

    s, url, blobs, _ = hub
    setup_enable(s, monkeypatch)
    token = s.add_agent("existing")
    ticket = _start(s)
    resume(s, ticket)
    monkeypatch.setenv("BMB_SCORER_GENERATION", ticket)
    api = HubAPI(url, KEY)
    first = submit(url, blobs, token, "finished", e.TASK)
    assert api.next()["submission_id"] == first
    api.result(first, ROW)
    second = submit(url, blobs, token, "waiting", e.TASK)
    with enable_once.placement(s, e.NODE):
        assert not cut.placement_blocked(s, e.NODE)
        # The existing claim can still acknowledge a lost response, and the
        # running client can continue submitting. Only new dispatch is held.
        api.result(first, ROW)
        third = submit(url, blobs, token, "later", e.TASK)
        assert api.next() is None
        assert api.next(tasks=[e.TASK]) is None

    assert api.next()["submission_id"] == second
    assert api.next()["submission_id"] == third


def test_parked_race_during_final_verification_holds(hub, monkeypatch):
    s, url, blobs, _ = hub
    setup_enable(s, monkeypatch)
    token = s.add_agent("running")
    ticket = _start(s)
    sid = _park(s, url, blobs, token, "registered", "new")

    def change(*args):
        s.q("UPDATE submissions SET agent='different' WHERE id=?", (sid,))
        return True

    with pytest.raises(ValueError):
        resume(s, ticket, change)
    assert cut.is_held(s, e.NODE)


@pytest.mark.parametrize("status", ["registered", "cancelled"])
def test_parked_cannot_be_completed_even_before_a_switch(hub, monkeypatch, status):
    s, url, blobs, _ = hub
    setup_enable(s, monkeypatch)
    sid = _park(s, url, blobs, s.add_agent("running"), status, "held")
    original = s.q("SELECT * FROM submissions")
    assert _req(url, POST + sid, KEY, ROW)[0] == 409
    assert s.q("SELECT * FROM submissions") == original
    assert s.budget("running")[1] == 0


def test_parked_survive_switch_with_live_claim_and_new_registration(hub, monkeypatch):
    s, url, blobs, _ = hub
    setup_enable(s, monkeypatch)
    token = s.add_agent("running")
    for i in range(9):
        _park(s, url, blobs, token, "cancelled" if i < 7 else "registered", f"parked{i}")
    one = submit(url, blobs, token, "one", e.TASK)
    two = submit(url, blobs, token, "two", e.TASK)
    assert HubAPI(url, KEY).next()["submission_id"] == one
    ticket = _start(s)
    other = _park(s, url, blobs, token, "registered", "pending-final")
    assert _req(url, POST + other, KEY, ROW)[0] == 409
    assert _req(url, POST + one, KEY, ROW)[0] == 200
    original = s.q("SELECT * FROM submissions ORDER BY id")
    resume(s, ticket)
    assert s.q("SELECT * FROM submissions ORDER BY id") == original
    monkeypatch.setenv("BMB_SCORER_GENERATION", ticket)
    api = HubAPI(url, KEY)
    assert api.next()["submission_id"] == two
    assert api.next() is None
    assert s.budget("running")[1] == 2


@pytest.mark.parametrize("field", ["assigned=1", "node_id='other'", "result='{}'", "split='test'"])
def test_parked_must_never_have_run(hub, monkeypatch, field):
    s, url, blobs, _ = hub
    setup_enable(s, monkeypatch)
    sid = _park(s, url, blobs, s.add_agent("running"), "cancelled", "held")
    s.q(f"UPDATE submissions SET {field} WHERE id=?", (sid,))
    with pytest.raises(ValueError):
        _start(s)
    assert not cut.is_held(s, e.NODE)


@pytest.mark.parametrize(
    "change",
    [
        "agent='different'",
        "status='registered'",
        "status='queued'",
        "manifest_id='other'",
        "group_id='new'",
        "created=0",
        "delete",
    ],
)
def test_parked_change_blocks_release(hub, monkeypatch, change):
    s, url, blobs, _ = hub
    setup_enable(s, monkeypatch)
    sid = _park(s, url, blobs, s.add_agent("running"), "cancelled", "held")
    ticket = _start(s)
    if change == "delete":
        s.q("DELETE FROM submissions WHERE id=?", (sid,))
    else:
        s.q(f"UPDATE submissions SET {change} WHERE id=?", (sid,))
    with pytest.raises(ValueError):
        resume(s, ticket)
    assert cut.is_held(s, e.NODE)
