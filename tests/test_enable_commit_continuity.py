"""In-process Hub POSTs: no sockets, scoring, signing or real blob storage."""
import io
import json
from email.message import Message
from types import SimpleNamespace

import pytest

from bmb_eval import enable_shared, hub
from test_hub_store import _bundle

ENABLE = enable_shared.TASK
AGENTS = ("suite/run", "suite/run:score", "suite/run/child:score")


@pytest.fixture
def api(tmp_path, monkeypatch):
    store = hub.HubStore(tmp_path)
    for task, node in [(ENABLE, enable_shared.NODE), ("other", "peer"), ("third", "peer")]:
        store.q("INSERT INTO node_tasks VALUES (?, ?, '{}')", (task, node))
    store.set_family("family", ["other", ENABLE])  # The first row need not be Enable.
    store.set_family("legacy", ["other", "third"])
    monkeypatch.setattr(hub.release, "info", lambda *_: {})
    monkeypatch.setattr(hub, "sandbox_stamp", lambda *_: "offline")
    monkeypatch.setattr(hub, "code_tarball", lambda *_: None)
    monkeypatch.setattr(hub, "Presigner", lambda *_: SimpleNamespace(warm=lambda *_: None))
    monkeypatch.setattr(hub, "plan_uploads", lambda *_: [])
    monkeypatch.setattr(hub, "missing_blobs", lambda *_: [])
    handler = hub.make_handler(store, None, "offline", tmp_path, 1)
    tokens = {name: store.add_agent(name, evaluations=1) for name in AGENTS}

    def post(agent, path, body=None):
        replies = []
        request = handler.__new__(handler)
        request.path = path
        request.headers = Message()
        request.headers["Authorization"] = "Bearer " + tokens[agent]
        raw = json.dumps(body or {}).encode()
        request.headers["Content-Length"] = str(len(raw))
        request.rfile = io.BytesIO(raw)
        request._send = lambda status, data=None, **kw: replies.append((status, data))
        request.do_POST()
        assert len(replies) == 1
        return replies[0]

    def submit(agent, route, final=False):
        status, body = post(agent, f"/v1/tasks/{route}/submissions",
                            {"manifest": _bundle()[0], "final_candidate": final})
        assert status == 201
        return body["submission_id"]

    def commit(agent, sid):
        return post(agent, f"/v1/submissions/{sid}/commit")

    def states(sid):
        return dict(store.q("SELECT task,status FROM submissions WHERE id=? OR group_id=?", (sid, sid)))

    def during_listing(agent, sid):
        # Both requests have passed their budget pre-check before either takes the write lock.
        replies = []

        def interleave(*_):
            monkeypatch.setattr(hub, "missing_blobs", lambda *_: [])
            replies.append(commit(agent, sid))
            return []

        monkeypatch.setattr(hub, "missing_blobs", interleave)
        return replies

    return SimpleNamespace(store=store, submit=submit, commit=commit, states=states,
                           during_listing=during_listing)


@pytest.mark.parametrize("agent", AGENTS)
@pytest.mark.parametrize("final", [False, True])
@pytest.mark.parametrize("child", ["other", ENABLE])
def test_enable_family_must_commit_together(api, agent, final, child):
    sid = api.submit(agent, "family", final)
    status, body = api.commit(agent, f"{sid}-{child}")
    assert status == 409 and body["error"]["code"] == "family_commit_required"
    pending = "uploading_final" if final else "uploading"
    assert api.states(sid) == {ENABLE: pending, "other": pending}
    assert api.store.budget(agent) == (1, 0)
    assert api.commit(agent, sid)[0] == 202
    accepted = "registered" if final else "queued"
    assert api.states(sid) == {ENABLE: accepted, "other": accepted}
    assert api.commit(agent, sid)[0] == api.commit(agent, f"{sid}-{child}")[0] == 200
    assert api.store.budget(agent) == (1, int(not final))


@pytest.mark.parametrize("agent", AGENTS)
@pytest.mark.parametrize("outer,inner", [(ENABLE, ENABLE), ("family", "family"),
                                          ("family", "other"), ("other", "family")])
def test_last_attempt_is_shared_across_submissions(api, agent, outer, inner):
    loser, winner = api.submit(agent, outer), api.submit(agent, inner)
    first = api.during_listing(agent, winner)
    status, body = api.commit(agent, loser)
    assert first[0][0] == 202
    assert status == 429 and body["error"]["code"] == "budget_exhausted"
    assert set(api.states(loser).values()) == {"uploading"}
    assert set(api.states(winner).values()) == {"queued"}
    assert api.store.budget(agent) == (1, 1)
    assert api.commit(agent, winner)[0] == 200
    assert api.commit(agent, loser)[0] == 429
    final = api.submit(agent, "family", final=True)
    assert api.commit(agent, final)[0] == 202
    assert api.store.budget(agent) == (1, 1)


@pytest.mark.parametrize("route", [ENABLE, "family"])
@pytest.mark.parametrize("final", [False, True])
def test_duplicate_commit_wins_once(api, route, final):
    agent = AGENTS[0]
    sid = api.submit(agent, route, final)
    first = api.during_listing(agent, sid)
    result = api.commit(agent, sid)
    assert first[0][0] == 202
    assert result == (200, first[0][1])
    assert api.store.budget(agent) == (1, int(not final))


def test_unrelated_family_keeps_individual_child_behavior(api):
    agent = AGENTS[0]
    sid = api.submit(agent, "legacy")
    assert api.commit(agent, f"{sid}-other")[0] == 202
    assert api.states(sid) == {"other": "queued", "third": "uploading"}


@pytest.mark.parametrize("agent", AGENTS)
def test_unrelated_family_can_still_complete_after_an_enable_upload(api, agent):
    api.store.q("UPDATE agents SET eval_budget=10 WHERE name=?", (agent,))
    pending = api.submit(agent, ENABLE)
    sid = api.submit(agent, "legacy")
    assert api.commit(agent, f"{sid}-third")[0] == 202
    assert api.commit(agent, sid)[0] == 202
    assert api.states(sid) == {"other": "queued", "third": "queued"}
    assert api.states(pending) == {ENABLE: "uploading"}
    assert api.store.budget(agent) == (10, 1)


@pytest.mark.parametrize("agent", AGENTS)
@pytest.mark.parametrize("route", ["other", "legacy"])
def test_duplicate_commit_on_other_dataset_does_not_exhaust_same_id(api, agent, route):
    pending = api.submit(agent, ENABLE)
    sid = api.submit(agent, route)
    first = api.during_listing(agent, sid)
    assert api.commit(agent, sid) == (200, {"submission_id": sid, "status": "pending"})
    assert first[0][0] == 202
    assert api.states(pending) == {ENABLE: "uploading"}
    assert api.store.budget(agent) == (1, 1)


@pytest.mark.parametrize("route", [ENABLE, "family"])
def test_cleanup_before_manifest_read_never_accepts_a_missing_plan(api, monkeypatch, route):
    agent = AGENTS[0]
    sid = api.submit(agent, route)
    budget = api.store.budget

    def expire(name):
        monkeypatch.setattr(api.store, "budget", budget)
        assert api.store.drop_abandoned(now=hub.time.time() + hub.ABANDON_S + 1) > 0
        return budget(name)

    monkeypatch.setattr(api.store, "budget", expire)
    assert api.commit(agent, sid)[0] == 404
    assert api.store.budget(agent) == (1, 0)


@pytest.mark.parametrize("task", ["other", ENABLE])
@pytest.mark.parametrize("state", ["assigned", "done"])
def test_accepted_child_can_advance_during_acknowledgment(api, monkeypatch, task, state):
    agent = AGENTS[0]
    sid = api.submit(agent, "family")
    assert api.commit(agent, sid)[0] == 202
    child = f"{sid}-{task}"
    query = api.store.q

    def advance(sql, args=(), one=False):
        if sql == hub._COMMIT_ROWS and args[0] == sid:
            monkeypatch.setattr(api.store, "q", query)
            query("UPDATE submissions SET status=?, node_id='running', assigned=5, result=? WHERE id=?",
                  (state, "{}" if state == "done" else None, child))
        return query(sql, args, one)

    monkeypatch.setattr(api.store, "q", advance)
    assert api.commit(agent, child) == (200, {"submission_id": child, "status": hub._public_status(state)})
    assert api.states(sid)[task] == state


def test_staged_owner_revalidated_under_lock(api, monkeypatch):
    agent = AGENTS[2]
    sid = api.submit(agent, "family")
    owners = iter(("staged", "changed"))
    monkeypatch.setattr(hub.finish_reuse, "for_commit", lambda *_: next(owners))
    status, body = api.commit(agent, sid)
    assert status == 409 and body["error"]["code"] == "reuse_refused"
    assert api.states(sid) == {ENABLE: "uploading", "other": "uploading"}
    assert api.store.budget(agent) == (1, 0)


@pytest.mark.parametrize("agent", AGENTS)
def test_exhausted_without_storage_and_retry_during_precheck(api, monkeypatch, agent):
    winner, loser = api.submit(agent, "family"), api.submit(agent, ENABLE)
    budget = api.store.budget
    listings = []

    def during_budget(name):
        monkeypatch.setattr(api.store, "budget", budget)
        assert api.commit(agent, winner)[0] == 202
        return budget(name)

    monkeypatch.setattr(api.store, "budget", during_budget)
    monkeypatch.setattr(hub, "missing_blobs", lambda *_: listings.append(True) or [])
    assert api.commit(agent, winner)[0] == 200
    assert api.commit(agent, loser)[0] == 429
    assert listings == [True]
    assert api.states(loser) == {ENABLE: "uploading"}


@pytest.mark.parametrize("final", [False, True])
@pytest.mark.parametrize("missing", [ENABLE, "other"])
def test_disappearing_child_cannot_commit_a_partial_family(api, monkeypatch, final, missing):
    agent = AGENTS[0]
    sid = api.submit(agent, "family", final)

    def drop(*_):
        api.store.q("DELETE FROM submissions WHERE group_id=? AND task=?", (sid, missing))
        return []

    monkeypatch.setattr(hub, "missing_blobs", drop)
    assert api.commit(agent, sid)[0] == 409
    assert list(api.states(sid).values()) == ["uploading_final" if final else "uploading"]
    assert api.store.budget(agent) == (1, 0)


@pytest.mark.parametrize("final", [False, True])
@pytest.mark.parametrize("fault", [
    "BEFORE UPDATE ON submissions WHEN OLD.task='other' BEGIN SELECT RAISE(IGNORE); END",
    "AFTER UPDATE ON submissions WHEN OLD.task='other' BEGIN "
    "UPDATE submissions SET status=OLD.status WHERE id=OLD.id; END",
])
def test_incomplete_update_rolls_back_entire_family(api, final, fault):
    agent = AGENTS[0]
    sid = api.submit(agent, "family", final)
    before = api.states(sid)
    api.store.q("CREATE TRIGGER skip_member " + fault)
    assert api.commit(agent, sid)[0] == 409
    assert api.states(sid) == before
    assert api.store.budget(agent) == (1, 0)


def test_staged_family_scope_and_retry(api, monkeypatch):
    primary, target = AGENTS[1:]
    api.store.set_family("child", ["other", ENABLE])
    registered = api.submit(primary, "third", final=True)
    assert api.commit(primary, registered)[0] == 202
    with api.store.tx() as db:
        grant = hub.finish_reuse._grant(db, registered, "child", hub.manifest_id(_bundle()[0]))
    api.store.set_setting(hub.finish_reuse._key(target), {"grant": grant, "plans": {}})
    sid = api.submit(target, "child")
    owners = []
    monkeypatch.setattr(hub, "missing_blobs", lambda _, owner, files: owners.append(owner) or [])
    assert api.commit(target, sid)[0] == 202
    assert api.commit(target, sid)[0] == 200
    assert owners == [hub.finish_reuse.Scope(hub.finish_reuse._digest(grant))]
    assert api.store.budget(target) == (1, 1)
    assert api.store.budget(primary) == (1, 0)


def test_client_receipt_is_atomic_and_enable_only(api, monkeypatch):
    agent = AGENTS[0]
    sid = api.submit(agent, "family", final=True)
    events = []

    def capture(db, root):
        assert db.in_transaction
        events.append((root, dict(db.execute("SELECT task,status FROM submissions WHERE group_id=?", (root,)))))

    def refuse_receipt(db, root):
        capture(db, root)
        raise hub.finish_reuse.Refused()

    monkeypatch.setattr(hub.enable_arrivals, "check_commit", capture)
    monkeypatch.setattr(hub.enable_arrivals, "committed", refuse_receipt)
    assert api.commit(agent, api.submit(agent, "other"))[0] == 202
    assert api.commit(agent, sid)[0] == 409
    assert events == [
        (sid, {ENABLE: "uploading_final", "other": "uploading_final"}),
        (sid, {ENABLE: "registered", "other": "registered"}),
    ]
    assert api.states(sid) == events[0][1]


@pytest.mark.parametrize("agent", AGENTS)
@pytest.mark.parametrize("route", [ENABLE, "family"])
@pytest.mark.parametrize("final", [False, True])
def test_handoff_during_listing_keeps_original_client_commit(api, monkeypatch, agent, route, final):
    intake, ticket = hub.enable_arrivals, "a" * 32
    with api.store.tx() as db:
        intake.install(db, ticket)
    sid = api.submit(agent, route, final)
    rid = sid if route == ENABLE else f"{sid}-{ENABLE}"
    before = api.states(sid)

    def switch(*_):
        with api.store.tx() as db:
            intake.finish(db, ticket)
        assert api.store.q(f"SELECT sid FROM {intake._CARRIED}") == [(rid,)]
        assert api.states(sid) == before
        return ["missing"]

    monkeypatch.setattr(hub, "missing_blobs", switch)
    assert api.commit(agent, sid)[1]["error"]["code"] == "files_missing"
    assert api.store.q(f"SELECT sid FROM {intake._CARRIED}") == [(rid,)]
    assert api.states(sid) == before
    first = api.during_listing(agent, sid)
    assert api.commit(agent, sid)[0] == 200
    assert first[0][0] == 202
    assert api.store.q(f"SELECT sid FROM {intake._CARRIED}") == []
    assert api.states(sid) == {task: "registered" if final else "queued" for task in before}
    assert api.store.budget(agent) == (1, int(not final))


@pytest.mark.parametrize("final", [False, True])
def test_carried_group_is_still_bound_before_first_commit_read(api, final):
    intake, ticket = hub.enable_arrivals, "b" * 32
    with api.store.tx() as db:
        intake.install(db, ticket)
    agent = AGENTS[0]
    sid = api.submit(agent, "family", final)
    with api.store.tx() as db:
        intake.finish(db, ticket)
    api.store.q("DELETE FROM submissions WHERE id=?", (sid + "-other",))
    assert api.commit(agent, sid)[0] == 409
    assert api.store.q(f"SELECT sid FROM {intake._CARRIED}") == [(f"{sid}-{ENABLE}",)]
    assert api.states(sid) == {ENABLE: "uploading_final" if final else "uploading"}
    assert api.store.budget(agent) == (1, 0)


@pytest.mark.parametrize("accepted", [ENABLE, "other"])
@pytest.mark.parametrize("final", [True, False])
def test_preexisting_partial_family_is_never_repaired_or_acknowledged(api, accepted, final):
    agent = AGENTS[0]
    sid = api.submit(agent, "family", final)
    api.store.q("UPDATE submissions SET status=? WHERE group_id=? AND task=?",
                ("registered" if final else "queued", sid, accepted))
    before = api.states(sid)
    assert api.commit(agent, sid)[0] == 409
    assert api.commit(agent, f"{sid}-{accepted}")[0] == 409
    assert api.states(sid) == before


def test_retry_observes_all_accepted_children_without_requeue(api):
    agent = AGENTS[0]
    sid = api.submit(agent, "family")
    assert api.commit(agent, sid)[0] == 202
    api.store.q("UPDATE submissions SET status='done' WHERE group_id=? AND task='other'", (sid,))
    for phase in ("queued", "assigned", "done"):
        api.store.q("UPDATE submissions SET status=? WHERE group_id=? AND task=?", (phase, sid, ENABLE))
        expected = "done" if phase == "done" else "pending"
        assert api.commit(agent, sid) == (200, {"submission_id": sid, "status": expected})
        assert api.states(sid) == {"other": "done", ENABLE: phase}
    assert api.store.budget(agent) == (1, 1)
