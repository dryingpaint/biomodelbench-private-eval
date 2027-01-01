"""A client plan is not a worker assignment. Real Hub handlers; no cloud or sockets."""
from types import SimpleNamespace
import time

import pytest

from bmb_eval import enable_lanes, enable_shared as e, hub
from test_enable_deferred import event as _event, refused
from test_hub_store import _bundle, _serve_tasks

event = _event


@pytest.fixture
def client(event, monkeypatch, tmp_path):
    f, s = event, event.store
    _serve_tasks(s, "peer")
    s.set_family("suite", ["peer", e.TASK])
    token = s.add_agent("client", evaluations=1)
    monkeypatch.setattr(hub.release, "info", lambda *_: {})
    monkeypatch.setattr(hub, "sandbox_stamp", lambda *_: "local")
    monkeypatch.setattr(hub, "code_tarball", lambda *_: None)
    monkeypatch.setattr(hub, "Presigner", lambda *_: SimpleNamespace(warm=lambda *_: None))
    monkeypatch.setattr(hub, "plan_uploads", lambda *_: [])
    monkeypatch.setattr(hub, "missing_blobs", lambda *_: [])
    monkeypatch.setattr(hub, "time", SimpleNamespace(**{**vars(time), "time": lambda: f.now}))
    handler = hub.make_handler(s, None, "inert", tmp_path, 1)
    pending = []

    def call(*, task=None, final=False, sid=None):
        h = handler.__new__(handler)
        h._bearer = lambda: token
        h._json_body = lambda: {"manifest": _bundle()[0], "final_candidate": final}
        replies = []
        h._send = lambda code, data: replies.append((code, data))
        h._err = lambda code, why, *args, **kw: replies.append((code, why))
        if sid is None:
            h._submit("client", task)
        else:
            h._commit("client", sid)
        reply, = replies
        return reply

    def plan(family, final=False):
        code, body = call(task="suite" if family else e.TASK, final=final)
        assert code == 201
        parent = body["submission_id"]
        pending.append((parent, parent + "-" + e.TASK if family else parent))

    def claim(lane):
        route = enable_lanes.Route(f.r.ticket, lane, f.config["boots"][lane],
                                   f"{1500 + lane:032x}", f.r.manifest_sha256)
        with s.tx() as db:
            return enable_lanes.claim(db, route, f.now, hub.TURNS)

    f.on_wait = lambda: None
    return SimpleNamespace(call=call, plan=plan, pending=pending, claim=claim)


@pytest.mark.parametrize("family", [False, True])
@pytest.mark.parametrize("final", [False, True])
def test_late_upload_keeps_same_commit_path(event, client, monkeypatch, family, final):
    f, s = event, event.store
    old = f.arrive

    def during():
        old()
        client.plan(family, final)
    f.arrive = during
    f.go()
    assert f.handoff.status(s, f.r) == "completed" and f.tick == 0
    (parent, sid), = client.pending
    assert s.budget("client") == (1, 0)
    assert client.claim(0)[0] == "during"
    assert client.claim(1) is None
    assert not s.q("SELECT 1 FROM enable_lane_claims WHERE sid=?", (sid,))
    f.now += 65
    monkeypatch.setattr(hub, "missing_blobs", lambda *_: ["missing"])
    assert client.call(sid=parent) == (409, "files_missing")
    assert s.budget("client") == (1, 0)
    monkeypatch.setattr(hub, "missing_blobs", lambda *_: [])
    assert client.call(sid=parent)[0] == 202
    assert s.q("SELECT * FROM enable_pending_uploads_v2") == []
    assert client.call(sid=parent)[0] == 200
    assert s.budget("client") == (1, 0 if final else 1)
    assert set(s.q("SELECT status FROM submissions WHERE id=? OR group_id=?", (parent, parent))) == {
        ("registered" if final else "queued",)}
    if final:
        assert client.claim(2) is None
    else:
        assert client.claim(2)[0] == sid


@pytest.mark.parametrize("family", [False, True])
def test_exhausted_client_cannot_stall_or_get_a_new_allowance(event, client, family):
    f, s = event, event.store
    old = f.arrive

    def during():
        old()
        client.plan(family)
        client.plan(family)
        assert client.call(sid=client.pending[0][0])[0] == 202
        assert client.call(sid=client.pending[1][0]) == (429, "budget_exhausted")
    f.arrive = during
    f.go()
    assert f.handoff.status(s, f.r) == "completed" and f.tick == 0
    (first, valid), (last, waiting) = client.pending
    assert s.budget("client") == (1, 1)
    assert client.call(sid=last) == (429, "budget_exhausted")
    assert {client.claim(i)[0] for i in range(2)} == {valid, "during"}
    assert client.claim(2) is None
    assert s.q("SELECT status,node_id,assigned,result FROM submissions WHERE id=?", (waiting,)) == [
        ("uploading", None, None, None)]
    assert s.drop_abandoned(now=f.now + hub.ABANDON_S + 1) == (2 if family else 1)
    assert s.q("SELECT * FROM enable_pending_uploads_v2") == []
    assert s.budget("client") == (1, 1)
    assert client.call(sid=first)[0] == 200


@pytest.mark.parametrize("change", ["partial", "missing", "extra", "owner", "manifest", "moved", "lost"])
def test_only_intact_uncommitted_client_groups_can_continue(event, client, change):
    f, s = event, event.store
    old = f.arrive

    def during():
        old()
        client.plan(True)
        parent, sid = client.pending[0]
        if change == "partial":
            s.q("UPDATE submissions SET status='queued' WHERE group_id=? AND task='peer'", (parent,))
        elif change == "missing":
            s.q("DELETE FROM submissions WHERE group_id=? AND task='peer'", (parent,))
        elif change == "extra":
            s.q("INSERT INTO submissions (id,task,agent,created,status,manifest_id,group_id,kind) "
                "SELECT 'extra','other',agent,created,status,manifest_id,group_id,kind FROM submissions "
                "WHERE id=?", (sid,))
        elif change == "owner":
            s.q("UPDATE agents SET kind='baseline' WHERE name='client'")
        elif change == "manifest":
            s.q("UPDATE manifests SET manifest='{}' WHERE id=(SELECT manifest_id FROM submissions WHERE id=?)",
                (sid,))
        elif change == "moved":
            s.q("UPDATE submissions SET created=created+1 WHERE group_id=? AND task='peer'", (parent,))
        else:
            s.q("DELETE FROM enable_intake_v1_client WHERE sid=?", (sid,))
    f.arrive = during
    refused(f)
    assert not s.q("SELECT 1 FROM enable_lane_claims")
    assert f.handoff.status(s, f.r) != "completed"


@pytest.mark.parametrize("missing", ["peer", e.TASK])
@pytest.mark.parametrize("final", [True, False])
def test_late_client_commit_still_needs_its_entire_family(event, client, missing, final):
    f, s = event, event.store
    old = f.arrive

    def during():
        old()
        client.plan(True, final)

    f.arrive = during
    f.go()
    (parent, sid), = client.pending
    s.q("DELETE FROM submissions WHERE group_id=? AND task=?", (parent, missing))
    assert s.q("SELECT sid FROM enable_pending_uploads_v2") == [(sid,)]
    assert client.call(sid=parent)[0] == 409
    assert s.budget("client") == (1, 0)
    assert s.q("SELECT status FROM submissions WHERE group_id=?", (parent,)) == [
        ("uploading_final" if final else "uploading",)]


@pytest.mark.parametrize("stage", ["queued", "assigned", "done", "registered", "requeued"])
def test_fully_committed_peers_can_continue_while_enable_starts(event, client, stage):
    f, s = event, event.store
    old = f.arrive

    def during():
        old()
        client.plan(True, stage == "registered")
        parent, _ = client.pending[0]
        assert client.call(sid=parent)[0] == 202
        if stage in ("assigned", "done", "requeued"):
            s.q("UPDATE submissions SET status=?, node_id='node_1', assigned=?, result=? "
                "WHERE task='peer' AND group_id=?", ("assigned" if stage == "requeued" else stage,
                                                     f.now, "{}" if stage == "done" else None, parent))
        if stage == "requeued":
            # A provider recovering a lost job keeps its previous assignment timestamp.
            s.q("UPDATE submissions SET status='queued', node_id=NULL "
                "WHERE task='peer' AND group_id=? AND status='assigned'", (parent,))

    f.arrive = during
    f.go()
    assert f.handoff.status(s, f.r) == "completed"
    (parent, sid), = client.pending
    assert s.q("SELECT status FROM submissions WHERE id=?", (sid,)) == [
        ("registered" if stage == "registered" else "queued",)]
    expected = "queued" if stage == "requeued" else stage
    assert s.q("SELECT status FROM submissions WHERE task='peer' AND group_id=?", (parent,)) == [(expected,)]
    assert s.budget("client") == (1, int(stage != "registered"))


@pytest.mark.parametrize("task,stamp,node,result", [
    (e.TASK, 1, None, None), ("peer", -1, None, None), ("peer", 0, None, None),
    ("peer", float("inf"), None, None), ("peer", "invalid", None, None),
    ("peer", 1, "node_1", None), ("peer", 1, None, "{}"),
])
def test_only_real_peer_requeue_shapes_can_proceed(event, client, task, stamp, node, result):
    f, s = event, event.store
    old = f.arrive

    def during():
        old()
        client.plan(True)
        parent, _ = client.pending[0]
        assert client.call(sid=parent)[0] == 202
        s.q("UPDATE submissions SET assigned=?, node_id=?, result=? WHERE task=? AND group_id=?",
            (stamp, node, result, task, parent))
    f.arrive = during
    refused(f)
    assert not s.q("SELECT 1 FROM enable_lane_claims")


@pytest.mark.parametrize("final", [True, False])
def test_unmarked_family_must_also_settle_together(event, client, final):
    f, s = event, event.store
    old = f.arrive

    def partial():
        old()
        s.add_submission("previous", [e.TASK, "peer"], "client", _bundle()[0], True, final)
        s.q("UPDATE submissions SET status=? WHERE id=?",
            ("registered" if final else "queued", "previous-" + e.TASK))

    f.arrive = partial
    refused(f)
    assert not s.q("SELECT 1 FROM enable_lane_claims")


@pytest.mark.parametrize("final", [True, False])
def test_activation_rejects_a_partial_commit(event, client, final):
    f, s = event, event.store
    old = f.arrive

    def partial():
        old()
        client.plan(True, final)
        _, sid = client.pending[0]
        s.q("UPDATE submissions SET status=? WHERE id=?", ("registered" if final else "queued", sid))

    f.arrive = partial
    refused(f)
    assert not s.q("SELECT 1 FROM enable_lane_claims")
    assert f.handoff.status(s, f.r) != "completed"
