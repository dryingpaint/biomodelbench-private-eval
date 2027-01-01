"""Synthetic loopback only. No provider, worker, or remote service."""
import hashlib
import http.client
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from itertools import count
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

from bmb_eval import enable_lanes as lanes, enable_once, enable_shared as e, hub as engine
from bmb_eval import scorer_drain as cut, sealed_launcher
from bmb_eval.errors import EvalError
from test_enable_retention import _receipt
from test_hub_store import NODE_SECRET, _bundle, _req, _serve_tasks, _upload, hub as _hub
from test_scorer_drain import GET, KEY, POST, setup_enable, submit

hub = _hub
HELLO = "/v1/node/hello"
POLLS = count(1000)


def _config(slots=5):
    return {
        "generation": "a" * 32, "slots": slots, "boots": [f"{i+1:032x}" for i in range(slots)],
        "seed_generation": "123", "seed_sha256": "b" * 64,
        "digest": "sha256:" + "c" * 64, "source": "d" * 40,
    }


@pytest.fixture
def pool(hub, monkeypatch):
    store, url, blobs, handler = hub
    setup_enable(store, monkeypatch)
    cfg = _config()
    store.set_setting(cut.GENERATION + e.NODE, cfg["generation"])
    store.set_setting(lanes.SETTING, cfg)
    return SimpleNamespace(s=store, url=url, blobs=blobs, handler=handler, cfg=cfg)


def queue(pool, sid, agent="synthetic", *, kind="agent", split="validation", family=False):
    s = pool.s
    if not s.q("SELECT 1 FROM agents WHERE name=?", (agent,)):
        s.add_agent(agent, kind=kind)
    manifest, parts = _bundle(tag="same")
    _upload(pool.blobs, parts)
    s.add_submission(sid, [e.TASK], agent, manifest, family=family, final=False)
    if family:
        sid += "-" + e.TASK
    s.q("UPDATE submissions SET status='queued',split=? WHERE id=?", (split, sid))
    return sid


def request(pool, lane=0, path=GET, body=None, *, poll=None, headers=None, drop=(), extra=(),
            method=None, secret=KEY, busy=None):
    cfg = pool.cfg
    hdrs = {
        "Authorization": "Bearer " + secret,
        cut.HEADER: cfg["generation"],
        lanes.CONFIG: lanes.digest(cfg),
        lanes.LANE: str(lane),
        lanes.BOOT: cfg["boots"][lane],
    }
    if poll is None and path.startswith(GET):
        poll = f"{next(POLLS):032x}"
    if poll is not None:
        hdrs[lanes.POLL] = poll
    data = b""
    if body is not None:
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        hdrs["Content-Length"] = str(len(data))
    hdrs.update(headers or {})
    for key in drop:
        del hdrs[key]
    url = urlsplit(pool.url)
    assert url.hostname == "127.0.0.1"
    conn = http.client.HTTPConnection(url.hostname, url.port, timeout=15)
    try:
        conn.putrequest(method or ("POST" if body is not None else "GET"), path)
        for key, value in [*hdrs.items(), *extra]:
            conn.putheader(key, value)
        conn.endheaders(data)
        res = conn.getresponse()
        raw = res.read()
        if busy is not None:
            assert res.status == 204
            assert res.headers.get_all(lanes.BUSY) == ["1" if busy else "0"]
        elif res.status != 204 or method == "HEAD":
            assert not res.headers.get_all(lanes.BUSY)
        return res.status, json.loads(raw) if raw else None
    finally:
        conn.close()


def ack(pool, lane, sid, body):
    code, response = request(pool, lane, POST + sid, body)
    checksum = hashlib.sha256(json.dumps(
        body, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()
    assert code == 200 and response == {
        "ok": True, "generation": pool.cfg["generation"], "lane": lane,
        "boot": pool.cfg["boots"][lane], "sid": sid, "sha256": checksum,
    }
    assert response["ok"] is True and type(response["lane"]) is int


def test_five_parallel_lanes_one_enrollment_and_reused_slot(pool):
    s = pool.s
    validation = [queue(pool, f"v{i}", family=True) for i in range(6)]
    with ThreadPoolExecutor(5) as workers:
        responses = list(workers.map(lambda i: request(pool, i), range(5)))
    assert [r[0] for r in responses] == [200] * 5
    jobs = [r[1] for r in responses]
    ids = [j["submission_id"] for j in jobs]
    assert set(ids) == set(validation[:5])
    assert len({j["bundle_id"] for j in jobs}) == 1
    assert all(j["siblings"] == 0 and j["used_elsewhere"] == dict(total=0, today=0, finals=0)
               for j in jobs)
    assert s.q("SELECT count(*) FROM enrollments WHERE task=?", (e.TASK,)) == [(1,)]
    assert s.q("SELECT count(*) FROM enable_lane_claims WHERE receipt IS NULL") == [(5,)]
    assert all(request(pool, lane) == (204, None) for lane in range(5))
    with s.tx() as db:
        assert not lanes.reconciled(db)
    body = _receipt(s, ids[2])
    for i in (0, 1, 3, 4):
        assert request(pool, i, POST + ids[2], body)[0] == 409
    ack(pool, 2, ids[2], body)
    assert request(pool, 2)[1]["submission_id"] == validation[5]
    # The sender can recover a lost ACK even after slot reuse.
    ack(pool, 2, ids[2], dict(reversed(list(body.items()))))
    assert request(pool, 2, POST + ids[2], _receipt(s, ids[2], 0.5))[0] == 409
    assert s.q("SELECT id FROM submissions WHERE status='done'") == [(ids[2],)]
    assert s.budget("synthetic")[1] == 6
    original = ids[2]
    ids[2] = validation[5]
    for lane, sid in enumerate(ids):
        ack(pool, lane, sid, _receipt(s, sid))
    assert s.q("SELECT count(*) FROM submissions WHERE status='done'") == [(6,)]
    assert s.group_view("v0")["status"] == "done"
    with s.tx() as db:
        assert lanes.reconciled(db)
    s.q("UPDATE submissions SET result='{}' WHERE id=?", (original,))
    assert request(pool, 2, POST + original, body)[0] == 409
    with s.tx() as db:
        assert not lanes.reconciled(db)


def test_one_poll_one_lane_one_dispatch_even_if_replayed(pool):
    s = pool.s
    for i in range(6):
        queue(pool, f"s{i}")
    poll = "d" * 32
    with ThreadPoolExecutor(5) as workers:
        responses = list(workers.map(lambda _: request(pool, 1, poll=poll), range(5)))
    assert sorted(r[0] for r in responses) == [200, 204, 204, 204, 204]
    assert s.q("SELECT sid,handed FROM enable_lane_claims") == [("s0", 1)]
    assert request(pool, 0, poll=poll)[0] == 409
    assert request(pool, 1, poll=poll)[0] == 204
    ack(pool, 1, "s0", _receipt(s, "s0"))
    assert request(pool, 1, poll=poll)[0] == 204
    with ThreadPoolExecutor(5) as workers:
        once = list(workers.map(lambda _: request(pool, 1), range(5)))
    assert sorted(r[0] for r in once) == [200, 204, 204, 204, 204]
    assert s.q("SELECT sid FROM enable_lane_claims WHERE receipt IS NULL") == [("s1",)]


def test_stale_header_legacy_malformed_and_wrong_binding(pool):
    s = pool.s
    sid = queue(pool, "queued")
    node_stamp = "SELECT last_seen FROM nodes WHERE id=?"
    before = s.q(node_stamp, (e.NODE,))
    assert _req(pool.url, GET, KEY)[0] == 409
    for key in (cut.HEADER, *lanes.HEADERS):
        assert request(pool, drop=(key,))[0] == 409
        assert request(pool, extra=((key, "0"),))[0] == 409
    for key, values in (
        (cut.HEADER, ("b" * 32, "bad")),
        (lanes.LANE, ("-1", "5", "true", "00", "2")),
        (lanes.BOOT, ("X" * 32, "0" * 31, pool.cfg["boots"][4])),
        (lanes.POLL, ("A" * 32, "0" * 31, "0" * 33)),
        (lanes.CONFIG, ("A" * 64, "0" * 64, lanes.digest(dict(pool.cfg, source="7"*40)))),
    ):
        for value in values:
            assert request(pool, headers={key: value})[0] == 409
    assert request(pool, method="HEAD") == (204, None)
    assert request(pool, path=HELLO, body={"held": []}, poll="a" * 32)[0] == 409
    assert request(pool, secret=NODE_SECRET, drop=(cut.HEADER,))[0] == 409
    assert s.q(node_stamp, (e.NODE,)) == before
    for bad in (None, False, [], {}, dict(pool.cfg, slots=True), dict(pool.cfg, generation="b"*32)):
        s.set_setting(lanes.SETTING, bad)
        assert request(pool)[0] == 409
        assert request(pool, drop=lanes.HEADERS)[0] == 409
    s.q("UPDATE settings SET value='{' WHERE key=?", (lanes.SETTING,))
    assert request(pool)[0] == 409
    s.set_setting(lanes.SETTING, pool.cfg)
    assert request(pool, path=GET + "?tasks=other")[0] == 204
    assert request(pool, path=GET + "?tasks=" + e.TASK + "&bundle_id=x")[0] == 204
    assert request(pool, path=POST + sid, body=_receipt(s, sid))[0] == 409
    assert s.q("SELECT status FROM submissions") == [("queued",)]
    assert request(pool, path=GET + "?tasks=" + e.TASK)[0] == 200


def test_inventory_never_reassigns_even_across_silence(pool):
    s = pool.s
    for i in range(4):
        queue(pool, f"s{i}")
    for i in range(3):
        assert request(pool, i)[0] == 200
    ack(pool, 2, "s2", _receipt(s, "s2"))
    before = s.q("SELECT contract FROM node_tasks WHERE task=?", (e.TASK,))
    for lane, held in ((0, ["s0", "s1", "s2"]), (1, []), (2, ["s1"]), (3, [])):
        status, obj = request(pool, lane, HELLO, {
            "held": held, "tasks": {e.TASK: {"version": 7}}, "accepting": True,
        })
        assert status == 200 and obj == {"ok": True, "versions": {e.TASK: 7}}
    for body in ({"held": None}, {"held": [False]}, {"held": [], "tasks": {e.TASK: {}}}):
        assert request(pool, path=HELLO, body=body)[0] == 409
    assert s.q("SELECT contract FROM node_tasks WHERE task=?", (e.TASK,)) == before
    s.q("UPDATE nodes SET last_seen=0")
    assert sealed_launcher.reclaim(s) == 0
    assert request(pool, 0)[0] == request(pool, 1)[0] == 204
    assert request(pool, 4)[1]["submission_id"] == "s3"
    assert s.q("SELECT count(*) FROM submissions WHERE status='assigned'") == [(3,)]


def test_exclusive_final_preserves_test_gate_and_never_releases_to_agent(pool, monkeypatch):
    s = pool.s
    # Keep a real final-only field in the generated contract.
    schema = dict(id=e.TASK, version=7, key=["cell_key"],
                  inputs=[dict(name="cell_key", type="string")],
                  outputs=[dict(name="expression", type="vector", length=59)],
                  metrics=[dict(name="cell_rank_r"), dict(name="cell_mae"),
                           dict(name="panel", type="int", final_only=True)],
                  headline="cell_rank_r", split=dict(by_column="partition", final_evaluations=20))
    monkeypatch.setattr(enable_once, "CONTRACT", lanes.digest(schema))
    s.q("UPDATE node_tasks SET contract=? WHERE task=?", (json.dumps(schema), e.TASK))
    token = s.add_agent("runner")
    sid = submit(pool.url, pool.blobs, token, "tag", e.TASK)
    assert request(pool, 3)[1]["submission_id"] == sid
    fid = s.request_final(sid)
    waiting = queue(pool, "queued")
    for lane in range(5):
        assert request(pool, lane) == (204, None)
    original = _receipt(s, sid)
    extra = dict(original, metrics=dict(original["metrics"], panel=9))
    assert request(pool, 3, POST + sid, extra)[0] == 409
    ack(pool, 3, sid, original)
    assert request(pool, 3)[0] == 204
    claim = request(pool, 0)[1]
    assert (claim["submission_id"], claim["split"]) == (fid, "test")
    for lane in range(5):
        assert request(pool, lane)[0] == 204
    valid = dict(extra, split="test", run_id=fid)
    for bad in (extra, dict(valid, metrics=original["metrics"]), dict(valid, split="validation"),
                dict(valid, metrics=dict(valid["metrics"], panel=True)),
                dict(valid, metrics=dict(valid["metrics"], cell_rank_r=0.3333)),
                dict(valid, metrics=dict(valid["metrics"], unknown=1))):
        assert request(pool, 0, POST + fid, bad)[0] == 409
    assert request(pool, 4, POST + fid, valid)[0] == 409
    ack(pool, 0, fid, valid)
    ack(pool, 0, fid, valid)
    assert _req(pool.url, "/v1/submissions/" + fid, token)[0] == 404
    assert _req(pool.url, "/v1/submissions/" + sid, token)[1]["result"] == original
    assert s.agent_submissions("runner")[0]["result"]["datasets"][e.TASK] == original
    assert json.loads(s.q("SELECT result FROM submissions WHERE id=?", (fid,), one=True)[0]) == valid
    assert request(pool, 1)[1]["submission_id"] == waiting


def test_baselines_score_and_test_only_on_empty_lane_zero(pool):
    s = pool.s
    first = queue(pool, "v0")
    assert request(pool, 3)[1]["submission_id"] == first
    exclusive = [
        queue(pool, "s1", agent="he/run:score"),
        queue(pool, "s2", agent="he/run/child:score"),
        queue(pool, "s3", agent="baseline", kind="baseline"),
        queue(pool, "s4", agent="test", split="test"),
    ]
    later = queue(pool, "s5")
    assert all(request(pool, i)[0] == 204 for i in range(5))
    ack(pool, 3, first, _receipt(s, first))
    for sid in exclusive:
        assert all(request(pool, i)[0] == 204 for i in range(1, 5))
        job = request(pool)[1]
        assert job["submission_id"] == sid
        assert all(request(pool, i)[0] == 204 for i in range(5))
        result = _receipt(s, sid)
        if job["split"] == "test":
            result = dict(run_id=sid, task=e.TASK, status="error",
                          error=EvalError("final_quota_exceeded").public())
        ack(pool, 0, sid, result)
    assert request(pool, 4)[1]["submission_id"] == later


def test_drain_one_slot_and_reserved_work(pool):
    s = pool.s
    pool.cfg = _config(slots=1)
    s.set_setting(lanes.SETTING, pool.cfg)
    first, second = queue(pool, "a"), queue(pool, "b")
    s.q("INSERT INTO submissions(id,task,agent,created,status,manifest_id,kind) "
        "VALUES('reserved',?,?,0,'queued',?,'baseline')",
        (e.TASK, enable_once.PREFIX + enable_once.MANIFEST, enable_once.MANIFEST))
    for key in (enable_once.LEASE, cut.NODE + e.NODE, cut.TASK + e.TASK, cut.UPLOAD, cut.NOTIFIED):
        s.set_setting(key, None)  # the key alone interlocks, even if malformed
        assert request(pool) == (204, None)
        s.q("DELETE FROM settings WHERE key=?", (key,))
    assert request(pool, headers={lanes.LANE: "1"})[0] == 409
    assert request(pool)[1]["submission_id"] == first
    assert request(pool) == (204, None)
    e.set_mode(s, "pause")
    ack(pool, 0, first, _receipt(s, first, None))
    assert request(pool) == (204, None)
    e.set_mode(s, "activate")
    assert request(pool)[1]["submission_id"] == second
    cut.begin(s, tasks=[e.TASK], nodes=[e.NODE])
    ack(pool, 0, second, dict(run_id=second, status="error",
                              error=EvalError("infra_error").public(), counted=False))
    assert request(pool) == (204, None)
    assert s.q("SELECT id FROM submissions WHERE status='queued'") == [("reserved",)]
    assert s.q("SELECT count(*) FROM enable_lane_claims") == [(2,)]


def test_sign_failure_identical_poll_retry_and_other_lane_progress(pool, monkeypatch):
    s = pool.s
    ids = [queue(pool, f"v{i}") for i in range(3)]
    original = engine.sign_all
    enter, go = threading.Event(), threading.Event()

    def delayed(*args):
        enter.set()
        assert go.wait(10)
        return original(*args)

    def failed(*args):
        raise OSError("private diagnostic")

    monkeypatch.setattr(engine, "sign_all", failed)
    poll = "f" * 32
    code, error = request(pool, poll=poll)
    assert code == 503 and "private" not in str(error)
    assert s.q("SELECT sid,handed FROM enable_lane_claims") == [(ids[0], 0)]
    assert request(pool)[0] == 204
    assert request(pool, path=POST + ids[0], body=_receipt(s, ids[0]))[0] == 409
    monkeypatch.setattr(engine, "sign_all", delayed)
    with ThreadPoolExecutor(1) as worker:
        future = worker.submit(request, pool, poll=poll)
        try:
            assert enter.wait(4)
            monkeypatch.setattr(engine, "sign_all", original)
            # Slow signer cannot stall unrelated lanes or win a second handout.
            assert request(pool, 1)[1]["submission_id"] == ids[1]
            assert request(pool, poll=poll)[1]["submission_id"] == ids[0]
            ack(pool, 0, ids[0], _receipt(s, ids[0]))
            assert request(pool)[1]["submission_id"] == ids[2]
        finally:
            go.set()
        assert future.result() == (204, None)


def test_disconnect_after_handoff_and_result_commit(pool, monkeypatch):
    s = pool.s
    first, second = queue(pool, "v0"), queue(pool, "v1")
    original = pool.handler._send

    def disconnect(self, code, *args, **kwargs):
        if code != 200:
            return original(self, code, *args, **kwargs)
        # Simulate a socket loss without making assumptions about how much
        # the caller read. The Hub must already have committed its decision.
        self.close_connection = True

    poll = "8" * 32
    with monkeypatch.context() as m:
        m.setattr(pool.handler, "_send", disconnect)
        with pytest.raises(http.client.RemoteDisconnected):
            request(pool, poll=poll)
    assert request(pool, poll=poll) == (204, None)
    assert request(pool) == (204, None)
    assert s.q("SELECT sid,handed,receipt FROM enable_lane_claims") == [(first, 1, None)]
    body = _receipt(s, first)
    with monkeypatch.context() as m:
        m.setattr(pool.handler, "_send", disconnect)
        with pytest.raises(http.client.RemoteDisconnected):
            request(pool, path=POST + first, body=body)
    assert s.q("SELECT sid,receipt FROM enable_lane_claims") == [(first, lanes.digest(body))]
    assert request(pool)[1]["submission_id"] == second
    ack(pool, 0, first, body)


def test_stale_boot_wrong_digest_and_unbound_claims_cannot_post(pool):
    s = pool.s
    sid = queue(pool, "s0")
    assert request(pool)[0] == 200
    body = _receipt(s, sid)
    for bad in (dict(pool.cfg, source="4" * 40), dict(pool.cfg, seed_generation="222"),
                dict(pool.cfg, boots=list(reversed(pool.cfg["boots"])))):
        s.set_setting(lanes.SETTING, bad)
        assert request(pool, path=POST + sid, body=body)[0] == 409
        assert request(pool, 2)[0] == 409
    s.set_setting(lanes.SETTING, pool.cfg)
    s.q("UPDATE submissions SET agent='other' WHERE id=?", (sid,))
    assert request(pool, path=POST + sid, body=body)[0] == 409
    s.q("UPDATE submissions SET agent='synthetic' WHERE id=?", (sid,))
    ack(pool, 0, sid, body)
    unbound = queue(pool, "s1")
    s.q("UPDATE submissions SET status='assigned',node_id=?,assigned=5 WHERE id=?", (e.NODE, unbound))
    assert request(pool, path=POST + unbound, body=_receipt(s, unbound))[0] == 409
    assert request(pool, 1)[0] == 409
    assert s.q("SELECT count(*) FROM submissions WHERE status='done'") == [(1,)]


def test_no_recovery_via_broken_generation_or_configuration(pool):
    s = pool.s
    sid = queue(pool, "v0")
    assert request(pool)[0] == 200
    gen = cut.GENERATION + e.NODE
    body = _receipt(s, sid)
    for bad in ("null", "false", "[]", "{", '"BAD"'):
        s.q("UPDATE settings SET value=? WHERE key=?", (bad, gen))
        assert request(pool)[0] == 409
        assert request(pool, path=POST + sid, body=body)[0] == 409
    s.q("DELETE FROM settings WHERE key=?", (gen,))
    assert request(pool, drop=(cut.HEADER,))[0] == 409
    s.q("UPDATE nodes SET last_seen=0")
    assert sealed_launcher.reclaim(s) == 0
    s.set_setting(gen, pool.cfg["generation"])
    duplicate = '{"slots":1,' + json.dumps(pool.cfg)[1:]
    s.q("UPDATE settings SET value=? WHERE key=?", (duplicate, lanes.SETTING))
    assert request(pool, 3)[0] == 409
    s.set_setting(lanes.SETTING, pool.cfg)
    ack(pool, 0, sid, body)
    s.q("DELETE FROM settings WHERE key=?", (lanes.SETTING,))
    assert request(pool, drop=lanes.HEADERS)[0] == 409
    assert request(pool, path=POST + sid, body=body,
                   drop=(lanes.LANE, lanes.BOOT, lanes.CONFIG))[0] == 409


def test_reject_ambiguous_wire_objects_and_atomically_publish_one_reply(pool):
    s = pool.s
    sid = queue(pool, "s")
    assert request(pool)[0] == 200
    first, second = _receipt(s, sid), _receipt(s, sid, 0.375)
    duplicate = b'{"status":"error",' + json.dumps(first).encode()[1:]
    for bad in ([], b"{", duplicate, dict(first, counted=1), dict(first, improved=1),
                _receipt(s, sid, float("nan")), _receipt(s, sid, float("inf")),
                dict(first, metrics={"cell_mae": True, "cell_rank_r": 0.25}),
                dict(first, status="error", diagnostics="unreleased"), dict(first, node="stale")):
        assert request(pool, path=POST + sid, body=bad)[0] == 409
    for header in (("Content-Length", "0"), ("Transfer-Encoding", "chunked")):
        assert request(pool, path=POST + sid, body=first, extra=(header,))[0] == 409
    assert s.q("SELECT status,result FROM submissions") == [("assigned", None)]
    with ThreadPoolExecutor(4) as workers:
        replies = list(workers.map(lambda value: request(pool, path=POST + sid, body=value),
                                   [first, second] * 2))
    assert sorted(r[0] for r in replies) == [200, 200, 409, 409]
    stored = json.loads(s.q("SELECT result FROM submissions", one=True)[0])
    for payload, (code, _) in zip([first, second] * 2, replies):
        assert code == (200 if payload == stored else 409)
    ack(pool, 0, sid, stored)


def test_signer_pause_retries_original_binding_and_preserves_legacy_peer(pool, monkeypatch):
    s = pool.s
    _serve_tasks(s, "peer")
    unrelated = submit(pool.url, pool.blobs, s.add_agent("other"), "fixture", "peer")
    sid = queue(pool, "s0")
    poll = "9" * 32
    original = engine.sign_all

    def pause(*args):
        e.set_mode(s, "pause")
        return original(*args)

    with monkeypatch.context() as m:
        m.setattr(engine, "sign_all", pause)
        assert request(pool, poll=poll)[0] == 503
    assert request(pool, poll=poll)[0] == 503
    assert request(pool, 1)[0] == 204
    assert _req(pool.url, GET, NODE_SECRET)[1]["submission_id"] == unrelated
    assert _req(pool.url, POST + unrelated, NODE_SECRET, {"status": "error"}) == (200, {"ok": True})
    e.set_mode(s, "activate")
    assert request(pool)[0] == 204
    assert request(pool, poll=poll)[1]["submission_id"] == sid
    assert s.q("SELECT sid,poll,handed FROM enable_lane_claims") == [(sid, poll, 1)]


def test_claim_and_result_failures_roll_back_together(pool):
    s = pool.s
    sid = queue(pool, "s")
    s.q("CREATE TRIGGER fail_insert BEFORE INSERT ON enable_lane_claims BEGIN SELECT RAISE(IGNORE); END")
    assert request(pool)[0] == 409
    assert s.q("SELECT status,node_id,assigned FROM submissions") == [("queued", None, None)]
    assert not s.q("SELECT * FROM enable_lane_claims")
    s.q("DROP TRIGGER fail_insert")
    assert request(pool)[0] == 200
    body = _receipt(s, sid)
    s.q("CREATE TRIGGER fail_ack AFTER UPDATE OF receipt ON enable_lane_claims "
        "BEGIN UPDATE enable_lane_claims SET receipt='lost'; END")
    assert request(pool, path=POST + sid, body=body)[0] == 409
    assert s.q("SELECT status,result FROM submissions") == [("assigned", None)]
    assert s.q("SELECT receipt FROM enable_lane_claims") == [(None,)]
    s.q("DROP TRIGGER fail_ack")
    ack(pool, 0, sid, body)


def test_fair_turns_even_for_five_polls_at_same_instant(pool, monkeypatch):
    s = pool.s
    for who in ("a", "b", "c"):
        for i in range(4):
            queue(pool, f"{who}{i}", agent=who)
    # The pure SQL clock is tied; one poll is not five distinct turns.
    monkeypatch.setattr(engine, "time", SimpleNamespace(time=lambda: 86400.0))
    assigned = []
    for n in (5, 5, 2):
        wave = [request(pool, i)[1]["submission_id"] for i in range(n)]
        assigned.extend(wave)
        for lane in reversed(range(n)):
            ack(pool, lane, wave[lane], _receipt(s, wave[lane]))
    assert assigned == [f"{who}{i}" for i in range(4) for who in ("a", "b", "c")]
    assert s.q("SELECT DISTINCT assigned FROM submissions") == [(86400.0,)]


def test_malformed_submitter_never_bypasses_exclusivity(pool):
    s = pool.s
    malformed = queue(pool, "bad", agent="name\x00:score")
    good = queue(pool, "good")
    assert request(pool, 3)[1]["submission_id"] == good
    assert request(pool, 1)[0] == 204
    assert s.q("SELECT status FROM submissions WHERE id=?", (malformed,)) == [("queued",)]


def test_all_pool_requests_bind_the_whole_config_before_liveness(pool):
    s = pool.s
    sid = queue(pool, "s")
    assert request(pool, 2)[0] == 200
    body = _receipt(s, sid)
    node_stamp = "SELECT last_seen FROM nodes WHERE id=?"
    marker = s.q(node_stamp, (e.NODE,))
    for path, payload in ((HELLO, {"held": []}), (POST + sid, body)):
        for key in (cut.HEADER, lanes.BOOT, lanes.LANE, lanes.CONFIG):
            assert request(pool, 2, path, payload, drop=(key,))[0] == 409
            assert request(pool, 2, path, payload, extra=((key, "0"),))[0] == 409
        for altered in (dict(pool.cfg, slots=1, boots=pool.cfg["boots"][:1]),
                        dict(pool.cfg, digest="sha256:" + "1"*64),
                        dict(pool.cfg, source="2"*40),
                        dict(pool.cfg, seed_generation="4"),
                        dict(pool.cfg, seed_sha256="3"*64)):
            wrong = {lanes.CONFIG: lanes.digest(altered)}
            assert request(pool, 2, path, payload, headers=wrong)[0] == 409
    assert s.q(node_stamp, (e.NODE,)) == marker
    assert s.q("SELECT count(*) FROM enable_lane_hello") == [(0,)]
    assert s.q("SELECT receipt FROM enable_lane_claims") == [(None,)]
    ack(pool, 2, sid, body)


def test_replayed_done_sid_is_never_handed_out_again(pool):
    s = pool.s
    prior = queue(pool, "s0")
    assert request(pool)[0] == 200
    ack(pool, 0, prior, _receipt(s, prior))
    s.q("UPDATE submissions SET status='queued',node_id=NULL,assigned=NULL,result=NULL")
    assert request(pool, 2)[0] == 204
    with s.tx() as db:
        assert not lanes.reconciled(db)


def test_active_without_enrollment_or_network_fails_closed(pool):
    s = pool.s
    queue(pool, "a")
    for key in ("sealed_network", e.HISTORY, "sealed_isolation:" + e.NODE):
        saved = s.setting(key)
        s.set_setting(key, None)
        assert request(pool)[0] == 409
        s.set_setting(key, saved)
    s.q("UPDATE enrollments SET version=6")
    assert request(pool)[0] == 409
    s.q("UPDATE enrollments SET version=7")
    s.q("INSERT INTO node_tasks (task,node_id) VALUES (?,'node_1')", (e.TASK,))
    assert request(pool)[0] == 409
    assert _req(pool.url, GET, NODE_SECRET)[0] == 204
    assert s.q("SELECT status FROM submissions") == [("queued",)]


def test_no_legacy_peer_result_after_lost_generation(pool):
    s = pool.s
    sid = queue(pool, "v0")
    assert request(pool)[0] == 200
    body = _receipt(s, sid)
    _serve_tasks(s, e.TASK)
    for key in (cut.GENERATION + e.NODE, lanes.SETTING):
        s.q("DELETE FROM settings WHERE key=?", (key,))
        assert _req(pool.url, POST + sid, NODE_SECRET, body)[0] == 409
        assert s.q("SELECT status,node_id,result FROM submissions") == [("assigned", e.NODE, None)]
        assert s.q("SELECT receipt FROM enable_lane_claims") == [(None,)]


def test_late_heartbeat_cannot_restore_expired_acceptance(pool):
    cfg = pool.cfg
    with pool.s.tx() as db:
        for index, seen, ready in ((0, 1, True), (1, 500, False), (2, 10, False)):
            route = lanes.Route(cfg["generation"], index, cfg["boots"][index], None, lanes.digest(cfg))
            lanes.hello(db, route, {"held": [], "accepting": ready}, seen, 150)
            assert db.execute("SELECT accepting FROM nodes WHERE id=?", (e.NODE,)).fetchone() == (
                int(index == 0),)



def test_ignored_handout_marker_does_not_publish_even_on_retry(pool):
    s = pool.s
    sid = queue(pool, "first")
    token = "9" * 32
    s.q("CREATE TRIGGER revert_handout AFTER UPDATE OF handed ON enable_lane_claims "
        "BEGIN UPDATE enable_lane_claims SET handed=0 WHERE sid=NEW.sid; END")
    assert request(pool, poll=token)[0] == 409
    assert s.q("SELECT sid,handed,receipt FROM enable_lane_claims") == [(sid, 0, None)]
    assert request(pool)[0] == 204
    assert request(pool, path=POST + sid, body=_receipt(s, sid))[0] == 409
    s.q("DROP TRIGGER revert_handout")
    assert request(pool, poll=token)[1]["submission_id"] == sid
    assert request(pool, poll=token)[0] == 204


def test_duplicate_enrollment_and_ambiguous_task_filter_cannot_dispatch(pool):
    s = pool.s
    sid = queue(pool, "first")
    for query in ("?tasks", "?tasks=&tasks=" + e.TASK, "?bundle_id&tasks=" + e.TASK):
        assert request(pool, path=GET + query)[0] == 204
    s.q("UPDATE enrollments SET files=?", ('{"score.py":"stale","score.py":"fixture"}',))
    assert request(pool)[0] == 409
    assert s.q("SELECT id,status FROM submissions") == [(sid, "queued")]


def test_same_time_refusal_is_not_an_accepting_lane(pool):
    cfg = pool.cfg
    route = lanes.Route(cfg["generation"], 1, cfg["boots"][1], None, lanes.digest(cfg))
    with pool.s.tx() as db:
        for at, accepting, expected in ((1, True, 1), (1, False, 0), (1, True, 0), (2, True, 1)):
            lanes.hello(db, route, {"held": [], "accepting": accepting}, at, 120)
            assert db.execute("SELECT accepting FROM nodes WHERE id=?", (e.NODE,)).fetchone() == (expected,)


def test_204_reports_busy_before_provider_reserve_and_through_exclusive_drain(pool, monkeypatch):
    s = pool.s
    assert request(pool, busy=False) == (204, None)
    first = queue(pool, "v0")
    assert request(pool, path=GET + "?tasks=other", busy=True) == (204, None)
    # The Hub has committed, but the provider has never seen this SID.
    ready, go = threading.Event(), threading.Event()
    original = engine.sign_all

    def signing(*args, **kw):
        ready.set()
        assert go.wait(10)
        return original(*args, **kw)

    monkeypatch.setattr(engine, "sign_all", signing)
    with ThreadPoolExecutor(1) as workers:
        answer = workers.submit(request, pool, 2)
        try:
            assert ready.wait(10)
            assert request(pool, 0, busy=True) == (204, None)
        finally:
            go.set()
        assert answer.result()[1]["submission_id"] == first
    assert request(pool, 0, busy=True) == (204, None)
    final = queue(pool, "v1", agent="he:score")
    assert request(pool, 0, busy=True) == (204, None)
    ack(pool, 2, first, _receipt(s, first))
    assert request(pool, 2, busy=True) == (204, None)
    assert request(pool, 0)[1]["submission_id"] == final
    assert request(pool, 1, busy=True) == (204, None)
    ack(pool, 0, final, _receipt(s, final))
    _serve_tasks(s, "unrelated")
    token = s.add_agent("peer")
    submit(pool.url, pool.blobs, token, "other", "unrelated")
    assert request(pool, 0, busy=False) == (204, None)


def test_busy_allows_proven_cut_only_after_all_claims_and_receipts_settle(pool, monkeypatch):
    from test_enable_pool_release import candidate, install

    # Flush these small loopback replies after the handler returns. Otherwise the
    # client can start the cut while the last poll still holds its shared lock.
    monkeypatch.setattr(pool.handler, "wbufsize", 1 << 20)
    s = pool.s
    first, second = queue(pool, "v0"), queue(pool, "v1")
    assert request(pool, 3)[1]["submission_id"] == first
    ticket = cut.prepare_enable_pool(s)
    assert request(pool, 0, busy=True) == (204, None)
    receipt = _receipt(s, first)
    ack(pool, 3, first, receipt)
    assert request(pool, 0, busy=False) == (204, None)
    late = queue(pool, "v2")
    assert request(pool, 4, busy=False) == (204, None)
    for key in (cut.TASK + e.TASK, cut.NODE + e.NODE, cut.CUT + ticket):
        saved = s.setting(key)
        s.set_setting(key, "e" * 32)
        assert request(pool, 2, busy=True) == (204, None)
        s.set_setting(key, saved)
    s.q("UPDATE enable_lane_claims SET receipt=NULL")
    assert request(pool, 0, busy=True) == (204, None)
    s.q("UPDATE enable_lane_claims SET receipt=?", ("0" * 64,))
    assert request(pool, 0, busy=True) == (204, None)
    s.q("UPDATE enable_lane_claims SET receipt=?", (lanes.digest(receipt),))
    assert request(pool, 0, busy=False) == (204, None)
    assert s.q("SELECT id FROM submissions WHERE status='queued' ORDER BY id") == [(second,), (late,)]
    fallback = candidate(ticket, 1, 8)
    fallback.update(seed_generation=pool.cfg["seed_generation"], seed_sha256=pool.cfg["seed_sha256"])
    install(s, fallback)
    assert request(pool, 0)[0] == 409
    pool.cfg = fallback
    assert request(pool, 0)[1]["submission_id"] == second
    ack(pool, 0, second, _receipt(s, second))
    assert request(pool, 0)[1]["submission_id"] == late
