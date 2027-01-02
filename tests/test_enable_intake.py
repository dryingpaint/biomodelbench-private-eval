"""Real local HTTP requests. All cloud, ledger and scoring inputs are fictional."""
from contextlib import contextmanager
from http.server import ThreadingHTTPServer
from pathlib import Path
import threading
from types import SimpleNamespace
import time

import pytest

from bmb_eval import enable_lanes as lanes, enable_pool, enable_pool_config as pool
from bmb_eval import enable_shared as e, hub as engine, scorer_drain as cut
from test_enable_cutover import switch  # noqa: F401
from test_enable_deferred import event  # noqa: F401
from test_enable_handoff import proof
from test_enable_once_flow import flow, standby, run_once  # noqa: F401
from test_enable_place_once import Fixture
from test_enable_pool_release import candidate, insert, install
from test_enable_process_flow import _process_wave, hub  # noqa: F401
from test_scorer_drain import KEY, setup_enable

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from tools import enable_intake as intake, enable_handoff as h, enable_place_once as place


def _scope(plan):
    now = int(time.time())
    r = h.Request(plan["generation"], pool.canonical(plan), "6"*64, "7"*64, lanes.digest(plan),
                  now, now + 600, (place.ZONES[0],) * 5)
    return place.Scope(r, h.Completion(*proof(r)), e.PROJECT, e.NODE, e.TASK, place.ZONES,
                       "8"*64, h.PROOF, now + 600)


def _drained(ob, *, only_gets=False):
    # A client can return just before its server finishes the bookkeeping.
    with ob._changed:
        assert ob._changed.wait_for(
            lambda: ob._invalid.is_set() or not any(
                not only_gets or not hello for _, hello in ob._pending), timeout=2)


def test_real_five_children_and_passive_held_queue(hub, tmp_path, monkeypatch):  # noqa: F811
    observation = intake.Observation()
    state = SimpleNamespace()

    def bind(base, store, plan):
        hub[4].RequestHandlerClass = observation.handler(base)
        state.scope = _scope(plan)
        observation.begin(state.scope, "1"*32)

    def check(store, plan):
        _drained(observation)
        rows = observation.polls(state.scope, "1"*32)
        assert rows is not None and len({row.poll for row in rows}) == 5
        assert [row.boot for row in rows] == plan["boots"]
        assert all(row.status == 204 and row.busy_headers == ("1",) for row in rows)
        assert [(r.lane, r.hello_at) for r in rows] == store.q(
            "SELECT lane,seen FROM enable_lane_hello ORDER BY lane")
        assert observation.matches(state.scope, "1"*32, rows)
        state.checked = True

    _process_wave(hub, tmp_path, monkeypatch, observe=bind, held=check)
    assert state.checked


@contextmanager
def _server(s, observation):
    with ThreadingHTTPServer(("127.0.0.1", 0), None) as server:
        url = f"http://127.0.0.1:{server.server_address[1]}"
        blobs = engine.DiskBlobs(s.state / "blobs", url)
        base = engine.make_handler(s, blobs, url, Path(__file__).resolve().parents[1], 64)
        server.RequestHandlerClass = observation.handler(base)
        thread = threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True)
        thread.start()
        try:
            yield url
        finally:
            server.shutdown()
            thread.join(2)


def _hello(client, **edits):
    args = dict(tasks={e.TASK: {"version": 7}}, accepting=True, held=[], status={})
    return client.hello(**{**args, **edits})


@pytest.mark.parametrize("fault", [None, "no-attestation", "stale", "revoked", "new-hello"])
def test_one_decision_through_real_http_with_backlog(standby, monkeypatch, fault):  # noqa: F811
    f, s = standby, standby.store
    monkeypatch.setenv("no_proxy", "*")
    monkeypatch.delenv("BMB_SCORER_GENERATION", raising=False)
    for mod in (intake, engine):
        monkeypatch.setattr(mod, "time", f.watcher.time)
    ob = intake.Observation()
    insert(s, "already-started", "assigned")
    insert(s, "behind")
    active = dict(f.initial)
    del active["removed"]
    s.set_setting(intake.enable_once.LAUNCH, active)
    checked = []

    def finish():
        if len(f.samples) == 1:
            with s.tx() as db:
                assert cut.record_result(db, "already-started", e.NODE, {"original": True})
            return "draining"
        s.set_setting(intake.enable_once.LAUNCH, dict(f.initial, removed=f.now))
        return "retired"

    def ready(scope, fence, identities):
        assert Fixture.ready(f, scope, fence, identities)
        assert not s.q("SELECT 1 FROM enable_lane_hello")
        f.clients = [enable_pool.Client(url, KEY, f.config, i) for i in range(5)]
        for client in f.clients:
            client.timeout = 3
            assert _hello(client)["ok"] and client.next() is None and client.busy
        _drained(ob)
        assert ob.polls(scope, fence) is None  # Five first polls do not prove delivery.
        for client in reversed(f.clients):
            assert client.next() is None and client.busy
        _drained(ob)
        assert len(ob.polls(scope, fence)) == 5
        return True

    def corroborate(scope, fence, identities, rows):
        assert f.current(scope, fence) and identities == f.receipts
        assert h.status(s, f.r) == "placing"
        assert len(rows) == 5 and all(row.busy_headers == ("1",) for row in rows)
        assert not s.q("SELECT 1 FROM enable_lane_claims")
        checked.append(rows)
        if fault == "stale":
            f.watcher.time.sleep(30)
        if fault == "revoked":
            f.revoked = True
        if fault == "new-hello":
            f.watcher.time.sleep(1)
            assert _hello(f.clients[1])["ok"]
        return fault != "no-attestation"

    with _server(s, ob) as url:
        f.state, f.ready = finish, ready
        verified = intake.IntakeAuthority(f, ob, corroborate=corroborate)

        def run():
            return flow.wait_once(s, mail=f.mail, window=f.window, control=f.control,
                                  change=f.change, authority=verified, transport=f,
                                  retirement=f.retirement, inbox=f.inbox, outbox=f.outbox)

        if fault is None:
            assert run().receipt_sha256 == f.kit.sha(f.receipt)
        else:
            with pytest.raises(ValueError):
                run()
        assert len(checked) == 1
        assert (h.status(s, f.r) == "completed") == (fault is None)
        assert bool(s.q("SELECT 1 FROM sqlite_master WHERE name=?", (h._BARRIER,))) == bool(fault)
        assert s.q("SELECT id,status FROM submissions ORDER BY id") == [
            ("already-started", "done"), ("behind", "queued"), ("during", "queued"),
            ("parked", "registered"), ("prior", "done")]
        assert not s.q("SELECT 1 FROM enable_lane_claims")


@pytest.fixture
def wave(hub, monkeypatch):  # noqa: F811
    s, url, _, base, server = hub
    monkeypatch.delenv("BMB_SCORER_GENERATION", raising=False)
    monkeypatch.setenv("no_proxy", "*")
    setup_enable(s, monkeypatch)
    plan = dict(candidate(cut.prepare_enable_pool(s)), source=h.SOURCE, digest=h.DIGEST)
    install(s, plan)
    e.set_mode(s, "pause")
    ob = intake.Observation()
    server.RequestHandlerClass = ob.handler(base)
    scope, fence = _scope(plan), "1"*32
    ob.begin(scope, fence)
    clients = [enable_pool.Client(url, KEY, plan, i) for i in range(5)]
    for c in clients:
        c.timeout = 3
    return ob, scope, fence, clients


def _round(clients, ob):
    for client in clients:
        assert client.next() is None
    _drained(ob)


def test_close_is_one_use_and_leaves_normal_service_alone(wave):
    ob, scope, fence, clients = wave
    for client in clients:
        assert _hello(client)["ok"]
    _drained(ob)
    _round(clients, ob)
    _round(clients, ob)
    prior = ob.polls(scope, fence)
    assert ob.matches(scope, fence, prior)
    ob.close()
    assert not ob.matches(scope, fence, prior)
    with pytest.raises(ValueError):
        ob.begin(scope, fence)
    for client in clients:
        assert _hello(client)["ok"] and client.next() is None
    assert not ob._ids and not ob._proof and not ob._hellos


def test_clock_recovery_cannot_reuse_observations(wave, monkeypatch):
    ob, scope, fence, clients = wave
    for client in clients:
        assert _hello(client)["ok"]
    _drained(ob)
    _round(clients, ob)
    _round(clients, ob)
    rows = ob.polls(scope, fence)
    with monkeypatch.context() as patch:
        clock = SimpleNamespace(time=lambda: ob._clock[0] - 1, monotonic=time.monotonic)
        patch.setattr(intake, "time", clock)
        assert not ob.matches(scope, fence, rows)
    assert not ob.matches(scope, fence, rows)
    with pytest.raises(ValueError):
        ob.polls(scope, fence)


def test_exact_old_observation_and_not_invented_polls(wave):
    ob, scope, fence, clients = wave
    for c in clients:
        assert _hello(c)["ok"]
    _drained(ob)
    now = time.time()
    false = tuple(h.Intake(scope.request.ticket, scope.request.manifest_sha256,
                           scope.completion.receipt_sha256, i, c.boot, f"{600+i:032x}",
                           ob._hellos[i][0], now, now, 204, ("0",))
                  for i, c in enumerate(clients))
    assert not ob.matches(scope, fence, false)
    _round(clients, ob)
    assert ob.polls(scope, fence) is None
    _round(clients, ob)
    rows = ob.polls(scope, fence)
    assert ob.matches(scope, fence, rows)
    assert not ob.matches(scope, fence, (rows[0]._replace(poll="c"*32), *rows[1:]))
    assert not ob.matches(scope, fence, (rows[0]._replace(busy_headers=("1",)), *rows[1:]))
    _round(clients, ob)
    assert ob.polls(scope, fence) != rows and ob.matches(scope, fence, rows)
    assert _hello(clients[4])["ok"]
    _drained(ob)
    assert not ob.matches(scope, fence, rows) and ob.polls(scope, fence) is None


@pytest.mark.parametrize("late_failure", [False, True])
def test_hello_thread_descheduled_after_response(wave, monkeypatch, late_failure):
    ob, scope, fence, clients = wave
    signal, finish = threading.Event(), threading.Event()
    complete = ob._end_reply

    def late(route, seen, flags):
        if route.lane == 0 and route.poll is None:
            signal.set()
            if not finish.wait(5) or late_failure:
                raise ValueError
        complete(route, seen, flags)

    monkeypatch.setattr(ob, "_end_reply", late)
    try:
        for c in clients:
            assert _hello(c)["ok"] and c.next() is None
        assert signal.wait(2)
        _drained(ob, only_gets=True)
        for c in clients:
            assert c.next() is None
        assert ob.polls(scope, fence) is None
    finally:
        finish.set()
    _drained(ob)
    if late_failure:
        with pytest.raises(ValueError):
            ob.polls(scope, fence)
    else:
        assert len(ob.polls(scope, fence)) == 5


@pytest.mark.parametrize("fault", [
    "held", "empty-contract", "not-accepting", "status", "wrong-path",
    "reused-poll", "boot-as-poll", "duplicate-header", "unflushed",
])
def test_invalid_or_incomplete_observations_never_count(wave, hub, monkeypatch, fault):  # noqa: F811
    ob, scope, fence, clients = wave
    _, _, _, base, _ = hub
    bad = clients[-1]
    for c in clients[:-1]:
        assert _hello(c)["ok"]
    changes = {
        "held": {"held": ["fixture"]}, "empty-contract": {"tasks": {}},
        "not-accepting": {"accepting": False}, "status": {"status": {"step": "refused"}},
    }
    assert _hello(bad, **changes.get(fault, {}))["ok"]
    _drained(ob)
    if fault == "wrong-path":
        # An unrelated filtered GET can also yield 204. It cannot be evidence.
        monkeypatch.setattr(hub[4].RequestHandlerClass, "_lane_next",
                            _filtered(hub[4].RequestHandlerClass._lane_next))
    if fault == "duplicate-header":
        send = base._send

        def twice(self, code, *args, **kwargs):
            old = self.send_header

            def header(name, value):
                old(name, value)
                if name == lanes.BUSY:
                    old(name, value)

            self.send_header = header
            return send(self, code, *args, **kwargs)

        monkeypatch.setattr(base, "_send", twice)
    if fault == "unflushed":
        # Model an observer failure immediately after the normal server write.
        def fail(*args):
            raise OSError("fixture")

        monkeypatch.setattr(ob, "_end_reply", fail)
    if fault == "reused-poll":
        bad.poll = "d"*32
        assert bad.next() is None
        _drained(ob)
        bad.poll = "d"*32
    if fault == "boot-as-poll":
        bad.poll = bad.boot
    if fault == "duplicate-header":
        with pytest.raises(enable_pool.node.HubError):
            bad.next()
    else:
        assert bad.next() is None
    _drained(ob)
    with pytest.raises(ValueError):
        ob.polls(scope, fence)
    assert not hub[0].q("SELECT 1 FROM enable_lane_claims")


def _filtered(next_call):
    def call(self, query):
        self.path += "?tasks=other"
        return next_call(self, query)

    return call
