"""Real loopback Hub and inert operator callbacks. No provider, model or launch."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import hashlib
import importlib.util
import json
from pathlib import Path
import threading
import time
from types import SimpleNamespace

import pytest

from bmb_eval import enable_pool, enable_pool_config as pool, enable_shared as e
from bmb_eval import scorer_drain as cut, sealed_launcher as vm
from bmb_eval.hub import HubStore
from bmb_eval.node import HubAPI
from test_enable_pool_release import candidate
from test_enable_retention import _receipt
from test_hub_store import NODE_SECRET, _bundle, _req, _serve_tasks, _upload, hub as _hub
from test_scorer_drain import GET, KEY, setup_enable, submit

hub = _hub
spec = importlib.util.spec_from_file_location(
    "enable_handoff", Path(__file__).resolve().parents[1] / "tools" / "enable_handoff.py"
)
op = importlib.util.module_from_spec(spec)
spec.loader.exec_module(op)
ZONES = tuple(vm.PLACES[i % 3][0] for i in range(5))


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def proof(r, **changes):
    # Independent wire encoding. This fictional hash does not authenticate anyone.
    body = dict(schema="enable-owner-swap/v1", generation=r.ticket,
                hub_fingerprint=r.fingerprint, manifest_sha256=r.manifest_sha256,
                review_sha256=r.review_sha256, image_digest=json.loads(r.config)["digest"],
                object_generation="9007199254740999", verified_at=r.armed_at)
    body.update(changes)
    raw = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    return op.Completion(body["object_generation"], body["verified_at"], sha(raw))


def inputs(s, slots=5, *, ticket=None):
    ticket = ticket or cut.prepare_enable_pool(s)
    cfg = dict(candidate(ticket, slots), source=op.SOURCE, digest=op.DIGEST)
    return dict(ticket=ticket, config=cfg, fingerprint=cut.enable_pool_fingerprint(s, ticket, cfg),
                review_sha256="6"*64, manifest_sha256=sha(pool.canonical(cfg).encode()),
                expires_at=int(time.time()) + 600, zones=list(ZONES))


def stage(s, r):
    return op.status(s, r)


def held(s):
    return bool(s.q("SELECT 1 FROM sqlite_master WHERE type='trigger' "
                    "AND name='enable_handoff_pending_v1'"))


def ready(s, r):
    for lane in range(5):
        s.q("INSERT INTO enable_lane_hello VALUES (?,?,?,1)",
            (lane, r.manifest_sha256, op.time.time()))
    return tuple(json.loads(r.config)["boots"])


def fake_polls(module, store, request, completion):
    """Synthetic only. The real operator must observe successful worker GETs."""
    boots = json.loads(request.config)["boots"]
    now = module.time.time()
    return tuple(module.Intake(request.ticket, request.manifest_sha256,
                               completion.receipt_sha256, i, boots[i], f"{600 + i:032x}",
                               seen, now, now, 204, (str(i % 2),))
                 for i, seen in store.q("SELECT lane,seen FROM enable_lane_hello ORDER BY lane")
                 if 0 <= i < 5)


def callbacks(s, **overrides):
    # Do not supply any of these synthetic doubles to a real operator.
    return dict(dict(zones=ZONES, poll_completion=proof, verify_current=lambda *args: True,
                     initial_polls=lambda r, c: fake_polls(op, s, r, c),
                     still_authorized=lambda *args: True,
                     place_once=lambda r, c, plan: ready(s, r)), **overrides)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("unexpected operator side effect")

    monkeypatch.delenv("BMB_SCORER_GENERATION", raising=False)
    for name in ("_call", "_token", "_project", "launch"):
        monkeypatch.setattr(vm, name, forbidden)


@pytest.fixture
def s(tmp_path, monkeypatch):
    store = HubStore(tmp_path)
    setup_enable(store, monkeypatch)
    return store


def test_initial_kit_never_accepts_a_renewal_when_repinned(s, monkeypatch):
    # The original constants implicitly exclude a parent. A successor image
    # can renew, but its first placement must still be parentless.
    monkeypatch.setattr(op, "SOURCE", "7" * 40)
    monkeypatch.setattr(op, "DIGEST", "sha256:" + "9" * 64)
    request = op.arm(s, **inputs(s))
    cfg = dict(op._validate(request), parent_sha256="8" * 64)
    manifest = pool.canonical(cfg)
    bound = request._replace(config=manifest, manifest_sha256=sha(manifest.encode()))
    with pytest.raises(ValueError):
        op._validate(bound)
    assert stage(s, request) == "armed"


@pytest.mark.parametrize("phase", ["armed", "polling", "releasing"])
def test_guided_ticket_cannot_use_bare_pool_release(s, phase):
    plan = inputs(s)
    request = op.arm(s, **plan)
    if phase != "armed":
        with s.tx() as db:
            op._advance(db, request, "armed", "polling")
            if phase == "releasing":
                op._advance(db, request, "polling", "releasing", proof(request))
    with pytest.raises(ValueError):
        cut.release_enable_pool(s, request.ticket, plan["config"],
                                verify_retirement_and_readiness=lambda *_: True)
    assert op.status(s, request) == phase and cut.is_held(s, e.NODE)
    assert s.setting(cut.POOL) is None and not held(s)


def test_lost_progress_never_turns_guided_ticket_into_an_ordinary_cut(s):
    plan = inputs(s)
    r = op.arm(s, **plan)
    s.q("DELETE FROM settings WHERE key=?", (op._key(r),))
    with pytest.raises(ValueError):
        cut.release_enable_pool(s, r.ticket, plan["config"],
                                verify_retirement_and_readiness=lambda *_: True)
    assert cut.is_held(s, e.NODE) and s.setting(cut.POOL) is None
    with pytest.raises(ValueError):
        op.arm(s, **plan)


@pytest.mark.parametrize("phase", ["armed", "release", "ready"])
def test_missing_intent_refuses_handoff_and_retains_queue(s, phase):
    plan = inputs(s)
    r = op.arm(s, **plan)

    def lose_pin():
        s.q("DELETE FROM settings WHERE key=?", (cut.HANDOFF_PIN + r.ticket,))

    def verify(_r, _c, at):
        if at == phase:
            lose_pin()
        return True

    if phase == "armed":
        lose_pin()
    with pytest.raises(ValueError):
        op.run(s, r, **callbacks(s, verify_current=verify))
    assert cut.is_held(s, e.NODE) or held(s)
    assert not s.q("SELECT 1 FROM enable_lane_claims")


@pytest.mark.parametrize("key", [cut.HANDOFF, cut.HANDOFF_PIN])
@pytest.mark.parametrize("at,prior", [("placing", "released"), ("completed", "placing")])
def test_completion_commit_requires_both_records(s, key, at, prior):
    r = op.arm(s, **inputs(s))
    s.q("CREATE TRIGGER simulate_completion_loss AFTER UPDATE ON settings "
        f"WHEN NEW.key='{op._key(r)}' AND json_extract(NEW.value,'$[1]')='{at}' "
        f"BEGIN DELETE FROM settings WHERE key='{key + r.ticket}'; END")
    calls = []

    def place(r, c, plan):
        calls.append(r.ticket)
        return ready(s, r)

    with pytest.raises(ValueError):
        op.run(s, r, **callbacks(s, place_once=place))
    assert held(s) and stage(s, r) == prior
    assert calls == ([] if at == "placing" else [r.ticket])
    assert not s.q("SELECT 1 FROM enable_lane_claims")


def test_same_client_queue_before_during_and_after_dispatch(hub, monkeypatch):
    store, url, blobs, _ = hub
    setup_enable(store, monkeypatch)
    _serve_tasks(store, "peer")
    token = store.add_agent("same", evaluations=30)
    # A real legacy hello stores an explicit empty reason; pool hellos clear it.
    legacy = HubAPI(url, KEY)
    assert legacy.hello({}, True, [])["ok"] is True
    running = submit(url, blobs, token, "inflight", e.TASK)
    assert legacy.next()["submission_id"] == running
    old = submit(url, blobs, token, "before", e.TASK)
    ticket = cut.prepare_enable_pool(store)
    config = dict(candidate(ticket), source=op.SOURCE, digest=op.DIGEST)
    with pytest.raises(ValueError):
        op.arm(store, ticket, config, fingerprint="a"*64, review_sha256="b"*64,
               manifest_sha256=sha(pool.canonical(config).encode()), zones=ZONES,
               expires_at=int(time.time()) + 600)
    legacy.result(running, _receipt(store, running))
    args = inputs(store, ticket=ticket)
    r = op.arm(store, **args)
    calls, gates, ids = [], [], [old]
    workers = [enable_pool.Client(url, KEY, args["config"], lane) for lane in range(5)]

    def poll(req):
        assert req == r and not held(store) and cut.is_held(store, e.NODE)
        calls.append("poll")
        if calls == ["poll"]:
            ids.append(submit(url, blobs, token, "draining", e.TASK))
            return None
        return proof(req)

    def verify(req, c, phase):
        assert req == r and c == proof(r)
        with store.tx():  # independently checked, no write lock held here
            pass
        gates.append(phase)
        if phase == "release":
            assert store.setting(cut.POOL) is None
            ids.append(submit(url, blobs, token, "verifying", e.TASK))
        if phase == "ready":
            assert all(worker.next() is None and worker.busy for worker in workers)
        return True

    def place(req, c, plan):
        calls.append("place")
        assert req == r and c == proof(r) and held(store)
        assert [item["lane"] for item in plan] == list(range(5))
        assert tuple(item["zone"] for item in plan) == ZONES
        assert store.setting(cut.POOL) == args["config"]
        assert cut.generation(store, e.NODE) == r.ticket
        ids.append(submit(url, blobs, token, "placing", e.TASK))
        peer = submit(url, blobs, token, "peer", "peer")
        assert _req(url, GET, NODE_SECRET)[1]["submission_id"] == peer
        assert _req(url, GET, KEY)[0] == 409
        for worker in workers:
            assert worker.hello({}, True, [])["ok"] is True
            assert worker.next() is None and worker.busy
        assert not store.q("SELECT sid FROM enable_lane_claims")
        return tuple(worker.boot for worker in workers)

    monkeypatch.setattr(op, "time", SimpleNamespace(time=time.time, monotonic=time.monotonic,
                                                    sleep=lambda _: None))
    kw = callbacks(store, poll_completion=poll, verify_current=verify, place_once=place)
    assert op.run(store, r, **kw) == proof(r)
    assert stage(store, r) == "completed" and not held(store)
    ids.append(submit(url, blobs, token, "after", e.TASK))
    for worker, sid in zip(workers, ids, strict=True):
        assert worker.next()["submission_id"] == sid
        result = _receipt(store, sid)
        worker.result(sid, result)
        assert _req(url, "/v1/submissions/" + sid, token)[1]["result"] == result
    assert _req(url, "/v1/submissions/" + running, token)[1]["result"] == _receipt(store, running)
    assert store.budget("same") == (30, 7)
    with pytest.raises(ValueError):
        op.run(store, r, **kw)
    assert gates == ["completion", "release", "placement", "ready"]
    assert calls == ["poll", "poll", "place"]


@pytest.mark.parametrize("bad", [
    dict(review_sha256="0" * 64), dict(review_sha256="a" * 63),
    dict(manifest_sha256="c" * 64), dict(fingerprint="a" * 64), dict(expires_at=True),
    dict(expires_at=0), dict(expires_at=2**62), dict(zones=ZONES[:4]),
    dict(zones=ZONES + ("other",)), dict(zones=["invalid"] * 5), dict(zones=None),
])
def test_arm_requires_exact_reviewed_pins(s, bad):
    args = inputs(s)
    prior = s.q("SELECT * FROM settings")
    with pytest.raises(ValueError):
        op.arm(s, **dict(args, **bad))
    assert prior == s.q("SELECT * FROM settings") and not held(s)


@pytest.mark.parametrize("fault", ["source", "image", "seed", "ticket", "boot", "fallback"])
def test_invalid_authority_scope_even_with_fresh_fingerprint(s, fault):
    args = inputs(s, 1 if fault == "fallback" else 5)
    cfg = args["config"]
    if fault == "source":
        cfg["source"] = "1" * 40
    if fault == "image":
        cfg["digest"] = "sha256:" + "4" * 64
    if fault == "seed":
        cfg["seed_sha256"] = "0" * 64
    if fault in ("ticket", "boot"):
        cfg["boots"][0] = args["ticket"] if fault == "ticket" else "0" * 32
    if fault == "ticket":
        # Collision is now refused at the lower-level history gate too.
        with pytest.raises(ValueError, match="Reused Enable identity"):
            cut.enable_pool_fingerprint(s, args["ticket"], cfg)
        with pytest.raises(ValueError):
            op.arm(s, **args)
        assert cut.is_held(s, e.NODE)
        return
    args.update(fingerprint=cut.enable_pool_fingerprint(s, args["ticket"], cfg),
                manifest_sha256=sha(pool.canonical(cfg).encode()))
    with pytest.raises(ValueError):
        op.arm(s, **args)
    assert cut.is_held(s, e.NODE)


def test_armed_is_inert_and_immutable(s):
    args = inputs(s)
    r = op.arm(s, **args)
    assert stage(s, r) == "armed" and not held(s)
    assert s.setting(cut.POOL) is None and cut.is_held(s, e.NODE)
    with pytest.raises(ValueError):
        op.arm(s, **args)
    with pytest.raises(TypeError):
        op.run(s, r)
    args["config"]["boots"].reverse()
    args["zones"].reverse()
    for field, value in (
        ("review_sha256", "8" * 64), ("fingerprint", "e" * 64),
        ("config", pool.canonical(args["config"])), ("expires_at", r.expires_at - 1),
        ("armed_at", r.armed_at - 1), ("zones", ZONES[::-1]),
    ):
        with pytest.raises(ValueError):
            op.run(s, r._replace(**{field: value}), **callbacks(s, poll_completion=pytest.fail))
    for kwargs in [dict(zones=ZONES[::-1]), dict(verify_current=None), dict(place_once=False),
                   dict(poll_seconds=0), dict(max_polls=True), dict(max_polls=181)]:
        with pytest.raises(ValueError):
            op.run(s, r, **callbacks(s, poll_completion=pytest.fail, **kwargs))
    assert stage(s, r) == "armed" and r.zones == ZONES
    assert op.run(s, r, **callbacks(s)) == proof(r)


@pytest.mark.parametrize("change", [
    dict(schema="other"), dict(generation="e" * 32), dict(manifest_sha256="a" * 64),
    dict(review_sha256="7" * 64), dict(hub_fingerprint="3" * 64),
    dict(image_digest="sha256:" + "f" * 64), dict(unexpected=True),
    dict(object_generation=True), dict(object_generation="00"), dict(object_generation="٠"),
    dict(object_generation="0"), dict(object_generation=str(2**63)),
    dict(verified_at=0), dict(verified_at=True), dict(verified_at=2**63),
])
def test_wrong_receipt_never_reaches_verifier_or_release(s, change):
    r = op.arm(s, **inputs(s))
    with pytest.raises(ValueError):
        op.run(s, r, **callbacks(s, poll_completion=lambda r: proof(r, **change),
                                 verify_current=pytest.fail))
    assert cut.is_held(s, e.NODE) and stage(s, r) == "polling"


@pytest.mark.parametrize("value", [True, 1, False, "", {}, "complete", ("1", 1, "x")])
def test_appearance_or_truthiness_is_not_approval(s, value):
    r = op.arm(s, **inputs(s))
    with pytest.raises(ValueError):
        op.run(s, r, **callbacks(s, poll_completion=lambda _: value, verify_current=pytest.fail))
    assert cut.is_held(s, e.NODE)


@pytest.mark.parametrize("phase", ["completion", "release", "placement", "ready"])
@pytest.mark.parametrize("vote", [False, 1, "yes", None])
def test_independent_approval_required_at_every_boundary(s, phase, vote):
    r = op.arm(s, **inputs(s))
    calls = []

    def verify(req, receipt, step):
        calls.append(step)
        return vote if phase == step else True

    with pytest.raises(ValueError):
        op.run(s, r, **callbacks(s, verify_current=verify))
    assert calls[-1] == phase
    assert cut.is_held(s, e.NODE) == (phase in ("completion", "release"))
    assert held(s) == (phase in ("placement", "ready"))
    with pytest.raises(ValueError):
        op.run(s, r, **callbacks(s, poll_completion=pytest.fail))


class Clock:
    def __init__(self, stamp):
        self.t = stamp
        self.elapsed = 0

    def monotonic(self):
        return self.elapsed

    def time(self):
        return self.t

    def sleep(self, delay):
        self.t += delay
        self.elapsed += delay


@pytest.fixture
def clock(monkeypatch):
    c = Clock(int(time.time()))
    monkeypatch.setattr(op, "time", c)
    return c


def test_only_pending_is_polled_with_a_hard_bound(s, clock):
    r = op.arm(s, **inputs(s))
    polls = []
    with pytest.raises(TimeoutError):
        op.run(s, r, **callbacks(s, poll_completion=polls.append), max_polls=3, poll_seconds=7)
    assert polls == [r] * 3 and clock.elapsed == 14 and cut.is_held(s, e.NODE)
    with pytest.raises(ValueError):
        op.run(HubStore(s.state), r, **callbacks(s, poll_completion=pytest.fail))


@pytest.mark.parametrize("fault", ["old", "future", "pre-arm", "rewind", "monotonic", "late"])
def test_enforce_freshness_with_both_clocks(s, clock, fault):
    r = op.arm(s, **dict(inputs(s), expires_at=clock.t+3500))

    def poll(req):
        if fault == "monotonic":
            clock.elapsed += 901
        elif fault == "old":
            clock.sleep(121)
        elif fault == "rewind":
            clock.t -= 1
        elif fault == "late":
            clock.sleep(900)
            return proof(req, verified_at=clock.t)
        return proof(req, verified_at=r.armed_at + {"future": 5, "pre-arm": -1}.get(fault, 0))

    with pytest.raises(ValueError):
        op.run(s, r, **callbacks(s, poll_completion=poll, verify_current=pytest.fail))
    assert cut.is_held(s, e.NODE)


@pytest.mark.parametrize("seconds,success", [(1400, True), (3600, False)])
def test_long_boot_requires_fresh_readiness_not_reissue(s, clock, seconds, success):
    r = op.arm(s, **dict(inputs(s), expires_at=clock.t+3600))

    def place(request, completion, plan):
        clock.sleep(seconds)
        return ready(s, request)

    if success:
        assert op.run(s, r, **callbacks(s, place_once=place)) == proof(r)
    else:
        with pytest.raises(ValueError):
            op.run(s, r, **callbacks(s, place_once=place))
    assert held(s) is not success


def test_one_consumer_across_hub_handles(s, monkeypatch):
    r = op.arm(s, **inputs(s))
    first, proceed = threading.Event(), threading.Event()
    releases = []
    original = cut.release_enable_pool

    def release(*args, **kwargs):
        releases.append(1)
        return original(*args, **kwargs)

    monkeypatch.setattr(cut, "release_enable_pool", release)

    def poll(req):
        first.set()
        assert proceed.wait(10)
        return proof(req)

    other = HubStore(s.state)
    with ThreadPoolExecutor(2) as pool:
        winner = pool.submit(op.run, s, r, **callbacks(s, poll_completion=poll))
        try:
            assert first.wait(5)
            with pytest.raises(ValueError):
                op.run(other, r, **callbacks(s, poll_completion=pytest.fail))
        finally:
            proceed.set()
        assert winner.result(timeout=10) == proof(r)
    assert releases == [1]


@pytest.mark.parametrize("stage_at_fault", ["released", "completed"])
@pytest.mark.parametrize("fault", ["revoke", "clock"])
def test_last_moment_revocation_rolls_back_atomically(
    s, clock, monkeypatch, stage_at_fault, fault
):
    r = op.arm(s, **inputs(s))
    original = op._advance
    revoked = False

    def advance(db, req, old, new, c=None):
        nonlocal revoked
        original(db, req, old, new, c)
        if new == stage_at_fault:
            if fault == "clock":
                clock.sleep(3600)
            else:
                revoked = True

    monkeypatch.setattr(op, "_advance", advance)
    with pytest.raises(ValueError):
        op.run(s, r, **callbacks(s, still_authorized=lambda *args: not revoked))
    if stage_at_fault == "released":
        assert cut.is_held(s, e.NODE) and not held(s) and not s.setting(cut.POOL)
        assert stage(s, r) == "releasing"
    else:
        assert held(s) and s.setting(cut.POOL) and stage(s, r) == "placing"


def test_expiration_while_waiting_for_sqlite_lock(s, clock, monkeypatch):
    r = op.arm(s, **inputs(s))
    entered, checked, waiting = threading.Event(), threading.Event(), threading.Event()
    other = HubStore(s.state)
    tx = s.tx

    @contextmanager
    def tracked():
        if checked.is_set():
            waiting.set()
        with tx() as db:
            yield db

    monkeypatch.setattr(s, "tx", tracked)

    def verify(req, c, phase):
        if phase == "release":
            entered.set()
            assert checked.wait(10)
        return True

    def delayed_write():
        assert entered.wait(10)
        with other.tx():
            checked.set()
            assert waiting.wait(10)
            clock.sleep(121)

    with ThreadPoolExecutor(1) as pool:
        waiter = pool.submit(delayed_write)
        with pytest.raises(ValueError):
            op.run(s, r, **callbacks(s, verify_current=verify, place_once=pytest.fail))
        waiter.result(timeout=10)
    assert cut.is_held(s, e.NODE) and not held(s) and stage(s, r) == "releasing"


@pytest.mark.parametrize("step", ["poll", "release", "place", "ready"])
def test_lost_response_never_reissues_after_restart(hub, monkeypatch, step):
    store, url, blobs, _ = hub
    setup_enable(store, monkeypatch)
    token = store.add_agent("active")
    sid = submit(url, blobs, token, "queue", e.TASK)
    args = inputs(store)
    r = op.arm(store, **args)
    calls = []

    def lose(stage):
        calls.append(stage)
        if step == stage:
            raise OSError("sensitive response lost")

    def poll(req):
        lose("poll")
        return proof(req)

    original = cut.release_enable_pool

    def release(*args, **kwargs):
        original(*args, **kwargs)
        assert held(store) and store.setting(cut.POOL)
        lose("release")

    def place(req, completion, plan):
        boots = ready(store, req)
        lose("place")
        return boots

    def verify(req, completion, phase):
        if phase == "ready":
            lose("ready")
        return True

    monkeypatch.setattr(cut, "release_enable_pool", release)
    kw = callbacks(store, poll_completion=poll, verify_current=verify, place_once=place)
    with pytest.raises(OSError if step == "release" else ValueError) as error:
        op.run(store, r, **kw)
    if step != "release":
        assert "sensitive" not in str(error.value)
    reopened = HubStore(store.state)
    assert calls == ["poll", "release", "place", "ready"][:len(calls)]
    assert calls[-1] == step
    if step == "poll":
        assert cut.is_held(reopened, e.NODE) and not held(reopened)
    else:
        assert held(reopened) and cut.generation(reopened, e.NODE) == r.ticket
        worker = enable_pool.Client(url, KEY, args["config"], 0)
        assert worker.next() is None and worker.busy
    assert _req(url, "/v1/submissions/" + sid, token)[1]["status"] == "pending"
    assert reopened.q("SELECT status,node_id,assigned FROM submissions WHERE id=?", (sid,)) == [
        ("queued", None, None)
    ]
    assert not reopened.q("SELECT sid FROM enable_lane_claims")
    with pytest.raises(ValueError):
        op.run(reopened, r, **callbacks(store, poll_completion=pytest.fail))


@pytest.mark.parametrize("fault", [
    "unconfirmed", "partial", "duplicate", "swapped", "mutated-plan", "no-hellos",
    "missing", "other", "extra", "stale", "future", "not-ready", "secret", "overlay", "blocked",
])
def test_no_unlock_on_uncertain_placement_or_scope_drift(s, fault):
    r = op.arm(s, **inputs(s))

    def place(req, c, plan):
        if fault == "no-hellos":
            return tuple(json.loads(req.config)["boots"])
        boots = ready(s, r)
        if fault == "unconfirmed":
            return True
        if fault == "partial":
            return boots[:-1]
        if fault == "duplicate":
            return (boots[0],) * 5
        if fault == "swapped":
            return boots[::-1]
        if fault == "mutated-plan":
            plan[0]["body"]["name"] = "substitute"
        elif fault == "missing":
            s.q("DELETE FROM enable_lane_hello WHERE lane=1")
        elif fault == "other":
            s.q("UPDATE enable_lane_hello SET config_sha256='other' WHERE lane=1")
        elif fault == "extra":
            s.q("INSERT INTO enable_lane_hello VALUES (6,?,0,1)", (r.manifest_sha256,))
        elif fault == "stale":
            s.q("UPDATE enable_lane_hello SET seen=seen-121")
        elif fault == "future":
            s.q("UPDATE enable_lane_hello SET seen=seen+121")
        elif fault == "not-ready":
            s.q("UPDATE enable_lane_hello SET accepting=0 WHERE lane=3")
        elif fault == "secret":
            s.q("UPDATE nodes SET secret_sha256='different' WHERE id=?", (e.NODE,))
        elif fault == "overlay":
            s.set_setting(cut.GENERATION + e.NODE, "0" * 32)
        elif fault == "blocked":
            s.q("UPDATE nodes SET blocked=? WHERE id=?", (json.dumps({"why": "stopped"}), e.NODE))
        return boots

    with pytest.raises(ValueError):
        op.run(s, r, **callbacks(s, place_once=place))
    assert held(s) and stage(s, r) == "placing"
    with pytest.raises(ValueError):
        op.run(s, r, **callbacks(s, place_once=pytest.fail))


@pytest.mark.parametrize("phase", ["completion", "release", "placement"])
def test_drift_during_callback_prevents_placement(s, phase):
    r = op.arm(s, **inputs(s))

    def disturb(req, c, step):
        if step == phase:
            s.q("UPDATE nodes SET name='changed' WHERE id=?", (e.NODE,))
        return True

    with pytest.raises(ValueError):
        op.run(s, r, **callbacks(s, verify_current=disturb, place_once=pytest.fail))
    assert held(s) == (phase == "placement")
    assert cut.is_held(s, e.NODE) == (phase != "placement")


@pytest.mark.parametrize("phase", ["placement", "ready"])
def test_persistent_worker_request_stays_held(s, phase, clock):
    r = op.arm(s, **inputs(s))
    checks = []

    def concurrent(req, c, step):
        if step == phase:
            if not checks:
                held_locks.enter_context(cut._request_lock(s, e.NODE, exclusive=False))
            checks.append(step)
        return True

    with ExitStack() as held_locks:
        with pytest.raises(ValueError, match="in flight"):
            op.run(s, r, **callbacks(s, verify_current=concurrent))
    assert len(checks) == (1 if phase == "placement" else 5)
    assert held(s) and stage(s, r) == ("released" if phase == "placement" else "placing")


@pytest.mark.parametrize("lock", ["poll", "hello"])
@pytest.mark.parametrize("outcome", ["ready", "revoked", "scope", "stale"])
def test_transient_contention_rechecks_only_final_readiness(s, clock, lock, outcome):
    r = op.arm(s, **inputs(s))
    phases, starts, waits = [], [], []

    def verify(req, c, step):
        phases.append(step)
        if step == "ready" and not waits:
            worker.enter_context(cut.placement_lock(s, e.NODE, poll=True) if lock == "poll"
                                 else cut._request_lock(s, e.NODE, exclusive=False))
        return not (outcome == "revoked" and waits)

    def place(req, c, plan):
        starts.append(req)
        return ready(s, req)

    def free(delay):
        waits.append(delay)
        assert held(s)
        worker.close()
        with cut.placement_lock(s, e.NODE), cut._request_lock(s, e.NODE, exclusive=True), s.tx():
            pass  # No locks remain held across waits.
        clock.t += delay
        clock.elapsed += delay
        if outcome == "scope":
            s.q("UPDATE nodes SET name='changed' WHERE id=?", (e.NODE,))
        if outcome == "stale":
            s.q("UPDATE enable_lane_hello SET accepting=0 WHERE lane=4")

    clock.sleep = free
    with ExitStack() as worker:
        kw = callbacks(s, verify_current=verify, place_once=place)
        if outcome == "ready":
            assert op.run(s, r, **kw) == proof(r) and not held(s)
        else:
            with pytest.raises(ValueError):
                op.run(s, r, **kw)
            assert held(s)
    assert starts == [r] and waits == [0.25]
    assert phases == ["completion", "release", "placement", "ready", "ready"]


def test_fresh_ordinary_upload_may_finish_on_the_existing_client(hub, monkeypatch):
    s, url, blobs, _ = hub
    setup_enable(s, monkeypatch)
    token = s.add_agent("original", evaluations=30)
    r = op.arm(s, **inputs(s))
    waits, ids = [], []
    manifest, parts = _bundle(tag="new")

    def place(req, c, plan):
        code, result = _req(url, "/v1/tasks/" + e.TASK + "/submissions", token,
                            {"manifest": manifest})
        assert code == 201 and held(s)
        ids.append(result["submission_id"])
        return ready(s, req)

    def commit(delay):
        waits.append(delay)
        assert held(s)
        with cut.placement_lock(s, e.NODE), cut._request_lock(s, e.NODE, exclusive=True), s.tx():
            pass
        _upload(blobs, parts)
        path = "/v1/submissions/" + ids[0] + "/commit"
        assert _req(url, path, token, {})[0] == 202

    monkeypatch.setattr(op, "time", SimpleNamespace(time=time.time, monotonic=time.monotonic,
                                                    sleep=commit))
    assert op.run(s, r, **callbacks(s, place_once=place)) == proof(r)
    assert waits == [5] and len(ids) == 1 and not held(s)
    worker = enable_pool.Client(url, KEY, json.loads(r.config), 0)
    assert worker.next()["submission_id"] == ids[0]
    result = _receipt(s, ids[0])
    worker.result(ids[0], result)
    assert _req(url, "/v1/submissions/" + ids[0], token)[1]["result"] == result


@pytest.mark.parametrize("outcome", [
    "lost", "rebound", "held", "registered", "cancelled", "uploading_final", "claimed",
    "baseline", "score", "previous", "elapsed", "approval",
])
def test_only_an_exact_new_unassigned_upload_can_settle(s, clock, outcome):
    r = op.arm(s, **inputs(s))
    delays = []
    sleep = clock.sleep

    def place(req, c, plan):
        state = outcome if outcome in ("registered", "cancelled", "uploading_final") else "uploading"
        s.q("INSERT INTO submissions(id,agent,task,created,status,manifest_id,kind,assigned) "
            "VALUES('upload',?,?,?,?,?,?,?)",
            ("a:score" if outcome == "score" else "a", e.TASK, clock.time() - (outcome == "previous"),
             state, "8"*64, "baseline" if outcome == "baseline" else "agent",
             12 if outcome == "claimed" else None))
        return ready(s, r)

    def settle(delay):
        delays.append(delay)
        sleep(delay)
        if outcome == "lost":
            s.q("DELETE FROM submissions WHERE id='upload'")
        if outcome == "rebound":
            s.q("UPDATE submissions SET status='queued', agent='other' WHERE id='upload'")
        if outcome == "elapsed":
            s.q("UPDATE submissions SET status='queued' WHERE id='upload'")
            sleep(61)
        if outcome == "approval":
            s.q("UPDATE submissions SET status='queued' WHERE id='upload'")

    clock.sleep = settle
    with pytest.raises(ValueError):
        op.run(s, r, **callbacks(s, place_once=place,
                                 verify_current=lambda *args: not (delays and outcome == "approval")))
    assert held(s) and stage(s, r) == "placing"
    count = {"lost": 1, "rebound": 1, "held": 12, "elapsed": 1, "approval": 1}
    assert delays == [5] * count.get(outcome, 0)


def test_heartbeat_must_remain_fresh_through_last_lease_check(s, clock):
    r = op.arm(s, **inputs(s))
    checks = []

    def lease(req, completion, phase):
        if phase == "ready":
            checks.append(phase)
            if len(checks) == 2:
                clock.sleep(121)
        return True

    with pytest.raises(ValueError):
        op.run(s, r, **callbacks(s, still_authorized=lease))
    assert checks == ["ready", "ready"]
    assert held(s) and stage(s, r) == "placing"


@pytest.mark.parametrize("point", ["placement", "collision", "upload"])
@pytest.mark.parametrize("change", ["replace", "reassign", "revert", "delete"])
def test_every_observed_new_queue_row_remains_pinned(s, clock, point, change):
    r = op.arm(s, **inputs(s))

    def add(sid, state):
        s.q("INSERT INTO submissions(id,agent,task,created,status,manifest_id) VALUES(?,?,?,?,?,?)",
            (sid, "same", e.TASK, clock.t, state, "f" * 64))

    def alter():
        sql = {
            "replace": "UPDATE submissions SET manifest_id='other'",
            "reassign": "UPDATE submissions SET assigned=1",
            "revert": "UPDATE submissions SET status='uploading'",
            "delete": "DELETE FROM submissions",
        }
        s.q(sql[change] + " WHERE id='observed'")

    def verify(req, c, phase):
        if point == "placement" and phase == "placement":
            add("observed", "queued")
        return True

    def place(req, c, plan):
        if point == "placement":
            alter()
        else:
            add("observed", "queued")
            if point == "collision":
                contender.enter_context(cut._request_lock(s, e.NODE, exclusive=False))
            else:
                add("new", "uploading")
        return ready(s, req)

    waits = []

    def pause(delay):
        waits.append(delay)
        contender.close()
        s.q("UPDATE submissions SET status='queued' WHERE id='new'")
        alter()

    clock.sleep = pause
    with ExitStack() as contender, pytest.raises(ValueError):
        op.run(s, r, **callbacks(s, verify_current=verify, place_once=place))
    assert waits == {"collision": [0.25], "upload": [5], "placement": []}[point]
    assert held(s) and stage(s, r) == "placing"
