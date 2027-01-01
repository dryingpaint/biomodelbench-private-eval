"""Synthetic readiness only: real Hub transactions and dispatch barriers."""
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from bmb_eval import enable_once, enable_placement, enable_pool_config as pool, enable_shared as e
from bmb_eval import scorer_drain as cut, sealed_launcher as vm
from bmb_eval.hub import HubStore
from test_enable_handoff import fake_polls
from test_enable_place_once import Fixture, NOW
from test_enable_place_wave import configure
from test_enable_pool_release import candidate, insert
from test_scorer_drain import setup_enable


@pytest.fixture
def event(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from deploy.confidential.enable import request
    from tools import enable_deferred as d, enable_handoff as op, enable_exchange as bridge
    from tools import enable_place_once as place, enable_place_wave as wave

    def forbidden(*args, **kwargs):
        pytest.fail("no cloud interaction")

    for name in ("_project", "_token", "_call", "launch", "_wait", "_enable_wait", "_enable_delete"):
        monkeypatch.setattr(vm, name, forbidden)
    for name in ("BMB_STREAM_IDLE_EXIT_S", "BMB_ENABLE_IDLE_EXIT_S"):
        monkeypatch.delenv(name, raising=False)
    s = HubStore(tmp_path / "hub")
    setup_enable(s, monkeypatch)
    s.q("UPDATE nodes SET last_seen=?", (NOW - 600,))
    zone, model = vm.PLACES[0]
    s.set_setting(enable_once.LAUNCH, dict(
        at=NOW - 1800, removed=NOW - 100, name=vm.instance_name(e.NODE),
        place=0, zone=zone, model=model, enable_target=dict(id="123", zone=zone),
        shared_enable_v6=True, pilot_project=e.PROJECT, digest=e.DIGEST))
    insert(s, "prior", "done")
    insert(s, "parked", "registered")
    f = configure(Fixture(), wave)
    f.store, f.watcher, f.handoff, f.kit, f.req = s, d, op, d.kit, request
    f.revoked, f.lease, f.calls, f.now, f.tick = False, True, [], NOW, 0
    f.snapshot = dict(project=e.PROJECT, anchor=e.NODE, complete=True,
                      zones={z: [] for z in place.ZONES}, pending=[])
    f.inbox = tmp_path / "inbox"
    f.outbox = tmp_path / "outbox"
    f.outbox.mkdir(mode=0o700)
    f.zones = tuple(place.ZONES[i % len(place.ZONES)] for i in range(5))
    f.trail = []
    f.monitoring = lambda r: r == f.r and not f.revoked
    f.wave_approved = lambda r: f.monitoring(r)
    f.still_authorized = lambda r, c, phase: f.monitoring(r)
    f.approve_export = lambda *args: True
    f.initial_polls = lambda r, c: fake_polls(op, s, r, c)
    f.authenticate = lambda r, raw: f.monitoring(r) and raw == f.receipt
    f.initial_inventories = lambda r, c: dict(
        checked_at=f.now, manifest_sha256=r.manifest_sha256, receipt_sha256=c.receipt_sha256,
        lanes=[dict(lane=i, boot=boot, empty=True, contract={e.TASK: enable_once.CONTRACT})
               for i, boot in enumerate(f.config["boots"])],
    )
    envelope = b"synthetic-provenance"
    kit = f.kit
    for mod in (op, request, place):
        monkeypatch.setattr(mod, "PROOF", kit.sha(envelope))
    monkeypatch.setattr(kit, "build_verifier", lambda: lambda raw, **kw: kit.sha(raw))
    f.raw = request._request("a" * 32, NOW - 3600)
    f.key = d._PREFIX + "a" * 32

    def free():
        assert not cut.is_held(s, e.NODE) and s.setting(f.key) is None
        with cut.placement_lock(s, e.NODE), cut._request_lock(s, e.NODE, exclusive=True), s.tx():
            pass

    def verify(raw, binding):
        free()
        f.trail.append("verified")
        f.binding = binding
        return raw == f.raw and f.lease

    def plan(raw, binding, ticket):
        assert raw == f.raw and binding == f.binding
        f.config = dict(candidate(ticket), source=op.SOURCE, digest=op.DIGEST)
        return pool.canonical(f.config)

    def review(raw, binding, ticket, proof):
        free()  # The preview was rolled back and all three locks are released.
        f.trail.append("reviewed")
        assert binding == f.binding and raw == f.raw
        directory = f.inbox / ticket
        directory.mkdir(mode=0o700, parents=True)
        f.path = directory / bridge.FILE
        manifest = pool.canonical(f.config).encode()
        pins = dict(generation=ticket, hub_fingerprint=proof, manifest_sha256=kit.sha(manifest))
        records = {kit.FILE: manifest, "provenance.json": envelope}
        doc = dict(pins, source=kit.REPO + op.SOURCE, image=kit.IMAGE + op.DIGEST,
                   provenance_sha256=op.PROOF, v7_package_sha256=kit.V7,
                   v7_generation="123", wrapped_generation="321", issued_at=f.now,
                   expires_at=f.now + 3400)
        for kind in ("retirement", "readiness"):
            data = kit.canonical(dict(pins, kind=kind, record_sha256=kit.sha(kind.encode())))
            records[kind + ".json"] = data
            doc[kind + "_sha256"] = kit.sha(data)
        records["review.json"] = kit.canonical(doc)
        f.packet = records
        return records, f.zones

    def bind(raw, binding, r):
        free()
        f.r = r
        f.trail.append("bound")
        return binding == f.binding and raw == f.raw

    def abandon(raw, binding, ticket):
        free()
        f.trail.append("abandoned")
        return ticket == f.config["generation"] and binding == f.binding and raw == f.raw

    f.free = free
    f.change = SimpleNamespace(verify=verify, frozen_plan=plan, review=review, bind=bind,
                               abandon=abandon, current=lambda raw, b: (
                                   raw == f.raw and b == f.binding and f.lease))

    def verify_current(r, c, phase):
        assert r == f.r and c.receipt_sha256 == kit.sha(f.receipt)
        f.trail.append(phase)
        if phase == "placement":
            f.plan = enable_placement.plan(s, zones=f.zones, _intake=r.ticket)
        return True

    def ready(scope, fence, identities):
        assert Fixture.ready(f, scope, fence, identities)
        assert s.q("SELECT 1 FROM sqlite_master WHERE name=?", (op._BARRIER,))
        for i in range(5):
            s.q("INSERT INTO enable_lane_hello VALUES (?,?,?,1)",
                (i, f.r.manifest_sha256, f.now))
        return True

    def arrive():
        r = f.r
        assert op.status(s, r) == "polling" and cut.is_held(s, e.NODE)
        assert s.setting(f.key) == [r.ticket, f.binding] and not s.setting(pool.SETTING)
        f.trail.append("delivered")
        insert(s, "during", "uploading")
        s.q("UPDATE submissions SET status='queued' WHERE id='during'")
        f.receipt = kit.canonical(dict(
            schema="enable-owner-swap/v1", generation=r.ticket, hub_fingerprint=r.fingerprint,
            manifest_sha256=r.manifest_sha256, review_sha256=r.review_sha256,
            image_digest=op.DIGEST, object_generation="987", verified_at=f.now,
        ))

    def forward(r, folder, pulse, accept):
        assert folder == f.outbox / r.ticket
        assert {p.name: p.read_bytes() for p in folder.iterdir()} == f.packet
        assert json.loads(pulse())["generation"] == r.ticket
        f.arrive()
        assert json.loads(accept(f.receipt))["receipt_sha256"] == kit.sha(f.receipt)
        assert f.path.read_bytes() == f.receipt
        return True

    def sleep(delay):
        f.tick += delay
        f.now = NOW + int(f.tick)
        f.on_wait()

    f.ready, f.verify_current, f.arrive = ready, verify_current, arrive
    f.forward, f.on_wait = forward, forbidden
    clock = SimpleNamespace(time=lambda: f.now, monotonic=lambda: f.tick, sleep=sleep)
    for mod in (op, place, d):
        monkeypatch.setattr(mod, "time", clock)
    f.go = lambda: d.on_ready(s, f.raw, change=f.change, authority=f, transport=f,
                              inbox=f.inbox, outbox=f.outbox)
    return f


def test_successor_never_reaches_initial_cut(event, monkeypatch):
    f = event
    make_plan = f.change.frozen_plan
    monkeypatch.setattr(f.handoff, "SOURCE", "7" * 40)
    monkeypatch.setattr(f.handoff, "DIGEST", "sha256:" + "9" * 64)
    monkeypatch.setattr(f.req, "SOURCE", f.handoff.SOURCE)
    monkeypatch.setattr(f.req, "DIGEST", f.handoff.DIGEST)
    f.raw = f.req._request("a" * 32, NOW - 3600)

    def successor(*args):
        obj = json.loads(make_plan(*args))
        return pool.canonical(dict(obj, parent_sha256="8" * 64))

    f.change.frozen_plan = successor
    monkeypatch.setattr(f.watcher._IdleCut, "begin", lambda *_: pytest.fail("started cut"))
    refused(f)
    assert f.trail == ["verified"]
    f.free()


def test_deferred_cut_never_releases_via_unwrapped_store(event):
    f, s = event, event.store
    arrive = f.arrive

    def check():
        arrive()
        register(s, "inflight", False)
        with pytest.raises(ValueError):
            cut.release_enable_pool(s, f.r.ticket, f.config,
                                    verify_retirement_and_readiness=lambda *_: True)
        assert cut.is_held(s, e.NODE) and not s.setting(cut.POOL)
        assert f.handoff.status(s, f.r) == "polling"
        commit(s, "inflight", False)

    f.arrive = check
    f.go()
    assert f.handoff.status(s, f.r) == "completed"
    assert s.q("SELECT id FROM submissions WHERE status='queued' ORDER BY id") == [
        ("during",), ("inflight",)]


def test_delayed_request_complete(event):
    f = event
    c = f.go()
    assert c.receipt_sha256 == f.kit.sha(f.receipt)
    assert f.handoff.status(f.store, f.r) == "completed"
    assert f.trail == ["verified", "reviewed", "bound", "delivered",
                       "completion", "release", "placement", "ready"]
    assert f.calls == list(range(5))
    assert not cut.is_held(f.store, e.NODE)
    assert f.store.q("SELECT id,status FROM submissions ORDER BY id") == [
        ("during", "queued"), ("parked", "registered"), ("prior", "done")]
    with pytest.raises(ValueError, match="Reconcile"):
        f.go()
    assert f.calls == list(range(5))


def refused(f):
    with pytest.raises(ValueError, match="Reconcile"):
        f.go()


@pytest.mark.parametrize("case", ["prior_review", "last_second", "no_margin", "late_review"])
def test_owner_needs_a_fresh_review_and_delivery_margin_before_hold(event, case):
    f = event
    issue = {"prior_review": NOW, "last_second": NOW - 82799,
             "no_margin": NOW - 82680, "late_review": NOW - 82679}[case]
    f.raw = f.req._request("a" * 32, issue)
    review = f.change.review

    def build(*args):
        records, zones = review(*args)
        if case == "prior_review":
            row = json.loads(records["review.json"])
            records["review.json"] = f.kit.canonical(dict(row, issued_at=NOW - 1))
        if case == "late_review":
            f.now += 1
            f.tick += 1
        return records, zones

    f.change.review = build
    refused(f)
    f.free()
    assert not f.calls and "delivered" not in f.trail


def test_still_time_for_delivery_and_full_window(event):
    f = event
    f.raw = f.req._request("a" * 32, NOW - 82679)
    assert f.go().receipt_sha256 == f.kit.sha(f.receipt)
    assert f.calls == list(range(5))


@pytest.mark.parametrize("status", ["queued", "assigned", "uploading", "uploading_final"])
@pytest.mark.parametrize("stage", ["early", "preview", "commit"])
def test_traffic_before_switch_wins(stage, status, event):
    f = event
    if stage == "early":
        insert(f.store, "existing", status)
    else:
        key = "frozen_plan" if stage == "preview" else "bind"
        original = getattr(f.change, key)

        def incoming(*args):
            out = original(*args)
            insert(f.store, "existing", status)
            return out
        setattr(f.change, key, incoming)
    assert f.go() is None
    assert (not f.trail if stage == "early" else f.trail[-1] == "abandoned")
    assert f.calls == [] and f.store.q("SELECT status FROM submissions WHERE id='existing'") == [(status,)]
    f.free()
    assert not f.store.q("SELECT 1 FROM sqlite_master WHERE name GLOB 'enable_intake_v1*'")


@pytest.mark.parametrize("fault", [
    "unconfirmed", "rebound", "backwards", "revoked", "withdrawn", "expired",
    "deadline", "drift", "partial", "only_four", "no_wave", "old", "inbox", "old_ticket",
    "origin", "no_evidence", "not_removed", "unclear_lease", "seen_after", "wrong_zone",
    "no_confidential", "unknown_block", "barrier", "idle_policy", "no_channel", "invalid",
    "wrong_node", "bad_place", "missing_fn", "extra_authority", "missing_package",
])
def test_uncertain_preparation_never_installs_holds(event, fault, monkeypatch):
    f = event
    s = f.store
    if fault in ("old", "expired", "deadline"):
        issue = {"old": NOW + 1, "expired": NOW - 86400, "deadline": NOW - 82800}[fault]
        f.raw = f.req._request("a" * 32, issue)
    elif fault == "invalid":
        f.raw = f.raw[:-1] + b',"extra":"not-allowed"}'
    elif fault == "extra_authority":
        f.raw = f.raw.replace(b"request-only", b"approve-now")
    elif fault == "old_ticket":
        f.raw = f.raw.replace(b'"slots":5', b'"slots":1')
    elif fault == "no_confidential":
        s.set_setting("confidential", {})
    elif fault == "unknown_block":
        s.q("UPDATE nodes SET blocked='{}'")
    elif fault == "barrier":
        s.q("CREATE TRIGGER enable_handoff_pending_v1 AFTER INSERT ON submissions BEGIN SELECT 1; END")
    elif fault == "idle_policy":
        monkeypatch.setenv("BMB_ENABLE_IDLE_EXIT_S", "28800")
    elif fault == "unclear_lease":
        s.set_setting(enable_once.LEASE, None)
    elif fault == "no_channel":
        f.outbox.chmod(0o755)
    elif fault == "seen_after":
        s.q("UPDATE nodes SET last_seen=?", (NOW - 50,))
    elif fault == "missing_package":
        monkeypatch.setattr(f.kit, "V7", "f" * 64)
    elif fault == "missing_fn":
        f.forward = None
    elif fault in ("no_evidence", "not_removed"):
        s.set_setting(enable_once.LAUNCH, {"at": 1})
        if fault == "no_evidence":
            s.q("DELETE FROM settings WHERE key=?", (enable_once.LAUNCH,))
        assert f.go() is None and not f.trail
        f.free()
        return
    elif fault in ("wrong_zone", "wrong_node", "bad_place", "origin"):
        record = s.setting(enable_once.LAUNCH)
        if fault == "wrong_zone":
            record["enable_target"]["zone"] = "not-that-zone"
        elif fault == "wrong_node":
            record["name"] = "different"
        elif fault == "bad_place":
            record["place"] = False
        else:
            record["removed"] = NOW + 1
        s.set_setting(enable_once.LAUNCH, record)
    elif fault == "unconfirmed":
        f.change.verify = lambda *args: 1
    elif fault == "revoked":
        f.lease = False
    elif fault == "no_wave":
        f.wave_approved = lambda r: None
    elif fault == "only_four":
        f.zones = f.zones[:-1]
    else:
        old = f.change.review

        def change(*args):
            packet, zones = old(*args)
            if fault == "drift":
                f.now += 30
                f.tick += 30
            elif fault == "backwards":
                f.tick -= 1
            elif fault == "rebound":
                s.q("UPDATE submissions SET manifest_id='different' WHERE id='prior'")
            elif fault == "partial":
                packet.pop("readiness.json")
            elif fault == "withdrawn":
                f.lease = False
            elif fault == "inbox":
                f.path.touch()
            else:
                pytest.fail("uncovered fixture")
            return packet, zones
        f.change.review = change
    refused(f)
    assert not f.calls and "delivered" not in f.trail
    f.free()
    assert not s.q("SELECT 1 FROM sqlite_master WHERE name GLOB 'enable_intake_v1*'")


@pytest.mark.parametrize("when", ["plan", "review", "arrival", "channels", "occupied", "no_export",
                                   "no_monitor", "no_delivery", "no_ack", "after_ack", "zones",
                                   "reserve", "first", "four_intakes", "not_ready", "outbox"])
def test_revocation_and_ambiguity(event, when):
    f = event
    s = f.store
    if when in ("plan", "review", "arrival", "channels", "occupied", "outbox"):
        phase = {"plan": "frozen_plan", "review": "review"}.get(when, "bind")
        original = getattr(f.change, phase)

        def replace(*args):
            result = original(*args)
            if when == "channels":
                f.outbox.rename(f.outbox.with_name("old"))
                f.outbox.mkdir(mode=0o700)
            elif when == "occupied":
                (f.outbox / f.r.ticket).mkdir(mode=0o700)
            elif when == "outbox":
                f.path.touch()
            elif when == "arrival":
                insert(s, "late")
            else:
                f.lease = False
            return result

        setattr(f.change, phase, replace)
        f.change.abandon = lambda *args: False  # no silent retry on lost acknowledgment
    elif when == "no_export":
        f.approve_export = lambda *args: False
    elif when == "no_monitor":
        f.monitoring = lambda r: False
    elif when == "no_delivery":
        f.forward = lambda *args: True
    elif when in ("no_ack", "after_ack"):
        forward = f.forward

        def drop(*args):
            forward(*args)
            if when == "no_ack":
                raise OSError("unconfirmed after delivery")
            f.lease = False
            return True
        f.forward = drop
    elif when == "zones":
        def withdraw(r, c):
            f.lease = False
            return f.zones
        f.approved_zones = withdraw
    elif when == "reserve":
        reserve = f.reserve_wave

        def revoke(scope):
            f.lease = False
            return reserve(scope)
        f.reserve_wave = revoke
    elif when == "first":
        f.when_submitted = lambda i: setattr(f, "lease", False)
    elif when == "four_intakes":
        polls = f.initial_polls
        f.initial_polls = lambda *args: polls(*args)[:-1]
    else:
        f.ready = lambda *args: False

    refused(f)
    if when in ("plan", "review", "arrival", "channels", "occupied", "outbox",
                "no_export", "no_monitor"):
        f.free()
        assert f.calls == []
        return
    if when == "zones":
        assert not hasattr(f, "scope")
    if when in ("first", "four_intakes", "not_ready", "zones", "reserve"):
        assert s.q("SELECT 1 FROM sqlite_master WHERE name=?", (f.handoff._BARRIER,))
    else:
        assert cut.is_held(s, e.NODE)
    assert s.setting(f.key) == [f.r.ticket, f.binding]
    calls = f.calls.copy()
    assert calls == list(range({"first": 1, "four_intakes": 5, "not_ready": 5}.get(when, 0)))
    refused(f)
    assert f.calls == calls


def register(s, sid, final, *, family=False, agent="attempt"):
    tasks = [e.TASK, "unrelated"] if family else [e.TASK]
    s.add_submission(sid, tasks, agent, {"files": []}, family, final)
    return sid + "-" + e.TASK if family else sid


def commit(s, sid, final):
    s.q("UPDATE submissions SET status=? WHERE id=? OR group_id=?",
        ("registered" if final else "queued", sid, sid))


@pytest.mark.parametrize("family", [False, True])
@pytest.mark.parametrize("final,agent", [(False, "attempt"), (True, "attempt"),
                                         (True, "suite/run:score")])
@pytest.mark.parametrize("phase", ["before_receipt", "completion", "release", "placing", "ready"])
def test_new_transfers_wait_for_commit(event, phase, final, family, agent):
    f = event
    s = f.store
    s.add_agent(agent, evaluations=1)
    assert s.budget(agent) == (1, 0)
    step = {"before_receipt": "arrive", "placing": "ready"}.get(phase, "verify_current")
    old = getattr(f, step)
    created = []

    def inject(*args):
        if not created and (step != "verify_current" or args[2] == phase):
            created.append(register(s, "next", final, family=family, agent=agent))
            assert s.budget(agent) == (1, 0)
        return old(*args)

    setattr(f, step, inject)

    def settle():
        assert s.q("SELECT 1 FROM sqlite_master WHERE name=?", (f.handoff._BARRIER,))
        assert s.q("SELECT status FROM submissions WHERE id=?", (created[0],)) == [
            ("uploading_final" if final else "uploading",)]
        assert len(f.calls) == 5
        commit(s, "next", final)

    f.on_wait = settle
    f.go()
    assert f.tick == 5 and f.handoff.status(s, f.r) == "completed"
    assert s.budget(agent) == (1, 0 if final else 1)
    assert s.q("SELECT status,assigned,result,node_id FROM submissions WHERE id=?", (created[0],)) == [
        ("registered" if final else "queued", None, None, None)]
    assert not s.q("SELECT 1 FROM sqlite_master WHERE name GLOB 'enable_intake_v1*'")
    assert not s.q("SELECT 1 FROM sqlite_master WHERE name=?", (f.handoff._BARRIER,))


@pytest.mark.parametrize("case", ["rebound", "replaced", "deleted", "cancelled", "final_rerouted",
                                  "charge", "meta", "missing_guard", "fake", "foreign", "spaces",
                                  "expired", "dangling", "unsupported", "rewound", "task_move",
                                  "transient", "agent_swap", "bad_id", "unicode", "oversize"])
def test_changed_intake_never_opens_dispatch(event, case):
    f, s = event, event.store
    old = f.arrive

    def changed():
        old()
        if case == "rebound":
            s.q("UPDATE submissions SET manifest_id='new' WHERE id='during'")
        elif case == "replaced":
            s.q("INSERT OR REPLACE INTO submissions SELECT * FROM submissions WHERE id='during'")
        elif case == "deleted":
            s.q("DELETE FROM submissions WHERE id='during'")
        elif case == "cancelled":
            s.q("UPDATE submissions SET status='cancelled' WHERE id='during'")
        elif case == "final_rerouted":
            register(s, "new", True)
            commit(s, "new", False)
        elif case == "charge":
            s.q("UPDATE submissions SET assigned=5 WHERE id='during'")
        elif case == "meta":
            s.q("UPDATE submissions SET created=35 WHERE id='during'")
        elif case == "missing_guard":
            s.q("DROP TRIGGER enable_intake_v1_change")
        elif case == "fake":
            insert(s, "new", "registered")
        elif case == "foreign":
            insert(s, "new", "uploading", split="test")
        elif case == "spaces":
            insert(s, "new", "uploading", agent="   ")
        elif case in ("expired", "dangling"):
            register(s, "new", case == "expired")
            f.on_wait = lambda: None
        elif case == "unsupported":
            insert(s, "new", "uploading", kind="baseline")
        elif case == "rewound":
            s.q("UPDATE submissions SET status='uploading' WHERE id='during'")
        elif case == "task_move":
            s.q("UPDATE submissions SET task='other' WHERE id='during'")
        elif case == "transient":
            s.q("UPDATE submissions SET manifest_id='new' WHERE id='during'")
            s.q("UPDATE submissions SET manifest_id=? WHERE id='during'", ("c"*64,))
        elif case == "agent_swap":
            s.q("UPDATE submissions SET agent='other' WHERE id='during'")
        else:
            sid = {"bad_id": "bad.id", "unicode": "é", "oversize": "a"*129}[case]
            insert(s, sid, "uploading")
            commit(s, sid, False)

    f.arrive = changed
    refused(f)
    assert s.setting(f.key) is not None
    assert s.q("SELECT 1 FROM sqlite_master WHERE name='enable_intake_v1'")
    assert not s.q("SELECT 1 FROM submissions WHERE status='assigned'")
    assert cut.is_held(s, e.NODE) or s.q("SELECT 1 FROM sqlite_master WHERE name=?",
                                         (f.handoff._BARRIER,))
    if case in ("expired", "dangling"):
        assert f.tick == 60 and len(f.calls) == 5
    else:
        assert f.calls == []


@pytest.mark.parametrize("fault", [
    "closed", "lost", "never", "stale", "broken", "renew_after_gap", "double",
    "failed_pulse", "new_invitation", "rewind", "stalled", "returned_early", "background", "early",
])
def test_inactive_channel_cannot_publish_after_failure(event, fault):
    f = event
    callbacks = []

    def channel(r, folder, pulse, accept):
        callbacks.extend([pulse, accept])
        if fault == "closed":
            return False
        if fault == "lost":
            raise OSError("stopped")
        if fault == "early":
            f.arrive()
            f.tick += 1
            f.now += 1
            pulse()
            with pytest.raises(ValueError):
                accept(f.receipt)
            return True
        if fault != "never":
            pulse()
        if fault == "returned_early":
            return True
        if fault in ("stale", "renew_after_gap"):
            f.tick += 15
            f.now += 15
            if fault == "renew_after_gap":
                with pytest.raises(ValueError):
                    pulse()
        elif fault == "failed_pulse":
            f.lease = False
            with pytest.raises(ValueError):
                pulse()
            f.lease = True
        elif fault == "background":
            from concurrent.futures import ThreadPoolExecutor
            with ThreadPoolExecutor(max_workers=1) as thread, pytest.raises(ValueError):
                thread.submit(pulse).result(timeout=2)
        elif fault == "broken":
            with pytest.raises(ValueError):
                accept(b"partial")
        elif fault == "rewind":
            f.tick -= 1
        elif fault == "stalled":
            f.tick += 30
        f.arrive()
        if fault in ("double", "new_invitation"):
            accept(f.receipt)
            with pytest.raises(ValueError):
                accept(f.receipt) if fault == "double" else pulse()
        else:
            with pytest.raises(ValueError):
                accept(f.receipt)
        return True

    f.forward = channel
    refused(f)
    assert not f.calls and f.handoff.status(f.store, f.r) == "polling"
    pulse, accept = callbacks
    if not hasattr(f, "receipt"):
        f.arrive()
    with pytest.raises(ValueError):
        pulse()
    with pytest.raises(ValueError):
        accept(f.receipt)
    assert f.path.exists() == (fault in ("double", "new_invitation"))


@pytest.mark.parametrize("agent", ["task/run:score", "task/run/child:score"])
def test_queued_finish_validation_remains_exclusive(event, agent):
    from bmb_eval import enable_lanes as lanes, hub

    f = event
    old = f.arrive
    s = f.store

    def finish():
        old()
        register(s, "finish", False, agent=agent)
        commit(s, "finish", False)

    f.arrive = finish
    f.go()
    assert not s.q("SELECT 1 FROM enable_lane_claims")

    def claim(index):
        lane = index % 5
        route = lanes.Route(f.r.ticket, lane, f.config["boots"][lane],
                            f"{900 + index:032x}", f.r.manifest_sha256)
        with s.tx() as db:
            return lanes.claim(db, route, f.now, hub.TURNS)

    assert claim(1) is None
    assert claim(0)[0] == "finish"
    assert all(claim(i) is None for i in range(1, 6))
    assert s.q("SELECT agent,split,kind FROM submissions WHERE status='assigned'") == [
        (agent, "validation", "agent")]
    assert s.q("SELECT id FROM submissions WHERE status='queued'") == [("during",)]
