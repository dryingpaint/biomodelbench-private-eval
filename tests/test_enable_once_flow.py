"""One supervised switch. All jobs, mailbox, authority, clock and transport are fake."""
from pathlib import Path

import pytest

from bmb_eval import enable_once, enable_shared as e, scorer_drain as cut
from test_enable_cloud_relay import ACK, APPROVAL, DONE, LEASE, REVOKED
from test_enable_cutover import switch  # noqa: F401
from test_enable_deferred import event  # noqa: F401
from test_enable_invocation import sample
from test_enable_place_once import NOW
from test_enable_pool_release import insert
from test_enable_release_mail import Memory

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from deploy.confidential.enable import invocation, once
    from deploy.confidential.enable.release_mail import ReleaseMail
    from tools import enable_cloud_relay as cloud, enable_cutover, enable_once_flow as flow, enable_place_once


@pytest.fixture
def run_once(switch, monkeypatch):  # noqa: F811
    f, s = switch, switch.store
    for mod in (cloud, flow):
        monkeypatch.setattr(mod, "time", f.watcher.time)
    proof = b'{"mock":true}'
    for mod in (f.handoff, f.req, enable_place_once):
        monkeypatch.setattr(mod, "PROOF", f.kit.sha(proof))
    review = f.change.review

    def reviewed(*args):
        packet, zones = review(*args)
        packet["provenance.json"] = proof
        return packet, zones

    f.change.review = reviewed
    f.raw = once.encode("a" * 64, NOW - 3600)
    f.mem, f.samples = Memory(), []
    f.mem.put(APPROVAL, f.raw)
    f.mail = ReleaseMail(f.mem, "bmb")
    f.names = lambda: [name for name, _ in f.mem.writes]
    f.on_wait = lambda: None

    bind = f.change.bind

    def reviewer_pulse():
        f.last_review = f.now
        f.mem.put("reviewer/lease.json", f.kit.canonical(dict(
            schema="enable-independent-window/v1", generation=f.r.ticket,
            review_sha256=f.r.review_sha256, expires_at=f.r.expires_at,
            approval_sha256=f.kit.sha(f.raw), seed_sha256=f.config["seed_sha256"],
            checked_at=f.now,
        )))

    def reviewed_binding(*args):
        assert bind(*args) is True
        f.reviewer_pulse()
        return True

    f.change.bind, f.reviewer_pulse = reviewed_binding, reviewer_pulse

    def uploaded(_):
        if f.names()[-1] == LEASE and f.names().count(LEASE) == 2:
            f.arrive()
            f.mem.put(DONE, f.receipt)

    def progress(raw, binding, ticket):
        # External observations must never occupy either the worker or the Hub lock.
        with cut.placement_lock(s, e.NODE), cut._request_lock(s, e.NODE, exclusive=True), s.tx():
            pass
        assert raw == f.raw and binding == f.binding and ticket == s.setting(f.key)[0]
        f.samples.append(f.now)
        return f.state()

    f.state = lambda: "retired"
    f.mem.after_upload, f.retirement = uploaded, progress
    f.run = lambda: flow.process_once(s, mail=f.mail, change=f.change, retirement=f.retirement,
                                      authority=f, transport=f, inbox=f.inbox, outbox=f.outbox)
    return f


def test_wait_for_the_old_result_then_switch_once(run_once):
    f, s = run_once, run_once.store
    active = dict(f.initial)
    del active["removed"]
    s.set_setting(enable_once.LAUNCH, active)
    insert(s, "already-working", "assigned")
    insert(s, "waiting")

    def observe():
        assert not f.names() and cut.is_held(s, e.NODE)
        if len(f.samples) == 1:
            insert(s, "late")
            return "draining"
        if len(f.samples) == 2:
            with s.tx() as db:
                assert cut.record_result(db, "already-working", e.NODE, {"legacy": True})
            return "draining"
        s.set_setting(enable_once.LAUNCH, dict(f.initial, removed=f.now))
        return "retired"

    f.state = observe
    completion = f.run()
    assert f.samples == [NOW, NOW + 5, NOW + 10]
    assert f.trail == ["verified", "retired", "reviewed", "bound", "delivered",
                       "completion", "release", "placement", "ready"]
    assert completion.receipt_sha256 == f.kit.sha(f.receipt)
    assert f.calls == f.observations == list(range(5))
    assert f.names() == ["bmb/" + k for k in cloud.relay._LIMITS] + [LEASE, LEASE, ACK]
    assert s.q("SELECT id,status FROM submissions ORDER BY id") == [
        ("already-working", "done"), ("during", "queued"), ("late", "queued"),
        ("parked", "registered"), ("prior", "done"), ("waiting", "queued")]
    assert not cut.is_held(s, e.NODE)
    with pytest.raises(ValueError):
        f.run()
    assert f.calls == list(range(5)) and f.names().count(ACK) == 1


@pytest.mark.parametrize("fault", [
    "missing", "withdrawn", "request", "late", "future", "read", "wrong-role", "partial", "replay",
    "lease", "pre_review", "stale_read", "no_retirement", "approval", "reservation", "bad_worker",
    "no_change", "bad_outbox", "expired_during_reserve", "revoked_during_reserve",
])
def test_no_hold_on_missing_prerequisites(run_once, fault):
    f = run_once
    if fault == "missing":
        f.mem.items.clear()
    if fault == "withdrawn":
        f.mem.put(REVOKED, b"{}")
    if fault == "request":
        f.mem.put(APPROVAL, f.deferred_raw)
    if fault in ("late", "future"):
        f.raw = once.encode("a" * 64, NOW - 75600 if fault == "late" else NOW + 1)
        f.mem.put(APPROVAL, f.raw)
    if fault == "wrong-role":
        f.mail = ReleaseMail(f.mem, "owner")
    if fault in ("partial", "replay", "lease", "pre_review"):
        f.mem.put({"partial": "bmb/review.json", "replay": DONE, "lease": LEASE,
                   "pre_review": "reviewer/lease.json"}[fault], b"{}")
    if fault == "read":
        def lost():
            raise TimeoutError("opaque local diagnostic")
        f.mem.before_read = lost
    if fault == "stale_read":
        def delay():
            f.tick += 15
            f.now += 15
        f.mem.before_read = delay
    if fault == "no_retirement":
        f.retirement = None
    if fault == "no_change":
        f.change.current = None
    if fault == "bad_worker":
        f.insert_wave = None
    if fault == "bad_outbox":
        f.outbox = f.inbox
    if fault == "approval":
        f.change.reserve = lambda *_: False
    if fault == "reservation":
        f.change.reserve = lambda *_: 1
    if fault in ("expired_during_reserve", "revoked_during_reserve"):
        def interrupt(*args):
            if fault == "expired_during_reserve":
                f.tick += 15
                f.now += 15
            else:
                f.mem.put(REVOKED, b"{}")
            return f.change.verify(*args)
        f.change.reserve = interrupt
    with pytest.raises(ValueError, match="never replay"):
        f.run()
    f.free()
    assert not f.calls and not f.samples and not f.names()


@pytest.mark.parametrize("status", [True, False, None, "ready", "paused", "no-evidence", {}, []])
def test_no_implicit_permission_or_retry(run_once, status):
    f = run_once
    f.state = lambda: status
    with pytest.raises(ValueError):
        f.run()
    assert f.samples == [NOW] and not f.calls and not f.names()
    assert cut.is_held(f.store, e.NODE)


@pytest.mark.parametrize("fault", [
    "owner_changed", "owner_removed", "same_object_replaced", "withdrawal", "late", "frozen",
    "monotonic_backstep", "wall_backstep", "clock_skew", "lost", "revoked", "stale_callback",
    "uncertain", "too_early", "denied", "late_review",
])
def test_stop_after_one_unconfirmed_observation(run_once, fault):
    f, s = run_once, run_once.store
    if fault == "denied":
        f.change.retired = lambda *_: False
    if fault == "late_review":
        def late(*args):
            f.mem.put(REVOKED, b"{}")
            return True
        f.change.retired = late

    def state():
        if fault == "too_early":
            active = dict(f.initial)
            del active["removed"]
            s.set_setting(enable_once.LAUNCH, active)
            return "retired"
        if fault in ("denied", "late_review"):
            return "retired"
            return "retired"
        if fault == "stale_callback":
            f.tick += 15
            f.now += 15
        if fault == "uncertain":
            raise TimeoutError("local failure")
        return "draining"

    def interrupt():
        if fault == "owner_changed":
            f.mem.put(APPROVAL, once.encode("b" * 64, NOW))
        if fault == "owner_removed":
            f.mem.items.clear()
        if fault == "same_object_replaced":
            f.mem.put(APPROVAL, f.raw)
        if fault == "withdrawal":
            f.mem.put(REVOKED, b"{}")
        if fault == "late":
            f.tick += 10
            f.now += 10
        if fault == "frozen":
            f.tick, f.now = 0, NOW
        if fault == "monotonic_backstep":
            f.tick = -1
        if fault == "wall_backstep":
            f.now = NOW - 1
        if fault == "clock_skew":
            f.now += 3
        if fault == "lost":
            def lost():
                raise OSError("private")
            f.mem.before_read = lost
        if fault == "revoked":
            f.lease = False

    f.state, f.on_wait = state, interrupt
    with pytest.raises(ValueError, match="never replay") as error:
        f.run()
    assert "private" not in str(error.value)
    assert f.samples == [NOW] and not f.calls and not f.names()
    assert cut.is_held(s, e.NODE)
    assert not s.setting(cut.POOL) and "reviewed" not in f.trail


@pytest.mark.parametrize("stage", [
    "review", "bind", "export", "relay", "accepted", "completion", "release", "placement",
    "reserve_wave", "lane", "ready", "polls",
])
def test_withdrawal_veto_up_to_last_readiness_observation(run_once, stage):
    f, s = run_once, run_once.store

    def withdraw():
        f.mem.put(REVOKED, b"{}")

    def after(fn):
        def checked(*args):
            result = fn(*args)
            withdraw()
            return result
        return checked

    if stage in ("review", "bind"):
        setattr(f.change, stage, after(getattr(f.change, stage)))
    if stage == "export":
        f.approve_export = after(f.approve_export)
    if stage == "relay":
        f.mem.after_upload = after(f.mem.after_upload)
    if stage == "accepted":
        old = f.mem.after_upload

        def reject(blob):
            old(blob)
            if f.names()[-1] == ACK:
                withdraw()
        f.mem.after_upload = reject
    if stage in ("completion", "release", "placement", "ready"):
        check = f.verify_current

        def verify(r, c, phase):
            result = check(r, c, phase)
            if phase == stage:
                withdraw()
            return result
        f.verify_current = verify
    if stage == "reserve_wave":
        f.reserve_wave = after(f.reserve_wave)
    if stage == "lane":
        f.when_submitted = lambda i: withdraw() if i == 1 else None
    if stage == "polls":
        f.initial_polls = after(f.initial_polls)
    with pytest.raises(ValueError):
        f.run()
    assert REVOKED in f.mem.items
    assert f.calls == list(range({"lane": 2, "ready": 5, "polls": 5}.get(stage, 0)))
    assert cut.is_held(s, e.NODE) or s.q(
        "SELECT 1 FROM sqlite_master WHERE name=?", (cut.HANDOFF_BARRIER,))
    before = list(f.calls), f.names()
    with pytest.raises(ValueError):
        f.run()
    assert (f.calls, f.names()) == before


def test_supervised_45_minute_drain_keeps_one_decision(run_once):
    f = run_once
    f.state = lambda: "draining" if f.tick < 2700 else "retired"
    f.run()
    assert f.samples == list(range(NOW, NOW + 2701, 5))
    assert f.trail.count("verified") == f.trail.count("retired") == 1
    assert f.calls == list(range(5))


@pytest.mark.parametrize("fault", ["outbox", "receipt", "early_lease", "packet"])
def test_no_adoption_of_a_competing_exchange_while_draining(run_once, fault):
    f = run_once

    def retire():
        if fault == "outbox":
            f.outbox.rename(f.outbox.with_name("previous"))
            f.outbox.mkdir(mode=0o700)
        else:
            f.mem.put({"receipt": DONE, "early_lease": LEASE, "packet": "bmb/review.json"}[fault], b"{}")
        return "retired"

    f.state = retire
    with pytest.raises(ValueError):
        f.run()
    assert not f.calls and not f.names() and f.trail == ["verified"]
    assert cut.is_held(f.store, e.NODE)


@pytest.fixture
def standby(run_once):
    f = run_once
    f.mem.items.clear()
    f.start_after, f.approve_after = 10, 15
    f.readings = []

    def configure(start=10, approval=15, expires=2 * once.TTL):
        f.start_after, f.approve_after = start, approval
        p, job, execution, env = sample(NOW + start)
        p.update(not_before=NOW - 10, expires_at=NOW + expires)
        f.window = flow.Window(p["not_before"], p["expires_at"],
                               f.kit.sha(f.kit.canonical(p)), "b" * 64)
        f.observed = lambda at: invocation.verify(p, job, execution, env, now=at)
        f.signal = f.observed(NOW + start)
        f.raw = once.encode(f.signal.binding_sha256, f.signal.issued_at)
        f.key = enable_cutover._PREFIX + f.signal.binding_sha256[:32]
    f.configure = configure
    configure()

    def control(window):
        assert window == f.window and ACK not in f.names()
        f.readings.append(f.tick)
        signal = None if f.tick < f.start_after else f.observed(f.now)
        return flow.Reading(window, f.now, signal)

    def publication():
        if f.tick == f.approve_after:
            assert not f.trail and not cut.is_held(f.store, e.NODE)
            f.mem.put(APPROVAL, f.raw)  # No caller interaction after this point.

    f.control, f.on_wait = control, publication
    f.watch = lambda: flow.wait_once(
        f.store, mail=f.mail, window=f.window, control=f.control, change=f.change,
        authority=f, transport=f, retirement=f.retirement, inbox=f.inbox, outbox=f.outbox)
    return f


@pytest.mark.parametrize("seconds", [3600, 7200])
def test_disconnected_owner_no_queue_pause_until_confirmed_then_45_minute_drain(standby, seconds):
    f, s = standby, standby.store
    f.configure(seconds, seconds + 25)
    active = dict(f.initial)
    del active["removed"]
    s.set_setting(enable_once.LAUNCH, active)
    insert(s, "legacy", "assigned")
    insert(s, "waiting")
    publish = f.on_wait

    def standby_work():
        if f.tick <= f.approve_after:
            assert not cut.is_held(s, e.NODE) and not f.trail
            assert not f.calls and not f.names()
        if f.tick == 60:
            insert(s, "arrived")
        publish()

    def drain():
        if len(f.samples) == 1:
            with s.tx() as db:
                assert cut.record_result(db, "legacy", e.NODE, {"legacy": True})
        if f.tick < f.approve_after + 2700:
            return "draining"
        s.set_setting(enable_once.LAUNCH, dict(f.initial, removed=f.now))
        return "retired"

    f.state, f.on_wait = drain, standby_work
    result = f.watch()
    assert result.receipt_sha256 == f.kit.sha(f.receipt)
    assert f.samples == list(range(NOW + f.approve_after, NOW + f.approve_after + 2701, 5))
    assert max(b - a for a, b in zip(f.readings, f.readings[1:])) <= 5
    assert f.trail.count("verified") == f.trail.count("retired") == 1
    assert f.calls == list(range(5)) and f.names().count(ACK) == 1
    assert s.q("SELECT id,status FROM submissions WHERE id IN ('legacy','waiting','arrived') ORDER BY id") == [
        ("arrived", "queued"), ("legacy", "done"), ("waiting", "queued")]
    assert not cut.is_held(s, e.NODE)


@pytest.mark.parametrize("fault", [
    "before_enrollment", "expired", "no_startup_margin", "unbounded", "fractional", "bad_hash",
    "zero_clearance", "same_proof", "duck", "no_control", "role", "already_approved", "already_active",
])
def test_decline_wrong_scope_or_missed_invitation(standby, fault):
    f = standby
    if fault in ("before_enrollment", "expired", "no_startup_margin", "unbounded", "fractional",
                 "bad_hash", "zero_clearance", "same_proof"):
        changes = {
            "before_enrollment": dict(earliest=NOW + 1),
            "expired": dict(enrollment_expires_at=NOW - 1),
            "no_startup_margin": dict(enrollment_expires_at=NOW + once.TTL + 3599 + 300),
            "unbounded": dict(enrollment_expires_at=NOW + 2 * once.TTL + 1),
            "fractional": dict(earliest=float(NOW)),
            "bad_hash": dict(policy_sha256="bad"),
            "zero_clearance": dict(clearance_sha256="0" * 64),
            "same_proof": dict(clearance_sha256=f.window.policy_sha256),
        }
        f.window = f.window._replace(**changes[fault])
    if fault == "duck":
        f.window = tuple(f.window)
    if fault == "no_control":
        f.control = None
    if fault == "role":
        f.mail = ReleaseMail(f.mem, "owner")
    if fault == "already_approved":
        f.mem.put(APPROVAL, f.raw)
    if fault == "already_active":
        f.configure(0, 5)
    with pytest.raises(ValueError):
        f.watch()
    assert not f.trail and not f.calls and not f.names() and f.tick == 0
    f.free()


@pytest.mark.parametrize("fault", [
    "silence", "lost", "denied", "untyped", "cached", "future", "wrong_window", "delayed",
    "replaced", "signal_before_window", "wrong_executor", "wrong_job", "cancelled", "too_early",
    "old_request", "wrong_approval", "withdrawn", "clock_jump", "stall", "backwards", "not_running",
    "withdraw_in_check", "approval_replaced_in_check",
])
def test_no_ambiguous_or_replayed_signal(standby, fault):
    f = standby
    original, publish = f.control, f.on_wait

    def control(window):
        state = original(window)
        if f.tick == 5:
            if fault == "silence":
                return None
            if fault == "lost":
                raise TimeoutError("private diagnostic")
            if fault == "denied":
                return False
            if fault == "untyped":
                return tuple(state)
            if fault == "cached":
                return state._replace(checked_at=NOW)
            if fault == "future":
                return state._replace(checked_at=f.now + 1)
            if fault == "wrong_window":
                return state._replace(window=window._replace(earliest=NOW - 123))
            if fault == "delayed":
                f.tick += 15
                f.now += 15
        if f.tick == 10:
            if fault == "signal_before_window":
                return state._replace(execution=f.signal._replace(issued_at=NOW - 1))
            if fault == "wrong_executor":
                return state._replace(execution=f.signal._replace(execution_uid=f.signal.job_uid))
            if fault == "wrong_job":
                return state._replace(execution=f.signal._replace(job_uid="not a uid"))
        if f.tick == 15:
            if fault == "replaced":
                return state._replace(execution=f.signal._replace(binding_sha256="7" * 64))
            if fault == "cancelled":
                return state._replace(execution=None)
            if fault == "withdraw_in_check":
                f.mem.put(REVOKED, b"{}")
            if fault == "approval_replaced_in_check":
                f.mem.put(APPROVAL, f.raw)
        if fault == "not_running":
            return state._replace(execution=None)
        return state

    def race():
        publish()
        if f.tick == 5:
            if fault == "withdrawn":
                f.mem.put(REVOKED, b"{}")
            if fault == "too_early":
                f.mem.put(APPROVAL, f.raw)
            if fault == "clock_jump":
                f.now += 3
            if fault == "stall":
                f.tick = f.now - NOW - 5
                f.now = NOW
            if fault == "backwards":
                f.now = NOW - 1
        if f.tick == 15:
            if fault == "old_request":
                f.mem.put(APPROVAL, f.deferred_raw)
            if fault == "wrong_approval":
                f.mem.put(APPROVAL, once.encode("f" * 64, f.now))

    f.control, f.on_wait = control, race
    with pytest.raises(ValueError, match="never replay"):
        f.watch()
    assert not f.trail and not f.names() and not f.samples
    assert len(f.readings) <= 4
    f.free()


@pytest.mark.parametrize("started", [False, True])
def test_missing_decision_never_consumes_the_drain_budget(standby, started):
    f = standby
    f.configure(expires=once.TTL + 3900)
    f.approve_after = 9999
    if not started:
        f.start_after = 9999
    with pytest.raises(ValueError):
        f.watch()
    assert f.tick == (310 if started else 3900)
    assert not f.trail and not f.names()
    f.free()


@pytest.mark.parametrize("fault", ["vanished", "different", "old", "revoked", "uncertain"])
def test_original_execution_must_remain_live_through_drain(standby, fault):
    f = standby
    original = f.control

    def control(window):
        with cut.placement_lock(f.store, e.NODE), cut._request_lock(
                f.store, e.NODE, exclusive=True), f.store.tx():
            pass
        state = original(window)
        if f.tick == 20:
            if fault == "vanished":
                return state._replace(execution=None)
            if fault == "different":
                return state._replace(execution=f.signal._replace(
                    execution_uid="13572468-2345-4123-8123-123456789012"))
            if fault == "old":
                return state._replace(checked_at=NOW + 15)
            if fault == "revoked":
                f.lease = False
            if fault == "uncertain":
                raise TimeoutError("lost execution")
        return state

    f.control = control
    f.state = lambda: "draining" if f.tick < 20 else "retired"
    with pytest.raises(ValueError):
        f.watch()
    assert f.trail == ["verified"] and f.samples == [NOW + 15] and not f.names()
    assert cut.is_held(f.store, e.NODE)


def test_approval_published_during_independent_check_is_used_once(standby):
    f = standby
    original = f.control

    def control(window):
        current = original(window)
        if current.execution is not None and APPROVAL not in f.mem.items:
            f.mem.put(APPROVAL, f.raw)
        return current

    f.control, f.on_wait = control, lambda: None
    f.watch()
    assert f.samples == [NOW + 10] and f.calls == list(range(5))
    assert f.trail.count("verified") == f.names().count(ACK) == 1


def test_never_use_the_handoff_reserve_for_draining(run_once):
    f = run_once
    f.raw = once.encode("a" * 64, NOW - 75599)
    f.mem.put(APPROVAL, f.raw)
    f.state = lambda: "draining"
    with pytest.raises(ValueError):
        f.run()
    assert f.samples == list(range(NOW, NOW + 7081, 5))
    assert not f.names() and not f.calls and cut.is_held(f.store, e.NODE)


def test_mail_observations_do_not_hold_hub_or_worker_locks(run_once):
    f, s = run_once, run_once.store
    calls = []

    def inspect():
        with cut.placement_lock(s, e.NODE), cut._request_lock(s, e.NODE, exclusive=True), s.tx():
            calls.append(f.now)

    f.mem.before_read = inspect
    f.run()
    assert calls and f.calls == list(range(5))


def test_no_first_review_no_bmb_packet(run_once):
    f = run_once
    f.reviewer_pulse = lambda: None
    with pytest.raises(ValueError, match="never replay"):
        f.run()
    assert "bound" in f.trail and not f.names() and not f.calls
    assert cut.is_held(f.store, e.NODE)


def test_nonzero_mail_latency_and_unchanged_export_deadlines(run_once):
    f = run_once
    original = f.mem.get_bucket

    def with_latency(*args, **kwargs):
        f.tick += 0.1
        f.now = NOW + int(f.tick)
        # The independent reviewer renews even while the packet is in flight.
        if "reviewer/lease.json" in f.mem.items and f.now >= f.last_review + 4:
            f.reviewer_pulse()
        return original(*args, **kwargs)

    f.mem.get_bucket = with_latency
    f.run()
    assert f.calls == list(range(5))
