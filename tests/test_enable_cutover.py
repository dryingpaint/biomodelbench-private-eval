"""Offline Hub, synthetic receipts, fake transport; never launch a job."""
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace

import pytest

from bmb_eval import enable_once, enable_placement, enable_pool_config as pool, enable_shared as e
from bmb_eval import hub, scorer_drain as cut
from test_enable_deferred import event  # noqa: F401
from test_enable_place_once import NOW
from test_enable_pool_release import candidate, insert
from test_hub_store import _bundle

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from deploy.confidential.enable import once
    from tools import enable_cutover as op, enable_exchange as exchange


@pytest.fixture
def switch(event, monkeypatch):  # noqa: F811
    f, s = event, event.store
    monkeypatch.setattr(op, "time", f.watcher.time)
    f.deferred_raw = f.raw
    f.raw = once.encode("a" * 64, NOW - 3600)
    f.key = op._PREFIX + "a" * 32
    f.initial = s.setting(enable_once.LAUNCH)
    f.change.reserve = f.change.verify
    kit, h = f.kit, f.handoff

    def verify(raw, binding, ticket, phase):
        assert raw == f.raw and binding == f.binding
        assert s.setting(f.key)[:2] == [ticket, binding] and cut.is_held(s, e.NODE)
        with cut.placement_lock(s, e.NODE), cut._request_lock(s, e.NODE, exclusive=True), s.tx():
            pass  # Calls to the independent authority never block the writer.
        f.trail.append(phase)
        return True

    def review(raw, binding, ticket, proof):
        verify(raw, binding, ticket, "reviewed")
        folder = f.inbox / ticket
        folder.mkdir(mode=0o700, parents=True)
        f.path = folder / exchange.FILE
        manifest = pool.canonical(f.config).encode()
        pins = dict(generation=ticket, hub_fingerprint=proof, manifest_sha256=kit.sha(manifest))
        packet = {kit.FILE: manifest, "provenance.json": b"synthetic-provenance"}
        doc = dict(pins, source=kit.REPO + h.SOURCE, image=kit.IMAGE + h.DIGEST,
                   provenance_sha256=h.PROOF, v7_package_sha256=kit.V7,
                   v7_generation="123", wrapped_generation="321", issued_at=f.now,
                   expires_at=f.now + 3400)
        for kind in ("retirement", "readiness"):
            data = kit.canonical(dict(pins, kind=kind, record_sha256=kit.sha(kind.encode())))
            packet[kind + ".json"] = data
            doc[kind + "_sha256"] = kit.sha(data)
        packet["review.json"] = kit.canonical(doc)
        f.packet = packet
        return packet, f.zones

    def bind(raw, binding, r):
        f.r = r
        return verify(raw, binding, r.ticket, "bound")

    def arrive():
        r = f.r
        assert h.status(s, r) == "polling" and cut.is_held(s, e.NODE)
        f.trail.append("delivered")
        insert(s, "during")
        f.receipt = kit.canonical(dict(
            schema="enable-owner-swap/v1", generation=r.ticket, hub_fingerprint=r.fingerprint,
            manifest_sha256=r.manifest_sha256, review_sha256=r.review_sha256,
            image_digest=h.DIGEST, object_generation="987", verified_at=f.now,
        ))

    def current(r, c, phase):
        assert r == f.r and c.receipt_sha256 == kit.sha(f.receipt)
        f.trail.append(phase)
        if phase == "placement":
            f.plan = enable_placement.plan(s, zones=f.zones)
        return True

    f.change.retired = lambda *args: verify(*args, "retired")
    f.change.review, f.change.bind = review, bind
    f.arrive, f.verify_current = arrive, current
    f.start = lambda: op.prepare(s, f.raw, change=f.change)
    f.finish = lambda ticket: op.complete(s, f.raw, ticket, change=f.change, authority=f, transport=f,
                                          inbox=f.inbox, outbox=f.outbox)
    return f


def test_finish_active_then_resume_exact_backlog(switch):
    f, s = switch, switch.store
    active = dict(f.initial)
    del active["removed"]
    s.set_setting(enable_once.LAUNCH, active)
    insert(s, "working", "assigned")
    insert(s, "waiting")
    insert(s, "final", split="test")
    ticket = f.start()
    assert cut.is_held(s, e.NODE)
    assert "new_intake" not in s.setting(cut.CUT + ticket)
    insert(s, "after")
    with pytest.raises(ValueError):
        f.finish(ticket)
    with s.tx() as db:
        assert cut.record_result(db, "working", e.NODE, {"legacy": True})
    with pytest.raises(ValueError):
        f.finish(ticket)
    s.set_setting(enable_once.LAUNCH, dict(f.initial, removed=NOW))
    assert f.trail == ["verified"]
    completion = f.finish(ticket)
    assert completion.receipt_sha256 == f.kit.sha(f.receipt)
    assert f.handoff.status(s, f.r) == "completed" and not cut.is_held(s, e.NODE)
    assert f.calls == list(range(5))
    assert f.trail == ["verified", "retired", "reviewed", "bound", "delivered",
                       "completion", "release", "placement", "ready"]
    assert s.q("SELECT id,status FROM submissions ORDER BY id") == [
        ("after", "queued"), ("during", "queued"), ("final", "queued"), ("parked", "registered"),
        ("prior", "done"), ("waiting", "queued"), ("working", "done")]
    with pytest.raises(ValueError):
        f.start()
    with pytest.raises(ValueError):
        f.finish(ticket)
    assert f.calls == list(range(5))


@pytest.mark.parametrize("case", [
    "request", "forged", "wrong_executor", "late", "future", "wrong_issuer", "missing_change",
    "refused", "revoked", "stale", "backwards", "drift", "busy", "pending", "partial",
    "live_removed", "unclear", "before_launch", "prior_generation", "interrupted",
])
def test_refuse_before_claims_pause(switch, case, monkeypatch):
    f, s = switch, switch.store
    if case == "request":
        f.raw = f.deferred_raw
    if case == "forged":
        f.raw = f.raw.replace(b'"slots":5', b'"slots":6')
    if case == "wrong_executor":
        f.raw = f.raw.replace(b"aa", b"bb", 1)
    if case == "late":
        f.raw = once.encode("a" * 64, NOW - 21 * 3600)
    if case == "future":
        f.raw = once.encode("a" * 64, NOW + 1)
    if case == "wrong_issuer":
        monkeypatch.setattr(f.handoff, "SOURCE", "b" * 40)
    if case == "missing_change":
        del f.change.retired
    if case == "refused":
        f.change.reserve = lambda *_: 1
    if case == "revoked":
        f.change.current = lambda *_: False
    if case in ("stale", "backwards", "drift", "busy"):
        def changed(*args):
            f.change.verify(*args)
            if case == "drift":
                s.set_setting("confidential", {"other": True})
            if case == "busy":
                insert(s, "new", "uploading")
            if case == "stale":
                f.now += 30
                f.tick += 30
            if case == "backwards":
                f.now -= 1
            return True
        f.change.reserve = changed
    if case == "pending":
        insert(s, "new", "uploading_final")
    if case == "partial":
        insert(s, "unresolved")
        s.q("UPDATE submissions SET assigned=1 WHERE id='unresolved'")
    if case == "live_removed":
        insert(s, "still_working", "assigned")
    if case == "unclear":
        s.set_setting(enable_once.LAUNCH, dict(f.initial, state="launching"))
    if case == "before_launch":
        s.set_setting(enable_once.LAUNCH, dict(f.initial, removed=NOW - 2000))
    if case == "prior_generation":
        s.set_setting(cut.GENERATION + e.NODE, "5" * 32)
    if case == "interrupted":
        # Losing authority after the two guards are written rolls everything back.
        checks = iter((True, True, False))
        f.change.current = lambda *_: next(checks)
    with pytest.raises(ValueError):
        f.start()
    f.free()
    assert not s.q("SELECT key FROM settings WHERE key GLOB 'enable_handoff*' OR key GLOB 'scoring_cut:id:*'")


@pytest.mark.parametrize("missing", [None, cut.HANDOFF, cut.HANDOFF_PIN])
def test_neither_release_nor_arm_can_bypass_review(switch, missing):
    f, s = switch, switch.store
    ticket = f.start()
    if missing:
        s.q("DELETE FROM settings WHERE key=?", (missing + ticket,))
    cfg = dict(candidate(ticket), source=f.handoff.SOURCE, digest=f.handoff.DIGEST)
    proof = cut.enable_pool_fingerprint(s, ticket, cfg)
    with pytest.raises(ValueError):
        cut.release_enable_pool(s, ticket, cfg, verify_retirement_and_readiness=lambda *_: True)
    with pytest.raises(ValueError):
        f.handoff.arm(s, ticket, cfg, fingerprint=proof, review_sha256="b" * 64,
                      manifest_sha256=f.kit.sha(pool.canonical(cfg).encode()), expires_at=NOW + 3400,
                      zones=f.zones)
    if missing:
        with pytest.raises(ValueError):
            f.finish(ticket)
    assert cut.is_held(s, e.NODE) and not s.setting(pool.SETTING)


@pytest.mark.parametrize("case", [
    "other_ticket", "other_decision", "edited", "missing", "prior", "queue", "retirement",
    "recent_heartbeat", "identity", "review", "bind", "clock", "expired", "denied", "changed",
    "wrong_generation", "old_source", "renewal", "revoked", "late_revocation", "lost_stamp",
    "crash_after_arm", "uncertain_offer", "late_upload",
])
def test_inconclusive_drain_never_releases(switch, case, monkeypatch):
    f, s = switch, switch.store
    insert(s, "waiting")
    ticket = f.start()
    with pytest.raises(ValueError):
        f.start()
    if case == "other_ticket":
        ticket = "9" * 32
    if case == "other_decision":
        f.raw = once.encode("a" * 32 + "b" * 32, NOW - 3600)
    if case == "edited":
        s.set_setting(cut.CUT + ticket, dict(s.setting(cut.CUT + ticket), waiting=[]))
    if case == "missing":
        s.q("DELETE FROM settings WHERE key=?", (f.key,))
    if case == "prior":
        s.q("UPDATE submissions SET result='{}' WHERE id='prior'")
    if case == "queue":
        s.q("UPDATE submissions SET agent='replacement' WHERE id='waiting'")
    if case == "retirement":
        f.change.retired = lambda *_: 1
    if case == "recent_heartbeat":
        s.q("UPDATE nodes SET last_seen=?", (NOW,))
    if case == "identity":
        s.set_setting(enable_once.LAUNCH, dict(f.initial, enable_target=dict(
            id="456", zone=f.initial["zone"])))
    if case == "review":
        f.change.review = lambda *_: ({}, f.zones)
    if case == "bind":
        f.change.bind = lambda *_: False
    if case == "clock":
        f.now -= 1
    if case == "expired":
        f.now += 86400 - 3600 - 3720
    if case == "denied":
        f.wave_approved = lambda *_: False
    if case in ("changed", "lost_stamp", "late_upload", "late_revocation"):
        bind = f.change.bind

        def changed(*args):
            bind(*args)
            if case == "changed":
                s.q("UPDATE nodes SET last_seen=?", (NOW - 200,))
            if case == "lost_stamp":
                s.q("DELETE FROM settings WHERE key=?", (f.key,))
            if case == "late_upload":
                insert(s, "uploading", "uploading")
            if case == "late_revocation":
                f.lease = False
            return True
        f.change.bind = changed
    if case in ("wrong_generation", "old_source", "renewal"):
        plan = f.change.frozen_plan

        def wrong(*args):
            obj = json.loads(plan(*args))
            obj.update({"wrong_generation": dict(generation="3" * 32), "old_source": dict(source="c" * 40),
                        "renewal": dict(parent_sha256="8" * 64)}[case])
            return json.dumps(obj, sort_keys=True, separators=(",", ":"))
        f.change.frozen_plan = wrong
    if case == "revoked":
        f.lease = False
    if case == "crash_after_arm":
        arm = f.handoff._arm_tx

        def interrupt(*args):
            arm(*args)
            raise RuntimeError("never exported")
        monkeypatch.setattr(f.handoff, "_arm_tx", interrupt)
    if case == "uncertain_offer":
        f.forward = lambda *_: False
    for _ in range(2):
        with pytest.raises(ValueError, match="unconfirmed"):
            f.finish(ticket)
    assert f.trail.count("retired") <= 1 and f.trail.count("bound") <= 1
    assert not f.calls and cut.is_held(s, e.NODE) and not s.setting(pool.SETTING)
    assert s.q("SELECT status FROM submissions WHERE id='waiting'") == [("queued",)]


def test_no_consumer_can_enter_twice_during_review(switch):
    f, s = switch, switch.store
    ticket = f.start()
    retirement = f.change.retired

    def competing(*args):
        retirement(*args)
        with pytest.raises(ValueError):
            f.finish(ticket)
        with pytest.raises(ValueError):
            cut.release_enable_pool(s, ticket, candidate(ticket), verify_retirement_and_readiness=lambda *_: True)
        insert(s, "new-while-locked-out")
        return True
    f.change.retired = competing
    f.finish(ticket)
    assert f.trail.count("retired") == f.trail.count("bound") == f.trail.count("delivered") == 1
    assert f.calls == list(range(5))
    assert s.q("SELECT status FROM submissions WHERE id='new-while-locked-out'") == [("queued",)]


def test_assignment_wins_before_hold_and_queue_arrives_during_review(switch):
    f, s = switch, switch.store
    active = dict(f.initial)
    del active["removed"]
    s.set_setting(enable_once.LAUNCH, active)
    reserve, bind = f.change.reserve, f.change.bind

    def claim(*args):
        assert reserve(*args) is True
        insert(s, "won", "assigned")
        return True

    def late(*args):
        assert bind(*args) is True
        insert(s, "late")
        return True

    f.change.reserve, f.change.bind = claim, late
    ticket = f.start()
    assert len(s.setting(cut.CUT + ticket)["original"]) == 1
    with s.tx() as db:
        assert cut.record_result(db, "won", e.NODE, {"legacy": True})
    s.set_setting(enable_once.LAUNCH, dict(f.initial, removed=NOW))
    f.now += 2700
    f.tick += 2700
    f.finish(ticket)
    assert s.q("SELECT id,status FROM submissions WHERE id IN ('won', 'late') ORDER BY id") == [
        ("late", "queued"), ("won", "done")]
    assert not cut.is_held(s, e.NODE)
    assert f.calls == list(range(5))


@pytest.mark.parametrize("family", [False, True])
@pytest.mark.parametrize("final", [False, True])
@pytest.mark.parametrize("when", ["before", "drain", "after"])
def test_original_hub_commit_and_retry_keep_one_identity(switch, monkeypatch, when, family, final):
    f, s = switch, switch.store
    monkeypatch.setattr(hub.release, "info", lambda *_: {})
    monkeypatch.setattr(hub, "sandbox_stamp", lambda *_: "offline")
    monkeypatch.setattr(hub, "code_tarball", lambda *_: None)
    monkeypatch.setattr(hub, "Presigner", lambda *_: SimpleNamespace(warm=lambda *_: None))
    monkeypatch.setattr(hub, "missing_blobs", lambda *_: [])
    handler = hub.make_handler(s, None, "offline", s.state, 1)
    request = handler.__new__(handler)
    request._bearer = lambda: "fixture-only"
    replies = []
    request._send = lambda status, *a, **kw: replies.append(status)
    agent = "suite/client"
    s.add_agent(agent, evaluations=1)
    tasks = ["sibling", e.TASK] if family else [e.TASK]
    if when != "before":
        ticket = f.start()
    if when == "after":
        f.finish(ticket)
    s.add_submission("original", tasks, agent, _bundle()[0], family, final, checked_client=True)
    request._commit(agent, "original")
    assert replies == [202]
    if when == "before":
        ticket = f.start()
    if when != "after":
        f.finish(ticket)
    request._commit(agent, "original")
    assert replies == [202, 200] and s.budget(agent) == (1, int(not final))
    assert dict(s.q("SELECT task,status FROM submissions WHERE agent=?", (agent,))) == {
        task: "registered" if final else "queued" for task in tasks}
    assert not s.q("SELECT 1 FROM sqlite_master WHERE name GLOB 'enable_intake_v1*'")


@pytest.mark.parametrize("skipped", [cut.CUT, cut.HANDOFF, cut.HANDOFF_PIN, op._PREFIX])
def test_stopped_marker_insert_rolls_back_whole_drain(switch, skipped):
    f, s = switch, switch.store
    s.q(f"CREATE TRIGGER skip BEFORE INSERT ON settings WHEN NEW.key GLOB '{skipped}*' "
        "BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(ValueError):
        f.start()
    assert not s.q("SELECT key FROM settings WHERE key GLOB 'enable_handoff*' OR key GLOB 'scoring_cut:*'")
    f.free()


def test_overlapping_prepare_cannot_take_two_tickets(switch):
    f, s = switch, switch.store
    # Even on overlapping affirmative answers the local boundary admits one.
    overlap = Barrier(2, timeout=5)

    def concurrent(raw, binding):
        assert raw == f.raw
        f.binding = binding
        overlap.wait()
        return True

    def enter(_):
        try:
            return f.start()
        except ValueError:
            return None

    f.change.reserve = concurrent
    with ThreadPoolExecutor(max_workers=2) as callers:
        tickets = list(filter(None, callers.map(enter, range(2))))
    assert tickets == [s.setting(cut.NODE + e.NODE)] == [s.setting(f.key)[0]]
    f.finish(tickets[0])
    assert f.calls == list(range(5))


@pytest.mark.parametrize("case", [
    cut.HANDOFF, cut.HANDOFF_PIN, op._PREFIX, "enable_intake_v1", "enable_pending_uploads_v2",
])
def test_never_adopt_an_orphaned_operation(switch, case):
    f, s = switch, switch.store
    if case.endswith(":"):
        s.set_setting(case + "b" * 32, None)
    else:
        s.q(f"CREATE TABLE {case} (sid TEXT)")
    with pytest.raises(ValueError):
        f.start()
    assert not f.trail
    f.free()
