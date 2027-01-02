"""Hands-off owner + reviewer + actual Hub with inert Google and placement doubles."""
import base64
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import pytest

from bmb_eval import enable_once, enable_pool_config as pool, enable_shared as e, scorer_drain as cut
import test_enable_provider_io as sdk
from test_enable_cloud_relay import ACK, APPROVAL, DONE, LEASE, REVOKED
from test_enable_cutover import switch  # noqa: F401
from test_enable_deferred import event  # noqa: F401
from test_enable_invocation import pending, sample
from test_enable_place_once import NOW
from test_enable_pool_release import insert
from test_enable_release_mail import Memory

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from deploy.confidential.enable import invocation, once, owner_job as owner
    from deploy.confidential.enable.release_mail import ReleaseMail
    from tools import enable_cloud_relay, enable_cutover, enable_once_flow as flow
    from tools import enable_once_review as review, enable_place_once
    from tools import enable_once_snapshot as snap


evidence, record, api, cloud = sdk.evidence, sdk.record, sdk.api, sdk.cloud
PROOF, CLEAR = b'{"synthetic":true}', "7" * 64


@pytest.fixture
def setup(switch, cloud, api, monkeypatch):  # noqa: F811
    f, s, c, k = switch, switch.store, cloud, switch.kit
    p, job, execution, env = sample(NOW)
    p.update(not_before=NOW - 10800, expires_at=NOW + 2 * 86400 - 10800)
    f.policy = p
    c.job.update(job)
    c.execution.update(execution)
    c.env.update(env)
    for m in (enable_cloud_relay, flow, k, c.io, snap):
        monkeypatch.setattr(m, "time", f.watcher.time)
    for m in (f.handoff, f.req, enable_place_once):
        monkeypatch.setattr(m, "PROOF", k.sha(PROOF))
    f.mem = Memory()
    f.owner = ReleaseMail(f.mem, "owner")
    f.hub = ReleaseMail(f.mem, "bmb")
    f.independent = ReleaseMail(f.mem, "reviewer")
    f.signed, f.offer, f.delivered, f.received = (Event() for _ in range(4))
    f.fail = None
    f.drain_at = NOW
    f.names = lambda: [name for name, _ in f.mem.writes]
    f.c = c

    def advance(n):
        # Both threads use one virtual clock; only advance while the peer waits.
        if n == 4:
            f.signed.set()
            assert f.offer.wait(5)
        elif n in (1.01, 2):
            f.tick += n
            f.now = NOW + int(f.tick)
        elif n == 1:
            f.delivered.set()
            assert f.received.wait(5)
        else:
            pytest.fail("unexpected owner wait")

    timer = SimpleNamespace(time=lambda: f.now, monotonic=lambda: f.tick, sleep=advance)
    monkeypatch.setattr(owner, "time", timer)
    f.tick, f.now = -7200, NOW - 7200
    f.command = review.stage(f.independent, p, CLEAR, pending=lambda: pending(job),
                             metadata_get=api.get,
                             authorize=lambda a, b: (a, b) == (k.sha(k.canonical(p)), CLEAR))
    f.tick, f.now = 0, NOW
    inst = invocation.verify(p, job, execution, env, now=NOW)
    f.raw = once.encode(inst.binding_sha256, inst.issued_at)
    f.key = enable_cutover._PREFIX + once.parse(f.raw)["nonce"]
    frozen, assemble, bind = f.change.frozen_plan, f.change.review, f.change.bind

    def plan(raw, binding, ticket):
        frozen(raw, binding, ticket)
        f.pins = snap.consume(f.handle, raw, binding, ticket, receipt=f.retirement,
                              current=lambda r, h: f.lease and (r, h) == f.audit)
        f.config.update(seed_generation=f.pins.seed_generation, seed_sha256=f.pins.seed_sha256)
        return pool.canonical(f.config)

    def packet(*args):
        values, zones = assemble(*args)
        values["provenance.json"] = PROOF
        doc = json.loads(values["review.json"])
        assert json.loads(values["retirement.json"])["record_sha256"] == f.handle.retirement_sha256
        doc.update(v7_generation=f.pins.v7_generation, wrapped_generation=f.pins.wrapped_generation)
        values["review.json"] = k.canonical(doc)
        c.raw = values[k.FILE]
        api.rows["carrier"].update(
            size=str(len(c.raw)), md5Hash=base64.b64encode(
                hashlib.md5(c.raw, usedforsecurity=False).digest()).decode(),
            timeCreated=datetime.fromtimestamp(f.now, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
        return values, zones

    def approved(raw, binding, r):
        assert bind(raw, binding, r)
        assert not c.writes and not f.calls and f.lease
        f.window = review.Window(
            f.independent, p, CLEAR, f.raw, generation=r.ticket, review_sha256=r.review_sha256,
            seed_sha256=k.sha(sdk.SEED), issued_at=f.now, expires_at=r.expires_at,
            authorize=lambda b: (b.approval_sha256 == k.sha(f.raw) and b.review_sha256 == r.review_sha256
                                 and b.generation == r.ticket and b.clearance_sha256 == CLEAR
                                 and b.seed_sha256 == k.sha(sdk.SEED) and f.lease))
        return f.maintain(f.window) if hasattr(f, "maintain") else f.window.pulse()

    f.change.frozen_plan, f.change.review, f.change.bind = plan, packet, approved
    active = dict(f.initial)
    del active["removed"]
    s.set_setting(enable_once.LAUNCH, active)
    insert(s, "working", "assigned")
    insert(s, "waiting")
    insert(s, "final", split="test")

    def retire(raw, binding, ticket):
        assert cut.is_held(s, e.NODE) and not c.writes
        assert raw == f.raw and binding == f.binding and s.setting(f.key)[0] == ticket
        if f.now == f.drain_at:
            insert(s, "late")
            return "draining"
        if f.now == f.drain_at + 5:
            with s.tx() as db:
                assert cut.record_result(db, "working", e.NODE, {"old": True})
            return "draining"
        s.set_setting(enable_once.LAUNCH, dict(f.initial, removed=f.now))
        assert s.q("SELECT status FROM submissions WHERE id='working'") == [("done",)]
        f.retirement = snap.Retirement(ticket, k.sha(raw), binding, k.sha(b"retirement"), f.now,
                                       final_saved=True, retired=True, writers_fenced=True)
        expected = snap.Handle(*f.retirement[:4], c.cfg["seed_generation"], k.sha(sdk.SEED),
                               c.review["v7_generation"], c.review["wrapped_generation"])
        f.audit = f.retirement, expected
        f.handle = snap.observe(c.provider, raw, binding, ticket, receipt=f.retirement,
                                authorize=lambda r: f.lease and r == f.retirement,
                                approve=lambda r, h: f.lease and (r, h) == f.audit)
        return "retired"

    def exchange():
        if LEASE not in f.names():
            return
        assert not f.calls and cut.is_held(s, e.NODE)
        insert(s, "during")
        f.offer.set()
        assert f.delivered.wait(5)
        if DONE not in f.mem.items:
            raise ValueError("No receipt")
        f.receipt = f.mem.items[DONE].data
        f.trail.append("delivered")

    f.on_wait = exchange
    f.retire = retire
    f.run = lambda: flow.process_once(s, mail=f.hub, change=f.change, authority=f,
                                      transport=f, inbox=f.inbox, outbox=f.outbox, retirement=retire)
    return f


def owner_side(f):
    try:
        return owner.execute(f.owner, f.c.provider)
    finally:
        f.signed.set()
        f.delivered.set()


@pytest.mark.parametrize("standby", [False, True], ids=["active", "two-hours-later"])
def test_one_invocation_is_enough(setup, standby, monkeypatch):
    f, s = setup, setup.store
    assert f.command.endswith(" --async") and "@" not in f.command
    assert not cut.is_held(s, e.NODE) and not f.c.writes and not f.calls
    with ThreadPoolExecutor(max_workers=2) as pool:
        result = None
        reviewers = []
        first = Event()

        def ready(b):
            assert not first.is_set() and b.generation == f.r.ticket
            first.set()
            return True

        def delivered(b, digest):
            return f.lease and b.generation == f.r.ticket and digest == f.kit.sha(f.receipt)

        def maintain(window):
            reviewers.append(pool.submit(window.maintain, ready=ready, delivered=delivered))
            return first.wait(5)

        def independent_wait(n):
            assert n == 1 and f.received.wait(5)

        monkeypatch.setattr(review, "time", SimpleNamespace(sleep=independent_wait))
        f.maintain = maintain

        def launch():
            nonlocal result
            assert not cut.is_held(s, e.NODE) and not f.calls and not f.c.writes
            assert s.q("SELECT status FROM submissions WHERE id='working'") == [("assigned",)]
            result = pool.submit(owner_side, f)
            assert f.signed.wait(5)
            if result.done():
                result.result()
            assert f.mem.items[APPROVAL].data == f.raw and b"@" not in f.raw
            assert not cut.is_held(s, e.NODE) and not f.c.writes

        def watch():
            from tools import enable_once_control as monitor

            monkeypatch.setattr(monitor, "time", f.watcher.time)
            f.tick, f.now = -7200, NOW - 7200
            f.drain_at = NOW + 10
            window = flow.Window(f.now, f.policy["expires_at"], f.kit.sha(f.kit.canonical(f.policy)), CLEAR)
            waiting, pending_at = [], set()
            exchange = f.on_wait

            def advance():
                if f.now == f.drain_at:
                    launch()
                elif f.now > f.drain_at:
                    exchange()

            def get(path):
                job, execution = deepcopy(f.c.job), deepcopy(f.c.execution)
                if f.now < NOW:
                    assert path == invocation.job_path()
                    waiting.append(f.now)
                    return pending(job)
                if f.now < f.drain_at:
                    assert APPROVAL not in f.mem.items and not cut.is_held(s, e.NODE)
                    pending_at.add(f.now)
                    job["latestCreatedExecution"]["completionStatus"] = "EXECUTION_PENDING"
                    execution["runningCount"] = 0
                    execution.pop("startTime")
                if path == invocation.job_path():
                    return job
                assert path == invocation.control_path(job)
                return execution

            f.on_wait = advance
            control = monitor.Control(window, f.policy, get=get, authorize=lambda w: w == window and f.lease)
            outcome = flow.wait_once(s, mail=f.hub, window=window, control=control, change=f.change,
                                     retirement=f.retire, authority=f, transport=f,
                                     inbox=f.inbox, outbox=f.outbox)
            assert sorted(set(waiting)) == list(range(NOW - 7200, NOW, 5))
            assert pending_at == {NOW, NOW + 5}
            return outcome

        try:
            if standby:
                completed = watch()
            else:
                launch()
                completed = f.run()
        finally:
            f.offer.set()
            f.received.set()
        assert result.result(5) == completed.receipt_sha256 == f.kit.sha(f.receipt)
        assert len(reviewers) == 1 and reviewers[0].result(5) == completed.receipt_sha256
    assert f.c.writes == ["manifest", "condition"]
    assert f.c.reads == [f.kit.SEED] + [f.kit.SEED, f.kit.OBJECT] * 3
    assert f.calls == f.observations == list(range(5))
    assert f.names().count(ACK) == f.names().count(DONE) == f.names().count(APPROVAL) == 1
    assert not cut.is_held(s, e.NODE)
    assert f.handoff.status(s, f.r) == "completed"
    assert s.q("SELECT id,status FROM submissions ORDER BY id") == [
        ("during", "queued"), ("final", "queued"), ("late", "queued"), ("parked", "registered"),
        ("prior", "done"), ("waiting", "queued"), ("working", "done")]
    with pytest.raises(ValueError):
        f.run()
    assert f.calls == list(range(5))


@pytest.mark.parametrize("fault", [
    "wrong-caller", "second-invocation", "execution-ended", "changed-scorer", "missing-seed",
    "existing-release", "unreadable-history", "policy-veto", "wrong-job", "stale-job",
])
def test_before_pause_no_impact_on_active_work(setup, api, fault):  # noqa: F811
    f, c = setup, setup.c
    if fault == "wrong-caller":
        c.execution["creator"] = "other@example.invalid"
    if fault == "second-invocation":
        c.job["executionCount"] = 2
    if fault == "execution-ended":
        c.execution["runningCount"] = 0
        c.execution["completionTime"] = c.execution["createTime"]
    if fault == "changed-scorer":
        c.old["attributeCondition"] = "changed"
    if fault == "missing-seed":
        api.rows["state"]["generation"] = ""
    if fault == "existing-release":
        api.rows["history"]["items"] = [{"name": f.kit.OBJECT, "generation": "1"}]
    if fault == "unreadable-history":
        del api.rows["deleted"]
    if fault == "policy-veto":
        assert review.withdraw(f.independent, veto=lambda: True)
    if fault == "wrong-job":
        c.job["generation"] = "30"
    if fault == "stale-job":
        f.now += 300
    with pytest.raises(ValueError, match="Keep records"):
        owner.execute(f.owner, c.provider)
    assert APPROVAL not in f.names() and not c.writes and not f.calls
    assert not cut.is_held(f.store, e.NODE) and not f.trail
    assert f.store.q("SELECT status FROM submissions WHERE id='working'") == [("assigned",)]
    assert f.store.q("SELECT status FROM submissions WHERE id='waiting'") == [("queued",)]


@pytest.mark.parametrize("fault,expected", [
    ("tampered-proof", 0), ("retired-execution", 0), ("wrong-review", 0),
    ("approval-withdrawn", 0), ("expired-lease", 0), ("lost-upload", 1),
    ("after-create", 1), ("before-patch", 1), ("changed-seed", 1), ("lost-patch", 2),
    ("no-confirmation", 2), ("lost-ack", 2),
])
def test_ambiguous_outcome_halts_without_replaying(setup, fault, expected):
    f, s, c = setup, setup.store, setup.c

    def changed(_):
        name = f.names()[-1]
        if name == LEASE:
            if fault == "tampered-proof":
                f.mem.put("bmb/provenance.json", b'{"other":true}')
            if fault == "wrong-review":
                f.mem.put("reviewer/lease.json", b'{"changed":true}')
            if fault == "retired-execution":
                c.execution["runningCount"] = 0
            if fault == "expired-lease":
                f.now += 15
                f.tick += 15
            if fault == "approval-withdrawn":
                f.mem.put(REVOKED, b"{}")
            if fault in ("lost-upload", "lost-patch"):
                c.faults[fault.replace("-", "_")] = True
        if name == "owner/created.json":
            if fault == "after-create":
                f.mem.put(REVOKED, b"{}")
            if fault == "changed-seed":
                c.faults[f.kit.SEED] = bytes(len(sdk.SEED))
        if name == "owner/started.json" and fault == "before-patch":
            c.job["executionCount"] += 1
        if name == DONE and fault == "no-confirmation":
            f.mem.put(DONE, b"{}")
        if name == ACK and fault == "lost-ack":
            raise TimeoutError

    f.mem.after_upload = changed
    with ThreadPoolExecutor(max_workers=1) as pool:
        result = pool.submit(owner_side, f)
        try:
            assert f.signed.wait(5)
            with pytest.raises(ValueError, match="unconfirmed"):
                f.run()
        finally:
            f.offer.set()
            f.received.set()
        # A lost ACK can be durable for the provider, never a placement grant.
        if fault == "lost-ack":
            assert result.result(5) == f.kit.sha(f.receipt)
        else:
            with pytest.raises(ValueError, match="Keep records"):
                result.result(5)
    assert cut.is_held(s, e.NODE) and not f.calls
    assert s.q("SELECT status FROM submissions WHERE id='working'") == [("done",)]
    assert s.q("SELECT id FROM submissions WHERE status='queued' ORDER BY id") in (
        [("final",), ("late",), ("waiting",)],
        [("during",), ("final",), ("late",), ("waiting",)])
    assert c.writes == ["manifest", "condition"][:expected]
    assert f.names().count(APPROVAL) == 1
    snapshot = list(f.mem.writes)
    with pytest.raises(ValueError):
        f.run()
    assert snapshot == f.mem.writes and not f.calls
