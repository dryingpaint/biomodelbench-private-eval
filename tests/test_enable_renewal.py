"""Synthetic renewal. No VM, cloud calls, credentials, operator services or real data."""

import sqlite3
import time

import pytest
from test_enable_ledger import job, lanes, read_db, result, seeded
import test_enable_pool as startup
from test_enable_pool import boot as boot
from test_enable_pool_release import candidate, insert, install as initial_install, preserved
from test_scorer_drain import setup_enable

from bmb_eval import enable_lanes as api, enable_pool_config as config
from bmb_eval import scorer_drain as cut, enable_shared as e, enable_pool as pool, enable_ledger
from bmb_eval.enable_ledger import Ledger, LedgerError
from bmb_eval.hub import HubStore, TURNS


def install(s, cfg):
    if "parent_sha256" not in cfg:
        return initial_install(s, cfg)
    ticket = cfg["generation"]
    expected = cut.enable_pool_fingerprint(s, ticket, cfg)
    cut.release_enable_pool(s, ticket, cfg, still_authorized=lambda: True,
                            verify_retirement_and_readiness=lambda t, proof, snapshot:
                            (t, proof, snapshot) == (ticket, expected, cfg))


def observed(s):
    """Synthetic observer: exercise the real pending-window claim and busy decisions."""
    def reports(ticket, proof, plan):
        now = time.time()
        observations = []
        with s.tx() as db:
            for i, seen in db.execute("SELECT lane,seen FROM enable_lane_hello ORDER BY lane"):
                poll = f"{1000 + i:032x}"
                r = api.Route(ticket, i, plan["boots"][i], poll, api.digest(plan))
                assert api.claim(db, r, now, TURNS) is None
                assert api.busy(db, r)
                observations.append(cut.RenewalPoll(ticket, proof, i, r.boot, poll, seen, now,
                                                    now, now, 204, ("1",)))
        return tuple(observations)
    return reports


def confirm(s, cfg, *, verify_ready):
    cut.confirm_enable_renewal(s, cfg, verify_ready=verify_ready, still_authorized=lambda: True,
                               observe_polls=observed(s))


def renew(parent, ticket, epoch):
    return dict(
        parent,
        generation=ticket,
        boots=candidate(ticket, 5, epoch)["boots"],
        parent_sha256=api.digest(parent),
    )


def route(c, i):
    return api.Route(c["generation"], i, c["boots"][i], "9" * 32, api.digest(c))


def check_in(s, c, num=5):
    with s.tx() as db:
        for i in range(num):
            api.hello(db, route(c, i), {"held": [], "accepting": True}, time.time(), 120)


@pytest.fixture
def hub(tmp_path, monkeypatch):
    s = HubStore(tmp_path)
    setup_enable(s, monkeypatch)
    first = candidate(cut.prepare_enable_pool(s))
    install(s, first)
    return s, first


def test_preserve_queue_and_archive_idle_generations(hub):
    s, first = hub
    insert(s, "waiting")
    insert(s, "archived", status="done")
    old = first
    for i in (2, 3, 4):
        check_in(s, old)
        before = preserved(s)
        nxt = renew(old, cut.prepare_enable_pool(s), i)
        install(s, nxt)
        assert s.setting(cut.POOL) == nxt
        assert s.setting(config.HISTORY)[-1]["plan"] == old
        assert not s.q("SELECT * FROM enable_lane_hello")
        assert preserved(s) == before
        check_in(s, nxt)
        confirm(s, nxt, verify_ready=lambda *_: True)
        old = nxt
    check_in(s, old)
    t = cut.prepare_enable_pool(s)
    for retired_id in [first["generation"], *first["boots"]]:
        bad = renew(old, t, 5)
        bad["boots"][2] = retired_id
        with pytest.raises(ValueError):
            install(s, bad)
    final = candidate(t, 1, 6)
    install(s, final)
    assert s.setting(cut.POOL) == final and preserved(s) == before


@pytest.mark.parametrize("count", range(5))
def test_all_old_lanes_required(hub, count):
    s, old = hub
    check_in(s, old, count)
    t = cut.prepare_enable_pool(s)
    with pytest.raises(ValueError):
        install(s, renew(old, t, 2))
    assert cut.is_held(s, e.NODE) and s.setting(cut.POOL) == old


@pytest.mark.parametrize(
    "key,value",
    [
        ("source", config.INITIAL_SOURCE),
        ("digest", config.INITIAL_IMAGE),
        ("source", "f" * 40),
        ("seed_sha256", "e" * 64),
        ("digest", "sha256:" + "e" * 64),
        ("seed_generation", "100"),
        ("parent_sha256", "0" * 64),
        ("slots", 1),
    ],
)
def test_no_substitution(hub, key, value):
    s, old = hub
    check_in(s, old)
    new = renew(old, cut.prepare_enable_pool(s), 2)
    new[key] = value
    with pytest.raises(ValueError):
        install(s, new)
    assert s.setting(cut.POOL) == old and cut.is_held(s, e.NODE)


@pytest.mark.parametrize(
    "damage",
    [
        "DELETE FROM submissions WHERE id='waiting'",
        "DELETE FROM settings WHERE key='enable_pool_history:v1'",
        "UPDATE nodes SET last_seen=333",
    ],
)
def test_no_damage_during_atomic_retirement(hub, damage):
    s, old = hub
    insert(s, "waiting")
    check_in(s, old)
    new = renew(old, cut.prepare_enable_pool(s), 2)
    s.q(f"CREATE TRIGGER fixture AFTER DELETE ON enable_lane_hello BEGIN {damage}; END")
    with pytest.raises((ValueError, sqlite3.Error)):
        install(s, new)
    assert cut.is_held(s, e.NODE)
    assert s.setting(cut.POOL) == old and s.setting(config.HISTORY) is None
    assert len(s.q("SELECT * FROM enable_lane_hello")) == 5
    assert s.q("SELECT id FROM submissions WHERE id='waiting'") == [("waiting",)]


def test_missing_history_does_not_allow_claim_or_signing(hub):
    s, first = hub
    check_in(s, first)
    new = renew(first, cut.prepare_enable_pool(s), 2)
    install(s, new)
    check_in(s, new)
    confirm(s, new, verify_ready=lambda *_: True)
    insert(s, "new")
    r = route(new, 0)
    with s.tx() as db:
        pair = api.claim(db, r, 11, TURNS)
        assert pair[0] == "new"
    archive = s.setting(config.HISTORY)
    for bad in (None, [], [dict(archive[0], hello=[])], [dict(archive[0], proof="a" * 64)]):
        s.set_setting(config.HISTORY, bad)
        with s.tx() as db:
            with pytest.raises(api.Conflict):
                api.finish_handout(db, r, pair)
            with pytest.raises(api.Conflict):
                api.claim(db, route(new, 1), 12, TURNS)
    s.set_setting(config.HISTORY, archive)
    with s.tx() as db:
        assert api.finish_handout(db, r, pair)


def worker(s, c, i=0):
    return Ledger(s, c, i, c["boots"][i])


def test_all_sessions_and_receipts_required_for_renewal(tmp_path):
    s, c = seeded(tmp_path, used=29)
    nxt = renew(c, "9" * 32, 2)
    leader, follower = worker(s, nxt), worker(s, nxt, 3)
    with pytest.raises(LedgerError):
        leader.initialize()
    old = lanes(s, c)
    j = job("last", group_id="family")
    assert old[1].reserve(j) == "start"
    assert old[1].authorized(j)
    old[1].finish(j, result(j), counted=True)
    for w in old[:1] + old[2:]:
        w.close()
    with pytest.raises(LedgerError):
        follower.renewal_ready()
    with pytest.raises(LedgerError):
        leader.initialize()
    old[1].posted(j, result(j))
    with pytest.raises(LedgerError):
        leader.initialize()
    old[1].close()
    before = list(s.bucket.history)
    assert follower.renewal_ready() is False
    assert s.bucket.history == before
    leader.initialize()
    assert follower.renewal_ready() is True
    group = lanes(s, nxt)
    assert group[4].reserve(j) == "duplicate"
    extra = job("31st")
    assert group[2].reserve(extra) == "quota"
    rejected = result(extra, "quota_exceeded")
    group[2].finish(extra, rejected, counted=False)
    group[2].posted(extra, rejected)
    for w in group:
        w.close()
    with pytest.raises(LedgerError):
        worker(s, nxt, 3).check()
    third = renew(nxt, "8" * 32, 3)
    future = worker(s, third)
    future.initialize()
    future.check()
    with read_db(future) as db:
        assert db.execute("SELECT COUNT(*) FROM pool_retired").fetchone() == (2,)
        assert db.execute(
            "SELECT COUNT(*) FROM submissions WHERE split='validation'"
        ).fetchone() == (30,)
    with pytest.raises(LedgerError):
        worker(s, c).initialize()


@pytest.mark.parametrize("seen", range(5))
def test_idle_or_unstarted_lane_is_not_a_retirement(tmp_path, seen):
    s, c = seeded(tmp_path, used=1)
    worker(s, c).initialize()
    for i in range(seen):
        peer = worker(s, c, i)
        peer.check()
        peer.close()
    with pytest.raises(LedgerError):
        worker(s, renew(c, "9" * 32, 2)).initialize()


@pytest.mark.parametrize(
    "damage",
    [
        "DELETE FROM submissions WHERE id='old-0'",
        "UPDATE submissions SET split='validation_refused'",
        "UPDATE submissions SET posted=0",
        "DELETE FROM pool_closed WHERE lane=3",
        "DELETE FROM pool_slots WHERE lane=1",
    ],
)
def test_never_migrate_corrupt_state(tmp_path, damage):
    s, c = seeded(tmp_path)
    old = lanes(s, c)
    for w in old:
        w.close()
    worker(s, c)._tx(lambda db: db.execute(damage))
    new = renew(c, "4" * 32, 2)
    before = list(s.bucket.history)
    with pytest.raises(LedgerError):
        worker(s, new, 2).renewal_ready()
    with pytest.raises(LedgerError):
        worker(s, new).initialize()
    assert s.bucket.history == before


@pytest.mark.parametrize(
    "case",
    [
        "no-hello",
        "four",
        "five-only",
        "refused",
        "lost",
        "late",
        "stale",
        "truthy",
        "changed-input",
        "changed-snapshot",
        "changed-history",
        "other-ticket",
    ],
)
def test_no_dispatch_until_five_independently_verified(hub, case, monkeypatch):
    s, first = hub
    check_in(s, first)
    new = renew(first, cut.prepare_enable_pool(s), 2)
    install(s, new)
    insert(s, "patiently-waiting")
    check_in(s, new, {"no-hello": 0, "four": 4}.get(case, 5))
    r = route(new, 0)
    with s.tx() as db:
        assert api.busy(db, r)
        assert api.claim(db, r, 15, TURNS) is None
    if case == "stale":
        s.q("UPDATE enable_lane_hello SET seen=0 WHERE lane=4")
    cfg = dict(new)
    if case == "other-ticket":
        cfg["generation"] = "d" * 32

    def verify(ticket, proof, plan):
        assert ticket == new["generation"] and len(proof) == 64
        assert plan == new
        if case == "refused":
            return False
        if case == "truthy":
            return 1
        if case == "lost":
            raise TimeoutError
        if case == "late":
            tick = time.monotonic()
            monkeypatch.setattr(cut.time, "monotonic", lambda: tick + 31)
        if case == "changed-input":
            cfg["seed_sha256"] = "e" * 64
        if case == "changed-snapshot":
            plan["generation"] = "a" * 32
        if case == "changed-history":
            s.q("UPDATE enable_lane_hello SET accepting=0 WHERE lane=1")
        return True

    with pytest.raises((ValueError, TimeoutError, TypeError)):
        confirm(s, cfg, verify_ready=None if case == "five-only" else verify)
    with s.tx() as db:
        assert api.claim(db, r, 17, TURNS) is None
        assert api.busy(db, r)
    assert s.q("SELECT id FROM submissions WHERE status='queued'") == [("patiently-waiting",)]


@pytest.mark.parametrize("fault", [
    "four", "repeated", "wrong-lane", "bool-lane", "wrong-boot", "wrong-generation",
    "wrong-proof", "wrong-poll", "collision", "reused-hello", "old", "future",
    "non-finite", "stale-inventory", "empty", "idle", "duplicate", "status", "lost",
    "hung", "new-hello", "authority", "missing-verifier",
])
def test_five_heartbeats_are_not_five_active_workers(hub, monkeypatch, fault):
    s, first = hub
    check_in(s, first)
    new = renew(first, cut.prepare_enable_pool(s), 2)
    install(s, new)
    insert(s, "preserved")
    check_in(s, new)
    before = preserved(s)
    now = time.time()
    monkeypatch.setattr(cut.time, "time", lambda: now)

    def poll(*args):
        nonlocal now
        items = observed(s)(*args)
        one = items[-1]
        if fault == "four":
            return items[:4]
        if fault == "lost":
            raise TimeoutError
        if fault == "hung":
            now += 30
        if fault == "new-hello":
            now += 1
            check_in(s, new)
        changed = {
            "repeated": dict(poll=items[0].poll), "wrong-lane": dict(lane=2),
            "bool-lane": dict(lane=True), "wrong-boot": dict(boot=items[0].boot),
            "wrong-generation": dict(generation=first["generation"]),
            "wrong-proof": dict(evidence="f" * 64), "wrong-poll": dict(poll="x" * 32),
            "collision": dict(poll=new["generation"]), "reused-hello": dict(hello_at=now - 1),
            "old": dict(requested_at=one.hello_at - 1), "future": dict(returned_at=now + 1),
            "non-finite": dict(inventory_at=float("nan")),
            "stale-inventory": dict(inventory_at=now - 30), "empty": dict(busy_headers=()),
            "idle": dict(busy_headers=("0",)), "duplicate": dict(busy_headers=("1", "1")),
            "status": dict(status=204.0),
        }
        return items[:-1] + (one._replace(**changed.get(fault, {})),)

    with pytest.raises((ValueError, TimeoutError)):
        cut.confirm_enable_renewal(s, new, verify_ready=lambda *_: True,
                                   observe_polls=None if fault == "missing-verifier" else poll,
                                   still_authorized=lambda: fault != "authority")
    assert preserved(s) == before
    with s.tx() as db:
        assert not cut.renewal_open(db, new)
        assert api.claim(db, route(new, 0), now, TURNS) is None


@pytest.mark.parametrize("clock", ["inventory_at", "requested_at"])
def test_age_checked_through_last_renewal_guard(hub, monkeypatch, clock):
    s, first = hub
    check_in(s, first)
    new = renew(first, cut.prepare_enable_pool(s), 2)
    install(s, new)
    check_in(s, new)
    now = time.time() + 45
    monkeypatch.setattr(cut.time, "time", lambda: now)
    guards = []

    def poll(*args):
        reports = observed(s)(*args)
        return reports[:-1] + (reports[-1]._replace(**{clock: now - 29}),)

    def last_guard():
        nonlocal now
        guards.append(True)
        if len(guards) == 2:
            now += 1
        return True

    with pytest.raises(ValueError):
        cut.confirm_enable_renewal(s, new, verify_ready=lambda *_: True,
                                   observe_polls=poll, still_authorized=last_guard)
    assert len(guards) == 2
    with s.tx() as db:
        assert not cut.renewal_open(db, new)


def test_release_once_after_approval_and_queued_arrival(hub):
    s, first = hub
    check_in(s, first)
    new = renew(first, cut.prepare_enable_pool(s), 2)
    install(s, new)
    check_in(s, new)
    r = route(new, 0)
    with s.tx() as db:
        assert api.busy(db, r)

    def evidence(*_):
        insert(s, "arrived")
        return True

    confirm(s, new, verify_ready=evidence)
    with pytest.raises(ValueError):
        confirm(s, new, verify_ready=lambda *_: pytest.fail("replay"))
    with s.tx() as db:
        pair = api.claim(db, r, 42, TURNS)
        assert pair[0] == "arrived"
        assert api.finish_handout(db, r, pair)


@pytest.mark.parametrize("failure", ["dropped", "rebound", "parked", "completed", "missing-window"])
def test_hold_across_placement(hub, failure):
    s, first = hub
    check_in(s, first)
    insert(s, "waiting")
    insert(s, "past", status="done")
    insert(s, "parked", status="registered")
    new = renew(first, cut.prepare_enable_pool(s), 2)
    install(s, new)
    s.q({
        "dropped": "DELETE FROM submissions WHERE id='waiting'",
        "rebound": "UPDATE submissions SET agent='different' WHERE id='waiting'",
        "parked": "UPDATE submissions SET status='cancelled' WHERE id='parked'",
        "completed": "UPDATE submissions SET result='{}' WHERE id='past'",
        "missing-window": "DELETE FROM settings WHERE key LIKE 'enable_pool_window:%'",
    }[failure])
    check_in(s, new)
    with pytest.raises(ValueError):
        confirm(s, new, verify_ready=lambda *_: pytest.fail("changed while starting"))
    with s.tx() as db:
        assert not cut.renewal_open(db, new)


@pytest.mark.parametrize("phase", ["install", "confirm"])
@pytest.mark.parametrize("revocation", [0, 1])
def test_lease_required_until_commit(hub, phase, revocation):
    s, first = hub
    check_in(s, first)
    new = renew(first, cut.prepare_enable_pool(s), 2)
    votes = iter([True] * revocation + [False])
    if phase == "install":
        with pytest.raises(ValueError):
            cut.release_enable_pool(s, new["generation"], new,
                                    verify_retirement_and_readiness=lambda *_: True,
                                    still_authorized=lambda: next(votes))
        assert s.setting(cut.POOL) == first
        assert s.setting(cut.WINDOW + new["generation"]) is None
    else:
        install(s, new)
        check_in(s, new)
        with pytest.raises(ValueError):
            cut.confirm_enable_renewal(s, new, verify_ready=lambda *_: True,
                                       observe_polls=observed(s),
                                       still_authorized=lambda: next(votes))
        with s.tx() as db:
            assert not cut.renewal_open(db, new)


@pytest.mark.parametrize("at_commit", ["already", "deadline", "heartbeat"])
def test_bounded_wait(hub, monkeypatch, at_commit):
    s, first = hub
    check_in(s, first)
    new = renew(first, cut.prepare_enable_pool(s), 2)
    install(s, new)
    insert(s, "waiting")
    deadline = s.setting(cut.WINDOW + new["generation"])["start"] + cut.WINDOW_S
    now = deadline - {"already": 0, "deadline": 1, "heartbeat": 300}[at_commit]
    monkeypatch.setattr(cut.time, "time", lambda: now)
    check_in(s, new)
    if at_commit == "heartbeat":
        s.q("UPDATE enable_lane_hello SET seen=seen-119 WHERE lane=4")
    checks = []

    def local():
        nonlocal now
        checks.append(True)
        if len(checks) == 2:
            now += 1
        return True

    with pytest.raises(ValueError):
        cut.confirm_enable_renewal(s, new, verify_ready=lambda *_: True, still_authorized=local,
                                   observe_polls=observed(s))
    assert len(checks) == (0 if at_commit == "already" else 2)
    with s.tx() as db:
        assert api.busy(db, route(new, 0)) is (at_commit == "heartbeat")
        assert api.claim(db, route(new, 0), now, TURNS) is None
    assert s.q("SELECT id FROM submissions WHERE status='queued'") == [("waiting",)]


def test_renewed_follower_can_only_finish_delivery(tmp_path, monkeypatch, request):
    s, first = seeded(tmp_path)
    for item in lanes(s, first):
        item.close()
    new = renew(first, "4" * 32, 2)
    original = lanes(s, new)[2]
    j = job("lost")
    assert original.reserve(j) == "start" and original.authorized(j)
    peer = worker(s, new, 2)
    with pytest.raises(LedgerError):
        peer.renewal_ready()
    original.finish(j, result(j), counted=True)
    assert peer.renewal_ready()
    serve = pool._serve
    request.getfixturevalue("boot")
    sent = []
    monkeypatch.setattr(startup, "plan", lambda: new)
    monkeypatch.setattr(peer, "bind_contract", lambda _: None)
    monkeypatch.setattr(enable_ledger, "Ledger", lambda *_: peer)
    monkeypatch.setattr(pool, "_serve", serve)
    monkeypatch.setattr(pool.Client, "result", lambda _, sid, body: sent.append((sid, body)))
    with pytest.raises(LedgerError):
        pool._run(startup.env(2))
    assert sent == [("lost", result(j))] and peer.pending() == []
    with pytest.raises(LedgerError):
        peer.check()
    assert original.reserve(j) == "duplicate"


def test_an_unready_pool_cannot_roll_to_five(hub):
    s, first = hub
    check_in(s, first)
    new = renew(first, cut.prepare_enable_pool(s), 2)
    install(s, new)
    check_in(s, new)
    ticket = cut.prepare_enable_pool(s)
    with pytest.raises(ValueError):
        install(s, renew(new, ticket, 3))
    install(s, candidate(ticket, 1, 4))
    assert s.setting(cut.POOL)["slots"] == 1


def test_retired_dispatch_and_body_are_both_immutable(hub):
    s, first = hub
    check_in(s, first)
    insert(s, "done")
    r = route(first, 1)
    with s.tx() as db:
        j = api.claim(db, r, 20, TURNS)
        assert api.finish_handout(db, r, j)
        body = dict(
            run_id=j[0],
            task=e.TASK,
            split="validation",
            node="sealed",
            contract_version=7,
            bundle_sha256=j[3],
            status="ok",
            headline="cell_rank_r",
            metrics={"cell_rank_r": 0.23, "cell_mae": 1.0},
        )
        api.result(db, r, j[0], body)
    new = renew(first, cut.prepare_enable_pool(s), 2)
    install(s, new)
    check_in(s, new)
    confirm(s, new, verify_ready=lambda *_: True)
    insert(s, "next")
    for sql in [
        "UPDATE enable_lane_claims SET poll=boot",
        "DELETE FROM enable_lane_claims",
        "UPDATE submissions SET result='{}' WHERE id='done'",
        "UPDATE submissions SET agent='other' WHERE id='done'",
        "DELETE FROM submissions WHERE id='done'",
    ]:
        with s.tx() as db:
            db.execute("SAVEPOINT fixture")
            db.execute(sql)
            assert not api.reconciled(db)
            with pytest.raises(api.Conflict):
                api.claim(db, route(new, 1), 43, TURNS)
            db.execute("ROLLBACK TO fixture")
            db.execute("RELEASE fixture")
            assert api.reconciled(db)
