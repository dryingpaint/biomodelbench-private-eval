"""Synthetic local Hub transactions only. No workers, credentials, HTTP or provider SDKs."""

import json
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from email.message import Message
from types import SimpleNamespace

import pytest
from test_scorer_drain import KEY, setup_enable

from bmb_eval import enable_lanes as lanes, enable_once, enable_pool_config as pool
from bmb_eval import enable_shared as e, scorer_drain as cut
from bmb_eval.hub import HubStore, TURNS

GEN = cut.GENERATION + e.NODE


@pytest.fixture
def store(tmp_path, monkeypatch):
    s = HubStore(tmp_path)
    setup_enable(s, monkeypatch)
    return s


def candidate(ticket, slots=5, epoch=1):
    return dict(
        generation=ticket,
        slots=slots,
        boots=[f"{epoch * 10 + lane:032x}" for lane in range(slots)],
        digest="sha256:" + "a" * 64,
        source="b" * 40,
        seed_generation="1",
        seed_sha256="d" * 64,
    )


def install(s, config, verify=None):
    ticket = config["generation"]
    if verify is None:
        expected = cut.enable_pool_fingerprint(s, ticket, config)

        def fixture(t, fingerprint, plan):
            assert len(fingerprint) == 64
            assert plan is not config and plan["boots"] is not config["boots"]
            return (t, fingerprint, plan) == (ticket, expected, config)

        verify = fixture
    cut.release_enable_pool(s, ticket, config, verify_retirement_and_readiness=verify)


def insert(s, sid, status="queued", *, split="validation", agent="fixture", kind="agent"):
    owner = e.NODE if status in ("assigned", "done") else None
    s.q(
        "INSERT INTO submissions(id,agent,task,created,status,manifest_id,node_id,assigned,"
        "result,split,kind) VALUES (?,?,?,1,?,?,?,?,?,?,?)",
        (
            sid,
            agent,
            e.TASK,
            status,
            "c" * 64,
            owner,
            2 if owner else None,
            '{"historical":true}' if status == "done" else None,
            split,
            kind,
        ),
    )


def preserved(s):
    return {
        table: s.q(f"SELECT * FROM {table} ORDER BY rowid")
        for table in ("submissions", "enrollments", "nodes", "node_tasks", "agents", "manifests")
    }


def test_drain_conserves_queue_receipts_history_and_approvals(store):
    s = store
    settings = dict(s.q("SELECT * FROM settings"))
    for status in ("registered", "cancelled", "done", "queued", "assigned"):
        insert(s, status, status)
    insert(s, "test", split="test")
    insert(s, "baseline", kind="baseline")
    insert(s, "score", agent="fixture:score")
    ticket = cut.prepare_enable_pool(s)
    config = candidate(ticket)
    assert cut.placement_blocked(s, e.NODE) and cut.reconnect_held(s)
    assert not s.q("SELECT id FROM submissions WHERE " + cut.CAN_RECOVER)
    with pytest.raises(ValueError):
        install(s, config, lambda *_: pytest.fail("still assigned"))
    with s.tx() as db:
        assert cut.record_result(db, "assigned", e.NODE, {"legacy": True})
        assert not cut.record_result(db, "assigned", e.NODE, {"legacy": False})
    insert(s, "late")
    fp = cut.enable_pool_fingerprint(s, ticket, config)

    def verify(t, fingerprint, plan):
        assert (t, fingerprint, plan) == (ticket, fp, config)
        assert s.setting(cut.POOL) is None and cut.generation(s, e.NODE) is None
        # A fresh transaction here also proves the verifier does not hold the writer lock.
        with s.tx():
            pass
        insert(s, "still-accepting")
        snapshot.update(preserved(s))
        return True

    snapshot = {}
    install(s, config, verify)
    assert preserved(s) == snapshot
    assert not cut.is_held(s, e.NODE) and cut.generation(s, e.NODE) == ticket
    assert dict(s.q("SELECT * FROM settings")) == {
        **settings,
        GEN: json.dumps(ticket),
        cut.POOL: pool.canonical(config),
    }
    with pytest.raises(ValueError):
        install(s, config)


def test_no_stock_release_or_implicit_legacy_conversion(store):
    s = store
    ticket = cut.begin(s, tasks=[e.TASK], nodes=[e.NODE])
    with pytest.raises(ValueError):
        install(s, candidate(ticket))
    cut.release(s, ticket, verify_retirement_and_readiness=lambda *_: True)
    assert s.setting(cut.POOL) is None
    for n, slots in enumerate((5, 1), 1):
        ticket = (
            cut.prepare_enable_pool(s) if n != 2 else cut.begin(s, tasks=[e.TASK], nodes=[e.NODE])
        )
        old = s.setting(cut.POOL)
        with pytest.raises(ValueError):
            cut.release(s, ticket, verify_retirement_and_readiness=lambda *_: True)
        if old:
            reused = candidate(ticket, slots, n)
            reused["boots"][0] = old["boots"][0]
            with pytest.raises(ValueError):
                install(s, reused)
        assert cut.is_held(s, e.NODE) and s.setting(cut.POOL) == old
        config = candidate(ticket, slots, n)
        install(s, config)
        assert s.setting(cut.POOL) == config and cut.generation(s, e.NODE) == ticket


@pytest.mark.parametrize("slots", [1, 5])
def test_one_lane_is_terminal_even_from_an_ordinary_hold(store, slots):
    first = candidate(cut.prepare_enable_pool(store), 1)
    install(store, first)
    with pytest.raises(ValueError):
        cut.prepare_enable_pool(store)
    assert not cut.is_held(store, e.NODE)
    # The generic safety hold is still possible. It is never an upgrade.
    ticket = cut.begin(store, tasks=[e.TASK], nodes=[e.NODE])
    with pytest.raises(ValueError):
        install(store, candidate(ticket, slots, 2), lambda *_: pytest.fail("terminal pool"))
    with pytest.raises(ValueError):
        cut.release(store, ticket, verify_retirement_and_readiness=lambda *_: True)
    assert store.setting(cut.POOL) == first and cut.is_held(store, e.NODE)


@pytest.mark.parametrize("change", ["five", "seed-generation", "seed-digest", "same-boot"])
def test_only_five_to_one_with_unchanged_ledger_and_fresh_boot(store, change):
    first = candidate(cut.prepare_enable_pool(store))
    install(store, first)
    ticket = cut.prepare_enable_pool(store)
    other = candidate(ticket, 5 if change == "five" else 1, 2)
    if change == "seed-generation":
        other["seed_generation"] = "2"
    elif change == "seed-digest":
        other["seed_sha256"] = "a" * 64
    elif change == "same-boot":
        other["boots"] = first["boots"][:1]
    with pytest.raises(ValueError):
        install(store, other, lambda *_: pytest.fail("invalid ledger transition"))
    assert store.setting(cut.POOL) == first and cut.is_held(store, e.NODE)
    install(store, candidate(ticket, 1, 2))


@pytest.mark.parametrize("reply", [False, 1, "ok", None, {}, ["yes"]])
def test_no_default_or_implicit_proof(store, reply):
    ticket = cut.prepare_enable_pool(store)
    config = candidate(ticket)
    with pytest.raises(TypeError):
        cut.release_enable_pool(store, ticket, config)
    with pytest.raises(ValueError):
        install(store, config, lambda *_: reply)
    assert cut.is_held(store, e.NODE) and store.setting(cut.POOL) is None


def test_approval_commits_to_the_ordered_exact_configuration(store):
    s = store
    ticket = cut.prepare_enable_pool(s)
    config = candidate(ticket)
    fp = cut.enable_pool_fingerprint(s, ticket, config)
    assert cut.enable_pool_fingerprint(s, ticket, dict(reversed(list(config.items())))) == fp
    for other in (
        candidate(ticket, 1),
        dict(config, boots=config["boots"][::-1]),
        dict(config, seed_generation="2"),
        dict(config, seed_sha256="9" * 64),
        dict(config, source="e" * 40),
        dict(config, digest="sha256:" + "7" * 64),
    ):
        with pytest.raises(ValueError):
            install(s, other, lambda _, proof, plan: proof == fp)
    for other in (
        dict(config, extra=True),
        dict(config, slots=True),
        dict(config, digest=e.DIGEST),
        dict(config, generation="f" * 32),
        dict(config, boots=["a" * 32] * 5),
    ):
        with pytest.raises(ValueError):
            cut.enable_pool_fingerprint(s, ticket, other)
    assert cut.is_held(s, e.NODE)


@pytest.mark.parametrize("side", ["candidate", "verifier"])
def test_neither_side_can_rebind_a_checked_plan(store, side):
    config = candidate(cut.prepare_enable_pool(store))

    def verify(_, proof, snapshot):
        (snapshot if side == "verifier" else config)["boots"].reverse()
        return True

    with pytest.raises(ValueError):
        install(store, config, verify)
    assert cut.is_held(store, e.NODE)


@pytest.mark.parametrize(
    "key,value",
    [
        (cut.UPLOAD, None),
        (cut.NOTIFIED, False),
        (enable_once.LEASE, None),
        (e.SETTING, e.INTAKE),
        (e.HISTORY, e.ACTIVE),
        ("sealed_network", "wrong"),
        (GEN, "1" * 32),
        (cut.POOL, None),
        (enable_once.LAUNCH, {"at": 1}),
        (enable_once.LAUNCH, {"at": 1, "removed": 0}),
        (enable_once.LAUNCH, {"at": 1, "removed": True}),
        (enable_once.LAUNCH, {"at": 1, "removed": 3, "cleanup_retry_after": 0}),
        (enable_once.LAUNCH, {"at": 1, "removed": 3, "state": "waiting"}),
        (enable_once.LAUNCH, {"at": 1, "removed": 3, "error": "ambiguous"}),
    ],
)
def test_transition_state_cannot_drift(store, key, value):
    config = candidate(cut.prepare_enable_pool(store))

    def drift(*_):
        store.set_setting(key, value)
        return True

    with pytest.raises(ValueError):
        install(store, config, drift)
    assert cut.is_held(store, e.NODE)


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE nodes SET last_seen=321",
        "UPDATE nodes SET secret_sha256='replacement'",
        "UPDATE nodes SET accepting=0",
        "UPDATE nodes SET confidential='{}'",
        "UPDATE enrollments SET code='replacement'",
        "UPDATE enrollments SET version=6",
        "INSERT INTO enrollments(code,task,files,created) SELECT 'other',task,files,0 FROM enrollments",
        "UPDATE submissions SET status='assigned' WHERE id='queued'",
        "UPDATE submissions SET group_id='x' WHERE id='queued'",
        "UPDATE submissions SET assigned=3 WHERE id='queued'",
        "UPDATE submissions SET result='{}' WHERE id='done'",
        "DELETE FROM submissions WHERE id='registered'",
        "DELETE FROM submissions WHERE id='queued'",
        "INSERT INTO enable_lane_hello VALUES(0,'new',3,1)",
    ],
)
def test_fresh_proof_invalidated_by_late_arrivals_or_history_edits(store, sql):
    for status in ("done", "queued", "registered"):
        insert(store, status, status)
    config = candidate(cut.prepare_enable_pool(store))

    def drift(*_):
        store.q(sql)
        return True

    with pytest.raises(ValueError):
        install(store, config, drift)
    assert cut.is_held(store, e.NODE) and store.setting(cut.POOL) is None


@pytest.mark.parametrize(
    "status",
    ["uploading", "uploading_final", "once_starting", "once_ready", "once_claimed", "queued"],
)
def test_never_release_across_an_upload_or_one_shot(store, status):
    config = candidate(cut.prepare_enable_pool(store))
    insert(store, "pending", status, agent=enable_once.PREFIX + "fixture")
    with pytest.raises(ValueError):
        install(store, config, lambda *_: pytest.fail("not drained"))
    assert cut.is_held(store, e.NODE)


def test_release_requires_valid_prior_removal_even_with_operator_callback(store):
    s = store
    s.set_setting(enable_once.LAUNCH, {"at": 1})
    config = candidate(cut.prepare_enable_pool(s))
    with pytest.raises(ValueError):
        install(s, config, lambda *_: True)
    s.set_setting(enable_once.LAUNCH, {"at": 1, "removed": 4})
    install(s, config)


@pytest.mark.parametrize("change", ["erase", "new-id", "new-start"])
def test_retirement_cannot_hide_or_replace_a_known_launch(store, change):
    launch = {"at": 1, "enable_target": {"id": "123", "zone": "synthetic"}}
    store.set_setting(enable_once.LAUNCH, launch)
    config = candidate(cut.prepare_enable_pool(store))
    if change == "erase":
        store.q("DELETE FROM settings WHERE key=?", (enable_once.LAUNCH,))
    else:
        if change == "new-id":
            launch["enable_target"]["id"] = "456"
        else:
            launch["at"] = 2
        store.set_setting(enable_once.LAUNCH, dict(launch, removed=3))
    with pytest.raises(ValueError):
        install(store, config, lambda *_: pytest.fail("wrong launch"))
    assert cut.is_held(store, e.NODE)


def test_queue_added_during_drain_cannot_disappear_during_verification(store):
    config = candidate(cut.prepare_enable_pool(store))
    insert(store, "during-drain")

    def lose(*_):
        store.q("DELETE FROM submissions WHERE id='during-drain'")
        return True

    with pytest.raises(ValueError):
        install(store, config, lose)
    assert cut.is_held(store, e.NODE)


def test_verifier_exception_keeps_prior_fleet_and_cut_intact(store):
    prior = candidate(cut.prepare_enable_pool(store))
    install(store, prior)
    successor = candidate(cut.prepare_enable_pool(store), 1, 2)

    def unavailable(*_):
        raise TimeoutError("synthetic verifier failed")

    with pytest.raises(TimeoutError):
        install(store, successor, unavailable)
    assert cut.is_held(store, e.NODE) and store.setting(cut.POOL) == prior
    assert cut.generation(store, e.NODE) == prior["generation"]


@pytest.mark.parametrize("busy", ["placement", "old-request"])
def test_switch_must_exclude_the_live_request_or_placement(store, busy):
    s = store
    config = candidate(cut.prepare_enable_pool(s))
    lock = (
        cut.placement_lock(s, e.NODE)
        if busy == "placement"
        else cut._request_lock(s, e.NODE, exclusive=False)
    )
    with lock, pytest.raises(ValueError):
        install(s, config)
    assert cut.is_held(s, e.NODE)
    install(s, config)


@pytest.mark.parametrize("pooled", [True, False])
def test_poll_during_placement_cannot_report_an_idle_pool(store, pooled):
    if pooled:
        ticket = cut.prepare_enable_pool(store)
        install(store, candidate(ticket))
    else:
        ticket = cut.begin(store, tasks=[e.TASK], nodes=[e.NODE])
        cut.release(store, ticket, verify_retirement_and_readiness=lambda *_: True)
    headers = Message()
    headers[cut.HEADER] = ticket
    handler = SimpleNamespace(
        _bearer=lambda: KEY,
        headers=headers,
        _send=lambda code: (code, None),
        _err=lambda code, name, text: (code, name),
    )

    @cut.current_worker(store, claim=True)
    def poll(_):
        pytest.fail("a locked poll must not reach dispatch")

    with cut.placement_lock(store, e.NODE):
        assert poll(handler) == ((503, "placement_busy") if pooled else (204, None))
    store.q("UPDATE settings SET value='{' WHERE key=?", (GEN,))
    assert poll(handler) == (409, "stale_generation")


@pytest.mark.parametrize("phase", ["insert", "delete", "silent"])
def test_no_half_installed_generation(store, phase):
    s = store
    install(s, candidate(cut.prepare_enable_pool(s)))
    replacement = candidate(cut.prepare_enable_pool(s), 1, 2)
    before = s.q("SELECT * FROM settings ORDER BY key")
    action = "DELETE" if phase == "delete" else "INSERT"
    match = f"OLD.key='{cut.NODE + e.NODE}'" if phase == "delete" else f"NEW.key='{cut.POOL}'"
    fail = "IGNORE" if phase == "silent" else "ABORT, 'injected'"
    s.q(
        f"CREATE TRIGGER fault BEFORE {action} ON settings WHEN {match} "
        f"BEGIN SELECT RAISE({fail}); END"
    )
    with pytest.raises((sqlite3.IntegrityError, ValueError)):
        install(s, replacement)
    assert s.q("SELECT * FROM settings ORDER BY key") == before
    assert cut.is_held(s, e.NODE)


def test_only_one_operator_can_consume_the_same_ticket(store):
    ticket = cut.prepare_enable_pool(store)
    barrier = threading.Barrier(2)

    def accept(*_):
        barrier.wait(timeout=5)
        return True

    def race(plan):
        try:
            install(store, plan, accept)
            return plan
        except ValueError:
            return None

    with ThreadPoolExecutor(max_workers=2) as workers:
        outcomes = list(workers.map(race, [candidate(ticket, 1), candidate(ticket, 5)]))
    assert [result for result in outcomes if result] == [store.setting(cut.POOL)]
    assert cut.generation(store, e.NODE) == ticket and not cut.is_held(store, e.NODE)


def live_lane(s, *, handed=True):
    """One synthetic validation, reserved by the real Hub lane transaction."""
    config = candidate(cut.prepare_enable_pool(s))
    install(s, config)
    insert(s, "lane-job")
    route = lanes.Route(config["generation"], 3, config["boots"][3], "4" * 32, lanes.digest(config))
    with s.tx() as db:
        lanes.hello(db, route, {"held": [], "accepting": True}, 10, 120)
        job = lanes.claim(db, route, 11, TURNS)
        assert job[0] == "lane-job"
        if handed:
            assert lanes.finish_handout(db, route, job)
    body = dict(
        run_id=job[0],
        task=e.TASK,
        split="validation",
        node="sealed",
        contract_version=7,
        bundle_sha256=job[3],
        status="ok",
        headline="cell_rank_r",
        metrics={"cell_rank_r": 0.25, "cell_mae": 1.0},
    )
    return route, job, body


def test_empty_lane_inventory_does_not_retire_or_reissue_a_job(store):
    s = store
    route, job, receipt = live_lane(s)
    successor = candidate(cut.prepare_enable_pool(s), 1, 2)
    insert(s, "late")
    with s.tx() as db:
        lanes.hello(db, route, {"held": [], "accepting": True}, 20, 120)
        assert lanes.claim(db, route, 21, TURNS) is None
        assert not lanes.reconciled(db)
        assert not cut.pool_parked(db)
        assert not db.execute("SELECT id FROM submissions WHERE " + cut.CAN_RECOVER).fetchone()
    with pytest.raises(ValueError):
        install(s, successor, lambda *_: pytest.fail("empty inventory is not a receipt"))
    assert s.q("SELECT id FROM submissions WHERE status='assigned'") == [(job[0],)]
    with s.tx() as db:
        ack = lanes.result(db, route, job[0], receipt)
        assert lanes.result(db, route, job[0], receipt) == ack
        assert lanes.reconciled(db)
        assert cut.pool_parked(db)
    before = preserved(s)
    claims = s.q("SELECT * FROM enable_lane_claims")
    install(s, successor)
    assert preserved(s) == before and s.q("SELECT * FROM enable_lane_claims") == claims
    with s.tx() as db, pytest.raises(lanes.Conflict):
        lanes.result(db, route, job[0], receipt)


@pytest.mark.parametrize(
    "fault",
    [
        "missing-task",
        "missing-record",
        "wrong-ticket",
        "invalid-record",
        "paused",
        "one-shot",
        "upload",
        "refused",
        "unknown-upload",
        "lost-job",
        "lost-dispatch",
        "unknown-agent",
    ],
)
def test_idle_hint_requires_a_proven_drain_and_never_changes_the_queue(store, fault):
    route, job, receipt = live_lane(store)
    insert(store, "parked-test", split="test")
    with store.tx() as db:
        lanes.result(db, route, job[0], receipt)
        assert not cut.pool_parked(db)
    ticket = cut.prepare_enable_pool(store)
    with store.tx() as db:
        assert cut.pool_parked(db)
    if fault == "missing-task":
        store.q("DELETE FROM settings WHERE key=?", (cut.TASK + e.TASK,))
    elif fault == "missing-record":
        store.q("DELETE FROM settings WHERE key=?", (cut.CUT + ticket,))
    elif fault == "wrong-ticket":
        store.set_setting(cut.NODE + e.NODE, "f" * 32)
    elif fault == "invalid-record":
        store.q("UPDATE settings SET value='{' WHERE key=?", (cut.CUT + ticket,))
    elif fault == "paused":
        store.set_setting(e.SETTING, e.INTAKE)
    elif fault == "one-shot":
        store.set_setting(enable_once.LEASE, None)
    elif fault == "upload":
        store.set_setting(cut.UPLOAD, False)
    elif fault == "refused":
        store.q("UPDATE enable_lane_hello SET accepting=0")
    elif fault == "unknown-upload":
        insert(store, "late-upload", "uploading")
    elif fault == "lost-job":
        store.q("DELETE FROM submissions WHERE id='parked-test'")
    elif fault == "lost-dispatch":
        store.q("DELETE FROM enable_lane_claims")
    elif fault == "unknown-agent":
        insert(store, "invalid-job", agent="a\x00b")
    before = preserved(store)
    with store.tx() as db:
        assert not cut.pool_parked(db)
    assert preserved(store) == before


@pytest.mark.parametrize("refused", [False, True])
def test_five_lanes_drain_in_reverse_order_without_weakening_retirement_gate(store, refused):
    s = store
    current = candidate(cut.prepare_enable_pool(s))
    install(s, current)
    jobs = []
    for lane, boot in enumerate(current["boots"]):
        insert(s, f"synthetic-{lane}")
        route = lanes.Route(
            current["generation"], lane, boot, f"{lane:032x}", lanes.digest(current)
        )
        with s.tx() as db:
            lanes.hello(db, route, {"held": [], "accepting": True}, lane + 10, 120)
            job = lanes.claim(db, route, lane + 20, TURNS)
            assert lanes.finish_handout(db, route, job)
        jobs.append((route, job))
    successor = candidate(cut.prepare_enable_pool(s), 1, 2)
    insert(s, "late")
    for route, job in reversed(jobs):
        with pytest.raises(ValueError):
            install(s, successor, lambda *_: pytest.fail("outstanding handouts"))
        with s.tx() as db:
            assert lanes.claim(db, route, 40, TURNS) is None
            body = dict(
                run_id=job[0],
                task=e.TASK,
                split="validation",
                node="sealed",
                contract_version=7,
                bundle_sha256=job[3],
                status="ok",
                headline="cell_rank_r",
                metrics={"cell_rank_r": 0.25, "cell_mae": 1.0},
            )
            lanes.result(db, route, job[0], body)
            if refused:
                lanes.hello(db, route, {"held": [], "accepting": False}, 90, 120)
    assert s.q("SELECT count(*) FROM enable_lane_claims WHERE receipt IS NOT NULL") == [(5,)]
    assert s.q("SELECT id FROM submissions WHERE status='queued'") == [("late",)]
    before = preserved(s)
    if refused:
        with pytest.raises(ValueError):
            install(s, successor, lambda *_: pytest.fail("refusal is not retirement"))
        assert s.setting(cut.POOL) == current
    else:
        # Five Hub receipts do not prove the five provider sessions are closed.
        with pytest.raises(ValueError):
            install(s, successor, lambda *_: False)
        install(s, successor)
        assert s.setting(cut.POOL) == successor
    assert preserved(s) == before


def test_missing_marker_cannot_restore_legacy_access_after_all_jobs_settle(store):
    route, job, receipt = live_lane(store)
    with store.tx() as db:
        lanes.result(db, route, job[0], receipt)
    store.q("DELETE FROM settings WHERE key=?", (cut.POOL,))
    with pytest.raises(ValueError):
        cut.begin(store, tasks=[e.TASK], nodes=[e.NODE])
    with pytest.raises(ValueError):
        cut.prepare_enable_pool(store)
    assert not cut.is_held(store, e.NODE)


@pytest.mark.parametrize("fault", ["refused", "old-config", "bad-lane"])
def test_one_apparently_healthy_lane_cannot_clear_an_unexplained_other_lane(store, fault):
    current = candidate(cut.prepare_enable_pool(store))
    install(store, current)
    fallback = candidate(cut.prepare_enable_pool(store), 1, 2)
    with store.tx() as db:
        for i in range(2):
            route = lanes.Route(
                current["generation"], i, current["boots"][i], None, lanes.digest(current)
            )
            lanes.hello(db, route, {"held": [], "accepting": i == 0 or fault != "refused"}, 10, 120)
        assert db.execute("SELECT accepting FROM nodes WHERE id=?", (e.NODE,)).fetchone() == (1,)
    if fault == "old-config":
        store.q("UPDATE enable_lane_hello SET config_sha256='other' WHERE lane=1")
    if fault == "bad-lane":
        store.q("UPDATE enable_lane_hello SET lane=7 WHERE lane=1")
    with pytest.raises(ValueError):
        install(store, fallback, lambda *_: True)
    assert cut.is_held(store, e.NODE) and store.setting(cut.POOL) == current


@pytest.mark.parametrize("damage", ["none", "generation", "marker", "both"])
def test_stock_node_cannot_consume_pool_work_even_under_marker_loss(store, damage):
    _, job, body = live_lane(store)
    if damage in ("generation", "both"):
        store.q("DELETE FROM settings WHERE key=?", (GEN,))
    if damage in ("marker", "both"):
        store.q("DELETE FROM settings WHERE key=?", (cut.POOL,))
    with store.tx() as db:
        assert not cut.record_result(db, job[0], e.NODE, body)
        assert not cut.record_result(db, job[0], "peer", body)
        assert not db.execute("SELECT id FROM submissions WHERE " + cut.CAN_RECOVER).fetchone()
        assert db.execute("SELECT receipt FROM enable_lane_claims").fetchone() == (None,)
        assert db.execute("SELECT status,result FROM submissions").fetchone() == ("assigned", None)
    assert cut.reconnect_held(store)


@pytest.mark.parametrize("value", [None, "{", "null", "[]", '"ambiguous"'])
def test_missing_terminal_receipt_cannot_start_a_cut(store, value):
    insert(store, "old", "done")
    store.q("UPDATE submissions SET result=?", (value,))
    with pytest.raises(ValueError):
        cut.prepare_enable_pool(store)
    assert not cut.is_held(store, e.NODE)


@pytest.mark.parametrize("key", [cut.NODE + e.NODE, cut.TASK + e.TASK, cut.CUT + "*"])
def test_no_partial_preparation_on_ignored_hold(store, key):
    before = store.q("SELECT * FROM settings ORDER BY key")
    store.q(
        f"CREATE TRIGGER lost BEFORE INSERT ON settings WHEN NEW.key GLOB '{key}' "
        "BEGIN SELECT RAISE(IGNORE); END"
    )
    with pytest.raises(ValueError):
        cut.prepare_enable_pool(store)
    assert store.q("SELECT * FROM settings ORDER BY key") == before


def test_do_not_orphan_a_reserved_but_unpublished_poll(store):
    route, job, _ = live_lane(store, handed=False)
    with pytest.raises(ValueError):
        cut.prepare_enable_pool(store)
    assert not cut.is_held(store, e.NODE)
    # Owner may still retry the same poll, never another execution of this SID.
    with store.tx() as db:
        assert lanes.claim(db, route, 12, TURNS) == job
        assert lanes.finish_handout(db, route, job)
        assert not lanes.finish_handout(db, route, job)


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE enable_lane_claims SET receipt=NULL",
        "UPDATE enable_lane_claims SET receipt='conflicting'",
        "UPDATE enable_lane_claims SET job_sha256='other'",
        "UPDATE enable_lane_claims SET poll='11111111111111111111111111111111'",
        "DELETE FROM enable_lane_claims",
        "DELETE FROM settings WHERE key='enable_pool:v1'",
    ],
)
def test_cannot_strip_a_dispatch_or_previous_config_during_drain(store, sql):
    route, job, receipt = live_lane(store)
    config = candidate(cut.prepare_enable_pool(store), 1, 2)
    with store.tx() as db:
        lanes.result(db, route, job[0], receipt)
    store.q(sql)
    with pytest.raises(ValueError):
        install(store, config, lambda *_: pytest.fail("dispatch history no longer matches"))
    with pytest.raises(ValueError):
        cut.release(store, config["generation"], verify_retirement_and_readiness=lambda *_: True)
    assert cut.is_held(store, e.NODE)


@pytest.mark.parametrize("value", [None, False, {"unexpected": 1}, "bad"])
def test_marker_presence_alone_fences_legacy_claim_reconnect_and_recovery(store, value):
    s = store
    s.set_setting(cut.POOL, value)
    insert(s, "queued")
    insert(s, "assigned", "assigned")
    assert not s.q(
        "SELECT s.id FROM submissions s JOIN node_tasks t ON s.task=t.task WHERE " + cut.CAN_CLAIM
    )
    assert not s.q("SELECT id FROM submissions WHERE " + cut.CAN_RECOVER)
    assert cut.reconnect_held(s)
    with pytest.raises(ValueError):
        cut.prepare_enable_pool(s)
    assert not cut.is_held(s, e.NODE)


@pytest.mark.parametrize(
    "key,value",
    [
        (e.SETTING, e.INTAKE),
        (enable_once.LEASE, None),
        (cut.UPLOAD, False),
        (cut.NOTIFIED, {}),
    ],
)
def test_do_not_start_a_pool_cut_during_paused_or_reserved_legacy_state(store, key, value):
    store.set_setting(key, value)
    with pytest.raises(ValueError):
        cut.prepare_enable_pool(store)
    assert not cut.is_held(store, e.NODE)
    assert store.setting(key) == value
