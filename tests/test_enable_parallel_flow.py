"""Synthetic end-to-end Enable pool: loopback Hub, five stores, one fake CAS bucket.

Real worker threads assemble generated bundles, but only the test double below
sees them. No submitted Python, model, cloud client or GPU is run.
"""

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from queue import Queue
from types import SimpleNamespace

import pytest

from bmb_eval import approval, confidential, enable_lanes, enable_once, enable_pool
from bmb_eval import enable_pool_config, enable_shared as e, node, scorer_drain
from bmb_eval.config import Config
from bmb_eval.errors import EvalError
from test_enable_ledger import lanes, read_db, seeded
from test_enable_pool_release import install
from test_enable_retention import _receipt
from test_hub_store import NODE_SECRET, _req, _serve_tasks, hub as _hub
from test_scorer_drain import KEY, ROW, setup_enable, submit

hub = _hub


def _config(root, url, image, lane):
    """The local source of v7-shaped limits; no path points outside the fixture."""
    root.mkdir()
    key = {"name": "cell_key", "type": "string"}
    contract = dict(
        id=e.TASK,
        version=7,
        key=["cell_key"],
        inputs=[key],
        answers=[key, dict(name="partition", type="string")],
        split=dict(by_column="partition", final_evaluations=20, baseline_final_evaluations=5),
        outputs=[dict(name="expression", type="vector", length=59)],
        metrics=[dict(name="cell_rank_r"), dict(name="cell_mae")],
        headline="cell_rank_r",
        limits=dict(
            gpus=1,
            cpus=8,
            memory="80g",
            max_bundle_gb=32,
            submissions_per_day=30,
            submissions_total=30,
        ),
    )
    (root / "contract.yaml").write_text(json.dumps(contract))
    info = dict(hub=url, node_id=e.NODE, secret=KEY, package_version=7, has_test_split=lane == 0)
    tasks = {e.TASK: (root, root / "generated", info)}
    cfg = Config.load(confidential.write_config(root, tasks, image, root / "cache"))
    cfg.validation_gpu_checked = e.validation_gpu_key(cfg)
    return cfg


def _runner(index, calls, release):
    def evaluate(task, bundle, *, run_id, submitter, bundle_id, split):
        # Pass a handle to this exact thread, so the test joins after local
        # settlement and never relies on a timer to assume a job is done.
        calls.put((index, run_id, threading.current_thread(), (bundle / "predict.py").read_text()))
        assert release.wait(20)
        return dict(
            run_id=run_id,
            task=task,
            node="sealed",
            split=split,
            contract_version=7,
            bundle_sha256=bundle_id,
            status="ok",
            headline="cell_rank_r",
            metrics={"cell_rank_r": index / 8, "cell_mae": 1.0},
        )

    return SimpleNamespace(sandbox=SimpleNamespace(gpus_available=lambda: [80]), evaluate=evaluate)


@contextmanager
def _pool(hub, tmp_path, monkeypatch, *, count, used=0):
    s, url, blobs, _ = hub
    monkeypatch.delenv("BMB_SCORER_GENERATION", raising=False)
    setup_enable(s, monkeypatch)
    token = s.add_agent("agent", evaluations=30)
    # The same agent, submission IDs and model bytes remain in place across
    # the synthetic switch. Identical bundles must not collapse distinct work.
    ids = [submit(url, blobs, token, "twin", e.TASK) for _ in range(count)]
    sealed, plan = seeded(tmp_path, "agent" if used else "earlier", used=used or 1)
    with _workers(s, url, sealed, plan, tmp_path, monkeypatch) as p:
        p.ids, p.token, p.blobs = ids, token, blobs
        yield p


@contextmanager
def _workers(s, url, sealed, plan, tmp_path, monkeypatch):
    configs = [_config(tmp_path / f"vm-{i}", url, plan["digest"], i) for i in range(plan["slots"])]
    public = configs[0].tasks[e.TASK].contract.public()
    if s.setting(enable_pool_config.SETTING) is None:
        monkeypatch.setattr(enable_once, "CONTRACT", enable_lanes.digest(public))
        s.q("UPDATE node_tasks SET contract=? WHERE node_id=?", (json.dumps(public), e.NODE))
        plan["generation"] = scorer_drain.prepare_enable_pool(s)
    books = lanes(sealed, plan)
    for book, cfg in zip(books, configs, strict=True):
        book.bind_contract(cfg.tasks[e.TASK].contract)
    # Actual drain + release transaction; only the external attestation is synthetic.
    install(s, plan)
    calls, release = Queue(), threading.Event()
    monkeypatch.setattr(approval, "blocks", lambda *args: ([], {}))
    monkeypatch.setattr(
        node, "Runner", lambda cfg, **kw: _runner(configs.index(cfg), calls, release)
    )
    clients = [enable_pool.Client(url, KEY, plan, i) for i in range(plan["slots"])]
    prepared = []

    def new_worker(cfg, client):
        def prepare(task, split):
            prepared.append((client.lane, task, split))
            assert (client.lane, task, split) == (0, e.TASK, "test")

        return enable_pool.PoolWorker(cfg, api=client, prepare_split=prepare)

    workers = [new_worker(cfg, client) for cfg, client in zip(configs, clients, strict=True)]
    steps = [
        enable_pool.Lane(w, book, lambda: True) for w, book in zip(workers, books, strict=True)
    ]
    try:
        yield SimpleNamespace(
            store=s,
            url=url,
            sealed=sealed,
            plan=plan,
            books=books,
            clients=clients,
            steps=steps,
            calls=calls,
            release=release,
            prepared=prepared,
        )
    finally:
        release.set()
        for worker in workers:
            worker.wait_jobs(timeout=5)
            worker.store.db.close()


def _step_all(p):
    with ThreadPoolExecutor(max_workers=5) as pool:
        return list(pool.map(lambda lane: lane.step(), p.steps))


def _finish(p, n):
    wave = [p.calls.get(timeout=10) for _ in range(n)]
    assert len({entry[2] for entry in wave if entry[2].is_alive()}) == n
    p.release.set()
    for _, _, thread, text in wave:
        thread.join(5)
        assert not thread.is_alive() and text == "# twin\n"
    p.release.clear()
    return {sid: i for i, sid, _, _ in wave}


def _book(p):
    # Fresh read of the shared encrypted object, not one VM's local SQLite.
    with read_db(p.books[0]) as db:
        return {
            sid: (split, status, posted, json.loads(data) if data else None)
            for sid, split, status, posted, data in db.execute(
                "SELECT id,split,status,posted,result FROM submissions "
                "WHERE task=? AND submitter='agent'",
                (e.TASK,),
            )
        }


def _receipts(p, owners):
    rows = p.store.q("SELECT sid,lane,receipt FROM enable_lane_claims WHERE receipt IS NOT NULL")
    assert {sid: i for sid, i, _ in rows} == owners
    assert len({r[2] for r in rows}) == len(owners)
    state = _book(p)
    assert set(state) == set(owners)
    with read_db(p.books[0]) as db:
        assert list(db.execute("SELECT sid,lane,generation FROM pool_claims ORDER BY sid")) == (
            p.store.q("SELECT sid,lane,generation FROM enable_lane_claims ORDER BY sid")
        )
    for sid, i, receipt in rows:
        body = _receipt(p.store, sid, i / 8)
        assert state[sid] == ("validation", "done", 1, body)
        assert receipt == enable_lanes.digest(body)
        code, view = _req(p.url, "/v1/submissions/" + sid, p.token)
        assert code == 200 and view["result"] == body


def test_five_distinct_jobs_overlap_sixth_waits_and_replays_are_exact(hub, tmp_path, monkeypatch):
    with _pool(hub, tmp_path, monkeypatch, count=6) as p:
        # Same secret AND generation but no approved lane identity.
        legacy = node.HubAPI(p.url, KEY)
        legacy.scorer_generation = p.plan["generation"]
        with pytest.raises(node.HubError) as blocked:
            legacy.next()
        assert blocked.value.status == 409
        assert _step_all(p) == [True] * 5
        assert p.store.q("SELECT id FROM submissions WHERE status='queued'") == [(p.ids[-1],)]
        # A second poll or an empty inventory cannot reissue another VM's work.
        for client in p.clients:
            client.hello({}, True, [])
            assert client.next() is None
        live = p.store.q(
            "SELECT sid,lane FROM enable_lane_claims WHERE handed=1 AND receipt IS NULL"
        )
        assert {row[0] for row in live} == set(p.ids[:5])
        assert {row[1] for row in live} == set(range(5))
        assert _book(p) == {sid: ("validation", "running", 0, None) for sid, _ in live}
        first = _finish(p, 5)
        assert first == dict(live)
        assert _step_all(p) == [True] * 5
        _receipts(p, first)
        assert p.store.q("SELECT id FROM submissions WHERE status='queued'") == [(p.ids[-1],)]

        sid, owner = next(iter(first.items()))
        body = _receipt(p.store, sid, owner / 8)
        fresh = enable_pool.Client(p.url, KEY, p.plan, owner)
        fresh.result(sid, dict(reversed(list(body.items()))))
        for client, payload in [
            (legacy, body),
            (p.clients[(owner + 1) % 5], body),
            (fresh, _receipt(p.store, sid, -0.125)),
        ]:
            with pytest.raises(node.HubError) as conflict:
                client.result(sid, payload)
            assert conflict.value.status == 409
        assert p.steps[owner].step()
        assert _finish(p, 1) == {p.ids[-1]: owner}
        assert p.steps[owner].step()
        _receipts(p, {**first, p.ids[-1]: owner})
        assert p.store.budget("agent") == (30, 6)
        assert not p.prepared
        assert _step_all(p) == [False] * 5 and p.calls.empty()


def _lose_reply(p, monkeypatch, owner):
    post = p.clients[owner].result

    def lose_reply(*args, **kwargs):
        post(*args, **kwargs)
        raise node.HubError("synthetic reply loss")

    with monkeypatch.context() as patch:
        patch.setattr(p.clients[owner], "result", lose_reply)
        with pytest.raises(node.HubError, match="synthetic reply loss"):
            p.steps[owner].step()


def test_committed_hub_reply_loss_reposts_without_reexecuting(hub, tmp_path, monkeypatch):
    with _pool(hub, tmp_path, monkeypatch, count=1) as p:
        (sid,) = p.ids
        assert p.steps[0].step()
        assert _finish(p, 1) == {sid: 0}
        _lose_reply(p, monkeypatch, 0)
        body = _receipt(p.store, sid, 0.0)
        assert _book(p) == {sid: ("validation", "done", 0, body)}
        assert p.store.q("SELECT sid,receipt FROM enable_lane_claims") == [
            (sid, enable_lanes.digest(body))
        ]
        assert p.steps[0].step()
        _receipts(p, {sid: 0})
        assert _step_all(p) == [False] * 5 and p.calls.empty()
        assert p.store.budget("agent") == (30, 1)


def test_http_success_without_matching_receipt_never_clears_provider_outbox(
    hub,
    tmp_path,
    monkeypatch,
):
    with _pool(hub, tmp_path, monkeypatch, count=1) as p:
        (sid,) = p.ids
        assert p.steps[0].step()
        assert _finish(p, 1) == {sid: 0}
        read_ack = node._read_ack
        body = _receipt(p.store, sid, 0.0)
        for fault in [None, dict(sha256="0" * 64), dict(lane=1), dict(lane=False)]:

            def stale_ack(response):
                # Read the real 200 response, then replace just its confirmation.
                ack = read_ack(response)
                return {"ok": True} if fault is None else {**ack, **fault}

            with monkeypatch.context() as patch:
                patch.setattr(node, "_read_ack", stale_ack)
                with pytest.raises(node.HubError) as mismatch:
                    p.steps[0].step()
                assert mismatch.value.status == 409
            assert p.books[0].pending() == [(sid, body)]
            assert _book(p) == {sid: ("validation", "done", 0, body)}
            assert p.calls.empty()
        assert p.steps[0].step()
        _receipts(p, {sid: 0})
        assert p.store.budget("agent") == (30, 1)


def test_five_claims_compete_for_one_remaining_provider_charge(hub, tmp_path, monkeypatch):
    with _pool(hub, tmp_path, monkeypatch, count=5, used=29) as p:
        assert _step_all(p) == [True] * 5
        initial = _book(p)
        assert sum(row[0] == "validation" for row in initial.values()) == 30
        winner = _finish(p, 1)
        _step_all(p)
        state = _book(p)
        assert set(state) == {f"old-{i}" for i in range(29)} | set(p.ids)
        assert sum(row[0] == "validation" for row in state.values()) == 30
        assert len(p.store.q("SELECT sid FROM enable_lane_claims WHERE receipt IS NOT NULL")) == 5
        for sid in p.ids:
            split, status, posted, body = state[sid]
            assert (status, posted) == ("done", 1)
            code, view = _req(p.url, "/v1/submissions/" + sid, p.token)
            assert code == 200 and view["result"] == body
            if sid in winner:
                assert split == "validation" and body == _receipt(p.store, sid, winner[sid] / 8)
            else:
                assert split == "validation_refused"
                assert body["error"] == EvalError("quota_exceeded").public()
        assert _step_all(p) == [False] * 5 and p.calls.empty()


@pytest.mark.parametrize("final_first", [False, True])
def test_exclusive_boundary_waits_for_provider_posted_without_losing_handout(
    hub,
    tmp_path,
    monkeypatch,
    final_first,
):
    """Hold an ACK in either direction across ordinary ↔ exclusive handoffs."""
    with _pool(hub, tmp_path, monkeypatch, count=1) as p:
        (original,) = p.ids
        owner, waiter = (0, 4) if final_first else (4, 0)
        assert p.steps[4].step()
        assert _finish(p, 1) == {original: 4}
        if final_first:
            assert p.steps[4].step()
            prior = p.store.request_final(original)
            assert p.steps[0].step()
            assert _finish(p, 1) == {prior: 0}
        else:
            prior = original
        _lose_reply(p, monkeypatch, owner)
        assert _book(p)[prior][2] == 0
        target = (
            submit(p.url, p.blobs, p.token, "twin", e.TASK)
            if final_first
            else p.store.request_final(original)
        )
        lane = p.steps[waiter]
        assert lane.step()
        handout = p.store.q("SELECT * FROM enable_lane_claims WHERE sid=?", (target,))
        assert len(handout) == 1
        with monkeypatch.context() as patch:
            patch.setattr(lane.api, "next", lambda: pytest.fail("must keep the same handout"))
            assert lane.step()
            assert target not in _book(p) and p.calls.empty()
            assert p.steps[owner].step() and _book(p)[prior][2] == 1
            assert lane.step()
            assert _finish(p, 1) == {target: waiter}
            assert p.store.q("SELECT * FROM enable_lane_claims WHERE sid=?", (target,)) == handout
            assert lane.step()
        assert _step_all(p) == [False] * 5 and p.calls.empty()
        state = _book(p)
        assert state[target][:3] == ("validation" if final_first else "test", "done", 1)
        assert state[target][3]["status"] == "ok"
        final = prior if final_first else target
        assert p.prepared == [(0, e.TASK, "test")]
        assert _req(p.url, "/v1/submissions/" + final, p.token)[0] == 404
        assert p.store.budget("agent") == (30, 2 if final_first else 1)


def test_five_to_one_drains_before_switch_and_keeps_charges(hub, tmp_path, monkeypatch):
    with _pool(hub, tmp_path, monkeypatch, count=3) as p:
        first, second, third = p.ids
        assert p.steps[4].step()
        fallback = dict(
            p.plan, generation=scorer_drain.prepare_enable_pool(p.store), slots=1, boots=["e" * 32]
        )
        with pytest.raises(ValueError):
            install(p.store, fallback)
        assert p.clients[0].next() is None
        assert _finish(p, 1) == {first: 4}
        assert p.steps[4].step()
        _receipts(p, {first: 4})
        for book in p.books:
            book.close()
        fresh = tmp_path / "fallback"
        fresh.mkdir()
        with _workers(p.store, p.url, p.sealed, fallback, fresh, monkeypatch) as q:
            q.token = p.token
            assert _book(q)[first][:3] == ("validation", "done", 1)
            for stale in p.clients:
                with pytest.raises(node.HubError) as conflict:
                    stale.next()
                assert conflict.value.status == 409
            for sid in (second, third):
                assert q.steps[0].step()
                assert q.clients[0].next() is None
                assert _finish(q, 1) == {sid: 0}
                assert q.steps[0].step()
            _receipts(q, {first: 4, second: 0, third: 0})
            assert q.store.budget("agent") == (30, 3)
            assert not q.steps[0].step() and q.calls.empty()


def test_existing_family_partial_resolves_on_same_token_and_original_ids(
    hub,
    tmp_path,
    monkeypatch,
):
    s, url, blobs, _ = hub
    monkeypatch.delenv("BMB_SCORER_GENERATION", raising=False)
    setup_enable(s, monkeypatch)
    _serve_tasks(s, "peer")
    s.set_family("fixture", [e.TASK, "peer"])
    token = s.add_agent("agent", evaluations=30)
    family = submit(url, blobs, token, "twin", "fixture")
    path = "/v1/submissions/" + family
    peer = node.HubAPI(url, NODE_SECRET)
    assert peer.next()["submission_id"] == family + "-peer"
    peer.result(family + "-peer", ROW)
    before = _req(url, path, token)
    assert before[0] == 200 and before[1]["partial"]["pending"] == [e.TASK]
    assert before[1]["partial"]["datasets"] == {"peer": ROW}
    sealed, plan = seeded(tmp_path, "earlier")
    with _workers(s, url, sealed, plan, tmp_path, monkeypatch) as p:
        assert _req(url, path, token) == before
        sid = family + "-" + e.TASK
        assert p.steps[2].step()
        assert _finish(p, 1) == {sid: 2}
        assert _req(url, path, token) == before
        assert p.steps[2].step()
        status, view = _req(url, path, token)
        assert status == 200 and view["status"] == "done"
        body = _receipt(s, sid, 0.25)
        assert view["result"]["datasets"] == {"peer": ROW, e.TASK: body}
        assert _book(p) == {sid: ("validation", "done", 1, body)}
        assert s.budget("agent") == (30, 1)
        assert peer.next() is None and _step_all(p) == [False] * 5 and p.calls.empty()


def test_client_and_cas_must_describe_the_same_lane_and_release(hub, tmp_path, monkeypatch):
    with _pool(hub, tmp_path, monkeypatch, count=1) as p:
        worker = p.steps[0].worker
        # Each component is individually valid. Wiring them together wrong
        # used to finish the same SID under Hub lane 0 but provider lane 4.
        with pytest.raises(ValueError):
            enable_pool.Lane(worker, p.books[4], lambda: True)
        for change in [
            dict(generation="d" * 32),
            dict(source="c" * 40),
            dict(boots=["e" * 32, *p.plan["boots"][1:]]),
        ]:
            wrong = enable_pool.Client(p.url, KEY, dict(p.plan, **change), 0)
            with pytest.raises(node.HubError) as conflict:
                wrong.next()
            assert conflict.value.status == 409
            with monkeypatch.context() as patch:
                patch.setattr(worker, "api", wrong)
                with pytest.raises(ValueError):
                    enable_pool.Lane(worker, p.books[0], lambda: True)
        assert not _book(p) and not p.store.q("SELECT sid FROM enable_lane_claims")
        assert p.steps[0].step()
        assert _finish(p, 1) == {p.ids[0]: 0}
        assert p.steps[0].step()
        _receipts(p, {p.ids[0]: 0})


@pytest.mark.parametrize("fault", ["transfer", "withdrawn"])
def test_failed_staging_releases_provider_charge_not_the_hub_assignment(
    hub,
    tmp_path,
    monkeypatch,
    fault,
):
    with _pool(hub, tmp_path, monkeypatch, count=2, used=29) as p:
        failed, good = p.ids
        lane = p.steps[0]
        download = lane.api.download
        withdrew = threading.Event()

        def unavailable(*args):
            if fault == "transfer":
                raise node.HubError("synthetic transfer failure")
            download(*args)
            withdrew.set()  # provider changes its mind during a real, successful fetch

        def policy():
            if withdrew.is_set():
                raise ValueError("provider release withdrawn")
            return True

        with monkeypatch.context() as patch:
            patch.setattr(p.clients[0], "download", unavailable)
            patch.setattr(lane, "verify_policy", policy)
            assert lane.step()
            thread = lane.worker._jobs[failed][0]
            thread.join(5)
            assert not thread.is_alive() and p.calls.empty()
            assert withdrew.is_set() == (fault == "withdrawn")
            assert lane.step()
        with read_db(p.books[0]) as db:
            assert db.execute(
                "SELECT started FROM pool_claims WHERE sid=?", (failed,)
            ).fetchone() == (0,)
        rejection = dict(
            run_id=failed,
            task=e.TASK,
            status="error",
            counted=False,
            error=EvalError("infra_error").public(),
        )
        assert _book(p)[failed] == ("validation_refused", "done", 1, rejection)
        assert _req(p.url, "/v1/submissions/" + failed, p.token)[1]["result"] == rejection
        assert lane.step()
        assert _finish(p, 1) == {good: 0}
        assert lane.step()
        assert _book(p)[good] == ("validation", "done", 1, _receipt(p.store, good, 0.0))
        assert p.store.budget("agent") == (30, 2)
        assert _step_all(p) == [False] * 5 and p.calls.empty()


def _serve_zero(p, monkeypatch, on_sleep):
    """Run the real service loop, advancing only its poll/retirement clock."""
    elapsed = 0

    def tick(seconds):
        nonlocal elapsed
        elapsed += seconds
        assert 0 < seconds and elapsed <= 120, "lane did not reach clean idle"
        on_sleep(elapsed)

    clock = SimpleNamespace(monotonic=lambda: elapsed, sleep=tick)
    with monkeypatch.context() as patch:
        patch.setattr(enable_pool, "time", clock)
        patch.setattr(confidential, "IDLE_EXIT_S", 6)
        enable_pool._serve(p.steps[0].worker, p.books[0], SimpleNamespace(verify=lambda: True))
    with read_db(p.books[0]) as db:
        assert db.execute("SELECT session,sid FROM pool_slots WHERE lane=0").fetchone() == (
            None,
            None,
        )


def test_initial_outbox_retry_precedes_new_assignment_and_idle_retirement(
    hub, tmp_path, monkeypatch
):
    with _pool(hub, tmp_path, monkeypatch, count=2) as p:
        first, second = p.ids
        assert p.steps[0].step()
        assert _finish(p, 1) == {first: 0}
        _lose_reply(p, monkeypatch, 0)
        api = p.clients[0]
        original = api.result
        posts = []

        def retry(sid, body):
            original(sid, body)
            posts.append(sid)
            if len(posts) == 1:
                raise node.HubError("synthetic startup reply lost")

        def observe(_):
            if len(posts) == 1:
                assert _book(p)[first][2] == 0
                assert p.store.q("SELECT id FROM submissions WHERE status='queued'") == [(second,)]

        monkeypatch.setattr(api, "result", retry)
        p.release.set()
        _serve_zero(p, monkeypatch, observe)
        assert posts == [first, first, second]
        assert p.calls.get_nowait()[:2] == (0, second) and p.calls.empty()
        _receipts(p, {first: 0, second: 0})
        assert p.store.budget("agent") == (30, 2)


@pytest.mark.parametrize("release_at", ["between_polls", "after_idle_204"])
def test_idle_lane_zero_remains_for_final_while_another_lane_is_working(
    hub,
    tmp_path,
    monkeypatch,
    release_at,
):
    with _pool(hub, tmp_path, monkeypatch, count=2) as p:
        first, long_job = p.ids
        assert p.steps[4].step()
        assert _finish(p, 1) == {first: 4}
        assert p.steps[4].step()
        assert p.steps[4].step()
        final = p.store.request_final(first)
        released = False
        elapsed = 0
        next_job = p.clients[0].next

        def finish_sibling():
            nonlocal released
            if released:
                return
            assert _book(p)[long_job][:3] == ("validation", "running", 0)
            assert p.store.q("SELECT id FROM submissions WHERE status='queued'") == [(final,)]
            assert _finish(p, 1) == {long_job: 4}
            assert p.steps[4].step()
            released = True
            p.release.set()

        def tick(now):
            nonlocal elapsed
            elapsed = now
            if release_at == "between_polls" and elapsed >= 3 * confidential.IDLE_EXIT_S:
                finish_sibling()

        def poll():
            result = next_job()
            # The final was ineligible at the time of the 204. An empty
            # provider ledger *after* that poll cannot prove an empty queue.
            if (
                result is None
                and release_at == "after_idle_204"
                and elapsed > confidential.IDLE_EXIT_S
            ):
                finish_sibling()
            return result

        monkeypatch.setattr(p.clients[0], "next", poll)
        _serve_zero(p, monkeypatch, tick)
        assert p.store.q("SELECT status FROM submissions WHERE id=?", (final,)) == [("done",)]
        assert released and p.calls.get_nowait()[:2] == (0, final) and p.calls.empty()
        assert p.prepared == [(0, e.TASK, "test")]
        assert _book(p)[final][:3] == ("test", "done", 1)
        assert _req(p.url, "/v1/submissions/" + final, p.token)[0] == 404
        assert p.store.budget("agent") == (30, 2)


def test_idle_poll_while_peer_holds_hub_handout_before_provider_reservation(
    hub, tmp_path, monkeypatch
):
    """Both provider snapshots are empty, but the Hub cannot yet hand out the final."""
    with _pool(hub, tmp_path, monkeypatch, count=1) as p, ThreadPoolExecutor(1) as pool:
        original = p.ids[0]
        assert p.steps[4].step()
        assert _finish(p, 1) == {original: 4}
        assert p.steps[4].step()
        reserve = p.books[4].reserve
        entered, resume = threading.Event(), threading.Event()
        future = final = sibling = None
        next_job = p.clients[0].next

        def pause(job):
            entered.set()
            assert resume.wait(10)
            return reserve(job)

        def arrive(elapsed):
            nonlocal sibling, final, future
            if elapsed > confidential.IDLE_EXIT_S and future is None:
                sibling = submit(p.url, p.blobs, p.token, "twin", e.TASK)
                future = pool.submit(p.steps[4].step)
                assert entered.wait(5)
                final = p.store.request_final(original)
                assert p.books[0].held() == []

        def poll():
            job = next_job()
            if future is not None and not resume.is_set():
                assert job is None and p.clients[0].busy is True
                resume.set()
                assert future.result(timeout=5)
                assert _finish(p, 1) == {sibling: 4}
                assert p.steps[4].step()
                assert p.books[0].held() == []
                p.release.set()
            return job

        monkeypatch.setattr(p.books[4], "reserve", pause)
        monkeypatch.setattr(p.clients[0], "next", poll)
        try:
            _serve_zero(p, monkeypatch, arrive)
        finally:
            resume.set()
        assert p.store.q("SELECT status FROM submissions WHERE id=?", (final,)) == [("done",)]
        assert p.calls.get_nowait()[:2] == (0, final) and p.calls.empty()
        assert p.prepared == [(0, e.TASK, "test")]
        assert p.store.budget("agent") == (30, 2)


def test_idle_requires_exactly_one_unambiguous_pool_busy_header(hub, tmp_path, monkeypatch):
    with _pool(hub, tmp_path, monkeypatch, count=0) as p:
        api = p.clients[0]
        original = api._open
        name = "X-BMB-Enable-Busy"
        poll = None
        for values in [[], ["0", "0"], ["0", "1"], ["false"], ["00"]]:

            def damaged(*args, **kwargs):
                response = original(*args, **kwargs)
                assert response.status == 204 and response.headers.get_all(name) == ["0"]
                del response.headers[name]
                for value in values:
                    response.headers[name] = value
                return response

            with monkeypatch.context() as patch:
                patch.setattr(api, "_open", damaged)
                with pytest.raises(node.HubError):
                    api.next()
            poll = poll or api.poll
            assert poll and api.poll == poll
        assert api.next() is None and api.poll is None and api.busy is False
