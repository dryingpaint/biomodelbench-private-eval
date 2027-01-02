"""Five spawned CPU-only pool workers, one loopback Hub and a shared synthetic CAS.

Exercise the actual lane, transfer, settlement and ledger code. Only test
bundles are staged. Approval, GPU presence, storage and scoring are fixtures;
no sandbox, external service, credentials, production data or clock benchmark.
"""
import json
import multiprocessing
import os
import queue
import sys
import threading
import time
import traceback
from contextlib import contextmanager
from multiprocessing.managers import SyncManager
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

import test_enable_parallel_flow as flow
from bmb_eval import approval, config, enable_lanes, enable_once, enable_pool
from bmb_eval import enable_shared as e, node, scorer_drain
from bmb_eval.enable_ledger import Ledger
from test_enable_ledger import read_db, seeded
from test_hub_store import _serve
from test_scorer_drain import KEY, setup_enable, submit

LANES = range(5)
WAIT = 20


@pytest.fixture
def hub(tmp_path):
    store, url, blobs, handler, server = _serve(tmp_path)
    try:
        yield store, url, blobs, handler, server
    finally:
        server.shutdown()
        server.server_close()


def _loopback(event, args):
    if event == "socket.connect":
        if not isinstance(args[1], tuple) or args[1][0] != "127.0.0.1":
            raise AssertionError("only local fixture connections allowed")
    if event == "socket.getaddrinfo" and args[0] != "127.0.0.1":
        raise AssertionError("only numeric loopback addresses allowed")
    if event in {"subprocess.Popen", "os.system", "os.exec", "os.fork"}:
        raise AssertionError("no external processes from fixture workers")


def _worker(pipe, root, url, sealed, plan, i):
    """Each child owns its ledger session and local Store for its whole lifetime."""
    sys.addaudithook(_loopback)
    try:
        if not __debug__:
            raise RuntimeError("Spawned workers require assertion-enabled Python")
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(config, "default_min_free_gb", lambda _: 0)  # same as tests/conftest
            patch.setattr(approval, "blocks", lambda *args: ([], {}))
            cfg = flow._config(root, url, plan["digest"], i)
            contract = cfg.tasks[e.TASK].contract
            patch.setattr(enable_once, "CONTRACT", enable_lanes.digest(contract.public()))
            book = Ledger(sealed, plan, i, plan["boots"][i])
            book.bind_contract(contract)
            book.check()
            client = enable_pool.Client(url, KEY, plan, i)
            client.timeout = 5
            calls, release = queue.Queue(), threading.Event()
            patch.setattr(node, "Runner", lambda *a, **kw: flow._runner(i, calls, release))
            worker = enable_pool.PoolWorker(cfg, api=client)
            worker.status = {}  # Same initial status field as the signed pool worker.
            lane = enable_pool.Lane(worker, book, lambda: True)
            try:
                _drive(pipe, lane, calls, release)
            finally:
                release.set()
                worker.wait_jobs(timeout=2)
                worker.store.db.close()
    except BaseException:
        pipe.send(("error", traceback.format_exc(limit=8)))
    finally:
        pipe.close()


def _drive(pipe, lane, calls, release):
    book, client, worker = lane.ledger, lane.api, lane.worker
    ran = []
    pipe.send(("ready", os.getpid()))
    while pipe.poll(WAIT):
        command = pipe.recv()
        if command == "stop":
            assert not worker._jobs and not worker.store.unposted() and calls.empty()
            book.close()
            pipe.send(("stop", ran))
            return
        if command in ("paused", "empty"):
            # Observe the child's own GET and received header. Client.next()
            # clears its poll ID before returning. A skipped poll is NOT a 204.
            polls = []
            open_request = client._open

            def record(request, **kwargs):
                response = open_request(request, **kwargs)
                if request.get_method() == "GET":
                    polls.append((client.lane, client.boot, client.poll, response.status,
                                  response.headers.get_all(enable_lanes.BUSY)))
                return response

            with pytest.MonkeyPatch.context() as patch:
                patch.setattr(client, "_open", record)
                assert lane.step() is False
            (index, boot, poll, status, flags), = polls
            assert poll and status == 204 and flags == (["1"] if command == "paused" else ["0"])
            assert client.busy is (command == "paused") and client.poll is None
            assert not worker.store.unposted() and not book.held() and not worker._jobs
            reply = SimpleNamespace(lane=index, boot=boot, poll=poll, busy=flags[0])
        elif command == "start":
            assert lane.job is None and lane.step() is True
            owner, sid, thread, marker = calls.get(timeout=10)
            assert owner == client.lane and marker == "# twin\n" and thread.is_alive()
            assert lane.job["submission_id"] == sid and sid not in ran
            assert worker._jobs[sid][0] is thread
            ran.append(sid)
            reply = sid
        elif command == "inventory":
            # Request an ordinary HELLO while the generated scorer is running.
            lane.next_hello = 0
            assert lane.step() is True
            sid = ran[-1]
            assert worker.store.unfinished() == worker.store.unposted() == [sid]
            assert list(worker._jobs) == [sid] and worker._jobs[sid][0].is_alive()
            reply = sid, book.held()
        elif command in ("finish", "lose-ack"):
            sid = ran[-1]
            thread = worker._jobs[sid][0]
            release.set()
            thread.join(5)
            assert not thread.is_alive()
            release.clear()
            if command == "lose-ack":
                # Let the real Hub accept and validate the POST, then lose
                # its reply at the worker boundary. Do not recompute a result.
                post = client.result

                def lose(sid, body):
                    post(sid, body)
                    raise node.HubError("synthetic reply loss")

                with pytest.MonkeyPatch.context() as patch:
                    patch.setattr(client, "result", lose)
                    with pytest.raises(node.HubError, match="synthetic reply loss"):
                        lane.step()
                assert [s for s, _ in book.pending()] == [sid]
            else:
                assert lane.step() is True
            assert lane.job is None
            assert not worker.store.unposted() and not worker._jobs
            reply = sid
        elif command == "retry":
            assert lane.step() is True
            assert not book.pending() and not worker._jobs and calls.empty()
            reply = ran[-1]
        else:
            raise AssertionError("unknown command")
        pipe.send((command, reply))
    raise TimeoutError("parent did not send a command")


@contextmanager
def _children(root, url, sealed, plan):
    ctx = multiprocessing.get_context("spawn")
    children, pipes = {}, {}
    # Keep the existing fake bucket's generation checks and history intact.
    # Only the two in-memory containers and their lock are process-shared.
    with SyncManager(address=("127.0.0.1", 0), ctx=ctx) as server:
        bucket = sealed.bucket
        bucket.lock = ctx.RLock()
        bucket.live = server.dict(bucket.live)
        bucket.history = server.list(bucket.history)
        try:
            for i in LANES:
                pipes[i], child = ctx.Pipe()
                process = ctx.Process(
                    target=_worker, args=(child, root / f"lane-{i}", url, sealed, plan, i)
                )
                try:
                    process.start()
                    children[i] = process
                finally:
                    child.close()

            end = time.monotonic() + 60

            def command(action, indices=LANES):
                deadline = min(end, time.monotonic() + WAIT)
                assert deadline > time.monotonic(), "worker wave deadline"
                if action != "ready":
                    for index in indices:
                        pipes[index].send(action)
                replies = {}
                for index in indices:
                    pipe = pipes[index]
                    assert pipe.poll(max(0, deadline - time.monotonic())), (action, index)
                    tag, value = pipe.recv()
                    assert tag == action, (action, index, tag, value)
                    replies[index] = value
                return replies

            pids = command("ready")
            assert pids == {i: p.pid for i, p in children.items()}
            assert len(set(pids.values()) | {os.getpid()}) == 6
            yield command
            for process in children.values():
                process.join(3)
                assert process.exitcode == 0
        finally:
            for pipe in pipes.values():
                pipe.close()
            for process in children.values():
                if process.is_alive():
                    process.terminate()
                    process.join(2)
                if process.is_alive():
                    process.kill()
                    process.join(2)
                process.close()


def _inventory(pool, owners):
    """Independently compare live child Stores, the shared ledger and the Hub."""
    assert len(owners) == 5 and set(owners.values()) == set(LANES)
    with read_db(pool.books[0]) as db:
        slots = db.execute("SELECT sid,lane,session FROM pool_slots").fetchall()
        assert {sid: lane for sid, lane, _ in slots} == owners
        assert len({session for _, _, session in slots if session}) == 5
        assert set(slots) == set(db.execute(
            "SELECT c.sid,c.lane,c.session FROM pool_claims c JOIN submissions s "
            "ON c.sid=s.id WHERE c.started=1 AND c.denied=0 AND s.status='running' AND s.posted=0"
        ))
    assert dict(pool.store.q(
        "SELECT sid,lane FROM enable_lane_claims WHERE handed=1 AND receipt IS NULL"
    )) == owners


def _schema(store, tmp_path, monkeypatch, url, digest):
    cfg = flow._config(tmp_path / "schema", url, digest, 0)
    public = cfg.tasks[e.TASK].contract.public()
    monkeypatch.setattr(enable_once, "CONTRACT", enable_lanes.digest(public))
    store.q("UPDATE node_tasks SET contract=? WHERE node_id=?", (json.dumps(public), e.NODE))


def _bootstrap(store, url, token, sealed, plan):
    # Bootstrap alone does not claim a slot. Never send a parent session to a child.
    reader = Ledger(sealed, plan, 0, plan["boots"][0])
    reader.initialize()
    return SimpleNamespace(store=store, token=token, url=url, books=[reader])


def _process_wave(hub, tmp_path, monkeypatch, *, observe=None, held=None):
    """Optional parent-only hooks attach a passive observer and check the held queue."""
    store, url, blobs, handler, _server = hub
    assert urlsplit(url).hostname == "127.0.0.1"
    monkeypatch.delenv("BMB_SCORER_GENERATION", raising=False)
    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("no_proxy", "*")
    setup_enable(store, monkeypatch)
    token = store.add_agent("agent", evaluations=30)
    ids = [submit(url, blobs, token, "twin", e.TASK) for _ in range(6)]
    assert len(set(ids)) == 6
    sealed, plan = seeded(tmp_path, "earlier")
    with pytest.MonkeyPatch.context() as paths:
        paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
        from tools.enable_handoff import DIGEST, SOURCE
    plan.update(source=SOURCE, digest=DIGEST)
    _schema(store, tmp_path, monkeypatch, url, plan["digest"])
    plan["generation"] = scorer_drain.prepare_enable_pool(store)
    pool = _bootstrap(store, url, token, sealed, plan)
    flow.install(store, plan)
    e.set_mode(store, "pause")
    if observe is not None:
        observe(handler, store, plan)
    with _children(tmp_path, url, sealed, plan) as command:
        command("paused")
        command("paused")
        assert store.q("SELECT lane FROM enable_lane_hello WHERE accepting=1 ORDER BY lane") == [
            (i,) for i in LANES
        ]
        assert not store.q("SELECT 1 FROM enable_lane_claims") and not flow._book(pool)
        queued = store.q("SELECT id FROM submissions WHERE status='queued'")
        assert {sid for (sid,) in queued} == set(ids)
        if held is not None:
            held(store, plan)
        e.set_mode(store, "activate")
        _settle_wave(command, pool, ids)


def _settle_wave(command, pool, ids):
    """Settle six real Hub assignments without replacing any of the five children."""
    store, reader = pool.store, pool.books[0]
    first = command("start")
    assert set(first.values()) == set(ids[:5])
    owners = {sid: i for i, sid in first.items()}
    assert command("inventory") == {i: (sid, sorted(owners)) for i, sid in first.items()}
    _inventory(pool, owners)
    assert store.q("SELECT id FROM submissions WHERE status='queued'") == [(ids[-1],)]

    # Only a confirmed delivery frees the provider slot. A replay through
    # the same child must not start another job or consume another debit.
    assert command("lose-ack", [0]) == {0: first[0]}
    receipt = flow._receipt(store, first[0], 0.0)
    assert flow._book(pool)[first[0]] == ("validation", "done", 0, receipt)
    assert store.q("SELECT sid,receipt FROM enable_lane_claims WHERE receipt IS NOT NULL") == [
        (first[0], enable_lanes.digest(receipt))
    ]
    with read_db(reader) as db:
        assert dict(db.execute("SELECT sid,lane FROM pool_slots")) == owners
    assert command("retry", [0]) == {0: first[0]}
    assert flow._book(pool)[first[0]] == ("validation", "done", 1, receipt)
    assert store.q("SELECT id FROM submissions WHERE status='queued'") == [(ids[-1],)]
    assert command("start", [0]) == {0: ids[-1]}
    active = {**first, 0: ids[-1]}
    assert command("inventory") == {
        i: (sid, sorted(active.values())) for i, sid in active.items()
    }
    _inventory(pool, {sid: i for i, sid in active.items()})
    assert command("finish") == active
    command("empty")
    assert command("stop") == {
        i: [sid, ids[-1]] if i == 0 else [sid] for i, sid in first.items()
    }
    flow._receipts(pool, {**owners, ids[-1]: 0})
    assert store.budget("agent") == (30, 6)
    with read_db(reader) as db:
        assert db.execute("SELECT COUNT(*) FROM pool_claims WHERE started=1").fetchone() == (6,)
        assert db.execute("SELECT COUNT(*) FROM pool_closed").fetchone() == (5,)
        assert not db.execute(
            "SELECT 1 FROM pool_slots WHERE session IS NOT NULL OR sid IS NOT NULL"
        ).fetchall()


def test_five_processes_share_one_ledger_and_reuse_only_a_settled_lane(hub, tmp_path, monkeypatch):
    _process_wave(hub, tmp_path, monkeypatch)
