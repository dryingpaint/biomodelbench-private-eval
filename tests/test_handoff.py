"""Replacing a Modal node's worker while it runs evaluations (handoff.py)."""
from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import textwrap
import threading
import time

import pytest

from bmb_eval import approval, audit, cli, handoff, node
from bmb_eval.config import PKG
from bmb_eval.node import Worker
from test_modal_backend import EXAMPLE_BUNDLE, _submit, fm, modal_connected, store_view  # noqa: F401
from test_node import hub, provider_files  # noqa: F401


def _until(cond, s=20):
    end = time.time() + s
    while not (got := cond()) and time.time() < end:
        time.sleep(0.05)
    assert got
    return got


def _start(cfg):
    """A worker as run_forever starts it, without its signal handlers (main thread only)."""
    w = Worker(cfg)
    w._instance = handoff.Instance(cfg.state_dir, w.runner.sandbox.instance)
    w.store.requeue_running(w._other_workers())
    return w


def test_a_new_worker_takes_work_while_the_old_one_finishes(modal_connected, monkeypatch):  # noqa: F811
    cfg, store, url, agent, _ = modal_connected
    old = _start(cfg)
    gate, started, real = threading.Event(), threading.Event(), old.runner.evaluate
    monkeypatch.setattr(old.runner, "evaluate", lambda *a, **k: (started.set(), gate.wait(60), real(*a, **k))[2])
    slow = _submit(agent, "split_task")
    old.step()
    assert started.wait(30)
    new = _start(cfg)
    assert new.store.next_queued(new._owner()) is None              # the old one's job stays its own
    new.step()
    assert handoff.live(cfg.state_dir)[new._instance.id]["ready"]
    old._on_signal(signal.SIGTERM, None)
    old._last_hello = 0.0
    old.step()
    assert store_view(store)["accepting"]                           # it doesn't say the node stopped
    quick = _submit(agent, "split_task")
    new.drain(max_s=60)
    assert agent.status(quick)["result"]["status"] == "ok" and agent.status(slow)["status"] == "pending"
    new._last_hello = 0.0
    new.step()                                                      # reports both workers' jobs as held
    assert store.q("SELECT status FROM submissions WHERE id=?", (slow,), one=True)[0] == "assigned"
    gate.set()
    assert old.serve() is True
    assert agent.status(slow)["result"]["status"] == "ok"
    old._instance.close()
    assert set(handoff.live(cfg.state_dir)) == {new._instance.id}
    assert audit.verify(cfg.state_dir)[0]


def test_the_jobs_of_a_worker_that_died_finishing_are_run_again(modal_connected):  # noqa: F811
    cfg, store, url, agent, _ = modal_connected
    old, new = _start(cfg), _start(cfg)
    old.runner.evaluate = lambda *a, **k: time.sleep(3600)
    sid = _submit(agent, "split_task")
    old.step()
    _until(lambda: old._jobs)
    new.step()
    assert new.store.unfinished() == [sid] and not new._jobs
    old._instance.close()                                           # as the kernel does when it dies
    new._others_checked = 0.0
    new.drain(max_s=60)
    assert agent.status(sid)["result"]["status"] == "ok"
    assert new.store.count_today("agent-modal", "split_task") == 1


def test_a_new_worker_that_takes_no_work_yet_leaves_the_check_in_to_the_old(modal_connected):  # noqa: F811
    cfg, store, *_ = modal_connected
    old = _start(cfg)
    old.step()
    new = _start(cfg)
    new.accepting = lambda: False
    new.step()
    assert store_view(store)["accepting"] and not handoff.live(cfg.state_dir)[new._instance.id]["ready"]
    del new.accepting
    new.step()
    assert handoff.live(cfg.state_dir)[new._instance.id]["ready"]
    # Both stopping: neither has a successor, so the hub hears that the node takes no work.
    for w in (old, new):
        w._on_signal(signal.SIGTERM, None)
    new._last_hello = 0.0
    new.step()
    assert not store_view(store)["accepting"]


def test_an_update_on_disk_stops_nothing_until_it_is_approved(modal_connected, monkeypatch):  # noqa: F811
    cfg, *_ = modal_connected
    w = Worker(cfg)
    assert w.accepting()
    real = approval._dir_hash
    monkeypatch.setattr(approval, "_dir_hash", lambda d, *a: "new code" if d == PKG else real(d, *a))
    monkeypatch.setattr(node, "stale_image_message", lambda cfg: "image older than the code")
    w._accepting = (0.0, False)
    assert w.accepting()                                            # it runs what it started with
    fresh = Worker(cfg)
    assert not fresh.accepting()                                    # new code runs only once approved
    approval.approve(cfg)
    w._accepting = (0.0, False)
    assert not w.accepting() and "waits for its worker" in w.why_not()


def test_a_dead_workers_entry_is_dropped(tmp_path):
    code = ("import sys, pathlib; from bmb_eval.handoff import Instance; "
            "i = Instance(pathlib.Path(sys.argv[1]), 'dead'); import os; os._exit(9)")
    subprocess.run([sys.executable, "-c", code, str(tmp_path)], env={**os.environ, "PYTHONPATH": str(PKG.parent)})
    mine = handoff.Instance(tmp_path, "mine")
    assert (tmp_path / "instances" / "dead").exists()
    assert set(handoff.live(tmp_path)) == {"mine"} and not (tmp_path / "instances" / "dead").exists()
    mine.close()


def test_two_processes_keep_one_audit_chain(tmp_path):
    code = ("import sys, pathlib; from bmb_eval import audit; "
            "[audit.record(pathlib.Path(sys.argv[1]), 'x', i=i) for i in range(200)]")
    ps = [subprocess.Popen([sys.executable, "-c", code, str(tmp_path)],
                           env={**os.environ, "PYTHONPATH": str(PKG.parent)}) for _ in range(3)]
    assert [p.wait(60) for p in ps] == [0, 0, 0]
    assert audit.verify(tmp_path) == (True, 600, "ok")


# ------------------------------------------------------------- the supervisor

WORKER = textwrap.dedent("""
    import os, pathlib, signal, sys, time
    from bmb_eval.handoff import Instance
    state = pathlib.Path(sys.argv[1])
    log = lambda what: (state / "log").open("a").write(f"{os.getpid()} {what}\\n")
    n = [0]
    signal.signal(signal.SIGTERM, lambda *a: (n.__setitem__(0, n[0] + 1), log("term")))
    me = Instance(state, f"w{os.getpid()}")
    log("start")
    if not (state / "broken").exists():
        me.ready()
    while not (n[0] and (state / "finish").exists()) and n[0] < 2:
        time.sleep(0.02)
    log("end")
""")


@pytest.fixture
def supervisor(tmp_path, monkeypatch):
    monkeypatch.setenv("PYTHONPATH", str(PKG.parent))
    monkeypatch.setattr(handoff, "RESPAWN_S", 0)
    (tmp_path / "worker.py").write_text(WORKER)
    s = handoff.Supervisor(tmp_path / "config.yaml", tmp_path,
                           [sys.executable, str(tmp_path / "worker.py"), str(tmp_path)])
    s.log = lambda: [tuple(x.split()) for x in (tmp_path / "log").read_text().splitlines()] \
        if (tmp_path / "log").exists() else []
    s.step()
    _until(lambda: len(s.log()) == 1)
    yield s, tmp_path
    for p in s._workers():
        p.kill()


def _step_until(s, cond, sec=20):
    return _until(lambda: (s.step(), cond())[1], sec)


def test_reload_starts_the_new_worker_before_stopping_the_old(supervisor):
    s, state = supervisor
    first = s.current
    s._on_reload(None, None)
    _step_until(s, lambda: s.current is not first and s.next is None)
    _until(lambda: (str(first.pid), "term") in s.log())
    assert [w for _, w in s.log()] == ["start", "start", "term"] and first.poll() is None
    # Stopping now lets both finish: the old one isn't signalled a second time.
    second = s.current
    s._on_stop(None, None)
    assert s.step()
    _until(lambda: (str(second.pid), "term") in s.log())
    assert first.poll() is None and second.poll() is None
    (state / "finish").touch()
    _until(lambda: not s.step())
    assert [w for _, w in s.log()].count("term") == 2


def test_a_new_worker_that_takes_no_work_is_given_up_and_tried_again(supervisor, monkeypatch):
    s, state = supervisor
    monkeypatch.setattr(handoff, "READY_S", 1)
    monkeypatch.setattr(handoff, "RETRY_S", 1)
    first = s.current
    (state / "broken").touch()
    (state / "finish").touch()
    s._on_reload(None, None)
    _step_until(s, lambda: s.next is not None)
    second = s.next
    _step_until(s, lambda: s.next is None and second.poll() is not None)
    assert s.current is first and first.poll() is None and (str(first.pid), "term") not in s.log()
    (state / "broken").unlink()
    _step_until(s, lambda: s.current is not first)


def test_a_dead_worker_is_started_again_and_two_signals_stop_at_once(supervisor):
    s, _ = supervisor
    first = s.current
    first.kill()
    _step_until(s, lambda: s.current is not None and s.current is not first and len(s.log()) == 2)
    s._on_stop(None, None)
    s._on_stop(None, None)
    _until(lambda: not s.step())


def test_the_service_reloads_a_modal_node(modal_connected, tmp_path, monkeypatch):  # noqa: F811
    cfg, *_ = modal_connected
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setattr(cli.platform, "system", lambda: "Linux")
    monkeypatch.setattr(cli.shutil, "which", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(cli, "_service_state", lambda name: "active")
    calls = []
    monkeypatch.setattr(cli.subprocess, "run",
                        lambda cmd, **kw: calls.append(cmd[2]) or subprocess.CompletedProcess(cmd, 0, "", ""))
    assert cli._install_service(cfg) == (True, "")                  # a new unit: a restart, once
    assert "restart" in calls and "reload" not in calls
    unit = (tmp_path / "home" / ".config/systemd/user/bmb-eval-modal.service").read_text()
    assert "ExecReload=/bin/kill -HUP $MAINPID" in unit
    calls.clear()
    assert cli._install_service(cfg) == (True, "")
    assert "reload" in calls and "restart" not in calls


# ------------------------------------------------- real processes, end to end

NODE = textwrap.dedent("""
    import functools, itertools, os, sys, time
    from pathlib import Path
    cfg, modal_root, tests, *worker = sys.argv[1:]
    sys.path.insert(0, tests)
    import fake_modal
    from bmb_eval import cli, config, handoff, modal_backend, node, runner
    config.default_min_free_gb = lambda blob_dir: 0          # as conftest.py
    fm = fake_modal.FakeModal(Path(modal_root))
    fm._ids = itertools.count(os.getpid() * 1000)             # sandbox ids are unique, as Modal's
    modal_backend.import_modal = lambda settings=None: fm
    modal_backend.EXIT_POLLS, node.POLL_S = 1, 0.2
    real = runner.Runner.evaluate
    def evaluate(self, *a, **k):
        with (Path(cfg).parent / "ran").open("a") as f:
            f.write(k["run_id"] + "\\n")
        time.sleep(4)
        return real(self, *a, **k)
    runner.Runner.evaluate = evaluate
    handoff.Supervisor = functools.partial(handoff.Supervisor,
                                           command=[sys.executable, *sys.argv[:4], "--worker"])
    cli.main(["--config", cfg, "run", *worker])
""")


def test_a_reload_under_load_loses_no_job_and_the_hub_never_sees_a_gap(modal_connected, tmp_path):  # noqa: F811
    cfg, store, url, agent, fake = modal_connected
    script, log = tmp_path / "node.py", (tmp_path / "node.log").open("w")
    script.write_text(NODE)
    p = subprocess.Popen([sys.executable, str(script), str(cfg.path), str(fake.root), os.path.dirname(__file__)],
                         stdout=log, stderr=subprocess.STDOUT)
    workers = lambda: {i for i, w in handoff.live(cfg.state_dir).items() if w.get("ready")}
    try:
        first = _until(workers, 60)
        ran = lambda: (cfg.path.parent / "ran").read_text().split() if (cfg.path.parent / "ran").exists() else []
        jobs = [_submit(agent, "split_task") for _ in range(2)]
        _until(lambda: len(ran()) == 2)                             # the old worker is busy
        p.send_signal(signal.SIGHUP)
        seen, end = [], time.time() + 90
        while time.time() < end and not (len(jobs) >= 6 and not first & set(handoff.live(cfg.state_dir))
                                         and all(agent.status(j)["status"] == "done" for j in jobs)):
            seen.append(bool(store_view(store)["accepting"]))
            if len(jobs) < 6:
                jobs.append(_submit(agent, "split_task"))
            time.sleep(0.5)
        assert [agent.status(j)["result"]["status"] for j in jobs] == ["ok"] * len(jobs), \
            (tmp_path / "node.log").read_text()
        assert all(seen) and sorted(ran()) == sorted(jobs)          # each job ran once
        assert workers() and not workers() & first
        assert audit.verify(cfg.state_dir)[0]
        p.send_signal(signal.SIGTERM)
        assert p.wait(30) == 0 and not store_view(store)["accepting"]
    finally:
        for w in handoff.live(cfg.state_dir).values():
            os.kill(w["pid"], signal.SIGKILL)
        p.kill()
