"""Restarting a Modal node without a gap (`systemctl --user reload`).

A restart used to stop intake until the longest running evaluation ended (up to
drain_timeout_s, two hours): every code update cost the node's tasks that long. A
Modal node's evaluations run in Modal's containers, so two workers can share one
node for a while. `bmb-eval run` is then a supervisor of worker processes:

    SIGHUP             start a new worker (the code and config now on disk); once it
                       takes work, the old one stops taking any, finishes what it
                       runs and exits. A new worker that never gets that far is
                       stopped, the old one goes on, and another is tried every
                       RETRY_S (after an approved update, the old one takes no work).
    SIGTERM, SIGINT    passed on: every worker drains; a second one stops them at once
    a worker dies      it is started again

Each worker holds a lock on state/instances/<id> while it lives (the kernel drops it
however the process ends), so the others know whose jobs, sandboxes and volumes are
still in use.
"""
from __future__ import annotations

import fcntl
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

READY_S = 300            # a new worker gets this long to take work before it is given up
RETRY_S = 60
RESPAWN_S = 10


class Instance:
    """This worker's entry among the node's live workers, for as long as it is open."""

    def __init__(self, state_dir: Path, iid: str):
        self.dir, self.id = _dir(state_dir), iid
        while True:
            self._f = (self.dir / iid).open("a+")
            fcntl.flock(self._f, fcntl.LOCK_EX)
            # Another worker may have taken the file, not yet locked, for a dead one's.
            try:
                if os.fstat(self._f.fileno()).st_ino == (self.dir / iid).stat().st_ino:
                    break
            except FileNotFoundError:
                pass
            self._f.close()
        self._says({"pid": os.getpid(), "ready": False})

    def _says(self, what: dict) -> None:
        self._f.seek(0)
        self._f.truncate()
        self._f.write(json.dumps(what))
        self._f.flush()

    def ready(self, yes: bool = True) -> None:
        """This worker takes work (the one it replaces may stop), or no longer does."""
        self._says({"pid": os.getpid(), "ready": yes})

    def close(self) -> None:
        (self.dir / self.id).unlink(missing_ok=True)
        self._f.close()


def _dir(state_dir: Path) -> Path:
    d = Path(state_dir) / "instances"
    d.mkdir(parents=True, exist_ok=True)
    return d


def live(state_dir: Path) -> dict[str, dict]:
    """The node's running workers: id -> {"pid", "ready"}. Entries of dead ones are removed."""
    out = {}
    for p in _dir(state_dir).iterdir():
        try:
            with p.open("r+") as f:
                try:
                    fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    out[p.name] = json.loads(f.read() or "{}")
                else:
                    p.unlink(missing_ok=True)
        except FileNotFoundError:
            continue
        except ValueError:                   # read while it was being written
            out[p.name] = {}
    return out


class Supervisor:
    def __init__(self, cfg_path: Path, state_dir: Path, command: list[str] | None = None):
        self.state_dir = state_dir
        self.command = command or [sys.executable, "-m", "bmb_eval.cli", "--config", str(cfg_path),
                                   "run", "--worker"]
        self.current: subprocess.Popen | None = None
        self.next: subprocess.Popen | None = None
        self.next_deadline = 0.0
        self.old: list[subprocess.Popen] = []
        self.respawn_at = 0.0
        self.stopping = 0                    # stop signals received
        self.told: dict[int, int] = {}       # worker pid -> stop signals sent to it
        self.reload_at: float | None = None  # when to start a replacement

    def _say(self, msg: str) -> None:
        print(f"supervisor: {msg}", flush=True)

    def _spawn(self) -> subprocess.Popen:
        # Its own process group: Ctrl-C in a terminal reaches only the supervisor, which passes it on.
        return subprocess.Popen(self.command, start_new_session=True)

    def _stop(self, p: subprocess.Popen, times: int = 1) -> None:
        """Send a worker a stop signal until it has had this many: one drains it, two end it at
        once. One per look: two in a row can arrive as one."""
        if self.told.get(p.pid, 0) < times:
            self.told[p.pid] = self.told.get(p.pid, 0) + 1
            p.send_signal(signal.SIGTERM)

    def _workers(self) -> list[subprocess.Popen]:
        return [p for p in (self.current, self.next, *self.old) if p is not None and p.poll() is None]

    def _on_stop(self, signum, frame) -> None:
        self.stopping += 1

    def _on_reload(self, signum, frame) -> None:
        self.reload_at = 0.0

    def step(self) -> bool:
        """One look at the workers; False once stopped and none is left."""
        self.old = [p for p in self.old if p.poll() is None]
        if self.stopping:
            for p in self._workers():
                self._stop(p, min(self.stopping, 2))
            return bool(self._workers())
        if self.next is not None:
            ready = any(i.get("pid") == self.next.pid and i.get("ready") for i in live(self.state_dir).values())
            if ready:
                self._say(f"worker {self.next.pid} takes work; the old one finishes its evaluations")
                if self.current is not None and self.current.poll() is None:
                    self._stop(self.current)
                    self.old.append(self.current)
                self.current, self.next = self.next, None
            elif self.next.poll() is not None or time.time() > self.next_deadline:
                self._say(f"the new worker {self.next.pid} didn't take work "
                          f"({'it exited' if self.next.poll() is not None else 'timed out'}); keeping the old one, trying again in {RETRY_S} s")
                if self.next.poll() is None:
                    self._stop(self.next)
                    self.old.append(self.next)
                self.next = None
                if self.reload_at is None:
                    self.reload_at = time.time() + RETRY_S
        elif self.reload_at is not None and time.time() >= self.reload_at:
            self.reload_at = None
            self.next, self.next_deadline = self._spawn(), time.time() + READY_S
            self._say(f"reload: started worker {self.next.pid}")
        if self.current is None or self.current.poll() is not None:
            if self.current is not None:
                self._say(f"worker {self.current.pid} exited ({self.current.poll()}); starting it again")
                self.current, self.respawn_at = None, time.time() + RESPAWN_S
            if self.next is None and time.time() >= self.respawn_at:
                self.current = self._spawn()
        return True

    def run(self) -> None:
        for s in (signal.SIGTERM, signal.SIGINT):
            signal.signal(s, self._on_stop)
        signal.signal(signal.SIGHUP, self._on_reload)
        while self.step():
            time.sleep(0.5)
