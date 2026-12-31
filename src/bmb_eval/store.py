"""Node-side job queue, result release and ladder state (sqlite, state/node.db)."""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from .errors import EvalError

SCHEMA = """
CREATE TABLE IF NOT EXISTS submissions (
    id TEXT PRIMARY KEY,
    task TEXT NOT NULL,
    submitter TEXT NOT NULL,
    day TEXT NOT NULL,
    status TEXT NOT NULL,          -- queued | running | done
    created REAL NOT NULL,
    release_at REAL NOT NULL,      -- result hidden until this time
    finished REAL,
    result TEXT,                   -- exported payload (already gated)
    posted INTEGER NOT NULL DEFAULT 0  -- result delivered to the hub
);
CREATE INDEX IF NOT EXISTS by_quota ON submissions(submitter, task, day);
CREATE TABLE IF NOT EXISTS counters (name TEXT PRIMARY KEY, value INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS ladder (
    submitter TEXT NOT NULL,
    task TEXT NOT NULL,
    contract_version INTEGER NOT NULL,
    score REAL NOT NULL,
    metrics TEXT NOT NULL,
    PRIMARY KEY (submitter, task, contract_version)
);
"""


class Store:
    def __init__(self, state_dir: Path):
        self.db = sqlite3.connect(state_dir / "node.db", check_same_thread=False)
        self.db.executescript(SCHEMA)
        cols = {r[1] for r in self.db.execute("PRAGMA table_info(submissions)")}
        if "split" not in cols:   # nodes installed before held-out test sets
            self.db.execute("ALTER TABLE submissions ADD COLUMN split TEXT NOT NULL DEFAULT 'validation'")
            self.db.commit()
        if "kind" not in cols:    # nodes installed before baseline finals: every job was an agent's
            self.db.execute("ALTER TABLE submissions ADD COLUMN kind TEXT NOT NULL DEFAULT 'agent'")
            self.db.commit()
        if "owner" not in cols:   # nodes installed before reloads: one process ran everything
            self.db.execute("ALTER TABLE submissions ADD COLUMN owner TEXT")
            self.db.commit()
        self.lock = threading.Lock()

    def add(self, sid: str, task: str, submitter: str, release_after_s: int,
            split: str = "validation", kind: str = "agent") -> None:
        now = time.time()
        with self.lock, self.db:
            self.db.execute(
                "INSERT OR IGNORE INTO submissions (id, task, submitter, day, status, created, "
                "release_at, finished, result, posted, split, kind) VALUES (?,?,?,?,?,?,?,?,?,0,?,?)",
                (sid, task, submitter, _day(), "queued", now, now + release_after_s, None, None, split,
                 kind))

    def refuse_new(self, sid: str, task: str, submitter: str, split: str, kind: str,
                   result: dict) -> None:
        """Record a new denial immediately. A duplicate cannot finish another caller's job."""
        now = time.time()
        with self.lock, self.db:
            self.db.execute(
                "INSERT INTO submissions (id, task, submitter, day, status, created, "
                "release_at, finished, result, posted, split, kind) VALUES (?,?,?,?,'done',?,?,?,?,0,?,?) "
                "ON CONFLICT(id) DO NOTHING",
                (sid, task, submitter, _day(now), now, now, now, json.dumps(result), split, kind))

    @contextmanager
    def reserve_job(self, sid: str, task: str, submitter: str, split: str, kind: str,
                    owner: str | None, release_after_s: int, *, daily_limit: int,
                    total_limit: int | None, final_limit: int | None) -> Iterator[bool]:
        """One local ledger, not multiple copies of it. Only the winner may publish
        the queue descriptor. Roll the reservation back if that publication fails."""
        with self.lock, self.db:
            # Serialize across Store connections as well as threads. No blob I/O
            # or inference here: only the job's small local descriptor.
            self.db.execute("BEGIN IMMEDIATE")
            if self.db.execute("SELECT 1 FROM submissions WHERE id=?", (sid,)).fetchone():
                yield False
                return
            now = time.time()
            day = _day(now)
            if split == "validation":
                today, total = self.db.execute(
                    "SELECT COUNT(CASE WHEN day=? THEN 1 END), COUNT(*) FROM submissions "
                    "WHERE submitter=? AND task=? AND split='validation'",
                    (day, submitter, task)).fetchone()
                if today >= daily_limit or (total_limit is not None and total >= total_limit):
                    raise EvalError("quota_exceeded")
            elif split == "test" and final_limit is not None:
                if self._count_final(task, kind) >= final_limit:
                    raise EvalError("final_quota_exceeded")
            else:
                raise ValueError("Missing split or quota")
            self.db.execute(
                "INSERT INTO submissions (id, task, submitter, day, status, created, "
                "release_at, posted, split, kind, owner) VALUES (?,?,?,?,'running',?,?,0,?,?,?)",
                (sid, task, submitter, day, now, now + release_after_s, split, kind, owner))
            yield True

    def count_today(self, submitter: str, task: str) -> int:
        with self.lock:
            return self.db.execute(
                "SELECT COUNT(*) FROM submissions WHERE submitter=? AND task=? AND day=? "
                "AND split='validation'", (submitter, task, _day())).fetchone()[0]

    def count_total(self, submitter: str, task: str) -> int:
        """Validation submissions this submitter (one agent run's token) ever made to the task."""
        with self.lock:
            return self.db.execute(
                "SELECT COUNT(*) FROM submissions WHERE submitter=? AND task=? AND split='validation'",
                (submitter, task)).fetchone()[0]

    def count_final(self, task: str, kind: str = "agent") -> int:
        """Final (test set) evaluations run or accepted for this task, ever, of one
        kind: "baseline" (BioModelBench's reference models) or "agent" (everything
        else, including rows from before kinds existed)."""
        with self.lock:
            return self._count_final(task, kind)

    def _count_final(self, task: str, kind: str) -> int:
        op = "=" if kind == "baseline" else "!="
        return self.db.execute(
            f"SELECT COUNT(*) FROM submissions WHERE task=? AND split='test' AND kind {op} 'baseline'",
            (task,)).fetchone()[0]

    def next_queued(self, owner: str | None = None) -> tuple[str, str, str] | None:
        """Claim the oldest queued job, in one statement: two workers never get one job."""
        with self.lock, self.db:
            return next(iter(self.db.execute(
                "UPDATE submissions SET status='running', owner=? WHERE id = (SELECT id FROM submissions "
                "WHERE status='queued' ORDER BY created LIMIT 1) RETURNING id, task, submitter",
                (owner,)).fetchall()), None)

    def start(self, sid: str, owner: str | None = None) -> None:
        """`owner`: the worker process that runs it (handoff.Instance)."""
        with self.lock, self.db:
            self.db.execute("UPDATE submissions SET status='running', owner=? WHERE id=?", (owner, sid))

    def finish(self, sid: str, result: dict) -> None:
        with self.lock, self.db:
            self.db.execute(
                "UPDATE submissions SET status='done', finished=?, result=? WHERE id=?",
                (time.time(), json.dumps(result), sid))

    def settle_job(self, sid: str, owner: str | None, result: dict, *,
                   refused_split: str | None = None, uncount: bool = False) -> bool:
        """Publish and adjust the charge together, only for the current running owner.
        A NULL owner is for a single controller, not a lease for concurrent workers."""
        now = time.time()
        with self.lock, self.db:
            return self.db.execute(
                "UPDATE submissions SET status='done', finished=?, result=?, "
                "release_at=CASE WHEN ? IS NULL THEN release_at ELSE ? END, "
                "split=CASE WHEN ? AND split IN ('validation', 'test') THEN split || '_refused' "
                "ELSE COALESCE(?, split) END WHERE id=? AND status='running' AND owner IS ?",
                (now, json.dumps(result), refused_split, now, uncount, refused_split,
                 sid, owner)).rowcount == 1

    def refuse(self, sid: str, split: str, result: dict) -> None:
        """A recorded job turned out to be refusable (a model file failed its hash while
        downloading): finish it as a refusal, released at once, under `split` ("test_refused"
        for a final, so it isn't counted as one). One statement, so no quota count ever
        sees the job missing."""
        now = time.time()
        with self.lock, self.db:
            self.db.execute(
                "UPDATE submissions SET status='done', finished=?, result=?, release_at=?, split=? "
                "WHERE id=?", (now, json.dumps(result), now, split, sid))

    def uncount(self, sid: str) -> None:
        """Keep a finished job, but out of every quota and final-evaluation count (its
        split becomes e.g. "test_refused", as for a refused final)."""
        with self.lock, self.db:
            self.db.execute("UPDATE submissions SET split = split || '_refused' WHERE id=? "
                            "AND split IN ('validation', 'test')", (sid,))

    def has(self, sid: str) -> bool:
        with self.lock:
            return self.db.execute("SELECT 1 FROM submissions WHERE id=?", (sid,)).fetchone() is not None

    def released_unposted(self) -> list[tuple[str, dict]]:
        """Finished results whose release time has passed and that the hub
        has not received yet. Holding them here, on the provider's side, is
        what keeps run time from being observable."""
        with self.lock:
            rows = self.db.execute(
                "SELECT id, result FROM submissions WHERE status='done' AND posted=0 "
                "AND release_at <= ? ORDER BY created", (time.time(),)).fetchall()
        return [(r[0], json.loads(r[1])) for r in rows]

    def unposted(self) -> list[str]:
        """Every job this node holds whose result the hub hasn't received yet."""
        with self.lock:
            return [r[0] for r in self.db.execute(
                "SELECT id FROM submissions WHERE posted=0").fetchall()]

    def mark_posted(self, sid: str) -> None:
        with self.lock, self.db:
            self.db.execute("UPDATE submissions SET posted=1 WHERE id=?", (sid,))

    def unfinished(self) -> list[str]:
        with self.lock:
            return [r[0] for r in self.db.execute(
                "SELECT id FROM submissions WHERE status IN ('queued', 'running')").fetchall()]

    def forget(self, sid: str) -> None:
        """Drop a job that can't be resumed: it no longer counts toward any quota
        or final-evaluation cap, and the hub hands it out again."""
        with self.lock, self.db:
            self.db.execute("DELETE FROM submissions WHERE id=?", (sid,))

    def release_job(self, sid: str, descriptor: Path, *, owner: str | None = None,
                    lost_only: bool = False) -> bool:
        """Return an unfinished reservation without deleting a newer claim or a result."""
        with self.lock, self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if lost_only:
                # A resume scan is just a hint: a job can finish or be replaced
                # before we acquire this same lock used for publishing new work.
                try:
                    descriptor.lstat()
                except FileNotFoundError:
                    pass
                else:
                    return False
                return self.db.execute(
                    "DELETE FROM submissions WHERE id=? AND status IN ('queued', 'running')",
                    (sid,)).rowcount == 1
            removed = self.db.execute(
                "DELETE FROM submissions WHERE id=? AND status='running' AND owner IS ?",
                (sid, owner)).rowcount == 1
            if removed:
                descriptor.unlink(missing_ok=True)
            return removed

    def requeue(self, sid: str) -> bool:
        """A running job goes back to this node's queue, to run again from the start (a
        batch that didn't predict it). True if it was running."""
        with self.lock, self.db:
            return self.db.execute("UPDATE submissions SET status='queued' WHERE id=? AND status='running'",
                                   (sid,)).rowcount > 0

    def requeue_running(self, live: set[str] = frozenset()) -> int:
        """Runs interrupted mid-flight go back to the queue: all but those of the workers
        still running (`live`)."""
        with self.lock, self.db:
            return self.db.execute(
                "UPDATE submissions SET status='queued' WHERE status='running' AND (owner IS NULL OR owner "
                f"NOT IN ({','.join('?' * len(live))}))", tuple(live)).rowcount

    def summary(self) -> dict:
        with self.lock:
            rows = self.db.execute(
                "SELECT task, status, COUNT(*) FROM submissions GROUP BY task, status").fetchall()
        out: dict = {}
        for task, status, n in rows:
            out.setdefault(task, {})[status] = n
        return out

    def bump(self, name: str, reset: bool = False) -> int:
        with self.lock, self.db:
            if reset:
                self.db.execute("INSERT OR REPLACE INTO counters VALUES (?, 0)", (name,))
                return 0
            self.db.execute(
                "INSERT INTO counters VALUES (?, 1) "
                "ON CONFLICT(name) DO UPDATE SET value = value + 1", (name,))
            return self.db.execute("SELECT value FROM counters WHERE name=?",
                                   (name,)).fetchone()[0]

    def count(self, name: str) -> int:
        """A counter's value, unchanged."""
        with self.lock:
            row = self.db.execute("SELECT value FROM counters WHERE name=?", (name,)).fetchone()
            return row[0] if row else 0

    # ---------------------------------------------------------------- ladder

    def ladder_best(self, submitter: str, task: str, version: int) -> tuple[float, dict] | None:
        with self.lock:
            row = self.db.execute(
                "SELECT score, metrics FROM ladder WHERE submitter=? AND task=? "
                "AND contract_version=?", (submitter, task, version)).fetchone()
        return (row[0], json.loads(row[1])) if row else None

    def ladder_set(self, submitter: str, task: str, version: int, score: float,
                   metrics: dict) -> None:
        with self.lock, self.db:
            self.db.execute("INSERT OR REPLACE INTO ladder VALUES (?,?,?,?,?)",
                            (submitter, task, version, score, json.dumps(metrics)))


def _day(now: float | None = None) -> str:
    return time.strftime("%Y-%m-%d", time.gmtime(now))
