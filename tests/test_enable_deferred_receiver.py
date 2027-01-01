"""Local owner terminal + receiver; fictional identity, clock and durable records."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3

import pytest

from bmb_eval import enable_once
from test_enable_deferred import event  # noqa: F401
from test_enable_deferred_request import SESSION, channel, put  # noqa: F401
from test_enable_pool_release import insert

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from deploy.confidential.enable import request
    from tools import enable_request_receiver as receiver


class FakeService:
    """Independent test-only identity and a fresh SQLite connection for every read."""

    def __init__(self, path, expected):
        self.path, self.expected = path, expected
        self.active, self.writes = True, 0
        with closing(sqlite3.connect(path)) as db:
            db.execute("CREATE TABLE requests(session TEXT UNIQUE, nonce TEXT UNIQUE, body BLOB)")

    def authenticate(self, session, raw):
        return self.active and session == SESSION and raw == self.expected

    def record_once(self, session, raw):
        assert self.authenticate(session, raw) is True
        self.writes += 1
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("INSERT INTO requests VALUES(?,?,?)",
                       (session, request.parse(raw)["nonce"], raw))
            db.commit()
        return True

    def readback(self, session, nonce):
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute("SELECT body FROM requests WHERE session=? AND nonce=?",
                              (session, nonce)).fetchone()[0]


@pytest.fixture
def delivery(channel, monkeypatch):  # noqa: F811
    c = channel
    monkeypatch.setattr(receiver, "time", request.time)
    c.raw = request.issue()
    monkeypatch.setattr(request, "issue", lambda: c.raw)
    c.service = FakeService(c.box.parent / "fictional.db", c.raw)
    c.receive = lambda: receiver.receive(c.box, session=SESSION, service=c.service)
    c.serve = lambda: c.delivered.append(c.receive())
    return c


def test_real_writer_receiver_roundtrip(delivery):
    c = delivery
    c.submit()
    assert c.delivered == [c.raw] and c.elapsed < 5
    assert c.service.readback(SESSION, request.parse(c.raw)["nonce"]) == c.raw
    assert (c.box / "received.json").stat().st_mode & 0o777 == 0o600
    with pytest.raises(ValueError):
        c.receive()
    assert c.service.writes == 1


def test_heartbeat_refresh_during_durable_readback(delivery):
    c = delivery
    fetch = c.service.readback

    def refresh(session, nonce):
        saved = fetch(session, nonce)
        c.elapsed += 1
        next_pulse = c.box.parent / "fresh"
        put(next_pulse, {**c.pulse, "checked_at": c.pulse["checked_at"] + 1})
        os.replace(next_pulse, c.box / "channel.json")
        return saved
    c.service.readback = refresh
    c.submit()
    assert c.delivered == [c.raw]


@pytest.mark.parametrize("case", ["unknown_sender", "session", "no_service", "not_true",
                                  "changed", "no_marker", "extra", "prior_ack", "expired",
                                  "rewind", "bad_mode", "unlinked", "symlink"])
def test_reject_before_record(delivery, case):
    c = delivery

    def fault():
        p = c.box / "request.json"
        if case == "unknown_sender":
            c.service.expected = b"another request"
        elif case == "session":
            put(c.box / "channel.json", {**c.pulse, "session": "e" * 32})
        elif case == "no_service":
            c.service = None
        elif case == "not_true":
            c.service.authenticate = lambda *args: 1
        elif case == "changed":
            put(p, {**json.loads(c.raw), "slots": 4})
        elif case == "no_marker":
            (c.box / ".pending").unlink()
        elif case in ("prior_ack", "extra"):
            put(c.box / ("received.json" if case == "prior_ack" else "extra"), {})
        elif case in ("expired", "rewind"):
            c.elapsed = 5 if case == "expired" else -1
        elif case == "bad_mode":
            p.chmod(0o644)
        elif case in ("unlinked", "symlink"):
            p.unlink()
            if case == "symlink":
                p.symlink_to(c.box / ".pending")
            else:
                put(p, json.loads(c.raw))
        c.receive()

    c.serve = fault
    with pytest.raises(ValueError, match="Request unconfirmed"):
        c.submit()
    assert not (c.box / ".recording").exists()
    assert c.service is None or not c.service.writes
    assert (c.box / "received.json").exists() == (case == "prior_ack")


@pytest.mark.parametrize("case", ["echo", "exception", "lost", "wrong", "wrong_type", "revoked",
                                  "late", "rotated", "drift", "prior_ack"])
def test_uncertain_record_never_replayed(delivery, case):
    c = delivery
    record, readback = c.service.record_once, c.service.readback

    def commit(session, raw):
        if case == "echo":
            return True  # Nothing stored: the independent read must fail.
        record(session, raw)
        if case == "exception":
            raise OSError("DO_NOT_ECHO")
        return 1 if case == "lost" else True

    def fetch(session, nonce):
        raw = readback(session, nonce)
        if case == "wrong":
            return raw + b" "
        if case == "wrong_type":
            return bytearray(raw)
        if case == "revoked":
            c.service.active = False
        if case == "late":
            c.elapsed += 5
        if case == "rotated":
            put(c.box / "channel.json", {**c.pulse, "session": "f" * 32})
        if case == "drift":
            put(c.box / "request.json", {})
        if case == "prior_ack":
            put(c.box / "received.json", {})
        return raw

    c.service.record_once, c.service.readback = commit, fetch
    with pytest.raises(ValueError, match="Request unconfirmed") as failure:
        c.submit()
    assert "DO_NOT_ECHO" not in str(failure.value)
    assert (c.box / ".recording").exists()
    with pytest.raises(ValueError):
        c.receive()
    assert c.service.writes == (0 if case == "echo" else 1)
    if case == "prior_ack":
        assert (c.box / "received.json").read_bytes() == b"{}"
    else:
        assert not (c.box / "received.json").exists()


def test_concurrent_receivers_one_commit(delivery):
    c = delivery

    def contender(_):
        try:
            return c.receive()
        except ValueError:
            return None

    def race():
        with ThreadPoolExecutor(max_workers=4) as pool:
            assert list(pool.map(contender, range(4))).count(c.raw) == 1
    c.serve = race
    c.submit()
    assert c.service.writes == 1


def test_durable_record_blocks_replay_in_new_directory(delivery):
    c = delivery
    c.submit()
    copy = c.box.parent / "second"
    copy.mkdir(mode=0o700)
    put(copy / "channel.json", c.pulse)
    put(copy / ".pending", json.loads(c.raw))
    os.link(copy / ".pending", copy / "request.json")
    with pytest.raises(ValueError):
        receiver.receive(copy, session=SESSION, service=c.service)
    assert not (copy / "received.json").exists()
    assert c.service.readback(SESSION, request.parse(c.raw)["nonce"]) == c.raw


def test_atomic_ack_does_not_replace_competing_file(delivery, monkeypatch):
    c = delivery
    publish = receiver.relay._publish

    def race(folder, old, new):
        put(c.box / new, {"foreign": True})
        publish(folder, old, new)
    monkeypatch.setattr(receiver.relay, "_publish", race)
    with pytest.raises(ValueError, match="Request unconfirmed"):
        c.submit()
    assert c.service.writes == 1 and (c.box / ".recording").exists()
    assert (c.box / "received.json").read_bytes() == b'{"foreign":true}'


@pytest.mark.parametrize("hours", [0, 1, 12, 22, 23, 24])
def test_requester_can_leave_before_quiet_window(event, delivery, hours):  # noqa: F811
    f, c = event, delivery
    c.submit()
    assert c.delivered == [c.raw]
    nonce = request.parse(c.raw)["nonce"]
    f.key = f.watcher._PREFIX + nonce
    c.box.rename(c.box.with_name("closed"))
    assert not c.box.exists()
    f.raw = c.service.readback(SESSION, nonce)
    f.now = request.parse(f.raw)["issued_at"] + 3600 * hours + 1
    if hours >= 23:
        with pytest.raises(ValueError):
            f.go()
        f.free()
        assert not f.calls
        return
    s = f.store
    insert(s, "busy", "assigned")
    assert f.go() is None and not f.trail
    f.free()
    done = '{"synthetic":true}'
    s.q("UPDATE submissions SET status='done',result=? WHERE id='busy'", (done,))
    s.set_setting(enable_once.LAUNCH, dict(s.setting(enable_once.LAUNCH), removed=f.now - 1))
    assert f.go().receipt_sha256 == f.kit.sha(f.receipt)
    assert len(f.calls) == 5 and c.confirms == 1 and c.service.writes == 1
    assert f.handoff.status(s, f.r) == "completed"
    assert s.q("SELECT status,result FROM submissions WHERE id='busy'") == [("done", done)]
