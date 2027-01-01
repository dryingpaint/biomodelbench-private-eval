"""Interactive request, virtual wait, release and provider on fake records only."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import chdir
from datetime import datetime, timezone
import fcntl
import importlib.util
import json
import os
from threading import Event
from types import SimpleNamespace

import pytest

import test_enable_partner as partner
from test_enable_deferred import event as readiness  # noqa: F401
from test_enable_deferred_receiver import FakeService, receiver
from test_enable_deferred_request import SESSION
from test_enable_partner import evidence, observer, offline, record  # noqa: F401
from test_enable_pool_release import insert
from test_enable_start import channel, entry  # noqa: F401
from test_enable_swap import fixture_pins, owner, swap  # noqa: F401

spec = importlib.util.spec_from_file_location("foreground", partner.SCRIPT.with_name("foreground.py"))
fg = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fg)


def test_pinned_files():
    r, s = fg.load("request.py"), fg.load("start.py")
    assert r.PROOF == s.PROOF and r.DIGEST == s.DIGEST
    assert callable(s.handoff) and callable(r._submit)
    with pytest.raises(KeyError):
        fg.load("swap.py")


@pytest.mark.parametrize("name", ["request.py", "start.py"])
@pytest.mark.parametrize("fault", ["changed", "alias", "absent"])
def test_only_pinned_siblings(monkeypatch, tmp_path, name, fault):
    monkeypatch.setattr(fg, "__file__", str(tmp_path / "entry.py"))
    (tmp_path / "entry.py").touch()
    target = tmp_path / name
    if fault == "changed":
        target.write_bytes(b"raise AssertionError('wrong source executed')")
    if fault == "alias":
        target.symlink_to(partner.SCRIPT.with_name(name))
    with pytest.raises((ValueError, OSError)):
        fg.load(name)


@pytest.fixture
def session(channel, monkeypatch, tmp_path):  # noqa: F811
    c = channel
    c.ask = fg.load("request.py")
    # The parent setup explicitly substitutes the fictional proof in entry.
    c.ask.PROOF = entry.PROOF
    c.box = c.home / ".bmb-enable-request"
    c.box.mkdir(mode=0o700)
    c.pulse = c.box / "channel.json"
    c.standby = c.relay / "standby.json"
    c.offer = c.relay / "offer.json"
    c.staged = tmp_path / "test-staged"
    c.input.rename(c.staged)
    c.grant.rename(tmp_path / "test-window")
    c.owner.elapsed = -40
    c.events = []
    c.step = lambda event: None
    c.yes = True
    c.renew = True
    c.change = lambda d: d

    def emit(event):
        c.events.append(event)
        c.step(event)

    def new_heartbeat(delta=0, who=SESSION):
        data = entry.wire(schema="enable-request-channel/v1", session=who,
                          checked_at=int(c.owner.elapsed + partner.NOW) + delta)
        temp = tmp_path / "test-rotation"
        entry.save(temp, data)
        temp.replace(c.pulse)

    c.refresh = new_heartbeat
    c.refresh()
    entry.save(c.standby, entry.wire(schema="enable-foreground-standby/v1",
                                    session=SESSION, digest=entry.DIGEST))

    def answer():
        emit("request")
        return c.yes

    def acknowledge(delta):
        c.owner.elapsed += delta
        raw = (c.box / "request.json").read_bytes()
        c.receipt = dict(nonce=c.ask.parse(raw)["nonce"], request_sha256=partner.sha(raw),
                         session=SESSION)
        entry.save(c.box / "received.json",
                   entry.wire(schema="enable-request-received/v1", **c.receipt))
        emit("recorded")

    def wait(delta):
        assert not c.owner.calls and not c.owner.updates and not c.downloads
        assert 0 < delta <= 1
        c.owner.elapsed = min(c.owner.elapsed + delta, 0)
        if c.renew and int(c.owner.elapsed) % 5 == 0:
            c.refresh()
        emit("wait")
        if c.owner.elapsed >= 0:
            c.staged.rename(c.input)
            (tmp_path / "test-window").rename(c.grant)
            association = dict(schema="enable-foreground-window/v1", **c.receipt,
                               generation=c.health["generation"],
                               review_sha256=c.health["review_sha256"])
            entry.save(c.offer, entry.wire(**c.change(association)))
            emit("offer")

    original = entry.time.sleep

    def delivery(delta):
        original(delta)
        emit("ack")

    monkeypatch.setattr(entry.time, "sleep", delivery)
    c.ask.time = SimpleNamespace(time=entry.time.time, monotonic=entry.time.monotonic,
                                 sleep=acknowledge)
    c.ask._confirm = answer
    monkeypatch.setattr(fg, "time", SimpleNamespace(
        time=entry.time.time, monotonic=entry.time.monotonic, sleep=wait))
    c.go = lambda: fg.run(c.home, c.ask, entry)
    return c


def test_wait_then_supervised_once(session, capsys):
    c = session
    c.go()
    assert c.events == ["request", "recorded"] + ["wait"] * 40 + ["offer", "ack"]
    assert c.owner.updates == ["create", "update"] and not c.owner.prompts
    out = capsys.readouterr().out
    assert "Keep this terminal open" in out and "acknowledged" in out
    with pytest.raises(ValueError):
        c.go()
    assert c.owner.updates == ["create", "update"] and c.events.count("request") == 1


def no_change(c):
    with pytest.raises((OSError, ValueError)):
        c.go()
    assert not c.downloads and not c.owner.calls and not c.owner.updates


@pytest.mark.parametrize("fault", [
    "not_ready", "old_window", "old_reply", "wrong_receiver", "rotated", "not_private",
    "competing", "malformed", "decline", "withdrawn", "rotate_before_commit",
])
def test_no_publication(session, fault):
    c = session
    if fault == "not_ready":
        c.standby.unlink()
    if fault == "old_window":
        c.offer.touch()
    if fault == "old_reply":
        c.ack.touch()
    if fault == "wrong_receiver":
        c.refresh(who="b" * 32)
    if fault == "not_private":
        c.standby.chmod(0o644)
    if fault == "malformed":
        c.pulse.write_bytes(b"{}")
    if fault == "rotated":
        assert SESSION != "e" * 32
        c.step = lambda event: c.refresh(who="e" * 32) if event == "request" else None
    if fault == "decline":
        c.yes = False
    if fault == "withdrawn":
        c.step = lambda event: c.standby.unlink() if event == "request" else None
    if fault == "rotate_before_commit":
        def replace(event):
            if event == "request":
                other = c.home / "rotated"
                entry.save(other, c.standby.read_bytes())
                other.replace(c.standby)
        c.step = replace
    if fault == "competing":
        with c.standby.open("rb") as first:
            fcntl.flock(first, fcntl.LOCK_EX | fcntl.LOCK_NB)
            no_change(c)
    else:
        no_change(c)
    assert not (c.box / "request.json").exists()


@pytest.mark.parametrize("field", [
    "schema", "nonce", "session", "request_sha256", "generation", "review_sha256", "extra",
])
def test_exact_offer(session, field):
    session.change = lambda doc: {**doc, field: "x"}
    no_change(session)


@pytest.mark.parametrize("turns", [1, 2])
def test_one_atomic_heartbeat_rotation(session, monkeypatch, turns):
    c = session
    read = c.ask._read
    seen = 0

    def race(fd, name, **kwargs):
        nonlocal seen
        seen += 1
        if seen <= turns:
            c.refresh()
        return read(fd, name, **kwargs)

    monkeypatch.setattr(c.ask, "_read", race)
    fd = os.open(c.box, os.O_RDONLY | os.O_DIRECTORY)
    try:
        if turns == 1:
            assert c.ask._session(c.box, fd) == (SESSION, partner.NOW - 40)
        else:
            with pytest.raises(ValueError):
                c.ask._session(c.box, fd)
        assert seen == 2
    finally:
        os.close(fd)


@pytest.mark.parametrize("cut", [
    "expired", "clock_jump", "new_session", "silent", "removed", "substitution",
    "missing_receipt", "disconnected", "changed_standby", "request_link",
])
def test_wait_has_no_owner_actions(session, cut):
    c = session
    c.renew = cut != "silent"

    def interrupt(event):
        if event != "wait":
            return
        if cut == "expired":
            c.owner.elapsed += 15
            c.refresh()
        if cut == "clock_jump":
            c.owner.elapsed -= 10
            c.refresh()
        if cut == "new_session":
            c.refresh(who="c" * 32)
        if cut == "removed":
            c.pulse.unlink()
        if cut == "substitution":
            (c.box / "received.json").write_bytes(b"{}")
        if cut == "missing_receipt":
            (c.box / "received.json").unlink()
        if cut == "disconnected":
            raise KeyboardInterrupt
        if cut == "changed_standby":
            c.standby.unlink()
        if cut == "request_link":
            (c.box / ".pending").unlink()

    c.step = interrupt
    if cut == "disconnected":
        with pytest.raises(KeyboardInterrupt):
            c.go()
        assert not c.owner.updates and not c.downloads
    else:
        no_change(c)
    assert "recorded" in c.events and "offer" not in c.events


@pytest.mark.parametrize("field,value", [
    ("issued_at", partner.NOW - 41), ("issued_at", partner.NOW + 1),
    ("expires_at", partner.NOW + 86400), ("issued_at", True),
])
def test_review_must_belong_to_request(session, field, value):
    c = session
    path = c.staged / "review.json"
    doc = entry.json.loads(path.read_bytes())
    doc[field] = value
    path.write_bytes(entry.wire(**doc))
    c.health["review_sha256"] = partner.sha(path.read_bytes())
    no_change(c)
    assert "offer" in c.events


@pytest.mark.parametrize("stage,writes", [("metadata", []), ("create", ["create"])])
@pytest.mark.parametrize("kind", ["lost", "changed", "expired"])
def test_offer_rechecked_through_owner_operation(session, stage, writes, kind):
    c = session

    def during(phase):
        if stage == phase and c.offer.exists():
            if kind == "lost":
                c.offer.unlink()
            if kind == "changed":
                c.offer.write_bytes(b"{}")
            if kind == "expired":
                c.owner.elapsed += 16
                c.refresh()

    c.owner.mutation = during
    with pytest.raises((OSError, ValueError)):
        c.go()
    assert c.owner.updates == writes and not c.deliveries
    assert not (c.folder / "READY").exists()


@pytest.mark.parametrize("event", [
    "later", "deadline", "revoke", "rewind", "new_session", "packet", "changed_offer",
])
def test_delivery_after_ready_is_only_an_acknowledgment(session, event, capsys):
    c = session

    def after_receipt(phase):
        if phase != "ack":
            return
        assert (c.folder / "READY").exists() and c.ack.exists()
        c.owner.elapsed += 30 if event == "deadline" else 16
        c.refresh(who="b" * 32 if event == "new_session" else SESSION)
        if event == "revoke":
            c.grant.unlink()
        if event == "rewind":
            c.grant.write_bytes(entry.wire(**{**c.health, "checked_at": partner.NOW - 1}))
        if event == "packet":
            (c.input / "review.json").write_bytes(b"{}")
        if event == "changed_offer":
            c.offer.unlink()

    c.step = after_receipt
    if event == "later":
        c.go()
    else:
        with pytest.raises((OSError, ValueError)):
            c.go()
    assert ("acknowledged" in capsys.readouterr().out) == (event == "later")
    assert len(c.deliveries) == 1 and c.owner.updates == ["create", "update"]


def test_foreground_through_deferred_barrier(session, readiness, tmp_path, monkeypatch):  # noqa: F811
    """Real mailbox, store, review, owner and receipt paths. Only fake peers/Google."""
    c, f = session, readiness
    s = f.store
    proof = (c.staged / "provenance.json").read_bytes()
    for mod in (f.req, f.handoff, f.watcher.placement):
        monkeypatch.setattr(mod, "PROOF", partner.sha(proof))
    c.owner.elapsed = -1
    c.refresh()
    f.now = partner.NOW - 1
    f.raw = c.ask._request("a" * 32, f.now)
    c.ask.issue = lambda: f.raw
    monkeypatch.setattr(receiver, "time", c.ask.time)
    monkeypatch.setattr(f.req, "time", c.ask.time)
    service = FakeService(tmp_path / "test-account.db", f.raw)
    transfer, published, acknowledged = Event(), Event(), Event()
    insert(s, "original", "assigned")

    def receive(_seconds):
        assert receiver.receive(c.box, session=SESSION, service=service) == f.raw
        assert f.go() is None and not f.calls and not f.trail
        f.free()

    c.ask.time.sleep = receive
    plan, review = f.change.frozen_plan, f.change.review

    def frozen(*args):
        plan(*args)
        f.config["seed_generation"] = partner.CURRENT
        return f.kit.canonical(f.config).decode()

    def reviewed(*args):
        records, zones = review(*args)
        records["provenance.json"] = proof
        row = json.loads(records["review.json"])
        records["review.json"] = f.kit.canonical(dict(
            row, v7_generation="110", wrapped_generation="120"))
        return records, zones

    f.change.frozen_plan, f.change.review = frozen, reviewed

    def forward(r, folder, pulse, accept):
        # Simulated delivery between the two private directories. No keys,
        # remote storage, provider commands or alternate receipt generator.
        c.input.mkdir(mode=0o700)
        for name in entry.DATA:
            entry.save(c.input / name, (folder / name).read_bytes())
        entry.save(c.grant, pulse())
        entry.save(c.offer, entry.wire(
            schema="enable-foreground-window/v1", generation=r.ticket,
            session=SESSION, request_sha256=partner.sha(f.raw), review_sha256=r.review_sha256,
            nonce=f.req.parse(f.raw)["nonce"]))
        transfer.set()
        assert published.wait(10)
        target = c.outbox / r.ticket
        assert (target / "READY").samefile(target / ".pending")
        f.receipt = entry.read(target / entry.RECEIPT)
        assert (target / "READY").read_bytes() == partner.sha(f.receipt).encode()
        assert not f.calls and f.handoff.status(s, r) == "polling"
        entry.save(c.relay / "replies" / (r.ticket + ".json"), accept(f.receipt))
        assert f.path.read_bytes() == f.receipt
        acknowledged.set()
        return True

    f.forward = forward

    def created(phase):
        if phase == "create":
            stamp = datetime.fromtimestamp(entry.time.time(), timezone.utc)
            c.owner.cloud["versions"][0]["timeCreated"] = stamp.strftime("%Y-%m-%dT%H:%M:%SZ")

    c.owner.mutation = created

    def run_owner(work, current):
        assert work == c.home / ".bmb-enable-records" / f.r.ticket
        with chdir(work):
            monkeypatch.setattr(swap, "__file__", str(work / "swap.py"))
            c.owner.guard = current
            c.owner.go()

    monkeypatch.setattr(entry, "run_owner", run_owner)

    def wait(_seconds):
        assert not c.owner.updates and service.writes == 1
        assert service.readback(SESSION, "a" * 32) == f.raw
        s.q("UPDATE submissions SET status='done',result='{}' WHERE id='original'")
        c.owner.elapsed, f.now, f.tick = 0, partner.NOW, 1
        c.future = pool.submit(f.go)
        if not transfer.wait(10):
            c.future.result(timeout=1)
            pytest.fail("offer not delivered")
        monkeypatch.setattr(partner, "PLAN", f.config)
        monkeypatch.setattr(partner, "MANIFEST", f.packet[f.kit.FILE])
        c.owner.prompts[0] = f.r.review_sha256
        insert(s, "new", "uploading")
        s.q("UPDATE submissions SET status='queued' WHERE id='new'")

    def deliver(_seconds):
        assert c.owner.updates == ["create", "update"]
        f.now, f.tick = int(entry.time.time()), 1 + c.owner.elapsed
        published.set()
        if not acknowledged.wait(10):
            c.future.result(timeout=1)
            pytest.fail("delivery not acknowledged")

    monkeypatch.setattr(fg.time, "sleep", wait)
    monkeypatch.setattr(entry.time, "sleep", deliver)
    with ThreadPoolExecutor(max_workers=1) as pool:
        try:
            c.go()
            complete = c.future.result(timeout=10)
        finally:
            published.set()
    assert complete.receipt_sha256 == partner.sha(f.receipt)
    assert f.handoff.status(s, f.r) == "completed" and f.calls == list(range(5))
    assert s.q("SELECT id,status FROM submissions ORDER BY id") == [
        ("new", "queued"), ("original", "done"), ("parked", "registered"), ("prior", "done")]
    assert service.writes == 1 and not c.owner.prompts
