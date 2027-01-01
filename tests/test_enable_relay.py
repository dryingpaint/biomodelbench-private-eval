"""Only fictional records, simulated transport and clocks; no live approvals."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import stat
import threading
from types import SimpleNamespace

import pytest

import test_enable_partner as partner
from test_enable_exchange import exchange  # noqa: F401
from test_enable_partner import evidence, observer, offline, record  # noqa: F401
from test_enable_pool_release import insert
from test_enable_swap import fixture_pins, owner, swap  # noqa: F401


@pytest.fixture
def relay(exchange, owner, tmp_path, monkeypatch):  # noqa: F811
    from tools import enable_place_once, enable_relay as adapter

    f = exchange
    f.adapter, f.owner = adapter, owner
    f.outbox = tmp_path / "outbox"
    f.outbox.mkdir(mode=0o700)
    f.records = {name: Path(name).read_bytes() for name in (
        "enable-pool-v1.json", "review.json", "retirement.json", "readiness.json", "provenance.json"
    )}
    # Explicit test-only proof pin and fake verifier; never sign anything.
    monkeypatch.setattr(f.handoff, "PROOF", swap.PROOF)
    monkeypatch.setattr(enable_place_once, "PROOF", swap.PROOF)
    monkeypatch.setattr(adapter.kit, "build_verifier", lambda: partner.fake_verify)
    f.approve_export = lambda r, packet: r == f.request and packet == f.records and not f.revoked
    f.stage = lambda: adapter.stage(f.store, f.request, records=f.records,
                                    outbox=f.outbox, authority=f)
    f.lease = lambda: adapter.lease(f.store, f.request, records=f.records, authority=f)
    f.deliver = lambda raw: adapter.deliver(f.store, f.request, raw, inbox=f.directory.parent,
                                            authority=f)
    f.output = f.outbox / f.request.ticket
    return f


def polling(f):
    with f.store.tx() as db:
        f.handoff._advance(db, f.request, "armed", "polling")


def receipt(f):
    f.owner.go()
    return Path(swap.DONE).read_bytes()


def check_file(path, raw):
    info = path.lstat()
    assert stat.S_ISREG(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o600
    assert info.st_uid == os.geteuid() and info.st_nlink == 1 and path.read_bytes() == raw


def test_private_roundtrip_real_watcher_and_simulated_owner(relay, monkeypatch):
    from deploy.confidential.enable import start

    f = relay
    monkeypatch.setattr(start, "PROOF", swap.PROOF)
    monkeypatch.setattr(start, "time", SimpleNamespace(time=swap.time.time))
    monkeypatch.setattr(start, "download", lambda *a: pytest.fail("no code downloads"))

    def channel(delay):
        assert f.handoff.status(f.store, f.request) == "polling" and not f.calls
        f.owner.elapsed += delay
        folder = f.stage()
        assert folder == f.output and stat.S_IMODE(folder.stat().st_mode) == 0o700
        assert {p.name for p in folder.iterdir()} == f.records.keys()
        assert start.DATA == f.adapter._LIMITS
        assert start.packet(folder) == f.records
        for name, data in f.records.items():
            check_file(folder / name, data)
            # Deliver only the five files, in a different private directory.
            Path(name).write_bytes((folder / name).read_bytes())
        raw = receipt(f)
        assert start.receipt(Path.cwd(), f.records, f.request.ticket) == raw
        ack = f.deliver(raw)
        assert ack == partner.kit.canonical(dict(
            schema="enable-owner-delivered/v1", generation=f.request.ticket,
            review_sha256=f.request.review_sha256, receipt_sha256=partner.sha(raw)))
        assert list(f.directory.iterdir()) == [f.path]
        check_file(f.path, raw)
        assert f.handoff.status(f.store, f.request) == "polling" and not f.calls

    f.handoff.time.sleep = channel
    result = f.go()
    assert result.receipt_sha256 == partner.sha(f.path.read_bytes())
    assert f.calls == list(range(5)) and f.handoff.status(f.store, f.request) == "completed"
    assert f.phases == ["completion", "release", "placement", "ready"]


@pytest.mark.parametrize("renew", [True, False])
def test_owner_entrypoint_to_operator_with_lease_and_durable_ack(
        relay, tmp_path, monkeypatch, renew):
    """The separate application transports just the five files and one reply.

    Two fake clocks, fake helper download, foreground and CLI; both ends use
    the actual packet, clock, receipt and ACK validators. No outside access.
    """
    from deploy.confidential.enable import start

    f = relay
    home = tmp_path / "synthetic-owner"
    root = home / ".bmb-enable-handoff"
    incoming, outgoing, replies = (root / d for d in ("incoming", "outgoing", "replies"))
    for folder in (home, root, incoming, outgoing, replies):
        folder.mkdir(mode=0o700)
    ticket = f.request.ticket
    deliveries = []
    f.authenticate = lambda r, raw: r == f.request and deliveries == [raw]

    def heartbeat():
        tmp = root / "next"
        start.save(tmp, f.lease())
        os.replace(tmp, root / "authorized.json")

    def slow_call(tag):
        if tag == "create":
            # The create succeeded; the old heartbeat must NOT suffice for
            # the next irreversible action. Re-check on a five-second cadence.
            insert(f.store, "during-owner")
            for _ in range(4):
                f.owner.elapsed += 5
                if renew:
                    heartbeat()

    def operator_ack(delay):
        f.owner.elapsed += delay
        target = outgoing / ticket
        ready = target / "READY"
        info = ready.lstat()
        assert stat.S_ISREG(info.st_mode) and info.st_nlink == 2
        assert os.path.samestat(info, (target / ".pending").lstat())
        raw = start.read(target / swap.DONE)
        assert ready.read_bytes() == partner.sha(raw).encode("ascii")
        deliveries.append(raw)
        ack = f.deliver(raw)
        assert not f.calls
        start.save(replies / (ticket + ".json"), ack)

    def owner_flow(work, current):
        with monkeypatch.context() as local:
            local.chdir(work)
            local.setattr(swap, "__file__", str(work / "swap.py"))
            f.owner.guard = current
            f.owner.mutation = slow_call
            f.owner.go()

    def arm_channel(delay):
        f.owner.elapsed += delay
        folder = f.stage()
        for name, data in start.packet(folder).items():
            start.save(incoming / name, data)
        heartbeat()
        start.handoff(home)

    monkeypatch.setattr(start, "PROOF", swap.PROOF)
    monkeypatch.setattr(start, "foreground", lambda: None)
    # No script from the delivery channel is loaded or executed.
    monkeypatch.setattr(start, "CODE", {key: partner.sha(b"# offline") for key in start.CODE})
    monkeypatch.setattr(start, "download", lambda key: b"# offline")
    monkeypatch.setattr(start, "run_owner", owner_flow)
    monkeypatch.setattr(start, "time", SimpleNamespace(
        time=swap.time.time, monotonic=swap.time.monotonic, sleep=operator_ack))
    f.handoff.time.sleep = arm_channel
    if renew:
        f.go()
        assert f.calls == list(range(5)) and f.owner.updates == ["create", "update"]
        assert deliveries == [f.path.read_bytes()]
        assert f.handoff.status(f.store, f.request) == "completed"
    else:
        with pytest.raises(ValueError):
            f.go()
        assert f.owner.updates == ["create"] and not deliveries and not f.calls
        assert not f.path.exists() and not list(outgoing.iterdir())
        assert f.handoff.status(f.store, f.request) == "polling"
    assert f.store.q("SELECT status FROM submissions WHERE id='during-owner'") == [("queued",)]


def test_lease_is_authenticated_fresh_bytes_not_an_activation(relay):
    f = relay
    polling(f)
    checks = []

    def approved(r, packet):
        assert r == f.request and packet == f.records
        checks.append(f.owner.elapsed)
        return True

    f.approve_export = approved
    # A fresh heartbeat is still needed after the owner start margin.
    for tick in (0, 5, 10, 140, 290):
        f.owner.elapsed = tick
        expected = dict(schema="enable-owner-window/v1", generation=f.request.ticket,
                        checked_at=f.request.armed_at + tick, expires_at=f.request.expires_at,
                        review_sha256=f.request.review_sha256)
        assert f.lease() == partner.kit.canonical(expected)
        assert checks[-2:] == [tick, tick]
    f.owner.elapsed = 300
    with pytest.raises(ValueError):
        f.lease()
    assert f.handoff.status(f.store, f.request) == "polling"
    assert not list(f.directory.iterdir()) and not list(f.outbox.iterdir()) and not f.calls


@pytest.mark.parametrize("fault", ["armed", "other-packet", "no-current-decision", "revoked",
                                   "changed-clock", "superseded", "stale", "stand-in", "slow-start",
                                   "late-worker"])
def test_no_heartbeat_after_failed_current_authority(relay, fault):
    f = relay
    if fault != "armed":
        polling(f)
    if fault == "other-packet":
        f.records["retirement.json"] += b" "
    decisions = iter((True, False))

    def approve(r, records):
        if next(decisions):
            if fault == "slow-start":
                f.owner.elapsed += 5
            return True
        if fault == "revoked":
            f.revoked = True
        elif fault == "no-current-decision":
            return False
        elif fault == "stand-in":
            return 1
        elif fault == "changed-clock":
            f.handoff.time.monotonic = lambda: f.owner.elapsed + 5
        elif fault == "stale":
            f.owner.elapsed += 5
        elif fault == "superseded":
            f.store.set_setting(f.handoff._key(r), json.loads(f.handoff._record(r, "armed")))
        elif fault == "late-worker":
            f.store.q("UPDATE nodes SET last_seen=?", (f.request.armed_at + 1,))
        elif fault == "slow-start":
            return True
        else:
            pytest.fail("unbound packet or no polling")
        return True

    f.approve_export = approve
    with pytest.raises(ValueError, match="preserve holds"):
        f.lease()
    assert not f.owner.updates and not f.calls


@pytest.mark.parametrize("bad", ["armed", "revoked", "no-channel", "wrong-proof", "wrong-plan",
                                 "unsigned", "wrong-review", "wrong-retirement", "wrong-readiness",
                                 "extra", "missing", "empty", "expired", "too-late", "wide",
                                 "aliased", "existing", "no-attestation", "int-not-true"])
def test_no_unapproved_export(relay, bad, monkeypatch):
    f = relay
    if bad != "armed":
        polling(f)
    if bad == "revoked":
        f.revoked = True
    elif bad == "no-channel":
        f.monitoring = lambda r: 1
    elif bad == "wrong-proof":
        f.records["provenance.json"] += b" "
    elif bad == "wrong-plan":
        f.records[partner.kit.FILE] += b" "
    elif bad == "unsigned":
        monkeypatch.setattr(f.adapter.kit, "build_verifier", lambda: lambda *a, **k: "f" * 64)
    elif bad.startswith("wrong-"):
        f.records[bad[6:] + ".json"] += b" "
    elif bad == "extra":
        f.records["observed.json"] = b"NEVER-ECHO"
    elif bad == "missing":
        del f.records["review.json"]
    elif bad == "empty":
        f.records["readiness.json"] = b""
    elif bad in ("expired", "too-late"):
        f.owner.elapsed = 301 if bad == "expired" else 121
    elif bad == "wide":
        f.outbox.chmod(0o750)
    elif bad == "aliased":
        link = f.outbox.with_name("link")
        link.symlink_to(f.outbox)
        f.outbox = link
    elif bad == "existing":
        f.output.mkdir(mode=0o700)
    elif bad == "no-attestation":
        del f.approve_export
    elif bad == "int-not-true":
        f.approve_export = lambda r, packet: 1
    with pytest.raises(ValueError, match="preserve holds"):
        f.stage()
    assert not f.calls and not f.owner.updates
    assert not f.output.exists() or not list(f.output.iterdir())


@pytest.mark.parametrize("change", ["extra-review", "extra-proof", "same-decisions", "fingerprint",
                                    "expiry", "longer-expiry", "version", "image",
                                    "other-generation",
                                    "duplicate", "whitespace", "padded-review"])
def test_even_an_armed_hash_is_not_enough(relay, change):
    f = relay
    review = json.loads(f.records["review.json"])
    readiness = json.loads(f.records["readiness.json"])
    if change == "extra-review":
        review["attachment"] = "NEVER-ECHO"
    elif change == "extra-proof":
        readiness["proof"] = "NEVER-ECHO"
    elif change == "same-decisions":
        readiness["record_sha256"] = json.loads(f.records["retirement.json"])["record_sha256"]
    elif change == "fingerprint":
        readiness["hub_fingerprint"] = review["hub_fingerprint"] = "8" * 64
    elif change == "expiry":
        review["expires_at"] -= 1
    elif change == "longer-expiry":
        review["expires_at"] += 1
    elif change == "version":
        review["v7_generation"] = True
    elif change == "image":
        review["image"] += "-other"
    elif change == "other-generation":
        readiness["generation"] = "c" * 32
    data = partner.kit.canonical(readiness)
    if change == "duplicate":
        data = b'{"kind":"readiness",' + data[1:]
    if change == "whitespace":
        data += b"\t"
    f.records["readiness.json"] = data
    review["readiness_sha256"] = partner.sha(data)
    f.records["review.json"] = partner.kit.canonical(review)
    if change == "padded-review":
        f.records["review.json"] += b"\n"
    f.request = f.request._replace(review_sha256=partner.sha(f.records["review.json"]))
    f.store.set_setting(f.handoff._key(f.request),
                        json.loads(f.handoff._record(f.request, "polling")))
    # A matching progress row alone no longer identifies an armed request.
    with pytest.raises(ValueError):
        f.handoff.status(f.store, f.request)
    # Model an originally armed request for the altered packet. The packet
    # checks below must still reject it even if both local records agree.
    f.store.set_setting(f.handoff.cut.HANDOFF_PIN + f.request.ticket, f.handoff._pin(f.request))
    assert f.handoff.status(f.store, f.request) == "polling"
    with pytest.raises(ValueError) as failure:
        f.stage()
    assert "NEVER-ECHO" not in str(failure.value)
    assert not list(f.outbox.iterdir())


@pytest.mark.parametrize("fault", ["extra-file", "new-bytes", "chmod", "link", "folder",
                                   "revoked", "expired", "withdrawn", "clock", "replaced",
                                   "monotonic", "fingerprint", "lost-poll"])
def test_changes_while_staging_never_publish(relay, fault):
    f = relay
    polling(f)
    checks = []

    def approve(r, records):
        assert r == f.request and records == f.records
        with pytest.raises(TypeError):
            records["extra"] = b"extra"
        checks.append(1)
        if len(checks) == 2:
            folder, = f.outbox.iterdir()
            review = folder / "review.json"
            if fault == "extra-file":
                (folder / "extra").write_bytes(b"NEVER-ECHO")
            elif fault == "new-bytes":
                review.write_bytes(b"changed")
            elif fault == "chmod":
                review.chmod(0o640)
            elif fault == "link":
                os.link(review, f.outbox / "extra-link")
            elif fault == "folder":
                folder.chmod(0o750)
            elif fault == "revoked":
                f.revoked = True
            elif fault == "expired":
                f.owner.elapsed += 301
            elif fault == "withdrawn":
                return False
            elif fault == "clock":
                f.owner.elapsed -= 1
            elif fault == "monotonic":
                f.handoff.time.monotonic = lambda: f.owner.elapsed + 5
            elif fault == "fingerprint":
                f.store.q("DELETE FROM settings WHERE key=?", (f.adapter.cut.CUT + r.ticket,))
            elif fault == "lost-poll":
                f.store.set_setting(f.handoff._key(r), json.loads(f.handoff._record(r, "armed")))
            else:
                folder.rename(f.outbox / "old")
                folder.mkdir(mode=0o700)
        return True

    f.approve_export = approve
    with pytest.raises(ValueError):
        f.stage()
    assert len(checks) == 2 and not f.output.exists()


@pytest.mark.parametrize("bad", ["armed", "revoked", "unauthenticated", "int-not-true", "nonbytes",
                                 "not-canonical", "oversize", "forged", "too-old", "wide",
                                 "symlink", "prior", "auth-lapse", "timeout", "exception",
                                 "clock-step", "lost-poll"])
def test_no_unsafe_incoming_or_ack(relay, bad):
    f = relay
    if bad != "armed":
        polling(f)
    raw = receipt(f)
    if bad == "revoked":
        f.revoked = True
    elif bad == "unauthenticated":
        f.authorize = False
    elif bad == "int-not-true":
        f.authenticate = lambda r, raw: 1
    elif bad == "nonbytes":
        raw = bytearray(raw)
    elif bad == "not-canonical":
        raw += b"\n"
    elif bad == "oversize":
        raw = b"a" * 1025
    elif bad == "forged":
        raw = partner.kit.canonical(dict(json.loads(raw), review_sha256="e" * 64))
    elif bad == "too-old":
        f.owner.elapsed += 121
    elif bad == "wide":
        f.directory.chmod(0o755)
    elif bad == "symlink":
        f.path.symlink_to(f.directory / "missing")
    elif bad == "prior":
        f.path.write_bytes(b"original")
    elif bad == "auth-lapse":
        responses = iter((True, False))
        f.authenticate = lambda r, raw: next(responses)
    elif bad == "timeout":
        def expire(*args):
            f.owner.elapsed += 121
            return True
        f.authenticate = expire
    elif bad == "clock-step":
        def step(*args):
            f.handoff.time.monotonic = lambda: f.owner.elapsed + 121
            return True
        f.authenticate = step
    elif bad == "lost-poll":
        def advance(r, body):
            f.store.set_setting(f.handoff._key(r), json.loads(f.handoff._record(r, "armed")))
            return True
        f.authenticate = advance
    elif bad == "exception":
        def broken(*args):
            raise RuntimeError("NEVER-ECHO")
        f.authenticate = broken
    with pytest.raises(ValueError) as exc:
        f.deliver(raw)
    assert "NEVER-ECHO" not in str(exc.value) and not f.calls
    if bad == "prior":
        assert f.path.read_bytes() == b"original"
    elif bad == "symlink":
        assert f.path.is_symlink() and not (f.directory / "missing").exists()
    else:
        assert not os.path.lexists(f.path)


@pytest.mark.parametrize("direction", ["packet", "receipt"])
def test_two_concurrent_writers_one_publication(relay, direction, monkeypatch):
    f = relay
    polling(f)
    raw = receipt(f)
    gate = threading.Barrier(2)
    publish = f.adapter._publish

    def simultaneously(*args):
        gate.wait(timeout=5)
        publish(*args)

    def send(_):
        try:
            return f.stage() if direction == "packet" else f.deliver(raw)
        except ValueError:
            return None

    monkeypatch.setattr(f.adapter, "_publish", simultaneously)
    with ThreadPoolExecutor(2) as peers:
        results = list(peers.map(send, range(2)))
    assert sum(result is not None for result in results) == 1 and not f.calls
    if direction == "packet":
        for name, data in f.records.items():
            check_file(f.output / name, data)
    else:
        check_file(f.path, raw)


@pytest.mark.parametrize("fault", ["directory-sync", "readback"])
def test_published_does_not_imply_ack(relay, monkeypatch, fault):
    f = relay
    polling(f)
    raw = receipt(f)
    sync = os.fsync

    def uncertain(fd):
        if stat.S_ISDIR(os.fstat(fd).st_mode):
            if fault == "directory-sync":
                raise OSError("lost")
            f.path.write_bytes(b"changed")
        sync(fd)

    monkeypatch.setattr(os, "fsync", uncertain)
    with pytest.raises(ValueError):
        f.deliver(raw)
    assert f.path.exists() and not f.calls
