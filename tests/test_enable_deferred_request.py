"""Offline only: synthetic requests, virtual clock and a fake Enable mailbox."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

from bmb_eval import enable_shared as e

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from deploy.confidential.enable import approve, request as r, swap


NOW = 1_800_000_000
SESSION = "d" * 32


def wire(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":")).encode("ascii")


def test_narrow_request(monkeypatch):
    monkeypatch.setattr(r, "time", SimpleNamespace(time=lambda: NOW))
    raw = r.issue()
    doc = r.parse(raw)
    assert len(doc["nonce"]) == 32 and int(doc["nonce"], 16) > 0 and r.issue() != raw
    assert raw == wire(dict(
        schema="enable-cutover-request/v1", action="request-only", nonce=doc["nonce"],
        issued_at=NOW, expires_at=NOW + 86400, project=approve.PROJECT,
        provider=approve.POOL + "/providers/attestation", task=e.TASK, node=e.NODE,
        v7_package_sha256=e.V7_PACKAGE_SHA256, slots=5, mode="initial-renewable-capable-validation",
        intake="preserve-client-uploads-v2",
        from_digest=e.DIGEST, source=swap.SOURCE, digest=swap.DIGEST, provenance_sha256=swap.PROOF,
    ))
    for key in doc:
        for invalid in ({other: value for other, value in doc.items() if other != key},
                        {**doc, key: None}):
            with pytest.raises(ValueError):
                r.parse(wire(invalid))
    for change in ({"intake": "observe-validation-and-registration-v1"},
                   {"action": "approve"}, {"slots": 5.0}, {"slots": 1}, {"renew": True},
                   {"nonce": "0"*32}, {"nonce": "A"*32}, {"nonce": "a"*31}, {"issued_at": True},
                   {"expires_at": NOW + 86401}, {"issued_at": 0, "expires_at": 86400},
                   {"digest": e.DIGEST}, {"mode": "renew"}, {"project": e.PROJECT}):
        with pytest.raises(ValueError):
            r.parse(wire({**doc, **change}))
    for bad in (raw.decode(), bytearray(raw), raw + b"\n", b"{", b"null", b"[]", b"\xff",
                b'{"slots":5,' + raw[1:], b"x"*1025):
        with pytest.raises(ValueError):
            r.parse(bad)


def put(path, obj):
    path.write_bytes(wire(obj))
    path.chmod(0o600)


@pytest.fixture
def channel(tmp_path, monkeypatch):
    home = tmp_path.resolve()
    home.chmod(0o700)
    monkeypatch.setattr(r, "Path", SimpleNamespace(home=lambda: home))
    box = home / ".bmb-enable-request"
    box.mkdir(mode=0o700)
    heartbeat = dict(schema="enable-request-channel/v1", session=SESSION, checked_at=NOW)
    put(box / "channel.json", heartbeat)
    c = SimpleNamespace(box=box, pulse=heartbeat, elapsed=0, delivered=[], confirms=0)

    def confirm():
        c.confirms += 1
        return True

    def receive():
        pending, ready = box / ".pending", box / "request.json"
        assert ready.samefile(pending) and ready.stat().st_nlink == 2
        assert ready.stat().st_mode & 0o777 == 0o600
        raw = ready.read_bytes()
        c.delivered.append(raw)
        return dict(schema="enable-request-received/v1", session=SESSION,
                    nonce=r.parse(raw)["nonce"], request_sha256=hashlib.sha256(raw).hexdigest())

    def tick(sec):
        c.elapsed += sec
        if c.serve:
            c.serve()

    def submit():
        folder = os.open(box, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            r._submit(box, folder)
        finally:
            os.close(folder)

    monkeypatch.setattr(r, "time", SimpleNamespace(
        time=lambda: NOW + c.elapsed, monotonic=lambda: c.elapsed, sleep=tick))
    monkeypatch.setattr(r, "_confirm", confirm)
    c.receive, c.submit = receive, submit
    c.serve = lambda: put(box / "received.json", receive())
    return c


def test_one_request_only(channel):
    c = channel
    c.submit()
    assert c.elapsed < 1 and len(c.delivered) == 1
    assert r.parse(c.delivered[0])["issued_at"] == NOW
    with pytest.raises(ValueError):
        c.submit()
    assert c.confirms == 1 and len(c.delivered) == 1
    assert set(os.listdir(c.box)) == {"channel.json", ".pending", "request.json", "received.json"}


@pytest.mark.parametrize("fault", ["absent", "mode", "future", "stale", "zero", "extra",
                                   "link", "insecure", "old_ack", "pending", "wrong_service"])
def test_no_service_or_bad_session(channel, fault):
    c = channel
    path = c.box / "channel.json"
    if fault == "absent":
        path.unlink()
    elif fault == "mode":
        c.box.chmod(0o755)
    elif fault == "link":
        target = c.box.parent / "fake"
        path.rename(target)
        path.symlink_to(target)
    elif fault == "insecure":
        path.chmod(0o644)
    elif fault in ("old_ack", "pending"):
        put(c.box / ("received.json" if fault == "old_ack" else ".pending"), {})
    else:
        change = dict(future={"checked_at": NOW+1}, stale={"checked_at": NOW-15},
                      zero={"session": "0"*32}, extra={"approve": True},
                      wrong_service={"schema": "enable-owner-window/v1"})[fault]
        put(path, {**c.pulse, **change})
    with pytest.raises((ValueError, OSError)):
        c.submit()
    assert not c.delivered and not c.confirms and not (c.box / "request.json").exists()


@pytest.mark.parametrize("fault", ["decline", "wrong_session", "expired", "rewind"])
def test_change_at_prompt(channel, monkeypatch, fault):
    def confirm():
        if fault == "wrong_session":
            put(channel.box / "channel.json", {**channel.pulse, "session": "e"*32})
        if fault == "expired":
            channel.elapsed += 15
        if fault == "rewind":
            put(channel.box / "channel.json", {**channel.pulse, "checked_at": NOW-1})
        return fault != "decline"
    monkeypatch.setattr(r, "_confirm", confirm)
    with pytest.raises(ValueError):
        channel.submit()
    assert set(os.listdir(channel.box)) == {"channel.json"}


@pytest.mark.parametrize("fault", ["nonce", "session", "request_sha256", "schema", "extra",
                                   "missing", "late", "changed", "expired", "link", "replaced"])
def test_unconfirmed_preserves_one_attempt(channel, fault):
    c = channel

    def bad_service():
        expected = c.receive()
        if fault == "changed":
            put(c.box / "request.json", {})
        if fault == "replaced":
            replacement = c.box.parent / "replacement"
            put(replacement, r.parse(c.delivered[0]))
            os.replace(replacement, c.box / "request.json")
            (c.box / ".pending").unlink()
            (c.box / ".pending").hardlink_to(c.box / "request.json")
        if fault == "late":
            c.elapsed += 5
        if fault == "expired":
            put(c.box / "channel.json", {**c.pulse, "checked_at": NOW-15})
        if fault == "link":
            target = c.box.parent / "acks"
            put(target, expected)
            (c.box / "received.json").symlink_to(target)
        else:
            if fault in expected or fault == "extra":
                expected[fault] = "substituted"
            put(c.box / "received.json", expected)
    c.serve = None if fault == "missing" else bad_service
    with pytest.raises((ValueError, OSError)):
        c.submit()
    if fault == "missing":
        assert 5 <= c.elapsed < 5.2
    assert (c.box / "request.json").samefile(c.box / ".pending")
    with pytest.raises(ValueError):
        c.submit()
    assert c.confirms == 1


def test_competing_terminals(channel):
    def contender(_):
        try:
            channel.submit()
            return True
        except (ValueError, OSError):
            return False
    with ThreadPoolExecutor(max_workers=4) as pool:
        assert sum(pool.map(contender, range(4))) == 1
    assert len(channel.delivered) == 1


@pytest.mark.parametrize("reply,accepted", [("REQUEST 000314", True), ("REQUEST", False),
                                             ("SWAP 000314", False), ("yes", False)])
def test_interactive_request_only(monkeypatch, capsys, reply, accepted):
    prompts, checks = [], []
    monkeypatch.setattr(r, "_foreground", lambda: checks.append(True))
    monkeypatch.setattr(r.secrets, "randbelow", lambda n: 314)
    monkeypatch.setattr("builtins.input", lambda p: prompts.append(p) or reply)
    assert r._confirm() is accepted
    assert prompts == ["Type REQUEST 000314 to request: "] and len(checks) == 2
    out = capsys.readouterr().out
    assert all(v in out for v in (r.OLD, r.DIGEST, r.PROJECT, "24 hours", "does not approve"))


@pytest.mark.parametrize("case", ["success", "absent", "indirect", "nonprivate", "extra_args",
                                  "not_isolated", "withdrawn", "root"])
def test_owner_cli(channel, monkeypatch, capsys, case):
    c = channel
    fake = SimpleNamespace(**vars(os))
    identity = 0 if case == "root" else 1234
    fake.getuid = fake.geteuid = lambda: identity
    # Keep every path in the synthetic home, including when running CI as root.
    def simulated(st):
        return SimpleNamespace(st_uid=identity, st_mode=st.st_mode, st_size=st.st_size,
                               st_nlink=st.st_nlink, st_dev=st.st_dev, st_ino=st.st_ino,
                               st_ctime_ns=st.st_ctime_ns)
    fake.stat = lambda *a, **kw: simulated(os.stat(*a, **kw))
    fake.fstat = lambda fd: simulated(os.fstat(fd))
    monkeypatch.setattr(r, "os", fake)
    home = c.box.parent
    monkeypatch.setattr(r, "Path", SimpleNamespace(home=lambda: Home()))

    class Home:
        def __truediv__(self, name):
            return home / name

        def stat(self):
            return simulated(home.stat())

    fake_sys = SimpleNamespace(
        flags=SimpleNamespace(isolated=case != "not_isolated", no_site=True),
        dont_write_bytecode=True, version_info=(3, 12), stderr=sys.stderr,
        argv=["request.py", "--yes"] if case == "extra_args" else ["request.py"])
    monkeypatch.setattr(r, "sys", fake_sys)
    if case in ("absent", "indirect"):
        aside = home / "aside"
        c.box.rename(aside)
        if case == "indirect":
            c.box.symlink_to(aside)
    if case == "nonprivate":
        home.chmod(0o722)
    if case == "withdrawn":
        c.serve = lambda: (c.box / "channel.json").unlink()
    assert r.main() == (0 if case == "success" else 2)
    out, err = capsys.readouterr()
    assert ("Request recorded" in out) == (case == "success")
    assert ("Do not retry" in err) == (case != "success")
    assert len(c.delivered) == (1 if case == "success" else 0)
    if case == "absent":
        assert not c.box.exists()
