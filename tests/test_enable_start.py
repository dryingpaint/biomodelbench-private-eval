"""Offline owner launcher: no real applications, network, accounts or approvals."""
from contextlib import chdir
import importlib.util
import json
import os
from types import SimpleNamespace

import pytest

import test_enable_partner as partner
from test_enable_partner import evidence, observer, offline, record  # noqa: F401
from test_enable_swap import fixture_pins, owner, swap  # noqa: F401

HERE = partner.SCRIPT.parent
spec = importlib.util.spec_from_file_location("owner_start", HERE / "start.py")
entry = importlib.util.module_from_spec(spec)
spec.loader.exec_module(entry)


class Remote:
    def __init__(self, host, *, timeout):
        assert host == "raw.githubusercontent.com" and timeout == 15
        self.status, self.content, self.closed = 200, b"", False

    def request(self, method, path):
        assert method == "GET" and not self.closed
        prefix = f"/dryingpaint/biomodelbench-private-eval/{entry.COMMIT}/deploy/confidential/enable/"
        self.name = path.removeprefix(prefix)
        assert path == prefix + self.name and self.name in entry.CODE
        self.content = (HERE / self.name).read_bytes()

    def getresponse(self):
        return self

    def read(self, limit):
        assert limit == 65537
        return self.content[:limit]

    def close(self):
        self.closed = True


@pytest.mark.parametrize("name", entry.CODE)
@pytest.mark.parametrize("case", ["ok", "altered", "redirect", "oversize", "truncated"])
def test_exact_anonymous_code_only(name, case, monkeypatch):
    fetch = Remote("raw.githubusercontent.com", timeout=15)
    request = fetch.request

    def change(*args):
        request(*args)
        if case == "redirect":
            fetch.status = 302
        if case == "altered":
            fetch.content = fetch.content + b"\n"
        if case == "truncated":
            fetch.content = fetch.content[:16]
        if case == "oversize":
            fetch.content = b"x" * 65537

    monkeypatch.setattr(fetch, "request", change)
    monkeypatch.setattr(entry.http.client, "HTTPSConnection", lambda *a, **kw: fetch)
    if case == "ok":
        assert entry.download(name) == (HERE / name).read_bytes()
    else:
        with pytest.raises(ValueError):
            entry.download(name)
    assert fetch.closed


@pytest.fixture
def channel(owner, tmp_path, monkeypatch):  # noqa: F811
    home = tmp_path / "admin"
    relay = home / ".bmb-enable-handoff"
    incoming, outbox, replies = [relay / n for n in ("incoming", "outgoing", "replies")]
    for path in (home, relay, incoming, outbox, replies):
        path.mkdir(mode=0o700)
    records = {n: (tmp_path / n).read_bytes() for n in entry.DATA}
    for name, value in records.items():
        entry.save(incoming / name, value)
    review = json.loads(records["review.json"])
    ticket = review["generation"]
    scope = dict(generation=ticket, review_sha256=partner.sha(records["review.json"]))
    health = dict(scope, schema="enable-owner-window/v1", checked_at=partner.NOW,
                  expires_at=review["expires_at"])
    grant = relay / "authorized.json"
    entry.save(grant, entry.wire(**health))
    c = SimpleNamespace(owner=owner, home=home, relay=relay, input=incoming, health=health,
                        grant=grant, outbox=outbox, folder=outbox / ticket,
                        ack=replies / (ticket + ".json"), downloads=[], deliveries=[],
                        outcome="ok", before=lambda: None, after=lambda: None)

    def code(host, *, timeout):
        fetch = Remote(host, timeout=timeout)
        c.downloads.append(fetch)
        return fetch

    def exercise(work, current):
        assert work == home / ".bmb-enable-records" / ticket
        with chdir(work):
            monkeypatch.setattr(swap, "__file__", str(work / "swap.py"))
            owner.guard = current
            c.before()
            owner.go()
            c.after()

    def poll(seconds):
        owner.elapsed += seconds
        if c.outcome == "lost":
            return
        assert set(os.listdir(c.folder)) == {".pending", "READY", entry.RECEIPT}
        mark = c.folder / "READY"
        assert mark.lstat().st_nlink == 2 and mark.samefile(c.folder / ".pending")
        raw = entry.read(c.folder / entry.RECEIPT)
        assert mark.read_bytes() == partner.sha(raw).encode()
        c.deliveries.append(raw)
        ack = dict(scope, schema="enable-owner-delivered/v1", receipt_sha256=partner.sha(raw))
        if c.outcome == "substitute":
            ack["receipt_sha256"] = "1" * 64
        if c.outcome == "extra":
            ack["ready"] = True
        if c.outcome == "late":
            owner.elapsed += 30
        entry.save(c.ack, entry.wire(**ack))

    monkeypatch.setattr(entry, "PROOF", swap.PROOF)
    monkeypatch.setattr(entry, "time", SimpleNamespace(
        time=swap.time.time, monotonic=swap.time.monotonic, sleep=poll))
    monkeypatch.setattr(entry.http.client, "HTTPSConnection", code)
    monkeypatch.setattr(entry, "run_owner", exercise)
    monkeypatch.setattr(entry, "foreground", lambda: None)
    c.go = lambda: entry.handoff(home)
    return c


def test_one_command_only_returns_verified_receipt(channel, capsys):
    c = channel
    c.go()
    assert [f.name for f in c.downloads] == list(entry.CODE)
    assert c.owner.updates == ["create", "update"]
    assert len(c.deliveries) == 1 and "acknowledged" in capsys.readouterr().out
    with pytest.raises((ValueError, FileExistsError)):
        c.go()
    assert len(c.deliveries) == 1 and c.owner.updates == ["create", "update"]


@pytest.mark.parametrize("fault", [
    "not_armed", "wrong_hash", "changed_scope", "stale", "future", "different_expiry",
    "unsafe", "link", "changed_file", "unexpected", "prior_attempt", "old_ack",
])
def test_bad_start_never_requests_code_or_provider(channel, fault):
    c = channel
    ticket = c.health["generation"]
    if fault == "not_armed":
        c.grant.rename(c.relay / "disabled")
    elif fault == "unsafe":
        c.input.chmod(0o755)
    elif fault == "link":
        (c.relay / "second").hardlink_to(c.grant)
    elif fault == "changed_file":
        (c.input / "retirement.json").write_bytes(b"{}")
    elif fault == "unexpected":
        entry.save(c.input / "unreviewed.py", b"BAD")
    elif fault == "prior_attempt":
        (c.home / ".bmb-enable-records" / ticket).mkdir(mode=0o700, parents=True)
    elif fault == "old_ack":
        entry.save(c.ack, b"old")
    else:
        c.health.update(dict(wrong_hash={"review_sha256": "f" * 64},
                             changed_scope={"generation": "b" * 32},
                             stale={"checked_at": partner.NOW - 15},
                             future={"checked_at": partner.NOW + 1},
                             different_expiry={"expires_at": partner.NOW + 200})[fault])
        c.grant.write_bytes(entry.wire(**c.health))
    with pytest.raises((ValueError, OSError)):
        c.go()
    assert not c.downloads and not c.owner.calls and not c.owner.updates


@pytest.mark.parametrize("fault", ["revoke", "delay", "ack", "record"])
@pytest.mark.parametrize("when,writes", [
    ("before", []), ("metadata", []), ("create", ["create"]),
    ("update", ["create", "update"]), ("after", ["create", "update"]),
])
def test_withdrawal_stops_at_next_boundary(channel, fault, when, writes):
    c = channel

    def withdraw():
        if fault == "revoke":
            c.grant.rename(c.relay / "disabled")
        if fault == "delay":
            c.owner.elapsed += 16
        if fault == "ack":
            entry.save(c.ack, b"old")
        if fault == "record":
            (c.input / "readiness.json").write_bytes(b"{}")

    if when in ("before", "after"):
        setattr(c, when, withdraw)
    else:
        done = False

        def mutate(phase):
            nonlocal done
            if phase == when and not done:
                done = True
                withdraw()
        c.owner.mutation = mutate
    with pytest.raises((ValueError, OSError)):
        c.go()
    assert not c.deliveries and not (c.folder / "READY").exists()
    assert c.owner.updates == writes


@pytest.mark.parametrize("outcome", ["lost", "substitute", "extra", "late"])
def test_ack_does_not_certify_boot_or_retry(channel, outcome, capsys):
    c = channel
    c.outcome = outcome
    with pytest.raises(ValueError):
        c.go()
    assert "acknowledged" not in capsys.readouterr().out
    assert c.owner.updates == ["create", "update"] and len(c.deliveries) <= 1
    with pytest.raises((ValueError, FileExistsError)):
        c.go()
    assert c.owner.updates == ["create", "update"] and len(c.deliveries) <= 1


@pytest.mark.parametrize("reply,accepted", [
    ("SWAP", False), ("SWAP 111111", False), ("SWAP 000123", True)])
def test_review_is_not_a_prepasted_constant(monkeypatch, reply, accepted):
    prompts = []
    monkeypatch.setattr(entry, "foreground", lambda: None)
    monkeypatch.setattr(entry.secrets, "randbelow", lambda n: 123)
    monkeypatch.setattr("builtins.input", lambda p: prompts.append(p) or reply)
    assert entry.confirm() is accepted and prompts == ["Type SWAP 000123 to continue: "]


@pytest.mark.parametrize("replace", ["atomic", "removed", "same", "twice"])
def test_only_one_read_race_may_resample_a_rotating_lease(channel, monkeypatch, replace):
    c = channel
    original = entry.read
    calls = 0
    new = c.relay / ".next"
    entry.save(new, b"fresh")

    def race(path):
        nonlocal calls
        calls += 1
        if calls == 1:
            if replace in ("atomic", "twice"):
                new.replace(path)
            elif replace == "removed":
                path.rename(c.relay / "disabled")
            raise ValueError
        if replace == "twice":
            raise ValueError
        return original(path)

    monkeypatch.setattr(entry, "read", race)
    if replace == "atomic":
        assert entry.pulse(c.grant) == b"fresh"
    else:
        with pytest.raises((ValueError, FileNotFoundError)):
            entry.pulse(c.grant)
    assert calls == (2 if replace in ("atomic", "twice") else 1)
