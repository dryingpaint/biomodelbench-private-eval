"""Loopback only: an Enable worker must not consume its sole claim on cold links."""
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from test_enable_once_http import _hello, _poll, case, started
from test_hub_store import _drain, signing_hub as hub

from bmb_eval import enable_once as once


def _unclaimed(c):
    assert c.store.q("SELECT status, node_id, assigned FROM submissions WHERE id=?", (c.sid,)) == [
        ("once_ready", None, None)]
    assert c.store.budget(c.name) == (1, 1)


@pytest.mark.parametrize("state", ["once_starting", "once_ready"])
def test_sweep_warms_the_active_reservation_before_any_claim(started, hub, state):
    c, p = started, hub[3].presigner
    c.store.q("UPDATE submissions SET status=? WHERE id=?", (state, c.sid))
    p.sweep()
    _drain(p)
    assert sorted(c.blobs.signatures) == sorted(c.contents)
    p.sweep()
    _drain(p)
    assert len(c.blobs.signatures) == len(c.contents)
    c.store.q("UPDATE submissions SET status='once_ready' WHERE id=?", (c.sid,))
    _unclaimed(c)
    assert _hello(c)[0] == 200
    code, job = _poll(c)
    assert code == 200
    assert job["downloads"] == {sha: c.blobs.links[c.name, sha] for sha in c.contents}
    c.blobs.links.clear()
    p.sweep()
    _drain(p)
    assert _poll(c) == (204, None)
    assert len(c.blobs.signatures) == len(c.contents)


def test_cold_partial_cache_background_only_and_concurrent_claim(started, hub, monkeypatch):
    c, p = started, hub[3].presigner
    assert _hello(c)[0] == 200
    p.sweep()
    _drain(p)
    del c.blobs.links[c.name, next(iter(c.contents))]
    signing, release = threading.Event(), threading.Event()
    original = c.blobs.download

    def slow(*args, **kwargs):
        signing.set()
        assert release.wait(10)
        return original(*args, **kwargs)

    monkeypatch.setattr(c.blobs, "download", slow)
    try:
        assert _poll(c) == (204, None)
        assert signing.wait(5)
        assert _poll(c) == (204, None)
        _unclaimed(c)
        assert _hello(c)[0] == 200  # signing must not block the SQLite writer
    finally:
        release.set()
    _drain(p)
    assert len(c.blobs.signatures) == 2 * len(c.contents)
    with ThreadPoolExecutor(4) as pool:
        responses = list(pool.map(lambda _: _poll(c), range(4)))
    assert sorted(code for code, _ in responses) == [200, 204, 204, 204]
    job, = [job for code, job in responses if code == 200]
    assert job["downloads"] == {sha: c.blobs.links[c.name, sha] for sha in c.contents}
    assert len(c.blobs.signatures) == 2 * len(c.contents)


def test_signing_failure_is_retryable_without_spending_claim(started, hub, monkeypatch, capsys):
    c, p = started, hub[3].presigner
    assert _hello(c)[0] == 200

    def fail(*args, **kwargs):
        raise RuntimeError("private signing details")

    with monkeypatch.context() as patch:
        patch.setattr(c.blobs, "download", fail)
        assert _poll(c) == (204, None)
        _drain(p)
    _unclaimed(c)
    assert "private signing details" not in capsys.readouterr().out
    assert _poll(c) == (204, None)
    _drain(p)
    assert _poll(c)[0] == 200
    assert _poll(c) == (204, None)


def test_missing_url_is_not_a_ready_link(started, hub):
    c, p = started, hub[3].presigner
    p.sweep()
    _drain(p)
    sha = next(iter(c.contents))
    c.blobs.links[c.name, sha] = {"headers": {}, "auth": False}
    assert _hello(c)[0] == 200
    assert _poll(c) == (204, None)
    _drain(p)
    _unclaimed(c)
    code, job = _poll(c)
    assert code == 200 and job["downloads"][sha]["url"]


def test_expired_lease_never_signs_or_claims(started, hub):
    c, p = started, hub[3].presigner
    assert _hello(c)[0] == 200
    lease = c.store.setting(once.LEASE)
    c.store.set_setting(once.LEASE, {**lease, "expires": lease["started"]})
    p.sweep()
    assert _poll(c) == (204, None)
    _drain(p)
    assert not c.blobs.signatures
    _unclaimed(c)


def test_lease_change_during_lookup_cannot_consume_a_claim(started, hub, monkeypatch):
    c, p = started, hub[3].presigner
    assert _hello(c)[0] == 200
    p.sweep()
    _drain(p)
    signed = c.blobs.signed

    def changed(agent, sha):
        lease = c.store.setting(once.LEASE)
        c.store.set_setting(once.LEASE, {**lease, "changed": True})
        return signed(agent, sha)

    with monkeypatch.context() as patch:
        patch.setattr(c.blobs, "signed", changed)
        assert _poll(c) == (204, None)
    _unclaimed(c)
    assert _poll(c)[0] == 200
