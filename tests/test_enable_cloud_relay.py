"""In-memory mail, synthetic authority, clocks, receipt and wave transport only."""
import json
import os
from pathlib import Path

import pytest

from bmb_eval import scorer_drain as cut, enable_shared as e
from test_enable_cutover import switch  # noqa: F401
from test_enable_deferred import event  # noqa: F401
from test_enable_place_once import NOW
from test_enable_release_mail import Memory

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from deploy.confidential.enable import once
    from deploy.confidential.enable.release_mail import ReleaseMail
    from tools import enable_cloud_relay as cloud, enable_cutover, enable_place_once

APPROVAL, REVOKED = "owner/approval.json", "reviewer/withdrawn.json"
REVIEW = "reviewer/lease.json"
LEASE, DONE, ACK = "bmb/lease.json", "owner/completion.json", "bmb/ack.json"


@pytest.fixture
def channel(switch, monkeypatch):  # noqa: F811
    f = switch
    monkeypatch.setattr(cloud, "time", f.watcher.time)
    # The cutover fixture uses arbitrary proof bytes. Mail only accepts JSON.
    proof = b'{"synthetic":true}'
    for mod in (f.handoff, f.req, enable_place_once):
        monkeypatch.setattr(mod, "PROOF", f.kit.sha(proof))
    review = f.change.review

    def reviewed(*args):
        packet, zones = review(*args)
        packet["provenance.json"] = proof
        return packet, zones

    f.change.review = reviewed
    f.raw = once.encode("a" * 64, NOW - 3600)
    f.memory, f.beats = Memory(), []
    f.memory.put(APPROVAL, f.raw)
    f.mail = ReleaseMail(f.memory, "bmb")
    f.bridge = cloud.Relay(f.mail, f.raw, f)
    f.ticket = f.start()
    f.folder = f.outbox / f.ticket
    f.publish = lambda: enable_cutover.complete(
        f.store, f.raw, f.ticket, change=f.change, authority=f, transport=f.bridge,
        inbox=f.inbox, outbox=f.outbox)
    f.names = lambda: [name for name, _ in f.memory.writes]

    def witness(**changes):
        fields = dict(schema="enable-independent-window/v1", generation=f.ticket,
                      approval_sha256=f.kit.sha(f.raw), review_sha256=f.r.review_sha256,
                      seed_sha256=f.config["seed_sha256"], checked_at=f.now, expires_at=f.r.expires_at)
        f.memory.put(REVIEW, f.kit.canonical(fields | changes))

    bind = f.change.bind

    def authorized(*args):
        assert bind(*args) is True
        f.witness()
        return True

    f.witness, f.change.bind = witness, authorized
    f.on_wait = lambda: f.witness() if f.tick % 4 == 0 else None

    def arrive():
        f.arrive()
        f.memory.put(DONE, f.receipt)

    def uploaded(blob):
        if f.names()[-1] == LEASE:
            f.beats.append(json.loads(f.memory.items[LEASE].data)["checked_at"])
            if len(f.beats) == 3:
                arrive()

    f.reply, f.memory.after_upload = arrive, uploaded
    return f


def refused(f):
    with pytest.raises(ValueError, match="unconfirmed"):
        f.publish()
    assert not f.calls and cut.is_held(f.store, e.NODE)
    before = list(f.memory.writes)
    with pytest.raises(ValueError):
        f.bridge.forward(f.r, f.folder, lambda: pytest.fail(), lambda _: pytest.fail())
    assert f.memory.writes == before


def test_exact_cutover_and_ack_then_only_wave_placement(channel):
    f = channel
    completion = f.publish()
    assert f.names() == ["bmb/" + k for k in cloud.relay._LIMITS] + [LEASE] * 3 + [ACK]
    assert f.beats == [NOW, NOW + 4, NOW + 8]
    assert {name for name in f.memory.reads if name.startswith("reviewer/")} == {REVIEW, REVOKED}
    for name, data in f.packet.items():
        assert f.memory.items["bmb/" + name].data == data
    assert f.path.read_bytes() == f.receipt
    assert f.memory.items[ACK].data == f.kit.canonical(dict(
        schema="enable-owner-delivered/v1", generation=f.ticket,
        review_sha256=f.r.review_sha256, receipt_sha256=completion.receipt_sha256))
    assert f.calls == f.observations == list(range(5))
    assert not cut.is_held(f.store, e.NODE)
    with pytest.raises(ValueError):
        f.bridge.forward(f.r, f.folder, None, None)


@pytest.mark.parametrize("case", ["owner", "reviewer", "duck", "invalid"])
def test_requires_bmb_mail_and_canonical_decision(channel, case):
    f = channel
    mail = {"duck": f.memory, "invalid": f.mail}.get(case)
    if mail is None:
        mail = ReleaseMail(f.memory, case)
    with pytest.raises(ValueError):
        cloud.Relay(mail, f.raw + (b" " if case == "invalid" else b""), f)
    assert not f.memory.writes


@pytest.mark.parametrize("key", [APPROVAL, DONE, ACK, LEASE, REVOKED, "bmb/readiness.json"])
def test_unrelated_or_consumed_slot(channel, key):
    f = channel
    f.memory.put(key, once.encode("b" * 64, NOW - 3600))
    refused(f)
    assert not f.memory.writes


@pytest.mark.parametrize("change", [
    None, {"checked_at": True}, {"checked_at": NOW + 1}, {"checked_at": NOW - 1},
    {"schema": "enable-owner-window/v1"}, {"generation": "e" * 32}, {"expires_at": NOW + 3401},
    {"review_sha256": "f" * 64}, {"seed_sha256": "a" * 64}, {"approval_sha256": "b" * 64},
    {"extra": True},
])
def test_no_bmb_writes_without_exact_independent_review(channel, change):
    f = channel
    witness = f.witness
    f.witness = lambda: witness(**change) if change is not None else None
    refused(f)
    assert REVIEW in f.memory.reads and not f.names()


@pytest.mark.parametrize("count", range(1, 6))
def test_reviewer_loss_blocks_the_very_next_packet_or_lease(channel, count):
    f = channel

    def drop(_):
        if len(f.names()) == count:
            del f.memory.items[REVIEW]

    f.memory.after_upload = drop
    refused(f)
    assert f.names() == ["bmb/" + k for k in cloud.relay._LIMITS][:count]


@pytest.mark.parametrize("fault", ["missing", "different", "backdated", "stale", "late_refresh"])
def test_review_lease_remains_current_until_delivery(channel, fault):
    f = channel
    f.memory.after_upload = lambda _: None

    def rotate():
        if f.tick == 4 and fault in ("missing", "different", "backdated"):
            f.witness()
        if f.tick == 8:
            if fault == "missing":
                del f.memory.items[REVIEW]
            if fault == "different":
                f.witness(approval_sha256="b" * 64)
            if fault == "backdated":
                f.witness(checked_at=NOW + 3)
        if f.tick == 15 and fault == "late_refresh":
            f.witness()

    f.on_wait = rotate
    refused(f)
    assert f.tick == (15 if fault in ("stale", "late_refresh") else 8)
    assert f.names().count(LEASE) == (4 if f.tick == 15 else 2)
    assert ACK not in f.names()


@pytest.mark.parametrize("case", ["extra", "renamed", "link", "writable", "changed", "oversize"])
def test_exact_private_packet_before_first_export(channel, case, monkeypatch):
    f = channel
    stage = cloud.relay.stage

    def altered(*args, **kwargs):
        folder = stage(*args, **kwargs)
        file = folder / "review.json"
        if case == "extra":
            (folder / "extra").touch()
        if case == "renamed":
            return folder.rename(folder.parent / "other")
        if case == "link":
            os.link(file, folder.parent / "alias")
        if case == "writable":
            file.chmod(0o660)
        if case == "changed":
            file.write_bytes(b"{}")
        if case == "oversize":
            file.write_bytes(b" " * 16385)
        return folder

    monkeypatch.setattr(cloud.relay, "stage", altered)
    refused(f)
    assert not f.memory.writes


@pytest.mark.parametrize("position", range(1, 10))
@pytest.mark.parametrize("fault", ["withdrawal", "lost"])
def test_every_write_is_one_shot(channel, position, fault):
    f = channel
    uploaded = f.memory.after_upload

    def interrupt(blob):
        uploaded(blob)
        if len(f.memory.writes) == position:
            if fault == "lost":
                raise TimeoutError("untrusted diagnostic")
            f.memory.put(REVOKED, b"{}")

    f.memory.after_upload = interrupt
    refused(f)
    assert len(f.memory.writes) == position


def test_rotation_must_finish_before_the_previous_live_lease_expires(channel):
    f = channel

    def stalled(blob):
        if f.names().count(LEASE) == 2:
            # This replacement would still be fresh, but too late for continuity.
            f.now, f.tick = NOW + 15, 15

    f.memory.after_upload = stalled
    refused(f)
    assert f.names()[-2:] == [LEASE, LEASE] and not f.path.exists()


def test_timeout_without_an_owner_response_never_rearms(channel):
    f = channel
    f.memory.after_upload = lambda _: None
    refused(f)
    assert f.tick == 900 and f.names().count(LEASE) == 225
    assert not f.path.exists() and ACK not in f.names()


def test_no_export_after_the_owner_start_margin(channel, monkeypatch):
    f = channel
    stage = cloud.relay.stage

    def late(*args, **kwargs):
        folder = stage(*args, **kwargs)
        f.now, f.tick = NOW + 720, 720
        return folder

    monkeypatch.setattr(cloud.relay, "stage", late)
    refused(f)
    assert not f.memory.writes


def test_owner_ack_deadline_is_shorter_than_receipt_admission(channel):
    f = channel
    f.memory.after_upload = lambda _: None

    def delayed():
        if f.tick % 4 == 0:
            f.witness()
        if f.tick == 30:
            f.arrive()
            f.memory.put(DONE, f.kit.canonical(json.loads(f.receipt) | {"verified_at": NOW}))

    f.on_wait = delayed
    refused(f)
    assert f.tick == 30 and not f.path.exists() and ACK not in f.names()


@pytest.mark.parametrize("fault", [
    "rollback", "drift", "late", "blocked", "no_auth", "malformed", "wrong_ticket",
    "future", "decision", "folder", "disappeared", "earlier", "old_stamp",
])
def test_uncertainty_during_polling_never_acknowledged(channel, fault):
    f = channel

    def interrupt():
        if fault == "rollback":
            f.now -= 2
        if fault == "drift":
            f.tick += 3
        if fault == "late":
            f.now, f.tick = NOW + 15, 15
        if fault == "blocked":
            f.lease = False
        if fault == "decision":
            f.memory.put(APPROVAL, f.raw)
        if fault == "folder":
            f.folder.rename(f.outbox / "other")
        if fault == "disappeared":
            (f.folder / "review.json").unlink()
        if fault == "no_auth":
            f.authenticate = lambda *_: False
        f.reply()
        if fault in ("malformed", "wrong_ticket", "future", "earlier", "old_stamp"):
            if fault == "old_stamp":
                f.now, f.tick = NOW + 121, 121
            changes = {
                "malformed": {"extra": 1}, "wrong_ticket": {"generation": "9" * 32},
                "future": {"verified_at": NOW + 2}, "earlier": {"verified_at": NOW - 1},
                "old_stamp": {"verified_at": NOW},
            }
            f.memory.put(DONE, f.kit.canonical(json.loads(f.receipt) | changes[fault]))

    f.on_wait = interrupt
    refused(f)
    assert ACK not in f.names() and not f.path.exists()


@pytest.mark.parametrize("case", [
    "pulse", "ack", "withdraw_after_accept", "changed_receipt", "review_after_accept",
])
def test_only_exact_callback_bytes_can_be_forwarded(channel, monkeypatch, case):
    f = channel
    original = f.bridge.forward

    def forward(r, folder, pulse, accept):
        def accept_once(raw):
            ack = accept(raw)
            if case == "withdraw_after_accept":
                f.memory.put(REVOKED, b"{}")
            if case == "changed_receipt":
                f.memory.put(DONE, raw)
            if case == "review_after_accept":
                f.witness(seed_sha256="f" * 64)
            return ack if case != "ack" else ack + b" "

        return original(r, folder, (lambda: pulse() + b" ") if case == "pulse" else pulse,
                        accept_once)

    monkeypatch.setattr(f.bridge, "forward", forward)
    refused(f)
    assert ACK not in f.names()
    assert f.path.exists() == (case != "pulse")
