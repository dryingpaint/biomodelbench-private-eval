"""BMB's single supervised Enable handoff. No client, credentials or authority.

Pass this as the wave transport to enable_cutover.complete with the SAME raw
decision. Its independent change, export and receipt checks remain mandatory.
An ACK confirms durable delivery only; it never authorizes placement or retry.
"""
import json
from pathlib import Path
import threading
import time

from deploy.confidential.enable import approve as kit, once, start
from deploy.confidential.enable.release_mail import ReleaseMail
from tools import enable_exchange as exchange, enable_handoff as handoff, enable_relay as relay

_STOP = "Enable delivery unconfirmed. Preserve the hold and reconcile; do not replay."
_LEASE, _ACK, _DONE = "bmb/lease.json", "bmb/ack.json", "owner/completion.json"
_REVIEW = "reviewer/lease.json"


def _require(ok):
    if not ok:
        raise ValueError(_STOP)


class Relay:
    def __init__(self, mail, decision, transport):
        _require(type(mail) is ReleaseMail and mail._role == "bmb")
        once.parse(decision)
        self._mail, self._decision, self._transport = mail, decision, transport
        self._attempt = threading.Lock()

    def __getattr__(self, name):
        if name in ("inventory", "observe", "wave_snapshot", "insert_wave"):
            return getattr(self._transport, name)
        raise AttributeError(name)

    def forward(self, r, folder, pulse, accept):
        """Consume even an uncertain attempt. Callbacks stay on the watcher thread."""
        _require(self._attempt.acquire(blocking=False))
        try:
            config = handoff._validate(r)
            folder = Path(folder)
            _require(folder.name == r.ticket and start.DATA == relay._LIMITS)
            _require(callable(pulse) and callable(accept))
            with relay._directory(folder) as fd:
                return self._send(r, folder, fd, pulse, accept, config["seed_sha256"])
        except Exception:
            raise ValueError(_STOP) from None

    def _send(self, r, folder, fd, pulse, accept, seed):
        mail, decision = self._mail, self._decision
        event = once.parse(decision)
        wall, tick = time.time(), time.monotonic()
        previous, elapsed, checked, published = wall, 0, None, None
        reviewed = None
        packet = {k: start.read(folder / k, limit) for k, limit in relay._LIMITS.items()}
        issued = relay._verify(r, packet)
        _require((event["source"], event["digest"], event["provenance_sha256"]) ==
                 (handoff.SOURCE, handoff.DIGEST, handoff.PROOF))
        _require(event["issued_at"] <= issued <= r.armed_at <= wall
                 and r.expires_at <= event["expires_at"])
        deadline = min(issued + 900, r.expires_at)

        def current():
            nonlocal previous, elapsed
            relay._same(folder, fd)
            relay._contents(fd, packet)
            now, age = time.time(), time.monotonic() - tick
            _require(previous <= now and elapsed <= age and abs(now - wall - age) < 3)
            latest = max(now, wall + age)
            _require(latest < deadline)
            if published is None:
                # Do not export into a window the owner can no longer enter.
                _require(latest < min(deadline - 180, event["expires_at"] - 3600))
            # A new local authorization must not bridge a gap on the wire.
            for stamp in (checked, published, reviewed):
                _require(stamp is None or stamp <= now and latest < stamp + 15)
            previous, elapsed = now, age
            return now

        def guard(*, begin=False):
            nonlocal reviewed
            current()
            _require(mail.read("owner/approval.json") == decision)
            if begin or reviewed is not None:
                # Only the independent lease is visible here, not the reviewer's
                # enrollment or identity. Check the prior window through readback.
                raw = mail.read(_REVIEW)
                at = json.loads(raw)["checked_at"]
                _require(type(at) is int and issued <= at <= current() < at + 15)
                _require(reviewed is None or reviewed <= at)
                _require(raw == kit.canonical(dict(
                    schema="enable-independent-window/v1", generation=r.ticket,
                    review_sha256=r.review_sha256, seed_sha256=seed,
                    approval_sha256=kit.sha(decision), checked_at=at, expires_at=r.expires_at,
                )))
                reviewed = at
            _require(mail.read("reviewer/withdrawn.json", optional=True) is None)
            return current()

        def authorized():
            nonlocal checked
            before = current()
            raw = pulse()  # Independent live veto, including the freeze and export scope.
            _require(type(raw) is bytes and 0 < len(raw) <= 1024)
            at = json.loads(raw)["checked_at"]
            _require(type(at) is int and int(before) <= at <= current() < at + 15)
            _require(raw == kit.canonical(dict(
                schema="enable-owner-window/v1", generation=r.ticket,
                review_sha256=r.review_sha256, checked_at=at, expires_at=r.expires_at,
            )))
            checked = at
            guard()
            return raw

        def renew():
            nonlocal published
            if published is None:
                guard(begin=True)
                _require(mail.read(_DONE, optional=True) is None)
            raw = authorized()
            _require(mail.pulse(_LEASE, raw) is True)
            current()  # The last lease must cover the replacement readback.
            published = checked

        # Never resume a partial packet, adopt a lease or accept an early reply.
        guard(begin=True)
        for name in (_DONE, _LEASE, _ACK, *("bmb/" + k for k in packet)):
            _require(mail.read(name, optional=True) is None)
        for name, data in packet.items():
            authorized()
            _require(mail.create("bmb/" + name, data) is True)
        renew()
        first = published

        for _ in range(900):
            current()
            raw = mail.read(_DONE, optional=True)
            if raw is not None:
                guard()
                receipt = exchange.decode(r, raw)
                _require(receipt.verified_at >= first)
                deadline = min(deadline, receipt.verified_at + 30)  # Owner ACK window.
                current()
                ack = accept(raw)  # No more callbacks, including lease renewals.
                _require(type(ack) is bytes and ack == kit.canonical(dict(
                    schema="enable-owner-delivered/v1", generation=r.ticket,
                    review_sha256=r.review_sha256, receipt_sha256=receipt.receipt_sha256,
                )))
                _require(mail.read(_DONE) == raw)
                guard()
                _require(mail.create(_ACK, ack) is True)
                guard()
                return True
            if current() >= published + 4:
                renew()
            time.sleep(1)
        raise ValueError(_STOP)
