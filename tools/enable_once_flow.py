"""One supervised BMB cut after an authenticated owner decision arrives.

Not a listener, scheduler, authority or client. A previously interrupted
attempt must be reconciled independently, never resumed by this entrypoint.
"""
import os
from pathlib import Path
import time
from types import SimpleNamespace
from typing import NamedTuple

from deploy.confidential.enable import invocation, once, owner_job, start
from deploy.confidential.enable.release_mail import ReleaseMail
from tools import enable_cutover as cutover, enable_relay as relay
from tools.enable_cloud_relay import Relay

_STOP = "Enable switch unconfirmed. Preserve pending work and reconcile; never replay."
_APPROVAL = "owner/approval.json"
_WAIT_MARGIN = 3600 + 120
_PERIOD = 5


def _require(ok):
    if not ok:
        raise ValueError(_STOP)


def _unused(mail):
    # A partial delivery, even without a final ACK, is not a clean slot.
    for name in ("owner/completion.json", "bmb/ack.json", "bmb/lease.json",
                 "reviewer/lease.json", *("bmb/" + k for k in start.DATA)):
        _require(mail.read(name, optional=True) is None)


class _Session:
    """A single time window, one exact approval and one independently held reservation."""

    def __init__(self, mail, change, execution):
        _require(type(mail) is ReleaseMail and mail._role == "bmb")
        self.mail, self.change = mail, change
        self.wall = self.last = time.time()
        self.tick = time.monotonic()
        self.age, self.sample, self.binding = 0, None, None
        self.waiting = True
        self.raw = mail.read(_APPROVAL)
        self.event = once.parse(self.raw)
        self.execution = execution
        self.unused()

    def unused(self):
        self.refresh()
        _unused(self.mail)
        self.refresh()

    def clock(self):
        wall, age = time.time(), time.monotonic() - self.tick
        now = max(wall, self.wall + age)
        _require(self.event["issued_at"] <= self.last <= wall and self.age <= age
                 and abs(wall - self.wall - age) < 3)
        _require(now < self.event["expires_at"] - (_WAIT_MARGIN if self.waiting else 0))
        if self.waiting:
            _require(now < (self.wall if self.sample is None else self.sample) + 15)
        self.last, self.age = wall, age
        return now

    def current(self, raw, binding):
        # Called under the Hub writer lock. No mailbox calls here. The real
        # verifier must hold the same independently revocable local fence.
        self.clock()
        _require(raw == self.raw and binding == self.binding and binding is not None)
        _require(self.change.current(raw, binding) is True)
        self.clock()
        return True

    def refresh(self):
        # External operations only. A delayed read cannot renew an expired sample.
        checked = self.clock()
        if self.execution is not None:
            _require(self.execution(self.raw) is True)
        _require(self.mail.read(_APPROVAL) == self.raw)
        _require(self.mail.read("reviewer/withdrawn.json", optional=True) is None)
        _require(self.clock() < checked + 15)
        self.sample = checked
        if self.binding is not None:
            self.current(self.raw, self.binding)

    def reserve(self, raw, binding):
        _require(raw == self.raw and self.binding is None)
        self.refresh()
        _require(self.change.reserve(raw, binding) is True)
        self.binding = binding
        self.refresh()
        return True

    def forward(self, relay):
        # Relay confirms the exact receipt and durable ACK before returning.
        # Only then may the owner job exit. Independent BMB checks remain.
        def deliver(*args):
            _require(relay.forward(*args) is True)
            self.execution = None
            return True
        return deliver

    def outside(self, callback):
        _require(callable(callback))

        def call(*args, **kwargs):
            self.refresh()
            result = callback(*args, **kwargs)
            self.refresh()
            return result

        return call

    def verified(self, obj, external, local=()):
        attrs = {name: self.outside(getattr(obj, name)) for name in external}
        for name in local:
            attrs[name] = getattr(obj, name)
            _require(callable(attrs[name]))
        return SimpleNamespace(**attrs)


def process_once(store, *, mail, change, retirement, authority, transport, inbox, outbox,
                 execution=None, guard_snapshot=None):
    """Run once after approval, using bounded, independently authenticated callbacks.

    change.reserve checks owner execution, BMB approvals, readiness, capacity,
    time to drain and a durable exclusive reservation. change.current is a
    continuously updated *local*, nonblocking veto, including withdrawal.

    retirement(raw, binding, ticket) may report only 'draining' (positive,
    current evidence of safe progress) or 'retired' (confirmed final save and
    retirement). Silence, a missing heartbeat or unknown state are neither.
    change.retired must independently confirm readiness again. All external
    calls must bound their own I/O; no error or ambiguous response is retried.
    wait_once supplies an extra independent execution check through delivery.
    """
    try:
        session = _Session(mail, change, execution)
        raw = session.raw
        _require(callable(change.reserve) and callable(change.current))
        guarded = session.verified(change, ("retired", "frozen_plan", "review", "bind"))
        guarded.reserve, guarded.current = session.reserve, session.current
        inspect = session.outside(retirement)
        checked = session.verified(
            authority,
            ("verify_current", "initial_polls", "reserve_wave", "ready", "approve_export"),
            ("monitoring", "authenticate", "still_authorized", "initial_inventories",
             "approved_zones", "current", "wave_approved"),
        )
        channel = session.verified(transport, ("inventory", "observe", "wave_snapshot", "insert_wave"))
        channel.forward = session.forward(Relay(mail, raw, channel))
        incoming, outgoing = Path(inbox), Path(outbox)
        _require(incoming.is_absolute() and outgoing.is_absolute() and incoming != outgoing
                 and incoming.resolve() == incoming and (not incoming.exists() or incoming.is_dir()))
        with relay._directory(outgoing) as fd:
            original = os.fstat(fd)
        ticket = cutover.prepare(store, raw, change=guarded, guard_snapshot=guard_snapshot)
        for _ in range(once.TTL // _PERIOD):
            status = inspect(raw, session.binding, ticket)
            _require(type(status) is str and status in ("draining", "retired"))
            if status == "retired":
                # The drain may have consumed hours. Never adopt a competing
                # exchange or switch the local delivery destination meanwhile.
                session.unused()
                with relay._directory(outgoing) as fd:
                    _require(os.path.samestat(original, os.fstat(fd)))
                session.waiting = False
                return cutover.complete(store, raw, ticket, change=guarded, authority=checked,
                                        transport=channel, inbox=incoming, outbox=outgoing)
            session.clock()
            previous = session.age
            time.sleep(_PERIOD)
            session.clock()
            _require(session.age >= previous + _PERIOD)
        raise ValueError(_STOP)
    except Exception:
        raise ValueError(_STOP) from None


class Window(NamedTuple):
    """Independently enrolled UTC seconds and opaque scope, never identities."""

    earliest: int
    enrollment_expires_at: int
    policy_sha256: str
    clearance_sha256: str


class Reading(NamedTuple):
    """A fresh, positively authorized observation, not an approval file."""

    window: Window
    checked_at: int
    execution: invocation.Invocation | None


class _Watch:
    """One continuous supervised window; neither the caller nor a file can reset it."""

    def __init__(self, window, control):
        self.wall = self.last = time.time()
        self.tick, self.age = time.monotonic(), 0
        self.window, self.control = window, control
        self.seen = self.raw = self.active = None
        _require(type(window) is Window and callable(control)
                 and type(window.earliest) is int and type(window.enrollment_expires_at) is int
                 and 0 < window.earliest <= self.wall < window.enrollment_expires_at < 2**63
                 and owner_job._hash(window.policy_sha256) and owner_job._hash(window.clearance_sha256)
                 and window.policy_sha256 != window.clearance_sha256)
        self.until = owner_job.invite_until({"expires_at": window.enrollment_expires_at})
        self.deadline = self.until + owner_job._STARTUP
        _require(int(self.wall) + 3600 <= self.until and self.deadline <= self.wall + once.TTL)

    def clock(self):
        now, age = time.time(), time.monotonic() - self.tick
        latest = max(now, self.wall + age)
        _require(self.last <= now and self.age <= age and abs(now - self.wall - age) < 3
                 and latest < (self.seen if self.seen is not None else self.wall) + 15
                 and latest < self.deadline)
        self.last, self.age = now, age
        return latest

    def observe(self):
        before = self.clock()
        state = self.control(self.window)
        now = self.clock()
        _require(type(state) is Reading and type(state.window) is Window
                 and state.window == self.window and type(state.checked_at) is int
                 and int(before) <= state.checked_at <= self.last
                 and now < state.checked_at + 15)
        self.seen = state.checked_at
        call = state.execution
        if call is None:
            _require(self.active is None)
            return
        _require(type(call) is invocation.Invocation and type(call.issued_at) is int
                 and int(self.wall) <= call.issued_at <= self.until
                 and call.issued_at <= state.checked_at
                 and invocation._matches(call.job_uid, invocation._UUID4)
                 and invocation._matches(call.execution_uid, invocation._UUID4)
                 and call.execution_uid != call.job_uid)
        if self.active is None:
            self.active = call
            self.raw = once.encode(call.binding_sha256, call.issued_at)
            self.deadline = min(self.deadline, call.issued_at + owner_job._STARTUP)
        _require(call == self.active)
        self.clock()

    def confirm(self, raw):
        _require(self.raw == raw and raw is not None)
        self.observe()
        return True


def wait_once(store, *, mail, window, control, change, retirement, authority, transport, inbox, outbox,
              on_standby=None, guard_snapshot=None, check_standby=None):
    """Enter one already authorized watch BEFORE handing out the invitation.

    control(window) must independently verify the enrolled policy, clearance,
    continuing consent, execution identity and live state using current facts.
    Return Reading(window, checked_at, None) ONLY for positively confirmed
    standby, otherwise Reading(..., invocation.verify(...)) for the exact job.
    Never turn missing evidence or a failed request into standby. No private
    enrollment is read from mail. The same approvals as process_once apply.
    All I/O must be bounded by the supplied implementations. on_standby
    reports the first independently verified idle window to the local
    supervisor only. It is not a grant, not a drain and not an invitation.
    """
    try:
        _require(type(mail) is ReleaseMail and mail._role == "bmb")
        watch = _Watch(window, control)
        for attempt in range(once.TTL // _PERIOD + 1):
            watch.clock()
            _require(mail.read("reviewer/withdrawn.json", optional=True) is None)
            raw = mail.read(_APPROVAL, optional=True)
            watch.observe()
            if attempt == 0:
                _require(raw is None and watch.active is None)
            if raw is None and watch.active is not None:
                raw = mail.read(_APPROVAL, optional=True)
            _require(mail.read("reviewer/withdrawn.json", optional=True) is None)
            watch.clock()
            if attempt == 0 and on_standby is not None:
                # An approval could have arrived during the control read.
                # Reject pre-existing or disputed activity, never signal it as idle.
                _unused(mail)
                if check_standby is not None:
                    _require(check_standby() is True)
                    watch.clock()
                _require(mail.read(_APPROVAL, optional=True) is None)
                _require(mail.read("reviewer/withdrawn.json", optional=True) is None)
                _require(watch.clock() < watch.until)
                _require(on_standby(window, watch.until) is True)
                _require(watch.clock() < watch.until)
            if raw is not None:
                _require(watch.raw == raw and mail.read(_APPROVAL) == raw)
                watch.confirm(raw)
                watch.deadline = watch.active.issued_at + once.TTL
                return process_once(store, mail=mail, change=change, retirement=retirement,
                                    authority=authority, transport=transport, inbox=inbox,
                                    outbox=outbox, execution=watch.confirm,
                                    guard_snapshot=guard_snapshot)
            started = watch.age
            time.sleep(_PERIOD)
            watch.clock()
            _require(watch.age >= started + _PERIOD)
        raise ValueError(_STOP)
    except Exception:
        raise ValueError(_STOP) from None
