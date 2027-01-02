"""Initial Enable handoff only, on an independently authenticated readiness event.

An owner's request is NOT permission to make a cloud change. No polling loop,
default authority, worker control, service, timers or new network endpoints.
Existing provider and BMB checks still apply. See docs/enable-deferred.md.
"""

from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import secrets
import threading
import time
from types import MappingProxyType

from bmb_eval import enable_lanes as lanes, enable_once, enable_shared as e, scorer_drain as cut
from bmb_eval import enable_arrivals, enable_placement, sealed_launcher as vm
from deploy.confidential.enable import approve as kit, request
from tools import enable_exchange as exchange, enable_handoff as handoff, enable_relay as relay
from tools import enable_place_once as placement
from tools.enable_place_wave import WavePlacement

_PREFIX = "enable_deferred:v1:"
_STOP = "Enable transition unconfirmed. Reconcile before any further action."
# The terminal stops accepting offers an hour before expiry. Leave time to
# enter polling, stage the packet and actually deliver it before that cutoff.
_DELIVERY_MARGIN = 120


def _require(ok):
    if not ok:
        raise ValueError(_STOP)


def _validated(raw):
    event = request.parse(raw)
    _require((event["source"], event["digest"], event["provenance_sha256"]) ==
             (handoff.SOURCE, handoff.DIGEST, handoff.PROOF))
    _require((event["project"], event["provider"], event["v7_package_sha256"]) ==
             (kit.PROJECT, kit.POOL + "/providers/attestation", kit.V7))
    _require((event["node"], event["task"], event["from_digest"]) == (e.NODE, e.TASK, e.DIGEST))
    _require(event["intake"] == enable_arrivals.POLICY)
    return event


def _snapshot(db, key, now):
    """Read-only vetoes. Even positive removal metadata is NOT proof of retirement."""
    _require(not db.execute("SELECT 1 FROM settings WHERE key=?", (key,)).fetchone())
    _require(not db.execute(
        "SELECT 1 FROM submissions WHERE task=? AND status='queued' "
        "AND (node_id IS NOT NULL OR assigned IS NOT NULL)", (e.TASK,),
    ).fetchone())
    if db.execute(
        "SELECT 1 FROM submissions WHERE (task=? OR node_id=?) "
        "AND status IN ('assigned','queued','uploading','uploading_final') LIMIT 1",
        (e.TASK, e.NODE),
    ).fetchone():
        return None
    launch = db.execute("SELECT value FROM settings WHERE key=?", (enable_once.LAUNCH,)).fetchone()
    if not launch:
        return None
    record = lanes._loads(launch[0])
    _require(type(record) is dict)
    if "removed" not in record:
        return None
    cut._before_switch(db)
    cut._retired_launch(db)
    # Only an unambiguous successful launch of the original, shared v7 worker.
    # An expired one-shot, bare timestamps or an unrelated cleanup do not qualify.
    place = record["place"]
    _require(type(place) is int and 0 <= place < len(vm.PLACES))
    zone, model = vm.PLACES[place]
    target = vm._target(record["enable_target"])
    _require(target and target["enable_target"]["zone"] == zone)
    _require(record["shared_enable_v6"] is True and record == dict(
        at=record["at"], removed=record["removed"], digest=e.DIGEST, name=vm.instance_name(e.NODE),
        zone=zone, place=place, model=model, shared_enable_v6=True, pilot_project=e.PROJECT, **target,
    ))
    seen, blocked = db.execute("SELECT last_seen,blocked FROM nodes WHERE id=?", (e.NODE,)).fetchone()
    _require(blocked in (None, json.dumps({"why": None, "tasks": {}})))
    _require(not db.execute("SELECT 1 FROM sqlite_master WHERE name=? COLLATE NOCASE",
                            (handoff._BARRIER,)).fetchone())
    sealed = lanes._loads(db.execute(
        "SELECT value FROM settings WHERE key='confidential'"
    ).fetchone()[0])
    _require(type(sealed) is dict and sealed and vm._enable_idle_exit_s() == 2700)
    _require(record["removed"] <= now and (seen is None or 0 <= seen <= record["removed"]))
    tasks, nodes = [e.TASK], [e.NODE]
    cut._scope(db, tasks, nodes)
    cut._pool_obligations(db)
    origin, prior = cut._pool_origin(db)
    active, parked = cut._claims(db, tasks, nodes)
    _require(not active and prior is None and lanes.reconciled(db) is True)
    return cut._digest([origin, seen, sealed, cut._binding(db, tasks, nodes),
                        cut._done(db, tasks, set())[0], parked])


class _Busy(Exception):
    pass


class _Preview(Exception):
    """Intentionally roll back a proposed cut before requesting external review."""


class _IdleCut:
    """Share the original drain's placement lock and single write transaction."""

    def __init__(self, store, key, binding, guard, config, request_sha):
        self.store, self.state = store, store.state
        self.key, self.binding, self.guard = key, binding, guard
        self.config, self.reviewed = config, None
        self.request_sha = request_sha
        self.ticket = lanes._loads(config)["generation"]

    def begin(self):
        return cut._begin(self, [e.TASK], [e.NODE], pool=True, _proposed=self.ticket)

    @contextmanager
    def tx(self):
        with cut._request_lock(self.store, e.NODE, exclusive=True), self.store.tx() as db:
            current = _snapshot(db, self.key, time.time())
            if current is None:
                raise _Busy
            _require(cut._digest([self.request_sha, current]) == self.binding)
            self.guard()
            yield db
            ticket = lanes._loads(db.execute(
                "SELECT value FROM settings WHERE key=?", (cut.NODE + e.NODE,)
            ).fetchone()[0])
            _require(ticket == self.ticket)
            if self.reviewed is None:
                raise _Preview(cut._release_state(db, ticket, self.config)[0])
            handoff._arm_tx(db, self.reviewed)
            _require(db.execute(
                "INSERT OR IGNORE INTO settings VALUES (?,?)",
                (self.key, json.dumps([ticket, self.binding])),
            ).rowcount == 1)
            self.guard()  # Roll back holds, one-use marker and arming together.


def _admit(store, raw, *, authority, prepare):
    """Do not hold the queue while approvals, capacity or traffic are pending.

    verify(raw, snapshot) runs OUTSIDE the transaction. It must independently
    authenticate the request/identity, confirm actual retirement and final save,
    ledger reconciliation, revocable approvals, fallback, provider executor,
    transport and capacity, including a fresh one-use change freeze. It must
    return literal True. A request file or empty queue is NEVER sufficient.
    current(raw, snapshot) is a local, nonblocking recheck of the same exclusive
    authority, with no I/O, held through commit. No retry on error or ambiguity.
    """
    try:
        event = _validated(raw)
        key = _PREFIX + event["nonce"]
        wall, tick = time.time(), time.monotonic()
        previous, prior_tick = wall, 0

        def clock():
            nonlocal previous, prior_tick
            now = time.time()
            age = time.monotonic() - tick
            # Leave a full handoff window, not a lease that expires mid-cut.
            _require(event["issued_at"] <= previous <= now
                     < event["expires_at"] - 3600 - _DELIVERY_MARGIN
                     and prior_tick <= age < 30 and abs(now - wall - age) < 3)
            previous, prior_tick = now, age
            return now

        _require(callable(authority.verify) and callable(authority.current))
        with store._conn() as db:
            db.execute("BEGIN")
            try:
                snapshot = _snapshot(db, key, clock())
            finally:
                db.execute("ROLLBACK")
        if snapshot is None:
            return None
        request_sha = hashlib.sha256(raw).hexdigest()
        binding = cut._digest([request_sha, snapshot])

        def guard():
            clock()
            _require(authority.current(raw, binding) is True)
            clock()

        _require(authority.verify(raw, binding) is True)
        guard()
        ticket = secrets.token_hex(16)
        config = authority.frozen_plan(raw, binding, ticket)
        _require(type(config) is str and len(config) <= 1024)
        doc = lanes._loads(config)
        _require(doc["generation"] == ticket and doc["source"] == handoff.SOURCE
                 and doc["digest"] == handoff.DIGEST and doc["slots"] == 5
                 and "parent_sha256" not in doc)
        proposal = _IdleCut(store, key, binding, guard, config, request_sha)
        try:
            proposal.begin()
        except _Preview as preview:
            proof, = preview.args
        except _Busy:
            _require(authority.abandon(raw, binding, ticket) is True)
            return None
        else:
            raise ValueError(_STOP)
        guard()
        proposal.reviewed = prepare(proposal, proof)
        _require(proposal.reviewed.ticket == ticket and proposal.reviewed.config == config
                 and proposal.reviewed.fingerprint == proof)
        guard()
        try:
            _require(proposal.begin() == ticket)
        except _Busy:
            # An ordinary arrival won just before our write lock. Disarm the
            # provisional reservation by exact ticket before allowing deferral.
            _require(authority.abandon(raw, binding, ticket) is True)
            return None
        return proposal.reviewed
    except Exception:
        raise ValueError(_STOP) from None


def _empty(inbox, ticket):
    path = Path(inbox) / ticket
    _require(path.is_absolute() and path.resolve(strict=True) == path)
    with relay._directory(path) as fd:
        _require(not os.listdir(fd))
        return os.fstat(fd)


def on_ready(store, raw, *, change, authority, transport, inbox, outbox):
    """One readiness event, not a scheduler or an approval endpoint.

    change is a trusted external request/lease verifier, separate from the
    supervised exchange authority. Its frozen_plan returns canonical text.
    review returns (five reviewed records, approved zones). Its bind must
    independently verify that exact plan, authorize the live session and
    confirm the owner executor + receiving side are prepared. No change at
    Enable until the real watcher has entered polling. abandon must positively
    retire the provisional ticket if the existing queue wins the race.

    None means still busy and nothing held. Return a Completion only after
    the existing wave watcher verifies every worker. Errors are ambiguous:
    do NOT schedule a retry. See docs/enable-deferred.md for the contracts.
    """
    try:
        _require(callable(change.verify) and callable(change.abandon))
        return _exchange(store, raw, event=request.parse(raw),
                         admit=lambda prepare: _admit(store, raw, authority=change, prepare=prepare),
                         change=change, authority=authority, transport=transport, inbox=inbox, outbox=outbox)
    except Exception:
        raise ValueError(_STOP) from None


def _exchange(store, raw, *, event, admit, change, authority, transport, inbox, outbox):
    """Common reviewed packet, authenticated relay and five-worker release.

    The calling policy validates its wire type and atomically arms its own
    ticket via admit(prepare). Neither policy can release using a request alone.
    """
    try:
        _require(all(callable(f) for f in (
            change.current, change.frozen_plan, change.review, change.bind,
            authority.monitoring, authority.authenticate, authority.verify_current,
            authority.still_authorized, authority.initial_inventories, authority.approved_zones,
            authority.current, authority.ready, authority.initial_polls, authority.approve_export,
            authority.wave_approved, transport.inventory, transport.observe, transport.forward,
            *WavePlacement.interfaces(authority, transport),
        )))
        lease = packet = directory = None
        outgoing = Path(outbox)
        _require(outgoing.is_absolute() and outgoing.resolve(strict=True) == outgoing)
        with relay._directory(outgoing) as fd:
            initial = os.fstat(fd)

        def check_target(ticket):
            with relay._directory(outgoing) as fd:
                _require(os.path.samestat(initial, os.fstat(fd))
                         and not os.path.samestat(initial, directory)
                         and ticket not in os.listdir(fd))

        def prepare(proposal, proof):
            nonlocal lease, packet, directory
            ticket, binding = proposal.ticket, proposal.binding
            records, zones = change.review(raw, binding, ticket, proof)
            _require(type(records) is dict)
            packet = dict(records)
            review = packet["review.json"]
            _require(type(review) is bytes and len(review) <= 16384)
            now = int(time.time())
            r = handoff.Request(ticket, proposal.config, proof, hashlib.sha256(review).hexdigest(),
                                hashlib.sha256(proposal.config.encode("ascii")).hexdigest(), now,
                                lanes._loads(review.decode("ascii"))["expires_at"],
                                handoff._zones(zones))
            config = handoff._validate(r)
            placement._reviewed(r, enable_placement._specifications(config, r.zones))
            issued = relay._verify(r, packet)
            _require(max(now - 30, event["issued_at"]) <= issued <= now
                     and now + 2100 < r.expires_at <= event["expires_at"])
            directory = _empty(inbox, ticket)
            check_target(ticket)
            proposal.guard()
            _require(change.bind(raw, binding, r) is True)
            proposal.guard()
            _require(authority.wave_approved(r) is True)
            proposal.guard()
            _require(authority.monitoring(r) is True)
            proposal.guard()
            _require(authority.approve_export(r, MappingProxyType(packet)) is True)
            check_target(ticket)
            _require(os.path.samestat(directory, _empty(inbox, ticket)))
            lease = binding
            return r

        r = admit(prepare)
        if r is None:
            return None
        _require(lease and os.path.samestat(directory, _empty(inbox, r.ticket)))
        _require(change.current(raw, lease) is True)
        bound = _Bound(change, raw, lease, authority)

        def offer(target):
            # No remote call while the Hub writer is locked. A file is never
            # authority and no second attempt follows uncertain delivery.
            _require(target == r and bound.monitoring(r))
            with relay._directory(outgoing) as fd:
                _require(os.path.samestat(initial, os.fstat(fd)))
            folder = relay.stage(store, r, records=packet, outbox=outgoing, authority=bound)
            serial = threading.Lock()
            owner_thread = threading.current_thread()
            closed = threading.Event()
            failed = threading.Event()
            delivered, first_at, checked_at = False, None, None
            origin, tick = time.time(), time.monotonic()
            previous, elapsed = origin, 0

            def clock():
                nonlocal previous, elapsed
                _require(not closed.is_set() and not failed.is_set() and bound.monitoring(r))
                stamp = time.time()
                age = time.monotonic() - tick
                _require(previous <= stamp and elapsed <= age and abs(stamp - origin - age) < 3)
                _require(checked_at is None or checked_at <= stamp < checked_at + 15)
                previous, elapsed = stamp, age

            @contextmanager
            def turn():
                # The relay must serialize callbacks and join them before
                # returning. Any missed pulse, overlap or denial ends this offer.
                try:
                    _require(threading.current_thread() is owner_thread)
                    _require(serial.acquire(blocking=False))
                    try:
                        _require(not delivered)
                        clock()
                        yield
                        clock()
                    finally:
                        serial.release()
                except BaseException:
                    failed.set()
                    raise

            def pulse():
                nonlocal checked_at, first_at
                with turn():
                    data = relay.lease(store, r, records=packet, authority=bound)
                    clock()  # A refresh cannot bridge an expired window.
                    checked_at = lanes._loads(data.decode("ascii"))["checked_at"]
                    if first_at is None:
                        first_at = checked_at
                    return data

            def accept(receipt):
                nonlocal delivered
                with turn():
                    _require(first_at is not None and exchange.decode(r, receipt).verified_at >= first_at)
                    _require(os.path.samestat(directory, _empty(inbox, target.ticket)))
                    ack = relay.deliver(store, r, receipt, inbox=inbox, authority=bound)
                    delivered = True
                    return ack

            _require(bound.monitoring(r))
            try:
                _require(transport.forward(r, folder, pulse, accept) is True)
            finally:
                closed.set()
            return (delivered and not serial.locked() and not failed.is_set()
                    and bound.monitoring(r))

        c = exchange.watch_wave(store, r, inbox=inbox, authority=bound,
                                transport=transport, _on_polling=offer)
        _require(handoff.status(store, r) == "completed")
        return c
    except Exception:
        raise ValueError(_STOP) from None


class _Bound:
    """The normal readiness gates AND the continuing, revocable request lease."""

    def __init__(self, change, raw, binding, authority):
        self._authority = authority
        self._current = lambda: change.current(raw, binding) is True

    def __getattr__(self, key):
        return getattr(self._authority, key)

    def reserve_wave(self, scope):
        _require(self._current())
        fence = self._authority.reserve_wave(scope)
        _require(self._current())
        return fence

    def approve_export(self, *args):
        return self._current() and self._authority.approve_export(*args) is True and self._current()

    def authenticate(self, *args):
        return self._current() and self._authority.authenticate(*args) is True and self._current()

    def monitoring(self, *args):
        return self._current() and self._authority.monitoring(*args) is True and self._current()

    def still_authorized(self, *args):
        return self._authority.still_authorized(*args) is True and self._current()

    def current(self, *args):
        return self._authority.current(*args) is True and self._current()
