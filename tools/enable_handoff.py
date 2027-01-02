"""Opt-in, operator-only Enable v7 handoff. Not imported by the Hub or worker.

No file watcher, verifier, provider client, launcher or automatic retry. Use on
one shared Hub under an exclusive operator change freeze, only after an approved
drain. A consumed attempt, even after a crash, requires explicit reconciliation.
The Hub keeps only nonsecret commitments, never the approval or provider proof.
"""

from contextlib import ExitStack, contextmanager
import hashlib
import json
import re
import time
from typing import NamedTuple

from bmb_eval import enable_lanes as lanes, enable_placement as placement
from bmb_eval import enable_arrivals, enable_once
from bmb_eval import enable_pool_config as pool, enable_shared as e, scorer_drain as cut

# One reviewed source/image/provenance only; no caller override.
SOURCE = "ad0b6ae7c88a56b55a466f44d3130f17354aa13e"
DIGEST = "sha256:87bc4b94b95056c86a2d54145210c95847560c148252a8dfef8327bee25f62fc"
PROOF = "bc0721ed0c1d01ea1e88e89bffd24458696f0ab5c8040cca9478593ee296f492"


class Request(NamedTuple):
    ticket: str
    config: str  # Immutable canonical manifest bytes, as ASCII.
    fingerprint: str
    review_sha256: str
    manifest_sha256: str
    armed_at: int
    expires_at: int
    zones: tuple[str, ...]


class Completion(NamedTuple):
    object_generation: str
    verified_at: int
    receipt_sha256: str


class Intake(NamedTuple):
    """Reduced observation from the approved live verifier. Never a request body."""
    ticket: str
    manifest_sha256: str
    receipt_sha256: str
    lane: int
    boot: str
    poll: str
    hello_at: float
    requested_at: float
    returned_at: float
    status: int
    busy_headers: tuple[str, ...]
    # An independent device check can have a *shorter* lifetime than
    # the poll. Carry its exclusive deadline through the last local checks.
    valid_until: float | None = None


def _intake(request, completion, observed, started, now):
    """All five must have actually asked for work since their latest HELLO."""
    boots = _validate(request)["boots"]
    _require(type(observed) is tuple and len(observed) == len(boots) == 5)
    used = {request.ticket, *boots, "0" * 32}
    for lane, (boot, item) in enumerate(zip(boots, observed, strict=True)):
        _require(type(item) is Intake and type(item.lane) is int and item.lane == lane)
        _require(all(type(x) is str for x in item[:3] + item[4:6]))
        _require(item[:3] == (request.ticket, request.manifest_sha256, completion.receipt_sha256))
        _require(item.boot == boot and cut._valid_ticket(item.poll) and item.poll not in used)
        used.add(item.poll)
        _require(type(item.status) is int and item.status == 204)
        _require(type(item.busy_headers) is tuple and len(item.busy_headers) == 1
                 and type(item.busy_headers[0]) is str and item.busy_headers[0] in ("0", "1"))
        _require(all(type(x) in (int, float) for x in item[6:9]))
        _require(started <= item.hello_at <= item.requested_at <= item.returned_at <= now)
        _require(item.hello_at > now - 120 and item.requested_at > now - 30)
        if item.valid_until is not None:
            _require(type(item.valid_until) in (int, float)
                     and now < item.valid_until <= request.expires_at)
    return tuple(item.hello_at for item in observed)


def _require(ok):
    if not ok:
        raise ValueError("Enable handoff not confirmed. Preserve the hold and reconcile.")


def _call(fn, *args):
    try:
        return fn(*args)
    except Exception:
        # Untrusted transport diagnostics may contain private evidence or credentials.
        raise ValueError("Enable handoff callback failed. Reconcile; do not replay.") from None


def _hash(value):
    return type(value) is str and re.fullmatch("[a-f0-9]{64}", value) and value != "0" * 64


def _zones(values):
    _require(type(values) in (tuple, list))
    frozen = tuple(values)
    _require(len(frozen) == 5 and all(type(z) is str and z in placement._ZONES for z in frozen))
    return frozen


def _validate(r):
    _require(type(r) is Request and type(r.ticket) is str and type(r.config) is str)
    config = lanes._loads(r.config)
    _require(pool.canonical(config) == r.config and config["generation"] == r.ticket)
    # Even a renewable worker must start with a fresh initial plan. Renewal
    # and one-lane recovery have their own retirement and ledger checks.
    _require(config["slots"] == 5 and "parent_sha256" not in config)
    _require(type(r.zones) is tuple and _zones(r.zones) == r.zones)
    _require(config["source"] == SOURCE and config["digest"] == DIGEST
             and _hash(config["seed_sha256"]) and r.ticket not in config["boots"]
             and "0" * 32 not in [r.ticket, *config["boots"]])
    _require(type(r.armed_at) is int and type(r.expires_at) is int
             and 0 < r.armed_at < r.expires_at <= r.armed_at + 3600)
    hashes = (r.fingerprint, r.review_sha256, r.manifest_sha256)
    _require(all(map(_hash, hashes)) and len(set(hashes)) == 3 and PROOF not in hashes
             and hashlib.sha256(r.config.encode()).hexdigest() == r.manifest_sha256)
    return config


def _receipt(r, c, now, *, admission=True):
    _require(type(c) is Completion and type(c.object_generation) is str
             and re.fullmatch("[1-9][0-9]{0,18}", c.object_generation)
             and int(c.object_generation) < 2**63 and type(c.verified_at) is int
             and r.armed_at <= c.verified_at <= now < r.expires_at
             and (not admission or (now - c.verified_at <= 120 and now < r.armed_at + 900)))
    expected = lanes.digest(dict(
        schema="enable-owner-swap/v1", generation=r.ticket, hub_fingerprint=r.fingerprint,
        manifest_sha256=r.manifest_sha256, review_sha256=r.review_sha256,
        image_digest=json.loads(r.config)["digest"], object_generation=c.object_generation,
        verified_at=c.verified_at,
    ))
    _require(_hash(c.receipt_sha256) and c.receipt_sha256 == expected)


def _key(r):
    return cut.HANDOFF + r.ticket


def _record(r, stage, c=None):
    return json.dumps([lanes.digest(r._asdict()), stage, c.receipt_sha256 if c else None])


def _pin(r):
    return [lanes.digest(r._asdict()), r.manifest_sha256]


def _check_pin(db, r):
    _require(db.execute("SELECT value FROM settings WHERE key=?",
                        (cut.HANDOFF_PIN + r.ticket,)).fetchone() == (json.dumps(_pin(r)),))


def _check_pair(db, r, stage, c=None):
    _check_pin(db, r)
    _require(db.execute("SELECT value FROM settings WHERE key=?",
                        (_key(r),)).fetchone() == (_record(r, stage, c),))


def _advance(db, r, old, new, c=None):
    _check_pin(db, r)
    before = _record(r, old, c if old not in ("armed", "polling") else None)
    _require(db.execute("UPDATE settings SET value=? WHERE key=? AND value=?",
                        (_record(r, new, c), _key(r), before)).rowcount == 1)
    _check_pair(db, r, new, c)


def status(store, request):
    """Last durable stage only, never permission to proceed, retry or infer live readiness."""
    _validate(request)
    _require(store.setting(cut.HANDOFF_PIN + request.ticket) == _pin(request))
    row = store.setting(_key(request))
    _require(type(row) is list and len(row) == 3 and row[0] == lanes.digest(request._asdict()))
    _require((row[1] in ("armed", "polling") and row[2] is None)
             or (row[1] in ("releasing", "released", "placing", "completed") and _hash(row[2])))
    return row[1]


def arm(store, ticket, config, *, fingerprint, review_sha256, manifest_sha256, expires_at, zones):
    """Bind one reviewed cut for a 15-minute start window. Does not start polling.

    The operator must supply the original review file hash, exact manifest hash
    and expiry no later than the authorization expiry (at most one hour, including
    boot readiness). Pin one approved Flex zone per lane. Hashes are not proof.
    """
    with store.tx() as db:
        r = Request(ticket, pool.canonical(config), fingerprint, review_sha256, manifest_sha256,
                    int(time.time()), expires_at, _zones(zones))
        _arm_tx(db, r)
    return r


def _arm_tx(db, r):
    """Shared by the ordinary operator and the atomic quiet-window handoff."""
    _validate(r)
    _require(cut._release_state(db, r.ticket, r.config)[0] == r.fingerprint)
    # Keep the immutable intent distinct from mutable progress. Loss of one
    # record must not turn this into an unarmed generic release or allow replay.
    _require(db.execute("INSERT OR IGNORE INTO settings VALUES (?,?)",
                        (cut.HANDOFF_PIN + r.ticket, json.dumps(_pin(r)))).rowcount == 1)
    _require(db.execute("INSERT OR IGNORE INTO settings VALUES (?,?)",
                        (_key(r), _record(r, "armed"))).rowcount == 1)
    _check_pair(db, r, "armed")


# Both Hub assignment paths reserve work via UPDATE ... RETURNING. A persistent
# barrier, unlike a process lock, survives an interrupted or partial placement.
# Only the reviewed Enable edge is held; hello, results and intake still work.
_BARRIER = cut.HANDOFF_BARRIER


def _barrier(r):
    return cut.handoff_barrier(r.ticket, r.manifest_sha256)


def _check_route(db, r):
    _check_pin(db, r)
    expected = {
        cut.POOL: r.config,
        cut.GENERATION + e.NODE: json.dumps(r.ticket),
    }
    _require(dict(db.execute(
        "SELECT key,value FROM settings WHERE key IN (?,?,?,?,?)",
        (*expected, cut.NODE + e.NODE, cut.TASK + e.TASK, cut.CUT + r.ticket),
    )) == expected)
    _require(db.execute("SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
                        (_BARRIER,)).fetchone() == (_barrier(r),))


def _binding(db, r, *, ready=False, intake=None):
    _check_route(db, r)
    tasks, nodes = [e.TASK], [e.NODE]
    cut._scope(db, tasks, nodes)
    arrivals = None
    if intake is not None:
        _require(intake == r.ticket)
        arrivals = enable_arrivals.observe(db, intake)
        _require(not ready or not enable_arrivals.pending(db, arrivals))
    cut._pool_obligations(db, arrivals=arrivals)
    cut._retired_launch(db)
    active, parked = cut._claims(db, tasks, nodes, arrivals=arrivals)
    _require(not active and lanes.reconciled(db) is True)
    pins = cut._binding(db, tasks, nodes)
    # Hub._blocked records the empty legacy reason as JSON. Pool hello explicitly
    # clears it. Permit only this exact change, not a new identity, status or veto.
    identity = db.execute(
        "SELECT secret_sha256,name,created,confidential,accepting,blocked,status "
        "FROM nodes WHERE id=?", (e.NODE,),
    ).fetchone()
    if identity[5] is not None:
        _require(not ready and identity[5] == json.dumps({"why": None, "tasks": {}})
                 and pins[0] == cut._digest(identity))
        pins[0] = cut._digest((*identity[:5], None, identity[6]))
    return pins, parked, cut._done(db, tasks, set())[0]


class _Release:
    """Add the dispatch barrier in the *same* transaction as the real release."""

    def __init__(self, store, request, completion, guard, waiting, intake=None):
        self.store, self.state = store, store.state
        self.r, self.c, self.guard = request, completion, guard
        self.verified = False
        self.waiting = waiting
        self.intake = intake
        self.incoming = set()

    @contextmanager
    def tx(self):
        with self.store.tx() as db:
            phase = "release" if self.verified else "completion"
            self.guard(phase)  # Recheck the lease after acquiring the writer lock.
            if self.verified:
                # Core release must see the exact dispatch hold before any routing change.
                db.execute(_barrier(self.r))
            yield db
            if self.verified:
                self.binding = _binding(db, self.r, intake=self.intake)
                waiting = cut._queued(db, [e.TASK])
                _require(self.waiting.issubset(waiting))
                self.waiting = waiting
                _advance(db, self.r, "releasing", "released", self.c)
            self.guard(phase)  # A late revocation must roll back both settings.
            if self.verified:
                _check_pair(db, self.r, "released", self.c)

    def check(self, db, *, ready=False):
        _require(_binding(db, self.r, ready=ready, intake=self.intake) == self.binding)
        queued = cut._queued(db, [e.TASK])
        _require(self.waiting.issubset(queued))
        self.waiting = queued
        _require(not db.execute("SELECT 1 FROM enable_lane_claims WHERE generation=?",
                                (self.r.ticket,)).fetchone())


def _sample(db, release, started):
    """Pin every observed queue row. Only fresh unassigned uploads may advance."""
    if release.intake is not None:
        arrivals = enable_arrivals.observe(db, release.intake)
        active, parked = cut._claims(db, [e.TASK], [e.NODE], arrivals=arrivals)
        _require(not active and parked == release.binding[1])
        queued = cut._queued(db, [e.TASK])
        _require(release.waiting.issubset(queued))
        release.waiting = queued
        return enable_arrivals.pending(db, arrivals)
    incoming = set()
    for row in db.execute(
        "SELECT id,task,manifest_id,agent,split,kind,group_id,created,status,node_id,assigned,result "
        "FROM submissions WHERE task=? AND status IN ('uploading','uploading_final')", (e.TASK,)
    ):
        _require(row[8:] == ("uploading", None, None, None) and started <= row[7] <= time.time()
                 and row[4:6] == ("validation", "agent") and _hash(row[2])
                 and not row[3].startswith(enable_once.PREFIX) and not row[3].endswith(":score"))
        incoming.add(cut._digest(row[:8]))  # Exact projection used by cut._queued.
    active, parked = cut._claims(db, [e.TASK], [e.NODE])
    _require(not active and parked == release.binding[1])
    queued = cut._queued(db, [e.TASK])
    _require(release.waiting.issubset(queued) and release.incoming.issubset(incoming | queued))
    release.waiting, release.incoming = queued, incoming
    return bool(incoming)


@contextmanager
def _ready_tx(release, verify, guard, started):
    """Wait only before a final decision. Never retry a write or an uncertain call."""
    store = release.store
    collisions, transfers = 4, 12
    deadline = time.monotonic() + 60
    while True:
        verify("ready")
        waiting_for_lock = False
        with ExitStack() as locks:
            try:
                locks.enter_context(cut.placement_lock(store, e.NODE))
                locks.enter_context(cut._request_lock(store, e.NODE, exclusive=True))
            except ValueError as exc:
                # Only these nonblocking flock acquisitions translate BlockingIOError.
                if not collisions or not isinstance(exc.__context__, BlockingIOError):
                    raise
                collisions -= 1
                waiting_for_lock = True
                delay = 0.25
            else:
                with store.tx() as db:
                    if not _sample(db, release, started):
                        yield db  # Recheck every binding and any client-only plan at release.
                        return
                _require(transfers)
                transfers -= 1
                delay = 5
        if waiting_for_lock:
            with store.tx() as db:
                _sample(db, release, started)
        # No file, placement or SQLite lock held while waiting or re-verifying.
        _require(time.monotonic() + delay <= deadline and time.time() + delay < release.r.expires_at)
        time.sleep(delay)
        _require(time.monotonic() <= deadline)
        guard("ready")


def run(store, request, *, zones, poll_completion, verify_current, still_authorized, place_once,
        initial_polls, max_polls=180, poll_seconds=5):
    """Consume an armed request exactly once, or stop for operator reconciliation.

    initial_polls(request, completion) must independently verify a post-HELLO
    admission check and a completed, empty GET /v1/node/next from each approved
    worker, including its single accepted X-BMB-Enable-Busy header, while
    assignments are held. Return exactly five Intake observations
    in lane order, from the same observer clock and the current boot and cut.
    Never solicit a poll, infer one from a heartbeat or replay a request.

    All callbacks are trusted operator interfaces, explicitly supplied. They
    must honor the deadline and bound their own I/O. Only a pending poll (None)
    and read-only readiness verification after a short lock or fresh upload can
    repeat. poll_completion(request) returns a Completion, never approval.

    verify_current(request, completion, phase) must authenticate that exact
    owner receipt, provider readback, reviewed release (including PROOF), retirement and current
    authorization afresh for completion, release, placement and ready. For ready
    also attest all five distinct physical boots, their exact reviewed task
    bindings, empty initial inventories and readiness. The Hub's hello table
    does not retain inventory or task lists and cannot supply that proof.
    Changed registrations/cancellations and unverified uploads block handoff.
    Only the deferred v2 cut can preserve intact, new, wholly client-side plans.
    still_authorized(same arguments) checks the same continuously held revocable
    lease through commit; it MUST be local, nonblocking and free of I/O. Both
    must return literal True. No remote verifier runs in a Hub transaction.

    place_once(request, completion, plan) separately enforces current authority,
    capacity, spend and durable one-use placement. It returns the ordered tuple
    of ready boot IDs. Insertion alone is not success. No retry, even after a lost
    response. After release an unconfirmed placement leaves the dispatch barrier
    installed; preserve the original evidence and reconcile out of band.
    """
    r = request
    config = _validate(r)
    _require(_zones(zones) == r.zones)
    _require(all(map(callable, (poll_completion, verify_current, still_authorized,
                                place_once, initial_polls))))
    _require(type(max_polls) is int and 1 <= max_polls <= 180
             and type(poll_seconds) is int and 1 <= poll_seconds <= 30)
    previous = time.time()
    start_by = min(r.armed_at + 900, r.expires_at)
    offset = time.monotonic() - previous

    def now(*, admission=True):
        nonlocal previous
        stamp = time.time()
        deadline = start_by if admission else r.expires_at
        elapsed = time.monotonic() - offset
        _require(r.armed_at <= previous <= stamp < deadline and elapsed < deadline
                 and abs(elapsed - stamp) < 3)
        previous = stamp
        return stamp

    with store.tx() as db:
        now()
        proof, record = cut._release_state(db, r.ticket, r.config)
        _require(proof == r.fingerprint)
        intake = r.ticket if "new_intake" in record else None
        waiting = cut._queued(db, [e.TASK])
        _advance(db, r, "armed", "polling")
    for attempt in range(max_polls):
        now()
        c = _call(poll_completion, r)
        if c is not None:
            break
        if attempt + 1 == max_polls or now() + poll_seconds >= start_by:
            raise TimeoutError("No verified Enable completion. Reconcile; do not replay.")
        time.sleep(poll_seconds)

    def check(phase):
        admission = phase != "ready"
        _receipt(r, c, now(admission=admission), admission=admission)
        if admission:
            _require(time.monotonic() - offset <= c.verified_at + 120)

    def guard(phase):
        check(phase)
        _require(_call(still_authorized, r, c, phase) is True)
        check(phase)

    observed = None

    def verify(phase):
        nonlocal observed
        check(phase)
        _require(_call(verify_current, r, c, phase) is True)
        if phase == "ready":
            # Only the independent observer does I/O; never under Hub locks.
            observed = _call(initial_polls, r, c)
            _intake(r, c, observed, started, now(admission=False))
        guard(phase)

    verify("completion")
    with store.tx() as db:
        _require(cut._release_state(db, r.ticket, r.config)[0] == r.fingerprint)
        _advance(db, r, "polling", "releasing", c)
        guard("completion")
        _check_pair(db, r, "releasing", c)
    release = _Release(store, r, c, guard, waiting, intake=intake)

    def confirm(ticket, fingerprint, snapshot):
        _require(not release.verified and ticket == r.ticket and fingerprint == r.fingerprint
                 and pool.canonical(snapshot) == r.config)
        verify("release")
        release.verified = True
        return True

    cut.release_enable_pool(release, r.ticket, config, verify_retirement_and_readiness=confirm)
    plan = placement.plan(store, zones=r.zones, _intake=intake)
    verify("placement")
    _require(lanes.digest(plan) == lanes.digest(placement.plan(store, zones=r.zones, _intake=intake)))
    with cut.placement_lock(store, e.NODE), cut._request_lock(
        store, e.NODE, exclusive=True
    ), store.tx() as db:
        release.check(db)
        _require(not db.execute("SELECT 1 FROM enable_lane_hello LIMIT 1").fetchone())
        _advance(db, r, "released", "placing", c)
        guard("placement")
        _check_pair(db, r, "placing", c)

    guard("placement")
    started = now()
    before = lanes.digest(plan)
    boots = _call(place_once, r, c, plan)
    _require(type(boots) is tuple and all(type(b) is str for b in boots)
             and list(boots) == config["boots"] and lanes.digest(plan) == before)
    with _ready_tx(release, verify, guard, started) as db:
        release.check(db, ready=True)
        rows = db.execute("SELECT lane,config_sha256,seen,accepting FROM enable_lane_hello "
                          "ORDER BY lane").fetchall()
        stamp = now(admission=False)
        _require(len(rows) == 5 and all(
            i == lane and digest == r.manifest_sha256 and accepting == 1
            and max(started, stamp - 120) <= seen <= stamp
            for i, (lane, digest, seen, accepting) in enumerate(rows)
        ))
        _advance(db, r, "placing", "completed", c)
        if intake is not None:
            enable_arrivals.finish(db, intake)
        db.execute("DROP TRIGGER " + _BARRIER)
        guard("ready")
        _check_pair(db, r, "completed", c)
        # A newer HELLO requires another observed poll. Check age at commit
        # after the final local lease check, not only at first observation.
        _require(tuple(row[2] for row in rows) ==
                 _intake(r, c, observed, started, now(admission=False)))
        # A short verifier lease may expire while verifying the final
        # database state. Check both clocks before leaving the transaction.
        limits = [item.valid_until for item in observed if item.valid_until is not None]
        if limits:
            _require(max(now(admission=False), time.monotonic() - offset) < min(limits))
    _require(status(store, r) == "completed")
    return c
