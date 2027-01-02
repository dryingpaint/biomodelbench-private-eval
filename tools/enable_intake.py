"""Five-worker intake check for one supervised Enable release.

Use on one threaded Hub, with the exact handler returned by make_handler.
No client, probe, enrollment, hardware authority or activation. The untrusted
route labels are NOT physical identities. The external verifier must attest
each ordered boot/VM/operation and corroborate the observed receipts.
"""
from __future__ import annotations

from contextlib import contextmanager
import math
import os
import threading
import time
from typing import NamedTuple

from bmb_eval import enable_delivery as delivery, enable_lanes as lanes, enable_once, enable_shared as e
from tools import enable_handoff as handoff, enable_place_once as place


def _check(ok):
    if not ok:
        raise ValueError("Enable intake unconfirmed. Keep assignments held and reconcile.")


def _empty(body):
    # The signed worker's initial inventory. Do not keep bodies, held IDs,
    # status messages, network addresses, request objects or credentials.
    return (set(body) - {"status"} == {"tasks", "accepting", "held", "why", "blocked"}
            and body["held"] == [] and body["accepting"] is True
            and body["blocked"] == {} and body["why"] is None and body.get("status", {}) == {}
            and type(body["tasks"]) is dict and set(body["tasks"]) == {e.TASK}
            and lanes.digest(body["tasks"][e.TASK]) == enable_once.CONTRACT)


class Observation:
    """One process and one cut only. All socket I/O stays outside the lock."""

    def __init__(self):
        self._pid = os.getpid()
        self._changed = threading.Condition()
        self._invalid = threading.Event()
        self._binding = None
        self._attached = False
        self._round = None
        self._pending = set()
        self._hellos = {}
        self._ids = set()
        self._last = {}
        self._confirmed = {}
        self._proof = {}

    def _fail(self):
        self._invalid.set()
        with self._changed:
            self._changed.notify_all()

    def close(self):
        """Stop collecting after the single attempt, successful or not.

        The surrounding supervisor keeps its own durable audit and veto.
        Discarding these transient observations cannot authorize a retry.
        """
        with self._changed:
            self._invalid.set()
            self._binding = None
            self._round = None
            self._hellos.clear()
            self._ids.clear()
            self._last.clear()
            self._confirmed.clear()
            self._proof.clear()
            self._pending.clear()
            self._changed.notify_all()

    def _now(self):
        _check(not self._invalid.is_set() and self._binding is not None)
        now, tick = time.time(), time.monotonic()
        scope, _ = self._binding
        estimate = self._origin[0] + (tick - self._origin[1])
        if not (os.getpid() == self._pid and now >= self._clock[0] and tick >= self._clock[1]
                and abs(estimate - now) < 3 and max(estimate, now) < scope.ready_by):
            self._fail()
            _check(False)
        self._clock = (now, tick)
        return now

    def begin(self, scope, fence):
        """Called at approved reservation, before any placement requests."""
        with self._changed:
            _check(self._attached and self._binding is None and not self._invalid.is_set())
            _check(type(scope) is place.Scope and (scope.project, scope.anchor, scope.task,
                   scope.inventory_zones, scope.provenance_sha256) ==
                   (e.PROJECT, e.NODE, e.TASK, place.ZONES, handoff.PROOF))
            cfg = handoff._validate(scope.request)
            self._boots = tuple(cfg["boots"])
            self._origin = self._clock = time.time(), time.monotonic()
            handoff._receipt(scope.request, scope.completion, self._clock[0])
            _check(type(scope.ready_by) is int and self._clock[0] < scope.ready_by <= min(
                scope.request.expires_at, int(self._clock[0]) + place._WAVE_SECONDS))
            _check(type(fence) is str and handoff.cut._valid_ticket(fence) and fence != "0"*32)
            self._binding = scope, fence
            self._ids.update(("0"*32, scope.request.ticket, *self._boots))

    def _begin_reply(self, route, seen, valid):
        with self._changed:
            if self._binding is None or self._invalid.is_set():
                return False
            scope, _ = self._binding
            now = self._now()
            i = route.lane
            _check(valid is True and type(i) is int and 0 <= i < 5)
            _check(route.generation == scope.request.ticket and route.boot == self._boots[i]
                   and route.config_sha256 == scope.request.manifest_sha256
                   and self._origin[0] <= seen <= now)
            hello = route.poll is None
            _check((i, hello) not in self._pending)
            if hello:
                _check((i, False) not in self._pending)
                _check(i not in self._hellos or self._hellos[i][0] < seen)
                self._confirmed.pop(i, None)
                self._last.pop(i, None)
                self._proof[i] = {}
                # The HELLO transaction has committed. Its client can already
                # have received our response while this thread is descheduled
                # after writing. Allow the GET, but no proof until BOTH reply
                # callbacks have completed without any transport failure.
                self._hellos[i] = seen, now
            else:
                _check(i in self._hellos and self._hellos[i][1] <= seen)
                _check(handoff.cut._valid_ticket(route.poll) and route.poll not in self._ids
                       and len(self._ids) < 4096)
                self._ids.add(route.poll)
                if i in self._last:
                    _check(self._last[i].returned_at <= seen)
            self._pending.add((i, hello))
            return True

    def _end_reply(self, route, seen, flags, headers=None):
        with self._changed:
            now = self._now()
            scope, _ = self._binding
            i = route.lane
            if route.poll is None:
                _check(flags == () and self._hellos[i][0] == seen)
            else:
                _check(flags in (("0",), ("1",)))
                # Client.next() retains the ID on ambiguity. A later *new*
                # request on this same boot corroborates receipt of the prior
                # response. Its own busy flag may differ if an upload arrived.
                if i in self._last:
                    row = self._confirmed[i] = self._last[i]
                    # Poll IDs are unique for the entire attempt. Record the
                    # confirmation time and order, even on tied clock ticks.
                    proof = self._proof[i]
                    proof[row.poll] = (row, now, len(proof))
                self._last[i] = handoff.Intake(
                    route.generation, route.config_sha256, scope.completion.receipt_sha256,
                    i, route.boot, route.poll, self._hellos[i][0], seen, now, 204, flags)
            if self._round is not None and headers is not None:
                self._round.settle(route, headers)
            self._pending.remove((i, route.poll is None))
            self._changed.notify_all()

    def handler(self, base):
        """Set the returned class on a stopped server BEFORE serving any traffic."""
        with self._changed:
            _check(not self._attached and self._binding is None
                   and callable(getattr(base, "_lane_hello_reply", None)))
            self._attached = True
        observer = self

        class Observed(base):
            _marks = None

            def send_header(self, keyword, value):
                if self._marks is not None and keyword.lower() == lanes.BUSY.lower():
                    self._marks.append(value)
                    if self._codes == [(204, True)] and self._lane.poll is not None:
                        check = observer._offer(self._lane)
                        if check is not None:
                            super().send_header(delivery.CHECK, check)
                return super().send_header(keyword, value)

            def _send(self, code, obj=None, body=None, ctype="application/json", *, lane_busy=None):
                if self._marks is not None:
                    self._codes.append((code, obj is None and body is None))
                return super()._send(code, obj, body, ctype, lane_busy=lane_busy)

            @contextmanager
            def _observe_reply(self, *, hello=None):
                # Auth and generation checks have already succeeded. Invalid
                # observations veto only the switch; they never alter a reply.
                if observer._invalid.is_set() or observer._binding is None:
                    yield
                    return
                active = False
                try:
                    valid = (self.command == "GET" and self.path == "/v1/node/next"
                             if hello is None else self.command == "POST"
                             and self.path == "/v1/node/hello" and _empty(hello))
                    active = observer._begin_reply(self._lane, self._seen_at, valid)
                except Exception:
                    observer._fail()
                if not active:
                    yield
                    return
                self._codes, self._marks = [], []
                try:
                    yield
                    self.wfile.flush()
                except BaseException:
                    observer._fail()
                    raise
                else:
                    try:
                        _check(self._codes == ([(204, True)] if hello is None else [(200, False)]))
                        args = (self.headers,) if observer._round is not None else ()
                        observer._end_reply(self._lane, self._seen_at, tuple(self._marks), *args)
                    except Exception:
                        observer._fail()
                finally:
                    self._marks = None

            def _lane_hello_reply(self, node, body):
                with self._observe_reply(hello=body):
                    return super()._lane_hello_reply(node, body)

            def _lane_next(self, qs):
                with self._observe_reply():
                    return super()._lane_next(qs)

        return Observed

    def _offer(self, route):
        # Authenticated 204s only. No I/O or hardware verification
        # under this lock. A bad exchange vetoes only the transition.
        with self._changed:
            if self._round is not None and not self._invalid.is_set():
                try:
                    return self._round.offer(route, self._now())
                except Exception:
                    self._fail()

    def exchange(self, scope, fence, current, turn, until):
        """Carry bounded opaque evidence on ordinary traffic. Never poll a VM."""
        with self._changed:
            _check(self._binding == (scope, fence) and self._round is None)
            self._round = turn
        try:
            while True:
                _check(current() is True)
                with self._changed:
                    delay = until - self._now()
                    _check(delay > 0)
                    if turn.complete() and self.polls(scope, fence) is not None:
                        return
                    self._changed.wait(min(delay, 0.25))
        except BaseException:
            self._fail()
            raise
        finally:
            with self._changed:
                self._round = None

    def polls(self, scope, fence):
        """Fresh prior polls or None if still awaiting first evidence."""
        with self._changed:
            _check(self._binding == (scope, fence))
            now = self._now()
            if self._pending or len(self._confirmed) != 5:
                return None
            rows = tuple(self._confirmed[i] for i in range(5))
            handoff._intake(scope.request, scope.completion, rows, self._origin[0], now)
            return rows

    def wait(self, scope, fence, current):
        """Wait only for normal traffic and only inside the placement deadline."""
        while True:
            _check(current(scope, fence) is True)
            with self._changed:
                if self.polls(scope, fence) is not None:
                    return
                self._changed.wait(min(1, scope.ready_by - self._now()))

    def resolve(self, scope, fence, floor, wave):
        """Match the independent sample to confirmed polls, not a moving head.

        Each lane may have advanced while the verifier was reading. Never
        go behind the pre-read floor, cross a HELLO or count a poll only
        corroborated after the sample. The original receipt clocks stand.
        """
        _check(type(wave) is Wave and type(wave.workers) is tuple and len(wave.workers) == 5
               and type(wave.observed_at) in (int, float) and math.isfinite(wave.observed_at))
        with self._changed:
            _check(self._binding == (scope, fence) and not self._pending)
            now = self._now()
            rows = []
            for i, worker in enumerate(wave.workers):
                _check(type(worker) is Worker and type(worker.poll) is str
                       and handoff.cut._valid_ticket(worker.poll))
                proof = self._proof[i]
                _check(floor[i].poll in proof and worker.poll in proof)
                baseline, _, minimum = proof[floor[i].poll]
                row, confirmed_at, order = proof[worker.poll]
                _check(baseline == floor[i] and order >= minimum and confirmed_at <= wave.observed_at)
                rows.append(row)
            rows = tuple(rows)
            handoff._intake(scope.request, scope.completion, rows, self._origin[0], now)
            return rows

    def matches(self, scope, fence, rows):
        """Local veto for the final transaction. Never wait for external I/O."""
        if not self._changed.acquire(blocking=False):
            return False
        try:
            _check(self._binding == (scope, fence) and not self._pending)
            seen = handoff._intake(scope.request, scope.completion, rows,
                                   self._origin[0], self._now())
            return all(self._hellos[i][0] == stamp and self._proof[i][rows[i].poll][0] == rows[i]
                       for i, stamp in enumerate(seen))
        except Exception:
            return False
        finally:
            self._changed.release()


class Worker(NamedTuple):
    """One reduced observation from the independent verifier, not a worker POST."""
    lane: int
    boot: str
    zone: str
    instance: str
    operation: str
    image: str
    contract: str
    poll: str
    busy: str
    ready: bool
    empty: bool
    attested: bool
    gpu_checked: bool


class Wave(NamedTuple):
    """One fresh, ordered read. No raw attestation, headers or machine addresses."""
    scope_sha256: str
    observed_at: float
    expires_at: float
    workers: tuple[Worker, ...]


def wave_id(scope, fence):
    """Bind the independently enrolled scope, including plan, receipt and expiry."""
    return lanes.digest(dict(schema="enable-intake/v1", scope=scope._asdict(), fence=fence))


def _match(wave, scope, fence, identities, rows, began, now):
    """Compare to *separately sourced* verifier facts. This does not attest VMs."""
    _check(type(wave) is Wave and type(wave.scope_sha256) is str
           and wave.scope_sha256 == wave_id(scope, fence))
    _check(all(type(t) in (int, float) and math.isfinite(t)
               for t in (wave.observed_at, wave.expires_at)))
    _check(began <= wave.observed_at <= now < wave.expires_at
           <= min(scope.ready_by, wave.observed_at + 30))
    _check(type(wave.workers) is tuple and len(wave.workers) == len(rows) == len(identities) == 5)
    for i, (worker, identity, row) in enumerate(zip(wave.workers, identities, rows, strict=True)):
        _check(type(worker) is Worker and type(worker.lane) is int and worker.lane == i)
        _check(all(type(item) is str for item in worker[1:9]))
        _check((worker.boot, worker.instance, worker.operation) == identity
               and worker.zone == scope.request.zones[i] and worker.image == handoff.DIGEST
               and worker.contract == enable_once.CONTRACT)
        _check(row.lane == i and worker.boot == row.boot and worker.poll == row.poll
               and row.busy_headers == (worker.busy,) and row.status == 204
               and row.returned_at <= wave.observed_at)
        _check(worker.ready is True and worker.empty is True and worker.attested is True
               and worker.gpu_checked is True)


class IntakeAuthority:
    """Add intake checks to the independently authorized wave, never grant it.

    The existing authority confirms readiness and continuing consent through
    commit. The bounded read_wave() must independently verify the five physical
    bindings, empty inventories, current contracts, and delivered replies.
    It receives no answers to echo. Hub data alone cannot do this.
    """

    def __init__(self, authority, observation, *, read_wave, reviewer=None):
        from tools.enable_delivery_review import Reviewer
        _check(type(observation) is Observation and callable(read_wave))
        if reviewer is None and type(read_wave) is Reviewer:
            reviewer = read_wave
        _check(reviewer is None or type(reviewer) is Reviewer)
        self._reviewer = reviewer
        self._authority = authority
        self._observation = observation
        self._read_wave = read_wave
        self._reserved = self._identities = self._reviewed = None

    def __getattr__(self, name):
        return getattr(self._authority, name)

    def reserve_wave(self, scope):
        _check(self._reserved is None)
        self._reserved = False  # Uncertain response consumes this instance.
        fence = self._authority.reserve_wave(scope)
        self._observation.begin(scope, fence)
        self._reserved = scope, fence
        return fence

    def ready(self, scope, fence, identities):
        _check(self._reserved == (scope, fence) and self._identities is None)
        boots = handoff._validate(scope.request)["boots"]
        _check(type(identities) is tuple and len(identities) == 5)
        for i, row in enumerate(identities):
            _check(type(row) is tuple and len(row) == 3 and row[0] == boots[i])
            _check(all(type(x) is str and place.vm._enable_id(x) for x in row[1:]))
        _check(all(len({row[j] for row in identities}) == 5 for j in (1, 2)))
        _check(self._authority.ready(scope, fence, identities) is True)
        self._observation.wait(scope, fence, self._authority.current)
        if self._reviewer is not None:
            self._reviewer.bind(self._observation, scope, fence, identities, self._authority.current)
        self._identities = identities
        return True

    def initial_inventories(self, request, completion):
        self._reviewed = None
        scope, fence = self._reserved
        _check(self._identities is not None and scope.request == request
               and scope.completion == completion and self._authority.current(scope, fence) is True)
        floor = self._observation.polls(scope, fence)
        _check(floor is not None)
        began = time.time()
        checked = int(began)
        try:
            wave = self._read_wave()
            returned = time.time()
            rows = self._observation.resolve(scope, fence, floor, wave)
            _match(wave, scope, fence, self._identities, rows, began, returned)
        except Exception:
            raise ValueError("Enable worker verification unconfirmed. Keep assignments held.") from None
        until = min(checked + 30, wave.expires_at)
        _check(self._authority.current(scope, fence) is True
               and self._observation.matches(scope, fence, rows)
               and wave.observed_at <= time.time() < until)
        self._reviewed = rows, wave.observed_at, until
        return dict(checked_at=checked, manifest_sha256=request.manifest_sha256,
                    receipt_sha256=completion.receipt_sha256,
                    lanes=[dict(lane=row.lane, boot=row.boot, empty=True,
                                contract={e.TASK: enable_once.CONTRACT}) for row in rows])

    def initial_polls(self, request, completion):
        _check(self.still_authorized(request, completion, "ready"))
        rows, _, until = self._reviewed
        return tuple(row._replace(valid_until=until) for row in rows)

    def still_authorized(self, request, completion, phase):
        if self._reviewer is not None and not self._reviewer.live():
            return False
        if self._authority.still_authorized(request, completion, phase) is not True:
            return False
        if phase != "ready":
            return True
        if self._reviewed is None:
            return False
        rows, checked, until = self._reviewed
        scope, fence = self._reserved
        return (scope.request == request and scope.completion == completion
                and self._observation.matches(scope, fence, rows)
                and checked <= time.time() < until)
