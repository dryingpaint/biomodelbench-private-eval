"""Serve the ordinary Hub and supervise one separately authorized Enable handoff.

Only the in-process operator has the object below. There is no control URL,
environment toggle, implicit enrollment, background retry or startup drain.
All hardware, identity, cost and change authorities stay external.
"""
from contextlib import contextmanager, ExitStack
from http.server import ThreadingHTTPServer
import json
import os
from pathlib import Path
import threading
import time
from types import SimpleNamespace

from bmb_eval import enable_lanes, hub
from tools import enable_compute_wave as compute
from tools import enable_cutover as cutover, enable_handoff as handoff
from tools.enable_delivery_review import Reviewer
from tools import enable_intake as intake, enable_once_flow as flow, enable_relay as relay

_ATTEMPT = "enable_supervised_hub:v1"
_STOP = "Enable supervision unconfirmed. Preserve all records and holds; reconcile before any action."
_US = ("us-central1-a", "us-east5-a")


def _require(ok):
    if not ok:
        raise ValueError(_STOP)


def _roots(stack, inbox, outbox):
    paths = Path(inbox), Path(outbox)
    held = [(path, stack.enter_context(relay._directory(path))) for path in paths]
    a, b = paths
    _require(a != b and a not in b.parents and b not in a.parents and not a.samefile(b))

    def current(*, empty=False):
        for path, fd in held:
            relay._same(path, fd)
            if empty:
                _require(not os.listdir(fd))

    current(empty=True)
    return a, b, current


class SupervisedHub:
    """Owned by one staffed Hub, not by a request thread or a second process.

    serve() runs the normal blocking loop. A separate trusted operator thread
    may call watch_once after wait_serving. Nothing is armed by serving alone.
    """

    def __init__(self, store):
        self._store = store
        self._pid = os.getpid()
        self._online = threading.Event()
        self._closed = threading.Event()
        self._started = threading.Lock()
        self._attempted = threading.Lock()
        self._observation = intake.Observation()

    def _server(self, address, base):
        service = self

        class ObservedServer(ThreadingHTTPServer):
            def service_actions(self):
                super().service_actions()
                service._tick = time.monotonic()
                service._online.set()

            def shutdown(self):
                service._closed.set()
                super().shutdown()

        return ObservedServer(address, self._observation.handler(base))

    def serve(self, *, host, port, public_url, bucket, max_bundle_gb, launch_sealed):
        _require(os.getpid() == self._pid and self._started.acquire(blocking=False))
        self._server_thread = threading.get_ident()
        try:
            hub.serve(self._store, host=host, port=port, public_url=public_url, bucket=bucket,
                      max_bundle_gb=max_bundle_gb, launch_sealed=launch_sealed,
                      server_factory=self._server)
        finally:
            self._closed.set()
            self._observation.close()

    def _live(self):
        if os.getpid() != self._pid or not self._online.is_set():
            return False
        tick = self._tick  # service_actions may publish a later tick at any instant.
        return (threading.get_ident() != self._server_thread and 0 <= time.monotonic() - tick < 5
                and not self._closed.is_set())

    def wait_serving(self, timeout=5):
        """Server availability only. This is NOT a standby signal."""
        return self._online.wait(timeout) and self._live()

    def watch_once(self, *, window, mail, control, change, retirement, authority, transport,
                   inbox, outbox, read_wave, supervisor, zones):
        """Run on the operator thread. No exception may restart this attempt.

        supervisor.consume(window, zones) independently qualifies and durably
        claims this single watch across processes, deployments and restores.
        supervisor.current is a continuously maintained, nonblocking local
        veto for exactly that reservation, including all route freezes.
        supervisor.standby(window, cutoff) acknowledges a local signal only;
        the independent reviewer still owns the one-use invitation.
        """
        _require(self._live() and self._attempted.acquire(blocking=False))
        reviewer = read_wave if type(read_wave) is Reviewer else None
        stack = ExitStack()
        try:
            _require(type(window) is flow.Window and type(mail) is flow.ReleaseMail
                     and mail._role == "bmb")
            flow._Watch(window, control)  # Validate timing before consuming a durable slot.
            _require(type(zones) is tuple and len(zones) == 5
                     and all(type(z) is str and z in _US for z in zones))
            _require(all(callable(fn) for fn in (control, retirement, read_wave,
                         supervisor.consume, supervisor.current, supervisor.standby)))
            incoming, outgoing, directories = _roots(stack, inbox, outbox)

            def check():
                _require(self._live() and supervisor.current(window, zones) is True and self._live())
                _require(reviewer is None or reviewer.live())

            def marker(db):
                _require(db.execute("SELECT value FROM settings WHERE key=?",
                                    (_ATTEMPT,)).fetchone() == (commitment,))

            def durable():
                directories()
                with self._store._conn() as db:
                    marker(db)

            def guarded(fn, *, external=False):
                _require(callable(fn))

                def call(*args, **kwargs):
                    check()
                    if external:
                        durable()
                        check()
                    value = fn(*args, **kwargs)
                    if external:
                        durable()
                    check()
                    return value
                return call

            def bind(obj, names, *, local=""):
                methods = {n: guarded(getattr(obj, n), external=True) for n in names.split()}
                methods.update({n: guarded(getattr(obj, n)) for n in local.split()})
                return SimpleNamespace(**methods)

            # Resolve all methods BEFORE entering standby. In particular, never
            # fall back to Hub-side guesses for poll delivery or GPU identity.
            owner = bind(change, "reserve retired frozen_plan review bind", local="current")
            if reviewer is not None:
                freeze = owner.frozen_plan

                def frozen(raw, binding, ticket):
                    # Never edit the provider's immutable plan. Reject a
                    # different receiver BEFORE review, transfer or placement.
                    config = freeze(raw, binding, ticket)
                    reviewer.confirm(ticket, enable_lanes._loads(config))
                    return config

                owner.frozen_plan = frozen
            channel = bind(transport, "inventory observe wave_snapshot insert_wave")
            auth = bind(authority, "verify_current reserve_wave ready approve_export",
                        local="monitoring authenticate still_authorized approved_zones current wave_approved")
            placement = type(transport) is compute.ComputeWave
            if placement:
                consent = None

                def current(scope, fence):
                    return (consent is not None and consent[2] == scope.request.ticket
                            and owner.current(*consent[:2]) is True
                            and auth.current(scope, fence) is True
                            and auth.wave_approved(scope.request) is True
                            and auth.still_authorized(scope.request, scope.completion, "placement") is True)

                transport._attach(self._store, reviewer, current, marker)
                transport._prepared()
                retired = owner.retired

                def retired_with_coverage(raw, binding, ticket):
                    nonlocal consent
                    _require(consent is None and retired(raw, binding, ticket) is True)
                    transport._prepared()
                    consent = (raw, binding, ticket)
                    return True

                owner.retired = retired_with_coverage
            original_review = owner.review

            def review(*args):
                directories(empty=True)
                records, proposed = original_review(*args)
                directories()
                _require(handoff._zones(proposed) == zones)
                return records, zones

            owner.review = review
            intake_auth = intake.IntakeAuthority(auth, self._observation, reviewer=reviewer,
                                                 read_wave=guarded(read_wave, external=True))

            def verify(db):
                cutover._unused(db)
                return cutover._legacy(db, flow.time.time())

            # Local restart guard, not a replacement for the independent claim.
            # This never touches a queue, a release setting or a worker hold.
            with self._store.tx() as db:
                predecessor = verify(db)
                commitment = json.dumps(enable_lanes.digest(dict(
                    window=window._asdict(), zones=zones, image=handoff.DIGEST,
                    proof=handoff.PROOF, predecessor=predecessor)))
                _require(self._live() and db.execute(
                    "INSERT OR IGNORE INTO settings VALUES (?,?)", (_ATTEMPT, commitment)
                ).rowcount == 1)
            _require(self._live() and supervisor.consume(window, zones) is True)
            check()

            @contextmanager
            def transaction():
                # This view is private to this attempt. Leave the Hub's HTTP
                # traffic and every unrelated worker on the original store.
                with self._store.tx() as db:
                    check()
                    marker(db)
                    yield db
                    marker(db)
                    check()

            store = SimpleNamespace(state=self._store.state, _conn=self._store._conn,
                                    tx=transaction, setting=self._store.setting, q=self._store.q)

            def guard_snapshot(db, raw, binding):
                # Both before reserving and in the very transaction that
                # pauses claims. Only local checks under the writer lock.
                check()
                marker(db)
                directories(empty=True)
                if placement:
                    transport._prepared()
                return binding == cutover._bound(raw, predecessor)

            def check_standby():
                check()
                if placement:
                    transport._prepared()
                with self._store._conn() as db:
                    db.execute("BEGIN")
                    try:
                        _require(verify(db) == predecessor)
                        marker(db)
                    finally:
                        db.execute("ROLLBACK")
                directories(empty=True)
                check()
                return True

            return flow.wait_once(
                store, window=window, mail=mail, control=guarded(control, external=True),
                change=owner, retirement=guarded(retirement, external=True), authority=intake_auth,
                transport=channel, inbox=incoming, outbox=outgoing,
                on_standby=guarded(supervisor.standby, external=True), check_standby=check_standby,
                guard_snapshot=guard_snapshot)
        except Exception:
            raise ValueError(_STOP) from None
        finally:
            self._observation.close()  # Ordinary requests continue after either outcome.
            if reviewer is not None:
                reviewer.close()
            stack.close()
