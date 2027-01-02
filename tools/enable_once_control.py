"""Enable-side observation for enable_once_flow.wait_once. Not a grant or a client.

Only a Reading crosses from the reviewer to the watch. The Cloud Run v2
resources corroborate execution, not the task's runtime environment.
owner_job must independently check that environment and publish its decision.
"""
import math
from threading import Event, Lock
import time

from deploy.confidential.enable import approve as kit, invocation, owner_job
from tools import enable_once_flow as flow


_STOP = "Enable observation unconfirmed. Preserve the hold and reconcile; never replay."
_AGE = 15


def _require(ok):
    if not ok:
        raise ValueError(_STOP)


def _scope(window):
    _require(type(window) is flow.Window and len(window) == len(flow.Window._fields)
             and type(window.earliest) is int
             and type(window.enrollment_expires_at) is int
             and owner_job._hash(window.policy_sha256) and owner_job._hash(window.clearance_sha256)
             and window.policy_sha256 != window.clearance_sha256)


def _clocks():
    wall, tick = time.time(), time.monotonic()
    _require(all(type(v) in (int, float) and math.isfinite(v) for v in (wall, tick)))
    return wall, tick


class Control:
    """One non-resumable, serial observation window under a separate reservation.

    Supply independently enrolled window and policy, never mailbox-derived.
    get(relative_path) must perform a bounded authenticated full v2 GET at a
    fixed trusted endpoint, returning a fresh decoded dict, not a projection.
    Reject redirects, duplicate keys, cached data and ambiguous replies there.
    authorize(window) must independently confirm the exact enrollment, clearance,
    continuing consent, exclusive reservation and veto status on every check.
    Neither callback retries. Recreating this object cannot recover a lost watch.
    """

    def __init__(self, window, policy, *, get, authorize):
        try:
            _scope(window)
            self._wall, self._tick = _clocks()
            invocation._policy(policy, int(self._wall))
            raw = kit.canonical(policy)
            self._until = owner_job.invite_until(policy)
            self._deadline = self._until + owner_job._STARTUP
            _require(callable(get) and callable(authorize) and len(raw) <= 4096
                     and window.policy_sha256 == kit.sha(raw)
                     and window.enrollment_expires_at == policy["expires_at"]
                     and policy["not_before"] <= window.earliest <= self._wall
                     and int(self._wall) + 3600 <= self._until
                     and self._deadline <= self._wall + invocation.TTL)
            self._window, self._policy, self._raw = window, policy, raw
            self._get, self._authorize = get, authorize
            self._lock, self._stopped = Lock(), Event()
            self._previous, self._elapsed, self._anchor = self._wall, 0, self._wall
            self._stamp = self._template = self._identity = self._path = None
            self._running = self._parent_running = False
            self._generation_seen = self._task_running = False
            return
        except Exception:
            pass
        raise ValueError(_STOP)

    def _clock(self):
        wall, tick = _clocks()
        age = tick - self._tick
        _require(not self._stopped.is_set() and self._previous <= wall and self._elapsed <= age
                 and abs(wall - self._wall - age) < 3
                 and max(wall, self._wall + age) < min(self._anchor + _AGE, self._deadline)
                 and kit.canonical(self._policy) == self._raw)
        self._previous, self._elapsed = wall, age
        return int(wall)

    def _guard(self):
        self._clock()
        _require(self._authorize(self._window) is True)
        self._clock()

    def _read(self, path):
        self._clock()
        value = self._get(path)
        received = self._clock()
        _require(type(value) is dict)
        raw = kit.canonical(value)
        _require(len(raw) <= 65536)
        # Freeze each reply before invoking another callback.
        snapshot = owner_job._doc(raw)
        _require(snapshot == value)
        self._guard()
        return snapshot, received

    def _observe(self, policy, job, stamp):
        template = kit.canonical(invocation._job(policy, job, stamp))
        if self._template is None:
            invocation.validate_pending(policy, job, now=stamp)
            self._template = template
            return None
        _require(template == self._template)
        if "latestCreatedExecution" not in job:
            _require(self._identity is None)
            invocation.validate_pending(policy, job, now=stamp)
            return None

        _require(invocation._count(job.get("executionCount"), 1))
        path = invocation.control_path(job)
        _require(self._path is None or self._path == path)
        execution, _ = self._read(path)
        call, live = invocation.observe_control(policy, job, execution, now=stamp)
        _require(call.issued_at <= self._until)
        if self._identity is None:
            _require(self._stamp <= call.issued_at)
            self._identity, self._path = call, path
            self._deadline = min(self._deadline, call.issued_at + owner_job._STARTUP)
        _require(call == self._identity)
        seen = execution.get("observedGeneration") == "1"
        active = execution.get("runningCount") == 1
        _require((seen or not self._generation_seen) and (active or not self._task_running))
        self._generation_seen, self._task_running = seen, active

        # Check the parent again to catch replacement while reading the child.
        after, _ = self._read(invocation.job_path())
        confirmed, final_live = invocation.observe_control(policy, after, execution, now=stamp)
        _require(confirmed == call
                 and kit.canonical(invocation._job(policy, after, stamp)) == self._template)
        for record in (job, after):
            running = record["latestCreatedExecution"]["completionStatus"] == "EXECUTION_RUNNING"
            _require(running or not self._parent_running)
            self._parent_running = running
        self._clock()
        # PENDING -> RUNNING within one sample only pins identity. A fresh
        # sample needs both parent observations and positive execution state.
        if live is False or final_live is False:
            _require(not self._running)
            return None
        _require(live is True and final_live is True)
        self._running = True
        self._deadline = call.issued_at + invocation.TTL
        return call

    def __call__(self, window):
        if not self._lock.acquire(blocking=False):
            self._stopped.set()
            raise ValueError(_STOP)
        completed = False
        try:
            _scope(window)
            _require(window == self._window)
            # The job can be created while GET is in flight. Date it at the
            # first reply, but count the freshness budget from before any I/O.
            began = self._clock()
            self._guard()
            job, stamp = self._read(invocation.job_path())
            call = self._observe(owner_job._doc(self._raw), job, stamp)
            self._clock()
            self._anchor, self._stamp = began, stamp
            result = flow.Reading(window, stamp, call)
            completed = True
            return result
        except Exception:
            pass
        finally:
            if not completed:
                self._stopped.set()
            self._lock.release()
        # Do not chain a private API response or authorization exception.
        raise ValueError(_STOP)
