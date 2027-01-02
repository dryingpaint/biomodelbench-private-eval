"""Enable's independent reviewer. Not a grant, listener, job, or GCS client.

The reviewer supplies a dedicated ReleaseMail, independently verified pins and
bounded, authenticated callbacks under a durable exclusive reservation. The
callbacks must check continuing authority, including pending revocation; do
not derive approvals from the handoff or any BMB-supplied packet. IAM, job
identity, reviewer independence and the reservation live outside this module.
No retries or resumption. On uncertainty preserve all records and reconcile.
"""
from threading import Lock
import time
from typing import NamedTuple
from weakref import WeakSet

from deploy.confidential.enable import approve as kit, invocation, once, owner_job, request, start
from deploy.confidential.enable.release_mail import ReleaseMail


_STOP = "Enable reviewer unconfirmed. Preserve records and reconcile; never replay."
_POLICY = "reviewer/policy.json"
_READY = "reviewer/ready.json"
_LEASE = "reviewer/lease.json"
_APPROVAL = "owner/approval.json"
_WITHDRAWN = "reviewer/withdrawn.json"
_AGE = 15
_PREFLIGHT = 120
_EXECUTED = ("owner/bound.json", "owner/created.json", "owner/started.json", "owner/completion.json")
# Local tripwires only. A different process/client must consult the same
# independent durable authority, including a locally pending withdrawal.
_gate = Lock()
_windows = WeakSet()
_vetoed = WeakSet()


def _require(ok):
    if not ok:
        raise ValueError(_STOP)


def _reviewer(mail):
    _require(type(mail) is ReleaseMail and type(mail._role) is str and mail._role == "reviewer")
    with _gate:
        _require(mail._client not in _vetoed)


def _active(mail):
    _reviewer(mail)
    owner_job._active(mail)
    _reviewer(mail)


def _enroll(mail, policy, clearance, now):
    _reviewer(mail)
    invocation._policy(policy, now)
    _require(owner_job._hash(clearance))
    raw = kit.canonical(policy)
    _require(len(raw) <= 4096 and kit.sha(raw) != clearance)
    return raw


def stage(mail, policy, clearance_sha256, *, pending, metadata_get, authorize):
    """Register once. Return the invitation only after independent rechecks.

    pending() must GET the complete, current v2 job directly. metadata_get
    must read fresh Enable-side metadata, including soft-deleted history.
    No saved state or data is fetched at this step. authorize(policy
    digest, clearance digest) must check the exact private enrollment and
    independent preflight clearance, exclusive reservation and continuing
    approval, not merely validate digest syntax. Both are called repeatedly.
    """
    try:
        clock = owner_job._Clock()
        began = clock.now()
        raw = _enroll(mail, policy, clearance_sha256, began)
        digest = kit.sha(raw)

        # A complete empty-mail survey is several dozen RPCs. Its overall
        # budget is not the lifetime of any authorization decision.
        def now():
            at = clock.now()
            _require(at < began + _PREFLIGHT and clock.elapsed < _PREFLIGHT
                     and at + 3600 <= owner_job.invite_until(policy))
            return at

        def current(previous=None):
            checked = now()
            _reviewer(mail)
            _require(authorize(digest, clearance_sha256) is True)
            _active(mail)
            _require(kit.canonical(policy) == raw and now() < checked + _AGE)
            _require(previous is None or now() < previous + _AGE)
            return checked

        def fresh():
            job = pending()
            invocation.validate_pending(owner_job._doc(raw), job, now=now())
            return kit.canonical(job)

        stamp = current()
        for name in (_POLICY, _READY, _LEASE, _APPROVAL, *_EXECUTED, "bmb/lease.json",
                     "bmb/ack.json", *("bmb/" + k for k in start.DATA)):
            _require(mail.read(name, optional=True) is None)
            if now() >= stamp + _AGE // 2:
                stamp = current(stamp)
        job = fresh()
        _require(owner_job.cloud_observe.initial(metadata_get) is True)
        stamp = current(stamp)
        _require(mail.create(_POLICY, raw) is True)
        _require(fresh() == job and mail.read(_POLICY) == raw)
        stamp = current(stamp)
        ready = kit.canonical(dict(
            schema="enable-job-ready/v1", policy_sha256=digest, project=kit.PROJECT,
            job=invocation.JOB, from_digest=kit.OLD, digest=request.DIGEST,
            source=request.SOURCE, proof=request.PROOF, package=kit.V7, slots=5,
            clearance_sha256=clearance_sha256, checked_at=now(),
            expires_at=owner_job._doc(raw)["expires_at"]))
        owner_job._prepared(raw, ready, now())
        _require(mail.create(_READY, ready) is True)
        _require(mail.read(_POLICY) == raw and mail.read(_READY) == ready)
        stamp = current(stamp)
        _require(fresh() == job)
        _require(now() < stamp + _AGE)
        command = owner_job.invitation(mail, owner_job._doc(job), now=now())
        stamp = current(stamp)
        _require(owner_job.cloud_observe.initial(metadata_get) is True)
        _require(fresh() == job)
        current(stamp)
        invocation.validate_pending(owner_job._doc(raw), owner_job._doc(job), now=now())
        return command
    except Exception:
        raise ValueError(_STOP) from None


class Binding(NamedTuple):
    policy_sha256: str
    clearance_sha256: str
    generation: str
    review_sha256: str
    seed_sha256: str
    approval_sha256: str
    issued_at: int
    expires_at: int


class Window:
    """One non-resumable reviewer window; call pulse() serially well within 15s.

    Supply trusted decision bytes and review fields independently. Each
    authorize(binding) must compare *every* field against the independent
    approval and fresh execution, enrollment, freeze and reservation evidence.
    A missing or expired pulse is not authorization to start another window.
    """

    def __init__(self, mail, policy, clearance_sha256, raw, *, generation, review_sha256,
                 seed_sha256, issued_at, expires_at, authorize):
        try:
            self._clock = owner_job._Clock()
            self._last = now = self._clock.now()
            self._policy = _enroll(mail, policy, clearance_sha256, now)
            event = once.parse(raw)
            _require(callable(authorize)
                     and kit.matches(generation, r"[0-9a-f]{32}") and generation != "0" * 32
                     and owner_job._hash(review_sha256) and owner_job._hash(seed_sha256)
                     and type(issued_at) is int and type(expires_at) is int
                     and event["issued_at"] <= issued_at <= now < expires_at
                     <= min(event["expires_at"], issued_at + 3600)
                     and event["expires_at"] <= policy["expires_at"])
            self._binding = Binding(kit.sha(self._policy), clearance_sha256, generation,
                                    review_sha256, seed_sha256, kit.sha(raw), issued_at, expires_at)
            _require(len(set((self._binding.policy_sha256, clearance_sha256, review_sha256,
                              seed_sha256, self._binding.approval_sha256))) == 5)
            self._mail, self._raw, self._authorize = mail, raw, authorize
            self._start_by = min(issued_at + 900 - 180, expires_at - 180,
                                 event["expires_at"] - 3600)
            _require(now < self._start_by)
            self._ready = mail.read(_READY)
            ready = owner_job._doc(self._ready)
            _require(ready["clearance_sha256"] == clearance_sha256
                     and ready["checked_at"] <= event["issued_at"])
            owner_job._prepared(self._policy, self._ready, now)
            self._prior = None
            self._lock = Lock()
            self._failed = False
            self._current(None)
            with _gate:
                _require(mail._client not in _windows and mail._client not in _vetoed)
                _windows.add(mail._client)
        except Exception:
            raise ValueError(_STOP) from None

    def _now(self):
        now = self._clock.now()
        _require(self._last <= now < min(self._last + _AGE, self._binding.expires_at,
                                         self._binding.issued_at + 900))
        return now

    def _current(self, expected):
        self._now()
        mail = self._mail
        _reviewer(mail)
        if expected is None:
            _require(self._now() < self._start_by)
            for name in _EXECUTED:
                _require(mail.read(name, optional=True) is None)
        _require(mail.read(_POLICY) == self._policy and mail.read(_READY) == self._ready
                 and mail.read(_APPROVAL) == self._raw
                 and mail.read(_LEASE, optional=True) == expected)
        _require(self._authorize(self._binding) is True)
        _active(mail)
        self._now()
        if expected is None:
            _require(self._now() < self._start_by)

    def _publish(self):
        self._current(self._prior)
        # Date the completed inspection, not its start. The previous
        # sample still has to be valid through the conditional write
        # AND live readback. Never use a late reply to bridge a gap.
        at = self._now()
        b = self._binding
        lease = kit.canonical(dict(
            schema="enable-independent-window/v1", checked_at=at,
            generation=b.generation, review_sha256=b.review_sha256,
            expires_at=b.expires_at, approval_sha256=b.approval_sha256,
            seed_sha256=b.seed_sha256))
        _require(self._mail.pulse(_LEASE, lease) is True)
        self._now()
        self._last, self._prior = at, lease
        self._current(lease)

    def pulse(self):
        """Write exactly one fresh lease; a failed check permanently stops this writer."""
        _require(self._lock.acquire(blocking=False))
        try:
            _require(not self._failed)
            self._failed = True
            self._publish()
            self._failed = False
            return True
        except Exception:
            raise ValueError(_STOP) from None
        finally:
            self._lock.release()

    def maintain(self, *, ready, delivered):
        """Synchronous independent supervisor for a single reviewed delivery.

        ready(binding) signals the first live lease to the change authority.
        delivered(binding, digest) independently confirms the original durable
        receipt and veto state; the mailbox ACK alone is not sufficient. Both
        callbacks must be bounded. This is never placement authorization.
        """
        _require(self._lock.acquire(blocking=False))
        try:
            _require(not self._failed and self._prior is None)
            self._failed = True
            b, mail = self._binding, self._mail
            limit = min(b.issued_at + 900, b.expires_at)
            _require(callable(ready) and callable(delivered)
                     and mail.read("bmb/ack.json", optional=True) is None)
            self._publish()
            first = self._last
            _require(ready(b) is True)
            for _ in range(900):
                _require(self._now() < limit)
                _active(mail)
                ack = mail.read("bmb/ack.json", optional=True)
                if ack is not None:
                    receipt = mail.read("owner/completion.json")
                    digest = kit.sha(receipt)
                    doc = owner_job._doc(receipt)
                    _require(doc.keys() == {"schema", "generation", "review_sha256", "image_digest",
                                            "verified_at", "hub_fingerprint", "manifest_sha256", "object_generation"}
                             and owner_job._hash(doc["hub_fingerprint"]) and owner_job._hash(doc["manifest_sha256"])
                             and kit.generation(doc["object_generation"])
                             and doc["generation"] == b.generation and doc["review_sha256"] == b.review_sha256
                             and doc["schema"] == "enable-owner-swap/v1" and doc["image_digest"] == request.DIGEST
                             and type(doc["verified_at"]) is int and first <= doc["verified_at"] <= self._now())
                    limit = min(limit, doc["verified_at"] + 30)
                    _require(self._now() < limit and ack == kit.canonical(dict(
                        schema="enable-owner-delivered/v1", generation=b.generation,
                        review_sha256=b.review_sha256, receipt_sha256=digest)))
                    _require(delivered(b, digest) is True)
                    _active(mail)
                    _require(self._now() < limit)
                    return digest
                if self._now() >= self._last + 4:
                    self._publish()
                time.sleep(1)
            raise ValueError(_STOP)
        except Exception:
            raise ValueError(_STOP) from None
        finally:
            self._lock.release()


def withdraw(mail, *, veto):
    """Stop first, publish once. Not a replay or a new permission.

    veto() MUST durably fence this release at the independent authority,
    including all local monitors and pending grants, and confirm with literal
    True. Never clear that veto, including on a failed or ambiguous write.
    The authority must allow just this one publication attempt. A prior lease
    fault poisons that mail writer, so use a separate withdrawal-only instance
    over the already authenticated independent client. No retry on any error.
    """
    try:
        _reviewer(mail)
        with _gate:
            _require(mail._client not in _vetoed)
            _vetoed.add(mail._client)
        _require(veto() is True)
        separate = ReleaseMail(mail._client, "reviewer")
        _require(separate.read(_WITHDRAWN, optional=True) is None)
        _require(separate.create(_WITHDRAWN, kit.canonical(dict(schema="enable-withdrawn/v1")))
                 is True)
        return True
    except Exception:
        raise ValueError(_STOP) from None
