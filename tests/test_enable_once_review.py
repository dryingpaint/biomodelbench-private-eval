"""One immutable, synthetic enrollment and in-memory transport. No cloud calls."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import test_enable_cloud_observe as metadata

evidence, record, api = metadata.evidence, metadata.record, metadata.api

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from deploy.confidential.enable import approve as kit, invocation, once, owner_job, request
    from deploy.confidential.enable.release_mail import ReleaseMail
    from tools import enable_once_review as review
    from test_enable_invocation import NOW, pending, sample
    from test_enable_release_mail import Memory


POLICY, READY = "reviewer/policy.json", "reviewer/ready.json"
LEASE, VETO = "reviewer/lease.json", "reviewer/withdrawn.json"
APPROVAL, CLEAR = "owner/approval.json", "c" * 64


class Trial:
    def __init__(self):
        self.store = Memory()
        self.mail = ReleaseMail(self.store, "reviewer")
        self.at, self.skew = NOW, 0
        self.p, job, execution, env = sample()
        self.job = pending(job)
        self.digest = kit.sha(kit.canonical(self.p))
        invocation_id = invocation.verify(self.p, job, execution, env, now=NOW)
        self.raw = once.encode(invocation_id.binding_sha256, NOW)
        self.pending = Mock(return_value=self.job)
        self.authorize = Mock(side_effect=lambda p, c: (p, c) == (self.digest, CLEAR))
        self.expected = review.Binding(self.digest, CLEAR, "a" * 32, "d" * 64, "e" * 64,
                                       kit.sha(self.raw), NOW, NOW + 3600)
        self.active = True
        self.check = Mock(side_effect=lambda b: self.active and b == self.expected)

    def stage(self):
        return review.stage(self.mail, self.p, CLEAR, pending=self.pending,
                            metadata_get=self.metadata_get, authorize=self.authorize)

    def approve(self):
        self.stage()
        ReleaseMail(self.store, "owner").create(APPROVAL, self.raw)

    def window(self, **changes):
        args = dict(mail=self.mail, policy=self.p, clearance_sha256=CLEAR, raw=self.raw,
                    generation="a" * 32, review_sha256="d" * 64, seed_sha256="e" * 64,
                    issued_at=NOW, expires_at=NOW + 3600, authorize=self.check)
        return review.Window(**(args | changes))


@pytest.fixture
def t(monkeypatch, api):  # noqa: F811
    trial = Trial()
    del api.rows["history"]["items"]
    trial.metadata_get = api.get
    monkeypatch.setattr(owner_job, "time", SimpleNamespace(
        time=lambda: trial.at + trial.skew, monotonic=lambda: trial.at - NOW))
    return trial


def refused(fn, *args, **kwargs):
    with pytest.raises(ValueError) as error:
        fn(*args, **kwargs)
    assert str(error.value) == review._STOP
    assert error.value.__suppress_context__ or error.value.__context__ is None


@pytest.mark.parametrize("phase", ["early", "late"])
def test_no_invitation_without_confirmed_soft_deleted_history(t, phase):
    get = t.metadata_get

    def observe(url, params):
        if "softDeleted" in params and (phase == "early" or READY in t.store.items):
            raise ValueError("history not available")
        return get(url, params)

    t.metadata_get = observe
    refused(t.stage)
    assert t.store.writes == ([] if phase == "early" else [(POLICY, 0), (READY, 0)])


def test_exact_invitation_once_and_private_enrollment(t, capsys):
    assert t.stage() == invocation.command(t.p, t.job, now=NOW)
    assert t.pending.call_count >= 2 and t.authorize.call_count >= 2
    assert t.store.writes == [(POLICY, 0), (READY, 0)]
    raw, ready = t.mail.read(POLICY), t.mail.read(READY)
    assert raw == kit.canonical(t.p)
    assert ready == kit.canonical(dict(
        schema="enable-job-ready/v1", policy_sha256=kit.sha(raw), project=kit.PROJECT,
        job=invocation.JOB, from_digest=kit.OLD, digest=request.DIGEST, source=request.SOURCE,
        proof=request.PROOF, package=kit.V7, slots=5, clearance_sha256=CLEAR,
        checked_at=NOW, expires_at=t.p["expires_at"]))
    assert owner_job._prepared(raw, ready, NOW) == t.p
    refused(t.stage)
    assert len(t.store.writes) == 2
    assert capsys.readouterr() == ("", "")


@pytest.mark.parametrize("role", ["owner", "bmb", "duck", "subclass"])
def test_exact_reviewer_only(t, role):
    class Other(ReleaseMail):
        pass

    mail = (Mock(_role="reviewer") if role == "duck" else Other(t.store, "reviewer")
            if role == "subclass" else ReleaseMail(t.store, role))
    refused(review.stage, mail, t.p, CLEAR, pending=t.pending, metadata_get=t.metadata_get, authorize=t.authorize)
    refused(review.withdraw, mail, veto=lambda: True)
    refused(t.window, mail=mail)
    assert t.store.writes == []
    t.authorize.assert_not_called()


@pytest.mark.parametrize("field", [POLICY, READY, APPROVAL, "owner/bound.json", "owner/created.json",
                                   "owner/started.json", "owner/completion.json", "bmb/lease.json",
                                   "bmb/ack.json", "bmb/provenance.json", LEASE, VETO])
def test_prior_record_blocks_fresh_stage(t, field):
    t.store.put(field, b"{}")
    refused(t.stage)
    assert not t.store.writes


@pytest.mark.parametrize("approval", [None, 1, "yes", False, ValueError("private")])
def test_authority_is_independent_and_literal(t, approval, capsys):
    t.authorize.side_effect = [approval]
    refused(t.stage)
    assert not t.store.writes
    assert capsys.readouterr() == ("", "")


@pytest.mark.parametrize("bad", ["0" * 64, "f" * 63, "a" * 65, "D" * 64, 1, None])
def test_no_malformed_clearance(t, bad):
    refused(review.stage, t.mail, t.p, bad, pending=t.pending, metadata_get=t.metadata_get, authorize=t.authorize)
    assert not t.store.writes


def test_pending_must_be_real_fresh_and_unchanged(t):
    t.pending.side_effect = [t.job, t.job | {"etag": "changed"}]
    refused(t.stage)
    assert READY not in t.store.items
    refused(t.stage)


def test_after_ready_revalidate_before_invitation(t, monkeypatch):
    called = Mock()
    monkeypatch.setattr(owner_job, "invitation", called)
    t.pending.side_effect = lambda: t.job | {"executionCount": int(READY in t.store.items)}
    refused(t.stage)
    called.assert_not_called()


def test_ready_race_aborts_before_invitation(t):
    def revoke(_):
        if READY in t.store.items:
            t.store.put(VETO, b"{}")

    t.store.after_upload = revoke
    refused(t.stage)


def test_no_stale_setup_authority(t):
    def pause(*_):
        t.at += 15
        return True

    t.authorize.side_effect = pause
    refused(t.stage)
    assert not t.store.writes


def test_owner_compatible_lease_once_and_continuing(t):
    t.approve()
    t.store.reads.clear()
    t.store.put("bmb/lease.json", b'{"generation":"do-not-trust"}')
    w = t.window()
    assert LEASE not in t.store.items
    original = 0
    for delta in (0, 4, 14):
        t.at += delta
        assert w.pulse() is True
        assert t.store.writes[-1] == (LEASE, original)
        original = t.store.items[LEASE].generation
        assert ReleaseMail(t.store, "owner").read(LEASE) == kit.canonical(dict(
            schema="enable-independent-window/v1", checked_at=t.at, generation="a" * 32,
            review_sha256="d" * 64, expires_at=NOW + 3600, approval_sha256=kit.sha(t.raw),
            seed_sha256="e" * 64))
    assert t.check.call_count >= 6
    assert not any(name.startswith("bmb/") for name in t.store.reads)
    assert t.check.call_args.args == (t.expected,)
    with pytest.raises(AttributeError):
        t.expected.generation = "0" * 32
    refused(t.window)
    refused(t.window, mail=ReleaseMail(t.store, "reviewer"))


@pytest.mark.parametrize("change", [
    {"generation": "x" * 32}, {"generation": "0" * 32}, {"generation": "1" * 31},
    {"generation": "b" * 32}, {"review_sha256": "0" * 64}, {"review_sha256": "b" * 64},
    {"seed_sha256": "b" * 64}, {"seed_sha256": "d" * 64}, {"seed_sha256": "0" * 64},
    {"issued_at": NOW - 1}, {"issued_at": NOW + 1}, {"issued_at": float(NOW)},
    {"expires_at": NOW}, {"expires_at": NOW + 3601}, {"expires_at": NOW + 3599},
    {"expires_at": float(NOW + 3600)}, {"raw": b"{}"}, {"raw": once.encode("4" * 64, NOW)},
    {"clearance_sha256": "8" * 64}, {"authorize": lambda _: 1},
])
def test_each_reviewer_pin_independently_bound(t, change):
    t.approve()
    refused(t.window, **change)
    assert LEASE not in t.store.items


@pytest.mark.parametrize("bad", [POLICY, READY, APPROVAL, LEASE, VETO, "authorization",
                                 "wall", "monotonic", "lapse"])
def test_drift_permanently_stops_writer(t, bad):
    t.approve()
    w = t.window()
    w.pulse()
    if bad in (POLICY, READY, APPROVAL, LEASE, VETO):
        t.store.put(bad, b"{}")
    elif bad == "authorization":
        t.active = False
    elif bad == "wall":
        t.skew = 3
    elif bad == "monotonic":
        t.at -= 1
    else:
        t.at += 15
    writes = t.store.writes.copy()
    refused(w.pulse)
    t.at, t.skew, t.active = NOW + 1, 0, True
    refused(w.pulse)
    assert t.store.writes == writes


@pytest.mark.parametrize("bad", [POLICY, READY, APPROVAL, LEASE])
def test_replaced_same_bytes_not_adopted(t, bad):
    t.approve()
    w = t.window()
    w.pulse()
    t.store.put(bad, t.store.items[bad].data)
    refused(w.pulse)


def test_no_extend_past_review_expiry(t):
    t.approve()
    t.expected = t.expected._replace(expires_at=NOW + 181)
    w = t.window(expires_at=NOW + 181)
    for second in range(0, 181, 10):
        t.at = NOW + second
        assert w.pulse()
    t.at = NOW + 181
    refused(w.pulse)


@pytest.mark.parametrize("spent", ["owner/bound.json", "owner/created.json",
                                   "owner/started.json", "owner/completion.json"])
def test_no_lease_for_prior_owner_change(t, spent):
    t.approve()
    t.store.put(spent, b"{}")
    refused(t.window)
    assert LEASE not in t.store.items


def test_no_late_start_under_owner_deadline(t):
    t.approve()
    t.at += 720
    refused(t.window)
    assert LEASE not in t.store.items


def test_no_slow_renewal_or_stale_start(t):
    t.approve()
    w = t.window()
    t.at += 15
    refused(w.pulse)
    assert LEASE not in t.store.items


@pytest.mark.parametrize("fault", ["lost", "veto", "delay", "authorization"])
def test_no_retry_or_resume_of_unknown_outcome(t, fault):
    t.approve()
    w = t.window()

    def intervene(_):
        if fault == "lost":
            raise TimeoutError("private")
        if fault == "veto":
            t.store.put(VETO, b"{}")
        if fault == "delay":
            t.at += 15
        t.active = False

    t.store.after_upload = intervene
    refused(w.pulse)
    t.store.after_upload = lambda *_: None
    t.active = True
    refused(w.pulse)
    refused(t.window, mail=ReleaseMail(t.store, "reviewer"))
    assert [w for w in t.store.writes if w[0] == LEASE] == [(LEASE, 0)]


def test_overlapping_pulse_cannot_overwrite(t):
    t.approve()
    w = t.window()
    started, finish = Event(), Event()

    def waiting(_):
        started.set()
        return finish.wait(2)

    t.check.side_effect = waiting
    with ThreadPoolExecutor(max_workers=1) as pool:
        first = pool.submit(w.pulse)
        try:
            assert started.wait(2)
            refused(w.pulse)
        finally:
            finish.set()
        assert first.result() is True
    assert t.store.writes[-1] == (LEASE, 0)


def test_anytime_withdrawal_one_way(t):
    t.approve()
    w = t.window()
    assert w.pulse() is True
    assert review.withdraw(t.mail, veto=lambda: True) is True
    assert ReleaseMail(t.store, "bmb").read(VETO) == b'{"schema":"enable-withdrawn/v1"}'
    refused(w.pulse)
    refused(review.withdraw, t.mail, veto=lambda: True)
    assert [w for w in t.store.writes if w[0] == VETO] == [(VETO, 0)]


def test_no_second_window_even_before_first_pulse(t):
    t.approve()
    original = t.window()
    refused(t.window)
    refused(t.window, mail=ReleaseMail(t.store, "reviewer"))
    assert original.pulse()


def test_lost_lease_response_does_not_block_independent_veto(t):
    t.approve()
    w = t.window()
    t.store.after_upload = Mock(side_effect=TimeoutError("private"))
    refused(w.pulse)
    assert t.mail._failed
    t.store.after_upload = lambda *_: None
    veto = Mock(return_value=True)
    assert review.withdraw(t.mail, veto=veto)
    veto.assert_called_once_with()
    assert t.mail._failed and VETO in t.store.items
    with pytest.raises(ValueError):
        owner_job._active(ReleaseMail(t.store, "owner"))
    refused(review.withdraw, ReleaseMail(t.store, "reviewer"), veto=veto)
    veto.assert_called_once_with()


@pytest.mark.parametrize("result", [False, 1, "true", None, TimeoutError("private")])
def test_failed_local_veto_stops_every_local_writer(t, result):
    t.approve()
    w = t.window()
    assert w.pulse()
    veto = Mock(side_effect=[result])
    refused(review.withdraw, t.mail, veto=veto)
    assert VETO not in t.store.items
    refused(w.pulse)
    refused(t.stage)
    refused(t.window, mail=ReleaseMail(t.store, "reviewer"))
    refused(review.withdraw, t.mail, veto=veto)
    veto.assert_called_once_with()


def test_veto_even_before_setup(t):
    assert review.withdraw(t.mail, veto=lambda: True)
    refused(t.stage)
    t.authorize.assert_not_called()
    assert t.store.writes == [(VETO, 0)]


@pytest.mark.parametrize("after", [False, True])
def test_ambiguous_withdrawal_never_retried(t, after, monkeypatch):
    t.approve()
    w = t.window()
    attempted = Mock(side_effect=TimeoutError("private"))
    if after:
        t.store.after_upload = attempted
    else:
        monkeypatch.setattr(t.store, "blob", lambda _: SimpleNamespace(upload_from_string=attempted))
    veto = Mock(return_value=True)
    refused(review.withdraw, t.mail, veto=veto)
    assert (VETO in t.store.items) == after
    refused(review.withdraw, ReleaseMail(t.store, "reviewer"), veto=veto)
    refused(w.pulse)
    veto.assert_called_once_with()
    assert attempted.call_count == 1


def test_pending_local_withdrawal_beats_lease(t):
    t.approve()
    w = t.window()
    entered, release = Event(), Event()

    def veto():
        entered.set()
        return release.wait(2)

    with ThreadPoolExecutor(max_workers=1) as pool:
        stopped = pool.submit(review.withdraw, t.mail, veto=veto)
        try:
            assert entered.wait(2)
            assert VETO not in t.store.items
            refused(w.pulse)
        finally:
            release.set()
        assert stopped.result()
    assert LEASE not in t.store.items


@pytest.mark.parametrize("case", ["ok", "veto", "missing", "wrong_review", "wrong_ack",
                                   "late", "gap", "interrupted", "wrong_digest", "early", "stopped"])
def test_independent_supervisor_ends_on_one_exact_delivery(t, monkeypatch, case):
    t.approve()
    w = t.window()
    b = t.expected
    end = []
    start = []
    digest = None

    def ready(binding):
        assert binding == b and not start
        start.append(binding)
        return case != "stopped"

    def delivered(binding, sha):
        end.append((binding, sha))
        return case != "wrong_digest" and (binding, sha) == (b, digest)

    def sleep(n):
        nonlocal digest
        assert n == 1 and LEASE in t.store.items
        if case == "interrupted":
            raise TimeoutError("not a confirmed response")
        t.at += 15 if case == "gap" else 1
        if t.at != NOW + 12:
            return
        if case == "veto":
            t.store.put(VETO, b"{}")
        raw = kit.canonical(dict(
            schema="enable-owner-swap/v1", generation=b.generation,
            review_sha256="a" * 64 if case == "wrong_review" else b.review_sha256,
            image_digest=request.DIGEST, manifest_sha256="b" * 64, hub_fingerprint="1" * 64,
            object_generation="3", verified_at=NOW - 1 if case == "late" else t.at))
        digest = kit.sha(raw)
        if case != "missing":
            t.store.put("owner/completion.json", raw)
        t.store.put("bmb/ack.json", kit.canonical(dict(
            schema="enable-owner-delivered/v1", generation=b.generation,
            review_sha256=b.review_sha256, receipt_sha256=digest if case != "wrong_ack" else "0" * 64)))

    monkeypatch.setattr(review, "time", SimpleNamespace(sleep=sleep))
    if case == "early":
        t.store.put("bmb/ack.json", b"{}")
    if case == "ok":
        assert w.maintain(ready=ready, delivered=delivered) == digest
        assert start == [b] and end == [(b, digest)]
        assert sum(name == LEASE for name, _ in t.store.writes) == 3
    else:
        refused(w.maintain, ready=ready, delivered=delivered)
        assert not end or case == "wrong_digest"
    writes = list(t.store.writes)
    refused(w.maintain, ready=ready, delivered=delivered)
    refused(w.pulse)
    assert t.store.writes == writes


@pytest.mark.parametrize("lag", ["read", "inspection"])
def test_delivery_limit_applies_after_each_slow_observation(t, monkeypatch, lag):
    t.approve()
    w = t.window()
    original = t.mail.read

    def read(name, **kwargs):
        value = original(name, **kwargs)
        if lag == "read" and name == "bmb/ack.json" and t.at == NOW + 899:
            t.at += 1
        return value

    def check(binding):
        if lag == "inspection" and t.at == NOW + 896:
            t.at += 5
        return binding == t.expected

    t.check.side_effect = check
    monkeypatch.setattr(t.mail, "read", read)
    monkeypatch.setattr(review, "time", SimpleNamespace(sleep=lambda n: setattr(t, "at", t.at + n)))
    refused(w.maintain, ready=lambda b: True, delivered=lambda b, d: True)
    assert NOW + 900 <= t.at <= NOW + 901
    assert owner_job._doc(t.store.items[LEASE].data)["checked_at"] == NOW + (896 if lag == "read" else 892)


@pytest.mark.parametrize("milliseconds", [100, 125, 150])
def test_serial_rpc_latency_without_relaxing_authorization(t, milliseconds):
    # bucket.blob(name) itself is a local reference, not an RPC.
    counts = {}

    def slow(obj, name):
        original = getattr(obj, name)

        def call(*args, **kwargs):
            counts[name] = counts.get(name, 0) + 1
            t.at += milliseconds / 1000
            return original(*args, **kwargs)

        setattr(obj, name, call)

    blob = t.store.blob

    def ref(name):
        result = blob(name)
        slow(result, "upload_from_string")
        slow(result, "download_as_bytes")
        return result

    t.store.blob = ref
    slow(t.store, "get_bucket")
    slow(t.store, "get_blob")
    slow(t, "pending")
    slow(t, "authorize")
    assert t.stage().startswith("gcloud run jobs execute ")
    assert all(counts[key] for key in ("get_blob", "get_bucket", "download_as_bytes",
                                      "upload_from_string", "pending", "authorize"))
    assert sum(counts.values()) > 120
    if milliseconds == 150:
        assert t.at - NOW > 15
    assert t.at - NOW < 120
    t.raw = once.encode("4" * 64, int(t.at))
    t.store.put(APPROVAL, t.raw)
    issued = int(t.at)
    t.expected = t.expected._replace(approval_sha256=kit.sha(t.raw), issued_at=issued)
    w = t.window(issued_at=issued)
    assert w.pulse()
    t.at += 5
    assert w.pulse()
    t.at += 5
    assert w.pulse()
    t.at += 15
    refused(w.pulse)


def test_slow_monotonic_lapse_even_if_wall_clock_is_within_allowed_skew(t):
    t.approve()
    w = t.window()
    w.pulse()
    t.at += 16
    t.skew = -2
    refused(w.pulse)


def test_no_late_readback_bridging_prior_sample(t):
    t.approve()
    w = t.window()
    assert w.pulse()
    t.at += 13

    def stall(_):
        t.at += 2

    t.store.after_upload = stall
    refused(w.pulse)
    t.store.after_upload = lambda *_: None
    refused(w.pulse)


def test_monotonic_veto_for_authorization_delay(t):
    def pause(*_):
        t.at += 16
        t.skew = -2
        t.authorize.side_effect = lambda *_: True
        return True

    t.authorize.side_effect = pause
    refused(t.stage)
    assert not t.store.writes


def test_preflight_budget_stays_bounded(t, monkeypatch):
    monkeypatch.setattr(review, "_PREFLIGHT", 4)

    def slow(*_):
        t.at += 1
        return True

    t.authorize.side_effect = slow
    refused(t.stage)
    assert t.at == NOW + 4
