"""Independent fake v2 readback. No provider, runtime, mail, or network."""
from pathlib import Path
from types import SimpleNamespace

import pytest

from test_enable_invocation import NOW, pending, sample

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from deploy.confidential.enable import approve as kit, invocation, owner_job
    from tools import enable_once_control as monitor, enable_once_flow as flow


STOP = "Enable observation unconfirmed"
JOB = invocation.job_path()


@pytest.fixture
def f(monkeypatch):
    policy, job, execution, env = sample(NOW + 5)
    policy.update(not_before=NOW - 600, expires_at=NOW + 2 * invocation.TTL)
    window = flow.Window(NOW - 10, policy["expires_at"], kit.sha(kit.canonical(policy)), "7" * 64)
    state = SimpleNamespace(now=NOW, tick=0, window=window, policy=policy, job=job,
                            current=pending(job), execution=execution, env=env, allow=True,
                            reads=[], checks=[], after=lambda: None)
    timer = SimpleNamespace(time=lambda: state.now, monotonic=lambda: state.tick)
    monkeypatch.setattr(monitor, "time", timer)
    monkeypatch.setattr(flow, "time", timer)
    state.child = invocation.execution_path(env)

    def advance(seconds):
        state.now += seconds
        state.tick += seconds

    def get(path):
        state.reads.append(path)
        assert path in (JOB, state.child)
        result = state.current if path == JOB else state.execution
        state.after()
        return result

    def authorize(scope):
        state.checks.append(scope)
        assert scope == window
        return state.allow

    def start(wait=False):
        assert state.control(window) == flow.Reading(window, NOW, None)
        advance(5)
        state.current = job
        if wait:
            job["latestCreatedExecution"]["completionStatus"] = "EXECUTION_PENDING"
            execution["runningCount"] = 0
        return state.control(window)

    state.advance, state.start, state.get, state.authorize = advance, start, get, authorize
    state.build = lambda: monitor.Control(
        state.window, policy, get=state.get, authorize=state.authorize)
    state.control = state.build()
    return state


def stopped(f):
    with pytest.raises(ValueError, match=STOP) as caught:
        f.control(f.window)
    assert caught.value.__context__ is None
    before = list(f.reads), list(f.checks)
    with pytest.raises(ValueError, match=STOP):
        f.control(f.window)
    assert before == (f.reads, f.checks)


@pytest.mark.parametrize("numeric", [False, True])
def test_minimal_reading_exact_binding_no_runtime_claim(f, numeric, monkeypatch, capsys):
    if numeric:
        for obj in (f.current, f.job, f.job["latestCreatedExecution"], f.execution):
            obj["name"] = obj["name"].replace(invocation.PROJECT, invocation.NUMBER)
        f.execution["job"] = invocation.JOB
    del f.current["executionCount"]  # omitted zero
    expected = invocation.verify(f.policy, f.job, f.execution, f.env, now=NOW + 5)
    monkeypatch.setattr(invocation, "execution_path", lambda *_: pytest.fail("runtime evidence"))
    monkeypatch.setattr(invocation, "observe_start", lambda *_: pytest.fail("runtime evidence"))
    result = f.start()
    assert type(result) is flow.Reading and result == flow.Reading(f.window, NOW + 5, expected)
    assert "@" not in repr(result) and "sha256:" not in repr(result)
    assert f.reads == [JOB, JOB, f.child, JOB] and f.checks == [f.window] * 6
    assert capsys.readouterr() == ("", "")


@pytest.mark.parametrize("side", ["unused", "job", "execution"])
def test_job_defaults_can_be_implicit_on_either_observation(f, side):
    canonical = invocation.verify(f.policy, f.job, f.execution, f.env, now=NOW + 5)
    task = {"unused": f.current["template"]["template"], "job": f.job["template"]["template"],
            "execution": f.execution["template"]}[side]
    del task["executionEnvironment"]
    task["containers"][0]["resources"].update(cpuIdle=False, startupCpuBoost=False)
    assert f.start() == flow.Reading(f.window, NOW + 5, canonical)
    assert "executionEnvironment" not in task
    assert task["containers"][0]["resources"]["cpuIdle"] is False
    del task["maxRetries"]
    if side != "unused":
        stopped(f)


def test_only_unused_then_pinned_startup_then_live_through_drain(f):
    watch = flow._Watch(f.window, f.control)
    watch.observe()
    assert watch.active is watch.raw is None
    f.advance(5)
    f.current = f.job
    ref = f.job["latestCreatedExecution"]
    ref["completionStatus"] = "EXECUTION_PENDING"
    f.execution.pop("runningCount")
    watch.observe()
    assert watch.active is watch.raw is None
    f.advance(5)
    f.execution["runningCount"] = 1
    watch.observe()
    assert watch.active is watch.raw is None
    f.advance(5)
    ref["completionStatus"] = "EXECUTION_RUNNING"
    watch.observe()
    assert watch.active == invocation.verify(f.policy, f.job, f.execution, f.env, now=f.now)
    assert watch.raw is not None
    # The flow extends its deadline only after the independent owner decision.
    watch.deadline = watch.active.issued_at + invocation.TTL
    for _ in range(65):
        f.advance(5)
        assert watch.confirm(watch.raw) is True


@pytest.mark.parametrize("fault", [
    "wrong_policy", "wrong_end", "zero_clearance", "same_digest", "untyped", "duck",
    "scope_before_policy", "future", "expired", "insufficient", "unbounded", "bad_email",
    "missing_get", "missing_authorize", "extra",
])
def test_bad_enrollment_never_reaches_authority_or_get(f, fault):
    if fault == "wrong_policy":
        f.policy["generation"] = "28"
    elif fault == "missing_get":
        f.get = None
    elif fault == "missing_authorize":
        f.authorize = True
    elif fault == "duck":
        f.window = tuple(f.window)
    elif fault == "extra":
        f.window = tuple.__new__(flow.Window, (*f.window, "unexpected"))
    elif fault in ("expired", "insufficient", "unbounded", "bad_email"):
        if fault == "bad_email":
            f.policy["caller_email"] = f.policy["operator_email"]
        else:
            f.policy["expires_at"] = NOW + {
                "expired": 0, "insufficient": invocation.TTL + owner_job._STARTUP + 3599,
                "unbounded": 2 * invocation.TTL + 1,
            }[fault]
        f.window = f.window._replace(enrollment_expires_at=f.policy["expires_at"],
                                     policy_sha256=kit.sha(kit.canonical(f.policy)))
    else:
        f.window = f.window._replace(**{
            "scope_before_policy": dict(earliest=f.policy["not_before"] - 1),
            "wrong_end": dict(enrollment_expires_at=f.window.enrollment_expires_at - 1),
            "zero_clearance": dict(clearance_sha256="0" * 64),
            "same_digest": dict(clearance_sha256=f.window.policy_sha256),
            "untyped": dict(earliest=float(NOW - 10)),
            "future": dict(earliest=NOW + 1),
        }[fault])
    with pytest.raises(ValueError, match=STOP):
        f.build()
    assert not f.reads and not f.checks


@pytest.mark.parametrize("fault", [
    "prior_pending", "prior_running", "absent", "not_dict", "too_big", "projected", "malformed",
    "not_ready", "prior_count", "extra_count", "ambiguous", "changed_policy", "changed_window",
    "same_untyped", "wrong_clearance", "not_authorized", "integer", "text", "none", "lost",
])
def test_first_sample_must_be_positively_unused(f, fault, capsys):
    if fault in ("prior_pending", "prior_running"):
        f.current = f.job
        f.advance(5)
        if fault == "prior_pending":
            f.job["latestCreatedExecution"]["completionStatus"] = "EXECUTION_PENDING"
    elif fault in ("absent", "not_dict", "projected"):
        f.current = {"absent": None, "not_dict": [], "projected": {"name": JOB}}[fault]
    elif fault == "too_big":
        f.current["note"] = "a" * 65536
    elif fault == "malformed":
        f.current["note"] = float("nan")
    elif fault == "not_ready":
        f.current["reconciling"] = True
    elif fault in ("prior_count", "extra_count"):
        f.current["executionCount"] = 1 if fault == "prior_count" else 2
    elif fault == "ambiguous":
        f.current["latestCreatedExecution"] = {}
    elif fault == "changed_policy":
        f.policy["generation"] = "28"
    elif fault in ("changed_window", "same_untyped", "wrong_clearance"):
        f.window = f.window._replace(**{
            "changed_window": dict(earliest=NOW),
            "same_untyped": dict(earliest=float(f.window.earliest)),
            "wrong_clearance": dict(clearance_sha256="a" * 64),
        }[fault])
    elif fault == "lost":
        def lost():
            raise TimeoutError("private diagnostic")
        f.after = lost
    else:
        f.allow = {"not_authorized": False, "integer": 1, "text": "true", "none": None}[fault]
    stopped(f)
    assert f.reads in ([], [JOB])
    if fault in ("changed_window", "changed_policy", "same_untyped", "wrong_clearance",
                 "not_authorized", "integer", "text", "none"):
        assert not f.reads
    assert capsys.readouterr() == ("", "")


@pytest.mark.parametrize("name", [
    "", None, "https://not-a-provider.invalid/path", "//remote/path", "../other",
    JOB + "/executions/" + invocation.JOB + "-abc?fields=x",
    JOB + "/executions/" + invocation.JOB + "-abc%2Fdef",
    JOB + "/executions/" + invocation.JOB + "-abc/../x",
    JOB + "/executions/other-abc",
    JOB.replace("us-central1", "other") + "/executions/" + invocation.JOB + "-a",
])
def test_no_untrusted_execution_path_reaches_get(f, name):
    f.control(f.window)
    f.advance(5)
    f.current = f.job
    f.job["latestCreatedExecution"]["name"] = name
    stopped(f)
    assert f.reads == [JOB, JOB]


@pytest.mark.parametrize("wait", [True, False])
@pytest.mark.parametrize("fault", [
    "unused", "different_path", "uid", "caller", "second", "job", "template", "time",
    "generation", "cancelled", "completed", "new_parent", "withdrawn",
    "wrong_image", "replaced_policy", "retry", "override", "gap",
])
def test_binding_pinned_even_in_startup(f, wait, fault):
    assert (f.start(wait).execution is None) == wait
    f.advance(5)
    ref = f.job["latestCreatedExecution"]
    if fault == "unused":
        f.current = pending(f.job)
    elif fault == "different_path":
        ref["name"] = f.execution["name"] = f.child + "2"
    elif fault == "uid":
        f.execution["uid"] = "32345678-1234-4321-8345-678901234567"
    elif fault == "caller":
        f.execution["creator"] = "someone@example.invalid"
    elif fault == "second":
        f.job["executionCount"] = 2
    elif fault == "job":
        f.job["uid"] = f.execution["uid"]
    elif fault == "template":
        for parent in (f.job["template"], f.execution):
            parent["template"]["containers"][0]["name"] = "other"
    elif fault == "time":
        ref["createTime"] = f.execution["createTime"] = sample(f.now)[2]["createTime"]
    elif fault == "generation":
        f.job["generation"] = "28"
    elif fault == "cancelled":
        f.execution["conditions"][0]["executionReason"] = "CANCELLING"
    elif fault == "completed":
        f.execution["succeededCount"] = 1
    elif fault == "new_parent":
        def change():
            if f.reads[-1] == f.child:
                f.job["executionCount"] = 2
        f.after = change
    elif fault == "withdrawn":
        f.after = lambda: setattr(f, "allow", False)
    elif fault == "wrong_image":
        f.execution["template"]["containers"][0]["image"] += "a"
    elif fault == "replaced_policy":
        f.after = lambda: f.policy.update(generation="28")
    elif fault == "retry":
        f.execution["retriedCount"] = 1
    elif fault == "override":
        f.execution["overrides"] = {}
    elif fault == "gap":
        f.advance(10)
    before = len(f.reads)
    stopped(f)
    if fault in ("different_path", "withdrawn", "replaced_policy"):
        assert f.reads[before:] == [JOB]


@pytest.mark.parametrize("live_on_boundary", [False, True])
def test_pending_cutoff_measured_from_creation_not_renewable(f, live_on_boundary):
    f.start(wait=True)
    for _ in range(owner_job._STARTUP // 5 - 1):
        f.advance(5)
        assert f.control(f.window).execution is None
    f.advance(5)
    if live_on_boundary:
        f.job["latestCreatedExecution"]["completionStatus"] = "EXECUTION_RUNNING"
        f.execution["runningCount"] = 1
    stopped(f)


@pytest.mark.parametrize("fault", [
    "wall", "mono", "nan", "skew", "stale", "gap", "auth_gap", "reentrant", "backfill", "future",
])
def test_clock_and_no_renewal_after_ambiguous_read(f, fault):
    f.control(f.window)
    f.advance(5)
    if fault == "wall":
        f.now = NOW - 1
    elif fault == "mono":
        f.tick = -1
    elif fault == "nan":
        f.tick = float("nan")
    elif fault == "skew":
        f.tick -= 3
    elif fault == "stale":
        f.advance(10)
    elif fault == "gap":
        f.after = lambda: f.advance(10)
    elif fault == "auth_gap":
        def delayed(_):
            f.advance(10)
            return True
        f.control._authorize = delayed
    elif fault == "reentrant":
        def again():
            with pytest.raises(ValueError):
                f.control(f.window)
        f.after = again
    elif fault in ("backfill", "future"):
        f.current = f.job
        text = sample(NOW - 1 if fault == "backfill" else f.now + 1)[2]["createTime"]
        f.job["latestCreatedExecution"]["createTime"] = f.execution["createTime"] = text
    stopped(f)


@pytest.mark.parametrize("startup", [
    "missing_generation", "zero_generation", "zero_count", "Started", "ResourcesAvailable",
    "ContainerReady", "fractional", "in_sample",
])
def test_lag_never_grants_until_both_parent_reads_are_live(f, startup):
    f.control(f.window)
    f.advance(5)
    f.current = f.job
    ref = f.job["latestCreatedExecution"]
    if startup == "missing_generation":
        f.execution.pop("observedGeneration")
    elif startup == "zero_generation":
        f.execution["observedGeneration"] = "0"
    elif startup == "zero_count":
        f.execution["runningCount"] = 0
    elif startup == "fractional":
        # A confirmed-unused reading can have the same integral second.
        f.current = pending(f.job)
        f.control(f.window)
        f.current = f.job
        f.execution["createTime"] = ref["createTime"] = ref["createTime"][:-1] + ".000000001Z"
    elif startup == "in_sample":
        ref["completionStatus"] = "EXECUTION_PENDING"

        def transition():
            if f.reads[-1] == f.child:
                ref["completionStatus"] = "EXECUTION_RUNNING"
        f.after = transition
    else:
        f.execution["conditions"].append(dict(type=startup, state="CONDITION_PENDING"))
    assert f.control(f.window) == flow.Reading(f.window, NOW + 5, None)
    f.advance(5)
    f.execution.update(observedGeneration="1", runningCount=1)
    f.execution["conditions"] = f.execution["conditions"][:1]
    assert f.control(f.window).execution == invocation.verify(
        f.policy, f.job, f.execution, f.env, now=f.now)


@pytest.mark.parametrize("fault", [
    "status", "condition", "generation", "count", "within", "lagging",
])
def test_no_running_regression(f, fault):
    if fault == "lagging":
        f.execution["observedGeneration"] = "0"
    assert (f.start().execution is None) == (fault == "lagging")
    ref = f.job["latestCreatedExecution"]
    if fault in ("status", "lagging"):
        ref["completionStatus"] = "EXECUTION_PENDING"
    elif fault == "generation":
        f.execution.pop("observedGeneration")
    elif fault == "count":
        f.execution["runningCount"] = 0
    elif fault == "condition":
        f.execution["conditions"].append(dict(type="Started", state="CONDITION_RECONCILING"))
    elif fault == "within":
        def change():
            if f.reads[-1] == f.child:
                ref["completionStatus"] = "EXECUTION_PENDING"
        f.after = change
    stopped(f)


@pytest.mark.parametrize("field", ["observedGeneration", "runningCount"])
def test_child_regression_even_during_parent_lag(f, field):
    f.job["latestCreatedExecution"]["completionStatus"] = "EXECUTION_PENDING"
    assert f.start().execution is None
    f.execution.pop(field)
    stopped(f)


def test_creation_during_first_get_does_not_rejuvenate_expired_evidence(f):
    f.control(f.window)
    f.advance(4)
    f.current = f.job

    def delay():
        if len(f.reads) == 2:
            f.advance(1)

    f.after = delay
    expected = invocation.verify(f.policy, f.job, f.execution, f.env, now=NOW + 5)
    assert f.control(f.window) == flow.Reading(f.window, NOW + 5, expected)
    f.advance(14)  # 15 seconds since start, only 14 since reply
    stopped(f)


def test_interruption_latches_stop_without_swallowing_it(f):
    def interrupted():
        raise KeyboardInterrupt

    f.after = interrupted
    with pytest.raises(KeyboardInterrupt):
        f.control(f.window)
    f.after = lambda: None
    stopped(f)


def test_delay_during_last_authority_check_cannot_bridge_sample_gap(f):
    def delayed(scope):
        if len(f.reads) == 4:
            f.advance(10)
        return f.authorize(scope)

    f.control = monitor.Control(f.window, f.policy, get=f.get, authorize=delayed)
    f.control(f.window)
    f.advance(5)
    f.current = f.job
    stopped(f)
    assert f.reads == [JOB, JOB, f.child, JOB]
