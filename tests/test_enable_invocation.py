"""Synthetic Cloud Run v2 GET records only; no SDK, CLI, credentials or transport."""
from copy import deepcopy
from datetime import datetime, timezone
from pathlib import Path
import re

import pytest

with pytest.MonkeyPatch.context() as paths:
    paths.syspath_prepend(str(Path(__file__).resolve().parents[1]))
    from deploy.confidential.enable import invocation as run


NOW = 1800000000
IMAGE = "us-central1-docker.pkg.dev/enable-biomodelbench/fake/once@sha256:" + "a" * 64


def sample(now=NOW):
    """Independent test data; the three fictional identities are deliberately different."""
    policy = dict(job_uid="12345678-1234-4321-8345-678901234567", generation="27",
                  operator_email="installer@example.invalid", caller_email="approver@example.invalid",
                  executor_email="mock-once@enable-biomodelbench.iam.gserviceaccount.com",
                  executor_image=IMAGE, not_before=now - 600, expires_at=now + 2 * 86400)
    task = dict(serviceAccount=policy["executor_email"], timeout="86400s", maxRetries=0,
                executionEnvironment="EXECUTION_ENVIRONMENT_GEN2",
                containers=[dict(name="once", image=IMAGE,
                                 resources={"limits": {"cpu": "1", "memory": "512Mi"}})])
    env = dict(CLOUD_RUN_JOB=run.JOB, CLOUD_RUN_EXECUTION=run.JOB + "-f8v2x",
               CLOUD_RUN_TASK_ATTEMPT="0", CLOUD_RUN_TASK_COUNT="1", CLOUD_RUN_TASK_INDEX="0")
    stamp = datetime.fromtimestamp(now, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    name = run.job_path() + "/executions/" + env["CLOUD_RUN_EXECUTION"]
    job = dict(name=run.job_path(), uid=policy["job_uid"], generation="27", observedGeneration="27",
               creator=policy["operator_email"], lastModifier=policy["operator_email"],
               terminalCondition=dict(type="Ready", state="CONDITION_SUCCEEDED"),
               template=dict(parallelism=1, taskCount=1, template=task), executionCount=1,
               latestCreatedExecution=dict(name=name, createTime=stamp,
                                           completionStatus="EXECUTION_RUNNING"))
    execution = dict(name=name, job=run.job_path(), creator=policy["caller_email"],
                     uid="23456789-4321-4abc-9abc-1234567890ab", createTime=stamp, startTime=stamp,
                     generation="1", observedGeneration="1", runningCount=1, reconciling=True,
                     conditions=[dict(type="Completed", state="CONDITION_RECONCILING")],
                     taskCount=1, parallelism=1, template=deepcopy(task))
    return policy, job, execution, env


def pending(job):
    result = deepcopy(job)
    result.pop("latestCreatedExecution")
    result["executionCount"] = 0
    return result


def rejected(fn, *args, now=NOW):
    with pytest.raises(ValueError, match=r"^Enable invocation unconfirmed\.$"):
        fn(*args, now=now)


def test_qualification_plan_cannot_run_a_job_or_select_a_worker():
    p, j, *_ = sample()
    request = run.validate_only(p["executor_image"], p["executor_email"])
    assert request == dict(
        parent="projects/enable-biomodelbench/locations/us-central1",
        jobId=run.JOB, validateOnly=True, job={"template": j["template"]})
    assert not any(key in repr(request) for key in ("operator_email", "caller_email", "overrides"))
    for digest in run._WORKERS:
        with pytest.raises(ValueError):
            run.validate_only(IMAGE.split("@")[0] + "@" + digest, p["executor_email"])
    for image in (IMAGE + ":latest", IMAGE.replace("fake", "../fake"), IMAGE.replace("fake", ".")):
        with pytest.raises(ValueError):
            run.validate_only(image, p["executor_email"])
    with pytest.raises(ValueError):
        run.validate_only(IMAGE, p["caller_email"])


@pytest.mark.parametrize("status,count", [
    ("EXECUTION_RUNNING", 0), ("EXECUTION_PENDING", 0), ("EXECUTION_PENDING", 1)])
def test_startup_is_not_a_grant(status, count):
    p, j, e, env = sample()
    key = run.verify(p, j, e, env, now=NOW)
    j["latestCreatedExecution"]["completionStatus"] = status
    e["runningCount"] = count
    assert run.observe_start(p, j, e, env, now=NOW) == (key, False)
    rejected(run.verify, p, j, e, env)
    e["creator"] = "someone-else@example.invalid"
    rejected(run.observe_start, p, j, e, env)


@pytest.mark.parametrize("lag", ["generation", "zero", "Started", "ContainerReady",
                                  "ResourcesAvailable", "fraction"])
def test_identified_initial_lag_never_counts_as_a_live_approval(lag):
    p, j, e, env = sample()
    if lag == "fraction":
        j["latestCreatedExecution"]["createTime"] = e["createTime"] = e["createTime"][:-1] + ".123Z"
    live = run.verify(p, j, e, env, now=NOW + 1)
    if lag == "generation":
        del e["observedGeneration"]
    elif lag == "zero":
        e["observedGeneration"] = "0"
    elif lag != "fraction":
        e["conditions"].append(dict(type=lag, state="CONDITION_PENDING"))
    assert run.observe_start(p, j, e, env, now=NOW) == (live, False)
    assert run.observe_control(p, j, e, now=NOW) == (live, False)
    rejected(run.verify, p, j, e, env)
    rejected(run.observe_start, p, j, e, env, now=NOW - 1)
    e["conditions"][0]["executionReason"] = "CANCELLING"
    rejected(run.observe_control, p, j, e)


@pytest.mark.parametrize("bad", ["", "short", "other/job", "//service/exec", "/../leaf",
                                 run.job_path() + "/executions/other-abc",
                                 run.job_path() + "/executions/" + run.JOB + "-abc#other"])
def test_noncanonical_execution_reference_never_becomes_a_get(bad):
    _, j, *_ = sample()
    j["latestCreatedExecution"]["name"] = bad
    with pytest.raises(ValueError):
        run.control_path(j)


def test_one_line_only_while_pending_no_identity(capsys):
    p, j, e, env = sample()
    before = pending(j)
    expected = ("gcloud run jobs execute enable-v7-once-87bc4b94 "
                "--project=enable-biomodelbench --region=us-central1 --async")
    assert run.command(p, before, now=NOW) == expected
    del before["executionCount"]  # omitted default int32 in a complete v2 GET
    assert run.command(p, before, now=NOW) == expected
    rejected(run.command, p, j)
    result = run.verify(p, j, e, env, now=NOW)
    assert (result.issued_at, result.execution_uid, result.job_uid) == (NOW, e["uid"], j["uid"])
    assert re.fullmatch("[0-9a-f]{64}", result.binding_sha256)
    assert "@" not in repr(result)
    with pytest.raises(AttributeError):
        result.job_uid = "other"
    assert capsys.readouterr() == ("", "")


def test_entire_day_on_same_receipt_and_exact_cutoffs():
    p, j, e, env = sample()
    p.update(not_before=NOW, expires_at=NOW + 86400)
    run.validate_pending(p, pending(j), now=NOW)
    rejected(run.command, p, pending(j), now=NOW + 1)
    first = run.verify(p, j, e, env, now=NOW)
    for delta in (61, 3600, 86399):
        assert run.verify(p, j, e, env, now=NOW + delta) == first
    rejected(run.verify, p, j, e, env, now=NOW + 86400)
    p["expires_at"] -= 1
    rejected(run.command, p, pending(j))
    rejected(run.verify, p, j, e, env)


@pytest.mark.parametrize("fraction", ["", ".123", ".123456", ".123456789"])
def test_v2_fractional_creation_and_equivalent_resource_paths(fraction):
    p, j, e, env = sample()
    expected = "projects/enable-biomodelbench/locations/us-central1/jobs/enable-v7-once-87bc4b94"
    assert run.job_path() == expected
    assert run.execution_path(env) == expected + "/executions/enable-v7-once-87bc4b94-f8v2x"
    e["createTime"] = e["createTime"][:-1] + fraction + "Z"
    j["latestCreatedExecution"]["createTime"] = e["createTime"]
    first = run.verify(p, j, e, env, now=NOW + 1)
    assert first.issued_at == NOW
    for obj in (j, j["latestCreatedExecution"], e):
        obj["name"] = obj["name"].replace(run.PROJECT, "599875669868")
    e["job"] = run.JOB
    e["reconciling"] = False
    e["retriedCount"] = 0
    assert run.verify(dict(reversed(p.items())), j, e, env, now=NOW + 1) == first


@pytest.mark.parametrize("changes", [
    {"executionCount": count} for count in (False, 1, 2, 0.0, "0", -1, None)
] + [{"latestCreatedExecution": {}}, {"latestCreatedExecution": None},
     {"latestCreatedExecution": {"completionStatus": "EXECUTION_FAILED"}}])
def test_no_command_for_prior_or_ambiguous_execution(changes):
    p, j, *_ = sample()
    rejected(run.command, p, pending(j) | changes)


@pytest.mark.parametrize("count", [0, False, True, "1", 2, -1, 1.0, None])
def test_active_job_must_report_exactly_one_execution(count):
    p, j, e, env = sample()
    rejected(run.verify, p, j | {"executionCount": count}, e, env)


@pytest.mark.parametrize("attr,value", [
    ("generation", "01"), ("generation", str(2**63)), ("generation", 27),
    ("job_uid", "not-a-uid"), ("caller_email", "example"),
    ("caller_email", "service@fake.iam.gserviceaccount.com"),
    ("executor_email", "executor@elsewhere.iam.gserviceaccount.com"),
    ("not_before", NOW + 1), ("not_before", True), ("expires_at", NOW),
    ("expires_at", NOW + 86399), ("executor_image", IMAGE.split("@")[0] + ":latest"),
    ("executor_image", IMAGE.replace("us-central1", "us-west1")),
    ("executor_image", IMAGE.replace(run.PROJECT, "other")),
    ("executor_image", IMAGE[:-64] + "0" * 64),
    ("extra", "untrusted"),
])
def test_unqualified_policy_before_proposal(attr, value):
    p, j, *_ = sample()
    rejected(run.command, p | {attr: value}, pending(j))


@pytest.mark.parametrize("worker", run._WORKERS)
def test_worker_is_not_the_executor_even_when_both_match(worker):
    p, j, e, env = sample()
    image = IMAGE.split("@")[0] + "@" + worker
    p["executor_image"] = image
    for t in (j["template"], e):
        t["template"]["containers"][0]["image"] = image
    rejected(run.command, p, pending(j))
    rejected(run.verify, p, j, e, env)


@pytest.mark.parametrize("email", ["operator_email", "executor_email"])
def test_cannot_double_as_approver(email):
    p, j, e, env = sample()
    p["caller_email"] = e["creator"] = p[email]
    rejected(run.command, p, pending(j))
    rejected(run.verify, p, j, e, env)


@pytest.mark.parametrize("changes", [
    {"name": "projects/other/locations/us-central1/jobs/" + run.JOB},
    {"uid": "12345678-1234-4321-8345-678901234568"}, {"creator": "unrelated@example.invalid"},
    {"lastModifier": "unrelated@example.invalid"}, {"observedGeneration": "26"},
    {"generation": "28"}, {"reconciling": True}, {"deleteTime": ""}, {"expireTime": None},
    {"startExecutionToken": "test"}, {"runExecutionToken": "test"},
    {"terminalCondition": {"type": "Ready", "state": "CONDITION_FAILED"}},
    {"terminalCondition": {"type": "Other", "state": "CONDITION_SUCCEEDED"}},
    {"conditions": [{"type": "ContainerReady", "state": "CONDITION_FAILED"}]},
    {"conditions": [{"type": "ContainerReady", "state": "CONDITION_PENDING"}]},
    {"conditions": None},
])
def test_job_readiness_required_at_both_gates(changes):
    p, j, e, env = sample()
    rejected(run.command, p, pending(j) | changes)
    rejected(run.verify, p, j | changes, e, env)


@pytest.mark.parametrize("field", list(sample()[3]))
@pytest.mark.parametrize("value", ["", None, "../unexpected", "2", 0])
def test_only_exact_first_task(field, value):
    p, j, e, env = sample()
    rejected(run.verify, p, j, e, env | {field: value})


@pytest.mark.parametrize("change", [
    {"job": "other"}, {"name": run.JOB}, {"creator": "other@example.invalid"},
    {"uid": "12345678-1234-4321-8345-678901234567"}, {"uid": "not-uuid"},
    {"generation": "2"}, {"observedGeneration": "2"}, {"overrides": {}},
    {"parallelism": 2}, {"taskCount": True}, {"runningCount": 0}, {"runningCount": True},
    {"succeededCount": 1}, {"failedCount": 1}, {"cancelledCount": 1}, {"retriedCount": 1},
    {"retriedCount": False}, {"completionTime": ""}, {"deleteTime": ""}, {"expireTime": ""},
    {"conditions": [{"type": "Started", "state": "CONDITION_FAILED"}]},
    {"conditions": [{"type": "Completed", "state": "CONDITION_SUCCEEDED"}]},
    {"conditions": [{"type": "Completed", "state": []}]},
    {"reconciling": 1},
])
def test_execution_must_be_the_only_live_pristine_task(change):
    p, j, e, env = sample()
    rejected(run.verify, p, j, e | change, env)


@pytest.mark.parametrize("reason", ["CANCELLING", "CANCELLED", "DELETED",
                                    "JOB_STATUS_SERVICE_POLLING_ERROR", "NON_ZERO_EXIT_CODE",
                                    "DELAYED_START_PENDING"])
def test_stop_on_execution_reason_before_counter_and_latest_ref_catch_up(reason):
    p, j, e, env = sample()
    e["conditions"][0]["executionReason"] = reason
    rejected(run.verify, p, j, e, env)


def test_no_fractional_extension_and_no_future_creation():
    p, j, e, env = sample()
    p["expires_at"] = NOW + 86400
    j["latestCreatedExecution"]["createTime"] = e["createTime"] = (
        e["createTime"][:-1] + ".000000001Z")
    rejected(run.verify, p, j, e, env, now=NOW + 1)
    p["expires_at"] += 1
    rejected(run.verify, p, j, e, env, now=NOW)
    assert run.verify(p, j, e, env, now=NOW + 1).issued_at == NOW


@pytest.mark.parametrize("attr,value", [
    ("name", "other"), ("createTime", "2027-01-01T00:00:00Z"),
    ("completionStatus", "EXECUTION_PENDING"), ("completionStatus", "EXECUTION_CANCELLED"),
    ("deleteTime", None), ("completionTime", None),
])
def test_exact_latest_reference(attr, value):
    p, j, e, env = sample()
    j["latestCreatedExecution"][attr] = value
    rejected(run.verify, p, j, e, env)


@pytest.mark.parametrize("value", [
    None, "2027-01-01T00:00:00Z", "2030-01-01T00:00:00Z", "2027-13-01T00:00:00Z",
    "2027-01-01T00:00:00.0001Z", "2027-01-01T00:00:00", "bad@example.invalid",
])
def test_binding_clock_comes_from_server_not_caller(value):
    p, j, e, env = sample()
    j["latestCreatedExecution"]["createTime"] = e["createTime"] = value
    rejected(run.verify, p, j, e, env)


@pytest.mark.parametrize("where,changes", [
    ("spec", {"parallelism": True}), ("spec", {"taskCount": 2}),
    ("task", {"serviceAccount": "other@example.invalid"}), ("task", {"timeout": "86399s"}),
    ("task", {"volumes": []}), ("task", {"maxRetries": False}), ("task", {"maxRetries": 1}),
    ("task", {"maxRetries": None}), ("task", {"containers": []}),
    ("container", {"image": IMAGE.replace("once", "other")}), ("container", {"args": ["go"]}),
    ("container", {"command": ["go"]}), ("container", {"env": [{"name": "OTHER"}]}),
    ("container", {"resources": {"limits": {"nvidia.com/gpu": "1"}}}),
])
def test_no_task_override_even_if_job_and_execution_match(where, changes):
    p, j, e, env = sample()
    for obj in (e, j["template"]):
        task = obj["template"]
        {"spec": obj, "task": task, "container": task["containers"][0]}[where].update(changes)
        rejected(run.verify, p, j, e, env)
    rejected(run.command, p, pending(j))


@pytest.mark.parametrize("resources", [
    {}, {"cpuIdle": False}, {"limits": None}, {"limits": {}},
    {"limits": {"cpu": "1"}}, {"limits": {"memory": "512Mi"}},
    {"limits": {"cpu": "8", "memory": "16Gi"}},
    {"limits": {"cpu": "2", "memory": "512Mi"}},
    {"limits": {"cpu": "1", "memory": "1Gi"}},
    {"limits": {"cpu": "1", "memory": "512M"}},
    {"limits": {"cpu": "1000m", "memory": "512Mi"}},
    {"limits": {"cpu": 1, "memory": "512Mi"}},
    {"limits": {"cpu": "1", "memory": "512Mi", "nvidia.com/gpu": "1"}},
    {"limits": {"cpu": "1", "memory": "512Mi"}, "cpuIdle": True},
    {"limits": {"cpu": "1", "memory": "512Mi"}, "startupCpuBoost": True},
    {"limits": {"cpu": "1", "memory": "512Mi"}, "cpuIdle": 0},
    {"limits": {"cpu": "1", "memory": "512Mi"}, "startupCpuBoost": 0},
    pytest.param(None, id="resources-omitted"),
])
def test_reject_resource_drift_even_when_both_records_agree(resources):
    p, j, e, env = sample()
    for task in (j["template"]["template"], e["template"]):
        container = task["containers"][0]
        if resources is None:
            del container["resources"]
        else:
            container["resources"] = deepcopy(resources)
    rejected(run.command, p, pending(j))
    rejected(run.verify, p, j, e, env)
    rejected(run.observe_control, p, j, e)


@pytest.mark.parametrize("flags", [
    {}, {"cpuIdle": False}, {"startupCpuBoost": False},
    {"cpuIdle": False, "startupCpuBoost": False},
])
def test_only_unboosted_one_cpu_512_mi_plan_is_accepted(flags):
    p, j, e, env = sample()
    for task in (j["template"]["template"], e["template"]):
        task["containers"][0]["resources"].update(flags)
    run.validate_pending(p, pending(j), now=NOW)
    key = run.verify(p, j, e, env, now=NOW)
    assert run.observe_control(p, j, e, now=NOW) == (key, True)


def test_exact_template_and_private_binding_continuity():
    p, j, e, env = sample()
    first = run.verify(p, j, e, env, now=NOW)
    p["caller_email"] = e["creator"] = "second@example.invalid"
    second = run.verify(p, j, e, env, now=NOW)
    assert second.binding_sha256 != first.binding_sha256
    e["template"]["containers"][0]["name"] = "different"
    rejected(run.verify, p, j, e, env)
    e["template"] = deepcopy(j["template"]["template"])
    del e["template"]["maxRetries"]
    del j["template"]["template"]["maxRetries"]
    rejected(run.command, p, pending(j))
    rejected(run.verify, p, j, e, env)


def test_unchanged_retry_and_new_execution_are_distinguishable():
    p, j, e, env = sample()
    for template in (e["template"], j["template"]["template"]):
        template["containers"][0]["resources"].update(cpuIdle=False, startupCpuBoost=False)
    first = run.verify(p, j, e, env, now=NOW)
    assert run.verify(p, j, e, env, now=NOW + 120) == first
    e["uid"] = "22345678-1234-4321-8345-678901234568"
    assert run.verify(p, j, e, env, now=NOW + 120).binding_sha256 != first.binding_sha256
    del j["executionCount"]
    rejected(run.verify, p, j, e, env)
