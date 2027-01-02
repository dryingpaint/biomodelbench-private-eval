"""Read-only Enable check of a single Google Cloud Run v2 job and execution.

Supply independently enrolled private policy, fresh authenticated full v2 GETs
(no projections, duplicate keys or cached snapshots), and the runtime environment.
GETs show effective settings, not whether an identical override was requested:
deny runWithOverrides independently. Neither the command nor these checks reserve
a job. The supervising service must enforce freshness, revocation and durable
single consumption, including races with replacement jobs or other executions.
"""
from collections.abc import Mapping
from datetime import datetime
import hashlib
import json
import re
from typing import NamedTuple


PROJECT = "enable-biomodelbench"
NUMBER = "599875669868"
REGION = "us-central1"
JOB = "enable-v7-once-87bc4b94"
TTL = 86400
_CPU = "1"
_MEMORY = "512Mi"
_NAMES = tuple(f"projects/{p}/locations/{REGION}/jobs/{JOB}" for p in (PROJECT, NUMBER))
_UUID4 = r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"
_WORKERS = (
    "sha256:34b18861fe731d994b4efc88ea82040154ce7209674bb9e7701785ce52e8d518",
    "sha256:87bc4b94b95056c86a2d54145210c95847560c148252a8dfef8327bee25f62fc",
)


class Invocation(NamedTuple):
    issued_at: int
    execution_uid: str
    job_uid: str
    binding_sha256: str


def _require(ok):
    if not ok:
        raise ValueError("Enable invocation unconfirmed.")


def _matches(value, pattern):
    return type(value) is str and re.fullmatch(pattern, value) is not None


def _count(value, expected):
    return type(value) is int and value == expected


def _digest(value):
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(encoded.encode("ascii")).hexdigest()


def _created(text):
    # Generated protobuf timestamps are UTC with 0, 3, 6 or 9 fractional digits.
    # Retain subsecond precision for the binding but never round expiry upwards.
    _require(_matches(text, r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
                            r"(?:\.(?:[0-9]{3}){1,3})?Z"))
    try:
        seconds = int(datetime.fromisoformat(text[:19] + "+00:00").timestamp())
    except (ValueError, OverflowError):
        raise ValueError("Enable invocation unconfirmed.") from None
    # The gate gets an integer clock. Round the upper-bound check *up* if
    # any fractional precision is present, and the approval start *down*.
    has_fraction = bool(text[20:-1].strip("0"))
    return seconds, seconds + int(has_fraction)


def job_path():
    """Relative to the trusted Cloud Run v2 endpoint; never use a supplied URL."""
    return _NAMES[0]


def execution_path(env):
    """Build a path only from the pinned parent and exact first-task environment."""
    _require(isinstance(env, Mapping) and env.get("CLOUD_RUN_JOB") == JOB
             and env.get("CLOUD_RUN_TASK_COUNT") == "1"
             and env.get("CLOUD_RUN_TASK_INDEX") == "0"
             and env.get("CLOUD_RUN_TASK_ATTEMPT") == "0")
    name = env.get("CLOUD_RUN_EXECUTION")
    _require(_matches(name, JOB + r"-[a-z0-9]+") and len(name) <= 63)
    return f"{job_path()}/executions/{name}"


def _policy(p, now):
    _require(type(p) is dict and p.keys() == {
        "job_uid", "generation", "operator_email", "caller_email", "executor_email",
        "executor_image", "not_before", "expires_at",
    })
    _require(all(type(v) is int for v in (now, p["not_before"], p["expires_at"]))
             and 0 < p["not_before"] <= now < p["expires_at"] < 2**63
             and _matches(p["job_uid"], _UUID4)
             and _matches(p["generation"], r"[1-9][0-9]{0,18}")
             and int(p["generation"]) < 2**63)
    for key in ("operator_email", "caller_email"):
        _require(_matches(p[key], r"[a-z0-9._+-]+@[a-z0-9-]+(?:\.[a-z0-9-]+)+"))
    _executor(p["executor_image"], p["executor_email"])
    _require(not p["caller_email"].endswith(".gserviceaccount.com")
             and len({p["operator_email"], p["caller_email"], p["executor_email"]}) == 3)


def _executor(image, account):
    _require(_matches(account,
                      r"[a-z][a-z0-9-]{4,28}[a-z0-9]@enable-biomodelbench\.iam\.gserviceaccount\.com"))
    _require(_matches(image, r"us-central1-docker\.pkg\.dev/enable-biomodelbench/"
                             r"[a-z0-9][a-z0-9_-]*(?:/[a-z0-9][a-z0-9_.-]*)+@sha256:[a-f0-9]{64}")
             and not image.endswith(_WORKERS) and not image.endswith("0" * 64))
    _require(not {".", ".."}.intersection(image.split("/")))


def validate_only(image, account):
    """Prepare a private Cloud Run v2 validation request. No client, IAM or create."""
    _executor(image, account)
    task = dict(serviceAccount=account, timeout=f"{TTL}s", maxRetries=0,
                executionEnvironment="EXECUTION_ENVIRONMENT_GEN2",
                containers=[dict(name="once", image=image,
                                 resources={"limits": {"cpu": _CPU, "memory": _MEMORY}})])
    return dict(parent=job_path().split("/jobs/")[0], jobId=JOB, validateOnly=True,
                job=dict(template=dict(parallelism=1, taskCount=1, template=task)))


def _single(obj):
    return (type(obj) is dict and _count(obj.get("taskCount"), 1)
            and _count(obj.get("parallelism"), 1) and "overrides" not in obj)


def _task(p, task):
    # Use only the image entrypoint. No extra containers, mounts, env or args.
    _require(type(task) is dict and task.keys() <= {
        "containers", "maxRetries", "timeout", "serviceAccount", "executionEnvironment",
    } and task.get("serviceAccount") == p["executor_email"]
        and task.get("timeout") == f"{TTL}s" and _count(task.get("maxRetries"), 0)
        and task.get("executionEnvironment", "EXECUTION_ENVIRONMENT_GEN2")
        == "EXECUTION_ENVIRONMENT_GEN2")
    containers = task.get("containers")
    _require(type(containers) is list and len(containers) == 1)
    c = containers[0]
    _require(type(c) is dict and c.keys() <= {"name", "image", "resources"}
             and ("name" not in c or _matches(c["name"], r"[a-z0-9][a-z0-9-]{0,62}"))
             and c.get("image") == p["executor_image"])
    # Matching Job and Execution records are insufficient if both differ from
    # the validated plan. Require explicit v2 string limits and no CPU overrides.
    resources = c.get("resources")
    _require(type(resources) is dict and resources.keys() <= {"limits", "cpuIdle", "startupCpuBoost"}
             and resources.get("cpuIdle", False) is False
             and resources.get("startupCpuBoost", False) is False)
    limits = resources.get("limits")
    _require(type(limits) is dict and all(type(v) is str for v in limits.values())
             and limits == {"cpu": _CPU, "memory": _MEMORY})
    # Cloud Run Jobs only support Gen2. Proto3 can omit default booleans
    # in *either* response. Normalize these three already-validated fields
    # only, without modifying a caller's observed resources or retry policy.
    return task | {"executionEnvironment": "EXECUTION_ENVIRONMENT_GEN2",
                   "containers": [c | {"resources": {"limits": limits}}]}


def _conditions(obj, *, running):
    # A cancellation can appear as CANCELLING while runningCount still says 1.
    conditions = obj.get("conditions", [])
    _require(type(conditions) is list)
    starting = False
    for c in conditions:
        _require(type(c) is dict and type(c.get("type")) is str and c["type"]
                 and "executionReason" not in c)
        if running and c["type"] == "Completed":
            _require(c.get("state") in ("CONDITION_PENDING", "CONDITION_RECONCILING"))
        elif (running and c["type"] in ("Started", "ResourcesAvailable", "ContainerReady")
              and c.get("state") in ("CONDITION_PENDING", "CONDITION_RECONCILING")):
            starting = True
        else:
            _require(c.get("state") == "CONDITION_SUCCEEDED")
    return starting


def _job(p, job, now):
    _policy(p, now)
    _require(type(job) is dict and job.get("name") in _NAMES
             and job.get("uid") == p["job_uid"]
             and job.get("generation") == job.get("observedGeneration") == p["generation"]
             and job.get("creator") == job.get("lastModifier") == p["operator_email"]
             and job.get("reconciling", False) is False
             and not job.keys() & {"deleteTime", "expireTime", "startExecutionToken",
                                  "runExecutionToken", "overrides"})
    ready = job.get("terminalCondition")
    _require(type(ready) is dict and ready.get("type") == "Ready"
             and ready.get("state") == "CONDITION_SUCCEEDED")
    _conditions(job, running=False)
    template = job.get("template")
    _require(_single(template))
    return template | {"template": _task(p, template.get("template"))}


def validate_pending(policy, job, *, now):
    """Require an unused, ready job with a full day left in its enrollment."""
    _job(policy, job, now)
    # A zero proto3 counter may be omitted; even an empty latest reference vetoes.
    _require(_count(job.get("executionCount", 0), 0) and "latestCreatedExecution" not in job
             and now + TTL <= policy["expires_at"])


def command(policy, job, *, now):
    """Propose the single invocation only; do not execute or infer success."""
    validate_pending(policy, job, now=now)
    return f"gcloud run jobs execute {JOB} --project={PROJECT} --region={REGION} --async"


def verify(policy, job, execution, env, *, now):
    """Revalidate the same in-progress invocation throughout its fixed lifetime."""
    identity, running = observe_start(policy, job, execution, env, now=now)
    _require(running)
    return identity


def observe_start(policy, job, execution, env, *, now):
    """Allow observation, never approval, during initial positive startup lag."""
    return _observe(policy, job, execution, execution_path(env), now=now)


def control_path(job):
    """Use a full constrained execution reference, never an arbitrary request path."""
    _require(type(job) is dict and type(job.get("latestCreatedExecution")) is dict)
    name = job["latestCreatedExecution"].get("name")
    _require(type(name) is str)
    parent, _, leaf = name.rpartition("/")
    _require(parent in tuple(root + "/executions" for root in _NAMES)
             and _matches(leaf, JOB + r"-[a-z0-9]+") and len(leaf) <= 63)
    return f"{job_path()}/executions/{leaf}"


def observe_control(policy, job, execution, *, now):
    """Corroborate v2 state only. Never substitute this for runtime verification."""
    return _observe(policy, job, execution, control_path(job), now=now)


def _observe(policy, job, execution, path, *, now):
    approved = _job(policy, job, now)
    names = (path, path.replace(f"/{PROJECT}/", f"/{NUMBER}/", 1))
    ref = job.get("latestCreatedExecution")
    _require(_count(job.get("executionCount"), 1) and type(ref) is dict
             and ref.get("name") in names and ref.get("completionStatus") in (
                 "EXECUTION_RUNNING", "EXECUTION_PENDING")
             and not ref.keys() & {"completionTime", "deleteTime"})
    e = execution
    _require(_single(e) and e.get("name") in names and e.get("job") in (*_NAMES, JOB)
             and _matches(e.get("uid"), _UUID4) and e["uid"] != job["uid"]
             and e.get("creator") == policy["caller_email"]
             and e.get("generation") == "1" and e.get("observedGeneration", "0") in ("0", "1")
             and type(e.get("reconciling", False)) is bool
             and (_count(e.get("runningCount"), 1) or _count(e.get("runningCount", 0), 0))
             and not e.keys() & {"completionTime", "deleteTime", "expireTime"}
             and all(_count(e.get(k, 0), 0) for k in (
                 "succeededCount", "failedCount", "cancelledCount", "retriedCount")))
    starting = _conditions(e, running=True)
    actual = _task(policy, e.get("template"))
    _require(actual == approved["template"])
    issued_at, ceiling = _created(e.get("createTime"))
    _require(ref.get("createTime") == e["createTime"]
             and policy["not_before"] <= issued_at <= now < issued_at + TTL
             and ceiling + TTL <= policy["expires_at"])
    # No identity strings in output; neither volatile status nor clock affects the binding.
    binding = _digest(dict(schema="enable-invocation/v1", path=path, number=NUMBER,
                           job_uid=job["uid"], execution_uid=e["uid"], created=e["createTime"],
                           policy_sha256=_digest(policy), task_sha256=_digest(actual)))
    # A just-created execution may still have a zero/unreported observed
    # generation. Likewise the current fractional second isn't an approval.
    live = (not starting and ceiling <= now and e.get("observedGeneration") == "1"
            and ref["completionStatus"] == "EXECUTION_RUNNING" and _count(e.get("runningCount"), 1))
    return Invocation(issued_at, e["uid"], job["uid"], binding), live
