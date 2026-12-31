"""In-memory handoff tests. No files, submitted code, models, network or provider clients."""
import json
from contextlib import nullcontext
from email.message import Message
from types import SimpleNamespace

import pytest

from bmb_eval import enable_pool, enable_shared as e, node
from bmb_eval.blobs import manifest_id
from bmb_eval.errors import EvalError


class _Queue:
    """Stand-in for just the queued JSON that Worker._run reads."""

    def __init__(self, descriptor):
        self.descriptor = descriptor

    def __truediv__(self, name):
        assert name == "s.json"
        return self

    def read_text(self):
        return json.dumps(self.descriptor)


@pytest.fixture
def handoff(monkeypatch):
    def make(split="validation"):
        files = [dict(path="predict.py", size=1, sha256="a" * 64)]
        manifest = dict(files=files)
        mid = manifest_id(manifest)
        job = dict(submission_id="s", task=e.TASK, submitter="fixture", kind="agent",
                   split=split, bundle_id=mid, manifest=manifest)
        # The Hub handout and local queue record must not share mutable objects.
        descriptor = dict(files=[dict(files[0])], bundle_id=mid, kind="agent", split=split)
        trace = []
        p = SimpleNamespace(trace=trace, receipt=[], descriptor=descriptor, active=None,
                            approve=True, gpu=True, accepting=True, consumed=False,
                            change=lambda stage: None)
        worker = object.__new__(enable_pool.PoolWorker)
        contract = SimpleNamespace(limits_for=lambda *a, **kw: SimpleNamespace(max_bundle_gb=32))
        worker.cfg = SimpleNamespace(sealed=True, batch_families=False, state_dir=None,
                                     tasks={e.TASK: SimpleNamespace(contract=contract)})
        worker.api = SimpleNamespace(config={}, lane=0, boot="synthetic")
        worker.parallel = 1
        worker._started = {}
        worker.store = SimpleNamespace(bump=lambda *a, **kw: None)
        worker.queue_dir = _Queue(descriptor)
        worker.accepting = lambda: p.accepting
        worker._validation_gpu_ready = lambda: p.gpu
        worker._drop_bundle = lambda bundle: trace.append("cleanup")
        monkeypatch.setattr(node.audit, "record", lambda *a, **kw: None)

        def staged(self, members, local_job, downloads):
            trace.append("transfer")
            p.active = local_job
            p.change("transfer")
            return "inert-bundle"

        def prepare(task, name):
            trace.append("unseal")
            p.change("unseal")

        def consume(original):
            trace.append("consume")
            if original != job or p.consumed:
                return False
            p.consumed = True
            p.change("consume")
            return True

        def evaluate(task, bundle, **kw):
            trace.append(("evaluate", kw["split"], kw["bundle_id"]))
            return dict(run_id="s", status="ok")

        def settle(sid, task, result, *, uncount=False, **kw):
            p.receipt.append((sid, task, result, uncount))
            return True

        monkeypatch.setattr(node.Worker, "_bundle", staged)
        worker.prepare_split = prepare
        worker.runner = SimpleNamespace(evaluate=evaluate)
        worker._settle = settle
        ledger = SimpleNamespace(bound_to=lambda *a: True, authorized=consume)
        p.lane = enable_pool.Lane(worker, ledger, lambda: p.approve)
        p.lane.job = job
        p.run = lambda: worker._run("s", e.TASK, "fixture", {})
        return p

    return make


def _uncharged(p):
    error = dict(run_id="s", task=e.TASK, status="error", counted=False,
                 error=EvalError("infra_error").public())
    assert p.receipt == [("s", e.TASK, error, True)]
    assert not any(isinstance(event, tuple) for event in p.trace)


@pytest.mark.parametrize("split", ["validation", "test"])
def test_exact_handoff_runs_once_after_all_checks(handoff, split):
    p = handoff(split)
    p.run()
    first = ["transfer", "unseal"] if split == "test" else ["transfer"]
    assert p.trace == first + ["consume", ("evaluate", split, p.lane.job["bundle_id"]),
                               "cleanup"]
    assert p.receipt == [("s", e.TASK, dict(run_id="s", status="ok"), False)]


@pytest.mark.parametrize("damage", [
    "missing", "read_failure", "truncated", "duplicate_split", "duplicate_nested",
    "deep", "null", "not_mapping", "bad_encoding",
])
def test_unreadable_or_ambiguous_queue_descriptor_is_not_a_charged_attempt(handoff, damage):
    p = handoff()

    def read():
        if damage == "missing":
            raise FileNotFoundError("fixture")
        if damage == "read_failure":
            raise OSError("private path must not appear in receipt")
        if damage == "bad_encoding":
            return b"\xff".decode("utf8")
        good = json.dumps(p.descriptor)
        # In both duplicate cases, an ordinary last-key-wins JSON reader
        # would incorrectly reconstruct the *exact* reserved descriptor.
        return {
            "truncated": good[:-1],
            "duplicate_split": '{"split":"test",' + good[1:],
            "duplicate_nested": good.replace('"size":', '"size":2,"size":'),
            "deep": "[" * 4096 + "]" * 4096,
            "null": "null",
            "not_mapping": "[]",
        }[damage]

    p.lane.worker.queue_dir.read_text = read
    p.run()
    assert p.trace == [] and not p.consumed
    _uncharged(p)


@pytest.mark.parametrize("stage", ["queue", "transfer", "consume"])
@pytest.mark.parametrize("field", ["split", "kind", "bundle_id", "files", "bool_size", "extra"])
def test_descriptor_must_still_match_the_reserved_validation(handoff, stage, field):
    p = handoff()

    def mutate(at):
        if stage != at:
            return
        d = p.descriptor if stage == "queue" else p.active
        if field == "files":
            d["files"][0]["sha256"] = "2" * 64
        elif field == "bool_size":
            d["files"][0]["size"] = True  # True == 1 is not wire equality.
        else:
            d[field] = dict(split="test", kind="baseline", bundle_id="b" * 64, extra=1)[field]

    p.change = mutate
    mutate("queue")
    p.run()
    assert "unseal" not in p.trace
    assert ("transfer" in p.trace) == (stage != "queue")
    assert ("cleanup" in p.trace) == (stage != "queue")
    assert p.consumed == (stage == "consume")
    _uncharged(p)


@pytest.mark.parametrize("split,stage", [
    ("validation", "transfer"), ("test", "transfer"), ("test", "unseal"),
    ("validation", "consume"), ("test", "consume"),
])
@pytest.mark.parametrize("fault", ["stop", "gpu", "accepting", "approval", "authority_error"])
def test_revocation_or_stop_during_a_blocking_boundary(handoff, split, stage, fault):
    p = handoff(split)

    def unavailable():
        raise RuntimeError("private diagnostic must not appear in receipt")

    def revoke(at):
        if at != stage:
            return
        if fault == "stop":
            p.lane.stop = True
        elif fault == "authority_error":
            p.lane.verify_policy = unavailable
        elif fault == "approval":
            p.approve = False
        else:
            setattr(p, fault, False)

    p.change = revoke
    p.run()
    assert p.trace[-1] == "cleanup"
    assert ("unseal" in p.trace) == (split == "test" and stage != "transfer")
    assert p.consumed == (stage == "consume")
    _uncharged(p)


@pytest.mark.parametrize("sibling", [1, 2, 3, 4])
def test_no_lazy_test_access_on_a_validation_only_lane(handoff, sibling):
    p = handoff("test")
    p.lane.api.lane = sibling
    p.run()
    assert p.trace in ([], ["transfer", "cleanup"]) and not p.consumed
    _uncharged(p)


@pytest.mark.parametrize("reply", [False, None, 1, "yes", "lost"])
def test_missing_ambiguous_or_non_boolean_start_receipt(handoff, reply):
    p = handoff()

    def authorize(job):
        if reply == "lost":
            raise TimeoutError("unknown commit")
        return reply

    p.lane.ledger.authorized = authorize
    p.run()
    assert p.trace == ["transfer", "cleanup"]
    _uncharged(p)


def test_check_descriptor_again_after_lazy_test_preparation(handoff):
    p = handoff("test")

    def mutate(stage):
        if stage == "unseal":
            p.active["split"] = "validation"

    p.change = mutate
    p.run()
    assert p.trace == ["transfer", "unseal", "cleanup"]
    _uncharged(p)


@pytest.mark.parametrize("fault", [
    "other_job", "assembled", "queue_file", "bundle_directory", "queue_error", "bundle_error",
])
def test_uncertain_teardown_must_not_publish_or_release_a_lane(handoff, fault):
    p = handoff()
    lane = p.lane
    w = lane.worker

    class PathProbe:
        def __init__(self, target):
            self.target = target

        def __truediv__(self, part):
            return self

        def lstat(self):
            if fault == self.target + "_error":
                raise OSError("cannot confirm cleanup")
            if fault.startswith(self.target):
                return object()  # Path still present.
            raise FileNotFoundError

    w._jobs = {"unexpected": object()} if fault == "other_job" else {}
    w._assembled = {"in-use": []} if fault == "assembled" else {}
    w.queue_dir = PathProbe("queue")
    w.cfg.blob_dir = SimpleNamespace(parent=PathProbe("bundle"))
    w.store.released_unposted = lambda: pytest.fail("must not begin publication")
    with pytest.raises((ValueError, OSError)):
        lane._collect()
    assert lane.job["submission_id"] == "s" and not p.receipt


def _fake_client():
    # Bypass the transport constructor altogether. Exercise the real request
    # parser with inert headers, not a local server or an authenticated client.
    api = object.__new__(enable_pool.Client)
    api.url, api.secret, api.timeout = "https://fixture.invalid", "synthetic", 1
    api.config, api.boot, api.lane = {}, "boot", 0
    api.scorer_generation, api.poll, api.busy = "test", "preserve", True
    response = SimpleNamespace(status=204, headers=Message())
    api._open = lambda *a, **kw: nullcontext(response)
    return api, response


@pytest.mark.parametrize("flags", [(), ("0", "0"), ("1", "0"), ("0,1",), ("",), ("2",)])
def test_uncertain_204_cannot_discard_busy_state_or_poll(flags):
    api, response = _fake_client()
    for flag in flags:
        response.headers["X-BMB-Enable-Busy"] = flag
    with pytest.raises(node.HubError):
        api.next()
    assert api.busy is True and api.poll == "preserve"


def test_only_confirmed_empty_204_clears_the_busy_flag():
    api, response = _fake_client()
    for flag in ("0", "1", "0"):
        response.headers = Message()
        response.headers["X-BMB-Enable-Busy"] = flag
        assert api.next() is None and api.poll is None
        assert api.busy is (flag == "1")
    response.status = 200
    response.read = lambda limit: b'{"submission_id":"s"}'
    assert api.next() == {"submission_id": "s"} and api.busy is True


@pytest.fixture
def controller(monkeypatch):
    """Test the real serve loop with a finite, virtual clock and inert lanes."""
    p = SimpleNamespace(now=0, closed=[], checks=[], calls=0, ceiling=100)

    def advance(seconds):
        p.now += seconds
        assert p.now < p.ceiling, "idle or unavailable lane was not bounded"

    monkeypatch.setattr(enable_pool, "time",
                        SimpleNamespace(monotonic=lambda: p.now, sleep=advance))
    monkeypatch.setattr(enable_pool.confidential, "IDLE_EXIT_S", 10)
    p.worker = SimpleNamespace(api=SimpleNamespace(lane=0, poll=None, busy=False), _jobs={})
    p.book = SimpleNamespace(pending=lambda: [], check=lambda: p.checks.append("claim"),
                             close=lambda: p.closed.append(p.now), held=lambda: [])
    p.step = lambda: False

    def step():
        p.calls += 1
        return p.step()

    p.lane = SimpleNamespace(job=None, waiting=None, stop=False, step=step)
    monkeypatch.setattr(enable_pool, "Lane", lambda *args: p.lane)
    p.run = lambda: enable_pool._serve(p.worker, p.book, SimpleNamespace(verify=lambda: True))
    return p


def test_idle_leader_waits_for_peer_work_before_retirement(controller):
    p = controller
    p.book.held = lambda: ["sibling"] if p.now < 25 else []
    p.run()
    assert p.checks == ["claim"] and len(p.closed) == 1
    assert p.closed[0] >= 25 and p.lane.stop


@pytest.mark.parametrize("state", ["hub", "peer", "waiting", "not_ready"])
def test_progress_deadline_preserves_orphaned_claim(controller, state):
    p = controller
    assert 0 < enable_pool.MAX_STALLED_S <= 8 * 3600
    p.ceiling = enable_pool.MAX_STALLED_S + 45
    original = {"submission_id": "unknown"} if state in ("waiting", "not_ready") else None
    p.lane.waiting = original
    p.step = lambda: state == "waiting"  # Busy or not-ready, neither is progress.
    p.worker.api.busy = state == "hub"
    p.book.held = lambda: [] if state == "hub" else ["orphaned"]
    with pytest.raises(ValueError, match="reconciliation"):
        p.run()
    assert p.now >= enable_pool.MAX_STALLED_S
    assert p.lane.waiting is original and not p.closed and p.lane.stop


@pytest.mark.parametrize("status", [401, 409, 503, None])
def test_hub_loss_is_bounded_and_does_not_retire_uncertain_session(controller, status):
    p = controller
    p.worker.api.poll = "original"

    def fail():
        raise node.HubError("injected", status)

    p.step = fail
    with pytest.raises(node.HubError):
        p.run()
    if status in (401, 409):
        assert p.calls == 1
    else:
        assert p.calls > 1 and p.now <= 15
    assert p.worker.api.poll == "original" and not p.closed and p.lane.stop


def test_pending_reply_recovered_before_new_session(controller):
    p = controller
    receipt = {"run_id": "original"}
    pending = [("original", receipt)]
    p.book.pending = lambda: list(pending)

    def deliver(sid, body):
        assert (sid, body) == pending[0]
        p.checks.append("deliver")
        if len(p.checks) == 1:
            raise node.HubError("lost response", 503)

    def posted(sid, body):
        assert (sid, body) == pending.pop()
        p.checks.append("posted")

    p.worker.api.result = deliver
    p.book.posted = posted
    p.run()
    assert p.checks == ["deliver", "deliver", "posted", "claim"]
    assert not pending and len(p.closed) == 1
